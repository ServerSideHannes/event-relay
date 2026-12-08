use std::{env, process::Command, time::Duration};

use anyhow::{Context, Result, ensure};
use axum::http::StatusCode;
use chrono::{DateTime, TimeDelta};
use rdkafka::{
    ClientConfig, Message,
    admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
    client::DefaultClientContext,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::{
    net::TcpListener,
    time::{sleep, timeout},
};

use crate::{
    ingest::{MAX_BODY_BYTES, SDK_SHA256, Source, app},
    kafka::{self, Stream},
};

mod delivery;

const SOURCES: &str = r#"[
    {"id":"app", "key":"test-browser", "client":"browser"},
    {"id":"app", "key":"test-server", "client":"server", "producer":"backend"},
    {"id":"website", "key":"test-website:test-secret", "client":"browser", "producer":"marketing"}
]"#;

async fn create_topic(bootstrap: &str, topic: &str) -> Result<()> {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .create()?;
    let info =
        [NewTopic::new(topic, 1, TopicReplication::Fixed(1)).set("max.message.bytes", "2162688")];
    let response = admin
        .create_topics(
            &info,
            &AdminOptions::new().operation_timeout(Some(Duration::from_secs(10))),
        )
        .await?;
    ensure!(
        matches!(response.as_slice(), [Ok(_)]),
        "local topic creation failed: {response:?}"
    );
    Ok(())
}

async fn replay(bootstrap: &str, topic: &str, count: usize) -> Result<Vec<Value>> {
    let consumer = kafka::reader(
        bootstrap,
        topic,
        &format!("replay-{}", uuid::Uuid::new_v4()),
    )?;
    let mut result = Vec::new();
    for offset in 0..count {
        let delivery = timeout(Duration::from_secs(8), consumer.recv()).await??;
        assert_eq!(delivery.offset(), offset as i64);
        result.push(serde_json::from_slice(
            delivery.payload().context("missing local Kafka payload")?,
        )?);
    }
    Ok(result)
}

fn docker(args: &[&str]) -> Result<()> {
    let status = Command::new("docker").args(args).status()?;
    ensure!(status.success(), "docker command failed: {args:?}");
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated Kafka Docker container"]
async fn broker_contract() -> Result<()> {
    let url = env::var("TEST_KAFKA_BOOTSTRAP_SERVERS")?;
    let container = env::var("TEST_KAFKA_CONTAINER")?;
    let name = format!("event-relay-test-{}", uuid::Uuid::new_v4());
    let transport = Stream::new(url.clone(), name.clone())?;
    assert!(
        !transport.ready().await,
        "an absent topic must not report ready"
    );
    create_topic(&url, &name).await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    let script = if let Some(path) = env::var_os("TEST_SDK_FILE") {
        let script = std::fs::read(path)?;
        assert_eq!(format!("{:x}", Sha256::digest(&script)), SDK_SHA256);
        axum::body::Bytes::from(script)
    } else {
        axum::body::Bytes::from_static(b"test SDK")
    };
    let app = app(
        transport,
        Source::load(SOURCES)?,
        script.clone(),
        vec!["https://example.test".parse()?],
        vec![],
    );
    tokio::spawn(async move {
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .await
        .unwrap();
    });
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(12))
        .build()?;
    let ready = || client.get(format!("{endpoint}/ready"));
    let send = |kind: &str, key: &str, body: Value| {
        client
            .post(format!("{endpoint}/api/s/{kind}"))
            .header("x-write-key", key)
            .json(&body)
    };
    let batch = |payload: Value| {
        client
            .post(format!("{endpoint}/v1/batch"))
            .basic_auth("test-server", Some(""))
            .json(&payload)
    };
    assert_eq!(ready().send().await?.status(), StatusCode::OK);

    let preflight = client
        .request(reqwest::Method::OPTIONS, format!("{endpoint}/api/s/track"))
        .header("origin", "https://example.test")
        .header("access-control-request-method", "POST")
        .header("access-control-request-headers", "content-type,x-write-key")
        .send()
        .await?;
    assert_eq!(preflight.status(), StatusCode::OK);
    assert_eq!(
        preflight.headers()["access-control-allow-origin"],
        "https://example.test"
    );
    let sdk = client.get(format!("{endpoint}/p.js")).send().await?;
    assert_eq!(sdk.headers()["content-type"], "application/javascript");
    let etag = sdk.headers()["etag"].clone();
    assert_eq!(sdk.bytes().await?, script);
    assert_eq!(
        client
            .get(format!("{endpoint}/p.js"))
            .header("if-none-match", etag)
            .send()
            .await?
            .status(),
        StatusCode::NOT_MODIFIED
    );

    assert_eq!(
        send("track", "test-invalid", json!({"event":"refused"}))
            .send()
            .await?
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        send("track", "test-server", json!({"event":"refused"}))
            .send()
            .await?
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        batch(json!({"batch":[{"type":"track","event":"not accepted"},{"type":"bad"}]}))
            .send()
            .await?
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        send(
            "track",
            "test-browser",
            json!({"event": "too large", "properties":{"blob":"o".repeat(MAX_BODY_BYTES)}})
        )
        .send()
        .await?
        .status(),
        StatusCode::PAYLOAD_TOO_LARGE
    );

    let response: Value = batch(json!({
        "context": {"library":{"name":"analytics-python"}, "locale":"en"},
        "sentAt":"2000-01-01T10:00:00.000000Z",
        "batch":[
            {"type":"track", "event":"[test]api", "messageId":"python", "anonymousId":"org",
             "timestamp":"2000-01-01T09:59:58.000000Z",
             "context":{"groupId":"org"}, "properties":{"filters":{"countries":["DK","SE"]}}},
            {"type":"track","event":"[test]second","messageId":"python-2","userId":"token"}
        ]
    }))
    .send()
    .await?
    .error_for_status()?
    .json()
    .await?;
    assert_eq!(response, json!({"ok":true,"receivedEvents":2,"okEvents":2}));

    for (kind, key, payload) in [
        (
            "page",
            "test-website:test-secret",
            json!({"messageId":"marketing","properties":{"experiment_demo":"a"}}),
        ),
        (
            "identify",
            "test-browser",
            json!({"messageId":"user","userId":"user","traits":{"plan":"trial"}}),
        ),
        (
            "group",
            "test-browser",
            json!({"messageId":"company","groupId":"org","traits":{"name":"test org"}}),
        ),
        (
            "track",
            "test-browser",
            json!({"event":"[test]extension","messageId":"extension",
            "context":{"library":{"name":"example-extension"},"headers":{"authorization":"must not persist"}},
            "writeKey":"must not persist","requestIp":"203.0.113.1"}),
        ),
    ] {
        let resp = send(kind, key, payload)
            .header("x-ip-policy", "remove")
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert_eq!(resp, json!({"ok":true}));
    }
    let before = replay(&url, &name, 5).await?;
    assert_eq!(
        before[0]["events"][0]["context"],
        json!({
            "library":{"name":"analytics-python"}, "locale":"en", "groupId":"org"
        })
    );
    assert_eq!(before[0]["events"][0]["anonymousId"], "org");
    assert_eq!(
        before[0]["events"][0]["properties"]["filters"]["countries"],
        json!(["DK", "SE"])
    );
    let event = &before[0]["events"][0];
    let stamp = |name: &str| DateTime::parse_from_rfc3339(event[name].as_str().unwrap()).unwrap();
    assert_eq!(
        stamp("receivedAt") - stamp("timestamp"),
        TimeDelta::seconds(2)
    );
    assert_eq!(before[0]["events"][1]["userId"], "token");
    assert_eq!(before[0]["producer"], "backend");
    assert_eq!(before[1]["source"], "website");
    assert_eq!(before[1]["producer"], "marketing");
    assert!(before[4].get("producer").is_none());
    assert_eq!(before[1]["events"][0]["properties"]["experiment_demo"], "a");
    assert_eq!(before[2]["events"][0]["traits"]["plan"], "trial");
    assert_eq!(before[3]["events"][0]["groupId"], "org");
    assert_eq!(
        before[4]["events"][0]["context"]["library"]["name"],
        "example-extension"
    );
    assert!(before[4]["events"][0].get("writeKey").is_none());
    assert!(before[4]["events"][0].get("requestIp").is_none());
    assert!(before[4]["events"][0]["context"].get("headers").is_none());
    assert_eq!(replay(&url, &name, 5).await?, before);

    docker(&["pause", &container])?;
    let outage = send(
        "track",
        "test-browser",
        json!({"event":"[test]outage","messageId":"outage"}),
    )
    .send()
    .await;
    docker(&["unpause", &container])?;
    assert_eq!(outage?.status(), StatusCode::SERVICE_UNAVAILABLE);

    docker(&["restart", &container])?;
    timeout(Duration::from_secs(45), async {
        while !ready().send().await.is_ok_and(|r| r.status().is_success()) {
            sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .context("broker did not reconnect")?;
    let after = replay(&url, &name, 5).await?;
    assert_eq!(after, before);
    send(
        "track",
        "test-browser",
        json!({"event":"[test]after","messageId":"after"}),
    )
    .send()
    .await?
    .error_for_status()?;
    let replayed = replay(&url, &name, 6).await?;
    let tail = replayed.last().unwrap()["events"][0]["messageId"]
        .as_str()
        .unwrap();
    // A timed-out publish can still land after the broker unpauses.
    assert!(matches!(tail, "outage" | "after"));
    let replayed = if tail == "outage" {
        replay(&url, &name, 7).await?
    } else {
        replayed
    };
    assert_eq!(replayed.last().unwrap()["events"][0]["messageId"], "after");
    Ok(())
}

#[test]
fn rejects_empty_or_ambiguous_source_settings() {
    assert!(Source::load("[]").is_err());
    assert!(Source::load(r#"[{"id":"app","key":"","client":"server"}]"#).is_err());
    assert!(Source::load(r#"[{"id":"app","key":"test","client":"server","producer":"https://example.test/secret"}]"#).is_err());
    assert!(
        Source::load(
            r#"[
        {"id":"app","key":"same","client":"server"},
        {"id":"website","key":"same","client":"browser"}
    ]"#
        )
        .is_err()
    );
    assert_eq!(Source::load(SOURCES).unwrap().len(), 3);
}
