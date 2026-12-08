use std::{env, process::Command, time::Duration};

use anyhow::{Context, Result, ensure};
use axum::http::StatusCode;
use chrono::{DateTime, TimeDelta};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::{
    net::TcpListener,
    time::{sleep, timeout},
};

use crate::{
    buffer::{Buffer, Key},
    delivery::clickhouse::ClickHouse,
    ingest::{MAX_BODY_BYTES, SDK_SHA256, Source, app},
};

mod delivery;

const SOURCES: &str = r#"[
    {"id":"app", "key":"test-browser", "client":"browser"},
    {"id":"app", "key":"test-server", "client":"server", "producer":"backend"},
    {"id":"website", "key":"test-website:test-secret", "client":"browser", "producer":"marketing"}
]"#;

pub(crate) const BUFFER_SCHEMA: &str = "ts DateTime64(6,'UTC') DEFAULT now64(6), id UUID, source LowCardinality(String), payload String";

pub(crate) async fn create_buffer(url: &str, table: &str) -> Result<()> {
    delivery::sql(
        url,
        &format!(
            "CREATE TABLE default.{table} ({BUFFER_SCHEMA}) ENGINE = MergeTree ORDER BY (ts, id) SETTINGS enable_block_number_column = 1, add_minmax_index_for_block_number_column = 1"
        ),
    )
    .await?;
    Ok(())
}

pub(crate) fn buffer(url: &str, table: &str) -> Result<Buffer> {
    Buffer::new(ClickHouse::new(
        url,
        "default".into(),
        table.into(),
        Some(("analytics-test".into(), "analytics-test".into())),
    )?)
}

async fn replay(buffer: &Buffer, count: usize) -> Result<Vec<Value>> {
    let sources = ["app".to_owned(), "website".to_owned()].into();
    let mut rows = Vec::new();
    for _ in 0..80 {
        rows = buffer
            .read(&Key::start(), &sources, 100)
            .await
            .map_err(|e| anyhow::anyhow!("{e:?}"))?;
        if rows.len() >= count {
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    ensure!(
        rows.len() >= count,
        "expected {count} buffered records, found {}",
        rows.len()
    );
    rows.truncate(count);
    rows.iter()
        .map(|row| serde_json::from_str(&row.payload).context("invalid buffered record"))
        .collect()
}

fn docker(args: &[&str]) -> Result<()> {
    let status = Command::new("docker").args(args).status()?;
    ensure!(status.success(), "docker command failed: {args:?}");
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated ClickHouse Docker container"]
async fn buffer_contract() -> Result<()> {
    let url = env::var("TEST_CLICKHOUSE_URL")?;
    let container = env::var("TEST_CLICKHOUSE_CONTAINER")?;
    let name = format!("event-relay-test-{}", uuid::Uuid::new_v4());
    let name = name.replace('-', "_");
    let transport = buffer(&url, &name)?;
    assert!(
        !transport.ready().await,
        "an absent table must not report ready"
    );
    create_buffer(&url, &name).await?;
    let reader = buffer(&url, &name)?;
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
    let before = replay(&reader, 5).await?;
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
    assert_eq!(replay(&reader, 5).await?, before);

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
    .context("ClickHouse did not reconnect")?;
    let after = replay(&reader, 5).await?;
    assert_eq!(after, before);
    send(
        "track",
        "test-browser",
        json!({"event":"[test]after","messageId":"after"}),
    )
    .send()
    .await?
    .error_for_status()?;
    let replayed = replay(&reader, 6).await?;
    let tail = replayed.last().unwrap()["events"][0]["messageId"]
        .as_str()
        .unwrap();
    // A timed-out insert can still land after ClickHouse unpauses.
    assert!(matches!(tail, "outage" | "after"));
    let replayed = if tail == "outage" {
        replay(&reader, 7).await?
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

#[tokio::test]
#[ignore = "requires an isolated ClickHouse"]
async fn late_insert_is_delivered_after_newer_rows() -> Result<()> {
    let url = env::var("TEST_CLICKHOUSE_URL")?;
    let table = format!("late_{}", uuid::Uuid::new_v4().simple());
    create_buffer(&url, &table).await?;
    let buffer = buffer(&url, &table)?;
    buffer.verify().await?;
    let record = |name: &str| {
        format!(r#"{{"version":1,"source":"app","events":[{{"messageId":"{name}"}}]}}"#)
    };
    let slow = {
        let (url, record) = (url.clone(), record("slow"));
        let sql = format!(
            "INSERT INTO default.{table} (ts, id, source, payload) SELECT now64(6), generateUUIDv4(), 'app', '{record}' FROM numbers(1) WHERE sleep(2) = 0"
        );
        tokio::spawn(async move { delivery::sql(&url, &sql).await })
    };
    sleep(Duration::from_millis(500)).await;
    buffer.publish("app", &record("fast")).await?;
    let sources = ["app".to_owned()].into();
    let first = buffer
        .read(&Key::start(), &sources, 10)
        .await
        .map_err(|e| anyhow::anyhow!("{e:?}"))?;
    assert_eq!(first.len(), 1, "only the fast insert has committed");
    slow.await??;
    let rest = buffer
        .read(&first[0], &sources, 10)
        .await
        .map_err(|e| anyhow::anyhow!("{e:?}"))?;
    assert_eq!(rest.len(), 1, "the late insert must follow the cursor");
    let oldest = delivery::sql(
        &url,
        &format!("SELECT toString(id) FROM default.{table} ORDER BY ts LIMIT 1"),
    )
    .await?;
    assert_eq!(rest[0].id, oldest, "the late row started first");
    assert_ne!(first[0].id, oldest);
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated ClickHouse"]
async fn notification_wakes_the_worker_and_polling_is_the_fallback() -> Result<()> {
    use crate::delivery::{Sink, Wake, clickhouse::ClickHouse as Sink_};
    let url = env::var("TEST_CLICKHOUSE_URL")?;
    let id = uuid::Uuid::new_v4().simple();
    let (table, out) = (format!("notify_{id}"), format!("notify_out_{id}"));
    create_buffer(&url, &table).await?;
    delivery::sql(
        &url,
        &format!("CREATE TABLE default.{out} (payload String) ENGINE = MergeTree ORDER BY tuple()"),
    )
    .await?;
    let scratch = env::temp_dir().join(format!("event-relay-{table}"));
    std::fs::create_dir(&scratch)?;
    let sink = |url: &str| -> Result<Sink> {
        Ok(Sink::ClickHouse(
            Sink_::new(
                url,
                "default".into(),
                out.clone(),
                Some(("analytics-test".into(), "analytics-test".into())),
            )?
            .with_json_payload(),
        ))
    };
    let delivered = || async {
        delivery::sql(&url, &format!("SELECT count() FROM default.{out}"))
            .await
            .map(|n| n.parse::<u32>().unwrap_or(0))
    };
    let event = r#"{"version":1,"source":"app","events":[{"messageId":"m","type":"track"}]}"#;

    // The fallback timer is 30 s, so only a notification can explain a fast delivery.
    let (wake, addr) = {
        let (mut wake, addr) = Wake::listen("127.0.0.1:0").await?;
        wake.set_poll(Duration::from_secs(30));
        (wake, addr)
    };
    let writer = buffer(&url, &table)?.notify([format!("http://{addr}").as_str()])?;
    let worker = tokio::spawn(crate::delivery::run(
        buffer(&url, &table)?,
        scratch.join("a.json"),
        ["app".to_owned()].into(),
        sink(&url)?,
        wake,
    ));
    sleep(Duration::from_millis(500)).await;
    writer.publish("app", event).await?;
    timeout(Duration::from_millis(1500), async {
        while delivered().await.unwrap_or(0) < 1 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .context("a committed insert must wake the worker well before the fallback poll")?;
    sleep(Duration::from_millis(1500)).await;
    assert_eq!(
        delivered().await?,
        1,
        "a pushed row and the read that follows deliver it once"
    );
    worker.abort();

    // Notifications to an unreachable worker must not break ingest, and polling still delivers.
    let writer = buffer(&url, &table)?.notify(["http://127.0.0.1:1"])?;
    let mut wake = Wake::polling();
    wake.set_poll(Duration::from_millis(100));
    let worker = tokio::spawn(crate::delivery::run(
        buffer(&url, &table)?,
        scratch.join("b.json"),
        ["app".to_owned()].into(),
        sink(&url)?,
        wake,
    ));
    writer.publish("app", event).await?;
    timeout(Duration::from_secs(5), async {
        while delivered().await.unwrap_or(0) < 3 {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .context("polling must deliver when notifications fail")?;
    worker.abort();
    let _ = std::fs::remove_dir_all(scratch);
    Ok(())
}
