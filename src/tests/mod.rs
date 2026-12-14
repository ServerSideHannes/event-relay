use std::{env, path::Path, time::Duration};

use anyhow::Result;
use axum::http::StatusCode;
use chrono::{DateTime, TimeDelta};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::{net::TcpListener, time::sleep};

use crate::{
    ingest::{MAX_BODY_BYTES, SDK_SHA256, Source, app},
    wal::{Reader, Wal},
};

mod delivery;

const SOURCES: &str = r#"[
    {"id":"app", "key":"test-browser", "client":"browser"},
    {"id":"app", "key":"test-server", "client":"server"},
    {"id":"website", "key":"test-website:test-secret", "client":"browser"}
]"#;

async fn status(request: reqwest::RequestBuilder) -> Result<StatusCode> {
    Ok(request.send().await?.status())
}

async fn replay(dir: &Path, count: usize) -> Result<Vec<Value>> {
    let mut reader = Reader::new(dir, Reader::oldest(dir)?);
    let mut result = Vec::new();
    for _ in 0..800 {
        while let Some(payload) = reader.next()? {
            result.push(serde_json::from_slice(&payload)?);
        }
        if result.len() >= count {
            break;
        }
        sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(result.len(), count, "records in the log");
    Ok(result)
}

#[tokio::test]
async fn ingest_contract() -> Result<()> {
    let dir = crate::wal::scratch("ingest");
    let transport = Wal::open(&dir, u64::MAX, vec![])?;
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
    tokio::spawn(crate::ingest::listen(listener, app));
    let client = reqwest::Client::builder().timeout(Duration::from_secs(12)).build()?;
    let ready = || client.get(format!("{endpoint}/ready"));
    let send = |kind: &str, key: &str, body: Value| {
        client.post(format!("{endpoint}/api/s/{kind}")).header("x-write-key", key).json(&body)
    };
    let batch = |payload: Value| {
        client
            .post(format!("{endpoint}/v1/batch"))
            .basic_auth("test-server", Some(""))
            .json(&payload)
    };
    assert_eq!(status(ready()).await?, StatusCode::OK);

    let preflight = client
        .request(reqwest::Method::OPTIONS, format!("{endpoint}/api/s/track"))
        .header("origin", "https://example.test")
        .header("access-control-request-method", "POST")
        .header("access-control-request-headers", "baggage,content-type,sentry-trace,x-write-key")
        .send()
        .await?;
    assert_eq!(preflight.status(), StatusCode::OK);
    assert_eq!(preflight.headers()["access-control-allow-origin"], "https://example.test");
    let allowed = preflight.headers()["access-control-allow-headers"].to_str()?;
    assert!(["sentry-trace", "baggage"].iter().all(|h| allowed.split(',').any(|a| a.trim() == *h)));
    let sdk = client.get(format!("{endpoint}/p.js")).send().await?;
    assert_eq!(sdk.headers()["content-type"], "application/javascript");
    let etag = sdk.headers()["etag"].clone();
    assert_eq!(sdk.bytes().await?, script);
    assert_eq!(
        status(client.get(format!("{endpoint}/p.js")).header("if-none-match", etag)).await?,
        StatusCode::NOT_MODIFIED
    );

    assert_eq!(
        status(send("track", "test-invalid", json!({"event":"refused"}))).await?,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        status(send("track", "test-server", json!({"event":"refused"}))).await?,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        status(batch(json!({"batch":[{"type":"track","event":"not accepted"},{"type":"bad"}]})))
            .await?,
        StatusCode::BAD_REQUEST
    );
    let too_large = json!({"event": "too large", "properties":{"blob":"o".repeat(MAX_BODY_BYTES)}});
    assert_eq!(
        status(send("track", "test-browser", too_large)).await?,
        StatusCode::PAYLOAD_TOO_LARGE
    );

    let expanded = json!({"context":{"blob":"x".repeat(MAX_BODY_BYTES / 2)},
        "batch":[{"type":"page"},{"type":"page"},{"type":"invalid"}]});
    assert_eq!(status(batch(expanded)).await?, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        status(batch(json!({"batch":[{"type":"page","sentAt":"bad"}]}))).await?,
        StatusCode::BAD_REQUEST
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
            json!({"messageId":"marketing","writeKey":"test-website:***","properties":{"experiment_demo":"a"}}),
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
    let before = replay(&dir, 5).await?;
    assert_eq!(
        before[0]["events"][0]["context"],
        json!({
            "library":{"name":"analytics-python"}, "locale":"en", "groupId":"org"
        })
    );
    assert_eq!(before[0]["events"][0]["anonymousId"], "org");
    assert_eq!(before[0]["events"][0]["properties"]["filters"]["countries"], json!(["DK", "SE"]));
    let event = &before[0]["events"][0];
    let stamp = |name: &str| DateTime::parse_from_rfc3339(event[name].as_str().unwrap()).unwrap();
    assert_eq!(stamp("receivedAt") - stamp("timestamp"), TimeDelta::seconds(2));
    let second = &before[0]["events"][1];
    assert_eq!(second["userId"], "token");
    assert_eq!(second["timestamp"], second["receivedAt"]);
    assert_eq!(second["receivedAt"], event["receivedAt"]);
    assert_eq!(second["requestIp"], "127.0.0.1");
    assert_eq!(before[1]["source"], "website");
    assert_eq!(before[1]["events"][0]["writeKey"], "test-website:***");
    assert_eq!(before[1]["events"][0]["properties"]["experiment_demo"], "a");
    assert_eq!(before[2]["events"][0]["traits"]["plan"], "trial");
    assert_eq!(before[3]["events"][0]["groupId"], "org");
    assert_eq!(before[4]["events"][0]["context"]["library"]["name"], "example-extension");
    assert!(before[4]["events"][0].get("writeKey").is_none());
    assert!(before[4]["events"][0].get("requestIp").is_none());
    assert!(before[4]["events"][0]["context"].get("headers").is_none());

    send("track", "test-browser", json!({"event":"[test]after","messageId":"after"}))
        .send()
        .await?
        .error_for_status()?;
    let all = replay(&dir, 6).await?;
    assert_eq!(all[..5], before);
    assert_eq!(all[5]["events"][0]["messageId"], "after");

    let mut burst = tokio::task::JoinSet::new();
    for i in 0..64 {
        let request =
            send("track", "test-browser", json!({"event":"burst","messageId":i.to_string()}));
        burst.spawn(status(request.header("connection", "close")));
    }
    while let Some(result) = burst.join_next().await {
        assert_eq!(result??, StatusCode::OK);
    }
    drop(Wal::open(&dir, u64::MAX, vec![])?);
    let records = replay(&dir, 70).await?;
    assert_eq!(records[..6], all, "records survive a restart");
    let mut ids = records[6..]
        .iter()
        .map(|r| r["events"][0]["messageId"].as_str().unwrap().parse::<u32>())
        .collect::<Result<Vec<_>, _>>()?;
    ids.sort_unstable();
    assert_eq!(ids, (0..64).collect::<Vec<_>>());
    Ok(())
}

#[test]
fn rejects_empty_or_ambiguous_source_settings() {
    assert!(Source::load("[]").is_err());
    assert!(Source::load(r#"[{"id":"app","key":"","client":"server"}]"#).is_err());
    assert!(
        Source::load(r#"[{"id":"app","key":"test","client":"server","producer":"x"}]"#).is_err()
    );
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
