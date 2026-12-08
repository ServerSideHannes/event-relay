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
    {"id":"app", "key":"test-server", "client":"server", "producer":"backend"},
    {"id":"website", "key":"test-website:test-secret", "client":"browser", "producer":"marketing"}
]"#;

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
    let transport = Wal::open(&dir, u64::MAX, vec![], true)?;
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
    let before = replay(&dir, 5).await?;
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

    send(
        "track",
        "test-browser",
        json!({"event":"[test]after","messageId":"after"}),
    )
    .send()
    .await?
    .error_for_status()?;
    let all = replay(&dir, 6).await?;
    assert_eq!(all[..5], before);
    assert_eq!(all[5]["events"][0]["messageId"], "after");

    drop(Wal::open(&dir, u64::MAX, vec![], true)?);
    assert_eq!(replay(&dir, 6).await?, all, "records survive a restart");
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
