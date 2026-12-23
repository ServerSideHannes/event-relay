use std::{
    env, fs,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU8, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{Path as Route, RawQuery, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
};
use serde_json::{Value, json};
use tokio::{
    net::TcpListener,
    task::JoinHandle,
    time::{sleep, timeout},
};

use crate::{
    Event,
    delivery::{self, Sink, clickhouse::ClickHouse, mixpanel::Mixpanel},
    wal::{Position, Reader, Wal},
};

struct Mock {
    clickhouse: String,
    lost_insert_response: AtomicBool,
    mixpanel_mode: AtomicU8,
    requests: Mutex<Vec<(String, Value)>>,
}

async fn clickhouse(
    State(state): State<Arc<Mock>>,
    RawQuery(query): RawQuery,
    body: Bytes,
) -> Response {
    let query = query.unwrap_or_default();
    let insert = query.contains("INSERT");
    let resp = reqwest::Client::new()
        .post(format!("{}?{query}", state.clickhouse))
        .basic_auth("analytics-test", Some("analytics-test"))
        .body(body)
        .send()
        .await
        .unwrap();
    let status = resp.status();
    let body = resp.bytes().await.unwrap();
    if insert && status.is_success() && !state.lost_insert_response.swap(true, Ordering::SeqCst) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    (status, body).into_response()
}

async fn mixpanel(
    State(state): State<Arc<Mock>>,
    Route(route): Route<String>,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let query = query.unwrap_or_default();
    if route == "import" {
        assert!(query.contains("strict=1"));
        assert!(query.contains("project_id=local-"));
        assert_eq!(headers["authorization"], "Basic YXBpOnRlc3Q=");
    } else {
        assert!(query.contains("verbose=1"));
        for item in body.as_array().unwrap() {
            assert_eq!(item["$token"], "local-token");
        }
    }
    let previous = {
        let mut requests = state.requests.lock().unwrap();
        let previous = requests.len();
        requests.push((route.clone(), body.clone()));
        previous
    };
    match state.mixpanel_mode.load(Ordering::SeqCst) {
        0 if previous == 0 => {
            (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "0")]).into_response()
        }
        0 => StatusCode::SERVICE_UNAVAILABLE.into_response(),
        1 => {
            Json(json!({"num_records_imported": 1, "failed_records":[{"index":1}]})).into_response()
        }
        4 if route == "import" => {
            let events = body.as_array().unwrap();
            let failed: Vec<_> = (0..events.len())
                .filter(|&index| events[index]["event"] == "rejected")
                .map(|index| json!({"index": index, "field": "properties.time"}))
                .collect();
            let imported = events.len() - failed.len();
            let reply = json!({"num_records_imported": imported, "failed_records": failed});
            (StatusCode::BAD_REQUEST, Json(reply)).into_response()
        }
        5 if route == "import"
            && body.as_array().unwrap().iter().any(|event| event["event"] == "rejected") =>
        {
            StatusCode::PAYLOAD_TOO_LARGE.into_response()
        }
        6 => StatusCode::UNAUTHORIZED.into_response(),
        _ if route == "import" => {
            Json(json!({"num_records_imported": body.as_array().unwrap().len()})).into_response()
        }
        3 if route == "groups" => Json(json!({"status":0})).into_response(),
        _ => Json(json!({"status":1})).into_response(),
    }
}

async fn sql(url: &str, query: &str) -> Result<String> {
    let resp = reqwest::Client::new()
        .post(url)
        .basic_auth("analytics-test", Some("analytics-test"))
        .body(query.to_owned())
        .send()
        .await?;
    let status = resp.status();
    let contents = resp.text().await?;
    ensure!(status.is_success(), "local ClickHouse error: {contents}");
    Ok(contents.trim().to_owned())
}

/// Serves a fake Mixpanel on every route, and on `/clickhouse` a proxy to `upstream`.
async fn serve_mock(upstream: String, mode: u8) -> Result<(Arc<Mock>, String, JoinHandle<()>)> {
    let state = Arc::new(Mock {
        clickhouse: upstream,
        lost_insert_response: AtomicBool::new(false),
        mixpanel_mode: AtomicU8::new(mode),
        requests: Mutex::new(Vec::new()),
    });
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let app = Router::new()
        .route("/clickhouse", post(clickhouse))
        .route("/{route}", post(mixpanel))
        .with_state(state.clone());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    Ok((state, url, server))
}

fn mixpanel_sink(url: &str, project: &str) -> Result<Mixpanel> {
    Mixpanel::new(
        url,
        project.into(),
        "local-token".into(),
        ("api".into(), "test".into()),
        "organizationId".into(),
    )
}

fn prepare(dir: &Path, name: &str, sink: Sink) -> JoinHandle<Result<()>> {
    let (dir, name) = (dir.to_owned(), name.to_owned());
    tokio::spawn(async move {
        delivery::run(&dir, &name, ["app".into(), "website".into()].into(), sink).await
    })
}

/// How many records the named worker has durably checkpointed past.
fn next(dir: &Path, name: &str) -> Option<i64> {
    let saved: Position =
        serde_json::from_slice(&fs::read(dir.join(format!("{name}.cursor"))).ok()?).ok()?;
    let mut reader = Reader::new(dir, Reader::oldest(dir).ok()?);
    let mut count = 0;
    while reader.position() != saved {
        reader.next().ok()??;
        count += 1;
    }
    Some(count)
}

async fn wait(dir: &Path, name: &str, count: i64) -> Result<()> {
    timeout(Duration::from_secs(20), async {
        while next(dir, name) != Some(count) {
            sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .with_context(|| {
        format!("worker {name} should checkpoint {count}, found {:?}", next(dir, name))
    })?;
    Ok(())
}

async fn wait_requests(state: &Mock, count: usize) -> Result<()> {
    timeout(Duration::from_secs(20), async {
        while state.requests.lock().unwrap().len() < count {
            sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .with_context(|| format!("the worker should send {count} requests"))
}

fn quarantined(dir: &Path, name: &str) -> Vec<Value> {
    let text = fs::read_to_string(dir.join(format!("{name}.quarantine.jsonl"))).unwrap_or_default();
    text.lines().map(|line| serde_json::from_str(line).unwrap()).collect()
}

async fn append(stream: &Wal, source: &str, mut events: Vec<Value>) -> Result<()> {
    for event in &mut events {
        event["receivedAt"] = json!("2026-12-01T10:00:00.500000Z");
        if event["timestamp"].is_null() {
            event["timestamp"] = json!("2026-12-01T10:00:00.123456Z");
        }
    }
    stream.publish(serde_json::to_vec(&json!({"version":1,"source":source,"events":events}))?).await
}

async fn queue(stream: &Arc<Wal>, events: impl Iterator<Item = Value>) -> Result<()> {
    let mut jobs = tokio::task::JoinSet::new();
    for item in events {
        let log = stream.clone();
        jobs.spawn(async move { append(&log, "app", vec![item]).await });
    }
    while let Some(result) = jobs.join_next().await {
        result??;
    }
    Ok(())
}

const SCHEMA: &str = r#"
    timestamp DateTime64(6,'UTC'), received_at DateTime64(6,'UTC'), message_id String,
    type String, event String, user_id String, anonymous_id String, group_id String,
    api_token_id String, organization_id String, write_key String,
    context_group_id String, context_group_name String, context_traits_name String,
    context_library_name String, context_library_version String, context_campaign_source String,
    context_page_referrer String, context_page_referring_domain String, context_page_url String,
    context_campaign_name String, utm_source String, utm_medium String, utm_campaign String,
    utm_term String, utm_content String, `experiment_home-hero` String,
    people_filters_countries String, people_filters_countries_total Int64, _unmapped_data String
"#;

#[tokio::test]
async fn mixpanel_filters_bots_and_emits_replayable_identify_events() -> Result<()> {
    let (state, url, server) = serve_mock(String::new(), 2).await?;
    let sink = mixpanel_sink(&url, "local-identify")?;
    let events = [
        json!({"type":"track","context":{"userAgent":"Mozilla HEADLESS browser"}}),
        json!({"type":"identify","userId":"fixture-user","anonymousId":"fixture-device",
               "messageId":"fixture-identify","timestamp":"2026-01-02T03:04:05Z",
               "receivedAt":"2026-01-02T03:04:06Z"}),
    ]
    .map(|event| event.as_object().unwrap().clone());
    for _ in 0..2 {
        let counts = sink.deliver(&events).await.expect("filtered events must not block delivery");
        assert_eq!((counts.written, counts.bot_filtered, counts.profile_updates), (1, 1, 1));
    }
    server.abort();
    let requests = state.requests.lock().unwrap();
    assert_eq!(requests.len(), 4);
    assert_eq!(requests[0].0, "engage");
    let (route, payload) = &requests[1];
    assert_eq!(route, "import");
    assert_eq!(payload[0]["event"], "Identify");
    assert_eq!(payload[0]["properties"]["distinct_id"], "fixture-user");
    assert_eq!(payload[0]["properties"]["$device_id"], "fixture-device");
    assert_eq!(
        payload[0]["properties"]["$insert_id"],
        format!("{:x}", md5::compute("fixture-identify_Identify"))
    );
    assert_eq!(requests[0..2], requests[2..4]);
    Ok(())
}

/// Needs no ClickHouse: synced acknowledgements survive an ingest restart, and a
/// restarted worker resumes at its cursor without redelivering or skipping.
#[tokio::test]
async fn synced_acks_and_delivery_survive_restarts_without_clickhouse() -> Result<()> {
    let (state, url, server) = serve_mock(String::new(), 2).await?;
    let mix = || mixpanel_sink(&url, "local-no-clickhouse").map(Sink::Mixpanel);
    let track = |id: &str| json!({"type":"track","event":"[test]ack","userId":"u","messageId":id});
    let dir = crate::wal::scratch("no-clickhouse");

    let log = Wal::open(&dir, u64::MAX, vec!["mixpanel".into()])?;
    for id in ["m1", "m2", "m3"] {
        append(&log, "app", vec![track(id)]).await?;
    }
    drop(log);
    let mut reader = Reader::new(&dir, Reader::oldest(&dir)?);
    let mut stored = 0;
    while reader.next()?.is_some() {
        stored += 1;
    }
    assert_eq!(
        stored, 3,
        "every acknowledged record must be on disk after the ingest process is gone"
    );

    let log = Wal::open(&dir, u64::MAX, vec!["mixpanel".into()])?;
    for id in ["m4", "m5"] {
        append(&log, "app", vec![track(id)]).await?;
    }
    let worker = prepare(&dir, "mixpanel", mix()?);
    wait(&dir, "mixpanel", 5).await?;
    worker.abort();
    let _ = worker.await;

    for id in ["m6", "m7"] {
        append(&log, "app", vec![track(id)]).await?;
    }
    let worker = prepare(&dir, "mixpanel", mix()?);
    wait(&dir, "mixpanel", 7).await?;
    worker.abort();
    server.abort();

    assert_eq!(state.requests.lock().unwrap().len(), 2, "one import per backlog");
    let mut delivered: Vec<String> = state
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(route, _)| route == "import")
        .flat_map(|(_, body)| body.as_array().unwrap().clone())
        .map(|event| event["properties"]["$insert_id"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(delivered.len(), 7, "a clean restart neither skips nor redelivers");
    delivered.sort();
    delivered.dedup();
    assert_eq!(delivered.len(), 7, "all seven events are distinct");
    Ok(())
}

#[tokio::test]
async fn mixpanel_drains_more_than_512_queued_records_in_one_import() -> Result<()> {
    let (state, url, server) = serve_mock(String::new(), 2).await?;
    let dir = crate::wal::scratch("mixpanel-burst");
    let stream = Arc::new(Wal::open(&dir, u64::MAX, vec!["mixpanel".into()])?);
    let events = (0..600).map(|i| json!({"type":"page","userId":"u","messageId":i.to_string()}));
    queue(&stream, events).await?;
    let worker = prepare(&dir, "mixpanel", Sink::Mixpanel(mixpanel_sink(&url, "local-burst")?));
    wait(&dir, "mixpanel", 600).await?;
    worker.abort();
    server.abort();
    let requests = state.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].1.as_array().unwrap().len(), 600);
    Ok(())
}

#[tokio::test]
async fn mixpanel_splits_large_server_records_at_the_import_limit() -> Result<()> {
    let (state, url, server) = serve_mock(String::new(), 2).await?;
    let sink = mixpanel_sink(&url, "local-large")?;
    let event: Event = serde_json::from_value(json!({"type":"page","userId":"u","messageId":"m",
        "timestamp":"2026-01-02T03:04:05Z","receivedAt":"2026-01-02T03:04:06Z"}))?;
    assert_eq!(sink.deliver(&vec![event; 2001]).await.unwrap().written, 2001);
    server.abort();
    let requests = state.requests.lock().unwrap();
    assert_eq!(
        requests.iter().map(|(_, b)| b.as_array().unwrap().len()).collect::<Vec<_>>(),
        [2000, 1]
    );
    Ok(())
}

#[tokio::test]
async fn mixpanel_sets_rejected_events_aside_and_shortens_long_strings() -> Result<()> {
    let (state, url, server) = serve_mock(String::new(), 4).await?;
    let sink = mixpanel_sink(&url, "local-rejected")?;
    let events = ["first", "rejected", "second"].map(|name| {
        let event = json!({"type":"track","event":name,"messageId":name,"userId":"u",
            "timestamp":"2026-01-02T03:04:05Z","receivedAt":"2026-01-02T03:04:06Z",
            "context":{"page":{"title":"é".repeat(2_000_000)}},
            "properties":{"nested":{"list":["é".repeat(300)]}}});
        event.as_object().unwrap().clone()
    });
    let counts = sink.deliver(&events).await.expect("a rejected event must not stop delivery");
    assert_eq!(counts.written, 2);
    assert_eq!(counts.rejected.iter().map(|r| r.index).collect::<Vec<_>>(), [1]);
    server.abort();
    let requests = state.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let props = &requests[0].1[0]["properties"];
    for text in [&props["current_page_title"], &props["nested"]["list"][0]] {
        assert_eq!(text.as_str().unwrap().chars().count(), 255);
    }
    Ok(())
}

/// The 2026-12-22 outage: one event the sink refuses must cost nothing but that event, which stays
/// on disk across a worker restart.
#[tokio::test]
async fn a_refused_event_is_quarantined_durably_and_later_events_are_delivered() -> Result<()> {
    let (state, url, server) = serve_mock(String::new(), 5).await?;
    let sink = || mixpanel_sink(&url, "local-poison").map(Sink::Mixpanel);
    let dir = crate::wal::scratch("poison");
    let log = Wal::open(&dir, u64::MAX, vec!["mixpanel".into()])?;
    let track = |id: &str| json!({"type":"track","event":id,"messageId":id,"userId":"u"});
    for id in ["first", "rejected", "second", "third"] {
        append(&log, "app", vec![track(id)]).await?;
    }
    let worker = prepare(&dir, "mixpanel", sink()?);
    wait(&dir, "mixpanel", 4).await?;
    worker.abort();
    let _ = worker.await;

    append(&log, "app", vec![track("rejected")]).await?;
    append(&log, "app", vec![track("fourth")]).await?;
    let worker = prepare(&dir, "mixpanel", sink()?);
    wait(&dir, "mixpanel", 6).await?;
    worker.abort();
    server.abort();

    let kept = quarantined(&dir, "mixpanel");
    assert_eq!(kept.len(), 2, "the restart keeps the first one and adds the second: {kept:?}");
    for line in &kept {
        assert_eq!(line["event"]["messageId"], "rejected");
        assert_eq!(line["event"]["userId"], "u", "the whole event is kept");
        assert_eq!(line["reason"], "sink returned HTTP 413 Payload Too Large");
    }
    let requests = state.requests.lock().unwrap();
    let delivered: Vec<_> = requests
        .iter()
        .map(|(_, body)| body.as_array().unwrap().iter().map(|e| e["event"].clone()))
        .filter(|batch| batch.clone().all(|event| event != "rejected"))
        .flatten()
        .collect();
    assert_eq!(delivered, ["first", "second", "third", "fourth"]);
    Ok(())
}

#[tokio::test]
async fn bad_credentials_hold_events_back_instead_of_quarantining_them() -> Result<()> {
    let (state, url, server) = serve_mock(String::new(), 6).await?;
    let dir = crate::wal::scratch("credentials");
    let log = Wal::open(&dir, u64::MAX, vec!["mixpanel".into()])?;
    append(&log, "app", vec![json!({"type":"track","event":"a","messageId":"a","userId":"u"})])
        .await?;
    let worker = prepare(&dir, "mixpanel", Sink::Mixpanel(mixpanel_sink(&url, "local-auth")?));
    wait_requests(&state, 3).await?;
    assert!(quarantined(&dir, "mixpanel").is_empty());
    assert_ne!(next(&dir, "mixpanel"), Some(1), "the event is not skipped");
    state.mixpanel_mode.store(2, Ordering::SeqCst);
    wait(&dir, "mixpanel", 1).await?;
    worker.abort();
    server.abort();
    Ok(())
}

#[tokio::test]
async fn a_worker_that_panics_or_cannot_start_is_restarted_while_the_log_takes_writes() -> Result<()>
{
    let (_state, url, server) = serve_mock(String::new(), 2).await?;
    let dir = crate::wal::scratch("supervise");
    let log = Wal::open(&dir, u64::MAX, vec!["mixpanel".into()])?;
    fs::write(dir.join("mixpanel.cursor"), "not a cursor")?;
    let starts = Arc::new(AtomicU8::new(0));
    let worker = tokio::spawn({
        let (dir, starts) = (dir.clone(), starts.clone());
        async move {
            delivery::supervise("mixpanel", || {
                let first = starts.fetch_add(1, Ordering::SeqCst) == 0;
                let (dir, url) = (dir.clone(), url.clone());
                async move {
                    assert!(!first, "a bug in the worker");
                    let sink = Sink::Mixpanel(mixpanel_sink(&url, "local-supervise")?);
                    delivery::run(&dir, "mixpanel", ["app".into()].into(), sink).await
                }
            })
            .await
        }
    });
    timeout(Duration::from_secs(20), async {
        while starts.load(Ordering::SeqCst) < 3 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    assert!(!worker.is_finished());
    append(&log, "app", vec![json!({"type":"track","event":"a","messageId":"a","userId":"u"})])
        .await?;
    assert!(log.ready());
    fs::remove_file(dir.join("mixpanel.cursor"))?;
    wait(&dir, "mixpanel", 1).await?;
    worker.abort();
    server.abort();
    Ok(())
}

#[tokio::test]
async fn a_rejected_profile_is_quarantined_and_does_not_hold_back_the_log() -> Result<()> {
    let (state, url, server) = serve_mock(String::new(), 3).await?;
    let dir = crate::wal::scratch("profile");
    let log = Wal::open(&dir, u64::MAX, vec!["mixpanel".into()])?;
    append(&log, "app", vec![json!({"type":"group","groupId":"g","messageId":"g"})]).await?;
    append(&log, "app", vec![json!({"type":"track","event":"a","messageId":"a","userId":"u"})])
        .await?;
    let worker = prepare(&dir, "mixpanel", Sink::Mixpanel(mixpanel_sink(&url, "local-group")?));
    wait(&dir, "mixpanel", 2).await?;
    worker.abort();
    server.abort();
    let kept = quarantined(&dir, "mixpanel");
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0]["event"]["groupId"], "g");
    let requests = state.requests.lock().unwrap();
    assert_eq!(requests.iter().map(|(route, _)| route).collect::<Vec<_>>(), ["groups", "import"]);
    Ok(())
}

#[tokio::test]
async fn mixpanel_sets_malformed_events_aside_and_delivers_the_rest() -> Result<()> {
    let (state, url, server) = serve_mock(String::new(), 2).await?;
    let dir = crate::wal::scratch("malformed");
    let log = Wal::open(&dir, u64::MAX, vec!["mixpanel".into()])?;
    let track = |id: &str| json!({"type":"track","event":id,"messageId":id,"userId":"u"});
    append(&log, "website", vec![track("first")]).await?;
    append(&log, "website", vec![json!({"type":"group","messageId":"g","context":{}})]).await?;
    append(
        &log,
        "website",
        vec![
            json!({"type":"identify","messageId":"i","timestamp":"not a time","userId":"u"}),
            json!({"type":"alias","messageId":"a","userId":"u"}),
            json!({"type":"track","messageId":"nameless","userId":"u"}),
            track("second"),
        ],
    )
    .await?;
    let worker = prepare(&dir, "mixpanel", Sink::Mixpanel(mixpanel_sink(&url, "local-drop")?));
    wait(&dir, "mixpanel", 3).await?;
    worker.abort();
    server.abort();
    let requests = state.requests.lock().unwrap();
    let events: Vec<_> = requests
        .iter()
        .filter(|(route, _)| route == "import")
        .flat_map(|(_, body)| body.as_array().unwrap().iter().map(|e| e["event"].clone()))
        .collect();
    assert_eq!(events, ["first", "second"]);
    let kept = quarantined(&dir, "mixpanel");
    let ids: Vec<_> = kept.iter().map(|line| &line["event"]["messageId"]).collect();
    assert_eq!(ids, ["g", "i", "a", "nameless"]);
    assert!(requests.iter().all(|(route, _)| route == "import"), "no profile updates sent");
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated ClickHouse"]
async fn unmapped_fields_do_not_block_clickhouse_delivery() -> Result<()> {
    let ch = env::var("TEST_CLICKHOUSE_URL")?;
    let id = uuid::Uuid::new_v4().simple();
    let dir = crate::wal::scratch("unmapped");
    let table = format!("events_{id}");
    let group = "unmapped".to_owned();
    sql(
        &ch,
        &format!(
        "CREATE TABLE default.{table} (message_id String, timestamp DateTime64(6),
         received_at DateTime64(6), type String, event String, credits_cost Int64, flag UInt8,
         _unmapped_data String, unmapped_column_count Int64) ENGINE = MergeTree ORDER BY message_id"
    ),
    )
    .await?;
    let new_sink = || {
        ClickHouse::new(
            &ch,
            "default".into(),
            table.clone(),
            Some(("analytics-test".into(), "analytics-test".into())),
        )?
        .with_string_column_prefixes("experiment_")
    };
    let event = |id, properties| json!({"messageId":id,"type":"track","event":"fixture","properties":properties});
    let stream = Wal::open(&dir, u64::MAX, vec![])?;
    let before = prepare(&dir, &group, Sink::ClickHouse(new_sink()?));
    append(&stream, "app", vec![event("01", json!({"credits_cost":1}))]).await?;
    wait(&dir, &group, 1).await?;
    before.abort();
    let _ = before.await;

    let mut extra =
        Event::from_iter((0..66).map(|i| (format!("experiment_f{i:02}"), json!("variant"))));
    extra.extend([
        ("context_client_ids_ga4_session_ids_new".into(), json!("fixture-session")),
        ("credits_cost".into(), json!(0.25)),
        ("flag".into(), json!(256)),
        ("_unmapped_data".into(), json!("caller field")),
        ("unmapped_column_count".into(), json!(99)),
    ]);
    append(&stream, "app", vec![event("02", json!(extra))]).await?;
    append(&stream, "app", vec![event("03", json!({"credits_cost":7.0,"flag":true}))]).await?;
    let after = prepare(&dir, &group, Sink::ClickHouse(new_sink()?));
    let result = wait(&dir, &group, 3).await;
    after.abort();
    let _ = after.await;
    result?;

    let rows = sql(&ch, &format!(
        "SELECT message_id, credits_cost, flag, _unmapped_data, unmapped_column_count, experiment_f00
         FROM default.{table} ORDER BY message_id FORMAT JSONEachRow"
    )).await?;
    let rows = rows
        .lines()
        .map(serde_json::from_str::<Value>)
        .collect::<std::result::Result<Vec<_>, _>>()?;
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0]["message_id"], "01");
    assert_eq!(rows[1]["message_id"], "02");
    assert_eq!(rows[1]["experiment_f00"], "variant");
    assert_eq!(rows[1]["unmapped_column_count"], 7);
    let unmapped: Value = serde_json::from_str(rows[1]["_unmapped_data"].as_str().unwrap())?;
    assert_eq!(
        unmapped,
        json!({
            "context_client_ids_ga4_session_ids_new":"fixture-session",
            "credits_cost":0.25,"flag":256,"_unmapped_data":"caller field","unmapped_column_count":99,
            "experiment_f64":"variant","experiment_f65":"variant"
        })
    );
    assert_eq!(rows[2]["message_id"], "03");
    assert_eq!(rows[2]["credits_cost"], 7);
    assert_eq!(rows[2]["flag"], 1);
    assert_eq!(rows[2]["unmapped_column_count"], 0);

    sql(&ch, &format!("SYSTEM STOP MERGES default.{table}")).await?;
    let parts = format!(
        "SELECT count() FROM system.parts WHERE active AND database='default' AND table='{table}'"
    );
    let before: usize = sql(&ch, &parts).await?.parse()?;
    let stream = Arc::new(stream);
    queue(&stream, (0..300).map(|i| event("queued", json!({"credits_cost":i})))).await?;
    let worker = prepare(&dir, &group, Sink::ClickHouse(new_sink()?));
    wait(&dir, &group, 303).await?;
    append(&stream, "app", vec![event("tail", json!({}))]).await?;
    timeout(Duration::from_millis(1500), wait(&dir, &group, 304))
        .await
        .context("a burst tail must not wait for the full two-second window")??;
    worker.abort();
    assert_eq!(sql(&ch, &parts).await?.parse::<usize>()?, before + 2);
    assert_eq!(sql(&ch, &format!("SELECT count(), uniqExact(credits_cost) FROM default.{table} WHERE message_id='queued'")).await?, "300\t300");
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated ClickHouse"]
async fn clickhouse_quarantines_only_the_rows_it_cannot_store() -> Result<()> {
    let ch = env::var("TEST_CLICKHOUSE_URL")?;
    let dir = crate::wal::scratch("clickhouse-poison");
    let table = format!("events_{}", uuid::Uuid::new_v4().simple());
    sql(
        &ch,
        &format!(
            "CREATE TABLE default.{table} (message_id String, timestamp DateTime64(6), type String,
         event String, dropped String, _unmapped_data String,
         CONSTRAINT short CHECK length(event) < 20) ENGINE = MergeTree ORDER BY message_id"
        ),
    )
    .await?;
    let auth = || Some(("analytics-test".into(), "analytics-test".into()));
    let mut sink = ClickHouse::new(&ch, "default".into(), table.clone(), auth())?;
    let event = |id: usize, name: &str, at: &str| {
        let event = json!({"messageId":id.to_string(),"type":"track","event":name,"timestamp":at,
            "properties":{"dropped":"x"}});
        event.as_object().unwrap().clone()
    };
    let at = "2026-12-22T10:17:46Z";
    let events: Vec<_> = (0..300)
        .map(|id| match id {
            7 => event(id, "ok", "not a time"),
            201 => event(id, "longer than the constraint", at),
            _ => event(id, "ok", at),
        })
        .collect();
    let counts = sink.deliver(&events).await.expect("bad rows must not stop delivery");
    assert_eq!(counts.rejected.iter().map(|r| r.index).collect::<Vec<_>>(), [7, 201]);
    assert_eq!(counts.written, 298);
    let count = format!("SELECT count(), uniqExact(message_id) FROM default.{table}");
    assert_eq!(sql(&ch, &count).await?, "298\t298");

    sql(&ch, &format!("ALTER TABLE default.{table} DROP COLUMN dropped")).await?;
    let counts = sink.deliver(&events[10..20]).await.expect("a schema change is not a bad row");
    assert_eq!((counts.written, counts.rejected.len()), (10, 0));

    sql(&ch, &format!("DROP TABLE default.{table}")).await?;
    let worker = prepare(&dir, "clickhouse", Sink::ClickHouse(sink));
    let log = Wal::open(&dir, u64::MAX, vec![])?;
    append(&log, "app", vec![json!(events[0])]).await?;
    sleep(Duration::from_secs(4)).await;
    assert!(quarantined(&dir, "clickhouse").is_empty(), "a missing table is not a bad row");
    assert_ne!(next(&dir, "clickhouse"), Some(1));
    worker.abort();
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated ClickHouse"]
async fn local_delivery_contract() -> Result<()> {
    let ch = env::var("TEST_CLICKHOUSE_URL")?;
    let dir = crate::wal::scratch("delivery");
    let warehouse_cursor = "clickhouse".to_owned();
    let mixpanel_cursor = "mixpanel".to_owned();
    let (state, url, server) = serve_mock(ch.clone(), 0).await?;

    for table in ["events", "replay"] {
        sql(&ch, &format!("CREATE TABLE default.{table} ({SCHEMA}) ENGINE = ReplacingMergeTree ORDER BY (timestamp, message_id)")).await?;
        sql(&ch, &format!("SYSTEM STOP MERGES default.{table}")).await?;
    }
    let warehouse = |table: &str| {
        Ok::<_, anyhow::Error>(Sink::ClickHouse(ClickHouse::new(
            &format!("{url}/clickhouse"),
            "default".into(),
            table.into(),
            None,
        )?))
    };
    let mix = |project: &str| mixpanel_sink(&url, project).map(Sink::Mixpanel);
    let stream = Wal::open(&dir, u64::MAX, vec![])?;
    append(
        &stream,
        "staging",
        vec![json!({"type":"track","event":"test only","messageId":"staging","userId":"staging"})],
    )
    .await?;

    let signup = |id: &str, when: &str, medium: &str| {
        json!({
            "type":"track", "event":"[app]signup:trial:start", "messageId":id, "timestamp":when,
            "userId":"new-user", "context":{"groupId":"workspace","library":{"name":"analytics-python","version":"2.4.0"}},
            "properties":{"organizationId":"workspace","utm_source":"newsletter","utm_medium":medium,
                          "utm_campaign":"launch","utm_term":"search","utm_content":"hero",
                          "peopleFilters":{"countries":["DK","SE"],"countriesTotal":2}},
        })
    };
    append(
        &stream,
        "app",
        vec![
            signup("trial-new", "2026-11-30T09:00:00.000000Z", "new"),
            signup("trial-old", "2026-11-29T09:00:00.000000Z", "old"),
        ],
    )
    .await?;
    append(&stream, "website", vec![
        json!({"type":"page","messageId":"visit","anonymousId":"anon-browser","writeKey":"marketing-test:***",
               "context":{"campaign":{"source":"search"},"page":{"url":"https://example.test/"}},
               "properties":{"experiment_home-hero":"challenger"}}),
        json!({"type":"track","event":"signup_click","messageId":"click","anonymousId":"anon-browser",
               "properties":{"experiment_home-hero":"challenger"}}),
    ]).await.map_err(|err| err.context("publish website fixture"))?;
    append(&stream, "app", vec![
        json!({"type":"identify","userId":"new-user","anonymousId":"anon-browser","messageId":"identity",
               "traits":{"name":"New User"},"context":{"groupId":"workspace","campaign":{"name":"launch"},
               "page":{"referrer":"https://example.test/","referring_domain":"example.test"}}}),
        json!({"type":"group","messageId":"company","groupId":"workspace","userId":"new-user","traits":{"name":"Example Org"}}),
        json!({"type":"page","userId":"new-user","groupId":"workspace","messageId":"app-page","anonymousId":"anon-app",
               "context":{"library":{"name":"@jitsu/js"}}}),
        json!({"type":"track","event":"[test]extension","userId":"new-user","messageId":"extension",
               "context":{"groupId":"workspace","library":{"name":"example-extension"}}}),
    ]).await?;

    let ch_worker = prepare(&dir, &warehouse_cursor, warehouse("events")?);
    let mx_worker = prepare(&dir, &mixpanel_cursor, mix("local-primary")?);
    wait(&dir, &warehouse_cursor, 4).await?;
    wait(&dir, &mixpanel_cursor, 1).await?;
    assert_eq!(sql(&ch, "SELECT count() FROM events").await?, "16");
    assert_eq!(sql(&ch, "SELECT count() FROM events FINAL").await?, "8");
    assert_eq!(
        sql(&ch, "SELECT count() FROM system.parts WHERE database='default' AND table='events' AND active").await?,
        "2"
    );
    timeout(Duration::from_secs(3), async {
        while state.requests.lock().unwrap().len() < 2 {
            sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .context("Mixpanel must retry while ClickHouse progresses")?;
    {
        let requests = state.requests.lock().unwrap();
        assert_eq!(requests[0], requests[1]);
    }
    assert_eq!(sql(&ch, "SELECT count() FROM events WHERE message_id='staging'").await?, "0");
    assert_eq!(
        sql(
            &ch,
            r#"SELECT uniqIf(anonymous_id,type='page' AND write_key LIKE 'marketing-test%'),
        countIf(event='signup_click' AND `experiment_home-hero`='challenger') FROM events FINAL"#
        )
        .await?,
        "1\t1"
    );
    assert_eq!(sql(&ch, r#"SELECT user_id, organization_id,
        argMin(tuple(utm_source,utm_medium,utm_campaign,utm_term,utm_content),tuple(timestamp,message_id))
        FROM events FINAL WHERE event='[app]signup:trial:start' AND type='track'
          AND context_library_name='analytics-python' GROUP BY user_id, organization_id"#).await?,
        "new-user\tworkspace\t('newsletter','old','launch','search','hero')");
    assert_eq!(
        sql(
            &ch,
            r#"SELECT context_group_id, people_filters_countries, people_filters_countries_total
        FROM events FINAL WHERE message_id='trial-old'"#
        )
        .await?,
        "workspace\t[\"DK\",\"SE\"]\t2"
    );
    assert_eq!(sql(&ch, "SELECT formatDateTime(timestamp, '%f'), context_group_id, context_library_name FROM events FINAL WHERE message_id='extension'").await?,
        "123456\tworkspace\texample-extension");
    assert_eq!(
        sql(&ch, "SELECT group_id, context_group_id FROM events FINAL WHERE message_id='app-page'")
            .await?,
        "workspace"
    );
    assert_eq!(sql(&ch, "SELECT context_group_id, context_group_name FROM events FINAL WHERE message_id='company'").await?, "workspace\tExample Org");

    state.mixpanel_mode.store(1, Ordering::SeqCst);
    let sent = state.requests.lock().unwrap().len();
    wait_requests(&state, sent + 2).await?;
    assert!(!mx_worker.is_finished(), "an unconfirmed import must not end the worker");
    assert_eq!(next(&dir, &mixpanel_cursor), Some(1));

    state.mixpanel_mode.store(2, Ordering::SeqCst);
    wait(&dir, &mixpanel_cursor, 4).await?;
    {
        let requests = state.requests.lock().unwrap();
        let payload = |event: &str| {
            requests
                .iter()
                .filter(|(route, _)| route == "import")
                .flat_map(|(_, data)| data.as_array().unwrap())
                .find(|item| item["event"] == event)
                .unwrap()
        };
        let signup = &requests[0].1[1]["properties"];
        assert_eq!(signup["$insert_id"], "a6dc57916ffab4de872407d5afa779c0");
        assert_eq!(signup["distinct_id"], "new-user");
        assert_eq!(signup["organizationId"], "workspace");
        let visit = &payload("$mp_web_page_view")["properties"];
        assert_eq!(visit["distinct_id"], "$device:anon-browser");
        assert_eq!(visit["$current_url"], "https://example.test/");
        assert_eq!(visit["utm_source"], "search");
        assert!(payload("signup_click")["properties"].get("$user_id").is_none());
        let group = requests.iter().find(|(route, _)| route == "groups").unwrap();
        assert_eq!(group.1[0]["$group_key"], "organizationId");
        assert_eq!(group.1[0]["$group_id"], "workspace");
        assert_eq!(group.1[0]["$set"]["$name"], "Example Org");
        let profile = requests.iter().find(|(route, _)| route == "engage").unwrap();
        assert_eq!(profile.1[0]["$distinct_id"], "new-user");
        assert_eq!(profile.1[0]["$set"]["$name"], "New User");
        assert_eq!(profile.1[1]["$set_once"]["initial_utm_campaign"], "launch");
        assert_eq!(profile.1[2]["$union"]["organizationId"], json!(["workspace"]));
    }

    ch_worker.abort();
    let _ = ch_worker.await;
    mx_worker.abort();
    let _ = mx_worker.await;
    let before_resume = state.requests.lock().unwrap().len();
    append(&stream, "app", vec![json!({
        "type":"track","event":"[test]API","messageId":"resume",
        "userId":"api-token","properties":{"apiTokenId":"api-token","organizationId":"workspace"},
    })]).await?;
    let ch_worker = prepare(&dir, &warehouse_cursor, warehouse("events")?);
    let mx_worker = prepare(&dir, &mixpanel_cursor, mix("local-primary")?);
    wait(&dir, &warehouse_cursor, 5).await?;
    wait(&dir, &mixpanel_cursor, 5).await?;
    assert_eq!(sql(&ch, "SELECT count() FROM events FINAL").await?, "9");
    {
        let requests = state.requests.lock().unwrap();
        assert_eq!(requests.len(), before_resume + 1);
        assert_eq!(requests.last().unwrap().1[0]["properties"]["$user_id"], "api-token");
    }

    let replay_cursor = "clickhouse-replay".to_owned();
    let profile_replay_cursor = "mixpanel-replay".to_owned();
    let replay = prepare(&dir, &replay_cursor, warehouse("replay")?);
    let before_replay = state.requests.lock().unwrap().len();
    let profile_replay = prepare(&dir, &profile_replay_cursor, mix("local-replay")?);
    wait(&dir, &replay_cursor, 5).await?;
    wait(&dir, &profile_replay_cursor, 5).await?;
    let projection =
        |table| format!("SELECT * FROM {table} FINAL ORDER BY message_id FORMAT JSONEachRow");
    assert_eq!(sql(&ch, &projection("events")).await?, sql(&ch, &projection("replay")).await?);
    {
        let requests = state.requests.lock().unwrap();
        assert_eq!(requests[before_replay], requests[0]);
        assert_eq!(requests.last().unwrap().1[0]["properties"]["$user_id"], "api-token");
    }
    replay.abort();
    let _ = replay.await;
    profile_replay.abort();
    let _ = profile_replay.await;
    let second = prepare(&dir, &warehouse_cursor, warehouse("events")?);
    let error = timeout(Duration::from_secs(5), second).await??.unwrap_err();
    assert!(
        error.to_string().contains("cursor already in use"),
        "a second worker on one cursor must be refused: {error:#}"
    );

    append(
        &stream,
        "app",
        vec![json!({
            "type":"track","event":"[test]schema change","messageId":"unmapped",
            "userId":"new-user","properties":{"verifiedNewField":"keep me"},
        })],
    )
    .await?;
    wait(&dir, &warehouse_cursor, 6).await?;
    assert_eq!(
        sql(
            &ch,
            "SELECT JSONExtractString(_unmapped_data, 'verified_new_field') FROM events FINAL WHERE message_id='unmapped'"
        )
        .await?,
        "keep me",
        "an unknown field is kept in _unmapped_data instead of blocking delivery"
    );
    ch_worker.abort();
    mx_worker.abort();
    server.abort();
    Ok(())
}
