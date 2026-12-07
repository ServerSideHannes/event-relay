use std::{
    env,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU8, AtomicU16, Ordering},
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
use rdkafka::{
    ClientConfig, Offset, TopicPartitionList,
    admin::{AdminClient, AdminOptions},
    client::DefaultClientContext,
    consumer::{BaseConsumer, CommitMode, Consumer},
};
use serde_json::{Value, json};
use tokio::{
    net::TcpListener,
    task::JoinHandle,
    time::{sleep, timeout},
};

use crate::{
    delivery::{self, Event, Sink, clickhouse::ClickHouse, mixpanel::Mixpanel},
    kafka::Stream,
};

struct Mock {
    clickhouse: String,
    lost_insert_response: AtomicBool,
    rejected_insert: AtomicU16,
    mixpanel_mode: AtomicU8,
    requests: Mutex<Vec<(String, Value)>>,
}

async fn clickhouse(
    State(state): State<Arc<Mock>>,
    RawQuery(query): RawQuery,
    body: Bytes,
) -> Response {
    let resp = reqwest::Client::new()
        .post(format!(
            "{}?{}",
            state.clickhouse,
            query.unwrap_or_default()
        ))
        .basic_auth("analytics-test", Some("analytics-test"))
        .body(body)
        .send()
        .await
        .unwrap();
    let status = resp.status();
    let body = resp.bytes().await.unwrap();
    if !status.is_success() {
        state
            .rejected_insert
            .store(status.as_u16(), Ordering::SeqCst);
    }
    if status.is_success() && !state.lost_insert_response.swap(true, Ordering::SeqCst) {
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

fn prepare(bootstrap: &str, stream: &str, group: &str, sink: Sink) -> JoinHandle<Result<()>> {
    let (bootstrap, stream, group) = (bootstrap.to_owned(), stream.to_owned(), group.to_owned());
    tokio::spawn(async move {
        delivery::run(
            &bootstrap,
            &stream,
            &group,
            ["app".into(), "website".into()].into(),
            sink,
        )
        .await
    })
}

fn group_consumer(bootstrap: &str, group: &str) -> Result<BaseConsumer> {
    Ok(ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .set("group.id", group)
        .create()?)
}

fn next(bootstrap: &str, stream: &str, group: &str) -> Option<i64> {
    let mut partitions = TopicPartitionList::new();
    partitions.add_partition(stream, 0);
    let committed = group_consumer(bootstrap, group)
        .ok()?
        .committed_offsets(partitions, Duration::from_secs(3))
        .ok()?;
    match committed.find_partition(stream, 0)?.offset() {
        Offset::Offset(offset) => Some(offset),
        _ => None,
    }
}

async fn wait(bootstrap: &str, stream: &str, group: &str, offset: i64) -> Result<()> {
    timeout(Duration::from_secs(20), async {
        while next(bootstrap, stream, group) != Some(offset) {
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .with_context(|| {
        format!(
            "group {group} should checkpoint {offset}, found {:?}",
            next(bootstrap, stream, group)
        )
    })?;
    Ok(())
}

async fn append(stream: &Stream, source: &str, mut events: Vec<Value>) -> Result<()> {
    for event in &mut events {
        event["receivedAt"] = json!("2026-12-01T10:00:00.500000Z");
        if event["timestamp"].is_null() {
            event["timestamp"] = json!("2026-12-01T10:00:00.123456Z");
        }
    }
    stream
        .publish(&serde_json::to_vec(
            &json!({"version":1,"source":source,"events":events}),
        )?)
        .await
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
    people_filters_countries String, people_filters_countries_total Int64
"#;

#[tokio::test]
async fn mixpanel_filters_bots_and_emits_replayable_identify_events() -> Result<()> {
    let state = Arc::new(Mock {
        clickhouse: String::new(),
        lost_insert_response: AtomicBool::new(false),
        rejected_insert: AtomicU16::new(0),
        mixpanel_mode: AtomicU8::new(2),
        requests: Mutex::new(Vec::new()),
    });
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let sink = Mixpanel::new(
        &format!("http://{}", listener.local_addr()?),
        "local-identify".into(),
        "local-token".into(),
        ("api".into(), "test".into()),
        "organizationId".into(),
    )?
    .with_options(true, true);
    let server = Router::new()
        .route("/{route}", post(mixpanel))
        .with_state(state.clone());
    let server = tokio::spawn(async move { axum::serve(listener, server).await.unwrap() });
    let events = [
        json!({"type":"track","context":{"userAgent":"Mozilla HEADLESS browser"}}),
        json!({"type":"identify","userId":"fixture-user","anonymousId":"fixture-device",
               "messageId":"fixture-identify","timestamp":"2026-01-02T03:04:05Z",
               "receivedAt":"2026-01-02T03:04:06Z"}),
    ]
    .map(|event| event.as_object().unwrap().clone());
    for _ in 0..2 {
        let counts = sink
            .deliver(&events)
            .await
            .expect("filtered events must not block delivery");
        assert_eq!(
            (counts.written, counts.bot_filtered, counts.profile_updates),
            (1, 1, 1)
        );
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

#[tokio::test]
#[ignore = "requires isolated ClickHouse"]
async fn json_payload_accepts_open_ended_events() -> Result<()> {
    let ch = env::var("TEST_CLICKHOUSE_URL")?;
    let id = uuid::Uuid::new_v4().simple();
    let table = format!("events_{id}");
    sql(
        &ch,
        &format!(
            "CREATE TABLE default.{table} (payload String,
             message_id String MATERIALIZED JSONExtractString(payload, 'messageId'),
             event String MATERIALIZED JSONExtractString(payload, 'event'),
             context_user_agent String MATERIALIZED JSONExtractString(payload, 'context', 'userAgent'))
             ENGINE = MergeTree ORDER BY message_id"
        ),
    )
    .await?;

    let sink = ClickHouse::new(
        &ch,
        "default".into(),
        table.clone(),
        Some(("analytics-test".into(), "analytics-test".into())),
    )?
    .with_json_payload();
    let timestamp = chrono::Utc::now().to_rfc3339();
    let event = json!({
        "timestamp": timestamp, "receivedAt": timestamp,
        "messageId": format!("{id}-1"), "type": "track", "event": "ordinary",
        "anonymousId": "visitor", "userId": "test-user", "requestIp": "192.0.2.1",
        "context": {"ip": "192.0.2.1", "userAgent": "test", "locale": "en"},
        "properties": {"nested": {"countries": ["DK", "SE"]}}
    });
    let later = json!({
        "timestamp": timestamp, "receivedAt": timestamp,
        "messageId": format!("{id}-2"), "type": "page",
        "context": {"page": {"title": "test"}}
    });
    for input in [&event, &later] {
        sink.deliver(&[input.as_object().unwrap().clone()])
            .await
            .expect("ClickHouse must acknowledge the event");
    }
    let rows = sql(
        &ch,
        &format!("SELECT payload, event, context_user_agent FROM default.{table} WHERE message_id IN ('{id}-1', '{id}-2') ORDER BY message_id FORMAT JSONEachRow"),
    ).await?;
    let rows: Vec<Value> = rows
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?;
    assert_eq!(rows.len(), 2);
    assert_eq!(
        serde_json::from_str::<Value>(rows[0]["payload"].as_str().unwrap())?,
        event
    );
    assert_eq!(
        serde_json::from_str::<Value>(rows[1]["payload"].as_str().unwrap())?,
        later
    );
    assert_eq!(rows[0]["event"], "ordinary");
    assert_eq!(rows[0]["context_user_agent"], "test");
    Ok(())
}

#[tokio::test]
#[ignore = "requires isolated ClickHouse"]
async fn evolves_only_allowed_clickhouse_string_columns() -> Result<()> {
    let ch = env::var("TEST_CLICKHOUSE_URL")?;
    let table = format!("events_{}", uuid::Uuid::new_v4().simple());
    sql(
        &ch,
        &format!(
            "CREATE TABLE default.{table} (message_id String, timestamp DateTime64(6),
             type String, event String, credits_cost Int64) ENGINE = MergeTree ORDER BY message_id"
        ),
    )
    .await?;
    let sink = ClickHouse::new(
        &ch,
        "default".into(),
        table.clone(),
        Some(("analytics-test".into(), "analytics-test".into())),
    )?;
    let event = |id, properties| {
        json!({"messageId": id, "type": "track", "event": "exposure",
               "timestamp": "2026-01-02T03:04:05Z", "properties": properties})
        .as_object()
        .unwrap()
        .clone()
    };

    let failure = sink
        .deliver(&[event("00", json!({"credits_cost": 0.125}))])
        .await
        .unwrap_err();
    let delivery::Failure::Stop(error) = failure else {
        panic!("expected a terminal schema failure");
    };
    let message = format!("{error:#}");
    assert!(message.contains("column=credits_cost expected=Int64 actual=fractional_number"));
    assert!(!message.contains("0.125"));

    let first = event("01", json!({"experiment_new-hero": "variant"}));
    assert!(sink.deliver(std::slice::from_ref(&first)).await.is_err());
    let sink = sink.with_string_column_prefixes("experiment_")?;
    sink.deliver(&[first, event("02", json!({}))])
        .await
        .expect("add the first matching column and deliver the batch");
    sink.deliver(&[event("03", json!({"experiment_next": "control"}))])
        .await
        .expect("refresh the column cache for the next new column");
    for properties in [
        json!({"unmanaged": "no"}),
        json!({"experiment_number": 1}),
        json!({"experiment_bad\u{0060}": "no"}),
        Value::Object(
            (0..65)
                .map(|id| (format!("experiment_bulk_{id}"), json!("no")))
                .collect(),
        ),
    ] {
        assert!(sink.deliver(&[event("04", properties)]).await.is_err());
    }
    assert_eq!(
        sql(&ch, &format!(
            "SELECT message_id, `experiment_new-hero`, experiment_next FROM default.{table} ORDER BY message_id"
        )).await?,
        "01\tvariant\t\n02\t\t\n03\t\tcontrol"
    );
    assert_eq!(
        sql(&ch, &format!(
            "SELECT count() FROM system.columns WHERE database = 'default' AND table = '{table}'"
        )).await?,
        "7"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires isolated Kafka and ClickHouse"]
async fn unmapped_fields_do_not_block_clickhouse_cursor() -> Result<()> {
    let bootstrap = env::var("TEST_KAFKA_BOOTSTRAP_SERVERS")?;
    let ch = env::var("TEST_CLICKHOUSE_URL")?;
    let id = uuid::Uuid::new_v4().simple();
    let topic = format!("event-relay-unmapped-{id}");
    let table = format!("events_{id}");
    let dir = Scratch(env::temp_dir().join(&topic));
    fs::create_dir(&dir.0)?;
    let cursor = dir.0.join("cursor.json");
    super::create_topic(&bootstrap, &topic).await?;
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
    let stream = Stream::new(bootstrap.clone(), topic.clone())?;
    let before = prepare(&bootstrap, &topic, &cursor, Sink::ClickHouse(new_sink()?));
    append(&stream, "app", vec![event("01", json!({"credits_cost":1}))]).await?;
    wait(&cursor, 1).await?;
    before.abort();
    let _ = before.await;

    let mut extra =
        Event::from_iter((0..66).map(|i| (format!("experiment_f{i:02}"), json!("variant"))));
    extra.extend([
        (
            "context_client_ids_ga4_session_ids_new".into(),
            json!("fixture-session"),
        ),
        ("credits_cost".into(), json!(0.25)),
        ("flag".into(), json!(256)),
        ("_unmapped_data".into(), json!("caller field")),
        ("unmapped_column_count".into(), json!(99)),
    ]);
    append(&stream, "app", vec![event("02", json!(extra))]).await?;
    append(
        &stream,
        "app",
        vec![event("03", json!({"credits_cost":7.0,"flag":true}))],
    )
    .await?;
    let after = prepare(
        &bootstrap,
        &topic,
        &cursor,
        Sink::ClickHouse(new_sink()?.with_unmapped_fields()),
    );
    let result = wait(&cursor, 3).await;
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
    Ok(())
}

#[tokio::test]
#[ignore = "requires isolated Kafka and ClickHouse"]
async fn local_delivery_contract() -> Result<()> {
    let bootstrap = env::var("TEST_KAFKA_BOOTSTRAP_SERVERS")?;
    let ch = env::var("TEST_CLICKHOUSE_URL")?;
    let id = uuid::Uuid::new_v4();
    let name = format!("event-relay-delivery-{id}");
    super::create_topic(&bootstrap, &name).await?;
    let warehouse_cursor = format!("{name}-clickhouse");
    let mixpanel_cursor = format!("{name}-mixpanel");
    let state = Arc::new(Mock {
        clickhouse: ch.clone(),
        lost_insert_response: AtomicBool::new(false),
        rejected_insert: AtomicU16::new(0),
        mixpanel_mode: AtomicU8::new(0),
        requests: Mutex::new(Vec::new()),
    });
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let server = Router::new()
        .route("/clickhouse", post(clickhouse))
        .route("/{route}", post(mixpanel))
        .with_state(state.clone());
    let server = tokio::spawn(async move { axum::serve(listener, server).await.unwrap() });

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
    let mix = |project: &str| {
        Ok::<_, anyhow::Error>(Sink::Mixpanel(Mixpanel::new(
            &url,
            project.into(),
            "local-token".into(),
            ("api".into(), "test".into()),
            "organizationId".into(),
        )?))
    };
    let stream = Stream::new(bootstrap.clone(), name.clone())?;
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

    let ch_worker = prepare(&bootstrap, &name, &warehouse_cursor, warehouse("events")?);
    let mx_worker = prepare(&bootstrap, &name, &mixpanel_cursor, mix("local-primary")?);
    wait(&bootstrap, &name, &warehouse_cursor, 4).await?;
    wait(&bootstrap, &name, &mixpanel_cursor, 1).await?;
    assert_eq!(sql(&ch, "SELECT count() FROM events").await?, "10");
    assert_eq!(sql(&ch, "SELECT count() FROM events FINAL").await?, "8");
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
    assert_eq!(
        sql(&ch, "SELECT count() FROM events WHERE message_id='staging'").await?,
        "0"
    );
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
        sql(
            &ch,
            "SELECT group_id, context_group_id FROM events FINAL WHERE message_id='app-page'"
        )
        .await?,
        "workspace"
    );
    assert_eq!(sql(&ch, "SELECT context_group_id, context_group_name FROM events FINAL WHERE message_id='company'").await?, "workspace\tExample Org");

    state.mixpanel_mode.store(1, Ordering::SeqCst);
    let error = timeout(Duration::from_secs(10), mx_worker)
        .await??
        .unwrap_err();
    assert!(error.to_string().contains("offset 1"));
    assert!(format!("{error:#}").contains("did not confirm every imported event"));
    assert_eq!(next(&bootstrap, &name, &mixpanel_cursor), Some(1));

    state.mixpanel_mode.store(3, Ordering::SeqCst);
    let mx_worker = prepare(&bootstrap, &name, &mixpanel_cursor, mix("local-primary")?);
    let error = timeout(Duration::from_secs(10), mx_worker)
        .await??
        .unwrap_err();
    assert!(format!("{error:#}").contains("rejected a profile update"));
    assert_eq!(next(&bootstrap, &name, &mixpanel_cursor), Some(3));

    state.mixpanel_mode.store(2, Ordering::SeqCst);
    let mx_worker = prepare(&bootstrap, &name, &mixpanel_cursor, mix("local-primary")?);
    wait(&bootstrap, &name, &mixpanel_cursor, 4).await?;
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
        assert!(
            payload("signup_click")["properties"]
                .get("$user_id")
                .is_none()
        );
        let group = requests
            .iter()
            .find(|(route, _)| route == "groups")
            .unwrap();
        assert_eq!(group.1[0]["$group_key"], "organizationId");
        assert_eq!(group.1[0]["$group_id"], "workspace");
        assert_eq!(group.1[0]["$set"]["$name"], "Example Org");
        let profile = requests
            .iter()
            .find(|(route, _)| route == "engage")
            .unwrap();
        assert_eq!(profile.1[0]["$distinct_id"], "new-user");
        assert_eq!(profile.1[0]["$set"]["$name"], "New User");
        assert_eq!(profile.1[1]["$set_once"]["initial_utm_campaign"], "launch");
        assert_eq!(
            profile.1[2]["$union"]["organizationId"],
            json!(["workspace"])
        );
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
    let ch_worker = prepare(&bootstrap, &name, &warehouse_cursor, warehouse("events")?);
    let mx_worker = prepare(&bootstrap, &name, &mixpanel_cursor, mix("local-primary")?);
    wait(&bootstrap, &name, &warehouse_cursor, 5).await?;
    wait(&bootstrap, &name, &mixpanel_cursor, 5).await?;
    assert_eq!(sql(&ch, "SELECT count() FROM events FINAL").await?, "9");
    {
        let requests = state.requests.lock().unwrap();
        assert_eq!(requests.len(), before_resume + 1);
        assert_eq!(
            requests.last().unwrap().1[0]["properties"]["$user_id"],
            "api-token"
        );
    }

    let replay_cursor = format!("{name}-clickhouse-replay");
    let profile_replay_cursor = format!("{name}-mixpanel-replay");
    let replay = prepare(&bootstrap, &name, &replay_cursor, warehouse("replay")?);
    let before_replay = state.requests.lock().unwrap().len();
    let profile_replay = prepare(
        &bootstrap,
        &name,
        &profile_replay_cursor,
        mix("local-replay")?,
    );
    wait(&bootstrap, &name, &replay_cursor, 5).await?;
    wait(&bootstrap, &name, &profile_replay_cursor, 5).await?;
    let projection =
        |table| format!("SELECT * FROM {table} FINAL ORDER BY message_id FORMAT JSONEachRow");
    assert_eq!(
        sql(&ch, &projection("events")).await?,
        sql(&ch, &projection("replay")).await?
    );
    {
        let requests = state.requests.lock().unwrap();
        assert_eq!(requests[before_replay], requests[0]);
        assert_eq!(
            requests.last().unwrap().1[0]["properties"]["$user_id"],
            "api-token"
        );
    }
    replay.abort();
    let _ = replay.await;
    profile_replay.abort();
    let _ = profile_replay.await;
    let standby = prepare(&bootstrap, &name, &warehouse_cursor, warehouse("events")?);
    sleep(Duration::from_secs(2)).await;
    assert!(
        !standby.is_finished(),
        "a second replica in the group must stand by"
    );
    standby.abort();
    let _ = standby.await;

    append(
        &stream,
        "app",
        vec![json!({
            "type":"track","event":"[test]schema change","messageId":"blocked",
            "userId":"new-user","properties":{"verifiedNewField":"keep me"},
        })],
    )
    .await?;
    wait(&bootstrap, &name, &mixpanel_cursor, 6).await?;
    timeout(Duration::from_secs(5), async {
        while state.rejected_insert.load(Ordering::SeqCst) == 0 {
            sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .context("ClickHouse must reject an unknown column")?;
    assert_eq!(next(&bootstrap, &name, &warehouse_cursor), Some(5));
    assert_eq!(sql(&ch, "SELECT count() FROM events FINAL").await?, "9");
    ch_worker.abort();
    let _ = ch_worker.await;
    sql(
        &ch,
        "ALTER TABLE events ADD COLUMN verified_new_field String",
    )
    .await?;
    let ch_worker = prepare(&bootstrap, &name, &warehouse_cursor, warehouse("events")?);
    wait(&bootstrap, &name, &warehouse_cursor, 6).await?;
    assert_eq!(
        sql(
            &ch,
            "SELECT verified_new_field FROM events FINAL WHERE message_id='blocked'"
        )
        .await?,
        "keep me"
    );
    ch_worker.abort();
    mx_worker.abort();
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .create()?;
    let mut offsets = TopicPartitionList::new();
    offsets.add_partition_offset(&name, 0, Offset::Offset(1))?;
    let deleted = admin.delete_records(&offsets, &AdminOptions::new()).await?;
    deleted
        .find_partition(&name, 0)
        .context("missing low watermark")?
        .error()?;
    let expired = format!("{name}-expired");
    let mut stale = TopicPartitionList::new();
    stale.add_partition_offset(&name, 0, Offset::Offset(0))?;
    group_consumer(&bootstrap, &expired)?.commit(&stale, CommitMode::Sync)?;
    let stale = prepare(&bootstrap, &name, &expired, warehouse("replay")?);
    let error = timeout(Duration::from_secs(20), stale).await??.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("stream offset gap: wanted 0, received 1")
    );
    assert_eq!(next(&bootstrap, &name, &expired), Some(0));
    server.abort();
    Ok(())
}

async fn mixpanel_replica() -> Result<(Arc<Mock>, Mixpanel, JoinHandle<()>)> {
    let state = Arc::new(Mock {
        clickhouse: String::new(),
        lost_insert_response: AtomicBool::new(false),
        rejected_insert: AtomicU16::new(0),
        mixpanel_mode: AtomicU8::new(2),
        requests: Mutex::new(Vec::new()),
    });
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let sink = Mixpanel::new(
        &format!("http://{}", listener.local_addr()?),
        "local-failover".into(),
        "local-token".into(),
        ("api".into(), "test".into()),
        "organizationId".into(),
    )?;
    let app = Router::new()
        .route("/{route}", post(mixpanel))
        .with_state(state.clone());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    Ok((state, sink, server))
}

#[tokio::test]
#[ignore = "requires an isolated Kafka"]
async fn replicas_fail_over_without_losing_or_repeating_records() -> Result<()> {
    let bootstrap = env::var("TEST_KAFKA_BOOTSTRAP_SERVERS")?;
    let name = format!("event-relay-failover-{}", uuid::Uuid::new_v4());
    super::create_topic(&bootstrap, &name).await?;
    let stream = Stream::new(bootstrap.clone(), name.clone())?;
    let group = format!("{name}-mixpanel");
    let record =
        |id: &str| vec![json!({"type":"track","event":"failover","messageId":id,"userId":"user"})];
    for id in ["r0", "r1", "r2"] {
        append(&stream, "app", record(id)).await?;
    }
    let (first, sink_a, server_a) = mixpanel_replica().await?;
    let (second, sink_b, server_b) = mixpanel_replica().await?;
    let worker_a = prepare(&bootstrap, &name, &group, Sink::Mixpanel(sink_a));
    let worker_b = prepare(&bootstrap, &name, &group, Sink::Mixpanel(sink_b));
    wait(&bootstrap, &name, &group, 3).await?;
    let imports = |state: &Arc<Mock>| state.requests.lock().unwrap().len();
    let (leader, standby, leader_worker, standby_worker) = if imports(&first) > 0 {
        (first, second, worker_a, worker_b)
    } else {
        (second, first, worker_b, worker_a)
    };
    assert_eq!((imports(&leader), imports(&standby)), (3, 0));

    leader_worker.abort();
    let _ = leader_worker.await;
    for id in ["r3", "r4"] {
        append(&stream, "app", record(id)).await?;
    }
    wait(&bootstrap, &name, &group, 5).await?;
    assert_eq!((imports(&leader), imports(&standby)), (3, 2));
    assert!(!standby_worker.is_finished());

    standby_worker.abort();
    let _ = standby_worker.await;
    server_a.abort();
    server_b.abort();
    Ok(())
}
