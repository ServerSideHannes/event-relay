//! Runs two real `event-relay deliver mixpanel` processes in one consumer group and kills the
//! active one without a graceful leave. Needs an isolated Kafka (`TEST_KAFKA_BOOTSTRAP_SERVERS`).
use std::{
    collections::BTreeSet,
    env,
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use axum::{Json, Router, extract::State, routing::post};
use rdkafka::{
    ClientConfig,
    admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
    client::DefaultClientContext,
    producer::{FutureProducer, FutureRecord},
};
use serde_json::{Value, json};
use tokio::{net::TcpListener, time::sleep};

type Imports = Arc<Mutex<Vec<String>>>;

async fn import(State(seen): State<Imports>, Json(body): Json<Value>) -> Json<Value> {
    let mut seen = seen.lock().unwrap();
    for event in body.as_array().unwrap() {
        seen.push(
            event["properties"]["$insert_id"]
                .as_str()
                .unwrap()
                .to_owned(),
        );
    }
    Json(json!({"num_records_imported": body.as_array().unwrap().len()}))
}

async fn mock() -> (String, Imports) {
    let seen = Imports::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let app = Router::new()
        .route("/import", post(import))
        .with_state(seen.clone());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (url, seen)
}

fn replica(bootstrap: &str, topic: &str, group: &str, sink: &str) -> Child {
    Command::new(env!("CARGO_BIN_EXE_event-relay"))
        .args(["deliver", "mixpanel"])
        .env("ANALYTICS_KAFKA_BOOTSTRAP_SERVERS", bootstrap)
        .env("ANALYTICS_KAFKA_TOPIC", topic)
        .env("ANALYTICS_DELIVERY_SOURCES", "app")
        .env("ANALYTICS_DELIVERY_GROUP", group)
        .env("ANALYTICS_SINK_URL", sink)
        .env("ANALYTICS_MIXPANEL_PROJECT_ID", "local-failover")
        .env("ANALYTICS_MIXPANEL_TOKEN", "local-token")
        .env("ANALYTICS_MIXPANEL_USER", "api")
        .env("ANALYTICS_MIXPANEL_PASSWORD", "test")
        .env("ANALYTICS_MIXPANEL_GROUP_KEY", "organizationId")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap()
}

async fn until(what: &str, limit: Duration, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < limit, "timed out waiting for {what}");
        sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test]
#[ignore = "requires an isolated Kafka"]
async fn standby_takes_over_after_the_active_replica_is_killed() {
    let bootstrap = env::var("TEST_KAFKA_BOOTSTRAP_SERVERS").unwrap();
    let topic = format!("event-relay-kill-{}", uuid::Uuid::new_v4());
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .create()
        .unwrap();
    admin
        .create_topics(
            &[NewTopic::new(&topic, 1, TopicReplication::Fixed(1))],
            &AdminOptions::new(),
        )
        .await
        .unwrap();
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .create()
        .unwrap();
    let publish = |ids: Vec<String>| {
        let (producer, topic) = (producer.clone(), topic.clone());
        async move {
            for id in ids {
                let record = json!({"version":1,"source":"app","events":[{
                    "type":"track","event":"kill","messageId":id,"userId":"user",
                    "timestamp":"2026-12-01T10:00:00Z","receivedAt":"2026-12-01T10:00:00Z"}]});
                producer
                    .send(
                        FutureRecord::<(), _>::to(&topic)
                            .partition(0)
                            .payload(&record.to_string()),
                        Duration::from_secs(10),
                    )
                    .await
                    .unwrap();
            }
        }
    };
    let group = format!("{topic}-mixpanel");
    let (url_a, seen_a) = mock().await;
    let (url_b, seen_b) = mock().await;
    publish((0..3).map(|i| format!("before-{i}")).collect()).await;
    let mut a = replica(&bootstrap, &topic, &group, &url_a);
    let mut b = replica(&bootstrap, &topic, &group, &url_b);
    let delivered = |seen: &Imports| seen.lock().unwrap().len();
    until("the first three records", Duration::from_secs(30), || {
        delivered(&seen_a) + delivered(&seen_b) == 3
    })
    .await;
    sleep(Duration::from_secs(2)).await;
    assert!(
        delivered(&seen_a) == 3 || delivered(&seen_b) == 3,
        "exactly one replica may deliver: a={} b={}",
        delivered(&seen_a),
        delivered(&seen_b)
    );
    let (active, standby, standby_seen) = if delivered(&seen_a) == 3 {
        (&mut a, &mut b, &seen_b)
    } else {
        (&mut b, &mut a, &seen_a)
    };

    active.kill().unwrap();
    active.wait().unwrap();
    publish((0..2).map(|i| format!("after-{i}")).collect()).await;
    until("the standby to take over", Duration::from_secs(40), || {
        delivered(standby_seen) == 2
    })
    .await;

    let all: Vec<String> = [&seen_a, &seen_b]
        .iter()
        .flat_map(|seen| seen.lock().unwrap().clone())
        .collect();
    assert_eq!(all.len(), 5, "no record may be lost or repeated: {all:?}");
    assert_eq!(all.iter().collect::<BTreeSet<_>>().len(), 5);

    Command::new("kill")
        .args(["-TERM", &standby.id().to_string()])
        .status()
        .unwrap();
    let start = Instant::now();
    while standby.try_wait().unwrap().is_none() {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "SIGTERM must stop the replica"
        );
        sleep(Duration::from_millis(100)).await;
    }
    assert!(standby.wait().unwrap().success());
}
