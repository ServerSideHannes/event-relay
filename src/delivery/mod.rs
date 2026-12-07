pub(crate) mod clickhouse;
pub(crate) mod mixpanel;

use std::{collections::BTreeSet, env, time::Duration};

use anyhow::{Context, Result, bail, ensure};
use rdkafka::{
    Message, Offset,
    consumer::{CommitMode, Consumer},
    error::KafkaError,
};
use reqwest::{Client, Response, StatusCode, Url};
use serde::Deserialize;
use serde_json::{Map, Value};
use tokio::time::sleep;

use self::{clickhouse::ClickHouse, mixpanel::Mixpanel};
use crate::ingest::valid_producer;

pub type Event = Map<String, Value>;

#[derive(Deserialize)]
struct Record {
    version: u8,
    source: String,
    producer: Option<String>,
    events: Vec<Event>,
}

impl Record {
    fn producer(&self) -> &str {
        self.producer
            .as_deref()
            .filter(|label| valid_producer(label))
            .unwrap_or("unknown")
    }
}

pub enum Sink {
    ClickHouse(ClickHouse),
    Mixpanel(Mixpanel),
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct DeliveryCounts {
    pub written: usize,
    pub bot_filtered: usize,
    pub profile_updates: usize,
    pub unmapped_fields: usize,
}

impl Sink {
    fn name(&self) -> &'static str {
        match self {
            Self::ClickHouse(_) => "clickhouse",
            Self::Mixpanel(_) => "mixpanel",
        }
    }

    async fn deliver(&self, events: &[Event]) -> DeliveryResult<DeliveryCounts> {
        match self {
            Self::ClickHouse(sink) => Ok(DeliveryCounts {
                written: events.len(),
                unmapped_fields: sink.deliver(events).await?,
                ..DeliveryCounts::default()
            }),
            Self::Mixpanel(sink) => sink.deliver(events).await,
        }
    }
}

#[derive(Debug)]
pub enum Failure {
    Retry(&'static str, Option<Duration>),
    Stop(anyhow::Error),
}

impl From<anyhow::Error> for Failure {
    fn from(error: anyhow::Error) -> Self {
        Self::Stop(error)
    }
}

pub type DeliveryResult<T> = std::result::Result<T, Failure>;

pub fn http() -> Result<Client> {
    Ok(Client::builder()
        .connect_timeout(Duration::from_secs(3))
        .timeout(Duration::from_secs(10))
        .redirect(reqwest::redirect::Policy::none())
        .build()?)
}

pub fn endpoint(value: &str) -> Result<Url> {
    let url = Url::parse(value).context("invalid sink URL")?;
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.host_str().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none(),
        "sink URL must be an HTTP(S) endpoint without credentials, query, or fragment"
    );
    Ok(url)
}

pub async fn accepted(request: reqwest::RequestBuilder) -> DeliveryResult<Response> {
    let response = request.send().await.map_err(|error| {
        tracing::warn!(error = %error.without_url(), "sink request failed");
        Failure::Retry("HTTP connection or timeout", None)
    })?;
    let status = response.status();
    if status.is_success() {
        return Ok(response);
    }
    let clickhouse_code = clickhouse_exception_code(&response);
    if status.is_server_error()
        || matches!(
            status,
            StatusCode::TOO_MANY_REQUESTS | StatusCode::REQUEST_TIMEOUT
        )
    {
        let retry_after = response
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| {
                v.parse::<u64>().ok().or_else(|| {
                    let until = chrono::DateTime::parse_from_rfc2822(v).ok()?;
                    Some((until.timestamp() - chrono::Utc::now().timestamp()).max(0) as u64)
                })
            })
            .map(Duration::from_secs);
        tracing::warn!(%status, ?retry_after, ?clickhouse_code, "sink returned retryable status");
        let reason = if status == StatusCode::TOO_MANY_REQUESTS {
            "HTTP rate limit"
        } else {
            "transient sink HTTP error"
        };
        return Err(Failure::Retry(reason, retry_after));
    }
    let error = anyhow::anyhow!("sink returned HTTP {status}");
    Err(Failure::Stop(match clickhouse_code {
        Some(code) => error.context(format!("ClickHouse exception code {code}")),
        None => error,
    }))
}

fn clickhouse_exception_code(response: &Response) -> Option<u32> {
    response
        .headers()
        .get("x-clickhouse-exception-code")?
        .to_str()
        .ok()?
        .parse()
        .ok()
}

pub async fn from_env(kind: &str) -> Result<()> {
    let source_list = env::var("ANALYTICS_DELIVERY_SOURCES")?;
    let sources = source_list.split_whitespace().map(str::to_owned).collect();
    let sink = match kind {
        "clickhouse" => Sink::ClickHouse(ClickHouse::from_env()?.with_string_column_prefixes(
            &env::var("ANALYTICS_CLICKHOUSE_STRING_COLUMN_PREFIXES").unwrap_or_default(),
        )?),
        "clickhouse-json" => Sink::ClickHouse(ClickHouse::from_env()?.with_json_payload()),
        "mixpanel" => Sink::Mixpanel(Mixpanel::from_env()?),
        _ => bail!("expected deliver clickhouse-json, clickhouse, or mixpanel"),
    };
    let group = env::var("ANALYTICS_DELIVERY_GROUP")
        .unwrap_or_else(|_| format!("event-relay-deliver-{kind}"));
    let bootstrap = env::var("ANALYTICS_KAFKA_BOOTSTRAP_SERVERS")?;
    let topic = env::var("ANALYTICS_KAFKA_TOPIC")?;
    tokio::select! {
        result = run(
            &bootstrap,
            &topic,
            &group,
            sources,
            sink,
        ) => result,
        () = terminated() => {
            tracing::info!("shutdown requested, leaving the consumer group");
            Ok(())
        }
    }
}

async fn terminated() {
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .expect("SIGTERM handler");
    tokio::select! {
        _ = term.recv() => {}
        _ = tokio::signal::ctrl_c() => {}
    }
}

/// Replicas sharing `group` elect one active deliverer through Kafka's consumer group: the
/// topic has one partition, so exactly one member receives it and the others stand by. The
/// committed group offset is the durable checkpoint, written after each record is delivered
/// (at-least-once; the sinks deduplicate replays).
pub async fn run(
    bootstrap: &str,
    topic: &str,
    group: &str,
    sources: BTreeSet<String>,
    sink: Sink,
) -> Result<()> {
    ensure!(
        !sources.is_empty(),
        "at least one delivery source must be configured"
    );
    let consumer = crate::kafka::reader(bootstrap, topic, group)?;
    let sink_name = sink.name();
    tracing::info!(topic, group, sink = sink_name, sources = ?sources, "delivery standing by for the partition");
    let mut next: Option<i64> = None;
    loop {
        let delivery = match consumer.recv().await {
            Ok(message) => message,
            Err(error) if matches!(error, KafkaError::MessageConsumptionFatal(_)) => {
                return Err(error.into());
            }
            Err(error) => {
                tracing::warn!(?next, %error, "Kafka fetch failed, retrying");
                sleep(Duration::from_secs(1)).await;
                continue;
            }
        };
        let offset = delivery.offset();
        if next.is_none() {
            let committed = consumer
                .committed(Duration::from_secs(10))?
                .find_partition(delivery.topic(), delivery.partition())
                .map(|partition| partition.offset());
            if let Some(Offset::Offset(committed)) = committed {
                next = Some(committed);
            }
            tracing::info!(offset, ?next, "delivery became active");
        }
        ensure!(
            next.is_none_or(|next| offset == next),
            "stream offset gap: wanted {}, received {offset}",
            next.unwrap_or_default()
        );
        let record: Record =
            serde_json::from_slice(delivery.payload().context("missing Kafka payload")?)
                .with_context(|| format!("invalid Kafka record at offset {offset}"))?;
        ensure!(
            record.version == 1,
            "unsupported record version at offset {offset}"
        );
        if sources.contains(&record.source) {
            let producer = record.producer();
            let mut backoff = Duration::from_millis(250);
            let mut attempts = 0u32;
            loop {
                match sink.deliver(&record.events).await {
                    Ok(counts) => {
                        if attempts > 0 {
                            tracing::info!(
                                offset,
                                sink = sink_name,
                                producer,
                                attempts,
                                "delivery recovered"
                            );
                        }
                        tracing::debug!(
                            offset,
                            sink = sink_name,
                            source = %record.source,
                            producer,
                            processed = record.events.len(),
                            written = counts.written,
                            bot_filtered = counts.bot_filtered,
                            profile_updates = counts.profile_updates,
                            unmapped_fields = counts.unmapped_fields,
                            "delivered"
                        );
                        break;
                    }
                    Err(Failure::Retry(reason, retry_after)) => {
                        attempts += 1;
                        let delay = backoff.max(retry_after.unwrap_or_default());
                        tracing::warn!(
                            offset,
                            sink = sink_name,
                            source = %record.source,
                            producer,
                            attempts,
                            reason,
                            ?delay,
                            "delivery failed, retrying"
                        );
                        sleep(delay).await;
                        backoff = (backoff * 2).min(Duration::from_secs(30));
                    }
                    Err(Failure::Stop(error)) => {
                        return Err(error.context(format!("delivery stopped at offset {offset} (sink={sink_name}, source={}, producer={producer})", record.source)));
                    }
                }
            }
        } else {
            tracing::trace!(offset, source = %record.source, "skipped record for unconfigured source");
        }
        consumer
            .commit_message(&delivery, CommitMode::Sync)
            .with_context(|| {
                format!("could not checkpoint offset {offset}; another replica may have taken over")
            })?;
        next = Some(offset + 1);
    }
}

pub fn text<'a>(event: &'a Event, key: &str) -> Option<&'a str> {
    event
        .get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
}

#[test]
fn record_producer_supports_existing_envelopes() {
    for (field, expected) in [
        ("", "unknown"),
        (r#","producer":"backend""#, "backend"),
        (r#","producer":"https://example.test/secret""#, "unknown"),
    ] {
        let record: Record = serde_json::from_str(&format!(
            r#"{{"version":1,"source":"app","events":[]{field}}}"#
        ))
        .unwrap();
        assert_eq!(record.producer(), expected);
    }
}
