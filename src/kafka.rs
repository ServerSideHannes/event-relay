use std::time::Duration;

use anyhow::{Result, ensure};
use rdkafka::{
    ClientConfig, Offset, TopicPartitionList,
    consumer::{Consumer, StreamConsumer},
    producer::{FutureProducer, FutureRecord, Producer},
};
use tokio::{sync::OnceCell, time::timeout};

const DEADLINE: Duration = Duration::from_secs(5);
pub const PARTITION: i32 = 0;

pub struct Stream {
    topic: String,
    producer: FutureProducer,
    validated: OnceCell<()>,
}

fn validate_topic(topic: &str) -> Result<()> {
    ensure!(
        !topic.is_empty()
            && !matches!(topic, "." | "..")
            && !topic.starts_with("__")
            && topic.len() <= 249
            && topic
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c)),
        "invalid Kafka topic name"
    );
    Ok(())
}

fn kafka(bootstrap: &str) -> ClientConfig {
    let mut config = ClientConfig::new();
    config
        .set("bootstrap.servers", bootstrap)
        .set("allow.auto.create.topics", "false")
        .set("client.id", "event-relay");
    config
}

pub fn reader(bootstrap: &str, topic: &str, next: i64) -> Result<StreamConsumer> {
    validate_topic(topic)?;
    let consumer: StreamConsumer = kafka(bootstrap)
        .set("group.id", "event-relay-manual")
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "error")
        .create()?;
    let mut partitions = TopicPartitionList::new();
    partitions.add_partition_offset(topic, PARTITION, Offset::Offset(next))?;
    consumer.assign(&partitions)?;
    Ok(consumer)
}

impl Stream {
    pub fn new(bootstrap: String, topic: String) -> Result<Self> {
        validate_topic(&topic)?;
        ensure!(
            !bootstrap.trim().is_empty(),
            "Kafka bootstrap servers are required"
        );
        let producer: FutureProducer = kafka(&bootstrap)
            .set("acks", "all")
            .set("enable.idempotence", "true")
            .set("message.max.bytes", "2162688")
            .set("message.timeout.ms", "4500")
            .create()?;
        tracing::info!(topic = %topic, bootstrap = %bootstrap, "Kafka producer configured");
        Ok(Self {
            topic,
            producer,
            validated: OnceCell::new(),
        })
    }

    async fn check_topic(&self) -> Result<()> {
        let producer = self.producer.clone();
        let topic = self.topic.clone();
        tokio::task::spawn_blocking(move || {
            let metadata = producer.client().fetch_metadata(Some(&topic), DEADLINE)?;
            ensure!(metadata.topics().iter().any(|entry| {
                entry.name() == topic && entry.error().is_none()
                    && matches!(entry.partitions(), [p] if p.id() == PARTITION && p.leader() >= 0
                        && p.error().is_none() && !p.isr().is_empty())
            }), "Kafka topic must exist with one available partition");
            Ok(())
        })
        .await?
    }

    pub async fn ready(&self) -> bool {
        if let Err(error) = self.check_topic().await {
            tracing::warn!(topic = %self.topic, error = format!("{error:#}"), "Kafka readiness check failed");
            return false;
        }
        self.validated.get_or_init(|| async {}).await;
        true
    }

    pub async fn publish(&self, payload: &[u8]) -> Result<()> {
        timeout(DEADLINE, async {
            self.validated
                .get_or_try_init(|| self.check_topic())
                .await?;
            self.producer
                .send(
                    FutureRecord::<(), [u8]>::to(&self.topic)
                        .partition(PARTITION)
                        .payload(payload),
                    DEADLINE,
                )
                .await
                .map_err(|(err, _)| err)?;
            Ok(())
        })
        .await?
    }
}

#[cfg(test)]
#[test]
fn validates_kafka_topic_names() {
    for topic in ["", ".", "..", "__consumer_offsets", "invalid/topic"] {
        assert!(validate_topic(topic).is_err());
    }
    assert!(validate_topic(&"x".repeat(250)).is_err());
    assert!(validate_topic("my-analytics.events_v1").is_ok());
}
