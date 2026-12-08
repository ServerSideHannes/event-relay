//! Stateless delivery: pulls records from each ingest pod's stream API, delivers them to one sink,
//! and acknowledges. The ingest pod keeps the log and this worker's cursor, so nothing is stored here.

use std::{collections::BTreeSet, sync::Arc, time::Duration};

use anyhow::{Context, Result, anyhow};
use reqwest::{Client, StatusCode};
use tokio::{task::JoinSet, time::sleep};

use super::{DeliveryResult, Failure, Sink, Worker, deliver_record, terminated};
use crate::wal::Position;

const BATCH: &str = "32";
const WAIT_MS: &str = "2000";

/// One task per sink and ingest pod, so a slow sink or a down pod holds back only its own task.
/// Like `run_all`, the first fatal error ends the process.
pub async fn pull_all(peers: Vec<String>, token: String, workers: Vec<Worker>) -> Result<()> {
    let client = Client::builder()
        .connect_timeout(Duration::from_secs(3))
        .timeout(Duration::from_secs(15))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let mut tasks = JoinSet::new();
    for Worker {
        name,
        sources,
        sink,
    } in workers
    {
        let sink = Arc::new(sink);
        for peer in &peers {
            let (client, token, peer) = (client.clone(), token.clone(), peer.clone());
            let (name, sources, sink) = (name.clone(), sources.clone(), sink.clone());
            tasks.spawn(async move {
                tracing::info!(sink = %name, %peer, "pulling started");
                tokio::select! {
                    result = pull(&client, &token, &peer, &name, &sources, &sink) => result,
                    () = terminated() => Ok(()),
                }
            });
        }
    }
    while let Some(done) = tasks.join_next().await {
        done??;
    }
    Ok(())
}

fn parse_next(value: &str) -> Option<Position> {
    let (segment, offset) = value.split_once(':')?;
    Some(Position {
        segment: segment.parse().ok()?,
        offset: offset.parse().ok()?,
    })
}

async fn fetch(
    client: &Client,
    token: &str,
    peer: &str,
    name: &str,
) -> DeliveryResult<(Vec<Vec<u8>>, Position)> {
    let unreachable = |error: reqwest::Error| {
        tracing::warn!(sink = name, peer, error = %error.without_url(), "pull failed");
        Failure::Retry("ingest unreachable", None)
    };
    let response = client
        .post(format!("{peer}/pull/{name}"))
        .query(&[("max", BATCH), ("wait_ms", WAIT_MS)])
        .bearer_auth(token)
        .send()
        .await
        .map_err(unreachable)?;
    let status = response.status();
    if matches!(
        status,
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::NOT_FOUND
    ) {
        return Err(Failure::Stop(anyhow!(
            "ingest {peer} rejected {name} with HTTP {status}; check the stream token and ANALYTICS_WAL_CONSUMERS"
        )));
    }
    if !status.is_success() {
        tracing::warn!(sink = name, peer, %status, "pull failed");
        return Err(Failure::Retry("ingest error", None));
    }
    let next = response
        .headers()
        .get("x-relay-next")
        .and_then(|v| v.to_str().ok())
        .and_then(parse_next)
        .context("ingest response has no valid x-relay-next")?;
    let body = response.bytes().await.map_err(unreachable)?;
    let records = body
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(<[u8]>::to_vec)
        .collect();
    Ok((records, next))
}

async fn pull(
    client: &Client,
    token: &str,
    peer: &str,
    name: &str,
    sources: &BTreeSet<String>,
    sink: &Sink,
) -> Result<()> {
    let mut acked = None;
    let mut backoff = Duration::from_millis(250);
    loop {
        let (records, next) = match fetch(client, token, peer, name).await {
            Ok(batch) => batch,
            Err(Failure::Retry(..)) => {
                sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(30));
                continue;
            }
            Err(Failure::Stop(error)) => return Err(error),
        };
        backoff = Duration::from_millis(250);
        for record in &records {
            deliver_record(sink, sources, record, peer, || Ok(())).await?;
        }
        if acked == Some(next) {
            continue;
        }
        let sent = client
            .post(format!("{peer}/ack/{name}"))
            .bearer_auth(token)
            .json(&next)
            .send()
            .await
            .and_then(|response| response.error_for_status());
        match sent {
            Ok(_) => acked = Some(next),
            Err(error) => {
                tracing::warn!(sink = name, peer, error = %error.without_url(), "acknowledge failed; the batch will be fetched again");
                sleep(backoff).await;
            }
        }
    }
}
