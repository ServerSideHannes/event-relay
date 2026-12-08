//! The link between ingest and a delivery worker: ingest POSTs each log record to the worker for
//! a sink, and the worker answers 200 only after that sink accepted it.

use std::{collections::BTreeSet, env, sync::Arc, time::Duration};

use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, State},
    http::{StatusCode, header::RETRY_AFTER},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use reqwest::{Client, Url};
use tokio::net::TcpListener;

use super::{
    DeliveryCounts, DeliveryResult, Failure, Record, Sink, accepted, endpoint, sink_from_env,
    terminated,
};

const MAX_RECORD_BYTES: usize = 16 * 1024 * 1024;

pub struct Remote {
    pub(super) name: String,
    url: Url,
    client: Client,
}

impl Remote {
    pub fn from_env(kind: &str) -> Result<Self> {
        let key = format!(
            "ANALYTICS_{}_WORKER_URL",
            kind.to_uppercase().replace('-', "_")
        );
        Self::new(
            kind,
            &env::var(&key).with_context(|| format!("{key} is not set"))?,
        )
    }

    pub fn new(name: &str, url: &str) -> Result<Self> {
        Ok(Self {
            name: name.into(),
            url: endpoint(url)?.join("/deliver")?,
            client: Client::builder()
                .connect_timeout(Duration::from_secs(3))
                .timeout(Duration::from_secs(60))
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
        })
    }

    pub(super) async fn deliver(&self, record: &Record) -> DeliveryResult<DeliveryCounts> {
        let response = accepted(self.client.post(self.url.clone()).json(record)).await?;
        Ok(response.json().await.unwrap_or_default())
    }
}

pub struct Worker {
    sources: BTreeSet<String>,
    sink: Sink,
}

impl Worker {
    pub fn new(sources: BTreeSet<String>, sink: Sink) -> Self {
        Self { sources, sink }
    }
}

pub fn router(worker: Arc<Worker>) -> Router {
    Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/deliver", post(deliver))
        .layer(DefaultBodyLimit::max(MAX_RECORD_BYTES))
        .with_state(worker)
}

async fn deliver(State(worker): State<Arc<Worker>>, Json(record): Json<Record>) -> Response {
    if !worker.sources.contains(&record.source) {
        return Json(DeliveryCounts::default()).into_response();
    }
    match worker.sink.deliver(&record).await {
        Ok(counts) => Json(counts).into_response(),
        Err(Failure::Retry(reason, after)) => {
            let mut response = (StatusCode::SERVICE_UNAVAILABLE, reason).into_response();
            if let Some(after) = after {
                response
                    .headers_mut()
                    .insert(RETRY_AFTER, after.as_secs().into());
            }
            response
        }
        Err(Failure::Stop(error)) => {
            let message = format!("{error:#}");
            tracing::error!(source = %record.source, error = message, "sink rejected the batch");
            (StatusCode::UNPROCESSABLE_ENTITY, message).into_response()
        }
    }
}

/// The `worker <sink>` command: a stateless process that holds the sink's credentials.
pub async fn serve(kind: &str) -> Result<()> {
    let sources: BTreeSet<String> = env::var("ANALYTICS_DELIVERY_SOURCES")?
        .split_whitespace()
        .map(str::to_owned)
        .collect();
    ensure!(
        !sources.is_empty(),
        "at least one delivery source must be configured"
    );
    let worker = Arc::new(Worker::new(sources, sink_from_env(kind)?));
    let bind = env::var("ANALYTICS_BIND").unwrap_or_else(|_| "127.0.0.1:3050".into());
    let listener = TcpListener::bind(bind).await?;
    tracing::info!(sink = kind, addr = %listener.local_addr()?, "worker listening");
    axum::serve(listener, router(worker))
        .with_graceful_shutdown(terminated())
        .await?;
    Ok(())
}
