mod http;
pub(crate) mod stream;

use std::{env, path::PathBuf, sync::Arc, time::Duration};

use anyhow::{Context, Result};
use axum::{
    Router,
    extract::DefaultBodyLimit,
    http::{HeaderValue, Method, header},
    routing::{get, post},
};
use ipnet::IpNet;
use sha2::{Digest, Sha256};
use tokio::{net::TcpListener, sync::Semaphore};
use tower_http::{cors::CorsLayer, decompression::RequestDecompressionLayer, trace::TraceLayer};

use self::http::State;
pub(super) use self::http::{Source, valid_producer};
use crate::wal::Wal;

pub(super) const SDK_SHA256: &str =
    "33670bcad77d418de3f6d702e0d0f4e85a5c2cf0cfe0200347e9385d51ac8eb3";
pub(super) const MAX_BODY_BYTES: usize = 2 * 1024 * 1024;
// Bounds what waits for the log: 64 MiB, the worst case of 32 maximum-size requests.
const IN_FLIGHT_KIB: usize = 64 * 1024;
const DEFAULT_WAL_MAX_BYTES: u64 = 8 * 1024 * 1024 * 1024;

pub(super) async fn serve() -> Result<()> {
    let sources = Source::load(&env::var("ANALYTICS_SOURCES")?)?;
    tracing::info!(count = sources.len(), "loaded sources");
    let script =
        std::fs::read(env::var("ANALYTICS_SDK_FILE")?).context("read pinned browser SDK")?;
    anyhow::ensure!(
        format!("{:x}", Sha256::digest(&script)) == SDK_SHA256,
        "browser SDK checksum mismatch"
    );
    let origins = env::var("ANALYTICS_CORS_ORIGINS")
        .unwrap_or_default()
        .split_whitespace()
        .map(str::parse)
        .collect::<Result<Vec<HeaderValue>, _>>()?;
    let wal_dir = PathBuf::from(env::var("ANALYTICS_WAL_DIR")?);
    let consumers: Vec<String> = env::var("ANALYTICS_WAL_CONSUMERS")
        .unwrap_or_default()
        .split_whitespace()
        .map(str::to_owned)
        .collect();
    let wal = Wal::open(
        &wal_dir,
        env::var("ANALYTICS_WAL_MAX_BYTES")
            .ok()
            .map(|value| value.parse())
            .transpose()
            .context("invalid ANALYTICS_WAL_MAX_BYTES")?
            .unwrap_or(DEFAULT_WAL_MAX_BYTES),
        consumers.clone(),
        !env::var("ANALYTICS_WAL_SYNC").is_ok_and(|value| value == "false"),
    )?;
    let trusted_proxies = env::var("ANALYTICS_TRUSTED_PROXIES")
        .unwrap_or_default()
        .split_whitespace()
        .map(str::parse::<IpNet>)
        .collect::<Result<Vec<_>, _>>()
        .context("invalid trusted proxy CIDR")?;
    anyhow::ensure!(
        trusted_proxies
            .iter()
            .all(|network| network.prefix_len() != 0),
        "trusting every proxy is not allowed"
    );
    tracing::info!(
        cors_origins = origins.len(),
        trusted_proxies = trusted_proxies.len(),
        "ingest configured"
    );
    if let Ok(bind) = env::var("ANALYTICS_STREAM_BIND") {
        let token = env::var("ANALYTICS_STREAM_TOKEN").unwrap_or_default();
        anyhow::ensure!(
            !token.is_empty(),
            "ANALYTICS_STREAM_TOKEN is required when ANALYTICS_STREAM_BIND is set"
        );
        let listener = TcpListener::bind(bind).await?;
        tracing::info!(addr = %listener.local_addr()?, consumers = ?consumers, "stream listening");
        let router = stream::router(wal_dir, token, consumers);
        tokio::spawn(async move {
            if let Err(error) = axum::serve(listener, router).await {
                tracing::error!(%error, "stream server stopped");
            }
        });
    }
    let router = app(wal, sources, script.into(), origins, trusted_proxies);
    let bind = env::var("ANALYTICS_BIND").unwrap_or_else(|_| "127.0.0.1:3049".into());
    let listener = TcpListener::bind(bind).await?;
    tracing::info!(addr = %listener.local_addr()?, "ingest listening");
    axum::serve(
        listener,
        router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown())
    .await?;
    tracing::info!("ingest shut down");
    Ok(())
}

pub(super) fn app(
    wal: Wal,
    sources: Vec<Source>,
    script: axum::body::Bytes,
    origins: Vec<HeaderValue>,
    trusted_proxies: Vec<IpNet>,
) -> Router {
    let cors = CorsLayer::new()
        .allow_origin(origins)
        .allow_credentials(true)
        .allow_methods([Method::POST, Method::GET, Method::HEAD])
        .allow_headers([
            header::CONTENT_TYPE,
            header::AUTHORIZATION,
            header::CACHE_CONTROL,
            "x-write-key".parse().unwrap(),
            "x-ip-policy".parse().unwrap(),
        ])
        .max_age(Duration::from_secs(86_400));
    Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/ready", get(http::ready))
        .route("/p.js", get(http::sdk))
        .route("/v1/batch", post(http::segment))
        .route("/api/s/{kind}", post(http::single))
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .layer(RequestDecompressionLayer::new().gzip(true))
        .layer(cors)
        .layer(TraceLayer::new_for_http())
        .with_state(Arc::new(State {
            sources,
            script,
            wal,
            slots: Semaphore::new(IN_FLIGHT_KIB),
            trusted_proxies,
        }))
}

async fn shutdown() {
    #[cfg(unix)]
    if let Ok(mut term) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
    {
        tokio::select! {
            _ = term.recv() => tracing::info!("received SIGTERM, shutting down"),
            _ = tokio::signal::ctrl_c() => tracing::info!("received SIGINT, shutting down"),
        }
        return;
    }
    let _ = tokio::signal::ctrl_c().await;
}
