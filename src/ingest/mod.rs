mod http;

use std::{
    collections::VecDeque, env, net::SocketAddr, path::Path, str::FromStr, sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result};
use axum::{
    Router,
    extract::DefaultBodyLimit,
    http::{HeaderValue, Method, header},
    routing::{get, post},
    serve::{Listener, ListenerExt},
};
use ipnet::IpNet;
use sha2::{Digest, Sha256};
use socket2::{SockAddr, SockRef, Socket};
use tokio::net::{TcpListener, TcpStream};
use tower_http::{cors::CorsLayer, decompression::RequestDecompressionLayer, trace::TraceLayer};

pub(super) use self::http::Source;
use self::http::State;
use crate::wal::Wal;

pub(super) const SDK_SHA256: &str =
    "33670bcad77d418de3f6d702e0d0f4e85a5c2cf0cfe0200347e9385d51ac8eb3";
pub(super) const MAX_BODY_BYTES: usize = 2 * 1024 * 1024;
const DEFAULT_WAL_MAX_BYTES: u64 = 8 * 1024 * 1024 * 1024;

const SDK_FETCH: &str = "const fetch = jitsuConfig.fetch || globalThis.fetch;";

/// Makes the pinned SDK send through `retry.js`, in one scope so that nothing leaks into the page.
fn with_retries(sdk: &str) -> Result<String> {
    anyhow::ensure!(sdk.matches(SDK_FETCH).count() == 1, "browser SDK has no known send function");
    let sdk = sdk.replace(SDK_FETCH, "const fetch = jitsuConfig.fetch || relayFetch;");
    Ok(format!("\"use strict\";\n(() => {{\n{}\n{sdk}\n}})();\n", include_str!("retry.js")))
}

fn list<T: FromStr>(name: &str) -> Result<Vec<T>, T::Err> {
    env::var(name).unwrap_or_default().split_whitespace().map(str::parse).collect()
}

const BACKLOG: usize = 512;
struct Incoming(TcpListener, VecDeque<(Socket, SockAddr)>);

impl Listener for Incoming {
    type Io = TcpStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (TcpStream, SocketAddr) {
        loop {
            let listener = SockRef::from(&self.0);
            while self.1.len() < BACKLOG {
                let Ok(conn) = listener.accept() else { break };
                self.1.push_back(conn);
            }
            let Some((socket, addr)) = self.1.pop_front() else {
                return Listener::accept(&mut self.0).await;
            };
            match socket.set_nonblocking(true).and_then(|_| TcpStream::from_std(socket.into())) {
                Ok(stream) => return (stream, addr.as_socket().unwrap()),
                Err(error) => tracing::warn!(%error, "socket registration failed"),
            }
        }
    }

    fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.0.local_addr()
    }
}

pub(super) async fn serve() -> Result<()> {
    let sources = Source::load(&env::var("ANALYTICS_SOURCES")?)?;
    let script =
        std::fs::read(env::var("ANALYTICS_SDK_FILE")?).context("read pinned browser SDK")?;
    anyhow::ensure!(
        format!("{:x}", Sha256::digest(&script)) == SDK_SHA256,
        "browser SDK checksum mismatch"
    );
    let script = with_retries(std::str::from_utf8(&script)?)?;
    let origins = list("ANALYTICS_CORS_ORIGINS")?;
    let wal = Wal::open(
        Path::new(&env::var("ANALYTICS_WAL_DIR")?),
        env::var("ANALYTICS_WAL_MAX_BYTES")
            .map_or(Ok(DEFAULT_WAL_MAX_BYTES), |v| v.parse())
            .context("invalid ANALYTICS_WAL_MAX_BYTES")?,
        list("ANALYTICS_WAL_CONSUMERS")?,
    )?;
    let trusted_proxies =
        list::<IpNet>("ANALYTICS_TRUSTED_PROXIES").context("invalid trusted proxy CIDR")?;
    anyhow::ensure!(
        trusted_proxies.iter().all(|network| network.prefix_len() != 0),
        "trusting every proxy is not allowed"
    );
    tracing::info!(
        sources = sources.len(),
        cors_origins = origins.len(),
        trusted_proxies = trusted_proxies.len(),
        "ingest configured"
    );
    let router = app(wal, sources, script.into(), origins, trusted_proxies);
    let bind = env::var("ANALYTICS_BIND").unwrap_or_else(|_| "127.0.0.1:3049".into());
    listen(TcpListener::bind(bind).await?, router).await?;
    tracing::info!("ingest shut down");
    Ok(())
}

pub(super) async fn listen(listener: TcpListener, app: Router) -> Result<()> {
    SockRef::from(&listener).listen(BACKLOG as i32)?;
    let addr = listener.local_addr()?;
    tracing::info!(%addr, "ingest listening");
    let incoming = Incoming(listener, VecDeque::new()).tap_io(|socket| {
        if let Err(error) = socket.set_nodelay(true) {
            tracing::debug!(%error, "TCP_NODELAY failed");
        }
    });
    axum::serve(incoming, app.into_make_service_with_connect_info::<SocketAddr>())
        .with_graceful_shutdown(crate::shutdown())
        .await?;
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
        .allow_headers(
            "content-type authorization cache-control x-write-key x-ip-policy \
             sentry-trace baggage traceparent tracestate"
                .split_ascii_whitespace()
                .map(header::HeaderName::from_static)
                .collect::<Vec<_>>(),
        )
        .max_age(Duration::from_secs(86_400));
    Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/ready", get(http::ready))
        .route("/metrics", get(http::metrics))
        .route("/p.js", get(http::sdk))
        .route("/v1/batch", post(http::ingest))
        .route("/api/s/{kind}", post(http::ingest))
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .layer(RequestDecompressionLayer::new().gzip(true))
        .layer(cors)
        .layer(TraceLayer::new_for_http())
        .with_state(Arc::new(State {
            sources,
            etag: format!("\"{:x}\"", Sha256::digest(&script)),
            script,
            wal,
            trusted_proxies,
        }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_sdk_sends_through_the_retry_queue() {
        let script = with_retries(&format!("before;{SDK_FETCH}after;")).unwrap();
        assert!(script.contains("before;const fetch = jitsuConfig.fetch || relayFetch;after;"));
        assert!(script.contains("const relayFetch ="));
        assert!(with_retries("an SDK that sends differently").is_err());
    }

    #[tokio::test]
    async fn queued_connections_keep_their_peer_addresses_and_order() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let mut incoming = Incoming(listener, VecDeque::new());
        let mut clients = Vec::new();
        for _ in 0..4 {
            clients.push(TcpStream::connect(addr).await?);
        }
        for client in clients {
            let (stream, peer) =
                tokio::time::timeout(Duration::from_secs(2), incoming.accept()).await?;
            assert_eq!(peer, client.local_addr()?);
            assert_eq!(stream.peer_addr()?, peer);
        }
        Ok(())
    }
}
