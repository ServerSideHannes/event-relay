mod delivery;
mod ingest;
mod wal;

use std::{env, io::IsTerminal, process::ExitCode};

use axum::http::HeaderMap;
use serde_json::{Map, Value};
use tracing_subscriber::EnvFilter;

type Event = Map<String, Value>;

fn text<'a>(event: &'a Event, key: &str) -> Option<&'a str> {
    event.get(key).and_then(Value::as_str).filter(|s| !s.is_empty())
}

fn header_value<'a>(headers: &'a HeaderMap, name: &str) -> &'a str {
    headers.get(name).and_then(|v| v.to_str().ok()).unwrap_or_default()
}

fn take_object(event: &mut Event, key: &str) -> Event {
    match event.remove(key) {
        Some(Value::Object(fields)) => fields,
        _ => Event::new(),
    }
}

async fn shutdown() {
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .expect("SIGTERM handler");
    tokio::select! {
        _ = term.recv() => tracing::info!("received SIGTERM, shutting down"),
        _ = tokio::signal::ctrl_c() => tracing::info!("received SIGINT, shutting down"),
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_ansi(std::io::stderr().is_terminal())
        .with_writer(std::io::stderr)
        .init();
    let args: Vec<_> = env::args().skip(1).collect();
    let result = match args.as_slice() {
        [cmd, kind] if cmd == "deliver" && matches!(kind.as_str(), "clickhouse" | "mixpanel") => {
            delivery::supervise(kind, || delivery::from_env(kind.clone())).await
        }
        [] => ingest::serve().await,
        _ => Err(anyhow::anyhow!("usage: event-relay [deliver clickhouse|mixpanel]")),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(error = format!("{error:#}"), "fatal error");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests;
