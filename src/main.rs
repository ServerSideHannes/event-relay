mod delivery;
mod ingest;
mod wal;

use std::env;

use std::{io::IsTerminal, process::ExitCode};

use anyhow::Result;
use tracing_subscriber::EnvFilter;

fn init_logging() {
    let builder = tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_ansi(std::io::stderr().is_terminal())
        .with_writer(std::io::stderr);
    if env::var("ANALYTICS_LOG_FORMAT").is_ok_and(|format| format == "json") {
        builder.json().init();
    } else {
        builder.init();
    }
}

async fn run() -> Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    match args.as_slice() {
        [cmd, kinds @ ..] if cmd == "deliver" && !kinds.is_empty() => {
            delivery::from_env(kinds).await
        }
        [] => ingest::serve().await,
        _ => anyhow::bail!("usage: event-relay [deliver <clickhouse-json|clickhouse|mixpanel>...]"),
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    init_logging();
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(error = format!("{error:#}"), "fatal error");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests;
