mod delivery;
mod ingest;
mod wal;

use std::env;

use std::{io::IsTerminal, process::ExitCode};

use anyhow::Result;
use tracing_subscriber::EnvFilter;

fn init_logging() {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_ansi(std::io::stderr().is_terminal())
        .with_writer(std::io::stderr)
        .init();
}

async fn run() -> Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    match args.as_slice() {
        [cmd, kind] if cmd == "deliver" => delivery::from_env(kind).await,
        [] => ingest::serve().await,
        _ => anyhow::bail!("usage: event-relay [deliver clickhouse|mixpanel]"),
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
