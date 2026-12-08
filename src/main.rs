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
    anyhow::ensure!(
        env::args().len() == 1,
        "event-relay takes no arguments; configure it with ANALYTICS_* variables"
    );
    ingest::serve().await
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
