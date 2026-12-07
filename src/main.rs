mod delivery;
mod ingest;
mod kafka;

use std::env;

use anyhow::Result;

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    match args.as_slice() {
        [cmd, kind] if cmd == "deliver" => delivery::from_env(kind).await,
        [] => ingest::serve().await,
        _ => anyhow::bail!("usage: event-relay [deliver clickhouse-json|clickhouse|mixpanel]"),
    }
}

#[cfg(test)]
mod tests;
