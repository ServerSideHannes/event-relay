pub(crate) mod clickhouse;
pub(crate) mod mixpanel;
pub(crate) mod remote;

use std::{
    collections::BTreeSet,
    env,
    fs::{self, File, OpenOptions},
    io::{ErrorKind, Write},
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use reqwest::{Client, Response, StatusCode, Url};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tokio::{task::JoinSet, time::sleep};

use self::{clickhouse::ClickHouse, mixpanel::Mixpanel, remote::Remote};
use crate::{
    ingest::valid_producer,
    wal::{Position, Reader},
};

pub type Event = Map<String, Value>;

#[derive(Deserialize, Serialize)]
pub struct Record {
    version: u8,
    source: String,
    producer: Option<String>,
    events: Vec<Event>,
}

impl Record {
    fn producer(&self) -> &str {
        self.producer
            .as_deref()
            .filter(|label| valid_producer(label))
            .unwrap_or("unknown")
    }
}

pub enum Sink {
    ClickHouse(ClickHouse),
    Mixpanel(Mixpanel),
    Remote(Remote),
}

#[derive(Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct DeliveryCounts {
    pub written: usize,
    pub bot_filtered: usize,
    pub profile_updates: usize,
    pub unmapped_fields: usize,
}

impl Sink {
    fn name(&self) -> &str {
        match self {
            Self::ClickHouse(_) => "clickhouse",
            Self::Mixpanel(_) => "mixpanel",
            Self::Remote(remote) => &remote.name,
        }
    }

    async fn deliver(&self, record: &Record) -> DeliveryResult<DeliveryCounts> {
        match self {
            Self::ClickHouse(sink) => Ok(DeliveryCounts {
                written: record.events.len(),
                unmapped_fields: sink.deliver(&record.events).await?,
                ..DeliveryCounts::default()
            }),
            Self::Mixpanel(sink) => sink.deliver(&record.events).await,
            Self::Remote(remote) => remote.deliver(record).await,
        }
    }
}

#[derive(Debug)]
pub enum Failure {
    Retry(&'static str, Option<Duration>),
    Stop(anyhow::Error),
}

impl From<anyhow::Error> for Failure {
    fn from(error: anyhow::Error) -> Self {
        Self::Stop(error)
    }
}

pub type DeliveryResult<T> = std::result::Result<T, Failure>;

pub fn http() -> Result<Client> {
    Ok(Client::builder()
        .connect_timeout(Duration::from_secs(3))
        .timeout(Duration::from_secs(10))
        .redirect(reqwest::redirect::Policy::none())
        .build()?)
}

pub fn endpoint(value: &str) -> Result<Url> {
    let url = Url::parse(value).context("invalid sink URL")?;
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.host_str().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none(),
        "sink URL must be an HTTP(S) endpoint without credentials, query, or fragment"
    );
    Ok(url)
}

pub async fn accepted(request: reqwest::RequestBuilder) -> DeliveryResult<Response> {
    let response = request.send().await.map_err(|error| {
        tracing::warn!(error = %error.without_url(), "sink request failed");
        Failure::Retry("HTTP connection or timeout", None)
    })?;
    let status = response.status();
    if status.is_success() {
        return Ok(response);
    }
    let clickhouse_code = clickhouse_exception_code(&response);
    if status.is_server_error()
        || matches!(
            status,
            StatusCode::TOO_MANY_REQUESTS | StatusCode::REQUEST_TIMEOUT
        )
    {
        let retry_after = response
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| {
                v.parse::<u64>().ok().or_else(|| {
                    let until = chrono::DateTime::parse_from_rfc2822(v).ok()?;
                    Some((until.timestamp() - chrono::Utc::now().timestamp()).max(0) as u64)
                })
            })
            .map(Duration::from_secs);
        tracing::warn!(%status, ?retry_after, ?clickhouse_code, "sink returned retryable status");
        let reason = if status == StatusCode::TOO_MANY_REQUESTS {
            "HTTP rate limit"
        } else {
            "transient sink HTTP error"
        };
        return Err(Failure::Retry(reason, retry_after));
    }
    let error = anyhow::anyhow!("sink returned HTTP {status}");
    Err(Failure::Stop(match clickhouse_code {
        Some(code) => error.context(format!("ClickHouse exception code {code}")),
        None => error,
    }))
}

fn clickhouse_exception_code(response: &Response) -> Option<u32> {
    response
        .headers()
        .get("x-clickhouse-exception-code")?
        .to_str()
        .ok()?
        .parse()
        .ok()
}

fn sink_from_env(kind: &str) -> Result<Sink> {
    Ok(match kind {
        "clickhouse" => Sink::ClickHouse(ClickHouse::from_env()?.with_string_column_prefixes(
            &env::var("ANALYTICS_CLICKHOUSE_STRING_COLUMN_PREFIXES").unwrap_or_default(),
        )?),
        "clickhouse-json" => Sink::ClickHouse(ClickHouse::from_env()?.with_json_payload()),
        "mixpanel" => Sink::Mixpanel(Mixpanel::from_env()?),
        _ => bail!("expected clickhouse-json, clickhouse, or mixpanel"),
    })
}

pub use self::remote::serve as worker;

const RESTART_AFTER: Duration = Duration::from_secs(30);

/// Starts one task per sink that forwards the log to that sink's worker, each with its own cursor
/// and retry loop, so one sink's outage never holds back another. A rejected batch is logged and
/// retried from the cursor after a pause: it never stops ingest. The tasks end on SIGTERM.
pub fn forward(dir: &Path, kinds: &[String]) -> Result<JoinSet<()>> {
    ensure!(
        kinds.iter().collect::<BTreeSet<_>>().len() == kinds.len(),
        "a sink may be listed only once"
    );
    let mut tasks = JoinSet::new();
    for kind in kinds {
        let sink = Sink::Remote(Remote::from_env(kind)?);
        let (dir, kind) = (dir.to_owned(), kind.clone());
        tasks.spawn(async move {
            loop {
                match run(&dir, &kind, &sink).await {
                    Ok(()) => return,
                    Err(error) => {
                        tracing::error!(sink = %kind, error = format!("{error:#}"), "delivery stopped; restarting from its cursor");
                        tokio::select! {
                            () = sleep(RESTART_AFTER) => {}
                            () = terminated() => return,
                        }
                    }
                }
            }
        });
    }
    Ok(tasks)
}

async fn terminated() {
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .expect("SIGTERM handler");
    tokio::select! {
        _ = term.recv() => {}
        _ = tokio::signal::ctrl_c() => {}
    }
}

const POLL: Duration = Duration::from_millis(1);
const IDLE_POLL: Duration = Duration::from_millis(10);
const IDLE_AFTER: u32 = 200;
// The durable cursor is replaced atomically and fsynced every SYNC_EVERY records or SYNC_AFTER, and whenever
// the worker goes idle. Between those, every record is also written, without fsync, to a fixed-size live file:
// it survives a process crash (so replay stays at the one in-flight record) but may be torn or lost on power
// loss, in which case startup falls back to the durable file.
const SYNC_EVERY: u32 = 32;
const SYNC_AFTER: Duration = Duration::from_millis(100);
const LIVE_SIZE: usize = 128;

struct Cursor {
    path: PathBuf,
    live: File,
    pos: Position,
    unsynced: u32,
    synced_at: Instant,
    _lock: File,
}

fn suffixed(path: &Path, extension: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(extension);
    name.into()
}

impl Cursor {
    fn open(dir: &Path, name: &str, fresh: Position) -> Result<Self> {
        let path = dir.join(format!("{name}.cursor"));
        let lock = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(suffixed(&path, ".lock"))?;
        lock.try_lock().context("cursor already in use")?;
        let (mut pos, mut unsynced) = match fs::read(&path) {
            Ok(raw) => (
                serde_json::from_slice::<Position>(&raw).context("invalid cursor file")?,
                0,
            ),
            Err(error) if error.kind() == ErrorKind::NotFound => (fresh, 1),
            Err(error) => return Err(error.into()),
        };
        let live_path = suffixed(&path, ".live");
        if let Some(live) = fs::read(&live_path)
            .ok()
            .and_then(|raw| serde_json::from_slice::<Position>(&raw).ok())
            .filter(|live| *live > pos)
        {
            (pos, unsynced) = (live, 1);
        }
        let live = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(live_path)?;
        Ok(Self {
            path,
            live,
            pos,
            unsynced,
            synced_at: Instant::now(),
            _lock: lock,
        })
    }

    fn advance(&mut self, pos: Position) -> Result<()> {
        self.pos = pos;
        let mut line = serde_json::to_vec(&pos)?;
        line.resize(LIVE_SIZE, b' ');
        self.live.write_all_at(&line, 0)?;
        self.unsynced += 1;
        if self.unsynced >= SYNC_EVERY || self.synced_at.elapsed() >= SYNC_AFTER {
            self.sync()?;
        }
        Ok(())
    }

    fn sync(&mut self) -> Result<()> {
        if self.unsynced == 0 {
            return Ok(());
        }
        let tmp = suffixed(&self.path, ".tmp");
        let mut file = File::create(&tmp)?;
        serde_json::to_writer(&mut file, &self.pos)?;
        file.flush()?;
        file.sync_all()?;
        fs::rename(tmp, &self.path)?;
        File::open(self.path.parent().unwrap_or(Path::new(".")))?.sync_all()?;
        self.unsynced = 0;
        self.synced_at = Instant::now();
        Ok(())
    }
}

/// Tails the write-ahead log in `dir` for one sink. `name` identifies its cursor, which gates how
/// long the log keeps delivered segments. The cursor advances after the sink acknowledges, so a
/// crash replays at most the record in flight (at-least-once; the sinks deduplicate replays).
pub async fn run(dir: &Path, name: &str, sink: &Sink) -> Result<()> {
    let mut cursor = Cursor::open(dir, name, Reader::oldest(dir)?)?;
    let mut reader = Reader::new(dir, cursor.pos);
    let sink_name = sink.name();
    tracing::info!(
        sink = sink_name,
        segment = cursor.pos.segment,
        offset = cursor.pos.offset,
        "delivery started"
    );
    let result = tokio::select! {
        result = deliver(&mut cursor, &mut reader, sink) => result,
        () = terminated() => {
            tracing::info!("shutdown requested, saving the delivery cursor");
            Ok(())
        }
    };
    let _ = cursor.sync();
    result
}

async fn deliver(cursor: &mut Cursor, reader: &mut Reader, sink: &Sink) -> Result<()> {
    let sink_name = sink.name();
    let mut idle = 0_u32;
    loop {
        let at = reader.position();
        let Some(payload) = reader.next()? else {
            cursor.sync()?;
            idle = idle.saturating_add(1);
            sleep(if idle < IDLE_AFTER { POLL } else { IDLE_POLL }).await;
            continue;
        };
        idle = 0;
        let at = format!("{}:{}", at.segment, at.offset);
        let record: Record = serde_json::from_slice(&payload)
            .with_context(|| format!("invalid log record at {at}"))?;
        ensure!(record.version == 1, "unsupported record version at {at}");
        let producer = record.producer();
        let mut backoff = Duration::from_millis(250);
        let mut attempts = 0u32;
        loop {
            match sink.deliver(&record).await {
                Ok(counts) => {
                    if attempts > 0 {
                        tracing::info!(
                            at,
                            sink = sink_name,
                            producer,
                            attempts,
                            "delivery recovered"
                        );
                    }
                    tracing::debug!(
                        at,
                        sink = sink_name,
                        source = %record.source,
                        producer,
                        processed = record.events.len(),
                        written = counts.written,
                        bot_filtered = counts.bot_filtered,
                        profile_updates = counts.profile_updates,
                        unmapped_fields = counts.unmapped_fields,
                        "delivered"
                    );
                    break;
                }
                Err(Failure::Retry(reason, retry_after)) => {
                    attempts += 1;
                    let delay = backoff.max(retry_after.unwrap_or_default());
                    tracing::warn!(
                        at,
                        sink = sink_name,
                        source = %record.source,
                        producer,
                        attempts,
                        reason,
                        ?delay,
                        "delivery failed, retrying"
                    );
                    cursor.sync()?;
                    sleep(delay).await;
                    backoff = (backoff * 2).min(Duration::from_secs(30));
                }
                Err(Failure::Stop(error)) => {
                    return Err(error.context(format!("delivery stopped at {at} (sink={sink_name}, source={}, producer={producer})", record.source)));
                }
            }
        }
        cursor.advance(reader.position())?;
    }
}

pub fn text<'a>(event: &'a Event, key: &str) -> Option<&'a str> {
    event
        .get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
}

#[test]
fn record_producer_supports_existing_envelopes() {
    for (field, expected) in [
        ("", "unknown"),
        (r#","producer":"backend""#, "backend"),
        (r#","producer":"https://example.test/secret""#, "unknown"),
    ] {
        let record: Record = serde_json::from_str(&format!(
            r#"{{"version":1,"source":"app","events":[]{field}}}"#
        ))
        .unwrap();
        assert_eq!(record.producer(), expected);
    }
}

#[cfg(test)]
mod cursor_tests {
    use super::*;
    use crate::wal::scratch;

    fn at(offset: u64) -> Position {
        Position { segment: 0, offset }
    }

    #[test]
    fn a_killed_process_resumes_at_the_last_record_and_a_torn_live_file_falls_back() {
        let dir = scratch("cursor");
        let mut cursor = Cursor::open(&dir, "w", at(0)).unwrap();
        cursor.advance(at(10)).unwrap();
        cursor.sync().unwrap();
        for offset in [20, 30, 40] {
            cursor.advance(at(offset)).unwrap();
        }
        assert_eq!(cursor.unsynced, 3, "records between syncs are not fsynced");
        drop(cursor);
        let durable: Position =
            serde_json::from_slice(&fs::read(dir.join("w.cursor")).unwrap()).unwrap();
        assert_eq!(durable, at(10));
        assert_eq!(
            Cursor::open(&dir, "w", at(0)).unwrap().pos,
            at(40),
            "a killed process loses nothing"
        );
        fs::write(dir.join("w.cursor.live"), b"{\"segment\":0,\"off").unwrap();
        assert_eq!(
            Cursor::open(&dir, "w", at(0)).unwrap().pos,
            at(10),
            "a torn live file falls back"
        );
        fs::write(dir.join("w.cursor.live"), []).unwrap();
        assert_eq!(Cursor::open(&dir, "w", at(0)).unwrap().pos, at(10));
    }

    #[test]
    fn syncs_every_batch_and_refuses_a_second_owner() {
        let dir = scratch("cursor-batch");
        let mut cursor = Cursor::open(&dir, "w", at(0)).unwrap();
        for n in 1..=u64::from(SYNC_EVERY) {
            cursor.advance(at(n)).unwrap();
        }
        assert!(
            cursor.unsynced <= 1,
            "checkpointed after a batch of records"
        );
        let durable: Position =
            serde_json::from_slice(&fs::read(dir.join("w.cursor")).unwrap()).unwrap();
        assert!(durable.offset >= u64::from(SYNC_EVERY) - 1);
        assert!(
            Cursor::open(&dir, "w", at(0)).is_err(),
            "one owner per cursor"
        );
    }
}
