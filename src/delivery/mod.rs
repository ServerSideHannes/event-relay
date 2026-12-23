pub(crate) mod clickhouse;
pub(crate) mod mixpanel;
mod quarantine;

use std::{
    collections::BTreeSet,
    convert::Infallible,
    env,
    fs::{self, File, OpenOptions},
    io::{ErrorKind, Write},
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use reqwest::{Client, Response, StatusCode, Url};
use serde::Deserialize;
use tokio::time::sleep;

use self::{clickhouse::ClickHouse, mixpanel::Mixpanel};
use crate::{
    Event, header_value, shutdown, text,
    wal::{Position, Reader, sync_dir},
};

#[derive(Deserialize)]
struct Record {
    version: u8,
    source: String,
    events: Vec<Event>,
}

fn decode_record(payload: &[u8], at: Position) -> Result<Record> {
    let record: Record = serde_json::from_slice(payload)
        .with_context(|| format!("invalid log record at {}:{}", at.segment, at.offset))?;
    ensure!(record.version == 1, "unsupported record version at {}:{}", at.segment, at.offset);
    Ok(record)
}

pub enum Sink {
    ClickHouse(ClickHouse),
    Mixpanel(Mixpanel),
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct DeliveryCounts {
    pub written: usize,
    pub bot_filtered: usize,
    pub profile_updates: usize,
    pub unmapped_fields: usize,
    pub rejected: Vec<Rejection>,
}

impl DeliveryCounts {
    fn reject(&mut self, index: usize, reason: &anyhow::Error) {
        self.rejected.push(Rejection { index, reason: format!("{reason:#}") });
    }

    /// Malformed client input is set aside: one bad event must not stall the whole log.
    fn usable<T>(&mut self, index: usize, result: Result<T>) -> Option<T> {
        result.inspect_err(|error| self.reject(index, error)).ok()
    }
}

/// An event the sink will never take, by its index in the delivered batch.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Rejection {
    pub index: usize,
    pub reason: String,
}

#[derive(Debug)]
pub enum Failure {
    Retry(&'static str, Option<Duration>),
    /// The sink refused the content of the request, so sending it again cannot help.
    Reject(anyhow::Error),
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

/// The sink's answer, whatever its status, unless the status says to retry.
pub async fn sent(request: reqwest::RequestBuilder) -> DeliveryResult<Response> {
    let response = request.send().await.map_err(|error| {
        tracing::warn!(error = %error.without_url(), "sink request failed");
        Failure::Retry("HTTP connection or timeout", None)
    })?;
    let status = response.status();
    let clickhouse_code = clickhouse_exception_code(&response);
    if let Some(code) = clickhouse_code.filter(|code| clickhouse::DATA_ERRORS.contains(code)) {
        return Err(Failure::Reject(anyhow::anyhow!("ClickHouse exception code {code}")));
    }
    if status.is_server_error()
        || matches!(status, StatusCode::TOO_MANY_REQUESTS | StatusCode::REQUEST_TIMEOUT)
    {
        let after = header_value(response.headers(), "retry-after");
        let retry_after = after.parse().ok().map(Duration::from_secs).or_else(|| {
            let until = chrono::DateTime::parse_from_rfc2822(after).ok()?;
            let seconds = (until.timestamp() - chrono::Utc::now().timestamp()).max(0);
            Some(Duration::from_secs(seconds as u64))
        });
        tracing::warn!(%status, ?retry_after, ?clickhouse_code, "sink returned retryable status");
        let reason = match status {
            StatusCode::TOO_MANY_REQUESTS => "HTTP rate limit",
            _ => "transient sink HTTP error",
        };
        return Err(Failure::Retry(reason, retry_after));
    }
    Ok(response)
}

pub async fn accepted(request: reqwest::RequestBuilder) -> DeliveryResult<Response> {
    let response = sent(request).await?;
    let status = response.status();
    if status.is_success() {
        return Ok(response);
    }
    Err(match clickhouse_exception_code(&response) {
        Some(code) => Failure::Stop(anyhow::anyhow!(
            "ClickHouse exception code {code}: sink returned HTTP {status}"
        )),
        None => refused(status),
    })
}

/// Other client errors, such as 401 or 404, point at our settings and not at the events.
fn refused(status: StatusCode) -> Failure {
    let error = anyhow::anyhow!("sink returned HTTP {status}");
    match status {
        StatusCode::BAD_REQUEST
        | StatusCode::PAYLOAD_TOO_LARGE
        | StatusCode::UNPROCESSABLE_ENTITY => Failure::Reject(error),
        _ => Failure::Stop(error),
    }
}

fn clickhouse_exception_code(response: &Response) -> Option<u32> {
    header_value(response.headers(), "x-clickhouse-exception-code").parse().ok()
}

/// Keeps a worker going in this process whatever ends it, including a panic. In Kubernetes a worker
/// container that exits makes the whole pod unready and takes its healthy ingest out of the Service.
pub async fn supervise<F>(kind: &str, start: impl Fn() -> F) -> Result<()>
where
    F: Future<Output = Result<()>> + Send + 'static,
{
    let mut delay = MIN_BACKOFF;
    loop {
        let error = match tokio::spawn(start()).await {
            Ok(Ok(())) => return Ok(()),
            Ok(Err(error)) => error,
            Err(panic) => panic.into(),
        };
        tracing::error!(
            worker = kind,
            error = format!("{error:#}"),
            ?delay,
            "delivery worker failed, restarting it"
        );
        tokio::select! {
            () = sleep(delay) => {}
            () = shutdown() => return Ok(()),
        }
        delay = (delay * 2).min(MAX_BACKOFF);
    }
}

pub async fn from_env(kind: String) -> Result<()> {
    let kind = kind.as_str();
    let source_list = env::var("ANALYTICS_DELIVERY_SOURCES")?;
    let sources = source_list.split_whitespace().map(str::to_owned).collect();
    let url = env::var("ANALYTICS_SINK_URL")?;
    let prefix = kind.to_ascii_uppercase();
    let setting = |key: &str| env::var(format!("ANALYTICS_{prefix}_{key}"));
    let sink = match kind {
        "clickhouse" => {
            let auth = match setting("USER") {
                Ok(user) => Some((user, setting("PASSWORD")?)),
                Err(_) => None,
            };
            let prefixes = setting("STRING_COLUMN_PREFIXES").unwrap_or_default();
            let ch = ClickHouse::new(&url, setting("DATABASE")?, setting("TABLE")?, auth)?;
            Sink::ClickHouse(ch.with_string_column_prefixes(&prefixes)?)
        }
        "mixpanel" => Sink::Mixpanel(Mixpanel::new(
            &url,
            setting("PROJECT_ID")?,
            setting("TOKEN")?,
            (setting("USER")?, setting("PASSWORD")?),
            setting("GROUP_KEY")?,
        )?),
        _ => bail!("expected deliver clickhouse or mixpanel"),
    };
    run(Path::new(&env::var("ANALYTICS_WAL_DIR")?), kind, sources, sink).await
}

const POLL: Duration = Duration::from_millis(1);
const IDLE_POLL: Duration = Duration::from_millis(10);
const IDLE_AFTER: u32 = 200;
const CLICKHOUSE_BATCH_WAIT: Duration = Duration::from_secs(2);
const BATCH_RECORDS: u32 = 128;
const BATCH_BYTES: usize = 256 * 1024;
const SYNC_EVERY: u32 = 32;
const SYNC_AFTER: Duration = Duration::from_millis(100);
const LIVE_SIZE: usize = 128;
const MIN_BACKOFF: Duration = Duration::from_millis(250);
const MAX_BACKOFF: Duration = Duration::from_secs(30);

struct Cursor {
    path: PathBuf,
    live: File,
    pos: Position,
    unsynced: u32,
    synced_at: Instant,
    _lock: File,
}

impl Cursor {
    fn open(dir: &Path, name: &str, fresh: Position) -> Result<Self> {
        let path = dir.join(format!("{name}.cursor"));
        let open = |path| OpenOptions::new().write(true).create(true).truncate(false).open(path);
        let lock = open(path.with_added_extension("lock"))?;
        lock.try_lock().context("cursor already in use")?;
        let (mut pos, mut unsynced) = match fs::read(&path) {
            Ok(raw) => {
                (serde_json::from_slice::<Position>(&raw).context("invalid cursor file")?, 0)
            }
            Err(error) if error.kind() == ErrorKind::NotFound => (fresh, 1),
            Err(error) => return Err(error.into()),
        };
        let live_path = path.with_added_extension("live");
        if let Some(live) = fs::read(&live_path)
            .ok()
            .and_then(|raw| serde_json::from_slice::<Position>(&raw).ok())
            .filter(|live| *live > pos)
        {
            (pos, unsynced) = (live, 1);
        }
        let live = open(live_path)?;
        Ok(Self { path, live, pos, unsynced, synced_at: Instant::now(), _lock: lock })
    }

    fn advance(&mut self, pos: Position, records: u32) -> Result<()> {
        self.pos = pos;
        let mut line = serde_json::to_vec(&pos)?;
        line.resize(LIVE_SIZE, b' ');
        self.live.write_all_at(&line, 0)?;
        self.unsynced += records;
        if self.unsynced >= SYNC_EVERY || self.synced_at.elapsed() >= SYNC_AFTER {
            self.sync()?;
        }
        Ok(())
    }

    fn sync(&mut self) -> Result<()> {
        if self.unsynced == 0 {
            return Ok(());
        }
        let tmp = self.path.with_added_extension("tmp");
        let mut file = File::create(&tmp)?;
        file.write_all(&serde_json::to_vec(&self.pos)?)?;
        file.sync_all()?;
        fs::rename(tmp, &self.path)?;
        sync_dir(self.path.parent().unwrap())?;
        self.unsynced = 0;
        self.synced_at = Instant::now();
        Ok(())
    }
}

/// Tails the write-ahead log in `dir` for one sink. `name` identifies its cursor, which gates how
/// long the log keeps delivered segments. The cursor advances after the sink acknowledges, so a
/// crash can replay the in-flight delivery (at-least-once; the sinks deduplicate replays).
///
/// Once started, delivery errors are retried, not returned. Events the sink will never take go to
/// `<name>.quarantine.jsonl` before the cursor passes them.
pub async fn run(dir: &Path, name: &str, sources: BTreeSet<String>, mut sink: Sink) -> Result<()> {
    ensure!(!sources.is_empty(), "at least one delivery source must be configured");
    let mut cursor = Cursor::open(dir, name, Reader::oldest(dir)?)?;
    tokio::select! {
        never = keep_delivering(dir, name, &mut cursor, &sources, &mut sink) => match never {},
        () = shutdown() => cursor.sync(),
    }
}

async fn keep_delivering(
    dir: &Path,
    name: &str,
    cursor: &mut Cursor,
    sources: &BTreeSet<String>,
    sink: &mut Sink,
) -> Infallible {
    let mut backoff = MIN_BACKOFF;
    let mut failed_at = None;
    loop {
        let reader = Reader::new(dir, cursor.pos);
        let Err(error) = deliver(dir, name, cursor, reader, sources, sink).await;
        if failed_at.replace(cursor.pos) != Some(cursor.pos) {
            backoff = MIN_BACKOFF;
        }
        tracing::error!(
            worker = name,
            error = format!("{error:#}"),
            delay = ?backoff,
            "delivery stopped, retrying from the cursor"
        );
        if let Err(error) = cursor.sync() {
            tracing::error!(worker = name, error = format!("{error:#}"), "cursor sync failed");
        }
        sleep(backoff).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

async fn deliver(
    dir: &Path,
    name: &str,
    cursor: &mut Cursor,
    mut reader: Reader,
    sources: &BTreeSet<String>,
    sink: &mut Sink,
) -> Result<Infallible> {
    let (sink_name, max_records, max_bytes) = match sink {
        Sink::ClickHouse(_) => ("clickhouse", 4096, 2 * 1024 * 1024),
        Sink::Mixpanel(_) => ("mixpanel", mixpanel::MAX_IMPORT_EVENTS as u32, 1024 * 1024),
    };
    let Position { segment, offset } = cursor.pos;
    tracing::info!(sink = sink_name, ?sources, segment, offset, "delivery started");
    let mixpanel = matches!(sink, Sink::Mixpanel(_));
    let mut idle = 0u32;
    let mut last_full = false;
    let mut events = Vec::new();
    loop {
        let start = reader.position();
        let draining = last_full && idle < IDLE_AFTER;
        let deadline = Instant::now() + if draining { SYNC_AFTER } else { CLICKHOUSE_BATCH_WAIT };
        let (mut records, mut bytes) = (0, 0);
        let mut waited = false;
        events.clear();
        while records < max_records && bytes < max_bytes && Instant::now() < deadline {
            let at = reader.position();
            let Some(payload) = reader.peek()? else {
                let wait = match draining {
                    _ if records == 0 => break,
                    true if waited => break,
                    true => 2 * IDLE_POLL,
                    false if mixpanel || last_full => break,
                    false => IDLE_POLL,
                };
                waited = true;
                sleep(wait.min(deadline.saturating_duration_since(Instant::now()))).await;
                continue;
            };
            waited = false;
            if records > 0 && bytes + payload.len() > max_bytes {
                break;
            }
            let record = decode_record(payload, at)?;
            let selected = sources.contains(&record.source);
            let separate = mixpanel
                && selected
                && record.events.iter().any(|e| !matches!(text(e, "type"), Some("track" | "page")));
            if separate && records > 0 {
                break;
            }
            records += 1;
            bytes += payload.len();
            last_full = records >= BATCH_RECORDS || bytes >= BATCH_BYTES;
            reader.consume();
            if selected {
                events.extend(record.events);
            } else {
                tracing::trace!(source = %record.source, "skipped record for unconfigured source");
            }
            if separate || events.is_empty() {
                break;
            }
        }
        if records == 0 {
            if reader.position() != cursor.pos {
                cursor.advance(reader.position(), 1)?;
            }
            cursor.sync()?;
            idle = idle.saturating_add(1);
            sleep(if idle < IDLE_AFTER { POLL } else { IDLE_POLL }).await;
            continue;
        }
        idle = 0;
        if events.is_empty() {
            cursor.advance(reader.position(), records)?;
            continue;
        }
        let at = format!("{}:{}", start.segment, start.offset);
        let mut backoff = MIN_BACKOFF;
        for attempts in 0u64.. {
            let result = match sink {
                Sink::ClickHouse(ch) => ch.deliver(&events).await,
                Sink::Mixpanel(mp) => mp.deliver(&events).await,
            };
            match result {
                Ok(DeliveryCounts {
                    written,
                    bot_filtered,
                    profile_updates,
                    unmapped_fields,
                    rejected,
                }) => {
                    if !rejected.is_empty() {
                        quarantine::store(dir, name, &at, &events, &rejected)?;
                    }
                    if attempts > 0 {
                        tracing::info!(at, sink = sink_name, attempts, "delivery recovered");
                    }
                    tracing::debug!(
                        at,
                        sink = sink_name,
                        records,
                        processed = events.len(),
                        written,
                        bot_filtered,
                        profile_updates,
                        unmapped_fields,
                        quarantined = rejected.len(),
                        "delivered"
                    );
                    break;
                }
                Err(Failure::Retry(reason, retry_after)) => {
                    let delay = backoff.max(retry_after.unwrap_or_default());
                    tracing::warn!(
                        at,
                        sink = sink_name,
                        attempts = attempts + 1,
                        reason,
                        ?delay,
                        "delivery failed, retrying"
                    );
                    cursor.sync()?;
                    sleep(delay).await;
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                }
                Err(Failure::Stop(error) | Failure::Reject(error)) => {
                    return Err(error)
                        .with_context(|| format!("delivery stopped at {at} (sink={sink_name})"));
                }
            }
        }
        cursor.advance(reader.position(), records)?;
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
        cursor.advance(at(10), 1).unwrap();
        cursor.sync().unwrap();
        for offset in [20, 30, 40] {
            cursor.advance(at(offset), 1).unwrap();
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
            cursor.advance(at(n), 1).unwrap();
        }
        assert!(cursor.unsynced <= 1, "checkpointed after a batch of records");
        let durable: Position =
            serde_json::from_slice(&fs::read(dir.join("w.cursor")).unwrap()).unwrap();
        assert!(durable.offset >= u64::from(SYNC_EVERY) - 1);
        assert!(Cursor::open(&dir, "w", at(0)).is_err(), "one owner per cursor");
    }
}
