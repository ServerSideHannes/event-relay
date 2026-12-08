pub(crate) mod clickhouse;
pub(crate) mod mixpanel;

use std::{
    collections::{BTreeSet, HashSet, VecDeque},
    env,
    fs::{self, File, OpenOptions},
    io::{ErrorKind, Write},
    net::SocketAddr,
    os::unix::fs::FileExt,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use reqwest::{Client, Response, StatusCode, Url};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tokio::{net::TcpListener, sync::Notify, time::sleep};

use self::{clickhouse::ClickHouse, mixpanel::Mixpanel};
use crate::buffer::{Buffer, Key, page_limit};
use crate::ingest::valid_producer;

const POLL: Duration = Duration::from_millis(50);
const FALLBACK_POLL: Duration = Duration::from_secs(1);

/// What ends an idle wait: a notification from ingest, or the poll timer if none arrives.
pub struct Wake {
    notify: Arc<Notify>,
    pushed: PushQueue,
    listening: bool,
    poll: Duration,
}

/// A committed row that ingest attached to a notification. It is a latency shortcut only: the cursor still
/// advances solely from reads, so a lost, late or duplicate push can never lose or reorder the log.
#[derive(Deserialize)]
struct Pushed {
    id: String,
    source: String,
    payload: String,
}

type PushQueue = Arc<Mutex<Vec<Pushed>>>;

// A pushed row is delivered before the cursor can cover it, so a crash replays at most this many extra rows.
const MAX_PUSHED: usize = 2;
const RECENT: usize = 50_000;

/// Ids already delivered, so a push and the read that follows it deliver a row once.
struct Recent {
    ids: HashSet<String>,
    order: VecDeque<String>,
}

impl Recent {
    fn new() -> Self {
        Self {
            ids: HashSet::new(),
            order: VecDeque::new(),
        }
    }

    fn contains(&self, id: &str) -> bool {
        self.ids.contains(id)
    }

    fn insert(&mut self, id: &str) -> bool {
        if !self.ids.insert(id.to_owned()) {
            return false;
        }
        self.order.push_back(id.to_owned());
        if self.order.len() > RECENT
            && let Some(old) = self.order.pop_front()
        {
            self.ids.remove(&old);
        }
        true
    }
}

impl Wake {
    pub fn polling() -> Self {
        Self {
            notify: Arc::new(Notify::new()),
            pushed: Arc::default(),
            listening: false,
            poll: POLL,
        }
    }

    pub async fn listen(bind: &str) -> Result<(Self, SocketAddr)> {
        let notify = Arc::new(Notify::new());
        let pushed = PushQueue::default();
        let listener = TcpListener::bind(bind).await?;
        let addr = listener.local_addr()?;
        let router = axum::Router::new()
            .route(
                "/notify",
                axum::routing::post(
                    |axum::extract::State((notify, pushed)): axum::extract::State<(
                        Arc<Notify>,
                        PushQueue,
                    )>,
                     body: axum::body::Bytes| async move {
                        let rows = body
                            .split(|byte| *byte == b'\n')
                            .filter(|line| !line.is_empty())
                            .map_while(|line| serde_json::from_slice::<Pushed>(line).ok());
                        let mut queue = pushed.lock().unwrap_or_else(|e| e.into_inner());
                        let room = MAX_PUSHED.saturating_sub(queue.len());
                        queue.extend(rows.take(room));
                        drop(queue);
                        notify.notify_one();
                        StatusCode::NO_CONTENT
                    },
                ),
            )
            .with_state((notify.clone(), pushed.clone()));
        tokio::spawn(async move { axum::serve(listener, router).await });
        tracing::info!(%addr, "listening for ingest notifications");
        Ok((
            Self {
                notify,
                pushed,
                listening: true,
                poll: FALLBACK_POLL,
            },
            addr,
        ))
    }

    #[cfg(test)]
    pub fn set_poll(&mut self, poll: Duration) {
        self.poll = poll;
    }

    fn take_pushed(&self) -> Vec<Pushed> {
        std::mem::take(&mut *self.pushed.lock().unwrap_or_else(|e| e.into_inner()))
    }

    async fn idle(&self) {
        tokio::select! {
            _ = self.notify.notified() => {}
            _ = sleep(self.poll) => {}
        }
    }
}

pub type Event = Map<String, Value>;

#[derive(Deserialize)]
struct Record {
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

#[derive(Serialize, Deserialize)]
struct Position {
    target: String,
    block: u64,
    id: String,
}

// The durable file is replaced atomically and fsynced every SYNC_EVERY records or SYNC_AFTER, and whenever the
// worker goes idle. Between those, each record is also written, without fsync, to a fixed-size live file: it
// survives a process crash (so replay stays at the one in-flight record) but may be lost or torn on power loss,
// in which case startup falls back to the durable file.
const SYNC_EVERY: u32 = 32;
const SYNC_AFTER: Duration = Duration::from_millis(100);
const LIVE_SIZE: usize = 1024;

struct Cursor {
    path: PathBuf,
    live: File,
    state: Position,
    unsynced: u32,
    synced_at: Instant,
    _lock: File,
}

impl Cursor {
    fn open(path: PathBuf, target: String) -> Result<Self> {
        let lock_path = suffixed(&path, ".lock");
        let lock = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock_path)?;
        lock.try_lock().context("cursor already in use")?;
        let state = match fs::read(&path) {
            Ok(raw) => serde_json::from_slice::<Position>(&raw).context("invalid cursor file")?,
            Err(err) if err.kind() == ErrorKind::NotFound => {
                let start = Key::start();
                Position {
                    target: target.clone(),
                    block: start.block,
                    id: start.id,
                }
            }
            Err(err) => return Err(err.into()),
        };
        ensure!(
            state.target == target,
            "cursor does not match the delivery configuration"
        );
        let live_path = suffixed(&path, ".live");
        let (state, resumed_live) = match fs::read(&live_path)
            .ok()
            .and_then(|raw| serde_json::from_slice::<Position>(&raw).ok())
        {
            Some(live) if live.target == target && live.block > state.block => (live, true),
            _ => (state, false),
        };
        let live = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(live_path)?;
        Ok(Self {
            path,
            live,
            state,
            unsynced: u32::from(resumed_live),
            synced_at: Instant::now(),
            _lock: lock,
        })
    }

    fn after(&self) -> Key {
        Key {
            block: self.state.block,
            id: self.state.id.clone(),
            source: String::new(),
            payload: String::new(),
        }
    }

    fn advance(&mut self, key: &Key) -> Result<()> {
        self.state.block = key.block;
        self.state.id = key.id.clone();
        let mut line = serde_json::to_vec(&self.state)?;
        if line.len() < LIVE_SIZE {
            line.resize(LIVE_SIZE, b' ');
        }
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
        serde_json::to_writer(&mut file, &self.state)?;
        file.flush()?;
        file.sync_all()?;
        fs::rename(tmp, &self.path)?;
        File::open(
            self.path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or_else(|| std::path::Path::new(".")),
        )?
        .sync_all()?;
        self.unsynced = 0;
        self.synced_at = Instant::now();
        Ok(())
    }
}

fn suffixed(path: &std::path::Path, extension: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(extension);
    name.into()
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
}

impl Sink {
    fn identity(&self) -> String {
        match self {
            Self::ClickHouse(sink) => sink.identity(),
            Self::Mixpanel(sink) => sink.identity(),
        }
    }

    fn name(&self) -> &'static str {
        match self {
            Self::ClickHouse(_) => "clickhouse",
            Self::Mixpanel(_) => "mixpanel",
        }
    }

    async fn deliver(&self, events: &[Event]) -> DeliveryResult<DeliveryCounts> {
        match self {
            Self::ClickHouse(sink) => Ok(DeliveryCounts {
                written: events.len(),
                unmapped_fields: sink.deliver(events).await?,
                ..DeliveryCounts::default()
            }),
            Self::Mixpanel(sink) => sink.deliver(events).await,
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

async fn terminated() {
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .expect("SIGTERM handler");
    tokio::select! {
        _ = term.recv() => {}
        _ = tokio::signal::ctrl_c() => {}
    }
}

pub async fn from_env(kind: &str) -> Result<()> {
    let source_list = env::var("ANALYTICS_DELIVERY_SOURCES")?;
    let sources = source_list.split_whitespace().map(str::to_owned).collect();
    let sink = match kind {
        "clickhouse" => Sink::ClickHouse(ClickHouse::from_env()?.with_string_column_prefixes(
            &env::var("ANALYTICS_CLICKHOUSE_STRING_COLUMN_PREFIXES").unwrap_or_default(),
        )?),
        "clickhouse-json" => Sink::ClickHouse(ClickHouse::from_env()?.with_json_payload()),
        "mixpanel" => Sink::Mixpanel(Mixpanel::from_env()?),
        _ => bail!("expected deliver clickhouse-json, clickhouse, or mixpanel"),
    };
    let wake = match env::var("ANALYTICS_NOTIFY_BIND") {
        Ok(bind) => Wake::listen(&bind).await?.0,
        Err(_) => Wake::polling(),
    };
    run(
        Buffer::from_env()?,
        env::var("ANALYTICS_DELIVERY_CURSOR")?.into(),
        sources,
        sink,
        wake,
    )
    .await
}

pub async fn run(
    buffer: Buffer,
    path: PathBuf,
    sources: BTreeSet<String>,
    sink: Sink,
    wake: Wake,
) -> Result<()> {
    ensure!(
        !sources.is_empty(),
        "at least one delivery source must be configured"
    );
    let mut cursor = Cursor::open(
        path,
        serde_json::to_string(&(buffer.identity(), sink.identity(), &sources))?,
    )?;
    buffer.verify().await?;
    tracing::info!(
        block = cursor.state.block,
        sources = ?sources,
        cursor = %cursor.path.display(),
        "delivery started"
    );
    let result = tokio::select! {
        result = deliver(&mut cursor, &buffer, &sources, &sink, &wake) => result,
        () = terminated() => {
            tracing::info!("shutdown requested, saving the delivery cursor");
            Ok(())
        }
    };
    let _ = cursor.sync();
    result
}

async fn deliver(
    cursor: &mut Cursor,
    buffer: &Buffer,
    sources: &BTreeSet<String>,
    sink: &Sink,
    wake: &Wake,
) -> Result<()> {
    let mut recent = Recent::new();
    let mut caught_up = false;
    // One read scans every not-yet-merged part, so fewer, larger reads cost ClickHouse far less than many small ones.
    let mut limit = page_limit(&[]);
    loop {
        let pushed = wake.take_pushed();
        if caught_up {
            for row in pushed {
                if sources.contains(&row.source) && recent.insert(&row.id) {
                    deliver_record(sink, &row.id, &row.payload).await?;
                }
            }
        }
        let rows = match buffer.read(&cursor.after(), sources, limit).await {
            Ok(rows) => rows,
            Err(Failure::Stop(error)) => return Err(error.context("buffer read stopped")),
            Err(Failure::Retry(reason, _)) => {
                tracing::warn!(
                    block = cursor.state.block,
                    reason,
                    "buffer read failed, retrying"
                );
                sleep(POLL).await;
                continue;
            }
        };
        caught_up = rows.len() < usize::try_from(limit).unwrap_or(usize::MAX);
        limit = page_limit(&rows);
        if rows.is_empty() {
            cursor.sync()?;
            wake.idle().await;
            continue;
        }
        for key in &rows {
            if !sources.contains(&key.source) {
                tracing::trace!(id = %key.id, source = %key.source, "skipped record for unconfigured source");
                continue;
            }
            if !recent.contains(&key.id) {
                deliver_record(sink, &key.id, &key.payload).await?;
                recent.insert(&key.id);
            }
            cursor.advance(key)?;
        }
        if let Some(last) = rows.last()
            && cursor.state.id != last.id
        {
            cursor.advance(last)?;
        }
        if caught_up && wake.listening {
            wake.idle().await;
        }
    }
}

async fn deliver_record(sink: &Sink, id: &str, payload: &str) -> Result<()> {
    let record: Record =
        serde_json::from_str(payload).with_context(|| format!("invalid buffer record {id}"))?;
    ensure!(record.version == 1, "unsupported record version in {id}");
    let sink_name = sink.name();
    let producer = record.producer();
    let mut backoff = Duration::from_millis(250);
    let mut attempts = 0u32;
    loop {
        match sink.deliver(&record.events).await {
            Ok(counts) => {
                if attempts > 0 {
                    tracing::info!(%id, sink = sink_name, producer, attempts, "delivery recovered");
                }
                tracing::debug!(
                    %id,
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
                return Ok(());
            }
            Err(Failure::Retry(reason, retry_after)) => {
                attempts += 1;
                let delay = backoff.max(retry_after.unwrap_or_default());
                tracing::warn!(
                    %id,
                    sink = sink_name,
                    source = %record.source,
                    producer,
                    attempts,
                    reason,
                    ?delay,
                    "delivery failed, retrying"
                );
                sleep(delay).await;
                backoff = (backoff * 2).min(Duration::from_secs(30));
            }
            Err(Failure::Stop(error)) => {
                return Err(error.context(format!(
                    "delivery stopped at record {id} (sink={sink_name}, source={}, producer={producer})",
                    record.source
                )));
            }
        }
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
mod recent_tests {
    use super::*;

    #[test]
    fn remembers_recent_ids_once_and_forgets_the_oldest() {
        let mut recent = Recent::new();
        assert!(recent.insert("a"));
        assert!(!recent.insert("a"));
        assert!(recent.contains("a"));
        for n in 0..RECENT {
            recent.insert(&n.to_string());
        }
        assert!(
            !recent.contains("a"),
            "the oldest id is evicted at capacity"
        );
        assert!(recent.contains(&(RECENT - 1).to_string()));
        assert_eq!(recent.ids.len(), recent.order.len());
    }
}

#[cfg(test)]
mod cursor_tests {
    use super::*;

    fn key(block: u64) -> Key {
        Key {
            block,
            id: format!("00000000-0000-0000-0000-{block:012}"),
            source: String::new(),
            payload: String::new(),
        }
    }

    fn scratch(name: &str) -> PathBuf {
        let dir = env::temp_dir().join(format!("er-cursor-{name}-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&dir).unwrap();
        dir.join("cursor.json")
    }

    #[test]
    fn process_crash_resumes_from_the_last_record_and_power_loss_from_the_last_sync() {
        let path = scratch("crash");
        let mut cursor = Cursor::open(path.clone(), "t".into()).unwrap();
        cursor.advance(&key(1)).unwrap();
        cursor.sync().unwrap();
        for block in 2..=5 {
            cursor.advance(&key(block)).unwrap();
        }
        assert_eq!(cursor.unsynced, 4, "records between syncs are not fsynced");
        drop(cursor);
        let durable: Position = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert_eq!(durable.block, 1);
        assert_eq!(
            Cursor::open(path.clone(), "t".into()).unwrap().state.block,
            5,
            "a killed process loses nothing"
        );
        fs::write(suffixed(&path, ".live"), b"{\"target\":\"t\",\"bl").unwrap();
        assert_eq!(
            Cursor::open(path.clone(), "t".into()).unwrap().state.block,
            1,
            "a torn live file falls back to the durable one"
        );
        fs::write(suffixed(&path, ".live"), []).unwrap();
        assert_eq!(
            Cursor::open(path.clone(), "t".into()).unwrap().state.block,
            1
        );
        assert!(Cursor::open(path, "other".into()).is_err());
    }

    #[test]
    fn syncs_every_batch_of_records() {
        let path = scratch("batch");
        let mut cursor = Cursor::open(path.clone(), "t".into()).unwrap();
        for block in 1..=u64::from(SYNC_EVERY) {
            cursor.advance(&key(block)).unwrap();
        }
        assert_eq!(cursor.unsynced, 0);
        let durable: Position = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert_eq!(durable.block, u64::from(SYNC_EVERY));
    }
}
