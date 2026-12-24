//! Local write-ahead log. Ingest appends framed records to segment files and acknowledges after a group
//! `fdatasync`; delivery workers tail the same files and keep their own cursors next to them.
//!
//! Frame: `len: u32 LE | check: u64 LE | payload`, where `check` is the first 8 bytes of SHA-256(payload).

use std::{
    fs::{self, File, OpenOptions},
    io::{self, BufReader, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc,
    },
    time::{Duration, Instant, UNIX_EPOCH},
};

use anyhow::{Context, Result, anyhow, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, oneshot},
    time::timeout,
};

const HEADER: usize = 12;
const MAX_FRAME: usize = 4 * 1024 * 1024;
const SEGMENT_BYTES: u64 = 64 * 1024 * 1024;
const MAX_GROUP_BYTES: usize = 8 * 1024 * 1024;
const READ_CHUNK: usize = 256 * 1024;
const DEADLINE: Duration = Duration::from_secs(5);
const GC_EVERY: Duration = Duration::from_secs(5);
const IN_FLIGHT_KIB: usize = 64 * 1024;
type Job = (Vec<u8>, oneshot::Sender<Result<(), String>>, OwnedSemaphorePermit);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Position {
    pub segment: u64,
    pub offset: u64,
}

fn segment_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("{id:016}.wal"))
}

fn segments(dir: &Path) -> Result<Vec<u64>> {
    let mut ids = Vec::new();
    for entry in fs::read_dir(dir)? {
        let name = entry?.file_name();
        if let Some(id) = name.to_str().and_then(|s| s.strip_suffix(".wal")?.parse().ok()) {
            ids.push(id);
        }
    }
    ids.sort_unstable();
    Ok(ids)
}

pub fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

fn check(payload: &[u8]) -> [u8; 8] {
    Sha256::digest(payload)[..8].try_into().unwrap()
}

fn encode(buf: &mut Vec<u8>, payload: &[u8]) {
    buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    buf.extend_from_slice(&check(payload));
    buf.extend_from_slice(payload);
}

fn read_frame(file: &mut impl Read, payload: &mut Vec<u8>) -> io::Result<()> {
    let mut header = [0; HEADER];
    file.read_exact(&mut header)?;
    let len = u32::from_le_bytes(header[..4].try_into().unwrap()) as usize;
    if len > MAX_FRAME {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid frame length"));
    }
    payload.resize(len, 0);
    file.read_exact(payload)?;
    if check(payload) != header[4..] {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "frame checksum mismatch"));
    }
    Ok(())
}

struct Shared {
    slots: Arc<Semaphore>,
    failed: AtomicBool,
    total_bytes: AtomicU64,
    max_bytes: u64,
}

struct Active {
    dir: PathBuf,
    id: u64,
    file: File,
    len: u64,
}

impl Active {
    /// Opens the newest segment, cutting off a torn tail left by a crash.
    fn recover(dir: &Path) -> Result<Self> {
        let id = segments(dir)?.last().copied().unwrap_or(0);
        let path = segment_path(dir, id);
        let mut options = OpenOptions::new();
        options.create(true).read(true).append(true);
        let file = options.open(&path).with_context(|| format!("open {}", path.display()))?;
        let mut reader = Reader::new(dir, Position { segment: id, offset: 0 });
        reader.file = Some(BufReader::with_capacity(READ_CHUNK, file.try_clone()?));
        while reader.peek()?.is_some() {
            reader.consume();
        }
        let Position { segment, offset: len } = reader.position();
        ensure!(segment == id, "WAL rotated during recovery");
        let size = file.metadata()?.len();
        if len < size {
            tracing::warn!(segment = id, discarded = size - len, "discarding torn WAL tail");
            file.set_len(len)?;
            file.sync_all()?;
        }
        sync_dir(dir)?;
        tracing::info!(segment = id, bytes = len, "write-ahead log opened");
        Ok(Self { dir: dir.to_owned(), id, file, len })
    }

    fn rotate(&mut self) -> io::Result<()> {
        let id = self.id + 1;
        let file =
            OpenOptions::new().create_new(true).append(true).open(segment_path(&self.dir, id))?;
        sync_dir(&self.dir)?;
        (self.id, self.file, self.len) = (id, file, 0);
        Ok(())
    }

    fn append(&mut self, frames: &[u8], shared: &Shared) -> io::Result<Duration> {
        let bytes = frames.len() as u64;
        if self.len + bytes > SEGMENT_BYTES {
            self.rotate()?;
        }
        self.file.write_all(frames)?;
        let start = Instant::now();
        self.file.sync_data()?;
        let sync = start.elapsed();
        self.len += bytes;
        shared.total_bytes.fetch_add(bytes, Ordering::Relaxed);
        if self.len >= shared.max_bytes {
            self.rotate()?;
        }
        Ok(sync)
    }

    fn write_loop(mut self, jobs: mpsc::Receiver<Job>, shared: Arc<Shared>) {
        let mut frames = Vec::new();
        let mut acks = Vec::new();
        let mut deadline = Instant::now();
        let mut remaining = 0usize;
        for first in &jobs {
            frames.clear();
            let mut next = Some(first);
            while let Some((payload, done, permit)) = next {
                remaining = remaining.saturating_sub(permit.num_permits());
                encode(&mut frames, &payload);
                acks.push((done, permit));
                if frames.len() >= MAX_GROUP_BYTES {
                    break;
                }
                next = jobs.try_recv().ok();
                if next.is_none()
                    && remaining > 0
                    && let Some(wait) = deadline.checked_duration_since(Instant::now())
                {
                    next = jobs.recv_timeout(wait).ok();
                }
            }
            let result = self.append(&frames, &shared).map(|sync| {
                deadline = Instant::now() + sync.min(Duration::from_millis(4));
                // Sample before releasing permits, leaving slack for stragglers.
                remaining = (IN_FLIGHT_KIB - shared.slots.available_permits()) * 7 / 8;
            });
            shared.failed.store(result.is_err(), Ordering::Relaxed);
            if let Err(error) = &result {
                tracing::error!(%error, "write-ahead log append failed");
                if let Err(error) = self.file.set_len(self.len) {
                    tracing::error!(%error, "cannot roll back WAL write");
                    return;
                }
            }
            let result = result.map_err(|error| error.to_string());
            for (done, _permit) in acks.drain(..) {
                let _ = done.send(result.clone());
            }
        }
    }
}

pub struct Wal {
    dir: PathBuf,
    consumers: Vec<String>,
    jobs: mpsc::Sender<Job>,
    shared: Arc<Shared>,
}

impl Wal {
    /// `consumers` are the delivery workers whose cursors gate segment deletion. With none, closed
    /// segments are deleted straight away, so an ingest-only deployment keeps nothing.
    pub fn open(dir: &Path, max_bytes: u64, consumers: Vec<String>) -> Result<Self> {
        fs::create_dir_all(dir)?;
        ensure!(max_bytes > 0, "write-ahead log size must be positive");
        let mut active = Active::recover(dir)?;
        if active.len >= max_bytes {
            active.rotate()?;
        }
        let mut total = 0;
        for id in segments(dir)? {
            total += fs::metadata(segment_path(dir, id))?.len();
        }
        let shared = Arc::new(Shared {
            slots: Arc::new(Semaphore::new(IN_FLIGHT_KIB)),
            failed: AtomicBool::new(false),
            total_bytes: AtomicU64::new(total),
            max_bytes,
        });
        let (jobs, queue) = mpsc::channel();
        let writer_shared = shared.clone();
        std::thread::Builder::new()
            .name("wal-writer".into())
            .spawn(move || active.write_loop(queue, writer_shared))?;
        tokio::spawn(collect_garbage(dir.to_owned(), consumers.clone(), Arc::downgrade(&shared)));
        Ok(Self { dir: dir.to_owned(), consumers, jobs, shared })
    }

    pub fn ready(&self) -> bool {
        !self.shared.failed.load(Ordering::Relaxed)
            && self.shared.total_bytes.load(Ordering::Relaxed) < self.shared.max_bytes
    }

    /// Prometheus text. Ingest reports for the workers, which have no port and may not be running.
    pub fn metrics(&self) -> Result<String> {
        let segments = segments(&self.dir)?
            .into_iter()
            .map(|id| Ok((id, file_len(&segment_path(&self.dir, id))?)))
            .collect::<Result<Vec<_>>>()?;
        let mut undelivered = String::new();
        let mut delivered_at = String::new();
        let mut quarantined = String::new();
        for sink in &self.consumers {
            let live = self.dir.join(format!("{sink}.cursor.live"));
            let cursor = [self.dir.join(format!("{sink}.cursor")), live.clone()]
                .iter()
                .filter_map(|path| serde_json::from_slice(&fs::read(path).ok()?).ok())
                .max()
                .unwrap_or_default();
            let Position { segment, offset } = cursor;
            let waiting: u64 = segments
                .iter()
                .filter(|(id, _)| *id >= segment)
                .map(|(id, len)| if *id == segment { len.saturating_sub(offset) } else { *len })
                .sum();
            let moved = fs::metadata(live).and_then(|file| file.modified()).ok();
            let moved = moved.and_then(|time| time.duration_since(UNIX_EPOCH).ok());
            let moved = moved.unwrap_or_default().as_secs();
            let kept = file_len(&self.dir.join(format!("{sink}.quarantine.jsonl")))?;
            let label = format!("{{sink=\"{sink}\"}}");
            undelivered += &format!("event_relay_undelivered_bytes{label} {waiting}\n");
            delivered_at +=
                &format!("event_relay_last_delivery_timestamp_seconds{label} {moved}\n");
            quarantined += &format!("event_relay_quarantine_bytes{label} {kept}\n");
        }
        let log: u64 = segments.iter().map(|(_, len)| len).sum();
        Ok(format!(
            "# TYPE event_relay_log_bytes gauge\nevent_relay_log_bytes {log}\n\
             # TYPE event_relay_undelivered_bytes gauge\n{undelivered}\
             # TYPE event_relay_last_delivery_timestamp_seconds gauge\n{delivered_at}\
             # TYPE event_relay_quarantine_bytes gauge\n{quarantined}"
        ))
    }

    /// Returns once the record is on disk.
    pub async fn publish(&self, payload: Vec<u8>) -> Result<()> {
        ensure!(payload.len() <= MAX_FRAME, "record is too large");
        ensure!(
            self.shared.total_bytes.load(Ordering::Relaxed) < self.shared.max_bytes,
            "write-ahead log is full; delivery is behind"
        );
        let kib = payload.len().div_ceil(1024).max(1) as u32;
        let slots = self.shared.slots.clone();
        let permit = slots.try_acquire_many_owned(kib).context("WAL queue full")?;
        let (done, result) = oneshot::channel();
        self.jobs.send((payload, done, permit)).map_err(|_| anyhow!("WAL writer stopped"))?;
        timeout(DEADLINE, result)
            .await
            .context("WAL append timed out")?
            .context("WAL writer stopped")?
            .map_err(anyhow::Error::msg)
    }
}

/// A file that was deleted or never written has no bytes.
fn file_len(path: &Path) -> io::Result<u64> {
    match fs::metadata(path) {
        Ok(file) => Ok(file.len()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(0),
        Err(error) => Err(error),
    }
}

async fn collect_garbage(dir: PathBuf, consumers: Vec<String>, shared: std::sync::Weak<Shared>) {
    loop {
        tokio::time::sleep(GC_EVERY).await;
        let Some(shared) = shared.upgrade() else { return };
        if let Err(error) = collect_once(&dir, &consumers, &shared) {
            tracing::warn!(error = format!("{error:#}"), "write-ahead log cleanup failed");
        }
    }
}

fn collect_once(dir: &Path, consumers: &[String], shared: &Shared) -> Result<()> {
    #[derive(Deserialize)]
    struct Saved {
        segment: u64,
    }
    let mut ids = segments(dir)?;
    let Some(mut floor) = ids.pop() else { return Ok(()) };
    for name in consumers {
        let Ok(raw) = fs::read(dir.join(format!("{name}.cursor"))) else {
            return Ok(());
        };
        floor = floor.min(serde_json::from_slice::<Saved>(&raw)?.segment);
    }
    for id in ids.into_iter().take_while(|id| *id < floor) {
        let path = segment_path(dir, id);
        let size = fs::metadata(&path)?.len();
        fs::remove_file(&path)?;
        shared.total_bytes.fetch_sub(size, Ordering::Relaxed);
        tracing::debug!(segment = id, "removed delivered write-ahead log segment");
    }
    Ok(())
}

/// Tails the segment files from a position. Reads go through the page cache, so a record that
/// was just appended is visible within microseconds.
pub struct Reader {
    dir: PathBuf,
    pos: Position,
    file: Option<BufReader<File>>,
    payload: Vec<u8>,
    pending: bool,
}

impl Reader {
    pub fn new(dir: &Path, pos: Position) -> Self {
        Self { dir: dir.to_owned(), pos, file: None, payload: Vec::new(), pending: false }
    }

    pub fn oldest(dir: &Path) -> Result<Position> {
        Ok(Position { segment: segments(dir)?.first().copied().unwrap_or(0), offset: 0 })
    }

    /// Position of the next record to read, i.e. just after the last one returned.
    pub fn position(&self) -> Position {
        self.pos
    }

    pub fn peek(&mut self) -> Result<Option<&[u8]>> {
        while !self.pending {
            let Position { segment, offset } = self.pos;
            if self.file.is_none() {
                let mut file = match File::open(segment_path(&self.dir, segment)) {
                    Ok(file) => file,
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {
                        let ids = segments(&self.dir)?;
                        // Segments are only deleted from the front, so a cursor behind them
                        // belongs to a worker that was left out of the consumers for a while.
                        if let Some(&oldest) = ids.first().filter(|oldest| segment < **oldest) {
                            tracing::warn!(
                                segment,
                                oldest,
                                "cursor segment is gone, skipping ahead"
                            );
                            self.pos = Position { segment: oldest, offset: 0 };
                            continue;
                        }
                        ensure!(
                            ids.is_empty() || ids.contains(&segment),
                            "missing WAL segment {segment}"
                        );
                        return Ok(None);
                    }
                    Err(e) => return Err(e.into()),
                };
                file.seek(SeekFrom::Start(offset))?;
                self.file = Some(BufReader::with_capacity(READ_CHUNK, file));
            }
            let file = self.file.as_mut().unwrap();
            match read_frame(file, &mut self.payload) {
                Ok(()) => self.pending = true,
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                    let sealed = segment_path(&self.dir, segment + 1).try_exists()?;
                    let len = file.get_ref().metadata()?.len();
                    self.pos.offset = offset.min(len);
                    file.seek(SeekFrom::Start(self.pos.offset))?;
                    if !sealed {
                        return Ok(None);
                    }
                    if len == self.pos.offset {
                        self.pos = Position { segment: segment + 1, offset: 0 };
                        self.file = None;
                        continue;
                    }
                    // Rotation can race the EOF read. Re-read the sealed tail before moving on.
                    read_frame(file, &mut self.payload)
                        .with_context(|| format!("incomplete sealed WAL at {segment}:{offset}"))?;
                    self.pending = true;
                }
                Err(e) => return Err(e).with_context(|| format!("read WAL at {segment}:{offset}")),
            }
        }
        Ok(Some(&self.payload))
    }

    pub fn consume(&mut self) {
        debug_assert!(self.pending);
        self.pos.offset += (HEADER + self.payload.len()) as u64;
        self.pending = false;
    }

    #[cfg(test)]
    pub fn next(&mut self) -> Result<Option<Vec<u8>>> {
        let Some(payload) = self.peek()?.map(<[u8]>::to_vec) else { return Ok(None) };
        self.consume();
        Ok(Some(payload))
    }
}

#[cfg(test)]
pub fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("er-wal-{name}-{}", uuid::Uuid::new_v4()));
    fs::create_dir_all(&dir).unwrap();
    dir
}

#[cfg(test)]
mod tests {
    use super::*;

    fn drain(reader: &mut Reader) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        while let Some(payload) = reader.next().unwrap() {
            out.push(payload);
        }
        out
    }

    #[test]
    fn failed_rollback_stops_the_writer_without_acknowledging() {
        let dir = scratch("rollback");
        let mut active = Active::recover(&dir).unwrap();
        active.file = File::open(segment_path(&dir, 0)).unwrap();
        let shared = Arc::new(Shared {
            slots: Arc::new(Semaphore::new(IN_FLIGHT_KIB)),
            failed: AtomicBool::new(false),
            total_bytes: AtomicU64::new(0),
            max_bytes: u64::MAX,
        });
        let (tx, rx) = mpsc::channel();
        let acks = [1, 2, 3].map(|size| {
            let (done, ack) = oneshot::channel();
            let permit = shared.slots.clone().try_acquire_many_owned(size).unwrap();
            tx.send((vec![42; size as usize * 1024], done, permit)).unwrap();
            ack
        });
        drop(tx);
        active.write_loop(rx, shared.clone());
        for ack in acks {
            assert!(ack.blocking_recv().is_err());
        }
        assert_eq!(shared.slots.available_permits(), IN_FLIGHT_KIB);
        assert!(shared.failed.load(Ordering::Relaxed));
        assert_eq!(shared.total_bytes.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn appended_records_are_read_in_order_and_survive_concurrent_writers() {
        let dir = scratch("order");
        let wal = Arc::new(Wal::open(&dir, u64::MAX, vec!["w".into()]).unwrap());
        let mut tasks = Vec::new();
        for writer in 0..8u8 {
            let wal = wal.clone();
            tasks.push(tokio::spawn(async move {
                for n in 0..50u8 {
                    wal.publish(vec![writer, n]).await.unwrap();
                }
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
        let mut reader = Reader::new(&dir, Reader::oldest(&dir).unwrap());
        let got = drain(&mut reader);
        assert_eq!(got.len(), 400);
        for writer in 0..8u8 {
            let mine: Vec<u8> = got.iter().filter(|r| r[0] == writer).map(|r| r[1]).collect();
            assert_eq!(mine, (0..50u8).collect::<Vec<_>>(), "per-writer order");
        }
        assert!(reader.next().unwrap().is_none());
        wal.publish(b"late".to_vec()).await.unwrap();
        assert_eq!(reader.next().unwrap().unwrap(), b"late");
    }

    #[tokio::test]
    async fn a_torn_tail_is_cut_off_on_recovery_and_a_resumed_reader_sees_the_new_record() {
        let dir = scratch("torn");
        {
            let wal = Wal::open(&dir, u64::MAX, vec![]).unwrap();
            wal.publish(b"one".to_vec()).await.unwrap();
            wal.publish(b"two".to_vec()).await.unwrap();
        }
        let path = segment_path(&dir, 0);
        let mut torn = OpenOptions::new().append(true).open(&path).unwrap();
        let mut partial = Vec::new();
        encode(&mut partial, b"never acknowledged");
        torn.write_all(&partial[..partial.len() - 5]).unwrap();
        let mut reader = Reader::new(&dir, Position::default());
        assert_eq!(drain(&mut reader), [b"one".to_vec(), b"two".to_vec()]);
        assert_eq!(reader.position().offset, 2 * (HEADER as u64 + 3));
        let wal = Wal::open(&dir, u64::MAX, vec![]).unwrap();
        wal.publish(b"three".to_vec()).await.unwrap();
        assert_eq!(reader.next().unwrap().unwrap(), b"three");
    }

    #[test]
    fn recovery_never_discards_records_after_a_checksum_failure() {
        let dir = scratch("corrupt");
        let path = segment_path(&dir, 0);
        let mut bytes = Vec::new();
        encode(&mut bytes, b"one");
        encode(&mut bytes, b"two");
        bytes[HEADER] ^= 1;
        fs::write(&path, &bytes).unwrap();
        assert!(Active::recover(&dir).is_err());
        assert_eq!(fs::read(path).unwrap(), bytes);
    }

    #[test]
    fn a_partial_frame_in_a_closed_segment_is_not_an_idle_log() {
        let dir = scratch("sealed");
        fs::write(segment_path(&dir, 0), [1]).unwrap();
        fs::write(segment_path(&dir, 1), []).unwrap();
        let mut reader = Reader::new(&dir, Position::default());
        assert!(reader.peek().is_err());
        assert_eq!(reader.position(), Position::default());
    }

    #[tokio::test]
    async fn segments_roll_and_are_deleted_only_after_every_consumer_passed_them() {
        let dir = scratch("gc");
        let big = vec![7u8; 3 * 1024 * 1024];
        let wal = Wal::open(&dir, u64::MAX, vec!["a".into(), "b".into()]).unwrap();
        for _ in 0..30 {
            wal.publish(big.clone()).await.unwrap();
        }
        let ids = segments(&dir).unwrap();
        assert!(ids.len() >= 2, "rolled over: {ids:?}");
        let shared = &wal.shared;
        collect_once(&dir, &["a".into(), "b".into()], shared).unwrap();
        assert_eq!(segments(&dir).unwrap(), ids, "no cursors yet: keep everything");
        fs::write(dir.join("a.cursor"), format!(r#"{{"segment":{}}}"#, ids[1])).unwrap();
        collect_once(&dir, &["a".into(), "b".into()], shared).unwrap();
        assert_eq!(segments(&dir).unwrap(), ids, "b has not reported: keep everything");
        fs::write(dir.join("b.cursor"), format!(r#"{{"segment":{}}}"#, ids[1])).unwrap();
        collect_once(&dir, &["a".into(), "b".into()], shared).unwrap();
        assert_eq!(segments(&dir).unwrap(), ids[1..], "older segments go once both passed");
        let mut reader = Reader::new(&dir, Reader::oldest(&dir).unwrap());
        assert!(!drain(&mut reader).is_empty());
    }

    #[tokio::test]
    async fn metrics_show_what_each_sink_still_has_to_deliver() {
        let dir = scratch("metrics");
        let wal = Wal::open(&dir, u64::MAX, vec!["a".into(), "b".into()]).unwrap();
        wal.publish(vec![1; 88]).await.unwrap();
        wal.publish(vec![2; 88]).await.unwrap();
        fs::write(dir.join("a.cursor"), r#"{"segment":0,"offset":0}"#).unwrap();
        fs::write(dir.join("a.cursor.live"), r#"{"segment":0,"offset":100}   "#).unwrap();
        fs::write(dir.join("a.quarantine.jsonl"), "{}\n").unwrap();
        fs::write(segment_path(&dir, 1), [0; 7]).unwrap();
        let metrics = wal.metrics().unwrap();
        for line in [
            "event_relay_log_bytes 207",
            r#"event_relay_undelivered_bytes{sink="a"} 107"#,
            r#"event_relay_undelivered_bytes{sink="b"} 207"#,
            r#"event_relay_last_delivery_timestamp_seconds{sink="b"} 0"#,
            r#"event_relay_quarantine_bytes{sink="a"} 3"#,
            r#"event_relay_quarantine_bytes{sink="b"} 0"#,
        ] {
            assert!(metrics.lines().any(|found| found == line), "{line} in {metrics}");
        }
        assert!(!metrics.contains(r#"seconds{sink="a"} 0"#));
    }

    #[tokio::test]
    async fn a_full_log_rejects_new_records_and_reports_not_ready() {
        let dir = scratch("full");
        let wal = Wal::open(&dir, 100, vec![]).unwrap();
        assert!(wal.ready());
        wal.publish(vec![1; 200]).await.unwrap();
        assert!(!wal.ready());
        assert!(wal.publish(vec![2]).await.is_err());
        collect_once(&dir, &[], &wal.shared).unwrap();
        assert!(wal.ready(), "even a sub-segment limit must be reclaimable");
    }

    #[tokio::test]
    async fn a_cursor_behind_the_log_resumes_at_the_oldest_segment() {
        let dir = scratch("behind");
        let wal = Wal::open(&dir, u64::MAX, vec![]).unwrap();
        wal.publish(b"kept".to_vec()).await.unwrap();
        drop(wal);
        fs::rename(segment_path(&dir, 0), segment_path(&dir, 2)).unwrap();
        let mut reader = Reader::new(&dir, Position { segment: 1, offset: 40 });
        assert_eq!(reader.next().unwrap().unwrap(), b"kept");
        assert_eq!(reader.position().segment, 2);
    }

    #[tokio::test]
    async fn a_cursor_past_a_lost_tail_resumes_at_the_end() {
        let dir = scratch("clamp");
        let wal = Wal::open(&dir, u64::MAX, vec![]).unwrap();
        wal.publish(b"one".to_vec()).await.unwrap();
        let mut reader = Reader::new(&dir, Position { segment: 0, offset: 9999 });
        assert!(reader.next().unwrap().is_none());
        wal.publish(b"two".to_vec()).await.unwrap();
        assert_eq!(reader.next().unwrap().unwrap(), b"two");
    }
}
