//! Local write-ahead log. Ingest appends framed records to segment files and acknowledges after a group
//! `fdatasync`; delivery workers tail the same files and keep their own cursors next to them.
//!
//! Frame: `len: u32 LE | check: u64 LE | payload`, where `check` is the first 8 bytes of SHA-256(payload).

use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, anyhow, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::{
    sync::{mpsc, oneshot},
    time::timeout,
};

const HEADER: usize = 12;
const MAX_FRAME: usize = 4 * 1024 * 1024;
const SEGMENT_BYTES: u64 = 64 * 1024 * 1024;
const MAX_GROUP_BYTES: usize = 8 * 1024 * 1024;
const READ_CHUNK: usize = 256 * 1024;
const DEADLINE: Duration = Duration::from_secs(5);
const GC_EVERY: Duration = Duration::from_secs(5);
// A frame that fails its checksum is retried this many polls before the log is declared corrupt.
const CORRUPT_AFTER_POLLS: u32 = 500;

type Job = (Vec<u8>, oneshot::Sender<Result<(), String>>);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Position {
    pub segment: u64,
    pub offset: u64,
}

fn segment_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("{id:016}.wal"))
}

fn segments(dir: &Path) -> Result<Vec<u64>> {
    let mut ids: Vec<u64> = fs::read_dir(dir)?
        .filter_map(|entry| {
            let name = entry.ok()?.file_name().into_string().ok()?;
            name.strip_suffix(".wal")?.parse().ok()
        })
        .collect();
    ids.sort_unstable();
    Ok(ids)
}

fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

fn check(payload: &[u8]) -> u64 {
    let digest = Sha256::digest(payload);
    u64::from_le_bytes(digest[..8].try_into().unwrap())
}

fn encode(buf: &mut Vec<u8>, payload: &[u8]) {
    buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    buf.extend_from_slice(&check(payload).to_le_bytes());
    buf.extend_from_slice(payload);
}

enum Frame {
    Complete(usize),
    Incomplete,
    Bad,
}

fn frame_at(bytes: &[u8]) -> Frame {
    if bytes.len() < HEADER {
        return Frame::Incomplete;
    }
    let len = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
    if len > MAX_FRAME {
        return Frame::Bad;
    }
    if bytes.len() < HEADER + len {
        return Frame::Incomplete;
    }
    let sum = u64::from_le_bytes(bytes[4..HEADER].try_into().unwrap());
    if check(&bytes[HEADER..HEADER + len]) == sum {
        Frame::Complete(HEADER + len)
    } else {
        Frame::Bad
    }
}

struct Shared {
    sync: bool,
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
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(error) => return Err(error.into()),
        };
        let (mut good, mut records) = (0usize, 0u64);
        while let Frame::Complete(size) = frame_at(&bytes[good..]) {
            good += size;
            records += 1;
        }
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .with_context(|| format!("open {}", path.display()))?;
        if good < bytes.len() {
            tracing::warn!(
                segment = id,
                discarded = bytes.len() - good,
                "discarding a torn tail from the write-ahead log"
            );
            file.set_len(good as u64)?;
            file.sync_all()?;
        }
        sync_dir(dir)?;
        tracing::info!(
            segment = id,
            bytes = good,
            records,
            "write-ahead log opened"
        );
        Ok(Self {
            dir: dir.to_owned(),
            id,
            file,
            len: good as u64,
        })
    }

    fn append(&mut self, frames: &[u8], shared: &Shared) -> io::Result<()> {
        if self.len > 0 && self.len + frames.len() as u64 > SEGMENT_BYTES {
            self.file.sync_data()?;
            let id = self.id + 1;
            let file = OpenOptions::new()
                .create_new(true)
                .append(true)
                .open(segment_path(&self.dir, id))?;
            sync_dir(&self.dir)?;
            (self.id, self.file, self.len) = (id, file, 0);
        }
        let result = self.file.write_all(frames).and_then(|()| {
            if shared.sync {
                self.file.sync_data()
            } else {
                Ok(())
            }
        });
        if let Err(error) = result {
            let _ = self.file.set_len(self.len);
            return Err(error);
        }
        self.len += frames.len() as u64;
        shared
            .total_bytes
            .fetch_add(frames.len() as u64, Ordering::Relaxed);
        Ok(())
    }
}

fn write_loop(mut active: Active, mut jobs: mpsc::UnboundedReceiver<Job>, shared: Arc<Shared>) {
    let mut frames = Vec::new();
    while let Some(first) = jobs.blocking_recv() {
        let mut batch = vec![first];
        let mut bytes = batch[0].0.len();
        while bytes < MAX_GROUP_BYTES
            && let Ok(job) = jobs.try_recv()
        {
            bytes += job.0.len();
            batch.push(job);
        }
        frames.clear();
        for (payload, _) in &batch {
            encode(&mut frames, payload);
        }
        let result = active.append(&frames, &shared).map_err(|e| e.to_string());
        shared.failed.store(result.is_err(), Ordering::Relaxed);
        if let Err(error) = &result {
            tracing::error!(%error, "write-ahead log append failed");
        }
        for (_, done) in batch {
            let _ = done.send(result.clone());
        }
    }
}

pub struct Wal {
    jobs: mpsc::UnboundedSender<Job>,
    shared: Arc<Shared>,
}

impl Wal {
    /// `consumers` are the delivery workers whose cursors gate segment deletion. With none, closed
    /// segments are deleted straight away, so an ingest-only deployment keeps nothing.
    ///
    /// With `sync` off, an acknowledged record survives a process crash but not a power or node loss,
    /// which is the durability a single Kafka broker gives with its default flush policy.
    pub fn open(dir: &Path, max_bytes: u64, consumers: Vec<String>, sync: bool) -> Result<Self> {
        fs::create_dir_all(dir)?;
        let active = Active::recover(dir)?;
        let total: u64 = segments(dir)?
            .into_iter()
            .map(|id| {
                fs::metadata(segment_path(dir, id))
                    .map(|m| m.len())
                    .unwrap_or(0)
            })
            .sum();
        let shared = Arc::new(Shared {
            sync,
            failed: AtomicBool::new(false),
            total_bytes: AtomicU64::new(total),
            max_bytes,
        });
        let (jobs, queue) = mpsc::unbounded_channel();
        let writer_shared = shared.clone();
        std::thread::Builder::new()
            .name("wal-writer".into())
            .spawn(move || write_loop(active, queue, writer_shared))?;
        tokio::spawn(collect_garbage(dir.to_owned(), consumers, shared.clone()));
        Ok(Self { jobs, shared })
    }

    pub async fn ready(&self) -> bool {
        !self.shared.failed.load(Ordering::Relaxed)
            && self.shared.total_bytes.load(Ordering::Relaxed) < self.shared.max_bytes
    }

    /// Returns once the record is on disk.
    pub async fn publish(&self, payload: Vec<u8>) -> Result<()> {
        ensure!(payload.len() <= MAX_FRAME, "record is too large");
        ensure!(
            self.shared.total_bytes.load(Ordering::Relaxed) < self.shared.max_bytes,
            "write-ahead log is full; delivery is behind"
        );
        let (done, result) = oneshot::channel();
        self.jobs
            .send((payload, done))
            .map_err(|_| anyhow!("write-ahead log writer stopped"))?;
        timeout(DEADLINE, result)
            .await
            .map_err(|_| anyhow!("write-ahead log append timed out"))?
            .map_err(|_| anyhow!("write-ahead log writer stopped"))?
            .map_err(|error| anyhow!(error))
    }
}

#[derive(Deserialize)]
struct Saved {
    segment: u64,
}

async fn collect_garbage(dir: PathBuf, consumers: Vec<String>, shared: Arc<Shared>) {
    loop {
        tokio::time::sleep(GC_EVERY).await;
        if let Err(error) = collect_once(&dir, &consumers, &shared) {
            tracing::warn!(
                error = format!("{error:#}"),
                "write-ahead log cleanup failed"
            );
        }
    }
}

fn collect_once(dir: &Path, consumers: &[String], shared: &Shared) -> Result<()> {
    let mut floor = u64::MAX;
    for name in consumers {
        let Ok(raw) = fs::read(dir.join(format!("{name}.cursor"))) else {
            return Ok(());
        };
        floor = floor.min(serde_json::from_slice::<Saved>(&raw)?.segment);
    }
    let ids = segments(dir)?;
    let Some(&newest) = ids.last() else {
        return Ok(());
    };
    for id in ids.into_iter().filter(|id| *id < floor.min(newest)) {
        let path = segment_path(dir, id);
        let size = fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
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
    file: Option<File>,
    buf: Vec<u8>,
    start: usize,
    bad_polls: u32,
}

impl Reader {
    pub fn new(dir: &Path, pos: Position) -> Self {
        Self {
            dir: dir.to_owned(),
            pos,
            file: None,
            buf: Vec::new(),
            start: 0,
            bad_polls: 0,
        }
    }

    pub fn oldest(dir: &Path) -> Result<Position> {
        Ok(Position {
            segment: segments(dir)?.first().copied().unwrap_or(0),
            offset: 0,
        })
    }

    /// Position of the next record to read, i.e. just after the last one returned.
    pub fn position(&self) -> Position {
        self.pos
    }

    fn reset(&mut self) {
        self.buf.clear();
        self.start = 0;
    }

    /// The next record, or `None` when the reader has caught up.
    pub fn next(&mut self) -> Result<Option<Vec<u8>>> {
        loop {
            match frame_at(&self.buf[self.start..]) {
                Frame::Complete(size) => {
                    let payload = self.buf[self.start + HEADER..self.start + size].to_vec();
                    self.start += size;
                    self.pos.offset += size as u64;
                    self.bad_polls = 0;
                    if self.start > READ_CHUNK {
                        self.buf.drain(..self.start);
                        self.start = 0;
                    }
                    return Ok(Some(payload));
                }
                Frame::Bad => {
                    self.reset();
                    self.file = None;
                    self.bad_polls += 1;
                    ensure!(
                        self.bad_polls < CORRUPT_AFTER_POLLS,
                        "write-ahead log is corrupt at segment {} offset {}",
                        self.pos.segment,
                        self.pos.offset
                    );
                    return Ok(None);
                }
                Frame::Incomplete => {}
            }
            let file = match self.file.take() {
                Some(file) => file,
                None => match File::open(segment_path(&self.dir, self.pos.segment)) {
                    Ok(file) => file,
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {
                        let ids = segments(&self.dir)?;
                        ensure!(
                            ids.first().is_none_or(|first| *first <= self.pos.segment),
                            "write-ahead log segment {} was removed before delivery",
                            self.pos.segment
                        );
                        return Ok(None);
                    }
                    Err(error) => return Err(error.into()),
                },
            };
            let have = (self.buf.len() - self.start) as u64;
            let mut chunk = vec![0u8; READ_CHUNK];
            let read = file.read_at(&mut chunk, self.pos.offset + have)?;
            if read > 0 {
                self.buf.extend_from_slice(&chunk[..read]);
                self.file = Some(file);
                continue;
            }
            let len = file.metadata()?.len();
            if self.pos.offset > len {
                tracing::warn!(
                    segment = self.pos.segment,
                    wanted = self.pos.offset,
                    len,
                    "cursor is past the end of the log (unsynced tail lost); resuming at the end"
                );
                self.pos.offset = len;
                self.reset();
                self.file = Some(file);
                continue;
            }
            if have > 0 && len < self.pos.offset + have {
                self.reset();
                self.file = Some(file);
                continue;
            }
            let next = segment_path(&self.dir, self.pos.segment + 1);
            if have == 0 && next.exists() {
                self.pos = Position {
                    segment: self.pos.segment + 1,
                    offset: 0,
                };
                self.reset();
                continue;
            }
            self.file = Some(file);
            return Ok(None);
        }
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

    #[tokio::test]
    async fn appended_records_are_read_in_order_and_survive_concurrent_writers() {
        let dir = scratch("order");
        let wal = Arc::new(Wal::open(&dir, u64::MAX, vec!["w".into()], true).unwrap());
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
            let mine: Vec<u8> = got
                .iter()
                .filter(|r| r[0] == writer)
                .map(|r| r[1])
                .collect();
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
            let wal = Wal::open(&dir, u64::MAX, vec![], true).unwrap();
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
        let wal = Wal::open(&dir, u64::MAX, vec![], true).unwrap();
        wal.publish(b"three".to_vec()).await.unwrap();
        assert_eq!(reader.next().unwrap().unwrap(), b"three");
    }

    #[tokio::test]
    async fn segments_roll_and_are_deleted_only_after_every_consumer_passed_them() {
        let dir = scratch("gc");
        let big = vec![7u8; 3 * 1024 * 1024];
        let wal = Wal::open(&dir, u64::MAX, vec!["a".into(), "b".into()], true).unwrap();
        for _ in 0..30 {
            wal.publish(big.clone()).await.unwrap();
        }
        let ids = segments(&dir).unwrap();
        assert!(ids.len() >= 2, "rolled over: {ids:?}");
        let shared = &wal.shared;
        collect_once(&dir, &["a".into(), "b".into()], shared).unwrap();
        assert_eq!(
            segments(&dir).unwrap(),
            ids,
            "no cursors yet: keep everything"
        );
        fs::write(dir.join("a.cursor"), format!(r#"{{"segment":{}}}"#, ids[1])).unwrap();
        collect_once(&dir, &["a".into(), "b".into()], shared).unwrap();
        assert_eq!(
            segments(&dir).unwrap(),
            ids,
            "b has not reported: keep everything"
        );
        fs::write(dir.join("b.cursor"), format!(r#"{{"segment":{}}}"#, ids[1])).unwrap();
        collect_once(&dir, &["a".into(), "b".into()], shared).unwrap();
        assert_eq!(
            segments(&dir).unwrap(),
            ids[1..],
            "older segments go once both passed"
        );
        let mut reader = Reader::new(&dir, Reader::oldest(&dir).unwrap());
        assert!(!drain(&mut reader).is_empty());
    }

    #[tokio::test]
    async fn a_full_log_rejects_new_records_and_reports_not_ready() {
        let dir = scratch("full");
        let wal = Wal::open(&dir, 100, vec![], true).unwrap();
        assert!(wal.ready().await);
        wal.publish(vec![1; 200]).await.unwrap();
        assert!(!wal.ready().await);
        assert!(wal.publish(vec![2]).await.is_err());
    }

    #[tokio::test]
    async fn a_cursor_past_a_lost_tail_resumes_at_the_end() {
        let dir = scratch("clamp");
        let wal = Wal::open(&dir, u64::MAX, vec![], true).unwrap();
        wal.publish(b"one".to_vec()).await.unwrap();
        let mut reader = Reader::new(
            &dir,
            Position {
                segment: 0,
                offset: 9999,
            },
        );
        assert!(reader.next().unwrap().is_none());
        wal.publish(b"two".to_vec()).await.unwrap();
        assert_eq!(reader.next().unwrap().unwrap(), b"two");
    }
}
