use std::{
    fs::OpenOptions,
    io::{Read, Seek, SeekFrom, Write},
    path::Path,
};

use anyhow::{Context, Result, ensure};
use chrono::Utc;
use serde_json::json;

use super::Rejection;
use crate::{Event, text, wal::sync_dir};

/// Per sink. `wal.size` must leave room for this on top of `wal.maxBytes`.
const MAX_BYTES: u64 = 512 * 1024 * 1024;

/// Returns once the rejected events are on disk, so the cursor may move past them.
pub(super) fn store(
    dir: &Path,
    name: &str,
    at: &str,
    events: &[Event],
    rejected: &[Rejection],
) -> Result<()> {
    store_within(MAX_BYTES, dir, name, at, events, rejected)
}

fn store_within(
    max_bytes: u64,
    dir: &Path,
    name: &str,
    at: &str,
    events: &[Event],
    rejected: &[Rejection],
) -> Result<()> {
    let path = dir.join(format!("{name}.quarantine.jsonl"));
    let mut file = OpenOptions::new()
        .create(true)
        .read(true)
        .append(true)
        .open(&path)
        .with_context(|| format!("open {}", path.display()))?;
    let len = file.metadata()?.len();
    let mut lines = Vec::new();
    if len > 0 {
        let mut last = [0];
        file.seek(SeekFrom::End(-1))?;
        file.read_exact(&mut last)?;
        if last != *b"\n" {
            lines.push(b'\n');
        }
    }
    let quarantined_at = Utc::now().to_rfc3339();
    for Rejection { index, reason } in rejected {
        let event = &events[*index];
        let line =
            json!({"quarantinedAt": quarantined_at, "at": at, "reason": reason, "event": event});
        serde_json::to_writer(&mut lines, &line)?;
        lines.push(b'\n');
    }
    ensure!(
        len + lines.len() as u64 <= max_bytes,
        "{} is full; move it away to resume delivery",
        path.display()
    );
    if let Err(error) = file.write_all(&lines).and_then(|()| file.sync_all()) {
        let _ = file.set_len(len);
        return Err(error).with_context(|| format!("write {}", path.display()));
    }
    sync_dir(dir)?;
    for Rejection { index, reason } in rejected {
        tracing::error!(
            worker = name,
            at,
            message_id = text(&events[*index], "messageId"),
            reason,
            "event quarantined"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs;

    use serde_json::Value;

    use super::*;
    use crate::wal::scratch;

    fn event(id: &str) -> Event {
        json!({"messageId": id}).as_object().unwrap().clone()
    }

    fn rejection(index: usize) -> Rejection {
        Rejection { index, reason: "bad".into() }
    }

    #[test]
    fn a_torn_line_does_not_damage_the_next_one() {
        let dir = scratch("quarantine-torn");
        let path = dir.join("w.quarantine.jsonl");
        fs::write(&path, "{\"event\":{\"mess").unwrap();
        store(&dir, "w", "0:0", &[event("a"), event("b")], &[rejection(1)]).unwrap();
        let text = fs::read_to_string(path).unwrap();
        let line: Value = serde_json::from_str(text.lines().last().unwrap()).unwrap();
        assert_eq!(line["event"]["messageId"], "b");
        assert_eq!(line["reason"], "bad");
    }

    #[test]
    fn a_full_quarantine_refuses_events_and_keeps_what_it_holds() {
        let dir = scratch("quarantine-full");
        let save = |id| store_within(150, &dir, "w", "0:0", &[event(id)], &[rejection(0)]);
        save("a").unwrap();
        let before = fs::read(dir.join("w.quarantine.jsonl")).unwrap();
        assert!(save("b").unwrap_err().to_string().contains("is full"));
        assert_eq!(fs::read(dir.join("w.quarantine.jsonl")).unwrap(), before);
    }
}
