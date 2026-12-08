//! Internal pull API for delivery workers. The log and the cursors stay on this pod's volume: a
//! worker fetches records after its committed position and acknowledges once a sink accepted them,
//! so workers keep no state and the log is deleted only after every worker has acknowledged.

use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::post,
};
use serde::Deserialize;
use subtle::ConstantTimeEq;
use tokio::time::sleep;

use crate::{
    delivery::Cursor,
    wal::{Position, Reader},
};

const MAX_RECORDS: usize = 256;
const MAX_BATCH_BYTES: usize = 1024 * 1024;
const MAX_WAIT: Duration = Duration::from_secs(5);
const POLL: Duration = Duration::from_millis(10);

pub struct Stream {
    dir: PathBuf,
    token: String,
    consumers: Vec<String>,
    cursors: Mutex<HashMap<String, Cursor>>,
}

#[derive(Deserialize)]
struct Pull {
    max: Option<usize>,
    wait_ms: Option<u64>,
}

pub fn router(dir: PathBuf, token: String, consumers: Vec<String>) -> Router {
    Router::new()
        .route("/pull/{consumer}", post(pull))
        .route("/ack/{consumer}", post(ack))
        .with_state(Arc::new(Stream {
            dir,
            token,
            consumers,
            cursors: Mutex::default(),
        }))
}

impl Stream {
    fn authorize(&self, headers: &HeaderMap, consumer: &str) -> Result<(), StatusCode> {
        let given = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .unwrap_or_default();
        if !bool::from(given.as_bytes().ct_eq(self.token.as_bytes())) {
            return Err(StatusCode::UNAUTHORIZED);
        }
        if !self.consumers.iter().any(|name| name == consumer) {
            return Err(StatusCode::NOT_FOUND);
        }
        Ok(())
    }

    /// Runs `f` on the consumer's cursor, opening it (and taking its lock) on first use.
    fn with_cursor<T>(
        &self,
        consumer: &str,
        f: impl FnOnce(&mut Cursor) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        let mut cursors = self.cursors.lock().unwrap();
        if !cursors.contains_key(consumer) {
            let cursor = Cursor::open(&self.dir, consumer, Reader::oldest(&self.dir)?)?;
            cursors.insert(consumer.to_owned(), cursor);
        }
        f(cursors.get_mut(consumer).expect("inserted above"))
    }
}

fn failed(error: anyhow::Error) -> Response {
    tracing::error!(error = format!("{error:#}"), "stream request failed");
    StatusCode::INTERNAL_SERVER_ERROR.into_response()
}

/// Newline-delimited records after the committed position. Payloads are compact JSON, so they never
/// contain a raw newline. `x-relay-next` is the position to acknowledge once they are delivered.
async fn pull(
    State(stream): State<Arc<Stream>>,
    Path(consumer): Path<String>,
    Query(query): Query<Pull>,
    headers: HeaderMap,
) -> Response {
    if let Err(status) = stream.authorize(&headers, &consumer) {
        return status.into_response();
    }
    let start = match stream.with_cursor(&consumer, |cursor| Ok(cursor.pos)) {
        Ok(pos) => pos,
        Err(error) => return failed(error),
    };
    let max = query.max.unwrap_or(32).clamp(1, MAX_RECORDS);
    let deadline = Instant::now() + Duration::from_millis(query.wait_ms.unwrap_or(0)).min(MAX_WAIT);
    let mut reader = Reader::new(&stream.dir, start);
    let (mut body, mut count) = (Vec::new(), 0);
    loop {
        match reader.next() {
            Ok(Some(payload)) => {
                body.extend_from_slice(&payload);
                body.push(b'\n');
                count += 1;
                if count >= max || body.len() >= MAX_BATCH_BYTES {
                    break;
                }
            }
            Ok(None) if count > 0 || Instant::now() >= deadline => break,
            Ok(None) => sleep(POLL).await,
            Err(error) => return failed(error),
        }
    }
    let next = reader.position();
    (
        [("x-relay-next", format!("{}:{}", next.segment, next.offset))],
        body,
    )
        .into_response()
}

/// Positions only move forward, so a stale or duplicate acknowledgement is harmless.
async fn ack(
    State(stream): State<Arc<Stream>>,
    Path(consumer): Path<String>,
    headers: HeaderMap,
    Json(pos): Json<Position>,
) -> Response {
    if let Err(status) = stream.authorize(&headers, &consumer) {
        return status.into_response();
    }
    let result = stream.with_cursor(&consumer, |cursor| {
        if pos > cursor.pos {
            cursor.advance(pos)?;
        }
        cursor.sync()
    });
    match result {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => failed(error),
    }
}
