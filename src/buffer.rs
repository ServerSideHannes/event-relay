use std::{collections::BTreeSet, env, sync::Arc, time::Duration};

use reqwest::Url;

use anyhow::{Result, anyhow};
use serde::Deserialize;
use serde_json::json;
use tokio::{
    sync::{mpsc, oneshot, watch},
    time::timeout,
};
use uuid::Uuid;

use crate::delivery::{
    DeliveryResult, Failure,
    clickhouse::{ClickHouse, body, command},
    endpoint,
};

const DEADLINE: Duration = Duration::from_secs(5);
const INSERT_LIMIT_SECS: &str = "4";
pub const NIL: &str = "00000000-0000-0000-0000-000000000000";

/// How many rows to ask for next: as many as fit in about PAGE_BYTES at the largest payload in the last page.
pub fn page_limit(last: &[Key]) -> u32 {
    let Some(largest) = last.iter().map(|row| row.payload.len()).max() else {
        return FIRST_PAGE;
    };
    u32::try_from(PAGE_BYTES / largest.max(1)).map_or(MAX_PAGE, |rows| rows.clamp(1, MAX_PAGE))
}

impl Key {
    pub fn start() -> Self {
        Self {
            block: 0,
            id: NIL.into(),
            source: String::new(),
            payload: String::new(),
        }
    }
}

const MAX_BATCH_BYTES: usize = 16 * 1024 * 1024;
// Committed batches of at most this many rows ride along with the notification so a caught-up worker can deliver
// without a read. Larger batches are left to reads, which advance the cursor per record.
const PUSH_ROWS: usize = 2;
const PAGE_BYTES: usize = 16 * 1024 * 1024;
const FIRST_PAGE: u32 = 100;
const MAX_PAGE: u32 = 500;

type Pending = (Vec<u8>, oneshot::Sender<Result<(), String>>);

pub struct Buffer {
    db: Arc<ClickHouse>,
    writer: mpsc::UnboundedSender<Pending>,
    committed: watch::Receiver<Arc<Vec<u8>>>,
}

#[derive(Deserialize)]
pub struct Key {
    #[serde(rename = "row_block")]
    pub block: u64,
    #[serde(rename = "row_id")]
    pub id: String,
    pub source: String,
    #[serde(rename = "row_payload", default)]
    pub payload: String,
}

impl Buffer {
    pub fn from_env() -> Result<Self> {
        let buffer = Self::new(ClickHouse::new(
            &env::var("ANALYTICS_BUFFER_URL")?,
            env::var("ANALYTICS_BUFFER_DATABASE")?,
            env::var("ANALYTICS_BUFFER_TABLE")?,
            env::var("ANALYTICS_BUFFER_USER")
                .ok()
                .map(|user| Ok::<_, env::VarError>((user, env::var("ANALYTICS_BUFFER_PASSWORD")?)))
                .transpose()?,
        )?)?;
        let urls = env::var("ANALYTICS_NOTIFY_URLS").unwrap_or_default();
        buffer.notify(urls.split_whitespace())
    }

    /// After every committed insert, tell each delivery worker to poll now, with small batches attached. Best effort: workers still poll on a timer.
    pub fn notify<'a>(self, workers: impl IntoIterator<Item = &'a str>) -> Result<Self> {
        for worker in workers {
            let url = endpoint(worker)?.join("/notify")?;
            tokio::spawn(wake_worker(url, self.committed.clone()));
        }
        Ok(self)
    }

    pub fn new(db: ClickHouse) -> Result<Self> {
        tracing::info!(identity = %db.identity(), "ClickHouse buffer configured");
        let db = Arc::new(db);
        let (writer, queue) = mpsc::unbounded_channel();
        let (commits, committed) = watch::channel(Arc::new(Vec::new()));
        tokio::spawn(write_batches(db.clone(), queue, commits));
        Ok(Self {
            db,
            writer,
            committed,
        })
    }

    pub fn identity(&self) -> String {
        self.db.identity()
    }

    fn insert(&self) -> String {
        insert_sql(&self.db)
    }

    pub async fn ready(&self) -> bool {
        let check = command(
            self.db
                .request()
                .query(&[("query", self.insert())])
                .body("\n"),
        );
        match timeout(DEADLINE, check).await {
            Ok(Ok(())) => true,
            Ok(Err(error)) => {
                tracing::warn!(error = ?error, "ClickHouse buffer readiness check failed");
                false
            }
            Err(_) => {
                tracing::warn!("ClickHouse buffer readiness check timed out");
                false
            }
        }
    }

    pub async fn publish(&self, source: &str, payload: &str) -> Result<Uuid> {
        let id = Uuid::new_v4();
        let mut row = serde_json::to_vec(
            &json!({"id": id.to_string(), "source": source, "payload": payload}),
        )?;
        row.push(b'\n');
        let (done, result) = oneshot::channel();
        self.writer
            .send((row, done))
            .map_err(|_| anyhow!("ClickHouse buffer writer stopped"))?;
        timeout(DEADLINE, result)
            .await
            .map_err(|_| anyhow!("ClickHouse buffer insert timed out"))?
            .map_err(|_| anyhow!("ClickHouse buffer writer stopped"))?
            .map_err(|error| anyhow!(error))?;
        Ok(id)
    }

    pub async fn verify(&self) -> Result<()> {
        let sql = "SELECT engine_full FROM system.tables WHERE database = {db:String} AND name = {tbl:String} FORMAT TSV";
        let response = body(
            self.db
                .request()
                .query(&[
                    ("param_db", self.db.database.as_str()),
                    ("param_tbl", self.db.table.as_str()),
                ])
                .body(sql),
        )
        .await
        .map_err(failed)?;
        let engine = String::from_utf8_lossy(&response);
        anyhow::ensure!(
            engine.starts_with("MergeTree ")
                && engine.contains("enable_block_number_column = 1")
                && engine.contains("add_minmax_index_for_block_number_column = 1"),
            "buffer table must use the plain MergeTree engine with SETTINGS enable_block_number_column = 1, add_minmax_index_for_block_number_column = 1"
        );
        Ok(())
    }

    /// Up to `limit` rows committed after `after`, in commit order. Rows from other sources carry no payload.
    pub async fn read(
        &self,
        after: &Key,
        sources: &BTreeSet<String>,
        limit: u32,
    ) -> DeliveryResult<Vec<Key>> {
        let sql = format!(
            "SELECT _block_number AS row_block, toString(id) AS row_id, source, \
             if(source IN {{sources:Array(String)}}, payload, '') AS row_payload \
             FROM `{}`.`{}` \
             WHERE _block_number >= {{block:UInt64}} AND (_block_number, id) > ({{block:UInt64}}, {{id:UUID}}) \
             ORDER BY _block_number, id LIMIT {{limit:UInt32}} FORMAT JSONEachRow",
            self.db.database, self.db.table
        );
        let response = body(
            self.db
                .request()
                .query(&[
                    ("param_block", after.block.to_string().as_str()),
                    ("param_id", after.id.as_str()),
                    ("param_sources", array(sources).as_str()),
                    ("param_limit", limit.to_string().as_str()),
                    ("output_format_json_quote_64bit_integers", "0"),
                ])
                .body(sql),
        )
        .await?;
        parse(&response)
    }
}

async fn wake_worker(url: Url, mut committed: watch::Receiver<Arc<Vec<u8>>>) {
    let Ok(client) = reqwest::Client::builder()
        .timeout(Duration::from_millis(500))
        .build()
    else {
        return;
    };
    let mut reachable = true;
    while committed.changed().await.is_ok() {
        let rows = committed.borrow_and_update().as_ref().clone();
        let ok = client
            .post(url.clone())
            .body(rows)
            .send()
            .await
            .is_ok_and(|response| response.status().is_success());
        if ok != reachable {
            reachable = ok;
            if ok {
                tracing::info!(%url, "delivery worker notifications recovered");
            } else {
                tracing::warn!(%url, "delivery worker unreachable, it will fall back to polling");
            }
        }
    }
}

fn parse<T: serde::de::DeserializeOwned>(response: &[u8]) -> DeliveryResult<Vec<T>> {
    serde_json::Deserializer::from_slice(response)
        .into_iter::<T>()
        .collect::<Result<_, _>>()
        .map_err(|error| anyhow!("invalid ClickHouse buffer row: {error}").into())
}

fn failed(failure: Failure) -> anyhow::Error {
    match failure {
        Failure::Retry(reason, _) => anyhow!(reason),
        Failure::Stop(error) => error,
    }
}

fn insert_sql(db: &ClickHouse) -> String {
    format!(
        "INSERT INTO `{}`.`{}` FORMAT JSONEachRow",
        db.database, db.table
    )
}

// Group commit: rows queued while an insert is in flight go out together in the next one, so a lone
// request pays no linger delay and a busy collector issues few, large inserts. One insert at a time
// measured best: overlapping inserts create more parts and lowered throughput.
async fn write_batches(
    db: Arc<ClickHouse>,
    mut queue: mpsc::UnboundedReceiver<Pending>,
    commits: watch::Sender<Arc<Vec<u8>>>,
) {
    let sql = insert_sql(&db);
    while let Some(first) = queue.recv().await {
        let mut body = first.0;
        let mut waiting = vec![first.1];
        while body.len() < MAX_BATCH_BYTES
            && let Ok((row, done)) = queue.try_recv()
        {
            body.extend_from_slice(&row);
            waiting.push(done);
        }
        let pushed = Arc::new(if waiting.len() <= PUSH_ROWS {
            body.clone()
        } else {
            Vec::new()
        });
        let write = command(
            db.request()
                .query(&[
                    ("query", sql.as_str()),
                    ("date_time_input_format", "best_effort"),
                    ("async_insert", "0"),
                    ("max_execution_time", INSERT_LIMIT_SECS),
                ])
                .body(body),
        );
        let result = match timeout(DEADLINE, write).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(Failure::Retry(reason, _))) => Err(reason.to_owned()),
            Ok(Err(Failure::Stop(error))) => Err(format!("{error:#}")),
            Err(_) => Err("ClickHouse buffer insert timed out".to_owned()),
        };
        if result.is_ok() {
            commits.send_replace(pushed);
        }
        for done in waiting {
            let _ = done.send(result.clone());
        }
    }
}

fn array(values: &BTreeSet<String>) -> String {
    let items: Vec<_> = values
        .iter()
        .map(|value| format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'")))
        .collect();
    format!("[{}]", items.join(","))
}

#[test]
fn quotes_source_arrays_for_clickhouse_parameters() {
    let values = ["app".to_owned(), r"it's\x".to_owned()].into();
    assert_eq!(array(&values), r"['app','it\'s\\x']");
}

#[test]
fn pages_shrink_for_large_payloads_and_grow_for_small_ones() {
    let row = |bytes: usize| Key {
        block: 1,
        id: NIL.into(),
        source: "app".into(),
        payload: "x".repeat(bytes),
    };
    assert_eq!(page_limit(&[]), FIRST_PAGE);
    assert_eq!(page_limit(&[row(300), row(900)]), MAX_PAGE);
    assert_eq!(page_limit(&[row(1024 * 1024), row(10)]), 16);
    assert_eq!(page_limit(&[row(2 * 1024 * 1024)]), 8);
    assert_eq!(page_limit(&[row(0)]), MAX_PAGE);
}
