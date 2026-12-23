use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Range,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use axum::body::Bytes;
use reqwest::{Client, RequestBuilder, Url};
use serde_json::Value;

use super::{
    DeliveryCounts, DeliveryResult, Event, Failure, accepted, clickhouse_exception_code, endpoint,
    http, text,
};
use crate::take_object;

pub struct ClickHouse {
    url: Url,
    database: String,
    table: String,
    client: Client,
    auth: Option<(String, String)>,
    string_column_prefixes: Vec<String>,
    columns: BTreeMap<String, String>,
    checked_at: Option<Instant>,
}

const MAX_MANAGED_COLUMNS: usize = 64;
const SCHEMA_REFRESH: Duration = Duration::from_secs(30);
/// Exceptions about the inserted values, as opposed to the query, the table or the server.
pub(super) const DATA_ERRORS: [u32; 21] = [
    6,   // CANNOT_PARSE_TEXT
    25,  // CANNOT_PARSE_ESCAPE_SEQUENCE
    26,  // CANNOT_PARSE_QUOTED_STRING
    27,  // CANNOT_PARSE_INPUT_ASSERTION_FAILED
    38,  // CANNOT_PARSE_DATE
    41,  // CANNOT_PARSE_DATETIME
    53,  // TYPE_MISMATCH
    69,  // ARGUMENT_OUT_OF_BOUND
    70,  // CANNOT_CONVERT_TYPE
    72,  // CANNOT_PARSE_NUMBER
    117, // INCORRECT_DATA
    130, // CANNOT_READ_ARRAY_FROM_TEXT
    131, // TOO_LARGE_STRING_SIZE
    321, // VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE
    349, // CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN
    376, // CANNOT_PARSE_UUID
    467, // CANNOT_PARSE_BOOL
    469, // VIOLATED_CONSTRAINT
    565, // TOO_MANY_PARTITIONS, which a smaller batch avoids
    675, // CANNOT_PARSE_IPV4
    676, // CANNOT_PARSE_IPV6
];
const UNMAPPED: &str = "_unmapped_data";
const UNMAPPED_COUNT: &str = "unmapped_column_count";

struct Batch {
    counts: DeliveryCounts,
    body: Bytes,
    /// The event each line came from and where the line ends in `body`.
    rows: Vec<(usize, usize)>,
}

impl Batch {
    fn body(&self, part: &Range<usize>) -> Bytes {
        let end = |row: usize| row.checked_sub(1).map_or(0, |row| self.rows[row].1);
        self.body.slice(end(part.start)..end(part.end))
    }
}

impl ClickHouse {
    pub fn new(
        url: &str,
        database: String,
        table: String,
        auth: Option<(String, String)>,
    ) -> Result<Self> {
        for name in [&database, &table] {
            ensure!(
                !name.is_empty() && name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_'),
                "invalid ClickHouse database or table name"
            );
        }
        Ok(Self {
            url: endpoint(url)?,
            database,
            table,
            client: http()?,
            auth,
            string_column_prefixes: Vec::new(),
            columns: BTreeMap::new(),
            checked_at: None,
        })
    }

    pub fn with_string_column_prefixes(mut self, prefixes: &str) -> Result<Self> {
        for prefix in prefixes.split_whitespace() {
            ensure!(
                prefix.len() >= 2 && prefix.ends_with('_') && column_identifier(prefix),
                "invalid ClickHouse string column prefix"
            );
            self.string_column_prefixes.push(prefix.into());
        }
        Ok(self)
    }

    /// If ClickHouse refuses the values in a batch, halves it to find the bad rows. Rows that were
    /// inserted along the way are sent again if a later part fails, as after any lost response.
    #[allow(clippy::single_range_in_vec_init)]
    pub async fn deliver(&mut self, events: &[Event]) -> DeliveryResult<DeliveryCounts> {
        let mut batch = self.encode(events).await?;
        let mut refreshed = false;
        let mut pending = vec![0..batch.rows.len()];
        while let Some(part) = pending.pop() {
            if part.is_empty() {
                continue;
            }
            match self.insert(batch.body(&part)).await {
                Ok(()) => batch.counts.written += part.len(),
                Err(Failure::Reject(_)) if !refreshed => {
                    // A column that changed since the last schema read looks like bad values.
                    refreshed = true;
                    self.checked_at = None;
                    batch = self.encode(events).await?;
                    pending = vec![0..batch.rows.len()];
                }
                Err(Failure::Reject(_)) if part.len() > 1 => {
                    let middle = part.start + part.len() / 2;
                    pending.extend([middle..part.end, part.start..middle]);
                }
                Err(Failure::Reject(error)) => {
                    batch.counts.reject(batch.rows[part.start].0, &error);
                }
                Err(error) => return Err(error),
            }
        }
        Ok(batch.counts)
    }

    async fn encode(&mut self, events: &[Event]) -> DeliveryResult<Batch> {
        let mut counts = DeliveryCounts::default();
        let mut prepared = Vec::with_capacity(events.len());
        for (index, event) in events.iter().enumerate() {
            prepared.extend(counts.usable(index, row(event)).map(|row| (index, row)));
        }
        self.prepare_columns(&prepared).await?;
        let mut body = Vec::new();
        let mut rows = Vec::with_capacity(prepared.len());
        for (index, mut row) in prepared {
            match preserve_unmapped(&mut row, &self.columns) {
                Ok(moved) => counts.unmapped_fields += moved,
                Err(Failure::Reject(error)) => {
                    counts.reject(index, &error);
                    continue;
                }
                Err(error) => return Err(error),
            }
            serde_json::to_writer(&mut body, &row).context("could not encode warehouse row")?;
            body.push(b'\n');
            rows.push((index, body.len()));
        }
        Ok(Batch { counts, body: body.into(), rows })
    }

    async fn insert(&self, body: Bytes) -> DeliveryResult<()> {
        let sql = format!("INSERT INTO `{}`.`{}` FORMAT JSONEachRow", self.database, self.table);
        command(
            self.request()
                .query(&[
                    ("query", sql.as_str()),
                    ("date_time_input_format", "best_effort"),
                    ("input_format_skip_unknown_fields", "0"),
                    ("async_insert", "0"),
                ])
                .body(body),
        )
        .await
    }

    fn request(&self) -> RequestBuilder {
        let request = self.client.post(self.url.clone()).query(&[("wait_end_of_query", "1")]);
        if let Some((user, password)) = &self.auth {
            request.basic_auth(user, Some(password))
        } else {
            request
        }
    }

    fn manages(&self, name: &str) -> bool {
        self.string_column_prefixes.iter().any(|prefix| name.starts_with(prefix))
    }

    async fn prepare_columns(&mut self, rows: &[(usize, Event)]) -> DeliveryResult<()> {
        if self.checked_at.is_none_or(|t| t.elapsed() >= SCHEMA_REFRESH) {
            self.columns = self.load_columns().await?;
            if !self.columns.get(UNMAPPED).is_some_and(|kind| kind == "String") {
                return Err(
                    anyhow::anyhow!("ClickHouse fallback requires _unmapped_data String").into()
                );
            }
            self.checked_at = Some(Instant::now());
        }
        if rows.is_empty() {
            return Ok(());
        }
        let room = MAX_MANAGED_COLUMNS
            .saturating_sub(self.columns.keys().filter(|n| self.manages(n)).count());
        let mut names = BTreeSet::new();
        for (name, value) in rows.iter().flat_map(|(_, row)| row) {
            if value.is_string()
                && self.manages(name)
                && name != UNMAPPED_COUNT
                && column_identifier(name)
                && !self.columns.contains_key(name)
            {
                names.insert(name.as_str());
            }
        }
        let additions: Vec<_> = names.into_iter().take(room).collect();
        if !additions.is_empty() {
            let changes = additions
                .iter()
                .map(|name| format!("ADD COLUMN IF NOT EXISTS `{name}` String"))
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!("ALTER TABLE `{}`.`{}` {changes}", self.database, self.table);
            command(self.request().query(&[("alter_sync", "2")]).body(sql)).await?;
            tracing::info!(table = %self.table, columns = ?additions, "added ClickHouse String columns");
            self.columns.extend(additions.into_iter().map(|name| (name.into(), "String".into())));
        }
        Ok(())
    }

    async fn load_columns(&self) -> DeliveryResult<BTreeMap<String, String>> {
        let sql = "SELECT name, type FROM system.columns WHERE database = {db:String} AND table = {tbl:String} FORMAT JSONCompactEachRow";
        let response = body(
            self.request()
                .query(&[("param_db", self.database.as_str()), ("param_tbl", self.table.as_str())])
                .body(sql),
        )
        .await?;
        Ok(serde_json::Deserializer::from_slice(&response)
            .into_iter::<(String, String)>()
            .collect::<Result<_, _>>()
            .context("invalid ClickHouse column metadata")?)
    }
}

fn preserve_unmapped(row: &mut Event, columns: &BTreeMap<String, String>) -> DeliveryResult<usize> {
    let mut unmapped = Event::new();
    row.retain(|name, value| {
        let keep = !matches!(name.as_str(), UNMAPPED | UNMAPPED_COUNT)
            && columns.get(name).is_some_and(|kind| coerce(kind, value));
        if !keep {
            unmapped.insert(name.clone(), value.take());
        }
        keep
    });
    let count = unmapped.len();
    if count > 0 {
        for name in ["message_id", "timestamp", "received_at", "sent_at", "type"] {
            let Some(value) = unmapped.get(name) else { continue };
            let error =
                anyhow::anyhow!("required ClickHouse column {name} is missing or incompatible");
            return Err(match columns.contains_key(name) && !value.is_string() {
                true => Failure::Reject(error),
                false => Failure::Stop(error),
            });
        }
        row.insert(UNMAPPED.into(), Value::String(Value::Object(unmapped).to_string()));
        if columns.get(UNMAPPED_COUNT).is_some_and(|kind| kind == "Int64") {
            row.insert(UNMAPPED_COUNT.into(), Value::from(count));
        }
    }
    Ok(count)
}

fn coerce(kind: &str, value: &mut Value) -> bool {
    let kind =
        kind.strip_prefix("Nullable(").and_then(|kind| kind.strip_suffix(')')).unwrap_or(kind);
    let bits = match kind {
        "String" => return value.is_string(),
        "Float32" | "Float64" => {
            return value.is_number()
                || value.as_str().is_some_and(|s| s.parse::<f64>().is_ok_and(f64::is_finite));
        }
        "Bool" => return value.is_boolean() || value.as_u64().is_some_and(|n| n <= 1),
        "Int8" | "UInt8" => 8,
        "Int16" | "UInt16" => 16,
        "Int32" | "UInt32" => 32,
        "Int64" | "UInt64" => 64,
        _ => return true,
    };
    let signed = kind.starts_with('I');
    let n = value
        .as_i64()
        .map(i128::from)
        .or_else(|| value.as_u64().map(i128::from))
        .or_else(|| value.as_str()?.parse().ok())
        .or_else(|| value.as_bool().map(i128::from))
        .or_else(|| {
            value
                .as_f64()
                .filter(|n| n.fract() == 0.0 && n.abs() <= 9_007_199_254_740_992.0)
                .map(|n| n as i128)
        });
    let Some(n) = n else {
        return false;
    };
    let limit = 1_i128 << (bits - usize::from(signed));
    let min = if signed { -limit } else { 0 };
    if !(min..limit).contains(&n) {
        return false;
    }
    *value = if signed { Value::from(n as i64) } else { Value::from(n as u64) };
    true
}

fn column_identifier(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name.bytes().all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
}

async fn body(request: RequestBuilder) -> DeliveryResult<Bytes> {
    let response = accepted(request).await?;
    if response.headers().contains_key("x-clickhouse-exception-code") {
        tracing::warn!(
            code = ?clickhouse_exception_code(&response),
            "ClickHouse returned an exception"
        );
        return Err(Failure::Retry("ClickHouse returned an exception", None));
    }
    response.bytes().await.map_err(|_| Failure::Retry("ClickHouse response lost", None))
}

async fn command(request: RequestBuilder) -> DeliveryResult<()> {
    if !body(request).await?.iter().all(u8::is_ascii_whitespace) {
        return Err(Failure::Retry("unexpected ClickHouse write response", None));
    }
    Ok(())
}

fn row(event: &Event) -> Result<Event> {
    let kind = text(event, "type").context("missing warehouse event type")?;
    ensure!(
        text(event, "messageId").is_some() && text(event, "timestamp").is_some(),
        "missing warehouse identity"
    );
    let mut event = event.clone();
    let mut context = take_object(&mut event, "context");
    let mut properties = take_object(&mut event, "properties");
    let traits = event.remove("traits");
    if kind == "group" {
        if let Some(traits) = traits {
            context.insert("group".into(), traits);
        }
        if let Some(Value::String(id)) = event.remove("groupId")
            && !id.is_empty()
        {
            context.insert("groupId".into(), id.into());
        }
    } else {
        let other = if kind == "track" { properties.remove("traits") } else { traits };
        let mut traits = take_object(&mut context, "traits");
        if let Some(Value::Object(other)) = other {
            traits.extend(other);
        }
        if let Some(group) = traits.remove("groupId") {
            context.entry("groupId").or_insert(group);
        }
        context.insert("traits".into(), Value::Object(traits));
    }
    properties.extend(event);
    properties.insert("context".into(), Value::Object(context));
    let mut output = Event::with_capacity(properties.len());
    flatten("", properties, &mut output)?;
    Ok(output)
}

fn flatten(prefix: &str, event: Event, output: &mut Event) -> Result<()> {
    for (key, value) in event {
        if key.starts_with("__") || value.is_null() {
            continue;
        }
        let name = snake(&key);
        let key = if prefix.is_empty() { name } else { format!("{prefix}_{name}") };
        if let Value::Object(nested) = value {
            flatten(&key, nested, output)?;
        } else {
            let value = if value.is_array() {
                Value::String(serde_json::to_string(&value)?)
            } else {
                value
            };
            ensure!(
                output.insert(key, value).is_none(),
                "warehouse field collision after flattening"
            );
        }
    }
    Ok(())
}

fn snake(key: &str) -> String {
    let mut result = String::with_capacity(key.len());
    let mut letter = false;
    for ch in key.chars() {
        if ch.is_ascii_uppercase() && letter {
            result.push('_');
        }
        result.push(if ch == ' ' { '_' } else { ch.to_ascii_lowercase() });
        letter = ch.is_ascii_alphabetic();
    }
    result
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn event(value: Value) -> Event {
        value.as_object().unwrap().clone()
    }

    #[tokio::test]
    async fn valid_events_in_the_same_batch_are_still_inserted() {
        use std::sync::{Arc, Mutex};

        use axum::{Router, extract::RawQuery, routing::post};

        let inserted = Arc::new(Mutex::new(Vec::<u8>::new()));
        let sink = inserted.clone();
        let app = Router::new().route(
            "/",
            post(move |RawQuery(query): RawQuery, body: Bytes| async move {
                if query.unwrap_or_default().contains("INSERT") {
                    sink.lock().unwrap().extend_from_slice(&body);
                    String::new()
                } else {
                    ["message_id", "timestamp", "type", "event", "_unmapped_data"]
                        .map(|name| format!("[\"{name}\",\"String\"]\n"))
                        .concat()
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let at = "2026-12-20T23:32:06Z";
        let track = |id: &str| {
            event(json!({"type": "track", "event": "ok", "messageId": id, "timestamp": at}))
        };
        let colliding = event(json!({
            "eventType": "page", "event": {"type": "page"}, "type": "identify",
            "messageId": "bad", "timestamp": at
        }));
        let mut sink = ClickHouse::new(&url, "db".into(), "events".into(), None).unwrap();
        let counts = sink.deliver(&[track("a"), colliding.clone(), track("b")]).await.unwrap();
        assert_eq!(counts.written, 2);
        assert_eq!(counts.rejected.iter().map(|r| r.index).collect::<Vec<_>>(), [1]);
        let body = String::from_utf8(inserted.lock().unwrap().clone()).unwrap();
        let ids: Vec<_> = body
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap()["message_id"].clone())
            .collect();
        assert_eq!(ids, ["a", "b"]);

        inserted.lock().unwrap().clear();
        assert_eq!(sink.deliver(&[colliding]).await.unwrap().written, 0);
        assert!(inserted.lock().unwrap().is_empty(), "nothing to insert");
    }
}
