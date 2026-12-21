use std::{
    collections::{BTreeMap, BTreeSet},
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
const UNMAPPED: &str = "_unmapped_data";
const UNMAPPED_COUNT: &str = "unmapped_column_count";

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

    pub async fn deliver(&mut self, events: &[Event]) -> DeliveryResult<DeliveryCounts> {
        let mut rows = events.iter().filter_map(usable);
        let mut prepared = Vec::new();
        if !self.string_column_prefixes.is_empty() {
            prepared = rows.by_ref().collect();
        }
        self.prepare_columns(&prepared).await?;
        let mut body = Vec::new();
        let mut unmapped_fields = 0;
        let mut written = 0;
        for mut row in prepared.into_iter().chain(rows) {
            written += 1;
            unmapped_fields += preserve_unmapped(&mut row, &self.columns)?;
            serde_json::to_writer(&mut body, &row).context("could not encode warehouse row")?;
            body.push(b'\n');
        }
        if written == 0 {
            return Ok(DeliveryCounts::default());
        }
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
        .await?;
        Ok(DeliveryCounts { written, unmapped_fields, ..DeliveryCounts::default() })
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

    async fn prepare_columns(&mut self, rows: &[Event]) -> DeliveryResult<()> {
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
        for (name, value) in rows.iter().flatten() {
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

fn preserve_unmapped(row: &mut Event, columns: &BTreeMap<String, String>) -> Result<usize> {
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
            ensure!(
                !unmapped.contains_key(name),
                "required ClickHouse column {name} is missing or incompatible"
            );
        }
        row.insert(UNMAPPED.into(), Value::String(serde_json::to_string(&unmapped)?));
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

fn usable(event: &Event) -> Option<Event> {
    row(event)
        .inspect_err(|error| {
            tracing::warn!(
                message_id = text(event, "messageId"),
                error = %error,
                "dropping malformed event"
            );
        })
        .ok()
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

    #[test]
    fn a_colliding_event_is_dropped_instead_of_stopping_delivery() {
        let colliding = event(json!({
            "eventType": "page", "event": {"type": "page"}, "type": "identify",
            "messageId": "a", "timestamp": "2026-12-20T23:32:06Z", "context": {}
        }));
        let fine = event(json!({
            "type": "track", "event": "ok", "messageId": "b", "timestamp": "2026-12-20T23:32:06Z"
        }));
        assert!(row(&colliding).is_err());
        assert!(usable(&colliding).is_none());
        assert_eq!(usable(&fine).unwrap()["event"], "ok");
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
