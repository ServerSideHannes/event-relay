use std::{
    collections::{BTreeMap, BTreeSet},
    env,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use axum::body::Bytes;
use reqwest::{Client, RequestBuilder, Url};
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::Mutex;

use super::{
    DeliveryResult, Event, Failure, accepted, clickhouse_exception_code, endpoint, http, text,
};

pub struct ClickHouse {
    url: Url,
    database: String,
    table: String,
    client: Client,
    auth: Option<(String, String)>,
    string_column_prefixes: Vec<String>,
    columns: Mutex<Option<Schema>>,
}

const MAX_MANAGED_COLUMNS: usize = 64;
const SCHEMA_REFRESH: Duration = Duration::from_secs(30);
const UNMAPPED: &str = "_unmapped_data";
const UNMAPPED_COUNT: &str = "unmapped_column_count";

struct Schema {
    columns: BTreeMap<String, String>,
    checked_at: Instant,
}

#[derive(Deserialize)]
struct Column {
    name: String,
    #[serde(rename = "type")]
    kind: String,
}

impl ClickHouse {
    pub fn from_env() -> Result<Self> {
        Self::new(
            &env::var("ANALYTICS_SINK_URL")?,
            env::var("ANALYTICS_CLICKHOUSE_DATABASE")?,
            env::var("ANALYTICS_CLICKHOUSE_TABLE")?,
            env::var("ANALYTICS_CLICKHOUSE_USER")
                .ok()
                .map(|user| {
                    Ok::<_, env::VarError>((user, env::var("ANALYTICS_CLICKHOUSE_PASSWORD")?))
                })
                .transpose()?,
        )?
        .with_string_column_prefixes(
            &env::var("ANALYTICS_CLICKHOUSE_STRING_COLUMN_PREFIXES").unwrap_or_default(),
        )
    }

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
            columns: Mutex::new(None),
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

    pub async fn deliver(&self, events: &[Event]) -> DeliveryResult<usize> {
        if events.is_empty() {
            return Ok(0);
        }
        let mut rows = events.iter().map(row).collect::<Result<Vec<_>>>()?;
        let unmapped_fields = self.prepare_rows(&mut rows).await?;
        let mut body = Vec::new();
        for row in &rows {
            serde_json::to_writer(&mut body, row).context("could not encode warehouse row")?;
            body.push(b'\n');
        }
        let sql = format!(
            "INSERT INTO `{}`.`{}` FORMAT JSONEachRow",
            self.database, self.table
        );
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
        Ok(unmapped_fields)
    }

    fn request(&self) -> RequestBuilder {
        let request = self
            .client
            .post(self.url.clone())
            .query(&[("wait_end_of_query", "1")]);
        if let Some((user, password)) = &self.auth {
            request.basic_auth(user, Some(password))
        } else {
            request
        }
    }

    fn manages(&self, name: &str) -> bool {
        self.string_column_prefixes
            .iter()
            .any(|prefix| name.starts_with(prefix))
    }

    async fn prepare_rows(&self, rows: &mut [Event]) -> DeliveryResult<usize> {
        let mut cache = self.columns.lock().await;
        if cache
            .as_ref()
            .is_none_or(|schema| schema.checked_at.elapsed() >= SCHEMA_REFRESH)
        {
            let columns = self.load_columns().await?;
            if columns.is_empty() {
                return Err(
                    anyhow::anyhow!("ClickHouse destination has no visible columns").into(),
                );
            }
            *cache = Some(Schema {
                columns,
                checked_at: Instant::now(),
            });
        }
        let known = &mut cache.as_mut().unwrap().columns;
        if !known.get(UNMAPPED).is_some_and(|kind| kind == "String") {
            return Err(
                anyhow::anyhow!("ClickHouse fallback requires _unmapped_data String").into(),
            );
        }

        let additions: BTreeSet<&str> = rows
            .iter()
            .flat_map(|row| row.iter())
            .filter(|(name, value)| {
                !known.contains_key(*name)
                    && self.manages(name)
                    && column_identifier(name)
                    && value.is_string()
                    && *name != UNMAPPED_COUNT
            })
            .map(|(name, _)| name.as_str())
            .collect();
        if !additions.is_empty() {
            let room = MAX_MANAGED_COLUMNS
                .saturating_sub(known.keys().filter(|name| self.manages(name)).count());
            let additions = additions.into_iter().take(room).collect::<Vec<_>>();
            if !additions.is_empty() {
                let changes = additions
                    .iter()
                    .map(|name| format!("ADD COLUMN IF NOT EXISTS `{name}` String"))
                    .collect::<Vec<_>>()
                    .join(", ");
                let sql = format!("ALTER TABLE `{}`.`{}` {changes}", self.database, self.table);
                command(self.request().query(&[("alter_sync", "2")]).body(sql)).await?;
                tracing::info!(table = %self.table, columns = ?additions, "added ClickHouse String columns");
                known.extend(
                    additions
                        .into_iter()
                        .map(|name| (name.into(), "String".into())),
                );
            }
        }
        let mut total = 0;
        for row in rows {
            total += preserve_unmapped(row, known)?;
        }
        Ok(total)
    }

    async fn load_columns(&self) -> DeliveryResult<BTreeMap<String, String>> {
        let sql = "SELECT name, type FROM system.columns WHERE database = {db:String} AND table = {tbl:String} FORMAT JSONEachRow";
        let response = body(
            self.request()
                .query(&[
                    ("param_db", self.database.as_str()),
                    ("param_tbl", self.table.as_str()),
                ])
                .body(sql),
        )
        .await?;
        Ok(serde_json::Deserializer::from_slice(&response)
            .into_iter::<Column>()
            .map(|column| column.map(|column| (column.name, column.kind)))
            .collect::<Result<_, _>>()
            .context("invalid ClickHouse column metadata")?)
    }
}

fn preserve_unmapped(row: &mut Event, columns: &BTreeMap<String, String>) -> Result<usize> {
    let mut unmapped = Event::new();
    for (name, mut value) in std::mem::take(row) {
        if !matches!(name.as_str(), UNMAPPED | UNMAPPED_COUNT)
            && columns
                .get(&name)
                .is_some_and(|kind| coerce(kind, &mut value))
        {
            row.insert(name, value);
        } else {
            ensure!(
                !matches!(
                    name.as_str(),
                    "message_id" | "timestamp" | "received_at" | "sent_at" | "type"
                ),
                "required ClickHouse column {name} is missing or incompatible"
            );
            unmapped.insert(name, value);
        }
    }
    let count = unmapped.len();
    if count > 0 {
        row.insert(
            UNMAPPED.into(),
            Value::String(serde_json::to_string(&unmapped)?),
        );
        if columns
            .get(UNMAPPED_COUNT)
            .is_some_and(|kind| kind == "Int64")
        {
            row.insert(UNMAPPED_COUNT.into(), Value::from(count));
        }
    }
    Ok(count)
}

fn coerce(kind: &str, value: &mut Value) -> bool {
    let kind = kind
        .strip_prefix("Nullable(")
        .and_then(|kind| kind.strip_suffix(')'))
        .unwrap_or(kind);
    match kind {
        "String" => return value.is_string(),
        "Float32" | "Float64" => {
            return value.is_number()
                || value
                    .as_str()
                    .is_some_and(|s| s.parse::<f64>().is_ok_and(f64::is_finite));
        }
        "Bool" => return value.is_boolean() || value.as_u64().is_some_and(|n| n <= 1),
        _ => {}
    }
    let (width, signed) = if let Some(width) = kind.strip_prefix("Int") {
        (width, true)
    } else if let Some(width) = kind.strip_prefix("UInt") {
        (width, false)
    } else {
        return true;
    };
    let bits = match width {
        "8" => 8,
        "16" => 16,
        "32" => 32,
        "64" => 64,
        _ => return true,
    };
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
    if signed && (-limit..limit).contains(&n) {
        *value = Value::from(n as i64);
    } else if !signed && (0..limit).contains(&n) {
        *value = Value::from(n as u64);
    } else {
        return false;
    }
    true
}

fn column_identifier(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
}

async fn body(request: RequestBuilder) -> DeliveryResult<Bytes> {
    let response = accepted(request).await?;
    if response
        .headers()
        .contains_key("x-clickhouse-exception-code")
    {
        tracing::warn!(
            code = ?clickhouse_exception_code(&response),
            "ClickHouse returned an exception"
        );
        return Err(Failure::Retry("ClickHouse returned an exception", None));
    }
    response
        .bytes()
        .await
        .map_err(|_| Failure::Retry("ClickHouse response lost", None))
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
    let mut context = event
        .get("context")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let mut properties = event
        .get("properties")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    if kind == "group" {
        if let Some(traits) = event.get("traits") {
            context.insert("group".into(), traits.clone());
        }
        if let Some(group) = text(event, "groupId") {
            context.insert("groupId".into(), Value::String(group.into()));
        }
    } else {
        let mut traits = context
            .remove("traits")
            .and_then(|value| value.as_object().cloned())
            .unwrap_or_default();
        let other_traits = if kind == "track" {
            properties.remove("traits")
        } else {
            event.get("traits").cloned()
        };
        if let Some(Value::Object(other)) = other_traits {
            traits.extend(other);
        }
        if !context.contains_key("groupId")
            && let Some(group) = traits.remove("groupId")
        {
            context.insert("groupId".into(), group);
        }
        traits.remove("groupId");
        context.insert("traits".into(), Value::Object(traits));
    }
    for (key, value) in event {
        if !matches!(key.as_str(), "context" | "properties" | "traits")
            && !(kind == "group" && key == "groupId")
        {
            properties.insert(key.clone(), value.clone());
        }
    }
    properties.insert("context".into(), Value::Object(context));
    let mut output = Event::new();
    flatten("", &properties, &mut output)?;
    Ok(output)
}

fn flatten(prefix: &str, event: &Event, output: &mut Event) -> Result<()> {
    for (key, value) in event {
        if key.starts_with("__") || value.is_null() {
            continue;
        }
        let name = snake(key);
        let key = if prefix.is_empty() {
            name
        } else {
            format!("{prefix}_{name}")
        };
        if let Value::Object(nested) = value {
            flatten(&key, nested, output)?;
        } else {
            let value = if value.is_array() {
                Value::String(serde_json::to_string(value)?)
            } else {
                value.clone()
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
    let mut result = String::new();
    let mut letter = false;
    for ch in key.chars() {
        if ch.is_ascii_uppercase() && letter {
            result.push('_');
        }
        result.push(if ch == ' ' {
            '_'
        } else {
            ch.to_ascii_lowercase()
        });
        letter = ch.is_ascii_alphabetic();
    }
    result
}
