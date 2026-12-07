use std::{
    collections::{BTreeMap, BTreeSet},
    env,
};

use anyhow::{Context, Result, ensure};
use axum::body::Bytes;
use reqwest::{Client, RequestBuilder, Url};
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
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
    json_payload: bool,
    string_column_prefixes: Vec<String>,
    columns: Mutex<Option<BTreeSet<String>>>,
}

const MAX_MANAGED_COLUMNS: usize = 64;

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
            json_payload: false,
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

    pub fn with_json_payload(mut self) -> Self {
        self.json_payload = true;
        self
    }

    pub fn identity(&self) -> String {
        let kind = if self.json_payload {
            "clickhouse-json"
        } else {
            "clickhouse"
        };
        format!("{kind}:{}:{}/{}", self.url, self.database, self.table)
    }

    pub async fn deliver(&self, events: &[Event]) -> DeliveryResult<()> {
        if events.is_empty() {
            return Ok(());
        }
        let flat;
        let (rows, format) = if self.json_payload {
            (events, "(payload) FORMAT JSONAsString")
        } else {
            flat = events.iter().map(row).collect::<Result<Vec<_>>>()?;
            if !self.string_column_prefixes.is_empty() {
                self.ensure_columns(&flat).await?;
            }
            (flat.as_slice(), "FORMAT JSONEachRow")
        };
        let mut body = Vec::new();
        for row in rows {
            serde_json::to_writer(&mut body, row).context("could not encode warehouse row")?;
            body.push(b'\n');
        }
        let sql = format!("INSERT INTO `{}`.`{}` {format}", self.database, self.table);
        let result = command(
            self.request()
                .query(&[
                    ("query", sql.as_str()),
                    ("date_time_input_format", "best_effort"),
                    ("input_format_skip_unknown_fields", "0"),
                    ("async_insert", "0"),
                ])
                .body(body),
        )
        .await;
        match result {
            Err(Failure::Stop(error)) if !self.json_payload => {
                if let Ok(columns) = self.load_columns().await
                    && let Some(hint) = schema_hint(rows, &columns)
                {
                    return Err(error.context(hint).into());
                }
                Err(error.into())
            }
            result => result,
        }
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

    async fn ensure_columns(&self, rows: &[Event]) -> DeliveryResult<()> {
        let mut cache = self.columns.lock().await;
        let fields = || rows.iter().flat_map(|row| row.iter());
        if cache
            .as_ref()
            .is_some_and(|known| fields().all(|(name, _)| known.contains(name)))
        {
            return Ok(());
        }

        let mut known: BTreeSet<_> = self.load_columns().await?.into_keys().collect();
        if known.is_empty() {
            return Err(anyhow::anyhow!("ClickHouse destination has no visible columns").into());
        }

        let mut additions = BTreeSet::new();
        for (name, value) in fields().filter(|(name, _)| !known.contains(*name)) {
            if !(self.manages(name) && column_identifier(name) && value.is_string()) {
                return Err(anyhow::anyhow!(
                    "unknown ClickHouse column is not eligible for automatic String columns ({})",
                    unknown_column(name, value)
                )
                .into());
            }
            additions.insert(name.as_str());
        }
        if !additions.is_empty() {
            if known.iter().filter(|name| self.manages(name)).count() + additions.len()
                > MAX_MANAGED_COLUMNS
            {
                return Err(
                    anyhow::anyhow!("ClickHouse automatic String column limit reached").into(),
                );
            }
            let changes = additions
                .iter()
                .map(|name| format!("ADD COLUMN IF NOT EXISTS `{name}` String"))
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!("ALTER TABLE `{}`.`{}` {changes}", self.database, self.table);
            command(self.request().query(&[("alter_sync", "2")]).body(sql)).await?;
            tracing::info!(table = %self.table, columns = ?additions, "added ClickHouse String columns");
            known.extend(additions.into_iter().map(str::to_owned));
        }
        *cache = Some(known);
        Ok(())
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

fn schema_hint(rows: &[Event], columns: &BTreeMap<String, String>) -> Option<String> {
    for (name, value) in rows.iter().flat_map(|row| row.iter()) {
        let Some(kind) = columns.get(name) else {
            if !columns.is_empty() {
                return Some(unknown_column(name, value));
            }
            continue;
        };
        let base = kind
            .strip_prefix("Nullable(")
            .and_then(|kind| kind.strip_suffix(')'))
            .unwrap_or(kind);
        if column_identifier(name)
            && base
                .strip_prefix("Int")
                .or_else(|| base.strip_prefix("UInt"))
                .is_some_and(|bits| matches!(bits, "8" | "16" | "32" | "64" | "128" | "256"))
            && value.as_number().is_some_and(|number| number.is_f64())
        {
            return Some(format!(
                "ClickHouse schema mismatch: column={name} expected={kind} actual={}",
                value_kind(value)
            ));
        }
    }
    None
}

fn unknown_column(name: &str, value: &Value) -> String {
    format!(
        "column_sha256={:x} expected=known_column actual={}",
        Sha256::digest(name.as_bytes()),
        value_kind(value)
    )
}

fn value_kind(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(number) if number.as_f64().is_some_and(|n| n.fract() != 0.0) => {
            "fractional_number"
        }
        Value::Number(number) if number.is_f64() => "floating_point_number",
        Value::Number(_) => "integer",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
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
