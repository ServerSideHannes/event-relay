use std::env;

use anyhow::{Context, Result, ensure};
use reqwest::{Client, Url};
use serde_json::Value;

use super::{DeliveryResult, Event, Failure, accepted, endpoint, http, text};

pub struct ClickHouse {
    url: Url,
    database: String,
    table: String,
    client: Client,
    auth: Option<(String, String)>,
    json_payload: bool,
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
        })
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
        let mut rows = Vec::new();
        for event in events {
            let encoded = if self.json_payload {
                serde_json::to_writer(&mut rows, event)
            } else {
                serde_json::to_writer(&mut rows, &row(event)?)
            };
            encoded.context("could not encode warehouse row")?;
            rows.push(b'\n');
        }
        let columns = if self.json_payload {
            "(payload) FORMAT JSONAsString"
        } else {
            "FORMAT JSONEachRow"
        };
        let sql = format!("INSERT INTO `{}`.`{}` {columns}", self.database, self.table);
        let mut request = self
            .client
            .post(self.url.clone())
            .query(&[
                ("query", sql.as_str()),
                ("date_time_input_format", "best_effort"),
                ("input_format_skip_unknown_fields", "0"),
                ("wait_end_of_query", "1"),
                ("async_insert", "0"),
            ])
            .body(rows);
        if let Some((user, password)) = &self.auth {
            request = request.basic_auth(user, Some(password));
        }
        let response = accepted(request).await?;
        if response
            .headers()
            .contains_key("x-clickhouse-exception-code")
        {
            return Err(Failure::Retry("ClickHouse returned an exception", None));
        }
        let result = response
            .bytes()
            .await
            .map_err(|_| Failure::Retry("ClickHouse response lost", None))?;
        if !result.iter().all(u8::is_ascii_whitespace) {
            return Err(Failure::Retry(
                "unexpected ClickHouse insert response",
                None,
            ));
        }
        Ok(())
    }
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
