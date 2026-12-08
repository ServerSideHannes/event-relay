use std::env;

use anyhow::{Context, Result, ensure};
use chrono::DateTime;
use reqwest::{Client, Url};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::{DeliveryCounts, DeliveryResult, Event, Failure, accepted, endpoint, http, text};

pub struct Mixpanel {
    url: Url,
    project_id: String,
    token: String,
    auth: (String, String),
    group_key: String,
    client: Client,
    filter_bots: bool,
    send_identify_events: bool,
}

impl Mixpanel {
    pub fn from_env() -> Result<Self> {
        let read_flag = |name| match env::var(name) {
            Ok(value) => value
                .parse::<bool>()
                .with_context(|| format!("invalid {name}")),
            Err(env::VarError::NotPresent) => Ok(false),
            Err(error) => Err(error.into()),
        };
        let filter_bots = read_flag("ANALYTICS_MIXPANEL_FILTER_BOTS")?;
        let send_identify_events = read_flag("ANALYTICS_MIXPANEL_SEND_IDENTIFY_EVENTS")?;
        Self::new(
            &env::var("ANALYTICS_SINK_URL")?,
            env::var("ANALYTICS_MIXPANEL_PROJECT_ID")?,
            env::var("ANALYTICS_MIXPANEL_TOKEN")?,
            (
                env::var("ANALYTICS_MIXPANEL_USER")?,
                env::var("ANALYTICS_MIXPANEL_PASSWORD")?,
            ),
            env::var("ANALYTICS_MIXPANEL_GROUP_KEY")?,
        )
        .map(|sink| sink.with_options(filter_bots, send_identify_events))
    }

    pub fn new(
        url: &str,
        project_id: String,
        token: String,
        auth: (String, String),
        group_key: String,
    ) -> Result<Self> {
        ensure!(
            !group_key.is_empty() && !project_id.is_empty() && !token.is_empty(),
            "missing Mixpanel project or group key"
        );
        ensure!(
            !matches!(
                group_key.as_str(),
                "distinct_id" | "time" | "$device_id" | "$insert_id" | "$user_id" | "$token"
            ),
            "invalid Mixpanel group key"
        );
        Ok(Self {
            url: endpoint(url)?,
            project_id,
            token,
            auth,
            group_key,
            client: http()?,
            filter_bots: false,
            send_identify_events: false,
        })
    }

    pub fn with_options(mut self, filter_bots: bool, send_identify_events: bool) -> Self {
        self.filter_bots = filter_bots;
        self.send_identify_events = send_identify_events;
        self
    }

    pub fn identity(&self) -> String {
        format!(
            "mixpanel:{}:{}:{}",
            self.url, self.project_id, self.group_key
        )
    }

    pub(crate) async fn deliver(&self, events: &[Event]) -> DeliveryResult<DeliveryCounts> {
        let mut batch = Vec::new();
        let mut counts = DeliveryCounts::default();
        for event in events {
            if self.filter_bots && is_bot(event) {
                counts.bot_filtered += 1;
                continue;
            }
            match text(event, "type") {
                Some("track" | "page") => batch.push(self.track_event(event)?),
                Some("identify") => {
                    counts.written += self.import(&batch).await?;
                    batch.clear();
                    counts.profile_updates += usize::from(self.identify(event).await?);
                    if self.send_identify_events {
                        batch.push(self.track_event(event)?);
                    }
                }
                Some("group") => {
                    counts.written += self.import(&batch).await?;
                    batch.clear();
                    let group =
                        text(event, "groupId").context("Mixpanel group is missing groupId")?;
                    let body = json!([{
                        "$token": self.token,
                        "$group_key": self.group_key,
                        "$group_id": group,
                        "$set": profile_traits(event),
                    }]);
                    self.update("groups", body).await?;
                    counts.profile_updates += 1;
                }
                _ => return Err(anyhow::anyhow!("unsupported Mixpanel event type").into()),
            }
        }
        counts.written += self.import(&batch).await?;
        Ok(counts)
    }

    fn track_event(&self, event: &Event) -> Result<Value> {
        let context = event.get("context").cloned().unwrap_or(Value::Null);
        let mut props = campaign(&context["campaign"], "");
        if let Some(page) = context["page"].as_object() {
            props.extend(page.clone());
        }
        props.extend(profile_traits(event));
        props.extend(object(event.get("properties")));
        if text(event, "type") == Some("page")
            && let Some(name) = text(event, "name")
        {
            props.insert("page_name".into(), json!(name));
        }
        if let Some(group) = self.group(event) {
            props.insert(self.group_key.clone(), json!(group));
        }
        for (from, to) in [
            ("url", "$current_url"),
            ("title", "current_page_title"),
            ("referrer", "$referrer"),
            ("referring_domain", "$referring_domain"),
        ] {
            if let Some(value) = props.remove(from) {
                props.insert(to.into(), value);
            }
        }
        for key in ["token", "$token", "$user_id", "$device_id", "ip"] {
            props.remove(key);
        }
        if let Some(ua) = context["userAgent"].as_str() {
            props.insert("userAgent".into(), json!(ua));
        }
        if let Some(ip) = context["ip"].as_str() {
            props.insert("ip".into(), json!(ip));
        }
        let actor = text(event, "userId");
        let device = device_id(event, &context, actor);
        let distinct = match (actor, &device) {
            (Some(actor), _) => {
                props.insert("$user_id".into(), json!(actor));
                actor.to_owned()
            }
            (None, Some(device)) => format!("$device:{device}"),
            (None, None) => anyhow::bail!("Mixpanel event lacks actor and device identity"),
        };
        if let Some(device) = device {
            props.insert("$device_id".into(), json!(device));
        }
        let timestamp = |key| -> Result<i64> {
            Ok(DateTime::parse_from_rfc3339(
                text(event, key).context("missing Mixpanel timestamp")?,
            )?
            .timestamp_millis())
        };
        let name = match text(event, "type") {
            Some("page") => "$mp_web_page_view",
            Some("identify") => "Identify",
            _ => text(event, "event").context("missing Mixpanel event name")?,
        };
        let id = text(event, "messageId").context("missing Mixpanel messageId")?;
        props.insert("distinct_id".into(), json!(distinct));
        props.insert(
            "time".into(),
            json!(timestamp("timestamp")?.min(timestamp("receivedAt")?)),
        );
        props.insert(
            "$insert_id".into(),
            json!(format!("{:x}", md5::compute(format!("{id}_{name}")))),
        );
        Ok(json!({ "event": name, "properties": props }))
    }

    async fn identify(&self, event: &Event) -> DeliveryResult<bool> {
        let Some(actor) = text(event, "userId") else {
            return Ok(false);
        };
        let context = event.get("context").unwrap_or(&Value::Null);
        let profile = |operation: &str, value: Value| {
            let mut item = json!({"$token": self.token, "$distinct_id": actor});
            item[operation] = value;
            item
        };
        let mut items = vec![profile("$set", json!(profile_traits(event)))];
        let page = &context["page"];
        if let Some(referrer) = page["referrer"].as_str().filter(|s| !s.is_empty()) {
            let mut fields = campaign(&context["campaign"], "initial_");
            for (key, value) in object(event.get("properties")) {
                if key.starts_with("utm_") {
                    fields.insert(format!("initial_{key}"), value);
                }
            }
            fields.insert("$initial_referrer".into(), json!(referrer));
            if let Some(domain) = page["referring_domain"].as_str() {
                fields.insert("$initial_referring_domain".into(), json!(domain));
            }
            items.push(profile("$set_once", json!(fields)));
        }
        if let Some(group) = self.group(event) {
            items.push(profile(
                "$union",
                json!({ (self.group_key.clone()): [group] }),
            ));
        }
        self.update("engage", json!(items)).await?;
        Ok(true)
    }

    fn group<'a>(&self, event: &'a Event) -> Option<&'a str> {
        event
            .get("properties")
            .and_then(Value::as_object)
            .and_then(|props| text(props, &self.group_key))
            .or_else(|| {
                event
                    .get("context")
                    .and_then(Value::as_object)
                    .and_then(|ctx| text(ctx, "groupId"))
            })
            .or_else(|| text(event, "groupId"))
    }

    async fn import(&self, batch: &[Value]) -> DeliveryResult<usize> {
        if batch.is_empty() {
            return Ok(0);
        }
        let url = self.url.join("/import").context("invalid import URL")?;
        let response = json_reply(
            accepted(
                self.client
                    .post(url)
                    .query(&[("strict", "1"), ("project_id", self.project_id.as_str())])
                    .basic_auth(&self.auth.0, Some(&self.auth.1))
                    .json(batch),
            )
            .await?,
        )
        .await?;
        if response["num_records_imported"].as_u64() != Some(batch.len() as u64)
            || response["failed_records"]
                .as_array()
                .is_some_and(|records| !records.is_empty())
        {
            return Err(anyhow::anyhow!("Mixpanel did not confirm every imported event").into());
        }
        Ok(batch.len())
    }

    async fn update(&self, route: &str, batch: Value) -> DeliveryResult<()> {
        let url = self
            .url
            .join(&format!("/{route}"))
            .context("invalid profile URL")?;
        let response = json_reply(
            accepted(
                self.client
                    .post(url)
                    .query(&[("verbose", "1"), ("ip", "0")])
                    .json(&batch),
            )
            .await?,
        )
        .await?;
        if response["status"].as_i64() != Some(1) {
            return Err(anyhow::anyhow!("Mixpanel rejected a profile update").into());
        }
        Ok(())
    }
}

fn is_bot(event: &Event) -> bool {
    let Some(ua) = event
        .get("context")
        .and_then(|ctx| ctx["userAgent"].as_str())
    else {
        return false;
    };
    let ua = ua.to_ascii_lowercase();
    ["bot", "spider", "headless", "crawler", "uptimia"]
        .iter()
        .any(|keyword| ua.contains(keyword))
}

async fn json_reply(response: reqwest::Response) -> DeliveryResult<Value> {
    response
        .json()
        .await
        .map_err(|_| Failure::Retry("unreadable Mixpanel response", None))
}

fn object(value: Option<&Value>) -> Event {
    value
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default()
}

fn campaign(value: &Value, prefix: &str) -> Event {
    object(Some(value))
        .into_iter()
        .map(|(key, value)| {
            let key = if key == "name" { "campaign" } else { &key };
            (format!("{prefix}utm_{key}"), value)
        })
        .collect()
}

fn profile_traits(event: &Event) -> Event {
    let mut traits = object(
        event
            .get("traits")
            .or_else(|| event.get("context").and_then(|ctx| ctx.get("traits"))),
    );
    traits.remove("groupId");
    for key in [
        "avatar",
        "email",
        "phone",
        "name",
        "first_name",
        "last_name",
        "timezone",
        "unsubscribed",
    ] {
        if let Some(value) = traits.remove(key) {
            traits.insert(format!("${key}"), value);
        }
    }
    traits
}

fn device_id(event: &Event, context: &Value, actor: Option<&str>) -> Option<String> {
    if let Some(id) = text(event, "anonymousId")
        && !matches!(
            id,
            "undefined" | "unknown" | "00000000-0000-0000-0000-000000000000"
        )
    {
        return Some(if id.len() <= 250 {
            id.into()
        } else {
            format!("{:x}", Sha256::digest(id))
        });
    }
    let ip = context["ip"].as_str().unwrap_or_default();
    if let Some(actor) = actor {
        return Some(format!("{:x}", Sha256::digest(actor)));
    }
    if ip.is_empty() {
        return None;
    }
    Some(format!(
        "{:x}",
        Sha256::digest(format!(
            "{ip}{}",
            context["userAgent"].as_str().unwrap_or_default()
        ))
    ))
}
