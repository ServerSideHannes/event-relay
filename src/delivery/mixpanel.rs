use std::collections::BTreeMap;

use anyhow::{Context, Result, ensure};
use chrono::DateTime;
use reqwest::{Client, StatusCode, Url};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::{
    DeliveryCounts, DeliveryResult, Event, Failure, accepted, endpoint, http, refused, sent, text,
};

pub(super) const MAX_IMPORT_EVENTS: usize = 2000;
const MAX_STRING_CHARS: usize = 255;

pub struct Mixpanel {
    url: Url,
    project_id: String,
    token: String,
    auth: (String, String),
    group_key: String,
    client: Client,
}

impl Mixpanel {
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
        Ok(Self { url: endpoint(url)?, project_id, token, auth, group_key, client: http()? })
    }

    pub(crate) async fn deliver(&self, events: &[Event]) -> DeliveryResult<DeliveryCounts> {
        let mut batch = Vec::with_capacity(events.len().min(MAX_IMPORT_EVENTS));
        let mut counts = DeliveryCounts::default();
        for (index, event) in events.iter().enumerate() {
            if is_bot(event) {
                counts.bot_filtered += 1;
                continue;
            }
            let kind = text(event, "type");
            if batch.len() == MAX_IMPORT_EVENTS || matches!(kind, Some("identify" | "group")) {
                self.import(&mut batch, &mut counts).await?;
            }
            match kind {
                Some("track" | "page") => {
                    let tracked = counts.usable(index, self.track_event(event));
                    batch.extend(tracked.map(|tracked| (index, tracked)));
                }
                Some("identify") => {
                    let Some(tracked) = counts.usable(index, self.track_event(event)) else {
                        continue;
                    };
                    let updated = self.identify(event).await;
                    counts.profile_updates += usize::from(taken(updated, index, &mut counts)?);
                    batch.push((index, tracked));
                }
                Some("group") => {
                    let group = text(event, "groupId").context("Mixpanel group is missing groupId");
                    let Some(group) = counts.usable(index, group) else { continue };
                    let body = json!([{
                        "$token": self.token,
                        "$group_key": self.group_key,
                        "$group_id": group,
                        "$set": profile_traits(event),
                    }]);
                    let updated = self.update("groups", body).await.map(|()| true);
                    counts.profile_updates += usize::from(taken(updated, index, &mut counts)?);
                }
                _ => counts.reject(index, &anyhow::anyhow!("unsupported Mixpanel event type")),
            }
        }
        self.import(&mut batch, &mut counts).await?;
        Ok(counts)
    }

    fn track_event(&self, event: &Event) -> Result<Value> {
        let context = event.get("context").unwrap_or(&Value::Null);
        let mut props = campaign(&context["campaign"], "");
        props.extend(object(context.get("page")));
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
        for key in ["userAgent", "ip"] {
            if let Some(value) = context[key].as_str() {
                props.insert(key.into(), value.into());
            }
        }
        props.values_mut().for_each(shorten);
        let actor = text(event, "userId");
        let device = device_id(event, context, actor)
            .context("Mixpanel event lacks actor and device identity")?;
        let distinct = if let Some(actor) = actor {
            props.insert("$user_id".into(), actor.into());
            actor.to_owned()
        } else {
            format!("$device:{device}")
        };
        props.insert("$device_id".into(), device.into());
        let timestamp = |key| -> Result<i64> {
            let time = text(event, key).context("missing Mixpanel timestamp")?;
            Ok(DateTime::parse_from_rfc3339(time)?.timestamp_millis())
        };
        let name = match text(event, "type") {
            Some("page") => "$mp_web_page_view",
            Some("identify") => "Identify",
            _ => text(event, "event").context("missing Mixpanel event name")?,
        };
        let id = text(event, "messageId").context("missing Mixpanel messageId")?;
        props.insert("distinct_id".into(), json!(distinct));
        props.insert("time".into(), json!(timestamp("timestamp")?.min(timestamp("receivedAt")?)));
        props.insert(
            "$insert_id".into(),
            json!(format!("{:x}", md5::compute(format!("{id}_{name}")))),
        );
        Ok(Value::Object(Event::from_iter([
            ("event".into(), name.into()),
            ("properties".into(), Value::Object(props)),
        ])))
    }

    async fn identify(&self, event: &Event) -> DeliveryResult<bool> {
        let Some(actor) = text(event, "userId") else {
            return Ok(false);
        };
        let context = event.get("context").unwrap_or(&Value::Null);
        let profile = |operation: &str, value: Value| json!({"$token": self.token, "$distinct_id": actor, (operation):value});
        let mut items = vec![profile("$set", Value::Object(profile_traits(event)))];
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
            items.push(profile("$set_once", Value::Object(fields)));
        }
        if let Some(group) = self.group(event) {
            items.push(profile("$union", json!({ (self.group_key.clone()): [group] })));
        }
        self.update("engage", Value::Array(items)).await?;
        Ok(true)
    }

    fn group<'a>(&self, event: &'a Event) -> Option<&'a str> {
        let nested = |key, field: &str| text(event.get(key)?.as_object()?, field);
        nested("properties", &self.group_key)
            .or_else(|| nested("context", "groupId"))
            .or_else(|| text(event, "groupId"))
    }

    /// Empties `batch`. If Mixpanel refuses it without naming the bad events, halves it to find them.
    async fn import(
        &self,
        batch: &mut Vec<(usize, Value)>,
        counts: &mut DeliveryCounts,
    ) -> DeliveryResult<()> {
        let mut pending = vec![&batch[..]];
        while let Some(part) = pending.pop() {
            if part.is_empty() {
                continue;
            }
            match self.import_once(part).await {
                Ok(failed) => {
                    counts.written += part.len() - failed.len();
                    for (position, record) in failed {
                        let reason = anyhow::anyhow!("Mixpanel rejected the event: {record}");
                        counts.reject(part[position].0, &reason);
                    }
                }
                Err(Failure::Reject(_)) if part.len() > 1 => {
                    let (left, right) = part.split_at(part.len() / 2);
                    pending.extend([right, left]);
                }
                Err(Failure::Reject(error)) => counts.reject(part[0].0, &error),
                Err(error) => return Err(error),
            }
        }
        batch.clear();
        Ok(())
    }

    /// Returns the events Mixpanel rejected, by position, once it confirms all the others.
    async fn import_once(
        &self,
        batch: &[(usize, Value)],
    ) -> DeliveryResult<BTreeMap<usize, Value>> {
        let request = self
            .client
            .post(self.url.join("/import").context("invalid import URL")?)
            .query(&[("strict", "1"), ("project_id", self.project_id.as_str())])
            .basic_auth(&self.auth.0, Some(&self.auth.1));
        let events: Vec<_> = batch.iter().map(|(_, event)| event).collect();
        let response = sent(request.json(&events)).await?;
        let status = response.status();
        if !status.is_success() && status != StatusCode::BAD_REQUEST {
            return Err(refused(status));
        }
        let Ok(reply) = response.json::<Value>().await else {
            return Err(match status.is_success() {
                true => Failure::Retry("unreadable Mixpanel response", None),
                false => refused(status),
            });
        };
        let failed: BTreeMap<usize, Value> = reply["failed_records"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|record| Some((record["index"].as_u64()? as usize, record.clone())))
            .filter(|(index, _)| *index < batch.len())
            .collect();
        // With strict=1 a 400 means Mixpanel imported the valid events and listed the others.
        let confirmed = status.is_success() == failed.is_empty()
            && reply["num_records_imported"].as_u64() == Some((batch.len() - failed.len()) as u64);
        match confirmed {
            true => Ok(failed),
            false if status.is_success() => Err(anyhow::anyhow!(
                "Mixpanel did not confirm every imported event (HTTP {status})"
            )
            .into()),
            false => Err(refused(status)),
        }
    }

    async fn update(&self, route: &str, batch: Value) -> DeliveryResult<()> {
        let url = self.url.join(&format!("/{route}")).context("invalid profile URL")?;
        let response =
            json_reply(self.client.post(url).query(&[("verbose", "1"), ("ip", "0")]).json(&batch))
                .await?;
        if response["status"].as_i64() != Some(1) {
            return Err(Failure::Reject(anyhow::anyhow!("Mixpanel rejected the profile update")));
        }
        Ok(())
    }
}

/// Whether a profile update went through; one that Mixpanel refuses is set aside.
fn taken(
    updated: DeliveryResult<bool>,
    index: usize,
    counts: &mut DeliveryCounts,
) -> DeliveryResult<bool> {
    match updated {
        Err(Failure::Reject(error)) => {
            counts.reject(index, &error);
            Ok(false)
        }
        updated => updated,
    }
}

fn is_bot(event: &Event) -> bool {
    let Some(ua) = event.get("context").and_then(|ctx| ctx["userAgent"].as_str()) else {
        return false;
    };
    let ua = ua.to_ascii_lowercase();
    ["bot", "spider", "headless", "crawler", "uptimia"].iter().any(|keyword| ua.contains(keyword))
}

async fn json_reply(request: reqwest::RequestBuilder) -> DeliveryResult<Value> {
    accepted(request)
        .await?
        .json()
        .await
        .map_err(|_| Failure::Retry("unreadable Mixpanel response", None))
}

/// Mixpanel cuts strings to 255 characters itself, but only after it has rejected an event over
/// 1 MB, so one oversized property would otherwise cost the whole event.
fn shorten(value: &mut Value) {
    match value {
        Value::String(text) => {
            if let Some((end, _)) = text.char_indices().nth(MAX_STRING_CHARS) {
                text.truncate(end);
            }
        }
        Value::Array(items) => items.iter_mut().for_each(shorten),
        Value::Object(fields) => fields.values_mut().for_each(shorten),
        _ => {}
    }
}

fn object(value: Option<&Value>) -> Event {
    value.and_then(Value::as_object).cloned().unwrap_or_default()
}

fn campaign(value: &Value, prefix: &str) -> Event {
    value
        .as_object()
        .into_iter()
        .flatten()
        .map(|(key, value)| {
            let key = if key == "name" { "campaign" } else { key };
            (format!("{prefix}utm_{key}"), value.clone())
        })
        .collect()
}

fn profile_traits(event: &Event) -> Event {
    let mut traits = object(
        event.get("traits").or_else(|| event.get("context").and_then(|ctx| ctx.get("traits"))),
    );
    traits.remove("groupId");
    for key in
        ["avatar", "email", "phone", "name", "first_name", "last_name", "timezone", "unsubscribed"]
    {
        if let Some(value) = traits.remove(key) {
            traits.insert(format!("${key}"), value);
        }
    }
    traits
}

fn device_id(event: &Event, context: &Value, actor: Option<&str>) -> Option<String> {
    let hash = |value: &str| format!("{:x}", Sha256::digest(value));
    if let Some(id) = text(event, "anonymousId")
        && !matches!(id, "undefined" | "unknown" | "00000000-0000-0000-0000-000000000000")
    {
        return Some(if id.len() <= 250 { id.into() } else { hash(id) });
    }
    if let Some(id) = actor {
        return Some(hash(id));
    }
    let ip = context["ip"].as_str().filter(|s| !s.is_empty())?;
    let ua = context["userAgent"].as_str().unwrap_or_default();
    Some(hash(&format!("{ip}{ua}")))
}
