use std::{
    net::{IpAddr, SocketAddr},
    sync::Arc,
};

use anyhow::{Result, ensure};
use axum::{
    Json,
    body::Bytes,
    extract::{ConnectInfo, Path, State as AxumState},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use ipnet::IpNet;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::sync::Semaphore;
use uuid::Uuid;

use super::MAX_BODY_BYTES;
use crate::buffer::Buffer;

pub struct State {
    pub sources: Vec<Source>,
    pub script: Bytes,
    pub buffer: Buffer,
    pub slots: Semaphore,
    pub trusted_proxies: Vec<IpNet>,
}

#[derive(Clone, Copy, PartialEq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Client {
    Browser,
    Server,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SourceConfig {
    id: String,
    key: String,
    client: Client,
    producer: Option<String>,
}

pub struct Source {
    id: String,
    key: [u8; 32],
    masked_key: String,
    client: Client,
    producer: Option<String>,
}

impl Source {
    pub fn load(config: &str) -> Result<Vec<Self>> {
        let configs: Vec<SourceConfig> = serde_json::from_str(config)?;
        ensure!(!configs.is_empty(), "at least one source is required");
        let mut sources: Vec<Source> = Vec::new();
        for config in configs {
            ensure!(
                !config.id.is_empty() && !config.key.is_empty(),
                "empty source ID or write key"
            );
            ensure!(
                config.producer.as_deref().is_none_or(valid_producer),
                "invalid source producer label"
            );
            let key = hash(&config.key);
            ensure!(
                !sources.iter().any(|source| source.key == key),
                "duplicate write key"
            );
            let masked_key = match config.key.split_once(':') {
                Some((prefix, secret)) if !secret.is_empty() => format!("{prefix}:***"),
                _ => "***".to_owned(),
            };
            sources.push(Self {
                id: config.id,
                key,
                masked_key,
                client: config.client,
                producer: config.producer,
            });
        }
        Ok(sources)
    }
}

pub(crate) fn valid_producer(label: &str) -> bool {
    !label.is_empty()
        && label.len() <= 32
        && label
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
}

fn hash(key: &str) -> [u8; 32] {
    Sha256::digest(key.as_bytes()).into()
}

type Fields = Map<String, Value>;

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Batch {
    batch: Vec<Fields>,
    sent_at: Option<String>,
    write_key: Option<String>,
    context: Option<Fields>,
}

#[derive(Serialize)]
struct Record<'a> {
    version: u8,
    source: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    producer: Option<&'a str>,
    events: Vec<Fields>,
}

type Rejection = (StatusCode, Json<Value>);
type Outcome = std::result::Result<Json<Value>, Rejection>;

fn fail(status: StatusCode, error: &'static str) -> Rejection {
    if status.is_server_error() {
        tracing::error!(status = status.as_u16(), error, "request failed");
    } else {
        tracing::warn!(status = status.as_u16(), error, "request rejected");
    }
    (status, Json(json!({ "ok": false, "error": error })))
}

fn authenticate<'a>(
    state: &'a State,
    headers: &HeaderMap,
    body_key: Option<&str>,
    client: Client,
) -> std::result::Result<&'a Source, Rejection> {
    let denied = || fail(StatusCode::UNAUTHORIZED, "invalid write key");
    let key = if let Some(auth) = headers.get(header::AUTHORIZATION) {
        let (scheme, key) = auth
            .to_str()
            .map_err(|_| denied())?
            .split_once(' ')
            .ok_or_else(denied)?;
        if scheme.eq_ignore_ascii_case("Basic") {
            let decoded = STANDARD.decode(key).map_err(|_| denied())?;
            let decoded = String::from_utf8(decoded).map_err(|_| denied())?;
            decoded.strip_suffix(':').ok_or_else(denied)?.to_owned()
        } else if scheme.eq_ignore_ascii_case("Bearer") {
            key.to_owned()
        } else {
            return Err(denied());
        }
    } else if let Some(key) = headers.get("x-write-key") {
        key.to_str().map_err(|_| denied())?.to_owned()
    } else {
        body_key.ok_or_else(denied)?.to_owned()
    };
    let key = hash(&key);
    state
        .sources
        .iter()
        .find(|source| bool::from(source.key.ct_eq(&key)) && source.client == client)
        .ok_or_else(denied)
}

fn parse<T: serde::de::DeserializeOwned>(
    headers: &HeaderMap,
    body: &[u8],
) -> std::result::Result<T, Rejection> {
    let mime = header_value(headers, header::CONTENT_TYPE.as_str())
        .split(';')
        .next()
        .unwrap_or("")
        .trim();
    if !matches!(mime, "application/json" | "text/plain") {
        return Err(fail(StatusCode::UNSUPPORTED_MEDIA_TYPE, "expected JSON"));
    }
    serde_json::from_slice(body).map_err(|_| fail(StatusCode::BAD_REQUEST, "invalid event JSON"))
}

fn header_value<'a>(headers: &'a HeaderMap, name: &str) -> &'a str {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
}

fn iso(time: DateTime<Utc>) -> String {
    time.to_rfc3339_opts(SecondsFormat::Micros, true)
}

fn nonempty<'a>(event: &'a Fields, key: &str) -> Option<&'a str> {
    event
        .get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
}

fn normalize(
    mut event: Fields,
    kind: &str,
    batch: Option<&Batch>,
    headers: &HeaderMap,
    ip: IpAddr,
    now: DateTime<Utc>,
) -> std::result::Result<Fields, Rejection> {
    if !matches!(kind, "track" | "page" | "identify" | "group")
        || kind == "track" && !nonempty(&event, "event").is_some_and(|s| s.len() <= 128)
    {
        return Err(fail(
            StatusCode::BAD_REQUEST,
            "unsupported event type or name",
        ));
    }
    let mut context = batch
        .and_then(|batch| batch.context.clone())
        .unwrap_or_default();
    if let Some(Value::Object(fields)) = event.remove("context") {
        context.extend(fields);
    }
    context.remove("headers");
    event.remove("writeKey");
    event.remove("requestIp");
    let ip = match header_value(headers, "x-ip-policy") {
        "remove" => None,
        "stripLastOctet" => match ip {
            IpAddr::V4(ip) => {
                let [a, b, c, _] = ip.octets();
                Some(format!("{a}.{b}.{c}.0"))
            }
            IpAddr::V6(_) => None,
        },
        _ => Some(ip.to_string()),
    };
    if let Some(ip) = &ip {
        event.insert("requestIp".into(), json!(ip));
    }
    if batch.is_none() {
        context.remove("ip");
        if let Some(ip) = ip {
            context.insert("ip".into(), json!(ip));
        }
        context
            .entry("userAgent")
            .or_insert_with(|| json!(header_value(headers, "user-agent")));
        context.entry("locale").or_insert_with(|| {
            json!(
                header_value(headers, "accept-language")
                    .split(',')
                    .next()
                    .unwrap_or_default()
                    .trim()
            )
        });
    }
    let received_at = iso(now);
    let mut timestamp = match nonempty(&event, "timestamp") {
        Some(value) => DateTime::parse_from_rfc3339(value)
            .map_err(|_| fail(StatusCode::BAD_REQUEST, "invalid timestamp"))?
            .with_timezone(&Utc),
        None => now,
    };
    if let Some(batch) = batch
        && let Some(sent) = nonempty(&event, "sentAt").or(batch.sent_at.as_deref())
        && let Ok(sent_time) = DateTime::parse_from_rfc3339(sent)
    {
        event.insert("sentAt".into(), json!(sent));
        let offset = now.signed_duration_since(sent_time);
        if event.contains_key("timestamp") && offset.abs() >= TimeDelta::minutes(5) {
            timestamp = timestamp
                .checked_add_signed(offset)
                .ok_or_else(|| fail(StatusCode::BAD_REQUEST, "invalid corrected timestamp"))?;
        }
    }
    if nonempty(&event, "messageId").is_none() {
        event.insert("messageId".into(), json!(Uuid::new_v4().to_string()));
    }
    event.insert("context".into(), Value::Object(context));
    event.insert("timestamp".into(), json!(iso(timestamp)));
    event.insert("receivedAt".into(), json!(received_at));
    event.insert("type".into(), json!(kind));
    Ok(event)
}

pub async fn ready(AxumState(state): AxumState<Arc<State>>) -> StatusCode {
    if state.buffer.ready().await {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

pub async fn sdk(AxumState(state): AxumState<Arc<State>>, headers: HeaderMap) -> Response {
    const ETAG: &str = concat!(
        "\"",
        "33670bcad77d418de3f6d702e0d0f4e85a5c2cf0cfe0200347e9385d51ac8eb3",
        "\""
    );
    if header_value(&headers, "if-none-match") == ETAG {
        return (StatusCode::NOT_MODIFIED, [(header::ETAG, ETAG)]).into_response();
    }
    (
        [
            (header::ETAG, ETAG),
            (header::CONTENT_TYPE, "application/javascript"),
            (header::CACHE_CONTROL, "public, max-age=300"),
        ],
        state.script.clone(),
    )
        .into_response()
}

fn client_ip(peer: IpAddr, headers: &HeaderMap, trusted: &[IpNet]) -> IpAddr {
    let peer = peer.to_canonical();
    let is_trusted = |ip| trusted.iter().any(|network| network.contains(&ip));
    if is_trusted(peer) {
        let forwarded = headers.get_all("x-forwarded-for");
        let mut values = forwarded.iter();
        if let Some(value) = values.next()
            && values.next().is_none()
            && let Ok(forwarded) = value.to_str()
        {
            for hop in forwarded.rsplit(',') {
                let Ok(ip) = hop.trim().parse::<IpAddr>() else {
                    return peer;
                };
                let ip = ip.to_canonical();
                if !is_trusted(ip) {
                    return ip;
                }
            }
        }
    }
    peer
}

pub async fn single(
    AxumState(state): AxumState<Arc<State>>,
    Path(kind): Path<String>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    body: Bytes,
) -> Outcome {
    let source = authenticate(&state, &headers, None, Client::Browser)?;
    let fields = parse(&headers, &body)?;
    let retain_mask = nonempty(&fields, "writeKey") == Some(source.masked_key.as_str());
    let ip = client_ip(peer.ip(), &headers, &state.trusted_proxies);
    let mut event = normalize(fields, &kind, None, &headers, ip, Utc::now())?;
    if retain_mask {
        event.insert("writeKey".into(), json!(source.masked_key));
    }
    publish(&state, source, vec![event]).await?;
    Ok(Json(json!({ "ok": true })))
}

pub async fn segment(
    AxumState(state): AxumState<Arc<State>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    body: Bytes,
) -> Outcome {
    let mut batch: Batch = parse(&headers, &body)?;
    let source = authenticate(&state, &headers, batch.write_key.as_deref(), Client::Server)?;
    let ip = client_ip(peer.ip(), &headers, &state.trusted_proxies);
    let now = Utc::now();
    let mut events = Vec::with_capacity(batch.batch.len());
    for event in std::mem::take(&mut batch.batch) {
        let kind = nonempty(&event, "type").unwrap_or_default().to_owned();
        events.push(normalize(event, &kind, Some(&batch), &headers, ip, now)?);
    }
    let count = events.len();
    publish(&state, source, events).await?;
    Ok(Json(
        json!({ "ok": true, "receivedEvents": count, "okEvents": count }),
    ))
}

async fn publish(
    state: &State,
    source: &Source,
    events: Vec<Fields>,
) -> std::result::Result<(), Rejection> {
    if events.is_empty() {
        return Ok(());
    }
    let unavailable = || fail(StatusCode::SERVICE_UNAVAILABLE, "event buffer unavailable");
    let events_len = events.len();
    let payload = serde_json::to_string(&Record {
        version: 1,
        source: &source.id,
        producer: source.producer.as_deref(),
        events,
    })
    .map_err(|_| fail(StatusCode::INTERNAL_SERVER_ERROR, "could not encode events"))?;
    if payload.len() > MAX_BODY_BYTES {
        return Err(fail(
            StatusCode::PAYLOAD_TOO_LARGE,
            "event batch is too large",
        ));
    }
    let kib = u32::try_from(payload.len().div_ceil(1024).max(1)).unwrap_or(u32::MAX);
    let _slot = state.slots.try_acquire_many(kib).map_err(|_| {
        tracing::warn!(source = %source.id, "too many bytes waiting to be published");
        unavailable()
    })?;
    state.buffer.publish(&source.id, &payload).await.map_err(|error| {
        tracing::error!(source = %source.id, error = format!("{error:#}"), "buffer publish failed");
        unavailable()
    })?;
    tracing::debug!(source = %source.id, producer = source.producer.as_deref().unwrap_or("unknown"), events = events_len, bytes = payload.len(), "published events");
    Ok(())
}

#[test]
fn forwarding_requires_a_trusted_peer_and_uses_the_rightmost_untrusted_hop() {
    let proxy = "10.1.0.2".parse().unwrap();
    let client: IpAddr = "192.0.2.2".parse().unwrap();
    let peer = "::ffff:10.1.0.1".parse().unwrap();
    let trusted = ["10.1.0.0/28".parse().unwrap()];
    let mut headers = HeaderMap::new();
    headers.insert(
        "x-forwarded-for",
        "198.51.100.1, 192.0.2.2, 10.1.0.2".parse().unwrap(),
    );
    assert_eq!(client_ip(peer, &headers, &trusted), client);
    assert_eq!(client_ip(peer, &headers, &[]), peer.to_canonical());
    let direct = "203.0.113.1".parse().unwrap();
    assert_eq!(client_ip(direct, &headers, &trusted), direct);
    headers.append("x-forwarded-for", "198.51.100.2".parse().unwrap());
    assert_eq!(client_ip(proxy, &headers, &trusted), proxy);
    headers.insert("x-forwarded-for", "192.0.2.2, unknown".parse().unwrap());
    assert_eq!(client_ip(proxy, &headers, &trusted), proxy);
    headers.insert("x-forwarded-for", "10.1.0.3".parse().unwrap());
    assert_eq!(client_ip(proxy, &headers, &trusted), proxy);
}
