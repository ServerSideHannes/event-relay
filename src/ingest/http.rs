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
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use uuid::Uuid;

use super::MAX_BODY_BYTES;
use crate::{Event as Fields, header_value, text as nonempty, wal::Wal};

pub struct State {
    pub sources: Vec<Source>,
    pub script: Bytes,
    pub etag: String,
    pub wal: Wal,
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
}

pub struct Source {
    id: String,
    key: [u8; 32],
    record_prefix: String,
    masked_key: String,
    client: Client,
}

impl Source {
    pub fn load(config: &str) -> Result<Vec<Self>> {
        let configs: Vec<SourceConfig> = serde_json::from_str(config)?;
        ensure!(!configs.is_empty(), "at least one source is required");
        let mut sources: Vec<Source> = Vec::new();
        for SourceConfig { id, key, client } in configs {
            ensure!(!id.is_empty() && !key.is_empty(), "empty source ID or write key");
            let masked_key = match key.split_once(':') {
                Some((prefix, secret)) if !secret.is_empty() => format!("{prefix}:***"),
                _ => "***".to_owned(),
            };
            let key = hash(&key);
            ensure!(!sources.iter().any(|source| source.key == key), "duplicate write key");
            let record_prefix = format!(r#"{{"version":1,"source":{},"events":["#, json!(id));
            sources.push(Self { id, key, record_prefix, masked_key, client });
        }
        Ok(sources)
    }
}

fn hash(key: &str) -> [u8; 32] {
    Sha256::digest(key.as_bytes()).into()
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Batch {
    batch: Vec<Fields>,
    sent_at: Option<String>,
    write_key: Option<String>,
    context: Option<Fields>,
}

type Rejection = (StatusCode, Json<Value>);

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
) -> Result<&'a Source, Rejection> {
    let lookup = || {
        let decoded;
        let key = if let Some(auth) = headers.get(header::AUTHORIZATION) {
            let (scheme, key) = auth.to_str().ok()?.split_once(' ')?;
            if scheme.eq_ignore_ascii_case("Basic") {
                decoded = STANDARD.decode(key).ok()?;
                std::str::from_utf8(&decoded).ok()?.strip_suffix(':')?
            } else if scheme.eq_ignore_ascii_case("Bearer") {
                key
            } else {
                return None;
            }
        } else if let Some(key) = headers.get("x-write-key") {
            key.to_str().ok()?
        } else {
            body_key?
        };
        let key = hash(key);
        state
            .sources
            .iter()
            .find(|source| bool::from(source.key.ct_eq(&key)) && source.client == client)
    };
    lookup().ok_or_else(|| fail(StatusCode::UNAUTHORIZED, "invalid write key"))
}

fn parse<T: serde::de::DeserializeOwned>(headers: &HeaderMap, body: &[u8]) -> Result<T, Rejection> {
    let mime =
        header_value(headers, header::CONTENT_TYPE.as_str()).split(';').next().unwrap_or("").trim();
    if !matches!(mime, "application/json" | "text/plain") {
        return Err(fail(StatusCode::UNSUPPORTED_MEDIA_TYPE, "expected JSON"));
    }
    serde_json::from_slice(body).map_err(|_| fail(StatusCode::BAD_REQUEST, "invalid event JSON"))
}

fn iso(time: DateTime<Utc>) -> String {
    time.to_rfc3339_opts(SecondsFormat::Micros, true)
}

fn normalize(
    mut event: Fields,
    batch: &Batch,
    source: &Source,
    headers: &HeaderMap,
    ip: Option<&str>,
    now: DateTime<Utc>,
    received: &str,
) -> Result<Fields, Rejection> {
    match nonempty(&event, "type") {
        Some("track") if nonempty(&event, "event").is_some_and(|s| s.len() <= 128) => (),
        Some("page" | "identify" | "group") => (),
        _ => return Err(fail(StatusCode::BAD_REQUEST, "unsupported event type or name")),
    }
    let mut context = crate::take_object(&mut event, "context");
    if let Some(defaults) = &batch.context {
        for (key, value) in defaults {
            context.entry(key.as_str()).or_insert_with(|| value.clone());
        }
    }
    context.remove("headers");
    if source.client == Client::Server || nonempty(&event, "writeKey") != Some(&source.masked_key) {
        event.remove("writeKey");
    }
    event.remove("requestIp");
    if let Some(ip) = ip {
        event.insert("requestIp".into(), ip.into());
    }
    if source.client == Client::Browser {
        context.remove("ip");
        if let Some(ip) = ip {
            context.insert("ip".into(), ip.into());
        }
        context.entry("userAgent").or_insert_with(|| header_value(headers, "user-agent").into());
        let language = header_value(headers, "accept-language");
        context
            .entry("locale")
            .or_insert_with(|| language.split(',').next().unwrap_or("").trim().into());
    }
    let parse_time = |s: &str, error| {
        DateTime::parse_from_rfc3339(s)
            .map(|t| t.to_utc())
            .map_err(|_| fail(StatusCode::BAD_REQUEST, error))
    };
    let provided = nonempty(&event, "timestamp");
    let mut timestamp =
        provided.map(|s| parse_time(s, "invalid timestamp")).transpose()?.unwrap_or(now);
    if source.client == Client::Server
        && let Some(sent) = nonempty(&event, "sentAt").or(batch.sent_at.as_deref())
    {
        let offset = now - parse_time(sent, "invalid sentAt")?;
        if provided.is_some() && offset.abs() >= TimeDelta::minutes(5) {
            timestamp = timestamp
                .checked_add_signed(offset)
                .ok_or_else(|| fail(StatusCode::BAD_REQUEST, "invalid corrected timestamp"))?;
        }
        event.insert("sentAt".into(), sent.into());
    }
    if nonempty(&event, "messageId").is_none() {
        event.insert("messageId".into(), Uuid::new_v4().to_string().into());
    }
    event.insert("context".into(), Value::Object(context));
    let timestamp = if timestamp == now { received.to_owned() } else { iso(timestamp) };
    event.insert("timestamp".into(), timestamp.into());
    event.insert("receivedAt".into(), received.into());
    Ok(event)
}

pub async fn ready(AxumState(state): AxumState<Arc<State>>) -> StatusCode {
    if state.wal.ready() { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE }
}

pub async fn metrics(AxumState(state): AxumState<Arc<State>>) -> Result<String, StatusCode> {
    state.wal.metrics().map_err(|error| {
        tracing::error!(error = format!("{error:#}"), "cannot read delivery metrics");
        StatusCode::INTERNAL_SERVER_ERROR
    })
}

pub async fn sdk(AxumState(state): AxumState<Arc<State>>, headers: HeaderMap) -> Response {
    let etag = state.etag.as_str();
    if header_value(&headers, "if-none-match") == etag {
        return (StatusCode::NOT_MODIFIED, [(header::ETAG, etag)]).into_response();
    }
    let headers = [
        (header::ETAG, etag),
        (header::CONTENT_TYPE, "application/javascript"),
        (header::CACHE_CONTROL, "public, max-age=300"),
    ];
    (headers, state.script.clone()).into_response()
}

fn client_ip(peer: IpAddr, headers: &HeaderMap, trusted: &[IpNet]) -> IpAddr {
    let peer = peer.to_canonical();
    let is_trusted = |ip| trusted.iter().any(|network| network.contains(&ip));
    let mut values = headers.get_all("x-forwarded-for").iter();
    if is_trusted(peer)
        && let Some(value) = values.next()
        && values.next().is_none()
        && let Ok(forwarded) = value.to_str()
    {
        for hop in forwarded.rsplit(',') {
            let Ok(ip) = hop.trim().parse::<IpAddr>() else { return peer };
            if !is_trusted(ip.to_canonical()) {
                return ip.to_canonical();
            }
        }
    }
    peer
}

pub async fn ingest(
    AxumState(state): AxumState<Arc<State>>,
    kind: Option<Path<String>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, Rejection> {
    let (source, mut batch) = if let Some(Path(kind)) = kind {
        let source = authenticate(&state, &headers, None, Client::Browser)?;
        let mut event: Fields = parse(&headers, &body)?;
        event.insert("type".into(), kind.into());
        (source, Batch { batch: vec![event], ..Batch::default() })
    } else {
        let batch: Batch = parse(&headers, &body)?;
        let source = authenticate(&state, &headers, batch.write_key.as_deref(), Client::Server)?;
        (source, batch)
    };
    let events_len = batch.batch.len();
    let response = || match source.client {
        Client::Browser => {
            ([(header::CONTENT_TYPE, "application/json")], r#"{"ok":true}"#).into_response()
        }
        Client::Server => {
            Json(json!({"ok":true,"receivedEvents":events_len,"okEvents":events_len}))
                .into_response()
        }
    };
    if events_len == 0 {
        return Ok(response());
    }
    let ip = client_ip(peer.ip(), &headers, &state.trusted_proxies);
    let ip = match (header_value(&headers, "x-ip-policy"), ip) {
        ("remove", _) | ("stripLastOctet", IpAddr::V6(_)) => None,
        ("stripLastOctet", IpAddr::V4(ip)) => {
            let [a, b, c, _] = ip.octets();
            Some(format!("{a}.{b}.{c}.0"))
        }
        _ => Some(ip.to_string()),
    };
    let now = Utc::now();
    let received = iso(now);
    let mut payload = Vec::with_capacity((events_len * 512).min(MAX_BODY_BYTES));
    payload.extend_from_slice(source.record_prefix.as_bytes());
    for (i, event) in std::mem::take(&mut batch.batch).into_iter().enumerate() {
        let event = normalize(event, &batch, source, &headers, ip.as_deref(), now, &received)?;
        if i > 0 {
            payload.push(b',');
        }
        serde_json::to_writer(&mut payload, &event)
            .map_err(|_| fail(StatusCode::INTERNAL_SERVER_ERROR, "could not encode events"))?;
        if payload.len() + 2 > MAX_BODY_BYTES {
            return Err(fail(StatusCode::PAYLOAD_TOO_LARGE, "event batch is too large"));
        }
    }
    payload.extend_from_slice(b"]}");
    let bytes = payload.len();
    state.wal.publish(payload).await.map_err(|error| {
        tracing::error!(source = %source.id, error = format!("{error:#}"), "write-ahead log append failed");
        fail(StatusCode::SERVICE_UNAVAILABLE, "event log unavailable")
    })?;
    tracing::debug!(source = %source.id, events = events_len, bytes, "published events");
    Ok(response())
}

#[test]
fn forwarding_requires_a_trusted_peer_and_uses_the_rightmost_untrusted_hop() {
    let proxy = "10.1.0.2".parse().unwrap();
    let client: IpAddr = "192.0.2.2".parse().unwrap();
    let peer = "::ffff:10.1.0.1".parse().unwrap();
    let trusted = ["10.1.0.0/28".parse().unwrap()];
    let mut headers = HeaderMap::new();
    headers.insert("x-forwarded-for", "198.51.100.1, 192.0.2.2, 10.1.0.2".parse().unwrap());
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
