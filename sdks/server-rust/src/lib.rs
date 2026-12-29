//! Open-Engage server-side Rust SDK (`open-engage-sdk`, CARD-015).
//!
//! Async call-and-await thin client over the ingest endpoints
//! (docs/specs/01-api-contracts.md §4/§5.2, behaviour per
//! docs/specs/05-ui-ux-and-sdks.md §2/§3.4). There is **no offline queue**
//! (queue bound = 0 persisted, 0 buffered): a server caller that needs
//! durability persists its own intent (including the envelope `messageId`)
//! in its own outbox and retries the call; server dedupe makes that safe.
//! Nothing is ever dropped silently: failures surface as typed [`Error`]s.
//!
//! shortcut: server-rust has no offline queue; upgrade only if a server
//! caller needs buffered telemetry (add a bounded in-memory queue behind
//! config, default off).
//!
//! `flush()` and `reset()` therefore exist only for cross-SDK call-shape
//! parity: `flush()` returns an all-zero [`FlushResult`] and performs no
//! network I/O, `reset()` is a no-op. Both are documented no-ops (§3.4).

use chrono::{SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

pub const LIBRARY_NAME: &str = "openengage-server-rust";
pub const LIBRARY_VERSION: &str = "0.1.0";

/// Client-side batch chunk caps (05 §3.4): never above server caps
/// (2,500 items / 512,000 B envelope / 32,768 B per event, 01 §4.9).
const MAX_CHUNK_ITEMS: usize = 250;
const MAX_CHUNK_BYTES: usize = 400_000;
const MAX_EVENT_BYTES: usize = 32_768;

// ---------------------------------------------------------------------------
// Problem Details (01 §2.1) and typed errors
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct FieldError {
    #[serde(default)]
    pub field: String,
    #[serde(default)]
    pub code: String,
    #[serde(default)]
    pub message: String,
}

/// RFC 9457 Problem Details with the Open-Engage extension members (01 §2.1).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct Problem {
    #[serde(rename = "type", default = "default_problem_type")]
    pub type_: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub status: u16,
    #[serde(default)]
    pub detail: String,
    #[serde(default)]
    pub instance: String,
    #[serde(default)]
    pub code: String,
    #[serde(default)]
    pub request_id: String,
    #[serde(default)]
    pub errors: Vec<FieldError>,
}
fn default_problem_type() -> String {
    "about:blank".to_string()
}
impl Problem {
    pub fn synthetic(status: u16, code: &str, title: &str, detail: &str) -> Self {
        Problem {
            type_: format!("https://docs.openengage.dev/problems/{code}"),
            title: title.to_string(),
            status,
            detail: detail.to_string(),
            instance: String::new(),
            code: code.to_string(),
            request_id: String::new(),
            errors: Vec::new(),
        }
    }
}
impl fmt::Display for Problem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({}): {}", self.code, self.status, self.title)
    }
}
impl std::error::Error for Problem {}

#[derive(Debug, thiserror::Error)]
#[allow(clippy::result_large_err)] // Problem is carried by value for ergonomic matching
pub enum Error {
    /// Non-2xx or malformed success response surfaced as typed Problem Details (never retried
    /// except 429 / 408 / 5xx / idempotency_in_progress per the retry matrix).
    #[error(transparent)]
    Problem(#[from] Problem),
    /// Network/timeout failure after retries were exhausted.
    #[error("transport error: {0}")]
    Transport(String),
    /// Consent grants are posted sequentially; on the first failure the
    /// already-recorded grants are reported here (partial application is
    /// explicit, never silent) and later grants are not sent.
    #[error("consent partially applied: {completed_count} of {total} grants recorded before failure: {problem}")]
    ConsentPartial {
        completed: Vec<ConsentRecord>,
        completed_count: usize,
        total: usize,
        problem: Box<Problem>,
    },
}
impl Error {
    fn into_problem(self) -> Problem {
        match self {
            Error::Problem(p) => p,
            Error::Transport(m) => Problem::synthetic(0, "network_error", "Network error", &m),
            Error::ConsentPartial { problem, .. } => *problem,
        }
    }
}

// ---------------------------------------------------------------------------
// Wire results (01 §4.1 ack, §2.4 batch result)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct IngestAck {
    #[serde(default)]
    pub accepted: bool,
    #[serde(default)]
    pub duplicate: bool,
    #[serde(default)]
    pub quarantined: bool,
    #[serde(default)]
    pub event_id: String,
    #[serde(default)]
    pub message_id: Option<String>,
    #[serde(default)]
    pub user_id: String,
    #[serde(default)]
    pub received_at: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct BatchErrorEntry {
    pub index: usize,
    #[serde(rename = "messageId", default)]
    pub message_id: Option<String>,
    #[serde(default)]
    pub field: String,
    #[serde(default)]
    pub code: String,
    #[serde(default)]
    pub message: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct BatchResult {
    #[serde(default)]
    pub request_id: String,
    pub received: usize,
    pub accepted: usize,
    pub duplicates: usize,
    pub rejected: usize,
    #[serde(default)]
    pub errors: Vec<BatchErrorEntry>,
}

/// Result of `flush()`. Server-rust queues nothing, so this is always zero
/// (documented no-op, 05 §3.4).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct FlushResult {
    pub sent: usize,
    pub duplicates: usize,
    pub rejected: usize,
    #[serde(default)]
    pub errors: Vec<BatchErrorEntry>,
}

// ---------------------------------------------------------------------------
// Batch items and consent types
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchKind {
    Identify,
    Track,
    Page,
    Screen,
    Group,
    Alias,
}
impl BatchKind {
    fn as_str(&self) -> &'static str {
        match self {
            BatchKind::Identify => "identify",
            BatchKind::Track => "track",
            BatchKind::Page => "page",
            BatchKind::Screen => "screen",
            BatchKind::Group => "group",
            BatchKind::Alias => "alias",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct BatchItem {
    pub kind: BatchKind,
    pub user_id: Option<String>,
    pub anonymous_id: Option<String>,
    /// Caller-supplied messageId is honored and preserved across retries;
    /// when `None`, a UUIDv7 is generated once per `batch()` call.
    pub message_id: Option<String>,
    pub timestamp: Option<String>,
    pub event: Option<String>,
    pub name: Option<String>,
    pub group_id: Option<String>,
    pub previous_id: Option<String>,
    pub traits: Value,
    pub properties: Value,
    pub context: Value,
    pub integrations: Value,
}
impl BatchItem {
    fn base(kind: BatchKind, user_id: Option<&str>) -> Self {
        BatchItem {
            kind,
            user_id: user_id.map(str::to_string),
            anonymous_id: None,
            message_id: None,
            timestamp: None,
            event: None,
            name: None,
            group_id: None,
            previous_id: None,
            traits: Value::Null,
            properties: Value::Null,
            context: Value::Null,
            integrations: Value::Null,
        }
    }
    pub fn new(kind: BatchKind) -> Self {
        Self::base(kind, None)
    }
    pub fn identify(user_id: &str, traits: Value) -> Self {
        let mut i = Self::base(BatchKind::Identify, Some(user_id));
        i.traits = traits;
        i
    }
    pub fn track(user_id: &str, event: &str, properties: Value) -> Self {
        let mut i = Self::base(BatchKind::Track, Some(user_id));
        i.event = Some(event.to_string());
        i.properties = properties;
        i
    }
    pub fn page(user_id: &str, name: Option<&str>, properties: Value) -> Self {
        let mut i = Self::base(BatchKind::Page, Some(user_id));
        i.name = name.map(str::to_string);
        i.properties = properties;
        i
    }
    pub fn screen(user_id: &str, name: Option<&str>, properties: Value) -> Self {
        let mut i = Self::base(BatchKind::Screen, Some(user_id));
        i.name = name.map(str::to_string);
        i.properties = properties;
        i
    }
    pub fn group(user_id: &str, group_id: &str, traits: Value) -> Self {
        let mut i = Self::base(BatchKind::Group, Some(user_id));
        i.group_id = Some(group_id.to_string());
        i.traits = traits;
        i
    }
    /// `previous_id → new_id` (user_id carries new_id on the wire, 01 §4.7).
    pub fn alias(previous_id: &str, new_id: &str) -> Self {
        let mut i = Self::base(BatchKind::Alias, Some(new_id));
        i.previous_id = Some(previous_id.to_string());
        i
    }
    pub fn with_message_id(mut self, message_id: &str) -> Self {
        self.message_id = Some(message_id.to_string());
        self
    }
    pub fn with_anonymous_id(mut self, anonymous_id: &str) -> Self {
        self.anonymous_id = Some(anonymous_id.to_string());
        self
    }
    pub fn with_timestamp(mut self, timestamp: &str) -> Self {
        self.timestamp = Some(timestamp.to_string());
        self
    }
    pub fn with_context(mut self, context: Value) -> Self {
        self.context = context;
        self
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConsentGrant {
    pub channel: String,
    pub purpose: String,
    pub status: String,
}
impl ConsentGrant {
    pub fn new(channel: &str, purpose: &str, status: &str) -> Self {
        ConsentGrant {
            channel: channel.to_string(),
            purpose: purpose.to_string(),
            status: status.to_string(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ConsentInput {
    pub grants: Vec<ConsentGrant>,
}
impl From<Vec<ConsentGrant>> for ConsentInput {
    fn from(grants: Vec<ConsentGrant>) -> Self {
        ConsentInput { grants }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct ConsentRecord {
    #[serde(default)]
    pub consent_id: String,
    #[serde(default)]
    pub user_id: String,
    #[serde(default)]
    pub channel: String,
    #[serde(default)]
    pub purpose: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default)]
    pub occurred_at: Option<String>,
    #[serde(default)]
    pub recorded_at: String,
}

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------

/// Configuration for [`Client`]. Field names follow 05 §2.10 (`api_host`,
/// `write_key`); `base_url` is accepted as an alias for `api_host` and wins
/// when set, so `ClientConfig { base_url, write_key, max_retries, .. }`
/// literals also compile.
#[derive(Debug, Clone, PartialEq)]
pub struct ClientConfig {
    pub api_host: String,
    pub base_url: Option<String>,
    pub write_key: String,
    /// Retries after the first attempt (default 3, 05 §2.6).
    pub max_retries: u32,
    pub request_timeout: Duration,
}
impl Default for ClientConfig {
    fn default() -> Self {
        ClientConfig {
            api_host: "http://localhost:8080".to_string(),
            base_url: None,
            write_key: String::new(),
            max_retries: 3,
            request_timeout: Duration::from_secs(10),
        }
    }
}
impl ClientConfig {
    pub fn new(write_key: impl Into<String>) -> Self {
        ClientConfig {
            write_key: write_key.into(),
            ..ClientConfig::default()
        }
    }
    pub fn with_api_host(mut self, api_host: &str) -> Self {
        self.api_host = api_host.to_string();
        self
    }
    pub fn with_max_retries(mut self, max_retries: u32) -> Self {
        self.max_retries = max_retries;
        self
    }
}

// ---------------------------------------------------------------------------
// Client
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub struct Client {
    inner: Arc<Inner>,
}
struct Inner {
    api_host: String,
    write_key: String,
    max_retries: u32,
    http: reqwest::Client,
}

#[derive(Clone, Copy, PartialEq)]
enum Auth {
    WriteKey,
    Bearer,
}

impl Client {
    /// Build a client. Cheap and independent per instance (05 §2.2).
    pub fn new(config: ClientConfig) -> Self {
        Self::try_new(config).unwrap_or_else(|_| Client {
            inner: Arc::new(Inner {
                api_host: "http://localhost:8080".to_string(),
                write_key: String::new(),
                max_retries: 3,
                http: reqwest::Client::new(),
            }),
        })
    }
    #[allow(clippy::result_large_err)]
    pub fn try_new(config: ClientConfig) -> Result<Self, Error> {
        let host = config
            .base_url
            .clone()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| config.api_host.clone());
        let host = host.trim_end_matches('/').to_string();
        let http = reqwest::Client::builder()
            .timeout(config.request_timeout)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| Error::Transport(e.to_string()))?;
        Ok(Client {
            inner: Arc::new(Inner {
                api_host: host,
                write_key: config.write_key.clone(),
                max_retries: config.max_retries,
                http,
            }),
        })
    }

    #[allow(clippy::result_large_err)]
    pub async fn identify(&self, user_id: &str, traits: Value) -> Result<IngestAck, Error> {
        self.single(&BatchItem::identify(user_id, traits)).await
    }
    #[allow(clippy::result_large_err)]
    pub async fn track(
        &self,
        user_id: &str,
        event: &str,
        properties: Value,
    ) -> Result<IngestAck, Error> {
        self.single(&BatchItem::track(user_id, event, properties))
            .await
    }
    #[allow(clippy::result_large_err)]
    pub async fn page(
        &self,
        user_id: &str,
        name: Option<&str>,
        properties: Value,
    ) -> Result<IngestAck, Error> {
        self.single(&BatchItem::page(user_id, name, properties))
            .await
    }
    #[allow(clippy::result_large_err)]
    pub async fn screen(
        &self,
        user_id: &str,
        name: Option<&str>,
        properties: Value,
    ) -> Result<IngestAck, Error> {
        self.single(&BatchItem::screen(user_id, name, properties))
            .await
    }
    #[allow(clippy::result_large_err)]
    pub async fn group(
        &self,
        user_id: &str,
        group_id: &str,
        traits: Value,
    ) -> Result<IngestAck, Error> {
        self.single(&BatchItem::group(user_id, group_id, traits))
            .await
    }
    /// Alias with previous-first argument order on all four SDKs (05 §2.1):
    /// `alias(previous_id, new_id)`; the wire carries `userId = new_id`.
    #[allow(clippy::result_large_err)]
    pub async fn alias(&self, previous_id: &str, new_id: &str) -> Result<IngestAck, Error> {
        self.single(&BatchItem::alias(previous_id, new_id)).await
    }

    #[allow(clippy::result_large_err)]
    async fn single(&self, item: &BatchItem) -> Result<IngestAck, Error> {
        let message_id = item
            .message_id
            .clone()
            .unwrap_or_else(|| Uuid::now_v7().to_string());
        let body = build_item_value(item, &message_id);
        let path = format!("/v1/{}", item.kind.as_str());
        let value = self.send_json(&path, body, Auth::WriteKey).await?;
        Ok(parse_ack(
            &value,
            &message_id,
            item.user_id.as_deref().unwrap_or(""),
        ))
    }

    /// Send a batch, chunking internally to ≤250 items / ≤400,000 B (and never
    /// above server caps). A single item over 32,768 B is not sent: it is
    /// reported as a per-record `payload_too_large` error at its original
    /// index and its batch mates still succeed (SDK-069). Per-record errors
    /// from 202 responses are re-based to the caller's original indexes.
    #[allow(clippy::result_large_err)]
    pub async fn batch(&self, events: Vec<BatchItem>) -> Result<BatchResult, Error> {
        if events.is_empty() {
            return Ok(BatchResult::default());
        }
        // messageIds generated once per call, reused across chunk retries.
        let mut values: Vec<Value> = Vec::with_capacity(events.len());
        for item in &events {
            let id = item
                .message_id
                .clone()
                .unwrap_or_else(|| Uuid::now_v7().to_string());
            values.push(build_item_value(item, &id));
        }
        let mut merged = BatchResult {
            request_id: String::new(),
            received: events.len(),
            accepted: 0,
            duplicates: 0,
            rejected: 0,
            errors: Vec::new(),
        };
        let mut sendable: Vec<(usize, Value, usize)> = Vec::new(); // (orig index, value, bytes)
        for (idx, v) in values.iter().enumerate() {
            let bytes = serde_json::to_string(v)
                .map(|s| s.len())
                .unwrap_or(usize::MAX);
            if bytes > MAX_EVENT_BYTES {
                merged.rejected += 1;
                merged.errors.push(BatchErrorEntry {
                    index: idx,
                    message_id: events[idx].message_id.clone(),
                    field: String::new(),
                    code: "payload_too_large".to_string(),
                    message: format!("event exceeds {MAX_EVENT_BYTES} bytes"),
                });
            } else {
                sendable.push((idx, v.clone(), bytes));
            }
        }
        let mut chunks: Vec<Vec<(usize, Value, usize)>> = Vec::new();
        let mut cur: Vec<(usize, Value, usize)> = Vec::new();
        let mut cur_bytes = 12usize; // {"batch":[]}
        for entry in sendable {
            let extra = entry.2 + if cur.is_empty() { 0 } else { 1 };
            if !cur.is_empty()
                && (cur.len() >= MAX_CHUNK_ITEMS || cur_bytes + extra > MAX_CHUNK_BYTES)
            {
                chunks.push(std::mem::take(&mut cur));
                cur_bytes = 12;
            }
            cur_bytes += entry.2 + if cur.is_empty() { 0 } else { 1 };
            cur.push(entry);
        }
        if !cur.is_empty() {
            chunks.push(cur);
        }
        let mut request_ids: Vec<String> = Vec::new();
        for chunk in &chunks {
            let body =
                json!({ "batch": chunk.iter().map(|(_, v, _)| v.clone()).collect::<Vec<_>>() });
            let value = self.send_json("/v1/batch", body, Auth::WriteKey).await?;
            let part = serde_json::from_value::<BatchResult>(value)
                .ok()
                .filter(|part| {
                    part.received == chunk.len()
                        && part
                            .accepted
                            .checked_add(part.duplicates)
                            .and_then(|n| n.checked_add(part.rejected))
                            == Some(chunk.len())
                })
                .ok_or_else(|| {
                    Error::Problem(Problem::synthetic(
                        0,
                        "invalid_response",
                        "Invalid batch receipt",
                        "Batch counts do not account for the submitted items",
                    ))
                })?;
            if !part.request_id.is_empty() {
                request_ids.push(part.request_id.clone());
            }
            merged.accepted += part.accepted;
            merged.duplicates += part.duplicates;
            merged.rejected += part.rejected;
            for mut e in part.errors {
                if e.index < chunk.len() {
                    e.index = chunk[e.index].0;
                }
                merged.errors.push(e);
            }
        }
        merged.request_id = request_ids.join(",");
        Ok(merged)
    }

    /// Record consent grants sequentially in list order (Bearer auth, 01 §6.10).
    /// Stops at the first failure and returns [`Error::ConsentPartial`]
    /// reporting the grants already recorded; later grants are not sent.
    #[allow(clippy::result_large_err)]
    pub async fn consent(
        &self,
        user_id: &str,
        input: ConsentInput,
    ) -> Result<Vec<ConsentRecord>, Error> {
        let total = input.grants.len();
        let mut completed: Vec<ConsentRecord> = Vec::new();
        for grant in &input.grants {
            let body = json!({
                "channel": grant.channel,
                "purpose": grant.purpose,
                "status": grant.status,
            });
            let path = format!("/v1/profiles/{}/consents", user_id);
            match self.send_json(&path, body, Auth::Bearer).await {
                Ok(value) => {
                    completed.push(serde_json::from_value(value).unwrap_or_default());
                }
                Err(err) => {
                    let completed_count = completed.len();
                    return Err(Error::ConsentPartial {
                        completed,
                        completed_count,
                        total,
                        problem: Box::new(err.into_problem()),
                    });
                }
            }
        }
        Ok(completed)
    }

    /// Register a push device token for a profile (X2).
    #[allow(clippy::result_large_err)]
    pub async fn register_device(
        &self,
        user_id: &str,
        token: &str,
        platform: &str,
        provider: Option<&str>,
        locale: Option<&str>,
    ) -> Result<Value, Error> {
        self.send_json(
            "/v1/devices",
            json!({
                "user_id": user_id,
                "token": token,
                "platform": platform,
                "provider": provider,
                "locale": locale,
            }),
            Auth::Bearer,
        )
        .await
    }

    /// Invalidate a device registration by raw token (X2).
    #[allow(clippy::result_large_err)]
    pub async fn unregister_device(&self, user_id: &str, token: &str) -> Result<Value, Error> {
        self.send_json(
            "/v1/devices/unregister",
            json!({"user_id": user_id, "token": token}),
            Auth::Bearer,
        )
        .await
    }

    /// Invalidate a device by id (X2).
    #[allow(clippy::result_large_err)]
    pub async fn delete_device(
        &self,
        device_id: &str,
        user_id: Option<&str>,
    ) -> Result<Value, Error> {
        let body = match user_id {
            Some(uid) => json!({"user_id": uid}),
            None => json!({}),
        };
        self.send_request(
            "DELETE",
            &format!("/v1/devices/{device_id}"),
            Some(body),
            Auth::Bearer,
        )
        .await
    }

    /// List pending in-app messages for a profile (X2).
    #[allow(clippy::result_large_err)]
    pub async fn list_in_app_messages(
        &self,
        user_id: &str,
        limit: Option<u32>,
    ) -> Result<Value, Error> {
        let path = match limit {
            Some(n) => format!("/v1/in-app/messages?user_id={user_id}&limit={n}"),
            None => format!("/v1/in-app/messages?user_id={user_id}"),
        };
        self.send_request("GET", &path, None, Auth::Bearer).await
    }

    /// Mark an in-app message read (or another status) for a profile (X2).
    #[allow(clippy::result_large_err)]
    pub async fn mark_in_app_read(
        &self,
        message_id: &str,
        user_id: &str,
        status: &str,
    ) -> Result<Value, Error> {
        self.send_json(
            &format!("/v1/in-app/messages/{message_id}/read"),
            json!({"user_id": user_id, "status": status}),
            Auth::Bearer,
        )
        .await
    }

    /// Record a consent-aware engagement event (delivered/opened/clicked/
    /// tapped/converted) with server deduplication (X2/X3).
    #[allow(clippy::result_large_err)]
    pub async fn track_engagement(&self, body: Value) -> Result<Value, Error> {
        self.send_json("/v1/engagement", body, Auth::Bearer).await
    }

    /// Engagement counts over the trailing window (X3).
    #[allow(clippy::result_large_err)]
    pub async fn engagement_summary(&self, days: Option<u32>) -> Result<Value, Error> {
        let path = match days {
            Some(n) => format!("/v1/engagement/summary?days={n}"),
            None => "/v1/engagement/summary".to_string(),
        };
        self.send_request("GET", &path, None, Auth::Bearer).await
    }

    /// Documented no-op (05 §3.4): server-rust queues nothing, so there is
    /// never anything to flush. Returns all-zero result, performs no I/O.
    pub async fn flush(&self) -> FlushResult {
        FlushResult::default()
    }

    /// Documented no-op (05 §3.4): the client is stateless.
    pub async fn reset(&self) {}

    #[allow(clippy::result_large_err)]
    async fn send_json(&self, path: &str, body: Value, auth: Auth) -> Result<Value, Error> {
        self.send_request("POST", path, Some(body), auth).await
    }

    #[allow(clippy::result_large_err)]
    async fn send_request(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
        auth: Auth,
    ) -> Result<Value, Error> {
        let url = format!("{}{}", self.inner.api_host, path);
        let mut last_err: Option<Error> = None;
        for attempt in 0..=self.inner.max_retries {
            let mut req = self.inner.http.request(
                reqwest::Method::from_bytes(method.as_bytes()).unwrap_or(reqwest::Method::POST),
                &url,
            );
            if let Some(body) = &body {
                req = req.json(body);
            }
            req = match auth {
                Auth::WriteKey => req.header("X-Write-Key", &self.inner.write_key),
                Auth::Bearer => {
                    req.header("Authorization", format!("Bearer {}", self.inner.write_key))
                }
            };
            let resp = match req.send().await {
                Ok(r) => r,
                Err(e) => {
                    last_err = Some(Error::Transport(e.to_string()));
                    if attempt < self.inner.max_retries {
                        sleep(backoff_delay(attempt)).await;
                        continue;
                    }
                    break;
                }
            };
            let status = resp.status().as_u16();
            let retry_after = resp
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            let request_id = resp
                .headers()
                .get("x-request-id")
                .and_then(|v| v.to_str().ok())
                .map(str::to_string)
                .unwrap_or_default();
            let text = match resp.text().await {
                Ok(t) => t,
                Err(e) => {
                    last_err = Some(Error::Transport(e.to_string()));
                    if attempt < self.inner.max_retries {
                        sleep(backoff_delay(attempt)).await;
                        continue;
                    }
                    break;
                }
            };
            if (200..300).contains(&status) {
                if text.trim().is_empty() {
                    return Ok(Value::Object(Map::new()));
                }
                return match serde_json::from_str::<Value>(&text) {
                    Ok(v) => Ok(v),
                    Err(_) => Err(Error::Problem(Problem::synthetic(
                        status,
                        "invalid_response",
                        "Invalid response",
                        "Server returned a non-JSON success body",
                    ))),
                };
            }
            let problem = parse_problem(&text, status, &request_id);
            let can_retry = attempt < self.inner.max_retries;
            if status == 429 && can_retry {
                let secs = retry_after
                    .as_deref()
                    .and_then(parse_retry_after_secs)
                    .unwrap_or(1)
                    .clamp(1, 3600);
                sleep(Duration::from_secs(secs)).await;
                continue;
            }
            if status == 409 && problem.code == "idempotency_in_progress" && can_retry {
                sleep(Duration::from_secs(1)).await;
                continue;
            }
            if (status == 408 || status >= 500) && can_retry {
                sleep(backoff_delay(attempt)).await;
                continue;
            }
            return Err(Error::Problem(problem));
        }
        Err(last_err.unwrap_or_else(|| Error::Transport("request failed".to_string())))
    }
}

async fn sleep(d: Duration) {
    tokio::time::sleep(d).await;
}

/// `min(60000, 1000 * 2^attempt)` ms + uniform 0–200 ms jitter (05 §2.6).
fn backoff_delay(attempt: u32) -> Duration {
    let base = 1000u64
        .checked_shl(attempt)
        .filter(|v| *v <= 60_000)
        .unwrap_or(60_000)
        .min(60_000);
    let jitter = (Uuid::new_v4().as_u128() % 201) as u64;
    Duration::from_millis(base + jitter)
}

fn parse_retry_after_secs(value: &str) -> Option<u64> {
    if let Ok(secs) = value.trim().parse::<u64>() {
        return Some(secs);
    }
    let when = chrono::DateTime::parse_from_rfc2822(value.trim()).ok()?;
    let now = Utc::now();
    let diff = when.signed_duration_since(now);
    let secs = diff.num_seconds();
    Some(if secs < 0 { 0 } else { secs as u64 })
}

fn code_for_status(status: u16) -> &'static str {
    match status {
        400 => "invalid_payload",
        401 => "invalid_api_key",
        403 => "insufficient_scope",
        404 => "not_found",
        408 => "timeout",
        409 => "conflict",
        410 => "user_erased",
        413 => "payload_too_large",
        415 => "unsupported_media_type",
        422 => "invalid_payload",
        429 => "rate_limited",
        500..=599 => "internal_error",
        _ => "error",
    }
}

fn parse_problem(text: &str, status: u16, request_id: &str) -> Problem {
    if let Ok(mut p) = serde_json::from_str::<Problem>(text) {
        if p.status == 0 {
            p.status = status;
        }
        if p.title.is_empty() {
            p.title = format!("HTTP {status}");
        }
        if p.code.is_empty() {
            p.code = code_for_status(status).to_string();
        }
        if p.request_id.is_empty() {
            p.request_id = request_id.to_string();
        }
        if p.type_.is_empty() {
            p.type_ = default_problem_type();
        }
        return p;
    }
    Problem {
        type_: format!(
            "https://docs.openengage.dev/problems/{}",
            code_for_status(status)
        ),
        title: format!("HTTP {status}"),
        status,
        detail: String::new(),
        instance: String::new(),
        code: code_for_status(status).to_string(),
        request_id: request_id.to_string(),
        errors: Vec::new(),
    }
}

fn parse_ack(value: &Value, fallback_message_id: &str, fallback_user_id: &str) -> IngestAck {
    let mut ack: IngestAck = serde_json::from_value(value.clone()).unwrap_or_default();
    if ack.message_id.is_none() {
        ack.message_id = Some(fallback_message_id.to_string());
    }
    if ack.user_id.is_empty() {
        ack.user_id = fallback_user_id.to_string();
    }
    if ack.event_id.is_empty() && !ack.accepted && !ack.duplicate {
        // Tolerate ack bodies that omit convenience fields; accepted stays as sent.
    }
    ack
}

fn now_timestamp() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true)
}

fn context_value(caller: &Value) -> Value {
    let mut map = Map::new();
    if let Value::Object(caller_map) = caller {
        for (k, v) in caller_map {
            map.insert(k.clone(), v.clone());
        }
    }
    map.insert(
        "library".to_string(),
        json!({ "name": LIBRARY_NAME, "version": LIBRARY_VERSION }),
    );
    Value::Object(map)
}

fn object_or_empty(v: &Value) -> Value {
    if v.is_object() {
        v.clone()
    } else {
        json!({})
    }
}

fn build_item_value(item: &BatchItem, message_id: &str) -> Value {
    let mut m = Map::new();
    m.insert("type".to_string(), json!(item.kind.as_str()));
    if let Some(u) = &item.user_id {
        if !u.is_empty() {
            m.insert("userId".to_string(), json!(u));
        }
    }
    if let Some(a) = &item.anonymous_id {
        if !a.is_empty() {
            m.insert("anonymousId".to_string(), json!(a));
        }
    }
    m.insert("messageId".to_string(), json!(message_id));
    let ts = item.timestamp.clone().unwrap_or_else(now_timestamp);
    m.insert("timestamp".to_string(), json!(ts));
    m.insert("context".to_string(), context_value(&item.context));
    if item.integrations.is_object() {
        if let Value::Object(im) = &item.integrations {
            if !im.is_empty() {
                m.insert("integrations".to_string(), item.integrations.clone());
            }
        }
    }
    match item.kind {
        BatchKind::Identify => {
            m.insert("traits".to_string(), object_or_empty(&item.traits));
        }
        BatchKind::Track => {
            if let Some(e) = &item.event {
                m.insert("event".to_string(), json!(e));
            }
            m.insert("properties".to_string(), object_or_empty(&item.properties));
        }
        BatchKind::Page | BatchKind::Screen => {
            if let Some(n) = &item.name {
                m.insert("name".to_string(), json!(n));
            }
            m.insert("properties".to_string(), object_or_empty(&item.properties));
        }
        BatchKind::Group => {
            if let Some(g) = &item.group_id {
                m.insert("groupId".to_string(), json!(g));
            }
            m.insert("traits".to_string(), object_or_empty(&item.traits));
        }
        BatchKind::Alias => {
            if let Some(p) = &item.previous_id {
                m.insert("previousId".to_string(), json!(p));
            }
        }
    }
    Value::Object(m)
}
