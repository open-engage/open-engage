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

mod receipt;
mod retry;

pub use receipt::{
    validate_batch_receipt, ReceiptItemResult, ReceiptItemStatus, ReceiptVersion, ValidatedReceipt,
    DUPLICATE_EVENT, IDENTITY_QUARANTINED, RECEIPT_VERSION_HEADER, RECEIPT_VERSION_V2,
};
pub use retry::{
    RetryBudget, RetryDecision, DEFAULT_DEDUPE_WINDOW, DEFAULT_SAFETY_MARGIN,
    DEFAULT_UNATTEMPTED_TTL,
};

use chrono::{SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;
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
    #[error(
        "consent partially applied: {completed_count} of {total} grants recorded before failure: {problem}"
    )]
    ConsentPartial {
        completed: Vec<ConsentRecord>,
        completed_count: usize,
        total: usize,
        problem: Box<Problem>,
    },
    /// A multi-chunk batch confirmed some rows and then hit a chunk problem.
    /// Confirmed rows are final; ambiguous rows keep their original IDs for a
    /// same-ID retry; unattempted rows were never sent.
    #[error("batch partially confirmed: {0}")]
    BatchPartial(Box<BatchOutcome>),
}
impl Error {
    fn into_problem(self) -> Problem {
        match self {
            Error::Problem(p) => p,
            Error::Transport(m) => Problem::synthetic(0, "network_error", "Network error", &m),
            Error::ConsentPartial { problem, .. } => *problem,
            Error::BatchPartial(outcome) => outcome.problem.unwrap_or_else(|| {
                Problem::synthetic(0, "invalid_response", "Batch partial", "batch partial")
            }),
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
    /// Field errors carried by a `202` strict-schema or quarantine ack.
    #[serde(default)]
    pub errors: Vec<FieldError>,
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

/// A terminal, receipt-confirmed item outcome at its original batch index.
#[derive(Debug, Clone, PartialEq)]
pub struct BatchItemReceipt {
    pub index: usize,
    pub message_id: String,
    pub status: ReceiptItemStatus,
    /// `identity_quarantined` for accepted-with-warning, `duplicate_event`
    /// for duplicates, the error code for rejections (e.g. `id_conflict`).
    pub code: Option<String>,
    /// Chunk that produced the receipt; `None` for a client-side rejection
    /// such as `payload_too_large` before any request.
    pub chunk: Option<usize>,
}

/// An item whose outcome is not confirmed; the original `message_id` must be
/// reused if the caller retries it from its own outbox.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchUnresolvedItem {
    pub index: usize,
    pub message_id: String,
    pub chunk: usize,
}

/// Per-item result of a multi-chunk batch. Confirmed rows are terminal;
/// ambiguous rows were sent (or may have been) but the outcome is unknown;
/// unattempted rows were never sent after an earlier chunk failed.
#[derive(Debug, Clone, PartialEq)]
pub struct BatchOutcome {
    pub confirmed: Vec<BatchItemReceipt>,
    pub ambiguous: Vec<BatchUnresolvedItem>,
    pub unattempted: Vec<BatchUnresolvedItem>,
    /// Counts and errors for the confirmed rows only; `received` equals
    /// `confirmed.len()` so totals stay consistent.
    pub result: BatchResult,
    /// First chunk-level failure, if any.
    pub problem: Option<Problem>,
}
impl fmt::Display for BatchOutcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} confirmed, {} ambiguous, {} unattempted",
            self.confirmed.len(),
            self.ambiguous.len(),
            self.unattempted.len()
        )
    }
}
impl BatchOutcome {
    pub fn is_complete(&self) -> bool {
        self.problem.is_none() && self.ambiguous.is_empty() && self.unattempted.is_empty()
    }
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
    pub fn with_integrations(mut self, integrations: Value) -> Self {
        self.integrations = integrations;
        self
    }
}

/// Optional caller-supplied envelope fields for single ingest calls.
/// Supplying the same `messageId` and `timestamp` across retries keeps the
/// envelope stable and lets server dedupe collapse duplicates.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct CallOptions {
    pub message_id: Option<String>,
    pub timestamp: Option<String>,
    pub context: Option<Value>,
    pub integrations: Option<Value>,
}
impl CallOptions {
    pub fn new() -> Self {
        CallOptions::default()
    }
    pub fn with_message_id(mut self, message_id: &str) -> Self {
        self.message_id = Some(message_id.to_string());
        self
    }
    pub fn with_timestamp(mut self, timestamp: &str) -> Self {
        self.timestamp = Some(timestamp.to_string());
        self
    }
    pub fn with_context(mut self, context: Value) -> Self {
        self.context = Some(context);
        self
    }
    pub fn with_integrations(mut self, integrations: Value) -> Self {
        self.integrations = Some(integrations);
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
    /// Retries after the first attempt (default 3, 05 §2.6). Workers with
    /// their own retry loop should set this to 0 so the two retry budgets do
    /// not multiply.
    pub max_retries: u32,
    pub request_timeout: Duration,
    /// Maximum in-flight HTTP attempts across concurrent calls on a client.
    pub max_in_flight: usize,
}
impl Default for ClientConfig {
    fn default() -> Self {
        ClientConfig {
            api_host: "http://localhost:8080".to_string(),
            base_url: None,
            write_key: String::new(),
            max_retries: 3,
            request_timeout: Duration::from_secs(10),
            max_in_flight: 16,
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
    pub fn with_request_timeout(mut self, request_timeout: Duration) -> Self {
        self.request_timeout = request_timeout;
        self
    }
    pub fn with_max_in_flight(mut self, max_in_flight: usize) -> Self {
        self.max_in_flight = max_in_flight;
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
    in_flight: Arc<Semaphore>,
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
                in_flight: Arc::new(Semaphore::new(16)),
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
                in_flight: Arc::new(Semaphore::new(config.max_in_flight.max(1))),
            }),
        })
    }

    #[allow(clippy::result_large_err)]
    pub async fn identify(&self, user_id: &str, traits: Value) -> Result<IngestAck, Error> {
        self.identify_with(user_id, traits, CallOptions::default())
            .await
    }
    #[allow(clippy::result_large_err)]
    pub async fn identify_with(
        &self,
        user_id: &str,
        traits: Value,
        options: CallOptions,
    ) -> Result<IngestAck, Error> {
        self.send_item(BatchItem::identify(user_id, traits), options)
            .await
    }
    #[allow(clippy::result_large_err)]
    pub async fn track(
        &self,
        user_id: &str,
        event: &str,
        properties: Value,
    ) -> Result<IngestAck, Error> {
        self.track_with(user_id, event, properties, CallOptions::default())
            .await
    }
    #[allow(clippy::result_large_err)]
    pub async fn track_with(
        &self,
        user_id: &str,
        event: &str,
        properties: Value,
        options: CallOptions,
    ) -> Result<IngestAck, Error> {
        self.send_item(BatchItem::track(user_id, event, properties), options)
            .await
    }
    #[allow(clippy::result_large_err)]
    pub async fn page(
        &self,
        user_id: &str,
        name: Option<&str>,
        properties: Value,
    ) -> Result<IngestAck, Error> {
        self.page_with(user_id, name, properties, CallOptions::default())
            .await
    }
    #[allow(clippy::result_large_err)]
    pub async fn page_with(
        &self,
        user_id: &str,
        name: Option<&str>,
        properties: Value,
        options: CallOptions,
    ) -> Result<IngestAck, Error> {
        self.send_item(BatchItem::page(user_id, name, properties), options)
            .await
    }
    #[allow(clippy::result_large_err)]
    pub async fn screen(
        &self,
        user_id: &str,
        name: Option<&str>,
        properties: Value,
    ) -> Result<IngestAck, Error> {
        self.screen_with(user_id, name, properties, CallOptions::default())
            .await
    }
    #[allow(clippy::result_large_err)]
    pub async fn screen_with(
        &self,
        user_id: &str,
        name: Option<&str>,
        properties: Value,
        options: CallOptions,
    ) -> Result<IngestAck, Error> {
        self.send_item(BatchItem::screen(user_id, name, properties), options)
            .await
    }
    #[allow(clippy::result_large_err)]
    pub async fn group(
        &self,
        user_id: &str,
        group_id: &str,
        traits: Value,
    ) -> Result<IngestAck, Error> {
        self.group_with(user_id, group_id, traits, CallOptions::default())
            .await
    }
    #[allow(clippy::result_large_err)]
    pub async fn group_with(
        &self,
        user_id: &str,
        group_id: &str,
        traits: Value,
        options: CallOptions,
    ) -> Result<IngestAck, Error> {
        self.send_item(BatchItem::group(user_id, group_id, traits), options)
            .await
    }
    /// Alias with previous-first argument order on all four SDKs (05 §2.1):
    /// `alias(previous_id, new_id)`; the wire carries `userId = new_id`.
    #[allow(clippy::result_large_err)]
    pub async fn alias(&self, previous_id: &str, new_id: &str) -> Result<IngestAck, Error> {
        self.alias_with(previous_id, new_id, CallOptions::default())
            .await
    }
    #[allow(clippy::result_large_err)]
    pub async fn alias_with(
        &self,
        previous_id: &str,
        new_id: &str,
        options: CallOptions,
    ) -> Result<IngestAck, Error> {
        self.send_item(BatchItem::alias(previous_id, new_id), options)
            .await
    }

    /// Send one ingest envelope (any [`BatchItem`], including anonymous-only
    /// items) with caller-supplied [`CallOptions`]. Retries reuse the exact
    /// same envelope bytes.
    #[allow(clippy::result_large_err)]
    pub async fn send_item(
        &self,
        item: BatchItem,
        options: CallOptions,
    ) -> Result<IngestAck, Error> {
        self.single(&apply_call_options(item, options)).await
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
        parse_ack(&value, &message_id, item.user_id.as_deref().unwrap_or(""))
            .map_err(Error::Problem)
    }

    /// Send a batch, chunking internally to ≤250 items / ≤400,000 B (and never
    /// above server caps). A single item over 32,768 B is not sent: it is
    /// reported as a per-record `payload_too_large` error at its original
    /// index and its batch mates still succeed. Each chunk negotiates receipt
    /// v2 (`X-OpenEngage-Receipt-Version: 2`) and validates it against that
    /// chunk's submitted message IDs. Only HTTP 202 can settle a chunk; whole-
    /// batch 409s and other non-202 2xx responses leave the chunk ambiguous.
    /// On a chunk problem this returns
    /// [`Error::Problem`] when nothing was confirmed, or
    /// [`Error::BatchPartial`] when earlier chunks (or client-side
    /// rejections) were already confirmed; use [`Self::batch_with_outcomes`]
    /// for the per-item buckets.
    #[allow(clippy::result_large_err)]
    pub async fn batch(&self, events: Vec<BatchItem>) -> Result<BatchResult, Error> {
        let outcome = self.batch_with_outcomes(events).await;
        if let Some(problem) = outcome.problem.clone() {
            if outcome.confirmed.is_empty() {
                Err(Error::Problem(problem))
            } else {
                Err(Error::BatchPartial(Box::new(outcome)))
            }
        } else {
            Ok(outcome.result.clone())
        }
    }

    /// Send a batch and report every original index as confirmed (only from an
    /// HTTP 202 receipt), ambiguous (outcome unknown; keep the original
    /// `messageId` for a same-ID retry), or unattempted (never sent after an
    /// earlier chunk failed).
    pub async fn batch_with_outcomes(&self, events: Vec<BatchItem>) -> BatchOutcome {
        let mut confirmed: Vec<BatchItemReceipt> = Vec::new();
        let mut ambiguous: Vec<BatchUnresolvedItem> = Vec::new();
        let mut unattempted: Vec<BatchUnresolvedItem> = Vec::new();
        let mut result = BatchResult {
            request_id: String::new(),
            received: 0,
            accepted: 0,
            duplicates: 0,
            rejected: 0,
            errors: Vec::new(),
        };
        let mut problem: Option<Problem> = None;
        if events.is_empty() {
            return BatchOutcome {
                confirmed,
                ambiguous,
                unattempted,
                result,
                problem,
            };
        }
        // Envelopes (messageId and timestamp) are built once per call and
        // reused byte-for-byte across chunk retries.
        let mut values: Vec<(usize, String, Value)> = Vec::with_capacity(events.len());
        for (idx, item) in events.iter().enumerate() {
            let id = item
                .message_id
                .clone()
                .unwrap_or_else(|| Uuid::now_v7().to_string());
            let value = build_item_value(item, &id);
            values.push((idx, id, value));
        }
        let mut sendable: Vec<(usize, String, Value, usize)> = Vec::new();
        for (idx, id, v) in values {
            let bytes = serde_json::to_string(&v)
                .map(|s| s.len())
                .unwrap_or(usize::MAX);
            if bytes > MAX_EVENT_BYTES {
                let code = "payload_too_large".to_string();
                result.rejected += 1;
                result.errors.push(BatchErrorEntry {
                    index: idx,
                    message_id: Some(id.clone()),
                    field: String::new(),
                    code: code.clone(),
                    message: format!("event exceeds {MAX_EVENT_BYTES} bytes"),
                });
                confirmed.push(BatchItemReceipt {
                    index: idx,
                    message_id: id,
                    status: ReceiptItemStatus::Rejected,
                    code: Some(code),
                    chunk: None,
                });
            } else {
                sendable.push((idx, id, v, bytes));
            }
        }
        let mut chunks: Vec<Vec<(usize, String, Value, usize)>> = Vec::new();
        let mut cur: Vec<(usize, String, Value, usize)> = Vec::new();
        let mut cur_bytes = 12usize; // {"batch":[]}
        for entry in sendable {
            let extra = entry.3 + if cur.is_empty() { 0 } else { 1 };
            if !cur.is_empty()
                && (cur.len() >= MAX_CHUNK_ITEMS || cur_bytes + extra > MAX_CHUNK_BYTES)
            {
                chunks.push(std::mem::take(&mut cur));
                cur_bytes = 12;
            }
            cur_bytes += entry.3 + if cur.is_empty() { 0 } else { 1 };
            cur.push(entry);
        }
        if !cur.is_empty() {
            chunks.push(cur);
        }

        let mut stop = false;
        for (chunk_no, chunk) in chunks.iter().enumerate() {
            if stop {
                for row in chunk {
                    unattempted.push(BatchUnresolvedItem {
                        index: row.0,
                        message_id: row.1.clone(),
                        chunk: chunk_no,
                    });
                }
                continue;
            }
            let chunk_ids: Vec<String> = chunk.iter().map(|row| row.1.clone()).collect();
            let body = json!({
                "batch": chunk.iter().map(|row| row.2.clone()).collect::<Vec<_>>()
            });
            let sent = self
                .send_json_with_headers(
                    "/v1/batch",
                    body,
                    Auth::WriteKey,
                    &[(RECEIPT_VERSION_HEADER, RECEIPT_VERSION_V2)],
                )
                .await;
            match sent {
                Ok((202, value)) => match validate_batch_receipt(&value, &chunk_ids) {
                    Ok(receipt) => {
                        apply_validated_receipt(
                            &receipt,
                            chunk,
                            chunk_no,
                            &mut confirmed,
                            &mut result,
                        );
                    }
                    Err(p) => {
                        for row in chunk {
                            ambiguous.push(BatchUnresolvedItem {
                                index: row.0,
                                message_id: row.1.clone(),
                                chunk: chunk_no,
                            });
                        }
                        if problem.is_none() {
                            problem = Some(p);
                        }
                        stop = true;
                    }
                },
                Ok((status, _)) => {
                    for row in chunk {
                        ambiguous.push(BatchUnresolvedItem {
                            index: row.0,
                            message_id: row.1.clone(),
                            chunk: chunk_no,
                        });
                    }
                    if problem.is_none() {
                        problem = Some(Problem::synthetic(
                            status,
                            "invalid_response",
                            "Invalid response",
                            &format!(
                                "Batch endpoint returned HTTP {status}; only HTTP 202 can settle a receipt"
                            ),
                        ));
                    }
                    stop = true;
                }
                Err(err) => {
                    let p = match err {
                        Error::Problem(p) => p,
                        Error::Transport(m) => {
                            Problem::synthetic(0, "network_error", "Network error", &m)
                        }
                        Error::ConsentPartial { problem, .. } => *problem,
                        Error::BatchPartial(outcome) => outcome.problem.unwrap_or_else(|| {
                            Problem::synthetic(
                                0,
                                "invalid_response",
                                "Batch partial",
                                "batch partial",
                            )
                        }),
                    };
                    if is_terminal_chunk_rejection(&p) {
                        for row in chunk {
                            result.rejected += 1;
                            result.errors.push(BatchErrorEntry {
                                index: row.0,
                                message_id: Some(row.1.clone()),
                                field: String::new(),
                                code: p.code.clone(),
                                message: if p.title.is_empty() {
                                    p.detail.clone()
                                } else {
                                    p.title.clone()
                                },
                            });
                            confirmed.push(BatchItemReceipt {
                                index: row.0,
                                message_id: row.1.clone(),
                                status: ReceiptItemStatus::Rejected,
                                code: Some(p.code.clone()),
                                chunk: Some(chunk_no),
                            });
                        }
                    } else {
                        for row in chunk {
                            ambiguous.push(BatchUnresolvedItem {
                                index: row.0,
                                message_id: row.1.clone(),
                                chunk: chunk_no,
                            });
                        }
                    }
                    if problem.is_none() {
                        problem = Some(p);
                    }
                    stop = true;
                }
            }
        }
        result.received = result.accepted + result.duplicates + result.rejected;
        confirmed.sort_by_key(|c| c.index);
        ambiguous.sort_by_key(|a| a.index);
        unattempted.sort_by_key(|u| u.index);
        BatchOutcome {
            confirmed,
            ambiguous,
            unattempted,
            result,
            problem,
        }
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
            &[],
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
        self.send_request("GET", &path, None, Auth::Bearer, &[])
            .await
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
        self.send_request("GET", &path, None, Auth::Bearer, &[])
            .await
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
        self.send_request("POST", path, Some(body), auth, &[]).await
    }

    #[allow(clippy::result_large_err)]
    async fn send_json_with_headers(
        &self,
        path: &str,
        body: Value,
        auth: Auth,
        headers: &[(&str, &str)],
    ) -> Result<(u16, Value), Error> {
        self.send_request_with_status("POST", path, Some(body), auth, headers)
            .await
    }

    #[allow(clippy::result_large_err)]
    async fn send_request(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
        auth: Auth,
        extra_headers: &[(&str, &str)],
    ) -> Result<Value, Error> {
        self.send_request_with_status(method, path, body, auth, extra_headers)
            .await
            .map(|(_, value)| value)
    }

    #[allow(clippy::result_large_err)]
    async fn send_request_with_status(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
        auth: Auth,
        extra_headers: &[(&str, &str)],
    ) -> Result<(u16, Value), Error> {
        let url = format!("{}{}", self.inner.api_host, path);
        let mut last_err: Option<Error> = None;
        for attempt in 0..=self.inner.max_retries {
            let _permit = match self.inner.in_flight.acquire().await {
                Ok(p) => p,
                Err(_) => return Err(Error::Transport("client closed".to_string())),
            };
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
            for (name, value) in extra_headers {
                req = req.header(*name, *value);
            }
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
                // Empty and non-JSON 2xx bodies are malformed responses, never
                // coerced into a positive ack.
                if text.trim().is_empty() {
                    return Err(Error::Problem(Problem::synthetic(
                        status,
                        "invalid_response",
                        "Invalid response",
                        "Server returned an empty success body",
                    )));
                }
                return match serde_json::from_str::<Value>(&text) {
                    Ok(v) => Ok((status, v)),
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

fn invalid_response_problem(detail: &str) -> Problem {
    Problem::synthetic(200, "invalid_response", "Invalid response", detail)
}

#[allow(clippy::result_large_err)]
fn parse_ack(
    value: &Value,
    fallback_message_id: &str,
    fallback_user_id: &str,
) -> Result<IngestAck, Problem> {
    let obj = value
        .as_object()
        .ok_or_else(|| invalid_response_problem("Single ingest ack is not a JSON object"))?;
    // `accepted` is the one mandatory field; a body missing it (including
    // `{}`) is malformed and must not become a default-success ack.
    if !obj.get("accepted").is_some_and(Value::is_boolean) {
        return Err(invalid_response_problem(
            "Single ingest ack is missing boolean accepted",
        ));
    }
    let mut ack: IngestAck = serde_json::from_value(value.clone())
        .map_err(|_| invalid_response_problem("Single ingest ack has invalid field types"))?;
    if ack.message_id.is_none() {
        ack.message_id = Some(fallback_message_id.to_string());
    }
    if ack.user_id.is_empty() {
        ack.user_id = fallback_user_id.to_string();
    }
    Ok(ack)
}

fn apply_call_options(mut item: BatchItem, options: CallOptions) -> BatchItem {
    if let Some(message_id) = options.message_id {
        item.message_id = Some(message_id);
    }
    if let Some(timestamp) = options.timestamp {
        item.timestamp = Some(timestamp);
    }
    if let Some(context) = options.context {
        item.context = context;
    }
    if let Some(integrations) = options.integrations {
        item.integrations = integrations;
    }
    item
}

fn is_terminal_chunk_rejection(problem: &Problem) -> bool {
    matches!(problem.status, 400..=499)
        && !matches!(problem.status, 408 | 409 | 429)
        && problem.code != "invalid_response"
}

#[allow(clippy::type_complexity)]
fn apply_validated_receipt(
    receipt: &ValidatedReceipt,
    chunk: &[(usize, String, Value, usize)],
    chunk_no: usize,
    confirmed: &mut Vec<BatchItemReceipt>,
    result: &mut BatchResult,
) {
    if !receipt.request_id.is_empty() {
        if !result.request_id.is_empty() {
            result.request_id.push(',');
        }
        result.request_id.push_str(&receipt.request_id);
    }
    result.accepted += receipt.accepted;
    result.duplicates += receipt.duplicates;
    result.rejected += receipt.rejected;
    for err in &receipt.errors {
        if let Some(row) = chunk.get(err.index) {
            let mut e = err.clone();
            e.index = row.0;
            result.errors.push(e);
        }
    }
    if let Some(results) = &receipt.results {
        for res in results {
            if let Some(row) = chunk.get(res.index) {
                confirmed.push(BatchItemReceipt {
                    index: row.0,
                    message_id: row.1.clone(),
                    status: res.status,
                    code: res.code.clone(),
                    chunk: Some(chunk_no),
                });
            }
        }
        return;
    }
    // Valid v1 fallback has no per-index results. Rejected and warning
    // indexes are named by errors[]; every other item is closed as accepted
    // (v1 totals still distinguish accepted vs duplicate counts, but cannot
    // map every unmentioned index to one or the other).
    let mut per_index: Vec<Vec<&str>> = vec![Vec::new(); chunk.len()];
    for err in &receipt.errors {
        if let Some(codes) = per_index.get_mut(err.index) {
            codes.push(err.code.as_str());
        }
    }
    for (i, row) in chunk.iter().enumerate() {
        let codes = &per_index[i];
        let (status, code) = if codes.contains(&DUPLICATE_EVENT) {
            (
                ReceiptItemStatus::Duplicate,
                Some(DUPLICATE_EVENT.to_string()),
            )
        } else if codes.contains(&IDENTITY_QUARANTINED) {
            (
                ReceiptItemStatus::Accepted,
                Some(IDENTITY_QUARANTINED.to_string()),
            )
        } else if let Some(first) = codes.first() {
            (ReceiptItemStatus::Rejected, Some((*first).to_string()))
        } else {
            (ReceiptItemStatus::Accepted, None)
        };
        confirmed.push(BatchItemReceipt {
            index: row.0,
            message_id: row.1.clone(),
            status,
            code,
            chunk: Some(chunk_no),
        });
    }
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
