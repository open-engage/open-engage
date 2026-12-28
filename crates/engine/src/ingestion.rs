//! Ingestion engine (CARD-003): Segment-compatible envelope parsing,
//! strict-schema quarantine, dedupe-first transactional writes, journey
//! signals and sharded-counter quotas.
//!
//! One transaction per single request; batches commit in chunks of 250
//! records (≥50/tx, ≤500/tx per spec) with a savepoint per record so one
//! poison record never fails its mates. Ack happens only after commit.

use chrono::{DateTime, Duration, Utc};
use serde_json::{Map, Value};
use sqlx::postgres::PgConnection;
use sqlx::PgPool;
use uuid::Uuid;

use open_engage_storage::identity as idb;
use open_engage_storage::ingestion as gdb;

use crate::identity::{self, IdentKind, IdentifierInput, IdentityError, IdentityKeys};

pub const SINGLE_MAX_BYTES: usize = 32768;
pub const BATCH_MAX_BYTES: usize = 512000;
pub const BATCH_MAX_EVENTS: usize = 2500;
pub const MESSAGE_ID_MAX_CHARS: usize = 100;
pub const CHUNK_SIZE: usize = 250;
pub const RETENTION_DAYS: i64 = 30;
pub const MIN_RETENTION_DAYS: i64 = 7;
pub const MAX_RETENTION_DAYS: i64 = 90;
pub const FUTURE_SKEW_SECONDS: i64 = 300;
/// Default ingest admission caps (overridable through `app.limits`).
pub const DEFAULT_EVENTS_PER_SECOND: i64 = 5_000;
pub const DEFAULT_EVENTS_PER_MINUTE: i64 = 300_000;
pub const DEFAULT_EVENTS_PER_HOUR: i64 = 3_600_000;
pub const DEFAULT_BATCH_REQUESTS_PER_MINUTE: i64 = 120;
pub const DEFAULT_SINGLE_REQUESTS_PER_MINUTE: i64 = 1_200;
/// Shard fan-out for sharded usage counters (schema-notes §8).
pub const USAGE_COUNTER_SHARDS: i64 = 10;
/// Fresh-transaction retry budget for transient lock/deadlock conflicts.
pub const TX_RETRY_MAX_ATTEMPTS: u32 = 8;
/// Linear retry backoff step (attempt N waits N * this many milliseconds).
pub const TX_RETRY_BASE_BACKOFF_MS: u64 = 10;

const PII_KEYS: [&str; 10] = [
    "email",
    "phone",
    "phone_number",
    "name",
    "first_name",
    "last_name",
    "full_name",
    "address",
    "ip",
    "ip_address",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallType {
    Identify,
    Track,
    Page,
    Screen,
    Group,
    Alias,
}

impl CallType {
    pub fn as_str(self) -> &'static str {
        match self {
            CallType::Identify => "identify",
            CallType::Track => "track",
            CallType::Page => "page",
            CallType::Screen => "screen",
            CallType::Group => "group",
            CallType::Alias => "alias",
        }
    }
    pub fn parse(s: &str) -> Option<CallType> {
        match s {
            "identify" => Some(CallType::Identify),
            "track" => Some(CallType::Track),
            "page" => Some(CallType::Page),
            "screen" => Some(CallType::Screen),
            "group" => Some(CallType::Group),
            "alias" => Some(CallType::Alias),
            _ => None,
        }
    }
    pub fn writes_event(self) -> bool {
        matches!(
            self,
            CallType::Track | CallType::Page | CallType::Screen | CallType::Group
        )
    }
    pub fn trigger(self) -> &'static str {
        match self {
            CallType::Alias => "alias",
            _ => "identify",
        }
    }
}

#[derive(Debug, Clone)]
pub struct RecordError {
    pub status: u16,
    pub code: String,
    pub field: String,
    pub message: String,
}

impl RecordError {
    fn new(status: u16, code: &str, field: &str, message: &str) -> Self {
        RecordError {
            status,
            code: code.to_string(),
            field: field.to_string(),
            message: message.to_string(),
        }
    }
    fn invalid(field: &str, message: &str) -> Self {
        RecordError::new(422, "invalid_payload", field, message)
    }
}

#[derive(Debug, Clone)]
pub struct RateInfo {
    pub limit: i64,
    pub remaining: i64,
    pub reset: i64,
    pub retry_after: i64,
}

#[derive(Debug)]
pub enum IngestError {
    Validation(RecordError),
    Duplicate {
        message_id: String,
    },
    RateLimited {
        code: String,
        detail: String,
        rate: RateInfo,
    },
    Internal {
        message: String,
        /// True when a fresh transaction may succeed (deadlock, serialization
        /// failure, lock/statement timeout).
        retryable: bool,
    },
}

pub type Result<T> = std::result::Result<T, IngestError>;

impl std::fmt::Display for IngestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            IngestError::Validation(e) => write!(f, "{}: {}", e.code, e.message),
            IngestError::Duplicate { message_id } => write!(f, "duplicate_event: {message_id}"),
            IngestError::RateLimited { code, detail, .. } => write!(f, "{code}: {detail}"),
            IngestError::Internal { message, .. } => write!(f, "internal: {message}"),
        }
    }
}

/// PostgreSQL SQLSTATEs worth retrying in a fresh transaction:
/// serialization_failure, deadlock_detected, lock_not_available,
/// query_canceled (lock/statement timeout).
fn is_retryable_db_error(e: &sqlx::Error) -> bool {
    match e {
        sqlx::Error::Database(db) => matches!(
            db.code().as_deref(),
            Some("40001" | "40P01" | "55P03" | "57014")
        ),
        _ => false,
    }
}

/// Fallback for error strings flattened upstream (identity engine maps
/// sqlx errors to `Storage(String)` before they reach ingestion).
fn is_retryable_message(m: &str) -> bool {
    m.contains("deadlock detected")
        || m.contains("could not serialize access")
        || m.contains("canceling statement due to")
}

impl IngestError {
    /// Transient transaction conflicts that a fresh-transaction retry can
    /// resolve (03 §4 concurrency: concurrent identify/merge races).
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            IngestError::Internal {
                retryable: true,
                ..
            }
        )
    }
}

impl std::error::Error for IngestError {}

impl From<sqlx::Error> for IngestError {
    fn from(e: sqlx::Error) -> Self {
        IngestError::Internal {
            retryable: is_retryable_db_error(&e),
            message: e.to_string(),
        }
    }
}

impl From<open_engage_storage::StorageError> for IngestError {
    fn from(e: open_engage_storage::StorageError) -> Self {
        let retryable = match &e {
            open_engage_storage::StorageError::Db(db) => is_retryable_db_error(db),
            _ => false,
        };
        IngestError::Internal {
            message: e.to_string(),
            retryable,
        }
    }
}

impl From<IdentityError> for IngestError {
    fn from(e: IdentityError) -> Self {
        match e {
            IdentityError::Blocked => IngestError::Validation(RecordError::new(
                422,
                "identifier_blocked",
                "",
                "identifier value is blocked",
            )),
            IdentityError::Invalid(m) => IngestError::Validation(RecordError::invalid("", &m)),
            IdentityError::Storage(m) => IngestError::Internal {
                retryable: is_retryable_message(&m),
                message: m,
            },
            other => IngestError::Internal {
                message: other.to_string(),
                retryable: false,
            },
        }
    }
}

#[derive(Debug, Clone)]
pub struct ParsedCall {
    pub call_type: CallType,
    pub user_id: Option<String>,
    pub anonymous_id: Option<String>,
    pub message_id: Option<String>,
    pub timestamp: Option<DateTime<Utc>>,
    pub event: Option<String>,
    pub name: Option<String>,
    pub group_id: Option<String>,
    pub previous_id: Option<String>,
    pub properties: Map<String, Value>,
    pub traits: Map<String, Value>,
    pub context: Map<String, Value>,
}

fn json_depth(v: &Value) -> usize {
    match v {
        Value::Object(m) => 1 + m.values().map(json_depth).max().unwrap_or(0),
        Value::Array(a) => 1 + a.iter().map(json_depth).max().unwrap_or(0),
        _ => 0,
    }
}

fn get_str<'a>(
    obj: &'a Map<String, Value>,
    field: &str,
) -> std::result::Result<Option<&'a str>, RecordError> {
    match obj.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.as_str())),
        Some(_) => Err(RecordError::invalid(field, "must be a string")),
    }
}

fn get_obj(
    obj: &Map<String, Value>,
    field: &str,
) -> std::result::Result<Map<String, Value>, RecordError> {
    match obj.get(field) {
        None | Some(Value::Null) => Ok(Map::new()),
        Some(Value::Object(m)) => {
            if m.len() > 500 {
                return Err(RecordError::invalid(field, "exceeds 500 keys"));
            }
            for k in m.keys() {
                if k.chars().count() > 256 {
                    return Err(RecordError::invalid(
                        field,
                        "property key exceeds 256 characters",
                    ));
                }
            }
            Ok(m.clone())
        }
        Some(_) => Err(RecordError::invalid(field, "must be an object")),
    }
}

fn snake_ok(s: &str) -> bool {
    let mut chars = s.chars();
    match chars.next() {
        Some(c) if c.is_ascii_lowercase() => {}
        _ => return false,
    }
    s.len() <= 100
        && s.chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

/// Effective raw-retention window for ingest timestamp rejection
/// (`OPENENGAGE_RAW_RETENTION_DAYS`, default 30, clamped 7–90).
pub fn event_retention_days() -> i64 {
    std::env::var("OPENENGAGE_RAW_RETENTION_DAYS")
        .ok()
        .and_then(|v| v.trim().parse::<i64>().ok())
        .unwrap_or(RETENTION_DAYS)
        .clamp(MIN_RETENTION_DAYS, MAX_RETENTION_DAYS)
}

fn parse_timestamp(
    raw: &Value,
    now: DateTime<Utc>,
    retention_days: i64,
) -> std::result::Result<Option<DateTime<Utc>>, RecordError> {
    match raw {
        Value::Null => Ok(None),
        Value::String(s) => {
            let parsed = DateTime::parse_from_rfc3339(s)
                .map(|d| d.with_timezone(&Utc))
                .map_err(|_| {
                    RecordError::new(
                        422,
                        "invalid_timestamp",
                        "timestamp",
                        "unparseable timestamp",
                    )
                })?;
            if parsed > now + Duration::seconds(FUTURE_SKEW_SECONDS) {
                return Err(RecordError::new(
                    422,
                    "invalid_timestamp",
                    "timestamp",
                    "timestamp is more than 300s in the future",
                ));
            }
            if parsed < now - Duration::days(retention_days) {
                return Err(RecordError::new(
                    422,
                    "event_out_of_retention",
                    "timestamp",
                    "timestamp is older than the raw retention window",
                ));
            }
            Ok(Some(parsed))
        }
        _ => Err(RecordError::invalid(
            "timestamp",
            "must be an RFC 3339 string",
        )),
    }
}

/// Parse and validate one ingest envelope. Unknown top-level fields are
/// ignored (never stored or echoed).
pub fn parse_call(
    raw: &Value,
    forced: Option<CallType>,
    now: DateTime<Utc>,
) -> std::result::Result<ParsedCall, RecordError> {
    parse_call_with_retention(raw, forced, now, event_retention_days())
}

/// `parse_call` with an explicit retention window (callers with a
/// configured runtime pass `event_retention_days()` once per request).
pub fn parse_call_with_retention(
    raw: &Value,
    forced: Option<CallType>,
    now: DateTime<Utc>,
    retention_days: i64,
) -> std::result::Result<ParsedCall, RecordError> {
    let obj = match raw.as_object() {
        Some(o) => o,
        None => {
            return Err(RecordError::new(
                400,
                "invalid_payload",
                "",
                "envelope must be a JSON object",
            ))
        }
    };
    if json_depth(raw) > 32 {
        return Err(RecordError::new(
            422,
            "invalid_payload",
            "",
            "JSON nesting exceeds depth 32",
        ));
    }
    let call_type = match (forced, get_str(obj, "type")?) {
        (Some(t), _) => t,
        (None, Some(s)) => CallType::parse(s)
            .ok_or_else(|| RecordError::new(400, "invalid_payload", "type", "unknown call type"))?,
        (None, None) => {
            return Err(RecordError::new(
                400,
                "invalid_payload",
                "type",
                "missing call type",
            ));
        }
    };

    let user_id = get_str(obj, "userId")?.map(str::to_string);
    let anonymous_id = get_str(obj, "anonymousId")?.map(str::to_string);
    for (field, val) in [("userId", &user_id), ("anonymousId", &anonymous_id)] {
        if let Some(v) = val {
            if v.chars().count() > 256 {
                return Err(RecordError::invalid(field, "exceeds 256 characters"));
            }
        }
    }
    if user_id.is_none() && anonymous_id.is_none() {
        return Err(RecordError::new(
            400,
            "missing_identity",
            "userId",
            "at least one of userId or anonymousId is required",
        ));
    }

    let message_id = get_str(obj, "messageId")?.map(str::to_string);
    if let Some(m) = &message_id {
        if m.chars().count() > MESSAGE_ID_MAX_CHARS {
            return Err(RecordError::invalid("messageId", "exceeds 100 characters"));
        }
        if m.is_empty() {
            return Err(RecordError::invalid("messageId", "must not be empty"));
        }
    }

    let timestamp = match obj.get("timestamp") {
        Some(v) => parse_timestamp(v, now, retention_days)?,
        None => None,
    };

    let properties = get_obj(obj, "properties")?;
    let traits = get_obj(obj, "traits")?;
    let context = get_obj(obj, "context")?;

    let event = match call_type {
        CallType::Track => {
            let e = get_str(obj, "event")?
                .ok_or_else(|| RecordError::invalid("event", "event is required for track"))?;
            if !snake_ok(e) {
                return Err(RecordError::invalid(
                    "event",
                    "event must match ^[a-z][a-z0-9_]*$",
                ));
            }
            Some(e.to_string())
        }
        _ => None,
    };

    let name = match get_str(obj, "name")? {
        Some(n) if n.chars().count() <= 256 => Some(n.to_string()),
        Some(_) => return Err(RecordError::invalid("name", "exceeds 256 characters")),
        None => None,
    };

    let group_id = match call_type {
        CallType::Group => {
            let g = get_str(obj, "groupId")?
                .ok_or_else(|| RecordError::invalid("groupId", "groupId is required for group"))?;
            if g.chars().count() > 256 {
                return Err(RecordError::invalid("groupId", "exceeds 256 characters"));
            }
            Some(g.to_string())
        }
        _ => None,
    };

    let previous_id = match call_type {
        CallType::Alias => {
            let p = get_str(obj, "previousId")?.ok_or_else(|| {
                RecordError::invalid("previousId", "previousId is required for alias")
            })?;
            if user_id.is_none() {
                return Err(RecordError::invalid(
                    "userId",
                    "userId is required for alias",
                ));
            }
            if p.chars().count() > 256 {
                return Err(RecordError::invalid("previousId", "exceeds 256 characters"));
            }
            Some(p.to_string())
        }
        _ => None,
    };

    Ok(ParsedCall {
        call_type,
        user_id,
        anonymous_id,
        message_id,
        timestamp,
        event,
        name,
        group_id,
        previous_id,
        properties,
        traits,
        context,
    })
}

// ---------------------------------------------------------------- minimal JSON-schema validation

fn type_matches(expected: &str, v: &Value) -> bool {
    match expected {
        "string" => v.is_string(),
        "number" => v.is_number(),
        "integer" => v.as_i64().is_some() || v.as_u64().is_some(),
        "boolean" => v.is_boolean(),
        "object" => v.is_object(),
        "array" => v.is_array(),
        "null" => v.is_null(),
        _ => true,
    }
}

fn validate_schema(schema: &Value, value: &Value, path: &str, errors: &mut Vec<(String, String)>) {
    let obj = match schema.as_object() {
        Some(o) => o,
        None => return,
    };
    if let Some(types) = obj.get("type") {
        let expected: Vec<String> = match types {
            Value::String(s) => vec![s.clone()],
            Value::Array(a) => a
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect(),
            _ => Vec::new(),
        };
        if !expected.is_empty() && !expected.iter().any(|t| type_matches(t, value)) {
            errors.push((
                path.to_string(),
                format!(
                    "expected type {}, got {}",
                    expected.join("|"),
                    json_kind(value)
                ),
            ));
            return;
        }
    }
    if let Some(enum_vals) = obj.get("enum").and_then(Value::as_array) {
        if !enum_vals.contains(value) {
            errors.push((path.to_string(), "value not in enum".to_string()));
        }
    }
    if let Some(c) = obj.get("const") {
        if c != value {
            errors.push((path.to_string(), "value does not equal const".to_string()));
        }
    }
    if let (Some(n), Some(min)) = (value.as_f64(), obj.get("minimum").and_then(Value::as_f64)) {
        if n < min {
            errors.push((path.to_string(), format!("below minimum {min}")));
        }
    }
    if let (Some(n), Some(max)) = (value.as_f64(), obj.get("maximum").and_then(Value::as_f64)) {
        if n > max {
            errors.push((path.to_string(), format!("above maximum {max}")));
        }
    }
    if let Some(s) = value.as_str() {
        if let Some(min) = obj.get("minLength").and_then(Value::as_u64) {
            if (s.chars().count() as u64) < min {
                errors.push((path.to_string(), "string shorter than minLength".into()));
            }
        }
        if let Some(max) = obj.get("maxLength").and_then(Value::as_u64) {
            if (s.chars().count() as u64) > max {
                errors.push((path.to_string(), "string longer than maxLength".into()));
            }
        }
    }
    if let Some(arr) = value.as_array() {
        if let Some(min) = obj.get("minItems").and_then(Value::as_u64) {
            if (arr.len() as u64) < min {
                errors.push((path.to_string(), "array shorter than minItems".into()));
            }
        }
        if let Some(item_schema) = obj.get("items") {
            for (i, item) in arr.iter().enumerate() {
                validate_schema(item_schema, item, &format!("{path}[{i}]"), errors);
            }
        }
    }
    if let Some(map) = value.as_object() {
        if let Some(required) = obj.get("required").and_then(Value::as_array) {
            for r in required.iter().filter_map(Value::as_str) {
                if !map.contains_key(r) {
                    errors.push((
                        format!("{path}.{r}"),
                        "required property missing".to_string(),
                    ));
                }
            }
        }
        let props = obj.get("properties").and_then(Value::as_object);
        if let Some(additional) = obj.get("additionalProperties") {
            for (k, v) in map {
                let declared = props.is_some_and(|p| p.contains_key(k));
                match (declared, additional) {
                    (false, Value::Bool(false)) => {
                        errors.push((
                            format!("{path}.{k}"),
                            "additional property not allowed".into(),
                        ));
                    }
                    (false, schema2) if schema2.is_object() => {
                        validate_schema(schema2, v, &format!("{path}.{k}"), errors);
                    }
                    _ => {}
                }
            }
        }
        if let Some(p) = props {
            for (k, sub) in p {
                if let Some(v) = map.get(k) {
                    validate_schema(sub, v, &format!("{path}.{k}"), errors);
                }
            }
        }
    }
}

fn json_kind(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

// ---------------------------------------------------------------- quota

fn bucket_start(now: DateTime<Utc>, kind: &str) -> DateTime<Utc> {
    let secs = now.timestamp();
    let start = match kind {
        "1s" => secs,
        "1m" => secs - secs.rem_euclid(60),
        _ => secs - secs.rem_euclid(3600),
    };
    DateTime::from_timestamp(start, 0).unwrap_or(now)
}

fn bucket_seconds(kind: &str) -> i64 {
    match kind {
        "1s" => 1,
        "1m" => 60,
        _ => 3600,
    }
}

/// Admission check + increment over sharded counters. Returns the tightest
/// bucket's rate info for response headers. Limits and current usage are
/// fetched in two batched queries (not one round-trip per bucket).
#[allow(clippy::result_large_err)]
pub async fn admit(pool: &PgPool, event_delta: i64, is_batch: bool) -> Result<RateInfo> {
    let mut tx = pool.begin().await?;
    let now = gdb::now(&mut tx).await?;
    let request_bucket = if is_batch {
        (
            "rl.ingest.batch",
            "1m",
            "ingest.batch_requests_per_minute",
            DEFAULT_BATCH_REQUESTS_PER_MINUTE,
            1,
        )
    } else {
        (
            "rl.ingest.single",
            "1m",
            "ingest.single_requests_per_minute",
            DEFAULT_SINGLE_REQUESTS_PER_MINUTE,
            1,
        )
    };
    let buckets: [(&str, &str, &str, i64, i64); 4] = [
        (
            "ingest.events",
            "1s",
            "ingest.events_per_second",
            DEFAULT_EVENTS_PER_SECOND,
            event_delta,
        ),
        (
            "ingest.events",
            "1m",
            "ingest.events_per_minute",
            DEFAULT_EVENTS_PER_MINUTE,
            event_delta,
        ),
        (
            "ingest.events",
            "1h",
            "ingest.events_per_hour",
            DEFAULT_EVENTS_PER_HOUR,
            event_delta,
        ),
        request_bucket,
    ];
    let limit_keys: Vec<&str> = buckets.iter().map(|b| b.2).collect();
    let limits = gdb::get_limits(&limit_keys, &mut tx).await?;
    let usage_keys: Vec<(String, String, DateTime<Utc>)> = buckets
        .iter()
        .map(|(counter_key, kind, ..)| {
            (
                (*counter_key).to_string(),
                (*kind).to_string(),
                bucket_start(now, kind),
            )
        })
        .collect();
    let usage = gdb::usage_totals(&usage_keys, &mut tx).await?;

    let mut tightest: Option<RateInfo> = None;
    for (counter_key, kind, limit_key, default_limit, delta) in &buckets {
        let limit = limits.get(*limit_key).copied().unwrap_or(*default_limit);
        let start = bucket_start(now, kind);
        let used = usage
            .get(&((*counter_key).to_string(), (*kind).to_string()))
            .copied()
            .unwrap_or(0);
        let retry_after = (start.timestamp() + bucket_seconds(kind) - now.timestamp()).max(1);
        let rate = RateInfo {
            limit,
            remaining: (limit - used - delta).max(0),
            reset: start.timestamp() + bucket_seconds(kind),
            retry_after,
        };
        let is_event_bucket = *counter_key == "ingest.events";
        if used + delta > limit {
            let code = if is_event_bucket {
                "quota_exceeded"
            } else {
                "rate_limited"
            };
            return Err(IngestError::RateLimited {
                code: code.to_string(),
                detail: format!("limit exceeded for {limit_key} (limit {limit})"),
                rate,
            });
        }
        let replace = match &tightest {
            None => true,
            Some(t) => rate.remaining < t.remaining,
        };
        if replace {
            tightest = Some(rate);
        }
    }
    for (counter_key, kind, _, _, delta) in &buckets {
        let start = bucket_start(now, kind);
        gdb::usage_increment(
            &mut tx,
            counter_key,
            kind,
            start,
            *delta,
            USAGE_COUNTER_SHARDS,
        )
        .await?;
    }
    tx.commit().await?;
    Ok(tightest.unwrap_or(RateInfo {
        limit: 0,
        remaining: 0,
        reset: now.timestamp(),
        retry_after: 1,
    }))
}

// ---------------------------------------------------------------- record pipeline

fn extract_pii(map: &Map<String, Value>, into: &mut Map<String, Value>) -> Map<String, Value> {
    // Returns the map with PII-classified top-level keys removed (values
    // routed to `into` by their canonical lower-case key).
    let mut kept = Map::new();
    for (k, v) in map {
        let lower = k.to_lowercase();
        if PII_KEYS.contains(&lower.as_str()) {
            let canonical = match lower.as_str() {
                "phone_number" => "phone",
                "ip_address" => "ip",
                other => other,
            };
            into.insert(canonical.to_string(), v.clone());
        } else {
            kept.insert(k.clone(), v.clone());
        }
    }
    kept
}

fn redact(map: &Map<String, Value>) -> Value {
    let mut out = Map::new();
    for (k, v) in map {
        match PII_KEYS.contains(&k.to_lowercase().as_str()) {
            true => {
                out.insert(k.clone(), Value::String("[redacted]".to_string()));
            }
            false => {
                out.insert(k.clone(), v.clone());
            }
        }
    }
    Value::Object(out)
}

fn event_type_of(parsed: &ParsedCall) -> Option<String> {
    match parsed.call_type {
        CallType::Track => parsed.event.clone(),
        CallType::Page => Some("page".to_string()),
        CallType::Screen => Some("screen".to_string()),
        CallType::Group => Some("group".to_string()),
        _ => None,
    }
}

fn stored_properties_pre_strip(parsed: &ParsedCall) -> Map<String, Value> {
    match parsed.call_type {
        CallType::Group => {
            let mut m = parsed.properties.clone();
            if let Some(g) = &parsed.group_id {
                m.insert("group_id".to_string(), Value::String(g.clone()));
            }
            m.insert("traits".to_string(), Value::Object(parsed.traits.clone()));
            m
        }
        CallType::Page | CallType::Screen => {
            let mut m = parsed.properties.clone();
            if let Some(n) = &parsed.name {
                m.insert("name".to_string(), Value::String(n.clone()));
            }
            m
        }
        _ => parsed.properties.clone(),
    }
}

enum RecordOutcome {
    Accepted {
        user_id: String,
        quarantined_identity: bool,
    },
    Duplicate,
    SchemaViolation {
        user_id: String,
        errors: Vec<(String, String)>,
    },
}

/// Process one parsed call inside `conn` under a caller-managed savepoint.
/// The caller rolls back to the savepoint on `Duplicate` or error and
/// releases it otherwise.
#[allow(clippy::result_large_err)]
async fn process_record(
    conn: &mut PgConnection,
    keys: &IdentityKeys,
    parsed: &ParsedCall,
    source: &str,
) -> Result<(RecordOutcome, Uuid, Option<String>)> {
    let event_id: Uuid = match &parsed.message_id {
        Some(m) => Uuid::parse_str(m).unwrap_or_else(|_| Uuid::now_v7()),
        None => Uuid::now_v7(),
    };
    let message_id = parsed.message_id.clone();

    // Strict-schema check (read-only) runs before any write.
    let pre_strip = stored_properties_pre_strip(parsed);
    let mut schema_errors: Vec<(String, String)> = Vec::new();
    let mut schema_version: Option<i32> = None;
    if parsed.call_type.writes_event() {
        if let Some(et) = event_type_of(parsed) {
            if let Some((version, schema)) = gdb::active_strict_schema(conn, &et).await? {
                schema_version = Some(version);
                validate_schema(
                    &schema,
                    &Value::Object(pre_strip.clone()),
                    "properties",
                    &mut schema_errors,
                );
            }
        }
    }

    // Dedupe first: a duplicate must produce zero downstream rows.
    let inserted = gdb::insert_dedupe(conn, event_id, message_id.as_deref()).await?;
    if !inserted {
        return Ok((RecordOutcome::Duplicate, event_id, message_id));
    }

    // --- identity resolution
    let mut vault_fields: Map<String, Value> = Map::new();
    let mut identifier_inputs: Vec<IdentifierInput> = Vec::new();
    if let Some(u) = &parsed.user_id {
        identifier_inputs.push(IdentifierInput {
            kind: IdentKind::ExternalId,
            value: u.clone(),
        });
    }
    if let Some(a) = &parsed.anonymous_id {
        identifier_inputs.push(IdentifierInput {
            kind: IdentKind::AnonymousId,
            value: a.clone(),
        });
    }
    if parsed.call_type == CallType::Alias {
        if let Some(prev) = &parsed.previous_id {
            // previousId may be an old anonymous id or an old user id;
            // resolve whichever namespace owns it, else treat as anonymous.
            let as_anon = gdb_lookup_owner(conn, "anonymous_id", prev).await?;
            let kind = match as_anon.is_some() {
                true => IdentKind::AnonymousId,
                false => match gdb_lookup_owner(conn, "external_id", prev).await? {
                    Some(_) => IdentKind::ExternalId,
                    None => IdentKind::AnonymousId,
                },
            };
            let already = identifier_inputs
                .iter()
                .any(|i| i.kind == kind && i.value == *prev);
            if !already {
                identifier_inputs.push(IdentifierInput {
                    kind,
                    value: prev.clone(),
                });
            }
        }
    }
    // PII extraction: traits (identify), properties and context.
    let traits_clean = extract_pii(&parsed.traits, &mut vault_fields);
    let mut props_clean = extract_pii(&pre_strip, &mut vault_fields);
    // Page/screen `name` is the page title, not a person's name: it was
    // copied into properties before stripping, so restore it after.
    if matches!(parsed.call_type, CallType::Page | CallType::Screen) {
        if let Some(n) = &parsed.name {
            props_clean.insert("name".to_string(), Value::String(n.clone()));
        }
    }
    let _context_clean = extract_pii(&parsed.context, &mut vault_fields);

    let mut attr_updates: Option<Map<String, Value>> = None;
    if parsed.call_type == CallType::Identify {
        // email/phone in traits become identifiers of the resolved profile.
        for (key, kind) in [("email", IdentKind::Email), ("phone", IdentKind::Phone)] {
            if let Some(Value::String(v)) = parsed.traits.get(key) {
                identifier_inputs.push(IdentifierInput {
                    kind,
                    value: v.clone(),
                });
            }
        }
        attr_updates = Some(traits_clean.clone());
    }

    let resolution = identity::resolve(
        conn,
        keys,
        &identifier_inputs,
        attr_updates.as_ref(),
        &vault_fields,
        parsed.call_type.trigger(),
    )
    .await?;

    if !schema_errors.is_empty() {
        let et = event_type_of(parsed).unwrap_or_default();
        let errors_json: Vec<Value> = schema_errors
            .iter()
            .map(|(field, message)| {
                serde_json::json!({
                    "field": field,
                    "code": "schema_violation",
                    "message": message,
                })
            })
            .collect();
        let redacted = redact(&pre_strip);
        let canonical_payload =
            serde_json::to_vec(&Value::Object(pre_strip.clone())).unwrap_or_default();
        let digest = sha256_bytes(&canonical_payload);
        gdb::insert_quarantine(
            conn,
            Some(event_id),
            message_id.as_deref(),
            &et,
            schema_version,
            &Value::Array(errors_json),
            &redacted,
            &digest,
        )
        .await?;
        return Ok((
            RecordOutcome::SchemaViolation {
                user_id: resolution.user_id,
                errors: schema_errors,
            },
            event_id,
            message_id,
        ));
    }

    let received_at = gdb::now(conn).await?;
    if parsed.call_type.writes_event() {
        let et = event_type_of(parsed).unwrap_or_default();
        let occurred_at = parsed.timestamp.unwrap_or(received_at);
        let payload = serde_json::json!({
            "event_type": et,
            "properties": Value::Object(props_clean.clone()),
        });
        gdb::insert_event(
            conn,
            occurred_at,
            event_id,
            &resolution.user_id,
            &et,
            &Value::Object(props_clean),
            message_id.as_deref(),
            parsed.anonymous_id.as_deref(),
            source,
        )
        .await?;
        gdb::insert_journey_signal(
            conn,
            event_id,
            &resolution.user_id,
            &et,
            occurred_at,
            &payload,
        )
        .await?;
        idb::insert_dirty_user(conn, &resolution.user_id, "event").await?;
    } else {
        idb::insert_dirty_user(conn, &resolution.user_id, "profile").await?;
    }

    Ok((
        RecordOutcome::Accepted {
            user_id: resolution.user_id,
            quarantined_identity: resolution.quarantined,
        },
        event_id,
        message_id,
    ))
}

async fn gdb_lookup_owner(
    conn: &mut PgConnection,
    kind: &str,
    value: &str,
) -> Result<Option<String>> {
    Ok(idb::find_identifier(conn, kind, value)
        .await?
        .map(|r| r.user_id))
}

fn sha256_bytes(data: &[u8]) -> Vec<u8> {
    use sha2::{Digest, Sha256};
    Sha256::digest(data).to_vec()
}

async fn set_tx_timeouts(conn: &mut PgConnection) {
    let _ = sqlx::query("SET LOCAL statement_timeout = '5s'")
        .execute(&mut *conn)
        .await;
    let _ = sqlx::query("SET LOCAL lock_timeout = '2s'")
        .execute(&mut *conn)
        .await;
    let _ = sqlx::query("SET LOCAL idle_in_transaction_session_timeout = '30s'")
        .execute(&mut *conn)
        .await;
}

async fn savepoint(conn: &mut PgConnection, name: &str) -> Result<()> {
    sqlx::query(&format!("SAVEPOINT {name}"))
        .execute(&mut *conn)
        .await?;
    Ok(())
}

async fn rollback_savepoint(conn: &mut PgConnection, name: &str) -> Result<()> {
    sqlx::query(&format!("ROLLBACK TO SAVEPOINT {name}"))
        .execute(&mut *conn)
        .await?;
    sqlx::query(&format!("RELEASE SAVEPOINT {name}"))
        .execute(&mut *conn)
        .await?;
    Ok(())
}

async fn release_savepoint(conn: &mut PgConnection, name: &str) -> Result<()> {
    sqlx::query(&format!("RELEASE SAVEPOINT {name}"))
        .execute(&mut *conn)
        .await?;
    Ok(())
}

// ---------------------------------------------------------------- single

#[derive(Debug, Clone)]
pub struct SingleAck {
    pub status: u16,
    pub accepted: bool,
    pub quarantined: bool,
    pub event_id: Uuid,
    pub message_id: Option<String>,
    pub user_id: String,
    pub received_at: DateTime<Utc>,
    pub errors: Vec<(String, String)>,
    pub rate: RateInfo,
}

#[allow(clippy::result_large_err)]
pub async fn ingest_single(
    pool: &PgPool,
    keys: &IdentityKeys,
    forced: CallType,
    raw: &Value,
) -> Result<SingleAck> {
    // Concurrent identity creation can deadlock on profile/identifier row
    // locks; the dedupe ledger makes a fresh-transaction retry safe.
    let mut attempt: u32 = 0;
    loop {
        attempt += 1;
        match ingest_single_once(pool, keys, forced, raw).await {
            Err(e) if e.is_retryable() && attempt < TX_RETRY_MAX_ATTEMPTS => {
                tokio::time::sleep(std::time::Duration::from_millis(
                    TX_RETRY_BASE_BACKOFF_MS * u64::from(attempt),
                ))
                .await;
            }
            other => return other,
        }
    }
}

async fn ingest_single_once(
    pool: &PgPool,
    keys: &IdentityKeys,
    forced: CallType,
    raw: &Value,
) -> Result<SingleAck> {
    let now = Utc::now();
    let parsed = parse_call_with_retention(raw, Some(forced), now, event_retention_days())
        .map_err(IngestError::Validation)?;
    let rate = admit(pool, 1, false).await?;
    let mut tx = pool.begin().await?;
    set_tx_timeouts(&mut tx).await;
    savepoint(&mut tx, "sp_single").await?;
    let (outcome, event_id, message_id) = match process_record(&mut tx, keys, &parsed, "http").await
    {
        Ok(v) => v,
        Err(e) => {
            let _ = rollback_savepoint(&mut tx, "sp_single").await;
            tx.rollback().await?;
            return Err(e);
        }
    };
    match outcome {
        RecordOutcome::Duplicate => {
            let _ = rollback_savepoint(&mut tx, "sp_single").await;
            tx.rollback().await?;
            Err(IngestError::Duplicate {
                message_id: message_id.unwrap_or_default(),
            })
        }
        RecordOutcome::SchemaViolation { user_id, errors } => {
            release_savepoint(&mut tx, "sp_single").await?;
            let received_at = gdb::now(&mut tx).await?;
            tx.commit().await?;
            Ok(SingleAck {
                status: 202,
                accepted: false,
                quarantined: true,
                event_id,
                message_id,
                user_id,
                received_at,
                errors,
                rate,
            })
        }
        RecordOutcome::Accepted {
            user_id,
            quarantined_identity,
        } => {
            release_savepoint(&mut tx, "sp_single").await?;
            let received_at = gdb::now(&mut tx).await?;
            tx.commit().await?;
            Ok(SingleAck {
                status: 200,
                accepted: true,
                quarantined: quarantined_identity,
                event_id,
                message_id,
                user_id,
                received_at,
                errors: Vec::new(),
                rate,
            })
        }
    }
}

// ---------------------------------------------------------------- batch

#[derive(Debug, Clone)]
pub struct BatchRecordError {
    pub index: usize,
    pub message_id: Option<String>,
    pub field: String,
    pub code: String,
    pub message: String,
}

#[derive(Debug, Clone)]
pub struct BatchOutcome {
    pub received: usize,
    pub accepted: usize,
    pub duplicates: usize,
    pub rejected: usize,
    pub errors: Vec<BatchRecordError>,
    pub rate: RateInfo,
}

fn raw_message_id(item: &Value) -> Option<String> {
    item.get("messageId")
        .and_then(Value::as_str)
        .map(str::to_string)
}

#[cfg(test)]
#[allow(clippy::items_after_test_module)]
mod tests {
    use super::*;
    use crate::identity as idmod;

    fn test_keys(kdl: PgPool) -> IdentityKeys {
        IdentityKeys {
            pii_hash_key: vec![3u8; 32],
            master_key: vec![7u8; 32],
            kdl,
        }
    }

    #[test]
    fn retryable_classification_matches_transient_conflicts() {
        assert!(is_retryable_message("deadlock detected"));
        assert!(is_retryable_message(
            "could not serialize access due to concurrent update"
        ));
        assert!(is_retryable_message(
            "canceling statement due to lock timeout"
        ));
        assert!(!is_retryable_message("connection refused"));
        let retryable = IngestError::Internal {
            message: "deadlock detected".into(),
            retryable: true,
        };
        assert!(retryable.is_retryable());
        let fatal = IngestError::Internal {
            message: "boom".into(),
            retryable: false,
        };
        assert!(!fatal.is_retryable());
        assert!(!IngestError::Validation(RecordError::invalid("event", "bad")).is_retryable());
    }

    #[test]
    fn retention_window_is_configurable_and_bounded() {
        let now = Utc::now();
        let ten_days_ago = (now - Duration::days(10)).to_rfc3339();
        let raw = serde_json::json!({
            "userId": "u1", "event": "x_y", "timestamp": ten_days_ago
        });
        // 7-day window rejects; 30-day window accepts.
        let rejected = parse_call_with_retention(&raw, Some(CallType::Track), now, 7).err();
        assert_eq!(
            rejected.map(|e| e.code),
            Some("event_out_of_retention".to_string())
        );
        assert!(
            parse_call_with_retention(&raw, Some(CallType::Track), now, 30).is_ok(),
            "10-day-old event is within a 30-day window"
        );
        // Future skew stays at 300s regardless of retention.
        let too_far = (now + Duration::seconds(FUTURE_SKEW_SECONDS + 61)).to_rfc3339();
        let raw_future = serde_json::json!({
            "userId": "u1", "event": "x_y", "timestamp": too_far
        });
        let rejected = parse_call_with_retention(&raw_future, Some(CallType::Track), now, 30).err();
        assert_eq!(
            rejected.map(|e| e.code),
            Some("invalid_timestamp".to_string())
        );
    }

    type BoxErr = std::result::Result<(), Box<dyn std::error::Error>>;

    async fn fresh_db(
    ) -> std::result::Result<Option<open_engage_testkit::TestDb>, Box<dyn std::error::Error>> {
        Ok(open_engage_testkit::TestDb::fresh().await?)
    }

    async fn count(pool: &PgPool, sql: &str) -> i64 {
        let row: (i64,) = sqlx::query_as(sql).fetch_one(pool).await.unwrap_or((0,));
        row.0
    }

    fn track(user: &str, mid: &str) -> Value {
        serde_json::json!({
            "userId": user,
            "event": "cart_item_added",
            "messageId": mid,
            "properties": {"sku": "SKU-1"}
        })
    }

    fn code_of(r: &std::result::Result<ParsedCall, RecordError>) -> String {
        match r {
            Err(e) => e.code.clone(),
            Ok(_) => "ok".to_string(),
        }
    }

    #[test]
    fn parse_rejects_missing_identity_and_bad_timestamps() {
        let now = Utc::now();
        let missing = parse_call(
            &serde_json::json!({"event": "x_y", "messageId": "m1"}),
            Some(CallType::Track),
            now,
        );
        assert_eq!(code_of(&missing), "missing_identity");
        let numeric = parse_call(
            &serde_json::json!({"userId": "u1", "event": "x_y", "timestamp": 123}),
            Some(CallType::Track),
            now,
        );
        assert_eq!(code_of(&numeric), "invalid_payload");
        let garbage = parse_call(
            &serde_json::json!({"userId": "u1", "event": "x_y", "timestamp": "yesterday"}),
            Some(CallType::Track),
            now,
        );
        assert_eq!(code_of(&garbage), "invalid_timestamp");
        let future = (now + Duration::seconds(3600)).to_rfc3339();
        let too_new = parse_call(
            &serde_json::json!({"userId": "u1", "event": "x_y", "timestamp": future}),
            Some(CallType::Track),
            now,
        );
        assert_eq!(code_of(&too_new), "invalid_timestamp");
    }

    #[tokio::test]
    async fn duplicate_message_id_three_times_yields_one_event() -> BoxErr {
        let Some(db) = fresh_db().await? else {
            return Ok(());
        };
        let keys = test_keys(db.pool.clone());
        let first =
            ingest_single(&db.pool, &keys, CallType::Track, &track("u_dup", "m-dup-1")).await?;
        assert_eq!(first.status, 200);
        assert!(first.accepted);
        let second =
            ingest_single(&db.pool, &keys, CallType::Track, &track("u_dup", "m-dup-1")).await;
        match second {
            Err(IngestError::Duplicate { .. }) => {}
            other => return Err(format!("expected duplicate, got {other:?}").into()),
        }
        let different = serde_json::json!({
            "userId": "u_dup", "event": "order_completed", "messageId": "m-dup-1",
            "properties": {"sku": "OTHER"}
        });
        let third = ingest_single(&db.pool, &keys, CallType::Track, &different).await;
        match third {
            Err(IngestError::Duplicate { .. }) => {}
            other => return Err(format!("expected duplicate, got {other:?}").into()),
        }
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM events.events").await,
            1
        );
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await,
            1
        );
        assert_eq!(
            count(
                &db.pool,
                "SELECT count(*) FROM segments.segment_dirty_users"
            )
            .await,
            1
        );
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM journeys.journey_signals").await,
            1
        );
        db.teardown().await;
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_identify_and_track_one_profile() -> BoxErr {
        let Some(db) = fresh_db().await? else {
            return Ok(());
        };
        let keys = test_keys(db.pool.clone());
        let mut futures = Vec::new();
        for i in 0..16 {
            let pool = db.pool.clone();
            let keys = keys.clone();
            let mid = format!("m-conc-{i}");
            futures.push(async move {
                if i % 2 == 0 {
                    let p = serde_json::json!({
                        "userId": "u_conc", "anonymousId": "anon_conc",
                        "messageId": mid, "traits": {"country": "TR"}
                    });
                    ingest_single(&pool, &keys, CallType::Identify, &p).await
                } else {
                    let p = serde_json::json!({
                        "userId": "u_conc", "anonymousId": "anon_conc",
                        "event": "cart_item_added", "messageId": mid,
                        "properties": {"sku": "S"}
                    });
                    ingest_single(&pool, &keys, CallType::Track, &p).await
                }
            });
        }
        let results = futures_util::future::join_all(futures).await;
        for r in &results {
            match r {
                Ok(ack) => assert!(ack.accepted),
                Err(e) => return Err(format!("concurrent ingest failed: {e:?}").into()),
            }
        }
        let profiles = count(
            &db.pool,
            "SELECT count(*) FROM identity.identifiers i \
             JOIN identity.profiles p ON p.user_id = i.user_id \
             WHERE i.identifier_type = 'external_id' AND i.value = 'u_conc' AND p.status = 'active'",
        )
        .await;
        assert_eq!(profiles, 1);
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM events.events").await,
            8
        );
        db.teardown().await;
        Ok(())
    }

    #[tokio::test]
    async fn shared_email_claim_quarantines_without_merge() -> BoxErr {
        let Some(db) = fresh_db().await? else {
            return Ok(());
        };
        let keys = test_keys(db.pool.clone());
        let a = serde_json::json!({
            "userId": "u_a", "messageId": "m-a1",
            "traits": {"email": "shared@example.org"}
        });
        let ack_a = ingest_single(&db.pool, &keys, CallType::Identify, &a).await?;
        assert!(!ack_a.quarantined);
        // B already exists as its own known profile before claiming A's email.
        let b_seed = serde_json::json!({"userId": "u_b", "messageId": "m-b0"});
        let ack_b_seed = ingest_single(&db.pool, &keys, CallType::Identify, &b_seed).await?;
        assert_ne!(ack_a.user_id, ack_b_seed.user_id);
        let b = serde_json::json!({
            "userId": "u_b", "messageId": "m-b1",
            "traits": {"email": "shared@example.org"}
        });
        let ack_b = ingest_single(&db.pool, &keys, CallType::Identify, &b).await?;
        assert!(ack_b.quarantined);
        assert_ne!(ack_a.user_id, ack_b.user_id);
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM identity.merge_log WHERE action = 'quarantine' AND status = 'open'").await,
            1
        );
        assert_eq!(
            count(
                &db.pool,
                "SELECT count(*) FROM identity.identifiers WHERE identifier_type = 'email'"
            )
            .await,
            1
        );
        assert_eq!(
            count(
                &db.pool,
                "SELECT count(*) FROM identity.merge_log WHERE action = 'merge'"
            )
            .await,
            0
        );
        db.teardown().await;
        Ok(())
    }

    #[tokio::test]
    async fn merge_dry_run_writes_nothing_then_unmerge_restores() -> BoxErr {
        let Some(db) = fresh_db().await? else {
            return Ok(());
        };
        let keys = test_keys(db.pool.clone());
        let a1 =
            ingest_single(&db.pool, &keys, CallType::Track, &track("u_target", "m-t1")).await?;
        ingest_single(&db.pool, &keys, CallType::Track, &track("u_target", "m-t2")).await?;
        let b1 =
            ingest_single(&db.pool, &keys, CallType::Track, &track("u_source", "m-s1")).await?;

        let dry = idmod::merge_api(
            &db.pool,
            &b1.user_id,
            &a1.user_id,
            true,
            Some("api_key:test"),
            None,
        )
        .await?;
        assert!(dry.dry_run);
        assert!(dry.merge_id.is_none());
        assert_eq!(dry.moved.events, 1);
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM identity.merge_log").await,
            0
        );
        assert_eq!(
            count(
                &db.pool,
                "SELECT count(*) FROM identity.profiles WHERE status = 'merged'"
            )
            .await,
            0
        );

        let real = idmod::merge_api(
            &db.pool,
            &b1.user_id,
            &a1.user_id,
            false,
            Some("api_key:test"),
            None,
        )
        .await?;
        let merge_id = match real.merge_id {
            Some(id) => id,
            None => return Err("real merge must return merge_id".into()),
        };
        assert_eq!(
            count(&db.pool, &format!("SELECT count(*) FROM identity.profiles WHERE user_id = '{}' AND status = 'merged'", b1.user_id)).await,
            1
        );
        // Source event rows keep their original user_id (merge-group reads).
        assert_eq!(
            count(
                &db.pool,
                &format!(
                    "SELECT count(*) FROM events.events WHERE user_id = '{}'",
                    b1.user_id
                )
            )
            .await,
            1
        );

        let unmerged = idmod::unmerge_api(&db.pool, merge_id, Some("api_key:test"), None).await?;
        assert_eq!(unmerged.source_user_id, b1.user_id);
        assert_eq!(
            count(&db.pool, &format!("SELECT count(*) FROM identity.profiles WHERE user_id = '{}' AND status = 'active'", b1.user_id)).await,
            1
        );
        assert_eq!(
            count(&db.pool, &format!("SELECT count(*) FROM identity.identifiers WHERE user_id = '{}' AND identifier_type = 'external_id' AND value = 'u_source'", b1.user_id)).await,
            1
        );
        // Double unmerge conflicts.
        let again = idmod::unmerge_api(&db.pool, merge_id, Some("api_key:test"), None).await;
        match again {
            Err(idmod::IdentityError::MergeConflict(_)) => {}
            other => return Err(format!("expected merge_conflict, got {other:?}").into()),
        }
        db.teardown().await;
        Ok(())
    }

    #[tokio::test]
    async fn erased_identifier_reingests_as_new_profile_suppression_kept() -> BoxErr {
        let Some(db) = fresh_db().await? else {
            return Ok(());
        };
        let keys = test_keys(db.pool.clone());
        let first = serde_json::json!({
            "userId": "u_erased", "messageId": "m-e1",
            "traits": {"email": "gone@example.org"}
        });
        let ack1 = ingest_single(&db.pool, &keys, CallType::Identify, &first).await?;
        // Simulate the erasure saga's surviving state: hash-only suppression,
        // identity rows gone.
        let hash = idmod::pii_hash_bytes(&keys, "email", "gone@example.org");
        sqlx::query(
            "INSERT INTO delivery.suppressions (channel, recipient_hash, reason, source) \
             VALUES ('email', $1, 'erasure', 'erasure')",
        )
        .bind(&hash)
        .execute(&db.pool)
        .await?;
        sqlx::query("DELETE FROM identity.identifiers WHERE user_id = $1")
            .bind(&ack1.user_id)
            .execute(&db.pool)
            .await?;
        sqlx::query("DELETE FROM identity.pii_vault WHERE user_id = $1")
            .bind(&ack1.user_id)
            .execute(&db.pool)
            .await?;
        sqlx::query("DELETE FROM identity.profiles WHERE user_id = $1")
            .bind(&ack1.user_id)
            .execute(&db.pool)
            .await?;

        let second = serde_json::json!({
            "userId": "u_erased", "messageId": "m-e2",
            "traits": {"email": "gone@example.org"}
        });
        let ack2 = ingest_single(&db.pool, &keys, CallType::Identify, &second).await?;
        assert_ne!(ack1.user_id, ack2.user_id);
        assert_eq!(
            count(
                &db.pool,
                "SELECT count(*) FROM delivery.suppressions WHERE reason = 'erasure'"
            )
            .await,
            1
        );
        db.teardown().await;
        Ok(())
    }

    #[tokio::test]
    async fn batch_partial_errors_shape() -> BoxErr {
        let Some(db) = fresh_db().await? else {
            return Ok(());
        };
        let keys = test_keys(db.pool.clone());
        let items = vec![
            serde_json::json!({"type": "identify", "userId": "u_batch", "messageId": "b-1", "traits": {"country": "TR"}}),
            serde_json::json!({"type": "track", "userId": "u_batch", "event": "cart_item_added", "messageId": "b-2", "properties": {"sku": "S"}}),
            serde_json::json!({"type": "track", "event": "cart_item_added", "messageId": "b-3"}),
            serde_json::json!({"type": "track", "userId": "u_batch", "event": "cart_item_added", "messageId": "b-2", "properties": {"sku": "S2"}}),
        ];
        let out = ingest_batch(&db.pool, &keys, &items).await?;
        assert_eq!(out.received, 4);
        assert_eq!(out.accepted, 2);
        assert_eq!(out.duplicates, 1);
        assert_eq!(out.rejected, 1);
        assert_eq!(out.received, out.accepted + out.duplicates + out.rejected);
        assert_eq!(out.errors.len(), 2);
        assert_eq!(out.errors[0].index, 2);
        assert_eq!(out.errors[0].code, "missing_identity");
        assert_eq!(out.errors[1].index, 3);
        assert_eq!(out.errors[1].code, "duplicate_event");
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM events.events").await,
            1
        );
        db.teardown().await;
        Ok(())
    }

    #[tokio::test]
    async fn quota_tiny_limit_returns_429() -> BoxErr {
        let Some(db) = fresh_db().await? else {
            return Ok(());
        };
        let keys = test_keys(db.pool.clone());
        sqlx::query(
            "INSERT INTO app.limits (limit_key, limit_value) VALUES ('ingest.events_per_minute', 1) \
             ON CONFLICT (limit_key) DO UPDATE SET limit_value = 1",
        )
        .execute(&db.pool)
        .await?;
        ingest_single(&db.pool, &keys, CallType::Track, &track("u_q", "m-q1")).await?;
        let second = ingest_single(&db.pool, &keys, CallType::Track, &track("u_q", "m-q2")).await;
        match second {
            Err(IngestError::RateLimited { code, rate, .. }) => {
                assert_eq!(code, "quota_exceeded");
                assert_eq!(rate.limit, 1);
                assert_eq!(rate.remaining, 0);
                assert!(rate.retry_after >= 1);
            }
            other => return Err(format!("expected rate limited, got {other:?}").into()),
        }
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM events.events").await,
            1
        );
        db.teardown().await;
        Ok(())
    }

    #[tokio::test]
    async fn strict_schema_violation_quarantines() -> BoxErr {
        let Some(db) = fresh_db().await? else {
            return Ok(());
        };
        let keys = test_keys(db.pool.clone());
        sqlx::query(
            "INSERT INTO events.event_schemas (event_type, version, json_schema, mode, status) \
             VALUES ('order_completed', 1, $1, 'strict', 'active')",
        )
        .bind(serde_json::json!({
            "type": "object",
            "required": ["order_id"],
            "properties": {"order_id": {"type": "string"}}
        }))
        .execute(&db.pool)
        .await?;
        let valid = serde_json::json!({
            "userId": "u_schema", "event": "order_completed", "messageId": "s-1",
            "properties": {"order_id": "o_1"}
        });
        let ok = ingest_single(&db.pool, &keys, CallType::Track, &valid).await?;
        assert_eq!(ok.status, 200);
        let invalid = serde_json::json!({
            "userId": "u_schema", "event": "order_completed", "messageId": "s-2",
            "properties": {"order_id": 42, "email": "x@y.org"}
        });
        let bad = ingest_single(&db.pool, &keys, CallType::Track, &invalid).await?;
        assert_eq!(bad.status, 202);
        assert!(!bad.accepted);
        assert!(bad.quarantined);
        assert_eq!(bad.errors[0].0, "properties.order_id");
        assert_eq!(
            count(
                &db.pool,
                "SELECT count(*) FROM events.events WHERE type = 'order_completed'"
            )
            .await,
            1
        );
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM events.event_quarantine").await,
            1
        );
        let leaked = count(
            &db.pool,
            "SELECT count(*) FROM events.event_quarantine WHERE payload_redacted::text LIKE '%x@y.org%'",
        )
        .await;
        assert_eq!(leaked, 0);
        db.teardown().await;
        Ok(())
    }

    #[tokio::test]
    async fn blocked_identifier_and_vault_plaintext_guards() -> BoxErr {
        let Some(db) = fresh_db().await? else {
            return Ok(());
        };
        let keys = test_keys(db.pool.clone());
        let blocked = serde_json::json!({
            "userId": "unknown", "messageId": "blk-1", "traits": {"country": "TR"}
        });
        let r = ingest_single(&db.pool, &keys, CallType::Identify, &blocked).await;
        match r {
            Err(IngestError::Validation(e)) => assert_eq!(e.code, "identifier_blocked"),
            other => return Err(format!("expected identifier_blocked, got {other:?}").into()),
        }
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM identity.profiles").await,
            0
        );

        let good = serde_json::json!({
            "userId": "u_vault", "messageId": "v-1",
            "traits": {"email": "Jane.Doe@Example.ORG", "phone": "+90 555 111 22 33", "country": "TR"}
        });
        let ack = ingest_single(&db.pool, &keys, CallType::Identify, &good).await?;
        assert_eq!(
            count(
                &db.pool,
                "SELECT count(*) FROM identity.identifiers WHERE value LIKE '%jane.doe%'"
            )
            .await,
            0
        );
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM identity.pii_vault WHERE octet_length(nonce) = 12 AND octet_length(auth_tag) = 16 AND wrapped_dek IS NOT NULL AND ciphertext IS NOT NULL").await,
            1
        );
        let masked = idmod::get_profile_view(&db.pool, &keys, &ack.user_id, false, None).await?;
        assert!(!masked.pii_unmasked);
        let email_view = masked.identifiers.iter().find(|i| i.type_ == "email");
        match email_view {
            Some(v) => assert_eq!(v.value, "j***@example.org"),
            None => return Err("email identifier missing".into()),
        }
        let unmasked =
            idmod::get_profile_view(&db.pool, &keys, &ack.user_id, true, Some("api_key:test"))
                .await?;
        let email_view = unmasked.identifiers.iter().find(|i| i.type_ == "email");
        match email_view {
            Some(v) => assert_eq!(v.value, "jane.doe@example.org"),
            None => return Err("email identifier missing".into()),
        }
        let audit = count(
            &db.pool,
            "SELECT count(*) FROM app.audit_log WHERE event_type = 'profile.pii.read_unmasked'",
        )
        .await;
        assert_eq!(audit, 1);
        // PII never lands in attributes.
        assert_eq!(
            count(
                &db.pool,
                "SELECT count(*) FROM identity.profiles WHERE attributes::text LIKE '%jane.doe%'"
            )
            .await,
            0
        );
        db.teardown().await;
        Ok(())
    }

    #[tokio::test]
    async fn anonymous_to_known_association_keeps_profile() -> BoxErr {
        let Some(db) = fresh_db().await? else {
            return Ok(());
        };
        let keys = test_keys(db.pool.clone());
        let anon_track = serde_json::json!({
            "anonymousId": "anon_link_1", "event": "page_view", "messageId": "a-1",
            "properties": {"path": "/"}
        });
        // page_view is not snake-invalid; any track event name works.
        let first = ingest_single(&db.pool, &keys, CallType::Track, &anon_track).await?;
        let identify = serde_json::json!({
            "anonymousId": "anon_link_1", "userId": "u_linked", "messageId": "a-2",
            "traits": {"plan": "pro"}
        });
        let second = ingest_single(&db.pool, &keys, CallType::Identify, &identify).await?;
        assert_eq!(first.user_id, second.user_id);
        assert_eq!(
            count(
                &db.pool,
                "SELECT count(*) FROM identity.profiles WHERE status = 'active'"
            )
            .await,
            1
        );
        db.teardown().await;
        Ok(())
    }
}

#[allow(clippy::result_large_err)]
pub async fn ingest_batch(
    pool: &PgPool,
    keys: &IdentityKeys,
    items: &[Value],
) -> Result<BatchOutcome> {
    let rate = admit(pool, items.len() as i64, true).await?;
    let retention_days = event_retention_days();
    let received = items.len();
    let mut accepted = 0usize;
    let mut duplicates = 0usize;
    let mut rejected = 0usize;
    let mut errors: Vec<BatchRecordError> = Vec::new();

    let mut tx: Option<sqlx::Transaction<'_, sqlx::Postgres>> = None;
    let mut in_chunk = 0usize;
    let mut sp_counter = 0usize;

    for (index, item) in items.iter().enumerate() {
        let item_message_id = raw_message_id(item);
        // Per-item size limit (canonical serialization).
        let size = serde_json::to_vec(item).map(|b| b.len()).unwrap_or(0);
        if size > SINGLE_MAX_BYTES {
            rejected += 1;
            errors.push(BatchRecordError {
                index,
                message_id: item_message_id,
                field: String::new(),
                code: "payload_too_large".to_string(),
                message: format!("item exceeds {SINGLE_MAX_BYTES} bytes"),
            });
            continue;
        }
        let parsed = match parse_call_with_retention(item, None, Utc::now(), retention_days) {
            Ok(p) => p,
            Err(e) => {
                rejected += 1;
                errors.push(BatchRecordError {
                    index,
                    message_id: item_message_id,
                    field: e.field,
                    code: e.code,
                    message: e.message,
                });
                continue;
            }
        };
        if tx.is_none() {
            let mut t = pool.begin().await?;
            set_tx_timeouts(&mut t).await;
            tx = Some(t);
            in_chunk = 0;
        }
        sp_counter += 1;
        let sp_name = format!("sp_{sp_counter}");
        let conn: &mut PgConnection = match tx.as_mut() {
            Some(t) => t,
            None => {
                return Err(IngestError::Internal {
                    message: "ingestion chunk transaction missing".to_string(),
                    retryable: false,
                });
            }
        };
        savepoint(conn, &sp_name).await?;
        let result = process_record(conn, keys, &parsed, "batch").await;
        let (outcome, _event_id, rec_message_id) = match result {
            Ok(v) => v,
            Err(e) => {
                let _ = rollback_savepoint(conn, &sp_name).await;
                if let Some(t) = tx.take() {
                    let _ = t.rollback().await;
                }
                return Err(e);
            }
        };
        match outcome {
            RecordOutcome::Duplicate => {
                rollback_savepoint(conn, &sp_name).await?;
                duplicates += 1;
                errors.push(BatchRecordError {
                    index,
                    message_id: rec_message_id.or(item_message_id),
                    field: "messageId".to_string(),
                    code: "duplicate_event".to_string(),
                    message: "event already accepted within the dedupe window".to_string(),
                });
            }
            RecordOutcome::SchemaViolation { errors: serrs, .. } => {
                release_savepoint(conn, &sp_name).await?;
                rejected += 1;
                for (field, message) in serrs {
                    errors.push(BatchRecordError {
                        index,
                        message_id: rec_message_id.clone().or_else(|| item_message_id.clone()),
                        field,
                        code: "schema_violation".to_string(),
                        message,
                    });
                }
                if errors.iter().filter(|e| e.index == index).count() == 0 {
                    errors.push(BatchRecordError {
                        index,
                        message_id: rec_message_id.or(item_message_id),
                        field: String::new(),
                        code: "schema_violation".to_string(),
                        message: "strict schema violation".to_string(),
                    });
                }
            }
            RecordOutcome::Accepted {
                quarantined_identity,
                ..
            } => {
                release_savepoint(conn, &sp_name).await?;
                accepted += 1;
                if quarantined_identity {
                    errors.push(BatchRecordError {
                        index,
                        message_id: rec_message_id.or(item_message_id),
                        field: String::new(),
                        code: "identity_quarantined".to_string(),
                        message:
                            "identifier conflict quarantined; record accepted under its own profile"
                                .to_string(),
                    });
                }
            }
        }
        in_chunk += 1;
        if in_chunk >= CHUNK_SIZE {
            if let Some(t) = tx.take() {
                t.commit().await?;
            }
            in_chunk = 0;
        }
    }
    if let Some(t) = tx.take() {
        t.commit().await?;
    }
    errors.sort_by_key(|e| e.index);
    Ok(BatchOutcome {
        received,
        accepted,
        duplicates,
        rejected,
        errors,
        rate,
    })
}
