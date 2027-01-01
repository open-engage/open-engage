use serde_json::Value;

use crate::identity::IdentityError;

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
pub const DEFAULT_BATCH_REQUESTS_PER_SECOND: i64 = 120;
pub const DEFAULT_BATCH_REQUESTS_PER_MINUTE: i64 = 120;
pub const DEFAULT_SINGLE_REQUESTS_PER_SECOND: i64 = 1_200;
pub const DEFAULT_SINGLE_REQUESTS_PER_MINUTE: i64 = 1_200;
/// Provisional deployment-wide byte budget (10 MB/s) [A, pending EXP-008].
pub const DEFAULT_INGEST_BYTES_PER_SECOND: i64 = 10_000_000;
/// In-flight request/byte caps bounded before body allocation.
pub const DEFAULT_MAX_IN_FLIGHT_REQUESTS: i64 = 64;
pub const DEFAULT_MAX_IN_FLIGHT_BYTES: i64 = 16 * 1024 * 1024;
/// Decompression guard defaults (decoding is off unless enabled).
pub const DEFAULT_DECOMPRESSION_MAX_BYTES: usize = 5 * 1024 * 1024;
pub const DEFAULT_DECOMPRESSION_MAX_RATIO: usize = 200;
/// Accurate usage key updated inside commit transactions (not admission).
pub const COMMITTED_EVENTS_COUNTER: &str = "ingest.events.committed";
/// Shard fan-out for sharded usage counters (schema-notes §8).
pub const USAGE_COUNTER_SHARDS: i64 = 10;
/// Fresh-transaction retry budget for transient lock/deadlock conflicts.
pub const TX_RETRY_MAX_ATTEMPTS: u32 = 8;
/// Linear retry backoff step (attempt N waits N * this many milliseconds).
pub const TX_RETRY_BASE_BACKOFF_MS: u64 = 10;

pub const PII_KEYS: [&str; 10] = [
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
    pub(super) fn new(status: u16, code: &str, field: &str, message: &str) -> Self {
        RecordError {
            status,
            code: code.to_string(),
            field: field.to_string(),
            message: message.to_string(),
        }
    }
    pub(super) fn invalid(field: &str, message: &str) -> Self {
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

/// Transient SQLSTATEs worth retrying in a fresh transaction, aligned with
/// STO-001 (`event_log::is_retryable_sqlstate`): serialization failure,
/// deadlock, lock/statement timeout, admin/operator shutdown, and class 08
/// (connection exception) / class 53 (insufficient resources).
pub(super) fn is_retryable_sqlstate(sqlstate: &str) -> bool {
    matches!(
        sqlstate,
        "40001" | "40P01" | "55P03" | "57014" | "57P01" | "57P02" | "57P03"
    ) || sqlstate.starts_with("08")
        || sqlstate.starts_with("53")
}

fn is_retryable_db_error(e: &sqlx::Error) -> bool {
    match e {
        sqlx::Error::Database(db) => db.code().as_deref().is_some_and(is_retryable_sqlstate),
        sqlx::Error::PoolTimedOut
        | sqlx::Error::PoolClosed
        | sqlx::Error::Io(_)
        | sqlx::Error::WorkerCrashed => true,
        _ => false,
    }
}

/// Fallback for error strings flattened upstream (identity engine maps
/// sqlx errors to `Storage(String)` before they reach ingestion).
pub(super) fn is_retryable_message(m: &str) -> bool {
    let lower = m.to_ascii_lowercase();
    m.contains("deadlock detected")
        || m.contains("could not serialize access")
        || m.contains("canceling statement due to")
        || lower.contains("pool timed out")
        || lower.contains("closed pool")
        || lower.contains("pool closed")
        || lower.contains("error communicating with database")
        || lower.contains("worker crashed")
}

impl IngestError {
    /// Stable, PII-safe code for partial receipts and structured logs.
    pub fn code(&self) -> &str {
        match self {
            IngestError::Validation(rec) => rec.code.as_str(),
            IngestError::Duplicate { .. } => "duplicate_event",
            IngestError::RateLimited { code, .. } => code.as_str(),
            IngestError::Internal { message, .. } => message.as_str(),
        }
    }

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
        let retryable = is_retryable_db_error(&e);
        IngestError::Internal {
            retryable,
            message: if retryable {
                "ingest_retryable"
            } else {
                "ingest_database_error"
            }
            .to_string(),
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
            retryable,
            message: if retryable {
                "ingest_retryable"
            } else {
                "ingest_storage_error"
            }
            .to_string(),
        }
    }
}

impl From<open_engage_storage::event_log::AppendError> for IngestError {
    fn from(e: open_engage_storage::event_log::AppendError) -> Self {
        IngestError::Internal {
            retryable: e.is_retryable(),
            message: e.code().to_string(),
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
            IdentityError::Storage(m) => {
                let retryable = is_retryable_message(&m);
                IngestError::Internal {
                    retryable,
                    message: if retryable {
                        "identity_storage_retryable"
                    } else {
                        "identity_storage_error"
                    }
                    .to_string(),
                }
            }
            _ => IngestError::Internal {
                message: "identity_error".to_string(),
                retryable: false,
            },
        }
    }
}

/// Request-level batch caps shared by the public `Ingestor` API and the HTTP
/// handler (ING-001 §8/§13): event count and total encoded batch bytes.
pub fn validate_batch_request_caps(count: usize, bytes: usize) -> Result<()> {
    if count > BATCH_MAX_EVENTS {
        return Err(IngestError::Validation(RecordError::new(
            422,
            "invalid_payload",
            "batch",
            &format!("batch exceeds {BATCH_MAX_EVENTS} items"),
        )));
    }
    if bytes > BATCH_MAX_BYTES {
        return Err(IngestError::Validation(RecordError::new(
            413,
            "payload_too_large",
            "batch",
            &format!("batch exceeds {BATCH_MAX_BYTES} bytes"),
        )));
    }
    Ok(())
}

/// Encoded size of one record, computed once and reused by caps/prevalidation
/// and chunk planning.
pub(super) fn record_encoded_size(record: &Value) -> usize {
    serde_json::to_vec(record)
        .map(|encoded| encoded.len())
        .unwrap_or(0)
}

/// Limits currently enforced live by ingestion admission and mutable from the
/// owner console (versioned app.limits overrides). Other registry values stay
/// read-only until an enforcement path consumes them.
pub const MUTABLE_LIMIT_KEYS: [&str; 8] = [
    "ingest.events_per_second",
    "ingest.events_per_minute",
    "ingest.events_per_hour",
    "ingest.single_requests_per_second",
    "ingest.single_requests_per_minute",
    "ingest.batch_requests_per_second",
    "ingest.batch_requests_per_minute",
    "ingest.bytes_per_second",
];

pub fn is_mutable_limit_key(key: &str) -> bool {
    MUTABLE_LIMIT_KEYS.contains(&key)
}
