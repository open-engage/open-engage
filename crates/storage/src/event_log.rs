//! STO-001: transactional event-log append repository.
//!
//! The storage specification calls the row log `events.event_log`; the
//! existing migration chain stores that row log in `events.events`. This
//! repository appends into the existing row log, dedupe ledger, event signal
//! / connector intents and segment dirty markers in the caller's transaction.
//! It never commits or writes outside that transaction.

use std::cmp::Ordering;

use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use sqlx::postgres::PgConnection;
use uuid::Uuid;

use crate::dedupe::{DedupeOutcome, DedupeStore};
use crate::stores::BoxFuture;
use crate::{ingestion, segments, StorageError};

/// Default maximum number of events accepted by one append call.
pub const DEFAULT_MAX_CHUNK_ROWS: usize = 250;
/// Default maximum estimated encoded size accepted by one append call
/// (512,000 bytes, decimal 512 KB, not 524,288 binary KiB).
pub const DEFAULT_MAX_CHUNK_BYTES: usize = 512_000;

const SAVEPOINT_NAME: &str = "sto001_append_chunk";
/// Fixed per-event overhead charged by the chunk byte estimate (identifiers,
/// timestamps, flags and fingerprint marker).
const FIXED_EVENT_OVERHEAD_BYTES: usize = 24;

/// Canonical event ready for transactional append.
#[derive(Debug, Clone, PartialEq)]
pub struct PreparedEvent {
    pub occurred_at: DateTime<Utc>,
    pub event_id: Uuid,
    pub user_id: String,
    pub event_type: String,
    pub properties: Value,
    pub message_id: Option<String>,
    pub anonymous_id: Option<String>,
    pub source: String,
    pub content_version: i16,
    pub content_hash: [u8; 32],
}

/// Bounds applied to every append call. Values cannot exceed the defaults.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppendLimits {
    max_rows: usize,
    max_bytes: usize,
}

impl Default for AppendLimits {
    fn default() -> Self {
        Self {
            max_rows: DEFAULT_MAX_CHUNK_ROWS,
            max_bytes: DEFAULT_MAX_CHUNK_BYTES,
        }
    }
}

impl AppendLimits {
    pub fn new(max_rows: usize, max_bytes: usize) -> Result<Self, AppendError> {
        if max_rows == 0 || max_rows > DEFAULT_MAX_CHUNK_ROWS {
            return Err(AppendError::validation(
                "chunk_row_limit_out_of_range",
                format!("row limit must be between 1 and {DEFAULT_MAX_CHUNK_ROWS}"),
            ));
        }
        if max_bytes == 0 || max_bytes > DEFAULT_MAX_CHUNK_BYTES {
            return Err(AppendError::validation(
                "chunk_byte_limit_out_of_range",
                format!("byte limit must be between 1 and {DEFAULT_MAX_CHUNK_BYTES}"),
            ));
        }
        Ok(Self {
            max_rows,
            max_bytes,
        })
    }

    pub fn max_rows(&self) -> usize {
        self.max_rows
    }

    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }
}

/// Stable rejection code for an individual event in a chunk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AppendRejectCode {
    IdConflict,
    SubjectErased,
}

impl AppendRejectCode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::IdConflict => "id_conflict",
            Self::SubjectErased => "subject_erased",
        }
    }
}

impl std::fmt::Display for AppendRejectCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Per-event outcome of an append call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppendDisposition {
    Accepted,
    Duplicate,
    Rejected(AppendRejectCode),
}

/// Per-event result, returned in deterministic processing order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendEventResult {
    pub event_id: Uuid,
    /// Index of this event in the caller's input slice.
    pub input_index: usize,
    pub disposition: AppendDisposition,
}

/// Outcome of appending one bounded chunk.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AppendOutcome {
    pub results: Vec<AppendEventResult>,
    pub accepted: usize,
    pub duplicates: usize,
    pub rejected: usize,
}

/// Typed append error with stable codes, explicit retryability and no raw
/// database detail (which may contain payload fragments).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AppendError {
    #[error("event append validation failed ({code}): {detail}")]
    Validation { code: &'static str, detail: String },
    #[error("event append failed ({code})")]
    Database {
        code: &'static str,
        sqlstate: Option<String>,
        constraint: Option<String>,
        retryable: bool,
    },
}

impl AppendError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Validation { code, .. } | Self::Database { code, .. } => code,
        }
    }

    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::Database {
                retryable: true,
                ..
            }
        )
    }

    fn validation(code: &'static str, detail: impl Into<String>) -> Self {
        Self::Validation {
            code,
            detail: detail.into(),
        }
    }

    fn from_storage(error: StorageError) -> Self {
        match error {
            StorageError::Db(error) => Self::from_sqlx_error(error),
            StorageError::Runtime(error) => Self::Database {
                code: if error.retryable() {
                    "append_retryable"
                } else {
                    "append_database_error"
                },
                sqlstate: None,
                constraint: None,
                retryable: error.retryable(),
            },
            _ => Self::Database {
                code: "append_database_error",
                sqlstate: None,
                constraint: None,
                retryable: false,
            },
        }
    }

    fn from_sqlx_error(error: sqlx::Error) -> Self {
        match error {
            sqlx::Error::Database(db_error) => {
                let sqlstate = db_error.code().map(|code| code.into_owned());
                let constraint = db_error.constraint().map(str::to_string);
                if constraint.is_some() {
                    return Self::Database {
                        code: "append_constraint_violation",
                        sqlstate,
                        constraint,
                        retryable: false,
                    };
                }
                if sqlstate.as_deref().is_some_and(is_retryable_sqlstate) {
                    return Self::Database {
                        code: "append_retryable",
                        sqlstate,
                        constraint,
                        retryable: true,
                    };
                }
                Self::Database {
                    code: "append_database_error",
                    sqlstate,
                    constraint,
                    retryable: false,
                }
            }
            sqlx::Error::PoolTimedOut
            | sqlx::Error::PoolClosed
            | sqlx::Error::Io(_)
            | sqlx::Error::WorkerCrashed => Self::Database {
                code: "append_database_unavailable",
                sqlstate: None,
                constraint: None,
                retryable: true,
            },
            _ => Self::Database {
                code: "append_database_error",
                sqlstate: None,
                constraint: None,
                retryable: false,
            },
        }
    }
}

/// Transient SQLSTATEs worth retrying in a fresh transaction: serialization
/// failure, deadlock, lock not available, query canceled, connection exception
/// class `08`, insufficient resources class `53`, and server shutdown classes
/// `57P01`/`57P02`/`57P03`.
pub(crate) fn is_retryable_sqlstate(sqlstate: &str) -> bool {
    matches!(
        sqlstate,
        "40001" | "40P01" | "55P03" | "57014" | "57P01" | "57P02" | "57P03"
    ) || sqlstate.starts_with("08")
        || sqlstate.starts_with("53")
}

/// Write side of the raw event log used by the ingestion engine.
pub trait EventLogRepo: Send + Sync {
    /// Append a bounded chunk inside the caller-owned transaction.
    fn append_chunk<'a>(
        &'a self,
        tx: &'a mut PgConnection,
        events: &'a [PreparedEvent],
    ) -> BoxFuture<'a, Result<AppendOutcome, AppendError>>;
}

/// PostgreSQL adapter over the existing `events.events` row log.
#[derive(Debug, Clone)]
pub struct PgEventLogRepo {
    limits: AppendLimits,
    dedupe: DedupeStore,
}

impl Default for PgEventLogRepo {
    fn default() -> Self {
        Self {
            limits: AppendLimits::default(),
            dedupe: DedupeStore::from_env(),
        }
    }
}

impl PgEventLogRepo {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_limits(limits: AppendLimits) -> Self {
        Self {
            limits,
            dedupe: DedupeStore::from_env(),
        }
    }

    pub fn with_dedupe_store(mut self, dedupe: DedupeStore) -> Self {
        self.dedupe = dedupe;
        self
    }

    pub fn limits(&self) -> AppendLimits {
        self.limits
    }

    pub fn dedupe_store(&self) -> DedupeStore {
        self.dedupe
    }
}

impl EventLogRepo for PgEventLogRepo {
    fn append_chunk<'a>(
        &'a self,
        tx: &'a mut PgConnection,
        events: &'a [PreparedEvent],
    ) -> BoxFuture<'a, Result<AppendOutcome, AppendError>> {
        let limits = self.limits;
        let dedupe = self.dedupe;
        Box::pin(async move {
            validate_chunk(limits, events)?;
            if events.is_empty() {
                return Ok(AppendOutcome::default());
            }

            let mut ordered: Vec<usize> = (0..events.len()).collect();
            ordered.sort_by(|&left, &right| {
                compare_events(&events[left], left, &events[right], right)
            });

            ingestion::savepoint(tx, SAVEPOINT_NAME)
                .await
                .map_err(AppendError::from_storage)?;

            let results = match append_rows(tx, events, &ordered, dedupe).await {
                Ok(results) => results,
                Err(error) => {
                    if let Err(rollback) = ingestion::rollback_savepoint(tx, SAVEPOINT_NAME).await {
                        let rollback = AppendError::from_storage(rollback);
                        tracing::warn!(
                            original_error = error.code(),
                            rollback_error = rollback.code(),
                            "event append savepoint rollback failed"
                        );
                        return Err(rollback);
                    }
                    return Err(error);
                }
            };

            ingestion::release_savepoint(tx, SAVEPOINT_NAME)
                .await
                .map_err(AppendError::from_storage)?;

            let accepted = results
                .iter()
                .filter(|result| result.disposition == AppendDisposition::Accepted)
                .count();
            let duplicates = results
                .iter()
                .filter(|result| result.disposition == AppendDisposition::Duplicate)
                .count();
            let rejected = results
                .iter()
                .filter(|result| matches!(result.disposition, AppendDisposition::Rejected(_)))
                .count();
            tracing::debug!(
                rows = events.len(),
                accepted,
                duplicates,
                rejected,
                "event log chunk appended"
            );
            Ok(AppendOutcome {
                results,
                accepted,
                duplicates,
                rejected,
            })
        })
    }
}

async fn append_rows(
    tx: &mut PgConnection,
    events: &[PreparedEvent],
    ordered: &[usize],
    dedupe: DedupeStore,
) -> Result<Vec<AppendEventResult>, AppendError> {
    // STO-008: lock every touched subject shared (sorted, bounded chunk) and
    // read tombstones before any dedupe reservation or event write.
    let mut subjects: Vec<String> = Vec::new();
    for event in events {
        subjects.push(event.user_id.clone());
        if let Some(anonymous) = &event.anonymous_id {
            subjects.push(anonymous.clone());
        }
    }
    subjects.sort();
    subjects.dedup();
    for subject in &subjects {
        crate::advisory::xact_lock_shared(tx, &crate::erasure::subject_lock_key(subject))
            .await
            .map_err(AppendError::from_storage)?;
    }
    let erased_rows: Vec<(String,)> = if subjects.is_empty() {
        Vec::new()
    } else {
        sqlx::query_as(
            "SELECT subject_id FROM identity.erased_subjects \
             WHERE subject_id = ANY($1::text[])",
        )
        .bind(&subjects)
        .fetch_all(&mut *tx)
        .await
        .map_err(AppendError::from_sqlx_error)?
    };
    let erased: std::collections::HashSet<String> =
        erased_rows.into_iter().map(|(id,)| id).collect();

    let mut results = Vec::with_capacity(ordered.len());
    let mut accepted_users: Vec<&str> = Vec::new();
    let mut outbox: Vec<ingestion::EventOutboxIntent<'_>> = Vec::new();
    for &index in ordered {
        let event = &events[index];
        if erased.contains(&event.user_id)
            || event
                .anonymous_id
                .as_deref()
                .is_some_and(|id| erased.contains(id))
        {
            results.push(AppendEventResult {
                event_id: event.event_id,
                input_index: index,
                disposition: AppendDisposition::Rejected(AppendRejectCode::SubjectErased),
            });
            continue;
        }
        let outcome = dedupe
            .check_and_insert(tx, event.clone())
            .await
            .map_err(AppendError::from_storage)?;
        let result_event_id = outcome.winner_event_id().unwrap_or(event.event_id);
        let disposition = match outcome {
            DedupeOutcome::Inserted => {
                ingestion::insert_event(
                    tx,
                    event.occurred_at,
                    event.event_id,
                    &event.user_id,
                    &event.event_type,
                    &event.properties,
                    event.message_id.as_deref(),
                    event.anonymous_id.as_deref(),
                    &event.source,
                )
                .await
                .map_err(AppendError::from_storage)?;
                let payload = json!({
                    "event_type": event.event_type.clone(),
                    "properties": event.properties.clone(),
                });
                ingestion::insert_journey_signal(
                    tx,
                    event.event_id,
                    &event.user_id,
                    &event.event_type,
                    event.occurred_at,
                    &payload,
                )
                .await
                .map_err(AppendError::from_storage)?;
                accepted_users.push(event.user_id.as_str());
                outbox.push(ingestion::EventOutboxIntent {
                    event_id: event.event_id,
                    user_id: &event.user_id,
                    event_type: &event.event_type,
                    occurred_at: event.occurred_at,
                    source: &event.source,
                });
                AppendDisposition::Accepted
            }
            DedupeOutcome::Duplicate { .. } => AppendDisposition::Duplicate,
            DedupeOutcome::ContentConflict { .. } => {
                AppendDisposition::Rejected(AppendRejectCode::IdConflict)
            }
        };
        results.push(AppendEventResult {
            event_id: result_event_id,
            input_index: index,
            disposition,
        });
    }

    ingestion::insert_event_outbox_batch(tx, &outbox)
        .await
        .map_err(AppendError::from_storage)?;
    if !accepted_users.is_empty() {
        segments::mark_dirty_batch(&mut *tx, &accepted_users, &[], "event")
            .await
            .map_err(AppendError::from_storage)?;
    }
    Ok(results)
}

fn compare_events(
    left: &PreparedEvent,
    left_index: usize,
    right: &PreparedEvent,
    right_index: usize,
) -> Ordering {
    (left.occurred_at, left.event_id)
        .cmp(&(right.occurred_at, right.event_id))
        .then_with(|| left_index.cmp(&right_index))
}

fn validate_chunk(limits: AppendLimits, events: &[PreparedEvent]) -> Result<(), AppendError> {
    if events.len() > limits.max_rows {
        return Err(AppendError::validation(
            "chunk_row_limit_exceeded",
            format!(
                "chunk has {} events, limit is {}",
                events.len(),
                limits.max_rows
            ),
        ));
    }
    let mut total = 0usize;
    for event in events {
        total = total.saturating_add(event_encoded_bytes(event));
        if total > limits.max_bytes {
            return Err(AppendError::validation(
                "chunk_byte_limit_exceeded",
                format!("chunk exceeds the {} byte limit", limits.max_bytes),
            ));
        }
    }
    Ok(())
}

fn event_encoded_bytes(event: &PreparedEvent) -> usize {
    let properties_bytes = match serde_json::to_vec(&event.properties) {
        Ok(encoded) => encoded.len(),
        Err(_) => usize::MAX,
    };
    FIXED_EVENT_OVERHEAD_BYTES
        .saturating_add(properties_bytes)
        .saturating_add(event.user_id.len())
        .saturating_add(event.event_type.len())
        .saturating_add(event.message_id.as_deref().map_or(0, str::len))
        .saturating_add(event.anonymous_id.as_deref().map_or(0, str::len))
        .saturating_add(event.source.len())
}
