//! DUR-002 commit-order-safe checkpoint protocol (Protocol B).
//!
//! Consumers read visible events inside a REPEATABLE READ (or SERIALIZABLE)
//! transaction, apply idempotent effects, and advance a snapshot-horizon
//! watermark with a generation CAS in the same transaction. A bare sequence
//! cursor is never persisted: rows from a transaction that committed late
//! would sit behind the cursor and be skipped forever.
//!
//! EOF semantics: an empty [`VisibleBatch`] with `has_more = false` and
//! `next_horizon_xmin == horizon_xmin` means nothing is currently safe to
//! read, not that the stream is permanently finished. Callers may still
//! commit the equal horizon (which bumps the generation) and poll again.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::PgConnection;

use crate::durable::RuntimeError;

pub const DEFAULT_CHECKPOINT_BATCH: usize = 100;
pub const MAX_CHECKPOINT_BATCH: usize = 1_000;
pub const MAX_METADATA_BYTES: usize = 64 * 1024;
pub const MAX_STREAM_NAME_CHARS: usize = 255;
const MAX_EVENT_KEY_CHARS: usize = 255;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckpointConfig {
    pub max_batch: usize,
}

impl Default for CheckpointConfig {
    fn default() -> Self {
        Self {
            max_batch: DEFAULT_CHECKPOINT_BATCH,
        }
    }
}

/// Stable per-stream checkpoint. `horizon_xmin` is an inclusive lower bound
/// on visible producer transactions; `generation` fences CAS advances.
#[derive(Debug, Clone, PartialEq)]
pub struct Checkpoint {
    pub stream: String,
    pub horizon_xmin: i64,
    pub generation: i64,
    pub metadata: Value,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct NewStreamEvent {
    pub stream: String,
    pub event_key: String,
    pub payload: Value,
}

impl NewStreamEvent {
    pub fn new(stream: impl Into<String>, event_key: impl Into<String>, payload: Value) -> Self {
        Self {
            stream: stream.into(),
            event_key: event_key.into(),
            payload,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct StreamEvent {
    pub stream: String,
    pub seq: i64,
    pub event_key: String,
    pub payload: Value,
    pub producer_xid: i64,
    pub created_at: DateTime<Utc>,
}

/// Ephemeral keyset position within one snapshot; never persisted as a
/// checkpoint cursor. Used to page through a producer xid larger than a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamPage {
    pub producer_xid: i64,
    pub seq: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct VisibleBatch {
    pub checkpoint: Checkpoint,
    pub horizon_xmin: i64,
    pub events: Vec<StreamEvent>,
    pub has_more: bool,
    pub next_page: Option<StreamPage>,
    pub next_horizon_xmin: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CheckpointAdvance {
    pub stream: String,
    pub expected_generation: i64,
    pub expected_horizon_xmin: i64,
    pub snapshot_horizon_xmin: i64,
    pub next_horizon_xmin: i64,
    pub metadata: Option<Value>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CheckpointedStream {
    config: CheckpointConfig,
}

impl CheckpointedStream {
    pub fn new(config: CheckpointConfig) -> Result<Self, RuntimeError> {
        if config.max_batch == 0 || config.max_batch > MAX_CHECKPOINT_BATCH {
            return Err(RuntimeError::invalid(
                "max_batch",
                "runtime.invalid_config",
                format!("must be between 1 and {MAX_CHECKPOINT_BATCH}"),
            ));
        }
        Ok(Self { config })
    }

    pub fn config(&self) -> CheckpointConfig {
        self.config
    }

    /// Create the initial checkpoint (horizon 0, generation 0). Duplicate
    /// creation is an explicit non-retryable conflict.
    pub async fn create_checkpoint(
        &self,
        conn: &mut PgConnection,
        stream: &str,
        metadata: Value,
    ) -> Result<Checkpoint, RuntimeError> {
        validate_stream(stream)?;
        validate_metadata(conn, &metadata).await?;
        let row = sqlx::query_as::<_, CheckpointRow>(
            "INSERT INTO ops.checkpoints (stream, metadata) \
             VALUES ($1, $2) \
             ON CONFLICT (stream) DO NOTHING \
             RETURNING stream, horizon_xmin, generation, metadata, updated_at",
        )
        .bind(stream)
        .bind(&metadata)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or(RuntimeError::Conflict {
            field: "checkpoint",
        })?;
        Ok(row.into_checkpoint())
    }

    /// Load a checkpoint; missing state is a loud error, never a silent reset.
    pub async fn checkpoint(
        &self,
        conn: &mut PgConnection,
        stream: &str,
    ) -> Result<Checkpoint, RuntimeError> {
        validate_stream(stream)?;
        load_checkpoint(conn, stream).await
    }

    /// Append an event; duplicate `(stream, event_key)` is idempotent and
    /// returns the existing event.
    pub async fn append_event(
        &self,
        conn: &mut PgConnection,
        event: NewStreamEvent,
    ) -> Result<StreamEvent, RuntimeError> {
        validate_stream(&event.stream)?;
        validate_event_key(&event.event_key)?;
        validate_payload(conn, &event.payload).await?;
        let inserted = sqlx::query_as::<_, EventRow>(
            "INSERT INTO ops.stream_events (stream, event_key, payload) \
             VALUES ($1, $2, $3) \
             ON CONFLICT (stream, event_key) DO NOTHING \
             RETURNING stream, seq, event_key, payload, producer_xid, created_at",
        )
        .bind(&event.stream)
        .bind(&event.event_key)
        .bind(&event.payload)
        .fetch_optional(&mut *conn)
        .await?;
        if let Some(row) = inserted {
            return Ok(row.into_event());
        }
        let existing = sqlx::query_as::<_, EventRow>(
            "SELECT stream, seq, event_key, payload, producer_xid, created_at \
             FROM ops.stream_events WHERE stream = $1 AND event_key = $2",
        )
        .bind(&event.stream)
        .bind(&event.event_key)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or(RuntimeError::Conflict {
            field: "stream_event",
        })?;
        Ok(existing.into_event())
    }

    /// Read visible events for `stream` inside the caller's REPEATABLE READ or
    /// SERIALIZABLE transaction. Only transactions older than the snapshot
    /// horizon are returned, ordered by `(producer_xid, seq)`.
    pub async fn read_visible(
        &self,
        conn: &mut PgConnection,
        stream: &str,
        limit: usize,
    ) -> Result<VisibleBatch, RuntimeError> {
        validate_stream(stream)?;
        let fetch_limit = validate_limit(self.config, limit)?;
        require_snapshot_isolation(conn).await?;
        let horizon = snapshot_horizon(conn).await?;
        let checkpoint = load_checkpoint(conn, stream).await?;
        let rows = sqlx::query_as::<_, EventRow>(
            "SELECT stream, seq, event_key, payload, producer_xid, created_at \
             FROM ops.stream_events \
             WHERE stream = $1 AND producer_xid >= $2 AND producer_xid < $3 \
             ORDER BY producer_xid, seq \
             LIMIT $4",
        )
        .bind(stream)
        .bind(checkpoint.horizon_xmin)
        .bind(horizon)
        .bind(fetch_limit + 1)
        .fetch_all(&mut *conn)
        .await?;
        Ok(build_batch(checkpoint, horizon, rows, limit))
    }

    /// Continue the current snapshot keyset after `after`. Required when a
    /// single producer transaction has more events than the batch limit.
    pub async fn read_visible_page(
        &self,
        conn: &mut PgConnection,
        stream: &str,
        after: StreamPage,
        limit: usize,
    ) -> Result<VisibleBatch, RuntimeError> {
        validate_stream(stream)?;
        let fetch_limit = validate_limit(self.config, limit)?;
        if after.producer_xid <= 0 || after.seq <= 0 {
            return Err(RuntimeError::invalid(
                "after",
                "runtime.invalid_checkpoint",
                "page position must be positive",
            ));
        }
        require_snapshot_isolation(conn).await?;
        let horizon = snapshot_horizon(conn).await?;
        let checkpoint = load_checkpoint(conn, stream).await?;
        let rows = sqlx::query_as::<_, EventRow>(
            "SELECT stream, seq, event_key, payload, producer_xid, created_at \
             FROM ops.stream_events \
             WHERE stream = $1 AND producer_xid >= $2 AND producer_xid < $3 \
               AND (producer_xid, seq) > ($4, $5) \
             ORDER BY producer_xid, seq \
             LIMIT $6",
        )
        .bind(stream)
        .bind(checkpoint.horizon_xmin)
        .bind(horizon)
        .bind(after.producer_xid)
        .bind(after.seq)
        .bind(fetch_limit + 1)
        .fetch_all(&mut *conn)
        .await?;
        Ok(build_batch(checkpoint, horizon, rows, limit))
    }

    /// Advance the checkpoint with a generation + horizon CAS. Must run in
    /// the same transaction as the consumed effects. A stale generation or
    /// concurrent update returns a retryable checkpoint conflict.
    pub async fn commit_checkpoint(
        &self,
        conn: &mut PgConnection,
        advance: CheckpointAdvance,
    ) -> Result<Checkpoint, RuntimeError> {
        validate_stream(&advance.stream)?;
        validate_advance(&advance)?;
        if let Some(metadata) = advance.metadata.as_ref() {
            validate_metadata(conn, metadata).await?;
        }
        let result = sqlx::query_as::<_, CheckpointRow>(
            "UPDATE ops.checkpoints \
             SET horizon_xmin = $3, \
                 generation = generation + 1, \
                 metadata = COALESCE($4::jsonb, metadata), \
                 updated_at = now() \
             WHERE stream = $1 AND generation = $2 AND horizon_xmin = $5 \
               AND horizon_xmin <= $3 \
             RETURNING stream, horizon_xmin, generation, metadata, updated_at",
        )
        .bind(&advance.stream)
        .bind(advance.expected_generation)
        .bind(advance.next_horizon_xmin)
        .bind(advance.metadata.as_ref())
        .bind(advance.expected_horizon_xmin)
        .fetch_optional(&mut *conn)
        .await;
        match result {
            Ok(Some(row)) => Ok(row.into_checkpoint()),
            Ok(None) => {
                let exists: Option<i32> =
                    sqlx::query_scalar("SELECT 1 FROM ops.checkpoints WHERE stream = $1")
                        .bind(&advance.stream)
                        .fetch_optional(&mut *conn)
                        .await?;
                if exists.is_some() {
                    Err(RuntimeError::CheckpointConflict {
                        stream: advance.stream,
                    })
                } else {
                    Err(RuntimeError::CheckpointMissing {
                        stream: advance.stream,
                    })
                }
            }
            Err(error) if is_serialization_failure(&error) => {
                Err(RuntimeError::CheckpointConflict {
                    stream: advance.stream,
                })
            }
            Err(error) => Err(error.into()),
        }
    }
}

type CheckpointRow = (String, i64, i64, Value, DateTime<Utc>);
type EventRow = (String, i64, String, Value, i64, DateTime<Utc>);

trait CheckpointRowExt {
    fn into_checkpoint(self) -> Checkpoint;
}

impl CheckpointRowExt for CheckpointRow {
    fn into_checkpoint(self) -> Checkpoint {
        let (stream, horizon_xmin, generation, metadata, updated_at) = self;
        Checkpoint {
            stream,
            horizon_xmin,
            generation,
            metadata,
            updated_at,
        }
    }
}

trait EventRowExt {
    fn into_event(self) -> StreamEvent;
}

impl EventRowExt for EventRow {
    fn into_event(self) -> StreamEvent {
        let (stream, seq, event_key, payload, producer_xid, created_at) = self;
        StreamEvent {
            stream,
            seq,
            event_key,
            payload,
            producer_xid,
            created_at,
        }
    }
}

fn build_batch(
    checkpoint: Checkpoint,
    horizon: i64,
    mut rows: Vec<EventRow>,
    limit: usize,
) -> VisibleBatch {
    let has_more = rows.len() > limit;
    let extra_xid = rows.get(limit).map(|row| row.4);
    rows.truncate(limit);
    let events: Vec<StreamEvent> = rows.into_iter().map(EventRowExt::into_event).collect();
    let next_page = if has_more {
        events.last().map(|event| StreamPage {
            producer_xid: event.producer_xid,
            seq: event.seq,
        })
    } else {
        None
    };
    let next_horizon_xmin = match extra_xid {
        Some(xid) => xid.min(horizon),
        None => horizon,
    };
    VisibleBatch {
        checkpoint,
        horizon_xmin: horizon,
        events,
        has_more,
        next_page,
        next_horizon_xmin,
    }
}

async fn load_checkpoint(
    conn: &mut PgConnection,
    stream: &str,
) -> Result<Checkpoint, RuntimeError> {
    let row = sqlx::query_as::<_, CheckpointRow>(
        "SELECT stream, horizon_xmin, generation, metadata, updated_at \
         FROM ops.checkpoints WHERE stream = $1",
    )
    .bind(stream)
    .fetch_optional(&mut *conn)
    .await?;
    row.map(CheckpointRowExt::into_checkpoint)
        .ok_or_else(|| RuntimeError::CheckpointMissing {
            stream: stream.to_string(),
        })
}

async fn require_snapshot_isolation(conn: &mut PgConnection) -> Result<(), RuntimeError> {
    let isolation: String = sqlx::query_scalar("SELECT current_setting('transaction_isolation')")
        .fetch_one(&mut *conn)
        .await?;
    if !matches!(isolation.as_str(), "repeatable read" | "serializable") {
        return Err(RuntimeError::invalid(
            "transaction_isolation",
            "runtime.invalid_isolation",
            "read_visible requires a REPEATABLE READ or SERIALIZABLE transaction",
        ));
    }
    Ok(())
}

async fn snapshot_horizon(conn: &mut PgConnection) -> Result<i64, RuntimeError> {
    let horizon: i64 =
        sqlx::query_scalar("SELECT pg_snapshot_xmin(pg_current_snapshot())::text::bigint")
            .fetch_one(&mut *conn)
            .await?;
    Ok(horizon)
}

fn validate_stream(stream: &str) -> Result<(), RuntimeError> {
    validate_text(
        "stream",
        "runtime.invalid_stream",
        MAX_STREAM_NAME_CHARS,
        stream,
    )
}

fn validate_event_key(event_key: &str) -> Result<(), RuntimeError> {
    validate_text(
        "event_key",
        "runtime.invalid_event_key",
        MAX_EVENT_KEY_CHARS,
        event_key,
    )
}

fn validate_text(
    field: &'static str,
    code: &'static str,
    max_chars: usize,
    value: &str,
) -> Result<(), RuntimeError> {
    if value.trim().is_empty() {
        return Err(RuntimeError::invalid(field, code, "must not be empty"));
    }
    if value.chars().count() > max_chars {
        return Err(RuntimeError::invalid(
            field,
            code,
            format!("must be at most {max_chars} characters"),
        ));
    }
    Ok(())
}

fn validate_limit(config: CheckpointConfig, limit: usize) -> Result<i64, RuntimeError> {
    if limit == 0 || limit > config.max_batch {
        return Err(RuntimeError::invalid(
            "limit",
            "runtime.invalid_batch_size",
            format!("must be between 1 and {}", config.max_batch),
        ));
    }
    i64::try_from(limit)
        .map_err(|_| RuntimeError::invalid("limit", "runtime.invalid_batch_size", "limit overflow"))
}

fn validate_advance(advance: &CheckpointAdvance) -> Result<(), RuntimeError> {
    if advance.expected_generation < 0
        || advance.expected_horizon_xmin < 0
        || advance.snapshot_horizon_xmin < 0
        || advance.next_horizon_xmin < 0
    {
        return Err(RuntimeError::invalid(
            "checkpoint",
            "runtime.invalid_checkpoint",
            "generation and horizons must be non-negative",
        ));
    }
    if advance.expected_horizon_xmin > advance.snapshot_horizon_xmin {
        return Err(RuntimeError::invalid(
            "checkpoint",
            "runtime.invalid_checkpoint",
            "expected horizon is beyond the captured snapshot horizon",
        ));
    }
    if advance.next_horizon_xmin < advance.expected_horizon_xmin {
        return Err(RuntimeError::invalid(
            "checkpoint",
            "runtime.invalid_checkpoint",
            "horizon must not move backwards",
        ));
    }
    if advance.next_horizon_xmin > advance.snapshot_horizon_xmin {
        return Err(RuntimeError::invalid(
            "checkpoint",
            "runtime.invalid_checkpoint",
            "horizon must not advance past the captured snapshot horizon",
        ));
    }
    Ok(())
}

async fn validate_metadata(conn: &mut PgConnection, metadata: &Value) -> Result<(), RuntimeError> {
    let (is_object, bytes): (bool, i64) = sqlx::query_as(
        "SELECT jsonb_typeof($1::jsonb) = 'object', octet_length($1::jsonb::text)::bigint",
    )
    .bind(metadata)
    .fetch_one(&mut *conn)
    .await?;
    if !is_object {
        return Err(RuntimeError::invalid(
            "metadata",
            "runtime.invalid_metadata",
            "must be a JSON object",
        ));
    }
    let limit = i64::try_from(MAX_METADATA_BYTES).map_err(|_| {
        RuntimeError::invalid(
            "metadata",
            "runtime.invalid_metadata",
            "metadata size limit overflow",
        )
    })?;
    if bytes > limit {
        return Err(RuntimeError::invalid(
            "metadata",
            "runtime.invalid_metadata",
            format!("metadata is {bytes} bytes as jsonb text; limit is {limit}"),
        ));
    }
    Ok(())
}

async fn validate_payload(conn: &mut PgConnection, payload: &Value) -> Result<(), RuntimeError> {
    let bytes: i64 = sqlx::query_scalar("SELECT octet_length($1::jsonb::text)::bigint")
        .bind(payload)
        .fetch_one(&mut *conn)
        .await?;
    let limit = i64::try_from(MAX_METADATA_BYTES).map_err(|_| {
        RuntimeError::invalid(
            "payload",
            "runtime.invalid_payload_size",
            "payload size limit overflow",
        )
    })?;
    if bytes > limit {
        return Err(RuntimeError::invalid(
            "payload",
            "runtime.invalid_payload_size",
            format!("payload is {bytes} bytes as jsonb text; limit is {limit}"),
        ));
    }
    Ok(())
}

fn is_serialization_failure(error: &sqlx::Error) -> bool {
    matches!(
        error,
        sqlx::Error::Database(db) if db.code().as_deref() == Some("40001")
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_bounds_are_enforced() {
        assert_eq!(
            CheckpointedStream::new(CheckpointConfig { max_batch: 0 })
                .err()
                .map(|e| e.code()),
            Some("runtime.invalid_config")
        );
        assert_eq!(
            CheckpointedStream::new(CheckpointConfig {
                max_batch: MAX_CHECKPOINT_BATCH + 1,
            })
            .err()
            .map(|e| e.code()),
            Some("runtime.invalid_config")
        );
        let stream = CheckpointedStream::default();
        assert_eq!(stream.config().max_batch, DEFAULT_CHECKPOINT_BATCH);
    }

    #[test]
    fn error_codes_and_retryability_are_explicit() {
        let missing = RuntimeError::CheckpointMissing {
            stream: "secret-stream".to_string(),
        };
        assert_eq!(missing.code(), "runtime.checkpoint_missing");
        assert!(!missing.retryable());
        assert_eq!(missing.to_string(), "checkpoint state missing");
        assert!(!missing.to_string().contains("secret-stream"));
        let conflict = RuntimeError::CheckpointConflict {
            stream: "secret-stream".to_string(),
        };
        assert_eq!(conflict.code(), "runtime.checkpoint_conflict");
        assert!(conflict.retryable());
        assert_eq!(conflict.to_string(), "checkpoint conflict");
        assert!(!conflict.to_string().contains("secret-stream"));
    }
}
