//! WF-001 durable workflow repository.
//!
//! All SQL for workflow definitions, revisions, runs, append-only history and
//! deduped signals lives here. Durable timers/activities reuse DUR-001
//! `ops.tasks` (claim/lease/fencing/backoff) and only need the small workflow
//! specific helpers below. Functions never commit: callers pass `&mut *tx`
//! when an append, task enqueue and run transition must be atomic.

use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::{PgConnection, PgRow};
use sqlx::{Decode, Row, Type};
use uuid::Uuid;

use crate::durable::is_retryable_db_error;

pub const WORKFLOW_TIMER_TASK: &str = "workflow.timer";
pub const WORKFLOW_ACTIVITY_TASK: &str = "workflow.activity";
pub const MAX_HISTORY_PAGE: i64 = 1_000;
pub const MAX_CLAIM_BATCH: usize = 1_000;
pub const MAX_LEASE_MILLIS: i64 = 24 * 60 * 60 * 1_000;
pub const MAX_PAYLOAD_BYTES: usize = 65_536;
pub const MAX_DEFINITION_SPEC_BYTES: usize = 262_144;

/// Sanitized storage failure with stable codes. Raw database detail is never
/// exposed; only retryability is retained for `Db`.
#[derive(Debug, thiserror::Error)]
pub enum WorkflowStoreError {
    #[error("database error")]
    Db { retryable: bool },
    #[error("invalid input: {detail} ({code})")]
    InvalidInput { code: &'static str, detail: String },
    #[error("not found: {detail} ({code})")]
    NotFound { code: &'static str, detail: String },
    #[error("conflict: {detail} ({code})")]
    Conflict { code: &'static str, detail: String },
    #[error("stale lease for {resource} {id}")]
    StaleLease { resource: &'static str, id: String },
}

impl WorkflowStoreError {
    pub fn code(&self) -> &'static str {
        match self {
            WorkflowStoreError::InvalidInput { code, .. }
            | WorkflowStoreError::NotFound { code, .. }
            | WorkflowStoreError::Conflict { code, .. } => code,
            WorkflowStoreError::StaleLease { .. } => "workflow.stale_lease",
            WorkflowStoreError::Db { .. } => "workflow.db_error",
        }
    }

    pub fn retryable(&self) -> bool {
        match self {
            WorkflowStoreError::Db { retryable } => *retryable,
            _ => false,
        }
    }
}

impl From<sqlx::Error> for WorkflowStoreError {
    fn from(error: sqlx::Error) -> Self {
        if let sqlx::Error::Database(db) = &error {
            match db.code().as_deref() {
                Some("23505") => {
                    return WorkflowStoreError::Conflict {
                        code: "workflow.conflict",
                        detail: "unique constraint violated".to_string(),
                    }
                }
                Some("23503") => {
                    return WorkflowStoreError::NotFound {
                        code: "workflow.not_found",
                        detail: "referenced row is missing".to_string(),
                    }
                }
                Some("23514" | "23502") => {
                    return WorkflowStoreError::Conflict {
                        code: "workflow.constraint_violation",
                        detail: "workflow invariant rejected the write".to_string(),
                    }
                }
                _ => {}
            }
        }
        WorkflowStoreError::Db {
            retryable: is_retryable_db_error(&error),
        }
    }
}

fn invalid(code: &'static str, detail: impl Into<String>) -> WorkflowStoreError {
    WorkflowStoreError::InvalidInput {
        code,
        detail: detail.into(),
    }
}

fn col<T>(row: &PgRow, name: &str) -> Result<T, WorkflowStoreError>
where
    T: for<'r> Decode<'r, sqlx::Postgres> + Type<sqlx::Postgres>,
{
    row.try_get(name).map_err(WorkflowStoreError::from)
}

#[derive(Debug, Clone)]
pub struct DefinitionRecord {
    pub definition_id: Uuid,
    pub kind: String,
    pub name: String,
    pub active_revision: Option<i32>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct DefinitionRevisionRecord {
    pub definition_id: Uuid,
    pub revision: i32,
    pub kind: String,
    pub spec: Value,
    pub checksum: [u8; 32],
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct RunRecord {
    pub run_id: Uuid,
    pub definition_id: Uuid,
    pub revision: i32,
    pub input: Value,
    pub correlation_id: Option<String>,
    pub status: String,
    pub current_node_id: Option<String>,
    pub state: Value,
    pub fencing_token: i64,
    pub lease_id: Option<Uuid>,
    pub lease_until: Option<DateTime<Utc>>,
    pub started_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub ended_at: Option<DateTime<Utc>>,
    pub end_reason: Option<String>,
}

#[derive(Debug, Clone)]
pub struct RunLease {
    pub run_id: Uuid,
    pub lease_id: Uuid,
    pub fencing_token: i64,
    pub lease_until: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct ClaimedRun {
    pub run: RunRecord,
    pub lease: RunLease,
}

#[derive(Debug, Clone)]
pub struct SignalRecord {
    pub signal_id: Uuid,
    pub run_id: Uuid,
    pub signal_name: String,
    pub dedupe_key: String,
    pub correlation_id: Option<String>,
    pub payload: Value,
    pub status: String,
    pub received_at: DateTime<Utc>,
    pub processed_at: Option<DateTime<Utc>>,
    pub error: Option<String>,
}

#[derive(Debug, Clone)]
pub struct DeadTaskRecord {
    pub task_id: i64,
    pub task_kind: String,
    pub payload: Value,
    pub attempts: i32,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone)]
pub struct StoredHistoryEvent {
    pub seq: i64,
    pub kind: String,
    pub command_id: Option<Uuid>,
    pub payload: Value,
    pub recorded_at: DateTime<Utc>,
}

const DEFINITION_COLS: &str = "definition_id, kind, name, active_revision, created_at, updated_at";
const REVISION_COLS: &str = "definition_id, revision, kind, spec, checksum, created_at";
const RUN_COLS: &str = "run_id, definition_id, revision, input, correlation_id, status, \
                        current_node_id, state, fencing_token, lease_id, lease_until, started_at, \
                        updated_at, ended_at, end_reason";
const SIGNAL_COLS: &str = "signal_id, run_id, signal_name, dedupe_key, correlation_id, payload, \
                           status, received_at, processed_at, error";

fn definition_from_row(row: &PgRow) -> Result<DefinitionRecord, WorkflowStoreError> {
    Ok(DefinitionRecord {
        definition_id: col(row, "definition_id")?,
        kind: col(row, "kind")?,
        name: col(row, "name")?,
        active_revision: col(row, "active_revision")?,
        created_at: col(row, "created_at")?,
        updated_at: col(row, "updated_at")?,
    })
}

fn revision_from_row(row: &PgRow) -> Result<DefinitionRevisionRecord, WorkflowStoreError> {
    let raw_checksum: Vec<u8> = col(row, "checksum")?;
    let checksum: [u8; 32] =
        raw_checksum
            .try_into()
            .map_err(|_| WorkflowStoreError::InvalidInput {
                code: "workflow.invalid_checksum",
                detail: "stored revision checksum must be 32 bytes".to_string(),
            })?;
    Ok(DefinitionRevisionRecord {
        definition_id: col(row, "definition_id")?,
        revision: col(row, "revision")?,
        kind: col(row, "kind")?,
        spec: col(row, "spec")?,
        checksum,
        created_at: col(row, "created_at")?,
    })
}

fn run_from_row(row: &PgRow) -> Result<RunRecord, WorkflowStoreError> {
    Ok(RunRecord {
        run_id: col(row, "run_id")?,
        definition_id: col(row, "definition_id")?,
        revision: col(row, "revision")?,
        input: col(row, "input")?,
        correlation_id: col(row, "correlation_id")?,
        status: col(row, "status")?,
        current_node_id: col(row, "current_node_id")?,
        state: col(row, "state")?,
        fencing_token: col(row, "fencing_token")?,
        lease_id: col(row, "lease_id")?,
        lease_until: col(row, "lease_until")?,
        started_at: col(row, "started_at")?,
        updated_at: col(row, "updated_at")?,
        ended_at: col(row, "ended_at")?,
        end_reason: col(row, "end_reason")?,
    })
}

fn lease_from_run(run: &RunRecord) -> Result<RunLease, WorkflowStoreError> {
    let lease_id = run.lease_id.ok_or(WorkflowStoreError::StaleLease {
        resource: "run",
        id: run.run_id.to_string(),
    })?;
    let lease_until = run.lease_until.ok_or(WorkflowStoreError::StaleLease {
        resource: "run",
        id: run.run_id.to_string(),
    })?;
    Ok(RunLease {
        run_id: run.run_id,
        lease_id,
        fencing_token: run.fencing_token,
        lease_until,
    })
}

fn claimed_run_from_row(row: &PgRow) -> Result<ClaimedRun, WorkflowStoreError> {
    let run = run_from_row(row)?;
    let lease = lease_from_run(&run)?;
    Ok(ClaimedRun { run, lease })
}

fn signal_from_row(row: &PgRow) -> Result<SignalRecord, WorkflowStoreError> {
    Ok(SignalRecord {
        signal_id: col(row, "signal_id")?,
        run_id: col(row, "run_id")?,
        signal_name: col(row, "signal_name")?,
        dedupe_key: col(row, "dedupe_key")?,
        correlation_id: col(row, "correlation_id")?,
        payload: col(row, "payload")?,
        status: col(row, "status")?,
        received_at: col(row, "received_at")?,
        processed_at: col(row, "processed_at")?,
        error: col(row, "error")?,
    })
}

fn lease_millis(ttl: Duration) -> Result<i64, WorkflowStoreError> {
    let millis = i64::try_from(ttl.as_millis())
        .map_err(|_| invalid("workflow.invalid_lease_ttl", "lease ttl overflow"))?;
    if millis <= 0 || millis > MAX_LEASE_MILLIS {
        return Err(invalid(
            "workflow.invalid_lease_ttl",
            "lease ttl must be positive and at most 24 hours",
        ));
    }
    Ok(millis)
}

fn batch_limit(limit: usize, max: usize) -> Result<i64, WorkflowStoreError> {
    if limit == 0 || limit > max {
        return Err(invalid(
            "workflow.invalid_batch_size",
            format!("limit must be between 1 and {max}"),
        ));
    }
    i64::try_from(limit).map_err(|_| invalid("workflow.invalid_batch_size", "limit overflow"))
}

/// Preflight the exact PostgreSQL canonical JSONB text size before an insert
/// that has database byte checks, so oversized payloads fail before side effects.
pub async fn ensure_jsonb_payload_size(
    conn: &mut PgConnection,
    value: &Value,
    max_bytes: usize,
    label: &str,
) -> Result<(), WorkflowStoreError> {
    let size: i64 = sqlx::query_scalar("SELECT octet_length(($1::jsonb)::text)::bigint")
        .bind(value)
        .fetch_one(&mut *conn)
        .await?;
    let max = i64::try_from(max_bytes).unwrap_or(i64::MAX);
    if size > max {
        return Err(invalid(
            "workflow.payload_too_large",
            format!("{label} exceeds {max_bytes} bytes of stored JSONB text"),
        ));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Definitions and immutable revisions
// ---------------------------------------------------------------------------

pub async fn insert_definition(
    conn: &mut PgConnection,
    definition_id: Uuid,
    kind: &str,
    name: &str,
) -> Result<DefinitionRecord, WorkflowStoreError> {
    let sql = format!(
        "INSERT INTO workflow.definitions (definition_id, kind, name, active_revision) \
         VALUES ($1, $2, $3, NULL) RETURNING {DEFINITION_COLS}"
    );
    let row = sqlx::query(&sql)
        .bind(definition_id)
        .bind(kind)
        .bind(name)
        .fetch_one(conn)
        .await?;
    definition_from_row(&row)
}

pub async fn get_definition(
    conn: &mut PgConnection,
    definition_id: Uuid,
) -> Result<Option<DefinitionRecord>, WorkflowStoreError> {
    let sql =
        format!("SELECT {DEFINITION_COLS} FROM workflow.definitions WHERE definition_id = $1");
    let row = sqlx::query(&sql)
        .bind(definition_id)
        .fetch_optional(conn)
        .await?;
    row.as_ref().map(definition_from_row).transpose()
}

pub async fn lock_definition(
    conn: &mut PgConnection,
    definition_id: Uuid,
) -> Result<Option<DefinitionRecord>, WorkflowStoreError> {
    let sql = format!(
        "SELECT {DEFINITION_COLS} FROM workflow.definitions WHERE definition_id = $1 FOR UPDATE"
    );
    let row = sqlx::query(&sql)
        .bind(definition_id)
        .fetch_optional(conn)
        .await?;
    row.as_ref().map(definition_from_row).transpose()
}

pub async fn get_latest_revision(
    conn: &mut PgConnection,
    definition_id: Uuid,
) -> Result<Option<DefinitionRevisionRecord>, WorkflowStoreError> {
    let sql = format!(
        "SELECT {REVISION_COLS} FROM workflow.definition_revisions \
         WHERE definition_id = $1 ORDER BY revision DESC LIMIT 1"
    );
    let row = sqlx::query(&sql)
        .bind(definition_id)
        .fetch_optional(conn)
        .await?;
    row.as_ref().map(revision_from_row).transpose()
}

pub async fn get_revision(
    conn: &mut PgConnection,
    definition_id: Uuid,
    revision: i32,
) -> Result<Option<DefinitionRevisionRecord>, WorkflowStoreError> {
    let sql = format!(
        "SELECT {REVISION_COLS} FROM workflow.definition_revisions \
         WHERE definition_id = $1 AND revision = $2"
    );
    let row = sqlx::query(&sql)
        .bind(definition_id)
        .bind(revision)
        .fetch_optional(conn)
        .await?;
    row.as_ref().map(revision_from_row).transpose()
}

pub async fn insert_definition_revision(
    conn: &mut PgConnection,
    definition_id: Uuid,
    revision: i32,
    kind: &str,
    spec: &Value,
    checksum: &[u8; 32],
) -> Result<DefinitionRevisionRecord, WorkflowStoreError> {
    let definition = lock_definition(&mut *conn, definition_id)
        .await?
        .ok_or_else(|| WorkflowStoreError::NotFound {
            code: "workflow.definition_not_found",
            detail: "definition does not exist".to_string(),
        })?;
    if definition.kind != kind {
        return Err(WorkflowStoreError::Conflict {
            code: "workflow.kind_mismatch",
            detail: "revision kind must match definition kind".to_string(),
        });
    }
    let latest = get_latest_revision(&mut *conn, definition_id).await?;
    let previous = latest.map(|rev| rev.revision).unwrap_or(0);
    if revision != previous + 1 {
        return Err(WorkflowStoreError::Conflict {
            code: "workflow.revision_conflict",
            detail: "revision must follow the latest revision".to_string(),
        });
    }
    ensure_jsonb_payload_size(
        conn,
        spec,
        MAX_DEFINITION_SPEC_BYTES,
        "definition revision spec",
    )
    .await?;
    let sql = format!(
        "INSERT INTO workflow.definition_revisions \
         (definition_id, revision, kind, spec, checksum) VALUES ($1,$2,$3,$4,$5) \
         RETURNING {REVISION_COLS}"
    );
    let row = sqlx::query(&sql)
        .bind(definition_id)
        .bind(revision)
        .bind(kind)
        .bind(spec)
        .bind(checksum.as_slice())
        .fetch_one(conn)
        .await?;
    revision_from_row(&row)
}

pub async fn set_active_revision(
    conn: &mut PgConnection,
    definition_id: Uuid,
    revision: i32,
) -> Result<DefinitionRecord, WorkflowStoreError> {
    let _definition = lock_definition(&mut *conn, definition_id)
        .await?
        .ok_or_else(|| WorkflowStoreError::NotFound {
            code: "workflow.definition_not_found",
            detail: "definition does not exist".to_string(),
        })?;
    let exists: Option<i32> = sqlx::query_scalar(
        "SELECT revision FROM workflow.definition_revisions \
         WHERE definition_id = $1 AND revision = $2",
    )
    .bind(definition_id)
    .bind(revision)
    .fetch_optional(&mut *conn)
    .await?;
    if exists.is_none() {
        return Err(WorkflowStoreError::NotFound {
            code: "workflow.revision_not_found",
            detail: "revision does not exist".to_string(),
        });
    }
    let sql = format!(
        "UPDATE workflow.definitions SET active_revision = $2, updated_at = now() \
         WHERE definition_id = $1 RETURNING {DEFINITION_COLS}"
    );
    let row = sqlx::query(&sql)
        .bind(definition_id)
        .bind(revision)
        .fetch_one(conn)
        .await?;
    definition_from_row(&row)
}

// ---------------------------------------------------------------------------
// Runs, leases and fencing
// ---------------------------------------------------------------------------

pub async fn database_now(conn: &mut PgConnection) -> Result<DateTime<Utc>, WorkflowStoreError> {
    let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(conn)
        .await?;
    Ok(now)
}

pub async fn create_run(
    conn: &mut PgConnection,
    run_id: Uuid,
    definition_id: Uuid,
    revision: i32,
    input: &Value,
    correlation_id: Option<&str>,
) -> Result<RunRecord, WorkflowStoreError> {
    ensure_jsonb_payload_size(conn, input, MAX_PAYLOAD_BYTES, "run input").await?;
    let sql = format!(
        "INSERT INTO workflow.runs \
         (run_id, definition_id, revision, input, correlation_id, status) \
         VALUES ($1, $2, $3, $4, $5, 'running') RETURNING {RUN_COLS}"
    );
    let row = sqlx::query(&sql)
        .bind(run_id)
        .bind(definition_id)
        .bind(revision)
        .bind(input)
        .bind(correlation_id)
        .fetch_one(conn)
        .await?;
    run_from_row(&row)
}

pub async fn get_run(
    conn: &mut PgConnection,
    run_id: Uuid,
) -> Result<Option<RunRecord>, WorkflowStoreError> {
    let sql = format!("SELECT {RUN_COLS} FROM workflow.runs WHERE run_id = $1");
    let row = sqlx::query(&sql).bind(run_id).fetch_optional(conn).await?;
    row.as_ref().map(run_from_row).transpose()
}

/// Create a run preserving an existing start time (used when adopting a
/// legacy journey run into the workflow runtime).
pub async fn create_run_at(
    conn: &mut PgConnection,
    run_id: Uuid,
    definition_id: Uuid,
    revision: i32,
    input: &Value,
    correlation_id: Option<&str>,
    started_at: DateTime<Utc>,
) -> Result<RunRecord, WorkflowStoreError> {
    ensure_jsonb_payload_size(conn, input, MAX_PAYLOAD_BYTES, "run input").await?;
    let sql = format!(
        "INSERT INTO workflow.runs \
         (run_id, definition_id, revision, input, correlation_id, status, started_at, updated_at) \
         VALUES ($1, $2, $3, $4, $5, 'running', $6, $6) RETURNING {RUN_COLS}"
    );
    let row = sqlx::query(&sql)
        .bind(run_id)
        .bind(definition_id)
        .bind(revision)
        .bind(input)
        .bind(correlation_id)
        .bind(started_at)
        .fetch_one(conn)
        .await?;
    run_from_row(&row)
}

pub async fn lock_run(
    conn: &mut PgConnection,
    run_id: Uuid,
) -> Result<Option<RunRecord>, WorkflowStoreError> {
    let sql = format!("SELECT {RUN_COLS} FROM workflow.runs WHERE run_id = $1 FOR UPDATE");
    let row = sqlx::query(&sql).bind(run_id).fetch_optional(conn).await?;
    row.as_ref().map(run_from_row).transpose()
}

/// Claim up to `limit` due running runs with `FOR UPDATE SKIP LOCKED`,
/// incrementing the fencing token and installing a fresh lease in one
/// statement. Active leases and locked rows are skipped.
pub async fn claim_runs(
    conn: &mut PgConnection,
    lease_id: Uuid,
    lease_ttl: Duration,
    limit: usize,
) -> Result<Vec<ClaimedRun>, WorkflowStoreError> {
    let millis = lease_millis(lease_ttl)?;
    let limit = batch_limit(limit, MAX_CLAIM_BATCH)?;
    let sql = format!(
        "WITH picked AS ( \
             SELECT r.run_id FROM workflow.runs r \
             JOIN workflow.definitions d ON d.definition_id = r.definition_id \
             WHERE d.kind <> 'journey' AND r.status = 'running' \
               AND (r.lease_id IS NULL OR r.lease_until < now()) \
             ORDER BY r.updated_at, r.run_id \
             FOR UPDATE OF r SKIP LOCKED \
             LIMIT $3 \
         ), updated AS ( \
             UPDATE workflow.runs r \
             SET lease_id = $1, \
                 lease_until = now() + make_interval(secs => ($2::bigint / 1000.0)::double precision), \
                 fencing_token = r.fencing_token + 1, \
                 updated_at = now() \
             FROM picked \
             WHERE r.run_id = picked.run_id \
             RETURNING r.* \
         ) \
         SELECT {RUN_COLS} FROM updated ORDER BY updated_at, run_id"
    );
    let rows = sqlx::query(&sql)
        .bind(lease_id)
        .bind(millis)
        .bind(limit)
        .fetch_all(conn)
        .await?;
    rows.iter().map(claimed_run_from_row).collect()
}

/// Clear expired run leases and advance their fencing token so stale workers
/// cannot commit. Returns the number of reclaimed runs.
pub async fn reclaim_expired_runs(
    conn: &mut PgConnection,
    limit: usize,
) -> Result<u64, WorkflowStoreError> {
    let limit = batch_limit(limit, MAX_CLAIM_BATCH)?;
    let result = sqlx::query(
        "WITH stale AS ( \
             SELECT r.run_id FROM workflow.runs r \
             JOIN workflow.definitions d ON d.definition_id = r.definition_id \
             WHERE d.kind <> 'journey' AND r.status IN ('running','waiting') \
               AND r.lease_id IS NOT NULL AND r.lease_until < now() \
             ORDER BY r.lease_until, r.run_id \
             FOR UPDATE OF r SKIP LOCKED \
             LIMIT $1 \
         ) \
         UPDATE workflow.runs r \
         SET lease_id = NULL, \
             lease_until = NULL, \
             fencing_token = r.fencing_token + 1, \
             updated_at = now() \
         FROM stale \
         WHERE r.run_id = stale.run_id",
    )
    .bind(limit)
    .execute(conn)
    .await?;
    Ok(result.rows_affected())
}

/// Kind-filtered run claim so WF-002 journey runs and WF-001 linear runs
/// never steal each other's work.
pub async fn claim_runs_for_kind(
    conn: &mut PgConnection,
    kind: &str,
    lease_id: Uuid,
    lease_ttl: Duration,
    limit: usize,
) -> Result<Vec<ClaimedRun>, WorkflowStoreError> {
    let millis = lease_millis(lease_ttl)?;
    let limit = batch_limit(limit, MAX_CLAIM_BATCH)?;
    let sql = format!(
        "WITH picked AS ( \
             SELECT r.run_id FROM workflow.runs r \
             JOIN workflow.definitions d ON d.definition_id = r.definition_id \
             WHERE d.kind = $4 AND r.status = 'running' \
               AND (r.lease_id IS NULL OR r.lease_until < now()) \
             ORDER BY r.updated_at, r.run_id \
             FOR UPDATE OF r SKIP LOCKED \
             LIMIT $3 \
         ), updated AS ( \
             UPDATE workflow.runs r \
             SET lease_id = $1, \
                 lease_until = now() + make_interval(secs => ($2::bigint / 1000.0)::double precision), \
                 fencing_token = r.fencing_token + 1, \
                 updated_at = now() \
             FROM picked \
             WHERE r.run_id = picked.run_id \
             RETURNING r.* \
         ) \
         SELECT {RUN_COLS} FROM updated ORDER BY updated_at, run_id"
    );
    let rows = sqlx::query(&sql)
        .bind(lease_id)
        .bind(millis)
        .bind(limit)
        .bind(kind)
        .fetch_all(conn)
        .await?;
    rows.iter().map(claimed_run_from_row).collect()
}

/// Kind-filtered expiry reclaim.
pub async fn reclaim_expired_runs_for_kind(
    conn: &mut PgConnection,
    kind: &str,
    limit: usize,
) -> Result<u64, WorkflowStoreError> {
    let limit = batch_limit(limit, MAX_CLAIM_BATCH)?;
    let result = sqlx::query(
        "WITH stale AS ( \
             SELECT r.run_id FROM workflow.runs r \
             JOIN workflow.definitions d ON d.definition_id = r.definition_id \
             WHERE d.kind = $2 AND r.status IN ('running','waiting') \
               AND r.lease_id IS NOT NULL AND r.lease_until < now() \
             ORDER BY r.lease_until, r.run_id \
             FOR UPDATE OF r SKIP LOCKED \
             LIMIT $1 \
         ) \
         UPDATE workflow.runs r \
         SET lease_id = NULL, lease_until = NULL, \
             fencing_token = r.fencing_token + 1, updated_at = now() \
         FROM stale WHERE r.run_id = stale.run_id",
    )
    .bind(limit)
    .bind(kind)
    .execute(conn)
    .await?;
    Ok(result.rows_affected())
}

/// Fenced release for a failed pass: bumps the fencing token so a stale
/// worker cannot commit later while freeing the lease for immediate retry.
pub async fn release_run_lease_fenced(
    conn: &mut PgConnection,
    lease: &RunLease,
) -> Result<bool, WorkflowStoreError> {
    let result = sqlx::query(
        "UPDATE workflow.runs \
         SET lease_id = NULL, lease_until = NULL, \
             fencing_token = fencing_token + 1, updated_at = now() \
         WHERE run_id = $1 AND lease_id = $2 AND fencing_token = $3 \
           AND status NOT IN ('completed','exited','cancelled','failed')",
    )
    .bind(lease.run_id)
    .bind(lease.lease_id)
    .bind(lease.fencing_token)
    .execute(conn)
    .await?;
    Ok(result.rows_affected() == 1)
}

/// Claim a specific nonterminal run for an event (timer/signal/activity)
/// only when it is unlocked and has no active lease. Returns `None` if the
/// run is busy, locked by another worker or already terminal.
pub async fn claim_run_for_event(
    conn: &mut PgConnection,
    run_id: Uuid,
    lease_id: Uuid,
    lease_ttl: Duration,
) -> Result<Option<ClaimedRun>, WorkflowStoreError> {
    let millis = lease_millis(lease_ttl)?;
    let sql = format!(
        "WITH picked AS ( \
             SELECT run_id FROM workflow.runs \
             WHERE run_id = $3 \
               AND status IN ('running','waiting') \
               AND (lease_id IS NULL OR lease_until < now()) \
             FOR UPDATE SKIP LOCKED \
         ), updated AS ( \
             UPDATE workflow.runs r \
             SET lease_id = $1, \
                 lease_until = now() + make_interval(secs => ($2::bigint / 1000.0)::double precision), \
                 fencing_token = r.fencing_token + 1, \
                 updated_at = now() \
             FROM picked \
             WHERE r.run_id = picked.run_id \
             RETURNING r.* \
         ) \
         SELECT {RUN_COLS} FROM updated"
    );
    let row = sqlx::query(&sql)
        .bind(lease_id)
        .bind(millis)
        .bind(run_id)
        .fetch_optional(conn)
        .await?;
    row.as_ref().map(claimed_run_from_row).transpose()
}

/// Steal the lease of a nonterminal run for cancellation, bumping the
/// fencing token so an in-flight worker becomes stale.
pub async fn steal_run_lease(
    conn: &mut PgConnection,
    run_id: Uuid,
    lease_id: Uuid,
    lease_ttl: Duration,
) -> Result<Option<ClaimedRun>, WorkflowStoreError> {
    let millis = lease_millis(lease_ttl)?;
    let sql = format!(
        "UPDATE workflow.runs \
         SET lease_id = $2, \
             lease_until = now() + make_interval(secs => ($3::bigint / 1000.0)::double precision), \
             fencing_token = fencing_token + 1, \
             updated_at = now() \
         WHERE run_id = $1 AND status IN ('running','waiting') \
         RETURNING {RUN_COLS}"
    );
    let row = sqlx::query(&sql)
        .bind(run_id)
        .bind(lease_id)
        .bind(millis)
        .fetch_optional(conn)
        .await?;
    row.as_ref().map(claimed_run_from_row).transpose()
}

/// Extend a live run lease while a handler is still running. Fenced on the
/// current lease/token and live expiry; zero rows is `StaleLease`.
pub async fn extend_run_lease(
    conn: &mut PgConnection,
    lease: &RunLease,
    lease_ttl: Duration,
) -> Result<DateTime<Utc>, WorkflowStoreError> {
    let millis = lease_millis(lease_ttl)?;
    let row: Option<(DateTime<Utc>,)> = sqlx::query_as(
        "UPDATE workflow.runs \
         SET lease_until = now() + make_interval(secs => ($3::bigint / 1000.0)::double precision), \
             updated_at = now() \
         WHERE run_id = $1 AND lease_id = $2 \
           AND fencing_token = $4 \
           AND status NOT IN ('completed','exited','cancelled','failed') \
           AND lease_until IS NOT NULL AND lease_until > now() \
         RETURNING lease_until",
    )
    .bind(lease.run_id)
    .bind(lease.lease_id)
    .bind(millis)
    .bind(lease.fencing_token)
    .fetch_optional(&mut *conn)
    .await?;
    row.map(|(until,)| until)
        .ok_or_else(|| WorkflowStoreError::StaleLease {
            resource: "run",
            id: lease.run_id.to_string(),
        })
}

/// Fenced run transition: updates status/state, clears the lease and sets
/// `ended_at` for terminal states. Requires the current lease, fencing token
/// and an unexpired lease in the same statement.
pub async fn update_run_fenced(
    conn: &mut PgConnection,
    lease: &RunLease,
    status: &str,
    current_node_id: Option<&str>,
    state: &Value,
    end_reason: Option<&str>,
) -> Result<RunRecord, WorkflowStoreError> {
    ensure_jsonb_payload_size(conn, state, MAX_PAYLOAD_BYTES, "run state").await?;
    let sql = format!(
        "UPDATE workflow.runs \
         SET status = $4, \
             current_node_id = $5, \
             state = $6, \
             end_reason = $7, \
             ended_at = CASE WHEN $4 IN ('completed','exited','cancelled','failed') \
                             THEN now() ELSE NULL END, \
             lease_id = NULL, \
             lease_until = NULL, \
             updated_at = now() \
         WHERE run_id = $1 AND lease_id = $2 AND fencing_token = $3 \
           AND status NOT IN ('completed','exited','cancelled','failed') \
           AND lease_until IS NOT NULL AND lease_until > now() \
         RETURNING {RUN_COLS}"
    );
    let row = sqlx::query(&sql)
        .bind(lease.run_id)
        .bind(lease.lease_id)
        .bind(lease.fencing_token)
        .bind(status)
        .bind(current_node_id)
        .bind(state)
        .bind(end_reason)
        .fetch_optional(conn)
        .await?;
    let row = row.ok_or_else(|| WorkflowStoreError::StaleLease {
        resource: "run",
        id: lease.run_id.to_string(),
    })?;
    run_from_row(&row)
}

// ---------------------------------------------------------------------------
// Append-only history
// ---------------------------------------------------------------------------

/// Insert a history event without lease checking (only for `run_started`
/// inside the transaction that creates the run).
pub async fn append_history(
    conn: &mut PgConnection,
    run_id: Uuid,
    seq: i64,
    kind: &str,
    payload: &Value,
    command_id: Option<Uuid>,
) -> Result<(), WorkflowStoreError> {
    ensure_jsonb_payload_size(conn, payload, MAX_PAYLOAD_BYTES, "history payload").await?;
    sqlx::query(
        "INSERT INTO workflow.history_events (run_id, seq, kind, payload, command_id) \
         VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(run_id)
    .bind(seq)
    .bind(kind)
    .bind(payload)
    .bind(command_id)
    .execute(conn)
    .await?;
    Ok(())
}

/// Fenced append: inserts only while the caller still holds a live lease and
/// fencing token on a nonterminal run. Zero affected rows is `StaleLease`.
pub async fn append_history_fenced(
    conn: &mut PgConnection,
    lease: &RunLease,
    seq: i64,
    kind: &str,
    payload: &Value,
    command_id: Option<Uuid>,
) -> Result<(), WorkflowStoreError> {
    ensure_jsonb_payload_size(conn, payload, MAX_PAYLOAD_BYTES, "history payload").await?;
    let result = sqlx::query(
        "INSERT INTO workflow.history_events (run_id, seq, kind, payload, command_id) \
         SELECT r.run_id, $2, $3, $4, $5 \
         FROM workflow.runs r \
         WHERE r.run_id = $1 \
           AND r.lease_id = $6 \
           AND r.fencing_token = $7 \
           AND r.status NOT IN ('completed','exited','cancelled','failed') \
           AND r.lease_until IS NOT NULL \
           AND r.lease_until > now()",
    )
    .bind(lease.run_id)
    .bind(seq)
    .bind(kind)
    .bind(payload)
    .bind(command_id)
    .bind(lease.lease_id)
    .bind(lease.fencing_token)
    .execute(conn)
    .await?;
    if result.rows_affected() != 1 {
        return Err(WorkflowStoreError::StaleLease {
            resource: "run",
            id: lease.run_id.to_string(),
        });
    }
    Ok(())
}

/// Next history sequence number without loading the full history (used by the
/// failure recorder after a poisoned/missing history read).
pub async fn next_history_seq(
    conn: &mut PgConnection,
    run_id: Uuid,
) -> Result<i64, WorkflowStoreError> {
    let next: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(seq), 0) + 1 FROM workflow.history_events WHERE run_id = $1",
    )
    .bind(run_id)
    .fetch_one(conn)
    .await?;
    Ok(next)
}

/// Record the first validated correlation id observed for a run.
pub async fn set_run_correlation_if_missing(
    conn: &mut PgConnection,
    run_id: Uuid,
    correlation_id: Option<&str>,
) -> Result<(), WorkflowStoreError> {
    let Some(correlation_id) = correlation_id else {
        return Ok(());
    };
    sqlx::query(
        "UPDATE workflow.runs SET correlation_id = $2 \
         WHERE run_id = $1 AND correlation_id IS NULL",
    )
    .bind(run_id)
    .bind(correlation_id)
    .execute(conn)
    .await?;
    Ok(())
}

pub async fn list_history_page(
    conn: &mut PgConnection,
    run_id: Uuid,
    after_seq: i64,
    limit: usize,
) -> Result<Vec<StoredHistoryEvent>, WorkflowStoreError> {
    if after_seq < 0 {
        return Err(invalid(
            "workflow.invalid_history_cursor",
            "after_seq must be non-negative",
        ));
    }
    let limit = batch_limit(limit, MAX_HISTORY_PAGE as usize)?;
    let rows = sqlx::query(
        "SELECT seq, kind, command_id, payload, recorded_at \
         FROM workflow.history_events \
         WHERE run_id = $1 AND seq > $2 \
         ORDER BY seq ASC LIMIT $3",
    )
    .bind(run_id)
    .bind(after_seq)
    .bind(limit)
    .fetch_all(conn)
    .await?;
    rows.iter()
        .map(|row| {
            Ok(StoredHistoryEvent {
                seq: col(row, "seq")?,
                kind: col(row, "kind")?,
                command_id: col(row, "command_id")?,
                payload: col(row, "payload")?,
                recorded_at: col(row, "recorded_at")?,
            })
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Deduped signals
// ---------------------------------------------------------------------------

pub async fn insert_signal(
    conn: &mut PgConnection,
    signal_id: Uuid,
    run_id: Uuid,
    signal_name: &str,
    dedupe_key: &str,
    payload: &Value,
    correlation_id: Option<&str>,
) -> Result<(SignalRecord, bool), WorkflowStoreError> {
    ensure_jsonb_payload_size(conn, payload, MAX_PAYLOAD_BYTES, "signal payload").await?;
    let sql = format!(
        "INSERT INTO workflow.signals \
         (signal_id, run_id, signal_name, dedupe_key, correlation_id, payload, status) \
         VALUES ($1, $2, $3, $4, $5, $6, 'pending') \
         ON CONFLICT (dedupe_key) DO NOTHING \
         RETURNING {SIGNAL_COLS}"
    );
    let inserted = sqlx::query(&sql)
        .bind(signal_id)
        .bind(run_id)
        .bind(signal_name)
        .bind(dedupe_key)
        .bind(correlation_id)
        .bind(payload)
        .fetch_optional(&mut *conn)
        .await?;
    if let Some(row) = inserted {
        return Ok((signal_from_row(&row)?, false));
    }
    let existing_sql = format!("SELECT {SIGNAL_COLS} FROM workflow.signals WHERE dedupe_key = $1");
    let row = sqlx::query(&existing_sql)
        .bind(dedupe_key)
        .fetch_one(&mut *conn)
        .await?;
    Ok((signal_from_row(&row)?, true))
}

pub async fn list_pending_signal_ids(
    conn: &mut PgConnection,
    limit: usize,
) -> Result<Vec<Uuid>, WorkflowStoreError> {
    let limit = batch_limit(limit, MAX_CLAIM_BATCH)?;
    let ids: Vec<Uuid> = sqlx::query_scalar(
        "SELECT signal_id FROM workflow.signals \
         WHERE status = 'pending' \
         ORDER BY received_at, signal_id LIMIT $1",
    )
    .bind(limit)
    .fetch_all(conn)
    .await?;
    Ok(ids)
}

pub async fn lock_signal(
    conn: &mut PgConnection,
    signal_id: Uuid,
) -> Result<Option<SignalRecord>, WorkflowStoreError> {
    let sql = format!(
        "SELECT {SIGNAL_COLS} FROM workflow.signals \
         WHERE signal_id = $1 FOR UPDATE SKIP LOCKED"
    );
    let row = sqlx::query(&sql)
        .bind(signal_id)
        .fetch_optional(conn)
        .await?;
    row.as_ref().map(signal_from_row).transpose()
}

pub async fn mark_signal_processed(
    conn: &mut PgConnection,
    signal_id: Uuid,
) -> Result<(), WorkflowStoreError> {
    let result = sqlx::query(
        "UPDATE workflow.signals SET status = 'processed', processed_at = now(), error = NULL \
         WHERE signal_id = $1 AND status = 'pending'",
    )
    .bind(signal_id)
    .execute(conn)
    .await?;
    if result.rows_affected() != 1 {
        return Err(WorkflowStoreError::Conflict {
            code: "workflow.signal_conflict",
            detail: "signal is no longer pending".to_string(),
        });
    }
    Ok(())
}

pub async fn mark_signal_ignored(
    conn: &mut PgConnection,
    signal_id: Uuid,
    reason: &str,
) -> Result<(), WorkflowStoreError> {
    let result = sqlx::query(
        "UPDATE workflow.signals SET status = 'ignored', processed_at = now(), error = $2 \
         WHERE signal_id = $1 AND status = 'pending'",
    )
    .bind(signal_id)
    .bind(reason)
    .execute(conn)
    .await?;
    if result.rows_affected() != 1 {
        return Err(WorkflowStoreError::Conflict {
            code: "workflow.signal_conflict",
            detail: "signal is no longer pending".to_string(),
        });
    }
    Ok(())
}

pub async fn ignore_pending_signals_for_run(
    conn: &mut PgConnection,
    run_id: Uuid,
    reason: &str,
) -> Result<u64, WorkflowStoreError> {
    let result = sqlx::query(
        "UPDATE workflow.signals \
         SET status = 'ignored', processed_at = now(), error = $2 \
         WHERE run_id = $1 AND status = 'pending'",
    )
    .bind(run_id)
    .bind(reason)
    .execute(conn)
    .await?;
    Ok(result.rows_affected())
}

// ---------------------------------------------------------------------------
// Workflow task helpers on DUR-001 ops.tasks
// ---------------------------------------------------------------------------

/// Cancel pending/claimed workflow tasks for a run (used by run cancel).
pub async fn cancel_run_tasks(
    conn: &mut PgConnection,
    run_id: Uuid,
) -> Result<u64, WorkflowStoreError> {
    let result = sqlx::query(
        "UPDATE ops.tasks \
         SET status = 'cancelled', lease_id = NULL, lease_until = NULL, updated_at = now() \
         WHERE payload->>'run_id' = $1 \
           AND kind IN ($2, $3) \
           AND status IN ('pending','claimed')",
    )
    .bind(run_id.to_string())
    .bind(WORKFLOW_TIMER_TASK)
    .bind(WORKFLOW_ACTIVITY_TASK)
    .execute(conn)
    .await?;
    Ok(result.rows_affected())
}

/// Dead timer/activity tasks not yet handled by the sweep. The dead rows stay
/// in `ops.tasks` for observability; `workflow.dead_task_handling` makes the
/// sweep idempotent.
pub async fn list_dead_workflow_task_ids(
    conn: &mut PgConnection,
    limit: usize,
) -> Result<Vec<i64>, WorkflowStoreError> {
    let limit = batch_limit(limit, MAX_CLAIM_BATCH)?;
    let ids: Vec<i64> = sqlx::query_scalar(
        "SELECT t.id FROM ops.tasks t \
         WHERE t.kind IN ($1, $2) AND t.status = 'dead' \
           AND NOT EXISTS ( \
               SELECT 1 FROM workflow.dead_task_handling h WHERE h.task_id = t.id \
           ) \
         ORDER BY t.id LIMIT $3",
    )
    .bind(WORKFLOW_TIMER_TASK)
    .bind(WORKFLOW_ACTIVITY_TASK)
    .bind(limit)
    .fetch_all(conn)
    .await?;
    Ok(ids)
}

pub async fn lock_dead_workflow_task(
    conn: &mut PgConnection,
    task_id: i64,
) -> Result<Option<DeadTaskRecord>, WorkflowStoreError> {
    let row = sqlx::query(
        "SELECT id, kind, payload, attempts, last_error FROM ops.tasks \
         WHERE id = $1 AND kind IN ($2, $3) AND status = 'dead' \
         FOR UPDATE SKIP LOCKED",
    )
    .bind(task_id)
    .bind(WORKFLOW_TIMER_TASK)
    .bind(WORKFLOW_ACTIVITY_TASK)
    .fetch_optional(&mut *conn)
    .await?;
    row.map(|row| {
        Ok(DeadTaskRecord {
            task_id: col(&row, "id")?,
            task_kind: col(&row, "kind")?,
            payload: col(&row, "payload")?,
            attempts: col(&row, "attempts")?,
            last_error: col(&row, "last_error")?,
        })
    })
    .transpose()
}

pub async fn mark_dead_task_handled(
    conn: &mut PgConnection,
    task_id: i64,
    task_kind: &str,
    reason: &str,
) -> Result<bool, WorkflowStoreError> {
    let result = sqlx::query(
        "INSERT INTO workflow.dead_task_handling (task_id, task_kind, reason) \
         VALUES ($1, $2, $3) ON CONFLICT (task_id) DO NOTHING",
    )
    .bind(task_id)
    .bind(task_kind)
    .bind(reason)
    .execute(conn)
    .await?;
    Ok(result.rows_affected() == 1)
}

/// Age in seconds of the oldest due pending workflow task of one kind (0 when
/// none).
pub async fn oldest_due_task_lag_seconds_for_kind(
    conn: &mut PgConnection,
    kind: &str,
) -> Result<i64, WorkflowStoreError> {
    let lag: i64 = sqlx::query_scalar(
        "SELECT COALESCE( \
             GREATEST(EXTRACT(EPOCH FROM (now() - MIN(due_at)))::bigint, 0), 0) \
         FROM ops.tasks \
         WHERE kind = $1 AND status = 'pending' AND due_at <= now()",
    )
    .bind(kind)
    .fetch_one(conn)
    .await?;
    Ok(lag)
}

/// Age in seconds of the oldest due pending workflow task (0 when none).
pub async fn oldest_due_task_lag_seconds(
    conn: &mut PgConnection,
) -> Result<i64, WorkflowStoreError> {
    let lag: i64 = sqlx::query_scalar(
        "SELECT COALESCE( \
             GREATEST(EXTRACT(EPOCH FROM (now() - MIN(due_at)))::bigint, 0), 0) \
         FROM ops.tasks \
         WHERE kind IN ($1, $2) AND status = 'pending' AND due_at <= now()",
    )
    .bind(WORKFLOW_TIMER_TASK)
    .bind(WORKFLOW_ACTIVITY_TASK)
    .fetch_one(conn)
    .await?;
    Ok(lag)
}

pub async fn signals_pending_count(conn: &mut PgConnection) -> Result<i64, WorkflowStoreError> {
    let count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM workflow.signals WHERE status = 'pending'")
            .fetch_one(conn)
            .await?;
    Ok(count)
}

/// Waiting timer/activity runs with no pending or claimed workflow task.
pub async fn stuck_waiting_runs_count(conn: &mut PgConnection) -> Result<i64, WorkflowStoreError> {
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM workflow.runs r \
         WHERE r.status = 'waiting' \
           AND r.state->>'waiting_on' IN ('timer','activity') \
           AND NOT EXISTS ( \
               SELECT 1 FROM ops.tasks t \
               WHERE t.kind IN ($1, $2) \
                 AND t.status IN ('pending','claimed') \
                 AND t.payload->>'run_id' = r.run_id::text \
           )",
    )
    .bind(WORKFLOW_TIMER_TASK)
    .bind(WORKFLOW_ACTIVITY_TASK)
    .fetch_one(conn)
    .await?;
    Ok(count)
}

/// Counts ordered as running, waiting, completed, exited, cancelled, failed.
pub async fn runs_by_status_counts(
    conn: &mut PgConnection,
) -> Result<[u64; 6], WorkflowStoreError> {
    let row = sqlx::query(
        "SELECT \
             COUNT(*) FILTER (WHERE status = 'running')::bigint AS running, \
             COUNT(*) FILTER (WHERE status = 'waiting')::bigint AS waiting, \
             COUNT(*) FILTER (WHERE status = 'completed')::bigint AS completed, \
             COUNT(*) FILTER (WHERE status = 'exited')::bigint AS exited, \
             COUNT(*) FILTER (WHERE status = 'cancelled')::bigint AS cancelled, \
             COUNT(*) FILTER (WHERE status = 'failed')::bigint AS failed \
         FROM workflow.runs",
    )
    .fetch_one(conn)
    .await?;
    let mut counts = [0_u64; 6];
    for (index, name) in [
        "running",
        "waiting",
        "completed",
        "exited",
        "cancelled",
        "failed",
    ]
    .into_iter()
    .enumerate()
    {
        let value: i64 = col(&row, name)?;
        counts[index] = u64::try_from(value).unwrap_or(0);
    }
    Ok(counts)
}

/// Age in seconds of the oldest due pending outbox row (0 when none).
pub async fn outbox_lag_seconds(conn: &mut PgConnection) -> Result<i64, WorkflowStoreError> {
    let lag: i64 = sqlx::query_scalar(
        "SELECT COALESCE( \
             GREATEST(EXTRACT(EPOCH FROM (now() - MIN(available_at)))::bigint, 0), 0) \
         FROM ops.outbox \
         WHERE status = 'pending' AND available_at <= now()",
    )
    .fetch_one(conn)
    .await?;
    Ok(lag)
}
