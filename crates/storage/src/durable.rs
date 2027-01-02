//! Durable runtime primitives: transactional outbox, task queue, leases,
//! fencing tokens and timers (DUR-001).
//!
//! All SQL is here and uses PostgreSQL `now()` exclusively for lease and
//! backoff timing. Callers pass an open transaction (`&mut *tx`) when the
//! mutation must commit atomically with local effects or outbox rows; these
//! functions never commit. Every worker mutation validates
//! `id + lease_id + fencing_token + status = 'claimed'` in the same statement,
//! and zero affected rows is surfaced as [`RuntimeError::StaleLease`].

use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::PgRow;
use sqlx::{PgConnection, Row};
use uuid::Uuid;

pub const DEFAULT_MAX_PAYLOAD_BYTES: usize = 64 * 1024;
pub const MAX_PAYLOAD_BYTES: usize = 64 * 1024;
pub const MAX_BATCH_SIZE: usize = 1_000;
pub const MAX_LEASE_TTL: Duration = Duration::from_secs(24 * 60 * 60);
pub const MAX_ATTEMPTS_LIMIT: i32 = 100;
pub const DEFAULT_MAX_ATTEMPTS: i32 = 8;
pub const MAX_ERROR_BYTES: usize = 2_048;
const MAX_NAME_CHARS: usize = 255;
const MAX_BACKOFF_EXPONENT: i32 = 30;

/// Cap for lease/backoff and worker-supplied payload/batch bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeConfig {
    pub max_payload_bytes: usize,
    pub max_batch: usize,
    pub max_lease_ttl: Duration,
    pub default_max_attempts: i32,
    pub backoff: BackoffPolicy,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            max_payload_bytes: DEFAULT_MAX_PAYLOAD_BYTES,
            max_batch: 100,
            max_lease_ttl: MAX_LEASE_TTL,
            default_max_attempts: DEFAULT_MAX_ATTEMPTS,
            backoff: BackoffPolicy::default(),
        }
    }
}

/// Deterministic exponential backoff: `base * 2^(attempts - 1)`, capped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackoffPolicy {
    pub base: Duration,
    pub cap: Duration,
}

impl Default for BackoffPolicy {
    fn default() -> Self {
        Self {
            base: Duration::from_secs(1),
            cap: Duration::from_secs(5 * 60),
        }
    }
}

/// Deterministic backoff delay for a consumed attempt (1-based).
pub fn backoff_delay(attempts: i32, policy: BackoffPolicy) -> Duration {
    let exponent = (attempts.max(1) - 1).min(MAX_BACKOFF_EXPONENT) as u32;
    let multiplier = 1_u128 << exponent;
    let base_ms = policy.base.as_millis();
    let cap_ms = policy.cap.as_millis();
    let delay_ms = base_ms.saturating_mul(multiplier).min(cap_ms);
    let millis = u64::try_from(delay_ms).unwrap_or(u64::MAX);
    Duration::from_millis(millis)
}

/// Typed repository error with stable problem codes and explicit retryability.
#[derive(Debug, thiserror::Error)]
pub enum RuntimeError {
    /// Sanitized database failure: raw driver/server detail is discarded and
    /// only the retryability classification is retained.
    #[error("database error")]
    Db { retryable: bool },
    #[error("invalid {field}: {detail} ({code})")]
    InvalidInput {
        field: &'static str,
        code: &'static str,
        detail: String,
    },
    #[error("stale lease for record {task_id}")]
    StaleLease { task_id: i64 },
    #[error("enqueue conflict could not be resolved for {field}")]
    Conflict { field: &'static str },
    #[error("checkpoint state missing")]
    CheckpointMissing { stream: String },
    #[error("checkpoint conflict")]
    CheckpointConflict { stream: String },
}

impl RuntimeError {
    pub(crate) fn invalid(
        field: &'static str,
        code: &'static str,
        detail: impl Into<String>,
    ) -> RuntimeError {
        RuntimeError::InvalidInput {
            field,
            code,
            detail: detail.into(),
        }
    }

    /// Stable machine-readable problem code.
    pub fn code(&self) -> &'static str {
        match self {
            RuntimeError::Db { .. } => "runtime.db_error",
            RuntimeError::InvalidInput { code, .. } => code,
            RuntimeError::StaleLease { .. } => "runtime.stale_lease",
            RuntimeError::Conflict { .. } => "runtime.conflict",
            RuntimeError::CheckpointMissing { .. } => "runtime.checkpoint_missing",
            RuntimeError::CheckpointConflict { .. } => "runtime.checkpoint_conflict",
        }
    }

    /// Whether retrying the same call later may succeed. Validation, stale
    /// leases and unresolved conflicts are never silently retried.
    pub fn retryable(&self) -> bool {
        match self {
            RuntimeError::Db { retryable } => *retryable,
            RuntimeError::CheckpointConflict { .. } => true,
            RuntimeError::InvalidInput { .. }
            | RuntimeError::StaleLease { .. }
            | RuntimeError::Conflict { .. }
            | RuntimeError::CheckpointMissing { .. } => false,
        }
    }
}

impl From<sqlx::Error> for RuntimeError {
    fn from(error: sqlx::Error) -> Self {
        Self::Db {
            retryable: is_retryable_db_error(&error),
        }
    }
}

pub(crate) fn is_retryable_db_error(error: &sqlx::Error) -> bool {
    match error {
        sqlx::Error::Io(_)
        | sqlx::Error::PoolTimedOut
        | sqlx::Error::PoolClosed
        | sqlx::Error::WorkerCrashed => true,
        sqlx::Error::Database(db) => match db.code().as_deref() {
            Some(code) => {
                code.starts_with("08")
                    || code.starts_with("53")
                    || matches!(
                        code,
                        "40001" | "40P01" | "55P03" | "57014" | "57P01" | "57P02" | "57P03"
                    )
            }
            None => false,
        },
        _ => false,
    }
}

/// Fencing lease returned by claim and required by every worker mutation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Lease {
    pub task_id: i64,
    pub lease_id: Uuid,
    pub fencing_token: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnqueueOutcome {
    Enqueued(i64),
    Deduplicated(i64),
}

impl EnqueueOutcome {
    pub fn id(self) -> i64 {
        match self {
            EnqueueOutcome::Enqueued(id) | EnqueueOutcome::Deduplicated(id) => id,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailOutcome {
    Retried { due_at: DateTime<Utc> },
    Dead,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReclaimOutcome {
    pub requeued: u64,
    pub dead: u64,
}

#[derive(Debug, Clone)]
pub struct NewTask {
    pub kind: String,
    pub payload: Value,
    pub dedupe_key: Option<String>,
    pub due_at: Option<DateTime<Utc>>,
    pub max_attempts: Option<i32>,
    pub priority: i16,
}

impl NewTask {
    pub fn new(kind: impl Into<String>, payload: Value) -> Self {
        Self {
            kind: kind.into(),
            payload,
            dedupe_key: None,
            due_at: None,
            max_attempts: None,
            priority: 0,
        }
    }

    pub fn dedupe_key(mut self, key: impl Into<String>) -> Self {
        self.dedupe_key = Some(key.into());
        self
    }

    pub fn due_at(mut self, due_at: DateTime<Utc>) -> Self {
        self.due_at = Some(due_at);
        self
    }

    pub fn max_attempts(mut self, max_attempts: i32) -> Self {
        self.max_attempts = Some(max_attempts);
        self
    }

    pub fn priority(mut self, priority: i16) -> Self {
        self.priority = priority;
        self
    }
}

#[derive(Debug, Clone)]
pub struct ClaimedTask {
    pub lease: Lease,
    pub kind: String,
    pub payload: Value,
    pub attempts: i32,
    pub max_attempts: i32,
    pub due_at: DateTime<Utc>,
    pub priority: i16,
    pub lease_until: DateTime<Utc>,
}

#[derive(Debug, Clone, Default)]
pub struct Completion {
    pub outbox: Vec<NewOutbox>,
}

impl Completion {
    pub fn done() -> Self {
        Self::default()
    }

    pub fn with_outbox(outbox: Vec<NewOutbox>) -> Self {
        Self { outbox }
    }
}

#[derive(Debug, Clone)]
pub struct Failure {
    pub error: String,
    pub permanent: bool,
}

impl Failure {
    pub fn transient(error: impl Into<String>) -> Self {
        Self {
            error: error.into(),
            permanent: false,
        }
    }

    pub fn permanent(error: impl Into<String>) -> Self {
        Self {
            error: error.into(),
            permanent: true,
        }
    }
}

#[derive(Debug, Clone)]
pub struct NewOutbox {
    pub topic: String,
    pub payload: Value,
    pub dedupe_key: Option<String>,
    pub available_at: Option<DateTime<Utc>>,
}

impl NewOutbox {
    pub fn new(topic: impl Into<String>, payload: Value) -> Self {
        Self {
            topic: topic.into(),
            payload,
            dedupe_key: None,
            available_at: None,
        }
    }

    pub fn dedupe_key(mut self, key: impl Into<String>) -> Self {
        self.dedupe_key = Some(key.into());
        self
    }

    pub fn available_at(mut self, available_at: DateTime<Utc>) -> Self {
        self.available_at = Some(available_at);
        self
    }
}

#[derive(Debug, Clone)]
pub struct ClaimedOutbox {
    pub lease: Lease,
    pub topic: String,
    pub payload: Value,
    pub attempts: i32,
    pub available_at: DateTime<Utc>,
    pub lease_until: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct TaskQueue {
    config: RuntimeConfig,
}

impl TaskQueue {
    pub fn new(config: RuntimeConfig) -> Result<Self, RuntimeError> {
        validate_config(&config)?;
        Ok(Self { config })
    }

    pub fn config(&self) -> RuntimeConfig {
        self.config
    }

    /// Enqueue a task/timer. Pass `&mut *tx` to commit atomically with the
    /// triggering domain write. A duplicate `(kind, dedupe_key)` returns the
    /// existing row id without modifying it.
    pub async fn enqueue(
        &self,
        conn: &mut PgConnection,
        task: NewTask,
    ) -> Result<EnqueueOutcome, RuntimeError> {
        validate_name("kind", "runtime.invalid_kind", &task.kind)?;
        validate_payload(&self.config, &mut *conn, &task.payload).await?;
        validate_dedupe_key(task.dedupe_key.as_deref())?;
        let max_attempts = task
            .max_attempts
            .unwrap_or(self.config.default_max_attempts);
        validate_max_attempts(max_attempts)?;

        let inserted: Option<i64> = sqlx::query_scalar(
            "INSERT INTO ops.tasks (kind, payload, dedupe_key, due_at, max_attempts, priority) \
             VALUES ($1, $2, $3, COALESCE($4, now()), $5, $6) \
             ON CONFLICT (kind, dedupe_key) DO NOTHING \
             RETURNING id",
        )
        .bind(task.kind.as_str())
        .bind(&task.payload)
        .bind(task.dedupe_key.as_deref())
        .bind(task.due_at)
        .bind(max_attempts)
        .bind(task.priority)
        .fetch_optional(&mut *conn)
        .await?;
        match inserted {
            Some(id) => Ok(EnqueueOutcome::Enqueued(id)),
            None => {
                let key = task
                    .dedupe_key
                    .as_deref()
                    .ok_or(RuntimeError::Conflict { field: "task" })?;
                let existing: Option<i64> = sqlx::query_scalar(
                    "SELECT id FROM ops.tasks WHERE kind = $1 AND dedupe_key = $2",
                )
                .bind(task.kind.as_str())
                .bind(key)
                .fetch_optional(&mut *conn)
                .await?;
                match existing {
                    Some(id) => Ok(EnqueueOutcome::Deduplicated(id)),
                    None => Err(RuntimeError::Conflict { field: "task" }),
                }
            }
        }
    }

    /// Claim up to `limit` due tasks for `kind` with `FOR UPDATE SKIP LOCKED`
    /// ordering by priority then due date, incrementing attempts and fencing
    /// token atomically in the same statement.
    pub async fn claim(
        &self,
        conn: &mut PgConnection,
        kind: &str,
        lease_ttl: Duration,
        limit: usize,
    ) -> Result<Vec<ClaimedTask>, RuntimeError> {
        validate_name("kind", "runtime.invalid_kind", kind)?;
        validate_batch(&self.config, limit)?;
        let lease_ms = validate_lease_ttl(lease_ttl, self.config.max_lease_ttl)?;
        self.claim_inner(conn, kind, lease_ms, limit, None).await
    }

    /// Claim only the listed due tasks for `kind`. Used when an owning domain
    /// row (such as a side effect) has already selected and locked its work.
    pub async fn claim_selected(
        &self,
        conn: &mut PgConnection,
        kind: &str,
        lease_ttl: Duration,
        task_ids: &[i64],
    ) -> Result<Vec<ClaimedTask>, RuntimeError> {
        validate_name("kind", "runtime.invalid_kind", kind)?;
        if task_ids.is_empty() {
            return Ok(Vec::new());
        }
        validate_batch(&self.config, task_ids.len())?;
        let lease_ms = validate_lease_ttl(lease_ttl, self.config.max_lease_ttl)?;
        self.claim_inner(
            conn,
            kind,
            lease_ms,
            task_ids.len(),
            Some(task_ids.to_vec()),
        )
        .await
    }

    async fn claim_inner(
        &self,
        conn: &mut PgConnection,
        kind: &str,
        lease_ms: i64,
        limit: usize,
        selected_ids: Option<Vec<i64>>,
    ) -> Result<Vec<ClaimedTask>, RuntimeError> {
        let limit = i64::try_from(limit).map_err(|_| {
            RuntimeError::invalid("limit", "runtime.invalid_batch_size", "overflow")
        })?;
        let lease_id = Uuid::now_v7();
        let rows = sqlx::query(
            "WITH picked AS ( \
                 SELECT id FROM ops.tasks \
                 WHERE kind = $2 AND status = 'pending' AND due_at <= now() \
                   AND ($5::bigint[] IS NULL OR id = ANY($5)) \
                 ORDER BY priority DESC, due_at, id \
                 FOR UPDATE SKIP LOCKED \
                 LIMIT $4 \
             ), updated AS ( \
                 UPDATE ops.tasks t \
                 SET status = 'claimed', \
                     lease_id = $1, \
                     lease_until = now() + make_interval(secs => ($3::bigint / 1000.0)::double precision), \
                     fencing_token = t.fencing_token + 1, \
                     attempts = t.attempts + 1, \
                     updated_at = now() \
                 FROM picked \
                 WHERE t.id = picked.id \
                 RETURNING t.id, $1::uuid AS lease_id, t.fencing_token, t.kind, t.payload, \
                           t.attempts, t.max_attempts, t.due_at, t.priority, \
                           (now() + make_interval(secs => ($3::bigint / 1000.0)::double precision)) AS lease_until \
             ) \
             SELECT * FROM updated ORDER BY priority DESC, due_at, id",
        )
        .bind(lease_id)
        .bind(kind)
        .bind(lease_ms)
        .bind(limit)
        .bind(selected_ids)
        .fetch_all(&mut *conn)
        .await?;
        rows.iter().map(claimed_task_from_row).collect()
    }

    /// Cancel a pending or claimed task. Idempotent no-op for other or missing
    /// tasks; the fencing token is left unchanged so existing frames stay
    /// invalidated by the status change alone.
    pub async fn cancel(&self, conn: &mut PgConnection, task_id: i64) -> Result<(), RuntimeError> {
        sqlx::query(
            "UPDATE ops.tasks \
             SET status = 'cancelled', lease_id = NULL, lease_until = NULL, updated_at = now() \
             WHERE id = $1 AND status IN ('pending', 'claimed')",
        )
        .bind(task_id)
        .execute(&mut *conn)
        .await?;
        Ok(())
    }

    /// Mark a claimed task done and atomically write any downstream outbox
    /// rows through the same connection/transaction. A stale lease aborts
    /// before any outbox row is written.
    pub async fn complete(
        &self,
        conn: &mut PgConnection,
        lease: &Lease,
        outcome: Completion,
    ) -> Result<(), RuntimeError> {
        for message in &outcome.outbox {
            validate_outbox_message(&self.config, &mut *conn, message).await?;
        }
        let res = sqlx::query(
            "UPDATE ops.tasks \
             SET status = 'done', lease_id = NULL, lease_until = NULL, \
                 last_error = NULL, updated_at = now() \
             WHERE id = $1 AND lease_id = $2 AND fencing_token = $3 AND status = 'claimed'",
        )
        .bind(lease.task_id)
        .bind(lease.lease_id)
        .bind(lease.fencing_token)
        .execute(&mut *conn)
        .await?;
        if res.rows_affected() != 1 {
            return Err(RuntimeError::StaleLease {
                task_id: lease.task_id,
            });
        }
        for message in outcome.outbox {
            insert_outbox(&mut *conn, message).await?;
        }
        Ok(())
    }

    /// Fenced fail: reschedules with deterministic exponential backoff, or
    /// transitions to `dead` on permanent failure or exhausted attempts.
    pub async fn fail(
        &self,
        conn: &mut PgConnection,
        lease: &Lease,
        failure: Failure,
    ) -> Result<FailOutcome, RuntimeError> {
        self.fail_not_before(conn, lease, failure, None).await
    }

    /// Fenced fail with a retry floor: retries are never scheduled before
    /// `not_before` (e.g. a waiter's original deadline) while still honoring
    /// exponential backoff for early retries after transient failures.
    pub async fn fail_not_before(
        &self,
        conn: &mut PgConnection,
        lease: &Lease,
        failure: Failure,
        not_before: Option<DateTime<Utc>>,
    ) -> Result<FailOutcome, RuntimeError> {
        let error = sanitize_failure(&failure.error)?;
        let base_ms = duration_millis("backoff.base", self.config.backoff.base)?;
        let cap_ms = duration_millis("backoff.cap", self.config.backoff.cap)?;
        let row: Option<(String, DateTime<Utc>)> = sqlx::query_as(
            "UPDATE ops.tasks \
             SET status = CASE WHEN $4 OR attempts >= max_attempts THEN 'dead' ELSE 'pending' END, \
                 lease_id = NULL, \
                 lease_until = NULL, \
                 last_error = $5, \
                 due_at = CASE WHEN $4 OR attempts >= max_attempts THEN due_at \
                     ELSE GREATEST( \
                         now() + make_interval(secs => \
                             (LEAST($6::bigint, $7::bigint * (1::bigint << LEAST(GREATEST(attempts - 1, 0), 30))) \
                              / 1000.0)::double precision), \
                         COALESCE($8::timestamptz, '-infinity'::timestamptz)) \
                 END, \
                 updated_at = now() \
             WHERE id = $1 AND lease_id = $2 AND fencing_token = $3 AND status = 'claimed' \
             RETURNING status, due_at",
        )
        .bind(lease.task_id)
        .bind(lease.lease_id)
        .bind(lease.fencing_token)
        .bind(failure.permanent)
        .bind(error)
        .bind(cap_ms)
        .bind(base_ms)
        .bind(not_before)
        .fetch_optional(&mut *conn)
        .await?;
        let (status, due_at) = row.ok_or(RuntimeError::StaleLease {
            task_id: lease.task_id,
        })?;
        if status == "dead" {
            Ok(FailOutcome::Dead)
        } else {
            Ok(FailOutcome::Retried { due_at })
        }
    }

    /// Fenced lease extension; returns the same lease identity.
    pub async fn extend(
        &self,
        conn: &mut PgConnection,
        lease: &Lease,
        ttl: Duration,
    ) -> Result<Lease, RuntimeError> {
        let lease_ms = validate_lease_ttl(ttl, self.config.max_lease_ttl)?;
        let res = sqlx::query(
            "UPDATE ops.tasks \
             SET lease_until = now() + make_interval(secs => ($4::bigint / 1000.0)::double precision), \
                 updated_at = now() \
             WHERE id = $1 AND lease_id = $2 AND fencing_token = $3 AND status = 'claimed'",
        )
        .bind(lease.task_id)
        .bind(lease.lease_id)
        .bind(lease.fencing_token)
        .bind(lease_ms)
        .execute(&mut *conn)
        .await?;
        if res.rows_affected() != 1 {
            return Err(RuntimeError::StaleLease {
                task_id: lease.task_id,
            });
        }
        Ok(*lease)
    }

    /// Bounded lease-expiry sweep. Reclaimed rows return to `pending` and get
    /// a new fencing token; exhausted rows become `dead`.
    pub async fn reclaim_expired(
        &self,
        conn: &mut PgConnection,
        kind: &str,
        limit: usize,
    ) -> Result<ReclaimOutcome, RuntimeError> {
        validate_name("kind", "runtime.invalid_kind", kind)?;
        validate_batch(&self.config, limit)?;
        let limit = i64::try_from(limit).map_err(|_| {
            RuntimeError::invalid("limit", "runtime.invalid_batch_size", "overflow")
        })?;
        let statuses: Vec<String> = sqlx::query_scalar(
            "WITH stale AS ( \
                 SELECT id FROM ops.tasks \
                 WHERE kind = $1 AND status = 'claimed' AND lease_until < now() \
                 ORDER BY lease_until, id \
                 FOR UPDATE SKIP LOCKED \
                 LIMIT $2 \
             ) \
             UPDATE ops.tasks t \
             SET status = CASE WHEN t.attempts >= t.max_attempts THEN 'dead' ELSE 'pending' END, \
                 lease_id = NULL, \
                 lease_until = NULL, \
                 fencing_token = t.fencing_token + 1, \
                 last_error = 'lease_expired', \
                 updated_at = now() \
             FROM stale \
             WHERE t.id = stale.id \
             RETURNING t.status",
        )
        .bind(kind)
        .bind(limit)
        .fetch_all(&mut *conn)
        .await?;
        let mut outcome = ReclaimOutcome::default();
        for status in statuses {
            if status == "dead" {
                outcome.dead += 1;
            } else {
                outcome.requeued += 1;
            }
        }
        Ok(outcome)
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct Outbox {
    config: RuntimeConfig,
}

impl Outbox {
    pub fn new(config: RuntimeConfig) -> Result<Self, RuntimeError> {
        validate_config(&config)?;
        Ok(Self { config })
    }

    pub fn config(&self) -> RuntimeConfig {
        self.config
    }

    /// Produce an outbox row. Pass `&mut *tx` to commit atomically with the
    /// domain write. Duplicate `(topic, dedupe_key)` returns the existing id.
    pub async fn enqueue(
        &self,
        conn: &mut PgConnection,
        message: NewOutbox,
    ) -> Result<EnqueueOutcome, RuntimeError> {
        validate_outbox_message(&self.config, &mut *conn, &message).await?;
        insert_outbox(&mut *conn, message).await
    }

    /// Claim due outbox rows for `topic` with `FOR UPDATE SKIP LOCKED`,
    /// incrementing attempts and fencing token in one statement.
    pub async fn claim(
        &self,
        conn: &mut PgConnection,
        topic: &str,
        lease_ttl: Duration,
        limit: usize,
    ) -> Result<Vec<ClaimedOutbox>, RuntimeError> {
        validate_name("topic", "runtime.invalid_topic", topic)?;
        validate_batch(&self.config, limit)?;
        let lease_ms = validate_lease_ttl(lease_ttl, self.config.max_lease_ttl)?;
        let limit = i64::try_from(limit).map_err(|_| {
            RuntimeError::invalid("limit", "runtime.invalid_batch_size", "overflow")
        })?;
        let lease_id = Uuid::now_v7();
        let rows = sqlx::query(
            "WITH picked AS ( \
                 SELECT id FROM ops.outbox \
                 WHERE topic = $2 AND status = 'pending' AND available_at <= now() \
                 ORDER BY available_at, id \
                 FOR UPDATE SKIP LOCKED \
                 LIMIT $4 \
             ), updated AS ( \
                 UPDATE ops.outbox o \
                 SET status = 'claimed', \
                     lease_id = $1, \
                     lease_until = now() + make_interval(secs => ($3::bigint / 1000.0)::double precision), \
                     fencing_token = o.fencing_token + 1, \
                     attempts = o.attempts + 1 \
                 FROM picked \
                 WHERE o.id = picked.id \
                 RETURNING o.id, $1::uuid AS lease_id, o.fencing_token, o.topic, o.payload, \
                           o.attempts, o.available_at, \
                           (now() + make_interval(secs => ($3::bigint / 1000.0)::double precision)) AS lease_until \
             ) \
             SELECT * FROM updated ORDER BY available_at, id",
        )
        .bind(lease_id)
        .bind(topic)
        .bind(lease_ms)
        .bind(limit)
        .fetch_all(&mut *conn)
        .await?;
        rows.iter().map(claimed_outbox_from_row).collect()
    }

    /// Fenced completion: marks the outbox row processed.
    pub async fn complete(
        &self,
        conn: &mut PgConnection,
        lease: &Lease,
    ) -> Result<(), RuntimeError> {
        let res = sqlx::query(
            "UPDATE ops.outbox \
             SET status = 'processed', lease_id = NULL, lease_until = NULL, \
                 processed_at = now(), last_error = NULL \
             WHERE id = $1 AND lease_id = $2 AND fencing_token = $3 AND status = 'claimed'",
        )
        .bind(lease.task_id)
        .bind(lease.lease_id)
        .bind(lease.fencing_token)
        .execute(&mut *conn)
        .await?;
        if res.rows_affected() != 1 {
            return Err(RuntimeError::StaleLease {
                task_id: lease.task_id,
            });
        }
        Ok(())
    }

    /// Fenced failure with deterministic backoff, using the configured
    /// `default_max_attempts` (the outbox schema has no per-row max_attempts).
    pub async fn fail(
        &self,
        conn: &mut PgConnection,
        lease: &Lease,
        failure: Failure,
    ) -> Result<FailOutcome, RuntimeError> {
        let error = sanitize_failure(&failure.error)?;
        let base_ms = duration_millis("backoff.base", self.config.backoff.base)?;
        let cap_ms = duration_millis("backoff.cap", self.config.backoff.cap)?;
        let row: Option<(String, DateTime<Utc>)> = sqlx::query_as(
            "UPDATE ops.outbox \
             SET status = CASE WHEN $4 OR attempts >= $5 THEN 'dead' ELSE 'pending' END, \
                 lease_id = NULL, \
                 lease_until = NULL, \
                 last_error = $6, \
                 available_at = CASE WHEN $4 OR attempts >= $5 THEN available_at \
                     ELSE now() + make_interval(secs => \
                         (LEAST($7::bigint, $8::bigint * (1::bigint << LEAST(GREATEST(attempts - 1, 0), 30))) \
                          / 1000.0)::double precision) \
                 END \
             WHERE id = $1 AND lease_id = $2 AND fencing_token = $3 AND status = 'claimed' \
             RETURNING status, available_at",
        )
        .bind(lease.task_id)
        .bind(lease.lease_id)
        .bind(lease.fencing_token)
        .bind(failure.permanent)
        .bind(self.config.default_max_attempts)
        .bind(error)
        .bind(cap_ms)
        .bind(base_ms)
        .fetch_optional(&mut *conn)
        .await?;
        let (status, due_at) = row.ok_or(RuntimeError::StaleLease {
            task_id: lease.task_id,
        })?;
        if status == "dead" {
            Ok(FailOutcome::Dead)
        } else {
            Ok(FailOutcome::Retried { due_at })
        }
    }

    /// Fenced lease extension.
    pub async fn extend(
        &self,
        conn: &mut PgConnection,
        lease: &Lease,
        ttl: Duration,
    ) -> Result<Lease, RuntimeError> {
        let lease_ms = validate_lease_ttl(ttl, self.config.max_lease_ttl)?;
        let res = sqlx::query(
            "UPDATE ops.outbox \
             SET lease_until = now() + make_interval(secs => ($4::bigint / 1000.0)::double precision) \
             WHERE id = $1 AND lease_id = $2 AND fencing_token = $3 AND status = 'claimed'",
        )
        .bind(lease.task_id)
        .bind(lease.lease_id)
        .bind(lease.fencing_token)
        .bind(lease_ms)
        .execute(&mut *conn)
        .await?;
        if res.rows_affected() != 1 {
            return Err(RuntimeError::StaleLease {
                task_id: lease.task_id,
            });
        }
        Ok(*lease)
    }

    /// Bounded lease-expiry sweep for a topic; increments fencing tokens and
    /// marks exhausted rows dead.
    pub async fn reclaim_expired(
        &self,
        conn: &mut PgConnection,
        topic: &str,
        limit: usize,
    ) -> Result<ReclaimOutcome, RuntimeError> {
        validate_name("topic", "runtime.invalid_topic", topic)?;
        validate_batch(&self.config, limit)?;
        let limit = i64::try_from(limit).map_err(|_| {
            RuntimeError::invalid("limit", "runtime.invalid_batch_size", "overflow")
        })?;
        let statuses: Vec<String> = sqlx::query_scalar(
            "WITH stale AS ( \
                 SELECT id FROM ops.outbox \
                 WHERE topic = $1 AND status = 'claimed' AND lease_until < now() \
                 ORDER BY lease_until, id \
                 FOR UPDATE SKIP LOCKED \
                 LIMIT $2 \
             ) \
             UPDATE ops.outbox o \
             SET status = CASE WHEN o.attempts >= $3 THEN 'dead' ELSE 'pending' END, \
                 lease_id = NULL, \
                 lease_until = NULL, \
                 fencing_token = o.fencing_token + 1, \
                 last_error = 'lease_expired' \
             FROM stale \
             WHERE o.id = stale.id \
             RETURNING o.status",
        )
        .bind(topic)
        .bind(limit)
        .bind(self.config.default_max_attempts)
        .fetch_all(&mut *conn)
        .await?;
        let mut outcome = ReclaimOutcome::default();
        for status in statuses {
            if status == "dead" {
                outcome.dead += 1;
            } else {
                outcome.requeued += 1;
            }
        }
        Ok(outcome)
    }
}

async fn insert_outbox(
    conn: &mut PgConnection,
    message: NewOutbox,
) -> Result<EnqueueOutcome, RuntimeError> {
    let inserted: Option<i64> = sqlx::query_scalar(
        "INSERT INTO ops.outbox (topic, payload, dedupe_key, available_at) \
         VALUES ($1, $2, $3, COALESCE($4, now())) \
         ON CONFLICT (topic, dedupe_key) DO NOTHING \
         RETURNING id",
    )
    .bind(message.topic.as_str())
    .bind(&message.payload)
    .bind(message.dedupe_key.as_deref())
    .bind(message.available_at)
    .fetch_optional(&mut *conn)
    .await?;
    match inserted {
        Some(id) => Ok(EnqueueOutcome::Enqueued(id)),
        None => {
            let key = message
                .dedupe_key
                .as_deref()
                .ok_or(RuntimeError::Conflict { field: "outbox" })?;
            let existing: Option<i64> = sqlx::query_scalar(
                "SELECT id FROM ops.outbox WHERE topic = $1 AND dedupe_key = $2",
            )
            .bind(message.topic.as_str())
            .bind(key)
            .fetch_optional(&mut *conn)
            .await?;
            match existing {
                Some(id) => Ok(EnqueueOutcome::Deduplicated(id)),
                None => Err(RuntimeError::Conflict { field: "outbox" }),
            }
        }
    }
}

fn claimed_task_from_row(row: &PgRow) -> Result<ClaimedTask, RuntimeError> {
    Ok(ClaimedTask {
        lease: Lease {
            task_id: row.try_get("id")?,
            lease_id: row.try_get("lease_id")?,
            fencing_token: row.try_get("fencing_token")?,
        },
        kind: row.try_get("kind")?,
        payload: row.try_get("payload")?,
        attempts: row.try_get("attempts")?,
        max_attempts: row.try_get("max_attempts")?,
        due_at: row.try_get("due_at")?,
        priority: row.try_get("priority")?,
        lease_until: row.try_get("lease_until")?,
    })
}

fn claimed_outbox_from_row(row: &PgRow) -> Result<ClaimedOutbox, RuntimeError> {
    Ok(ClaimedOutbox {
        lease: Lease {
            task_id: row.try_get("id")?,
            lease_id: row.try_get("lease_id")?,
            fencing_token: row.try_get("fencing_token")?,
        },
        topic: row.try_get("topic")?,
        payload: row.try_get("payload")?,
        attempts: row.try_get("attempts")?,
        available_at: row.try_get("available_at")?,
        lease_until: row.try_get("lease_until")?,
    })
}

fn validate_config(config: &RuntimeConfig) -> Result<(), RuntimeError> {
    if config.max_payload_bytes == 0 || config.max_payload_bytes > MAX_PAYLOAD_BYTES {
        return Err(RuntimeError::invalid(
            "max_payload_bytes",
            "runtime.invalid_config",
            format!("must be between 1 and {MAX_PAYLOAD_BYTES} bytes"),
        ));
    }
    if config.max_batch == 0 || config.max_batch > MAX_BATCH_SIZE {
        return Err(RuntimeError::invalid(
            "max_batch",
            "runtime.invalid_config",
            format!("must be between 1 and {MAX_BATCH_SIZE}"),
        ));
    }
    if config.max_lease_ttl.is_zero() || config.max_lease_ttl > MAX_LEASE_TTL {
        return Err(RuntimeError::invalid(
            "max_lease_ttl",
            "runtime.invalid_config",
            "must be greater than zero and at most 24 hours",
        ));
    }
    if config.default_max_attempts < 1 || config.default_max_attempts > MAX_ATTEMPTS_LIMIT {
        return Err(RuntimeError::invalid(
            "default_max_attempts",
            "runtime.invalid_config",
            format!("must be between 1 and {MAX_ATTEMPTS_LIMIT}"),
        ));
    }
    if config.backoff.base.is_zero()
        || config.backoff.cap < config.backoff.base
        || config.backoff.cap > MAX_BACKOFF_CAP
    {
        return Err(RuntimeError::invalid(
            "backoff",
            "runtime.invalid_config",
            "base must be > 0, cap >= base, and cap <= 7 days",
        ));
    }
    Ok(())
}

const MAX_BACKOFF_CAP: Duration = Duration::from_secs(7 * 24 * 60 * 60);

fn validate_name(field: &'static str, code: &'static str, value: &str) -> Result<(), RuntimeError> {
    if value.trim().is_empty() {
        return Err(RuntimeError::invalid(field, code, "must not be empty"));
    }
    if value.chars().count() > MAX_NAME_CHARS {
        return Err(RuntimeError::invalid(
            field,
            code,
            format!("must be at most {MAX_NAME_CHARS} characters"),
        ));
    }
    Ok(())
}

/// Measure payloads with PostgreSQL's canonical `jsonb::text` form so the
/// preflight check agrees with the schema's `octet_length(payload::text)`.
async fn validate_payload(
    config: &RuntimeConfig,
    conn: &mut PgConnection,
    payload: &Value,
) -> Result<(), RuntimeError> {
    let bytes: i64 = sqlx::query_scalar("SELECT octet_length($1::jsonb::text)::bigint")
        .bind(payload)
        .fetch_one(&mut *conn)
        .await?;
    let limit = i64::try_from(config.max_payload_bytes).map_err(|_| {
        RuntimeError::invalid(
            "max_payload_bytes",
            "runtime.invalid_config",
            "payload limit overflow",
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

fn validate_dedupe_key(key: Option<&str>) -> Result<(), RuntimeError> {
    if let Some(key) = key {
        if key.trim().is_empty() || key.chars().count() > MAX_NAME_CHARS {
            return Err(RuntimeError::invalid(
                "dedupe_key",
                "runtime.invalid_dedupe_key",
                "must be non-empty and at most 255 characters",
            ));
        }
    }
    Ok(())
}

fn validate_max_attempts(max_attempts: i32) -> Result<(), RuntimeError> {
    if !(1..=MAX_ATTEMPTS_LIMIT).contains(&max_attempts) {
        return Err(RuntimeError::invalid(
            "max_attempts",
            "runtime.invalid_max_attempts",
            format!("must be between 1 and {MAX_ATTEMPTS_LIMIT}"),
        ));
    }
    Ok(())
}

fn validate_batch(config: &RuntimeConfig, limit: usize) -> Result<(), RuntimeError> {
    if limit == 0 || limit > config.max_batch {
        return Err(RuntimeError::invalid(
            "limit",
            "runtime.invalid_batch_size",
            format!("must be between 1 and {}", config.max_batch),
        ));
    }
    Ok(())
}

fn validate_lease_ttl(ttl: Duration, max: Duration) -> Result<i64, RuntimeError> {
    if ttl.is_zero() || ttl > max {
        return Err(RuntimeError::invalid(
            "lease_ttl",
            "runtime.invalid_lease_ttl",
            "must be greater than zero and within configured max_lease_ttl",
        ));
    }
    i64::try_from(ttl.as_millis()).map_err(|_| {
        RuntimeError::invalid(
            "lease_ttl",
            "runtime.invalid_lease_ttl",
            "duration overflow",
        )
    })
}

fn duration_millis(field: &'static str, duration: Duration) -> Result<i64, RuntimeError> {
    i64::try_from(duration.as_millis())
        .map_err(|_| RuntimeError::invalid(field, "runtime.invalid_config", "duration overflow"))
}

async fn validate_outbox_message(
    config: &RuntimeConfig,
    conn: &mut PgConnection,
    message: &NewOutbox,
) -> Result<(), RuntimeError> {
    validate_name("topic", "runtime.invalid_topic", &message.topic)?;
    validate_payload(config, &mut *conn, &message.payload).await?;
    validate_dedupe_key(message.dedupe_key.as_deref())
}

/// Validate non-empty failure text and truncate it to [`MAX_ERROR_BYTES`] on a
/// UTF-8 boundary. This is not a redaction or PII/secret scrubber; callers
/// must keep sensitive data out of `Failure::error`.
pub(crate) fn sanitize_failure(error: &str) -> Result<&str, RuntimeError> {
    if error.trim().is_empty() {
        return Err(RuntimeError::invalid(
            "error",
            "runtime.invalid_error",
            "failure error message must not be empty",
        ));
    }
    if error.len() <= MAX_ERROR_BYTES {
        return Ok(error);
    }
    let mut end = MAX_ERROR_BYTES;
    while !error.is_char_boundary(end) {
        end -= 1;
    }
    Ok(&error[..end])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_grows_exponentially_and_caps() {
        let policy = BackoffPolicy {
            base: Duration::from_millis(100),
            cap: Duration::from_millis(450),
        };
        assert_eq!(backoff_delay(0, policy), Duration::from_millis(100));
        assert_eq!(backoff_delay(1, policy), Duration::from_millis(100));
        assert_eq!(backoff_delay(2, policy), Duration::from_millis(200));
        assert_eq!(backoff_delay(3, policy), Duration::from_millis(400));
        assert_eq!(backoff_delay(4, policy), Duration::from_millis(450));
        assert_eq!(backoff_delay(100, policy), Duration::from_millis(450));
        assert_eq!(backoff_delay(i32::MAX, policy), Duration::from_millis(450));
    }

    #[test]
    fn config_validation_rejects_out_of_bounds_values() {
        let invalid = [
            RuntimeConfig {
                max_payload_bytes: 0,
                ..RuntimeConfig::default()
            },
            RuntimeConfig {
                max_payload_bytes: MAX_PAYLOAD_BYTES + 1,
                ..RuntimeConfig::default()
            },
            RuntimeConfig {
                max_batch: 0,
                ..RuntimeConfig::default()
            },
            RuntimeConfig {
                max_batch: MAX_BATCH_SIZE + 1,
                ..RuntimeConfig::default()
            },
            RuntimeConfig {
                max_lease_ttl: Duration::ZERO,
                ..RuntimeConfig::default()
            },
            RuntimeConfig {
                default_max_attempts: 0,
                ..RuntimeConfig::default()
            },
            RuntimeConfig {
                backoff: BackoffPolicy {
                    base: Duration::from_secs(2),
                    cap: Duration::from_secs(1),
                },
                ..RuntimeConfig::default()
            },
            RuntimeConfig {
                backoff: BackoffPolicy {
                    base: Duration::from_secs(1),
                    cap: MAX_BACKOFF_CAP + Duration::from_secs(1),
                },
                ..RuntimeConfig::default()
            },
        ];
        for config in invalid {
            assert!(
                matches!(
                    TaskQueue::new(config),
                    Err(ref error) if error.code() == "runtime.invalid_config"
                ),
                "invalid config must be rejected: {config:?}"
            );
        }
        assert!(TaskQueue::new(RuntimeConfig::default()).is_ok());
    }

    #[test]
    fn failure_bounds_are_enforced_without_panics() {
        assert_eq!(
            sanitize_failure("").err().map(|e| e.code()),
            Some("runtime.invalid_error")
        );
        let long = "é".repeat(MAX_ERROR_BYTES / 2 + 5);
        assert!(matches!(
            sanitize_failure(&long),
            Ok(truncated)
                if truncated.len() <= MAX_ERROR_BYTES
                    && truncated.is_char_boundary(truncated.len())
        ));
    }

    #[test]
    fn error_codes_and_retryability_are_explicit() {
        let invalid = RuntimeError::invalid("kind", "runtime.invalid_kind", "empty");
        assert_eq!(invalid.code(), "runtime.invalid_kind");
        assert!(!invalid.retryable());
        let stale = RuntimeError::StaleLease { task_id: 3 };
        assert_eq!(stale.code(), "runtime.stale_lease");
        assert!(!stale.retryable());
        let conflict = RuntimeError::Conflict { field: "task" };
        assert_eq!(conflict.code(), "runtime.conflict");
        assert!(!conflict.retryable());
        let db = RuntimeError::from(sqlx::Error::PoolClosed);
        assert_eq!(db.code(), "runtime.db_error");
        assert!(db.retryable());
    }

    #[test]
    fn db_errors_do_not_expose_raw_details() {
        let protocol = RuntimeError::from(sqlx::Error::Protocol("secret-detail-123".into()));
        assert_eq!(protocol.code(), "runtime.db_error");
        assert!(!protocol.retryable());
        assert_eq!(protocol.to_string(), "database error");
        assert!(
            !format!("{protocol:?}").contains("secret-detail-123"),
            "debug output must not expose raw driver detail"
        );
        let invalid_arg =
            RuntimeError::from(sqlx::Error::InvalidArgument("constraint-secret".into()));
        assert!(!invalid_arg.to_string().contains("constraint-secret"));
        assert!(!format!("{invalid_arg:?}").contains("constraint-secret"));
        let retryable = RuntimeError::from(sqlx::Error::PoolClosed);
        assert!(retryable.retryable());
        assert!(!format!("{retryable:?}").contains("PoolClosed"));
    }
}
