//! DUR-005 consumer adapters over the durable task queue (DUR-001).
//!
//! Legacy tables (`delivery.jobs`, `delivery.outbound_webhook_events`,
//! `delivery.connector_deliveries`, `app.import_jobs`,
//! `identity.deletion_request_steps`) remain the source of truth for domain
//! state. The bridge maps eligible legacy rows onto `ops.tasks` rows keyed by
//! the legacy id; both sides filter on that mapping so a row is claimed by
//! exactly one side, while leases, fencing tokens, retry backoff and expiry
//! reclaim live in `ops.tasks`.

use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use sqlx::{PgConnection, PgPool, Row};
use uuid::Uuid;

use crate::durable::{
    ClaimedTask, Completion, EnqueueOutcome, Failure, Lease, NewTask, ReclaimOutcome,
    RuntimeConfig, RuntimeError, TaskQueue, MAX_BATCH_SIZE,
};
use crate::{Result, StorageError};

pub const KIND_DELIVERY_JOB: &str = "delivery.job";
pub const KIND_CONNECTOR_JOB: &str = "connector.job";
pub const KIND_IMPORT_JOB: &str = "import.job";
pub const KIND_PRIVACY_STEP: &str = "privacy.erasure_step";

pub const DELIVERY_JOB_KINDS: [&str; 3] = [
    "delivery.send",
    "delivery.webhook",
    crate::channels::JOB_KIND_CHANNEL_REFRESH_TOKEN,
];
pub const CONNECTOR_JOB_KINDS: [&str; 1] = ["connector.deliver"];
pub const IMPORT_JOB_KINDS: [&str; 1] = ["import.batch"];

const JOB_DEDUPE_PREFIX: &str = "job:";
const PRIVACY_DEDUPE_PREFIX: &str = "privacy.step:";

type RuntimeResult<T> = std::result::Result<T, RuntimeError>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueAdapterConfig {
    pub runtime: RuntimeConfig,
    pub lease_ttl: Duration,
    pub claim_batch: usize,
    pub bridge_batch: usize,
}

impl QueueAdapterConfig {
    pub fn new(
        runtime: RuntimeConfig,
        lease_ttl: Duration,
        claim_batch: usize,
        bridge_batch: usize,
    ) -> RuntimeResult<Self> {
        let config = Self {
            runtime,
            lease_ttl,
            claim_batch,
            bridge_batch,
        };
        validate_config(&config)?;
        Ok(config)
    }
}

impl Default for QueueAdapterConfig {
    fn default() -> Self {
        Self {
            runtime: RuntimeConfig::default(),
            lease_ttl: Duration::from_secs(60),
            claim_batch: 100,
            bridge_batch: 100,
        }
    }
}

/// Common contract for a per-subsystem queue adapter over `TaskQueue`.
pub trait TaskQueueAdapter {
    fn subsystem(&self) -> &'static str;
    fn queue(&self) -> &TaskQueue;
    fn config(&self) -> &QueueAdapterConfig;
    fn task_kinds(&self) -> &'static [&'static str];
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BridgeOutcome {
    pub rows_bridged: u64,
    pub rows_dead: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DrainOutcome {
    pub tasks_deleted: u64,
    pub rows_reset: u64,
}

#[derive(Debug, Clone)]
pub struct ClaimedRuntimeJob {
    pub job: crate::delivery::JobRecord,
    pub lease_id: Uuid,
}

#[derive(Debug, Clone)]
pub struct ClaimedPrivacyStep {
    pub task: ClaimedTask,
    pub request_id: Uuid,
    pub step_name: String,
}

fn validate_config(config: &QueueAdapterConfig) -> RuntimeResult<()> {
    if config.lease_ttl.is_zero() || config.lease_ttl > config.runtime.max_lease_ttl {
        return Err(RuntimeError::invalid(
            "lease_ttl",
            "runtime.invalid_lease_ttl",
            "must be greater than zero and at most max_lease_ttl",
        ));
    }
    validate_batch("claim_batch", config.claim_batch)?;
    if config.claim_batch > config.runtime.max_batch {
        return Err(RuntimeError::invalid(
            "claim_batch",
            "runtime.invalid_batch_size",
            "must not exceed runtime.max_batch",
        ));
    }
    validate_batch("bridge_batch", config.bridge_batch)?;
    Ok(())
}

fn validate_batch(field: &'static str, value: usize) -> RuntimeResult<()> {
    if value == 0 || value > MAX_BATCH_SIZE {
        return Err(RuntimeError::invalid(
            field,
            "runtime.invalid_batch_size",
            format!("must be between 1 and {MAX_BATCH_SIZE}"),
        ));
    }
    Ok(())
}

fn rt(error: RuntimeError) -> StorageError {
    match error {
        RuntimeError::InvalidInput { code, detail, .. } => {
            StorageError::Invalid(format!("{code}: {detail}"))
        }
        RuntimeError::StaleLease { task_id } => {
            StorageError::Conflict(format!("runtime.stale_lease: {task_id}"))
        }
        RuntimeError::Conflict { field } => {
            StorageError::Conflict(format!("runtime.conflict: {field}"))
        }
        other => StorageError::Conflict(other.code().to_string()),
    }
}

fn job_dedupe(job_id: Uuid) -> String {
    format!("{JOB_DEDUPE_PREFIX}{job_id}")
}

fn privacy_dedupe(request_id: Uuid, step_name: &str) -> String {
    format!("{PRIVACY_DEDUPE_PREFIX}{request_id}:{step_name}")
}

fn payload_uuid(payload: &Value, field: &str) -> Option<Uuid> {
    payload
        .get(field)
        .and_then(Value::as_str)
        .and_then(|value| value.parse::<Uuid>().ok())
}

fn payload_step(payload: &Value) -> Option<String> {
    payload
        .get("step_name")
        .and_then(Value::as_str)
        .map(str::to_string)
}

async fn ensure_task(
    conn: &mut PgConnection,
    queue: &TaskQueue,
    kind: &str,
    dedupe_key: &str,
    payload: Value,
    due_at: Option<DateTime<Utc>>,
    max_attempts: i32,
) -> RuntimeResult<bool> {
    let existing: Option<(i64, String)> =
        sqlx::query_as("SELECT id, status FROM ops.tasks WHERE kind = $1 AND dedupe_key = $2")
            .bind(kind)
            .bind(dedupe_key)
            .fetch_optional(&mut *conn)
            .await?;
    if let Some((id, status)) = existing {
        if matches!(status.as_str(), "pending" | "claimed" | "dead") {
            return Ok(false);
        }
        let res = sqlx::query(
            "UPDATE ops.tasks SET status = 'pending', payload = $2, \
             due_at = COALESCE($3, now()), max_attempts = $4, attempts = 0, \
             lease_id = NULL, lease_until = NULL, last_error = NULL, updated_at = now() \
             WHERE id = $1 AND status IN ('done', 'cancelled')",
        )
        .bind(id)
        .bind(&payload)
        .bind(due_at)
        .bind(max_attempts)
        .execute(&mut *conn)
        .await?;
        return Ok(res.rows_affected() == 1);
    }
    let mut task = NewTask::new(kind, payload)
        .dedupe_key(dedupe_key)
        .max_attempts(max_attempts);
    if let Some(due) = due_at {
        task = task.due_at(due);
    }
    match queue.enqueue(conn, task).await? {
        EnqueueOutcome::Enqueued(_) => Ok(true),
        EnqueueOutcome::Deduplicated(_) => Ok(false),
    }
}

async fn release_claimed_task(conn: &mut PgConnection, lease: &Lease) -> Result<()> {
    let res = sqlx::query(
        "UPDATE ops.tasks SET status = 'pending', lease_id = NULL, lease_until = NULL, \
         attempts = GREATEST(attempts - 1, 0), due_at = now(), updated_at = now() \
         WHERE id = $1 AND lease_id = $2 AND fencing_token = $3 AND status = 'claimed'",
    )
    .bind(lease.task_id)
    .bind(lease.lease_id)
    .bind(lease.fencing_token)
    .execute(&mut *conn)
    .await?;
    if res.rows_affected() != 1 {
        return Err(rt(RuntimeError::StaleLease {
            task_id: lease.task_id,
        }));
    }
    Ok(())
}

async fn complete_claimed_task(
    queue: &TaskQueue,
    conn: &mut PgConnection,
    lease: &Lease,
) -> Result<()> {
    queue
        .complete(conn, lease, Completion::done())
        .await
        .map_err(rt)
}

// ---------------------------------------------------------------------------
// Delivery jobs + outbound webhook events
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct DeliveryQueueAdapter {
    queue: TaskQueue,
    config: QueueAdapterConfig,
}

impl DeliveryQueueAdapter {
    pub fn new(config: QueueAdapterConfig) -> RuntimeResult<Self> {
        validate_config(&config)?;
        let queue = TaskQueue::new(config.runtime)?;
        Ok(Self { queue, config })
    }

    pub fn default_config() -> QueueAdapterConfig {
        QueueAdapterConfig {
            runtime: RuntimeConfig::default(),
            lease_ttl: Duration::from_secs(300),
            claim_batch: 20,
            bridge_batch: 100,
        }
    }

    pub fn with_defaults() -> RuntimeResult<Self> {
        Self::new(Self::default_config())
    }

    pub async fn bridge_legacy_rows(&self, pool: &PgPool) -> Result<BridgeOutcome> {
        let limit = i64::try_from(self.config.bridge_batch)
            .map_err(|_| StorageError::Invalid("bridge_batch overflow".into()))?;
        let mut tx = pool.begin().await?;
        let rows = sqlx::query(
            "SELECT j.job_id, j.kind, j.status, j.attempt, j.max_attempts, j.due_at, j.payload \
             FROM delivery.jobs j \
             WHERE j.kind = ANY($1::text[]) \
               AND (j.status IN ('pending', 'failed') \
                    OR (j.status = 'processing' AND j.lease_until < clock_timestamp())) \
               AND NOT EXISTS ( \
                 SELECT 1 FROM ops.tasks t \
                 WHERE t.kind = 'delivery.job' AND t.dedupe_key = 'job:' || j.job_id::text \
                   AND t.status IN ('pending', 'claimed', 'dead')) \
             ORDER BY j.due_at, j.job_id LIMIT $2 FOR UPDATE SKIP LOCKED",
        )
        .bind(DELIVERY_JOB_KINDS.as_slice())
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;

        let mut outcome = BridgeOutcome::default();
        for row in &rows {
            let job_id: Uuid = row.try_get("job_id")?;
            let kind: String = row.try_get("kind")?;
            let status: String = row.try_get("status")?;
            let attempt: i32 = row.try_get("attempt")?;
            let max_attempts: i32 = row.try_get("max_attempts")?;
            let due_at: DateTime<Utc> = row.try_get("due_at")?;
            let payload: Value = row.try_get("payload")?;

            if status != "processing" && attempt >= max_attempts {
                sqlx::query(
                    "UPDATE delivery.jobs SET status = 'dead', lease_id = NULL, \
                     lease_until = NULL, locked_by = NULL, last_error = 'attempts_exhausted', \
                     dead_lettered_at = COALESCE(dead_lettered_at, clock_timestamp()), \
                     updated_at = clock_timestamp() \
                     WHERE job_id = $1 AND status IN ('pending', 'failed')",
                )
                .bind(job_id)
                .execute(&mut *tx)
                .await?;
                if kind == "delivery.webhook" {
                    if let Some(event_id) = payload_uuid(&payload, "webhook_event_id") {
                        sqlx::query(
                            "UPDATE delivery.outbound_webhook_events SET status = 'dead', \
                             lease_id = NULL, lease_until = NULL, last_error = 'attempts_exhausted', \
                             due_at = now(), dead_lettered_at = COALESCE(dead_lettered_at, now()), \
                             updated_at = now() \
                             WHERE webhook_event_id = $1 \
                               AND status IN ('pending', 'failed', 'delivering')",
                        )
                        .bind(event_id)
                        .execute(&mut *tx)
                        .await?;
                    }
                }
                outcome.rows_dead += 1;
                continue;
            }

            let mut task_due = due_at;
            if status == "processing" {
                if attempt >= max_attempts {
                    sqlx::query(
                        "UPDATE delivery.jobs SET status = 'dead', lease_id = NULL, \
                         lease_until = NULL, locked_by = NULL, last_error = 'lease_expired', \
                         dead_lettered_at = COALESCE(dead_lettered_at, clock_timestamp()), \
                         updated_at = clock_timestamp() \
                         WHERE job_id = $1 AND status = 'processing'",
                    )
                    .bind(job_id)
                    .execute(&mut *tx)
                    .await?;
                    if kind == "delivery.webhook" {
                        let event_id = payload_uuid(&payload, "webhook_event_id");
                        if let Some(event_id) = event_id {
                            sqlx::query(
                                "UPDATE delivery.outbound_webhook_events SET status = 'dead', \
                                 lease_id = NULL, lease_until = NULL, last_error = 'lease_expired', \
                                 due_at = now(), dead_lettered_at = COALESCE(dead_lettered_at, now()), \
                                 updated_at = now() \
                                 WHERE webhook_event_id = $1 \
                                   AND status IN ('pending', 'failed', 'delivering')",
                            )
                            .bind(event_id)
                            .execute(&mut *tx)
                            .await?;
                        }
                    }
                    outcome.rows_dead += 1;
                    continue;
                }
                sqlx::query(
                    "UPDATE delivery.jobs SET status = 'pending', lease_id = NULL, \
                     lease_until = NULL, locked_by = NULL, last_error = 'lease_expired', \
                     due_at = clock_timestamp(), updated_at = clock_timestamp() \
                     WHERE job_id = $1 AND status = 'processing'",
                )
                .bind(job_id)
                .execute(&mut *tx)
                .await?;
                task_due = Utc::now();
                if kind == "delivery.webhook" {
                    let event_id = payload_uuid(&payload, "webhook_event_id");
                    if let Some(event_id) = event_id {
                        sqlx::query(
                            "UPDATE delivery.outbound_webhook_events SET status = 'failed', \
                             lease_id = NULL, lease_until = NULL, last_error = 'lease_expired', \
                             due_at = now(), updated_at = now() \
                             WHERE webhook_event_id = $1 AND status = 'delivering'",
                        )
                        .bind(event_id)
                        .execute(&mut *tx)
                        .await?;
                    }
                }
            } else if kind == "delivery.webhook" {
                if let Some(event_id) = payload_uuid(&payload, "webhook_event_id") {
                    sqlx::query(
                        "UPDATE delivery.outbound_webhook_events SET status = 'failed', \
                         lease_id = NULL, lease_until = NULL, last_error = 'lease_expired', \
                         due_at = now(), updated_at = now() \
                         WHERE webhook_event_id = $1 AND status = 'delivering' \
                           AND lease_until < clock_timestamp()",
                    )
                    .bind(event_id)
                    .execute(&mut *tx)
                    .await?;
                }
            }
            let remaining = (max_attempts - attempt).max(1);
            if ensure_task(
                &mut tx,
                &self.queue,
                KIND_DELIVERY_JOB,
                &job_dedupe(job_id),
                json!({"job_id": job_id.to_string()}),
                Some(task_due),
                remaining,
            )
            .await
            .map_err(rt)?
            {
                outcome.rows_bridged += 1;
            }
        }
        tx.commit().await?;
        Ok(outcome)
    }

    pub async fn claim_jobs(&self, pool: &PgPool, limit: usize) -> Result<Vec<ClaimedRuntimeJob>> {
        if limit == 0 || limit > self.config.claim_batch {
            return Err(StorageError::Invalid(
                "claim limit must be between 1 and claim_batch".into(),
            ));
        }
        let mut tx = pool.begin().await?;
        self.sweep_exhausted(&mut tx, limit).await?;
        let tasks = self
            .queue
            .claim(&mut tx, KIND_DELIVERY_JOB, self.config.lease_ttl, limit)
            .await
            .map_err(rt)?;
        let mut claimed = Vec::with_capacity(tasks.len());
        for task in tasks {
            let Some(job_id) = payload_uuid(&task.payload, "job_id") else {
                self.queue
                    .fail(
                        &mut tx,
                        &task.lease,
                        Failure::permanent("queue.invalid_payload"),
                    )
                    .await
                    .map_err(rt)?;
                continue;
            };
            let updated: Option<Uuid> = sqlx::query_scalar(
                "UPDATE delivery.jobs j SET status = 'processing', lease_id = $2, \
                 lease_until = $3, locked_by = 'delivery-worker', attempt = attempt + 1, \
                 updated_at = clock_timestamp() \
                 WHERE j.job_id = $1 AND j.kind = ANY($4::text[]) \
                   AND j.status IN ('pending', 'failed') AND j.due_at <= clock_timestamp() \
                   AND j.attempt < j.max_attempts \
                   AND EXISTS ( \
                     SELECT 1 FROM ops.tasks t \
                     WHERE t.kind = 'delivery.job' AND t.id = $5 \
                       AND t.dedupe_key = 'job:' || j.job_id::text \
                       AND t.status = 'claimed' AND t.lease_id = $2) \
                 RETURNING j.job_id",
            )
            .bind(job_id)
            .bind(task.lease.lease_id)
            .bind(task.lease_until)
            .bind(DELIVERY_JOB_KINDS.as_slice())
            .bind(task.lease.task_id)
            .fetch_optional(&mut *tx)
            .await?;
            if let Some(job_id) = updated {
                if let Some(job) = crate::delivery::get_job(&mut *tx, job_id).await? {
                    claimed.push(ClaimedRuntimeJob {
                        job,
                        lease_id: task.lease.lease_id,
                    });
                }
            } else {
                self.release_or_complete(&mut tx, &task.lease, job_id)
                    .await?;
            }
        }
        tx.commit().await?;
        Ok(claimed)
    }

    async fn sweep_exhausted(&self, conn: &mut PgConnection, limit: usize) -> Result<()> {
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let dead = sqlx::query(
            "WITH doomed AS ( \
               SELECT id FROM ops.tasks \
               WHERE kind = 'delivery.job' AND status = 'pending' AND attempts >= max_attempts \
               ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED \
             ) \
             UPDATE ops.tasks t SET status = 'dead', lease_id = NULL, lease_until = NULL, \
               last_error = 'attempts_exhausted', updated_at = now() \
             FROM doomed d WHERE t.id = d.id RETURNING t.dedupe_key",
        )
        .bind(limit)
        .fetch_all(&mut *conn)
        .await?;
        for row in &dead {
            let dedupe: String = row.try_get("dedupe_key")?;
            let Some(job_id) = dedupe
                .strip_prefix(JOB_DEDUPE_PREFIX)
                .and_then(|raw| Uuid::parse_str(raw).ok())
            else {
                continue;
            };
            sqlx::query(
                "UPDATE delivery.jobs SET status = 'dead', lease_id = NULL, lease_until = NULL, \
                 locked_by = NULL, last_error = 'attempts_exhausted', \
                 dead_lettered_at = COALESCE(dead_lettered_at, clock_timestamp()), \
                 updated_at = clock_timestamp() \
                 WHERE job_id = $1 AND status IN ('pending', 'failed')",
            )
            .bind(job_id)
            .execute(&mut *conn)
            .await?;
            sqlx::query(
                "UPDATE delivery.outbound_webhook_events e SET status = 'dead', \
                 lease_id = NULL, lease_until = NULL, last_error = 'attempts_exhausted', \
                 due_at = now(), dead_lettered_at = COALESCE(e.dead_lettered_at, now()), \
                 updated_at = now() \
                 FROM delivery.jobs j \
                 WHERE j.job_id = $1 AND j.kind = 'delivery.webhook' \
                   AND e.webhook_event_id::text = j.payload->>'webhook_event_id' \
                   AND e.status IN ('pending', 'failed', 'delivering')",
            )
            .bind(job_id)
            .execute(&mut *conn)
            .await?;
        }
        Ok(())
    }

    async fn release_or_complete(
        &self,
        conn: &mut PgConnection,
        lease: &Lease,
        job_id: Uuid,
    ) -> Result<()> {
        let status: Option<String> =
            sqlx::query_scalar("SELECT status FROM delivery.jobs WHERE job_id = $1")
                .bind(job_id)
                .fetch_optional(&mut *conn)
                .await?;
        if matches!(status.as_deref(), Some("pending" | "failed" | "processing")) {
            release_claimed_task(conn, lease).await
        } else {
            complete_claimed_task(&self.queue, conn, lease).await
        }
    }

    pub async fn reclaim_expired(&self, pool: &PgPool) -> Result<ReclaimOutcome> {
        let limit = i64::try_from(self.config.claim_batch)
            .map_err(|_| StorageError::Invalid("claim_batch overflow".into()))?;
        let mut tx = pool.begin().await?;
        let outcome = self
            .queue
            .reclaim_expired(&mut tx, KIND_DELIVERY_JOB, self.config.claim_batch)
            .await
            .map_err(rt)?;
        let rows = sqlx::query(
            "SELECT j.job_id, j.kind, j.attempt, j.max_attempts, j.payload, \
                    t.id AS task_id, t.status AS task_status \
             FROM delivery.jobs j \
             JOIN ops.tasks t ON t.kind = 'delivery.job' \
               AND t.dedupe_key = 'job:' || j.job_id::text \
             WHERE j.kind = ANY($2::text[]) AND j.status = 'processing' \
               AND j.lease_until < clock_timestamp() \
               AND t.status IN ('pending', 'dead') \
             ORDER BY j.job_id LIMIT $1 FOR UPDATE OF j, t SKIP LOCKED",
        )
        .bind(limit)
        .bind(DELIVERY_JOB_KINDS.as_slice())
        .fetch_all(&mut *tx)
        .await?;
        for row in &rows {
            let job_id: Uuid = row.try_get("job_id")?;
            let kind: String = row.try_get("kind")?;
            let attempt: i32 = row.try_get("attempt")?;
            let max_attempts: i32 = row.try_get("max_attempts")?;
            let payload: Value = row.try_get("payload")?;
            let task_id: i64 = row.try_get("task_id")?;
            let task_status: String = row.try_get("task_status")?;
            let dead = attempt >= max_attempts || task_status == "dead";
            let job_status = if dead { "dead" } else { "failed" };
            let next_task_status = if dead { "dead" } else { "pending" };
            sqlx::query(
                "UPDATE delivery.jobs SET status = $2, lease_id = NULL, lease_until = NULL, \
                 locked_by = NULL, last_error = 'lease_expired', due_at = clock_timestamp(), \
                 dead_lettered_at = CASE WHEN $2 = 'dead' \
                   THEN COALESCE(dead_lettered_at, clock_timestamp()) ELSE dead_lettered_at END, \
                 updated_at = clock_timestamp() \
                 WHERE job_id = $1 AND status = 'processing'",
            )
            .bind(job_id)
            .bind(job_status)
            .execute(&mut *tx)
            .await?;
            sqlx::query(
                "UPDATE ops.tasks SET status = $2, lease_id = NULL, lease_until = NULL, \
                 last_error = 'lease_expired', \
                 due_at = CASE WHEN $2 = 'pending' THEN now() ELSE due_at END, \
                 updated_at = now() WHERE id = $1",
            )
            .bind(task_id)
            .bind(next_task_status)
            .execute(&mut *tx)
            .await?;
            if kind == "delivery.webhook" {
                if let Some(event_id) = payload_uuid(&payload, "webhook_event_id") {
                    sqlx::query(
                        "UPDATE delivery.outbound_webhook_events SET status = $2, \
                         lease_id = NULL, lease_until = NULL, last_error = 'lease_expired', \
                         due_at = now(), \
                         dead_lettered_at = CASE WHEN $2 = 'dead' \
                           THEN COALESCE(dead_lettered_at, now()) ELSE dead_lettered_at END, \
                         updated_at = now() \
                         WHERE webhook_event_id = $1 \
                           AND status IN ('pending', 'failed', 'delivering')",
                    )
                    .bind(event_id)
                    .bind(job_status)
                    .execute(&mut *tx)
                    .await?;
                }
            }
        }
        tx.commit().await?;
        Ok(outcome)
    }

    /// Rollback bridge: delete nonterminal delivery tasks and return leased
    /// legacy rows to claimable legacy states. Repeat until `tasks_deleted == 0`.
    pub async fn drain_bridge(&self, pool: &PgPool, limit: usize) -> Result<DrainOutcome> {
        validate_batch("limit", limit).map_err(rt)?;
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let mut tx = pool.begin().await?;
        let deleted = sqlx::query(
            "WITH doomed AS ( \
               SELECT id FROM ops.tasks \
               WHERE kind = 'delivery.job' \
                 AND status IN ('pending', 'claimed', 'dead') \
               ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED \
             ) \
             DELETE FROM ops.tasks t USING doomed d WHERE t.id = d.id \
             RETURNING t.payload",
        )
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;
        let mut outcome = DrainOutcome {
            tasks_deleted: u64::try_from(deleted.len()).unwrap_or(u64::MAX),
            ..DrainOutcome::default()
        };
        for row in &deleted {
            let payload: Value = row.try_get("payload")?;
            let Some(job_id) = payload_uuid(&payload, "job_id") else {
                continue;
            };
            let res = sqlx::query(
                "UPDATE delivery.jobs SET \
                 status = CASE WHEN attempt >= max_attempts THEN 'dead' ELSE 'pending' END, \
                 lease_id = NULL, lease_until = NULL, locked_by = NULL, \
                 last_error = CASE WHEN attempt >= max_attempts THEN last_error \
                   ELSE 'bridge_drained' END, \
                 due_at = clock_timestamp(), \
                 dead_lettered_at = CASE WHEN attempt >= max_attempts \
                   THEN COALESCE(dead_lettered_at, clock_timestamp()) ELSE dead_lettered_at END, \
                 updated_at = clock_timestamp() \
                 WHERE job_id = $1 AND status = 'processing'",
            )
            .bind(job_id)
            .execute(&mut *tx)
            .await?;
            outcome.rows_reset += res.rows_affected();
            sqlx::query(
                "UPDATE delivery.outbound_webhook_events e SET \
                 status = CASE WHEN j.attempt >= j.max_attempts THEN 'dead' ELSE 'failed' END, \
                 lease_id = NULL, lease_until = NULL, last_error = 'bridge_drained', \
                 due_at = clock_timestamp(), \
                 dead_lettered_at = CASE WHEN j.attempt >= j.max_attempts \
                   THEN COALESCE(e.dead_lettered_at, clock_timestamp()) ELSE e.dead_lettered_at END, \
                 updated_at = clock_timestamp() \
                 FROM delivery.jobs j \
                 WHERE j.job_id = $1 AND j.kind = 'delivery.webhook' \
                   AND e.webhook_event_id::text = j.payload->>'webhook_event_id' \
                   AND e.status = 'delivering'",
            )
            .bind(job_id)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(outcome)
    }
}

impl TaskQueueAdapter for DeliveryQueueAdapter {
    fn subsystem(&self) -> &'static str {
        "delivery"
    }

    fn queue(&self) -> &TaskQueue {
        &self.queue
    }

    fn config(&self) -> &QueueAdapterConfig {
        &self.config
    }

    fn task_kinds(&self) -> &'static [&'static str] {
        &[KIND_DELIVERY_JOB]
    }
}

// ---------------------------------------------------------------------------
// Connector deliveries
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct ConnectorQueueAdapter {
    queue: TaskQueue,
    config: QueueAdapterConfig,
}

impl ConnectorQueueAdapter {
    pub fn new(config: QueueAdapterConfig) -> RuntimeResult<Self> {
        validate_config(&config)?;
        let queue = TaskQueue::new(config.runtime)?;
        Ok(Self { queue, config })
    }

    pub fn default_config() -> QueueAdapterConfig {
        QueueAdapterConfig {
            runtime: RuntimeConfig::default(),
            lease_ttl: Duration::from_secs(900),
            claim_batch: 20,
            bridge_batch: 100,
        }
    }

    pub fn with_defaults() -> RuntimeResult<Self> {
        Self::new(Self::default_config())
    }

    pub async fn bridge_legacy_rows(&self, pool: &PgPool) -> Result<BridgeOutcome> {
        let limit = i64::try_from(self.config.bridge_batch)
            .map_err(|_| StorageError::Invalid("bridge_batch overflow".into()))?;
        let mut tx = pool.begin().await?;
        let rows = sqlx::query(
            "SELECT j.job_id, j.status, j.attempt, j.max_attempts, j.due_at \
             FROM delivery.jobs j \
             WHERE j.kind = 'connector.deliver' \
               AND (j.status IN ('pending', 'failed') \
                    OR (j.status = 'processing' AND j.lease_until < clock_timestamp())) \
               AND NOT EXISTS ( \
                 SELECT 1 FROM ops.tasks t \
                 WHERE t.kind = 'connector.job' AND t.dedupe_key = 'job:' || j.job_id::text \
                   AND t.status IN ('pending', 'claimed', 'dead')) \
             ORDER BY j.due_at, j.job_id LIMIT $1 FOR UPDATE SKIP LOCKED",
        )
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;
        let mut outcome = BridgeOutcome::default();
        for row in &rows {
            let job_id: Uuid = row.try_get("job_id")?;
            let status: String = row.try_get("status")?;
            let attempt: i32 = row.try_get("attempt")?;
            let max_attempts: i32 = row.try_get("max_attempts")?;
            let due_at: DateTime<Utc> = row.try_get("due_at")?;
            if status != "processing" && attempt >= max_attempts {
                sqlx::query(
                    "UPDATE delivery.jobs SET status = 'dead', lease_id = NULL, \
                     lease_until = NULL, locked_by = NULL, last_error = 'worker_lease_expired', \
                     dead_lettered_at = COALESCE(dead_lettered_at, clock_timestamp()), \
                     updated_at = clock_timestamp() \
                     WHERE job_id = $1 AND status IN ('pending', 'failed')",
                )
                .bind(job_id)
                .execute(&mut *tx)
                .await?;
                sqlx::query(
                    "UPDATE delivery.connector_deliveries d SET status = 'dead', \
                     last_error = 'worker_lease_expired', lease_id = NULL, lease_until = NULL, \
                     updated_at = clock_timestamp() \
                     FROM delivery.jobs j \
                     WHERE j.job_id = $1 AND d.delivery_id::text = j.payload->>'delivery_id' \
                       AND d.status IN ('pending', 'failed')",
                )
                .bind(job_id)
                .execute(&mut *tx)
                .await?;
                outcome.rows_dead += 1;
                continue;
            }
            // Expired processing rows are recovered conservatively by
            // `reclaim_expired` (never blind-resubmitted here).
            let task_due = if status == "processing" {
                Utc::now()
            } else {
                due_at
            };
            let remaining = (max_attempts - attempt).max(1);
            if ensure_task(
                &mut tx,
                &self.queue,
                KIND_CONNECTOR_JOB,
                &job_dedupe(job_id),
                json!({"job_id": job_id.to_string()}),
                Some(task_due),
                remaining,
            )
            .await
            .map_err(rt)?
            {
                outcome.rows_bridged += 1;
            }
        }
        tx.commit().await?;
        Ok(outcome)
    }

    pub async fn claim_job(&self, pool: &PgPool) -> Result<Option<ClaimedRuntimeJob>> {
        let mut tx = pool.begin().await?;
        self.sweep_exhausted(&mut tx, 1).await?;
        let tasks = self
            .queue
            .claim(&mut tx, KIND_CONNECTOR_JOB, self.config.lease_ttl, 1)
            .await
            .map_err(rt)?;
        let Some(task) = tasks.into_iter().next() else {
            tx.commit().await?;
            return Ok(None);
        };
        let Some(job_id) = payload_uuid(&task.payload, "job_id") else {
            self.queue
                .fail(
                    &mut tx,
                    &task.lease,
                    Failure::permanent("queue.invalid_payload"),
                )
                .await
                .map_err(rt)?;
            tx.commit().await?;
            return Ok(None);
        };
        let updated: Option<Uuid> = sqlx::query_scalar(
            "UPDATE delivery.jobs j SET status = 'processing', lease_id = $2, \
             lease_until = $3, locked_by = 'connector-worker', attempt = attempt + 1, \
             updated_at = clock_timestamp() \
             WHERE j.job_id = $1 AND j.kind = 'connector.deliver' \
               AND j.status IN ('pending', 'failed') AND j.due_at <= clock_timestamp() \
               AND j.attempt < j.max_attempts \
               AND EXISTS ( \
                 SELECT 1 FROM ops.tasks t \
                 WHERE t.kind = 'connector.job' AND t.id = $4 \
                   AND t.dedupe_key = 'job:' || j.job_id::text \
                   AND t.status = 'claimed' AND t.lease_id = $2) \
             RETURNING j.job_id",
        )
        .bind(job_id)
        .bind(task.lease.lease_id)
        .bind(task.lease_until)
        .bind(task.lease.task_id)
        .fetch_optional(&mut *tx)
        .await?;
        let claimed = if let Some(job_id) = updated {
            crate::delivery::get_job(&mut *tx, job_id)
                .await?
                .map(|job| ClaimedRuntimeJob {
                    job,
                    lease_id: task.lease.lease_id,
                })
        } else {
            let status: Option<String> =
                sqlx::query_scalar("SELECT status FROM delivery.jobs WHERE job_id = $1")
                    .bind(job_id)
                    .fetch_optional(&mut *tx)
                    .await?;
            if matches!(status.as_deref(), Some("pending" | "failed" | "processing")) {
                release_claimed_task(&mut tx, &task.lease).await?;
            } else {
                complete_claimed_task(&self.queue, &mut tx, &task.lease).await?;
            }
            None
        };
        tx.commit().await?;
        Ok(claimed)
    }

    async fn sweep_exhausted(&self, conn: &mut PgConnection, limit: usize) -> Result<()> {
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let dead = sqlx::query(
            "WITH doomed AS ( \
               SELECT id FROM ops.tasks \
               WHERE kind = 'connector.job' AND status = 'pending' AND attempts >= max_attempts \
               ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED \
             ) \
             UPDATE ops.tasks t SET status = 'dead', lease_id = NULL, lease_until = NULL, \
               last_error = 'attempts_exhausted', updated_at = now() \
             FROM doomed d WHERE t.id = d.id RETURNING t.dedupe_key",
        )
        .bind(limit)
        .fetch_all(&mut *conn)
        .await?;
        for row in &dead {
            let dedupe: String = row.try_get("dedupe_key")?;
            let Some(job_id) = dedupe
                .strip_prefix(JOB_DEDUPE_PREFIX)
                .and_then(|raw| Uuid::parse_str(raw).ok())
            else {
                continue;
            };
            sqlx::query(
                "UPDATE delivery.jobs SET status = 'dead', lease_id = NULL, lease_until = NULL, \
                 locked_by = NULL, last_error = 'attempts_exhausted', \
                 dead_lettered_at = COALESCE(dead_lettered_at, clock_timestamp()), \
                 updated_at = clock_timestamp() \
                 WHERE job_id = $1 AND status IN ('pending', 'failed')",
            )
            .bind(job_id)
            .execute(&mut *conn)
            .await?;
            sqlx::query(
                "UPDATE delivery.connector_deliveries d SET status = 'dead', \
                 last_error = 'attempts_exhausted', lease_id = NULL, lease_until = NULL, \
                 updated_at = clock_timestamp() \
                 FROM delivery.jobs j \
                 WHERE j.job_id = $1 AND d.delivery_id::text = j.payload->>'delivery_id' \
                   AND d.status IN ('pending', 'failed')",
            )
            .bind(job_id)
            .execute(&mut *conn)
            .await?;
        }
        Ok(())
    }

    pub async fn reclaim_expired(&self, pool: &PgPool) -> Result<ReclaimOutcome> {
        let limit = i64::try_from(self.config.claim_batch)
            .map_err(|_| StorageError::Invalid("claim_batch overflow".into()))?;
        let mut tx = pool.begin().await?;
        let outcome = self
            .queue
            .reclaim_expired(&mut tx, KIND_CONNECTOR_JOB, self.config.claim_batch)
            .await
            .map_err(rt)?;
        let rows = sqlx::query(
            "SELECT j.job_id, j.max_attempts AS job_max_attempts, j.payload AS job_payload, \
                    d.delivery_id, d.kind, d.status AS delivery_status, d.attempts, \
                    d.max_attempts AS delivery_max_attempts, d.item_count, d.subject_id, \
                    d.payload AS delivery_payload, d.failure_summary AS prior_failure_summary, \
                    t.id AS task_id \
             FROM delivery.jobs j \
             JOIN ops.tasks t ON t.kind = 'connector.job' \
               AND t.dedupe_key = 'job:' || j.job_id::text \
             LEFT JOIN delivery.connector_deliveries d \
               ON d.delivery_id::text = j.payload->>'delivery_id' \
             WHERE j.kind = 'connector.deliver' AND j.status = 'processing' \
               AND j.lease_until < clock_timestamp() \
               AND t.status IN ('pending', 'dead') \
             ORDER BY j.job_id LIMIT $1 FOR UPDATE OF j, t SKIP LOCKED",
        )
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;
        for row in &rows {
            let job_id: Uuid = row.try_get("job_id")?;
            let task_id: i64 = row.try_get("task_id")?;
            let _ = crate::delivery::connectors::recover_connector_row_tx(&mut tx, row).await?;
            let (job_status, last_error): (String, Option<String>) =
                sqlx::query_as("SELECT status, last_error FROM delivery.jobs WHERE job_id = $1")
                    .bind(job_id)
                    .fetch_one(&mut *tx)
                    .await?;
            let task_status = match job_status.as_str() {
                "completed" => "done",
                "dead" => "dead",
                "failed" | "pending" => "pending",
                _ => "done",
            };
            sqlx::query(
                "UPDATE ops.tasks SET status = $2, lease_id = NULL, lease_until = NULL, \
                 last_error = $3, \
                 due_at = CASE WHEN $2 = 'pending' THEN now() ELSE due_at END, \
                 updated_at = now() WHERE id = $1",
            )
            .bind(task_id)
            .bind(task_status)
            .bind(last_error.as_deref())
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(outcome)
    }

    /// Rollback bridge: delete nonterminal connector tasks. Expired processing
    /// jobs are left for the legacy conservative recovery on lease expiry
    /// (never blind-resubmitted); lease expiry is forced so legacy recovery
    /// picks them up on the next tick.
    pub async fn drain_bridge(&self, pool: &PgPool, limit: usize) -> Result<DrainOutcome> {
        validate_batch("limit", limit).map_err(rt)?;
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let mut tx = pool.begin().await?;
        let deleted = sqlx::query(
            "WITH doomed AS ( \
               SELECT id FROM ops.tasks \
               WHERE kind = 'connector.job' \
                 AND status IN ('pending', 'claimed', 'dead') \
               ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED \
             ) \
             DELETE FROM ops.tasks t USING doomed d WHERE t.id = d.id \
             RETURNING t.payload",
        )
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;
        let mut outcome = DrainOutcome {
            tasks_deleted: u64::try_from(deleted.len()).unwrap_or(u64::MAX),
            ..DrainOutcome::default()
        };
        for row in &deleted {
            let payload: Value = row.try_get("payload")?;
            let Some(job_id) = payload_uuid(&payload, "job_id") else {
                continue;
            };
            let res = sqlx::query(
                "UPDATE delivery.jobs SET lease_until = clock_timestamp() - interval '1 second', \
                 updated_at = clock_timestamp() \
                 WHERE job_id = $1 AND status = 'processing'",
            )
            .bind(job_id)
            .execute(&mut *tx)
            .await?;
            outcome.rows_reset += res.rows_affected();
        }
        tx.commit().await?;
        Ok(outcome)
    }
}

impl TaskQueueAdapter for ConnectorQueueAdapter {
    fn subsystem(&self) -> &'static str {
        "connectors"
    }

    fn queue(&self) -> &TaskQueue {
        &self.queue
    }

    fn config(&self) -> &QueueAdapterConfig {
        &self.config
    }

    fn task_kinds(&self) -> &'static [&'static str] {
        &[KIND_CONNECTOR_JOB]
    }
}

// ---------------------------------------------------------------------------
// Import jobs
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct ImportQueueAdapter {
    queue: TaskQueue,
    config: QueueAdapterConfig,
}

impl ImportQueueAdapter {
    pub fn new(config: QueueAdapterConfig) -> RuntimeResult<Self> {
        validate_config(&config)?;
        let queue = TaskQueue::new(config.runtime)?;
        Ok(Self { queue, config })
    }

    pub fn default_config() -> QueueAdapterConfig {
        QueueAdapterConfig {
            runtime: RuntimeConfig::default(),
            lease_ttl: Duration::from_secs(120),
            claim_batch: 100,
            bridge_batch: 100,
        }
    }

    pub fn with_defaults() -> RuntimeResult<Self> {
        Self::new(Self::default_config())
    }

    pub async fn bridge_legacy_rows(&self, pool: &PgPool) -> Result<BridgeOutcome> {
        let limit = i64::try_from(self.config.bridge_batch)
            .map_err(|_| StorageError::Invalid("bridge_batch overflow".into()))?;
        let mut tx = pool.begin().await?;
        let rows = sqlx::query(
            "SELECT j.job_id, j.status, j.attempt, j.max_attempts, j.due_at, j.payload \
             FROM delivery.jobs j \
             WHERE j.kind = 'import.batch' \
               AND (j.status IN ('pending', 'failed') \
                    OR (j.status = 'processing' AND j.lease_until < clock_timestamp())) \
               AND NOT EXISTS ( \
                 SELECT 1 FROM ops.tasks t \
                 WHERE t.kind = 'import.job' AND t.dedupe_key = 'job:' || j.job_id::text \
                   AND t.status IN ('pending', 'claimed', 'dead')) \
             ORDER BY j.due_at, j.job_id LIMIT $1 FOR UPDATE SKIP LOCKED",
        )
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;
        let mut outcome = BridgeOutcome::default();
        for row in &rows {
            let job_id: Uuid = row.try_get("job_id")?;
            let status: String = row.try_get("status")?;
            let attempt: i32 = row.try_get("attempt")?;
            let max_attempts: i32 = row.try_get("max_attempts")?;
            let due_at: DateTime<Utc> = row.try_get("due_at")?;
            let payload: Value = row.try_get("payload")?;
            if attempt >= max_attempts {
                self.dead_letter_job(&mut tx, job_id, &payload, "lease_expired")
                    .await?;
                outcome.rows_dead += 1;
                continue;
            }
            let task_due = if status == "processing" {
                sqlx::query(
                    "UPDATE delivery.jobs SET status = 'pending', lease_id = NULL, \
                     lease_until = NULL, locked_by = NULL, last_error = 'lease_expired', \
                     due_at = clock_timestamp(), updated_at = clock_timestamp() \
                     WHERE job_id = $1 AND status = 'processing'",
                )
                .bind(job_id)
                .execute(&mut *tx)
                .await?;
                Utc::now()
            } else {
                due_at
            };
            let remaining = (max_attempts - attempt).max(1);
            if ensure_task(
                &mut tx,
                &self.queue,
                KIND_IMPORT_JOB,
                &job_dedupe(job_id),
                json!({"job_id": job_id.to_string()}),
                Some(task_due),
                remaining,
            )
            .await
            .map_err(rt)?
            {
                outcome.rows_bridged += 1;
            }
        }
        tx.commit().await?;
        Ok(outcome)
    }

    async fn dead_letter_job(
        &self,
        conn: &mut PgConnection,
        job_id: Uuid,
        payload: &Value,
        code: &str,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE delivery.jobs SET status = 'dead', lease_id = NULL, lease_until = NULL, \
             locked_by = NULL, last_error = $2, \
             dead_lettered_at = COALESCE(dead_lettered_at, clock_timestamp()), \
             updated_at = clock_timestamp() \
             WHERE job_id = $1 AND status NOT IN ('completed', 'dead')",
        )
        .bind(job_id)
        .bind(code)
        .execute(&mut *conn)
        .await?;
        if let Some(import_id) = payload_uuid(payload, "import_id") {
            let last_error = json!({"code": "import_worker_attempts_exhausted", "message": code});
            sqlx::query(
                "UPDATE app.import_jobs SET state = 'failed', last_error = $2, \
                 completed_at = COALESCE(completed_at, clock_timestamp()), \
                 updated_at = clock_timestamp() \
                 WHERE import_id = $1 AND state IN ('pending', 'running', 'paused')",
            )
            .bind(import_id)
            .bind(last_error)
            .execute(&mut *conn)
            .await?;
        }
        Ok(())
    }

    async fn sweep_exhausted(&self, conn: &mut PgConnection, limit: usize) -> Result<()> {
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let dead = sqlx::query(
            "WITH doomed AS ( \
               SELECT id FROM ops.tasks \
               WHERE kind = 'import.job' AND status = 'pending' AND attempts >= max_attempts \
               ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED \
             ) \
             UPDATE ops.tasks t SET status = 'dead', lease_id = NULL, lease_until = NULL, \
               last_error = 'attempts_exhausted', updated_at = now() \
             FROM doomed d WHERE t.id = d.id RETURNING t.dedupe_key",
        )
        .bind(limit)
        .fetch_all(&mut *conn)
        .await?;
        for row in &dead {
            let dedupe: String = row.try_get("dedupe_key")?;
            let Some(job_id) = dedupe
                .strip_prefix(JOB_DEDUPE_PREFIX)
                .and_then(|raw| Uuid::parse_str(raw).ok())
            else {
                continue;
            };
            let payload: Option<Value> = sqlx::query_scalar(
                "SELECT payload FROM delivery.jobs WHERE job_id = $1 \
                 AND status IN ('pending', 'failed')",
            )
            .bind(job_id)
            .fetch_optional(&mut *conn)
            .await?;
            if let Some(payload) = payload {
                self.dead_letter_job(conn, job_id, &payload, "attempts_exhausted")
                    .await?;
            }
        }
        Ok(())
    }

    pub async fn claim_job(&self, pool: &PgPool) -> Result<Option<crate::imports::ClaimedJob>> {
        let mut tx = pool.begin().await?;
        self.sweep_exhausted(&mut tx, 1).await?;
        let tasks = self
            .queue
            .claim(&mut tx, KIND_IMPORT_JOB, self.config.lease_ttl, 1)
            .await
            .map_err(rt)?;
        let Some(task) = tasks.into_iter().next() else {
            tx.commit().await?;
            return Ok(None);
        };
        let Some(job_id) = payload_uuid(&task.payload, "job_id") else {
            self.queue
                .fail(
                    &mut tx,
                    &task.lease,
                    Failure::permanent("queue.invalid_payload"),
                )
                .await
                .map_err(rt)?;
            tx.commit().await?;
            return Ok(None);
        };
        let row = sqlx::query(
            "UPDATE delivery.jobs j SET status = 'processing', lease_id = $2, \
             lease_until = $3, locked_by = 'import-worker', attempt = attempt + 1, \
             updated_at = clock_timestamp() \
             WHERE j.job_id = $1 AND j.kind = 'import.batch' \
               AND j.status IN ('pending', 'failed') AND j.due_at <= clock_timestamp() \
               AND j.attempt < j.max_attempts \
               AND EXISTS ( \
                 SELECT 1 FROM ops.tasks t \
                 WHERE t.kind = 'import.job' AND t.id = $4 \
                   AND t.dedupe_key = 'job:' || j.job_id::text \
                   AND t.status = 'claimed' AND t.lease_id = $2) \
             RETURNING j.payload, j.attempt, j.max_attempts",
        )
        .bind(job_id)
        .bind(task.lease.lease_id)
        .bind(task.lease_until)
        .bind(task.lease.task_id)
        .fetch_optional(&mut *tx)
        .await?;
        let claimed = match row {
            Some(row) => {
                let payload: Value = row.try_get("payload")?;
                let attempt: i32 = row.try_get("attempt")?;
                let max_attempts: i32 = row.try_get("max_attempts")?;
                Some(crate::imports::ClaimedJob {
                    job_id,
                    lease_id: task.lease.lease_id,
                    payload,
                    attempt,
                    max_attempts,
                })
            }
            None => {
                let existing: Option<String> =
                    sqlx::query_scalar("SELECT status FROM delivery.jobs WHERE job_id = $1")
                        .bind(job_id)
                        .fetch_optional(&mut *tx)
                        .await?;
                match existing.as_deref() {
                    Some("pending" | "failed" | "processing") => {
                        release_claimed_task(&mut tx, &task.lease).await?;
                    }
                    _ => {
                        complete_claimed_task(&self.queue, &mut tx, &task.lease).await?;
                    }
                }
                None
            }
        };
        tx.commit().await?;
        Ok(claimed)
    }

    pub async fn reclaim_expired(&self, pool: &PgPool) -> Result<ReclaimOutcome> {
        let limit = i64::try_from(self.config.claim_batch)
            .map_err(|_| StorageError::Invalid("claim_batch overflow".into()))?;
        let mut tx = pool.begin().await?;
        let outcome = self
            .queue
            .reclaim_expired(&mut tx, KIND_IMPORT_JOB, self.config.claim_batch)
            .await
            .map_err(rt)?;
        let rows = sqlx::query(
            "SELECT j.job_id, j.attempt, j.max_attempts, j.payload, \
                    t.id AS task_id, t.status AS task_status \
             FROM delivery.jobs j \
             JOIN ops.tasks t ON t.kind = 'import.job' \
               AND t.dedupe_key = 'job:' || j.job_id::text \
             WHERE j.kind = 'import.batch' AND j.status = 'processing' \
               AND j.lease_until < clock_timestamp() \
               AND t.status IN ('pending', 'dead') \
             ORDER BY j.job_id LIMIT $1 FOR UPDATE OF j, t SKIP LOCKED",
        )
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;
        for row in &rows {
            let job_id: Uuid = row.try_get("job_id")?;
            let attempt: i32 = row.try_get("attempt")?;
            let max_attempts: i32 = row.try_get("max_attempts")?;
            let payload: Value = row.try_get("payload")?;
            let task_id: i64 = row.try_get("task_id")?;
            let task_status: String = row.try_get("task_status")?;
            if attempt >= max_attempts || task_status == "dead" {
                self.dead_letter_job(&mut tx, job_id, &payload, "lease_expired")
                    .await?;
                sqlx::query(
                    "UPDATE ops.tasks SET status = 'dead', lease_id = NULL, lease_until = NULL, \
                     last_error = 'lease_expired', updated_at = now() WHERE id = $1",
                )
                .bind(task_id)
                .execute(&mut *tx)
                .await?;
            } else {
                sqlx::query(
                    "UPDATE delivery.jobs SET status = 'failed', lease_id = NULL, \
                     lease_until = NULL, locked_by = NULL, last_error = 'lease_expired', \
                     due_at = clock_timestamp(), updated_at = clock_timestamp() \
                     WHERE job_id = $1 AND status = 'processing'",
                )
                .bind(job_id)
                .execute(&mut *tx)
                .await?;
                sqlx::query(
                    "UPDATE ops.tasks SET status = 'pending', lease_id = NULL, \
                     lease_until = NULL, last_error = 'lease_expired', due_at = now(), \
                     updated_at = now() WHERE id = $1",
                )
                .bind(task_id)
                .execute(&mut *tx)
                .await?;
            }
        }
        tx.commit().await?;
        Ok(outcome)
    }

    pub async fn drain_bridge(&self, pool: &PgPool, limit: usize) -> Result<DrainOutcome> {
        validate_batch("limit", limit).map_err(rt)?;
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let mut tx = pool.begin().await?;
        let deleted = sqlx::query(
            "WITH doomed AS ( \
               SELECT id FROM ops.tasks \
               WHERE kind = 'import.job' \
                 AND status IN ('pending', 'claimed', 'dead') \
               ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED \
             ) \
             DELETE FROM ops.tasks t USING doomed d WHERE t.id = d.id \
             RETURNING t.payload",
        )
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;
        let mut outcome = DrainOutcome {
            tasks_deleted: u64::try_from(deleted.len()).unwrap_or(u64::MAX),
            ..DrainOutcome::default()
        };
        for row in &deleted {
            let payload: Value = row.try_get("payload")?;
            let Some(job_id) = payload_uuid(&payload, "job_id") else {
                continue;
            };
            let res = sqlx::query(
                "UPDATE delivery.jobs SET status = 'pending', lease_id = NULL, \
                 lease_until = NULL, locked_by = NULL, last_error = NULL, \
                 due_at = clock_timestamp(), updated_at = clock_timestamp() \
                 WHERE job_id = $1 AND status = 'processing'",
            )
            .bind(job_id)
            .execute(&mut *tx)
            .await?;
            outcome.rows_reset += res.rows_affected();
        }
        tx.commit().await?;
        Ok(outcome)
    }
}

impl TaskQueueAdapter for ImportQueueAdapter {
    fn subsystem(&self) -> &'static str {
        "imports"
    }

    fn queue(&self) -> &TaskQueue {
        &self.queue
    }

    fn config(&self) -> &QueueAdapterConfig {
        &self.config
    }

    fn task_kinds(&self) -> &'static [&'static str] {
        &[KIND_IMPORT_JOB]
    }
}

// ---------------------------------------------------------------------------
// Privacy erasure steps
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct PrivacyQueueAdapter {
    queue: TaskQueue,
    config: QueueAdapterConfig,
}

impl PrivacyQueueAdapter {
    pub fn new(config: QueueAdapterConfig) -> RuntimeResult<Self> {
        validate_config(&config)?;
        let queue = TaskQueue::new(config.runtime)?;
        Ok(Self { queue, config })
    }

    pub fn default_config() -> QueueAdapterConfig {
        QueueAdapterConfig {
            runtime: RuntimeConfig::default(),
            lease_ttl: Duration::from_secs(60),
            claim_batch: 100,
            bridge_batch: 100,
        }
    }

    pub fn with_defaults() -> RuntimeResult<Self> {
        Self::new(Self::default_config())
    }

    pub async fn bridge_legacy_rows(&self, pool: &PgPool) -> Result<BridgeOutcome> {
        let limit = i64::try_from(self.config.bridge_batch)
            .map_err(|_| StorageError::Invalid("bridge_batch overflow".into()))?;
        let mut tx = pool.begin().await?;
        let rows = sqlx::query(
            "SELECT s.request_id, s.step_name, s.status \
             FROM identity.deletion_request_steps s \
             JOIN identity.deletion_requests r ON r.request_id = s.request_id \
             WHERE r.status IN ('pending', 'in_progress') \
               AND (s.status = 'pending' \
                    OR (s.status = 'in_progress' \
                        AND s.started_at < clock_timestamp() - interval '60 seconds')) \
               AND NOT EXISTS ( \
                 SELECT 1 FROM ops.tasks t \
                 WHERE t.kind = 'privacy.erasure_step' \
                   AND t.dedupe_key = 'privacy.step:' || s.request_id::text || ':' || s.step_name \
                   AND t.status IN ('pending', 'claimed', 'dead')) \
             ORDER BY s.step_order, r.requested_at LIMIT $1 \
             FOR UPDATE OF s SKIP LOCKED",
        )
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;
        let mut outcome = BridgeOutcome::default();
        for row in &rows {
            let request_id: Uuid = row.try_get("request_id")?;
            let step_name: String = row.try_get("step_name")?;
            let status: String = row.try_get("status")?;
            if status == "in_progress" {
                sqlx::query(
                    "UPDATE identity.deletion_request_steps SET status = 'pending', \
                     started_at = NULL, updated_at = clock_timestamp() \
                     WHERE request_id = $1 AND step_name = $2 AND status = 'in_progress'",
                )
                .bind(request_id)
                .bind(&step_name)
                .execute(&mut *tx)
                .await?;
            }
            let payload = json!({
                "request_id": request_id.to_string(),
                "step_name": step_name,
            });
            if ensure_task(
                &mut tx,
                &self.queue,
                KIND_PRIVACY_STEP,
                &privacy_dedupe(request_id, &step_name),
                payload,
                None,
                crate::durable::MAX_ATTEMPTS_LIMIT,
            )
            .await
            .map_err(rt)?
            {
                outcome.rows_bridged += 1;
            }
        }
        tx.commit().await?;
        Ok(outcome)
    }

    pub async fn claim_step(&self, pool: &PgPool) -> Result<Option<ClaimedPrivacyStep>> {
        let mut tx = pool.begin().await?;
        // Drain obsolete pending bridge rows on every pass, even while valid
        // work is available. This prevents terminal/orphaned rows from being
        // starved behind a continuously replenished eligible backlog.
        sqlx::query(
            "WITH stale AS ( \
               SELECT t.id, s.request_id, s.step_name, s.status AS step_status, \
                      r.status AS request_status, \
                      CASE WHEN s.status IN ('completed', 'skipped') \
                                OR (r.status = 'cancelled' \
                                    AND s.status IN ('pending', 'in_progress')) \
                           THEN 'done' ELSE 'dead' END AS task_status, \
                      CASE WHEN s.status IN ('completed', 'skipped') \
                                OR (r.status = 'cancelled' \
                                    AND s.status IN ('pending', 'in_progress')) THEN NULL \
                           WHEN r.status = 'completed' THEN \
                             'privacy.completed_request_unfinished_step' \
                           ELSE 'privacy.terminal_or_orphaned_step' END AS last_error \
                 FROM ops.tasks t \
                 LEFT JOIN identity.deletion_request_steps s \
                   ON t.dedupe_key = 'privacy.step:' || s.request_id::text || ':' || s.step_name \
                 LEFT JOIN identity.deletion_requests r ON r.request_id = s.request_id \
                WHERE t.kind = 'privacy.erasure_step' AND t.status = 'pending' \
                  AND (s.request_id IS NULL OR s.status IN ('completed', 'failed', 'skipped') \
                       OR r.request_id IS NULL \
                       OR r.status IN ('completed', 'failed', 'cancelled')) \
                ORDER BY t.due_at, t.id LIMIT 100 FOR UPDATE OF t SKIP LOCKED \
             ), reconciled_steps AS ( \
               UPDATE identity.deletion_request_steps s \
                  SET status = CASE WHEN stale.request_status = 'cancelled' THEN 'skipped' \
                                    ELSE 'failed' END, \
                      error = CASE WHEN stale.request_status = 'completed' \
                                   THEN 'privacy.completed_request_unfinished_step' \
                                   WHEN stale.request_status = 'failed' \
                                   THEN 'privacy.request_terminal' \
                                   ELSE 'privacy.terminal_or_orphaned_step' END, \
                      completed_at = clock_timestamp(), updated_at = clock_timestamp() \
                 FROM stale \
                WHERE s.request_id = stale.request_id AND s.step_name = stale.step_name \
                  AND stale.step_status IN ('pending', 'in_progress') \
               RETURNING s.request_id \
             ), failed_requests AS ( \
               UPDATE identity.deletion_requests r \
                  SET status = 'failed', completed_at = NULL, \
                      error = 'privacy.completed_request_unfinished_step', \
                      updated_at = clock_timestamp() \
                 FROM (SELECT DISTINCT request_id FROM stale \
                        WHERE request_status = 'completed' \
                          AND step_status IN ('pending', 'in_progress', 'failed')) broken \
                WHERE r.request_id = broken.request_id AND r.status = 'completed' \
               RETURNING r.request_id \
             ) \
             UPDATE ops.tasks t \
                SET status = stale.task_status, last_error = stale.last_error, \
                    updated_at = clock_timestamp() \
               FROM stale WHERE t.id = stale.id",
        )
        .execute(&mut *tx)
        .await?;
        // Only active requests can become newly failed due to retry exhaustion.
        // Completed/cancelled requests were reconciled above, so this path must
        // never overwrite their per-step state.
        let dead = sqlx::query(
            "WITH doomed AS ( \
               SELECT id FROM ops.tasks \
               WHERE kind = 'privacy.erasure_step' AND status = 'pending' \
                 AND attempts >= max_attempts \
                 AND EXISTS ( \
                   SELECT 1 FROM identity.deletion_request_steps s \
                   JOIN identity.deletion_requests r ON r.request_id = s.request_id \
                    WHERE ops.tasks.dedupe_key = \
                          'privacy.step:' || s.request_id::text || ':' || s.step_name \
                      AND s.status IN ('pending', 'in_progress') \
                      AND r.status IN ('pending', 'in_progress')) \
               ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED \
             ) \
             UPDATE ops.tasks t SET status = 'dead', lease_id = NULL, lease_until = NULL, \
               last_error = 'attempts_exhausted', updated_at = now() \
             FROM doomed d WHERE t.id = d.id RETURNING t.payload",
        )
        .fetch_all(&mut *tx)
        .await?;
        for row in &dead {
            let payload: Value = row.try_get("payload")?;
            if let (Some(request_id), Some(step_name)) =
                (payload_uuid(&payload, "request_id"), payload_step(&payload))
            {
                self.fail_legacy_step(&mut tx, request_id, &step_name, "attempts_exhausted")
                    .await?;
            }
        }
        let eligible_task_id: Option<i64> = sqlx::query_scalar(
            "SELECT t.id FROM ops.tasks t \
             JOIN identity.deletion_request_steps s \
               ON t.dedupe_key = 'privacy.step:' || s.request_id::text || ':' || s.step_name \
             JOIN identity.deletion_requests r ON r.request_id = s.request_id \
             WHERE t.kind = 'privacy.erasure_step' AND t.status = 'pending' \
               AND t.due_at <= now() AND r.status IN ('pending', 'in_progress') \
               AND (s.status = 'pending' OR (s.status = 'in_progress' \
                    AND s.started_at < clock_timestamp() - interval '60 seconds')) \
               AND NOT EXISTS ( \
                 SELECT 1 FROM identity.deletion_request_steps previous \
                 WHERE previous.request_id = s.request_id \
                   AND previous.step_order < s.step_order \
                   AND previous.status <> 'completed') \
             ORDER BY t.priority DESC, t.due_at, t.id LIMIT 1 \
             FOR UPDATE OF s SKIP LOCKED",
        )
        .fetch_optional(&mut *tx)
        .await?;
        let tasks = if let Some(task_id) = eligible_task_id {
            self.queue
                .claim_selected(
                    &mut tx,
                    KIND_PRIVACY_STEP,
                    self.config.lease_ttl,
                    &[task_id],
                )
                .await
                .map_err(rt)?
        } else {
            // Retain the invalid/stale-task cleanup path. Valid but later saga
            // steps are released by the predecessor guard below.
            self.queue
                .claim(&mut tx, KIND_PRIVACY_STEP, self.config.lease_ttl, 1)
                .await
                .map_err(rt)?
        };
        let Some(task) = tasks.into_iter().next() else {
            tx.commit().await?;
            return Ok(None);
        };
        let (Some(request_id), Some(step_name)) = (
            payload_uuid(&task.payload, "request_id"),
            payload_step(&task.payload),
        ) else {
            self.queue
                .fail(
                    &mut tx,
                    &task.lease,
                    Failure::permanent("queue.invalid_payload"),
                )
                .await
                .map_err(rt)?;
            tx.commit().await?;
            return Ok(None);
        };
        let updated: Option<Uuid> = sqlx::query_scalar(
            "UPDATE identity.deletion_request_steps s \
             SET status = 'in_progress', attempts = attempts + 1, \
                 started_at = clock_timestamp(), updated_at = clock_timestamp() \
             WHERE s.request_id = $1 AND s.step_name = $2 \
               AND s.status IN ('pending', 'in_progress') \
               AND EXISTS ( \
                 SELECT 1 FROM identity.deletion_requests r \
                 WHERE r.request_id = s.request_id \
                   AND r.status IN ('pending', 'in_progress')) \
               AND NOT EXISTS ( \
                 SELECT 1 FROM identity.deletion_request_steps previous \
                 WHERE previous.request_id = s.request_id \
                   AND previous.step_order < s.step_order \
                   AND previous.status <> 'completed') \
               AND EXISTS ( \
                 SELECT 1 FROM ops.tasks t \
                 WHERE t.kind = 'privacy.erasure_step' AND t.id = $3 \
                   AND t.dedupe_key = 'privacy.step:' || $1::text || ':' || $2 \
                   AND t.status = 'claimed' AND t.lease_id = $4) \
             RETURNING s.request_id",
        )
        .bind(request_id)
        .bind(&step_name)
        .bind(task.lease.task_id)
        .bind(task.lease.lease_id)
        .fetch_optional(&mut *tx)
        .await?;
        if updated.is_some() {
            sqlx::query(
                "UPDATE identity.deletion_requests SET status = 'in_progress', \
                 started_at = COALESCE(started_at, clock_timestamp()), \
                 updated_at = clock_timestamp() \
                 WHERE request_id = $1 AND status = 'pending'",
            )
            .bind(request_id)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            return Ok(Some(ClaimedPrivacyStep {
                task,
                request_id,
                step_name,
            }));
        }
        let existing: Option<(String, String)> = sqlx::query_as(
            "SELECT s.status, r.status FROM identity.deletion_request_steps s \
             JOIN identity.deletion_requests r ON r.request_id = s.request_id \
             WHERE s.request_id = $1 AND s.step_name = $2",
        )
        .bind(request_id)
        .bind(&step_name)
        .fetch_optional(&mut *tx)
        .await?;
        match existing {
            Some((step_status, req_status))
                if matches!(step_status.as_str(), "pending" | "in_progress")
                    && matches!(req_status.as_str(), "pending" | "in_progress") =>
            {
                release_claimed_task(&mut tx, &task.lease).await?;
            }
            Some((step_status, req_status))
                if matches!(step_status.as_str(), "pending" | "in_progress")
                    && req_status == "cancelled" =>
            {
                self.fail_legacy_step(&mut tx, request_id, &step_name, "privacy.request_cancelled")
                    .await?;
                complete_claimed_task(&self.queue, &mut tx, &task.lease).await?;
            }
            Some((step_status, req_status))
                if matches!(step_status.as_str(), "pending" | "in_progress")
                    && matches!(req_status.as_str(), "completed" | "failed") =>
            {
                self.fail_legacy_step(&mut tx, request_id, &step_name, "privacy.request_terminal")
                    .await?;
                self.queue
                    .fail(
                        &mut tx,
                        &task.lease,
                        Failure::permanent("privacy.terminal_request_unfinished_step"),
                    )
                    .await
                    .map_err(rt)?;
            }
            Some((step_status, _)) if step_status == "failed" => {
                self.queue
                    .fail(
                        &mut tx,
                        &task.lease,
                        Failure::permanent("privacy.step_already_failed"),
                    )
                    .await
                    .map_err(rt)?;
            }
            None => {
                self.queue
                    .fail(
                        &mut tx,
                        &task.lease,
                        Failure::permanent("privacy.orphaned_step_task"),
                    )
                    .await
                    .map_err(rt)?;
            }
            _ => {
                complete_claimed_task(&self.queue, &mut tx, &task.lease).await?;
            }
        }
        tx.commit().await?;
        Ok(None)
    }

    async fn fail_legacy_step(
        &self,
        conn: &mut PgConnection,
        request_id: Uuid,
        step_name: &str,
        error: &str,
    ) -> Result<()> {
        let request_status: Option<String> = sqlx::query_scalar(
            "SELECT r.status FROM identity.deletion_requests r \
             JOIN identity.deletion_request_steps s ON s.request_id = r.request_id \
             WHERE r.request_id = $1 AND s.step_name = $2 \
               AND s.status IN ('pending', 'in_progress') \
             FOR UPDATE OF r, s",
        )
        .bind(request_id)
        .bind(step_name)
        .fetch_optional(&mut *conn)
        .await?;
        let Some(request_status) = request_status else {
            return Ok(());
        };
        let cancelled = request_status == "cancelled";
        let detail = if request_status == "completed" {
            "privacy.completed_request_unfinished_step"
        } else if cancelled {
            "privacy.request_cancelled"
        } else {
            error
        }
        .chars()
        .take(2000)
        .collect::<String>();
        let res = sqlx::query(
            "UPDATE identity.deletion_request_steps \
             SET status = CASE WHEN $3 THEN 'skipped' ELSE 'failed' END, \
                 error = CASE WHEN $3 THEN NULL ELSE $4 END, \
             completed_at = clock_timestamp(), updated_at = clock_timestamp() \
             WHERE request_id = $1 AND step_name = $2 \
               AND status IN ('pending', 'in_progress')",
        )
        .bind(request_id)
        .bind(step_name)
        .bind(cancelled)
        .bind(&detail)
        .execute(&mut *conn)
        .await?;
        if res.rows_affected() > 0 && !cancelled && request_status != "failed" {
            sqlx::query(
                "UPDATE identity.deletion_requests SET status = 'failed', \
                 completed_at = NULL, error = $2, \
                 updated_at = clock_timestamp() \
                 WHERE request_id = $1 \
                   AND status IN ('pending', 'in_progress', 'completed')",
            )
            .bind(request_id)
            .bind(&detail)
            .execute(&mut *conn)
            .await?;
        }
        Ok(())
    }

    pub async fn complete_step(
        &self,
        pool: &PgPool,
        lease: &Lease,
        request_id: Uuid,
        step_name: &str,
        result: &Value,
    ) -> Result<()> {
        let mut tx = pool.begin().await?;
        let res = sqlx::query(
            "UPDATE ops.tasks SET status = 'done', lease_id = NULL, lease_until = NULL, \
             last_error = NULL, updated_at = now() \
             WHERE id = $1 AND lease_id = $2 AND fencing_token = $3 AND status = 'claimed' \
               AND dedupe_key = 'privacy.step:' || $4::text || ':' || $5",
        )
        .bind(lease.task_id)
        .bind(lease.lease_id)
        .bind(lease.fencing_token)
        .bind(request_id)
        .bind(step_name)
        .execute(&mut *tx)
        .await?;
        if res.rows_affected() != 1 {
            tx.rollback().await.ok();
            return Err(rt(RuntimeError::StaleLease {
                task_id: lease.task_id,
            }));
        }
        let step = sqlx::query(
            "UPDATE identity.deletion_request_steps SET status = 'completed', result = $3, \
             error = NULL, completed_at = clock_timestamp(), updated_at = clock_timestamp() \
             WHERE request_id = $1 AND step_name = $2 AND status = 'in_progress'",
        )
        .bind(request_id)
        .bind(step_name)
        .bind(result)
        .execute(&mut *tx)
        .await?;
        if step.rows_affected() != 1 {
            tx.rollback().await.ok();
            return Err(rt(RuntimeError::StaleLease {
                task_id: lease.task_id,
            }));
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn fail_step(
        &self,
        pool: &PgPool,
        lease: &Lease,
        request_id: Uuid,
        step_name: &str,
        error: &str,
    ) -> Result<()> {
        let error = error.chars().take(2000).collect::<String>();
        let mut tx = pool.begin().await?;
        let res = sqlx::query(
            "UPDATE ops.tasks SET status = 'dead', lease_id = NULL, lease_until = NULL, \
             last_error = $6, updated_at = now() \
             WHERE id = $1 AND lease_id = $2 AND fencing_token = $3 AND status = 'claimed' \
               AND dedupe_key = 'privacy.step:' || $4::text || ':' || $5",
        )
        .bind(lease.task_id)
        .bind(lease.lease_id)
        .bind(lease.fencing_token)
        .bind(request_id)
        .bind(step_name)
        .bind(&error)
        .execute(&mut *tx)
        .await?;
        if res.rows_affected() != 1 {
            tx.rollback().await.ok();
            return Err(rt(RuntimeError::StaleLease {
                task_id: lease.task_id,
            }));
        }
        let step = sqlx::query(
            "UPDATE identity.deletion_request_steps SET status = 'failed', error = $3, \
             completed_at = clock_timestamp(), updated_at = clock_timestamp() \
             WHERE request_id = $1 AND step_name = $2 AND status = 'in_progress'",
        )
        .bind(request_id)
        .bind(step_name)
        .bind(&error)
        .execute(&mut *tx)
        .await?;
        if step.rows_affected() != 1 {
            tx.rollback().await.ok();
            return Err(rt(RuntimeError::StaleLease {
                task_id: lease.task_id,
            }));
        }
        sqlx::query(
            "UPDATE identity.deletion_requests SET status = 'failed', error = $2, \
             updated_at = clock_timestamp() \
             WHERE request_id = $1 AND status IN ('pending', 'in_progress')",
        )
        .bind(request_id)
        .bind(&error)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn reclaim_expired(&self, pool: &PgPool) -> Result<ReclaimOutcome> {
        let limit = i64::try_from(self.config.claim_batch)
            .map_err(|_| StorageError::Invalid("claim_batch overflow".into()))?;
        let mut tx = pool.begin().await?;
        let outcome = self
            .queue
            .reclaim_expired(&mut tx, KIND_PRIVACY_STEP, self.config.claim_batch)
            .await
            .map_err(rt)?;
        let dead = sqlx::query(
            "SELECT t.payload FROM ops.tasks t \
             JOIN identity.deletion_request_steps s \
               ON t.dedupe_key = 'privacy.step:' || s.request_id::text || ':' || s.step_name \
             WHERE t.kind = 'privacy.erasure_step' AND t.status = 'dead' \
               AND s.status IN ('pending', 'in_progress') \
             ORDER BY t.id LIMIT $1 FOR UPDATE OF t, s SKIP LOCKED",
        )
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;
        for row in &dead {
            let payload: Value = row.try_get("payload")?;
            if let (Some(request_id), Some(step_name)) =
                (payload_uuid(&payload, "request_id"), payload_step(&payload))
            {
                self.fail_legacy_step(&mut tx, request_id, &step_name, "lease_expired")
                    .await?;
            }
        }
        tx.commit().await?;
        Ok(outcome)
    }

    pub async fn drain_bridge(&self, pool: &PgPool, limit: usize) -> Result<DrainOutcome> {
        validate_batch("limit", limit).map_err(rt)?;
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let mut tx = pool.begin().await?;
        let deleted = sqlx::query(
            "WITH doomed AS ( \
               SELECT id FROM ops.tasks \
               WHERE kind = 'privacy.erasure_step' \
                 AND status IN ('pending', 'claimed', 'dead') \
               ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED \
             ) \
             DELETE FROM ops.tasks t USING doomed d WHERE t.id = d.id \
             RETURNING t.payload",
        )
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;
        let mut outcome = DrainOutcome {
            tasks_deleted: u64::try_from(deleted.len()).unwrap_or(u64::MAX),
            ..DrainOutcome::default()
        };
        for row in &deleted {
            let payload: Value = row.try_get("payload")?;
            let (Some(request_id), Some(step_name)) =
                (payload_uuid(&payload, "request_id"), payload_step(&payload))
            else {
                continue;
            };
            let res = sqlx::query(
                "UPDATE identity.deletion_request_steps SET status = 'pending', \
                 started_at = NULL, updated_at = clock_timestamp() \
                 WHERE request_id = $1 AND step_name = $2 \
                   AND status IN ('pending', 'in_progress')",
            )
            .bind(request_id)
            .bind(step_name)
            .execute(&mut *tx)
            .await?;
            outcome.rows_reset += res.rows_affected();
        }
        tx.commit().await?;
        Ok(outcome)
    }
}

impl TaskQueueAdapter for PrivacyQueueAdapter {
    fn subsystem(&self) -> &'static str {
        "privacy"
    }

    fn queue(&self) -> &TaskQueue {
        &self.queue
    }

    fn config(&self) -> &QueueAdapterConfig {
        &self.config
    }

    fn task_kinds(&self) -> &'static [&'static str] {
        &[KIND_PRIVACY_STEP]
    }
}
