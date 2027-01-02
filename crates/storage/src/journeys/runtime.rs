//! DUR-004 journey adapter over the durable task queue.
//!
//! Legacy `journeys.journey_signals` / `journeys.journey_waiters` rows stay
//! the source of truth for run/wait state. The bridge maps eligible legacy
//! rows onto `ops.tasks` rows keyed by the legacy id; both sides filter on
//! that mapping so a row is claimed by exactly one side, while leases,
//! fencing tokens, retry backoff and expiry reclaim live in `ops.tasks`.

use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use sqlx::{PgConnection, PgPool, Row};
use uuid::Uuid;

use crate::durable::{
    sanitize_failure, ClaimedTask, Completion, FailOutcome, Failure, Lease, NewTask,
    ReclaimOutcome, RuntimeConfig, RuntimeError, TaskQueue, MAX_BATCH_SIZE,
};

use super::{Signal, Waiter};

pub const KIND_SIGNAL: &str = "journey.signal";
pub const KIND_TIMER: &str = "journey.timer";
pub const KIND_EVENT_WAITER: &str = "journey.event_waiter";
const EVENT_WAIT_BATCH: usize = 50;
const SIGNAL_PREFIX: &str = "journey.signal:";
const WAITER_PREFIX: &str = "journey.waiter:";

type RuntimeResult<T> = std::result::Result<T, RuntimeError>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JourneyRuntimeConfig {
    pub runtime: RuntimeConfig,
    pub lease_ttl: Duration,
    pub claim_batch: usize,
    pub bridge_batch: usize,
}

impl Default for JourneyRuntimeConfig {
    fn default() -> Self {
        Self {
            runtime: RuntimeConfig::default(),
            lease_ttl: Duration::from_secs(30),
            claim_batch: 100,
            bridge_batch: 100,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BridgeOutcome {
    pub signals_bridged: u64,
    pub waiters_bridged: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DrainOutcome {
    pub tasks_deleted: u64,
    pub signals_reset: u64,
    pub waiters_reset: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignalSettlement {
    Completed,
    Deferred,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaiterSettlement {
    Completed,
    Rescheduled,
}

#[derive(Debug, Clone)]
pub struct ClaimedJourneySignal {
    pub task: ClaimedTask,
    pub signal: Signal,
}

#[derive(Debug, Clone)]
pub struct ClaimedJourneyWaiter {
    pub task: ClaimedTask,
    pub waiter: Waiter,
}

#[derive(Debug, Clone)]
pub struct JourneyRuntimeAdapter {
    queue: TaskQueue,
    config: JourneyRuntimeConfig,
    lease_ms: i64,
}

impl JourneyRuntimeAdapter {
    pub fn new(config: JourneyRuntimeConfig) -> RuntimeResult<Self> {
        let queue = TaskQueue::new(config.runtime)?;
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
        let lease_ms = i64::try_from(config.lease_ttl.as_millis()).map_err(|_| {
            RuntimeError::invalid(
                "lease_ttl",
                "runtime.invalid_lease_ttl",
                "millisecond overflow",
            )
        })?;
        Ok(Self {
            queue,
            config,
            lease_ms,
        })
    }

    /// Map eligible legacy rows to `ops.tasks` in bounded batches. Rows that
    /// already have an active task are skipped; rows whose mapped task is
    /// terminal are re-armed for replay. Stale legacy leases are cleared so the
    /// old owner is fenced.
    pub async fn bridge_legacy_rows(&self, pool: &PgPool) -> RuntimeResult<BridgeOutcome> {
        let limit = i64::try_from(self.config.bridge_batch).map_err(|_| {
            RuntimeError::invalid("bridge_batch", "runtime.invalid_batch_size", "overflow")
        })?;
        let mut tx = pool.begin().await?;
        let mut outcome = BridgeOutcome::default();
        let signals = sqlx::query(
            "WITH candidates AS ( \
               SELECT s.signal_id FROM journeys.journey_signals s \
               WHERE (s.status = 'pending' \
                      OR (s.status = 'processing' AND s.lease_until < clock_timestamp())) \
                 AND NOT EXISTS ( \
                   SELECT 1 FROM ops.tasks t \
                   WHERE t.kind = 'journey.signal' \
                     AND t.dedupe_key = 'journey.signal:' || s.signal_id::text \
                     AND t.status IN ('pending', 'claimed', 'dead')) \
               ORDER BY s.received_at, s.signal_id LIMIT $1 FOR UPDATE SKIP LOCKED \
             ) \
             UPDATE journeys.journey_signals s \
             SET status = 'pending', lease_id = NULL, lease_until = NULL, \
                 processed_at = NULL, error = NULL \
             FROM candidates c WHERE s.signal_id = c.signal_id \
             RETURNING s.signal_id",
        )
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;
        for row in &signals {
            let signal_id: Uuid = row.try_get("signal_id")?;
            let dedupe = format!("{SIGNAL_PREFIX}{signal_id}");
            let payload = json!({"signal_id": signal_id.to_string()});
            if self
                .ensure_task(&mut tx, KIND_SIGNAL, &dedupe, payload, None)
                .await?
            {
                outcome.signals_bridged += 1;
            }
        }

        let waiters = sqlx::query(
            "WITH candidates AS ( \
               SELECT w.run_id, w.node_id, w.wait_type, w.due_at \
               FROM journeys.journey_waiters w \
               WHERE (w.status = 'waiting' \
                      OR (w.status = 'claimed' AND w.lease_until < clock_timestamp())) \
                 AND NOT EXISTS ( \
                   SELECT 1 FROM ops.tasks t \
                   WHERE t.kind IN ('journey.timer', 'journey.event_waiter') \
                     AND t.dedupe_key = 'journey.waiter:' || w.run_id::text || ':' || w.node_id \
                     AND t.status IN ('pending', 'claimed', 'dead')) \
               ORDER BY COALESCE(w.due_at, w.created_at), w.created_at, w.run_id, w.node_id \
               LIMIT $1 FOR UPDATE SKIP LOCKED \
             ) \
             UPDATE journeys.journey_waiters w \
             SET status = 'waiting', lease_id = NULL, lease_until = NULL \
             FROM candidates c \
             WHERE w.run_id = c.run_id AND w.node_id = c.node_id \
             RETURNING w.run_id, w.node_id, w.wait_type, w.due_at",
        )
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;
        for row in &waiters {
            let run_id: Uuid = row.try_get("run_id")?;
            let node_id: String = row.try_get("node_id")?;
            let wait_type: String = row.try_get("wait_type")?;
            let due_at: Option<DateTime<Utc>> = row.try_get("due_at")?;
            let kind = if wait_type == "duration" || due_at.is_some() {
                KIND_TIMER
            } else {
                KIND_EVENT_WAITER
            };
            let dedupe = format!("{WAITER_PREFIX}{run_id}:{node_id}");
            let payload = json!({"run_id": run_id.to_string(), "node_id": node_id});
            if self
                .ensure_task(&mut tx, kind, &dedupe, payload, due_at)
                .await?
            {
                outcome.waiters_bridged += 1;
            }
        }
        // A rescheduled waiter changes the domain due time; keep fresh pending
        // timer tasks aligned without overriding retry backoff.
        sqlx::query(
            "UPDATE ops.tasks t SET due_at = w.due_at, updated_at = now() \
             FROM journeys.journey_waiters w \
             WHERE t.kind = 'journey.timer' AND t.status = 'pending' \
               AND t.last_error IS NULL \
               AND t.dedupe_key = 'journey.waiter:' || w.run_id::text || ':' || w.node_id \
               AND w.status = 'waiting' \
               AND w.due_at IS NOT NULL AND t.due_at IS DISTINCT FROM w.due_at",
        )
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(outcome)
    }

    async fn ensure_task(
        &self,
        conn: &mut PgConnection,
        kind: &str,
        dedupe_key: &str,
        payload: Value,
        due_at: Option<DateTime<Utc>>,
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
                 due_at = COALESCE($3, now()), attempts = 0, lease_id = NULL, \
                 lease_until = NULL, last_error = NULL, updated_at = now() \
                 WHERE id = $1 AND status IN ('done', 'cancelled')",
            )
            .bind(id)
            .bind(&payload)
            .bind(due_at)
            .execute(&mut *conn)
            .await?;
            return Ok(res.rows_affected() == 1);
        }
        let mut task = NewTask::new(kind, payload).dedupe_key(dedupe_key);
        if let Some(due) = due_at {
            task = task.due_at(due);
        }
        self.queue.enqueue(conn, task).await?;
        Ok(true)
    }

    pub async fn claim_signals(&self, pool: &PgPool) -> RuntimeResult<Vec<ClaimedJourneySignal>> {
        let limit = i64::try_from(self.config.claim_batch).map_err(|_| {
            RuntimeError::invalid("claim_batch", "runtime.invalid_batch_size", "overflow")
        })?;
        let mut tx = pool.begin().await?;
        let candidates = sqlx::query(
            "SELECT t.id AS task_id \
             FROM ops.tasks t \
             JOIN journeys.journey_signals s \
               ON t.dedupe_key = 'journey.signal:' || s.signal_id::text \
             WHERE t.kind = 'journey.signal' \
               AND t.status = 'pending' \
               AND t.due_at <= now() \
               AND (s.status = 'pending' \
                    OR (s.status = 'processing' AND s.lease_until < clock_timestamp()) \
                    OR s.status IN ('processed', 'failed')) \
             ORDER BY t.priority DESC, t.due_at, t.id \
             LIMIT $1 FOR UPDATE OF t, s SKIP LOCKED",
        )
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;
        let lease_id = Uuid::now_v7();
        let mut out = Vec::with_capacity(candidates.len());
        for candidate in &candidates {
            let task_id: i64 = candidate.try_get("task_id")?;
            let Some(task) = claim_task_row(&mut tx, task_id, lease_id, self.lease_ms).await?
            else {
                continue;
            };
            let Some(signal_id) = payload_uuid(&task.payload, "signal_id") else {
                self.queue
                    .fail(
                        &mut tx,
                        &task.lease,
                        Failure::permanent("journey.invalid_payload"),
                    )
                    .await?;
                continue;
            };
            let row = sqlx::query(
                "UPDATE journeys.journey_signals s \
                 SET status = 'processing', lease_id = $2, lease_until = $3, \
                     attempts = s.attempts + 1 \
                 WHERE s.signal_id = $1 \
                   AND (s.status = 'pending' \
                        OR (s.status = 'processing' AND s.lease_until < clock_timestamp())) \
                 RETURNING s.signal_id, s.signal_type, s.dedupe_key, s.event_id, \
                   s.event_type, s.user_id, s.occurred_at, s.payload",
            )
            .bind(signal_id)
            .bind(task.lease.lease_id)
            .bind(task.lease_until)
            .fetch_optional(&mut *tx)
            .await?;
            match row {
                Some(row) => out.push(ClaimedJourneySignal {
                    task,
                    signal: signal_from_row(&row),
                }),
                None => {
                    self.queue
                        .complete(&mut tx, &task.lease, Completion::done())
                        .await?;
                }
            }
        }
        tx.commit().await?;
        Ok(out)
    }

    pub async fn claim_due_waiters(
        &self,
        pool: &PgPool,
    ) -> RuntimeResult<Vec<ClaimedJourneyWaiter>> {
        let limit = i64::try_from(self.config.claim_batch).map_err(|_| {
            RuntimeError::invalid("claim_batch", "runtime.invalid_batch_size", "overflow")
        })?;
        let mut tx = pool.begin().await?;
        let candidates = sqlx::query(
            "SELECT t.id AS task_id \
             FROM ops.tasks t \
             JOIN journeys.journey_waiters w \
               ON t.dedupe_key = 'journey.waiter:' || w.run_id::text || ':' || w.node_id \
             WHERE t.kind = 'journey.timer' \
               AND t.status = 'pending' \
               AND t.due_at <= now() \
               AND (w.status IN ('fired', 'cancelled', 'expired', 'failed') \
                    OR (w.due_at IS NOT NULL AND w.due_at <= clock_timestamp() \
                        AND (w.status = 'waiting' \
                             OR (w.status = 'claimed' AND w.lease_until < clock_timestamp())))) \
             ORDER BY t.priority DESC, t.due_at, t.id \
             LIMIT $1 FOR UPDATE OF t, w SKIP LOCKED",
        )
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;
        let lease_id = Uuid::now_v7();
        let mut out = Vec::with_capacity(candidates.len());
        for candidate in &candidates {
            let task_id: i64 = candidate.try_get("task_id")?;
            let Some(task) = claim_task_row(&mut tx, task_id, lease_id, self.lease_ms).await?
            else {
                continue;
            };
            let (Some(run_id), Some(node_id)) = (
                payload_uuid(&task.payload, "run_id"),
                payload_node(&task.payload),
            ) else {
                self.queue
                    .fail(
                        &mut tx,
                        &task.lease,
                        Failure::permanent("journey.invalid_payload"),
                    )
                    .await?;
                continue;
            };
            let row = sqlx::query(
                "UPDATE journeys.journey_waiters w \
                 SET status = 'claimed', lease_id = $3, lease_until = $4, \
                     claimed_at = clock_timestamp(), attempts = w.attempts + 1 \
                 WHERE w.run_id = $1 AND w.node_id = $2 \
                   AND w.due_at IS NOT NULL AND w.due_at <= clock_timestamp() \
                   AND (w.status = 'waiting' \
                        OR (w.status = 'claimed' AND w.lease_until < clock_timestamp())) \
                 RETURNING w.run_id, w.node_id, w.journey_id, w.user_id, \
                   w.wait_type, w.event_type, w.due_at",
            )
            .bind(run_id)
            .bind(&node_id)
            .bind(task.lease.lease_id)
            .bind(task.lease_until)
            .fetch_optional(&mut *tx)
            .await?;
            match row {
                Some(row) => out.push(ClaimedJourneyWaiter {
                    task,
                    waiter: waiter_from_row(&row),
                }),
                None => {
                    self.queue
                        .complete(&mut tx, &task.lease, Completion::done())
                        .await?;
                }
            }
        }
        tx.commit().await?;
        Ok(out)
    }

    /// Targeted event-wait claim over mapped timer/event-waiter tasks. Ignores
    /// the waiter timeout `due_at` so an early event wins the single task
    /// before the timer worker can claim it.
    pub async fn claim_event_waiters(
        &self,
        pool: &PgPool,
        event_type: &str,
        user_id: &str,
    ) -> RuntimeResult<Vec<ClaimedJourneyWaiter>> {
        let limit = i64::try_from(self.config.claim_batch.min(EVENT_WAIT_BATCH)).map_err(|_| {
            RuntimeError::invalid("claim_batch", "runtime.invalid_batch_size", "overflow")
        })?;
        let mut tx = pool.begin().await?;
        let candidates = sqlx::query(
            "SELECT t.id AS task_id, w.run_id, w.node_id \
             FROM journeys.journey_waiters w \
             JOIN ops.tasks t \
               ON t.kind IN ('journey.timer', 'journey.event_waiter') \
              AND t.dedupe_key = 'journey.waiter:' || w.run_id::text || ':' || w.node_id \
             WHERE w.wait_type = 'event' \
               AND w.event_type = $1 \
               AND w.user_id = $2 \
               AND w.status IN ('waiting', 'claimed') \
               AND (w.status = 'waiting' OR w.lease_until < clock_timestamp()) \
               AND t.status = 'pending' \
             ORDER BY w.created_at, w.run_id, w.node_id \
             LIMIT $3 FOR UPDATE OF t, w SKIP LOCKED",
        )
        .bind(event_type)
        .bind(user_id)
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;
        let lease_id = Uuid::now_v7();
        let mut out = Vec::with_capacity(candidates.len());
        for candidate in &candidates {
            let task_id: i64 = candidate.try_get("task_id")?;
            let run_id: Uuid = candidate.try_get("run_id")?;
            let node_id: String = candidate.try_get("node_id")?;
            let Some(task) = claim_task_row(&mut tx, task_id, lease_id, self.lease_ms).await?
            else {
                continue;
            };
            let waiter_row = sqlx::query(
                "UPDATE journeys.journey_waiters w \
                 SET status = 'claimed', lease_id = $3, lease_until = $4, \
                     claimed_at = clock_timestamp(), attempts = w.attempts + 1 \
                 WHERE w.run_id = $1 AND w.node_id = $2 \
                   AND w.status IN ('waiting', 'claimed') \
                 RETURNING w.run_id, w.node_id, w.journey_id, w.user_id, \
                   w.wait_type, w.event_type, w.due_at",
            )
            .bind(run_id)
            .bind(&node_id)
            .bind(task.lease.lease_id)
            .bind(task.lease_until)
            .fetch_optional(&mut *tx)
            .await?;
            match waiter_row {
                Some(row) => out.push(ClaimedJourneyWaiter {
                    task,
                    waiter: waiter_from_row(&row),
                }),
                None => {
                    self.queue
                        .complete(&mut tx, &task.lease, Completion::done())
                        .await?;
                }
            }
        }
        tx.commit().await?;
        Ok(out)
    }

    /// Settle a claimed signal task atomically with its fenced legacy row.
    /// A legacy row left `pending` by scheduled deferral re-arms the task
    /// without consuming the attempt.
    pub async fn settle_signal(
        &self,
        pool: &PgPool,
        lease: &Lease,
        signal_id: Uuid,
        status: &str,
        error: Option<&str>,
    ) -> RuntimeResult<SignalSettlement> {
        if !matches!(status, "processed" | "failed") {
            return Err(RuntimeError::invalid(
                "status",
                "runtime.invalid_status",
                "signal settlement status must be processed or failed",
            ));
        }
        let mut tx = pool.begin().await?;
        let row: Option<(String, Option<String>)> = sqlx::query_as(
            "SELECT status, error FROM journeys.journey_signals \
             WHERE signal_id = $1 FOR UPDATE",
        )
        .bind(signal_id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((legacy_status, legacy_error)) = row else {
            return Err(RuntimeError::StaleLease {
                task_id: lease.task_id,
            });
        };
        if legacy_status == "pending" {
            let reason = legacy_error.as_deref().or(error).unwrap_or("deferred");
            let res = sqlx::query(
                "UPDATE ops.tasks \
                 SET status = 'pending', lease_id = NULL, lease_until = NULL, \
                     attempts = GREATEST(attempts - 1, 0), due_at = now(), \
                     last_error = $4, updated_at = now() \
                 WHERE id = $1 AND lease_id = $2 AND fencing_token = $3 \
                   AND status = 'claimed'",
            )
            .bind(lease.task_id)
            .bind(lease.lease_id)
            .bind(lease.fencing_token)
            .bind(reason)
            .execute(&mut *tx)
            .await?;
            if res.rows_affected() != 1 {
                return Err(RuntimeError::StaleLease {
                    task_id: lease.task_id,
                });
            }
            tx.commit().await?;
            return Ok(SignalSettlement::Deferred);
        }
        if legacy_status != "processing" {
            return Err(RuntimeError::StaleLease {
                task_id: lease.task_id,
            });
        }
        let res = sqlx::query(
            "UPDATE journeys.journey_signals \
             SET status = $3, error = $4, processed_at = clock_timestamp(), \
                 lease_id = NULL, lease_until = NULL \
             WHERE signal_id = $1 AND lease_id = $2 AND status = 'processing'",
        )
        .bind(signal_id)
        .bind(lease.lease_id)
        .bind(status)
        .bind(error)
        .execute(&mut *tx)
        .await?;
        if res.rows_affected() != 1 {
            return Err(RuntimeError::StaleLease {
                task_id: lease.task_id,
            });
        }
        self.queue
            .complete(&mut tx, lease, Completion::done())
            .await?;
        tx.commit().await?;
        Ok(SignalSettlement::Completed)
    }

    pub async fn fail_signal(
        &self,
        pool: &PgPool,
        lease: &Lease,
        signal_id: Uuid,
        failure: Failure,
    ) -> RuntimeResult<FailOutcome> {
        let mut tx = pool.begin().await?;
        let row: Option<(String, Option<Uuid>)> = sqlx::query_as(
            "SELECT status, lease_id FROM journeys.journey_signals \
             WHERE signal_id = $1 FOR UPDATE",
        )
        .bind(signal_id)
        .fetch_optional(&mut *tx)
        .await?;
        let owns_legacy = matches!(
            &row,
            Some((status, lease_id))
                if status == "processing" && *lease_id == Some(lease.lease_id)
        );
        if !owns_legacy {
            tx.rollback().await?;
            return Err(RuntimeError::StaleLease {
                task_id: lease.task_id,
            });
        }
        let error_text = match sanitize_failure(&failure.error) {
            Ok(error) => error.to_string(),
            Err(error) => {
                tx.rollback().await?;
                return Err(error);
            }
        };
        let outcome = match self.queue.fail(&mut tx, lease, failure).await {
            Ok(outcome) => outcome,
            Err(error) => {
                tx.rollback().await?;
                return Err(error);
            }
        };
        let res = match outcome {
            FailOutcome::Retried { .. } => {
                sqlx::query(
                    "UPDATE journeys.journey_signals \
                     SET status = 'pending', lease_id = NULL, lease_until = NULL, \
                         processed_at = NULL, error = $3 \
                     WHERE signal_id = $1 AND lease_id = $2 AND status = 'processing'",
                )
                .bind(signal_id)
                .bind(lease.lease_id)
                .bind(&error_text)
                .execute(&mut *tx)
                .await?
            }
            FailOutcome::Dead => {
                sqlx::query(
                    "UPDATE journeys.journey_signals \
                     SET status = 'failed', lease_id = NULL, lease_until = NULL, \
                         processed_at = clock_timestamp(), error = $3 \
                     WHERE signal_id = $1 AND lease_id = $2 AND status = 'processing'",
                )
                .bind(signal_id)
                .bind(lease.lease_id)
                .bind(&error_text)
                .execute(&mut *tx)
                .await?
            }
        };
        if res.rows_affected() != 1 {
            tx.rollback().await?;
            return Err(RuntimeError::StaleLease {
                task_id: lease.task_id,
            });
        }
        tx.commit().await?;
        Ok(outcome)
    }

    pub async fn settle_waiter(
        &self,
        pool: &PgPool,
        lease: &Lease,
        run_id: Uuid,
        node_id: &str,
    ) -> RuntimeResult<WaiterSettlement> {
        let mut tx = pool.begin().await?;
        let row: Option<(String, Option<DateTime<Utc>>)> = sqlx::query_as(
            "SELECT status, due_at FROM journeys.journey_waiters \
             WHERE run_id = $1 AND node_id = $2 FOR UPDATE",
        )
        .bind(run_id)
        .bind(node_id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((legacy_status, due_at)) = row else {
            return Err(RuntimeError::StaleLease {
                task_id: lease.task_id,
            });
        };
        if legacy_status == "waiting" {
            let res = sqlx::query(
                "UPDATE ops.tasks \
                 SET status = 'pending', lease_id = NULL, lease_until = NULL, \
                     attempts = GREATEST(attempts - 1, 0), \
                     due_at = COALESCE($4, now()), last_error = NULL, updated_at = now() \
                 WHERE id = $1 AND lease_id = $2 AND fencing_token = $3 \
                   AND status = 'claimed'",
            )
            .bind(lease.task_id)
            .bind(lease.lease_id)
            .bind(lease.fencing_token)
            .bind(due_at)
            .execute(&mut *tx)
            .await?;
            if res.rows_affected() != 1 {
                return Err(RuntimeError::StaleLease {
                    task_id: lease.task_id,
                });
            }
            tx.commit().await?;
            return Ok(WaiterSettlement::Rescheduled);
        }
        if matches!(
            legacy_status.as_str(),
            "fired" | "cancelled" | "expired" | "failed"
        ) {
            self.queue
                .complete(&mut tx, lease, Completion::done())
                .await?;
            tx.commit().await?;
            return Ok(WaiterSettlement::Completed);
        }
        Err(RuntimeError::StaleLease {
            task_id: lease.task_id,
        })
    }

    pub async fn fail_waiter(
        &self,
        pool: &PgPool,
        lease: &Lease,
        run_id: Uuid,
        node_id: &str,
        failure: Failure,
    ) -> RuntimeResult<FailOutcome> {
        let mut tx = pool.begin().await?;
        let row: Option<(String, Option<Uuid>, Option<DateTime<Utc>>)> = sqlx::query_as(
            "SELECT status, lease_id, due_at FROM journeys.journey_waiters \
             WHERE run_id = $1 AND node_id = $2 FOR UPDATE",
        )
        .bind(run_id)
        .bind(node_id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((status, lease_id, due_at)) = row else {
            tx.rollback().await?;
            return Err(RuntimeError::StaleLease {
                task_id: lease.task_id,
            });
        };
        if status != "claimed" || lease_id != Some(lease.lease_id) {
            tx.rollback().await?;
            return Err(RuntimeError::StaleLease {
                task_id: lease.task_id,
            });
        }
        let outcome = match self
            .queue
            .fail_not_before(&mut tx, lease, failure, due_at)
            .await
        {
            Ok(outcome) => outcome,
            Err(error) => {
                tx.rollback().await?;
                return Err(error);
            }
        };
        let res = match outcome {
            FailOutcome::Retried { .. } => {
                sqlx::query(
                    "UPDATE journeys.journey_waiters \
                     SET status = 'waiting', lease_id = NULL, lease_until = NULL \
                     WHERE run_id = $1 AND node_id = $2 AND lease_id = $3 \
                       AND status = 'claimed'",
                )
                .bind(run_id)
                .bind(node_id)
                .bind(lease.lease_id)
                .execute(&mut *tx)
                .await?
            }
            FailOutcome::Dead => {
                sqlx::query(
                    "UPDATE journeys.journey_waiters \
                     SET status = 'failed', lease_id = NULL, lease_until = NULL, \
                         completed_at = clock_timestamp() \
                     WHERE run_id = $1 AND node_id = $2 AND lease_id = $3 \
                       AND status = 'claimed'",
                )
                .bind(run_id)
                .bind(node_id)
                .bind(lease.lease_id)
                .execute(&mut *tx)
                .await?
            }
        };
        if res.rows_affected() != 1 {
            tx.rollback().await?;
            return Err(RuntimeError::StaleLease {
                task_id: lease.task_id,
            });
        }
        tx.commit().await?;
        Ok(outcome)
    }

    /// Bounded lease-expiry sweep across journey task kinds. Tasks that become
    /// `dead` mark their legacy row `failed` loudly in the same transaction.
    pub async fn reclaim_expired(&self, pool: &PgPool) -> RuntimeResult<ReclaimOutcome> {
        let limit = i64::try_from(self.config.claim_batch).map_err(|_| {
            RuntimeError::invalid("claim_batch", "runtime.invalid_batch_size", "overflow")
        })?;
        let mut tx = pool.begin().await?;
        let mut outcome = ReclaimOutcome::default();
        for kind in [KIND_SIGNAL, KIND_TIMER, KIND_EVENT_WAITER] {
            let part = self
                .queue
                .reclaim_expired(&mut tx, kind, self.config.claim_batch)
                .await?;
            outcome.requeued += part.requeued;
            outcome.dead += part.dead;
        }
        sqlx::query(
            "WITH candidates AS ( \
               SELECT s.signal_id FROM journeys.journey_signals s \
               JOIN ops.tasks t \
                 ON t.kind = 'journey.signal' \
                AND t.dedupe_key = 'journey.signal:' || s.signal_id::text \
               WHERE t.status = 'dead' \
                 AND s.status IN ('pending', 'processing') \
               ORDER BY t.id LIMIT $1 \
               FOR UPDATE OF s SKIP LOCKED \
             ) \
             UPDATE journeys.journey_signals s \
             SET status = 'failed', error = 'lease_expired', \
                 processed_at = clock_timestamp(), lease_id = NULL, lease_until = NULL \
             FROM candidates c \
             WHERE s.signal_id = c.signal_id",
        )
        .bind(limit)
        .execute(&mut *tx)
        .await?;
        for kind in [KIND_TIMER, KIND_EVENT_WAITER] {
            sqlx::query(
                "WITH candidates AS ( \
                   SELECT w.run_id, w.node_id FROM journeys.journey_waiters w \
                   JOIN ops.tasks t \
                     ON t.kind = $2 \
                    AND t.dedupe_key = 'journey.waiter:' || w.run_id::text || ':' || w.node_id \
                   WHERE t.status = 'dead' \
                     AND w.status IN ('waiting', 'claimed') \
                   ORDER BY t.id LIMIT $1 \
                   FOR UPDATE OF w SKIP LOCKED \
                 ) \
                 UPDATE journeys.journey_waiters w \
                 SET status = 'failed', completed_at = clock_timestamp(), \
                     lease_id = NULL, lease_until = NULL \
                 FROM candidates c \
                 WHERE w.run_id = c.run_id AND w.node_id = c.node_id",
            )
            .bind(limit)
            .bind(kind)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(outcome)
    }
}

/// Rollback bridge: delete nonterminal journey tasks and return their legacy
/// rows to the claimable legacy states. Run after stopping durable journey
/// workers; repeat in bounded batches until `tasks_deleted` is zero.
pub async fn drain_journey_bridge(pool: &PgPool, limit: usize) -> RuntimeResult<DrainOutcome> {
    validate_batch("limit", limit)?;
    let limit = i64::try_from(limit)
        .map_err(|_| RuntimeError::invalid("limit", "runtime.invalid_batch_size", "overflow"))?;
    let mut tx = pool.begin().await?;
    let deleted = sqlx::query(
        "WITH doomed AS ( \
           SELECT id FROM ops.tasks \
           WHERE kind IN ('journey.signal', 'journey.timer', 'journey.event_waiter') \
             AND status IN ('pending', 'claimed', 'dead') \
           ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED \
         ) \
         DELETE FROM ops.tasks t USING doomed d WHERE t.id = d.id \
         RETURNING t.kind, t.payload",
    )
    .bind(limit)
    .fetch_all(&mut *tx)
    .await?;
    let mut outcome = DrainOutcome {
        tasks_deleted: u64::try_from(deleted.len()).unwrap_or(u64::MAX),
        ..DrainOutcome::default()
    };
    for row in &deleted {
        let kind: String = row.try_get("kind")?;
        let payload: Value = row.try_get("payload")?;
        if kind == KIND_SIGNAL {
            let Some(signal_id) = payload_uuid(&payload, "signal_id") else {
                continue;
            };
            let res = sqlx::query(
                "UPDATE journeys.journey_signals \
                 SET status = 'pending', lease_id = NULL, lease_until = NULL, \
                     processed_at = NULL, error = NULL \
                 WHERE signal_id = $1 AND status IN ('pending', 'processing')",
            )
            .bind(signal_id)
            .execute(&mut *tx)
            .await?;
            outcome.signals_reset += res.rows_affected();
        } else {
            let (Some(run_id), Some(node_id)) =
                (payload_uuid(&payload, "run_id"), payload_node(&payload))
            else {
                continue;
            };
            let res = sqlx::query(
                "UPDATE journeys.journey_waiters \
                 SET status = 'waiting', lease_id = NULL, lease_until = NULL \
                 WHERE run_id = $1 AND node_id = $2 AND status IN ('waiting', 'claimed')",
            )
            .bind(run_id)
            .bind(node_id)
            .execute(&mut *tx)
            .await?;
            outcome.waiters_reset += res.rows_affected();
        }
    }
    tx.commit().await?;
    Ok(outcome)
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

fn payload_uuid(payload: &Value, field: &str) -> Option<Uuid> {
    payload
        .get(field)
        .and_then(Value::as_str)
        .and_then(|value| value.parse::<Uuid>().ok())
}

fn payload_node(payload: &Value) -> Option<String> {
    payload
        .get("node_id")
        .and_then(Value::as_str)
        .map(str::to_string)
}

fn signal_from_row(row: &sqlx::postgres::PgRow) -> Signal {
    Signal {
        signal_id: row.get("signal_id"),
        signal_type: row.get("signal_type"),
        dedupe_key: row.get("dedupe_key"),
        event_id: row.get("event_id"),
        event_type: row.get("event_type"),
        user_id: row.get("user_id"),
        occurred_at: row.get("occurred_at"),
        payload: row.get("payload"),
    }
}

fn waiter_from_row(row: &sqlx::postgres::PgRow) -> Waiter {
    Waiter {
        run_id: row.get("run_id"),
        node_id: row.get("node_id"),
        journey_id: row.get("journey_id"),
        user_id: row.get("user_id"),
        wait_type: row.get("wait_type"),
        event_type: row.get("event_type"),
        due_at: row.get("due_at"),
    }
}

async fn claim_task_row(
    conn: &mut PgConnection,
    task_id: i64,
    lease_id: Uuid,
    lease_ms: i64,
) -> RuntimeResult<Option<ClaimedTask>> {
    let row = sqlx::query(
        "UPDATE ops.tasks \
         SET status = 'claimed', lease_id = $2, \
             lease_until = now() + make_interval(secs => ($3::bigint / 1000.0)::double precision), \
             fencing_token = fencing_token + 1, attempts = attempts + 1, updated_at = now() \
         WHERE id = $1 AND status = 'pending' \
         RETURNING id, lease_id, fencing_token, kind, payload, attempts, \
           max_attempts, due_at, priority, lease_until",
    )
    .bind(task_id)
    .bind(lease_id)
    .bind(lease_ms)
    .fetch_optional(&mut *conn)
    .await?;
    row.as_ref().map(claimed_task_from_row).transpose()
}

fn claimed_task_from_row(row: &sqlx::postgres::PgRow) -> RuntimeResult<ClaimedTask> {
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
