//! DUR-003 segment dirty-user adapter over the durable task queue.
//!
//! Durable mode marks dirty work as `segment.dirty_user` tasks in `ops.tasks`
//! (deduped per segment/customer/time window), claims them with leases and
//! fencing tokens, and settles membership changes atomically with the task.
//! The legacy `segments.segment_dirty_users` queue remains authoritative in
//! legacy mode; the bridge drains claimable legacy rows into tasks, and
//! `drain_dirty_bridge` restores tasks back to legacy rows for rollback.

use std::time::Duration;

use chrono::{DateTime, Utc};
use open_engage_domain::CustomerId;
use serde_json::{json, Value};
use sqlx::{PgConnection, PgPool, Row};
use uuid::Uuid;

use crate::durable::{
    ClaimedTask, Completion, EnqueueOutcome, FailOutcome, Failure, Lease, NewTask,
    ReclaimOutcome, RuntimeConfig, RuntimeError, TaskQueue, MAX_BATCH_SIZE,
};
use crate::{Result, StorageError};

use super::evaluation::{
    advance_user_epoch, apply_evaluation_rows, current_user_epoch_conn, Evaluation,
};
use super::lock_user_epochs;

pub const KIND_DIRTY_USER: &str = "segment.dirty_user";
const DEDUPE_PREFIX: &str = "segment.dirty_user:";
const ALL_SCOPE: &str = "all";
const ABSENCE_SWEEP_SCOPE: &str = "absence_sweep";
const ALLOWED_REASONS: [&str; 6] = [
    "event",
    "profile",
    "segment_rule_changed",
    "reconcile",
    "absence_sweep",
    "static_import",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentIds(pub Vec<Uuid>);

impl From<Vec<Uuid>> for SegmentIds {
    fn from(segment_ids: Vec<Uuid>) -> Self {
        Self(segment_ids)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirtyUsersConfig {
    pub runtime: RuntimeConfig,
    pub lease_ttl: Duration,
    pub claim_batch: usize,
    pub bridge_batch: usize,
    pub dedupe_window_secs: i64,
}

impl Default for DirtyUsersConfig {
    fn default() -> Self {
        Self {
            runtime: RuntimeConfig::default(),
            lease_ttl: Duration::from_secs(30),
            claim_batch: 100,
            bridge_batch: 100,
            dedupe_window_secs: 60,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ClaimedDirtyUser {
    pub task: ClaimedTask,
    pub user_id: String,
    pub segment_ids: Vec<Uuid>,
    pub reason: String,
    /// Input epoch captured with the claim; apply rejects drift and replays.
    pub epoch: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DirtyTaskOutcome {
    Completed { added: i32, removed: i32 },
    Failed(FailOutcome),
    /// New input arrived after the claim; the task is re-armed with no writes.
    Replayed,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DirtyBridgeOutcome {
    pub rows_bridged: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DirtyDrainOutcome {
    pub tasks_deleted: u64,
    pub legacy_restored: u64,
}

#[derive(Debug, Clone)]
pub struct DirtyUsers {
    queue: TaskQueue,
    config: DirtyUsersConfig,
}

impl DirtyUsers {
    pub fn new(config: DirtyUsersConfig) -> Result<Self> {
        let queue = TaskQueue::new(config.runtime)?;
        if config.lease_ttl.is_zero() || config.lease_ttl > config.runtime.max_lease_ttl {
            return Err(RuntimeError::invalid(
                "lease_ttl",
                "runtime.invalid_lease_ttl",
                "must be greater than zero and at most max_lease_ttl",
            )
            .into());
        }
        if config.claim_batch == 0 || config.claim_batch > config.runtime.max_batch {
            return Err(RuntimeError::invalid(
                "claim_batch",
                "runtime.invalid_batch_size",
                format!("must be between 1 and {}", config.runtime.max_batch),
            )
            .into());
        }
        if config.bridge_batch == 0 || config.bridge_batch > MAX_BATCH_SIZE {
            return Err(RuntimeError::invalid(
                "bridge_batch",
                "runtime.invalid_batch_size",
                format!("must be between 1 and {MAX_BATCH_SIZE}"),
            )
            .into());
        }
        if config.dedupe_window_secs <= 0 {
            return Err(RuntimeError::invalid(
                "dedupe_window_secs",
                "runtime.invalid_config",
                "must be greater than zero",
            )
            .into());
        }
        Ok(Self { queue, config })
    }

    /// Required adapter interface: mark one customer dirty for the given
    /// segment scope with the default `event` reason.
    pub async fn enqueue(
        &self,
        conn: &mut PgConnection,
        user_id: CustomerId,
        segment_ids: SegmentIds,
    ) -> Result<()> {
        self.enqueue_with_reason(conn, user_id, segment_ids, "event")
            .await
    }

    pub async fn enqueue_with_reason(
        &self,
        conn: &mut PgConnection,
        user_id: CustomerId,
        segment_ids: SegmentIds,
        reason: &str,
    ) -> Result<()> {
        self.enqueue_users(conn, &[user_id.as_str()], &segment_ids.0, reason)
            .await
    }

    /// Bump input epochs once and enqueue one task per user and segment scope
    /// (or one `all` task for an empty scope), deduped by window.
    pub async fn enqueue_users(
        &self,
        conn: &mut PgConnection,
        users: &[&str],
        segment_ids: &[Uuid],
        reason: &str,
    ) -> Result<()> {
        validate_reason(reason)?;
        if users.is_empty() {
            return Ok(());
        }
        let mut users = users
            .iter()
            .map(|user| {
                CustomerId::try_new(*user)
                    .map(CustomerId::into_string)
                    .map_err(|_| invalid_user_id())
            })
            .collect::<Result<Vec<_>>>()?;
        users.sort();
        users.dedup();
        let mut segment_ids = segment_ids.to_vec();
        segment_ids.sort();
        segment_ids.dedup();

        // Bump all input epochs once per batch in the same transaction.
        sqlx::query(
            "INSERT INTO segments.segment_user_epochs (user_key, generation) \
             SELECT sha256(convert_to(u, 'UTF8')), 1 \
             FROM unnest($1::text[]) AS u \
             ON CONFLICT (user_key) DO UPDATE \
               SET generation = segments.segment_user_epochs.generation + 1",
        )
        .bind(&users)
        .execute(&mut *conn)
        .await?;
        let window = self.window_bucket(conn).await?;
        let scopes = scopes_for(&segment_ids);
        for user in &users {
            for (scope, scoped_ids) in &scopes {
                let key = format!("{DEDUPE_PREFIX}{scope}:{user}:{window}");
                let payload = json!({
                    "user_id": user,
                    "segment_ids": scoped_ids,
                    "reason": reason,
                });
                self.arm_task(conn, &key, payload, None, false).await?;
            }
        }
        Ok(())
    }

    /// Claim due dirty-user tasks, capturing each user's current input epoch.
    pub async fn claim_due(&self, pool: &PgPool) -> Result<Vec<ClaimedDirtyUser>> {
        let mut tx = pool.begin().await?;
        let tasks = self
            .queue
            .claim(
                &mut *tx,
                KIND_DIRTY_USER,
                self.config.lease_ttl,
                self.config.claim_batch,
            )
            .await?;
        let mut claimed = Vec::with_capacity(tasks.len());
        for task in tasks {
            let Some((user_id, segment_ids, reason)) = parse_payload(&task.payload) else {
                self.queue
                    .fail(
                        &mut *tx,
                        &task.lease,
                        Failure::permanent("segment.invalid_payload"),
                    )
                    .await?;
                continue;
            };
            let epoch = current_user_epoch_conn(&mut *tx, &user_id).await?;
            claimed.push(ClaimedDirtyUser {
                task,
                user_id,
                segment_ids,
                reason,
                epoch,
            });
        }
        tx.commit().await?;
        Ok(claimed)
    }

    pub async fn reclaim_expired(&self, pool: &PgPool) -> Result<ReclaimOutcome> {
        let mut tx = pool.begin().await?;
        let outcome = self
            .queue
            .reclaim_expired(&mut *tx, KIND_DIRTY_USER, self.config.claim_batch)
            .await?;
        tx.commit().await?;
        Ok(outcome)
    }

    /// Apply membership changes and complete the task atomically. Rejects
    /// stale/expired leases; epoch drift re-arms the task with no writes.
    pub async fn apply_claimed(
        &self,
        pool: &PgPool,
        claim: &ClaimedDirtyUser,
        evaluations: &[Evaluation<'_>],
    ) -> Result<DirtyTaskOutcome> {
        let mut tx = pool.begin().await?;
        let mut users: Vec<String> = evaluations
            .iter()
            .map(|row| row.user_id.to_string())
            .collect();
        users.push(claim.user_id.clone());
        users.sort();
        users.dedup();
        lock_user_epochs(&mut *tx, &users).await?;
        if !lock_owned_task(&mut *tx, &claim.task.lease).await? {
            tx.rollback().await?;
            return Err(stale(claim.task.lease.task_id));
        }
        if self.drifted(&mut *tx, claim, evaluations).await? {
            self.rearm_replay(&mut *tx, &claim.task.lease).await?;
            tx.commit().await?;
            return Ok(DirtyTaskOutcome::Replayed);
        }
        let (added, removed) = apply_evaluation_rows(&mut *tx, evaluations).await?;
        if claim.reason == "absence_sweep" {
            advance_user_epoch(&mut *tx, &claim.user_id).await?;
        }
        self.queue
            .complete(&mut *tx, &claim.task.lease, Completion::done())
            .await?;
        tx.commit().await?;
        Ok(DirtyTaskOutcome::Completed { added, removed })
    }

    /// Apply valid rows for a live claim and schedule a transient retry with
    /// the compile error. Stale leases roll back and return `None`.
    pub async fn apply_claimed_and_fail(
        &self,
        pool: &PgPool,
        claim: &ClaimedDirtyUser,
        evaluations: &[Evaluation<'_>],
        error: &str,
    ) -> Result<Option<DirtyTaskOutcome>> {
        let mut tx = pool.begin().await?;
        let mut users: Vec<String> = evaluations
            .iter()
            .map(|row| row.user_id.to_string())
            .collect();
        users.push(claim.user_id.clone());
        users.sort();
        users.dedup();
        lock_user_epochs(&mut *tx, &users).await?;
        if !lock_owned_task(&mut *tx, &claim.task.lease).await? {
            tx.rollback().await?;
            tracing::warn!(
                task_id = claim.task.lease.task_id,
                "dirty task lease lost before partial compile-error apply"
            );
            return Ok(None);
        }
        if self.drifted(&mut *tx, claim, evaluations).await? {
            self.rearm_replay(&mut *tx, &claim.task.lease).await?;
            tx.commit().await?;
            return Ok(Some(DirtyTaskOutcome::Replayed));
        }
        apply_evaluation_rows(&mut *tx, evaluations).await?;
        if claim.reason == "absence_sweep" {
            advance_user_epoch(&mut *tx, &claim.user_id).await?;
        }
        match self
            .queue
            .fail(&mut *tx, &claim.task.lease, Failure::transient(error))
            .await
        {
            Ok(outcome) => {
                tx.commit().await?;
                Ok(Some(DirtyTaskOutcome::Failed(outcome)))
            }
            Err(RuntimeError::StaleLease { task_id }) => {
                tx.rollback().await?;
                tracing::warn!(
                    task_id,
                    "dirty task lease lost before failure settlement"
                );
                Ok(None)
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Fenced transient failure without membership writes.
    pub async fn fail_claimed(
        &self,
        pool: &PgPool,
        claim: &ClaimedDirtyUser,
        failure: Failure,
    ) -> Result<FailOutcome> {
        let mut tx = pool.begin().await?;
        if !lock_owned_task(&mut *tx, &claim.task.lease).await? {
            tx.rollback().await?;
            return Err(stale(claim.task.lease.task_id));
        }
        let outcome = self
            .queue
            .fail(&mut *tx, &claim.task.lease, failure)
            .await?;
        tx.commit().await?;
        Ok(outcome)
    }

    /// Map claimable legacy dirty rows to durable tasks in bounded batches.
    /// Does not bump epochs; active unexpired legacy claims are left alone.
    pub async fn bridge_legacy_rows(&self, pool: &PgPool) -> Result<DirtyBridgeOutcome> {
        let limit = i64::try_from(self.config.bridge_batch).map_err(|_| {
            RuntimeError::invalid("bridge_batch", "runtime.invalid_batch_size", "overflow")
        })?;
        let mut tx = pool.begin().await?;
        let window = self.window_bucket(&mut *tx).await?;
        let rows = sqlx::query(
            "WITH candidates AS ( \
               SELECT user_id FROM segments.segment_dirty_users \
               WHERE lease_id IS NULL OR lease_until < clock_timestamp() \
               ORDER BY due_at, user_id LIMIT $1 FOR UPDATE SKIP LOCKED \
             ) \
             DELETE FROM segments.segment_dirty_users d USING candidates c \
             WHERE d.user_id = c.user_id \
             RETURNING d.user_id, d.segment_ids, d.reason, d.due_at",
        )
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;
        let mut outcome = DirtyBridgeOutcome::default();
        for row in &rows {
            let user_id: String = row.try_get("user_id")?;
            let mut segment_ids: Vec<Uuid> = row.try_get("segment_ids")?;
            let reason: String = row.try_get("reason")?;
            let due_at: DateTime<Utc> = row.try_get("due_at")?;
            let user = CustomerId::try_new(user_id).map_err(|_| invalid_user_id())?;
            validate_reason(&reason)?;
            segment_ids.sort();
            segment_ids.dedup();
            for (scope, scoped_ids) in scopes_for(&segment_ids) {
                let key = format!("{DEDUPE_PREFIX}{scope}:{}:{window}", user.as_str());
                let payload = json!({
                    "user_id": user.as_str(),
                    "segment_ids": scoped_ids,
                    "reason": reason,
                });
                self.arm_task(&mut *tx, &key, payload, Some(due_at), true)
                    .await?;
            }
            outcome.rows_bridged += 1;
        }
        tx.commit().await?;
        Ok(outcome)
    }

    /// Durable absence sweep: no epoch bump on enqueue; active/dead sweep
    /// tasks are skipped, terminal tasks are re-armed, otherwise insert.
    pub async fn enqueue_absence_sweep(&self, pool: &PgPool, limit: i64) -> Result<u64> {
        if limit <= 0 {
            return Err(RuntimeError::invalid(
                "limit",
                "runtime.invalid_batch_size",
                "must be greater than zero",
            )
            .into());
        }
        let mut tx = pool.begin().await?;
        let candidates = super::dirty::absence_sweep_page(&mut *tx, limit).await?;
        let mut changed = 0_u64;
        for user_id in &candidates {
            let user = CustomerId::try_new(user_id.as_str()).map_err(|_| invalid_user_id())?;
            let key = format!("{DEDUPE_PREFIX}{ABSENCE_SWEEP_SCOPE}:{}", user.as_str());
            let existing: Option<(i64, String)> = sqlx::query_as(
                "SELECT id, status FROM ops.tasks WHERE kind = $1 AND dedupe_key = $2",
            )
            .bind(KIND_DIRTY_USER)
            .bind(&key)
            .fetch_optional(&mut *tx)
            .await?;
            let payload = json!({
                "user_id": user.as_str(),
                "segment_ids": [],
                "reason": "absence_sweep",
            });
            match existing {
                Some((_, status))
                    if matches!(status.as_str(), "pending" | "claimed" | "dead") => {}
                Some((id, _)) => {
                    let res = sqlx::query(
                        "UPDATE ops.tasks \
                         SET status = 'pending', payload = $2, due_at = now(), attempts = 0, \
                             lease_id = NULL, lease_until = NULL, last_error = NULL, \
                             updated_at = now() \
                         WHERE id = $1 AND status IN ('done', 'cancelled')",
                    )
                    .bind(id)
                    .bind(&payload)
                    .execute(&mut *tx)
                    .await?;
                    if res.rows_affected() == 1 {
                        changed += 1;
                    }
                }
                None => {
                    let task = NewTask::new(KIND_DIRTY_USER, payload).dedupe_key(&key);
                    self.queue.enqueue(&mut *tx, task).await?;
                    changed += 1;
                }
            }
        }
        super::dirty::advance_absence_sweep_cursor(&mut *tx, &candidates, limit).await?;
        tx.commit().await?;
        Ok(changed)
    }

    /// Enqueue targeted dirty work without bumping input epochs, used by the
    /// due-time expiry scheduler (time-only observation, like absence sweep).
    pub(crate) async fn enqueue_without_epoch(
        &self,
        conn: &mut PgConnection,
        users: &[String],
        segment_ids: &[Uuid],
        reason: &str,
    ) -> Result<u64> {
        validate_reason(reason)?;
        if users.is_empty() {
            return Ok(0);
        }
        let mut users = users
            .iter()
            .map(|user| {
                CustomerId::try_new(user.as_str())
                    .map(CustomerId::into_string)
                    .map_err(|_| invalid_user_id())
            })
            .collect::<Result<Vec<_>>>()?;
        users.sort();
        users.dedup();
        let mut segment_ids = segment_ids.to_vec();
        segment_ids.sort();
        segment_ids.dedup();
        let window = self.window_bucket(&mut *conn).await?;
        let scopes = scopes_for(&segment_ids);
        let mut enqueued = 0_u64;
        for user in &users {
            for (scope, scoped_ids) in &scopes {
                let key = format!("{DEDUPE_PREFIX}{scope}:{user}:{window}");
                let payload = json!({
                    "user_id": user,
                    "segment_ids": scoped_ids,
                    "reason": reason,
                });
                self.arm_task(&mut *conn, &key, payload, None, false).await?;
                enqueued += 1;
            }
        }
        Ok(enqueued)
    }

    async fn window_bucket(&self, conn: &mut PgConnection) -> Result<i64> {
        Ok(sqlx::query_scalar("SELECT floor(extract(epoch FROM now()) / $1)::bigint")
            .bind(self.config.dedupe_window_secs)
            .fetch_one(&mut *conn)
            .await?)
    }

    async fn drifted(
        &self,
        conn: &mut PgConnection,
        claim: &ClaimedDirtyUser,
        evaluations: &[Evaluation<'_>],
    ) -> Result<bool> {
        let current_epoch = current_user_epoch_conn(&mut *conn, &claim.user_id).await?;
        Ok(current_epoch != claim.epoch
            || evaluations
                .iter()
                .any(|row| row.expected_epoch != Some(claim.epoch)))
    }

    async fn rearm_replay(&self, conn: &mut PgConnection, lease: &Lease) -> Result<()> {
        let res = sqlx::query(
            "UPDATE ops.tasks \
             SET status = 'pending', lease_id = NULL, lease_until = NULL, \
                 attempts = GREATEST(attempts - 1, 0), due_at = now(), \
                 last_error = NULL, updated_at = now() \
             WHERE id = $1 AND lease_id = $2 AND fencing_token = $3 \
               AND status = 'claimed'",
        )
        .bind(lease.task_id)
        .bind(lease.lease_id)
        .bind(lease.fencing_token)
        .execute(&mut *conn)
        .await?;
        if res.rows_affected() != 1 {
            return Err(stale(lease.task_id));
        }
        Ok(())
    }

    async fn arm_task(
        &self,
        conn: &mut PgConnection,
        dedupe_key: &str,
        payload: Value,
        due_at: Option<DateTime<Utc>>,
        replay_claimed: bool,
    ) -> Result<()> {
        let mut task = NewTask::new(KIND_DIRTY_USER, payload.clone()).dedupe_key(dedupe_key);
        if let Some(due) = due_at {
            task = task.due_at(due);
        }
        match self.queue.enqueue(&mut *conn, task).await? {
            EnqueueOutcome::Enqueued(_) => Ok(()),
            EnqueueOutcome::Deduplicated(id) => {
                // Enqueue bumps epochs so a claimed task replays through epoch
                // drift. The legacy bridge does not bump epochs, so it must
                // release a claimed task to prevent lost work from the changed
                // payload.
                let updated = sqlx::query(
                    "UPDATE ops.tasks \
                     SET payload = $2, \
                         attempts = CASE WHEN status IN ('done','cancelled','dead') \
                                         THEN 0 \
                                        WHEN status = 'claimed' AND $4 \
                                         THEN GREATEST(attempts - 1, 0) \
                                        ELSE attempts END, \
                         lease_id = CASE WHEN status IN ('done','cancelled','dead') \
                                           OR (status = 'claimed' AND $4) \
                                         THEN NULL ELSE lease_id END, \
                         lease_until = CASE WHEN status IN ('done','cancelled','dead') \
                                              OR (status = 'claimed' AND $4) \
                                            THEN NULL ELSE lease_until END, \
                         last_error = CASE WHEN status IN ('done','cancelled','dead') \
                                             OR (status = 'claimed' AND $4) \
                                           THEN NULL ELSE last_error END, \
                         due_at = CASE \
                             WHEN status IN ('done','cancelled','dead') \
                               THEN COALESCE($3, now()) \
                             WHEN (status = 'pending' OR (status = 'claimed' AND $4)) \
                               THEN LEAST(due_at, COALESCE($3, now())) \
                             ELSE due_at END, \
                         status = CASE WHEN status IN ('done','cancelled','dead') \
                                         OR (status = 'claimed' AND $4) \
                                       THEN 'pending' ELSE status END, \
                         updated_at = now() \
                     WHERE id = $1",
                )
                .bind(id)
                .bind(&payload)
                .bind(due_at)
                .bind(replay_claimed)
                .execute(&mut *conn)
                .await?;
                if updated.rows_affected() != 1 {
                    return Err(RuntimeError::Conflict { field: "task" }.into());
                }
                Ok(())
            }
        }
    }
}

/// Rollback bridge: delete nonterminal dirty-user tasks and merge their work
/// back into the legacy queue without bumping epochs. Run after stopping
/// durable segment workers; repeat until `tasks_deleted` is zero.
pub async fn drain_dirty_bridge(pool: &PgPool, limit: usize) -> Result<DirtyDrainOutcome> {
    if limit == 0 || limit > MAX_BATCH_SIZE {
        return Err(RuntimeError::invalid(
            "limit",
            "runtime.invalid_batch_size",
            format!("must be between 1 and {MAX_BATCH_SIZE}"),
        )
        .into());
    }
    let limit = i64::try_from(limit).map_err(|_| {
        RuntimeError::invalid("limit", "runtime.invalid_batch_size", "overflow")
    })?;
    let mut tx = pool.begin().await?;
    let deleted = sqlx::query(
        "WITH doomed AS ( \
           SELECT id FROM ops.tasks \
           WHERE kind = $2 AND status IN ('pending', 'claimed', 'dead') \
           ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED \
         ) \
         DELETE FROM ops.tasks t USING doomed d WHERE t.id = d.id \
         RETURNING t.payload",
    )
    .bind(limit)
    .bind(KIND_DIRTY_USER)
    .fetch_all(&mut *tx)
    .await?;
    let mut outcome = DirtyDrainOutcome {
        tasks_deleted: u64::try_from(deleted.len()).unwrap_or(u64::MAX),
        ..DirtyDrainOutcome::default()
    };
    for row in &deleted {
        let payload: Value = row.try_get("payload")?;
        let Some((user_id, segment_ids, reason)) = parse_payload(&payload) else {
            continue;
        };
        let res = sqlx::query(
            "INSERT INTO segments.segment_dirty_users (user_id, segment_ids, reason, due_at) \
             VALUES ($1, $2, $3, clock_timestamp()) \
             ON CONFLICT (user_id) DO UPDATE SET \
               lease_id = NULL, lease_until = NULL, reason = EXCLUDED.reason, \
               segment_ids = CASE \
                 WHEN cardinality(EXCLUDED.segment_ids) = 0 \
                   OR cardinality(segments.segment_dirty_users.segment_ids) = 0 THEN '{}'::uuid[] \
                 ELSE ARRAY(SELECT DISTINCT v FROM unnest( \
                   segments.segment_dirty_users.segment_ids || EXCLUDED.segment_ids) AS t(v) ORDER BY v) \
               END, \
               due_at = clock_timestamp()",
        )
        .bind(&user_id)
        .bind(&segment_ids)
        .bind(&reason)
        .execute(&mut *tx)
        .await?;
        if res.rows_affected() == 1 {
            outcome.legacy_restored += 1;
        }
    }
    tx.commit().await?;
    Ok(outcome)
}

fn scopes_for(segment_ids: &[Uuid]) -> Vec<(String, Vec<Uuid>)> {
    if segment_ids.is_empty() {
        vec![(ALL_SCOPE.to_string(), Vec::new())]
    } else {
        segment_ids
            .iter()
            .map(|segment_id| (segment_id.to_string(), vec![*segment_id]))
            .collect()
    }
}

fn validate_reason(reason: &str) -> Result<()> {
    if ALLOWED_REASONS.contains(&reason) {
        Ok(())
    } else {
        Err(RuntimeError::invalid(
            "reason",
            "runtime.invalid_reason",
            "unsupported dirty-user reason",
        )
        .into())
    }
}

fn invalid_user_id() -> StorageError {
    RuntimeError::invalid(
        "user_id",
        "runtime.invalid_user_id",
        "invalid customer id",
    )
    .into()
}

fn stale(task_id: i64) -> StorageError {
    RuntimeError::StaleLease { task_id }.into()
}

fn parse_payload(payload: &Value) -> Option<(String, Vec<Uuid>, String)> {
    let user_id = payload.get("user_id")?.as_str()?;
    CustomerId::try_new(user_id).ok()?;
    let segment_ids = payload
        .get("segment_ids")?
        .as_array()?
        .iter()
        .map(|value| value.as_str()?.parse::<Uuid>().ok())
        .collect::<Option<Vec<_>>>()?;
    let reason = payload.get("reason")?.as_str()?;
    if !ALLOWED_REASONS.contains(&reason) {
        return None;
    }
    Some((user_id.to_string(), segment_ids, reason.to_string()))
}

async fn lock_owned_task(conn: &mut PgConnection, lease: &Lease) -> Result<bool> {
    let owned: Option<i32> = sqlx::query_scalar(
        "SELECT 1 FROM ops.tasks \
         WHERE id = $1 AND lease_id = $2 AND fencing_token = $3 \
           AND status = 'claimed' AND lease_until > now() FOR UPDATE",
    )
    .bind(lease.task_id)
    .bind(lease.lease_id)
    .bind(lease.fencing_token)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(owned.is_some())
}
