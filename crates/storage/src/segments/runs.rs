use sqlx::PgPool;
use uuid::Uuid;

use crate::Result;

use super::jobs::JobClaim;

pub async fn create_run(
    pool: &PgPool,
    segment_id: Uuid,
    run_type: &str,
    rule_version: i32,
) -> Result<Uuid> {
    let id: Uuid = sqlx::query_scalar(
        "INSERT INTO segments.segment_runs (segment_id, run_type, rule_version) \
         VALUES ($1, $2, $3) RETURNING run_id",
    )
    .bind(segment_id)
    .bind(run_type)
    .bind(rule_version)
    .fetch_one(pool)
    .await?;
    Ok(id)
}

pub async fn complete_run(
    pool: &PgPool,
    run_id: Uuid,
    users_evaluated: i32,
    added: i32,
    removed: i32,
    member_count: i64,
) -> Result<()> {
    sqlx::query(
        "UPDATE segments.segment_runs SET status = 'completed', users_evaluated = $2, \
         members_added = $3, members_removed = $4, member_count = $5, \
         completed_at = clock_timestamp() WHERE run_id = $1",
    )
    .bind(run_id)
    .bind(users_evaluated)
    .bind(added)
    .bind(removed)
    .bind(member_count)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn fail_run(pool: &PgPool, run_id: Uuid, error: &str) -> Result<()> {
    sqlx::query(
        "UPDATE segments.segment_runs SET status = 'failed', error = $2, \
         completed_at = clock_timestamp() WHERE run_id = $1",
    )
    .bind(run_id)
    .bind(error)
    .execute(pool)
    .await?;
    Ok(())
}

/// Mark a dynamic segment's current rule version ready and recount membership.
/// The definition row is locked in its own statement first so the following
/// count statement uses a fresh snapshot that includes writers that committed
/// while this transaction waited for the lock.
pub async fn mark_reconciled(pool: &PgPool, segment_id: Uuid, rule_version: i32) -> Result<bool> {
    let mut tx = pool.begin().await?;
    let current: Option<(i32, String, String)> = sqlx::query_as(
        "SELECT rule_version, kind, membership_origin FROM segments.segment_defs \
         WHERE segment_id = $1 AND status = 'active' FOR UPDATE",
    )
    .bind(segment_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((version, kind, origin)) = current else {
        tx.rollback().await?;
        return Ok(false);
    };
    if version != rule_version || kind != "dynamic" || origin != "dynamic" {
        tx.rollback().await?;
        return Ok(false);
    }
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM segments.segment_membership WHERE segment_id = $1",
    )
    .bind(segment_id)
    .fetch_one(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE segments.segment_defs SET member_count = $2, \
           reconciled_at = clock_timestamp(), evaluated_at = clock_timestamp(), \
           membership_status = 'ready', capture_error = NULL, updated_at = clock_timestamp() \
         WHERE segment_id = $1 AND rule_version = $3",
    )
    .bind(segment_id)
    .bind(count)
    .bind(rule_version)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(true)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReconcileFinish {
    Completed { member_count: i64 },
    Superseded,
    ClaimLost,
}

/// Finalize a reconcile attempt in one owner transaction: lock and validate
/// the job claim, lock the definition, recount with a fresh statement view,
/// then write definition, run and job status/count together.
#[allow(clippy::too_many_arguments)]
pub async fn finalize_reconcile_success(
    pool: &PgPool,
    segment_id: Uuid,
    rule_version: i32,
    run_id: Uuid,
    evaluated: i32,
    added: i32,
    removed: i32,
    claim: Option<JobClaim>,
) -> Result<ReconcileFinish> {
    let mut tx = pool.begin().await?;
    if let Some(claim) = claim {
        let owned: Option<(bool,)> = sqlx::query_as(
            "SELECT lease_until > clock_timestamp() FROM delivery.jobs \
             WHERE job_id=$1 AND lease_id=$2 AND status='processing' FOR UPDATE",
        )
        .bind(claim.job_id)
        .bind(claim.lease_id)
        .fetch_optional(&mut *tx)
        .await?;
        if !owned.is_some_and(|(valid,)| valid) {
            tx.rollback().await?;
            return Ok(ReconcileFinish::ClaimLost);
        }
    }
    let current: Option<(i32, String, String)> = sqlx::query_as(
        "SELECT rule_version, kind, membership_origin FROM segments.segment_defs \
         WHERE segment_id = $1 AND status = 'active' FOR UPDATE",
    )
    .bind(segment_id)
    .fetch_optional(&mut *tx)
    .await?;
    let current_matches = current.is_some_and(|(version, kind, origin)| {
        version == rule_version && kind == "dynamic" && origin == "dynamic"
    });
    if !current_matches {
        sqlx::query(
            "UPDATE segments.segment_runs SET status='failed', \
               error='superseded_by_newer_rule_version', completed_at=clock_timestamp() \
             WHERE run_id=$1 AND status <> 'completed'",
        )
        .bind(run_id)
        .execute(&mut *tx)
        .await?;
        if let Some(claim) = claim {
            let res = sqlx::query(
                "UPDATE delivery.jobs SET status='completed', completed_at=clock_timestamp(), \
                   lease_id=NULL, lease_until=NULL, updated_at=clock_timestamp(), \
                   result=$3 \
                 WHERE job_id=$1 AND lease_id=$2 AND status='processing'",
            )
            .bind(claim.job_id)
            .bind(claim.lease_id)
            .bind(serde_json::json!({"skipped":"superseded"}))
            .execute(&mut *tx)
            .await?;
            if res.rows_affected() != 1 {
                tx.rollback().await?;
                return Ok(ReconcileFinish::ClaimLost);
            }
        }
        tx.commit().await?;
        return Ok(ReconcileFinish::Superseded);
    }
    // Fresh statement after acquiring the definition lock.
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM segments.segment_membership WHERE segment_id = $1",
    )
    .bind(segment_id)
    .fetch_one(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE segments.segment_defs SET member_count=$2, \
           reconciled_at=clock_timestamp(), evaluated_at=clock_timestamp(), \
           membership_status='ready', capture_error=NULL, updated_at=clock_timestamp() \
         WHERE segment_id=$1 AND rule_version=$3",
    )
    .bind(segment_id)
    .bind(count)
    .bind(rule_version)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE segments.segment_runs SET status='completed', users_evaluated=$2, \
           members_added=$3, members_removed=$4, member_count=$5, \
           completed_at=clock_timestamp(), error=NULL \
         WHERE run_id=$1",
    )
    .bind(run_id)
    .bind(evaluated)
    .bind(added)
    .bind(removed)
    .bind(count)
    .execute(&mut *tx)
    .await?;
    if let Some(claim) = claim {
        let res = sqlx::query(
            "UPDATE delivery.jobs SET status='completed', completed_at=clock_timestamp(), \
               lease_id=NULL, lease_until=NULL, updated_at=clock_timestamp(), \
               result=$3 \
             WHERE job_id=$1 AND lease_id=$2 AND status='processing'",
        )
        .bind(claim.job_id)
        .bind(claim.lease_id)
        .bind(serde_json::json!({"member_count":count}))
        .execute(&mut *tx)
        .await?;
        if res.rows_affected() != 1 {
            tx.rollback().await?;
            return Ok(ReconcileFinish::ClaimLost);
        }
    }
    tx.commit().await?;
    Ok(ReconcileFinish::Completed {
        member_count: count,
    })
}

/// Fail a reconcile attempt only while still holding an unexpired claim, and
/// settle the run (and terminal definition failure) in the same transaction.
/// Returns false when ownership was lost and nothing was written.
#[allow(clippy::too_many_arguments)]
pub async fn fail_reconcile_attempt(
    pool: &PgPool,
    claim: JobClaim,
    segment_id: Uuid,
    rule_version: i32,
    run_id: Option<Uuid>,
    error: &str,
) -> Result<bool> {
    let mut tx = pool.begin().await?;
    let row: Option<(i32, i32, bool)> = sqlx::query_as(
        "SELECT attempt, max_attempts, lease_until > clock_timestamp() \
         FROM delivery.jobs \
         WHERE job_id=$1 AND lease_id=$2 AND status='processing' FOR UPDATE",
    )
    .bind(claim.job_id)
    .bind(claim.lease_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((attempt, max_attempts, unexpired)) = row else {
        tx.rollback().await?;
        return Ok(false);
    };
    if !unexpired {
        tx.rollback().await?;
        return Ok(false);
    }
    let terminal = attempt >= max_attempts;
    if let Some(run_id) = run_id {
        sqlx::query(
            "UPDATE segments.segment_runs SET status='failed', error=$2, \
               completed_at=clock_timestamp() \
             WHERE run_id=$1 AND status <> 'completed'",
        )
        .bind(run_id)
        .bind(error)
        .execute(&mut *tx)
        .await?;
    }
    sqlx::query(
        "UPDATE delivery.jobs SET \
           status = CASE WHEN $3 THEN 'dead' ELSE 'failed' END, \
           due_at = CASE WHEN $3 THEN due_at ELSE clock_timestamp() + interval '5 seconds' END, \
           dead_lettered_at = CASE WHEN $3 THEN clock_timestamp() ELSE NULL END, \
           last_error = $4, lease_id = NULL, lease_until = NULL, updated_at = clock_timestamp() \
         WHERE job_id=$1 AND lease_id=$2 AND status='processing'",
    )
    .bind(claim.job_id)
    .bind(claim.lease_id)
    .bind(terminal)
    .bind(error)
    .execute(&mut *tx)
    .await?;
    if terminal {
        sqlx::query(
            "UPDATE segments.segment_defs SET membership_status='failed', \
               capture_error=$3, updated_at=clock_timestamp() \
             WHERE segment_id=$1 AND kind='dynamic' AND rule_version=$2 \
               AND status='active' AND membership_origin='dynamic'",
        )
        .bind(segment_id)
        .bind(rule_version)
        .bind(error)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(true)
}

/// Mark orphan running reconcile rows abandoned when a new attempt owns the
/// segment/version and no live job references them.
pub async fn settle_orphan_reconcile_runs(
    pool: &PgPool,
    segment_id: Uuid,
    rule_version: i32,
    keep_run_id: Option<Uuid>,
) -> Result<u64> {
    let res = sqlx::query(
        "UPDATE segments.segment_runs r SET status='failed', \
           error='abandoned_retry', completed_at=clock_timestamp() \
         WHERE r.segment_id=$1 AND r.run_type='reconcile' AND r.status='running' \
           AND r.rule_version=$2 \
           AND ($3::uuid IS NULL OR r.run_id <> $3) \
           AND NOT EXISTS ( \
             SELECT 1 FROM delivery.jobs j \
             WHERE j.kind='segment.reconcile' AND j.status IN ('pending','processing','failed') \
               AND j.payload->>'run_id'=r.run_id::text)",
    )
    .bind(segment_id)
    .bind(rule_version)
    .bind(keep_run_id)
    .execute(pool)
    .await?;
    Ok(res.rows_affected())
}

/// Terminal reconcile failure for one rule version. A later completed run or
/// newer version is never downgraded.
pub async fn mark_dynamic_failed(
    pool: &PgPool,
    segment_id: Uuid,
    rule_version: i32,
    error: &str,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE segments.segment_defs SET membership_status = 'failed', \
           capture_error = $3, updated_at = clock_timestamp() \
         WHERE segment_id = $1 AND kind = 'dynamic' AND rule_version = $2 \
           AND membership_status = 'pending'",
    )
    .bind(segment_id)
    .bind(rule_version)
    .bind(error)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

/// Fail a claimed snapshot job only while ownership is unexpired, settling
/// job, target definition and provenance row in one transaction.
pub async fn fail_snapshot_job(
    pool: &PgPool,
    claim: JobClaim,
    target_id: Uuid,
    error: &str,
) -> Result<bool> {
    let mut tx = pool.begin().await?;
    let row: Option<(i32, i32, bool)> = sqlx::query_as(
        "SELECT attempt, max_attempts, lease_until > clock_timestamp() \
         FROM delivery.jobs \
         WHERE job_id=$1 AND lease_id=$2 AND status='processing' FOR UPDATE",
    )
    .bind(claim.job_id)
    .bind(claim.lease_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((attempt, max_attempts, unexpired)) = row else {
        tx.rollback().await?;
        return Ok(false);
    };
    if !unexpired {
        tx.rollback().await?;
        return Ok(false);
    }
    let terminal = attempt >= max_attempts;
    sqlx::query(
        "UPDATE delivery.jobs SET \
           status = CASE WHEN $3 THEN 'dead' ELSE 'failed' END, \
           due_at = CASE WHEN $3 THEN due_at ELSE clock_timestamp() + interval '5 seconds' END, \
           dead_lettered_at = CASE WHEN $3 THEN clock_timestamp() ELSE NULL END, \
           last_error = $4, lease_id = NULL, lease_until = NULL, updated_at = clock_timestamp() \
         WHERE job_id=$1 AND lease_id=$2 AND status='processing'",
    )
    .bind(claim.job_id)
    .bind(claim.lease_id)
    .bind(terminal)
    .bind(error)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE segments.segment_defs SET membership_status = 'failed', \
           capture_error = $2, updated_at = clock_timestamp() \
         WHERE segment_id = $1 AND membership_origin = 'snapshot' \
           AND membership_status <> 'ready'",
    )
    .bind(target_id)
    .bind(error)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE segments.segment_snapshots SET status = 'failed', error = $2 \
         WHERE target_segment_id = $1 AND status IN ('pending', 'running')",
    )
    .bind(target_id)
    .bind(error)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(true)
}

/// Mark a snapshot capture failed without touching an already-published
/// snapshot or a newer capture for the same target.
pub async fn mark_snapshot_failed(pool: &PgPool, target_id: Uuid, error: &str) -> Result<()> {
    let mut tx = pool.begin().await?;
    sqlx::query(
        "UPDATE segments.segment_defs SET membership_status = 'failed', \
           capture_error = $2, updated_at = clock_timestamp() \
         WHERE segment_id = $1 AND membership_origin = 'snapshot' \
           AND membership_status <> 'ready'",
    )
    .bind(target_id)
    .bind(error)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE segments.segment_snapshots SET status = 'failed', error = $2 \
         WHERE target_segment_id = $1 AND status IN ('pending', 'running')",
    )
    .bind(target_id)
    .bind(error)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}
