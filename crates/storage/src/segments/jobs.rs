use serde_json::Value;
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::Result;

use super::*;

// ---- generic delivery.jobs helpers ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JobClaim {
    pub job_id: Uuid,
    pub lease_id: Uuid,
}

/// Extend an still-owned, unexpired lease. An expired/reclaimed job cannot
/// be renewed by its stale worker and must abandon its write path.
pub async fn renew_job_lease(pool: &PgPool, claim: JobClaim) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE delivery.jobs SET lease_until = clock_timestamp() + interval '60 seconds', \
         updated_at = clock_timestamp() \
         WHERE job_id = $1 AND lease_id = $2 AND status = 'processing' \
           AND lease_until > clock_timestamp()",
    )
    .bind(claim.job_id)
    .bind(claim.lease_id)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

/// Persist a run id into a legacy automatic reconcile job payload if absent.
/// Returns None when the current worker no longer owns an unexpired claim.
pub async fn bind_job_run(
    pool: &PgPool,
    claim: JobClaim,
    segment_id: Uuid,
    rule_version: i32,
) -> Result<Option<Uuid>> {
    let mut tx = pool.begin().await?;
    let row: Option<(serde_json::Value,)> = sqlx::query_as(
        "SELECT payload FROM delivery.jobs \
         WHERE job_id=$1 AND lease_id=$2 AND status='processing' \
           AND lease_until > clock_timestamp() FOR UPDATE",
    )
    .bind(claim.job_id)
    .bind(claim.lease_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((payload,)) = row else {
        return Ok(None);
    };
    if let Some(existing) = payload
        .get("run_id")
        .and_then(Value::as_str)
        .and_then(|s| s.parse::<Uuid>().ok())
    {
        tx.commit().await?;
        return Ok(Some(existing));
    }
    let run: Uuid = sqlx::query_scalar(
        "INSERT INTO segments.segment_runs (segment_id,run_type,rule_version) \
         VALUES ($1,'reconcile',$2) RETURNING run_id",
    )
    .bind(segment_id)
    .bind(rule_version)
    .fetch_one(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE delivery.jobs SET \
           payload = jsonb_set(jsonb_set(payload, '{run_id}', to_jsonb($2::text)), \
                               '{rule_version}', to_jsonb($3::int)), \
           updated_at = clock_timestamp() \
         WHERE job_id=$1",
    )
    .bind(claim.job_id)
    .bind(run.to_string())
    .bind(rule_version)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Some(run))
}

pub(super) async fn enqueue_reconcile(
    conn: &mut sqlx::PgConnection,
    id: Uuid,
    version: i32,
    run: Option<Uuid>,
    key: Option<&str>,
) -> Result<Uuid> {
    Ok(sqlx::query_scalar(
        "INSERT INTO delivery.jobs (kind,payload,dedupe_key) VALUES ('segment.reconcile',$1,$2) RETURNING job_id"
    ).bind(serde_json::json!({"segment_id":id,"rule_version":version,"run_id":run}))
     .bind(key).fetch_one(conn).await?)
}

pub(super) async fn enqueue_snapshot_job(
    conn: &mut sqlx::PgConnection,
    target_id: Uuid,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO delivery.jobs (kind,payload,dedupe_key) \
         VALUES ('segment.snapshot',$1,$2) \
         ON CONFLICT (kind,dedupe_key) WHERE dedupe_key IS NOT NULL DO NOTHING",
    )
    .bind(serde_json::json!({"segment_id": target_id, "capture_kind": "rule"}))
    .bind(format!("segment-snapshot:{target_id}"))
    .execute(conn)
    .await?;
    Ok(())
}

/// Manual reconciliation shares one durable run and only applies to dynamic
/// segments. Static lists and frozen snapshots are never evaluator targets.
pub async fn request_reconcile(pool: &PgPool, id: Uuid) -> Result<(Uuid, Uuid)> {
    let mut tx = pool.begin().await?;
    let row: Option<(String, String, i32)> = sqlx::query_as(
        "SELECT kind, membership_origin, rule_version FROM segments.segment_defs \
         WHERE segment_id=$1 AND status <> 'deleted' FOR UPDATE",
    )
    .bind(id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((kind, origin, version)) = row else {
        return Err(crate::StorageError::NotFound("segment not found".into()));
    };
    if kind != "dynamic" || origin != "dynamic" {
        return Err(crate::StorageError::Conflict(
            "segment_not_dynamic: only dynamic segments can be reconciled".into(),
        ));
    }
    sqlx::query(
        "UPDATE segments.segment_defs SET membership_status='pending', capture_error=NULL, \
         updated_at=clock_timestamp() WHERE segment_id=$1",
    )
    .bind(id)
    .execute(&mut *tx)
    .await?;
    let run: Uuid = sqlx::query_scalar(
        "INSERT INTO segments.segment_runs (segment_id,run_type,rule_version) \
         VALUES ($1,'reconcile',$2) RETURNING run_id",
    )
    .bind(id)
    .bind(version)
    .fetch_one(&mut *tx)
    .await?;
    let job = enqueue_reconcile(&mut tx, id, version, Some(run), None).await?;
    tx.commit().await?;
    Ok((run, job))
}

pub async fn claim_jobs(pool: &PgPool, kind: &str, lease_id: Uuid, limit: i64) -> Result<Vec<Job>> {
    let rows = sqlx::query(
        "WITH exhausted AS (
           UPDATE delivery.jobs SET status='dead',lease_id=NULL,lease_until=NULL,
             dead_lettered_at=now(),last_error='lease_expired',updated_at=now()
           WHERE kind=$1 AND status='processing' AND lease_until<statement_timestamp()
             AND attempt>=max_attempts
         ), due AS (
           SELECT job_id FROM delivery.jobs
           WHERE kind=$1 AND (status IN ('pending','failed')
             OR (status='processing' AND lease_until<statement_timestamp()))
             AND due_at <= clock_timestamp() AND attempt < max_attempts \
           ORDER BY due_at, job_id LIMIT $2 FOR UPDATE SKIP LOCKED \
         ) \
         UPDATE delivery.jobs j SET status = 'processing', lease_id = $3, \
           lease_until = clock_timestamp() + interval '60 seconds', \
           attempt = j.attempt + 1, updated_at = clock_timestamp() \
         FROM due WHERE j.job_id = due.job_id \
         RETURNING j.job_id, j.kind, j.payload, j.dedupe_key, j.attempt, j.max_attempts",
    )
    .bind(kind)
    .bind(limit)
    .bind(lease_id)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .iter()
        .map(|r| Job {
            job_id: r.get("job_id"),
            kind: r.get("kind"),
            payload: r.get("payload"),
            dedupe_key: r.get("dedupe_key"),
            attempt: r.get("attempt"),
            max_attempts: r.get("max_attempts"),
        })
        .collect())
}

/// Lock a claimed job inside the caller's transaction and report whether its
/// lease is still valid (row is `FOR UPDATE` even when expired).
pub async fn lock_claimed_job(conn: &mut sqlx::PgConnection, claim: JobClaim) -> Result<bool> {
    let row: Option<(bool,)> = sqlx::query_as(
        "SELECT lease_until > clock_timestamp() FROM delivery.jobs \
         WHERE job_id=$1 AND lease_id=$2 AND status='processing' FOR UPDATE",
    )
    .bind(claim.job_id)
    .bind(claim.lease_id)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row.is_some_and(|(valid,)| valid))
}

/// Complete a processing job owned by `claim` without requiring an unexpired
/// lease (used by the segment capture transaction).
pub async fn complete_claimed_job(
    conn: &mut sqlx::PgConnection,
    claim: JobClaim,
    result: &Value,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE delivery.jobs SET status='completed', completed_at=clock_timestamp(), \
           lease_id=NULL, lease_until=NULL, updated_at=clock_timestamp(), result=$3 \
         WHERE job_id=$1 AND lease_id=$2 AND status='processing'",
    )
    .bind(claim.job_id)
    .bind(claim.lease_id)
    .bind(result)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() == 1)
}

pub async fn complete_job(
    pool: &PgPool,
    job_id: Uuid,
    lease_id: Uuid,
    result: Option<Value>,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE delivery.jobs SET status = 'completed', completed_at = clock_timestamp(), \
         lease_id = NULL, lease_until = NULL, result = $3, updated_at = clock_timestamp() \
         WHERE job_id = $1 AND lease_id = $2 AND status = 'processing' \
           AND lease_until > clock_timestamp()",
    )
    .bind(job_id)
    .bind(lease_id)
    .bind(result)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn fail_job(pool: &PgPool, job_id: Uuid, lease_id: Uuid, error: &str) -> Result<()> {
    sqlx::query(
        "UPDATE delivery.jobs SET \
           status = CASE WHEN attempt >= max_attempts THEN 'dead' ELSE 'failed' END, \
           due_at = CASE WHEN attempt >= max_attempts THEN due_at \
                         ELSE clock_timestamp() + interval '5 seconds' END, \
           dead_lettered_at = CASE WHEN attempt >= max_attempts THEN clock_timestamp() ELSE NULL END, \
           last_error = $3, lease_id = NULL, lease_until = NULL, updated_at = clock_timestamp() \
         WHERE job_id = $1 AND lease_id = $2 AND status = 'processing' \
           AND lease_until > clock_timestamp()",
    )
    .bind(job_id)
    .bind(lease_id)
    .bind(error)
    .execute(pool)
    .await?;
    Ok(())
}
