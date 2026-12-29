use serde_json::Value;
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::Result;

use super::*;

// ---- generic delivery.jobs helpers ----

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

/// Manual reconciliation and exact-count requests share one durable run.
pub async fn request_reconcile(pool: &PgPool, id: Uuid) -> Result<(Uuid, Uuid)> {
    let mut tx = pool.begin().await?;
    let (run, version): (Uuid, i32) = sqlx::query_as(
        "INSERT INTO segments.segment_runs (segment_id,run_type,rule_version)
         SELECT segment_id,'reconcile',rule_version FROM segments.segment_defs WHERE segment_id=$1
         RETURNING run_id,rule_version",
    )
    .bind(id)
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

pub async fn complete_job(
    pool: &PgPool,
    job_id: Uuid,
    lease_id: Uuid,
    result: Option<Value>,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE delivery.jobs SET status = 'completed', completed_at = clock_timestamp(), \
         lease_id = NULL, lease_until = NULL, result = $3, updated_at = clock_timestamp() \
         WHERE job_id = $1 AND lease_id = $2 AND status = 'processing'",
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
         WHERE job_id = $1 AND lease_id = $2 AND status = 'processing'",
    )
    .bind(job_id)
    .bind(lease_id)
    .bind(error)
    .execute(pool)
    .await?;
    Ok(())
}
