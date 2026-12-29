use serde_json::Value;
use sqlx::{Acquire, PgConnection, PgPool};
use uuid::Uuid;

use crate::Result;

use super::*;

// ---------------------------------------------------------------------------
// delivery.jobs claim / lease
// ---------------------------------------------------------------------------

pub struct ClaimedJob {
    pub job_id: Uuid,
    pub lease_id: Uuid,
    pub payload: Value,
    pub attempt: i32,
    pub max_attempts: i32,
}

/// Claim one due `import.batch` job, including an expired processing lease
/// (SKIP LOCKED), lease 120 s. The import checkpoint is committed with the
/// last batch, so a reclaimed job resumes from its last committed offset.
pub async fn claim_import_job(pool: &PgPool) -> Result<Option<ClaimedJob>> {
    let mut conn = pool.acquire().await?;
    let mut tx = conn.begin().await?;
    let row = sqlx::query(
        "SELECT job_id, payload, attempt, max_attempts FROM delivery.jobs \
         WHERE kind = 'import.batch' AND (\
           (status IN ('pending','failed') AND due_at <= clock_timestamp()) \
           OR (status = 'processing' AND lease_until < clock_timestamp())) \
         ORDER BY due_at, job_id FOR UPDATE SKIP LOCKED LIMIT 1",
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some(r) = row else {
        tx.rollback().await?;
        return Ok(None);
    };
    use sqlx::Row;
    let job_id: Uuid = r.try_get("job_id")?;
    let payload: Value = r.try_get("payload")?;
    let attempt: i32 = r.try_get("attempt")?;
    let max_attempts: i32 = r.try_get("max_attempts")?;
    if attempt >= max_attempts {
        sqlx::query(
            "UPDATE delivery.jobs SET status='dead', lease_id=NULL, lease_until=NULL, \
             dead_lettered_at = clock_timestamp(), updated_at = clock_timestamp() WHERE job_id = $1",
        )
        .bind(job_id)
        .execute(&mut *tx)
        .await?;
        let import_id = payload
            .get("import_id")
            .and_then(|v| v.as_str())
            .and_then(|s| s.parse::<Uuid>().ok());
        tx.commit().await?;
        if let Some(iid) = import_id {
            let mut c2 = pool.acquire().await?;
            fail_job(
                &mut c2,
                iid,
                &serde_json::json!({"code":"import_worker_attempts_exhausted","message":"max attempts exhausted"}),
            )
            .await?;
        }
        return Ok(None);
    }
    let lease_id = Uuid::now_v7();
    sqlx::query(
        "UPDATE delivery.jobs SET status='processing', lease_id = $2, \
         lease_until = clock_timestamp() + interval '120 seconds', \
         attempt = attempt + 1, locked_by = 'import-worker', updated_at = clock_timestamp() \
         WHERE job_id = $1",
    )
    .bind(job_id)
    .bind(lease_id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Some(ClaimedJob {
        job_id,
        lease_id,
        payload,
        attempt: attempt + 1,
        max_attempts,
    }))
}

pub async fn renew_lease(conn: &mut PgConnection, job_id: Uuid, lease_id: Uuid) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE delivery.jobs SET lease_until = clock_timestamp() + interval '120 seconds', \
         updated_at = clock_timestamp() \
         WHERE job_id = $1 AND lease_id = $2 AND status = 'processing'",
    )
    .bind(job_id)
    .bind(lease_id)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn complete_queue_job(
    pool: &PgPool,
    job_id: Uuid,
    lease_id: Uuid,
    result: &Value,
) -> Result<()> {
    sqlx::query(
        "UPDATE delivery.jobs SET status='completed', lease_id=NULL, lease_until=NULL, \
         locked_by=NULL, result = $3, completed_at = clock_timestamp(), updated_at = clock_timestamp() \
         WHERE job_id = $1 AND lease_id = $2 AND status = 'processing'",
    )
    .bind(job_id)
    .bind(lease_id)
    .bind(result)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn fail_queue_job(
    pool: &PgPool,
    job_id: Uuid,
    lease_id: Uuid,
    error: &str,
) -> Result<()> {
    sqlx::query(
        "UPDATE delivery.jobs SET status='failed', lease_id=NULL, lease_until=NULL, \
         locked_by=NULL, last_error = $3, \
         due_at = clock_timestamp() + make_interval(secs => LEAST(3600, 4) * attempt), \
         updated_at = clock_timestamp() \
         WHERE job_id = $1 AND lease_id = $2 AND status = 'processing'",
    )
    .bind(job_id)
    .bind(lease_id)
    .bind(error)
    .execute(pool)
    .await?;
    Ok(())
}

/// Insert a fresh queue row for resume (same tx as caller).
pub async fn enqueue_import_job(conn: &mut PgConnection, import_id: Uuid) -> Result<Uuid> {
    let job_id = Uuid::now_v7();
    let payload = serde_json::json!({"import_id": import_id.to_string()});
    sqlx::query(
        "INSERT INTO delivery.jobs (job_id, kind, payload, max_attempts, due_at, status) \
         VALUES ($1, 'import.batch', $2, 5, clock_timestamp(), 'pending')",
    )
    .bind(job_id)
    .bind(&payload)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "UPDATE app.import_jobs SET queue_job_id = $2, state='pending', \
         completed_at = NULL, updated_at = clock_timestamp() WHERE import_id = $1",
    )
    .bind(import_id)
    .bind(job_id)
    .execute(&mut *conn)
    .await?;
    Ok(job_id)
}
