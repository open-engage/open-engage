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
        "SELECT j.job_id, j.payload, j.attempt, j.max_attempts FROM delivery.jobs j \
         WHERE j.kind = 'import.batch' AND (\
           (j.status IN ('pending','failed') AND j.due_at <= clock_timestamp()) \
           OR (j.status = 'processing' AND j.lease_until < clock_timestamp())) \
           AND NOT EXISTS ( \
             SELECT 1 FROM ops.tasks t \
             WHERE t.kind = 'import.job' AND t.dedupe_key = 'job:' || j.job_id::text) \
         ORDER BY j.due_at, j.job_id FOR UPDATE SKIP LOCKED LIMIT 1",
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
    let rows: i64 = sqlx::query_scalar(
        "WITH job AS ( \
           UPDATE delivery.jobs j \
           SET lease_until = clock_timestamp() + interval '120 seconds', \
               updated_at = clock_timestamp() \
           WHERE j.job_id = $1 AND j.lease_id = $2 AND j.status = 'processing' \
             AND NOT EXISTS ( \
               SELECT 1 FROM ops.tasks t \
               WHERE t.kind = 'import.job' AND t.dedupe_key = 'job:' || j.job_id::text \
                 AND NOT (t.status = 'claimed' AND t.lease_id = $2)) \
           RETURNING j.job_id \
         ), task AS ( \
           UPDATE ops.tasks t \
           SET lease_until = clock_timestamp() + interval '120 seconds', updated_at = now() \
           WHERE t.kind = 'import.job' AND t.dedupe_key = 'job:' || $1::text \
             AND t.status = 'claimed' AND t.lease_id = $2 \
             AND EXISTS (SELECT 1 FROM job) \
           RETURNING t.id \
         ) SELECT count(*) FROM job",
    )
    .bind(job_id)
    .bind(lease_id)
    .fetch_one(&mut *conn)
    .await?;
    Ok(rows == 1)
}

pub async fn complete_queue_job(
    pool: &PgPool,
    job_id: Uuid,
    lease_id: Uuid,
    result: &Value,
) -> Result<()> {
    sqlx::query(
        "WITH job AS ( \
           UPDATE delivery.jobs j \
           SET status='completed', lease_id=NULL, lease_until=NULL, \
               locked_by=NULL, result = $3, completed_at = clock_timestamp(), \
               updated_at = clock_timestamp() \
           WHERE j.job_id = $1 AND j.lease_id = $2 AND j.status = 'processing' \
             AND NOT EXISTS ( \
               SELECT 1 FROM ops.tasks t \
               WHERE t.kind = 'import.job' AND t.dedupe_key = 'job:' || j.job_id::text \
                 AND NOT (t.status = 'claimed' AND t.lease_id = $2)) \
           RETURNING j.job_id \
         ), task AS ( \
           UPDATE ops.tasks t SET status='done', lease_id=NULL, lease_until=NULL, \
             last_error=NULL, updated_at=now() \
           WHERE t.kind = 'import.job' AND t.dedupe_key = 'job:' || $1::text \
             AND t.status = 'claimed' AND t.lease_id = $2 \
             AND EXISTS (SELECT 1 FROM job) \
           RETURNING t.id \
         ) SELECT count(*) FROM job",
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
        "WITH job AS ( \
           UPDATE delivery.jobs j \
           SET status=CASE WHEN j.attempt >= j.max_attempts THEN 'dead' ELSE 'failed' END, \
               lease_id=NULL, lease_until=NULL, locked_by=NULL, last_error = $3, \
               due_at = CASE WHEN j.attempt >= j.max_attempts THEN j.due_at \
                 ELSE clock_timestamp() + make_interval(secs => LEAST(3600, 4) * j.attempt) END, \
               dead_lettered_at = CASE WHEN j.attempt >= j.max_attempts \
                 THEN COALESCE(j.dead_lettered_at, clock_timestamp()) ELSE j.dead_lettered_at END, \
               updated_at = clock_timestamp() \
           WHERE j.job_id = $1 AND j.lease_id = $2 AND j.status = 'processing' \
             AND NOT EXISTS ( \
               SELECT 1 FROM ops.tasks t \
               WHERE t.kind = 'import.job' AND t.dedupe_key = 'job:' || j.job_id::text \
                 AND NOT (t.status = 'claimed' AND t.lease_id = $2)) \
           RETURNING j.job_id, j.status, j.payload, j.due_at \
         ), task AS ( \
           UPDATE ops.tasks t \
           SET status = CASE WHEN t.attempts >= t.max_attempts THEN 'dead' ELSE 'pending' END, \
               lease_id=NULL, lease_until=NULL, last_error = $3, \
               due_at = (SELECT j.due_at FROM job j), \
               updated_at = now() \
           WHERE t.kind = 'import.job' AND t.dedupe_key = 'job:' || $1::text \
             AND t.status = 'claimed' AND t.lease_id = $2 \
             AND EXISTS (SELECT 1 FROM job) \
           RETURNING t.id \
         ), import_fail AS ( \
           UPDATE app.import_jobs i \
           SET state = 'failed', \
               last_error = jsonb_build_object('code','import_worker_attempts_exhausted', \
                 'message','max attempts exhausted'), \
               completed_at = COALESCE(i.completed_at, clock_timestamp()), \
               updated_at = clock_timestamp() \
           WHERE i.state IN ('pending','running','paused') \
             AND i.import_id::text = (SELECT j.payload->>'import_id' FROM job j \
               WHERE j.status = 'dead') \
           RETURNING i.import_id \
         ) SELECT count(*) FROM job",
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
