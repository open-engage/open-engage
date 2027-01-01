use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{Executor, Postgres, Row};
use uuid::Uuid;

use super::model::*;
use super::*;

// ---------------------------------------------------------------------------
// Jobs
// ---------------------------------------------------------------------------

pub async fn insert_job(
    conn: &mut sqlx::PgConnection,
    kind: &str,
    payload: &Value,
    dedupe_key: Option<&str>,
    max_attempts: i32,
    due_at: Option<DateTime<Utc>>,
) -> Result<Option<Uuid>> {
    let row: Option<(Uuid,)> = sqlx::query_as(
        "INSERT INTO delivery.jobs (kind,payload,dedupe_key,max_attempts,due_at) \
         VALUES ($1,$2,$3,$4,COALESCE($5,clock_timestamp())) \
         ON CONFLICT (kind,dedupe_key) WHERE dedupe_key IS NOT NULL DO NOTHING \
         RETURNING job_id",
    )
    .bind(kind)
    .bind(payload)
    .bind(dedupe_key)
    .bind(max_attempts)
    .bind(due_at)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row.map(|r| r.0))
}

/// Claim due jobs (FOR UPDATE SKIP LOCKED) and mark processing with a lease.
/// Must be called inside a transaction (the caller commits before calling
/// providers). Attempt is incremented on claim.
pub async fn claim_jobs(
    conn: &mut sqlx::PgConnection,
    kinds: &[&str],
    lease_id: Uuid,
    lease_until: DateTime<Utc>,
    locked_by: &str,
    limit: i64,
) -> Result<Vec<JobRecord>> {
    if kinds.is_empty() {
        return Ok(Vec::new());
    }
    let chosen = sqlx::query(
        "SELECT j.job_id FROM delivery.jobs j \
         WHERE j.kind = ANY($1::text[]) AND j.status IN ('pending','failed') \
           AND j.due_at <= clock_timestamp() \
           AND NOT EXISTS ( \
             SELECT 1 FROM ops.tasks t \
             WHERE t.dedupe_key = 'job:' || j.job_id::text \
               AND t.kind IN ('delivery.job','connector.job','import.job')) \
         ORDER BY j.due_at, j.job_id FOR UPDATE SKIP LOCKED LIMIT $2",
    )
    .bind(kinds)
    .bind(limit)
    .fetch_all(&mut *conn)
    .await?;
    let ids: Vec<Uuid> = chosen
        .iter()
        .filter_map(|r| r.try_get("job_id").ok())
        .collect();
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query(&format!(
        "UPDATE delivery.jobs \
         SET status='processing', lease_id=$1, lease_until=$2, locked_by=$3, \
             attempt=attempt+1, updated_at=clock_timestamp() \
         WHERE job_id = ANY($4) RETURNING {JOB_COLS}"
    ))
    .bind(lease_id)
    .bind(lease_until)
    .bind(locked_by)
    .bind(&ids)
    .fetch_all(&mut *conn)
    .await?;
    Ok(rows.iter().map(job_from).collect())
}

pub async fn complete_job(
    conn: &mut sqlx::PgConnection,
    job_id: Uuid,
    lease_id: Uuid,
    result: &Value,
) -> Result<bool> {
    let rows: i64 = sqlx::query_scalar(
        "WITH job AS ( \
           UPDATE delivery.jobs j \
           SET status='completed', lease_id=NULL, lease_until=NULL, result=$3, \
               completed_at=clock_timestamp(), updated_at=clock_timestamp() \
           WHERE j.job_id=$1 AND j.lease_id=$2 AND j.status='processing' \
             AND NOT EXISTS ( \
               SELECT 1 FROM ops.tasks t \
               WHERE t.dedupe_key = 'job:' || j.job_id::text \
                 AND t.kind IN ('delivery.job','connector.job','import.job') \
                 AND NOT (t.status='claimed' AND t.lease_id=$2)) \
           RETURNING j.job_id \
         ), task AS ( \
           UPDATE ops.tasks t SET status='done', lease_id=NULL, lease_until=NULL, \
             last_error=NULL, updated_at=now() \
           WHERE t.dedupe_key = 'job:' || $1::text \
             AND t.kind IN ('delivery.job','connector.job','import.job') \
             AND t.status='claimed' AND t.lease_id=$2 \
             AND EXISTS (SELECT 1 FROM job) \
           RETURNING t.id \
         ) SELECT count(*) FROM job",
    )
    .bind(job_id)
    .bind(lease_id)
    .bind(result)
    .fetch_one(&mut *conn)
    .await?;
    Ok(rows == 1)
}

pub async fn fail_job(
    conn: &mut sqlx::PgConnection,
    job_id: Uuid,
    lease_id: Uuid,
    error: &str,
    due_at: DateTime<Utc>,
    dead: bool,
) -> Result<bool> {
    let status = if dead { "dead" } else { "failed" };
    let task_status = if dead { "dead" } else { "pending" };
    let rows: i64 = sqlx::query_scalar(&format!(
        "WITH job AS ( \
           UPDATE delivery.jobs j \
           SET status='{status}', lease_id=NULL, lease_until=NULL, last_error=$3, \
               due_at=$4, dead_lettered_at=CASE WHEN '{status}'='dead' THEN clock_timestamp() ELSE dead_lettered_at END, \
               updated_at=clock_timestamp() \
           WHERE j.job_id=$1 AND j.lease_id=$2 AND j.status='processing' AND j.attempt <= j.max_attempts \
             AND NOT EXISTS ( \
               SELECT 1 FROM ops.tasks t \
               WHERE t.dedupe_key = 'job:' || j.job_id::text \
                 AND t.kind IN ('delivery.job','connector.job','import.job') \
                 AND NOT (t.status='claimed' AND t.lease_id=$2)) \
           RETURNING j.job_id \
         ), task AS ( \
           UPDATE ops.tasks t SET status='{task_status}', lease_id=NULL, lease_until=NULL, \
             last_error=$3, due_at=$4, updated_at=now() \
           WHERE t.dedupe_key = 'job:' || $1::text \
             AND t.kind IN ('delivery.job','connector.job','import.job') \
             AND t.status='claimed' AND t.lease_id=$2 \
             AND EXISTS (SELECT 1 FROM job) \
           RETURNING t.id \
         ) SELECT count(*) FROM job"
    ))
    .bind(job_id)
    .bind(lease_id)
    .bind(error)
    .bind(due_at)
    .fetch_one(&mut *conn)
    .await?;
    Ok(rows == 1)
}

/// Reschedule a claimed job without consuming the attempt (quiet hold,
/// per-destination concurrency cap).
pub async fn reschedule_job(
    conn: &mut sqlx::PgConnection,
    job_id: Uuid,
    lease_id: Uuid,
    due_at: DateTime<Utc>,
    error: &str,
) -> Result<bool> {
    let rows: i64 = sqlx::query_scalar(
        "WITH job AS ( \
           UPDATE delivery.jobs j \
           SET status='pending', lease_id=NULL, lease_until=NULL, \
               attempt=GREATEST(attempt-1,0), last_error=$3, due_at=$4, updated_at=clock_timestamp() \
           WHERE j.job_id=$1 AND j.lease_id=$2 AND j.status='processing' \
             AND NOT EXISTS ( \
               SELECT 1 FROM ops.tasks t \
               WHERE t.dedupe_key = 'job:' || j.job_id::text \
                 AND t.kind IN ('delivery.job','connector.job','import.job') \
                 AND NOT (t.status='claimed' AND t.lease_id=$2)) \
           RETURNING j.job_id \
         ), task AS ( \
           UPDATE ops.tasks t SET status='pending', lease_id=NULL, lease_until=NULL, \
             attempts=GREATEST(attempts-1,0), last_error=$3, due_at=$4, updated_at=now() \
           WHERE t.dedupe_key = 'job:' || $1::text \
             AND t.kind IN ('delivery.job','connector.job','import.job') \
             AND t.status='claimed' AND t.lease_id=$2 \
             AND EXISTS (SELECT 1 FROM job) \
           RETURNING t.id \
         ) SELECT count(*) FROM job",
    )
    .bind(job_id)
    .bind(lease_id)
    .bind(error)
    .bind(due_at)
    .fetch_one(&mut *conn)
    .await?;
    Ok(rows == 1)
}

pub async fn get_job<'e, E>(exec: E, job_id: Uuid) -> Result<Option<JobRecord>>
where
    E: Executor<'e, Database = Postgres>,
{
    let row = sqlx::query(&format!(
        "SELECT {JOB_COLS} FROM delivery.jobs WHERE job_id=$1"
    ))
    .bind(job_id)
    .fetch_optional(exec)
    .await?;
    Ok(row.as_ref().map(job_from))
}
