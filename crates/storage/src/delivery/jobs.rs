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
        "SELECT job_id FROM delivery.jobs \
         WHERE kind = ANY($1::text[]) AND status IN ('pending','failed') AND due_at <= clock_timestamp() \
         ORDER BY due_at, job_id FOR UPDATE SKIP LOCKED LIMIT $2",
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
    let res = sqlx::query(
        "UPDATE delivery.jobs \
         SET status='completed', lease_id=NULL, lease_until=NULL, result=$3, \
             completed_at=clock_timestamp(), updated_at=clock_timestamp() \
         WHERE job_id=$1 AND lease_id=$2 AND status='processing'",
    )
    .bind(job_id)
    .bind(lease_id)
    .bind(result)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() == 1)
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
    let res = sqlx::query(&format!(
        "UPDATE delivery.jobs \
         SET status='{status}', lease_id=NULL, lease_until=NULL, last_error=$3, \
             due_at=$4, dead_lettered_at=CASE WHEN '{status}'='dead' THEN clock_timestamp() ELSE dead_lettered_at END, \
             updated_at=clock_timestamp() \
         WHERE job_id=$1 AND lease_id=$2 AND status='processing' AND attempt <= max_attempts"
    ))
    .bind(job_id)
    .bind(lease_id)
    .bind(error)
    .bind(due_at)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() == 1)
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
    let res = sqlx::query(
        "UPDATE delivery.jobs \
         SET status='pending', lease_id=NULL, lease_until=NULL, \
             attempt=GREATEST(attempt-1,0), last_error=$3, due_at=$4, updated_at=clock_timestamp() \
         WHERE job_id=$1 AND lease_id=$2 AND status='processing'",
    )
    .bind(job_id)
    .bind(lease_id)
    .bind(error)
    .bind(due_at)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() == 1)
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
