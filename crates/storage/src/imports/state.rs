use serde_json::Value;
use sqlx::PgConnection;
use uuid::Uuid;

use crate::Result;

// ---------------------------------------------------------------------------
// State transitions
// ---------------------------------------------------------------------------

/// pending -> running (worker claim). Returns true if transitioned or already running.
pub async fn mark_running(conn: &mut PgConnection, import_id: Uuid) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE app.import_jobs SET state='running', \
         started_at = COALESCE(started_at, clock_timestamp()), \
         attempt = attempt + 1, updated_at = clock_timestamp() \
         WHERE import_id = $1 AND state = 'pending'",
    )
    .bind(import_id)
    .execute(&mut *conn)
    .await?;
    if res.rows_affected() > 0 {
        return Ok(true);
    }
    let row: (String,) = sqlx::query_as("SELECT state FROM app.import_jobs WHERE import_id = $1")
        .bind(import_id)
        .fetch_one(&mut *conn)
        .await?;
    Ok(row.0 == "running")
}

pub async fn set_state(
    conn: &mut PgConnection,
    import_id: Uuid,
    from_states: &[&str],
    to: &str,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE app.import_jobs SET state = $1, updated_at = clock_timestamp(), \
         completed_at = CASE WHEN $1 IN ('completed','failed','cancelled') \
           THEN COALESCE(completed_at, clock_timestamp()) ELSE completed_at END \
         WHERE import_id = $2 AND state = ANY($3)",
    )
    .bind(to)
    .bind(import_id)
    .bind(from_states)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn fail_job(conn: &mut PgConnection, import_id: Uuid, last_error: &Value) -> Result<()> {
    sqlx::query(
        "UPDATE app.import_jobs SET state='failed', last_error = $2, \
         completed_at = COALESCE(completed_at, clock_timestamp()), updated_at = clock_timestamp() \
         WHERE import_id = $1 AND state IN ('pending','running','paused')",
    )
    .bind(import_id)
    .bind(last_error)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn finish_job(
    conn: &mut PgConnection,
    import_id: Uuid,
    dry_run_passed: Option<bool>,
    parity_status: Option<&str>,
    report: Option<&Value>,
    warnings: &Value,
    last_error: Option<&Value>,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE app.import_jobs SET state='completed', \
         dry_run_passed = COALESCE($2, dry_run_passed), \
         parity_status = COALESCE($3, parity_status), \
         report = COALESCE($4, report), warnings = $5, \
         last_error = COALESCE($6, last_error), \
         completed_at = COALESCE(completed_at, clock_timestamp()), updated_at = clock_timestamp() \
         WHERE import_id = $1 AND state = 'running'",
    )
    .bind(import_id)
    .bind(dry_run_passed)
    .bind(parity_status)
    .bind(report)
    .bind(warnings)
    .bind(last_error)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn touch_attempt(conn: &mut PgConnection, import_id: Uuid) -> Result<()> {
    sqlx::query(
        "UPDATE app.import_jobs SET attempt = attempt + 1, updated_at = clock_timestamp() \
         WHERE import_id = $1",
    )
    .bind(import_id)
    .execute(&mut *conn)
    .await?;
    Ok(())
}
