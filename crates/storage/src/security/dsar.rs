use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::PgPool;
use sqlx::{PgConnection, Row};

use crate::Result;

// ---------------------------------------------------------------------------
// Export jobs (analytics.export_jobs)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct ExportJobRow {
    pub export_id: uuid::Uuid,
    pub kind: String,
    pub status: String,
    pub params: Value,
    pub row_count: Option<i64>,
    pub file_path: Option<String>,
    pub file_bytes: Option<i64>,
    pub content_type: String,
    pub created_by: Option<String>,
    pub created_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub expires_at: Option<DateTime<Utc>>,
    pub error: Option<String>,
}

pub fn export_row_from(row: &sqlx::postgres::PgRow) -> ExportJobRow {
    ExportJobRow {
        export_id: row.try_get("export_id").unwrap_or_default(),
        kind: row.try_get("kind").unwrap_or_default(),
        status: row.try_get("status").unwrap_or_default(),
        params: row.try_get("params").unwrap_or(Value::Null),
        row_count: row.try_get("row_count").unwrap_or_default(),
        file_path: row.try_get("file_path").unwrap_or_default(),
        file_bytes: row.try_get("file_bytes").unwrap_or_default(),
        content_type: row
            .try_get("content_type")
            .unwrap_or_else(|_| "application/json".to_string()),
        created_by: row.try_get("created_by").unwrap_or_default(),
        created_at: row
            .try_get("created_at")
            .unwrap_or_else(|_| DateTime::<Utc>::default()),
        started_at: row.try_get("started_at").unwrap_or_default(),
        completed_at: row.try_get("completed_at").unwrap_or_default(),
        expires_at: row.try_get("expires_at").unwrap_or_default(),
        error: row.try_get("error").unwrap_or_default(),
    }
}

const EXPORT_COLS: &str = "export_id, kind, status, params, row_count, file_path, \
    file_bytes, content_type, created_by, created_at, started_at, completed_at, \
    expires_at, error";

pub async fn insert_export_job(
    conn: &mut PgConnection,
    kind: &str,
    params: &Value,
    content_type: &str,
    created_by: &str,
) -> Result<uuid::Uuid> {
    let (id,): (uuid::Uuid,) = sqlx::query_as(
        "INSERT INTO analytics.export_jobs (kind, status, params, content_type, created_by) \
         VALUES ($1,'pending',$2,$3,$4) RETURNING export_id",
    )
    .bind(kind)
    .bind(params)
    .bind(content_type)
    .bind(created_by)
    .fetch_one(&mut *conn)
    .await?;
    Ok(id)
}

pub async fn get_export_job(pool: &PgPool, export_id: uuid::Uuid) -> Result<Option<ExportJobRow>> {
    let row = sqlx::query(&format!(
        "SELECT {EXPORT_COLS} FROM analytics.export_jobs WHERE export_id=$1"
    ))
    .bind(export_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|r| export_row_from(&r)))
}

pub async fn next_pending_export(pool: &PgPool) -> Result<Option<ExportJobRow>> {
    let row = sqlx::query(&format!(
        "SELECT {EXPORT_COLS} FROM analytics.export_jobs \
         WHERE kind='dsar_access' AND status='pending' ORDER BY created_at ASC LIMIT 1"
    ))
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|r| export_row_from(&r)))
}

/// Atomically claim the oldest pending DSAR export and mark it running.
/// Concurrent workers cannot claim the same row (`SKIP LOCKED`).
pub async fn claim_next_export(pool: &PgPool) -> Result<Option<ExportJobRow>> {
    let row = sqlx::query(&format!(
        "UPDATE analytics.export_jobs SET status='running', started_at=clock_timestamp() \
         WHERE export_id = ( \
           SELECT export_id FROM analytics.export_jobs \
           WHERE kind='dsar_access' AND status='pending' \
           ORDER BY created_at ASC LIMIT 1 FOR UPDATE SKIP LOCKED) \
         RETURNING {EXPORT_COLS}"
    ))
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|r| export_row_from(&r)))
}

pub async fn mark_export_running(conn: &mut PgConnection, export_id: uuid::Uuid) -> Result<()> {
    sqlx::query(
        "UPDATE analytics.export_jobs SET status='running', started_at=clock_timestamp() \
         WHERE export_id=$1 AND status='pending'",
    )
    .bind(export_id)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn complete_export_job(
    conn: &mut PgConnection,
    export_id: uuid::Uuid,
    file_path: &str,
    file_bytes: i64,
    row_count: i64,
    expires_at: DateTime<Utc>,
) -> Result<()> {
    sqlx::query(
        "UPDATE analytics.export_jobs SET status='completed', file_path=$2, file_bytes=$3, \
         row_count=$4, completed_at=clock_timestamp(), expires_at=$5, error=NULL \
         WHERE export_id=$1",
    )
    .bind(export_id)
    .bind(file_path)
    .bind(file_bytes)
    .bind(row_count)
    .bind(expires_at)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn fail_export_job(
    conn: &mut PgConnection,
    export_id: uuid::Uuid,
    error: &str,
) -> Result<()> {
    sqlx::query(
        "UPDATE analytics.export_jobs SET status='failed', error=$2, \
         completed_at=clock_timestamp() WHERE export_id=$1",
    )
    .bind(export_id)
    .bind(error)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// DSAR reads (to_jsonb projections; vault PII is merged by the engine)
// ---------------------------------------------------------------------------

pub async fn dsar_profile(pool: &PgPool, user_id: &str) -> Result<Option<Value>> {
    let row: Option<(Value,)> =
        sqlx::query_as("SELECT to_jsonb(p) FROM identity.profiles p WHERE user_id=$1")
            .bind(user_id)
            .fetch_optional(pool)
            .await?;
    Ok(row.map(|r| r.0))
}

pub async fn dsar_identifiers(pool: &PgPool, user_id: &str) -> Result<Vec<Value>> {
    let rows: Vec<(Value,)> = sqlx::query_as(
        "SELECT to_jsonb(i) FROM identity.identifiers i WHERE user_id=$1 ORDER BY created_at",
    )
    .bind(user_id)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|r| r.0).collect())
}

pub async fn dsar_events(pool: &PgPool, user_id: &str) -> Result<Vec<Value>> {
    let rows: Vec<(Value,)> = sqlx::query_as(
        "SELECT to_jsonb(e) FROM events.events e WHERE user_id=$1 ORDER BY occurred_at DESC",
    )
    .bind(user_id)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|r| r.0).collect())
}

pub async fn dsar_consents(pool: &PgPool, user_id: &str) -> Result<Vec<Value>> {
    let rows: Vec<(Value,)> = sqlx::query_as(
        "SELECT to_jsonb(c) FROM identity.consents c WHERE user_id=$1 ORDER BY occurred_at",
    )
    .bind(user_id)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|r| r.0).collect())
}

pub async fn dsar_sends(pool: &PgPool, user_id: &str) -> Result<Vec<Value>> {
    let rows: Vec<(Value,)> = sqlx::query_as(
        "SELECT to_jsonb(s) FROM delivery.send_ledger s WHERE user_id=$1 ORDER BY created_at",
    )
    .bind(user_id)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|r| r.0).collect())
}

pub async fn dsar_erasure_requests(pool: &PgPool, user_id: &str) -> Result<Vec<Value>> {
    let rows: Vec<(Value,)> = sqlx::query_as(
        "SELECT to_jsonb(d) FROM identity.deletion_requests d WHERE user_id=$1 \
         ORDER BY requested_at",
    )
    .bind(user_id)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|r| r.0).collect())
}

pub async fn dsar_suppressions(
    pool: &PgPool,
    recipient_hashes_hex: &[String],
) -> Result<Vec<Value>> {
    // Reason/channel only — never hashes (04 §5.6).
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT channel, reason FROM delivery.suppressions \
         WHERE encode(recipient_hash,'hex') = ANY($1::text[]) ORDER BY channel",
    )
    .bind(recipient_hashes_hex)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(channel, reason)| serde_json::json!({"channel": channel, "reason": reason}))
        .collect())
}

pub async fn dsar_segment_memberships(pool: &PgPool, user_id: &str) -> Result<Vec<Value>> {
    let rows: Vec<(Value,)> =
        sqlx::query_as("SELECT to_jsonb(m) FROM segments.segment_membership m WHERE user_id=$1")
            .bind(user_id)
            .fetch_all(pool)
            .await?;
    Ok(rows.into_iter().map(|r| r.0).collect())
}

pub async fn dsar_journey_runs(pool: &PgPool, user_id: &str) -> Result<Vec<Value>> {
    let rows: Vec<(Value,)> = sqlx::query_as(
        "SELECT to_jsonb(r) FROM journeys.journey_runs r WHERE user_id=$1 ORDER BY started_at",
    )
    .bind(user_id)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|r| r.0).collect())
}
