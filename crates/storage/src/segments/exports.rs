use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::Result;

use super::*;

pub type ExportRow = (String, DateTime<Utc>, String, i32);

/// Keep a single statement snapshot while streaming rows to disk.
pub fn export_rows(
    pool: &PgPool,
    segment_id: Uuid,
) -> impl futures_util::Stream<Item = sqlx::Result<ExportRow>> + '_ {
    sqlx::query_as(
        "SELECT user_id, matched_at, source, rule_version FROM segments.segment_membership
         WHERE segment_id = $1 ORDER BY matched_at, user_id",
    )
    .bind(segment_id)
    .fetch(pool)
}

// ---- analytics.export_jobs ----

pub async fn create_export(
    pool: &PgPool,
    kind: &str,
    params: Value,
    created_by: Option<&str>,
) -> Result<ExportJob> {
    let mut tx = pool.begin().await?;
    let id: Uuid = sqlx::query_scalar(
        "INSERT INTO analytics.export_jobs (kind, params, created_by) VALUES ($1, $2, $3) \
         RETURNING export_id",
    )
    .bind(kind)
    .bind(params.clone())
    .bind(created_by)
    .fetch_one(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO delivery.jobs (kind, payload, dedupe_key) VALUES ('export.csv', $1, $2) \
         ON CONFLICT (kind, dedupe_key) WHERE dedupe_key IS NOT NULL DO NOTHING",
    )
    .bind(serde_json::json!({"export_id": id, "segment_id": params.get("segment_id").cloned().unwrap_or(Value::Null)}))
    .bind(format!("export:{id}"))
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    match get_export(pool, id).await? {
        Some(e) => Ok(e),
        None => Err(crate::StorageError::NotFound("export vanished".into())),
    }
}

fn export_from_row(r: &sqlx::postgres::PgRow) -> ExportJob {
    ExportJob {
        export_id: r.get("export_id"),
        kind: r.get("kind"),
        status: r.get("status"),
        params: r.get("params"),
        row_count: r.get("row_count"),
        file_path: r.get("file_path"),
        file_bytes: r.get("file_bytes"),
        content_type: r.get("content_type"),
        created_by: r.get("created_by"),
        created_at: r.get("created_at"),
        started_at: r.get("started_at"),
        completed_at: r.get("completed_at"),
        expires_at: r.get("expires_at"),
        error: r.get("error"),
    }
}

pub async fn get_export(pool: &PgPool, export_id: Uuid) -> Result<Option<ExportJob>> {
    let row = sqlx::query(
        "SELECT export_id, kind, status, params, row_count, file_path, file_bytes, \
         content_type, created_by, created_at, started_at, completed_at, expires_at, error \
         FROM analytics.export_jobs WHERE export_id = $1",
    )
    .bind(export_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|r| export_from_row(&r)))
}

pub async fn complete_export(
    pool: &PgPool,
    export_id: Uuid,
    file_path: &str,
    file_bytes: i64,
    row_count: i64,
) -> Result<()> {
    sqlx::query(
        "UPDATE analytics.export_jobs SET status = 'completed', started_at = COALESCE(started_at, clock_timestamp()), \
         completed_at = clock_timestamp(), expires_at = clock_timestamp() + interval '7 days', \
         file_path = $2, file_bytes = $3, row_count = $4, error = NULL WHERE export_id = $1",
    )
    .bind(export_id)
    .bind(file_path)
    .bind(file_bytes)
    .bind(row_count)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn fail_export(pool: &PgPool, export_id: Uuid, error: &str) -> Result<()> {
    sqlx::query(
        "UPDATE analytics.export_jobs SET status = 'failed', started_at = COALESCE(started_at, clock_timestamp()), \
         error = $2 WHERE export_id = $1",
    )
    .bind(export_id)
    .bind(error)
    .execute(pool)
    .await?;
    Ok(())
}
