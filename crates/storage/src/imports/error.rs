use chrono::{DateTime, Utc};
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

use crate::Result;

use super::*;

pub async fn insert_error(conn: &mut PgConnection, e: &NewImportError) -> Result<()> {
    sqlx::query(
        "INSERT INTO app.import_errors \
         (import_id, file_index, file_name, row_number, byte_offset, error_code, message, \
          field, raw_row, raw_row_truncated, dry_run) \
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) \
         ON CONFLICT (import_id, file_index, row_number, error_code) DO NOTHING",
    )
    .bind(e.import_id)
    .bind(e.file_index)
    .bind(&e.file_name)
    .bind(e.row_number)
    .bind(e.byte_offset)
    .bind(&e.error_code)
    .bind(&e.message)
    .bind(&e.field)
    .bind(&e.raw_row)
    .bind(e.raw_row_truncated)
    .bind(e.dry_run)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub async fn list_errors(
    pool: &PgPool,
    import_id: Uuid,
    error_code: Option<&str>,
    file_index: Option<i32>,
    row_min: Option<i64>,
    row_max: Option<i64>,
    cursor: Option<(DateTime<Utc>, Uuid)>,
    limit: i64,
) -> Result<Vec<ImportErrorRow>> {
    let rows = sqlx::query(
        "SELECT error_id, import_id, file_index, file_name, row_number, byte_offset, \
         error_code, message, field, raw_row, raw_row_truncated, dry_run, created_at \
         FROM app.import_errors \
         WHERE import_id = $1 \
           AND ($2::text IS NULL OR error_code = $2) \
           AND ($3::int IS NULL OR file_index = $3) \
           AND ($4::bigint IS NULL OR row_number >= $4) \
           AND ($5::bigint IS NULL OR row_number <= $5) \
           AND ($6::timestamptz IS NULL OR (created_at, error_id) > ($6, $7)) \
         ORDER BY created_at ASC, error_id ASC LIMIT $8",
    )
    .bind(import_id)
    .bind(error_code)
    .bind(file_index)
    .bind(row_min)
    .bind(row_max)
    .bind(cursor.as_ref().map(|c| c.0))
    .bind(cursor.as_ref().map(|c| c.1))
    .bind(limit)
    .fetch_all(pool)
    .await?;
    rows.into_iter()
        .map(|r| {
            use sqlx::Row;
            Ok(ImportErrorRow {
                error_id: r.try_get("error_id")?,
                import_id: r.try_get("import_id")?,
                file_index: r.try_get("file_index")?,
                file_name: r.try_get("file_name")?,
                row_number: r.try_get("row_number")?,
                byte_offset: r.try_get("byte_offset")?,
                error_code: r.try_get("error_code")?,
                message: r.try_get("message")?,
                field: r.try_get("field")?,
                raw_row: r.try_get("raw_row")?,
                raw_row_truncated: r.try_get("raw_row_truncated")?,
                dry_run: r.try_get("dry_run")?,
                created_at: r.try_get("created_at")?,
            })
        })
        .collect()
}

pub async fn list_all_errors(
    pool: &PgPool,
    import_id: Uuid,
    error_code: Option<&str>,
    limit: i64,
) -> Result<Vec<ImportErrorRow>> {
    list_errors(pool, import_id, error_code, None, None, None, None, limit).await
}
