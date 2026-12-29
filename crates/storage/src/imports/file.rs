use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

use crate::Result;

use super::*;

pub async fn get_files(pool: &PgPool, import_id: Uuid) -> Result<Vec<ImportFile>> {
    let rows = sqlx::query(
        "SELECT import_id, file_index, file_name, storage_path, size_bytes, sha256, \
         byte_offset, row_number, rows_read, state, updated_at \
         FROM app.import_files WHERE import_id = $1 ORDER BY file_index",
    )
    .bind(import_id)
    .fetch_all(pool)
    .await?;
    rows.into_iter()
        .map(|r| {
            use sqlx::Row;
            Ok(ImportFile {
                import_id: r.try_get("import_id")?,
                file_index: r.try_get("file_index")?,
                file_name: r.try_get("file_name")?,
                storage_path: r.try_get("storage_path")?,
                size_bytes: r.try_get("size_bytes")?,
                sha256: r.try_get("sha256")?,
                byte_offset: r.try_get("byte_offset")?,
                row_number: r.try_get("row_number")?,
                rows_read: r.try_get("rows_read")?,
                state: r.try_get("state")?,
                updated_at: r.try_get("updated_at")?,
            })
        })
        .collect()
}

pub async fn get_files_conn(conn: &mut PgConnection, import_id: Uuid) -> Result<Vec<ImportFile>> {
    let rows = sqlx::query(
        "SELECT import_id, file_index, file_name, storage_path, size_bytes, sha256, \
         byte_offset, row_number, rows_read, state, updated_at \
         FROM app.import_files WHERE import_id = $1 ORDER BY file_index",
    )
    .bind(import_id)
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            use sqlx::Row;
            Ok(ImportFile {
                import_id: r.try_get("import_id")?,
                file_index: r.try_get("file_index")?,
                file_name: r.try_get("file_name")?,
                storage_path: r.try_get("storage_path")?,
                size_bytes: r.try_get("size_bytes")?,
                sha256: r.try_get("sha256")?,
                byte_offset: r.try_get("byte_offset")?,
                row_number: r.try_get("row_number")?,
                rows_read: r.try_get("rows_read")?,
                state: r.try_get("state")?,
                updated_at: r.try_get("updated_at")?,
            })
        })
        .collect()
}
