use serde_json::Value;
use sqlx::PgConnection;
use uuid::Uuid;

use crate::{Result, StorageError};

use super::*;

// ---------------------------------------------------------------------------
// Batch commit: counters + checkpoint (guarded by state='running')
// ---------------------------------------------------------------------------

/// Apply one batch in the caller's transaction: profile/event writes are done
/// by the caller before this; this updates file checkpoint + job counters and
/// appends sample rows. Returns false when the guarded update hit 0 rows
/// (job paused/cancelled) — caller must rollback.
#[allow(clippy::too_many_arguments)]
pub async fn apply_batch_counters(
    conn: &mut PgConnection,
    import_id: Uuid,
    file_index: i32,
    file_byte_offset: i64,
    file_row_number: i64,
    file_state: &str,
    delta: &CounterDelta,
    errors_by_code_delta: &Value,
    new_sample_rows: &Value,
) -> Result<bool> {
    // Merge errors_by_code delta + per-file accounting in Rust (jsonb text
    // arithmetic in SQL is brittle). `app.import_files` has no ok/skipped/
    // errored columns in the DDL; per-file breakdown lives in
    // `report._per_file` until the final parity report replaces `report`.
    let current: (Value, Option<Value>) =
        sqlx::query_as("SELECT errors_by_code, report FROM app.import_jobs WHERE import_id = $1")
            .bind(import_id)
            .fetch_one(&mut *conn)
            .await?;
    let mut merged_errors = current.0.clone();
    if let (Value::Object(base), Value::Object(delta_map)) =
        (&mut merged_errors, errors_by_code_delta)
    {
        for (k, v) in delta_map {
            let cur = base.get(k).and_then(|x| x.as_i64()).unwrap_or(0);
            let add = v.as_i64().unwrap_or(0);
            base.insert(k.clone(), Value::Number((cur + add).into()));
        }
    }
    let mut merged_report = current.1.clone().unwrap_or_else(|| serde_json::json!({}));
    if !merged_report.is_object() {
        merged_report = serde_json::json!({});
    }
    {
        let per_file = merged_report.as_object_mut().map(|o| {
            o.entry("_per_file".to_string())
                .or_insert_with(|| Value::Array(vec![]))
        });
        if let Some(Value::Array(arr)) = per_file {
            if !arr.iter().any(|e| {
                e.get("file_index").and_then(|v| v.as_i64()) == Some(i64::from(file_index))
            }) {
                arr.push(serde_json::json!({
                    "file_index": file_index, "rows_read": 0, "rows_ok": 0,
                    "rows_skipped": 0, "rows_errored": 0
                }));
            }
            let entry = arr.iter_mut().find(|e| {
                e.get("file_index").and_then(|v| v.as_i64()) == Some(i64::from(file_index))
            });
            if let Some(Value::Object(m)) = entry {
                for (k, add) in [
                    ("rows_read", delta.rows_read),
                    ("rows_ok", delta.rows_ok),
                    ("rows_skipped", delta.rows_skipped),
                    ("rows_errored", delta.rows_errored),
                ] {
                    let cur = m.get(k).and_then(|v| v.as_i64()).unwrap_or(0);
                    m.insert(k.to_string(), Value::Number((cur + add).into()));
                }
            }
        }
    }
    let fres = sqlx::query(
        "UPDATE app.import_files SET byte_offset = $1, row_number = $2, \
         rows_read = rows_read + $3, state = $4, updated_at = clock_timestamp() \
         WHERE import_id = $5 AND file_index = $6",
    )
    .bind(file_byte_offset)
    .bind(file_row_number)
    .bind(delta.rows_read)
    .bind(file_state)
    .bind(import_id)
    .bind(file_index)
    .execute(&mut *conn)
    .await?;
    if fres.rows_affected() == 0 {
        return Err(StorageError::NotFound(
            "import file row missing".to_string(),
        ));
    }
    let jres = sqlx::query(
        "UPDATE app.import_jobs SET \
         rows_read = rows_read + $1, rows_ok = rows_ok + $2, rows_skipped = rows_skipped + $3, \
         rows_errored = rows_errored + $4, events_filtered = events_filtered + $5, \
         profiles_created = profiles_created + $6, profiles_matched = profiles_matched + $7, \
         profiles_merged = profiles_merged + $8, profiles_quarantined = profiles_quarantined + $9, \
         events_ingested = events_ingested + $10, events_duplicate = events_duplicate + $11, \
         bytes_processed = bytes_processed + $12, \
         errors_by_code = $13, \
         sample_rows = CASE WHEN jsonb_array_length($15) > 0 \
                              THEN sample_rows || $15 ELSE sample_rows END, \
         report = $16, \
         updated_at = clock_timestamp() \
         WHERE import_id = $14 AND state = 'running'",
    )
    .bind(delta.rows_read)
    .bind(delta.rows_ok)
    .bind(delta.rows_skipped)
    .bind(delta.rows_errored)
    .bind(delta.events_filtered)
    .bind(delta.profiles_created)
    .bind(delta.profiles_matched)
    .bind(delta.profiles_merged)
    .bind(delta.profiles_quarantined)
    .bind(delta.events_ingested)
    .bind(delta.events_duplicate)
    .bind(delta.bytes_processed)
    .bind(&merged_errors)
    .bind(import_id)
    .bind(new_sample_rows)
    .bind(&merged_report)
    .execute(&mut *conn)
    .await?;
    Ok(jres.rows_affected() > 0)
}
