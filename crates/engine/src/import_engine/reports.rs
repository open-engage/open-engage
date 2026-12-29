use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use super::*;
use open_engage_storage::imports as db;
use open_engage_storage::imports::{ImportFile, ImportJob};

// ---------------------------------------------------------------------------
// Job JSON (03 §8.1)
// ---------------------------------------------------------------------------

pub fn job_json(job: &ImportJob, files: Option<&[ImportFile]>) -> Value {
    let percent = if job.total_bytes == 0 {
        100.0
    } else {
        ((job.bytes_processed as f64 * 100.0) / job.total_bytes as f64 * 100.0).round() / 100.0
    };
    // Measured throughput from the job's own timestamps (rows read over the
    // elapsed processing window); ETA from remaining bytes at that rate.
    let elapsed_secs = job.started_at.map(|started| {
        let end = job.completed_at.unwrap_or_else(chrono::Utc::now);
        (end - started).num_milliseconds().max(0) as f64 / 1000.0
    });
    let rows_per_second = elapsed_secs
        .filter(|secs| *secs >= 1.0)
        .map(|secs| ((job.rows_read as f64 / secs) * 10.0).round() / 10.0)
        .unwrap_or(0.0);
    let eta_seconds = if job.completed_at.is_some() || rows_per_second <= 0.0 {
        Value::Null
    } else {
        let bytes_per_second = job.bytes_processed as f64 / elapsed_secs.unwrap_or(1.0).max(1.0);
        if bytes_per_second <= 0.0 || job.total_bytes <= job.bytes_processed {
            Value::Null
        } else {
            serde_json::json!(
                (((job.total_bytes - job.bytes_processed) as f64 / bytes_per_second).round()
                    / 10.0)
                    .round()
                    * 10.0
            )
        }
    };
    let mut v = serde_json::json!({
        "import_id": job.import_id.to_string(),
        "state": job.state,
        "dry_run": job.dry_run,
        "dry_run_id": job.dry_run_id.map(|u| u.to_string()),
        "dry_run_passed": job.dry_run_passed,
        "source_type": job.source_type,
        "provider": job.provider,
        "dsl_version": job.dsl_version,
        "mapping_sha256": job.mapping_sha256,
        "input_fingerprint": job.input_fingerprint,
        "backfill": job.backfill,
        "suppress_triggers": job.suppress_triggers,
        "file_count": job.file_count,
        "total_bytes": job.total_bytes,
        "rows_read": job.rows_read,
        "rows_ok": job.rows_ok,
        "rows_skipped": job.rows_skipped,
        "rows_errored": job.rows_errored,
        "events_filtered": job.events_filtered,
        "profiles_created": job.profiles_created,
        "profiles_matched": job.profiles_matched,
        "profiles_merged": job.profiles_merged,
        "profiles_quarantined": job.profiles_quarantined,
        "events_ingested": job.events_ingested,
        "events_duplicate": job.events_duplicate,
        "bytes_processed": job.bytes_processed,
        "percent_complete": percent,
        "rows_per_second": rows_per_second,
        "eta_seconds": eta_seconds,
        "error_summary": {
            "total": job.rows_errored,
            "by_code": job.errors_by_code,
        },
        "parity_status": job.parity_status.clone().unwrap_or_else(|| "pending".into()),
        "warnings": job.warnings,
        "report_path": Value::Null,
        "last_error": job.last_error,
        "created_by": job.created_by,
        "created_at": format_ts(job.created_at),
        "started_at": job.started_at.map(format_ts),
        "updated_at": format_ts(job.updated_at),
        "completed_at": job.completed_at.map(format_ts),
    });
    if let Some(files) = files {
        let arr: Vec<Value> = files
            .iter()
            .map(|f| {
                serde_json::json!({
                    "file_index": f.file_index,
                    "file_name": f.file_name,
                    "size_bytes": f.size_bytes,
                    "sha256": f.sha256,
                    "byte_offset": f.byte_offset,
                    "row_number": f.row_number,
                    "rows_read": f.rows_read,
                    "state": f.state,
                })
            })
            .collect();
        if let Value::Object(map) = &mut v {
            map.insert("files".to_string(), Value::Array(arr));
        }
    }
    v
}

// ---------------------------------------------------------------------------
// DLQ export formatting + purge wrapper
// ---------------------------------------------------------------------------

/// Best-effort external identifier from the redacted raw row snapshot.
fn external_id_from_raw(raw: &Option<String>) -> Option<String> {
    let raw = raw.as_ref()?;
    let value: Value = serde_json::from_str(raw).ok()?;
    for key in ["external_id", "usr_id", "user_id", "id"] {
        if let Some(found) = value.get(key) {
            if let Some(text) = found.as_str() {
                return Some(text.to_string());
            }
            if let Some(number) = found.as_i64() {
                return Some(number.to_string());
            }
        }
    }
    None
}

pub fn error_json(e: &db::ImportErrorRow) -> Value {
    serde_json::json!({
        "error_id": e.error_id.to_string(),
        "import_id": e.import_id.to_string(),
        "file_index": e.file_index,
        "file_name": e.file_name,
        "row_number": e.row_number,
        "byte_offset": e.byte_offset,
        "error_code": e.error_code,
        "message": e.message,
        "field": e.field,
        "external_id": external_id_from_raw(&e.raw_row),
        "raw_row": e.raw_row,
        "raw_row_truncated": e.raw_row_truncated,
        "dry_run": e.dry_run,
        "created_at": format_ts(e.created_at),
    })
}

fn csv_field(field: &str) -> String {
    // CSV-formula injection guard (04 §6.8): prefix leading = + - @ tab CR LF
    // and full-width variants with a single quote, then RFC4180-quote.
    // Leading whitespace is stripped first so "  =cmd" cannot slip through.
    let trimmed = field.trim_start();
    let guarded = match trimmed.chars().next() {
        Some('=' | '+' | '-' | '@' | '\t' | '\r' | '\n' | '＝' | '＋' | '－' | '＠') => {
            format!("'{trimmed}")
        }
        _ => field.to_string(),
    };
    format!("\"{}\"", guarded.replace('"', "\"\""))
}

pub fn format_errors_csv(rows: &[db::ImportErrorRow]) -> String {
    let mut out = String::from(
        "error_id,file_index,file_name,row_number,byte_offset,error_code,field,message,raw_row,raw_row_truncated,dry_run,created_at\r\n",
    );
    for e in rows {
        let fields = [
            e.error_id.to_string(),
            e.file_index.to_string(),
            e.file_name.clone(),
            e.row_number.to_string(),
            e.byte_offset.to_string(),
            e.error_code.clone(),
            e.field.clone().unwrap_or_default(),
            e.message.clone(),
            e.raw_row.clone().unwrap_or_default(),
            e.raw_row_truncated.to_string(),
            e.dry_run.to_string(),
            format_ts(e.created_at),
        ];
        out.push_str(
            &fields
                .iter()
                .map(|f| csv_field(f))
                .collect::<Vec<_>>()
                .join(","),
        );
        out.push_str("\r\n");
    }
    out
}

pub fn format_errors_jsonl(rows: &[db::ImportErrorRow]) -> String {
    let mut out = String::new();
    for e in rows {
        out.push_str(&serde_json::to_string(&error_json(e)).unwrap_or_default());
        out.push('\n');
    }
    out
}

/// Operator purge by import tag (03 §12.3). Deletes only events carrying
/// `source='import'` + `properties.__import_id = import_id` (and their dedupe
/// rows), in batches; profiles/identifiers are retained. No HTTP endpoint.
pub async fn purge_import(pool: &PgPool, import_id: Uuid) -> Result<u64, ImportError> {
    let deleted = db::purge_import(pool, import_id).await?;
    let mut conn = pool.acquire().await?;
    let _ = db::insert_audit(
        &mut conn,
        "import.purged",
        "system",
        Some("operator"),
        Some("import"),
        Some(&import_id.to_string()),
        &serde_json::json!({"import_id": import_id.to_string(), "events_deleted": deleted}),
    )
    .await;
    Ok(deleted)
}
