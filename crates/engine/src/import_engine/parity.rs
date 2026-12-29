use chrono::Utc;
use std::collections::HashSet;
use std::path::Path;

use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use sqlx::{Acquire, PgPool};
use uuid::Uuid;

use super::checkpoint::stored_pairs;
use super::*;
use open_engage_storage::imports as db;
use open_engage_storage::imports::ImportFile;

// ---------------------------------------------------------------------------
// Parity (03 §11)
// ---------------------------------------------------------------------------

fn sha256_hex(s: &str) -> String {
    hex::encode(Sha256::digest(s.as_bytes()))
}

pub async fn compute_parity(
    pool: &PgPool,
    runtime: &ImportRuntime,
    import_id: Uuid,
    mapping: &Mapping,
) -> Result<(Value, String), ImportError> {
    let job = db::get_job(pool, import_id)
        .await?
        .ok_or_else(|| ImportError::new(404, "import_not_found", "import not found"))?;
    let files = db::get_files(pool, import_id).await?;
    let ctx_blocked = {
        let mut conn = pool.acquire().await?;
        db::blocked_values(&mut conn).await
    };
    let ctx = IdentityCtx {
        keys: &runtime.keys,
        blocked: &ctx_blocked,
    };

    let mut checks: Vec<Value> = Vec::new();
    let accounted = job.rows_ok + job.rows_skipped + job.rows_errored;
    checks.push(check_json(
        "rows_accounted",
        job.rows_read == accounted,
        Value::Number(job.rows_read.into()),
        Value::Number(accounted.into()),
        "equal",
    ));
    // Per-file accounting from report._per_file merged with files table.
    let per_file_stored: Map<String, Value> = job
        .report
        .as_ref()
        .and_then(|r| r.get("_per_file"))
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|e| {
                    e.get("file_index")
                        .and_then(|v| v.as_i64())
                        .map(|idx| (idx.to_string(), e.clone()))
                })
                .collect()
        })
        .unwrap_or_default();
    let mut per_file_report: Vec<Value> = Vec::new();
    let mut per_file_source: i64 = 0;
    let mut per_file_oe: i64 = 0;
    for f in &files {
        let stored = per_file_stored.get(&f.file_index.to_string());
        let (ok, sk, er) = match stored {
            Some(s) => (
                s.get("rows_ok").and_then(|v| v.as_i64()).unwrap_or(0),
                s.get("rows_skipped").and_then(|v| v.as_i64()).unwrap_or(0),
                s.get("rows_errored").and_then(|v| v.as_i64()).unwrap_or(0),
            ),
            None => (0, 0, 0),
        };
        per_file_source += f.rows_read;
        per_file_oe += ok + sk + er;
        per_file_report.push(serde_json::json!({
            "file_index": f.file_index,
            "rows_read": f.rows_read,
            "rows_ok": ok,
            "rows_skipped": sk,
            "rows_errored": er,
        }));
    }
    checks.push(check_json(
        "per_file_rows_accounted",
        per_file_source == per_file_oe,
        Value::Number(per_file_source.into()),
        Value::Number(per_file_oe.into()),
        "equal",
    ));

    let max_rate = mapping
        .dsl
        .parity
        .as_ref()
        .and_then(|p| p.max_error_rate)
        .or_else(|| {
            mapping
                .dsl
                .error_handling
                .as_ref()
                .and_then(|e| e.max_error_rate)
        })
        .unwrap_or(0.05);
    let rate = if job.rows_read > 0 {
        job.rows_errored as f64 / job.rows_read as f64
    } else {
        0.0
    };
    checks.push(check_json(
        "error_rate",
        rate <= max_rate,
        serde_json::json!(rate),
        serde_json::json!(rate),
        &format!("<= {max_rate}"),
    ));

    let events_mode = mapping
        .dsl
        .events
        .as_ref()
        .and_then(|e| e.mode.clone())
        .unwrap_or_else(|| "row".into());
    if mapping.events_enabled() && events_mode == "row" {
        let source = job.rows_ok + job.rows_skipped;
        let oe = job.events_ingested + job.events_duplicate + job.events_filtered;
        checks.push(check_json(
            "events_accounted",
            source == oe,
            Value::Number(source.into()),
            Value::Number(oe.into()),
            "equal",
        ));
    }

    let expected = mapping
        .dsl
        .parity
        .as_ref()
        .and_then(|p| p.expected.as_ref());
    if let Some(exp) = expected {
        if let Some(r) = exp.rows {
            checks.push(check_json(
                "expected_rows",
                r == job.rows_read,
                Value::Number(r.into()),
                Value::Number(job.rows_read.into()),
                "equal",
            ));
        }
        if let Some(p) = exp.profiles {
            let oe = job.profiles_created + job.profiles_matched + job.profiles_merged;
            checks.push(check_json(
                "expected_profiles",
                p == oe,
                Value::Number(p.into()),
                Value::Number(oe.into()),
                "equal",
            ));
        }
        if let Some(ev) = exp.events {
            let oe = job.events_ingested + job.events_duplicate;
            checks.push(check_json(
                "expected_events",
                ev == oe,
                Value::Number(ev.into()),
                Value::Number(oe.into()),
                "equal",
            ));
        }
    }

    // Sample re-verification + identifier hash.
    let sample_rows: Vec<Value> = job
        .sample_rows
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .take(mapping.sample_size())
        .collect();
    let max_missing = mapping
        .dsl
        .parity
        .as_ref()
        .and_then(|p| p.max_sample_missing)
        .unwrap_or(0) as i64;
    let mut source_id_strings: HashSet<String> = HashSet::new();
    let mut found_id_strings: HashSet<String> = HashSet::new();
    let mut diffs: Vec<Value> = Vec::new();
    let mut found_rows: i64 = 0;
    let mut conn = pool.acquire().await?;
    for sample in &sample_rows {
        let file_index = sample
            .get("file_index")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        let byte_offset = sample
            .get("byte_offset")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        let row_number = sample
            .get("row_number")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        let expected_user = sample.get("user_id").and_then(|v| v.as_str()).unwrap_or("");
        let expected_event = sample
            .get("event_id")
            .and_then(|v| v.as_str())
            .and_then(|s| s.parse::<Uuid>().ok());
        let file = files.iter().find(|f| i64::from(f.file_index) == file_index);
        let mut row_ok = true;
        let mut issue = "identifier_not_found";
        match file {
            Some(file) => {
                match sample_identifiers(
                    pool,
                    runtime,
                    mapping,
                    &ctx,
                    file,
                    byte_offset,
                    row_number,
                )
                .await
                {
                    Ok(ids) => {
                        for id in &ids {
                            source_id_strings.insert(format!(
                                "{}:{}",
                                id.kind.as_str(),
                                id.logical
                            ));
                        }
                        for id in &ids {
                            let pairs = stored_pairs(std::slice::from_ref(id), runtime);
                            let (kind, owner) = db::resolve_readonly(&mut conn, &pairs)
                                .await
                                .unwrap_or_else(|_| ("created".into(), None));
                            let found =
                                kind != "created" && owner.as_deref() == Some(expected_user);
                            if found {
                                found_id_strings.insert(format!(
                                    "{}:{}",
                                    id.kind.as_str(),
                                    id.logical
                                ));
                            } else {
                                row_ok = false;
                            }
                        }
                        if let Some(eid) = expected_event {
                            let exists = db::event_exists_by_id(&mut conn, eid)
                                .await
                                .unwrap_or(false);
                            if !exists {
                                row_ok = false;
                                issue = "event_not_found";
                            }
                        }
                    }
                    Err(_) => {
                        row_ok = false;
                        issue = "sample_reread_failed";
                    }
                }
            }
            None => {
                row_ok = false;
            }
        }
        if row_ok {
            found_rows += 1;
        } else {
            diffs.push(serde_json::json!({
                "file_index": file_index,
                "byte_offset": byte_offset,
                "row_number": row_number,
                "event_id": sample.get("event_id"),
                "user_id": sample.get("user_id"),
                "issue": issue,
            }));
        }
    }
    let missing = sample_rows.len() as i64 - found_rows;
    checks.push(check_json(
        "sample_verified",
        missing <= max_missing,
        Value::Number((sample_rows.len() as i64).into()),
        Value::Number(found_rows.into()),
        &format!("missing <= {max_missing}"),
    ));
    let identifier_hash = |set: &HashSet<String>| -> String {
        let mut items: Vec<String> = set.iter().cloned().collect();
        items.sort();
        let digests: Vec<String> = items.iter().map(|s| sha256_hex(s)).collect();
        format!("sha256:{}", sha256_hex(&digests.join("\n")))
    };
    let hash_source = identifier_hash(&source_id_strings);
    let hash_db = identifier_hash(&found_id_strings);
    checks.push(check_json(
        "sample_identifier_hash",
        hash_source == hash_db,
        Value::String(hash_source.clone()),
        Value::String(hash_db.clone()),
        "equal",
    ));

    let status = if checks
        .iter()
        .all(|c| c.get("status").and_then(|v| v.as_str()) == Some("pass"))
    {
        "pass"
    } else {
        "fail"
    }
    .to_string();

    let report = serde_json::json!({
        "report_version": 1,
        "import_id": import_id.to_string(),
        "generated_at": format_ts(Utc::now()),
        "dry_run": job.dry_run,
        "dry_run_id": job.dry_run_id.map(|u| u.to_string()),
        "status": status,
        "checks": checks,
        "source": {
            "files": files.iter().map(|f| serde_json::json!({
                "file_index": f.file_index,
                "file_name": f.file_name,
                "size_bytes": f.size_bytes,
                "sha256": f.sha256,
                "bytes_read": f.size_bytes,
                "rows_read": f.rows_read,
            })).collect::<Vec<_>>(),
            "rows_read": job.rows_read,
            "bytes_read": job.total_bytes,
        },
        "open_engage": {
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
        },
        "accounting": {
            "rows_balanced": job.rows_read == accounted,
            "events_balanced": job.rows_ok + job.rows_skipped == job.events_ingested + job.events_duplicate + job.events_filtered,
            "per_file": per_file_report,
        },
        "expected": {
            "rows": expected.and_then(|e| e.rows),
            "profiles": expected.and_then(|e| e.profiles),
            "events": expected.and_then(|e| e.events),
        },
        "sample": {
            "size_requested": mapping.sample_size(),
            "rows_checked": sample_rows.len(),
            "rows_found": found_rows,
            "missing": missing,
            "identifier_hash_source": hash_source,
            "identifier_hash_db": hash_db,
            "db_extra_identifiers": 0,
            "diffs": diffs,
        },
        "sql_queries": [
            format!("SELECT import_id, state, rows_read, rows_ok, rows_skipped, rows_errored, events_ingested, events_duplicate, parity_status FROM app.import_jobs WHERE import_id = '{import_id}';")
        ],
    });
    Ok((report, status))
}

fn check_json(
    name: &str,
    pass: bool,
    source_value: Value,
    oe_value: Value,
    threshold: &str,
) -> Value {
    serde_json::json!({
        "name": name,
        "status": if pass { "pass" } else { "fail" },
        "source_value": source_value,
        "open_engage_value": oe_value,
        "threshold": threshold,
    })
}

async fn sample_identifiers(
    _pool: &PgPool,
    _runtime: &ImportRuntime,
    mapping: &Mapping,
    ctx: &IdentityCtx<'_>,
    file: &ImportFile,
    byte_offset: i64,
    row_number: i64,
) -> Result<Vec<RawIdentifier>, String> {
    let is_csv = mapping.dsl.source.format == "csv";
    let headers = if is_csv {
        read_csv_headers(Path::new(&file.storage_path), mapping).map_err(|e| e.detail.clone())?
    } else {
        Vec::new()
    };
    let mut scanner = RecordScanner::open(Path::new(&file.storage_path), byte_offset.max(0) as u64)
        .map_err(|e| e.to_string())?;
    let rec = scanner
        .next_record(is_csv, mapping.max_row_bytes())
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "sample record missing".to_string())?;
    let (_decoded, row_value) = decode_row(mapping, &headers, &rec.bytes).map_err(|e| e.message)?;
    let vars = RowVars {
        file_index: i64::from(file.file_index),
        file_name: file.file_name.clone(),
        file_sha256: file.sha256.clone(),
        row_number,
        byte_offset,
        item_index: None,
    };
    map_identifiers(mapping, &row_value, &vars, ctx).map_err(|e| e.message)
}

/// Recompute parity for a completed real run, persist report/status, audit
/// `import.parity_failed` on failure. Used by GET /report (MIG-005).
pub async fn recompute_and_store_parity(
    pool: &PgPool,
    runtime: &ImportRuntime,
    import_id: Uuid,
) -> Result<Value, ImportError> {
    let job = db::get_job(pool, import_id)
        .await?
        .ok_or_else(|| ImportError::new(404, "import_not_found", "import not found"))?;
    let mapping = mapping_from_value(job.mapping.clone())
        .map_err(|_| ImportError::new(500, "internal_error", "stored mapping invalid"))?;
    let (report, status) = compute_parity(pool, runtime, import_id, &mapping).await?;
    {
        let mut conn = pool.acquire().await?;
        let mut tx = conn.begin().await?;
        db::update_parity_report(&mut tx, import_id, &status, &report).await?;
        if status == "fail" {
            let _ = db::insert_audit(
                &mut tx,
                "import.parity_failed",
                "system",
                Some("import-worker"),
                Some("import"),
                Some(&import_id.to_string()),
                &serde_json::json!({"import_id": import_id.to_string(), "checks": report.get("checks")}),
            )
            .await;
        }
        tx.commit().await?;
    }
    Ok(report)
}
