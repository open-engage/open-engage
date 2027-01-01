use chrono::Utc;
use serde_json::Value;
use sqlx::{Acquire, PgPool};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use uuid::Uuid;

use open_engage_contracts::Config;
use open_engage_storage::imports as db;
use open_engage_storage::imports::{ImportFile, ImportJob};

use super::batch::flush_batch;
use super::checkpoint::{BatchItem, FlushOutcome, Prepared, RunState};
use super::mapping::validate::from_top_keys;
use super::*;

// ---------------------------------------------------------------------------
// Worker tick: claim import.batch, process batches, checkpoint per batch
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub enum TickOutcome {
    Idle,
    Completed(Uuid),
    Failed(Uuid),
    Paused(Uuid),
    BatchLimit(Uuid),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImportQueueRuntime {
    Legacy,
    Durable,
}

pub async fn tick(pool: &PgPool, cfg: &Config) -> Result<TickOutcome, ImportError> {
    tick_with_mode(pool, cfg, ImportQueueRuntime::Legacy).await
}

pub async fn tick_with_mode(
    pool: &PgPool,
    cfg: &Config,
    queue_runtime: ImportQueueRuntime,
) -> Result<TickOutcome, ImportError> {
    let runtime = ImportRuntime::from_config(pool, cfg).await;
    match queue_runtime {
        ImportQueueRuntime::Legacy => tick_inner(pool, &runtime, None).await,
        ImportQueueRuntime::Durable => tick_durable(pool, &runtime).await,
    }
}

pub async fn tick_with_runtime(
    pool: &PgPool,
    runtime: &ImportRuntime,
) -> Result<TickOutcome, ImportError> {
    tick_inner(pool, runtime, None).await
}

async fn tick_durable(
    pool: &PgPool,
    runtime: &ImportRuntime,
) -> Result<TickOutcome, ImportError> {
    let adapter = open_engage_storage::queue_adapters::ImportQueueAdapter::new(
        open_engage_storage::queue_adapters::ImportQueueAdapter::default_config(),
    )?;
    adapter.bridge_legacy_rows(pool).await?;
    adapter.reclaim_expired(pool).await?;
    let Some(claimed) = adapter.claim_job(pool).await? else {
        return Ok(TickOutcome::Idle);
    };
    process_claimed(pool, runtime, &claimed, None).await
}

pub(super) async fn tick_inner(
    pool: &PgPool,
    runtime: &ImportRuntime,
    max_batches: Option<usize>,
) -> Result<TickOutcome, ImportError> {
    let Some(claimed) = db::claim_import_job(pool).await? else {
        return Ok(TickOutcome::Idle);
    };
    process_claimed(pool, runtime, &claimed, max_batches).await
}

async fn process_claimed(
    pool: &PgPool,
    runtime: &ImportRuntime,
    claimed: &db::ClaimedJob,
    max_batches: Option<usize>,
) -> Result<TickOutcome, ImportError> {
    let import_id: Uuid = claimed
        .payload
        .get("import_id")
        .and_then(|v| v.as_str())
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| {
            ImportError::new(500, "internal_error", "queue payload missing import_id")
        })?;

    // Transition pending -> running (+audit) or observe terminal/paused.
    {
        let mut conn = pool.acquire().await?;
        let mut tx = conn.begin().await?;
        let job = db::get_job_conn(&mut tx, import_id).await?;
        let Some(job) = job else {
            tx.rollback().await?;
            db::complete_queue_job(
                pool,
                claimed.job_id,
                claimed.lease_id,
                &serde_json::json!({"outcome":"missing"}),
            )
            .await?;
            return Ok(TickOutcome::Idle);
        };
        match job.state.as_str() {
            "pending" => {
                db::mark_running(&mut tx, import_id).await?;
                let _ = db::insert_audit(
                    &mut tx,
                    "import.started",
                    "system",
                    Some("import-worker"),
                    Some("import"),
                    Some(&import_id.to_string()),
                    &serde_json::json!({"import_id": import_id.to_string(), "attempt": claimed.attempt}),
                )
                .await;
                tx.commit().await?;
            }
            "running" => {
                db::touch_attempt(&mut tx, import_id).await?;
                tx.commit().await?;
            }
            other => {
                tx.rollback().await?;
                db::complete_queue_job(
                    pool,
                    claimed.job_id,
                    claimed.lease_id,
                    &serde_json::json!({"outcome": other}),
                )
                .await?;
                return Ok(TickOutcome::Paused(import_id));
            }
        }
    }

    let job = db::get_job(pool, import_id)
        .await?
        .ok_or_else(|| ImportError::new(500, "internal_error", "job vanished"))?;
    let files = db::get_files(pool, import_id).await?;
    // Checksum re-verification before reading (03 §6.7).
    for f in &files {
        let actual = sha256_file(Path::new(&f.storage_path))
            .map_err(|e| ImportError::new(500, "internal_error", &e.to_string()))?;
        if actual != f.sha256 {
            let last = serde_json::json!({
                "code": "import_file_checksum_mismatch",
                "message": "file bytes changed after upload",
                "file_index": f.file_index,
            });
            fail_job_with_audit(pool, import_id, &last).await?;
            db::fail_queue_job(
                pool,
                claimed.job_id,
                claimed.lease_id,
                "import_file_checksum_mismatch",
            )
            .await?;
            return Ok(TickOutcome::Failed(import_id));
        }
    }
    let mapping = mapping_from_value(job.mapping.clone()).map_err(|errs| ImportError {
        status: 500,
        code: "internal_error".to_string(),
        detail: format!("stored mapping invalid: {:?}", errs.first()),
        errors: Vec::new(),
    })?;
    let opts = resolve_options(&job.options).unwrap_or(ResolvedOptions {
        dry_run: job.dry_run,
        dry_run_id: job.dry_run_id,
        allow_errors: false,
        backfill: job.backfill,
        suppress_triggers: job.suppress_triggers,
        sample_rows: DEFAULT_SAMPLE_ROWS,
        max_rows: None,
    });
    match process_job(
        pool,
        runtime,
        claimed,
        &job,
        &files,
        &mapping,
        &opts,
        max_batches,
    )
    .await
    {
        Ok(outcome) => Ok(outcome),
        Err(e) => {
            let last = serde_json::json!({"code": e.code, "message": e.detail});
            let _ = fail_job_with_audit(pool, import_id, &last).await;
            db::fail_queue_job(pool, claimed.job_id, claimed.lease_id, &e.code).await?;
            Err(e)
        }
    }
}

async fn fail_job_with_audit(
    pool: &PgPool,
    import_id: Uuid,
    last_error: &Value,
) -> Result<(), ImportError> {
    let mut conn = pool.acquire().await?;
    let mut tx = conn.begin().await?;
    db::fail_job(&mut tx, import_id, last_error).await?;
    let _ = db::insert_audit(
        &mut tx,
        "import.failed",
        "system",
        Some("import-worker"),
        Some("import"),
        Some(&import_id.to_string()),
        &serde_json::json!({"import_id": import_id.to_string(), "last_error": last_error}),
    )
    .await;
    tx.commit().await?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn process_job(
    pool: &PgPool,
    runtime: &ImportRuntime,
    claimed: &db::ClaimedJob,
    job: &ImportJob,
    files: &[ImportFile],
    mapping: &Mapping,
    opts: &ResolvedOptions,
    max_batches: Option<usize>,
) -> Result<TickOutcome, ImportError> {
    let import_id = job.import_id;
    let dry = job.dry_run;
    let blocked = {
        let mut conn = pool.acquire().await?;
        db::blocked_values(&mut conn).await
    };
    let ctx = IdentityCtx {
        keys: &runtime.keys,
        blocked: &blocked,
    };
    let redactor = Redactor::build(mapping);
    let mut state = RunState::default();
    let mut batches_done: usize = 0;
    let mut sample_read_total: i64 = 0;
    let started_at = Utc::now();
    let mut warnings: Vec<String> = Vec::new();
    let mut path_null_tracker: HashMap<String, bool> = HashMap::new();

    'files: for file in files {
        let is_csv = job.source_type == "csv";
        let headers: Vec<String> = if is_csv {
            read_csv_headers(Path::new(&file.storage_path), mapping)?
        } else {
            Vec::new()
        };
        let start_offset: u64 = if dry {
            0
        } else {
            file.byte_offset.max(0) as u64
        };
        let start_row: i64 = if dry { 0 } else { file.row_number };
        let mut scanner = RecordScanner::open(Path::new(&file.storage_path), start_offset)
            .map_err(|e| ImportError::new(500, "internal_error", &e.to_string()))?;
        if is_csv && start_offset == 0 {
            let csv_cfg = mapping.dsl.source.csv.clone().unwrap_or_default();
            for _ in 0..csv_cfg.skip_rows() {
                let _ = scanner
                    .next_record(false, 1 << 20)
                    .map_err(|e| ImportError::new(500, "internal_error", &e.to_string()))?;
            }
            if csv_cfg.header() {
                let _ = scanner
                    .next_record(true, mapping.max_row_bytes())
                    .map_err(|e| ImportError::new(500, "internal_error", &e.to_string()))?;
            }
        }
        let mut row_number = start_row;
        let mut prev_offset = start_offset;
        let mut last_record_end = start_offset;
        let mut items: Vec<BatchItem> = Vec::new();
        let mut file_exhausted = false;

        loop {
            if dry && sample_read_total >= opts.sample_rows {
                break;
            }
            let Some(rec) = scanner
                .next_record(is_csv, mapping.max_row_bytes())
                .map_err(|e| ImportError::new(500, "internal_error", &e.to_string()))?
            else {
                file_exhausted = true;
                break;
            };
            if !is_csv && rec.bytes.is_empty() {
                // Blank NDJSON line: skipped, not counted (when enabled).
                let skip_blank = mapping
                    .dsl
                    .source
                    .ndjson
                    .as_ref()
                    .and_then(|n| n.skip_blank_lines)
                    .unwrap_or(true);
                if skip_blank {
                    continue;
                }
            }
            row_number += 1;
            if dry {
                sample_read_total += 1;
            }
            let vars = RowVars {
                file_index: i64::from(file.file_index),
                file_name: file.file_name.clone(),
                file_sha256: file.sha256.clone(),
                row_number,
                byte_offset: rec.start as i64,
                item_index: None,
            };
            last_record_end = rec.end;
            let (prepared, decoded, raw_lossy) = if rec.oversize {
                (
                    Prepared::Err(RowErr::new(
                        "import_row_too_large",
                        "$",
                        "record exceeds size limit",
                    )),
                    None,
                    Some(rec.bytes.clone()),
                )
            } else {
                match decode_row(mapping, &headers, &rec.bytes) {
                    Err(e) => (Prepared::Err(e), None, Some(rec.bytes.clone())),
                    Ok((decoded_row, row_value)) => {
                        register_path_nulls(&row_value, mapping, &mut path_null_tracker);
                        let prepared = match map_row(
                            mapping,
                            &row_value,
                            &vars,
                            &ctx,
                            import_id,
                            Utc::now(),
                            runtime.retention_days,
                        ) {
                            Ok(out) => Prepared::Ok(Box::new(out)),
                            Err(e) => Prepared::Err(e),
                        };
                        (prepared, Some(decoded_row), None)
                    }
                }
            };
            items.push(BatchItem {
                prepared,
                vars,
                decoded,
                raw_lossy,
            });
            if items.len() >= mapping.rows_per_batch() {
                let done = false;
                let take = std::mem::take(&mut items);
                let outcome = flush_batch(
                    pool,
                    runtime,
                    claimed,
                    job,
                    mapping,
                    &ctx,
                    &redactor,
                    &headers,
                    file,
                    take,
                    rec.end,
                    done,
                    prev_offset,
                    &mut state,
                )
                .await?;
                prev_offset = rec.end;
                batches_done += 1;
                match outcome {
                    FlushOutcome::Committed => {}
                    FlushOutcome::Paused => {
                        return paused_outcome(pool, claimed, import_id).await;
                    }
                    FlushOutcome::FailJob(last) => {
                        fail_job_with_audit(pool, import_id, &last).await?;
                        db::fail_queue_job(
                            pool,
                            claimed.job_id,
                            claimed.lease_id,
                            "import_row_error_fail",
                        )
                        .await?;
                        return Ok(TickOutcome::Failed(import_id));
                    }
                    FlushOutcome::DryPassedFalse => {
                        break 'files;
                    }
                }
                if let Some(limit) = max_batches {
                    if batches_done >= limit {
                        db::complete_queue_job(
                            pool,
                            claimed.job_id,
                            claimed.lease_id,
                            &serde_json::json!({"outcome": "batch_limit"}),
                        )
                        .await?;
                        return Ok(TickOutcome::BatchLimit(import_id));
                    }
                }
            }
        }

        // Final flush for this file (also marks completed on EOF). Also
        // flushes the partial sample when the dry-run cap stopped the loop.
        let take = std::mem::take(&mut items);
        let final_offset: u64 = if file_exhausted && !dry {
            file.size_bytes.max(0) as u64
        } else {
            last_record_end
        };
        if !take.is_empty() || (file_exhausted && !dry) {
            let outcome = flush_batch(
                pool,
                runtime,
                claimed,
                job,
                mapping,
                &ctx,
                &redactor,
                &headers,
                file,
                take,
                final_offset,
                file_exhausted && !dry,
                prev_offset,
                &mut state,
            )
            .await?;
            batches_done += 1;
            match outcome {
                FlushOutcome::Committed => {}
                FlushOutcome::Paused => {
                    return paused_outcome(pool, claimed, import_id).await;
                }
                FlushOutcome::FailJob(last) => {
                    fail_job_with_audit(pool, import_id, &last).await?;
                    db::fail_queue_job(
                        pool,
                        claimed.job_id,
                        claimed.lease_id,
                        "import_row_error_fail",
                    )
                    .await?;
                    return Ok(TickOutcome::Failed(import_id));
                }
                FlushOutcome::DryPassedFalse => break 'files,
            }
        }
        if dry && sample_read_total >= opts.sample_rows {
            break;
        }
    }

    // Warnings: paths null for every sampled row (dry-run); unmapped CSV columns.
    for (path, seen_nonnull) in &path_null_tracker {
        if !*seen_nonnull {
            warnings.push(format!(
                "path '{path}' resolved to null for all sampled rows"
            ));
        }
    }
    if job.source_type == "csv" {
        if let Ok(headers) = read_csv_headers(Path::new(&files[0].storage_path), mapping) {
            let referenced = referenced_top_keys(mapping);
            let has_spread = mapping
                .dsl
                .profile
                .as_ref()
                .and_then(|p| p.attributes_from.as_ref())
                .is_some_and(|l| l.iter().any(|i| i.from == Value::String("$".into())));
            if !has_spread {
                for h in &headers {
                    if !referenced.contains(h) {
                        warnings.push(format!("column '{h}' is not mapped"));
                    }
                }
            }
        }
    }

    if dry {
        let passed = !state.dry_failed;
        let fresh = db::get_job(pool, import_id)
            .await?
            .unwrap_or_else(|| job.clone());
        let elapsed = (Utc::now() - started_at).num_milliseconds().max(1) as f64 / 1000.0;
        let rps_sampled = if fresh.rows_read > 0 {
            (fresh.rows_read as f64 / elapsed).round() as i64
        } else {
            0
        };
        let expected_rows = mapping
            .dsl
            .parity
            .as_ref()
            .and_then(|p| p.expected.as_ref())
            .and_then(|e| e.rows);
        let (total_rows, total_rows_source) = match expected_rows {
            Some(r) => (r, "expected"),
            None => {
                let est = if fresh.rows_read > 0 && fresh.bytes_processed > 0 {
                    (job.total_bytes as f64
                        / (fresh.bytes_processed as f64 / fresh.rows_read as f64))
                        .floor() as i64
                } else {
                    fresh.rows_read
                };
                (est, "estimated")
            }
        };
        let sample_errors = db::list_all_errors(pool, import_id, None, 50).await?;
        // Fresh warnings replace any previous (dry-run is single-pass).
        let warnings_value: Vec<Value> =
            warnings.iter().map(|w| Value::String(w.clone())).collect();
        let report = serde_json::json!({
            "report_version": 1,
            "import_id": import_id.to_string(),
            "generated_at": format_ts(Utc::now()),
            "dry_run": true,
            "sampled": true,
            "sample_limit": opts.sample_rows,
            "dry_run_id": Value::Null,
            "status": if passed { "passed" } else { "failed" },
            "dry_run_passed": passed,
            "rows_read": fresh.rows_read,
            "rows_ok": fresh.rows_ok,
            "rows_skipped": fresh.rows_skipped,
            "rows_errored": fresh.rows_errored,
            "events_filtered": fresh.events_filtered,
            "profiles_created": fresh.profiles_created,
            "profiles_matched": fresh.profiles_matched,
            "profiles_merged": fresh.profiles_merged,
            "profiles_quarantined": fresh.profiles_quarantined,
            "events_ingested": fresh.events_ingested,
            "events_duplicate": fresh.events_duplicate,
            "estimate": {
                "total_rows": total_rows,
                "total_rows_source": total_rows_source,
                "total_bytes": job.total_bytes,
                "rows_per_second_sampled": rps_sampled,
                "estimated_seconds": if rps_sampled > 0 { total_rows as f64 / rps_sampled as f64 } else { 0.0 },
            },
            "warnings": warnings_value.clone(),
            "sample_errors": sample_errors.iter().map(error_json).collect::<Vec<_>>(),
            "error_summary": {"total": fresh.rows_errored, "by_code": fresh.errors_by_code},
        });
        {
            let mut conn = pool.acquire().await?;
            let mut tx = conn.begin().await?;
            db::finish_job(
                &mut tx,
                import_id,
                Some(passed),
                None,
                Some(&report),
                &Value::Array(warnings_value),
                None,
            )
            .await?;
            let _ = db::insert_audit(
                &mut tx,
                "import.dry_run_completed",
                "system",
                Some("import-worker"),
                Some("import"),
                Some(&import_id.to_string()),
                &serde_json::json!({"import_id": import_id.to_string(), "dry_run_passed": passed}),
            )
            .await;
            tx.commit().await?;
        }
        db::complete_queue_job(
            pool,
            claimed.job_id,
            claimed.lease_id,
            &serde_json::json!({"outcome":"completed"}),
        )
        .await?;
        return Ok(TickOutcome::Completed(import_id));
    }

    // Real run: parity then finish.
    let (report, status) = compute_parity(pool, runtime, import_id, mapping).await?;
    {
        let fresh = db::get_job(pool, import_id).await?;
        let warnings_value = fresh
            .as_ref()
            .map(|j| j.warnings.clone())
            .unwrap_or_else(|| Value::Array(vec![]));
        let mut conn = pool.acquire().await?;
        let mut tx = conn.begin().await?;
        db::finish_job(
            &mut tx,
            import_id,
            None,
            Some(&status),
            Some(&report),
            &warnings_value,
            None,
        )
        .await?;
        let _ = db::insert_audit(
            &mut tx,
            "import.completed",
            "system",
            Some("import-worker"),
            Some("import"),
            Some(&import_id.to_string()),
            &serde_json::json!({"import_id": import_id.to_string(), "parity_status": status}),
        )
        .await;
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
    db::complete_queue_job(
        pool,
        claimed.job_id,
        claimed.lease_id,
        &serde_json::json!({"outcome":"completed"}),
    )
    .await?;
    Ok(TickOutcome::Completed(import_id))
}

fn register_path_nulls(row: &Value, m: &Mapping, tracker: &mut HashMap<String, bool>) {
    let mut paths: Vec<String> = Vec::new();
    if let Some(p) = &m.dsl.profile {
        if let Some(ids) = &p.identifiers {
            for id in ids {
                match &id.from {
                    Value::String(s) => paths.push(s.clone()),
                    Value::Array(a) => {
                        for v in a {
                            if let Some(s) = v.as_str() {
                                paths.push(s.to_string());
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
    }
    for p in paths {
        if p.starts_with("$__") {
            continue;
        }
        if let Ok(expr) = parse_path(&p) {
            let v = resolve_path(&expr, row, &RowVars::default());
            let entry = tracker.entry(p).or_insert(false);
            if !v.is_null() {
                *entry = true;
            }
        }
    }
}

fn referenced_top_keys(m: &Mapping) -> HashSet<String> {
    let mut out: HashSet<String> = HashSet::new();
    let add_from = |from: &Value, out: &mut HashSet<String>| {
        for k in from_top_keys(from) {
            out.insert(k);
        }
    };
    if let Some(p) = &m.dsl.profile {
        if let Some(ids) = &p.identifiers {
            for id in ids {
                add_from(&id.from, &mut out);
            }
        }
        if let Some(attrs) = &p.attributes {
            for spec in attrs.values() {
                if let Some(f) = &spec.from {
                    add_from(f, &mut out);
                }
            }
        }
    }
    if let Some(e) = &m.dsl.events {
        for from in [
            e.name.as_ref().and_then(|n| n.from.as_ref()),
            e.occurred_at.as_ref().and_then(|o| o.from.as_ref()),
            e.properties
                .as_ref()
                .and_then(|p| p.map.as_ref())
                .map(|_| &Value::Null),
        ]
        .into_iter()
        .flatten()
        {
            add_from(from, &mut out);
        }
        if let Some(props) = &e.properties {
            if let Some(map) = &props.map {
                for spec in map.values() {
                    if let Some(f) = &spec.from {
                        add_from(f, &mut out);
                    }
                }
            }
        }
    }
    out
}

async fn paused_outcome(
    pool: &PgPool,
    claimed: &db::ClaimedJob,
    import_id: Uuid,
) -> Result<TickOutcome, ImportError> {
    let state = db::get_job(pool, import_id)
        .await?
        .map(|j| j.state)
        .unwrap_or_else(|| "paused".into());
    db::complete_queue_job(
        pool,
        claimed.job_id,
        claimed.lease_id,
        &serde_json::json!({"outcome": state}),
    )
    .await?;
    Ok(TickOutcome::Paused(import_id))
}
