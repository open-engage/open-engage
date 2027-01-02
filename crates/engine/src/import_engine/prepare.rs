use chrono::Utc;
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{Acquire, PgPool};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use uuid::Uuid;

use open_engage_contracts::Config;
use open_engage_storage::imports as db;
use open_engage_storage::imports::ImportJob;

use super::mapping::prob;
use super::*;
use crate::identity::IdentityKeys;

// ---------------------------------------------------------------------------
// Options + create_import (POST /v1/imports core)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct ResolvedOptions {
    pub dry_run: bool,
    pub dry_run_id: Option<Uuid>,
    pub allow_errors: bool,
    pub backfill: bool,
    pub suppress_triggers: bool,
    pub sample_rows: i64,
    pub max_rows: Option<i64>,
}

pub fn resolve_options(raw: &Value) -> Result<ResolvedOptions, ImportError> {
    let obj = raw.as_object().ok_or_else(|| {
        ImportError::problem(
            422,
            "invalid_payload",
            "options",
            "options must be a JSON object",
        )
    })?;
    const KNOWN: &[&str] = &[
        "dry_run",
        "dry_run_id",
        "allow_errors",
        "backfill",
        "suppress_triggers",
        "sample_rows",
        "max_rows",
    ];
    for k in obj.keys() {
        if !KNOWN.contains(&k.as_str()) {
            return Err(ImportError::problem(
                422,
                "import_options_unknown_field",
                &format!("options.{k}"),
                "unknown option",
            ));
        }
    }
    let get_bool = |k: &str, default: bool| -> Result<bool, ImportError> {
        match obj.get(k) {
            None | Some(Value::Null) => Ok(default),
            Some(Value::Bool(b)) => Ok(*b),
            _ => Err(ImportError::problem(
                422,
                "import_options_invalid_value",
                &format!("options.{k}"),
                "option must be a boolean",
            )),
        }
    };
    let dry_run = get_bool("dry_run", true)?;
    let allow_errors = get_bool("allow_errors", false)?;
    let backfill = get_bool("backfill", true)?;
    let suppress = get_bool("suppress_triggers", true)?;
    if backfill && !suppress {
        return Err(ImportError::problem(
            422,
            "import_options_conflict",
            "options.suppress_triggers",
            "backfill=true requires suppress_triggers=true",
        ));
    }
    let dry_run_id = match obj.get("dry_run_id") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.parse::<Uuid>().map_err(|_| {
            ImportError::problem(
                422,
                "import_options_invalid_value",
                "options.dry_run_id",
                "dry_run_id must be a UUID",
            )
        })?),
        _ => {
            return Err(ImportError::problem(
                422,
                "import_options_invalid_value",
                "options.dry_run_id",
                "dry_run_id must be a UUID string",
            ));
        }
    };
    let sample_rows = match obj.get("sample_rows") {
        None | Some(Value::Null) => DEFAULT_SAMPLE_ROWS,
        // 0 selects a full-batch dry run (no sampling cap).
        Some(v) => match v.as_i64() {
            Some(0) => i64::MAX,
            Some(n) if (1..=MAX_SAMPLE_ROWS).contains(&n) => n,
            _ => {
                return Err(ImportError::problem(
                    422,
                    "import_options_invalid_value",
                    "options.sample_rows",
                    "sample_rows must be 0 (full batch) or 1..10000",
                ));
            }
        },
    };
    let max_rows = match obj.get("max_rows") {
        None | Some(Value::Null) => None,
        Some(v) => Some(v.as_i64().filter(|n| *n >= 1).ok_or_else(|| {
            ImportError::problem(
                422,
                "import_options_invalid_value",
                "options.max_rows",
                "max_rows must be >= 1",
            )
        })?),
    };
    Ok(ResolvedOptions {
        dry_run,
        dry_run_id,
        allow_errors,
        backfill,
        suppress_triggers: suppress,
        sample_rows,
        max_rows,
    })
}

fn canonical_json(value: &Value) -> String {
    match value {
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            let parts: Vec<String> = keys
                .iter()
                .map(|k| {
                    format!(
                        "{}:{}",
                        serde_json::to_string(k.as_str()).unwrap_or_default(),
                        canonical_json(&map[*k])
                    )
                })
                .collect();
            format!("{{{}}}", parts.join(","))
        }
        Value::Array(items) => format!(
            "[{}]",
            items
                .iter()
                .map(canonical_json)
                .collect::<Vec<_>>()
                .join(",")
        ),
        other => other.to_string(),
    }
}

fn canonical_mapping_sha(mapping_json: &Value) -> String {
    hex::encode(Sha256::digest(canonical_json(mapping_json).as_bytes()))
}

pub fn compute_fingerprint(
    mapping_sha256: &str,
    opts: &ResolvedOptions,
    files: &[(String, i64, String)],
) -> String {
    let mut lines: Vec<String> = vec![
        "v1".to_string(),
        format!("mapping_sha256={mapping_sha256}"),
        format!("suppress_triggers={}", opts.suppress_triggers),
        format!("backfill={}", opts.backfill),
    ];
    for (i, (name, size, sha)) in files.iter().enumerate() {
        lines.push(format!("file[{i}]:name={name};size={size};sha256={sha}"));
    }
    let joined = lines.join("\n") + "\n";
    format!("sha256:{}", hex::encode(Sha256::digest(joined.as_bytes())))
}

#[derive(Debug, Clone)]
pub struct StagedFile {
    pub file_name: String,
    pub size_bytes: i64,
    pub sha256: String,
    pub staging_path: PathBuf,
    pub declared_sha256: Option<String>,
    /// SHA-256 of the upload exactly as sent (before gzip decoding).
    pub raw_sha256: Option<String>,
    /// Reused dry-run files are copied into the new job, never moved.
    pub copy_only: bool,
}

#[derive(Debug, Clone)]
pub struct CreateImportInput {
    pub mapping_bytes: Vec<u8>,
    pub options: Value,
    pub files: Vec<StagedFile>,
    pub idempotency_key: Option<String>,
    pub created_by: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ImportRuntime {
    pub import_dir: PathBuf,
    pub keys: IdentityKeys,
    pub retention_days: i64,
    pub dry_run_validity_hours: i64,
    pub max_concurrent: i64,
}

impl ImportRuntime {
    pub async fn from_config(pool: &PgPool, cfg: &Config) -> Result<Self, ImportError> {
        let import_dir = std::env::var("OPENENGAGE_IMPORT_DIR")
            .ok()
            .filter(|s| !s.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(&cfg.export_dir).join("imports"));
        let retention_days = open_engage_storage::retention::raw_event_retention_days(pool)
            .await
            .map_err(ImportError::from)?;
        let dry_run_validity_hours = std::env::var("OPENENGAGE_IMPORT_VALIDITY_HOURS")
            .ok()
            .and_then(|v| v.parse::<i64>().ok())
            .unwrap_or(24)
            .clamp(1, 168);
        let max_concurrent = std::env::var("OPENENGAGE_IMPORT_MAX_CONCURRENT_IMPORTS")
            .ok()
            .and_then(|v| v.parse::<i64>().ok())
            .unwrap_or(MAX_CONCURRENT_IMPORTS)
            .clamp(1, 10);
        Ok(ImportRuntime {
            import_dir,
            keys: IdentityKeys {
                pii_hash_key: cfg.pii_hash_key.clone(),
                master_key: cfg.master_key.clone(),
                kdl: crate::security::kdl_pool(pool, cfg).await.map_err(|_| {
                    ImportError::new(503, "kdl_unavailable", "key-destruction ledger unavailable")
                })?,
            },
            retention_days,
            dry_run_validity_hours,
            max_concurrent,
        })
    }
}

fn fsync_dir(path: &Path) {
    if let Ok(d) = std::fs::File::open(path) {
        let _ = d.sync_all();
    }
}

/// Create an import job + files + `import.batch` queue row in one tx.
/// Staged files are moved under `<import_dir>/<import_id>/` before commit.
pub async fn create_import(
    pool: &PgPool,
    runtime: &ImportRuntime,
    input: CreateImportInput,
) -> Result<ImportJob, ImportError> {
    if input.mapping_bytes.len() > MAX_MAPPING_BYTES {
        return Err(ImportError::problem(
            413,
            "payload_too_large",
            "mapping",
            "mapping exceeds 1 MiB",
        ));
    }
    if input.files.is_empty() {
        return Err(ImportError::problem(
            422,
            "invalid_payload",
            "file",
            "at least one file part is required",
        )
        .with_errors(vec![prob("file", "import_files_required", "no file part")]));
    }
    if input.files.len() > MAX_FILES_PER_JOB {
        return Err(
            ImportError::problem(422, "invalid_payload", "file", "too many files").with_errors(
                vec![prob("file", "import_too_many_files", "more than 20 files")],
            ),
        );
    }
    let mut total: i64 = 0;
    let mut seen_sha: HashSet<String> = HashSet::new();
    for f in &input.files {
        if f.size_bytes > MAX_FILE_BYTES {
            return Err(ImportError::problem(
                413,
                "payload_too_large",
                "file",
                "file exceeds max_file_bytes",
            )
            .with_errors(vec![prob(
                "file",
                "import_file_too_large",
                "file too large",
            )]));
        }
        total += f.size_bytes;
        if total > MAX_TOTAL_BYTES_PER_JOB {
            return Err(ImportError::problem(
                413,
                "payload_too_large",
                "file",
                "total size exceeds max_total_bytes_per_job",
            )
            .with_errors(vec![prob(
                "file",
                "import_total_size_exceeded",
                "total too large",
            )]));
        }
        if !seen_sha.insert(f.sha256.clone()) {
            return Err(ImportError::problem(
                422,
                "invalid_payload",
                "file",
                "duplicate file content in one job",
            )
            .with_errors(vec![prob(
                "file",
                "import_duplicate_file",
                "same SHA-256 twice",
            )]));
        }
        if let Some(declared) = &f.declared_sha256 {
            // Declared checksums may cover the decoded staging bytes or the
            // upload exactly as sent (the common case for .gz files).
            let declared_matches = declared.to_lowercase() == f.sha256.to_lowercase()
                || f.raw_sha256
                    .as_deref()
                    .is_some_and(|raw| declared.to_lowercase() == raw.to_lowercase());
            if !declared_matches {
                return Err(ImportError::problem(
                    422,
                    "invalid_payload",
                    "file",
                    "declared SHA-256 does not match content",
                )
                .with_errors(vec![prob(
                    "file",
                    "import_checksum_mismatch",
                    "checksum mismatch",
                )]));
            }
        }
    }
    let mut opts = resolve_options(&input.options)?;
    let (mapping_json, _mapping) =
        parse_and_validate_mapping(&input.mapping_bytes).map_err(|errs| ImportError {
            status: 422,
            code: "invalid_payload".to_string(),
            detail: "mapping validation failed".to_string(),
            errors: errs,
        })?;
    let mapping_sha256 = hex::encode(Sha256::digest(&input.mapping_bytes));
    // Real runs linked to a dry run reuse the dry run's policy options when
    // the request omits them, and match on the canonical (parsed) mapping so
    // a YAML dry run can be re-run from its stored JSON mapping.
    let mut canonical_dry_run_match = false;
    let mut dry_run_sampled = false;
    if !opts.dry_run {
        if let Some(drid) = opts.dry_run_id {
            if let Ok(Some(dry_job)) = db::get_job(pool, drid).await {
                let raw_opts = input.options.as_object();
                let lacks = |key: &str| {
                    raw_opts
                        .map(|o| !o.contains_key(key) || o[key].is_null())
                        .unwrap_or(true)
                };
                if lacks("backfill") {
                    opts.backfill = dry_job.backfill;
                }
                if lacks("suppress_triggers") {
                    opts.suppress_triggers = dry_job.suppress_triggers;
                }
                if dry_job.dry_run && dry_job.state == "completed" {
                    let dry_files: Vec<(String, i64, String)> = db::get_files(pool, drid)
                        .await
                        .unwrap_or_default()
                        .iter()
                        .map(|f| {
                            (
                                sanitize_file_name(&f.file_name),
                                f.size_bytes,
                                f.sha256.clone(),
                            )
                        })
                        .collect();
                    let current_files: Vec<(String, i64, String)> = input
                        .files
                        .iter()
                        .map(|f| {
                            (
                                sanitize_file_name(&f.file_name),
                                f.size_bytes,
                                f.sha256.clone(),
                            )
                        })
                        .collect();
                    let dry_fp = compute_fingerprint(
                        &canonical_mapping_sha(&dry_job.mapping),
                        &opts,
                        &dry_files,
                    );
                    let current_fp = compute_fingerprint(
                        &canonical_mapping_sha(&mapping_json),
                        &opts,
                        &current_files,
                    );
                    canonical_dry_run_match = dry_fp == current_fp;
                    let sample_opt = dry_job.options.get("sample_rows").and_then(Value::as_i64);
                    dry_run_sampled = match sample_opt {
                        Some(0) => false,
                        Some(n) if n > 0 => dry_job.rows_read >= n,
                        _ => dry_job.rows_read >= DEFAULT_SAMPLE_ROWS,
                    };
                }
            }
        }
    }
    let file_fps: Vec<(String, i64, String)> = input
        .files
        .iter()
        .map(|f| {
            (
                sanitize_file_name(&f.file_name),
                f.size_bytes,
                f.sha256.clone(),
            )
        })
        .collect();
    let fingerprint = compute_fingerprint(&mapping_sha256, &opts, &file_fps);

    // Idempotent replay (single-org, key-scoped; fingerprint must match).
    if let Some(key) = &input.idempotency_key {
        let existing = db::find_job_by_idempotency_key(pool, key).await?;
        if let Some((eid, efp)) = existing {
            if efp == fingerprint {
                return db::get_job(pool, eid)
                    .await?
                    .ok_or_else(|| ImportError::new(500, "internal_error", "job vanished"));
            }
            return Err(ImportError::new(
                409,
                "idempotency_key_conflict",
                "Idempotency-Key was used with a different request",
            ));
        }
    }

    let import_id = Uuid::now_v7();
    let final_dir = runtime.import_dir.join(import_id.to_string());
    std::fs::create_dir_all(&final_dir)
        .map_err(|e| ImportError::new(500, "internal_error", &e.to_string()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&final_dir, std::fs::Permissions::from_mode(0o700));
    }
    let cleanup = |dir: &Path| {
        let _ = std::fs::remove_dir_all(dir);
    };
    let mut new_files: Vec<db::NewImportFile> = Vec::new();
    for (i, f) in input.files.iter().enumerate() {
        let san = sanitize_file_name(&f.file_name);
        let dest = final_dir.join(format!("{i}-{san}"));
        let moved = if f.copy_only {
            std::fs::copy(&f.staging_path, &dest).map(|_| ())
        } else {
            std::fs::rename(&f.staging_path, &dest)
        };
        if let Err(e) = moved {
            cleanup(&final_dir);
            return Err(ImportError::new(500, "internal_error", &e.to_string()));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&dest, std::fs::Permissions::from_mode(0o600));
        }
        if let Ok(file) = std::fs::File::open(&dest) {
            let _ = file.sync_all();
        }
        new_files.push(db::NewImportFile {
            file_index: i as i32,
            file_name: san,
            storage_path: dest.to_string_lossy().to_string(),
            size_bytes: f.size_bytes,
            sha256: f.sha256.clone(),
        });
    }
    fsync_dir(&final_dir);

    let mut conn = pool.acquire().await?;
    let mut tx = conn.begin().await?;
    let active = db::lock_and_count_active(&mut tx).await?;
    if active >= runtime.max_concurrent {
        tx.rollback().await?;
        cleanup(&final_dir);
        return Err(ImportError::new(
            409,
            "import_concurrent_limit_reached",
            "too many active imports",
        ));
    }
    // Dry-run gate (03 §9.1).
    let mut dry_run_passed_copy: Option<bool> = None;
    if !opts.dry_run {
        let Some(drid) = opts.dry_run_id else {
            tx.rollback().await?;
            cleanup(&final_dir);
            return Err(ImportError {
                status: 422,
                code: "import_dry_run_required".to_string(),
                detail: "A completed dry-run with the same input is required before starting a real import.".to_string(),
                errors: vec![prob(
                    "options.dry_run_id",
                    "import_dry_run_required",
                    "Provide dry_run_id of a completed dry_run=true import over the same files and mapping.",
                )],
            });
        };
        let dq = db::get_job_conn(&mut tx, drid).await?;
        let Some(dq) = dq.filter(|j| j.dry_run && j.state == "completed") else {
            tx.rollback().await?;
            cleanup(&final_dir);
            return Err(ImportError::problem(
                422,
                "import_dry_run_not_found",
                "options.dry_run_id",
                "dry-run job not found or not completed",
            ));
        };
        if dq.input_fingerprint != fingerprint && !canonical_dry_run_match {
            tx.rollback().await?;
            cleanup(&final_dir);
            return Err(ImportError::problem(
                422,
                "import_dry_run_mismatch",
                "options.dry_run_id",
                "dry-run input fingerprint does not match",
            ));
        }
        if dry_run_sampled {
            tx.rollback().await?;
            cleanup(&final_dir);
            return Err(ImportError::problem(
                422,
                "import_dry_run_sampled",
                "options.dry_run_id",
                "dry-run was sampled and does not cover the full input; run a full dry run (sample_rows=0) first",
            ));
        }
        let done_at = dq.completed_at.unwrap_or(dq.created_at);
        if done_at < Utc::now() - chrono::Duration::hours(runtime.dry_run_validity_hours) {
            tx.rollback().await?;
            cleanup(&final_dir);
            return Err(ImportError::problem(
                422,
                "import_dry_run_expired",
                "options.dry_run_id",
                "dry-run is older than the validity window",
            ));
        }
        dry_run_passed_copy = dq.dry_run_passed;
        if dq.dry_run_passed != Some(true) && !opts.allow_errors {
            tx.rollback().await?;
            cleanup(&final_dir);
            return Err(ImportError::problem(
                422,
                "import_dry_run_has_errors",
                "options.dry_run_id",
                "dry-run did not pass; pass allow_errors to proceed",
            ));
        }
    }
    let job = db::NewImportJob {
        import_id,
        idempotency_key: input.idempotency_key.clone(),
        dry_run: opts.dry_run,
        dry_run_id: if opts.dry_run { None } else { opts.dry_run_id },
        dry_run_passed: if opts.dry_run {
            None
        } else {
            dry_run_passed_copy
        },
        source_type: _mapping.dsl.source.format.clone(),
        provider: _mapping.provider().to_string(),
        mapping: mapping_json,
        mapping_sha256: mapping_sha256.clone(),
        input_fingerprint: fingerprint.clone(),
        options: input.options.clone(),
        backfill: opts.backfill,
        suppress_triggers: opts.suppress_triggers,
        total_bytes: total,
        created_by: input.created_by.clone(),
    };
    let created_by_actor = input.created_by.clone();
    if let Err(e) = db::insert_job_and_queue(&mut tx, &job, &new_files).await {
        tx.rollback().await?;
        cleanup(&final_dir);
        return Err(e.into());
    }
    let audit_payload = serde_json::json!({
        "import_id": import_id.to_string(),
        "dry_run": opts.dry_run,
        "source_type": job.source_type,
        "provider": job.provider,
        "file_count": new_files.len(),
        "total_bytes": total,
        "input_fingerprint": fingerprint,
        "suppress_triggers": opts.suppress_triggers,
        "backfill": opts.backfill,
        "sample_rows": opts.sample_rows,
    });
    let (actor_type, actor_id) = match &created_by_actor {
        Some(id) => ("api_key", Some(id.as_str())),
        None => ("system", None),
    };
    if let Err(e) = db::insert_audit(
        &mut tx,
        "import.created",
        actor_type,
        actor_id,
        Some("import"),
        Some(&import_id.to_string()),
        &audit_payload,
    )
    .await
    {
        tx.rollback().await?;
        cleanup(&final_dir);
        return Err(e.into());
    }
    tx.commit().await?;
    db::get_job(pool, import_id)
        .await?
        .ok_or_else(|| ImportError::new(500, "internal_error", "job missing after create"))
}
