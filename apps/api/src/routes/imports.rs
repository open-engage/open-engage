#![allow(clippy::result_large_err)]
//! Import routes (`/v1/imports`, CARD-009 / spec 03 §8).
//!
//! Conflict note: axum's `multipart` feature is not enabled in
//! `apps/api/Cargo.toml` (and `multer` is absent from the lockfile), so
//! multipart bodies are parsed manually below. Shortcut: the request body
//! is buffered with a 512 MiB cap (`axum::body::to_bytes`) then file parts
//! are streamed to disk; upgrade to the streaming `Multipart` extractor
//! (and the full 2 GiB per-file cap) once the feature can be enabled.
//! Scope: CARD-009 requires `import:manage` on *all* import endpoints
//! (03 §8 says GETs are `read` — CARD wins, flagged for the orchestrator).

use std::path::PathBuf;

use axum::{
    body::Body,
    extract::{Path as AxumPath, RawQuery, State},
    http::{HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use base64::Engine;
use open_engage_contracts::{FieldError, ProblemDetails};
use open_engage_domain::Scope;
use serde_json::Value;
use sha2::{Digest, Sha256};

use open_engage_engine::import_engine::{
    create_import, error_json, format_errors_csv, format_errors_jsonl, job_json, ImportError,
    ImportRuntime, StagedFile,
};
use open_engage_storage::imports as db;
use sqlx::Acquire;

use crate::{authenticate, internal, require_scope, AppState, Principal};

const MAX_BUFFERED_BODY: usize = 512 * 1024 * 1024;

pub fn mount(router: Router<AppState>) -> Router<AppState> {
    router
        .route("/v1/imports", post(create_import_handler).get(list_imports))
        .route("/v1/imports/{import_id}", get(get_import))
        .route("/v1/imports/{import_id}/pause", post(pause_import))
        .route("/v1/imports/{import_id}/resume", post(resume_import))
        .route("/v1/imports/{import_id}/cancel", post(cancel_import))
        .route("/v1/imports/{import_id}/errors", get(list_errors))
        .route("/v1/imports/{import_id}/errors/export", get(export_errors))
        .route("/v1/imports/{import_id}/report", get(get_report))
}

fn problem(status: u16, code: &str, detail: &str) -> ProblemDetails {
    ProblemDetails::new(status, code, "Import", detail)
}

fn problem_from(e: ImportError) -> ProblemDetails {
    let errors = e
        .errors
        .iter()
        .map(|f| FieldError {
            field: f.field.clone(),
            code: f.code.clone(),
            message: f.message.clone(),
        })
        .collect();
    ProblemDetails::new(e.status, &e.code, "Import", &e.detail).with_errors(errors)
}

fn not_found() -> ProblemDetails {
    problem(404, "import_not_found", "import not found")
}

async fn scope_import(state: &AppState, headers: &HeaderMap) -> Result<Principal, ProblemDetails> {
    let principal = authenticate(state, headers).await?;
    require_scope(&principal, Scope::ImportManage)?;
    Ok(principal)
}

async fn runtime(state: &AppState) -> ImportRuntime {
    ImportRuntime::from_config(&state.pool, &state.config).await
}

// ---------------------------------------------------------------------------
// Manual multipart parsing (see module doc for the feature conflict)
// ---------------------------------------------------------------------------

struct Part {
    name: String,
    file_name: Option<String>,
    declared_sha256: Option<String>,
    content: Vec<u8>,
}

fn parse_boundary(content_type: &str) -> Option<String> {
    for part in content_type.split(';') {
        let part = part.trim();
        if let Some(v) = part.strip_prefix("boundary=") {
            let v = v.trim().trim_matches('"');
            if !v.is_empty() {
                return Some(v.to_string());
            }
        }
    }
    None
}

fn parse_multipart(body: &[u8], boundary: &str) -> Result<Vec<Part>, String> {
    let needle = format!("--{boundary}");
    let needle = needle.as_bytes();
    let mut positions: Vec<usize> = Vec::new();
    let mut start = 0usize;
    while start + needle.len() <= body.len() {
        match body[start..]
            .windows(needle.len())
            .position(|w| w == needle)
        {
            Some(off) => {
                positions.push(start + off);
                start = start + off + needle.len();
            }
            None => break,
        }
    }
    if positions.len() < 2 {
        return Err("no multipart boundary found".to_string());
    }
    let mut parts = Vec::new();
    for w in positions.windows(2) {
        let seg_start = w[0] + needle.len();
        let seg_end = w[1];
        let mut seg = &body[seg_start..seg_end];
        if seg.starts_with(b"--") {
            continue; // closing delimiter
        }
        if seg.starts_with(b"\r\n") {
            seg = &seg[2..];
        } else if seg.starts_with(b"\n") {
            seg = &seg[1..];
        }
        if seg.ends_with(b"\r\n") {
            seg = &seg[..seg.len() - 2];
        } else if seg.ends_with(b"\n") {
            seg = &seg[..seg.len() - 1];
        }
        let header_end = find_double_crlf(seg)
            .ok_or_else(|| "multipart part missing header terminator".to_string())?;
        let (header_bytes, content) = seg.split_at(header_end);
        let header_text = String::from_utf8_lossy(header_bytes).to_string();
        let mut name: Option<String> = None;
        let mut file_name: Option<String> = None;
        let mut declared_sha256: Option<String> = None;
        for line in header_text.lines() {
            let Some((k, v)) = line.split_once(':') else {
                continue;
            };
            let k = k.trim().to_lowercase();
            let v = v.trim();
            if k == "content-disposition" {
                for param in v.split(';') {
                    let param = param.trim();
                    if let Some(n) = param.strip_prefix("name=") {
                        name = Some(n.trim_matches('"').to_string());
                    } else if let Some(f) = param.strip_prefix("filename=") {
                        file_name = Some(f.trim_matches('"').to_string());
                    }
                }
            } else if k == "x-content-sha256" {
                declared_sha256 = Some(v.to_string());
            }
        }
        let Some(name) = name else { continue };
        parts.push(Part {
            name,
            file_name,
            declared_sha256,
            content: content.to_vec(),
        });
    }
    Ok(parts)
}

fn find_double_crlf(seg: &[u8]) -> Option<usize> {
    // Returns offset just past the blank line.
    if let Some(pos) = seg.windows(4).position(|w| w == b"\r\n\r\n") {
        return Some(pos + 4);
    }
    seg.windows(2).position(|w| w == b"\n\n").map(|p| p + 2)
}

fn is_archive(file_name: &str, content: &[u8]) -> bool {
    let lower = file_name.to_lowercase();
    if lower.ends_with(".zip") || lower.ends_with(".gz") || lower.ends_with(".gzip") {
        return true;
    }
    (content.len() >= 4 && &content[0..4] == b"PK\x03\x04")
        || (content.len() >= 2 && content[0] == 0x1f && content[1] == 0x8b)
}

// ---------------------------------------------------------------------------
// POST /v1/imports
// ---------------------------------------------------------------------------

async fn create_import_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, ProblemDetails> {
    let principal = scope_import(&state, &headers).await?;
    let content_type = headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !content_type.starts_with("multipart/form-data") {
        return Err(problem(
            415,
            "unsupported_media_type",
            "POST /v1/imports requires multipart/form-data",
        ));
    }
    let Some(boundary) = parse_boundary(content_type) else {
        return Err(problem(
            415,
            "unsupported_media_type",
            "multipart boundary missing",
        ));
    };
    let bytes = axum::body::to_bytes(body, MAX_BUFFERED_BODY)
        .await
        .map_err(|_| {
            problem(
                413,
                "payload_too_large",
                "request body exceeds buffered limit",
            )
        })?;
    let parts = parse_multipart(&bytes, &boundary).map_err(|e| {
        problem(
            422,
            "invalid_payload",
            &format!("multipart parse failed: {e}"),
        )
        .with_errors(vec![FieldError {
            field: "file".into(),
            code: "invalid_payload".into(),
            message: e,
        }])
    })?;

    let mut mapping_bytes: Option<Vec<u8>> = None;
    let mut options = Value::Object(Default::default());
    let mut file_parts: Vec<Part> = Vec::new();
    for part in parts {
        match part.name.as_str() {
            "mapping" => mapping_bytes = Some(part.content),
            "options" => {
                let text = String::from_utf8_lossy(&part.content).to_string();
                if text.trim().is_empty() {
                    continue;
                }
                options = serde_json::from_str(&text).map_err(|_| {
                    problem(422, "invalid_payload", "options must be a JSON object")
                })?;
            }
            "file" => file_parts.push(part),
            _ => {}
        }
    }
    let Some(mapping_bytes) = mapping_bytes else {
        return Err(
            problem(422, "invalid_payload", "mapping part is required").with_errors(vec![
                FieldError {
                    field: "mapping".into(),
                    code: "import_mapping_required".into(),
                    message: "mapping part is required".into(),
                },
            ]),
        );
    };
    if file_parts.is_empty() {
        return Err(
            problem(422, "invalid_payload", "at least one file part is required").with_errors(
                vec![FieldError {
                    field: "file".into(),
                    code: "import_files_required".into(),
                    message: "no file part".into(),
                }],
            ),
        );
    }

    let rt = runtime(&state).await;
    let staging_dir = rt
        .import_dir
        .join(format!(".staging-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&staging_dir).map_err(|_| internal())?;
    let mut staged: Vec<StagedFile> = Vec::new();
    let cleanup_check = |staged: &[StagedFile]| {
        for s in staged {
            let _ = std::fs::remove_file(&s.staging_path);
        }
        let _ = std::fs::remove_dir(&staging_dir);
    };
    for (i, part) in file_parts.iter().enumerate() {
        let raw_name = part.file_name.clone().unwrap_or_else(|| "file".to_string());
        if is_archive(&raw_name, &part.content) {
            cleanup_check(&staged);
            return Err(problem(
                415,
                "unsupported_media_type",
                "only plain CSV/NDJSON uploads are accepted (no zip/gzip)",
            ));
        }
        let path: PathBuf = staging_dir.join(format!("{i}.bin"));
        if std::fs::write(&path, &part.content).is_err() {
            cleanup_check(&staged);
            return Err(internal());
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
        }
        if let Ok(f) = std::fs::File::open(&path) {
            let _ = f.sync_all();
        }
        staged.push(StagedFile {
            file_name: raw_name,
            size_bytes: part.content.len() as i64,
            sha256: hex::encode(Sha256::digest(&part.content)),
            staging_path: path,
            declared_sha256: part.declared_sha256.clone(),
        });
    }

    let idempotency_key = headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let input = open_engage_engine::import_engine::CreateImportInput {
        mapping_bytes,
        options,
        files: staged,
        idempotency_key,
        created_by: Some(principal.api_key_id.to_string()),
    };
    match create_import(&state.pool, &rt, input).await {
        Ok(job) => {
            let _ = std::fs::remove_dir(&staging_dir);
            let files = db::get_files(&state.pool, job.import_id)
                .await
                .map_err(|_| internal())?;
            let mut resp = Json(job_json(&job, Some(&files))).into_response();
            resp.headers_mut().insert(
                axum::http::header::LOCATION,
                HeaderValue::from_str(&format!("/v1/imports/{}", job.import_id))
                    .unwrap_or_else(|_| HeaderValue::from_static("/v1/imports")),
            );
            *resp.status_mut() = StatusCode::CREATED;
            Ok(resp)
        }
        Err(e) => Err(problem_from(e)),
    }
}

// ---------------------------------------------------------------------------
// Cursor helpers: base64url(JSON {t: rfc3339, id: uuid})
// ---------------------------------------------------------------------------

fn encode_cursor(created_at: chrono::DateTime<chrono::Utc>, id: uuid::Uuid) -> String {
    let raw = format!(
        "{}|{id}",
        open_engage_engine::import_engine::format_ts(created_at)
    );
    base64::engine::general_purpose::STANDARD.encode(raw.as_bytes())
}

fn decode_cursor(s: &str) -> Result<(chrono::DateTime<chrono::Utc>, uuid::Uuid), ProblemDetails> {
    let bad = || problem(422, "invalid_cursor", "malformed cursor");
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(s)
        .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(s))
        .map_err(|_| bad())?;
    let text = String::from_utf8(decoded).map_err(|_| bad())?;
    let (ts, id) = text.split_once('|').ok_or_else(bad)?;
    let dt = chrono::DateTime::parse_from_rfc3339(ts)
        .map(|d| d.with_timezone(&chrono::Utc))
        .map_err(|_| bad())?;
    let uid = id.parse::<uuid::Uuid>().map_err(|_| bad())?;
    Ok((dt, uid))
}

fn parse_limit(q: &serde_json::Map<String, Value>) -> Result<i64, ProblemDetails> {
    match q.get("limit") {
        None => Ok(50),
        Some(v) => {
            let n = v
                .as_i64()
                .ok_or_else(|| problem(422, "invalid_payload", "limit must be an integer"))?;
            if !(1..=200).contains(&n) {
                return Err(
                    problem(422, "invalid_payload", "limit must be 1..200").with_errors(vec![
                        FieldError {
                            field: "limit".into(),
                            code: "invalid_payload".into(),
                            message: "limit must be 1..200".into(),
                        },
                    ]),
                );
            }
            Ok(n)
        }
    }
}

fn query_map(query: &str) -> serde_json::Map<String, Value> {
    let mut map = serde_json::Map::new();
    for pair in query.split('&').filter(|s| !s.is_empty()) {
        if let Some((k, v)) = pair.split_once('=') {
            let k = percent_decode(k);
            let v = percent_decode(v);
            let parsed: Value = if let Ok(n) = v.parse::<i64>() {
                if v.chars().all(|c| c.is_ascii_digit() || c == '-') {
                    Value::Number(n.into())
                } else {
                    Value::String(v.clone())
                }
            } else if v == "true" {
                Value::Bool(true)
            } else if v == "false" {
                Value::Bool(false)
            } else {
                Value::String(v.clone())
            };
            map.insert(k, parsed);
        }
    }
    map
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out: Vec<u8> = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or("");
            if let Ok(n) = u8::from_str_radix(hex, 16) {
                out.push(n);
                i += 3;
                continue;
            }
        }
        out.push(if bytes[i] == b'+' { b' ' } else { bytes[i] });
        i += 1;
    }
    String::from_utf8_lossy(&out).to_string()
}

// ---------------------------------------------------------------------------
// GET list / detail
// ---------------------------------------------------------------------------

async fn list_imports(
    State(state): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw_query): RawQuery,
) -> Result<Json<Value>, ProblemDetails> {
    let _ = scope_import(&state, &headers).await?;
    let q = query_map(raw_query.as_deref().unwrap_or(""));
    let limit = parse_limit(&q)?;
    let cursor = match q.get("cursor") {
        Some(Value::String(s)) if !s.is_empty() => Some(decode_cursor(s)?),
        _ => None,
    };
    let filter = db::JobFilter {
        state: q
            .get("state")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string()),
        dry_run: q.get("dry_run").and_then(|v| v.as_bool()),
        source_type: q
            .get("source_type")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string()),
        provider: q
            .get("provider")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string()),
        cursor,
        limit: limit + 1,
    };
    let mut rows = db::list_jobs(&state.pool, &filter)
        .await
        .map_err(|_| internal())?;
    let next_cursor = if rows.len() as i64 > limit {
        rows.truncate(limit as usize);
        rows.last()
            .map(|j| encode_cursor(j.created_at, j.import_id))
    } else {
        None
    };
    let data: Vec<Value> = rows.iter().map(|j| job_json(j, None)).collect();
    Ok(Json(
        serde_json::json!({"data": data, "next_cursor": next_cursor}),
    ))
}

async fn get_job_required(
    state: &AppState,
    id_str: &str,
) -> Result<(uuid::Uuid, db::ImportJob, Vec<db::ImportFile>), ProblemDetails> {
    let id: uuid::Uuid = id_str.parse().map_err(|_| not_found())?;
    let job = db::get_job(&state.pool, id)
        .await
        .map_err(|_| internal())?
        .ok_or_else(not_found)?;
    let files = db::get_files(&state.pool, id)
        .await
        .map_err(|_| internal())?;
    Ok((id, job, files))
}

async fn get_import(
    State(state): State<AppState>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<Value>, ProblemDetails> {
    let _ = scope_import(&state, &headers).await?;
    let (_id, job, files) = get_job_required(&state, &id).await?;
    Ok(Json(job_json(&job, Some(&files))))
}

// ---------------------------------------------------------------------------
// pause / resume / cancel
// ---------------------------------------------------------------------------

async fn audit_transition(
    state: &AppState,
    event_type: &str,
    principal: &Principal,
    from: &str,
    to: &str,
    import_id: uuid::Uuid,
) {
    if let Ok(mut conn) = state.pool.acquire().await {
        let _ = db::insert_audit(
            &mut conn,
            event_type,
            "api_key",
            Some(&principal.api_key_id.to_string()),
            Some("import"),
            Some(&import_id.to_string()),
            &serde_json::json!({"import_id": import_id.to_string(), "from": from, "to": to}),
        )
        .await;
    }
}

async fn pause_import(
    State(state): State<AppState>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<Value>, ProblemDetails> {
    let principal = scope_import(&state, &headers).await?;
    let (iid, job, _files) = get_job_required(&state, &id).await?;
    let mut conn = state.pool.acquire().await.map_err(|_| internal())?;
    let ok = db::set_state(&mut conn, iid, &["pending", "running"], "paused")
        .await
        .map_err(|_| internal())?;
    if !ok {
        return Err(problem(
            409,
            "import_invalid_state",
            "only pending/running jobs can be paused",
        ));
    }
    audit_transition(
        &state,
        "import.paused",
        &principal,
        &job.state,
        "paused",
        iid,
    )
    .await;
    let job = db::get_job(&state.pool, iid)
        .await
        .map_err(|_| internal())?
        .ok_or_else(not_found)?;
    let files = db::get_files(&state.pool, iid)
        .await
        .map_err(|_| internal())?;
    Ok(Json(job_json(&job, Some(&files))))
}

async fn resume_import(
    State(state): State<AppState>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<Value>, ProblemDetails> {
    let principal = scope_import(&state, &headers).await?;
    let (iid, job, _files) = get_job_required(&state, &id).await?;
    if !matches!(job.state.as_str(), "paused" | "failed") {
        return Err(problem(
            409,
            "import_invalid_state",
            "only paused/failed jobs can be resumed",
        ));
    }
    let rt = runtime(&state).await;
    let mut conn = state.pool.acquire().await.map_err(|_| internal())?;
    let mut tx = conn.begin().await.map_err(|_| internal())?;
    let active = db::lock_and_count_active(&mut tx)
        .await
        .map_err(|_| internal())?;
    if active >= rt.max_concurrent {
        tx.rollback().await.map_err(|_| internal())?;
        return Err(problem(
            409,
            "import_concurrent_limit_reached",
            "too many active imports",
        ));
    }
    // Re-check state under lock.
    let fresh = db::get_job_conn(&mut tx, iid)
        .await
        .map_err(|_| internal())?
        .ok_or_else(not_found)?;
    if !matches!(fresh.state.as_str(), "paused" | "failed") {
        tx.rollback().await.map_err(|_| internal())?;
        return Err(problem(
            409,
            "import_invalid_state",
            "only paused/failed jobs can be resumed",
        ));
    }
    db::enqueue_import_job(&mut tx, iid)
        .await
        .map_err(|_| internal())?;
    let _ = db::insert_audit(
        &mut tx,
        "import.resumed",
        "api_key",
        Some(&principal.api_key_id.to_string()),
        Some("import"),
        Some(&iid.to_string()),
        &serde_json::json!({"import_id": iid.to_string(), "from": fresh.state, "to": "pending"}),
    )
    .await;
    tx.commit().await.map_err(|_| internal())?;
    let job = db::get_job(&state.pool, iid)
        .await
        .map_err(|_| internal())?
        .ok_or_else(not_found)?;
    let files = db::get_files(&state.pool, iid)
        .await
        .map_err(|_| internal())?;
    Ok(Json(job_json(&job, Some(&files))))
}

async fn cancel_import(
    State(state): State<AppState>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<Value>, ProblemDetails> {
    let principal = scope_import(&state, &headers).await?;
    let (iid, job, _files) = get_job_required(&state, &id).await?;
    if job.state == "cancelled" {
        let files = db::get_files(&state.pool, iid)
            .await
            .map_err(|_| internal())?;
        return Ok(Json(job_json(&job, Some(&files))));
    }
    if matches!(job.state.as_str(), "completed" | "failed") {
        return Err(problem(
            409,
            "import_invalid_state",
            "completed/failed jobs cannot be cancelled",
        ));
    }
    let mut conn = state.pool.acquire().await.map_err(|_| internal())?;
    let ok = db::set_state(
        &mut conn,
        iid,
        &["pending", "running", "paused"],
        "cancelled",
    )
    .await
    .map_err(|_| internal())?;
    if !ok {
        return Err(problem(
            409,
            "import_invalid_state",
            "job cannot be cancelled in its current state",
        ));
    }
    audit_transition(
        &state,
        "import.cancelled",
        &principal,
        &job.state,
        "cancelled",
        iid,
    )
    .await;
    let job = db::get_job(&state.pool, iid)
        .await
        .map_err(|_| internal())?
        .ok_or_else(not_found)?;
    let files = db::get_files(&state.pool, iid)
        .await
        .map_err(|_| internal())?;
    Ok(Json(job_json(&job, Some(&files))))
}

// ---------------------------------------------------------------------------
// errors / export / report
// ---------------------------------------------------------------------------

struct ErrorsQuery {
    limit: i64,
    cursor: Option<(chrono::DateTime<chrono::Utc>, uuid::Uuid)>,
    error_code: Option<String>,
    file_index: Option<i32>,
    row_min: Option<i64>,
    row_max: Option<i64>,
}

fn parse_errors_query(q: &serde_json::Map<String, Value>) -> Result<ErrorsQuery, ProblemDetails> {
    let limit = parse_limit(q)?;
    let cursor = match q.get("cursor") {
        Some(Value::String(s)) if !s.is_empty() => Some(decode_cursor(s)?),
        _ => None,
    };
    let file_index = match q.get("file_index") {
        None | Some(Value::Null) => None,
        Some(v) => Some(
            v.as_i64()
                .and_then(|n| i32::try_from(n).ok())
                .ok_or_else(|| problem(422, "invalid_payload", "file_index must be an integer"))?,
        ),
    };
    Ok(ErrorsQuery {
        limit,
        cursor,
        error_code: q
            .get("error_code")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string()),
        file_index,
        row_min: q.get("row_min").and_then(|v| v.as_i64()),
        row_max: q.get("row_max").and_then(|v| v.as_i64()),
    })
}

async fn list_errors(
    State(state): State<AppState>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
    RawQuery(raw_query): RawQuery,
) -> Result<Json<Value>, ProblemDetails> {
    let _ = scope_import(&state, &headers).await?;
    let q = query_map(raw_query.as_deref().unwrap_or(""));
    let parsed = parse_errors_query(&q)?;
    let (iid, _job, _files) = get_job_required(&state, &id).await?;
    let mut rows = db::list_errors(
        &state.pool,
        iid,
        parsed.error_code.as_deref(),
        parsed.file_index,
        parsed.row_min,
        parsed.row_max,
        parsed.cursor,
        parsed.limit + 1,
    )
    .await
    .map_err(|_| internal())?;
    let next_cursor = if rows.len() as i64 > parsed.limit {
        rows.truncate(parsed.limit as usize);
        rows.last().map(|e| encode_cursor(e.created_at, e.error_id))
    } else {
        None
    };
    let data: Vec<Value> = rows.iter().map(error_json).collect();
    Ok(Json(
        serde_json::json!({"data": data, "next_cursor": next_cursor}),
    ))
}

async fn export_errors(
    State(state): State<AppState>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
    RawQuery(raw_query): RawQuery,
) -> Result<Response, ProblemDetails> {
    let principal = scope_import(&state, &headers).await?;
    let q = query_map(raw_query.as_deref().unwrap_or(""));
    let format = q
        .get("format")
        .and_then(|v| v.as_str())
        .unwrap_or("csv")
        .to_string();
    if format != "csv" && format != "jsonl" {
        return Err(
            problem(422, "invalid_payload", "format must be csv or jsonl").with_errors(vec![
                FieldError {
                    field: "format".into(),
                    code: "invalid_payload".into(),
                    message: "format must be csv or jsonl".into(),
                },
            ]),
        );
    }
    let (iid, _job, _files) = get_job_required(&state, &id).await?;
    let error_code = q
        .get("error_code")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    let rows = db::list_all_errors(&state.pool, iid, error_code.as_deref(), 5_000_000)
        .await
        .map_err(|_| internal())?;
    // Audit the export (counters only).
    if let Ok(mut conn) = state.pool.acquire().await {
        let _ = db::insert_audit(
            &mut conn,
            "import.errors_exported",
            "api_key",
            Some(&principal.api_key_id.to_string()),
            Some("import"),
            Some(&iid.to_string()),
            &serde_json::json!({"import_id": iid.to_string(), "format": format, "row_count": rows.len()}),
        )
        .await;
    }
    let (content_type, ext, body_text) = if format == "csv" {
        ("text/csv; charset=utf-8", "csv", format_errors_csv(&rows))
    } else {
        ("application/x-ndjson", "jsonl", format_errors_jsonl(&rows))
    };
    let mut resp = Response::new(Body::from(body_text));
    let h = resp.headers_mut();
    h.insert(
        axum::http::header::CONTENT_TYPE,
        HeaderValue::from_str(content_type)
            .unwrap_or_else(|_| HeaderValue::from_static("text/plain")),
    );
    h.insert(
        axum::http::header::CONTENT_DISPOSITION,
        HeaderValue::from_str(&format!(
            "attachment; filename=\"import-{iid}-errors.{ext}\""
        ))
        .unwrap_or_else(|_| HeaderValue::from_static("attachment")),
    );
    h.insert(
        "x-content-type-options",
        HeaderValue::from_static("nosniff"),
    );
    h.insert(
        axum::http::header::CACHE_CONTROL,
        HeaderValue::from_static("no-store"),
    );
    Ok(resp)
}

async fn get_report(
    State(state): State<AppState>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<Value>, ProblemDetails> {
    let _ = scope_import(&state, &headers).await?;
    let (iid, job, _files) = get_job_required(&state, &id).await?;
    if job.state != "completed" {
        return Err(problem(
            409,
            "import_report_not_ready",
            "report is available after completion",
        ));
    }
    if job.dry_run {
        return match job.report {
            Some(r) => Ok(Json(r)),
            None => Err(problem(
                409,
                "import_report_not_ready",
                "report is available after completion",
            )),
        };
    }
    let rt = runtime(&state).await;
    match open_engage_engine::import_engine::recompute_and_store_parity(&state.pool, &rt, iid).await
    {
        Ok(report) => Ok(Json(report)),
        Err(e) => Err(problem_from(e)),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use open_engage_contracts::Config;
    use std::sync::Arc;

    fn test_state(pool: sqlx::PgPool, export_dir: String) -> AppState {
        AppState {
            pool,
            config: Arc::new(Config {
                database_url: "postgres://unused".into(),
                master_key: vec![9u8; 32],
                pii_hash_key: vec![7u8; 32],
                kdl_dsn: None,
                export_dir,
                http_addr: "127.0.0.1:0".into(),
                metrics_public: false,
                allow_insecure_webhooks: false,
            }),
        }
    }

    async fn insert_key(pool: &sqlx::PgPool, raw: &str, scopes: &[&str]) -> uuid::Uuid {
        let id = uuid::Uuid::now_v7();
        sqlx::query(
            "INSERT INTO app.api_keys (api_key_id, name, key_prefix, key_hash, scopes, status) \
             VALUES ($1, 'test', 'oe_te', $2, $3, 'active')",
        )
        .bind(id)
        .bind(crate::hash_api_key(raw))
        .bind(scopes)
        .execute(pool)
        .await
        .unwrap();
        id
    }

    fn auth_header(raw: &str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert(
            "authorization",
            HeaderValue::from_str(&format!("Bearer {raw}")).unwrap(),
        );
        h
    }

    fn multipart_body(
        boundary: &str,
        mapping: &str,
        options: &str,
        file_name: &str,
        csv: &str,
    ) -> Vec<u8> {
        format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"mapping\"\r\n\r\n{mapping}\r\n\
             --{boundary}\r\nContent-Disposition: form-data; name=\"options\"\r\n\r\n{options}\r\n\
             --{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{file_name}\"\r\n\r\n{csv}\r\n\
             --{boundary}--\r\n"
        )
        .into_bytes()
    }

    #[tokio::test]
    async fn create_dry_run_requires_import_scope() {
        let Some(db) = open_engage_testkit::TestDb::fresh().await.ok().flatten() else {
            return;
        };
        let export_dir = std::env::temp_dir()
            .join(format!("oe-api-import-test-{}", uuid::Uuid::now_v7()))
            .to_string_lossy()
            .to_string();
        let state = test_state(db.pool.clone(), export_dir);
        let _manage_id = insert_key(&db.pool, "oe_manage_key", &["import:manage"]).await;
        let _read_id = insert_key(&db.pool, "oe_read_key", &["read"]).await;

        let mapping =
            open_engage_engine::import_engine::presets::get("generic.csv_profiles_events").unwrap();
        let csv = "external_id,email,event_name,event_at,sku,price\ncust_1,a@b.com,order_completed,2026-12-27T10:05:00Z,sku_1,1.5\n";
        let boundary = "----oeTestBoundary";
        let body = multipart_body(boundary, mapping, "{\"dry_run\":true}", "x.csv", csv);

        let mut headers = auth_header("oe_manage_key");
        headers.insert(
            "content-type",
            HeaderValue::from_str(&format!("multipart/form-data; boundary={boundary}")).unwrap(),
        );
        let resp = create_import_handler(State(state.clone()), headers, Body::from(body.clone()))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CREATED);
        let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
            .await
            .unwrap();
        let v: Value = serde_json::from_slice(&bytes).unwrap();
        let import_id = v["import_id"].as_str().unwrap().to_string();
        assert_eq!(v["state"], "pending");
        assert_eq!(v["dry_run"], true);

        // Detail read with the manage key works; unknown id 404s.
        let detail = get_import(
            State(state.clone()),
            auth_header("oe_manage_key"),
            AxumPath(import_id.clone()),
        )
        .await
        .unwrap();
        assert_eq!(detail.0["import_id"], import_id);
        assert!(get_import(
            State(state.clone()),
            auth_header("oe_manage_key"),
            AxumPath("00000000-0000-7000-8000-000000000000".into())
        )
        .await
        .is_err());

        // read-only key cannot create (CARD-009: all import endpoints need import:manage).
        let mut headers2 = auth_header("oe_read_key");
        headers2.insert(
            "content-type",
            HeaderValue::from_str(&format!("multipart/form-data; boundary={boundary}")).unwrap(),
        );
        let forbidden = create_import_handler(State(state), headers2, Body::from(body)).await;
        let err = forbidden.unwrap_err();
        assert_eq!(err.status, 403);

        db.teardown().await;
    }
}
