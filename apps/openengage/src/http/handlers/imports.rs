//! Import handlers (`/v1/imports`, spec 03 \u00a7\u00a77-9), ported from the axum
//! `apps/api/src/routes/imports.rs`.
//!
//! Multipart approach: neither available extractor fits the axum wire
//! shape without new dependencies (enabling them would mean editing
//! `apps/openengage/Cargo.toml`, out of scope for this port):
//! - the framework `Request` multipart parser streams files to temp
//!   files, but stores them in its input tree keyed by field name, so
//!   repeated plain `file` parts collide (second+ file dropped) —
//!   that would silently lose multi-file imports;
//! - axum's `Multipart` extractor is not compiled in here: the
//!   `multipart` feature is only a dev-dependency of laravel-rust, so
//!   `laravel::axum::extract::Multipart` does not exist in this build.
//!
//! So, like the axum version, `create` authenticates from the raw
//! request headers, buffers the body with an explicit 512 MiB cap
//! (`MAX_BUFFERED_BODY`; also the route `LimitBody`/`LimitUploads`
//! cap, so over-cap declared lengths 413 before the handler), parses
//! parts manually (preserving `file` order and per-part
//! `x-content-sha256`), and streams file parts to staging files on
//! disk before handing them to the engine. Upgrade path: enable
//! axum `multipart` and stream part chunks to disk (and raise the
//! cap toward the spec's 2 GiB per-file limit) once Cargo changes
//! are in scope. Handler timeout is raised to 1 h (spec \u00a77.5 upload
//! timeout; framework default is 30 s).
//! `base64` is likewise not a direct dependency of this crate, so the
//! cursor codec below is hand-rolled (standard alphabet, padding;
//! decode also accepts URL-safe alphabet, matching the axum version).

use std::path::{Path, PathBuf};
use std::time::Duration;

use laravel::axum::extract::Request as AxumRequest;
use laravel::http::middleware::{LimitBody, LimitUploads, Timeout};
use laravel::prelude::*;
use open_engage_contracts::{FieldError, ProblemDetails, codes};
use open_engage_domain::Scope;
use open_engage_engine::import_engine::{
    ImportError, ImportRuntime, StagedFile, create_import, error_json, format_errors_csv,
    format_errors_jsonl, job_json,
};
use open_engage_storage::imports as db;
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::Acquire;

use crate::http::auth::{Principal, authenticate_raw, authorize, require_scope};
use crate::http::handlers::problem_response;
use crate::services::services;

const MAX_BUFFERED_BODY: usize = 512 * 1024 * 1024;

pub fn register(route: &mut Router) {
    route
        .post("/imports", create_import_handler)
        .middleware(LimitBody::bytes(MAX_BUFFERED_BODY))
        .middleware(LimitUploads::bytes(MAX_BUFFERED_BODY))
        .middleware(Timeout::after(Duration::from_secs(3600)));
    route.get("/imports", list_imports);
    route.get("/imports/{import_id}", get_import);
    route.post("/imports/{import_id}/pause", pause_import);
    route.post("/imports/{import_id}/resume", resume_import);
    route.post("/imports/{import_id}/cancel", cancel_import);
    route.get("/imports/{import_id}/errors", list_errors);
    route.get("/imports/{import_id}/errors/export", export_errors);
    route.get("/imports/{import_id}/report", get_report);
}

// ---------------------------------------------------------------------------
// Problem mapping (axum used ProblemDetails directly; `problem_response`
// cannot carry `errors[]`, so field-error cases build the same body here)
// ---------------------------------------------------------------------------

fn problem(status: u16, code: &str, detail: &str) -> Response {
    problem_response(status, code, "Import", detail)
}

fn problem_errors(status: u16, code: &str, detail: &str, errors: Vec<FieldError>) -> Response {
    let p = ProblemDetails::new(status, code, "Import", detail).with_errors(errors);
    Response::new(Json(p))
        .with_status(status)
        .with_header("content-type", "application/problem+json")
}

fn problem_from(e: ImportError) -> Response {
    let errors = e
        .errors
        .iter()
        .map(|f| FieldError {
            field: f.field.clone(),
            code: f.code.clone(),
            message: f.message.clone(),
        })
        .collect();
    problem_errors(e.status, &e.code, &e.detail, errors)
}

fn internal() -> Response {
    problem_response(
        500,
        "internal_error",
        "Internal Server Error",
        "internal error",
    )
}

fn not_found() -> Response {
    problem(404, "import_not_found", "import not found")
}

fn auth_problem(e: laravel::Error) -> Response {
    match e.status().as_u16() {
        401 => problem_response(401, codes::UNAUTHORIZED, "Unauthorized", &e.to_string()),
        403 => problem_response(403, codes::INSUFFICIENT_SCOPE, "Forbidden", &e.to_string()),
        _ => internal(),
    }
}

/// Auth for `create`: the raw axum request has not been turned into a
/// laravel `Request` (its extractor would consume the multipart body), so
/// mirror `auth::key_from_request` (Bearer, then `x-write-key`) on the
/// headers and reuse `authenticate_raw` + `require_scope`.
async fn authorize_headers(headers: &laravel::http::HeaderMap) -> Result<Principal, Response> {
    let raw = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| {
            s.strip_prefix("Bearer ")
                .or_else(|| s.strip_prefix("bearer "))
                .map(|t| t.trim().to_string())
                .filter(|t| !t.is_empty())
        })
        .or_else(|| {
            headers
                .get("x-write-key")
                .and_then(|v| v.to_str().ok())
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        });
    let Some(raw) = raw else {
        return Err(problem_response(
            401,
            codes::UNAUTHORIZED,
            "Unauthorized",
            "missing api key",
        ));
    };
    let principal = authenticate_raw(&raw).await.map_err(auth_problem)?;
    require_scope(&principal, Scope::ImportManage).map_err(auth_problem)?;
    Ok(principal)
}

// ---------------------------------------------------------------------------
// POST /imports (multipart create)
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

fn cleanup_staging(dir: Option<&Path>, staged: &[StagedFile]) {
    for s in staged {
        let _ = std::fs::remove_file(&s.staging_path);
    }
    if let Some(d) = dir {
        let _ = std::fs::remove_dir_all(d);
    }
}

async fn create_import_handler(request: AxumRequest) -> Response {
    let headers = request.headers().clone();
    let principal = match authorize_headers(&headers).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let content_type = headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !content_type.starts_with("multipart/form-data") {
        return problem(
            415,
            "unsupported_media_type",
            "POST /v1/imports requires multipart/form-data",
        );
    }
    let Some(boundary) = parse_boundary(content_type) else {
        return problem(415, "unsupported_media_type", "multipart boundary missing");
    };
    let bytes = match laravel::axum::body::to_bytes(request.into_body(), MAX_BUFFERED_BODY).await {
        Ok(b) => b,
        Err(_) => {
            return problem(
                413,
                "payload_too_large",
                "request body exceeds buffered limit",
            );
        }
    };
    let parts = match parse_multipart(&bytes, &boundary) {
        Ok(p) => p,
        Err(e) => {
            return problem_errors(
                422,
                "invalid_payload",
                &format!("multipart parse failed: {e}"),
                vec![FieldError {
                    field: "file".into(),
                    code: "invalid_payload".into(),
                    message: e,
                }],
            );
        }
    };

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
                match serde_json::from_str::<Value>(&text) {
                    Ok(v) => options = v,
                    Err(_) => {
                        return problem(422, "invalid_payload", "options must be a JSON object");
                    }
                }
            }
            "file" => file_parts.push(part),
            _ => {}
        }
    }
    let Some(mapping_bytes) = mapping_bytes else {
        return problem_errors(
            422,
            "invalid_payload",
            "mapping part is required",
            vec![FieldError {
                field: "mapping".into(),
                code: "import_mapping_required".into(),
                message: "mapping part is required".into(),
            }],
        );
    };
    if file_parts.is_empty() {
        return problem_errors(
            422,
            "invalid_payload",
            "at least one file part is required",
            vec![FieldError {
                field: "file".into(),
                code: "import_files_required".into(),
                message: "no file part".into(),
            }],
        );
    }

    let svc = match services().await {
        Ok(s) => s,
        Err(_) => return internal(),
    };
    let pool = &svc.pool;
    let rt = ImportRuntime::from_config(pool, &svc.config).await;
    let staging_dir = rt
        .import_dir
        .join(format!(".staging-{}", uuid::Uuid::now_v7()));
    if std::fs::create_dir_all(&staging_dir).is_err() {
        return internal();
    }
    let mut staged: Vec<StagedFile> = Vec::new();
    for (i, part) in file_parts.iter().enumerate() {
        let raw_name = part.file_name.clone().unwrap_or_else(|| "file".to_string());
        if is_archive(&raw_name, &part.content) {
            cleanup_staging(Some(&staging_dir), &staged);
            return problem(
                415,
                "unsupported_media_type",
                "only plain CSV/NDJSON uploads are accepted (no zip/gzip)",
            );
        }
        let path: PathBuf = staging_dir.join(format!("{i}.bin"));
        if std::fs::write(&path, &part.content).is_err() {
            cleanup_staging(Some(&staging_dir), &staged);
            return internal();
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
        created_by: Some(principal.actor.clone()),
    };
    match create_import(pool, &rt, input).await {
        Ok(job) => {
            let _ = std::fs::remove_dir(&staging_dir);
            let files = match db::get_files(pool, job.import_id).await {
                Ok(f) => f,
                Err(_) => return internal(),
            };
            Response::new(Json(job_json(&job, Some(&files))))
                .with_status(201)
                .with_header("location", format!("/v1/imports/{}", job.import_id))
        }
        Err(e) => {
            let _ = std::fs::remove_dir_all(&staging_dir);
            problem_from(e)
        }
    }
}

// ---------------------------------------------------------------------------
// Cursor + query helpers (copied semantics from the axum version)
// ---------------------------------------------------------------------------

const B64_ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn b64_encode(data: &[u8]) -> String {
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = u32::from(*chunk.get(1).unwrap_or(&0));
        let b2 = u32::from(*chunk.get(2).unwrap_or(&0));
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(B64_ALPHABET[(n >> 18) as usize & 63] as char);
        out.push(B64_ALPHABET[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 {
            B64_ALPHABET[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            B64_ALPHABET[n as usize & 63] as char
        } else {
            '='
        });
    }
    out
}

fn b64_decode(s: &str) -> Result<Vec<u8>, ()> {
    let bytes = s.as_bytes();
    let pad = bytes.iter().rev().take_while(|&&c| c == b'=').count();
    if pad > 2 {
        return Err(());
    }
    let body = &bytes[..bytes.len() - pad];
    if body.is_empty() && pad > 0 {
        return Err(());
    }
    if body.len() % 4 == 1 {
        return Err(());
    }
    let val = |c: u8| -> Result<u32, ()> {
        match c {
            b'A'..=b'Z' => Ok(u32::from(c - b'A')),
            b'a'..=b'z' => Ok(u32::from(c - b'a' + 26)),
            b'0'..=b'9' => Ok(u32::from(c - b'0' + 52)),
            b'+' | b'-' => Ok(62),
            b'/' | b'_' => Ok(63),
            _ => Err(()),
        }
    };
    let mut out = Vec::with_capacity(body.len() * 3 / 4 + 3);
    let mut acc: u32 = 0;
    let mut nbits: u32 = 0;
    for &c in body {
        acc = (acc << 6) | val(c)?;
        nbits += 6;
        if nbits >= 8 {
            nbits -= 8;
            out.push((acc >> nbits) as u8);
        }
    }
    Ok(out)
}

fn encode_cursor(created_at: chrono::DateTime<chrono::Utc>, id: uuid::Uuid) -> String {
    let raw = format!(
        "{}|{id}",
        open_engage_engine::import_engine::format_ts(created_at)
    );
    b64_encode(raw.as_bytes())
}

fn decode_cursor(s: &str) -> Result<(chrono::DateTime<chrono::Utc>, uuid::Uuid), Response> {
    let bad = || problem(422, "invalid_cursor", "malformed cursor");
    let decoded = b64_decode(s).map_err(|_| bad())?;
    let text = String::from_utf8(decoded).map_err(|_| bad())?;
    let (ts, id) = text.split_once('|').ok_or_else(bad)?;
    let dt = chrono::DateTime::parse_from_rfc3339(ts)
        .map(|d| d.with_timezone(&chrono::Utc))
        .map_err(|_| bad())?;
    let uid = id.parse::<uuid::Uuid>().map_err(|_| bad())?;
    Ok((dt, uid))
}

fn parse_limit(q: &serde_json::Map<String, Value>) -> Result<i64, Response> {
    match q.get("limit") {
        None => Ok(50),
        Some(v) => {
            let n = v
                .as_i64()
                .ok_or_else(|| problem(422, "invalid_payload", "limit must be an integer"))?;
            if !(1..=200).contains(&n) {
                return Err(problem_errors(
                    422,
                    "invalid_payload",
                    "limit must be 1..200",
                    vec![FieldError {
                        field: "limit".into(),
                        code: "invalid_payload".into(),
                        message: "limit must be 1..200".into(),
                    }],
                ));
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

async fn svc_or_internal() -> Result<&'static crate::services::Services, Response> {
    services().await.map_err(|_| internal())
}

// ---------------------------------------------------------------------------
// GET list / detail
// ---------------------------------------------------------------------------

async fn list_imports(request: Request) -> Response {
    if let Err(resp) = authorize(&request, Scope::ImportManage)
        .await
        .map_err(auth_problem)
    {
        return resp;
    }
    let svc = match svc_or_internal().await {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let q = query_map(request.uri().query().unwrap_or(""));
    let limit = match parse_limit(&q) {
        Ok(n) => n,
        Err(resp) => return resp,
    };
    let cursor = match q.get("cursor") {
        Some(Value::String(s)) if !s.is_empty() => match decode_cursor(s) {
            Ok(c) => Some(c),
            Err(resp) => return resp,
        },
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
    let mut rows = match db::list_jobs(&svc.pool, &filter).await {
        Ok(r) => r,
        Err(_) => return internal(),
    };
    let next_cursor = if rows.len() as i64 > limit {
        rows.truncate(limit as usize);
        rows.last()
            .map(|j| encode_cursor(j.created_at, j.import_id))
    } else {
        None
    };
    let data: Vec<Value> = rows.iter().map(|j| job_json(j, None)).collect();
    Response::new(Json(
        serde_json::json!({"data": data, "next_cursor": next_cursor}),
    ))
}

async fn get_job_required(
    svc: &crate::services::Services,
    id_str: &str,
) -> Result<(uuid::Uuid, db::ImportJob, Vec<db::ImportFile>), Response> {
    let id: uuid::Uuid = id_str.parse().map_err(|_| not_found())?;
    let job = db::get_job(&svc.pool, id)
        .await
        .map_err(|_| internal())?
        .ok_or_else(not_found)?;
    let files = db::get_files(&svc.pool, id).await.map_err(|_| internal())?;
    Ok((id, job, files))
}

async fn get_import(Params(id): Params<String>, request: Request) -> Response {
    if let Err(resp) = authorize(&request, Scope::ImportManage)
        .await
        .map_err(auth_problem)
    {
        return resp;
    }
    let svc = match svc_or_internal().await {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    match get_job_required(svc, &id).await {
        Ok((_id, job, files)) => Response::new(Json(job_json(&job, Some(&files)))),
        Err(resp) => resp,
    }
}

// ---------------------------------------------------------------------------
// pause / resume / cancel
// ---------------------------------------------------------------------------

async fn audit_transition(
    pool: &sqlx::PgPool,
    event_type: &str,
    principal: &Principal,
    from: &str,
    to: &str,
    import_id: uuid::Uuid,
) {
    if let Ok(mut conn) = pool.acquire().await {
        let _ = db::insert_audit(
            &mut conn,
            event_type,
            "api_key",
            Some(&principal.actor),
            Some("import"),
            Some(&import_id.to_string()),
            &serde_json::json!({"import_id": import_id.to_string(), "from": from, "to": to}),
        )
        .await;
    }
}

async fn pause_import(Params(id): Params<String>, request: Request) -> Response {
    let principal = match authorize(&request, Scope::ImportManage)
        .await
        .map_err(auth_problem)
    {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let svc = match svc_or_internal().await {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let (iid, job, _files) = match get_job_required(svc, &id).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let mut conn = match svc.pool.acquire().await {
        Ok(c) => c,
        Err(_) => return internal(),
    };
    let ok = match db::set_state(&mut conn, iid, &["pending", "running"], "paused").await {
        Ok(b) => b,
        Err(_) => return internal(),
    };
    if !ok {
        return problem(
            409,
            "import_invalid_state",
            "only pending/running jobs can be paused",
        );
    }
    audit_transition(
        &svc.pool,
        "import.paused",
        &principal,
        &job.state,
        "paused",
        iid,
    )
    .await;
    match get_job_required(svc, &id).await {
        Ok((_, job, files)) => Response::new(Json(job_json(&job, Some(&files)))),
        Err(resp) => resp,
    }
}

async fn resume_import(Params(id): Params<String>, request: Request) -> Response {
    let principal = match authorize(&request, Scope::ImportManage)
        .await
        .map_err(auth_problem)
    {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let svc = match svc_or_internal().await {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let (iid, job, _files) = match get_job_required(svc, &id).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if !matches!(job.state.as_str(), "paused" | "failed") {
        return problem(
            409,
            "import_invalid_state",
            "only paused/failed jobs can be resumed",
        );
    }
    let rt = ImportRuntime::from_config(&svc.pool, &svc.config).await;
    let mut conn = match svc.pool.acquire().await {
        Ok(c) => c,
        Err(_) => return internal(),
    };
    let mut tx = match conn.begin().await {
        Ok(tx) => tx,
        Err(_) => return internal(),
    };
    let active = match db::lock_and_count_active(&mut tx).await {
        Ok(n) => n,
        Err(_) => return internal(),
    };
    if active >= rt.max_concurrent {
        let _ = tx.rollback().await;
        return problem(
            409,
            "import_concurrent_limit_reached",
            "too many active imports",
        );
    }
    let fresh = match db::get_job_conn(&mut tx, iid).await {
        Ok(Some(j)) => j,
        Ok(None) => {
            let _ = tx.rollback().await;
            return not_found();
        }
        Err(_) => return internal(),
    };
    if !matches!(fresh.state.as_str(), "paused" | "failed") {
        let _ = tx.rollback().await;
        return problem(
            409,
            "import_invalid_state",
            "only paused/failed jobs can be resumed",
        );
    }
    if db::enqueue_import_job(&mut tx, iid).await.is_err() {
        return internal();
    }
    let _ = db::insert_audit(
        &mut tx,
        "import.resumed",
        "api_key",
        Some(&principal.actor),
        Some("import"),
        Some(&iid.to_string()),
        &serde_json::json!({"import_id": iid.to_string(), "from": fresh.state, "to": "pending"}),
    )
    .await;
    if tx.commit().await.is_err() {
        return internal();
    }
    match get_job_required(svc, &id).await {
        Ok((_, job, files)) => Response::new(Json(job_json(&job, Some(&files)))),
        Err(resp) => resp,
    }
}

async fn cancel_import(Params(id): Params<String>, request: Request) -> Response {
    let principal = match authorize(&request, Scope::ImportManage)
        .await
        .map_err(auth_problem)
    {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let svc = match svc_or_internal().await {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let (iid, job, _files) = match get_job_required(svc, &id).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if job.state == "cancelled" {
        return Response::new(Json(job_json(&job, Some(&_files))));
    }
    if matches!(job.state.as_str(), "completed" | "failed") {
        return problem(
            409,
            "import_invalid_state",
            "completed/failed jobs cannot be cancelled",
        );
    }
    let mut conn = match svc.pool.acquire().await {
        Ok(c) => c,
        Err(_) => return internal(),
    };
    let ok = match db::set_state(
        &mut conn,
        iid,
        &["pending", "running", "paused"],
        "cancelled",
    )
    .await
    {
        Ok(b) => b,
        Err(_) => return internal(),
    };
    if !ok {
        return problem(
            409,
            "import_invalid_state",
            "job cannot be cancelled in its current state",
        );
    }
    audit_transition(
        &svc.pool,
        "import.cancelled",
        &principal,
        &job.state,
        "cancelled",
        iid,
    )
    .await;
    match get_job_required(svc, &id).await {
        Ok((_, job, files)) => Response::new(Json(job_json(&job, Some(&files)))),
        Err(resp) => resp,
    }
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

fn parse_errors_query(q: &serde_json::Map<String, Value>) -> Result<ErrorsQuery, Response> {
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

async fn list_errors(Params(id): Params<String>, request: Request) -> Response {
    if let Err(resp) = authorize(&request, Scope::ImportManage)
        .await
        .map_err(auth_problem)
    {
        return resp;
    }
    let svc = match svc_or_internal().await {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let q = query_map(request.uri().query().unwrap_or(""));
    let parsed = match parse_errors_query(&q) {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let iid = match get_job_required(svc, &id).await {
        Ok((iid, _job, _files)) => iid,
        Err(resp) => return resp,
    };
    let mut rows = match db::list_errors(
        &svc.pool,
        iid,
        parsed.error_code.as_deref(),
        parsed.file_index,
        parsed.row_min,
        parsed.row_max,
        parsed.cursor,
        parsed.limit + 1,
    )
    .await
    {
        Ok(r) => r,
        Err(_) => return internal(),
    };
    let next_cursor = if rows.len() as i64 > parsed.limit {
        rows.truncate(parsed.limit as usize);
        rows.last().map(|e| encode_cursor(e.created_at, e.error_id))
    } else {
        None
    };
    let data: Vec<Value> = rows.iter().map(error_json).collect();
    Response::new(Json(
        serde_json::json!({"data": data, "next_cursor": next_cursor}),
    ))
}

async fn export_errors(Params(id): Params<String>, request: Request) -> Response {
    let principal = match authorize(&request, Scope::ImportManage)
        .await
        .map_err(auth_problem)
    {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let svc = match svc_or_internal().await {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let q = query_map(request.uri().query().unwrap_or(""));
    let format = q
        .get("format")
        .and_then(|v| v.as_str())
        .unwrap_or("csv")
        .to_string();
    if format != "csv" && format != "jsonl" {
        return problem_errors(
            422,
            "invalid_payload",
            "format must be csv or jsonl",
            vec![FieldError {
                field: "format".into(),
                code: "invalid_payload".into(),
                message: "format must be csv or jsonl".into(),
            }],
        );
    }
    let iid = match get_job_required(svc, &id).await {
        Ok((iid, _job, _files)) => iid,
        Err(resp) => return resp,
    };
    let error_code = q
        .get("error_code")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    let rows = match db::list_all_errors(&svc.pool, iid, error_code.as_deref(), 5_000_000).await {
        Ok(r) => r,
        Err(_) => return internal(),
    };
    if let Ok(mut conn) = svc.pool.acquire().await {
        let _ = db::insert_audit(
            &mut conn,
            "import.errors_exported",
            "api_key",
            Some(&principal.actor),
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
    Response::new(body_text)
        .with_header("content-type", content_type)
        .with_header(
            "content-disposition",
            format!("attachment; filename=\"import-{iid}-errors.{ext}\""),
        )
        .with_header("x-content-type-options", "nosniff")
        .with_header("cache-control", "no-store")
}

async fn get_report(Params(id): Params<String>, request: Request) -> Response {
    if let Err(resp) = authorize(&request, Scope::ImportManage)
        .await
        .map_err(auth_problem)
    {
        return resp;
    }
    let svc = match svc_or_internal().await {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let (iid, job, _files) = match get_job_required(svc, &id).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if job.state != "completed" {
        return problem(
            409,
            "import_report_not_ready",
            "report is available after completion",
        );
    }
    if job.dry_run {
        return match job.report {
            Some(r) => Response::new(Json(r)),
            None => problem(
                409,
                "import_report_not_ready",
                "report is available after completion",
            ),
        };
    }
    let rt = ImportRuntime::from_config(&svc.pool, &svc.config).await;
    match open_engage_engine::import_engine::recompute_and_store_parity(&svc.pool, &rt, iid).await {
        Ok(report) => Response::new(Json(report)),
        Err(e) => problem_from(e),
    }
}
