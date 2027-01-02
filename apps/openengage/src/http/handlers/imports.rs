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
use laravel::container::Inject;
use laravel::http::middleware::{LimitBody, LimitUploads, Timeout};
use laravel::prelude::*;
use open_engage_contracts::{FieldError, ProblemDetails};
use open_engage_domain::Scope;
use open_engage_engine::import_engine::{
    ImportError, ImportRuntime, StagedFile, create_import, error_json, format_errors_csv,
    format_errors_jsonl, job_json,
};
use open_engage_storage::imports as db;
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::Acquire;

use super::common::{
    auth_problem, b64_decode, b64_encode, internal, percent_decode, svc_or_internal,
};
use crate::http::auth::{Principal, authorize};
use crate::http::handlers::problem_response;
use crate::services::ServiceState;

const MAX_BUFFERED_BODY: usize = 512 * 1024 * 1024;

async fn list_presets(state: Inject<ServiceState>, request: Request) -> Response {
    if let Err(resp) = authorize(&request, Scope::Read, &state)
        .await
        .map_err(auth_problem)
    {
        return resp;
    }
    Response::new(Json(serde_json::json!({
        "presets": open_engage_engine::import_engine::presets::catalog(),
        "groups": [
            {"provider":"generic","label":"Generic formats"}
        ]
    })))
}

async fn preview_mapping_handler(state: Inject<ServiceState>, request: Request) -> Response {
    if let Err(resp) = authorize(&request, Scope::Read, &state)
        .await
        .map_err(auth_problem)
    {
        return resp;
    }
    let content_type = request.header("content-type").unwrap_or("");
    if !content_type.contains("application/json") {
        return problem(
            415,
            "unsupported_media_type",
            "preview requires application/json",
        );
    }
    let bytes = request.content().map(|c| &c[..]).unwrap_or(&[]);
    if bytes.len() > 1_200_000 {
        return problem(413, "payload_too_large", "preview body too large");
    }
    let value: Value = match serde_json::from_slice(bytes) {
        Ok(v) => v,
        Err(_) => return problem(400, "invalid_json", "request body is not valid JSON"),
    };
    let obj = match value.as_object() {
        Some(o) => o,
        None => return problem(422, "invalid_payload", "body must be a JSON object"),
    };
    if let Some(key) = obj
        .keys()
        .find(|key| !matches!(key.as_str(), "mapping" | "sample"))
    {
        return problem(422, "invalid_payload", &format!("unknown field {key}"));
    }
    let mapping = match obj.get("mapping").and_then(Value::as_str) {
        Some(m) if !m.trim().is_empty() => m,
        _ => return problem(422, "invalid_payload", "mapping is required"),
    };
    let sample = obj.get("sample").and_then(Value::as_str).unwrap_or("");
    if sample.len() > 65_536 {
        return problem(413, "payload_too_large", "sample exceeds 64 KiB");
    }
    match open_engage_engine::import_engine::preview_mapping(mapping.as_bytes(), sample) {
        Ok(preview) => Response::new(Json(preview)),
        Err(error) => problem_from(error),
    }
}

pub fn register(route: &mut Router) {
    route
        .post("/imports", create_import_handler)
        .middleware(LimitBody::bytes(MAX_BUFFERED_BODY))
        .middleware(LimitUploads::bytes(MAX_BUFFERED_BODY))
        .middleware(Timeout::after(Duration::from_secs(3600)));
    route.get("/imports", list_imports);
    route.get("/imports/presets", list_presets);
    route.post("/imports/preview", preview_mapping_handler);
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

fn not_found() -> Response {
    problem(404, "import_not_found", "import not found")
}

/// Auth for `create`: the raw axum request has not been turned into a
/// laravel `Request` (its extractor would consume the multipart body), so
/// header auth (API key or console session + CSRF) is shared via
/// `auth::authorize_raw_headers`.
async fn authorize_headers(
    headers: &laravel::http::HeaderMap,
    state: &ServiceState,
) -> Result<Principal, Response> {
    crate::http::auth::authorize_raw_headers(headers, Scope::ImportManage, state)
        .await
        .map_err(auth_problem)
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

const MAX_EXPANDED_IMPORT_BYTES: usize = 64 * 1024 * 1024;

fn is_zip(file_name: &str, content: &[u8]) -> bool {
    let lower = file_name.to_lowercase();
    lower.ends_with(".zip") || (content.len() >= 4 && &content[0..4] == b"PK\x03\x04")
}

fn is_gzip(file_name: &str, content: &[u8]) -> bool {
    let lower = file_name.to_lowercase();
    (lower.ends_with(".gz") || lower.ends_with(".gzip"))
        || (content.len() >= 2 && content[0] == 0x1f && content[1] == 0x8b)
}

/// Parse one gzip member header starting at `pos`; returns the offset where
/// the deflate stream begins.
fn gzip_member_header_end(bytes: &[u8], pos: usize) -> Result<usize, String> {
    if bytes.len() < pos + 18
        || bytes[pos] != 0x1f
        || bytes[pos + 1] != 0x8b
        || bytes[pos + 2] != 0x08
    {
        return Err("invalid gzip header".to_string());
    }
    let flags = bytes[pos + 3];
    if flags & 0xe0 != 0 {
        return Err("unsupported gzip flags".to_string());
    }
    let mut p = pos + 10;
    if flags & 0x04 != 0 {
        if p + 2 > bytes.len() {
            return Err("truncated gzip extra field".to_string());
        }
        let xlen = u16::from_le_bytes([bytes[p], bytes[p + 1]]) as usize;
        p += 2 + xlen;
        if p > bytes.len() {
            return Err("truncated gzip extra field".to_string());
        }
    }
    for mask in [0x08u8, 0x10u8] {
        if flags & mask != 0 {
            while p < bytes.len() && bytes[p] != 0 {
                p += 1;
            }
            if p >= bytes.len() {
                return Err("truncated gzip header string".to_string());
            }
            p += 1;
        }
    }
    if flags & 0x02 != 0 {
        p += 2;
    }
    if p > bytes.len() {
        return Err("truncated gzip stream".to_string());
    }
    Ok(p)
}

/// Streaming bounded gzip decode (multi-member aware): inflates each member
/// in fixed-size chunks straight to `dest`, verifying per-member CRC32/ISIZE
/// and enforcing the expanded-size cap without holding the output in memory.
/// Returns (expanded byte count, SHA-256 hex of the decoded bytes).
fn decode_gzip_bounded_to_path(bytes: &[u8], dest: &Path) -> Result<(i64, String), String> {
    use miniz_oxide::inflate::TINFLStatus;
    use miniz_oxide::inflate::core::{DecompressorOxide, decompress, inflate_flags};
    use std::io::Write as _;

    let mut out_file = std::fs::File::create(dest).map_err(|e| e.to_string())?;
    let mut hasher = Sha256::new();
    let mut total_out: u64 = 0;
    let mut pos = 0usize;
    let mut out_buf = vec![0u8; 64 * 1024];
    while pos < bytes.len() {
        let data_start = gzip_member_header_end(bytes, pos)?;
        let mut decompressor = DecompressorOxide::new();
        let mut crc = crc32fast::Hasher::new();
        let mut member_out: u64 = 0;
        let mut consumed_total: usize = 0;
        loop {
            let input = &bytes[data_start + consumed_total..];
            let (status, read, written) = decompress(
                &mut decompressor,
                input,
                &mut out_buf,
                0,
                inflate_flags::TINFL_FLAG_USING_NON_WRAPPING_OUTPUT_BUF,
            );
            consumed_total += read;
            if written > 0 {
                let chunk = &out_buf[..written];
                hasher.update(chunk);
                crc.update(chunk);
                member_out += written as u64;
                total_out += written as u64;
                if total_out > MAX_EXPANDED_IMPORT_BYTES as u64 {
                    return Err("expanded import exceeds size limit".to_string());
                }
                out_file.write_all(chunk).map_err(|e| e.to_string())?;
            }
            match status {
                TINFLStatus::Done => break,
                TINFLStatus::HasMoreOutput => {
                    if read == 0 && written == 0 {
                        return Err("malformed gzip stream".to_string());
                    }
                }
                _ => return Err("malformed gzip stream".to_string()),
            }
        }
        let trailer = data_start + consumed_total;
        if trailer + 8 > bytes.len() {
            return Err("truncated gzip trailer".to_string());
        }
        let expected_crc = u32::from_le_bytes([
            bytes[trailer],
            bytes[trailer + 1],
            bytes[trailer + 2],
            bytes[trailer + 3],
        ]);
        let expected_size = u32::from_le_bytes([
            bytes[trailer + 4],
            bytes[trailer + 5],
            bytes[trailer + 6],
            bytes[trailer + 7],
        ]);
        if crc.finalize() != expected_crc {
            return Err("gzip CRC mismatch".to_string());
        }
        if (member_out & 0xffff_ffff) as u32 != expected_size {
            return Err("gzip size mismatch".to_string());
        }
        pos = trailer + 8;
    }
    if pos == 0 {
        return Err("invalid gzip header".to_string());
    }
    out_file.flush().map_err(|e| e.to_string())?;
    Ok((total_out as i64, hex::encode(hasher.finalize())))
}

fn cleanup_staging(dir: Option<&Path>, staged: &[StagedFile]) {
    for s in staged {
        let _ = std::fs::remove_file(&s.staging_path);
    }
    if let Some(d) = dir {
        let _ = std::fs::remove_dir_all(d);
    }
}

async fn create_import_handler(state: Inject<ServiceState>, request: AxumRequest) -> Response {
    let headers = request.headers().clone();
    let principal = match authorize_headers(&headers, &state).await {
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
    // Declared per-file checksums arrive as file_sha256_<index> fields
    // (browsers cannot set per-part headers through FormData).
    let mut declared_by_index: std::collections::HashMap<usize, String> = Default::default();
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
            name if name.starts_with("file_sha256_") => {
                if let Some(index) = name
                    .strip_prefix("file_sha256_")
                    .and_then(|suffix| suffix.parse::<usize>().ok())
                {
                    let declared = String::from_utf8_lossy(&part.content).trim().to_string();
                    if !declared.is_empty() {
                        declared_by_index.insert(index, declared);
                    }
                }
            }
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
    let svc = match state.get().await {
        Ok(s) => s,
        Err(_) => return internal(),
    };
    let pool = &svc.pool;
    let rt = match ImportRuntime::from_config(pool, &svc.config).await {
        Ok(runtime) => runtime,
        Err(error) => return problem_from(error),
    };

    // Real runs linked to a completed dry run may omit file parts: the dry
    // job's staged files are copied (never moved) under fingerprint checks.
    let mut staged: Vec<StagedFile> = Vec::new();
    if file_parts.is_empty() {
        let dry_run_id = options
            .get("dry_run_id")
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<uuid::Uuid>().ok());
        let reused = match dry_run_id {
            Some(dry_id) => match db::get_files(pool, dry_id).await {
                Ok(files) if !files.is_empty() => Some(
                    files
                        .iter()
                        .map(|f| StagedFile {
                            file_name: f.file_name.clone(),
                            size_bytes: f.size_bytes,
                            sha256: f.sha256.clone(),
                            staging_path: PathBuf::from(&f.storage_path),
                            declared_sha256: Some(f.sha256.clone()),
                            raw_sha256: None,
                            copy_only: true,
                        })
                        .collect::<Vec<_>>(),
                ),
                _ => None,
            },
            None => None,
        };
        match reused {
            Some(files) => staged = files,
            None => {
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
        }
    }
    let staging_dir_path = if staged.is_empty() {
        let dir = rt
            .import_dir
            .join(format!(".staging-{}", uuid::Uuid::now_v7()));
        if std::fs::create_dir_all(&dir).is_err() {
            return internal();
        }
        Some(dir)
    } else {
        None
    };
    let staging_dir = staging_dir_path.as_deref();
    for (i, part) in file_parts.iter().enumerate() {
        let Some(staging_dir) = staging_dir else {
            break;
        };
        let raw_name = part.file_name.clone().unwrap_or_else(|| "file".to_string());
        if is_zip(&raw_name, &part.content) {
            cleanup_staging(Some(staging_dir), &staged);
            return problem(
                415,
                "unsupported_media_type",
                "only CSV/NDJSON uploads (plain or gzip-compressed) are accepted; zip archives are not supported",
            );
        }
        let path: PathBuf = staging_dir.join(format!("{i}.bin"));
        let (stored_name, size_bytes, sha256_hex) = if is_gzip(&raw_name, &part.content) {
            let stripped = raw_name
                .strip_suffix(".gzip")
                .or_else(|| raw_name.strip_suffix(".gz"))
                .unwrap_or(&raw_name)
                .to_string();
            match decode_gzip_bounded_to_path(&part.content, &path) {
                Ok((size, sha)) => (stripped, size, sha),
                Err(detail) => {
                    cleanup_staging(Some(staging_dir), &staged);
                    return problem_errors(
                        422,
                        "invalid_payload",
                        &format!("gzip decode failed: {detail}"),
                        vec![FieldError {
                            field: "file".into(),
                            code: "import_file_malformed".into(),
                            message: detail,
                        }],
                    );
                }
            }
        } else {
            if std::fs::write(&path, &part.content).is_err() {
                cleanup_staging(Some(staging_dir), &staged);
                return internal();
            }
            (
                raw_name.clone(),
                part.content.len() as i64,
                hex::encode(Sha256::digest(&part.content)),
            )
        };
        staged.push(StagedFile {
            file_name: stored_name,
            size_bytes,
            sha256: sha256_hex,
            staging_path: path,
            declared_sha256: declared_by_index
                .get(&i)
                .cloned()
                .or_else(|| part.declared_sha256.clone()),
            raw_sha256: Some(hex::encode(Sha256::digest(&part.content))),
            copy_only: false,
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
            if let Some(dir) = staging_dir_path.as_deref() {
                let _ = std::fs::remove_dir(dir);
            }
            let files = match db::get_files(pool, job.import_id).await {
                Ok(f) => f,
                Err(_) => return internal(),
            };
            Response::new(Json(job_json(&job, Some(&files))))
                .with_status(201)
                .with_header("location", format!("/v1/imports/{}", job.import_id))
        }
        Err(e) => {
            if let Some(dir) = staging_dir_path.as_deref() {
                let _ = std::fs::remove_dir_all(dir);
            }
            problem_from(e)
        }
    }
}

// ---------------------------------------------------------------------------
// Cursor + query helpers (copied semantics from the axum version)
// ---------------------------------------------------------------------------

fn encode_cursor(created_at: chrono::DateTime<chrono::Utc>, id: uuid::Uuid) -> String {
    let raw = format!(
        "{}|{id}",
        open_engage_engine::import_engine::format_ts(created_at)
    );
    b64_encode(raw.as_bytes())
}

fn decode_cursor(s: &str) -> Result<(chrono::DateTime<chrono::Utc>, uuid::Uuid), Response> {
    let bad = || problem(422, "invalid_cursor", "malformed cursor");
    let decoded = b64_decode(s).ok_or_else(bad)?;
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

// ---------------------------------------------------------------------------
// GET list / detail
// ---------------------------------------------------------------------------

async fn list_imports(state: Inject<ServiceState>, request: Request) -> Response {
    if let Err(resp) = authorize(&request, Scope::Read, &state)
        .await
        .map_err(auth_problem)
    {
        return resp;
    }
    let svc = match svc_or_internal(&state).await {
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

async fn get_import(
    Params(id): Params<String>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    if let Err(resp) = authorize(&request, Scope::Read, &state)
        .await
        .map_err(auth_problem)
    {
        return resp;
    }
    let svc = match svc_or_internal(&state).await {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    match get_job_required(&svc, &id).await {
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

async fn pause_import(
    Params(id): Params<String>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    let principal = match authorize(&request, Scope::ImportManage, &state)
        .await
        .map_err(auth_problem)
    {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let svc = match svc_or_internal(&state).await {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let (iid, job, _files) = match get_job_required(&svc, &id).await {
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
    match get_job_required(&svc, &id).await {
        Ok((_, job, files)) => Response::new(Json(job_json(&job, Some(&files)))),
        Err(resp) => resp,
    }
}

async fn resume_import(
    Params(id): Params<String>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    let principal = match authorize(&request, Scope::ImportManage, &state)
        .await
        .map_err(auth_problem)
    {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let svc = match svc_or_internal(&state).await {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let (iid, job, _files) = match get_job_required(&svc, &id).await {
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
    let rt = match ImportRuntime::from_config(&svc.pool, &svc.config).await {
        Ok(runtime) => runtime,
        Err(error) => return problem_from(error),
    };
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
    match get_job_required(&svc, &id).await {
        Ok((_, job, files)) => Response::new(Json(job_json(&job, Some(&files)))),
        Err(resp) => resp,
    }
}

async fn cancel_import(
    Params(id): Params<String>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    let principal = match authorize(&request, Scope::ImportManage, &state)
        .await
        .map_err(auth_problem)
    {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let svc = match svc_or_internal(&state).await {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let (iid, job, _files) = match get_job_required(&svc, &id).await {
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
    match get_job_required(&svc, &id).await {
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

async fn list_errors(
    Params(id): Params<String>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    if let Err(resp) = authorize(&request, Scope::Read, &state)
        .await
        .map_err(auth_problem)
    {
        return resp;
    }
    let svc = match svc_or_internal(&state).await {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let q = query_map(request.uri().query().unwrap_or(""));
    let parsed = match parse_errors_query(&q) {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let iid = match get_job_required(&svc, &id).await {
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

async fn export_errors(
    Params(id): Params<String>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    let principal = match authorize(&request, Scope::Read, &state)
        .await
        .map_err(auth_problem)
    {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let svc = match svc_or_internal(&state).await {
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
    let iid = match get_job_required(&svc, &id).await {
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

async fn get_report(
    Params(id): Params<String>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    if let Err(resp) = authorize(&request, Scope::Read, &state)
        .await
        .map_err(auth_problem)
    {
        return resp;
    }
    let svc = match svc_or_internal(&state).await {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let (iid, job, _files) = match get_job_required(&svc, &id).await {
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
    let rt = match ImportRuntime::from_config(&svc.pool, &svc.config).await {
        Ok(runtime) => runtime,
        Err(error) => return problem_from(error),
    };
    match open_engage_engine::import_engine::recompute_and_store_parity(&svc.pool, &rt, iid).await {
        Ok(report) => Response::new(Json(report)),
        Err(e) => problem_from(e),
    }
}
