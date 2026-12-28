//! privacy handlers: erasure saga API, DSAR access export, retention purge,
//! and DELETE /profiles/{user_id} (erasure create). Ported from the axum
//! `apps/api` privacy routes. Scope checks happen before any existence
//! check (SEC-022: no existence oracle); each handler preserves the axum
//! ordering (create_erasure parses the body first, DSAR/purge authorize
//! first) and status codes.

use laravel::prelude::*;
use open_engage_contracts::{FieldError, ProblemDetails, codes};
use open_engage_domain::Scope;
use open_engage_engine::security as sec;
use open_engage_storage::security as store;
use serde_json::{Value, json};

use super::problem_response;
use crate::http::auth::{Principal, authorize};
use crate::services::services;

fn prob(status: u16, code: &str, title: &str, detail: &str) -> Response {
    problem_response(status, code, title, detail)
}

fn internal() -> Response {
    prob(
        500,
        "internal_error",
        "Internal Server Error",
        "internal error",
    )
}

fn invalid_payload() -> Response {
    prob(
        422,
        codes::INVALID_PAYLOAD,
        "Invalid payload",
        "Request body failed validation.",
    )
}

fn json_resp(value: Value, status: u16) -> Response {
    Response::new(Json(value)).with_status(status)
}

/// Map an `auth::authorize` failure (401/403) to a Problem Details response.
fn auth_problem(err: laravel::Error) -> Response {
    match err.status().as_u16() {
        401 => prob(401, codes::UNAUTHORIZED, "Unauthorized", &err.to_string()),
        403 => prob(
            403,
            codes::INSUFFICIENT_SCOPE,
            "Forbidden",
            &err.to_string(),
        ),
        _ => internal(),
    }
}

async fn authorize_scope(request: &Request, scope: Scope) -> Result<Principal, Response> {
    authorize(request, scope).await.map_err(auth_problem)
}

fn map_err(e: sec::SecurityError) -> Response {
    match e {
        sec::SecurityError::NotFound(code) => {
            prob(404, &code, "Not found", "No such resource exists.")
        }
        sec::SecurityError::Conflict(code) => prob(
            409,
            &code,
            "Conflict",
            "A conflicting request is in progress.",
        ),
        sec::SecurityError::Erased => {
            prob(410, codes::USER_ERASED, "Gone", "The user has been erased.")
        }
        sec::SecurityError::InvalidInput(detail) => {
            let problem = ProblemDetails::new(
                422,
                codes::INVALID_PAYLOAD,
                "Invalid payload",
                "Request body failed validation.",
            )
            .with_errors(vec![FieldError {
                field: String::new(),
                code: codes::INVALID_PAYLOAD.to_string(),
                message: detail,
            }]);
            Response::new(Json(problem))
                .with_status(422)
                .with_header("content-type", "application/problem+json")
        }
        sec::SecurityError::KdlUnavailable => prob(
            503,
            codes::SERVICE_UNAVAILABLE,
            "Service Unavailable",
            "Key ledger unavailable.",
        ),
        _ => internal(),
    }
}

fn svc_or_internal(
    svc: Result<&'static crate::services::Services, laravel::Error>,
) -> Result<&'static crate::services::Services, Response> {
    svc.map_err(|_| internal())
}

/// Read the JSON body as an object, rejecting unknown keys (axum used
/// `#[serde(deny_unknown_fields)]`). Any failure is 422 invalid_payload.
fn json_object(
    request: &Request,
    allowed: &[&str],
) -> Result<serde_json::Map<String, Value>, Response> {
    let value: Value = request.json().map_err(|_| invalid_payload())?;
    let object = match value {
        Value::Object(map) => map,
        _ => return Err(invalid_payload()),
    };
    if object.keys().any(|k| !allowed.contains(&k.as_str())) {
        return Err(invalid_payload());
    }
    Ok(object)
}

fn optional_string(
    object: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<Option<String>, Response> {
    match object.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(_) => Err(invalid_payload()),
    }
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                let hex = |b: u8| -> Option<u8> {
                    match b {
                        b'0'..=b'9' => Some(b - b'0'),
                        b'a'..=b'f' => Some(b - b'a' + 10),
                        b'A'..=b'F' => Some(b - b'A' + 10),
                        _ => None,
                    }
                };
                match (hex(bytes[i + 1]), hex(bytes[i + 2])) {
                    (Some(hi), Some(lo)) => {
                        out.push(hi * 16 + lo);
                        i += 3;
                    }
                    _ => {
                        out.push(bytes[i]);
                        i += 1;
                    }
                }
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn query_param(request: &Request, name: &str) -> Option<String> {
    let query = request.uri().query()?;
    for pair in query.split('&') {
        let (key, value) = match pair.split_once('=') {
            Some((k, v)) => (k, v),
            None => (pair, ""),
        };
        if percent_decode(key) == name {
            return Some(percent_decode(value));
        }
    }
    None
}

/// `limit` query param: default 50, clamped 1..=200 (axum behaviour).
/// A non-numeric value is 422 invalid_payload.
fn query_limit(request: &Request) -> Result<i64, Response> {
    match query_param(request, "limit") {
        None => Ok(50),
        Some(raw) => match raw.parse::<i64>() {
            Ok(n) => Ok(n.clamp(1, 200)),
            Err(_) => Err(invalid_payload()),
        },
    }
}

fn route_param<'a>(request: &'a Request, name: &str) -> &'a str {
    request.route(name).unwrap_or_default()
}

pub fn erasure_json(req: &store::DeletionRequestRow, steps: &[store::StepRow]) -> Value {
    let canary = if req.canary_result.as_object().is_some_and(|m| m.is_empty()) {
        Value::Null
    } else {
        match &req.canary_result {
            Value::Object(_) => req.canary_result.clone(),
            _ => Value::Null,
        }
    };
    json!({
        "request_id": req.request_id.to_string(),
        "user_id": req.user_id,
        "related_user_ids": req.related_user_ids,
        "status": req.status,
        "reason": req.reason,
        "requested_by": req.requested_by,
        "requested_at": req.requested_at,
        "started_at": req.started_at,
        "key_destroyed_at": req.key_destroyed_at,
        "completed_at": req.completed_at,
        "canary_result": canary,
        "audit_bundle": req.audit_bundle,
        "error": req.error,
        "updated_at": req.updated_at,
        "steps": steps.iter().map(|s| json!({
            "step_name": s.step_name,
            "step_order": s.step_order,
            "status": s.status,
            "attempts": s.attempts,
            "result": s.result,
            "error": s.error,
            "started_at": s.started_at,
            "completed_at": s.completed_at,
            "updated_at": s.updated_at,
        })).collect::<Vec<_>>(),
    })
}

async fn create_erasure_inner(
    principal: &Principal,
    user_id: &str,
    reason: &str,
) -> Result<Response, Response> {
    let svc = svc_or_internal(services().await)?;
    let caller = principal.actor.clone();
    match sec::create_erasure(&svc.pool, &caller, user_id, reason).await {
        Ok((req, steps)) => Ok(json_resp(erasure_json(&req, &steps), 202)),
        Err(e) => Err(map_err(e)),
    }
}

async fn create_erasure(request: Request) -> laravel::Result<Response> {
    // Axum order: body validation before authentication.
    let object = match json_object(&request, &["user_id", "reason", "metadata"]) {
        Ok(o) => o,
        Err(resp) => return Ok(resp),
    };
    let user_id = match object.get("user_id") {
        Some(Value::String(s)) => s.clone(),
        _ => return Ok(invalid_payload()),
    };
    let reason = match optional_string(&object, "reason") {
        Ok(r) => r.unwrap_or_else(|| "user_request".to_string()),
        Err(resp) => return Ok(resp),
    };
    let principal = match authorize_scope(&request, Scope::PrivacyErase).await {
        Ok(p) => p,
        Err(resp) => return Ok(resp),
    };
    match create_erasure_inner(&principal, &user_id, &reason).await {
        Ok(resp) => Ok(resp),
        Err(resp) => Ok(resp),
    }
}

async fn list_erasures(request: Request) -> laravel::Result<Response> {
    let principal = match authorize_scope(&request, Scope::Read).await {
        Ok(p) => p,
        Err(resp) => return Ok(resp),
    };
    let _ = principal;
    let limit = match query_limit(&request) {
        Ok(n) => n,
        Err(resp) => return Ok(resp),
    };
    let svc = match svc_or_internal(services().await) {
        Ok(s) => s,
        Err(resp) => return Ok(resp),
    };
    match store::list_requests(&svc.pool, limit).await {
        Ok(rows) => {
            let data: Vec<Value> = rows.iter().map(|(r, s)| erasure_json(r, s)).collect();
            Ok(json_resp(
                json!({"data": data, "next_cursor": Value::Null}),
                200,
            ))
        }
        Err(_) => Ok(internal()),
    }
}

async fn get_erasure(request: Request) -> laravel::Result<Response> {
    if let Err(resp) = authorize_scope(&request, Scope::Read).await {
        return Ok(resp);
    }
    let request_id = route_param(&request, "request_id").to_string();
    let uuid = match uuid::Uuid::parse_str(&request_id) {
        Ok(u) => u,
        Err(_) => {
            return Ok(prob(
                404,
                "erasure_request_not_found",
                "Erasure request not found",
                "No erasure request with that request_id exists.",
            ));
        }
    };
    let svc = match svc_or_internal(services().await) {
        Ok(s) => s,
        Err(resp) => return Ok(resp),
    };
    match store::get_request(&svc.pool, uuid).await {
        Ok(Some((req, steps))) => Ok(json_resp(erasure_json(&req, &steps), 200)),
        Ok(None) => Ok(prob(
            404,
            "erasure_request_not_found",
            "Erasure request not found",
            "No erasure request with that request_id exists.",
        )),
        Err(_) => Ok(internal()),
    }
}

async fn delete_profile(request: Request) -> laravel::Result<Response> {
    let principal = match authorize_scope(&request, Scope::PrivacyErase).await {
        Ok(p) => p,
        Err(resp) => return Ok(resp),
    };
    let user_id = route_param(&request, "user_id").to_string();
    match create_erasure_inner(&principal, &user_id, "user_request").await {
        Ok(resp) => Ok(resp),
        Err(resp) => Ok(resp),
    }
}

async fn create_dsar(request: Request) -> laravel::Result<Response> {
    // Axum order: authentication + admin scope before body parsing.
    let principal = match authorize_scope(&request, Scope::Admin).await {
        Ok(p) => p,
        Err(resp) => return Ok(resp),
    };
    let object = match json_object(&request, &["format"]) {
        Ok(o) => o,
        Err(resp) => return Ok(resp),
    };
    let format = match optional_string(&object, "format") {
        Ok(f) => f.unwrap_or_else(|| "json".to_string()),
        Err(resp) => return Ok(resp),
    };
    let user_id = route_param(&request, "user_id").to_string();
    let svc = match svc_or_internal(services().await) {
        Ok(s) => s,
        Err(resp) => return Ok(resp),
    };
    let caller = principal.actor.clone();
    match sec::create_dsar_export(&svc.pool, &caller, &user_id, &format).await {
        Ok(job) => Ok(json_resp(sec::export_info(&job), 202)),
        Err(e) => Ok(map_err(e)),
    }
}

fn export_not_found() -> Response {
    prob(
        404,
        codes::EXPORT_NOT_FOUND,
        "Export not found",
        "No export with that export_id exists.",
    )
}

async fn poll_dsar(request: Request) -> laravel::Result<Response> {
    if let Err(resp) = authorize_scope(&request, Scope::Admin).await {
        return Ok(resp);
    }
    let user_id = route_param(&request, "user_id").to_string();
    let export_id = route_param(&request, "export_id").to_string();
    let uuid = match uuid::Uuid::parse_str(&export_id) {
        Ok(u) => u,
        Err(_) => return Ok(export_not_found()),
    };
    let svc = match svc_or_internal(services().await) {
        Ok(s) => s,
        Err(resp) => return Ok(resp),
    };
    match store::get_export_job(&svc.pool, uuid).await {
        Ok(job) => match job
            .filter(|j| j.params.get("user_id").and_then(Value::as_str) == Some(user_id.as_str()))
        {
            Some(job) => Ok(json_resp(sec::export_info(&job), 200)),
            None => Ok(export_not_found()),
        },
        Err(_) => Ok(internal()),
    }
}

async fn download_export(request: Request) -> laravel::Result<Response> {
    if let Err(resp) = authorize_scope(&request, Scope::Read).await {
        return Ok(resp);
    }
    let export_id = route_param(&request, "export_id").to_string();
    let uuid = match uuid::Uuid::parse_str(&export_id) {
        Ok(u) => u,
        Err(_) => return Ok(export_not_found()),
    };
    let svc = match svc_or_internal(services().await) {
        Ok(s) => s,
        Err(resp) => return Ok(resp),
    };
    let job = match store::get_export_job(&svc.pool, uuid).await {
        Ok(Some(job)) => job,
        Ok(None) => return Ok(export_not_found()),
        Err(_) => return Ok(internal()),
    };
    if let Some(exp) = job.expires_at
        && exp <= chrono::Utc::now()
    {
        return Ok(prob(
            410,
            codes::EXPORT_EXPIRED,
            "Gone",
            "The export file has expired.",
        ));
    }
    match job.status.as_str() {
        "pending" | "running" => {
            return Ok(prob(
                409,
                codes::EXPORT_NOT_READY,
                "Conflict",
                "The export is not ready yet.",
            ));
        }
        "failed" | "cancelled" => {
            return Ok(prob(
                409,
                codes::EXPORT_FAILED,
                "Conflict",
                "The export failed.",
            ));
        }
        _ => {}
    }
    let file_path = match job.file_path.clone() {
        Some(p) => p,
        None => {
            return Ok(prob(
                404,
                codes::EXPORT_NOT_FOUND,
                "Export not found",
                "No export file exists.",
            ));
        }
    };
    // file_path is server-generated (<export_id>.<ext>) in the row; never
    // concatenate a client-supplied name (SEC-013).
    let safe_name = file_path.rsplit('/').next().unwrap_or_default();
    let full = format!(
        "{}/{}",
        svc.config.export_dir.trim_end_matches('/'),
        safe_name
    );
    match tokio::fs::read(&full).await {
        Ok(bytes) => Ok(Response::new(bytes)
            .with_status(200)
            .with_header("content-type", job.content_type.clone())
            .with_header("cache-control", "no-store")),
        Err(_) => Ok(prob(
            404,
            codes::EXPORT_NOT_FOUND,
            "Export not found",
            "No export file exists.",
        )),
    }
}

async fn retention_purge_route(request: Request) -> laravel::Result<Response> {
    // Axum order: authentication + privacy:erase scope before body parsing.
    let principal = match authorize_scope(&request, Scope::PrivacyErase).await {
        Ok(p) => p,
        Err(resp) => return Ok(resp),
    };
    let object = match json_object(&request, &["dry_run"]) {
        Ok(o) => o,
        Err(resp) => return Ok(resp),
    };
    let dry_run = match object.get("dry_run") {
        None | Some(Value::Null) => true,
        Some(Value::Bool(b)) => *b,
        Some(_) => return Ok(invalid_payload()),
    };
    let svc = match svc_or_internal(services().await) {
        Ok(s) => s,
        Err(resp) => return Ok(resp),
    };
    let caller = principal.actor.clone();
    match sec::retention_purge(&svc.pool, &svc.config, &caller, dry_run).await {
        Ok(result) => Ok(json_resp(result, 200)),
        Err(e) => Ok(map_err(e)),
    }
}

pub fn register(route: &mut Router) {
    route.post("/privacy/erasure", create_erasure);
    route.get("/privacy/erasure", list_erasures);
    route.get("/privacy/erasure/{request_id}", get_erasure);
    // NOTE (orchestrator): DELETE /profiles/{user_id} is owned here
    // (erasure create). profiles.rs (W2-A) must NOT also register it.
    route.delete("/profiles/{user_id}", delete_profile);
    route.post("/profiles/{user_id}/export", create_dsar);
    route.get("/profiles/{user_id}/export/{export_id}", poll_dsar);
    route.get("/exports/{export_id}", download_export);
    route.post("/privacy/retention/purge", retention_purge_route);
}
