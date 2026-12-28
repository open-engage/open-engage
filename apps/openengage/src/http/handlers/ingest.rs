//! Ingest handlers (Laravel port of the former axum `apps/api` ingest
//! routes): `POST /v1/{identify,track,page,screen,group,alias,batch}` with
//! scope `ingest:write`. Thin handlers: auth → size and content-type
//! checks → engine call → ack JSON (01 §4).
//!
//! The raw body is read via `Request::into_http` + `axum::body::to_bytes`
//! (rather than the `Json` extractor) so the axum check order and error
//! bodies are preserved exactly: auth first, then `415`, then `413`, then
//! `400 invalid_json`.

use laravel::prelude::*;
use open_engage_contracts::{FieldError, ProblemDetails};
use open_engage_domain::Scope;
use open_engage_engine::identity::IdentityKeys;
use open_engage_engine::ingestion::{
    self, BATCH_MAX_BYTES, BATCH_MAX_EVENTS, CallType, IngestError, RateInfo, SINGLE_MAX_BYTES,
};
use serde_json::Value;

use crate::http::auth::{Principal, authorize};
use crate::services::{Services, services};

fn request_id(request: &Request) -> String {
    if let Some(v) = request.header("x-request-id") {
        let ok = !v.is_empty()
            && v.len() <= 128
            && v.chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | ':' | '-'));
        if ok {
            return v.to_string();
        }
    }
    uuid::Uuid::now_v7().to_string()
}

fn problem(
    status: u16,
    code: &str,
    title: &str,
    detail: &str,
    req: &str,
    errors: Vec<FieldError>,
) -> Response {
    let mut p = ProblemDetails::new(status, code, title, detail);
    p.instance = Some(format!("urn:openengage:request:{req}"));
    p.request_id = Some(req.to_string());
    p.errors = errors;
    Response::new(Json(p))
        .with_status(status)
        .with_header("content-type", "application/problem+json")
}

fn internal(req: &str) -> Response {
    problem(
        500,
        "internal_error",
        "Internal Server Error",
        "internal error",
        req,
        Vec::new(),
    )
}

/// Map a `laravel::Error` from `authorize` onto the axum-era Problem
/// Details bodies (`unauthorized` / `insufficient_scope` / `internal_error`).
fn auth_problem(error: &laravel::Error, req: &str) -> Response {
    match error.status().as_u16() {
        401 => problem(
            401,
            "unauthorized",
            "Unauthorized",
            &error.to_string(),
            req,
            Vec::new(),
        ),
        403 => problem(
            403,
            "insufficient_scope",
            "Forbidden",
            &error.to_string(),
            req,
            Vec::new(),
        ),
        _ => internal(req),
    }
}

async fn require_ingest(request: &Request, req: &str) -> Result<Principal, Response> {
    authorize(request, Scope::IngestWrite)
        .await
        .map_err(|e| auth_problem(&e, req))
}

async fn keys(svc: &Services) -> IdentityKeys {
    IdentityKeys {
        pii_hash_key: svc.config.pii_hash_key.clone(),
        master_key: svc.config.master_key.clone(),
        kdl: open_engage_engine::security::kdl_pool(&svc.pool, &svc.config)
            .await
            .unwrap_or_else(|_| svc.pool.clone()),
    }
}

fn add_rate_headers(resp: Response, rate: &RateInfo) -> Response {
    let limit = rate.limit.to_string();
    let remaining = rate.remaining.to_string();
    let reset = rate.reset.to_string();
    resp.with_header("x-ratelimit-limit", limit.as_str())
        .with_header("x-ratelimit-remaining", remaining.as_str())
        .with_header("x-ratelimit-reset", reset.as_str())
}

fn fmt_ts(ts: chrono::DateTime<chrono::Utc>) -> String {
    ts.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

fn map_ingest_error(e: &IngestError, req: &str) -> Response {
    match e {
        IngestError::Validation(rec) => problem(
            rec.status,
            &rec.code,
            "Unprocessable Entity",
            &rec.message,
            req,
            vec![FieldError {
                field: rec.field.clone(),
                code: rec.code.clone(),
                message: rec.message.clone(),
            }],
        ),
        IngestError::Duplicate { message_id } => problem(
            409,
            "duplicate_event",
            "Duplicate event",
            "event already accepted within the dedupe window",
            req,
            vec![FieldError {
                field: "messageId".to_string(),
                code: "duplicate_event".to_string(),
                message: format!("messageId '{message_id}' already accepted"),
            }],
        ),
        IngestError::RateLimited { code, detail, rate } => {
            let retry_after = rate.retry_after.max(1).to_string();
            add_rate_headers(
                problem(429, code, "Too Many Requests", detail, req, Vec::new()),
                rate,
            )
            .with_header("retry-after", retry_after.as_str())
        }
        IngestError::Internal(_) => internal(req),
    }
}

fn check_content_type(request: &Request, req: &str) -> Result<(), Response> {
    let ct = request.header("content-type").unwrap_or("");
    let ok = ct
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .eq_ignore_ascii_case("application/json");
    match ok {
        true => Ok(()),
        false => Err(problem(
            415,
            "unsupported_media_type",
            "Unsupported Media Type",
            "expected application/json",
            req,
            vec![FieldError {
                field: "Content-Type".to_string(),
                code: "unsupported_media_type".to_string(),
                message: "expected application/json".to_string(),
            }],
        )),
    }
}

fn too_large(req: &str, limit: usize, got: usize) -> Response {
    problem(
        413,
        "payload_too_large",
        "Payload Too Large",
        &format!("request body is {got} bytes; maximum is {limit} bytes"),
        req,
        vec![FieldError {
            field: String::new(),
            code: "payload_too_large".to_string(),
            message: format!("limit: {limit} bytes"),
        }],
    )
}

/// Read the raw request body, failing with the byte count when it exceeds
/// `limit`. A present `Content-Length` gives the exact count without
/// reading; otherwise the body is capped at `limit + 1` bytes.
async fn read_body(request: Request, limit: usize) -> Result<Vec<u8>, usize> {
    if let Some(cl) = request
        .header("content-length")
        .and_then(|v| v.trim().parse::<usize>().ok())
        && cl > limit
    {
        return Err(cl);
    }
    let http_request = request.into_http();
    let capped = limit.saturating_add(1);
    match laravel::axum::body::to_bytes(http_request.into_body(), capped).await {
        Ok(bytes) => Ok(bytes.to_vec()),
        Err(_) => Err(capped),
    }
}

fn parse_json(bytes: &[u8], req: &str) -> Result<Value, Response> {
    serde_json::from_slice(bytes).map_err(|_| {
        problem(
            400,
            "invalid_json",
            "Bad Request",
            "request body is not valid JSON",
            req,
            Vec::new(),
        )
    })
}

async fn handle_single(request: Request, forced: CallType) -> Response {
    let req_id = request_id(&request);
    if let Err(resp) = require_ingest(&request, &req_id).await {
        return resp;
    }
    if let Err(resp) = check_content_type(&request, &req_id) {
        return resp;
    }
    let svc = match services().await {
        Ok(svc) => svc,
        Err(_) => return internal(&req_id),
    };
    let body = match read_body(request, SINGLE_MAX_BYTES).await {
        Ok(b) => b,
        Err(got) => return too_large(&req_id, SINGLE_MAX_BYTES, got),
    };
    let value = match parse_json(&body, &req_id) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    match ingestion::ingest_single(&svc.pool, &keys(svc).await, forced, &value).await {
        Ok(ack) => {
            let mut body_json = serde_json::json!({
                "accepted": ack.accepted,
                "duplicate": false,
                "quarantined": ack.quarantined,
                "event_id": ack.event_id.to_string(),
                "message_id": ack.message_id,
                "user_id": ack.user_id,
                "received_at": fmt_ts(ack.received_at),
            });
            if ack.status == 202 {
                let errs: Vec<Value> = ack
                    .errors
                    .iter()
                    .map(|(field, message)| {
                        serde_json::json!({
                            "field": field,
                            "code": "schema_violation",
                            "message": message,
                        })
                    })
                    .collect();
                body_json["errors"] = Value::Array(errs);
            }
            add_rate_headers(
                Response::new(Json(body_json)).with_status(ack.status),
                &ack.rate,
            )
        }
        Err(e) => map_ingest_error(&e, &req_id),
    }
}

async fn handle_batch(request: Request) -> Response {
    let req_id = request_id(&request);
    if let Err(resp) = require_ingest(&request, &req_id).await {
        return resp;
    }
    if let Err(resp) = check_content_type(&request, &req_id) {
        return resp;
    }
    let svc = match services().await {
        Ok(svc) => svc,
        Err(_) => return internal(&req_id),
    };
    let body = match read_body(request, BATCH_MAX_BYTES).await {
        Ok(b) => b,
        Err(got) => return too_large(&req_id, BATCH_MAX_BYTES, got),
    };
    let value = match parse_json(&body, &req_id) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let items = match value.get("batch").and_then(Value::as_array) {
        Some(a) if !a.is_empty() => a.clone(),
        _ => {
            return problem(
                400,
                "invalid_payload",
                "Bad Request",
                "batch must be a non-empty array",
                &req_id,
                vec![FieldError {
                    field: "batch".to_string(),
                    code: "invalid_payload".to_string(),
                    message: "batch must be a non-empty array".to_string(),
                }],
            );
        }
    };
    if items.len() > BATCH_MAX_EVENTS {
        return problem(
            422,
            "invalid_payload",
            "Unprocessable Entity",
            &format!("batch exceeds {BATCH_MAX_EVENTS} items"),
            &req_id,
            vec![FieldError {
                field: "batch".to_string(),
                code: "invalid_payload".to_string(),
                message: format!("maximum {BATCH_MAX_EVENTS} items"),
            }],
        );
    }
    // Envelope validation: every item must be an object with a known type.
    for item in &items {
        let ok = item.is_object()
            && item
                .get("type")
                .and_then(Value::as_str)
                .is_some_and(|t| CallType::parse(t).is_some());
        if !ok {
            return problem(
                400,
                "invalid_payload",
                "Bad Request",
                "every batch item must be an object with a known type",
                &req_id,
                vec![FieldError {
                    field: "batch".to_string(),
                    code: "invalid_payload".to_string(),
                    message: "item is not an object or has unknown type".to_string(),
                }],
            );
        }
    }
    match ingestion::ingest_batch(&svc.pool, &keys(svc).await, &items).await {
        Ok(out) => {
            let errs: Vec<Value> = out
                .errors
                .iter()
                .map(|e| {
                    serde_json::json!({
                        "index": e.index,
                        "messageId": e.message_id,
                        "field": e.field,
                        "code": e.code,
                        "message": e.message,
                    })
                })
                .collect();
            let body_json = serde_json::json!({
                "request_id": req_id,
                "received": out.received,
                "accepted": out.accepted,
                "duplicates": out.duplicates,
                "rejected": out.rejected,
                "errors": errs,
            });
            add_rate_headers(Response::new(Json(body_json)).with_status(202), &out.rate)
        }
        Err(e) => map_ingest_error(&e, &req_id),
    }
}

pub fn register(route: &mut Router) {
    route.post("/identify", |request: Request| async move {
        handle_single(request, CallType::Identify).await
    });
    route.post("/track", |request: Request| async move {
        handle_single(request, CallType::Track).await
    });
    route.post("/page", |request: Request| async move {
        handle_single(request, CallType::Page).await
    });
    route.post("/screen", |request: Request| async move {
        handle_single(request, CallType::Screen).await
    });
    route.post("/group", |request: Request| async move {
        handle_single(request, CallType::Group).await
    });
    route.post("/alias", |request: Request| async move {
        handle_single(request, CallType::Alias).await
    });
    route.post("/batch", |request: Request| async move {
        handle_batch(request).await
    });
}
