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
use open_engage_contracts::FieldError;
use open_engage_domain::Scope;
use open_engage_engine::ingestion::{
    self, BATCH_MAX_BYTES, CallType, IngestBatch, IngestError, Ingestor, PgIngestor,
    ProtocolVersion, RateInfo, RequestCtx, SINGLE_MAX_BYTES,
};
use serde_json::Value;

use super::common::{
    fmt_ts, identity_keys, req_auth_problem, req_internal, req_problem, request_id,
};
use crate::http::auth::{Principal, authorize};
use crate::services::services;

mod financial;

fn financial_source_forbidden(req: &str) -> Response {
    let message = "financial events require an allowlisted backend API key";
    req_problem(
        403,
        financial::ERROR_CODE,
        "Forbidden",
        message,
        req,
        vec![FieldError {
            field: "event".to_string(),
            code: financial::ERROR_CODE.to_string(),
            message: message.to_string(),
        }],
    )
}

async fn require_ingest(request: &Request, req: &str) -> Result<Principal, Response> {
    authorize(request, Scope::IngestWrite)
        .await
        .map_err(|e| req_auth_problem(&e, req))
}

fn add_rate_headers(resp: Response, rate: &RateInfo) -> Response {
    let limit = rate.limit.to_string();
    let remaining = rate.remaining.to_string();
    let reset = rate.reset.to_string();
    resp.with_header("x-ratelimit-limit", limit.as_str())
        .with_header("x-ratelimit-remaining", remaining.as_str())
        .with_header("x-ratelimit-reset", reset.as_str())
}

fn map_ingest_error(e: &IngestError, req: &str) -> Response {
    match e {
        IngestError::Validation(rec) => req_problem(
            rec.status,
            &rec.code,
            if rec.status == 413 {
                "Payload Too Large"
            } else {
                "Unprocessable Entity"
            },
            &rec.message,
            req,
            vec![FieldError {
                field: rec.field.clone(),
                code: rec.code.clone(),
                message: rec.message.clone(),
            }],
        ),
        IngestError::Duplicate { message_id } => req_problem(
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
                req_problem(429, code, "Too Many Requests", detail, req, Vec::new()),
                rate,
            )
            .with_header("retry-after", retry_after.as_str())
        }
        IngestError::Internal {
            retryable: true, ..
        } => req_problem(
            503,
            "service_unavailable",
            "Service Unavailable",
            "service temporarily unavailable; retry with backoff",
            req,
            Vec::new(),
        )
        .with_header("retry-after", "1"),
        IngestError::Internal { .. } => req_internal(req),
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
        false => Err(req_problem(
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
    req_problem(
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
        req_problem(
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
    let started = std::time::Instant::now();
    let endpoint = forced.as_str();
    let response = handle_single_inner(request, forced, endpoint).await;
    crate::metrics::record_ingest_request(endpoint, response.status().as_u16());
    crate::metrics::observe_ingest_ack(started.elapsed());
    response
}

async fn handle_single_inner(request: Request, forced: CallType, endpoint: &str) -> Response {
    let req_id = request_id(&request);
    let principal = match require_ingest(&request, &req_id).await {
        Ok(principal) => principal,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_content_type(&request, &req_id) {
        return resp;
    }
    let svc = match services().await {
        Ok(svc) => svc,
        Err(_) => return req_internal(&req_id),
    };
    let body = match read_body(request, SINGLE_MAX_BYTES).await {
        Ok(b) => b,
        Err(got) => return too_large(&req_id, SINGLE_MAX_BYTES, got),
    };
    let value = match parse_json(&body, &req_id) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if financial::rejects_single(principal.api_key_id, forced, &value) {
        return financial_source_forbidden(&req_id);
    }
    match ingestion::ingest_single(&svc.pool, &identity_keys(svc).await, forced, &value).await {
        Ok(ack) => {
            if ack.accepted {
                crate::metrics::record_ingest_events(endpoint, "accepted", 1);
            } else {
                crate::metrics::record_ingest_events(endpoint, "quarantined", 1);
            }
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
        Err(e) => {
            match &e {
                IngestError::Duplicate { .. } => {
                    crate::metrics::record_ingest_events(endpoint, "duplicate", 1)
                }
                IngestError::Validation(_) => {
                    crate::metrics::record_ingest_events(endpoint, "rejected", 1)
                }
                _ => {}
            }
            map_ingest_error(&e, &req_id)
        }
    }
}

async fn handle_batch(request: Request) -> Response {
    let started = std::time::Instant::now();
    let response = handle_batch_inner(request).await;
    crate::metrics::record_ingest_request("batch", response.status().as_u16());
    crate::metrics::observe_ingest_ack(started.elapsed());
    response
}

async fn handle_batch_inner(request: Request) -> Response {
    let req_id = request_id(&request);
    // Negotiated receipts: only an exact "2" opts in; anything else (or a
    // missing header) keeps the v1 response shape unchanged.
    let negotiated_v2 = request
        .header("x-openengage-receipt-version")
        .unwrap_or("")
        .trim()
        == "2";
    let principal = match require_ingest(&request, &req_id).await {
        Ok(principal) => principal,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_content_type(&request, &req_id) {
        return resp;
    }
    let svc = match services().await {
        Ok(svc) => svc,
        Err(_) => return req_internal(&req_id),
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
        Some(a) if !a.is_empty() => a,
        _ => {
            return req_problem(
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
    if let Err(error) = ingestion::validate_batch_request_caps(items.len(), body.len()) {
        return map_ingest_error(&error, &req_id);
    }
    // Envelope validation: every item must be an object with a known type.
    // Negotiated v2 clients instead get per-index rejections for such
    // items from the engine, so compatible items are still recovered.
    if !negotiated_v2 {
        for item in items {
            let ok = item.is_object()
                && item
                    .get("type")
                    .and_then(Value::as_str)
                    .is_some_and(|t| CallType::parse(t).is_some());
            if !ok {
                return req_problem(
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
    }
    if financial::rejects_batch(principal.api_key_id, items) {
        return financial_source_forbidden(&req_id);
    }
    let keys = identity_keys(svc).await;
    let outcome_with_telemetry = if ingestion::unified_endpoint_enabled("batch") {
        let protocol = if negotiated_v2 {
            ProtocolVersion::V2
        } else {
            ProtocolVersion::V1
        };
        let ingestor = PgIngestor::new(svc.pool.clone(), keys);
        ingestor
            .ingest(
                &RequestCtx::new(),
                IngestBatch::new(items.to_vec(), protocol),
            )
            .await
            .map(|receipt| {
                let telemetry = receipt.telemetry.clone();
                (receipt.into_batch_outcome(), Some(telemetry))
            })
    } else {
        ingestion::ingest_batch_versioned(&svc.pool, &keys, items, negotiated_v2)
            .await
            .map(|outcome| (outcome, None))
    };
    if let Ok((_, Some(telemetry))) = &outcome_with_telemetry {
        for chunk in &telemetry.chunks {
            crate::metrics::record_ingest_chunk(
                chunk.fast_path,
                chunk.fallback_reason,
                std::time::Duration::from_secs_f64(chunk.commit_seconds.max(0.0)),
            );
        }
        let outbox_rows: u64 = telemetry
            .chunks
            .iter()
            .map(|chunk| u64::from(chunk.outbox_rows))
            .sum();
        crate::metrics::record_ingest_outbox_rows(outbox_rows);
    }
    let outcome = outcome_with_telemetry.map(|(outcome, _)| outcome);
    match outcome {
        Ok(out) => {
            crate::metrics::record_ingest_events("batch", "accepted", out.accepted as u64);
            crate::metrics::record_ingest_events("batch", "duplicate", out.duplicates as u64);
            crate::metrics::record_ingest_events("batch", "rejected", out.rejected as u64);
            let quarantined: std::collections::HashSet<usize> = out
                .errors
                .iter()
                .filter(|e| e.code == "schema_violation" || e.code == "identity_quarantined")
                .map(|e| e.index)
                .collect();
            crate::metrics::record_ingest_events("batch", "quarantined", quarantined.len() as u64);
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
            let mut body_json = serde_json::json!({
                "request_id": req_id,
                "received": out.received,
                "accepted": out.accepted,
                "duplicates": out.duplicates,
                "rejected": out.rejected,
                "errors": errs,
            });
            if negotiated_v2 {
                body_json["receipt_version"] = serde_json::json!(2);
                body_json["results"] = Value::Array(
                    out.results
                        .iter()
                        .map(|r| {
                            serde_json::json!({
                                "index": r.index,
                                "messageId": r.message_id,
                                "status": r.status,
                                "code": r.code,
                            })
                        })
                        .collect(),
                );
            }
            add_rate_headers(Response::new(Json(body_json)).with_status(202), &out.rate)
        }
        Err(e) => {
            if matches!(e, IngestError::Validation(_)) {
                crate::metrics::record_ingest_events("batch", "rejected", items.len() as u64);
            }
            map_ingest_error(&e, &req_id)
        }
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
