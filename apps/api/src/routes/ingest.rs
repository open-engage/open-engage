//! Ingest routes (CARD-003): `POST /v1/{identify,track,page,screen,group,
//! alias,batch}` with scope `ingest:write`. Thin handlers: auth → size and
//! content-type checks → engine call → ack JSON (01 §4).

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{routing::post, Json, Router};
use open_engage_contracts::{FieldError, ProblemDetails};
use open_engage_domain::Scope;
use open_engage_engine::identity::IdentityKeys;
use serde_json::Value;

use open_engage_engine::ingestion::{
    self, CallType, IngestError, RateInfo, BATCH_MAX_BYTES, BATCH_MAX_EVENTS, SINGLE_MAX_BYTES,
};

use crate::{authenticate, require_scope, AppState};

fn request_id(headers: &HeaderMap) -> String {
    if let Some(v) = headers.get("x-request-id").and_then(|v| v.to_str().ok()) {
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
) -> ProblemDetails {
    let mut p = ProblemDetails::new(status, code, title, detail);
    p.instance = Some(format!("urn:openengage:request:{req}"));
    p.request_id = Some(req.to_string());
    p.errors = errors;
    p
}

fn internal(req: &str) -> ProblemDetails {
    problem(
        500,
        "internal_error",
        "Internal Server Error",
        "internal error",
        req,
        Vec::new(),
    )
}

async fn keys(state: &AppState) -> IdentityKeys {
    IdentityKeys {
        pii_hash_key: state.config.pii_hash_key.clone(),
        master_key: state.config.master_key.clone(),
        kdl: open_engage_engine::security::kdl_pool(&state.pool, &state.config)
            .await
            .unwrap_or_else(|_| state.pool.clone()),
    }
}

fn add_rate_headers(resp: &mut Response, rate: &RateInfo) {
    let h = resp.headers_mut();
    let mut put = |name: &'static str, val: i64| {
        if let Ok(v) = HeaderValue::from_str(&val.to_string()) {
            h.insert(name, v);
        }
    };
    put("x-ratelimit-limit", rate.limit);
    put("x-ratelimit-remaining", rate.remaining);
    put("x-ratelimit-reset", rate.reset);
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
        )
        .into_response(),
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
        )
        .into_response(),
        IngestError::RateLimited { code, detail, rate } => {
            let mut resp =
                problem(429, code, "Too Many Requests", detail, req, Vec::new()).into_response();
            add_rate_headers(&mut resp, rate);
            if let Ok(v) = HeaderValue::from_str(&rate.retry_after.max(1).to_string()) {
                resp.headers_mut().insert("retry-after", v);
            }
            resp
        }
        IngestError::Internal(_) => internal(req).into_response(),
    }
}

#[allow(clippy::result_large_err)]
async fn require_ingest(state: &AppState, headers: &HeaderMap) -> Result<(), ProblemDetails> {
    let principal = authenticate(state, headers).await?;
    require_scope(&principal, Scope::IngestWrite)
}

#[allow(clippy::result_large_err)]
fn check_content_type(headers: &HeaderMap, req: &str) -> Result<(), ProblemDetails> {
    let ct = headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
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

fn too_large(req: &str, limit: usize, got: usize) -> ProblemDetails {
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

async fn handle_single(
    state: AppState,
    headers: HeaderMap,
    forced: CallType,
    body: Bytes,
) -> Response {
    let req_id = request_id(&headers);
    match require_ingest(&state, &headers).await {
        Ok(()) => {}
        Err(p) => {
            let mut p = p;
            p.request_id = Some(req_id.clone());
            p.instance = Some(format!("urn:openengage:request:{req_id}"));
            return p.into_response();
        }
    }
    if let Err(p) = check_content_type(&headers, &req_id) {
        return p.into_response();
    }
    if body.len() > SINGLE_MAX_BYTES {
        return too_large(&req_id, SINGLE_MAX_BYTES, body.len()).into_response();
    }
    let value: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(_) => {
            return problem(
                400,
                "invalid_json",
                "Bad Request",
                "request body is not valid JSON",
                &req_id,
                Vec::new(),
            )
            .into_response();
        }
    };
    match ingestion::ingest_single(&state.pool, &keys(&state).await, forced, &value).await {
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
            let status = StatusCode::from_u16(ack.status).unwrap_or(StatusCode::OK);
            let mut resp = (status, Json(body_json)).into_response();
            add_rate_headers(&mut resp, &ack.rate);
            resp
        }
        Err(e) => map_ingest_error(&e, &req_id),
    }
}

async fn handle_batch(state: AppState, headers: HeaderMap, body: Bytes) -> Response {
    let req_id = request_id(&headers);
    if let Err(p) = require_ingest(&state, &headers).await {
        let mut p = p;
        p.request_id = Some(req_id.clone());
        p.instance = Some(format!("urn:openengage:request:{req_id}"));
        return p.into_response();
    }
    if let Err(p) = check_content_type(&headers, &req_id) {
        return p.into_response();
    }
    if body.len() > BATCH_MAX_BYTES {
        return too_large(&req_id, BATCH_MAX_BYTES, body.len()).into_response();
    }
    let value: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(_) => {
            return problem(
                400,
                "invalid_json",
                "Bad Request",
                "request body is not valid JSON",
                &req_id,
                Vec::new(),
            )
            .into_response();
        }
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
            )
            .into_response();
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
        )
        .into_response();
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
            )
            .into_response();
        }
    }
    match ingestion::ingest_batch(&state.pool, &keys(&state).await, &items).await {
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
            let mut resp = (StatusCode::ACCEPTED, Json(body_json)).into_response();
            add_rate_headers(&mut resp, &out.rate);
            resp
        }
        Err(e) => map_ingest_error(&e, &req_id),
    }
}

pub fn mount(router: Router<AppState>) -> Router<AppState> {
    router
        .route(
            "/v1/identify",
            post(|s: State<AppState>, h: HeaderMap, b: Bytes| async move {
                handle_single(s.0, h, CallType::Identify, b).await
            }),
        )
        .route(
            "/v1/track",
            post(|s: State<AppState>, h: HeaderMap, b: Bytes| async move {
                handle_single(s.0, h, CallType::Track, b).await
            }),
        )
        .route(
            "/v1/page",
            post(|s: State<AppState>, h: HeaderMap, b: Bytes| async move {
                handle_single(s.0, h, CallType::Page, b).await
            }),
        )
        .route(
            "/v1/screen",
            post(|s: State<AppState>, h: HeaderMap, b: Bytes| async move {
                handle_single(s.0, h, CallType::Screen, b).await
            }),
        )
        .route(
            "/v1/group",
            post(|s: State<AppState>, h: HeaderMap, b: Bytes| async move {
                handle_single(s.0, h, CallType::Group, b).await
            }),
        )
        .route(
            "/v1/alias",
            post(|s: State<AppState>, h: HeaderMap, b: Bytes| async move {
                handle_single(s.0, h, CallType::Alias, b).await
            }),
        )
        .route(
            "/v1/batch",
            post(|s: State<AppState>, h: HeaderMap, b: Bytes| async move {
                handle_batch(s.0, h, b).await
            }),
        )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_id_accepts_safe_values() {
        let mut h = HeaderMap::new();
        h.insert("x-request-id", HeaderValue::from_static("req-123_abc:1"));
        assert_eq!(request_id(&h), "req-123_abc:1");
    }

    #[test]
    fn request_id_rejects_unsafe_values() {
        let mut h = HeaderMap::new();
        h.insert(
            "x-request-id",
            HeaderValue::from_static("bad id with spaces"),
        );
        let generated = request_id(&h);
        assert_eq!(generated.len(), 36);
    }
}
