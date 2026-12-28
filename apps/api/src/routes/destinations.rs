//! Destinations routes (01 §10.1): CRUD with SSRF validation and encrypted
//! signing secrets, synchronous test delivery, deliveries list + replay.
#![allow(clippy::result_large_err)]

use std::collections::HashMap;
use std::sync::Arc;

use axum::{
    body::Bytes,
    extract::{Path, Query, State},
    http::{HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use chrono::{DateTime, Utc};
use open_engage_contracts::{FieldError, ProblemDetails};
use open_engage_domain::Scope;
use open_engage_engine::delivery as eng;
use open_engage_storage::delivery as store;
use serde_json::{json, Value};
use uuid::Uuid;

use crate::{authenticate, require_scope, AppState};

pub const EVENT_TYPES: &[&str] = &[
    "journey.entered",
    "journey.completed",
    "journey.exited",
    "message.sent",
    "message.delivered",
    "message.bounced",
    "message.failed",
    "segment.membership.changed",
    "profile.deleted",
];

fn problem(status: u16, code: &str, title: &str, detail: &str) -> ProblemDetails {
    ProblemDetails::new(status, code, title, detail)
}

fn internal() -> ProblemDetails {
    problem(
        500,
        "internal_error",
        "Internal Server Error",
        "internal error",
    )
}

fn field_problem(field: &str, code: &str, message: &str) -> ProblemDetails {
    ProblemDetails::new(422, "invalid_payload", "Invalid payload", message).with_errors(vec![
        FieldError {
            field: field.to_string(),
            code: code.to_string(),
            message: message.to_string(),
        },
    ])
}

fn url_blocked(reason: &str) -> ProblemDetails {
    let detail =
        format!("Destination URL is blocked by the outbound network policy (reason: {reason}).");
    ProblemDetails::new(
        422,
        "destination_url_blocked",
        "Destination URL blocked",
        &detail,
    )
    .with_errors(vec![FieldError {
        field: "url".into(),
        code: reason.to_string(),
        message: "Destination URL is blocked by the outbound network policy.".into(),
    }])
}

fn parse_json_body(
    headers: &HeaderMap,
    body: &Bytes,
) -> std::result::Result<Value, ProblemDetails> {
    let ct = headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !body.is_empty() && !ct.contains("application/json") {
        return Err(problem(
            415,
            "unsupported_media_type",
            "Unsupported media type",
            "expected application/json",
        ));
    }
    if body.len() > 1_048_576 {
        return Err(problem(
            413,
            "payload_too_large",
            "Payload too large",
            "request body exceeds 1048576 bytes",
        ));
    }
    if body.is_empty() {
        return Ok(json!({}));
    }
    let v: Value = serde_json::from_slice(body).map_err(|_| {
        problem(
            400,
            "invalid_json",
            "Invalid JSON",
            "request body is not valid JSON",
        )
    })?;
    if !v.is_object() {
        return Err(field_problem(
            "",
            "invalid_payload",
            "expected a JSON object",
        ));
    }
    Ok(v)
}

fn reject_unknown(
    obj: &serde_json::Map<String, Value>,
    allowed: &[&str],
) -> Option<ProblemDetails> {
    for key in obj.keys() {
        if !allowed.contains(&key.as_str()) {
            return Some(field_problem(key, "invalid_payload", "unknown field"));
        }
    }
    None
}

fn ssrf_policy(state: &AppState) -> eng::SsrfPolicy {
    let mut policy = eng::SsrfPolicy::from_env();
    policy.allow_insecure_loopback = state.config.allow_insecure_webhooks;
    policy
}

fn validate_destination_url(
    state: &AppState,
    url: &str,
) -> std::result::Result<(), ProblemDetails> {
    let resolver = eng::SystemResolver;
    eng::validate_webhook_url(url, &ssrf_policy(state), &resolver)
        .map(|_| ())
        .map_err(|reason| url_blocked(&reason))
}

fn destination_json(state: &AppState, d: &store::DestinationRecord, secret: Option<&str>) -> Value {
    let fmt = |x: &Option<DateTime<Utc>>| x.map(|v| v.format("%Y-%m-%dT%H:%M:%SZ").to_string());
    let prefix = eng::decrypt_secret(
        &state.config.master_key,
        &d.signing_secret_ciphertext,
        &d.signing_secret_nonce,
    )
    .map(|s| eng::signing_secret_prefix(&s))
    .unwrap_or_default();
    let mut v = json!({
        "destination_id": d.destination_id.to_string(),
        "name": d.name,
        "type": "webhook",
        "status": d.status,
        "endpoint_url": d.endpoint_url,
        "event_types": d.event_types,
        "concurrency_limit": d.concurrency_limit,
        "timeout_ms": d.timeout_ms,
        "max_attempts": d.max_attempts,
        "signing_secret_prefix": prefix,
        "signing_secret_rotated_at": fmt(&d.signing_secret_rotated_at),
        "last_tested_at": fmt(&d.last_tested_at),
        "last_test_status": d.last_test_status,
        "created_at": fmt(&Some(d.created_at)),
        "updated_at": fmt(&Some(d.updated_at)),
    });
    if let Some(secret) = secret {
        if let Some(obj) = v.as_object_mut() {
            obj.insert("signing_secret".into(), json!(secret));
        }
    }
    v
}

pub fn outbound_json(o: &store::OutboundRecord) -> Value {
    let fmt = |x: &Option<DateTime<Utc>>| x.map(|v| v.format("%Y-%m-%dT%H:%M:%SZ").to_string());
    json!({
        "webhook_event_id": o.webhook_event_id.to_string(),
        "delivery_id": o.webhook_event_id.to_string(),
        "destination_id": o.destination_id.to_string(),
        "event_type": o.event_type,
        "subject_id": o.subject_id,
        "dedupe_key": o.dedupe_key,
        "status": o.status,
        "attempts": o.attempts,
        "due_at": fmt(&Some(o.due_at)),
        "last_status_code": o.last_status_code,
        "last_error": o.last_error,
        "delivered_at": fmt(&o.delivered_at),
        "dead_lettered_at": fmt(&o.dead_lettered_at),
        "replay_of": o.replay_of.map(|u| u.to_string()),
        "created_at": fmt(&Some(o.created_at)),
        "updated_at": fmt(&Some(o.updated_at)),
        "payload": o.payload,
    })
}

fn parse_limit(query: &HashMap<String, String>) -> std::result::Result<i64, ProblemDetails> {
    match query.get("limit") {
        None => Ok(50),
        Some(raw) => match raw.parse::<i64>() {
            Ok(n) if (1..=200).contains(&n) => Ok(n),
            _ => Err(field_problem(
                "limit",
                "invalid_payload",
                "limit must be 1..200",
            )),
        },
    }
}

fn parse_cursor(
    state: &AppState,
    query: &HashMap<String, String>,
) -> std::result::Result<Option<(DateTime<Utc>, Uuid)>, ProblemDetails> {
    match query.get("cursor") {
        None => Ok(None),
        Some(raw) => {
            let decoded = eng::decode_cursor(&state.config.master_key, raw)
                .and_then(|(ts, id)| id.parse::<Uuid>().ok().map(|u| (ts, u)));
            decoded.map(Some).ok_or_else(|| {
                ProblemDetails::new(
                    422,
                    "invalid_cursor",
                    "Invalid cursor",
                    "cursor is invalid or expired",
                )
                .with_errors(vec![FieldError {
                    field: "cursor".into(),
                    code: "invalid_cursor".into(),
                    message: "cursor is invalid or expired".into(),
                }])
            })
        }
    }
}

fn validate_event_types(v: &Value) -> std::result::Result<Vec<String>, ProblemDetails> {
    let Some(arr) = v.as_array() else {
        return Err(field_problem(
            "event_types",
            "invalid_payload",
            "event_types must be an array",
        ));
    };
    if arr.is_empty() || arr.len() > 9 {
        return Err(field_problem(
            "event_types",
            "invalid_payload",
            "event_types must have 1..9 entries",
        ));
    }
    let mut out: Vec<String> = Vec::new();
    for item in arr {
        let Some(s) = item.as_str() else {
            return Err(field_problem(
                "event_types",
                "invalid_payload",
                "event_types entries must be strings",
            ));
        };
        if !EVENT_TYPES.contains(&s) {
            return Err(field_problem(
                "event_types",
                "invalid_payload",
                "unknown event type",
            ));
        }
        if !out.iter().any(|x| x == s) {
            out.push(s.to_string());
        }
    }
    if out.is_empty() {
        return Err(field_problem(
            "event_types",
            "invalid_payload",
            "event_types must have 1..9 entries",
        ));
    }
    Ok(out)
}

fn valid_signing_secret(s: &str) -> bool {
    (32..=128).contains(&s.chars().count()) && s.chars().all(|c| c.is_ascii_graphic() && c != ' ')
}

async fn create_destination(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> std::result::Result<Response, ProblemDetails> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Admin)?;
    let value = parse_json_body(&headers, &body)?;
    let obj = value.as_object().cloned().unwrap_or_default();
    if let Some(p) = reject_unknown(
        &obj,
        &[
            "name",
            "type",
            "endpoint_url",
            "event_types",
            "signing_secret",
            "concurrency_limit",
            "timeout_ms",
            "max_attempts",
        ],
    ) {
        return Err(p);
    }
    let name = obj.get("name").and_then(|v| v.as_str()).unwrap_or("");
    if name.is_empty() || name.chars().count() > 200 {
        return Err(field_problem(
            "name",
            "invalid_payload",
            "name must be 1..200 chars",
        ));
    }
    if let Some(t) = obj.get("type").and_then(|v| v.as_str()) {
        if t != "webhook" {
            return Err(field_problem(
                "type",
                "invalid_payload",
                "only webhook destinations exist in v0.1",
            ));
        }
    }
    let endpoint_url = obj
        .get("endpoint_url")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    if endpoint_url.is_empty() {
        return Err(field_problem(
            "endpoint_url",
            "invalid_payload",
            "endpoint_url is required",
        ));
    }
    validate_destination_url(&state, endpoint_url)?;
    let event_types = match obj.get("event_types") {
        Some(v) => validate_event_types(v)?,
        None => {
            return Err(field_problem(
                "event_types",
                "invalid_payload",
                "event_types is required",
            ))
        }
    };
    let secret = match obj.get("signing_secret") {
        Some(Value::String(s)) => {
            if !valid_signing_secret(s) {
                return Err(field_problem(
                    "signing_secret",
                    "invalid_payload",
                    "signing_secret must be 32..128 visible ASCII chars",
                ));
            }
            s.clone()
        }
        Some(Value::Null) | None => eng::generate_signing_secret(),
        _ => {
            return Err(field_problem(
                "signing_secret",
                "invalid_payload",
                "signing_secret must be a string",
            ))
        }
    };
    let concurrency: i32 = obj
        .get("concurrency_limit")
        .and_then(|v| v.as_i64())
        .unwrap_or(5) as i32;
    if !(1..=100).contains(&concurrency) {
        return Err(field_problem(
            "concurrency_limit",
            "invalid_payload",
            "concurrency_limit must be 1..100",
        ));
    }
    let timeout_ms: i32 = obj
        .get("timeout_ms")
        .and_then(|v| v.as_i64())
        .unwrap_or(5000) as i32;
    if !(100..=60000).contains(&timeout_ms) {
        return Err(field_problem(
            "timeout_ms",
            "invalid_payload",
            "timeout_ms must be 100..60000",
        ));
    }
    let max_attempts: i32 = obj
        .get("max_attempts")
        .and_then(|v| v.as_i64())
        .unwrap_or(8) as i32;
    if !(1..=50).contains(&max_attempts) {
        return Err(field_problem(
            "max_attempts",
            "invalid_payload",
            "max_attempts must be 1..50",
        ));
    }
    let (ct, nonce) =
        eng::encrypt_secret(&state.config.master_key, &secret).ok_or_else(internal)?;
    let created_by = format!("api_key:{}", principal.api_key_id);
    let mut tx = state.pool.begin().await.map_err(|_| internal())?;
    let record = store::insert_destination(
        &mut tx,
        name,
        endpoint_url,
        &event_types,
        &ct,
        &nonce,
        concurrency,
        timeout_ms,
        max_attempts,
        &created_by,
    )
    .await
    .map_err(|_| internal())?;
    store::insert_audit(
        &mut tx,
        "destination.created",
        "api_key",
        Some(&created_by),
        Some("destination"),
        Some(&record.destination_id.to_string()),
        &json!({ "name": record.name }),
    )
    .await
    .map_err(|_| internal())?;
    tx.commit().await.map_err(|_| internal())?;
    let mut response = (
        StatusCode::CREATED,
        Json(destination_json(&state, &record, Some(&secret))),
    )
        .into_response();
    if let Ok(loc) = HeaderValue::from_str(&format!("/v1/destinations/{}", record.destination_id)) {
        response.headers_mut().insert("location", loc);
    }
    Ok(response)
}

async fn list_destinations(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> std::result::Result<Json<Value>, ProblemDetails> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Read)?;
    let limit = parse_limit(&query)?;
    let status = query.get("status").map(|s| s.as_str());
    if let Some(s) = status {
        if s != "active" && s != "disabled" {
            return Err(field_problem(
                "status",
                "invalid_payload",
                "status must be active or disabled",
            ));
        }
    }
    let cursor = parse_cursor(&state, &query)?;
    let rows = store::list_destinations(&state.pool, status, cursor, limit + 1)
        .await
        .map_err(|_| internal())?;
    let has_more = rows.len() as i64 > limit;
    let page: Vec<&store::DestinationRecord> = rows.iter().take(limit as usize).collect();
    let next_cursor = if has_more {
        page.last().map(|d| {
            eng::encode_cursor(
                &state.config.master_key,
                d.created_at,
                &d.destination_id.to_string(),
            )
        })
    } else {
        None
    };
    Ok(Json(json!({
        "data": page.iter().map(|d| destination_json(&state, d, None)).collect::<Vec<_>>(),
        "next_cursor": next_cursor,
    })))
}

async fn get_destination_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> std::result::Result<Json<Value>, ProblemDetails> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Read)?;
    let Ok(uuid) = id.parse::<Uuid>() else {
        return Err(problem(
            404,
            "destination_not_found",
            "Destination not found",
            "no such destination",
        ));
    };
    let record = store::get_destination(&state.pool, uuid)
        .await
        .map_err(|_| internal())?
        .ok_or_else(|| {
            problem(
                404,
                "destination_not_found",
                "Destination not found",
                "no such destination",
            )
        })?;
    Ok(Json(destination_json(&state, &record, None)))
}

async fn patch_destination(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: Bytes,
) -> std::result::Result<Json<Value>, ProblemDetails> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Admin)?;
    let Ok(uuid) = id.parse::<Uuid>() else {
        return Err(problem(
            404,
            "destination_not_found",
            "Destination not found",
            "no such destination",
        ));
    };
    let value = parse_json_body(&headers, &body)?;
    let obj = value.as_object().cloned().unwrap_or_default();
    if let Some(p) = reject_unknown(
        &obj,
        &[
            "name",
            "endpoint_url",
            "event_types",
            "status",
            "concurrency_limit",
            "timeout_ms",
            "max_attempts",
            "signing_secret",
        ],
    ) {
        return Err(p);
    }
    if obj.is_empty() {
        return Err(field_problem(
            "",
            "invalid_payload",
            "at least one field is required",
        ));
    }
    let mut patch = store::DestinationPatch::default();
    if let Some(v) = obj.get("name") {
        let s = v.as_str().unwrap_or("");
        if s.is_empty() || s.chars().count() > 200 {
            return Err(field_problem(
                "name",
                "invalid_payload",
                "name must be 1..200 chars",
            ));
        }
        patch.name = Some(s.to_string());
    }
    if let Some(v) = obj.get("endpoint_url") {
        let s = v.as_str().unwrap_or("");
        if s.is_empty() {
            return Err(field_problem(
                "endpoint_url",
                "invalid_payload",
                "endpoint_url must be a string",
            ));
        }
        validate_destination_url(&state, s)?;
        patch.endpoint_url = Some(s.to_string());
    }
    if let Some(v) = obj.get("event_types") {
        patch.event_types = Some(validate_event_types(v)?);
    }
    if let Some(v) = obj.get("status") {
        let s = v.as_str().unwrap_or("");
        if s != "active" && s != "disabled" {
            return Err(field_problem(
                "status",
                "invalid_payload",
                "status must be active or disabled",
            ));
        }
        patch.status = Some(s.to_string());
    }
    if let Some(v) = obj.get("concurrency_limit") {
        let n = v.as_i64().unwrap_or(-1) as i32;
        if !(1..=100).contains(&n) {
            return Err(field_problem(
                "concurrency_limit",
                "invalid_payload",
                "concurrency_limit must be 1..100",
            ));
        }
        patch.concurrency_limit = Some(n);
    }
    if let Some(v) = obj.get("timeout_ms") {
        let n = v.as_i64().unwrap_or(-1) as i32;
        if !(100..=60000).contains(&n) {
            return Err(field_problem(
                "timeout_ms",
                "invalid_payload",
                "timeout_ms must be 100..60000",
            ));
        }
        patch.timeout_ms = Some(n);
    }
    if let Some(v) = obj.get("max_attempts") {
        let n = v.as_i64().unwrap_or(-1) as i32;
        if !(1..=50).contains(&n) {
            return Err(field_problem(
                "max_attempts",
                "invalid_payload",
                "max_attempts must be 1..50",
            ));
        }
        patch.max_attempts = Some(n);
    }
    let mut rotated_secret: Option<String> = None;
    if let Some(v) = obj.get("signing_secret") {
        let Some(s) = v.as_str() else {
            return Err(field_problem(
                "signing_secret",
                "invalid_payload",
                "signing_secret must be a string",
            ));
        };
        if !valid_signing_secret(s) {
            return Err(field_problem(
                "signing_secret",
                "invalid_payload",
                "signing_secret must be 32..128 visible ASCII chars",
            ));
        }
        let (ct, nonce) = eng::encrypt_secret(&state.config.master_key, s).ok_or_else(internal)?;
        patch.secret_ciphertext = Some(ct);
        patch.secret_nonce = Some(nonce);
        rotated_secret = Some(s.to_string());
    }
    let created_by = format!("api_key:{}", principal.api_key_id);
    let mut tx = state.pool.begin().await.map_err(|_| internal())?;
    let record = store::update_destination(&mut tx, uuid, &patch)
        .await
        .map_err(|_| internal())?
        .ok_or_else(|| {
            problem(
                404,
                "destination_not_found",
                "Destination not found",
                "no such destination",
            )
        })?;
    store::insert_audit(
        &mut tx,
        "destination.updated",
        "api_key",
        Some(&created_by),
        Some("destination"),
        Some(&uuid.to_string()),
        &json!({}),
    )
    .await
    .map_err(|_| internal())?;
    if rotated_secret.is_some() {
        store::insert_audit(
            &mut tx,
            "destination.secret.rotated",
            "api_key",
            Some(&created_by),
            Some("destination"),
            Some(&uuid.to_string()),
            &json!({}),
        )
        .await
        .map_err(|_| internal())?;
    }
    tx.commit().await.map_err(|_| internal())?;
    Ok(Json(destination_json(
        &state,
        &record,
        rotated_secret.as_deref(),
    )))
}

async fn delete_destination_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> std::result::Result<Response, ProblemDetails> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Admin)?;
    let Ok(uuid) = id.parse::<Uuid>() else {
        return Err(problem(
            404,
            "destination_not_found",
            "Destination not found",
            "no such destination",
        ));
    };
    let created_by = format!("api_key:{}", principal.api_key_id);
    let mut tx = state.pool.begin().await.map_err(|_| internal())?;
    let deleted = store::delete_destination(&mut tx, uuid)
        .await
        .map_err(|_| internal())?;
    if !deleted {
        return Err(problem(
            404,
            "destination_not_found",
            "Destination not found",
            "no such destination",
        ));
    }
    store::insert_audit(
        &mut tx,
        "destination.deleted",
        "api_key",
        Some(&created_by),
        Some("destination"),
        Some(&uuid.to_string()),
        &json!({}),
    )
    .await
    .map_err(|_| internal())?;
    tx.commit().await.map_err(|_| internal())?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

async fn test_destination(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: Bytes,
) -> std::result::Result<Json<Value>, ProblemDetails> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Admin)?;
    let _ = parse_json_body(&headers, &body)?;
    let Ok(uuid) = id.parse::<Uuid>() else {
        return Err(problem(
            404,
            "destination_not_found",
            "Destination not found",
            "no such destination",
        ));
    };
    let record = store::get_destination(&state.pool, uuid)
        .await
        .map_err(|_| internal())?
        .ok_or_else(|| {
            problem(
                404,
                "destination_not_found",
                "Destination not found",
                "no such destination",
            )
        })?;
    // SSRF check at test time (422 destination_url_blocked).
    validate_destination_url(&state, &record.endpoint_url)?;
    let secret = eng::decrypt_secret(
        &state.config.master_key,
        &record.signing_secret_ciphertext,
        &record.signing_secret_nonce,
    )
    .ok_or_else(internal)?;
    let event_id = format!("evt_test_{}", Uuid::now_v7().simple());
    let payload = json!({
        "event_id": event_id,
        "type": "destination.test",
        "occurred_at": Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
        "data": {
            "destination_id": uuid.to_string(),
            "message": "This is a test event from Open-Engage.",
        },
    });
    let raw = serde_json::to_vec(&payload).unwrap_or_default();
    let timestamp = Utc::now().timestamp().to_string();
    let delivery_id = Uuid::now_v7().to_string();
    let hdrs = eng::webhook_signed_headers(
        &secret,
        &event_id,
        "destination.test",
        &delivery_id,
        1,
        &timestamp,
        &raw,
    );
    let policy = ssrf_policy(&state);
    let resolver: Arc<dyn eng::DnsResolver> = Arc::new(eng::SystemResolver);
    let started = std::time::Instant::now();
    let result = eng::webhook_deliver(
        &policy,
        resolver.as_ref(),
        &eng::WebhookRequest {
            url: record.endpoint_url.clone(),
            body: raw,
            headers: hdrs,
            timeout_ms: record.timeout_ms.max(100) as u64,
        },
    )
    .await;
    let latency = started.elapsed().as_millis() as i64;
    let (delivered, http_status, preview, error) = match result {
        Ok(outcome) => {
            let delivered = (200..300).contains(&outcome.status);
            let preview = String::from_utf8_lossy(
                &outcome.body_preview[..outcome.body_preview.len().min(1024)],
            )
            .to_string();
            let error = if delivered {
                Value::Null
            } else {
                json!(format!("http status {}", outcome.status))
            };
            (delivered, json!(outcome.status), preview, error)
        }
        Err(eng::DeliverError::Blocked(reason)) => {
            return Err(url_blocked(&reason));
        }
        Err(e) => {
            let message = match &e {
                eng::DeliverError::Retryable(m) => m.clone(),
                eng::DeliverError::Permanent(m) => m.clone(),
                eng::DeliverError::Blocked(m) => m.clone(),
            };
            (false, Value::Null, String::new(), json!(message))
        }
    };
    let created_by = format!("api_key:{}", principal.api_key_id);
    {
        let mut tx = state.pool.begin().await.map_err(|_| internal())?;
        let status_str = if delivered { "delivered" } else { "failed" };
        store::touch_destination_test(&mut tx, uuid, status_str)
            .await
            .map_err(|_| internal())?;
        store::insert_audit(
            &mut tx,
            "destination.tested",
            "api_key",
            Some(&created_by),
            Some("destination"),
            Some(&uuid.to_string()),
            &json!({ "delivered": delivered }),
        )
        .await
        .map_err(|_| internal())?;
        tx.commit().await.map_err(|_| internal())?;
    }
    Ok(Json(json!({
        "destination_id": uuid.to_string(),
        "delivered": delivered,
        "http_status": http_status,
        "latency_ms": latency,
        "response_body_preview": preview,
        "error": error,
    })))
}

async fn list_deliveries(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<HashMap<String, String>>,
) -> std::result::Result<Json<Value>, ProblemDetails> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Read)?;
    let Ok(uuid) = id.parse::<Uuid>() else {
        return Err(problem(
            404,
            "destination_not_found",
            "Destination not found",
            "no such destination",
        ));
    };
    // Existence check (404 destination_not_found).
    let _ = store::get_destination(&state.pool, uuid)
        .await
        .map_err(|_| internal())?
        .ok_or_else(|| {
            problem(
                404,
                "destination_not_found",
                "Destination not found",
                "no such destination",
            )
        })?;
    let limit = parse_limit(&query)?;
    let status = query.get("status").map(|s| s.as_str());
    if let Some(s) = status {
        if ![
            "pending",
            "delivering",
            "delivered",
            "failed",
            "dead",
            "cancelled",
        ]
        .contains(&s)
        {
            return Err(field_problem(
                "status",
                "invalid_payload",
                "unknown delivery status",
            ));
        }
    }
    let event_type = query.get("event_type").map(|s| s.as_str());
    if let Some(e) = event_type {
        if !EVENT_TYPES.contains(&e) {
            return Err(field_problem(
                "event_type",
                "invalid_payload",
                "unknown event type",
            ));
        }
    }
    let cursor = parse_cursor(&state, &query)?;
    let rows = store::list_outbound(&state.pool, uuid, status, event_type, cursor, limit + 1)
        .await
        .map_err(|_| internal())?;
    let has_more = rows.len() as i64 > limit;
    let page: Vec<&store::OutboundRecord> = rows.iter().take(limit as usize).collect();
    let next_cursor = if has_more {
        page.last().map(|o| {
            eng::encode_cursor(
                &state.config.master_key,
                o.created_at,
                &o.webhook_event_id.to_string(),
            )
        })
    } else {
        None
    };
    Ok(Json(json!({
        "data": page.iter().map(|o| outbound_json(o)).collect::<Vec<_>>(),
        "next_cursor": next_cursor,
    })))
}

async fn replay_delivery(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((dest_id, delivery_id)): Path<(String, String)>,
    body: Bytes,
) -> std::result::Result<Response, ProblemDetails> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Admin)?;
    let _ = parse_json_body(&headers, &body)?;
    let Ok(dest_uuid) = dest_id.parse::<Uuid>() else {
        return Err(problem(
            404,
            "destination_not_found",
            "Destination not found",
            "no such destination",
        ));
    };
    let Ok(delivery_uuid) = delivery_id.parse::<Uuid>() else {
        return Err(problem(
            404,
            "delivery_not_found",
            "Delivery not found",
            "no such delivery",
        ));
    };
    let created_by = format!("api_key:{}", principal.api_key_id);
    let mut tx = state.pool.begin().await.map_err(|_| internal())?;
    let _ = store::get_destination(&mut *tx, dest_uuid)
        .await
        .map_err(|_| internal())?
        .ok_or_else(|| {
            problem(
                404,
                "destination_not_found",
                "Destination not found",
                "no such destination",
            )
        })?;
    let orig = store::get_outbound(&mut *tx, delivery_uuid)
        .await
        .map_err(|_| internal())?
        .filter(|o| o.destination_id == dest_uuid)
        .ok_or_else(|| {
            problem(
                404,
                "delivery_not_found",
                "Delivery not found",
                "no such delivery",
            )
        })?;
    if ["pending", "delivering", "delivered"].contains(&orig.status.as_str()) {
        return Err(problem(
            409,
            "delivery_not_replayable",
            "Delivery not replayable",
            "only failed, dead or cancelled deliveries can be replayed",
        ));
    }
    // Idempotent replay: a prior live replay of the same original is
    // returned instead of minting a second row.
    let prior: Option<(Uuid,)> = sqlx::query_as(
        "SELECT webhook_event_id FROM delivery.outbound_webhook_events \
         WHERE replay_of=$1 AND status IN ('pending','delivering','delivered') \
         ORDER BY created_at DESC LIMIT 1",
    )
    .bind(delivery_uuid)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|_| internal())?;
    if let Some((prior_id,)) = prior {
        let existing = store::get_outbound(&mut *tx, prior_id)
            .await
            .map_err(|_| internal())?;
        if let Some(existing) = existing {
            return Ok((StatusCode::ACCEPTED, Json(outbound_json(&existing))).into_response());
        }
    }
    let new_id = Uuid::now_v7();
    let record = store::insert_replay(&mut tx, &orig, new_id)
        .await
        .map_err(|_| internal())?;
    store::insert_audit(
        &mut tx,
        "destination.delivery.replayed",
        "api_key",
        Some(&created_by),
        Some("destination"),
        Some(&dest_uuid.to_string()),
        &json!({
            "original_delivery_id": delivery_uuid.to_string(),
            "new_delivery_id": new_id.to_string(),
        }),
    )
    .await
    .map_err(|_| internal())?;
    tx.commit().await.map_err(|_| internal())?;
    Ok((StatusCode::ACCEPTED, Json(outbound_json(&record))).into_response())
}

pub fn mount(router: Router<AppState>) -> Router<AppState> {
    router
        .route(
            "/v1/destinations",
            post(create_destination).get(list_destinations),
        )
        .route(
            "/v1/destinations/{destination_id}",
            get(get_destination_handler)
                .patch(patch_destination)
                .delete(delete_destination_handler),
        )
        .route(
            "/v1/destinations/{destination_id}/test",
            post(test_destination),
        )
        .route(
            "/v1/destinations/{destination_id}/deliveries",
            get(list_deliveries),
        )
        .route(
            "/v1/destinations/{destination_id}/deliveries/{delivery_id}/replay",
            post(replay_delivery),
        )
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn event_types_catalogue_is_nine() {
        assert_eq!(EVENT_TYPES.len(), 9);
        assert!(validate_event_types(&json!(["journey.entered"])).is_ok());
        assert!(validate_event_types(&json!(["bogus"])).is_err());
        assert!(validate_event_types(&json!([])).is_err());
    }

    #[test]
    fn signing_secret_validation() {
        assert!(valid_signing_secret(
            "whsec_5b9e2f7a1c3d4e6f8091a2b3c4d5e6f7"
        ));
        assert!(!valid_signing_secret("short"));
        assert!(!valid_signing_secret(&"x ".repeat(20)));
    }

    // ---- DB integration helpers ----

    fn test_config() -> open_engage_contracts::Config {
        open_engage_contracts::Config {
            database_url: String::new(),
            master_key: vec![7u8; 32],
            pii_hash_key: vec![9u8; 32],
            kdl_dsn: None,
            export_dir: "./data/exports".into(),
            http_addr: "127.0.0.1:0".into(),
            metrics_public: false,
            allow_insecure_webhooks: true,
        }
    }

    async fn fresh_state() -> Option<(open_engage_testkit::TestDb, AppState)> {
        let db = open_engage_testkit::TestDb::fresh().await.ok().flatten()?;
        let state = AppState {
            pool: db.pool.clone(),
            config: std::sync::Arc::new(test_config()),
        };
        Some((db, state))
    }

    async fn seed_api_key(pool: &sqlx::PgPool) -> String {
        let raw = format!("oe_test_{}", Uuid::now_v7().simple());
        sqlx::query(
            "INSERT INTO app.api_keys (api_key_id,name,key_prefix,key_hash,scopes,status) \
             VALUES ($1,'t',$2,$3,$4,'active')",
        )
        .bind(Uuid::now_v7())
        .bind(&raw[..12])
        .bind(crate::hash_api_key(&raw))
        .bind(vec!["admin".to_string(), "read".to_string()])
        .execute(pool)
        .await
        .unwrap();
        raw
    }

    fn auth_headers(raw_key: &str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert(
            "authorization",
            format!("Bearer {raw_key}").parse().unwrap(),
        );
        h.insert("content-type", "application/json".parse().unwrap());
        h
    }

    /// Scripted local HTTP sink: replies by request count (500s first n,
    /// then 200) and records every raw request.
    struct Sink {
        port: u16,
        requests: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    }

    fn spawn_sink(fail_first: usize) -> Sink {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let requests: std::sync::Arc<std::sync::Mutex<Vec<String>>> = Default::default();
        let captured = requests.clone();
        std::thread::spawn(move || {
            let mut count = 0usize;
            for stream in listener.incoming() {
                let mut stream = match stream {
                    Ok(s) => s,
                    Err(_) => continue,
                };
                count += 1;
                use std::io::{Read, Write};
                let _ = stream.set_read_timeout(Some(std::time::Duration::from_secs(3)));
                let mut buf: Vec<u8> = Vec::new();
                let mut chunk = [0u8; 4096];
                // Read headers then body per Content-Length.
                loop {
                    match stream.read(&mut chunk) {
                        Ok(0) => break,
                        Ok(n) => {
                            buf.extend_from_slice(&chunk[..n]);
                            let text = String::from_utf8_lossy(&buf).to_string();
                            if let Some(pos) = text.find("\r\n\r\n") {
                                let head = &text[..pos];
                                let mut clen = 0usize;
                                for line in head.lines() {
                                    if let Some((k, v)) = line.split_once(':') {
                                        if k.trim().eq_ignore_ascii_case("content-length") {
                                            clen = v.trim().parse().unwrap_or(0);
                                        }
                                    }
                                }
                                if buf.len() >= pos + 4 + clen {
                                    break;
                                }
                            }
                        }
                        Err(_) => break,
                    }
                }
                captured
                    .lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&buf).to_string());
                let (status_line, body) = if count <= fail_first {
                    ("HTTP/1.1 500 Internal Server Error", "no")
                } else {
                    ("HTTP/1.1 200 OK", "ok")
                };
                let resp = format!(
                    "{status_line}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes());
                let _ = stream.flush();
            }
        });
        Sink { port, requests }
    }

    fn captured_headers(raw: &str) -> HashMap<String, String> {
        let mut out = HashMap::new();
        let head = raw.split("\r\n\r\n").next().unwrap_or("");
        for line in head.lines().skip(1) {
            if let Some((k, v)) = line.split_once(':') {
                out.insert(k.trim().to_lowercase(), v.trim().to_string());
            }
        }
        out
    }

    fn captured_body(raw: &str) -> &str {
        raw.split("\r\n\r\n").nth(1).unwrap_or("")
    }

    async fn insert_destination_row(
        pool: &sqlx::PgPool,
        cfg: &open_engage_contracts::Config,
        url: &str,
        secret: &str,
        max_attempts: i32,
    ) -> Uuid {
        let (ct, nonce) = eng::encrypt_secret(&cfg.master_key, secret).unwrap();
        let mut conn = pool.acquire().await.unwrap();
        let rec = store::insert_destination(
            &mut conn,
            "sink",
            url,
            &["journey.completed".into()],
            &ct,
            &nonce,
            5,
            5000,
            max_attempts,
            "test",
        )
        .await
        .unwrap();
        drop(conn);
        rec.destination_id
    }

    async fn insert_outbound_and_job(pool: &sqlx::PgPool, dest_id: Uuid, user: &str) -> Uuid {
        let payload = json!({
            "event_id": "evt_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
            "type": "journey.completed",
            "occurred_at": "2026-12-28T10:00:00Z",
            "data": {"user_id": user, "run_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c9"},
        });
        let mut conn = pool.acquire().await.unwrap();
        let ids = store::enqueue_outbound_for_event(
            &mut conn,
            "journey.completed",
            Some(user),
            &format!("journey.completed:test-{dest_id}"),
            &payload,
        )
        .await
        .unwrap();
        drop(conn);
        assert_eq!(ids.len(), 1);
        ids[0]
    }

    async fn seed_user(pool: &sqlx::PgPool, user: &str) {
        sqlx::query(
            "INSERT INTO identity.profiles (user_id,attributes,status) VALUES ($1,'{}','active')",
        )
        .bind(user)
        .execute(pool)
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn webhook_delivered_despite_exhausted_caps_and_quiet_hours() {
        let Some((db, _state)) = fresh_state().await else {
            return;
        };
        let cfg = test_config();
        // Exhaust caps + quiet hours: ActivationPolicyGate must ignore both.
        sqlx::query(
            "INSERT INTO app.settings (key,value) VALUES \
             ('delivery.caps.global','{\"max\":0,\"window\":\"P1D\"}'::jsonb), \
             ('delivery.quiet_hours','{\"timezone\":\"UTC\",\"start\":\"00:00\",\"end\":\"23:59\",\"jitter_seconds\":0}'::jsonb) \
             ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value",
        )
        .execute(&db.pool)
        .await
        .unwrap();
        seed_user(&db.pool, "usr_wh").await;
        let sink = spawn_sink(0);
        let url = format!("http://127.0.0.1:{}/hook", sink.port);
        let secret = "whsec_testsecret_testsecret_0123456789";
        let dest_id = insert_destination_row(&db.pool, &cfg, &url, secret, 8).await;
        let event_id = insert_outbound_and_job(&db.pool, dest_id, "usr_wh").await;
        eng::tick(&db.pool, &cfg).await.unwrap();
        let row: (String, i32) = sqlx::query_as(
            "SELECT status,attempts FROM delivery.outbound_webhook_events WHERE webhook_event_id=$1",
        )
        .bind(event_id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(row, ("delivered".to_string(), 1));
        let caps: i64 = sqlx::query_scalar(
            "SELECT COALESCE(SUM(value),0)::bigint FROM app.usage_counters WHERE counter_key LIKE 'send.user.%'",
        )
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(caps, 0, "webhooks must never increment send caps");
        let requests = sink.requests.lock().unwrap().clone();
        assert_eq!(requests.len(), 1);
        let headers = captured_headers(&requests[0]);
        let ts = headers.get("x-openengage-timestamp").unwrap().clone();
        let sig = headers.get("x-openengage-signature").unwrap().clone();
        assert!(sig.starts_with("v1=") && sig.len() == 67);
        assert!(eng::webhook_verify(
            secret,
            &ts,
            captured_body(&requests[0]).as_bytes(),
            &sig,
        ));
        assert_eq!(
            headers.get("x-openengage-event-type").unwrap(),
            "journey.completed"
        );
        assert_eq!(headers.get("x-openengage-attempt").unwrap(), "1");
        db.teardown().await;
    }

    #[tokio::test]
    async fn webhook_activation_gate_consent_denied_cancels() {
        let Some((db, _state)) = fresh_state().await else {
            return;
        };
        let cfg = test_config();
        seed_user(&db.pool, "usr_gate").await;
        sqlx::query(
            "INSERT INTO identity.consents (user_id,channel,purpose,status,source,occurred_at) \
             VALUES ('usr_gate','webhook','analytics','denied','api',clock_timestamp())",
        )
        .execute(&db.pool)
        .await
        .unwrap();
        let sink = spawn_sink(0);
        let url = format!("http://127.0.0.1:{}/hook", sink.port);
        let dest_id = insert_destination_row(
            &db.pool,
            &cfg,
            &url,
            "whsec_testsecret_testsecret_0123456789",
            8,
        )
        .await;
        let event_id = insert_outbound_and_job(&db.pool, dest_id, "usr_gate").await;
        eng::tick(&db.pool, &cfg).await.unwrap();
        let row: (String, Option<String>) = sqlx::query_as(
            "SELECT status,last_error FROM delivery.outbound_webhook_events WHERE webhook_event_id=$1",
        )
        .bind(event_id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(
            row,
            (
                "cancelled".to_string(),
                Some("consent_required".to_string())
            )
        );
        assert_eq!(sink.requests.lock().unwrap().len(), 0);
        db.teardown().await;
    }

    async fn make_due(pool: &sqlx::PgPool) {
        sqlx::query("UPDATE delivery.jobs SET due_at=clock_timestamp()-interval '1 second' WHERE kind='delivery.webhook'")
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("UPDATE delivery.outbound_webhook_events SET due_at=clock_timestamp()-interval '1 second'")
            .execute(pool)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn webhook_dlq_after_max_attempts_then_replay_delivers() {
        let Some((db, state)) = fresh_state().await else {
            return;
        };
        let cfg = test_config();
        let raw_key = seed_api_key(&db.pool).await;
        seed_user(&db.pool, "usr_dlq").await;
        let sink = spawn_sink(3);
        let url = format!("http://127.0.0.1:{}/hook", sink.port);
        let dest_id = insert_destination_row(
            &db.pool,
            &cfg,
            &url,
            "whsec_testsecret_testsecret_0123456789",
            3,
        )
        .await;
        let event_id = insert_outbound_and_job(&db.pool, dest_id, "usr_dlq").await;
        for _ in 0..3 {
            eng::tick(&db.pool, &cfg).await.unwrap();
            make_due(&db.pool).await;
        }
        let row: (String, i32, Option<DateTime<Utc>>) = sqlx::query_as(
            "SELECT status,attempts,dead_lettered_at FROM delivery.outbound_webhook_events WHERE webhook_event_id=$1",
        )
        .bind(event_id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!((row.0.as_str(), row.1), ("dead", 3));
        assert!(row.2.is_some());
        // Replay via handler -> 202 new pending row replay_of original.
        let headers = auth_headers(&raw_key);
        let resp = replay_delivery(
            axum::extract::State(state.clone()),
            headers.clone(),
            axum::extract::Path((dest_id.to_string(), event_id.to_string())),
            Bytes::new(),
        )
        .await
        .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        let bytes = axum::body::to_bytes(resp.into_body(), 1_000_000)
            .await
            .unwrap();
        let v: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["status"], "pending");
        assert_eq!(v["attempts"], 0);
        assert_eq!(v["replay_of"], event_id.to_string());
        let new_id = v["webhook_event_id"].as_str().unwrap().to_string();
        assert_ne!(new_id, event_id.to_string());
        // Idempotent: replaying the original again returns the live replay.
        let resp2 = replay_delivery(
            axum::extract::State(state.clone()),
            headers,
            axum::extract::Path((dest_id.to_string(), event_id.to_string())),
            Bytes::new(),
        )
        .await
        .unwrap();
        let bytes2 = axum::body::to_bytes(resp2.into_body(), 1_000_000)
            .await
            .unwrap();
        let v2: Value = serde_json::from_slice(&bytes2).unwrap();
        assert_eq!(v2["webhook_event_id"], new_id);
        // Sink now returns 200 (4th request): tick delivers the replay with
        // the same logical event_id in the body.
        eng::tick(&db.pool, &cfg).await.unwrap();
        let row2: String = sqlx::query_scalar(
            "SELECT status FROM delivery.outbound_webhook_events WHERE webhook_event_id=$1",
        )
        .bind(new_id.parse::<Uuid>().unwrap())
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(row2, "delivered");
        let requests = sink.requests.lock().unwrap().clone();
        assert_eq!(requests.len(), 4);
        assert!(captured_body(&requests[3]).contains("evt_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5"));
        db.teardown().await;
    }

    #[tokio::test]
    async fn destination_create_ssrf_blocked_and_secret_only_once() {
        let Some((db, state)) = fresh_state().await else {
            return;
        };
        let raw_key = seed_api_key(&db.pool).await;
        let headers = auth_headers(&raw_key);
        let blocked = json!({
            "name": "evil",
            "endpoint_url": "https://169.254.169.254/latest/meta-data/",
            "event_types": ["journey.completed"],
        });
        let err = create_destination(
            axum::extract::State(state.clone()),
            headers.clone(),
            Bytes::from(serde_json::to_vec(&blocked).unwrap()),
        )
        .await
        .err()
        .unwrap();
        assert_eq!(
            (err.status, err.code.as_str()),
            (422, "destination_url_blocked")
        );
        assert_eq!(err.errors[0].field, "url");
        assert_eq!(err.errors[0].code, "link_local_address");
        // Loopback http is allowed under the test config flag.
        let sink_port = spawn_sink(0).port;
        let ok_body = json!({
            "name": "local sink",
            "endpoint_url": format!("http://127.0.0.1:{sink_port}/hook"),
            "event_types": ["journey.completed"],
            "signing_secret": "whsec_testsecret_testsecret_0123456789",
        });
        let resp = create_destination(
            axum::extract::State(state.clone()),
            headers.clone(),
            Bytes::from(serde_json::to_vec(&ok_body).unwrap()),
        )
        .await
        .unwrap();
        assert_eq!(resp.status(), StatusCode::CREATED);
        let bytes = axum::body::to_bytes(resp.into_body(), 1_000_000)
            .await
            .unwrap();
        let v: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            v["signing_secret"],
            "whsec_testsecret_testsecret_0123456789"
        );
        assert_eq!(v["signing_secret_prefix"], "whsec_test");
        // GET never returns the secret.
        let got = get_destination_handler(
            axum::extract::State(state.clone()),
            headers,
            axum::extract::Path(v["destination_id"].as_str().unwrap().to_string()),
        )
        .await
        .unwrap();
        assert!(got.0.get("signing_secret").is_none());
        let _ = state;
        db.teardown().await;
    }

    #[tokio::test]
    async fn ses_and_twilio_adapters_against_local_mocks() {
        // SES mock: scripted 200 {"MessageId": ...}; assert SigV4 + body.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let captured: std::sync::Arc<std::sync::Mutex<Vec<String>>> = Default::default();
        let cap2 = captured.clone();
        std::thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                use std::io::{Read, Write};
                let _ = stream.set_read_timeout(Some(std::time::Duration::from_secs(3)));
                let mut buf = String::new();
                let mut chunk = [0u8; 8192];
                loop {
                    match stream.read(&mut chunk) {
                        Ok(0) => break,
                        Ok(n) => {
                            buf.push_str(&String::from_utf8_lossy(&chunk[..n]));
                            if buf.contains("\r\n\r\n") {
                                let clen: usize = buf
                                    .lines()
                                    .find_map(|l| {
                                        let (k, v) = l.split_once(':')?;
                                        if k.trim().eq_ignore_ascii_case("content-length") {
                                            v.trim().parse().ok()
                                        } else {
                                            None
                                        }
                                    })
                                    .unwrap_or(0);
                                let body_len =
                                    buf.split("\r\n\r\n").nth(1).map(|b| b.len()).unwrap_or(0);
                                if body_len >= clen {
                                    break;
                                }
                            }
                        }
                        Err(_) => break,
                    }
                }
                cap2.lock().unwrap().push(buf);
                let resp = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 26\r\nConnection: close\r\n\r\n{\"MessageId\":\"ses-mock-1\"}";
                let _ = stream.write_all(resp.as_bytes());
            }
        });
        let ses = eng::SesAdapter::new(
            eng::SesConfig {
                access_key_id: "AKIAEXAMPLE".into(),
                secret_access_key: "secretsecret".into(),
                region: "us-east-1".into(),
                from_email: Some("from@example.com".into()),
            },
            format!("http://127.0.0.1:{port}"),
        )
        .unwrap();
        let out = ses
            .send_email(&eng::SesSendRequest {
                from: "from@example.com".into(),
                to: "to@example.com".into(),
                subject: "Hi there".into(),
                html: Some("<p>Hello</p>".into()),
                text: None,
                tags: vec![("message_id".into(), "m1".into())],
                unsubscribe_url: Some("https://example.com/unsubscribe/tok".into()),
            })
            .await
            .unwrap();
        assert_eq!(out.provider_message_id, "ses-mock-1");
        let requests = captured.lock().unwrap().clone();
        assert_eq!(requests.len(), 1);
        assert!(requests[0].contains("AWS4-HMAC-SHA256 Credential=AKIAEXAMPLE/"));
        assert!(requests[0].contains("/v2/email/outbound-emails"));
        assert!(requests[0].contains("List-Unsubscribe"));
        assert!(requests[0].contains("from@example.com"));

        // Twilio mock: scripted 201 {"sid": ...}; assert Basic auth + form.
        let listener2 = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port2 = listener2.local_addr().unwrap().port();
        let captured2: std::sync::Arc<std::sync::Mutex<Vec<String>>> = Default::default();
        let cap3 = captured2.clone();
        std::thread::spawn(move || {
            if let Ok((mut stream, _)) = listener2.accept() {
                use std::io::{Read, Write};
                let _ = stream.set_read_timeout(Some(std::time::Duration::from_secs(3)));
                let mut buf = String::new();
                let mut chunk = [0u8; 8192];
                loop {
                    match stream.read(&mut chunk) {
                        Ok(0) => break,
                        Ok(n) => {
                            buf.push_str(&String::from_utf8_lossy(&chunk[..n]));
                            if buf.contains("\r\n\r\n") {
                                let clen: usize = buf
                                    .lines()
                                    .find_map(|l| {
                                        let (k, v) = l.split_once(':')?;
                                        if k.trim().eq_ignore_ascii_case("content-length") {
                                            v.trim().parse().ok()
                                        } else {
                                            None
                                        }
                                    })
                                    .unwrap_or(0);
                                let body_len =
                                    buf.split("\r\n\r\n").nth(1).map(|b| b.len()).unwrap_or(0);
                                if body_len >= clen {
                                    break;
                                }
                            }
                        }
                        Err(_) => break,
                    }
                }
                cap3.lock().unwrap().push(buf);
                let resp = "HTTP/1.1 201 Created\r\nContent-Type: application/json\r\nContent-Length: 26\r\nConnection: close\r\n\r\n{\"sid\":\"SMmock1234567890\"}";
                let _ = stream.write_all(resp.as_bytes());
            }
        });
        let twilio = eng::TwilioAdapter::new(
            eng::TwilioConfig {
                account_sid: "ACtest".into(),
                auth_token: "tok".into(),
                from_number: "+15550001111".into(),
            },
            format!("http://127.0.0.1:{port2}/2010-04-01/Accounts/{{sid}}/Messages.json"),
        )
        .unwrap();
        let out2 = twilio
            .send_sms(&eng::TwilioSendRequest {
                to: "+15552223333".into(),
                body: "hello".into(),
                status_callback: Some("https://example.com/webhooks/providers/twilio".into()),
            })
            .await
            .unwrap();
        assert_eq!(out2.provider_message_id, "SMmock1234567890");
        let requests2 = captured2.lock().unwrap().clone();
        assert_eq!(requests2.len(), 1);
        use base64::Engine;
        let basic = base64::engine::general_purpose::STANDARD.encode("ACtest:tok");
        assert!(requests2[0].contains(&format!("Basic {basic}")));
        assert!(requests2[0].contains("StatusCallback="));
        assert!(requests2[0].contains("/Accounts/ACtest/Messages.json"));
    }

    #[tokio::test]
    async fn webhook_redirect_to_private_is_blocked() {
        // Local sink answers 302 -> https://127.0.0.1/hook (loopback block
        // in prod policy); the second hop must never be dialed.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let hits: std::sync::Arc<std::sync::atomic::AtomicUsize> = Default::default();
        let hits2 = hits.clone();
        std::thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                hits2.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                use std::io::{Read, Write};
                let mut buf = [0u8; 4096];
                let _ = stream.read(&mut buf);
                let resp = "HTTP/1.1 302 Found\r\nLocation: https://127.0.0.1/hook\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                let _ = stream.write_all(resp.as_bytes());
            }
        });
        let policy = eng::SsrfPolicy::default(); // prod: no dev loopback
        let resolver = eng::SystemResolver;
        let url = format!("http://127.0.0.1:{port}/hook");
        // http to loopback is scheme-blocked in prod before dialing; to
        // exercise the redirect hop itself use dev policy for hop 1 and
        // assert hop 2 (https loopback) is blocked.
        let dev_policy = eng::SsrfPolicy {
            allow_insecure_loopback: true,
            ..Default::default()
        };
        let result = eng::webhook_deliver(
            &dev_policy,
            &resolver,
            &eng::WebhookRequest {
                url,
                body: b"{}".to_vec(),
                headers: vec![],
                timeout_ms: 3000,
            },
        )
        .await;
        match result {
            Err(eng::DeliverError::Blocked(reason)) => {
                assert_eq!(reason, "loopback_address");
            }
            other => panic!(
                "expected SSRF block, got {other:?} hits={}",
                hits.load(std::sync::atomic::Ordering::SeqCst)
            ),
        }
        assert_eq!(
            hits.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "only the first hop dialed"
        );
        let _ = policy;
    }

    #[tokio::test]
    async fn activation_gate_erased_user_cancels() {
        let Some((db, _state)) = fresh_state().await else {
            return;
        };
        let cfg = test_config();
        seed_user(&db.pool, "usr_erased").await;
        sqlx::query(
            "INSERT INTO identity.deletion_requests (user_id,requested_by,status) VALUES ('usr_erased','test','completed')",
        )
        .execute(&db.pool)
        .await
        .unwrap();
        let sink = spawn_sink(0);
        let url = format!("http://127.0.0.1:{}/hook", sink.port);
        let dest_id = insert_destination_row(
            &db.pool,
            &cfg,
            &url,
            "whsec_testsecret_testsecret_0123456789",
            8,
        )
        .await;
        let event_id = insert_outbound_and_job(&db.pool, dest_id, "usr_erased").await;
        eng::tick(&db.pool, &cfg).await.unwrap();
        let row: (String, Option<String>) = sqlx::query_as(
            "SELECT status,last_error FROM delivery.outbound_webhook_events WHERE webhook_event_id=$1",
        )
        .bind(event_id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(
            row,
            ("cancelled".to_string(), Some("user_erased".to_string()))
        );
        assert_eq!(sink.requests.lock().unwrap().len(), 0);
        db.teardown().await;
    }

    #[tokio::test]
    async fn destination_test_handler_delivers_signed() {
        let Some((db, state)) = fresh_state().await else {
            return;
        };
        let cfg = test_config();
        let raw_key = seed_api_key(&db.pool).await;
        let sink = spawn_sink(0);
        let url = format!("http://127.0.0.1:{}/hook", sink.port);
        let dest_id = insert_destination_row(
            &db.pool,
            &cfg,
            &url,
            "whsec_testsecret_testsecret_0123456789",
            8,
        )
        .await;
        let headers = auth_headers(&raw_key);
        let resp = test_destination(
            axum::extract::State(state.clone()),
            headers.clone(),
            axum::extract::Path(dest_id.to_string()),
            Bytes::from_static(b"{}"),
        )
        .await
        .unwrap();
        let v: Value = resp.0;
        assert_eq!(v["delivered"], true);
        assert_eq!(v["http_status"], 200);
        assert_eq!(v["response_body_preview"], "ok");
        let requests = sink.requests.lock().unwrap().clone();
        assert_eq!(requests.len(), 1);
        let hdrs = captured_headers(&requests[0]);
        assert_eq!(
            hdrs.get("x-openengage-event-type").unwrap(),
            "destination.test"
        );
        // Deliveries list handler returns the (empty) page.
        let listed = list_deliveries(
            axum::extract::State(state),
            headers,
            axum::extract::Path(dest_id.to_string()),
            axum::extract::Query(HashMap::new()),
        )
        .await
        .unwrap();
        assert_eq!(listed.0["data"].as_array().unwrap().len(), 0);
        db.teardown().await;
    }
}
