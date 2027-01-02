use crate::services::ServiceState;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use laravel::http::NoContent;
use open_engage_domain::Scope;
use open_engage_engine::delivery as eng;
use open_engage_storage::delivery as store;
use serde_json::{Value, json};
use uuid::Uuid;

use super::super::common::{
    authorize_scope, field_err, internal, json_resp, problem_field, query_map, route_param,
    svc_or_internal,
};
use crate::services::Services;

use super::*;

// ---------------------------------------------------------------------------
// Destinations (01 section 10.1)
// ---------------------------------------------------------------------------

fn url_blocked(reason: &str) -> Response {
    let detail =
        format!("Destination URL is blocked by the outbound network policy (reason: {reason}).");
    problem_field(
        422,
        "destination_url_blocked",
        "Destination URL blocked",
        &detail,
        "url",
        reason,
        "Destination URL is blocked by the outbound network policy.",
    )
}

fn ssrf_policy(svc: &Services) -> eng::SsrfPolicy {
    let mut policy = eng::SsrfPolicy::from_env();
    policy.allow_insecure_loopback = svc.config.allow_insecure_webhooks;
    policy
}

fn validate_destination_url(svc: &Services, url: &str) -> Result<(), Response> {
    let resolver = eng::SystemResolver;
    eng::validate_webhook_url(url, &ssrf_policy(svc), &resolver)
        .map(|_| ())
        .map_err(|reason| url_blocked(&reason))
}

fn destination_json(svc: &Services, d: &store::DestinationRecord, secret: Option<&str>) -> Value {
    let fmt = |x: &Option<DateTime<Utc>>| x.map(|v| v.format("%Y-%m-%dT%H:%M:%SZ").to_string());
    let prefix = eng::decrypt_secret(
        &svc.config.master_key,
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
    if let Some(secret) = secret
        && let Some(obj) = v.as_object_mut()
    {
        obj.insert("signing_secret".into(), json!(secret));
    }
    v
}

pub(super) fn outbound_json(o: &store::OutboundRecord) -> Value {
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

fn validate_event_types(v: &Value) -> Result<Vec<String>, Response> {
    let Some(arr) = v.as_array() else {
        return Err(field_err(
            "event_types",
            "invalid_payload",
            "event_types must be an array",
        ));
    };
    if arr.is_empty() || arr.len() > 9 {
        return Err(field_err(
            "event_types",
            "invalid_payload",
            "event_types must have 1..9 entries",
        ));
    }
    let mut out: Vec<String> = Vec::new();
    for item in arr {
        let Some(s) = item.as_str() else {
            return Err(field_err(
                "event_types",
                "invalid_payload",
                "event_types entries must be strings",
            ));
        };
        if !EVENT_TYPES.contains(&s) {
            return Err(field_err(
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
        return Err(field_err(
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

pub(super) async fn create_destination(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin, state).await?;
    let value = parse_json_body(request, body_bytes(request), true)?;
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
        return Err(field_err(
            "name",
            "invalid_payload",
            "name must be 1..200 chars",
        ));
    }
    if let Some(t) = obj.get("type").and_then(|v| v.as_str())
        && t != "webhook"
    {
        return Err(field_err(
            "type",
            "invalid_payload",
            "only webhook destinations exist in v0.1",
        ));
    }
    let endpoint_url = obj
        .get("endpoint_url")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    if endpoint_url.is_empty() {
        return Err(field_err(
            "endpoint_url",
            "invalid_payload",
            "endpoint_url is required",
        ));
    }
    let svc = svc_or_internal(state).await?;
    validate_destination_url(&svc, endpoint_url)?;
    let event_types = match obj.get("event_types") {
        Some(v) => validate_event_types(v)?,
        None => {
            return Err(field_err(
                "event_types",
                "invalid_payload",
                "event_types is required",
            ));
        }
    };
    let secret = match obj.get("signing_secret") {
        Some(Value::String(s)) => {
            if !valid_signing_secret(s) {
                return Err(field_err(
                    "signing_secret",
                    "invalid_payload",
                    "signing_secret must be 32..128 visible ASCII chars",
                ));
            }
            s.clone()
        }
        Some(Value::Null) | None => eng::generate_signing_secret(),
        _ => {
            return Err(field_err(
                "signing_secret",
                "invalid_payload",
                "signing_secret must be a string",
            ));
        }
    };
    let concurrency: i32 = obj
        .get("concurrency_limit")
        .and_then(|v| v.as_i64())
        .unwrap_or(5) as i32;
    if !(1..=100).contains(&concurrency) {
        return Err(field_err(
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
        return Err(field_err(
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
        return Err(field_err(
            "max_attempts",
            "invalid_payload",
            "max_attempts must be 1..50",
        ));
    }
    let (ct, nonce) = eng::encrypt_secret(&svc.config.master_key, &secret).ok_or_else(internal)?;
    let created_by = principal.actor.clone();
    let mut tx = svc.pool.begin().await.map_err(|_| internal())?;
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
    Ok(
        Response::new(Json(destination_json(&svc, &record, Some(&secret))))
            .with_status(201)
            .with_header(
                "location",
                format!("/v1/destinations/{}", record.destination_id),
            ),
    )
}

pub(super) async fn list_destinations(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    authorize_scope(request, Scope::Read, state).await?;
    let query = query_map(request);
    let limit = parse_limit(&query)?;
    let status = query.get("status").map(|s| s.as_str());
    if let Some(s) = status
        && s != "active"
        && s != "disabled"
    {
        return Err(field_err(
            "status",
            "invalid_payload",
            "status must be active or disabled",
        ));
    }
    let svc = svc_or_internal(state).await?;
    let cursor = parse_cursor_uuid(&svc, &query)?;
    let rows = store::list_destinations(&svc.pool, status, cursor, limit + 1)
        .await
        .map_err(|_| internal())?;
    let has_more = rows.len() as i64 > limit;
    let page: Vec<&store::DestinationRecord> = rows.iter().take(limit as usize).collect();
    let next_cursor = if has_more {
        page.last().map(|d| {
            eng::encode_cursor(
                &svc.config.master_key,
                d.created_at,
                &d.destination_id.to_string(),
            )
        })
    } else {
        None
    };
    Ok(json_resp(
        json!({
            "data": page.iter().map(|d| destination_json(&svc, d, None)).collect::<Vec<_>>(),
            "next_cursor": next_cursor,
        }),
        200,
    ))
}

pub(super) async fn get_destination(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    authorize_scope(request, Scope::Read, state).await?;
    let id = route_param(request, "destination_id");
    let Ok(uuid) = id.parse::<Uuid>() else {
        return Err(destination_not_found());
    };
    let svc = svc_or_internal(state).await?;
    let record = store::get_destination(&svc.pool, uuid)
        .await
        .map_err(|_| internal())?
        .ok_or_else(destination_not_found)?;
    Ok(json_resp(destination_json(&svc, &record, None), 200))
}

pub(super) async fn patch_destination(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin, state).await?;
    let id = route_param(request, "destination_id");
    let Ok(uuid) = id.parse::<Uuid>() else {
        return Err(destination_not_found());
    };
    let value = parse_json_body(request, body_bytes(request), true)?;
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
        return Err(field_err(
            "",
            "invalid_payload",
            "at least one field is required",
        ));
    }
    let svc = svc_or_internal(state).await?;
    let mut patch = store::DestinationPatch::default();
    if let Some(v) = obj.get("name") {
        let s = v.as_str().unwrap_or("");
        if s.is_empty() || s.chars().count() > 200 {
            return Err(field_err(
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
            return Err(field_err(
                "endpoint_url",
                "invalid_payload",
                "endpoint_url must be a string",
            ));
        }
        validate_destination_url(&svc, s)?;
        patch.endpoint_url = Some(s.to_string());
    }
    if let Some(v) = obj.get("event_types") {
        patch.event_types = Some(validate_event_types(v)?);
    }
    if let Some(v) = obj.get("status") {
        let s = v.as_str().unwrap_or("");
        if s != "active" && s != "disabled" {
            return Err(field_err(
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
            return Err(field_err(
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
            return Err(field_err(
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
            return Err(field_err(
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
            return Err(field_err(
                "signing_secret",
                "invalid_payload",
                "signing_secret must be a string",
            ));
        };
        if !valid_signing_secret(s) {
            return Err(field_err(
                "signing_secret",
                "invalid_payload",
                "signing_secret must be 32..128 visible ASCII chars",
            ));
        }
        let (ct, nonce) = eng::encrypt_secret(&svc.config.master_key, s).ok_or_else(internal)?;
        patch.secret_ciphertext = Some(ct);
        patch.secret_nonce = Some(nonce);
        rotated_secret = Some(s.to_string());
    }
    let created_by = principal.actor.clone();
    let mut tx = svc.pool.begin().await.map_err(|_| internal())?;
    let record = store::update_destination(&mut tx, uuid, &patch)
        .await
        .map_err(|_| internal())?
        .ok_or_else(destination_not_found)?;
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
    Ok(json_resp(
        destination_json(&svc, &record, rotated_secret.as_deref()),
        200,
    ))
}

pub(super) async fn delete_destination(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin, state).await?;
    let id = route_param(request, "destination_id");
    let Ok(uuid) = id.parse::<Uuid>() else {
        return Err(destination_not_found());
    };
    let svc = svc_or_internal(state).await?;
    let created_by = principal.actor.clone();
    let mut tx = svc.pool.begin().await.map_err(|_| internal())?;
    let deleted = store::delete_destination(&mut tx, uuid)
        .await
        .map_err(|_| internal())?;
    if !deleted {
        return Err(destination_not_found());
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
    Ok(Response::new(NoContent))
}

pub(super) async fn test_destination(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin, state).await?;
    let _ = parse_json_body(request, body_bytes(request), true)?;
    let id = route_param(request, "destination_id");
    let Ok(uuid) = id.parse::<Uuid>() else {
        return Err(destination_not_found());
    };
    let svc = svc_or_internal(state).await?;
    let record = store::get_destination(&svc.pool, uuid)
        .await
        .map_err(|_| internal())?
        .ok_or_else(destination_not_found)?;
    // SSRF check at test time (422 destination_url_blocked).
    validate_destination_url(&svc, &record.endpoint_url)?;
    let secret = eng::decrypt_secret(
        &svc.config.master_key,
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
    let policy = ssrf_policy(&svc);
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
    let created_by = principal.actor.clone();
    {
        let mut tx = svc.pool.begin().await.map_err(|_| internal())?;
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
    Ok(json_resp(
        json!({
            "destination_id": uuid.to_string(),
            "delivered": delivered,
            "http_status": http_status,
            "latency_ms": latency,
            "response_body_preview": preview,
            "error": error,
        }),
        200,
    ))
}
