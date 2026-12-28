//! Templates, messages, destinations, provider webhooks and unsubscribe
//! (01 sections 9, 10, 13). Ported from the axum routes in
//! `apps/api/src/routes/templates_messages.rs`, `destinations.rs` and
//! `webhooks_in.rs`: same engine/storage calls, status codes, JSON shapes
//! and ordering. API-group routes are registered without the `/v1` prefix
//! (the api group adds it); provider receivers and unsubscribe are
//! ungrouped (no prefix, no session/CSRF) via `register_plain`.

use std::collections::HashMap;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use laravel::http::NoContent;
use laravel::prelude::*;
use open_engage_contracts::{FieldError, ProblemDetails, codes};
use open_engage_domain::Scope;
use open_engage_engine::delivery as eng;
use open_engage_storage::delivery as store;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::problem_response;
use crate::http::auth::{Principal, authorize};
use crate::services::{Services, services};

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

const LEDGER_STATUSES: &[&str] = &[
    "queued",
    "sending",
    "accepted",
    "delivered",
    "opened",
    "clicked",
    "bounced",
    "failed",
    "suppressed",
    "reconciled",
];

const DELIVERY_STATUSES: &[&str] = &[
    "pending",
    "delivering",
    "delivered",
    "failed",
    "dead",
    "cancelled",
];

// ---------------------------------------------------------------------------
// Problem-response helpers. Plain problems go through the shared
// `problem_response`; field-carrying problems cannot (it has no errors
// parameter), so they build the identical response with `errors[]` here.
// ---------------------------------------------------------------------------

fn prob(status: u16, code: &str, title: &str, detail: &str) -> Response {
    problem_response(status, code, title, detail)
}

fn problem_field(
    status: u16,
    code: &str,
    title: &str,
    detail: &str,
    field: &str,
    field_code: &str,
    message: &str,
) -> Response {
    let problem = ProblemDetails::new(status, code, title, detail).with_errors(vec![FieldError {
        field: field.to_string(),
        code: field_code.to_string(),
        message: message.to_string(),
    }]);
    Response::new(Json(problem))
        .with_status(status)
        .with_header("content-type", "application/problem+json")
}

fn field_err(field: &str, code: &str, message: &str) -> Response {
    problem_field(
        422,
        "invalid_payload",
        "Invalid payload",
        message,
        field,
        code,
        message,
    )
}

fn internal() -> Response {
    prob(
        500,
        "internal_error",
        "Internal Server Error",
        "internal error",
    )
}

fn service_unavailable(detail: &str) -> Response {
    prob(503, "service_unavailable", "Service Unavailable", detail)
}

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

async fn svc_or_internal() -> Result<&'static Services, Response> {
    services().await.map_err(|_| internal())
}

async fn svc_or_unavailable(detail: &str) -> Result<&'static Services, Response> {
    services().await.map_err(|_| service_unavailable(detail))
}

fn route_param<'a>(request: &'a Request, name: &str) -> &'a str {
    request.route(name).unwrap_or_default()
}

fn json_resp(value: Value, status: u16) -> Response {
    Response::new(Json(value)).with_status(status)
}

/// Parse the raw body exactly as the axum routes did: content-type gate,
/// 1 MiB cap, JSON syntax, object shape. `lenient` mirrors the
/// destinations variant (empty body -> `{}`, content-type only enforced
/// for non-empty bodies); the templates/messages variant is strict.
/// Multipart bodies never reach `content()`, so a missing body counts as
/// non-empty for the content-type gate.
fn parse_json_body(
    request: &Request,
    body: Option<&[u8]>,
    lenient: bool,
) -> Result<Value, Response> {
    let ct = request.header("content-type").unwrap_or("");
    if lenient {
        let nonempty = body.map(|b| !b.is_empty()).unwrap_or(true);
        if nonempty && !ct.contains("application/json") {
            return Err(prob(
                415,
                "unsupported_media_type",
                "Unsupported media type",
                "expected application/json",
            ));
        }
    } else if !ct.contains("application/json") {
        return Err(prob(
            415,
            "unsupported_media_type",
            "Unsupported media type",
            "expected application/json",
        ));
    }
    let body = body.unwrap_or(&[]);
    if body.len() > 1_048_576 {
        return Err(prob(
            413,
            "payload_too_large",
            "Payload too large",
            "request body exceeds 1048576 bytes",
        ));
    }
    if lenient && body.is_empty() {
        return Ok(json!({}));
    }
    let v: Value = serde_json::from_slice(body).map_err(|_| {
        prob(
            400,
            "invalid_json",
            "Invalid JSON",
            "request body is not valid JSON",
        )
    })?;
    if !v.is_object() {
        return Err(field_err("", "invalid_payload", "expected a JSON object"));
    }
    Ok(v)
}

fn body_bytes(request: &Request) -> Option<&[u8]> {
    request.content().map(|b| &b[..])
}

fn reject_unknown(obj: &serde_json::Map<String, Value>, allowed: &[&str]) -> Option<Response> {
    for key in obj.keys() {
        if !allowed.contains(&key.as_str()) {
            return Some(field_err(key, "invalid_payload", "unknown field"));
        }
    }
    None
}

fn str_field<'a>(obj: &'a serde_json::Map<String, Value>, name: &str) -> Option<&'a str> {
    obj.get(name).and_then(|v| v.as_str())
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

fn query_map(request: &Request) -> HashMap<String, String> {
    let mut map = HashMap::new();
    if let Some(query) = request.uri().query() {
        for pair in query.split('&') {
            if pair.is_empty() {
                continue;
            }
            let (key, value) = match pair.split_once('=') {
                Some((k, v)) => (k, v),
                None => (pair, ""),
            };
            map.insert(percent_decode(key), percent_decode(value));
        }
    }
    map
}

fn parse_limit(query: &HashMap<String, String>) -> Result<i64, Response> {
    match query.get("limit") {
        None => Ok(50),
        Some(raw) => match raw.parse::<i64>() {
            Ok(n) if (1..=200).contains(&n) => Ok(n),
            _ => Err(field_err(
                "limit",
                "invalid_payload",
                "limit must be 1..200",
            )),
        },
    }
}

fn invalid_cursor() -> Response {
    problem_field(
        422,
        "invalid_cursor",
        "Invalid cursor",
        "cursor is invalid or expired",
        "cursor",
        "invalid_cursor",
        "cursor is invalid or expired",
    )
}

fn parse_cursor_str(
    svc: &Services,
    query: &HashMap<String, String>,
) -> Result<Option<(DateTime<Utc>, String)>, Response> {
    match query.get("cursor") {
        None => Ok(None),
        Some(raw) => eng::decode_cursor(&svc.config.master_key, raw)
            .map(Some)
            .ok_or_else(invalid_cursor),
    }
}

fn parse_cursor_uuid(
    svc: &Services,
    query: &HashMap<String, String>,
) -> Result<Option<(DateTime<Utc>, Uuid)>, Response> {
    match query.get("cursor") {
        None => Ok(None),
        Some(raw) => {
            let decoded = eng::decode_cursor(&svc.config.master_key, raw)
                .and_then(|(ts, id)| id.parse::<Uuid>().ok().map(|u| (ts, u)));
            decoded.map(Some).ok_or_else(invalid_cursor)
        }
    }
}

fn fmt_ts(d: DateTime<Utc>) -> String {
    d.format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

fn template_json(t: &store::TemplateRecord) -> Value {
    json!({
        "template_id": t.template_id.to_string(),
        "name": t.name,
        "channel": t.channel,
        "version": t.version,
        "status": t.status,
        "subject": t.subject,
        "body": t.body,
        "from_email": t.from_email,
        "from_name": t.from_name,
        "reply_to": t.reply_to,
        "created_at": fmt_ts(t.created_at),
        "updated_at": fmt_ts(t.updated_at),
    })
}

fn ledger_json(l: &store::LedgerRecord) -> Value {
    let fmt = |d: &Option<DateTime<Utc>>| d.map(|x| x.format("%Y-%m-%dT%H:%M:%SZ").to_string());
    json!({
        "message_id": l.message_id,
        "user_id": l.user_id,
        "channel": l.channel,
        "origin": l.origin,
        "idempotency_key": l.idempotency_key,
        "journey_id": l.journey_id.map(|u| u.to_string()),
        "run_id": l.run_id.map(|u| u.to_string()),
        "node_id": l.node_id,
        "journey_version": l.journey_version,
        "template_id": l.template_id.map(|u| u.to_string()),
        "recipient_hash": l.recipient_hash.as_ref().map(hex::encode),
        "provider": l.provider,
        "provider_message_id": l.provider_message_id,
        "status": l.status,
        "status_reason": l.status_reason,
        "attempts": l.attempts,
        "scheduled_at": fmt(&l.scheduled_at),
        "sent_at": fmt(&l.sent_at),
        "accepted_at": fmt(&l.accepted_at),
        "delivered_at": fmt(&l.delivered_at),
        "opened_at": fmt(&l.opened_at),
        "clicked_at": fmt(&l.clicked_at),
        "bounced_at": fmt(&l.bounced_at),
        "failed_at": fmt(&l.failed_at),
        "suppressed_at": fmt(&l.suppressed_at),
        "reconciled_at": fmt(&l.reconciled_at),
        "metadata": l.metadata,
        "created_at": fmt(&Some(l.created_at)),
        "updated_at": fmt(&Some(l.updated_at)),
    })
}

fn template_not_found() -> Response {
    prob(
        404,
        "template_not_found",
        "Template not found",
        "no such template",
    )
}

fn destination_not_found() -> Response {
    prob(
        404,
        "destination_not_found",
        "Destination not found",
        "no such destination",
    )
}

// ---------------------------------------------------------------------------
// Templates (01 section 9.3)
// ---------------------------------------------------------------------------

async fn create_template(request: &Request) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin).await?;
    let value = parse_json_body(request, body_bytes(request), false)?;
    let obj = value.as_object().cloned().unwrap_or_default();
    if let Some(p) = reject_unknown(
        &obj,
        &[
            "name",
            "channel",
            "subject",
            "body",
            "from_email",
            "from_name",
            "reply_to",
            "status",
        ],
    ) {
        return Err(p);
    }
    let name = str_field(&obj, "name").unwrap_or("");
    if name.is_empty() || name.chars().count() > 200 {
        return Err(field_err(
            "name",
            "invalid_payload",
            "name must be 1..200 chars",
        ));
    }
    let channel = str_field(&obj, "channel").unwrap_or("");
    if channel != "email" && channel != "sms" {
        return Err(field_err(
            "channel",
            "invalid_payload",
            "channel must be email or sms",
        ));
    }
    let subject = obj
        .get("subject")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    if channel == "email" {
        match &subject {
            Some(s) if !s.is_empty() && s.chars().count() <= 500 => {}
            _ => {
                return Err(field_err(
                    "subject",
                    "invalid_payload",
                    "email templates require subject 1..500 chars",
                ));
            }
        }
    } else if subject.is_some() {
        return Err(field_err(
            "subject",
            "invalid_payload",
            "sms templates must not have a subject",
        ));
    }
    let template_body = str_field(&obj, "body").unwrap_or("");
    if template_body.is_empty() {
        return Err(field_err("body", "invalid_payload", "body is required"));
    }
    if template_body.len() > 512_000 {
        return Err(field_err(
            "body",
            "invalid_template",
            "body exceeds 512000 bytes",
        ));
    }
    if channel == "sms" && template_body.chars().count() > 1600 {
        return Err(field_err(
            "body",
            "invalid_payload",
            "sms body must be <= 1600 chars",
        ));
    }
    let from_email = str_field(&obj, "from_email").map(|s| s.to_string());
    let from_name = str_field(&obj, "from_name").map(|s| s.to_string());
    let reply_to = str_field(&obj, "reply_to").map(|s| s.to_string());
    if channel == "sms" && (from_email.is_some() || from_name.is_some() || reply_to.is_some()) {
        return Err(field_err(
            "from_email",
            "invalid_payload",
            "from_* fields are email only",
        ));
    }
    let status = str_field(&obj, "status").unwrap_or("active");
    if !["draft", "active", "archived"].contains(&status) {
        return Err(problem_field(
            422,
            "invalid_template",
            "Invalid template",
            "status must be draft, active or archived",
            "status",
            "invalid_template",
            "status must be draft, active or archived",
        ));
    }
    if let Err(message) = eng::validate_template(template_body) {
        return Err(problem_field(
            422,
            "invalid_template",
            "Invalid template",
            &message,
            "body",
            "invalid_template",
            &message,
        ));
    }
    if let Some(s) = &subject
        && let Err(message) = eng::validate_template(s)
    {
        return Err(problem_field(
            422,
            "invalid_template",
            "Invalid template",
            &message,
            "subject",
            "invalid_template",
            &message,
        ));
    }
    let svc = svc_or_internal().await?;
    let created_by = principal.actor.clone();
    let mut tx = svc.pool.begin().await.map_err(|_| internal())?;
    let record = store::insert_template(
        &mut *tx,
        name,
        channel,
        status,
        subject.as_deref(),
        template_body,
        from_email.as_deref(),
        from_name.as_deref(),
        reply_to.as_deref(),
        &created_by,
    )
    .await
    .map_err(|_| internal())?;
    store::insert_audit(
        &mut tx,
        "template.created",
        "api_key",
        Some(&created_by),
        Some("template"),
        Some(&record.template_id.to_string()),
        &json!({ "name": record.name, "channel": record.channel }),
    )
    .await
    .map_err(|_| internal())?;
    tx.commit().await.map_err(|_| internal())?;
    Ok(Response::new(Json(template_json(&record)))
        .with_status(201)
        .with_header("location", format!("/v1/templates/{}", record.template_id)))
}

async fn list_templates(request: &Request) -> Result<Response, Response> {
    authorize_scope(request, Scope::Read).await?;
    let query = query_map(request);
    let limit = parse_limit(&query)?;
    let channel = query.get("channel").map(|s| s.as_str());
    if let Some(c) = channel
        && c != "email"
        && c != "sms"
    {
        return Err(field_err(
            "channel",
            "invalid_payload",
            "channel must be email or sms",
        ));
    }
    let svc = svc_or_internal().await?;
    let cursor = parse_cursor_str(svc, &query)?;
    let after = cursor.and_then(|(ts, id)| id.parse::<Uuid>().ok().map(|u| (ts, u)));
    let rows = store::list_templates(&svc.pool, channel, after, limit + 1)
        .await
        .map_err(|_| internal())?;
    let has_more = rows.len() as i64 > limit;
    let page: Vec<&store::TemplateRecord> = rows.iter().take(limit as usize).collect();
    let next_cursor = if has_more {
        page.last().map(|t| {
            eng::encode_cursor(
                &svc.config.master_key,
                t.created_at,
                &t.template_id.to_string(),
            )
        })
    } else {
        None
    };
    Ok(json_resp(
        json!({
            "data": page.iter().map(|t| template_json(t)).collect::<Vec<_>>(),
            "next_cursor": next_cursor,
        }),
        200,
    ))
}

async fn get_template(request: &Request) -> Result<Response, Response> {
    authorize_scope(request, Scope::Read).await?;
    let id = route_param(request, "template_id");
    let Ok(uuid) = id.parse::<Uuid>() else {
        return Err(template_not_found());
    };
    let svc = svc_or_internal().await?;
    let record = store::get_template(&svc.pool, uuid)
        .await
        .map_err(|_| internal())?
        .ok_or_else(template_not_found)?;
    Ok(json_resp(template_json(&record), 200))
}

async fn preview_template(request: &Request) -> Result<Response, Response> {
    authorize_scope(request, Scope::Read).await?;
    let id = route_param(request, "template_id");
    let Ok(uuid) = id.parse::<Uuid>() else {
        return Err(template_not_found());
    };
    let svc = svc_or_internal().await?;
    let template = store::get_template(&svc.pool, uuid)
        .await
        .map_err(|_| internal())?
        .ok_or_else(template_not_found)?;
    let body = body_bytes(request);
    let value = if body.is_none_or(|b| b.is_empty()) {
        json!({})
    } else {
        parse_json_body(request, body, false)?
    };
    let obj = value.as_object().cloned().unwrap_or_default();
    if let Some(p) = reject_unknown(&obj, &["user_id", "profile", "data", "event", "vars"]) {
        return Err(p);
    }
    let mut profile = json!({ "attributes": {} });
    if let Some(user_id) = str_field(&obj, "user_id") {
        let info = store::profile_info(&svc.pool, user_id)
            .await
            .map_err(|_| internal())?;
        if !info.exists && !info.erased {
            return Err(prob(
                404,
                "profile_not_found",
                "Profile not found",
                "no such profile",
            ));
        }
        if info.erased {
            return Err(prob(
                410,
                "user_erased",
                "User erased",
                "profile has been erased",
            ));
        }
        let mut p = json!({ "user_id": user_id, "attributes": info.attributes });
        if let Some((ct, nonce, tag)) = store::pii_vault(&svc.pool, user_id)
            .await
            .map_err(|_| internal())?
            && let Some(vault) = eng::decrypt_pii_vault(&svc.config.master_key, &ct, &nonce, &tag)
            && let Some(o) = p.as_object_mut()
        {
            if let Some(email) = vault.get("email") {
                o.insert("email".into(), email.clone());
            }
            if let Some(phone) = vault.get("phone") {
                o.insert("phone".into(), phone.clone());
            }
        }
        profile = p;
    }
    if let Some(inline) = obj.get("profile") {
        if let Some(inline_obj) = inline.as_object() {
            if let Some(p) = profile.as_object_mut() {
                for (k, v) in inline_obj {
                    p.insert(k.clone(), v.clone());
                }
            }
        } else if inline.is_object() {
            profile = inline.clone();
        }
    }
    let context = json!({
        "profile": profile,
        "data": obj.get("data").cloned().unwrap_or_else(|| json!({})),
        "event": obj.get("event").cloned().unwrap_or(Value::Null),
        "vars": obj.get("vars").cloned().unwrap_or_else(|| json!({})),
        "now": Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
    });
    let is_email = template.channel == "email";
    let rendered_body =
        eng::render_template(&template.body, &context, is_email).map_err(|message| {
            problem_field(
                422,
                "invalid_template",
                "Invalid template",
                &message,
                "body",
                "invalid_template",
                &message,
            )
        })?;
    let mut missing: Vec<String> = rendered_body.missing_variables.clone();
    let subject_out = match &template.subject {
        Some(s) => {
            let r = eng::render_template(s, &context, false).map_err(|message| {
                problem_field(
                    422,
                    "invalid_template",
                    "Invalid template",
                    &message,
                    "subject",
                    "invalid_template",
                    &message,
                )
            })?;
            for m in r.missing_variables {
                if !missing.contains(&m) {
                    missing.push(m);
                }
            }
            Some(r.text)
        }
        None => None,
    };
    Ok(json_resp(
        json!({
            "template_id": template.template_id.to_string(),
            "channel": template.channel,
            "subject": subject_out,
            "body": rendered_body.text,
            "missing_variables": missing,
        }),
        200,
    ))
}

// ---------------------------------------------------------------------------
// Messages (01 section 9.5)
// ---------------------------------------------------------------------------

fn ledger_accepted(record: &store::LedgerRecord, replayed: bool) -> Response {
    let mut resp = json_resp(ledger_json(record), 202);
    if replayed {
        resp = resp.with_header("idempotent-replayed", "true");
    }
    resp
}

async fn send_message(request: &Request) -> Result<Response, Response> {
    let _principal = authorize_scope(request, Scope::Admin).await?;
    // Idempotency-Key format (01 section 1.6 for admin writes).
    let idem_header = request.header("idempotency-key").map(|s| s.to_string());
    if let Some(k) = &idem_header
        && (k.is_empty() || k.len() > 255 || !k.chars().all(|c| c.is_ascii_graphic() && c != ' '))
    {
        return Err(field_err(
            "Idempotency-Key",
            "invalid_payload",
            "Idempotency-Key must be 1..255 visible ASCII chars",
        ));
    }
    let value = parse_json_body(request, body_bytes(request), false)?;
    let obj = value.as_object().cloned().unwrap_or_default();
    if let Some(p) = reject_unknown(&obj, &["user_id", "template_id", "channel", "data"]) {
        return Err(p);
    }
    let user_id = str_field(&obj, "user_id").unwrap_or("").to_string();
    if user_id.is_empty() {
        return Err(field_err(
            "user_id",
            "invalid_payload",
            "user_id is required",
        ));
    }
    let template_raw = str_field(&obj, "template_id").unwrap_or("");
    let Ok(template_id) = template_raw.parse::<Uuid>() else {
        return Err(template_not_found());
    };
    let channel = str_field(&obj, "channel").unwrap_or("").to_string();
    if channel != "email" && channel != "sms" {
        return Err(field_err(
            "channel",
            "invalid_payload",
            "channel must be email or sms",
        ));
    }
    let data = obj.get("data").cloned().unwrap_or_else(|| json!({}));
    if !data.is_object() {
        return Err(field_err(
            "data",
            "invalid_payload",
            "data must be an object",
        ));
    }
    let k = idem_header.unwrap_or_else(|| format!("auto_{}", Uuid::now_v7()));
    let (message_id, idempotency_key) = eng::api_message_id(&k);
    let fingerprint_src = json!({
        "user_id": user_id,
        "template_id": template_raw,
        "channel": channel,
        "data": data,
    });
    let request_hash = hex::encode(Sha256::digest(
        serde_json::to_vec(&fingerprint_src).unwrap_or_default(),
    ));

    let svc = svc_or_internal().await?;
    let mut tx = svc.pool.begin().await.map_err(|_| internal())?;
    // Idempotent replay / conflict on the deterministic key.
    if let Some(existing) = store::get_ledger_by_idempotency(&mut *tx, &idempotency_key)
        .await
        .map_err(|_| internal())?
    {
        let prev_hash = existing
            .metadata
            .get("request_hash")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        if prev_hash != request_hash {
            return Err(prob(
                409,
                "idempotency_key_conflict",
                "Idempotency key conflict",
                "Idempotency-Key was already used with a different request body",
            ));
        }
        return Ok(ledger_accepted(&existing, true));
    }
    let info = store::profile_info(&svc.pool, &user_id)
        .await
        .map_err(|_| internal())?;
    if !info.exists && !info.erased {
        return Err(prob(
            404,
            "profile_not_found",
            "Profile not found",
            "no such profile",
        ));
    }
    if info.erased {
        return Err(prob(
            410,
            "user_erased",
            "User erased",
            "profile has been erased",
        ));
    }
    let template = store::get_template(&mut *tx, template_id)
        .await
        .map_err(|_| internal())?
        .ok_or_else(template_not_found)?;
    if template.channel != channel {
        return Err(field_err(
            "channel",
            "invalid_payload",
            "template channel does not match channel",
        ));
    }
    let profile_hash = if channel == "email" {
        info.email_hash.clone()
    } else {
        info.phone_hash.clone()
    };
    let mut vault_address: Option<String> = None;
    if profile_hash.is_none()
        && let Some((ct, nonce, tag)) = store::pii_vault(&svc.pool, &user_id)
            .await
            .map_err(|_| internal())?
        && let Some(vault) = eng::decrypt_pii_vault(&svc.config.master_key, &ct, &nonce, &tag)
    {
        let key = if channel == "email" { "email" } else { "phone" };
        vault_address = vault
            .get(key)
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
    }
    let recipient_hash = eng::recipient_hash_for(
        &svc.config,
        &channel,
        &user_id,
        profile_hash.as_deref(),
        vault_address.as_deref(),
    );
    if store::is_suppressed(&svc.pool, &channel, &recipient_hash)
        .await
        .map_err(|_| internal())?
    {
        return Err(problem_field(
            422,
            "recipient_suppressed",
            "Recipient suppressed",
            "recipient is suppressed for this channel",
            "user_id",
            "recipient_suppressed",
            "recipient is suppressed for this channel",
        ));
    }
    let consent = store::latest_consent(&svc.pool, &user_id, &channel, "marketing")
        .await
        .map_err(|_| internal())?;
    if consent.as_deref() != Some("granted") {
        return Err(problem_field(
            422,
            "consent_required",
            "Consent required",
            "no granted marketing consent for this channel",
            "user_id",
            "consent_required",
            "no granted marketing consent for this channel",
        ));
    }
    let provider = if channel == "email" { "ses" } else { "twilio" };
    let new_ledger = store::NewLedger {
        message_id: message_id.clone(),
        user_id: user_id.clone(),
        channel: channel.clone(),
        origin: "api".into(),
        idempotency_key: idempotency_key.clone(),
        journey_id: None,
        run_id: None,
        node_id: None,
        journey_version: None,
        template_id: Some(template_id),
        recipient_hash: Some(recipient_hash),
        provider: provider.into(),
        metadata: json!({ "data": data, "request_hash": request_hash }),
    };
    let (record, inserted) = store::insert_ledger(&mut tx, &new_ledger)
        .await
        .map_err(|_| internal())?;
    if !inserted {
        // Lost a race on the same key: treat as replay/conflict.
        let prev_hash = record
            .metadata
            .get("request_hash")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        if prev_hash != request_hash {
            return Err(prob(
                409,
                "idempotency_key_conflict",
                "Idempotency key conflict",
                "Idempotency-Key was already used with a different request body",
            ));
        }
        return Ok(ledger_accepted(&record, true));
    }
    store::insert_job(
        &mut tx,
        "delivery.send",
        &json!({ "message_id": message_id }),
        Some(&format!("send:{message_id}")),
        8,
        None,
    )
    .await
    .map_err(|_| internal())?;
    tx.commit().await.map_err(|_| internal())?;
    Ok(ledger_accepted(&record, false))
}

async fn list_messages(request: &Request) -> Result<Response, Response> {
    authorize_scope(request, Scope::Read).await?;
    let query = query_map(request);
    let limit = parse_limit(&query)?;
    let status = query.get("status").map(|s| s.as_str());
    if let Some(s) = status
        && !LEDGER_STATUSES.contains(&s)
    {
        return Err(field_err("status", "invalid_payload", "unknown status"));
    }
    let channel = query.get("channel").map(|s| s.as_str());
    if let Some(c) = channel
        && c != "email"
        && c != "sms"
    {
        return Err(field_err(
            "channel",
            "invalid_payload",
            "channel must be email or sms",
        ));
    }
    let journey_id = match query.get("journey_id") {
        Some(raw) => Some(raw.parse::<Uuid>().map_err(|_| {
            field_err("journey_id", "invalid_payload", "journey_id must be a uuid")
        })?),
        None => None,
    };
    let run_id = match query.get("run_id") {
        Some(raw) => Some(
            raw.parse::<Uuid>()
                .map_err(|_| field_err("run_id", "invalid_payload", "run_id must be a uuid"))?,
        ),
        None => None,
    };
    let svc = svc_or_internal().await?;
    let cursor = parse_cursor_str(svc, &query)?;
    let rows = store::list_ledger(
        &svc.pool,
        query.get("user_id").map(|s| s.as_str()),
        status,
        channel,
        journey_id,
        run_id,
        cursor,
        limit + 1,
    )
    .await
    .map_err(|_| internal())?;
    let has_more = rows.len() as i64 > limit;
    let page: Vec<&store::LedgerRecord> = rows.iter().take(limit as usize).collect();
    let next_cursor = if has_more {
        page.last()
            .map(|l| eng::encode_cursor(&svc.config.master_key, l.created_at, &l.message_id))
    } else {
        None
    };
    Ok(json_resp(
        json!({
            "data": page.iter().map(|l| ledger_json(l)).collect::<Vec<_>>(),
            "next_cursor": next_cursor,
        }),
        200,
    ))
}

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

fn outbound_json(o: &store::OutboundRecord) -> Value {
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

async fn create_destination(request: &Request) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin).await?;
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
    let svc = svc_or_internal().await?;
    validate_destination_url(svc, endpoint_url)?;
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
        Response::new(Json(destination_json(svc, &record, Some(&secret))))
            .with_status(201)
            .with_header(
                "location",
                format!("/v1/destinations/{}", record.destination_id),
            ),
    )
}

async fn list_destinations(request: &Request) -> Result<Response, Response> {
    authorize_scope(request, Scope::Read).await?;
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
    let svc = svc_or_internal().await?;
    let cursor = parse_cursor_uuid(svc, &query)?;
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
            "data": page.iter().map(|d| destination_json(svc, d, None)).collect::<Vec<_>>(),
            "next_cursor": next_cursor,
        }),
        200,
    ))
}

async fn get_destination(request: &Request) -> Result<Response, Response> {
    authorize_scope(request, Scope::Read).await?;
    let id = route_param(request, "destination_id");
    let Ok(uuid) = id.parse::<Uuid>() else {
        return Err(destination_not_found());
    };
    let svc = svc_or_internal().await?;
    let record = store::get_destination(&svc.pool, uuid)
        .await
        .map_err(|_| internal())?
        .ok_or_else(destination_not_found)?;
    Ok(json_resp(destination_json(svc, &record, None), 200))
}

async fn patch_destination(request: &Request) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin).await?;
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
    let svc = svc_or_internal().await?;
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
        validate_destination_url(svc, s)?;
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
        destination_json(svc, &record, rotated_secret.as_deref()),
        200,
    ))
}

async fn delete_destination(request: &Request) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin).await?;
    let id = route_param(request, "destination_id");
    let Ok(uuid) = id.parse::<Uuid>() else {
        return Err(destination_not_found());
    };
    let svc = svc_or_internal().await?;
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

async fn test_destination(request: &Request) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin).await?;
    let _ = parse_json_body(request, body_bytes(request), true)?;
    let id = route_param(request, "destination_id");
    let Ok(uuid) = id.parse::<Uuid>() else {
        return Err(destination_not_found());
    };
    let svc = svc_or_internal().await?;
    let record = store::get_destination(&svc.pool, uuid)
        .await
        .map_err(|_| internal())?
        .ok_or_else(destination_not_found)?;
    // SSRF check at test time (422 destination_url_blocked).
    validate_destination_url(svc, &record.endpoint_url)?;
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
    let policy = ssrf_policy(svc);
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

async fn list_deliveries(request: &Request) -> Result<Response, Response> {
    authorize_scope(request, Scope::Read).await?;
    let id = route_param(request, "destination_id");
    let Ok(uuid) = id.parse::<Uuid>() else {
        return Err(destination_not_found());
    };
    let svc = svc_or_internal().await?;
    // Existence check (404 destination_not_found).
    let _ = store::get_destination(&svc.pool, uuid)
        .await
        .map_err(|_| internal())?
        .ok_or_else(destination_not_found)?;
    let query = query_map(request);
    let limit = parse_limit(&query)?;
    let status = query.get("status").map(|s| s.as_str());
    if let Some(s) = status
        && !DELIVERY_STATUSES.contains(&s)
    {
        return Err(field_err(
            "status",
            "invalid_payload",
            "unknown delivery status",
        ));
    }
    let event_type = query.get("event_type").map(|s| s.as_str());
    if let Some(e) = event_type
        && !EVENT_TYPES.contains(&e)
    {
        return Err(field_err(
            "event_type",
            "invalid_payload",
            "unknown event type",
        ));
    }
    let cursor = parse_cursor_uuid(svc, &query)?;
    let rows = store::list_outbound(&svc.pool, uuid, status, event_type, cursor, limit + 1)
        .await
        .map_err(|_| internal())?;
    let has_more = rows.len() as i64 > limit;
    let page: Vec<&store::OutboundRecord> = rows.iter().take(limit as usize).collect();
    let next_cursor = if has_more {
        page.last().map(|o| {
            eng::encode_cursor(
                &svc.config.master_key,
                o.created_at,
                &o.webhook_event_id.to_string(),
            )
        })
    } else {
        None
    };
    Ok(json_resp(
        json!({
            "data": page.iter().map(|o| outbound_json(o)).collect::<Vec<_>>(),
            "next_cursor": next_cursor,
        }),
        200,
    ))
}

async fn replay_delivery(request: &Request) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin).await?;
    let _ = parse_json_body(request, body_bytes(request), true)?;
    let dest_id = route_param(request, "destination_id");
    let delivery_id = route_param(request, "delivery_id");
    let Ok(dest_uuid) = dest_id.parse::<Uuid>() else {
        return Err(destination_not_found());
    };
    let Ok(delivery_uuid) = delivery_id.parse::<Uuid>() else {
        return Err(prob(
            404,
            "delivery_not_found",
            "Delivery not found",
            "no such delivery",
        ));
    };
    let svc = svc_or_internal().await?;
    let created_by = principal.actor.clone();
    let mut tx = svc.pool.begin().await.map_err(|_| internal())?;
    let _ = store::get_destination(&mut *tx, dest_uuid)
        .await
        .map_err(|_| internal())?
        .ok_or_else(destination_not_found)?;
    let orig = store::get_outbound(&mut *tx, delivery_uuid)
        .await
        .map_err(|_| internal())?
        .filter(|o| o.destination_id == dest_uuid)
        .ok_or_else(|| {
            prob(
                404,
                "delivery_not_found",
                "Delivery not found",
                "no such delivery",
            )
        })?;
    if ["pending", "delivering", "delivered"].contains(&orig.status.as_str()) {
        return Err(prob(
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
            return Ok(json_resp(outbound_json(&existing), 202));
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
    Ok(json_resp(outbound_json(&record), 202))
}

// ---------------------------------------------------------------------------
// Provider webhooks (01 section 13.1-13.2). 2xx only after durable
// persist; persist/config failure is 503 so the provider retries.
// ---------------------------------------------------------------------------

fn invalid_signature() -> Response {
    prob(
        401,
        "invalid_signature",
        "Invalid signature",
        "provider signature verification failed",
    )
}

fn env_nonempty(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

fn sha256_bytes(data: &[u8]) -> [u8; 32] {
    let mut out = [0u8; 32];
    out.copy_from_slice(&Sha256::digest(data));
    out
}

fn parse_rfc3339(s: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(s)
        .ok()
        .map(|d| d.with_timezone(&Utc))
}

fn ses_input_from_message(
    provider_event_id: &str,
    message: &Value,
    raw_body: &[u8],
) -> eng::SesEventInput {
    let event_type = message
        .get("eventType")
        .or_else(|| message.get("notificationType"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let provider_message_id = message
        .get("mail")
        .and_then(|m| m.get("messageId"))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    let mut recipients: Vec<String> = Vec::new();
    let push_unique = |v: &mut Vec<String>, s: &str| {
        if !v.iter().any(|x| x == s) {
            v.push(s.to_string());
        }
    };
    if let Some(dests) = message
        .get("mail")
        .and_then(|m| m.get("destination"))
        .and_then(|d| d.as_array())
    {
        for d in dests {
            if let Some(s) = d.as_str() {
                push_unique(&mut recipients, s);
            }
        }
    }
    for key in ["bounce", "complaint", "delivery"] {
        if let Some(obj) = message.get(key) {
            let list_key = match key {
                "bounce" => "bouncedRecipients",
                "complaint" => "complainedRecipients",
                _ => "recipients",
            };
            if let Some(arr) = obj.get(list_key).and_then(|a| a.as_array()) {
                for item in arr {
                    let email = item
                        .as_str()
                        .or_else(|| item.get("emailAddress").and_then(|v| v.as_str()));
                    if let Some(s) = email {
                        push_unique(&mut recipients, s);
                    }
                }
            }
        }
    }
    let bounce_obj = message.get("bounce").cloned().unwrap_or(Value::Null);
    let bounce_type = bounce_obj
        .get("bounceType")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    let bounce_sub_type = bounce_obj
        .get("bounceSubType")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    let occurred_at = ["bounce", "complaint", "delivery", "mail"]
        .iter()
        .find_map(|section| {
            message
                .get(*section)
                .and_then(|o| o.get("timestamp"))
                .and_then(|v| v.as_str())
                .and_then(parse_rfc3339)
        });
    // PII-stripped normalized payload (no recipient addresses).
    let payload = json!({
        "event_type": event_type,
        "provider_message_id": provider_message_id,
        "bounce_type": bounce_type,
        "bounce_sub_type": bounce_sub_type,
        "recipient_count": recipients.len(),
    });
    eng::SesEventInput {
        provider_event_id: provider_event_id.to_string(),
        provider_message_id,
        event_type_raw: event_type,
        bounce_type,
        bounce_sub_type,
        recipients,
        occurred_at,
        raw_sha256: sha256_bytes(raw_body),
        payload,
    }
}

async fn ses_webhook(request: &Request) -> Result<Response, Response> {
    let ct = request.header("content-type").unwrap_or("").to_string();
    if !ct.contains("text/plain") && !ct.contains("application/json") {
        return Err(prob(
            415,
            "unsupported_media_type",
            "Unsupported media type",
            "SES webhooks accept text/plain or application/json",
        ));
    }
    let body = body_bytes(request).unwrap_or(&[]);
    if body.len() > 1_048_576 {
        return Err(prob(
            413,
            "payload_too_large",
            "Payload too large",
            "body exceeds 1048576 bytes",
        ));
    }
    let env: Value = serde_json::from_slice(body).map_err(|_| {
        prob(
            400,
            "invalid_provider_payload",
            "Invalid provider payload",
            "body is not valid JSON",
        )
    })?;
    let svc = svc_or_unavailable("database unavailable").await?;
    // EventBridge envelope (no SNS signature fields): detail carries the
    // SES notification (01 section 13.1 step 7).
    let is_eventbridge = env.get("source").and_then(|v| v.as_str()) == Some("aws.ses")
        && env.get("Signature").is_none();
    if is_eventbridge {
        let detail = env.get("detail").cloned().unwrap_or(Value::Null);
        let provider_event_id = env
            .get("id")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        if provider_event_id.is_empty() || !detail.is_object() {
            return Err(prob(
                400,
                "invalid_provider_payload",
                "Invalid provider payload",
                "malformed EventBridge envelope",
            ));
        }
        let input = ses_input_from_message(&provider_event_id, &detail, body);
        eng::apply_ses_event(&svc.pool, &svc.config, &input)
            .await
            .map_err(|_| service_unavailable("failed to persist provider event"))?;
        return Ok(Response::new(NoContent).with_status(200));
    }
    let expected_topic = match env_nonempty("OPENENGAGE_SES_SNS_TOPIC_ARN") {
        Some(t) => t,
        None => return Err(service_unavailable("SES webhook is not configured")),
    };
    let topic_arn = env.get("TopicArn").and_then(|v| v.as_str()).unwrap_or("");
    if topic_arn != expected_topic {
        return Err(invalid_signature());
    }
    let cert_url = env
        .get("SigningCertURL")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    if !eng::valid_sns_cert_url(cert_url) {
        return Err(invalid_signature());
    }
    let cert = eng::fetch_sns_certificate(cert_url)
        .await
        .map_err(|_| service_unavailable("failed to fetch signing certificate"))?;
    if !eng::verify_sns_envelope(&cert, &env) {
        return Err(invalid_signature());
    }
    let typ = env.get("Type").and_then(|v| v.as_str()).unwrap_or("");
    if typ == "SubscriptionConfirmation" || typ == "UnsubscribeConfirmation" {
        // Verified; Open-Engage does not auto-confirm subscriptions.
        return Ok(Response::new(NoContent).with_status(200));
    }
    if typ != "Notification" {
        return Err(prob(
            400,
            "invalid_provider_payload",
            "Invalid provider payload",
            "unexpected SNS message type",
        ));
    }
    let sns_message_id = env
        .get("MessageId")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    if sns_message_id.is_empty() {
        return Err(prob(
            400,
            "invalid_provider_payload",
            "Invalid provider payload",
            "missing MessageId",
        ));
    }
    let message_raw = env.get("Message").and_then(|v| v.as_str()).unwrap_or("");
    let message: Value = serde_json::from_str(message_raw).map_err(|_| {
        prob(
            400,
            "invalid_provider_payload",
            "Invalid provider payload",
            "SES Message is not valid JSON",
        )
    })?;
    let input = ses_input_from_message(&sns_message_id, &message, body);
    eng::apply_ses_event(&svc.pool, &svc.config, &input)
        .await
        .map_err(|_| service_unavailable("failed to persist provider event"))?;
    Ok(Response::new(NoContent).with_status(200))
}

async fn twilio_webhook(request: &Request) -> Result<Response, Response> {
    let ct = request.header("content-type").unwrap_or("");
    if !ct.contains("application/x-www-form-urlencoded") {
        return Err(prob(
            415,
            "unsupported_media_type",
            "Unsupported media type",
            "Twilio webhooks accept application/x-www-form-urlencoded",
        ));
    }
    let body = body_bytes(request).unwrap_or(&[]);
    if body.len() > 1_048_576 {
        return Err(prob(
            413,
            "payload_too_large",
            "Payload too large",
            "body exceeds 1048576 bytes",
        ));
    }
    let token = match env_nonempty("TWILIO_AUTH_TOKEN") {
        Some(t) => t,
        None => return Err(service_unavailable("Twilio webhook is not configured")),
    };
    let body_str = String::from_utf8_lossy(body).to_string();
    let params = eng::parse_form(&body_str);
    let base = eng::public_base_url();
    let query_suffix = request
        .uri()
        .query()
        .map(|q| format!("?{q}"))
        .unwrap_or_default();
    let signed_url = format!("{base}/webhooks/providers/twilio{query_suffix}");
    let header_sig = request.header("x-twilio-signature").unwrap_or("");
    if header_sig.is_empty()
        || !eng::verify_twilio_signature(&token, &signed_url, &params, header_sig)
    {
        return Err(invalid_signature());
    }
    let get_param = |name: &str| -> Option<String> {
        params
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.clone())
    };
    let status_raw = get_param("MessageStatus")
        .or_else(|| get_param("SmsStatus"))
        .unwrap_or_default();
    let message_sid = get_param("MessageSid")
        .or_else(|| get_param("SmsSid"))
        .or_else(|| get_param("SmsMessageSid"))
        .unwrap_or_else(|| {
            let h = hex::encode(&sha256_bytes(body)[..16]);
            format!("inbound-{h}")
        });
    let body_text = get_param("Body");
    let to = get_param("To");
    let error_code = get_param("ErrorCode");
    let payload = json!({
        "message_status": status_raw,
        "error_code": error_code,
        "has_body": body_text.is_some(),
    });
    let input = eng::TwilioEventInput {
        message_sid,
        status_raw,
        error_code,
        body: body_text,
        to,
        occurred_at: None,
        raw_sha256: sha256_bytes(body),
        payload,
    };
    let svc = svc_or_unavailable("database unavailable").await?;
    eng::apply_twilio_event(&svc.pool, &svc.config, &input)
        .await
        .map_err(|_| service_unavailable("failed to persist provider event"))?;
    Ok(Response::new(NoContent).with_status(200))
}

// ---------------------------------------------------------------------------
// Unsubscribe (01 section 13.3)
// ---------------------------------------------------------------------------

fn invalid_unsubscribe_token() -> Response {
    prob(
        400,
        "invalid_unsubscribe_token",
        "Invalid unsubscribe token",
        "token is malformed or expired",
    )
}

fn user_erased() -> Response {
    prob(410, "user_erased", "User erased", "profile has been erased")
}

async fn unsubscribe_get(request: &Request) -> Result<Response, Response> {
    let token = route_param(request, "token");
    let svc = svc_or_unavailable("database unavailable").await?;
    let secret = eng::unsubscribe_secret(&svc.config);
    let user_id = eng::verify_unsubscribe_token(&secret, token, Utc::now().timestamp())
        .map_err(|_| invalid_unsubscribe_token())?;
    if store::is_erased(&svc.pool, &user_id)
        .await
        .map_err(|_| service_unavailable("lookup failed"))?
    {
        return Err(user_erased());
    }
    let html = "<!doctype html><html lang=\"en\"><head><title>Unsubscribe</title></head>\
                <body><h1>Unsubscribe confirmation</h1>\
                <p>You still appear to be subscribed. Use the unsubscribe button in your email \
                to confirm, or submit this page again.</p></body></html>";
    Ok(Response::new(html).with_header("content-type", "text/html; charset=utf-8"))
}

async fn unsubscribe_post(request: &Request) -> Result<Response, Response> {
    let body = body_bytes(request).unwrap_or(&[]);
    if body.len() > 4096 {
        return Err(prob(
            413,
            "payload_too_large",
            "Payload too large",
            "body exceeds 4096 bytes",
        ));
    }
    let ct = request.header("content-type").unwrap_or("");
    if !ct.is_empty() && !ct.contains("application/x-www-form-urlencoded") {
        return Err(prob(
            415,
            "unsupported_media_type",
            "Unsupported media type",
            "expected application/x-www-form-urlencoded",
        ));
    }
    let token = route_param(request, "token");
    let svc = svc_or_unavailable("database unavailable").await?;
    let secret = eng::unsubscribe_secret(&svc.config);
    let user_id = eng::verify_unsubscribe_token(&secret, token, Utc::now().timestamp())
        .map_err(|_| invalid_unsubscribe_token())?;
    if store::is_erased(&svc.pool, &user_id)
        .await
        .map_err(|_| service_unavailable("lookup failed"))?
    {
        return Err(user_erased());
    }
    let info = store::profile_info(&svc.pool, &user_id)
        .await
        .map_err(|_| service_unavailable("lookup failed"))?;
    let recipient_hash = eng::recipient_hash_for(
        &svc.config,
        "email",
        &user_id,
        info.email_hash.as_deref(),
        None,
    );
    let mut tx = svc
        .pool
        .begin()
        .await
        .map_err(|_| service_unavailable("database unavailable"))?;
    let latest = store::latest_consent(&mut *tx, &user_id, "email", "marketing")
        .await
        .map_err(|_| service_unavailable("database unavailable"))?;
    if latest.as_deref() != Some("denied") {
        sqlx::query(
            "INSERT INTO identity.consents (user_id,channel,purpose,status,source,occurred_at) \
             VALUES ($1,'email','marketing','denied','system',clock_timestamp())",
        )
        .bind(&user_id)
        .execute(&mut *tx)
        .await
        .map_err(|_| service_unavailable("database unavailable"))?;
    }
    store::upsert_suppression(
        &mut tx,
        "email",
        &recipient_hash,
        "unsubscribe",
        "system",
        &json!({}),
        Some(&user_id),
    )
    .await
    .map_err(|_| service_unavailable("database unavailable"))?;
    let runs = store::exit_open_runs(&mut tx, &user_id, "unsubscribed")
        .await
        .map_err(|_| service_unavailable("database unavailable"))?;
    for (run_id, journey_id, version) in &runs {
        let payload = json!({
            "event_id": format!("evt_{}", uuid::Uuid::now_v7().simple()),
            "type": "journey.exited",
            "occurred_at": Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            "data": {
                "journey_id": journey_id.to_string(),
                "version": version,
                "run_id": run_id.to_string(),
                "user_id": user_id,
                "reason": "unsubscribed",
                "exited_at": Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            },
        });
        store::enqueue_outbound_for_event(
            &mut tx,
            "journey.exited",
            Some(&user_id),
            &format!("journey.exited:{run_id}:v{version}"),
            &payload,
        )
        .await
        .map_err(|_| service_unavailable("database unavailable"))?;
    }
    tx.commit()
        .await
        .map_err(|_| service_unavailable("database unavailable"))?;
    Ok(Response::new("unsubscribed").with_header("content-type", "text/plain; charset=utf-8"))
}

// ---------------------------------------------------------------------------
// Handler wrappers + registration
// ---------------------------------------------------------------------------

macro_rules! handler {
    ($name:ident, $inner:ident) => {
        pub async fn $name(request: Request) -> laravel::Result<Response> {
            Ok(match $inner(&request).await {
                Ok(resp) => resp,
                Err(resp) => resp,
            })
        }
    };
}

handler!(create_template_handler, create_template);
handler!(list_templates_handler, list_templates);
handler!(get_template_handler, get_template);
handler!(preview_template_handler, preview_template);
handler!(send_message_handler, send_message);
handler!(list_messages_handler, list_messages);
handler!(create_destination_handler, create_destination);
handler!(list_destinations_handler, list_destinations);
handler!(get_destination_handler, get_destination);
handler!(patch_destination_handler, patch_destination);
handler!(delete_destination_handler, delete_destination);
handler!(test_destination_handler, test_destination);
handler!(list_deliveries_handler, list_deliveries);
handler!(replay_delivery_handler, replay_delivery);
handler!(ses_webhook_handler, ses_webhook);
handler!(twilio_webhook_handler, twilio_webhook);
handler!(unsubscribe_get_handler, unsubscribe_get);
handler!(unsubscribe_post_handler, unsubscribe_post);

/// API-group routes (the `/v1` prefix is added by the api group).
pub fn register(route: &mut Router) {
    route.post("/templates", create_template_handler);
    route.get("/templates", list_templates_handler);
    route.get("/templates/{template_id}", get_template_handler);
    route.post("/templates/{template_id}/preview", preview_template_handler);
    route.post("/messages/send", send_message_handler);
    route.get("/messages", list_messages_handler);
    route.post("/destinations", create_destination_handler);
    route.get("/destinations", list_destinations_handler);
    route.get("/destinations/{destination_id}", get_destination_handler);
    route.patch("/destinations/{destination_id}", patch_destination_handler);
    route.delete("/destinations/{destination_id}", delete_destination_handler);
    route.post(
        "/destinations/{destination_id}/test",
        test_destination_handler,
    );
    route.get(
        "/destinations/{destination_id}/deliveries",
        list_deliveries_handler,
    );
    route.post(
        "/destinations/{destination_id}/deliveries/{delivery_id}/replay",
        replay_delivery_handler,
    );
}

/// Ungrouped routes: no `/v1` prefix, no session/CSRF. Called by the
/// orchestrator from `routes/plain.rs`.
pub fn register_plain(route: &mut Router) {
    route.post("/webhooks/providers/ses", ses_webhook_handler);
    route.post("/webhooks/providers/twilio", twilio_webhook_handler);
    route.get("/unsubscribe/{token}", unsubscribe_get_handler);
    route.post("/unsubscribe/{token}", unsubscribe_post_handler);
}
