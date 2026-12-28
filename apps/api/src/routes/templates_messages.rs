//! Templates & messages routes (01 §9): template CRUD + preview with the
//! engine Liquid-subset renderer, direct API sends into the send ledger,
//! and the messages list.
#![allow(clippy::result_large_err)]

use std::collections::HashMap;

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
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{authenticate, require_scope, AppState};

fn problem(status: u16, code: &str, title: &str, detail: &str) -> ProblemDetails {
    ProblemDetails::new(status, code, title, detail)
}

fn field_err(field: &str, code: &str, message: &str) -> ProblemDetails {
    ProblemDetails::new(422, "invalid_payload", "Invalid payload", message).with_errors(vec![
        FieldError {
            field: field.to_string(),
            code: code.to_string(),
            message: message.to_string(),
        },
    ])
}

fn internal() -> ProblemDetails {
    problem(
        500,
        "internal_error",
        "Internal Server Error",
        "internal error",
    )
}

fn parse_json_body(
    headers: &HeaderMap,
    body: &Bytes,
) -> std::result::Result<Value, ProblemDetails> {
    let ct = headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !ct.contains("application/json") {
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
    let v: Value = serde_json::from_slice(body).map_err(|_| {
        problem(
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

fn reject_unknown(
    obj: &serde_json::Map<String, Value>,
    allowed: &[&str],
) -> Option<ProblemDetails> {
    for key in obj.keys() {
        if !allowed.contains(&key.as_str()) {
            let mut p = field_err(key, "invalid_payload", "unknown field");
            p.errors = vec![FieldError {
                field: key.clone(),
                code: "invalid_payload".into(),
                message: "unknown field".into(),
            }];
            return Some(p);
        }
    }
    None
}

fn str_field<'a>(obj: &'a serde_json::Map<String, Value>, name: &str) -> Option<&'a str> {
    obj.get(name).and_then(|v| v.as_str())
}

fn parse_limit(query: &HashMap<String, String>) -> std::result::Result<i64, ProblemDetails> {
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

fn parse_cursor(
    state: &AppState,
    query: &HashMap<String, String>,
) -> std::result::Result<Option<(DateTime<Utc>, String)>, ProblemDetails> {
    match query.get("cursor") {
        None => Ok(None),
        Some(raw) => eng::decode_cursor(&state.config.master_key, raw)
            .map(Some)
            .ok_or_else(|| {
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
            }),
    }
}

pub fn template_json(t: &store::TemplateRecord) -> Value {
    let fmt = |d: DateTime<Utc>| d.format("%Y-%m-%dT%H:%M:%SZ").to_string();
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
        "created_at": fmt(t.created_at),
        "updated_at": fmt(t.updated_at),
    })
}

pub fn ledger_json(l: &store::LedgerRecord) -> Value {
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

async fn create_template(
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
                ))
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
        let mut p = ProblemDetails::new(
            422,
            "invalid_template",
            "Invalid template",
            "status must be draft, active or archived",
        );
        p.errors = vec![FieldError {
            field: "status".into(),
            code: "invalid_template".into(),
            message: "status must be draft, active or archived".into(),
        }];
        return Err(p);
    }
    if let Err(message) = eng::validate_template(template_body) {
        let mut p = ProblemDetails::new(422, "invalid_template", "Invalid template", &message);
        p.errors = vec![FieldError {
            field: "body".into(),
            code: "invalid_template".into(),
            message,
        }];
        return Err(p);
    }
    if let Some(s) = &subject {
        if let Err(message) = eng::validate_template(s) {
            let mut p = ProblemDetails::new(422, "invalid_template", "Invalid template", &message);
            p.errors = vec![FieldError {
                field: "subject".into(),
                code: "invalid_template".into(),
                message,
            }];
            return Err(p);
        }
    }
    let created_by = format!("api_key:{}", principal.api_key_id);
    let mut tx = state.pool.begin().await.map_err(|_| internal())?;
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
    let mut response = (StatusCode::CREATED, Json(template_json(&record))).into_response();
    if let Ok(loc) = HeaderValue::from_str(&format!("/v1/templates/{}", record.template_id)) {
        response.headers_mut().insert("location", loc);
    }
    Ok(response)
}

async fn list_templates(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> std::result::Result<Json<Value>, ProblemDetails> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Read)?;
    let limit = parse_limit(&query)?;
    let channel = query.get("channel").map(|s| s.as_str());
    if let Some(c) = channel {
        if c != "email" && c != "sms" {
            return Err(field_err(
                "channel",
                "invalid_payload",
                "channel must be email or sms",
            ));
        }
    }
    let cursor = parse_cursor(&state, &query)?;
    let after = cursor.and_then(|(ts, id)| id.parse::<Uuid>().ok().map(|u| (ts, u)));
    let rows = store::list_templates(&state.pool, channel, after, limit + 1)
        .await
        .map_err(|_| internal())?;
    let has_more = rows.len() as i64 > limit;
    let page: Vec<&store::TemplateRecord> = rows.iter().take(limit as usize).collect();
    let next_cursor = if has_more {
        page.last().map(|t| {
            eng::encode_cursor(
                &state.config.master_key,
                t.created_at,
                &t.template_id.to_string(),
            )
        })
    } else {
        None
    };
    Ok(Json(json!({
        "data": page.iter().map(|t| template_json(t)).collect::<Vec<_>>(),
        "next_cursor": next_cursor,
    })))
}

async fn get_template_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> std::result::Result<Json<Value>, ProblemDetails> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Read)?;
    let Ok(uuid) = id.parse::<Uuid>() else {
        return Err(problem(
            404,
            "template_not_found",
            "Template not found",
            "no such template",
        ));
    };
    let record = store::get_template(&state.pool, uuid)
        .await
        .map_err(|_| internal())?
        .ok_or_else(|| {
            problem(
                404,
                "template_not_found",
                "Template not found",
                "no such template",
            )
        })?;
    Ok(Json(template_json(&record)))
}

async fn preview_template(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: Bytes,
) -> std::result::Result<Json<Value>, ProblemDetails> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Read)?;
    let Ok(uuid) = id.parse::<Uuid>() else {
        return Err(problem(
            404,
            "template_not_found",
            "Template not found",
            "no such template",
        ));
    };
    let template = store::get_template(&state.pool, uuid)
        .await
        .map_err(|_| internal())?
        .ok_or_else(|| {
            problem(
                404,
                "template_not_found",
                "Template not found",
                "no such template",
            )
        })?;
    let value = if body.is_empty() {
        json!({})
    } else {
        parse_json_body(&headers, &body)?
    };
    let obj = value.as_object().cloned().unwrap_or_default();
    if let Some(p) = reject_unknown(&obj, &["user_id", "profile", "data", "event", "vars"]) {
        return Err(p);
    }
    let mut profile = json!({ "attributes": {} });
    if let Some(user_id) = str_field(&obj, "user_id") {
        let info = store::profile_info(&state.pool, user_id)
            .await
            .map_err(|_| internal())?;
        if !info.exists && !info.erased {
            return Err(problem(
                404,
                "profile_not_found",
                "Profile not found",
                "no such profile",
            ));
        }
        if info.erased {
            return Err(problem(
                410,
                "user_erased",
                "User erased",
                "profile has been erased",
            ));
        }
        let mut p = json!({ "user_id": user_id, "attributes": info.attributes });
        if let Some((ct, nonce, tag)) = store::pii_vault(&state.pool, user_id)
            .await
            .map_err(|_| internal())?
        {
            if let Some(vault) = eng::decrypt_pii_vault(&state.config.master_key, &ct, &nonce, &tag)
            {
                if let Some(o) = p.as_object_mut() {
                    if let Some(email) = vault.get("email") {
                        o.insert("email".into(), email.clone());
                    }
                    if let Some(phone) = vault.get("phone") {
                        o.insert("phone".into(), phone.clone());
                    }
                }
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
            let mut p = ProblemDetails::new(422, "invalid_template", "Invalid template", &message);
            p.errors = vec![FieldError {
                field: "body".into(),
                code: "invalid_template".into(),
                message,
            }];
            p
        })?;
    let mut missing: Vec<String> = rendered_body.missing_variables.clone();
    let subject_out = match &template.subject {
        Some(s) => {
            let r = eng::render_template(s, &context, false).map_err(|message| {
                let mut p =
                    ProblemDetails::new(422, "invalid_template", "Invalid template", &message);
                p.errors = vec![FieldError {
                    field: "subject".into(),
                    code: "invalid_template".into(),
                    message,
                }];
                p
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
    Ok(Json(json!({
        "template_id": template.template_id.to_string(),
        "channel": template.channel,
        "subject": subject_out,
        "body": rendered_body.text,
        "missing_variables": missing,
    })))
}

async fn send_message(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> std::result::Result<Response, ProblemDetails> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Admin)?;
    // Idempotency-Key format (01 §1.6 for admin writes).
    let idem_header = headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());
    if let Some(k) = &idem_header {
        if k.is_empty() || k.len() > 255 || !k.chars().all(|c| c.is_ascii_graphic() && c != ' ') {
            return Err(field_err(
                "Idempotency-Key",
                "invalid_payload",
                "Idempotency-Key must be 1..255 visible ASCII chars",
            ));
        }
    }
    let value = parse_json_body(&headers, &body)?;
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
        return Err(problem(
            404,
            "template_not_found",
            "Template not found",
            "no such template",
        ));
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

    let mut tx = state.pool.begin().await.map_err(|_| internal())?;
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
            return Err(problem(
                409,
                "idempotency_key_conflict",
                "Idempotency key conflict",
                "Idempotency-Key was already used with a different request body",
            ));
        }
        let mut response = (StatusCode::ACCEPTED, Json(ledger_json(&existing))).into_response();
        response
            .headers_mut()
            .insert("idempotent-replayed", HeaderValue::from_static("true"));
        return Ok(response);
    }
    let info = store::profile_info(&state.pool, &user_id)
        .await
        .map_err(|_| internal())?;
    if !info.exists && !info.erased {
        return Err(problem(
            404,
            "profile_not_found",
            "Profile not found",
            "no such profile",
        ));
    }
    if info.erased {
        return Err(problem(
            410,
            "user_erased",
            "User erased",
            "profile has been erased",
        ));
    }
    let template = store::get_template(&mut *tx, template_id)
        .await
        .map_err(|_| internal())?
        .ok_or_else(|| {
            problem(
                404,
                "template_not_found",
                "Template not found",
                "no such template",
            )
        })?;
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
    if profile_hash.is_none() {
        if let Some((ct, nonce, tag)) = store::pii_vault(&state.pool, &user_id)
            .await
            .map_err(|_| internal())?
        {
            if let Some(vault) = eng::decrypt_pii_vault(&state.config.master_key, &ct, &nonce, &tag)
            {
                let key = if channel == "email" { "email" } else { "phone" };
                vault_address = vault
                    .get(key)
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string());
            }
        }
    }
    let recipient_hash = eng::recipient_hash_for(
        &state.config,
        &channel,
        &user_id,
        profile_hash.as_deref(),
        vault_address.as_deref(),
    );
    if store::is_suppressed(&state.pool, &channel, &recipient_hash)
        .await
        .map_err(|_| internal())?
    {
        let mut p = ProblemDetails::new(
            422,
            "recipient_suppressed",
            "Recipient suppressed",
            "recipient is suppressed for this channel",
        );
        p.errors = vec![FieldError {
            field: "user_id".into(),
            code: "recipient_suppressed".into(),
            message: "recipient is suppressed for this channel".into(),
        }];
        return Err(p);
    }
    let consent = store::latest_consent(&state.pool, &user_id, &channel, "marketing")
        .await
        .map_err(|_| internal())?;
    if consent.as_deref() != Some("granted") {
        let mut p = ProblemDetails::new(
            422,
            "consent_required",
            "Consent required",
            "no granted marketing consent for this channel",
        );
        p.errors = vec![FieldError {
            field: "user_id".into(),
            code: "consent_required".into(),
            message: "no granted marketing consent for this channel".into(),
        }];
        return Err(p);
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
            return Err(problem(
                409,
                "idempotency_key_conflict",
                "Idempotency key conflict",
                "Idempotency-Key was already used with a different request body",
            ));
        }
        let mut response = (StatusCode::ACCEPTED, Json(ledger_json(&record))).into_response();
        response
            .headers_mut()
            .insert("idempotent-replayed", HeaderValue::from_static("true"));
        return Ok(response);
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
    Ok((StatusCode::ACCEPTED, Json(ledger_json(&record))).into_response())
}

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

async fn list_messages(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> std::result::Result<Json<Value>, ProblemDetails> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Read)?;
    let limit = parse_limit(&query)?;
    let status = query.get("status").map(|s| s.as_str());
    if let Some(s) = status {
        if !LEDGER_STATUSES.contains(&s) {
            return Err(field_err("status", "invalid_payload", "unknown status"));
        }
    }
    let channel = query.get("channel").map(|s| s.as_str());
    if let Some(c) = channel {
        if c != "email" && c != "sms" {
            return Err(field_err(
                "channel",
                "invalid_payload",
                "channel must be email or sms",
            ));
        }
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
    let cursor = parse_cursor(&state, &query)?;
    let rows = store::list_ledger(
        &state.pool,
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
            .map(|l| eng::encode_cursor(&state.config.master_key, l.created_at, &l.message_id))
    } else {
        None
    };
    Ok(Json(json!({
        "data": page.iter().map(|l| ledger_json(l)).collect::<Vec<_>>(),
        "next_cursor": next_cursor,
    })))
}

pub fn mount(router: Router<AppState>) -> Router<AppState> {
    router
        .route("/v1/templates", post(create_template).get(list_templates))
        .route("/v1/templates/{template_id}", get(get_template_handler))
        .route(
            "/v1/templates/{template_id}/preview",
            post(preview_template),
        )
        .route("/v1/messages/send", post(send_message))
        .route("/v1/messages", get(list_messages))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn ledger_json_shape_has_no_lease() {
        let l = store::LedgerRecord {
            message_id: "a".repeat(64),
            user_id: "usr_1".into(),
            channel: "email".into(),
            origin: "api".into(),
            idempotency_key: "api:k".into(),
            journey_id: None,
            run_id: None,
            node_id: None,
            journey_version: None,
            template_id: None,
            recipient_hash: Some(vec![0u8; 32]),
            provider: "ses".into(),
            provider_message_id: None,
            status: "queued".into(),
            status_reason: None,
            attempts: 0,
            scheduled_at: None,
            sent_at: None,
            accepted_at: None,
            delivered_at: None,
            opened_at: None,
            clicked_at: None,
            bounced_at: None,
            failed_at: None,
            suppressed_at: None,
            reconciled_at: None,
            metadata: json!({}),
            created_at: Utc::now(),
            updated_at: Utc::now(),
        };
        let v = ledger_json(&l);
        assert!(v.get("lease_id").is_none());
        assert_eq!(v["recipient_hash"].as_str().unwrap().len(), 64);
        assert_eq!(v["status"], "queued");
    }

    // ---- DB integration helpers (TestDb; skipped when env unset) ----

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

    #[allow(dead_code)]
    enum MockBehavior {
        Accept(String),
        Permanent { reason: String, opt_out: bool },
        Retryable,
    }

    struct MockAdapter {
        calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        sent: std::sync::Arc<std::sync::Mutex<Vec<eng::OutboundMessage>>>,
        behavior: MockBehavior,
        delay_ms: u64,
    }

    impl MockAdapter {
        fn new(behavior: MockBehavior) -> Self {
            MockAdapter {
                calls: Default::default(),
                sent: Default::default(),
                behavior,
                delay_ms: 0,
            }
        }
        fn count(&self) -> usize {
            self.calls.load(std::sync::atomic::Ordering::SeqCst)
        }
        fn sent_messages(&self) -> Vec<eng::OutboundMessage> {
            self.sent.lock().unwrap().clone()
        }
    }

    impl eng::ChannelAdapter for MockAdapter {
        fn send<'a>(
            &'a self,
            msg: &'a eng::OutboundMessage,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<Output = Result<eng::SendOutcome, eng::AdapterError>>
                    + Send
                    + 'a,
            >,
        > {
            Box::pin(async move {
                if self.delay_ms > 0 {
                    tokio::time::sleep(std::time::Duration::from_millis(self.delay_ms)).await;
                }
                self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                self.sent.lock().unwrap().push(msg.clone());
                match &self.behavior {
                    MockBehavior::Accept(id) => Ok(eng::SendOutcome {
                        provider_message_id: id.clone(),
                    }),
                    MockBehavior::Permanent { reason, opt_out } => {
                        Err(eng::AdapterError::Permanent {
                            reason: reason.clone(),
                            opt_out: *opt_out,
                        })
                    }
                    MockBehavior::Retryable => Err(eng::AdapterError::Retryable {
                        retry_after_secs: Some(1),
                        reason: "provider throttled".into(),
                    }),
                }
            })
        }
    }

    async fn seed_profile(
        pool: &sqlx::PgPool,
        cfg: &open_engage_contracts::Config,
        user_id: &str,
        email: &str,
    ) {
        let email_hash = eng::hmac_hash(&cfg.pii_hash_key, "email", email);
        sqlx::query(
            "INSERT INTO identity.profiles (user_id,email_hash,attributes,status) VALUES ($1,$2,$3,'active')",
        )
        .bind(user_id)
        .bind(email_hash)
        .bind(json!({"country": "TR"}))
        .execute(pool)
        .await
        .unwrap();
        let (ct, nonce, tag) =
            eng::encrypt_pii_vault(&cfg.master_key, &json!({"email": email}).to_string()).unwrap();
        sqlx::query(
            "INSERT INTO identity.pii_vault (user_id,wrapped_dek,ciphertext,nonce,auth_tag) VALUES ($1,$2,$3,$4,$5)",
        )
        .bind(user_id)
        .bind(vec![3u8; 32])
        .bind(ct)
        .bind(nonce)
        .bind(tag)
        .execute(pool)
        .await
        .unwrap();
    }

    async fn seed_consent(pool: &sqlx::PgPool, user_id: &str, channel: &str, status: &str) {
        sqlx::query(
            "INSERT INTO identity.consents (user_id,channel,purpose,status,source,occurred_at) \
             VALUES ($1,$2,'marketing',$3,'api',clock_timestamp())",
        )
        .bind(user_id)
        .bind(channel)
        .bind(status)
        .execute(pool)
        .await
        .unwrap();
    }

    async fn seed_template(pool: &sqlx::PgPool) -> Uuid {
        store::insert_template(
            pool,
            "Welcome",
            "email",
            "active",
            Some("Hello {{ data.name | default: 'there' }}"),
            "<p>Hi {{ profile.attributes.country | default: 'there' }}, code {{ data.code | default: 'NONE' }}</p>",
            None,
            None,
            None,
            "test",
        )
        .await
        .unwrap()
        .template_id
    }

    async fn seed_ledger_and_job(
        pool: &sqlx::PgPool,
        cfg: &open_engage_contracts::Config,
        user_id: &str,
        template_id: Uuid,
        email: &str,
        key_suffix: &str,
    ) -> String {
        let (message_id, idem_key) = eng::api_message_id(&format!("test-{key_suffix}"));
        let hash = eng::recipient_hash_for(cfg, "email", user_id, None, Some(email));
        let mut conn = pool.acquire().await.unwrap();
        let (_rec, inserted) = store::insert_ledger(
            &mut conn,
            &store::NewLedger {
                message_id: message_id.clone(),
                user_id: user_id.to_string(),
                channel: "email".into(),
                origin: "api".into(),
                idempotency_key: idem_key,
                journey_id: None,
                run_id: None,
                node_id: None,
                journey_version: None,
                template_id: Some(template_id),
                recipient_hash: Some(hash),
                provider: "ses".into(),
                metadata: json!({"data": {"code": "SAVE10", "name": "Sam"}}),
            },
        )
        .await
        .unwrap();
        assert!(inserted);
        store::insert_job(
            &mut conn,
            "delivery.send",
            &json!({"message_id": message_id}),
            Some(&format!("send:{message_id}")),
            8,
            None,
        )
        .await
        .unwrap();
        drop(conn);
        message_id
    }

    async fn ledger_status(
        pool: &sqlx::PgPool,
        message_id: &str,
    ) -> (String, Option<String>, Option<String>) {
        let row: (String, Option<String>, Option<String>) = sqlx::query_as(
            "SELECT status,status_reason,provider_message_id FROM delivery.send_ledger WHERE message_id=$1",
        )
        .bind(message_id)
        .fetch_one(pool)
        .await
        .unwrap();
        row
    }

    #[tokio::test]
    async fn gate_suppression_blocks_with_zero_provider_calls() {
        let Some((db, state)) = fresh_state().await else {
            return;
        };
        let cfg = test_config();
        let user = "usr_gate_suppress";
        seed_profile(&db.pool, &cfg, user, "sup@example.com").await;
        seed_consent(&db.pool, user, "email", "granted").await;
        let hash = eng::recipient_hash_for(&cfg, "email", user, None, Some("sup@example.com"));
        let mut conn = db.pool.acquire().await.unwrap();
        store::upsert_suppression(
            &mut conn,
            "email",
            &hash,
            "bounce",
            "provider",
            &json!({}),
            Some(user),
        )
        .await
        .unwrap();
        drop(conn);
        let tid = seed_template(&db.pool).await;
        let mid = seed_ledger_and_job(&db.pool, &cfg, user, tid, "sup@example.com", "supp").await;
        let email = MockAdapter::new(MockBehavior::Accept("ses-1".into()));
        let sms = MockAdapter::new(MockBehavior::Accept("sm-1".into()));
        eng::tick_with_adapters(&db.pool, &cfg, &email, &sms)
            .await
            .unwrap();
        let (status, reason, _pid) = ledger_status(&db.pool, &mid).await;
        assert_eq!(
            (status.as_str(), reason.as_deref()),
            ("suppressed", Some("suppressed"))
        );
        assert_eq!(email.count(), 0);
        let _ = state;
        db.teardown().await;
    }

    #[tokio::test]
    async fn gate_consent_required_and_cap_exceeded() {
        let Some((db, _state)) = fresh_state().await else {
            return;
        };
        let cfg = test_config();
        let tid = seed_template(&db.pool).await;
        // No consent row at all -> consent_required.
        seed_profile(&db.pool, &cfg, "usr_noconsent", "nc@example.com").await;
        let mid1 =
            seed_ledger_and_job(&db.pool, &cfg, "usr_noconsent", tid, "nc@example.com", "nc").await;
        // Consent granted but global cap exhausted via counter.
        seed_profile(&db.pool, &cfg, "usr_capped", "cap@example.com").await;
        seed_consent(&db.pool, "usr_capped", "email", "granted").await;
        sqlx::query(
            "INSERT INTO app.usage_counters (counter_key,bucket_kind,bucket_start,shard,user_id,value,expires_at) \
             VALUES ('send.user.usr_capped.global.1h','1h',date_trunc('hour',clock_timestamp()),0,'usr_capped',5,clock_timestamp()+interval '25 hours')",
        )
        .execute(&db.pool)
        .await
        .unwrap();
        let mid2 =
            seed_ledger_and_job(&db.pool, &cfg, "usr_capped", tid, "cap@example.com", "cap").await;
        let email = MockAdapter::new(MockBehavior::Accept("ses-1".into()));
        let sms = MockAdapter::new(MockBehavior::Accept("sm-1".into()));
        eng::tick_with_adapters(&db.pool, &cfg, &email, &sms)
            .await
            .unwrap();
        assert_eq!(
            ledger_status(&db.pool, &mid1).await.1.as_deref(),
            Some("consent_required")
        );
        assert_eq!(
            ledger_status(&db.pool, &mid2).await.1.as_deref(),
            Some("frequency_cap_global")
        );
        assert_eq!(email.count(), 0);
        db.teardown().await;
    }

    #[tokio::test]
    async fn gate_quiet_hours_holds_queued() {
        let Some((db, _state)) = fresh_state().await else {
            return;
        };
        let cfg = test_config();
        seed_profile(&db.pool, &cfg, "usr_quiet", "q@example.com").await;
        seed_consent(&db.pool, "usr_quiet", "email", "granted").await;
        sqlx::query(
            "INSERT INTO app.settings (key,value) VALUES ('delivery.quiet_hours', \
             '{\"timezone\":\"UTC\",\"start\":\"00:00\",\"end\":\"23:59\",\"jitter_seconds\":0}'::jsonb) \
             ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value",
        )
        .execute(&db.pool)
        .await
        .unwrap();
        let tid = seed_template(&db.pool).await;
        let mid =
            seed_ledger_and_job(&db.pool, &cfg, "usr_quiet", tid, "q@example.com", "quiet").await;
        let email = MockAdapter::new(MockBehavior::Accept("ses-1".into()));
        let sms = MockAdapter::new(MockBehavior::Accept("sm-1".into()));
        eng::tick_with_adapters(&db.pool, &cfg, &email, &sms)
            .await
            .unwrap();
        let (status, _reason, _) = ledger_status(&db.pool, &mid).await;
        assert_eq!(status, "queued");
        let scheduled: Option<DateTime<Utc>> =
            sqlx::query_scalar("SELECT scheduled_at FROM delivery.send_ledger WHERE message_id=$1")
                .bind(&mid)
                .fetch_one(&db.pool)
                .await
                .unwrap();
        let scheduled = scheduled.unwrap();
        assert!(
            scheduled > Utc::now(),
            "scheduled {scheduled} must be future"
        );
        assert!(scheduled <= Utc::now() + chrono::Duration::hours(24));
        assert_eq!(email.count(), 0);
        db.teardown().await;
    }

    #[tokio::test]
    async fn gate_allow_renders_and_accepts_once() {
        let Some((db, _state)) = fresh_state().await else {
            return;
        };
        let cfg = test_config();
        seed_profile(&db.pool, &cfg, "usr_allow", "allow@example.com").await;
        seed_consent(&db.pool, "usr_allow", "email", "granted").await;
        let tid = seed_template(&db.pool).await;
        let mid = seed_ledger_and_job(
            &db.pool,
            &cfg,
            "usr_allow",
            tid,
            "allow@example.com",
            "allow",
        )
        .await;
        let email = MockAdapter::new(MockBehavior::Accept("ses-msg-42".into()));
        let sms = MockAdapter::new(MockBehavior::Accept("sm-1".into()));
        eng::tick_with_adapters(&db.pool, &cfg, &email, &sms)
            .await
            .unwrap();
        let (status, _r, pid) = ledger_status(&db.pool, &mid).await;
        assert_eq!(status, "accepted");
        assert_eq!(pid.as_deref(), Some("ses-msg-42"));
        assert_eq!(email.count(), 1);
        let sent = email.sent_messages();
        assert_eq!(sent[0].to, "allow@example.com");
        assert_eq!(sent[0].subject.as_deref(), Some("Hello Sam"));
        assert!(sent[0]
            .html
            .as_deref()
            .unwrap()
            .contains("Hi TR, code SAVE10"));
        assert!(sent[0].unsubscribe_url.is_some());
        // Second tick: no duplicate provider call.
        eng::tick_with_adapters(&db.pool, &cfg, &email, &sms)
            .await
            .unwrap();
        assert_eq!(email.count(), 1);
        db.teardown().await;
    }

    #[tokio::test]
    async fn duplicate_jobs_one_provider_send() {
        let Some((db, _state)) = fresh_state().await else {
            return;
        };
        let cfg = test_config();
        seed_profile(&db.pool, &cfg, "usr_dup", "dup@example.com").await;
        seed_consent(&db.pool, "usr_dup", "email", "granted").await;
        let tid = seed_template(&db.pool).await;
        let mid =
            seed_ledger_and_job(&db.pool, &cfg, "usr_dup", tid, "dup@example.com", "dup").await;
        // A second job for the same message_id (different dedupe key).
        let mut conn = db.pool.acquire().await.unwrap();
        store::insert_job(
            &mut conn,
            "delivery.send",
            &json!({"message_id": mid}),
            Some(&format!("send2:{mid}")),
            8,
            None,
        )
        .await
        .unwrap();
        drop(conn);
        let mut email = MockAdapter::new(MockBehavior::Accept("ses-dup".into()));
        email.delay_ms = 20;
        let sms = MockAdapter::new(MockBehavior::Accept("sm-1".into()));
        let cfg2 = cfg.clone();
        let pool2 = db.pool.clone();
        let (r1, r2) = tokio::join!(
            eng::tick_with_adapters(&db.pool, &cfg, &email, &sms),
            eng::tick_with_adapters(&pool2, &cfg2, &email, &sms),
        );
        r1.unwrap();
        r2.unwrap();
        assert_eq!(email.count(), 1, "exactly one provider acceptance");
        assert_eq!(ledger_status(&db.pool, &mid).await.0, "accepted");
        db.teardown().await;
    }

    async fn seed_api_key(pool: &sqlx::PgPool, scope: &str) -> String {
        let raw = format!("oe_test_{}", Uuid::now_v7().simple());
        sqlx::query(
            "INSERT INTO app.api_keys (api_key_id,name,key_prefix,key_hash,scopes,status) \
             VALUES ($1,'t',$2,$3,$4,'active')",
        )
        .bind(Uuid::now_v7())
        .bind(&raw[..12.min(raw.len())])
        .bind(crate::hash_api_key(&raw))
        .bind(vec![scope.to_string(), "read".to_string()])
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

    #[tokio::test]
    async fn api_send_suppressed_consent_replay_and_conflict() {
        let Some((db, state)) = fresh_state().await else {
            return;
        };
        let cfg = test_config();
        let raw_key = seed_api_key(&db.pool, "admin").await;
        seed_profile(&db.pool, &cfg, "usr_api", "api@example.com").await;
        let tid = seed_template(&db.pool).await;
        let body = json!({
            "user_id": "usr_api",
            "template_id": tid.to_string(),
            "channel": "email",
            "data": {"code": "X1"},
        });
        let bytes = Bytes::from(serde_json::to_vec(&body).unwrap());
        // No consent yet -> 422 consent_required, zero ledger rows.
        let mut headers = auth_headers(&raw_key);
        headers.insert("idempotency-key", "send-key-1".parse().unwrap());
        let err = send_message(
            axum::extract::State(state.clone()),
            headers.clone(),
            bytes.clone(),
        )
        .await
        .err()
        .unwrap();
        assert_eq!(err.status, 422);
        assert_eq!(err.code, "consent_required");
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM delivery.send_ledger")
            .fetch_one(&db.pool)
            .await
            .unwrap();
        assert_eq!(count, 0);
        // Grant consent -> 202 with deterministic message_id.
        seed_consent(&db.pool, "usr_api", "email", "granted").await;
        let resp = send_message(
            axum::extract::State(state.clone()),
            headers.clone(),
            bytes.clone(),
        )
        .await
        .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        let expected_mid = eng::api_message_id("send-key-1").0;
        let resp_bytes = axum::body::to_bytes(resp.into_body(), 1_000_000)
            .await
            .unwrap();
        let v: Value = serde_json::from_slice(&resp_bytes).unwrap();
        assert_eq!(v["message_id"], expected_mid);
        assert_eq!(v["status"], "queued");
        // Replay same key+body -> same record + replay header.
        let resp2 = send_message(
            axum::extract::State(state.clone()),
            headers.clone(),
            bytes.clone(),
        )
        .await
        .unwrap();
        assert_eq!(
            resp2
                .headers()
                .get("idempotent-replayed")
                .and_then(|h| h.to_str().ok()),
            Some("true")
        );
        // Same key, different body -> 409.
        let body2 = json!({"user_id": "usr_api", "template_id": tid.to_string(), "channel": "email", "data": {"code": "OTHER"}});
        let err3 = send_message(
            axum::extract::State(state.clone()),
            headers,
            Bytes::from(serde_json::to_vec(&body2).unwrap()),
        )
        .await
        .err()
        .unwrap();
        assert_eq!(
            (err3.status, err3.code.as_str()),
            (409, "idempotency_key_conflict")
        );
        // Suppressed recipient -> 422 recipient_suppressed, no new row.
        let hash = eng::recipient_hash_for(&cfg, "email", "usr_api", None, Some("api@example.com"));
        let mut conn = db.pool.acquire().await.unwrap();
        store::upsert_suppression(
            &mut conn,
            "email",
            &hash,
            "manual",
            "api",
            &json!({}),
            Some("usr_api"),
        )
        .await
        .unwrap();
        drop(conn);
        let mut headers2 = auth_headers(&raw_key);
        headers2.insert("idempotency-key", "send-key-2".parse().unwrap());
        let err4 = send_message(axum::extract::State(state), headers2, bytes)
            .await
            .err()
            .unwrap();
        assert_eq!(
            (err4.status, err4.code.as_str()),
            (422, "recipient_suppressed")
        );
        let count2: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM delivery.send_ledger")
            .fetch_one(&db.pool)
            .await
            .unwrap();
        assert_eq!(count2, 1);
        db.teardown().await;
    }

    #[tokio::test]
    async fn gate_provider_retryable_then_accepts() {
        let Some((db, _state)) = fresh_state().await else {
            return;
        };
        let cfg = test_config();
        seed_profile(&db.pool, &cfg, "usr_retry", "retry@example.com").await;
        seed_consent(&db.pool, "usr_retry", "email", "granted").await;
        let tid = seed_template(&db.pool).await;
        let mid = seed_ledger_and_job(
            &db.pool,
            &cfg,
            "usr_retry",
            tid,
            "retry@example.com",
            "retry",
        )
        .await;
        let throttled = MockAdapter::new(MockBehavior::Retryable);
        let sms = MockAdapter::new(MockBehavior::Accept("sm".into()));
        eng::tick_with_adapters(&db.pool, &cfg, &throttled, &sms)
            .await
            .unwrap();
        let (status, reason, _) = ledger_status(&db.pool, &mid).await;
        assert_eq!(
            status, "sending",
            "retryable provider outcome stays sending"
        );
        assert_eq!(reason.as_deref(), Some("provider_rate_limited"));
        // Make the retry due and swap in the accepting adapter.
        sqlx::query("UPDATE delivery.jobs SET due_at=clock_timestamp()-interval '1 second' WHERE kind='delivery.send'")
            .execute(&db.pool).await.unwrap();
        sqlx::query("UPDATE delivery.send_ledger SET lease_until=clock_timestamp()-interval '1 second' WHERE message_id=$1")
            .bind(&mid).execute(&db.pool).await.unwrap();
        let ok = MockAdapter::new(MockBehavior::Accept("ses-retry-ok".into()));
        eng::tick_with_adapters(&db.pool, &cfg, &ok, &sms)
            .await
            .unwrap();
        let (status2, _r, pid) = ledger_status(&db.pool, &mid).await;
        assert_eq!(status2, "accepted");
        assert_eq!(pid.as_deref(), Some("ses-retry-ok"));
        db.teardown().await;
    }

    #[tokio::test]
    async fn reconciler_reconciles_stale_sending_without_resend() {
        let Some((db, _state)) = fresh_state().await else {
            return;
        };
        let cfg = test_config();
        seed_profile(&db.pool, &cfg, "usr_rec", "rec@example.com").await;
        seed_consent(&db.pool, "usr_rec", "email", "granted").await;
        let tid = seed_template(&db.pool).await;
        let mid =
            seed_ledger_and_job(&db.pool, &cfg, "usr_rec", tid, "rec@example.com", "rec").await;
        // Simulate ambiguous sending: lease expired, provider id present, no job.
        sqlx::query(
            "UPDATE delivery.send_ledger SET status='sending', lease_id=uuidv7(), \
             lease_until=clock_timestamp()-interval '5 minutes', provider_message_id='ses-ambiguous' \
             WHERE message_id=$1",
        )
        .bind(&mid)
        .execute(&db.pool)
        .await
        .unwrap();
        sqlx::query("DELETE FROM delivery.jobs WHERE kind='delivery.send'")
            .execute(&db.pool)
            .await
            .unwrap();
        let email = MockAdapter::new(MockBehavior::Accept("should-not-send".into()));
        let sms = MockAdapter::new(MockBehavior::Accept("sm".into()));
        eng::tick_with_adapters(&db.pool, &cfg, &email, &sms)
            .await
            .unwrap();
        let (status, reason, _) = ledger_status(&db.pool, &mid).await;
        assert_eq!(
            (status.as_str(), reason.as_deref()),
            ("reconciled", Some("lease_expired"))
        );
        assert_eq!(email.count(), 0, "ambiguous sends are never blind-resent");
        db.teardown().await;
    }

    #[tokio::test]
    async fn template_preview_and_messages_list_handlers() {
        let Some((db, state)) = fresh_state().await else {
            return;
        };
        let cfg = test_config();
        let raw_key = seed_api_key(&db.pool, "admin").await;
        let tid = seed_template(&db.pool).await;
        let headers = auth_headers(&raw_key);
        // Preview with inline profile + data.
        let body = json!({
            "profile": {"attributes": {"country": "DE"}},
            "data": {"code": "PV1"},
        });
        let resp = preview_template(
            axum::extract::State(state.clone()),
            headers.clone(),
            axum::extract::Path(tid.to_string()),
            Bytes::from(serde_json::to_vec(&body).unwrap()),
        )
        .await
        .unwrap();
        let v: Value = resp.0;
        assert_eq!(v["subject"], "Hello there");
        assert!(v["body"].as_str().unwrap().contains("Hi DE, code PV1"));
        // Seed one ledger row and list it filtered.
        seed_profile(&db.pool, &cfg, "usr_list", "list@example.com").await;
        let _mid =
            seed_ledger_and_job(&db.pool, &cfg, "usr_list", tid, "list@example.com", "list").await;
        let mut q: HashMap<String, String> = HashMap::new();
        q.insert("user_id".into(), "usr_list".into());
        let listed = list_messages(
            axum::extract::State(state),
            headers,
            axum::extract::Query(q),
        )
        .await
        .unwrap();
        let arr = listed.0.get("data").and_then(|d| d.as_array()).unwrap();
        assert_eq!(arr.len(), 1);
        assert_eq!(arr[0]["status"], "queued");
        db.teardown().await;
    }
}
