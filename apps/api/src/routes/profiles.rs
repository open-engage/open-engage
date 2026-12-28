//! Profile routes (CARD-004): `GET /v1/profiles/{user_id}` (+events),
//! merge/unmerge, suppress and consents. Thin handlers over the identity
//! engine; errors map to Problem Details (01 §6).

use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{
    routing::{get, post},
    Json, Router,
};
use chrono::{DateTime, Utc};
use open_engage_contracts::{FieldError, ProblemDetails};
use open_engage_domain::Scope;
use open_engage_engine::identity::{self, IdentityError, IdentityKeys};
use open_engage_storage::ingestion as gdb;
use serde::Deserialize;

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

fn stamp(mut p: ProblemDetails, req: &str) -> ProblemDetails {
    p.request_id = Some(req.to_string());
    p.instance = Some(format!("urn:openengage:request:{req}"));
    p
}

fn problem(
    status: u16,
    code: &str,
    title: &str,
    detail: &str,
    req: &str,
    errors: Vec<FieldError>,
) -> ProblemDetails {
    stamp(ProblemDetails::new(status, code, title, detail), req).with_errors(errors)
}

fn invalid_payload(field: &str, message: &str, req: &str) -> ProblemDetails {
    problem(
        422,
        "invalid_payload",
        "Unprocessable Entity",
        message,
        req,
        vec![FieldError {
            field: field.to_string(),
            code: "invalid_payload".to_string(),
            message: message.to_string(),
        }],
    )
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

fn actor_label(principal: &crate::Principal) -> String {
    format!("api_key:{}", principal.api_key_id)
}

fn map_identity_error(e: &IdentityError, req: &str) -> ProblemDetails {
    match e {
        IdentityError::Blocked => problem(
            422,
            "identifier_blocked",
            "Unprocessable Entity",
            "identifier value is blocked",
            req,
            vec![FieldError {
                field: String::new(),
                code: "identifier_blocked".to_string(),
                message: "identifier value is blocked".to_string(),
            }],
        ),
        IdentityError::Invalid(m) => invalid_payload("", m, req),
        IdentityError::ProfileNotFound => problem(
            404,
            "profile_not_found",
            "Not Found",
            "profile not found",
            req,
            Vec::new(),
        ),
        IdentityError::UserErased => problem(
            410,
            "user_erased",
            "Gone",
            "profile has been erased",
            req,
            Vec::new(),
        ),
        IdentityError::MergeNotFound => problem(
            404,
            "merge_not_found",
            "Not Found",
            "merge not found",
            req,
            Vec::new(),
        ),
        IdentityError::MergeConflict(m) => {
            problem(409, "merge_conflict", "Conflict", m, req, Vec::new())
        }
        IdentityError::UnmergeNotLatest => problem(
            409,
            "unmerge_not_latest",
            "Conflict",
            "merge is not the most recent deterministic merge",
            req,
            Vec::new(),
        ),
        IdentityError::UnmergeWindowExpired => problem(
            409,
            "unmerge_window_expired",
            "Conflict",
            "merge is older than 30 days",
            req,
            Vec::new(),
        ),
        IdentityError::Storage(_) => internal(req),
    }
}

pub fn valid_user_id(s: &str) -> bool {
    match s.strip_prefix("usr_") {
        Some(rest) => {
            rest.len() == 32
                && rest
                    .chars()
                    .all(|c| c.is_ascii_digit() || ('a'..='f').contains(&c))
        }
        None => false,
    }
}

fn fmt_ts(ts: DateTime<Utc>) -> String {
    ts.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

#[allow(clippy::result_large_err)]
fn parse_json_body(body: &Bytes, req: &str) -> Result<serde_json::Value, ProblemDetails> {
    if body.is_empty() {
        return Ok(serde_json::json!({}));
    }
    serde_json::from_slice(body).map_err(|_| {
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

fn body_str<'a>(
    obj: &'a serde_json::Map<String, serde_json::Value>,
    field: &str,
) -> Option<&'a str> {
    obj.get(field).and_then(serde_json::Value::as_str)
}

// ---------------------------------------------------------------- cursor helpers

fn sign_cursor(state: &AppState, payload: &str) -> String {
    use base64::Engine;
    let mac = identity::hmac_sha256(&state.config.master_key, payload.as_bytes());
    let tag = hex::encode(&mac[..16.min(mac.len())]);
    format!(
        "{}.{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(payload.as_bytes()),
        tag
    )
}

fn verify_cursor(state: &AppState, cursor: &str) -> Option<String> {
    use base64::Engine;
    let (b64, tag) = cursor.split_once('.')?;
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(b64)
        .ok()?;
    let payload = String::from_utf8(decoded).ok()?;
    let mac = identity::hmac_sha256(&state.config.master_key, payload.as_bytes());
    let expected = hex::encode(&mac[..16.min(mac.len())]);
    let ok = subtle::ConstantTimeEq::ct_eq(expected.as_bytes(), tag.as_bytes()).into();
    match ok {
        true => Some(payload),
        false => None,
    }
}

#[derive(Debug, Deserialize)]
struct ProfileQuery {
    include_pii: Option<bool>,
}

#[derive(Debug, Deserialize)]
struct EventsQuery {
    limit: Option<i64>,
    cursor: Option<String>,
    type_: Option<String>,
    #[serde(rename = "type")]
    type_field: Option<String>,
    from: Option<String>,
    to: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ConsentsQuery {
    history: Option<bool>,
    limit: Option<i64>,
    cursor: Option<String>,
}

#[allow(clippy::result_large_err)]
fn parse_limit(raw: Option<i64>, req: &str) -> Result<i64, ProblemDetails> {
    let limit = raw.unwrap_or(50);
    match (1..=200).contains(&limit) {
        true => Ok(limit),
        false => Err(invalid_payload(
            "limit",
            "limit must be between 1 and 200",
            req,
        )),
    }
}

fn snake_type_ok(s: &str) -> bool {
    let mut chars = s.chars();
    let first_ok = chars.next().is_some_and(|c| c.is_ascii_lowercase());
    first_ok
        && s.len() <= 100
        && s.chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

#[allow(clippy::result_large_err)]
async fn auth_scope(
    state: &AppState,
    headers: &HeaderMap,
    scope: Scope,
    req: &str,
) -> Result<crate::Principal, ProblemDetails> {
    let principal = authenticate(state, headers).await.map_err(|mut p| {
        p.request_id = Some(req.to_string());
        p.instance = Some(format!("urn:openengage:request:{req}"));
        p
    })?;
    require_scope(&principal, scope).map_err(|mut p| {
        p.request_id = Some(req.to_string());
        p.instance = Some(format!("urn:openengage:request:{req}"));
        p
    })?;
    Ok(principal)
}

#[allow(clippy::result_large_err)]
fn check_user_id(user_id: &str, req: &str) -> Result<(), ProblemDetails> {
    match valid_user_id(user_id) {
        true => Ok(()),
        false => Err(invalid_payload(
            "user_id",
            "user_id must match ^usr_[0-9a-f]{32}$",
            req,
        )),
    }
}

// ---------------------------------------------------------------- handlers

async fn get_profile(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(user_id): Path<String>,
    Query(q): Query<ProfileQuery>,
) -> Response {
    let req = request_id(&headers);
    let principal = match auth_scope(&state, &headers, Scope::Read, &req).await {
        Ok(p) => p,
        Err(p) => return p.into_response(),
    };
    if let Err(p) = check_user_id(&user_id, &req) {
        return p.into_response();
    }
    let include_pii = q.include_pii.unwrap_or(false);
    if include_pii && !principal.scopes.contains(&Scope::Admin) {
        return problem(
            403,
            "insufficient_scope",
            "Forbidden",
            "include_pii requires an owner/admin key",
            &req,
            vec![FieldError {
                field: "include_pii".to_string(),
                code: "insufficient_scope".to_string(),
                message: "required scope: admin".to_string(),
            }],
        )
        .into_response();
    }
    let actor = actor_label(&principal);
    match identity::get_profile_view(
        &state.pool,
        &keys(&state).await,
        &user_id,
        include_pii,
        Some(&actor),
    )
    .await
    {
        Ok(view) => {
            let identifiers: Vec<serde_json::Value> = view
                .identifiers
                .iter()
                .map(|i| {
                    serde_json::json!({
                        "type": i.type_,
                        "value": i.value,
                        "created_at": fmt_ts(i.created_at),
                    })
                })
                .collect();
            Json(serde_json::json!({
                "user_id": view.user_id,
                "anonymous_id": view.anonymous_id,
                "identifiers": identifiers,
                "attributes": view.attributes,
                "status": view.status,
                "merged_into": view.merged_into,
                "erased_at": view.erased_at.map(fmt_ts),
                "first_seen_at": fmt_ts(view.first_seen_at),
                "last_seen_at": fmt_ts(view.last_seen_at),
                "created_at": fmt_ts(view.created_at),
                "updated_at": fmt_ts(view.updated_at),
                "event_count": view.event_count,
                "suppressed": view.suppressed,
                "suppression_reasons": view.suppression_reasons,
                "pii_unmasked": view.pii_unmasked,
            }))
            .into_response()
        }
        Err(e) => map_identity_error(&e, &req).into_response(),
    }
}

#[allow(clippy::result_large_err)]
async fn get_profile_events(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(user_id): Path<String>,
    Query(q): Query<EventsQuery>,
) -> Response {
    let req = request_id(&headers);
    if let Err(p) = auth_scope(&state, &headers, Scope::Read, &req).await {
        return p.into_response();
    }
    if let Err(p) = check_user_id(&user_id, &req) {
        return p.into_response();
    }
    let limit = match parse_limit(q.limit, &req) {
        Ok(v) => v,
        Err(p) => return p.into_response(),
    };
    let type_filter = q.type_field.or(q.type_);
    if let Some(t) = &type_filter {
        if !snake_type_ok(t) {
            return invalid_payload("type", "invalid event type filter", &req).into_response();
        }
    }
    let parse_ts =
        |field: &str, raw: &Option<String>| -> Result<Option<DateTime<Utc>>, ProblemDetails> {
            match raw {
                None => Ok(None),
                Some(s) => DateTime::parse_from_rfc3339(s)
                    .map(|d| Some(d.with_timezone(&Utc)))
                    .map_err(|_| invalid_payload(field, "invalid RFC 3339 timestamp", &req)),
            }
        };
    let from = match parse_ts("from", &q.from) {
        Ok(v) => v,
        Err(p) => return p.into_response(),
    };
    let to = match parse_ts("to", &q.to) {
        Ok(v) => v,
        Err(p) => return p.into_response(),
    };
    let cursor_pos: Option<(DateTime<Utc>, uuid::Uuid)> = match &q.cursor {
        None => None,
        Some(c) => match verify_cursor(&state, c).and_then(|payload| {
            let (ts, eid) = payload.rsplit_once('|')?;
            let ts = DateTime::parse_from_rfc3339(ts).ok()?.with_timezone(&Utc);
            let eid = uuid::Uuid::parse_str(eid).ok()?;
            Some((ts, eid))
        }) {
            Some(v) => Some(v),
            None => {
                return problem(
                    422,
                    "invalid_cursor",
                    "Unprocessable Entity",
                    "cursor is invalid",
                    &req,
                    Vec::new(),
                )
                .into_response();
            }
        },
    };

    let mut tx = match state.pool.begin().await {
        Ok(t) => t,
        Err(_) => return internal(&req).into_response(),
    };
    // Existence / erased checks share the read transaction.
    let profile = open_engage_storage::identity::get_profile(&mut tx, &user_id).await;
    let profile = match profile {
        Ok(Some(p)) => p,
        Ok(None) => {
            return map_identity_error(&IdentityError::ProfileNotFound, &req).into_response()
        }
        Err(_) => return internal(&req).into_response(),
    };
    if profile.status == "erased" {
        return map_identity_error(&IdentityError::UserErased, &req).into_response();
    }
    let group = match open_engage_storage::identity::merge_group(&mut tx, &user_id).await {
        Ok(g) => g,
        Err(_) => return internal(&req).into_response(),
    };
    let rows = gdb::list_profile_events(
        &mut tx,
        &group,
        type_filter.as_deref(),
        from,
        to,
        cursor_pos,
        limit + 1,
    )
    .await;
    match rows {
        Err(_) => internal(&req).into_response(),
        Ok(mut rows) => {
            let has_more = rows.len() as i64 > limit;
            if has_more {
                rows.truncate(limit as usize);
            }
            let next_cursor = match (has_more, rows.last()) {
                (true, Some(last)) => Some(sign_cursor(
                    &state,
                    &format!(
                        "{}|{}",
                        last.occurred_at
                            .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true),
                        last.event_id
                    ),
                )),
                _ => None,
            };
            let data: Vec<serde_json::Value> = rows
                .iter()
                .map(|e| {
                    serde_json::json!({
                        "event_id": e.event_id.to_string(),
                        "user_id": e.user_id,
                        "type": e.type_,
                        "occurred_at": fmt_ts(e.occurred_at),
                        "received_at": fmt_ts(e.received_at),
                        "properties": e.properties,
                        "message_id": e.message_id,
                        "anonymous_id": e.anonymous_id,
                        "source": e.source,
                    })
                })
                .collect();
            Json(serde_json::json!({"data": data, "next_cursor": next_cursor})).into_response()
        }
    }
}

async fn post_merge(State(state): State<AppState>, headers: HeaderMap, body: Bytes) -> Response {
    let req = request_id(&headers);
    let principal = match auth_scope(&state, &headers, Scope::Admin, &req).await {
        Ok(p) => p,
        Err(p) => return p.into_response(),
    };
    let value = match parse_json_body(&body, &req) {
        Ok(v) => v,
        Err(p) => return p.into_response(),
    };
    let obj = match value.as_object() {
        Some(o) => o.clone(),
        None => return invalid_payload("", "body must be an object", &req).into_response(),
    };
    let source = match body_str(&obj, "source_user_id") {
        Some(s) => s.to_string(),
        None => return invalid_payload("source_user_id", "required", &req).into_response(),
    };
    let target = match body_str(&obj, "target_user_id") {
        Some(s) => s.to_string(),
        None => return invalid_payload("target_user_id", "required", &req).into_response(),
    };
    if !valid_user_id(&source) {
        return invalid_payload("source_user_id", "invalid user_id format", &req).into_response();
    }
    if !valid_user_id(&target) {
        return invalid_payload("target_user_id", "invalid user_id format", &req).into_response();
    }
    let dry_run = obj
        .get("dry_run")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    let reason = body_str(&obj, "reason").map(str::to_string);
    if let Some(r) = &reason {
        if r.chars().count() > 500 {
            return invalid_payload("reason", "exceeds 500 characters", &req).into_response();
        }
    }
    let actor = actor_label(&principal);
    match identity::merge_api(
        &state.pool,
        &source,
        &target,
        dry_run,
        Some(&actor),
        reason.as_deref(),
    )
    .await
    {
        Ok(out) => Json(serde_json::json!({
            "dry_run": out.dry_run,
            "merge_id": out.merge_id.map(|u| u.to_string()),
            "action": "merge",
            "status": "applied",
            "trigger_type": "merge_api",
            "source_user_id": out.source_user_id,
            "target_user_id": out.target_user_id,
            "created_by": out.created_by,
            "created_at": out.created_at.map(fmt_ts),
            "moved": {
                "events": out.moved.events,
                "identifiers": out.moved.identifiers,
                "consents": out.moved.consents,
                "memberships": out.moved.memberships,
                "open_runs": out.moved.open_runs,
            },
            "conflicts": out.conflicts,
        }))
        .into_response(),
        Err(e) => map_identity_error(&e, &req).into_response(),
    }
}

async fn post_unmerge(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(merge_id_raw): Path<String>,
    body: Bytes,
) -> Response {
    let req = request_id(&headers);
    let principal = match auth_scope(&state, &headers, Scope::Admin, &req).await {
        Ok(p) => p,
        Err(p) => return p.into_response(),
    };
    let merge_id = match uuid::Uuid::parse_str(&merge_id_raw) {
        Ok(u) => u,
        Err(_) => {
            return problem(
                404,
                "merge_not_found",
                "Not Found",
                "merge not found",
                &req,
                Vec::new(),
            )
            .into_response();
        }
    };
    let value = match parse_json_body(&body, &req) {
        Ok(v) => v,
        Err(p) => return p.into_response(),
    };
    let reason = value
        .as_object()
        .and_then(|o| body_str(o, "reason"))
        .map(str::to_string);
    if let Some(r) = &reason {
        if r.chars().count() > 500 {
            return invalid_payload("reason", "exceeds 500 characters", &req).into_response();
        }
    }
    let actor = actor_label(&principal);
    match identity::unmerge_api(&state.pool, merge_id, Some(&actor), reason.as_deref()).await {
        Ok(out) => Json(serde_json::json!({
            "merge_id": out.merge_id.to_string(),
            "unmerge_id": out.unmerge_id.to_string(),
            "unmerged": true,
            "action": "unmerge",
            "source_user_id": out.source_user_id,
            "target_user_id": out.target_user_id,
            "surviving_user_id": out.target_user_id,
            "restored_user_id": out.source_user_id,
            "unmerged_at": fmt_ts(out.unmerged_at),
        }))
        .into_response(),
        Err(e) => map_identity_error(&e, &req).into_response(),
    }
}

async fn post_suppress(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(user_id): Path<String>,
    body: Bytes,
) -> Response {
    let req = request_id(&headers);
    let principal = match auth_scope(&state, &headers, Scope::Admin, &req).await {
        Ok(p) => p,
        Err(p) => return p.into_response(),
    };
    if let Err(p) = check_user_id(&user_id, &req) {
        return p.into_response();
    }
    let value = match parse_json_body(&body, &req) {
        Ok(v) => v,
        Err(p) => return p.into_response(),
    };
    let obj = match value.as_object() {
        Some(o) => o.clone(),
        None => return invalid_payload("", "body must be an object", &req).into_response(),
    };
    let reason = match body_str(&obj, "reason") {
        Some(r) => r.to_string(),
        None => return invalid_payload("reason", "required", &req).into_response(),
    };
    let channel = body_str(&obj, "channel").map(str::to_string);
    let cancel = obj
        .get("cancel_open_runs")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    let expires_at: Option<DateTime<Utc>> = match obj.get("expires_at") {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::String(s)) => match DateTime::parse_from_rfc3339(s) {
            Ok(d) => Some(d.with_timezone(&Utc)),
            Err(_) => {
                return invalid_payload("expires_at", "invalid RFC 3339 timestamp", &req)
                    .into_response();
            }
        },
        Some(_) => {
            return invalid_payload("expires_at", "must be a timestamp string", &req)
                .into_response();
        }
    };
    let actor = actor_label(&principal);
    match identity::suppress_profile(
        &state.pool,
        &keys(&state).await,
        &user_id,
        channel.as_deref(),
        &reason,
        expires_at,
        cancel,
        Some(&actor),
    )
    .await
    {
        Ok(out) => Json(serde_json::json!({
            "user_id": out.user_id,
            "suppressed": true,
            "channel": out.channel,
            "reason": out.reason,
            "suppressed_at": fmt_ts(out.suppressed_at),
            "expires_at": out.expires_at.map(fmt_ts),
            "cancelled_open_runs": out.cancelled_open_runs,
        }))
        .into_response(),
        Err(e) => map_identity_error(&e, &req).into_response(),
    }
}

async fn post_consent(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(user_id): Path<String>,
    body: Bytes,
) -> Response {
    let req = request_id(&headers);
    let principal = match auth_scope(&state, &headers, Scope::Admin, &req).await {
        Ok(p) => p,
        Err(p) => return p.into_response(),
    };
    if let Err(p) = check_user_id(&user_id, &req) {
        return p.into_response();
    }
    let value = match parse_json_body(&body, &req) {
        Ok(v) => v,
        Err(p) => return p.into_response(),
    };
    let obj = match value.as_object() {
        Some(o) => o.clone(),
        None => return invalid_payload("", "body must be an object", &req).into_response(),
    };
    let channel = match body_str(&obj, "channel") {
        Some(s) => s.to_string(),
        None => return invalid_payload("channel", "required", &req).into_response(),
    };
    let purpose = match body_str(&obj, "purpose") {
        Some(s) => s.to_string(),
        None => return invalid_payload("purpose", "required", &req).into_response(),
    };
    let status = match body_str(&obj, "status") {
        Some(s) => s.to_string(),
        None => return invalid_payload("status", "required", &req).into_response(),
    };
    let source = body_str(&obj, "source").unwrap_or("api").to_string();
    let occurred_at: DateTime<Utc> = match obj.get("occurred_at") {
        None | Some(serde_json::Value::Null) => Utc::now(),
        Some(serde_json::Value::String(s)) => match DateTime::parse_from_rfc3339(s) {
            Ok(d) => d.with_timezone(&Utc),
            Err(_) => {
                return invalid_payload("occurred_at", "invalid RFC 3339 timestamp", &req)
                    .into_response();
            }
        },
        Some(_) => {
            return invalid_payload("occurred_at", "must be a timestamp string", &req)
                .into_response();
        }
    };
    if occurred_at > Utc::now() + chrono::Duration::seconds(300) {
        return invalid_payload("occurred_at", "timestamp too far in the future", &req)
            .into_response();
    }
    let evidence = obj
        .get("evidence")
        .cloned()
        .unwrap_or_else(|| serde_json::json!({}));
    let actor = actor_label(&principal);
    match identity::record_consent(
        &state.pool,
        &user_id,
        &channel,
        &purpose,
        &status,
        &source,
        occurred_at,
        Some(&actor),
        &evidence,
    )
    .await
    {
        Ok(row) => (
            StatusCode::CREATED,
            Json(serde_json::json!({
                "consent_id": row.consent_id.to_string(),
                "user_id": row.user_id,
                "channel": row.channel,
                "purpose": row.purpose,
                "status": row.status,
                "source": row.source,
                "occurred_at": fmt_ts(row.occurred_at),
                "recorded_at": fmt_ts(row.recorded_at),
            })),
        )
            .into_response(),
        Err(e) => map_identity_error(&e, &req).into_response(),
    }
}

async fn get_consents(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(user_id): Path<String>,
    Query(q): Query<ConsentsQuery>,
) -> Response {
    let req = request_id(&headers);
    if let Err(p) = auth_scope(&state, &headers, Scope::Read, &req).await {
        return p.into_response();
    }
    if let Err(p) = check_user_id(&user_id, &req) {
        return p.into_response();
    }
    let limit = match parse_limit(q.limit, &req) {
        Ok(v) => v,
        Err(p) => return p.into_response(),
    };
    let offset: i64 = match &q.cursor {
        None => 0,
        Some(c) => match verify_cursor(&state, c)
            .and_then(|p| p.strip_prefix("off:").and_then(|n| n.parse::<i64>().ok()))
        {
            Some(v) => v,
            None => {
                return problem(
                    422,
                    "invalid_cursor",
                    "Unprocessable Entity",
                    "cursor is invalid",
                    &req,
                    Vec::new(),
                )
                .into_response();
            }
        },
    };
    let history = q.history.unwrap_or(false);
    match identity::list_consents_api(&state.pool, &user_id, history, limit + 1, offset).await {
        Ok(mut rows) => {
            let has_more = rows.len() as i64 > limit;
            if has_more {
                rows.truncate(limit as usize);
            }
            let next_cursor = match has_more {
                true => Some(sign_cursor(&state, &format!("off:{}", offset + limit))),
                false => None,
            };
            let data: Vec<serde_json::Value> = rows
                .iter()
                .map(|r| {
                    serde_json::json!({
                        "consent_id": r.consent_id.to_string(),
                        "user_id": r.user_id,
                        "channel": r.channel,
                        "purpose": r.purpose,
                        "status": r.status,
                        "source": r.source,
                        "occurred_at": fmt_ts(r.occurred_at),
                        "recorded_at": fmt_ts(r.recorded_at),
                    })
                })
                .collect();
            Json(serde_json::json!({"data": data, "next_cursor": next_cursor})).into_response()
        }
        Err(e) => map_identity_error(&e, &req).into_response(),
    }
}

pub fn mount(router: Router<AppState>) -> Router<AppState> {
    router
        .route("/v1/profiles/merge", post(post_merge))
        .route("/v1/profiles/merges/{merge_id}/unmerge", post(post_unmerge))
        .route("/v1/profiles/{user_id}", get(get_profile))
        .route("/v1/profiles/{user_id}/events", get(get_profile_events))
        .route("/v1/profiles/{user_id}/suppress", post(post_suppress))
        .route(
            "/v1/profiles/{user_id}/consents",
            get(get_consents).post(post_consent),
        )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn user_id_format_enforced() {
        assert!(valid_user_id("usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5"));
        assert!(!valid_user_id("usr_0194"));
        assert!(!valid_user_id("0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5"));
        assert!(!valid_user_id("usr_0194B2C3D4E5F6A7B8C9D0E1F2A3B4C5"));
    }
}
