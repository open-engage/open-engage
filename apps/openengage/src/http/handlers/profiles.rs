//! Profile handlers (Laravel port of the former axum `apps/api` profile
//! routes): `GET /v1/profiles/{user_id}` (+events), merge/unmerge,
//! suppress and consents. Thin handlers over the identity engine; errors
//! map to Problem Details (01 §6).
//!
//! Query strings are parsed from the request URI by hand (percent-decoded)
//! so the axum-era `422` bodies for bad `limit`/`type`/`from`/`to`/
//! `cursor` values are preserved. Request bodies are read raw (empty body
//! means `{}` for the POST endpoints, as in axum).

use chrono::{DateTime, Utc};
use laravel::container::Inject;
use laravel::prelude::*;
use open_engage_contracts::FieldError;
use open_engage_domain::Scope;
use open_engage_engine::identity::{self, IdentityError};
use open_engage_storage::ingestion as gdb;
use serde::Deserialize;
use serde_json::Value;

use super::common::{
    b64url_decode, b64url_encode, fmt_ts, identity_keys, percent_decode, req_auth_problem,
    req_internal, req_problem, request_id,
};
use crate::http::auth::{Principal, authorize};
use crate::services::{ServiceState, Services};

mod external_consent;

/// Admin JSON body cap (01 §1.9).
const ADMIN_MAX_BYTES: usize = 1_048_576;

#[derive(Debug, Deserialize)]
struct UserIdParam {
    user_id: String,
}

#[derive(Debug, Deserialize)]
struct MergeIdParam {
    merge_id: String,
}

fn invalid_payload(field: &str, message: &str, req: &str) -> Response {
    req_problem(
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

fn actor_label(principal: &Principal) -> String {
    principal.actor.clone()
}

fn map_identity_error(e: &IdentityError, req: &str) -> Response {
    match e {
        IdentityError::Blocked => req_problem(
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
        IdentityError::ProfileNotFound => req_problem(
            404,
            "profile_not_found",
            "Not Found",
            "profile not found",
            req,
            Vec::new(),
        ),
        IdentityError::UserErased => req_problem(
            410,
            "user_erased",
            "Gone",
            "profile has been erased",
            req,
            Vec::new(),
        ),
        IdentityError::MergeNotFound => req_problem(
            404,
            "merge_not_found",
            "Not Found",
            "merge not found",
            req,
            Vec::new(),
        ),
        IdentityError::MergeConflict(m) => {
            req_problem(409, "merge_conflict", "Conflict", m, req, Vec::new())
        }
        IdentityError::UnmergeNotLatest => req_problem(
            409,
            "unmerge_not_latest",
            "Conflict",
            "merge is not the most recent deterministic merge",
            req,
            Vec::new(),
        ),
        IdentityError::UnmergeWindowExpired => req_problem(
            409,
            "unmerge_window_expired",
            "Conflict",
            "merge is older than 30 days",
            req,
            Vec::new(),
        ),
        IdentityError::Storage(_) => req_internal(req),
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

fn parse_json_body(body: &[u8], req: &str) -> Result<serde_json::Value, Response> {
    if body.is_empty() {
        return Ok(serde_json::json!({}));
    }
    serde_json::from_slice(body).map_err(|_| {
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

fn body_str<'a>(
    obj: &'a serde_json::Map<String, serde_json::Value>,
    field: &str,
) -> Option<&'a str> {
    obj.get(field).and_then(serde_json::Value::as_str)
}

/// Read the raw request body with the admin size cap; oversize is a `413`.
async fn read_body(request: Request, req: &str) -> Result<Vec<u8>, Response> {
    if let Some(cl) = request
        .header("content-length")
        .and_then(|v| v.trim().parse::<usize>().ok())
        && cl > ADMIN_MAX_BYTES
    {
        return Err(too_large(req, cl));
    }
    let http_request = request.into_http();
    let capped = ADMIN_MAX_BYTES.saturating_add(1);
    match laravel::axum::body::to_bytes(http_request.into_body(), capped).await {
        Ok(bytes) => Ok(bytes.to_vec()),
        Err(_) => Err(too_large(req, capped)),
    }
}

fn too_large(req: &str, got: usize) -> Response {
    req_problem(
        413,
        "payload_too_large",
        "Payload Too Large",
        &format!("request body is {got} bytes; maximum is {ADMIN_MAX_BYTES} bytes"),
        req,
        vec![FieldError {
            field: String::new(),
            code: "payload_too_large".to_string(),
            message: format!("limit: {ADMIN_MAX_BYTES} bytes"),
        }],
    )
}

// ---------------------------------------------------------------- query

/// First value of a query parameter (percent-decoded), as axum's
/// `Query` extractor would produce for well-formed inputs.
fn query_get(request: &Request, name: &str) -> Option<String> {
    let query = request.uri().query()?;
    for pair in query.split('&') {
        let (k, v) = match pair.split_once('=') {
            Some((k, v)) => (k, v),
            None => (pair, ""),
        };
        if percent_decode(k) == name {
            return Some(percent_decode(v));
        }
    }
    None
}

fn parse_limit(raw: Option<String>, req: &str) -> Result<i64, Response> {
    let limit = match raw {
        None => 50,
        Some(s) => match s.trim().parse::<i64>() {
            Ok(v) => v,
            Err(_) => {
                return Err(invalid_payload(
                    "limit",
                    "limit must be between 1 and 200",
                    req,
                ));
            }
        },
    };
    match (1..=200).contains(&limit) {
        true => Ok(limit),
        false => Err(invalid_payload(
            "limit",
            "limit must be between 1 and 200",
            req,
        )),
    }
}

fn parse_bool(request: &Request, name: &str, req: &str) -> Result<bool, Response> {
    match query_get(request, name).as_deref() {
        None | Some("false") => Ok(false),
        Some("true") => Ok(true),
        Some(_) => Err(invalid_payload(name, "must be true or false", req)),
    }
}

fn parse_ts(
    field: &str,
    raw: Option<String>,
    req: &str,
) -> Result<Option<DateTime<Utc>>, Response> {
    match raw {
        None => Ok(None),
        Some(s) => DateTime::parse_from_rfc3339(&s)
            .map(|d| Some(d.with_timezone(&Utc)))
            .map_err(|_| invalid_payload(field, "invalid RFC 3339 timestamp", req)),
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

// ---------------------------------------------------------------- cursor helpers

fn sign_cursor(master_key: &[u8], payload: &str) -> String {
    let mac = identity::hmac_sha256(master_key, payload.as_bytes());
    let tag = hex::encode(&mac[..16.min(mac.len())]);
    format!("{}.{}", b64url_encode(payload.as_bytes()), tag)
}

fn verify_cursor(master_key: &[u8], cursor: &str) -> Option<String> {
    let (b64, tag) = cursor.split_once('.')?;
    let decoded = b64url_decode(b64)?;
    let payload = String::from_utf8(decoded).ok()?;
    let mac = identity::hmac_sha256(master_key, payload.as_bytes());
    let expected = hex::encode(&mac[..16.min(mac.len())]);
    let ok = subtle::ConstantTimeEq::ct_eq(expected.as_bytes(), tag.as_bytes()).into();
    match ok {
        true => Some(payload),
        false => None,
    }
}

// ---------------------------------------------------------------- auth

async fn auth_scope(
    request: &Request,
    scope: Scope,
    req: &str,
    state: &ServiceState,
) -> Result<Principal, Response> {
    authorize(request, scope, state)
        .await
        .map_err(|e| req_auth_problem(&e, req))
}

async fn svc_or_internal(
    state: &ServiceState,
    req: &str,
) -> Result<std::sync::Arc<Services>, Response> {
    state.get().await.map_err(|_| req_internal(req))
}

fn check_user_id(user_id: &str, req: &str) -> Result<(), Response> {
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
    Params(params): Params<UserIdParam>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    let started = std::time::Instant::now();
    let response = get_profile_inner(Params(params), request, &state).await;
    crate::metrics::observe_profile_read(started.elapsed());
    response
}

async fn get_profile_inner(
    Params(params): Params<UserIdParam>,
    request: Request,
    state: &ServiceState,
) -> Response {
    let req = request_id(&request);
    let principal = match auth_scope(&request, Scope::Read, &req, state).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_user_id(&params.user_id, &req) {
        return resp;
    }
    let include_pii = match parse_bool(&request, "include_pii", &req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if include_pii && !principal.scopes.contains(&Scope::Admin) {
        return req_problem(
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
        );
    }
    let svc = match svc_or_internal(state, &req).await {
        Ok(svc) => svc,
        Err(resp) => return resp,
    };
    let actor = actor_label(&principal);
    match identity::get_profile_view(
        &svc.pool,
        &identity_keys(&svc).await,
        &params.user_id,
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
            Response::new(Json(serde_json::json!({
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
            })))
        }
        Err(e) => map_identity_error(&e, &req),
    }
}

async fn get_profile_events(
    Params(params): Params<UserIdParam>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    let req = request_id(&request);
    if let Err(resp) = auth_scope(&request, Scope::Read, &req, &state).await {
        return resp;
    }
    if let Err(resp) = check_user_id(&params.user_id, &req) {
        return resp;
    }
    let limit = match parse_limit(query_get(&request, "limit"), &req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let type_filter = query_get(&request, "type");
    if let Some(t) = &type_filter
        && !snake_type_ok(t)
    {
        return invalid_payload("type", "invalid event type filter", &req);
    }
    let from = match parse_ts("from", query_get(&request, "from"), &req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let to = match parse_ts("to", query_get(&request, "to"), &req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let svc = match svc_or_internal(&state, &req).await {
        Ok(svc) => svc,
        Err(resp) => return resp,
    };
    let cursor_pos: Option<(DateTime<Utc>, uuid::Uuid)> = match query_get(&request, "cursor") {
        None => None,
        Some(c) => match verify_cursor(&svc.config.master_key, &c).and_then(|payload| {
            let (ts, eid) = payload.rsplit_once('|')?;
            let ts = DateTime::parse_from_rfc3339(ts).ok()?.with_timezone(&Utc);
            let eid = uuid::Uuid::parse_str(eid).ok()?;
            Some((ts, eid))
        }) {
            Some(v) => Some(v),
            None => {
                return req_problem(
                    422,
                    "invalid_cursor",
                    "Unprocessable Entity",
                    "cursor is invalid",
                    &req,
                    Vec::new(),
                );
            }
        },
    };

    let mut tx = match svc.pool.begin().await {
        Ok(t) => t,
        Err(_) => return req_internal(&req),
    };
    // Existence / erased checks share the read transaction.
    let profile = open_engage_storage::identity::get_profile(&mut tx, &params.user_id).await;
    let profile = match profile {
        Ok(Some(p)) => p,
        Ok(None) => {
            return map_identity_error(&IdentityError::ProfileNotFound, &req);
        }
        Err(_) => return req_internal(&req),
    };
    if profile.status == "erased" {
        return map_identity_error(&IdentityError::UserErased, &req);
    }
    let group = match open_engage_storage::identity::merge_group(&mut tx, &params.user_id).await {
        Ok(g) => g,
        Err(_) => return req_internal(&req),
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
        Err(_) => req_internal(&req),
        Ok(mut rows) => {
            let has_more = rows.len() as i64 > limit;
            if has_more {
                rows.truncate(limit as usize);
            }
            let next_cursor = match (has_more, rows.last()) {
                (true, Some(last)) => Some(sign_cursor(
                    &svc.config.master_key,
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
            Response::new(Json(
                serde_json::json!({"data": data, "next_cursor": next_cursor}),
            ))
        }
    }
}

async fn post_merge(state: Inject<ServiceState>, request: Request) -> Response {
    let req = request_id(&request);
    let principal = match auth_scope(&request, Scope::Admin, &req, &state).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let svc = match svc_or_internal(&state, &req).await {
        Ok(svc) => svc,
        Err(resp) => return resp,
    };
    let body = match read_body(request, &req).await {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    let value = match parse_json_body(&body, &req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let obj = match value.as_object() {
        Some(o) => o.clone(),
        None => return invalid_payload("", "body must be an object", &req),
    };
    let source = match body_str(&obj, "source_user_id") {
        Some(s) => s.to_string(),
        None => return invalid_payload("source_user_id", "required", &req),
    };
    let target = match body_str(&obj, "target_user_id") {
        Some(s) => s.to_string(),
        None => return invalid_payload("target_user_id", "required", &req),
    };
    if !valid_user_id(&source) {
        return invalid_payload("source_user_id", "invalid user_id format", &req);
    }
    if !valid_user_id(&target) {
        return invalid_payload("target_user_id", "invalid user_id format", &req);
    }
    let dry_run = obj
        .get("dry_run")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    let reason = body_str(&obj, "reason").map(str::to_string);
    if let Some(r) = &reason
        && r.chars().count() > 500
    {
        return invalid_payload("reason", "exceeds 500 characters", &req);
    }
    let actor = actor_label(&principal);
    match identity::merge_api(
        &svc.pool,
        &source,
        &target,
        dry_run,
        Some(&actor),
        reason.as_deref(),
    )
    .await
    {
        Ok(out) => Response::new(Json(serde_json::json!({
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
        }))),
        Err(e) => map_identity_error(&e, &req),
    }
}

async fn post_unmerge(
    Params(params): Params<MergeIdParam>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    let req = request_id(&request);
    let principal = match auth_scope(&request, Scope::Admin, &req, &state).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let merge_id = match uuid::Uuid::parse_str(&params.merge_id) {
        Ok(u) => u,
        Err(_) => {
            return req_problem(
                404,
                "merge_not_found",
                "Not Found",
                "merge not found",
                &req,
                Vec::new(),
            );
        }
    };
    let svc = match svc_or_internal(&state, &req).await {
        Ok(svc) => svc,
        Err(resp) => return resp,
    };
    let body = match read_body(request, &req).await {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    let value = match parse_json_body(&body, &req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let reason = value
        .as_object()
        .and_then(|o| body_str(o, "reason"))
        .map(str::to_string);
    if let Some(r) = &reason
        && r.chars().count() > 500
    {
        return invalid_payload("reason", "exceeds 500 characters", &req);
    }
    let actor = actor_label(&principal);
    match identity::unmerge_api(&svc.pool, merge_id, Some(&actor), reason.as_deref()).await {
        Ok(out) => Response::new(Json(serde_json::json!({
            "merge_id": out.merge_id.to_string(),
            "unmerge_id": out.unmerge_id.to_string(),
            "unmerged": true,
            "action": "unmerge",
            "source_user_id": out.source_user_id,
            "target_user_id": out.target_user_id,
            "surviving_user_id": out.target_user_id,
            "restored_user_id": out.source_user_id,
            "unmerged_at": fmt_ts(out.unmerged_at),
        }))),
        Err(e) => map_identity_error(&e, &req),
    }
}

async fn post_suppress(
    Params(params): Params<UserIdParam>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    let req = request_id(&request);
    let principal = match auth_scope(&request, Scope::Admin, &req, &state).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_user_id(&params.user_id, &req) {
        return resp;
    }
    let svc = match svc_or_internal(&state, &req).await {
        Ok(svc) => svc,
        Err(resp) => return resp,
    };
    let body = match read_body(request, &req).await {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    let value = match parse_json_body(&body, &req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let obj = match value.as_object() {
        Some(o) => o.clone(),
        None => return invalid_payload("", "body must be an object", &req),
    };
    let reason = match body_str(&obj, "reason") {
        Some(r) => r.to_string(),
        None => return invalid_payload("reason", "required", &req),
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
                return invalid_payload("expires_at", "invalid RFC 3339 timestamp", &req);
            }
        },
        Some(_) => {
            return invalid_payload("expires_at", "must be a timestamp string", &req);
        }
    };
    let actor = actor_label(&principal);
    match identity::suppress_profile(
        &svc.pool,
        &identity_keys(&svc).await,
        &params.user_id,
        channel.as_deref(),
        &reason,
        expires_at,
        cancel,
        Some(&actor),
    )
    .await
    {
        Ok(out) => Response::new(Json(serde_json::json!({
            "user_id": out.user_id,
            "suppressed": true,
            "channel": out.channel,
            "reason": out.reason,
            "suppressed_at": fmt_ts(out.suppressed_at),
            "expires_at": out.expires_at.map(fmt_ts),
            "cancelled_open_runs": out.cancelled_open_runs,
        }))),
        Err(e) => map_identity_error(&e, &req),
    }
}

/// Validated consent fields shared by the internal-ID endpoint and the
/// trusted-backend external-ID bridge (`external_consent` child module).
struct ConsentBody {
    channel: String,
    purpose: String,
    status: String,
    source: String,
    occurred_at: DateTime<Utc>,
    evidence: Value,
}

fn parse_consent_body(
    obj: &serde_json::Map<String, Value>,
    req: &str,
) -> Result<ConsentBody, Response> {
    let channel = match body_str(obj, "channel") {
        Some(s) => s.to_string(),
        None => return Err(invalid_payload("channel", "required", req)),
    };
    let purpose = match body_str(obj, "purpose") {
        Some(s) => s.to_string(),
        None => return Err(invalid_payload("purpose", "required", req)),
    };
    let status = match body_str(obj, "status") {
        Some(s) => s.to_string(),
        None => return Err(invalid_payload("status", "required", req)),
    };
    let source = body_str(obj, "source").unwrap_or("api").to_string();
    let occurred_at: DateTime<Utc> = match obj.get("occurred_at") {
        None | Some(serde_json::Value::Null) => Utc::now(),
        Some(serde_json::Value::String(s)) => match DateTime::parse_from_rfc3339(s) {
            Ok(d) => d.with_timezone(&Utc),
            Err(_) => {
                return Err(invalid_payload(
                    "occurred_at",
                    "invalid RFC 3339 timestamp",
                    req,
                ));
            }
        },
        Some(_) => {
            return Err(invalid_payload(
                "occurred_at",
                "must be a timestamp string",
                req,
            ));
        }
    };
    if occurred_at
        > Utc::now() + chrono::Duration::seconds(open_engage_engine::ingestion::FUTURE_SKEW_SECONDS)
    {
        return Err(invalid_payload(
            "occurred_at",
            "timestamp too far in the future",
            req,
        ));
    }
    let evidence = obj
        .get("evidence")
        .cloned()
        .unwrap_or_else(|| serde_json::json!({}));
    Ok(ConsentBody {
        channel,
        purpose,
        status,
        source,
        occurred_at,
        evidence,
    })
}

async fn post_consent(
    Params(params): Params<UserIdParam>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    let req = request_id(&request);
    let principal = match auth_scope(&request, Scope::Admin, &req, &state).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_user_id(&params.user_id, &req) {
        return resp;
    }
    let svc = match svc_or_internal(&state, &req).await {
        Ok(svc) => svc,
        Err(resp) => return resp,
    };
    let body = match read_body(request, &req).await {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    let value = match parse_json_body(&body, &req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let obj = match value.as_object() {
        Some(o) => o.clone(),
        None => return invalid_payload("", "body must be an object", &req),
    };
    let consent = match parse_consent_body(&obj, &req) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    let actor = actor_label(&principal);
    match identity::record_consent(
        &svc.pool,
        &params.user_id,
        &consent.channel,
        &consent.purpose,
        &consent.status,
        &consent.source,
        consent.occurred_at,
        Some(&actor),
        &consent.evidence,
    )
    .await
    {
        Ok(row) => Response::new(Json(serde_json::json!({
            "consent_id": row.consent_id.to_string(),
            "user_id": row.user_id,
            "channel": row.channel,
            "purpose": row.purpose,
            "status": row.status,
            "source": row.source,
            "occurred_at": fmt_ts(row.occurred_at),
            "recorded_at": fmt_ts(row.recorded_at),
        })))
        .with_status(201),
        Err(e) => map_identity_error(&e, &req),
    }
}

async fn get_consents(
    Params(params): Params<UserIdParam>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    let req = request_id(&request);
    if let Err(resp) = auth_scope(&request, Scope::Read, &req, &state).await {
        return resp;
    }
    if let Err(resp) = check_user_id(&params.user_id, &req) {
        return resp;
    }
    let limit = match parse_limit(query_get(&request, "limit"), &req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let svc = match svc_or_internal(&state, &req).await {
        Ok(svc) => svc,
        Err(resp) => return resp,
    };
    let offset: i64 = match query_get(&request, "cursor") {
        None => 0,
        Some(c) => match verify_cursor(&svc.config.master_key, &c)
            .and_then(|p| p.strip_prefix("off:").and_then(|n| n.parse::<i64>().ok()))
        {
            Some(v) => v,
            None => {
                return req_problem(
                    422,
                    "invalid_cursor",
                    "Unprocessable Entity",
                    "cursor is invalid",
                    &req,
                    Vec::new(),
                );
            }
        },
    };
    let history = match parse_bool(&request, "history", &req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    match identity::list_consents_api(&svc.pool, &params.user_id, history, limit + 1, offset).await
    {
        Ok(mut rows) => {
            let has_more = rows.len() as i64 > limit;
            if has_more {
                rows.truncate(limit as usize);
            }
            let next_cursor = match has_more {
                true => Some(sign_cursor(
                    &svc.config.master_key,
                    &format!("off:{}", offset + limit),
                )),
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
            Response::new(Json(
                serde_json::json!({"data": data, "next_cursor": next_cursor}),
            ))
        }
        Err(e) => map_identity_error(&e, &req),
    }
}

fn validate_tag(raw: &str, req: &str) -> Result<String, Response> {
    let tag = raw.trim();
    let valid = (1..=64).contains(&tag.chars().count())
        && tag
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, ' ' | '_' | '-' | '.' | ':' | '/'));
    if !valid {
        return Err(invalid_payload(
            "tags",
            "tags must be 1-64 characters using letters, digits, space, _ - . : /",
            req,
        ));
    }
    Ok(tag.to_string())
}

async fn post_tags(
    Params(params): Params<UserIdParam>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    let req = request_id(&request);
    let principal = match auth_scope(&request, Scope::Admin, &req, &state).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_user_id(&params.user_id, &req) {
        return resp;
    }
    let svc = match svc_or_internal(&state, &req).await {
        Ok(svc) => svc,
        Err(resp) => return resp,
    };
    let body = match read_body(request, &req).await {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    let value = match parse_json_body(&body, &req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let obj = match value.as_object() {
        Some(o) => o,
        None => return invalid_payload("", "body must be an object", &req),
    };
    if let Some(key) = obj
        .keys()
        .find(|key| !matches!(key.as_str(), "tag" | "tags"))
    {
        return invalid_payload(key, "unknown field", &req);
    }
    let raw_tags: Vec<String> = match (obj.get("tag"), obj.get("tags")) {
        (Some(Value::String(tag)), None) => vec![tag.clone()],
        (None, Some(Value::Array(items))) if !items.is_empty() && items.len() <= 50 => {
            match items
                .iter()
                .map(|item| item.as_str().map(str::to_string))
                .collect::<Option<Vec<_>>>()
            {
                Some(tags) => tags,
                None => return invalid_payload("tags", "tags must be strings", &req),
            }
        }
        _ => {
            return invalid_payload("tags", "provide tag (string) or tags (1-50 strings)", &req);
        }
    };
    let mut tags: Vec<String> = Vec::new();
    for raw in raw_tags {
        let tag = match validate_tag(&raw, &req) {
            Ok(tag) => tag,
            Err(resp) => return resp,
        };
        if !tags.contains(&tag) {
            tags.push(tag);
        }
    }
    if tags.len() > 50 {
        return invalid_payload("tags", "at most 50 tags per request", &req);
    }
    match identity::add_tags(&svc.pool, &params.user_id, &tags, &actor_label(&principal)).await {
        Ok(merged) => Response::new(Json(serde_json::json!({
            "user_id": params.user_id,
            "added": tags,
            "tags": merged,
        }))),
        Err(e) => map_identity_error(&e, &req),
    }
}

pub fn register(route: &mut Router) {
    route.post("/profiles/merge", post_merge);
    route.post("/profiles/merges/{merge_id}/unmerge", post_unmerge);
    route.get("/profiles/{user_id}", get_profile);
    route.get("/profiles/{user_id}/events", get_profile_events);
    route.post("/profiles/{user_id}/suppress", post_suppress);
    route.get("/profiles/{user_id}/consents", get_consents);
    route.post("/profiles/{user_id}/consents", post_consent);
    external_consent::register(route);
    route.post("/profiles/{user_id}/tags", post_tags);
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

    #[test]
    fn b64url_matches_rfc4648_vectors() {
        assert_eq!(b64url_encode(b""), "");
        assert_eq!(b64url_encode(b"f"), "Zg");
        assert_eq!(b64url_encode(b"fo"), "Zm8");
        assert_eq!(b64url_encode(b"foo"), "Zm9v");
        assert_eq!(b64url_encode(b"foobar"), "Zm9vYmFy");
        assert_eq!(b64url_encode(&[0xff]), "_w");
        assert_eq!(
            b64url_decode("Zm9vYmFy").as_deref(),
            Some(b"foobar".as_slice())
        );
        assert_eq!(b64url_decode("_w"), Some(vec![0xff]));
        assert_eq!(b64url_decode("Zg"), Some(vec![b'f']));
        assert_eq!(b64url_decode("Z"), None);
        assert_eq!(b64url_decode("Zm9v!"), None);
    }

    #[test]
    fn cursor_round_trip() {
        let key = vec![7u8; 32];
        let cursor = sign_cursor(&key, "off:50");
        assert_eq!(verify_cursor(&key, &cursor).as_deref(), Some("off:50"));
        assert_eq!(verify_cursor(&[9u8; 32], &cursor), None);
        assert_eq!(verify_cursor(&key, "garbage.cursor"), None);
    }
}
