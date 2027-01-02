//! X2/X3 API paths: device registration, in-app message consumption and
//! consent-aware engagement telemetry.

// Keep the same by-value ProblemDetails interface as the other HTTP adapters.
#![allow(clippy::result_large_err)]

use crate::services::ServiceState;
use chrono::{DateTime, Utc};
use laravel::container::Inject;
use laravel::prelude::*;
use open_engage_domain::Scope;
use open_engage_engine::delivery as deng;
use open_engage_engine::workflows as wf;
use open_engage_storage::delivery as dstore;
use open_engage_storage::identity as idstore;
use open_engage_storage::workflows as wstore;
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

use super::common::{
    ApiResult, auth_problem, authorize_scope, body_bytes, field_error, fmt_ts, json_resp,
    parse_json_body, pd_internal, pd_invalid_payload, pd_problem, query_map, query_param, respond,
    svc_or_internal,
};
use crate::http::auth::authorize;

fn require_user_id(value: Option<&str>) -> ApiResult<String> {
    let user_id = value.unwrap_or("").trim();
    if !(4..=128).contains(&user_id.len()) {
        return Err(pd_invalid_payload(vec![field_error(
            "user_id",
            "invalid_payload",
            "user_id is required.",
        )]));
    }
    Ok(user_id.to_string())
}

fn require_in_app_status(value: Option<&str>) -> ApiResult<&str> {
    match value.unwrap_or("read") {
        status @ ("read" | "dismissed") => Ok(status),
        _ => Err(pd_invalid_payload(vec![field_error(
            "status",
            "invalid_payload",
            "status must be 'read' or 'dismissed'.",
        )])),
    }
}

async fn api_devices(state: Inject<ServiceState>, request: Request) -> Response {
    respond(async move {
        let _principal = match authorize_scope(&request, Scope::IngestWrite, &state).await {
            Ok(p) => p,
            Err(resp) => return Ok(resp),
        };
        let svc = match svc_or_internal(&state).await {
            Ok(s) => s,
            Err(resp) => return Ok(resp),
        };
        let body = parse_json_body(body_bytes(&request))?;
        let object = body.as_object().ok_or_else(|| {
            pd_invalid_payload(vec![field_error(
                "",
                "invalid_payload",
                "Body must be an object.",
            )])
        })?;
        let user_id = require_user_id(object.get("user_id").and_then(Value::as_str))?;
        let token = object
            .get("token")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| value.len() >= 8 && value.len() <= 4096)
            .ok_or_else(|| {
                pd_invalid_payload(vec![field_error(
                    "token",
                    "invalid_payload",
                    "token is required (8-4096 chars).",
                )])
            })?;
        let platform = object
            .get("platform")
            .and_then(Value::as_str)
            .filter(|value| matches!(*value, "ios" | "android" | "web" | "unknown"))
            .unwrap_or("unknown");
        let provider = object
            .get("provider")
            .and_then(Value::as_str)
            .filter(|value| matches!(*value, "apns" | "fcm" | "web_push"));
        let locale = object.get("locale").and_then(Value::as_str);
        let mut conn = svc.pool.acquire().await.map_err(|_| pd_internal())?;
        if idstore::get_profile(&mut conn, &user_id)
            .await
            .map_err(|_| pd_internal())?
            .is_none()
        {
            return Err(pd_problem(
                404,
                "profile_not_found",
                "Not found",
                "Profile not found.",
            ));
        }
        drop(conn);
        let hash = wf::device_token_hash(token);
        let encrypted = deng::encrypt_secret(&svc.config.master_key, token);
        let device_id = wstore::register_device(
            &svc.pool,
            &user_id,
            &hash,
            &wf::token_prefix(token),
            platform,
            provider,
            locale,
            encrypted.as_ref().map(|(ct, _)| ct.as_slice()),
            encrypted.as_ref().map(|(_, nonce)| nonce.as_slice()),
        )
        .await
        .map_err(|_| pd_internal())?;
        Ok(json_resp(
            json!({
                "device_id": device_id.to_string(),
                "user_id": user_id,
                "platform": platform,
                "provider": provider,
                "status": "active",
                "token_prefix": wf::token_prefix(token),
                "token_redacted": format!("{}••••", wf::token_prefix(token)),
            }),
            201,
        ))
    })
    .await
}

async fn api_device_delete(
    Params(path): Params<DevicePath>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    respond(async move {
        let _principal = match authorize_scope(&request, Scope::IngestWrite, &state).await {
            Ok(p) => p,
            Err(resp) => return Ok(resp),
        };
        let svc = match svc_or_internal(&state).await {
            Ok(s) => s,
            Err(resp) => return Ok(resp),
        };
        let id = Uuid::parse_str(path.device_id.trim())
            .map_err(|_| pd_problem(404, "device_not_found", "Not found", "Device not found."))?;
        let body = parse_json_body(body_bytes(&request)).unwrap_or_else(|_| json!({}));
        let user_id = body.get("user_id").and_then(Value::as_str);
        let invalidated = wstore::invalidate_device(&svc.pool, user_id, id, "api_unregister")
            .await
            .map_err(|_| pd_internal())?;
        Ok(json_resp(
            json!({"device_id": id.to_string(), "invalidated": invalidated}),
            200,
        ))
    })
    .await
}

#[derive(Deserialize)]
struct DevicePath {
    device_id: String,
}

async fn api_devices_unregister(state: Inject<ServiceState>, request: Request) -> Response {
    respond(async move {
        let _principal = match authorize_scope(&request, Scope::IngestWrite, &state).await {
            Ok(p) => p,
            Err(resp) => return Ok(resp),
        };
        let svc = match svc_or_internal(&state).await {
            Ok(s) => s,
            Err(resp) => return Ok(resp),
        };
        let body = parse_json_body(body_bytes(&request))?;
        let object = body.as_object().ok_or_else(|| {
            pd_invalid_payload(vec![field_error(
                "",
                "invalid_payload",
                "Body must be an object.",
            )])
        })?;
        let user_id = require_user_id(object.get("user_id").and_then(Value::as_str))?;
        let token = object.get("token").and_then(Value::as_str).ok_or_else(|| {
            pd_invalid_payload(vec![field_error(
                "token",
                "invalid_payload",
                "token is required.",
            )])
        })?;
        let hash = wf::device_token_hash(token);
        let invalidated =
            wstore::invalidate_device_by_token(&svc.pool, &user_id, &hash, "sdk_unregister")
                .await
                .map_err(|_| pd_internal())?;
        Ok(json_resp(json!({"invalidated": invalidated}), 200))
    })
    .await
}

async fn authorize_sdk(
    request: &Request,
    state: &ServiceState,
) -> Result<crate::http::auth::Principal, Response> {
    match authorize(request, Scope::Read, state).await {
        Ok(principal) => Ok(principal),
        Err(_) => authorize(request, Scope::IngestWrite, state)
            .await
            .map_err(auth_problem),
    }
}

async fn api_in_app_list(state: Inject<ServiceState>, request: Request) -> Response {
    respond(async move {
        let _principal = match authorize_sdk(&request, &state).await {
            Ok(p) => p,
            Err(resp) => return Ok(resp),
        };
        let svc = match svc_or_internal(&state).await {
            Ok(s) => s,
            Err(resp) => return Ok(resp),
        };
        let query = query_map(&request);
        let user_id_raw = query
            .get("user_id")
            .cloned()
            .or_else(|| query_param(&request, "user_id"));
        let user_id = require_user_id(user_id_raw.as_deref())?;
        let limit = query
            .get("limit")
            .and_then(|value| value.parse::<i64>().ok())
            .unwrap_or(50)
            .clamp(1, 100);
        let messages = wstore::list_in_app_messages(&svc.pool, &user_id, limit)
            .await
            .map_err(|_| pd_internal())?;
        Ok(json_resp(json!({"data": messages}), 200))
    })
    .await
}

async fn api_in_app_status(
    Params(path): Params<InAppPath>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    respond(async move {
        let _principal = match authorize_sdk(&request, &state).await {
            Ok(p) => p,
            Err(resp) => return Ok(resp),
        };
        let svc = match svc_or_internal(&state).await {
            Ok(s) => s,
            Err(resp) => return Ok(resp),
        };
        let body = parse_json_body(body_bytes(&request))?;
        let user_id = require_user_id(body.get("user_id").and_then(Value::as_str))?;
        let status = require_in_app_status(body.get("status").and_then(Value::as_str))?;
        let updated = wstore::mark_in_app_status(&svc.pool, &user_id, &path.message_id, status)
            .await
            .map_err(|_| pd_internal())?;
        if !updated {
            return Err(pd_problem(
                404,
                "message_not_found",
                "Not found",
                "In-app message not found.",
            ));
        }
        Ok(json_resp(
            json!({"message_id": path.message_id, "status": status}),
            200,
        ))
    })
    .await
}

#[derive(Deserialize)]
struct InAppPath {
    message_id: String,
}

async fn api_engagement(state: Inject<ServiceState>, request: Request) -> Response {
    respond(async move {
        let _principal = match authorize_scope(&request, Scope::IngestWrite, &state).await {
            Ok(p) => p,
            Err(resp) => return Ok(resp),
        };
        let svc = match svc_or_internal(&state).await {
            Ok(s) => s,
            Err(resp) => return Ok(resp),
        };
        let body = parse_json_body(body_bytes(&request))?;
        let object = body.as_object().ok_or_else(|| {
            pd_invalid_payload(vec![field_error(
                "",
                "invalid_payload",
                "Body must be an object.",
            )])
        })?;
        let event_type = object
            .get("event_type")
            .and_then(Value::as_str)
            .filter(|value| {
                matches!(
                    *value,
                    "delivered" | "opened" | "clicked" | "tapped" | "converted"
                )
            })
            .ok_or_else(|| {
                pd_invalid_payload(vec![field_error(
                    "event_type",
                    "invalid_payload",
                    "event_type must be delivered, opened, clicked, tapped or converted.",
                )])
            })?;
        let user_id = require_user_id(object.get("user_id").and_then(Value::as_str))?;
        let message_id = object.get("message_id").and_then(Value::as_str);
        let occurred_at: DateTime<Utc> = match object.get("occurred_at").and_then(Value::as_str) {
            Some(raw) => DateTime::parse_from_rfc3339(raw)
                .map(|value| value.with_timezone(&Utc))
                .map_err(|_| {
                    pd_invalid_payload(vec![field_error(
                        "occurred_at",
                        "invalid_payload",
                        "occurred_at must be RFC 3339.",
                    )])
                })?,
            None => Utc::now(),
        };
        let channel = object
            .get("channel")
            .and_then(Value::as_str)
            .unwrap_or("email")
            .to_string();
        let metadata = object.get("metadata").cloned().unwrap_or_else(|| json!({}));
        let supplied_key = object.get("dedupe_key").and_then(Value::as_str);
        let dedupe = wf::engagement_dedupe_key(
            event_type,
            message_id,
            &user_id,
            &occurred_at.to_rfc3339(),
            supplied_key,
        );
        // Consent + retention policy: marketing consent revoked/denied suppresses
        // telemetry writes for this user/channel; retention bounds expires_at.
        let mut conn = svc.pool.acquire().await.map_err(|_| pd_internal())?;
        let consent = dstore::latest_consent(&mut *conn, &user_id, &channel, "marketing")
            .await
            .map_err(|_| pd_internal())?;
        drop(conn);
        if matches!(consent.as_deref(), Some("denied") | Some("revoked")) {
            return Ok(json_resp(
                json!({"accepted": false, "reason": "consent_not_granted"}),
                202,
            ));
        }
        let retention_days = open_engage_engine::ingestion::event_retention_days(&svc.pool)
            .await
            .map_err(|error| {
                tracing::error!(%error, "raw event retention policy read failed");
                pd_internal()
            })?;
        let inserted = wstore::insert_engagement_event(
            &svc.pool,
            event_type,
            message_id,
            &user_id,
            &channel,
            occurred_at,
            &dedupe,
            &metadata,
            retention_days,
        )
        .await
        .map_err(|_| pd_internal())?;
        if inserted && let Some(message_id) = message_id {
            let _ = wstore::record_engagement_timestamps(
                &svc.pool,
                message_id,
                event_type,
                occurred_at,
            )
            .await;
        }
        Ok(json_resp(
            json!({
                "accepted": inserted,
                "duplicate": !inserted,
                "event_type": event_type,
                "dedupe_key": dedupe,
                "occurred_at": fmt_ts(occurred_at),
                "retention_days": retention_days,
            }),
            202,
        ))
    })
    .await
}

async fn api_engagement_summary(state: Inject<ServiceState>, request: Request) -> Response {
    respond(async move {
        let _principal = match authorize_sdk(&request, &state).await {
            Ok(p) => p,
            Err(resp) => return Ok(resp),
        };
        let svc = match svc_or_internal(&state).await {
            Ok(s) => s,
            Err(resp) => return Ok(resp),
        };
        let days = query_param(&request, "days")
            .and_then(|value| value.parse::<i64>().ok())
            .unwrap_or(30)
            .clamp(1, 365);
        let since = Utc::now() - chrono::Duration::days(days);
        let rows = wstore::engagement_counts(&svc.pool, since)
            .await
            .map_err(|_| pd_internal())?;
        Ok(json_resp(
            json!({"since": fmt_ts(since), "counts": rows}),
            200,
        ))
    })
    .await
}

pub fn register(route: &mut Router) {
    route.post("/devices", api_devices);
    route.delete("/devices/{device_id}", api_device_delete);
    route.post("/devices/unregister", api_devices_unregister);
    route.get("/in-app/messages", api_in_app_list);
    route.post("/in-app/messages/{message_id}/read", api_in_app_status);
    route.post("/engagement", api_engagement);
    route.get("/engagement/summary", api_engagement_summary);
}

#[cfg(test)]
mod tests {
    use super::require_in_app_status;

    #[test]
    fn in_app_status_defaults_and_rejects_unknown_values_as_validation_errors() {
        assert_eq!(require_in_app_status(None).ok(), Some("read"));
        assert_eq!(require_in_app_status(Some("read")).ok(), Some("read"));
        assert_eq!(
            require_in_app_status(Some("dismissed")).ok(),
            Some("dismissed")
        );

        let result = require_in_app_status(Some("nonsense"));
        assert!(result.is_err());
        if let Err(error) = result {
            assert_eq!(error.status, 422);
            assert_eq!(error.errors[0].field, "status");
            assert_eq!(
                error.errors[0].message,
                "status must be 'read' or 'dismissed'."
            );
        }
    }
}
