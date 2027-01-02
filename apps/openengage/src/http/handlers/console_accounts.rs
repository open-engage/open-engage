//! Owner-only console JSON endpoints for team and API-key management.
//!
//! Everything the `openengage user` / `openengage api-key` / `openengage audit`
//! CLI commands can do is available here behind an active owner console
//! session plus CSRF (04 §2.1–2.3). These routes live under `/console/*` and
//! are deliberately not part of the `/v1` API surface, so API keys cannot
//! manage accounts or keys.

// Keep the same by-value ProblemDetails interface as the other HTTP adapters.
#![allow(clippy::result_large_err)]

use laravel::container::Inject;
use laravel::prelude::*;
use open_engage_contracts::{ProblemDetails, codes};
use open_engage_domain::{ChannelKind, Role, Scope};
use open_engage_engine::EngineError;
use open_engage_engine::accounts::{self, API_KEY_MAX_TTL_DAYS, ROTATE_GRACE_MAX_HOURS};
use open_engage_engine::security as sec;
use open_engage_engine::workflows as wf;
use open_engage_storage::accounts as acctstore;
use open_engage_storage::security as secstore;
use open_engage_storage::workflows as wstore;
use serde::Deserialize;
use serde_json::{Value, json};
use subtle::ConstantTimeEq;
use uuid::Uuid;

use super::common::{
    ApiResult, body_bytes, field_error, fmt_ts, json_resp, parse_json_body, pd_internal,
    pd_invalid_payload, pd_problem, reject_unknown, respond, session_cookie,
};
use crate::services::{ServiceState, Services};

#[derive(Deserialize)]
struct ApiKeyPath {
    api_key_id: String,
}

#[derive(Deserialize)]
struct UserPath {
    user_id: String,
}

#[derive(Debug, PartialEq)]
struct CreateKeyBody {
    name: String,
    scopes: Vec<String>,
    expires_in_days: Option<i64>,
    creator_user_id: Option<Uuid>,
}

#[derive(Debug, PartialEq)]
struct CreateUserBody {
    email: String,
    display_name: Option<String>,
    role: String,
    password: String,
}

struct OwnerSession {
    user_id: Uuid,
    actor: String,
}

fn invalid_field(field: &str, message: &str) -> ProblemDetails {
    pd_invalid_payload(vec![field_error(field, codes::INVALID_PAYLOAD, message)])
}

fn parse_scopes(value: &Value) -> ApiResult<Vec<String>> {
    let items = value
        .as_array()
        .ok_or_else(|| invalid_field("scopes", "Scopes must be an array of scope strings."))?;
    if items.is_empty() {
        return Err(invalid_field("scopes", "Select at least one scope."));
    }
    let mut scopes: Vec<String> = Vec::new();
    for item in items {
        let raw = item
            .as_str()
            .ok_or_else(|| invalid_field("scopes", "Scopes must be strings."))?;
        let scope = Scope::parse(raw.trim())
            .ok_or_else(|| invalid_field("scopes", &format!("Unknown scope '{}'.", raw.trim())))?;
        let name = scope.as_str().to_string();
        if !scopes.contains(&name) {
            scopes.push(name);
        }
    }
    Ok(scopes)
}

fn parse_create_key_body(value: &Value) -> ApiResult<CreateKeyBody> {
    reject_unknown(
        value,
        &["name", "scopes", "expires_in_days", "creator_user_id"],
    )?;
    let object = value
        .as_object()
        .ok_or_else(|| invalid_field("", "Request body must be a JSON object."))?;
    let name = object
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .ok_or_else(|| invalid_field("name", "Name is required."))?;
    if name.chars().count() > 200 {
        return Err(invalid_field(
            "name",
            "Name must be at most 200 characters.",
        ));
    }
    let scopes_value = object
        .get("scopes")
        .ok_or_else(|| invalid_field("scopes", "Select at least one scope."))?;
    let scopes = parse_scopes(scopes_value)?;
    let expires_in_days = match object.get("expires_in_days") {
        None | Some(Value::Null) => None,
        Some(Value::Number(number)) => {
            let days = number
                .as_i64()
                .filter(|days| (1..=API_KEY_MAX_TTL_DAYS).contains(days))
                .ok_or_else(|| {
                    invalid_field(
                        "expires_in_days",
                        &format!("Expiry must be between 1 and {API_KEY_MAX_TTL_DAYS} days."),
                    )
                })?;
            Some(days)
        }
        Some(_) => {
            return Err(invalid_field(
                "expires_in_days",
                &format!("Expiry must be a whole number of days (1–{API_KEY_MAX_TTL_DAYS})."),
            ));
        }
    };
    let creator_user_id =
        match object.get("creator_user_id") {
            None | Some(Value::Null) => None,
            Some(Value::String(raw)) => Some(Uuid::parse_str(raw.trim()).map_err(|_| {
                invalid_field("creator_user_id", "Key owner must be a valid user id.")
            })?),
            Some(_) => {
                return Err(invalid_field(
                    "creator_user_id",
                    "Key owner must be a valid user id.",
                ));
            }
        };
    Ok(CreateKeyBody {
        name: name.to_string(),
        scopes,
        expires_in_days,
        creator_user_id,
    })
}

fn parse_rotate_body(value: &Value) -> ApiResult<Option<i64>> {
    reject_unknown(value, &["grace_hours"])?;
    let object = value
        .as_object()
        .ok_or_else(|| invalid_field("", "Request body must be a JSON object."))?;
    match object.get("grace_hours") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(number)) => {
            let hours = number
                .as_i64()
                .filter(|hours| (1..=ROTATE_GRACE_MAX_HOURS).contains(hours))
                .ok_or_else(|| {
                    invalid_field(
                        "grace_hours",
                        &format!(
                            "Grace period must be between 1 and {ROTATE_GRACE_MAX_HOURS} hours."
                        ),
                    )
                })?;
            Ok(Some(hours))
        }
        Some(_) => Err(invalid_field(
            "grace_hours",
            &format!("Grace period must be a whole number of hours (1–{ROTATE_GRACE_MAX_HOURS})."),
        )),
    }
}

fn parse_create_user_body(value: &Value) -> ApiResult<CreateUserBody> {
    reject_unknown(value, &["email", "display_name", "role", "password"])?;
    let object = value
        .as_object()
        .ok_or_else(|| invalid_field("", "Request body must be a JSON object."))?;
    let email = object
        .get("email")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|email| !email.is_empty())
        .ok_or_else(|| invalid_field("email", "Email is required."))?;
    if email.len() > 320 {
        return Err(invalid_field(
            "email",
            "Email must be at most 320 characters.",
        ));
    }
    let display_name = match object.get("display_name") {
        None | Some(Value::Null) => None,
        Some(Value::String(raw)) => Some(raw.trim().to_string()).filter(|name| !name.is_empty()),
        Some(_) => {
            return Err(invalid_field(
                "display_name",
                "Display name must be a string.",
            ));
        }
    };
    if display_name
        .as_ref()
        .is_some_and(|name| name.chars().count() > 200)
    {
        return Err(invalid_field(
            "display_name",
            "Display name must be at most 200 characters.",
        ));
    }
    let role_raw = object
        .get("role")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid_field("role", "Role is required."))?;
    let role = Role::parse(role_raw.trim()).ok_or_else(|| {
        invalid_field(
            "role",
            "Role must be one of: owner, admin, growth, analyst, member.",
        )
    })?;
    let password = object
        .get("password")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid_field("password", "Password is required."))?;
    if password.chars().count() < 12 {
        return Err(invalid_field(
            "password",
            "Password must be at least 12 characters.",
        ));
    }
    Ok(CreateUserBody {
        email: email.to_string(),
        display_name,
        role: role.as_str().to_string(),
        password: password.to_string(),
    })
}

fn parse_set_role_body(value: &Value) -> ApiResult<String> {
    reject_unknown(value, &["role"])?;
    let object = value
        .as_object()
        .ok_or_else(|| invalid_field("", "Request body must be a JSON object."))?;
    let raw = object
        .get("role")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid_field("role", "Role is required."))?;
    let role = Role::parse(raw.trim()).ok_or_else(|| {
        invalid_field(
            "role",
            "Role must be one of: owner, admin, growth, analyst, member.",
        )
    })?;
    Ok(role.as_str().to_string())
}

fn parse_empty_object(value: &Value) -> ApiResult<()> {
    reject_unknown(value, &[])?;
    Ok(())
}

fn parse_uuid_param(raw: &str, not_found_code: &str, detail: &str) -> ApiResult<Uuid> {
    Uuid::parse_str(raw.trim()).map_err(|_| pd_problem(404, not_found_code, "Not found", detail))
}

fn map_engine_error(error: EngineError) -> ProblemDetails {
    match error {
        EngineError::InvalidInput(detail) => {
            pd_problem(422, codes::INVALID_PAYLOAD, "Invalid payload", &detail)
        }
        EngineError::NotFound(code) if code == "user_not_found" => {
            pd_problem(404, "user_not_found", "Not found", "User not found.")
        }
        EngineError::NotFound(code) if code == "api_key_not_found" => {
            pd_problem(404, "api_key_not_found", "Not found", "API key not found.")
        }
        EngineError::NotFound(code) if code == "creator_not_found" => {
            pd_invalid_payload(vec![field_error(
                "creator_user_id",
                codes::INVALID_PAYLOAD,
                "Key owner was not found.",
            )])
        }
        EngineError::NotFound(_) => {
            pd_problem(404, "not_found", "Not found", "Resource not found.")
        }
        EngineError::Conflict(code) if code == "last_owner" => pd_problem(
            409,
            "last_owner",
            "Conflict",
            "The last owner cannot be demoted or disabled.",
        ),
        EngineError::Conflict(code) if code == "email_exists" => pd_problem(
            409,
            "email_exists",
            "Conflict",
            "A user with this email already exists.",
        )
        .with_errors(vec![field_error(
            "email",
            "email_exists",
            "Email is already registered.",
        )]),
        EngineError::Conflict(code) if code == "api_key_revoked" => pd_problem(
            409,
            "api_key_revoked",
            "Conflict",
            "Revoked API keys cannot be rotated.",
        ),
        EngineError::Conflict(_) => pd_problem(
            409,
            "conflict",
            "Conflict",
            "The request conflicts with the current state.",
        ),
        EngineError::Storage(_)
        | EngineError::Runtime(_)
        | EngineError::Database(_)
        | EngineError::Io(_)
        | EngineError::Internal(_)
        | EngineError::Compaction(_)
        | EngineError::Backfill(_)
        | EngineError::Lifecycle(_)
        | EngineError::Projection(_)
        | EngineError::Retention(_) => {
            tracing::error!(%error, "console account operation failed");
            pd_internal()
        }
    }
}

async fn require_owner(request: &Request, svc: &Services) -> ApiResult<OwnerSession> {
    let cookie = session_cookie(request).ok_or_else(|| {
        pd_problem(
            401,
            codes::UNAUTHORIZED,
            "Unauthorized",
            "No console session.",
        )
    })?;
    let session = sec::verify_session(&svc.config, &cookie).ok_or_else(|| {
        pd_problem(
            401,
            codes::UNAUTHORIZED,
            "Unauthorized",
            "Invalid console session.",
        )
    })?;
    let user = secstore::find_console_user(&svc.pool, session.user_id)
        .await
        .map_err(|_| pd_internal())?
        .ok_or_else(|| {
            pd_problem(
                401,
                codes::UNAUTHORIZED,
                "Unauthorized",
                "Invalid console session.",
            )
        })?;
    if user.status != "active" {
        return Err(pd_problem(
            401,
            codes::UNAUTHORIZED,
            "Unauthorized",
            "Invalid console session.",
        ));
    }
    let csrf = request
        .header("x-csrf-token")
        .or_else(|| request.header("_csrf"))
        .unwrap_or("");
    let matches: bool = csrf.as_bytes().ct_eq(session.csrf.as_bytes()).into();
    if !matches {
        return Err(pd_problem(
            403,
            codes::FORBIDDEN,
            "Forbidden",
            "CSRF token mismatch.",
        ));
    }
    let is_owner = user.role.as_deref().and_then(Role::parse) == Some(Role::Owner);
    if !is_owner {
        return Err(pd_problem(
            403,
            codes::FORBIDDEN,
            "Forbidden",
            "Owner role required for console account management.",
        ));
    }
    Ok(OwnerSession {
        user_id: session.user_id,
        actor: format!("user:{}", session.user_id),
    })
}

async fn create_api_key(state: Inject<ServiceState>, request: Request) -> Response {
    respond(async move {
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let owner = require_owner(&request, &svc).await?;
        let body = parse_json_body(body_bytes(&request))?;
        let input = parse_create_key_body(&body)?;
        let creator_id = input.creator_user_id.unwrap_or(owner.user_id);
        let created = accounts::create_api_key_by(
            &svc.pool,
            &input.name,
            &input.scopes,
            creator_id,
            input.expires_in_days,
            &owner.actor,
        )
        .await
        .map_err(map_engine_error)?;
        let creator = secstore::find_console_user(&svc.pool, creator_id)
            .await
            .ok()
            .flatten();
        Ok(json_resp(
            json!({
                "api_key_id": created.api_key_id.to_string(),
                "name": input.name,
                "key_prefix": created.key_prefix,
                "api_key": created.raw_key,
                "scopes": input.scopes,
                "expires_at": fmt_ts(created.expires_at),
                "created_by": creator_id.to_string(),
                "created_by_email": creator.map(|user| user.email),
            }),
            201,
        ))
    })
    .await
}

async fn rotate_api_key(
    Params(path): Params<ApiKeyPath>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    respond(async move {
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let owner = require_owner(&request, &svc).await?;
        let id = parse_uuid_param(&path.api_key_id, "api_key_not_found", "API key not found.")?;
        let body = parse_json_body(body_bytes(&request))?;
        let grace = parse_rotate_body(&body)?;
        let rotated = accounts::rotate_api_key_by(&svc.pool, id, grace, &owner.actor)
            .await
            .map_err(map_engine_error)?;
        let old = acctstore::get_api_key(&svc.pool, id)
            .await
            .map_err(|_| pd_internal())?;
        let created = acctstore::get_api_key(&svc.pool, rotated.api_key_id)
            .await
            .map_err(|_| pd_internal())?;
        let name = created
            .as_ref()
            .map(|key| key.name.clone())
            .unwrap_or_default();
        let scopes = created
            .as_ref()
            .map(|key| key.scopes.clone())
            .unwrap_or_default();
        let creator_id = created.as_ref().and_then(|key| key.created_by);
        let creator = match creator_id {
            Some(id) => secstore::find_console_user(&svc.pool, id)
                .await
                .ok()
                .flatten(),
            None => None,
        };
        Ok(json_resp(
            json!({
                "api_key_id": rotated.api_key_id.to_string(),
                "name": name,
                "key_prefix": rotated.key_prefix,
                "api_key": rotated.raw_key,
                "scopes": scopes,
                "expires_at": fmt_ts(rotated.expires_at),
                "created_by": creator_id.map(|id| id.to_string()),
                "created_by_email": creator.map(|user| user.email),
                "rotated_from": id.to_string(),
                "old_expires_at": old.and_then(|key| key.expires_at).map(fmt_ts),
            }),
            201,
        ))
    })
    .await
}

async fn revoke_api_key(
    Params(path): Params<ApiKeyPath>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    respond(async move {
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let owner = require_owner(&request, &svc).await?;
        let id = parse_uuid_param(&path.api_key_id, "api_key_not_found", "API key not found.")?;
        let body = parse_json_body(body_bytes(&request))?;
        parse_empty_object(&body)?;
        let revoked = accounts::revoke_api_key_by(&svc.pool, id, &owner.actor)
            .await
            .map_err(map_engine_error)?;
        Ok(json_resp(
            json!({
                "ok": true,
                "api_key_id": id.to_string(),
                "revoked": revoked,
            }),
            200,
        ))
    })
    .await
}

async fn create_user(state: Inject<ServiceState>, request: Request) -> Response {
    respond(async move {
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let owner = require_owner(&request, &svc).await?;
        let body = parse_json_body(body_bytes(&request))?;
        let input = parse_create_user_body(&body)?;
        let email = input.email.trim().to_lowercase();
        let user_id = accounts::create_user_by(
            &svc.pool,
            &email,
            input.display_name.as_deref(),
            &input.password,
            &input.role,
            &owner.actor,
        )
        .await
        .map_err(map_engine_error)?;
        Ok(json_resp(
            json!({
                "user_id": user_id.to_string(),
                "email": email,
                "display_name": input.display_name,
                "role": input.role,
                "status": "active",
            }),
            201,
        ))
    })
    .await
}

async fn set_user_role(
    Params(path): Params<UserPath>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    respond(async move {
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let owner = require_owner(&request, &svc).await?;
        let id = parse_uuid_param(&path.user_id, "user_not_found", "User not found.")?;
        let body = parse_json_body(body_bytes(&request))?;
        let role = parse_set_role_body(&body)?;
        accounts::set_role_by(&svc.pool, id, &role, &owner.actor)
            .await
            .map_err(map_engine_error)?;
        Ok(json_resp(
            json!({"user_id": id.to_string(), "role": role}),
            200,
        ))
    })
    .await
}

async fn disable_user(
    Params(path): Params<UserPath>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    respond(async move {
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let owner = require_owner(&request, &svc).await?;
        let id = parse_uuid_param(&path.user_id, "user_not_found", "User not found.")?;
        let body = parse_json_body(body_bytes(&request))?;
        parse_empty_object(&body)?;
        accounts::disable_user_by(&svc.pool, id, &owner.actor)
            .await
            .map_err(map_engine_error)?;
        Ok(json_resp(
            json!({"user_id": id.to_string(), "status": "disabled"}),
            200,
        ))
    })
    .await
}

async fn enable_user(
    Params(path): Params<UserPath>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    respond(async move {
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let owner = require_owner(&request, &svc).await?;
        let id = parse_uuid_param(&path.user_id, "user_not_found", "User not found.")?;
        let body = parse_json_body(body_bytes(&request))?;
        parse_empty_object(&body)?;
        accounts::enable_user_by(&svc.pool, id, &owner.actor)
            .await
            .map_err(map_engine_error)?;
        Ok(json_resp(
            json!({"user_id": id.to_string(), "status": "active"}),
            200,
        ))
    })
    .await
}

#[derive(Debug, PartialEq)]
struct UpdateLimitBody {
    key: String,
    value: i64,
    expected_version: i32,
}

fn parse_update_limit_body(value: &Value) -> ApiResult<UpdateLimitBody> {
    reject_unknown(value, &["key", "value", "expected_version"])?;
    let object = value
        .as_object()
        .ok_or_else(|| invalid_field("", "Request body must be a JSON object."))?;
    let key = object
        .get("key")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|key| !key.is_empty())
        .ok_or_else(|| invalid_field("key", "Limit key is required."))?;
    if !open_engage_engine::ingestion::is_mutable_limit_key(key) {
        return Err(invalid_field(
            "key",
            "This limit is read-only or unsupported for console updates.",
        ));
    }
    let value = object
        .get("value")
        .and_then(Value::as_i64)
        .filter(|value| (1..=1_000_000_000).contains(value))
        .ok_or_else(|| {
            invalid_field(
                "value",
                "Value must be an integer between 1 and 1000000000.",
            )
        })?;
    let expected_version = object
        .get("expected_version")
        .and_then(Value::as_i64)
        .and_then(|version| i32::try_from(version).ok())
        .filter(|version| *version >= 0)
        .ok_or_else(|| {
            invalid_field(
                "expected_version",
                "expected_version must be a non-negative integer.",
            )
        })?;
    Ok(UpdateLimitBody {
        key: key.to_string(),
        value,
        expected_version,
    })
}

async fn update_limit(state: Inject<ServiceState>, request: Request) -> Response {
    respond(async move {
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let owner = require_owner(&request, &svc).await?;
        let body = parse_json_body(body_bytes(&request))?;
        let input = parse_update_limit_body(&body)?;
        match secstore::set_limit_versioned(
            &svc.pool,
            &input.key,
            input.value,
            input.expected_version,
            &owner.actor,
        )
        .await
        {
            Ok(secstore::LimitWriteOutcome::Updated(updated)) => Ok(json_resp(
                json!({
                    "key": updated.limit_key,
                    "value": updated.limit_value,
                    "version": updated.version,
                    "source": "database override",
                    "updated_at": fmt_ts(updated.updated_at),
                    "updated_by": updated.updated_by,
                }),
                200,
            )),
            Ok(secstore::LimitWriteOutcome::VersionConflict { current }) => {
                let current_version = current.as_ref().map(|row| row.version).unwrap_or(0);
                let current_value = current.as_ref().map(|row| row.limit_value);
                Err(pd_problem(
                    409,
                    "version_conflict",
                    "Conflict",
                    &format!(
                        "Limit changed concurrently (current version {current_version}). Reload and retry."
                    ),
                )
                .with_errors(vec![
                    field_error(
                        "expected_version",
                        "version_conflict",
                        "Reload the limit before saving again.",
                    ),
                    field_error(
                        "current_version",
                        "version_conflict",
                        &format!("{current_version}:{}", current_value.map(|v| v.to_string()).unwrap_or_default()),
                    ),
                ]))
            }
            Err(error) => {
                tracing::error!(%error, "console limit update failed");
                Err(pd_internal())
            }
        }
    })
    .await
}

async fn verify_audit(state: Inject<ServiceState>, request: Request) -> Response {
    respond(async move {
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let _owner = require_owner(&request, &svc).await?;
        let body = parse_json_body(body_bytes(&request))?;
        parse_empty_object(&body)?;
        let report = sec::verify_audit(&svc.pool)
            .await
            .map_err(|_| pd_internal())?;
        if !report.ok {
            crate::metrics::record_audit_verification_failure();
        }
        let first_invalid = report
            .first_invalid
            .map(|(seq, entry_id, reason)| json!({"seq": seq, "entry_id": entry_id.to_string(), "reason": reason}));
        Ok(json_resp(
            json!({
                "ok": report.ok,
                "checked": report.checked,
                "first_invalid": first_invalid,
            }),
            200,
        ))
    })
    .await
}

async fn audit(
    state: &ServiceState,
    actor: &str,
    event_type: &str,
    subject_type: &str,
    subject_id: &str,
    payload: Value,
) {
    if let Ok(svc) = state.get().await {
        let _ = sec::record_audit(
            &svc.pool,
            secstore::NewAudit {
                event_type: event_type.to_string(),
                actor_type: "user".to_string(),
                actor_id: Some(actor.to_string()),
                subject_type: Some(subject_type.to_string()),
                subject_id: Some(subject_id.to_string()),
                payload,
            },
        )
        .await;
    }
}

async fn create_invitation(state: Inject<ServiceState>, request: Request) -> Response {
    respond(async move {
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let owner = require_owner(&request, &svc).await?;
        let body = parse_json_body(body_bytes(&request))?;
        let object = body
            .as_object()
            .ok_or_else(|| invalid_field("", "Request body must be a JSON object."))?;
        let email = object
            .get("email")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| invalid_field("email", "Email is required."))?
            .to_lowercase();
        let display_name = object
            .get("display_name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string);
        let role = object
            .get("role")
            .and_then(Value::as_str)
            .and_then(Role::parse)
            .ok_or_else(|| {
                invalid_field(
                    "role",
                    "Role must be one of: owner, admin, growth, analyst, member.",
                )
            })?;
        let hours = object
            .get("expires_in_hours")
            .and_then(Value::as_i64)
            .unwrap_or(72)
            .clamp(1, 24 * 30);
        let raw_token = wf::generate_token(32);
        let hash = wstore::token_hash(&raw_token);
        let expires_at = chrono::Utc::now() + chrono::Duration::hours(hours);
        let created = wstore::create_invitation(
            &svc.pool,
            &email,
            display_name.as_deref(),
            role.as_str(),
            &hash,
            owner.user_id,
            expires_at,
        )
        .await
        .map_err(|_| {
            pd_problem(
                409,
                "invitation_exists",
                "Conflict",
                "An invitation for this email already exists.",
            )
        })?;
        audit(
            &state,
            &owner.actor,
            "invitation.created",
            "invitation",
            &created.invitation_id.to_string(),
            json!({"role": role.as_str()}),
        )
        .await;
        Ok(json_resp(
            json!({
                "invitation_id": created.invitation_id.to_string(),
                "email": created.email,
                "role": created.role,
                "expires_at": fmt_ts(created.expires_at),
                "token": raw_token,
                "accept_url": format!("/invite/accept?token={raw_token}"),
            }),
            201,
        ))
    })
    .await
}

#[derive(Deserialize)]
struct InvitationPath {
    invitation_id: String,
}

async fn revoke_invitation(
    Params(path): Params<InvitationPath>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    respond(async move {
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let owner = require_owner(&request, &svc).await?;
        let id = parse_uuid_param(
            &path.invitation_id,
            "invitation_not_found",
            "Invitation not found.",
        )?;
        parse_empty_object(&parse_json_body(body_bytes(&request))?)?;
        let revoked = wstore::revoke_invitation(&svc.pool, id)
            .await
            .map_err(|_| pd_internal())?;
        audit(
            &state,
            &owner.actor,
            "invitation.revoked",
            "invitation",
            &id.to_string(),
            json!({"revoked": revoked}),
        )
        .await;
        Ok(json_resp(
            json!({"invitation_id": id.to_string(), "revoked": revoked}),
            200,
        ))
    })
    .await
}

async fn accept_invitation(state: Inject<ServiceState>, request: Request) -> Response {
    respond(async move {
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let body = parse_json_body(body_bytes(&request))?;
        let object = body
            .as_object()
            .ok_or_else(|| invalid_field("", "Request body must be a JSON object."))?;
        let token = object
            .get("token")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| invalid_field("token", "Invitation token is required."))?;
        let password = object
            .get("password")
            .and_then(Value::as_str)
            .filter(|value| value.chars().count() >= 12)
            .ok_or_else(|| invalid_field("password", "Password must be at least 12 characters."))?;
        let hash = wstore::token_hash(token);
        let invitation = wstore::find_invitation_by_token(&svc.pool, &hash)
            .await
            .map_err(|_| pd_internal())?
            .ok_or_else(|| pd_problem(404, "invitation_not_found", "Not found", "Invitation not found."))?;
        if invitation.accepted_at.is_some()
            || invitation.revoked_at.is_some()
            || invitation.expires_at <= chrono::Utc::now()
        {
            return Err(pd_problem(410, "invitation_expired", "Gone", "This invitation is expired or no longer valid."));
        }
        let user_id = accounts::create_user_by(
            &svc.pool,
            &invitation.email,
            invitation.display_name.as_deref(),
            password,
            &invitation.role,
            &format!("invitation:{}", invitation.invitation_id),
        )
        .await
        .map_err(map_engine_error)?;
        let mut conn = svc.pool.acquire().await.map_err(|_| pd_internal())?;
        let marked = wstore::mark_invitation_accepted(&mut conn, invitation.invitation_id)
            .await
            .map_err(|_| pd_internal())?;
        if !marked {
            return Err(pd_problem(410, "invitation_expired", "Gone", "This invitation was already used."));
        }
        audit(&state,
            &format!("user:{user_id}"),
            "invitation.accepted",
            "user",
            &user_id.to_string(),
            json!({"invitation_id": invitation.invitation_id.to_string(), "role": invitation.role}),
        )
        .await;
        Ok(json_resp(json!({"user_id": user_id.to_string(), "email": invitation.email, "role": invitation.role}), 201))
    })
    .await
}

async fn invitation_preview(state: Inject<ServiceState>, request: Request) -> Response {
    respond(async move {
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let token = request
            .uri()
            .query()
            .unwrap_or("")
            .split('&')
            .find_map(|pair| pair.strip_prefix("token="))
            .map(super::common::percent_decode)
            .unwrap_or_default();
        let hash = wstore::token_hash(&token);
        let invitation = wstore::find_invitation_by_token(&svc.pool, &hash)
            .await
            .map_err(|_| pd_internal())?
            .ok_or_else(|| {
                pd_problem(
                    404,
                    "invitation_not_found",
                    "Not found",
                    "Invitation not found.",
                )
            })?;
        Ok(json_resp(
            json!({
                "invitation_id": invitation.invitation_id.to_string(),
                "email": invitation.email,
                "display_name": invitation.display_name,
                "role": invitation.role,
                "expires_at": fmt_ts(invitation.expires_at),
                "accepted": invitation.accepted_at.is_some(),
                "revoked": invitation.revoked_at.is_some(),
            }),
            200,
        ))
    })
    .await
}

#[derive(Deserialize)]
struct RolePath {
    role: String,
}

async fn update_role_permissions(
    Params(path): Params<RolePath>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    respond(async move {
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let owner = require_owner(&request, &svc).await?;
        let role = path.role.trim();
        if !matches!(role, "admin" | "growth" | "analyst" | "member") {
            return Err(invalid_field(
                "role",
                "Role must be admin, growth, analyst or member.",
            ));
        }
        let body = parse_json_body(body_bytes(&request))?;
        let object = body
            .as_object()
            .ok_or_else(|| invalid_field("", "Request body must be a JSON object."))?;
        let expected_version = object
            .get("expected_version")
            .and_then(Value::as_i64)
            .and_then(|value| i32::try_from(value).ok())
            .filter(|value| *value >= 0)
            .ok_or_else(|| {
                invalid_field(
                    "expected_version",
                    "expected_version must be a non-negative integer.",
                )
            })?;
        let normalized = crate::http::auth::normalize_role_permissions(
            Role::parse(role).ok_or_else(|| invalid_field("role", "Unknown role."))?,
            &body,
        );
        match wstore::update_role_permissions(
            &svc.pool,
            role,
            &normalized,
            expected_version,
            &owner.actor,
        )
        .await
        .map_err(|_| pd_internal())?
        {
            wstore::PermissionWrite::Updated(updated) => {
                audit(
                    &state,
                    &owner.actor,
                    "role.permissions_updated",
                    "role",
                    role,
                    updated.clone(),
                )
                .await;
                Ok(json_resp(updated, 200))
            }
            wstore::PermissionWrite::Conflict(current) => Err(pd_problem(
                409,
                "version_conflict",
                "Conflict",
                &format!(
                    "Role permissions changed concurrently (current version {}). Reload and retry.",
                    current["version"]
                ),
            )),
        }
    })
    .await
}

async fn upsert_identity_provider(state: Inject<ServiceState>, request: Request) -> Response {
    respond(async move {
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let owner = require_owner(&request, &svc).await?;
        let body = parse_json_body(body_bytes(&request))?;
        let object = body
            .as_object()
            .ok_or_else(|| invalid_field("", "Request body must be a JSON object."))?;
        let provider_id = object
            .get("provider_id")
            .and_then(Value::as_str)
            .and_then(|raw| Uuid::parse_str(raw).ok());
        let name = object
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("OIDC")
            .trim();
        let issuer = object
            .get("issuer")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let client_id = object
            .get("client_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        if issuer.is_empty() || !issuer.starts_with("https://") || client_id.is_empty() {
            return Err(invalid_field(
                "issuer",
                "OIDC requires an https issuer and a client_id.",
            ));
        }
        let secret = object
            .get("client_secret")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty());
        let encrypted = secret.and_then(|plain| {
            open_engage_engine::delivery::encrypt_secret(&svc.config.master_key, plain)
        });
        let status = object
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("disabled");
        let role_mapping = object
            .get("role_mapping")
            .cloned()
            .unwrap_or_else(|| json!({}));
        let saved = wstore::upsert_identity_provider(
            &svc.pool,
            provider_id,
            name,
            issuer,
            client_id,
            encrypted.as_ref().map(|(ct, _)| ct.as_slice()),
            encrypted.as_ref().map(|(_, nonce)| nonce.as_slice()),
            if status == "enabled" {
                "enabled"
            } else {
                "disabled"
            },
            &role_mapping,
        )
        .await
        .map_err(|_| pd_internal())?;
        audit(
            &state,
            &owner.actor,
            "identity_provider.updated",
            "identity_provider",
            saved["provider_id"].as_str().unwrap_or(""),
            saved.clone(),
        )
        .await;
        Ok(json_resp(saved, 200))
    })
    .await
}

async fn session_user(request: &Request, svc: &Services) -> ApiResult<Uuid> {
    let cookie = session_cookie(request).ok_or_else(|| {
        pd_problem(
            401,
            codes::UNAUTHORIZED,
            "Unauthorized",
            "No console session.",
        )
    })?;
    let session = sec::verify_session(&svc.config, &cookie).ok_or_else(|| {
        pd_problem(
            401,
            codes::UNAUTHORIZED,
            "Unauthorized",
            "Invalid console session.",
        )
    })?;
    let csrf = request.header("x-csrf-token").unwrap_or("");
    let matches: bool = csrf.as_bytes().ct_eq(session.csrf.as_bytes()).into();
    if !matches {
        return Err(pd_problem(
            403,
            codes::FORBIDDEN,
            "Forbidden",
            "CSRF token mismatch.",
        ));
    }
    Ok(session.user_id)
}

async fn enroll_mfa(state: Inject<ServiceState>, request: Request) -> Response {
    respond(async move {
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let user_id = session_user(&request, &svc).await?;
        let body = parse_json_body(body_bytes(&request))?;
        parse_empty_object(&body)?;
        let secret = wf::generate_totp_secret();
        let (recovery_codes, hashes) = wf::generate_recovery_codes(8);
        let existing = wstore::get_mfa(&svc.pool, user_id).await.map_err(|_| pd_internal())?;
        let webauthn = existing
            .as_ref()
            .and_then(|value| value.get("webauthn_credentials").cloned())
            .unwrap_or_else(|| json!([]));
        let stored_secret = wf::encrypt_totp_secret(&svc.config.master_key, &secret)
            .ok_or_else(pd_internal)?;
        wstore::upsert_mfa(&svc.pool, user_id, Some(&stored_secret), false, &hashes, &webauthn, false)
            .await
            .map_err(|_| pd_internal())?;
        let user = secstore::find_console_user(&svc.pool, user_id).await.ok().flatten();
        let email = user.as_ref().map(|u| u.email.clone()).unwrap_or_default();
        Ok(json_resp(json!({
            "secret": secret,
            "otpauth_uri": format!("otpauth://totp/Open-Engage:{email}?secret={secret}&issuer=Open-Engage"),
            "recovery_codes": recovery_codes,
        }), 200))
    })
    .await
}

async fn verify_mfa(state: Inject<ServiceState>, request: Request) -> Response {
    respond(async move {
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let user_id = session_user(&request, &svc).await?;
        let body = parse_json_body(body_bytes(&request))?;
        let code = body.get("code").and_then(Value::as_str).unwrap_or("");
        let mfa = wstore::get_mfa(&svc.pool, user_id)
            .await
            .map_err(|_| pd_internal())?
            .ok_or_else(|| invalid_field("code", "Start TOTP enrollment first."))?;
        let stored_secret = mfa.get("totp_secret").and_then(Value::as_str).unwrap_or("");
        let secret = wf::decrypt_totp_secret(&svc.config.master_key, stored_secret)
            .unwrap_or_else(|| stored_secret.to_string());
        if !wf::verify_totp(&secret, code, chrono::Utc::now().timestamp().max(0) as u64) {
            return Err(pd_problem(
                422,
                "invalid_mfa_code",
                "Invalid code",
                "The TOTP code is invalid.",
            ));
        }
        let secret = wf::encrypt_totp_secret(&svc.config.master_key, &secret)
            .unwrap_or_else(|| stored_secret.to_string());
        let hashes: Vec<String> = mfa
            .get("recovery_codes_hashed")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default();
        let webauthn = mfa
            .get("webauthn_credentials")
            .cloned()
            .unwrap_or_else(|| json!([]));
        wstore::upsert_mfa(
            &svc.pool,
            user_id,
            Some(secret.as_str()),
            true,
            &hashes,
            &webauthn,
            true,
        )
        .await
        .map_err(|_| pd_internal())?;
        audit(
            &state,
            &format!("user:{user_id}"),
            "mfa.totp_enabled",
            "user",
            &user_id.to_string(),
            json!({}),
        )
        .await;
        Ok(json_resp(json!({"totp_enabled": true}), 200))
    })
    .await
}

async fn recover_mfa(state: Inject<ServiceState>, request: Request) -> Response {
    respond(async move {
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let user_id = session_user(&request, &svc).await?;
        let body = parse_json_body(body_bytes(&request))?;
        let code = body
            .get("recovery_code")
            .and_then(Value::as_str)
            .unwrap_or("");
        let mfa = wstore::get_mfa(&svc.pool, user_id)
            .await
            .map_err(|_| pd_internal())?
            .ok_or_else(|| invalid_field("recovery_code", "No MFA enrollment exists."))?;
        let hashes: Vec<String> = mfa
            .get("recovery_codes_hashed")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default();
        let remaining = wf::consume_recovery_code(code, &hashes).ok_or_else(|| {
            pd_problem(
                422,
                "invalid_recovery_code",
                "Invalid code",
                "Recovery code is invalid or already used.",
            )
        })?;
        wstore::upsert_mfa(
            &svc.pool,
            user_id,
            None,
            false,
            &remaining,
            &json!([]),
            true,
        )
        .await
        .map_err(|_| pd_internal())?;
        audit(
            &state,
            &format!("user:{user_id}"),
            "mfa.recovery_used",
            "user",
            &user_id.to_string(),
            json!({}),
        )
        .await;
        Ok(json_resp(
            json!({"remaining_recovery_codes": remaining.len()}),
            200,
        ))
    })
    .await
}

async fn mfa_webauthn_challenge(state: Inject<ServiceState>, request: Request) -> Response {
    respond(async move {
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let user_id = session_user(&request, &svc).await?;
        let body = parse_json_body(body_bytes(&request)).unwrap_or_else(|_| json!({}));
        let purpose = if body.get("purpose").and_then(Value::as_str) == Some("login") {
            "webauthn-login"
        } else {
            "webauthn-register"
        };
        let (challenge, challenge_token) = issue_signed_challenge(&svc.config.master_key, purpose);
        audit(
            &state,
            &format!("user:{user_id}"),
            "mfa.webauthn_challenge",
            "user",
            &user_id.to_string(),
            json!({}),
        )
        .await;
        Ok(json_resp(
            json!({
                "challenge": challenge,
                "challenge_token": challenge_token,
                "rp": {"name": "Open-Engage", "id": rp_id_of(&request)},
                "user": {"id": user_id.to_string(), "name": "operator", "displayName": "operator"},
                "pubKeyCredParams": [{"type": "public-key", "alg": -7}],
                "timeout": 60000,
                "attestation": "none",
            }),
            200,
        ))
    })
    .await
}

async fn mfa_webauthn_register(state: Inject<ServiceState>, request: Request) -> Response {
    respond(async move {
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let user_id = session_user(&request, &svc).await?;
        let body = parse_json_body(body_bytes(&request))?;
        let credential_id = body
            .get("credential_id")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty() && value.len() <= 2048)
            .ok_or_else(|| invalid_field("credential_id", "credential_id is required."))?;
        let public_key = verify_attestation_none(&request, &svc, &body)?;
        let transports = body.get("transports").cloned().unwrap_or_else(|| json!([]));
        let existing = wstore::get_mfa(&svc.pool, user_id)
            .await
            .map_err(|_| pd_internal())?;
        let mut credentials = existing
            .as_ref()
            .and_then(|value| value.get("webauthn_credentials").cloned())
            .and_then(|value| value.as_array().cloned())
            .unwrap_or_default();
        credentials.push(json!({
            "credential_id": credential_id,
            "public_key": public_key,
            "transports": transports,
            "sign_count": 0,
            "name": body.get("name").and_then(Value::as_str).unwrap_or("Security key"),
            "registered_at": chrono::Utc::now().to_rfc3339(),
        }));
        let secret = existing
            .as_ref()
            .and_then(|value| value.get("totp_secret").cloned())
            .and_then(|value| value.as_str().map(str::to_string));
        let enabled = existing
            .as_ref()
            .and_then(|value| value.get("totp_enabled").and_then(Value::as_bool))
            .unwrap_or(false);
        let hashes: Vec<String> = existing
            .as_ref()
            .and_then(|value| value.get("recovery_codes_hashed").cloned())
            .and_then(|value| value.as_array().cloned())
            .map(|items| {
                items
                    .iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default();
        wstore::upsert_mfa(
            &svc.pool,
            user_id,
            secret.as_deref(),
            enabled,
            &hashes,
            &Value::Array(credentials.clone()),
            true,
        )
        .await
        .map_err(|_| pd_internal())?;
        audit(
            &state,
            &format!("user:{user_id}"),
            "mfa.webauthn_registered",
            "user",
            &user_id.to_string(),
            json!({"count": credentials.len()}),
        )
        .await;
        Ok(json_resp(
            json!({"registered": true, "credentials": credentials.len()}),
            201,
        ))
    })
    .await
}

#[derive(Deserialize)]
struct ChannelPath {
    channel: String,
}

async fn update_channel_limit(
    Params(path): Params<ChannelPath>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    respond(async move {
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let owner = require_owner(&request, &svc).await?;
        let channel = path.channel.trim();
        if ChannelKind::validate_write(channel).is_err() {
            return Err(invalid_field("channel", "Unknown channel."));
        }
        let body = parse_json_body(body_bytes(&request))?;
        let object = body
            .as_object()
            .ok_or_else(|| invalid_field("", "Request body must be a JSON object."))?;
        let rate = object
            .get("rate_per_second")
            .and_then(Value::as_i64)
            .filter(|value| (1..=100_000).contains(value))
            .ok_or_else(|| invalid_field("rate_per_second", "rate_per_second must be 1..100000."))?
            as i32;
        let concurrency = object
            .get("concurrency")
            .and_then(Value::as_i64)
            .filter(|value| (1..=1000).contains(value))
            .ok_or_else(|| invalid_field("concurrency", "concurrency must be 1..1000."))?
            as i32;
        let expected_version = object
            .get("expected_version")
            .and_then(Value::as_i64)
            .and_then(|value| i32::try_from(value).ok())
            .filter(|value| *value >= 0)
            .ok_or_else(|| {
                invalid_field(
                    "expected_version",
                    "expected_version must be a non-negative integer.",
                )
            })?;
        match wstore::update_channel_limit(
            &svc.pool,
            channel,
            rate,
            concurrency,
            expected_version,
            &owner.actor,
        )
        .await
        .map_err(|_| pd_internal())?
        {
            wstore::ChannelLimitWrite::Updated(updated) => {
                audit(
                    &state,
                    &owner.actor,
                    "channel_limit.updated",
                    "channel",
                    channel,
                    updated.clone(),
                )
                .await;
                Ok(json_resp(updated, 200))
            }
            wstore::ChannelLimitWrite::Conflict(current) => Err(pd_problem(
                409,
                "version_conflict",
                "Conflict",
                &format!(
                    "Channel limit changed concurrently (current version {}). Reload and retry.",
                    current["version"]
                ),
            )),
        }
    })
    .await
}

include!("webauthn_oidc.rs");

pub fn register(route: &mut Router) {
    route.put("/console/channel-limits/{channel}", update_channel_limit);
    route.post("/console/invitations", create_invitation);
    route.post(
        "/console/invitations/{invitation_id}/revoke",
        revoke_invitation,
    );
    route.post("/console/invitations/accept", accept_invitation);
    route.post("/console/role-permissions/{role}", update_role_permissions);
    route.post("/console/identity-providers", upsert_identity_provider);
    route.post("/console/mfa/enroll", enroll_mfa);
    route.post("/console/mfa/verify", verify_mfa);
    route.post("/console/mfa/recover", recover_mfa);
    route.post("/console/mfa/webauthn/challenge", mfa_webauthn_challenge);
    route.post("/console/mfa/webauthn/register", mfa_webauthn_register);
    route.post("/console/mfa/webauthn/assert", mfa_webauthn_assert);
    route.post(
        "/console/mfa/webauthn/login/challenge",
        mfa_webauthn_login_challenge,
    );
    route.post("/console/mfa/webauthn/login", mfa_webauthn_login);
    route.get("/console/oidc/login", oidc_login);
    route.get("/console/oidc/callback", oidc_callback);
    route.get("/console/invitations/accept", invitation_preview);
    route.post("/console/api-keys", create_api_key);
    route.post("/console/api-keys/{api_key_id}/rotate", rotate_api_key);
    route.post("/console/api-keys/{api_key_id}/revoke", revoke_api_key);
    route.post("/console/users", create_user);
    route.post("/console/users/{user_id}/role", set_user_role);
    route.post("/console/users/{user_id}/disable", disable_user);
    route.post("/console/users/{user_id}/enable", enable_user);
    route.post("/console/audit/verify", verify_audit);
    route.put("/console/limits", update_limit);
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn create_key_body_requires_name_and_valid_scopes() -> ApiResult<()> {
        let valid = parse_create_key_body(&json!({
            "name": "  Warehouse sync  ",
            "scopes": ["read", "ingest:write", "read"],
            "expires_in_days": 90
        }))?;
        assert_eq!(valid.name, "Warehouse sync");
        assert_eq!(
            valid.scopes,
            vec!["read".to_string(), "ingest:write".to_string()]
        );
        assert_eq!(valid.expires_in_days, Some(90));
        assert!(valid.creator_user_id.is_none());

        assert!(parse_create_key_body(&json!({"scopes": ["read"]})).is_err());
        assert!(parse_create_key_body(&json!({"name": "x", "scopes": []})).is_err());
        assert!(parse_create_key_body(&json!({"name": "x", "scopes": ["write:all"]})).is_err());
        assert!(
            parse_create_key_body(&json!({"name": "x", "scopes": ["read"], "expires_in_days": 0}))
                .is_err()
        );
        assert!(
            parse_create_key_body(
                &json!({"name": "x", "scopes": ["read"], "expires_in_days": 366})
            )
            .is_err()
        );
        assert!(
            parse_create_key_body(&json!({"name": "x", "scopes": ["read"], "extra": true}))
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn rotate_body_accepts_default_or_bounded_grace() -> ApiResult<()> {
        assert_eq!(parse_rotate_body(&json!({}))?, None);
        assert_eq!(parse_rotate_body(&json!({"grace_hours": 24}))?, Some(24));
        assert_eq!(parse_rotate_body(&json!({"grace_hours": 168}))?, Some(168));
        assert!(parse_rotate_body(&json!({"grace_hours": 0})).is_err());
        assert!(parse_rotate_body(&json!({"grace_hours": 169})).is_err());
        assert!(parse_rotate_body(&json!({"grace_hours": "24h"})).is_err());
        assert!(parse_rotate_body(&json!({"unknown": 1})).is_err());
        Ok(())
    }

    #[test]
    fn create_user_body_validates_role_and_password() -> ApiResult<()> {
        let valid = parse_create_user_body(&json!({
            "email": "ops@example.com",
            "display_name": "Ops",
            "role": "admin",
            "password": "long-enough-password"
        }))?;
        assert_eq!(valid.email, "ops@example.com");
        assert_eq!(valid.role, "admin");
        assert_eq!(valid.password, "long-enough-password");

        assert!(
            parse_create_user_body(
                &json!({"email": "a@b.co", "role": "admin", "password": "short"})
            )
            .is_err()
        );
        assert!(
            parse_create_user_body(
                &json!({"email": "a@b.co", "role": "superuser", "password": "long-enough-password"})
            )
            .is_err()
        );
        assert!(
            parse_create_user_body(
                &json!({"email": "", "role": "member", "password": "long-enough-password"})
            )
            .is_err()
        );
        assert!(parse_create_user_body(&json!({"email": "a@b.co", "role": "member", "password": "long-enough-password", "x": 1})).is_err());
        Ok(())
    }

    #[test]
    fn update_limit_body_validates_key_value_and_version() -> ApiResult<()> {
        let valid = parse_update_limit_body(&json!({
            "key": "ingest.events_per_second",
            "value": 250,
            "expected_version": 0
        }))?;
        assert_eq!(valid.key, "ingest.events_per_second");
        assert_eq!(valid.value, 250);
        assert_eq!(valid.expected_version, 0);
        assert!(
            parse_update_limit_body(
                &json!({"key": "send.global_per_hour", "value": 2, "expected_version": 0})
            )
            .is_err()
        );
        assert!(
            parse_update_limit_body(
                &json!({"key": "ingest.events_per_second", "value": 0, "expected_version": 0})
            )
            .is_err()
        );
        assert!(
            parse_update_limit_body(
                &json!({"key": "ingest.events_per_second", "value": 1.5, "expected_version": 0})
            )
            .is_err()
        );
        assert!(
            parse_update_limit_body(
                &json!({"key": "ingest.events_per_second", "value": 2, "expected_version": -1})
            )
            .is_err()
        );
        assert!(parse_update_limit_body(&json!({"key": "ingest.events_per_second", "value": 2, "expected_version": 0, "extra": true})).is_err());
        Ok(())
    }

    #[test]
    fn set_role_body_requires_known_role() -> ApiResult<()> {
        assert_eq!(parse_set_role_body(&json!({"role": "owner"}))?, "owner");
        assert!(parse_set_role_body(&json!({"role": "superuser"})).is_err());
        assert!(parse_set_role_body(&json!({})).is_err());
        assert!(parse_set_role_body(&json!({"role": "owner", "x": 1})).is_err());
        Ok(())
    }
}
