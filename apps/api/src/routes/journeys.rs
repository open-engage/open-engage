//! Journey routes (§8.9): CRUD (draft revisions), validate, activate,
//! pause, API trigger, runs list/get/cancel.
#![allow(clippy::result_large_err)]

use axum::{
    body::Bytes,
    extract::{Path, Query, State},
    http::{HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use open_engage_contracts::{codes, FieldError, ProblemDetails};
use open_engage_domain::Scope;
use open_engage_engine::journeys as eng;
use open_engage_storage::journeys as store;
use open_engage_storage::segments as seg_store;
use serde_json::Value;
use std::collections::HashMap;
use uuid::Uuid;

use crate::{authenticate, internal, require_scope, AppState};

type ApiResult<T> = std::result::Result<T, ProblemDetails>;

fn problem(status: u16, code: &str, title: &str, detail: &str) -> ProblemDetails {
    ProblemDetails::new(status, code, title, detail)
}

fn invalid_payload(errors: Vec<FieldError>) -> ProblemDetails {
    problem(
        422,
        codes::INVALID_PAYLOAD,
        "Invalid Payload",
        "request payload is invalid",
    )
    .with_errors(errors)
}

fn field_error(field: &str, code: &str, message: &str) -> FieldError {
    FieldError {
        field: field.to_string(),
        code: code.to_string(),
        message: message.to_string(),
    }
}

fn check_content_type(headers: &HeaderMap, bytes: &Bytes) -> ApiResult<()> {
    if bytes.is_empty() {
        return Ok(());
    }
    let ct = headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if ct
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .eq_ignore_ascii_case("application/json")
    {
        Ok(())
    } else {
        Err(problem(
            415,
            "unsupported_media_type",
            "Unsupported Media Type",
            "expected application/json",
        ))
    }
}

fn parse_json_body(bytes: &Bytes) -> ApiResult<Value> {
    if bytes.is_empty() {
        return Ok(serde_json::json!({}));
    }
    serde_json::from_slice(bytes)
        .map_err(|_| problem(400, "invalid_json", "Bad Request", "body is not valid JSON"))
}

fn reject_unknown(body: &Value, allowed: &[&str]) -> ApiResult<()> {
    let obj = body.as_object().ok_or_else(|| {
        invalid_payload(vec![field_error(
            "",
            codes::INVALID_PAYLOAD,
            "body must be an object",
        )])
    })?;
    let mut errors = Vec::new();
    for k in obj.keys() {
        if !allowed.contains(&k.as_str()) {
            errors.push(field_error(k, codes::INVALID_PAYLOAD, "unknown field"));
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(invalid_payload(errors))
    }
}

fn parse_limit(query: &HashMap<String, String>) -> ApiResult<i64> {
    let raw = match query.get("limit") {
        Some(v) => v.clone(),
        None => return Ok(50),
    };
    match raw.parse::<i64>() {
        Ok(n) if (1..=200).contains(&n) => Ok(n),
        _ => Err(invalid_payload(vec![field_error(
            "limit",
            codes::INVALID_PAYLOAD,
            "limit must be between 1 and 200",
        )])),
    }
}

fn encode_cursor(offset: i64) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(offset.to_string())
}

fn decode_cursor(query: &HashMap<String, String>) -> ApiResult<i64> {
    match query.get("cursor") {
        None => Ok(0),
        Some(c) => {
            use base64::Engine;
            let decoded = base64::engine::general_purpose::STANDARD
                .decode(c)
                .map_err(|_| {
                    problem(
                        422,
                        codes::INVALID_CURSOR,
                        "Invalid Cursor",
                        "cursor is malformed",
                    )
                })?;
            let text = String::from_utf8(decoded).map_err(|_| {
                problem(
                    422,
                    codes::INVALID_CURSOR,
                    "Invalid Cursor",
                    "cursor is malformed",
                )
            })?;
            text.parse::<i64>().map_err(|_| {
                problem(
                    422,
                    codes::INVALID_CURSOR,
                    "Invalid Cursor",
                    "cursor is malformed",
                )
            })
        }
    }
}

const DEF_FIELDS: [&str; 10] = [
    "name",
    "description",
    "trigger",
    "entry_conditions",
    "exit_conditions",
    "goals",
    "reentry_policy",
    "entry_node_id",
    "nodes",
    "edges",
];

async fn load_journey(state: &AppState, id: Uuid) -> ApiResult<store::Journey> {
    store::get_journey(&state.pool, id)
        .await
        .map_err(|_| internal())?
        .ok_or_else(|| {
            problem(
                404,
                codes::JOURNEY_NOT_FOUND,
                "Not Found",
                &format!("No journey with journey_id '{id}' exists."),
            )
        })
}

fn validate_body_name(body: &Value) -> ApiResult<(String, String, Value)> {
    let obj = body.as_object().ok_or_else(internal)?;
    let mut errors = Vec::new();
    let name = obj.get("name").and_then(Value::as_str).unwrap_or("");
    if name.is_empty() || name.chars().count() > 200 {
        errors.push(field_error(
            "name",
            codes::INVALID_PAYLOAD,
            "name is required and must be 1-200 characters",
        ));
    }
    if obj.get("description").and_then(Value::as_str).is_none()
        && obj.get("description").is_some_and(|d| !d.is_null())
    {
        errors.push(field_error(
            "description",
            codes::INVALID_PAYLOAD,
            "description must be a string",
        ));
    }
    if !errors.is_empty() {
        return Err(invalid_payload(errors));
    }
    let reentry = obj
        .get("reentry_policy")
        .and_then(Value::as_str)
        .unwrap_or("never")
        .to_string();
    let mut definition = body.clone();
    if let Some(o) = definition.as_object_mut() {
        o.entry("exit_conditions".to_string())
            .or_insert_with(|| Value::Array(vec![]));
        o.entry("goals".to_string())
            .or_insert_with(|| Value::Array(vec![]));
        o.entry("description".to_string()).or_insert(Value::Null);
        o.entry("entry_conditions".to_string())
            .or_insert(Value::Null);
    }
    Ok((name.to_string(), reentry, definition))
}

async fn check_valid(state: &AppState, definition: &Value, reentry: &str) -> ApiResult<()> {
    let (errors, _warnings) = eng::validate_journey(&state.pool, definition, reentry).await;
    if errors.is_empty() {
        Ok(())
    } else {
        Err(problem(
            422,
            "invalid_journey",
            "Invalid Journey",
            "journey definition failed validation",
        )
        .with_errors(errors))
    }
}

async fn create_journey(
    State(state): State<AppState>,
    headers: HeaderMap,
    bytes: Bytes,
) -> ApiResult<Response> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Admin)?;
    check_content_type(&headers, &bytes)?;
    if bytes.len() > 262_144 {
        return Err(problem(
            413,
            codes::PAYLOAD_TOO_LARGE,
            "Payload Too Large",
            "body too large",
        ));
    }
    let body = parse_json_body(&bytes)?;
    reject_unknown(&body, &DEF_FIELDS)?;
    let (name, reentry, definition) = validate_body_name(&body)?;
    check_valid(&state, &definition, &reentry).await?;
    let created_by = format!("api_key:{}", principal.api_key_id);
    let journey =
        store::create_journey(&state.pool, &name, &reentry, definition, Some(&created_by))
            .await
            .map_err(|_| {
                problem(
                    422,
                    "invalid_journey",
                    "Invalid Journey",
                    "journey could not be created",
                )
            })?;
    let mut resp = (StatusCode::CREATED, Json(eng::journey_to_json(&journey))).into_response();
    if let Ok(v) = HeaderValue::from_str(&format!("/v1/journeys/{}", journey.journey_id)) {
        resp.headers_mut().insert("location", v);
    }
    Ok(resp)
}

async fn list_journeys(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> ApiResult<Json<Value>> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Read)?;
    let status = query.get("status").map(String::as_str);
    if status.is_some_and(|s| !matches!(s, "draft" | "active" | "paused" | "archived")) {
        return Err(invalid_payload(vec![field_error(
            "status",
            codes::INVALID_PAYLOAD,
            "status is invalid",
        )]));
    }
    let limit = parse_limit(&query)?;
    let offset = decode_cursor(&query)?;
    let mut rows = store::list_journeys(&state.pool, status, offset, limit + 1)
        .await
        .map_err(|_| internal())?;
    let next_cursor = if rows.len() as i64 > limit {
        rows.truncate(limit as usize);
        Some(encode_cursor(offset + limit))
    } else {
        None
    };
    Ok(Json(serde_json::json!({
        "data": rows.iter().map(eng::journey_to_json).collect::<Vec<_>>(),
        "next_cursor": next_cursor,
    })))
}

async fn get_journey(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<Value>> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Read)?;
    let journey = load_journey(&state, id).await?;
    Ok(Json(eng::journey_to_json(&journey)))
}

async fn put_journey(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    bytes: Bytes,
) -> ApiResult<Json<Value>> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Admin)?;
    check_content_type(&headers, &bytes)?;
    if bytes.len() > 262_144 {
        return Err(problem(
            413,
            codes::PAYLOAD_TOO_LARGE,
            "Payload Too Large",
            "body too large",
        ));
    }
    let body = parse_json_body(&bytes)?;
    reject_unknown(&body, &DEF_FIELDS)?;
    let _ = load_journey(&state, id).await?;
    let (name, reentry, definition) = validate_body_name(&body)?;
    check_valid(&state, &definition, &reentry).await?;
    let created_by = format!("api_key:{}", principal.api_key_id);
    let journey = store::insert_revision(
        &state.pool,
        id,
        &name,
        &reentry,
        definition,
        Some(&created_by),
    )
    .await
    .map_err(|_| internal())?;
    Ok(Json(eng::journey_to_json(&journey)))
}

fn validation_entry(e: &FieldError) -> Value {
    serde_json::json!({"field": e.field, "path": e.field, "code": e.code, "message": e.message})
}

async fn validate_journey_route(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    _bytes: Bytes,
) -> ApiResult<Json<Value>> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Read)?;
    let journey = load_journey(&state, id).await?;
    let (errors, warnings) =
        eng::validate_journey(&state.pool, &journey.definition, &journey.reentry_policy).await;
    let valid = errors.is_empty();
    Ok(Json(serde_json::json!({
        "journey_id": journey.journey_id,
        "version": journey.version,
        "valid": valid,
        "errors": errors.iter().map(validation_entry).collect::<Vec<_>>(),
        "warnings": warnings.iter().map(validation_entry).collect::<Vec<_>>(),
    })))
}

async fn activate_journey(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    bytes: Bytes,
) -> ApiResult<Json<Value>> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Admin)?;
    check_content_type(&headers, &bytes)?;
    let body = parse_json_body(&bytes)?;
    reject_unknown(&body, &["version"])?;
    let journey = load_journey(&state, id).await?;
    let obj = body.as_object().ok_or_else(internal)?;
    let version = obj
        .get("version")
        .and_then(Value::as_i64)
        .unwrap_or(i64::from(journey.version)) as i32;
    let target = store::get_journey_version(&state.pool, id, version)
        .await
        .map_err(|_| internal())?
        .ok_or_else(|| {
            invalid_payload(vec![field_error(
                "version",
                codes::INVALID_PAYLOAD,
                "unknown journey version",
            )])
        })?;
    check_valid(&state, &target.definition, &target.reentry_policy).await?;
    let _ = store::activate_journey(&state.pool, id, version)
        .await
        .map_err(|_| internal())?;
    let journey = load_journey(&state, id).await?;
    Ok(Json(eng::journey_to_json(&journey)))
}

async fn pause_journey(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    bytes: Bytes,
) -> ApiResult<Json<Value>> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Admin)?;
    check_content_type(&headers, &bytes)?;
    let body = parse_json_body(&bytes)?;
    reject_unknown(&body, &["cancel_open_runs"])?;
    let journey = load_journey(&state, id).await?;
    if journey.status == "draft" {
        return Err(problem(
            409,
            codes::JOURNEY_NOT_ACTIVE,
            "Conflict",
            "journey is not active",
        ));
    }
    let cancel_open = body
        .as_object()
        .and_then(|o| o.get("cancel_open_runs"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    store::pause_journey(&state.pool, id, cancel_open)
        .await
        .map_err(|_| internal())?;
    let journey = load_journey(&state, id).await?;
    Ok(Json(eng::journey_to_json(&journey)))
}

async fn trigger_journey(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    bytes: Bytes,
) -> ApiResult<(StatusCode, Json<Value>)> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Admin)?;
    check_content_type(&headers, &bytes)?;
    let body = parse_json_body(&bytes)?;
    reject_unknown(&body, &["user_id", "data"])?;
    let obj = body.as_object().ok_or_else(internal)?;
    let user_id = obj
        .get("user_id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    if user_id.is_empty() {
        return Err(invalid_payload(vec![field_error(
            "user_id",
            codes::INVALID_PAYLOAD,
            "user_id is required",
        )]));
    }
    let data = obj
        .get("data")
        .cloned()
        .unwrap_or_else(|| serde_json::json!({}));
    let journey = load_journey(&state, id).await?;
    let profile = seg_store::profile_status(&state.pool, &user_id)
        .await
        .map_err(|_| internal())?;
    match profile {
        None => {
            return Err(problem(
                404,
                codes::PROFILE_NOT_FOUND,
                "Not Found",
                &format!("No profile with user_id '{user_id}' exists."),
            ));
        }
        Some((_, true)) => {
            return Err(problem(
                410,
                codes::USER_ERASED,
                "Gone",
                "profile has been erased",
            ));
        }
        Some(_) => {}
    }
    if journey.status != "active" {
        return Err(problem(
            409,
            codes::JOURNEY_NOT_ACTIVE,
            "Conflict",
            "journey is not active",
        ));
    }
    let trigger_type = journey
        .definition
        .get("trigger")
        .and_then(|t| t.get("type"))
        .and_then(Value::as_str)
        .unwrap_or("");
    if trigger_type != "api" {
        return Err(problem(
            409,
            "journey_trigger_mismatch",
            "Conflict",
            "journey trigger is not api",
        ));
    }
    let active = store::get_active_journey(&state.pool, id)
        .await
        .map_err(|_| internal())?
        .ok_or_else(|| {
            problem(
                409,
                codes::JOURNEY_NOT_ACTIVE,
                "Conflict",
                "journey is not active",
            )
        })?;
    let run = eng::try_create_run(&state.pool, &active, &user_id, "api", data)
        .await
        .map_err(|_| internal())?
        .ok_or_else(|| {
            problem(
                409,
                "journey_reentry_blocked",
                "Conflict",
                "re-entry policy blocks a new run",
            )
        })?;
    Ok((StatusCode::ACCEPTED, Json(eng::run_to_json(&run))))
}

async fn list_runs(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    Query(query): Query<HashMap<String, String>>,
) -> ApiResult<Json<Value>> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Read)?;
    let _ = load_journey(&state, id).await?;
    let limit = parse_limit(&query)?;
    let offset = decode_cursor(&query)?;
    let status = query.get("status").map(String::as_str);
    let user_id = query.get("user_id").map(String::as_str);
    let mut rows = store::list_runs(&state.pool, id, status, user_id, offset, limit + 1)
        .await
        .map_err(|_| internal())?;
    let next_cursor = if rows.len() as i64 > limit {
        rows.truncate(limit as usize);
        Some(encode_cursor(offset + limit))
    } else {
        None
    };
    Ok(Json(serde_json::json!({
        "data": rows.iter().map(eng::run_to_json).collect::<Vec<_>>(),
        "next_cursor": next_cursor,
    })))
}

async fn get_run(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(run_id): Path<Uuid>,
) -> ApiResult<Json<Value>> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Read)?;
    let run = store::get_run(&state.pool, run_id)
        .await
        .map_err(|_| internal())?
        .ok_or_else(|| {
            problem(
                404,
                "journey_run_not_found",
                "Not Found",
                &format!("No journey run with run_id '{run_id}' exists."),
            )
        })?;
    Ok(Json(eng::run_to_json(&run)))
}

async fn cancel_run(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(run_id): Path<Uuid>,
    bytes: Bytes,
) -> ApiResult<Json<Value>> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Admin)?;
    check_content_type(&headers, &bytes)?;
    let body = parse_json_body(&bytes)?;
    reject_unknown(&body, &["reason"])?;
    let _run = store::get_run(&state.pool, run_id)
        .await
        .map_err(|_| internal())?
        .ok_or_else(|| {
            problem(
                404,
                "journey_run_not_found",
                "Not Found",
                &format!("No journey run with run_id '{run_id}' exists."),
            )
        })?;
    if body
        .as_object()
        .and_then(|o| o.get("reason"))
        .and_then(Value::as_str)
        .is_some_and(|r| r.chars().count() > 500)
    {
        return Err(invalid_payload(vec![field_error(
            "reason",
            codes::INVALID_PAYLOAD,
            "reason must be at most 500 characters",
        )]));
    }
    let cancelled = store::cancel_run(&state.pool, run_id, "cancelled")
        .await
        .map_err(|_| internal())?;
    if !cancelled {
        return Err(problem(
            409,
            "run_not_cancellable",
            "Conflict",
            "run is already terminal",
        ));
    }
    let run = store::get_run(&state.pool, run_id)
        .await
        .map_err(|_| internal())?
        .ok_or_else(internal)?;
    Ok(Json(eng::run_to_json(&run)))
}

pub fn mount(router: Router<AppState>) -> Router<AppState> {
    router
        .route("/v1/journeys", post(create_journey).get(list_journeys))
        .route(
            "/v1/journeys/{journey_id}",
            get(get_journey).put(put_journey),
        )
        .route(
            "/v1/journeys/{journey_id}/validate",
            post(validate_journey_route),
        )
        .route("/v1/journeys/{journey_id}/activate", post(activate_journey))
        .route("/v1/journeys/{journey_id}/pause", post(pause_journey))
        .route("/v1/journeys/{journey_id}/trigger", post(trigger_journey))
        .route("/v1/journeys/{journey_id}/runs", get(list_runs))
        .route("/v1/journey-runs/{run_id}", get(get_run))
        .route("/v1/journey-runs/{run_id}/cancel", post(cancel_run))
}
