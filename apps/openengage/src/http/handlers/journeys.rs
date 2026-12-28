//! Journey handlers (§8.9): CRUD (draft revisions), validate, activate,
//! pause, API trigger, runs list/get/cancel. Ported from the axum handlers
//! in `apps/api/src/routes/journeys.rs`; engine/storage calls are unchanged.
#![allow(clippy::result_large_err)]

use std::collections::HashMap;
use std::future::Future;

use laravel::prelude::*;
use open_engage_contracts::{FieldError, ProblemDetails, codes};
use open_engage_domain::Scope;
use open_engage_engine::journeys as eng;
use open_engage_storage::journeys as store;
use open_engage_storage::segments as seg_store;
use serde::Deserialize;
use serde_json::Value;
use uuid::Uuid;

use super::problem_response;
use crate::http::auth::authorize;
use crate::services::services;

type ApiResult<T> = std::result::Result<T, ProblemDetails>;

#[derive(Deserialize)]
struct JourneyPath {
    journey_id: Uuid,
}

#[derive(Deserialize)]
struct RunPath {
    run_id: Uuid,
}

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

/// `authorize` errors carry the axum status/detail; map them back to the
/// same Problem Details bodies the axum app emitted.
fn auth_problem(error: laravel::Error) -> ProblemDetails {
    match error.status().as_u16() {
        401 => problem(401, codes::UNAUTHORIZED, "Unauthorized", &error.to_string()),
        403 => problem(
            403,
            codes::INSUFFICIENT_SCOPE,
            "Forbidden",
            &error.to_string(),
        ),
        _ => internal(),
    }
}

fn problem_to_response(problem: ProblemDetails) -> Response {
    if problem.errors.is_empty() {
        problem_response(
            problem.status,
            &problem.code,
            &problem.title,
            &problem.detail,
        )
    } else {
        let status = problem.status;
        Response::new(Json(problem))
            .with_status(status)
            .with_header("content-type", "application/problem+json")
    }
}

async fn respond<F>(inner: F) -> Response
where
    F: Future<Output = ApiResult<Response>>,
{
    match inner.await {
        Ok(response) => response,
        Err(problem) => problem_to_response(problem),
    }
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

fn check_content_type(request: &Request, bytes: &[u8]) -> ApiResult<()> {
    if bytes.is_empty() {
        return Ok(());
    }
    let ct = request.header("content-type").unwrap_or("");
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

fn body_bytes(request: &Request) -> &[u8] {
    request.content().map_or(&[], |b| b.as_ref())
}

fn parse_json_body(bytes: &[u8]) -> ApiResult<Value> {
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

// The axum handlers used base64 STANDARD over the decimal offset; this app
// has no direct base64 dependency, so the (tiny) codec lives here.
const B64_ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn encode_cursor(offset: i64) -> String {
    let bytes = offset.to_string().into_bytes();
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0];
        let b1 = chunk.get(1).copied().unwrap_or(0);
        let b2 = chunk.get(2).copied().unwrap_or(0);
        let n = u32::from_be_bytes([0, b0, b1, b2]);
        out.push(B64_ALPHABET[(n >> 18) as usize & 63] as char);
        out.push(B64_ALPHABET[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 {
            B64_ALPHABET[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            B64_ALPHABET[n as usize & 63] as char
        } else {
            '='
        });
    }
    out
}

fn b64_value(byte: u8) -> Option<u32> {
    match byte {
        b'A'..=b'Z' => Some(u32::from(byte - b'A')),
        b'a'..=b'z' => Some(u32::from(byte - b'a') + 26),
        b'0'..=b'9' => Some(u32::from(byte - b'0') + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    }
}

fn decode_cursor(query: &HashMap<String, String>) -> ApiResult<i64> {
    let malformed = || {
        problem(
            422,
            codes::INVALID_CURSOR,
            "Invalid Cursor",
            "cursor is malformed",
        )
    };
    let Some(c) = query.get("cursor") else {
        return Ok(0);
    };
    let bytes = c.as_bytes();
    if bytes.len() % 4 != 0 {
        return Err(malformed());
    }
    let mut decoded: Vec<u8> = Vec::new();
    for (index, chunk) in bytes.chunks(4).enumerate() {
        let padding = chunk.iter().filter(|b| **b == b'=').count();
        let last = (index + 1) * 4 == bytes.len();
        if padding > 0 && (!last || padding > 2 || chunk[2] == b'=' && padding != 2) {
            return Err(malformed());
        }
        let mut values = [0u32; 4];
        for (slot, byte) in chunk.iter().enumerate() {
            if *byte == b'=' {
                values[slot] = 0;
            } else {
                values[slot] = b64_value(*byte).ok_or_else(malformed)?;
            }
        }
        let n = (values[0] << 18) | (values[1] << 12) | (values[2] << 6) | values[3];
        decoded.push((n >> 16) as u8);
        if padding < 2 {
            decoded.push((n >> 8) as u8);
        }
        if padding < 1 {
            decoded.push(n as u8);
        }
    }
    let text = String::from_utf8(decoded).map_err(|_| malformed())?;
    text.parse::<i64>().map_err(|_| malformed())
}

fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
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
                        out.push((hi << 4) | lo);
                        i += 3;
                    }
                    _ => {
                        out.push(bytes[i]);
                        i += 1;
                    }
                }
            }
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Query parameters as the axum `Query<HashMap<String, String>>` saw them.
fn query_map(request: &Request) -> HashMap<String, String> {
    let mut query = HashMap::new();
    for pair in request.uri().query().unwrap_or("").split('&') {
        if pair.is_empty() {
            continue;
        }
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        query.insert(percent_decode(key), percent_decode(value));
    }
    query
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

async fn load_journey(pool: &sqlx::PgPool, id: Uuid) -> ApiResult<store::Journey> {
    store::get_journey(pool, id)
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

async fn check_valid(pool: &sqlx::PgPool, definition: &Value, reentry: &str) -> ApiResult<()> {
    let (errors, _warnings) = eng::validate_journey(pool, definition, reentry).await;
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

fn json_response(status: u16, value: Value, location: Option<String>) -> Response {
    let response = Response::new(Json(value)).with_status(status);
    match location {
        Some(loc) => response.with_header("location", loc),
        None => response,
    }
}

async fn create_journey(request: Request) -> Response {
    respond(async move {
        let principal = authorize(&request, Scope::Admin)
            .await
            .map_err(auth_problem)?;
        let bytes = body_bytes(&request);
        check_content_type(&request, bytes)?;
        if bytes.len() > 262_144 {
            return Err(problem(
                413,
                codes::PAYLOAD_TOO_LARGE,
                "Payload Too Large",
                "body too large",
            ));
        }
        let body = parse_json_body(bytes)?;
        reject_unknown(&body, &DEF_FIELDS)?;
        let (name, reentry, definition) = validate_body_name(&body)?;
        let svc = services().await.map_err(|_| internal())?;
        check_valid(&svc.pool, &definition, &reentry).await?;
        let created_by = principal.actor.clone();
        let journey =
            store::create_journey(&svc.pool, &name, &reentry, definition, Some(&created_by))
                .await
                .map_err(|_| {
                    problem(
                        422,
                        "invalid_journey",
                        "Invalid Journey",
                        "journey could not be created",
                    )
                })?;
        Ok(json_response(
            201,
            eng::journey_to_json(&journey),
            Some(format!("/v1/journeys/{}", journey.journey_id)),
        ))
    })
    .await
}

async fn list_journeys(request: Request) -> Response {
    respond(async move {
        authorize(&request, Scope::Read)
            .await
            .map_err(auth_problem)?;
        let query = query_map(&request);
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
        let svc = services().await.map_err(|_| internal())?;
        let mut rows = store::list_journeys(&svc.pool, status, offset, limit + 1)
            .await
            .map_err(|_| internal())?;
        let next_cursor = if rows.len() as i64 > limit {
            rows.truncate(limit as usize);
            Some(encode_cursor(offset + limit))
        } else {
            None
        };
        Ok(json_response(
            200,
            serde_json::json!({
                "data": rows.iter().map(eng::journey_to_json).collect::<Vec<_>>(),
                "next_cursor": next_cursor,
            }),
            None,
        ))
    })
    .await
}

async fn get_journey(Params(params): Params<JourneyPath>, request: Request) -> Response {
    respond(async move {
        authorize(&request, Scope::Read)
            .await
            .map_err(auth_problem)?;
        let svc = services().await.map_err(|_| internal())?;
        let journey = load_journey(&svc.pool, params.journey_id).await?;
        Ok(json_response(200, eng::journey_to_json(&journey), None))
    })
    .await
}

async fn put_journey(Params(params): Params<JourneyPath>, request: Request) -> Response {
    respond(async move {
        let principal = authorize(&request, Scope::Admin)
            .await
            .map_err(auth_problem)?;
        let bytes = body_bytes(&request);
        check_content_type(&request, bytes)?;
        if bytes.len() > 262_144 {
            return Err(problem(
                413,
                codes::PAYLOAD_TOO_LARGE,
                "Payload Too Large",
                "body too large",
            ));
        }
        let body = parse_json_body(bytes)?;
        reject_unknown(&body, &DEF_FIELDS)?;
        let id = params.journey_id;
        let svc = services().await.map_err(|_| internal())?;
        let _ = load_journey(&svc.pool, id).await?;
        let (name, reentry, definition) = validate_body_name(&body)?;
        check_valid(&svc.pool, &definition, &reentry).await?;
        let created_by = principal.actor.clone();
        let journey = store::insert_revision(
            &svc.pool,
            id,
            &name,
            &reentry,
            definition,
            Some(&created_by),
        )
        .await
        .map_err(|_| internal())?;
        Ok(json_response(200, eng::journey_to_json(&journey), None))
    })
    .await
}

fn validation_entry(e: &FieldError) -> Value {
    serde_json::json!({"field": e.field, "path": e.field, "code": e.code, "message": e.message})
}

async fn validate_journey_route(Params(params): Params<JourneyPath>, request: Request) -> Response {
    respond(async move {
        authorize(&request, Scope::Read)
            .await
            .map_err(auth_problem)?;
        let svc = services().await.map_err(|_| internal())?;
        let journey = load_journey(&svc.pool, params.journey_id).await?;
        let (errors, warnings) =
            eng::validate_journey(&svc.pool, &journey.definition, &journey.reentry_policy).await;
        let valid = errors.is_empty();
        Ok(json_response(
            200,
            serde_json::json!({
                "journey_id": journey.journey_id,
                "version": journey.version,
                "valid": valid,
                "errors": errors.iter().map(validation_entry).collect::<Vec<_>>(),
                "warnings": warnings.iter().map(validation_entry).collect::<Vec<_>>(),
            }),
            None,
        ))
    })
    .await
}

async fn activate_journey(Params(params): Params<JourneyPath>, request: Request) -> Response {
    respond(async move {
        authorize(&request, Scope::Admin)
            .await
            .map_err(auth_problem)?;
        let bytes = body_bytes(&request);
        check_content_type(&request, bytes)?;
        let body = parse_json_body(bytes)?;
        reject_unknown(&body, &["version"])?;
        let id = params.journey_id;
        let svc = services().await.map_err(|_| internal())?;
        let journey = load_journey(&svc.pool, id).await?;
        let obj = body.as_object().ok_or_else(internal)?;
        let version = obj
            .get("version")
            .and_then(Value::as_i64)
            .unwrap_or(i64::from(journey.version)) as i32;
        let target = store::get_journey_version(&svc.pool, id, version)
            .await
            .map_err(|_| internal())?
            .ok_or_else(|| {
                invalid_payload(vec![field_error(
                    "version",
                    codes::INVALID_PAYLOAD,
                    "unknown journey version",
                )])
            })?;
        check_valid(&svc.pool, &target.definition, &target.reentry_policy).await?;
        let _ = store::activate_journey(&svc.pool, id, version)
            .await
            .map_err(|_| internal())?;
        let journey = load_journey(&svc.pool, id).await?;
        Ok(json_response(200, eng::journey_to_json(&journey), None))
    })
    .await
}

async fn pause_journey(Params(params): Params<JourneyPath>, request: Request) -> Response {
    respond(async move {
        authorize(&request, Scope::Admin)
            .await
            .map_err(auth_problem)?;
        let bytes = body_bytes(&request);
        check_content_type(&request, bytes)?;
        let body = parse_json_body(bytes)?;
        reject_unknown(&body, &["cancel_open_runs"])?;
        let id = params.journey_id;
        let svc = services().await.map_err(|_| internal())?;
        let journey = load_journey(&svc.pool, id).await?;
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
        store::pause_journey(&svc.pool, id, cancel_open)
            .await
            .map_err(|_| internal())?;
        let journey = load_journey(&svc.pool, id).await?;
        Ok(json_response(200, eng::journey_to_json(&journey), None))
    })
    .await
}

async fn trigger_journey(Params(params): Params<JourneyPath>, request: Request) -> Response {
    respond(async move {
        authorize(&request, Scope::Admin)
            .await
            .map_err(auth_problem)?;
        let bytes = body_bytes(&request);
        check_content_type(&request, bytes)?;
        let body = parse_json_body(bytes)?;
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
        let id = params.journey_id;
        let svc = services().await.map_err(|_| internal())?;
        let journey = load_journey(&svc.pool, id).await?;
        let profile = seg_store::profile_status(&svc.pool, &user_id)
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
        let active = store::get_active_journey(&svc.pool, id)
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
        let run = eng::try_create_run(&svc.pool, &active, &user_id, "api", data)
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
        Ok(json_response(202, eng::run_to_json(&run), None))
    })
    .await
}

async fn list_runs(Params(params): Params<JourneyPath>, request: Request) -> Response {
    respond(async move {
        authorize(&request, Scope::Read)
            .await
            .map_err(auth_problem)?;
        let id = params.journey_id;
        let svc = services().await.map_err(|_| internal())?;
        let _ = load_journey(&svc.pool, id).await?;
        let query = query_map(&request);
        let limit = parse_limit(&query)?;
        let offset = decode_cursor(&query)?;
        let status = query.get("status").map(String::as_str);
        let user_id = query.get("user_id").map(String::as_str);
        let mut rows = store::list_runs(&svc.pool, id, status, user_id, offset, limit + 1)
            .await
            .map_err(|_| internal())?;
        let next_cursor = if rows.len() as i64 > limit {
            rows.truncate(limit as usize);
            Some(encode_cursor(offset + limit))
        } else {
            None
        };
        Ok(json_response(
            200,
            serde_json::json!({
                "data": rows.iter().map(eng::run_to_json).collect::<Vec<_>>(),
                "next_cursor": next_cursor,
            }),
            None,
        ))
    })
    .await
}

async fn get_run(Params(params): Params<RunPath>, request: Request) -> Response {
    respond(async move {
        authorize(&request, Scope::Read)
            .await
            .map_err(auth_problem)?;
        let run_id = params.run_id;
        let svc = services().await.map_err(|_| internal())?;
        let run = store::get_run(&svc.pool, run_id)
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
        Ok(json_response(200, eng::run_to_json(&run), None))
    })
    .await
}

async fn cancel_run(Params(params): Params<RunPath>, request: Request) -> Response {
    respond(async move {
        authorize(&request, Scope::Admin)
            .await
            .map_err(auth_problem)?;
        let bytes = body_bytes(&request);
        check_content_type(&request, bytes)?;
        let body = parse_json_body(bytes)?;
        reject_unknown(&body, &["reason"])?;
        let run_id = params.run_id;
        let svc = services().await.map_err(|_| internal())?;
        let _run = store::get_run(&svc.pool, run_id)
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
        let cancelled = store::cancel_run(&svc.pool, run_id, "cancelled")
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
        let run = store::get_run(&svc.pool, run_id)
            .await
            .map_err(|_| internal())?
            .ok_or_else(internal)?;
        Ok(json_response(200, eng::run_to_json(&run), None))
    })
    .await
}

pub fn register(route: &mut Router) {
    route.post("/journeys", create_journey);
    route.get("/journeys", list_journeys);
    route.get("/journeys/{journey_id}", get_journey);
    route.put("/journeys/{journey_id}", put_journey);
    route.post("/journeys/{journey_id}/validate", validate_journey_route);
    route.post("/journeys/{journey_id}/activate", activate_journey);
    route.post("/journeys/{journey_id}/pause", pause_journey);
    route.post("/journeys/{journey_id}/trigger", trigger_journey);
    route.get("/journeys/{journey_id}/runs", list_runs);
    route.get("/journey-runs/{run_id}", get_run);
    route.post("/journey-runs/{run_id}/cancel", cancel_run);
}
