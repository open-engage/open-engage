//! Journey handlers (§8.9): CRUD (draft revisions), validate, activate,
//! pause, API trigger, runs list/get/cancel. Ported from the axum handlers
//! in `apps/api/src/routes/journeys.rs`; engine/storage calls are unchanged.
#![allow(clippy::result_large_err)]

use laravel::container::Inject;
use laravel::prelude::*;
use open_engage_contracts::{FieldError, codes};
use open_engage_domain::Scope;
use open_engage_engine::journeys as eng;
use open_engage_storage::journeys as store;
use open_engage_storage::segments as seg_store;
use serde::Deserialize;
use serde_json::Value;
use uuid::Uuid;

use super::common::{
    ApiResult, body_bytes, check_content_type, encode_offset_cursor, field_error,
    json_resp_location, offset_cursor, parse_json_body, parse_limit, pd_auth_problem, pd_internal,
    pd_invalid_payload, pd_problem, query_map, reject_unknown, respond,
};
use crate::http::auth::authorize;
use crate::services::ServiceState;

#[derive(Deserialize)]
struct JourneyPath {
    journey_id: Uuid,
}

#[derive(Deserialize)]
struct RunPath {
    run_id: Uuid,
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
        .map_err(|_| pd_internal())?
        .ok_or_else(|| {
            pd_problem(
                404,
                codes::JOURNEY_NOT_FOUND,
                "Not Found",
                &format!("No journey with journey_id '{id}' exists."),
            )
        })
}

fn validate_body_name(body: &Value) -> ApiResult<(String, String, Value)> {
    let obj = body.as_object().ok_or_else(pd_internal)?;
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
        return Err(pd_invalid_payload(errors));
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
    let (errors, _warnings) = eng::validate_journey(pool, definition, reentry)
        .await
        .map_err(|_| pd_internal())?;
    if errors.is_empty() {
        Ok(())
    } else {
        Err(pd_problem(
            422,
            "invalid_journey",
            "Invalid Journey",
            "journey definition failed validation",
        )
        .with_errors(errors))
    }
}

/// Publish-time readiness gate: a scheduled/enter audience must have materialized
/// membership before its journey can go live. Draft saves skip this check.
async fn check_publishable(pool: &sqlx::PgPool, definition: &Value) -> ApiResult<()> {
    let Some(trigger) = definition.get("trigger") else {
        return Ok(());
    };
    let trigger_type = trigger.get("type").and_then(Value::as_str).unwrap_or("");
    if !matches!(trigger_type, "scheduled" | "segment_enter") {
        return Ok(());
    }
    let Some(segment_id) = trigger
        .get("segment_id")
        .and_then(Value::as_str)
        .and_then(|s| s.parse::<Uuid>().ok())
    else {
        return Ok(());
    };
    let row = seg_store::segment_trigger_state(pool, segment_id)
        .await
        .map_err(|_| pd_internal())?;
    let Some((_kind, status)) = row else {
        return Err(pd_problem(
            422,
            "invalid_journey",
            "Invalid Journey",
            "journey audience must exist before publishing",
        )
        .with_errors(vec![field_error(
            "trigger.segment_id",
            "journey_trigger_invalid",
            "audience not found",
        )]));
    };
    if status != "ready" {
        return Err(pd_problem(
            422,
            "invalid_journey",
            "Invalid Journey",
            "journey audience must be ready before publishing",
        )
        .with_errors(vec![field_error(
            "trigger.segment_id",
            "journey_trigger_invalid",
            &format!("audience membership is not ready (status: {status})"),
        )]));
    }
    Ok(())
}

async fn create_journey(state: Inject<ServiceState>, request: Request) -> Response {
    respond(async move {
        let principal = authorize(&request, Scope::Admin, &state)
            .await
            .map_err(pd_auth_problem)?;
        let bytes = body_bytes(&request);
        check_content_type(&request, bytes)?;
        if bytes.len() > 262_144 {
            return Err(pd_problem(
                413,
                codes::PAYLOAD_TOO_LARGE,
                "Payload Too Large",
                "body too large",
            ));
        }
        let body = parse_json_body(bytes)?;
        reject_unknown(&body, &DEF_FIELDS)?;
        let (name, reentry, definition) = validate_body_name(&body)?;
        let svc = state.get().await.map_err(|_| pd_internal())?;
        check_valid(&svc.pool, &definition, &reentry).await?;
        let created_by = principal.actor.clone();
        let journey =
            store::create_journey(&svc.pool, &name, &reentry, definition, Some(&created_by))
                .await
                .map_err(|_| {
                    pd_problem(
                        422,
                        "invalid_journey",
                        "Invalid Journey",
                        "journey could not be created",
                    )
                })?;
        Ok(json_resp_location(
            201,
            eng::journey_to_json(&journey),
            Some(format!("/v1/journeys/{}", journey.journey_id)),
        ))
    })
    .await
}

async fn list_journeys(state: Inject<ServiceState>, request: Request) -> Response {
    respond(async move {
        authorize(&request, Scope::Read, &state)
            .await
            .map_err(pd_auth_problem)?;
        let query = query_map(&request);
        let status = query.get("status").map(String::as_str);
        if status.is_some_and(|s| !matches!(s, "draft" | "active" | "paused" | "archived")) {
            return Err(pd_invalid_payload(vec![field_error(
                "status",
                codes::INVALID_PAYLOAD,
                "status is invalid",
            )]));
        }
        let limit = parse_limit(&query)?;
        let offset = offset_cursor(&query)?;
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let mut rows = store::list_journeys(&svc.pool, status, offset, limit + 1)
            .await
            .map_err(|_| pd_internal())?;
        let next_cursor = if rows.len() as i64 > limit {
            rows.truncate(limit as usize);
            Some(encode_offset_cursor(offset + limit))
        } else {
            None
        };
        Ok(json_resp_location(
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

async fn get_journey(
    Params(params): Params<JourneyPath>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    respond(async move {
        authorize(&request, Scope::Read, &state)
            .await
            .map_err(pd_auth_problem)?;
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let journey = load_journey(&svc.pool, params.journey_id).await?;
        Ok(json_resp_location(
            200,
            eng::journey_to_json(&journey),
            None,
        ))
    })
    .await
}

async fn put_journey(
    Params(params): Params<JourneyPath>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    respond(async move {
        let principal = authorize(&request, Scope::Admin, &state)
            .await
            .map_err(pd_auth_problem)?;
        let bytes = body_bytes(&request);
        check_content_type(&request, bytes)?;
        if bytes.len() > 262_144 {
            return Err(pd_problem(
                413,
                codes::PAYLOAD_TOO_LARGE,
                "Payload Too Large",
                "body too large",
            ));
        }
        let body = parse_json_body(bytes)?;
        reject_unknown(&body, &DEF_FIELDS)?;
        let id = params.journey_id;
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let _ = load_journey(&svc.pool, id).await?;
        let (name, reentry, definition) = validate_body_name(&body)?;
        // PUT is the draft-save path: incomplete graphs persist as revisions
        // with validation problems surfaced by the validate/activate routes
        // instead of rejecting intermediate work. Activation re-validates.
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
        .map_err(|_| pd_internal())?;
        Ok(json_resp_location(
            200,
            eng::journey_to_json(&journey),
            None,
        ))
    })
    .await
}

fn validation_entry(e: &FieldError) -> Value {
    serde_json::json!({"field": e.field, "path": e.field, "code": e.code, "message": e.message})
}

async fn validate_journey_route(
    Params(params): Params<JourneyPath>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    respond(async move {
        authorize(&request, Scope::Read, &state)
            .await
            .map_err(pd_auth_problem)?;
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let journey = load_journey(&svc.pool, params.journey_id).await?;
        let (errors, warnings) =
            eng::validate_journey(&svc.pool, &journey.definition, &journey.reentry_policy)
                .await
                .map_err(|_| pd_internal())?;
        let valid = errors.is_empty();
        Ok(json_resp_location(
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

async fn activate_journey(
    Params(params): Params<JourneyPath>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    respond(async move {
        authorize(&request, Scope::Admin, &state)
            .await
            .map_err(pd_auth_problem)?;
        let bytes = body_bytes(&request);
        check_content_type(&request, bytes)?;
        let body = parse_json_body(bytes)?;
        reject_unknown(&body, &["version"])?;
        let id = params.journey_id;
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let journey = load_journey(&svc.pool, id).await?;
        let obj = body.as_object().ok_or_else(pd_internal)?;
        let version = obj
            .get("version")
            .and_then(Value::as_i64)
            .unwrap_or(i64::from(journey.version)) as i32;
        if version != journey.version {
            return Err(pd_problem(
                409,
                "journey_version_conflict",
                "Conflict",
                "journey has a newer revision; validate and publish the current version",
            ));
        }
        if journey.status == "active" && journey.active_version == Some(version) {
            return Ok(json_resp_location(
                200,
                eng::journey_to_json(&journey),
                None,
            ));
        }
        let target = store::get_journey_version(&svc.pool, id, version)
            .await
            .map_err(|_| pd_internal())?
            .ok_or_else(|| {
                pd_invalid_payload(vec![field_error(
                    "version",
                    codes::INVALID_PAYLOAD,
                    "unknown journey version",
                )])
            })?;
        check_valid(&svc.pool, &target.definition, &target.reentry_policy).await?;
        check_publishable(&svc.pool, &target.definition).await?;
        let _ = store::activate_journey(&svc.pool, id, version)
            .await
            .map_err(|_| pd_internal())?;
        let journey = load_journey(&svc.pool, id).await?;
        Ok(json_resp_location(
            200,
            eng::journey_to_json(&journey),
            None,
        ))
    })
    .await
}

async fn pause_journey(
    Params(params): Params<JourneyPath>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    respond(async move {
        authorize(&request, Scope::Admin, &state)
            .await
            .map_err(pd_auth_problem)?;
        let bytes = body_bytes(&request);
        check_content_type(&request, bytes)?;
        let body = parse_json_body(bytes)?;
        reject_unknown(&body, &["cancel_open_runs"])?;
        let id = params.journey_id;
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let journey = load_journey(&svc.pool, id).await?;
        if journey.status == "draft" {
            return Err(pd_problem(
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
            .map_err(|_| pd_internal())?;
        let journey = load_journey(&svc.pool, id).await?;
        Ok(json_resp_location(
            200,
            eng::journey_to_json(&journey),
            None,
        ))
    })
    .await
}

async fn trigger_journey(
    Params(params): Params<JourneyPath>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    respond(async move {
        authorize(&request, Scope::Admin, &state)
            .await
            .map_err(pd_auth_problem)?;
        let bytes = body_bytes(&request);
        check_content_type(&request, bytes)?;
        let body = parse_json_body(bytes)?;
        reject_unknown(&body, &["user_id", "data"])?;
        let obj = body.as_object().ok_or_else(pd_internal)?;
        let user_id = obj
            .get("user_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        if user_id.is_empty() {
            return Err(pd_invalid_payload(vec![field_error(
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
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let journey = load_journey(&svc.pool, id).await?;
        let profile = seg_store::profile_status(&svc.pool, &user_id)
            .await
            .map_err(|_| pd_internal())?;
        match profile {
            None => {
                return Err(pd_problem(
                    404,
                    codes::PROFILE_NOT_FOUND,
                    "Not Found",
                    &format!("No profile with user_id '{user_id}' exists."),
                ));
            }
            Some((_, true)) => {
                return Err(pd_problem(
                    410,
                    codes::USER_ERASED,
                    "Gone",
                    "profile has been erased",
                ));
            }
            Some(_) => {}
        }
        if journey.status != "active" {
            return Err(pd_problem(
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
            return Err(pd_problem(
                409,
                "journey_trigger_mismatch",
                "Conflict",
                "journey trigger is not api",
            ));
        }
        let active = store::get_active_journey(&svc.pool, id)
            .await
            .map_err(|_| pd_internal())?
            .ok_or_else(|| {
                pd_problem(
                    409,
                    codes::JOURNEY_NOT_ACTIVE,
                    "Conflict",
                    "journey is not active",
                )
            })?;
        let run = eng::try_create_run(&svc.pool, &active, &user_id, "api", data)
            .await
            .map_err(|_| pd_internal())?
            .ok_or_else(|| {
                pd_problem(
                    409,
                    "journey_reentry_blocked",
                    "Conflict",
                    "re-entry policy blocks a new run",
                )
            })?;
        Ok(json_resp_location(202, eng::run_to_json(&run), None))
    })
    .await
}

async fn list_runs(
    Params(params): Params<JourneyPath>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    respond(async move {
        authorize(&request, Scope::Read, &state)
            .await
            .map_err(pd_auth_problem)?;
        let id = params.journey_id;
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let _ = load_journey(&svc.pool, id).await?;
        let query = query_map(&request);
        let limit = parse_limit(&query)?;
        let offset = offset_cursor(&query)?;
        let status = query.get("status").map(String::as_str);
        let user_id = query.get("user_id").map(String::as_str);
        let mut rows = store::list_runs(&svc.pool, id, status, user_id, offset, limit + 1)
            .await
            .map_err(|_| pd_internal())?;
        let next_cursor = if rows.len() as i64 > limit {
            rows.truncate(limit as usize);
            Some(encode_offset_cursor(offset + limit))
        } else {
            None
        };
        Ok(json_resp_location(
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

async fn get_run(
    Params(params): Params<RunPath>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    respond(async move {
        authorize(&request, Scope::Read, &state)
            .await
            .map_err(pd_auth_problem)?;
        let run_id = params.run_id;
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let run = store::get_run(&svc.pool, run_id)
            .await
            .map_err(|_| pd_internal())?
            .ok_or_else(|| {
                pd_problem(
                    404,
                    "journey_run_not_found",
                    "Not Found",
                    &format!("No journey run with run_id '{run_id}' exists."),
                )
            })?;
        Ok(json_resp_location(200, eng::run_to_json(&run), None))
    })
    .await
}

async fn cancel_run(
    Params(params): Params<RunPath>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    respond(async move {
        authorize(&request, Scope::Admin, &state)
            .await
            .map_err(pd_auth_problem)?;
        let bytes = body_bytes(&request);
        check_content_type(&request, bytes)?;
        let body = parse_json_body(bytes)?;
        reject_unknown(&body, &["reason"])?;
        let run_id = params.run_id;
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let _run = store::get_run(&svc.pool, run_id)
            .await
            .map_err(|_| pd_internal())?
            .ok_or_else(|| {
                pd_problem(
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
            return Err(pd_invalid_payload(vec![field_error(
                "reason",
                codes::INVALID_PAYLOAD,
                "reason must be at most 500 characters",
            )]));
        }
        let cancelled = store::cancel_run(&svc.pool, run_id, "cancelled")
            .await
            .map_err(|_| pd_internal())?;
        if !cancelled {
            return Err(pd_problem(
                409,
                "run_not_cancellable",
                "Conflict",
                "run is already terminal",
            ));
        }
        let run = store::get_run(&svc.pool, run_id)
            .await
            .map_err(|_| pd_internal())?
            .ok_or_else(pd_internal)?;
        Ok(json_resp_location(200, eng::run_to_json(&run), None))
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
