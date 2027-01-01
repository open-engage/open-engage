//! Segment handlers (§7.4): CRUD, preview, members (GET list + CSV upload),
//! snapshot, reconciliation and exports.
#![allow(clippy::result_large_err)]

use laravel::http::middleware::LimitBody;
use laravel::prelude::*;
use open_engage_contracts::{ProblemDetails, codes};
use open_engage_domain::Scope;
use open_engage_engine::segments as eng;
use open_engage_storage::segments as store;
use serde::Deserialize;
use serde_json::Value;
use uuid::Uuid;

use super::common::{
    ApiResult, body_bytes, encode_offset_cursor, field_error, json_resp_location, offset_cursor,
    parse_json_body, parse_limit_range, pd_auth_problem, pd_internal, pd_invalid_payload,
    pd_problem, query_map, reject_unknown, request_id, require_content_type, respond,
};
use crate::http::auth::authorize;
use crate::services::services;

#[derive(Deserialize)]
struct SegmentPath {
    segment_id: Uuid,
}

#[derive(Deserialize)]
struct SegmentExportPath {
    segment_id: Uuid,
    export_id: Uuid,
}

fn not_found(code: &str, detail: String) -> ProblemDetails {
    pd_problem(404, code, "Not Found", &detail)
}

async fn load_segment(pool: &sqlx::PgPool, id: Uuid) -> ApiResult<store::Segment> {
    store::get_segment(pool, id)
        .await
        .map_err(|_| pd_internal())?
        .ok_or_else(|| {
            not_found(
                codes::SEGMENT_NOT_FOUND,
                format!("No segment with segment_id '{id}' exists."),
            )
        })
}

fn validate_rule(rule: &Value) -> ApiResult<()> {
    let errors = eng::validate_rule(rule);
    if errors.is_empty() {
        return Ok(());
    }
    Err(pd_problem(
        422,
        codes::INVALID_RULE,
        "Invalid Segment Rule",
        "segment rule failed validation",
    )
    .with_errors(errors))
}

fn preview_engine_error(error: open_engage_engine::EngineError) -> ProblemDetails {
    match error {
        open_engage_engine::EngineError::InvalidInput(message) => pd_problem(
            422,
            codes::INVALID_RULE,
            "Invalid Segment Rule",
            "segment rule failed validation",
        )
        .with_errors(vec![field_error("rule", codes::INVALID_RULE, &message)]),
        other => ProblemDetails::from(other),
    }
}

fn validate_description(value: Option<&Value>) -> ApiResult<Option<Option<String>>> {
    match value {
        None => Ok(None),
        Some(Value::Null) => Ok(Some(None)),
        Some(Value::String(text)) if text.chars().count() <= 1000 => Ok(Some(Some(text.clone()))),
        _ => Err(pd_invalid_payload(vec![field_error(
            "description",
            codes::INVALID_PAYLOAD,
            "description must be null or a string of at most 1000 characters",
        )])),
    }
}

const PLANNER_MODES: [&str; 3] = ["inherit", "legacy", "planned"];

fn parse_planner_mode(value: Option<&Value>) -> ApiResult<Option<&'static str>> {
    let Some(value) = value else {
        return Ok(None);
    };
    value
        .as_str()
        .and_then(|text| PLANNER_MODES.iter().copied().find(|mode| *mode == text))
        .map(Some)
        .ok_or_else(|| {
            pd_invalid_payload(vec![field_error(
                "planner_mode",
                codes::INVALID_PAYLOAD,
                "planner_mode must be inherit, legacy or planned",
            )])
        })
}

const EXPIRY_MODES: [&str; 3] = ["inherit", "legacy", "due"];

fn parse_expiry_mode(value: Option<&Value>) -> ApiResult<Option<&'static str>> {
    let Some(value) = value else {
        return Ok(None);
    };
    value
        .as_str()
        .and_then(|text| EXPIRY_MODES.iter().copied().find(|mode| *mode == text))
        .map(Some)
        .ok_or_else(|| {
            pd_invalid_payload(vec![field_error(
                "expiry_mode",
                codes::INVALID_PAYLOAD,
                "expiry_mode must be inherit, legacy or due",
            )])
        })
}

fn write_error(error: open_engage_storage::StorageError) -> ProblemDetails {
    if let open_engage_storage::StorageError::Db(sqlx::Error::Database(cause)) = &error
        && cause.constraint() == Some("segment_defs_name_uidx")
    {
        return pd_invalid_payload(vec![field_error(
            "name",
            codes::INVALID_PAYLOAD,
            "segment name is already in use",
        )]);
    }
    tracing::warn!(%error,"segment write failed");
    pd_internal()
}

async fn create_segment(request: Request) -> Response {
    respond(async move {
        let principal = authorize(&request, Scope::Admin)
            .await
            .map_err(pd_auth_problem)?;
        require_content_type(&request, "application/json")?;
        let bytes = body_bytes(&request);
        if bytes.len() > 1_048_576 {
            return Err(pd_problem(
                413,
                codes::PAYLOAD_TOO_LARGE,
                "Payload Too Large",
                "body too large",
            ));
        }
        let body = parse_json_body(bytes)?;
        reject_unknown(
            &body,
            &[
                "name",
                "description",
                "kind",
                "rule",
                "idempotency_key",
                "planner_mode",
                "expiry_mode",
            ],
        )?;
        let obj = body.as_object().ok_or_else(pd_internal)?;
        let mut errors = Vec::new();
        let name = obj.get("name").and_then(Value::as_str).unwrap_or("");
        if name.trim().is_empty() || name.chars().count() > 200 {
            errors.push(field_error(
                "name",
                codes::INVALID_PAYLOAD,
                "name is required and must be 1-200 characters",
            ));
        }
        let description = validate_description(obj.get("description"))?.flatten();
        let kind = obj
            .get("kind")
            .map_or("dynamic", |k| k.as_str().unwrap_or_default());
        if kind != "dynamic" && kind != "static" {
            errors.push(field_error(
                "kind",
                codes::INVALID_PAYLOAD,
                "kind must be dynamic or static",
            ));
        }
        if !errors.is_empty() {
            return Err(pd_invalid_payload(errors));
        }
        let planner_mode = parse_planner_mode(obj.get("planner_mode"))?;
        let expiry_mode = parse_expiry_mode(obj.get("expiry_mode"))?;
        let rule = obj.get("rule").cloned().filter(|v| !v.is_null());
        if kind == "dynamic" {
            let rule = rule.as_ref().ok_or_else(|| {
                pd_invalid_payload(vec![field_error(
                    "rule",
                    codes::INVALID_PAYLOAD,
                    "rule is required for dynamic segments",
                )])
            })?;
            validate_rule(rule)?;
        } else if let Some(rule) = rule.as_ref() {
            // kind=static with a rule is a frozen snapshot capture.
            validate_rule(rule)?;
        }
        let created_by = principal.actor.clone();
        let svc = services().await.map_err(|_| pd_internal())?;
        let seg = store::create_segment_with_modes(
            &svc.pool,
            name,
            description.as_deref(),
            kind,
            rule,
            planner_mode,
            expiry_mode,
            Some(&created_by),
        )
        .await
        .map_err(write_error)?;
        Ok(json_resp_location(
            201,
            eng::segment_to_json(&seg),
            Some(format!("/v1/segments/{}", seg.segment_id)),
        ))
    })
    .await
}

async fn list_segments(request: Request) -> Response {
    respond(async move {
        authorize(&request, Scope::Read)
            .await
            .map_err(pd_auth_problem)?;
        let query = query_map(&request);
        let kind = query.get("kind").map(String::as_str);
        if kind.is_some_and(|k| k != "dynamic" && k != "static") {
            return Err(pd_invalid_payload(vec![field_error(
                "kind",
                codes::INVALID_PAYLOAD,
                "kind must be dynamic or static",
            )]));
        }
        let limit = parse_limit_range(&query, 50, 200)?;
        let offset = offset_cursor(&query)?;
        let q = query.get("q").map(String::as_str);
        let svc = services().await.map_err(|_| pd_internal())?;
        let mut rows = store::list_segments(&svc.pool, kind, q, offset, limit + 1)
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
                "data": rows.iter().map(eng::segment_to_json).collect::<Vec<_>>(),
                "next_cursor": next_cursor,
            }),
            None,
        ))
    })
    .await
}

async fn get_segment(Params(params): Params<SegmentPath>, request: Request) -> Response {
    respond(async move {
        authorize(&request, Scope::Read)
            .await
            .map_err(pd_auth_problem)?;
        let svc = services().await.map_err(|_| pd_internal())?;
        let seg = load_segment(&svc.pool, params.segment_id).await?;
        Ok(json_resp_location(200, eng::segment_to_json(&seg), None))
    })
    .await
}

async fn patch_segment(Params(params): Params<SegmentPath>, request: Request) -> Response {
    respond(async move {
        let principal = authorize(&request, Scope::Admin)
            .await
            .map_err(pd_auth_problem)?;
        require_content_type(&request, "application/json")?;
        let bytes = body_bytes(&request);
        if bytes.len() > 1_048_576 {
            return Err(pd_problem(
                413,
                codes::PAYLOAD_TOO_LARGE,
                "Payload Too Large",
                "body too large",
            ));
        }
        let body = parse_json_body(bytes)?;
        reject_unknown(
            &body,
            &["name", "description", "rule", "planner_mode", "expiry_mode"],
        )?;
        let id = params.segment_id;
        let svc = services().await.map_err(|_| pd_internal())?;
        let seg = load_segment(&svc.pool, id).await?;
        let obj = body.as_object().ok_or_else(pd_internal)?;
        if obj.is_empty() {
            return Err(pd_invalid_payload(vec![field_error(
                "",
                codes::INVALID_PAYLOAD,
                "at least one field is required",
            )]));
        }
        let name = obj.get("name").and_then(Value::as_str);
        if obj.contains_key("name")
            && name.is_none_or(|n| n.trim().is_empty() || n.chars().count() > 200)
        {
            return Err(pd_invalid_payload(vec![field_error(
                "name",
                codes::INVALID_PAYLOAD,
                "name must be 1-200 characters",
            )]));
        }
        let description = validate_description(obj.get("description"))?;
        let planner_mode = parse_planner_mode(obj.get("planner_mode"))?;
        let expiry_mode = parse_expiry_mode(obj.get("expiry_mode"))?;
        if seg.kind == "dynamic" && obj.get("rule").is_some_and(Value::is_null) {
            return Err(pd_invalid_payload(vec![field_error(
                "rule",
                codes::INVALID_PAYLOAD,
                "dynamic segments require a rule",
            )]));
        }
        let rule_to_set = obj.get("rule").filter(|v| !v.is_null());
        if let Some(rule) = rule_to_set {
            if seg.kind == "static" {
                return Err(pd_invalid_payload(vec![field_error(
                    "rule",
                    codes::INVALID_PAYLOAD,
                    "static segments have no rule",
                )]));
            }
            validate_rule(rule)?;
        }
        let updated = store::update_segment_with_modes(
            &svc.pool,
            id,
            name,
            description,
            rule_to_set.cloned(),
            planner_mode,
            expiry_mode,
            Some(&principal.actor),
        )
        .await
        .map_err(write_error)?;
        Ok(json_resp_location(
            200,
            eng::segment_to_json(&updated),
            None,
        ))
    })
    .await
}

async fn delete_segment(Params(params): Params<SegmentPath>, request: Request) -> Response {
    respond(async move {
        let principal = authorize(&request, Scope::Admin)
            .await
            .map_err(pd_auth_problem)?;
        let id = params.segment_id;
        let svc = services().await.map_err(|_| pd_internal())?;
        let _ = load_segment(&svc.pool, id).await?;
        if store::segment_in_use(&svc.pool, id)
            .await
            .map_err(|_| pd_internal())?
        {
            return Err(pd_problem(
                409,
                "segment_in_use",
                "Conflict",
                "segment is referenced by an active journey",
            ));
        }
        store::delete_segment(&svc.pool, id, &principal.actor)
            .await
            .map_err(|_| pd_internal())?;
        Ok(Response::new(StatusCode::NO_CONTENT))
    })
    .await
}

async fn preview_segment(Params(params): Params<SegmentPath>, request: Request) -> Response {
    preview(request, Some(params.segment_id)).await
}

async fn preview_draft(request: Request) -> Response {
    preview(request, None).await
}

async fn preview(request: Request, segment_id: Option<Uuid>) -> Response {
    respond(async move {
        authorize(&request, Scope::Read)
            .await
            .map_err(pd_auth_problem)?;
        require_content_type(&request, "application/json")?;
        let body = parse_json_body(body_bytes(&request))?;
        reject_unknown(&body, &["limit", "estimate", "rule"])?;
        let obj = body.as_object().ok_or_else(pd_internal)?;
        let limit = obj.get("limit").map_or(10, |v| v.as_i64().unwrap_or(0));
        if !(1..=50).contains(&limit) {
            return Err(pd_invalid_payload(vec![field_error(
                "limit",
                codes::INVALID_PAYLOAD,
                "limit must be between 1 and 50",
            )]));
        }
        if let Some(rule) = obj.get("rule").filter(|v| !v.is_null()) {
            validate_rule(rule)?;
        }
        let svc = services().await.map_err(|_| pd_internal())?;
        let segment = match segment_id {
            Some(id) => Some(load_segment(&svc.pool, id).await?),
            None => None,
        };
        let estimate = match obj.get("estimate") {
            Some(Value::Bool(b)) => *b,
            None => false,
            _ => {
                return Err(pd_invalid_payload(vec![field_error(
                    "estimate",
                    codes::INVALID_PAYLOAD,
                    "estimate must be boolean",
                )]));
            }
        };
        if let Some(rule) = obj.get("rule").filter(|v| !v.is_null()) {
            if estimate {
                return Err(pd_invalid_payload(vec![field_error(
                    "estimate",
                    codes::INVALID_PAYLOAD,
                    "estimate requires a saved audience without a rule override",
                )]));
            }
            let mode = match &segment {
                Some(seg) => eng::resolve_evaluator_mode(&seg.planner_mode, eng::evaluator_mode())
                    .map_err(preview_engine_error)?,
                None => eng::evaluator_mode(),
            };
            let keys = crate::http::handlers::common::identity_keys(svc).await;
            let mut result =
                eng::preview_rule_with_mode(&svc.pool, &keys, rule, limit as usize, mode)
                    .await
                    .map_err(preview_engine_error)?;
            if let Some(seg) = segment {
                result["segment_id"] = serde_json::json!(seg.segment_id);
                result["rule_version"] = seg.rule_version.into();
                result["mode"] = seg.mode.into();
                result["freshness_slo"] = format!("{}s", seg.freshness_slo_secs).into();
                result["evaluated_at"] = serde_json::json!(chrono::Utc::now());
                result["reconciled_at"] = Value::Null;
            }
            return Ok(json_resp_location(200, result, None));
        }
        let seg = segment.ok_or_else(|| {
            pd_invalid_payload(vec![field_error(
                "rule",
                codes::INVALID_PAYLOAD,
                "draft preview requires a rule",
            )])
        })?;
        let id = seg.segment_id;
        let sample_rows = store::list_members(&svc.pool, id, 0, limit, true)
            .await
            .map_err(|_| pd_internal())?;
        // Preview is strictly read-only for every role and flag combination.
        // Counts describe materialized membership, not a live promise.
        let count = if estimate {
            seg.member_count
        } else {
            store::count_members(&svc.pool, id)
                .await
                .map_err(|_| pd_internal())?
        };
        let count_exact = seg.is_ready();
        let sample: Vec<Value> = sample_rows
            .iter()
            .map(|m| {
                serde_json::json!({
                    "user_id": m.user_id,
                    "attributes": m.attributes.clone().unwrap_or_else(|| serde_json::json!({})),
                    "matched_at": eng::rfc3339(m.matched_at),
                })
            })
            .collect();
        Ok(json_resp_location(
            200,
            serde_json::json!({
                "segment_id": id,
                "rule_version": seg.rule_version,
                "mode": seg.mode,
                "membership_origin": seg.membership_origin,
                "membership_status": seg.membership_status,
                "captured_at": seg.captured_at.map(eng::rfc3339),
                "evaluated_at": seg.evaluated_at.map(eng::rfc3339),
                "reconciled_at": seg.reconciled_at.map(eng::rfc3339),
                "freshness_slo": format!("{}s", seg.freshness_slo_secs),
                "count": count,
                "count_exact": count_exact,
                "count_basis": "materialized_membership",
                "estimate": estimate,
                "job_id": Value::Null,
                "sample": sample,
            }),
            None,
        ))
    })
    .await
}

async fn list_members(Params(params): Params<SegmentPath>, request: Request) -> Response {
    respond(async move {
        authorize(&request, Scope::Read)
            .await
            .map_err(pd_auth_problem)?;
        let id = params.segment_id;
        let svc = services().await.map_err(|_| pd_internal())?;
        let _ = load_segment(&svc.pool, id).await?;
        let query = query_map(&request);
        let limit = parse_limit_range(&query, 50, 200)?;
        let offset = offset_cursor(&query)?;
        let mut rows = store::list_members(&svc.pool, id, offset, limit + 1, false)
            .await
            .map_err(|_| pd_internal())?;
        let next_cursor = if rows.len() as i64 > limit {
            rows.truncate(limit as usize);
            Some(encode_offset_cursor(offset + limit))
        } else {
            None
        };
        let data: Vec<Value> = rows
            .iter()
            .map(|m| {
                serde_json::json!({
                    "segment_id": m.segment_id,
                    "user_id": m.user_id,
                    "rule_version": m.rule_version,
                    "source": m.source,
                    "matched_at": eng::rfc3339(m.matched_at),
                    "evaluated_at": eng::rfc3339(m.evaluated_at),
                })
            })
            .collect();
        Ok(json_resp_location(
            200,
            serde_json::json!({"data": data, "next_cursor": next_cursor}),
            None,
        ))
    })
    .await
}

async fn upload_members(Params(params): Params<SegmentPath>, request: Request) -> Response {
    respond(async move {
        authorize(&request, Scope::Admin)
            .await
            .map_err(pd_auth_problem)?;
        require_content_type(&request, "text/csv")?;
        // Raw CSV body, as in axum (not multipart): Request::content() is
        // the exact byte body for non-multipart content types.
        let bytes = body_bytes(&request);
        if bytes.len() > 5_242_880 {
            return Err(pd_problem(
                413,
                codes::PAYLOAD_TOO_LARGE,
                "Payload Too Large",
                "body too large",
            ));
        }
        let id = params.segment_id;
        let svc = services().await.map_err(|_| pd_internal())?;
        let seg = load_segment(&svc.pool, id).await?;
        if seg.kind != "static" {
            return Err(pd_problem(
                422,
                "segment_not_static",
                "Segment Not Static",
                "CSV members upload requires a static segment",
            ));
        }
        if seg.membership_origin == "snapshot" {
            return Err(pd_problem(
                409,
                "segment_frozen",
                "Segment Frozen",
                "snapshot membership is immutable",
            ));
        }
        let text = std::str::from_utf8(bytes).map_err(|_| {
            pd_invalid_payload(vec![field_error(
                "",
                codes::INVALID_PAYLOAD,
                "csv body must be utf-8",
            )])
        })?;
        let outcome = eng::import_static_members(&svc.pool, &seg, text)
            .await
            .map_err(|err| match err {
                open_engage_engine::EngineError::InvalidInput(message) =>
                    pd_invalid_payload(vec![field_error("user_id",codes::INVALID_PAYLOAD,&message)]),
                open_engage_engine::EngineError::Storage(
                    open_engage_storage::StorageError::Conflict(message)
                ) => {
                    let (status, code, detail) = if message.starts_with("segment_frozen") {
                        (409, "segment_frozen", "snapshot membership is immutable")
                    } else if message.starts_with("segment_not_static") {
                        (422, "segment_not_static", "CSV members upload requires a static segment")
                    } else {
                        (409, "conflict", "segment membership conflict")
                    };
                    pd_problem(status, code, "Segment Conflict", detail)
                }
                _ => pd_internal(),
            })?;
        let errors: Vec<Value> = outcome
            .errors
            .iter()
            .map(|e| serde_json::json!({"index": e.index, "field": e.field, "code": e.code, "message": e.message}))
            .collect();
        Ok(json_resp_location(
            202,
            serde_json::json!({
                "request_id": request_id(&request),
                "segment_id": id,
                "received": outcome.received,
                "accepted": outcome.accepted,
                "duplicates": outcome.duplicates,
                "rejected": outcome.rejected,
                "errors": errors,
            }),
            None,
        ))
    })
    .await
}

async fn snapshot_segment(Params(params): Params<SegmentPath>, request: Request) -> Response {
    respond(async move {
        let principal = authorize(&request, Scope::Admin)
            .await
            .map_err(pd_auth_problem)?;
        require_content_type(&request, "application/json")?;
        let body = parse_json_body(body_bytes(&request))?;
        reject_unknown(&body, &["name"])?;
        let id = params.segment_id;
        let svc = services().await.map_err(|_| pd_internal())?;
        let seg = load_segment(&svc.pool, id).await?;
        if seg.kind != "dynamic" {
            return Err(pd_problem(
                422,
                "segment_not_dynamic",
                "Segment Not Dynamic",
                "snapshot requires a dynamic segment",
            ));
        }
        if !seg.is_ready() {
            return Err(pd_problem(
                409,
                "segment_not_ready",
                "Segment Not Ready",
                &format!(
                    "Segment {} rule version {} has not completed evaluation.",
                    seg.segment_id, seg.rule_version
                ),
            ));
        }
        let obj = body.as_object().ok_or_else(pd_internal)?;
        let name = match obj.get("name").and_then(Value::as_str) {
            Some(n) if !n.is_empty() && n.chars().count() <= 200 => n.to_string(),
            Some(_) => {
                return Err(pd_invalid_payload(vec![field_error(
                    "name",
                    codes::INVALID_PAYLOAD,
                    "name must be 1-200 characters",
                )]));
            }
            None => format!("{} snapshot {}", seg.name, eng::rfc3339(chrono::Utc::now())),
        };
        let created_by = principal.actor.clone();
        let snap = eng::SnapshotService::new(&svc.pool)
            .snapshot_membership(id, &name, Some(&created_by))
            .await
            .map_err(|error| match error {
                open_engage_engine::EngineError::Storage(
                    open_engage_storage::StorageError::Conflict(message),
                ) => {
                    if message.starts_with("segment_not_ready") {
                        pd_problem(
                            409,
                            "segment_not_ready",
                            "Segment Not Ready",
                            &format!(
                                "Segment {} rule version {} has not completed evaluation.",
                                id, seg.rule_version
                            ),
                        )
                    } else if message.starts_with("segment_not_dynamic") {
                        pd_problem(
                            422,
                            "segment_not_dynamic",
                            "Segment Not Dynamic",
                            "snapshot requires a dynamic segment",
                        )
                    } else {
                        pd_problem(409, "conflict", "Conflict", "snapshot could not be created")
                    }
                }
                open_engage_engine::EngineError::Storage(
                    open_engage_storage::StorageError::Db(sqlx::Error::Database(cause)),
                ) if cause.constraint() == Some("segment_defs_name_uidx") => {
                    pd_invalid_payload(vec![field_error(
                        "name",
                        "invalid_payload",
                        "segment name is already in use",
                    )])
                }
                _ => pd_internal(),
            })?;
        Ok(json_resp_location(
            201,
            eng::segment_to_json(&snap),
            Some(format!("/v1/segments/{}", snap.segment_id)),
        ))
    })
    .await
}

async fn reconcile_segment(Params(params): Params<SegmentPath>, request: Request) -> Response {
    respond(async move {
        authorize(&request, Scope::Admin)
            .await
            .map_err(pd_auth_problem)?;
        let id = params.segment_id;
        let svc = services().await.map_err(|_| pd_internal())?;
        let seg = load_segment(&svc.pool, id).await?;
        if seg.kind != "dynamic" || seg.membership_origin != "dynamic" {
            return Err(pd_problem(
                409,
                "segment_not_dynamic",
                "Segment Not Dynamic",
                "only dynamic segments can be reconciled",
            ));
        }
        let (run_id, _) =
            store::request_reconcile(&svc.pool, id)
                .await
                .map_err(|error| match error {
                    open_engage_storage::StorageError::Conflict(_) => pd_problem(
                        409,
                        "segment_not_dynamic",
                        "Segment Not Dynamic",
                        "only dynamic segments can be reconciled",
                    ),
                    _ => pd_internal(),
                })?;
        Ok(json_resp_location(
            202,
            serde_json::json!({"run_id": run_id, "segment_id": id, "status": "queued"}),
            None,
        ))
    })
    .await
}

async fn create_export(Params(params): Params<SegmentPath>, request: Request) -> Response {
    respond(async move {
        let principal = authorize(&request, Scope::Admin)
            .await
            .map_err(pd_auth_problem)?;
        require_content_type(&request, "application/json")?;
        let body = parse_json_body(body_bytes(&request))?;
        reject_unknown(&body, &["format"])?;
        let obj = body.as_object().ok_or_else(pd_internal)?;
        let format = obj.get("format").and_then(Value::as_str).unwrap_or("csv");
        if format != "csv" {
            return Err(pd_invalid_payload(vec![field_error(
                "format",
                codes::INVALID_PAYLOAD,
                "only csv is supported",
            )]));
        }
        let id = params.segment_id;
        let svc = services().await.map_err(|_| pd_internal())?;
        let _ = load_segment(&svc.pool, id).await?;
        let created_by = principal.actor.clone();
        let export = store::create_export(
            &svc.pool,
            "segment_members",
            serde_json::json!({"segment_id": id, "format": "csv"}),
            Some(&created_by),
        )
        .await
        .map_err(|_| pd_internal())?;
        Ok(json_resp_location(202, eng::export_to_json(&export), None))
    })
    .await
}

async fn poll_export(Params(params): Params<SegmentExportPath>, request: Request) -> Response {
    respond(async move {
        authorize(&request, Scope::Read)
            .await
            .map_err(pd_auth_problem)?;
        let segment_id = params.segment_id;
        let export_id = params.export_id;
        let svc = services().await.map_err(|_| pd_internal())?;
        let _ = load_segment(&svc.pool, segment_id).await?;
        let export = store::get_export(&svc.pool, export_id)
            .await
            .map_err(|_| pd_internal())?
            .filter(|e| {
                e.params.get("segment_id").and_then(Value::as_str)
                    == Some(segment_id.to_string().as_str())
                    && e.kind == "segment_members"
            })
            .ok_or_else(|| {
                not_found(
                    codes::EXPORT_NOT_FOUND,
                    format!("No export with export_id '{export_id}' exists."),
                )
            })?;
        Ok(json_resp_location(200, eng::export_to_json(&export), None))
    })
    .await
}

pub fn register(route: &mut Router) {
    route.post("/segments", create_segment);
    route.get("/segments", list_segments);
    route.post("/segments/preview", preview_draft);
    route.get("/segments/{segment_id}", get_segment);
    route.patch("/segments/{segment_id}", patch_segment);
    route.delete("/segments/{segment_id}", delete_segment);
    route.post("/segments/{segment_id}/preview", preview_segment);
    route.get("/segments/{segment_id}/members", list_members);
    route
        .post("/segments/{segment_id}/members", upload_members)
        .middleware(LimitBody::bytes(5_300_000));
    route.post("/segments/{segment_id}/snapshot", snapshot_segment);
    route.post("/segments/{segment_id}/reconcile", reconcile_segment);
    route.post("/segments/{segment_id}/export", create_export);
    route.get("/segments/{segment_id}/export/{export_id}", poll_export);
}

#[cfg(test)]
mod tests {
    use super::*;
    use open_engage_engine::EngineError;

    #[test]
    fn preview_engine_error_maps_invalid_input_to_invalid_rule_problem() {
        let problem = preview_engine_error(EngineError::InvalidInput(
            "segment_plan.invalid_rule: invalid rule: boom".to_string(),
        ));
        assert_eq!(problem.status, 422);
        assert_eq!(problem.code, codes::INVALID_RULE);
        assert_eq!(problem.title, "Invalid Segment Rule");
        assert_eq!(problem.errors.len(), 1);
        assert_eq!(problem.errors[0].field, "rule");
        assert_eq!(problem.errors[0].code, codes::INVALID_RULE);
        assert!(
            problem.errors[0]
                .message
                .contains("segment_plan.invalid_rule")
        );
    }

    #[test]
    fn preview_engine_error_keeps_not_found_mapping() {
        let problem = preview_engine_error(EngineError::NotFound("missing".to_string()));
        assert_eq!(problem.status, 404);
        assert_eq!(problem.code, codes::NOT_FOUND);
    }
}
