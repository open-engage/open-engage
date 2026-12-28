//! Segment handlers (§7.4): CRUD, preview, members (GET list + CSV upload),
//! snapshot, reconcile, export create/poll. Ported from the axum handlers in
//! `apps/api/src/routes/segments.rs`; engine/storage calls are unchanged.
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
            &["name", "description", "kind", "rule", "idempotency_key"],
        )?;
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
        let description = obj
            .get("description")
            .and_then(Value::as_str)
            .map(str::to_string);
        if description
            .as_deref()
            .is_some_and(|d| d.chars().count() > 1000)
        {
            errors.push(field_error(
                "description",
                codes::INVALID_PAYLOAD,
                "description must be at most 1000 characters",
            ));
        }
        let kind = obj.get("kind").and_then(Value::as_str).unwrap_or("dynamic");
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
        let rule = obj.get("rule").cloned().filter(|v| !v.is_null());
        if kind == "dynamic" {
            match &rule {
                None => {
                    return Err(pd_invalid_payload(vec![field_error(
                        "rule",
                        codes::INVALID_PAYLOAD,
                        "rule is required for dynamic segments",
                    )]));
                }
                Some(r) => {
                    let errs = eng::validate_rule(r);
                    if !errs.is_empty() {
                        return Err(pd_problem(
                            422,
                            codes::INVALID_RULE,
                            "Invalid Segment Rule",
                            "segment rule failed validation",
                        )
                        .with_errors(errs));
                    }
                }
            }
        } else if rule.is_some() {
            return Err(pd_invalid_payload(vec![field_error(
                "rule",
                codes::INVALID_PAYLOAD,
                "static segments have no rule",
            )]));
        }
        let created_by = principal.actor.clone();
        let svc = services().await.map_err(|_| pd_internal())?;
        let seg = store::create_segment(
            &svc.pool,
            name,
            description.as_deref(),
            kind,
            rule,
            Some(&created_by),
        )
        .await
        .map_err(|_| {
            pd_problem(
                422,
                codes::INVALID_PAYLOAD,
                "Invalid Payload",
                "segment could not be created",
            )
        })?;
        if kind == "dynamic" {
            let payload =
                serde_json::json!({"segment_id": seg.segment_id, "rule_version": seg.rule_version});
            let dedupe = format!("segment-reconcile:{}:{}", seg.segment_id, seg.rule_version);
            let _ =
                store::enqueue_job(&svc.pool, "segment.reconcile", payload, Some(&dedupe)).await;
        }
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
        authorize(&request, Scope::Admin)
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
        reject_unknown(&body, &["name", "description", "rule"])?;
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
        if name.is_some_and(|n| n.is_empty() || n.chars().count() > 200) {
            return Err(pd_invalid_payload(vec![field_error(
                "name",
                codes::INVALID_PAYLOAD,
                "name must be 1-200 characters",
            )]));
        }
        let description_present = obj.contains_key("description");
        let description = if description_present {
            Some(
                obj.get("description")
                    .and_then(Value::as_str)
                    .map(str::to_string),
            )
        } else {
            None
        };
        let mut rule_to_set: Option<Value> = None;
        let mut rule_changed = false;
        let mut new_version = seg.rule_version;
        if let Some(rule) = obj.get("rule").filter(|v| !v.is_null()) {
            if seg.kind == "static" {
                return Err(pd_invalid_payload(vec![field_error(
                    "rule",
                    codes::INVALID_PAYLOAD,
                    "static segments have no rule",
                )]));
            }
            let errs = eng::validate_rule(rule);
            if !errs.is_empty() {
                return Err(pd_problem(
                    422,
                    codes::INVALID_RULE,
                    "Invalid Segment Rule",
                    "segment rule failed validation",
                )
                .with_errors(errs));
            }
            if seg.rule.as_ref() != Some(rule) {
                rule_changed = true;
                new_version = seg.rule_version + 1;
                rule_to_set = Some(rule.clone());
            }
        }
        let updated = store::update_segment(
            &svc.pool,
            id,
            name,
            description,
            rule_to_set,
            new_version,
            rule_changed,
        )
        .await
        .map_err(|_| pd_internal())?;
        if rule_changed {
            let payload = serde_json::json!({"segment_id": id, "rule_version": new_version});
            let dedupe = format!("segment-reconcile:{id}:{new_version}");
            let _ =
                store::enqueue_job(&svc.pool, "segment.reconcile", payload, Some(&dedupe)).await;
        }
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
        authorize(&request, Scope::Admin)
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
        let _ = store::delete_segment(&svc.pool, id)
            .await
            .map_err(|_| pd_internal())?;
        Ok(Response::new(StatusCode::NO_CONTENT))
    })
    .await
}

async fn preview_segment(Params(params): Params<SegmentPath>, request: Request) -> Response {
    respond(async move {
        authorize(&request, Scope::Read)
            .await
            .map_err(pd_auth_problem)?;
        require_content_type(&request, "application/json")?;
        let body = parse_json_body(body_bytes(&request))?;
        reject_unknown(&body, &["limit", "estimate", "rule"])?;
        let obj = body.as_object().ok_or_else(pd_internal)?;
        let limit = obj.get("limit").and_then(Value::as_i64).unwrap_or(10);
        if !(1..=50).contains(&limit) {
            return Err(pd_invalid_payload(vec![field_error(
                "limit",
                codes::INVALID_PAYLOAD,
                "limit must be between 1 and 50",
            )]));
        }
        if let Some(rule) = obj.get("rule").filter(|v| !v.is_null()) {
            let errs = eng::validate_rule(rule);
            if !errs.is_empty() {
                return Err(pd_problem(
                    422,
                    codes::INVALID_RULE,
                    "Invalid Segment Rule",
                    "segment rule failed validation",
                )
                .with_errors(errs));
            }
        }
        let estimate = obj
            .get("estimate")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let id = params.segment_id;
        let svc = services().await.map_err(|_| pd_internal())?;
        let seg = load_segment(&svc.pool, id).await?;
        let sample_rows = store::list_members(&svc.pool, id, 0, limit, true)
            .await
            .map_err(|_| pd_internal())?;
        let count = store::count_members(&svc.pool, id)
            .await
            .map_err(|_| pd_internal())?;
        let (count_exact, job_id) = if estimate {
            let payload = serde_json::json!({"segment_id": id, "rule_version": seg.rule_version});
            let dedupe = format!("segment-preview:{}:{}", id, Uuid::now_v7());
            let job = store::enqueue_job(&svc.pool, "segment.reconcile", payload, Some(&dedupe))
                .await
                .map_err(|_| pd_internal())?;
            (false, Some(job.to_string()))
        } else {
            (seg.member_count_exact, None)
        };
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
                "evaluated_at": seg.evaluated_at.map(eng::rfc3339),
                "reconciled_at": seg.reconciled_at.map(eng::rfc3339),
                "freshness_slo": format!("{}s", seg.freshness_slo_secs),
                "count": count,
                "count_exact": count_exact,
                "estimate": estimate,
                "job_id": job_id,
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
        let bytes = body_bytes(&request).to_vec();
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
        let text = String::from_utf8(bytes).map_err(|_| {
            pd_invalid_payload(vec![field_error(
                "",
                codes::INVALID_PAYLOAD,
                "csv body must be utf-8",
            )])
        })?;
        let rows_preview = eng::parse_static_csv(&text).map_err(|_| {
            pd_invalid_payload(vec![field_error(
                "user_id",
                codes::INVALID_PAYLOAD,
                "missing user_id header",
            )])
        })?;
        if rows_preview.len() > 100_000 {
            return Err(pd_invalid_payload(vec![field_error(
                "",
                codes::INVALID_PAYLOAD,
                "csv exceeds 100000 rows",
            )]));
        }
        let outcome = eng::import_static_members(&svc.pool, &seg, &text)
            .await
            .map_err(|_| pd_internal())?;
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
        let snap = store::snapshot_segment(&svc.pool, id, &name, Some(&created_by))
            .await
            .map_err(|_| {
                pd_problem(
                    422,
                    codes::INVALID_PAYLOAD,
                    "Invalid Payload",
                    "snapshot could not be created",
                )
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
        let run_id = store::create_run(&svc.pool, id, "reconcile", seg.rule_version)
            .await
            .map_err(|_| pd_internal())?;
        let payload =
            serde_json::json!({"segment_id": id, "rule_version": seg.rule_version, "run_id": run_id});
        let _ = store::enqueue_job(&svc.pool, "segment.reconcile", payload, None).await;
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
