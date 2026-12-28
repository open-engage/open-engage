//! Segment routes (§7.4): CRUD, preview, members (GET list + CSV upload),
//! snapshot, reconcile, export create/poll.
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
use open_engage_engine::segments as eng;
use open_engage_storage::segments as store;
use serde_json::Value;
use std::collections::HashMap;
use uuid::Uuid;

use crate::{authenticate, internal, require_scope, AppState};

type ApiResult<T> = std::result::Result<T, ProblemDetails>;

fn problem(status: u16, code: &str, title: &str, detail: &str) -> ProblemDetails {
    ProblemDetails::new(status, code, title, detail)
}

fn not_found(code: &str, detail: String) -> ProblemDetails {
    problem(404, code, "Not Found", &detail)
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

fn req_id(headers: &HeaderMap) -> String {
    headers
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .filter(|s| {
            !s.is_empty()
                && s.len() <= 128
                && s.chars()
                    .all(|c| c.is_ascii_alphanumeric() || "._:-".contains(c))
        })
        .map(str::to_string)
        .unwrap_or_else(|| Uuid::now_v7().to_string())
}

fn check_content_type(headers: &HeaderMap, want: &str) -> ApiResult<()> {
    let ct = headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if ct
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .eq_ignore_ascii_case(want)
    {
        Ok(())
    } else {
        Err(problem(
            415,
            "unsupported_media_type",
            "Unsupported Media Type",
            &format!("expected {want}"),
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

fn parse_limit(query: &HashMap<String, String>, default: i64, max: i64) -> ApiResult<i64> {
    let raw = match query.get("limit") {
        Some(v) => v.clone(),
        None => return Ok(default),
    };
    match raw.parse::<i64>() {
        Ok(n) if n >= 1 && n <= max => Ok(n),
        _ => Err(invalid_payload(vec![field_error(
            "limit",
            codes::INVALID_PAYLOAD,
            &format!("limit must be between 1 and {max}"),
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

fn json_response(status: StatusCode, value: Value, location: Option<String>) -> Response {
    let mut resp = (status, Json(value)).into_response();
    if let Some(loc) = location {
        if let Ok(v) = HeaderValue::from_str(&loc) {
            resp.headers_mut().insert("location", v);
        }
    }
    resp
}

async fn load_segment(state: &AppState, id: Uuid) -> ApiResult<store::Segment> {
    store::get_segment(&state.pool, id)
        .await
        .map_err(|_| internal())?
        .ok_or_else(|| {
            not_found(
                codes::SEGMENT_NOT_FOUND,
                format!("No segment with segment_id '{id}' exists."),
            )
        })
}

async fn create_segment(
    State(state): State<AppState>,
    headers: HeaderMap,
    bytes: Bytes,
) -> ApiResult<Response> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Admin)?;
    check_content_type(&headers, "application/json")?;
    if bytes.len() > 1_048_576 {
        return Err(problem(
            413,
            codes::PAYLOAD_TOO_LARGE,
            "Payload Too Large",
            "body too large",
        ));
    }
    let body = parse_json_body(&bytes)?;
    reject_unknown(
        &body,
        &["name", "description", "kind", "rule", "idempotency_key"],
    )?;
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
        return Err(invalid_payload(errors));
    }
    let rule = obj.get("rule").cloned().filter(|v| !v.is_null());
    if kind == "dynamic" {
        match &rule {
            None => {
                return Err(invalid_payload(vec![field_error(
                    "rule",
                    codes::INVALID_PAYLOAD,
                    "rule is required for dynamic segments",
                )]));
            }
            Some(r) => {
                let errs = eng::validate_rule(r);
                if !errs.is_empty() {
                    return Err(problem(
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
        return Err(invalid_payload(vec![field_error(
            "rule",
            codes::INVALID_PAYLOAD,
            "static segments have no rule",
        )]));
    }
    let created_by = format!("api_key:{}", principal.api_key_id);
    let seg = store::create_segment(
        &state.pool,
        name,
        description.as_deref(),
        kind,
        rule,
        Some(&created_by),
    )
    .await
    .map_err(|_| {
        problem(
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
        let _ = store::enqueue_job(&state.pool, "segment.reconcile", payload, Some(&dedupe)).await;
    }
    Ok(json_response(
        StatusCode::CREATED,
        eng::segment_to_json(&seg),
        Some(format!("/v1/segments/{}", seg.segment_id)),
    ))
}

async fn list_segments(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> ApiResult<Json<Value>> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Read)?;
    let kind = query.get("kind").map(String::as_str);
    if kind.is_some_and(|k| k != "dynamic" && k != "static") {
        return Err(invalid_payload(vec![field_error(
            "kind",
            codes::INVALID_PAYLOAD,
            "kind must be dynamic or static",
        )]));
    }
    let limit = parse_limit(&query, 50, 200)?;
    let offset = decode_cursor(&query)?;
    let q = query.get("q").map(String::as_str);
    let mut rows = store::list_segments(&state.pool, kind, q, offset, limit + 1)
        .await
        .map_err(|_| internal())?;
    let next_cursor = if rows.len() as i64 > limit {
        rows.truncate(limit as usize);
        Some(encode_cursor(offset + limit))
    } else {
        None
    };
    Ok(Json(serde_json::json!({
        "data": rows.iter().map(eng::segment_to_json).collect::<Vec<_>>(),
        "next_cursor": next_cursor,
    })))
}

async fn get_segment(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<Value>> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Read)?;
    let seg = load_segment(&state, id).await?;
    Ok(Json(eng::segment_to_json(&seg)))
}

async fn patch_segment(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    bytes: Bytes,
) -> ApiResult<Json<Value>> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Admin)?;
    check_content_type(&headers, "application/json")?;
    if bytes.len() > 1_048_576 {
        return Err(problem(
            413,
            codes::PAYLOAD_TOO_LARGE,
            "Payload Too Large",
            "body too large",
        ));
    }
    let body = parse_json_body(&bytes)?;
    reject_unknown(&body, &["name", "description", "rule"])?;
    let seg = load_segment(&state, id).await?;
    let obj = body.as_object().ok_or_else(internal)?;
    if obj.is_empty() {
        return Err(invalid_payload(vec![field_error(
            "",
            codes::INVALID_PAYLOAD,
            "at least one field is required",
        )]));
    }
    let name = obj.get("name").and_then(Value::as_str);
    if name.is_some_and(|n| n.is_empty() || n.chars().count() > 200) {
        return Err(invalid_payload(vec![field_error(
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
            return Err(invalid_payload(vec![field_error(
                "rule",
                codes::INVALID_PAYLOAD,
                "static segments have no rule",
            )]));
        }
        let errs = eng::validate_rule(rule);
        if !errs.is_empty() {
            return Err(problem(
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
        &state.pool,
        id,
        name,
        description,
        rule_to_set,
        new_version,
        rule_changed,
    )
    .await
    .map_err(|_| internal())?;
    if rule_changed {
        let payload = serde_json::json!({"segment_id": id, "rule_version": new_version});
        let dedupe = format!("segment-reconcile:{id}:{new_version}");
        let _ = store::enqueue_job(&state.pool, "segment.reconcile", payload, Some(&dedupe)).await;
    }
    Ok(Json(eng::segment_to_json(&updated)))
}

async fn delete_segment(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
) -> ApiResult<Response> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Admin)?;
    let _ = load_segment(&state, id).await?;
    if store::segment_in_use(&state.pool, id)
        .await
        .map_err(|_| internal())?
    {
        return Err(problem(
            409,
            "segment_in_use",
            "Conflict",
            "segment is referenced by an active journey",
        ));
    }
    let _ = store::delete_segment(&state.pool, id)
        .await
        .map_err(|_| internal())?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

async fn preview_segment(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    bytes: Bytes,
) -> ApiResult<Json<Value>> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Read)?;
    check_content_type(&headers, "application/json")?;
    let body = parse_json_body(&bytes)?;
    reject_unknown(&body, &["limit", "estimate", "rule"])?;
    let obj = body.as_object().ok_or_else(internal)?;
    let limit = obj.get("limit").and_then(Value::as_i64).unwrap_or(10);
    if !(1..=50).contains(&limit) {
        return Err(invalid_payload(vec![field_error(
            "limit",
            codes::INVALID_PAYLOAD,
            "limit must be between 1 and 50",
        )]));
    }
    if let Some(rule) = obj.get("rule").filter(|v| !v.is_null()) {
        let errs = eng::validate_rule(rule);
        if !errs.is_empty() {
            return Err(problem(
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
    let seg = load_segment(&state, id).await?;
    let sample_rows = store::list_members(&state.pool, id, 0, limit, true)
        .await
        .map_err(|_| internal())?;
    let count = store::count_members(&state.pool, id)
        .await
        .map_err(|_| internal())?;
    let (count_exact, job_id) = if estimate {
        let payload = serde_json::json!({"segment_id": id, "rule_version": seg.rule_version});
        let dedupe = format!("segment-preview:{}:{}", id, Uuid::now_v7());
        let job = store::enqueue_job(&state.pool, "segment.reconcile", payload, Some(&dedupe))
            .await
            .map_err(|_| internal())?;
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
    Ok(Json(serde_json::json!({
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
    })))
}

async fn list_members(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    Query(query): Query<HashMap<String, String>>,
) -> ApiResult<Json<Value>> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Read)?;
    let _ = load_segment(&state, id).await?;
    let limit = parse_limit(&query, 50, 200)?;
    let offset = decode_cursor(&query)?;
    let mut rows = store::list_members(&state.pool, id, offset, limit + 1, false)
        .await
        .map_err(|_| internal())?;
    let next_cursor = if rows.len() as i64 > limit {
        rows.truncate(limit as usize);
        Some(encode_cursor(offset + limit))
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
    Ok(Json(
        serde_json::json!({"data": data, "next_cursor": next_cursor}),
    ))
}

async fn upload_members(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    bytes: Bytes,
) -> ApiResult<(StatusCode, Json<Value>)> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Admin)?;
    check_content_type(&headers, "text/csv")?;
    if bytes.len() > 5_242_880 {
        return Err(problem(
            413,
            codes::PAYLOAD_TOO_LARGE,
            "Payload Too Large",
            "body too large",
        ));
    }
    let seg = load_segment(&state, id).await?;
    if seg.kind != "static" {
        return Err(problem(
            422,
            "segment_not_static",
            "Segment Not Static",
            "CSV members upload requires a static segment",
        ));
    }
    let text = String::from_utf8(bytes.to_vec()).map_err(|_| {
        invalid_payload(vec![field_error(
            "",
            codes::INVALID_PAYLOAD,
            "csv body must be utf-8",
        )])
    })?;
    let rows_preview = eng::parse_static_csv(&text).map_err(|_| {
        invalid_payload(vec![field_error(
            "user_id",
            codes::INVALID_PAYLOAD,
            "missing user_id header",
        )])
    })?;
    if rows_preview.len() > 100_000 {
        return Err(invalid_payload(vec![field_error(
            "",
            codes::INVALID_PAYLOAD,
            "csv exceeds 100000 rows",
        )]));
    }
    let outcome = eng::import_static_members(&state.pool, &seg, &text)
        .await
        .map_err(|_| internal())?;
    let errors: Vec<Value> = outcome
        .errors
        .iter()
        .map(|e| serde_json::json!({"index": e.index, "field": e.field, "code": e.code, "message": e.message}))
        .collect();
    Ok((
        StatusCode::ACCEPTED,
        Json(serde_json::json!({
            "request_id": req_id(&headers),
            "segment_id": id,
            "received": outcome.received,
            "accepted": outcome.accepted,
            "duplicates": outcome.duplicates,
            "rejected": outcome.rejected,
            "errors": errors,
        })),
    ))
}

async fn snapshot_segment(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    bytes: Bytes,
) -> ApiResult<Response> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Admin)?;
    check_content_type(&headers, "application/json")?;
    let body = parse_json_body(&bytes)?;
    reject_unknown(&body, &["name"])?;
    let seg = load_segment(&state, id).await?;
    if seg.kind != "dynamic" {
        return Err(problem(
            422,
            "segment_not_dynamic",
            "Segment Not Dynamic",
            "snapshot requires a dynamic segment",
        ));
    }
    let obj = body.as_object().ok_or_else(internal)?;
    let name = match obj.get("name").and_then(Value::as_str) {
        Some(n) if !n.is_empty() && n.chars().count() <= 200 => n.to_string(),
        Some(_) => {
            return Err(invalid_payload(vec![field_error(
                "name",
                codes::INVALID_PAYLOAD,
                "name must be 1-200 characters",
            )]));
        }
        None => format!("{} snapshot {}", seg.name, eng::rfc3339(chrono::Utc::now())),
    };
    let created_by = format!("api_key:{}", principal.api_key_id);
    let snap = store::snapshot_segment(&state.pool, id, &name, Some(&created_by))
        .await
        .map_err(|_| {
            problem(
                422,
                codes::INVALID_PAYLOAD,
                "Invalid Payload",
                "snapshot could not be created",
            )
        })?;
    Ok(json_response(
        StatusCode::CREATED,
        eng::segment_to_json(&snap),
        Some(format!("/v1/segments/{}", snap.segment_id)),
    ))
}

async fn reconcile_segment(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    _bytes: Bytes,
) -> ApiResult<(StatusCode, Json<Value>)> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Admin)?;
    let seg = load_segment(&state, id).await?;
    let run_id = store::create_run(&state.pool, id, "reconcile", seg.rule_version)
        .await
        .map_err(|_| internal())?;
    let payload =
        serde_json::json!({"segment_id": id, "rule_version": seg.rule_version, "run_id": run_id});
    let _ = store::enqueue_job(&state.pool, "segment.reconcile", payload, None).await;
    Ok((
        StatusCode::ACCEPTED,
        Json(serde_json::json!({"run_id": run_id, "segment_id": id, "status": "queued"})),
    ))
}

async fn create_export(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    bytes: Bytes,
) -> ApiResult<(StatusCode, Json<Value>)> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Admin)?;
    check_content_type(&headers, "application/json")?;
    let body = parse_json_body(&bytes)?;
    reject_unknown(&body, &["format"])?;
    let obj = body.as_object().ok_or_else(internal)?;
    let format = obj.get("format").and_then(Value::as_str).unwrap_or("csv");
    if format != "csv" {
        return Err(invalid_payload(vec![field_error(
            "format",
            codes::INVALID_PAYLOAD,
            "only csv is supported",
        )]));
    }
    let _ = load_segment(&state, id).await?;
    let created_by = format!("api_key:{}", principal.api_key_id);
    let export = store::create_export(
        &state.pool,
        "segment_members",
        serde_json::json!({"segment_id": id, "format": "csv"}),
        Some(&created_by),
    )
    .await
    .map_err(|_| internal())?;
    Ok((StatusCode::ACCEPTED, Json(eng::export_to_json(&export))))
}

async fn poll_export(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((segment_id, export_id)): Path<(Uuid, Uuid)>,
) -> ApiResult<Json<Value>> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Read)?;
    let _ = load_segment(&state, segment_id).await?;
    let export = store::get_export(&state.pool, export_id)
        .await
        .map_err(|_| internal())?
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
    Ok(Json(eng::export_to_json(&export)))
}

pub fn mount(router: Router<AppState>) -> Router<AppState> {
    router
        .route("/v1/segments", post(create_segment).get(list_segments))
        .route(
            "/v1/segments/{segment_id}",
            get(get_segment).patch(patch_segment).delete(delete_segment),
        )
        .route("/v1/segments/{segment_id}/preview", post(preview_segment))
        .route(
            "/v1/segments/{segment_id}/members",
            get(list_members).post(upload_members),
        )
        .route("/v1/segments/{segment_id}/snapshot", post(snapshot_segment))
        .route(
            "/v1/segments/{segment_id}/reconcile",
            post(reconcile_segment),
        )
        .route("/v1/segments/{segment_id}/export", post(create_export))
        .route(
            "/v1/segments/{segment_id}/export/{export_id}",
            get(poll_export),
        )
        .layer(axum::extract::DefaultBodyLimit::max(5_300_000))
}
