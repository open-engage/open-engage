//! privacy handlers: erasure saga API, DSAR access export, retention purge,
//! and DELETE /profiles/{user_id} (erasure create). Ported from the axum
//! `apps/api` privacy routes. Scope checks happen before any existence
//! check (SEC-022: no existence oracle); each handler preserves the axum
//! ordering (create_erasure parses the body first, DSAR/purge authorize
//! first) and status codes.

use crate::services::ServiceState;
use laravel::container::Inject;
use laravel::prelude::*;
use open_engage_contracts::{FieldError, ProblemDetails, codes};
use open_engage_domain::Scope;
use open_engage_engine::security as sec;
use open_engage_storage::retention as retention_store;
use open_engage_storage::security as store;
use serde_json::{Value, json};

use super::common::{
    authorize_scope, internal, invalid_payload, json_resp, prob, query_limit, route_param,
    svc_or_internal,
};
use crate::http::auth::Principal;

fn map_err(e: sec::SecurityError) -> Response {
    match e {
        sec::SecurityError::NotFound(code) => {
            prob(404, &code, "Not found", "No such resource exists.")
        }
        sec::SecurityError::Conflict(code) => prob(
            409,
            &code,
            "Conflict",
            "A conflicting request is in progress.",
        ),
        sec::SecurityError::Erased => {
            prob(410, codes::USER_ERASED, "Gone", "The user has been erased.")
        }
        sec::SecurityError::InvalidInput(detail) => {
            let problem = ProblemDetails::new(
                422,
                codes::INVALID_PAYLOAD,
                "Invalid payload",
                "Request body failed validation.",
            )
            .with_errors(vec![FieldError {
                field: String::new(),
                code: codes::INVALID_PAYLOAD.to_string(),
                message: detail,
            }]);
            Response::new(Json(problem))
                .with_status(422)
                .with_header("content-type", "application/problem+json")
        }
        sec::SecurityError::KdlUnavailable => prob(
            503,
            codes::SERVICE_UNAVAILABLE,
            "Service Unavailable",
            "Key ledger unavailable.",
        ),
        sec::SecurityError::Retention(retention_store::RetentionError::Conflict { code }) => prob(
            409,
            code,
            "Conflict",
            "A retention operation is in progress.",
        ),
        sec::SecurityError::Retention(error) if error.is_retryable() => prob(
            503,
            codes::SERVICE_UNAVAILABLE,
            "Service Unavailable",
            "Retention service is temporarily unavailable.",
        )
        .with_header("retry-after", "1"),
        sec::SecurityError::Retention(_) | sec::SecurityError::RetentionConfig(_) => internal(),
        _ => internal(),
    }
}

fn map_retention_admin_error(error: retention_store::RetentionError) -> Response {
    use retention_store::RetentionError;

    match error {
        RetentionError::Conflict { code } => prob(
            409,
            code,
            "Conflict",
            "A retention operation is in progress.",
        ),
        RetentionError::Validation { code, detail: _ }
            if code == "retention.legal_hold_not_found" =>
        {
            prob(
                404,
                code,
                "Not found",
                "No legal hold exists with that identifier.",
            )
        }
        RetentionError::Validation { code, detail } => {
            let problem = ProblemDetails::new(
                422,
                codes::INVALID_PAYLOAD,
                "Invalid retention policy",
                "The retention settings failed validation.",
            )
            .with_errors(vec![FieldError {
                field: String::new(),
                code: code.to_string(),
                message: detail,
            }]);
            Response::new(Json(problem))
                .with_status(422)
                .with_header("content-type", "application/problem+json")
        }
        RetentionError::Database {
            retryable: true, ..
        }
        | RetentionError::Io { .. } => prob(
            503,
            codes::SERVICE_UNAVAILABLE,
            "Service Unavailable",
            "Retention service is temporarily unavailable.",
        )
        .with_header("retry-after", "1"),
        RetentionError::StaleLease { code } => prob(
            409,
            code,
            "Conflict",
            "The retention lease is no longer active.",
        ),
        RetentionError::Database { .. } => internal(),
    }
}

/// Read the JSON body as an object, rejecting unknown keys (axum used
/// `#[serde(deny_unknown_fields)]`). Any failure is 422 invalid_payload.
fn json_object(
    request: &Request,
    allowed: &[&str],
) -> Result<serde_json::Map<String, Value>, Response> {
    let value: Value = request.json().map_err(|_| invalid_payload())?;
    let object = match value {
        Value::Object(map) => map,
        _ => return Err(invalid_payload()),
    };
    if object.keys().any(|k| !allowed.contains(&k.as_str())) {
        return Err(invalid_payload());
    }
    Ok(object)
}

fn optional_string(
    object: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<Option<String>, Response> {
    match object.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(_) => Err(invalid_payload()),
    }
}

pub fn erasure_json(req: &store::DeletionRequestRow, steps: &[store::StepRow]) -> Value {
    let canary = if req.canary_result.as_object().is_some_and(|m| m.is_empty()) {
        Value::Null
    } else {
        match &req.canary_result {
            Value::Object(_) => req.canary_result.clone(),
            _ => Value::Null,
        }
    };
    json!({
        "request_id": req.request_id.to_string(),
        "user_id": req.user_id,
        "related_user_ids": req.related_user_ids,
        "status": req.status,
        "reason": req.reason,
        "requested_by": req.requested_by,
        "requested_at": req.requested_at,
        "started_at": req.started_at,
        "key_destroyed_at": req.key_destroyed_at,
        "completed_at": req.completed_at,
        "canary_result": canary,
        "audit_bundle": req.audit_bundle,
        "error": req.error,
        "updated_at": req.updated_at,
        "steps": steps.iter().map(|s| json!({
            "step_name": s.step_name,
            "step_order": s.step_order,
            "status": s.status,
            "attempts": s.attempts,
            "result": s.result,
            "error": s.error,
            "started_at": s.started_at,
            "completed_at": s.completed_at,
            "updated_at": s.updated_at,
        })).collect::<Vec<_>>(),
    })
}

async fn create_erasure_inner(
    principal: &Principal,
    user_id: &str,
    reason: &str,
    state: &ServiceState,
) -> Result<Response, Response> {
    let svc = svc_or_internal(state).await?;
    let caller = principal.actor.clone();
    match sec::create_erasure(&svc.pool, &caller, user_id, reason).await {
        Ok((req, steps)) => Ok(json_resp(erasure_json(&req, &steps), 202)),
        Err(e) => Err(map_err(e)),
    }
}

async fn create_erasure(
    state: Inject<ServiceState>,
    request: Request,
) -> laravel::Result<Response> {
    // Axum order: body validation before authentication.
    let object = match json_object(&request, &["user_id", "reason"]) {
        Ok(o) => o,
        Err(resp) => return Ok(resp),
    };
    let user_id = match object.get("user_id") {
        Some(Value::String(s)) => s.clone(),
        _ => return Ok(invalid_payload()),
    };
    let reason = match optional_string(&object, "reason") {
        Ok(r) => r.unwrap_or_else(|| "user_request".to_string()),
        Err(resp) => return Ok(resp),
    };
    let principal = match authorize_scope(&request, Scope::PrivacyErase, &state).await {
        Ok(p) => p,
        Err(resp) => return Ok(resp),
    };
    match create_erasure_inner(&principal, &user_id, &reason, &state).await {
        Ok(resp) => Ok(resp),
        Err(resp) => Ok(resp),
    }
}

async fn list_erasures(state: Inject<ServiceState>, request: Request) -> laravel::Result<Response> {
    let principal = match authorize_scope(&request, Scope::Read, &state).await {
        Ok(p) => p,
        Err(resp) => return Ok(resp),
    };
    let _ = principal;
    let limit = match query_limit(&request) {
        Ok(n) => n,
        Err(resp) => return Ok(resp),
    };
    let svc = match svc_or_internal(&state).await {
        Ok(s) => s,
        Err(resp) => return Ok(resp),
    };
    match store::list_requests(&svc.pool, limit).await {
        Ok(rows) => {
            let data: Vec<Value> = rows.iter().map(|(r, s)| erasure_json(r, s)).collect();
            Ok(json_resp(
                json!({"data": data, "next_cursor": Value::Null}),
                200,
            ))
        }
        Err(_) => Ok(internal()),
    }
}

async fn get_erasure(state: Inject<ServiceState>, request: Request) -> laravel::Result<Response> {
    if let Err(resp) = authorize_scope(&request, Scope::Read, &state).await {
        return Ok(resp);
    }
    let request_id = route_param(&request, "request_id").to_string();
    let uuid = match uuid::Uuid::parse_str(&request_id) {
        Ok(u) => u,
        Err(_) => {
            return Ok(prob(
                404,
                "erasure_request_not_found",
                "Erasure request not found",
                "No erasure request with that request_id exists.",
            ));
        }
    };
    let svc = match svc_or_internal(&state).await {
        Ok(s) => s,
        Err(resp) => return Ok(resp),
    };
    match store::get_request(&svc.pool, uuid).await {
        Ok(Some((req, steps))) => Ok(json_resp(erasure_json(&req, &steps), 200)),
        Ok(None) => Ok(prob(
            404,
            "erasure_request_not_found",
            "Erasure request not found",
            "No erasure request with that request_id exists.",
        )),
        Err(_) => Ok(internal()),
    }
}

async fn delete_profile(
    state: Inject<ServiceState>,
    request: Request,
) -> laravel::Result<Response> {
    let principal = match authorize_scope(&request, Scope::PrivacyErase, &state).await {
        Ok(p) => p,
        Err(resp) => return Ok(resp),
    };
    let user_id = route_param(&request, "user_id").to_string();
    match create_erasure_inner(&principal, &user_id, "user_request", &state).await {
        Ok(resp) => Ok(resp),
        Err(resp) => Ok(resp),
    }
}

async fn create_dsar(state: Inject<ServiceState>, request: Request) -> laravel::Result<Response> {
    // Axum order: authentication + admin scope before body parsing.
    let principal = match authorize_scope(&request, Scope::Admin, &state).await {
        Ok(p) => p,
        Err(resp) => return Ok(resp),
    };
    let object = match json_object(&request, &["format"]) {
        Ok(o) => o,
        Err(resp) => return Ok(resp),
    };
    let format = match optional_string(&object, "format") {
        Ok(f) => f.unwrap_or_else(|| "json".to_string()),
        Err(resp) => return Ok(resp),
    };
    let user_id = route_param(&request, "user_id").to_string();
    let svc = match svc_or_internal(&state).await {
        Ok(s) => s,
        Err(resp) => return Ok(resp),
    };
    let caller = principal.actor.clone();
    match sec::create_dsar_export(&svc.pool, &caller, &user_id, &format).await {
        Ok(job) => Ok(json_resp(sec::export_info(&job), 202)),
        Err(e) => Ok(map_err(e)),
    }
}

fn export_not_found() -> Response {
    prob(
        404,
        codes::EXPORT_NOT_FOUND,
        "Export not found",
        "No export with that export_id exists.",
    )
}

async fn poll_dsar(state: Inject<ServiceState>, request: Request) -> laravel::Result<Response> {
    if let Err(resp) = authorize_scope(&request, Scope::Admin, &state).await {
        return Ok(resp);
    }
    let user_id = route_param(&request, "user_id").to_string();
    let export_id = route_param(&request, "export_id").to_string();
    let uuid = match uuid::Uuid::parse_str(&export_id) {
        Ok(u) => u,
        Err(_) => return Ok(export_not_found()),
    };
    let svc = match svc_or_internal(&state).await {
        Ok(s) => s,
        Err(resp) => return Ok(resp),
    };
    match store::get_export_job(&svc.pool, uuid).await {
        Ok(job) => match job
            .filter(|j| j.params.get("user_id").and_then(Value::as_str) == Some(user_id.as_str()))
        {
            Some(job) => Ok(json_resp(sec::export_info(&job), 200)),
            None => Ok(export_not_found()),
        },
        Err(_) => Ok(internal()),
    }
}

async fn download_export(
    state: Inject<ServiceState>,
    request: Request,
) -> laravel::Result<Response> {
    if let Err(resp) = authorize_scope(&request, Scope::Admin, &state).await {
        return Ok(resp);
    }
    let export_id = route_param(&request, "export_id").to_string();
    let uuid = match uuid::Uuid::parse_str(&export_id) {
        Ok(u) => u,
        Err(_) => return Ok(export_not_found()),
    };
    let svc = match svc_or_internal(&state).await {
        Ok(s) => s,
        Err(resp) => return Ok(resp),
    };
    let job = match store::get_export_job(&svc.pool, uuid).await {
        Ok(Some(job)) => job,
        Ok(None) => return Ok(export_not_found()),
        Err(_) => return Ok(internal()),
    };
    if let Some(exp) = job.expires_at
        && exp <= chrono::Utc::now()
    {
        return Ok(prob(
            410,
            codes::EXPORT_EXPIRED,
            "Gone",
            "The export file has expired.",
        ));
    }
    match job.status.as_str() {
        "pending" | "running" => {
            return Ok(prob(
                409,
                codes::EXPORT_NOT_READY,
                "Conflict",
                "The export is not ready yet.",
            ));
        }
        "failed" | "cancelled" => {
            return Ok(prob(
                409,
                codes::EXPORT_FAILED,
                "Conflict",
                "The export failed.",
            ));
        }
        _ => {}
    }
    let file_path = match job.file_path.clone() {
        Some(p) => p,
        None => {
            return Ok(prob(
                404,
                codes::EXPORT_NOT_FOUND,
                "Export not found",
                "No export file exists.",
            ));
        }
    };
    // file_path is server-generated (<export_id>.<ext>) in the row; never
    // concatenate a client-supplied name (SEC-013).
    let safe_name = file_path.rsplit('/').next().unwrap_or_default();
    let full = format!(
        "{}/{}",
        svc.config.export_dir.trim_end_matches('/'),
        safe_name
    );
    match tokio::fs::read(&full).await {
        Ok(bytes) => Ok(Response::new(bytes)
            .with_status(200)
            .with_header("content-type", job.content_type.clone())
            .with_header("cache-control", "no-store")),
        Err(_) => Ok(prob(
            404,
            codes::EXPORT_NOT_FOUND,
            "Export not found",
            "No export file exists.",
        )),
    }
}

async fn retention_purge_route(
    state: Inject<ServiceState>,
    request: Request,
) -> laravel::Result<Response> {
    // Axum order: authentication + privacy:erase scope before body parsing.
    let principal = match authorize_scope(&request, Scope::PrivacyErase, &state).await {
        Ok(p) => p,
        Err(resp) => return Ok(resp),
    };
    let object = match json_object(&request, &["dry_run", "preview_run_id"]) {
        Ok(o) => o,
        Err(resp) => return Ok(resp),
    };
    let dry_run = match object.get("dry_run") {
        None => true,
        Some(Value::Bool(b)) => *b,
        Some(_) => return Ok(invalid_payload()),
    };
    let preview_run_id = match object.get("preview_run_id") {
        None => None,
        Some(Value::String(value)) => match uuid::Uuid::parse_str(value) {
            Ok(id) => Some(id),
            Err(_) => return Ok(invalid_payload()),
        },
        Some(_) => return Ok(invalid_payload()),
    };
    if dry_run && preview_run_id.is_some() {
        return Ok(invalid_payload());
    }
    let svc = match svc_or_internal(&state).await {
        Ok(s) => s,
        Err(resp) => return Ok(resp),
    };
    let caller = principal.actor.clone();
    match sec::retention_purge(&svc.pool, &svc.config, &caller, dry_run, preview_run_id).await {
        Ok(result) => Ok(json_resp(result, 200)),
        Err(e) => Ok(map_err(e)),
    }
}

fn retention_policy_json(policy: &retention_store::RetentionPolicy) -> Value {
    json!({
        "data_class": policy.data_class.as_str(),
        "retention_seconds": policy.retention_seconds,
        "min_retention_seconds": policy.min_retention_seconds,
        "mechanism": policy.mechanism.as_str(),
        "enabled": policy.enabled,
        "updated_by": policy.updated_by,
        "updated_at": policy.updated_at,
    })
}

fn legal_hold_json(hold: &retention_store::LegalHold) -> Value {
    json!({
        "hold_id": hold.hold_id,
        "data_class": hold.data_class,
        "subject_id": hold.subject_id,
        "window_start": hold.window_start,
        "window_end": hold.window_end,
        "reason": hold.reason,
        "created_by": hold.created_by,
        "created_at": hold.created_at,
        "released_by": hold.released_by,
        "released_at": hold.released_at,
    })
}

async fn list_retention_policies(
    state: Inject<ServiceState>,
    request: Request,
) -> laravel::Result<Response> {
    if let Err(response) = authorize_scope(&request, Scope::Admin, &state).await {
        return Ok(response);
    }
    let svc = match svc_or_internal(&state).await {
        Ok(svc) => svc,
        Err(response) => return Ok(response),
    };
    match retention_store::load_policies(&svc.pool).await {
        Ok(policies) => Ok(json_resp(
            json!({"data": policies.iter().map(retention_policy_json).collect::<Vec<_>>() }),
            200,
        )),
        Err(error) => Ok(map_retention_admin_error(error)),
    }
}

async fn update_retention_policy(
    state: Inject<ServiceState>,
    request: Request,
) -> laravel::Result<Response> {
    let principal = match authorize_scope(&request, Scope::Admin, &state).await {
        Ok(principal) => principal,
        Err(response) => return Ok(response),
    };
    let data_class = match retention_store::DataClass::parse(route_param(&request, "data_class")) {
        Ok(class) => class,
        Err(error) => return Ok(map_retention_admin_error(error)),
    };
    let object = match json_object(
        &request,
        &[
            "retention_seconds",
            "min_retention_seconds",
            "mechanism",
            "enabled",
        ],
    ) {
        Ok(object) => object,
        Err(response) => return Ok(response),
    };
    let Some(retention_seconds) = object.get("retention_seconds").and_then(Value::as_i64) else {
        return Ok(invalid_payload());
    };
    let Some(min_retention_seconds) = object.get("min_retention_seconds").and_then(Value::as_i64)
    else {
        return Ok(invalid_payload());
    };
    let Some(mechanism) = object.get("mechanism").and_then(Value::as_str) else {
        return Ok(invalid_payload());
    };
    let mechanism = match retention_store::RetentionMechanism::parse(mechanism) {
        Ok(mechanism) => mechanism,
        Err(error) => return Ok(map_retention_admin_error(error)),
    };
    let Some(enabled) = object.get("enabled").and_then(Value::as_bool) else {
        return Ok(invalid_payload());
    };
    let svc = match svc_or_internal(&state).await {
        Ok(svc) => svc,
        Err(response) => return Ok(response),
    };
    let policies = match retention_store::load_policies(&svc.pool).await {
        Ok(policies) => policies,
        Err(error) => return Ok(map_retention_admin_error(error)),
    };
    let Some(mut policy) = policies
        .into_iter()
        .find(|policy| policy.data_class == data_class)
    else {
        return Ok(prob(
            404,
            "retention.policy_not_found",
            "Not found",
            "No policy exists for that data class.",
        ));
    };
    policy.retention_seconds = retention_seconds;
    policy.min_retention_seconds = min_retention_seconds;
    policy.mechanism = mechanism;
    policy.enabled = enabled;
    match retention_store::update_policy(&svc.pool, &principal.actor, &policy).await {
        Ok(policy) => Ok(json_resp(
            json!({"data": retention_policy_json(&policy)}),
            200,
        )),
        Err(error) => Ok(map_retention_admin_error(error)),
    }
}

async fn list_legal_holds(
    state: Inject<ServiceState>,
    request: Request,
) -> laravel::Result<Response> {
    if let Err(response) = authorize_scope(&request, Scope::Admin, &state).await {
        return Ok(response);
    }
    let svc = match svc_or_internal(&state).await {
        Ok(svc) => svc,
        Err(response) => return Ok(response),
    };
    match retention_store::list_legal_holds(&svc.pool, false).await {
        Ok(holds) => Ok(json_resp(
            json!({"data": holds.iter().map(legal_hold_json).collect::<Vec<_>>() }),
            200,
        )),
        Err(error) => Ok(map_retention_admin_error(error)),
    }
}

async fn create_legal_hold(
    state: Inject<ServiceState>,
    request: Request,
) -> laravel::Result<Response> {
    let principal = match authorize_scope(&request, Scope::Admin, &state).await {
        Ok(principal) => principal,
        Err(response) => return Ok(response),
    };
    let object = match json_object(
        &request,
        &[
            "data_class",
            "subject_id",
            "window_start",
            "window_end",
            "reason",
        ],
    ) {
        Ok(object) => object,
        Err(response) => return Ok(response),
    };
    let class_value = match optional_string(&object, "data_class") {
        Ok(Some(value)) => value,
        Ok(None) => return Ok(invalid_payload()),
        Err(response) => return Ok(response),
    };
    let class = match class_value.as_str() {
        "*" => None,
        value => match retention_store::DataClass::parse(value) {
            Ok(class) => Some(class),
            Err(error) => return Ok(map_retention_admin_error(error)),
        },
    };
    let subject_id = match optional_string(&object, "subject_id") {
        Ok(subject) => subject,
        Err(response) => return Ok(response),
    };
    let reason = match object.get("reason").and_then(Value::as_str) {
        Some(reason) => reason.to_string(),
        None => return Ok(invalid_payload()),
    };
    let window_start = match optional_string(&object, "window_start") {
        Ok(value) => match value {
            Some(raw) => match chrono::DateTime::parse_from_rfc3339(&raw) {
                Ok(value) => Some(value.with_timezone(&chrono::Utc)),
                Err(_) => return Ok(invalid_payload()),
            },
            None => None,
        },
        Err(response) => return Ok(response),
    };
    let window_end = match optional_string(&object, "window_end") {
        Ok(value) => match value {
            Some(raw) => match chrono::DateTime::parse_from_rfc3339(&raw) {
                Ok(value) => Some(value.with_timezone(&chrono::Utc)),
                Err(_) => return Ok(invalid_payload()),
            },
            None => None,
        },
        Err(response) => return Ok(response),
    };
    let svc = match svc_or_internal(&state).await {
        Ok(svc) => svc,
        Err(response) => return Ok(response),
    };
    match retention_store::create_legal_hold(
        &svc.pool,
        &principal.actor,
        &retention_store::LegalHoldRequest {
            data_class: class,
            subject_id,
            window_start,
            window_end,
            reason,
        },
    )
    .await
    {
        Ok(hold) => Ok(json_resp(json!({"data": legal_hold_json(&hold)}), 201)),
        Err(error) => Ok(map_retention_admin_error(error)),
    }
}

async fn release_legal_hold(
    state: Inject<ServiceState>,
    request: Request,
) -> laravel::Result<Response> {
    let principal = match authorize_scope(&request, Scope::Admin, &state).await {
        Ok(principal) => principal,
        Err(response) => return Ok(response),
    };
    let hold_id = match uuid::Uuid::parse_str(route_param(&request, "hold_id")) {
        Ok(hold_id) => hold_id,
        Err(_) => {
            return Ok(prob(
                404,
                "retention.legal_hold_not_found",
                "Not found",
                "No legal hold exists with that identifier.",
            ));
        }
    };
    let svc = match svc_or_internal(&state).await {
        Ok(svc) => svc,
        Err(response) => return Ok(response),
    };
    match retention_store::release_legal_hold(&svc.pool, &principal.actor, hold_id).await {
        Ok(hold) => Ok(json_resp(json!({"data": legal_hold_json(&hold)}), 200)),
        Err(error) => Ok(map_retention_admin_error(error)),
    }
}

pub fn register(route: &mut Router) {
    route.post("/privacy/erasure", create_erasure);
    route.get("/privacy/erasure", list_erasures);
    route.get("/privacy/erasure/{request_id}", get_erasure);
    // NOTE (orchestrator): DELETE /profiles/{user_id} is owned here
    // (erasure create). profiles.rs (W2-A) must NOT also register it.
    route.delete("/profiles/{user_id}", delete_profile);
    route.post("/profiles/{user_id}/export", create_dsar);
    route.get("/profiles/{user_id}/export/{export_id}", poll_dsar);
    route.get("/exports/{export_id}", download_export);
    route.post("/privacy/retention/purge", retention_purge_route);
    route.get("/privacy/retention/policies", list_retention_policies);
    route.put(
        "/privacy/retention/policies/{data_class}",
        update_retention_policy,
    );
    route.get("/privacy/retention/legal-holds", list_legal_holds);
    route.post("/privacy/retention/legal-holds", create_legal_hold);
    route.post(
        "/privacy/retention/legal-holds/{hold_id}/release",
        release_legal_hold,
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use open_engage_storage::retention::RetentionError;

    #[test]
    fn retention_configuration_errors_are_internal() {
        let response = map_err(sec::SecurityError::RetentionConfig(
            open_engage_engine::EngineError::InvalidInput(
                "retention configuration invalid".to_string(),
            ),
        ));
        assert_eq!(response.status().as_u16(), 500);
    }

    #[test]
    fn retryable_retention_errors_request_retry() {
        let response = map_err(sec::SecurityError::Retention(RetentionError::Database {
            code: "retention.database_unavailable",
            sqlstate: Some("57P01".to_string()),
            constraint: None,
            retryable: true,
        }));
        assert_eq!(response.status().as_u16(), 503);
        assert_eq!(
            response
                .headers()
                .get("retry-after")
                .and_then(|value| value.to_str().ok()),
            Some("1")
        );
    }

    #[test]
    fn retention_policy_conflicts_are_reported_as_conflicts() {
        let response = map_retention_admin_error(retention_store::RetentionError::Conflict {
            code: "retention.policy_update_active_job",
        });
        assert_eq!(response.status().as_u16(), 409);
    }

    #[test]
    fn invalid_retention_policy_requests_are_client_errors() {
        let response = map_retention_admin_error(retention_store::RetentionError::Validation {
            code: "retention.invalid_retention",
            detail: "retention violates the data-class floor".to_string(),
        });
        assert_eq!(response.status().as_u16(), 422);
    }
}
