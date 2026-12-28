//! CARD-010 privacy routes: erasure saga API, DSAR access export,
//! retention purge. Scope checks happen before any existence check
//! (SEC-022: no existence oracle).

// ProblemDetails is the house error type (same pattern as lib.rs).
#![allow(clippy::result_large_err)]

use axum::body::Body;
use axum::extract::rejection::JsonRejection;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::{Json, Router};
use open_engage_contracts::{codes, FieldError, ProblemDetails};
use open_engage_domain::Scope;
use open_engage_engine::security as sec;
use open_engage_storage::security as store;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::{authenticate, require_scope, AppState};

fn problem(status: u16, code: &str, title: &str, detail: &str) -> ProblemDetails {
    ProblemDetails::new(status, code, title, detail)
}

fn map_err(e: sec::SecurityError) -> ProblemDetails {
    match e {
        sec::SecurityError::NotFound(code) => {
            problem(404, &code, "Not found", "No such resource exists.")
        }
        sec::SecurityError::Conflict(code) => problem(
            409,
            &code,
            "Conflict",
            "A conflicting request is in progress.",
        ),
        sec::SecurityError::Erased => {
            problem(410, codes::USER_ERASED, "Gone", "The user has been erased.")
        }
        sec::SecurityError::InvalidInput(detail) => ProblemDetails::new(
            422,
            codes::INVALID_PAYLOAD,
            "Invalid payload",
            "Request body failed validation.",
        )
        .with_errors(vec![FieldError {
            field: String::new(),
            code: codes::INVALID_PAYLOAD.to_string(),
            message: detail,
        }]),
        sec::SecurityError::KdlUnavailable => problem(
            503,
            codes::SERVICE_UNAVAILABLE,
            "Service Unavailable",
            "Key ledger unavailable.",
        ),
        _ => problem(
            500,
            "internal_error",
            "Internal Server Error",
            "internal error",
        ),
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

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateErasureBody {
    user_id: String,
    reason: Option<String>,
    #[allow(dead_code)]
    metadata: Option<Value>,
}

async fn create_erasure_inner(
    state: &AppState,
    headers: &HeaderMap,
    user_id: &str,
    reason: &str,
) -> Result<Value, ProblemDetails> {
    let principal = authenticate(state, headers).await?;
    require_scope(&principal, Scope::PrivacyErase)?;
    let caller = format!("api_key:{}", principal.api_key_id);
    let (req, steps) = sec::create_erasure(&state.pool, &caller, user_id, reason)
        .await
        .map_err(map_err)?;
    Ok(erasure_json(&req, &steps))
}

async fn create_erasure(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Result<Json<CreateErasureBody>, JsonRejection>,
) -> Result<(StatusCode, Json<Value>), ProblemDetails> {
    let Json(body) = body.map_err(|_| {
        problem(
            422,
            codes::INVALID_PAYLOAD,
            "Invalid payload",
            "Request body failed validation.",
        )
    })?;
    let reason = body.reason.as_deref().unwrap_or("user_request");
    let out = create_erasure_inner(&state, &headers, &body.user_id, reason).await?;
    Ok((StatusCode::ACCEPTED, Json(out)))
}

#[derive(Debug, Deserialize)]
struct ListQuery {
    limit: Option<i64>,
}

async fn list_erasures(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<ListQuery>,
) -> Result<Json<Value>, ProblemDetails> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Read)?;
    let limit = q.limit.unwrap_or(50).clamp(1, 200);
    let rows = store::list_requests(&state.pool, limit)
        .await
        .map_err(|_| crate::internal())?;
    let data: Vec<Value> = rows.iter().map(|(r, s)| erasure_json(r, s)).collect();
    Ok(Json(json!({"data": data, "next_cursor": Value::Null})))
}

async fn get_erasure(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(request_id): Path<uuid::Uuid>,
) -> Result<Json<Value>, ProblemDetails> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Read)?;
    match store::get_request(&state.pool, request_id)
        .await
        .map_err(|_| crate::internal())?
    {
        Some((req, steps)) => Ok(Json(erasure_json(&req, &steps))),
        None => Err(problem(
            404,
            "erasure_request_not_found",
            "Erasure request not found",
            "No erasure request with that request_id exists.",
        )),
    }
}

async fn delete_profile(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(user_id): Path<String>,
) -> Result<(StatusCode, Json<Value>), ProblemDetails> {
    let out = create_erasure_inner(&state, &headers, &user_id, "user_request").await?;
    Ok((StatusCode::ACCEPTED, Json(out)))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateExportBody {
    format: Option<String>,
}

async fn create_dsar(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(user_id): Path<String>,
    body: Result<Json<CreateExportBody>, JsonRejection>,
) -> Result<(StatusCode, Json<Value>), ProblemDetails> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Admin)?;
    let Json(body) = body.map_err(|_| {
        problem(
            422,
            codes::INVALID_PAYLOAD,
            "Invalid payload",
            "Request body failed validation.",
        )
    })?;
    let format = body.format.as_deref().unwrap_or("json");
    let caller = format!("api_key:{}", principal.api_key_id);
    let job = sec::create_dsar_export(&state.pool, &caller, &user_id, format)
        .await
        .map_err(map_err)?;
    Ok((StatusCode::ACCEPTED, Json(sec::export_info(&job))))
}

async fn poll_dsar(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((user_id, export_id)): Path<(String, String)>,
) -> Result<Json<Value>, ProblemDetails> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Admin)?;
    let export_uuid = uuid::Uuid::parse_str(&export_id).map_err(|_| {
        problem(
            404,
            codes::EXPORT_NOT_FOUND,
            "Export not found",
            "No export with that export_id exists.",
        )
    })?;
    let job = store::get_export_job(&state.pool, export_uuid)
        .await
        .map_err(|_| crate::internal())?
        .filter(|j| j.params.get("user_id").and_then(Value::as_str) == Some(user_id.as_str()))
        .ok_or_else(|| {
            problem(
                404,
                codes::EXPORT_NOT_FOUND,
                "Export not found",
                "No export with that export_id exists.",
            )
        })?;
    Ok(Json(sec::export_info(&job)))
}

async fn download_export(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(export_id): Path<uuid::Uuid>,
) -> Result<Response, ProblemDetails> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Read)?;
    let job = store::get_export_job(&state.pool, export_id)
        .await
        .map_err(|_| crate::internal())?
        .ok_or_else(|| {
            problem(
                404,
                codes::EXPORT_NOT_FOUND,
                "Export not found",
                "No export with that export_id exists.",
            )
        })?;
    if let Some(exp) = job.expires_at {
        if exp <= chrono::Utc::now() {
            return Err(problem(
                410,
                codes::EXPORT_EXPIRED,
                "Gone",
                "The export file has expired.",
            ));
        }
    }
    match job.status.as_str() {
        "pending" | "running" => {
            return Err(problem(
                409,
                codes::EXPORT_NOT_READY,
                "Conflict",
                "The export is not ready yet.",
            ))
        }
        "failed" | "cancelled" => {
            return Err(problem(
                409,
                codes::EXPORT_FAILED,
                "Conflict",
                "The export failed.",
            ))
        }
        _ => {}
    }
    let file_path = job.file_path.clone().ok_or_else(|| {
        problem(
            404,
            codes::EXPORT_NOT_FOUND,
            "Export not found",
            "No export file exists.",
        )
    })?;
    // file_path is server-generated (<export_id>.<ext>) in the row; never
    // concatenate a client-supplied name (SEC-013).
    let safe_name = file_path.rsplit('/').next().unwrap_or("");
    let full = format!(
        "{}/{}",
        state.config.export_dir.trim_end_matches('/'),
        safe_name
    );
    let bytes = tokio::fs::read(&full).await.map_err(|_| {
        problem(
            404,
            codes::EXPORT_NOT_FOUND,
            "Export not found",
            "No export file exists.",
        )
    })?;
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", job.content_type.clone())
        .header("cache-control", "no-store")
        .body(Body::from(bytes))
        .map_err(|_| crate::internal())
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PurgeBody {
    dry_run: Option<bool>,
}

async fn retention_purge_route(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Result<Json<PurgeBody>, JsonRejection>,
) -> Result<Json<Value>, ProblemDetails> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::PrivacyErase)?;
    let Json(body) = body.map_err(|_| {
        problem(
            422,
            codes::INVALID_PAYLOAD,
            "Invalid payload",
            "Request body failed validation.",
        )
    })?;
    let caller = format!("api_key:{}", principal.api_key_id);
    let result = sec::retention_purge(
        &state.pool,
        &state.config,
        &caller,
        body.dry_run.unwrap_or(true),
    )
    .await
    .map_err(map_err)?;
    Ok(Json(result))
}

pub fn mount(router: Router<AppState>) -> Router<AppState> {
    router
        .route(
            "/v1/privacy/erasure",
            axum::routing::post(create_erasure).get(list_erasures),
        )
        .route(
            "/v1/privacy/erasure/{request_id}",
            axum::routing::get(get_erasure),
        )
        .route(
            "/v1/profiles/{user_id}",
            axum::routing::delete(delete_profile),
        )
        .route(
            "/v1/profiles/{user_id}/export",
            axum::routing::post(create_dsar),
        )
        .route(
            "/v1/profiles/{user_id}/export/{export_id}",
            axum::routing::get(poll_dsar),
        )
        .route(
            "/v1/exports/{export_id}",
            axum::routing::get(download_export),
        )
        .route(
            "/v1/privacy/retention/purge",
            axum::routing::post(retention_purge_route),
        )
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn test_config() -> Arc<open_engage_contracts::Config> {
        Arc::new(open_engage_contracts::Config {
            database_url: String::new(),
            master_key: vec![7u8; 32],
            pii_hash_key: vec![9u8; 32],
            kdl_dsn: None,
            export_dir: format!(
                "{}/oe_api_test_exports_{}",
                std::env::temp_dir().display(),
                uuid::Uuid::now_v7()
            ),
            http_addr: "127.0.0.1:0".to_string(),
            metrics_public: false,
            allow_insecure_webhooks: true,
        })
    }

    fn bearer(raw: &str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert("authorization", format!("Bearer {raw}").parse().unwrap());
        h
    }

    async fn seed_key(pool: &sqlx::PgPool, raw: &str, scopes: &[&str]) {
        let ids: Vec<String> = scopes.iter().map(|s| s.to_string()).collect();
        sqlx::query(
            "INSERT INTO app.api_keys (name, key_prefix, key_hash, scopes, status) \
             VALUES ('test', $1, $2, $3, 'active')",
        )
        .bind(&raw[..12.min(raw.len())])
        .bind(crate::hash_api_key(raw))
        .bind(&ids)
        .execute(pool)
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn erasure_create_scope_denial_and_success() {
        let Some(db) = open_engage_testkit::TestDb::fresh().await.unwrap() else {
            return;
        };
        let state = AppState {
            pool: db.pool.clone(),
            config: test_config(),
        };
        sqlx::query("INSERT INTO identity.profiles (user_id) VALUES ('usr_scope')")
            .execute(&db.pool)
            .await
            .unwrap();
        seed_key(&db.pool, "oe_test_readkey1", &["read"]).await;
        seed_key(&db.pool, "oe_test_erasekey1", &["privacy:erase"]).await;

        // Read-only key -> 403 before any profile check (SEC-022 order).
        let denied = create_erasure(
            State(state.clone()),
            bearer("oe_test_readkey1"),
            Ok(Json(CreateErasureBody {
                user_id: "usr_scope".to_string(),
                reason: None,
                metadata: None,
            })),
        )
        .await;
        let err = denied.unwrap_err();
        assert_eq!(err.status, 403);
        assert_eq!(err.code, codes::INSUFFICIENT_SCOPE);

        // privacy:erase key -> 202 with 9 pending steps.
        let (status, Json(body)) = create_erasure(
            State(state.clone()),
            bearer("oe_test_erasekey1"),
            Ok(Json(CreateErasureBody {
                user_id: "usr_scope".to_string(),
                reason: None,
                metadata: None,
            })),
        )
        .await
        .unwrap();
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(body["status"], "pending");
        assert_eq!(body["user_id"], "usr_scope");
        let steps = body["steps"].as_array().unwrap();
        assert_eq!(steps.len(), 9);
        assert_eq!(steps[0]["step_name"], "block_sends");
        assert_eq!(steps[8]["step_name"], "audit_bundle");
        assert!(body["canary_result"].is_null());

        // Missing credentials -> 401.
        let missing = create_erasure(
            State(state.clone()),
            HeaderMap::new(),
            Ok(Json(CreateErasureBody {
                user_id: "usr_scope".to_string(),
                reason: None,
                metadata: None,
            })),
        )
        .await;
        assert_eq!(missing.unwrap_err().status, 401);
        db.teardown().await;
    }

    #[tokio::test]
    async fn dsar_create_requires_admin_scope() {
        let Some(db) = open_engage_testkit::TestDb::fresh().await.unwrap() else {
            return;
        };
        let state = AppState {
            pool: db.pool.clone(),
            config: test_config(),
        };
        sqlx::query("INSERT INTO identity.profiles (user_id) VALUES ('usr_dsar')")
            .execute(&db.pool)
            .await
            .unwrap();
        seed_key(&db.pool, "oe_test_readkey2", &["read"]).await;
        seed_key(&db.pool, "oe_test_adminkey1", &["admin"]).await;

        let denied = create_dsar(
            State(state.clone()),
            bearer("oe_test_readkey2"),
            Path("usr_dsar".to_string()),
            Ok(Json(CreateExportBody { format: None })),
        )
        .await;
        assert_eq!(denied.unwrap_err().status, 403);

        let (status, Json(body)) = create_dsar(
            State(state.clone()),
            bearer("oe_test_adminkey1"),
            Path("usr_dsar".to_string()),
            Ok(Json(CreateExportBody { format: None })),
        )
        .await
        .unwrap();
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(body["kind"], "dsar_access");
        assert_eq!(body["status"], "pending");
        assert_eq!(body["params"]["user_id"], "usr_dsar");
        assert!(body["download_url"].is_null());
        db.teardown().await;
    }
}
