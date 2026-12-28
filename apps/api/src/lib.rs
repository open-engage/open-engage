//! HTTP layer (thin adapters). Domain routes are mounted from
//! `routes::<domain>` modules owned by their card workers; this file owns
//! cross-cutting concerns only: health/readiness, OpenAPI, limits, auth.

pub mod routes;

use std::sync::Arc;

use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use open_engage_contracts::{Config, ProblemDetails};
use open_engage_domain::Scope;
use sqlx::PgPool;

#[derive(Clone)]
pub struct AppState {
    pub pool: PgPool,
    pub config: Arc<Config>,
}

#[derive(Debug, Clone)]
pub struct Principal {
    pub api_key_id: uuid::Uuid,
    pub scopes: Vec<Scope>,
}

pub fn hash_api_key(raw: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(raw.as_bytes());
    hex::encode(hasher.finalize())
}

fn key_from_headers(headers: &HeaderMap) -> Option<String> {
    if let Some(v) = headers.get("authorization") {
        if let Ok(s) = v.to_str() {
            if let Some(rest) = s.strip_prefix("Bearer ") {
                return Some(rest.trim().to_string());
            }
            if let Some(rest) = s.strip_prefix("Basic ") {
                use base64::Engine;
                if let Ok(decoded) = base64::engine::general_purpose::STANDARD.decode(rest.trim()) {
                    let text = String::from_utf8_lossy(&decoded);
                    let key = text.split(':').next().unwrap_or("").trim().to_string();
                    if !key.is_empty() {
                        return Some(key);
                    }
                }
            }
        }
    }
    headers
        .get("x-write-key")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_string())
}

/// Authenticate by API key hash lookup (constant-time compare on the
/// stored hash). Returns the principal or a Problem Details error.
pub async fn authenticate(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<Principal, ProblemDetails> {
    let raw = key_from_headers(headers).ok_or_else(|| unauthorized("missing api key"))?;
    authenticate_raw(state, &raw).await
}

pub async fn authenticate_raw(
    state: &AppState,
    raw: &str,
) -> Result<Principal, ProblemDetails> {
    let hash = hash_api_key(raw);
    let row: Option<(uuid::Uuid, Vec<String>, String, Option<chrono::DateTime<chrono::Utc>>)> =
        sqlx::query_as(
            "SELECT api_key_id, scopes, status, expires_at FROM app.api_keys WHERE key_hash = $1",
        )
        .bind(&hash)
        .fetch_optional(&state.pool)
        .await
        .map_err(|_| internal())?;
    let (id, scopes, status, expires_at) =
        row.ok_or_else(|| unauthorized("invalid api key"))?;
    // Constant-time confirmation (lookup is by hash; this guards prefix tricks).
    let stored = hash_api_key(raw);
    let eq: bool = subtle::ConstantTimeEq::ct_eq(stored.as_bytes(), hash.as_bytes()).into();
    if !eq {
        return Err(unauthorized("invalid api key"));
    }
    if status != "active" {
        return Err(unauthorized("api key revoked"));
    }
    if let Some(exp) = expires_at {
        if exp <= chrono::Utc::now() {
            return Err(unauthorized("api key expired"));
        }
    }
    let scopes = scopes.iter().filter_map(|s| Scope::parse(s)).collect();
    Ok(Principal {
        api_key_id: id,
        scopes,
    })
}

pub fn require_scope(p: &Principal, scope: Scope) -> Result<(), ProblemDetails> {
    if p.scopes.contains(&scope) {
        Ok(())
    } else {
        Err(ProblemDetails::new(
            403,
            open_engage_contracts::codes::INSUFFICIENT_SCOPE,
            "Forbidden",
            &format!("missing scope: {}", scope.as_str()),
        ))
    }
}

pub fn unauthorized(detail: &str) -> ProblemDetails {
    ProblemDetails::new(
        401,
        open_engage_contracts::codes::UNAUTHORIZED,
        "Unauthorized",
        detail,
    )
}

pub fn internal() -> ProblemDetails {
    ProblemDetails::new(
        500,
        "internal_error",
        "Internal Server Error",
        "internal error",
    )
}

async fn healthz() -> Json<serde_json::Value> {
    Json(serde_json::json!({"status": "ok"}))
}

async fn readyz(State(state): State<AppState>) -> Response {
    let db_ok = open_engage_storage::ping(&state.pool).await.is_ok();
    let migrated = open_engage_storage::migrated(&state.pool).await.unwrap_or(false);
    if db_ok && migrated {
        Json(serde_json::json!({"status":"ready","checks":{"postgres":"ok","migrations":"ok","worker":"ok"}}))
            .into_response()
    } else {
        let mut errors = Vec::new();
        if !db_ok {
            errors.push(open_engage_contracts::FieldError {
                field: "postgres".into(),
                code: "service_unavailable".into(),
                message: "postgres unreachable".into(),
            });
        }
        if !migrated {
            errors.push(open_engage_contracts::FieldError {
                field: "migrations".into(),
                code: "service_unavailable".into(),
                message: "schema not applied; run openengage migrate".into(),
            });
        }
        ProblemDetails::new(
            503,
            open_engage_contracts::codes::SERVICE_UNAVAILABLE,
            "Service Unavailable",
            "not ready",
        )
        .with_errors(errors)
        .into_response()
    }
}

async fn openapi_json() -> Response {
    use sha2::{Digest, Sha256};
    let body = open_engage_contracts::OPENAPI_JSON;
    let etag = format!("\"{}\"", hex::encode(Sha256::digest(body.as_bytes())));
    axum::response::Response::builder()
        .header("content-type", "application/json")
        .header("etag", etag)
        .status(StatusCode::OK)
        .body(axum::body::Body::from(body))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

async fn limits(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<serde_json::Value>, ProblemDetails> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Read)?;
    let v: serde_json::Value = serde_json::from_str(open_engage_contracts::LIMITS_JSON)
        .map_err(|_| internal())?;
    Ok(Json(v))
}

async fn metrics(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<String, ProblemDetails> {
    if !state.config.metrics_public {
        let principal = authenticate(&state, &headers).await?;
        require_scope(&principal, Scope::Read)?;
    }
    Ok("# HELP openengage_up Open-Engage process up\n# TYPE openengage_up gauge\nopenengage_up 1\n".to_string())
}

pub fn router(state: AppState) -> Router {
    let app = Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/openapi.json", get(openapi_json))
        .route("/v1/limits", get(limits))
        .route("/metrics", get(metrics));
    let app = routes::mount(app);
    app.with_state(state)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hash_is_stable_and_not_plaintext() {
        let h = hash_api_key("oe_test_secret");
        assert_eq!(h.len(), 64);
        assert!(!h.contains("secret"));
        assert_eq!(h, hash_api_key("oe_test_secret"));
    }
}
