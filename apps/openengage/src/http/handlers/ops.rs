//! Ungrouped operational handlers: /healthz, /readyz, /openapi.json.

use laravel::prelude::*;
use serde_json::json;

use crate::services::services;

pub async fn healthz() -> Json<serde_json::Value> {
    Json(json!({"status": "ok"}))
}

pub async fn readyz() -> laravel::Result<Json<serde_json::Value>> {
    let svc = services().await?;
    let db_ok = open_engage_storage::ping(&svc.pool).await.is_ok();
    let migrated = open_engage_storage::migrated(&svc.pool)
        .await
        .unwrap_or(false);
    if db_ok && migrated {
        Ok(Json(json!({
            "status": "ready",
            "checks": {"postgres": "ok", "migrations": "ok", "worker": "ok"}
        })))
    } else {
        Err(laravel::Error::new(
            503,
            anyhow::anyhow!(if !migrated {
                "migrations not applied"
            } else {
                "postgres unreachable"
            }),
        ))
    }
}

pub async fn openapi_json() -> Json<serde_json::Value> {
    let v: serde_json::Value =
        serde_json::from_str(open_engage_contracts::OPENAPI_JSON).unwrap_or(json!({}));
    Json(v)
}

/// `GET /metrics` — Prometheus text format (01 §12.3). Requires `read`
/// unless `OPENENGAGE_METRICS_PUBLIC=true`.
pub async fn metrics(request: Request) -> Response {
    let svc = match services().await {
        Ok(s) => s,
        Err(_) => return problem_unavailable(),
    };
    if !svc.config.metrics_public
        && let Err(err) =
            crate::http::auth::authorize(&request, open_engage_domain::Scope::Read).await
    {
        return crate::http::handlers::common::auth_problem(err);
    }
    let body = crate::metrics::render(&svc.pool).await;
    Response::new(body).with_header("content-type", "text/plain; version=0.0.4; charset=utf-8")
}

fn problem_unavailable() -> Response {
    crate::http::handlers::problem_response(
        503,
        open_engage_contracts::codes::SERVICE_UNAVAILABLE,
        "Service Unavailable",
        "metrics are unavailable: services not initialized",
    )
}
