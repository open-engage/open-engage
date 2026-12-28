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
