//! Ungrouped operational handlers: /healthz, /readyz, /openapi.json.

use laravel::container::Inject;
use laravel::prelude::*;
use serde_json::json;

#[cfg(test)]
use crate::config::role::Role;
use crate::health::RoleHealth;
use crate::services::ServiceState;

pub async fn readiness(state: &ServiceState) -> RoleHealth {
    crate::health::runtime_health(state).await
}

pub async fn healthz() -> Json<serde_json::Value> {
    Json(json!({"status": "ok"}))
}

pub async fn readyz(state: Inject<ServiceState>) -> Response {
    let health = readiness(&state).await;
    let errors = health.errors();
    if errors.is_empty() {
        return super::common::json_resp(health.snapshot(), 200);
    }
    super::problem_response_with_errors(
        503,
        open_engage_contracts::codes::SERVICE_UNAVAILABLE,
        "Service unavailable",
        "Readiness check failed.",
        errors,
    )
}

#[test]
fn readiness_reports_every_failed_check() {
    let state = RoleHealth::new(Role::AllInOne, true, false, None, false, true).with_backfill(true);
    assert_eq!(state.snapshot()["status"], "not_ready");
    assert_eq!(
        state
            .errors()
            .iter()
            .map(|err| err.field.as_str())
            .collect::<Vec<_>>(),
        ["migrations", "worker"]
    );
}

#[test]
fn readiness_exposes_migration_mismatch_detail() {
    let state = RoleHealth::new(
        Role::AllInOne,
        true,
        false,
        Some("SchemaMismatch { expected: 15, applied: 14 }".to_string()),
        true,
        true,
    )
    .with_backfill(true);
    assert_eq!(state.snapshot()["status"], "not_ready");
    assert_eq!(state.snapshot()["checks"]["migrations"], "error");
    let errors = state.errors();
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].field, "migrations");
    assert_eq!(
        errors[0].code,
        open_engage_contracts::codes::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        errors[0].message,
        "SchemaMismatch { expected: 15, applied: 14 }"
    );
}

#[test]
fn readiness_reports_failed_compaction_loop() {
    let state = RoleHealth::new(Role::AllInOne, true, true, None, true, false).with_backfill(true);
    assert_eq!(state.snapshot()["status"], "not_ready");
    assert_eq!(state.snapshot()["checks"]["compaction"], "error");
    let errors = state.errors();
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].field, "compaction");
}

#[test]
fn readiness_checks_follow_the_process_role() {
    let api = RoleHealth::new(Role::ServeApi, true, true, None, false, false);
    assert_eq!(api.snapshot()["status"], "ready");
    assert_eq!(api.snapshot()["role"], "serve-api");
    assert_eq!(api.checks().len(), 2);
    assert!(api.snapshot().get("degraded").is_none());

    let compaction =
        RoleHealth::new(Role::Compaction, true, true, None, false, false).with_backfill(true);
    assert_eq!(compaction.snapshot()["status"], "not_ready");
    assert_eq!(compaction.errors().len(), 1);
    assert_eq!(compaction.errors()[0].field, "compaction");

    let analytics = RoleHealth::new(Role::Analytics, true, true, None, false, false)
        .with_degraded(vec!["analytics"]);
    assert_eq!(analytics.snapshot()["status"], "ready");
    assert_eq!(analytics.snapshot()["degraded"][0], "analytics");
    assert_eq!(analytics.degraded(), &["analytics"]);
}

pub async fn openapi_json() -> Json<serde_json::Value> {
    let v: serde_json::Value =
        serde_json::from_str(open_engage_contracts::OPENAPI_JSON).unwrap_or(json!({}));
    Json(v)
}

/// `GET /metrics` — Prometheus text format (01 §12.3). Requires `read`
/// unless `OPENENGAGE_METRICS_PUBLIC=true`.
pub async fn metrics(state: Inject<ServiceState>, request: Request) -> Response {
    let svc = match state.get().await {
        Ok(s) => s,
        Err(_) => return problem_unavailable(),
    };
    if !svc.config.metrics_public
        && let Err(err) =
            crate::http::auth::authorize(&request, open_engage_domain::Scope::Read, &state).await
    {
        return crate::http::handlers::common::auth_problem(err);
    }
    let Some(body) = crate::metrics::render_for(&svc).await else {
        return problem_unavailable();
    };
    Response::new(body).with_header("content-type", "text/plain; version=0.0.4; charset=utf-8")
}

fn problem_unavailable() -> Response {
    crate::http::handlers::problem_response(
        503,
        open_engage_contracts::codes::SERVICE_UNAVAILABLE,
        "Service Unavailable",
        "metrics snapshot is temporarily unavailable.",
    )
}
