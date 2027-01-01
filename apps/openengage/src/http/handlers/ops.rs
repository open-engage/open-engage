//! Ungrouped operational handlers: /healthz, /readyz, /openapi.json.

use laravel::prelude::*;
use serde_json::json;

use crate::config::role::Role;
use crate::services::services;

pub async fn healthz() -> Json<serde_json::Value> {
    Json(json!({"status": "ok"}))
}

pub(super) struct Readiness {
    role: Role,
    postgres: bool,
    migrations: bool,
    migration_detail: Option<String>,
    worker: bool,
    compaction: bool,
    backfill: bool,
}

impl Readiness {
    fn checks(&self) -> Vec<(&'static str, bool)> {
        let mut checks = vec![("postgres", self.postgres), ("migrations", self.migrations)];
        if self.role.runs_workers() {
            checks.push(("worker", self.worker));
        }
        if self.role.runs_compaction() {
            checks.push(("compaction", self.compaction));
            checks.push(("backfill", self.backfill));
        }
        checks
    }

    pub(super) fn snapshot(&self) -> serde_json::Value {
        let mut checks = json!({});
        let mut ready = true;
        for (key, ok) in self.checks() {
            checks[key] = if ok { "ok" } else { "error" }.into();
            ready &= ok;
        }
        json!({
            "status": if ready { "ready" } else { "not_ready" },
            "role": self.role.as_str(),
            "checks": checks,
        })
    }

    fn errors(&self) -> Vec<open_engage_contracts::FieldError> {
        self.checks()
            .into_iter()
            .filter(|(_, ok)| !ok)
            .map(|(name, _)| {
                super::common::field_error(
                    name,
                    open_engage_contracts::codes::SERVICE_UNAVAILABLE,
                    match name {
                        "postgres" => "Database connection or service initialization failed.",
                        "migrations" => self
                            .migration_detail
                            .as_deref()
                            .unwrap_or("Required schema could not be verified."),
                        "compaction" => {
                            "The compaction loop has no successful pass in the last 60 seconds."
                        }
                        "backfill" => {
                            "The backfill loop has no successful pass in the last 60 seconds."
                        }
                        _ => "At least one worker has no successful pass in the last 60 seconds.",
                    },
                )
            })
            .collect()
    }
}

pub(super) async fn readiness() -> Readiness {
    let probe = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        let svc = services().await.ok()?;
        open_engage_migrators::MigrationRunner::status(&svc.pool)
            .await
            .ok()
    })
    .await
    .ok()
    .flatten();
    let (postgres, migrations, migration_detail) = match probe {
        Some(status) => {
            let ready = matches!(
                status.state,
                open_engage_migrators::MigrationState::Ready { .. }
            );
            (
                true,
                ready,
                if ready {
                    None
                } else {
                    Some(status.state.to_string())
                },
            )
        }
        None => (false, false, None),
    };
    let role = Role::process_role();
    Readiness {
        role,
        postgres,
        migrations,
        migration_detail,
        worker: role.runs_workers() && crate::app::workers_ready(),
        compaction: role.runs_compaction() && crate::app::compaction_ready(),
        backfill: role.runs_compaction() && crate::app::backfill_ready(),
    }
}

pub async fn readyz() -> Response {
    let health = readiness().await;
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
    let state = Readiness {
        role: Role::AllInOne,
        postgres: true,
        migrations: false,
        migration_detail: None,
        worker: false,
        compaction: true,
        backfill: true,
    };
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
    let state = Readiness {
        role: Role::AllInOne,
        postgres: true,
        migrations: false,
        migration_detail: Some("SchemaMismatch { expected: 15, applied: 14 }".to_string()),
        worker: true,
        compaction: true,
        backfill: true,
    };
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
    let state = Readiness {
        role: Role::AllInOne,
        postgres: true,
        migrations: true,
        migration_detail: None,
        worker: true,
        compaction: false,
        backfill: true,
    };
    assert_eq!(state.snapshot()["status"], "not_ready");
    assert_eq!(state.snapshot()["checks"]["compaction"], "error");
    let errors = state.errors();
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].field, "compaction");
}

#[test]
fn readiness_checks_follow_the_process_role() {
    let api = Readiness {
        role: Role::ServeApi,
        postgres: true,
        migrations: true,
        migration_detail: None,
        worker: false,
        compaction: false,
        backfill: true,
    };
    assert_eq!(api.snapshot()["status"], "ready");
    assert_eq!(api.snapshot()["role"], "serve-api");
    assert_eq!(api.checks().len(), 2);

    let compaction = Readiness {
        role: Role::Compaction,
        postgres: true,
        migrations: true,
        migration_detail: None,
        worker: false,
        compaction: false,
        backfill: true,
    };
    assert_eq!(compaction.snapshot()["status"], "not_ready");
    assert_eq!(compaction.errors().len(), 1);
    assert_eq!(compaction.errors()[0].field, "compaction");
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
    let body = crate::metrics::render_for(svc).await;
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
