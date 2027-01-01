//! Ungrouped operational handlers: /healthz, /readyz, /openapi.json.

use laravel::prelude::*;
use serde_json::json;

use crate::services::services;

pub async fn healthz() -> Json<serde_json::Value> {
    Json(json!({"status": "ok"}))
}

pub(super) struct Readiness {
    postgres: bool,
    migrations: bool,
    migration_detail: Option<String>,
    worker: bool,
    compaction: bool,
}

impl Readiness {
    fn checks(&self) -> [(&'static str, bool); 4] {
        [
            ("postgres", self.postgres),
            ("migrations", self.migrations),
            ("worker", self.worker),
            ("compaction", self.compaction),
        ]
    }

    fn ready(&self) -> bool {
        self.checks().iter().all(|(_, ok)| *ok)
    }

    pub(super) fn snapshot(&self) -> serde_json::Value {
        let mut checks = json!({});
        for (key, ok) in self.checks() {
            checks[key] = if ok { "ok" } else { "error" }.into();
        }
        json!({"status":if self.ready() {"ready"}else{"not_ready"},"checks":checks})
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
    let role = crate::config::role::Role::from_process_env()
        .unwrap_or(crate::config::role::Role::AllInOne);
    Readiness {
        postgres,
        migrations,
        migration_detail,
        worker: crate::app::workers_ready(),
        compaction: !role.runs_compaction() || crate::app::compaction_ready(),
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
        postgres: true,
        migrations: false,
        migration_detail: None,
        worker: false,
        compaction: true,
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
        postgres: true,
        migrations: false,
        migration_detail: Some("SchemaMismatch { expected: 15, applied: 14 }".to_string()),
        worker: true,
        compaction: true,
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
        postgres: true,
        migrations: true,
        migration_detail: None,
        worker: true,
        compaction: false,
    };
    assert_eq!(state.snapshot()["status"], "not_ready");
    assert_eq!(state.snapshot()["checks"]["compaction"], "error");
    let errors = state.errors();
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].field, "compaction");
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
