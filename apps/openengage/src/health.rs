//! Role-aware readiness state shared by `/readyz` and operator tooling.

use std::future::Future;
use std::pin::Pin;

use serde_json::json;
use tracing::Instrument;

use crate::config::role::Role;

/// Database and migration portion of a readiness probe.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProbeReport {
    pub postgres: bool,
    pub migrations: bool,
    pub migration_detail: Option<String>,
}

/// Per-role readiness snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoleHealth {
    pub role: Role,
    pub postgres: bool,
    pub migrations: bool,
    pub migration_detail: Option<String>,
    pub worker: bool,
    pub compaction: bool,
    pub backfill: bool,
    pub degraded: Vec<&'static str>,
}

impl RoleHealth {
    pub fn new(
        role: Role,
        postgres: bool,
        migrations: bool,
        migration_detail: Option<String>,
        worker: bool,
        compaction: bool,
    ) -> Self {
        Self {
            role,
            postgres,
            migrations,
            migration_detail,
            worker,
            compaction,
            backfill: false,
            degraded: Vec::new(),
        }
    }

    #[must_use]
    pub fn with_degraded(mut self, degraded: Vec<&'static str>) -> Self {
        self.degraded = degraded;
        self
    }

    #[must_use]
    pub fn with_backfill(mut self, backfill: bool) -> Self {
        self.backfill = backfill;
        self
    }

    /// Checks that participate in readiness for the active role.
    pub fn checks(&self) -> Vec<(&'static str, bool)> {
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

    pub fn snapshot(&self) -> serde_json::Value {
        let mut checks = json!({});
        for (key, ok) in self.checks() {
            checks[key] = if ok { "ok" } else { "error" }.into();
        }
        let mut body = json!({
            "status": if self.is_ready() { "ready" } else { "not_ready" },
            "role": self.role.as_str(),
            "checks": checks,
        });
        if !self.degraded.is_empty()
            && let Some(object) = body.as_object_mut()
        {
            object.insert("degraded".into(), json!(self.degraded));
        }
        body
    }

    pub fn errors(&self) -> Vec<open_engage_contracts::FieldError> {
        self.checks()
            .into_iter()
            .filter(|(_, ok)| !ok)
            .map(|(name, _)| {
                crate::http::handlers::common::field_error(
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

    pub fn is_ready(&self) -> bool {
        self.checks().into_iter().all(|(_, ok)| ok)
    }

    pub fn degraded(&self) -> &[&'static str] {
        &self.degraded
    }

    pub fn role(&self) -> Role {
        self.role
    }
}

/// Async readiness probe used by `/readyz` and operator tooling.
pub trait ReadinessProbe: Send + Sync {
    fn probe(&self) -> Pin<Box<dyn Future<Output = RoleHealth> + Send + '_>>;
}

/// Default probe backed by PostgreSQL migration status and in-process
/// worker/compaction heartbeats.
#[derive(Debug, Clone, Copy)]
pub struct RuntimeReadiness {
    pub role: Role,
}

impl RuntimeReadiness {
    pub fn new(role: Role) -> Self {
        Self { role }
    }

    async fn probe_inner(&self) -> RoleHealth {
        let probe = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            let svc = crate::services::services().await.ok()?;
            let started = std::time::Instant::now();
            let span = tracing::info_span!(
                "db.query",
                operation = "migrations.status",
                duration_ms = tracing::field::Empty,
                outcome = tracing::field::Empty,
            );
            let result = open_engage_migrators::MigrationRunner::status(&svc.pool)
                .instrument(span.clone())
                .await;
            span.record("duration_ms", started.elapsed().as_millis() as u64);
            span.record("outcome", if result.is_ok() { "ok" } else { "error" });
            result.ok()
        })
        .await
        .ok()
        .flatten();
        let report = match probe {
            Some(status) => {
                let ready = matches!(
                    status.state,
                    open_engage_migrators::MigrationState::Ready { .. }
                );
                ProbeReport {
                    postgres: true,
                    migrations: ready,
                    migration_detail: if ready {
                        None
                    } else {
                        Some(status.state.to_string())
                    },
                }
            }
            None => ProbeReport::default(),
        };
        let role = self.role;
        let mut health = RoleHealth::new(
            role,
            report.postgres,
            report.migrations,
            report.migration_detail,
            role.runs_workers() && crate::app::workers_ready(),
            role.runs_compaction() && crate::app::compaction_ready(),
        )
        .with_backfill(role.runs_compaction() && crate::app::backfill_ready());
        if role.runs_analytics() {
            health = health.with_degraded(vec!["analytics"]);
        }
        health
    }
}

impl ReadinessProbe for RuntimeReadiness {
    fn probe(&self) -> Pin<Box<dyn Future<Output = RoleHealth> + Send + '_>> {
        Box::pin(self.probe_inner())
    }
}

/// Probe the running process readiness with the runtime probe.
pub async fn runtime_health() -> RoleHealth {
    let probe = RuntimeReadiness::new(Role::process_role());
    probe.probe().await
}
