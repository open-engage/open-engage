use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use laravel::foundation::ApplicationBuilder;
use laravel::time::ToSpan;
use laravel::{Application, inertia};

use crate::config::role::Role;
use crate::http::middleware::HandleInertiaRequests;
use crate::routes;
use crate::services::services;

pub fn configure() -> ApplicationBuilder {
    configure_for_role(Role::AllInOne)
}

/// Build the application for a selected role. All-in-one keeps the exact
/// registration order of the original single-process entry point.
pub fn configure_for_role(role: Role) -> ApplicationBuilder {
    let builder = Application::configure().with_commands(|commands, _| {
        commands.add::<crate::console::UserCli>();
        commands.add::<crate::console::ApiKeyCli>();
        commands.add::<crate::console::AuditCli>();
        commands.add::<crate::console::MigrateCli>();
        commands.add::<crate::console::MigrateStatusCli>();
        commands.add::<crate::console::FreshCli>();
        commands.add::<crate::console::MakeMigrationCli>();
        commands.add::<crate::console::SchemaDumpCli>();
    });
    let builder = if role.runs_api() {
        builder
            .with_routing(|routing, _| {
                routing
                    .web(routes::web::routes)
                    .api(routes::api::routes)
                    .api_prefix("/v1")
                    .routes(routes::plain::routes)
                    .health("/up");
            })
            .with_middleware(|middleware, _| {
                // Our oe_session cookie is self-signed (HMAC), so EncryptCookies
                // must pass it through unchanged instead of decrypting/dropping it.
                middleware.replace(laravel::cookie::EncryptCookies::except(["oe_session"]));
                middleware.web(|web| {
                    web.append(inertia::middleware(HandleInertiaRequests));
                });
            })
    } else {
        builder
    };
    if role.runs_workers() || role.runs_compaction() {
        let workers = role.runs_workers();
        let compaction = role.runs_compaction();
        let journey_runtime = if crate::config::runtime::journey_runtime_enabled() {
            open_engage_engine::journeys::JourneyRuntime::Durable
        } else {
            open_engage_engine::journeys::JourneyRuntime::Legacy
        };
        let workflow_runtime = if crate::config::runtime::workflow_runtime_enabled() {
            match open_engage_engine::workflow_runtime::WorkflowRuntime::new(
                workflow_runtime_config(),
            ) {
                Ok(runtime) => Some(Arc::new(runtime)),
                Err(error) => {
                    tracing::warn!(worker = "workflow", %error, "workflow runtime disabled");
                    None
                }
            }
        } else {
            None
        };
        builder.with_ticks(move |ticks, _| {
            if workers {
                // Each domain gets its own cadence. A slow provider or import must
                // not delay timers, privacy work or segment freshness.
                macro_rules! register_worker {
                    ($module:ident,$beat:ident) => {
                        ticks
                            .every(1.seconds(), || async {
                                let svc = services().await?;
                                match open_engage_engine::$module::tick(&svc.pool, &svc.config).await {
                                    Ok(_) => $beat.store(chrono::Utc::now().timestamp(), Ordering::Relaxed),
                                    Err(error) => tracing::warn!(worker = stringify!($module), %error, "worker tick failed"),
                                }
                                Ok(())
                            })
                            .name(stringify!($module))
                            .immediately();
                    };
                }
                register_worker!(segments, SEGMENTS);
                ticks
                    .every(1.seconds(), move || async move {
                        let svc = services().await?;
                        match open_engage_engine::journeys::tick_with_mode(
                            &svc.pool,
                            &svc.config,
                            journey_runtime,
                        )
                        .await
                        {
                            Ok(_) => JOURNEYS
                                .store(chrono::Utc::now().timestamp(), Ordering::Relaxed),
                            Err(error) => {
                                tracing::warn!(worker = "journeys", %error, "worker tick failed")
                            }
                        }
                        Ok(())
                    })
                    .name("journeys")
                    .immediately();
                register_worker!(delivery, DELIVERY);
                register_worker!(security, PRIVACY);
                register_worker!(import_engine, IMPORT);
                register_worker!(connectors, CONNECTORS);
                if let Some(runtime) = workflow_runtime.clone() {
                    ticks
                        .every(1.seconds(), move || {
                            let runtime = Arc::clone(&runtime);
                            async move {
                                let svc = services().await?;
                                match runtime.tick(&svc.pool).await {
                                    Ok(_) => WORKFLOW
                                        .store(chrono::Utc::now().timestamp(), Ordering::Relaxed),
                                    Err(error) => tracing::warn!(
                                        worker = "workflow",
                                        %error,
                                        "worker tick failed"
                                    ),
                                }
                                Ok(())
                            }
                        })
                        .name("workflow")
                        .immediately();
                }
            }
            if compaction {
                ticks
                    .every(60.seconds(), || async {
                        maintain_partitions(services().await?).await;
                        Ok(())
                    })
                    .name("event-partitions")
                    .immediately();
            }
        })
    } else {
        builder
    }
}

static SEGMENTS: AtomicI64 = AtomicI64::new(0);
static JOURNEYS: AtomicI64 = AtomicI64::new(0);
static DELIVERY: AtomicI64 = AtomicI64::new(0);
static PRIVACY: AtomicI64 = AtomicI64::new(0);
static IMPORT: AtomicI64 = AtomicI64::new(0);
static CONNECTORS: AtomicI64 = AtomicI64::new(0);
static WORKFLOW: AtomicI64 = AtomicI64::new(0);

pub(crate) fn workers_ready() -> bool {
    let now = chrono::Utc::now().timestamp();
    let legacy = [
        &SEGMENTS,
        &JOURNEYS,
        &DELIVERY,
        &PRIVACY,
        &IMPORT,
        &CONNECTORS,
    ]
    .iter()
    .all(|beat| fresh(now, beat.load(Ordering::Relaxed)));
    legacy
        && workflow_ready(
            now,
            crate::config::runtime::workflow_runtime_enabled(),
            WORKFLOW.load(Ordering::Relaxed),
        )
}

fn workflow_ready(now: i64, enabled: bool, beat: i64) -> bool {
    !enabled || fresh(now, beat)
}

/// Enabled app worker ticks run state but registers no activity handlers, so
/// activity dispatch is disabled to keep tasks pending instead of failing them.
pub(crate) fn workflow_runtime_config()
-> open_engage_engine::workflow_runtime::WorkflowRuntimeConfig {
    open_engage_engine::workflow_runtime::WorkflowRuntimeConfig {
        activity_dispatch: false,
        ..Default::default()
    }
}

fn fresh(now: i64, beat: i64) -> bool {
    beat > 0 && (0..=60).contains(&now.saturating_sub(beat))
}

#[test]
fn worker_readiness_requires_a_recent_successful_pass() {
    assert!(!fresh(100, 0));
    assert!(!fresh(100, 101));
    assert!(fresh(100, 40));
    assert!(!fresh(100, 39));
    assert!(workflow_ready(100, false, 0));
    assert!(!workflow_ready(100, true, 0));
    assert!(workflow_ready(100, true, 40));
}

#[test]
fn enabled_workflow_worker_disables_activity_dispatch_without_handlers() {
    assert!(!workflow_runtime_config().activity_dispatch);
}

/// Hourly events-partition maintenance cadence (idempotent lookahead).
const PARTITION_MAINTENANCE_INTERVAL_SECS: i64 = 3600;
static LAST_PARTITION_MAINTENANCE: AtomicI64 = AtomicI64::new(0);

async fn maintain_partitions(svc: &crate::services::Services) {
    let now = chrono::Utc::now().timestamp();
    if now - LAST_PARTITION_MAINTENANCE.load(Ordering::Relaxed)
        < PARTITION_MAINTENANCE_INTERVAL_SECS
    {
        return;
    }
    LAST_PARTITION_MAINTENANCE.store(now, Ordering::Relaxed);
    match open_engage_engine::maintenance::maintain_event_partitions(&svc.pool).await {
        Ok(report) => {
            if let Some(alert) = report.default_alert {
                tracing::warn!(
                    detected_rows = alert.detected_rows,
                    remaining_rows = alert.remaining_rows,
                    "events DEFAULT partition rows require attention"
                );
            }
            for skipped in report.skipped {
                tracing::warn!(
                    partition = %skipped.partition,
                    reason = ?skipped.reason,
                    "skipped expired partition drop"
                );
            }
        }
        Err(e) => {
            tracing::warn!(error = %e, "partition maintenance failed");
            // Retry after a minute instead of on every tick.
            LAST_PARTITION_MAINTENANCE.store(
                now - PARTITION_MAINTENANCE_INTERVAL_SECS + 60,
                Ordering::Relaxed,
            );
        }
    }
}

pub fn create() -> Application {
    configure().create()
}
