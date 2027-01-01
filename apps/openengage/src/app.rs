use std::ffi::OsString;
use std::process::{Command, ExitCode};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, LazyLock};

use laravel::foundation::ApplicationBuilder;
use laravel::time::ToSpan;
use laravel::{Application, inertia};
use tracing::Instrument;

use crate::config::role::Role;
use crate::http::middleware::{HandleInertiaRequests, TraceMiddleware};
use crate::routes;
use crate::services::services;

pub fn configure() -> ApplicationBuilder {
    configure_for_role(Role::AllInOne)
}

/// Resolve the process role (CLI > env/dotenv > binary default), validate
/// resource config eagerly for serving processes, then run the framework.
pub fn run_with_default_role(default_role: Role) -> ExitCode {
    let args: Vec<OsString> = std::env::args_os().collect();
    let rest = args.get(1..).unwrap_or_default();
    let (cli_role, clean_rest, stripped) = match Role::split_cli_role(rest) {
        Ok(parts) => parts,
        Err(error) => {
            eprintln!("error: {error}");
            return ExitCode::from(2);
        }
    };
    let role = match cli_role {
        Some(role) => role,
        None => match Role::from_process_env_opt() {
            Ok(Some(role)) => role,
            Ok(None) => default_role,
            Err(error) => {
                eprintln!("error: {error}");
                return ExitCode::from(2);
            }
        },
    };
    if stripped {
        // The framework reads process argv itself; restart cleanly without
        // leading `--role` options and carry the resolved role through env.
        return relaunch(&clean_rest, role);
    }
    Role::set_process_role(role);
    if serve_invocation(&clean_rest)
        && let Err(error) = crate::config::resources::ResourceConfig::from_process(role)
    {
        eprintln!("error: {error}");
        return ExitCode::from(2);
    }
    configure_for_role(role).run()
}

fn serve_invocation(args: &[OsString]) -> bool {
    match args.first() {
        None => true,
        Some(first) => first.to_str() == Some("serve"),
    }
}

#[cfg(unix)]
fn relaunch(args: &[OsString], role: Role) -> ExitCode {
    use std::os::unix::process::CommandExt;

    let program =
        std::env::current_exe().unwrap_or_else(|_| std::path::PathBuf::from("openengage"));
    let mut command = Command::new(program);
    command.args(args).env("OPENENGAGE_ROLE", role.as_str());
    let error = command.exec();
    eprintln!(
        "error: failed to restart with role '{}': {error}",
        role.as_str()
    );
    ExitCode::from(1)
}

#[cfg(not(unix))]
fn relaunch(args: &[OsString], role: Role) -> ExitCode {
    let program =
        std::env::current_exe().unwrap_or_else(|_| std::path::PathBuf::from("openengage"));
    match Command::new(program)
        .args(args)
        .env("OPENENGAGE_ROLE", role.as_str())
        .status()
    {
        Ok(status) => ExitCode::from(status.code().unwrap_or(1) as u8),
        Err(error) => {
            eprintln!(
                "error: failed to restart with role '{}': {error}",
                role.as_str()
            );
            ExitCode::from(1)
        }
    }
}

/// Build the application for a selected role. All-in-one keeps the exact
/// registration order of the original single-process entry point.
pub fn configure_for_role(role: Role) -> ApplicationBuilder {
    if let Err(error) = crate::compatibility::validate_startup_flags() {
        panic!("invalid compatibility capability flags: {error}");
    }
    Role::set_process_role(role);
    let segment_runtime = if crate::config::runtime::segment_runtime_enabled() {
        open_engage_engine::segments::SegmentRuntime::Durable
    } else {
        open_engage_engine::segments::SegmentRuntime::Legacy
    };
    open_engage_storage::segments::set_segment_runtime(segment_runtime);
    let builder = Application::configure().with_commands(|commands, _| {
        commands.add::<crate::console::UserCli>();
        commands.add::<crate::console::ApiKeyCli>();
        commands.add::<crate::console::AuditCli>();
        commands.add::<crate::console::MigrateCli>();
        commands.add::<crate::console::MigrateStatusCli>();
        commands.add::<crate::console::FreshCli>();
        commands.add::<crate::console::MakeMigrationCli>();
        commands.add::<crate::console::SchemaDumpCli>();
        commands.add::<crate::console::CompactionCli>();
        commands.add::<crate::console::StatusCli>();
        commands.add::<crate::console::DoctorCli>();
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
                middleware.global.append(TraceMiddleware);
                middleware.web(|web| {
                    web.append(inertia::middleware(HandleInertiaRequests));
                });
            })
    } else {
        builder
            .with_routing(|routing, _| {
                routing
                    .routes(routes::plain::health_routes)
                    .health("/up");
            })
            .with_middleware(|middleware, _| {
                middleware.global.append(TraceMiddleware);
            })
    };
    if role.runs_workers() || role.runs_compaction() || role.runs_analytics() {
        let workers = role.runs_workers();
        let compaction = role.runs_compaction();
        let analytics = role.runs_analytics();
        let journey_runtime = match crate::config::runtime::journey_runtime_mode() {
            crate::config::runtime::JourneyRuntimeMode::Workflow => {
                open_engage_engine::journeys::JourneyRuntime::Workflow
            }
            crate::config::runtime::JourneyRuntimeMode::Durable => {
                open_engage_engine::journeys::JourneyRuntime::Durable
            }
            crate::config::runtime::JourneyRuntimeMode::Legacy => {
                open_engage_engine::journeys::JourneyRuntime::Legacy
            }
        };
        let delivery_runtime = if crate::config::runtime::delivery_runtime_enabled() {
            open_engage_engine::delivery::DeliveryRuntime::Durable
        } else {
            open_engage_engine::delivery::DeliveryRuntime::Legacy
        };
        let connector_runtime = if crate::config::runtime::connector_runtime_enabled() {
            open_engage_engine::connectors::ConnectorRuntime::Durable
        } else {
            open_engage_engine::connectors::ConnectorRuntime::Legacy
        };
        let import_runtime = if crate::config::runtime::import_runtime_enabled() {
            open_engage_engine::import_engine::ImportQueueRuntime::Durable
        } else {
            open_engage_engine::import_engine::ImportQueueRuntime::Legacy
        };
        let privacy_runtime = if crate::config::runtime::privacy_runtime_enabled() {
            open_engage_engine::security::PrivacyRuntime::Durable
        } else {
            open_engage_engine::security::PrivacyRuntime::Legacy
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
                ticks
                    .every(1.seconds(), move || async move {
                        let svc = services().await?;
                        run_worker_tick(svc, &SEGMENTS, "segments", move |svc| async move {
                            let batch = svc.resources.claim_batch_size;
                            open_engage_engine::segments::tick_with_runtime_batch(
                                svc.worker_pool(),
                                &svc.config,
                                open_engage_engine::segments::evaluator_mode(),
                                segment_runtime,
                                batch,
                            )
                            .await
                        })
                        .await;
                        Ok(())
                    })
                    .name("segments")
                    .immediately();
                ticks
                    .every(1.seconds(), move || async move {
                        let svc = services().await?;
                        run_worker_tick(svc, &JOURNEYS, "journeys", |svc| async move {
                            let batch = svc.resources.claim_batch_size;
                            open_engage_engine::journeys::tick_with_mode_batch(
                                svc.worker_pool(),
                                &svc.config,
                                journey_runtime,
                                batch,
                            )
                            .await
                        })
                        .await;
                        Ok(())
                    })
                    .name("journeys")
                    .immediately();
                ticks
                    .every(1.seconds(), move || async move {
                        let svc = services().await?;
                        run_worker_tick(svc, &DELIVERY, "delivery", move |svc| async move {
                            let batch = svc.resources.claim_batch_size;
                            open_engage_engine::delivery::tick_with_mode_batch(
                                svc.worker_pool(),
                                &svc.config,
                                delivery_runtime,
                                batch,
                            )
                            .await
                        })
                        .await;
                        Ok(())
                    })
                    .name("delivery")
                    .immediately();
                ticks
                    .every(1.seconds(), move || async move {
                        let svc = services().await?;
                        run_worker_tick(svc, &PRIVACY, "security", move |svc| async move {
                            let started = std::time::Instant::now();
                            let result = open_engage_engine::security::tick_with_mode(
                                svc.worker_pool(),
                                &svc.config,
                                privacy_runtime,
                            )
                            .await;
                            let elapsed = started.elapsed();
                            if let Ok(report) = &result
                                && let Some(step) = report.erasure_step.as_deref()
                            {
                                crate::metrics::record_erasure_step(step, elapsed);
                            }
                            result.map(|_| ())
                        })
                        .await;
                        Ok(())
                    })
                    .name("security")
                    .immediately();
                ticks
                    .every(1.seconds(), move || async move {
                        let svc = services().await?;
                        run_worker_tick(svc, &IMPORT, "import_engine", move |svc| async move {
                            let _permit = match svc
                                .scheduler
                                .admit(open_engage_storage::scheduler::Work::default_tenant(
                                    open_engage_storage::scheduler::WorkClass::Import,
                                ))
                                .await
                            {
                                Ok(permit) => permit,
                                Err(error) => {
                                    tracing::warn!(
                                        worker = "import_engine",
                                        %error,
                                        "import tick deferred by scheduler"
                                    );
                                    return Ok(());
                                }
                            };
                            open_engage_engine::import_engine::tick_with_mode(
                                svc.worker_pool(),
                                &svc.config,
                                import_runtime,
                            )
                            .await
                            .map(|_| ())
                        })
                        .await;
                        Ok(())
                    })
                    .name("import_engine")
                    .immediately();
                ticks
                    .every(1.seconds(), move || async move {
                        let svc = services().await?;
                        run_worker_tick(svc, &CONNECTORS, "connectors", move |svc| async move {
                            let batch = svc.resources.claim_batch_size;
                            open_engage_engine::connectors::tick_with_mode_batch(
                                svc.worker_pool(),
                                &svc.config,
                                connector_runtime,
                                batch,
                            )
                            .await
                        })
                        .await;
                        Ok(())
                    })
                    .name("connectors")
                    .immediately();
                if let Some(runtime) = workflow_runtime.clone() {
                    ticks
                        .every(1.seconds(), move || {
                            let runtime = Arc::clone(&runtime);
                            async move {
                                let svc = services().await?;
                                run_worker_tick(svc, &WORKFLOW, "workflow", |svc| {
                                    let runtime = Arc::clone(&runtime);
                                    async move {
                                        let batch = svc.resources.claim_batch_size;
                                        runtime
                                            .tick_with_budget(svc.worker_pool(), batch)
                                            .await
                                            .map(|report| {
                                                crate::metrics::record_worker_lease_events(
                                                    "worker",
                                                    report.tasks_reclaimed
                                                        .saturating_add(report.runs_reclaimed),
                                                    report.skipped,
                                                );
                                            })
                                    }
                                })
                                .await;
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
                        let svc = services().await?;
                        maintain_compaction(svc).await;
                        Ok(())
                    })
                    .name("compaction")
                    .immediately();
                ticks
                    .every(60.seconds(), || async {
                        let svc = services().await?;
                        maintain_partitions(svc).await;
                        Ok(())
                    })
                    .name("event-partitions")
                    .immediately();
                ticks
                    .every(60.seconds(), || async {
                        let svc = services().await?;
                        maintain_backfill(svc).await;
                        Ok(())
                    })
                    .name("compaction-backfill")
                    .immediately();
                ticks
                    .every(60.seconds(), || async {
                        let svc = services().await?;
                        maintain_retention(svc).await;
                        Ok(())
                    })
                    .name("retention")
                    .immediately();
            }
            if (workers || analytics) && crate::config::runtime::projections_enabled() {
                ticks
                    .every(1.seconds(), || async {
                        let svc = services().await?;
                        match open_engage_engine::projection::tick(&svc.pool).await {
                            Ok(_) => PROJECTIONS
                                .store(chrono::Utc::now().timestamp(), Ordering::Relaxed),
                            Err(error) => {
                                tracing::warn!(worker = "projections", %error, "worker tick failed")
                            }
                        }
                        Ok(())
                    })
                    .name("projections")
                    .immediately();
            }
        })
    } else {
        builder
    }
}

/// Reserve the configured claim batch from the worker queue budget for one
/// tick. Exhaustion defers the tick (transient backpressure keeps readiness).
fn admit_worker(
    svc: &'static crate::services::Services,
) -> Option<open_engage_storage::resources::QueuePermit> {
    let batch = svc.resources.claim_batch_size;
    let bytes = batch.saturating_mul(open_engage_storage::durable::MAX_PAYLOAD_BYTES);
    match svc.worker_queue.try_acquire(batch, bytes) {
        Ok(permit) => Some(permit),
        Err(error) => {
            crate::metrics::record_queue_rejected("worker", "queue_full");
            crate::metrics::record_admission_deferred("worker", "queue_full");
            tracing::warn!(worker = "admission", batch, %error, "worker tick deferred");
            None
        }
    }
}

async fn run_worker_tick<F, Fut, E>(
    svc: &'static crate::services::Services,
    beat: &'static AtomicI64,
    worker: &'static str,
    run: F,
) where
    F: FnOnce(&'static crate::services::Services) -> Fut,
    Fut: std::future::Future<Output = Result<(), E>>,
    E: std::fmt::Display,
{
    let span = tracing::info_span!(
        "worker.tick",
        worker,
        outcome = tracing::field::Empty,
    );
    let Some(_permit) = admit_worker(svc) else {
        beat.store(chrono::Utc::now().timestamp(), Ordering::Relaxed);
        span.record("outcome", "deferred");
        return;
    };
    match run(svc).instrument(span.clone()).await {
        Ok(()) => {
            span.record("outcome", "ok");
            beat.store(chrono::Utc::now().timestamp(), Ordering::Relaxed);
        }
        Err(error) => {
            span.record("outcome", "error");
            let detail = crate::observability::redact_text(&error.to_string());
            tracing::warn!(worker, detail = %detail, "worker tick failed");
            crate::metrics::record_failure("worker_tick", worker);
        }
    }
}

static PROCESS_STARTED_AT: LazyLock<i64> = LazyLock::new(|| chrono::Utc::now().timestamp());

/// Freshness view of one background loop for readiness, metrics and `status`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerStatus {
    pub name: &'static str,
    pub enabled: bool,
    pub heartbeat: i64,
    pub freshness_seconds: i64,
}

pub fn worker_statuses() -> Vec<WorkerStatus> {
    let role = Role::process_role();
    let workers = role.runs_workers();
    let now = chrono::Utc::now().timestamp();
    let workflow = workers && crate::config::runtime::workflow_runtime_enabled();
    let compaction = role.runs_compaction()
        && open_engage_engine::maintenance::compaction_enabled().unwrap_or(false);
    let entries: [(&'static str, bool, i64); 8] = [
        ("segments", workers, SEGMENTS.load(Ordering::Relaxed)),
        ("journeys", workers, JOURNEYS.load(Ordering::Relaxed)),
        ("delivery", workers, DELIVERY.load(Ordering::Relaxed)),
        ("security", workers, PRIVACY.load(Ordering::Relaxed)),
        ("import", workers, IMPORT.load(Ordering::Relaxed)),
        ("connectors", workers, CONNECTORS.load(Ordering::Relaxed)),
        ("workflow", workflow, WORKFLOW.load(Ordering::Relaxed)),
        ("compaction", compaction, COMPACTION.load(Ordering::Relaxed)),
    ];
    entries
        .into_iter()
        .map(|(name, enabled, heartbeat)| WorkerStatus {
            name,
            enabled,
            heartbeat,
            freshness_seconds: freshness_seconds(now, heartbeat),
        })
        .collect()
}

fn freshness_seconds(now: i64, beat: i64) -> i64 {
    let since = if beat > 0 { beat } else { *PROCESS_STARTED_AT };
    now.saturating_sub(since).max(0)
}

static SEGMENTS: AtomicI64 = AtomicI64::new(0);
static JOURNEYS: AtomicI64 = AtomicI64::new(0);
static DELIVERY: AtomicI64 = AtomicI64::new(0);
static PRIVACY: AtomicI64 = AtomicI64::new(0);
static IMPORT: AtomicI64 = AtomicI64::new(0);
static CONNECTORS: AtomicI64 = AtomicI64::new(0);
static WORKFLOW: AtomicI64 = AtomicI64::new(0);
static PROJECTIONS: AtomicI64 = AtomicI64::new(0);
static COMPACTION: AtomicI64 = AtomicI64::new(0);
static BACKFILL: AtomicI64 = AtomicI64::new(0);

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
        && projections_ready(
            now,
            crate::config::runtime::projections_enabled(),
            PROJECTIONS.load(Ordering::Relaxed),
        )
}

fn workflow_ready(now: i64, enabled: bool, beat: i64) -> bool {
    !enabled || fresh(now, beat)
}

fn projections_ready(now: i64, enabled: bool, beat: i64) -> bool {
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
    fresh_within(now, beat, 60)
}

fn fresh_within(now: i64, beat: i64, horizon: i64) -> bool {
    beat > 0 && (0..=horizon).contains(&now.saturating_sub(beat))
}

pub(crate) fn compaction_ready() -> bool {
    let enabled = match open_engage_engine::maintenance::compaction_enabled() {
        Ok(enabled) => enabled,
        Err(_) => return false,
    };
    let now = chrono::Utc::now().timestamp();
    compaction_ready_at(now, COMPACTION.load(Ordering::Relaxed), enabled)
}

fn compaction_ready_at(now: i64, beat: i64, enabled: bool) -> bool {
    !enabled || fresh(now, beat)
}

pub(crate) fn backfill_ready() -> bool {
    let enabled = match open_engage_engine::maintenance::backfill_enabled() {
        Ok(enabled) => enabled,
        Err(_) => return false,
    };
    let now = chrono::Utc::now().timestamp();
    backfill_ready_at(now, BACKFILL.load(Ordering::Relaxed), enabled)
}

fn backfill_ready_at(now: i64, beat: i64, enabled: bool) -> bool {
    !enabled || fresh(now, beat)
}

#[test]
fn worker_readiness_requires_a_recent_successful_pass() {
    assert!(!fresh(100, 0));
    assert!(!fresh(100, 101));
    assert!(fresh(100, 40));
    assert!(!fresh(100, 39));
    assert!(fresh_within(100, 40, 120));
    assert!(!fresh_within(100, 100 - 121, 120));
    assert!(workflow_ready(100, false, 0));
    assert!(!workflow_ready(100, true, 0));
    assert!(workflow_ready(100, true, 40));
    assert!(projections_ready(100, false, 0));
    assert!(!projections_ready(100, true, 0));
    assert!(projections_ready(100, true, 40));
    assert!(!projections_ready(100, true, 39));
}

#[test]
fn enabled_workflow_worker_disables_activity_dispatch_without_handlers() {
    assert!(!workflow_runtime_config().activity_dispatch);
}

#[test]
fn compaction_readiness_requires_a_recent_beat_only_when_enabled() {
    assert!(compaction_ready_at(100, 0, false));
    assert!(compaction_ready_at(100, 40, true));
    assert!(!compaction_ready_at(100, 39, true));
    assert!(!compaction_ready_at(100, 0, true));
}

#[test]
fn backfill_readiness_requires_a_recent_beat_only_when_enabled() {
    assert!(backfill_ready_at(100, 0, false));
    assert!(backfill_ready_at(100, 40, true));
    assert!(!backfill_ready_at(100, 39, true));
    assert!(!backfill_ready_at(100, 0, true));
}

#[tokio::test]
async fn compaction_alerts_run_even_after_failed_pass() {
    let alerted = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flag = std::sync::Arc::clone(&alerted);
    let alerts = async move {
        flag.store(true, Ordering::Relaxed);
    };
    handle_compaction_result(
        Err(open_engage_engine::EngineError::Internal(
            "boom".to_string(),
        )),
        alerts,
    )
    .await;
    assert!(
        alerted.load(Ordering::Relaxed),
        "alert checks must run outside the success branch"
    );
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
    match open_engage_engine::maintenance::maintain_event_partitions(svc.compaction_pool()).await
    {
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
            let detail = crate::observability::redact_text(&e.to_string());
            tracing::warn!(detail = %detail, "partition maintenance failed");
            crate::metrics::record_failure("partition_maintenance", "compaction");
            // Retry after a minute instead of on every tick.
            LAST_PARTITION_MAINTENANCE.store(
                now - PARTITION_MAINTENANCE_INTERVAL_SECS + 60,
                Ordering::Relaxed,
            );
        }
    }
}

async fn maintain_compaction(svc: &crate::services::Services) {
    match open_engage_engine::maintenance::compaction_enabled() {
        Ok(true) => {}
        Ok(false) => return,
        Err(error) => {
            tracing::warn!(%error, "compaction disabled: invalid configuration");
            return;
        }
    }
    let _permit = match svc
        .scheduler
        .admit(open_engage_storage::scheduler::Work::default_tenant(
            open_engage_storage::scheduler::WorkClass::Compaction,
        ))
        .await
    {
        Ok(permit) => permit,
        Err(error) => {
            COMPACTION.store(chrono::Utc::now().timestamp(), Ordering::Relaxed);
            tracing::warn!(%error, "compaction deferred by scheduler");
            return;
        }
    };
    let result =
        open_engage_engine::maintenance::maintain_compaction(svc.compaction_pool()).await;
    handle_compaction_result(result, emit_compaction_alerts(svc)).await;
}

async fn maintain_backfill(svc: &crate::services::Services) {
    match open_engage_engine::maintenance::backfill_enabled() {
        Ok(true) => {}
        Ok(false) => return,
        Err(error) => {
            tracing::warn!(%error, "backfill disabled: invalid configuration");
            return;
        }
    }
    match open_engage_engine::maintenance::maintain_backfill(&svc.pool).await {
        Ok(progress) => {
            BACKFILL.store(chrono::Utc::now().timestamp(), Ordering::Relaxed);
            if progress.planned > 0
                || progress.verified > 0
                || progress.deferred > 0
                || progress.failed > 0
                || progress.aborted > 0
            {
                tracing::info!(
                    planned = progress.planned,
                    verified = progress.verified,
                    deferred = progress.deferred,
                    failed = progress.failed,
                    aborted = progress.aborted,
                    holds_released = progress.holds_released,
                    "backfill pass completed"
                );
            }
        }
        Err(error) => tracing::warn!(%error, "backfill maintenance failed"),
    }
}

async fn maintain_retention(svc: &crate::services::Services) {
    match open_engage_engine::maintenance::retention_enabled() {
        Ok(true) => {}
        Ok(false) => return,
        Err(error) => {
            tracing::warn!(%error, "retention disabled: invalid configuration");
            return;
        }
    }
    let result = open_engage_engine::maintenance::maintain_retention(svc.compaction_pool()).await;
    match result {
        Ok(report) => {
            if !report.jobs.is_empty() {
                tracing::info!(
                    run_id = ?report.run_id,
                    dry_run = report.dry_run,
                    jobs = report.jobs.len(),
                    completed = report.completed_jobs,
                    dry_run_jobs = report.dry_run_jobs,
                    blocked = report.blocked_jobs,
                    failed = report.failed_jobs,
                    deferred = report.deferred_jobs,
                    "retention pass completed"
                );
            }
            if report.blocked_jobs > 0 || report.failed_jobs > 0 {
                tracing::warn!(
                    blocked = report.blocked_jobs,
                    failed = report.failed_jobs,
                    "retention jobs blocked or failed"
                );
            }
            for job in &report.jobs {
                match &job.outcome {
                    open_engage_storage::retention::LifecycleOutcome::Blocked { reason } => {
                        tracing::warn!(
                            job_id = %job.job_id,
                            data_class = job.data_class.as_str(),
                            reason = %reason,
                            "retention job blocked"
                        );
                    }
                    open_engage_storage::retention::LifecycleOutcome::Failed { code } => {
                        tracing::warn!(
                            job_id = %job.job_id,
                            data_class = job.data_class.as_str(),
                            code = %code,
                            "retention job failed"
                        );
                    }
                    _ => {}
                }
            }
        }
        Err(error) => tracing::warn!(%error, "retention maintenance failed"),
    }
    emit_retention_alerts().await;
}

async fn emit_retention_alerts() {
    let config = match open_engage_engine::maintenance::retention_config() {
        Ok(config) => config,
        Err(error) => {
            tracing::warn!(%error, "retention alerts skipped: invalid configuration");
            return;
        }
    };
    match open_engage_storage::compaction::headroom(&config.headroom_path) {
        Ok(headroom) => {
            if headroom.usable_bytes == 0 {
                return;
            }
            let used_ratio =
                (1.0 - headroom.free_bytes as f64 / headroom.usable_bytes as f64).clamp(0.0, 1.0);
            if used_ratio >= config.headroom_critical_ratio {
                tracing::warn!(
                    used_ratio,
                    free_bytes = headroom.free_bytes,
                    usable_bytes = headroom.usable_bytes,
                    headroom_path = %config.headroom_path,
                    "retention disk headroom critical"
                );
            } else if used_ratio >= config.headroom_warn_ratio {
                tracing::warn!(
                    used_ratio,
                    free_bytes = headroom.free_bytes,
                    usable_bytes = headroom.usable_bytes,
                    headroom_path = %config.headroom_path,
                    "retention disk headroom warning"
                );
            }
        }
        Err(error) => {
            tracing::warn!(
                headroom_path = %config.headroom_path,
                %error,
                "retention headroom unavailable"
            );
        }
    }
}

async fn handle_compaction_result<F>(
    result: Result<
        open_engage_storage::compaction::CompactionRunReport,
        open_engage_engine::EngineError,
    >,
    alerts: F,
) where
    F: std::future::Future<Output = ()>,
{
    match result {
        Ok(report) => {
            COMPACTION.store(chrono::Utc::now().timestamp(), Ordering::Relaxed);
            for (kind, phase, duration) in &report.job_durations {
                crate::metrics::observe_compaction_job_duration(kind, phase, *duration);
            }
            if report.swept_orphans > 0 || report.enqueued > 0 || report.claimed > 0 {
                tracing::info!(
                    swept_orphans = report.swept_orphans,
                    enqueued = report.enqueued,
                    claimed = report.claimed,
                    sealed = report.sealed,
                    already_sealed = report.already_sealed,
                    empty = report.empty,
                    deferred = report.deferred,
                    "compaction pass completed"
                );
            }
        }
        Err(error) => {
            let detail = crate::observability::redact_text(&error.to_string());
            tracing::warn!(detail = %detail, "compaction maintenance failed");
            crate::metrics::record_failure("compaction_pass", "compaction");
        }
    }
    alerts.await;
}

async fn emit_compaction_alerts(svc: &crate::services::Services) {
    let config = match open_engage_engine::maintenance::compaction_config() {
        Ok(config) => config,
        Err(error) => {
            tracing::warn!(%error, "compaction alerts skipped: invalid configuration");
            return;
        }
    };
    let pool = svc.compaction_pool();
    match open_engage_storage::metrics::compaction_job_counts(pool).await {
        Ok(counts) => {
            let dead: i64 = counts.iter().map(|(_, _, dead)| *dead).sum();
            if dead > 0 {
                tracing::warn!(
                    dead_jobs = dead,
                    "compaction dead-lettered jobs require attention"
                );
            }
        }
        Err(error) => {
            tracing::warn!(%error, "compaction alert query failed: job counts");
        }
    }
    match open_engage_storage::metrics::compaction_task_counts(pool).await {
        Ok(counts) => {
            let dead: i64 = counts
                .iter()
                .filter(|(status, _)| status == "dead")
                .map(|(_, count)| *count)
                .sum();
            if dead > 0 {
                tracing::warn!(
                    dead_tasks = dead,
                    "compaction dead-lettered scheduler tasks require attention"
                );
            }
        }
        Err(error) => {
            tracing::warn!(%error, "compaction alert query failed: task counts");
        }
    }
    match open_engage_storage::lifecycle::effective_pause_snapshot(pool, config.paused).await {
        Ok(pause) => {
            if pause.paused {
                tracing::warn!(
                    reason = pause.reason.map(|value| value.as_str()).unwrap_or("unknown"),
                    paused_by = pause.actor.as_deref().unwrap_or("unknown"),
                    "compaction scheduler is paused"
                );
            }
        }
        Err(error) => {
            tracing::warn!(%error, "compaction pause state unavailable");
        }
    }
    let width_seconds = config.window_width.num_seconds();
    match open_engage_storage::metrics::compaction_window_stats(pool, width_seconds).await {
        Ok((unsealed_windows, lag_seconds)) => {
            // Alert when the oldest unsealed closed window is older than two windows.
            if lag_seconds > 2.0 * width_seconds as f64 {
                tracing::warn!(
                    lag_seconds,
                    unsealed_windows,
                    window_width_seconds = width_seconds,
                    "compaction lag exceeds two windows"
                );
            }
        }
        Err(error) => {
            tracing::warn!(%error, "compaction alert query failed: window stats");
        }
    }
    match open_engage_storage::compaction::headroom(&config.headroom_path) {
        Ok(headroom) => {
            let reserve_bytes = open_engage_storage::compaction::effective_reserve_bytes(
                headroom,
                config.headroom_reserve_fraction,
                config.headroom_reserve_bytes,
            );
            if headroom.free_bytes < reserve_bytes {
                tracing::warn!(
                    free_bytes = headroom.free_bytes,
                    reserve_bytes,
                    usable_bytes = headroom.usable_bytes,
                    headroom_path = %config.headroom_path,
                    "compaction headroom below reserve"
                );
            }
        }
        Err(error) => {
            tracing::warn!(
                headroom_path = %config.headroom_path,
                %error,
                "compaction headroom unavailable"
            );
        }
    }
}

pub fn create() -> Application {
    configure().create()
}
