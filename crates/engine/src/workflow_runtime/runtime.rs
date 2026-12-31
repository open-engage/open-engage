//! PostgreSQL execution loop for the WF-001 workflow runtime.
//!
//! Pure decisions come from [`super::model`]; this module owns IO, leases,
//! fencing, wallet-free retries/backoff, durable timers/signals/activities and
//! metrics. Every run mutation commits atomically with its appended history
//! and DUR-001 task effects in one database transaction.

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use open_engage_storage::durable::{
    BackoffPolicy, Completion, FailOutcome, Failure, NewTask, RuntimeConfig, RuntimeError,
    TaskQueue, MAX_LEASE_TTL,
};
use open_engage_storage::security::{append_audit, NewAudit};
use open_engage_storage::workflow as store;
use open_engage_storage::workflow::{
    DefinitionRecord, DefinitionRevisionRecord, RunLease, RunRecord, StoredHistoryEvent,
    WorkflowStoreError, MAX_HISTORY_PAGE, WORKFLOW_ACTIVITY_TASK, WORKFLOW_TIMER_TASK,
};
use open_engage_storage::{BoxFuture, StorageError};
use serde_json::{json, Value};
use sqlx::postgres::PgConnection;
use sqlx::PgPool;
use uuid::Uuid;

use super::model::{
    command_id, decide, event_for_command, parse_definition, run_started_payload,
    validate_revision_compatibility, Decision, HistoryEvent, HistoryKind, ReplayContext,
    RetryPolicy, RunCommand, RunStatus, StepSpec, WorkflowError, MAX_REASON_CHARS,
};

const MAX_TICK_BUDGET: usize = 1_000;
const MAX_HISTORY_EVENTS_LIMIT: usize = 1_000_000;
const TIMER_TASK_MAX_ATTEMPTS: i32 = 3;
const TIMER_FIRED_COMMAND: &str = "timer_fired";

/// Runtime configuration for leases, batching and bounded replay reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkflowRuntimeConfig {
    pub lease_ttl: Duration,
    pub tick_budget: usize,
    pub max_history_events: usize,
    pub history_page_size: usize,
}

impl Default for WorkflowRuntimeConfig {
    fn default() -> Self {
        Self {
            lease_ttl: Duration::from_secs(30),
            tick_budget: 32,
            max_history_events: 10_000,
            history_page_size: 256,
        }
    }
}

/// Snapshot of runtime observability counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WorkflowMetrics {
    pub runs_started: u64,
    pub runs_completed: u64,
    pub runs_failed: u64,
    pub runs_cancelled: u64,
    pub replay_mismatches: u64,
    pub lease_reclaims: u64,
    pub activity_retries: u64,
    pub history_events_appended: u64,
    pub history_appends: u64,
    pub history_append_nanos_total: u64,
    pub signals_received: u64,
    pub signals_deduplicated: u64,
    pub signals_processed: u64,
    pub signals_ignored: u64,
    pub timers_fired: u64,
    pub activities_completed: u64,
    pub activities_failed: u64,
}

#[derive(Debug, Default)]
struct MetricCounters {
    runs_started: AtomicU64,
    runs_completed: AtomicU64,
    runs_failed: AtomicU64,
    runs_cancelled: AtomicU64,
    replay_mismatches: AtomicU64,
    lease_reclaims: AtomicU64,
    activity_retries: AtomicU64,
    history_events_appended: AtomicU64,
    history_appends: AtomicU64,
    history_append_nanos_total: AtomicU64,
    signals_received: AtomicU64,
    signals_deduplicated: AtomicU64,
    signals_processed: AtomicU64,
    signals_ignored: AtomicU64,
    timers_fired: AtomicU64,
    activities_completed: AtomicU64,
    activities_failed: AtomicU64,
}

impl MetricCounters {
    fn snapshot(&self) -> WorkflowMetrics {
        WorkflowMetrics {
            runs_started: self.runs_started.load(Ordering::Relaxed),
            runs_completed: self.runs_completed.load(Ordering::Relaxed),
            runs_failed: self.runs_failed.load(Ordering::Relaxed),
            runs_cancelled: self.runs_cancelled.load(Ordering::Relaxed),
            replay_mismatches: self.replay_mismatches.load(Ordering::Relaxed),
            lease_reclaims: self.lease_reclaims.load(Ordering::Relaxed),
            activity_retries: self.activity_retries.load(Ordering::Relaxed),
            history_events_appended: self.history_events_appended.load(Ordering::Relaxed),
            history_appends: self.history_appends.load(Ordering::Relaxed),
            history_append_nanos_total: self.history_append_nanos_total.load(Ordering::Relaxed),
            signals_received: self.signals_received.load(Ordering::Relaxed),
            signals_deduplicated: self.signals_deduplicated.load(Ordering::Relaxed),
            signals_processed: self.signals_processed.load(Ordering::Relaxed),
            signals_ignored: self.signals_ignored.load(Ordering::Relaxed),
            timers_fired: self.timers_fired.load(Ordering::Relaxed),
            activities_completed: self.activities_completed.load(Ordering::Relaxed),
            activities_failed: self.activities_failed.load(Ordering::Relaxed),
        }
    }
}

/// Bounded summary of one tick.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TickReport {
    pub runs_claimed: u64,
    pub runs_advanced: u64,
    pub timers_fired: u64,
    pub signals_processed: u64,
    pub signals_ignored: u64,
    pub activities_completed: u64,
    pub activities_failed: u64,
    pub dead_activities_failed: u64,
    pub tasks_reclaimed: u64,
    pub runs_reclaimed: u64,
    pub skipped: u64,
    pub replay_mismatches: u64,
    pub task_lag_seconds: i64,
}

/// Result of advancing one claimed run.
#[derive(Debug, Clone)]
pub struct AdvanceOutcome {
    pub run: RunRecord,
    pub appended_events: usize,
}

/// Receipt returned when a durable signal is recorded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SignalReceipt {
    pub signal_id: Uuid,
    pub deduplicated: bool,
}

/// Input passed to an activity handler. The idempotency key is deterministic
/// for `(run, node, epoch, activity_kind)` so retries/crash recovery reuse it.
#[derive(Debug, Clone, PartialEq)]
pub struct ActivityInput {
    pub run_id: Uuid,
    pub node_id: String,
    pub activity_kind: String,
    pub idempotency_key: String,
    pub input: Value,
}

/// Sanitized activity failure. No raw error messages or PII are accepted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActivityFailure {
    code: String,
    permanent: bool,
}

impl ActivityFailure {
    pub fn transient(code: &str) -> Self {
        Self {
            code: sanitize_failure_code(code),
            permanent: false,
        }
    }

    pub fn permanent(code: &str) -> Self {
        Self {
            code: sanitize_failure_code(code),
            permanent: true,
        }
    }

    pub fn code(&self) -> &str {
        &self.code
    }

    pub fn is_permanent(&self) -> bool {
        self.permanent
    }
}

fn sanitize_failure_code(raw: &str) -> String {
    let cleaned: String = raw
        .trim()
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '.'))
        .take(128)
        .collect();
    if cleaned.is_empty() {
        "activity_failed".to_string()
    } else {
        cleaned
    }
}

/// Async activity execution boundary.
pub trait ActivityHandler: Send + Sync {
    fn execute<'a>(&'a self, input: ActivityInput)
        -> BoxFuture<'a, Result<Value, ActivityFailure>>;
}

impl<F, Fut> ActivityHandler for F
where
    F: Fn(ActivityInput) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Value, ActivityFailure>> + Send + 'static,
{
    fn execute<'a>(
        &'a self,
        input: ActivityInput,
    ) -> BoxFuture<'a, Result<Value, ActivityFailure>> {
        Box::pin(async move { self(input).await })
    }
}

/// Identity adapter for closure activities.
pub fn fn_activity<F, Fut>(f: F) -> F
where
    F: Fn(ActivityInput) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Value, ActivityFailure>> + Send + 'static,
{
    f
}

/// Durable workflow runtime. Cheap to share behind an `Arc`; all mutable
/// state lives in PostgreSQL, metrics are atomics.
pub struct WorkflowRuntime {
    config: WorkflowRuntimeConfig,
    queue: TaskQueue,
    activities: HashMap<String, Arc<dyn ActivityHandler>>,
    metrics: MetricCounters,
}

enum SignalStep {
    Processed,
    Ignored,
    Deferred,
}

enum TimerStep {
    Fired,
    Busy,
    Skipped,
    Empty,
}

enum ActivityStep {
    Completed,
    Failed,
    Busy,
    Skipped,
    Empty,
}

enum DeadActivityStep {
    Processed,
    Skipped,
}

struct ActivityPayload {
    run_id: Uuid,
    node_id: String,
    activity_kind: String,
    idempotency_key: String,
    input: Value,
}

impl WorkflowRuntime {
    pub fn new(config: WorkflowRuntimeConfig) -> Result<Self, WorkflowError> {
        if config.lease_ttl.is_zero() || config.lease_ttl > MAX_LEASE_TTL {
            return Err(WorkflowError::invalid(
                "workflow.invalid_config",
                "lease_ttl must be positive and at most 24 hours",
            ));
        }
        if config.tick_budget == 0 || config.tick_budget > MAX_TICK_BUDGET {
            return Err(WorkflowError::invalid(
                "workflow.invalid_config",
                format!("tick_budget must be between 1 and {MAX_TICK_BUDGET}"),
            ));
        }
        if config.max_history_events == 0 || config.max_history_events > MAX_HISTORY_EVENTS_LIMIT {
            return Err(WorkflowError::invalid(
                "workflow.invalid_config",
                format!("max_history_events must be between 1 and {MAX_HISTORY_EVENTS_LIMIT}"),
            ));
        }
        let page_limit = MAX_HISTORY_PAGE as usize;
        if config.history_page_size == 0 || config.history_page_size > page_limit {
            return Err(WorkflowError::invalid(
                "workflow.invalid_config",
                format!("history_page_size must be between 1 and {page_limit}"),
            ));
        }
        let queue = TaskQueue::new(RuntimeConfig {
            max_batch: MAX_TICK_BUDGET,
            ..RuntimeConfig::default()
        })
        .map_err(runtime_error)?;
        Ok(Self {
            config,
            queue,
            activities: HashMap::new(),
            metrics: MetricCounters::default(),
        })
    }

    pub fn config(&self) -> &WorkflowRuntimeConfig {
        &self.config
    }

    pub fn metrics(&self) -> WorkflowMetrics {
        self.metrics.snapshot()
    }

    pub fn with_activity<H>(mut self, kind: impl Into<String>, handler: H) -> Self
    where
        H: ActivityHandler + 'static,
    {
        self.activities.insert(kind.into(), Arc::new(handler));
        self
    }

    // -----------------------------------------------------------------------
    // Definitions and revisions
    // -----------------------------------------------------------------------

    pub async fn create_definition(
        &self,
        pool: &PgPool,
        kind: &str,
        name: &str,
        spec: &Value,
    ) -> Result<DefinitionRecord, WorkflowError> {
        if name.trim().is_empty() || name.chars().count() > 200 {
            return Err(WorkflowError::invalid(
                "workflow.invalid_input",
                "definition name must be 1..=200 characters",
            ));
        }
        let parsed = parse_definition(spec, kind)?;
        let mut tx = pool.begin().await.map_err(db_error)?;
        let definition_id = Uuid::now_v7();
        store::insert_definition(&mut tx, definition_id, kind, name)
            .await
            .map_err(store_error)?;
        store::insert_definition_revision(&mut tx, definition_id, 1, kind, spec, &parsed.checksum)
            .await
            .map_err(store_error)?;
        let definition = store::set_active_revision(&mut tx, definition_id, 1)
            .await
            .map_err(store_error)?;
        write_audit(
            &mut tx,
            "workflow.definition.created",
            "workflow_definition",
            definition_id,
            json!({
                "kind": kind,
                "name": name,
                "revision": 1,
                "checksum": hex::encode(parsed.checksum),
            }),
        )
        .await?;
        tx.commit().await.map_err(db_error)?;
        Ok(definition)
    }

    pub async fn publish_revision(
        &self,
        pool: &PgPool,
        definition_id: Uuid,
        spec: &Value,
    ) -> Result<DefinitionRevisionRecord, WorkflowError> {
        let mut tx = pool.begin().await.map_err(db_error)?;
        let definition = store::lock_definition(&mut tx, definition_id)
            .await
            .map_err(store_error)?
            .ok_or_else(|| {
                WorkflowError::not_found(
                    "workflow.definition_not_found",
                    "definition does not exist",
                )
            })?;
        let latest = store::get_latest_revision(&mut tx, definition_id)
            .await
            .map_err(store_error)?
            .ok_or_else(|| {
                WorkflowError::not_found(
                    "workflow.revision_not_found",
                    "definition has no revision",
                )
            })?;
        let previous = parse_definition(&latest.spec, &definition.kind)?;
        let parsed = parse_definition(spec, &definition.kind)?;
        validate_revision_compatibility(&previous.spec, &parsed.spec)?;
        let Some(revision) = latest.revision.checked_add(1) else {
            return Err(WorkflowError::conflict(
                "workflow.revision_conflict",
                "revision overflow",
            ));
        };
        let record = store::insert_definition_revision(
            &mut tx,
            definition_id,
            revision,
            &definition.kind,
            spec,
            &parsed.checksum,
        )
        .await
        .map_err(store_error)?;
        write_audit(
            &mut tx,
            "workflow.revision.published",
            "workflow_definition",
            definition_id,
            json!({
                "revision": revision,
                "checksum": hex::encode(parsed.checksum),
            }),
        )
        .await?;
        tx.commit().await.map_err(db_error)?;
        Ok(record)
    }

    pub async fn set_active_revision(
        &self,
        pool: &PgPool,
        definition_id: Uuid,
        revision: i32,
    ) -> Result<DefinitionRecord, WorkflowError> {
        let mut tx = pool.begin().await.map_err(db_error)?;
        let definition = store::set_active_revision(&mut tx, definition_id, revision)
            .await
            .map_err(store_error)?;
        write_audit(
            &mut tx,
            "workflow.revision.activated",
            "workflow_definition",
            definition_id,
            json!({"revision": revision}),
        )
        .await?;
        tx.commit().await.map_err(db_error)?;
        Ok(definition)
    }

    pub async fn get_definition(
        &self,
        pool: &PgPool,
        definition_id: Uuid,
    ) -> Result<DefinitionRecord, WorkflowError> {
        let mut conn = pool.acquire().await.map_err(db_error)?;
        store::get_definition(&mut conn, definition_id)
            .await
            .map_err(store_error)?
            .ok_or_else(|| {
                WorkflowError::not_found(
                    "workflow.definition_not_found",
                    "definition does not exist",
                )
            })
    }

    pub async fn get_revision(
        &self,
        pool: &PgPool,
        definition_id: Uuid,
        revision: i32,
    ) -> Result<DefinitionRevisionRecord, WorkflowError> {
        let mut conn = pool.acquire().await.map_err(db_error)?;
        store::get_revision(&mut conn, definition_id, revision)
            .await
            .map_err(store_error)?
            .ok_or_else(|| {
                WorkflowError::not_found("workflow.revision_not_found", "revision does not exist")
            })
    }

    // -----------------------------------------------------------------------
    // Run lifecycle API
    // -----------------------------------------------------------------------

    pub async fn start(
        &self,
        pool: &PgPool,
        run_id: Uuid,
        definition_id: Uuid,
        input: Value,
    ) -> Result<RunRecord, WorkflowError> {
        let mut tx = pool.begin().await.map_err(db_error)?;
        let definition = store::lock_definition(&mut tx, definition_id)
            .await
            .map_err(store_error)?
            .ok_or_else(|| {
                WorkflowError::not_found(
                    "workflow.definition_not_found",
                    "definition does not exist",
                )
            })?;
        let revision_number = definition.active_revision.ok_or_else(|| {
            WorkflowError::conflict(
                "workflow.no_active_revision",
                "definition has no active revision",
            )
        })?;
        let revision = store::get_revision(&mut tx, definition_id, revision_number)
            .await
            .map_err(store_error)?
            .ok_or_else(|| {
                WorkflowError::not_found(
                    "workflow.revision_not_found",
                    "active revision does not exist",
                )
            })?;
        let parsed = parse_definition(&revision.spec, &definition.kind)?;
        if parsed.checksum != revision.checksum {
            return Err(WorkflowError::conflict(
                "workflow.revision_checksum_mismatch",
                "stored revision checksum does not match its spec",
            ));
        }
        let now = store::database_now(&mut tx).await.map_err(store_error)?;
        let _ctx = ReplayContext::new(
            run_id,
            definition_id,
            revision_number,
            parsed.spec.clone(),
            input.clone(),
            now,
        )?;
        let run = store::create_run(&mut tx, run_id, definition_id, revision_number, &input)
            .await
            .map_err(store_error)?;
        let payload = run_started_payload(definition_id, revision_number, &parsed.checksum, &input);
        let command = command_id(run_id, "start", "run_started", 1);
        let started = Instant::now();
        store::append_history(
            &mut tx,
            run_id,
            1,
            HistoryKind::RunStarted.as_str(),
            &payload,
            Some(command),
        )
        .await
        .map_err(store_error)?;
        self.note_history_append(elapsed_nanos(started));
        tx.commit().await.map_err(db_error)?;
        self.metrics.runs_started.fetch_add(1, Ordering::Relaxed);
        Ok(run)
    }

    pub async fn signal(
        &self,
        pool: &PgPool,
        run_id: Uuid,
        signal_name: &str,
        dedupe_key: &str,
        payload: Value,
    ) -> Result<SignalReceipt, WorkflowError> {
        if signal_name.trim().is_empty() || signal_name.chars().count() > 128 {
            return Err(WorkflowError::invalid(
                "workflow.invalid_signal_name",
                "signal_name must be 1..=128 characters",
            ));
        }
        if dedupe_key.trim().is_empty() || dedupe_key.chars().count() > 255 {
            return Err(WorkflowError::invalid(
                "workflow.invalid_dedupe_key",
                "dedupe_key must be 1..=255 characters",
            ));
        }
        if !payload.is_object() {
            return Err(WorkflowError::invalid(
                "workflow.invalid_signal_payload",
                "signal payload must be a JSON object",
            ));
        }
        let mut tx = pool.begin().await.map_err(db_error)?;
        let (record, deduplicated) = store::insert_signal(
            &mut tx,
            Uuid::now_v7(),
            run_id,
            signal_name,
            dedupe_key,
            &payload,
        )
        .await
        .map_err(|error| match error {
            WorkflowStoreError::NotFound { .. } => {
                WorkflowError::not_found("workflow.run_not_found", "run does not exist")
            }
            other => store_error(other),
        })?;
        tx.commit().await.map_err(db_error)?;
        if deduplicated {
            self.metrics
                .signals_deduplicated
                .fetch_add(1, Ordering::Relaxed);
        } else {
            self.metrics
                .signals_received
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(SignalReceipt {
            signal_id: record.signal_id,
            deduplicated,
        })
    }

    pub async fn cancel(
        &self,
        pool: &PgPool,
        run_id: Uuid,
        reason: &str,
    ) -> Result<RunRecord, WorkflowError> {
        validate_reason(reason)?;
        let mut tx = pool.begin().await.map_err(db_error)?;
        let run = store::lock_run(&mut tx, run_id)
            .await
            .map_err(store_error)?
            .ok_or_else(|| {
                WorkflowError::not_found("workflow.run_not_found", "run does not exist")
            })?;
        let status = RunStatus::parse(&run.status).ok_or_else(|| {
            WorkflowError::invalid(
                "workflow.invalid_run_status",
                "stored run status is invalid",
            )
        })?;
        if status.is_terminal() {
            return Err(WorkflowError::conflict(
                "workflow.run_terminal",
                "terminal run cannot be cancelled",
            ));
        }
        let claimed =
            store::steal_run_lease(&mut tx, run_id, Uuid::now_v7(), self.config.lease_ttl)
                .await
                .map_err(store_error)?
                .ok_or_else(|| {
                    WorkflowError::conflict(
                        "workflow.run_terminal",
                        "run became terminal before cancel",
                    )
                })?;
        let (ctx, mut history) = self.load_run_context(&mut tx, &claimed.run).await?;
        let next_seq = history.last().map(|event| event.seq).unwrap_or(0) + 1;
        let payload = json!({"reason": reason});
        let command = Some(command_id(run_id, "cancel", "run_cancelled", 1));
        self.append_history_fenced(
            &mut tx,
            &claimed.lease,
            next_seq,
            HistoryKind::RunCancelled,
            &payload,
            command,
        )
        .await?;
        history.push(HistoryEvent {
            seq: next_seq,
            kind: HistoryKind::RunCancelled,
            command_id: command,
            payload,
            recorded_at: ctx.now(),
        });
        let decision = decide(&ctx, &history)?;
        let updated = store::update_run_fenced(
            &mut tx,
            &claimed.lease,
            decision.status.as_str(),
            decision.current_node_id.as_deref(),
            &decision.state,
            decision.end_reason.as_deref(),
        )
        .await
        .map_err(store_error)?;
        let _cancelled_tasks = store::cancel_run_tasks(&mut tx, run_id)
            .await
            .map_err(store_error)?;
        let ignored_signals =
            store::ignore_pending_signals_for_run(&mut tx, run_id, "run_cancelled")
                .await
                .map_err(store_error)?;
        write_audit(
            &mut tx,
            "workflow.run.cancelled",
            "workflow_run",
            run_id,
            json!({"reason": reason}),
        )
        .await?;
        tx.commit().await.map_err(db_error)?;
        self.record_terminal(RunStatus::Cancelled);
        if ignored_signals > 0 {
            self.metrics
                .signals_ignored
                .fetch_add(ignored_signals, Ordering::Relaxed);
        }
        Ok(updated)
    }

    pub async fn get_run(&self, pool: &PgPool, run_id: Uuid) -> Result<RunRecord, WorkflowError> {
        let mut conn = pool.acquire().await.map_err(db_error)?;
        store::get_run(&mut conn, run_id)
            .await
            .map_err(store_error)?
            .ok_or_else(|| WorkflowError::not_found("workflow.run_not_found", "run does not exist"))
    }

    pub async fn history(
        &self,
        pool: &PgPool,
        run_id: Uuid,
        after_seq: i64,
        limit: usize,
    ) -> Result<Vec<HistoryEvent>, WorkflowError> {
        if after_seq < 0 {
            return Err(WorkflowError::invalid(
                "workflow.invalid_history_cursor",
                "after_seq must be non-negative",
            ));
        }
        let page_limit = MAX_HISTORY_PAGE as usize;
        if limit == 0 || limit > page_limit {
            return Err(WorkflowError::invalid(
                "workflow.invalid_batch_size",
                format!("limit must be between 1 and {page_limit}"),
            ));
        }
        let mut conn = pool.acquire().await.map_err(db_error)?;
        let page = store::list_history_page(&mut conn, run_id, after_seq, limit)
            .await
            .map_err(store_error)?;
        page.into_iter().map(history_event_from_stored).collect()
    }

    // -----------------------------------------------------------------------
    // Tick loop and run advancement
    // -----------------------------------------------------------------------

    pub async fn tick(&self, pool: &PgPool) -> Result<TickReport, WorkflowError> {
        self.tick_with_budget(pool, self.config.tick_budget).await
    }

    pub async fn tick_with_budget(
        &self,
        pool: &PgPool,
        budget: usize,
    ) -> Result<TickReport, WorkflowError> {
        if budget == 0 || budget > MAX_TICK_BUDGET {
            return Err(WorkflowError::invalid(
                "workflow.invalid_batch_size",
                format!("tick budget must be between 1 and {MAX_TICK_BUDGET}"),
            ));
        }
        let mut report = TickReport::default();

        // 1. Reclaim expired workflow task leases (DUR-001 ops.tasks).
        {
            let mut tx = pool.begin().await.map_err(db_error)?;
            let mut reclaimed = 0_u64;
            for kind in [WORKFLOW_TIMER_TASK, WORKFLOW_ACTIVITY_TASK] {
                let outcome = self
                    .queue
                    .reclaim_expired(&mut tx, kind, budget)
                    .await
                    .map_err(runtime_error)?;
                reclaimed = reclaimed + outcome.requeued + outcome.dead;
            }
            tx.commit().await.map_err(db_error)?;
            report.tasks_reclaimed = reclaimed;
            self.metrics
                .lease_reclaims
                .fetch_add(reclaimed, Ordering::Relaxed);
        }

        // 2. Reclaim expired run leases and fence stale workers.
        {
            let mut tx = pool.begin().await.map_err(db_error)?;
            let reclaimed = store::reclaim_expired_runs(&mut tx, budget)
                .await
                .map_err(store_error)?;
            tx.commit().await.map_err(db_error)?;
            report.runs_reclaimed = reclaimed;
            self.metrics
                .lease_reclaims
                .fetch_add(reclaimed, Ordering::Relaxed);
        }

        // 3. Claim and advance running runs.
        let claimed = {
            let mut tx = pool.begin().await.map_err(db_error)?;
            let claimed = store::claim_runs(&mut tx, Uuid::now_v7(), self.config.lease_ttl, budget)
                .await
                .map_err(store_error)?;
            tx.commit().await.map_err(db_error)?;
            claimed
        };
        report.runs_claimed = claimed.len() as u64;
        for claimed_run in claimed {
            match self.advance_claimed_run(pool, &claimed_run.lease).await {
                Ok(_) => report.runs_advanced += 1,
                Err(WorkflowError::StaleLease { .. }) => report.skipped += 1,
                Err(error) => return Err(error),
            }
        }

        // 4. Deliver pending signals.
        let pending_signals = {
            let mut conn = pool.acquire().await.map_err(db_error)?;
            store::list_pending_signal_ids(&mut conn, budget)
                .await
                .map_err(store_error)?
        };
        for signal_id in pending_signals {
            match self.process_one_signal(pool, signal_id).await? {
                SignalStep::Processed => report.signals_processed += 1,
                SignalStep::Ignored => report.signals_ignored += 1,
                SignalStep::Deferred => {}
            }
        }

        // 5. Fire due timers.
        for _ in 0..budget {
            match self.process_one_timer(pool).await? {
                TimerStep::Fired => {
                    report.timers_fired += 1;
                    self.metrics.timers_fired.fetch_add(1, Ordering::Relaxed);
                }
                TimerStep::Busy => break,
                TimerStep::Skipped => {}
                TimerStep::Empty => break,
            }
        }

        // 6. Dispatch due activities.
        for _ in 0..budget {
            match self.process_one_activity(pool).await? {
                ActivityStep::Completed => report.activities_completed += 1,
                ActivityStep::Failed => report.activities_failed += 1,
                ActivityStep::Busy => break,
                ActivityStep::Skipped => {}
                ActivityStep::Empty => break,
            }
        }

        // 7. Fail nonterminal runs whose activity task exhausted its leases.
        let dead_tasks = {
            let mut conn = pool.acquire().await.map_err(db_error)?;
            store::list_dead_activity_task_ids(&mut conn, budget)
                .await
                .map_err(store_error)?
        };
        for task_id in dead_tasks {
            match self.process_dead_activity(pool, task_id).await? {
                DeadActivityStep::Processed => report.dead_activities_failed += 1,
                DeadActivityStep::Skipped => {}
            }
        }

        // 8. Report oldest due task lag for observability.
        let mut conn = pool.acquire().await.map_err(db_error)?;
        report.task_lag_seconds = store::oldest_due_task_lag_seconds(&mut conn)
            .await
            .map_err(store_error)?;
        Ok(report)
    }

    pub async fn advance_claimed_run(
        &self,
        pool: &PgPool,
        lease: &RunLease,
    ) -> Result<AdvanceOutcome, WorkflowError> {
        let mut tx = pool.begin().await.map_err(db_error)?;
        let run = store::lock_run(&mut tx, lease.run_id)
            .await
            .map_err(store_error)?
            .ok_or_else(|| {
                WorkflowError::not_found("workflow.run_not_found", "run does not exist")
            })?;
        let now = store::database_now(&mut tx).await.map_err(store_error)?;
        let status = RunStatus::parse(&run.status).ok_or_else(|| {
            WorkflowError::invalid(
                "workflow.invalid_run_status",
                "stored run status is invalid",
            )
        })?;
        if status.is_terminal()
            || run.lease_id != Some(lease.lease_id)
            || run.fencing_token != lease.fencing_token
            || run.lease_until.is_none_or(|until| until <= now)
        {
            return Err(WorkflowError::StaleLease {
                resource: "run",
                id: lease.run_id.to_string(),
            });
        }
        let (ctx, mut history) = self.load_run_context(&mut tx, &run).await?;
        let decision = match decide(&ctx, &history) {
            Ok(decision) => decision,
            Err(mismatch @ WorkflowError::ReplayMismatch { .. }) => {
                self.record_replay_mismatch_failure(&mut tx, lease, &history, &mismatch)
                    .await?;
                tx.commit().await.map_err(db_error)?;
                return Err(mismatch);
            }
            Err(other) => return Err(other),
        };
        let (updated_run, appended_events) = self
            .apply_decision(&mut tx, lease, &mut history, &ctx, decision)
            .await?;
        tx.commit().await.map_err(db_error)?;
        Ok(AdvanceOutcome {
            run: updated_run,
            appended_events,
        })
    }

    // -----------------------------------------------------------------------
    // Internal pipeline helpers
    // -----------------------------------------------------------------------

    async fn load_run_context(
        &self,
        conn: &mut PgConnection,
        run: &RunRecord,
    ) -> Result<(ReplayContext, Vec<HistoryEvent>), WorkflowError> {
        let revision = store::get_revision(&mut *conn, run.definition_id, run.revision)
            .await
            .map_err(store_error)?
            .ok_or_else(|| {
                WorkflowError::not_found(
                    "workflow.revision_not_found",
                    "pinned definition revision is missing",
                )
            })?;
        let parsed = parse_definition(&revision.spec, &revision.kind)?;
        if parsed.checksum != revision.checksum {
            return Err(WorkflowError::conflict(
                "workflow.revision_checksum_mismatch",
                "stored revision checksum does not match its spec",
            ));
        }
        let now = store::database_now(&mut *conn).await.map_err(store_error)?;
        let ctx = ReplayContext::new(
            run.run_id,
            run.definition_id,
            run.revision,
            parsed.spec,
            run.input.clone(),
            now,
        )?;
        let history = load_history_bounded(
            &mut *conn,
            run.run_id,
            self.config.max_history_events,
            self.config.history_page_size,
        )
        .await?;
        Ok((ctx, history))
    }

    async fn append_history_fenced(
        &self,
        conn: &mut PgConnection,
        lease: &RunLease,
        seq: i64,
        kind: HistoryKind,
        payload: &Value,
        command_id: Option<Uuid>,
    ) -> Result<(), WorkflowError> {
        let started = Instant::now();
        store::append_history_fenced(&mut *conn, lease, seq, kind.as_str(), payload, command_id)
            .await
            .map_err(store_error)?;
        self.note_history_append(elapsed_nanos(started));
        Ok(())
    }

    fn note_history_append(&self, nanos: u64) {
        self.metrics.history_appends.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .history_events_appended
            .fetch_add(1, Ordering::Relaxed);
        self.metrics
            .history_append_nanos_total
            .fetch_add(nanos, Ordering::Relaxed);
    }

    fn record_terminal(&self, status: RunStatus) {
        match status {
            RunStatus::Completed => {
                self.metrics.runs_completed.fetch_add(1, Ordering::Relaxed);
            }
            RunStatus::Failed => {
                self.metrics.runs_failed.fetch_add(1, Ordering::Relaxed);
            }
            RunStatus::Cancelled => {
                self.metrics.runs_cancelled.fetch_add(1, Ordering::Relaxed);
            }
            RunStatus::Running | RunStatus::Waiting | RunStatus::Exited => {}
        }
    }

    async fn apply_decision(
        &self,
        conn: &mut PgConnection,
        lease: &RunLease,
        history: &mut Vec<HistoryEvent>,
        ctx: &ReplayContext,
        decision: Decision,
    ) -> Result<(RunRecord, usize), WorkflowError> {
        let spec = ctx.spec();
        let first_seq = history.last().map(|event| event.seq).unwrap_or(0) + 1;
        let mut appended = 0_usize;
        for (seq, command) in (first_seq..).zip(decision.commands.iter()) {
            let (kind, payload, command_uuid) = event_for_command(lease.run_id, command);
            self.append_history_fenced(conn, lease, seq, kind, &payload, command_uuid)
                .await?;
            history.push(HistoryEvent {
                seq,
                kind,
                command_id: command_uuid,
                payload: payload.clone(),
                recorded_at: ctx.now(),
            });
            appended += 1;
            match command {
                RunCommand::ScheduleTimer { node_id, due_at } => {
                    let task = NewTask::new(
                        WORKFLOW_TIMER_TASK,
                        json!({
                            "run_id": lease.run_id.to_string(),
                            "node_id": node_id,
                        }),
                    )
                    .dedupe_key(format!("{}:timer:{}", lease.run_id, node_id))
                    .due_at(due_at.to_owned())
                    .max_attempts(TIMER_TASK_MAX_ATTEMPTS);
                    self.queue
                        .enqueue(&mut *conn, task)
                        .await
                        .map_err(runtime_error)?;
                }
                RunCommand::ScheduleActivity {
                    node_id,
                    activity_kind,
                    idempotency_key,
                    input,
                } => {
                    let task = NewTask::new(
                        WORKFLOW_ACTIVITY_TASK,
                        json!({
                            "run_id": lease.run_id.to_string(),
                            "node_id": node_id,
                            "activity_kind": activity_kind,
                            "idempotency_key": idempotency_key,
                            "input": input,
                        }),
                    )
                    .dedupe_key(idempotency_key.clone())
                    .max_attempts(spec.retry.max_attempts);
                    self.queue
                        .enqueue(&mut *conn, task)
                        .await
                        .map_err(runtime_error)?;
                }
                RunCommand::RecordNode { .. }
                | RunCommand::AwaitSignal { .. }
                | RunCommand::Complete { .. }
                | RunCommand::Fail { .. } => {}
            }
        }
        let status = decision.status;
        let run = store::update_run_fenced(
            &mut *conn,
            lease,
            status.as_str(),
            decision.current_node_id.as_deref(),
            &decision.state,
            decision.end_reason.as_deref(),
        )
        .await
        .map_err(store_error)?;
        if status.is_terminal() {
            self.record_terminal(status);
        }
        Ok((run, appended))
    }

    async fn record_replay_mismatch_failure(
        &self,
        conn: &mut PgConnection,
        lease: &RunLease,
        history: &[HistoryEvent],
        mismatch: &WorkflowError,
    ) -> Result<RunRecord, WorkflowError> {
        let (detected_seq, expected, actual) = match mismatch {
            WorkflowError::ReplayMismatch {
                seq,
                expected,
                actual,
                ..
            } => (*seq, expected.clone(), actual.clone()),
            _ => {
                return Err(WorkflowError::invalid(
                    "workflow.replay_mismatch",
                    "expected a replay mismatch error",
                ))
            }
        };
        let next_seq = history.last().map(|event| event.seq).unwrap_or(0) + 1;
        let mismatch_payload = json!({
            "expected": expected,
            "actual": actual,
            "detected_at_seq": detected_seq,
        });
        self.append_history_fenced(
            conn,
            lease,
            next_seq,
            HistoryKind::ReplayMismatch,
            &mismatch_payload,
            Some(command_id(
                lease.run_id,
                "replay_mismatch",
                "replay_mismatch",
                1,
            )),
        )
        .await?;
        let fail_payload = json!({"reason": "replay_mismatch"});
        self.append_history_fenced(
            conn,
            lease,
            next_seq + 1,
            HistoryKind::RunFailed,
            &fail_payload,
            Some(command_id(lease.run_id, "replay_mismatch", "run_failed", 1)),
        )
        .await?;
        let state = json!({"status": "failed", "reason": "replay_mismatch"});
        let run = store::update_run_fenced(
            &mut *conn,
            lease,
            RunStatus::Failed.as_str(),
            None,
            &state,
            Some("replay_mismatch"),
        )
        .await
        .map_err(store_error)?;
        self.metrics
            .replay_mismatches
            .fetch_add(1, Ordering::Relaxed);
        self.metrics.runs_failed.fetch_add(1, Ordering::Relaxed);
        Ok(run)
    }

    async fn process_one_signal(
        &self,
        pool: &PgPool,
        signal_id: Uuid,
    ) -> Result<SignalStep, WorkflowError> {
        let mut tx = pool.begin().await.map_err(db_error)?;
        let Some(signal) = store::lock_signal(&mut tx, signal_id)
            .await
            .map_err(store_error)?
        else {
            tx.rollback().await.map_err(db_error)?;
            return Ok(SignalStep::Deferred);
        };
        if signal.status != "pending" {
            tx.rollback().await.map_err(db_error)?;
            return Ok(SignalStep::Deferred);
        }
        let Some(run) = store::get_run(&mut tx, signal.run_id)
            .await
            .map_err(store_error)?
        else {
            store::mark_signal_ignored(&mut tx, signal_id, "run_missing")
                .await
                .map_err(store_error)?;
            tx.commit().await.map_err(db_error)?;
            self.metrics.signals_ignored.fetch_add(1, Ordering::Relaxed);
            return Ok(SignalStep::Ignored);
        };
        let status = RunStatus::parse(&run.status).ok_or_else(|| {
            WorkflowError::invalid(
                "workflow.invalid_run_status",
                "stored run status is invalid",
            )
        })?;
        if status.is_terminal() {
            let reason = if status == RunStatus::Cancelled {
                "run_cancelled"
            } else {
                "run_terminal"
            };
            store::mark_signal_ignored(&mut tx, signal_id, reason)
                .await
                .map_err(store_error)?;
            tx.commit().await.map_err(db_error)?;
            self.metrics.signals_ignored.fetch_add(1, Ordering::Relaxed);
            return Ok(SignalStep::Ignored);
        }
        let Some(claimed) = store::claim_run_for_event(
            &mut tx,
            signal.run_id,
            Uuid::now_v7(),
            self.config.lease_ttl,
        )
        .await
        .map_err(store_error)?
        else {
            tx.rollback().await.map_err(db_error)?;
            return Ok(SignalStep::Deferred);
        };
        let (ctx, mut history) = self.load_run_context(&mut tx, &claimed.run).await?;
        let baseline = match decide(&ctx, &history) {
            Ok(decision) => decision,
            Err(mismatch @ WorkflowError::ReplayMismatch { .. }) => {
                self.record_replay_mismatch_failure(&mut tx, &claimed.lease, &history, &mismatch)
                    .await?;
                tx.commit().await.map_err(db_error)?;
                return Err(mismatch);
            }
            Err(other) => return Err(other),
        };
        let Some(node_id) = baseline.current_node_id.clone() else {
            tx.rollback().await.map_err(db_error)?;
            return Ok(SignalStep::Deferred);
        };
        let spec = ctx.spec();
        let expected_name = match spec.step(&node_id) {
            Some(StepSpec::Signal { signal_name, .. }) => signal_name.clone(),
            _ => {
                tx.rollback().await.map_err(db_error)?;
                return Ok(SignalStep::Deferred);
            }
        };
        if baseline.state.get("waiting_on").and_then(Value::as_str) != Some("signal")
            || expected_name != signal.signal_name
        {
            tx.rollback().await.map_err(db_error)?;
            return Ok(SignalStep::Deferred);
        }
        let next_seq = history.last().map(|event| event.seq).unwrap_or(0) + 1;
        let command = Some(command_id(signal.run_id, &node_id, "signal_received", 1));
        let payload = json!({
            "node_id": node_id,
            "signal_name": signal.signal_name,
            "signal_id": signal.signal_id.to_string(),
        });
        self.append_history_fenced(
            &mut tx,
            &claimed.lease,
            next_seq,
            HistoryKind::SignalReceived,
            &payload,
            command,
        )
        .await?;
        history.push(HistoryEvent {
            seq: next_seq,
            kind: HistoryKind::SignalReceived,
            command_id: command,
            payload,
            recorded_at: ctx.now(),
        });
        store::mark_signal_processed(&mut tx, signal.signal_id)
            .await
            .map_err(store_error)?;
        let decision = decide(&ctx, &history)?;
        let _ = self
            .apply_decision(&mut tx, &claimed.lease, &mut history, &ctx, decision)
            .await?;
        tx.commit().await.map_err(db_error)?;
        self.metrics
            .signals_processed
            .fetch_add(1, Ordering::Relaxed);
        Ok(SignalStep::Processed)
    }

    async fn process_one_timer(&self, pool: &PgPool) -> Result<TimerStep, WorkflowError> {
        let mut tx = pool.begin().await.map_err(db_error)?;
        let tasks = self
            .queue
            .claim(&mut tx, WORKFLOW_TIMER_TASK, self.config.lease_ttl, 1)
            .await
            .map_err(runtime_error)?;
        let Some(task) = tasks.into_iter().next() else {
            tx.rollback().await.map_err(db_error)?;
            return Ok(TimerStep::Empty);
        };
        let Some(run_id) = payload_uuid(&task.payload, "run_id") else {
            self.queue
                .fail(&mut tx, &task.lease, Failure::permanent("invalid_payload"))
                .await
                .map_err(runtime_error)?;
            tx.commit().await.map_err(db_error)?;
            return Ok(TimerStep::Skipped);
        };
        let Some(node_id) = task
            .payload
            .get("node_id")
            .and_then(Value::as_str)
            .map(str::to_string)
        else {
            self.queue
                .fail(&mut tx, &task.lease, Failure::permanent("invalid_payload"))
                .await
                .map_err(runtime_error)?;
            tx.commit().await.map_err(db_error)?;
            return Ok(TimerStep::Skipped);
        };
        let Some(claimed) =
            store::claim_run_for_event(&mut tx, run_id, Uuid::now_v7(), self.config.lease_ttl)
                .await
                .map_err(store_error)?
        else {
            tx.rollback().await.map_err(db_error)?;
            return Ok(TimerStep::Busy);
        };
        let (ctx, mut history) = self.load_run_context(&mut tx, &claimed.run).await?;
        let baseline = match decide(&ctx, &history) {
            Ok(decision) => decision,
            Err(mismatch @ WorkflowError::ReplayMismatch { .. }) => {
                self.record_replay_mismatch_failure(&mut tx, &claimed.lease, &history, &mismatch)
                    .await?;
                self.queue
                    .complete(&mut tx, &task.lease, Completion::done())
                    .await
                    .map_err(runtime_error)?;
                tx.commit().await.map_err(db_error)?;
                return Err(mismatch);
            }
            Err(other) => return Err(other),
        };
        let waiting_here = baseline.state.get("waiting_on").and_then(Value::as_str)
            == Some("timer")
            && baseline.current_node_id.as_deref() == Some(node_id.as_str());
        if !waiting_here {
            let _released = store::update_run_fenced(
                &mut tx,
                &claimed.lease,
                baseline.status.as_str(),
                baseline.current_node_id.as_deref(),
                &baseline.state,
                baseline.end_reason.as_deref(),
            )
            .await
            .map_err(store_error)?;
            self.queue
                .complete(&mut tx, &task.lease, Completion::done())
                .await
                .map_err(runtime_error)?;
            tx.commit().await.map_err(db_error)?;
            return Ok(TimerStep::Skipped);
        }
        let next_seq = history.last().map(|event| event.seq).unwrap_or(0) + 1;
        let payload = json!({"node_id": node_id});
        let command = Some(command_id(run_id, &node_id, TIMER_FIRED_COMMAND, 1));
        self.append_history_fenced(
            &mut tx,
            &claimed.lease,
            next_seq,
            HistoryKind::TimerFired,
            &payload,
            command,
        )
        .await?;
        history.push(HistoryEvent {
            seq: next_seq,
            kind: HistoryKind::TimerFired,
            command_id: command,
            payload,
            recorded_at: ctx.now(),
        });
        let decision = decide(&ctx, &history)?;
        let _ = self
            .apply_decision(&mut tx, &claimed.lease, &mut history, &ctx, decision)
            .await?;
        self.queue
            .complete(&mut tx, &task.lease, Completion::done())
            .await
            .map_err(runtime_error)?;
        tx.commit().await.map_err(db_error)?;
        Ok(TimerStep::Fired)
    }

    async fn process_one_activity(&self, pool: &PgPool) -> Result<ActivityStep, WorkflowError> {
        let mut tx = pool.begin().await.map_err(db_error)?;
        let tasks = self
            .queue
            .claim(&mut tx, WORKFLOW_ACTIVITY_TASK, self.config.lease_ttl, 1)
            .await
            .map_err(runtime_error)?;
        let Some(task) = tasks.into_iter().next() else {
            tx.rollback().await.map_err(db_error)?;
            return Ok(ActivityStep::Empty);
        };
        let Some(payload) = parse_activity_payload(&task.payload) else {
            self.queue
                .fail(&mut tx, &task.lease, Failure::permanent("invalid_payload"))
                .await
                .map_err(runtime_error)?;
            tx.commit().await.map_err(db_error)?;
            return Ok(ActivityStep::Skipped);
        };
        let Some(claimed) = store::claim_run_for_event(
            &mut tx,
            payload.run_id,
            Uuid::now_v7(),
            self.config.lease_ttl,
        )
        .await
        .map_err(store_error)?
        else {
            tx.rollback().await.map_err(db_error)?;
            return Ok(ActivityStep::Busy);
        };
        let (ctx, mut history) = self.load_run_context(&mut tx, &claimed.run).await?;
        let baseline = match decide(&ctx, &history) {
            Ok(decision) => decision,
            Err(mismatch @ WorkflowError::ReplayMismatch { .. }) => {
                self.record_replay_mismatch_failure(&mut tx, &claimed.lease, &history, &mismatch)
                    .await?;
                self.queue
                    .complete(&mut tx, &task.lease, Completion::done())
                    .await
                    .map_err(runtime_error)?;
                tx.commit().await.map_err(db_error)?;
                return Err(mismatch);
            }
            Err(other) => return Err(other),
        };
        if !waiting_activity_matches(&ctx, &baseline, &payload.node_id, &payload.activity_kind) {
            let _released = store::update_run_fenced(
                &mut tx,
                &claimed.lease,
                baseline.status.as_str(),
                baseline.current_node_id.as_deref(),
                &baseline.state,
                baseline.end_reason.as_deref(),
            )
            .await
            .map_err(store_error)?;
            self.queue
                .complete(&mut tx, &task.lease, Completion::done())
                .await
                .map_err(runtime_error)?;
            tx.commit().await.map_err(db_error)?;
            return Ok(ActivityStep::Skipped);
        }
        let handler = self.activities.get(&payload.activity_kind).cloned();
        let task_lease = task.lease;
        let task_attempts = task.attempts;
        tx.commit().await.map_err(db_error)?;

        let result = match handler {
            Some(handler) => {
                handler
                    .execute(ActivityInput {
                        run_id: payload.run_id,
                        node_id: payload.node_id.clone(),
                        activity_kind: payload.activity_kind.clone(),
                        idempotency_key: payload.idempotency_key.clone(),
                        input: payload.input.clone(),
                    })
                    .await
            }
            None => Err(ActivityFailure::permanent("handler_missing")),
        };

        let mut tx = pool.begin().await.map_err(db_error)?;
        match result {
            Ok(output) => {
                let next_seq = history.last().map(|event| event.seq).unwrap_or(0) + 1;
                let command = Some(command_id(
                    payload.run_id,
                    &payload.node_id,
                    "activity_completed",
                    1,
                ));
                let payload_event = json!({
                    "node_id": payload.node_id.clone(),
                    "activity_kind": payload.activity_kind.clone(),
                    "output": output,
                });
                self.append_history_fenced(
                    &mut tx,
                    &claimed.lease,
                    next_seq,
                    HistoryKind::ActivityCompleted,
                    &payload_event,
                    command,
                )
                .await?;
                history.push(HistoryEvent {
                    seq: next_seq,
                    kind: HistoryKind::ActivityCompleted,
                    command_id: command,
                    payload: payload_event,
                    recorded_at: ctx.now(),
                });
                let decision = decide(&ctx, &history)?;
                let _ = self
                    .apply_decision(&mut tx, &claimed.lease, &mut history, &ctx, decision)
                    .await?;
                self.queue
                    .complete(&mut tx, &task_lease, Completion::done())
                    .await
                    .map_err(runtime_error)?;
                tx.commit().await.map_err(db_error)?;
                self.metrics
                    .activities_completed
                    .fetch_add(1, Ordering::Relaxed);
                Ok(ActivityStep::Completed)
            }
            Err(failure) => {
                let spec = ctx.spec();
                let policy_queue = queue_for_policy(&spec.retry)?;
                let outcome = policy_queue
                    .fail(
                        &mut tx,
                        &task_lease,
                        Failure {
                            error: failure.code.clone(),
                            permanent: failure.permanent,
                        },
                    )
                    .await
                    .map_err(runtime_error)?;
                let terminal = matches!(outcome, FailOutcome::Dead);
                let next_seq = history.last().map(|event| event.seq).unwrap_or(0) + 1;
                let command = Some(command_id(
                    payload.run_id,
                    &payload.node_id,
                    "activity_failed",
                    1,
                ));
                let payload_event = json!({
                    "node_id": payload.node_id.clone(),
                    "activity_kind": payload.activity_kind.clone(),
                    "terminal": terminal,
                    "error": failure.code,
                    "attempt": task_attempts,
                });
                self.append_history_fenced(
                    &mut tx,
                    &claimed.lease,
                    next_seq,
                    HistoryKind::ActivityFailed,
                    &payload_event,
                    command,
                )
                .await?;
                history.push(HistoryEvent {
                    seq: next_seq,
                    kind: HistoryKind::ActivityFailed,
                    command_id: command,
                    payload: payload_event,
                    recorded_at: ctx.now(),
                });
                let decision = decide(&ctx, &history)?;
                let _ = self
                    .apply_decision(&mut tx, &claimed.lease, &mut history, &ctx, decision)
                    .await?;
                tx.commit().await.map_err(db_error)?;
                self.metrics
                    .activities_failed
                    .fetch_add(1, Ordering::Relaxed);
                if !terminal {
                    self.metrics
                        .activity_retries
                        .fetch_add(1, Ordering::Relaxed);
                }
                Ok(ActivityStep::Failed)
            }
        }
    }

    async fn process_dead_activity(
        &self,
        pool: &PgPool,
        task_id: i64,
    ) -> Result<DeadActivityStep, WorkflowError> {
        let mut tx = pool.begin().await.map_err(db_error)?;
        let Some(payload) = store::lock_dead_activity_task(&mut tx, task_id)
            .await
            .map_err(store_error)?
        else {
            tx.rollback().await.map_err(db_error)?;
            return Ok(DeadActivityStep::Skipped);
        };
        let Some(run_id) = payload_uuid(&payload, "run_id") else {
            store::consume_dead_task(&mut tx, task_id)
                .await
                .map_err(store_error)?;
            tx.commit().await.map_err(db_error)?;
            return Ok(DeadActivityStep::Skipped);
        };
        let Some(claimed) =
            store::claim_run_for_event(&mut tx, run_id, Uuid::now_v7(), self.config.lease_ttl)
                .await
                .map_err(store_error)?
        else {
            tx.rollback().await.map_err(db_error)?;
            return Ok(DeadActivityStep::Skipped);
        };
        let (ctx, mut history) = self.load_run_context(&mut tx, &claimed.run).await?;
        let baseline = match decide(&ctx, &history) {
            Ok(decision) => decision,
            Err(mismatch @ WorkflowError::ReplayMismatch { .. }) => {
                self.record_replay_mismatch_failure(&mut tx, &claimed.lease, &history, &mismatch)
                    .await?;
                store::consume_dead_task(&mut tx, task_id)
                    .await
                    .map_err(store_error)?;
                tx.commit().await.map_err(db_error)?;
                return Err(mismatch);
            }
            Err(other) => return Err(other),
        };
        let node_id = payload
            .get("node_id")
            .and_then(Value::as_str)
            .map(str::to_string);
        let activity_kind = payload
            .get("activity_kind")
            .and_then(Value::as_str)
            .map(str::to_string);
        let matches_wait = match (&node_id, &activity_kind) {
            (Some(node_id), Some(activity_kind)) => {
                waiting_activity_matches(&ctx, &baseline, node_id, activity_kind)
            }
            _ => false,
        };
        if !matches_wait {
            let _released = store::update_run_fenced(
                &mut tx,
                &claimed.lease,
                baseline.status.as_str(),
                baseline.current_node_id.as_deref(),
                &baseline.state,
                baseline.end_reason.as_deref(),
            )
            .await
            .map_err(store_error)?;
            store::consume_dead_task(&mut tx, task_id)
                .await
                .map_err(store_error)?;
            tx.commit().await.map_err(db_error)?;
            return Ok(DeadActivityStep::Skipped);
        }
        let next_seq = history.last().map(|event| event.seq).unwrap_or(0) + 1;
        let command = Some(command_id(
            run_id,
            node_id.as_deref().unwrap_or("unknown"),
            "activity_failed",
            1,
        ));
        let payload_event = json!({
            "node_id": node_id,
            "activity_kind": activity_kind,
            "terminal": true,
            "error": "lease_expired",
        });
        self.append_history_fenced(
            &mut tx,
            &claimed.lease,
            next_seq,
            HistoryKind::ActivityFailed,
            &payload_event,
            command,
        )
        .await?;
        history.push(HistoryEvent {
            seq: next_seq,
            kind: HistoryKind::ActivityFailed,
            command_id: command,
            payload: payload_event,
            recorded_at: ctx.now(),
        });
        let decision = decide(&ctx, &history)?;
        let _ = self
            .apply_decision(&mut tx, &claimed.lease, &mut history, &ctx, decision)
            .await?;
        store::consume_dead_task(&mut tx, task_id)
            .await
            .map_err(store_error)?;
        tx.commit().await.map_err(db_error)?;
        self.metrics
            .activities_failed
            .fetch_add(1, Ordering::Relaxed);
        Ok(DeadActivityStep::Processed)
    }
}

async fn load_history_bounded(
    conn: &mut PgConnection,
    run_id: Uuid,
    max_events: usize,
    page_size: usize,
) -> Result<Vec<HistoryEvent>, WorkflowError> {
    let page_limit = page_size.min(MAX_HISTORY_PAGE as usize).max(1);
    let mut events: Vec<HistoryEvent> = Vec::new();
    let mut after = 0_i64;
    loop {
        let page = store::list_history_page(&mut *conn, run_id, after, page_limit)
            .await
            .map_err(store_error)?;
        let page_len = page.len();
        for stored in page {
            let event = history_event_from_stored(stored)?;
            after = event.seq;
            events.push(event);
            if events.len() > max_events {
                return Err(WorkflowError::HistoryLimit {
                    run_id,
                    limit: max_events,
                });
            }
        }
        if page_len < page_limit {
            break;
        }
    }
    Ok(events)
}

fn history_event_from_stored(stored: StoredHistoryEvent) -> Result<HistoryEvent, WorkflowError> {
    Ok(HistoryEvent {
        seq: stored.seq,
        kind: HistoryKind::parse(&stored.kind)?,
        command_id: stored.command_id,
        payload: stored.payload,
        recorded_at: stored.recorded_at,
    })
}

fn waiting_activity_matches(
    ctx: &ReplayContext,
    baseline: &Decision,
    node_id: &str,
    activity_kind: &str,
) -> bool {
    if baseline.state.get("waiting_on").and_then(Value::as_str) != Some("activity") {
        return false;
    }
    if baseline.current_node_id.as_deref() != Some(node_id) {
        return false;
    }
    let spec = ctx.spec();
    matches!(
        spec.step(node_id),
        Some(StepSpec::Activity {
            activity_kind: expected,
            ..
        }) if expected == activity_kind
    )
}

fn parse_activity_payload(payload: &Value) -> Option<ActivityPayload> {
    Some(ActivityPayload {
        run_id: payload_uuid(payload, "run_id")?,
        node_id: payload.get("node_id").and_then(Value::as_str)?.to_string(),
        activity_kind: payload
            .get("activity_kind")
            .and_then(Value::as_str)?
            .to_string(),
        idempotency_key: payload
            .get("idempotency_key")
            .and_then(Value::as_str)?
            .to_string(),
        input: payload.get("input").cloned().unwrap_or(Value::Null),
    })
}

fn payload_uuid(payload: &Value, key: &str) -> Option<Uuid> {
    payload
        .get(key)
        .and_then(Value::as_str)
        .and_then(|value| Uuid::parse_str(value).ok())
}

fn validate_reason(reason: &str) -> Result<(), WorkflowError> {
    if reason.trim().is_empty() || reason.chars().count() > MAX_REASON_CHARS {
        return Err(WorkflowError::invalid(
            "workflow.invalid_reason",
            "reason must be 1..=256 characters",
        ));
    }
    Ok(())
}

fn queue_for_policy(policy: &RetryPolicy) -> Result<TaskQueue, WorkflowError> {
    let config = RuntimeConfig {
        backoff: BackoffPolicy {
            base: Duration::from_millis(policy.base_ms),
            cap: Duration::from_millis(policy.cap_ms),
        },
        ..RuntimeConfig::default()
    };
    TaskQueue::new(config).map_err(runtime_error)
}

async fn write_audit(
    conn: &mut PgConnection,
    event_type: &str,
    subject_type: &str,
    subject_id: Uuid,
    payload: Value,
) -> Result<(), WorkflowError> {
    let entry = NewAudit {
        event_type: event_type.to_string(),
        actor_type: "system".to_string(),
        actor_id: None,
        subject_type: Some(subject_type.to_string()),
        subject_id: Some(subject_id.to_string()),
        payload,
    };
    append_audit(&mut *conn, &entry)
        .await
        .map_err(storage_error_passthrough)?;
    Ok(())
}

fn elapsed_nanos(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

fn db_error(error: sqlx::Error) -> WorkflowError {
    store_error(WorkflowStoreError::from(error))
}

fn store_error(error: WorkflowStoreError) -> WorkflowError {
    match error {
        WorkflowStoreError::Db { retryable } => WorkflowError::Db { retryable },
        WorkflowStoreError::InvalidInput { code, detail } => {
            WorkflowError::InvalidInput { code, detail }
        }
        WorkflowStoreError::NotFound { code, detail } => WorkflowError::NotFound { code, detail },
        WorkflowStoreError::Conflict { code, detail } => WorkflowError::Conflict { code, detail },
        WorkflowStoreError::StaleLease { resource, id } => {
            WorkflowError::StaleLease { resource, id }
        }
    }
}

fn runtime_error(error: RuntimeError) -> WorkflowError {
    match error {
        RuntimeError::Db { retryable } => WorkflowError::Db { retryable },
        RuntimeError::InvalidInput { code, detail, .. } => {
            WorkflowError::InvalidInput { code, detail }
        }
        RuntimeError::StaleLease { task_id } => WorkflowError::StaleLease {
            resource: "task",
            id: task_id.to_string(),
        },
        RuntimeError::Conflict { field } => WorkflowError::Conflict {
            code: "workflow.task_conflict",
            detail: format!("task conflict on {field}"),
        },
        RuntimeError::CheckpointMissing { .. } | RuntimeError::CheckpointConflict { .. } => {
            WorkflowError::Conflict {
                code: "workflow.task_conflict",
                detail: "task state conflict".to_string(),
            }
        }
    }
}

fn storage_error_passthrough(error: StorageError) -> WorkflowError {
    match error {
        StorageError::Db(error) => db_error(error),
        _ => WorkflowError::Db { retryable: false },
    }
}
