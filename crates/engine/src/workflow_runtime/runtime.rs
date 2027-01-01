//! PostgreSQL execution loop for the WF-001 workflow runtime.
//!
//! Pure decisions come from [`super::model`]; this module owns IO, leases,
//! fencing, wallet-free retries/backoff, durable timers/signals/activities and
//! metrics. Every run mutation commits atomically with its appended history
//! and DUR-001 task effects in one database transaction.

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::future::join_all;
use open_engage_storage::durable::{
    BackoffPolicy, Completion, FailOutcome, Failure, Lease, NewTask, RuntimeConfig, RuntimeError,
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
    command_id, decide, event_for_command, extract_correlation_id, parse_definition,
    run_started_payload, strip_sensitive_value, valid_correlation_id,
    validate_revision_compatibility, Decision, HistoryEvent, HistoryKind, ReplayContext,
    RetryPolicy, RunCommand, RunStatus, StepSpec, WorkflowError, MAX_REASON_CHARS,
};

const MAX_TICK_BUDGET: usize = 1_000;
const MAX_HISTORY_EVENTS_LIMIT: usize = 1_000_000;
const TIMER_TASK_MAX_ATTEMPTS: i32 = 3;
const TIMER_FIRED_COMMAND: &str = "timer_fired";
const HISTORY_LATENCY_BUCKETS: usize = 8;
const HISTORY_LATENCY_UPPER_NANOS: [u64; HISTORY_LATENCY_BUCKETS] = [
    100_000,
    250_000,
    500_000,
    1_000_000,
    2_500_000,
    5_000_000,
    10_000_000,
    u64::MAX,
];

/// Runtime configuration for leases, batching and bounded replay reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkflowRuntimeConfig {
    pub lease_ttl: Duration,
    pub tick_budget: usize,
    pub max_history_events: usize,
    pub history_page_size: usize,
    /// Dispatch due activity tasks. Disable when the hosting process has no
    /// registered activity handlers so tasks stay pending instead of failing.
    pub activity_dispatch: bool,
}

impl Default for WorkflowRuntimeConfig {
    fn default() -> Self {
        Self {
            lease_ttl: Duration::from_secs(30),
            tick_budget: 32,
            max_history_events: 10_000,
            history_page_size: 256,
            activity_dispatch: true,
        }
    }
}

/// Snapshot of runtime observability counters and latest tick gauges.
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
    /// Cumulative 8-bucket latency histogram (upper bounds 0.1/0.25/0.5/1/
    /// 2.5/5/10 ms and +Inf, nanoseconds, inclusive).
    pub history_append_latency_buckets: [u64; HISTORY_LATENCY_BUCKETS],
    pub signals_received: u64,
    pub signals_deduplicated: u64,
    pub signals_processed: u64,
    pub signals_ignored: u64,
    pub timers_fired: u64,
    pub activities_completed: u64,
    pub activities_failed: u64,
    pub dead_timers_failed: u64,
    pub dead_activities_failed: u64,
    pub runtime_errors: u64,
    pub task_lag_seconds: i64,
    pub timer_task_lag_seconds: i64,
    pub activity_task_lag_seconds: i64,
    pub outbox_lag_seconds: i64,
    pub signals_pending: i64,
    pub stuck_waiting_runs: i64,
    /// Counts ordered running, waiting, completed, exited, cancelled, failed.
    pub runs_by_status: [u64; 6],
}

#[derive(Debug)]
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
    history_append_latency_buckets: [AtomicU64; HISTORY_LATENCY_BUCKETS],
    signals_received: AtomicU64,
    signals_deduplicated: AtomicU64,
    signals_processed: AtomicU64,
    signals_ignored: AtomicU64,
    timers_fired: AtomicU64,
    activities_completed: AtomicU64,
    activities_failed: AtomicU64,
    dead_timers_failed: AtomicU64,
    dead_activities_failed: AtomicU64,
    runtime_errors: AtomicU64,
    task_lag_seconds: AtomicI64,
    timer_task_lag_seconds: AtomicI64,
    activity_task_lag_seconds: AtomicI64,
    outbox_lag_seconds: AtomicI64,
    signals_pending: AtomicI64,
    stuck_waiting_runs: AtomicI64,
    runs_by_status: [AtomicU64; 6],
}

impl Default for MetricCounters {
    fn default() -> Self {
        Self {
            runs_started: AtomicU64::new(0),
            runs_completed: AtomicU64::new(0),
            runs_failed: AtomicU64::new(0),
            runs_cancelled: AtomicU64::new(0),
            replay_mismatches: AtomicU64::new(0),
            lease_reclaims: AtomicU64::new(0),
            activity_retries: AtomicU64::new(0),
            history_events_appended: AtomicU64::new(0),
            history_appends: AtomicU64::new(0),
            history_append_nanos_total: AtomicU64::new(0),
            history_append_latency_buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            signals_received: AtomicU64::new(0),
            signals_deduplicated: AtomicU64::new(0),
            signals_processed: AtomicU64::new(0),
            signals_ignored: AtomicU64::new(0),
            timers_fired: AtomicU64::new(0),
            activities_completed: AtomicU64::new(0),
            activities_failed: AtomicU64::new(0),
            dead_timers_failed: AtomicU64::new(0),
            dead_activities_failed: AtomicU64::new(0),
            runtime_errors: AtomicU64::new(0),
            task_lag_seconds: AtomicI64::new(0),
            timer_task_lag_seconds: AtomicI64::new(0),
            activity_task_lag_seconds: AtomicI64::new(0),
            outbox_lag_seconds: AtomicI64::new(0),
            signals_pending: AtomicI64::new(0),
            stuck_waiting_runs: AtomicI64::new(0),
            runs_by_status: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }
}

/// Metrics staged inside a transaction and applied only after commit.
#[derive(Debug, Clone, Default)]
struct MetricDelta {
    runs_started: u64,
    runs_completed: u64,
    runs_failed: u64,
    runs_cancelled: u64,
    replay_mismatches: u64,
    activity_retries: u64,
    history_events_appended: u64,
    history_appends: u64,
    history_append_nanos_total: u64,
    history_append_latency_buckets: [u64; HISTORY_LATENCY_BUCKETS],
    signals_processed: u64,
    signals_ignored: u64,
    timers_fired: u64,
    activities_completed: u64,
    activities_failed: u64,
    dead_timers_failed: u64,
    dead_activities_failed: u64,
    runtime_errors: u64,
}

impl MetricDelta {
    fn record_history_append(&mut self, nanos: u64) {
        self.history_appends = self.history_appends.saturating_add(1);
        self.history_events_appended = self.history_events_appended.saturating_add(1);
        self.history_append_nanos_total = self.history_append_nanos_total.saturating_add(nanos);
        for (index, upper) in HISTORY_LATENCY_UPPER_NANOS.iter().enumerate() {
            if nanos <= *upper {
                self.history_append_latency_buckets[index] =
                    self.history_append_latency_buckets[index].saturating_add(1);
            }
        }
    }

    fn record_terminal(&mut self, status: RunStatus) {
        match status {
            RunStatus::Completed => self.runs_completed = self.runs_completed.saturating_add(1),
            RunStatus::Failed => self.runs_failed = self.runs_failed.saturating_add(1),
            RunStatus::Cancelled => self.runs_cancelled = self.runs_cancelled.saturating_add(1),
            RunStatus::Running | RunStatus::Waiting | RunStatus::Exited => {}
        }
    }
}

impl MetricCounters {
    fn apply(&self, delta: &MetricDelta) {
        add(&self.runs_started, delta.runs_started);
        add(&self.runs_completed, delta.runs_completed);
        add(&self.runs_failed, delta.runs_failed);
        add(&self.runs_cancelled, delta.runs_cancelled);
        add(&self.replay_mismatches, delta.replay_mismatches);
        add(&self.activity_retries, delta.activity_retries);
        add(&self.history_events_appended, delta.history_events_appended);
        add(&self.history_appends, delta.history_appends);
        add(
            &self.history_append_nanos_total,
            delta.history_append_nanos_total,
        );
        for (counter, increment) in self
            .history_append_latency_buckets
            .iter()
            .zip(delta.history_append_latency_buckets)
        {
            add(counter, increment);
        }
        add(&self.signals_processed, delta.signals_processed);
        add(&self.signals_ignored, delta.signals_ignored);
        add(&self.timers_fired, delta.timers_fired);
        add(&self.activities_completed, delta.activities_completed);
        add(&self.activities_failed, delta.activities_failed);
        add(&self.dead_timers_failed, delta.dead_timers_failed);
        add(&self.dead_activities_failed, delta.dead_activities_failed);
        add(&self.runtime_errors, delta.runtime_errors);
    }

    fn snapshot(&self) -> WorkflowMetrics {
        WorkflowMetrics {
            runs_started: load(&self.runs_started),
            runs_completed: load(&self.runs_completed),
            runs_failed: load(&self.runs_failed),
            runs_cancelled: load(&self.runs_cancelled),
            replay_mismatches: load(&self.replay_mismatches),
            lease_reclaims: load(&self.lease_reclaims),
            activity_retries: load(&self.activity_retries),
            history_events_appended: load(&self.history_events_appended),
            history_appends: load(&self.history_appends),
            history_append_nanos_total: load(&self.history_append_nanos_total),
            history_append_latency_buckets: std::array::from_fn(|index| {
                load(&self.history_append_latency_buckets[index])
            }),
            signals_received: load(&self.signals_received),
            signals_deduplicated: load(&self.signals_deduplicated),
            signals_processed: load(&self.signals_processed),
            signals_ignored: load(&self.signals_ignored),
            timers_fired: load(&self.timers_fired),
            activities_completed: load(&self.activities_completed),
            activities_failed: load(&self.activities_failed),
            dead_timers_failed: load(&self.dead_timers_failed),
            dead_activities_failed: load(&self.dead_activities_failed),
            runtime_errors: load(&self.runtime_errors),
            task_lag_seconds: self.task_lag_seconds.load(Ordering::Relaxed),
            timer_task_lag_seconds: self.timer_task_lag_seconds.load(Ordering::Relaxed),
            activity_task_lag_seconds: self.activity_task_lag_seconds.load(Ordering::Relaxed),
            outbox_lag_seconds: self.outbox_lag_seconds.load(Ordering::Relaxed),
            signals_pending: self.signals_pending.load(Ordering::Relaxed),
            stuck_waiting_runs: self.stuck_waiting_runs.load(Ordering::Relaxed),
            runs_by_status: std::array::from_fn(|index| {
                self.runs_by_status[index].load(Ordering::Relaxed)
            }),
        }
    }
}

fn add(counter: &AtomicU64, increment: u64) {
    if increment != 0 {
        counter.fetch_add(increment, Ordering::Relaxed);
    }
}

fn load(counter: &AtomicU64) -> u64 {
    counter.load(Ordering::Relaxed)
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
    pub dead_timers_failed: u64,
    pub dead_activities_failed: u64,
    pub tasks_reclaimed: u64,
    pub runs_reclaimed: u64,
    pub skipped: u64,
    pub item_errors: u64,
    pub replay_mismatches: u64,
    pub task_lag_seconds: i64,
    pub timer_task_lag_seconds: i64,
    pub activity_task_lag_seconds: i64,
    pub outbox_lag_seconds: i64,
    pub signals_pending: i64,
    pub stuck_waiting_runs: i64,
    pub runs_by_status: [u64; 6],
}

fn count_tick_error(report: &mut TickReport, error: &WorkflowError) {
    report.item_errors += 1;
    if matches!(error, WorkflowError::ReplayMismatch { .. }) {
        report.replay_mismatches += 1;
    }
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
    pub correlation_id: Option<String>,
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

enum DeadTaskStep {
    HandledTimer,
    HandledActivity,
    Skipped,
}

struct ActivityPayload {
    run_id: Uuid,
    node_id: String,
    activity_kind: String,
    idempotency_key: String,
    input: Value,
    correlation_id: Option<String>,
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
        let correlation_id = extract_validated_correlation(&input)?;
        let input = strip_sensitive_value(&input);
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
        )?
        .with_correlation_id(correlation_id.clone());
        let payload = with_correlation(
            run_started_payload(definition_id, revision_number, &parsed.checksum, &input),
            correlation_id.as_deref(),
        );
        store::ensure_jsonb_payload_size(
            &mut tx,
            &payload,
            store::MAX_PAYLOAD_BYTES,
            "run_started history payload",
        )
        .await
        .map_err(store_error)?;
        let run = store::create_run(
            &mut tx,
            run_id,
            definition_id,
            revision_number,
            &input,
            correlation_id.as_deref(),
        )
        .await
        .map_err(store_error)?;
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
        let mut delta = MetricDelta::default();
        delta.record_history_append(elapsed_nanos(started));
        delta.runs_started += 1;
        tx.commit().await.map_err(db_error)?;
        self.metrics.apply(&delta);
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
        let correlation_id = extract_validated_correlation(&payload)?;
        let payload = strip_sensitive_value(&payload);
        let mut tx = pool.begin().await.map_err(db_error)?;
        store::ensure_jsonb_payload_size(
            &mut tx,
            &payload,
            store::MAX_PAYLOAD_BYTES,
            "signal payload",
        )
        .await
        .map_err(store_error)?;
        let (record, deduplicated) = store::insert_signal(
            &mut tx,
            Uuid::now_v7(),
            run_id,
            signal_name,
            dedupe_key,
            &payload,
            correlation_id.as_deref(),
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
        let payload = with_correlation(json!({"reason": reason}), ctx.correlation_id());
        let command = Some(command_id(run_id, "cancel", "run_cancelled", 1));
        let mut delta = MetricDelta::default();
        self.append_history_fenced(
            &mut tx,
            &claimed.lease,
            next_seq,
            HistoryKind::RunCancelled,
            &payload,
            command,
            &mut delta,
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
        delta.record_terminal(decision.status);
        let _cancelled_tasks = store::cancel_run_tasks(&mut tx, run_id)
            .await
            .map_err(store_error)?;
        let ignored_signals =
            store::ignore_pending_signals_for_run(&mut tx, run_id, "run_cancelled")
                .await
                .map_err(store_error)?;
        delta.signals_ignored += ignored_signals;
        write_audit(
            &mut tx,
            "workflow.run.cancelled",
            "workflow_run",
            run_id,
            json!({"reason": reason}),
        )
        .await?;
        tx.commit().await.map_err(db_error)?;
        self.metrics.apply(&delta);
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
            if reclaimed > 0 {
                self.metrics
                    .lease_reclaims
                    .fetch_add(reclaimed, Ordering::Relaxed);
            }
        }

        // 2. Reclaim expired run leases and fence stale workers.
        {
            let mut tx = pool.begin().await.map_err(db_error)?;
            let reclaimed = store::reclaim_expired_runs(&mut tx, budget)
                .await
                .map_err(store_error)?;
            tx.commit().await.map_err(db_error)?;
            report.runs_reclaimed = reclaimed;
            if reclaimed > 0 {
                self.metrics
                    .lease_reclaims
                    .fetch_add(reclaimed, Ordering::Relaxed);
            }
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
                Err(error) => count_tick_error(&mut report, &error),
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
            match self.process_one_signal(pool, signal_id).await {
                Ok(SignalStep::Processed) => report.signals_processed += 1,
                Ok(SignalStep::Ignored) => report.signals_ignored += 1,
                Ok(SignalStep::Deferred) => {}
                Err(WorkflowError::StaleLease { .. }) => report.skipped += 1,
                Err(error) => count_tick_error(&mut report, &error),
            }
        }

        // 5. Fire due timers.
        for _ in 0..budget {
            match self.process_one_timer(pool).await {
                Ok(TimerStep::Fired) => {
                    report.timers_fired += 1;
                    self.metrics.timers_fired.fetch_add(1, Ordering::Relaxed);
                }
                Ok(TimerStep::Busy) | Ok(TimerStep::Empty) => break,
                Ok(TimerStep::Skipped) => {}
                Err(WorkflowError::StaleLease { .. }) => report.skipped += 1,
                Err(error) => count_tick_error(&mut report, &error),
            }
        }

        // 6. Dispatch due activities concurrently; disabled when this host has
        // no registered activity handlers.
        if self.config.activity_dispatch {
            let results = join_all((0..budget).map(|_| self.process_one_activity(pool))).await;
            for result in results {
                match result {
                    Ok(ActivityStep::Completed) => report.activities_completed += 1,
                    Ok(ActivityStep::Failed) => report.activities_failed += 1,
                    Ok(ActivityStep::Busy)
                    | Ok(ActivityStep::Skipped)
                    | Ok(ActivityStep::Empty) => {}
                    Err(WorkflowError::StaleLease { .. }) => report.skipped += 1,
                    Err(error) => count_tick_error(&mut report, &error),
                }
            }
        }

        // 7. Handle dead timer/activity tasks; dead rows remain observable.
        let dead_task_ids = {
            let mut conn = pool.acquire().await.map_err(db_error)?;
            store::list_dead_workflow_task_ids(&mut conn, budget)
                .await
                .map_err(store_error)?
        };
        for task_id in dead_task_ids {
            match self.process_dead_task(pool, task_id).await {
                Ok(DeadTaskStep::HandledTimer) => report.dead_timers_failed += 1,
                Ok(DeadTaskStep::HandledActivity) => report.dead_activities_failed += 1,
                Ok(DeadTaskStep::Skipped) => {}
                Err(WorkflowError::StaleLease { .. }) => report.skipped += 1,
                Err(error) => count_tick_error(&mut report, &error),
            }
        }

        // 8. Refresh observability gauges.
        {
            let mut conn = pool.acquire().await.map_err(db_error)?;
            report.task_lag_seconds = store::oldest_due_task_lag_seconds(&mut conn)
                .await
                .map_err(store_error)?;
            report.timer_task_lag_seconds =
                store::oldest_due_task_lag_seconds_for_kind(&mut conn, WORKFLOW_TIMER_TASK)
                    .await
                    .map_err(store_error)?;
            report.activity_task_lag_seconds =
                store::oldest_due_task_lag_seconds_for_kind(&mut conn, WORKFLOW_ACTIVITY_TASK)
                    .await
                    .map_err(store_error)?;
            report.outbox_lag_seconds = store::outbox_lag_seconds(&mut conn)
                .await
                .map_err(store_error)?;
            report.signals_pending = store::signals_pending_count(&mut conn)
                .await
                .map_err(store_error)?;
            report.stuck_waiting_runs = store::stuck_waiting_runs_count(&mut conn)
                .await
                .map_err(store_error)?;
            report.runs_by_status = store::runs_by_status_counts(&mut conn)
                .await
                .map_err(store_error)?;
        }
        self.metrics
            .task_lag_seconds
            .store(report.task_lag_seconds, Ordering::Relaxed);
        self.metrics
            .timer_task_lag_seconds
            .store(report.timer_task_lag_seconds, Ordering::Relaxed);
        self.metrics
            .activity_task_lag_seconds
            .store(report.activity_task_lag_seconds, Ordering::Relaxed);
        self.metrics
            .outbox_lag_seconds
            .store(report.outbox_lag_seconds, Ordering::Relaxed);
        self.metrics
            .signals_pending
            .store(report.signals_pending, Ordering::Relaxed);
        self.metrics
            .stuck_waiting_runs
            .store(report.stuck_waiting_runs, Ordering::Relaxed);
        for (index, count) in report.runs_by_status.iter().enumerate() {
            self.metrics.runs_by_status[index].store(*count, Ordering::Relaxed);
        }
        Ok(report)
    }

    pub async fn advance_claimed_run(
        &self,
        pool: &PgPool,
        lease: &RunLease,
    ) -> Result<AdvanceOutcome, WorkflowError> {
        let mut tx = pool.begin().await.map_err(db_error)?;
        let mut delta = MetricDelta::default();
        let result = self
            .advance_claimed_run_tx(&mut tx, lease, &mut delta)
            .await;
        match result {
            Ok(outcome) => {
                tx.commit().await.map_err(db_error)?;
                self.metrics.apply(&delta);
                Ok(outcome)
            }
            Err(error) => {
                let _ = tx.rollback().await;
                self.record_run_failure(pool, lease, &error).await;
                Err(error)
            }
        }
    }

    async fn advance_claimed_run_tx(
        &self,
        conn: &mut PgConnection,
        lease: &RunLease,
        delta: &mut MetricDelta,
    ) -> Result<AdvanceOutcome, WorkflowError> {
        let run = store::lock_run(&mut *conn, lease.run_id)
            .await
            .map_err(store_error)?
            .ok_or_else(|| {
                WorkflowError::not_found("workflow.run_not_found", "run does not exist")
            })?;
        let now = store::database_now(&mut *conn).await.map_err(store_error)?;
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
        let (ctx, mut history) = self.load_run_context(&mut *conn, &run).await?;
        let decision = decide(&ctx, &history)?;
        let (updated_run, appended_events) = self
            .apply_decision(&mut *conn, lease, &mut history, &ctx, decision, delta)
            .await?;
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
        )?
        .with_correlation_id(run.correlation_id.clone());
        let history = load_history_bounded(
            &mut *conn,
            run.run_id,
            self.config.max_history_events,
            self.config.history_page_size,
        )
        .await?;
        Ok((ctx, history))
    }

    #[allow(clippy::too_many_arguments)]
    async fn append_history_fenced(
        &self,
        conn: &mut PgConnection,
        lease: &RunLease,
        seq: i64,
        kind: HistoryKind,
        payload: &Value,
        command_id: Option<Uuid>,
        delta: &mut MetricDelta,
    ) -> Result<(), WorkflowError> {
        let started = Instant::now();
        store::append_history_fenced(&mut *conn, lease, seq, kind.as_str(), payload, command_id)
            .await
            .map_err(store_error)?;
        delta.record_history_append(elapsed_nanos(started));
        Ok(())
    }

    async fn apply_decision(
        &self,
        conn: &mut PgConnection,
        lease: &RunLease,
        history: &mut Vec<HistoryEvent>,
        ctx: &ReplayContext,
        decision: Decision,
        delta: &mut MetricDelta,
    ) -> Result<(RunRecord, usize), WorkflowError> {
        let spec = ctx.spec();
        let first_seq = history.last().map(|event| event.seq).unwrap_or(0) + 1;
        let mut appended = 0_usize;
        for (seq, command) in (first_seq..).zip(decision.commands.iter()) {
            let (kind, payload, command_uuid) = event_for_command(lease.run_id, command);
            let payload = with_correlation(payload, ctx.correlation_id());
            self.append_history_fenced(conn, lease, seq, kind, &payload, command_uuid, delta)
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
                        with_correlation(
                            json!({
                                "run_id": lease.run_id.to_string(),
                                "node_id": node_id,
                            }),
                            ctx.correlation_id(),
                        ),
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
                        with_correlation(
                            json!({
                                "run_id": lease.run_id.to_string(),
                                "node_id": node_id,
                                "activity_kind": activity_kind,
                                "idempotency_key": idempotency_key,
                                "input": input,
                            }),
                            ctx.correlation_id(),
                        ),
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
            delta.record_terminal(status);
        }
        Ok((run, appended))
    }

    async fn record_run_failure(&self, pool: &PgPool, lease: &RunLease, error: &WorkflowError) {
        if matches!(error, WorkflowError::StaleLease { .. }) {
            return;
        }
        let mut delta = MetricDelta::default();
        let mut tx = match pool.begin().await {
            Ok(tx) => tx,
            Err(_) => return,
        };
        let result = self
            .record_run_failure_tx(&mut tx, lease, error, &mut delta)
            .await;
        match result {
            Ok(Some((correlation_id, node_id))) => {
                if tx.commit().await.is_ok() {
                    self.metrics.apply(&delta);
                    tracing::warn!(
                        run_id = %lease.run_id,
                        node_id = node_id.as_deref().unwrap_or(""),
                        correlation_id = correlation_id.as_deref().unwrap_or(""),
                        reason = error.failure_reason(),
                        error = error.code(),
                        "workflow run failed"
                    );
                }
            }
            _ => {
                let _ = tx.rollback().await;
            }
        }
    }

    async fn record_run_failure_tx(
        &self,
        conn: &mut PgConnection,
        lease: &RunLease,
        error: &WorkflowError,
        delta: &mut MetricDelta,
    ) -> Result<Option<(Option<String>, Option<String>)>, WorkflowError> {
        let Some(run) = store::lock_run(&mut *conn, lease.run_id)
            .await
            .map_err(store_error)?
        else {
            return Ok(None);
        };
        let Some(status) = RunStatus::parse(&run.status) else {
            return Ok(None);
        };
        if status.is_terminal() {
            return Ok(None);
        }
        let now = store::database_now(&mut *conn).await.map_err(store_error)?;
        let our_lease = run.lease_id == Some(lease.lease_id)
            && run.fencing_token == lease.fencing_token
            && run.lease_until.is_some_and(|until| until > now);
        let effective_lease = if our_lease {
            lease.clone()
        } else {
            if run.lease_id.is_some() && run.lease_until.is_some_and(|until| until > now) {
                return Ok(None);
            }
            let Some(claimed) = store::claim_run_for_event(
                &mut *conn,
                run.run_id,
                Uuid::now_v7(),
                self.config.lease_ttl,
            )
            .await
            .map_err(store_error)?
            else {
                return Ok(None);
            };
            claimed.lease
        };
        let lease = &effective_lease;
        let correlation_id = run.correlation_id.clone();
        if let WorkflowError::ReplayMismatch {
            seq: detected_seq,
            expected,
            actual,
            ..
        } = error
        {
            let next_seq = store::next_history_seq(&mut *conn, lease.run_id)
                .await
                .map_err(store_error)?;
            let mismatch_payload = with_correlation(
                json!({
                    "expected": expected,
                    "actual": actual,
                    "detected_at_seq": detected_seq,
                }),
                correlation_id.as_deref(),
            );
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
                delta,
            )
            .await?;
            delta.replay_mismatches += 1;
        }
        let reason = error.failure_reason();
        let next_seq = store::next_history_seq(&mut *conn, lease.run_id)
            .await
            .map_err(store_error)?;
        let node_id = run.current_node_id.clone();
        let mut fail_payload = json!({
            "reason": reason,
            "error": error.code(),
        });
        if let Some(node) = node_id.as_deref() {
            fail_payload["node_id"] = json!(node);
        }
        let fail_payload = with_correlation(fail_payload, correlation_id.as_deref());
        self.append_history_fenced(
            conn,
            lease,
            next_seq,
            HistoryKind::RunFailed,
            &fail_payload,
            Some(command_id(
                lease.run_id,
                node_id.as_deref().unwrap_or("run"),
                "run_failed",
                1,
            )),
            delta,
        )
        .await?;
        store::update_run_fenced(
            &mut *conn,
            lease,
            RunStatus::Failed.as_str(),
            node_id.as_deref(),
            &run.state,
            Some(reason),
        )
        .await
        .map_err(store_error)?;
        delta.record_terminal(RunStatus::Failed);
        delta.runtime_errors += 1;
        Ok(Some((correlation_id, node_id)))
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
        store::set_run_correlation_if_missing(
            &mut tx,
            signal.run_id,
            signal.correlation_id.as_deref(),
        )
        .await
        .map_err(store_error)?;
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
        let mut delta = MetricDelta::default();
        let delivery = self
            .signal_delivered_tx(&mut tx, &signal, &claimed, &mut delta)
            .await;
        match delivery {
            Ok(SignalStep::Processed) => {
                tx.commit().await.map_err(db_error)?;
                self.metrics.apply(&delta);
                Ok(SignalStep::Processed)
            }
            Ok(step) => {
                tx.rollback().await.map_err(db_error)?;
                Ok(step)
            }
            Err(error) => {
                let _ = tx.rollback().await;
                self.record_run_failure(pool, &claimed.lease, &error).await;
                Err(error)
            }
        }
    }

    async fn signal_delivered_tx(
        &self,
        conn: &mut PgConnection,
        signal: &open_engage_storage::workflow::SignalRecord,
        claimed: &open_engage_storage::workflow::ClaimedRun,
        delta: &mut MetricDelta,
    ) -> Result<SignalStep, WorkflowError> {
        let (ctx, mut history) = self.load_run_context(&mut *conn, &claimed.run).await?;
        let baseline = decide(&ctx, &history)?;
        let Some(node_id) = baseline.current_node_id.clone() else {
            return Ok(SignalStep::Deferred);
        };
        let spec = ctx.spec();
        let expected_name = match spec.step(&node_id) {
            Some(StepSpec::Signal { signal_name, .. }) => signal_name.clone(),
            _ => return Ok(SignalStep::Deferred),
        };
        if baseline.state.get("waiting_on").and_then(Value::as_str) != Some("signal")
            || expected_name != signal.signal_name
        {
            return Ok(SignalStep::Deferred);
        }
        let next_seq = history.last().map(|event| event.seq).unwrap_or(0) + 1;
        let command = Some(command_id(signal.run_id, &node_id, "signal_received", 1));
        let effective_correlation = signal.correlation_id.as_deref().or(ctx.correlation_id());
        let payload = with_correlation(
            json!({
                "node_id": node_id,
                "signal_name": signal.signal_name,
                "signal_id": signal.signal_id.to_string(),
            }),
            effective_correlation,
        );
        self.append_history_fenced(
            conn,
            &claimed.lease,
            next_seq,
            HistoryKind::SignalReceived,
            &payload,
            command,
            delta,
        )
        .await?;
        history.push(HistoryEvent {
            seq: next_seq,
            kind: HistoryKind::SignalReceived,
            command_id: command,
            payload,
            recorded_at: ctx.now(),
        });
        store::mark_signal_processed(&mut *conn, signal.signal_id)
            .await
            .map_err(store_error)?;
        let decision = decide(&ctx, &history)?;
        let _ = self
            .apply_decision(
                &mut *conn,
                &claimed.lease,
                &mut history,
                &ctx,
                decision,
                delta,
            )
            .await?;
        delta.signals_processed += 1;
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
        let (Some(run_id), Some(node_id)) = (
            payload_uuid(&task.payload, "run_id"),
            task.payload
                .get("node_id")
                .and_then(Value::as_str)
                .map(str::to_string),
        ) else {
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
            let busy = match store::get_run(&mut tx, run_id).await.map_err(store_error)? {
                Some(run) => {
                    RunStatus::parse(&run.status).is_some_and(|status| !status.is_terminal())
                }
                None => false,
            };
            if busy {
                tx.rollback().await.map_err(db_error)?;
                return Ok(TimerStep::Busy);
            }
            self.queue
                .complete(&mut tx, &task.lease, Completion::done())
                .await
                .map_err(runtime_error)?;
            tx.commit().await.map_err(db_error)?;
            return Ok(TimerStep::Skipped);
        };
        let mut delta = MetricDelta::default();
        let result = self
            .timer_tx(&mut tx, &task, &claimed, &run_id, &node_id, &mut delta)
            .await;
        match result {
            Ok(TimerStep::Fired) | Ok(TimerStep::Skipped) => {
                tx.commit().await.map_err(db_error)?;
                self.metrics.apply(&delta);
                result
            }
            Ok(step) => {
                tx.rollback().await.map_err(db_error)?;
                Ok(step)
            }
            Err(error) => {
                let _ = tx.rollback().await;
                self.record_run_failure(pool, &claimed.lease, &error).await;
                Err(error)
            }
        }
    }

    async fn timer_tx(
        &self,
        conn: &mut PgConnection,
        task: &open_engage_storage::durable::ClaimedTask,
        claimed: &open_engage_storage::workflow::ClaimedRun,
        run_id: &Uuid,
        node_id: &str,
        delta: &mut MetricDelta,
    ) -> Result<TimerStep, WorkflowError> {
        let (ctx, mut history) = self.load_run_context(&mut *conn, &claimed.run).await?;
        let baseline = decide(&ctx, &history)?;
        let waiting_here = baseline.state.get("waiting_on").and_then(Value::as_str)
            == Some("timer")
            && baseline.current_node_id.as_deref() == Some(node_id);
        if !waiting_here {
            let _released = store::update_run_fenced(
                &mut *conn,
                &claimed.lease,
                baseline.status.as_str(),
                baseline.current_node_id.as_deref(),
                &baseline.state,
                baseline.end_reason.as_deref(),
            )
            .await
            .map_err(store_error)?;
            self.queue
                .complete(&mut *conn, &task.lease, Completion::done())
                .await
                .map_err(runtime_error)?;
            return Ok(TimerStep::Skipped);
        }
        let next_seq = history.last().map(|event| event.seq).unwrap_or(0) + 1;
        let payload = with_correlation(json!({"node_id": node_id}), ctx.correlation_id());
        let command = Some(command_id(*run_id, node_id, TIMER_FIRED_COMMAND, 1));
        self.append_history_fenced(
            conn,
            &claimed.lease,
            next_seq,
            HistoryKind::TimerFired,
            &payload,
            command,
            delta,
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
            .apply_decision(
                &mut *conn,
                &claimed.lease,
                &mut history,
                &ctx,
                decision,
                delta,
            )
            .await?;
        self.queue
            .complete(&mut *conn, &task.lease, Completion::done())
            .await
            .map_err(runtime_error)?;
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
            let busy = match store::get_run(&mut tx, payload.run_id)
                .await
                .map_err(store_error)?
            {
                Some(run) => {
                    RunStatus::parse(&run.status).is_some_and(|status| !status.is_terminal())
                }
                None => false,
            };
            if busy {
                tx.rollback().await.map_err(db_error)?;
                return Ok(ActivityStep::Busy);
            }
            self.queue
                .complete(&mut tx, &task.lease, Completion::done())
                .await
                .map_err(runtime_error)?;
            tx.commit().await.map_err(db_error)?;
            return Ok(ActivityStep::Skipped);
        };
        let prepared = self
            .activity_prepare_tx(&mut tx, &task, &payload, &claimed)
            .await;
        let (ctx, mut history) = match prepared {
            Ok(Some(prepared)) => {
                tx.commit().await.map_err(db_error)?;
                prepared
            }
            Ok(None) => {
                tx.commit().await.map_err(db_error)?;
                return Ok(ActivityStep::Skipped);
            }
            Err(error) => {
                let _ = tx.rollback().await;
                self.record_run_failure(pool, &claimed.lease, &error).await;
                return Err(error);
            }
        };
        let correlation_id = payload
            .correlation_id
            .clone()
            .or_else(|| claimed.run.correlation_id.clone());
        let handler = self.activities.get(&payload.activity_kind).cloned();
        let input = ActivityInput {
            run_id: payload.run_id,
            node_id: payload.node_id.clone(),
            activity_kind: payload.activity_kind.clone(),
            idempotency_key: payload.idempotency_key.clone(),
            input: payload.input.clone(),
            correlation_id: correlation_id.clone(),
        };
        let handler_future = async {
            match handler {
                Some(handler) => handler.execute(input).await,
                None => Err(ActivityFailure::permanent("handler_missing")),
            }
        };
        tokio::pin!(handler_future);
        let period = (self.config.lease_ttl / 3).max(Duration::from_millis(10));
        let mut ticker = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        let outcome: Result<Result<Value, ActivityFailure>, WorkflowError> = loop {
            tokio::select! {
                result = &mut handler_future => break Ok(result),
                _ = ticker.tick() => {
                    if let Err(error) = self
                        .renew_activity_leases(pool, &task.lease, &claimed.lease)
                        .await
                    {
                        break Err(error);
                    }
                }
            }
        };
        let handler_result = match outcome {
            Ok(result) => result,
            Err(error) => return Err(error),
        };
        let mut tx = pool.begin().await.map_err(db_error)?;
        let mut delta = MetricDelta::default();
        let result = self
            .finish_activity_tx(
                &mut tx,
                &task.lease,
                &claimed.lease,
                &payload,
                &ctx,
                &mut history,
                handler_result,
                &mut delta,
            )
            .await;
        match result {
            Ok(step) => {
                tx.commit().await.map_err(db_error)?;
                self.metrics.apply(&delta);
                Ok(step)
            }
            Err(error) => {
                let _ = tx.rollback().await;
                self.record_run_failure(pool, &claimed.lease, &error).await;
                Err(error)
            }
        }
    }

    async fn activity_prepare_tx(
        &self,
        conn: &mut PgConnection,
        task: &open_engage_storage::durable::ClaimedTask,
        payload: &ActivityPayload,
        claimed: &open_engage_storage::workflow::ClaimedRun,
    ) -> Result<Option<(ReplayContext, Vec<HistoryEvent>)>, WorkflowError> {
        let (ctx, history) = self.load_run_context(&mut *conn, &claimed.run).await?;
        let baseline = decide(&ctx, &history)?;
        if !waiting_activity_matches(&ctx, &baseline, &payload.node_id, &payload.activity_kind) {
            let _released = store::update_run_fenced(
                &mut *conn,
                &claimed.lease,
                baseline.status.as_str(),
                baseline.current_node_id.as_deref(),
                &baseline.state,
                baseline.end_reason.as_deref(),
            )
            .await
            .map_err(store_error)?;
            self.queue
                .complete(&mut *conn, &task.lease, Completion::done())
                .await
                .map_err(runtime_error)?;
            return Ok(None);
        }
        Ok(Some((ctx, history)))
    }

    async fn renew_activity_leases(
        &self,
        pool: &PgPool,
        task_lease: &Lease,
        run_lease: &RunLease,
    ) -> Result<(), WorkflowError> {
        let mut tx = pool.begin().await.map_err(db_error)?;
        let result: Result<(), WorkflowError> = async {
            self.queue
                .extend(&mut tx, task_lease, self.config.lease_ttl)
                .await
                .map_err(runtime_error)?;
            store::extend_run_lease(&mut tx, run_lease, self.config.lease_ttl)
                .await
                .map_err(store_error)?;
            Ok(())
        }
        .await;
        match result {
            Ok(()) => {
                tx.commit().await.map_err(db_error)?;
                Ok(())
            }
            Err(error) => {
                let _ = tx.rollback().await;
                Err(error)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn finish_activity_tx(
        &self,
        conn: &mut PgConnection,
        task_lease: &Lease,
        run_lease: &RunLease,
        payload: &ActivityPayload,
        ctx: &ReplayContext,
        history: &mut Vec<HistoryEvent>,
        result: Result<Value, ActivityFailure>,
        delta: &mut MetricDelta,
    ) -> Result<ActivityStep, WorkflowError> {
        match result {
            Ok(output) => {
                let safe_output = strip_sensitive_value(&output);
                let next_seq = history.last().map(|event| event.seq).unwrap_or(0) + 1;
                let command = Some(command_id(
                    payload.run_id,
                    &payload.node_id,
                    "activity_completed",
                    1,
                ));
                let payload_event = with_correlation(
                    json!({
                        "node_id": payload.node_id.clone(),
                        "activity_kind": payload.activity_kind.clone(),
                        "output": safe_output,
                    }),
                    ctx.correlation_id(),
                );
                let too_large = match store::ensure_jsonb_payload_size(
                    &mut *conn,
                    &payload_event,
                    store::MAX_PAYLOAD_BYTES,
                    "activity completion history payload",
                )
                .await
                {
                    Ok(()) => false,
                    Err(WorkflowStoreError::InvalidInput {
                        code: "workflow.payload_too_large",
                        ..
                    }) => true,
                    Err(other) => return Err(store_error(other)),
                };
                if too_large {
                    return self
                        .finish_activity_failure_tx(
                            conn,
                            task_lease,
                            run_lease,
                            payload,
                            ctx,
                            history,
                            ActivityFailure::permanent("output_too_large"),
                            delta,
                        )
                        .await;
                }
                self.append_history_fenced(
                    conn,
                    run_lease,
                    next_seq,
                    HistoryKind::ActivityCompleted,
                    &payload_event,
                    command,
                    delta,
                )
                .await?;
                history.push(HistoryEvent {
                    seq: next_seq,
                    kind: HistoryKind::ActivityCompleted,
                    command_id: command,
                    payload: payload_event,
                    recorded_at: ctx.now(),
                });
                let decision = decide(ctx, history)?;
                let _ = self
                    .apply_decision(conn, run_lease, history, ctx, decision, delta)
                    .await?;
                self.queue
                    .complete(&mut *conn, task_lease, Completion::done())
                    .await
                    .map_err(runtime_error)?;
                delta.activities_completed += 1;
                Ok(ActivityStep::Completed)
            }
            Err(failure) => {
                self.finish_activity_failure_tx(
                    conn, task_lease, run_lease, payload, ctx, history, failure, delta,
                )
                .await
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn finish_activity_failure_tx(
        &self,
        conn: &mut PgConnection,
        task_lease: &Lease,
        run_lease: &RunLease,
        payload: &ActivityPayload,
        ctx: &ReplayContext,
        history: &mut Vec<HistoryEvent>,
        failure: ActivityFailure,
        delta: &mut MetricDelta,
    ) -> Result<ActivityStep, WorkflowError> {
        let spec = ctx.spec();
        let max_attempts = spec.retry.max_attempts;
        let assigned_attempt = current_activity_attempt(history, &payload.node_id);
        let queue_permanent = failure.permanent || assigned_attempt >= max_attempts;
        let policy_queue = queue_for_policy(&spec.retry)?;
        let outcome = policy_queue
            .fail(
                &mut *conn,
                task_lease,
                Failure {
                    error: failure.code.clone(),
                    permanent: queue_permanent,
                },
            )
            .await
            .map_err(runtime_error)?;
        let outcome_dead = matches!(outcome, FailOutcome::Dead);
        let history_permanent = failure.permanent || outcome_dead;
        let terminal = history_permanent || assigned_attempt >= max_attempts;
        let next_seq = history.last().map(|event| event.seq).unwrap_or(0) + 1;
        let command = Some(command_id(
            payload.run_id,
            &payload.node_id,
            "activity_failed",
            1,
        ));
        let payload_event = with_correlation(
            json!({
                "node_id": payload.node_id.clone(),
                "activity_kind": payload.activity_kind.clone(),
                "terminal": terminal,
                "permanent": history_permanent,
                "error": failure.code,
                "attempt": assigned_attempt,
            }),
            ctx.correlation_id(),
        );
        self.append_history_fenced(
            conn,
            run_lease,
            next_seq,
            HistoryKind::ActivityFailed,
            &payload_event,
            command,
            delta,
        )
        .await?;
        history.push(HistoryEvent {
            seq: next_seq,
            kind: HistoryKind::ActivityFailed,
            command_id: command,
            payload: payload_event,
            recorded_at: ctx.now(),
        });
        let decision = decide(ctx, history)?;
        let _ = self
            .apply_decision(conn, run_lease, history, ctx, decision, delta)
            .await?;
        delta.activities_failed += 1;
        if !terminal {
            delta.activity_retries += 1;
        }
        Ok(ActivityStep::Failed)
    }

    async fn process_dead_task(
        &self,
        pool: &PgPool,
        task_id: i64,
    ) -> Result<DeadTaskStep, WorkflowError> {
        let mut tx = pool.begin().await.map_err(db_error)?;
        let Some(dead) = store::lock_dead_workflow_task(&mut tx, task_id)
            .await
            .map_err(store_error)?
        else {
            tx.rollback().await.map_err(db_error)?;
            return Ok(DeadTaskStep::Skipped);
        };
        let Some(run_id) = payload_uuid(&dead.payload, "run_id") else {
            store::mark_dead_task_handled(&mut tx, task_id, &dead.task_kind, "invalid_payload")
                .await
                .map_err(store_error)?;
            tx.commit().await.map_err(db_error)?;
            return Ok(DeadTaskStep::Skipped);
        };
        let Some(claimed) =
            store::claim_run_for_event(&mut tx, run_id, Uuid::now_v7(), self.config.lease_ttl)
                .await
                .map_err(store_error)?
        else {
            let run = store::get_run(&mut tx, run_id).await.map_err(store_error)?;
            let busy = match &run {
                Some(run) => {
                    RunStatus::parse(&run.status).is_some_and(|status| !status.is_terminal())
                }
                None => false,
            };
            if busy {
                tx.rollback().await.map_err(db_error)?;
                return Ok(DeadTaskStep::Skipped);
            }
            let reason = if run.is_some() {
                "run_terminal"
            } else {
                "run_missing"
            };
            store::mark_dead_task_handled(&mut tx, task_id, &dead.task_kind, reason)
                .await
                .map_err(store_error)?;
            tx.commit().await.map_err(db_error)?;
            return Ok(DeadTaskStep::Skipped);
        };
        let mut delta = MetricDelta::default();
        let result = self
            .dead_task_tx(&mut tx, &dead, &claimed, &mut delta)
            .await;
        match result {
            Ok(DeadTaskStep::HandledTimer) => {
                tx.commit().await.map_err(db_error)?;
                self.metrics.apply(&delta);
                Ok(DeadTaskStep::HandledTimer)
            }
            Ok(DeadTaskStep::HandledActivity) => {
                tx.commit().await.map_err(db_error)?;
                self.metrics.apply(&delta);
                Ok(DeadTaskStep::HandledActivity)
            }
            Ok(DeadTaskStep::Skipped) => {
                tx.commit().await.map_err(db_error)?;
                self.metrics.apply(&delta);
                Ok(DeadTaskStep::Skipped)
            }
            Err(error) => {
                let _ = tx.rollback().await;
                self.record_run_failure(pool, &claimed.lease, &error).await;
                Err(error)
            }
        }
    }

    async fn dead_task_tx(
        &self,
        conn: &mut PgConnection,
        dead: &open_engage_storage::workflow::DeadTaskRecord,
        claimed: &open_engage_storage::workflow::ClaimedRun,
        delta: &mut MetricDelta,
    ) -> Result<DeadTaskStep, WorkflowError> {
        let (ctx, mut history) = self.load_run_context(&mut *conn, &claimed.run).await?;
        let baseline = decide(&ctx, &history)?;
        let node_id = dead
            .payload
            .get("node_id")
            .and_then(Value::as_str)
            .map(str::to_string);
        let Some(node_id) = node_id else {
            store::mark_dead_task_handled(
                &mut *conn,
                dead.task_id,
                &dead.task_kind,
                "invalid_payload",
            )
            .await
            .map_err(store_error)?;
            return Ok(DeadTaskStep::Skipped);
        };
        if dead.task_kind == WORKFLOW_TIMER_TASK {
            let waiting_here = baseline.state.get("waiting_on").and_then(Value::as_str)
                == Some("timer")
                && baseline.current_node_id.as_deref() == Some(node_id.as_str());
            if !waiting_here {
                let _released = store::update_run_fenced(
                    &mut *conn,
                    &claimed.lease,
                    baseline.status.as_str(),
                    baseline.current_node_id.as_deref(),
                    &baseline.state,
                    baseline.end_reason.as_deref(),
                )
                .await
                .map_err(store_error)?;
                store::mark_dead_task_handled(
                    &mut *conn,
                    dead.task_id,
                    &dead.task_kind,
                    "not_waiting",
                )
                .await
                .map_err(store_error)?;
                return Ok(DeadTaskStep::Skipped);
            }
            let reason = format!("timer_failed:{node_id}");
            let next_seq = history.last().map(|event| event.seq).unwrap_or(0) + 1;
            let payload = with_correlation(
                json!({
                    "reason": reason,
                    "error": "timer_task_dead",
                    "node_id": node_id,
                }),
                ctx.correlation_id(),
            );
            self.append_history_fenced(
                conn,
                &claimed.lease,
                next_seq,
                HistoryKind::RunFailed,
                &payload,
                Some(command_id(claimed.run.run_id, &node_id, "timer_failed", 1)),
                delta,
            )
            .await?;
            let state = json!({"status": "failed", "current_node_id": node_id});
            store::update_run_fenced(
                &mut *conn,
                &claimed.lease,
                RunStatus::Failed.as_str(),
                Some(&node_id),
                &state,
                Some(&reason),
            )
            .await
            .map_err(store_error)?;
            store::mark_dead_task_handled(
                &mut *conn,
                dead.task_id,
                &dead.task_kind,
                "dead_timer_failed",
            )
            .await
            .map_err(store_error)?;
            delta.record_terminal(RunStatus::Failed);
            delta.dead_timers_failed += 1;
            return Ok(DeadTaskStep::HandledTimer);
        }
        let Some(activity_kind) = dead
            .payload
            .get("activity_kind")
            .and_then(Value::as_str)
            .map(str::to_string)
        else {
            store::mark_dead_task_handled(
                &mut *conn,
                dead.task_id,
                &dead.task_kind,
                "invalid_payload",
            )
            .await
            .map_err(store_error)?;
            return Ok(DeadTaskStep::Skipped);
        };
        if !waiting_activity_matches(&ctx, &baseline, &node_id, &activity_kind) {
            let _released = store::update_run_fenced(
                &mut *conn,
                &claimed.lease,
                baseline.status.as_str(),
                baseline.current_node_id.as_deref(),
                &baseline.state,
                baseline.end_reason.as_deref(),
            )
            .await
            .map_err(store_error)?;
            store::mark_dead_task_handled(&mut *conn, dead.task_id, &dead.task_kind, "not_waiting")
                .await
                .map_err(store_error)?;
            return Ok(DeadTaskStep::Skipped);
        }
        let max_attempts = ctx.spec().retry.max_attempts;
        let assigned_attempt = current_activity_attempt(&history, &node_id);
        let permanent = assigned_attempt < max_attempts;
        let next_seq = history.last().map(|event| event.seq).unwrap_or(0) + 1;
        let command = Some(command_id(
            claimed.run.run_id,
            &node_id,
            "activity_failed",
            1,
        ));
        let payload_event = with_correlation(
            json!({
                "node_id": node_id,
                "activity_kind": activity_kind,
                "attempt": assigned_attempt,
                "terminal": true,
                "permanent": permanent,
                "error": "lease_expired",
            }),
            ctx.correlation_id(),
        );
        self.append_history_fenced(
            conn,
            &claimed.lease,
            next_seq,
            HistoryKind::ActivityFailed,
            &payload_event,
            command,
            delta,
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
            .apply_decision(
                &mut *conn,
                &claimed.lease,
                &mut history,
                &ctx,
                decision,
                delta,
            )
            .await?;
        store::mark_dead_task_handled(
            &mut *conn,
            dead.task_id,
            &dead.task_kind,
            "dead_activity_failed",
        )
        .await
        .map_err(store_error)?;
        delta.dead_activities_failed += 1;
        Ok(DeadTaskStep::HandledActivity)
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

fn current_activity_attempt(history: &[HistoryEvent], node_id: &str) -> i32 {
    let count = history
        .iter()
        .filter(|event| {
            event.kind == HistoryKind::ActivityFailed
                && event.payload.get("node_id").and_then(Value::as_str) == Some(node_id)
        })
        .count();
    i32::try_from(count.saturating_add(1)).unwrap_or(i32::MAX)
}

fn extract_validated_correlation(payload: &Value) -> Result<Option<String>, WorkflowError> {
    for key in ["correlation_id", "trace_id"] {
        if let Some(raw) = payload.get(key).and_then(Value::as_str) {
            if !valid_correlation_id(raw) {
                return Err(WorkflowError::invalid(
                    "workflow.invalid_correlation_id",
                    format!("{key} must be a bounded ASCII label"),
                ));
            }
        }
    }
    Ok(extract_correlation_id(payload))
}

fn with_correlation(payload: Value, correlation_id: Option<&str>) -> Value {
    let Some(correlation_id) = correlation_id.filter(|value| valid_correlation_id(value)) else {
        return payload;
    };
    let mut payload = payload;
    if let Some(map) = payload.as_object_mut() {
        map.insert(
            "correlation_id".to_string(),
            Value::String(correlation_id.to_string()),
        );
    }
    payload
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
        correlation_id: payload
            .get("correlation_id")
            .and_then(Value::as_str)
            .filter(|value| valid_correlation_id(value))
            .map(str::to_string),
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
