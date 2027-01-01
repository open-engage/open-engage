//! LIFE-001 compaction scheduler: fair task scheduling over DUR-001 task
//! leases, rate limiting (bytes/s token bucket + concurrency semaphore),
//! headroom reserve enforcement and audited pause/resume persisted in
//! `app.settings` (`compaction.scheduler.state`).
//!
//! `ops.compaction_jobs` remains the domain job source of truth; `ops.tasks`
//! rows of kind `compaction.job` bridge claims so leases, fencing tokens,
//! retries and expiry recovery stay in the durable runtime. All SQL lives in
//! this storage module.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::postgres::{PgConnection, PgPool};
use sqlx::Row;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use uuid::Uuid;

use crate::compaction::{
    effective_reserve_bytes, headroom, CompactionBudget, CompactionConfig, CompactionError,
    CompactionJobKind, CompactionLease, CompactionRunReport, CompactionWindow, Compactor, Headroom,
    SealOutcome, Sealer, HEADROOM_ERROR_CODE,
};
use crate::durable::{
    ClaimedTask, Completion, Failure, Lease, NewTask, RuntimeConfig, RuntimeError, TaskQueue,
    MAX_ATTEMPTS_LIMIT, MAX_BATCH_SIZE,
};
use crate::security::{append_audit, NewAudit};
use crate::StorageError;

pub const COMPACTION_TASK_KIND: &str = "compaction.job";
pub const SCHEDULER_STATE_KEY: &str = "compaction.scheduler.state";
pub const AUDIT_PAUSED_EVENT: &str = "compaction.scheduler.paused";
pub const AUDIT_RESUMED_EVENT: &str = "compaction.scheduler.resumed";
const SCHEDULER_LOCK_KEY: &str = "events.compaction.scheduler";
const CLAIM_LOCK_KEY: &str = "events.compaction.claim";
const MANIFEST_FULL_CODE: &str = "compaction.manifest_full";
const MAX_SCHEDULE_BUDGET: usize = 1_000;
const MAX_FAIRNESS_BUCKETS: usize = 256;

// ---------------------------------------------------------------------------
// Public scheduler contract
// ---------------------------------------------------------------------------

/// Operator/system identity recorded on pause/resume audit entries.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ActorId(pub String);

impl ActorId {
    pub fn new(value: impl Into<String>) -> Result<Self, LifecycleError> {
        let value = value.into();
        let trimmed = value.trim();
        if trimmed.is_empty() || trimmed.len() > 200 || trimmed.chars().any(char::is_control) {
            return Err(LifecycleError::InvalidConfig(
                "actor id must be a non-empty printable string".to_string(),
            ));
        }
        Ok(Self(trimmed.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Why compaction scheduling is paused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PauseReason {
    Operator,
    Headroom,
    ProbeFailure,
    Backpressure,
}

impl PauseReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Operator => "operator",
            Self::Headroom => "headroom",
            Self::ProbeFailure => "probe_failure",
            Self::Backpressure => "backpressure",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "operator" => Some(Self::Operator),
            "headroom" => Some(Self::Headroom),
            "probe_failure" | "probe-failure" => Some(Self::ProbeFailure),
            "backpressure" => Some(Self::Backpressure),
            _ => None,
        }
    }
}

impl std::fmt::Display for PauseReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Bounded number of compaction tasks one `schedule` call may return.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScheduleBudget {
    pub max_tasks: usize,
}

impl Default for ScheduleBudget {
    fn default() -> Self {
        Self { max_tasks: 100 }
    }
}

impl ScheduleBudget {
    pub fn new(max_tasks: usize) -> Result<Self, LifecycleError> {
        if !(1..=MAX_SCHEDULE_BUDGET).contains(&max_tasks) {
            return Err(LifecycleError::InvalidConfig(format!(
                "schedule budget max_tasks must be between 1 and {MAX_SCHEDULE_BUDGET}"
            )));
        }
        Ok(Self { max_tasks })
    }

    pub fn max_tasks(self) -> usize {
        self.max_tasks
    }
}

/// Headroom decision inputs for compaction admission.
#[derive(Debug, Clone, Copy)]
pub struct HeadroomGuard {
    pub reserve_bytes: u64,
    pub estimated_peak_bytes: fn(&CompactionTask) -> u64,
}

impl HeadroomGuard {
    pub fn from_config(config: &CompactionConfig) -> Self {
        Self {
            reserve_bytes: config.headroom_reserve_bytes,
            estimated_peak_bytes: default_estimated_peak_bytes,
        }
    }

    pub fn estimated_peak(&self, task: &CompactionTask) -> u64 {
        (self.estimated_peak_bytes)(task)
    }

    pub fn required_bytes(&self, headroom: Headroom, fraction: f64, peak_extra: u64) -> u64 {
        effective_reserve_bytes(headroom, fraction, self.reserve_bytes).saturating_add(peak_extra)
    }

    pub fn has_capacity(&self, headroom: Headroom, fraction: f64, peak_extra: u64) -> bool {
        headroom.free_bytes >= self.required_bytes(headroom, fraction, peak_extra)
    }

    /// Fail-closed probe: an unavailable filesystem probe is an explicit
    /// error, never treated as "enough space".
    pub fn probe(
        &self,
        path: &str,
        fraction: f64,
        peak_extra: u64,
    ) -> Result<Headroom, LifecycleError> {
        let snapshot = headroom(path)
            .map_err(|error| LifecycleError::HeadroomProbeFailed(error.to_string()))?;
        let required = self.required_bytes(snapshot, fraction, peak_extra);
        if snapshot.free_bytes < required {
            return Err(LifecycleError::HeadroomBelowReserve {
                free_bytes: snapshot.free_bytes,
                required_bytes: required,
            });
        }
        Ok(snapshot)
    }
}

/// Default peak estimate: the task's conservative byte estimate.
pub fn default_estimated_peak_bytes(task: &CompactionTask) -> u64 {
    task.estimated_bytes
}

/// One claimed compaction unit returned by `schedule`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionTask {
    pub task_id: i64,
    pub job_id: Uuid,
    pub kind: CompactionJobKind,
    pub window: CompactionWindow,
    pub level: i16,
    pub lease: Lease,
    pub compaction_lease: CompactionLease,
    pub estimated_bytes: u64,
    pub estimated_blocks: u32,
    pub priority: i16,
}

/// Stable lifecycle error with explicit failure modes (no silent unlimited).
#[derive(Debug, thiserror::Error)]
pub enum LifecycleError {
    #[error("invalid compaction lifecycle configuration: {0}")]
    InvalidConfig(String),
    #[error("compaction scheduler is paused ({0})")]
    Paused(PauseReason),
    #[error("compaction headroom below reserve: free={free_bytes} required={required_bytes}")]
    HeadroomBelowReserve {
        free_bytes: u64,
        required_bytes: u64,
    },
    #[error("compaction headroom probe failed: {0}")]
    HeadroomProbeFailed(String),
    #[error("compaction scheduler is operator-paused; an operator must resume it")]
    OperatorPause,
    #[error("stale compaction task lease")]
    StaleLease,
    #[error("compaction scheduler unavailable: {0}")]
    Unavailable(String),
    #[error("compaction: {0}")]
    Compaction(#[from] CompactionError),
    #[error("runtime: {0}")]
    Runtime(#[from] RuntimeError),
    #[error("storage: {0}")]
    Storage(#[from] StorageError),
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
}

impl LifecycleError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidConfig(_) => "lifecycle.invalid_config",
            Self::Paused(_) => "lifecycle.paused",
            Self::HeadroomBelowReserve { .. } => "lifecycle.headroom_below_reserve",
            Self::HeadroomProbeFailed(_) => "lifecycle.headroom_probe_failed",
            Self::OperatorPause => "lifecycle.operator_pause_required",
            Self::StaleLease => "lifecycle.stale_lease",
            Self::Unavailable(_) => "lifecycle.unavailable",
            Self::Compaction(error) => error.code(),
            Self::Runtime(error) => error.code(),
            Self::Storage(StorageError::Db(_)) => "lifecycle.database_error",
            Self::Storage(_) => "lifecycle.storage_error",
            Self::Database(_) => "lifecycle.database_error",
        }
    }
}

/// Required scheduler trait. Implementations claim durable task leases before
/// returning tasks; `pause`/`resume` are audited and restart-safe.
#[allow(async_fn_in_trait)]
pub trait CompactionScheduler {
    async fn schedule(
        &self,
        now: DateTime<Utc>,
        budget: ScheduleBudget,
    ) -> Result<Vec<CompactionTask>, LifecycleError>;

    async fn pause(&self, reason: PauseReason) -> Result<(), LifecycleError>;

    async fn resume(&self, operator: Option<ActorId>) -> Result<(), LifecycleError>;
}

// ---------------------------------------------------------------------------
// Rate limiter: token bucket + concurrency semaphore
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TokenBucket {
    rate_bytes_per_sec: f64,
    capacity_bytes: f64,
    tokens: f64,
    last_refill: DateTime<Utc>,
}

impl TokenBucket {
    pub fn new(
        rate_bytes_per_sec: u64,
        capacity_bytes: u64,
        now: DateTime<Utc>,
    ) -> Result<Self, LifecycleError> {
        if rate_bytes_per_sec == 0 || capacity_bytes == 0 {
            return Err(LifecycleError::InvalidConfig(
                "token bucket rate and capacity must be positive".to_string(),
            ));
        }
        let rate = rate_bytes_per_sec as f64;
        let capacity = capacity_bytes as f64;
        if !rate.is_finite() || !capacity.is_finite() {
            return Err(LifecycleError::InvalidConfig(
                "token bucket rate and capacity must be finite".to_string(),
            ));
        }
        Ok(Self {
            rate_bytes_per_sec: rate,
            capacity_bytes: capacity,
            tokens: capacity,
            last_refill: now,
        })
    }

    pub fn rate_bytes_per_sec(&self) -> u64 {
        self.rate_bytes_per_sec as u64
    }

    pub fn capacity_bytes(&self) -> u64 {
        self.capacity_bytes as u64
    }

    pub fn available(&mut self, now: DateTime<Utc>) -> u64 {
        self.refill(now);
        self.tokens.max(0.0).floor() as u64
    }

    fn refill(&mut self, now: DateTime<Utc>) {
        if now <= self.last_refill {
            return;
        }
        let elapsed_micros = now
            .signed_duration_since(self.last_refill)
            .num_microseconds()
            .unwrap_or(0)
            .max(0);
        let elapsed = elapsed_micros as f64 / 1_000_000.0;
        self.tokens = (self.tokens + elapsed * self.rate_bytes_per_sec).min(self.capacity_bytes);
        self.last_refill = now;
    }

    pub fn try_acquire(&mut self, bytes: u64, now: DateTime<Utc>) -> bool {
        self.refill(now);
        if bytes == 0 {
            return true;
        }
        let needed = bytes as f64;
        if self.tokens + 1e-6 >= needed {
            self.tokens = (self.tokens - needed).max(0.0);
            true
        } else {
            false
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RateLimitDecision {
    Admitted,
    BlocksPerTaskExceeded,
    BytesRateLimited,
}

/// Validated limiter bundle: bytes/s token bucket, blocks/task cap and an
/// in-process concurrency semaphore. Invalid config is an explicit error.
#[derive(Debug)]
pub struct CompactionRateLimiter {
    bucket: Mutex<TokenBucket>,
    semaphore: Arc<Semaphore>,
    max_concurrent: usize,
    max_blocks_per_task: usize,
    max_bytes_per_sec: u64,
    capacity_bytes: u64,
}

impl CompactionRateLimiter {
    pub fn new(config: &CompactionConfig) -> Result<Self, LifecycleError> {
        config
            .validate()
            .map_err(|error| LifecycleError::InvalidConfig(error.to_string()))?;
        if config.max_bytes_per_sec == 0 || config.max_concurrent_jobs == 0 {
            return Err(LifecycleError::InvalidConfig(
                "compaction rate limits must be positive".to_string(),
            ));
        }
        if config.max_blocks_per_task == 0 {
            return Err(LifecycleError::InvalidConfig(
                "max_blocks_per_task must be positive".to_string(),
            ));
        }
        // Capacity covers the largest single-task estimate (scheduler
        // estimates merge work as 2x source bytes) so no admissible task is
        // permanently rate-limited.
        let capacity = config
            .max_bytes_per_sec
            .max((config.max_merge_bytes as u64).saturating_mul(2))
            .max(config.max_block_bytes as u64)
            .max(1);
        let bucket = TokenBucket::new(config.max_bytes_per_sec, capacity, Utc::now())?;
        let max_concurrent = config.max_concurrent_jobs as usize;
        Ok(Self {
            bucket: Mutex::new(bucket),
            semaphore: Arc::new(Semaphore::new(max_concurrent)),
            max_concurrent,
            max_blocks_per_task: config.max_blocks_per_task,
            max_bytes_per_sec: config.max_bytes_per_sec,
            capacity_bytes: capacity,
        })
    }

    pub fn max_bytes_per_sec(&self) -> u64 {
        self.max_bytes_per_sec
    }

    pub fn capacity_bytes(&self) -> u64 {
        self.capacity_bytes
    }

    pub fn max_blocks_per_task(&self) -> usize {
        self.max_blocks_per_task
    }

    pub fn max_concurrent(&self) -> usize {
        self.max_concurrent
    }

    pub fn concurrency_slots(&self, active_jobs: usize) -> usize {
        self.max_concurrent.saturating_sub(active_jobs)
    }

    pub fn available_bytes(&self, now: DateTime<Utc>) -> u64 {
        match self.bucket.lock() {
            Ok(mut bucket) => bucket.available(now),
            Err(poisoned) => poisoned.into_inner().available(now),
        }
    }

    pub fn try_admit(
        &self,
        now: DateTime<Utc>,
        estimated_bytes: u64,
        estimated_blocks: u32,
    ) -> RateLimitDecision {
        if estimated_blocks as usize > self.max_blocks_per_task {
            return RateLimitDecision::BlocksPerTaskExceeded;
        }
        let acquired = match self.bucket.lock() {
            Ok(mut bucket) => bucket.try_acquire(estimated_bytes, now),
            Err(poisoned) => poisoned.into_inner().try_acquire(estimated_bytes, now),
        };
        if acquired {
            RateLimitDecision::Admitted
        } else {
            RateLimitDecision::BytesRateLimited
        }
    }

    pub fn try_acquire_slot(&self) -> Option<OwnedSemaphorePermit> {
        match self.semaphore.clone().try_acquire_owned() {
            Ok(permit) => Some(permit),
            Err(_) => None,
        }
    }

    pub async fn acquire_slot(&self) -> Result<OwnedSemaphorePermit, LifecycleError> {
        self.semaphore
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| LifecycleError::Unavailable("semaphore closed".to_string()))
    }

    pub fn available_slots(&self) -> usize {
        self.semaphore.available_permits()
    }
}

// ---------------------------------------------------------------------------
// Fairness and metrics
// ---------------------------------------------------------------------------

/// Round-robin order across fairness buckets (`K`): buckets are visited in
/// sorted key order, one item per bucket per round, preserving insertion order
/// within each bucket. Prevents one window/level from starving small ones.
pub fn fair_round_robin_order<T, K, F>(candidates: Vec<T>, key: F) -> Vec<T>
where
    K: Ord + Clone,
    F: Fn(&T) -> K,
{
    let mut buckets: BTreeMap<K, std::collections::VecDeque<T>> = BTreeMap::new();
    for candidate in candidates {
        buckets.entry(key(&candidate)).or_default().push_back(candidate);
    }
    let mut queues: Vec<std::collections::VecDeque<T>> =
        buckets.into_values().collect();
    let mut ordered = Vec::new();
    loop {
        let mut progressed = false;
        for queue in &mut queues {
            if let Some(item) = queue.pop_front() {
                ordered.push(item);
                progressed = true;
            }
        }
        if !progressed {
            break;
        }
    }
    ordered
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct SchedulerMetricsSnapshot {
    pub scheduled: u64,
    pub claimed: u64,
    pub completed: u64,
    pub failed: u64,
    pub deferred: u64,
    pub rate_limited: u64,
    pub bytes_admitted: u64,
    pub paused_operator: u64,
    pub paused_automatic: u64,
    pub resumed_operator: u64,
    pub resumed_automatic: u64,
}

#[derive(Default)]
struct SchedulerCounters {
    scheduled: AtomicU64,
    claimed: AtomicU64,
    completed: AtomicU64,
    failed: AtomicU64,
    deferred: AtomicU64,
    rate_limited: AtomicU64,
    bytes_admitted: AtomicU64,
    paused_operator: AtomicU64,
    paused_automatic: AtomicU64,
    resumed_operator: AtomicU64,
    resumed_automatic: AtomicU64,
}

static SCHEDULER_COUNTERS: LazyLock<SchedulerCounters> = LazyLock::new(SchedulerCounters::default);
static FAIRNESS_COUNTS: LazyLock<Mutex<BTreeMap<String, u64>>> =
    LazyLock::new(|| Mutex::new(BTreeMap::new()));

fn bump(counter: &AtomicU64, delta: u64) {
    counter.fetch_add(delta, Ordering::Relaxed);
}

fn record_fairness(bucket: String) {
    let mut counts = match FAIRNESS_COUNTS.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    };
    if counts.contains_key(&bucket) {
        if let Some(value) = counts.get_mut(&bucket) {
            *value = value.saturating_add(1);
        }
    } else if counts.len() < MAX_FAIRNESS_BUCKETS {
        counts.insert(bucket, 1);
    } else {
        // shortcut: fairness metric map is bounded at MAX_FAIRNESS_BUCKETS;
        // upgrade to label eviction if deployments exceed that many active buckets.
    }
}

pub fn scheduler_metrics() -> SchedulerMetricsSnapshot {
    let counters = &*SCHEDULER_COUNTERS;
    SchedulerMetricsSnapshot {
        scheduled: counters.scheduled.load(Ordering::Relaxed),
        claimed: counters.claimed.load(Ordering::Relaxed),
        completed: counters.completed.load(Ordering::Relaxed),
        failed: counters.failed.load(Ordering::Relaxed),
        deferred: counters.deferred.load(Ordering::Relaxed),
        rate_limited: counters.rate_limited.load(Ordering::Relaxed),
        bytes_admitted: counters.bytes_admitted.load(Ordering::Relaxed),
        paused_operator: counters.paused_operator.load(Ordering::Relaxed),
        paused_automatic: counters.paused_automatic.load(Ordering::Relaxed),
        resumed_operator: counters.resumed_operator.load(Ordering::Relaxed),
        resumed_automatic: counters.resumed_automatic.load(Ordering::Relaxed),
    }
}

pub fn scheduler_fairness_counts() -> Vec<(String, u64)> {
    let counts = match FAIRNESS_COUNTS.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    };
    counts.iter().map(|(k, v)| (k.clone(), *v)).collect()
}

// ---------------------------------------------------------------------------
// Persisted pause state and audit
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
struct PauseRecord {
    #[serde(default)]
    paused: bool,
    #[serde(default)]
    reason: Option<PauseReason>,
    #[serde(default)]
    paused_at: Option<DateTime<Utc>>,
    #[serde(default)]
    actor: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct PauseSnapshot {
    pub paused: bool,
    pub reason: Option<PauseReason>,
    pub paused_at: Option<DateTime<Utc>>,
    pub actor: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SchedulerStatus {
    pub paused: bool,
    pub reason: Option<PauseReason>,
    pub paused_at: Option<DateTime<Utc>>,
    pub paused_by: Option<String>,
    pub pause_duration_seconds: f64,
    pub active_jobs: i64,
    pub pending_jobs: i64,
    pub dead_jobs: i64,
    pub tasks_pending: i64,
    pub tasks_claimed: i64,
    pub free_bytes: Option<u64>,
    pub usable_bytes: Option<u64>,
    pub headroom_reserve_bytes: u64,
    pub effective_reserve_bytes: u64,
    pub max_concurrent_jobs: u32,
    pub max_bytes_per_sec: u64,
    pub max_blocks_per_task: usize,
    pub rate_limiter_available_bytes: u64,
    pub metrics: SchedulerMetricsSnapshot,
    pub fairness: Vec<(String, u64)>,
}

fn provisional_task(candidate: &Candidate) -> CompactionTask {
    CompactionTask {
        task_id: 0,
        job_id: candidate.job_id,
        kind: candidate.kind,
        window: candidate.window,
        level: candidate.level,
        lease: Lease {
            task_id: 0,
            lease_id: Uuid::nil(),
            fencing_token: 0,
        },
        compaction_lease: CompactionLease {
            job_id: candidate.job_id,
            kind: candidate.kind,
            level: candidate.level,
            window: candidate.window,
            fencing_token: 0,
            lease_id: Uuid::nil(),
        },
        estimated_bytes: candidate.estimated_bytes,
        estimated_blocks: candidate.estimated_blocks,
        priority: 0,
    }
}

async fn lock_scheduler(conn: &mut PgConnection) -> Result<(), LifecycleError> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(SCHEDULER_LOCK_KEY)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

async fn lock_claims(conn: &mut PgConnection) -> Result<(), LifecycleError> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(CLAIM_LOCK_KEY)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

async fn read_pause_record(
    conn: &mut PgConnection,
    config_paused: bool,
) -> Result<PauseRecord, LifecycleError> {
    let stored: Option<Value> =
        sqlx::query_scalar("SELECT value FROM app.settings WHERE key = $1")
            .bind(SCHEDULER_STATE_KEY)
            .fetch_optional(&mut *conn)
            .await?;
    match stored {
        Some(value) => {
            let record: PauseRecord = serde_json::from_value(value).map_err(|error| {
                LifecycleError::InvalidConfig(format!(
                    "{SCHEDULER_STATE_KEY} is not a valid pause state: {error}"
                ))
            })?;
            Ok(record)
        }
        None if config_paused => Ok(PauseRecord {
            paused: true,
            reason: Some(PauseReason::Operator),
            paused_at: None,
            actor: Some("config".to_string()),
        }),
        None => Ok(PauseRecord::default()),
    }
}

async fn write_pause_record(
    conn: &mut PgConnection,
    record: &PauseRecord,
    updated_by: Option<&str>,
) -> Result<(), LifecycleError> {
    let value = serde_json::to_value(record)
        .map_err(|error| LifecycleError::InvalidConfig(error.to_string()))?;
    sqlx::query(
        "INSERT INTO app.settings (key, value, updated_at, updated_by) \
         VALUES ($1, $2, clock_timestamp(), $3) \
         ON CONFLICT (key) DO UPDATE \
            SET value = EXCLUDED.value, \
                updated_at = clock_timestamp(), \
                updated_by = EXCLUDED.updated_by",
    )
    .bind(SCHEDULER_STATE_KEY)
    .bind(value)
    .bind(updated_by)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

fn audit_actor(actor: Option<&ActorId>) -> (&'static str, Option<String>) {
    match actor.map(|value| value.0.as_str()) {
        Some(raw) if raw.starts_with("user:") => {
            ("user", Some(raw["user:".len()..].to_string()))
        }
        Some(raw) if raw.starts_with("api_key:") => {
            ("api_key", Some(raw["api_key:".len()..].to_string()))
        }
        Some(raw) => ("system", Some(raw.to_string())),
        None => ("system", None),
    }
}

async fn append_scheduler_audit(
    conn: &mut PgConnection,
    event_type: &str,
    actor: Option<&ActorId>,
    payload: Value,
) -> Result<(), LifecycleError> {
    let (actor_type, actor_id) = audit_actor(actor);
    let entry = NewAudit {
        event_type: event_type.to_string(),
        actor_type: actor_type.to_string(),
        actor_id,
        subject_type: Some("compaction_scheduler".to_string()),
        subject_id: Some("scheduler".to_string()),
        payload,
    };
    append_audit(&mut *conn, &entry).await?;
    Ok(())
}

/// Read the persisted scheduler pause state with the startup pause flag as
/// fallback when no row has been written yet.
pub async fn effective_pause_snapshot(
    pool: &PgPool,
    config_paused: bool,
) -> Result<PauseSnapshot, LifecycleError> {
    let mut conn = pool.acquire().await?;
    let record = read_pause_record(&mut conn, config_paused).await?;
    Ok(PauseSnapshot {
        paused: record.paused,
        reason: record.reason,
        paused_at: record.paused_at,
        actor: record.actor,
    })
}

/// Read the persisted scheduler pause state (no config fallback).
pub async fn pause_snapshot(pool: &PgPool) -> Result<PauseSnapshot, LifecycleError> {
    effective_pause_snapshot(pool, false).await
}

// ---------------------------------------------------------------------------
// Scheduler implementation
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct Candidate {
    job_id: Uuid,
    kind: CompactionJobKind,
    window: CompactionWindow,
    level: i16,
    attempt: i32,
    estimated_bytes: u64,
    estimated_blocks: u32,
}

struct SelectedCandidate {
    candidate: Candidate,
    task_id: i64,
    priority: i16,
}

struct PendingTaskInfo {
    id: i64,
    due: bool,
}

#[derive(Debug, Clone)]
pub struct PgCompactionScheduler {
    pool: PgPool,
    config: CompactionConfig,
    guard: HeadroomGuard,
    tasks: TaskQueue,
    rate_limiter: Arc<CompactionRateLimiter>,
}

impl PgCompactionScheduler {
    pub fn new(pool: PgPool, config: CompactionConfig) -> Result<Self, LifecycleError> {
        let guard = HeadroomGuard::from_config(&config);
        Self::with_guard(pool, config, guard)
    }

    pub fn with_guard(
        pool: PgPool,
        config: CompactionConfig,
        guard: HeadroomGuard,
    ) -> Result<Self, LifecycleError> {
        config
            .validate()
            .map_err(|error| LifecycleError::InvalidConfig(error.to_string()))?;
        let rate_limiter = CompactionRateLimiter::new(&config)?;
        let runtime = RuntimeConfig {
            max_batch: MAX_BATCH_SIZE,
            default_max_attempts: config.max_attempts.clamp(1, MAX_ATTEMPTS_LIMIT),
            ..RuntimeConfig::default()
        };
        let tasks = TaskQueue::new(runtime).map_err(LifecycleError::Runtime)?;
        Ok(Self {
            pool,
            config,
            guard,
            tasks,
            rate_limiter: Arc::new(rate_limiter),
        })
    }

    pub fn headroom_guard(&self) -> HeadroomGuard {
        self.guard
    }

    pub fn rate_limiter(&self) -> &CompactionRateLimiter {
        &self.rate_limiter
    }

    pub fn config(&self) -> &CompactionConfig {
        &self.config
    }

    async fn persist_pause(
        &self,
        conn: &mut PgConnection,
        current: &PauseRecord,
        reason: PauseReason,
        actor: Option<&ActorId>,
        now: DateTime<Utc>,
    ) -> Result<PauseRecord, LifecycleError> {
        let record = PauseRecord {
            paused: true,
            reason: Some(reason),
            paused_at: Some(now),
            actor: actor.map(|value| value.0.clone()),
        };
        write_pause_record(conn, &record, actor.map(|value| value.0.as_str())).await?;
        let mode = if reason == PauseReason::Operator {
            "operator"
        } else {
            "automatic"
        };
        append_scheduler_audit(
            conn,
            AUDIT_PAUSED_EVENT,
            actor,
            json!({
                "reason": reason.as_str(),
                "mode": mode,
                "paused_at": now,
                "actor": record.actor,
                "previous_reason": current.reason.map(PauseReason::as_str),
            }),
        )
        .await?;
        if reason == PauseReason::Operator {
            bump(&SCHEDULER_COUNTERS.paused_operator, 1);
        } else {
            bump(&SCHEDULER_COUNTERS.paused_automatic, 1);
        }
        Ok(record)
    }

    async fn persist_resume(
        &self,
        conn: &mut PgConnection,
        current: &PauseRecord,
        operator: Option<&ActorId>,
    ) -> Result<(), LifecycleError> {
        let record = PauseRecord {
            paused: false,
            reason: None,
            paused_at: None,
            actor: operator.map(|value| value.0.clone()),
        };
        let updated_by = operator
            .map(|value| value.0.as_str())
            .unwrap_or("system");
        write_pause_record(conn, &record, Some(updated_by)).await?;
        let mode = if operator.is_some() {
            "operator"
        } else {
            "automatic"
        };
        append_scheduler_audit(
            conn,
            AUDIT_RESUMED_EVENT,
            operator,
            json!({
                "mode": mode,
                "actor": record.actor,
                "previous_reason": current.reason.map(PauseReason::as_str),
            }),
        )
        .await?;
        if operator.is_some() {
            bump(&SCHEDULER_COUNTERS.resumed_operator, 1);
        } else {
            bump(&SCHEDULER_COUNTERS.resumed_automatic, 1);
        }
        Ok(())
    }

    /// Pause with an explicit actor (used by the operator CLI and automatic
    /// headroom/probe pauses). Operator pauses always win over automatic ones.
    pub async fn pause_with_actor(
        &self,
        reason: PauseReason,
        actor: Option<ActorId>,
    ) -> Result<(), LifecycleError> {
        let mut tx = self.pool.begin().await?;
        lock_scheduler(&mut tx).await?;
        let current = read_pause_record(&mut tx, self.config.paused).await?;
        if current.paused {
            if matches!(current.reason, Some(PauseReason::Operator))
                && reason != PauseReason::Operator
            {
                tx.commit().await?;
                return Ok(());
            }
            if current.reason == Some(reason) {
                tx.commit().await?;
                return Ok(());
            }
        }
        self.persist_pause(&mut tx, &current, reason, actor.as_ref(), Utc::now())
            .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Resume with an explicit operator actor. `None` only clears an automatic
    /// pause when the headroom probe succeeds and free >= effective reserve.
    pub async fn resume_with_actor(
        &self,
        operator: Option<ActorId>,
    ) -> Result<(), LifecycleError> {
        let mut tx = self.pool.begin().await?;
        lock_scheduler(&mut tx).await?;
        let current = read_pause_record(&mut tx, self.config.paused).await?;
        if !current.paused {
            tx.commit().await?;
            return Ok(());
        }
        if operator.is_none() && matches!(current.reason, Some(PauseReason::Operator)) {
            tx.commit().await?;
            return Err(LifecycleError::OperatorPause);
        }
        let Some(operator) = operator else {
            return self.resume_automatic_locked(tx, current).await;
        };
        self.persist_resume(&mut tx, &current, Some(&operator)).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn resume_automatic_locked(
        &self,
        mut tx: sqlx::Transaction<'_, sqlx::Postgres>,
        current: PauseRecord,
    ) -> Result<(), LifecycleError> {
        let snapshot = match headroom(&self.config.headroom_path) {
            Ok(snapshot) => snapshot,
            Err(error) => {
                if current.reason != Some(PauseReason::ProbeFailure) {
                    self.persist_pause(
                        &mut tx,
                        &current,
                        PauseReason::ProbeFailure,
                        None,
                        Utc::now(),
                    )
                    .await?;
                }
                tx.commit().await?;
                return Err(LifecycleError::HeadroomProbeFailed(error.to_string()));
            }
        };
        let reserve = effective_reserve_bytes(
            snapshot,
            self.config.headroom_reserve_fraction,
            self.guard.reserve_bytes,
        );
        if snapshot.free_bytes < reserve {
            if current.reason != Some(PauseReason::Headroom) {
                self.persist_pause(
                    &mut tx,
                    &current,
                    PauseReason::Headroom,
                    None,
                    Utc::now(),
                )
                .await?;
            }
            tx.commit().await?;
            return Err(LifecycleError::HeadroomBelowReserve {
                free_bytes: snapshot.free_bytes,
                required_bytes: reserve,
            });
        }
        self.persist_resume(&mut tx, &current, None).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Schedule and return both claimed tasks and the preparation report
    /// (swept orphan blocks / enqueued compaction jobs).
    pub async fn schedule_with_report(
        &self,
        now: DateTime<Utc>,
        budget: ScheduleBudget,
    ) -> Result<(Vec<CompactionTask>, CompactionRunReport), LifecycleError> {
        if budget.max_tasks == 0 || budget.max_tasks > MAX_SCHEDULE_BUDGET {
            return Err(LifecycleError::InvalidConfig(format!(
                "schedule budget max_tasks must be between 1 and {MAX_SCHEDULE_BUDGET}"
            )));
        }
        let max_tasks = budget
            .max_tasks
            .min(self.config.max_jobs_per_run as usize)
            .min(MAX_SCHEDULE_BUDGET);

        // Pause/headroom gate under the scheduler advisory lock.
        let mut tx = self.pool.begin().await?;
        lock_scheduler(&mut tx).await?;
        let mut state = read_pause_record(&mut tx, self.config.paused).await?;
        if state.paused {
            match state.reason.unwrap_or(PauseReason::Operator) {
                PauseReason::Operator => {
                    tx.commit().await?;
                    return Ok((Vec::new(), CompactionRunReport::default()));
                }
                _ => match headroom(&self.config.headroom_path) {
                    Err(error) => {
                        if state.reason != Some(PauseReason::ProbeFailure) {
                            state = self
                                .persist_pause(
                                    &mut tx,
                                    &state,
                                    PauseReason::ProbeFailure,
                                    None,
                                    now,
                                )
                                .await?;
                        }
                        let _ = state;
                        tx.commit().await?;
                        return Err(LifecycleError::HeadroomProbeFailed(error.to_string()));
                    }
                    Ok(snapshot) => {
                        let reserve = effective_reserve_bytes(
                            snapshot,
                            self.config.headroom_reserve_fraction,
                            self.guard.reserve_bytes,
                        );
                        if snapshot.free_bytes < reserve {
                            if state.reason != Some(PauseReason::Headroom) {
                                state = self
                                    .persist_pause(
                                        &mut tx,
                                        &state,
                                        PauseReason::Headroom,
                                        None,
                                        now,
                                    )
                                    .await?;
                            }
                            let _ = state;
                            tx.commit().await?;
                            return Err(LifecycleError::HeadroomBelowReserve {
                                free_bytes: snapshot.free_bytes,
                                required_bytes: reserve,
                            });
                        }
                        self.persist_resume(&mut tx, &state, None).await?;
                        state = PauseRecord::default();
                    }
                },
            }
        }
        let snapshot = match headroom(&self.config.headroom_path) {
            Ok(snapshot) => snapshot,
            Err(error) => {
                self.persist_pause(
                    &mut tx,
                    &state,
                    PauseReason::ProbeFailure,
                    None,
                    now,
                )
                .await?;
                tx.commit().await?;
                return Err(LifecycleError::HeadroomProbeFailed(error.to_string()));
            }
        };
        let reserve = effective_reserve_bytes(
            snapshot,
            self.config.headroom_reserve_fraction,
            self.guard.reserve_bytes,
        );
        if snapshot.free_bytes < reserve {
            self.persist_pause(&mut tx, &state, PauseReason::Headroom, None, now)
                .await?;
            tx.commit().await?;
            return Err(LifecycleError::HeadroomBelowReserve {
                free_bytes: snapshot.free_bytes,
                required_bytes: reserve,
            });
        }
        tx.commit().await?;

        let compactor = Compactor::new(self.pool.clone(), self.config.clone())?;
        let prepare_budget = CompactionBudget::new(max_tasks as u32)?;
        let mut report = compactor.prepare_jobs(prepare_budget).await?;

        // Claim transaction: serialize with pause and with legacy Compactor
        // claims, reclaim expired leases and bridge fair candidates into
        // DUR-001 task rows.
        let mut tx = self.pool.begin().await?;
        lock_scheduler(&mut tx).await?;
        let state = read_pause_record(&mut tx, self.config.paused).await?;
        if state.paused {
            tx.commit().await?;
            return match state.reason.unwrap_or(PauseReason::Operator) {
                PauseReason::Operator => Ok((Vec::new(), report)),
                reason => Err(LifecycleError::Paused(reason)),
            };
        }
        let snapshot = match headroom(&self.config.headroom_path) {
            Ok(snapshot) => snapshot,
            Err(error) => {
                self.persist_pause(
                    &mut tx,
                    &state,
                    PauseReason::ProbeFailure,
                    None,
                    now,
                )
                .await?;
                tx.commit().await?;
                return Err(LifecycleError::HeadroomProbeFailed(error.to_string()));
            }
        };
        let reserve = effective_reserve_bytes(
            snapshot,
            self.config.headroom_reserve_fraction,
            self.guard.reserve_bytes,
        );
        if snapshot.free_bytes < reserve {
            self.persist_pause(&mut tx, &state, PauseReason::Headroom, None, now)
                .await?;
            tx.commit().await?;
            return Err(LifecycleError::HeadroomBelowReserve {
                free_bytes: snapshot.free_bytes,
                required_bytes: reserve,
            });
        }
        lock_claims(&mut tx).await?;
        compactor.reap_expired_jobs_in_tx(&mut tx).await?;
        let _ = self
            .tasks
            .reclaim_expired(&mut tx, COMPACTION_TASK_KIND, MAX_BATCH_SIZE)
            .await?;
        cancel_ineligible_pending_tasks(&mut tx).await?;

        let active = compactor
            .active_job_count_in_tx(&mut tx)
            .await?
            .max(0) as usize;
        let slots = self.rate_limiter.concurrency_slots(active).min(max_tasks);
        if slots == 0 {
            tx.commit().await?;
            return Ok((Vec::new(), report));
        }

        let pending = load_pending_tasks(&mut tx).await?;
        let live_claimed = load_live_claimed_jobs(&mut tx).await?;
        let candidate_limit = (max_tasks.saturating_mul(8)).clamp(32, 256) as i64;
        let candidates = load_candidates(
            &mut tx,
            candidate_limit,
            self.config.max_blocks_per_task,
            self.config.max_merge_bytes as u64,
            &pending,
            &live_claimed,
        )
        .await?;
        let ordered = fair_round_robin_order(candidates, |candidate| {
            (
                candidate.window.window_start,
                candidate.window.window_end,
                candidate.level,
                candidate.kind.as_str(),
            )
        });

        let mut selected: Vec<SelectedCandidate> = Vec::new();
        for candidate in ordered {
            if selected.len() >= slots {
                break;
            }
            let provisional = provisional_task(&candidate);
            let peak = self.guard.estimated_peak(&provisional);
            let required = self.guard.required_bytes(
                snapshot,
                self.config.headroom_reserve_fraction,
                peak,
            );
            if snapshot.free_bytes < required {
                bump(&SCHEDULER_COUNTERS.deferred, 1);
                tracing::warn!(
                    job_id = %candidate.job_id,
                    free_bytes = snapshot.free_bytes,
                    required_bytes = required,
                    "compaction candidate skipped: insufficient headroom for estimated peak"
                );
                continue;
            }
            match self.rate_limiter.try_admit(
                now,
                candidate.estimated_bytes,
                candidate.estimated_blocks,
            ) {
                RateLimitDecision::Admitted => {}
                RateLimitDecision::BlocksPerTaskExceeded => {
                    bump(&SCHEDULER_COUNTERS.rate_limited, 1);
                    continue;
                }
                RateLimitDecision::BytesRateLimited => {
                    bump(&SCHEDULER_COUNTERS.rate_limited, 1);
                    continue;
                }
            }
            let priority = slots.saturating_sub(selected.len()).min(i16::MAX as usize) as i16;
            let task_id = match pending.get(&candidate.job_id) {
                Some(existing) => existing.id,
                None => {
                    let payload = json!({
                        "job_id": candidate.job_id.to_string(),
                        "kind": candidate.kind.as_str(),
                        "window_start": candidate.window.window_start,
                        "window_end": candidate.window.window_end,
                        "level": candidate.level,
                        "tenant_id": Value::Null,
                    });
                    // Pending rows for the job are reused above; a fresh unique
                    // key avoids colliding with terminal (cancelled/dead) rows.
                    let new_task = NewTask::new(COMPACTION_TASK_KIND, payload)
                        .dedupe_key(format!(
                            "job:{}:{}:{}",
                            candidate.job_id,
                            candidate.attempt,
                            Uuid::now_v7()
                        ))
                        .max_attempts(self.config.max_attempts)
                        .priority(priority);
                    let outcome = self.tasks.enqueue(&mut tx, new_task).await?;
                    outcome.id()
                }
            };
            selected.push(SelectedCandidate {
                candidate,
                task_id,
                priority,
            });
        }

        if selected.is_empty() {
            tx.commit().await?;
            return Ok((Vec::new(), report));
        }
        set_selected_priorities(&mut tx, &selected).await?;
        let claimed_tasks = self
            .tasks
            .claim(
                &mut tx,
                COMPACTION_TASK_KIND,
                self.config
                    .lease_ttl
                    .to_std()
                    .map_err(|_| LifecycleError::InvalidConfig("lease_ttl out of range".into()))?,
                selected.len(),
            )
            .await?;

        let mut tasks = Vec::with_capacity(claimed_tasks.len());
        let mut admitted_bytes: u64 = 0;
        for claimed in claimed_tasks {
            let job_id = job_id_from_claimed(&claimed)?;
            let Some(selected_candidate) = selected
                .iter()
                .find(|item| item.candidate.job_id == job_id)
            else {
                return Err(LifecycleError::Unavailable(format!(
                    "claimed compaction task for unexpected job {job_id}"
                )));
            };
            let compaction_lease = compactor.activate_job_in_tx(&mut tx, job_id).await?;
            let candidate = &selected_candidate.candidate;
            admitted_bytes = admitted_bytes.saturating_add(candidate.estimated_bytes);
            record_fairness(format!(
                "level={}:kind={}:window={}:{}",
                candidate.level,
                candidate.kind.as_str(),
                candidate.window.window_start.timestamp(),
                candidate.window.window_end.timestamp()
            ));
            tasks.push(CompactionTask {
                task_id: claimed.lease.task_id,
                job_id,
                kind: compaction_lease.kind,
                window: compaction_lease.window,
                level: compaction_lease.level,
                lease: claimed.lease,
                compaction_lease,
                estimated_bytes: candidate.estimated_bytes,
                estimated_blocks: candidate.estimated_blocks,
                priority: claimed.priority,
            });
        }
        let count = tasks.len() as u64;
        report.claimed = count;
        bump(&SCHEDULER_COUNTERS.scheduled, count);
        bump(&SCHEDULER_COUNTERS.claimed, count);
        bump(&SCHEDULER_COUNTERS.bytes_admitted, admitted_bytes);
        tx.commit().await?;
        Ok((tasks, report))
    }

    async fn current_pause_record(&self) -> Result<PauseRecord, LifecycleError> {
        let mut conn = self.pool.acquire().await?;
        read_pause_record(&mut conn, self.config.paused).await
    }

    /// Execute one claimed task through the fenced STO-003/STO-006 sealer and
    /// settle its DUR-001 task row (complete / release / fail).
    pub async fn execute_task(&self, task: &CompactionTask) -> Result<SealOutcome, LifecycleError> {
        let pause = self.current_pause_record().await?;
        if pause.paused {
            let reason = pause.reason.unwrap_or(PauseReason::Operator);
            self.release_unstarted_task(task, "compaction.scheduler_paused")
                .await?;
            bump(&SCHEDULER_COUNTERS.deferred, 1);
            return Err(LifecycleError::Paused(reason));
        }

        let snapshot = match headroom(&self.config.headroom_path) {
            Ok(snapshot) => snapshot,
            Err(error) => {
                self.pause_with_actor(PauseReason::ProbeFailure, None)
                    .await?;
                self.release_unstarted_task(task, HEADROOM_ERROR_CODE)
                    .await?;
                bump(&SCHEDULER_COUNTERS.deferred, 1);
                return Err(LifecycleError::HeadroomProbeFailed(error.to_string()));
            }
        };
        let peak = self.guard.estimated_peak(task);
        let reserve = effective_reserve_bytes(
            snapshot,
            self.config.headroom_reserve_fraction,
            self.guard.reserve_bytes,
        );
        if snapshot.free_bytes < reserve.saturating_add(peak) {
            self.release_unstarted_task(task, HEADROOM_ERROR_CODE)
                .await?;
            bump(&SCHEDULER_COUNTERS.deferred, 1);
            tracing::warn!(
                job_id = %task.job_id,
                free_bytes = snapshot.free_bytes,
                peak_extra_bytes = peak,
                required_bytes = reserve.saturating_add(peak),
                "compaction task deferred for headroom; pausing scheduler"
            );
            self.pause_with_actor(PauseReason::Headroom, None).await?;
            return Ok(SealOutcome::Deferred {
                job_id: task.job_id,
                window: task.window,
                reason: "headroom".to_string(),
                free_bytes: snapshot.free_bytes,
                usable_bytes: snapshot.usable_bytes,
                peak_extra_bytes: peak,
                reserve_bytes: reserve,
            });
        }

        let _permit = match self.rate_limiter.acquire_slot().await {
            Ok(permit) => permit,
            Err(error) => {
                self.release_unstarted_task(task, "compaction.scheduler_unavailable")
                    .await?;
                return Err(error);
            }
        };
        // Re-check after waiting for a concurrency slot so a pause committed
        // in the meantime prevents a fresh task from starting.
        let pause = self.current_pause_record().await?;
        if pause.paused {
            let reason = pause.reason.unwrap_or(PauseReason::Operator);
            self.release_unstarted_task(task, "compaction.scheduler_paused")
                .await?;
            bump(&SCHEDULER_COUNTERS.deferred, 1);
            return Err(LifecycleError::Paused(reason));
        }
        let sealer = Sealer::new(self.pool.clone(), self.config.clone())?;
        let outcome = match task.kind {
            CompactionJobKind::Seal => {
                sealer
                    .seal_window(task.window, &task.compaction_lease)
                    .await
            }
            CompactionJobKind::Reseal => {
                sealer
                    .reseal_window(task.window, &task.compaction_lease)
                    .await
            }
            CompactionJobKind::Merge | CompactionJobKind::Level => {
                sealer.merge_job(&task.compaction_lease).await
            }
        };
        match outcome {
            Ok(outcome @ SealOutcome::Deferred { .. }) => {
                let defer_seconds =
                    self.config.defer_delay.num_milliseconds().max(0) as f64 / 1000.0;
                self.release_task(task, HEADROOM_ERROR_CODE, defer_seconds)
                    .await?;
                bump(&SCHEDULER_COUNTERS.deferred, 1);
                if let SealOutcome::Deferred {
                    reason,
                    free_bytes,
                    peak_extra_bytes,
                    ..
                } = &outcome
                {
                    if reason == "headroom" {
                        tracing::warn!(
                            job_id = %task.job_id,
                            free_bytes,
                            peak_extra_bytes,
                            "compaction deferred for headroom; pausing scheduler"
                        );
                        self.pause_with_actor(PauseReason::Headroom, None)
                            .await?;
                    }
                }
                Ok(outcome)
            }
            Ok(outcome) => {
                let mut conn = self.pool.acquire().await?;
                self.tasks
                    .complete(&mut conn, &task.lease, Completion::done())
                    .await
                    .map_err(map_runtime_error)?;
                bump(&SCHEDULER_COUNTERS.completed, 1);
                Ok(outcome)
            }
            Err(error) => {
                let permanent = error.code() == MANIFEST_FULL_CODE
                    || matches!(error, CompactionError::Corrupt { .. });
                let failure = if permanent {
                    Failure::permanent(error.code())
                } else {
                    Failure::transient(error.code())
                };
                let mut conn = self.pool.acquire().await?;
                self.tasks
                    .fail(&mut conn, &task.lease, failure)
                    .await
                    .map_err(map_runtime_error)?;
                bump(&SCHEDULER_COUNTERS.failed, 1);
                Err(LifecycleError::Compaction(error))
            }
        }
    }

    /// Release a claimed task before the sealer ran: reset the task row, the
    /// fenced `ops.compaction_jobs` claim and the seal/reseal window state.
    async fn release_unstarted_task(
        &self,
        task: &CompactionTask,
        error: &str,
    ) -> Result<(), LifecycleError> {
        let defer_seconds = self.config.defer_delay.num_milliseconds().max(0) as f64 / 1000.0;
        let mut tx = self.pool.begin().await?;
        let updated_task = sqlx::query(
            "UPDATE ops.tasks \
                SET status = 'pending', lease_id = NULL, lease_until = NULL, \
                    attempts = GREATEST(attempts - 1, 0), \
                    due_at = now() + make_interval(secs => $4), \
                    last_error = $5, updated_at = now() \
              WHERE id = $1 AND lease_id = $2 AND fencing_token = $3 AND status = 'claimed'",
        )
        .bind(task.lease.task_id)
        .bind(task.lease.lease_id)
        .bind(task.lease.fencing_token)
        .bind(defer_seconds)
        .bind(error)
        .execute(&mut *tx)
        .await?;
        if updated_task.rows_affected() != 1 {
            return Err(LifecycleError::StaleLease);
        }
        let updated_job = sqlx::query(
            "UPDATE ops.compaction_jobs \
                SET status = 'pending', lease_id = NULL, lease_until = NULL, \
                    attempt = GREATEST(attempt - 1, 0), \
                    due_at = clock_timestamp() + make_interval(secs => $2), \
                    last_error = $3, updated_at = clock_timestamp() \
              WHERE job_id = $1 AND fencing_token = $4 AND lease_id = $5 \
                AND status IN ('claimed', 'building', 'verified', \
                               'manifest_committed', 'cleanup_pending')",
        )
        .bind(task.job_id)
        .bind(defer_seconds)
        .bind(error)
        .bind(task.compaction_lease.fencing_token)
        .bind(task.compaction_lease.lease_id)
        .execute(&mut *tx)
        .await?;
        if updated_job.rows_affected() != 1 {
            return Err(LifecycleError::StaleLease);
        }
        match task.kind {
            CompactionJobKind::Seal => {
                sqlx::query(
                    "UPDATE events.compaction_windows \
                        SET state = 'sealable', updated_at = clock_timestamp() \
                      WHERE window_start = $1 AND window_end = $2 AND tenant_id IS NULL \
                        AND fencing_token = $3 AND state = 'sealing'",
                )
                .bind(task.window.window_start)
                .bind(task.window.window_end)
                .bind(task.compaction_lease.fencing_token)
                .execute(&mut *tx)
                .await?;
            }
            CompactionJobKind::Reseal => {
                sqlx::query(
                    "UPDATE events.compaction_windows \
                        SET state = 'sealed', updated_at = clock_timestamp() \
                      WHERE window_start = $1 AND window_end = $2 AND tenant_id IS NULL \
                        AND fencing_token = $3 AND state = 'resealing'",
                )
                .bind(task.window.window_start)
                .bind(task.window.window_end)
                .bind(task.compaction_lease.fencing_token)
                .execute(&mut *tx)
                .await?;
            }
            CompactionJobKind::Merge | CompactionJobKind::Level => {}
        }
        tx.commit().await?;
        Ok(())
    }

    async fn release_task(
        &self,
        task: &CompactionTask,
        error: &str,
        defer_seconds: f64,
    ) -> Result<(), LifecycleError> {
        let mut conn = self.pool.acquire().await?;
        let updated = sqlx::query(
            "UPDATE ops.tasks \
                SET status = 'pending', lease_id = NULL, lease_until = NULL, \
                    attempts = GREATEST(attempts - 1, 0), \
                    due_at = now() + make_interval(secs => $4), \
                    last_error = $5, updated_at = now() \
              WHERE id = $1 AND lease_id = $2 AND fencing_token = $3 AND status = 'claimed'",
        )
        .bind(task.lease.task_id)
        .bind(task.lease.lease_id)
        .bind(task.lease.fencing_token)
        .bind(defer_seconds)
        .bind(error)
        .execute(&mut *conn)
        .await?;
        if updated.rows_affected() != 1 {
            return Err(LifecycleError::StaleLease);
        }
        Ok(())
    }

    /// Scheduler snapshot for operator status and Prometheus metrics.
    pub async fn status(&self) -> Result<SchedulerStatus, LifecycleError> {
        let mut conn = self.pool.acquire().await?;
        let state = read_pause_record(&mut conn, self.config.paused).await?;
        let (active_jobs, pending_jobs, dead_jobs): (i64, i64, i64) = sqlx::query_as(
            "SELECT count(*) FILTER (WHERE j.status IN ('claimed', 'building', 'verified', \
                                                          'manifest_committed', 'cleanup_pending'))::bigint, \
                    count(*) FILTER (WHERE j.status IN ('pending', 'failed'))::bigint, \
                    count(*) FILTER (WHERE j.status = 'dead')::bigint \
               FROM ops.compaction_jobs j WHERE j.tenant_id IS NULL",
        )
        .fetch_one(&mut *conn)
        .await?;
        let (tasks_pending, tasks_claimed): (i64, i64) = sqlx::query_as(
            "SELECT count(*) FILTER (WHERE status = 'pending')::bigint, \
                    count(*) FILTER (WHERE status = 'claimed')::bigint \
               FROM ops.tasks WHERE kind = $1",
        )
        .bind(COMPACTION_TASK_KIND)
        .fetch_one(&mut *conn)
        .await?;
        let snapshot = headroom(&self.config.headroom_path).ok();
        let (free_bytes, usable_bytes, effective_reserve) = match snapshot {
            Some(snapshot) => (
                Some(snapshot.free_bytes),
                Some(snapshot.usable_bytes),
                effective_reserve_bytes(
                    snapshot,
                    self.config.headroom_reserve_fraction,
                    self.guard.reserve_bytes,
                ),
            ),
            None => (None, None, self.guard.reserve_bytes),
        };
        let pause_duration_seconds = match (state.paused, state.paused_at) {
            (true, Some(paused_at)) => {
                let millis = (Utc::now() - paused_at).num_milliseconds().max(0);
                millis as f64 / 1000.0
            }
            _ => 0.0,
        };
        Ok(SchedulerStatus {
            paused: state.paused,
            reason: state.reason,
            paused_at: state.paused_at,
            paused_by: state.actor,
            pause_duration_seconds,
            active_jobs,
            pending_jobs,
            dead_jobs,
            tasks_pending,
            tasks_claimed,
            free_bytes,
            usable_bytes,
            headroom_reserve_bytes: self.guard.reserve_bytes,
            effective_reserve_bytes: effective_reserve,
            max_concurrent_jobs: self.config.max_concurrent_jobs,
            max_bytes_per_sec: self.config.max_bytes_per_sec,
            max_blocks_per_task: self.config.max_blocks_per_task,
            rate_limiter_available_bytes: self.rate_limiter.available_bytes(Utc::now()),
            metrics: scheduler_metrics(),
            fairness: scheduler_fairness_counts(),
        })
    }
}

impl CompactionScheduler for PgCompactionScheduler {
    async fn schedule(
        &self,
        now: DateTime<Utc>,
        budget: ScheduleBudget,
    ) -> Result<Vec<CompactionTask>, LifecycleError> {
        let (tasks, _) = self.schedule_with_report(now, budget).await?;
        Ok(tasks)
    }

    async fn pause(&self, reason: PauseReason) -> Result<(), LifecycleError> {
        self.pause_with_actor(reason, None).await
    }

    async fn resume(&self, operator: Option<ActorId>) -> Result<(), LifecycleError> {
        self.resume_with_actor(operator).await
    }
}

fn map_runtime_error(error: RuntimeError) -> LifecycleError {
    match error {
        RuntimeError::StaleLease { .. } => LifecycleError::StaleLease,
        other => LifecycleError::Runtime(other),
    }
}

fn job_id_from_claimed(claimed: &ClaimedTask) -> Result<Uuid, LifecycleError> {
    claimed
        .payload
        .get("job_id")
        .and_then(Value::as_str)
        .and_then(|raw| Uuid::parse_str(raw).ok())
        .ok_or_else(|| {
            LifecycleError::Unavailable("compaction task payload has no job_id".to_string())
        })
}

async fn cancel_ineligible_pending_tasks(
    conn: &mut PgConnection,
) -> Result<(), LifecycleError> {
    sqlx::query(
        "UPDATE ops.tasks t \
            SET status = 'cancelled', last_error = 'job_not_eligible', updated_at = now() \
          WHERE t.kind = $1 AND t.status = 'pending' \
            AND t.payload->>'job_id' ~ '^[0-9a-fA-F-]{36}$' \
            AND NOT EXISTS ( \
                SELECT 1 FROM ops.compaction_jobs j \
                 WHERE j.job_id = (t.payload->>'job_id')::uuid \
                   AND j.tenant_id IS NULL \
                   AND ( \
                       j.status IN ('pending', 'failed') \
                       OR (j.status IN ('claimed', 'building', 'verified', \
                                        'manifest_committed', 'cleanup_pending') \
                           AND j.attempt < j.max_attempts) \
                       OR (j.status = 'dead' \
                           AND j.output_block_id IS NOT NULL \
                           AND j.result->>'terminal' IS DISTINCT FROM 'corrupt') \
                   ) \
            )",
    )
    .bind(COMPACTION_TASK_KIND)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

async fn load_pending_tasks(
    conn: &mut PgConnection,
) -> Result<HashMap<Uuid, PendingTaskInfo>, LifecycleError> {
    let rows = sqlx::query(
        "SELECT id, payload->>'job_id' AS job_id, (due_at <= now()) AS due \
           FROM ops.tasks \
          WHERE kind = $1 AND status = 'pending' \
          ORDER BY priority DESC, due_at, id \
          LIMIT $2",
    )
    .bind(COMPACTION_TASK_KIND)
    .bind(MAX_BATCH_SIZE as i64)
    .fetch_all(&mut *conn)
    .await?;
    let mut map = HashMap::new();
    for row in rows {
        let id: i64 = row.try_get("id")?;
        let job_id: Option<String> = row.try_get("job_id")?;
        let due: bool = row.try_get("due")?;
        if let Some(job_id) = job_id.and_then(|raw| Uuid::parse_str(&raw).ok()) {
            map.insert(job_id, PendingTaskInfo { id, due });
        }
    }
    Ok(map)
}

async fn load_live_claimed_jobs(
    conn: &mut PgConnection,
) -> Result<HashSet<Uuid>, LifecycleError> {
    let rows = sqlx::query(
        "SELECT payload->>'job_id' AS job_id \
           FROM ops.tasks \
          WHERE kind = $1 AND status = 'claimed' AND lease_until > now() \
          LIMIT $2",
    )
    .bind(COMPACTION_TASK_KIND)
    .bind(MAX_BATCH_SIZE as i64)
    .fetch_all(&mut *conn)
    .await?;
    let mut set = HashSet::new();
    for row in rows {
        let job_id: Option<String> = row.try_get("job_id")?;
        if let Some(job_id) = job_id.and_then(|raw| Uuid::parse_str(&raw).ok()) {
            set.insert(job_id);
        }
    }
    Ok(set)
}

async fn load_candidates(
    conn: &mut PgConnection,
    limit: i64,
    max_blocks_per_task: usize,
    seal_fallback_bytes: u64,
    pending: &HashMap<Uuid, PendingTaskInfo>,
    live_claimed: &HashSet<Uuid>,
) -> Result<Vec<Candidate>, LifecycleError> {
    let rows = sqlx::query(
        "SELECT j.job_id, j.kind, j.window_start, j.window_end, j.level, \
                j.source_block_ids, j.attempt, \
                COALESCE((SELECT SUM(GREATEST(b.uncompressed_bytes, 0)) \
                            FROM events.event_blocks b \
                           WHERE b.block_id = ANY(j.source_block_ids)), 0)::bigint AS source_bytes \
           FROM ops.compaction_jobs j \
          WHERE j.tenant_id IS NULL \
            AND ( \
                (j.status IN ('pending', 'failed') AND j.due_at <= clock_timestamp()) \
                OR (j.status IN ('claimed', 'building', 'verified', \
                                 'manifest_committed', 'cleanup_pending') \
                    AND j.lease_until <= clock_timestamp() \
                    AND j.attempt < j.max_attempts) \
                OR (j.status = 'dead' AND j.due_at <= clock_timestamp() \
                    AND j.output_block_id IS NOT NULL \
                    AND j.result->>'terminal' IS DISTINCT FROM 'corrupt') \
            ) \
          ORDER BY CASE WHEN j.status IN ('claimed', 'building', 'verified', \
                                          'manifest_committed', 'cleanup_pending') \
                        THEN 0 ELSE 1 END, \
                   j.due_at ASC, j.job_id ASC \
          LIMIT $1",
    )
    .bind(limit)
    .fetch_all(&mut *conn)
    .await?;
    let mut candidates = Vec::new();
    for row in rows {
        let job_id: Uuid = row.try_get("job_id")?;
        if live_claimed.contains(&job_id) {
            continue;
        }
        if let Some(existing) = pending.get(&job_id) {
            if !existing.due {
                continue;
            }
        }
        let kind_text: String = row.try_get("kind")?;
        let Some(kind) = CompactionJobKind::parse(&kind_text) else {
            continue;
        };
        let window = CompactionWindow {
            window_start: row.try_get("window_start")?,
            window_end: row.try_get("window_end")?,
        };
        let level: i16 = row.try_get("level")?;
        let attempt: i32 = row.try_get("attempt")?;
        let source_block_ids: Vec<Uuid> = row.try_get("source_block_ids")?;
        let source_bytes: i64 = row.try_get("source_bytes")?;
        let blocks = source_block_ids.len();
        if blocks > max_blocks_per_task {
            bump(&SCHEDULER_COUNTERS.rate_limited, 1);
            continue;
        }
        let estimated_blocks = blocks.max(1) as u32;
        let estimated_bytes = if source_bytes > 0 {
            (source_bytes as u64).saturating_mul(2)
        } else {
            seal_fallback_bytes.max(1)
        };
        candidates.push(Candidate {
            job_id,
            kind,
            window,
            level,
            attempt,
            estimated_bytes,
            estimated_blocks,
        });
    }
    Ok(candidates)
}

async fn set_selected_priorities(
    conn: &mut PgConnection,
    selected: &[SelectedCandidate],
) -> Result<(), LifecycleError> {
    sqlx::query(
        "UPDATE ops.tasks SET priority = 0, updated_at = now() \
          WHERE kind = $1 AND status = 'pending'",
    )
    .bind(COMPACTION_TASK_KIND)
    .execute(&mut *conn)
    .await?;
    let ids: Vec<i64> = selected.iter().map(|item| item.task_id).collect();
    let priorities: Vec<i32> = selected
        .iter()
        .map(|item| i32::from(item.priority))
        .collect();
    sqlx::query(
        "UPDATE ops.tasks t \
            SET priority = v.priority::smallint, updated_at = now() \
           FROM unnest($2::bigint[], $3::integer[]) AS v(id, priority) \
          WHERE t.id = v.id AND t.kind = $1 AND t.status = 'pending'",
    )
    .bind(COMPACTION_TASK_KIND)
    .bind(&ids)
    .bind(&priorities)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use crate::compaction::Headroom;
    use chrono::TimeZone;

    #[test]
    fn token_bucket_refills_and_limits() {
        let start = Utc.with_ymd_and_hms(2027, 1, 1, 0, 0, 0).unwrap();
        let mut bucket = TokenBucket::new(100, 250, start).unwrap();
        assert!(bucket.try_acquire(200, start));
        assert!(!bucket.try_acquire(100, start));
        assert_eq!(bucket.available(start), 50);
        let later = start + chrono::Duration::seconds(2);
        assert_eq!(bucket.available(later), 250);
        assert!(bucket.try_acquire(250, later));
        assert!(!bucket.try_acquire(1, later));
    }

    #[test]
    fn fair_round_robin_interleaves_buckets() {
        let items = vec![(0, "a1"), (0, "a2"), (1, "b1"), (1, "b2"), (2, "c1")];
        let ordered = fair_round_robin_order(items, |item| item.0);
        let labels: Vec<&str> = ordered.into_iter().map(|item| item.1).collect();
        assert_eq!(labels, vec!["a1", "b1", "c1", "a2", "b2"]);
    }

    #[test]
    fn rate_limiter_rejects_invalid_and_oversized_blocks() {
        let mut config = CompactionConfig {
            max_blocks_per_task: 2,
            ..CompactionConfig::default()
        };
        let limiter = CompactionRateLimiter::new(&config).unwrap();
        let now = Utc::now();
        assert_eq!(
            limiter.try_admit(now, 10, 3),
            RateLimitDecision::BlocksPerTaskExceeded
        );
        assert_eq!(
            limiter.try_admit(now, 10, 2),
            RateLimitDecision::Admitted
        );
        config.max_bytes_per_sec = 0;
        assert!(matches!(
            CompactionRateLimiter::new(&config),
            Err(LifecycleError::InvalidConfig(_))
        ));
    }

    #[test]
    fn headroom_guard_uses_larger_of_floor_and_fraction() {
        let guard = HeadroomGuard {
            reserve_bytes: 100,
            estimated_peak_bytes: default_estimated_peak_bytes,
        };
        let snapshot = Headroom {
            free_bytes: 500,
            usable_bytes: 1000,
        };
        assert_eq!(guard.required_bytes(snapshot, 0.1, 20), 120);
        assert_eq!(guard.required_bytes(snapshot, 0.25, 20), 270);
        assert!(guard.has_capacity(snapshot, 0.25, 250));
        assert!(!guard.has_capacity(snapshot, 0.25, 251));
    }

    #[test]
    fn pause_reason_parses_and_displays() {
        assert_eq!(
            PauseReason::parse("probe-failure"),
            Some(PauseReason::ProbeFailure)
        );
        assert_eq!(PauseReason::parse("OPERATOR"), Some(PauseReason::Operator));
        assert_eq!(PauseReason::parse("nope"), None);
        assert_eq!(PauseReason::Headroom.to_string(), "headroom");
    }
}
