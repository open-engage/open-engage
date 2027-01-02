//! In-process weighted fair scheduler and heavy-work admission (RES-002).
//!
//! Deployment-scoped default: one tenant, so fairness is trivial. Callers can
//! pass an explicit tenant key; smooth weighted round-robin across tenants
//! with eligible waiters, per-tenant and global concurrency caps, and a
//! bounded wait queue decide who runs heavy work (`analytics`, `import`,
//! `compaction`). Tenant keys are never emitted in metrics.
//!
//! The scheduler is process-local: multi-process admission across separate
//! processes still relies on their per-process pools and budgets.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use tokio::sync::oneshot;

use crate::backpressure::{Backpressure, Signal};
use crate::resources::{DurationHistogram, DurationHistogramSnapshot};

pub const MAX_CLASS_CONCURRENT: usize = 10_000;
pub const MAX_TENANT_WEIGHT: u32 = 1_000;
pub const MAX_TENANT_ID_CHARS: usize = 128;
pub const MAX_MAX_WAITING: usize = 1_000_000;
pub const MAX_RETRY_AFTER_MS: u64 = 86_400_000;

const WORK_CLASS_NAMES: [&str; 3] = ["analytics", "import", "compaction"];
const DEFER_REASON_NAMES: [&str; 3] = ["queue_full", "busy", "wait_timeout"];

/// Heavy work classes admitted by the scheduler.
#[repr(usize)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum WorkClass {
    Analytics = 0,
    Import = 1,
    Compaction = 2,
}

impl WorkClass {
    pub const ALL: [WorkClass; 3] = [
        WorkClass::Analytics,
        WorkClass::Import,
        WorkClass::Compaction,
    ];

    pub const fn as_str(self) -> &'static str {
        WORK_CLASS_NAMES[self as usize]
    }
}

impl std::fmt::Display for WorkClass {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str((*self).as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, thiserror::Error)]
pub enum SchedulerConfigError {
    #[error("{class} max_concurrent must be between 1 and {MAX_CLASS_CONCURRENT}")]
    InvalidMaxConcurrent { class: &'static str },
    #[error("{class} max_tenant_concurrent must be between 1 and {MAX_CLASS_CONCURRENT}")]
    InvalidTenantConcurrent { class: &'static str },
    #[error("{class} max_tenant_concurrent ({tenant}) must not exceed max_concurrent ({global})")]
    TenantExceedsGlobal {
        class: &'static str,
        tenant: usize,
        global: usize,
    },
    #[error("default tenant weight must be between 1 and {MAX_TENANT_WEIGHT}")]
    InvalidDefaultWeight,
    #[error("tenant weight must be between 1 and {MAX_TENANT_WEIGHT}")]
    InvalidTenantWeight,
    #[error(
        "tenant id must be non-empty and at most {MAX_TENANT_ID_CHARS} non-whitespace characters"
    )]
    InvalidTenantId,
    #[error("max_waiting must not exceed {MAX_MAX_WAITING}")]
    MaxWaitingTooLarge,
    #[error("retry_after must be between 1ms and {MAX_RETRY_AFTER_MS}ms")]
    InvalidRetryAfter,
}

/// Opaque tenant key used only for scheduling; never logged or labelled.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TenantId(Arc<str>);

impl TenantId {
    pub fn new(raw: impl AsRef<str>) -> std::result::Result<Self, SchedulerConfigError> {
        let raw = raw.as_ref().trim();
        let valid = !raw.is_empty()
            && raw.chars().count() <= MAX_TENANT_ID_CHARS
            && !raw.chars().any(|c| c.is_control() || c.is_whitespace());
        if !valid {
            return Err(SchedulerConfigError::InvalidTenantId);
        }
        Ok(Self(Arc::from(raw)))
    }

    /// The single deployment-scoped tenant.
    pub fn default_tenant() -> Self {
        Self(Arc::from("default"))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClassLimit {
    pub max_concurrent: usize,
    pub max_tenant_concurrent: usize,
}

impl ClassLimit {
    pub const fn new(max_concurrent: usize, max_tenant_concurrent: usize) -> Self {
        Self {
            max_concurrent,
            max_tenant_concurrent,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchedulerConfig {
    pub enabled: bool,
    pub analytics: ClassLimit,
    pub import: ClassLimit,
    pub compaction: ClassLimit,
    pub default_tenant_weight: u32,
    pub tenant_weights: BTreeMap<String, u32>,
    pub max_waiting: usize,
    pub retry_after: Duration,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            analytics: ClassLimit::new(2, 2),
            import: ClassLimit::new(2, 2),
            compaction: ClassLimit::new(1, 1),
            default_tenant_weight: 1,
            tenant_weights: BTreeMap::new(),
            max_waiting: 256,
            retry_after: Duration::from_secs(1),
        }
    }
}

impl SchedulerConfig {
    pub fn limit(&self, class: WorkClass) -> ClassLimit {
        [self.analytics, self.import, self.compaction][class as usize]
    }

    pub fn tenant_weight(&self, tenant: &TenantId) -> u32 {
        self.tenant_weights
            .get(tenant.as_str())
            .copied()
            .unwrap_or(self.default_tenant_weight)
    }

    pub fn validate(&self) -> std::result::Result<(), SchedulerConfigError> {
        for class in WorkClass::ALL {
            let limit = self.limit(class);
            if limit.max_concurrent == 0 || limit.max_concurrent > MAX_CLASS_CONCURRENT {
                return Err(SchedulerConfigError::InvalidMaxConcurrent {
                    class: class.as_str(),
                });
            }
            if limit.max_tenant_concurrent == 0
                || limit.max_tenant_concurrent > MAX_CLASS_CONCURRENT
            {
                return Err(SchedulerConfigError::InvalidTenantConcurrent {
                    class: class.as_str(),
                });
            }
            if limit.max_tenant_concurrent > limit.max_concurrent {
                return Err(SchedulerConfigError::TenantExceedsGlobal {
                    class: class.as_str(),
                    tenant: limit.max_tenant_concurrent,
                    global: limit.max_concurrent,
                });
            }
        }
        if !(1..=MAX_TENANT_WEIGHT).contains(&self.default_tenant_weight) {
            return Err(SchedulerConfigError::InvalidDefaultWeight);
        }
        for (tenant, weight) in &self.tenant_weights {
            TenantId::new(tenant)?;
            if !(1..=MAX_TENANT_WEIGHT).contains(weight) {
                return Err(SchedulerConfigError::InvalidTenantWeight);
            }
        }
        if self.max_waiting > MAX_MAX_WAITING {
            return Err(SchedulerConfigError::MaxWaitingTooLarge);
        }
        if self.retry_after.is_zero()
            || self.retry_after > Duration::from_millis(MAX_RETRY_AFTER_MS)
        {
            return Err(SchedulerConfigError::InvalidRetryAfter);
        }
        Ok(())
    }
}

/// Work item to admit. `max_wait` bounds how long the caller waits when no
/// slot is immediately available; zero waits are rejected immediately.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Work {
    pub class: WorkClass,
    pub tenant: TenantId,
    pub max_wait: Duration,
}

impl Work {
    pub fn new(class: WorkClass, tenant: TenantId) -> Self {
        Self {
            class,
            tenant,
            max_wait: Duration::ZERO,
        }
    }

    pub fn default_tenant(class: WorkClass) -> Self {
        Self::new(class, TenantId::default_tenant())
    }

    pub fn with_max_wait(mut self, max_wait: Duration) -> Self {
        self.max_wait = max_wait;
        self
    }
}

#[repr(usize)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DeferReason {
    QueueFull = 0,
    Busy = 1,
    WaitTimeout = 2,
}

impl DeferReason {
    pub const fn as_str(self) -> &'static str {
        DEFER_REASON_NAMES[self as usize]
    }
}

const DEFER_REASONS: [DeferReason; 3] = [
    DeferReason::QueueFull,
    DeferReason::Busy,
    DeferReason::WaitTimeout,
];

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AdmissionError {
    #[error("{class} admission queue is full")]
    QueueFull { class: WorkClass },
    #[error("{class} work is at capacity")]
    Busy { class: WorkClass },
    #[error("timed out waiting for {class} admission")]
    TimedOut { class: WorkClass },
}

impl AdmissionError {
    pub const fn class(&self) -> WorkClass {
        match self {
            Self::QueueFull { class } | Self::Busy { class } | Self::TimedOut { class } => *class,
        }
    }

    pub const fn reason(&self) -> DeferReason {
        match self {
            Self::QueueFull { .. } => DeferReason::QueueFull,
            Self::Busy { .. } => DeferReason::Busy,
            Self::TimedOut { .. } => DeferReason::WaitTimeout,
        }
    }

    pub fn backpressure(&self, retry_after: Duration) -> Backpressure {
        Backpressure::new(Signal::Admission, retry_after)
    }
}

/// Held admission lease; dropping releases the slot and dispatches the next
/// eligible waiter.
pub struct AdmissionPermit {
    inner: Option<Arc<SchedulerInner>>,
    class: WorkClass,
    tenant: TenantId,
    active: bool,
}

impl AdmissionPermit {
    pub fn class(&self) -> WorkClass {
        self.class
    }

    fn deactivate(&mut self) {
        self.active = false;
        self.inner = None;
    }
}

impl Drop for AdmissionPermit {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let Some(inner) = self.inner.take() else {
            return;
        };
        let mut state = lock(&inner.state);
        release_counters_locked(&mut state, self.class, &self.tenant);
        inner.dispatch_locked(&mut state, self.class);
    }
}

impl std::fmt::Debug for AdmissionPermit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdmissionPermit")
            .field("class", &self.class)
            .field("active", &self.active)
            .finish_non_exhaustive()
    }
}

/// Cloneable metrics snapshot; deliberately carries no tenant labels.
#[derive(Debug, Clone, PartialEq)]
pub struct SchedulerMetrics {
    pub in_flight: Vec<(WorkClass, usize)>,
    pub waiting: Vec<(WorkClass, usize)>,
    pub deferred: Vec<(WorkClass, DeferReason, u64)>,
    pub fairness_wait: Vec<(WorkClass, DurationHistogramSnapshot)>,
}

#[derive(Clone)]
pub struct Scheduler {
    inner: Arc<SchedulerInner>,
}

impl Scheduler {
    pub fn new(config: SchedulerConfig) -> std::result::Result<Self, SchedulerConfigError> {
        config.validate()?;
        Ok(Self {
            inner: Arc::new(SchedulerInner {
                config,
                state: Mutex::new(State::default()),
            }),
        })
    }

    pub fn config(&self) -> &SchedulerConfig {
        &self.inner.config
    }

    pub fn retry_after(&self) -> Duration {
        self.inner.config.retry_after
    }

    /// Backpressure hint for callers that received an [`AdmissionError`].
    pub fn backpressure(&self) -> Backpressure {
        Backpressure::new(Signal::Admission, self.inner.config.retry_after)
    }

    pub async fn admit(&self, work: Work) -> std::result::Result<AdmissionPermit, AdmissionError> {
        if !self.inner.config.enabled {
            return Ok(AdmissionPermit {
                inner: None,
                class: work.class,
                tenant: work.tenant,
                active: false,
            });
        }
        let class = work.class;
        let class_idx = class as usize;
        let limit = self.inner.config.limit(class);

        let queued_id = {
            let mut state = lock(&self.inner.state);
            let granted = {
                let class_state = &mut state.classes[class_idx];
                if can_grant(class_state, limit, &work.tenant) {
                    reserve_counters_locked(class_state, &work.tenant);
                    true
                } else {
                    false
                }
            };
            if granted {
                return Ok(AdmissionPermit {
                    inner: Some(Arc::clone(&self.inner)),
                    class,
                    tenant: work.tenant,
                    active: true,
                });
            }
            if work.max_wait.is_zero() {
                state.deferred[class_idx][DeferReason::Busy as usize] += 1;
                return Err(AdmissionError::Busy { class });
            }
            if state.classes[class_idx].waiters.len() >= self.inner.config.max_waiting {
                state.deferred[class_idx][DeferReason::QueueFull as usize] += 1;
                return Err(AdmissionError::QueueFull { class });
            }
            let id = state.next_waiter_id;
            state.next_waiter_id = state.next_waiter_id.wrapping_add(1);
            let (sender, receiver) = oneshot::channel();
            state.classes[class_idx].waiters.push_back(Waiter {
                id,
                tenant: work.tenant,
                enqueued_at: Instant::now(),
                sender,
            });
            Some((id, receiver))
        };

        let Some((id, receiver)) = queued_id else {
            return Err(AdmissionError::Busy { class });
        };
        let mut guard = WaiterGuard {
            inner: &self.inner,
            class,
            id,
            armed: true,
        };
        {
            let mut state = lock(&self.inner.state);
            self.inner.dispatch_locked(&mut state, class);
        }
        match tokio::time::timeout(work.max_wait, receiver).await {
            Ok(Ok(permit)) => {
                guard.disarm();
                Ok(permit)
            }
            Ok(Err(_closed)) => {
                let mut state = lock(&self.inner.state);
                state.deferred[class_idx][DeferReason::Busy as usize] += 1;
                Err(AdmissionError::Busy { class })
            }
            Err(_elapsed) => {
                let mut state = lock(&self.inner.state);
                state.deferred[class_idx][DeferReason::WaitTimeout as usize] += 1;
                Err(AdmissionError::TimedOut { class })
            }
        }
    }

    pub fn metrics(&self) -> SchedulerMetrics {
        let state = lock(&self.inner.state);
        let mut in_flight = Vec::with_capacity(3);
        let mut waiting = Vec::with_capacity(3);
        let mut deferred = Vec::with_capacity(9);
        let mut fairness_wait = Vec::with_capacity(3);
        for class in WorkClass::ALL {
            let class_state = &state.classes[class as usize];
            in_flight.push((class, class_state.active));
            waiting.push((class, class_state.waiters.len()));
            fairness_wait.push((class, class_state.fairness_wait.snapshot()));
            for reason in DEFER_REASONS {
                deferred.push((
                    class,
                    reason,
                    state.deferred[class as usize][reason as usize],
                ));
            }
        }
        SchedulerMetrics {
            in_flight,
            waiting,
            deferred,
            fairness_wait,
        }
    }
}

impl std::fmt::Debug for Scheduler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Scheduler")
            .field("config", &self.inner.config)
            .finish_non_exhaustive()
    }
}

struct SchedulerInner {
    config: SchedulerConfig,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    classes: [ClassState; 3],
    deferred: [[u64; 3]; 3],
    next_waiter_id: u64,
}

#[derive(Default)]
struct ClassState {
    active: usize,
    active_by_tenant: BTreeMap<TenantId, usize>,
    weights: BTreeMap<TenantId, i64>,
    waiters: VecDeque<Waiter>,
    fairness_wait: DurationHistogram,
}

struct Waiter {
    id: u64,
    tenant: TenantId,
    enqueued_at: Instant,
    sender: oneshot::Sender<AdmissionPermit>,
}

struct Grant {
    sender: oneshot::Sender<AdmissionPermit>,
    tenant: TenantId,
    waited: Duration,
}

struct WaiterGuard<'a> {
    inner: &'a Arc<SchedulerInner>,
    class: WorkClass,
    id: u64,
    armed: bool,
}

impl WaiterGuard<'_> {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for WaiterGuard<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut state = lock(&self.inner.state);
        let class_state = &mut state.classes[self.class as usize];
        if let Some(position) = class_state.waiters.iter().position(|w| w.id == self.id) {
            class_state.waiters.remove(position);
        }
        prune_weights(class_state);
    }
}

impl SchedulerInner {
    fn dispatch_locked(self: &Arc<Self>, state: &mut State, class: WorkClass) {
        let class_idx = class as usize;
        let limit = self.config.limit(class);
        loop {
            let Some(grant) = select_next(&self.config, limit, &mut state.classes[class_idx])
            else {
                break;
            };
            let Grant {
                sender,
                tenant,
                waited,
            } = grant;
            let permit = AdmissionPermit {
                inner: Some(Arc::clone(self)),
                class,
                tenant: tenant.clone(),
                active: true,
            };
            match sender.send(permit) {
                Ok(()) => {
                    state.classes[class_idx].fairness_wait.observe(waited);
                }
                Err(mut permit) => {
                    release_counters_locked(state, class, &tenant);
                    permit.deactivate();
                    prune_weights(&mut state.classes[class_idx]);
                }
            }
        }
        prune_weights(&mut state.classes[class_idx]);
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    match mutex.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

fn can_grant(class_state: &ClassState, limit: ClassLimit, tenant: &TenantId) -> bool {
    let active_for_tenant = class_state
        .active_by_tenant
        .get(tenant)
        .copied()
        .unwrap_or(0);
    class_state.active < limit.max_concurrent && active_for_tenant < limit.max_tenant_concurrent
}

fn reserve_counters_locked(class_state: &mut ClassState, tenant: &TenantId) {
    class_state.active += 1;
    *class_state
        .active_by_tenant
        .entry(tenant.clone())
        .or_insert(0) += 1;
}

fn release_counters_locked(state: &mut State, class: WorkClass, tenant: &TenantId) {
    let class_state = &mut state.classes[class as usize];
    class_state.active = class_state.active.saturating_sub(1);
    if let Some(count) = class_state.active_by_tenant.get_mut(tenant) {
        *count = count.saturating_sub(1);
        if *count == 0 {
            class_state.active_by_tenant.remove(tenant);
        }
    }
}

fn select_next(
    config: &SchedulerConfig,
    limit: ClassLimit,
    class_state: &mut ClassState,
) -> Option<Grant> {
    if class_state.active >= limit.max_concurrent {
        return None;
    }
    class_state
        .waiters
        .retain(|waiter| !waiter.sender.is_closed());
    let mut candidate_tenants: Vec<TenantId> = Vec::new();
    for waiter in &class_state.waiters {
        if candidate_tenants.contains(&waiter.tenant) {
            continue;
        }
        let active_for_tenant = class_state
            .active_by_tenant
            .get(&waiter.tenant)
            .copied()
            .unwrap_or(0);
        if active_for_tenant < limit.max_tenant_concurrent {
            candidate_tenants.push(waiter.tenant.clone());
        }
    }
    if candidate_tenants.is_empty() {
        return None;
    }
    let mut total_weight: i64 = 0;
    let mut chosen: Option<(TenantId, i64)> = None;
    for tenant in &candidate_tenants {
        let weight = i64::from(config.tenant_weight(tenant));
        total_weight += weight;
        let current = {
            let slot = class_state.weights.entry(tenant.clone()).or_insert(0);
            *slot += weight;
            *slot
        };
        let better = match &chosen {
            None => true,
            Some((best_tenant, best_current)) => {
                current > *best_current || (current == *best_current && tenant < best_tenant)
            }
        };
        if better {
            chosen = Some((tenant.clone(), current));
        }
    }
    let (tenant, _) = chosen?;
    if let Some(slot) = class_state.weights.get_mut(&tenant) {
        *slot -= total_weight;
    }
    let position = class_state
        .waiters
        .iter()
        .position(|waiter| waiter.tenant == tenant && !waiter.sender.is_closed())?;
    let waiter = class_state.waiters.remove(position)?;
    reserve_counters_locked(class_state, &tenant);
    Some(Grant {
        sender: waiter.sender,
        tenant,
        waited: waiter.enqueued_at.elapsed(),
    })
}

fn prune_weights(class_state: &mut ClassState) {
    if class_state.weights.is_empty() {
        return;
    }
    let present: BTreeSet<TenantId> = class_state
        .active_by_tenant
        .keys()
        .cloned()
        .chain(class_state.waiters.iter().map(|w| w.tenant.clone()))
        .collect();
    class_state
        .weights
        .retain(|tenant, _| present.contains(tenant));
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use tokio::sync::mpsc;

    fn tenant(name: &str) -> TenantId {
        TenantId::new(name).unwrap()
    }

    fn single_slot_config() -> SchedulerConfig {
        SchedulerConfig {
            enabled: true,
            analytics: ClassLimit::new(1, 1),
            import: ClassLimit::new(1, 1),
            compaction: ClassLimit::new(1, 1),
            default_tenant_weight: 1,
            tenant_weights: BTreeMap::from([("noisy".to_string(), 3), ("quiet".to_string(), 1)]),
            max_waiting: 32,
            retry_after: Duration::from_millis(250),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn quiet_tenant_is_not_starved_by_noisy_tenant() {
        let scheduler = Scheduler::new(single_slot_config()).unwrap();
        let holder = scheduler
            .admit(Work::new(WorkClass::Analytics, tenant("noisy")))
            .await
            .unwrap();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut tasks = Vec::new();
        for index in 0..6 {
            let scheduler = scheduler.clone();
            let tx = tx.clone();
            tasks.push(tokio::spawn(async move {
                let permit = scheduler
                    .admit(
                        Work::new(WorkClass::Analytics, tenant("noisy"))
                            .with_max_wait(Duration::from_secs(5)),
                    )
                    .await
                    .unwrap();
                let _ = tx.send("noisy".to_string());
                tokio::time::sleep(Duration::from_millis(5)).await;
                drop(permit);
                let _ = index;
            }));
        }
        {
            let scheduler = scheduler.clone();
            let tx = tx.clone();
            tasks.push(tokio::spawn(async move {
                let permit = scheduler
                    .admit(
                        Work::new(WorkClass::Analytics, tenant("quiet"))
                            .with_max_wait(Duration::from_secs(5)),
                    )
                    .await
                    .unwrap();
                let _ = tx.send("quiet".to_string());
                drop(permit);
            }));
        }
        drop(tx);

        let deadline = Instant::now() + Duration::from_secs(2);
        while scheduler
            .metrics()
            .waiting
            .iter()
            .map(|(_, n)| n)
            .sum::<usize>()
            < 7
        {
            assert!(Instant::now() < deadline, "waiters were not enqueued");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        drop(holder);

        let mut order = Vec::new();
        while let Some(name) = rx.recv().await {
            order.push(name);
        }
        for task in tasks {
            task.await.unwrap();
        }
        assert_eq!(order.len(), 7, "order: {order:?}");
        let quiet_position = order
            .iter()
            .position(|name| name == "quiet")
            .unwrap_or(usize::MAX);
        assert!(
            quiet_position < 4,
            "quiet tenant waited behind too much noisy work: {order:?}"
        );
        assert!(
            order
                .iter()
                .take(quiet_position)
                .any(|name| name == "noisy"),
            "order: {order:?}"
        );
    }

    #[tokio::test]
    async fn per_tenant_cap_blocks_one_tenant_while_allowing_another() {
        let mut config = single_slot_config();
        config.analytics = ClassLimit::new(2, 1);
        config.tenant_weights.clear();
        let scheduler = Scheduler::new(config).unwrap();
        let first = scheduler
            .admit(Work::new(WorkClass::Analytics, tenant("a")))
            .await
            .unwrap();
        let error = scheduler
            .admit(Work::new(WorkClass::Analytics, tenant("a")))
            .await
            .unwrap_err();
        assert_eq!(
            error,
            AdmissionError::Busy {
                class: WorkClass::Analytics
            }
        );
        assert_eq!(error.reason(), DeferReason::Busy);
        let second = scheduler
            .admit(Work::new(WorkClass::Analytics, tenant("b")))
            .await
            .unwrap();
        assert_eq!(second.class(), WorkClass::Analytics);
        drop(first);
        drop(second);
        let metrics = scheduler.metrics();
        let in_flight: usize = metrics.in_flight.iter().map(|(_, n)| n).sum();
        assert_eq!(in_flight, 0);
    }

    #[tokio::test]
    async fn bounded_wait_queue_times_out_and_full_rejects() {
        let mut config = single_slot_config();
        config.analytics = ClassLimit::new(1, 1);
        config.max_waiting = 1;
        config.tenant_weights.clear();
        let scheduler = Scheduler::new(config).unwrap();
        let holder = scheduler
            .admit(Work::new(WorkClass::Analytics, tenant("a")))
            .await
            .unwrap();
        let waiting_scheduler = scheduler.clone();
        let waiter = tokio::spawn(async move {
            waiting_scheduler
                .admit(
                    Work::new(WorkClass::Analytics, tenant("b"))
                        .with_max_wait(Duration::from_millis(50)),
                )
                .await
        });
        let deadline = Instant::now() + Duration::from_secs(2);
        while scheduler
            .metrics()
            .waiting
            .iter()
            .map(|(_, n)| n)
            .sum::<usize>()
            < 1
        {
            assert!(Instant::now() < deadline, "waiter was not enqueued");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        let error = scheduler
            .admit(
                Work::new(WorkClass::Analytics, tenant("c")).with_max_wait(Duration::from_secs(1)),
            )
            .await
            .unwrap_err();
        assert_eq!(
            error,
            AdmissionError::QueueFull {
                class: WorkClass::Analytics
            }
        );
        assert_eq!(error.reason(), DeferReason::QueueFull);
        let timed_out = waiter.await.unwrap().unwrap_err();
        assert_eq!(
            timed_out,
            AdmissionError::TimedOut {
                class: WorkClass::Analytics
            }
        );
        assert_eq!(timed_out.reason(), DeferReason::WaitTimeout);
        let deadline = Instant::now() + Duration::from_secs(2);
        while scheduler
            .metrics()
            .waiting
            .iter()
            .map(|(_, n)| n)
            .sum::<usize>()
            != 0
        {
            assert!(Instant::now() < deadline, "waiter was not removed");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        let bp = error.backpressure(scheduler.retry_after());
        assert_eq!(bp.retry_after_secs(), 1);
        assert_eq!(bp.status(), 503);
        drop(holder);
    }

    #[tokio::test]
    async fn release_dispatches_waiting_work() {
        let mut config = single_slot_config();
        config.tenant_weights.clear();
        let scheduler = Scheduler::new(config).unwrap();
        let holder = scheduler
            .admit(Work::new(WorkClass::Compaction, tenant("a")))
            .await
            .unwrap();
        let waiter_scheduler = scheduler.clone();
        let waiter = tokio::spawn(async move {
            waiter_scheduler
                .admit(
                    Work::new(WorkClass::Compaction, tenant("a"))
                        .with_max_wait(Duration::from_secs(2)),
                )
                .await
        });
        let deadline = Instant::now() + Duration::from_secs(2);
        while scheduler
            .metrics()
            .waiting
            .iter()
            .map(|(_, n)| n)
            .sum::<usize>()
            < 1
        {
            assert!(Instant::now() < deadline, "waiter was not enqueued");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        drop(holder);
        let permit = waiter.await.unwrap().unwrap();
        assert_eq!(permit.class(), WorkClass::Compaction);
        let metrics = scheduler.metrics();
        assert!(metrics
            .fairness_wait
            .iter()
            .any(|(class, hist)| *class == WorkClass::Compaction && hist.count == 1));
        drop(permit);
    }

    #[tokio::test]
    async fn disabled_scheduler_admits_without_limits() {
        let mut config = single_slot_config();
        config.enabled = false;
        let scheduler = Scheduler::new(config).unwrap();
        let first = scheduler
            .admit(Work::new(WorkClass::Compaction, tenant("a")))
            .await
            .unwrap();
        let second = scheduler
            .admit(Work::new(WorkClass::Compaction, tenant("a")))
            .await
            .unwrap();
        assert_eq!(
            scheduler
                .metrics()
                .in_flight
                .iter()
                .map(|(_, n)| n)
                .sum::<usize>(),
            0
        );
        drop(first);
        drop(second);
    }

    #[test]
    fn config_validation_rejects_bad_limits_and_weights() {
        let mut config = SchedulerConfig::default();
        assert!(config.validate().is_ok());
        config.analytics = ClassLimit::new(1, 2);
        assert!(matches!(
            config.validate(),
            Err(SchedulerConfigError::TenantExceedsGlobal { .. })
        ));
        let mut config = SchedulerConfig::default();
        config.tenant_weights.insert("noisy".to_string(), 0);
        assert_eq!(
            config.validate(),
            Err(SchedulerConfigError::InvalidTenantWeight)
        );
        let mut config = SchedulerConfig::default();
        config.tenant_weights.insert("bad tenant".to_string(), 2);
        assert_eq!(
            config.validate(),
            Err(SchedulerConfigError::InvalidTenantId)
        );
    }
}
