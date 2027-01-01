//! Bounded query execution guards: per-transaction `statement_timeout`,
//! lock/idle timeouts, `work_mem`, cooperative cancellation and verified
//! `pg_cancel_backend` requests (RES-002).
//!
//! Values are applied with parameterized `set_config($1, $2, true)` inside
//! the transaction; static `SET` statements only select transaction modes.
//! Cancellation never calls `pg_terminate_backend` and re-verifies the target
//! PID plus `application_name` in `pg_stat_activity` before cancelling.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use tokio::sync::watch;
use uuid::Uuid;

use crate::backpressure::{Backpressure, Signal};
use crate::resources::{DurationHistogram, DurationHistogramSnapshot, SessionBudget};

const QUERY_ROLE_NAMES: [&str; 4] = ["api", "worker", "analytics", "compaction"];

#[repr(usize)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum QueryRole {
    Api = 0,
    Worker = 1,
    Analytics = 2,
    Compaction = 3,
}

impl QueryRole {
    pub const ALL: [QueryRole; 4] = [
        QueryRole::Api,
        QueryRole::Worker,
        QueryRole::Analytics,
        QueryRole::Compaction,
    ];

    pub const fn as_str(self) -> &'static str {
        QUERY_ROLE_NAMES[self as usize]
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueryLimits {
    pub statement_timeout_ms: u64,
    pub idle_in_transaction_timeout_ms: u64,
    pub lock_timeout_ms: u64,
    pub work_mem_kb: u64,
    pub temp_file_limit_kb: Option<u64>,
}

impl QueryLimits {
    pub fn from_session(session: SessionBudget) -> Self {
        Self {
            statement_timeout_ms: session.statement_timeout_ms,
            idle_in_transaction_timeout_ms: session.idle_in_transaction_timeout_ms,
            lock_timeout_ms: session.lock_timeout_ms,
            work_mem_kb: session.work_mem_kb,
            temp_file_limit_kb: session.temp_file_limit_kb,
        }
    }

    pub fn with_statement_timeout_ms(mut self, statement_timeout_ms: u64) -> Self {
        self.statement_timeout_ms = statement_timeout_ms.max(1);
        self
    }

    /// Lower the configured statement timeout without raising it above the
    /// role/session budget.
    pub fn cap_statement_timeout_ms(mut self, max_ms: u64) -> Self {
        self.statement_timeout_ms = self.statement_timeout_ms.min(max_ms.max(1));
        self
    }

    pub const fn work_mem_limit_bytes(&self) -> u64 {
        self.work_mem_kb.saturating_mul(1024)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum QueryError {
    #[error("query cancelled: {reason}")]
    Cancelled { reason: &'static str },
    #[error("query timed out")]
    Timeout,
    #[error("lock timeout")]
    LockTimeout,
    #[error("resource limit exceeded")]
    LimitExceeded,
    #[error("query work_mem estimate {estimated_bytes} bytes exceeds limit {limit_bytes} bytes")]
    WorkMemExceeded {
        estimated_bytes: u64,
        limit_bytes: u64,
    },
    #[error("connection pool timed out")]
    PoolTimeout,
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
}

impl QueryError {
    pub const fn code(&self) -> &'static str {
        match self {
            Self::Cancelled { .. } => "query_cancelled",
            Self::Timeout => "query_timeout",
            Self::LockTimeout => "lock_timeout",
            Self::LimitExceeded => "resource_limit_exceeded",
            Self::WorkMemExceeded { .. } => "work_mem_exceeded",
            Self::PoolTimeout => "service_unavailable",
            Self::Database(_) => "database_error",
        }
    }

    pub const fn kind(&self) -> &'static str {
        match self {
            Self::Cancelled { .. } => "cancelled",
            Self::Timeout => "timeout",
            Self::LockTimeout => "lock_timeout",
            Self::LimitExceeded => "limit_exceeded",
            Self::WorkMemExceeded { .. } => "work_mem_exceeded",
            Self::PoolTimeout => "pool_timeout",
            Self::Database(_) => "error",
        }
    }

    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Timeout | Self::LockTimeout | Self::PoolTimeout => true,
            Self::Cancelled { .. } | Self::LimitExceeded | Self::WorkMemExceeded { .. } => false,
            Self::Database(error) => crate::durable::is_retryable_db_error(error),
        }
    }

    pub fn backpressure(&self) -> Option<Backpressure> {
        match self {
            Self::Timeout | Self::LockTimeout => Some(Backpressure::new(
                Signal::Admission,
                Duration::from_secs(1),
            )),
            Self::PoolTimeout => Some(Backpressure::new(
                Signal::PoolBusy,
                Duration::from_secs(1),
            )),
            Self::Cancelled { .. }
            | Self::LimitExceeded
            | Self::WorkMemExceeded { .. }
            | Self::Database(_) => None,
        }
    }

    fn cancellation_metric_reason(&self) -> Option<&'static str> {
        match self {
            Self::Timeout => Some("statement_timeout"),
            Self::LockTimeout => Some("lock_timeout"),
            Self::LimitExceeded => Some("temp_file_limit"),
            Self::Cancelled { .. }
            | Self::WorkMemExceeded { .. }
            | Self::PoolTimeout
            | Self::Database(_) => None,
        }
    }
}

/// Map PostgreSQL/driver failures to typed query errors. `57014` is
/// cancellation when a local cancel was requested, otherwise statement
/// timeout; `55P03` is lock timeout and `53400` a configuration/temp limit.
pub fn map_query_error(
    error: sqlx::Error,
    cancel_reason: Option<&'static str>,
) -> QueryError {
    if let sqlx::Error::Database(database) = &error {
        match database.code().as_deref() {
            Some("57014") => {
                return match cancel_reason {
                    Some(reason) => QueryError::Cancelled { reason },
                    None => QueryError::Timeout,
                };
            }
            Some("55P03") => return QueryError::LockTimeout,
            Some("53400") => return QueryError::LimitExceeded,
            _ => {}
        }
    }
    match error {
        sqlx::Error::PoolTimedOut | sqlx::Error::PoolClosed => QueryError::PoolTimeout,
        other => QueryError::Database(other),
    }
}

struct CancelInner {
    query_id: Uuid,
    role: QueryRole,
    backend_pid: AtomicI32,
    cancelled: AtomicBool,
    reason: watch::Sender<Option<&'static str>>,
}

/// Cooperative cancellation token for one logical query/request. Cloneable;
/// the first cancellation reason wins and is recorded once in metrics.
#[derive(Clone)]
pub struct CancelToken {
    inner: Arc<CancelInner>,
}

impl CancelToken {
    pub fn new(role: QueryRole) -> Self {
        let (reason, _) = watch::channel(None);
        Self {
            inner: Arc::new(CancelInner {
                query_id: Uuid::new_v4(),
                role,
                backend_pid: AtomicI32::new(0),
                cancelled: AtomicBool::new(false),
                reason,
            }),
        }
    }

    pub fn role(&self) -> QueryRole {
        self.inner.role
    }

    pub fn query_id(&self) -> Uuid {
        self.inner.query_id
    }

    /// Exact `application_name` used to verify the backend session before
    /// cancelling it.
    pub fn application_name(&self) -> String {
        format!("openengage:{}", self.inner.query_id)
    }

    pub fn is_cancelled(&self) -> bool {
        self.inner.cancelled.load(Ordering::Acquire)
    }

    pub fn cancel_reason(&self) -> Option<&'static str> {
        *self.inner.reason.borrow()
    }

    /// Subscribe to cancellation state for cooperative boundaries.
    pub fn subscribe(&self) -> watch::Receiver<Option<&'static str>> {
        self.inner.reason.subscribe()
    }

    /// Mark cancelled. Returns `true` only for the first request.
    pub fn cancel(&self, reason: &'static str) -> bool {
        if self.inner.cancelled.swap(true, Ordering::AcqRel) {
            return false;
        }
        self.inner.reason.send_replace(Some(reason));
        record_query_cancellation(self.inner.role, reason);
        true
    }

    pub fn set_backend_pid(&self, pid: i32) {
        self.inner.backend_pid.store(pid, Ordering::Release);
    }

    pub fn backend_pid(&self) -> Option<i32> {
        let pid = self.inner.backend_pid.load(Ordering::Acquire);
        (pid > 0).then_some(pid)
    }
}

impl std::fmt::Debug for CancelToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CancelToken")
            .field("query_id", &self.inner.query_id)
            .field("role", &self.inner.role)
            .field("cancelled", &self.is_cancelled())
            .finish_non_exhaustive()
    }
}

/// Boxed query future carrying the borrowed connection lifetime.
pub type QueryFuture<'a, T> = Pin<
    Box<dyn Future<Output = std::result::Result<T, sqlx::Error>> + Send + 'a>,
>;

/// Applies per-transaction limits and cancellation metadata around a closure
/// that runs SQL on the provided connection.
#[derive(Debug, Clone, Copy)]
pub struct QueryGuard {
    role: QueryRole,
    limits: QueryLimits,
}

impl QueryGuard {
    pub const fn new(role: QueryRole, limits: QueryLimits) -> Self {
        Self { role, limits }
    }

    pub const fn role(&self) -> QueryRole {
        self.role
    }

    pub const fn limits(&self) -> QueryLimits {
        self.limits
    }

    /// Reject an estimated query memory requirement above the role's
    /// `work_mem` budget and record the estimate for metrics.
    pub fn check_work_mem(&self, estimated_bytes: u64) -> std::result::Result<(), QueryError> {
        record_work_mem_estimate(self.role, estimated_bytes);
        let limit_bytes = self.limits.work_mem_limit_bytes();
        if estimated_bytes > limit_bytes {
            return Err(QueryError::WorkMemExceeded {
                estimated_bytes,
                limit_bytes,
            });
        }
        Ok(())
    }

    pub async fn run<T, F>(
        &self,
        pool: &PgPool,
        cancel: &CancelToken,
        read_only: bool,
        run: F,
    ) -> std::result::Result<T, QueryError>
    where
        F: for<'conn> FnOnce(&'conn mut PgConnection, &'conn CancelToken) -> QueryFuture<'conn, T>,
    {
        let started = Instant::now();
        if cancel.is_cancelled() {
            return Err(QueryError::Cancelled {
                reason: cancel.cancel_reason().unwrap_or("cancelled"),
            });
        }
        cancel.set_backend_pid(0);
        record_work_mem_estimate(self.role, self.limits.work_mem_limit_bytes());

        let mut tx = match pool.begin().await {
            Ok(tx) => tx,
            Err(error) => return Err(self.fail(started, error, cancel)),
        };
        if let Err(error) = self
            .configure_transaction(&mut tx, cancel, read_only)
            .await
        {
            let _ = tx.rollback().await;
            return Err(self.fail(started, error, cancel));
        }
        match run(&mut *tx, cancel).await {
            Ok(value) => match tx.commit().await {
                Ok(()) => {
                    record_query_duration(self.role, "success", started.elapsed());
                    Ok(value)
                }
                Err(error) => Err(self.fail(started, error, cancel)),
            },
            Err(error) => {
                let _ = tx.rollback().await;
                Err(self.fail(started, error, cancel))
            }
        }
    }

    fn fail(&self, started: Instant, error: sqlx::Error, cancel: &CancelToken) -> QueryError {
        let mapped = map_query_error(error, cancel.cancel_reason());
        record_query_duration(self.role, mapped.kind(), started.elapsed());
        if let Some(reason) = mapped.cancellation_metric_reason() {
            record_query_cancellation(self.role, reason);
        }
        mapped
    }

    async fn configure_transaction(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        cancel: &CancelToken,
        read_only: bool,
    ) -> std::result::Result<(), sqlx::Error> {
        if read_only {
            sqlx::query("SET TRANSACTION READ ONLY")
                .execute(&mut **tx)
                .await?;
        }
        let application_name = cancel.application_name();
        let statement_timeout = format!("{}ms", self.limits.statement_timeout_ms);
        let idle_timeout = format!("{}ms", self.limits.idle_in_transaction_timeout_ms);
        let lock_timeout = format!("{}ms", self.limits.lock_timeout_ms);
        let work_mem = format!("{}kB", self.limits.work_mem_kb);
        let temp_file_limit = self
            .limits
            .temp_file_limit_kb
            .map(|kb| kb.to_string())
            .unwrap_or_else(|| "-1".to_string());
        let settings = [
            ("application_name", application_name.as_str()),
            ("statement_timeout", statement_timeout.as_str()),
            ("idle_in_transaction_session_timeout", idle_timeout.as_str()),
            ("lock_timeout", lock_timeout.as_str()),
            ("work_mem", work_mem.as_str()),
            ("temp_file_limit", temp_file_limit.as_str()),
        ];
        for (name, value) in settings {
            sqlx::query("SELECT set_config($1, $2, true)")
                .bind(name)
                .bind(value)
                .execute(&mut **tx)
                .await?;
        }
        let backend_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut **tx)
            .await?;
        cancel.set_backend_pid(backend_pid);
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelOutcome {
    Cancelled { pid: i32 },
    NotActive { pid: i32 },
    NotStarted,
}

impl CancelOutcome {
    pub const fn is_cancelled(self) -> bool {
        matches!(self, Self::Cancelled { .. })
    }
}

/// Request cancellation for the token's currently running PostgreSQL backend.
/// Marks the token cancelled, then verifies `pid`, `application_name` and
/// `state = 'active'` in the same statement that calls
/// `pg_cancel_backend(pid)`. Never terminates a backend and never targets a
/// PID that no longer matches the query's session.
pub async fn request_query_cancel(
    pool: &PgPool,
    cancel: &CancelToken,
    reason: &'static str,
) -> std::result::Result<CancelOutcome, QueryError> {
    cancel.cancel(reason);
    let Some(pid) = cancel.backend_pid() else {
        return Ok(CancelOutcome::NotStarted);
    };
    let cancelled: Option<bool> = sqlx::query_scalar(
        "SELECT pg_cancel_backend(pid) \
           FROM pg_stat_activity \
          WHERE pid = $1 \
            AND application_name = $2 \
            AND state = 'active'",
    )
    .bind(pid)
    .bind(cancel.application_name())
    .fetch_optional(pool)
    .await
    .map_err(|error| map_query_error(error, None))?;
    match cancelled {
        Some(true) => Ok(CancelOutcome::Cancelled { pid }),
        Some(false) | None => Ok(CancelOutcome::NotActive { pid }),
    }
}

// ---------------------------------------------------------------------------
// In-process query metrics
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub struct QueryMetricsSnapshot {
    pub cancellations: Vec<(QueryRole, &'static str, u64)>,
    pub durations: Vec<(QueryRole, &'static str, DurationHistogramSnapshot)>,
    pub work_mem_estimated_bytes: Vec<(QueryRole, u64)>,
}

#[derive(Default)]
struct QueryRegistry {
    cancellations: BTreeMap<(usize, &'static str), u64>,
    durations: BTreeMap<(usize, &'static str), DurationHistogram>,
    work_mem_estimated_bytes: BTreeMap<usize, u64>,
}

static QUERY_REGISTRY: LazyLock<Mutex<QueryRegistry>> =
    LazyLock::new(|| Mutex::new(QueryRegistry::default()));

fn query_registry() -> MutexGuard<'static, QueryRegistry> {
    match QUERY_REGISTRY.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

fn record_query_duration(role: QueryRole, kind: &'static str, duration: Duration) {
    let mut registry = query_registry();
    registry
        .durations
        .entry((role as usize, kind))
        .or_insert_with(DurationHistogram::new)
        .observe(duration);
}

fn record_query_cancellation(role: QueryRole, reason: &'static str) {
    let mut registry = query_registry();
    *registry
        .cancellations
        .entry((role as usize, reason))
        .or_insert(0) += 1;
}

fn record_work_mem_estimate(role: QueryRole, bytes: u64) {
    let mut registry = query_registry();
    registry
        .work_mem_estimated_bytes
        .insert(role as usize, bytes);
}

pub fn query_metrics_snapshot() -> QueryMetricsSnapshot {
    let registry = query_registry();
    QueryMetricsSnapshot {
        cancellations: registry
            .cancellations
            .iter()
            .map(|((role, reason), count)| (QueryRole::ALL[*role], *reason, *count))
            .collect(),
        durations: registry
            .durations
            .iter()
            .map(|((role, kind), histogram)| {
                (QueryRole::ALL[*role], *kind, histogram.snapshot())
            })
            .collect(),
        work_mem_estimated_bytes: registry
            .work_mem_estimated_bytes
            .iter()
            .map(|(role, bytes)| (QueryRole::ALL[*role], *bytes))
            .collect(),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    fn limits(work_mem_kb: u64) -> QueryLimits {
        QueryLimits::from_session(SessionBudget {
            statement_timeout_ms: 3_000,
            idle_in_transaction_timeout_ms: 10_000,
            lock_timeout_ms: 2_000,
            work_mem_kb,
            temp_file_limit_kb: None,
        })
    }

    #[test]
    fn statement_timeout_can_be_capped_but_not_raised() {
        let limits = limits(64);
        assert_eq!(
            limits.cap_statement_timeout_ms(1_000).statement_timeout_ms,
            1_000
        );
        assert_eq!(
            limits.cap_statement_timeout_ms(60_000).statement_timeout_ms,
            3_000
        );
        assert_eq!(limits.with_statement_timeout_ms(0).statement_timeout_ms, 1);
        assert_eq!(limits.work_mem_limit_bytes(), 64 * 1024);
    }

    #[test]
    fn work_mem_guard_rejects_estimate_above_budget() {
        let guard = QueryGuard::new(QueryRole::Analytics, limits(64));
        assert!(guard.check_work_mem(64 * 1024).is_ok());
        let error = guard.check_work_mem(64 * 1024 + 1).unwrap_err();
        assert_eq!(error.code(), "work_mem_exceeded");
        assert!(!error.is_retryable());
        assert!(error.backpressure().is_none());
    }

    #[test]
    fn timeout_and_pool_errors_carry_typed_codes_and_backpressure() {
        let timeout = QueryError::Timeout;
        assert_eq!(timeout.code(), "query_timeout");
        assert!(timeout.is_retryable());
        assert_eq!(
            timeout.backpressure().map(|bp| bp.signal),
            Some(Signal::Admission)
        );
        let pool = QueryError::PoolTimeout;
        assert_eq!(pool.code(), "service_unavailable");
        assert_eq!(
            pool.backpressure().map(|bp| bp.signal),
            Some(Signal::PoolBusy)
        );
        let cancelled = QueryError::Cancelled {
            reason: "client_disconnect",
        };
        assert_eq!(cancelled.code(), "query_cancelled");
        assert!(!cancelled.is_retryable());
    }

    #[test]
    fn cancel_token_records_first_reason_once() {
        let token = CancelToken::new(QueryRole::Analytics);
        assert!(!token.is_cancelled());
        assert_eq!(token.backend_pid(), None);
        token.set_backend_pid(42);
        assert_eq!(token.backend_pid(), Some(42));
        assert!(token.cancel("client_disconnect"));
        assert!(!token.cancel("query_timeout"));
        assert_eq!(token.cancel_reason(), Some("client_disconnect"));
        assert!(token.application_name().starts_with("openengage:"));
        let snapshot = query_metrics_snapshot();
        assert!(snapshot.cancellations.iter().any(
            |(role, reason, count)| *role == QueryRole::Analytics
                && *reason == "client_disconnect"
                && *count >= 1
        ));
    }
}
