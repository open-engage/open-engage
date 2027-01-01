//! Process resource budgets: bounded PostgreSQL pools with session defaults,
//! byte-bounded in-memory budgets and bounded queues (RES-001 / ADR-014).

use std::sync::Arc;
use std::time::Duration;

use sqlx::PgConnection;
use sqlx::postgres::{PgPool, PgPoolOptions};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::Result;

/// Per-connection PostgreSQL session defaults applied on every checkout.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SessionBudget {
    pub statement_timeout_ms: u64,
    pub idle_in_transaction_timeout_ms: u64,
    pub lock_timeout_ms: u64,
    pub work_mem_kb: u64,
    /// `None` leaves PostgreSQL's default (`temp_file_limit = -1`).
    pub temp_file_limit_kb: Option<u64>,
}

impl SessionBudget {
    async fn apply(&self, conn: &mut PgConnection) -> std::result::Result<(), sqlx::Error> {
        let statements = [
            format!("SET statement_timeout = {}", self.statement_timeout_ms),
            format!(
                "SET idle_in_transaction_session_timeout = {}",
                self.idle_in_transaction_timeout_ms
            ),
            format!("SET lock_timeout = {}", self.lock_timeout_ms),
            format!("SET work_mem = '{}kB'", self.work_mem_kb),
            match self.temp_file_limit_kb {
                Some(kb) => format!("SET temp_file_limit = {kb}"),
                None => "SET temp_file_limit = -1".to_string(),
            },
        ];
        for statement in statements {
            sqlx::query(&statement).execute(&mut *conn).await?;
        }
        Ok(())
    }
}

/// Bounded connection pool budget for one workload role.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolBudget {
    pub max_conns: u32,
    pub acquire_timeout: Duration,
    pub session: SessionBudget,
}

/// Open a pool bounded by `budget`, applying its session settings to every
/// new connection.
pub async fn connect_with_budget(database_url: &str, budget: &PoolBudget) -> Result<PgPool> {
    let session = budget.session;
    let pool = PgPoolOptions::new()
        .max_connections(budget.max_conns)
        .acquire_timeout(budget.acquire_timeout)
        .after_connect(move |conn, _meta| {
            Box::pin(async move { session.apply(conn).await })
        })
        .connect(database_url)
        .await?;
    Ok(pool)
}

/// Connection slots PostgreSQL exposes to non-superusers
/// (`max_connections - superuser_reserved_connections`).
pub async fn server_available_connections(pool: &PgPool) -> Result<u32> {
    let (available,): (i32,) = sqlx::query_as(
        "SELECT current_setting('max_connections')::int \
                - current_setting('superuser_reserved_connections')::int",
    )
    .fetch_one(pool)
    .await?;
    Ok(available.max(0) as u32)
}

/// In-process byte budget backed by a semaphore. Permits are released when
/// the returned [`MemPermit`] is dropped.
#[derive(Debug, Clone)]
pub struct MemBudget {
    limit_bytes: usize,
    semaphore: Arc<Semaphore>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BudgetError {
    /// The request cannot fit even in an empty budget.
    ExceedsLimit { requested: usize, limit: usize },
    /// Budget is currently exhausted (non-blocking admission).
    Busy,
    /// Budget did not become available before the timeout.
    TimedOut,
}

impl std::fmt::Display for BudgetError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ExceedsLimit { requested, limit } => {
                write!(f, "request of {requested} exceeds limit of {limit}")
            }
            Self::Busy => write!(f, "budget is exhausted"),
            Self::TimedOut => write!(f, "timed out waiting for budget"),
        }
    }
}

impl std::error::Error for BudgetError {}

impl BudgetError {
    /// Typed backpressure signal for exhaustion/timeout; limit violations are
    /// caller validation errors, not load pressure.
    pub fn backpressure(&self) -> Option<crate::backpressure::Backpressure> {
        match self {
            Self::Busy | Self::TimedOut => Some(crate::backpressure::Backpressure::new(
                crate::backpressure::Signal::QueueFull,
                Duration::from_secs(1),
            )),
            Self::ExceedsLimit { .. } => None,
        }
    }
}

/// Byte reservation; releases on drop.
#[derive(Debug)]
pub struct MemPermit {
    _permit: OwnedSemaphorePermit,
    bytes: usize,
}

impl MemPermit {
    pub fn bytes(&self) -> usize {
        self.bytes
    }
}

impl MemBudget {
    pub fn new(limit_bytes: usize) -> Self {
        Self {
            limit_bytes,
            semaphore: Arc::new(Semaphore::new(limit_bytes)),
        }
    }

    pub fn limit_bytes(&self) -> usize {
        self.limit_bytes
    }

    pub fn used_bytes(&self) -> usize {
        self.limit_bytes
            .saturating_sub(self.semaphore.available_permits())
    }

    fn permits_for(&self, bytes: usize) -> std::result::Result<u32, BudgetError> {
        if bytes > self.limit_bytes {
            return Err(BudgetError::ExceedsLimit {
                requested: bytes,
                limit: self.limit_bytes,
            });
        }
        u32::try_from(bytes).map_err(|_| BudgetError::ExceedsLimit {
            requested: bytes,
            limit: self.limit_bytes,
        })
    }

    pub fn try_acquire(&self, bytes: usize) -> std::result::Result<MemPermit, BudgetError> {
        let permits = self.permits_for(bytes)?;
        let permit = Arc::clone(&self.semaphore)
            .try_acquire_many_owned(permits)
            .map_err(|_| BudgetError::Busy)?;
        Ok(MemPermit {
            _permit: permit,
            bytes,
        })
    }

    pub async fn acquire(
        &self,
        bytes: usize,
        timeout: Duration,
    ) -> std::result::Result<MemPermit, BudgetError> {
        let permits = self.permits_for(bytes)?;
        let permit = tokio::time::timeout(
            timeout,
            Arc::clone(&self.semaphore).acquire_many_owned(permits),
        )
        .await
        .map_err(|_| BudgetError::TimedOut)?
        .map_err(|_| BudgetError::Busy)?;
        Ok(MemPermit {
            _permit: permit,
            bytes,
        })
    }
}

/// Shared seconds histogram bounds for resource/fairness/query metrics.
pub const RESOURCE_HISTOGRAM_BUCKETS: &[f64] = &[
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
];

/// Cumulative seconds histogram snapshot rendered by the app metrics layer.
#[derive(Debug, Clone, PartialEq)]
pub struct DurationHistogramSnapshot {
    pub buckets: Vec<u64>,
    pub sum: f64,
    pub count: u64,
}

/// Bounded count/sum seconds histogram used by in-process resource metrics.
#[derive(Debug, Clone)]
pub struct DurationHistogram {
    buckets: Vec<u64>,
    sum: f64,
    count: u64,
}

impl Default for DurationHistogram {
    fn default() -> Self {
        Self::new()
    }
}

impl DurationHistogram {
    pub fn new() -> Self {
        Self {
            buckets: vec![0; RESOURCE_HISTOGRAM_BUCKETS.len()],
            sum: 0.0,
            count: 0,
        }
    }

    pub fn observe(&mut self, duration: Duration) {
        let secs = duration.as_secs_f64();
        for (index, bound) in RESOURCE_HISTOGRAM_BUCKETS.iter().enumerate() {
            if secs <= *bound {
                self.buckets[index] += 1;
            }
        }
        self.sum += secs;
        self.count += 1;
    }

    pub fn snapshot(&self) -> DurationHistogramSnapshot {
        DurationHistogramSnapshot {
            buckets: self.buckets.clone(),
            sum: self.sum,
            count: self.count,
        }
    }
}

/// Bounded queue budget: both item count and bytes must be reserved before
/// enqueueing work. Rejected admissions never wait by default.
#[derive(Debug, Clone)]
pub struct QueueBudget {
    max_items: usize,
    items: Arc<Semaphore>,
    bytes: MemBudget,
}

/// Combined item + byte reservation; releases both on drop.
#[derive(Debug)]
pub struct QueuePermit {
    _items: OwnedSemaphorePermit,
    _bytes: MemPermit,
}

impl QueueBudget {
    pub fn new(max_items: usize, max_bytes: usize) -> Self {
        Self {
            max_items,
            items: Arc::new(Semaphore::new(max_items)),
            bytes: MemBudget::new(max_bytes),
        }
    }

    pub fn max_items(&self) -> usize {
        self.max_items
    }

    pub fn max_bytes(&self) -> usize {
        self.bytes.limit_bytes()
    }

    pub fn depth(&self) -> usize {
        self.max_items
            .saturating_sub(self.items.available_permits())
    }

    pub fn used_bytes(&self) -> usize {
        self.bytes.used_bytes()
    }

    fn item_permits(&self, items: usize) -> std::result::Result<u32, BudgetError> {
        if items > self.max_items {
            return Err(BudgetError::ExceedsLimit {
                requested: items,
                limit: self.max_items,
            });
        }
        u32::try_from(items).map_err(|_| BudgetError::ExceedsLimit {
            requested: items,
            limit: self.max_items,
        })
    }

    pub fn try_acquire(
        &self,
        items: usize,
        bytes: usize,
    ) -> std::result::Result<QueuePermit, BudgetError> {
        let permits = self.item_permits(items)?;
        let item_permit = Arc::clone(&self.items)
            .try_acquire_many_owned(permits)
            .map_err(|_| BudgetError::Busy)?;
        let byte_permit = self.bytes.try_acquire(bytes)?;
        Ok(QueuePermit {
            _items: item_permit,
            _bytes: byte_permit,
        })
    }

    pub async fn acquire(
        &self,
        items: usize,
        bytes: usize,
        timeout: Duration,
    ) -> std::result::Result<QueuePermit, BudgetError> {
        let permits = self.item_permits(items)?;
        if bytes > self.bytes.limit_bytes() {
            return Err(BudgetError::ExceedsLimit {
                requested: bytes,
                limit: self.bytes.limit_bytes(),
            });
        }
        let deadline = tokio::time::Instant::now() + timeout;
        let item_permit = tokio::time::timeout_at(deadline, Arc::clone(&self.items).acquire_many_owned(permits))
            .await
            .map_err(|_| BudgetError::TimedOut)?
            .map_err(|_| BudgetError::Busy)?;
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let byte_permit = self.bytes.acquire(bytes, remaining).await?;
        Ok(QueuePermit {
            _items: item_permit,
            _bytes: byte_permit,
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn memory_budget_enforces_limit_and_releases_on_drop() {
        let budget = MemBudget::new(100);
        let permit = budget.try_acquire(60).unwrap();
        assert_eq!(budget.used_bytes(), 60);
        assert_eq!(budget.try_acquire(50).unwrap_err(), BudgetError::Busy);
        assert_eq!(
            budget.try_acquire(101).unwrap_err(),
            BudgetError::ExceedsLimit {
                requested: 101,
                limit: 100
            }
        );
        let second = budget.try_acquire(40).unwrap();
        assert_eq!(budget.used_bytes(), 100);
        drop(second);
        assert_eq!(budget.used_bytes(), 60);
        drop(permit);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn queue_budget_enforces_items_and_bytes() {
        let queue = QueueBudget::new(2, 100);
        let permit = queue.try_acquire(1, 60).unwrap();
        assert_eq!(queue.depth(), 1);
        assert_eq!(queue.used_bytes(), 60);
        // Item capacity remains but byte capacity does not.
        assert_eq!(queue.try_acquire(1, 50).unwrap_err(), BudgetError::Busy);
        let second = queue.try_acquire(1, 40).unwrap();
        assert_eq!(queue.depth(), 2);
        assert_eq!(queue.try_acquire(1, 0).unwrap_err(), BudgetError::Busy);
        drop(permit);
        assert_eq!(queue.depth(), 1);
        assert_eq!(queue.used_bytes(), 40);
        drop(second);
        assert_eq!(queue.depth(), 0);
        assert_eq!(queue.used_bytes(), 0);
        assert!(matches!(
            queue.try_acquire(3, 1),
            Err(BudgetError::ExceedsLimit { .. })
        ));
    }

    #[test]
    fn queue_acquire_times_out_when_exhausted() {
        let queue = QueueBudget::new(1, 10);
        let _held = queue.try_acquire(1, 10).unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let result = runtime.block_on(queue.acquire(1, 1, Duration::from_millis(10)));
        assert!(matches!(result, Err(BudgetError::TimedOut)));
    }
}
