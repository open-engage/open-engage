//! Shared services handle: the role-scoped sqlx pools, resource budgets and
//! validated config used by every engine call. Initialized lazily from the
//! environment on first use (framework `run()` owns process lifecycle and CLI
//! dispatch).
//!
//! Only a successful initialization is cached: if the database or config is
//! temporarily unavailable at startup, the next request retries instead of
//! the process staying permanently broken until restarted.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use open_engage_analytics::{AnalyticsEngine, DataFusionEngine, DataFusionEngineConfig};
use open_engage_contracts::Config;
use open_engage_storage::query::{QueryLimits, QueryRole};
use open_engage_storage::resources::{
    MemBudget, QueueBudget, connect_with_budget, server_available_connections,
};
use open_engage_storage::scheduler::Scheduler;
use sqlx::PgPool;
use tokio::sync::OnceCell;

use crate::analytics::AnalyticsCache;
use crate::config::resources::{self, ResourceConfig};
use crate::config::role::Role;
use crate::config::runtime::{self, ConfigError};

pub struct Services {
    pub role: Role,
    pub resources: ResourceConfig,
    pub pool: PgPool,
    pub config: Config,
    api_pool: Option<PgPool>,
    worker_pool: Option<PgPool>,
    analytics_pool: Option<PgPool>,
    compaction_pool: Option<PgPool>,
    pub analytics_memory: MemBudget,
    pub analytics_queue: QueueBudget,
    pub worker_queue: QueueBudget,
    pub scheduler: Scheduler,
    pub analytics_engine: Arc<dyn AnalyticsEngine>,
    pub analytics_cache: AnalyticsCache,
    pub(crate) metrics_cache: crate::metrics::MetricsCache,
}

impl Services {
    /// Transaction-local query limits for the selected workload role.
    pub fn query_limits(&self, role: QueryRole) -> QueryLimits {
        let session = match role {
            QueryRole::Api => self.resources.pools.api.session,
            QueryRole::Worker => self.resources.pools.worker.session,
            QueryRole::Analytics => self.resources.pools.analytics.session,
            QueryRole::Compaction => self.resources.pools.compaction.session,
        };
        QueryLimits::from_session(session)
    }

    pub fn api_pool(&self) -> &PgPool {
        self.api_pool.as_ref().unwrap_or(&self.pool)
    }

    pub fn worker_pool(&self) -> &PgPool {
        self.worker_pool.as_ref().unwrap_or(&self.pool)
    }

    pub fn analytics_pool(&self) -> &PgPool {
        self.analytics_pool.as_ref().unwrap_or(&self.pool)
    }

    pub fn compaction_pool(&self) -> &PgPool {
        self.compaction_pool.as_ref().unwrap_or(&self.pool)
    }

    /// Per-query memory share of the deployment analytics memory budget.
    pub fn analytics_query_memory_bytes(&self) -> usize {
        let concurrency = self.resources.scheduler.analytics.max_concurrent.max(1);
        (self.resources.analytics_memory_limit_bytes / concurrency)
            .max(1)
            .min(self.resources.analytics_memory_limit_bytes)
    }

    /// Pools owned by this process with their configured connection budget.
    pub fn active_pools(&self) -> Vec<(&'static str, &PgPool, u32)> {
        let mut pools = Vec::with_capacity(4);
        if let Some(pool) = &self.api_pool {
            pools.push(("api", pool, self.resources.pools.api.max_conns));
        }
        if let Some(pool) = &self.worker_pool {
            pools.push(("worker", pool, self.resources.pools.worker.max_conns));
        }
        if let Some(pool) = &self.analytics_pool {
            pools.push(("analytics", pool, self.resources.pools.analytics.max_conns));
        }
        if let Some(pool) = &self.compaction_pool {
            pools.push((
                "compaction",
                pool,
                self.resources.pools.compaction.max_conns,
            ));
        }
        pools
    }
}

#[derive(Debug)]
pub enum ServicesError {
    Configuration(ConfigError),
    Storage(open_engage_storage::StorageError),
}

impl fmt::Display for ServicesError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ServicesError::Configuration(error) => {
                write!(f, "invalid configuration: {error}")
            }
            ServicesError::Storage(error) => write!(f, "postgres unreachable: {error}"),
        }
    }
}

impl std::error::Error for ServicesError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            ServicesError::Configuration(error) => Some(error),
            ServicesError::Storage(error) => Some(error),
        }
    }
}

impl From<ConfigError> for ServicesError {
    fn from(error: ConfigError) -> Self {
        ServicesError::Configuration(error)
    }
}

impl From<open_engage_storage::StorageError> for ServicesError {
    fn from(error: open_engage_storage::StorageError) -> Self {
        ServicesError::Storage(error)
    }
}

/// Lazily initialized services owned by one configured Laravel application.
/// Failed startup attempts are not cached, preserving recovery on later
/// requests while preventing process-global role/service cross-talk.
pub struct ServiceState {
    role: Role,
    services: OnceCell<Arc<Services>>,
}

impl ServiceState {
    pub fn new(role: Role) -> Self {
        Self {
            role,
            services: OnceCell::const_new(),
        }
    }

    pub const fn role(&self) -> Role {
        self.role
    }

    pub async fn get(&self) -> Result<Arc<Services>, ServicesError> {
        let services = self
            .services
            .get_or_try_init(|| async { init_services(self.role).await.map(Arc::new) })
            .await?;
        Ok(Arc::clone(services))
    }
}

async fn init_services(role: Role) -> Result<Services, ServicesError> {
    let config = runtime::from_env()?;
    let resources = ResourceConfig::from_process(role)?;
    let primary_role = if role == Role::AllInOne {
        Role::ServeApi
    } else {
        role
    };
    let primary_budget =
        resources
            .pool_budget(primary_role)
            .ok_or_else(|| ConfigError::InvalidValue {
                key: "OPENENGAGE_ROLE",
                detail: format!("role '{}' has no pool budget", role.as_str()),
            })?;
    if resources.pools_autoscaled {
        tracing::warn!(
            role = role.as_str(),
            max_connections = resources.max_connections,
            api = resources.pools.api.max_conns,
            worker = resources.pools.worker.max_conns,
            analytics = resources.pools.analytics.max_conns,
            compaction = resources.pools.compaction.max_conns,
            "all-in-one role pools auto-scaled to fit OPENENGAGE_DB_MAX_CONNECTIONS"
        );
    }

    let pool = connect_with_budget(&config.database_url, &primary_budget).await?;
    let analytics_memory = MemBudget::new(resources.analytics_memory_limit_bytes);
    let analytics_queue = QueueBudget::new(resources.queue_max_items, resources.queue_max_bytes);
    let worker_queue = QueueBudget::new(resources.queue_max_items, resources.queue_max_bytes);
    let scheduler = Scheduler::new(resources.scheduler.clone())
        .map_err(resources::map_scheduler_error)
        .map_err(ServicesError::Configuration)?;

    if role == Role::AllInOne {
        let worker_budget =
            resources
                .pool_budget(Role::Worker)
                .ok_or_else(|| ConfigError::InvalidValue {
                    key: "OPENENGAGE_ROLE",
                    detail: "missing worker pool budget".to_string(),
                })?;
        let analytics_budget =
            resources
                .pool_budget(Role::Analytics)
                .ok_or_else(|| ConfigError::InvalidValue {
                    key: "OPENENGAGE_ROLE",
                    detail: "missing analytics pool budget".to_string(),
                })?;
        let compaction_budget =
            resources
                .pool_budget(Role::Compaction)
                .ok_or_else(|| ConfigError::InvalidValue {
                    key: "OPENENGAGE_ROLE",
                    detail: "missing compaction pool budget".to_string(),
                })?;
        let api_pool = pool.clone();
        let worker_pool = connect_with_budget(&config.database_url, &worker_budget).await?;
        let analytics_pool = connect_with_budget(&config.database_url, &analytics_budget).await?;
        let compaction_pool: PgPool =
            connect_with_budget(&config.database_url, &compaction_budget).await?;
        let analytics_engine = build_analytics_engine(&analytics_pool, &resources);
        let analytics_cache = build_analytics_cache(&resources);
        Ok(Services {
            role,
            resources,
            config,
            pool,
            api_pool: Some(api_pool),
            worker_pool: Some(worker_pool),
            analytics_pool: Some(analytics_pool),
            compaction_pool: Some(compaction_pool),
            analytics_memory,
            analytics_queue,
            worker_queue,
            scheduler,
            analytics_engine,
            analytics_cache,
            metrics_cache: crate::metrics::MetricsCache::default(),
        })
    } else {
        let available = server_available_connections(&pool).await?;
        if primary_budget.max_conns > available {
            let key = resources::pool_env_key(role).unwrap_or("OPENENGAGE_DB_POOL");
            return Err(ServicesError::Configuration(ConfigError::InvalidValue {
                key,
                detail: format!(
                    "pool max connections {} exceeds PostgreSQL available slots {available} \
                     (max_connections - superuser_reserved_connections)",
                    primary_budget.max_conns
                ),
            }));
        }
        let analytics_engine = build_analytics_engine(&pool, &resources);
        let analytics_cache = build_analytics_cache(&resources);
        let mut services = Services {
            role,
            resources,
            config,
            pool: pool.clone(),
            api_pool: None,
            worker_pool: None,
            analytics_pool: None,
            compaction_pool: None,
            analytics_memory,
            analytics_queue,
            worker_queue,
            scheduler,
            analytics_engine,
            analytics_cache,
            metrics_cache: crate::metrics::MetricsCache::default(),
        };
        match role {
            Role::ServeApi => services.api_pool = Some(pool),
            Role::Worker => services.worker_pool = Some(pool),
            Role::Analytics => services.analytics_pool = Some(pool),
            Role::Compaction => services.compaction_pool = Some(pool),
            Role::AllInOne => {}
        }
        Ok(services)
    }
}

fn build_analytics_engine(pool: &PgPool, resources: &ResourceConfig) -> Arc<dyn AnalyticsEngine> {
    let config = DataFusionEngineConfig {
        max_pg_scan_rows: resources.analytics_max_pg_scan_rows,
        max_spill_bytes: resources.analytics_temp_limit_kb.saturating_mul(1024),
        ..Default::default()
    };
    Arc::new(DataFusionEngine::with_config(pool.clone(), config))
}

fn build_analytics_cache(resources: &ResourceConfig) -> AnalyticsCache {
    AnalyticsCache::new(
        Duration::from_millis(resources.analytics_cache_ttl_ms),
        resources.analytics_cache_max_entries,
        resources.analytics_cache_max_bytes,
    )
}

/// Pool-only handle for CLI management commands that do not need secrets
/// (user/role/API-key bootstrap, audit verify). Reads
/// `OPENENGAGE_DATABASE_URL` then `DATABASE_URL`.
pub async fn database_pool() -> laravel::Result<PgPool> {
    let url = runtime::database_url().map_err(|e| laravel::Error::msg(e.to_string()))?;
    open_engage_storage::connect(&url)
        .await
        .map_err(|e| laravel::Error::msg(format!("postgres unreachable: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn configuration_errors_keep_their_source_and_hide_secrets() {
        let error = ServicesError::from(ConfigError::MissingVariable("OPENENGAGE_MASTER_KEY"));
        assert!(std::error::Error::source(&error).is_some());
        assert!(error.to_string().contains("OPENENGAGE_MASTER_KEY"));
        let database = ServicesError::from(open_engage_storage::StorageError::Db(
            sqlx::Error::Protocol("down".into()),
        ));
        assert!(database.to_string().contains("postgres unreachable"));
        assert!(std::error::Error::source(&database).is_some());
    }
}
