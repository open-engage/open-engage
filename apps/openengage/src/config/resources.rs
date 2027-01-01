//! Bounded process resources configuration (RES-001 / ADR-014).
//!
//! Parsed and validated at startup from process environment plus `.env`.
//! Every error names the offending environment key.

use std::collections::BTreeMap;
use std::time::Duration;

use open_engage_storage::durable::{MAX_BATCH_SIZE, MAX_PAYLOAD_BYTES};
use open_engage_storage::resources::{PoolBudget, SessionBudget};
use open_engage_storage::scheduler::{
    ClassLimit, MAX_CLASS_CONCURRENT, MAX_MAX_WAITING, MAX_RETRY_AFTER_MS, MAX_TENANT_WEIGHT,
    SchedulerConfig, SchedulerConfigError, TenantId, WorkClass,
};

use super::role::Role;
use super::runtime::ConfigError;

pub const DEFAULT_MAX_CONNECTIONS: u32 = 20;
pub const DEFAULT_ACQUIRE_TIMEOUT_MS: u64 = 5_000;
pub const DEFAULT_QUEUE_MAX_BYTES: usize = 64 * 1024 * 1024;
pub const DEFAULT_QUEUE_MAX_ITEMS: usize = 1_024;
pub const DEFAULT_CLAIM_BATCH_SIZE: usize = 50;
pub const DEFAULT_ANALYTICS_MEMORY_MB: u64 = 256;
pub const DEFAULT_ANALYTICS_TEMP_MB: u64 = 1_024;
pub const DEFAULT_ANALYTICS_QUERY_TIMEOUT_MS: u64 = 10_000;
pub const DEFAULT_ANALYTICS_MAX_RESULT_ROWS: u64 = 10_000;
pub const DEFAULT_ANALYTICS_MAX_RESULT_BYTES: u64 = 8 * 1024 * 1024;
pub const DEFAULT_ANALYTICS_CACHE_TTL_MS: u64 = 15_000;
pub const DEFAULT_ANALYTICS_CACHE_MAX_ENTRIES: u64 = 64;
pub const DEFAULT_ANALYTICS_CACHE_MAX_BYTES: u64 = 16 * 1024 * 1024;
pub const DEFAULT_ANALYTICS_MAX_PG_SCAN_ROWS: u64 = 100_000;
pub const DEFAULT_SEARCH_BUILDER_MEMORY_MB: u64 = 64;
pub const DEFAULT_DECOMPRESSION_MAX_BYTES: usize = 16 * 1024 * 1024;

const MIB: u64 = 1024 * 1024;
const MAX_ANALYTICS_QUERY_TIMEOUT_MS: u64 = 30_000;
const MAX_ANALYTICS_MAX_RESULT_ROWS: u64 = 1_000_000;
const MAX_ANALYTICS_CACHE_TTL_MS: u64 = 3_600_000;
const MAX_ANALYTICS_CACHE_MAX_ENTRIES: u64 = 10_000;
const MAX_ANALYTICS_BOUND_BYTES: u64 = 1024 * 1024 * 1024;
const MAX_ANALYTICS_PG_SCAN_ROWS: u64 = 10_000_000;
const KIB_PER_MIB: u64 = 1024;
const MAX_POOL_CONNECTIONS: u64 = 100_000;
const MAX_TIMEOUT_MS: u64 = 86_400_000;
const MAX_WORK_MEM_KB: u64 = 4 * 1024 * 1024;
const MAX_LIMIT_MB: u64 = 4_096;
const MAX_TEMP_MB: u64 = 65_536;
const MAX_QUEUE_MAX_BYTES: u64 = 1024 * 1024 * 1024;
const MAX_QUEUE_MAX_ITEMS: u64 = 1_000_000;

const GLOBAL_STATEMENT_TIMEOUT_MS: &str = "OPENENGAGE_DB_STATEMENT_TIMEOUT_MS";
const GLOBAL_IDLE_TX_MS: &str = "OPENENGAGE_DB_IDLE_TX_MS";
const GLOBAL_LOCK_TIMEOUT_MS: &str = "OPENENGAGE_DB_LOCK_TIMEOUT_MS";
const GLOBAL_WORK_MEM: &str = "OPENENGAGE_DB_WORK_MEM";

const SCHEDULER_DISABLED_KEY: &str = "OPENENGAGE_SCHEDULER_DISABLED";
const ADMISSION_ANALYTICS_MAX_CONCURRENT_KEY: &str =
    "OPENENGAGE_ADMISSION_ANALYTICS_MAX_CONCURRENT";
const ADMISSION_ANALYTICS_MAX_TENANT_KEY: &str =
    "OPENENGAGE_ADMISSION_ANALYTICS_MAX_TENANT_CONCURRENT";
const ADMISSION_IMPORT_MAX_CONCURRENT_KEY: &str = "OPENENGAGE_ADMISSION_IMPORT_MAX_CONCURRENT";
const ADMISSION_IMPORT_MAX_TENANT_KEY: &str =
    "OPENENGAGE_ADMISSION_IMPORT_MAX_TENANT_CONCURRENT";
const ADMISSION_COMPACTION_MAX_CONCURRENT_KEY: &str =
    "OPENENGAGE_ADMISSION_COMPACTION_MAX_CONCURRENT";
const ADMISSION_COMPACTION_MAX_TENANT_KEY: &str =
    "OPENENGAGE_ADMISSION_COMPACTION_MAX_TENANT_CONCURRENT";
const FAIRNESS_TENANT_WEIGHT_KEY: &str = "OPENENGAGE_FAIRNESS_TENANT_WEIGHT";
const FAIRNESS_TENANT_WEIGHTS_KEY: &str = "OPENENGAGE_FAIRNESS_TENANT_WEIGHTS";
const ADMISSION_MAX_WAITING_KEY: &str = "OPENENGAGE_ADMISSION_MAX_WAITING";
const BACKPRESSURE_RETRY_AFTER_MS_KEY: &str = "OPENENGAGE_BACKPRESSURE_RETRY_AFTER_MS";

struct AdmissionKeys {
    class: WorkClass,
    max_concurrent: &'static str,
    max_tenant_concurrent: &'static str,
}

const ADMISSION_KEYS: [AdmissionKeys; 3] = [
    AdmissionKeys {
        class: WorkClass::Analytics,
        max_concurrent: ADMISSION_ANALYTICS_MAX_CONCURRENT_KEY,
        max_tenant_concurrent: ADMISSION_ANALYTICS_MAX_TENANT_KEY,
    },
    AdmissionKeys {
        class: WorkClass::Import,
        max_concurrent: ADMISSION_IMPORT_MAX_CONCURRENT_KEY,
        max_tenant_concurrent: ADMISSION_IMPORT_MAX_TENANT_KEY,
    },
    AdmissionKeys {
        class: WorkClass::Compaction,
        max_concurrent: ADMISSION_COMPACTION_MAX_CONCURRENT_KEY,
        max_tenant_concurrent: ADMISSION_COMPACTION_MAX_TENANT_KEY,
    },
];

const API_SESSION_DEFAULT: SessionBudget = SessionBudget {
    statement_timeout_ms: 5_000,
    idle_in_transaction_timeout_ms: 10_000,
    lock_timeout_ms: 2_000,
    work_mem_kb: 4 * 1024,
    temp_file_limit_kb: None,
};
const WORKER_SESSION_DEFAULT: SessionBudget = SessionBudget {
    statement_timeout_ms: 30_000,
    idle_in_transaction_timeout_ms: 30_000,
    lock_timeout_ms: 5_000,
    work_mem_kb: 8 * 1024,
    temp_file_limit_kb: None,
};
const ANALYTICS_SESSION_DEFAULT: SessionBudget = SessionBudget {
    statement_timeout_ms: 60_000,
    idle_in_transaction_timeout_ms: 60_000,
    lock_timeout_ms: 2_000,
    work_mem_kb: 64 * 1024,
    temp_file_limit_kb: None,
};
const COMPACTION_SESSION_DEFAULT: SessionBudget = SessionBudget {
    statement_timeout_ms: 300_000,
    idle_in_transaction_timeout_ms: 120_000,
    lock_timeout_ms: 10_000,
    work_mem_kb: 64 * 1024,
    temp_file_limit_kb: None,
};

#[derive(Clone, Copy)]
struct WorkloadKeys {
    role: Role,
    pool: &'static str,
    statement: &'static str,
    idle_tx: &'static str,
    lock: &'static str,
    work_mem: &'static str,
    pool_default: u32,
    session_default: SessionBudget,
}

const WORKLOADS: [WorkloadKeys; 4] = [
    WorkloadKeys {
        role: Role::ServeApi,
        pool: "OPENENGAGE_DB_POOL_API",
        statement: "OPENENGAGE_DB_API_STATEMENT_TIMEOUT_MS",
        idle_tx: "OPENENGAGE_DB_API_IDLE_TX_MS",
        lock: "OPENENGAGE_DB_API_LOCK_TIMEOUT_MS",
        work_mem: "OPENENGAGE_DB_API_WORK_MEM",
        pool_default: 8,
        session_default: API_SESSION_DEFAULT,
    },
    WorkloadKeys {
        role: Role::Worker,
        pool: "OPENENGAGE_DB_POOL_WORKER",
        statement: "OPENENGAGE_DB_WORKER_STATEMENT_TIMEOUT_MS",
        idle_tx: "OPENENGAGE_DB_WORKER_IDLE_TX_MS",
        lock: "OPENENGAGE_DB_WORKER_LOCK_TIMEOUT_MS",
        work_mem: "OPENENGAGE_DB_WORKER_WORK_MEM",
        pool_default: 6,
        session_default: WORKER_SESSION_DEFAULT,
    },
    WorkloadKeys {
        role: Role::Analytics,
        pool: "OPENENGAGE_DB_POOL_ANALYTICS",
        statement: "OPENENGAGE_DB_ANALYTICS_STATEMENT_TIMEOUT_MS",
        idle_tx: "OPENENGAGE_DB_ANALYTICS_IDLE_TX_MS",
        lock: "OPENENGAGE_DB_ANALYTICS_LOCK_TIMEOUT_MS",
        work_mem: "OPENENGAGE_DB_ANALYTICS_WORK_MEM",
        pool_default: 4,
        session_default: ANALYTICS_SESSION_DEFAULT,
    },
    WorkloadKeys {
        role: Role::Compaction,
        pool: "OPENENGAGE_DB_POOL_COMPACTION",
        statement: "OPENENGAGE_DB_COMPACTION_STATEMENT_TIMEOUT_MS",
        idle_tx: "OPENENGAGE_DB_COMPACTION_IDLE_TX_MS",
        lock: "OPENENGAGE_DB_COMPACTION_LOCK_TIMEOUT_MS",
        work_mem: "OPENENGAGE_DB_COMPACTION_WORK_MEM",
        pool_default: 2,
        session_default: COMPACTION_SESSION_DEFAULT,
    },
];

/// Effective pool size and session defaults for one workload role.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RoleBudgetConfig {
    pub max_conns: u32,
    pub session: SessionBudget,
}

/// Per-role budgets for the four workload roles.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RoleBudgets {
    pub api: RoleBudgetConfig,
    pub worker: RoleBudgetConfig,
    pub analytics: RoleBudgetConfig,
    pub compaction: RoleBudgetConfig,
}

impl RoleBudgets {
    pub fn for_role(&self, role: Role) -> Option<&RoleBudgetConfig> {
        match role {
            Role::ServeApi => Some(&self.api),
            Role::Worker => Some(&self.worker),
            Role::Analytics => Some(&self.analytics),
            Role::Compaction => Some(&self.compaction),
            Role::AllInOne => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResourceConfig {
    pub max_connections: u32,
    pub acquire_timeout_ms: u64,
    pub pools: RoleBudgets,
    pub queue_max_bytes: usize,
    pub queue_max_items: usize,
    pub claim_batch_size: usize,
    pub analytics_memory_limit_bytes: usize,
    pub analytics_temp_limit_kb: u64,
    pub analytics_query_timeout_ms: u64,
    pub analytics_max_result_rows: usize,
    pub analytics_max_result_bytes: usize,
    pub analytics_cache_ttl_ms: u64,
    pub analytics_cache_max_entries: usize,
    pub analytics_cache_max_bytes: usize,
    pub analytics_max_pg_scan_rows: usize,
    pub search_builder_memory_bytes: usize,
    pub decompression_enabled: bool,
    pub decompression_max_bytes: usize,
    pub pools_autoscaled: bool,
    pub scheduler: SchedulerConfig,
}

impl ResourceConfig {
    pub fn pool_budget(&self, role: Role) -> Option<PoolBudget> {
        self.pools.for_role(role).map(|budget| PoolBudget {
            max_conns: budget.max_conns,
            acquire_timeout: Duration::from_millis(self.acquire_timeout_ms),
            session: budget.session,
        })
    }

    /// Parse from process environment plus `.env`.
    pub fn from_process(role: Role) -> Result<Self, ConfigError> {
        let env = laravel::config::Env::from_process();
        Self::from_get(role, |key| env.get::<String>(key))
    }

    pub fn from_get<R>(role: Role, get: R) -> Result<Self, ConfigError>
    where
        R: Fn(&str) -> Option<String>,
    {
        let max_connections = parse_u64_key(
            &get,
            "OPENENGAGE_DB_MAX_CONNECTIONS",
            DEFAULT_MAX_CONNECTIONS.into(),
            1,
            MAX_POOL_CONNECTIONS,
        )?;
        let max_connections = u32::try_from(max_connections).map_err(|_| {
            invalid(
                "OPENENGAGE_DB_MAX_CONNECTIONS",
                format!("{max_connections} is out of range"),
            )
        })?;

        let mut sizes = [0_u32; 4];
        let mut any_explicit_pool = false;
        for (index, workload) in WORKLOADS.iter().enumerate() {
            let raw = env_value(&get, workload.pool);
            any_explicit_pool |= raw.is_some();
            let parsed = parse_u64_raw(
                workload.pool,
                raw,
                workload.pool_default.into(),
                1,
                MAX_POOL_CONNECTIONS,
            )?;
            sizes[index] = u32::try_from(parsed).map_err(|_| {
                invalid(
                    workload.pool,
                    format!("{parsed} is out of range"),
                )
            })?;
        }

        let mut pools_autoscaled = false;
        if role == Role::AllInOne {
            let sum: u64 = sizes.iter().map(|size| u64::from(*size)).sum();
            if sum > u64::from(max_connections) {
                if any_explicit_pool {
                    let budgets = WORKLOADS
                        .iter()
                        .zip(sizes.iter())
                        .map(|(workload, size)| format!("{}={size}", workload.pool))
                        .collect::<Vec<_>>()
                        .join(", ");
                    return Err(invalid(
                        "OPENENGAGE_DB_MAX_CONNECTIONS",
                        format!(
                            "role pool budgets sum to {sum} ({budgets}), exceeding \
                             OPENENGAGE_DB_MAX_CONNECTIONS={max_connections}"
                        ),
                    ));
                }
                if max_connections < 4 {
                    return Err(invalid(
                        "OPENENGAGE_DB_MAX_CONNECTIONS",
                        format!(
                            "{max_connections} is too small to give each of the four \
                             all-in-one role pools at least one connection"
                        ),
                    ));
                }
                sizes = autoscale(sizes, max_connections);
                pools_autoscaled = true;
            }
        }

        let acquire_timeout_ms = parse_u64_key(
            &get,
            "OPENENGAGE_DB_ACQUIRE_TIMEOUT_MS",
            DEFAULT_ACQUIRE_TIMEOUT_MS,
            1,
            MAX_TIMEOUT_MS,
        )?;

        let analytics_temp_mb = parse_u64_key(
            &get,
            "OPENENGAGE_ANALYTICS_TEMP_MB",
            DEFAULT_ANALYTICS_TEMP_MB,
            0,
            MAX_TEMP_MB,
        )?;
        let analytics_temp_limit_kb = analytics_temp_mb
            .checked_mul(KIB_PER_MIB)
            .ok_or_else(|| {
                invalid(
                    "OPENENGAGE_ANALYTICS_TEMP_MB",
                    format!("{analytics_temp_mb}MB overflows kilobytes"),
                )
            })?;

        let api_session = parse_session(&WORKLOADS[0], &get, None)?;
        let worker_session = parse_session(&WORKLOADS[1], &get, None)?;
        let analytics_session =
            parse_session(&WORKLOADS[2], &get, Some(analytics_temp_limit_kb))?;
        let compaction_session = parse_session(&WORKLOADS[3], &get, None)?;

        let queue_max_bytes = usize_from_u64(
            "OPENENGAGE_QUEUE_MAX_BYTES",
            parse_u64_key(
                &get,
                "OPENENGAGE_QUEUE_MAX_BYTES",
                DEFAULT_QUEUE_MAX_BYTES as u64,
                1,
                MAX_QUEUE_MAX_BYTES,
            )?,
        )?;
        let queue_max_items = usize_from_u64(
            "OPENENGAGE_QUEUE_MAX_ITEMS",
            parse_u64_key(
                &get,
                "OPENENGAGE_QUEUE_MAX_ITEMS",
                DEFAULT_QUEUE_MAX_ITEMS as u64,
                1,
                MAX_QUEUE_MAX_ITEMS,
            )?,
        )?;
        let claim_batch_size = usize_from_u64(
            "OPENENGAGE_CLAIM_BATCH_SIZE",
            parse_u64_key(
                &get,
                "OPENENGAGE_CLAIM_BATCH_SIZE",
                DEFAULT_CLAIM_BATCH_SIZE as u64,
                1,
                MAX_BATCH_SIZE as u64,
            )?,
        )?;

        let analytics_memory_limit_bytes = usize_from_u64(
            "OPENENGAGE_ANALYTICS_MEMORY_LIMIT_MB",
            parse_u64_key(
                &get,
                "OPENENGAGE_ANALYTICS_MEMORY_LIMIT_MB",
                DEFAULT_ANALYTICS_MEMORY_MB,
                1,
                MAX_LIMIT_MB,
            )?
            .checked_mul(MIB)
            .ok_or_else(|| {
                invalid(
                    "OPENENGAGE_ANALYTICS_MEMORY_LIMIT_MB",
                    "limit overflows bytes",
                )
            })?,
        )?;
        let analytics_query_timeout_ms = parse_u64_key(
            &get,
            "OPENENGAGE_ANALYTICS_QUERY_TIMEOUT_MS",
            DEFAULT_ANALYTICS_QUERY_TIMEOUT_MS,
            1,
            MAX_ANALYTICS_QUERY_TIMEOUT_MS,
        )?;
        let analytics_max_result_rows = usize_from_u64(
            "OPENENGAGE_ANALYTICS_MAX_RESULT_ROWS",
            parse_u64_key(
                &get,
                "OPENENGAGE_ANALYTICS_MAX_RESULT_ROWS",
                DEFAULT_ANALYTICS_MAX_RESULT_ROWS,
                1,
                MAX_ANALYTICS_MAX_RESULT_ROWS,
            )?,
        )?;
        let analytics_max_result_bytes = usize_from_u64(
            "OPENENGAGE_ANALYTICS_MAX_RESULT_BYTES",
            parse_u64_key(
                &get,
                "OPENENGAGE_ANALYTICS_MAX_RESULT_BYTES",
                DEFAULT_ANALYTICS_MAX_RESULT_BYTES,
                1,
                MAX_ANALYTICS_BOUND_BYTES,
            )?,
        )?;
        let analytics_cache_ttl_ms = parse_u64_key(
            &get,
            "OPENENGAGE_ANALYTICS_CACHE_TTL_MS",
            DEFAULT_ANALYTICS_CACHE_TTL_MS,
            0,
            MAX_ANALYTICS_CACHE_TTL_MS,
        )?;
        let analytics_cache_max_entries = usize_from_u64(
            "OPENENGAGE_ANALYTICS_CACHE_MAX_ENTRIES",
            parse_u64_key(
                &get,
                "OPENENGAGE_ANALYTICS_CACHE_MAX_ENTRIES",
                DEFAULT_ANALYTICS_CACHE_MAX_ENTRIES,
                1,
                MAX_ANALYTICS_CACHE_MAX_ENTRIES,
            )?,
        )?;
        let analytics_cache_max_bytes = usize_from_u64(
            "OPENENGAGE_ANALYTICS_CACHE_MAX_BYTES",
            parse_u64_key(
                &get,
                "OPENENGAGE_ANALYTICS_CACHE_MAX_BYTES",
                DEFAULT_ANALYTICS_CACHE_MAX_BYTES,
                1,
                MAX_ANALYTICS_BOUND_BYTES,
            )?,
        )?;
        let analytics_max_pg_scan_rows = usize_from_u64(
            "OPENENGAGE_ANALYTICS_MAX_PG_SCAN_ROWS",
            parse_u64_key(
                &get,
                "OPENENGAGE_ANALYTICS_MAX_PG_SCAN_ROWS",
                DEFAULT_ANALYTICS_MAX_PG_SCAN_ROWS,
                1,
                MAX_ANALYTICS_PG_SCAN_ROWS,
            )?,
        )?;
        let search_builder_memory_bytes = usize_from_u64(
            "OPENENGAGE_SEARCH_BUILDER_MEMORY_MB",
            parse_u64_key(
                &get,
                "OPENENGAGE_SEARCH_BUILDER_MEMORY_MB",
                DEFAULT_SEARCH_BUILDER_MEMORY_MB,
                1,
                MAX_LIMIT_MB,
            )?
            .checked_mul(MIB)
            .ok_or_else(|| {
                invalid(
                    "OPENENGAGE_SEARCH_BUILDER_MEMORY_MB",
                    "limit overflows bytes",
                )
            })?,
        )?;
        let decompression_enabled = parse_bool_key(
            &get,
            "OPENENGAGE_DECOMPRESSION_ENABLED",
            false,
        )?;
        let decompression_max_bytes = usize_from_u64(
            "OPENENGAGE_DECOMPRESSION_MAX_BYTES",
            parse_u64_key(
                &get,
                "OPENENGAGE_DECOMPRESSION_MAX_BYTES",
                DEFAULT_DECOMPRESSION_MAX_BYTES as u64,
                1,
                MAX_QUEUE_MAX_BYTES,
            )?,
        )?;

        if role.runs_workers() {
            let batch_bytes = claim_batch_size.checked_mul(MAX_PAYLOAD_BYTES).ok_or_else(
                || {
                    invalid(
                        "OPENENGAGE_CLAIM_BATCH_SIZE",
                        "batch byte estimate overflows",
                    )
                },
            )?;
            if queue_max_bytes < batch_bytes {
                return Err(invalid(
                    "OPENENGAGE_QUEUE_MAX_BYTES",
                    format!(
                        "{queue_max_bytes} must be at least {batch_bytes} \
                         (OPENENGAGE_CLAIM_BATCH_SIZE={claim_batch_size} * {MAX_PAYLOAD_BYTES} bytes)"
                    ),
                ));
            }
            if queue_max_items < claim_batch_size {
                return Err(invalid(
                    "OPENENGAGE_QUEUE_MAX_ITEMS",
                    format!(
                        "{queue_max_items} must be at least \
                         OPENENGAGE_CLAIM_BATCH_SIZE={claim_batch_size}"
                    ),
                ));
            }
        }

        let scheduler = parse_scheduler(&get)?;

        Ok(Self {
            max_connections,
            acquire_timeout_ms,
            pools: RoleBudgets {
                api: RoleBudgetConfig {
                    max_conns: sizes[0],
                    session: api_session,
                },
                worker: RoleBudgetConfig {
                    max_conns: sizes[1],
                    session: worker_session,
                },
                analytics: RoleBudgetConfig {
                    max_conns: sizes[2],
                    session: analytics_session,
                },
                compaction: RoleBudgetConfig {
                    max_conns: sizes[3],
                    session: compaction_session,
                },
            },
            queue_max_bytes,
            queue_max_items,
            claim_batch_size,
            analytics_memory_limit_bytes,
            analytics_temp_limit_kb,
            analytics_query_timeout_ms,
            analytics_max_result_rows,
            analytics_max_result_bytes,
            analytics_cache_ttl_ms,
            analytics_cache_max_entries,
            analytics_cache_max_bytes,
            analytics_max_pg_scan_rows,
            search_builder_memory_bytes,
            decompression_enabled,
            decompression_max_bytes,
            pools_autoscaled,
            scheduler,
        })
    }
}

fn admission_max_key(class: &'static str, tenant: bool) -> &'static str {
    ADMISSION_KEYS
        .iter()
        .find(|keys| keys.class.as_str() == class)
        .map(|keys| {
            if tenant {
                keys.max_tenant_concurrent
            } else {
                keys.max_concurrent
            }
        })
        .unwrap_or(SCHEDULER_DISABLED_KEY)
}

/// Map scheduler validation failures to the offending environment key.
pub fn map_scheduler_error(error: SchedulerConfigError) -> ConfigError {
    let key = match &error {
        SchedulerConfigError::InvalidMaxConcurrent { class } => {
            admission_max_key(class, false)
        }
        SchedulerConfigError::InvalidTenantConcurrent { class }
        | SchedulerConfigError::TenantExceedsGlobal { class, .. } => {
            admission_max_key(class, true)
        }
        SchedulerConfigError::InvalidDefaultWeight => FAIRNESS_TENANT_WEIGHT_KEY,
        SchedulerConfigError::InvalidTenantWeight | SchedulerConfigError::InvalidTenantId => {
            FAIRNESS_TENANT_WEIGHTS_KEY
        }
        SchedulerConfigError::MaxWaitingTooLarge => ADMISSION_MAX_WAITING_KEY,
        SchedulerConfigError::InvalidRetryAfter => BACKPRESSURE_RETRY_AFTER_MS_KEY,
    };
    invalid(key, error.to_string())
}

fn parse_scheduler<R: Fn(&str) -> Option<String>>(
    get: &R,
) -> Result<SchedulerConfig, ConfigError> {
    let defaults = SchedulerConfig::default();
    let enabled = !parse_bool_key(get, SCHEDULER_DISABLED_KEY, false)?;
    let mut limits = [defaults.analytics, defaults.import, defaults.compaction];
    for keys in &ADMISSION_KEYS {
        let default_limit = defaults.limit(keys.class);
        let max_concurrent = usize_from_u64(
            keys.max_concurrent,
            parse_u64_key(
                get,
                keys.max_concurrent,
                default_limit.max_concurrent as u64,
                1,
                MAX_CLASS_CONCURRENT as u64,
            )?,
        )?;
        let max_tenant_concurrent = usize_from_u64(
            keys.max_tenant_concurrent,
            parse_u64_key(
                get,
                keys.max_tenant_concurrent,
                default_limit.max_tenant_concurrent as u64,
                1,
                MAX_CLASS_CONCURRENT as u64,
            )?,
        )?;
        if max_tenant_concurrent > max_concurrent {
            return Err(invalid(
                keys.max_tenant_concurrent,
                format!(
                    "{max_tenant_concurrent} must not exceed {}={max_concurrent}",
                    keys.max_concurrent
                ),
            ));
        }
        limits[keys.class as usize] =
            ClassLimit::new(max_concurrent, max_tenant_concurrent);
    }
    let default_tenant_weight = u32::try_from(parse_u64_key(
        get,
        FAIRNESS_TENANT_WEIGHT_KEY,
        defaults.default_tenant_weight as u64,
        1,
        MAX_TENANT_WEIGHT as u64,
    )?)
    .map_err(|_| invalid(FAIRNESS_TENANT_WEIGHT_KEY, "weight is out of range"))?;
    let tenant_weights = parse_tenant_weights(env_value(get, FAIRNESS_TENANT_WEIGHTS_KEY))?;
    let max_waiting = usize_from_u64(
        ADMISSION_MAX_WAITING_KEY,
        parse_u64_key(
            get,
            ADMISSION_MAX_WAITING_KEY,
            defaults.max_waiting as u64,
            0,
            MAX_MAX_WAITING as u64,
        )?,
    )?;
    let retry_after_ms = parse_u64_key(
        get,
        BACKPRESSURE_RETRY_AFTER_MS_KEY,
        defaults.retry_after.as_millis() as u64,
        1,
        MAX_RETRY_AFTER_MS,
    )?;
    let config = SchedulerConfig {
        enabled,
        analytics: limits[WorkClass::Analytics as usize],
        import: limits[WorkClass::Import as usize],
        compaction: limits[WorkClass::Compaction as usize],
        default_tenant_weight,
        tenant_weights,
        max_waiting,
        retry_after: Duration::from_millis(retry_after_ms),
    };
    config.validate().map_err(map_scheduler_error)?;
    Ok(config)
}

fn parse_tenant_weights(raw: Option<String>) -> Result<BTreeMap<String, u32>, ConfigError> {
    let Some(raw) = raw else {
        return Ok(BTreeMap::new());
    };
    let mut weights = BTreeMap::new();
    for entry in raw.split(',') {
        let entry = entry.trim();
        let Some((tenant, weight)) = entry.split_once('=') else {
            return Err(invalid(
                FAIRNESS_TENANT_WEIGHTS_KEY,
                "expected tenant=weight entries",
            ));
        };
        let tenant = tenant.trim();
        TenantId::new(tenant).map_err(|_| {
            invalid(
                FAIRNESS_TENANT_WEIGHTS_KEY,
                "tenant id must be non-empty, non-whitespace and at most 128 characters",
            )
        })?;
        let weight = weight.trim();
        let parsed: u32 = weight.parse().map_err(|_| {
            invalid(
                FAIRNESS_TENANT_WEIGHTS_KEY,
                format!("invalid weight '{weight}'"),
            )
        })?;
        if !(1..=MAX_TENANT_WEIGHT).contains(&parsed) {
            return Err(invalid(
                FAIRNESS_TENANT_WEIGHTS_KEY,
                format!("weight must be between 1 and {MAX_TENANT_WEIGHT}"),
            ));
        }
        if weights.insert(tenant.to_string(), parsed).is_some() {
            return Err(invalid(
                FAIRNESS_TENANT_WEIGHTS_KEY,
                "duplicate tenant weight entry",
            ));
        }
    }
    Ok(weights)
}

/// Environment key naming a role's pool budget (for startup error messages).
pub fn pool_env_key(role: Role) -> Option<&'static str> {
    WORKLOADS
        .iter()
        .find(|workload| workload.role == role)
        .map(|workload| workload.pool)
}

fn invalid(key: &'static str, detail: impl Into<String>) -> ConfigError {
    ConfigError::InvalidValue {
        key,
        detail: detail.into(),
    }
}

fn env_value<R: Fn(&str) -> Option<String>>(get: &R, key: &str) -> Option<String> {
    get(key)
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn parse_u64_raw(
    key: &'static str,
    raw: Option<String>,
    default: u64,
    min: u64,
    max: u64,
) -> Result<u64, ConfigError> {
    let Some(raw) = raw else {
        return Ok(default);
    };
    let parsed: u64 = raw.parse().map_err(|_| {
        invalid(
            key,
            format!("expected a non-negative integer, got '{raw}'"),
        )
    })?;
    if parsed < min || parsed > max {
        return Err(invalid(
            key,
            format!("{parsed} must be between {min} and {max}"),
        ));
    }
    Ok(parsed)
}

fn parse_u64_key<R: Fn(&str) -> Option<String>>(
    get: &R,
    key: &'static str,
    default: u64,
    min: u64,
    max: u64,
) -> Result<u64, ConfigError> {
    parse_u64_raw(key, env_value(get, key), default, min, max)
}

fn usize_from_u64(key: &'static str, value: u64) -> Result<usize, ConfigError> {
    usize::try_from(value).map_err(|_| invalid(key, format!("{value} is out of range")))
}

fn parse_bool_key<R: Fn(&str) -> Option<String>>(
    get: &R,
    key: &'static str,
    default: bool,
) -> Result<bool, ConfigError> {
    let Some(raw) = env_value(get, key) else {
        return Ok(default);
    };
    match raw.to_ascii_lowercase().as_str() {
        "true" | "1" => Ok(true),
        "false" | "0" => Ok(false),
        _ => Err(invalid(
            key,
            format!("expected true or false, got '{raw}'"),
        )),
    }
}

fn parse_work_mem_kb(
    key: &'static str,
    raw: Option<String>,
    default_kb: u64,
) -> Result<u64, ConfigError> {
    let Some(raw) = raw else {
        return Ok(default_kb);
    };
    let lower = raw.to_ascii_lowercase();
    let (number, multiplier) = if let Some(number) = lower.strip_suffix("kb") {
        (number, 1_u64)
    } else if let Some(number) = lower.strip_suffix("mb") {
        (number, KIB_PER_MIB)
    } else if let Some(number) = lower.strip_suffix("gb") {
        (number, KIB_PER_MIB * KIB_PER_MIB)
    } else if let Some(number) = lower.strip_suffix('k') {
        (number, 1_u64)
    } else if let Some(number) = lower.strip_suffix('m') {
        (number, KIB_PER_MIB)
    } else if let Some(number) = lower.strip_suffix('g') {
        (number, KIB_PER_MIB * KIB_PER_MIB)
    } else {
        (lower.as_str(), 1_u64)
    };
    let amount: u64 = number.trim().parse().map_err(|_| {
        invalid(
            key,
            format!("expected a size in kB/MB/GB, got '{raw}'"),
        )
    })?;
    amount
        .checked_mul(multiplier)
        .filter(|kb| *kb > 0 && *kb <= MAX_WORK_MEM_KB)
        .ok_or_else(|| {
            invalid(
                key,
                format!("'{raw}' must be between 1kB and {MAX_WORK_MEM_KB}kB"),
            )
        })
}

fn parse_override_u64<R: Fn(&str) -> Option<String>>(
    get: &R,
    role_key: &'static str,
    global_key: &'static str,
    default: u64,
    min: u64,
    max: u64,
) -> Result<u64, ConfigError> {
    if let Some(raw) = env_value(get, role_key) {
        parse_u64_raw(role_key, Some(raw), default, min, max)
    } else {
        parse_u64_raw(global_key, env_value(get, global_key), default, min, max)
    }
}

fn parse_override_work_mem<R: Fn(&str) -> Option<String>>(
    get: &R,
    role_key: &'static str,
    global_key: &'static str,
    default_kb: u64,
) -> Result<u64, ConfigError> {
    if let Some(raw) = env_value(get, role_key) {
        parse_work_mem_kb(role_key, Some(raw), default_kb)
    } else {
        parse_work_mem_kb(global_key, env_value(get, global_key), default_kb)
    }
}

fn parse_session<R: Fn(&str) -> Option<String>>(
    workload: &WorkloadKeys,
    get: &R,
    temp_file_limit_kb: Option<u64>,
) -> Result<SessionBudget, ConfigError> {
    let defaults = workload.session_default;
    let statement_timeout_ms = parse_override_u64(
        get,
        workload.statement,
        GLOBAL_STATEMENT_TIMEOUT_MS,
        defaults.statement_timeout_ms,
        1,
        MAX_TIMEOUT_MS,
    )?;
    let idle_in_transaction_timeout_ms = parse_override_u64(
        get,
        workload.idle_tx,
        GLOBAL_IDLE_TX_MS,
        defaults.idle_in_transaction_timeout_ms,
        1,
        MAX_TIMEOUT_MS,
    )?;
    let lock_timeout_ms = parse_override_u64(
        get,
        workload.lock,
        GLOBAL_LOCK_TIMEOUT_MS,
        defaults.lock_timeout_ms,
        1,
        MAX_TIMEOUT_MS,
    )?;
    let work_mem_kb = parse_override_work_mem(
        get,
        workload.work_mem,
        GLOBAL_WORK_MEM,
        defaults.work_mem_kb,
    )?;
    Ok(SessionBudget {
        statement_timeout_ms,
        idle_in_transaction_timeout_ms,
        lock_timeout_ms,
        work_mem_kb,
        temp_file_limit_kb,
    })
}

/// Proportional auto-scale for default all-in-one role pools when
/// `OPENENGAGE_DB_MAX_CONNECTIONS` is below the default sum.
fn autoscale(sizes: [u32; 4], max: u32) -> [u32; 4] {
    let total: u64 = sizes.iter().map(|size| u64::from(*size)).sum();
    let max64 = u64::from(max);
    let mut scaled = [0_u32; 4];
    let mut remainders = [(0_u64, 0_usize); 4];
    for (index, size) in sizes.iter().enumerate() {
        let numerator = u64::from(*size) * max64;
        let floor = numerator / total;
        scaled[index] = u32::try_from(floor).unwrap_or(u32::MAX).max(1);
        remainders[index] = (numerator % total, index);
    }
    let mut sum: u64 = scaled.iter().map(|size| u64::from(*size)).sum();
    while sum > max64 {
        let mut target: Option<usize> = None;
        for index in 0..scaled.len() {
            if scaled[index] > 1
                && target.is_none_or(|current| scaled[index] >= scaled[current])
            {
                target = Some(index);
            }
        }
        match target {
            Some(index) => {
                scaled[index] -= 1;
                sum -= 1;
            }
            None => break,
        }
    }
    remainders.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
    let mut cursor = 0;
    while sum < max64 {
        let index = remainders[cursor % remainders.len()].1;
        scaled[index] += 1;
        sum += 1;
        cursor += 1;
    }
    scaled
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn parse(
        role: Role,
        pairs: &[(&str, &str)],
    ) -> Result<ResourceConfig, ConfigError> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect();
        ResourceConfig::from_get(role, move |key| map.get(key).cloned())
    }

    #[test]
    fn defaults_match_role_budgets_and_session_table() {
        let cfg = parse(Role::AllInOne, &[]).unwrap();
        assert_eq!(cfg.max_connections, 20);
        assert_eq!(cfg.pools.api.max_conns, 8);
        assert_eq!(cfg.pools.worker.max_conns, 6);
        assert_eq!(cfg.pools.analytics.max_conns, 4);
        assert_eq!(cfg.pools.compaction.max_conns, 2);
        assert!(!cfg.pools_autoscaled);
        assert_eq!(cfg.acquire_timeout_ms, 5_000);
        assert_eq!(cfg.queue_max_bytes, 64 * 1024 * 1024);
        assert_eq!(cfg.queue_max_items, 1_024);
        assert_eq!(cfg.claim_batch_size, 50);
        assert_eq!(cfg.analytics_memory_limit_bytes, 256 * 1024 * 1024);
        assert_eq!(cfg.analytics_temp_limit_kb, 1024 * 1024);
        assert_eq!(cfg.search_builder_memory_bytes, 64 * 1024 * 1024);
        assert!(!cfg.decompression_enabled);
        assert_eq!(cfg.decompression_max_bytes, 16 * 1024 * 1024);

        assert_eq!(cfg.pools.api.session.statement_timeout_ms, 5_000);
        assert_eq!(cfg.pools.api.session.idle_in_transaction_timeout_ms, 10_000);
        assert_eq!(cfg.pools.api.session.lock_timeout_ms, 2_000);
        assert_eq!(cfg.pools.api.session.work_mem_kb, 4 * 1024);
        assert_eq!(cfg.pools.worker.session.statement_timeout_ms, 30_000);
        assert_eq!(cfg.pools.worker.session.idle_in_transaction_timeout_ms, 30_000);
        assert_eq!(cfg.pools.worker.session.lock_timeout_ms, 5_000);
        assert_eq!(cfg.pools.worker.session.work_mem_kb, 8 * 1024);
        assert_eq!(cfg.pools.analytics.session.statement_timeout_ms, 60_000);
        assert_eq!(
            cfg.pools.analytics.session.idle_in_transaction_timeout_ms,
            60_000
        );
        assert_eq!(cfg.pools.analytics.session.lock_timeout_ms, 2_000);
        assert_eq!(cfg.pools.analytics.session.work_mem_kb, 64 * 1024);
        assert_eq!(
            cfg.pools.analytics.session.temp_file_limit_kb,
            Some(1024 * 1024)
        );
        assert_eq!(cfg.pools.compaction.session.statement_timeout_ms, 300_000);
        assert_eq!(
            cfg.pools.compaction.session.idle_in_transaction_timeout_ms,
            120_000
        );
        assert_eq!(cfg.pools.compaction.session.lock_timeout_ms, 10_000);
        assert_eq!(cfg.pools.compaction.session.work_mem_kb, 64 * 1024);

        let worker_budget = cfg.pool_budget(Role::Worker).unwrap();
        assert_eq!(worker_budget.max_conns, 6);
        assert_eq!(
            worker_budget.acquire_timeout,
            Duration::from_millis(5_000)
        );
        assert!(cfg.pool_budget(Role::AllInOne).is_none());
    }

    #[test]
    fn blank_values_are_treated_as_unset() {
        let cfg = parse(
            Role::AllInOne,
            &[
                ("OPENENGAGE_DB_MAX_CONNECTIONS", "   "),
                ("OPENENGAGE_DB_POOL_API", ""),
                ("OPENENGAGE_QUEUE_MAX_ITEMS", " "),
            ],
        )
        .unwrap();
        assert_eq!(cfg.max_connections, 20);
        assert_eq!(cfg.pools.api.max_conns, 8);
        assert_eq!(cfg.queue_max_items, 1024);
    }

    #[test]
    fn per_role_session_overrides_global_and_global_overrides_default() {
        let cfg = parse(
            Role::AllInOne,
            &[
                ("OPENENGAGE_DB_STATEMENT_TIMEOUT_MS", "9000"),
                ("OPENENGAGE_DB_WORKER_STATEMENT_TIMEOUT_MS", "7000"),
                ("OPENENGAGE_DB_WORK_MEM", "16MB"),
                ("OPENENGAGE_DB_ANALYTICS_WORK_MEM", "128MB"),
                ("OPENENGAGE_DB_API_IDLE_TX_MS", "2500"),
            ],
        )
        .unwrap();
        assert_eq!(cfg.pools.api.session.statement_timeout_ms, 9_000);
        assert_eq!(cfg.pools.worker.session.statement_timeout_ms, 7_000);
        assert_eq!(cfg.pools.compaction.session.statement_timeout_ms, 9_000);
        assert_eq!(cfg.pools.api.session.work_mem_kb, 16 * 1024);
        assert_eq!(cfg.pools.analytics.session.work_mem_kb, 128 * 1024);
        assert_eq!(
            cfg.pools.api.session.idle_in_transaction_timeout_ms,
            2_500
        );
    }

    #[test]
    fn work_mem_accepts_kb_mb_gb_and_rejects_bad_sizes_naming_key() {
        for (raw, expected_kb) in [
            ("2048", 2048),
            ("512kB", 512),
            ("4MB", 4 * 1024),
            ("1GB", 1024 * 1024),
        ] {
            let cfg = parse(Role::ServeApi, &[("OPENENGAGE_DB_API_WORK_MEM", raw)]).unwrap();
            assert_eq!(cfg.pools.api.session.work_mem_kb, expected_kb, "{raw}");
        }
        let error = parse(
            Role::ServeApi,
            &[("OPENENGAGE_DB_API_WORK_MEM", "4XB")],
        )
        .unwrap_err();
        assert!(error.to_string().contains("OPENENGAGE_DB_API_WORK_MEM"));
        let error = parse(
            Role::ServeApi,
            &[("OPENENGAGE_DB_API_WORK_MEM", "0MB")],
        )
        .unwrap_err();
        assert!(error.to_string().contains("OPENENGAGE_DB_API_WORK_MEM"));
    }

    #[test]
    fn invalid_scalar_values_name_the_key() {
        for (key, value, role) in [
            ("OPENENGAGE_DB_POOL_API", "zero", Role::AllInOne),
            ("OPENENGAGE_DB_POOL_API", "0", Role::AllInOne),
            ("OPENENGAGE_DB_ACQUIRE_TIMEOUT_MS", "0", Role::AllInOne),
            ("OPENENGAGE_CLAIM_BATCH_SIZE", "0", Role::AllInOne),
            ("OPENENGAGE_CLAIM_BATCH_SIZE", "1001", Role::AllInOne),
            ("OPENENGAGE_QUEUE_MAX_ITEMS", "nope", Role::AllInOne),
            ("OPENENGAGE_ANALYTICS_MEMORY_LIMIT_MB", "-1", Role::AllInOne),
            ("OPENENGAGE_SEARCH_BUILDER_MEMORY_MB", "0", Role::AllInOne),
            ("OPENENGAGE_DECOMPRESSION_ENABLED", "maybe", Role::AllInOne),
            (
                "OPENENGAGE_DECOMPRESSION_MAX_BYTES",
                "0",
                Role::AllInOne,
            ),
        ] {
            let error = parse(role, &[(key, value)]).unwrap_err();
            assert!(
                error.to_string().contains(key),
                "{key}={value}: {error}"
            );
        }
    }

    #[test]
    fn all_in_one_rejects_explicit_pool_sum_above_max_naming_keys() {
        let error = parse(
            Role::AllInOne,
            &[
                ("OPENENGAGE_DB_MAX_CONNECTIONS", "10"),
                ("OPENENGAGE_DB_POOL_API", "8"),
            ],
        )
        .unwrap_err();
        let message = error.to_string();
        assert!(message.contains("OPENENGAGE_DB_MAX_CONNECTIONS"), "{message}");
        assert!(message.contains("OPENENGAGE_DB_POOL_WORKER"), "{message}");
    }

    #[test]
    fn all_in_one_autoscales_defaults_when_max_is_lower() {
        let cfg = parse(
            Role::AllInOne,
            &[("OPENENGAGE_DB_MAX_CONNECTIONS", "10")],
        )
        .unwrap();
        assert!(cfg.pools_autoscaled);
        let sum = cfg.pools.api.max_conns
            + cfg.pools.worker.max_conns
            + cfg.pools.analytics.max_conns
            + cfg.pools.compaction.max_conns;
        assert_eq!(sum, 10);
        assert_eq!(
            (
                cfg.pools.api.max_conns,
                cfg.pools.worker.max_conns,
                cfg.pools.analytics.max_conns,
                cfg.pools.compaction.max_conns
            ),
            (4, 3, 2, 1)
        );

        let cfg = parse(
            Role::AllInOne,
            &[("OPENENGAGE_DB_MAX_CONNECTIONS", "5")],
        )
        .unwrap();
        assert!(cfg.pools_autoscaled);
        assert_eq!(
            cfg.pools.api.max_conns
                + cfg.pools.worker.max_conns
                + cfg.pools.analytics.max_conns
                + cfg.pools.compaction.max_conns,
            5
        );
        assert!(cfg.pools.api.max_conns >= 1);
        assert!(cfg.pools.compaction.max_conns >= 1);

        let error = parse(
            Role::AllInOne,
            &[("OPENENGAGE_DB_MAX_CONNECTIONS", "3")],
        )
        .unwrap_err();
        assert!(error.to_string().contains("OPENENGAGE_DB_MAX_CONNECTIONS"));
    }

    #[test]
    fn separate_role_mode_uses_its_pool_without_all_in_one_sum_check() {
        let cfg = parse(
            Role::Worker,
            &[
                ("OPENENGAGE_DB_MAX_CONNECTIONS", "5"),
                ("OPENENGAGE_DB_POOL_WORKER", "7"),
            ],
        )
        .unwrap();
        assert_eq!(cfg.pools.worker.max_conns, 7);
        assert!(!cfg.pools_autoscaled);

        let error = parse(
            Role::AllInOne,
            &[
                ("OPENENGAGE_DB_MAX_CONNECTIONS", "5"),
                ("OPENENGAGE_DB_POOL_WORKER", "7"),
            ],
        )
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("OPENENGAGE_DB_MAX_CONNECTIONS")
        );
    }

    #[test]
    fn worker_queue_budget_must_cover_claim_batch() {
        let error = parse(
            Role::Worker,
            &[
                ("OPENENGAGE_CLAIM_BATCH_SIZE", "50"),
                ("OPENENGAGE_QUEUE_MAX_ITEMS", "49"),
            ],
        )
        .unwrap_err();
        assert!(error.to_string().contains("OPENENGAGE_QUEUE_MAX_ITEMS"));

        let error = parse(
            Role::Worker,
            &[
                ("OPENENGAGE_CLAIM_BATCH_SIZE", "50"),
                ("OPENENGAGE_QUEUE_MAX_BYTES", "100"),
            ],
        )
        .unwrap_err();
        assert!(error.to_string().contains("OPENENGAGE_QUEUE_MAX_BYTES"));

        let cfg = parse(
            Role::Worker,
            &[
                ("OPENENGAGE_CLAIM_BATCH_SIZE", "2"),
                ("OPENENGAGE_QUEUE_MAX_BYTES", "131072"),
                ("OPENENGAGE_QUEUE_MAX_ITEMS", "2"),
            ],
        )
        .unwrap();
        assert_eq!(cfg.claim_batch_size, 2);

        // API-only processes do not admit worker claims.
        assert!(parse(
            Role::ServeApi,
            &[
                ("OPENENGAGE_CLAIM_BATCH_SIZE", "50"),
                ("OPENENGAGE_QUEUE_MAX_ITEMS", "10"),
                ("OPENENGAGE_QUEUE_MAX_BYTES", "10"),
            ],
        )
        .is_ok());
    }

    #[test]
    fn decompression_and_analytics_limits_parse() {
        let cfg = parse(
            Role::Analytics,
            &[
                ("OPENENGAGE_DECOMPRESSION_ENABLED", "true"),
                ("OPENENGAGE_DECOMPRESSION_MAX_BYTES", "1048576"),
                ("OPENENGAGE_ANALYTICS_MEMORY_LIMIT_MB", "512"),
                ("OPENENGAGE_ANALYTICS_TEMP_MB", "2048"),
            ],
        )
        .unwrap();
        assert!(cfg.decompression_enabled);
        assert_eq!(cfg.decompression_max_bytes, 1_048_576);
        assert_eq!(cfg.analytics_memory_limit_bytes, 512 * 1024 * 1024);
        assert_eq!(cfg.analytics_temp_limit_kb, 2048 * 1024);
        assert_eq!(
            cfg.pools.analytics.session.temp_file_limit_kb,
            Some(2048 * 1024)
        );
    }

    #[test]
    fn scheduler_config_defaults_parse_and_reject_bad_values() {
        let cfg = parse(Role::AllInOne, &[]).unwrap();
        assert!(cfg.scheduler.enabled);
        assert_eq!(cfg.scheduler.analytics, ClassLimit::new(2, 2));
        assert_eq!(cfg.scheduler.import, ClassLimit::new(2, 2));
        assert_eq!(cfg.scheduler.compaction, ClassLimit::new(1, 1));
        assert_eq!(cfg.scheduler.default_tenant_weight, 1);
        assert_eq!(cfg.scheduler.max_waiting, 256);
        assert_eq!(cfg.scheduler.retry_after, Duration::from_secs(1));

        let cfg = parse(
            Role::AllInOne,
            &[
                ("OPENENGAGE_SCHEDULER_DISABLED", "true"),
                ("OPENENGAGE_ADMISSION_ANALYTICS_MAX_CONCURRENT", "4"),
                (
                    "OPENENGAGE_ADMISSION_ANALYTICS_MAX_TENANT_CONCURRENT",
                    "2",
                ),
                ("OPENENGAGE_ADMISSION_COMPACTION_MAX_CONCURRENT", "2"),
                (
                    "OPENENGAGE_ADMISSION_COMPACTION_MAX_TENANT_CONCURRENT",
                    "1",
                ),
                ("OPENENGAGE_FAIRNESS_TENANT_WEIGHT", "2"),
                ("OPENENGAGE_FAIRNESS_TENANT_WEIGHTS", "noisy=3,quiet=1"),
                ("OPENENGAGE_ADMISSION_MAX_WAITING", "16"),
                ("OPENENGAGE_BACKPRESSURE_RETRY_AFTER_MS", "250"),
            ],
        )
        .unwrap();
        assert!(!cfg.scheduler.enabled);
        assert_eq!(cfg.scheduler.analytics, ClassLimit::new(4, 2));
        assert_eq!(cfg.scheduler.compaction, ClassLimit::new(2, 1));
        assert_eq!(cfg.scheduler.default_tenant_weight, 2);
        assert_eq!(cfg.scheduler.tenant_weights.get("noisy"), Some(&3));
        assert_eq!(cfg.scheduler.max_waiting, 16);
        assert_eq!(cfg.scheduler.retry_after, Duration::from_millis(250));

        let err = parse(
            Role::AllInOne,
            &[("OPENENGAGE_ADMISSION_ANALYTICS_MAX_TENANT_CONCURRENT", "3")],
        )
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("OPENENGAGE_ADMISSION_ANALYTICS_MAX_TENANT_CONCURRENT"),
            "{err}"
        );
        let err = parse(
            Role::AllInOne,
            &[("OPENENGAGE_FAIRNESS_TENANT_WEIGHTS", "noisy=3,noisy=2")],
        )
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("OPENENGAGE_FAIRNESS_TENANT_WEIGHTS"),
            "{err}"
        );
        let err = parse(
            Role::AllInOne,
            &[("OPENENGAGE_BACKPRESSURE_RETRY_AFTER_MS", "0")],
        )
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("OPENENGAGE_BACKPRESSURE_RETRY_AFTER_MS"),
            "{err}"
        );
    }

    #[test]
    fn analytics_query_limits_parse_and_reject_bad_values() {
        let defaults = parse(Role::AllInOne, &[]).unwrap();
        assert_eq!(defaults.analytics_query_timeout_ms, 10_000);
        assert_eq!(defaults.analytics_max_result_rows, 10_000);
        assert_eq!(defaults.analytics_max_result_bytes, 8 * 1024 * 1024);
        assert_eq!(defaults.analytics_cache_ttl_ms, 15_000);
        assert_eq!(defaults.analytics_cache_max_entries, 64);
        assert_eq!(defaults.analytics_cache_max_bytes, 16 * 1024 * 1024);
        assert_eq!(defaults.analytics_max_pg_scan_rows, 100_000);

        let cfg = parse(
            Role::AllInOne,
            &[
                ("OPENENGAGE_ANALYTICS_QUERY_TIMEOUT_MS", "500"),
                ("OPENENGAGE_ANALYTICS_MAX_RESULT_ROWS", "25"),
                ("OPENENGAGE_ANALYTICS_MAX_RESULT_BYTES", "1024"),
                ("OPENENGAGE_ANALYTICS_CACHE_TTL_MS", "0"),
                ("OPENENGAGE_ANALYTICS_CACHE_MAX_ENTRIES", "2"),
                ("OPENENGAGE_ANALYTICS_CACHE_MAX_BYTES", "2048"),
                ("OPENENGAGE_ANALYTICS_MAX_PG_SCAN_ROWS", "50"),
            ],
        )
        .unwrap();
        assert_eq!(cfg.analytics_query_timeout_ms, 500);
        assert_eq!(cfg.analytics_max_result_rows, 25);
        assert_eq!(cfg.analytics_max_result_bytes, 1024);
        assert_eq!(cfg.analytics_cache_ttl_ms, 0);
        assert_eq!(cfg.analytics_cache_max_entries, 2);
        assert_eq!(cfg.analytics_cache_max_bytes, 2048);
        assert_eq!(cfg.analytics_max_pg_scan_rows, 50);

        for (key, value) in [
            ("OPENENGAGE_ANALYTICS_QUERY_TIMEOUT_MS", "0"),
            ("OPENENGAGE_ANALYTICS_QUERY_TIMEOUT_MS", "30001"),
            ("OPENENGAGE_ANALYTICS_MAX_RESULT_ROWS", "0"),
            ("OPENENGAGE_ANALYTICS_MAX_RESULT_BYTES", "0"),
            ("OPENENGAGE_ANALYTICS_CACHE_TTL_MS", "3600001"),
            ("OPENENGAGE_ANALYTICS_CACHE_MAX_ENTRIES", "0"),
            ("OPENENGAGE_ANALYTICS_CACHE_MAX_BYTES", "0"),
            ("OPENENGAGE_ANALYTICS_MAX_PG_SCAN_ROWS", "0"),
        ] {
            let error = parse(Role::AllInOne, &[(key, value)]).unwrap_err();
            assert!(error.to_string().contains(key), "{key}={value}: {error}");
        }
    }

    #[test]
    fn autoscale_never_exceeds_max_and_keeps_each_role_nonzero() {
        for max in 4..20_u32 {
            let scaled = autoscale([8, 6, 4, 2], max);
            assert_eq!(scaled.iter().sum::<u32>(), max, "max={max}");
            assert!(scaled.iter().all(|size| *size >= 1), "max={max}");
        }
        assert_eq!(autoscale([8, 6, 4, 2], 5), [2, 1, 1, 1]);
    }
}
