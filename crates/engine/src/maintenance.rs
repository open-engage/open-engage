//! Periodic maintenance owned by the app worker: daily events partitions
//! (02-schema-notes §3.3). This keeps future partitions present and drains the
//! DEFAULT partition; raw partition expiry is owned solely by the retention
//! lifecycle (`crates/storage/src/retention.rs`).

use chrono::{Duration, Utc};
use sqlx::PgPool;

use open_engage_storage::backfill::{BackfillConfig, BackfillJob, BackfillMode, BackfillProgress};
use open_engage_storage::compaction::{
    CompactionConfig, CompactionJobKind, CompactionRunReport, SealOutcome,
};
use open_engage_storage::lifecycle::{LifecycleError, PgCompactionScheduler, ScheduleBudget};
use open_engage_storage::maintenance::{
    DefaultPartitionAlert, HorizonPolicy, MovedPartition, PartitionMaintenance,
};
use open_engage_storage::retention::{
    LifecycleJob, LifecycleReport, RetentionConfig, RetentionError,
};

use crate::EngineError;

pub const PARTITION_HORIZON_ENV: &str = "OPENENGAGE_PARTITION_HORIZON_DAYS";
pub const PARTITION_MAX_DEFAULT_MOVES_ENV: &str = "OPENENGAGE_PARTITION_MAX_DEFAULT_MOVES";

#[derive(Debug, Clone, Default)]
pub struct PartitionTickReport {
    pub created: Vec<String>,
    pub moved_from_default: Vec<MovedPartition>,
    pub default_alert: Option<DefaultPartitionAlert>,
}

fn env_i64(name: &str, default: i64) -> Result<i64, EngineError> {
    match std::env::var(name) {
        Ok(raw) if !raw.trim().is_empty() => raw.trim().parse().map_err(|_| {
            EngineError::InvalidInput(format!(
                "partition_config_invalid: {name} must be an integer"
            ))
        }),
        _ => Ok(default),
    }
}

/// Partition maintenance tick entry point: deterministic FMT-005 pre-create
/// horizon and DEFAULT drain/alert. Expired partition deletion is intentionally
/// not performed here; `ops.retention_*` jobs own all retention deletion.
pub async fn maintain_event_partitions(pool: &PgPool) -> Result<PartitionTickReport, EngineError> {
    let policy = PartitionMaintenance::policy(pool)
        .await
        .map_err(EngineError::Storage)?;
    let today = Utc::now().date_naive();
    let horizon_days = env_i64(PARTITION_HORIZON_ENV, policy.horizon_days)?;
    let max_default_moves = env_i64(PARTITION_MAX_DEFAULT_MOVES_ENV, policy.max_default_moves)?;
    let horizon = PartitionMaintenance::ensure_horizon(
        pool,
        HorizonPolicy {
            today,
            horizon_days,
            max_default_moves,
        },
    )
    .await
    .map_err(EngineError::Storage)?;
    Ok(PartitionTickReport {
        created: horizon.created,
        moved_from_default: horizon.moved_from_default,
        default_alert: horizon.default_alert,
    })
}

const OPENENGAGE_COMPACTION_ENABLED: &str = "OPENENGAGE_COMPACTION_ENABLED";
const OPENENGAGE_COMPACTION_WINDOW_WIDTH: &str = "OPENENGAGE_COMPACTION_WINDOW_WIDTH";
const OPENENGAGE_COMPACTION_SEAL_DELAY: &str = "OPENENGAGE_COMPACTION_SEAL_DELAY";
const OPENENGAGE_COMPACTION_LEASE_TTL: &str = "OPENENGAGE_COMPACTION_LEASE_TTL";
const OPENENGAGE_COMPACTION_MAX_ATTEMPTS: &str = "OPENENGAGE_COMPACTION_MAX_ATTEMPTS";
const OPENENGAGE_COMPACTION_RETRY_BACKOFF: &str = "OPENENGAGE_COMPACTION_RETRY_BACKOFF";
const OPENENGAGE_COMPACTION_DEFER_DELAY: &str = "OPENENGAGE_COMPACTION_DEFER_DELAY";
const OPENENGAGE_COMPACTION_MAX_ROWS_PER_BLOCK: &str = "OPENENGAGE_COMPACTION_MAX_ROWS_PER_BLOCK";
const OPENENGAGE_COMPACTION_MAX_BLOCK_BYTES: &str = "OPENENGAGE_COMPACTION_MAX_BLOCK_BYTES";
const OPENENGAGE_COMPACTION_MAX_UNCOMPRESSED_BYTES: &str =
    "OPENENGAGE_COMPACTION_MAX_UNCOMPRESSED_BYTES";
const OPENENGAGE_COMPACTION_CLEANUP_BATCH_ROWS: &str = "OPENENGAGE_COMPACTION_CLEANUP_BATCH_ROWS";
const OPENENGAGE_COMPACTION_ORPHAN_GRACE: &str = "OPENENGAGE_COMPACTION_ORPHAN_GRACE";
const OPENENGAGE_COMPACTION_SWEEP_LIMIT: &str = "OPENENGAGE_COMPACTION_SWEEP_LIMIT";
const OPENENGAGE_COMPACTION_HEADROOM_FRACTION: &str = "OPENENGAGE_COMPACTION_HEADROOM_FRACTION";
const OPENENGAGE_COMPACTION_HEADROOM_PATH: &str = "OPENENGAGE_COMPACTION_HEADROOM_PATH";
const OPENENGAGE_COMPACTION_MAX_JOBS_PER_RUN: &str = "OPENENGAGE_COMPACTION_MAX_JOBS_PER_RUN";
const OPENENGAGE_COMPACTION_LEVEL_RATIO: &str = "OPENENGAGE_COMPACTION_LEVEL_RATIO";
const OPENENGAGE_COMPACTION_SIZE_TIER_FANOUT: &str = "OPENENGAGE_COMPACTION_SIZE_TIER_FANOUT";
const OPENENGAGE_COMPACTION_TARGET_BLOCK_BYTES: &str = "OPENENGAGE_COMPACTION_TARGET_BLOCK_BYTES";
const OPENENGAGE_COMPACTION_MAX_MERGE_BLOCKS: &str = "OPENENGAGE_COMPACTION_MAX_MERGE_BLOCKS";
const OPENENGAGE_COMPACTION_MAX_MERGE_BYTES: &str = "OPENENGAGE_COMPACTION_MAX_MERGE_BYTES";
const OPENENGAGE_COMPACTION_RESEAL_GRACE: &str = "OPENENGAGE_COMPACTION_RESEAL_GRACE";
const OPENENGAGE_COMPACTION_MAX_RESEALS_PER_HOUR: &str =
    "OPENENGAGE_COMPACTION_MAX_RESEALS_PER_HOUR";
const OPENENGAGE_COMPACTION_RESEAL_BACKOFF_BASE: &str = "OPENENGAGE_COMPACTION_RESEAL_BACKOFF_BASE";
const OPENENGAGE_COMPACTION_RESEAL_BACKOFF_CAP: &str = "OPENENGAGE_COMPACTION_RESEAL_BACKOFF_CAP";
const OPENENGAGE_COMPACTION_MAX_CONCURRENT_JOBS: &str = "OPENENGAGE_COMPACTION_MAX_CONCURRENT_JOBS";
const OPENENGAGE_COMPACTION_MAX_BYTES_PER_SEC: &str = "OPENENGAGE_COMPACTION_MAX_BYTES_PER_SEC";
const OPENENGAGE_COMPACTION_HEADROOM_RESERVE_BYTES: &str =
    "OPENENGAGE_COMPACTION_HEADROOM_RESERVE_BYTES";
const OPENENGAGE_COMPACTION_MAX_BLOCKS_PER_TASK: &str = "OPENENGAGE_COMPACTION_MAX_BLOCKS_PER_TASK";
const OPENENGAGE_COMPACTION_PAUSED: &str = "OPENENGAGE_COMPACTION_PAUSED";

fn compaction_invalid(detail: impl AsRef<str>) -> EngineError {
    EngineError::InvalidInput(format!("compaction_config_invalid: {}", detail.as_ref()))
}

fn backfill_invalid(detail: impl AsRef<str>) -> EngineError {
    EngineError::InvalidInput(format!("backfill_config_invalid: {}", detail.as_ref()))
}

fn parse_duration_text(raw: &str) -> Result<Duration, &'static str> {
    let text = raw.trim();
    let (digits, unit_ms): (&str, i64) = if let Some(prefix) = text.strip_suffix("ms") {
        (prefix, 1)
    } else if let Some(prefix) = text.strip_suffix('s') {
        (prefix, 1_000)
    } else if let Some(prefix) = text.strip_suffix('m') {
        (prefix, 60_000)
    } else if let Some(prefix) = text.strip_suffix('h') {
        (prefix, 3_600_000)
    } else if let Some(prefix) = text.strip_suffix('d') {
        (prefix, 86_400_000)
    } else {
        return Err("must be a duration such as 30s, 5m, 1h or 1d");
    };
    if digits.is_empty() || !digits.chars().all(|ch| ch.is_ascii_digit()) {
        return Err("must be a non-negative duration");
    }
    let amount: i64 = digits.parse().map_err(|_| "is out of range")?;
    let millis = amount.checked_mul(unit_ms).ok_or("is out of range")?;
    Duration::try_milliseconds(millis).ok_or("is out of range")
}

fn parse_compaction_duration(name: &str, raw: &str) -> Result<Duration, EngineError> {
    parse_duration_text(raw).map_err(|reason| compaction_invalid(format!("{name} {reason}")))
}

fn parse_backfill_duration(name: &str, raw: &str) -> Result<Duration, EngineError> {
    parse_duration_text(raw).map_err(|reason| backfill_invalid(format!("{name} {reason}")))
}

fn duration_from_env<F: Fn(&str) -> Option<String>>(
    get: &F,
    name: &str,
    default: Duration,
) -> Result<Duration, EngineError> {
    match get(name) {
        None => Ok(default),
        Some(raw) => parse_compaction_duration(name, &raw),
    }
}

fn i32_from_env<F: Fn(&str) -> Option<String>>(
    get: &F,
    name: &str,
    default: i32,
) -> Result<i32, EngineError> {
    match get(name) {
        None => Ok(default),
        Some(raw) => raw
            .trim()
            .parse::<i32>()
            .map_err(|_| compaction_invalid(format!("{name} must be an integer"))),
    }
}

fn u32_from_env<F: Fn(&str) -> Option<String>>(
    get: &F,
    name: &str,
    default: u32,
) -> Result<u32, EngineError> {
    match get(name) {
        None => Ok(default),
        Some(raw) => raw
            .trim()
            .parse::<u32>()
            .map_err(|_| compaction_invalid(format!("{name} must be an unsigned integer"))),
    }
}

fn usize_from_env<F: Fn(&str) -> Option<String>>(
    get: &F,
    name: &str,
    default: usize,
) -> Result<usize, EngineError> {
    match get(name) {
        None => Ok(default),
        Some(raw) => raw
            .trim()
            .parse::<usize>()
            .map_err(|_| compaction_invalid(format!("{name} must be an unsigned integer"))),
    }
}

fn f64_from_env<F: Fn(&str) -> Option<String>>(
    get: &F,
    name: &str,
    default: f64,
) -> Result<f64, EngineError> {
    match get(name) {
        None => Ok(default),
        Some(raw) => raw
            .trim()
            .parse::<f64>()
            .map_err(|_| compaction_invalid(format!("{name} must be a decimal number"))),
    }
}

fn u64_from_env<F: Fn(&str) -> Option<String>>(
    get: &F,
    name: &str,
    default: u64,
) -> Result<u64, EngineError> {
    match get(name) {
        None => Ok(default),
        Some(raw) => raw
            .trim()
            .parse::<u64>()
            .map_err(|_| compaction_invalid(format!("{name} must be an unsigned integer"))),
    }
}

fn bool_from_env<F: Fn(&str) -> Option<String>>(
    get: &F,
    name: &str,
    default: bool,
) -> Result<bool, EngineError> {
    match get(name) {
        None => Ok(default),
        Some(raw) => match raw.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => Ok(true),
            "0" | "false" | "no" | "off" => Ok(false),
            _ => Err(compaction_invalid(format!("{name} must be true or false"))),
        },
    }
}

/// Build compaction config from an environment lookup with strict validation.
pub fn compaction_config_from<F: Fn(&str) -> Option<String>>(
    get: F,
) -> Result<CompactionConfig, EngineError> {
    let defaults = CompactionConfig::default();
    let config = CompactionConfig {
        window_width: duration_from_env(
            &get,
            OPENENGAGE_COMPACTION_WINDOW_WIDTH,
            defaults.window_width,
        )?,
        seal_delay: duration_from_env(&get, OPENENGAGE_COMPACTION_SEAL_DELAY, defaults.seal_delay)?,
        lease_ttl: duration_from_env(&get, OPENENGAGE_COMPACTION_LEASE_TTL, defaults.lease_ttl)?,
        max_attempts: i32_from_env(
            &get,
            OPENENGAGE_COMPACTION_MAX_ATTEMPTS,
            defaults.max_attempts,
        )?,
        retry_backoff: duration_from_env(
            &get,
            OPENENGAGE_COMPACTION_RETRY_BACKOFF,
            defaults.retry_backoff,
        )?,
        defer_delay: duration_from_env(
            &get,
            OPENENGAGE_COMPACTION_DEFER_DELAY,
            defaults.defer_delay,
        )?,
        max_rows_per_block: usize_from_env(
            &get,
            OPENENGAGE_COMPACTION_MAX_ROWS_PER_BLOCK,
            defaults.max_rows_per_block,
        )?,
        max_block_bytes: usize_from_env(
            &get,
            OPENENGAGE_COMPACTION_MAX_BLOCK_BYTES,
            defaults.max_block_bytes,
        )?,
        max_uncompressed_bytes: usize_from_env(
            &get,
            OPENENGAGE_COMPACTION_MAX_UNCOMPRESSED_BYTES,
            defaults.max_uncompressed_bytes,
        )?,
        cleanup_batch_rows: usize_from_env(
            &get,
            OPENENGAGE_COMPACTION_CLEANUP_BATCH_ROWS,
            defaults.cleanup_batch_rows,
        )?,
        orphan_grace: duration_from_env(
            &get,
            OPENENGAGE_COMPACTION_ORPHAN_GRACE,
            defaults.orphan_grace,
        )?,
        sweep_limit: usize_from_env(
            &get,
            OPENENGAGE_COMPACTION_SWEEP_LIMIT,
            defaults.sweep_limit,
        )?,
        headroom_reserve_fraction: f64_from_env(
            &get,
            OPENENGAGE_COMPACTION_HEADROOM_FRACTION,
            defaults.headroom_reserve_fraction,
        )?,
        headroom_path: get(OPENENGAGE_COMPACTION_HEADROOM_PATH).unwrap_or(defaults.headroom_path),
        max_jobs_per_run: u32_from_env(
            &get,
            OPENENGAGE_COMPACTION_MAX_JOBS_PER_RUN,
            defaults.max_jobs_per_run,
        )?,
        level_ratio: f64_from_env(
            &get,
            OPENENGAGE_COMPACTION_LEVEL_RATIO,
            defaults.level_ratio,
        )?,
        size_tier_fanout: usize_from_env(
            &get,
            OPENENGAGE_COMPACTION_SIZE_TIER_FANOUT,
            defaults.size_tier_fanout,
        )?,
        target_block_bytes: usize_from_env(
            &get,
            OPENENGAGE_COMPACTION_TARGET_BLOCK_BYTES,
            defaults.target_block_bytes,
        )?,
        max_merge_blocks: usize_from_env(
            &get,
            OPENENGAGE_COMPACTION_MAX_MERGE_BLOCKS,
            defaults.max_merge_blocks,
        )?,
        max_merge_bytes: usize_from_env(
            &get,
            OPENENGAGE_COMPACTION_MAX_MERGE_BYTES,
            defaults.max_merge_bytes,
        )?,
        reseal_grace: duration_from_env(
            &get,
            OPENENGAGE_COMPACTION_RESEAL_GRACE,
            defaults.reseal_grace,
        )?,
        max_reseals_per_hour: u32_from_env(
            &get,
            OPENENGAGE_COMPACTION_MAX_RESEALS_PER_HOUR,
            defaults.max_reseals_per_hour,
        )?,
        reseal_backoff_base: duration_from_env(
            &get,
            OPENENGAGE_COMPACTION_RESEAL_BACKOFF_BASE,
            defaults.reseal_backoff_base,
        )?,
        reseal_backoff_cap: duration_from_env(
            &get,
            OPENENGAGE_COMPACTION_RESEAL_BACKOFF_CAP,
            defaults.reseal_backoff_cap,
        )?,
        max_concurrent_jobs: u32_from_env(
            &get,
            OPENENGAGE_COMPACTION_MAX_CONCURRENT_JOBS,
            defaults.max_concurrent_jobs,
        )?,
        headroom_reserve_bytes: u64_from_env(
            &get,
            OPENENGAGE_COMPACTION_HEADROOM_RESERVE_BYTES,
            defaults.headroom_reserve_bytes,
        )?,
        max_bytes_per_sec: u64_from_env(
            &get,
            OPENENGAGE_COMPACTION_MAX_BYTES_PER_SEC,
            defaults.max_bytes_per_sec,
        )?,
        max_blocks_per_task: usize_from_env(
            &get,
            OPENENGAGE_COMPACTION_MAX_BLOCKS_PER_TASK,
            defaults.max_blocks_per_task,
        )?,
        paused: bool_from_env(&get, OPENENGAGE_COMPACTION_PAUSED, defaults.paused)?,
    };
    config
        .validate()
        .map_err(|error| compaction_invalid(error.to_string()))?;
    Ok(config)
}

/// Read compaction config from the process environment.
pub fn compaction_config() -> Result<CompactionConfig, EngineError> {
    compaction_config_from(|name| std::env::var(name).ok())
}

/// Parse the compaction feature flag; defaults off.
pub fn compaction_enabled_from<F: Fn(&str) -> Option<String>>(get: F) -> Result<bool, EngineError> {
    match get(OPENENGAGE_COMPACTION_ENABLED) {
        None => Ok(false),
        Some(raw) => match raw.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => Ok(true),
            "0" | "false" | "no" | "off" => Ok(false),
            _ => Err(compaction_invalid(format!(
                "{OPENENGAGE_COMPACTION_ENABLED} must be true or false"
            ))),
        },
    }
}

/// Read the compaction feature flag from the process environment.
pub fn compaction_enabled() -> Result<bool, EngineError> {
    compaction_enabled_from(|name| std::env::var(name).ok())
}

/// Run one bounded compaction pass when enabled by the caller.
pub async fn maintain_compaction(pool: &PgPool) -> Result<CompactionRunReport, EngineError> {
    let config = compaction_config()?;
    let max_tasks = config.max_jobs_per_run.min(1_000) as usize;
    let scheduler = PgCompactionScheduler::new(pool.clone(), config)?;
    let budget = ScheduleBudget::new(max_tasks)?;
    let (tasks, mut report) = scheduler.schedule_with_report(Utc::now(), budget).await?;
    let mut first_error: Option<EngineError> = None;
    for task in tasks {
        let kind = task.kind.as_str();
        let started = std::time::Instant::now();
        let outcome = scheduler.execute_task(&task).await;
        report
            .job_durations
            .push((kind.to_string(), "total".to_string(), started.elapsed()));
        match outcome {
            Ok(outcome) => {
                if let SealOutcome::Sealed(job_report) = &outcome {
                    for (phase, duration) in &job_report.phase_durations {
                        report
                            .job_durations
                            .push((kind.to_string(), phase.clone(), *duration));
                    }
                }
                match &outcome {
                    SealOutcome::Sealed(_) => match task.kind {
                        CompactionJobKind::Seal => report.sealed += 1,
                        CompactionJobKind::Merge => report.merged += 1,
                        CompactionJobKind::Level => report.leveled += 1,
                        CompactionJobKind::Reseal => report.resealed += 1,
                    },
                    SealOutcome::AlreadySealed { .. } => report.already_sealed += 1,
                    SealOutcome::Deferred { .. } => report.deferred += 1,
                    SealOutcome::Empty { .. } => report.empty += 1,
                }
                report.outcomes.push(outcome);
            }
            Err(LifecycleError::Paused(reason)) => {
                tracing::info!(%reason, "compaction task released while paused");
                report.deferred += 1;
            }
            Err(error) => {
                if first_error.is_none() {
                    first_error = Some(EngineError::Lifecycle(error));
                }
            }
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(report),
    }
}

const OPENENGAGE_BACKFILL_ENABLED: &str = "OPENENGAGE_BACKFILL_ENABLED";
const OPENENGAGE_BACKFILL_MODE: &str = "OPENENGAGE_BACKFILL_MODE";
const OPENENGAGE_BACKFILL_OWNER: &str = "OPENENGAGE_BACKFILL_OWNER";
const OPENENGAGE_BACKFILL_HOLD_REVIEW_DAYS: &str = "OPENENGAGE_BACKFILL_HOLD_REVIEW_DAYS";
const OPENENGAGE_BACKFILL_HOLD_AFTER_VERIFY: &str = "OPENENGAGE_BACKFILL_HOLD_AFTER_VERIFY";
const OPENENGAGE_BACKFILL_RETENTION_DAYS: &str = "OPENENGAGE_BACKFILL_RETENTION_DAYS";
const OPENENGAGE_BACKFILL_MAX_WINDOWS: &str = "OPENENGAGE_BACKFILL_MAX_WINDOWS";
const OPENENGAGE_BACKFILL_STEP_TIME_BUDGET: &str = "OPENENGAGE_BACKFILL_STEP_TIME_BUDGET";

fn backfill_duration_from_env<F: Fn(&str) -> Option<String>>(
    get: &F,
    name: &str,
    default: Duration,
) -> Result<Duration, EngineError> {
    match get(name) {
        None => Ok(default),
        Some(raw) => parse_backfill_duration(name, &raw),
    }
}

fn backfill_i64_from_env<F: Fn(&str) -> Option<String>>(
    get: &F,
    name: &str,
    default: i64,
) -> Result<i64, EngineError> {
    match get(name) {
        None => Ok(default),
        Some(raw) => raw
            .trim()
            .parse::<i64>()
            .map_err(|_| backfill_invalid(format!("{name} must be an integer"))),
    }
}

fn backfill_u32_from_env<F: Fn(&str) -> Option<String>>(
    get: &F,
    name: &str,
    default: u32,
) -> Result<u32, EngineError> {
    match get(name) {
        None => Ok(default),
        Some(raw) => raw
            .trim()
            .parse::<u32>()
            .map_err(|_| backfill_invalid(format!("{name} must be an unsigned integer"))),
    }
}

/// Build backfill config from an environment lookup with strict validation.
pub fn backfill_config_from<F: Fn(&str) -> Option<String>>(
    get: F,
) -> Result<BackfillConfig, EngineError> {
    let defaults = BackfillConfig::default();
    let mode_raw =
        get(OPENENGAGE_BACKFILL_MODE).unwrap_or_else(|| defaults.mode.as_str().to_string());
    let mode =
        BackfillMode::parse(&mode_raw).map_err(|error| backfill_invalid(error.to_string()))?;
    let compaction =
        compaction_config_from(&get).map_err(|error| backfill_invalid(error.to_string()))?;
    let config = BackfillConfig {
        mode,
        owner: get(OPENENGAGE_BACKFILL_OWNER).unwrap_or(defaults.owner),
        retention_days: backfill_i64_from_env(
            &get,
            OPENENGAGE_BACKFILL_RETENTION_DAYS,
            defaults.retention_days,
        )?,
        hold_review_days: backfill_i64_from_env(
            &get,
            OPENENGAGE_BACKFILL_HOLD_REVIEW_DAYS,
            defaults.hold_review_days,
        )?,
        hold_after_verification: backfill_duration_from_env(
            &get,
            OPENENGAGE_BACKFILL_HOLD_AFTER_VERIFY,
            defaults.hold_after_verification,
        )?,
        max_windows: backfill_u32_from_env(
            &get,
            OPENENGAGE_BACKFILL_MAX_WINDOWS,
            defaults.max_windows,
        )?,
        step_time_budget: backfill_duration_from_env(
            &get,
            OPENENGAGE_BACKFILL_STEP_TIME_BUDGET,
            defaults.step_time_budget,
        )?,
        compaction,
    };
    config
        .validate()
        .map_err(|error| backfill_invalid(error.to_string()))?;
    Ok(config)
}

/// Read backfill config from the process environment.
pub fn backfill_config() -> Result<BackfillConfig, EngineError> {
    backfill_config_from(|name| std::env::var(name).ok())
}

/// Parse the backfill feature flag; defaults off.
pub fn backfill_enabled_from<F: Fn(&str) -> Option<String>>(get: F) -> Result<bool, EngineError> {
    match get(OPENENGAGE_BACKFILL_ENABLED) {
        None => Ok(false),
        Some(raw) => match raw.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => Ok(true),
            "0" | "false" | "no" | "off" => Ok(false),
            _ => Err(backfill_invalid(format!(
                "{OPENENGAGE_BACKFILL_ENABLED} must be true or false"
            ))),
        },
    }
}

/// Read the backfill feature flag from the process environment.
pub fn backfill_enabled() -> Result<bool, EngineError> {
    backfill_enabled_from(|name| std::env::var(name).ok())
}

/// Run one bounded, resumable backfill pass when enabled by the caller.
pub async fn maintain_backfill(pool: &PgPool) -> Result<BackfillProgress, EngineError> {
    let config = backfill_config()?;
    let budget = config.budget();
    let job = BackfillJob::new(pool.clone(), config)?;
    Ok(job.step(budget).await?)
}

const OPENENGAGE_RETENTION_ENABLED: &str = "OPENENGAGE_RETENTION_ENABLED";
const OPENENGAGE_RETENTION_DRY_RUN: &str = "OPENENGAGE_RETENTION_DRY_RUN";
const OPENENGAGE_RETENTION_LEASE_TTL: &str = "OPENENGAGE_RETENTION_LEASE_TTL";
const OPENENGAGE_RETENTION_DEFER_DELAY: &str = "OPENENGAGE_RETENTION_DEFER_DELAY";
const OPENENGAGE_RETENTION_STATEMENT_TIMEOUT: &str = "OPENENGAGE_RETENTION_STATEMENT_TIMEOUT";
const OPENENGAGE_RETENTION_LOCK_TIMEOUT: &str = "OPENENGAGE_RETENTION_LOCK_TIMEOUT";
const OPENENGAGE_RETENTION_BATCH_ROWS: &str = "OPENENGAGE_RETENTION_BATCH_ROWS";
const OPENENGAGE_RETENTION_MAX_BATCHES_PER_JOB: &str = "OPENENGAGE_RETENTION_MAX_BATCHES_PER_JOB";
const OPENENGAGE_RETENTION_MAX_JOBS_PER_RUN: &str = "OPENENGAGE_RETENTION_MAX_JOBS_PER_RUN";
const OPENENGAGE_RETENTION_MAX_ATTEMPTS: &str = "OPENENGAGE_RETENTION_MAX_ATTEMPTS";
const OPENENGAGE_RETENTION_EXPORT_DIR: &str = "OPENENGAGE_RETENTION_EXPORT_DIR";
const OPENENGAGE_RETENTION_HEADROOM_PATH: &str = "OPENENGAGE_RETENTION_HEADROOM_PATH";
const OPENENGAGE_RETENTION_HEADROOM_WARN_RATIO: &str = "OPENENGAGE_RETENTION_HEADROOM_WARN_RATIO";
const OPENENGAGE_RETENTION_HEADROOM_CRITICAL_RATIO: &str =
    "OPENENGAGE_RETENTION_HEADROOM_CRITICAL_RATIO";
const OPENENGAGE_RETENTION_ACTOR: &str = "OPENENGAGE_RETENTION_ACTOR";

fn retention_invalid(detail: impl AsRef<str>) -> EngineError {
    EngineError::InvalidInput(format!("retention_config_invalid: {}", detail.as_ref()))
}

fn parse_bool_env(name: &str, raw: &str) -> Result<bool, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        _ => Err(format!("{name} must be true or false")),
    }
}

fn retention_env_duration<F: Fn(&str) -> Option<String>>(
    get: &F,
    name: &str,
    default: Duration,
) -> Result<Duration, EngineError> {
    match get(name) {
        None => Ok(default),
        Some(raw) => parse_duration_text(&raw)
            .map_err(|reason| retention_invalid(format!("{name} {reason}"))),
    }
}

fn retention_env_parse<T, F: Fn(&str) -> Option<String>>(
    get: &F,
    name: &str,
    default: T,
    expectation: &str,
) -> Result<T, EngineError>
where
    T: std::str::FromStr,
{
    match get(name) {
        None => Ok(default),
        Some(raw) => raw
            .trim()
            .parse::<T>()
            .map_err(|_| retention_invalid(format!("{name} must be {expectation}"))),
    }
}

fn retention_env_bool<F: Fn(&str) -> Option<String>>(
    get: &F,
    name: &str,
    default: bool,
) -> Result<bool, EngineError> {
    match get(name) {
        None => Ok(default),
        Some(raw) => parse_bool_env(name, &raw).map_err(retention_invalid),
    }
}

/// Build retention lifecycle config from an environment lookup with strict validation.
pub fn retention_config_from<F: Fn(&str) -> Option<String>>(
    get: F,
) -> Result<RetentionConfig, EngineError> {
    let defaults = RetentionConfig::default();
    let config = RetentionConfig {
        enabled: retention_enabled_from(&get)?,
        dry_run: retention_env_bool(&get, OPENENGAGE_RETENTION_DRY_RUN, defaults.dry_run)?,
        lease_ttl: retention_env_duration(
            &get,
            OPENENGAGE_RETENTION_LEASE_TTL,
            defaults.lease_ttl,
        )?,
        max_attempts: retention_env_parse(
            &get,
            OPENENGAGE_RETENTION_MAX_ATTEMPTS,
            defaults.max_attempts,
            "an integer",
        )?,
        defer_delay: retention_env_duration(
            &get,
            OPENENGAGE_RETENTION_DEFER_DELAY,
            defaults.defer_delay,
        )?,
        batch_rows: retention_env_parse(
            &get,
            OPENENGAGE_RETENTION_BATCH_ROWS,
            defaults.batch_rows,
            "an integer",
        )?,
        max_batches_per_job: retention_env_parse(
            &get,
            OPENENGAGE_RETENTION_MAX_BATCHES_PER_JOB,
            defaults.max_batches_per_job,
            "an unsigned integer",
        )?,
        max_jobs_per_run: retention_env_parse(
            &get,
            OPENENGAGE_RETENTION_MAX_JOBS_PER_RUN,
            defaults.max_jobs_per_run,
            "an unsigned integer",
        )?,
        statement_timeout: retention_env_duration(
            &get,
            OPENENGAGE_RETENTION_STATEMENT_TIMEOUT,
            defaults.statement_timeout,
        )?,
        lock_timeout: retention_env_duration(
            &get,
            OPENENGAGE_RETENTION_LOCK_TIMEOUT,
            defaults.lock_timeout,
        )?,
        export_dir: get(OPENENGAGE_RETENTION_EXPORT_DIR)
            .or_else(|| get("OPENENGAGE_EXPORT_DIR"))
            .unwrap_or(defaults.export_dir),
        headroom_path: get(OPENENGAGE_RETENTION_HEADROOM_PATH).unwrap_or(defaults.headroom_path),
        headroom_warn_ratio: retention_env_parse(
            &get,
            OPENENGAGE_RETENTION_HEADROOM_WARN_RATIO,
            defaults.headroom_warn_ratio,
            "a decimal number",
        )?,
        headroom_critical_ratio: retention_env_parse(
            &get,
            OPENENGAGE_RETENTION_HEADROOM_CRITICAL_RATIO,
            defaults.headroom_critical_ratio,
            "a decimal number",
        )?,
        actor: get(OPENENGAGE_RETENTION_ACTOR).unwrap_or(defaults.actor),
    };
    config
        .validate()
        .map_err(|error| retention_invalid(error.to_string()))?;
    Ok(config)
}

/// Read retention lifecycle config from the process environment.
pub fn retention_config() -> Result<RetentionConfig, EngineError> {
    retention_config_from(|name| std::env::var(name).ok())
}

/// Parse the retention feature flag; defaults off.
pub fn retention_enabled_from<F: Fn(&str) -> Option<String>>(get: F) -> Result<bool, EngineError> {
    match get(OPENENGAGE_RETENTION_ENABLED) {
        None => Ok(false),
        Some(raw) => parse_bool_env(OPENENGAGE_RETENTION_ENABLED, &raw).map_err(retention_invalid),
    }
}

/// Read the retention feature flag from the process environment.
pub fn retention_enabled() -> Result<bool, EngineError> {
    retention_enabled_from(|name| std::env::var(name).ok())
}

/// Run one bounded retention lifecycle pass; disabled config is a no-op.
pub async fn maintain_retention(pool: &PgPool) -> Result<LifecycleReport, EngineError> {
    let config = retention_config()?;
    let job = LifecycleJob::new(pool.clone(), config).map_err(map_retention_error)?;
    job.run_once(Utc::now()).await.map_err(map_retention_error)
}

fn map_retention_error(error: RetentionError) -> EngineError {
    match error {
        RetentionError::Validation { code, detail } => {
            EngineError::InvalidInput(format!("{code}: {detail}"))
        }
        RetentionError::Conflict { code } => EngineError::Conflict(code.to_string()),
        other => EngineError::Internal(other.to_string()),
    }
}
