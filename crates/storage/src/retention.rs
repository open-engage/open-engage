//! STO-007 retention lifecycle: per-data-class policies, durable resumable
//! jobs, fenced expiry of partitions/blocks/rows/export files, deletion ledger
//! and legal-hold guards. All destructive work happens in bounded transactions
//! that re-verify the lease and safety guards; dry-run only counts.

use std::collections::{BTreeMap, HashSet};
use std::path::{Component, Path, PathBuf};
use std::time::Instant;

use chrono::{DateTime, Duration, NaiveDate, NaiveTime, Utc};
use serde_json::{json, Value};
use sqlx::postgres::{PgConnection, PgPool};
use uuid::Uuid;

use crate::blocks::{
    lock_manifest, BlockError, BlockRepo, ManifestTransition, PgBlockRepo, SupersedeBlock,
};
use crate::dedupe::{
    DEDUPE_WINDOW_ENV, DEFAULT_DEDUPE_WINDOW_SECONDS, MAX_DEDUPE_WINDOW_SECONDS,
    MIN_DEDUPE_WINDOW_SECONDS,
};
use crate::durable::is_retryable_db_error;
use crate::maintenance::{lock_partitions, partition_bound};
use crate::security::{append_audit, NewAudit};
use crate::StorageError;

const STALE_LEASE_CODE: &str = "retention.stale_lease";
const DATASET_SCOPE: &str = "dataset";
pub(crate) const RETENTION_SAFETY_LOCK_NAME: &str = "openengage:retention:safety";
const RAW_MIN_SECONDS: i64 = 7 * 86_400;
const RAW_MAX_SECONDS: i64 = 90 * 86_400;
const LEGAL_FLOOR_SECONDS: i64 = 365 * 86_400;
const PROJECTION_MIN_SECONDS: i64 = 7 * 86_400;
const BLOCKED_REASONS: [&str; 7] = [
    "legal_hold",
    "erasure",
    "policy_disabled",
    "manual",
    "active_compaction",
    "blocks_present",
    "partition_held",
];

/// Drop only a canonical daily event partition after checking its held state.
/// The caller owns the transaction and holds the retention safety guard.
pub async fn drop_event_partition(
    conn: &mut PgConnection,
    name: &str,
) -> Result<(), RetentionError> {
    let digits = name.strip_prefix("events_p").ok_or_else(|| {
        RetentionError::validation("retention.invalid_partition", "invalid event partition")
    })?;
    if digits.len() != 8 || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(RetentionError::validation(
            "retention.invalid_partition",
            "invalid event partition",
        ));
    }
    let day = NaiveDate::parse_from_str(digits, "%Y%m%d").map_err(|_| {
        RetentionError::validation("retention.invalid_partition", "invalid event partition")
    })?;
    let day_start = day.and_time(NaiveTime::MIN).and_utc().timestamp();
    let day_end = day_start + 86_400;
    let cutoff = DateTime::from_timestamp(day_end, 0).ok_or_else(|| {
        RetentionError::validation("retention.invalid_partition", "invalid event partition")
    })?;
    lock_retention_safety_shared(conn).await?;
    if let Some(reason) = guard_block_reason(conn, DataClass::RawEvents, cutoff, None).await? {
        return Err(RetentionError::validation(
            "retention.partition_guarded",
            format!("event partition deletion blocked: {reason}"),
        ));
    }
    let held: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM events.partition_holds WHERE partition_name = $1)",
    )
    .bind(name)
    .fetch_one(&mut *conn)
    .await?;
    if held {
        return Err(RetentionError::validation(
            "retention.partition_held",
            "partition held for backfill",
        ));
    }
    sqlx::query(&format!("DROP TABLE IF EXISTS events.{name}"))
        .execute(&mut *conn)
        .await?;
    sqlx::query(
        "DELETE FROM analytics.projection_buckets b \
         USING analytics.projection_defs d \
         WHERE d.projection_id = b.projection_id AND d.version = b.version \
         AND (d.definition->>'bucket' = 'none' \
              OR (d.definition->>'bucket' = 'week' \
                  AND b.bucket_start > to_timestamp($1) - interval '7 days' \
                  AND b.bucket_start < to_timestamp($2)) \
              OR (d.definition->>'bucket' IN ('hour','day') \
                  AND b.bucket_start >= to_timestamp($1) \
                  AND b.bucket_start < to_timestamp($2)))",
    )
    .bind(day_start)
    .bind(day_end)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "UPDATE analytics.projection_state \
         SET watermark_floor = GREATEST(COALESCE(watermark_floor, to_timestamp($1)), to_timestamp($1)), \
             updated_at = now()",
    )
    .bind(day_end)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub(crate) async fn lock_retention_safety_shared(conn: &mut PgConnection) -> crate::Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock_shared(hashtextextended($1, 0))")
        .bind(RETENTION_SAFETY_LOCK_NAME)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

pub(crate) async fn lock_retention_safety_exclusive(conn: &mut PgConnection) -> crate::Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(RETENTION_SAFETY_LOCK_NAME)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// Canonical data classes persisted in `ops.retention_policies`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum DataClass {
    RawEvents,
    EventBlocks,
    IngestDedupe,
    EventQuarantine,
    JourneyRuns,
    JourneySignals,
    DeliveryJobsDone,
    DeliveryJobsDead,
    OutboundWebhooks,
    SegmentRuns,
    SegmentSnapshots,
    ProjectionsRollups,
    SearchSegments,
    ProviderEvents,
    SendLedger,
    ConnectorDeliveries,
    ExportFiles,
    UsageCounters,
    DeletionTombstones,
    AuditLog,
}

impl DataClass {
    /// All classes in cross-class ordering (sources before evidence tables).
    pub const ALL: [DataClass; 20] = [
        DataClass::RawEvents,
        DataClass::EventBlocks,
        DataClass::IngestDedupe,
        DataClass::EventQuarantine,
        DataClass::JourneyRuns,
        DataClass::JourneySignals,
        DataClass::DeliveryJobsDone,
        DataClass::DeliveryJobsDead,
        DataClass::OutboundWebhooks,
        DataClass::SegmentRuns,
        DataClass::SegmentSnapshots,
        DataClass::ProjectionsRollups,
        DataClass::SearchSegments,
        DataClass::ProviderEvents,
        DataClass::SendLedger,
        DataClass::ConnectorDeliveries,
        DataClass::ExportFiles,
        DataClass::UsageCounters,
        DataClass::DeletionTombstones,
        DataClass::AuditLog,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::RawEvents => "raw_events",
            Self::EventBlocks => "event_blocks",
            Self::IngestDedupe => "ingest_dedupe",
            Self::EventQuarantine => "event_quarantine",
            Self::JourneyRuns => "journey_runs",
            Self::JourneySignals => "journey_signals",
            Self::DeliveryJobsDone => "delivery_jobs_done",
            Self::DeliveryJobsDead => "delivery_jobs_dead",
            Self::OutboundWebhooks => "outbound_webhooks",
            Self::SegmentRuns => "segment_runs",
            Self::SegmentSnapshots => "segment_snapshots",
            Self::ProjectionsRollups => "projections_rollups",
            Self::SearchSegments => "search_segments",
            Self::ProviderEvents => "provider_events",
            Self::SendLedger => "send_ledger",
            Self::ConnectorDeliveries => "connector_deliveries",
            Self::ExportFiles => "export_files",
            Self::UsageCounters => "usage_counters",
            Self::DeletionTombstones => "deletion_tombstones",
            Self::AuditLog => "audit_log",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, RetentionError> {
        DataClass::ALL
            .into_iter()
            .find(|class| class.as_str() == raw)
            .ok_or_else(|| {
                RetentionError::validation("retention.invalid_data_class", "unknown data class")
            })
    }

    pub const fn default_mechanism(self) -> RetentionMechanism {
        match self {
            Self::RawEvents => RetentionMechanism::PartitionDrop,
            Self::EventBlocks => RetentionMechanism::BlockManifest,
            // Search segment reclamation needs generation pinning support. Keep
            // the class explicit and non-destructive until that contract exists.
            Self::SearchSegments => RetentionMechanism::Manual,
            Self::ExportFiles => RetentionMechanism::FileThenRow,
            _ => RetentionMechanism::BatchedDelete,
        }
    }

    /// Scheduling bucket width: hourly for short-lived classes, daily otherwise.
    pub const fn bucket_seconds(self) -> i64 {
        match self {
            Self::IngestDedupe | Self::UsageCounters => 3_600,
            _ => 86_400,
        }
    }

    pub const fn legal_floor_seconds(self) -> i64 {
        match self {
            Self::AuditLog | Self::SendLedger | Self::DeletionTombstones => LEGAL_FLOOR_SECONDS,
            _ => 0,
        }
    }
}

/// Physical expiry mechanism for a data class.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RetentionMechanism {
    PartitionDrop,
    BlockManifest,
    BatchedDelete,
    FileThenRow,
    Manual,
}

impl RetentionMechanism {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PartitionDrop => "partition_drop",
            Self::BlockManifest => "block_manifest",
            Self::BatchedDelete => "batched_delete",
            Self::FileThenRow => "file_then_row",
            Self::Manual => "manual",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, RetentionError> {
        match raw {
            "partition_drop" => Ok(Self::PartitionDrop),
            "block_manifest" => Ok(Self::BlockManifest),
            "batched_delete" => Ok(Self::BatchedDelete),
            "file_then_row" => Ok(Self::FileThenRow),
            "manual" => Ok(Self::Manual),
            _ => Err(RetentionError::validation(
                "retention.invalid_mechanism",
                "unknown retention mechanism",
            )),
        }
    }
}

/// One row of `ops.retention_policies` with durations in whole seconds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionPolicy {
    pub data_class: DataClass,
    pub retention_seconds: i64,
    pub min_retention_seconds: i64,
    pub mechanism: RetentionMechanism,
    pub enabled: bool,
    pub updated_by: String,
    pub updated_at: DateTime<Utc>,
}

/// Typed retention error with stable codes and no raw database detail.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RetentionError {
    #[error("retention validation failed ({code}): {detail}")]
    Validation { code: &'static str, detail: String },
    #[error("retention lease is stale ({code})")]
    StaleLease { code: &'static str },
    #[error("retention operation conflict ({code})")]
    Conflict { code: &'static str },
    #[error("retention database failure ({code})")]
    Database {
        code: &'static str,
        sqlstate: Option<String>,
        constraint: Option<String>,
        retryable: bool,
    },
    #[error("retention filesystem failure ({code}): {detail}")]
    Io { code: &'static str, detail: String },
}

impl RetentionError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Validation { code, .. }
            | Self::StaleLease { code }
            | Self::Conflict { code }
            | Self::Database { code, .. }
            | Self::Io { code, .. } => code,
        }
    }

    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::Database {
                retryable: true,
                ..
            } | Self::Io { .. }
        )
    }

    fn validation(code: &'static str, detail: impl Into<String>) -> Self {
        Self::Validation {
            code,
            detail: detail.into(),
        }
    }

    fn stale_lease() -> Self {
        Self::StaleLease {
            code: STALE_LEASE_CODE,
        }
    }
}

impl From<sqlx::Error> for RetentionError {
    fn from(error: sqlx::Error) -> Self {
        let retryable = is_retryable_db_error(&error);
        let (sqlstate, constraint) = match &error {
            sqlx::Error::Database(db) => (
                db.code().map(|code| code.into_owned()),
                db.constraint().map(str::to_string),
            ),
            _ => (None, None),
        };
        Self::Database {
            code: if retryable {
                "retention.database_unavailable"
            } else {
                "retention.database_error"
            },
            sqlstate,
            constraint,
            retryable,
        }
    }
}

impl From<BlockError> for RetentionError {
    fn from(error: BlockError) -> Self {
        match error {
            BlockError::Validation { code, detail } => Self::Validation { code, detail },
            BlockError::Corrupt { code, detail } => Self::Validation { code, detail },
            BlockError::NotFound { .. } => Self::validation(
                "retention.manifest_missing",
                "required manifest/block row missing",
            ),
            BlockError::Conflict { code, .. } => Self::Database {
                code,
                sqlstate: None,
                constraint: None,
                retryable: true,
            },
            BlockError::Database {
                code,
                sqlstate,
                constraint,
                retryable,
            } => Self::Database {
                code,
                sqlstate,
                constraint,
                retryable,
            },
        }
    }
}

impl From<StorageError> for RetentionError {
    fn from(error: StorageError) -> Self {
        match error {
            StorageError::Db(error) => error.into(),
            StorageError::Runtime(error) => Self::validation(
                "retention.storage_error",
                format!("durable runtime: {}", error.code()),
            ),
            other => Self::validation("retention.storage_error", other.to_string()),
        }
    }
}

/// Deployment-level retention worker configuration (env-driven in the app).
type RetentionJobCandidate = (
    Uuid,
    String,
    DateTime<Utc>,
    DateTime<Utc>,
    bool,
    Value,
    i64,
    i64,
);

#[derive(Debug, Clone, PartialEq)]
pub struct RetentionConfig {
    pub enabled: bool,
    pub dry_run: bool,
    pub lease_ttl: Duration,
    pub max_attempts: i32,
    pub defer_delay: Duration,
    pub batch_rows: i64,
    pub max_batches_per_job: u32,
    pub max_jobs_per_run: u32,
    pub statement_timeout: Duration,
    pub lock_timeout: Duration,
    pub export_dir: String,
    pub headroom_path: String,
    pub headroom_warn_ratio: f64,
    pub headroom_critical_ratio: f64,
    pub actor: String,
}

impl Default for RetentionConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            dry_run: true,
            lease_ttl: Duration::minutes(5),
            max_attempts: 5,
            defer_delay: Duration::minutes(1),
            batch_rows: 10_000,
            max_batches_per_job: 10,
            max_jobs_per_run: 10,
            statement_timeout: Duration::seconds(30),
            lock_timeout: Duration::seconds(5),
            export_dir: "./data/exports".to_string(),
            headroom_path: ".".to_string(),
            headroom_warn_ratio: 0.70,
            headroom_critical_ratio: 0.85,
            actor: "system:retention".to_string(),
        }
    }
}

impl RetentionConfig {
    pub fn validate(&self) -> Result<(), RetentionError> {
        let invalid = |detail: &str| RetentionError::validation("retention.invalid_config", detail);
        if self.lease_ttl <= Duration::zero() || self.lease_ttl > Duration::hours(1) {
            return Err(invalid("lease_ttl must be between 1 second and 1 hour"));
        }
        if self.defer_delay < Duration::zero() || self.defer_delay > Duration::hours(1) {
            return Err(invalid("defer_delay must be between 0 and 1 hour"));
        }
        if self.statement_timeout < Duration::milliseconds(1)
            || self.statement_timeout > Duration::minutes(10)
        {
            return Err(invalid("statement_timeout must be between 1ms and 10m"));
        }
        if self.lock_timeout < Duration::milliseconds(1) || self.lock_timeout > Duration::minutes(1)
        {
            return Err(invalid("lock_timeout must be between 1ms and 1m"));
        }
        if !(1..=100_000).contains(&self.batch_rows) {
            return Err(invalid("batch_rows must be between 1 and 100000"));
        }
        if !(1..=100).contains(&self.max_attempts) {
            return Err(invalid("max_attempts must be between 1 and 100"));
        }
        if !(1..=1_000).contains(&self.max_batches_per_job) {
            return Err(invalid("max_batches_per_job must be between 1 and 1000"));
        }
        if !(1..=1_000).contains(&self.max_jobs_per_run) {
            return Err(invalid("max_jobs_per_run must be between 1 and 1000"));
        }
        if !self.headroom_warn_ratio.is_finite()
            || !self.headroom_critical_ratio.is_finite()
            || self.headroom_warn_ratio <= 0.0
            || self.headroom_critical_ratio >= 1.0
            || self.headroom_warn_ratio >= self.headroom_critical_ratio
        {
            return Err(invalid(
                "headroom ratios must satisfy 0 < warn < critical < 1",
            ));
        }
        if self.export_dir.is_empty()
            || self.export_dir.len() > 1024
            || self.export_dir.contains('\0')
        {
            return Err(invalid("export_dir must be a non-empty path"));
        }
        if self.headroom_path.is_empty()
            || self.headroom_path.len() > 1024
            || self.headroom_path.contains('\0')
        {
            return Err(invalid("headroom_path must be a non-empty path"));
        }
        if self.actor.trim().is_empty() || self.actor.len() > 128 {
            return Err(invalid("actor must be 1..=128 characters"));
        }
        Ok(())
    }
}

/// Lease/fencing ownership of one claimed job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionLease {
    pub job_id: Uuid,
    pub lease_id: Uuid,
    pub fencing_token: i64,
}

/// Per-job terminal or in-progress outcome reported by `run_once`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LifecycleOutcome {
    DryRun { candidates: i64, bytes: i64 },
    Completed,
    Blocked { reason: String },
    Deferred,
    Failed { code: String },
}

/// Summary for one processed retention job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LifecycleJobReport {
    pub job_id: Uuid,
    pub data_class: DataClass,
    pub window_start: DateTime<Utc>,
    pub window_end: DateTime<Utc>,
    pub dry_run: bool,
    pub outcome: LifecycleOutcome,
    pub deleted_rows: i64,
    pub bytes_reclaimed: i64,
    pub duration_ms: u64,
}

/// Result of one `LifecycleJob::run_once` pass.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LifecycleReport {
    pub run_id: Option<Uuid>,
    pub dry_run: bool,
    pub jobs: Vec<LifecycleJobReport>,
    pub completed_jobs: u32,
    pub dry_run_jobs: u32,
    pub blocked_jobs: u32,
    pub failed_jobs: u32,
    pub deferred_jobs: u32,
}

/// Active segment/journey window that bounds raw-event retention.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveWindow {
    pub definition: String,
    pub seconds: i64,
}

/// Legal hold row over one class (or `*`) and optional subject/window.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LegalHold {
    pub hold_id: Uuid,
    pub data_class: String,
    pub subject_id: Option<String>,
    pub window_start: Option<DateTime<Utc>>,
    pub window_end: Option<DateTime<Utc>>,
    pub reason: String,
    pub created_by: String,
    pub created_at: DateTime<Utc>,
    pub released_by: Option<String>,
    pub released_at: Option<DateTime<Utc>>,
}

/// Request to place a legal hold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LegalHoldRequest {
    pub data_class: Option<DataClass>,
    pub subject_id: Option<String>,
    pub window_start: Option<DateTime<Utc>>,
    pub window_end: Option<DateTime<Utc>>,
    pub reason: String,
}

/// DB-derived retention metric snapshot (aggregate only).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RetentionMetrics {
    pub pending: Vec<(String, i64)>,
    pub deleted_rows: Vec<(String, i64)>,
    pub reclaimed_bytes: Vec<(String, i64)>,
    pub failed: Vec<(String, String, i64)>,
    pub lag_seconds: Vec<(String, f64)>,
    pub dryrun_candidates: Vec<(String, i64)>,
    pub blocked: Vec<(String, i64)>,
}

/// Reasons used for zero-filled `openengage_retention_blocked_total` series.
pub const fn blocked_reasons() -> &'static [&'static str] {
    &BLOCKED_REASONS
}

type PolicyRow = (String, i64, i64, String, bool, String, DateTime<Utc>);
type PreviewRunRow = (
    String,
    bool,
    Option<DateTime<Utc>>,
    Value,
    bool,
    Option<Uuid>,
);

fn parse_policy_row(row: PolicyRow) -> Result<RetentionPolicy, RetentionError> {
    Ok(RetentionPolicy {
        data_class: DataClass::parse(&row.0)?,
        retention_seconds: row.1,
        min_retention_seconds: row.2,
        mechanism: RetentionMechanism::parse(&row.3)?,
        enabled: row.4,
        updated_by: row.5,
        updated_at: row.6,
    })
}

const POLICY_SELECT: &str = "SELECT data_class, (EXTRACT(EPOCH FROM retention))::bigint, \
    (EXTRACT(EPOCH FROM min_retention))::bigint, mechanism, enabled, updated_by, updated_at \
    FROM ops.retention_policies ORDER BY data_class";

/// Load every configured retention policy.
pub async fn load_policies(pool: &PgPool) -> Result<Vec<RetentionPolicy>, RetentionError> {
    let rows: Vec<PolicyRow> = sqlx::query_as(POLICY_SELECT).fetch_all(pool).await?;
    rows.into_iter().map(parse_policy_row).collect()
}

/// Return the raw event window shared by ingestion validation and retention.
/// Raw event retention is intentionally configured in whole days.
pub async fn raw_event_retention_days(pool: &PgPool) -> Result<i64, RetentionError> {
    let policies = load_policies(pool).await?;
    let policy = policies
        .iter()
        .find(|policy| policy.data_class == DataClass::RawEvents)
        .ok_or_else(|| {
            RetentionError::validation(
                "retention.policy_missing",
                "missing retention policy for raw_events",
            )
        })?;
    if !(RAW_MIN_SECONDS..=RAW_MAX_SECONDS).contains(&policy.retention_seconds)
        || policy.retention_seconds % 86_400 != 0
    {
        return Err(RetentionError::validation(
            "retention.invalid_retention",
            "raw_events retention must be a whole number of days between 7 and 90",
        ));
    }
    Ok(policy.retention_seconds / 86_400)
}

async fn load_policies_locked(
    conn: &mut PgConnection,
) -> Result<Vec<RetentionPolicy>, RetentionError> {
    let rows: Vec<PolicyRow> = sqlx::query_as(&format!("{POLICY_SELECT} FOR UPDATE"))
        .fetch_all(&mut *conn)
        .await?;
    rows.into_iter().map(parse_policy_row).collect()
}

/// Parse the configured dedupe TTL strictly (invalid values are an error).
pub fn dedupe_ttl_seconds() -> Result<i64, RetentionError> {
    match std::env::var(DEDUPE_WINDOW_ENV) {
        Err(std::env::VarError::NotPresent) => Ok(DEFAULT_DEDUPE_WINDOW_SECONDS),
        Err(_) => Err(RetentionError::validation(
            "retention.invalid_dedupe_ttl",
            "dedupe TTL is not valid UTF-8",
        )),
        Ok(raw) => {
            let value: i64 = raw.trim().parse().map_err(|_| {
                RetentionError::validation(
                    "retention.invalid_dedupe_ttl",
                    "dedupe TTL must be integer seconds",
                )
            })?;
            if !(MIN_DEDUPE_WINDOW_SECONDS..=MAX_DEDUPE_WINDOW_SECONDS).contains(&value) {
                return Err(RetentionError::validation(
                    "retention.invalid_dedupe_ttl",
                    format!(
                        "dedupe TTL must be between {MIN_DEDUPE_WINDOW_SECONDS} and \
                         {MAX_DEDUPE_WINDOW_SECONDS} seconds"
                    ),
                ));
            }
            Ok(value)
        }
    }
}

fn parse_rule_duration(raw: &str) -> Option<i64> {
    let text = raw.trim();
    if text.is_empty() {
        return None;
    }
    if let Some(rest) = text.strip_prefix('P') {
        let (date_part, time_part) = match rest.split_once('T') {
            Some((date, time)) => (date, Some(time)),
            None => (rest, None),
        };
        if date_part.is_empty() && time_part.is_none_or(str::is_empty) {
            return None;
        }
        let mut total: i64 = 0;
        if !date_part.is_empty() {
            let (digits, unit) = if let Some(d) = date_part.strip_suffix('D') {
                (d, 86_400i64)
            } else {
                let w = date_part.strip_suffix('W')?;
                (w, 604_800i64)
            };
            let value: i64 = digits.parse().ok()?;
            total = total.checked_add(value.checked_mul(unit)?)?;
        }
        if let Some(time) = time_part {
            if time.is_empty() {
                return None;
            }
            let mut digits = String::new();
            for ch in time.chars() {
                if ch.is_ascii_digit() {
                    digits.push(ch);
                    continue;
                }
                let value: i64 = digits.parse().ok()?;
                digits.clear();
                let unit = match ch {
                    'H' => 3_600,
                    'M' => 60,
                    'S' => 1,
                    _ => return None,
                };
                total = total.checked_add(value.checked_mul(unit)?)?;
            }
            if !digits.is_empty() {
                return None;
            }
        }
        return (total > 0).then_some(total);
    }
    let split = text.find(|ch: char| !ch.is_ascii_digit())?;
    let (digits, unit) = text.split_at(split);
    if digits.is_empty() {
        return None;
    }
    let value: i64 = digits.parse().ok()?;
    let multiplier = match unit {
        "s" => 1i64,
        "m" => 60,
        "h" => 3_600,
        "d" => 86_400,
        "w" => 604_800,
        _ => return None,
    };
    let total = value.checked_mul(multiplier)?;
    (total > 0).then_some(total)
}

fn max_window_seconds(value: &Value) -> Option<i64> {
    fn visit(value: &Value, max: &mut Option<i64>) {
        match value {
            Value::Object(map) => {
                for (key, item) in map {
                    if matches!(key.as_str(), "window" | "timeout" | "duration") {
                        let seconds = match item {
                            Value::String(text) => parse_rule_duration(text),
                            Value::Number(number) => number
                                .as_f64()
                                .filter(|n| n.is_finite() && *n > 0.0)
                                .map(|n| n.ceil() as i64),
                            _ => None,
                        };
                        if let Some(seconds) = seconds {
                            *max = Some((*max).map_or(seconds, |current| current.max(seconds)));
                        }
                    }
                    visit(item, max);
                }
            }
            Value::Array(items) => {
                for item in items {
                    visit(item, max);
                }
            }
            _ => {}
        }
    }
    let mut max = None;
    visit(value, &mut max);
    max
}

async fn active_windows_in(conn: &mut PgConnection) -> Result<Vec<ActiveWindow>, RetentionError> {
    let mut windows = Vec::new();
    let segments: Vec<(String, Value)> = sqlx::query_as(
        "SELECT name, rule FROM segments.segment_defs \
          WHERE status = 'active' AND rule IS NOT NULL ORDER BY segment_id",
    )
    .fetch_all(&mut *conn)
    .await?;
    for (name, rule) in segments {
        if let Some(seconds) = max_window_seconds(&rule) {
            windows.push(ActiveWindow {
                definition: format!("segment:{name}"),
                seconds,
            });
        }
    }
    let journeys: Vec<(String, Value)> = sqlx::query_as(
        "SELECT d.name, r.definition \
           FROM journeys.journey_defs d \
           JOIN journeys.journey_revisions r \
             ON r.journey_id = d.journey_id AND r.version = d.active_version \
          WHERE d.status = 'active' AND d.active_version IS NOT NULL \
          ORDER BY d.journey_id",
    )
    .fetch_all(&mut *conn)
    .await?;
    for (name, definition) in journeys {
        if let Some(seconds) = max_window_seconds(&definition) {
            windows.push(ActiveWindow {
                definition: format!("journey:{name}"),
                seconds,
            });
        }
    }
    Ok(windows)
}

/// Load active segment/journey window bounds from the database.
pub async fn load_active_windows(pool: &PgPool) -> Result<Vec<ActiveWindow>, RetentionError> {
    let mut conn = pool.acquire().await?;
    active_windows_in(&mut conn).await
}

/// Validate a complete policy set against active windows, dedupe TTL and
/// class-specific floors/ranges.
pub fn validate_policy_set(
    policies: &[RetentionPolicy],
    active_windows: &[ActiveWindow],
    dedupe_ttl_seconds: i64,
) -> Result<(), RetentionError> {
    use std::collections::HashMap;
    let mut by_class: HashMap<DataClass, &RetentionPolicy> = HashMap::new();
    for policy in policies {
        if by_class.insert(policy.data_class, policy).is_some() {
            return Err(RetentionError::validation(
                "retention.policy_duplicate",
                format!("duplicate policy for {}", policy.data_class.as_str()),
            ));
        }
    }
    let mut pairs = Vec::with_capacity(policies.len());
    for class in DataClass::ALL {
        let policy = by_class.get(&class).copied().ok_or_else(|| {
            RetentionError::validation(
                "retention.policy_missing",
                format!("missing retention policy for {}", class.as_str()),
            )
        })?;
        pairs.push((class, policy));
    }
    for (class, policy) in &pairs {
        if policy.retention_seconds <= 0
            || policy.min_retention_seconds < 0
            || policy.retention_seconds < policy.min_retention_seconds
        {
            return Err(RetentionError::validation(
                "retention.invalid_retention",
                format!(
                    "{} retention must be positive whole seconds >= min_retention",
                    class.as_str()
                ),
            ));
        }
        if policy.mechanism != class.default_mechanism() {
            return Err(RetentionError::validation(
                "retention.invalid_mechanism",
                format!(
                    "{} requires mechanism {}",
                    class.as_str(),
                    class.default_mechanism().as_str()
                ),
            ));
        }
        let floor = class.legal_floor_seconds();
        if policy.retention_seconds < floor {
            return Err(RetentionError::validation(
                "retention.below_legal_floor",
                format!(
                    "{} retention must be at least {} seconds",
                    class.as_str(),
                    floor
                ),
            ));
        }
    }
    let raw = by_class[&DataClass::RawEvents];
    if !(RAW_MIN_SECONDS..=RAW_MAX_SECONDS).contains(&raw.retention_seconds) {
        return Err(RetentionError::validation(
            "retention.invalid_retention",
            "raw_events retention must be between 7 and 90 days",
        ));
    }
    if raw.retention_seconds % 86_400 != 0 {
        return Err(RetentionError::validation(
            "retention.invalid_retention",
            "raw_events retention must use whole days",
        ));
    }
    let mut blockers: Vec<String> = active_windows
        .iter()
        .filter(|window| window.seconds > raw.retention_seconds)
        .map(|window| format!("{} ({}s)", window.definition, window.seconds))
        .collect();
    if !blockers.is_empty() {
        let required = active_windows
            .iter()
            .map(|window| window.seconds)
            .max()
            .unwrap_or(raw.retention_seconds);
        blockers.sort();
        return Err(RetentionError::validation(
            "retention.active_window_conflict",
            format!(
                "raw_events retention {}s is below active window(s): {}; required retention >= {}s",
                raw.retention_seconds,
                blockers.join(", "),
                required
            ),
        ));
    }
    let dedupe = by_class[&DataClass::IngestDedupe];
    if dedupe.retention_seconds < dedupe_ttl_seconds {
        return Err(RetentionError::validation(
            "retention.dedupe_below_ttl",
            format!(
                "ingest_dedupe retention {}s is below dedupe TTL {}s",
                dedupe.retention_seconds, dedupe_ttl_seconds
            ),
        ));
    }
    for class in [DataClass::EventBlocks, DataClass::SearchSegments] {
        if by_class[&class].retention_seconds < raw.retention_seconds {
            return Err(RetentionError::validation(
                "retention.derived_below_raw",
                format!(
                    "{} retention must be >= raw_events retention",
                    class.as_str()
                ),
            ));
        }
    }
    if by_class[&DataClass::ProjectionsRollups].retention_seconds < PROJECTION_MIN_SECONDS {
        return Err(RetentionError::validation(
            "retention.invalid_retention",
            "projections_rollups retention must be at least 7 days",
        ));
    }
    let audit = by_class[&DataClass::AuditLog];
    let tombstones = by_class[&DataClass::DeletionTombstones];
    if tombstones.retention_seconds < audit.retention_seconds {
        return Err(RetentionError::validation(
            "retention.tombstones_below_audit",
            "deletion_tombstones retention must be >= audit_log retention",
        ));
    }
    Ok(())
}

/// Validate the persisted policy set against current active definitions.
pub async fn validate_policies(pool: &PgPool) -> Result<Vec<RetentionPolicy>, RetentionError> {
    let policies = load_policies(pool).await?;
    let windows = load_active_windows(pool).await?;
    let dedupe = dedupe_ttl_seconds()?;
    validate_policy_set(&policies, &windows, dedupe)?;
    Ok(policies)
}

fn validate_actor(actor: &str) -> Result<(), RetentionError> {
    if actor.trim().is_empty() || actor.len() > 128 {
        return Err(RetentionError::validation(
            "retention.invalid_actor",
            "actor must be 1..=128 characters",
        ));
    }
    Ok(())
}

fn actor_type_of(actor: &str) -> &'static str {
    if actor.starts_with("system:") {
        "system"
    } else if actor.starts_with("api_key:") {
        "api_key"
    } else if actor.starts_with("user:") {
        "user"
    } else {
        "system"
    }
}

/// Update one policy transactionally, validating the whole set and auditing
/// the change.
pub async fn update_policy(
    pool: &PgPool,
    actor: &str,
    policy: &RetentionPolicy,
) -> Result<RetentionPolicy, RetentionError> {
    validate_actor(actor)?;
    let mut tx = pool.begin().await?;
    lock_retention_safety_exclusive(&mut tx).await?;
    let active_job: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM ops.retention_jobs \
          WHERE data_class = $1 AND status IN ('claimed', 'running', 'verifying') \
            AND lease_until > clock_timestamp())",
    )
    .bind(policy.data_class.as_str())
    .fetch_one(&mut *tx)
    .await?;
    if active_job {
        return Err(RetentionError::Conflict {
            code: "retention.policy_update_active_job",
        });
    }
    let existing = load_policies_locked(&mut tx).await?;
    let mut candidate: Vec<RetentionPolicy> = existing
        .iter()
        .filter(|row| row.data_class != policy.data_class)
        .cloned()
        .collect();
    let mut updated = policy.clone();
    updated.updated_by = actor.to_string();
    candidate.push(updated.clone());
    let windows = active_windows_in(&mut tx).await?;
    let dedupe = dedupe_ttl_seconds()?;
    validate_policy_set(&candidate, &windows, dedupe)?;
    let updated_at: DateTime<Utc> = sqlx::query_scalar(
        "UPDATE ops.retention_policies \
            SET retention = ($2::bigint * interval '1 second'), \
                min_retention = ($3::bigint * interval '1 second'), \
                mechanism = $4, enabled = $5, updated_by = $6, updated_at = now() \
          WHERE data_class = $1 RETURNING updated_at",
    )
    .bind(policy.data_class.as_str())
    .bind(policy.retention_seconds)
    .bind(policy.min_retention_seconds)
    .bind(policy.mechanism.as_str())
    .bind(policy.enabled)
    .bind(actor)
    .fetch_one(&mut *tx)
    .await?;
    append_audit(
        &mut tx,
        &NewAudit {
            event_type: "privacy.retention.policy.changed".to_string(),
            actor_type: actor_type_of(actor).to_string(),
            actor_id: Some(actor.to_string()),
            subject_type: Some("retention_policy".to_string()),
            subject_id: Some(policy.data_class.as_str().to_string()),
            payload: json!({
                "data_class": policy.data_class.as_str(),
                "retention_seconds": policy.retention_seconds,
                "min_retention_seconds": policy.min_retention_seconds,
                "mechanism": policy.mechanism.as_str(),
                "enabled": policy.enabled,
            }),
        },
    )
    .await?;
    updated.updated_at = updated_at;
    tx.commit().await?;
    Ok(updated)
}

type LegalHoldRow = (
    Uuid,
    String,
    Option<String>,
    Option<DateTime<Utc>>,
    Option<DateTime<Utc>>,
    String,
    String,
    DateTime<Utc>,
    Option<String>,
    Option<DateTime<Utc>>,
);

const LEGAL_HOLD_SELECT: &str = "SELECT hold_id, data_class, subject_id, window_start, \
    window_end, reason, created_by, created_at, released_by, released_at FROM ops.legal_holds";

fn legal_hold_from_row(row: LegalHoldRow) -> LegalHold {
    LegalHold {
        hold_id: row.0,
        data_class: row.1,
        subject_id: row.2,
        window_start: row.3,
        window_end: row.4,
        reason: row.5,
        created_by: row.6,
        created_at: row.7,
        released_by: row.8,
        released_at: row.9,
    }
}

/// Create a legal hold and audit the creation in the same transaction.
pub async fn create_legal_hold(
    pool: &PgPool,
    actor: &str,
    request: &LegalHoldRequest,
) -> Result<LegalHold, RetentionError> {
    validate_actor(actor)?;
    let reason = request.reason.trim();
    if reason.is_empty() || reason.chars().count() > 500 {
        return Err(RetentionError::validation(
            "retention.invalid_legal_hold",
            "legal hold reason must be 1..=500 characters",
        ));
    }
    if let Some(subject) = &request.subject_id {
        if subject.is_empty()
            || subject.chars().count() > 128
            || subject.chars().any(char::is_whitespace)
        {
            return Err(RetentionError::validation(
                "retention.invalid_legal_hold",
                "subject_id must be 1..=128 non-whitespace characters",
            ));
        }
    }
    if request.window_start.is_some() != request.window_end.is_some() {
        return Err(RetentionError::validation(
            "retention.invalid_legal_hold",
            "window_start and window_end must be supplied together",
        ));
    }
    if let (Some(start), Some(end)) = (request.window_start, request.window_end) {
        if end <= start {
            return Err(RetentionError::validation(
                "retention.invalid_legal_hold",
                "window_end must be after window_start",
            ));
        }
    }
    let class = request
        .data_class
        .map_or("*", DataClass::as_str)
        .to_string();
    let mut tx = pool.begin().await?;
    lock_retention_safety_exclusive(&mut tx).await?;
    let row: LegalHoldRow = sqlx::query_as(
        "INSERT INTO ops.legal_holds \
            (data_class, subject_id, window_start, window_end, reason, created_by) \
         VALUES ($1, $2, $3, $4, $5, $6) \
         RETURNING hold_id, data_class, subject_id, window_start, window_end, \
                   reason, created_by, created_at, released_by, released_at",
    )
    .bind(&class)
    .bind(&request.subject_id)
    .bind(request.window_start)
    .bind(request.window_end)
    .bind(reason)
    .bind(actor)
    .fetch_one(&mut *tx)
    .await?;
    let hold = legal_hold_from_row(row);
    append_audit(
        &mut tx,
        &NewAudit {
            event_type: "privacy.retention.legal_hold.created".to_string(),
            actor_type: actor_type_of(actor).to_string(),
            actor_id: Some(actor.to_string()),
            subject_type: Some("legal_hold".to_string()),
            subject_id: Some(hold.hold_id.to_string()),
            payload: json!({
                "hold_id": hold.hold_id.to_string(),
                "data_class": hold.data_class,
                "has_subject": hold.subject_id.is_some(),
                "has_window": hold.window_start.is_some(),
            }),
        },
    )
    .await?;
    tx.commit().await?;
    Ok(hold)
}

/// Release an active legal hold and audit the release.
pub async fn release_legal_hold(
    pool: &PgPool,
    actor: &str,
    hold_id: Uuid,
) -> Result<LegalHold, RetentionError> {
    validate_actor(actor)?;
    let mut tx = pool.begin().await?;
    let row: Option<LegalHoldRow> = sqlx::query_as(&format!(
        "{LEGAL_HOLD_SELECT} WHERE hold_id = $1 FOR UPDATE"
    ))
    .bind(hold_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        return Err(RetentionError::validation(
            "retention.legal_hold_not_found",
            "legal hold not found",
        ));
    };
    let mut hold = legal_hold_from_row(row);
    if hold.released_at.is_some() {
        return Err(RetentionError::Conflict {
            code: "retention.legal_hold_already_released",
        });
    }
    let released_at: DateTime<Utc> = sqlx::query_scalar(
        "UPDATE ops.legal_holds SET released_by = $2, released_at = now() \
          WHERE hold_id = $1 RETURNING released_at",
    )
    .bind(hold_id)
    .bind(actor)
    .fetch_one(&mut *tx)
    .await?;
    hold.released_by = Some(actor.to_string());
    hold.released_at = Some(released_at);
    append_audit(
        &mut tx,
        &NewAudit {
            event_type: "privacy.retention.legal_hold.released".to_string(),
            actor_type: actor_type_of(actor).to_string(),
            actor_id: Some(actor.to_string()),
            subject_type: Some("legal_hold".to_string()),
            subject_id: Some(hold.hold_id.to_string()),
            payload: json!({
                "hold_id": hold.hold_id.to_string(),
                "data_class": hold.data_class,
            }),
        },
    )
    .await?;
    tx.commit().await?;
    Ok(hold)
}

/// List legal holds ordered by creation time.
pub async fn list_legal_holds(
    pool: &PgPool,
    active_only: bool,
) -> Result<Vec<LegalHold>, RetentionError> {
    let rows: Vec<LegalHoldRow> = sqlx::query_as(&format!(
        "{LEGAL_HOLD_SELECT} WHERE ($1::boolean = false OR released_at IS NULL) \
         ORDER BY created_at, hold_id"
    ))
    .bind(active_only)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(legal_hold_from_row).collect())
}

fn policy_json(policy: &RetentionPolicy) -> Value {
    json!({
        "data_class": policy.data_class.as_str(),
        "retention_seconds": policy.retention_seconds,
        "min_retention_seconds": policy.min_retention_seconds,
        "mechanism": policy.mechanism.as_str(),
        "enabled": policy.enabled,
    })
}

fn policies_snapshot(policies: &[RetentionPolicy]) -> Value {
    let mut map = serde_json::Map::new();
    for policy in policies {
        map.insert(policy.data_class.as_str().to_string(), policy_json(policy));
    }
    Value::Object(map)
}

async fn validate_preview(
    conn: &mut PgConnection,
    preview_run_id: Uuid,
    actor: &str,
    current_snapshot: &Value,
) -> Result<(), RetentionError> {
    let preview: Option<PreviewRunRow> = sqlx::query_as(
        "SELECT actor, dry_run, finished_at, policy_snapshot, \
                summary @> '{\"preview_complete\": true}'::jsonb, \
                preview_consumed_by \
           FROM ops.retention_runs WHERE run_id = $1 FOR UPDATE",
    )
    .bind(preview_run_id)
    .fetch_optional(&mut *conn)
    .await?;
    let Some((preview_actor, dry_run, finished_at, snapshot, complete, consumed)) = preview else {
        return Err(RetentionError::Conflict {
            code: "retention.preview_invalid",
        });
    };
    if preview_actor != actor
        || !dry_run
        || !complete
        || consumed.is_some()
        || !finished_at.is_some_and(|finished_at| finished_at >= Utc::now() - Duration::minutes(15))
    {
        return Err(RetentionError::Conflict {
            code: "retention.preview_invalid",
        });
    }
    if &snapshot != current_snapshot {
        return Err(RetentionError::Conflict {
            code: "retention.preview_stale",
        });
    }
    Ok(())
}

#[derive(Debug, Clone)]
struct JobState {
    cursor: Value,
    deleted_count: i64,
    bytes_reclaimed: i64,
}

#[derive(Debug, Clone)]
struct ClaimedJob {
    lease: RetentionLease,
    data_class: DataClass,
    window_start: DateTime<Utc>,
    window_end: DateTime<Utc>,
    dry_run: bool,
    policy: RetentionPolicy,
    state: JobState,
}

struct JobCtx<'a> {
    job_id: Uuid,
    run_id: Uuid,
    lease: RetentionLease,
    data_class: DataClass,
    window_start: DateTime<Utc>,
    window_end: DateTime<Utc>,
    cutoff: DateTime<Utc>,
    now: DateTime<Utc>,
    policy: RetentionPolicy,
    config: &'a RetentionConfig,
}

struct LedgerEntry {
    object_kind: &'static str,
    object_key: String,
    rows_deleted: i64,
    bytes_reclaimed: i64,
    manifest_epoch: Option<i64>,
    detail: Value,
}

enum ClassExec {
    Complete {
        result: Value,
        extra_ledger: Vec<LedgerEntry>,
    },
    Defer {
        result: Value,
    },
    Blocked {
        reason: String,
    },
}

fn elapsed_ms(start: Instant) -> u64 {
    u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX)
}

async fn set_timeouts(
    conn: &mut PgConnection,
    config: &RetentionConfig,
) -> Result<(), RetentionError> {
    let statement = format!("{}ms", config.statement_timeout.num_milliseconds().max(1));
    let lock = format!("{}ms", config.lock_timeout.num_milliseconds().max(1));
    sqlx::query(
        "SELECT set_config('statement_timeout', $1, true), set_config('lock_timeout', $2, true)",
    )
    .bind(statement)
    .bind(lock)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

async fn verify_lease_tx(
    conn: &mut PgConnection,
    lease: RetentionLease,
) -> Result<(), RetentionError> {
    let row: Option<(String, Option<Uuid>, i64, bool)> = sqlx::query_as(
        "SELECT status, lease_id, fencing_token, \
                COALESCE(lease_until > clock_timestamp(), false) \
           FROM ops.retention_jobs WHERE job_id = $1 FOR UPDATE",
    )
    .bind(lease.job_id)
    .fetch_optional(&mut *conn)
    .await?;
    let Some((status, lease_id, token, alive)) = row else {
        return Err(RetentionError::stale_lease());
    };
    if matches!(status.as_str(), "claimed" | "running" | "verifying")
        && lease_id == Some(lease.lease_id)
        && token == lease.fencing_token
        && alive
    {
        Ok(())
    } else {
        Err(RetentionError::stale_lease())
    }
}

async fn guard_block_reason(
    conn: &mut PgConnection,
    class: DataClass,
    cutoff: DateTime<Utc>,
    expected_policy: Option<&RetentionPolicy>,
) -> Result<Option<String>, RetentionError> {
    // Hold and erasure creation acquire the exclusive counterpart. Keep this
    // shared lock until the caller commits the guarded destructive batch.
    lock_retention_safety_shared(conn).await?;
    let policy: Option<(i64, i64, bool, String)> = sqlx::query_as(
        "SELECT (EXTRACT(EPOCH FROM retention))::bigint, \
                (EXTRACT(EPOCH FROM min_retention))::bigint, enabled, mechanism \
           FROM ops.retention_policies WHERE data_class = $1",
    )
    .bind(class.as_str())
    .fetch_optional(&mut *conn)
    .await?;
    let Some((retention_seconds, min_retention_seconds, enabled, mechanism)) = policy else {
        return Err(RetentionError::validation(
            "retention.policy_missing",
            format!("missing retention policy for {}", class.as_str()),
        ));
    };
    if expected_policy.is_some_and(|expected| {
        expected.retention_seconds != retention_seconds
            || expected.min_retention_seconds != min_retention_seconds
            || expected.enabled != enabled
            || expected.mechanism.as_str() != mechanism
    }) {
        return Ok(Some("policy_changed".to_string()));
    }
    if !enabled {
        return Ok(Some("policy_disabled".to_string()));
    }
    if mechanism == RetentionMechanism::Manual.as_str() {
        return Ok(Some("manual".to_string()));
    }
    let held: bool = sqlx::query_scalar(
        "SELECT EXISTS ( \
            SELECT 1 FROM ops.legal_holds \
             WHERE released_at IS NULL \
               AND (data_class = '*' OR data_class = $1) \
               AND (window_start IS NULL OR window_start < $2))",
    )
    .bind(class.as_str())
    .bind(cutoff)
    .fetch_one(&mut *conn)
    .await?;
    if held {
        return Ok(Some("legal_hold".to_string()));
    }
    let erasing: bool = sqlx::query_scalar(
        "SELECT EXISTS ( \
            SELECT 1 FROM identity.deletion_requests \
             WHERE status IN ('pending', 'in_progress'))",
    )
    .fetch_one(&mut *conn)
    .await?;
    if erasing {
        return Ok(Some("erasure".to_string()));
    }
    Ok(None)
}

async fn persist_progress(
    conn: &mut PgConnection,
    lease: RetentionLease,
    cursor: &Value,
    add_rows: i64,
    add_bytes: i64,
    state: &mut JobState,
) -> Result<(), RetentionError> {
    let row: Option<(i64, i64)> = sqlx::query_as(
        "UPDATE ops.retention_jobs \
            SET status = 'running', cursor = $2, \
                deleted_count = deleted_count + $3, \
                bytes_reclaimed = bytes_reclaimed + $4, \
                updated_at = clock_timestamp() \
          WHERE job_id = $1 AND lease_id = $5 AND fencing_token = $6 \
            AND status IN ('claimed', 'running', 'verifying') \
          RETURNING deleted_count, bytes_reclaimed",
    )
    .bind(lease.job_id)
    .bind(cursor)
    .bind(add_rows)
    .bind(add_bytes)
    .bind(lease.lease_id)
    .bind(lease.fencing_token)
    .fetch_optional(&mut *conn)
    .await?;
    let Some((rows, bytes)) = row else {
        return Err(RetentionError::stale_lease());
    };
    state.cursor = cursor.clone();
    state.deleted_count = rows;
    state.bytes_reclaimed = bytes;
    Ok(())
}

async fn insert_ledger(
    conn: &mut PgConnection,
    run_id: Uuid,
    job_id: Uuid,
    class: DataClass,
    entry: &LedgerEntry,
) -> Result<(), RetentionError> {
    sqlx::query(
        "INSERT INTO ops.retention_deletions \
            (run_id, job_id, data_class, object_kind, object_key, rows_deleted, \
             bytes_reclaimed, manifest_epoch, detail) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) \
         ON CONFLICT (job_id, object_kind, object_key) DO NOTHING",
    )
    .bind(run_id)
    .bind(job_id)
    .bind(class.as_str())
    .bind(entry.object_kind)
    .bind(&entry.object_key)
    .bind(entry.rows_deleted)
    .bind(entry.bytes_reclaimed)
    .bind(entry.manifest_epoch)
    .bind(&entry.detail)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

async fn insert_summary_ledger(
    conn: &mut PgConnection,
    ctx: &JobCtx<'_>,
    state: &JobState,
) -> Result<(), RetentionError> {
    if ctx.policy.mechanism != RetentionMechanism::BatchedDelete
        || (state.deleted_count == 0 && state.bytes_reclaimed == 0)
    {
        return Ok(());
    }
    let entry = LedgerEntry {
        object_kind: "row_batch",
        object_key: ctx.job_id.to_string(),
        rows_deleted: state.deleted_count,
        bytes_reclaimed: state.bytes_reclaimed,
        manifest_epoch: None,
        detail: json!({
            "data_class": ctx.data_class.as_str(),
            "window_start": ctx.window_start.to_rfc3339(),
            "window_end": ctx.window_end.to_rfc3339(),
        }),
    };
    insert_ledger(conn, ctx.run_id, ctx.job_id, ctx.data_class, &entry).await
}

/// Bounded lifecycle worker over `ops.retention_*`.
#[derive(Debug, Clone)]
pub struct LifecycleJob {
    pool: PgPool,
    config: RetentionConfig,
}

impl LifecycleJob {
    pub fn new(pool: PgPool, config: RetentionConfig) -> Result<Self, RetentionError> {
        config.validate()?;
        Ok(Self { pool, config })
    }

    pub fn config(&self) -> &RetentionConfig {
        &self.config
    }

    /// Run one bounded pass: enqueue due windows, sweep expired leases, claim
    /// and process up to `max_jobs_per_run` jobs, then finalise the run record.
    pub async fn run_once(&self, now: DateTime<Utc>) -> Result<LifecycleReport, RetentionError> {
        self.run_once_inner(now, None).await
    }

    /// Execute only after validating and consuming a complete, recent operator
    /// preview made with the same persisted retention policies.
    pub async fn run_once_after_preview(
        &self,
        now: DateTime<Utc>,
        preview_run_id: Uuid,
    ) -> Result<LifecycleReport, RetentionError> {
        self.run_once_inner(now, Some(preview_run_id)).await
    }

    async fn run_once_inner(
        &self,
        now: DateTime<Utc>,
        preview_run_id: Option<Uuid>,
    ) -> Result<LifecycleReport, RetentionError> {
        if !self.config.enabled {
            return Ok(LifecycleReport {
                run_id: None,
                dry_run: self.config.dry_run,
                ..Default::default()
            });
        }
        let mut tx = self.pool.begin().await?;
        lock_retention_safety_shared(&mut tx).await?;
        let policies_vec = load_policies_locked(&mut tx).await?;
        let windows = active_windows_in(&mut tx).await?;
        let dedupe = dedupe_ttl_seconds()?;
        validate_policy_set(&policies_vec, &windows, dedupe)?;
        let snapshot = policies_snapshot(&policies_vec);
        if let Some(preview_run_id) = preview_run_id {
            validate_preview(&mut tx, preview_run_id, &self.config.actor, &snapshot).await?;
        }
        let run_id = sqlx::query_scalar::<_, Uuid>(
            "INSERT INTO ops.retention_runs (actor, dry_run, policy_snapshot) \
             VALUES ($1, $2, $3) RETURNING run_id",
        )
        .bind(&self.config.actor)
        .bind(self.config.dry_run)
        .bind(&snapshot)
        .fetch_one(&mut *tx)
        .await?;
        if let Some(preview_run_id) = preview_run_id {
            let consumed = sqlx::query(
                "UPDATE ops.retention_runs SET preview_consumed_by = $2 \
                 WHERE run_id = $1 AND preview_consumed_by IS NULL",
            )
            .bind(preview_run_id)
            .bind(run_id)
            .execute(&mut *tx)
            .await?;
            if consumed.rows_affected() != 1 {
                return Err(RetentionError::Conflict {
                    code: "retention.preview_invalid",
                });
            }
        }
        tx.commit().await?;
        let policies = policies_vec
            .iter()
            .map(|policy| (policy.data_class, policy.clone()))
            .collect::<std::collections::HashMap<_, _>>();
        self.enqueue_due_jobs(now).await?;
        self.sweep_expired_leases().await?;
        let mut report = LifecycleReport {
            run_id: Some(run_id),
            dry_run: self.config.dry_run,
            ..Default::default()
        };
        for _ in 0..self.config.max_jobs_per_run {
            let Some(job) = self.claim_next(now, &policies).await? else {
                break;
            };
            let started = Instant::now();
            let (outcome, deleted_rows, bytes_reclaimed) =
                self.process_job(&job, run_id, now, started).await?;
            match &outcome {
                LifecycleOutcome::DryRun { .. } => report.dry_run_jobs += 1,
                LifecycleOutcome::Completed => report.completed_jobs += 1,
                LifecycleOutcome::Blocked { .. } => report.blocked_jobs += 1,
                LifecycleOutcome::Deferred => report.deferred_jobs += 1,
                LifecycleOutcome::Failed { .. } => report.failed_jobs += 1,
            }
            report.jobs.push(LifecycleJobReport {
                job_id: job.lease.job_id,
                data_class: job.data_class,
                window_start: job.window_start,
                window_end: job.window_end,
                dry_run: job.dry_run,
                outcome,
                deleted_rows,
                bytes_reclaimed,
                duration_ms: elapsed_ms(started),
            });
        }
        let preview_complete = self.config.dry_run
            && report.failed_jobs == 0
            && report.deferred_jobs == 0
            && DataClass::ALL
                .iter()
                .all(|data_class| report.jobs.iter().any(|job| job.data_class == *data_class));
        let summary = json!({
            "jobs": report.jobs.len(),
            "completed": report.completed_jobs,
            "dry_run": report.dry_run_jobs,
            "blocked": report.blocked_jobs,
            "failed": report.failed_jobs,
            "deferred": report.deferred_jobs,
            "preview_complete": preview_complete,
        });
        self.finish_run(run_id, summary).await?;
        Ok(report)
    }

    async fn finish_run(&self, run_id: Uuid, summary: Value) -> Result<(), RetentionError> {
        sqlx::query(
            "UPDATE ops.retention_runs \
                SET finished_at = clock_timestamp(), summary = $2 \
              WHERE run_id = $1",
        )
        .bind(run_id)
        .bind(&summary)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn enqueue_due_jobs(&self, now: DateTime<Utc>) -> Result<(), RetentionError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "SELECT pg_advisory_xact_lock(hashtextextended('openengage:retention:enqueue', 0))",
        )
        .execute(&mut *tx)
        .await?;
        let operator_preview = self.config.dry_run && actor_type_of(&self.config.actor) != "system";
        for class in DataClass::ALL {
            let bucket = class.bucket_seconds();
            let bucket_start_secs = now.timestamp().div_euclid(bucket) * bucket;
            let window_start = DateTime::from_timestamp(bucket_start_secs, 0).ok_or_else(|| {
                RetentionError::validation(
                    "retention.invalid_window",
                    "bucket timestamp out of range",
                )
            })?;
            let window_end = window_start + Duration::seconds(bucket);
            let latest: Option<(String,)> = sqlx::query_as(
                "SELECT status FROM ops.retention_jobs \
                  WHERE data_class = $1 AND window_start = $2 \
                    AND window_end = $3 AND dry_run = $4 \
                  ORDER BY created_at DESC, job_id DESC LIMIT 1",
            )
            .bind(class.as_str())
            .bind(window_start)
            .bind(window_end)
            .bind(self.config.dry_run)
            .fetch_optional(&mut *tx)
            .await?;
            let enqueue = match latest {
                Some((status,))
                    if matches!(status.as_str(), "completed" | "cancelled" | "dead") =>
                {
                    operator_preview
                }
                Some(_) => false,
                None => true,
            };
            if enqueue {
                sqlx::query(
                    "INSERT INTO ops.retention_jobs \
                        (data_class, window_start, window_end, dry_run, status, \
                         max_attempts, due_at) \
                     VALUES ($1, $2, $3, $4, 'pending', $5, $6) \
                     ON CONFLICT DO NOTHING",
                )
                .bind(class.as_str())
                .bind(window_start)
                .bind(window_end)
                .bind(self.config.dry_run)
                .bind(self.config.max_attempts)
                .bind(now)
                .execute(&mut *tx)
                .await?;
            }
        }
        tx.commit().await?;
        Ok(())
    }

    async fn sweep_expired_leases(&self) -> Result<(), RetentionError> {
        let defer_ms = self.config.defer_delay.num_milliseconds().max(0);
        let mut tx = self.pool.begin().await?;
        let dead: Vec<(Uuid,)> = sqlx::query_as(
            "UPDATE ops.retention_jobs \
                SET status = 'dead', lease_id = NULL, lease_until = NULL, \
                    last_error = 'retention.lease_expired', updated_at = clock_timestamp() \
              WHERE job_id IN ( \
                  SELECT job_id FROM ops.retention_jobs \
                   WHERE status IN ('claimed', 'running', 'verifying') \
                     AND dry_run = $1 \
                     AND lease_until <= clock_timestamp() AND attempt >= max_attempts \
                   ORDER BY lease_until LIMIT 100 FOR UPDATE SKIP LOCKED \
              ) RETURNING job_id",
        )
        .bind(self.config.dry_run)
        .fetch_all(&mut *tx)
        .await?;
        let retried: Vec<(Uuid,)> = sqlx::query_as(
            "UPDATE ops.retention_jobs \
                SET status = 'failed', lease_id = NULL, lease_until = NULL, \
                    last_error = 'retention.lease_expired', \
                    due_at = clock_timestamp() + ($1::bigint * interval '1 millisecond'), \
                    updated_at = clock_timestamp() \
              WHERE job_id IN ( \
                  SELECT job_id FROM ops.retention_jobs \
                   WHERE status IN ('claimed', 'running', 'verifying') \
                     AND dry_run = $2 \
                     AND lease_until <= clock_timestamp() AND attempt < max_attempts \
                   ORDER BY lease_until LIMIT 100 FOR UPDATE SKIP LOCKED \
              ) RETURNING job_id",
        )
        .bind(defer_ms)
        .bind(self.config.dry_run)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        if !dead.is_empty() || !retried.is_empty() {
            tracing::warn!(
                dead = dead.len(),
                retried = retried.len(),
                "retention expired leases swept"
            );
        }
        Ok(())
    }

    async fn claim_next(
        &self,
        now: DateTime<Utc>,
        policies: &std::collections::HashMap<DataClass, RetentionPolicy>,
    ) -> Result<Option<ClaimedJob>, RetentionError> {
        let mut tx = self.pool.begin().await?;
        let candidate: Option<RetentionJobCandidate> = sqlx::query_as(
            "SELECT job_id, data_class, window_start, window_end, dry_run, \
                    cursor, deleted_count, bytes_reclaimed \
               FROM ops.retention_jobs \
              WHERE status IN ('pending', 'failed') \
                AND due_at <= $1 AND attempt < max_attempts AND dry_run = $2 \
              ORDER BY due_at, job_id \
              LIMIT 1 FOR UPDATE SKIP LOCKED",
        )
        .bind(now)
        .bind(self.config.dry_run)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((
            job_id,
            raw_class,
            window_start,
            window_end,
            dry_run,
            cursor,
            deleted_count,
            bytes_reclaimed,
        )) = candidate
        else {
            tx.commit().await?;
            return Ok(None);
        };
        let data_class = DataClass::parse(&raw_class)?;
        let policy = policies.get(&data_class).cloned().ok_or_else(|| {
            RetentionError::validation(
                "retention.policy_missing",
                format!("missing retention policy for {}", data_class.as_str()),
            )
        })?;
        let lease_id = Uuid::now_v7();
        let lease_ms = self.config.lease_ttl.num_milliseconds().max(1);
        let fencing_token: i64 = sqlx::query_scalar(
            "UPDATE ops.retention_jobs \
                SET status = 'claimed', attempt = attempt + 1, \
                    fencing_token = fencing_token + 1, lease_id = $2, \
                    lease_until = clock_timestamp() + ($3::bigint * interval '1 millisecond'), \
                    updated_at = clock_timestamp() \
              WHERE job_id = $1 RETURNING fencing_token",
        )
        .bind(job_id)
        .bind(lease_id)
        .bind(lease_ms)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(Some(ClaimedJob {
            lease: RetentionLease {
                job_id,
                lease_id,
                fencing_token,
            },
            data_class,
            window_start,
            window_end,
            dry_run,
            policy,
            state: JobState {
                cursor,
                deleted_count,
                bytes_reclaimed,
            },
        }))
    }

    async fn process_job(
        &self,
        job: &ClaimedJob,
        run_id: Uuid,
        now: DateTime<Utc>,
        started: Instant,
    ) -> Result<(LifecycleOutcome, i64, i64), RetentionError> {
        let ctx = JobCtx {
            job_id: job.lease.job_id,
            run_id,
            lease: job.lease,
            data_class: job.data_class,
            window_start: job.window_start,
            window_end: job.window_end,
            cutoff: now - Duration::seconds(job.policy.retention_seconds),
            now,
            policy: job.policy.clone(),
            config: &self.config,
        };
        let mut state = job.state.clone();
        if job.dry_run {
            let mut tx = self.pool.begin().await?;
            set_timeouts(&mut tx, &self.config).await?;
            verify_lease_tx(&mut tx, job.lease).await?;
            let blocked =
                guard_block_reason(&mut tx, job.data_class, ctx.cutoff, Some(&ctx.policy)).await?;
            tx.commit().await?;
            if let Some(reason) = blocked {
                if reason == "policy_changed" {
                    let duration_ms = elapsed_ms(started);
                    self.defer_job(&ctx, &state, json!({ "reason": reason }), duration_ms)
                        .await?;
                    return Ok((
                        LifecycleOutcome::Deferred,
                        state.deleted_count,
                        state.bytes_reclaimed,
                    ));
                }
                self.complete_blocked(&ctx, &state, &reason, elapsed_ms(started))
                    .await?;
                return Ok((
                    LifecycleOutcome::Blocked { reason },
                    state.deleted_count,
                    state.bytes_reclaimed,
                ));
            }
            match self.dry_run_counts(&ctx).await {
                Ok((result, candidates, bytes)) => {
                    let duration_ms = elapsed_ms(started);
                    self.complete_dry_run(&ctx, &state, result, candidates, bytes, duration_ms)
                        .await?;
                    return Ok((LifecycleOutcome::DryRun { candidates, bytes }, 0, 0));
                }
                Err(error) if matches!(error, RetentionError::StaleLease { .. }) => {
                    return Err(error);
                }
                Err(error) => {
                    let code = error.code().to_string();
                    let duration_ms = elapsed_ms(started);
                    self.fail_job(&ctx, &mut state, &code, duration_ms).await?;
                    return Ok((
                        LifecycleOutcome::Failed { code },
                        state.deleted_count,
                        state.bytes_reclaimed,
                    ));
                }
            }
        }
        match self.execute_class(&ctx, &mut state).await {
            Ok(ClassExec::Complete {
                result,
                extra_ledger,
            }) => {
                let duration_ms = elapsed_ms(started);
                self.complete_executed(&ctx, &state, result, extra_ledger, duration_ms)
                    .await?;
                Ok((
                    LifecycleOutcome::Completed,
                    state.deleted_count,
                    state.bytes_reclaimed,
                ))
            }
            Ok(ClassExec::Defer { result }) => {
                let duration_ms = elapsed_ms(started);
                self.defer_job(&ctx, &state, result, duration_ms).await?;
                Ok((
                    LifecycleOutcome::Deferred,
                    state.deleted_count,
                    state.bytes_reclaimed,
                ))
            }
            Ok(ClassExec::Blocked { reason }) => {
                let duration_ms = elapsed_ms(started);
                if reason == "policy_changed" {
                    self.defer_job(&ctx, &state, json!({ "reason": reason }), duration_ms)
                        .await?;
                    return Ok((
                        LifecycleOutcome::Deferred,
                        state.deleted_count,
                        state.bytes_reclaimed,
                    ));
                }
                self.complete_blocked(&ctx, &state, &reason, duration_ms)
                    .await?;
                Ok((
                    LifecycleOutcome::Blocked { reason },
                    state.deleted_count,
                    state.bytes_reclaimed,
                ))
            }
            Err(error) if matches!(error, RetentionError::StaleLease { .. }) => Err(error),
            Err(error) => {
                let code = error.code().to_string();
                let duration_ms = elapsed_ms(started);
                self.fail_job(&ctx, &mut state, &code, duration_ms).await?;
                Ok((
                    LifecycleOutcome::Failed { code },
                    state.deleted_count,
                    state.bytes_reclaimed,
                ))
            }
        }
    }

    async fn complete_dry_run(
        &self,
        ctx: &JobCtx<'_>,
        state: &JobState,
        result: Value,
        candidates: i64,
        bytes: i64,
        duration_ms: u64,
    ) -> Result<(), RetentionError> {
        let mut tx = self.pool.begin().await?;
        set_timeouts(&mut tx, ctx.config).await?;
        verify_lease_tx(&mut tx, ctx.lease).await?;
        sqlx::query(
            "UPDATE ops.retention_jobs \
                SET status = 'completed', lease_id = NULL, lease_until = NULL, \
                    cursor = $2, result = $3, last_error = NULL, \
                    updated_at = clock_timestamp() \
              WHERE job_id = $1",
        )
        .bind(ctx.job_id)
        .bind(&state.cursor)
        .bind(&result)
        .execute(&mut *tx)
        .await?;
        append_audit(
            &mut tx,
            &NewAudit {
                event_type: "privacy.retention.purge.dry_run".to_string(),
                actor_type: actor_type_of(&ctx.config.actor).to_string(),
                actor_id: Some(ctx.config.actor.clone()),
                subject_type: Some("retention_job".to_string()),
                subject_id: Some(ctx.job_id.to_string()),
                payload: json!({
                    "job_id": ctx.job_id.to_string(),
                    "data_class": ctx.data_class.as_str(),
                    "window_start": ctx.window_start.to_rfc3339(),
                    "window_end": ctx.window_end.to_rfc3339(),
                    "candidates": candidates,
                    "bytes": bytes,
                    "duration_ms": duration_ms,
                    "dry_run": true,
                    "policy": policy_json(&ctx.policy),
                }),
            },
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn complete_executed(
        &self,
        ctx: &JobCtx<'_>,
        state: &JobState,
        result: Value,
        extra_ledger: Vec<LedgerEntry>,
        duration_ms: u64,
    ) -> Result<(), RetentionError> {
        let mut tx = self.pool.begin().await?;
        set_timeouts(&mut tx, ctx.config).await?;
        verify_lease_tx(&mut tx, ctx.lease).await?;
        for entry in &extra_ledger {
            insert_ledger(&mut tx, ctx.run_id, ctx.job_id, ctx.data_class, entry).await?;
        }
        insert_summary_ledger(&mut tx, ctx, state).await?;
        sqlx::query(
            "UPDATE ops.retention_jobs \
                SET status = 'completed', lease_id = NULL, lease_until = NULL, \
                    cursor = $2, result = $3, deleted_count = $4, \
                    bytes_reclaimed = $5, last_error = NULL, \
                    updated_at = clock_timestamp() \
              WHERE job_id = $1",
        )
        .bind(ctx.job_id)
        .bind(&state.cursor)
        .bind(&result)
        .bind(state.deleted_count)
        .bind(state.bytes_reclaimed)
        .execute(&mut *tx)
        .await?;
        append_audit(
            &mut tx,
            &NewAudit {
                event_type: "privacy.retention.purge.executed".to_string(),
                actor_type: actor_type_of(&ctx.config.actor).to_string(),
                actor_id: Some(ctx.config.actor.clone()),
                subject_type: Some("retention_job".to_string()),
                subject_id: Some(ctx.job_id.to_string()),
                payload: json!({
                    "job_id": ctx.job_id.to_string(),
                    "data_class": ctx.data_class.as_str(),
                    "window_start": ctx.window_start.to_rfc3339(),
                    "window_end": ctx.window_end.to_rfc3339(),
                    "deleted_rows": state.deleted_count,
                    "bytes_reclaimed": state.bytes_reclaimed,
                    "duration_ms": duration_ms,
                    "dry_run": false,
                    "policy": policy_json(&ctx.policy),
                }),
            },
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn complete_blocked(
        &self,
        ctx: &JobCtx<'_>,
        state: &JobState,
        reason: &str,
        _duration_ms: u64,
    ) -> Result<(), RetentionError> {
        let mut tx = self.pool.begin().await?;
        set_timeouts(&mut tx, ctx.config).await?;
        verify_lease_tx(&mut tx, ctx.lease).await?;
        insert_summary_ledger(&mut tx, ctx, state).await?;
        let result = json!({ "blocked": reason });
        sqlx::query(
            "UPDATE ops.retention_jobs \
                SET status = 'completed', lease_id = NULL, lease_until = NULL, \
                    cursor = $2, result = $3, deleted_count = $4, \
                    bytes_reclaimed = $5, last_error = NULL, \
                    updated_at = clock_timestamp() \
              WHERE job_id = $1",
        )
        .bind(ctx.job_id)
        .bind(&state.cursor)
        .bind(&result)
        .bind(state.deleted_count)
        .bind(state.bytes_reclaimed)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn defer_job(
        &self,
        ctx: &JobCtx<'_>,
        state: &JobState,
        result: Value,
        _duration_ms: u64,
    ) -> Result<(), RetentionError> {
        let delay_ms = ctx.config.defer_delay.num_milliseconds().max(0);
        let mut tx = self.pool.begin().await?;
        set_timeouts(&mut tx, ctx.config).await?;
        verify_lease_tx(&mut tx, ctx.lease).await?;
        sqlx::query(
            "UPDATE ops.retention_jobs \
                SET status = 'pending', lease_id = NULL, lease_until = NULL, \
                    cursor = $2, result = $3, last_error = NULL, \
                    due_at = $4 + ($5::bigint * interval '1 millisecond'), \
                    updated_at = clock_timestamp() \
              WHERE job_id = $1",
        )
        .bind(ctx.job_id)
        .bind(&state.cursor)
        .bind(&result)
        .bind(ctx.now)
        .bind(delay_ms)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn fail_job(
        &self,
        ctx: &JobCtx<'_>,
        state: &mut JobState,
        code: &str,
        _duration_ms: u64,
    ) -> Result<(), RetentionError> {
        let delay_ms = ctx.config.defer_delay.num_milliseconds().max(0);
        let mut tx = self.pool.begin().await?;
        set_timeouts(&mut tx, ctx.config).await?;
        verify_lease_tx(&mut tx, ctx.lease).await?;
        let result = json!({ "error": code });
        let status: String = sqlx::query_scalar(
            "UPDATE ops.retention_jobs \
                SET status = CASE WHEN attempt >= max_attempts THEN 'dead' ELSE 'failed' END, \
                    lease_id = NULL, lease_until = NULL, \
                    last_error = $2, \
                    due_at = CASE WHEN attempt >= max_attempts THEN due_at \
                                  ELSE $3 + ($4::bigint * interval '1 millisecond') END, \
                    result = $5, \
                    updated_at = clock_timestamp() \
              WHERE job_id = $1 RETURNING status",
        )
        .bind(ctx.job_id)
        .bind(code)
        .bind(ctx.now)
        .bind(delay_ms)
        .bind(&result)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        let _ = status;
        let _ = state;
        tracing::warn!(
            job_id = %ctx.job_id,
            data_class = ctx.data_class.as_str(),
            code,
            "retention job failed"
        );
        Ok(())
    }

    async fn execute_class(
        &self,
        ctx: &JobCtx<'_>,
        state: &mut JobState,
    ) -> Result<ClassExec, RetentionError> {
        let mut units = 0u32;
        match ctx.data_class {
            DataClass::RawEvents => self.exec_raw_events(ctx, state, &mut units).await,
            DataClass::EventBlocks => self.exec_event_blocks(ctx, state, &mut units).await,
            DataClass::SearchSegments => self.exec_search_segments(ctx).await,
            DataClass::ExportFiles => self.exec_export_files(ctx, state, &mut units).await,
            class if class.default_mechanism() == RetentionMechanism::BatchedDelete => {
                self.exec_batched_delete(ctx, state, &mut units).await
            }
            _ => Ok(ClassExec::Blocked {
                reason: "manual".to_string(),
            }),
        }
    }

    async fn dry_run_counts(&self, ctx: &JobCtx<'_>) -> Result<(Value, i64, i64), RetentionError> {
        match ctx.data_class {
            DataClass::RawEvents => {
                let (rows, bytes) = self.dry_run_raw_events(ctx).await?;
                Ok((json!({ "candidates": rows, "bytes": bytes }), rows, bytes))
            }
            DataClass::EventBlocks => {
                let (r1, b1): (i64, i64) = sqlx::query_as(
                    "SELECT COALESCE(sum(row_count), 0)::bigint, \
                            COALESCE(sum(compressed_bytes), 0)::bigint \
                       FROM events.event_blocks \
                      WHERE state = 'ready' AND window_end <= $1",
                )
                .bind(ctx.cutoff)
                .fetch_one(&self.pool)
                .await?;
                let (r2, b2): (i64, i64) = sqlx::query_as(
                    "SELECT COALESCE(sum(row_count), 0)::bigint, \
                            COALESCE(sum(compressed_bytes), 0)::bigint \
                       FROM events.event_blocks \
                      WHERE state = 'retiring' AND superseded_by IS NULL",
                )
                .fetch_one(&self.pool)
                .await?;
                let rows = r1 + r2;
                let bytes = b1 + b2;
                Ok((json!({ "candidates": rows, "bytes": bytes }), rows, bytes))
            }
            DataClass::ExportFiles => {
                let (rows, bytes): (i64, i64) = sqlx::query_as(
                    "SELECT count(*)::bigint, \
                            COALESCE(sum(COALESCE(file_bytes, 0)), 0)::bigint \
                       FROM analytics.export_jobs \
                      WHERE status IN ('completed', 'failed', 'cancelled') \
                        AND created_at < $1",
                )
                .bind(ctx.cutoff)
                .fetch_one(&self.pool)
                .await?;
                Ok((json!({ "candidates": rows, "bytes": bytes }), rows, bytes))
            }
            DataClass::SearchSegments => {
                if self.search_tables_present().await? {
                    Err(RetentionError::validation(
                        "retention.search_schema_unknown",
                        "search segment schema is unknown to retention",
                    ))
                } else {
                    Ok((
                        json!({
                            "skipped": "search_tables_absent",
                            "candidates": 0,
                            "bytes": 0
                        }),
                        0,
                        0,
                    ))
                }
            }
            class if class.default_mechanism() == RetentionMechanism::BatchedDelete => {
                let (rows, bytes) = self.dry_run_batched(ctx).await?;
                Ok((json!({ "candidates": rows, "bytes": bytes }), rows, bytes))
            }
            _ => Ok((json!({ "candidates": 0, "bytes": 0 }), 0, 0)),
        }
    }

    async fn dry_run_batched(&self, ctx: &JobCtx<'_>) -> Result<(i64, i64), RetentionError> {
        let mut rows = 0i64;
        let mut bytes = 0i64;
        for step in batch_steps(ctx.data_class) {
            let sql = format!(
                "SELECT count(*)::bigint, COALESCE(sum(pg_column_size(t)), 0)::bigint \
                   FROM {} t WHERE {}",
                step.table, step.predicate
            );
            let (count, size): (i64, i64) = sqlx::query_as(&sql)
                .bind(ctx.cutoff)
                .fetch_one(&self.pool)
                .await?;
            rows += count;
            bytes += size;
        }
        Ok((rows, bytes))
    }

    async fn dry_run_raw_events(&self, ctx: &JobCtx<'_>) -> Result<(i64, i64), RetentionError> {
        let names: Vec<(String,)> = sqlx::query_as(
            "SELECT child.relname \
               FROM pg_inherits i \
               JOIN pg_class parent ON parent.oid = i.inhparent \
               JOIN pg_class child ON child.oid = i.inhrelid \
               JOIN pg_namespace ns ON ns.oid = child.relnamespace \
              WHERE i.inhparent = 'events.events'::regclass \
                AND ns.nspname = 'events' \
                AND child.relname ~ '^events_p[0-9]{8}$' \
              ORDER BY child.relname LIMIT 1000",
        )
        .fetch_all(&self.pool)
        .await?;
        let mut rows = 0i64;
        let mut bytes = 0i64;
        for (name,) in names {
            let Some(day) = partition_day(&name) else {
                continue;
            };
            if day_start(day + Duration::days(1)) <= ctx.cutoff {
                let count: i64 =
                    sqlx::query_scalar(&format!("SELECT count(*)::bigint FROM events.{name}"))
                        .fetch_one(&self.pool)
                        .await?;
                let size: i64 =
                    sqlx::query_scalar("SELECT pg_total_relation_size($1::regclass)::bigint")
                        .bind(format!("events.{name}"))
                        .fetch_one(&self.pool)
                        .await?;
                rows += count;
                bytes += size;
            }
        }
        let (default_rows, default_bytes): (i64, i64) = sqlx::query_as(
            "SELECT count(*)::bigint, COALESCE(sum(pg_column_size(t)), 0)::bigint \
               FROM events.events_default t WHERE t.occurred_at < $1",
        )
        .bind(ctx.cutoff)
        .fetch_one(&self.pool)
        .await?;
        rows += default_rows;
        bytes += default_bytes;
        Ok((rows, bytes))
    }

    async fn exec_batched_delete(
        &self,
        ctx: &JobCtx<'_>,
        state: &mut JobState,
        units: &mut u32,
    ) -> Result<ClassExec, RetentionError> {
        let steps = batch_steps(ctx.data_class);
        loop {
            let (step, ts, key) = parse_batch_cursor(&state.cursor)?;
            if step >= steps.len() {
                return Ok(ClassExec::Complete {
                    result: json!({
                        "deleted_rows": state.deleted_count,
                        "bytes_reclaimed": state.bytes_reclaimed
                    }),
                    extra_ledger: Vec::new(),
                });
            }
            if *units >= ctx.config.max_batches_per_job {
                return Ok(ClassExec::Defer {
                    result: json!({
                        "deleted_rows": state.deleted_count,
                        "bytes_reclaimed": state.bytes_reclaimed,
                        "deferred": true
                    }),
                });
            }
            let mut tx = self.pool.begin().await?;
            set_timeouts(&mut tx, ctx.config).await?;
            verify_lease_tx(&mut tx, ctx.lease).await?;
            if let Some(reason) =
                guard_block_reason(&mut tx, ctx.data_class, ctx.cutoff, Some(&ctx.policy)).await?
            {
                tx.rollback().await?;
                return Ok(ClassExec::Blocked { reason });
            }
            let (deleted, bytes, last_ts, last_key) = run_batch_step(
                &mut tx,
                &steps[step],
                ctx.cutoff,
                ctx.config.batch_rows,
                ts,
                key,
            )
            .await?;
            let (next_step, next_ts, next_key) = if deleted < ctx.config.batch_rows {
                (step + 1, None, None)
            } else {
                (step, last_ts, last_key)
            };
            let cursor = batch_cursor_json(next_step, next_ts, next_key);
            persist_progress(&mut tx, ctx.lease, &cursor, deleted, bytes, state).await?;
            tx.commit().await?;
            if deleted > 0 {
                *units += 1;
            }
            if next_step >= steps.len() {
                return Ok(ClassExec::Complete {
                    result: json!({
                        "deleted_rows": state.deleted_count,
                        "bytes_reclaimed": state.bytes_reclaimed
                    }),
                    extra_ledger: Vec::new(),
                });
            }
            if *units >= ctx.config.max_batches_per_job {
                return Ok(ClassExec::Defer {
                    result: json!({
                        "deleted_rows": state.deleted_count,
                        "bytes_reclaimed": state.bytes_reclaimed,
                        "deferred": true
                    }),
                });
            }
        }
    }

    async fn exec_raw_events(
        &self,
        ctx: &JobCtx<'_>,
        state: &mut JobState,
        units: &mut u32,
    ) -> Result<ClassExec, RetentionError> {
        let mut cursor = parse_raw_cursor(&state.cursor)?;
        if cursor.step >= 2 {
            let extra = default_extra_ledger(ctx, &cursor);
            return Ok(ClassExec::Complete {
                result: raw_result(state, &cursor),
                extra_ledger: extra,
            });
        }
        if !cursor.partitions_done {
            loop {
                if *units >= ctx.config.max_batches_per_job {
                    return Ok(ClassExec::Defer {
                        result: raw_result(state, &cursor),
                    });
                }
                let candidate =
                    next_expired_partition(&self.pool, cursor.after.as_deref(), ctx.cutoff).await?;
                let Some((name, day, ws, we)) = candidate else {
                    let mut tx = self.pool.begin().await?;
                    set_timeouts(&mut tx, ctx.config).await?;
                    verify_lease_tx(&mut tx, ctx.lease).await?;
                    if let Some(reason) =
                        guard_block_reason(&mut tx, ctx.data_class, ctx.cutoff, Some(&ctx.policy))
                            .await?
                    {
                        tx.rollback().await?;
                        return Ok(ClassExec::Blocked { reason });
                    }
                    cursor.partitions_done = true;
                    cursor.step = 1;
                    cursor.ts = None;
                    cursor.key = None;
                    let json = raw_cursor_json(&cursor);
                    persist_progress(&mut tx, ctx.lease, &json, 0, 0, state).await?;
                    tx.commit().await?;
                    break;
                };
                let mut tx = self.pool.begin().await?;
                set_timeouts(&mut tx, ctx.config).await?;
                lock_partitions(&mut tx).await?;
                lock_manifest(&mut tx, DATASET_SCOPE).await?;
                verify_lease_tx(&mut tx, ctx.lease).await?;
                if let Some(reason) =
                    guard_block_reason(&mut tx, ctx.data_class, ctx.cutoff, Some(&ctx.policy))
                        .await?
                {
                    tx.rollback().await?;
                    return Ok(ClassExec::Blocked { reason });
                }
                match partition_bound(&mut tx, &name, day).await? {
                    Some((actual, expected)) if actual == expected => {}
                    _ => {
                        return Err(RetentionError::validation(
                            "retention.partition_bound_invalid",
                            format!("events.{name} bound does not match its day"),
                        ));
                    }
                }
                let (active_compaction, blocks_present): (bool, bool) = sqlx::query_as(
                    "SELECT EXISTS ( \
                        SELECT 1 FROM ops.compaction_jobs \
                         WHERE tenant_id IS NULL \
                           AND status NOT IN ('completed', 'dead', 'cancelled') \
                           AND window_start < $2 AND window_end > $1), \
                     EXISTS ( \
                        SELECT 1 FROM events.event_blocks \
                         WHERE state IN ('building', 'ready', 'retiring') \
                           AND window_start < $2 AND window_end > $1)",
                )
                .bind(ws)
                .bind(we)
                .fetch_one(&mut *tx)
                .await?;
                if active_compaction || blocks_present {
                    record_skip(
                        &mut cursor.skipped,
                        if active_compaction {
                            "active_compaction"
                        } else {
                            "blocks_present"
                        },
                    );
                    cursor.after = Some(name);
                    let json = raw_cursor_json(&cursor);
                    persist_progress(&mut tx, ctx.lease, &json, 0, 0, state).await?;
                    tx.commit().await?;
                    *units += 1;
                    continue;
                }
                let rows: i64 =
                    sqlx::query_scalar(&format!("SELECT count(*)::bigint FROM events.{name}"))
                        .fetch_one(&mut *tx)
                        .await?;
                let bytes: i64 =
                    sqlx::query_scalar("SELECT pg_total_relation_size($1::regclass)::bigint")
                        .bind(format!("events.{name}"))
                        .fetch_one(&mut *tx)
                        .await?;
                let visible: Vec<Uuid> = sqlx::query_scalar(
                    "SELECT visible_blocks FROM events.block_manifest \
                      WHERE scope COLLATE \"C\" = $1 ORDER BY epoch DESC LIMIT 1",
                )
                .bind(DATASET_SCOPE)
                .fetch_optional(&mut *tx)
                .await?
                .unwrap_or_default();
                let mut transition = ManifestTransition::new(DATASET_SCOPE, ws, we, visible, we);
                transition.notes = json!({
                    "retention_expired": true,
                    "reason": "raw_events",
                    "partition": name,
                    "rows": rows,
                    "bytes": bytes,
                });
                let repo = PgBlockRepo::new(self.pool.clone());
                let epoch = repo.commit_generation(&mut tx, transition).await?;
                sqlx::query(
                    "INSERT INTO events.compaction_windows \
                        (window_start, window_end, tenant_id, state, \
                         visible_manifest_rev, fencing_token, updated_at) \
                     VALUES ($1, $2, NULL, 'expired', $3, 1, clock_timestamp()) \
                     ON CONFLICT ON CONSTRAINT compaction_windows_window_tenant_key \
                     DO UPDATE SET state = 'expired', \
                        visible_manifest_rev = GREATEST( \
                            events.compaction_windows.visible_manifest_rev, \
                            EXCLUDED.visible_manifest_rev), \
                        fencing_token = events.compaction_windows.fencing_token + 1, \
                        updated_at = clock_timestamp()",
                )
                .bind(ws)
                .bind(we)
                .bind(epoch.epoch)
                .execute(&mut *tx)
                .await?;
                drop_event_partition(&mut tx, &name).await?;
                let entry = LedgerEntry {
                    object_kind: "partition",
                    object_key: name.clone(),
                    rows_deleted: rows,
                    bytes_reclaimed: bytes,
                    manifest_epoch: Some(epoch.epoch),
                    detail: json!({
                        "window_start": ws.to_rfc3339(),
                        "window_end": we.to_rfc3339(),
                    }),
                };
                insert_ledger(&mut tx, ctx.run_id, ctx.job_id, ctx.data_class, &entry).await?;
                cursor.after = Some(name);
                let json = raw_cursor_json(&cursor);
                persist_progress(&mut tx, ctx.lease, &json, rows, bytes, state).await?;
                tx.commit().await?;
                *units += 1;
            }
        }
        loop {
            if cursor.step >= 2 {
                let extra = default_extra_ledger(ctx, &cursor);
                return Ok(ClassExec::Complete {
                    result: raw_result(state, &cursor),
                    extra_ledger: extra,
                });
            }
            if *units >= ctx.config.max_batches_per_job {
                return Ok(ClassExec::Defer {
                    result: raw_result(state, &cursor),
                });
            }
            let mut tx = self.pool.begin().await?;
            set_timeouts(&mut tx, ctx.config).await?;
            lock_partitions(&mut tx).await?;
            verify_lease_tx(&mut tx, ctx.lease).await?;
            if let Some(reason) =
                guard_block_reason(&mut tx, ctx.data_class, ctx.cutoff, Some(&ctx.policy)).await?
            {
                tx.rollback().await?;
                return Ok(ClassExec::Blocked { reason });
            }
            let (deleted, bytes, last_ts, last_key) = run_batch_step(
                &mut tx,
                &EVENTS_DEFAULT_STEP,
                ctx.cutoff,
                ctx.config.batch_rows,
                cursor.ts,
                cursor.key.clone(),
            )
            .await?;
            if deleted > 0 {
                cursor.default_rows += deleted;
                cursor.default_bytes += bytes;
                if deleted < ctx.config.batch_rows {
                    cursor.step = 2;
                    cursor.ts = None;
                    cursor.key = None;
                } else {
                    cursor.step = 1;
                    cursor.ts = last_ts;
                    cursor.key = last_key;
                }
                let json = raw_cursor_json(&cursor);
                persist_progress(&mut tx, ctx.lease, &json, deleted, bytes, state).await?;
                tx.commit().await?;
                *units += 1;
                if cursor.step >= 2 {
                    let extra = default_extra_ledger(ctx, &cursor);
                    return Ok(ClassExec::Complete {
                        result: raw_result(state, &cursor),
                        extra_ledger: extra,
                    });
                }
                continue;
            }
            cursor.step = 2;
            cursor.ts = None;
            cursor.key = None;
            let json = raw_cursor_json(&cursor);
            persist_progress(&mut tx, ctx.lease, &json, 0, 0, state).await?;
            tx.commit().await?;
            let extra = default_extra_ledger(ctx, &cursor);
            return Ok(ClassExec::Complete {
                result: raw_result(state, &cursor),
                extra_ledger: extra,
            });
        }
    }

    async fn exec_event_blocks(
        &self,
        ctx: &JobCtx<'_>,
        state: &mut JobState,
        units: &mut u32,
    ) -> Result<ClassExec, RetentionError> {
        let mut cursor = parse_blocks_cursor(&state.cursor)?;
        if !cursor.retiring_done {
            loop {
                if *units >= ctx.config.max_batches_per_job {
                    return Ok(ClassExec::Defer {
                        result: blocks_result(state, true),
                    });
                }
                let candidate = next_block_window(&self.pool, &cursor, ctx.cutoff).await?;
                let Some((ws, we)) = candidate else {
                    let mut tx = self.pool.begin().await?;
                    set_timeouts(&mut tx, ctx.config).await?;
                    verify_lease_tx(&mut tx, ctx.lease).await?;
                    if let Some(reason) =
                        guard_block_reason(&mut tx, ctx.data_class, ctx.cutoff, Some(&ctx.policy))
                            .await?
                    {
                        tx.rollback().await?;
                        return Ok(ClassExec::Blocked { reason });
                    }
                    cursor.retiring_done = true;
                    let json = blocks_cursor_json(&cursor);
                    persist_progress(&mut tx, ctx.lease, &json, 0, 0, state).await?;
                    tx.commit().await?;
                    break;
                };
                let mut tx = self.pool.begin().await?;
                set_timeouts(&mut tx, ctx.config).await?;
                lock_manifest(&mut tx, DATASET_SCOPE).await?;
                verify_lease_tx(&mut tx, ctx.lease).await?;
                if let Some(reason) =
                    guard_block_reason(&mut tx, ctx.data_class, ctx.cutoff, Some(&ctx.policy))
                        .await?
                {
                    tx.rollback().await?;
                    return Ok(ClassExec::Blocked { reason });
                }
                let window_state: Option<String> = sqlx::query_scalar(
                    "SELECT state FROM events.compaction_windows \
                      WHERE window_start = $1 AND window_end = $2 \
                        AND tenant_id IS NULL FOR UPDATE",
                )
                .bind(ws)
                .bind(we)
                .fetch_optional(&mut *tx)
                .await?;
                let active_job: bool = sqlx::query_scalar(
                    "SELECT EXISTS ( \
                        SELECT 1 FROM ops.compaction_jobs \
                         WHERE tenant_id IS NULL \
                           AND status NOT IN ('completed', 'dead', 'cancelled') \
                           AND window_start < $2 AND window_end > $1)",
                )
                .bind(ws)
                .bind(we)
                .fetch_one(&mut *tx)
                .await?;
                let active_state = matches!(
                    window_state.as_deref(),
                    Some("open" | "sealable" | "sealing" | "resealing" | "blocked_erasure")
                );
                if active_job || active_state {
                    cursor.after_start = Some(ws);
                    cursor.after_end = Some(we);
                    let json = blocks_cursor_json(&cursor);
                    persist_progress(&mut tx, ctx.lease, &json, 0, 0, state).await?;
                    tx.commit().await?;
                    *units += 1;
                    continue;
                }
                let blocks: Vec<(Uuid, i64, i64)> = sqlx::query_as(
                    "SELECT block_id, row_count, compressed_bytes \
                       FROM events.event_blocks \
                      WHERE state = 'ready' AND window_start = $1 AND window_end = $2 \
                      ORDER BY block_id FOR UPDATE",
                )
                .bind(ws)
                .bind(we)
                .fetch_all(&mut *tx)
                .await?;
                if blocks.is_empty() {
                    cursor.after_start = Some(ws);
                    cursor.after_end = Some(we);
                    let json = blocks_cursor_json(&cursor);
                    persist_progress(&mut tx, ctx.lease, &json, 0, 0, state).await?;
                    tx.commit().await?;
                    *units += 1;
                    continue;
                }
                let latest_visible: Vec<Uuid> = sqlx::query_scalar(
                    "SELECT visible_blocks FROM events.block_manifest \
                      WHERE scope COLLATE \"C\" = $1 ORDER BY epoch DESC LIMIT 1",
                )
                .bind(DATASET_SCOPE)
                .fetch_optional(&mut *tx)
                .await?
                .unwrap_or_default();
                let expired: HashSet<Uuid> = blocks.iter().map(|(id, _, _)| *id).collect();
                let visible: Vec<Uuid> = latest_visible
                    .into_iter()
                    .filter(|id| !expired.contains(id))
                    .collect();
                let mut rows_total = 0i64;
                let mut bytes_total = 0i64;
                for (_, rows, bytes) in &blocks {
                    rows_total += *rows;
                    bytes_total += *bytes;
                }
                let mut transition = ManifestTransition::new(DATASET_SCOPE, ws, we, visible, we);
                transition.supersede = blocks
                    .iter()
                    .map(|(id, _, _)| SupersedeBlock {
                        block_id: *id,
                        superseded_by: None,
                    })
                    .collect();
                transition.notes = json!({
                    "retention_expired": true,
                    "reason": "event_blocks",
                    "blocks": blocks.len(),
                    "rows": rows_total,
                    "bytes": bytes_total,
                });
                let repo = PgBlockRepo::new(self.pool.clone());
                let epoch = repo.commit_generation(&mut tx, transition).await?;
                sqlx::query(
                    "INSERT INTO events.compaction_windows \
                        (window_start, window_end, tenant_id, state, \
                         visible_manifest_rev, fencing_token, updated_at) \
                     VALUES ($1, $2, NULL, 'expired', $3, 1, clock_timestamp()) \
                     ON CONFLICT ON CONSTRAINT compaction_windows_window_tenant_key \
                     DO UPDATE SET state = 'expired', \
                        visible_manifest_rev = GREATEST( \
                            events.compaction_windows.visible_manifest_rev, \
                            EXCLUDED.visible_manifest_rev), \
                        fencing_token = events.compaction_windows.fencing_token + 1, \
                        updated_at = clock_timestamp()",
                )
                .bind(ws)
                .bind(we)
                .bind(epoch.epoch)
                .execute(&mut *tx)
                .await?;
                for (block_id, rows, bytes) in &blocks {
                    let entry = LedgerEntry {
                        object_kind: "block",
                        object_key: block_id.to_string(),
                        rows_deleted: *rows,
                        bytes_reclaimed: *bytes,
                        manifest_epoch: Some(epoch.epoch),
                        detail: json!({
                            "window_start": ws.to_rfc3339(),
                            "window_end": we.to_rfc3339(),
                            "block_id": block_id.to_string(),
                        }),
                    };
                    insert_ledger(&mut tx, ctx.run_id, ctx.job_id, ctx.data_class, &entry).await?;
                }
                cursor.after_start = Some(ws);
                cursor.after_end = Some(we);
                let json = blocks_cursor_json(&cursor);
                persist_progress(&mut tx, ctx.lease, &json, rows_total, bytes_total, state).await?;
                tx.commit().await?;
                *units += 1;
            }
        }
        loop {
            if *units >= ctx.config.max_batches_per_job {
                let more = retiring_candidates_exist_pool(&self.pool).await?;
                return Ok(if more {
                    ClassExec::Defer {
                        result: blocks_result(state, true),
                    }
                } else {
                    ClassExec::Complete {
                        result: blocks_result(state, false),
                        extra_ledger: Vec::new(),
                    }
                });
            }
            let mut tx = self.pool.begin().await?;
            set_timeouts(&mut tx, ctx.config).await?;
            lock_manifest(&mut tx, DATASET_SCOPE).await?;
            verify_lease_tx(&mut tx, ctx.lease).await?;
            if let Some(reason) =
                guard_block_reason(&mut tx, ctx.data_class, ctx.cutoff, Some(&ctx.policy)).await?
            {
                tx.rollback().await?;
                return Ok(ClassExec::Blocked { reason });
            }
            let deleted: Vec<Uuid> = sqlx::query_scalar(BLOCK_CLEANUP_SQL)
                .bind(DATASET_SCOPE)
                .bind(ctx.config.batch_rows)
                .fetch_all(&mut *tx)
                .await?;
            tx.commit().await?;
            if deleted.is_empty() {
                return Ok(ClassExec::Complete {
                    result: blocks_result(state, false),
                    extra_ledger: Vec::new(),
                });
            }
            *units += 1;
            if (deleted.len() as i64) < ctx.config.batch_rows {
                return Ok(ClassExec::Complete {
                    result: blocks_result(state, false),
                    extra_ledger: Vec::new(),
                });
            }
        }
    }

    async fn exec_search_segments(&self, ctx: &JobCtx<'_>) -> Result<ClassExec, RetentionError> {
        let mut tx = self.pool.begin().await?;
        set_timeouts(&mut tx, ctx.config).await?;
        verify_lease_tx(&mut tx, ctx.lease).await?;
        let blocked =
            guard_block_reason(&mut tx, ctx.data_class, ctx.cutoff, Some(&ctx.policy)).await?;
        tx.commit().await?;
        if let Some(reason) = blocked {
            return Ok(ClassExec::Blocked { reason });
        }
        if self.search_tables_present().await? {
            return Err(RetentionError::validation(
                "retention.search_schema_unknown",
                "search segment schema is unknown to retention",
            ));
        }
        Ok(ClassExec::Complete {
            result: json!({
                "skipped": "search_tables_absent",
                "candidates": 0,
                "bytes": 0
            }),
            extra_ledger: Vec::new(),
        })
    }

    async fn exec_export_files(
        &self,
        ctx: &JobCtx<'_>,
        state: &mut JobState,
        units: &mut u32,
    ) -> Result<ClassExec, RetentionError> {
        let mut cursor = parse_export_cursor(&state.cursor)?;
        loop {
            if *units >= ctx.config.max_batches_per_job {
                let more = export_candidate_exists(&self.pool, ctx.cutoff, &cursor).await?;
                return Ok(if more {
                    ClassExec::Defer {
                        result: export_result(state, true),
                    }
                } else {
                    ClassExec::Complete {
                        result: export_result(state, false),
                        extra_ledger: Vec::new(),
                    }
                });
            }
            let mut tx = self.pool.begin().await?;
            set_timeouts(&mut tx, ctx.config).await?;
            verify_lease_tx(&mut tx, ctx.lease).await?;
            if let Some(reason) =
                guard_block_reason(&mut tx, ctx.data_class, ctx.cutoff, Some(&ctx.policy)).await?
            {
                tx.rollback().await?;
                return Ok(ClassExec::Blocked { reason });
            }
            let candidate: Option<ExportJobCandidate> = sqlx::query_as(
                "SELECT export_id, file_path, file_bytes, created_at \
                       FROM analytics.export_jobs \
                      WHERE status IN ('completed', 'failed', 'cancelled') \
                        AND created_at < $1 \
                        AND ($2::timestamptz IS NULL \
                             OR (created_at, export_id) > ($2::timestamptz, $3::uuid)) \
                      ORDER BY created_at, export_id \
                      LIMIT 1 FOR UPDATE SKIP LOCKED",
            )
            .bind(ctx.cutoff)
            .bind(cursor.after_ts)
            .bind(cursor.after_id)
            .fetch_optional(&mut *tx)
            .await?;
            let Some((export_id, file_path, file_bytes, created_at)) = candidate else {
                tx.commit().await?;
                return Ok(ClassExec::Complete {
                    result: export_result(state, false),
                    extra_ledger: Vec::new(),
                });
            };
            let raw_path = file_path.as_deref().map(str::trim).unwrap_or("");
            let row_fallback = file_bytes.unwrap_or(0).max(0);
            let (bytes, removed) = if raw_path.is_empty() {
                (row_fallback, false)
            } else {
                let full = resolve_export_path(&ctx.config.export_dir, raw_path)?;
                delete_export_file(&full, row_fallback).await?
            };
            let entry = LedgerEntry {
                object_kind: "export_file",
                object_key: export_id.to_string(),
                rows_deleted: 1,
                bytes_reclaimed: bytes,
                manifest_epoch: None,
                detail: json!({
                    "export_id": export_id.to_string(),
                    "file_deleted": removed,
                }),
            };
            insert_ledger(&mut tx, ctx.run_id, ctx.job_id, ctx.data_class, &entry).await?;
            sqlx::query("DELETE FROM analytics.export_jobs WHERE export_id = $1")
                .bind(export_id)
                .execute(&mut *tx)
                .await?;
            cursor.after_ts = Some(created_at);
            cursor.after_id = Some(export_id);
            let json = export_cursor_json(&cursor);
            persist_progress(&mut tx, ctx.lease, &json, 1, bytes, state).await?;
            tx.commit().await?;
            *units += 1;
        }
    }

    async fn search_tables_present(&self) -> Result<bool, RetentionError> {
        let present: bool =
            sqlx::query_scalar("SELECT to_regclass('search.segment_blocks') IS NOT NULL")
                .fetch_one(&self.pool)
                .await?;
        Ok(present)
    }
}

#[derive(Debug, Clone, Copy)]
struct BatchStep {
    table: &'static str,
    predicate: &'static str,
    ts_expr: &'static str,
    key_expr: &'static str,
}

const EVENTS_DEFAULT_STEP: BatchStep = BatchStep {
    table: "events.events_default",
    predicate: "t.occurred_at < $1",
    ts_expr: "t.occurred_at",
    key_expr: "t.ctid::text",
};

fn batch_steps(class: DataClass) -> &'static [BatchStep] {
    match class {
        DataClass::IngestDedupe => &[BatchStep {
            table: "events.ingest_dedupe",
            predicate: "t.expires_at < $1",
            ts_expr: "t.expires_at",
            key_expr: "t.event_id::text",
        }],
        DataClass::EventQuarantine => &[BatchStep {
            table: "events.event_quarantine",
            predicate: "t.expires_at < $1",
            ts_expr: "t.expires_at",
            key_expr: "t.quarantine_id::text",
        }],
        DataClass::JourneyRuns => &[BatchStep {
            table: "journeys.journey_runs",
            predicate: "t.status IN ('completed', 'exited', 'cancelled', 'failed') \
                        AND t.ended_at < $1",
            ts_expr: "t.ended_at",
            key_expr: "t.run_id::text",
        }],
        DataClass::JourneySignals => &[BatchStep {
            table: "journeys.journey_signals",
            predicate: "t.status IN ('processed', 'failed') \
                        AND COALESCE(t.processed_at, t.received_at) < $1",
            ts_expr: "COALESCE(t.processed_at, t.received_at)",
            key_expr: "t.signal_id::text",
        }],
        DataClass::DeliveryJobsDone => &[BatchStep {
            table: "delivery.jobs",
            predicate: "t.status = 'completed' AND t.updated_at < $1",
            ts_expr: "t.updated_at",
            key_expr: "t.job_id::text",
        }],
        DataClass::DeliveryJobsDead => &[BatchStep {
            table: "delivery.jobs",
            predicate: "t.status = 'dead' AND t.updated_at < $1",
            ts_expr: "t.updated_at",
            key_expr: "t.job_id::text",
        }],
        DataClass::OutboundWebhooks => &[BatchStep {
            table: "delivery.outbound_webhook_events",
            predicate: "t.status IN ('delivered', 'dead', 'cancelled') \
                        AND t.updated_at < $1",
            ts_expr: "t.updated_at",
            key_expr: "t.webhook_event_id::text",
        }],
        DataClass::SegmentRuns => &[BatchStep {
            table: "segments.segment_runs",
            predicate: "t.status IN ('completed', 'failed') \
                        AND COALESCE(t.completed_at, t.started_at) < $1",
            ts_expr: "COALESCE(t.completed_at, t.started_at)",
            key_expr: "t.run_id::text",
        }],
        DataClass::SegmentSnapshots => &[BatchStep {
            table: "segments.segment_snapshots",
            predicate: "t.status IN ('completed', 'failed') \
                        AND COALESCE(t.completed_at, t.started_at) < $1",
            ts_expr: "COALESCE(t.completed_at, t.started_at)",
            key_expr: "t.snapshot_id::text",
        }],
        DataClass::ProjectionsRollups => &[
            BatchStep {
                table: "analytics.user_daily_features",
                predicate: "t.day < ($1::timestamptz AT TIME ZONE 'UTC')::date",
                ts_expr: "(t.day::timestamp AT TIME ZONE 'UTC')",
                key_expr: "t.user_id",
            },
            BatchStep {
                table: "analytics.segment_counts_daily",
                predicate: "t.day < ($1::timestamptz AT TIME ZONE 'UTC')::date",
                ts_expr: "(t.day::timestamp AT TIME ZONE 'UTC')",
                key_expr: "t.segment_id::text",
            },
            BatchStep {
                table: "analytics.projection_buckets",
                predicate: "t.bucket_start < COALESCE( \
                        (SELECT CASE WHEN d.retention_days IS NOT NULL \
                                     THEN clock_timestamp() - make_interval(days => d.retention_days) \
                                     ELSE $1::timestamptz END \
                           FROM analytics.projection_defs d \
                          WHERE d.projection_id = t.projection_id \
                            AND d.version = t.version), \
                        $1::timestamptz) \
                    AND (SELECT d.definition->>'bucket' \
                           FROM analytics.projection_defs d \
                          WHERE d.projection_id = t.projection_id \
                            AND d.version = t.version) IS DISTINCT FROM 'none'",
                ts_expr: "t.bucket_start",
                key_expr: "t.projection_id::text || ':' || t.version::text || ':' || t.group_key",
            },
        ],
        DataClass::ProviderEvents => &[BatchStep {
            table: "delivery.provider_events",
            predicate: "t.received_at < $1",
            ts_expr: "t.received_at",
            key_expr: "t.provider || ':' || t.provider_event_id",
        }],
        DataClass::SendLedger => &[BatchStep {
            table: "delivery.send_ledger",
            predicate: "t.created_at < $1",
            ts_expr: "t.created_at",
            key_expr: "t.message_id",
        }],
        DataClass::ConnectorDeliveries => &[BatchStep {
            table: "delivery.connector_deliveries",
            predicate: "t.status IN ('delivered', 'partial', 'failed', 'dead', 'cancelled') \
                        AND t.created_at < $1",
            ts_expr: "t.created_at",
            key_expr: "t.delivery_id::text",
        }],
        DataClass::UsageCounters => &[BatchStep {
            table: "app.usage_counters",
            predicate: "t.expires_at < $1",
            ts_expr: "t.expires_at",
            key_expr: "t.counter_key || ':' || t.bucket_kind || ':' \
                       || t.bucket_start::text || ':' || t.shard::text",
        }],
        DataClass::DeletionTombstones => &[BatchStep {
            table: "identity.deletion_requests",
            predicate: "t.status IN ('completed', 'failed', 'cancelled') \
                        AND t.requested_at < $1",
            ts_expr: "t.requested_at",
            key_expr: "t.request_id::text",
        }],
        DataClass::AuditLog => &[BatchStep {
            table: "app.audit_log",
            predicate: "t.created_at < $1",
            ts_expr: "t.created_at",
            key_expr: "t.seq::text",
        }],
        _ => &[],
    }
}

async fn run_batch_step(
    conn: &mut PgConnection,
    step: &BatchStep,
    cutoff: DateTime<Utc>,
    batch_rows: i64,
    ts: Option<DateTime<Utc>>,
    key: Option<String>,
) -> Result<(i64, i64, Option<DateTime<Utc>>, Option<String>), RetentionError> {
    let sql = format!(
        "WITH batch AS ( \
            SELECT t.ctid AS pk0 \
              FROM {table} t \
             WHERE {predicate} \
               AND ($3::timestamptz IS NULL \
                    OR {ts} > $3::timestamptz \
                    OR ({ts} = $3::timestamptz AND {key} > $4::text)) \
             ORDER BY {ts}, {key} \
             LIMIT $2 \
             FOR UPDATE SKIP LOCKED \
         ), deleted AS ( \
            DELETE FROM {table} t \
             USING batch b \
             WHERE t.ctid = b.pk0 \
            RETURNING {ts} AS ts, {key} AS key, pg_column_size(t) AS sz \
         ) \
         SELECT count(*)::bigint, \
                COALESCE(sum(sz), 0)::bigint, \
                (array_agg(ts ORDER BY ts DESC, key DESC))[1], \
                (array_agg(key ORDER BY ts DESC, key DESC))[1] \
           FROM deleted",
        table = step.table,
        predicate = step.predicate,
        ts = step.ts_expr,
        key = step.key_expr,
    );
    let row: (i64, i64, Option<DateTime<Utc>>, Option<String>) = sqlx::query_as(&sql)
        .bind(cutoff)
        .bind(batch_rows)
        .bind(ts)
        .bind(key)
        .fetch_one(&mut *conn)
        .await?;
    Ok(row)
}

fn invalid_cursor(detail: impl Into<String>) -> RetentionError {
    RetentionError::validation("retention.invalid_cursor", detail)
}

fn parse_skipped(value: Option<&Value>) -> Result<BTreeMap<String, i64>, RetentionError> {
    match value {
        None | Some(Value::Null) => Ok(BTreeMap::new()),
        Some(Value::Object(map)) => {
            let mut skipped = BTreeMap::new();
            for (reason, count) in map {
                if reason.is_empty() || reason.len() > 64 {
                    return Err(invalid_cursor("invalid skipped reason"));
                }
                let count = count
                    .as_i64()
                    .filter(|count| *count >= 0)
                    .ok_or_else(|| invalid_cursor("invalid skipped count"))?;
                skipped.insert(reason.clone(), count);
            }
            Ok(skipped)
        }
        _ => Err(invalid_cursor("invalid skipped map")),
    }
}

fn record_skip(skipped: &mut BTreeMap<String, i64>, reason: &str) {
    *skipped.entry(reason.to_string()).or_insert(0) += 1;
}

fn parse_opt_ts(
    value: Option<&Value>,
    field: &str,
) -> Result<Option<DateTime<Utc>>, RetentionError> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(raw)) => DateTime::parse_from_rfc3339(raw)
            .map(|dt| Some(dt.with_timezone(&Utc)))
            .map_err(|_| invalid_cursor(format!("invalid {field} timestamp"))),
        _ => Err(invalid_cursor(format!("invalid {field} timestamp"))),
    }
}

type ExportJobCandidate = (Uuid, Option<String>, Option<i64>, DateTime<Utc>);
type BatchCursor = (usize, Option<DateTime<Utc>>, Option<String>);

fn parse_batch_cursor(value: &Value) -> Result<BatchCursor, RetentionError> {
    let map = match value {
        Value::Null => return Ok((0, None, None)),
        Value::Object(map) => map,
        _ => return Err(invalid_cursor("cursor must be an object")),
    };
    if map.is_empty() {
        return Ok((0, None, None));
    }
    let step = match map.get("step") {
        None | Some(Value::Null) => 0usize,
        Some(Value::Number(number)) => number
            .as_u64()
            .and_then(|value| usize::try_from(value).ok())
            .filter(|value| *value <= 64)
            .ok_or_else(|| invalid_cursor("invalid step"))?,
        _ => return Err(invalid_cursor("invalid step")),
    };
    let ts = parse_opt_ts(map.get("ts"), "ts")?;
    let key = match map.get("key") {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) => Some(text.clone()),
        _ => return Err(invalid_cursor("invalid key")),
    };
    if ts.is_some() != key.is_some() {
        return Err(invalid_cursor("cursor ts/key must be paired"));
    }
    Ok((step, ts, key))
}

fn batch_cursor_json(step: usize, ts: Option<DateTime<Utc>>, key: Option<String>) -> Value {
    json!({ "step": step, "ts": ts, "key": key })
}

#[derive(Debug, Clone, Default)]
struct RawCursor {
    partitions_done: bool,
    after: Option<String>,
    step: u8,
    ts: Option<DateTime<Utc>>,
    key: Option<String>,
    default_rows: i64,
    default_bytes: i64,
    skipped: BTreeMap<String, i64>,
}

fn parse_raw_cursor(value: &Value) -> Result<RawCursor, RetentionError> {
    let map = match value {
        Value::Null => return Ok(RawCursor::default()),
        Value::Object(map) => map,
        _ => return Err(invalid_cursor("cursor must be an object")),
    };
    if map.is_empty() {
        return Ok(RawCursor::default());
    }
    let partitions_done = match map.get("partitions_done") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(flag)) => *flag,
        _ => return Err(invalid_cursor("invalid partitions_done")),
    };
    let after = match map.get("after") {
        None | Some(Value::Null) => None,
        Some(Value::String(name)) => {
            if partition_day(name).is_none() {
                return Err(invalid_cursor("invalid partition name"));
            }
            Some(name.clone())
        }
        _ => return Err(invalid_cursor("invalid partition name")),
    };
    let step = match map.get("step") {
        None | Some(Value::Null) => 0u8,
        Some(Value::Number(number)) => number
            .as_u64()
            .and_then(|value| u8::try_from(value).ok())
            .filter(|value| *value <= 2)
            .ok_or_else(|| invalid_cursor("invalid step"))?,
        _ => return Err(invalid_cursor("invalid step")),
    };
    let ts = parse_opt_ts(map.get("ts"), "ts")?;
    let key = match map.get("key") {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) => Some(text.clone()),
        _ => return Err(invalid_cursor("invalid key")),
    };
    if ts.is_some() != key.is_some() {
        return Err(invalid_cursor("cursor ts/key must be paired"));
    }
    let default_rows = match map.get("default_rows") {
        None | Some(Value::Null) => 0i64,
        Some(Value::Number(number)) => number
            .as_i64()
            .filter(|value| *value >= 0)
            .ok_or_else(|| invalid_cursor("invalid default_rows"))?,
        _ => return Err(invalid_cursor("invalid default_rows")),
    };
    let default_bytes = match map.get("default_bytes") {
        None | Some(Value::Null) => 0i64,
        Some(Value::Number(number)) => number
            .as_i64()
            .filter(|value| *value >= 0)
            .ok_or_else(|| invalid_cursor("invalid default_bytes"))?,
        _ => return Err(invalid_cursor("invalid default_bytes")),
    };
    let skipped = parse_skipped(map.get("skipped"))?;
    Ok(RawCursor {
        partitions_done,
        after,
        step,
        ts,
        key,
        default_rows,
        default_bytes,
        skipped,
    })
}

fn raw_cursor_json(cursor: &RawCursor) -> Value {
    json!({
        "partitions_done": cursor.partitions_done,
        "after": cursor.after,
        "step": cursor.step,
        "ts": cursor.ts,
        "key": cursor.key,
        "default_rows": cursor.default_rows,
        "default_bytes": cursor.default_bytes,
        "skipped": cursor.skipped,
    })
}

fn raw_result(state: &JobState, cursor: &RawCursor) -> Value {
    json!({
        "deleted_rows": state.deleted_count,
        "bytes_reclaimed": state.bytes_reclaimed,
        "default_rows": cursor.default_rows,
        "default_bytes": cursor.default_bytes,
        "skipped": cursor.skipped,
    })
}

fn default_extra_ledger(ctx: &JobCtx<'_>, cursor: &RawCursor) -> Vec<LedgerEntry> {
    if cursor.default_rows == 0 && cursor.default_bytes == 0 {
        return Vec::new();
    }
    vec![LedgerEntry {
        object_kind: "row_batch",
        object_key: "events.events_default".to_string(),
        rows_deleted: cursor.default_rows,
        bytes_reclaimed: cursor.default_bytes,
        manifest_epoch: None,
        detail: json!({
            "window_start": ctx.window_start.to_rfc3339(),
            "window_end": ctx.window_end.to_rfc3339(),
        }),
    }]
}

fn partition_day(name: &str) -> Option<NaiveDate> {
    let digits = name.strip_prefix("events_p")?;
    if digits.len() != 8 || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    NaiveDate::parse_from_str(digits, "%Y%m%d").ok()
}

fn day_start(day: NaiveDate) -> DateTime<Utc> {
    DateTime::from_naive_utc_and_offset(day.and_time(NaiveTime::MIN), Utc)
}

async fn next_expired_partition(
    pool: &PgPool,
    after: Option<&str>,
    cutoff: DateTime<Utc>,
) -> Result<Option<(String, NaiveDate, DateTime<Utc>, DateTime<Utc>)>, RetentionError> {
    let names: Vec<(String,)> = sqlx::query_as(
        "SELECT child.relname \
           FROM pg_inherits i \
           JOIN pg_class parent ON parent.oid = i.inhparent \
           JOIN pg_class child ON child.oid = i.inhrelid \
           JOIN pg_namespace ns ON ns.oid = child.relnamespace \
          WHERE i.inhparent = 'events.events'::regclass \
            AND ns.nspname = 'events' \
            AND child.relname ~ '^events_p[0-9]{8}$' \
            AND ($2::text IS NULL OR child.relname COLLATE \"C\" > $2) \
          ORDER BY child.relname COLLATE \"C\" LIMIT 1000",
    )
    .bind(after)
    .bind(after)
    .fetch_all(pool)
    .await?;
    for (name,) in names {
        let Some(day) = partition_day(&name) else {
            continue;
        };
        let Some(next_day) = day.succ_opt() else {
            continue;
        };
        let ws = day_start(day);
        let we = day_start(next_day);
        if we <= cutoff {
            return Ok(Some((name, day, ws, we)));
        }
        break;
    }
    Ok(None)
}

#[derive(Debug, Clone, Default)]
struct BlocksCursor {
    after_start: Option<DateTime<Utc>>,
    after_end: Option<DateTime<Utc>>,
    retiring_done: bool,
    skipped: BTreeMap<String, i64>,
}

fn parse_blocks_cursor(value: &Value) -> Result<BlocksCursor, RetentionError> {
    let map = match value {
        Value::Null => return Ok(BlocksCursor::default()),
        Value::Object(map) => map,
        _ => return Err(invalid_cursor("cursor must be an object")),
    };
    if map.is_empty() {
        return Ok(BlocksCursor::default());
    }
    let after_start = parse_opt_ts(map.get("after_start"), "after_start")?;
    let after_end = parse_opt_ts(map.get("after_end"), "after_end")?;
    if after_start.is_some() != after_end.is_some() {
        return Err(invalid_cursor("block window bounds must be paired"));
    }
    let retiring_done = match map.get("retiring_done") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(flag)) => *flag,
        _ => return Err(invalid_cursor("invalid retiring_done")),
    };
    let skipped = parse_skipped(map.get("skipped"))?;
    Ok(BlocksCursor {
        after_start,
        after_end,
        retiring_done,
        skipped,
    })
}

fn blocks_cursor_json(cursor: &BlocksCursor) -> Value {
    json!({
        "after_start": cursor.after_start,
        "after_end": cursor.after_end,
        "retiring_done": cursor.retiring_done,
        "skipped": cursor.skipped,
    })
}

fn blocks_result(state: &JobState, deferred: bool) -> Value {
    json!({
        "deleted_rows": state.deleted_count,
        "bytes_reclaimed": state.bytes_reclaimed,
        "deferred": deferred,
    })
}

async fn next_block_window(
    pool: &PgPool,
    cursor: &BlocksCursor,
    cutoff: DateTime<Utc>,
) -> Result<Option<(DateTime<Utc>, DateTime<Utc>)>, RetentionError> {
    let row: Option<(DateTime<Utc>, DateTime<Utc>)> = sqlx::query_as(
        "SELECT window_start, window_end \
           FROM events.event_blocks \
          WHERE state = 'ready' AND window_end <= $1 \
            AND ($2::timestamptz IS NULL \
                 OR (window_start, window_end) > ($2::timestamptz, $3::timestamptz)) \
          ORDER BY window_start, window_end \
          LIMIT 1",
    )
    .bind(cutoff)
    .bind(cursor.after_start)
    .bind(cursor.after_end)
    .fetch_optional(pool)
    .await?;
    Ok(row)
}

const BLOCK_CLEANUP_SQL: &str = "UPDATE events.event_blocks b \
     SET state = 'deleted', data = ''::bytea \
   WHERE b.block_id IN ( \
         SELECT c.block_id \
           FROM events.event_blocks c \
          WHERE c.state = 'retiring' \
            AND c.superseded_by IS NULL \
            AND NOT (c.block_id = ANY(COALESCE( \
                  (SELECT m.visible_blocks FROM events.block_manifest m \
                    WHERE m.scope COLLATE \"C\" = $1 \
                    ORDER BY m.epoch DESC LIMIT 1), \
                  '{}'::uuid[]))) \
            AND NOT EXISTS ( \
                  SELECT 1 FROM ops.compaction_jobs j \
                   WHERE j.tenant_id IS NULL \
                     AND j.status NOT IN ('completed', 'dead', 'cancelled') \
                     AND j.window_start < c.window_end \
                     AND j.window_end > c.window_start) \
          ORDER BY c.block_id \
          LIMIT $2 \
          FOR UPDATE OF c SKIP LOCKED) \
   RETURNING b.block_id";

async fn retiring_candidates_exist_pool(pool: &PgPool) -> Result<bool, RetentionError> {
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS ( \
            SELECT 1 FROM events.event_blocks c \
             WHERE c.state = 'retiring' \
               AND c.superseded_by IS NULL \
               AND NOT (c.block_id = ANY(COALESCE( \
                     (SELECT m.visible_blocks FROM events.block_manifest m \
                       WHERE m.scope COLLATE \"C\" = $1 \
                       ORDER BY m.epoch DESC LIMIT 1), \
                     '{}'::uuid[]))) \
               AND NOT EXISTS ( \
                     SELECT 1 FROM ops.compaction_jobs j \
                      WHERE j.tenant_id IS NULL \
                        AND j.status NOT IN ('completed', 'dead', 'cancelled') \
                        AND j.window_start < c.window_end \
                        AND j.window_end > c.window_start))",
    )
    .bind(DATASET_SCOPE)
    .fetch_one(pool)
    .await?;
    Ok(exists)
}

#[derive(Debug, Clone, Default)]
struct ExportCursor {
    after_ts: Option<DateTime<Utc>>,
    after_id: Option<Uuid>,
}

fn parse_export_cursor(value: &Value) -> Result<ExportCursor, RetentionError> {
    let map = match value {
        Value::Null => return Ok(ExportCursor::default()),
        Value::Object(map) => map,
        _ => return Err(invalid_cursor("cursor must be an object")),
    };
    if map.is_empty() {
        return Ok(ExportCursor::default());
    }
    let after_ts = parse_opt_ts(map.get("after_ts"), "after_ts")?;
    let after_id = match map.get("after_id") {
        None | Some(Value::Null) => None,
        Some(Value::String(raw)) => {
            Some(Uuid::parse_str(raw).map_err(|_| invalid_cursor("invalid export cursor id"))?)
        }
        _ => return Err(invalid_cursor("invalid export cursor id")),
    };
    if after_ts.is_some() != after_id.is_some() {
        return Err(invalid_cursor("cursor ts/id must be paired"));
    }
    Ok(ExportCursor { after_ts, after_id })
}

fn export_cursor_json(cursor: &ExportCursor) -> Value {
    json!({
        "after_ts": cursor.after_ts,
        "after_id": cursor.after_id,
    })
}

fn export_result(state: &JobState, deferred: bool) -> Value {
    json!({
        "deleted_rows": state.deleted_count,
        "bytes_reclaimed": state.bytes_reclaimed,
        "deferred": deferred,
    })
}

async fn export_candidate_exists(
    pool: &PgPool,
    cutoff: DateTime<Utc>,
    cursor: &ExportCursor,
) -> Result<bool, RetentionError> {
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS ( \
            SELECT 1 FROM analytics.export_jobs \
             WHERE status IN ('completed', 'failed', 'cancelled') \
               AND created_at < $1 \
               AND ($2::timestamptz IS NULL \
                    OR (created_at, export_id) > ($2::timestamptz, $3::uuid)))",
    )
    .bind(cutoff)
    .bind(cursor.after_ts)
    .bind(cursor.after_id)
    .fetch_one(pool)
    .await?;
    Ok(exists)
}

fn invalid_export_path() -> RetentionError {
    RetentionError::validation(
        "retention.invalid_export_path",
        "export path escapes the configured export directory",
    )
}

fn resolve_export_path(export_dir: &str, raw: &str) -> Result<PathBuf, RetentionError> {
    if raw.is_empty() || raw.contains('\0') {
        return Err(invalid_export_path());
    }
    let relative = Path::new(raw);
    if relative.is_absolute() {
        return Err(invalid_export_path());
    }
    if raw
        .split('/')
        .any(|segment| segment.is_empty() || segment == "." || segment == "..")
    {
        return Err(invalid_export_path());
    }
    if !relative
        .components()
        .all(|component| matches!(component, Component::Normal(_)))
    {
        return Err(invalid_export_path());
    }
    Ok(Path::new(export_dir).join(relative))
}

async fn delete_export_file(path: &Path, row_fallback: i64) -> Result<(i64, bool), RetentionError> {
    match tokio::fs::metadata(path).await {
        Ok(meta) => {
            let bytes = i64::try_from(meta.len()).unwrap_or(i64::MAX);
            match tokio::fs::remove_file(path).await {
                Ok(()) => Ok((bytes, true)),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok((bytes, false)),
                Err(error) => Err(RetentionError::Io {
                    code: "retention.export_file_delete_failed",
                    detail: format!("remove failed: {:?}", error.kind()),
                }),
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok((row_fallback, false)),
        Err(error) => Err(RetentionError::Io {
            code: "retention.export_file_delete_failed",
            detail: format!("metadata failed: {:?}", error.kind()),
        }),
    }
}

/// Aggregate retention metrics for Prometheus scraping (no PII).
pub async fn metrics_snapshot(pool: &PgPool) -> Result<RetentionMetrics, RetentionError> {
    let pending: Vec<(String, i64)> = sqlx::query_as(
        "SELECT data_class, count(*)::bigint \
           FROM ops.retention_jobs \
          WHERE status IN ('pending', 'claimed', 'running', 'verifying', 'failed') \
          GROUP BY data_class ORDER BY data_class",
    )
    .fetch_all(pool)
    .await?;
    let totals: Vec<(String, i64, i64)> = sqlx::query_as(
        "SELECT data_class, COALESCE(sum(rows_deleted), 0)::bigint, \
                COALESCE(sum(bytes_reclaimed), 0)::bigint \
           FROM ops.retention_deletions \
          GROUP BY data_class ORDER BY data_class",
    )
    .fetch_all(pool)
    .await?;
    let mut deleted_rows = Vec::with_capacity(totals.len());
    let mut reclaimed_bytes = Vec::with_capacity(totals.len());
    for (class, rows, bytes) in totals {
        deleted_rows.push((class.clone(), rows));
        reclaimed_bytes.push((class, bytes));
    }
    let failed: Vec<(String, String, i64)> = sqlx::query_as(
        "SELECT data_class, COALESCE(last_error, 'unknown'), count(*)::bigint \
           FROM ops.retention_jobs \
          WHERE status IN ('failed', 'dead') \
          GROUP BY data_class, COALESCE(last_error, 'unknown') \
          ORDER BY data_class, 2",
    )
    .fetch_all(pool)
    .await?;
    let lag_seconds: Vec<(String, f64)> = sqlx::query_as(
        "SELECT data_class, \
                GREATEST(EXTRACT(EPOCH FROM (clock_timestamp() - min(window_end))), 0)::double precision \
           FROM ops.retention_jobs \
          WHERE status IN ('pending', 'claimed', 'running', 'verifying', 'failed') \
          GROUP BY data_class ORDER BY data_class",
    )
    .fetch_all(pool)
    .await?;
    let dryrun_candidates: Vec<(String, i64)> = sqlx::query_as(
        "SELECT data_class, \
                CASE WHEN (result->>'candidates') ~ '^[0-9]+$' \
                     THEN (result->>'candidates')::bigint ELSE 0 END \
           FROM ( \
             SELECT DISTINCT ON (data_class) data_class, result \
               FROM ops.retention_jobs \
              WHERE dry_run = true AND status = 'completed' \
              ORDER BY data_class, updated_at DESC, job_id DESC) latest \
          ORDER BY data_class",
    )
    .fetch_all(pool)
    .await?;
    let blocked: Vec<(String, i64)> = sqlx::query_as(
        "SELECT result->>'blocked', count(*)::bigint \
           FROM ops.retention_jobs \
          WHERE status = 'completed' \
            AND result ? 'blocked' \
            AND result->>'blocked' IS NOT NULL \
          GROUP BY result->>'blocked' ORDER BY 1",
    )
    .fetch_all(pool)
    .await?;
    Ok(RetentionMetrics {
        pending,
        deleted_rows,
        reclaimed_bytes,
        failed,
        lag_seconds,
        dryrun_candidates,
        blocked,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn parses_iso_and_shorthand_rule_durations() {
        assert_eq!(parse_rule_duration("P7D"), Some(7 * 86_400));
        assert_eq!(parse_rule_duration("PT10S"), Some(10));
        assert_eq!(parse_rule_duration("P1DT2H"), Some(86_400 + 7_200));
        assert_eq!(parse_rule_duration("30s"), Some(30));
        assert_eq!(parse_rule_duration("2w"), Some(14 * 86_400));
        assert_eq!(parse_rule_duration("0d"), None);
        assert_eq!(parse_rule_duration("PT"), None);
        assert_eq!(parse_rule_duration("5x"), None);
    }

    #[test]
    fn skip_map_rejects_invalid_and_accumulates() {
        let mut skipped = BTreeMap::new();
        record_skip(&mut skipped, "active_compaction");
        record_skip(&mut skipped, "active_compaction");
        assert_eq!(skipped.get("active_compaction"), Some(&2));
        assert!(parse_skipped(Some(&json!({"": 1}))).is_err());
        assert!(parse_skipped(Some(&json!({"blocks_present": -1}))).is_err());
        assert_eq!(
            parse_skipped(Some(&json!({"blocks_present": 3})))
                .unwrap()
                .get("blocks_present"),
            Some(&3)
        );
    }

    #[test]
    fn rejects_unsafe_export_paths() {
        for raw in ["/etc/passwd", "../x", "./x", "a//b", "a/./b", "a/../b"] {
            assert!(resolve_export_path("/tmp/exports", raw).is_err(), "{raw:?}");
        }
        assert_eq!(
            resolve_export_path("/tmp/exports", "2026/export.csv").unwrap(),
            PathBuf::from("/tmp/exports/2026/export.csv")
        );
    }
}
