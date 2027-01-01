//! STO-003 time-window seal compaction: crash-safe block build, manifest
//! visibility, bounded log retirement, orphan GC and reconciliation.
//!
//! All SQL is parameterized and bounded. Source log rows are never physically
//! deleted; `compacted_seq`/`compacted_at` retire them only after the dataset
//! manifest epoch that contains their blocks is committed.

use std::collections::HashSet;
use std::ffi::CString;
use std::time::Instant;

use arrow_array::types::{UInt16Type, UInt8Type};
use arrow_array::{
    Array, DictionaryArray, FixedSizeBinaryArray, RecordBatch, StringArray,
    TimestampMicrosecondArray, UInt16Array, UInt64Array,
};
use chrono::{DateTime, Duration, Utc};
use open_engage_domain::{
    CanonicalJson, CustomerId, EventEnvelope, EventId, EventSource, EventType, IngestSeq,
    MessageId, SubjectRef,
};
use open_engage_formats::{
    BlockCodec, BlockCodecV1, BlockWriteOptions, CodecError, ColumnProjection, EventCodec,
    EventCodecV1, MAX_BLOCK_BYTES,
};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use sqlx::postgres::{PgConnection, PgPool, PgRow};
use sqlx::Row;
use tracing::Instrument;
use uuid::Uuid;

use crate::blocks::{
    lock_manifest, BlockError, BlockMeta, BlockRepo, ManifestEpoch, ManifestTransition,
    PgBlockRepo, MAX_VISIBLE_BLOCKS,
};
use crate::durable::is_retryable_db_error;
use crate::promoted::{PromotedError, PromotedProperties};

/// Default seal window width (24 hours).
pub const DEFAULT_WINDOW_WIDTH_SECONDS: i64 = 86_400;
/// Default filesystem path measured for headroom reserve.
pub const DEFAULT_HEADROOM_PATH: &str = ".";
/// Cumulative dataset manifest scope.
const MANIFEST_SCOPE: &str = "dataset";
/// Logical checksum domain separation prefix.
const LOGICAL_CHECKSUM_PREFIX: &[u8] = b"openengage.compaction.logical.v1\0";
const STALE_LEASE_CODE: &str = "compaction.stale_lease";
const RECONCILIATION_CODE: &str = "compaction.reconciliation_failed";
const HEADROOM_ERROR_CODE: &str = "compaction.headroom_reserve";
const MANIFEST_FULL_CODE: &str = "compaction.manifest_full";

const MAX_WINDOW_WIDTH: Duration = Duration::days(366);
const MAX_SHORT_DURATION: Duration = Duration::hours(24);
const MAX_ORPHAN_GRACE: Duration = Duration::days(7);
const MAX_ATTEMPTS: i32 = 100;
const MAX_ROWS_PER_BLOCK: usize = 1_000_000;
const MAX_UNCOMPRESSED_BYTES: usize = 1024 * 1024 * 1024;
const MAX_CLEANUP_BATCH_ROWS: usize = 100_000;
const MAX_SWEEP_LIMIT: usize = 10_000;
const MAX_JOBS_PER_RUN: u32 = 1_000;
const MAX_WINDOW_STEPS: usize = 10_000;

/// A half-open UTC compaction window `[window_start, window_end)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CompactionWindow {
    pub window_start: DateTime<Utc>,
    pub window_end: DateTime<Utc>,
}

impl CompactionWindow {
    pub fn new(
        window_start: DateTime<Utc>,
        window_end: DateTime<Utc>,
    ) -> Result<Self, CompactionError> {
        if window_end <= window_start {
            return Err(CompactionError::Validation {
                code: "compaction.invalid_window",
                detail: "window_end must be after window_start".to_string(),
            });
        }
        Ok(Self {
            window_start,
            window_end,
        })
    }

    fn validate(&self) -> Result<(), CompactionError> {
        if self.window_end <= self.window_start {
            return Err(CompactionError::Validation {
                code: "compaction.invalid_window",
                detail: "window_end must be after window_start".to_string(),
            });
        }
        Ok(())
    }
}

/// Bounded number of jobs one `Compactor::run_once` pass may process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompactionBudget(u32);

impl CompactionBudget {
    pub fn new(value: u32) -> Result<Self, CompactionError> {
        if !(1..=1_000).contains(&value) {
            return Err(CompactionError::Validation {
                code: "compaction.invalid_budget",
                detail: "compaction budget must be between 1 and 1000".to_string(),
            });
        }
        Ok(Self(value))
    }

    pub fn value(self) -> u32 {
        self.0
    }
}

/// Compaction worker configuration with validated bounds.
#[derive(Debug, Clone, PartialEq)]
pub struct CompactionConfig {
    pub window_width: Duration,
    pub seal_delay: Duration,
    pub lease_ttl: Duration,
    pub max_attempts: i32,
    pub retry_backoff: Duration,
    pub defer_delay: Duration,
    pub max_rows_per_block: usize,
    pub max_block_bytes: usize,
    pub max_uncompressed_bytes: usize,
    pub cleanup_batch_rows: usize,
    pub orphan_grace: Duration,
    pub sweep_limit: usize,
    pub headroom_reserve_fraction: f64,
    pub headroom_path: String,
    pub max_jobs_per_run: u32,
}

impl Default for CompactionConfig {
    fn default() -> Self {
        Self {
            window_width: Duration::seconds(DEFAULT_WINDOW_WIDTH_SECONDS),
            seal_delay: Duration::minutes(5),
            lease_ttl: Duration::minutes(5),
            max_attempts: 5,
            retry_backoff: Duration::seconds(30),
            defer_delay: Duration::seconds(60),
            max_rows_per_block: 10_000,
            max_block_bytes: MAX_BLOCK_BYTES,
            max_uncompressed_bytes: 256 * 1024 * 1024,
            cleanup_batch_rows: 5_000,
            orphan_grace: Duration::hours(1),
            sweep_limit: 100,
            headroom_reserve_fraction: 0.1,
            headroom_path: DEFAULT_HEADROOM_PATH.to_string(),
            max_jobs_per_run: 10,
        }
    }
}

impl CompactionConfig {
    pub fn validate(&self) -> Result<(), CompactionError> {
        let invalid = |detail: &str| CompactionError::Validation {
            code: "compaction.invalid_config",
            detail: detail.to_string(),
        };
        let width_micros = self
            .window_width
            .num_microseconds()
            .ok_or_else(|| invalid("window_width is out of range"))?;
        if width_micros <= 0 || width_micros % 1_000_000 != 0 {
            return Err(invalid(
                "window_width must be a positive whole number of seconds",
            ));
        }
        if self.window_width > MAX_WINDOW_WIDTH {
            return Err(invalid("window_width must not exceed 366 days"));
        }
        if self
            .seal_delay
            .num_microseconds()
            .is_none_or(|value| value < 0)
            || self.seal_delay > MAX_SHORT_DURATION
        {
            return Err(invalid("seal_delay must be between 0 and 24 hours"));
        }
        if self
            .lease_ttl
            .num_microseconds()
            .is_none_or(|value| value <= 0)
            || self.lease_ttl > MAX_SHORT_DURATION
        {
            return Err(invalid("lease_ttl must be between 1 second and 24 hours"));
        }
        if self.max_attempts < 1 || self.max_attempts > MAX_ATTEMPTS {
            return Err(invalid("max_attempts must be between 1 and 100"));
        }
        if self
            .retry_backoff
            .num_microseconds()
            .is_none_or(|value| value < 0)
            || self.retry_backoff > MAX_SHORT_DURATION
        {
            return Err(invalid("retry_backoff must be between 0 and 24 hours"));
        }
        if self
            .defer_delay
            .num_microseconds()
            .is_none_or(|value| value < 0)
            || self.defer_delay > MAX_SHORT_DURATION
        {
            return Err(invalid("defer_delay must be between 0 and 24 hours"));
        }
        if self.max_rows_per_block == 0 || self.max_rows_per_block > MAX_ROWS_PER_BLOCK {
            return Err(invalid("max_rows_per_block must be between 1 and 1000000"));
        }
        if self.max_block_bytes == 0 || self.max_block_bytes > MAX_BLOCK_BYTES {
            return Err(invalid("max_block_bytes is out of bounds"));
        }
        if self.max_uncompressed_bytes == 0 || self.max_uncompressed_bytes > MAX_UNCOMPRESSED_BYTES
        {
            return Err(invalid(
                "max_uncompressed_bytes must be between 1 and 1 GiB",
            ));
        }
        if self.cleanup_batch_rows == 0 || self.cleanup_batch_rows > MAX_CLEANUP_BATCH_ROWS {
            return Err(invalid("cleanup_batch_rows must be between 1 and 100000"));
        }
        if self
            .orphan_grace
            .num_microseconds()
            .is_none_or(|value| value < 0)
            || self.orphan_grace > MAX_ORPHAN_GRACE
        {
            return Err(invalid("orphan_grace must be between 0 and 7 days"));
        }
        if self.sweep_limit == 0 || self.sweep_limit > MAX_SWEEP_LIMIT {
            return Err(invalid("sweep_limit must be between 1 and 10000"));
        }
        if !self.headroom_reserve_fraction.is_finite()
            || !(0.0..=1.0).contains(&self.headroom_reserve_fraction)
        {
            return Err(invalid(
                "headroom_reserve_fraction must be a finite fraction in [0,1]",
            ));
        }
        if self.headroom_path.trim().is_empty() {
            return Err(invalid("headroom_path must not be blank"));
        }
        if self.max_jobs_per_run == 0 || self.max_jobs_per_run > MAX_JOBS_PER_RUN {
            return Err(invalid("max_jobs_per_run must be between 1 and 1000"));
        }
        Ok(())
    }

    fn lease_seconds(&self) -> f64 {
        duration_seconds(self.lease_ttl)
    }

    fn defer_seconds(&self) -> f64 {
        duration_seconds(self.defer_delay)
    }

    fn orphan_grace_seconds(&self) -> f64 {
        duration_seconds(self.orphan_grace)
    }

    fn retry_backoff_seconds(&self, attempt: i32) -> f64 {
        let exponent = attempt.saturating_sub(1).clamp(0, 30) as u32;
        let cap = MAX_SHORT_DURATION.num_microseconds().unwrap_or(i64::MAX);
        let micros = self
            .retry_backoff
            .num_microseconds()
            .unwrap_or(0)
            .clamp(0, cap)
            .saturating_mul(1_i64 << exponent)
            .min(cap);
        micros as f64 / 1_000_000.0
    }
}

fn duration_seconds(duration: Duration) -> f64 {
    let micros = duration.num_microseconds().unwrap_or(i64::MAX);
    micros as f64 / 1_000_000.0
}

fn aligned_window_start(occurred_at: DateTime<Utc>, width_seconds: i64) -> Option<DateTime<Utc>> {
    if width_seconds <= 0 {
        return None;
    }
    let aligned = occurred_at
        .timestamp()
        .div_euclid(width_seconds)
        .checked_mul(width_seconds)?;
    DateTime::<Utc>::from_timestamp(aligned, 0)
}

/// Bounded index-seek stepping over aligned windows that still have unretired
/// rows at or before `cutoff`. Stops at the first window that ends after the
/// cutoff and caps total steps so scheduler/metrics never scan full history.
pub(crate) async fn collect_unsealed_windows(
    pool: &PgPool,
    width_seconds: i64,
    cutoff: DateTime<Utc>,
    limit: i64,
    skip_jobs: bool,
) -> sqlx::Result<Vec<(DateTime<Utc>, DateTime<Utc>)>> {
    let mut windows = Vec::new();
    if width_seconds <= 0 || limit <= 0 {
        return Ok(windows);
    }
    let width = Duration::seconds(width_seconds);
    // The scheduler skips sealed windows so late unretired rows are never
    // re-sealed into a second manifest. Metrics keep sealed windows so rows
    // stranded by a dead cleanup job stay visible as unsealed/lag.
    let states: Vec<String> = if skip_jobs {
        ["sealed", "blocked_erasure", "resealing", "sealing"]
            .into_iter()
            .map(str::to_string)
            .collect()
    } else {
        ["blocked_erasure", "resealing"]
            .into_iter()
            .map(str::to_string)
            .collect()
    };
    let mut cursor: Option<DateTime<Utc>> = None;
    let mut steps = 0usize;
    while steps < MAX_WINDOW_STEPS {
        if windows.len() as i64 >= limit {
            return Ok(windows);
        }
        steps += 1;
        let earliest: Option<DateTime<Utc>> = sqlx::query_scalar(
            "SELECT occurred_at FROM events.events \
              WHERE compacted_seq IS NULL AND occurred_at < $1 \
                AND ($2::timestamptz IS NULL OR occurred_at >= $2) \
              ORDER BY occurred_at ASC, event_id ASC \
              LIMIT 1",
        )
        .bind(cutoff)
        .bind(cursor)
        .fetch_optional(pool)
        .await?;
        let Some(earliest) = earliest else {
            return Ok(windows);
        };
        let Some(window_start) = aligned_window_start(earliest, width_seconds) else {
            return Ok(windows);
        };
        let Some(window_end) = window_start.checked_add_signed(width) else {
            return Ok(windows);
        };
        if window_end > cutoff {
            return Ok(windows);
        }
        cursor = Some(window_end);
        let excluded: bool = sqlx::query_scalar(
            "SELECT EXISTS ( \
                 SELECT 1 FROM events.compaction_windows cw \
                  WHERE cw.window_start = $1 AND cw.window_end = $2 \
                    AND cw.tenant_id IS NULL \
                    AND cw.state = ANY($3) \
             ) OR ($4 AND EXISTS ( \
                 SELECT 1 FROM ops.compaction_jobs j \
                  WHERE j.kind = 'seal' AND j.tenant_id IS NULL AND j.level = 0 \
                    AND j.window_start = $1 AND j.window_end = $2 \
                    AND j.status NOT IN ('completed', 'dead', 'cancelled') \
             ))",
        )
        .bind(window_start)
        .bind(window_end)
        .bind(&states)
        .bind(skip_jobs)
        .fetch_one(pool)
        .await?;
        if !excluded {
            windows.push((window_start, window_end));
        }
    }
    if (windows.len() as i64) < limit {
        tracing::warn!(
            max_steps = MAX_WINDOW_STEPS,
            width_seconds,
            "compaction window scan stopped at the step cap; results may be incomplete"
        );
    }
    Ok(windows)
}

/// Typed compaction error with stable codes and no raw database detail.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CompactionError {
    #[error("compaction validation failed ({code}): {detail}")]
    Validation { code: &'static str, detail: String },
    #[error("compaction lease is ({code})")]
    StaleLease { code: &'static str },
    #[error("compaction reconciliation failed ({code}): {detail}")]
    Reconciliation { code: &'static str, detail: String },
    #[error("compaction corruption ({code}): {detail}")]
    Corrupt { code: &'static str, detail: String },
    #[error("compaction database failure ({code})")]
    Database {
        code: &'static str,
        sqlstate: Option<String>,
        constraint: Option<String>,
        retryable: bool,
    },
}

impl CompactionError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Validation { code, .. }
            | Self::StaleLease { code }
            | Self::Reconciliation { code, .. }
            | Self::Corrupt { code, .. }
            | Self::Database { code, .. } => code,
        }
    }

    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::Database {
                retryable: true,
                ..
            }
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

    fn reconciliation(detail: impl Into<String>) -> Self {
        Self::Reconciliation {
            code: RECONCILIATION_CODE,
            detail: detail.into(),
        }
    }

    fn manifest_full(detail: impl Into<String>) -> Self {
        Self::Validation {
            code: MANIFEST_FULL_CODE,
            detail: detail.into(),
        }
    }

    fn corrupt(detail: impl Into<String>) -> Self {
        Self::Corrupt {
            code: "block.corrupt",
            detail: detail.into(),
        }
    }
}

impl From<BlockError> for CompactionError {
    fn from(error: BlockError) -> Self {
        match error {
            BlockError::Corrupt { code, detail } => Self::Corrupt { code, detail },
            BlockError::Validation { code, detail } => Self::Validation { code, detail },
            BlockError::NotFound { .. } => {
                Self::reconciliation("required block or manifest row is missing")
            }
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

impl From<PromotedError> for CompactionError {
    fn from(error: PromotedError) -> Self {
        match error {
            PromotedError::Db { retryable } => Self::Database {
                code: "compaction.database_error",
                sqlstate: None,
                constraint: None,
                retryable,
            },
            PromotedError::InvalidInput { code, detail, .. } => Self::Validation { code, detail },
            PromotedError::Conflict { .. } => {
                Self::validation("compaction.promoted_conflict", "promoted registry conflict")
            }
            PromotedError::NotFound { .. } => {
                Self::reconciliation("promoted registry row is missing")
            }
        }
    }
}

impl From<sqlx::Error> for CompactionError {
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
                "compaction.database_unavailable"
            } else {
                "compaction.database_error"
            },
            sqlstate,
            constraint,
            retryable,
        }
    }
}

/// Filesystem capacity summary for headroom reserve decisions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Headroom {
    pub free_bytes: u64,
    pub usable_bytes: u64,
}

/// Measure filesystem headroom using `statvfs` (no file is created).
pub fn headroom(path: &str) -> Result<Headroom, CompactionError> {
    let c_path = CString::new(path.as_bytes()).map_err(|_| {
        CompactionError::validation(
            "compaction.invalid_headroom_path",
            "headroom path contains a NUL byte",
        )
    })?;
    let mut stats = std::mem::MaybeUninit::<libc::statvfs>::zeroed();
    // SAFETY: `stats` is valid writable memory and `c_path` is NUL-terminated.
    let result = unsafe { libc::statvfs(c_path.as_ptr(), stats.as_mut_ptr()) };
    if result != 0 {
        return Err(CompactionError::validation(
            "compaction.headroom_unavailable",
            "filesystem statistics are unavailable",
        ));
    }
    // SAFETY: `statvfs` succeeded and initialized `stats`.
    let stats = unsafe { stats.assume_init() };
    let unit = if stats.f_frsize > 0 {
        stats.f_frsize
    } else {
        stats.f_bsize
    };
    let usable_bytes = (stats.f_blocks as u64).saturating_mul(unit);
    let free_bytes = (stats.f_bavail as u64).saturating_mul(unit);
    Ok(Headroom {
        free_bytes,
        usable_bytes,
    })
}

fn reserve_bytes(headroom: Headroom, fraction: f64) -> u64 {
    let clamped = fraction.clamp(0.0, 1.0);
    let raw = (headroom.usable_bytes as f64 * clamped).ceil();
    raw.min(headroom.usable_bytes as f64) as u64
}

/// True when free space is below `peak_extra + ceil(usable * fraction)`.
pub fn should_defer(headroom: Headroom, peak_extra: u64, fraction: f64) -> bool {
    let reserve = reserve_bytes(headroom, fraction);
    headroom.free_bytes < peak_extra.saturating_add(reserve)
}

/// Deterministic logical checksum over sorted events (encoded envelope bytes).
pub fn logical_checksum(events: &[EventEnvelope]) -> Result<String, CompactionError> {
    let mut ordered: Vec<&EventEnvelope> = events.iter().collect();
    ordered.sort_by_key(|event| (event.occurred_at, event.event_id));
    let mut hasher = LogicalHasher::new();
    for event in ordered {
        hasher.update(event)?;
    }
    Ok(hasher.summary().checksum)
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct LogicalSummary {
    row_count: i64,
    encoded_bytes: i64,
    checksum: String,
}

struct LogicalHasher {
    hasher: Sha256,
    row_count: i64,
    encoded_bytes: i64,
}

impl LogicalHasher {
    fn new() -> Self {
        let mut hasher = Sha256::new();
        hasher.update(LOGICAL_CHECKSUM_PREFIX);
        Self {
            hasher,
            row_count: 0,
            encoded_bytes: 0,
        }
    }

    fn update(&mut self, event: &EventEnvelope) -> Result<(), CompactionError> {
        let encoded = EventCodecV1
            .encode(event)
            .map_err(|error| CompactionError::Validation {
                code: error.code(),
                detail: "event envelope failed validation".to_string(),
            })?;
        let length = u32::try_from(encoded.as_bytes().len()).map_err(|_| {
            CompactionError::validation(
                "compaction.event_too_large",
                "encoded event exceeds u32 length",
            )
        })?;
        self.hasher.update(length.to_be_bytes());
        self.hasher.update(encoded.as_bytes());
        self.row_count = self.row_count.saturating_add(1);
        self.encoded_bytes = self
            .encoded_bytes
            .saturating_add(encoded.as_bytes().len() as i64);
        Ok(())
    }

    fn summary(&self) -> LogicalSummary {
        LogicalSummary {
            row_count: self.row_count,
            encoded_bytes: self.encoded_bytes,
            checksum: hex::encode(self.hasher.clone().finalize()),
        }
    }
}

/// Decode all events from a verified Parquet block.
pub fn decode_block_events(bytes: &[u8]) -> Result<Vec<EventEnvelope>, CompactionError> {
    let mut events = Vec::new();
    stream_block_events(bytes, |event| {
        events.push(event);
        Ok(())
    })?;
    Ok(events)
}

fn stream_block_events<F>(bytes: &[u8], mut visit: F) -> Result<(), CompactionError>
where
    F: FnMut(EventEnvelope) -> Result<(), CompactionError>,
{
    let projection = ColumnProjection::All;
    let stream = BlockCodecV1
        .read(bytes, &projection, None)
        .map_err(|_| CompactionError::corrupt("block could not be decoded"))?;
    for batch in stream {
        let batch =
            batch.map_err(|_| CompactionError::corrupt("block stream could not be decoded"))?;
        for event in decode_batch_events(&batch)? {
            visit(event)?;
        }
    }
    Ok(())
}

fn decode_batch_events(batch: &RecordBatch) -> Result<Vec<EventEnvelope>, CompactionError> {
    let event_id = column::<FixedSizeBinaryArray>(batch, "event_id")?;
    let occurred_at = column::<TimestampMicrosecondArray>(batch, "occurred_at")?;
    let received_at = column::<TimestampMicrosecondArray>(batch, "received_at")?;
    let event_type = column::<DictionaryArray<UInt16Type>>(batch, "event_type")?;
    let event_type_values = event_type
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| CompactionError::corrupt("event_type dictionary is invalid"))?;
    let schema_version = column::<UInt16Array>(batch, "schema_version")?;
    let format_version = column::<UInt16Array>(batch, "format_version")?;
    let customer_id = column::<StringArray>(batch, "customer_id")?;
    let external_id = column::<StringArray>(batch, "external_id")?;
    let anonymous_id = column::<StringArray>(batch, "anonymous_id")?;
    let message_id = column::<StringArray>(batch, "message_id")?;
    let source = column::<DictionaryArray<UInt8Type>>(batch, "source")?;
    let source_values = source
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| CompactionError::corrupt("source dictionary is invalid"))?;
    let ingest_seq = column::<UInt64Array>(batch, "ingest_seq")?;
    let properties = column::<StringArray>(batch, "properties")?;

    let mut events = Vec::with_capacity(batch.num_rows());
    for row in 0..batch.num_rows() {
        let id_bytes = event_id.value(row);
        let uuid = Uuid::from_slice(id_bytes)
            .map_err(|_| CompactionError::corrupt("event_id is not a UUID"))?;
        let event_id_value = EventId::try_new(&uuid.to_string())
            .map_err(|_| CompactionError::corrupt("event_id is invalid"))?;
        let occurred = DateTime::<Utc>::from_timestamp_micros(occurred_at.value(row))
            .ok_or_else(|| CompactionError::corrupt("occurred_at is out of range"))?;
        let received = DateTime::<Utc>::from_timestamp_micros(received_at.value(row))
            .ok_or_else(|| CompactionError::corrupt("received_at is out of range"))?;
        if event_type.is_null(row) || source.is_null(row) {
            return Err(CompactionError::corrupt(
                "required dictionary value is null",
            ));
        }
        let type_index = event_type.keys().value(row) as usize;
        let source_index = source.keys().value(row) as usize;
        if event_type_values.is_null(type_index) || source_values.is_null(source_index) {
            return Err(CompactionError::corrupt("dictionary value is null"));
        }
        let event_type_value = EventType::try_new(event_type_values.value(type_index))
            .map_err(|_| CompactionError::corrupt("event_type is invalid"))?;
        let source_value = match source_values.value(source_index) {
            "http" => EventSource::Http,
            "batch" => EventSource::Batch,
            "sdk" => EventSource::Sdk,
            "import" => EventSource::Import,
            "internal" => EventSource::Internal,
            _ => return Err(CompactionError::corrupt("source value is invalid")),
        };
        let subject = SubjectRef {
            customer_id: optional_string(customer_id, row)
                .map(CustomerId::try_new)
                .transpose()
                .map_err(|_| CompactionError::corrupt("customer_id is invalid"))?,
            external_id: optional_string(external_id, row),
            anonymous_id: optional_string(anonymous_id, row),
        };
        let message_id_value = optional_string(message_id, row)
            .map(MessageId::try_new)
            .transpose()
            .map_err(|_| CompactionError::corrupt("message_id is invalid"))?;
        let properties_value = CanonicalJson::parse_json(properties.value(row))
            .map_err(|_| CompactionError::corrupt("properties JSON is invalid"))?;
        let ingest_value = if ingest_seq.is_null(row) {
            None
        } else {
            let raw = ingest_seq.value(row);
            let signed = i64::try_from(raw)
                .map_err(|_| CompactionError::corrupt("ingest_seq is out of range"))?;
            Some(IngestSeq(signed))
        };
        events.push(EventEnvelope {
            event_id: event_id_value,
            occurred_at: occurred,
            received_at: received,
            event_type: event_type_value,
            subject,
            message_id: message_id_value,
            schema_version: schema_version.value(row),
            format_version: format_version.value(row),
            properties: properties_value,
            source: source_value,
            ingest_seq: ingest_value,
        });
    }
    Ok(events)
}

fn column<'a, T: 'static>(batch: &'a RecordBatch, name: &str) -> Result<&'a T, CompactionError> {
    let index = batch
        .schema()
        .fields()
        .iter()
        .position(|field| field.name() == name)
        .ok_or_else(|| CompactionError::corrupt("block column is missing"))?;
    batch
        .column(index)
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| CompactionError::corrupt("block column has an unexpected type"))
}

fn optional_string(array: &StringArray, row: usize) -> Option<String> {
    if array.is_null(row) {
        None
    } else {
        Some(array.value(row).to_string())
    }
}

/// Result of a successful seal or resumed cleanup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SealReport {
    pub job_id: Uuid,
    pub window: CompactionWindow,
    pub generation: i32,
    pub manifest_epoch: i64,
    pub row_count: i64,
    pub output_block_ids: Vec<Uuid>,
    pub logical_input_bytes: i64,
    pub bytes_written: i64,
    pub wal_bytes: i64,
    pub bytes_read: i64,
    pub temp_bytes_peak: i64,
    pub cleanup_batches: i64,
    pub rows_marked: i64,
    pub logical_checksum: String,
    /// Child phase durations for this seal attempt, accumulated by label.
    pub phase_durations: Vec<(String, std::time::Duration)>,
}

/// Outcome of `Sealer::seal_window`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SealOutcome {
    Sealed(SealReport),
    AlreadySealed {
        job_id: Uuid,
        window: CompactionWindow,
        manifest_epoch: i64,
        output_block_ids: Vec<Uuid>,
    },
    Deferred {
        job_id: Uuid,
        window: CompactionWindow,
        reason: String,
        free_bytes: u64,
        usable_bytes: u64,
        peak_extra_bytes: u64,
        reserve_bytes: u64,
    },
    Empty {
        job_id: Uuid,
        window: CompactionWindow,
    },
}

/// Outcome of enqueueing a seal job for one window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnqueueOutcome {
    Enqueued(Uuid),
    Deduplicated(Uuid),
}

/// Bounded summary of one `Compactor::run_once` pass.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CompactionRunReport {
    pub swept_orphans: u64,
    pub enqueued: u64,
    pub claimed: u64,
    pub sealed: u64,
    pub already_sealed: u64,
    pub empty: u64,
    pub deferred: u64,
    pub outcomes: Vec<SealOutcome>,
    /// `(kind, phase, elapsed)` for each seal attempt in this pass.
    pub job_durations: Vec<(String, String, std::time::Duration)>,
}

/// Fencing lease required for sealer mutations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompactionLease {
    pub job_id: Uuid,
    pub window: CompactionWindow,
    pub fencing_token: i64,
    pub lease_id: Uuid,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CleanupBase {
    job_id: Uuid,
    window: CompactionWindow,
    generation: i32,
    manifest_epoch: i64,
    row_count: i64,
    output_block_ids: Vec<Uuid>,
    logical_input_bytes: i64,
    bytes_written: i64,
    wal_bytes: i64,
    bytes_read: i64,
    temp_bytes_peak: i64,
    logical_checksum: String,
}

impl CleanupBase {
    fn report(&self, cleanup_batches: i64, rows_marked: i64) -> SealReport {
        SealReport {
            job_id: self.job_id,
            window: self.window,
            generation: self.generation,
            manifest_epoch: self.manifest_epoch,
            row_count: self.row_count,
            output_block_ids: self.output_block_ids.clone(),
            logical_input_bytes: self.logical_input_bytes,
            bytes_written: self.bytes_written,
            wal_bytes: self.wal_bytes,
            bytes_read: self.bytes_read,
            temp_bytes_peak: self.temp_bytes_peak,
            cleanup_batches,
            rows_marked,
            logical_checksum: self.logical_checksum.clone(),
            phase_durations: Vec::new(),
        }
    }
}

#[derive(Debug)]
struct JobRow {
    job_id: Uuid,
    kind: String,
    tenant_id: Option<Uuid>,
    window_start: DateTime<Utc>,
    window_end: DateTime<Utc>,
    level: i16,
    status: String,
    attempt: i32,
    max_attempts: i32,
    lease_id: Option<Uuid>,
    lease_live: bool,
    fencing_token: i64,
    output_block_id: Option<Uuid>,
    result: Value,
}

impl JobRow {
    fn matches_lease(&self, lease: &CompactionLease, window: CompactionWindow) -> bool {
        self.job_id == lease.job_id
            && self.kind == "seal"
            && self.tenant_id.is_none()
            && self.level == 0
            && self.window_start == window.window_start
            && self.window_end == window.window_end
            && lease.window == window
            && self.fencing_token == lease.fencing_token
            && self.lease_id == Some(lease.lease_id)
            && self.lease_live
            && is_active_status(&self.status)
    }
}

fn is_active_status(status: &str) -> bool {
    matches!(
        status,
        "claimed" | "building" | "verified" | "manifest_committed" | "cleanup_pending"
    )
}

async fn fetch_job_row(
    conn: &mut PgConnection,
    job_id: Uuid,
    lock: bool,
) -> Result<Option<JobRow>, CompactionError> {
    let sql = if lock {
        "SELECT job_id, kind, tenant_id, window_start, window_end, level, status, attempt, \
                max_attempts, lease_id, \
                COALESCE(lease_until > clock_timestamp(), false) AS lease_live, \
                fencing_token, output_block_id, result \
           FROM ops.compaction_jobs WHERE job_id = $1 FOR UPDATE"
    } else {
        "SELECT job_id, kind, tenant_id, window_start, window_end, level, status, attempt, \
                max_attempts, lease_id, \
                COALESCE(lease_until > clock_timestamp(), false) AS lease_live, \
                fencing_token, output_block_id, result \
           FROM ops.compaction_jobs WHERE job_id = $1"
    };
    let row = sqlx::query(sql)
        .bind(job_id)
        .fetch_optional(&mut *conn)
        .await?;
    row.as_ref().map(job_row_from_pg).transpose()
}

fn job_row_from_pg(row: &PgRow) -> Result<JobRow, CompactionError> {
    Ok(JobRow {
        job_id: row.try_get("job_id")?,
        kind: row.try_get("kind")?,
        tenant_id: row.try_get("tenant_id")?,
        window_start: row.try_get("window_start")?,
        window_end: row.try_get("window_end")?,
        level: row.try_get("level")?,
        status: row.try_get("status")?,
        attempt: row.try_get("attempt")?,
        max_attempts: row.try_get("max_attempts")?,
        lease_id: row.try_get("lease_id")?,
        lease_live: row.try_get("lease_live")?,
        fencing_token: row.try_get("fencing_token")?,
        output_block_id: row.try_get("output_block_id")?,
        result: row.try_get("result")?,
    })
}

fn log_failure_update_error(
    lease: &CompactionLease,
    stage: &'static str,
    error_class: &'static str,
) {
    tracing::warn!(
        job_id = %lease.job_id,
        stage,
        error_class,
        "compaction failure update failed"
    );
}

async fn lock_window(
    conn: &mut PgConnection,
    window: CompactionWindow,
) -> Result<(), CompactionError> {
    sqlx::query(
        "SELECT pg_advisory_xact_lock(hashtextextended('events.window:' || \
         (extract(epoch from $1) * 1000000)::bigint::text || ':' || \
         (extract(epoch from $2) * 1000000)::bigint::text, 0))",
    )
    .bind(window.window_start)
    .bind(window.window_end)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

fn source_row_invalid() -> CompactionError {
    CompactionError::validation(
        "compaction.source_row_invalid",
        "source event row is invalid",
    )
}

async fn fetch_source_rows(
    pool: &PgPool,
    window: CompactionWindow,
    cursor: Option<(DateTime<Utc>, Uuid)>,
    limit: usize,
) -> Result<Vec<EventEnvelope>, CompactionError> {
    let cursor_at = cursor.map(|(occurred_at, _)| occurred_at);
    let cursor_id = cursor.map(|(_, event_id)| event_id);
    let limit = i64::try_from(limit).map_err(|_| {
        CompactionError::validation(
            "compaction.invalid_config",
            "row batch limit is out of range",
        )
    })?;
    let rows = sqlx::query(
        "SELECT occurred_at, event_id, user_id, type, received_at, properties, \
                message_id, anonymous_id, source, ingest_seq \
           FROM events.events \
          WHERE occurred_at >= $1 AND occurred_at < $2 AND compacted_seq IS NULL \
            AND ($3::timestamptz IS NULL \
                 OR (occurred_at, event_id) > ($3::timestamptz, $4::uuid)) \
          ORDER BY occurred_at ASC, event_id ASC \
          LIMIT $5",
    )
    .bind(window.window_start)
    .bind(window.window_end)
    .bind(cursor_at)
    .bind(cursor_id)
    .bind(limit)
    .fetch_all(pool)
    .await?;
    let mut events = Vec::with_capacity(rows.len());
    for row in &rows {
        events.push(event_from_source_row(row)?);
    }
    Ok(events)
}

fn event_from_source_row(row: &PgRow) -> Result<EventEnvelope, CompactionError> {
    let occurred_at: DateTime<Utc> = row.try_get("occurred_at")?;
    let event_uuid: Uuid = row.try_get("event_id")?;
    let user_id: String = row.try_get("user_id")?;
    let type_text: String = row.try_get("type")?;
    let received_at: DateTime<Utc> = row.try_get("received_at")?;
    let properties: Value = row.try_get("properties")?;
    let message_id: Option<String> = row.try_get("message_id")?;
    let anonymous_id: Option<String> = row.try_get("anonymous_id")?;
    let source: String = row.try_get("source")?;
    let ingest_seq: Option<i64> = row.try_get("ingest_seq")?;

    let event_id = EventId::try_new(&event_uuid.to_string()).map_err(|_| source_row_invalid())?;
    let event_type = EventType::try_new(type_text).map_err(|_| source_row_invalid())?;
    let customer_id = CustomerId::try_new(user_id).map_err(|_| source_row_invalid())?;
    let message_id = message_id
        .map(MessageId::try_new)
        .transpose()
        .map_err(|_| source_row_invalid())?;
    let properties =
        CanonicalJson::from_properties(&properties).map_err(|_| source_row_invalid())?;
    let source = match source.as_str() {
        "http" => EventSource::Http,
        "batch" => EventSource::Batch,
        "sdk" => EventSource::Sdk,
        "import" => EventSource::Import,
        "internal" => EventSource::Internal,
        _ => return Err(source_row_invalid()),
    };
    Ok(EventEnvelope {
        event_id,
        occurred_at,
        received_at,
        event_type,
        subject: SubjectRef {
            customer_id: Some(customer_id),
            external_id: None,
            anonymous_id,
        },
        message_id,
        schema_version: 0,
        format_version: 1,
        properties,
        source,
        ingest_seq: ingest_seq.map(IngestSeq),
    })
}

fn parse_stored_result(
    value: &Value,
    job_id: Uuid,
    window: CompactionWindow,
) -> Result<CleanupBase, CompactionError> {
    let stored_job_id = value
        .get("job_id")
        .and_then(Value::as_str)
        .ok_or_else(|| CompactionError::reconciliation("stored job id is missing"))?;
    let stored_job_id = Uuid::parse_str(stored_job_id)
        .map_err(|_| CompactionError::reconciliation("stored job id is invalid"))?;
    if stored_job_id != job_id {
        return Err(CompactionError::reconciliation(
            "stored job id does not match the job",
        ));
    }
    let stored_start = result_datetime(value, "window_start")?;
    let stored_end = result_datetime(value, "window_end")?;
    if stored_start != window.window_start || stored_end != window.window_end {
        return Err(CompactionError::reconciliation(
            "stored window does not match the job",
        ));
    }
    let generation_raw = result_i64(value, "generation")?;
    let generation = i32::try_from(generation_raw)
        .map_err(|_| CompactionError::reconciliation("stored generation is invalid"))?;
    let manifest_epoch = result_i64(value, "manifest_epoch")?;
    let row_count = result_i64(value, "row_count")?;
    let logical_input_bytes = result_i64(value, "logical_input_bytes")?;
    let bytes_written = result_i64(value, "bytes_written")?;
    if generation < 1
        || manifest_epoch < 1
        || row_count < 1
        || logical_input_bytes < 0
        || bytes_written < 0
    {
        return Err(CompactionError::reconciliation(
            "stored seal result has invalid counters",
        ));
    }
    let checksum = value
        .get("logical_checksum")
        .and_then(Value::as_str)
        .filter(|checksum| !checksum.is_empty())
        .ok_or_else(|| CompactionError::reconciliation("stored checksum is missing"))?
        .to_string();
    let raw_ids = value
        .get("output_block_ids")
        .and_then(Value::as_array)
        .ok_or_else(|| CompactionError::reconciliation("stored output block list is missing"))?;
    if raw_ids.is_empty() || raw_ids.len() > MAX_VISIBLE_BLOCKS {
        return Err(CompactionError::reconciliation(
            "stored output block list is out of bounds",
        ));
    }
    let mut output_block_ids = Vec::with_capacity(raw_ids.len());
    let mut seen = HashSet::with_capacity(raw_ids.len());
    for raw in raw_ids {
        let text = raw
            .as_str()
            .ok_or_else(|| CompactionError::reconciliation("stored block id is invalid"))?;
        let block_id = Uuid::parse_str(text)
            .map_err(|_| CompactionError::reconciliation("stored block id is invalid"))?;
        if block_id.is_nil() || !seen.insert(block_id) {
            return Err(CompactionError::reconciliation(
                "stored output block ids are invalid",
            ));
        }
        output_block_ids.push(block_id);
    }
    let bytes_read = result_i64(value, "bytes_read")?;
    let wal_bytes = result_i64(value, "wal_bytes")?;
    let temp_bytes_peak = result_i64(value, "temp_bytes_peak")?;
    if bytes_read < 0 || wal_bytes < 0 || temp_bytes_peak < 0 {
        return Err(CompactionError::reconciliation(
            "stored seal result has negative counters",
        ));
    }
    Ok(CleanupBase {
        job_id,
        window,
        generation,
        manifest_epoch,
        row_count,
        output_block_ids,
        logical_input_bytes,
        bytes_written,
        wal_bytes,
        bytes_read,
        temp_bytes_peak,
        logical_checksum: checksum,
    })
}

fn result_i64(value: &Value, key: &str) -> Result<i64, CompactionError> {
    value
        .get(key)
        .and_then(Value::as_i64)
        .ok_or_else(|| CompactionError::reconciliation("stored seal result is incomplete"))
}

fn result_datetime(value: &Value, key: &str) -> Result<DateTime<Utc>, CompactionError> {
    let raw = value
        .get(key)
        .ok_or_else(|| CompactionError::reconciliation("stored seal result is incomplete"))?;
    serde_json::from_value::<DateTime<Utc>>(raw.clone())
        .map_err(|_| CompactionError::reconciliation("stored timestamp is invalid"))
}

fn validate_manifest_notes(
    epoch: &ManifestEpoch,
    base: &CleanupBase,
) -> Result<(), CompactionError> {
    let notes = &epoch.notes;
    let job_id = notes
        .get("job_id")
        .and_then(Value::as_str)
        .ok_or_else(|| CompactionError::reconciliation("manifest notes are incomplete"))?;
    if job_id != base.job_id.to_string() {
        return Err(CompactionError::reconciliation(
            "manifest notes job_id does not match",
        ));
    }
    let window_start = result_datetime(notes, "window_start")
        .map_err(|_| CompactionError::reconciliation("manifest notes are invalid"))?;
    let window_end = result_datetime(notes, "window_end")
        .map_err(|_| CompactionError::reconciliation("manifest notes are invalid"))?;
    if window_start != base.window.window_start
        || window_end != base.window.window_end
        || epoch.window_start != base.window.window_start
        || epoch.window_end != base.window.window_end
    {
        return Err(CompactionError::reconciliation(
            "manifest window does not match the stored result",
        ));
    }
    let row_count = result_i64(notes, "row_count")
        .map_err(|_| CompactionError::reconciliation("manifest notes are incomplete"))?;
    let generation = result_i64(notes, "generation")
        .map_err(|_| CompactionError::reconciliation("manifest notes are incomplete"))?;
    let checksum = notes
        .get("logical_checksum")
        .and_then(Value::as_str)
        .ok_or_else(|| CompactionError::reconciliation("manifest notes are incomplete"))?;
    if row_count != base.row_count
        || generation != i64::from(base.generation)
        || checksum != base.logical_checksum
    {
        return Err(CompactionError::reconciliation(
            "manifest notes do not match the stored result",
        ));
    }
    Ok(())
}

fn preserved_deferrals(value: &Value) -> Option<Value> {
    value
        .get("deferrals")
        .filter(|deferrals| deferrals.is_object())
        .cloned()
}

fn seal_result_json(
    base: &CleanupBase,
    phase: &str,
    deferrals: Option<Value>,
    cleanup_batches: Option<i64>,
    rows_marked: Option<i64>,
) -> Value {
    let mut map = Map::new();
    map.insert("phase".to_string(), json!(phase));
    map.insert("job_id".to_string(), json!(base.job_id.to_string()));
    map.insert("window_start".to_string(), json!(base.window.window_start));
    map.insert("window_end".to_string(), json!(base.window.window_end));
    map.insert("generation".to_string(), json!(base.generation));
    map.insert("manifest_epoch".to_string(), json!(base.manifest_epoch));
    map.insert("row_count".to_string(), json!(base.row_count));
    map.insert(
        "logical_input_bytes".to_string(),
        json!(base.logical_input_bytes),
    );
    map.insert("logical_checksum".to_string(), json!(base.logical_checksum));
    map.insert("bytes_written".to_string(), json!(base.bytes_written));
    map.insert("bytes_read".to_string(), json!(base.bytes_read));
    map.insert("wal_bytes".to_string(), json!(base.wal_bytes));
    map.insert("temp_bytes_peak".to_string(), json!(base.temp_bytes_peak));
    map.insert(
        "output_block_ids".to_string(),
        json!(base
            .output_block_ids
            .iter()
            .map(Uuid::to_string)
            .collect::<Vec<_>>()),
    );
    if let Some(deferrals) = deferrals {
        map.insert("deferrals".to_string(), deferrals);
    }
    if let Some(cleanup_batches) = cleanup_batches {
        map.insert("cleanup_batches".to_string(), json!(cleanup_batches));
    }
    if let Some(rows_marked) = rows_marked {
        map.insert("rows_marked".to_string(), json!(rows_marked));
    }
    Value::Object(map)
}

fn encode_error(error: CodecError) -> CompactionError {
    match &error {
        CodecError::CorruptBlock(_)
        | CodecError::CorruptMetadata(_)
        | CodecError::ChecksumMismatch => {
            CompactionError::corrupt("block codec reported corruption")
        }
        _ => CompactionError::Validation {
            code: error.code(),
            detail: "block encode failed".to_string(),
        },
    }
}

fn verify_summary(
    expected: &LogicalSummary,
    actual: &LogicalSummary,
) -> Result<(), CompactionError> {
    if actual.row_count != expected.row_count
        || actual.encoded_bytes != expected.encoded_bytes
        || actual.checksum != expected.checksum
    {
        return Err(CompactionError::reconciliation(
            "block contents did not reconcile with expected logical summary",
        ));
    }
    Ok(())
}

struct CommitManifest<'a> {
    target_generation: i32,
    summary: &'a LogicalSummary,
    bytes_written: i64,
    output_block_ids: &'a [Uuid],
    deferrals: Option<&'a Value>,
}

/// Time-window seal scheduler and claimer over `events.compaction_windows`
/// and `ops.compaction_jobs`.
#[derive(Debug, Clone)]
pub struct Compactor {
    pool: PgPool,
    config: CompactionConfig,
}

impl Compactor {
    pub fn new(pool: PgPool, config: CompactionConfig) -> Result<Self, CompactionError> {
        config.validate()?;
        Ok(Self { pool, config })
    }

    pub async fn enqueue_window(
        &self,
        window: CompactionWindow,
    ) -> Result<EnqueueOutcome, CompactionError> {
        window.validate()?;
        let mut tx = self.pool.begin().await?;
        lock_window(&mut tx, window).await?;
        let existing: Option<Uuid> = sqlx::query_scalar(
            "SELECT job_id FROM ops.compaction_jobs \
              WHERE kind = 'seal' AND tenant_id IS NULL AND level = 0 \
                AND window_start = $1 AND window_end = $2 \
                AND status NOT IN ('dead', 'cancelled') \
              ORDER BY CASE WHEN status = 'completed' THEN 1 ELSE 0 END, \
                       created_at DESC, job_id DESC \
              LIMIT 1",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(job_id) = existing {
            tx.commit().await?;
            return Ok(EnqueueOutcome::Deduplicated(job_id));
        }
        sqlx::query(
            "INSERT INTO events.compaction_windows \
                (window_start, window_end, tenant_id, state, updated_at) \
             VALUES ($1, $2, NULL, 'sealable', clock_timestamp()) \
             ON CONFLICT ON CONSTRAINT compaction_windows_window_tenant_key \
             DO UPDATE SET \
                state = CASE WHEN compaction_windows.state IN ('open', 'sealable') \
                             THEN 'sealable' ELSE compaction_windows.state END, \
                updated_at = clock_timestamp()",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .execute(&mut *tx)
        .await?;
        let job_id: Uuid = sqlx::query_scalar(
            "INSERT INTO ops.compaction_jobs \
                (kind, tenant_id, window_start, window_end, level, status, \
                 max_attempts, due_at, result) \
             VALUES ('seal', NULL, $1, $2, 0, 'pending', $3, clock_timestamp(), '{}'::jsonb) \
             RETURNING job_id",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .bind(self.config.max_attempts)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(EnqueueOutcome::Enqueued(job_id))
    }

    pub async fn claim_next(&self) -> Result<Option<CompactionLease>, CompactionError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "WITH due AS ( \
                 SELECT job_id, window_start, window_end, \
                        (output_block_id IS NOT NULL) AS committed \
                   FROM ops.compaction_jobs \
                  WHERE kind = 'seal' AND tenant_id IS NULL AND level = 0 \
                    AND status IN ('claimed', 'building', 'verified', \
                                   'manifest_committed', 'cleanup_pending') \
                    AND lease_until <= clock_timestamp() \
                    AND attempt >= max_attempts \
             ), expired AS ( \
                 UPDATE ops.compaction_jobs j \
                    SET status = 'dead', lease_id = NULL, lease_until = NULL, \
                        due_at = CASE WHEN d.committed THEN clock_timestamp() ELSE j.due_at END, \
                        last_error = COALESCE(j.last_error, 'compaction.lease_expired'), \
                        updated_at = clock_timestamp() \
                   FROM due d \
                  WHERE j.job_id = d.job_id \
                 RETURNING d.window_start, d.window_end, d.committed \
             ) \
             UPDATE events.compaction_windows w \
                SET state = CASE WHEN e.committed THEN 'sealed' ELSE 'sealable' END, \
                    updated_at = clock_timestamp() \
               FROM expired e \
              WHERE w.window_start = e.window_start \
                AND w.window_end = e.window_end \
                AND w.tenant_id IS NULL \
                AND w.state = 'sealing'",
        )
        .execute(&mut *tx)
        .await?;
        let candidate: Option<(Uuid, DateTime<Utc>, DateTime<Utc>)> = sqlx::query_as(
            "SELECT job_id, window_start, window_end \
               FROM ops.compaction_jobs \
              WHERE kind = 'seal' AND tenant_id IS NULL AND level = 0 \
                AND ( \
                    (status IN ('pending', 'failed') AND due_at <= clock_timestamp()) \
                    OR (status IN ('claimed', 'building', 'verified', \
                                   'manifest_committed', 'cleanup_pending') \
                        AND lease_until <= clock_timestamp() \
                        AND attempt < max_attempts) \
                    OR (status = 'dead' AND due_at <= clock_timestamp() \
                        AND output_block_id IS NOT NULL \
                        AND result->>'terminal' IS DISTINCT FROM 'corrupt') \
                ) \
              ORDER BY CASE WHEN status IN ('claimed', 'building', 'verified', \
                                            'manifest_committed', 'cleanup_pending') \
                            THEN 0 ELSE 1 END, \
                       due_at ASC, job_id ASC \
              LIMIT 1 \
              FOR UPDATE SKIP LOCKED",
        )
        .fetch_optional(&mut *tx)
        .await?;
        let Some((job_id, window_start, window_end)) = candidate else {
            tx.commit().await?;
            return Ok(None);
        };
        let lease_id = Uuid::now_v7();
        let lease_secs = self.config.lease_seconds();
        let fencing_token: i64 = sqlx::query_scalar(
            "UPDATE ops.compaction_jobs \
                SET status = 'claimed', attempt = attempt + 1, \
                    fencing_token = fencing_token + 1, \
                    lease_id = $2, \
                    lease_until = clock_timestamp() + make_interval(secs => $3), \
                    updated_at = clock_timestamp() \
              WHERE job_id = $1 \
             RETURNING fencing_token",
        )
        .bind(job_id)
        .bind(lease_id)
        .bind(lease_secs)
        .fetch_one(&mut *tx)
        .await?;
        sqlx::query(
            "INSERT INTO events.compaction_windows \
                (window_start, window_end, tenant_id, state, fencing_token, updated_at) \
             VALUES ($1, $2, NULL, 'sealing', $3, clock_timestamp()) \
             ON CONFLICT ON CONSTRAINT compaction_windows_window_tenant_key \
             DO UPDATE SET \
                state = CASE WHEN compaction_windows.state IN ('open', 'sealable', 'sealing') \
                             THEN 'sealing' ELSE compaction_windows.state END, \
                fencing_token = CASE WHEN compaction_windows.state IN ('open', 'sealable', 'sealing') \
                                     THEN EXCLUDED.fencing_token \
                                     ELSE compaction_windows.fencing_token END, \
                updated_at = clock_timestamp()",
        )
        .bind(window_start)
        .bind(window_end)
        .bind(fencing_token)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(Some(CompactionLease {
            job_id,
            window: CompactionWindow {
                window_start,
                window_end,
            },
            fencing_token,
            lease_id,
        }))
    }

    pub async fn sweep_orphans(&self) -> Result<u64, CompactionError> {
        let grace_secs = self.config.orphan_grace_seconds();
        let limit = i64::try_from(self.config.sweep_limit).map_err(|_| {
            CompactionError::validation("compaction.invalid_config", "sweep_limit is out of range")
        })?;
        let deleted = sqlx::query(
            "WITH candidates AS ( \
                 SELECT b.block_id \
                   FROM events.event_blocks b \
                  WHERE b.state = 'building' \
                    AND b.created_at < clock_timestamp() - make_interval(secs => $1) \
                    AND NOT EXISTS ( \
                        SELECT 1 FROM events.block_manifest m \
                         WHERE b.block_id = ANY(m.visible_blocks) \
                    ) \
                    AND NOT EXISTS ( \
                        SELECT 1 FROM ops.compaction_jobs j \
                         WHERE j.kind = 'seal' AND j.tenant_id IS NULL \
                           AND j.window_start = b.window_start \
                           AND j.window_end = b.window_end \
                           AND j.status IN ('claimed', 'building', 'verified', \
                                            'manifest_committed', 'cleanup_pending') \
                           AND j.lease_until > clock_timestamp() \
                    ) \
                  ORDER BY b.created_at ASC, b.block_id ASC \
                  LIMIT $2 \
                  FOR UPDATE SKIP LOCKED \
             ) \
             DELETE FROM events.event_blocks b \
              USING candidates c \
              WHERE b.block_id = c.block_id",
        )
        .bind(grace_secs)
        .bind(limit)
        .execute(&self.pool)
        .await?;
        Ok(deleted.rows_affected())
    }

    async fn closed_windows(&self, limit: u32) -> Result<Vec<CompactionWindow>, CompactionError> {
        let width_secs = self.config.window_width.num_seconds();
        if width_secs <= 0 {
            return Err(CompactionError::validation(
                "compaction.invalid_config",
                "window_width must be positive",
            ));
        }
        let cutoff = Utc::now() - self.config.seal_delay;
        let rows = collect_unsealed_windows(&self.pool, width_secs, cutoff, i64::from(limit), true)
            .await?;
        Ok(rows
            .into_iter()
            .map(|(window_start, window_end)| CompactionWindow {
                window_start,
                window_end,
            })
            .collect())
    }

    pub async fn run_once(
        &self,
        budget: CompactionBudget,
    ) -> Result<CompactionRunReport, CompactionError> {
        let mut report = CompactionRunReport {
            swept_orphans: self.sweep_orphans().await?,
            ..Default::default()
        };
        let limit = budget.value().min(self.config.max_jobs_per_run);
        for window in self.closed_windows(limit).await? {
            match self.enqueue_window(window).await? {
                EnqueueOutcome::Enqueued(_) => report.enqueued += 1,
                EnqueueOutcome::Deduplicated(_) => {}
            }
        }
        let sealer = Sealer::new(self.pool.clone(), self.config.clone())?;
        let mut remaining = budget.value();
        while remaining > 0 {
            let Some(lease) = self.claim_next().await? else {
                break;
            };
            report.claimed += 1;
            let started = Instant::now();
            let sealed = sealer.seal_window(lease.window, &lease).await;
            report
                .job_durations
                .push(("seal".to_string(), "total".to_string(), started.elapsed()));
            let outcome = sealed?;
            if let SealOutcome::Sealed(seal_report) = &outcome {
                for (phase, duration) in &seal_report.phase_durations {
                    report
                        .job_durations
                        .push(("seal".to_string(), phase.clone(), *duration));
                }
            }
            match &outcome {
                SealOutcome::Sealed(_) => report.sealed += 1,
                SealOutcome::AlreadySealed { .. } => report.already_sealed += 1,
                SealOutcome::Deferred { .. } => report.deferred += 1,
                SealOutcome::Empty { .. } => report.empty += 1,
            }
            report.outcomes.push(outcome);
            remaining -= 1;
        }
        Ok(report)
    }
}

/// Fenced single-writer window sealer.
#[derive(Debug, Clone)]
pub struct Sealer {
    pool: PgPool,
    config: CompactionConfig,
}

#[derive(Default)]
struct SealLogContext {
    attempt: i32,
    generation: Option<i32>,
    phases: Vec<(String, std::time::Duration)>,
}

impl SealLogContext {
    fn record_phase(&mut self, phase: &'static str, elapsed: std::time::Duration) {
        if let Some((_, total)) = self.phases.iter_mut().find(|(name, _)| name == phase) {
            *total += elapsed;
        } else {
            self.phases.push((phase.to_string(), elapsed));
        }
    }
}

impl Sealer {
    pub fn new(pool: PgPool, config: CompactionConfig) -> Result<Self, CompactionError> {
        config.validate()?;
        Ok(Self { pool, config })
    }

    pub async fn seal_window(
        &self,
        window: CompactionWindow,
        lease: &CompactionLease,
    ) -> Result<SealOutcome, CompactionError> {
        let span = tracing::info_span!(
            "compaction.job",
            job_id = %lease.job_id,
            window_start = %window.window_start,
            window_end = %window.window_end,
            kind = "seal",
            generation = tracing::field::Empty,
            attempt = tracing::field::Empty,
            bytes_read = tracing::field::Empty,
            bytes_written = tracing::field::Empty,
            rows_in = tracing::field::Empty,
            rows_out = tracing::field::Empty,
            error_class = tracing::field::Empty,
        );
        async move {
            let mut context = SealLogContext::default();
            let mut result = self.seal_window_inner(window, lease, &mut context).await;
            if let Ok(SealOutcome::Sealed(report)) = &mut result {
                report.phase_durations = std::mem::take(&mut context.phases);
            }
            let current = tracing::Span::current();
            match &result {
                Ok(SealOutcome::Sealed(report)) => {
                    current.record("generation", report.generation);
                    current.record("attempt", context.attempt);
                    current.record("bytes_read", report.bytes_read);
                    current.record("bytes_written", report.bytes_written);
                    current.record("rows_in", report.row_count);
                    current.record("rows_out", report.row_count);
                    tracing::info!(
                        job_id = %lease.job_id,
                        window_start = %window.window_start,
                        window_end = %window.window_end,
                        kind = "seal",
                        generation = report.generation,
                        attempt = context.attempt,
                        bytes_read = report.bytes_read,
                        bytes_written = report.bytes_written,
                        rows_in = report.row_count,
                        rows_out = report.row_count,
                        error_class = "",
                        "compaction job completed"
                    );
                }
                Ok(SealOutcome::Empty { .. }) => {
                    current.record("attempt", context.attempt);
                    current.record("bytes_read", 0_i64);
                    current.record("bytes_written", 0_i64);
                    current.record("rows_in", 0_i64);
                    current.record("rows_out", 0_i64);
                    tracing::info!(
                        job_id = %lease.job_id,
                        window_start = %window.window_start,
                        window_end = %window.window_end,
                        kind = "seal",
                        generation = context.generation.unwrap_or(0),
                        attempt = context.attempt,
                        bytes_read = 0_i64,
                        bytes_written = 0_i64,
                        rows_in = 0_i64,
                        rows_out = 0_i64,
                        error_class = "",
                        "compaction job empty"
                    );
                }
                Ok(SealOutcome::Deferred { reason, .. }) => {
                    current.record("attempt", context.attempt);
                    tracing::warn!(
                        job_id = %lease.job_id,
                        window_start = %window.window_start,
                        window_end = %window.window_end,
                        kind = "seal",
                        generation = context.generation.unwrap_or(0),
                        attempt = context.attempt,
                        bytes_read = 0_i64,
                        bytes_written = 0_i64,
                        rows_in = 0_i64,
                        rows_out = 0_i64,
                        error_class = "",
                        defer_reason = %reason,
                        "compaction job deferred"
                    );
                }
                Ok(SealOutcome::AlreadySealed { manifest_epoch, .. }) => {
                    current.record("attempt", context.attempt);
                    tracing::info!(
                        job_id = %lease.job_id,
                        window_start = %window.window_start,
                        window_end = %window.window_end,
                        kind = "seal",
                        generation = context.generation.unwrap_or(0),
                        attempt = context.attempt,
                        bytes_read = 0_i64,
                        bytes_written = 0_i64,
                        rows_in = 0_i64,
                        rows_out = 0_i64,
                        error_class = "",
                        manifest_epoch = *manifest_epoch,
                        "compaction job already sealed"
                    );
                }
                Err(error) => {
                    current.record("attempt", context.attempt);
                    current.record("error_class", error.code());
                    if let Some(generation) = context.generation {
                        current.record("generation", generation);
                    }
                    tracing::warn!(
                        job_id = %lease.job_id,
                        window_start = %window.window_start,
                        window_end = %window.window_end,
                        kind = "seal",
                        generation = context.generation.unwrap_or(0),
                        attempt = context.attempt,
                        error_class = error.code(),
                        "compaction job failed"
                    );
                }
            }
            if let Err(error) = &result {
                if !matches!(error, CompactionError::StaleLease { .. }) {
                    self.record_failure(window, lease, error).await;
                }
            }
            result
        }
        .instrument(span)
        .await
    }

    async fn seal_window_inner(
        &self,
        window: CompactionWindow,
        lease: &CompactionLease,
        context: &mut SealLogContext,
    ) -> Result<SealOutcome, CompactionError> {
        window.validate()?;
        let job = {
            let mut conn = self.pool.acquire().await?;
            fetch_job_row(&mut conn, lease.job_id, false).await?
        }
        .ok_or_else(CompactionError::stale_lease)?;
        if !job.matches_lease(lease, window) {
            return Err(CompactionError::stale_lease());
        }
        context.attempt = job.attempt;
        tracing::Span::current().record("attempt", job.attempt);
        let phase = job
            .result
            .get("phase")
            .and_then(Value::as_str)
            .unwrap_or("");
        let deferrals = preserved_deferrals(&job.result);
        if job.output_block_id.is_some()
            || matches!(phase, "manifest_committed" | "cleanup_pending")
            || matches!(
                job.status.as_str(),
                "manifest_committed" | "cleanup_pending"
            )
        {
            return self
                .resume_cleanup(window, lease, &job, deferrals, context)
                .await;
        }

        let estimate_result: Result<(i64, i64), sqlx::Error> = sqlx::query_as(
            "SELECT count(*)::bigint, \
                    COALESCE(SUM(octet_length(properties::text) + 256), 0)::bigint \
               FROM events.events \
              WHERE occurred_at >= $1 AND occurred_at < $2 \
                AND compacted_seq IS NULL",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .fetch_one(&self.pool)
        .await;
        self.renew_lease_fenced(window, lease).await?;
        let (estimated_count, estimated_bytes): (i64, i64) = estimate_result?;
        if estimated_count == 0 {
            return self.complete_empty(window, lease).await;
        }
        let headroom_snapshot = headroom(&self.config.headroom_path)?;
        // Approximate peak extra disk: two times estimated source row bytes.
        let peak_extra = u64::try_from(estimated_bytes)
            .unwrap_or(0)
            .saturating_mul(2);
        if should_defer(
            headroom_snapshot,
            peak_extra,
            self.config.headroom_reserve_fraction,
        ) {
            return self
                .defer_headroom(window, lease, headroom_snapshot, peak_extra)
                .await;
        }

        let window_row: Option<(i32, String)> = sqlx::query_as(
            "SELECT generation, state FROM events.compaction_windows \
              WHERE window_start = $1 AND window_end = $2 AND tenant_id IS NULL",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .fetch_optional(&self.pool)
        .await?;
        let Some((current_generation, window_state)) = window_row else {
            return Err(CompactionError::reconciliation(
                "compaction window row is missing",
            ));
        };
        if !matches!(window_state.as_str(), "open" | "sealable" | "sealing") {
            return Err(CompactionError::reconciliation(
                "compaction window is not in a sealable state",
            ));
        }
        let target_generation = current_generation.checked_add(1).ok_or_else(|| {
            CompactionError::reconciliation("compaction window generation is out of range")
        })?;
        context.generation = Some(target_generation);
        tracing::Span::current().record("generation", target_generation);

        self.update_job_status_fenced(lease, window, "building")
            .await?;
        let definitions = PromotedProperties::new(self.pool.clone())
            .list(1000)
            .await?;
        let write_options = BlockWriteOptions {
            max_block_bytes: self.config.max_block_bytes,
            max_uncompressed_bytes: self.config.max_uncompressed_bytes,
            max_rows: self.config.max_rows_per_block,
            promoted_definitions: definitions,
            ..Default::default()
        };

        let mut cursor: Option<(DateTime<Utc>, Uuid)> = None;
        let mut source_hasher = LogicalHasher::new();
        let mut staged_ids: Vec<Uuid> = Vec::new();
        let mut bytes_written: i64 = 0;
        loop {
            self.renew_lease_fenced(window, lease).await?;
            let events =
                fetch_source_rows(&self.pool, window, cursor, self.config.max_rows_per_block)
                    .await?;
            self.renew_lease_fenced(window, lease).await?;
            let Some(last_event) = events.last() else {
                break;
            };
            if staged_ids.len() >= MAX_VISIBLE_BLOCKS {
                return Err(CompactionError::manifest_full(
                    "sealed blocks exceed the visible manifest cap",
                ));
            }
            cursor = Some((last_event.occurred_at, last_event.event_id.as_uuid()));
            let chunk_len = events.len();
            for event in &events {
                source_hasher.update(event)?;
            }
            // shortcut: whole-block encode is synchronous and cannot be interrupted by
            // lease expiry; peak memory is bounded by the block caps (up to 1M rows /
            // 1GiB uncompressed / 256MiB compressed) until streaming encode exists.
            let encode_started = Instant::now();
            let encoded = tracing::info_span!("block_encode").in_scope(|| {
                let write_result = BlockCodecV1
                    .write(events.into_iter().map(Ok::<_, CodecError>), &write_options)
                    .map_err(encode_error)?;
                BlockCodecV1
                    .verify(&write_result.bytes, &write_result.checksum)
                    .map_err(|_| CompactionError::corrupt("encoded block failed verification"))?;
                let metadata = BlockCodecV1
                    .inspect(&write_result.bytes)
                    .map_err(|_| CompactionError::corrupt("encoded block metadata is invalid"))?;
                Ok::<_, CompactionError>((write_result, metadata))
            });
            context.record_phase("block_encode", encode_started.elapsed());
            let (write_result, metadata) = encoded?;
            let block_id = Uuid::now_v7();
            let format_version = i16::try_from(metadata.format_version)
                .map_err(|_| CompactionError::corrupt("block format version is out of range"))?;
            let promoted_version = i32::try_from(metadata.promoted_version)
                .map_err(|_| CompactionError::corrupt("promoted schema version is out of range"))?;
            let row_count = i64::try_from(write_result.row_count)
                .map_err(|_| CompactionError::reconciliation("block row count is out of range"))?;
            let uncompressed_bytes =
                i64::try_from(write_result.uncompressed_bytes).map_err(|_| {
                    CompactionError::reconciliation("block uncompressed size is out of range")
                })?;
            let compressed_bytes = i64::try_from(write_result.bytes.len()).map_err(|_| {
                CompactionError::reconciliation("block compressed size is out of range")
            })?;
            let stats = serde_json::to_value(&write_result.stats).map_err(|_| {
                CompactionError::reconciliation("block stats could not be serialized")
            })?;
            bytes_written = bytes_written.checked_add(compressed_bytes).ok_or_else(|| {
                CompactionError::reconciliation("compaction byte counter overflowed")
            })?;
            let meta = BlockMeta {
                block_id,
                format_version,
                writer_version: metadata.writer_version,
                schema_fingerprint: write_result.schema_fingerprint,
                promoted_version,
                level: 0,
                window_start: window.window_start,
                window_end: window.window_end,
                row_count,
                uncompressed_bytes,
                compressed_bytes,
                codec: "parquet".to_string(),
                checksum_sha256: write_result.checksum,
                stats,
                generation: target_generation,
            };
            self.stage_block_fenced(window, lease, &meta, &write_result.bytes)
                .await?;
            staged_ids.push(block_id);
            if chunk_len < self.config.max_rows_per_block {
                break;
            }
        }
        if staged_ids.is_empty() {
            return Err(CompactionError::reconciliation(
                "source rows vanished before they could be sealed",
            ));
        }
        let source_summary = source_hasher.summary();
        let verify_started = Instant::now();
        let verify_result = self
            .verify_blocks_streaming(window, lease, &staged_ids, &source_summary)
            .instrument(tracing::info_span!("block_verify"))
            .await;
        context.record_phase("block_verify", verify_started.elapsed());
        verify_result?;
        self.update_job_status_fenced(lease, window, "verified")
            .await?;

        let commit_started = Instant::now();
        let commit_result = self
            .commit_manifest(
                window,
                lease,
                CommitManifest {
                    target_generation,
                    summary: &source_summary,
                    bytes_written,
                    output_block_ids: &staged_ids,
                    deferrals: deferrals.as_ref(),
                },
            )
            .instrument(tracing::info_span!("manifest_commit"))
            .await;
        context.record_phase("manifest_commit", commit_started.elapsed());
        let base = commit_result?;
        let expected = LogicalSummary {
            row_count: base.row_count,
            encoded_bytes: base.logical_input_bytes,
            checksum: base.logical_checksum.clone(),
        };
        let verify_started = Instant::now();
        let verify_result = self
            .verify_blocks_streaming(window, lease, &base.output_block_ids, &expected)
            .instrument(tracing::info_span!("block_verify"))
            .await;
        context.record_phase("block_verify", verify_started.elapsed());
        verify_result?;
        let cleanup_started = Instant::now();
        let cleanup_result = self
            .finish_cleanup(window, lease, base, deferrals.as_ref())
            .instrument(tracing::info_span!("cleanup"))
            .await;
        context.record_phase("cleanup", cleanup_started.elapsed());
        let report = cleanup_result?;
        Ok(SealOutcome::Sealed(report))
    }

    async fn resume_cleanup(
        &self,
        window: CompactionWindow,
        lease: &CompactionLease,
        job: &JobRow,
        deferrals: Option<Value>,
        context: &mut SealLogContext,
    ) -> Result<SealOutcome, CompactionError> {
        let base = parse_stored_result(&job.result, lease.job_id, window)?;
        context.generation = Some(base.generation);
        tracing::Span::current().record("generation", base.generation);
        let expected = LogicalSummary {
            row_count: base.row_count,
            encoded_bytes: base.logical_input_bytes,
            checksum: base.logical_checksum.clone(),
        };
        let verify_started = Instant::now();
        let verify_result = self
            .verify_blocks_streaming(window, lease, &base.output_block_ids, &expected)
            .await;
        context.record_phase("block_verify", verify_started.elapsed());
        verify_result?;
        self.renew_lease_fenced(window, lease).await?;
        let repo = PgBlockRepo::new(self.pool.clone());
        let manifest = repo.manifest_epoch(MANIFEST_SCOPE, None).await?;
        let pinned = manifest
            .filter(|epoch| epoch.epoch == base.manifest_epoch)
            .ok_or_else(|| CompactionError::reconciliation("sealed manifest epoch is missing"))?;
        validate_manifest_notes(&pinned, &base)?;
        if !base
            .output_block_ids
            .iter()
            .all(|id| pinned.visible_blocks.contains(id))
        {
            return Err(CompactionError::reconciliation(
                "sealed manifest epoch does not contain the output blocks",
            ));
        }
        let latest = repo
            .manifest_epoch(MANIFEST_SCOPE, None)
            .await?
            .ok_or_else(|| CompactionError::reconciliation("latest visible manifest is missing"))?;
        if !base
            .output_block_ids
            .iter()
            .all(|id| latest.visible_blocks.contains(id))
        {
            return Err(CompactionError::reconciliation(
                "manifest does not contain the sealed output blocks",
            ));
        }
        let cleanup_started = Instant::now();
        let cleanup_result = self
            .finish_cleanup(window, lease, base, deferrals.as_ref())
            .instrument(tracing::info_span!("cleanup"))
            .await;
        context.record_phase("cleanup", cleanup_started.elapsed());
        let report = cleanup_result?;
        Ok(SealOutcome::Sealed(report))
    }

    /// Count rows in `window` retired at `manifest_epoch` for reconciliation.
    pub async fn reconcile_window(
        &self,
        window: CompactionWindow,
        manifest_epoch: i64,
    ) -> Result<i64, CompactionError> {
        window.validate()?;
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM events.events \
              WHERE occurred_at >= $1 AND occurred_at < $2 \
                AND compacted_seq = $3",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .bind(manifest_epoch)
        .fetch_one(&self.pool)
        .await?;
        Ok(count)
    }

    async fn verify_blocks_streaming(
        &self,
        window: CompactionWindow,
        lease: &CompactionLease,
        block_ids: &[Uuid],
        expected: &LogicalSummary,
    ) -> Result<(), CompactionError> {
        let repo = PgBlockRepo::new(self.pool.clone());
        let mut hasher = LogicalHasher::new();
        for block_id in block_ids {
            self.renew_lease_fenced(window, lease).await?;
            let record = repo.load_block(*block_id).await?;
            let mut block_count: i64 = 0;
            stream_block_events(&record.data, |event| {
                hasher.update(&event)?;
                block_count = block_count.saturating_add(1);
                Ok(())
            })?;
            if block_count != record.meta.row_count {
                return Err(CompactionError::reconciliation(
                    "decoded block row count differs from block metadata",
                ));
            }
            self.renew_lease_fenced(window, lease).await?;
        }
        verify_summary(expected, &hasher.summary())
    }

    async fn renew_lease_fenced(
        &self,
        window: CompactionWindow,
        lease: &CompactionLease,
    ) -> Result<(), CompactionError> {
        let updated = sqlx::query(
            "UPDATE ops.compaction_jobs \
                SET lease_until = clock_timestamp() + make_interval(secs => $6), \
                    updated_at = clock_timestamp() \
              WHERE job_id = $1 AND fencing_token = $2 AND lease_id = $3 \
                AND kind = 'seal' AND tenant_id IS NULL AND level = 0 \
                AND window_start = $4 AND window_end = $5 \
                AND status IN ('claimed', 'building', 'verified', \
                               'manifest_committed', 'cleanup_pending') \
                AND lease_until > clock_timestamp()",
        )
        .bind(lease.job_id)
        .bind(lease.fencing_token)
        .bind(lease.lease_id)
        .bind(window.window_start)
        .bind(window.window_end)
        .bind(self.config.lease_seconds())
        .execute(&self.pool)
        .await?;
        if updated.rows_affected() != 1 {
            return Err(CompactionError::stale_lease());
        }
        Ok(())
    }

    async fn update_job_status_fenced(
        &self,
        lease: &CompactionLease,
        window: CompactionWindow,
        target: &str,
    ) -> Result<(), CompactionError> {
        self.renew_lease_fenced(window, lease).await?;
        let mut tx = self.pool.begin().await?;
        let job = fetch_job_row(&mut tx, lease.job_id, true)
            .await?
            .ok_or_else(CompactionError::stale_lease)?;
        if !job.matches_lease(lease, window) {
            return Err(CompactionError::stale_lease());
        }
        let updated = sqlx::query(
            "UPDATE ops.compaction_jobs \
                SET status = $2, updated_at = clock_timestamp() \
              WHERE job_id = $1 AND fencing_token = $3 AND lease_id = $4 \
                AND status IN ('claimed', 'building', 'verified', \
                               'manifest_committed', 'cleanup_pending')",
        )
        .bind(lease.job_id)
        .bind(target)
        .bind(lease.fencing_token)
        .bind(lease.lease_id)
        .execute(&mut *tx)
        .await?;
        if updated.rows_affected() != 1 {
            return Err(CompactionError::stale_lease());
        }
        tx.commit().await?;
        Ok(())
    }

    async fn stage_block_fenced(
        &self,
        window: CompactionWindow,
        lease: &CompactionLease,
        meta: &BlockMeta,
        bytes: &[u8],
    ) -> Result<(), CompactionError> {
        self.renew_lease_fenced(window, lease).await?;
        let repo = PgBlockRepo::new(self.pool.clone());
        let mut tx = self.pool.begin().await?;
        let job = fetch_job_row(&mut tx, lease.job_id, true)
            .await?
            .ok_or_else(CompactionError::stale_lease)?;
        if !job.matches_lease(lease, window) {
            return Err(CompactionError::stale_lease());
        }
        repo.stage_block(&mut tx, meta, bytes).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn commit_manifest(
        &self,
        window: CompactionWindow,
        lease: &CompactionLease,
        input: CommitManifest<'_>,
    ) -> Result<CleanupBase, CompactionError> {
        let output_first =
            input.output_block_ids.first().copied().ok_or_else(|| {
                CompactionError::reconciliation("sealed output block list is empty")
            })?;
        // Approximate accounting: one logical source pass plus re-read output blocks.
        let bytes_read = input
            .summary
            .encoded_bytes
            .checked_add(input.bytes_written)
            .ok_or_else(|| CompactionError::reconciliation("compaction byte counter overflowed"))?;
        let mut tx = self.pool.begin().await?;
        lock_window(&mut tx, window).await?;
        lock_manifest(&mut tx, MANIFEST_SCOPE).await?;
        let job = fetch_job_row(&mut tx, lease.job_id, true)
            .await?
            .ok_or_else(CompactionError::stale_lease)?;
        if !job.matches_lease(lease, window) {
            return Err(CompactionError::stale_lease());
        }
        let window_row: Option<(i32, String, i64)> = sqlx::query_as(
            "SELECT generation, state, fencing_token \
               FROM events.compaction_windows \
              WHERE window_start = $1 AND window_end = $2 AND tenant_id IS NULL \
                FOR UPDATE",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((generation, state, window_token)) = window_row else {
            return Err(CompactionError::reconciliation(
                "compaction window row is missing",
            ));
        };
        if window_token != lease.fencing_token {
            return Err(CompactionError::stale_lease());
        }
        if generation + 1 != input.target_generation
            || !matches!(state.as_str(), "open" | "sealable" | "sealing")
        {
            return Err(CompactionError::reconciliation(
                "compaction window changed during seal",
            ));
        }
        let latest: Option<Vec<Uuid>> = sqlx::query_scalar(
            "SELECT visible_blocks FROM events.block_manifest \
              WHERE scope = $1 ORDER BY epoch DESC LIMIT 1",
        )
        .bind(MANIFEST_SCOPE)
        .fetch_optional(&mut *tx)
        .await?;
        // Conservative global watermark: no log row below the cutoff may still
        // be unretired, including rows in this window and late rows in sealed
        // windows. Hybrid readers keep unretired rows visible past the cutoff.
        let earliest_unsealed: Option<DateTime<Utc>> = sqlx::query_scalar(
            "SELECT MIN(occurred_at) \
               FROM events.events \
              WHERE occurred_at < $1 \
                AND compacted_seq IS NULL",
        )
        .bind(window.window_end)
        .fetch_one(&mut *tx)
        .await?;
        let cutoff = earliest_unsealed.unwrap_or(window.window_end);
        let mut visible = latest.unwrap_or_default();
        visible.extend_from_slice(input.output_block_ids);
        if visible.len() > MAX_VISIBLE_BLOCKS {
            return Err(CompactionError::manifest_full(
                "visible manifest would exceed the block bound",
            ));
        }
        let notes = json!({
            "job_id": lease.job_id.to_string(),
            "window_start": window.window_start,
            "window_end": window.window_end,
            "generation": input.target_generation,
            "row_count": input.summary.row_count,
            "logical_checksum": input.summary.checksum,
        });
        let mut transition = ManifestTransition::new(
            MANIFEST_SCOPE,
            window.window_start,
            window.window_end,
            visible,
            cutoff,
        );
        transition.notes = notes;
        let repo = PgBlockRepo::new(self.pool.clone());
        let epoch = repo.commit_generation(&mut tx, transition).await?;
        let updated_window = sqlx::query(
            "UPDATE events.compaction_windows \
                SET state = 'sealed', generation = $3, visible_manifest_rev = $4, \
                    last_sealed_at = clock_timestamp(), sealed_rows = $5, \
                    sealed_bytes = $6, updated_at = clock_timestamp() \
              WHERE window_start = $1 AND window_end = $2 AND tenant_id IS NULL \
                AND fencing_token = $7 AND state IN ('open', 'sealable', 'sealing')",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .bind(input.target_generation)
        .bind(epoch.epoch)
        .bind(input.summary.row_count)
        .bind(input.bytes_written)
        .bind(lease.fencing_token)
        .execute(&mut *tx)
        .await?;
        if updated_window.rows_affected() != 1 {
            return Err(CompactionError::stale_lease());
        }
        let base = CleanupBase {
            job_id: lease.job_id,
            window,
            generation: input.target_generation,
            manifest_epoch: epoch.epoch,
            row_count: input.summary.row_count,
            output_block_ids: input.output_block_ids.to_vec(),
            logical_input_bytes: input.summary.encoded_bytes,
            bytes_written: input.bytes_written,
            // Approximations: WAL equals written block bytes; no temp files are used.
            wal_bytes: input.bytes_written,
            bytes_read,
            temp_bytes_peak: 0,
            logical_checksum: input.summary.checksum.clone(),
        };
        let result = seal_result_json(
            &base,
            "manifest_committed",
            input.deferrals.cloned(),
            None,
            None,
        );
        let updated_job = sqlx::query(
            "UPDATE ops.compaction_jobs \
                SET status = 'manifest_committed', \
                    lease_until = clock_timestamp() + make_interval(secs => $4), \
                    output_block_id = $5, bytes_read = $6, bytes_written = $7, \
                    rows_in = $8, rows_out = $8, wal_bytes = $7, \
                    temp_bytes_peak = 0, result = $9, last_error = NULL, \
                    updated_at = clock_timestamp() \
              WHERE job_id = $1 AND fencing_token = $2 AND lease_id = $3 \
                AND status IN ('claimed', 'building', 'verified')",
        )
        .bind(lease.job_id)
        .bind(lease.fencing_token)
        .bind(lease.lease_id)
        .bind(self.config.lease_seconds())
        .bind(output_first)
        .bind(bytes_read)
        .bind(input.bytes_written)
        .bind(input.summary.row_count)
        .bind(&result)
        .execute(&mut *tx)
        .await?;
        if updated_job.rows_affected() != 1 {
            return Err(CompactionError::stale_lease());
        }
        tx.commit().await?;
        Ok(base)
    }

    async fn finish_cleanup(
        &self,
        window: CompactionWindow,
        lease: &CompactionLease,
        base: CleanupBase,
        deferrals: Option<&Value>,
    ) -> Result<SealReport, CompactionError> {
        self.mark_cleanup_pending(window, lease, &base, deferrals)
            .await?;
        let repo = PgBlockRepo::new(self.pool.clone());
        let batch_limit = self.config.cleanup_batch_rows;
        let mut buffer: Vec<(DateTime<Utc>, Uuid)> = Vec::with_capacity(batch_limit);
        let mut cleanup_batches: i64 = 0;
        let mut rows_marked: i64 = 0;
        for block_id in &base.output_block_ids {
            self.renew_lease_fenced(window, lease).await?;
            let record = repo.load_block(*block_id).await?;
            let mut block_count: i64 = 0;
            let stream = BlockCodecV1
                .read(&record.data, &ColumnProjection::All, None)
                .map_err(|_| CompactionError::corrupt("block could not be decoded"))?;
            for batch in stream {
                let batch = batch
                    .map_err(|_| CompactionError::corrupt("block stream could not be decoded"))?;
                for event in decode_batch_events(&batch)? {
                    block_count = block_count.saturating_add(1);
                    buffer.push((event.occurred_at, event.event_id.as_uuid()));
                    if buffer.len() >= batch_limit {
                        let chunk = std::mem::take(&mut buffer);
                        let rows = self
                            .mark_cleanup_batch_chunk(window, lease, base.manifest_epoch, chunk)
                            .await?;
                        cleanup_batches = cleanup_batches.saturating_add(1);
                        rows_marked = rows_marked.saturating_add(rows);
                    }
                }
            }
            if block_count != record.meta.row_count {
                return Err(CompactionError::reconciliation(
                    "decoded block row count differs from block metadata",
                ));
            }
            self.renew_lease_fenced(window, lease).await?;
        }
        if !buffer.is_empty() {
            let rows = self
                .mark_cleanup_batch_chunk(window, lease, base.manifest_epoch, buffer)
                .await?;
            cleanup_batches = cleanup_batches.saturating_add(1);
            rows_marked = rows_marked.saturating_add(rows);
        }
        self.renew_lease_fenced(window, lease).await?;
        let retired = self.reconcile_window(window, base.manifest_epoch).await?;
        if retired != base.row_count {
            return Err(CompactionError::reconciliation(
                "retired row count differs from sealed row count",
            ));
        }
        self.renew_lease_fenced(window, lease).await?;
        self.finalize_job(
            window,
            lease,
            &base,
            deferrals,
            cleanup_batches,
            rows_marked,
        )
        .await?;
        Ok(base.report(cleanup_batches, rows_marked))
    }

    async fn mark_cleanup_batch_chunk(
        &self,
        window: CompactionWindow,
        lease: &CompactionLease,
        manifest_epoch: i64,
        mut chunk: Vec<(DateTime<Utc>, Uuid)>,
    ) -> Result<i64, CompactionError> {
        chunk.sort_by_key(|left| (left.0, left.1));
        let occurred: Vec<DateTime<Utc>> =
            chunk.iter().map(|(occurred_at, _)| *occurred_at).collect();
        let ids: Vec<Uuid> = chunk.iter().map(|(_, event_id)| *event_id).collect();
        let rows = self
            .mark_cleanup_batch(window, lease, manifest_epoch, &occurred, &ids)
            .await?;
        i64::try_from(rows)
            .map_err(|_| CompactionError::reconciliation("cleanup row counter is out of range"))
    }

    async fn mark_cleanup_pending(
        &self,
        window: CompactionWindow,
        lease: &CompactionLease,
        base: &CleanupBase,
        deferrals: Option<&Value>,
    ) -> Result<(), CompactionError> {
        let result = seal_result_json(base, "cleanup_pending", deferrals.cloned(), None, None);
        let mut tx = self.pool.begin().await?;
        let job = fetch_job_row(&mut tx, lease.job_id, true)
            .await?
            .ok_or_else(CompactionError::stale_lease)?;
        if !job.matches_lease(lease, window) {
            return Err(CompactionError::stale_lease());
        }
        let updated = sqlx::query(
            "UPDATE ops.compaction_jobs \
                SET status = 'cleanup_pending', \
                    lease_until = clock_timestamp() + make_interval(secs => $4), \
                    result = $5, updated_at = clock_timestamp() \
              WHERE job_id = $1 AND fencing_token = $2 AND lease_id = $3 \
                AND status IN ('claimed', 'building', 'verified', \
                               'manifest_committed', 'cleanup_pending')",
        )
        .bind(lease.job_id)
        .bind(lease.fencing_token)
        .bind(lease.lease_id)
        .bind(self.config.lease_seconds())
        .bind(&result)
        .execute(&mut *tx)
        .await?;
        if updated.rows_affected() != 1 {
            return Err(CompactionError::stale_lease());
        }
        tx.commit().await?;
        Ok(())
    }

    async fn mark_cleanup_batch(
        &self,
        window: CompactionWindow,
        lease: &CompactionLease,
        manifest_epoch: i64,
        occurred: &[DateTime<Utc>],
        event_ids: &[Uuid],
    ) -> Result<u64, CompactionError> {
        let mut tx = self.pool.begin().await?;
        let job = fetch_job_row(&mut tx, lease.job_id, true)
            .await?
            .ok_or_else(CompactionError::stale_lease)?;
        if !job.matches_lease(lease, window) || job.status != "cleanup_pending" {
            return Err(CompactionError::stale_lease());
        }
        let renewed = sqlx::query(
            "UPDATE ops.compaction_jobs \
                SET lease_until = clock_timestamp() + make_interval(secs => $4), \
                    updated_at = clock_timestamp() \
              WHERE job_id = $1 AND fencing_token = $2 AND lease_id = $3 \
                AND status = 'cleanup_pending'",
        )
        .bind(lease.job_id)
        .bind(lease.fencing_token)
        .bind(lease.lease_id)
        .bind(self.config.lease_seconds())
        .execute(&mut *tx)
        .await?;
        if renewed.rows_affected() != 1 {
            return Err(CompactionError::stale_lease());
        }
        let marked = sqlx::query(
            "UPDATE events.events e \
                SET compacted_seq = $1, compacted_at = clock_timestamp() \
               FROM unnest($2::timestamptz[], $3::uuid[]) AS k(occurred_at, event_id) \
              WHERE e.occurred_at = k.occurred_at \
                AND e.event_id = k.event_id \
                AND e.occurred_at >= $4 AND e.occurred_at < $5 \
                AND e.compacted_seq IS NULL",
        )
        .bind(manifest_epoch)
        .bind(occurred)
        .bind(event_ids)
        .bind(window.window_start)
        .bind(window.window_end)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(marked.rows_affected())
    }

    async fn finalize_job(
        &self,
        window: CompactionWindow,
        lease: &CompactionLease,
        base: &CleanupBase,
        deferrals: Option<&Value>,
        cleanup_batches: i64,
        rows_marked: i64,
    ) -> Result<(), CompactionError> {
        let result = seal_result_json(
            base,
            "completed",
            deferrals.cloned(),
            Some(cleanup_batches),
            Some(rows_marked),
        );
        let mut tx = self.pool.begin().await?;
        let job = fetch_job_row(&mut tx, lease.job_id, true)
            .await?
            .ok_or_else(CompactionError::stale_lease)?;
        if !job.matches_lease(lease, window) || job.status != "cleanup_pending" {
            return Err(CompactionError::stale_lease());
        }
        let updated = sqlx::query(
            "UPDATE ops.compaction_jobs \
                SET status = 'completed', lease_id = NULL, lease_until = NULL, \
                    last_error = NULL, result = $4, updated_at = clock_timestamp() \
              WHERE job_id = $1 AND fencing_token = $2 AND lease_id = $3 \
                AND status = 'cleanup_pending'",
        )
        .bind(lease.job_id)
        .bind(lease.fencing_token)
        .bind(lease.lease_id)
        .bind(&result)
        .execute(&mut *tx)
        .await?;
        if updated.rows_affected() != 1 {
            return Err(CompactionError::stale_lease());
        }
        tx.commit().await?;
        Ok(())
    }

    async fn complete_empty(
        &self,
        window: CompactionWindow,
        lease: &CompactionLease,
    ) -> Result<SealOutcome, CompactionError> {
        let mut tx = self.pool.begin().await?;
        let job = fetch_job_row(&mut tx, lease.job_id, true)
            .await?
            .ok_or_else(CompactionError::stale_lease)?;
        if !job.matches_lease(lease, window) {
            return Err(CompactionError::stale_lease());
        }
        let unmarked: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM events.events \
              WHERE occurred_at >= $1 AND occurred_at < $2 \
                AND compacted_seq IS NULL",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .fetch_one(&mut *tx)
        .await?;
        if unmarked > 0 {
            return Err(CompactionError::reconciliation(
                "window received rows while sealing an empty window",
            ));
        }
        let mut result = json!({
            "phase": "completed",
            "job_id": lease.job_id.to_string(),
            "window_start": window.window_start,
            "window_end": window.window_end,
            "row_count": 0,
            "logical_input_bytes": 0,
            "bytes_written": 0,
            "bytes_read": 0,
            "wal_bytes": 0,
            "temp_bytes_peak": 0,
            "cleanup_batches": 0,
            "rows_marked": 0,
        });
        if let Some(deferrals) = preserved_deferrals(&job.result) {
            result["deferrals"] = deferrals;
        }
        let updated = sqlx::query(
            "UPDATE ops.compaction_jobs \
                SET status = 'completed', lease_id = NULL, lease_until = NULL, \
                    output_block_id = NULL, bytes_read = 0, bytes_written = 0, \
                    rows_in = 0, rows_out = 0, wal_bytes = 0, temp_bytes_peak = 0, \
                    result = $2, last_error = NULL, updated_at = clock_timestamp() \
              WHERE job_id = $1 AND fencing_token = $3 AND lease_id = $4 \
                AND status IN ('claimed', 'building', 'verified')",
        )
        .bind(lease.job_id)
        .bind(&result)
        .bind(lease.fencing_token)
        .bind(lease.lease_id)
        .execute(&mut *tx)
        .await?;
        if updated.rows_affected() != 1 {
            return Err(CompactionError::stale_lease());
        }
        let updated_window = sqlx::query(
            "UPDATE events.compaction_windows \
                SET state = 'sealed', last_sealed_at = clock_timestamp(), \
                    sealed_rows = 0, sealed_bytes = 0, updated_at = clock_timestamp() \
              WHERE window_start = $1 AND window_end = $2 AND tenant_id IS NULL \
                AND fencing_token = $3 AND state IN ('open', 'sealable', 'sealing')",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .bind(lease.fencing_token)
        .execute(&mut *tx)
        .await?;
        if updated_window.rows_affected() != 1 {
            return Err(CompactionError::stale_lease());
        }
        tx.commit().await?;
        Ok(SealOutcome::Empty {
            job_id: lease.job_id,
            window,
        })
    }

    async fn defer_headroom(
        &self,
        window: CompactionWindow,
        lease: &CompactionLease,
        headroom_snapshot: Headroom,
        peak_extra: u64,
    ) -> Result<SealOutcome, CompactionError> {
        let reserve = reserve_bytes(headroom_snapshot, self.config.headroom_reserve_fraction);
        let mut tx = self.pool.begin().await?;
        let job = fetch_job_row(&mut tx, lease.job_id, true)
            .await?
            .ok_or_else(CompactionError::stale_lease)?;
        if !job.matches_lease(lease, window) {
            return Err(CompactionError::stale_lease());
        }
        let mut result = job.result.clone();
        if !result.is_object() {
            result = json!({});
        }
        let mut deferrals = result
            .get("deferrals")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        let current = deferrals
            .get("headroom")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        deferrals.insert("headroom".to_string(), json!(current.saturating_add(1)));
        if let Value::Object(ref mut map) = result {
            map.insert("deferrals".to_string(), Value::Object(deferrals));
        }
        let updated = sqlx::query(
            "UPDATE ops.compaction_jobs \
                SET status = 'pending', lease_id = NULL, lease_until = NULL, \
                    attempt = GREATEST(attempt - 1, 0), \
                    due_at = clock_timestamp() + make_interval(secs => $2), \
                    last_error = $3, result = $4, updated_at = clock_timestamp() \
              WHERE job_id = $1 AND fencing_token = $5 AND lease_id = $6 \
                AND status IN ('claimed', 'building', 'verified', \
                               'manifest_committed', 'cleanup_pending')",
        )
        .bind(lease.job_id)
        .bind(self.config.defer_seconds())
        .bind(HEADROOM_ERROR_CODE)
        .bind(&result)
        .bind(lease.fencing_token)
        .bind(lease.lease_id)
        .execute(&mut *tx)
        .await?;
        if updated.rows_affected() != 1 {
            return Err(CompactionError::stale_lease());
        }
        let updated_window = sqlx::query(
            "UPDATE events.compaction_windows \
                SET state = 'sealable', updated_at = clock_timestamp() \
              WHERE window_start = $1 AND window_end = $2 AND tenant_id IS NULL \
                AND fencing_token = $3 AND state IN ('open', 'sealable', 'sealing')",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .bind(lease.fencing_token)
        .execute(&mut *tx)
        .await?;
        if updated_window.rows_affected() != 1 {
            return Err(CompactionError::stale_lease());
        }
        tx.commit().await?;
        Ok(SealOutcome::Deferred {
            job_id: lease.job_id,
            window,
            reason: "headroom".to_string(),
            free_bytes: headroom_snapshot.free_bytes,
            usable_bytes: headroom_snapshot.usable_bytes,
            peak_extra_bytes: peak_extra,
            reserve_bytes: reserve,
        })
    }

    async fn record_failure(
        &self,
        window: CompactionWindow,
        lease: &CompactionLease,
        error: &CompactionError,
    ) {
        let mut tx = match self.pool.begin().await {
            Ok(tx) => tx,
            Err(error) => {
                log_failure_update_error(lease, "begin", CompactionError::from(error).code());
                return;
            }
        };
        let job = match fetch_job_row(&mut tx, lease.job_id, true).await {
            Ok(Some(job)) => job,
            Ok(None) => {
                tracing::warn!(
                    job_id = %lease.job_id,
                    stage = "fetch",
                    "compaction failure update skipped: job missing"
                );
                return;
            }
            Err(error) => {
                log_failure_update_error(lease, "fetch", error.code());
                return;
            }
        };
        if !job.matches_lease(lease, window) {
            return;
        }
        let committed = job.output_block_id.is_some();
        let manifest_full = error.code() == MANIFEST_FULL_CODE;
        let dead = manifest_full || job.attempt >= job.max_attempts;
        let terminal_corrupt =
            dead && committed && matches!(error, CompactionError::Corrupt { .. });
        let status = if dead { "dead" } else { "failed" };
        let backoff = self.config.retry_backoff_seconds(job.attempt);
        let mut result = job.result.clone();
        if terminal_corrupt {
            if let Some(map) = result.as_object_mut() {
                map.insert("terminal".to_string(), json!("corrupt"));
            }
        }
        let updated = match sqlx::query(
            "UPDATE ops.compaction_jobs \
                SET status = $2, lease_id = NULL, lease_until = NULL, \
                    last_error = $3, \
                    due_at = clock_timestamp() + make_interval(secs => $4), \
                    result = $7, updated_at = clock_timestamp() \
              WHERE job_id = $1 AND fencing_token = $5 AND lease_id = $6 \
                AND status IN ('claimed', 'building', 'verified', \
                               'manifest_committed', 'cleanup_pending')",
        )
        .bind(lease.job_id)
        .bind(status)
        .bind(error.code())
        .bind(backoff)
        .bind(lease.fencing_token)
        .bind(lease.lease_id)
        .bind(&result)
        .execute(&mut *tx)
        .await
        {
            Ok(result) => result,
            Err(error) => {
                log_failure_update_error(lease, "job_update", CompactionError::from(error).code());
                return;
            }
        };
        let affected = updated.rows_affected();
        if affected != 1 {
            tracing::warn!(
                job_id = %lease.job_id,
                stage = "job_update",
                rows_affected = affected,
                "compaction failure update did not match the leased job"
            );
            return;
        }
        if !manifest_full && dead {
            if let Err(error) = sqlx::query(
                "UPDATE events.compaction_windows \
                    SET state = CASE WHEN $3 THEN 'sealed' ELSE 'sealable' END, \
                        updated_at = clock_timestamp() \
                  WHERE window_start = $1 AND window_end = $2 AND tenant_id IS NULL \
                    AND (($3 AND state IN ('open', 'sealable', 'sealing')) \
                         OR (NOT $3 AND state = 'sealing'))",
            )
            .bind(window.window_start)
            .bind(window.window_end)
            .bind(committed)
            .execute(&mut *tx)
            .await
            {
                log_failure_update_error(
                    lease,
                    "window_update",
                    CompactionError::from(error).code(),
                );
                return;
            }
        }
        if let Err(error) = tx.commit().await {
            log_failure_update_error(lease, "commit", CompactionError::from(error).code());
            return;
        }
        if terminal_corrupt {
            tracing::warn!(
                job_id = %lease.job_id,
                window_start = %window.window_start,
                window_end = %window.window_end,
                attempt = job.attempt,
                error_class = error.code(),
                "compaction job quarantined after committed manifest corruption"
            );
        }
    }
}
