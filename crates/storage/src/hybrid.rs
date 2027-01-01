//! STO-004 hybrid event reader over the PostgreSQL log and manifest blocks.
//!
//! Visibility follows `consistency-model.md` §3: in one REPEATABLE READ READ
//! ONLY transaction, resolve the visible manifest blocks and all matching log
//! rows, union/dedupe by `event_id` preferring the block copy, and report a
//! reconciliation error when projected payloads disagree.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use open_engage_domain::canonicalize;
pub use open_engage_formats::ColumnProjection;
use open_engage_formats::{
    BlockCodecV1, BlockPredicate, BlockReadOptions, BlockStats, CodecError,
    DecodedBlockRow, ProjectedBlockRows,
};
use serde_json::{json, Value};
use sqlx::postgres::{PgConnection, PgRow};
use sqlx::{PgPool, Postgres, QueryBuilder, Row};
use tracing::{Instrument, Span};
use uuid::Uuid;

use crate::blocks::{BlockError, BlockMeta, BlockRepo, ManifestEpoch, PgBlockRepo, ReadSnapshot};
use crate::stores::BoxFuture;

const LOG_FETCH_CHUNK_I64: i64 = 256;
const LOG_FETCH_CHUNK: usize = 256;
const RECONCILE_FETCH_CHUNK: usize = 256;

/// Cooperative cancellation token shared with the block codec.
pub use open_engage_formats::CancellationToken;

/// Default manifest scope resolved when a query does not pin one.
pub const DEFAULT_SCOPE: &str = "dataset";
/// Default bounded result limit when `EventQuery::limit` is unset.
pub const DEFAULT_SCAN_LIMIT: u64 = 1_000;
/// Hard upper bound for a single scan or count request.
pub const MAX_SCAN_LIMIT: u64 = 100_000;
/// Default scanned-row bound per source.
pub const DEFAULT_MAX_SCANNED_ROWS_PER_SOURCE: u64 = 250_000;
/// Hard scanned-row bound per source accepted in reader options.
pub const MAX_SCANNED_ROWS_PER_SOURCE: u64 = 10_000_000;
/// Hard uncompressed block byte bound accepted in reader options.
pub const MAX_UNCOMPRESSED_BLOCK_BYTES: usize = 1024 * 1024 * 1024;
/// Default retained result byte bound for a scan.
pub const DEFAULT_MAX_RESULT_BYTES: usize = 64 * 1024 * 1024;
/// Hard retained result byte bound accepted in reader options.
pub const MAX_RESULT_BYTES: usize = 1024 * 1024 * 1024;
/// Default rows per decoded block batch.
pub const DEFAULT_BLOCK_BATCH_ROWS: usize = 1024;
/// Hard rows per decoded block batch accepted in reader options.
pub const MAX_BLOCK_BATCH_ROWS: usize = 65_536;

/// Canonical logical columns exposed by the hybrid reader.
pub const CANONICAL_COLUMNS: [&str; 9] = [
    "event_id",
    "occurred_at",
    "received_at",
    "event_type",
    "customer_id",
    "message_id",
    "anonymous_id",
    "source",
    "properties",
];

/// Typed, sanitized hybrid reader error with stable codes and explicit
/// retryability. Raw database messages and PII never appear in the detail.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum HybridError {
    #[error("hybrid reader validation failed ({code}): {detail}")]
    Validation { code: &'static str, detail: String },
    #[error("hybrid reader corruption ({code}): {detail}")]
    Corrupt { code: &'static str, detail: String },
    #[error("hybrid reader reconciliation failed ({code})")]
    Reconciliation { code: &'static str },
    #[error("hybrid reader cancelled ({code})")]
    Cancelled { code: &'static str },
    #[error("hybrid reader database failure ({code})")]
    Database {
        code: &'static str,
        sqlstate: Option<String>,
        constraint: Option<String>,
        retryable: bool,
    },
}

impl HybridError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Validation { code, .. }
            | Self::Corrupt { code, .. }
            | Self::Reconciliation { code }
            | Self::Cancelled { code }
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
}

/// Predicate expression over canonical event columns.
#[derive(Debug, Clone, PartialEq)]
pub enum FilterExpr {
    Eq {
        column: String,
        value: Value,
    },
    Range {
        column: String,
        min: Option<Value>,
        max: Option<Value>,
    },
    And(Vec<FilterExpr>),
}

/// Hybrid read query (`storage-engine.md` §5).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct EventQuery {
    pub time_range: Option<(DateTime<Utc>, DateTime<Utc>)>,
    pub customer_id: Option<String>,
    pub event_types: Vec<String>,
    pub filter: Option<FilterExpr>,
    pub projection: ColumnProjection,
    pub limit: Option<u64>,
    pub snapshot: Option<ReadSnapshot>,
}

/// One projected logical event. `event_id` and `occurred_at` are always
/// decoded because they define ordering; other fields are `None` unless
/// requested by the projection.
#[derive(Debug, Clone, PartialEq)]
pub struct ProjectedEvent {
    pub event_id: Uuid,
    pub occurred_at: DateTime<Utc>,
    pub received_at: Option<DateTime<Utc>>,
    pub event_type: Option<String>,
    pub customer_id: Option<String>,
    pub message_id: Option<String>,
    pub anonymous_id: Option<String>,
    pub source: Option<String>,
    pub properties: Option<Value>,
    pub promoted: BTreeMap<String, Value>,
}

/// Bounded scan result with pushdown/merge trace metadata.
#[derive(Debug, Clone, PartialEq)]
pub struct EventStream {
    events: Vec<ProjectedEvent>,
    trace: ScanTrace,
}

impl EventStream {
    pub fn events(&self) -> &[ProjectedEvent] {
        &self.events
    }

    pub fn into_events(self) -> Vec<ProjectedEvent> {
        self.events
    }

    pub fn trace(&self) -> &ScanTrace {
        &self.trace
    }

    pub fn len(&self) -> usize {
        self.events.len()
    }

    pub fn is_empty(&self) -> bool {
        self.events.is_empty()
    }
}

impl IntoIterator for EventStream {
    type Item = ProjectedEvent;
    type IntoIter = std::vec::IntoIter<ProjectedEvent>;

    fn into_iter(self) -> Self::IntoIter {
        self.events.into_iter()
    }
}

/// Pushdown, merge and filtering counters exposed for assertions/telemetry.
/// The same fields are recorded on the `hybrid.scan` tracing span; there is
/// no process-local metrics registry (metrics are database-backed queries).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ScanTrace {
    pub manifest_epoch: Option<i64>,
    pub visible_blocks: usize,
    pub scanned_blocks: usize,
    pub pruned_blocks: usize,
    pub block_row_groups_total: usize,
    pub block_row_groups_selected: usize,
    pub block_row_groups_pruned: usize,
    /// Canonical projection applied to scanned blocks, recorded from the first
    /// scanned block; every scanned block uses the same loaded projection.
    pub block_projected_columns: Vec<String>,
    /// Row-group predicate column from the shared query predicate, recorded
    /// from the first scanned block; the same predicate applies to all blocks.
    pub block_predicate_column: Option<String>,
    pub block_rows_scanned: u64,
    pub log_rows_scanned: u64,
    pub duplicates_deduped: u64,
    pub tombstones_filtered: u64,
    pub results_returned: u64,
    pub limit_applied: bool,
    pub log_only: bool,
}

/// Bounded count result.
#[derive(Debug, Clone, PartialEq)]
pub struct CountEstimate {
    /// Distinct merged events counted, capped by the effective query limit.
    pub estimated_rows: u64,
    /// True when more distinct events matched than the effective limit.
    pub capped: bool,
    /// True when `capped` is false and the count is exact.
    pub exact: bool,
    /// Counted results that have an eligible scanned log copy.
    pub log_rows_counted: u64,
    /// Counted results that have an eligible scanned block copy.
    pub block_rows_counted: u64,
    /// Counted results present in both eligible sources (deduped overlap).
    pub overlap_rows_counted: u64,
    pub trace: ScanTrace,
}

/// Sync tombstone hook consulted for each candidate event.
pub trait ErasureTombstoneFilter: Send + Sync {
    fn is_erased(&self, event_id: Uuid, customer_id: Option<&str>) -> bool;
}

/// In-memory tombstone set for callers/tests; the erasure saga owns durable
/// tombstones and block rewrites.
#[derive(Debug, Clone, Default)]
pub struct TombstoneSet {
    subjects: HashSet<String>,
    event_ids: HashSet<Uuid>,
}

impl TombstoneSet {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn erase_subject(&mut self, customer_id: impl Into<String>) -> &mut Self {
        self.subjects.insert(customer_id.into());
        self
    }

    pub fn erase_event(&mut self, event_id: Uuid) -> &mut Self {
        self.event_ids.insert(event_id);
        self
    }
}

impl ErasureTombstoneFilter for TombstoneSet {
    fn is_erased(&self, event_id: Uuid, customer_id: Option<&str>) -> bool {
        self.event_ids.contains(&event_id)
            || customer_id.is_some_and(|id| self.subjects.contains(id))
    }
}

/// Reader-level compatibility/rollback and resource-budget options.
#[derive(Clone)]
pub struct HybridReaderOptions {
    /// Fall back to scanning only the PostgreSQL log (unsealed rollback path).
    /// Log-only scans still resolve the manifest and reject ranges overlapping
    /// sealed manifest coverage (`hybrid.log_only_sealed_coverage`).
    pub log_only: bool,
    /// Optional erasure tombstone filter hook.
    pub tombstone_filter: Option<Arc<dyn ErasureTombstoneFilter>>,
    /// Maximum rows scanned per source (log and each block scan).
    pub max_scanned_rows_per_source: u64,
    /// Maximum compressed block bytes accepted from storage/codec.
    pub max_block_bytes: usize,
    /// Maximum uncompressed block bytes accepted from the codec.
    pub max_uncompressed_block_bytes: usize,
    /// Maximum retained bytes for candidate results.
    pub max_result_bytes: usize,
    /// Rows decoded per streamed block batch.
    pub block_batch_rows: usize,
    /// Stop scanning once the top-K is full when rows cannot enter the result.
    /// Disabled by default so duplicate/reconciliation verification covers all
    /// scanned candidate rows.
    pub early_stop: bool,
    /// Optional wall-clock deadline for cooperative scan control.
    pub timeout: Option<Duration>,
    /// Cooperative cancellation token checked throughout the scan.
    pub cancellation: CancellationToken,
}

impl Default for HybridReaderOptions {
    fn default() -> Self {
        Self {
            log_only: false,
            tombstone_filter: None,
            max_scanned_rows_per_source: DEFAULT_MAX_SCANNED_ROWS_PER_SOURCE,
            max_block_bytes: open_engage_formats::MAX_BLOCK_BYTES,
            max_uncompressed_block_bytes: MAX_UNCOMPRESSED_BLOCK_BYTES,
            max_result_bytes: DEFAULT_MAX_RESULT_BYTES,
            block_batch_rows: DEFAULT_BLOCK_BATCH_ROWS,
            early_stop: false,
            timeout: None,
            cancellation: CancellationToken::new(),
        }
    }
}

impl HybridReaderOptions {
    fn validate(&self) -> Result<(), HybridError> {
        let invalid = |detail: &str| {
            HybridError::validation("hybrid.invalid_options", detail.to_string())
        };
        if self.max_scanned_rows_per_source == 0
            || self.max_scanned_rows_per_source > MAX_SCANNED_ROWS_PER_SOURCE
        {
            return Err(invalid("max_scanned_rows_per_source is out of range"));
        }
        if self.max_block_bytes == 0 || self.max_block_bytes > open_engage_formats::MAX_BLOCK_BYTES {
            return Err(invalid("max_block_bytes is out of range"));
        }
        if self.max_uncompressed_block_bytes == 0
            || self.max_uncompressed_block_bytes > MAX_UNCOMPRESSED_BLOCK_BYTES
        {
            return Err(invalid("max_uncompressed_block_bytes is out of range"));
        }
        if self.max_result_bytes == 0 || self.max_result_bytes > MAX_RESULT_BYTES {
            return Err(invalid("max_result_bytes is out of range"));
        }
        if self.block_batch_rows == 0 || self.block_batch_rows > MAX_BLOCK_BATCH_ROWS {
            return Err(invalid("block_batch_rows is out of range"));
        }
        if self.timeout == Some(Duration::ZERO) {
            return Err(invalid("timeout must be positive"));
        }
        Ok(())
    }

    fn block_read_options(&self) -> BlockReadOptions {
        BlockReadOptions {
            batch_rows: self.block_batch_rows,
            max_rows: None,
            max_uncompressed_bytes: self.max_uncompressed_block_bytes,
            max_compressed_bytes: self.max_block_bytes,
            cancellation: self.cancellation.clone(),
        }
    }
}

impl std::fmt::Debug for HybridReaderOptions {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("HybridReaderOptions")
            .field("log_only", &self.log_only)
            .field("tombstone_filter", &self.tombstone_filter.is_some())
            .field(
                "max_scanned_rows_per_source",
                &self.max_scanned_rows_per_source,
            )
            .field("max_block_bytes", &self.max_block_bytes)
            .field(
                "max_uncompressed_block_bytes",
                &self.max_uncompressed_block_bytes,
            )
            .field("max_result_bytes", &self.max_result_bytes)
            .field("block_batch_rows", &self.block_batch_rows)
            .field("early_stop", &self.early_stop)
            .field("timeout", &self.timeout)
            .field("cancellation", &self.cancellation.is_cancelled())
            .finish()
    }
}

/// Object-safe hybrid reader boundary.
pub trait EventReader: Send + Sync {
    fn scan<'a>(&'a self, query: EventQuery) -> BoxFuture<'a, Result<EventStream, HybridError>>;

    fn count_estimate<'a>(
        &'a self,
        query: &'a EventQuery,
    ) -> BoxFuture<'a, Result<CountEstimate, HybridError>>;
}

/// PostgreSQL hybrid reader implementation.
#[derive(Debug, Clone)]
pub struct HybridEventReader {
    pool: PgPool,
    options: HybridReaderOptions,
}

impl HybridEventReader {
    pub fn new(pool: PgPool) -> Self {
        Self::with_options(pool, HybridReaderOptions::default())
    }

    pub fn with_options(pool: PgPool, options: HybridReaderOptions) -> Self {
        Self { pool, options }
    }

    pub fn with_log_only(mut self, log_only: bool) -> Self {
        self.options.log_only = log_only;
        self
    }

    pub fn with_tombstone_filter(mut self, filter: Arc<dyn ErasureTombstoneFilter>) -> Self {
        self.options.tombstone_filter = Some(filter);
        self
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub async fn scan(&self, query: EventQuery) -> Result<EventStream, HybridError> {
        EventReader::scan(self, query).await
    }

    pub async fn count_estimate(&self, query: &EventQuery) -> Result<CountEstimate, HybridError> {
        EventReader::count_estimate(self, query).await
    }

    /// Point lookup by event id using the same snapshot/visibility rules.
    pub async fn point(&self, event_id: Uuid) -> Result<Option<ProjectedEvent>, HybridError> {
        let query = EventQuery {
            filter: Some(FilterExpr::Eq {
                column: "event_id".to_string(),
                value: json!(event_id.to_string()),
            }),
            limit: Some(1),
            ..EventQuery::default()
        };
        let stream = self.scan(query).await?;
        Ok(stream.into_events().into_iter().next())
    }

    /// Customer timeline within `[start, end)` ordered by `(occurred_at, event_id)`.
    pub async fn timeline(
        &self,
        customer_id: impl AsRef<str>,
        time_range: (DateTime<Utc>, DateTime<Utc>),
        limit: Option<u64>,
    ) -> Result<EventStream, HybridError> {
        let query = EventQuery {
            time_range: Some(time_range),
            customer_id: Some(customer_id.as_ref().to_string()),
            limit,
            ..EventQuery::default()
        };
        self.scan(query).await
    }
}

impl EventReader for HybridEventReader {
    fn scan<'a>(&'a self, query: EventQuery) -> BoxFuture<'a, Result<EventStream, HybridError>> {
        Box::pin(async move {
            let span = hybrid_span("scan", self.options.log_only);
            let mut trace = ScanTrace {
                log_only: self.options.log_only,
                ..ScanTrace::default()
            };
            let result = async {
                match self.run_scan(&query, &mut trace).await {
                    Ok(events) => {
                        record_trace_fields(&span, &trace);
                        Ok(EventStream { events, trace })
                    }
                    Err(error) => {
                        record_trace_fields(&span, &trace);
                        record_span_error(&span, &error);
                        log_scan_error("scan", &error);
                        Err(error)
                    }
                }
            }
            .instrument(span.clone())
            .await;
            result
        })
    }

    fn count_estimate<'a>(
        &'a self,
        query: &'a EventQuery,
    ) -> BoxFuture<'a, Result<CountEstimate, HybridError>> {
        Box::pin(async move {
            let span = hybrid_span("count_estimate", self.options.log_only);
            let mut trace = ScanTrace {
                log_only: self.options.log_only,
                ..ScanTrace::default()
            };
            let result = async {
                match self.run_count_estimate(query, &mut trace).await {
                    Ok(estimate) => {
                        record_trace_fields(&span, &trace);
                        Ok(estimate)
                    }
                    Err(error) => {
                        record_trace_fields(&span, &trace);
                        record_span_error(&span, &error);
                        log_scan_error("count_estimate", &error);
                        Err(error)
                    }
                }
            }
            .instrument(span.clone())
            .await;
            result
        })
    }
}

fn hybrid_span(operation: &'static str, log_only: bool) -> Span {
    tracing::info_span!(
        "hybrid.scan",
        operation = operation,
        log_only = log_only,
        manifest_epoch = tracing::field::Empty,
        visible_blocks = tracing::field::Empty,
        scanned_blocks = tracing::field::Empty,
        pruned_blocks = tracing::field::Empty,
        block_row_groups_total = tracing::field::Empty,
        block_row_groups_selected = tracing::field::Empty,
        block_row_groups_pruned = tracing::field::Empty,
        block_rows_scanned = tracing::field::Empty,
        log_rows_scanned = tracing::field::Empty,
        duplicates_deduped = tracing::field::Empty,
        tombstones_filtered = tracing::field::Empty,
        results_returned = tracing::field::Empty,
        limit_applied = tracing::field::Empty,
        error_code = tracing::field::Empty,
        retryable = tracing::field::Empty,
    )
}

fn record_trace_fields(span: &Span, trace: &ScanTrace) {
    span.record("manifest_epoch", trace.manifest_epoch);
    span.record("visible_blocks", trace.visible_blocks);
    span.record("scanned_blocks", trace.scanned_blocks);
    span.record("pruned_blocks", trace.pruned_blocks);
    span.record("block_row_groups_total", trace.block_row_groups_total);
    span.record(
        "block_row_groups_selected",
        trace.block_row_groups_selected,
    );
    span.record("block_row_groups_pruned", trace.block_row_groups_pruned);
    span.record("block_rows_scanned", trace.block_rows_scanned);
    span.record("log_rows_scanned", trace.log_rows_scanned);
    span.record("duplicates_deduped", trace.duplicates_deduped);
    span.record("tombstones_filtered", trace.tombstones_filtered);
    span.record("results_returned", trace.results_returned);
    span.record("limit_applied", trace.limit_applied);
}

fn record_span_error(span: &Span, error: &HybridError) {
    span.record("error_code", error.code());
    span.record("retryable", error.is_retryable());
}

fn log_scan_error(operation: &'static str, error: &HybridError) {
    let code = error.code();
    let retryable = error.is_retryable();
    match error {
        HybridError::Validation { .. }
        | HybridError::Cancelled { .. }
        | HybridError::Database { .. } => {
            tracing::warn!(
                target: "open_engage_storage::hybrid",
                operation = operation,
                error_code = code,
                retryable = retryable,
                "hybrid reader operation failed"
            );
        }
        HybridError::Corrupt { .. } | HybridError::Reconciliation { .. } => {
            tracing::error!(
                target: "open_engage_storage::hybrid",
                operation = operation,
                error_code = code,
                retryable = retryable,
                "hybrid reader operation failed"
            );
        }
    }
}

fn validate_query(query: &EventQuery) -> Result<(), HybridError> {
    if let Some(limit) = query.limit {
        if limit == 0 || limit > MAX_SCAN_LIMIT {
            return Err(HybridError::validation(
                "hybrid.invalid_limit",
                format!("limit must be between 1 and {MAX_SCAN_LIMIT}"),
            ));
        }
    }
    if let Some((start, end)) = query.time_range {
        if end <= start {
            return Err(HybridError::validation(
                "hybrid.invalid_time_range",
                "time range end must be after start",
            ));
        }
    }
    if let Some(customer_id) = &query.customer_id {
        open_engage_domain::CustomerId::try_new(customer_id.clone()).map_err(|_| {
            HybridError::validation("hybrid.invalid_customer_id", "invalid customer id")
        })?;
    }
    for event_type in &query.event_types {
        open_engage_domain::EventType::try_new(event_type.clone()).map_err(|_| {
            HybridError::validation("hybrid.invalid_event_type", "invalid event type")
        })?;
    }
    validate_projection(&query.projection)?;
    if let Some(filter) = &query.filter {
        validate_filter(filter, 0)?;
    }
    if let Some(snapshot) = &query.snapshot {
        validate_snapshot(snapshot)?;
    }
    Ok(())
}

fn validate_projection(projection: &ColumnProjection) -> Result<(), HybridError> {
    let ColumnProjection::Columns(columns) = projection else {
        return Ok(());
    };
    if columns.is_empty() {
        return Err(HybridError::validation(
            "hybrid.invalid_projection",
            "projection must request at least one column",
        ));
    }
    let mut seen = HashSet::with_capacity(columns.len());
    for column in columns {
        if !seen.insert(column.as_str()) {
            return Err(HybridError::validation(
                "hybrid.invalid_projection",
                "projection columns must be unique",
            ));
        }
        if !CANONICAL_COLUMNS.contains(&column.as_str()) {
            return Err(HybridError::validation(
                "hybrid.unknown_column",
                "unknown logical column in projection",
            ));
        }
    }
    Ok(())
}

fn validate_snapshot(snapshot: &ReadSnapshot) -> Result<(), HybridError> {
    let scope_ok = !snapshot.scope.trim().is_empty()
        && snapshot.scope.chars().count() <= crate::blocks::MAX_SCOPE_CHARS
        && !snapshot.scope.contains('\0');
    if !scope_ok {
        return Err(HybridError::validation(
            "hybrid.invalid_snapshot",
            "invalid snapshot scope",
        ));
    }
    if snapshot.max_blocks == 0 || snapshot.max_blocks > crate::blocks::MAX_VISIBLE_BLOCKS {
        return Err(HybridError::validation(
            "hybrid.invalid_snapshot",
            "snapshot block bound out of range",
        ));
    }
    if snapshot.pinned_epoch.is_some_and(|epoch| epoch < 1) {
        return Err(HybridError::validation(
            "hybrid.invalid_snapshot",
            "pinned epoch must be at least 1",
        ));
    }
    Ok(())
}

pub(crate) fn validate_filter(filter: &FilterExpr, depth: usize) -> Result<(), HybridError> {
    if depth > 8 {
        return Err(HybridError::validation(
            "hybrid.invalid_filter",
            "filter nesting is too deep",
        ));
    }
    match filter {
        FilterExpr::Eq { column, value } => {
            let column = validate_filter_column(column)?;
            validate_eq_value(column, value)
        }
        FilterExpr::Range { column, min, max } => {
            let column = validate_filter_column(column)?;
            let lower = min
                .as_ref()
                .map(|value| parse_filter_value(column, value))
                .transpose()?;
            let upper = max
                .as_ref()
                .map(|value| parse_filter_value(column, value))
                .transpose()?;
            if let (Some(lower), Some(upper)) = (&lower, &upper) {
                if filter_scalar_greater(lower, upper) {
                    return Err(HybridError::validation(
                        "hybrid.invalid_filter",
                        "filter range min exceeds max",
                    ));
                }
            }
            Ok(())
        }
        FilterExpr::And(terms) => {
            if terms.len() > 64 {
                return Err(HybridError::validation(
                    "hybrid.invalid_filter",
                    "filter has too many terms",
                ));
            }
            for term in terms {
                validate_filter(term, depth + 1)?;
            }
            Ok(())
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FilterColumn {
    EventId,
    OccurredAt,
    ReceivedAt,
    EventType,
    CustomerId,
    MessageId,
    AnonymousId,
    Source,
    Properties,
}

fn validate_filter_column(column: &str) -> Result<FilterColumn, HybridError> {
    match column {
        "event_id" => Ok(FilterColumn::EventId),
        "occurred_at" => Ok(FilterColumn::OccurredAt),
        "received_at" => Ok(FilterColumn::ReceivedAt),
        "event_type" => Ok(FilterColumn::EventType),
        "customer_id" => Ok(FilterColumn::CustomerId),
        "message_id" => Ok(FilterColumn::MessageId),
        "anonymous_id" => Ok(FilterColumn::AnonymousId),
        "source" => Ok(FilterColumn::Source),
        "properties" => Ok(FilterColumn::Properties),
        _ => Err(HybridError::validation(
            "hybrid.unknown_column",
            "unknown logical column in filter",
        )),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum FilterScalar {
    Uuid(Uuid),
    Timestamp(i64),
    Text(String),
}

fn filter_scalar_greater(left: &FilterScalar, right: &FilterScalar) -> bool {
    match (left, right) {
        (FilterScalar::Uuid(a), FilterScalar::Uuid(b)) => a > b,
        (FilterScalar::Timestamp(a), FilterScalar::Timestamp(b)) => a > b,
        (FilterScalar::Text(a), FilterScalar::Text(b)) => a > b,
        _ => false,
    }
}

fn validate_eq_value(column: FilterColumn, value: &Value) -> Result<(), HybridError> {
    if column == FilterColumn::Properties {
        if !value.is_object() {
            return Err(HybridError::validation(
                "hybrid.invalid_filter",
                "properties equality requires a JSON object",
            ));
        }
        canonicalize(value).map_err(|_| {
            HybridError::validation(
                "hybrid.invalid_filter",
                "properties equality value is not canonicalizable",
            )
        })?;
        return Ok(());
    }
    parse_filter_value(column, value).map(|_| ())
}

fn parse_filter_value(column: FilterColumn, value: &Value) -> Result<FilterScalar, HybridError> {
    match column {
        FilterColumn::EventId => value
            .as_str()
            .and_then(|text| Uuid::parse_str(text).ok())
            .map(FilterScalar::Uuid)
            .ok_or_else(|| {
                HybridError::validation("hybrid.invalid_filter", "event_id filter must be a UUID")
            }),
        FilterColumn::OccurredAt | FilterColumn::ReceivedAt => value
            .as_str()
            .and_then(|text| DateTime::parse_from_rfc3339(text).ok())
            .map(|stamp| FilterScalar::Timestamp(stamp.timestamp_micros()))
            .ok_or_else(|| {
                HybridError::validation(
                    "hybrid.invalid_filter",
                    "timestamp filter must be RFC3339 text",
                )
            }),
        FilterColumn::EventType
        | FilterColumn::CustomerId
        | FilterColumn::MessageId
        | FilterColumn::AnonymousId
        | FilterColumn::Source => value
            .as_str()
            .map(|text| FilterScalar::Text(text.to_string()))
            .ok_or_else(|| {
                HybridError::validation(
                    "hybrid.invalid_filter",
                    "text filter value must be a string",
                )
            }),
        FilterColumn::Properties => Err(HybridError::validation(
            "hybrid.invalid_filter",
            "range filters are not supported for properties",
        )),
    }
}

impl From<BlockError> for HybridError {
    fn from(error: BlockError) -> Self {
        match error {
            BlockError::Validation { code, detail } => Self::Validation { code, detail },
            BlockError::Corrupt { code, detail } => Self::Corrupt {
                code: match code {
                    "block.manifest_block_duplicate" => "hybrid.manifest_block_duplicate",
                    "block.manifest_block_missing" => "hybrid.manifest_block_missing",
                    "block.manifest_block_unavailable" => "hybrid.manifest_block_unavailable",
                    _ => code,
                },
                detail,
            },
            BlockError::NotFound { code, detail } | BlockError::Conflict { code, detail } => {
                Self::Corrupt { code, detail }
            }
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

impl From<sqlx::Error> for HybridError {
    fn from(error: sqlx::Error) -> Self {
        match error {
            sqlx::Error::Database(db_error) => {
                let sqlstate = db_error.code().map(|code| code.into_owned());
                let constraint = db_error.constraint().map(str::to_string);
                if constraint.is_some() {
                    return Self::Database {
                        code: "hybrid.constraint_violation",
                        sqlstate,
                        constraint,
                        retryable: false,
                    };
                }
                if sqlstate
                    .as_deref()
                    .is_some_and(crate::event_log::is_retryable_sqlstate)
                {
                    return Self::Database {
                        code: "hybrid.database_retryable",
                        sqlstate,
                        constraint,
                        retryable: true,
                    };
                }
                Self::Database {
                    code: "hybrid.database_error",
                    sqlstate,
                    constraint,
                    retryable: false,
                }
            }
            sqlx::Error::PoolTimedOut
            | sqlx::Error::PoolClosed
            | sqlx::Error::Io(_)
            | sqlx::Error::WorkerCrashed => Self::Database {
                code: "hybrid.database_unavailable",
                sqlstate: None,
                constraint: None,
                retryable: true,
            },
            _ => Self::Database {
                code: "hybrid.database_error",
                sqlstate: None,
                constraint: None,
                retryable: false,
            },
        }
    }
}

fn corrupt_block(detail: impl Into<String>) -> HybridError {
    HybridError::Corrupt {
        code: "hybrid.corrupt_block",
        detail: detail.into(),
    }
}

fn corrupt_metadata(detail: impl Into<String>) -> HybridError {
    HybridError::Corrupt {
        code: "hybrid.corrupt_metadata",
        detail: detail.into(),
    }
}

fn row_count_mismatch() -> HybridError {
    HybridError::Corrupt {
        code: "hybrid.row_count_mismatch",
        detail: "block row counts disagree with block statistics".to_string(),
    }
}

fn scan_limit_exceeded() -> HybridError {
    HybridError::Validation {
        code: "hybrid.scan_limit_exceeded",
        detail: "source scan exceeded the configured row bound".to_string(),
    }
}

fn block_limit_exceeded() -> HybridError {
    HybridError::Validation {
        code: "hybrid.block_limit_exceeded",
        detail: "stored block exceeds the configured byte bound".to_string(),
    }
}

fn result_too_large() -> HybridError {
    HybridError::Validation {
        code: "hybrid.result_too_large",
        detail: "candidate result exceeds the configured byte bound".to_string(),
    }
}

fn stats_mismatch() -> HybridError {
    HybridError::Corrupt {
        code: "hybrid.stats_mismatch",
        detail: "stored block stats disagree with verified footer stats".to_string(),
    }
}

fn duplicate_source_row() -> HybridError {
    HybridError::Corrupt {
        code: "hybrid.duplicate_source_row",
        detail: "source contains duplicate event rows".to_string(),
    }
}

fn reconciliation_mismatch() -> HybridError {
    HybridError::Reconciliation {
        code: "hybrid.reconciliation_mismatch",
    }
}

fn cancelled_error() -> HybridError {
    HybridError::Cancelled {
        code: "hybrid.cancelled",
    }
}

fn timeout_error() -> HybridError {
    HybridError::Cancelled {
        code: "hybrid.timeout",
    }
}

fn map_codec_error(error: CodecError) -> HybridError {
    match error {
        CodecError::ChecksumMismatch => HybridError::Corrupt {
            code: "block.checksum_mismatch",
            detail: "stored block checksum mismatch".to_string(),
        },
        CodecError::CorruptBlock(_)
        | CodecError::CorruptMetadata(_)
        | CodecError::EmptyBlock
        | CodecError::CorruptEncoding(_) => corrupt_block("stored block payload is corrupt"),
        CodecError::InvalidSchema(_) | CodecError::MissingColumn { .. } => HybridError::Corrupt {
            code: "hybrid.invalid_block_schema",
            detail: "stored block schema is invalid".to_string(),
        },
        CodecError::RowLimitExceeded { .. } => scan_limit_exceeded(),
        CodecError::MemoryLimitExceeded { .. } => block_limit_exceeded(),
        CodecError::Cancelled => HybridError::Cancelled {
            code: "hybrid.cancelled",
        },
        CodecError::InvalidOptions(_) => corrupt_metadata("stored block metadata is invalid"),
        CodecError::UnsupportedFormatVersion { .. }
        | CodecError::TooLarge { .. }
        | CodecError::InvalidEnvelope { .. }
        | CodecError::InvalidEvent { .. }
        | CodecError::EncodeFailed => corrupt_block("stored block is unusable"),
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct ColumnSet([bool; 9]);

impl ColumnSet {
    fn all() -> Self {
        Self([true; 9])
    }

    fn set(&mut self, name: &str) {
        if let Some(index) = canonical_index(name) {
            self.0[index] = true;
        }
    }

    fn get(&self, name: &str) -> bool {
        canonical_index(name).is_some_and(|index| self.0[index])
    }

    fn set_column(&mut self, column: FilterColumn) {
        self.set(filter_column_name(column));
    }
}

fn canonical_index(name: &str) -> Option<usize> {
    CANONICAL_COLUMNS.iter().position(|column| *column == name)
}

#[derive(Debug, Clone)]
struct ProjectionPlan {
    output: ColumnSet,
    loaded: ColumnSet,
    loaded_names: Vec<&'static str>,
    loaded_projection: ColumnProjection,
}

impl ProjectionPlan {
    fn new(query: &EventQuery, has_tombstones: bool) -> Self {
        let mut output = match &query.projection {
            ColumnProjection::All => ColumnSet::all(),
            ColumnProjection::Columns(columns) => {
                let mut set = ColumnSet::default();
                for column in columns {
                    set.set(column);
                }
                set.set("event_id");
                set.set("occurred_at");
                set
            }
        };
        if !output.get("event_id") {
            output.set("event_id");
        }
        if !output.get("occurred_at") {
            output.set("occurred_at");
        }
        let mut loaded = output;
        if !query.event_types.is_empty() {
            loaded.set("event_type");
        }
        if query.customer_id.is_some() {
            loaded.set("customer_id");
        }
        if let Some(filter) = &query.filter {
            collect_filter_columns(filter, &mut loaded);
        }
        if has_tombstones {
            loaded.set("customer_id");
        }
        loaded.set("event_id");
        loaded.set("occurred_at");
        let loaded_names: Vec<&'static str> = CANONICAL_COLUMNS
            .iter()
            .copied()
            .filter(|name| loaded.get(name))
            .collect();
        let loaded_projection = ColumnProjection::Columns(
            loaded_names
                .iter()
                .map(|name| (*name).to_string())
                .collect(),
        );
        Self {
            output,
            loaded,
            loaded_names,
            loaded_projection,
        }
    }

    fn project(&self, raw: &RawEvent) -> ProjectedEvent {
        ProjectedEvent {
            event_id: raw.event_id,
            occurred_at: raw.occurred_at,
            received_at: if self.output.get("received_at") {
                raw.received_at
            } else {
                None
            },
            event_type: if self.output.get("event_type") {
                raw.event_type.clone()
            } else {
                None
            },
            customer_id: if self.output.get("customer_id") {
                raw.customer_id.clone()
            } else {
                None
            },
            message_id: if self.output.get("message_id") {
                raw.message_id.clone()
            } else {
                None
            },
            anonymous_id: if self.output.get("anonymous_id") {
                raw.anonymous_id.clone()
            } else {
                None
            },
            source: if self.output.get("source") {
                raw.source.clone()
            } else {
                None
            },
            properties: if self.output.get("properties") {
                raw.properties.clone()
            } else {
                None
            },
            promoted: BTreeMap::new(),
        }
    }
}

fn collect_filter_columns(filter: &FilterExpr, loaded: &mut ColumnSet) {
    match filter {
        FilterExpr::Eq { column, .. } | FilterExpr::Range { column, .. } => {
            if let Ok(column) = validate_filter_column(column) {
                loaded.set_column(column);
            }
        }
        FilterExpr::And(terms) => {
            for term in terms {
                collect_filter_columns(term, loaded);
            }
        }
    }
}

#[derive(Debug, Clone)]
struct RawEvent {
    event_id: Uuid,
    occurred_at: DateTime<Utc>,
    received_at: Option<DateTime<Utc>>,
    event_type: Option<String>,
    customer_id: Option<String>,
    message_id: Option<String>,
    anonymous_id: Option<String>,
    source: Option<String>,
    properties: Option<Value>,
}

impl RawEvent {
    fn retained_bytes(&self) -> usize {
        let mut bytes: usize = 64;
        for text in [
            self.event_type.as_deref(),
            self.customer_id.as_deref(),
            self.message_id.as_deref(),
            self.anonymous_id.as_deref(),
            self.source.as_deref(),
        ]
        .into_iter()
        .flatten()
        {
            bytes = bytes.saturating_add(text.len());
        }
        if let Some(properties) = &self.properties {
            bytes = bytes.saturating_add(
                serde_json::to_vec(properties).map_or(usize::MAX, |encoded| encoded.len()),
            );
        }
        bytes
    }
}

#[derive(Debug, Clone)]
struct CompiledTimeRange {
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    start_micros: i64,
    end_micros: i64,
}

#[derive(Debug, Clone)]
struct CompiledQuery {
    time_range: Option<CompiledTimeRange>,
    customer_id: Option<String>,
    event_types: Vec<String>,
    filter: Option<CompiledFilter>,
}

#[derive(Debug, Clone)]
enum CompiledFilter {
    PropertiesEq(Value),
    Eq {
        column: FilterColumn,
        scalar: FilterScalar,
    },
    Range {
        column: FilterColumn,
        lower: Option<FilterScalar>,
        upper: Option<FilterScalar>,
    },
    And(Vec<CompiledFilter>),
}

enum StatConstraint {
    Bound {
        column: FilterColumn,
        lower: Option<FilterScalar>,
        lower_exclusive: bool,
        upper: Option<FilterScalar>,
        upper_exclusive: bool,
    },
    OneOf {
        column: FilterColumn,
        values: Vec<FilterScalar>,
    },
}

impl CompiledQuery {
    fn from_query(query: &EventQuery) -> Result<Self, HybridError> {
        let time_range = match query.time_range {
            Some((start, end)) => {
                let start_micros = start.timestamp_micros();
                let end_micros = end.timestamp_micros();
                let start =
                    DateTime::<Utc>::from_timestamp_micros(start_micros).ok_or_else(|| {
                        HybridError::validation(
                            "hybrid.invalid_time_range",
                            "time range out of bounds",
                        )
                    })?;
                let end = DateTime::<Utc>::from_timestamp_micros(end_micros).ok_or_else(|| {
                    HybridError::validation("hybrid.invalid_time_range", "time range out of bounds")
                })?;
                Some(CompiledTimeRange {
                    start,
                    end,
                    start_micros,
                    end_micros,
                })
            }
            None => None,
        };
        let filter = query.filter.as_ref().map(compile_filter).transpose()?;
        Ok(Self {
            time_range,
            customer_id: query.customer_id.clone(),
            event_types: query.event_types.clone(),
            filter,
        })
    }

    fn matches(&self, raw: &RawEvent) -> bool {
        if let Some(range) = &self.time_range {
            let occurred = raw.occurred_at.timestamp_micros();
            if occurred < range.start_micros || occurred >= range.end_micros {
                return false;
            }
        }
        if let Some(customer_id) = &self.customer_id {
            if raw.customer_id.as_deref() != Some(customer_id.as_str()) {
                return false;
            }
        }
        if !self.event_types.is_empty() {
            let Some(event_type) = raw.event_type.as_deref() else {
                return false;
            };
            if !self.event_types.iter().any(|allowed| allowed == event_type) {
                return false;
            }
        }
        if let Some(filter) = &self.filter {
            if !filter.matches(raw) {
                return false;
            }
        }
        true
    }

    fn push_sql_constraints(&self, qb: &mut QueryBuilder<Postgres>) -> Result<(), HybridError> {
        if let Some(range) = &self.time_range {
            qb.push(" AND e.occurred_at >= ");
            qb.push_bind(range.start);
            qb.push(" AND e.occurred_at < ");
            qb.push_bind(range.end);
        }
        if let Some(customer_id) = &self.customer_id {
            qb.push(" AND e.user_id COLLATE \"C\" = ");
            qb.push_bind(customer_id.clone());
        }
        if !self.event_types.is_empty() {
            qb.push(" AND e.type COLLATE \"C\" = ANY(");
            qb.push_bind(self.event_types.clone());
            qb.push(")");
        }
        if let Some(filter) = &self.filter {
            filter.push_sql(qb)?;
        }
        Ok(())
    }

    fn stat_constraints(&self) -> Vec<StatConstraint> {
        let mut constraints = Vec::new();
        if let Some(range) = &self.time_range {
            constraints.push(StatConstraint::Bound {
                column: FilterColumn::OccurredAt,
                lower: Some(FilterScalar::Timestamp(range.start_micros)),
                lower_exclusive: false,
                upper: Some(FilterScalar::Timestamp(range.end_micros)),
                upper_exclusive: true,
            });
        }
        if let Some(customer_id) = &self.customer_id {
            constraints.push(StatConstraint::Bound {
                column: FilterColumn::CustomerId,
                lower: Some(FilterScalar::Text(customer_id.clone())),
                lower_exclusive: false,
                upper: Some(FilterScalar::Text(customer_id.clone())),
                upper_exclusive: false,
            });
        }
        if !self.event_types.is_empty() {
            constraints.push(StatConstraint::OneOf {
                column: FilterColumn::EventType,
                values: self
                    .event_types
                    .iter()
                    .map(|event_type| FilterScalar::Text(event_type.clone()))
                    .collect(),
            });
        }
        if let Some(filter) = &self.filter {
            filter.collect_stat_constraints(&mut constraints);
        }
        constraints
    }
}

fn compile_filter(filter: &FilterExpr) -> Result<CompiledFilter, HybridError> {
    match filter {
        FilterExpr::Eq { column, value } => {
            let column = validate_filter_column(column)?;
            if column == FilterColumn::Properties {
                validate_eq_value(column, value)?;
                Ok(CompiledFilter::PropertiesEq(value.clone()))
            } else {
                let scalar = parse_filter_value(column, value)?;
                Ok(CompiledFilter::Eq { column, scalar })
            }
        }
        FilterExpr::Range { column, min, max } => {
            let column = validate_filter_column(column)?;
            let lower = min
                .as_ref()
                .map(|value| parse_filter_value(column, value))
                .transpose()?;
            let upper = max
                .as_ref()
                .map(|value| parse_filter_value(column, value))
                .transpose()?;
            Ok(CompiledFilter::Range {
                column,
                lower,
                upper,
            })
        }
        FilterExpr::And(terms) => {
            let compiled = terms
                .iter()
                .map(compile_filter)
                .collect::<Result<Vec<_>, _>>()?;
            Ok(CompiledFilter::And(compiled))
        }
    }
}

impl CompiledFilter {
    fn matches(&self, raw: &RawEvent) -> bool {
        match self {
            Self::PropertiesEq(value) => properties_equal(raw.properties.as_ref(), Some(value)),
            Self::Eq { column, scalar } => match raw_scalar(raw, *column) {
                Some(actual) => scalar_cmp(&actual, scalar) == Some(Ordering::Equal),
                None => false,
            },
            Self::Range {
                column,
                lower,
                upper,
            } => {
                let Some(actual) = raw_scalar(raw, *column) else {
                    return false;
                };
                if let Some(lower) = lower {
                    if !matches!(
                        scalar_cmp(&actual, lower),
                        Some(Ordering::Greater | Ordering::Equal)
                    ) {
                        return false;
                    }
                }
                if let Some(upper) = upper {
                    if !matches!(
                        scalar_cmp(&actual, upper),
                        Some(Ordering::Less | Ordering::Equal)
                    ) {
                        return false;
                    }
                }
                true
            }
            Self::And(terms) => terms.iter().all(|term| term.matches(raw)),
        }
    }

    fn push_sql(&self, qb: &mut QueryBuilder<Postgres>) -> Result<(), HybridError> {
        match self {
            Self::PropertiesEq(_) => {}
            Self::Eq { column, scalar } => {
                qb.push(" AND (");
                qb.push(filter_column_expr(*column));
                qb.push(" = ");
                push_scalar_bind(qb, scalar)?;
                qb.push(")");
            }
            Self::Range {
                column,
                lower,
                upper,
            } => {
                qb.push(" AND (TRUE");
                if let Some(lower) = lower {
                    qb.push(" AND ");
                    qb.push(filter_column_expr(*column));
                    qb.push(" >= ");
                    push_scalar_bind(qb, lower)?;
                }
                if let Some(upper) = upper {
                    qb.push(" AND ");
                    qb.push(filter_column_expr(*column));
                    qb.push(" <= ");
                    push_scalar_bind(qb, upper)?;
                }
                qb.push(")");
            }
            Self::And(terms) => {
                for term in terms {
                    term.push_sql(qb)?;
                }
            }
        }
        Ok(())
    }

    fn collect_stat_constraints(&self, constraints: &mut Vec<StatConstraint>) {
        match self {
            Self::PropertiesEq(_) => {}
            Self::Eq { column, scalar } => {
                constraints.push(StatConstraint::Bound {
                    column: *column,
                    lower: Some(scalar.clone()),
                    lower_exclusive: false,
                    upper: Some(scalar.clone()),
                    upper_exclusive: false,
                });
            }
            Self::Range {
                column,
                lower,
                upper,
            } => {
                if lower.is_some() || upper.is_some() {
                    constraints.push(StatConstraint::Bound {
                        column: *column,
                        lower: lower.clone(),
                        lower_exclusive: false,
                        upper: upper.clone(),
                        upper_exclusive: false,
                    });
                }
            }
            Self::And(terms) => {
                for term in terms {
                    term.collect_stat_constraints(constraints);
                }
            }
        }
    }
}

fn push_scalar_bind(
    qb: &mut QueryBuilder<Postgres>,
    scalar: &FilterScalar,
) -> Result<(), HybridError> {
    match scalar {
        FilterScalar::Uuid(value) => {
            qb.push_bind(*value);
        }
        FilterScalar::Timestamp(micros) => {
            let stamp = DateTime::<Utc>::from_timestamp_micros(*micros).ok_or_else(|| {
                HybridError::validation("hybrid.invalid_filter", "timestamp filter out of range")
            })?;
            qb.push_bind(stamp);
        }
        FilterScalar::Text(text) => {
            qb.push_bind(text.clone());
        }
    }
    Ok(())
}

fn raw_scalar(raw: &RawEvent, column: FilterColumn) -> Option<FilterScalar> {
    match column {
        FilterColumn::EventId => Some(FilterScalar::Uuid(raw.event_id)),
        FilterColumn::OccurredAt => {
            Some(FilterScalar::Timestamp(raw.occurred_at.timestamp_micros()))
        }
        FilterColumn::ReceivedAt => raw
            .received_at
            .map(|stamp| FilterScalar::Timestamp(stamp.timestamp_micros())),
        FilterColumn::EventType => raw.event_type.clone().map(FilterScalar::Text),
        FilterColumn::CustomerId => raw.customer_id.clone().map(FilterScalar::Text),
        FilterColumn::MessageId => raw.message_id.clone().map(FilterScalar::Text),
        FilterColumn::AnonymousId => raw.anonymous_id.clone().map(FilterScalar::Text),
        FilterColumn::Source => raw.source.clone().map(FilterScalar::Text),
        FilterColumn::Properties => None,
    }
}

fn scalar_cmp(left: &FilterScalar, right: &FilterScalar) -> Option<Ordering> {
    match (left, right) {
        (FilterScalar::Uuid(a), FilterScalar::Uuid(b)) => Some(a.cmp(b)),
        (FilterScalar::Timestamp(a), FilterScalar::Timestamp(b)) => Some(a.cmp(b)),
        (FilterScalar::Text(a), FilterScalar::Text(b)) => Some(a.cmp(b)),
        _ => None,
    }
}

fn filter_column_name(column: FilterColumn) -> &'static str {
    match column {
        FilterColumn::EventId => "event_id",
        FilterColumn::OccurredAt => "occurred_at",
        FilterColumn::ReceivedAt => "received_at",
        FilterColumn::EventType => "event_type",
        FilterColumn::CustomerId => "customer_id",
        FilterColumn::MessageId => "message_id",
        FilterColumn::AnonymousId => "anonymous_id",
        FilterColumn::Source => "source",
        FilterColumn::Properties => "properties",
    }
}

fn filter_column_for_name(name: &str) -> Option<FilterColumn> {
    match name {
        "event_id" => Some(FilterColumn::EventId),
        "occurred_at" => Some(FilterColumn::OccurredAt),
        "received_at" => Some(FilterColumn::ReceivedAt),
        "event_type" => Some(FilterColumn::EventType),
        "customer_id" => Some(FilterColumn::CustomerId),
        "message_id" => Some(FilterColumn::MessageId),
        "anonymous_id" => Some(FilterColumn::AnonymousId),
        "source" => Some(FilterColumn::Source),
        "properties" => Some(FilterColumn::Properties),
        _ => None,
    }
}

fn filter_column_expr(column: FilterColumn) -> &'static str {
    match column {
        FilterColumn::EventId => "e.event_id",
        FilterColumn::OccurredAt => "e.occurred_at",
        FilterColumn::ReceivedAt => "e.received_at",
        FilterColumn::EventType => "e.type COLLATE \"C\"",
        FilterColumn::CustomerId => "e.user_id COLLATE \"C\"",
        FilterColumn::MessageId => "e.message_id COLLATE \"C\"",
        FilterColumn::AnonymousId => "e.anonymous_id COLLATE \"C\"",
        FilterColumn::Source => "e.source COLLATE \"C\"",
        FilterColumn::Properties => "e.properties",
    }
}

fn column_is_nullable(column: FilterColumn) -> bool {
    matches!(
        column,
        FilterColumn::CustomerId | FilterColumn::MessageId | FilterColumn::AnonymousId
    )
}

struct MergeResult {
    events: Vec<RawEvent>,
    log_ids: HashSet<Uuid>,
    block_ids: HashSet<Uuid>,
}

#[derive(Debug, Clone, Copy)]
struct SealedInterval {
    window_start: DateTime<Utc>,
    cutoff: DateTime<Utc>,
}

struct ScanControl {
    cancellation: CancellationToken,
    timeout: Option<Duration>,
    started: Instant,
}

impl ScanControl {
    fn new(options: &HybridReaderOptions) -> Self {
        Self {
            cancellation: options.cancellation.clone(),
            timeout: options.timeout,
            started: Instant::now(),
        }
    }

    fn check(&self) -> Result<(), HybridError> {
        if self.cancellation.is_cancelled() {
            return Err(cancelled_error());
        }
        if let Some(timeout) = self.timeout {
            if self.started.elapsed() >= timeout {
                return Err(timeout_error());
            }
        }
        Ok(())
    }
}

struct TopK {
    map: BTreeMap<(DateTime<Utc>, Uuid), RawEvent>,
    bytes: usize,
    capacity: usize,
    max_bytes: usize,
    seen: HashSet<Uuid>,
    eligible_ids: HashSet<Uuid>,
}

impl TopK {
    fn new(capacity: usize, max_bytes: usize) -> Self {
        Self {
            map: BTreeMap::new(),
            bytes: 0,
            capacity,
            max_bytes,
            seen: HashSet::new(),
            eligible_ids: HashSet::new(),
        }
    }

    fn is_full(&self) -> bool {
        self.map.len() >= self.capacity
    }

    fn worst_key(&self) -> Option<(DateTime<Utc>, Uuid)> {
        self.map.last_key_value().map(|(key, _)| *key)
    }

    fn mark_seen(&mut self, event_id: Uuid) -> Result<(), HybridError> {
        if !self.seen.insert(event_id) {
            return Err(duplicate_source_row());
        }
        Ok(())
    }

    fn admit_eligible(&mut self, event_id: Uuid) {
        self.eligible_ids.insert(event_id);
    }

    fn insert(&mut self, raw: RawEvent) -> Result<(), HybridError> {
        let key = (raw.occurred_at, raw.event_id);
        let added = raw.retained_bytes();
        if let Some(existing) = self.map.insert(key, raw) {
            self.bytes = self.bytes.saturating_sub(existing.retained_bytes());
        }
        self.bytes = self.bytes.saturating_add(added);
        if self.map.len() > self.capacity {
            if let Some((_, evicted)) = self.map.pop_last() {
                self.bytes = self.bytes.saturating_sub(evicted.retained_bytes());
            }
        }
        if self.bytes > self.max_bytes {
            return Err(result_too_large());
        }
        Ok(())
    }

    fn into_merge_parts(self) -> (Vec<RawEvent>, HashSet<Uuid>) {
        (self.map.into_values().collect(), self.eligible_ids)
    }
}

struct ScanContext<'a> {
    compiled: &'a CompiledQuery,
    plan: &'a ProjectionPlan,
    capacity: usize,
    max_rows_per_source: u64,
    max_result_bytes: usize,
    early_stop: bool,
    sealed: Option<SealedInterval>,
}

impl HybridEventReader {
    async fn run_scan(
        &self,
        query: &EventQuery,
        trace: &mut ScanTrace,
    ) -> Result<Vec<ProjectedEvent>, HybridError> {
        self.options.validate()?;
        let control = ScanControl::new(&self.options);
        control.check()?;
        validate_query(query)?;
        let plan = ProjectionPlan::new(query, self.options.tombstone_filter.is_some());
        let result = self.collect(query, &plan, &control, trace).await?;
        let effective_limit = query.limit.unwrap_or(DEFAULT_SCAN_LIMIT);
        let unique = result.events.len() as u64;
        let limit_applied = unique > effective_limit;
        let events: Vec<ProjectedEvent> = result
            .events
            .into_iter()
            .take(effective_limit as usize)
            .map(|raw| plan.project(&raw))
            .collect();
        trace.results_returned = events.len() as u64;
        trace.limit_applied = limit_applied;
        Ok(events)
    }

    async fn run_count_estimate(
        &self,
        query: &EventQuery,
        trace: &mut ScanTrace,
    ) -> Result<CountEstimate, HybridError> {
        self.options.validate()?;
        let control = ScanControl::new(&self.options);
        control.check()?;
        validate_query(query)?;
        let plan = ProjectionPlan::new(query, self.options.tombstone_filter.is_some());
        let result = self.collect(query, &plan, &control, trace).await?;
        let effective_limit = query.limit.unwrap_or(DEFAULT_SCAN_LIMIT);
        let unique = result.events.len() as u64;
        let estimated_rows = unique.min(effective_limit);
        let capped = unique > effective_limit;
        let mut log_rows_counted = 0_u64;
        let mut block_rows_counted = 0_u64;
        let mut overlap_rows_counted = 0_u64;
        for event in result.events.iter().take(estimated_rows as usize) {
            let in_log = result.log_ids.contains(&event.event_id);
            let in_block = result.block_ids.contains(&event.event_id);
            if in_log {
                log_rows_counted += 1;
            }
            if in_block {
                block_rows_counted += 1;
            }
            if in_log && in_block {
                overlap_rows_counted += 1;
            }
        }
        trace.results_returned = estimated_rows;
        trace.limit_applied = capped;
        Ok(CountEstimate {
            estimated_rows,
            capped,
            exact: !capped,
            log_rows_counted,
            block_rows_counted,
            overlap_rows_counted,
            trace: trace.clone(),
        })
    }

    async fn collect(
        &self,
        query: &EventQuery,
        plan: &ProjectionPlan,
        control: &ScanControl,
        trace: &mut ScanTrace,
    ) -> Result<MergeResult, HybridError> {
        let compiled = CompiledQuery::from_query(query)?;
        control.check()?;
        let mut tx = self.pool.begin().await.map_err(HybridError::from)?;
        control.check()?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx)
            .await
            .map_err(HybridError::from)?;
        control.check()?;
        let repo = PgBlockRepo::new(self.pool.clone());
        let snapshot = query
            .snapshot
            .clone()
            .unwrap_or_else(|| ReadSnapshot::latest(DEFAULT_SCOPE));
        let manifest = resolve_manifest(&repo, &mut tx, &snapshot).await?;
        control.check()?;
        let sealed = manifest.as_ref().and_then(|epoch| {
            (epoch.cutoff > epoch.window_start).then_some(SealedInterval {
                window_start: epoch.window_start,
                cutoff: epoch.cutoff,
            })
        });
        let manifest_epoch = manifest.as_ref().map(|epoch| epoch.epoch);
        let visible_blocks = if self.options.log_only {
            if let Some(sealed) = &sealed {
                let overlaps = match &compiled.time_range {
                    Some(range) => {
                        range.start_micros < sealed.cutoff.timestamp_micros()
                            && range.end_micros > sealed.window_start.timestamp_micros()
                    }
                    None => true,
                };
                if overlaps {
                    return Err(HybridError::validation(
                        "hybrid.log_only_sealed_coverage",
                        "log-only scan overlaps manifest sealed coverage",
                    ));
                }
            }
            Vec::new()
        } else {
            repo.visible_blocks_in(&mut *tx, &snapshot)
                .await
                .map_err(HybridError::from)?
        };
        control.check()?;
        trace.manifest_epoch = manifest_epoch;
        trace.visible_blocks = visible_blocks.len();
        let effective_limit = query.limit.unwrap_or(DEFAULT_SCAN_LIMIT);
        let capacity = usize::try_from(effective_limit + 1).map_err(|_| {
            HybridError::validation("hybrid.invalid_limit", "limit is out of range")
        })?;
        let context = ScanContext {
            compiled: &compiled,
            plan,
            capacity,
            max_rows_per_source: self.options.max_scanned_rows_per_source,
            max_result_bytes: self.options.max_result_bytes,
            early_stop: self.options.early_stop,
            sealed,
        };
        let read_options = self.options.block_read_options();
        let (block_topk, block_owners) = if self.options.log_only {
            (
                TopK::new(context.capacity, context.max_result_bytes),
                HashMap::new(),
            )
        } else {
            self.scan_blocks(
                &repo,
                &mut tx,
                &context,
                &read_options,
                control,
                &visible_blocks,
                trace,
            )
            .await?
        };
        control.check()?;
        let log_topk = self.scan_log(&mut tx, &context, control, trace).await?;
        control.check()?;
        reconcile_overlaps(
            &mut tx,
            &repo,
            &context,
            &read_options,
            control,
            &block_owners,
            &block_topk,
            &log_topk,
            trace,
        )
        .await?;
        control.check()?;
        tx.commit().await.map_err(HybridError::from)?;
        merge_topks(
            block_topk,
            log_topk,
            context.capacity,
            context.max_result_bytes,
        )
    }

    async fn scan_blocks(
        &self,
        repo: &PgBlockRepo,
        conn: &mut PgConnection,
        context: &ScanContext<'_>,
        read_options: &BlockReadOptions,
        control: &ScanControl,
        visible_blocks: &[BlockMeta],
        trace: &mut ScanTrace,
    ) -> Result<(TopK, HashMap<Uuid, Uuid>), HybridError> {
        let mut topk = TopK::new(context.capacity, context.max_result_bytes);
        let mut block_owners: HashMap<Uuid, Uuid> = HashMap::new();
        let predicate = build_block_predicate(context.compiled)?;
        for meta in visible_blocks {
            control.check()?;
            if let Some(range) = &context.compiled.time_range {
                let window_start = meta.window_start.timestamp_micros();
                let window_end = meta.window_end.timestamp_micros();
                if window_end <= range.start_micros || window_start >= range.end_micros {
                    trace.pruned_blocks += 1;
                    continue;
                }
            }
            let stats = parse_block_stats(meta)?;
            validate_block_stats(meta, &stats)?;
            let compressed = u64::try_from(meta.compressed_bytes)
                .map_err(|_| corrupt_metadata("stored block compressed bytes are negative"))?;
            let uncompressed = u64::try_from(meta.uncompressed_bytes)
                .map_err(|_| corrupt_metadata("stored block uncompressed bytes are negative"))?;
            if compressed > read_options.max_compressed_bytes as u64
                || uncompressed > read_options.max_uncompressed_bytes as u64
            {
                return Err(block_limit_exceeded());
            }
            let record = repo
                .load_block_in(&mut *conn, meta.block_id)
                .await
                .map_err(HybridError::from)?;
            control.check()?;
            let footer = BlockCodecV1
                .inspect_with_options(&record.data, read_options)
                .map_err(map_codec_error)?;
            if footer.row_count != stats.row_count {
                return Err(row_count_mismatch());
            }
            if footer.uncompressed_bytes != uncompressed {
                return Err(corrupt_metadata(
                    "stored block size mismatches block footer",
                ));
            }
            if footer.stats != stats {
                return Err(stats_mismatch());
            }
            if block_pruned_by_stats(&footer.stats, context.compiled)? {
                trace.pruned_blocks += 1;
                continue;
            }
            if trace.scanned_blocks == 0 {
                trace.block_projected_columns = context
                    .plan
                    .loaded_names
                    .iter()
                    .map(|name| (*name).to_string())
                    .collect();
                if let Some(predicate) = &predicate {
                    trace.block_predicate_column = Some(predicate.column.clone());
                }
            }
            trace.scanned_blocks += 1;
            let stream = BlockCodecV1
                .read_with_options(
                    &record.data,
                    &context.plan.loaded_projection,
                    predicate.as_ref(),
                    read_options,
                )
                .map_err(map_codec_error)?;
            if stream.total_row_groups() != stats.row_groups.len() {
                return Err(row_count_mismatch());
            }
            trace.block_row_groups_total += stream.total_row_groups();
            trace.block_row_groups_selected += stream.selected_row_groups().len();
            trace.block_row_groups_pruned += stream.pruned_row_groups();
            let expected_rows = expected_selected_rows(stream.selected_row_groups(), &stats)?;
            let mut decoded_rows: u64 = 0;
            let mut scanned_rows: u64 = 0;
            let mut early_stopped = false;
            'batches: for batch in stream {
                control.check()?;
                let batch = batch.map_err(map_codec_error)?;
                let projected = ProjectedBlockRows::new(&batch).map_err(map_codec_error)?;
                for index in 0..projected.len() {
                    control.check()?;
                    let Some(key) = projected.key(index).map_err(map_codec_error)? else {
                        return Err(corrupt_block("block row missing event_id or occurred_at"));
                    };
                    let sort_key = (key.occurred_at, Uuid::from_bytes(key.event_id));
                    if context.early_stop
                        && topk.is_full()
                        && topk.worst_key().is_some_and(|worst| sort_key > worst)
                    {
                        early_stopped = true;
                        break 'batches;
                    }
                    trace.block_rows_scanned += 1;
                    scanned_rows += 1;
                    if scanned_rows > context.max_rows_per_source {
                        return Err(scan_limit_exceeded());
                    }
                    decoded_rows += 1;
                    let row = projected.get(index).map_err(map_codec_error)?;
                    let raw = raw_from_block_row(row, context.plan)?;
                    topk.mark_seen(raw.event_id)?;
                    if !context.compiled.matches(&raw) {
                        continue;
                    }
                    if let Some(filter) = &self.options.tombstone_filter {
                        let erased = filter.is_erased(raw.event_id, raw.customer_id.as_deref());
                        control.check()?;
                        if erased {
                            trace.tombstones_filtered += 1;
                            continue;
                        }
                    }
                    topk.admit_eligible(raw.event_id);
                    block_owners.insert(raw.event_id, meta.block_id);
                    topk.insert(raw)?;
                }
            }
            if !early_stopped && decoded_rows != expected_rows {
                return Err(row_count_mismatch());
            }
        }
        Ok((topk, block_owners))
    }

    async fn scan_log(
        &self,
        conn: &mut PgConnection,
        context: &ScanContext<'_>,
        control: &ScanControl,
        trace: &mut ScanTrace,
    ) -> Result<TopK, HybridError> {
        let mut topk = TopK::new(context.capacity, context.max_result_bytes);
        let mut cursor: Option<(DateTime<Utc>, Uuid)> = None;
        loop {
            control.check()?;
            let rows = query_log_chunk(
                conn,
                context.compiled,
                context.plan,
                cursor,
                context.sealed,
            )
            .await?;
            control.check()?;
            let fetched = rows.len();
            let mut last_key: Option<(DateTime<Utc>, Uuid)> = None;
            let mut early_stopped = false;
            for row in &rows {
                control.check()?;
                let raw = raw_from_pg_row(row, context.plan)?;
                let key = (raw.occurred_at, raw.event_id);
                last_key = Some(key);
                if context.early_stop
                    && topk.is_full()
                    && topk.worst_key().is_some_and(|worst| key > worst)
                {
                    early_stopped = true;
                    break;
                }
                trace.log_rows_scanned += 1;
                if trace.log_rows_scanned > context.max_rows_per_source {
                    return Err(scan_limit_exceeded());
                }
                topk.mark_seen(raw.event_id)?;
                if !context.compiled.matches(&raw) {
                    continue;
                }
                if let Some(filter) = &self.options.tombstone_filter {
                    let erased = filter.is_erased(raw.event_id, raw.customer_id.as_deref());
                    control.check()?;
                    if erased {
                        trace.tombstones_filtered += 1;
                        continue;
                    }
                }
                topk.admit_eligible(raw.event_id);
                topk.insert(raw)?;
            }
            if early_stopped || fetched < LOG_FETCH_CHUNK {
                break;
            }
            cursor = last_key;
            if cursor.is_none() {
                break;
            }
        }
        Ok(topk)
    }
}

async fn resolve_manifest(
    repo: &PgBlockRepo,
    conn: &mut PgConnection,
    snapshot: &ReadSnapshot,
) -> Result<Option<ManifestEpoch>, HybridError> {
    let manifest = repo
        .manifest_epoch_in(&mut *conn, &snapshot.scope, snapshot.pinned_epoch)
        .await
        .map_err(HybridError::from)?;
    if let Some(pinned) = snapshot.pinned_epoch {
        match &manifest {
            Some(epoch) if epoch.epoch == pinned => {}
            _ => {
                return Err(HybridError::validation(
                    "hybrid.snapshot_not_found",
                    "pinned manifest epoch was not found",
                ));
            }
        }
    }
    Ok(manifest)
}

fn parse_block_stats(meta: &BlockMeta) -> Result<BlockStats, HybridError> {
    serde_json::from_value::<BlockStats>(meta.stats.clone())
        .map_err(|_| corrupt_metadata("stored block stats are malformed"))
}

fn validate_column_stats(
    column: FilterColumn,
    stats: &open_engage_formats::ColumnStats,
    rows: u64,
) -> Result<(), HybridError> {
    if stats.null_count > rows {
        return Err(corrupt_metadata("column null count exceeds row count"));
    }
    let has_bounds = match (&stats.min, &stats.max) {
        (Some(min), Some(max)) => {
            let min_scalar = parse_stat_scalar(column, min)?;
            let max_scalar = parse_stat_scalar(column, max)?;
            if matches!(
                scalar_cmp(&min_scalar, &max_scalar),
                Some(Ordering::Greater)
            ) {
                return Err(corrupt_metadata("column statistics bounds are inverted"));
            }
            true
        }
        (None, None) => false,
        _ => return Err(corrupt_metadata("incomplete column statistics bounds")),
    };
    if !column_is_nullable(column) && stats.null_count > 0 {
        return Err(corrupt_metadata("non-nullable column has null values"));
    }
    let expect_bounds = stats.null_count < rows;
    if has_bounds != expect_bounds {
        return Err(corrupt_metadata(
            "column statistics bounds do not match null counts",
        ));
    }
    Ok(())
}

fn validate_block_stats(meta: &BlockMeta, stats: &BlockStats) -> Result<(), HybridError> {
    let meta_rows = u64::try_from(meta.row_count)
        .map_err(|_| corrupt_metadata("stored block row count is negative"))?;
    if meta_rows != stats.row_count {
        return Err(row_count_mismatch());
    }
    let mut sum: u64 = 0;
    let mut null_sums: BTreeMap<&'static str, u64> = BTreeMap::new();
    for group in &stats.row_groups {
        sum = sum
            .checked_add(group.row_count)
            .ok_or_else(|| corrupt_metadata("block stats row count overflow"))?;
        for name in CANONICAL_COLUMNS {
            let column = filter_column_for_name(name)
                .ok_or_else(|| corrupt_metadata("unknown canonical column"))?;
            let column_stats = group
                .columns
                .get(name)
                .ok_or_else(|| corrupt_metadata("missing row-group column statistics"))?;
            validate_column_stats(column, column_stats, group.row_count)?;
            let entry = null_sums.entry(name).or_insert(0);
            *entry = entry
                .checked_add(column_stats.null_count)
                .ok_or_else(|| corrupt_metadata("block stats null count overflow"))?;
        }
    }
    if sum != stats.row_count {
        return Err(row_count_mismatch());
    }
    for name in CANONICAL_COLUMNS {
        let column = filter_column_for_name(name)
            .ok_or_else(|| corrupt_metadata("unknown canonical column"))?;
        let column_stats = stats
            .columns
            .get(name)
            .ok_or_else(|| corrupt_metadata("missing column statistics"))?;
        validate_column_stats(column, column_stats, stats.row_count)?;
        if null_sums.get(name).copied().unwrap_or(0) != column_stats.null_count {
            return Err(corrupt_metadata(
                "column null counts do not match row groups",
            ));
        }
    }
    Ok(())
}

fn parse_stat_scalar(column: FilterColumn, value: &Value) -> Result<FilterScalar, HybridError> {
    match column {
        FilterColumn::EventId => {
            let text = value
                .as_str()
                .ok_or_else(|| corrupt_metadata("invalid event_id statistics"))?;
            let bytes =
                hex::decode(text).map_err(|_| corrupt_metadata("invalid event_id statistics"))?;
            let array: [u8; 16] = bytes
                .try_into()
                .map_err(|_| corrupt_metadata("invalid event_id statistics"))?;
            Ok(FilterScalar::Uuid(Uuid::from_bytes(array)))
        }
        FilterColumn::OccurredAt | FilterColumn::ReceivedAt => {
            let micros = value
                .as_i64()
                .ok_or_else(|| corrupt_metadata("invalid timestamp statistics"))?;
            Ok(FilterScalar::Timestamp(micros))
        }
        FilterColumn::EventType
        | FilterColumn::CustomerId
        | FilterColumn::MessageId
        | FilterColumn::AnonymousId
        | FilterColumn::Source
        | FilterColumn::Properties => {
            let text = value
                .as_str()
                .ok_or_else(|| corrupt_metadata("invalid text statistics"))?;
            Ok(FilterScalar::Text(text.to_string()))
        }
    }
}

fn stat_bounds(
    column: FilterColumn,
    column_stats: &open_engage_formats::ColumnStats,
) -> Result<Option<(FilterScalar, FilterScalar)>, HybridError> {
    match (&column_stats.min, &column_stats.max) {
        (None, None) => Ok(None),
        (Some(min), Some(max)) => Ok(Some((
            parse_stat_scalar(column, min)?,
            parse_stat_scalar(column, max)?,
        ))),
        _ => Err(corrupt_metadata("incomplete column statistics bounds")),
    }
}

fn block_pruned_by_stats(
    stats: &BlockStats,
    compiled: &CompiledQuery,
) -> Result<bool, HybridError> {
    if let Some(range) = &compiled.time_range {
        if range.end_micros <= range.start_micros {
            return Ok(true);
        }
    }
    for constraint in compiled.stat_constraints() {
        match constraint {
            StatConstraint::Bound {
                column,
                lower,
                lower_exclusive,
                upper,
                upper_exclusive,
            } => {
                let Some(column_stats) = stats.columns.get(filter_column_name(column)) else {
                    return Err(corrupt_metadata("missing column statistics"));
                };
                let Some((block_min, block_max)) = stat_bounds(column, column_stats)? else {
                    return Ok(true);
                };
                if let Some(lower) = &lower {
                    let pruned = match scalar_cmp(&block_max, lower) {
                        Some(Ordering::Less) => true,
                        Some(Ordering::Equal) if lower_exclusive => true,
                        _ => false,
                    };
                    if pruned {
                        return Ok(true);
                    }
                }
                if let Some(upper) = &upper {
                    let pruned = match scalar_cmp(&block_min, upper) {
                        Some(Ordering::Greater) => true,
                        Some(Ordering::Equal) if upper_exclusive => true,
                        _ => false,
                    };
                    if pruned {
                        return Ok(true);
                    }
                }
            }
            StatConstraint::OneOf { column, values } => {
                let Some(column_stats) = stats.columns.get(filter_column_name(column)) else {
                    return Err(corrupt_metadata("missing column statistics"));
                };
                let Some((block_min, block_max)) = stat_bounds(column, column_stats)? else {
                    return Ok(true);
                };
                let any_in_range = values.iter().any(|value| {
                    !matches!(scalar_cmp(value, &block_min), Some(Ordering::Less))
                        && !matches!(scalar_cmp(value, &block_max), Some(Ordering::Greater))
                });
                if !any_in_range {
                    return Ok(true);
                }
            }
        }
    }
    Ok(false)
}

fn build_block_predicate(compiled: &CompiledQuery) -> Result<Option<BlockPredicate>, HybridError> {
    if let Some(range) = &compiled.time_range {
        if range.end_micros > range.start_micros {
            return Ok(Some(BlockPredicate {
                column: "occurred_at".to_string(),
                min: Some(json!(range.start_micros)),
                max: Some(json!(range.end_micros - 1)),
            }));
        }
    }
    if let Some(filter) = &compiled.filter {
        if let Some(predicate) = first_scalar_predicate(filter) {
            return Ok(Some(predicate));
        }
    }
    if let Some(customer_id) = &compiled.customer_id {
        return Ok(Some(BlockPredicate::eq("customer_id", json!(customer_id))));
    }
    if compiled.event_types.len() == 1 {
        return Ok(Some(BlockPredicate::eq(
            "event_type",
            json!(&compiled.event_types[0]),
        )));
    }
    Ok(None)
}

fn first_scalar_predicate(filter: &CompiledFilter) -> Option<BlockPredicate> {
    match filter {
        CompiledFilter::PropertiesEq(_) => None,
        CompiledFilter::Eq { column, scalar } => Some(BlockPredicate::eq(
            filter_column_name(*column),
            scalar_to_stat_json(scalar),
        )),
        CompiledFilter::Range {
            column,
            lower,
            upper,
        } => {
            if lower.is_none() && upper.is_none() {
                return None;
            }
            Some(BlockPredicate {
                column: filter_column_name(*column).to_string(),
                min: lower.as_ref().map(scalar_to_stat_json),
                max: upper.as_ref().map(scalar_to_stat_json),
            })
        }
        CompiledFilter::And(terms) => terms.iter().find_map(first_scalar_predicate),
    }
}

fn scalar_to_stat_json(scalar: &FilterScalar) -> Value {
    match scalar {
        FilterScalar::Uuid(value) => json!(hex::encode(value.as_bytes())),
        FilterScalar::Timestamp(micros) => json!(micros),
        FilterScalar::Text(text) => json!(text),
    }
}

fn expected_selected_rows(selected: &[usize], stats: &BlockStats) -> Result<u64, HybridError> {
    let mut expected: u64 = 0;
    for index in selected {
        let group = stats
            .row_groups
            .get(*index)
            .ok_or_else(row_count_mismatch)?;
        expected = expected
            .checked_add(group.row_count)
            .ok_or_else(|| corrupt_metadata("block stats row count overflow"))?;
    }
    Ok(expected)
}

fn push_log_select(qb: &mut QueryBuilder<Postgres>, plan: &ProjectionPlan) {
    qb.push("SELECT ");
    let mut first = true;
    for name in &plan.loaded_names {
        if !first {
            qb.push(", ");
        }
        first = false;
        match *name {
            "event_id" => qb.push("e.event_id"),
            "occurred_at" => qb.push("e.occurred_at"),
            "received_at" => qb.push("e.received_at"),
            "event_type" => qb.push("e.type AS event_type"),
            "customer_id" => qb.push("e.user_id AS customer_id"),
            "message_id" => qb.push("e.message_id"),
            "anonymous_id" => qb.push("e.anonymous_id"),
            "source" => qb.push("e.source"),
            "properties" => qb.push("e.properties"),
            _ => qb.push("NULL"),
        };
    }
    qb.push(" FROM events.events e WHERE TRUE");
}

async fn query_log_chunk(
    conn: &mut PgConnection,
    compiled: &CompiledQuery,
    plan: &ProjectionPlan,
    cursor: Option<(DateTime<Utc>, Uuid)>,
    sealed: Option<SealedInterval>,
) -> Result<Vec<PgRow>, HybridError> {
    let mut qb = QueryBuilder::<Postgres>::new("");
    push_log_select(&mut qb, plan);
    compiled.push_sql_constraints(&mut qb)?;
    if let Some(sealed) = sealed {
        qb.push(" AND (e.occurred_at < ");
        qb.push_bind(sealed.window_start);
        qb.push(" OR e.occurred_at >= ");
        qb.push_bind(sealed.cutoff);
        qb.push(")");
    }
    if let Some((occurred_at, event_id)) = cursor {
        qb.push(" AND (e.occurred_at, e.event_id) > (");
        qb.push_bind(occurred_at);
        qb.push(", ");
        qb.push_bind(event_id);
        qb.push(")");
    }
    qb.push(" ORDER BY e.occurred_at, e.event_id LIMIT ");
    qb.push_bind(LOG_FETCH_CHUNK_I64);
    qb.build()
        .fetch_all(&mut *conn)
        .await
        .map_err(HybridError::from)
}

async fn query_log_by_ids(
    conn: &mut PgConnection,
    plan: &ProjectionPlan,
    ids: &[Uuid],
    sealed: Option<SealedInterval>,
) -> Result<Vec<PgRow>, HybridError> {
    let mut qb = QueryBuilder::<Postgres>::new("");
    push_log_select(&mut qb, plan);
    qb.push(" AND e.event_id = ANY(");
    qb.push_bind(ids.to_vec());
    qb.push(")");
    if let Some(sealed) = sealed {
        qb.push(" AND (e.occurred_at < ");
        qb.push_bind(sealed.window_start);
        qb.push(" OR e.occurred_at >= ");
        qb.push_bind(sealed.cutoff);
        qb.push(")");
    }
    qb.push(" ORDER BY e.occurred_at, e.event_id");
    qb.build()
        .fetch_all(&mut *conn)
        .await
        .map_err(HybridError::from)
}

fn raw_from_pg_row(row: &PgRow, plan: &ProjectionPlan) -> Result<RawEvent, HybridError> {
    let event_id = row
        .try_get::<Uuid, _>("event_id")
        .map_err(HybridError::from)?;
    let occurred_at = row
        .try_get::<DateTime<Utc>, _>("occurred_at")
        .map_err(HybridError::from)?;
    let received_at = if plan.loaded.get("received_at") {
        Some(
            row.try_get::<DateTime<Utc>, _>("received_at")
                .map_err(HybridError::from)?,
        )
    } else {
        None
    };
    let event_type = if plan.loaded.get("event_type") {
        Some(
            row.try_get::<String, _>("event_type")
                .map_err(HybridError::from)?,
        )
    } else {
        None
    };
    let customer_id = if plan.loaded.get("customer_id") {
        Some(
            row.try_get::<String, _>("customer_id")
                .map_err(HybridError::from)?,
        )
    } else {
        None
    };
    let message_id = if plan.loaded.get("message_id") {
        row.try_get::<Option<String>, _>("message_id")
            .map_err(HybridError::from)?
    } else {
        None
    };
    let anonymous_id = if plan.loaded.get("anonymous_id") {
        row.try_get::<Option<String>, _>("anonymous_id")
            .map_err(HybridError::from)?
    } else {
        None
    };
    let source = if plan.loaded.get("source") {
        Some(
            row.try_get::<String, _>("source")
                .map_err(HybridError::from)?,
        )
    } else {
        None
    };
    let properties = if plan.loaded.get("properties") {
        let sqlx::types::Json(value) = row
            .try_get::<sqlx::types::Json<Value>, _>("properties")
            .map_err(HybridError::from)?;
        Some(value)
    } else {
        None
    };
    Ok(RawEvent {
        event_id,
        occurred_at,
        received_at,
        event_type,
        customer_id,
        message_id,
        anonymous_id,
        source,
        properties,
    })
}

fn raw_from_block_row(
    row: DecodedBlockRow,
    plan: &ProjectionPlan,
) -> Result<RawEvent, HybridError> {
    let DecodedBlockRow {
        event_id,
        occurred_at,
        received_at,
        event_type,
        customer_id,
        message_id,
        anonymous_id,
        source,
        properties,
    } = row;
    let event_id = event_id.ok_or_else(|| corrupt_block("block row missing event_id"))?;
    let occurred_at = occurred_at.ok_or_else(|| corrupt_block("block row missing occurred_at"))?;
    let received_at = if plan.loaded.get("received_at") {
        Some(received_at.ok_or_else(|| corrupt_block("block row missing received_at"))?)
    } else {
        None
    };
    let event_type = if plan.loaded.get("event_type") {
        Some(event_type.ok_or_else(|| corrupt_block("block row missing event_type"))?)
    } else {
        None
    };
    let customer_id = if plan.loaded.get("customer_id") {
        customer_id
    } else {
        None
    };
    let message_id = if plan.loaded.get("message_id") {
        message_id
    } else {
        None
    };
    let anonymous_id = if plan.loaded.get("anonymous_id") {
        anonymous_id
    } else {
        None
    };
    let source = if plan.loaded.get("source") {
        Some(source.ok_or_else(|| corrupt_block("block row missing source"))?)
    } else {
        None
    };
    let properties = if plan.loaded.get("properties") {
        Some(properties.ok_or_else(|| corrupt_block("block row missing properties"))?)
    } else {
        None
    };
    Ok(RawEvent {
        event_id: Uuid::from_bytes(event_id),
        occurred_at,
        received_at,
        event_type,
        customer_id,
        message_id,
        anonymous_id,
        source,
        properties,
    })
}

fn merge_topks(
    block_topk: TopK,
    log_topk: TopK,
    capacity: usize,
    max_result_bytes: usize,
) -> Result<MergeResult, HybridError> {
    let (block_events, block_ids) = block_topk.into_merge_parts();
    let (log_events, log_ids) = log_topk.into_merge_parts();
    let mut merged: HashMap<Uuid, RawEvent> = HashMap::new();
    for raw in log_events {
        merged.insert(raw.event_id, raw);
    }
    for raw in block_events {
        merged.insert(raw.event_id, raw);
    }
    let mut events: Vec<RawEvent> = merged.into_values().collect();
    events.sort_by_key(|event| (event.occurred_at, event.event_id));
    events.truncate(capacity);
    let mut bytes: usize = 0;
    for event in &events {
        bytes = bytes.saturating_add(event.retained_bytes());
    }
    if bytes > max_result_bytes {
        return Err(result_too_large());
    }
    Ok(MergeResult {
        events,
        log_ids,
        block_ids,
    })
}

async fn reconcile_overlaps(
    conn: &mut PgConnection,
    repo: &PgBlockRepo,
    context: &ScanContext<'_>,
    read_options: &BlockReadOptions,
    control: &ScanControl,
    block_owners: &HashMap<Uuid, Uuid>,
    block_topk: &TopK,
    log_topk: &TopK,
    trace: &mut ScanTrace,
) -> Result<(), HybridError> {
    let mut overlap: Vec<Uuid> = block_topk
        .eligible_ids
        .iter()
        .copied()
        .filter(|id| log_topk.eligible_ids.contains(id))
        .collect();
    overlap.sort_unstable();
    trace.duplicates_deduped = overlap.len() as u64;
    if overlap.is_empty() {
        return Ok(());
    }
    let mut by_block: BTreeMap<Uuid, Vec<Uuid>> = BTreeMap::new();
    for id in overlap {
        let owner = block_owners
            .get(&id)
            .copied()
            .ok_or_else(reconciliation_mismatch)?;
        by_block.entry(owner).or_default().push(id);
    }
    let reconcile_plan = ProjectionPlan::new(&EventQuery::default(), false);
    let projection = ColumnProjection::columns(CANONICAL_COLUMNS);
    for (block_id, ids) in by_block {
        control.check()?;
        let mut log_rows: HashMap<Uuid, RawEvent> = HashMap::new();
        for chunk in ids.chunks(RECONCILE_FETCH_CHUNK) {
            control.check()?;
            let rows =
                query_log_by_ids(conn, &reconcile_plan, chunk, context.sealed).await?;
            control.check()?;
            for row in &rows {
                let raw = raw_from_pg_row(row, &reconcile_plan)?;
                if log_rows.insert(raw.event_id, raw).is_some() {
                    return Err(duplicate_source_row());
                }
            }
        }
        let record = repo
            .load_block_in(&mut *conn, block_id)
            .await
            .map_err(HybridError::from)?;
        control.check()?;
        let stream = BlockCodecV1
            .read_with_options(&record.data, &projection, None, read_options)
            .map_err(map_codec_error)?;
        let mut block_rows: HashMap<Uuid, RawEvent> = HashMap::new();
        let mut scanned: u64 = 0;
        for batch in stream {
            control.check()?;
            let batch = batch.map_err(map_codec_error)?;
            let projected = ProjectedBlockRows::new(&batch).map_err(map_codec_error)?;
            for index in 0..projected.len() {
                control.check()?;
                scanned += 1;
                if scanned > context.max_rows_per_source {
                    return Err(scan_limit_exceeded());
                }
                let row = projected.get(index).map_err(map_codec_error)?;
                let raw = raw_from_block_row(row, &reconcile_plan)?;
                if block_rows.insert(raw.event_id, raw).is_some() {
                    return Err(duplicate_source_row());
                }
            }
        }
        for id in ids {
            let log_raw = log_rows.get(&id).ok_or_else(reconciliation_mismatch)?;
            let block_raw = block_rows.get(&id).ok_or_else(reconciliation_mismatch)?;
            reconcile_full(block_raw, log_raw)?;
        }
    }
    Ok(())
}

fn reconcile_full(block: &RawEvent, log: &RawEvent) -> Result<(), HybridError> {
    if block.event_id != log.event_id
        || block.occurred_at.timestamp_micros() != log.occurred_at.timestamp_micros()
        || !timestamps_equal(block.received_at, log.received_at)
        || block.event_type != log.event_type
        || block.customer_id != log.customer_id
        || block.message_id != log.message_id
        || block.anonymous_id != log.anonymous_id
        || block.source != log.source
        || !properties_equal(block.properties.as_ref(), log.properties.as_ref())
    {
        return Err(reconciliation_mismatch());
    }
    Ok(())
}

fn timestamps_equal(left: Option<DateTime<Utc>>, right: Option<DateTime<Utc>>) -> bool {
    match (left, right) {
        (Some(a), Some(b)) => a.timestamp_micros() == b.timestamp_micros(),
        (None, None) => true,
        _ => false,
    }
}

fn properties_equal(left: Option<&Value>, right: Option<&Value>) -> bool {
    match (left, right) {
        (Some(a), Some(b)) => match (canonicalize(a), canonicalize(b)) {
            (Ok(canonical_a), Ok(canonical_b)) => canonical_a.as_str() == canonical_b.as_str(),
            _ => false,
        },
        (None, None) => true,
        _ => false,
    }
}
