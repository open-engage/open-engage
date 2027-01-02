//! ANA-002 declarative projections and rollups (ADR-009).
//!
//! Definitions are versioned data; materialization is asynchronous via the
//! durable runtime outbox, idempotent per bucket and rebuildable from the
//! hybrid log/blocks reader. Derived projection rows are never consulted for
//! consent, eligibility or authorization decisions.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sqlx::postgres::{PgConnection, PgPool, PgRow};
use sqlx::{Postgres, QueryBuilder, Row};
use uuid::Uuid;

use open_engage_domain::{canonicalize, EventType};
pub use open_engage_formats::CancellationToken;
use open_engage_formats::{ColumnProjection, PromotedType, PROMOTED_EVENT_TYPE_ANY};

use crate::durable::{Failure, Outbox, RuntimeConfig, RuntimeError, MAX_BATCH_SIZE, MAX_LEASE_TTL};
use crate::hybrid::{
    self, EventQuery, FilterExpr, HybridError, HybridEventReader, HybridReaderOptions,
    ProjectedEvent,
};
use crate::ingestion::EVENT_INGESTED_TOPIC;

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// Typed projection failure with stable problem codes and explicit
/// retryability. Raw database messages and PII never appear in details.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ProjectionError {
    #[error("projection validation failed ({code}): {detail}")]
    Validation { code: &'static str, detail: String },
    #[error("projection not found ({code})")]
    NotFound { code: &'static str },
    #[error("projection conflict ({code})")]
    Conflict { code: &'static str },
    #[error("projection resource exhausted ({code}): {detail}")]
    ResourceExhausted { code: &'static str, detail: String },
    #[error("projection stale ({code})")]
    Stale { code: &'static str },
    #[error("projection cancelled ({code})")]
    Cancelled { code: &'static str },
    #[error("projection source error ({code}): {detail}")]
    Source { code: &'static str, detail: String },
    #[error("projection database failure ({code})")]
    Database {
        code: &'static str,
        sqlstate: Option<String>,
        constraint: Option<String>,
        retryable: bool,
    },
    #[error("projection runtime failure ({code})")]
    Runtime { code: &'static str, retryable: bool },
}

impl ProjectionError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Validation { code, .. }
            | Self::NotFound { code }
            | Self::Conflict { code }
            | Self::ResourceExhausted { code, .. }
            | Self::Stale { code }
            | Self::Cancelled { code }
            | Self::Source { code, .. }
            | Self::Database { code, .. }
            | Self::Runtime { code, .. } => code,
        }
    }

    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Database { retryable, .. } | Self::Runtime { retryable, .. } => *retryable,
            _ => false,
        }
    }
}

fn invalid(code: &'static str, detail: impl Into<String>) -> ProjectionError {
    ProjectionError::Validation {
        code,
        detail: detail.into(),
    }
}

fn corrupt_definition() -> ProjectionError {
    ProjectionError::Source {
        code: "projection.corrupt_definition",
        detail: "stored projection definition is invalid".to_string(),
    }
}

fn corrupt_state() -> ProjectionError {
    ProjectionError::Source {
        code: "projection.corrupt_state",
        detail: "stored projection state is invalid".to_string(),
    }
}

fn corrupt_bucket() -> ProjectionError {
    ProjectionError::Source {
        code: "projection.corrupt_bucket",
        detail: "stored projection bucket is invalid".to_string(),
    }
}

fn not_found() -> ProjectionError {
    ProjectionError::NotFound {
        code: "projection.not_found",
    }
}

fn state_not_found() -> ProjectionError {
    ProjectionError::NotFound {
        code: "projection.state_not_found",
    }
}

fn bucket_time_error() -> ProjectionError {
    invalid(
        "projection.invalid_bucket_time",
        "bucket timestamp is out of range",
    )
}

fn count_overflow() -> ProjectionError {
    ProjectionError::ResourceExhausted {
        code: "projection.count_overflow",
        detail: "projection count exceeded the supported range".to_string(),
    }
}

impl From<sqlx::Error> for ProjectionError {
    fn from(error: sqlx::Error) -> Self {
        match error {
            sqlx::Error::Database(db_error) => {
                let sqlstate = db_error.code().map(|code| code.into_owned());
                let constraint = db_error.constraint().map(str::to_string);
                if constraint.is_some() {
                    return Self::Database {
                        code: "projection.constraint_violation",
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
                        code: "projection.database_retryable",
                        sqlstate,
                        constraint,
                        retryable: true,
                    };
                }
                Self::Database {
                    code: "projection.database_error",
                    sqlstate,
                    constraint,
                    retryable: false,
                }
            }
            sqlx::Error::PoolTimedOut
            | sqlx::Error::PoolClosed
            | sqlx::Error::Io(_)
            | sqlx::Error::WorkerCrashed => Self::Database {
                code: "projection.database_unavailable",
                sqlstate: None,
                constraint: None,
                retryable: true,
            },
            _ => Self::Database {
                code: "projection.database_error",
                sqlstate: None,
                constraint: None,
                retryable: false,
            },
        }
    }
}

impl From<RuntimeError> for ProjectionError {
    fn from(error: RuntimeError) -> Self {
        Self::Runtime {
            code: error.code(),
            retryable: error.retryable(),
        }
    }
}

impl From<HybridError> for ProjectionError {
    fn from(error: HybridError) -> Self {
        match error {
            HybridError::Validation { code, detail } => match code {
                "hybrid.scan_limit_exceeded"
                | "hybrid.block_limit_exceeded"
                | "hybrid.result_too_large" => Self::ResourceExhausted {
                    code: "projection.scan_limit_exceeded",
                    detail,
                },
                _ => Self::Validation { code, detail },
            },
            HybridError::Corrupt { code, detail } => Self::Source {
                code: "projection.source_corrupt",
                detail: format!("{code}: {detail}"),
            },
            HybridError::Reconciliation { code } => Self::Source {
                code: "projection.source_reconciliation",
                detail: code.to_string(),
            },
            HybridError::Cancelled { code } => Self::Cancelled { code },
            HybridError::Database {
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

// ---------------------------------------------------------------------------
// Declarative definition model (pure)
// ---------------------------------------------------------------------------

pub const MAX_DEFINITION_BYTES: usize = 65_536;
pub const MAX_SOURCE_TYPES: usize = 64;
pub const MAX_GROUP_KEYS: usize = 16;
pub const MAX_MEASURES: usize = 32;
pub const MAX_PROPERTY_PATH_DEPTH: usize = 8;
pub const MAX_PROPERTY_SEGMENT_CHARS: usize = 128;
pub const MAX_PROPERTY_PATH_CHARS: usize = 512;
pub const MIN_FRESHNESS_SLO_SECS: i64 = 1;
pub const MAX_FRESHNESS_SLO_SECS: i64 = 604_800;
pub const DEFAULT_FRESHNESS_SLO_SECS: i64 = 300;

fn default_freshness_slo_secs() -> i64 {
    DEFAULT_FRESHNESS_SLO_SECS
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectionDef {
    pub source: ProjectionSource,
    pub bucket: Bucket,
    #[serde(default)]
    pub group_keys: Vec<GroupKey>,
    pub measures: Vec<Measure>,
    #[serde(default)]
    pub live_tail: bool,
    #[serde(default = "default_freshness_slo_secs")]
    pub freshness_slo_secs: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ProjectionSource {
    Events {
        #[serde(default)]
        types: Vec<String>,
        #[serde(default)]
        filter: Option<ProjectionFilter>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum ProjectionFilter {
    Eq {
        column: String,
        value: Value,
    },
    Range {
        column: String,
        #[serde(default)]
        min: Option<Value>,
        #[serde(default)]
        max: Option<Value>,
    },
    And {
        terms: Vec<ProjectionFilter>,
    },
}

impl ProjectionFilter {
    pub fn to_filter_expr(&self) -> FilterExpr {
        match self {
            Self::Eq { column, value } => FilterExpr::Eq {
                column: column.clone(),
                value: value.clone(),
            },
            Self::Range { column, min, max } => FilterExpr::Range {
                column: column.clone(),
                min: min.clone(),
                max: max.clone(),
            },
            Self::And { terms } => {
                FilterExpr::And(terms.iter().map(Self::to_filter_expr).collect())
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Bucket {
    Hour,
    Day,
    Week,
    None,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventColumn {
    EventType,
    Source,
    CustomerId,
    MessageId,
    AnonymousId,
}

impl EventColumn {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::EventType => "event_type",
            Self::Source => "source",
            Self::CustomerId => "customer_id",
            Self::MessageId => "message_id",
            Self::AnonymousId => "anonymous_id",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum GroupKey {
    EventColumn { column: EventColumn },
    PromotedProperty { name: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum FieldRef {
    EventColumn { column: EventColumn },
    Property { path: String },
    PromotedProperty { name: String },
}

impl FieldRef {
    pub fn key(&self) -> String {
        match self {
            Self::EventColumn { column } => format!("column.{}", column.as_str()),
            Self::Property { path } => format!("property.{path}"),
            Self::PromotedProperty { name } => format!("promoted.{name}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Measure {
    Count,
    Sum { field: FieldRef },
    Min { field: FieldRef },
    Max { field: FieldRef },
    Avg { field: FieldRef },
    CountDistinct { field: FieldRef },
}

impl Measure {
    pub fn key(&self) -> String {
        match self {
            Self::Count => "count".to_string(),
            Self::Sum { field } => format!("sum:{}", field.key()),
            Self::Min { field } => format!("min:{}", field.key()),
            Self::Max { field } => format!("max:{}", field.key()),
            Self::Avg { field } => format!("avg:{}", field.key()),
            Self::CountDistinct { field } => format!("count_distinct:{}", field.key()),
        }
    }

    fn field(&self) -> Option<&FieldRef> {
        match self {
            Self::Count => None,
            Self::Sum { field }
            | Self::Min { field }
            | Self::Max { field }
            | Self::Avg { field }
            | Self::CountDistinct { field } => Some(field),
        }
    }
}

/// Validate a projection name (1..=128 chars, no NUL).
pub fn validate_name(name: &str) -> Result<(), ProjectionError> {
    if name.is_empty() || name.chars().count() > 128 || name.contains('\0') {
        return Err(invalid(
            "projection.invalid_name",
            "projection name must be 1..=128 characters without NUL",
        ));
    }
    Ok(())
}

fn validate_property_path(path: &str) -> Result<(), ProjectionError> {
    if path.is_empty() || path.chars().count() > MAX_PROPERTY_PATH_CHARS || path.contains('\0') {
        return Err(invalid(
            "projection.invalid_definition",
            "property path is empty or too long",
        ));
    }
    let segments: Vec<&str> = path.split('.').collect();
    if segments.is_empty() || segments.len() > MAX_PROPERTY_PATH_DEPTH {
        return Err(invalid(
            "projection.invalid_definition",
            "property path nesting is out of range",
        ));
    }
    if segments
        .iter()
        .any(|segment| segment.is_empty() || segment.chars().count() > MAX_PROPERTY_SEGMENT_CHARS)
    {
        return Err(invalid(
            "projection.invalid_definition",
            "property path segment is invalid",
        ));
    }
    Ok(())
}

fn validate_promoted_name(name: &str) -> Result<(), ProjectionError> {
    open_engage_formats::promoted::validate_promoted_column_name(name).map_err(|_| {
        invalid(
            "projection.invalid_definition",
            "invalid promoted property name",
        )
    })
}

fn validate_field(field: &FieldRef) -> Result<(), ProjectionError> {
    match field {
        FieldRef::EventColumn { .. } => Ok(()),
        FieldRef::Property { path } => validate_property_path(path),
        FieldRef::PromotedProperty { name } => validate_promoted_name(name),
    }
}

/// Validate a declarative projection definition against stable bounds.
pub fn validate_definition(def: &ProjectionDef) -> Result<(), ProjectionError> {
    let serialized = serde_json::to_vec(def).map_err(|_| {
        invalid(
            "projection.invalid_definition",
            "projection definition is not serializable",
        )
    })?;
    if serialized.len() > MAX_DEFINITION_BYTES {
        return Err(invalid(
            "projection.definition_too_large",
            format!("projection definition exceeds {MAX_DEFINITION_BYTES} bytes"),
        ));
    }
    if !(MIN_FRESHNESS_SLO_SECS..=MAX_FRESHNESS_SLO_SECS).contains(&def.freshness_slo_secs) {
        return Err(invalid(
            "projection.invalid_freshness_slo",
            format!(
                "freshness_slo_secs must be between {MIN_FRESHNESS_SLO_SECS} and {MAX_FRESHNESS_SLO_SECS}"
            ),
        ));
    }
    let ProjectionSource::Events { types, filter } = &def.source;
    if types.len() > MAX_SOURCE_TYPES {
        return Err(invalid(
            "projection.invalid_definition",
            format!("source types may not exceed {MAX_SOURCE_TYPES}"),
        ));
    }
    let mut seen_types = HashSet::with_capacity(types.len());
    for event_type in types {
        EventType::try_new(event_type.clone()).map_err(|_| {
            invalid(
                "projection.invalid_definition",
                "source event type is invalid",
            )
        })?;
        if !seen_types.insert(event_type.as_str()) {
            return Err(invalid(
                "projection.invalid_definition",
                "source event types must be unique",
            ));
        }
    }
    if let Some(filter) = filter {
        hybrid::validate_filter(&filter.to_filter_expr(), 0)?;
    }
    if def.group_keys.len() > MAX_GROUP_KEYS {
        return Err(invalid(
            "projection.invalid_definition",
            format!("group_keys may not exceed {MAX_GROUP_KEYS}"),
        ));
    }
    let mut seen_groups = HashSet::with_capacity(def.group_keys.len());
    for group_key in &def.group_keys {
        if let GroupKey::PromotedProperty { name } = group_key {
            validate_promoted_name(name)?;
        }
        if !seen_groups.insert(group_key) {
            return Err(invalid(
                "projection.invalid_definition",
                "group_keys must be unique",
            ));
        }
    }
    if def.measures.is_empty() || def.measures.len() > MAX_MEASURES {
        return Err(invalid(
            "projection.invalid_definition",
            format!("measures must contain 1..={MAX_MEASURES} entries"),
        ));
    }
    let mut seen_measures = HashSet::with_capacity(def.measures.len());
    for measure in &def.measures {
        if let Some(field) = measure.field() {
            validate_field(field)?;
        }
        if !seen_measures.insert(measure.key()) {
            return Err(invalid(
                "projection.invalid_definition",
                "measures must be unique",
            ));
        }
    }
    if matches!(def.bucket, Bucket::None) && def.live_tail {
        return Err(invalid(
            "projection.invalid_definition",
            "live_tail requires a timed bucket",
        ));
    }
    Ok(())
}

fn definition_json(def: &ProjectionDef) -> Result<Value, ProjectionError> {
    serde_json::to_value(def).map_err(|_| {
        invalid(
            "projection.invalid_definition",
            "projection definition is not serializable",
        )
    })
}

fn parse_stored_definition(value: Value) -> Result<ProjectionDef, ProjectionError> {
    let def: ProjectionDef = serde_json::from_value(value).map_err(|_| corrupt_definition())?;
    validate_definition(&def).map_err(|_| corrupt_definition())?;
    Ok(def)
}

// ---------------------------------------------------------------------------
// Bucket math and pure computation
// ---------------------------------------------------------------------------

const MICROS_PER_SECOND: i64 = 1_000_000;
const MICROS_PER_HOUR: i64 = 3_600 * MICROS_PER_SECOND;
const MICROS_PER_DAY: i64 = 24 * MICROS_PER_HOUR;
const MICROS_PER_WEEK: i64 = 7 * MICROS_PER_DAY;
const WEEK_OFFSET_MICROS: i64 = 3 * MICROS_PER_DAY;
const EPOCH_MICROS: i64 = 0;

fn span_micros(bucket: Bucket) -> Option<i64> {
    match bucket {
        Bucket::Hour => Some(MICROS_PER_HOUR),
        Bucket::Day => Some(MICROS_PER_DAY),
        Bucket::Week => Some(MICROS_PER_WEEK),
        Bucket::None => None,
    }
}

fn align_down(value: i64, span: i64) -> Result<i64, ProjectionError> {
    value
        .div_euclid(span)
        .checked_mul(span)
        .ok_or_else(bucket_time_error)
}

fn floor_bucket_micros(bucket: Bucket, micros: i64) -> Result<i64, ProjectionError> {
    match bucket {
        Bucket::None => Ok(EPOCH_MICROS),
        Bucket::Hour => align_down(micros, MICROS_PER_HOUR),
        Bucket::Day => align_down(micros, MICROS_PER_DAY),
        Bucket::Week => {
            let shifted = micros
                .checked_add(WEEK_OFFSET_MICROS)
                .ok_or_else(bucket_time_error)?;
            let aligned = align_down(shifted, MICROS_PER_WEEK)?;
            aligned
                .checked_sub(WEEK_OFFSET_MICROS)
                .ok_or_else(bucket_time_error)
        }
    }
}

fn from_micros(micros: i64) -> Result<DateTime<Utc>, ProjectionError> {
    DateTime::<Utc>::from_timestamp_micros(micros).ok_or_else(bucket_time_error)
}

fn epoch_datetime() -> Result<DateTime<Utc>, ProjectionError> {
    from_micros(EPOCH_MICROS)
}

fn floor_bucket(bucket: Bucket, time: DateTime<Utc>) -> Result<DateTime<Utc>, ProjectionError> {
    from_micros(floor_bucket_micros(bucket, time.timestamp_micros())?)
}

fn ceil_bucket(bucket: Bucket, time: DateTime<Utc>) -> Result<DateTime<Utc>, ProjectionError> {
    let Some(span) = span_micros(bucket) else {
        return epoch_datetime();
    };
    let micros = time.timestamp_micros();
    let floor = floor_bucket_micros(bucket, micros)?;
    let aligned = if micros == floor {
        floor
    } else {
        floor.checked_add(span).ok_or_else(bucket_time_error)?
    };
    from_micros(aligned)
}

type BucketRange = (DateTime<Utc>, DateTime<Utc>);

fn bucket_range(
    bucket: Bucket,
    start: DateTime<Utc>,
) -> Result<Option<BucketRange>, ProjectionError> {
    let Some(span) = span_micros(bucket) else {
        return Ok(None);
    };
    let end_micros = start
        .timestamp_micros()
        .checked_add(span)
        .ok_or_else(bucket_time_error)?;
    Ok(Some((start, from_micros(end_micros)?)))
}

#[derive(Debug, Clone, PartialEq)]
pub struct ComputedBucket {
    pub bucket_start: DateTime<Utc>,
    pub group_key: String,
    pub group_values: Vec<Value>,
    pub subject_key: Option<String>,
    pub measures: Map<String, Value>,
    pub source_rows: i64,
}

fn column_value(event: &ProjectedEvent, column: EventColumn) -> Value {
    let text = match column {
        EventColumn::EventType => event.event_type.as_deref(),
        EventColumn::Source => event.source.as_deref(),
        EventColumn::CustomerId => event.customer_id.as_deref(),
        EventColumn::MessageId => event.message_id.as_deref(),
        EventColumn::AnonymousId => event.anonymous_id.as_deref(),
    };
    text.map_or(Value::Null, |value| Value::String(value.to_string()))
}

fn property_value(properties: Option<&Value>, path: &str) -> Value {
    let Some(mut current) = properties else {
        return Value::Null;
    };
    for segment in path.split('.') {
        let Value::Object(map) = current else {
            return Value::Null;
        };
        let Some(next) = map.get(segment) else {
            return Value::Null;
        };
        current = next;
    }
    current.clone()
}

fn field_value(event: &ProjectedEvent, field: &FieldRef) -> Value {
    match field {
        FieldRef::EventColumn { column } => column_value(event, *column),
        FieldRef::Property { path } => property_value(event.properties.as_ref(), path),
        FieldRef::PromotedProperty { name } => {
            event.promoted.get(name).cloned().unwrap_or(Value::Null)
        }
    }
}

fn group_key_value(event: &ProjectedEvent, key: &GroupKey) -> Value {
    match key {
        GroupKey::EventColumn { column } => column_value(event, *column),
        GroupKey::PromotedProperty { name } => {
            event.promoted.get(name).cloned().unwrap_or(Value::Null)
        }
    }
}

fn numeric_value(value: &Value) -> Result<Option<f64>, ProjectionError> {
    match value {
        Value::Number(number) => match number.as_f64() {
            Some(value) if value.is_finite() => Ok(Some(value)),
            _ => Err(non_finite_measure()),
        },
        _ => Ok(None),
    }
}

fn non_finite_measure() -> ProjectionError {
    invalid(
        "projection.non_finite_measure",
        "projection measure produced a non-finite value",
    )
}

fn finite_number(value: f64) -> Result<Value, ProjectionError> {
    if !value.is_finite() {
        return Err(non_finite_measure());
    }
    serde_json::Number::from_f64(value)
        .map(Value::Number)
        .ok_or_else(non_finite_measure)
}

enum MeasureAcc {
    Count(i64),
    Sum { total: f64, observations: u64 },
    Min(Option<f64>),
    Max(Option<f64>),
    Avg { total: f64, observations: u64 },
    CountDistinct(HashSet<String>),
}

impl MeasureAcc {
    fn for_measure(measure: &Measure) -> Self {
        match measure {
            Measure::Count => Self::Count(0),
            Measure::Sum { .. } => Self::Sum {
                total: 0.0,
                observations: 0,
            },
            Measure::Min { .. } => Self::Min(None),
            Measure::Max { .. } => Self::Max(None),
            Measure::Avg { .. } => Self::Avg {
                total: 0.0,
                observations: 0,
            },
            Measure::CountDistinct { .. } => Self::CountDistinct(HashSet::new()),
        }
    }

    fn observe(
        &mut self,
        event: &ProjectedEvent,
        field: Option<&FieldRef>,
    ) -> Result<(), ProjectionError> {
        match self {
            Self::Count(count) => {
                *count = count.checked_add(1).ok_or_else(count_overflow)?;
                Ok(())
            }
            Self::Sum {
                total,
                observations,
            } => {
                let Some(field) = field else {
                    return Ok(());
                };
                let Some(value) = numeric_value(&field_value(event, field))? else {
                    return Ok(());
                };
                let next = *total + value;
                if !next.is_finite() {
                    return Err(non_finite_measure());
                }
                *total = next;
                *observations = observations.checked_add(1).ok_or_else(count_overflow)?;
                Ok(())
            }
            Self::Avg {
                total,
                observations,
            } => {
                let Some(field) = field else {
                    return Ok(());
                };
                let Some(value) = numeric_value(&field_value(event, field))? else {
                    return Ok(());
                };
                let next = *total + value;
                if !next.is_finite() {
                    return Err(non_finite_measure());
                }
                *total = next;
                *observations = observations.checked_add(1).ok_or_else(count_overflow)?;
                Ok(())
            }
            Self::Min(current) => {
                let Some(field) = field else {
                    return Ok(());
                };
                let Some(value) = numeric_value(&field_value(event, field))? else {
                    return Ok(());
                };
                *current = Some(match current {
                    Some(existing) if *existing <= value => *existing,
                    _ => value,
                });
                Ok(())
            }
            Self::Max(current) => {
                let Some(field) = field else {
                    return Ok(());
                };
                let Some(value) = numeric_value(&field_value(event, field))? else {
                    return Ok(());
                };
                *current = Some(match current {
                    Some(existing) if *existing >= value => *existing,
                    _ => value,
                });
                Ok(())
            }
            Self::CountDistinct(seen) => {
                let Some(field) = field else {
                    return Ok(());
                };
                let value = field_value(event, field);
                if value.is_null() {
                    return Ok(());
                }
                let canonical = canonicalize(&value).map_err(|_| {
                    invalid(
                        "projection.invalid_measure_value",
                        "measure value cannot be canonicalized",
                    )
                })?;
                seen.insert(canonical.as_str().to_string());
                Ok(())
            }
        }
    }

    fn finish(self) -> Result<Value, ProjectionError> {
        match self {
            Self::Count(count) => Ok(Value::from(count)),
            Self::Sum {
                total,
                observations,
            } => {
                if observations == 0 {
                    finite_number(0.0)
                } else {
                    finite_number(total)
                }
            }
            Self::Min(value) | Self::Max(value) => value.map_or(Ok(Value::Null), finite_number),
            Self::Avg {
                total,
                observations,
            } => {
                if observations == 0 {
                    Ok(Value::Null)
                } else {
                    finite_number(total / observations as f64)
                }
            }
            Self::CountDistinct(seen) => Ok(Value::from(seen.len() as u64)),
        }
    }
}

struct GroupAccumulator {
    group_values: Vec<Value>,
    subject_key: Option<String>,
    source_rows: i64,
    measures: Vec<MeasureAcc>,
}

/// Purely compute projection buckets from already-filtered events.
pub fn compute_buckets(
    def: &ProjectionDef,
    events: &[ProjectedEvent],
) -> Result<Vec<ComputedBucket>, ProjectionError> {
    let ProjectionSource::Events { types, .. } = &def.source;
    let allowed_types: Option<HashSet<&str>> = if types.is_empty() {
        None
    } else {
        Some(types.iter().map(String::as_str).collect())
    };
    let customer_key_index = def.group_keys.iter().position(|key| {
        matches!(
            key,
            GroupKey::EventColumn {
                column: EventColumn::CustomerId
            }
        )
    });
    let measure_keys: Vec<String> = def.measures.iter().map(Measure::key).collect();
    let mut groups: BTreeMap<(i64, String), GroupAccumulator> = BTreeMap::new();
    for event in events {
        if let Some(allowed) = &allowed_types {
            let Some(event_type) = event.event_type.as_deref() else {
                continue;
            };
            if !allowed.contains(event_type) {
                continue;
            }
        }
        let bucket_micros = floor_bucket_micros(def.bucket, event.occurred_at.timestamp_micros())?;
        let group_values: Vec<Value> = def
            .group_keys
            .iter()
            .map(|key| group_key_value(event, key))
            .collect();
        let (group_key, subject_key) = if def.group_keys.is_empty() {
            (String::new(), None)
        } else {
            let canonical = canonicalize(&Value::Array(group_values.clone())).map_err(|_| {
                invalid(
                    "projection.invalid_group_value",
                    "group values cannot be canonicalized",
                )
            })?;
            let subject = customer_key_index
                .and_then(|index| group_values.get(index))
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
                .map(str::to_string);
            (canonical.as_str().to_string(), subject)
        };
        let accumulator =
            groups
                .entry((bucket_micros, group_key))
                .or_insert_with(|| GroupAccumulator {
                    group_values,
                    subject_key,
                    source_rows: 0,
                    measures: def.measures.iter().map(MeasureAcc::for_measure).collect(),
                });
        accumulator.source_rows = accumulator
            .source_rows
            .checked_add(1)
            .ok_or_else(count_overflow)?;
        for (acc, measure) in accumulator.measures.iter_mut().zip(def.measures.iter()) {
            acc.observe(event, measure.field())?;
        }
    }
    let mut buckets = Vec::with_capacity(groups.len());
    for ((bucket_micros, group_key), accumulator) in groups {
        let mut measures = Map::new();
        for (key, acc) in measure_keys.iter().zip(accumulator.measures) {
            measures.insert(key.clone(), acc.finish()?);
        }
        buckets.push(ComputedBucket {
            bucket_start: from_micros(bucket_micros)?,
            group_key,
            group_values: accumulator.group_values,
            subject_key: accumulator.subject_key,
            measures,
            source_rows: accumulator.source_rows,
        });
    }
    Ok(buckets)
}

// ---------------------------------------------------------------------------
// Public metadata/query types
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectionDefStatus {
    Draft,
    Active,
    Paused,
    Retired,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectionStateStatus {
    Building,
    Ready,
    Stale,
    Failed,
    Rebuilding,
}

fn parse_def_status(raw: &str) -> Result<ProjectionDefStatus, ProjectionError> {
    match raw {
        "draft" => Ok(ProjectionDefStatus::Draft),
        "active" => Ok(ProjectionDefStatus::Active),
        "paused" => Ok(ProjectionDefStatus::Paused),
        "retired" => Ok(ProjectionDefStatus::Retired),
        _ => Err(corrupt_definition()),
    }
}

fn parse_state_status(raw: &str) -> Result<ProjectionStateStatus, ProjectionError> {
    match raw {
        "building" => Ok(ProjectionStateStatus::Building),
        "ready" => Ok(ProjectionStateStatus::Ready),
        "stale" => Ok(ProjectionStateStatus::Stale),
        "failed" => Ok(ProjectionStateStatus::Failed),
        "rebuilding" => Ok(ProjectionStateStatus::Rebuilding),
        _ => Err(corrupt_state()),
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ProjectionDefinition {
    pub projection_id: Uuid,
    pub name: String,
    pub version: i32,
    pub status: ProjectionDefStatus,
    pub definition: ProjectionDef,
    pub freshness_slo_secs: i64,
    pub retention_days: Option<i32>,
    pub rebuildable: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectionState {
    pub projection_id: Uuid,
    pub version: i32,
    pub watermark: Option<DateTime<Utc>>,
    pub live_watermark: Option<DateTime<Utc>>,
    pub watermark_floor: Option<DateTime<Utc>>,
    pub status: ProjectionStateStatus,
    pub last_error: Option<String>,
    pub last_run_at: Option<DateTime<Utc>>,
    pub rebuild_token: Option<Uuid>,
    pub rebuild_cursor: Option<DateTime<Utc>>,
    pub rebuild_upper: Option<DateTime<Utc>>,
    pub rebuild_started_at: Option<DateTime<Utc>>,
    pub rebuild_rows: i64,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectionFreshness {
    pub projection_id: Uuid,
    pub version: i32,
    pub status: ProjectionStateStatus,
    pub as_of: DateTime<Utc>,
    pub age_seconds: i64,
    pub stale: bool,
    pub fresh: bool,
    pub slo_seconds: i64,
    pub live_tail: bool,
    pub pending_events: i64,
    pub live_watermark: Option<DateTime<Utc>>,
    pub watermark: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ProjectionBucketRow {
    pub bucket_start: DateTime<Utc>,
    pub group_key: String,
    pub group_values: Vec<Value>,
    pub measures: Map<String, Value>,
    pub source_rows: i64,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectionQuery {
    pub name: String,
    pub version: Option<i32>,
    pub time_range: Option<(DateTime<Utc>, DateTime<Utc>)>,
    pub freshness_requirement_secs: Option<i64>,
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ProjectionQueryResult {
    pub projection_id: Uuid,
    pub name: String,
    pub version: i32,
    pub buckets: Vec<ProjectionBucketRow>,
    pub freshness: ProjectionFreshness,
    pub live_tail_merged: bool,
}

pub const DEFAULT_QUERY_LIMIT: u32 = 10_000;
pub const MAX_QUERY_LIMIT: u32 = 100_000;

// ---------------------------------------------------------------------------
// SQL row mapping and repository helpers
// ---------------------------------------------------------------------------

const DEFINITION_COLUMNS: &str = "projection_id, name, version, status, definition, \
    EXTRACT(EPOCH FROM freshness_slo)::bigint AS freshness_slo_secs, \
    retention_days, rebuildable, created_at, updated_at";

const STATE_COLUMNS: &str = "projection_id, version, watermark, live_watermark, \
    watermark_floor, status, last_error, last_run_at, rebuild_token, rebuild_cursor, \
    rebuild_upper, rebuild_started_at, rebuild_rows, updated_at";

fn definition_from_row(row: &PgRow) -> Result<ProjectionDefinition, ProjectionError> {
    let projection_id: Uuid = row.try_get("projection_id")?;
    let name: String = row.try_get("name")?;
    let version: i32 = row.try_get("version")?;
    let status_raw: String = row.try_get("status")?;
    let status = parse_def_status(&status_raw)?;
    let sqlx::types::Json(definition_value) =
        row.try_get::<sqlx::types::Json<Value>, _>("definition")?;
    let definition = parse_stored_definition(definition_value)?;
    let freshness_slo_secs: i64 = row.try_get("freshness_slo_secs")?;
    let retention_days: Option<i32> = row.try_get("retention_days")?;
    let rebuildable: bool = row.try_get("rebuildable")?;
    let created_at: DateTime<Utc> = row.try_get("created_at")?;
    let updated_at: DateTime<Utc> = row.try_get("updated_at")?;
    Ok(ProjectionDefinition {
        projection_id,
        name,
        version,
        status,
        definition,
        freshness_slo_secs,
        retention_days,
        rebuildable,
        created_at,
        updated_at,
    })
}

fn state_from_row(row: &PgRow) -> Result<ProjectionState, ProjectionError> {
    let projection_id: Uuid = row.try_get("projection_id")?;
    let version: i32 = row.try_get("version")?;
    let status_raw: String = row.try_get("status")?;
    let status = parse_state_status(&status_raw)?;
    Ok(ProjectionState {
        projection_id,
        version,
        watermark: row.try_get("watermark")?,
        live_watermark: row.try_get("live_watermark")?,
        watermark_floor: row.try_get("watermark_floor")?,
        status,
        last_error: row.try_get("last_error")?,
        last_run_at: row.try_get("last_run_at")?,
        rebuild_token: row.try_get("rebuild_token")?,
        rebuild_cursor: row.try_get("rebuild_cursor")?,
        rebuild_upper: row.try_get("rebuild_upper")?,
        rebuild_started_at: row.try_get("rebuild_started_at")?,
        rebuild_rows: row.try_get("rebuild_rows")?,
        updated_at: row.try_get("updated_at")?,
    })
}

fn bucket_row_from_row(row: &PgRow) -> Result<ProjectionBucketRow, ProjectionError> {
    let bucket_start: DateTime<Utc> = row.try_get("bucket_start")?;
    let group_key: String = row.try_get("group_key")?;
    let sqlx::types::Json(measures_value) =
        row.try_get::<sqlx::types::Json<Value>, _>("measures")?;
    let measures = match measures_value {
        Value::Object(map) => map,
        _ => return Err(corrupt_bucket()),
    };
    let group_values = parse_group_values(&group_key)?;
    let source_rows: i64 = row.try_get("source_rows")?;
    let updated_at: DateTime<Utc> = row.try_get("updated_at")?;
    Ok(ProjectionBucketRow {
        bucket_start,
        group_key,
        group_values,
        measures,
        source_rows,
        updated_at,
    })
}

fn parse_group_values(group_key: &str) -> Result<Vec<Value>, ProjectionError> {
    if group_key.is_empty() {
        return Ok(Vec::new());
    }
    let value: Value = serde_json::from_str(group_key).map_err(|_| corrupt_bucket())?;
    match value {
        Value::Array(items) => Ok(items),
        _ => Err(corrupt_bucket()),
    }
}

async fn xact_lock(conn: &mut PgConnection, key: &str) -> Result<(), ProjectionError> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(key)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

async fn lock_definition(
    conn: &mut PgConnection,
    projection_id: Uuid,
    version: i32,
) -> Result<ProjectionDefinition, ProjectionError> {
    let sql = format!(
        "SELECT {DEFINITION_COLUMNS} FROM analytics.projection_defs \
         WHERE projection_id = $1 AND version = $2 FOR UPDATE"
    );
    let row = sqlx::query(&sql)
        .bind(projection_id)
        .bind(version)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or_else(not_found)?;
    definition_from_row(&row)
}

fn lock_state_sql(for_update: bool) -> String {
    let suffix = if for_update { " FOR UPDATE" } else { "" };
    format!(
        "SELECT {STATE_COLUMNS} FROM analytics.projection_state \
         WHERE projection_id = $1 AND version = $2{suffix}"
    )
}

async fn lock_state(
    conn: &mut PgConnection,
    projection_id: Uuid,
    version: i32,
) -> Result<ProjectionState, ProjectionError> {
    let sql = lock_state_sql(true);
    let row = sqlx::query(&sql)
        .bind(projection_id)
        .bind(version)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or_else(state_not_found)?;
    state_from_row(&row)
}

async fn ensure_state_row(
    conn: &mut PgConnection,
    projection_id: Uuid,
    version: i32,
) -> Result<(), ProjectionError> {
    sqlx::query(
        "INSERT INTO analytics.projection_state \
         (projection_id, version, watermark_floor, status) \
         SELECT $1, $2, (SELECT MAX(watermark_floor) FROM analytics.projection_state), \
                'building' \
         ON CONFLICT (projection_id, version) DO NOTHING",
    )
    .bind(projection_id)
    .bind(version)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Load a projection definition by name. With no version, the active version
/// wins over newer inactive drafts; otherwise the newest version is returned.
pub async fn load_definition(
    pool: &PgPool,
    name: &str,
    version: Option<i32>,
) -> Result<ProjectionDefinition, ProjectionError> {
    validate_name(name)?;
    let sql = format!(
        "SELECT {DEFINITION_COLUMNS} FROM analytics.projection_defs \
         WHERE name = $1 AND ($2::integer IS NULL OR version = $2) \
         ORDER BY CASE WHEN status = 'active' THEN 0 ELSE 1 END, version DESC \
         LIMIT 1"
    );
    let row = sqlx::query(&sql)
        .bind(name)
        .bind(version)
        .fetch_optional(pool)
        .await?
        .ok_or_else(not_found)?;
    definition_from_row(&row)
}

pub async fn load_definition_by_id(
    pool: &PgPool,
    projection_id: Uuid,
    version: i32,
) -> Result<ProjectionDefinition, ProjectionError> {
    let sql = format!(
        "SELECT {DEFINITION_COLUMNS} FROM analytics.projection_defs \
         WHERE projection_id = $1 AND version = $2"
    );
    let row = sqlx::query(&sql)
        .bind(projection_id)
        .bind(version)
        .fetch_optional(pool)
        .await?
        .ok_or_else(not_found)?;
    definition_from_row(&row)
}

pub async fn load_state(
    pool: &PgPool,
    projection_id: Uuid,
    version: i32,
) -> Result<ProjectionState, ProjectionError> {
    let sql = lock_state_sql(false);
    let row = sqlx::query(&sql)
        .bind(projection_id)
        .bind(version)
        .fetch_optional(pool)
        .await?
        .ok_or_else(state_not_found)?;
    state_from_row(&row)
}

async fn retire_other_active(
    conn: &mut PgConnection,
    name: &str,
    projection_id: Uuid,
    version: i32,
) -> Result<(), ProjectionError> {
    sqlx::query(
        "UPDATE analytics.projection_defs SET status = 'retired', updated_at = now() \
         WHERE name = $1 AND status = 'active' \
           AND NOT (projection_id = $2 AND version = $3)",
    )
    .bind(name)
    .bind(projection_id)
    .bind(version)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Register an immutable `(name, version)` definition. Re-registering the
/// exact same definition is idempotent; changing an existing version conflicts.
pub async fn register_definition(
    pool: &PgPool,
    name: &str,
    version: i32,
    definition: &ProjectionDef,
    retention_days: Option<i32>,
    activate: bool,
) -> Result<ProjectionDefinition, ProjectionError> {
    validate_name(name)?;
    if version < 1 {
        return Err(invalid(
            "projection.invalid_version",
            "projection version must be at least 1",
        ));
    }
    if let Some(days) = retention_days {
        if days <= 0 {
            return Err(invalid(
                "projection.invalid_retention",
                "retention_days must be positive",
            ));
        }
    }
    validate_definition(definition)?;
    let definition_value = definition_json(definition)?;
    let mut tx = pool.begin().await?;
    xact_lock(&mut tx, &format!("projection-def:{name}")).await?;
    let existing_sql = format!(
        "SELECT {DEFINITION_COLUMNS} FROM analytics.projection_defs \
         WHERE name = $1 AND version = $2 FOR UPDATE"
    );
    let existing = sqlx::query(&existing_sql)
        .bind(name)
        .bind(version)
        .fetch_optional(&mut *tx)
        .await?;
    if let Some(row) = existing {
        let existing_def = definition_from_row(&row)?;
        if &existing_def.definition != definition || existing_def.retention_days != retention_days {
            return Err(ProjectionError::Conflict {
                code: "projection.immutable_definition",
            });
        }
        if activate && existing_def.status != ProjectionDefStatus::Active {
            retire_other_active(&mut tx, name, existing_def.projection_id, version).await?;
            sqlx::query(
                "UPDATE analytics.projection_defs SET status = 'active', updated_at = now() \
                 WHERE projection_id = $1 AND version = $2",
            )
            .bind(existing_def.projection_id)
            .bind(version)
            .execute(&mut *tx)
            .await?;
        }
        ensure_state_row(&mut tx, existing_def.projection_id, version).await?;
        let updated_sql = format!(
            "SELECT {DEFINITION_COLUMNS} FROM analytics.projection_defs \
             WHERE projection_id = $1 AND version = $2"
        );
        let updated_row = sqlx::query(&updated_sql)
            .bind(existing_def.projection_id)
            .bind(version)
            .fetch_one(&mut *tx)
            .await?;
        let definition_row = definition_from_row(&updated_row)?;
        tx.commit().await?;
        return Ok(definition_row);
    }
    let existing_id: Option<Uuid> = sqlx::query_scalar(
        "SELECT projection_id FROM analytics.projection_defs \
         WHERE name = $1 ORDER BY version DESC LIMIT 1",
    )
    .bind(name)
    .fetch_optional(&mut *tx)
    .await?;
    let projection_id = existing_id.unwrap_or_else(Uuid::now_v7);
    if activate {
        retire_other_active(&mut tx, name, projection_id, version).await?;
    }
    let status = if activate { "active" } else { "draft" };
    sqlx::query(
        "INSERT INTO analytics.projection_defs \
         (projection_id, name, version, status, definition, freshness_slo, \
          retention_days, rebuildable) \
         VALUES ($1, $2, $3, $4, $5, make_interval(secs => $6::bigint), $7, true)",
    )
    .bind(projection_id)
    .bind(name)
    .bind(version)
    .bind(status)
    .bind(sqlx::types::Json(definition_value))
    .bind(definition.freshness_slo_secs)
    .bind(retention_days)
    .execute(&mut *tx)
    .await?;
    ensure_state_row(&mut tx, projection_id, version).await?;
    let inserted_sql = format!(
        "SELECT {DEFINITION_COLUMNS} FROM analytics.projection_defs \
         WHERE projection_id = $1 AND version = $2"
    );
    let row = sqlx::query(&inserted_sql)
        .bind(projection_id)
        .bind(version)
        .fetch_one(&mut *tx)
        .await?;
    let definition_row = definition_from_row(&row)?;
    tx.commit().await?;
    Ok(definition_row)
}

// ---------------------------------------------------------------------------
// Freshness and queries
// ---------------------------------------------------------------------------

async fn freshness_snapshot(pool: &PgPool) -> Result<(DateTime<Utc>, i64), ProjectionError> {
    let row: (DateTime<Utc>, i64) = sqlx::query_as(
        "SELECT now(), ( \
             SELECT count(*) FROM ( \
                 SELECT 1 FROM ops.outbox \
                 WHERE topic = $1 AND status IN ('pending', 'claimed') \
                 LIMIT 1000 \
             ) pending \
         )",
    )
    .bind(EVENT_INGESTED_TOPIC)
    .fetch_one(pool)
    .await?;
    Ok(row)
}

fn build_freshness(
    definition: &ProjectionDefinition,
    state: &ProjectionState,
    now: DateTime<Utc>,
    pending_events: i64,
) -> ProjectionFreshness {
    let as_of = state.last_run_at.unwrap_or(state.updated_at);
    let age_seconds = (now - as_of).num_seconds().max(0);
    let slo_seconds = definition.freshness_slo_secs;
    let stale = state.status != ProjectionStateStatus::Ready
        || state.last_run_at.is_none()
        || age_seconds > slo_seconds
        || pending_events > 0;
    let status = if stale && state.status == ProjectionStateStatus::Ready {
        ProjectionStateStatus::Stale
    } else {
        state.status
    };
    ProjectionFreshness {
        projection_id: definition.projection_id,
        version: definition.version,
        status,
        as_of,
        age_seconds,
        stale,
        fresh: !stale,
        slo_seconds,
        live_tail: definition.definition.live_tail,
        pending_events,
        live_watermark: state.live_watermark,
        watermark: state.watermark,
        last_error: state.last_error.clone(),
    }
}

async fn freshness_for_definition(
    pool: &PgPool,
    definition: &ProjectionDefinition,
) -> Result<ProjectionFreshness, ProjectionError> {
    let state = load_state(pool, definition.projection_id, definition.version).await?;
    let (now, pending_events) = freshness_snapshot(pool).await?;
    Ok(build_freshness(definition, &state, now, pending_events))
}

pub async fn projection_freshness(
    pool: &PgPool,
    name: &str,
    version: Option<i32>,
) -> Result<ProjectionFreshness, ProjectionError> {
    let definition = load_definition(pool, name, version).await?;
    freshness_for_definition(pool, &definition).await
}

pub async fn projection_freshness_by_id(
    pool: &PgPool,
    projection_id: Uuid,
    version: i32,
) -> Result<ProjectionFreshness, ProjectionError> {
    let definition = load_definition_by_id(pool, projection_id, version).await?;
    freshness_for_definition(pool, &definition).await
}

async fn query_projection_with(
    pool: &PgPool,
    query: &ProjectionQuery,
    max_limit: u32,
    max_scan_rows: u64,
) -> Result<ProjectionQueryResult, ProjectionError> {
    validate_name(&query.name)?;
    let limit = query.limit.unwrap_or(DEFAULT_QUERY_LIMIT);
    if limit == 0 || limit > max_limit {
        return Err(invalid(
            "projection.invalid_limit",
            format!("limit must be between 1 and {max_limit}"),
        ));
    }
    if let Some((start, end)) = query.time_range {
        if end <= start {
            return Err(invalid(
                "projection.invalid_time_range",
                "time range end must be after start",
            ));
        }
    }
    if let Some(requirement) = query.freshness_requirement_secs {
        if requirement < 0 {
            return Err(invalid(
                "projection.invalid_freshness_requirement",
                "freshness requirement must be non-negative",
            ));
        }
    }
    let definition = load_definition(pool, &query.name, query.version).await?;
    let bucket = definition.definition.bucket;
    let bucket_none = matches!(bucket, Bucket::None);
    if bucket_none && query.time_range.is_some() {
        return Err(invalid(
            "projection.time_range_unsupported",
            "time_range is not supported for unbucketed projections",
        ));
    }
    let state = load_state(pool, definition.projection_id, definition.version).await?;
    let (now, pending_events) = freshness_snapshot(pool).await?;
    let mut freshness = build_freshness(&definition, &state, now, pending_events);
    let epoch = epoch_datetime()?;
    let query_start = query.time_range.map_or(epoch, |(start, _)| start);
    if state
        .watermark_floor
        .is_some_and(|watermark_floor| query_start < watermark_floor)
    {
        freshness.stale = true;
        freshness.fresh = false;
        if freshness.status == ProjectionStateStatus::Ready {
            freshness.status = ProjectionStateStatus::Stale;
        }
    }
    if let Some(requirement) = query.freshness_requirement_secs {
        if !freshness.fresh || freshness.age_seconds > requirement {
            return Err(ProjectionError::Stale {
                code: "projection.stale",
            });
        }
    }
    let live_tail = definition.definition.live_tail;
    let coverage = match (state.watermark, state.watermark_floor) {
        (Some(watermark), Some(watermark_floor)) => Some(watermark.max(watermark_floor)),
        (Some(value), None) | (None, Some(value)) => Some(value),
        (None, None) => None,
    };
    let tail_coverage = coverage.map_or(epoch, |value| value.min(now));
    let (tail_lower, tail_upper, live_tail_merged) = if bucket_none || !live_tail {
        (None, None, false)
    } else {
        let lower_query = match query.time_range {
            Some((start, _)) => floor_bucket(bucket, start)?,
            None => floor_bucket(bucket, epoch)?,
        };
        let lower_coverage = floor_bucket(bucket, tail_coverage)?;
        let lower = if lower_query > lower_coverage {
            lower_query
        } else {
            lower_coverage
        };
        let upper_time = match query.time_range {
            Some((_, end)) => end,
            None => now,
        };
        let upper = ceil_bucket(bucket, upper_time)?;
        (Some(lower), Some(upper), lower < upper)
    };
    let sql_limit = i64::from(limit) + 1;
    let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
        "SELECT bucket_start, group_key, measures, source_rows, updated_at \
         FROM analytics.projection_buckets WHERE projection_id = ",
    );
    qb.push_bind(definition.projection_id)
        .push(" AND version = ")
        .push_bind(definition.version);
    if !bucket_none {
        if let Some((start, _)) = query.time_range {
            let floor_start = floor_bucket(bucket, start)?;
            qb.push(" AND bucket_start >= ").push_bind(floor_start);
        }
        if let Some((_, end)) = query.time_range {
            qb.push(" AND bucket_start < ").push_bind(end);
        }
        if live_tail_merged {
            if let (Some(lower), Some(upper)) = (tail_lower, tail_upper) {
                qb.push(" AND NOT (bucket_start >= ")
                    .push_bind(lower)
                    .push(" AND bucket_start < ")
                    .push_bind(upper)
                    .push(")");
            }
        }
    }
    qb.push(" ORDER BY bucket_start, group_key LIMIT ")
        .push_bind(sql_limit);
    let rows = qb.build().fetch_all(pool).await?;
    let mut combined = Vec::with_capacity(rows.len());
    for row in rows {
        combined.push(bucket_row_from_row(&row)?);
    }
    if live_tail_merged {
        if let (Some(lower), Some(upper)) = (tail_lower, tail_upper) {
            let events = scan_events(
                pool,
                &definition.definition,
                Some((lower, upper)),
                None,
                max_scan_rows,
                CancellationToken::new(),
            )
            .await?;
            let computed = compute_buckets(&definition.definition, &events)?;
            let start_floor = match query.time_range {
                Some((start, _)) => Some(floor_bucket(bucket, start)?),
                None => None,
            };
            let end_bound = query.time_range.map(|(_, end)| end);
            for computed_bucket in computed {
                if computed_bucket.bucket_start < lower || computed_bucket.bucket_start >= upper {
                    continue;
                }
                if start_floor.is_some_and(|floor_start| computed_bucket.bucket_start < floor_start)
                {
                    continue;
                }
                if end_bound.is_some_and(|end| computed_bucket.bucket_start >= end) {
                    continue;
                }
                combined.push(ProjectionBucketRow {
                    bucket_start: computed_bucket.bucket_start,
                    group_key: computed_bucket.group_key,
                    group_values: computed_bucket.group_values,
                    measures: computed_bucket.measures,
                    source_rows: computed_bucket.source_rows,
                    updated_at: now,
                });
            }
        }
    }
    combined.sort_by(|left, right| {
        left.bucket_start
            .cmp(&right.bucket_start)
            .then_with(|| left.group_key.cmp(&right.group_key))
    });
    if combined.len() > limit as usize {
        return Err(ProjectionError::ResourceExhausted {
            code: "projection.query_limit_exceeded",
            detail: format!("projection query exceeds limit {limit}"),
        });
    }
    Ok(ProjectionQueryResult {
        projection_id: definition.projection_id,
        name: definition.name.clone(),
        version: definition.version,
        buckets: combined,
        freshness,
        live_tail_merged,
    })
}

/// Bounded projection query with materialized buckets plus live-tail merge.
pub async fn query_projection(
    pool: &PgPool,
    query: &ProjectionQuery,
) -> Result<ProjectionQueryResult, ProjectionError> {
    query_projection_with(pool, query, MAX_QUERY_LIMIT, hybrid::MAX_SCAN_LIMIT).await
}

// ---------------------------------------------------------------------------
// Hybrid scan and bucket materialization helpers
// ---------------------------------------------------------------------------

fn promoted_names(def: &ProjectionDef) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    for key in &def.group_keys {
        if let GroupKey::PromotedProperty { name } = key {
            names.insert(name.clone());
        }
    }
    for measure in &def.measures {
        if let Some(FieldRef::PromotedProperty { name }) = measure.field() {
            names.insert(name.clone());
        }
    }
    names
}

fn required_columns(def: &ProjectionDef) -> ColumnProjection {
    let mut columns: BTreeSet<&'static str> = BTreeSet::new();
    columns.insert("event_id");
    columns.insert("occurred_at");
    let ProjectionSource::Events { types, .. } = &def.source;
    if !types.is_empty() {
        columns.insert("event_type");
    }
    if !promoted_names(def).is_empty() {
        columns.insert("event_type");
        columns.insert("properties");
    }
    for key in &def.group_keys {
        if let GroupKey::EventColumn { column } = key {
            columns.insert(column.as_str());
        }
    }
    for measure in &def.measures {
        if let Some(field) = measure.field() {
            match field {
                FieldRef::EventColumn { column } => {
                    columns.insert(column.as_str());
                }
                FieldRef::Property { .. } => {
                    columns.insert("properties");
                }
                FieldRef::PromotedProperty { .. } => {}
            }
        }
    }
    ColumnProjection::columns(columns)
}

fn push_terms(expr: &FilterExpr, out: &mut Vec<FilterExpr>, fits: &mut bool) {
    match expr {
        FilterExpr::And(terms) if *fits && out.len() + terms.len() <= 64 => {
            out.extend(terms.iter().cloned());
        }
        _ if out.len() < 64 => out.push(expr.clone()),
        _ => *fits = false,
    }
}

fn combine_filters(base: Option<FilterExpr>, extra: Option<FilterExpr>) -> Option<FilterExpr> {
    match (base, extra) {
        (None, extra) => extra,
        (base, None) => base,
        (Some(base), Some(extra)) => {
            let mut terms = Vec::new();
            let mut fits = true;
            push_terms(&base, &mut terms, &mut fits);
            push_terms(&extra, &mut terms, &mut fits);
            if fits && terms.len() <= 64 {
                Some(FilterExpr::And(terms))
            } else {
                Some(FilterExpr::And(vec![base, extra]))
            }
        }
    }
}

struct PromotedExtractor {
    name: String,
    event_type: String,
    path: Vec<String>,
    data_type: PromotedType,
}

async fn load_promoted_extractors(
    pool: &PgPool,
    names: &BTreeSet<String>,
) -> Result<Vec<PromotedExtractor>, ProjectionError> {
    if names.is_empty() {
        return Ok(Vec::new());
    }
    let wanted: Vec<String> = names.iter().cloned().collect();
    let rows = sqlx::query(
        "SELECT column_name, event_type, property_path, data_type \
         FROM events.promoted_properties \
         WHERE active AND column_name = ANY($1::text[]) \
         ORDER BY position ASC, column_name ASC LIMIT 65",
    )
    .bind(&wanted)
    .fetch_all(pool)
    .await?;
    let mut extractors = Vec::with_capacity(rows.len());
    for row in rows {
        let name: String = row.try_get("column_name")?;
        let event_type: String = row.try_get("event_type")?;
        let path: Vec<String> = row.try_get("property_path")?;
        let data_type_raw: String = row.try_get("data_type")?;
        let data_type =
            PromotedType::from_db_name(&data_type_raw).ok_or_else(|| ProjectionError::Source {
                code: "projection.promoted_registry_corrupt",
                detail: "stored promoted property type is unsupported".to_string(),
            })?;
        extractors.push(PromotedExtractor {
            name,
            event_type,
            path,
            data_type,
        });
    }
    Ok(extractors)
}

fn lookup_promoted_json<'a>(value: &'a Value, path: &[String]) -> Option<&'a Value> {
    let mut current = value;
    for segment in path {
        let Value::Object(map) = current else {
            return None;
        };
        let next = map.get(segment)?;
        if next.is_null() {
            return None;
        }
        current = next;
    }
    Some(current)
}

fn promoted_value(found: Option<&Value>, data_type: PromotedType) -> Value {
    let Some(value) = found else {
        return Value::Null;
    };
    match data_type {
        PromotedType::Utf8 => value.as_str().map_or(Value::Null, Value::from),
        PromotedType::Int64 => value.as_i64().map_or(Value::Null, Value::from),
        PromotedType::Float64 => value
            .as_f64()
            .filter(|number| number.is_finite())
            .and_then(serde_json::Number::from_f64)
            .map_or(Value::Null, Value::Number),
        PromotedType::Bool => value.as_bool().map_or(Value::Null, Value::from),
        PromotedType::TimestampMicrosUtc => {
            let Some(text) = value.as_str() else {
                return Value::Null;
            };
            let Ok(parsed) = DateTime::parse_from_rfc3339(text) else {
                return Value::Null;
            };
            if !parsed.timestamp_subsec_nanos().is_multiple_of(1000) {
                return Value::Null;
            }
            Value::from(parsed.with_timezone(&Utc).timestamp_micros())
        }
    }
}

fn apply_promoted_values(events: &mut [ProjectedEvent], extractors: &[PromotedExtractor]) {
    for event in events {
        for extractor in extractors {
            let applicable = extractor.event_type == PROMOTED_EVENT_TYPE_ANY
                || event.event_type.as_deref() == Some(extractor.event_type.as_str());
            let found = if applicable {
                event
                    .properties
                    .as_ref()
                    .and_then(|properties| lookup_promoted_json(properties, &extractor.path))
            } else {
                None
            };
            event.promoted.insert(
                extractor.name.clone(),
                promoted_value(found, extractor.data_type),
            );
        }
    }
}

async fn scan_events(
    pool: &PgPool,
    def: &ProjectionDef,
    range: Option<(DateTime<Utc>, DateTime<Utc>)>,
    extra_filter: Option<FilterExpr>,
    max_scan_rows: u64,
    cancel: CancellationToken,
) -> Result<Vec<ProjectedEvent>, ProjectionError> {
    let ProjectionSource::Events { types, filter } = &def.source;
    let base_filter = filter.as_ref().map(ProjectionFilter::to_filter_expr);
    let combined = combine_filters(base_filter, extra_filter);
    if let Some(filter) = &combined {
        hybrid::validate_filter(filter, 0)?;
    }
    let query = EventQuery {
        time_range: range,
        customer_id: None,
        event_types: types.clone(),
        filter: combined,
        projection: required_columns(def),
        limit: Some(max_scan_rows),
        snapshot: None,
    };
    let options = HybridReaderOptions {
        max_scanned_rows_per_source: max_scan_rows,
        cancellation: cancel,
        ..HybridReaderOptions::default()
    };
    let reader = HybridEventReader::with_options(pool.clone(), options);
    let stream = reader.scan(query).await?;
    if stream.trace().limit_applied {
        return Err(ProjectionError::ResourceExhausted {
            code: "projection.scan_limit_exceeded",
            detail: format!("projection scan exceeded {max_scan_rows} rows"),
        });
    }
    let mut events = stream.into_events();
    let names = promoted_names(def);
    if !names.is_empty() {
        let extractors = load_promoted_extractors(pool, &names).await?;
        apply_promoted_values(&mut events, &extractors);
    }
    Ok(events)
}

async fn delete_bucket(
    conn: &mut PgConnection,
    projection_id: Uuid,
    version: i32,
    bucket_start: DateTime<Utc>,
) -> Result<(), ProjectionError> {
    sqlx::query(
        "DELETE FROM analytics.projection_buckets \
         WHERE projection_id = $1 AND version = $2 AND bucket_start = $3",
    )
    .bind(projection_id)
    .bind(version)
    .bind(bucket_start)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

async fn insert_buckets(
    conn: &mut PgConnection,
    projection_id: Uuid,
    version: i32,
    buckets: &[ComputedBucket],
) -> Result<(), ProjectionError> {
    for bucket in buckets {
        let measures = Value::Object(bucket.measures.clone());
        sqlx::query(
            "INSERT INTO analytics.projection_buckets \
             (projection_id, version, bucket_start, group_key, subject_key, \
              measures, source_rows, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, now()) \
             ON CONFLICT (projection_id, version, bucket_start, group_key) DO UPDATE \
             SET subject_key = EXCLUDED.subject_key, \
                 measures = EXCLUDED.measures, \
                 source_rows = EXCLUDED.source_rows, \
                 updated_at = now()",
        )
        .bind(projection_id)
        .bind(version)
        .bind(bucket.bucket_start)
        .bind(&bucket.group_key)
        .bind(bucket.subject_key.as_deref())
        .bind(sqlx::types::Json(measures))
        .bind(bucket.source_rows)
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Refresh/rebuild runner
// ---------------------------------------------------------------------------

pub const DEFAULT_BATCH_SIZE: usize = 100;
pub const DEFAULT_MAX_SCAN_ROWS: u64 = 100_000;
pub const DEFAULT_REBUILD_CHUNK_SECS: i64 = 86_400;
pub const MAX_REBUILD_CHUNK_SECS: i64 = 366 * 86_400;
pub const DEFAULT_LEASE_TTL_SECS: u64 = 60;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProjectionRunnerConfig {
    pub batch_size: usize,
    pub lease_ttl: Duration,
    pub max_scan_rows: u64,
    pub rebuild_chunk_secs: i64,
    pub max_query_limit: u32,
}

impl Default for ProjectionRunnerConfig {
    fn default() -> Self {
        Self {
            batch_size: DEFAULT_BATCH_SIZE,
            lease_ttl: Duration::from_secs(DEFAULT_LEASE_TTL_SECS),
            max_scan_rows: DEFAULT_MAX_SCAN_ROWS,
            rebuild_chunk_secs: DEFAULT_REBUILD_CHUNK_SECS,
            max_query_limit: DEFAULT_QUERY_LIMIT,
        }
    }
}

impl ProjectionRunnerConfig {
    pub fn validate(&self) -> Result<(), ProjectionError> {
        if self.batch_size == 0 || self.batch_size > MAX_BATCH_SIZE {
            return Err(invalid(
                "projection.invalid_batch_size",
                format!("batch_size must be between 1 and {MAX_BATCH_SIZE}"),
            ));
        }
        if self.lease_ttl.is_zero() || self.lease_ttl > MAX_LEASE_TTL {
            return Err(invalid(
                "projection.invalid_lease_ttl",
                "lease_ttl is out of range",
            ));
        }
        if self.max_scan_rows == 0 || self.max_scan_rows > hybrid::MAX_SCAN_LIMIT {
            return Err(invalid(
                "projection.invalid_scan_limit",
                format!(
                    "max_scan_rows must be between 1 and {}",
                    hybrid::MAX_SCAN_LIMIT
                ),
            ));
        }
        if self.rebuild_chunk_secs < 1 || self.rebuild_chunk_secs > MAX_REBUILD_CHUNK_SECS {
            return Err(invalid(
                "projection.invalid_rebuild_chunk",
                format!("rebuild_chunk_secs must be between 1 and {MAX_REBUILD_CHUNK_SECS}"),
            ));
        }
        if self.max_query_limit == 0 || self.max_query_limit > MAX_QUERY_LIMIT {
            return Err(invalid(
                "projection.invalid_query_limit",
                format!("max_query_limit must be between 1 and {MAX_QUERY_LIMIT}"),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RefreshReport {
    pub claimed: usize,
    pub processed: usize,
    pub failed: usize,
    pub buckets_recomputed: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RebuildReport {
    pub projection_id: Uuid,
    pub version: i32,
    pub buckets_written: u64,
    pub tail_buckets_replayed: u64,
    pub resumed: bool,
}

#[derive(Debug, Clone)]
pub struct ProjectionRunner {
    pool: PgPool,
    config: ProjectionRunnerConfig,
    outbox: Outbox,
}

struct ActiveDef {
    projection_id: Uuid,
    version: i32,
    definition: ProjectionDef,
}

struct RefreshOutcome {
    buckets_recomputed: usize,
}

fn pending_failure() -> ProjectionError {
    invalid(
        "projection.invalid_outbox_payload",
        "event.ingested payload is missing a valid occurred_at or event_type",
    )
}

fn parse_outbox_payload(payload: &Value) -> Result<(DateTime<Utc>, String), ProjectionError> {
    let occurred_at = payload
        .get("occurred_at")
        .and_then(Value::as_str)
        .and_then(|raw| DateTime::parse_from_rfc3339(raw).ok())
        .map(|stamp| stamp.with_timezone(&Utc))
        .ok_or_else(pending_failure)?;
    let event_type = payload
        .get("event_type")
        .and_then(Value::as_str)
        .filter(|raw| EventType::try_new((*raw).to_string()).is_ok())
        .map(str::to_string)
        .ok_or_else(pending_failure)?;
    Ok((occurred_at, event_type))
}

fn source_matches(def: &ProjectionDef, event_type: &str) -> bool {
    let ProjectionSource::Events { types, .. } = &def.source;
    types.is_empty() || types.iter().any(|allowed| allowed == event_type)
}

async fn load_active_defs(conn: &mut PgConnection) -> Result<Vec<ActiveDef>, ProjectionError> {
    let rows = sqlx::query(
        "SELECT projection_id, version, definition FROM analytics.projection_defs \
         WHERE status = 'active' ORDER BY name, version FOR SHARE",
    )
    .fetch_all(&mut *conn)
    .await?;
    let mut defs = Vec::with_capacity(rows.len());
    for row in rows {
        let projection_id: Uuid = row.try_get("projection_id")?;
        let version: i32 = row.try_get("version")?;
        let sqlx::types::Json(value) = row.try_get::<sqlx::types::Json<Value>, _>("definition")?;
        let definition = parse_stored_definition(value)?;
        defs.push(ActiveDef {
            projection_id,
            version,
            definition,
        });
    }
    Ok(defs)
}

async fn db_now(conn: &mut PgConnection) -> Result<DateTime<Utc>, ProjectionError> {
    let now: DateTime<Utc> = sqlx::query_scalar("SELECT now()")
        .fetch_one(&mut *conn)
        .await?;
    Ok(now)
}

fn min_instant(left: Option<DateTime<Utc>>, right: Option<DateTime<Utc>>) -> Option<DateTime<Utc>> {
    match (left, right) {
        (Some(left), Some(right)) => Some(if left < right { left } else { right }),
        (left, right) => left.or(right),
    }
}

fn max_instant(left: Option<DateTime<Utc>>, right: Option<DateTime<Utc>>) -> Option<DateTime<Utc>> {
    match (left, right) {
        (Some(left), Some(right)) => Some(if left > right { left } else { right }),
        (left, right) => left.or(right),
    }
}

async fn rebuild_bounds(
    conn: &mut PgConnection,
) -> Result<(Option<DateTime<Utc>>, Option<DateTime<Utc>>), ProjectionError> {
    let (events_min, events_max): (Option<DateTime<Utc>>, Option<DateTime<Utc>>) =
        sqlx::query_as("SELECT MIN(occurred_at), MAX(occurred_at) FROM events.events")
            .fetch_one(&mut *conn)
            .await?;
    let (blocks_min, blocks_max): (Option<DateTime<Utc>>, Option<DateTime<Utc>>) = sqlx::query_as(
        "SELECT MIN(window_start), MAX(window_end) FROM events.event_blocks \
             WHERE state IN ('ready', 'retiring')",
    )
    .fetch_one(&mut *conn)
    .await?;
    Ok((
        min_instant(events_min, blocks_min),
        max_instant(events_max, blocks_max),
    ))
}

fn check_cancel(cancel: &CancellationToken) -> Result<(), ProjectionError> {
    if cancel.is_cancelled() {
        Err(ProjectionError::Cancelled {
            code: "projection.rebuild_cancelled",
        })
    } else {
        Ok(())
    }
}

impl ProjectionRunner {
    pub fn new(pool: PgPool, config: ProjectionRunnerConfig) -> Result<Self, ProjectionError> {
        config.validate()?;
        let outbox = Outbox::new(RuntimeConfig {
            max_batch: config.batch_size,
            max_lease_ttl: config.lease_ttl,
            ..RuntimeConfig::default()
        })?;
        Ok(Self {
            pool,
            config,
            outbox,
        })
    }

    pub fn config(&self) -> ProjectionRunnerConfig {
        self.config
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Claim and process up to `limit` `event.ingested` outbox messages,
    /// recomputing every affected `(projection, version, bucket)` idempotently.
    pub async fn refresh(&self, limit: usize) -> Result<RefreshReport, ProjectionError> {
        if limit == 0 || limit > self.config.batch_size {
            return Err(invalid(
                "projection.invalid_batch_size",
                format!("limit must be between 1 and {}", self.config.batch_size),
            ));
        }
        let mut claim_tx = self.pool.begin().await?;
        self.outbox
            .reclaim_expired(&mut claim_tx, EVENT_INGESTED_TOPIC, limit)
            .await?;
        let claimed = self
            .outbox
            .claim(
                &mut claim_tx,
                EVENT_INGESTED_TOPIC,
                self.config.lease_ttl,
                limit,
            )
            .await?;
        claim_tx.commit().await?;
        let mut report = RefreshReport {
            claimed: claimed.len(),
            ..RefreshReport::default()
        };
        let mut first_error: Option<ProjectionError> = None;
        for item in &claimed {
            match self.process_claimed(item).await {
                Ok(outcome) => {
                    report.processed += 1;
                    report.buckets_recomputed += outcome.buckets_recomputed;
                }
                Err(error) => {
                    report.failed += 1;
                    if let Err(record_error) = self.record_failure(item, &error).await {
                        tracing::warn!(
                            worker = "projections",
                            error_code = record_error.code(),
                            "failed to record projection failure"
                        );
                    }
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                }
            }
        }
        if let Some(error) = first_error {
            return Err(error);
        }
        Ok(report)
    }

    async fn process_claimed(
        &self,
        item: &crate::durable::ClaimedOutbox,
    ) -> Result<RefreshOutcome, ProjectionError> {
        let (occurred_at, event_type) = parse_outbox_payload(&item.payload)?;
        let mut tx = self.pool.begin().await?;
        let defs = load_active_defs(&mut tx).await?;
        let mut affected: Vec<(Uuid, i32, i64)> = Vec::new();
        for active in &defs {
            if !source_matches(&active.definition, &event_type) {
                continue;
            }
            let bucket_micros =
                floor_bucket_micros(active.definition.bucket, occurred_at.timestamp_micros())?;
            affected.push((active.projection_id, active.version, bucket_micros));
        }
        affected.sort_unstable();
        affected.dedup();
        let def_map: HashMap<(Uuid, i32), &ActiveDef> = defs
            .iter()
            .map(|active| ((active.projection_id, active.version), active))
            .collect();
        let mut recomputed = 0usize;
        for &(projection_id, version, bucket_micros) in &affected {
            let active = def_map
                .get(&(projection_id, version))
                .copied()
                .ok_or_else(corrupt_definition)?;
            let lock_key = format!("projection:{projection_id}:{version}:{bucket_micros}");
            xact_lock(&mut tx, &lock_key).await?;
            let bucket_start = from_micros(bucket_micros)?;
            let range = bucket_range(active.definition.bucket, bucket_start)?;
            let events = scan_events(
                &self.pool,
                &active.definition,
                range,
                None,
                self.config.max_scan_rows,
                CancellationToken::new(),
            )
            .await?;
            let computed: Vec<ComputedBucket> = compute_buckets(&active.definition, &events)?
                .into_iter()
                .filter(|bucket| bucket.bucket_start == bucket_start)
                .collect();
            delete_bucket(&mut tx, projection_id, version, bucket_start).await?;
            insert_buckets(&mut tx, projection_id, version, &computed).await?;
            recomputed += 1;
        }
        self.outbox.complete(&mut tx, &item.lease).await?;
        let horizon_safe: bool = !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS ( \
                 SELECT 1 FROM ops.outbox \
                 WHERE topic = $1 AND status IN ('pending', 'claimed') \
                   AND payload->>'occurred_at' IS NOT NULL \
                   AND (CASE WHEN pg_input_is_valid(payload->>'occurred_at', 'timestamptz') \
                             THEN (payload->>'occurred_at')::timestamptz END) <= $2 \
                 LIMIT 1 \
             )",
        )
        .bind(EVENT_INGESTED_TOPIC)
        .bind(occurred_at)
        .fetch_one(&mut *tx)
        .await?;
        sqlx::query(
            "UPDATE analytics.projection_state s \
             SET watermark = CASE WHEN $2 \
                     THEN GREATEST(COALESCE(s.watermark, $1), $1) \
                     ELSE s.watermark END, \
                 live_watermark = now(), \
                 status = 'ready', \
                 last_error = NULL, \
                 last_run_at = now(), \
                 updated_at = now() \
             FROM analytics.projection_defs d \
             WHERE d.projection_id = s.projection_id \
               AND d.version = s.version \
               AND d.status = 'active'",
        )
        .bind(occurred_at)
        .bind(horizon_safe)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(RefreshOutcome {
            buckets_recomputed: recomputed,
        })
    }

    async fn record_failure(
        &self,
        item: &crate::durable::ClaimedOutbox,
        error: &ProjectionError,
    ) -> Result<(), ProjectionError> {
        let permanent = !error.is_retryable();
        let code = error.code();
        let mut tx = self.pool.begin().await?;
        let failure = if permanent {
            Failure::permanent(code)
        } else {
            Failure::transient(code)
        };
        match self.outbox.fail(&mut tx, &item.lease, failure).await {
            Ok(_) => {}
            Err(RuntimeError::StaleLease { .. }) => {
                tx.rollback().await?;
                return Ok(());
            }
            Err(other) => {
                let _ = tx.rollback().await;
                return Err(other.into());
            }
        }
        sqlx::query(
            "UPDATE analytics.projection_state s \
             SET status = 'failed', last_error = $1, updated_at = now() \
             FROM analytics.projection_defs d \
             WHERE d.projection_id = s.projection_id \
               AND d.version = s.version \
               AND d.status = 'active'",
        )
        .bind(code)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Active-or-latest freshness for a projection id.
    pub async fn freshness(
        &self,
        projection_id: Uuid,
    ) -> Result<ProjectionFreshness, ProjectionError> {
        let version: Option<i32> = sqlx::query_scalar(
            "SELECT version FROM analytics.projection_defs WHERE projection_id = $1 \
             ORDER BY CASE WHEN status = 'active' THEN 0 ELSE 1 END, version DESC LIMIT 1",
        )
        .bind(projection_id)
        .fetch_optional(&self.pool)
        .await?;
        let Some(version) = version else {
            return Err(not_found());
        };
        projection_freshness_by_id(&self.pool, projection_id, version).await
    }

    /// Query using the runner's configured limit cap and scan bound.
    pub async fn query(
        &self,
        query: &ProjectionQuery,
    ) -> Result<ProjectionQueryResult, ProjectionError> {
        query_projection_with(
            &self.pool,
            query,
            self.config.max_query_limit,
            self.config.max_scan_rows,
        )
        .await
    }

    /// Rebuild a non-active projection version from canonical events and
    /// activate it atomically. Resumes an interrupted rebuild when the stored
    /// rebuilding token/cursor/upper are present.
    pub async fn rebuild(
        &self,
        projection_id: Uuid,
        version: i32,
        cancel: CancellationToken,
    ) -> Result<RebuildReport, ProjectionError> {
        check_cancel(&cancel)?;
        let rebuild_lock_key = format!("projection-rebuild:{projection_id}");
        let mut init_tx = self.pool.begin().await?;
        xact_lock(&mut init_tx, &rebuild_lock_key).await?;
        let def = lock_definition(&mut init_tx, projection_id, version).await?;
        if def.status == ProjectionDefStatus::Active {
            return Err(ProjectionError::Conflict {
                code: "projection.already_active",
            });
        }
        if !def.rebuildable {
            return Err(ProjectionError::Conflict {
                code: "projection.not_rebuildable",
            });
        }
        ensure_state_row(&mut init_tx, projection_id, version).await?;
        let state = lock_state(&mut init_tx, projection_id, version).await?;
        let now = db_now(&mut init_tx).await?;
        let resumed = state.status == ProjectionStateStatus::Rebuilding
            && state.rebuild_token.is_some()
            && state.rebuild_cursor.is_some()
            && state.rebuild_upper.is_some()
            && state.rebuild_started_at.is_some();
        let (token, initial_cursor, upper, started_at, mut total_rows) = if resumed {
            let token = state.rebuild_token.ok_or_else(corrupt_state)?;
            let cursor = state.rebuild_cursor.ok_or_else(corrupt_state)?;
            let upper = state.rebuild_upper.ok_or_else(corrupt_state)?;
            let started_at = state.rebuild_started_at.ok_or_else(corrupt_state)?;
            let rows = u64::try_from(state.rebuild_rows).map_err(|_| corrupt_state())?;
            (token, cursor, upper, started_at, rows)
        } else {
            let token = Uuid::now_v7();
            let (earliest, latest) = rebuild_bounds(&mut init_tx).await?;
            let cursor = match def.definition.bucket {
                Bucket::None => epoch_datetime()?,
                bucket => floor_bucket(bucket, earliest.unwrap_or(now))?,
            };
            let upper = match def.definition.bucket {
                Bucket::None => {
                    let target = latest.filter(|value| *value > now).unwrap_or(now);
                    let epoch = epoch_datetime()?;
                    if target > epoch {
                        target
                    } else {
                        from_micros(1)?
                    }
                }
                bucket => {
                    let target = latest.filter(|value| *value > now).unwrap_or(now);
                    let base = floor_bucket(bucket, target)?;
                    let span = span_micros(bucket).ok_or_else(corrupt_state)?;
                    let end_micros = base
                        .timestamp_micros()
                        .checked_add(span)
                        .ok_or_else(bucket_time_error)?;
                    from_micros(end_micros)?
                }
            };
            sqlx::query(
                "DELETE FROM analytics.projection_buckets \
                 WHERE projection_id = $1 AND version = $2",
            )
            .bind(projection_id)
            .bind(version)
            .execute(&mut *init_tx)
            .await?;
            sqlx::query(
                "UPDATE analytics.projection_state \
                 SET status = 'rebuilding', rebuild_token = $3, rebuild_cursor = $4, \
                     rebuild_upper = $5, rebuild_started_at = $6, rebuild_rows = 0, \
                     last_error = NULL, updated_at = now() \
                 WHERE projection_id = $1 AND version = $2",
            )
            .bind(projection_id)
            .bind(version)
            .bind(token)
            .bind(cursor)
            .bind(upper)
            .bind(now)
            .execute(&mut *init_tx)
            .await?;
            (token, cursor, upper, now, 0u64)
        };
        init_tx.commit().await?;
        let mut cursor = initial_cursor;
        loop {
            check_cancel(&cancel)?;
            if cursor >= upper {
                break;
            }
            let chunk_end = match def.definition.bucket {
                // shortcut: unbucketed rebuild scans the full range in one bounded chunk and fails with scan_limit_exceeded above max_scan_rows; add cursor pagination when unbucketed sources outgrow one scan
                Bucket::None => upper,
                bucket => {
                    let step = cursor
                        .checked_add_signed(chrono::Duration::seconds(
                            self.config.rebuild_chunk_secs,
                        ))
                        .ok_or_else(bucket_time_error)?;
                    let aligned = ceil_bucket(bucket, step)?;
                    if aligned < upper {
                        aligned
                    } else {
                        upper
                    }
                }
            };
            if chunk_end <= cursor {
                return Err(ProjectionError::Conflict {
                    code: "projection.rebuild_fenced",
                });
            }
            let range = match def.definition.bucket {
                Bucket::None => None,
                _ => Some((cursor, chunk_end)),
            };
            let events = scan_events(
                &self.pool,
                &def.definition,
                range,
                None,
                self.config.max_scan_rows,
                cancel.clone(),
            )
            .await?;
            let computed: Vec<ComputedBucket> = compute_buckets(&def.definition, &events)?
                .into_iter()
                .filter(|bucket| bucket.bucket_start >= cursor && bucket.bucket_start < chunk_end)
                .collect();
            let inserted = computed.len() as u64;
            let mut chunk_tx = self.pool.begin().await?;
            xact_lock(&mut chunk_tx, &rebuild_lock_key).await?;
            let updated = sqlx::query(
                "UPDATE analytics.projection_state \
                 SET rebuild_cursor = $4, rebuild_rows = rebuild_rows + $5, updated_at = now() \
                 WHERE projection_id = $1 AND version = $2 AND status = 'rebuilding' \
                   AND rebuild_token = $3 AND rebuild_cursor = $6",
            )
            .bind(projection_id)
            .bind(version)
            .bind(token)
            .bind(chunk_end)
            .bind(inserted as i64)
            .bind(cursor)
            .execute(&mut *chunk_tx)
            .await?
            .rows_affected();
            if updated != 1 {
                return Err(ProjectionError::Conflict {
                    code: "projection.rebuild_fenced",
                });
            }
            match def.definition.bucket {
                Bucket::None => {
                    sqlx::query(
                        "DELETE FROM analytics.projection_buckets \
                         WHERE projection_id = $1 AND version = $2",
                    )
                    .bind(projection_id)
                    .bind(version)
                    .execute(&mut *chunk_tx)
                    .await?;
                }
                _ => {
                    sqlx::query(
                        "DELETE FROM analytics.projection_buckets \
                         WHERE projection_id = $1 AND version = $2 \
                           AND bucket_start >= $3 AND bucket_start < $4",
                    )
                    .bind(projection_id)
                    .bind(version)
                    .bind(cursor)
                    .bind(chunk_end)
                    .execute(&mut *chunk_tx)
                    .await?;
                }
            }
            insert_buckets(&mut chunk_tx, projection_id, version, &computed).await?;
            chunk_tx.commit().await?;
            cursor = chunk_end;
            total_rows = total_rows
                .checked_add(inserted)
                .ok_or_else(count_overflow)?;
        }
        // shortcut: events received after the tail scan but before activation can be missed; add a fenced catch-up loop when concurrent late writes become routine
        let started_filter = FilterExpr::Range {
            column: "received_at".to_string(),
            min: Some(Value::String(started_at.to_rfc3339())),
            max: None,
        };
        let tail_events = scan_events(
            &self.pool,
            &def.definition,
            None,
            Some(started_filter),
            self.config.max_scan_rows,
            cancel.clone(),
        )
        .await?;
        let tail_computed = compute_buckets(&def.definition, &tail_events)?;
        let affected_buckets: BTreeSet<i64> = tail_computed
            .iter()
            .map(|bucket| bucket.bucket_start.timestamp_micros())
            .collect();
        let mut tail_buckets_replayed = 0u64;
        for bucket_micros in affected_buckets {
            check_cancel(&cancel)?;
            let bucket_start = from_micros(bucket_micros)?;
            let range = bucket_range(def.definition.bucket, bucket_start)?;
            let events = scan_events(
                &self.pool,
                &def.definition,
                range,
                None,
                self.config.max_scan_rows,
                cancel.clone(),
            )
            .await?;
            let computed: Vec<ComputedBucket> = compute_buckets(&def.definition, &events)?
                .into_iter()
                .filter(|bucket| bucket.bucket_start == bucket_start)
                .collect();
            let mut tail_tx = self.pool.begin().await?;
            xact_lock(&mut tail_tx, &rebuild_lock_key).await?;
            let guard = sqlx::query(
                "UPDATE analytics.projection_state SET updated_at = now() \
                 WHERE projection_id = $1 AND version = $2 AND status = 'rebuilding' \
                   AND rebuild_token = $3",
            )
            .bind(projection_id)
            .bind(version)
            .bind(token)
            .execute(&mut *tail_tx)
            .await?
            .rows_affected();
            if guard != 1 {
                return Err(ProjectionError::Conflict {
                    code: "projection.rebuild_fenced",
                });
            }
            delete_bucket(&mut tail_tx, projection_id, version, bucket_start).await?;
            insert_buckets(&mut tail_tx, projection_id, version, &computed).await?;
            tail_tx.commit().await?;
            tail_buckets_replayed += 1;
        }
        check_cancel(&cancel)?;
        let mut finalize_tx = self.pool.begin().await?;
        xact_lock(&mut finalize_tx, &rebuild_lock_key).await?;
        let def = lock_definition(&mut finalize_tx, projection_id, version).await?;
        let state = lock_state(&mut finalize_tx, projection_id, version).await?;
        let complete = state.status == ProjectionStateStatus::Rebuilding
            && state.rebuild_token == Some(token)
            && state.rebuild_upper == Some(upper)
            && state.rebuild_cursor.is_some_and(|value| value >= upper);
        if !complete {
            return Err(ProjectionError::Conflict {
                code: "projection.rebuild_fenced",
            });
        }
        sqlx::query(
            "UPDATE analytics.projection_defs SET status = 'retired', updated_at = now() \
             WHERE name = $1 AND status = 'active' \
               AND NOT (projection_id = $2 AND version = $3)",
        )
        .bind(&def.name)
        .bind(projection_id)
        .bind(version)
        .execute(&mut *finalize_tx)
        .await?;
        sqlx::query(
            "UPDATE analytics.projection_defs SET status = 'active', updated_at = now() \
             WHERE projection_id = $1 AND version = $2",
        )
        .bind(projection_id)
        .bind(version)
        .execute(&mut *finalize_tx)
        .await?;
        sqlx::query(
            "UPDATE analytics.projection_state \
             SET status = 'ready', watermark = $3, live_watermark = now(), \
                 last_error = NULL, last_run_at = now(), rebuild_token = NULL, \
                 rebuild_cursor = NULL, rebuild_upper = NULL, \
                 rebuild_started_at = NULL, rebuild_rows = 0, updated_at = now() \
             WHERE projection_id = $1 AND version = $2",
        )
        .bind(projection_id)
        .bind(version)
        .bind(upper)
        .execute(&mut *finalize_tx)
        .await?;
        finalize_tx.commit().await?;
        Ok(RebuildReport {
            projection_id,
            version,
            buckets_written: total_rows,
            tail_buckets_replayed,
            resumed,
        })
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use serde_json::json;

    fn event(
        occurred_at: &str,
        event_type: &str,
        source: &str,
        customer_id: Option<&str>,
        properties: Value,
    ) -> ProjectedEvent {
        ProjectedEvent {
            event_id: Uuid::now_v7(),
            occurred_at: occurred_at.parse().unwrap(),
            received_at: None,
            event_type: Some(event_type.to_string()),
            customer_id: customer_id.map(str::to_string),
            message_id: None,
            anonymous_id: None,
            source: Some(source.to_string()),
            properties: Some(properties),
            promoted: BTreeMap::new(),
        }
    }

    fn count_def() -> ProjectionDef {
        ProjectionDef {
            source: ProjectionSource::Events {
                types: Vec::new(),
                filter: None,
            },
            bucket: Bucket::Hour,
            group_keys: vec![GroupKey::EventColumn {
                column: EventColumn::Source,
            }],
            measures: vec![Measure::Count],
            live_tail: true,
            freshness_slo_secs: 300,
        }
    }

    #[test]
    fn seed_definition_round_trips_and_validates() {
        let seed = json!({
            "source": {"kind": "events", "types": [], "filter": null},
            "bucket": "hour",
            "group_keys": [{"kind": "event_column", "column": "source"}],
            "measures": [{"kind": "count"}],
            "live_tail": true,
            "freshness_slo_secs": 300
        });
        let parsed: ProjectionDef = serde_json::from_value(seed).unwrap();
        validate_definition(&parsed).unwrap();
        assert_eq!(parsed.measures[0].key(), "count");
        assert_eq!(serde_json::to_value(&parsed).unwrap()["bucket"], "hour");
        assert!(validate_definition(&ProjectionDef {
            bucket: Bucket::None,
            live_tail: true,
            ..parsed
        })
        .is_err());
    }

    #[test]
    fn validation_rejects_duplicate_measures_and_bad_paths() {
        let mut def = count_def();
        def.measures = vec![Measure::Count, Measure::Count];
        assert_eq!(
            validate_definition(&def).unwrap_err().code(),
            "projection.invalid_definition"
        );
        let mut def = count_def();
        def.measures = vec![Measure::Sum {
            field: FieldRef::Property {
                path: "a..b".to_string(),
            },
        }];
        assert!(validate_definition(&def).is_err());
        let mut def = count_def();
        def.freshness_slo_secs = 0;
        assert_eq!(
            validate_definition(&def).unwrap_err().code(),
            "projection.invalid_freshness_slo"
        );
    }

    #[test]
    fn week_bucket_starts_on_monday_utc() {
        let thursday: DateTime<Utc> = "2026-01-01T15:30:00Z".parse().unwrap();
        let floor = floor_bucket(Bucket::Week, thursday).unwrap();
        assert_eq!(floor.to_rfc3339(), "2025-12-29T00:00:00+00:00");
        let monday: DateTime<Utc> = "2026-01-05T00:00:00Z".parse().unwrap();
        assert_eq!(floor_bucket(Bucket::Week, monday).unwrap(), monday);
        assert_eq!(
            ceil_bucket(Bucket::Hour, thursday).unwrap().to_rfc3339(),
            "2026-01-01T16:00:00+00:00"
        );
        assert_eq!(
            floor_bucket(Bucket::None, thursday).unwrap(),
            epoch_datetime().unwrap()
        );
    }

    #[test]
    fn compute_buckets_aggregates_and_handles_late_events() {
        let def = ProjectionDef {
            source: ProjectionSource::Events {
                types: vec!["page_view".to_string()],
                filter: None,
            },
            bucket: Bucket::Hour,
            group_keys: vec![GroupKey::EventColumn {
                column: EventColumn::CustomerId,
            }],
            measures: vec![
                Measure::Count,
                Measure::Sum {
                    field: FieldRef::Property {
                        path: "amount".to_string(),
                    },
                },
                Measure::Avg {
                    field: FieldRef::Property {
                        path: "amount".to_string(),
                    },
                },
                Measure::Min {
                    field: FieldRef::Property {
                        path: "amount".to_string(),
                    },
                },
                Measure::Max {
                    field: FieldRef::Property {
                        path: "amount".to_string(),
                    },
                },
                Measure::CountDistinct {
                    field: FieldRef::Property {
                        path: "sku".to_string(),
                    },
                },
            ],
            live_tail: true,
            freshness_slo_secs: 300,
        };
        validate_definition(&def).unwrap();
        let events = vec![
            event(
                "2026-01-01T10:05:00Z",
                "page_view",
                "web",
                Some("usr_1"),
                json!({"amount": 2.5, "sku": "a"}),
            ),
            event(
                "2026-01-01T10:20:00Z",
                "page_view",
                "web",
                Some("usr_1"),
                json!({"amount": 4.5, "sku": "a"}),
            ),
            event(
                "2026-01-01T10:40:00Z",
                "page_view",
                "web",
                Some("usr_1"),
                json!({"amount": 3, "sku": "b"}),
            ),
            event(
                "2026-01-01T10:45:00Z",
                "other",
                "web",
                Some("usr_1"),
                json!({"amount": 100}),
            ),
        ];
        let buckets = compute_buckets(&def, &events).unwrap();
        assert_eq!(buckets.len(), 1);
        let bucket = &buckets[0];
        assert_eq!(
            bucket.bucket_start.to_rfc3339(),
            "2026-01-01T10:00:00+00:00"
        );
        assert_eq!(bucket.group_values, vec![json!("usr_1")]);
        assert_eq!(bucket.subject_key.as_deref(), Some("usr_1"));
        assert_eq!(bucket.source_rows, 3);
        assert_eq!(bucket.measures["count"], json!(3));
        assert_eq!(bucket.measures["sum:property.amount"], json!(10.0));
        assert_eq!(bucket.measures["avg:property.amount"], json!(10.0 / 3.0));
        assert_eq!(bucket.measures["min:property.amount"], json!(2.5));
        assert_eq!(bucket.measures["max:property.amount"], json!(4.5));
        assert_eq!(bucket.measures["count_distinct:property.sku"], json!(2));

        // Late event in the same bucket recomputes the bucket idempotently.
        let mut with_late = events.clone();
        with_late.push(event(
            "2026-01-01T10:59:59Z",
            "page_view",
            "web",
            Some("usr_1"),
            json!({"amount": 0, "sku": "c"}),
        ));
        let recomputed = compute_buckets(&def, &with_late).unwrap();
        assert_eq!(recomputed.len(), 1);
        assert_eq!(recomputed[0].source_rows, 4);
        assert_eq!(recomputed[0].measures["count"], json!(4));
        assert_eq!(
            recomputed[0].measures["count_distinct:property.sku"],
            json!(3)
        );
        let again = compute_buckets(&def, &with_late).unwrap();
        assert_eq!(recomputed, again);
    }

    #[test]
    fn empty_group_keys_use_empty_canonical_key() {
        let def = ProjectionDef {
            group_keys: Vec::new(),
            measures: vec![Measure::Count],
            bucket: Bucket::Day,
            live_tail: false,
            ..count_def()
        };
        let buckets = compute_buckets(
            &def,
            &[event(
                "2026-01-01T10:00:00Z",
                "page_view",
                "web",
                None,
                json!({}),
            )],
        )
        .unwrap();
        assert_eq!(buckets.len(), 1);
        assert_eq!(buckets[0].group_key, "");
        assert!(buckets[0].group_values.is_empty());
        assert_eq!(buckets[0].subject_key, None);
    }

    #[test]
    fn promoted_values_follow_registry_path_scope_and_type() {
        let stamp: DateTime<Utc> = "2026-01-01T00:00:00.123456Z".parse().unwrap();
        let mut events = vec![event(
            "2026-01-01T10:00:00Z",
            "page_view",
            "web",
            None,
            json!({"geo": {"country": "US"}, "age": 42, "ts": "2026-01-01T00:00:00.123456Z"}),
        )];
        let extractors = vec![
            PromotedExtractor {
                name: "promoted_country".to_string(),
                event_type: "page_view".to_string(),
                path: vec!["geo".to_string(), "country".to_string()],
                data_type: PromotedType::Utf8,
            },
            PromotedExtractor {
                name: "promoted_age".to_string(),
                event_type: "*".to_string(),
                path: vec!["age".to_string()],
                data_type: PromotedType::Int64,
            },
            PromotedExtractor {
                name: "promoted_ts".to_string(),
                event_type: "page_view".to_string(),
                path: vec!["ts".to_string()],
                data_type: PromotedType::TimestampMicrosUtc,
            },
            PromotedExtractor {
                name: "promoted_other".to_string(),
                event_type: "other".to_string(),
                path: vec!["age".to_string()],
                data_type: PromotedType::Int64,
            },
        ];
        apply_promoted_values(&mut events, &extractors);
        let promoted = &events[0].promoted;
        assert_eq!(promoted["promoted_country"], json!("US"));
        assert_eq!(promoted["promoted_age"], json!(42));
        assert_eq!(promoted["promoted_ts"], json!(stamp.timestamp_micros()));
        assert_eq!(promoted["promoted_other"], Value::Null);
    }

    #[test]
    fn runner_config_validation_bounds() {
        assert!(ProjectionRunnerConfig::default().validate().is_ok());
        let config = ProjectionRunnerConfig {
            batch_size: 0,
            ..Default::default()
        };
        assert_eq!(
            config.validate().unwrap_err().code(),
            "projection.invalid_batch_size"
        );
        let config = ProjectionRunnerConfig {
            max_scan_rows: hybrid::MAX_SCAN_LIMIT + 1,
            ..Default::default()
        };
        assert_eq!(
            config.validate().unwrap_err().code(),
            "projection.invalid_scan_limit"
        );
        let config = ProjectionRunnerConfig {
            rebuild_chunk_secs: 0,
            ..Default::default()
        };
        assert_eq!(
            config.validate().unwrap_err().code(),
            "projection.invalid_rebuild_chunk"
        );
        assert_eq!(
            ProjectionError::from(HybridError::Validation {
                code: "hybrid.scan_limit_exceeded",
                detail: "x".to_string(),
            })
            .code(),
            "projection.scan_limit_exceeded"
        );
    }
}
