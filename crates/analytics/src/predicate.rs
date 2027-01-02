use std::cmp::Ordering;

use arrow_schema::{DataType, TimeUnit};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::{Cast, Expr, Operator, TryCast};
use open_engage_formats::{BlockPredicate, BlockStats, ColumnStats, RowGroupStats};
use open_engage_storage::analytics_read::{PgColumnKind, PgOp, PgPredicate, PgTableDef, PgValue};
use open_engage_storage::blocks::BlockMeta;
use open_engage_storage::hybrid::CANONICAL_COLUMNS;
use serde_json::{json, Value};

use crate::error::AnalyticsError;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BlockColumnKind {
    Timestamp,
    Text,
    Uuid,
}

const BLOCK_COLUMN_KINDS: [BlockColumnKind; 9] = [
    BlockColumnKind::Uuid,
    BlockColumnKind::Timestamp,
    BlockColumnKind::Timestamp,
    BlockColumnKind::Text,
    BlockColumnKind::Text,
    BlockColumnKind::Text,
    BlockColumnKind::Text,
    BlockColumnKind::Text,
    BlockColumnKind::Text,
];

pub(crate) fn column_kind(index: usize) -> BlockColumnKind {
    BLOCK_COLUMN_KINDS[index]
}

fn column_is_nullable(index: usize) -> bool {
    matches!(
        CANONICAL_COLUMNS[index],
        "customer_id" | "message_id" | "anonymous_id"
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StatValue {
    Timestamp(i64),
    Text(String),
    Uuid([u8; 16]),
}

impl StatValue {
    pub(crate) fn cmp_same_kind(&self, other: &Self) -> Option<Ordering> {
        match (self, other) {
            (Self::Timestamp(a), Self::Timestamp(b)) => Some(a.cmp(b)),
            (Self::Text(a), Self::Text(b)) => Some(a.cmp(b)),
            (Self::Uuid(a), Self::Uuid(b)) => Some(a.cmp(b)),
            _ => None,
        }
    }

    fn to_json(&self) -> Value {
        match self {
            Self::Timestamp(value) => json!(value),
            Self::Text(value) => json!(value),
            Self::Uuid(value) => json!(hex::encode(value)),
        }
    }

    pub(crate) fn to_scalar(&self) -> ScalarValue {
        match self {
            Self::Timestamp(value) => {
                ScalarValue::TimestampMicrosecond(Some(*value), Some("UTC".into()))
            }
            Self::Text(value) => ScalarValue::Utf8(Some(value.clone())),
            Self::Uuid(value) => ScalarValue::FixedSizeBinary(16, Some(value.to_vec())),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CompareOp {
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

impl CompareOp {
    fn from_operator(operator: &Operator) -> Option<Self> {
        match operator {
            Operator::Eq => Some(Self::Eq),
            Operator::NotEq => Some(Self::NotEq),
            Operator::Lt => Some(Self::Lt),
            Operator::LtEq => Some(Self::LtEq),
            Operator::Gt => Some(Self::Gt),
            Operator::GtEq => Some(Self::GtEq),
            _ => None,
        }
    }

    fn flip(self) -> Self {
        match self {
            Self::Eq => Self::Eq,
            Self::NotEq => Self::NotEq,
            Self::Lt => Self::Gt,
            Self::LtEq => Self::GtEq,
            Self::Gt => Self::Lt,
            Self::GtEq => Self::LtEq,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BlockConstraint {
    pub(crate) column: usize,
    pub(crate) op: CompareOp,
    pub(crate) value: StatValue,
}

/// Extract stat-pruning constraints from a DataFusion filter conjunction.
/// Unsupported sub-expressions are ignored; the residual filter stays in the
/// engine plan, so partial extraction only causes extra pruning, never wrong rows.
pub(crate) fn extract_block_constraints(expr: &Expr) -> Vec<BlockConstraint> {
    let mut constraints = Vec::new();
    collect_block_constraints(expr, &mut constraints);
    constraints
}

fn collect_block_constraints(expr: &Expr, out: &mut Vec<BlockConstraint>) {
    match expr {
        Expr::BinaryExpr(binary) if binary.op == Operator::And => {
            collect_block_constraints(binary.left.as_ref(), out);
            collect_block_constraints(binary.right.as_ref(), out);
        }
        Expr::BinaryExpr(binary) => {
            if let Some(constraint) =
                extract_block_comparison(binary.left.as_ref(), &binary.op, binary.right.as_ref())
            {
                out.push(constraint);
            }
        }
        _ => {}
    }
}

fn extract_block_comparison(
    left: &Expr,
    operator: &Operator,
    right: &Expr,
) -> Option<BlockConstraint> {
    let op = CompareOp::from_operator(operator)?;
    let (column, kind, scalar_expr, op) = if let Some((index, kind)) = block_column(left) {
        (index, kind, right, op)
    } else if let Some((index, kind)) = block_column(right) {
        (index, kind, left, op.flip())
    } else {
        return None;
    };
    let scalar = extract_literal(scalar_expr)?;
    let value = scalar_to_stat(kind, &scalar)?;
    Some(BlockConstraint { column, op, value })
}

fn block_column(expr: &Expr) -> Option<(usize, BlockColumnKind)> {
    let Expr::Column(column) = expr else {
        return None;
    };
    let index = CANONICAL_COLUMNS
        .iter()
        .position(|name| *name == column.name)?;
    Some((index, column_kind(index)))
}

/// Extract a literal, unwrapping literal casts via `ScalarValue::cast_to`.
pub(crate) fn extract_literal(expr: &Expr) -> Option<ScalarValue> {
    match expr {
        Expr::Literal(scalar, _) => Some(scalar.clone()),
        Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field }) => {
            let scalar = extract_literal(expr.as_ref())?;
            scalar.cast_to(field.data_type()).ok()
        }
        _ => None,
    }
}

fn timestamp_data_type() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

pub(crate) fn scalar_to_stat(kind: BlockColumnKind, scalar: &ScalarValue) -> Option<StatValue> {
    match kind {
        BlockColumnKind::Timestamp => match scalar {
            ScalarValue::TimestampMicrosecond(Some(value), _) => Some(StatValue::Timestamp(*value)),
            _ => match scalar.cast_to(&timestamp_data_type()).ok()? {
                ScalarValue::TimestampMicrosecond(Some(value), _) => {
                    Some(StatValue::Timestamp(value))
                }
                _ => None,
            },
        },
        BlockColumnKind::Uuid => match scalar {
            ScalarValue::FixedSizeBinary(16, Some(bytes)) => {
                let bytes: [u8; 16] = bytes.as_slice().try_into().ok()?;
                Some(StatValue::Uuid(bytes))
            }
            ScalarValue::Binary(Some(bytes)) if bytes.len() == 16 => {
                let bytes: [u8; 16] = bytes.as_slice().try_into().ok()?;
                Some(StatValue::Uuid(bytes))
            }
            ScalarValue::Utf8(Some(text)) | ScalarValue::Utf8View(Some(text)) => {
                let bytes = hex::decode(text).ok()?;
                let bytes: [u8; 16] = bytes.try_into().ok()?;
                Some(StatValue::Uuid(bytes))
            }
            _ => None,
        },
        BlockColumnKind::Text => match scalar {
            ScalarValue::Utf8(Some(text))
            | ScalarValue::Utf8View(Some(text))
            | ScalarValue::LargeUtf8(Some(text)) => Some(StatValue::Text(text.clone())),
            _ => match scalar.cast_to(&DataType::Utf8).ok()? {
                ScalarValue::Utf8(Some(text)) => Some(StatValue::Text(text)),
                _ => None,
            },
        },
    }
}

fn corrupt_stats() -> AnalyticsError {
    AnalyticsError::Storage {
        code: "analytics.invalid_block_stats",
        retryable: false,
    }
}

fn parse_stat_json(kind: BlockColumnKind, value: &Value) -> Result<StatValue, AnalyticsError> {
    match kind {
        BlockColumnKind::Timestamp => value
            .as_i64()
            .map(StatValue::Timestamp)
            .ok_or_else(corrupt_stats),
        BlockColumnKind::Text => value
            .as_str()
            .map(|text| StatValue::Text(text.to_string()))
            .ok_or_else(corrupt_stats),
        BlockColumnKind::Uuid => {
            let text = value.as_str().ok_or_else(corrupt_stats)?;
            let bytes = hex::decode(text).map_err(|_| corrupt_stats())?;
            let bytes: [u8; 16] = bytes.try_into().map_err(|_| corrupt_stats())?;
            Ok(StatValue::Uuid(bytes))
        }
    }
}

pub(crate) fn column_bounds(
    kind: BlockColumnKind,
    stats: &ColumnStats,
) -> Result<Option<(StatValue, StatValue)>, AnalyticsError> {
    match (&stats.min, &stats.max) {
        (None, None) => Ok(None),
        (Some(min), Some(max)) => {
            let min = parse_stat_json(kind, min)?;
            let max = parse_stat_json(kind, max)?;
            if matches!(min.cmp_same_kind(&max), Some(Ordering::Greater)) {
                return Err(corrupt_stats());
            }
            Ok(Some((min, max)))
        }
        _ => Err(corrupt_stats()),
    }
}

fn validate_column_stats(
    index: usize,
    stats: &ColumnStats,
    rows: u64,
) -> Result<(), AnalyticsError> {
    if stats.null_count > rows {
        return Err(corrupt_stats());
    }
    let bounds = column_bounds(column_kind(index), stats)?;
    let has_bounds = bounds.is_some();
    let expect_bounds = stats.null_count < rows;
    if has_bounds != expect_bounds {
        return Err(corrupt_stats());
    }
    if !column_is_nullable(index) && stats.null_count > 0 {
        return Err(corrupt_stats());
    }
    Ok(())
}

pub(crate) fn parse_block_stats(meta: &BlockMeta) -> Result<BlockStats, AnalyticsError> {
    serde_json::from_value::<BlockStats>(meta.stats.clone()).map_err(|_| corrupt_stats())
}

pub(crate) fn validate_block_stats(
    meta: &BlockMeta,
    stats: &BlockStats,
) -> Result<(), AnalyticsError> {
    let meta_rows = u64::try_from(meta.row_count).map_err(|_| corrupt_stats())?;
    if meta_rows != stats.row_count {
        return Err(corrupt_stats());
    }
    let mut sum: u64 = 0;
    let mut null_sums = [0u64; 9];
    for group in &stats.row_groups {
        sum = sum.checked_add(group.row_count).ok_or_else(corrupt_stats)?;
        for index in 0..CANONICAL_COLUMNS.len() {
            let name = CANONICAL_COLUMNS[index];
            let column = group.columns.get(name).ok_or_else(corrupt_stats)?;
            validate_column_stats(index, column, group.row_count)?;
            null_sums[index] = null_sums[index]
                .checked_add(column.null_count)
                .ok_or_else(corrupt_stats)?;
        }
    }
    if sum != stats.row_count {
        return Err(corrupt_stats());
    }
    for index in 0..CANONICAL_COLUMNS.len() {
        let name = CANONICAL_COLUMNS[index];
        let column = stats.columns.get(name).ok_or_else(corrupt_stats)?;
        validate_column_stats(index, column, stats.row_count)?;
        if null_sums[index] != column.null_count {
            return Err(corrupt_stats());
        }
    }
    Ok(())
}

pub(crate) fn block_pruned_by_stats(
    stats: &BlockStats,
    constraints: &[BlockConstraint],
) -> Result<bool, AnalyticsError> {
    for constraint in constraints {
        let name = CANONICAL_COLUMNS[constraint.column];
        let column_stats = stats.columns.get(name).ok_or_else(corrupt_stats)?;
        let Some((min, max)) = column_bounds(column_kind(constraint.column), column_stats)? else {
            return Ok(true);
        };
        let pruned = match constraint.op {
            CompareOp::Eq => {
                matches!(constraint.value.cmp_same_kind(&min), Some(Ordering::Less))
                    || matches!(
                        constraint.value.cmp_same_kind(&max),
                        Some(Ordering::Greater)
                    )
            }
            CompareOp::NotEq => {
                min.cmp_same_kind(&constraint.value) == Some(Ordering::Equal)
                    && max.cmp_same_kind(&constraint.value) == Some(Ordering::Equal)
            }
            CompareOp::Lt => !matches!(min.cmp_same_kind(&constraint.value), Some(Ordering::Less)),
            CompareOp::LtEq => matches!(
                min.cmp_same_kind(&constraint.value),
                Some(Ordering::Greater)
            ),
            CompareOp::Gt => !matches!(
                max.cmp_same_kind(&constraint.value),
                Some(Ordering::Greater)
            ),
            CompareOp::GtEq => matches!(max.cmp_same_kind(&constraint.value), Some(Ordering::Less)),
        };
        if pruned {
            return Ok(true);
        }
    }
    Ok(false)
}

fn tighten_min(current: Option<i64>, bound: i64) -> Option<i64> {
    Some(current.map_or(bound, |existing| existing.max(bound)))
}

fn tighten_max(current: Option<i64>, bound: i64) -> Option<i64> {
    Some(current.map_or(bound, |existing| existing.min(bound)))
}

/// Build one inclusive row-group pruning predicate from extracted constraints.
/// Prefers `occurred_at`; exclusive timestamp bounds are converted to inclusive
/// integer bounds. Text/UUID bounds are intentionally over-inclusive.
pub(crate) fn build_row_group_predicate(constraints: &[BlockConstraint]) -> Option<BlockPredicate> {
    let occurred_at_index = CANONICAL_COLUMNS
        .iter()
        .position(|name| *name == "occurred_at")?;
    let mut lower: Option<i64> = None;
    let mut upper: Option<i64> = None;
    for constraint in constraints {
        if constraint.column != occurred_at_index {
            continue;
        }
        let StatValue::Timestamp(value) = constraint.value else {
            continue;
        };
        match constraint.op {
            CompareOp::Eq => {
                lower = tighten_min(lower, value);
                upper = tighten_max(upper, value);
            }
            CompareOp::GtEq => lower = tighten_min(lower, value),
            CompareOp::Gt => {
                if let Some(bound) = value.checked_add(1) {
                    lower = tighten_min(lower, bound);
                }
            }
            CompareOp::LtEq => upper = tighten_max(upper, value),
            CompareOp::Lt => {
                if let Some(bound) = value.checked_sub(1) {
                    upper = tighten_max(upper, bound);
                }
            }
            CompareOp::NotEq => {}
        }
    }
    if let Some(min) = lower {
        if upper.is_some_and(|max| min > max) {
            return None;
        }
        let max = upper.unwrap_or(i64::MAX);
        return Some(BlockPredicate::range("occurred_at", json!(min), json!(max)));
    }
    if let Some(max) = upper {
        let min = lower.unwrap_or(i64::MIN);
        if min > max {
            return None;
        }
        return Some(BlockPredicate::range("occurred_at", json!(min), json!(max)));
    }
    for constraint in constraints {
        if constraint.op == CompareOp::NotEq {
            continue;
        }
        let column = CANONICAL_COLUMNS[constraint.column];
        let (min, max) = match constraint.op {
            CompareOp::Eq => (
                Some(constraint.value.to_json()),
                Some(constraint.value.to_json()),
            ),
            CompareOp::Gt | CompareOp::GtEq => (Some(constraint.value.to_json()), None),
            CompareOp::Lt | CompareOp::LtEq => (None, Some(constraint.value.to_json())),
            CompareOp::NotEq => continue,
        };
        return Some(BlockPredicate {
            column: column.to_string(),
            min,
            max,
        });
    }
    None
}

/// Whether a row group can be pruned by an inclusive range predicate.
pub(crate) fn row_group_pruned_by_predicate(
    group: &RowGroupStats,
    predicate: &BlockPredicate,
) -> Result<bool, AnalyticsError> {
    let index = CANONICAL_COLUMNS
        .iter()
        .position(|name| *name == predicate.column)
        .ok_or_else(corrupt_stats)?;
    let kind = column_kind(index);
    let stats = group
        .columns
        .get(&predicate.column)
        .ok_or_else(corrupt_stats)?;
    let Some((group_min, group_max)) = column_bounds(kind, stats)? else {
        return Ok(true);
    };
    if let Some(lower) = &predicate.min {
        let lower = parse_stat_json(kind, lower)?;
        if matches!(group_max.cmp_same_kind(&lower), Some(Ordering::Less)) {
            return Ok(true);
        }
    }
    if let Some(upper) = &predicate.max {
        let upper = parse_stat_json(kind, upper)?;
        if matches!(group_min.cmp_same_kind(&upper), Some(Ordering::Greater)) {
            return Ok(true);
        }
    }
    Ok(false)
}

fn pg_op(operator: &Operator) -> Option<PgOp> {
    match operator {
        Operator::Eq => Some(PgOp::Eq),
        Operator::NotEq => Some(PgOp::NotEq),
        Operator::Lt => Some(PgOp::Lt),
        Operator::LtEq => Some(PgOp::LtEq),
        Operator::Gt => Some(PgOp::Gt),
        Operator::GtEq => Some(PgOp::GtEq),
        _ => None,
    }
}

fn flip_pg_op(op: PgOp) -> PgOp {
    match op {
        PgOp::Eq => PgOp::Eq,
        PgOp::NotEq => PgOp::NotEq,
        PgOp::Lt => PgOp::Gt,
        PgOp::LtEq => PgOp::GtEq,
        PgOp::Gt => PgOp::Lt,
        PgOp::GtEq => PgOp::LtEq,
    }
}

/// Translate a DataFusion filter into parameterized relation predicates.
/// Returns `None` unless the whole expression is exactly pushable.
pub(crate) fn translate_pg_filter(
    def: &'static PgTableDef,
    expr: &Expr,
) -> Option<Vec<PgPredicate>> {
    let mut out = Vec::new();
    translate_pg_expr(def, expr, &mut out)?;
    Some(out)
}

fn translate_pg_expr(
    def: &'static PgTableDef,
    expr: &Expr,
    out: &mut Vec<PgPredicate>,
) -> Option<()> {
    match expr {
        Expr::BinaryExpr(binary) if binary.op == Operator::And => {
            translate_pg_expr(def, binary.left.as_ref(), out)?;
            translate_pg_expr(def, binary.right.as_ref(), out)?;
            Some(())
        }
        Expr::BinaryExpr(binary) => {
            let predicate = translate_pg_comparison(
                def,
                binary.left.as_ref(),
                &binary.op,
                binary.right.as_ref(),
            )?;
            out.push(predicate);
            Some(())
        }
        _ => None,
    }
}

fn translate_pg_comparison(
    def: &'static PgTableDef,
    left: &Expr,
    operator: &Operator,
    right: &Expr,
) -> Option<PgPredicate> {
    let op = pg_op(operator)?;
    let (column, scalar_expr, op) = if let Some(column) = pg_column(def, left) {
        (column, right, op)
    } else {
        let column = pg_column(def, right)?;
        (column, left, flip_pg_op(op))
    };
    let scalar = extract_literal(scalar_expr)?;
    let value = scalar_to_pg_value(column.kind, &scalar)?;
    Some(PgPredicate {
        column: column.name.to_string(),
        op,
        value,
    })
}

fn pg_column(
    def: &'static PgTableDef,
    expr: &Expr,
) -> Option<&'static open_engage_storage::analytics_read::PgColumnDef> {
    let Expr::Column(column) = expr else {
        return None;
    };
    def.columns
        .iter()
        .find(|candidate| candidate.name == column.name)
}

fn scalar_to_pg_value(kind: PgColumnKind, scalar: &ScalarValue) -> Option<PgValue> {
    let value = match kind {
        PgColumnKind::Text => match scalar {
            ScalarValue::Utf8(Some(value))
            | ScalarValue::Utf8View(Some(value))
            | ScalarValue::LargeUtf8(Some(value)) => PgValue::Text(value.clone()),
            _ => match scalar.cast_to(&DataType::Utf8).ok()? {
                ScalarValue::Utf8(Some(value)) => PgValue::Text(value),
                _ => return None,
            },
        },
        PgColumnKind::Binary => match scalar {
            ScalarValue::Binary(Some(value))
            | ScalarValue::FixedSizeBinary(_, Some(value))
            | ScalarValue::LargeBinary(Some(value)) => PgValue::Binary(value.clone()),
            _ => return None,
        },
        PgColumnKind::Timestamp => match scalar {
            ScalarValue::TimestampMicrosecond(Some(value), _) => PgValue::Timestamp(*value),
            _ => match scalar.cast_to(&timestamp_data_type()).ok()? {
                ScalarValue::TimestampMicrosecond(Some(value), _) => PgValue::Timestamp(value),
                _ => return None,
            },
        },
        PgColumnKind::Bool => match scalar {
            ScalarValue::Boolean(Some(value)) => PgValue::Bool(*value),
            _ => return None,
        },
        PgColumnKind::Int32 => match scalar {
            ScalarValue::Int32(Some(value)) => PgValue::Int32(*value),
            ScalarValue::Int64(Some(value)) => PgValue::Int32(i32::try_from(*value).ok()?),
            _ => match scalar.cast_to(&DataType::Int32).ok()? {
                ScalarValue::Int32(Some(value)) => PgValue::Int32(value),
                _ => return None,
            },
        },
        PgColumnKind::Int64 => match scalar {
            ScalarValue::Int64(Some(value)) => PgValue::Int64(*value),
            ScalarValue::Int32(Some(value)) => PgValue::Int64(i64::from(*value)),
            _ => match scalar.cast_to(&DataType::Int64).ok()? {
                ScalarValue::Int64(Some(value)) => PgValue::Int64(value),
                _ => return None,
            },
        },
        PgColumnKind::TextArray => return None,
    };
    Some(value)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

    use std::collections::BTreeMap;

    use chrono::Utc;
    use datafusion::common::Column;
    use datafusion::logical_expr::BinaryExpr;
    use open_engage_formats::ColumnStats;
    use open_engage_storage::analytics_read::PgTableId;
    use serde_json::json;
    use uuid::Uuid;

    use super::*;

    fn stats_columns(min_ts: i64, max_ts: i64, rows: u64) -> BTreeMap<String, ColumnStats> {
        let mut columns = BTreeMap::new();
        columns.insert(
            "event_id".to_string(),
            ColumnStats {
                min: Some(json!("00000000000000000000000000000000")),
                max: Some(json!("ffffffffffffffffffffffffffffffff")),
                null_count: 0,
            },
        );
        for name in ["occurred_at", "received_at"] {
            columns.insert(
                name.to_string(),
                ColumnStats {
                    min: Some(json!(min_ts)),
                    max: Some(json!(max_ts)),
                    null_count: 0,
                },
            );
        }
        for name in ["event_type", "source", "properties"] {
            columns.insert(
                name.to_string(),
                ColumnStats {
                    min: Some(json!("a")),
                    max: Some(json!("z")),
                    null_count: 0,
                },
            );
        }
        for name in ["customer_id", "message_id", "anonymous_id"] {
            columns.insert(
                name.to_string(),
                ColumnStats {
                    min: None,
                    max: None,
                    null_count: rows,
                },
            );
        }
        columns
    }

    fn stats_with_groups(groups: &[(u64, i64, i64)]) -> BlockStats {
        let row_count: u64 = groups.iter().map(|(rows, _, _)| *rows).sum();
        let min_ts = groups.iter().map(|(_, min, _)| *min).min().unwrap();
        let max_ts = groups.iter().map(|(_, _, max)| *max).max().unwrap();
        let row_groups = groups
            .iter()
            .map(|(rows, min, max)| RowGroupStats {
                row_count: *rows,
                columns: stats_columns(*min, *max, *rows),
            })
            .collect();
        BlockStats {
            row_count,
            row_groups,
            columns: stats_columns(min_ts, max_ts, row_count),
            promoted_invalid_counts: BTreeMap::new(),
        }
    }

    fn meta_for(stats: &BlockStats) -> BlockMeta {
        let now = Utc::now();
        BlockMeta {
            block_id: Uuid::nil(),
            format_version: 1,
            writer_version: "0.1.0".to_string(),
            schema_fingerprint: [0u8; 32],
            promoted_version: 0,
            level: 0,
            window_start: now,
            window_end: now,
            row_count: i64::try_from(stats.row_count).unwrap(),
            uncompressed_bytes: 1024,
            compressed_bytes: 512,
            codec: "parquet".to_string(),
            checksum_sha256: [0u8; 32],
            stats: serde_json::to_value(stats).unwrap(),
            generation: 1,
        }
    }

    fn occurred_at_constraint(op: CompareOp, value: i64) -> BlockConstraint {
        BlockConstraint {
            column: 1,
            op,
            value: StatValue::Timestamp(value),
        }
    }

    #[test]
    fn block_and_row_group_stats_prune_by_constraints() {
        let stats = stats_with_groups(&[(10, 100, 200), (10, 300, 400)]);
        let meta = meta_for(&stats);
        validate_block_stats(&meta, &stats).unwrap();

        let in_range = [occurred_at_constraint(CompareOp::Eq, 150)];
        assert!(!block_pruned_by_stats(&stats, &in_range).unwrap());
        let predicate = build_row_group_predicate(&in_range).unwrap();
        assert_eq!(predicate.column, "occurred_at");
        assert_eq!(predicate.min, Some(json!(150)));
        assert_eq!(predicate.max, Some(json!(150)));
        assert!(!row_group_pruned_by_predicate(&stats.row_groups[0], &predicate).unwrap());
        assert!(row_group_pruned_by_predicate(&stats.row_groups[1], &predicate).unwrap());

        let above = [occurred_at_constraint(CompareOp::Gt, 500)];
        assert!(block_pruned_by_stats(&stats, &above).unwrap());
        let below = [occurred_at_constraint(CompareOp::Lt, 100)];
        assert!(block_pruned_by_stats(&stats, &below).unwrap());

        let open_end =
            build_row_group_predicate(&[occurred_at_constraint(CompareOp::GtEq, 250)]).unwrap();
        assert_eq!(open_end.min, Some(json!(250)));
        assert_eq!(open_end.max, Some(json!(i64::MAX)));
        assert!(row_group_pruned_by_predicate(&stats.row_groups[0], &open_end).unwrap());
        assert!(!row_group_pruned_by_predicate(&stats.row_groups[1], &open_end).unwrap());
    }

    #[test]
    fn invalid_stats_and_bounds_fail_loudly() {
        let mut stats = stats_with_groups(&[(10, 100, 200)]);
        let meta = meta_for(&stats);
        stats.row_groups[0]
            .columns
            .get_mut("occurred_at")
            .unwrap()
            .null_count = 1;
        let error = validate_block_stats(&meta, &stats).unwrap_err();
        assert_eq!(error.code(), "analytics.invalid_block_stats");

        let mut bad_meta = meta_for(&stats_with_groups(&[(10, 100, 200)]));
        bad_meta.row_count = 11;
        let error =
            validate_block_stats(&bad_meta, &stats_with_groups(&[(10, 100, 200)])).unwrap_err();
        assert_eq!(error.code(), "analytics.invalid_block_stats");

        let mut inverted = stats_with_groups(&[(10, 200, 100)]);
        let bad_meta = meta_for(&inverted);
        inverted.row_groups.clear();
        let error = validate_block_stats(&bad_meta, &inverted).unwrap_err();
        assert_eq!(error.code(), "analytics.invalid_block_stats");
    }

    #[test]
    fn extracts_timestamp_constraints_and_translates_pg_filters() {
        let timestamp_expr = Expr::Column(Column::from_name("occurred_at")).gt_eq(Expr::Literal(
            ScalarValue::TimestampMicrosecond(Some(250), None),
            None,
        ));
        let constraints = extract_block_constraints(&timestamp_expr);
        assert_eq!(
            constraints,
            vec![occurred_at_constraint(CompareOp::GtEq, 250)]
        );

        let def = PgTableId::Profiles.def();
        let status_expr = Expr::Column(Column::from_name("status")).eq(Expr::Literal(
            ScalarValue::Utf8(Some("active".to_string())),
            None,
        ));
        let user_expr = Expr::Column(Column::from_name("user_id")).gt(Expr::Literal(
            ScalarValue::Utf8(Some("u".to_string())),
            None,
        ));
        let conjunction = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(status_expr.clone()),
            Operator::And,
            Box::new(user_expr),
        ));
        let predicates = translate_pg_filter(def, &conjunction).unwrap();
        assert_eq!(predicates.len(), 2);
        assert_eq!(predicates[0].column, "status");
        assert_eq!(predicates[0].op, PgOp::Eq);
        assert_eq!(predicates[0].value, PgValue::Text("active".to_string()));
        assert_eq!(predicates[1].column, "user_id");
        assert_eq!(predicates[1].op, PgOp::Gt);
        assert_eq!(predicates[1].value, PgValue::Text("u".to_string()));

        let disjunction = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(status_expr),
            Operator::Or,
            Box::new(Expr::Column(Column::from_name("user_id")).eq(Expr::Literal(
                ScalarValue::Utf8(Some("u".to_string())),
                None,
            ))),
        ));
        assert!(translate_pg_filter(def, &disjunction).is_none());
        assert!(translate_pg_filter(
            def,
            &Expr::Column(Column::from_name("missing")).eq(Expr::Literal(
                ScalarValue::Utf8(Some("x".to_string())),
                None,
            )),
        )
        .is_none());
    }
}
