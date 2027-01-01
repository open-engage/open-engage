//! DataFusion table providers over whitelisted PostgreSQL relations.
//!
//! Reads execute inside the shared analytics snapshot transaction using only
//! parameterized SQL from `open_engage_storage::analytics_read`. Pushdown is
//! exact: predicates are translated to parameterized relation predicates or
//! reported unsupported.

use std::fmt;
use std::sync::Arc;

use arrow_array::builder::{ListBuilder, StringBuilder};
use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Int32Array, Int64Array, RecordBatch, RecordBatchOptions,
    StringArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::Statistics;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    SendableRecordBatchStream,
};
use futures_util::stream::try_unfold;
use open_engage_formats::CancellationToken;
use open_engage_storage::analytics_read::{
    AnalyticsSnapshot, PgCell, PgColumnDef, PgColumnKind, PgPredicate, PgTableId, PgTableRows,
};

use crate::error::{df_error, AnalyticsError};
use crate::metrics::QueryMetrics;
use crate::predicate::translate_pg_filter;
use crate::ProviderOptions;

fn pg_data_type(kind: PgColumnKind) -> DataType {
    match kind {
        PgColumnKind::Text => DataType::Utf8,
        PgColumnKind::Binary => DataType::Binary,
        PgColumnKind::Timestamp => {
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")))
        }
        PgColumnKind::Bool => DataType::Boolean,
        PgColumnKind::Int32 => DataType::Int32,
        PgColumnKind::Int64 => DataType::Int64,
        PgColumnKind::TextArray => DataType::List(Arc::new(Field::new_list_field(
            DataType::Utf8,
            true,
        ))),
    }
}

fn pg_field(column: &PgColumnDef) -> Field {
    Field::new(column.name, pg_data_type(column.kind), column.nullable)
}

fn invalid_result() -> AnalyticsError {
    AnalyticsError::Storage {
        code: "analytics.invalid_result",
        retryable: false,
    }
}

fn require_cell(row: &[PgCell], index: usize) -> Result<&PgCell, AnalyticsError> {
    row.get(index).ok_or_else(invalid_result)
}

/// Relational table backed by a whitelisted read over the analytics snapshot.
#[derive(Debug)]
pub struct PgTableProvider {
    snapshot: AnalyticsSnapshot,
    pub(crate) table: PgTableId,
    schema: SchemaRef,
    pub(crate) metrics: Arc<QueryMetrics>,
    options: ProviderOptions,
}

impl PgTableProvider {
    pub(crate) fn new(
        snapshot: AnalyticsSnapshot,
        table: PgTableId,
        metrics: Arc<QueryMetrics>,
        options: ProviderOptions,
    ) -> Self {
        let def = table.def();
        let schema = Arc::new(Schema::new(
            def.columns.iter().map(pg_field).collect::<Vec<_>>(),
        ));
        Self {
            snapshot,
            table,
            schema,
            metrics,
            options,
        }
    }
}

#[async_trait]
impl TableProvider for PgTableProvider {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DfResult<Vec<TableProviderFilterPushDown>> {
        Ok(filters
            .iter()
            .map(|expr| {
                if translate_pg_filter(self.table.def(), expr).is_some() {
                    TableProviderFilterPushDown::Exact
                } else {
                    TableProviderFilterPushDown::Unsupported
                }
            })
            .collect())
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let def = self.table.def();
        let projected: Vec<usize> = match projection {
            Some(columns) => {
                if columns.iter().any(|index| *index >= def.columns.len()) {
                    return Err(df_error(AnalyticsError::validation(
                        "analytics.invalid_projection",
                        "projected relation column is not available",
                    )));
                }
                columns.to_vec()
            }
            None => (0..def.columns.len()).collect(),
        };
        let output_schema = Arc::new(Schema::new(
            projected
                .iter()
                .map(|index| self.schema.field(*index).clone())
                .collect::<Vec<_>>(),
        ));
        let mut predicates = Vec::new();
        for filter in filters {
            let translated = translate_pg_filter(def, filter).ok_or_else(|| {
                df_error(AnalyticsError::validation(
                    "analytics.invalid_predicate",
                    "pushed relation predicate is not supported",
                ))
            })?;
            predicates.extend(translated);
        }
        self.metrics.record_pg_plan();
        if !projected.is_empty() {
            self.metrics
                .record_columns(projected.iter().map(|index| def.columns[*index].name));
        }
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&output_schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Ok(Arc::new(PgScanExec {
            snapshot: self.snapshot.clone(),
            table: self.table,
            schema: output_schema,
            properties,
            projected,
            predicates,
            limit,
            metrics: Arc::clone(&self.metrics),
            options: self.options.clone(),
        }))
    }
}

/// Compatibility adapter exposing `analytics.event_volume_hourly` as a view
/// while recording projection usage.
#[derive(Debug)]
pub struct ProjectionTableProvider {
    inner: Arc<PgTableProvider>,
}

impl ProjectionTableProvider {
    pub(crate) fn new(inner: Arc<PgTableProvider>) -> Self {
        Self { inner }
    }
}

#[async_trait]
impl TableProvider for ProjectionTableProvider {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DfResult<Vec<TableProviderFilterPushDown>> {
        self.inner.supports_filters_pushdown(filters)
    }

    fn statistics(&self) -> Option<Statistics> {
        self.inner.statistics()
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        self.inner
            .metrics
            .record_projection(self.inner.table.def().name);
        self.inner.scan(state, projection, filters, limit).await
    }
}

struct PgExecState {
    rows: Option<PgTableRows>,
    next_row: usize,
}

struct PgScanExec {
    snapshot: AnalyticsSnapshot,
    table: PgTableId,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    projected: Vec<usize>,
    predicates: Vec<PgPredicate>,
    limit: Option<usize>,
    metrics: Arc<QueryMetrics>,
    options: ProviderOptions,
}

impl fmt::Debug for PgScanExec {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PgScanExec")
            .field("table", &self.table.def().name)
            .field("schema", &self.schema)
            .field("projected", &self.projected)
            .field("predicates", &self.predicates.len())
            .field("limit", &self.limit)
            .finish()
    }
}

impl DisplayAs for PgScanExec {
    fn fmt_as(&self, _format: DisplayFormatType, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "PgScanExec: table={} columns={} predicates={} limit={}",
            self.table.def().name,
            self.schema.fields().len(),
            self.predicates.len(),
            self.limit.is_some(),
        )
    }
}

impl ExecutionPlan for PgScanExec {
    fn name(&self) -> &str {
        "PgScanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
    ) -> DfResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    #[allow(deprecated)]
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        if children.is_empty() {
            Ok(self)
        } else {
            Err(DataFusionError::Internal(
                "PgScanExec is a leaf execution plan".to_string(),
            ))
        }
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(
                "PgScanExec has a single partition".to_string(),
            ));
        }
        let query_projection: Vec<usize> = if self.projected.is_empty() {
            vec![0]
        } else {
            self.projected.clone()
        };
        let state = PgExecState {
            rows: None,
            next_row: 0,
        };
        let snapshot = self.snapshot.clone();
        let table = self.table;
        let schema = Arc::clone(&self.schema);
        let projected = self.projected.clone();
        let predicates = self.predicates.clone();
        let limit = self.limit;
        let metrics = Arc::clone(&self.metrics);
        let cancellation: CancellationToken = self.options.cancellation.clone();
        let batch_rows = self.options.batch_rows;
        let max_pg_scan_rows = self.options.max_pg_scan_rows;
        let statement_timeout_ms = self.options.statement_timeout_ms;

        let stream = try_unfold(state, move |mut state| {
            let snapshot = snapshot.clone();
            let schema = Arc::clone(&schema);
            let projected = projected.clone();
            let query_projection = query_projection.clone();
            let predicates = predicates.clone();
            let metrics = Arc::clone(&metrics);
            let cancellation = cancellation.clone();
            async move {
                if cancellation.is_cancelled() {
                    return Err(df_error(AnalyticsError::cancelled()));
                }
                if state.rows.is_none() {
                    let rows = snapshot
                        .query_table(
                            table,
                            &query_projection,
                            &predicates,
                            limit,
                            max_pg_scan_rows,
                            statement_timeout_ms,
                        )
                        .await
                        .map_err(|error| df_error(AnalyticsError::from_read_error(error)))?;
                    metrics.record_pg_rows(u64::try_from(rows.rows.len()).unwrap_or(u64::MAX));
                    state.rows = Some(rows);
                }
                let Some(rows) = state.rows.as_ref() else {
                    return Ok(None);
                };
                if state.next_row >= rows.rows.len() {
                    return Ok(None);
                }
                if cancellation.is_cancelled() {
                    return Err(df_error(AnalyticsError::cancelled()));
                }
                let end = state
                    .next_row
                    .saturating_add(batch_rows)
                    .min(rows.rows.len());
                let batch = build_pg_batch(&schema, &projected, rows, state.next_row, end)
                    .map_err(df_error)?;
                state.next_row = end;
                Ok(Some((batch, state)))
            }
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            stream,
        )))
    }
}

fn build_pg_batch(
    schema: &SchemaRef,
    projected: &[usize],
    rows: &PgTableRows,
    start: usize,
    end: usize,
) -> Result<RecordBatch, AnalyticsError> {
    if projected.is_empty() {
        return RecordBatch::try_new_with_options(
            Arc::clone(schema),
            Vec::new(),
            &RecordBatchOptions::new().with_row_count(Some(end.saturating_sub(start))),
        )
        .map_err(|_| invalid_result());
    }
    let chunk = rows
        .rows
        .get(start..end)
        .ok_or_else(invalid_result)?;
    let mut arrays = Vec::with_capacity(projected.len());
    for (position, source) in projected.iter().enumerate() {
        let kind = *rows.columns.get(position).ok_or_else(invalid_result)?;
        let field = schema.field(position);
        let array = pg_column_array(kind, field.is_nullable(), chunk, *source)?;
        arrays.push(array);
    }
    RecordBatch::try_new(Arc::clone(schema), arrays).map_err(|_| invalid_result())
}

fn pg_column_array(
    kind: PgColumnKind,
    nullable: bool,
    rows: &[Vec<PgCell>],
    index: usize,
) -> Result<ArrayRef, AnalyticsError> {
    match kind {
        PgColumnKind::Text => text_array(nullable, rows, index),
        PgColumnKind::Binary => binary_array(nullable, rows, index),
        PgColumnKind::Timestamp => timestamp_array(nullable, rows, index),
        PgColumnKind::Bool => bool_array(nullable, rows, index),
        PgColumnKind::Int32 => int32_array(nullable, rows, index),
        PgColumnKind::Int64 => int64_array(nullable, rows, index),
        PgColumnKind::TextArray => text_array_list(nullable, rows, index),
    }
}

fn text_array(
    nullable: bool,
    rows: &[Vec<PgCell>],
    index: usize,
) -> Result<ArrayRef, AnalyticsError> {
    let mut values: Vec<Option<&str>> = Vec::with_capacity(rows.len());
    for row in rows {
        match require_cell(row, index)? {
            PgCell::Null if nullable => values.push(None),
            PgCell::Text(value) => values.push(Some(value.as_str())),
            _ => return Err(invalid_result()),
        }
    }
    Ok(Arc::new(StringArray::from(values)))
}

fn binary_array(
    nullable: bool,
    rows: &[Vec<PgCell>],
    index: usize,
) -> Result<ArrayRef, AnalyticsError> {
    let mut values: Vec<Option<&[u8]>> = Vec::with_capacity(rows.len());
    for row in rows {
        match require_cell(row, index)? {
            PgCell::Null if nullable => values.push(None),
            PgCell::Binary(value) => values.push(Some(value.as_slice())),
            _ => return Err(invalid_result()),
        }
    }
    Ok(Arc::new(BinaryArray::from(values)))
}

fn timestamp_array(
    nullable: bool,
    rows: &[Vec<PgCell>],
    index: usize,
) -> Result<ArrayRef, AnalyticsError> {
    let mut values: Vec<Option<i64>> = Vec::with_capacity(rows.len());
    for row in rows {
        match require_cell(row, index)? {
            PgCell::Null if nullable => values.push(None),
            PgCell::Timestamp(value) => values.push(Some(*value)),
            _ => return Err(invalid_result()),
        }
    }
    Ok(Arc::new(
        TimestampMicrosecondArray::from(values).with_timezone("UTC"),
    ))
}

fn bool_array(
    nullable: bool,
    rows: &[Vec<PgCell>],
    index: usize,
) -> Result<ArrayRef, AnalyticsError> {
    let mut values: Vec<Option<bool>> = Vec::with_capacity(rows.len());
    for row in rows {
        match require_cell(row, index)? {
            PgCell::Null if nullable => values.push(None),
            PgCell::Bool(value) => values.push(Some(*value)),
            _ => return Err(invalid_result()),
        }
    }
    Ok(Arc::new(BooleanArray::from(values)))
}

fn int32_array(
    nullable: bool,
    rows: &[Vec<PgCell>],
    index: usize,
) -> Result<ArrayRef, AnalyticsError> {
    let mut values: Vec<Option<i32>> = Vec::with_capacity(rows.len());
    for row in rows {
        match require_cell(row, index)? {
            PgCell::Null if nullable => values.push(None),
            PgCell::Int32(value) => values.push(Some(*value)),
            _ => return Err(invalid_result()),
        }
    }
    Ok(Arc::new(Int32Array::from(values)))
}

fn int64_array(
    nullable: bool,
    rows: &[Vec<PgCell>],
    index: usize,
) -> Result<ArrayRef, AnalyticsError> {
    let mut values: Vec<Option<i64>> = Vec::with_capacity(rows.len());
    for row in rows {
        match require_cell(row, index)? {
            PgCell::Null if nullable => values.push(None),
            PgCell::Int64(value) => values.push(Some(*value)),
            _ => return Err(invalid_result()),
        }
    }
    Ok(Arc::new(Int64Array::from(values)))
}

fn text_array_list(
    nullable: bool,
    rows: &[Vec<PgCell>],
    index: usize,
) -> Result<ArrayRef, AnalyticsError> {
    let mut builder = ListBuilder::<StringBuilder>::new(StringBuilder::new())
        .with_field(Arc::new(Field::new_list_field(DataType::Utf8, true)));
    for row in rows {
        match require_cell(row, index)? {
            PgCell::Null if nullable => builder.append_null(),
            PgCell::TextArray(items) => {
                for item in items {
                    builder.values().append_value(item.as_str());
                }
                builder.append(true);
            }
            _ => return Err(invalid_result()),
        }
    }
    Ok(Arc::new(builder.finish()))
}
