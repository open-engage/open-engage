//! DataFusion table provider over immutable Parquet event blocks.
//!
//! Planning reads only block statistics from PostgreSQL to prune blocks and
//! row groups; execution streams one verified block at a time with bounded
//! batches, cancellation and projection pushdown.

use std::cmp::Ordering;
use std::fmt;
use std::sync::Arc;

use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::stats::Precision;
use datafusion::common::{ColumnStatistics, Statistics};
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
use open_engage_formats::{
    BlockCodec, BlockCodecV1, BlockPredicate, BlockReadOptions, BlockStream, CancellationToken,
    ColumnProjection,
};
use open_engage_storage::analytics_read::AnalyticsSnapshot;
use open_engage_storage::blocks::BlockMeta;
use open_engage_storage::hybrid::CANONICAL_COLUMNS;
use uuid::Uuid;

use crate::error::{df_error, map_codec_error, AnalyticsError};
use crate::metrics::QueryMetrics;
use crate::predicate::{
    block_pruned_by_stats, build_row_group_predicate, column_bounds, column_kind,
    extract_block_constraints, parse_block_stats, row_group_pruned_by_predicate,
    validate_block_stats, StatValue,
};
use crate::ProviderOptions;

const CANONICAL_COUNT: usize = CANONICAL_COLUMNS.len();

fn block_schema() -> SchemaRef {
    let utc: Option<Arc<str>> = Some(Arc::from("UTC"));
    Arc::new(Schema::new(vec![
        Field::new("event_id", DataType::FixedSizeBinary(16), false),
        Field::new(
            "occurred_at",
            DataType::Timestamp(TimeUnit::Microsecond, utc.clone()),
            false,
        ),
        Field::new(
            "received_at",
            DataType::Timestamp(TimeUnit::Microsecond, utc.clone()),
            false,
        ),
        Field::new("event_type", DataType::Utf8, false),
        Field::new("customer_id", DataType::Utf8, true),
        Field::new("message_id", DataType::Utf8, true),
        Field::new("anonymous_id", DataType::Utf8, true),
        Field::new("source", DataType::Utf8, false),
        Field::new("properties", DataType::Utf8, false),
    ]))
}

fn invalid_result() -> AnalyticsError {
    AnalyticsError::Storage {
        code: "analytics.invalid_result",
        retryable: false,
    }
}

/// `events` table backed by the visible immutable blocks of one snapshot.
#[derive(Debug)]
pub struct BlockTableProvider {
    snapshot: AnalyticsSnapshot,
    schema: SchemaRef,
    statistics: Option<Statistics>,
    metrics: Arc<QueryMetrics>,
    options: ProviderOptions,
}

impl BlockTableProvider {
    pub(crate) fn new(
        snapshot: AnalyticsSnapshot,
        metrics: Arc<QueryMetrics>,
        options: ProviderOptions,
    ) -> Self {
        let schema = block_schema();
        let statistics = aggregate_statistics(&schema, snapshot.visible_blocks());
        Self {
            snapshot,
            schema,
            statistics,
            metrics,
            options,
        }
    }
}

#[async_trait]
impl TableProvider for BlockTableProvider {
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
                if extract_block_constraints(expr).is_empty() {
                    TableProviderFilterPushDown::Unsupported
                } else {
                    TableProviderFilterPushDown::Inexact
                }
            })
            .collect())
    }

    fn statistics(&self) -> Option<Statistics> {
        self.statistics.clone()
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let projected: Vec<usize> = match projection {
            Some(columns) => {
                if columns.iter().any(|index| *index >= CANONICAL_COUNT) {
                    return Err(df_error(AnalyticsError::validation(
                        "analytics.invalid_projection",
                        "projected block column is not available",
                    )));
                }
                columns.to_vec()
            }
            None => (0..CANONICAL_COUNT).collect(),
        };
        let output_schema = Arc::new(Schema::new(
            projected
                .iter()
                .map(|index| self.schema.field(*index).clone())
                .collect::<Vec<_>>(),
        ));
        if !projected.is_empty() {
            self.metrics
                .record_columns(projected.iter().map(|index| CANONICAL_COLUMNS[*index]));
        }

        let mut constraints = Vec::new();
        for filter in filters {
            constraints.extend(extract_block_constraints(filter));
        }
        let predicate = build_row_group_predicate(&constraints);

        let visible = self.snapshot.visible_blocks();
        let mut scanned_blocks = Vec::new();
        let mut row_groups_total = 0u64;
        let mut row_groups_scanned = 0u64;
        let mut row_groups_pruned = 0u64;
        for meta in visible {
            let stats = parse_block_stats(meta).map_err(df_error)?;
            validate_block_stats(meta, &stats).map_err(df_error)?;
            if block_pruned_by_stats(&stats, &constraints).map_err(df_error)? {
                continue;
            }
            let total = stats.row_groups.len();
            let selected = match &predicate {
                Some(predicate) => {
                    let mut selected = 0usize;
                    for group in &stats.row_groups {
                        if !row_group_pruned_by_predicate(group, predicate).map_err(df_error)? {
                            selected += 1;
                        }
                    }
                    selected
                }
                None => total,
            };
            if selected == 0 {
                continue;
            }
            scanned_blocks.push(meta.block_id);
            row_groups_total += u64::try_from(total).unwrap_or(u64::MAX);
            row_groups_scanned += u64::try_from(selected).unwrap_or(u64::MAX);
            row_groups_pruned += u64::try_from(total.saturating_sub(selected)).unwrap_or(u64::MAX);
        }
        let scanned = u64::try_from(scanned_blocks.len()).unwrap_or(u64::MAX);
        let visible_count = u64::try_from(visible.len()).unwrap_or(u64::MAX);
        let pruned = visible_count.saturating_sub(scanned);
        self.metrics.record_block_plan(
            pruned,
            scanned,
            row_groups_total,
            row_groups_scanned,
            row_groups_pruned,
        );

        let loaded_indices: Vec<usize> = if projected.is_empty() {
            vec![0]
        } else {
            projected.clone()
        };
        let loaded_names: Vec<String> = loaded_indices
            .iter()
            .map(|index| CANONICAL_COLUMNS[*index].to_string())
            .collect();

        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&output_schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Ok(Arc::new(BlockScanExec {
            snapshot: self.snapshot.clone(),
            schema: output_schema,
            properties,
            scanned_blocks,
            projected,
            loaded_names,
            predicate,
            limit,
            metrics: Arc::clone(&self.metrics),
            options: self.options.clone(),
            planned_pruned_blocks: pruned,
            planned_row_groups_total: row_groups_total,
            planned_row_groups_scanned: row_groups_scanned,
            planned_row_groups_pruned: row_groups_pruned,
        }))
    }
}

fn aggregate_statistics(schema: &SchemaRef, blocks: &[BlockMeta]) -> Option<Statistics> {
    let mut total_rows = 0u64;
    let mut total_bytes = 0usize;
    let mut null_counts = [0u64; CANONICAL_COUNT];
    let mut bounds: [Option<(StatValue, StatValue)>; CANONICAL_COUNT] =
        std::array::from_fn(|_| None);
    for meta in blocks {
        let stats = parse_block_stats(meta).ok()?;
        validate_block_stats(meta, &stats).ok()?;
        total_rows = total_rows.checked_add(stats.row_count)?;
        let compressed = usize::try_from(meta.compressed_bytes).ok()?;
        total_bytes = total_bytes.checked_add(compressed)?;
        for index in 0..CANONICAL_COUNT {
            let column = stats.columns.get(CANONICAL_COLUMNS[index])?;
            null_counts[index] = null_counts[index].checked_add(column.null_count)?;
            let Some((min, max)) = column_bounds(column_kind(index), column).ok()? else {
                continue;
            };
            match &mut bounds[index] {
                None => bounds[index] = Some((min, max)),
                Some((current_min, current_max)) => {
                    if matches!(min.cmp_same_kind(current_min), Some(Ordering::Less)) {
                        *current_min = min;
                    }
                    if matches!(max.cmp_same_kind(current_max), Some(Ordering::Greater)) {
                        *current_max = max;
                    }
                }
            }
        }
    }
    let column_statistics = (0..schema.fields().len())
        .map(|index| {
            let null_count = Precision::Exact(usize::try_from(null_counts[index]).ok()?);
            let mut column = ColumnStatistics::new_unknown().with_null_count(null_count);
            if let Some((min, max)) = &bounds[index] {
                column = column
                    .with_min_value(Precision::Exact(min.to_scalar()))
                    .with_max_value(Precision::Exact(max.to_scalar()));
            }
            Some(column)
        })
        .collect::<Option<Vec<_>>>()?;
    Some(Statistics {
        num_rows: Precision::Exact(usize::try_from(total_rows).ok()?),
        total_byte_size: Precision::Exact(total_bytes),
        column_statistics,
    })
}

struct BlockExecState {
    snapshot: AnalyticsSnapshot,
    block_ids: Vec<Uuid>,
    next_block: usize,
    current: Option<BlockStream>,
    remaining: Option<usize>,
}

struct BlockScanExec {
    snapshot: AnalyticsSnapshot,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    scanned_blocks: Vec<Uuid>,
    projected: Vec<usize>,
    loaded_names: Vec<String>,
    predicate: Option<BlockPredicate>,
    limit: Option<usize>,
    metrics: Arc<QueryMetrics>,
    options: ProviderOptions,
    planned_pruned_blocks: u64,
    planned_row_groups_total: u64,
    planned_row_groups_scanned: u64,
    planned_row_groups_pruned: u64,
}

impl fmt::Debug for BlockScanExec {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BlockScanExec")
            .field("schema", &self.schema)
            .field("blocks", &self.scanned_blocks.len())
            .field("projected", &self.projected)
            .field("planned_pruned_blocks", &self.planned_pruned_blocks)
            .finish()
    }
}

impl DisplayAs for BlockScanExec {
    fn fmt_as(&self, _format: DisplayFormatType, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "BlockScanExec: blocks={} pruned={} row_groups={}/{} pruned_groups={} projection={} predicate={} limit={}",
            self.scanned_blocks.len(),
            self.planned_pruned_blocks,
            self.planned_row_groups_scanned,
            self.planned_row_groups_total,
            self.planned_row_groups_pruned,
            self.loaded_names.join(","),
            self.predicate.is_some(),
            self.limit.is_some(),
        )
    }
}

impl ExecutionPlan for BlockScanExec {
    fn name(&self) -> &str {
        "BlockScanExec"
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
                "BlockScanExec is a leaf execution plan".to_string(),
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
                "BlockScanExec has a single partition".to_string(),
            ));
        }
        let state = BlockExecState {
            snapshot: self.snapshot.clone(),
            block_ids: self.scanned_blocks.clone(),
            next_block: 0,
            current: None,
            remaining: self.limit,
        };
        let schema = Arc::clone(&self.schema);
        let projected = self.projected.clone();
        let loaded_names = self.loaded_names.clone();
        let projection = ColumnProjection::Columns(loaded_names);
        let predicate = self.predicate.clone();
        let metrics = Arc::clone(&self.metrics);
        let cancellation: CancellationToken = self.options.cancellation.clone();
        let batch_rows = self.options.batch_rows;

        let stream = try_unfold(state, move |mut state| {
            let schema = Arc::clone(&schema);
            let projected = projected.clone();
            let projection = projection.clone();
            let predicate = predicate.clone();
            let metrics = Arc::clone(&metrics);
            let cancellation = cancellation.clone();
            async move {
                loop {
                    if cancellation.is_cancelled() {
                        return Err(df_error(AnalyticsError::cancelled()));
                    }
                    if state.remaining == Some(0) {
                        return Ok(None);
                    }
                    if state.current.is_none() {
                        let Some(block_id) = state.block_ids.get(state.next_block).copied() else {
                            return Ok(None);
                        };
                        state.next_block += 1;
                        let record = state
                            .snapshot
                            .load_block(block_id)
                            .await
                            .map_err(|error| df_error(AnalyticsError::from_read_error(error)))?;
                        if cancellation.is_cancelled() {
                            return Err(df_error(AnalyticsError::cancelled()));
                        }
                        let codec = BlockCodecV1;
                        codec
                            .verify(&record.data, &record.meta.checksum_sha256)
                            .map_err(|error| df_error(map_codec_error(error)))?;
                        let options = BlockReadOptions {
                            batch_rows,
                            cancellation: cancellation.clone(),
                            ..BlockReadOptions::default()
                        };
                        let stream = codec
                            .read_with_options(
                                &record.data,
                                &projection,
                                predicate.as_ref(),
                                &options,
                            )
                            .map_err(|error| df_error(map_codec_error(error)))?;
                        metrics.record_block_exec_block(
                            u64::try_from(record.data.len()).unwrap_or(u64::MAX),
                            u64::try_from(stream.total_row_groups()).unwrap_or(u64::MAX),
                            u64::try_from(stream.selected_row_groups().len())
                                .unwrap_or(u64::MAX),
                            u64::try_from(stream.pruned_row_groups()).unwrap_or(u64::MAX),
                        );
                        state.current = Some(stream);
                        continue;
                    }

                    let next = state
                        .current
                        .as_mut()
                        .and_then(|stream| stream.next());
                    let Some(batch) = next else {
                        state.current = None;
                        continue;
                    };
                    let batch = batch.map_err(|error| df_error(map_codec_error(error)))?;
                    metrics.record_block_rows(u64::try_from(batch.num_rows()).unwrap_or(u64::MAX));
                    let rows = batch.num_rows();
                    let take = match state.remaining {
                        Some(remaining) if remaining < rows => remaining,
                        _ => rows,
                    };
                    if take == 0 {
                        if state.remaining == Some(0) {
                            return Ok(None);
                        }
                        continue;
                    }
                    let output = if projected.is_empty() {
                        RecordBatch::try_new_with_options(
                            Arc::clone(&schema),
                            Vec::new(),
                            &RecordBatchOptions::new().with_row_count(Some(take)),
                        )
                        .map_err(|_| df_error(invalid_result()))?
                    } else {
                        let batch_schema = batch.schema();
                        let mut columns = Vec::with_capacity(projected.len());
                        for (position, canonical_index) in projected.iter().enumerate() {
                            let name = CANONICAL_COLUMNS[*canonical_index];
                            let source = batch_schema
                                .index_of(name)
                                .map_err(|_| df_error(invalid_result()))?;
                            let column = batch.column(source);
                            let target = schema.field(position).data_type();
                            let column = if column.data_type() == target {
                                Arc::clone(column)
                            } else {
                                arrow_cast::cast(column.as_ref(), target)
                                    .map_err(|_| df_error(invalid_result()))?
                            };
                            columns.push(column);
                        }
                        let batch = RecordBatch::try_new(Arc::clone(&schema), columns)
                            .map_err(|_| df_error(invalid_result()))?;
                        batch.slice(0, take)
                    };
                    if let Some(remaining) = state.remaining.as_mut() {
                        *remaining -= take;
                    }
                    return Ok(Some((output, state)));
                }
            }
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            stream,
        )))
    }
}
