//! DataFusion-backed analytics engine over the repository snapshot.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use async_trait::async_trait;
use chrono::Utc;
use datafusion::catalog::TableProvider;
use datafusion::execution::context::{SQLOptions, SessionConfig, SessionContext};
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::{displayable, execute_stream};
use futures_util::StreamExt;
use open_engage_formats::CancellationToken;
use open_engage_storage::analytics_read::{AnalyticsSnapshot, PgTableId};
use open_engage_storage::hybrid::{DEFAULT_SCOPE, MAX_BLOCK_BATCH_ROWS};
use sqlx::PgPool;

use crate::blocks::BlockTableProvider;
use crate::error::{map_datafusion_error, AnalyticsError};
use crate::metrics::QueryMetrics;
use crate::pg::{PgTableProvider, ProjectionTableProvider};
use crate::{
    AnalyticsEngine, AnalyticsQuery, PlanExplain, ProviderOptions, QueryContext, QueryMeta,
    QueryResult,
};

const DEFAULT_MAX_PG_SCAN_ROWS: usize = 100_000;
const DEFAULT_MAX_BLOCK_BATCH_ROWS: usize = 4096;
const DEFAULT_MAX_SPILL_BYTES: u64 = 256 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct DataFusionEngineConfig {
    pub max_pg_scan_rows: usize,
    pub max_block_batch_rows: usize,
    pub spill_dir: PathBuf,
    pub max_spill_bytes: u64,
    pub manifest_scope: String,
}

impl Default for DataFusionEngineConfig {
    fn default() -> Self {
        Self {
            max_pg_scan_rows: DEFAULT_MAX_PG_SCAN_ROWS,
            max_block_batch_rows: DEFAULT_MAX_BLOCK_BATCH_ROWS,
            spill_dir: std::env::temp_dir().join("open-engage-analytics"),
            max_spill_bytes: DEFAULT_MAX_SPILL_BYTES,
            manifest_scope: DEFAULT_SCOPE.to_string(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct DataFusionEngine {
    pool: PgPool,
    config: DataFusionEngineConfig,
}

impl DataFusionEngine {
    pub fn new(pool: PgPool) -> Self {
        Self::with_config(pool, DataFusionEngineConfig::default())
    }

    pub fn with_config(pool: PgPool, config: DataFusionEngineConfig) -> Self {
        Self { pool, config }
    }
}

#[async_trait]
impl AnalyticsEngine for DataFusionEngine {
    async fn query(
        &self,
        plan: AnalyticsQuery,
        ctx: &QueryContext,
    ) -> Result<QueryResult, AnalyticsError> {
        validate_query(&plan)?;
        validate_config(&self.config)?;
        validate_context(ctx)?;
        if ctx.cancel.is_cancelled() {
            return Err(AnalyticsError::cancelled());
        }
        match tokio::time::timeout(ctx.timeout, self.query_inner(plan, ctx)).await {
            Ok(result) => result,
            Err(_) => Err(AnalyticsError::Timeout {
                code: "analytics.query_timeout",
            }),
        }
    }

    async fn explain(&self, plan: &AnalyticsQuery) -> Result<PlanExplain, AnalyticsError> {
        validate_query(plan)?;
        validate_config(&self.config)?;
        let ctx = QueryContext::default();
        match tokio::time::timeout(ctx.timeout, self.explain_inner(plan, &ctx)).await {
            Ok(result) => result,
            Err(_) => Err(AnalyticsError::Timeout {
                code: "analytics.query_timeout",
            }),
        }
    }
}

impl DataFusionEngine {
    async fn query_inner(
        &self,
        plan: AnalyticsQuery,
        ctx: &QueryContext,
    ) -> Result<QueryResult, AnalyticsError> {
        let snapshot = AnalyticsSnapshot::open(&self.pool, &self.config.manifest_scope)
            .await
            .map_err(AnalyticsError::from_read_error)?;
        check_freshness(&snapshot, ctx)?;
        let metrics = Arc::new(QueryMetrics::default());
        let session = build_session(&self.config, ctx, snapshot.clone(), Arc::clone(&metrics))?;
        let dataframe = session
            .sql_with_options(&plan.sql, sql_options())
            .await
            .map_err(|error| map_datafusion_error(&error))?;
        let physical = dataframe
            .create_physical_plan()
            .await
            .map_err(|error| map_datafusion_error(&error))?;
        let task_ctx = Arc::new(dataframe.task_ctx());
        let stream =
            execute_stream(physical, task_ctx).map_err(|error| map_datafusion_error(&error))?;
        let batches = collect_bounded(stream, ctx).await?;
        let meta = build_meta(&metrics, &snapshot, true);
        tracing::debug!(
            target: "open_engage_analytics",
            engine = "datafusion",
            plan_strategy = %meta.plan_strategy,
            visible_blocks = meta.visible_blocks,
            scanned_blocks = meta.scanned_blocks,
            pruned_blocks = meta.pruned_blocks,
            rows_scanned = meta.rows_scanned,
            pg_rows_scanned = meta.pg_rows_scanned,
            "analytics query executed"
        );
        Ok(QueryResult { batches, meta })
    }

    async fn explain_inner(
        &self,
        plan: &AnalyticsQuery,
        ctx: &QueryContext,
    ) -> Result<PlanExplain, AnalyticsError> {
        let snapshot = AnalyticsSnapshot::open(&self.pool, &self.config.manifest_scope)
            .await
            .map_err(AnalyticsError::from_read_error)?;
        let metrics = Arc::new(QueryMetrics::default());
        let session = build_session(&self.config, ctx, snapshot.clone(), Arc::clone(&metrics))?;
        let dataframe = session
            .sql_with_options(&plan.sql, sql_options())
            .await
            .map_err(|error| map_datafusion_error(&error))?;
        let optimized = dataframe
            .clone()
            .into_optimized_plan()
            .map_err(|error| map_datafusion_error(&error))?;
        let logical_plan = optimized.display_indent().to_string();
        let physical = dataframe
            .create_physical_plan()
            .await
            .map_err(|error| map_datafusion_error(&error))?;
        let physical_plan = displayable(physical.as_ref()).indent(true).to_string();
        let meta = build_meta(&metrics, &snapshot, false);
        Ok(PlanExplain {
            engine: "datafusion".to_string(),
            logical_plan,
            physical_plan,
            meta,
        })
    }
}

fn validate_query(plan: &AnalyticsQuery) -> Result<(), AnalyticsError> {
    if plan.sql.trim().is_empty() {
        return Err(AnalyticsError::validation(
            "analytics.invalid_query",
            "SQL query must not be empty",
        ));
    }
    Ok(())
}

pub(crate) fn validate_config(config: &DataFusionEngineConfig) -> Result<(), AnalyticsError> {
    if config.max_pg_scan_rows == 0 {
        return Err(AnalyticsError::validation(
            "analytics.invalid_config",
            "max_pg_scan_rows must be greater than zero",
        ));
    }
    if config.max_block_batch_rows == 0 || config.max_block_batch_rows > MAX_BLOCK_BATCH_ROWS {
        return Err(AnalyticsError::validation(
            "analytics.invalid_config",
            "max_block_batch_rows is outside the supported range",
        ));
    }
    if config.spill_dir.as_os_str().is_empty() {
        return Err(AnalyticsError::validation(
            "analytics.invalid_config",
            "spill_dir must not be empty",
        ));
    }
    Ok(())
}

pub(crate) fn validate_context(ctx: &QueryContext) -> Result<(), AnalyticsError> {
    if ctx.memory_limit_bytes == 0 {
        return Err(AnalyticsError::validation(
            "analytics.invalid_context",
            "memory_limit_bytes must be greater than zero",
        ));
    }
    if ctx.timeout.is_zero() {
        return Err(AnalyticsError::validation(
            "analytics.invalid_context",
            "timeout must be greater than zero",
        ));
    }
    if ctx.max_result_rows == 0 {
        return Err(AnalyticsError::validation(
            "analytics.invalid_context",
            "max_result_rows must be greater than zero",
        ));
    }
    Ok(())
}

pub(crate) fn check_freshness(
    snapshot: &AnalyticsSnapshot,
    ctx: &QueryContext,
) -> Result<(), AnalyticsError> {
    let Some(requirement) = ctx.freshness_requirement else {
        return Ok(());
    };
    let age_ms = (Utc::now() - snapshot.as_of()).num_milliseconds().max(0);
    let required_ms = i64::try_from(requirement.as_millis()).unwrap_or(i64::MAX);
    if age_ms > required_ms {
        return Err(AnalyticsError::Query {
            code: "analytics.freshness_unmet",
            detail: format!("snapshot age {age_ms} ms exceeds the freshness requirement"),
        });
    }
    Ok(())
}

fn sql_options() -> SQLOptions {
    SQLOptions::new()
        .with_allow_ddl(false)
        .with_allow_dml(false)
        .with_allow_copy(false)
        .with_allow_statements(false)
}

pub(crate) fn build_session(
    config: &DataFusionEngineConfig,
    ctx: &QueryContext,
    snapshot: AnalyticsSnapshot,
    metrics: Arc<QueryMetrics>,
) -> Result<SessionContext, AnalyticsError> {
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(FairSpillPool::new(ctx.memory_limit_bytes)))
        .with_temp_file_path(config.spill_dir.clone())
        .with_max_temp_directory_size(config.max_spill_bytes)
        .build_arc()
        .map_err(|_| AnalyticsError::engine_error())?;
    let session_config = SessionConfig::new()
        .with_target_partitions(1)
        .with_batch_size(config.max_block_batch_rows);
    let session = SessionContext::new_with_config_rt(session_config, runtime);
    let statement_timeout_ms = u64::try_from(ctx.timeout.as_millis())
        .unwrap_or(u64::MAX)
        .max(1);
    let options = ProviderOptions {
        max_pg_scan_rows: config.max_pg_scan_rows,
        batch_rows: config.max_block_batch_rows,
        statement_timeout_ms,
        cancellation: ctx.cancel.clone(),
    };
    let blocks: Arc<dyn TableProvider> = Arc::new(BlockTableProvider::new(
        snapshot.clone(),
        Arc::clone(&metrics),
        options.clone(),
    ));
    session
        .register_table("events", blocks)
        .map_err(|_| AnalyticsError::engine_error())?;
    for table in PgTableId::ALL {
        let provider: Arc<dyn TableProvider> = if table == PgTableId::EventVolumeHourly {
            let inner = Arc::new(PgTableProvider::new(
                snapshot.clone(),
                table,
                Arc::clone(&metrics),
                options.clone(),
            ));
            Arc::new(ProjectionTableProvider::new(inner))
        } else {
            Arc::new(PgTableProvider::new(
                snapshot.clone(),
                table,
                Arc::clone(&metrics),
                options.clone(),
            ))
        };
        session
            .register_table(table.def().name, provider)
            .map_err(|_| AnalyticsError::engine_error())?;
    }
    Ok(session)
}

async fn collect_bounded(
    mut stream: SendableRecordBatchStream,
    ctx: &QueryContext,
) -> Result<Vec<RecordBatch>, AnalyticsError> {
    let mut batches = Vec::new();
    let mut rows = 0usize;
    loop {
        let batch = next_batch_with_cancel(&mut stream, &ctx.cancel).await?;
        let Some(batch) = batch else {
            break;
        };
        let count = batch.num_rows();
        rows = rows.checked_add(count).ok_or_else(result_too_large)?;
        if rows > ctx.max_result_rows {
            return Err(result_too_large());
        }
        if count > 0 {
            batches.push(batch);
        }
    }
    Ok(batches)
}

fn result_too_large() -> AnalyticsError {
    AnalyticsError::ResourceExhausted {
        code: "analytics.result_too_large",
        detail: "result exceeded the configured row bound".to_string(),
    }
}

pub(crate) async fn next_batch_with_cancel(
    stream: &mut SendableRecordBatchStream,
    cancel: &CancellationToken,
) -> Result<Option<RecordBatch>, AnalyticsError> {
    let mut next = std::pin::pin!(stream.next());
    loop {
        if cancel.is_cancelled() {
            return Err(AnalyticsError::cancelled());
        }
        match tokio::time::timeout(Duration::from_millis(10), next.as_mut()).await {
            Ok(Some(Ok(batch))) => return Ok(Some(batch)),
            Ok(Some(Err(error))) => return Err(map_datafusion_error(&error)),
            Ok(None) => return Ok(None),
            Err(_) => continue,
        }
    }
}

fn build_meta(metrics: &QueryMetrics, snapshot: &AnalyticsSnapshot, executed: bool) -> QueryMeta {
    let as_of = snapshot.as_of();
    let age_seconds = (Utc::now() - as_of).num_milliseconds().max(0) as f64 / 1000.0;
    let (
        scanned_blocks,
        row_groups_total,
        row_groups_scanned,
        row_groups_pruned,
        bytes_read,
        rows_scanned,
        pg_rows_scanned,
    ) = if executed {
        (
            metrics.exec_scanned_blocks(),
            metrics.exec_row_groups_total(),
            metrics.exec_row_groups_scanned(),
            metrics.exec_row_groups_pruned(),
            metrics.bytes_read(),
            metrics.rows_scanned(),
            metrics.pg_rows_scanned(),
        )
    } else {
        (
            metrics.plan_scanned_blocks(),
            metrics.plan_row_groups_total(),
            metrics.plan_row_groups_scanned(),
            metrics.plan_row_groups_pruned(),
            0,
            0,
            0,
        )
    };
    QueryMeta {
        engine: "datafusion".to_string(),
        plan_strategy: metrics.plan_strategy().to_string(),
        manifest_epoch: snapshot.manifest_epoch(),
        visible_blocks: u64::try_from(snapshot.visible_blocks().len()).unwrap_or(u64::MAX),
        scanned_blocks,
        pruned_blocks: metrics.plan_pruned_blocks(),
        row_groups_total,
        row_groups_scanned,
        row_groups_pruned,
        bytes_read,
        rows_scanned,
        pg_rows_scanned,
        projected_columns: metrics.projected_columns(),
        projections_used: metrics.projections_used(),
        as_of,
        age_seconds,
        live_tail_merged: false,
        degraded: false,
    }
}
