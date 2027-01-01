//! Engine-neutral analytics contract and embedded execution engines.
//!
//! The trait boundary keeps planning, resource limits and metadata shape stable
//! while the execution engine (DataFusion today) stays swappable.

pub mod blocks;
mod datafusion;
mod error;
mod metrics;
pub mod pg;
mod predicate;
pub mod segments;

use std::time::Duration;

use arrow_array::RecordBatch;
use async_trait::async_trait;
use chrono::{DateTime, Utc};

pub use datafusion::{DataFusionEngine, DataFusionEngineConfig};
pub use error::AnalyticsError;
pub use open_engage_formats::CancellationToken;
pub use segments::{
    ColumnarEvaluation, ColumnarPredicateEvaluator, ColumnarPreviewRow, HitSet, SequenceEvent,
    SequencePredicate, SequenceStep,
};

#[async_trait]
pub trait AnalyticsEngine: Send + Sync {
    async fn query(
        &self,
        plan: AnalyticsQuery,
        ctx: &QueryContext,
    ) -> Result<QueryResult, AnalyticsError>;
    async fn explain(&self, plan: &AnalyticsQuery) -> Result<PlanExplain, AnalyticsError>;
}

/// A read-only SQL request over the registered `events` block table and
/// relational tables.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnalyticsQuery {
    pub sql: String,
}

impl AnalyticsQuery {
    pub fn sql(sql: impl Into<String>) -> Self {
        Self { sql: sql.into() }
    }
}

/// Logical tenant boundary for sampling/pool selection. Physical row isolation
/// is enforced by the registered providers and storage snapshots.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TenantScope(pub String);

impl Default for TenantScope {
    fn default() -> Self {
        Self("default".to_string())
    }
}

/// Per-query resource, cancellation and freshness controls.
#[derive(Debug, Clone)]
pub struct QueryContext {
    pub tenant: TenantScope,
    pub memory_limit_bytes: usize,
    pub timeout: Duration,
    pub cancel: CancellationToken,
    pub max_result_rows: usize,
    pub freshness_requirement: Option<Duration>,
}

impl Default for QueryContext {
    fn default() -> Self {
        Self {
            tenant: TenantScope::default(),
            memory_limit_bytes: 256 * 1024 * 1024,
            timeout: Duration::from_secs(30),
            cancel: CancellationToken::new(),
            max_result_rows: 10_000,
            freshness_requirement: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct QueryResult {
    pub batches: Vec<RecordBatch>,
    pub meta: QueryMeta,
}

/// Engine-neutral planning/execution metadata. Contains no SQL text, literals
/// or row values.
#[derive(Debug, Clone, PartialEq)]
pub struct QueryMeta {
    pub engine: String,
    pub plan_strategy: String,
    pub manifest_epoch: Option<i64>,
    pub visible_blocks: u64,
    pub scanned_blocks: u64,
    pub pruned_blocks: u64,
    pub row_groups_total: u64,
    pub row_groups_scanned: u64,
    pub row_groups_pruned: u64,
    pub bytes_read: u64,
    pub rows_scanned: u64,
    pub pg_rows_scanned: u64,
    pub projected_columns: Vec<String>,
    pub projections_used: Vec<String>,
    pub as_of: DateTime<Utc>,
    pub age_seconds: f64,
    pub live_tail_merged: bool,
    pub degraded: bool,
}

#[derive(Debug, Clone)]
pub struct PlanExplain {
    pub engine: String,
    pub logical_plan: String,
    pub physical_plan: String,
    pub meta: QueryMeta,
}

#[derive(Debug, Clone)]
pub(crate) struct ProviderOptions {
    pub(crate) max_pg_scan_rows: usize,
    pub(crate) batch_rows: usize,
    pub(crate) statement_timeout_ms: u64,
    pub(crate) cancellation: CancellationToken,
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

    use std::sync::Arc;

    use chrono::Utc;

    use super::*;

    fn stub_meta() -> QueryMeta {
        QueryMeta {
            engine: "stub".to_string(),
            plan_strategy: "empty".to_string(),
            manifest_epoch: None,
            visible_blocks: 0,
            scanned_blocks: 0,
            pruned_blocks: 0,
            row_groups_total: 0,
            row_groups_scanned: 0,
            row_groups_pruned: 0,
            bytes_read: 0,
            rows_scanned: 0,
            pg_rows_scanned: 0,
            projected_columns: Vec::new(),
            projections_used: Vec::new(),
            as_of: Utc::now(),
            age_seconds: 0.0,
            live_tail_merged: false,
            degraded: false,
        }
    }

    struct StubEngine;

    #[async_trait]
    impl AnalyticsEngine for StubEngine {
        async fn query(
            &self,
            _plan: AnalyticsQuery,
            _ctx: &QueryContext,
        ) -> Result<QueryResult, AnalyticsError> {
            Ok(QueryResult {
                batches: Vec::new(),
                meta: stub_meta(),
            })
        }

        async fn explain(&self, _plan: &AnalyticsQuery) -> Result<PlanExplain, AnalyticsError> {
            Ok(PlanExplain {
                engine: "stub".to_string(),
                logical_plan: "stub".to_string(),
                physical_plan: "stub".to_string(),
                meta: stub_meta(),
            })
        }
    }

    #[tokio::test]
    async fn engine_trait_can_be_swapped_and_validates_before_storage() {
        let engine: Arc<dyn AnalyticsEngine> = Arc::new(StubEngine);
        let result = engine
            .query(AnalyticsQuery::sql("SELECT 1"), &QueryContext::default())
            .await
            .unwrap();
        assert!(result.batches.is_empty());
        assert_eq!(result.meta.engine, "stub");
        let explain = engine.explain(&AnalyticsQuery::sql("SELECT 1")).await.unwrap();
        assert_eq!(explain.engine, "stub");

        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://openengage:oe_test_pass@127.0.0.1:1/postgres")
            .unwrap();
        let datafusion: Arc<dyn AnalyticsEngine> = Arc::new(DataFusionEngine::new(pool));
        let error = datafusion
            .query(AnalyticsQuery::sql("  "), &QueryContext::default())
            .await
            .unwrap_err();
        assert_eq!(error.code(), "analytics.invalid_query");

        let mut ctx = QueryContext::default();
        ctx.memory_limit_bytes = 0;
        let error = datafusion
            .query(AnalyticsQuery::sql("SELECT 1"), &ctx)
            .await
            .unwrap_err();
        assert_eq!(error.code(), "analytics.invalid_context");

        let ctx = QueryContext::default();
        ctx.cancel.cancel();
        let error = datafusion
            .query(AnalyticsQuery::sql("SELECT 1"), &ctx)
            .await
            .unwrap_err();
        assert_eq!(error.code(), "analytics.cancelled");
        assert!(!error.is_retryable());
        assert!(AnalyticsError::Timeout {
            code: "analytics.query_timeout"
        }
        .is_retryable());
    }
}
