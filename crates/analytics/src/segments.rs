//! Columnar/DataFusion segmentation evaluator.
//!
//! Evaluates compiled segmentation plans and event sequences over immutable
//! blocks with predicate pushdown, merged with the uncompacted event log at one
//! snapshot timestamp. All resource use is bounded and cancellable; SQL stays
//! behind the storage snapshot helpers.

use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use arrow_array::{
    Array, FixedSizeBinaryArray, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use chrono::{DateTime, TimeDelta, Utc};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::{col, lit, Expr};
use datafusion::physical_plan::execute_stream;
use open_engage_domain::{
    AttributeOp, EventCountOp, EventFilter, EventPredicate, FilterOp, LogicalPlan,
};
use open_engage_storage::analytics_read::AnalyticsSnapshot;
use open_engage_storage::segments::{
    Candidates, ColumnarCandidateRow, ColumnarEventRow, ColumnarLogQuery,
};
use serde_json::{Number, Value};
use sqlx::PgPool;
use uuid::Uuid;

use crate::datafusion::{
    build_session, check_freshness, next_batch_with_cancel, validate_config, validate_context,
};
use crate::error::{map_datafusion_error, AnalyticsError};
use crate::metrics::QueryMetrics;
use crate::{DataFusionEngineConfig, QueryContext};

const DEFAULT_SEQUENCE_SCAN_MULTIPLIER: usize = 100;

/// Set of matched candidate user ids in deterministic order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HitSet {
    users: BTreeSet<String>,
}

impl HitSet {
    pub fn new() -> Self {
        Self::default()
    }

    fn insert(&mut self, user_id: String) {
        self.users.insert(user_id);
    }

    pub fn contains(&self, user_id: &str) -> bool {
        self.users.contains(user_id)
    }

    pub fn len(&self) -> usize {
        self.users.len()
    }

    pub fn is_empty(&self) -> bool {
        self.users.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = &String> {
        self.users.iter()
    }

    pub fn into_users(self) -> BTreeSet<String> {
        self.users
    }
}

/// One candidate row evaluated against one or more compiled plans.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnarEvaluation {
    pub user_id: String,
    pub epoch: i64,
    pub matched: Vec<bool>,
}

/// Preview input plus planned match flag, matching the SQL preview row shape.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnarPreviewRow {
    pub user_id: String,
    pub attributes: Option<Value>,
    pub email_hash: Option<Vec<u8>>,
    pub phone_hash: Option<Vec<u8>>,
    pub marketing_consents: [Option<String>; 5],
    pub has_active_device: bool,
    pub epoch: i64,
    pub matched: bool,
}

/// One ordered event step in a sequence predicate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SequenceStep {
    pub event: String,
    pub filters: Vec<EventFilter>,
}

/// Ordered sequence predicate confined to one trailing window.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SequencePredicate {
    pub steps: Vec<SequenceStep>,
    pub window_secs: i64,
}

/// One event considered by a sequence predicate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SequenceEvent {
    pub occurred_at: DateTime<Utc>,
    pub event_id: Uuid,
    pub event_type: String,
    pub properties: Option<Value>,
}

/// Columnar segmentation evaluator sharing one snapshot per evaluation call.
#[derive(Debug, Clone)]
pub struct ColumnarPredicateEvaluator {
    pool: PgPool,
    config: DataFusionEngineConfig,
}

impl ColumnarPredicateEvaluator {
    pub fn new(pool: PgPool) -> Self {
        Self::with_config(pool, DataFusionEngineConfig::default())
    }

    pub fn with_config(pool: PgPool, config: DataFusionEngineConfig) -> Self {
        Self { pool, config }
    }

    pub async fn eval(
        &self,
        plan: &LogicalPlan,
        candidates: Candidates<'_>,
    ) -> Result<HitSet, AnalyticsError> {
        self.eval_with_context(plan, candidates, &QueryContext::default())
            .await
    }

    pub async fn eval_with_context(
        &self,
        plan: &LogicalPlan,
        candidates: Candidates<'_>,
        ctx: &QueryContext,
    ) -> Result<HitSet, AnalyticsError> {
        let rows = self.evaluate_with_context(&[plan], candidates, ctx).await?;
        let mut hits = HitSet::new();
        for row in rows {
            if row.matched.first().copied().unwrap_or(false) {
                hits.insert(row.user_id);
            }
        }
        Ok(hits)
    }

    pub async fn evaluate(
        &self,
        plans: &[&LogicalPlan],
        candidates: Candidates<'_>,
    ) -> Result<Vec<ColumnarEvaluation>, AnalyticsError> {
        self.evaluate_with_context(plans, candidates, &QueryContext::default())
            .await
    }

    pub async fn evaluate_with_context(
        &self,
        plans: &[&LogicalPlan],
        candidates: Candidates<'_>,
        ctx: &QueryContext,
    ) -> Result<Vec<ColumnarEvaluation>, AnalyticsError> {
        validate_config(&self.config)?;
        validate_context(ctx)?;
        check_cancel(ctx)?;
        run_with_timeout(ctx, self.evaluate_inner(plans, candidates, ctx)).await
    }

    pub async fn preview(
        &self,
        plan: &LogicalPlan,
        limit: i64,
    ) -> Result<Vec<ColumnarPreviewRow>, AnalyticsError> {
        self.preview_with_context(plan, limit, &QueryContext::default())
            .await
    }

    pub async fn preview_with_context(
        &self,
        plan: &LogicalPlan,
        limit: i64,
        ctx: &QueryContext,
    ) -> Result<Vec<ColumnarPreviewRow>, AnalyticsError> {
        validate_config(&self.config)?;
        validate_context(ctx)?;
        check_cancel(ctx)?;
        if limit < 0 {
            return Err(AnalyticsError::validation(
                "analytics.invalid_limit",
                "limit must not be negative",
            ));
        }
        run_with_timeout(ctx, self.preview_inner(plan, limit, ctx)).await
    }

    pub async fn eval_sequence(
        &self,
        predicate: &SequencePredicate,
        candidates: Candidates<'_>,
    ) -> Result<HitSet, AnalyticsError> {
        self.eval_sequence_with_context(predicate, candidates, &QueryContext::default())
            .await
    }

    pub async fn eval_sequence_with_context(
        &self,
        predicate: &SequencePredicate,
        candidates: Candidates<'_>,
        ctx: &QueryContext,
    ) -> Result<HitSet, AnalyticsError> {
        validate_config(&self.config)?;
        validate_context(ctx)?;
        check_cancel(ctx)?;
        validate_sequence_predicate(predicate)?;
        if predicate.steps.is_empty() {
            return Ok(HitSet::new());
        }
        run_with_timeout(ctx, self.eval_sequence_inner(predicate, candidates, ctx)).await
    }

    async fn evaluate_inner(
        &self,
        plans: &[&LogicalPlan],
        candidates: Candidates<'_>,
        ctx: &QueryContext,
    ) -> Result<Vec<ColumnarEvaluation>, AnalyticsError> {
        let snapshot = open_snapshot(&self.pool, &self.config, ctx).await?;
        let timeout_ms = statement_timeout_ms(ctx);
        let now = snapshot
            .transaction_timestamp()
            .await
            .map_err(AnalyticsError::from_read_error)?;
        check_cancel(ctx)?;
        let event_preds = collect_event_predicates(plans);
        let consent_keys = collect_consent_keys(plans);
        let mut budget = MemoryBudget::new(ctx.memory_limit_bytes);
        let candidate_rows = snapshot
            .columnar_candidates(
                candidates,
                &consent_keys,
                self.config.max_pg_scan_rows,
                timeout_ms,
            )
            .await
            .map_err(AnalyticsError::from_read_error)?;
        check_cancel(ctx)?;
        account_candidates(&mut budget, &candidate_rows)?;

        let (member_roots, scan) = if event_preds.is_empty() || candidate_rows.is_empty() {
            (HashMap::new(), ScanOutcome::default())
        } else {
            let event_types = unique_event_types(&event_preds);
            let include_properties = event_preds.iter().any(|pred| !pred.filters.is_empty());
            let max_window = event_preds
                .iter()
                .map(|pred| pred.window_secs)
                .max()
                .unwrap_or(0);
            self.load_member_events(
                &snapshot,
                now,
                candidates,
                event_types,
                max_window,
                include_properties,
                ctx,
                timeout_ms,
                &mut budget,
            )
            .await?
        };
        check_cancel(ctx)?;

        let counts = count_plan_events(
            &candidate_rows,
            &event_preds,
            &member_roots,
            &scan.rows,
            now,
            &mut budget,
        )?;
        let consent_index: HashMap<(&str, &str), usize> = consent_keys
            .iter()
            .enumerate()
            .map(|(index, (channel, purpose))| {
                ((channel.as_str(), purpose.as_str()), index)
            })
            .collect();

        let mut evaluations = Vec::with_capacity(candidate_rows.len());
        for (index, row) in candidate_rows.into_iter().enumerate() {
            let counts_row = counts.get(index).map(Vec::as_slice);
            let matched = plans
                .iter()
                .map(|plan| {
                    eval_plan(
                        plan,
                        row.attributes.as_ref(),
                        &row.consents,
                        &consent_index,
                        counts_row,
                        &event_preds,
                    )
                })
                .collect();
            evaluations.push(ColumnarEvaluation {
                user_id: row.user_id,
                epoch: row.epoch,
                matched,
            });
        }
        let hits = evaluations
            .iter()
            .filter(|row| row.matched.iter().any(|matched| *matched))
            .count();
        tracing::debug!(
            target: "open_engage_analytics",
            candidates = evaluations.len(),
            hits,
            predicates = event_preds.len(),
            log_rows = scan.log_rows,
            block_rows = scan.block_rows,
            events = scan.rows.len(),
            "columnar segment evaluation completed"
        );
        Ok(evaluations)
    }

    async fn preview_inner(
        &self,
        plan: &LogicalPlan,
        limit: i64,
        ctx: &QueryContext,
    ) -> Result<Vec<ColumnarPreviewRow>, AnalyticsError> {
        let snapshot = open_snapshot(&self.pool, &self.config, ctx).await?;
        let timeout_ms = statement_timeout_ms(ctx);
        let now = snapshot
            .transaction_timestamp()
            .await
            .map_err(AnalyticsError::from_read_error)?;
        check_cancel(ctx)?;
        let plans = [plan];
        let event_preds = collect_event_predicates(&plans);
        let consent_keys = collect_consent_keys(&plans);
        let mut budget = MemoryBudget::new(ctx.memory_limit_bytes);
        let candidate_rows = snapshot
            .columnar_candidates(
                Candidates::Preview(limit),
                &consent_keys,
                self.config.max_pg_scan_rows,
                timeout_ms,
            )
            .await
            .map_err(AnalyticsError::from_read_error)?;
        check_cancel(ctx)?;
        account_candidates(&mut budget, &candidate_rows)?;

        let (member_roots, scan) = if event_preds.is_empty() || candidate_rows.is_empty() {
            (HashMap::new(), ScanOutcome::default())
        } else {
            let event_types = unique_event_types(&event_preds);
            let include_properties = event_preds.iter().any(|pred| !pred.filters.is_empty());
            let max_window = event_preds
                .iter()
                .map(|pred| pred.window_secs)
                .max()
                .unwrap_or(0);
            self.load_member_events(
                &snapshot,
                now,
                Candidates::Preview(limit),
                event_types,
                max_window,
                include_properties,
                ctx,
                timeout_ms,
                &mut budget,
            )
            .await?
        };
        check_cancel(ctx)?;

        let counts = count_plan_events(
            &candidate_rows,
            &event_preds,
            &member_roots,
            &scan.rows,
            now,
            &mut budget,
        )?;
        let consent_index: HashMap<(&str, &str), usize> = consent_keys
            .iter()
            .enumerate()
            .map(|(index, (channel, purpose))| {
                ((channel.as_str(), purpose.as_str()), index)
            })
            .collect();

        let mut rows = Vec::with_capacity(candidate_rows.len());
        let mut matched_count = 0usize;
        for (index, row) in candidate_rows.into_iter().enumerate() {
            let counts_row = counts.get(index).map(Vec::as_slice);
            let matched = eval_plan(
                plan,
                row.attributes.as_ref(),
                &row.consents,
                &consent_index,
                counts_row,
                &event_preds,
            );
            if matched {
                matched_count += 1;
            }
            rows.push(ColumnarPreviewRow {
                user_id: row.user_id,
                attributes: row.attributes,
                email_hash: row.email_hash,
                phone_hash: row.phone_hash,
                marketing_consents: row.marketing_consents,
                has_active_device: row.has_active_device,
                epoch: row.epoch,
                matched,
            });
        }
        tracing::debug!(
            target: "open_engage_analytics",
            candidates = rows.len(),
            hits = matched_count,
            predicates = event_preds.len(),
            log_rows = scan.log_rows,
            block_rows = scan.block_rows,
            events = scan.rows.len(),
            "columnar segment preview completed"
        );
        Ok(rows)
    }

    async fn eval_sequence_inner(
        &self,
        predicate: &SequencePredicate,
        candidates: Candidates<'_>,
        ctx: &QueryContext,
    ) -> Result<HitSet, AnalyticsError> {
        let snapshot = open_snapshot(&self.pool, &self.config, ctx).await?;
        let timeout_ms = statement_timeout_ms(ctx);
        let now = snapshot
            .transaction_timestamp()
            .await
            .map_err(AnalyticsError::from_read_error)?;
        check_cancel(ctx)?;
        let mut budget = MemoryBudget::new(ctx.memory_limit_bytes);
        let candidate_rows = snapshot
            .columnar_candidates(
                candidates,
                &[],
                self.config.max_pg_scan_rows,
                timeout_ms,
            )
            .await
            .map_err(AnalyticsError::from_read_error)?;
        check_cancel(ctx)?;
        account_candidates(&mut budget, &candidate_rows)?;

        let (member_roots, scan) = if candidate_rows.is_empty() {
            (HashMap::new(), ScanOutcome::default())
        } else {
            let mut event_types = Vec::new();
            for step in &predicate.steps {
                if !event_types.iter().any(|event| event == &step.event) {
                    event_types.push(step.event.clone());
                }
            }
            let include_properties = predicate
                .steps
                .iter()
                .any(|step| !step.filters.is_empty());
            self.load_member_events(
                &snapshot,
                now,
                candidates,
                event_types,
                predicate.window_secs,
                include_properties,
                ctx,
                timeout_ms,
                &mut budget,
            )
            .await?
        };
        check_cancel(ctx)?;

        let root_index: HashMap<&str, usize> = candidate_rows
            .iter()
            .enumerate()
            .map(|(index, row)| (row.user_id.as_str(), index))
            .collect();
        let mut timelines: HashMap<usize, Vec<SequenceEvent>> = HashMap::new();
        for (event, _) in scan.rows.values() {
            let Some(roots) = member_roots.get(&event.user_id) else {
                continue;
            };
            for root in roots {
                let Some(&index) = root_index.get(root.as_str()) else {
                    continue;
                };
                let Some(candidate) = candidate_rows.get(index) else {
                    continue;
                };
                if candidate.attributes.is_none() {
                    continue;
                }
                let new_entry = !timelines.contains_key(&index);
                let size = sequence_event_memory(event).saturating_add(if new_entry { 64 } else { 0 });
                budget.consume(size)?;
                timelines.entry(index).or_default().push(SequenceEvent {
                    occurred_at: event.occurred_at,
                    event_id: event.event_id,
                    event_type: event.event_type.clone(),
                    properties: event.properties.clone(),
                });
            }
        }

        let mut hits = HitSet::new();
        for (index, row) in candidate_rows.iter().enumerate() {
            if row.attributes.is_none() {
                continue;
            }
            let Some(events) = timelines.get(&index) else {
                continue;
            };
            if matches_sequence(predicate, events, now) {
                hits.insert(row.user_id.clone());
            }
        }
        tracing::debug!(
            target: "open_engage_analytics",
            candidates = candidate_rows.len(),
            hits = hits.len(),
            steps = predicate.steps.len(),
            log_rows = scan.log_rows,
            block_rows = scan.block_rows,
            events = scan.rows.len(),
            "columnar sequence evaluation completed"
        );
        Ok(hits)
    }

    #[allow(clippy::too_many_arguments)]
    async fn load_member_events(
        &self,
        snapshot: &AnalyticsSnapshot,
        now: DateTime<Utc>,
        candidates: Candidates<'_>,
        event_types: Vec<String>,
        max_window: i64,
        include_properties: bool,
        ctx: &QueryContext,
        timeout_ms: u64,
        budget: &mut MemoryBudget,
    ) -> Result<(HashMap<String, Vec<String>>, ScanOutcome), AnalyticsError> {
        if event_types.is_empty() {
            return Ok((HashMap::new(), ScanOutcome::default()));
        }
        let groups = snapshot
            .columnar_group_members(candidates, self.config.max_pg_scan_rows, timeout_ms)
            .await
            .map_err(AnalyticsError::from_read_error)?;
        check_cancel(ctx)?;
        let member_roots = build_member_roots(&groups, budget)?;
        if member_roots.is_empty() {
            return Ok((member_roots, ScanOutcome::default()));
        }
        let mut member_ids: Vec<String> = member_roots.keys().cloned().collect();
        member_ids.sort();
        let scan = self
            .scan_events(
                snapshot,
                now,
                &member_ids,
                &member_roots,
                &event_types,
                max_window,
                include_properties,
                ctx,
                timeout_ms,
                budget,
            )
            .await?;
        Ok((member_roots, scan))
    }

    #[allow(clippy::too_many_arguments)]
    async fn scan_events(
        &self,
        snapshot: &AnalyticsSnapshot,
        now: DateTime<Utc>,
        member_ids: &[String],
        member_roots: &HashMap<String, Vec<String>>,
        event_types: &[String],
        max_window: i64,
        include_properties: bool,
        ctx: &QueryContext,
        timeout_ms: u64,
        budget: &mut MemoryBudget,
    ) -> Result<ScanOutcome, AnalyticsError> {
        let cap = self
            .config
            .max_pg_scan_rows
            .saturating_mul(DEFAULT_SEQUENCE_SCAN_MULTIPLIER)
            .max(1);
        let cap_u64 = u64::try_from(cap).unwrap_or(u64::MAX);
        let after = window_start(now, max_window);
        let until = now;
        let page_limit = self.config.max_block_batch_rows.max(1);
        let mut events: HashMap<(i64, Uuid), (ColumnarEventRow, usize)> = HashMap::new();
        let mut log_rows = 0u64;
        let mut block_rows = 0u64;

        let mut cursor: Option<(DateTime<Utc>, Uuid)> = None;
        loop {
            check_cancel(ctx)?;
            let remaining = cap_u64.saturating_sub(log_rows);
            let wanted = usize::try_from(remaining.saturating_add(1))
                .unwrap_or(usize::MAX)
                .min(page_limit)
                .max(1);
            let query = ColumnarLogQuery {
                user_ids: member_ids,
                event_types,
                after: after.clone(),
                until: until.clone(),
                cursor: cursor.clone(),
                include_properties,
                limit: wanted,
            };
            let page = snapshot
                .columnar_log_page(&query, timeout_ms)
                .await
                .map_err(AnalyticsError::from_read_error)?;
            check_cancel(ctx)?;
            if page.is_empty() {
                break;
            }
            let returned = page.len();
            let last = page
                .last()
                .map(|row| (row.occurred_at.clone(), row.event_id));
            log_rows = log_rows.saturating_add(u64::try_from(returned).unwrap_or(u64::MAX));
            if log_rows > cap_u64 {
                return Err(scan_limit_exceeded());
            }
            for row in page {
                insert_event(&mut events, budget, row)?;
            }
            cursor = last;
            if returned < wanted {
                break;
            }
        }

        if !snapshot.visible_blocks().is_empty() && !member_ids.is_empty() && !event_types.is_empty()
        {
            let metrics = Arc::new(QueryMetrics::default());
            let session = build_session(&self.config, ctx, snapshot.clone(), Arc::clone(&metrics))?;
            check_cancel(ctx)?;
            let dataframe = session
                .table("events")
                .await
                .map_err(|error| map_datafusion_error(&error))?;
            let filter = build_block_filter(event_types, after.clone(), until.clone());
            let dataframe = dataframe
                .filter(filter)
                .map_err(|error| map_datafusion_error(&error))?;
            let columns: Vec<&str> = if include_properties {
                vec![
                    "event_id",
                    "occurred_at",
                    "event_type",
                    "customer_id",
                    "properties",
                ]
            } else {
                vec!["event_id", "occurred_at", "event_type", "customer_id"]
            };
            let dataframe = dataframe
                .select_columns(&columns)
                .map_err(|error| map_datafusion_error(&error))?;
            let physical = dataframe
                .create_physical_plan()
                .await
                .map_err(|error| map_datafusion_error(&error))?;
            let task_ctx = Arc::new(dataframe.task_ctx());
            let mut stream = execute_stream(physical, task_ctx)
                .map_err(|error| map_datafusion_error(&error))?;
            loop {
                check_cancel(ctx)?;
                let Some(batch) = next_batch_with_cancel(&mut stream, &ctx.cancel).await? else {
                    break;
                };
                check_cancel(ctx)?;
                let rows = u64::try_from(batch.num_rows()).unwrap_or(u64::MAX);
                block_rows = block_rows.saturating_add(rows);
                if log_rows.saturating_add(block_rows) > cap_u64
                    || metrics.rows_scanned() > cap_u64
                {
                    return Err(scan_limit_exceeded());
                }
                if batch.num_rows() > 0 {
                    decode_block_batch(
                        &batch,
                        member_roots,
                        include_properties,
                        &mut events,
                        budget,
                    )?;
                }
            }
            if log_rows.saturating_add(block_rows) > cap_u64 || metrics.rows_scanned() > cap_u64 {
                return Err(scan_limit_exceeded());
            }
        }

        Ok(ScanOutcome {
            rows: events,
            log_rows,
            block_rows,
        })
    }
}

#[derive(Default)]
struct ScanOutcome {
    rows: HashMap<(i64, Uuid), (ColumnarEventRow, usize)>,
    log_rows: u64,
    block_rows: u64,
}

struct MemoryBudget {
    used: usize,
    limit: usize,
}

impl MemoryBudget {
    fn new(limit: usize) -> Self {
        Self { used: 0, limit }
    }

    fn consume(&mut self, amount: usize) -> Result<(), AnalyticsError> {
        let next = self.used.saturating_add(amount);
        if next > self.limit {
            return Err(resource_exhausted());
        }
        self.used = next;
        Ok(())
    }

    fn replace(&mut self, previous: usize, next: usize) -> Result<(), AnalyticsError> {
        let used = self.used.saturating_sub(previous);
        let next_used = used.saturating_add(next);
        if next_used > self.limit {
            return Err(resource_exhausted());
        }
        self.used = next_used;
        Ok(())
    }
}

fn resource_exhausted() -> AnalyticsError {
    AnalyticsError::ResourceExhausted {
        code: "analytics.resource_exhausted",
        detail: "columnar evaluation exceeded the configured memory bound".to_string(),
    }
}

fn scan_limit_exceeded() -> AnalyticsError {
    AnalyticsError::validation(
        "analytics.scan_limit_exceeded",
        "event source scan exceeded the configured row bound",
    )
}

fn invalid_result() -> AnalyticsError {
    AnalyticsError::Storage {
        code: "analytics.invalid_result",
        retryable: false,
    }
}

fn check_cancel(ctx: &QueryContext) -> Result<(), AnalyticsError> {
    if ctx.cancel.is_cancelled() {
        return Err(AnalyticsError::cancelled());
    }
    Ok(())
}

async fn run_with_timeout<T>(
    ctx: &QueryContext,
    future: impl std::future::Future<Output = Result<T, AnalyticsError>>,
) -> Result<T, AnalyticsError> {
    match tokio::time::timeout(ctx.timeout, future).await {
        Ok(result) => result,
        Err(_) => Err(AnalyticsError::Timeout {
            code: "analytics.query_timeout",
        }),
    }
}

fn statement_timeout_ms(ctx: &QueryContext) -> u64 {
    u64::try_from(ctx.timeout.as_millis())
        .unwrap_or(u64::MAX)
        .max(1)
}

async fn open_snapshot(
    pool: &PgPool,
    config: &DataFusionEngineConfig,
    ctx: &QueryContext,
) -> Result<AnalyticsSnapshot, AnalyticsError> {
    let snapshot = AnalyticsSnapshot::open(pool, &config.manifest_scope)
        .await
        .map_err(AnalyticsError::from_read_error)?;
    check_cancel(ctx)?;
    check_freshness(&snapshot, ctx)?;
    Ok(snapshot)
}

fn validate_sequence_predicate(predicate: &SequencePredicate) -> Result<(), AnalyticsError> {
    if predicate.window_secs <= 0 || TimeDelta::try_seconds(predicate.window_secs).is_none() {
        return Err(AnalyticsError::validation(
            "analytics.invalid_predicate",
            "sequence window must be positive",
        ));
    }
    Ok(())
}

fn window_start(now: DateTime<Utc>, window_secs: i64) -> DateTime<Utc> {
    match TimeDelta::try_seconds(window_secs) {
        Some(delta) => match now.checked_sub_signed(delta) {
            Some(start) => start,
            None if window_secs >= 0 => DateTime::<Utc>::MIN_UTC,
            None => DateTime::<Utc>::MAX_UTC,
        },
        None if window_secs >= 0 => DateTime::<Utc>::MIN_UTC,
        None => DateTime::<Utc>::MAX_UTC,
    }
}

fn collect_event_predicates(plans: &[&LogicalPlan]) -> Vec<EventPredicate> {
    let mut out = Vec::new();
    for plan in plans {
        collect_event_predicates_node(plan, &mut out);
    }
    out
}

fn collect_event_predicates_node(node: &LogicalPlan, out: &mut Vec<EventPredicate>) {
    match node {
        LogicalPlan::EventCount { predicate, .. } => {
            if !out.contains(predicate) {
                out.push(predicate.clone());
            }
        }
        LogicalPlan::And(children) | LogicalPlan::Or(children) => {
            for child in children {
                collect_event_predicates_node(child, out);
            }
        }
        LogicalPlan::Not(child) => collect_event_predicates_node(child, out),
        _ => {}
    }
}

fn collect_consent_keys(plans: &[&LogicalPlan]) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for plan in plans {
        collect_consent_keys_node(plan, &mut out);
    }
    out
}

fn collect_consent_keys_node(node: &LogicalPlan, out: &mut Vec<(String, String)>) {
    match node {
        LogicalPlan::ConsentFilter {
            channel, purpose, ..
        } => {
            let key = (channel.clone(), purpose.clone());
            if !out.contains(&key) {
                out.push(key);
            }
        }
        LogicalPlan::And(children) | LogicalPlan::Or(children) => {
            for child in children {
                collect_consent_keys_node(child, out);
            }
        }
        LogicalPlan::Not(child) => collect_consent_keys_node(child, out),
        _ => {}
    }
}

fn unique_event_types(predicates: &[EventPredicate]) -> Vec<String> {
    let mut out = Vec::new();
    for predicate in predicates {
        if !out.iter().any(|event| event == &predicate.event) {
            out.push(predicate.event.clone());
        }
    }
    out
}

fn build_member_roots(
    groups: &[open_engage_storage::segments::ColumnarGroupMember],
    budget: &mut MemoryBudget,
) -> Result<HashMap<String, Vec<String>>, AnalyticsError> {
    let mut map: HashMap<String, Vec<String>> = HashMap::new();
    for edge in groups {
        budget.consume(
            edge.root_id
                .len()
                .saturating_add(edge.member_id.len())
                .saturating_add(64),
        )?;
        let roots = map.entry(edge.member_id.clone()).or_default();
        if !roots.iter().any(|root| root == &edge.root_id) {
            roots.push(edge.root_id.clone());
        }
    }
    Ok(map)
}

fn account_candidates(
    budget: &mut MemoryBudget,
    rows: &[ColumnarCandidateRow],
) -> Result<(), AnalyticsError> {
    for row in rows {
        let mut size = 128usize.saturating_add(row.user_id.len());
        if let Some(attributes) = &row.attributes {
            size = size.saturating_add(value_memory_size(attributes));
        }
        if let Some(hash) = &row.email_hash {
            size = size.saturating_add(hash.len());
        }
        if let Some(hash) = &row.phone_hash {
            size = size.saturating_add(hash.len());
        }
        for consent in &row.consents {
            if let Some(text) = consent {
                size = size.saturating_add(text.len());
            }
        }
        for consent in &row.marketing_consents {
            if let Some(text) = consent {
                size = size.saturating_add(text.len());
            }
        }
        budget.consume(size)?;
    }
    Ok(())
}

fn value_memory_size(value: &Value) -> usize {
    match value {
        Value::Null | Value::Bool(_) => 16,
        Value::Number(_) => 24,
        Value::String(text) => 24usize.saturating_add(text.len()),
        Value::Array(items) => items.iter().fold(24usize, |total, item| {
            total
                .saturating_add(24)
                .saturating_add(value_memory_size(item))
        }),
        Value::Object(map) => map.iter().fold(24usize, |total, (key, item)| {
            total
                .saturating_add(24)
                .saturating_add(key.len())
                .saturating_add(value_memory_size(item))
        }),
    }
}

fn event_memory(row: &ColumnarEventRow) -> usize {
    let properties = row
        .properties
        .as_ref()
        .map(value_memory_size)
        .unwrap_or(0);
    96usize
        .saturating_add(row.user_id.len())
        .saturating_add(row.event_type.len())
        .saturating_add(properties)
}

fn sequence_event_memory(row: &ColumnarEventRow) -> usize {
    let properties = row
        .properties
        .as_ref()
        .map(value_memory_size)
        .unwrap_or(0);
    64usize
        .saturating_add(row.event_type.len())
        .saturating_add(properties)
}

fn insert_event(
    events: &mut HashMap<(i64, Uuid), (ColumnarEventRow, usize)>,
    budget: &mut MemoryBudget,
    row: ColumnarEventRow,
) -> Result<(), AnalyticsError> {
    let key = (row.occurred_at.timestamp_micros(), row.event_id);
    let size = event_memory(&row);
    let previous = events.get(&key).map(|(_, size)| *size).unwrap_or(0);
    budget.replace(previous, size)?;
    events.insert(key, (row, size));
    Ok(())
}

fn count_plan_events(
    candidates: &[ColumnarCandidateRow],
    predicates: &[EventPredicate],
    member_roots: &HashMap<String, Vec<String>>,
    events: &HashMap<(i64, Uuid), (ColumnarEventRow, usize)>,
    now: DateTime<Utc>,
    budget: &mut MemoryBudget,
) -> Result<Vec<Vec<u64>>, AnalyticsError> {
    if candidates.is_empty() || predicates.is_empty() {
        return Ok(Vec::new());
    }
    let bytes = candidates
        .len()
        .saturating_mul(predicates.len())
        .saturating_mul(8)
        .saturating_add(candidates.len().saturating_mul(24));
    budget.consume(bytes)?;
    let mut counts = vec![vec![0u64; predicates.len()]; candidates.len()];
    let root_index: HashMap<&str, usize> = candidates
        .iter()
        .enumerate()
        .map(|(index, row)| (row.user_id.as_str(), index))
        .collect();
    let starts: Vec<DateTime<Utc>> = predicates
        .iter()
        .map(|predicate| window_start(now, predicate.window_secs))
        .collect();
    for (event, _) in events.values() {
        let Some(roots) = member_roots.get(&event.user_id) else {
            continue;
        };
        for root in roots {
            let Some(&index) = root_index.get(root.as_str()) else {
                continue;
            };
            for (predicate_index, predicate) in predicates.iter().enumerate() {
                let start = starts
                    .get(predicate_index)
                    .copied()
                    .unwrap_or(now);
                if event_matches(event, predicate, start, now) {
                    if let Some(row) = counts.get_mut(index) {
                        if let Some(slot) = row.get_mut(predicate_index) {
                            *slot = slot.saturating_add(1);
                        }
                    }
                }
            }
        }
    }
    Ok(counts)
}

fn event_matches(
    event: &ColumnarEventRow,
    predicate: &EventPredicate,
    start: DateTime<Utc>,
    now: DateTime<Utc>,
) -> bool {
    event.event_type == predicate.event
        && event.occurred_at > start
        && event.occurred_at <= now
        && predicate
            .filters
            .iter()
            .all(|filter| property_filter_matches(event.properties.as_ref(), filter))
}

fn build_block_filter(event_types: &[String], after: DateTime<Utc>, until: DateTime<Utc>) -> Expr {
    let after_scalar = ScalarValue::TimestampMicrosecond(
        Some(after.timestamp_micros()),
        Some("UTC".into()),
    );
    let until_scalar = ScalarValue::TimestampMicrosecond(
        Some(until.timestamp_micros()),
        Some("UTC".into()),
    );
    let range = col("occurred_at")
        .gt(lit(after_scalar))
        .and(col("occurred_at").lt_eq(lit(until_scalar)));
    match event_types {
        [] => range.and(lit(false)),
        [only] => range.and(col("event_type").eq(lit(only.clone()))),
        many => {
            let list = many.iter().map(|event| lit(event.clone())).collect();
            range.and(col("event_type").in_list(list, false))
        }
    }
}

fn decode_block_batch(
    batch: &RecordBatch,
    member_roots: &HashMap<String, Vec<String>>,
    include_properties: bool,
    events: &mut HashMap<(i64, Uuid), (ColumnarEventRow, usize)>,
    budget: &mut MemoryBudget,
) -> Result<(), AnalyticsError> {
    let schema = batch.schema();
    let index_of = |name: &str| schema.index_of(name).map_err(|_| invalid_result());
    let event_ids = downcast_column::<FixedSizeBinaryArray>(batch, index_of("event_id")?)?;
    let occurred_at =
        downcast_column::<TimestampMicrosecondArray>(batch, index_of("occurred_at")?)?;
    let event_types = downcast_column::<StringArray>(batch, index_of("event_type")?)?;
    let customer_ids = downcast_column::<StringArray>(batch, index_of("customer_id")?)?;
    let properties = if include_properties {
        Some(downcast_column::<StringArray>(
            batch,
            index_of("properties")?,
        )?)
    } else {
        None
    };
    for row in 0..batch.num_rows() {
        if customer_ids.is_null(row) {
            continue;
        }
        let user_id = customer_ids.value(row);
        if !member_roots.contains_key(user_id) {
            continue;
        }
        if event_ids.is_null(row) || occurred_at.is_null(row) || event_types.is_null(row) {
            return Err(invalid_result());
        }
        let raw_id = event_ids.value(row);
        let id_bytes: [u8; 16] = raw_id.try_into().map_err(|_| invalid_result())?;
        let occurred = DateTime::from_timestamp_micros(occurred_at.value(row))
            .ok_or_else(invalid_result)?;
        let parsed_properties = match properties {
            Some(values) if !values.is_null(row) => {
                let raw = values.value(row);
                Some(serde_json::from_str::<Value>(raw).map_err(|_| invalid_result())?)
            }
            _ => None,
        };
        let event = ColumnarEventRow {
            occurred_at: occurred,
            event_id: Uuid::from_bytes(id_bytes),
            user_id: user_id.to_string(),
            event_type: event_types.value(row).to_string(),
            properties: parsed_properties,
        };
        insert_event(events, budget, event)?;
    }
    Ok(())
}

fn downcast_column<'a, T: 'static>(
    batch: &'a RecordBatch,
    index: usize,
) -> Result<&'a T, AnalyticsError> {
    batch
        .column(index)
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(invalid_result)
}

fn eval_plan(
    plan: &LogicalPlan,
    attributes: Option<&Value>,
    consents: &[Option<String>],
    consent_index: &HashMap<(&str, &str), usize>,
    counts: Option<&[u64]>,
    event_preds: &[EventPredicate],
) -> bool {
    let Some(attributes) = attributes else {
        return false;
    };
    eval_node(
        plan,
        attributes,
        consents,
        consent_index,
        counts,
        event_preds,
    )
}

fn eval_node(
    node: &LogicalPlan,
    attributes: &Value,
    consents: &[Option<String>],
    consent_index: &HashMap<(&str, &str), usize>,
    counts: Option<&[u64]>,
    event_preds: &[EventPredicate],
) -> bool {
    match node {
        LogicalPlan::ScanProfiles => true,
        LogicalPlan::AttributeFilter { path, op, value } => {
            attribute_matches(attributes, path, *op, value)
        }
        LogicalPlan::ConsentFilter {
            channel,
            purpose,
            status,
        } => {
            let Some(&index) = consent_index.get(&(channel.as_str(), purpose.as_str())) else {
                return false;
            };
            consents
                .get(index)
                .and_then(|value| value.as_deref())
                .is_some_and(|value| value == status.as_str())
        }
        LogicalPlan::EventCount {
            predicate,
            op,
            count,
            ..
        } => {
            let Some(index) = event_preds.iter().position(|item| item == predicate) else {
                return false;
            };
            let value = counts
                .and_then(|values| values.get(index))
                .copied()
                .unwrap_or(0);
            match op {
                EventCountOp::Gte => value >= *count,
                EventCountOp::Lte => value <= *count,
                EventCountOp::Eq => value == *count,
            }
        }
        LogicalPlan::And(children) => {
            !children.is_empty()
                && children.iter().all(|child| {
                    eval_node(
                        child,
                        attributes,
                        consents,
                        consent_index,
                        counts,
                        event_preds,
                    )
                })
        }
        LogicalPlan::Or(children) => {
            !children.is_empty()
                && children.iter().any(|child| {
                    eval_node(
                        child,
                        attributes,
                        consents,
                        consent_index,
                        counts,
                        event_preds,
                    )
                })
        }
        LogicalPlan::Not(child) => !eval_node(
            child,
            attributes,
            consents,
            consent_index,
            counts,
            event_preds,
        ),
    }
}

fn resolve_json_path<'a>(root: &'a Value, path: &str) -> Option<&'a Value> {
    let mut current = root;
    for segment in path.split('.') {
        if segment.is_empty() {
            return None;
        }
        current = match current {
            Value::Object(map) => map.get(segment)?,
            Value::Array(items) => {
                let index = segment.parse::<usize>().ok()?;
                items.get(index)?
            }
            _ => return None,
        };
    }
    Some(current)
}

fn json_present(value: Option<&Value>) -> bool {
    matches!(value, Some(value) if !value.is_null())
}

fn null_or_missing(value: Option<&Value>) -> bool {
    matches!(value, None | Some(Value::Null))
}

fn int_i128(number: &Number) -> Option<i128> {
    number
        .as_i64()
        .map(i128::from)
        .or_else(|| number.as_u64().map(i128::from))
}

fn jsonb_number_eq(left: &Number, right: &Number) -> bool {
    if !left.is_f64() && !right.is_f64() {
        match (int_i128(left), int_i128(right)) {
            (Some(left), Some(right)) => left == right,
            _ => false,
        }
    } else {
        match (left.as_f64(), right.as_f64()) {
            (Some(left), Some(right)) => left == right,
            _ => false,
        }
    }
}

fn jsonb_number_order(left: &Value, right: &Value) -> Option<Ordering> {
    let (Value::Number(left), Value::Number(right)) = (left, right) else {
        return None;
    };
    if !left.is_f64() && !right.is_f64() {
        match (int_i128(left), int_i128(right)) {
            (Some(left), Some(right)) => Some(left.cmp(&right)),
            _ => None,
        }
    } else {
        left.as_f64()?.partial_cmp(&right.as_f64()?)
    }
}

fn jsonb_eq(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Null, Value::Null) => true,
        (Value::Bool(left), Value::Bool(right)) => left == right,
        (Value::String(left), Value::String(right)) => left == right,
        (Value::Number(left), Value::Number(right)) => jsonb_number_eq(left, right),
        (Value::Array(left), Value::Array(right)) => {
            left.len() == right.len()
                && left
                    .iter()
                    .zip(right.iter())
                    .all(|(left, right)| jsonb_eq(left, right))
        }
        (Value::Object(left), Value::Object(right)) => {
            left.len() == right.len()
                && left.iter().all(|(key, value)| {
                    right
                        .get(key)
                        .is_some_and(|other| jsonb_eq(value, other))
                })
        }
        _ => false,
    }
}

fn property_filter_matches(properties: Option<&Value>, filter: &EventFilter) -> bool {
    if filter.property.split('.').any(str::is_empty) {
        return false;
    }
    let resolved = properties.and_then(|root| resolve_json_path(root, &filter.property));
    let present = json_present(resolved);
    match filter.op {
        FilterOp::Exists => filter.value.as_bool().unwrap_or(false) == present,
        FilterOp::Eq => {
            present
                && resolved.is_some_and(|stored| jsonb_eq(stored, &filter.value))
        }
        FilterOp::Neq => {
            present
                && resolved.is_some_and(|stored| !jsonb_eq(stored, &filter.value))
        }
        FilterOp::Gt | FilterOp::Gte | FilterOp::Lt | FilterOp::Lte => {
            if !filter.value.is_number() {
                return false;
            }
            let Some(stored) = resolved else {
                return false;
            };
            let Some(ordering) = jsonb_number_order(stored, &filter.value) else {
                return false;
            };
            match filter.op {
                FilterOp::Gt => ordering == Ordering::Greater,
                FilterOp::Gte => ordering != Ordering::Less,
                FilterOp::Lt => ordering == Ordering::Less,
                FilterOp::Lte => ordering != Ordering::Greater,
                _ => false,
            }
        }
    }
}

fn attribute_matches(attributes: &Value, path: &str, op: AttributeOp, value: &Value) -> bool {
    if path.split('.').any(str::is_empty) {
        return false;
    }
    let resolved = resolve_json_path(attributes, path);
    let present = json_present(resolved);
    match op {
        AttributeOp::Eq => {
            if value.is_null() {
                null_or_missing(resolved)
            } else {
                present
                    && resolved.is_some_and(|stored| attribute_eq(stored, value))
            }
        }
        AttributeOp::Neq => {
            present
                && resolved.is_some_and(|stored| {
                    if value.is_null() {
                        true
                    } else {
                        !attribute_eq(stored, value)
                    }
                })
        }
        AttributeOp::In => {
            let Some(items) = value.as_array() else {
                return false;
            };
            if items.is_empty() || !present {
                return false;
            }
            resolved.is_some_and(|stored| {
                items
                    .iter()
                    .any(|item| attribute_eq(stored, item))
            })
        }
        AttributeOp::Gt | AttributeOp::Gte | AttributeOp::Lt | AttributeOp::Lte => {
            let Some(rhs) = value.as_f64() else {
                return false;
            };
            let Some(lhs) = resolved.and_then(Value::as_f64) else {
                return false;
            };
            match op {
                AttributeOp::Gt => lhs > rhs,
                AttributeOp::Gte => lhs >= rhs,
                AttributeOp::Lt => lhs < rhs,
                AttributeOp::Lte => lhs <= rhs,
                _ => false,
            }
        }
        AttributeOp::Exists => value.as_bool().unwrap_or(true) == present,
        AttributeOp::Contains => {
            let Some(stored) = resolved else {
                return false;
            };
            match stored {
                Value::Array(items) => items.iter().any(|item| attribute_eq(item, value)),
                Value::String(text) => value.as_str().is_some_and(|sub| {
                    if sub.is_empty() {
                        true
                    } else {
                        text.contains(sub)
                    }
                }),
                _ => false,
            }
        }
    }
}

fn attribute_eq(stored: &Value, target: &Value) -> bool {
    if target.is_null() {
        return matches!(stored, Value::Null);
    }
    match target {
        Value::Number(number) if number.is_f64() => {
            let Some(rhs) = number.as_f64() else {
                return false;
            };
            matches!(stored, Value::Number(stored_number) if stored_number.is_f64() && stored_number.as_f64() == Some(rhs))
        }
        Value::Number(number) => {
            let Some(rhs) = int_i128(number) else {
                return false;
            };
            matches!(
                stored,
                Value::Number(stored_number)
                    if !stored_number.is_f64() && int_i128(stored_number) == Some(rhs)
            )
        }
        Value::Array(items) => match stored {
            Value::Array(stored_items) => {
                stored_items.len() == items.len()
                    && stored_items
                        .iter()
                        .zip(items.iter())
                        .all(|(stored, target)| attribute_eq(stored, target))
            }
            _ => false,
        },
        Value::Object(map) => match stored {
            Value::Object(stored_map) => {
                stored_map.len() == map.len()
                    && map.iter().all(|(key, target)| {
                        stored_map
                            .get(key)
                            .is_some_and(|stored| attribute_eq(stored, target))
                    })
            }
            _ => false,
        },
        Value::String(_) | Value::Bool(_) => stored == target,
        Value::Null => true,
    }
}

/// Pure sequence matcher over a sorted-by-time event timeline. The window is
/// `(now - window_secs, now]`; each step consumes one distinct event in order.
pub fn matches_sequence(
    predicate: &SequencePredicate,
    events: &[SequenceEvent],
    now: DateTime<Utc>,
) -> bool {
    if predicate.steps.is_empty() {
        return false;
    }
    let start = window_start(now, predicate.window_secs);
    let mut ordered: Vec<&SequenceEvent> = events
        .iter()
        .filter(|event| event.occurred_at > start && event.occurred_at <= now)
        .collect();
    ordered.sort_by(|left, right| {
        left.occurred_at
            .cmp(&right.occurred_at)
            .then_with(|| left.event_id.cmp(&right.event_id))
    });
    let mut step_index = 0usize;
    for event in ordered {
        let Some(step) = predicate.steps.get(step_index) else {
            break;
        };
        if event.event_type != step.event {
            continue;
        }
        if !step
            .filters
            .iter()
            .all(|filter| property_filter_matches(event.properties.as_ref(), filter))
        {
            continue;
        }
        step_index += 1;
        if step_index == predicate.steps.len() {
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

    use super::*;

    fn filter(property: &str, op: FilterOp, value: Value) -> EventFilter {
        EventFilter {
            property: property.to_string(),
            op,
            value,
        }
    }

    #[test]
    fn property_filters_match_jsonb_semantics() {
        let properties = serde_json::json!({
            "plan": {"tier": "gold", "seats": 3},
            "tags": ["a", "b"],
            "score": 1.0,
            "active": true,
            "missing_null": null
        });
        assert!(property_filter_matches(
            Some(&properties),
            &filter("plan.tier", FilterOp::Eq, serde_json::json!("gold"))
        ));
        assert!(property_filter_matches(
            Some(&properties),
            &filter("plan.seats", FilterOp::Eq, serde_json::json!(3.0))
        ));
        assert!(property_filter_matches(
            Some(&properties),
            &filter("tags.1", FilterOp::Eq, serde_json::json!("b"))
        ));
        assert!(property_filter_matches(
            Some(&properties),
            &filter("missing_null", FilterOp::Exists, serde_json::json!(false))
        ));
        assert!(property_filter_matches(
            Some(&properties),
            &filter("score", FilterOp::Gte, serde_json::json!(1))
        ));
        assert!(!property_filter_matches(
            Some(&properties),
            &filter("plan..tier", FilterOp::Exists, serde_json::json!(false))
        ));
    }

    #[test]
    fn attribute_equality_matches_serde_number_variants() {
        let attributes = serde_json::json!({
            "count": 1,
            "ratio": 1.0,
            "nested": {"items": [1, "two"]},
            "name": "Ada"
        });
        assert!(attribute_matches(
            &attributes,
            "count",
            AttributeOp::Eq,
            &serde_json::json!(1)
        ));
        assert!(!attribute_matches(
            &attributes,
            "count",
            AttributeOp::Eq,
            &serde_json::json!(1.0)
        ));
        assert!(attribute_matches(
            &attributes,
            "ratio",
            AttributeOp::Eq,
            &serde_json::json!(1.00)
        ));
        assert!(attribute_matches(
            &attributes,
            "nested.items",
            AttributeOp::Contains,
            &serde_json::json!("two")
        ));
        assert!(attribute_matches(
            &attributes,
            "name",
            AttributeOp::Contains,
            &serde_json::json!("da")
        ));
        assert!(attribute_matches(
            &attributes,
            "missing",
            AttributeOp::Eq,
            &Value::Null
        ));
    }

    #[test]
    fn sequence_requires_ordered_distinct_events_in_window() {
        let now = DateTime::from_timestamp(1_000, 0).unwrap();
        let predicate = SequencePredicate {
            steps: vec![
                SequenceStep {
                    event: "view".to_string(),
                    filters: vec![],
                },
                SequenceStep {
                    event: "buy".to_string(),
                    filters: vec![filter("currency", FilterOp::Eq, serde_json::json!("EUR"))],
                },
            ],
            window_secs: 100,
        };
        let buy = |id: u128, at: i64, currency: &str| SequenceEvent {
            occurred_at: DateTime::from_timestamp(at, 0).unwrap(),
            event_id: Uuid::from_u128(id),
            event_type: "buy".to_string(),
            properties: Some(serde_json::json!({"currency": currency})),
        };
        let view = SequenceEvent {
            occurred_at: DateTime::from_timestamp(950, 0).unwrap(),
            event_id: Uuid::from_u128(1),
            event_type: "view".to_string(),
            properties: None,
        };
        assert!(matches_sequence(
            &predicate,
            &[buy(2, 960, "EUR"), view.clone()],
            now
        ));
        assert!(!matches_sequence(
            &predicate,
            &[view.clone(), buy(3, 960, "USD")],
            now
        ));
        assert!(!matches_sequence(
            &predicate,
            &[SequenceEvent {
                occurred_at: DateTime::from_timestamp(899, 0).unwrap(),
                event_id: Uuid::from_u128(1),
                event_type: "view".to_string(),
                properties: None,
            }, buy(4, 960, "EUR")],
            now
        ));
    }
}
