use std::collections::{HashMap, HashSet};

use open_engage_contracts::Config;
use open_engage_domain::LogicalPlan;
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{EngineError, Result};
use open_engage_storage::StorageError;
use open_engage_storage::durable::{Failure, RuntimeError};
use open_engage_storage::segments as store;

use super::planned::logical_plan_for_rule;
use super::*;

use super::evaluation::{consents_for, counts_for, load_input};
use super::expiry::{
    expiry_limit, prepare_expiry, refresh_due_for_segment_users, refresh_due_for_users, ExpiryPlan,
};
use super::exports::process_export_jobs;

enum DirtyLease {
    Legacy(Uuid),
    Durable(store::ClaimedDirtyUser),
}

struct DirtyJob {
    dirty: store::DirtyUser,
    lease: DirtyLease,
}

impl DirtyJob {
    /// Durable evaluations fence on the epoch captured with the claim, so an
    /// input written after the claim forces a replay. Legacy keeps its
    /// absence-sweep `NULL` epoch behavior.
    fn expected_epoch(&self, row_epoch: i64) -> Option<i64> {
        match &self.lease {
            DirtyLease::Legacy(_) => (self.dirty.reason != "absence_sweep").then_some(row_epoch),
            DirtyLease::Durable(claim) => Some(claim.epoch),
        }
    }
}

fn settle_durable<T>(result: std::result::Result<T, StorageError>) -> Result<()> {
    match result {
        Ok(_) => Ok(()),
        Err(StorageError::Runtime(RuntimeError::StaleLease { task_id })) => {
            tracing::warn!(task_id, "dirty task lease lost before settlement");
            Ok(())
        }
        Err(error) => Err(error.into()),
    }
}

fn affected_segments<'a>(
    dirty: &store::DirtyUser,
    segments: &'a [store::Segment],
) -> Vec<(&'a store::Segment, &'a Value)> {
    segments
        .iter()
        .filter(|s| dirty.segment_ids.is_empty() || dirty.segment_ids.contains(&s.segment_id))
        .filter(|s| s.membership_origin == "dynamic")
        .filter_map(|s| s.rule.as_ref().map(|r| (s, r)))
        .collect()
}

fn predicate_plan(
    affected: &[(&store::Segment, &Value)],
) -> (Vec<store::EventPredicate>, Vec<(String, String, String)>) {
    let preds: Vec<_> = affected
        .iter()
        .flat_map(|(_, rule)| collect_event_preds(rule))
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    let consent_preds: Vec<_> = affected
        .iter()
        .flat_map(|(_, r)| collect_consent_preds(r))
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    (preds, consent_preds)
}

fn legacy_evaluations<'a>(
    dirty: &'a store::DirtyUser,
    legacy: &[(&store::Segment, &Value)],
    row: &store::EvaluationInput,
    preds: &[store::EventPredicate],
    consent_preds: &[(String, String, String)],
    expected_epoch: Option<i64>,
) -> Vec<store::Evaluation<'a>> {
    let counts = counts_for(preds, row.counts.clone());
    let consents = consents_for(consent_preds, &row.consents);
    legacy
        .iter()
        .map(|(seg, rule)| store::Evaluation {
            segment_id: seg.segment_id,
            user_id: &dirty.user_id,
            rule_version: seg.rule_version,
            matched: row
                .attributes
                .as_ref()
                .is_some_and(|attrs| eval_rule(rule, attrs, &counts, &consents)),
            expected_epoch,
        })
        .collect()
}

struct PreparedSegments<'a> {
    legacy: Vec<(&'a store::Segment, &'a Value)>,
    planned: Vec<(&'a store::Segment, LogicalPlan)>,
    errors: Vec<(Uuid, EngineError)>,
}

impl PreparedSegments<'_> {
    fn error_message(&self) -> String {
        self.errors
            .iter()
            .map(|(segment_id, error)| format!("{segment_id}: {error}"))
            .collect::<Vec<_>>()
            .join("; ")
    }

    fn has_work(&self) -> bool {
        !self.legacy.is_empty() || !self.planned.is_empty()
    }
}

fn prepare_segments<'a>(
    affected: &[(&'a store::Segment, &'a Value)],
    default_mode: EvaluatorMode,
) -> PreparedSegments<'a> {
    let mut prepared = PreparedSegments {
        legacy: Vec::with_capacity(affected.len()),
        planned: Vec::new(),
        errors: Vec::new(),
    };
    for &(segment, rule) in affected {
        match resolve_evaluator_mode(&segment.planner_mode, default_mode) {
            Ok(EvaluatorMode::Legacy) => prepared.legacy.push((segment, rule)),
            Ok(EvaluatorMode::Planned) => match logical_plan_for_rule(rule) {
                Ok(plan) => prepared.planned.push((segment, plan)),
                Err(error) => prepared.errors.push((segment.segment_id, error)),
            },
            Err(error) => prepared.errors.push((segment.segment_id, error)),
        }
    }
    prepared
}

fn planned_evaluations<'a>(
    dirty: &'a store::DirtyUser,
    planned: &[(&store::Segment, LogicalPlan)],
    matched: &[bool],
    expected_epoch: Option<i64>,
) -> Vec<store::Evaluation<'a>> {
    planned
        .iter()
        .enumerate()
        .map(|(index, (segment, _))| store::Evaluation {
            segment_id: segment.segment_id,
            user_id: &dirty.user_id,
            rule_version: segment.rule_version,
            matched: matched.get(index).copied().unwrap_or(false),
            expected_epoch,
        })
        .collect()
}

async fn release_dirty_job(
    pool: &PgPool,
    adapter: &store::DirtyUsers,
    job: &DirtyJob,
    error: &str,
) -> Result<()> {
    match &job.lease {
        DirtyLease::Legacy(lease) => {
            store::release_dirty(pool, &job.dirty.user_id, *lease, error).await?;
        }
        DirtyLease::Durable(claim) => {
            let message = if error.trim().is_empty() {
                "segment evaluation failed"
            } else {
                error
            };
            settle_durable(
                adapter
                    .fail_claimed(pool, claim, Failure::transient(message))
                    .await,
            )?;
        }
    }
    Ok(())
}

async fn apply_prepared_result(
    pool: &PgPool,
    adapter: &store::DirtyUsers,
    job: &DirtyJob,
    evaluations: &[store::Evaluation<'_>],
    prepared: &PreparedSegments<'_>,
) -> Result<()> {
    let dirty = &job.dirty;
    if prepared.errors.is_empty() {
        match &job.lease {
            DirtyLease::Legacy(lease) => {
                store::apply_evaluations(pool, evaluations, Some((&dirty.user_id, *lease)))
                    .await?;
            }
            DirtyLease::Durable(claim) => {
                settle_durable(adapter.apply_claimed(pool, claim, evaluations).await)?;
            }
        }
        return Ok(());
    }
    match &job.lease {
        DirtyLease::Legacy(lease) => {
            let applied = store::apply_evaluations_and_release_dirty(
                pool,
                evaluations,
                &dirty.user_id,
                *lease,
                &prepared.error_message(),
            )
            .await?;
            if applied.is_none() {
                tracing::warn!(
                    user_id = %dirty.user_id,
                    "dirty lease lost before partial compile-error apply"
                );
            }
        }
        DirtyLease::Durable(claim) => {
            settle_durable(
                adapter
                    .apply_claimed_and_fail(
                        pool,
                        claim,
                        evaluations,
                        &prepared.error_message(),
                    )
                    .await,
            )?;
        }
    }
    Ok(())
}

async fn process_dirty_user_prepared(
    pool: &PgPool,
    adapter: &store::DirtyUsers,
    job: &DirtyJob,
    prepared: &PreparedSegments<'_>,
) -> Result<()> {
    let dirty = &job.dirty;
    if !prepared.has_work() {
        if prepared.errors.is_empty() {
            apply_prepared_result(pool, adapter, job, &[], prepared).await?;
        } else {
            release_dirty_job(pool, adapter, job, &prepared.error_message()).await?;
        }
        return Ok(());
    }
    let (preds, consent_preds) = predicate_plan(&prepared.legacy);
    let mut evaluations = Vec::new();
    if !prepared.legacy.is_empty() {
        let row = load_input(pool, &dirty.user_id, &preds, &consent_preds).await?;
        evaluations.extend(legacy_evaluations(
            dirty,
            &prepared.legacy,
            &row,
            &preds,
            &consent_preds,
            job.expected_epoch(row.epoch),
        ));
    }
    if !prepared.planned.is_empty() {
        let plans: Vec<&LogicalPlan> = prepared.planned.iter().map(|(_, plan)| plan).collect();
        let rows = super::planned::evaluate_planned(
            pool,
            store::Candidates::User(&dirty.user_id),
            &plans,
        )
        .await?;
        let row = rows
            .first()
            .ok_or_else(|| EngineError::NotFound("evaluation input missing".into()))?;
        evaluations.extend(planned_evaluations(
            dirty,
            &prepared.planned,
            &row.matched,
            job.expected_epoch(row.epoch),
        ));
    }
    apply_prepared_result(pool, adapter, job, &evaluations, prepared).await
}

const DIRTY_EVAL_CHUNK: usize = 100;

async fn process_ordinary_dirty_chunk(
    pool: &PgPool,
    adapter: &store::DirtyUsers,
    chunk: &[DirtyJob],
    prepared: &PreparedSegments<'_>,
) -> Result<()> {
    if !prepared.has_work() {
        for job in chunk {
            if prepared.errors.is_empty() {
                if let Err(error) = apply_prepared_result(pool, adapter, job, &[], prepared).await {
                    tracing::warn!(%error, "segment evaluation failed");
                    release_dirty_job(pool, adapter, job, &error.to_string()).await?;
                }
            } else {
                release_dirty_job(pool, adapter, job, &prepared.error_message()).await?;
            }
        }
        return Ok(());
    }
    let (preds, consent_preds) = predicate_plan(&prepared.legacy);
    let users: Vec<String> = chunk.iter().map(|j| j.dirty.user_id.clone()).collect();
    let batch: Result<(Vec<store::EvaluationInput>, Vec<store::PlannedEvaluation>)> = async {
        let legacy = if prepared.legacy.is_empty() {
            Vec::new()
        } else {
            store::evaluation_inputs(
                pool,
                store::Candidates::Users(&users),
                &preds,
                &consent_preds,
            )
            .await?
        };
        let planned = if prepared.planned.is_empty() {
            Vec::new()
        } else {
            let plans: Vec<&LogicalPlan> = prepared.planned.iter().map(|(_, plan)| plan).collect();
            super::planned::evaluate_planned(pool, store::Candidates::Users(&users), &plans)
                .await?
        };
        Ok((legacy, planned))
    }
    .await;
    let (legacy_rows, planned_rows) = match batch {
        Ok(rows) => rows,
        Err(error) => {
            tracing::warn!(%error, "segment batch evaluation input failed");
            for job in chunk {
                if let Err(error) = process_dirty_user_prepared(pool, adapter, job, prepared).await
                {
                    tracing::warn!(%error, "segment evaluation failed");
                    release_dirty_job(pool, adapter, job, &error.to_string()).await?;
                }
            }
            return Ok(());
        }
    };
    let mut legacy_by_user: HashMap<String, store::EvaluationInput> = legacy_rows
        .into_iter()
        .map(|row| (row.user_id.clone(), row))
        .collect();
    let mut planned_by_user: HashMap<String, store::PlannedEvaluation> = planned_rows
        .into_iter()
        .map(|row| (row.user_id.clone(), row))
        .collect();
    for job in chunk {
        let dirty = &job.dirty;
        let legacy_row = if prepared.legacy.is_empty() {
            None
        } else {
            match legacy_by_user.remove(&dirty.user_id) {
                Some(row) => Some(row),
                None => {
                    tracing::warn!(user_id=%dirty.user_id, "segment evaluation input missing");
                    release_dirty_job(pool, adapter, job, "evaluation input missing").await?;
                    continue;
                }
            }
        };
        let planned_row = if prepared.planned.is_empty() {
            None
        } else {
            match planned_by_user.remove(&dirty.user_id) {
                Some(row) => Some(row),
                None => {
                    tracing::warn!(user_id=%dirty.user_id, "segment evaluation input missing");
                    release_dirty_job(pool, adapter, job, "evaluation input missing").await?;
                    continue;
                }
            }
        };
        let mut evaluations = Vec::new();
        if let Some(row) = &legacy_row {
            evaluations.extend(legacy_evaluations(
                dirty,
                &prepared.legacy,
                row,
                &preds,
                &consent_preds,
                job.expected_epoch(row.epoch),
            ));
        }
        if let Some(row) = &planned_row {
            evaluations.extend(planned_evaluations(
                dirty,
                &prepared.planned,
                &row.matched,
                job.expected_epoch(row.epoch),
            ));
        }
        if let Err(error) =
            apply_prepared_result(pool, adapter, job, &evaluations, prepared).await
        {
            tracing::warn!(%error, "segment evaluation failed");
            release_dirty_job(pool, adapter, job, &error.to_string()).await?;
        }
    }
    Ok(())
}

async fn process_dirty_batch(
    pool: &PgPool,
    adapter: &store::DirtyUsers,
    dirty_batch: &[DirtyJob],
    segments: &[store::Segment],
    mode: EvaluatorMode,
) -> Result<()> {
    if dirty_batch.is_empty() {
        return Ok(());
    }
    let all_affected: Vec<_> = segments
        .iter()
        .filter(|s| s.membership_origin == "dynamic")
        .filter_map(|s| s.rule.as_ref().map(|r| (s, r)))
        .collect();
    let prepared_all = prepare_segments(&all_affected, mode);
    let mut i = 0;
    while i < dirty_batch.len() {
        if !dirty_batch[i].dirty.segment_ids.is_empty() {
            let job = &dirty_batch[i];
            let affected = affected_segments(&job.dirty, segments);
            let prepared = prepare_segments(&affected, mode);
            if let Err(error) = process_dirty_user_prepared(pool, adapter, job, &prepared).await {
                tracing::warn!(%error, "segment evaluation failed");
                release_dirty_job(pool, adapter, job, &error.to_string()).await?;
            }
            i += 1;
            continue;
        }
        let mut end = i;
        while end < dirty_batch.len()
            && end - i < DIRTY_EVAL_CHUNK
            && dirty_batch[end].dirty.segment_ids.is_empty()
        {
            end += 1;
        }
        process_ordinary_dirty_chunk(pool, adapter, &dirty_batch[i..end], &prepared_all).await?;
        i = end;
    }
    Ok(())
}

const RECONCILE_PAGE: i64 = 500;

async fn fetch_reconcile_page(
    pool: &PgPool,
    segment_id: Uuid,
    rule: &Value,
    preds: &[store::EventPredicate],
    consent_preds: &[(String, String, String)],
    planned: Option<&LogicalPlan>,
    after: Option<&str>,
) -> Result<Vec<(String, i64, bool)>> {
    match planned {
        Some(plan) => Ok(super::planned::evaluate_planned(
            pool,
            store::Candidates::Reconcile {
                segment: segment_id,
                after,
                limit: RECONCILE_PAGE,
            },
            &[plan],
        )
        .await?
        .into_iter()
        .map(|row| {
            let matched = row.matched.first().copied().unwrap_or(false);
            (row.user_id, row.epoch, matched)
        })
        .collect()),
        None => Ok(store::evaluation_inputs(
            pool,
            store::Candidates::Reconcile {
                segment: segment_id,
                after,
                limit: RECONCILE_PAGE,
            },
            preds,
            consent_preds,
        )
        .await?
        .into_iter()
        .map(|row| {
            let counts = counts_for(preds, row.counts.clone());
            let consents = consents_for(consent_preds, &row.consents);
            let matched = row
                .attributes
                .as_ref()
                .is_some_and(|attrs| eval_rule(rule, attrs, &counts, &consents));
            (row.user_id, row.epoch, matched)
        })
        .collect()),
    }
}

fn reconcile_evaluations<'a>(
    segment_id: Uuid,
    rule_version: i32,
    batch: &'a [(String, i64, bool)],
) -> Vec<store::Evaluation<'a>> {
    batch
        .iter()
        .map(|(user_id, epoch, matched)| store::Evaluation {
            segment_id,
            user_id,
            rule_version,
            matched: *matched,
            expected_epoch: Some(*epoch),
        })
        .collect()
}

fn stale_reconcile_error(current: i32, epoch: i32) -> EngineError {
    EngineError::Conflict(format!(
        "segment_reconcile.stale_epoch: reconcile epoch {epoch} does not match current rule version {current}"
    ))
}

struct ReconcileRunOutcome {
    evaluated: i32,
    added: i32,
    removed: i32,
    member_count: i64,
    finish: store::ReconcileFinish,
}

async fn reconcile_with_claim(
    pool: &PgPool,
    segment_id: Uuid,
    run_id: Option<Uuid>,
    claim: Option<store::JobClaim>,
    mode: EvaluatorMode,
) -> Result<ReconcileRunOutcome> {
    let seg = store::get_segment(pool, segment_id)
        .await?
        .ok_or_else(|| EngineError::NotFound("segment not found".into()))?;
    if seg.kind != "dynamic" || seg.membership_origin != "dynamic" {
        return Err(EngineError::Conflict(
            "segment_not_dynamic: only dynamic segments can be reconciled".into(),
        ));
    }
    let mode = evaluator_mode_for_segment(&seg, mode)?;
    let run = match run_id {
        Some(id) => id,
        None => store::create_run(pool, segment_id, "reconcile", seg.rule_version).await?,
    };
    let rule = seg
        .rule
        .as_ref()
        .ok_or_else(|| EngineError::InvalidInput("dynamic rule missing".into()))?;
    let planned = match mode {
        EvaluatorMode::Legacy => None,
        EvaluatorMode::Planned => Some(logical_plan_for_rule(rule)?),
    };
    let preds = collect_event_preds(rule);
    let consent_preds = collect_consent_preds(rule);
    let expiry_default = super::expiry_mode();
    let (mut evaluated, mut added, mut removed) = (0i32, 0i32, 0i32);
    let mut after: Option<String> = None;
    loop {
        if let Some(claim) = claim {
            if !store::renew_job_lease(pool, claim).await? {
                return Ok(ReconcileRunOutcome {
                    evaluated,
                    added,
                    removed,
                    member_count: 0,
                    finish: store::ReconcileFinish::ClaimLost,
                });
            }
        }
        if store::segment_rule_version(pool, segment_id).await? != Some(seg.rule_version) {
            break;
        }
        let batch = fetch_reconcile_page(
            pool,
            segment_id,
            rule,
            &preds,
            &consent_preds,
            planned.as_ref(),
            after.as_deref(),
        )
        .await?;
        let last = (batch.len() as i64) < RECONCILE_PAGE;
        after = batch.last().map(|(user_id, _, _)| user_id.clone());
        let evaluations = reconcile_evaluations(segment_id, seg.rule_version, &batch);
        let applied = if let Some(claim) = claim {
            match store::apply_evaluations_for_job(pool, &evaluations, claim).await? {
                Some(result) => result,
                None => {
                    return Ok(ReconcileRunOutcome {
                        evaluated,
                        added,
                        removed,
                        member_count: 0,
                        finish: store::ReconcileFinish::ClaimLost,
                    });
                }
            }
        } else {
            store::apply_evaluations(pool, &evaluations, None).await?
        };
        evaluated += batch.len() as i32;
        added += applied.0;
        removed += applied.1;
        let page_users: Vec<String> = batch.iter().map(|(user_id, _, _)| user_id.clone()).collect();
        refresh_due_for_segment_users(pool, &seg, expiry_default, &page_users).await?;
        if last {
            break;
        }
    }
    let finish = store::finalize_reconcile_success(
        pool,
        segment_id,
        seg.rule_version,
        run,
        evaluated,
        added,
        removed,
        claim,
    )
    .await?;
    let member_count = match finish {
        store::ReconcileFinish::Completed { member_count } => member_count,
        _ => 0,
    };
    Ok(ReconcileRunOutcome {
        evaluated,
        added,
        removed,
        member_count,
        finish,
    })
}

/// Full-set recompute for one segment in keyset batches. Returns
/// (users_evaluated, added, removed, final_count). Direct callers have no job
/// claim; the worker uses the claimed path with renewal/fencing.
pub async fn reconcile_segment(
    pool: &PgPool,
    segment_id: Uuid,
    run_id: Option<Uuid>,
) -> Result<(i32, i32, i32, i64)> {
    reconcile_segment_with_mode(pool, segment_id, run_id, super::evaluator_mode()).await
}

pub async fn reconcile_segment_with_mode(
    pool: &PgPool,
    segment_id: Uuid,
    run_id: Option<Uuid>,
    mode: EvaluatorMode,
) -> Result<(i32, i32, i32, i64)> {
    let outcome = reconcile_with_claim(pool, segment_id, run_id, None, mode).await?;
    Ok((
        outcome.evaluated,
        outcome.added,
        outcome.removed,
        outcome.member_count,
    ))
}

/// Outcome of a fenced full-set reconcile.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReconcileOutcome {
    pub evaluated: i32,
    pub added: i32,
    pub removed: i32,
    pub member_count: i64,
    pub drift_users: i32,
}

/// Fenced reconcile for one dynamic segment. `run_fenced(epoch)` requires
/// `epoch` to equal the segment's current rule version, fences every page by
/// rule version and per-user input epoch, and rejects a stale completion with
/// `segment_reconcile.stale_epoch`.
pub struct Reconcile {
    pool: PgPool,
    segment_id: Uuid,
    mode: EvaluatorMode,
}

impl Reconcile {
    pub fn new(pool: &PgPool, segment_id: Uuid) -> Self {
        Self {
            pool: pool.clone(),
            segment_id,
            mode: super::evaluator_mode(),
        }
    }

    pub fn with_mode(pool: &PgPool, segment_id: Uuid, mode: EvaluatorMode) -> Self {
        Self {
            pool: pool.clone(),
            segment_id,
            mode,
        }
    }

    pub async fn run_fenced(&self, epoch: i32) -> Result<ReconcileOutcome> {
        let seg = store::get_segment(&self.pool, self.segment_id)
            .await?
            .ok_or_else(|| EngineError::NotFound("segment not found".into()))?;
        if seg.kind != "dynamic" || seg.membership_origin != "dynamic" {
            return Err(EngineError::Conflict(
                "segment_not_dynamic: only dynamic segments can be reconciled".into(),
            ));
        }
        if seg.rule_version != epoch {
            return Err(stale_reconcile_error(seg.rule_version, epoch));
        }
        let mode = evaluator_mode_for_segment(&seg, self.mode)?;
        let rule = seg
            .rule
            .as_ref()
            .ok_or_else(|| EngineError::InvalidInput("dynamic rule missing".into()))?;
        let planned = match mode {
            EvaluatorMode::Legacy => None,
            EvaluatorMode::Planned => Some(logical_plan_for_rule(rule)?),
        };
        let run = store::create_run(&self.pool, self.segment_id, "reconcile", epoch).await?;
        let preds = collect_event_preds(rule);
        let consent_preds = collect_consent_preds(rule);
        let expiry_default = super::expiry_mode();
        let page_pool = &self.pool;
        let result: Result<(i32, i32, i32)> = async {
            let (mut evaluated, mut added, mut removed) = (0i32, 0i32, 0i32);
            let mut after: Option<String> = None;
            loop {
                if store::segment_rule_version(page_pool, self.segment_id).await? != Some(epoch) {
                    break;
                }
                let batch = fetch_reconcile_page(
                    page_pool,
                    self.segment_id,
                    rule,
                    &preds,
                    &consent_preds,
                    planned.as_ref(),
                    after.as_deref(),
                )
                .await?;
                let last = (batch.len() as i64) < RECONCILE_PAGE;
                after = batch.last().map(|(user_id, _, _)| user_id.clone());
                let evaluations = reconcile_evaluations(self.segment_id, epoch, &batch);
                let applied =
                    store::apply_evaluations(page_pool, &evaluations, None).await?;
                evaluated += batch.len() as i32;
                added += applied.0;
                removed += applied.1;
                let page_users: Vec<String> =
                    batch.iter().map(|(user_id, _, _)| user_id.clone()).collect();
                refresh_due_for_segment_users(page_pool, &seg, expiry_default, &page_users)
                    .await?;
                if last {
                    break;
                }
            }
            Ok((evaluated, added, removed))
        }
        .await;
        let (evaluated, added, removed) = match result {
            Ok(values) => values,
            Err(error) => {
                let _ = store::fail_run(&self.pool, run, &error.to_string()).await;
                return Err(error);
            }
        };
        let finish = store::finalize_reconcile_success(
            &self.pool,
            self.segment_id,
            epoch,
            run,
            evaluated,
            added,
            removed,
            None,
        )
        .await?;
        match finish {
            store::ReconcileFinish::Completed { member_count } => Ok(ReconcileOutcome {
                evaluated,
                added,
                removed,
                member_count,
                drift_users: added + removed,
            }),
            store::ReconcileFinish::Superseded => {
                let current = store::segment_rule_version(&self.pool, self.segment_id)
                    .await?
                    .unwrap_or(epoch);
                Err(stale_reconcile_error(current, epoch))
            }
            store::ReconcileFinish::ClaimLost => Err(EngineError::Conflict(
                "segment_reconcile.claim_lost: reconcile claim lost".into(),
            )),
        }
    }
}

/// Convenience wrapper for a fenced reconcile of `segment_id` at `epoch`.
pub async fn reconcile_fenced(
    pool: &PgPool,
    segment_id: Uuid,
    epoch: i32,
) -> Result<ReconcileOutcome> {
    Reconcile::new(pool, segment_id).run_fenced(epoch).await
}

async fn process_reconcile_jobs(
    pool: &PgPool,
    mode: EvaluatorMode,
    batch: usize,
) -> Result<()> {
    let lease = Uuid::now_v7();
    let limit = batch.clamp(1, 5) as i64;
    let jobs = store::claim_jobs(pool, "segment.reconcile", lease, limit).await?;
    for job in jobs {
        let claim = store::JobClaim {
            job_id: job.job_id,
            lease_id: lease,
        };
        let segment_id = job
            .payload
            .get("segment_id")
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<Uuid>().ok());
        let mut run_id = job
            .payload
            .get("run_id")
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<Uuid>().ok());
        let payload_version = job
            .payload
            .get("rule_version")
            .and_then(Value::as_i64)
            .and_then(|v| i32::try_from(v).ok());
        let Some(segment_id) = segment_id else {
            let _ =
                store::fail_job(pool, job.job_id, lease, "reconcile job missing segment_id").await;
            continue;
        };
        let seg = match store::get_segment(pool, segment_id).await {
            Ok(seg) => seg,
            Err(error) => {
                let _ = store::fail_job(pool, job.job_id, lease, &error.to_string()).await;
                continue;
            }
        };
        let Some(seg) = seg else {
            let version = payload_version.unwrap_or(1);
            let _ = store::finalize_reconcile_success(
                pool,
                segment_id,
                version,
                run_id.unwrap_or_else(Uuid::now_v7),
                0,
                0,
                0,
                Some(claim),
            )
            .await?;
            continue;
        };
        let version = payload_version.unwrap_or(seg.rule_version);
        if run_id.is_none() {
            match store::bind_job_run(pool, claim, segment_id, version).await? {
                Some(bound) => run_id = Some(bound),
                None => {
                    tracing::warn!(job_id=%job.job_id, "reconcile claim lost before binding run");
                    continue;
                }
            }
        }
        if seg.kind != "dynamic"
            || seg.membership_origin != "dynamic"
            || version != seg.rule_version
        {
            let Some(bound_run) = run_id else {
                continue;
            };
            let _ = store::finalize_reconcile_success(
                pool,
                segment_id,
                version,
                bound_run,
                0,
                0,
                0,
                Some(claim),
            )
            .await?;
            continue;
        }
        let _ = store::settle_orphan_reconcile_runs(pool, segment_id, version, run_id).await?;
        match reconcile_with_claim(pool, segment_id, run_id, Some(claim), mode).await {
            Ok(outcome) => match outcome.finish {
                store::ReconcileFinish::Completed { .. } => {}
                store::ReconcileFinish::Superseded => {}
                store::ReconcileFinish::ClaimLost => {
                    tracing::warn!(job_id=%job.job_id, "reconcile job lost its lease");
                }
            },
            Err(error) => {
                let owned = store::fail_reconcile_attempt(
                    pool,
                    claim,
                    segment_id,
                    version,
                    run_id,
                    &error.to_string(),
                )
                .await?;
                if !owned {
                    tracing::warn!(job_id=%job.job_id, "reconcile error ignored after lease loss");
                }
            }
        }
    }
    Ok(())
}

/// One worker pass: absence sweep enqueue, dirty-user claim+evaluate,
/// reconcile jobs, export jobs.
pub async fn tick(pool: &PgPool, cfg: &Config) -> Result<()> {
    tick_with_mode(pool, cfg, super::evaluator_mode()).await
}

pub async fn tick_with_batch(pool: &PgPool, cfg: &Config, batch: usize) -> Result<()> {
    tick_with_mode_batch(pool, cfg, super::evaluator_mode(), batch).await
}

pub async fn tick_with_mode(pool: &PgPool, cfg: &Config, mode: EvaluatorMode) -> Result<()> {
    tick_with_runtime(pool, cfg, mode, store::SegmentRuntime::Legacy).await
}

pub async fn tick_with_mode_batch(
    pool: &PgPool,
    cfg: &Config,
    mode: EvaluatorMode,
    batch: usize,
) -> Result<()> {
    tick_with_runtime_batch(
        pool,
        cfg,
        mode,
        store::SegmentRuntime::Legacy,
        batch,
    )
    .await
}

pub async fn tick_with_runtime(
    pool: &PgPool,
    cfg: &Config,
    mode: EvaluatorMode,
    runtime: store::SegmentRuntime,
) -> Result<()> {
    tick_with_runtime_batch(pool, cfg, mode, runtime, 100).await
}

pub async fn tick_with_runtime_batch(
    pool: &PgPool,
    cfg: &Config,
    mode: EvaluatorMode,
    runtime: store::SegmentRuntime,
    batch: usize,
) -> Result<()> {
    let batch = batch.max(1);
    let adapter = dirty_adapter(batch)?;
    let segments = store::list_dynamic_segments(pool).await?;
    let expiry_plan = prepare_expiry(pool, &segments, super::expiry_mode()).await?;
    // Indexed due-time scheduler runs first; the legacy rotating sweep only
    // stays active while an event-predicate segment resolves to legacy.
    store::sweep_window_due(
        pool,
        &expiry_plan.due_segments,
        runtime,
        expiry_limit(batch),
    )
    .await?;
    if expiry_plan.legacy_sweep {
        match runtime {
            store::SegmentRuntime::Legacy => {
                store::enqueue_absence_sweep(pool, 50).await?;
            }
            store::SegmentRuntime::Durable => {
                adapter.enqueue_absence_sweep(pool, 50).await?;
            }
        }
    }
    dirty_pass(
        pool,
        &segments,
        &expiry_plan,
        mode,
        runtime,
        &adapter,
        batch,
    )
    .await?;
    process_reconcile_jobs(pool, mode, batch).await?;
    super::capture::process_snapshot_jobs(pool, mode, batch).await?;
    process_export_jobs(pool, cfg, batch).await?;
    Ok(())
}

fn dirty_adapter(batch: usize) -> Result<store::DirtyUsers> {
    let config = store::DirtyUsersConfig {
        claim_batch: batch,
        bridge_batch: batch,
        ..Default::default()
    };
    Ok(store::DirtyUsers::new(config)?)
}

/// Dirty evaluator task handler: claim one bounded batch of dirty users,
/// evaluate them incrementally with epoch fencing, and refresh rolling-window
/// due times for every user claimed. Returns the claimed count.
pub async fn dirty_evaluator_task(
    pool: &PgPool,
    mode: EvaluatorMode,
    runtime: store::SegmentRuntime,
    batch: usize,
) -> Result<usize> {
    let batch = batch.max(1);
    let adapter = dirty_adapter(batch)?;
    let segments = store::list_dynamic_segments(pool).await?;
    let expiry_plan = prepare_expiry(pool, &segments, super::expiry_mode()).await?;
    dirty_pass(
        pool,
        &segments,
        &expiry_plan,
        mode,
        runtime,
        &adapter,
        batch,
    )
    .await
}

async fn dirty_pass(
    pool: &PgPool,
    segments: &[store::Segment],
    expiry_plan: &ExpiryPlan,
    mode: EvaluatorMode,
    runtime: store::SegmentRuntime,
    adapter: &store::DirtyUsers,
    batch: usize,
) -> Result<usize> {
    let jobs: Vec<DirtyJob> = match runtime {
        store::SegmentRuntime::Legacy => {
            let lease = Uuid::now_v7();
            store::claim_dirty_batch(pool, lease, batch as i64)
                .await?
                .into_iter()
                .map(|dirty| DirtyJob {
                    dirty,
                    lease: DirtyLease::Legacy(lease),
                })
                .collect()
        }
        store::SegmentRuntime::Durable => {
            adapter.reclaim_expired(pool).await?;
            adapter.bridge_legacy_rows(pool).await?;
            adapter
                .claim_due(pool)
                .await?
                .into_iter()
                .map(|claim| DirtyJob {
                    dirty: store::DirtyUser {
                        user_id: claim.user_id.clone(),
                        segment_ids: claim.segment_ids.clone(),
                        reason: claim.reason.clone(),
                        attempts: claim.task.attempts,
                    },
                    lease: DirtyLease::Durable(claim),
                })
                .collect()
        }
    };
    let users: Vec<String> = jobs.iter().map(|job| job.dirty.user_id.clone()).collect();
    let claimed = jobs.len();
    process_dirty_batch(pool, adapter, &jobs, segments, mode).await?;
    refresh_due_for_users(pool, expiry_plan, &users).await?;
    Ok(claimed)
}
