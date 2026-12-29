use std::collections::HashSet;

use open_engage_contracts::Config;
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{EngineError, Result};
use open_engage_storage::segments as store;

use super::*;

use super::evaluation::{consents_for, counts_for, load_input};
use super::exports::process_export_jobs;
async fn process_dirty_user(
    pool: &PgPool,
    dirty: &store::DirtyUser,
    segments: &[store::Segment],
    lease: Uuid,
) -> Result<()> {
    let affected: Vec<_> = segments
        .iter()
        .filter(|s| dirty.segment_ids.is_empty() || dirty.segment_ids.contains(&s.segment_id))
        .filter_map(|s| s.rule.as_ref().map(|r| (s, r)))
        .collect();
    let mut evaluations = Vec::with_capacity(affected.len());
    if !affected.is_empty() {
        let preds: Vec<_> = affected
            .iter()
            .flat_map(|(_, r)| collect_event_preds(r))
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        let consent_preds: Vec<_> = affected
            .iter()
            .flat_map(|(_, r)| collect_consent_preds(r))
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        let row = load_input(pool, &dirty.user_id, &preds, &consent_preds).await?;
        let counts = counts_for(&preds, row.counts.clone());
        let consents = consents_for(&consent_preds, &row.consents);
        for (seg, rule) in affected {
            evaluations.push(store::Evaluation {
                segment_id: seg.segment_id,
                user_id: &dirty.user_id,
                rule_version: seg.rule_version,
                matched: row
                    .attributes
                    .as_ref()
                    .is_some_and(|attrs| eval_rule(rule, attrs, &counts, &consents)),
            });
        }
    }
    store::apply_evaluations(pool, &evaluations, Some((&dirty.user_id, lease))).await?;
    Ok(())
}

/// Full-set recompute for one segment in keyset batches. Returns
/// (users_evaluated, added, removed, final_count).
pub async fn reconcile_segment(
    pool: &PgPool,
    segment_id: Uuid,
    run_id: Option<Uuid>,
) -> Result<(i32, i32, i32, i64)> {
    let seg = store::get_segment(pool, segment_id)
        .await?
        .ok_or_else(|| EngineError::NotFound("segment not found".into()))?;
    let run = match run_id {
        Some(id) => id,
        None => store::create_run(pool, segment_id, "reconcile", seg.rule_version).await?,
    };
    if seg.kind != "dynamic" {
        let count = store::count_members(pool, segment_id).await?;
        store::complete_run(pool, run, 0, 0, 0, count).await?;
        store::mark_reconciled(pool, segment_id, count).await?;
        return Ok((0, 0, 0, count));
    }
    let rule = seg
        .rule
        .as_ref()
        .ok_or_else(|| EngineError::InvalidInput("dynamic rule missing".into()))?;
    let preds = collect_event_preds(rule);
    let consent_preds = collect_consent_preds(rule);
    let (mut evaluated, mut added, mut removed) = (0i32, 0i32, 0i32);
    let mut after: Option<String> = None;
    loop {
        let batch = store::evaluation_inputs(
            pool,
            store::Candidates::Reconcile {
                segment: segment_id,
                after: after.as_deref(),
                limit: 500,
            },
            &preds,
            &consent_preds,
        )
        .await?;
        let last = batch.len() < 500;
        after = batch.last().map(|row| row.user_id.clone());
        let mut evaluations = Vec::with_capacity(batch.len());
        for row in &batch {
            let counts = counts_for(&preds, row.counts.clone());
            let consents = consents_for(&consent_preds, &row.consents);
            evaluations.push(store::Evaluation {
                segment_id,
                user_id: &row.user_id,
                rule_version: seg.rule_version,
                matched: row
                    .attributes
                    .as_ref()
                    .is_some_and(|attrs| eval_rule(rule, attrs, &counts, &consents)),
            });
        }
        let (entered, exited) = store::apply_evaluations(pool, &evaluations, None).await?;
        evaluated += batch.len() as i32;
        added += entered;
        removed += exited;
        if last {
            break;
        }
    }
    let count = store::count_members(pool, segment_id).await?;
    store::complete_run(pool, run, evaluated, added, removed, count).await?;
    store::mark_reconciled(pool, segment_id, count).await?;
    Ok((evaluated, added, removed, count))
}

async fn process_reconcile_jobs(pool: &PgPool) -> Result<()> {
    let lease = Uuid::now_v7();
    let jobs = store::claim_jobs(pool, "segment.reconcile", lease, 5).await?;
    for job in jobs {
        let segment_id = job
            .payload
            .get("segment_id")
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<Uuid>().ok());
        let run_id = job
            .payload
            .get("run_id")
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<Uuid>().ok());
        let outcome = match segment_id {
            Some(id) => reconcile_segment(pool, id, run_id).await,
            None => Err(EngineError::InvalidInput(
                "reconcile job missing segment_id".into(),
            )),
        };
        match outcome {
            Ok(_) => {
                if !store::complete_job(pool, job.job_id, lease, None).await? {
                    tracing::warn!(job_id=%job.job_id,"segment job lost its lease");
                }
            }
            Err(e) => {
                if let Some(rid) = run_id {
                    store::fail_run(pool, rid, &e.to_string()).await?;
                }
                store::fail_job(pool, job.job_id, lease, &e.to_string()).await?;
            }
        }
    }
    Ok(())
}

/// One worker pass: absence sweep enqueue, dirty-user claim+evaluate,
/// reconcile jobs, export jobs.
pub async fn tick(pool: &PgPool, cfg: &Config) -> Result<()> {
    let segments = store::list_dynamic_segments(pool).await?;
    if segments
        .iter()
        .filter_map(|s| s.rule.as_ref())
        .any(|r| !collect_event_preds(r).is_empty())
    {
        store::enqueue_absence_sweep(pool, 50).await?;
    }
    let lease = Uuid::now_v7();
    let dirty_batch = store::claim_dirty_batch(pool, lease, 100).await?;
    for dirty in &dirty_batch {
        if let Err(error) = process_dirty_user(pool, dirty, &segments, lease).await {
            tracing::warn!(%error,"segment evaluation failed");
            store::release_dirty(pool, &dirty.user_id, lease, &error.to_string()).await?;
        }
    }
    process_reconcile_jobs(pool).await?;
    process_export_jobs(pool, cfg).await?;
    Ok(())
}
