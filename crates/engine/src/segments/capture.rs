use serde_json::Value;
use sqlx::{Connection, PgPool};
use uuid::Uuid;

use crate::{EngineError, Result};
use open_engage_storage::segments as store;

use super::evaluation::{consents_for, counts_for};
use super::planned::logical_plan_for_rule;
use super::{
    collect_consent_preds, collect_event_preds, eval_rule, resolve_evaluator_mode, EvaluatorMode,
};

const CAPTURE_PAGE: i64 = 500;
const PRIVACY_LOCK_KEY: &str = "segments:membership_privacy";

pub(crate) enum CaptureOutcome {
    Published { evaluated: i64, member_count: i64 },
    ClaimLost,
}

async fn complete_capture_job(
    conn: &mut sqlx::PgConnection,
    claim: store::JobClaim,
    target_id: Uuid,
    count: i64,
) -> Result<bool> {
    store::complete_claimed_job(
        conn,
        claim,
        &serde_json::json!({"segment_id": target_id.to_string(), "member_count": count}),
    )
    .await
    .map_err(EngineError::from)
}

/// Evaluate a stored capture rule over active profiles at one fixed
/// transaction snapshot/timestamp and publish the frozen membership and job
/// completion atomically.
async fn capture_rule_in_tx(
    conn: &mut sqlx::PgConnection,
    target_id: Uuid,
    claim: Option<store::JobClaim>,
    mode: EvaluatorMode,
) -> Result<CaptureOutcome> {
    let mut tx = conn.begin().await?;
    open_engage_storage::set_transaction_repeatable_read(&mut tx).await?;
    if let Some(claim) = claim {
        let owned = store::lock_claimed_job(&mut tx, claim).await?;
        if !owned {
            tx.rollback().await?;
            return Ok(CaptureOutcome::ClaimLost);
        }
    }
    let row = store::lock_capture_target(&mut tx, target_id).await?;
    let Some((kind, origin, status, planner_mode)) = row else {
        return Err(EngineError::NotFound("segment not found".into()));
    };
    if kind != "static" || origin != "snapshot" {
        return Err(EngineError::Conflict(
            "segment_not_dynamic: capture target is not a rule snapshot".into(),
        ));
    }
    let snap = store::latest_capture_snapshot(&mut tx, target_id).await?;
    let (snapshot_id, source_rule, snapshot_status) =
        snap.ok_or_else(|| EngineError::InvalidInput("snapshot provenance row missing".into()))?;
    if status == "ready" && snapshot_status == "completed" {
        let count = store::count_members(&mut *tx, target_id).await?;
        if let Some(claim) = claim {
            if !complete_capture_job(&mut tx, claim, target_id, count).await? {
                tx.rollback().await?;
                return Ok(CaptureOutcome::ClaimLost);
            }
        }
        tx.commit().await?;
        return Ok(CaptureOutcome::Published {
            evaluated: 0,
            member_count: count,
        });
    }
    let rule = source_rule
        .ok_or_else(|| EngineError::InvalidInput("snapshot rule provenance missing".into()))?;
    let mode = match resolve_evaluator_mode(&planner_mode, mode) {
        Ok(mode) => mode,
        Err(error) => {
            tx.rollback().await?;
            return Err(error);
        }
    };
    let plan = match mode {
        EvaluatorMode::Legacy => None,
        EvaluatorMode::Planned => match logical_plan_for_rule(&rule) {
            Ok(plan) => Some(plan),
            Err(error) => {
                tx.rollback().await?;
                return Err(error);
            }
        },
    };
    let preds = collect_event_preds(&rule);
    let consent_preds = collect_consent_preds(&rule);

    store::begin_capture(&mut tx, snapshot_id, target_id).await?;

    let mut after: Option<String> = None;
    let mut evaluated = 0i64;
    loop {
        // Capture evaluates inside its own REPEATABLE READ transaction on this
        // connection; the columnar evaluator opens a separate snapshot, so
        // planned capture stays on the SQL executor.
        let (batch_len, last, next_after, matched) = if let Some(plan) = &plan {
            let rows = store::evaluate_plans(
                &mut *tx,
                store::Candidates::Capture {
                    after: after.as_deref(),
                    limit: CAPTURE_PAGE,
                },
                &[plan],
            )
            .await?;
            let batch_len = rows.len();
            if batch_len == 0 {
                break;
            }
            let last = (batch_len as i64) < CAPTURE_PAGE;
            let next_after = rows.last().map(|row| row.user_id.clone());
            let matched: Vec<String> = rows
                .into_iter()
                .filter_map(|row| {
                    row.matched
                        .first()
                        .copied()
                        .unwrap_or(false)
                        .then_some(row.user_id)
                })
                .collect();
            (batch_len, last, next_after, matched)
        } else {
            let batch = store::evaluation_inputs(
                &mut *tx,
                store::Candidates::Capture {
                    after: after.as_deref(),
                    limit: CAPTURE_PAGE,
                },
                &preds,
                &consent_preds,
            )
            .await?;
            let batch_len = batch.len();
            if batch_len == 0 {
                break;
            }
            let last = (batch_len as i64) < CAPTURE_PAGE;
            let next_after = batch.last().map(|row| row.user_id.clone());
            let mut matched = Vec::new();
            for row in &batch {
                let Some(attrs) = row.attributes.as_ref() else {
                    continue;
                };
                let counts = counts_for(&preds, row.counts.clone());
                let consents = consents_for(&consent_preds, &row.consents);
                if eval_rule(&rule, attrs, &counts, &consents) {
                    matched.push(row.user_id.clone());
                }
            }
            (batch_len, last, next_after, matched)
        };
        after = next_after;
        if !matched.is_empty() {
            // Recheck active/non-erased profiles inside the same transaction;
            // erasure is serialized by the shared privacy lock above.
            store::insert_captured_membership(&mut tx, target_id, &matched).await?;
        }
        evaluated += batch_len as i64;
        if last {
            break;
        }
    }
    let count = store::count_members(&mut *tx, target_id).await?;
    store::complete_capture(&mut tx, target_id, snapshot_id, count).await?;
    if let Some(claim) = claim {
        if !complete_capture_job(&mut tx, claim, target_id, count).await? {
            tx.rollback().await?;
            return Ok(CaptureOutcome::ClaimLost);
        }
    }
    tx.commit().await?;
    Ok(CaptureOutcome::Published {
        evaluated,
        member_count: count,
    })
}

async fn capture_claimed(
    pool: &PgPool,
    target_id: Uuid,
    claim: Option<store::JobClaim>,
    mode: EvaluatorMode,
) -> Result<CaptureOutcome> {
    let mut conn = pool.acquire().await?;
    open_engage_storage::advisory::shared_session_lock(&mut conn, PRIVACY_LOCK_KEY)
        .await
        .map_err(EngineError::from)?;
    let result = capture_rule_in_tx(&mut conn, target_id, claim, mode).await;
    let unlocked =
        open_engage_storage::advisory::shared_session_unlock(&mut conn, PRIVACY_LOCK_KEY).await;
    if unlocked.is_err() {
        // Never return a connection carrying a session lock to the pool.
        let _ = conn.detach();
    }
    result
}

/// Session-level shared lock is acquired before the REPEATABLE READ snapshot
/// starts so concurrent erasure/merge either finish before the snapshot or
/// wait until publication, then correct target rows in their transactions.
pub async fn capture_rule_snapshot(pool: &PgPool, target_id: Uuid) -> Result<(i64, i64)> {
    capture_rule_snapshot_with_mode(pool, target_id, super::evaluator_mode()).await
}

pub async fn capture_rule_snapshot_with_mode(
    pool: &PgPool,
    target_id: Uuid,
    mode: EvaluatorMode,
) -> Result<(i64, i64)> {
    match capture_claimed(pool, target_id, None, mode).await? {
        CaptureOutcome::Published {
            evaluated,
            member_count,
        } => Ok((evaluated, member_count)),
        CaptureOutcome::ClaimLost => Err(EngineError::Conflict(
            "segment_job_claim_lost: capture claim lost".into(),
        )),
    }
}

pub(crate) async fn process_snapshot_jobs(
    pool: &PgPool,
    mode: EvaluatorMode,
    batch: usize,
) -> Result<()> {
    let lease = Uuid::now_v7();
    let limit = batch.clamp(1, 5) as i64;
    let jobs = store::claim_jobs(pool, "segment.snapshot", lease, limit).await?;
    for job in jobs {
        let claim = store::JobClaim {
            job_id: job.job_id,
            lease_id: lease,
        };
        let target_id = job
            .payload
            .get("segment_id")
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<Uuid>().ok());
        let Some(target_id) = target_id else {
            let _ =
                store::fail_job(pool, job.job_id, lease, "snapshot job missing segment_id").await;
            continue;
        };
        match capture_claimed(pool, target_id, Some(claim), mode).await {
            Ok(CaptureOutcome::Published { .. }) => {}
            Ok(CaptureOutcome::ClaimLost) => {
                tracing::warn!(job_id=%job.job_id, "snapshot job lost its lease");
            }
            Err(error) => {
                let _ =
                    store::fail_snapshot_job(pool, claim, target_id, &error.to_string()).await?;
            }
        }
    }
    Ok(())
}
