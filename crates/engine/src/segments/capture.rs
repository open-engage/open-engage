use serde_json::Value;
use sqlx::{Connection, PgPool};
use uuid::Uuid;

use crate::{EngineError, Result};
use open_engage_storage::segments as store;

use super::evaluation::{consents_for, counts_for};
use super::{collect_consent_preds, collect_event_preds, eval_rule};

const CAPTURE_PAGE: i64 = 500;
const PRIVACY_LOCK_KEY: &str =
    "SELECT pg_advisory_lock_shared(hashtextextended('segments:membership_privacy',0))";
const PRIVACY_UNLOCK_KEY: &str =
    "SELECT pg_advisory_unlock_shared(hashtextextended('segments:membership_privacy',0))";

pub(crate) enum CaptureOutcome {
    Published { evaluated: i64, member_count: i64 },
    ClaimLost,
}

async fn complete_capture_job(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    claim: store::JobClaim,
    target_id: Uuid,
    count: i64,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE delivery.jobs SET status='completed', completed_at=clock_timestamp(), \
           lease_id=NULL, lease_until=NULL, updated_at=clock_timestamp(), result=$3 \
         WHERE job_id=$1 AND lease_id=$2 AND status='processing'",
    )
    .bind(claim.job_id)
    .bind(claim.lease_id)
    .bind(serde_json::json!({"segment_id": target_id.to_string(), "member_count": count}))
    .execute(&mut **tx)
    .await?;
    Ok(res.rows_affected() == 1)
}

/// Evaluate a stored capture rule over active profiles at one fixed
/// transaction snapshot/timestamp and publish the frozen membership and job
/// completion atomically.
async fn capture_rule_in_tx(
    conn: &mut sqlx::PgConnection,
    target_id: Uuid,
    claim: Option<store::JobClaim>,
) -> Result<CaptureOutcome> {
    let mut tx = conn.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *tx)
        .await?;
    if let Some(claim) = claim {
        let owned: Option<(bool,)> = sqlx::query_as(
            "SELECT lease_until > clock_timestamp() FROM delivery.jobs \
             WHERE job_id=$1 AND lease_id=$2 AND status='processing' FOR UPDATE",
        )
        .bind(claim.job_id)
        .bind(claim.lease_id)
        .fetch_optional(&mut *tx)
        .await?;
        if !owned.is_some_and(|(valid,)| valid) {
            tx.rollback().await?;
            return Ok(CaptureOutcome::ClaimLost);
        }
    }
    let row: Option<(String, String, String)> = sqlx::query_as(
        "SELECT kind, membership_origin, membership_status \
         FROM segments.segment_defs WHERE segment_id = $1 FOR UPDATE",
    )
    .bind(target_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((kind, origin, status)) = row else {
        return Err(EngineError::NotFound("segment not found".into()));
    };
    if kind != "static" || origin != "snapshot" {
        return Err(EngineError::Conflict(
            "segment_not_dynamic: capture target is not a rule snapshot".into(),
        ));
    }
    let snap: Option<(Uuid, Option<Value>, String)> = sqlx::query_as(
        "SELECT snapshot_id, source_rule, status FROM segments.segment_snapshots \
         WHERE target_segment_id = $1 AND capture_kind = 'rule' \
         ORDER BY started_at DESC, snapshot_id DESC LIMIT 1",
    )
    .bind(target_id)
    .fetch_optional(&mut *tx)
    .await?;
    let (snapshot_id, source_rule, snapshot_status) =
        snap.ok_or_else(|| EngineError::InvalidInput("snapshot provenance row missing".into()))?;
    if status == "ready" && snapshot_status == "completed" {
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM segments.segment_membership WHERE segment_id=$1",
        )
        .bind(target_id)
        .fetch_one(&mut *tx)
        .await?;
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
    let preds = collect_event_preds(&rule);
    let consent_preds = collect_consent_preds(&rule);

    sqlx::query(
        "UPDATE segments.segment_snapshots SET status='running', \
           started_at=COALESCE(started_at, clock_timestamp()), error=NULL \
         WHERE snapshot_id=$1",
    )
    .bind(snapshot_id)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE segments.segment_defs SET membership_status='pending', capture_error=NULL, \
           updated_at=clock_timestamp() WHERE segment_id=$1",
    )
    .bind(target_id)
    .execute(&mut *tx)
    .await?;
    sqlx::query("DELETE FROM segments.segment_membership WHERE segment_id=$1")
        .bind(target_id)
        .execute(&mut *tx)
        .await?;

    let mut after: Option<String> = None;
    let mut evaluated = 0i64;
    loop {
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
        if batch.is_empty() {
            break;
        }
        let last = (batch.len() as i64) < CAPTURE_PAGE;
        after = batch.last().map(|row| row.user_id.clone());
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
        if !matched.is_empty() {
            // Recheck active/non-erased profiles inside the same transaction;
            // erasure is serialized by the shared privacy lock above.
            sqlx::query(
                "INSERT INTO segments.segment_membership \
                   (segment_id, user_id, rule_version, source) \
                 SELECT $1, m.user_id, 1, 'snapshot' \
                 FROM unnest($2::text[]) AS m(user_id) \
                 JOIN identity.profiles p ON p.user_id = m.user_id \
                   AND p.status='active' AND p.erased_at IS NULL \
                 ON CONFLICT (segment_id, user_id) DO NOTHING",
            )
            .bind(target_id)
            .bind(&matched)
            .execute(&mut *tx)
            .await?;
        }
        evaluated += batch.len() as i64;
        if last {
            break;
        }
    }
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM segments.segment_membership WHERE segment_id=$1")
            .bind(target_id)
            .fetch_one(&mut *tx)
            .await?;
    sqlx::query(
        "UPDATE segments.segment_defs SET member_count=$2, \
           evaluated_at=transaction_timestamp(), captured_at=transaction_timestamp(), \
           membership_status='ready', capture_error=NULL, updated_at=transaction_timestamp() \
         WHERE segment_id=$1",
    )
    .bind(target_id)
    .bind(count)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE segments.segment_snapshots SET status='completed', member_count=$2, \
           completed_at=transaction_timestamp(), error=NULL WHERE snapshot_id=$1",
    )
    .bind(snapshot_id)
    .bind(count)
    .execute(&mut *tx)
    .await?;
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
) -> Result<CaptureOutcome> {
    let mut conn = pool.acquire().await?;
    sqlx::query(PRIVACY_LOCK_KEY).execute(&mut *conn).await?;
    let result = capture_rule_in_tx(&mut conn, target_id, claim).await;
    let unlocked = sqlx::query(PRIVACY_UNLOCK_KEY).execute(&mut *conn).await;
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
    match capture_claimed(pool, target_id, None).await? {
        CaptureOutcome::Published {
            evaluated,
            member_count,
        } => Ok((evaluated, member_count)),
        CaptureOutcome::ClaimLost => Err(EngineError::Conflict(
            "segment_job_claim_lost: capture claim lost".into(),
        )),
    }
}

pub(crate) async fn process_snapshot_jobs(pool: &PgPool) -> Result<()> {
    let lease = Uuid::now_v7();
    let jobs = store::claim_jobs(pool, "segment.snapshot", lease, 5).await?;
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
        match capture_claimed(pool, target_id, Some(claim)).await {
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
