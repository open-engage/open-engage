use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use crate::Result;

use super::model::JourneyRun;
use super::runs::enqueue_lifecycle;

pub async fn local_now(pool: &PgPool, timezone: &str) -> Result<chrono::NaiveDateTime> {
    let local_now: chrono::NaiveDateTime =
        sqlx::query_scalar("SELECT (clock_timestamp() AT TIME ZONE $1)::timestamp")
            .bind(timezone)
            .fetch_one(pool)
            .await?;
    Ok(local_now)
}

pub async fn local_to_utc(
    pool: &PgPool,
    candidate: chrono::NaiveDateTime,
    timezone: &str,
) -> Result<chrono::DateTime<chrono::Utc>> {
    let occurrence: chrono::DateTime<chrono::Utc> =
        sqlx::query_scalar("SELECT ($1::timestamp AT TIME ZONE $2)::timestamptz")
            .bind(candidate)
            .bind(timezone)
            .fetch_one(pool)
            .await?;
    Ok(occurrence)
}

pub async fn ensure_scheduled_snapshot(
    pool: &PgPool,
    signal_id: Uuid,
    segment_id: Uuid,
) -> Result<()> {
    let mut tx = pool.begin().await?;
    let inserted: Option<Uuid> = sqlx::query_scalar(
        "INSERT INTO journeys.schedule_fanout_progress (signal_id) VALUES ($1) \
         ON CONFLICT (signal_id) DO NOTHING RETURNING signal_id",
    )
    .bind(signal_id)
    .fetch_optional(&mut *tx)
    .await?;
    if inserted.is_none() {
        // Resumed occurrence: keep the already materialized snapshot even if
        // the audience has since changed or become pending again.
        tx.commit().await?;
        return Ok(());
    }
    let exists: Option<i32> = sqlx::query_scalar(
        "SELECT 1 FROM segments.segment_defs \
         WHERE segment_id = $1 AND status <> 'deleted' FOR SHARE",
    )
    .bind(segment_id)
    .fetch_optional(&mut *tx)
    .await?;
    if exists.is_none() {
        tx.rollback().await?;
        return Err(crate::StorageError::Conflict(
            "segment_missing: scheduled audience no longer exists".into(),
        ));
    }
    // Separate statement after the definition lock: fresh statement view and
    // shared readiness predicate with API/activation/snapshot guards.
    let status: String = sqlx::query_scalar("SELECT segments.segment_effective_status($1)")
        .bind(segment_id)
        .fetch_one(&mut *tx)
        .await?;
    if status != "ready" {
        tx.rollback().await?;
        return Err(crate::StorageError::Conflict(format!(
            "segment_{status}: scheduled audience membership is {status}"
        )));
    }
    sqlx::query(
        "INSERT INTO journeys.schedule_fanout_members (signal_id, ordinal, user_id) \
         SELECT $1, row_number() OVER (ORDER BY m.matched_at, m.user_id), m.user_id \
         FROM segments.segment_membership m \
         JOIN identity.profiles p ON p.user_id = m.user_id \
           AND p.status='active' AND p.erased_at IS NULL \
         WHERE m.segment_id = $2 \
         ON CONFLICT (signal_id, user_id) DO NOTHING",
    )
    .bind(signal_id)
    .bind(segment_id)
    .execute(&mut *tx)
    .await?;
    let total: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM journeys.schedule_fanout_members WHERE signal_id = $1",
    )
    .bind(signal_id)
    .fetch_one(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE journeys.schedule_fanout_progress SET total = $2, updated_at = clock_timestamp() \
         WHERE signal_id = $1",
    )
    .bind(signal_id)
    .bind(total as i32)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

/// Release a claimed scheduled signal back to pending without consuming the
/// occurrence when its audience is not ready yet. `attempts` is not inflated
/// by a deferral.
pub async fn defer_scheduled_signal(
    pool: &PgPool,
    signal_id: Uuid,
    lease_id: Uuid,
    reason: &str,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE journeys.journey_signals SET status='pending', lease_id=NULL, \
           lease_until=NULL, processed_at=NULL, error=$3, \
           attempts=GREATEST(attempts - 1, 0) \
         WHERE signal_id=$1 AND lease_id=$2 AND status='processing'",
    )
    .bind(signal_id)
    .bind(lease_id)
    .bind(reason)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn scheduled_fanout_page(
    pool: &PgPool,
    signal_id: Uuid,
    limit: i64,
) -> Result<Vec<(i64, String)>> {
    let rows = sqlx::query_as(
        "SELECT ordinal, user_id FROM journeys.schedule_fanout_members \
         WHERE signal_id = $1 AND processed = false ORDER BY ordinal LIMIT $2",
    )
    .bind(signal_id)
    .bind(limit.max(1))
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

pub async fn mark_schedule_member_processed(
    pool: &PgPool,
    signal_id: Uuid,
    user_id: &str,
) -> Result<()> {
    sqlx::query(
        "UPDATE journeys.schedule_fanout_members SET processed = true \
         WHERE signal_id = $1 AND user_id = $2 AND processed = false",
    )
    .bind(signal_id)
    .bind(user_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// Atomically consume the per-occurrence member slot and create the run.
/// A replay or an active-run conflict consumes the slot without creating a
/// second run.
#[allow(clippy::too_many_arguments)]
pub async fn create_scheduled_run(
    pool: &PgPool,
    signal_id: Uuid,
    journey_id: Uuid,
    version: i32,
    user_id: &str,
    entry_epoch: i32,
    entry_node_id: &str,
    context: Value,
) -> Result<Option<JourneyRun>> {
    create_scheduled_run_limited(
        pool,
        signal_id,
        journey_id,
        version,
        user_id,
        entry_epoch,
        entry_node_id,
        context,
        "always",
        None,
    )
    .await
}

/// Scheduled entry under the same advisory lock, re-entry policy and
/// frequency cap as interactive entry: fan-out slots are consumed exactly
/// once, and blocked members (cap/policy) never create runs.
#[allow(clippy::too_many_arguments)]
pub async fn create_scheduled_run_limited(
    pool: &PgPool,
    signal_id: Uuid,
    journey_id: Uuid,
    version: i32,
    user_id: &str,
    _entry_epoch_hint: i32,
    entry_node_id: &str,
    context: Value,
    reentry_policy: &str,
    max_entries: Option<(i64, i64)>,
) -> Result<Option<JourneyRun>> {
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(format!("{journey_id}:{user_id}"))
        .execute(&mut *tx)
        .await?;
    let claimed: Option<(i64,)> = sqlx::query_as(
        "UPDATE journeys.schedule_fanout_members SET processed = true \
         WHERE signal_id = $1 AND user_id = $2 AND processed = false RETURNING ordinal",
    )
    .bind(signal_id)
    .bind(user_id)
    .fetch_optional(&mut *tx)
    .await?;
    if claimed.is_none() {
        tx.rollback().await?;
        return Ok(None);
    }
    let active: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM journeys.journey_runs \
          WHERE journey_id = $1 AND user_id = $2 AND status IN ('running','waiting'))",
    )
    .bind(journey_id)
    .bind(user_id)
    .fetch_one(&mut *tx)
    .await?;
    if active {
        tx.commit().await?;
        return Ok(None);
    }
    match reentry_policy {
        "never" => {
            let total: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM journeys.journey_runs WHERE journey_id = $1 AND user_id = $2",
            )
            .bind(journey_id)
            .bind(user_id)
            .fetch_one(&mut *tx)
            .await?;
            if total > 0 {
                tx.commit().await?;
                return Ok(None);
            }
        }
        "after_completion" => {
            let blocked: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM journeys.journey_runs \
                  WHERE journey_id = $1 AND user_id = $2 AND status NOT IN ('cancelled','failed'))",
            )
            .bind(journey_id)
            .bind(user_id)
            .fetch_one(&mut *tx)
            .await?;
            if blocked {
                tx.commit().await?;
                return Ok(None);
            }
        }
        _ => {}
    }
    if let Some((hours, max)) = max_entries {
        let used: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM journeys.journey_runs \
             WHERE journey_id = $1 AND user_id = $2 \
               AND started_at >= clock_timestamp() - make_interval(hours => $3::int)",
        )
        .bind(journey_id)
        .bind(user_id)
        .bind(hours.max(1) as i32)
        .fetch_one(&mut *tx)
        .await?;
        if used >= max.max(1) {
            tx.commit().await?;
            return Ok(None);
        }
    }
    let entry_epoch: i32 = sqlx::query_scalar(
        "SELECT (count(*) + 1)::int FROM journeys.journey_runs \
         WHERE journey_id = $1 AND user_id = $2",
    )
    .bind(journey_id)
    .bind(user_id)
    .fetch_one(&mut *tx)
    .await?;
    let row = sqlx::query(
        "INSERT INTO journeys.journey_runs \
         (journey_id, journey_version, user_id, entry_epoch, current_node_id, context) \
         VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING RETURNING *",
    )
    .bind(journey_id)
    .bind(version)
    .bind(user_id)
    .bind(entry_epoch)
    .bind(entry_node_id)
    .bind(context)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        tx.commit().await?;
        return Ok(None);
    };
    let run = super::runs::run_from_row(&row);
    enqueue_lifecycle(&mut tx, &run, "journey.entered", run.started_at).await?;
    sqlx::query(
        "UPDATE journeys.schedule_fanout_members SET run_id = $3 \
         WHERE signal_id = $1 AND user_id = $2",
    )
    .bind(signal_id)
    .bind(user_id)
    .bind(run.run_id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Some(run))
}
