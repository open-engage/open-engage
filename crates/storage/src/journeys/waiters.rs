use chrono::{DateTime, Utc};
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::Result;

use super::*;

// ---- waiters ----

fn waiter_from_row(r: &sqlx::postgres::PgRow) -> Waiter {
    Waiter {
        run_id: r.get("run_id"),
        node_id: r.get("node_id"),
        journey_id: r.get("journey_id"),
        user_id: r.get("user_id"),
        wait_type: r.get("wait_type"),
        event_type: r.get("event_type"),
        due_at: r.get("due_at"),
    }
}

const WAITER_COLS: &str =
    "w.run_id, w.node_id, w.journey_id, w.user_id, w.wait_type, w.event_type, w.due_at";

#[allow(clippy::too_many_arguments)]
pub async fn insert_waiter(
    pool: &PgPool,
    run_id: Uuid,
    node_id: &str,
    journey_id: Uuid,
    user_id: &str,
    wait_type: &str,
    event_type: Option<&str>,
    due_at: Option<DateTime<Utc>>,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO journeys.journey_waiters \
         (run_id, node_id, journey_id, user_id, wait_type, event_type, due_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT (run_id, node_id) DO NOTHING",
    )
    .bind(run_id)
    .bind(node_id)
    .bind(journey_id)
    .bind(user_id)
    .bind(wait_type)
    .bind(event_type)
    .bind(due_at)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn claim_due_waiters(pool: &PgPool, lease_id: Uuid, limit: i64) -> Result<Vec<Waiter>> {
    let rows = sqlx::query(&format!(
        "WITH due AS ( \
           SELECT w.run_id, w.node_id FROM journeys.journey_waiters w \
           WHERE (w.status = 'waiting' \
                  OR (w.status = 'claimed' AND w.lease_until < clock_timestamp())) \
             AND w.due_at IS NOT NULL AND w.due_at <= clock_timestamp() \
             AND NOT EXISTS ( \
               SELECT 1 FROM ops.tasks t \
               WHERE t.kind IN ('journey.timer', 'journey.event_waiter') \
                 AND t.dedupe_key = 'journey.waiter:' || w.run_id::text || ':' || w.node_id) \
           ORDER BY w.due_at LIMIT $1 FOR UPDATE SKIP LOCKED \
         ) \
         UPDATE journeys.journey_waiters w SET status = 'claimed', lease_id = $2, \
           lease_until = clock_timestamp() + interval '30 seconds', \
           claimed_at = clock_timestamp(), attempts = w.attempts + 1 \
         FROM due WHERE w.run_id = due.run_id AND w.node_id = due.node_id \
         RETURNING {WAITER_COLS}"
    ))
    .bind(limit)
    .bind(lease_id)
    .fetch_all(pool)
    .await?;
    Ok(rows.iter().map(waiter_from_row).collect())
}

pub async fn claim_waiters_for_event(
    pool: &PgPool,
    event_type: &str,
    user_id: &str,
    lease_id: Uuid,
    limit: i64,
) -> Result<Vec<Waiter>> {
    let rows = sqlx::query(&format!(
        "WITH matched AS ( \
           SELECT w.run_id, w.node_id FROM journeys.journey_waiters w \
           WHERE (w.status = 'waiting' \
                  OR (w.status = 'claimed' AND w.lease_until < clock_timestamp())) \
             AND w.wait_type = 'event' \
             AND w.event_type = $1 AND w.user_id = $2 \
             AND NOT EXISTS ( \
               SELECT 1 FROM ops.tasks t \
               WHERE t.kind IN ('journey.timer', 'journey.event_waiter') \
                 AND t.dedupe_key = 'journey.waiter:' || w.run_id::text || ':' || w.node_id) \
           ORDER BY w.created_at LIMIT $3 FOR UPDATE SKIP LOCKED \
         ) \
         UPDATE journeys.journey_waiters w SET status = 'claimed', lease_id = $4, \
           lease_until = clock_timestamp() + interval '30 seconds', \
           claimed_at = clock_timestamp(), attempts = w.attempts + 1 \
         FROM matched WHERE w.run_id = matched.run_id AND w.node_id = matched.node_id \
         RETURNING {WAITER_COLS}"
    ))
    .bind(event_type)
    .bind(user_id)
    .bind(limit)
    .bind(lease_id)
    .fetch_all(pool)
    .await?;
    Ok(rows.iter().map(waiter_from_row).collect())
}

pub async fn waiter_status(pool: &PgPool, run_id: Uuid, node_id: &str) -> Result<Option<String>> {
    let status: Option<String> = sqlx::query_scalar(
        "SELECT status FROM journeys.journey_waiters WHERE run_id = $1 AND node_id = $2",
    )
    .bind(run_id)
    .bind(node_id)
    .fetch_optional(pool)
    .await?;
    Ok(status)
}

pub async fn fire_waiter(
    pool: &PgPool,
    run_id: Uuid,
    node_id: &str,
    lease_id: Uuid,
    reason: &str,
    event_id: Option<Uuid>,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE journeys.journey_waiters SET status = 'fired', fired_reason = $4, \
         fired_by_event_id = $5, completed_at = clock_timestamp(), \
         lease_id = NULL, lease_until = NULL \
         WHERE run_id = $1 AND node_id = $2 AND lease_id = $3 AND status = 'claimed'",
    )
    .bind(run_id)
    .bind(node_id)
    .bind(lease_id)
    .bind(reason)
    .bind(event_id)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn cancel_waiter(pool: &PgPool, run_id: Uuid, node_id: &str, reason: &str) -> Result<()> {
    sqlx::query(
        "UPDATE journeys.journey_waiters SET status = 'cancelled', fired_reason = $3, \
         completed_at = clock_timestamp(), lease_id = NULL, lease_until = NULL \
         WHERE run_id = $1 AND node_id = $2 AND status IN ('waiting', 'claimed')",
    )
    .bind(run_id)
    .bind(node_id)
    .bind(reason)
    .execute(pool)
    .await?;
    Ok(())
}

/// Defer a claimed waiter to a later due time (quiet-hours resume check).
pub async fn reschedule_waiter(
    pool: &PgPool,
    run_id: Uuid,
    node_id: &str,
    lease_id: Uuid,
    due_at: DateTime<Utc>,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE journeys.journey_waiters SET status = 'waiting', due_at = $4, \
         lease_id = NULL, lease_until = NULL \
         WHERE run_id = $1 AND node_id = $2 AND lease_id = $3 AND status = 'claimed'",
    )
    .bind(run_id)
    .bind(node_id)
    .bind(lease_id)
    .bind(due_at)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn release_waiter(
    pool: &PgPool,
    run_id: Uuid,
    node_id: &str,
    lease_id: Uuid,
) -> Result<()> {
    sqlx::query(
        "UPDATE journeys.journey_waiters SET status = 'waiting', lease_id = NULL, lease_until = NULL \
         WHERE run_id = $1 AND node_id = $2 AND lease_id = $3 AND status = 'claimed'",
    )
    .bind(run_id)
    .bind(node_id)
    .bind(lease_id)
    .execute(pool)
    .await?;
    Ok(())
}
