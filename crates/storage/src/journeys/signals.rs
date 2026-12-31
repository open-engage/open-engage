use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::Result;

use super::*;

// ---- signals ----

pub async fn claim_signals(pool: &PgPool, lease_id: Uuid, limit: i64) -> Result<Vec<Signal>> {
    let rows = sqlx::query(
        "WITH due AS ( \
           SELECT s.signal_id FROM journeys.journey_signals s \
           WHERE (s.status = 'pending' \
              OR (s.status = 'processing' AND s.lease_until < clock_timestamp())) \
             AND NOT EXISTS ( \
               SELECT 1 FROM ops.tasks t \
               WHERE t.kind = 'journey.signal' \
                 AND t.dedupe_key = 'journey.signal:' || s.signal_id::text) \
           ORDER BY s.received_at, s.signal_id LIMIT $1 FOR UPDATE SKIP LOCKED \
         ) \
         UPDATE journeys.journey_signals s SET status = 'processing', lease_id = $2, \
           lease_until = clock_timestamp() + interval '30 seconds', attempts = s.attempts + 1 \
         FROM due WHERE s.signal_id = due.signal_id \
         RETURNING s.signal_id, s.signal_type, s.dedupe_key, s.event_id, s.event_type, \
           s.user_id, s.occurred_at, s.payload",
    )
    .bind(limit)
    .bind(lease_id)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .iter()
        .map(|r| Signal {
            signal_id: r.get("signal_id"),
            signal_type: r.get("signal_type"),
            dedupe_key: r.get("dedupe_key"),
            event_id: r.get("event_id"),
            event_type: r.get("event_type"),
            user_id: r.get("user_id"),
            occurred_at: r.get("occurred_at"),
            payload: r.get("payload"),
        })
        .collect())
}

/// Materialize one scheduled fan-out signal for a cron occurrence.
/// The dedupe key makes repeated worker ticks idempotent per occurrence.
pub async fn insert_scheduled_signal(
    pool: &PgPool,
    journey_id: Uuid,
    version: i32,
    segment_id: Uuid,
    occurrence_at: chrono::DateTime<chrono::Utc>,
) -> Result<bool> {
    let dedupe_key = format!(
        "scheduled:{journey_id}:v{version}:{}",
        occurrence_at.to_rfc3339()
    );
    let payload = serde_json::json!({
        "journey_id": journey_id.to_string(),
        "segment_id": segment_id.to_string(),
    });
    let res = sqlx::query(
        "INSERT INTO journeys.journey_signals \
           (signal_type, dedupe_key, user_id, occurred_at, payload) \
         SELECT 'scheduled', $1, $2, $3, $4 \
         WHERE NOT EXISTS (SELECT 1 FROM journeys.journey_signals WHERE dedupe_key = $1)",
    )
    .bind(dedupe_key)
    .bind(journey_id.to_string())
    .bind(occurrence_at)
    .bind(payload)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn complete_signal(
    pool: &PgPool,
    signal_id: Uuid,
    lease_id: Uuid,
    status: &str,
    error: Option<&str>,
) -> Result<()> {
    sqlx::query(
        "UPDATE journeys.journey_signals SET status = $3, error = $4, \
         processed_at = clock_timestamp(), lease_id = NULL, lease_until = NULL \
         WHERE signal_id = $1 AND lease_id = $2 AND status = 'processing'",
    )
    .bind(signal_id)
    .bind(lease_id)
    .bind(status)
    .bind(error)
    .execute(pool)
    .await?;
    Ok(())
}
