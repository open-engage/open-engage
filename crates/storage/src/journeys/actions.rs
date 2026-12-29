use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use crate::Result;

use super::*;

// ---- goals / attributes / sends / outbound ----

#[allow(clippy::too_many_arguments)]
pub async fn insert_goal(
    pool: &PgPool,
    run_id: Uuid,
    journey_id: Uuid,
    user_id: &str,
    node_id: Option<&str>,
    goal_key: &str,
    event_type: Option<&str>,
    event_id: Option<Uuid>,
    occurred_at: DateTime<Utc>,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO journeys.journey_goals \
         (run_id, journey_id, user_id, node_id, goal_key, event_type, event_id, occurred_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8) \
         ON CONFLICT (run_id, goal_key) DO NOTHING",
    )
    .bind(run_id)
    .bind(journey_id)
    .bind(user_id)
    .bind(node_id)
    .bind(goal_key)
    .bind(event_type)
    .bind(event_id)
    .bind(occurred_at)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn update_attribute(pool: &PgPool, user_id: &str, attrs: Value) -> Result<()> {
    let mut tx = pool.begin().await?;
    sqlx::query(
        "UPDATE identity.profiles SET attributes = attributes || $2::jsonb, \
         updated_at = clock_timestamp() WHERE user_id = $1",
    )
    .bind(user_id)
    .bind(attrs)
    .execute(&mut *tx)
    .await?;
    crate::segments::upsert_dirty(&mut *tx, user_id, &[], "profile").await?;
    tx.commit().await?;
    Ok(())
}

/// Inserts the queued ledger row and its delivery.send job in one transaction.
/// Idempotent by deterministic message_id.
#[allow(clippy::too_many_arguments)]
pub async fn record_send(
    pool: &PgPool,
    message_id: &str,
    idempotency_key: &str,
    user_id: &str,
    channel: &str,
    provider: &str,
    journey_id: Uuid,
    run_id: Uuid,
    node_id: &str,
    journey_version: i32,
    template_id: Option<Uuid>,
) -> Result<()> {
    let mut tx = pool.begin().await?;
    sqlx::query(
        "INSERT INTO delivery.send_ledger \
         (message_id, user_id, channel, origin, idempotency_key, journey_id, run_id, \
          node_id, journey_version, template_id, provider, status) \
         VALUES ($1, $2, $3, 'journey', $4, $5, $6, $7, $8, $9, $10, 'queued') \
         ON CONFLICT (message_id) DO NOTHING",
    )
    .bind(message_id)
    .bind(user_id)
    .bind(channel)
    .bind(idempotency_key)
    .bind(journey_id)
    .bind(run_id)
    .bind(node_id)
    .bind(journey_version)
    .bind(template_id)
    .bind(provider)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO delivery.jobs (kind, payload, dedupe_key) \
         VALUES ('delivery.send', $1, $2) \
         ON CONFLICT (kind, dedupe_key) WHERE dedupe_key IS NOT NULL DO NOTHING",
    )
    .bind(serde_json::json!({"message_id": message_id}))
    .bind(message_id.to_string())
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

/// Explicit nodes are targeted, independent of lifecycle subscriptions.
pub async fn enqueue_webhook_node(
    pool: &PgPool,
    run: &JourneyRun,
    lease: Uuid,
    node_id: &str,
    destination_id: Uuid,
    body: Value,
) -> Result<()> {
    let mut tx = pool.begin().await?;
    let owned: Option<Uuid> = sqlx::query_scalar(
        "SELECT run_id FROM journeys.journey_runs WHERE run_id=$1 AND lease_id=$2
         AND status IN ('running','waiting') AND lease_until > clock_timestamp() FOR UPDATE",
    )
    .bind(run.run_id)
    .bind(lease)
    .fetch_optional(&mut *tx)
    .await?;
    if owned.is_none() {
        return Err(crate::StorageError::Conflict("run lease lost".into()));
    }
    let kind = "journey.webhook";
    let payload = crate::delivery::outbound_envelope(
        kind,
        Utc::now(),
        serde_json::json!({
            "journey_id":run.journey_id,"version":run.journey_version,"run_id":run.run_id,
            "user_id":run.user_id,"node_id":node_id,"payload":body
        }),
    );
    let key = format!(
        "journey-webhook:{}:{node_id}:{}",
        run.run_id, run.journey_version
    );
    let inserted = crate::delivery::enqueue_outbound(
        &mut tx,
        kind,
        Some(&run.user_id),
        &key,
        &payload,
        Some(destination_id),
    )
    .await?;
    if inserted.is_empty() {
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM delivery.outbound_webhook_events
             WHERE destination_id=$1 AND dedupe_key=$2)",
        )
        .bind(destination_id)
        .bind(&key)
        .fetch_one(&mut *tx)
        .await?;
        if !exists {
            return Err(crate::StorageError::NotFound(
                "inactive webhook destination".into(),
            ));
        }
    }
    tx.commit().await?;
    Ok(())
}

pub async fn now(pool: &PgPool) -> Result<DateTime<Utc>> {
    let v: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(pool)
        .await?;
    Ok(v)
}
