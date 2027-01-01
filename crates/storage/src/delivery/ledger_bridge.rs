//! INT-002 delivery-channel bridge between `delivery.send_ledger` and the
//! unified side-effect ledger. Bounded, resumable and idempotent.

use chrono::Utc;
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::integration::{
    create_intent, CreateOutcome, IdempotencyKey, NewIntent, SideEffectKind,
};
use crate::Result;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BridgeReport {
    pub scanned: i64,
    pub enqueued: i64,
    pub existing: i64,
    pub skipped: i64,
}

/// Enqueue intents for up to `limit` queued legacy sends that have not yet
/// been bridged. Dedupe is deterministic (`delivery.send:<message_id>`) so a
/// crash or concurrent worker cannot double-enqueue; the bridge mapping row
/// is written in the same transaction.
pub async fn bridge_pending_sends(pool: &PgPool, limit: usize) -> Result<BridgeReport> {
    let limit = limit.clamp(1, 1_000) as i64;
    let rows = sqlx::query(
        "SELECT l.message_id, l.user_id, l.channel, l.provider \
           FROM delivery.send_ledger l \
          WHERE l.status = 'queued' \
            AND (l.scheduled_at IS NULL OR l.scheduled_at <= clock_timestamp()) \
            AND NOT EXISTS (SELECT 1 FROM integration.delivery_bridge b \
                             WHERE b.message_id = l.message_id) \
          ORDER BY l.created_at, l.message_id \
          LIMIT $1",
    )
    .bind(limit)
    .fetch_all(pool)
    .await?;
    let mut report = BridgeReport {
        scanned: rows.len() as i64,
        ..Default::default()
    };
    for row in rows {
        let message_id: String = row.try_get("message_id")?;
        let user_id: String = row.try_get("user_id")?;
        let channel: String = row.try_get("channel")?;
        let provider: String = row.try_get("provider")?;
        let provider_key = if provider.trim().is_empty() {
            channel.clone()
        } else {
            provider
        };
        let mut tx = pool.begin().await?;
        let intent = NewIntent {
            kind: SideEffectKind::ChannelSend,
            provider_key,
            connection_id: None,
            channel: Some(channel),
            subject_ref: Some(user_id),
            dedupe_key: format!("delivery.send:{message_id}"),
            idempotency_key: IdempotencyKey(format!("delivery.send:{message_id}")),
            payload_ref: serde_json::json!({"message_ref": message_id}),
            due_at: Some(Utc::now()),
            max_attempts: None,
            replay_of: None,
            correlation_id: None,
        };
        let side_effect_id = match create_intent(&mut *tx, intent).await {
            Ok(CreateOutcome::Created(effect)) | Ok(CreateOutcome::Existing(effect)) => {
                effect.side_effect_id
            }
            Err(error) => {
                tx.rollback().await?;
                return Err(crate::StorageError::Conflict(error.to_string()));
            }
        };
        let inserted = sqlx::query(
            "INSERT INTO integration.delivery_bridge (message_id, side_effect_id) \
             VALUES ($1, $2) ON CONFLICT (message_id) DO NOTHING",
        )
        .bind(&message_id)
        .bind(side_effect_id)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        tx.commit().await?;
        if inserted == 1 {
            report.enqueued += 1;
        } else {
            report.existing += 1;
        }
    }
    Ok(report)
}

/// Drain backlog: queued legacy sends still missing a bridge row.
pub async fn bridge_backlog(pool: &PgPool) -> Result<i64> {
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM delivery.send_ledger l \
          WHERE l.status = 'queued' \
            AND NOT EXISTS (SELECT 1 FROM integration.delivery_bridge b \
                             WHERE b.message_id = l.message_id)",
    )
    .fetch_one(pool)
    .await?;
    Ok(count)
}

/// Compatibility mapping: mirror a ledger attempt outcome onto the delivery
/// log row so `/v1/sends`/dashboard delivery views stay unchanged.
pub async fn sync_delivery_outcome(
    pool: &PgPool,
    message_id: &str,
    status: &str,
    reason: Option<&str>,
    provider_message_id: Option<&str>,
) -> Result<()> {
    let ts_sql = match status {
        "accepted" | "processed" => "accepted_at = COALESCE(accepted_at, clock_timestamp()),",
        "failed" | "needs_review" | "unknown" => "failed_at = COALESCE(failed_at, clock_timestamp()),",
        "suppressed" => "suppressed_at = COALESCE(suppressed_at, clock_timestamp()),",
        _ => "",
    };
    let sql = format!(
        "UPDATE delivery.send_ledger \
            SET status = $2, status_reason = $3, \
                provider_message_id = COALESCE($4, provider_message_id), \
                {ts_sql} updated_at = clock_timestamp() \
          WHERE message_id = $1"
    );
    sqlx::query(&sql)
        .bind(message_id)
        .bind(status)
        .bind(reason)
        .bind(provider_message_id)
        .execute(pool)
        .await?;
    Ok(())
}

/// Lookup helper for callbacks: side-effect id bridged to a legacy message.
pub async fn side_effect_for_message(pool: &PgPool, message_id: &str) -> Result<Option<Uuid>> {
    let row: Option<(Uuid,)> = sqlx::query_as(
        "SELECT side_effect_id FROM integration.delivery_bridge WHERE message_id = $1",
    )
    .bind(message_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|(id,)| id))
}

/// INT-003 bridge: enqueue intents for pending connector deliveries and
/// outbound webhook events that have not been bridged yet. Returns counts.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SourceBridgeReport {
    pub connector_scanned: i64,
    pub connector_enqueued: i64,
    pub webhook_scanned: i64,
    pub webhook_enqueued: i64,
}

pub async fn bridge_connector_and_webhooks(
    pool: &PgPool,
    limit: usize,
) -> Result<SourceBridgeReport> {
    let limit = limit.clamp(1, 1_000) as i64;
    let mut report = SourceBridgeReport::default();
    let connectors = sqlx::query(
        "SELECT d.delivery_id, d.subject_id, d.dedupe_key, c.provider \
           FROM delivery.connector_deliveries d \
           JOIN delivery.connector_flows f ON f.flow_id = d.flow_id \
           JOIN delivery.connector_connections c ON c.connection_id = f.connection_id \
          WHERE d.status = 'pending' AND d.due_at <= clock_timestamp() \
            AND NOT EXISTS (SELECT 1 FROM integration.connector_bridge b \
                             WHERE b.source_kind = 'connector_delivery' \
                               AND b.source_id = d.delivery_id::text) \
          ORDER BY d.due_at, d.delivery_id LIMIT $1",
    )
    .bind(limit)
    .fetch_all(pool)
    .await?;
    report.connector_scanned = connectors.len() as i64;
    for row in connectors {
        let id: Uuid = row.try_get("delivery_id")?;
        let subject_id: Option<String> = row.try_get("subject_id")?;
        let _dedupe: String = row.try_get("dedupe_key")?;
        let provider: String = row.try_get("provider")?;
        let intent = NewIntent {
            kind: SideEffectKind::ConnectorOperation,
            provider_key: provider,
            connection_id: None,
            channel: Some("connector".to_string()),
            subject_ref: subject_id,
            dedupe_key: format!("connector.delivery:{id}"),
            idempotency_key: IdempotencyKey(format!("connector.delivery:{id}")),
            payload_ref: serde_json::json!({"delivery_ref": id.to_string()}),
            due_at: Some(Utc::now()),
            max_attempts: None,
            replay_of: None,
            correlation_id: None,
        };
        if let Some(side_effect_id) =
            enqueue_and_record(pool, "connector_delivery", &id.to_string(), intent).await?
        {
            report.connector_enqueued += 1;
            let _ = side_effect_id;
        }
    }

    let webhooks = sqlx::query(
        "SELECT e.webhook_event_id, e.subject_id \
           FROM delivery.outbound_webhook_events e \
          WHERE e.status = 'pending' AND e.due_at <= clock_timestamp() \
            AND NOT EXISTS (SELECT 1 FROM integration.connector_bridge b \
                             WHERE b.source_kind = 'outbound_webhook' \
                               AND b.source_id = e.webhook_event_id::text) \
          ORDER BY e.due_at, e.webhook_event_id LIMIT $1",
    )
    .bind(limit)
    .fetch_all(pool)
    .await?;
    report.webhook_scanned = webhooks.len() as i64;
    for row in webhooks {
        let id: Uuid = row.try_get("webhook_event_id")?;
        let subject_id: Option<String> = row.try_get("subject_id")?;
        let intent = NewIntent {
            kind: SideEffectKind::OutboundWebhook,
            provider_key: "webhook".to_string(),
            connection_id: None,
            channel: Some("webhook".to_string()),
            subject_ref: subject_id,
            dedupe_key: format!("delivery.webhook:{id}"),
            idempotency_key: IdempotencyKey(format!("delivery.webhook:{id}")),
            payload_ref: serde_json::json!({"webhook_ref": id.to_string()}),
            due_at: Some(Utc::now()),
            max_attempts: None,
            replay_of: None,
            correlation_id: None,
        };
        if enqueue_and_record(pool, "outbound_webhook", &id.to_string(), intent)
            .await?
            .is_some()
        {
            report.webhook_enqueued += 1;
        }
    }
    Ok(report)
}

async fn enqueue_and_record(
    pool: &PgPool,
    source_kind: &str,
    source_id: &str,
    intent: NewIntent,
) -> Result<Option<Uuid>> {
    let mut tx = pool.begin().await?;
    let effect = match create_intent(&mut *tx, intent).await {
        Ok(CreateOutcome::Created(effect)) | Ok(CreateOutcome::Existing(effect)) => effect,
        Err(error) => {
            tx.rollback().await?;
            return Err(crate::StorageError::Conflict(error.to_string()));
        }
    };
    let inserted = sqlx::query(
        "INSERT INTO integration.connector_bridge (source_kind, source_id, side_effect_id) \
         VALUES ($1, $2, $3) ON CONFLICT (source_kind, source_id) DO NOTHING",
    )
    .bind(source_kind)
    .bind(source_id)
    .bind(effect.side_effect_id)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    tx.commit().await?;
    Ok((inserted == 1).then_some(effect.side_effect_id))
}

/// Distinct provider keys that currently have pending connector/webhook
/// intents (used to run provider-scoped ledger ticks).
pub async fn pending_source_providers(pool: &PgPool) -> Result<Vec<(String, String)>> {
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT DISTINCT kind, provider_key FROM integration.side_effects \
          WHERE kind IN ('connector_operation', 'outbound_webhook') \
            AND status IN ('pending', 'claimed', 'in_flight', 'unknown', 'needs_review') \
          ORDER BY kind, provider_key LIMIT 100",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows)
}
