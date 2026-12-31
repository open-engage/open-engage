use chrono::{DateTime, Utc};
use serde_json::Value;
use uuid::Uuid;

use super::*;

// ---------------------------------------------------------------------------
// Provider events
// ---------------------------------------------------------------------------

/// Insert a legacy (unscoped) provider event; returns true when the row was
/// inserted (false = duplicate). The caller applies side effects only when true.
#[allow(clippy::too_many_arguments)]
pub async fn insert_provider_event(
    conn: &mut sqlx::PgConnection,
    provider: &str,
    provider_event_id: &str,
    event_type: &str,
    message_id: Option<&str>,
    provider_message_id: Option<&str>,
    recipient_hash: Option<&[u8]>,
    occurred_at: Option<DateTime<Utc>>,
    payload: &Value,
    payload_sha256: &[u8; 32],
) -> Result<bool> {
    insert_scoped_provider_event(
        conn,
        None,
        provider,
        provider_event_id,
        event_type,
        message_id,
        provider_message_id,
        recipient_hash,
        occurred_at,
        payload,
        payload_sha256,
    )
    .await
}

/// Insert a provider event scoped to a connection (or unscoped when `None`).
/// Dedupe follows the schema's partial unique indexes: per connection for
/// scoped rows and per `(provider, provider_event_id)` for legacy null rows.
#[allow(clippy::too_many_arguments)]
pub async fn insert_scoped_provider_event(
    conn: &mut sqlx::PgConnection,
    connection_id: Option<Uuid>,
    provider: &str,
    provider_event_id: &str,
    event_type: &str,
    message_id: Option<&str>,
    provider_message_id: Option<&str>,
    recipient_hash: Option<&[u8]>,
    occurred_at: Option<DateTime<Utc>>,
    payload: &Value,
    payload_sha256: &[u8; 32],
) -> Result<bool> {
    let res = sqlx::query(
        "INSERT INTO delivery.provider_events \
         (provider,provider_event_id,connection_id,event_type,message_id,provider_message_id,recipient_hash,occurred_at,payload,payload_sha256,status) \
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,'pending') \
         ON CONFLICT DO NOTHING",
    )
    .bind(provider)
    .bind(provider_event_id)
    .bind(connection_id)
    .bind(event_type)
    .bind(message_id)
    .bind(provider_message_id)
    .bind(recipient_hash)
    .bind(occurred_at)
    .bind(payload)
    .bind(payload_sha256.as_slice())
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() == 1)
}

pub async fn mark_provider_event_processed(
    conn: &mut sqlx::PgConnection,
    provider: &str,
    provider_event_id: &str,
    error: Option<&str>,
) -> Result<()> {
    let status = if error.is_some() {
        "failed"
    } else {
        "processed"
    };
    sqlx::query(&format!(
        "UPDATE delivery.provider_events SET status='{status}', processed_at=clock_timestamp(), \
         error=$3 WHERE provider=$1 AND provider_event_id=$2"
    ))
    .bind(provider)
    .bind(provider_event_id)
    .bind(error)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Mark the event belonging to a specific connection (or legacy null scope).
pub async fn mark_scoped_provider_event_processed(
    conn: &mut sqlx::PgConnection,
    connection_id: Option<Uuid>,
    provider: &str,
    provider_event_id: &str,
    error: Option<&str>,
) -> Result<()> {
    let status = if error.is_some() {
        "failed"
    } else {
        "processed"
    };
    sqlx::query(&format!(
        "UPDATE delivery.provider_events SET status='{status}', processed_at=clock_timestamp(), \
         error=$4 WHERE provider=$2 AND provider_event_id=$3 \
         AND connection_id IS NOT DISTINCT FROM $1"
    ))
    .bind(connection_id)
    .bind(provider)
    .bind(provider_event_id)
    .bind(error)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Resolve a legacy event's unique connection scope, when one exists.
pub async fn provider_event_connection_id(
    pool: &sqlx::PgPool,
    provider: &str,
    provider_event_id: &str,
) -> Result<Option<Option<Uuid>>> {
    use sqlx::Row;
    let row = sqlx::query(
        "SELECT connection_id FROM delivery.provider_events \
         WHERE provider=$1 AND provider_event_id=$2 \
         ORDER BY (connection_id IS NULL) DESC, created_at DESC LIMIT 1",
    )
    .bind(provider)
    .bind(provider_event_id)
    .fetch_optional(pool)
    .await?;
    match row {
        Some(row) => Ok(Some(row.try_get("connection_id")?)),
        None => Ok(None),
    }
}
