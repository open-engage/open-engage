use chrono::{DateTime, Utc};
use serde_json::Value;

use super::*;

// ---------------------------------------------------------------------------
// Provider events
// ---------------------------------------------------------------------------

/// Insert a provider event; returns true when the row was inserted (false =
/// duplicate). The caller applies side effects only when true.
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
    let res = sqlx::query(
        "INSERT INTO delivery.provider_events \
         (provider,provider_event_id,event_type,message_id,provider_message_id,recipient_hash,occurred_at,payload,payload_sha256,status) \
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,'pending') \
         ON CONFLICT (provider,provider_event_id) DO NOTHING",
    )
    .bind(provider)
    .bind(provider_event_id)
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
