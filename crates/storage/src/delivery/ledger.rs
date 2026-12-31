use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{Executor, PgPool, Postgres, Row};
use uuid::Uuid;

use super::model::*;
use super::*;

// ---------------------------------------------------------------------------
// Send ledger
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default)]
pub struct NewLedger {
    pub message_id: String,
    pub user_id: String,
    pub channel: String,
    pub origin: String,
    pub idempotency_key: String,
    pub journey_id: Option<Uuid>,
    pub run_id: Option<Uuid>,
    pub node_id: Option<String>,
    pub journey_version: Option<i32>,
    pub template_id: Option<Uuid>,
    pub recipient_hash: Option<Vec<u8>>,
    pub provider: String,
    pub metadata: Value,
}

/// Insert on a connection/transaction; on idempotency conflict returns
/// the existing row with `false` (second tuple element = inserted?).
pub async fn insert_ledger(
    conn: &mut sqlx::PgConnection,
    row: &NewLedger,
) -> Result<(LedgerRecord, bool)> {
    insert_ledger_with_routing(conn, row, None, true).await
}

/// Connection-aware ledger insert used by routed dispatch. Keeps the legacy
/// `insert_ledger` signature additive for existing callers.
pub async fn insert_ledger_with_routing(
    conn: &mut sqlx::PgConnection,
    row: &NewLedger,
    connection_id: Option<Uuid>,
    allow_fallback: bool,
) -> Result<(LedgerRecord, bool)> {
    let inserted = sqlx::query(&format!(
        "INSERT INTO delivery.send_ledger \
         (message_id,user_id,channel,origin,idempotency_key,journey_id,run_id,node_id,journey_version,template_id,recipient_hash,provider,connection_id,allow_fallback,metadata) \
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15) \
         ON CONFLICT (idempotency_key) DO NOTHING RETURNING {LEDGER_COLS}"
    ))
    .bind(&row.message_id)
    .bind(&row.user_id)
    .bind(&row.channel)
    .bind(&row.origin)
    .bind(&row.idempotency_key)
    .bind(row.journey_id)
    .bind(row.run_id)
    .bind(row.node_id.as_deref())
    .bind(row.journey_version)
    .bind(row.template_id)
    .bind(row.recipient_hash.as_deref())
    .bind(&row.provider)
    .bind(connection_id)
    .bind(allow_fallback)
    .bind(&row.metadata)
    .fetch_optional(&mut *conn)
    .await?;
    match inserted {
        Some(r) => Ok((ledger_from(&r), true)),
        None => {
            let existing = sqlx::query(&format!(
                "SELECT {LEDGER_COLS} FROM delivery.send_ledger WHERE idempotency_key=$1"
            ))
            .bind(&row.idempotency_key)
            .fetch_one(&mut *conn)
            .await?;
            Ok((ledger_from(&existing), false))
        }
    }
}

pub async fn get_ledger<'e, E>(exec: E, message_id: &str) -> Result<Option<LedgerRecord>>
where
    E: Executor<'e, Database = Postgres>,
{
    let row = sqlx::query(&format!(
        "SELECT {LEDGER_COLS} FROM delivery.send_ledger WHERE message_id=$1"
    ))
    .bind(message_id)
    .fetch_optional(exec)
    .await?;
    Ok(row.as_ref().map(ledger_from))
}

#[derive(Debug, Clone)]
pub struct LockedLedger {
    pub ledger: LedgerRecord,
    pub lease_expired: bool,
}

/// Row-locked ledger read for the policy gate; caller keeps the transaction
/// open until the claim/decision commits.
pub async fn lock_ledger(
    conn: &mut sqlx::PgConnection,
    message_id: &str,
) -> Result<Option<LockedLedger>> {
    let row = sqlx::query(&format!(
        "SELECT {LEDGER_COLS}, COALESCE(lease_until <= clock_timestamp(), false) AS lease_expired \
         FROM delivery.send_ledger WHERE message_id=$1 FOR UPDATE"
    ))
    .bind(message_id)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row.map(|r| LockedLedger {
        lease_expired: r.try_get("lease_expired").unwrap_or(false),
        ledger: ledger_from(&r),
    }))
}

pub async fn get_ledger_by_idempotency<'e, E>(exec: E, key: &str) -> Result<Option<LedgerRecord>>
where
    E: Executor<'e, Database = Postgres>,
{
    let row = sqlx::query(&format!(
        "SELECT {LEDGER_COLS} FROM delivery.send_ledger WHERE idempotency_key=$1"
    ))
    .bind(key)
    .fetch_optional(exec)
    .await?;
    Ok(row.as_ref().map(ledger_from))
}

pub async fn get_ledger_by_provider<'e, E>(
    exec: E,
    provider: &str,
    provider_message_id: &str,
) -> Result<Option<LedgerRecord>>
where
    E: Executor<'e, Database = Postgres>,
{
    let row = sqlx::query(&format!(
        "SELECT {LEDGER_COLS} FROM delivery.send_ledger \
         WHERE provider=$1 AND provider_message_id=$2"
    ))
    .bind(provider)
    .bind(provider_message_id)
    .fetch_optional(exec)
    .await?;
    Ok(row.as_ref().map(ledger_from))
}

#[allow(clippy::too_many_arguments)]
pub async fn list_ledger<'e, E>(
    exec: E,
    user_id: Option<&str>,
    status: Option<&str>,
    channel: Option<&str>,
    journey_id: Option<Uuid>,
    run_id: Option<Uuid>,
    after: Option<(DateTime<Utc>, String)>,
    limit: i64,
) -> Result<Vec<LedgerRecord>>
where
    E: Executor<'e, Database = Postgres>,
{
    let rows = sqlx::query(&format!(
        "SELECT {LEDGER_COLS} FROM delivery.send_ledger \
         WHERE ($1::text IS NULL OR user_id=$1) \
         AND ($2::text IS NULL OR status=$2) \
         AND ($3::text IS NULL OR channel=$3) \
         AND ($4::uuid IS NULL OR journey_id=$4) \
         AND ($5::uuid IS NULL OR run_id=$5) \
         AND ($6::timestamptz IS NULL OR (created_at,message_id) < ($6,$7)) \
         ORDER BY created_at DESC, message_id DESC LIMIT $8"
    ))
    .bind(user_id)
    .bind(status)
    .bind(channel)
    .bind(journey_id)
    .bind(run_id)
    .bind(after.as_ref().map(|a| a.0))
    .bind(after.as_ref().map(|a| a.1.clone()))
    .bind(limit)
    .fetch_all(exec)
    .await?;
    Ok(rows.iter().map(ledger_from).collect())
}

/// queued -> sending (lease-fenced); returns true when this caller won.
pub async fn claim_ledger(
    conn: &mut sqlx::PgConnection,
    message_id: &str,
    lease_id: Uuid,
    lease_until: DateTime<Utc>,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE delivery.send_ledger \
         SET status='sending', lease_id=$2, lease_until=$3, attempts=attempts+1, \
             sent_at=COALESCE(sent_at, clock_timestamp()), scheduled_at=NULL, \
             status_reason=NULL, metadata=metadata - 'policy_reason', \
             updated_at=clock_timestamp() \
         WHERE message_id=$1 AND status='queued' \
         AND (scheduled_at IS NULL OR scheduled_at <= clock_timestamp())",
    )
    .bind(message_id)
    .bind(lease_id)
    .bind(lease_until)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() == 1)
}

/// sending (expired lease) -> sending with a fresh lease (provider retry).
pub async fn refence_ledger(
    conn: &mut sqlx::PgConnection,
    message_id: &str,
    lease_id: Uuid,
    lease_until: DateTime<Utc>,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE delivery.send_ledger \
         SET lease_id=$2, lease_until=$3, updated_at=clock_timestamp() \
         WHERE message_id=$1 AND status='sending' AND lease_until <= clock_timestamp()",
    )
    .bind(message_id)
    .bind(lease_id)
    .bind(lease_until)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() == 1)
}

/// Explicitly retryable sending row -> admitted retry with a fresh lease.
/// Clears the retry marker atomically so a crash after admission cannot be
/// mistaken for another safe retry by the gate or reconciler.
pub async fn admit_retry_ledger(
    conn: &mut sqlx::PgConnection,
    message_id: &str,
    lease_id: Uuid,
    lease_until: DateTime<Utc>,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE delivery.send_ledger \
         SET lease_id=$2, lease_until=$3, status_reason=NULL, \
             metadata=metadata - 'policy_reason', updated_at=clock_timestamp() \
         WHERE message_id=$1 AND status='sending' AND lease_until <= clock_timestamp() \
           AND status_reason='provider_rate_limited' AND provider_message_id IS NULL",
    )
    .bind(message_id)
    .bind(lease_id)
    .bind(lease_until)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() == 1)
}

/// Keep an explicitly retryable sending row deferred without clearing its
/// retry marker or changing status.
pub async fn defer_retry_ledger(
    conn: &mut sqlx::PgConnection,
    message_id: &str,
    lease_until: DateTime<Utc>,
    reason: &str,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE delivery.send_ledger \
         SET lease_until=GREATEST(lease_until, $2), \
             metadata=metadata || jsonb_build_object('policy_reason', $3::text), \
             updated_at=clock_timestamp() \
         WHERE message_id=$1 AND status='sending' \
           AND status_reason='provider_rate_limited' AND provider_message_id IS NULL",
    )
    .bind(message_id)
    .bind(lease_until)
    .bind(reason)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() == 1)
}

/// sending -> target (lease-fenced). Sets the matching timestamp column.
pub async fn finish_ledger(
    conn: &mut sqlx::PgConnection,
    message_id: &str,
    lease_id: Uuid,
    status: &str,
    reason: Option<&str>,
    provider_message_id: Option<&str>,
    metadata_merge: &Value,
) -> Result<bool> {
    let ts_col = match status {
        "accepted" => "accepted_at",
        "delivered" => "delivered_at",
        "opened" => "opened_at",
        "clicked" => "clicked_at",
        "bounced" => "bounced_at",
        "failed" => "failed_at",
        "suppressed" => "suppressed_at",
        "reconciled" => "reconciled_at",
        _ => "updated_at",
    };
    let sql = format!(
        "UPDATE delivery.send_ledger \
         SET status=$3, status_reason=$4, lease_id=NULL, lease_until=NULL, \
             provider_message_id=COALESCE($5, provider_message_id), \
             metadata=metadata || $6::jsonb, {ts_col}=clock_timestamp(), updated_at=clock_timestamp() \
         WHERE message_id=$1 AND lease_id=$2 AND status='sending'"
    );
    let res = sqlx::query(&sql)
        .bind(message_id)
        .bind(lease_id)
        .bind(status)
        .bind(reason)
        .bind(provider_message_id)
        .bind(metadata_merge)
        .execute(&mut *conn)
        .await?;
    Ok(res.rows_affected() == 1)
}

/// Lease-fenced status update for provider-webhook transitions (no lease
/// for accepted rows; guard is on current status instead).
pub async fn transition_ledger(
    conn: &mut sqlx::PgConnection,
    message_id: &str,
    from_statuses: &[&str],
    to_status: &str,
    reason: Option<&str>,
    metadata_merge: &Value,
) -> Result<bool> {
    if from_statuses.is_empty() {
        return Ok(false);
    }
    let ts_col = match to_status {
        "accepted" => "accepted_at",
        "delivered" => "delivered_at",
        "opened" => "opened_at",
        "clicked" => "clicked_at",
        "bounced" => "bounced_at",
        "failed" => "failed_at",
        "suppressed" => "suppressed_at",
        "reconciled" => "reconciled_at",
        _ => "updated_at",
    };
    let placeholders: Vec<String> = from_statuses
        .iter()
        .enumerate()
        .map(|(i, _)| format!("${}", i + 5))
        .collect();
    let sql = format!(
        "UPDATE delivery.send_ledger \
         SET status=$2, status_reason=COALESCE($3, status_reason), \
             lease_id=NULL, lease_until=NULL, \
             metadata=metadata || $4::jsonb, {ts_col}=clock_timestamp(), updated_at=clock_timestamp() \
         WHERE message_id=$1 AND status IN ({})",
        placeholders.join(",")
    );
    let mut q = sqlx::query(&sql)
        .bind(message_id)
        .bind(to_status)
        .bind(reason)
        .bind(metadata_merge);
    for s in from_statuses {
        q = q.bind(*s);
    }
    let res = q.execute(&mut *conn).await?;
    Ok(res.rows_affected() == 1)
}

/// Gate block from queued: -> suppressed with reason (lease must be null).
pub async fn suppress_ledger(
    conn: &mut sqlx::PgConnection,
    message_id: &str,
    reason: &str,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE delivery.send_ledger \
         SET status='suppressed', status_reason=$2, suppressed_at=clock_timestamp(), \
             lease_id=NULL, lease_until=NULL, updated_at=clock_timestamp() \
         WHERE message_id=$1 AND status IN ('queued','sending')",
    )
    .bind(message_id)
    .bind(reason)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() == 1)
}

/// Quiet-hours hold: stays queued with scheduled_at.
pub async fn hold_ledger(
    conn: &mut sqlx::PgConnection,
    message_id: &str,
    scheduled_at: DateTime<Utc>,
    reason: &str,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE delivery.send_ledger \
         SET scheduled_at=$2, status_reason=$3, \
             metadata=metadata || jsonb_build_object('policy_reason', $3::text), \
             updated_at=clock_timestamp() \
         WHERE message_id=$1 AND status='queued'",
    )
    .bind(message_id)
    .bind(scheduled_at)
    .bind(reason)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() == 1)
}

/// sending -> queued (retryable provider outcome or reconciler requeue).
pub async fn requeue_ledger(
    conn: &mut sqlx::PgConnection,
    message_id: &str,
    scheduled_at: Option<DateTime<Utc>>,
    reason: Option<&str>,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE delivery.send_ledger \
         SET status='queued', lease_id=NULL, lease_until=NULL, scheduled_at=$2, \
             status_reason=COALESCE($3,status_reason), updated_at=clock_timestamp() \
         WHERE message_id=$1 AND status='sending'",
    )
    .bind(message_id)
    .bind(scheduled_at)
    .bind(reason)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() == 1)
}

/// Expired `sending` rows without a live job retry: reconcile when the
/// provider id was recorded, otherwise keep an operator-visible unresolved
/// failure instead of blindly resending an ambiguous dispatch.
pub async fn extend_sending_lease(
    conn: &mut sqlx::PgConnection,
    message_id: &str,
    lease_id: Uuid,
    lease_until: DateTime<Utc>,
    reason: &str,
    metadata_merge: &Value,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE delivery.send_ledger \
         SET lease_until=$3, status_reason=$4, metadata=metadata || $5::jsonb, updated_at=clock_timestamp() \
         WHERE message_id=$1 AND lease_id=$2 AND status='sending'",
    )
    .bind(message_id)
    .bind(lease_id)
    .bind(lease_until)
    .bind(reason)
    .bind(metadata_merge)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() == 1)
}

pub async fn update_ledger_route(
    conn: &mut sqlx::PgConnection,
    message_id: &str,
    provider_key: &str,
    connection_id: Option<Uuid>,
) -> Result<()> {
    sqlx::query(
        "UPDATE delivery.send_ledger SET provider=$2, connection_id=$3, \
         updated_at=clock_timestamp() WHERE message_id=$1",
    )
    .bind(message_id)
    .bind(provider_key)
    .bind(connection_id)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn lock_sending_recipient_hash(
    conn: &mut sqlx::PgConnection,
    message_id: &str,
    lease_id: Uuid,
) -> Result<Option<Option<Vec<u8>>>> {
    let row: Option<Option<Vec<u8>>> = sqlx::query_scalar(
        "SELECT recipient_hash FROM delivery.send_ledger \
         WHERE message_id=$1 AND lease_id=$2 AND status='sending' \
         AND lease_until > clock_timestamp() FOR UPDATE",
    )
    .bind(message_id)
    .bind(lease_id)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row)
}

pub async fn set_sending_recipient_hash(
    conn: &mut sqlx::PgConnection,
    message_id: &str,
    lease_id: Uuid,
    recipient_hash: &[u8],
) -> Result<bool> {
    let updated = sqlx::query(
        "UPDATE delivery.send_ledger SET recipient_hash=$3, updated_at=clock_timestamp() \
         WHERE message_id=$1 AND lease_id=$2 AND status='sending' \
         AND lease_until > clock_timestamp()",
    )
    .bind(message_id)
    .bind(lease_id)
    .bind(recipient_hash)
    .execute(&mut *conn)
    .await?
    .rows_affected();
    Ok(updated == 1)
}

pub async fn reconcile_stale_sending(pool: &PgPool) -> Result<i64> {
    let res = sqlx::query(
        "UPDATE delivery.send_ledger s \
         SET status=CASE WHEN s.provider_message_id IS NOT NULL THEN 'reconciled' ELSE 'failed' END, \
             status_reason=CASE WHEN s.provider_message_id IS NOT NULL THEN 'ambiguous_timeout' ELSE 'ambiguous_unresolved' END, \
             reconciled_at=CASE WHEN s.provider_message_id IS NOT NULL THEN clock_timestamp() ELSE reconciled_at END, \
             failed_at=CASE WHEN s.provider_message_id IS NULL THEN clock_timestamp() ELSE failed_at END, \
             metadata=s.metadata || CASE WHEN s.provider_message_id IS NULL \
                 THEN '{\"manual_review_required\": true}'::jsonb ELSE '{}'::jsonb END, \
             lease_id=NULL, lease_until=NULL, updated_at=clock_timestamp() \
         WHERE s.status='sending' AND s.lease_until < clock_timestamp() \
         AND NOT EXISTS (SELECT 1 FROM delivery.jobs j \
             WHERE j.kind='delivery.send' AND j.status IN ('pending','failed','processing') \
             AND j.payload->>'message_id' = s.message_id)",
    )
    .execute(pool)
    .await?;
    Ok(res.rows_affected() as i64)
}
