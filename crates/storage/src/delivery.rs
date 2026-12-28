//! Delivery storage: templates, send ledger, jobs, suppressions, provider
//! events, destinations/outbound webhooks, usage counters, audit chain.
//! All SQL for CARD-007/008 lives here; engine/routes call these helpers.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{Executor, PgPool, Postgres, Row};
use uuid::Uuid;

pub type Result<T> = std::result::Result<T, crate::StorageError>;

// ---------------------------------------------------------------------------
// Records
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct TemplateRecord {
    pub template_id: Uuid,
    pub name: String,
    pub channel: String,
    pub version: i32,
    pub status: String,
    pub subject: Option<String>,
    pub body: String,
    pub from_email: Option<String>,
    pub from_name: Option<String>,
    pub reply_to: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct LedgerRecord {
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
    pub provider_message_id: Option<String>,
    pub status: String,
    pub status_reason: Option<String>,
    pub attempts: i32,
    pub scheduled_at: Option<DateTime<Utc>>,
    pub sent_at: Option<DateTime<Utc>>,
    pub accepted_at: Option<DateTime<Utc>>,
    pub delivered_at: Option<DateTime<Utc>>,
    pub opened_at: Option<DateTime<Utc>>,
    pub clicked_at: Option<DateTime<Utc>>,
    pub bounced_at: Option<DateTime<Utc>>,
    pub failed_at: Option<DateTime<Utc>>,
    pub suppressed_at: Option<DateTime<Utc>>,
    pub reconciled_at: Option<DateTime<Utc>>,
    pub metadata: Value,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct DestinationRecord {
    pub destination_id: Uuid,
    pub name: String,
    pub status: String,
    pub endpoint_url: String,
    pub event_types: Vec<String>,
    pub concurrency_limit: i32,
    pub timeout_ms: i32,
    pub max_attempts: i32,
    pub signing_secret_ciphertext: Vec<u8>,
    pub signing_secret_nonce: Vec<u8>,
    pub signing_secret_rotated_at: Option<DateTime<Utc>>,
    pub last_tested_at: Option<DateTime<Utc>>,
    pub last_test_status: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct OutboundRecord {
    pub webhook_event_id: Uuid,
    pub destination_id: Uuid,
    pub event_type: String,
    pub subject_id: Option<String>,
    pub dedupe_key: String,
    pub payload: Value,
    pub status: String,
    pub attempts: i32,
    pub due_at: DateTime<Utc>,
    pub last_status_code: Option<i32>,
    pub last_error: Option<String>,
    pub delivered_at: Option<DateTime<Utc>>,
    pub dead_lettered_at: Option<DateTime<Utc>>,
    pub replay_of: Option<Uuid>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct JobRecord {
    pub job_id: Uuid,
    pub kind: String,
    pub status: String,
    pub payload: Value,
    pub dedupe_key: Option<String>,
    pub attempt: i32,
    pub max_attempts: i32,
    pub due_at: DateTime<Utc>,
    pub last_error: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

fn get<T>(row: &sqlx::postgres::PgRow, col: &str) -> T
where
    T: for<'a> sqlx::decode::Decode<'a, Postgres> + sqlx::types::Type<Postgres> + Send + Default,
{
    // Columns are always selected explicitly in this file; fall back to
    // the type default instead of panicking if a column is absent.
    row.try_get::<T, _>(col).unwrap_or_default()
}

fn template_from(row: &sqlx::postgres::PgRow) -> TemplateRecord {
    TemplateRecord {
        template_id: get(row, "template_id"),
        name: get(row, "name"),
        channel: get(row, "channel"),
        version: get(row, "version"),
        status: get(row, "status"),
        subject: get(row, "subject"),
        body: get(row, "body"),
        from_email: get(row, "from_email"),
        from_name: get(row, "from_name"),
        reply_to: get(row, "reply_to"),
        created_at: get(row, "created_at"),
        updated_at: get(row, "updated_at"),
    }
}

fn ledger_from(row: &sqlx::postgres::PgRow) -> LedgerRecord {
    LedgerRecord {
        message_id: get(row, "message_id"),
        user_id: get(row, "user_id"),
        channel: get(row, "channel"),
        origin: get(row, "origin"),
        idempotency_key: get(row, "idempotency_key"),
        journey_id: get(row, "journey_id"),
        run_id: get(row, "run_id"),
        node_id: get(row, "node_id"),
        journey_version: get(row, "journey_version"),
        template_id: get(row, "template_id"),
        recipient_hash: get(row, "recipient_hash"),
        provider: get(row, "provider"),
        provider_message_id: get(row, "provider_message_id"),
        status: get(row, "status"),
        status_reason: get(row, "status_reason"),
        attempts: get(row, "attempts"),
        scheduled_at: get(row, "scheduled_at"),
        sent_at: get(row, "sent_at"),
        accepted_at: get(row, "accepted_at"),
        delivered_at: get(row, "delivered_at"),
        opened_at: get(row, "opened_at"),
        clicked_at: get(row, "clicked_at"),
        bounced_at: get(row, "bounced_at"),
        failed_at: get(row, "failed_at"),
        suppressed_at: get(row, "suppressed_at"),
        reconciled_at: get(row, "reconciled_at"),
        metadata: get(row, "metadata"),
        created_at: get(row, "created_at"),
        updated_at: get(row, "updated_at"),
    }
}

fn destination_from(row: &sqlx::postgres::PgRow) -> DestinationRecord {
    DestinationRecord {
        destination_id: get(row, "destination_id"),
        name: get(row, "name"),
        status: get(row, "status"),
        endpoint_url: get(row, "endpoint_url"),
        event_types: get(row, "event_types"),
        concurrency_limit: get(row, "concurrency_limit"),
        timeout_ms: get(row, "timeout_ms"),
        max_attempts: get(row, "max_attempts"),
        signing_secret_ciphertext: get(row, "signing_secret_ciphertext"),
        signing_secret_nonce: get(row, "signing_secret_nonce"),
        signing_secret_rotated_at: get(row, "signing_secret_rotated_at"),
        last_tested_at: get(row, "last_tested_at"),
        last_test_status: get(row, "last_test_status"),
        created_at: get(row, "created_at"),
        updated_at: get(row, "updated_at"),
    }
}

fn outbound_from(row: &sqlx::postgres::PgRow) -> OutboundRecord {
    OutboundRecord {
        webhook_event_id: get(row, "webhook_event_id"),
        destination_id: get(row, "destination_id"),
        event_type: get(row, "event_type"),
        subject_id: get(row, "subject_id"),
        dedupe_key: get(row, "dedupe_key"),
        payload: get(row, "payload"),
        status: get(row, "status"),
        attempts: get(row, "attempts"),
        due_at: get(row, "due_at"),
        last_status_code: get(row, "last_status_code"),
        last_error: get(row, "last_error"),
        delivered_at: get(row, "delivered_at"),
        dead_lettered_at: get(row, "dead_lettered_at"),
        replay_of: get(row, "replay_of"),
        created_at: get(row, "created_at"),
        updated_at: get(row, "updated_at"),
    }
}

fn job_from(row: &sqlx::postgres::PgRow) -> JobRecord {
    JobRecord {
        job_id: get(row, "job_id"),
        kind: get(row, "kind"),
        status: get(row, "status"),
        payload: get(row, "payload"),
        dedupe_key: get(row, "dedupe_key"),
        attempt: get(row, "attempt"),
        max_attempts: get(row, "max_attempts"),
        due_at: get(row, "due_at"),
        last_error: get(row, "last_error"),
        created_at: get(row, "created_at"),
        updated_at: get(row, "updated_at"),
    }
}

const TEMPLATE_COLS: &str =
    "template_id,name,channel,version,status,subject,body,from_email,from_name,reply_to,created_at,updated_at";
const LEDGER_COLS: &str = "message_id,user_id,channel,origin,idempotency_key,journey_id,run_id,node_id,journey_version,template_id,recipient_hash,provider,provider_message_id,status,status_reason,attempts,scheduled_at,sent_at,accepted_at,delivered_at,opened_at,clicked_at,bounced_at,failed_at,suppressed_at,reconciled_at,metadata,created_at,updated_at";
const DESTINATION_COLS: &str = "destination_id,name,status,endpoint_url,event_types,concurrency_limit,timeout_ms,max_attempts,signing_secret_ciphertext,signing_secret_nonce,signing_secret_rotated_at,last_tested_at,last_test_status,created_at,updated_at";
const OUTBOUND_COLS: &str = "webhook_event_id,destination_id,event_type,subject_id,dedupe_key,payload,status,attempts,due_at,last_status_code,last_error,delivered_at,dead_lettered_at,replay_of,created_at,updated_at";
const JOB_COLS: &str =
    "job_id,kind,status,payload,dedupe_key,attempt,max_attempts,due_at,last_error,created_at,updated_at";

// ---------------------------------------------------------------------------
// Templates
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
pub async fn insert_template<'e, E>(
    exec: E,
    name: &str,
    channel: &str,
    status: &str,
    subject: Option<&str>,
    body: &str,
    from_email: Option<&str>,
    from_name: Option<&str>,
    reply_to: Option<&str>,
    created_by: &str,
) -> Result<TemplateRecord>
where
    E: Executor<'e, Database = Postgres>,
{
    let row = sqlx::query(&format!(
        "INSERT INTO delivery.templates (name,channel,status,subject,body,from_email,from_name,reply_to,created_by) \
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9) RETURNING {TEMPLATE_COLS}"
    ))
    .bind(name)
    .bind(channel)
    .bind(status)
    .bind(subject)
    .bind(body)
    .bind(from_email)
    .bind(from_name)
    .bind(reply_to)
    .bind(created_by)
    .fetch_one(exec)
    .await?;
    Ok(template_from(&row))
}

pub async fn get_template<'e, E>(exec: E, id: Uuid) -> Result<Option<TemplateRecord>>
where
    E: Executor<'e, Database = Postgres>,
{
    let row = sqlx::query(&format!(
        "SELECT {TEMPLATE_COLS} FROM delivery.templates WHERE template_id=$1"
    ))
    .bind(id)
    .fetch_optional(exec)
    .await?;
    Ok(row.as_ref().map(template_from))
}

pub async fn list_templates<'e, E>(
    exec: E,
    channel: Option<&str>,
    after: Option<(DateTime<Utc>, Uuid)>,
    limit: i64,
) -> Result<Vec<TemplateRecord>>
where
    E: Executor<'e, Database = Postgres>,
{
    let rows = sqlx::query(&format!(
        "SELECT {TEMPLATE_COLS} FROM delivery.templates \
         WHERE ($1::text IS NULL OR channel=$1) \
         AND ($2::timestamptz IS NULL OR (created_at,template_id) < ($2,$3)) \
         ORDER BY created_at DESC, template_id DESC LIMIT $4"
    ))
    .bind(channel)
    .bind(after.map(|a| a.0))
    .bind(after.map(|a| a.1))
    .bind(limit)
    .fetch_all(exec)
    .await?;
    Ok(rows.iter().map(template_from).collect())
}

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
    let inserted = sqlx::query(&format!(
        "INSERT INTO delivery.send_ledger \
         (message_id,user_id,channel,origin,idempotency_key,journey_id,run_id,node_id,journey_version,template_id,recipient_hash,provider,metadata) \
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13) \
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
             metadata=metadata || '{\"policy_reason\":\"quiet_hours\"}'::jsonb, \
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

/// sending with expired lease and no scheduled job retry: reconcile when a
/// provider id exists, else requeue. Returns number of rows touched.
pub async fn reconcile_stale_sending(pool: &PgPool) -> Result<i64> {
    let res = sqlx::query(
        "UPDATE delivery.send_ledger s \
         SET status=CASE WHEN s.provider_message_id IS NOT NULL THEN 'reconciled' ELSE 'queued' END, \
             status_reason='lease_expired', \
             reconciled_at=CASE WHEN s.provider_message_id IS NOT NULL THEN clock_timestamp() ELSE reconciled_at END, \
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

// ---------------------------------------------------------------------------
// Suppressions / consents / profiles
// ---------------------------------------------------------------------------

pub async fn is_suppressed<'e, E>(exec: E, channel: &str, recipient_hash: &[u8]) -> Result<bool>
where
    E: Executor<'e, Database = Postgres>,
{
    let row: (bool,) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM delivery.suppressions \
         WHERE channel=$1 AND recipient_hash=$2 \
         AND (expires_at IS NULL OR expires_at > clock_timestamp()))",
    )
    .bind(channel)
    .bind(recipient_hash)
    .fetch_one(exec)
    .await?;
    Ok(row.0)
}

pub async fn upsert_suppression(
    conn: &mut sqlx::PgConnection,
    channel: &str,
    recipient_hash: &[u8],
    reason: &str,
    source: &str,
    metadata: &Value,
    user_id: Option<&str>,
) -> Result<()> {
    let mut meta = metadata.clone();
    if let Some(uid) = user_id {
        if let Some(obj) = meta.as_object_mut() {
            obj.insert("user_id".into(), Value::String(uid.to_string()));
        }
    }
    sqlx::query(
        "INSERT INTO delivery.suppressions (channel,recipient_hash,reason,source,metadata) \
         VALUES ($1,$2,$3,$4,$5) \
         ON CONFLICT (channel,recipient_hash) DO NOTHING",
    )
    .bind(channel)
    .bind(recipient_hash)
    .bind(reason)
    .bind(source)
    .bind(&meta)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn delete_suppression_reason(
    conn: &mut sqlx::PgConnection,
    channel: &str,
    recipient_hash: &[u8],
    reason: &str,
) -> Result<bool> {
    let res = sqlx::query(
        "DELETE FROM delivery.suppressions WHERE channel=$1 AND recipient_hash=$2 AND reason=$3",
    )
    .bind(channel)
    .bind(recipient_hash)
    .bind(reason)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() == 1)
}

pub async fn latest_consent<'e, E>(
    exec: E,
    user_id: &str,
    channel: &str,
    purpose: &str,
) -> Result<Option<String>>
where
    E: Executor<'e, Database = Postgres>,
{
    let row: Option<(String,)> = sqlx::query_as(
        "SELECT status FROM identity.consents \
         WHERE user_id=$1 AND channel=$2 AND purpose=$3 \
         ORDER BY occurred_at DESC, recorded_at DESC, consent_id DESC LIMIT 1",
    )
    .bind(user_id)
    .bind(channel)
    .bind(purpose)
    .fetch_optional(exec)
    .await?;
    Ok(row.map(|r| r.0))
}

pub async fn is_erased<'e, E>(exec: E, user_id: &str) -> Result<bool>
where
    E: Executor<'e, Database = Postgres>,
{
    let row: (bool,) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM identity.deletion_requests WHERE user_id=$1) \
         OR EXISTS (SELECT 1 FROM identity.profiles WHERE user_id=$1 AND status='erased')",
    )
    .bind(user_id)
    .fetch_one(exec)
    .await?;
    Ok(row.0)
}

pub struct ProfileInfo {
    pub exists: bool,
    pub erased: bool,
    pub email_hash: Option<Vec<u8>>,
    pub phone_hash: Option<Vec<u8>>,
    pub attributes: Value,
    pub pii_ref: Option<Uuid>,
}

pub async fn profile_info(pool: &PgPool, user_id: &str) -> Result<ProfileInfo> {
    let row = sqlx::query(
        "SELECT email_hash, phone_hash, attributes, pii_ref, status \
         FROM identity.profiles WHERE user_id=$1",
    )
    .bind(user_id)
    .fetch_optional(pool)
    .await?;
    match row {
        None => Ok(ProfileInfo {
            exists: false,
            erased: is_erased(pool, user_id).await.unwrap_or(false),
            email_hash: None,
            phone_hash: None,
            attributes: serde_json::json!({}),
            pii_ref: None,
        }),
        Some(r) => {
            let status: String = r.try_get("status").unwrap_or_default();
            let erased = status == "erased" || is_erased(pool, user_id).await.unwrap_or(false);
            Ok(ProfileInfo {
                exists: true,
                erased,
                email_hash: r.try_get("email_hash").unwrap_or_default(),
                phone_hash: r.try_get("phone_hash").unwrap_or_default(),
                attributes: r
                    .try_get("attributes")
                    .unwrap_or_else(|_| serde_json::json!({})),
                pii_ref: r.try_get("pii_ref").unwrap_or_default(),
            })
        }
    }
}

pub async fn find_user_by_hash<'e, E>(exec: E, channel: &str, hash: &[u8]) -> Result<Option<String>>
where
    E: Executor<'e, Database = Postgres>,
{
    let col = if channel == "sms" {
        "phone_hash"
    } else {
        "email_hash"
    };
    let sql = format!("SELECT user_id FROM identity.profiles WHERE {col}=$1 LIMIT 1");
    let row: Option<(String,)> = sqlx::query_as(&sql).bind(hash).fetch_optional(exec).await?;
    Ok(row.map(|r| r.0))
}

/// PII vault ciphertext lookup (decryption lives in engine).
pub async fn pii_vault<'e, E>(exec: E, user_id: &str) -> Result<Option<(Vec<u8>, Vec<u8>, Vec<u8>)>>
where
    E: Executor<'e, Database = Postgres>,
{
    let row = sqlx::query(
        "SELECT ciphertext, nonce, auth_tag FROM identity.pii_vault \
         WHERE user_id=$1 AND destroyed_at IS NULL",
    )
    .bind(user_id)
    .fetch_optional(exec)
    .await?;
    match row {
        Some(r) => {
            let ct: Option<Vec<u8>> = r.try_get("ciphertext").unwrap_or_default();
            let nonce: Option<Vec<u8>> = r.try_get("nonce").unwrap_or_default();
            let tag: Option<Vec<u8>> = r.try_get("auth_tag").unwrap_or_default();
            match (ct, nonce, tag) {
                (Some(c), Some(n), Some(t)) => Ok(Some((c, n, t))),
                _ => Ok(None),
            }
        }
        None => Ok(None),
    }
}

// ---------------------------------------------------------------------------
// Usage counters (sharded) + settings
// ---------------------------------------------------------------------------

pub async fn counter_sum<'e, E>(exec: E, key: &str, lookback_hours: i64) -> Result<i64>
where
    E: Executor<'e, Database = Postgres>,
{
    let row: (i64,) = sqlx::query_as(
        "SELECT COALESCE(SUM(value),0)::bigint FROM app.usage_counters \
         WHERE counter_key=$1 AND bucket_kind='1h' \
         AND bucket_start >= date_trunc('hour', clock_timestamp()) - ($2::bigint - 1) * interval '1 hour' \
         AND bucket_start <= date_trunc('hour', clock_timestamp())",
    )
    .bind(key)
    .bind(lookback_hours.max(1))
    .fetch_one(exec)
    .await?;
    Ok(row.0)
}

pub async fn counter_increment(
    conn: &mut sqlx::PgConnection,
    key: &str,
    user_id: Option<&str>,
    shards: i64,
) -> Result<()> {
    let shards = shards.clamp(1, 100);
    sqlx::query(
        "INSERT INTO app.usage_counters \
         (counter_key,bucket_kind,bucket_start,shard,user_id,value,expires_at,updated_at) \
         VALUES ($1,'1h',date_trunc('hour',clock_timestamp()), \
             (floor(random() * $3::double precision))::smallint, $2, 1, \
             date_trunc('hour',clock_timestamp()) + interval '25 hours', clock_timestamp()) \
         ON CONFLICT (counter_key,bucket_kind,bucket_start,shard) \
         DO UPDATE SET value=app.usage_counters.value+1, updated_at=clock_timestamp()",
    )
    .bind(key)
    .bind(user_id)
    .bind(shards)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn get_setting<'e, E>(exec: E, key: &str) -> Result<Option<Value>>
where
    E: Executor<'e, Database = Postgres>,
{
    let row: Option<(Value,)> = sqlx::query_as("SELECT value FROM app.settings WHERE key=$1")
        .bind(key)
        .fetch_optional(exec)
        .await?;
    Ok(row.map(|r| r.0))
}

/// Quiet-hours evaluation in the DB timezone database.
/// Returns (in_quiet, next_allowed_utc). `now` is evaluated with
/// clock_timestamp() inside the caller's transaction.
pub async fn quiet_hours_next(
    conn: &mut sqlx::PgConnection,
    tz: &str,
    start: &str,
    end: &str,
) -> Result<(bool, Option<DateTime<Utc>>)> {
    let row: (bool, Option<DateTime<Utc>>) = sqlx::query_as(
        "WITH loc AS (SELECT (clock_timestamp() AT TIME ZONE $1) AS local_now, \
                        clock_timestamp() AS utc_now), \
        bounds AS (SELECT $2::time AS start_t, $3::time AS end_t), \
        calc AS (SELECT local_now, utc_now, start_t, end_t, \
            CASE WHEN start_t <= end_t \
                 THEN (local_now::time >= start_t AND local_now::time < end_t) \
                 ELSE (local_now::time >= start_t OR local_now::time < end_t) END AS in_quiet, \
            CASE WHEN start_t <= end_t \
                 THEN ((local_now::date + (CASE WHEN local_now::time >= end_t THEN 1 ELSE 0 END)) + end_t) \
                 ELSE (CASE WHEN local_now::time >= start_t \
                           THEN ((local_now::date + 1) + end_t) \
                           ELSE (local_now::date + end_t) END) END AS next_local \
            FROM loc, bounds) \
        SELECT in_quiet, (next_local AT TIME ZONE $1)::timestamptz FROM calc",
    )
    .bind(tz)
    .bind(start)
    .bind(end)
    .fetch_one(&mut *conn)
    .await?;
    Ok((row.0, row.1))
}

// ---------------------------------------------------------------------------
// Jobs
// ---------------------------------------------------------------------------

pub async fn insert_job(
    conn: &mut sqlx::PgConnection,
    kind: &str,
    payload: &Value,
    dedupe_key: Option<&str>,
    max_attempts: i32,
    due_at: Option<DateTime<Utc>>,
) -> Result<Option<Uuid>> {
    let row: Option<(Uuid,)> = sqlx::query_as(
        "INSERT INTO delivery.jobs (kind,payload,dedupe_key,max_attempts,due_at) \
         VALUES ($1,$2,$3,$4,COALESCE($5,clock_timestamp())) \
         ON CONFLICT (kind,dedupe_key) WHERE dedupe_key IS NOT NULL DO NOTHING \
         RETURNING job_id",
    )
    .bind(kind)
    .bind(payload)
    .bind(dedupe_key)
    .bind(max_attempts)
    .bind(due_at)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row.map(|r| r.0))
}

/// Claim due jobs (FOR UPDATE SKIP LOCKED) and mark processing with a lease.
/// Must be called inside a transaction (the caller commits before calling
/// providers). Attempt is incremented on claim.
pub async fn claim_jobs(
    conn: &mut sqlx::PgConnection,
    kinds: &[&str],
    lease_id: Uuid,
    lease_until: DateTime<Utc>,
    locked_by: &str,
    limit: i64,
) -> Result<Vec<JobRecord>> {
    if kinds.is_empty() {
        return Ok(Vec::new());
    }
    let chosen = sqlx::query(
        "SELECT job_id FROM delivery.jobs \
         WHERE kind = ANY($1::text[]) AND status IN ('pending','failed') AND due_at <= clock_timestamp() \
         ORDER BY due_at, job_id FOR UPDATE SKIP LOCKED LIMIT $2",
    )
    .bind(kinds)
    .bind(limit)
    .fetch_all(&mut *conn)
    .await?;
    let ids: Vec<Uuid> = chosen
        .iter()
        .filter_map(|r| r.try_get("job_id").ok())
        .collect();
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query(&format!(
        "UPDATE delivery.jobs \
         SET status='processing', lease_id=$1, lease_until=$2, locked_by=$3, \
             attempt=attempt+1, updated_at=clock_timestamp() \
         WHERE job_id = ANY($4) RETURNING {JOB_COLS}"
    ))
    .bind(lease_id)
    .bind(lease_until)
    .bind(locked_by)
    .bind(&ids)
    .fetch_all(&mut *conn)
    .await?;
    Ok(rows.iter().map(job_from).collect())
}

pub async fn complete_job(
    conn: &mut sqlx::PgConnection,
    job_id: Uuid,
    lease_id: Uuid,
    result: &Value,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE delivery.jobs \
         SET status='completed', lease_id=NULL, lease_until=NULL, result=$3, \
             completed_at=clock_timestamp(), updated_at=clock_timestamp() \
         WHERE job_id=$1 AND lease_id=$2 AND status='processing'",
    )
    .bind(job_id)
    .bind(lease_id)
    .bind(result)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() == 1)
}

pub async fn fail_job(
    conn: &mut sqlx::PgConnection,
    job_id: Uuid,
    lease_id: Uuid,
    error: &str,
    due_at: DateTime<Utc>,
    dead: bool,
) -> Result<bool> {
    let status = if dead { "dead" } else { "failed" };
    let res = sqlx::query(&format!(
        "UPDATE delivery.jobs \
         SET status='{status}', lease_id=NULL, lease_until=NULL, last_error=$3, \
             due_at=$4, dead_lettered_at=CASE WHEN '{status}'='dead' THEN clock_timestamp() ELSE dead_lettered_at END, \
             updated_at=clock_timestamp() \
         WHERE job_id=$1 AND lease_id=$2 AND status='processing' AND attempt <= max_attempts"
    ))
    .bind(job_id)
    .bind(lease_id)
    .bind(error)
    .bind(due_at)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() == 1)
}

/// Reschedule a claimed job without consuming the attempt (quiet hold,
/// per-destination concurrency cap).
pub async fn reschedule_job(
    conn: &mut sqlx::PgConnection,
    job_id: Uuid,
    lease_id: Uuid,
    due_at: DateTime<Utc>,
    error: &str,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE delivery.jobs \
         SET status='pending', lease_id=NULL, lease_until=NULL, \
             attempt=GREATEST(attempt-1,0), last_error=$3, due_at=$4, updated_at=clock_timestamp() \
         WHERE job_id=$1 AND lease_id=$2 AND status='processing'",
    )
    .bind(job_id)
    .bind(lease_id)
    .bind(error)
    .bind(due_at)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() == 1)
}

pub async fn get_job<'e, E>(exec: E, job_id: Uuid) -> Result<Option<JobRecord>>
where
    E: Executor<'e, Database = Postgres>,
{
    let row = sqlx::query(&format!(
        "SELECT {JOB_COLS} FROM delivery.jobs WHERE job_id=$1"
    ))
    .bind(job_id)
    .fetch_optional(exec)
    .await?;
    Ok(row.as_ref().map(job_from))
}

// ---------------------------------------------------------------------------
// Destinations + outbound webhooks
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
pub async fn insert_destination(
    conn: &mut sqlx::PgConnection,
    name: &str,
    endpoint_url: &str,
    event_types: &[String],
    ciphertext: &[u8],
    nonce: &[u8],
    concurrency_limit: i32,
    timeout_ms: i32,
    max_attempts: i32,
    created_by: &str,
) -> Result<DestinationRecord> {
    let row = sqlx::query(&format!(
        "INSERT INTO delivery.destinations \
         (name,endpoint_url,event_types,signing_secret_ciphertext,signing_secret_nonce,concurrency_limit,timeout_ms,max_attempts,created_by) \
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9) RETURNING {DESTINATION_COLS}"
    ))
    .bind(name)
    .bind(endpoint_url)
    .bind(event_types)
    .bind(ciphertext)
    .bind(nonce)
    .bind(concurrency_limit)
    .bind(timeout_ms)
    .bind(max_attempts)
    .bind(created_by)
    .fetch_one(&mut *conn)
    .await?;
    Ok(destination_from(&row))
}

pub async fn get_destination<'e, E>(exec: E, id: Uuid) -> Result<Option<DestinationRecord>>
where
    E: Executor<'e, Database = Postgres>,
{
    let row = sqlx::query(&format!(
        "SELECT {DESTINATION_COLS} FROM delivery.destinations WHERE destination_id=$1"
    ))
    .bind(id)
    .fetch_optional(exec)
    .await?;
    Ok(row.as_ref().map(destination_from))
}

pub async fn list_destinations<'e, E>(
    exec: E,
    status: Option<&str>,
    after: Option<(DateTime<Utc>, Uuid)>,
    limit: i64,
) -> Result<Vec<DestinationRecord>>
where
    E: Executor<'e, Database = Postgres>,
{
    let rows = sqlx::query(&format!(
        "SELECT {DESTINATION_COLS} FROM delivery.destinations \
         WHERE ($1::text IS NULL OR status=$1) \
         AND ($2::timestamptz IS NULL OR (created_at,destination_id) < ($2,$3)) \
         ORDER BY created_at DESC, destination_id DESC LIMIT $4"
    ))
    .bind(status)
    .bind(after.map(|a| a.0))
    .bind(after.map(|a| a.1))
    .bind(limit)
    .fetch_all(exec)
    .await?;
    Ok(rows.iter().map(destination_from).collect())
}

#[derive(Debug, Default, Clone)]
pub struct DestinationPatch {
    pub name: Option<String>,
    pub status: Option<String>,
    pub endpoint_url: Option<String>,
    pub event_types: Option<Vec<String>>,
    pub concurrency_limit: Option<i32>,
    pub timeout_ms: Option<i32>,
    pub max_attempts: Option<i32>,
    pub secret_ciphertext: Option<Vec<u8>>,
    pub secret_nonce: Option<Vec<u8>>,
}

pub async fn update_destination(
    conn: &mut sqlx::PgConnection,
    id: Uuid,
    patch: &DestinationPatch,
) -> Result<Option<DestinationRecord>> {
    let rotated = patch.secret_ciphertext.is_some();
    let row = sqlx::query(&format!(
        "UPDATE delivery.destinations SET \
         name=COALESCE($2,name), status=COALESCE($3,status), \
         endpoint_url=COALESCE($4,endpoint_url), event_types=COALESCE($5,event_types), \
         concurrency_limit=COALESCE($6,concurrency_limit), timeout_ms=COALESCE($7,timeout_ms), \
         max_attempts=COALESCE($8,max_attempts), \
         signing_secret_ciphertext=COALESCE($9,signing_secret_ciphertext), \
         signing_secret_nonce=COALESCE($10,signing_secret_nonce), \
         signing_secret_rotated_at=CASE WHEN $11 THEN clock_timestamp() ELSE signing_secret_rotated_at END, \
         updated_at=clock_timestamp() \
         WHERE destination_id=$1 RETURNING {DESTINATION_COLS}"
    ))
    .bind(id)
    .bind(patch.name.as_deref())
    .bind(patch.status.as_deref())
    .bind(patch.endpoint_url.as_deref())
    .bind(patch.event_types.as_deref())
    .bind(patch.concurrency_limit)
    .bind(patch.timeout_ms)
    .bind(patch.max_attempts)
    .bind(patch.secret_ciphertext.as_deref())
    .bind(patch.secret_nonce.as_deref())
    .bind(rotated)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row.as_ref().map(destination_from))
}

pub async fn touch_destination_test(
    conn: &mut sqlx::PgConnection,
    id: Uuid,
    status: &str,
) -> Result<()> {
    sqlx::query(
        "UPDATE delivery.destinations SET last_tested_at=clock_timestamp(), last_test_status=$2, \
         updated_at=clock_timestamp() WHERE destination_id=$1",
    )
    .bind(id)
    .bind(status)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn delete_destination(conn: &mut sqlx::PgConnection, id: Uuid) -> Result<bool> {
    // Cancel pending deliveries first (spec order); the FK cascade then
    // removes the destination's rows with the destination itself.
    sqlx::query(
        "UPDATE delivery.outbound_webhook_events SET status='cancelled', \
         lease_id=NULL, lease_until=NULL, updated_at=clock_timestamp() \
         WHERE destination_id=$1 AND status IN ('pending','failed')",
    )
    .bind(id)
    .execute(&mut *conn)
    .await?;
    let res = sqlx::query("DELETE FROM delivery.destinations WHERE destination_id=$1")
        .bind(id)
        .execute(&mut *conn)
        .await?;
    Ok(res.rows_affected() == 1)
}

pub async fn get_outbound<'e, E>(exec: E, id: Uuid) -> Result<Option<OutboundRecord>>
where
    E: Executor<'e, Database = Postgres>,
{
    let row = sqlx::query(&format!(
        "SELECT {OUTBOUND_COLS} FROM delivery.outbound_webhook_events WHERE webhook_event_id=$1"
    ))
    .bind(id)
    .fetch_optional(exec)
    .await?;
    Ok(row.as_ref().map(outbound_from))
}

pub async fn list_outbound<'e, E>(
    exec: E,
    destination_id: Uuid,
    status: Option<&str>,
    event_type: Option<&str>,
    after: Option<(DateTime<Utc>, Uuid)>,
    limit: i64,
) -> Result<Vec<OutboundRecord>>
where
    E: Executor<'e, Database = Postgres>,
{
    let rows = sqlx::query(&format!(
        "SELECT {OUTBOUND_COLS} FROM delivery.outbound_webhook_events \
         WHERE destination_id=$1 \
         AND ($2::text IS NULL OR status=$2) \
         AND ($3::text IS NULL OR event_type=$3) \
         AND ($4::timestamptz IS NULL OR (created_at,webhook_event_id) < ($4,$5)) \
         ORDER BY created_at DESC, webhook_event_id DESC LIMIT $6"
    ))
    .bind(destination_id)
    .bind(status)
    .bind(event_type)
    .bind(after.map(|a| a.0))
    .bind(after.map(|a| a.1))
    .bind(limit)
    .fetch_all(exec)
    .await?;
    Ok(rows.iter().map(outbound_from).collect())
}

/// Fan out one logical event to every active destination subscribed to its
/// type (empty event_types = all nine). Inserts outbound rows + jobs;
/// returns inserted webhook_event_ids. Dedupe per (destination, dedupe_key).
pub async fn enqueue_outbound_for_event(
    conn: &mut sqlx::PgConnection,
    event_type: &str,
    subject_id: Option<&str>,
    dedupe_key: &str,
    payload: &Value,
) -> Result<Vec<Uuid>> {
    let dests: Vec<(Uuid,)> = sqlx::query_as(
        "SELECT destination_id FROM delivery.destinations \
         WHERE status='active' AND (cardinality(event_types)=0 OR $1 = ANY(event_types))",
    )
    .bind(event_type)
    .fetch_all(&mut *conn)
    .await?;
    let mut inserted_ids = Vec::new();
    for (dest_id,) in dests {
        let row: Option<(Uuid,)> = sqlx::query_as(
            "INSERT INTO delivery.outbound_webhook_events \
             (destination_id,event_type,subject_id,dedupe_key,payload) \
             VALUES ($1,$2,$3,$4,$5) \
             ON CONFLICT (destination_id,dedupe_key) DO NOTHING \
             RETURNING webhook_event_id",
        )
        .bind(dest_id)
        .bind(event_type)
        .bind(subject_id)
        .bind(dedupe_key)
        .bind(payload)
        .fetch_optional(&mut *conn)
        .await?;
        if let Some((event_id,)) = row {
            sqlx::query(
                "INSERT INTO delivery.jobs (kind,payload,dedupe_key,max_attempts) \
                 VALUES ('delivery.webhook',$1,$2,8) \
                 ON CONFLICT (kind,dedupe_key) WHERE dedupe_key IS NOT NULL DO NOTHING",
            )
            .bind(serde_json::json!({ "webhook_event_id": event_id.to_string() }))
            .bind(format!("webhook:{event_id}"))
            .execute(&mut *conn)
            .await?;
            inserted_ids.push(event_id);
        }
    }
    Ok(inserted_ids)
}

pub async fn insert_replay(
    conn: &mut sqlx::PgConnection,
    orig: &OutboundRecord,
    new_id: Uuid,
) -> Result<OutboundRecord> {
    let mut dedupe = format!("{}:replay:{new_id}", orig.dedupe_key);
    if dedupe.chars().count() > 255 {
        let keep = 255_usize.saturating_sub(1 + 36 + 8);
        dedupe = format!(
            "{}:replay:{new_id}",
            &orig.dedupe_key[..keep.min(orig.dedupe_key.len())]
        );
    }
    let row = sqlx::query(&format!(
        "INSERT INTO delivery.outbound_webhook_events \
         (webhook_event_id,destination_id,event_type,subject_id,dedupe_key,payload,status,attempts,due_at,replay_of) \
         VALUES ($1,$2,$3,$4,$5,$6,'pending',0,clock_timestamp(),$7) RETURNING {OUTBOUND_COLS}"
    ))
    .bind(new_id)
    .bind(orig.destination_id)
    .bind(&orig.event_type)
    .bind(orig.subject_id.as_deref())
    .bind(&dedupe)
    .bind(&orig.payload)
    .bind(orig.webhook_event_id)
    .fetch_one(&mut *conn)
    .await?;
    sqlx::query(
        "INSERT INTO delivery.jobs (kind,payload,dedupe_key,max_attempts) \
         VALUES ('delivery.webhook',$1,$2,8) \
         ON CONFLICT (kind,dedupe_key) WHERE dedupe_key IS NOT NULL DO NOTHING",
    )
    .bind(serde_json::json!({ "webhook_event_id": new_id.to_string() }))
    .bind(format!("webhook:{new_id}"))
    .execute(&mut *conn)
    .await?;
    Ok(outbound_from(&row))
}

pub async fn count_delivering<'e, E>(exec: E, destination_id: Uuid) -> Result<i64>
where
    E: Executor<'e, Database = Postgres>,
{
    let row: (i64,) = sqlx::query_as(
        "SELECT COUNT(*) FROM delivery.outbound_webhook_events \
         WHERE destination_id=$1 AND status='delivering' AND lease_until > clock_timestamp()",
    )
    .bind(destination_id)
    .fetch_one(exec)
    .await?;
    Ok(row.0)
}

pub async fn claim_outbound(
    conn: &mut sqlx::PgConnection,
    event_id: Uuid,
    lease_id: Uuid,
    lease_until: DateTime<Utc>,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE delivery.outbound_webhook_events \
         SET status='delivering', lease_id=$2, lease_until=$3, attempts=attempts+1, \
             updated_at=clock_timestamp() \
         WHERE webhook_event_id=$1 AND status IN ('pending','failed')",
    )
    .bind(event_id)
    .bind(lease_id)
    .bind(lease_until)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() == 1)
}

pub async fn finish_outbound(
    conn: &mut sqlx::PgConnection,
    event_id: Uuid,
    lease_id: Uuid,
    status: &str,
    http_status: Option<i32>,
    last_error: Option<&str>,
    due_at: Option<DateTime<Utc>>,
) -> Result<bool> {
    let delivered = status == "delivered";
    let dead = status == "dead";
    let res = sqlx::query(
        "UPDATE delivery.outbound_webhook_events \
         SET status=$3, lease_id=NULL, lease_until=NULL, \
             last_status_code=COALESCE($4,last_status_code), last_error=$5, \
             due_at=COALESCE($6,due_at), \
             delivered_at=CASE WHEN $7 THEN clock_timestamp() ELSE delivered_at END, \
             dead_lettered_at=CASE WHEN $8 THEN clock_timestamp() ELSE dead_lettered_at END, \
             updated_at=clock_timestamp() \
         WHERE webhook_event_id=$1 AND lease_id=$2 AND status='delivering'",
    )
    .bind(event_id)
    .bind(lease_id)
    .bind(status)
    .bind(http_status)
    .bind(last_error)
    .bind(due_at)
    .bind(delivered)
    .bind(dead)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() == 1)
}

pub async fn cancel_outbound(
    conn: &mut sqlx::PgConnection,
    event_id: Uuid,
    reason: &str,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE delivery.outbound_webhook_events \
         SET status='cancelled', lease_id=NULL, lease_until=NULL, last_error=$2, \
             updated_at=clock_timestamp() \
         WHERE webhook_event_id=$1 AND status IN ('pending','failed','delivering')",
    )
    .bind(event_id)
    .bind(reason)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() == 1)
}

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

// ---------------------------------------------------------------------------
// Journey runs (exit on suppression/unsubscribe) + audit chain
// ---------------------------------------------------------------------------

/// Exit open runs for a user; returns (run_id, journey_id, version, context)
/// for each exited run so callers can emit journey.exited.
pub async fn exit_open_runs(
    conn: &mut sqlx::PgConnection,
    user_id: &str,
    reason: &str,
) -> Result<Vec<(Uuid, Uuid, i32)>> {
    let rows: Vec<(Uuid, Uuid, i32)> = sqlx::query_as(
        "UPDATE journeys.journey_runs \
         SET status='exited', ended_at=clock_timestamp(), end_reason=$2, \
             lease_id=NULL, lease_until=NULL, updated_at=clock_timestamp() \
         WHERE user_id=$1 AND status IN ('running','waiting') \
         RETURNING run_id, journey_id, journey_version",
    )
    .bind(user_id)
    .bind(reason)
    .fetch_all(&mut *conn)
    .await?;
    Ok(rows)
}

pub async fn insert_audit(
    conn: &mut sqlx::PgConnection,
    event_type: &str,
    actor_type: &str,
    actor_id: Option<&str>,
    subject_type: Option<&str>,
    subject_id: Option<&str>,
    payload: &Value,
) -> Result<i64> {
    // Must be called inside a transaction (advisory xact lock).
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('app.audit_log', 0))")
        .execute(&mut *conn)
        .await?;
    let row: (i64,) = sqlx::query_as(
        "WITH t AS (SELECT clock_timestamp() AS ts), \
        prev AS (SELECT COALESCE((SELECT entry_hash FROM app.audit_log ORDER BY seq DESC LIMIT 1), \
                        repeat('0',64)) AS h, \
                        COALESCE((SELECT MAX(seq) FROM app.audit_log),0)+1 AS seq) \
        INSERT INTO app.audit_log (seq,event_type,actor_type,actor_id,subject_type,subject_id,payload,prev_hash,entry_hash,created_at) \
        SELECT seq,$1,$2,$3,$4,$5,$6::jsonb,h, \
               encode(sha256(convert_to( \
                   h || '|' || seq::text || '|' || $1 \
                   || '|' || COALESCE($4,'') || '|' || COALESCE($5,'') \
                   || '|' || ($6::jsonb)::text \
                   || '|' || to_char(ts AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'), 'UTF8')), 'hex'), \
               ts FROM prev, t RETURNING seq",
    )
    .bind(event_type)
    .bind(actor_type)
    .bind(actor_id)
    .bind(subject_type)
    .bind(subject_id)
    .bind(payload)
    .fetch_one(&mut *conn)
    .await?;
    Ok(row.0)
}

/// Convenience: audit inside its own transaction from a pool.
pub async fn audit_with_pool(
    pool: &PgPool,
    event_type: &str,
    actor_type: &str,
    actor_id: Option<&str>,
    subject_type: Option<&str>,
    subject_id: Option<&str>,
    payload: &Value,
) -> Result<()> {
    let mut tx = pool.begin().await?;
    insert_audit(
        &mut tx,
        event_type,
        actor_type,
        actor_id,
        subject_type,
        subject_id,
        payload,
    )
    .await?;
    tx.commit().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storage_record_types_construct() {
        // DB-backed storage tests live in apps/api (this crate has no
        // tokio dev-dependency); here we only assert the record shapes
        // compile and the column lists are non-empty.
        assert!(!TEMPLATE_COLS.is_empty() && !LEDGER_COLS.is_empty());
        assert!(!DESTINATION_COLS.is_empty() && !OUTBOUND_COLS.is_empty());
    }
}
