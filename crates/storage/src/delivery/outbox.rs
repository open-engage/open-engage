use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{Executor, PgPool, Postgres};
use uuid::Uuid;

use super::model::*;
use super::*;

// ---------------------------------------------------------------------------
// Destinations + outbound webhooks
// ---------------------------------------------------------------------------

/// Aggregate the entire registry without loading endpoints or signing material.
pub async fn destination_summary(pool: &PgPool) -> Result<(i64, i64, Option<DateTime<Utc>>)> {
    Ok(sqlx::query_as(
        "SELECT count(*) FILTER (WHERE status='active'),
                count(*) FILTER (WHERE status='disabled'),
                max(last_tested_at) FILTER (WHERE status='active' AND last_test_status='delivered')
         FROM delivery.destinations",
    )
    .fetch_one(pool)
    .await?)
}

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

/// Lock one outbound row for a disposition/replay decision.
pub async fn get_outbound_for_update(
    conn: &mut sqlx::PgConnection,
    id: Uuid,
) -> Result<Option<OutboundRecord>> {
    let row = sqlx::query(&format!(
        "SELECT {OUTBOUND_COLS} FROM delivery.outbound_webhook_events \
         WHERE webhook_event_id=$1 FOR UPDATE"
    ))
    .bind(id)
    .fetch_optional(&mut *conn)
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
/// type (empty event_types = all nine). The INSERT ... RETURNING is the only
/// source of jobs, so retries cannot enqueue an already persisted event twice.
pub async fn enqueue_outbound_for_event(
    conn: &mut sqlx::PgConnection,
    event_type: &str,
    subject_id: Option<&str>,
    dedupe_key: &str,
    payload: &Value,
) -> Result<Vec<Uuid>> {
    enqueue_outbound(conn, event_type, subject_id, dedupe_key, payload, None).await
}

pub(crate) async fn enqueue_outbound(
    conn: &mut sqlx::PgConnection,
    event_type: &str,
    subject_id: Option<&str>,
    dedupe_key: &str,
    payload: &Value,
    target: Option<Uuid>,
) -> Result<Vec<Uuid>> {
    let event =
        serde_json::json!({"subject_id":subject_id,"dedupe_key":dedupe_key,"payload":payload});
    enqueue_events(conn, event_type, &[event], target).await
}

pub(crate) async fn enqueue_events(
    conn: &mut sqlx::PgConnection,
    event_type: &str,
    events: &[Value],
    target: Option<Uuid>,
) -> Result<Vec<Uuid>> {
    let ids = sqlx::query_scalar(
        "WITH events AS (
          INSERT INTO delivery.outbound_webhook_events
             (destination_id,event_type,subject_id,dedupe_key,payload)
          SELECT destination_id,$1,b.subject_id,b.dedupe_key,b.payload FROM delivery.destinations
          CROSS JOIN jsonb_to_recordset($2) AS b(subject_id text,dedupe_key text,payload jsonb)
          WHERE status='active' AND CASE WHEN $3::uuid IS NULL
             THEN cardinality(event_types)=0 OR $1=ANY(event_types)
             ELSE destination_id=$3 END
          ON CONFLICT (destination_id,dedupe_key) DO NOTHING
          RETURNING destination_id,webhook_event_id
        )
        INSERT INTO delivery.jobs (kind,payload,dedupe_key,max_attempts)
        SELECT 'delivery.webhook',jsonb_build_object('webhook_event_id',e.webhook_event_id),
               'webhook:' || e.webhook_event_id::text,d.max_attempts
        FROM events e JOIN delivery.destinations d USING (destination_id)
        RETURNING (payload->>'webhook_event_id')::uuid",
    )
    .bind(event_type)
    .bind(sqlx::types::Json(events))
    .bind(target)
    .fetch_all(&mut *conn)
    .await?;
    crate::delivery::connectors::fan_out_lifecycle(&mut *conn, event_type, events).await?;
    Ok(ids)
}

pub fn outbound_envelope(event_type: &str, at: DateTime<Utc>, data: Value) -> Value {
    serde_json::json!({
        "event_id": format!("evt_{}",Uuid::now_v7().simple()),
        "type": event_type,
        "occurred_at": at,
        "data": data,
    })
}

pub async fn live_replay_for(
    conn: &mut sqlx::PgConnection,
    original_id: Uuid,
) -> Result<Option<Uuid>> {
    let prior: Option<(Uuid,)> = sqlx::query_as(
        "SELECT webhook_event_id FROM delivery.outbound_webhook_events \
         WHERE replay_of=$1 AND status IN ('pending','delivering','delivered') \
         ORDER BY created_at DESC LIMIT 1",
    )
    .bind(original_id)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(prior.map(|(id,)| id))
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

/// Evaluate all activation checks on one database snapshot. A database
/// failure must propagate to the worker, never become permission to send.
pub async fn activation_block(
    conn: &mut sqlx::PgConnection,
    user: &str,
    hashes: &[Vec<u8>],
) -> Result<Option<String>> {
    Ok(sqlx::query_scalar(
        "WITH grp AS (SELECT user_id FROM identity.resolve_merge_group($1))
         SELECT CASE
         WHEN EXISTS (SELECT 1 FROM identity.deletion_requests d
                      WHERE d.user_id IN (SELECT user_id FROM grp)
                         OR d.related_user_ids && ARRAY(SELECT user_id FROM grp))
           OR EXISTS (SELECT 1 FROM identity.profiles p
                      WHERE p.user_id IN (SELECT user_id FROM grp) AND p.status='erased')
           THEN 'user_erased'
         WHEN (SELECT c.status FROM identity.consents c
               WHERE c.user_id IN (SELECT user_id FROM grp)
                 AND c.channel='webhook' AND c.purpose='analytics'
               ORDER BY c.occurred_at DESC, c.recorded_at DESC, c.consent_id DESC LIMIT 1)
               IN ('denied','revoked') THEN 'consent_required'
         WHEN EXISTS (SELECT 1 FROM delivery.suppressions s
               WHERE s.channel='webhook' AND (expires_at IS NULL OR expires_at > statement_timestamp())
               AND (recipient_hash=ANY($2::bytea[]) OR EXISTS (
                    SELECT 1 FROM identity.profiles p
                    WHERE p.user_id IN (SELECT user_id FROM grp)
                    AND s.recipient_hash IN (p.email_hash,p.phone_hash))))
           THEN 'suppressed' END"
    ).bind(user).bind(hashes).fetch_one(conn).await?)
}

/// Reclaim the job and its corresponding delivery together after worker loss.
/// Keep the event id stable so consumers can deduplicate an ambiguous attempt.
pub async fn recover_webhooks(pool: &PgPool) -> Result<()> {
    sqlx::query(
        "WITH stale AS (
           SELECT j.job_id FROM delivery.jobs j WHERE j.kind='delivery.webhook'
           AND j.status='processing' AND j.lease_until < statement_timestamp()
           AND NOT EXISTS (
             SELECT 1 FROM ops.tasks t
             WHERE t.kind='delivery.job' AND t.dedupe_key='job:' || j.job_id::text
           )
           ORDER BY j.lease_until LIMIT 100 FOR UPDATE SKIP LOCKED
        ), recovered AS (
           UPDATE delivery.jobs j SET
           status=CASE WHEN attempt>=max_attempts THEN 'dead' ELSE 'failed' END,
           lease_id=NULL,lease_until=NULL,locked_by=NULL,last_error='lease_expired',
           dead_lettered_at=CASE WHEN attempt>=max_attempts THEN now() END,
           due_at=now(),updated_at=now()
           FROM stale WHERE j.job_id=stale.job_id
           RETURNING j.payload->>'webhook_event_id' AS event_id,j.status,j.dead_lettered_at
        )
        UPDATE delivery.outbound_webhook_events e SET status=r.status,
           lease_id=NULL,lease_until=NULL,last_error='lease_expired',due_at=now(),
           dead_lettered_at=r.dead_lettered_at,updated_at=now()
        FROM recovered r WHERE e.webhook_event_id=CASE WHEN pg_input_is_valid(r.event_id,'uuid') THEN r.event_id::uuid END
           AND e.status IN ('pending','failed','delivering')"
    ).execute(pool).await?;
    // Expired claims for send jobs are returned to the queue; process_send_job
    // then reconciles or marks an ambiguous ledger instead of blind-resending.
    sqlx::query(
        "UPDATE delivery.jobs j SET \
         status=CASE WHEN j.attempt>=j.max_attempts THEN 'dead' ELSE 'failed' END, \
         lease_id=NULL, lease_until=NULL, locked_by=NULL, last_error='lease_expired', \
         dead_lettered_at=CASE WHEN j.attempt>=j.max_attempts THEN now() END, \
         due_at=now(), updated_at=now() \
         WHERE j.kind='delivery.send' AND j.status='processing' AND j.lease_until < clock_timestamp() \
           AND NOT EXISTS ( \
             SELECT 1 FROM ops.tasks t \
             WHERE t.kind='delivery.job' AND t.dedupe_key='job:' || j.job_id::text)",
    )
    .execute(pool)
    .await?;
    Ok(())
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
