use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::PgPool;
use sqlx::PgConnection;

use crate::{Result, StorageError};

// ---------------------------------------------------------------------------
// Profiles / identifiers (erasure + DSAR reads)
// ---------------------------------------------------------------------------

pub async fn profile_status(pool: &PgPool, user_id: &str) -> Result<Option<String>> {
    let row: Option<(String,)> =
        sqlx::query_as("SELECT status FROM identity.profiles WHERE user_id=$1")
            .bind(user_id)
            .fetch_optional(pool)
            .await?;
    Ok(row.map(|r| r.0))
}

/// One-hop merge neighbours (applied merges touching `user_id`).
pub async fn merge_neighbors(pool: &PgPool, user_id: &str) -> Result<Vec<String>> {
    let rows: Vec<(String,)> = sqlx::query_as(
        "SELECT target_user_id FROM identity.merge_log \
         WHERE source_user_id=$1 AND action='merge' AND status='applied' \
         UNION SELECT source_user_id FROM identity.merge_log \
         WHERE target_user_id=$1 AND action='merge' AND status='applied'",
    )
    .bind(user_id)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|r| r.0).collect())
}

pub async fn erasure_completed_exists(pool: &PgPool, user_id: &str) -> Result<bool> {
    let row: (bool,) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM identity.deletion_requests \
         WHERE user_id=$1 AND status='completed')",
    )
    .bind(user_id)
    .fetch_one(pool)
    .await?;
    Ok(row.0)
}

type DigestPairTuple = (Option<Vec<u8>>, Option<Vec<u8>>);

/// Pre-erasure recipient hashes: (channel, 32-byte digest) for email/phone,
/// from profile digests (falling back to identifier hex values).
pub async fn recipient_hashes(pool: &PgPool, user_id: &str) -> Result<Vec<(String, Vec<u8>)>> {
    let row: Option<DigestPairTuple> =
        sqlx::query_as("SELECT email_hash, phone_hash FROM identity.profiles WHERE user_id=$1")
            .bind(user_id)
            .fetch_optional(pool)
            .await?;
    let mut out: Vec<(String, Vec<u8>)> = Vec::new();
    if let Some((email, phone)) = row {
        if let Some(h) = email {
            if h.len() == 32 {
                out.push(("email".to_string(), h));
            }
        }
        if let Some(h) = phone {
            if h.len() == 32 {
                out.push(("sms".to_string(), h));
            }
        }
        if !out.is_empty() {
            return Ok(out);
        }
    }
    let ids: Vec<(String, String)> = sqlx::query_as(
        "SELECT identifier_type, value FROM identity.identifiers WHERE user_id=$1 \
         AND identifier_type IN ('email','phone')",
    )
    .bind(user_id)
    .fetch_all(pool)
    .await?;
    for (kind, hexval) in ids {
        if let Ok(bytes) = hex::decode(&hexval) {
            if bytes.len() == 32 {
                let channel = if kind == "email" { "email" } else { "sms" };
                out.push((channel.to_string(), bytes));
            }
        }
    }
    Ok(out)
}

pub async fn insert_suppression(
    conn: &mut PgConnection,
    channel: &str,
    recipient_hash: &[u8],
    reason: &str,
    source: &str,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO delivery.suppressions (channel, recipient_hash, reason, source) \
         VALUES ($1,$2,$3,$4) \
         ON CONFLICT (channel, recipient_hash) DO UPDATE \
         SET reason=EXCLUDED.reason, source=EXCLUDED.source",
    )
    .bind(channel)
    .bind(recipient_hash)
    .bind(reason)
    .bind(source)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn cancel_open_runs(
    conn: &mut PgConnection,
    related: &[String],
) -> Result<(i64, i64, i64)> {
    let runs = sqlx::query(
        "UPDATE journeys.journey_runs SET status='cancelled', ended_at=clock_timestamp(), \
         end_reason='erasure', updated_at=clock_timestamp() \
         WHERE user_id = ANY($1::text[]) AND status IN ('running','waiting')",
    )
    .bind(related)
    .execute(&mut *conn)
    .await?
    .rows_affected();
    let waiters = sqlx::query(
        "UPDATE journeys.journey_waiters SET status='cancelled', fired_reason='erasure', \
         completed_at=clock_timestamp() \
         WHERE user_id = ANY($1::text[]) AND status IN ('waiting','claimed')",
    )
    .bind(related)
    .execute(&mut *conn)
    .await?
    .rows_affected();
    let outbound = sqlx::query(
        "UPDATE delivery.outbound_webhook_events SET status='cancelled', \
         updated_at=clock_timestamp() \
         WHERE subject_id = ANY($1::text[]) AND status IN ('pending','failed')",
    )
    .bind(related)
    .execute(&mut *conn)
    .await?
    .rows_affected();
    Ok((runs as i64, waiters as i64, outbound as i64))
}

// ---------------------------------------------------------------------------
// Deletion requests + steps
// ---------------------------------------------------------------------------

pub const STEP_NAMES: [&str; 12] = [
    "block_sends",
    "destroy_dek",
    "delete_identity_rows",
    "delete_events",
    "rewrite_blocks",
    "rewrite_search_segments",
    "delete_delivery_rows",
    "delete_analytics_rows",
    "delete_exports",
    "destination_delete",
    "canary_reads",
    "audit_bundle",
];

#[derive(Debug, Clone)]
pub struct DeletionRequestRow {
    pub request_id: uuid::Uuid,
    pub user_id: String,
    pub related_user_ids: Vec<String>,
    pub status: String,
    pub reason: String,
    pub requested_by: String,
    pub requested_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub key_destroyed_at: Option<DateTime<Utc>>,
    pub canary_result: Value,
    // Column is `{}::jsonb` by default in DDL; NULL until bundle step.
    pub audit_bundle: Option<Value>,
    pub error: Option<String>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct StepRow {
    pub step_name: String,
    pub step_order: i16,
    pub status: String,
    pub attempts: i32,
    pub result: Value,
    pub error: Option<String>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub updated_at: DateTime<Utc>,
}

async fn fetch_request(
    pool: &PgPool,
    request_id: uuid::Uuid,
) -> Result<Option<DeletionRequestRow>> {
    let row: Option<DeletionTuple> = sqlx::query_as(
        "SELECT request_id, user_id, related_user_ids, status, reason, requested_by, \
         requested_at, started_at, completed_at, key_destroyed_at, canary_result, \
         audit_bundle, error, updated_at FROM identity.deletion_requests WHERE request_id=$1",
    )
    .bind(request_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|r| DeletionRequestRow {
        request_id: r.0,
        user_id: r.1,
        related_user_ids: r.2,
        status: r.3,
        reason: r.4,
        requested_by: r.5,
        requested_at: r.6,
        started_at: r.7,
        completed_at: r.8,
        key_destroyed_at: r.9,
        canary_result: r.10,
        audit_bundle: r.11,
        error: r.12,
        updated_at: r.13,
    }))
}

type DeletionTuple = (
    uuid::Uuid,
    String,
    Vec<String>,
    String,
    String,
    String,
    DateTime<Utc>,
    Option<DateTime<Utc>>,
    Option<DateTime<Utc>>,
    Option<DateTime<Utc>>,
    Value,
    Option<Value>,
    Option<String>,
    DateTime<Utc>,
);

type StepTuple = (
    String,
    i16,
    String,
    i32,
    Value,
    Option<String>,
    Option<DateTime<Utc>>,
    Option<DateTime<Utc>>,
    DateTime<Utc>,
);

pub async fn fetch_steps(pool: &PgPool, request_id: uuid::Uuid) -> Result<Vec<StepRow>> {
    let rows: Vec<StepTuple> = sqlx::query_as(
        "SELECT step_name, step_order, status, attempts, result, error, started_at, \
             completed_at, updated_at FROM identity.deletion_request_steps WHERE request_id=$1 \
             ORDER BY step_order",
    )
    .bind(request_id)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|r| StepRow {
            step_name: r.0,
            step_order: r.1,
            status: r.2,
            attempts: r.3,
            result: r.4,
            error: r.5,
            started_at: r.6,
            completed_at: r.7,
            updated_at: r.8,
        })
        .collect())
}

pub async fn get_request(
    pool: &PgPool,
    request_id: uuid::Uuid,
) -> Result<Option<(DeletionRequestRow, Vec<StepRow>)>> {
    match fetch_request(pool, request_id).await? {
        Some(req) => {
            let steps = fetch_steps(pool, request_id).await?;
            Ok(Some((req, steps)))
        }
        None => Ok(None),
    }
}

pub async fn list_requests(
    pool: &PgPool,
    limit: i64,
) -> Result<Vec<(DeletionRequestRow, Vec<StepRow>)>> {
    let ids: Vec<(uuid::Uuid,)> = sqlx::query_as(
        "SELECT request_id FROM identity.deletion_requests \
         ORDER BY requested_at DESC LIMIT $1",
    )
    .bind(limit)
    .fetch_all(pool)
    .await?;
    let mut out = Vec::new();
    for (id,) in ids {
        if let Some(pair) = get_request(pool, id).await? {
            out.push(pair);
        }
    }
    Ok(out)
}

/// Insert request + 12 saga steps in the caller's transaction.
pub async fn insert_request(
    conn: &mut PgConnection,
    user_id: &str,
    related: &[String],
    reason: &str,
    requested_by: &str,
) -> Result<uuid::Uuid> {
    crate::retention::lock_retention_safety_exclusive(conn).await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('identity.deletion_requests', 0))")
        .execute(&mut *conn)
        .await?;
    let open: (bool,) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM identity.deletion_requests \
         WHERE user_id=$1 AND status IN ('pending','in_progress'))",
    )
    .bind(user_id)
    .fetch_one(&mut *conn)
    .await?;
    if open.0 {
        return Err(StorageError::Conflict("erasure_in_progress".to_string()));
    }
    let (request_id,): (uuid::Uuid,) = sqlx::query_as(
        "INSERT INTO identity.deletion_requests \
         (user_id, related_user_ids, status, reason, requested_by) \
         VALUES ($1,$2,'pending',$3,$4) RETURNING request_id",
    )
    .bind(user_id)
    .bind(related)
    .bind(reason)
    .bind(requested_by)
    .fetch_one(&mut *conn)
    .await?;
    for (i, name) in STEP_NAMES.iter().enumerate() {
        sqlx::query(
            "INSERT INTO identity.deletion_request_steps (request_id, step_name, step_order) \
             VALUES ($1,$2,$3)",
        )
        .bind(request_id)
        .bind(name)
        .bind((i + 1) as i16)
        .execute(&mut *conn)
        .await?;
    }
    Ok(request_id)
}

/// Oldest open request's next pending step (saga order).
pub async fn next_pending_step(pool: &PgPool) -> Result<Option<(uuid::Uuid, String)>> {
    let row: Option<(uuid::Uuid, String)> = sqlx::query_as(
        "SELECT s.request_id, s.step_name \
         FROM identity.deletion_request_steps s \
         JOIN identity.deletion_requests r ON r.request_id = s.request_id \
         WHERE r.status IN ('pending','in_progress') AND (\
           s.status = 'pending' OR (s.status = 'in_progress' \
             AND s.started_at < clock_timestamp() - interval '60 seconds')) \
           AND NOT EXISTS ( \
             SELECT 1 FROM ops.tasks t \
             WHERE t.kind = 'privacy.erasure_step' \
               AND t.dedupe_key = 'privacy.step:' || s.request_id::text || ':' || s.step_name) \
         ORDER BY s.step_order ASC, r.requested_at ASC LIMIT 1",
    )
    .fetch_optional(pool)
    .await?;
    Ok(row)
}

pub async fn mark_step_started(
    conn: &mut PgConnection,
    request_id: uuid::Uuid,
    step_name: &str,
) -> Result<()> {
    sqlx::query(
        "UPDATE identity.deletion_request_steps SET status='in_progress', \
         attempts=attempts+1, started_at=clock_timestamp(), updated_at=clock_timestamp() \
         WHERE request_id=$1 AND step_name=$2 AND status IN ('pending','in_progress')",
    )
    .bind(request_id)
    .bind(step_name)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "UPDATE identity.deletion_requests SET status='in_progress', \
         started_at=COALESCE(started_at, clock_timestamp()), updated_at=clock_timestamp() \
         WHERE request_id=$1 AND status='pending'",
    )
    .bind(request_id)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn complete_step(
    conn: &mut PgConnection,
    request_id: uuid::Uuid,
    step_name: &str,
    result: &Value,
) -> Result<()> {
    sqlx::query(
        "UPDATE identity.deletion_request_steps SET status='completed', result=$3, \
         error=NULL, completed_at=clock_timestamp(), updated_at=clock_timestamp() \
         WHERE request_id=$1 AND step_name=$2",
    )
    .bind(request_id)
    .bind(step_name)
    .bind(result)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn fail_step(
    conn: &mut PgConnection,
    request_id: uuid::Uuid,
    step_name: &str,
    error: &str,
) -> Result<()> {
    sqlx::query(
        "UPDATE identity.deletion_request_steps SET status='failed', error=$3, \
         completed_at=clock_timestamp(), updated_at=clock_timestamp() \
         WHERE request_id=$1 AND step_name=$2",
    )
    .bind(request_id)
    .bind(step_name)
    .bind(error)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "UPDATE identity.deletion_requests SET status='failed', error=$2, \
         updated_at=clock_timestamp() WHERE request_id=$1 \
         AND status IN ('pending','in_progress')",
    )
    .bind(request_id)
    .bind(error)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// A saga step atomically claimed by one worker. `attempt` fences later
/// completion/failure writes so a worker that lost its lease cannot overwrite
/// the next attempt's state.
#[derive(Debug, Clone)]
pub struct ClaimedStep {
    pub request_id: uuid::Uuid,
    pub step_name: String,
    pub attempt: i32,
}

/// Atomically claim the next uncompleted saga step in step order for the
/// oldest open request. Steps claimed more than 60s ago are reclaimable.
/// `FOR UPDATE OF s SKIP LOCKED` lets concurrent workers take distinct work.
pub async fn claim_next_step(pool: &PgPool) -> Result<Option<ClaimedStep>> {
    let mut tx = pool.begin().await?;
    let row: Option<(uuid::Uuid, String)> = sqlx::query_as(
        "SELECT s.request_id, s.step_name \
         FROM identity.deletion_request_steps s \
         JOIN identity.deletion_requests r ON r.request_id = s.request_id \
         WHERE r.status IN ('pending','in_progress') AND (\
           s.status = 'pending' OR (s.status = 'in_progress' \
             AND s.started_at < clock_timestamp() - interval '60 seconds')) \
           AND NOT EXISTS (\
             SELECT 1 FROM identity.deletion_request_steps p \
             WHERE p.request_id = s.request_id AND p.step_order < s.step_order \
               AND p.status <> 'completed') \
           AND NOT EXISTS (\
             SELECT 1 FROM ops.tasks t \
             WHERE t.kind = 'privacy.erasure_step' \
               AND t.dedupe_key = 'privacy.step:' || s.request_id::text || ':' || s.step_name) \
         ORDER BY s.step_order ASC, r.requested_at ASC LIMIT 1 \
         FOR UPDATE OF s SKIP LOCKED",
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some((request_id, step_name)) = row else {
        tx.commit().await?;
        return Ok(None);
    };
    let (attempt,): (i32,) = sqlx::query_as(
        "UPDATE identity.deletion_request_steps SET status='in_progress', \
         attempts=attempts+1, started_at=clock_timestamp(), updated_at=clock_timestamp() \
         WHERE request_id=$1 AND step_name=$2 RETURNING attempts",
    )
    .bind(request_id)
    .bind(&step_name)
    .fetch_one(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE identity.deletion_requests SET status='in_progress', \
         started_at=COALESCE(started_at, clock_timestamp()), updated_at=clock_timestamp() \
         WHERE request_id=$1 AND status='pending'",
    )
    .bind(request_id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Some(ClaimedStep {
        request_id,
        step_name,
        attempt,
    }))
}

/// Atomically claim the next uncompleted sag step for one specific request.
/// Mirrors `claim_next_step` ordering, stale-claim recovery and `SKIP LOCKED`
/// semantics while scoping the work to `request_id`.
pub async fn claim_next_step_for_request(
    pool: &PgPool,
    request_id: uuid::Uuid,
) -> Result<Option<ClaimedStep>> {
    let mut tx = pool.begin().await?;
    let row: Option<(uuid::Uuid, String)> = sqlx::query_as(
        "SELECT s.request_id, s.step_name \
         FROM identity.deletion_request_steps s \
         JOIN identity.deletion_requests r ON r.request_id = s.request_id \
         WHERE s.request_id = $1 \
           AND r.status IN ('pending','in_progress') \
           AND (s.status = 'pending' OR (s.status = 'in_progress' \
             AND s.started_at < clock_timestamp() - interval '60 seconds')) \
           AND NOT EXISTS (\
             SELECT 1 FROM identity.deletion_request_steps p \
             WHERE p.request_id = s.request_id AND p.step_order < s.step_order \
               AND p.status <> 'completed') \
         ORDER BY s.step_order ASC LIMIT 1 \
         FOR UPDATE OF s SKIP LOCKED",
    )
    .bind(request_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((request_id, step_name)) = row else {
        tx.commit().await?;
        return Ok(None);
    };
    let (attempt,): (i32,) = sqlx::query_as(
        "UPDATE identity.deletion_request_steps SET status='in_progress', \
         attempts=attempts+1, started_at=clock_timestamp(), updated_at=clock_timestamp() \
         WHERE request_id=$1 AND step_name=$2 RETURNING attempts",
    )
    .bind(request_id)
    .bind(&step_name)
    .fetch_one(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE identity.deletion_requests SET status='in_progress', \
         started_at=COALESCE(started_at, clock_timestamp()), updated_at=clock_timestamp() \
         WHERE request_id=$1 AND status='pending'",
    )
    .bind(request_id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Some(ClaimedStep {
        request_id,
        step_name,
        attempt,
    }))
}

/// Complete a claimed step only if this attempt still owns the lease.
pub async fn complete_step_claimed(
    conn: &mut PgConnection,
    claim: &ClaimedStep,
    result: &Value,
) -> Result<bool> {
    let updated = sqlx::query(
        "UPDATE identity.deletion_request_steps SET status='completed', result=$3, \
         error=NULL, completed_at=clock_timestamp(), updated_at=clock_timestamp() \
         WHERE request_id=$1 AND step_name=$2 AND status='in_progress' AND attempts=$4",
    )
    .bind(claim.request_id)
    .bind(&claim.step_name)
    .bind(result)
    .bind(claim.attempt)
    .execute(&mut *conn)
    .await?;
    Ok(updated.rows_affected() == 1)
}

/// Fail a claimed step only if this attempt still owns the lease.
pub async fn fail_step_claimed(
    conn: &mut PgConnection,
    claim: &ClaimedStep,
    error: &str,
) -> Result<bool> {
    let updated = sqlx::query(
        "UPDATE identity.deletion_request_steps SET status='failed', error=$3, \
         completed_at=clock_timestamp(), updated_at=clock_timestamp() \
         WHERE request_id=$1 AND step_name=$2 AND status='in_progress' AND attempts=$4",
    )
    .bind(claim.request_id)
    .bind(&claim.step_name)
    .bind(error)
    .bind(claim.attempt)
    .execute(&mut *conn)
    .await?;
    if updated.rows_affected() != 1 {
        return Ok(false);
    }
    sqlx::query(
        "UPDATE identity.deletion_requests SET status='failed', error=$2, \
         updated_at=clock_timestamp() WHERE request_id=$1 \
         AND status IN ('pending','in_progress')",
    )
    .bind(claim.request_id)
    .bind(error)
    .execute(&mut *conn)
    .await?;
    Ok(true)
}

pub async fn set_key_destroyed(conn: &mut PgConnection, request_id: uuid::Uuid) -> Result<()> {
    sqlx::query(
        "UPDATE identity.deletion_requests SET key_destroyed_at=clock_timestamp(), \
         updated_at=clock_timestamp() WHERE request_id=$1 AND key_destroyed_at IS NULL",
    )
    .bind(request_id)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn set_canary_result(
    conn: &mut PgConnection,
    request_id: uuid::Uuid,
    canary: &Value,
) -> Result<()> {
    sqlx::query(
        "UPDATE identity.deletion_requests SET canary_result=$2, updated_at=clock_timestamp() \
         WHERE request_id=$1",
    )
    .bind(request_id)
    .bind(canary)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn complete_request(
    conn: &mut PgConnection,
    request_id: uuid::Uuid,
    bundle: &Value,
) -> Result<()> {
    sqlx::query(
        "UPDATE identity.deletion_requests SET status='completed', \
         audit_bundle=$2, completed_at=clock_timestamp(), error=NULL, \
         updated_at=clock_timestamp() WHERE request_id=$1",
    )
    .bind(request_id)
    .bind(bundle)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

// Saga delete batches ---------------------------------------------------------

async fn delete_where(conn: &mut PgConnection, sql: &str, related: &[String]) -> Result<i64> {
    let n = sqlx::query(sql)
        .bind(related)
        .execute(&mut *conn)
        .await?
        .rows_affected();
    Ok(n as i64)
}

pub struct IdentityDeleteCounts {
    pub identifiers: i64,
    pub consents: i64,
    pub merge_log: i64,
    pub vault: i64,
    pub provider_responses: i64,
    pub profiles: i64,
    pub memberships: i64,
    pub dirty_users: i64,
}

pub async fn delete_identity_rows(
    conn: &mut PgConnection,
    related: &[String],
) -> Result<IdentityDeleteCounts> {
    // Consistent lock order: privacy gate, then per-user epochs, then rows.
    // Static uploads and captures take the shared privacy lock; evaluator
    // writes lock the same epoch rows before touching membership/profile.
    crate::segments::lock_privacy_exclusive(&mut *conn).await?;
    crate::segments::lock_user_epochs(&mut *conn, related).await?;
    let identifiers = delete_where(
        conn,
        "DELETE FROM identity.identifiers WHERE user_id = ANY($1::text[])",
        related,
    )
    .await?;
    let consents = delete_where(
        conn,
        "DELETE FROM identity.consents WHERE user_id = ANY($1::text[])",
        related,
    )
    .await?;
    let merge_log = sqlx::query(
        "DELETE FROM identity.merge_log \
         WHERE source_user_id = ANY($1::text[]) OR target_user_id = ANY($1::text[])",
    )
    .bind(related)
    .execute(&mut *conn)
    .await?
    .rows_affected() as i64;
    let vault = delete_where(
        conn,
        "DELETE FROM identity.pii_vault WHERE user_id = ANY($1::text[])",
        related,
    )
    .await?;
    delete_where(
        conn,
        "DELETE FROM identity.customer_features WHERE customer_id = ANY($1::text[])",
        related,
    )
    .await?;
    // Count and remove subject-owned captures before deleting profiles. The
    // FK cascade remains a backstop, but would otherwise hide these rows from
    // the erasure result because this saga step runs before delivery cleanup.
    let provider_responses = delete_where(
        conn,
        "DELETE FROM delivery.provider_responses WHERE subject_id = ANY($1::text[])",
        related,
    )
    .await?;
    let profiles = delete_where(
        conn,
        "DELETE FROM identity.profiles WHERE user_id = ANY($1::text[])",
        related,
    )
    .await?;
    let affected_segments: Vec<(uuid::Uuid,)> = sqlx::query_as(
        "DELETE FROM segments.segment_membership WHERE user_id = ANY($1::text[]) \
         RETURNING segment_id",
    )
    .bind(related)
    .fetch_all(&mut *conn)
    .await?;
    let memberships = affected_segments.len() as i64;
    let affected_ids: Vec<uuid::Uuid> = affected_segments.into_iter().map(|r| r.0).collect();
    if !affected_ids.is_empty() {
        sqlx::query(
            "UPDATE segments.segment_defs d SET \
               member_count = (SELECT count(*) FROM segments.segment_membership m \
                               WHERE m.segment_id = d.segment_id), \
               updated_at = clock_timestamp() \
             WHERE d.segment_id = ANY($1)",
        )
        .bind(&affected_ids)
        .execute(&mut *conn)
        .await?;
    }
    sqlx::query(
        "DELETE FROM segments.segment_identity_moves \
         WHERE original_user_id = ANY($1::text[]) OR canonical_user_id = ANY($1::text[])",
    )
    .bind(related)
    .execute(&mut *conn)
    .await?;
    let durable_dirty = delete_where(
        conn,
        "DELETE FROM ops.tasks \
         WHERE kind = 'segment.dirty_user' AND payload ->> 'user_id' = ANY($1::text[])",
        related,
    )
    .await?;
    let window_due = delete_where(
        conn,
        "DELETE FROM segments.segment_window_due WHERE user_id = ANY($1::text[])",
        related,
    )
    .await?;
    let dirty_users = durable_dirty + window_due;
    Ok(IdentityDeleteCounts {
        identifiers,
        consents,
        merge_log,
        vault,
        provider_responses,
        profiles,
        memberships,
        dirty_users,
    })
}

pub async fn delete_events_rows(conn: &mut PgConnection, related: &[String]) -> Result<i64> {
    // Batched deletes over the partitioned parent (10k/tx per 04 §5.2).
    let mut total: i64 = 0;
    loop {
        let n = sqlx::query(
            "DELETE FROM events.events WHERE event_id IN \
             (SELECT event_id FROM events.events WHERE user_id = ANY($1::text[]) LIMIT 10000)",
        )
        .bind(related)
        .execute(&mut *conn)
        .await?
        .rows_affected();
        total += n as i64;
        if n < 10000 {
            break;
        }
    }
    Ok(total)
}

pub struct DeliveryDeleteCounts {
    pub send_ledger: i64,
    pub provider_events: i64,
    pub outbound: i64,
    pub jobs: i64,
    pub signals: i64,
    pub goals: i64,
    pub runs: i64,
}

pub async fn delete_delivery_rows(
    conn: &mut PgConnection,
    related: &[String],
    recipient_hashes_hex: &[String],
) -> Result<DeliveryDeleteCounts> {
    let send_ledger = delete_where(
        conn,
        "DELETE FROM delivery.send_ledger WHERE user_id = ANY($1::text[])",
        related,
    )
    .await?;
    let provider_events = sqlx::query(
        "DELETE FROM delivery.provider_events \
         WHERE encode(recipient_hash, 'hex') = ANY($2::text[])",
    )
    .bind(related)
    .bind(recipient_hashes_hex)
    .execute(&mut *conn)
    .await?
    .rows_affected() as i64;
    let outbound = delete_where(
        conn,
        "DELETE FROM delivery.outbound_webhook_events WHERE subject_id = ANY($1::text[])",
        related,
    )
    .await?;
    let jobs = sqlx::query(
        "DELETE FROM delivery.jobs \
         WHERE payload->>'user_id' = ANY($1::text[]) \
            OR payload->>'subject_id' = ANY($1::text[])",
    )
    .bind(related)
    .execute(&mut *conn)
    .await?
    .rows_affected() as i64;
    let signals = delete_where(
        conn,
        "DELETE FROM journeys.journey_signals WHERE user_id = ANY($1::text[])",
        related,
    )
    .await?;
    let goals = delete_where(
        conn,
        "DELETE FROM journeys.journey_goals WHERE user_id = ANY($1::text[])",
        related,
    )
    .await?;
    let runs = delete_where(
        conn,
        "DELETE FROM journeys.journey_runs WHERE user_id = ANY($1::text[])",
        related,
    )
    .await?;
    Ok(DeliveryDeleteCounts {
        send_ledger,
        provider_events,
        outbound,
        jobs,
        signals,
        goals,
        runs,
    })
}

pub struct AnalyticsDeleteCounts {
    pub user_daily_features: i64,
    pub usage_counters: i64,
    pub export_jobs: i64,
    pub projection_buckets: i64,
}

pub async fn delete_analytics_rows(
    conn: &mut PgConnection,
    related: &[String],
) -> Result<(AnalyticsDeleteCounts, Vec<String>)> {
    let udf = delete_where(
        conn,
        "DELETE FROM analytics.user_daily_features WHERE user_id = ANY($1::text[])",
        related,
    )
    .await?;
    let usage = delete_where(
        conn,
        "DELETE FROM app.usage_counters WHERE user_id = ANY($1::text[])",
        related,
    )
    .await?;
    let projection_buckets = delete_where(
        conn,
        "DELETE FROM analytics.projection_buckets WHERE subject_key = ANY($1::text[])",
        related,
    )
    .await?;
    // STO-008: export rows/files are handled by the dedicated `delete_exports`
    // step after unlinking the file; analytics only purges user-keyed rows.
    Ok((
        AnalyticsDeleteCounts {
            user_daily_features: udf,
            usage_counters: usage,
            export_jobs: 0,
            projection_buckets,
        },
        Vec::new(),
    ))
}

pub async fn active_destination_ids(pool: &PgPool) -> Result<Vec<uuid::Uuid>> {
    let rows: Vec<(uuid::Uuid,)> =
        sqlx::query_as("SELECT destination_id FROM delivery.destinations WHERE status='active'")
            .fetch_all(pool)
            .await?;
    Ok(rows.into_iter().map(|r| r.0).collect())
}

pub async fn insert_destination_delete(
    conn: &mut PgConnection,
    destination_id: uuid::Uuid,
    dedupe_key: &str,
    payload: &Value,
) -> Result<(uuid::Uuid, uuid::Uuid)> {
    let (event_id,): (uuid::Uuid,) = sqlx::query_as(
        "INSERT INTO delivery.outbound_webhook_events \
         (destination_id, event_type, subject_id, dedupe_key, payload, status) \
         VALUES ($1,'profile.deleted',NULL,$2,$3,'pending') \
         ON CONFLICT (destination_id, dedupe_key) DO NOTHING RETURNING webhook_event_id",
    )
    .bind(destination_id)
    .bind(dedupe_key)
    .bind(payload)
    .fetch_optional(&mut *conn)
    .await?
    .ok_or_else(|| StorageError::Conflict("destination_delete_duplicate".to_string()))?;
    let (job_id,): (uuid::Uuid,) = sqlx::query_as(
        "INSERT INTO delivery.jobs (kind, status, payload, dedupe_key, max_attempts) \
         VALUES ('delivery.webhook','pending',$1,$2,8) \
         ON CONFLICT (kind, dedupe_key) WHERE dedupe_key IS NOT NULL DO NOTHING \
         RETURNING job_id",
    )
    .bind(serde_json::json!({"destination_id": destination_id.to_string(), "webhook_event_id": event_id.to_string()}))
    .bind(format!("webhook:{destination_id}:{event_id}"))
    .fetch_optional(&mut *conn)
    .await?
    .ok_or_else(|| StorageError::Conflict("destination_job_duplicate".to_string()))?;
    Ok((event_id, job_id))
}

/// Canary counts per 04 §5.3 (exact set; all must be 0 except suppressions).
pub async fn canary_counts(
    pool: &PgPool,
    related: &[String],
    recipient_hashes_hex: &[String],
) -> Result<Vec<(String, i64)>> {
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT 'profile', count(*) FROM identity.profiles WHERE user_id = ANY($1::text[]) \
         UNION ALL SELECT 'identifiers', count(*) FROM identity.identifiers WHERE user_id = ANY($1::text[]) \
         UNION ALL SELECT 'pii_vault', count(*) FROM identity.pii_vault WHERE user_id = ANY($1::text[]) \
         UNION ALL SELECT 'consents', count(*) FROM identity.consents WHERE user_id = ANY($1::text[]) \
         UNION ALL SELECT 'merge_log', count(*) FROM identity.merge_log WHERE source_user_id = ANY($1::text[]) OR target_user_id = ANY($1::text[]) \
         UNION ALL SELECT 'events', count(*) FROM events.events WHERE user_id = ANY($1::text[]) \
         UNION ALL SELECT 'segment_membership', count(*) FROM segments.segment_membership WHERE user_id = ANY($1::text[]) \
         UNION ALL SELECT 'segment_dirty_users', (SELECT count(*) FROM ops.tasks WHERE kind = 'segment.dirty_user' AND payload ->> 'user_id' = ANY($1::text[])) + (SELECT count(*) FROM segments.segment_window_due WHERE user_id = ANY($1::text[])) \
         UNION ALL SELECT 'journey_runs', count(*) FROM journeys.journey_runs WHERE user_id = ANY($1::text[]) \
         UNION ALL SELECT 'journey_waiters', count(*) FROM journeys.journey_waiters WHERE user_id = ANY($1::text[]) \
         UNION ALL SELECT 'journey_signals', count(*) FROM journeys.journey_signals WHERE user_id = ANY($1::text[]) \
         UNION ALL SELECT 'journey_goals', count(*) FROM journeys.journey_goals WHERE user_id = ANY($1::text[]) \
         UNION ALL SELECT 'send_ledger', count(*) FROM delivery.send_ledger WHERE user_id = ANY($1::text[]) \
         UNION ALL SELECT 'provider_events', count(*) FROM delivery.provider_events WHERE encode(recipient_hash,'hex') = ANY($2::text[]) \
         UNION ALL SELECT 'provider_responses', count(*) FROM delivery.provider_responses WHERE subject_id = ANY($1::text[]) \
         UNION ALL SELECT 'outbound_webhook_events', count(*) FROM delivery.outbound_webhook_events WHERE subject_id = ANY($1::text[]) \
         UNION ALL SELECT 'user_daily_features', count(*) FROM analytics.user_daily_features WHERE user_id = ANY($1::text[]) \
         UNION ALL SELECT 'usage_counters', count(*) FROM app.usage_counters WHERE user_id = ANY($1::text[]) \
         UNION ALL SELECT 'projection_buckets', count(*) FROM analytics.projection_buckets WHERE subject_key = ANY($1::text[]) \
         UNION ALL SELECT 'profile_attributes', count(*) FROM identity.profile_attributes WHERE user_id = ANY($1::text[]) \
         UNION ALL SELECT 'profile_tags', count(*) FROM identity.profile_tags WHERE user_id = ANY($1::text[]) \
         UNION ALL SELECT 'customer_features', count(*) FROM identity.customer_features WHERE customer_id = ANY($1::text[]) \
         UNION ALL SELECT 'erasure_suppressions', count(*) FROM delivery.suppressions WHERE encode(recipient_hash,'hex') = ANY($2::text[]) AND reason='erasure'",
    )
    .bind(related)
    .bind(recipient_hashes_hex)
    .fetch_all(pool)
    .await?;
    Ok(rows)
}
