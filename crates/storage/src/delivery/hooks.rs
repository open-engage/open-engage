use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use super::*;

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
