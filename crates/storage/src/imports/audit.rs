use serde_json::Value;
use sqlx::{Acquire, PgConnection, PgPool};
use uuid::Uuid;

use crate::Result;

// ---------------------------------------------------------------------------
// Audit (hash chain computed in SQL so payload::text matches PG rendering)
// ---------------------------------------------------------------------------

pub async fn insert_audit(
    conn: &mut PgConnection,
    event_type: &str,
    actor_type: &str,
    actor_id: Option<&str>,
    subject_type: Option<&str>,
    subject_id: Option<&str>,
    payload: &Value,
) -> Result<()> {
    sqlx::query(
        "WITH locked AS ( \
           SELECT pg_advisory_xact_lock(hashtextextended('app.audit_log', 0)) AS lock \
         ), nxt AS ( \
           SELECT (SELECT COALESCE(max(seq),0) + 1 FROM app.audit_log) AS seq, \
                  (SELECT entry_hash FROM app.audit_log ORDER BY seq DESC LIMIT 1) AS prev_hash \
         ) \
         INSERT INTO app.audit_log \
           (seq, event_type, actor_type, actor_id, subject_type, subject_id, payload, prev_hash, entry_hash, created_at) \
         SELECT seq, $1, $2, $3, $4, $5, $6::jsonb, \
           COALESCE(prev_hash, repeat('0',64)), \
           encode(sha256(convert_to( \
             COALESCE(prev_hash, repeat('0',64)) || '|' || seq::text || '|' || $1 || '|' || \
             COALESCE($4,'') || '|' || COALESCE($5,'') || '|' || \
             ($6::jsonb)::text || '|' || \
             to_char(clock_timestamp() AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'), 'UTF8')), 'hex'), \
           clock_timestamp() FROM nxt, locked",
    )
    .bind(event_type)
    .bind(actor_type)
    .bind(actor_id)
    .bind(subject_type)
    .bind(subject_id)
    .bind(payload)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Rollback purge (03 §12.3): delete events tagged source='import' +
// properties.__import_id, batched; profiles/identifiers retained.
// ---------------------------------------------------------------------------

pub async fn purge_import(pool: &PgPool, import_id: Uuid) -> Result<u64> {
    let mut total: u64 = 0;
    loop {
        let mut conn = pool.acquire().await?;
        let mut tx = conn.begin().await?;
        let removed: Vec<(Uuid, String)> = sqlx::query_as(
            "WITH batch AS (
                SELECT occurred_at,event_id FROM events.events
                WHERE source = 'import' AND properties ->> '__import_id' = $1 LIMIT 500
            ) DELETE FROM events.events e USING batch b
              WHERE (e.occurred_at,e.event_id) = (b.occurred_at,b.event_id)
              RETURNING e.event_id,e.user_id",
        )
        .bind(import_id.to_string())
        .fetch_all(&mut *tx)
        .await?;
        if removed.is_empty() {
            tx.commit().await?;
            break;
        }
        let ids: Vec<_> = removed.iter().map(|(id, _)| *id).collect();
        let users: Vec<_> = removed.iter().map(|(_, user)| user.as_str()).collect();
        crate::segments::upsert_dirty_batch(&mut *tx, &users, &[], "event").await?;
        sqlx::query("DELETE FROM events.ingest_dedupe WHERE event_id = ANY($1)")
            .bind(&ids)
            .execute(&mut *tx)
            .await?;
        total += removed.len() as u64;
        tx.commit().await?;
    }
    Ok(total)
}

pub async fn event_exists_by_id(conn: &mut PgConnection, event_id: Uuid) -> Result<bool> {
    let row: Option<(i32,)> = sqlx::query_as(
        "SELECT 1 FROM events.events WHERE event_id = $1 AND source = 'import' LIMIT 1",
    )
    .bind(event_id)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row.is_some())
}

pub async fn update_parity_report(
    conn: &mut PgConnection,
    import_id: Uuid,
    parity_status: &str,
    report: &Value,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE app.import_jobs SET parity_status = $2, report = $3, updated_at = clock_timestamp() \
         WHERE import_id = $1 AND state = 'completed'",
    )
    .bind(import_id)
    .bind(parity_status)
    .bind(report)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() > 0)
}
