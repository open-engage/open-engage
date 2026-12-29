use sqlx::PgPool;

use open_engage_storage::security as store;

use super::*;

// ---------------------------------------------------------------------------
// Audit helpers
// ---------------------------------------------------------------------------

pub async fn record_audit(pool: &PgPool, entry: store::NewAudit) -> Result<(i64, String)> {
    let mut tx = pool.begin().await.map_err(SecurityError::from)?;
    let out = store::append_audit(&mut tx, &entry)
        .await
        .map_err(SecurityError::from)?;
    tx.commit().await.map_err(SecurityError::from)?;
    Ok(out)
}

/// Append inside the caller's transaction (same-tx audit requirement).
pub async fn record_audit_conn(
    conn: &mut sqlx::PgConnection,
    entry: &store::NewAudit,
) -> Result<(i64, String)> {
    store::append_audit(conn, entry)
        .await
        .map_err(SecurityError::from)
}

pub struct VerifyReport {
    pub ok: bool,
    pub checked: i64,
    pub first_invalid: Option<(i64, uuid::Uuid, String)>,
}

/// Recompute the hash chain (04 §11.2). A leading gap (retention purge of
/// the oldest rows) skips the prev check on the first surviving row; seq
/// gaps and prev/hash mismatches after that are reported precisely.
pub async fn verify_audit(pool: &PgPool) -> Result<VerifyReport> {
    let rows = store::list_audit_asc(pool)
        .await
        .map_err(SecurityError::from)?;
    let mut prev_hash: Option<String> = None;
    let mut prev_seq: Option<i64> = None;
    for row in &rows {
        if let (Some(ph), Some(ps)) = (&prev_hash, prev_seq) {
            if row.seq != ps + 1 {
                return Ok(VerifyReport {
                    ok: false,
                    checked: row.seq,
                    first_invalid: Some((row.seq, row.entry_id, "chain_break".to_string())),
                });
            }
            if row.prev_hash != *ph {
                return Ok(VerifyReport {
                    ok: false,
                    checked: row.seq,
                    first_invalid: Some((row.seq, row.entry_id, "prev_hash_mismatch".to_string())),
                });
            }
        }
        let recomputed = store::audit_entry_hash(
            &row.prev_hash,
            row.seq,
            &row.event_type,
            row.subject_type.as_deref(),
            row.subject_id.as_deref(),
            &row.payload_text,
            row.created_at,
        );
        if recomputed != row.entry_hash {
            return Ok(VerifyReport {
                ok: false,
                checked: row.seq,
                first_invalid: Some((row.seq, row.entry_id, "hash_mismatch".to_string())),
            });
        }
        prev_hash = Some(row.entry_hash.clone());
        prev_seq = Some(row.seq);
    }
    Ok(VerifyReport {
        ok: true,
        checked: rows.len() as i64,
        first_invalid: None,
    })
}
