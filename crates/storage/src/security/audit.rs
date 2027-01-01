use chrono::{DateTime, Utc};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::postgres::PgPool;
use sqlx::{PgConnection, QueryBuilder, Row};

use crate::Result;

// ---------------------------------------------------------------------------
// Audit log (04 §11): append-only single SHA-256 hash chain.
// input = prev_hash|seq|event_type|subject_type|subject_id|payload::text|ts
// ts formatted `YYYY-MM-DD"T"HH24:MI:SS.US"Z"` (microseconds, UTC).
// ---------------------------------------------------------------------------

pub const AUDIT_GENESIS_PREV_HASH: &str =
    "0000000000000000000000000000000000000000000000000000000000000000";

/// Canonical entry-hash input per 04 §11.2 / `02-schema-notes.md` §2.1.
pub fn audit_entry_hash(
    prev_hash: &str,
    seq: i64,
    event_type: &str,
    subject_type: Option<&str>,
    subject_id: Option<&str>,
    payload_text: &str,
    created_at: DateTime<Utc>,
) -> String {
    let ts = created_at.format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string();
    let input = format!(
        "{prev_hash}|{seq}|{event_type}|{}|{}|{payload_text}|{ts}",
        subject_type.unwrap_or(""),
        subject_id.unwrap_or("")
    );
    let digest = Sha256::digest(input.as_bytes());
    hex::encode(digest)
}

#[derive(Debug, Clone)]
pub struct NewAudit {
    pub event_type: String,
    pub actor_type: String,
    pub actor_id: Option<String>,
    pub subject_type: Option<String>,
    pub subject_id: Option<String>,
    pub payload: Value,
}

#[derive(Debug, Clone)]
pub struct AuditRow {
    pub seq: i64,
    pub entry_id: uuid::Uuid,
    pub event_type: String,
    pub actor_type: String,
    pub actor_id: Option<String>,
    pub subject_type: Option<String>,
    pub subject_id: Option<String>,
    pub payload: Value,
    pub payload_text: String,
    pub prev_hash: String,
    pub entry_hash: String,
    pub created_at: DateTime<Utc>,
}

/// Append one audit entry inside the caller's transaction (advisory lock
/// serializes the chain; seq = max+1 in the same tx as the audited action).
/// `conn` may be a transaction deref (`&mut *tx`).
pub async fn append_audit(conn: &mut PgConnection, e: &NewAudit) -> Result<(i64, String)> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('app.audit_log', 0))")
        .execute(&mut *conn)
        .await?;
    let head: Option<(i64, String)> =
        sqlx::query_as("SELECT seq, entry_hash FROM app.audit_log ORDER BY seq DESC LIMIT 1")
            .fetch_optional(&mut *conn)
            .await?;
    let (seq, prev_hash) = match head {
        Some((s, h)) => (s + 1, h),
        None => (1, AUDIT_GENESIS_PREV_HASH.to_string()),
    };
    let (created_at,): (DateTime<Utc>,) = sqlx::query_as("SELECT clock_timestamp()")
        .fetch_one(&mut *conn)
        .await?;
    // Audit payloads are part of the persistence boundary: redact PII/secrets
    // before hashing so the chain commits to the redacted evidence.
    let payload = crate::redaction::redact_json(&e.payload);
    let (payload_text,): (String,) = sqlx::query_as("SELECT ($1::jsonb)::text")
        .bind(&payload)
        .fetch_one(&mut *conn)
        .await?;
    let entry_hash = audit_entry_hash(
        &prev_hash,
        seq,
        &e.event_type,
        e.subject_type.as_deref(),
        e.subject_id.as_deref(),
        &payload_text,
        created_at,
    );
    sqlx::query(
        "INSERT INTO app.audit_log \
         (seq, event_type, actor_type, actor_id, subject_type, subject_id, \
          payload, prev_hash, entry_hash, created_at) \
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",
    )
    .bind(seq)
    .bind(&e.event_type)
    .bind(&e.actor_type)
    .bind(&e.actor_id)
    .bind(&e.subject_type)
    .bind(&e.subject_id)
    .bind(&payload)
    .bind(&prev_hash)
    .bind(&entry_hash)
    .bind(created_at)
    .execute(&mut *conn)
    .await?;
    Ok((seq, entry_hash))
}

#[derive(Debug, Clone, Default)]
pub struct AuditFilter {
    pub event_type: Option<String>,
    pub actor_type: Option<String>,
    pub subject_type: Option<String>,
    pub subject_id: Option<String>,
    pub from: Option<DateTime<Utc>>,
    pub to: Option<DateTime<Utc>>,
    /// Cursor: return rows with seq < before_seq (newest-first paging).
    pub before_seq: Option<i64>,
    pub limit: i64,
}

fn audit_row_from(row: &sqlx::postgres::PgRow) -> AuditRow {
    AuditRow {
        seq: row.try_get("seq").unwrap_or_default(),
        entry_id: row.try_get("entry_id").unwrap_or_default(),
        event_type: row.try_get("event_type").unwrap_or_default(),
        actor_type: row.try_get("actor_type").unwrap_or_default(),
        actor_id: row.try_get("actor_id").unwrap_or_default(),
        subject_type: row.try_get("subject_type").unwrap_or_default(),
        subject_id: row.try_get("subject_id").unwrap_or_default(),
        payload: row.try_get("payload").unwrap_or(Value::Null),
        payload_text: row.try_get("payload_text").unwrap_or_default(),
        prev_hash: row.try_get("prev_hash").unwrap_or_default(),
        entry_hash: row.try_get("entry_hash").unwrap_or_default(),
        created_at: row
            .try_get("created_at")
            .unwrap_or_else(|_| DateTime::<Utc>::default()),
    }
}

const AUDIT_COLS: &str = "seq, entry_id, event_type, actor_type, actor_id, \
    subject_type, subject_id, payload, payload::text AS payload_text, \
    prev_hash, entry_hash, created_at";

pub async fn list_audit(pool: &PgPool, f: &AuditFilter) -> Result<Vec<AuditRow>> {
    let mut qb: QueryBuilder<sqlx::Postgres> =
        QueryBuilder::new(format!("SELECT {AUDIT_COLS} FROM app.audit_log WHERE 1=1"));
    if let Some(v) = &f.event_type {
        qb.push(" AND event_type = ").push_bind(v.clone());
    }
    if let Some(v) = &f.actor_type {
        qb.push(" AND actor_type = ").push_bind(v.clone());
    }
    if let Some(v) = &f.subject_type {
        qb.push(" AND subject_type = ").push_bind(v.clone());
    }
    if let Some(v) = &f.subject_id {
        qb.push(" AND subject_id = ").push_bind(v.clone());
    }
    if let Some(v) = f.from {
        qb.push(" AND created_at >= ").push_bind(v);
    }
    if let Some(v) = f.to {
        qb.push(" AND created_at <= ").push_bind(v);
    }
    if let Some(v) = f.before_seq {
        qb.push(" AND seq < ").push_bind(v);
    }
    qb.push(" ORDER BY seq DESC LIMIT ")
        .push_bind(f.limit.max(1));
    let rows = qb.build().fetch_all(pool).await?;
    Ok(rows.iter().map(audit_row_from).collect())
}

/// All audit rows ascending (chain verification).
pub async fn list_audit_asc(pool: &PgPool) -> Result<Vec<AuditRow>> {
    let rows = sqlx::query(&format!(
        "SELECT {AUDIT_COLS} FROM app.audit_log ORDER BY seq ASC"
    ))
    .fetch_all(pool)
    .await?;
    Ok(rows.iter().map(audit_row_from).collect())
}
