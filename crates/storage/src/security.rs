//! Security storage: audit hash chain, PII vault rows, key-destruction
//! ledger (KDL), erasure saga rows, DSAR export jobs, retention purge.
//! All SQL for CARD-010 lives here; `crates/engine/src/security.rs`
//! orchestrates and owns crypto.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::postgres::PgPool;
use sqlx::{PgConnection, QueryBuilder, Row};

use crate::{Result, StorageError};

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
    let (payload_text,): (String,) = sqlx::query_as("SELECT ($1::jsonb)::text")
        .bind(&e.payload)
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
    .bind(&e.payload)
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

// ---------------------------------------------------------------------------
// PII vault rows (identity.pii_vault)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct VaultRow {
    pub user_id: String,
    pub key_id: uuid::Uuid,
    pub wrap_key_id: String,
    pub wrapped_dek: Option<Vec<u8>>,
    pub ciphertext: Option<Vec<u8>>,
    pub nonce: Option<Vec<u8>>,
    pub auth_tag: Option<Vec<u8>>,
    pub key_version: i32,
    pub destroyed_at: Option<DateTime<Utc>>,
    pub destroyed_by_request_id: Option<uuid::Uuid>,
}

type VaultTuple = (
    String,
    uuid::Uuid,
    String,
    Option<Vec<u8>>,
    Option<Vec<u8>>,
    Option<Vec<u8>>,
    Option<Vec<u8>>,
    i32,
    Option<DateTime<Utc>>,
    Option<uuid::Uuid>,
);

pub async fn get_vault(pool: &PgPool, user_id: &str) -> Result<Option<VaultRow>> {
    let row: Option<VaultTuple> = sqlx::query_as(
        "SELECT user_id, key_id, wrap_key_id, wrapped_dek, ciphertext, nonce, \
         auth_tag, key_version, destroyed_at, destroyed_by_request_id \
         FROM identity.pii_vault WHERE user_id = $1",
    )
    .bind(user_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|r| VaultRow {
        user_id: r.0,
        key_id: r.1,
        wrap_key_id: r.2,
        wrapped_dek: r.3,
        ciphertext: r.4,
        nonce: r.5,
        auth_tag: r.6,
        key_version: r.7,
        destroyed_at: r.8,
        destroyed_by_request_id: r.9,
    }))
}

pub async fn get_vault_conn(conn: &mut PgConnection, user_id: &str) -> Result<Option<VaultRow>> {
    let row: Option<VaultTuple> = sqlx::query_as(
        "SELECT user_id, key_id, wrap_key_id, wrapped_dek, ciphertext, nonce, \
         auth_tag, key_version, destroyed_at, destroyed_by_request_id \
         FROM identity.pii_vault WHERE user_id = $1",
    )
    .bind(user_id)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row.map(|r| VaultRow {
        user_id: r.0,
        key_id: r.1,
        wrap_key_id: r.2,
        wrapped_dek: r.3,
        ciphertext: r.4,
        nonce: r.5,
        auth_tag: r.6,
        key_version: r.7,
        destroyed_at: r.8,
        destroyed_by_request_id: r.9,
    }))
}

#[allow(clippy::too_many_arguments)]
pub async fn insert_vault(
    conn: &mut PgConnection,
    user_id: &str,
    key_id: uuid::Uuid,
    wrap_key_id: &str,
    wrapped_dek: &[u8],
    ciphertext: &[u8],
    nonce: &[u8],
    auth_tag: &[u8],
) -> Result<()> {
    sqlx::query(
        "INSERT INTO identity.pii_vault \
         (user_id, key_id, wrap_key_id, wrapped_dek, ciphertext, nonce, auth_tag) \
         VALUES ($1,$2,$3,$4,$5,$6,$7)",
    )
    .bind(user_id)
    .bind(key_id)
    .bind(wrap_key_id)
    .bind(wrapped_dek)
    .bind(ciphertext)
    .bind(nonce)
    .bind(auth_tag)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn update_vault(
    conn: &mut PgConnection,
    user_id: &str,
    wrapped_dek: &[u8],
    ciphertext: &[u8],
    nonce: &[u8],
    auth_tag: &[u8],
) -> Result<()> {
    sqlx::query(
        "UPDATE identity.pii_vault SET wrapped_dek=$2, ciphertext=$3, nonce=$4, \
         auth_tag=$5, key_version=key_version+1, updated_at=clock_timestamp() \
         WHERE user_id=$1 AND destroyed_at IS NULL",
    )
    .bind(user_id)
    .bind(wrapped_dek)
    .bind(ciphertext)
    .bind(nonce)
    .bind(auth_tag)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn set_pii_ref(conn: &mut PgConnection, user_id: &str, key_id: uuid::Uuid) -> Result<()> {
    sqlx::query(
        "UPDATE identity.profiles SET pii_ref=$2, updated_at=clock_timestamp() WHERE user_id=$1",
    )
    .bind(user_id)
    .bind(key_id)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Null vault crypto material for the given users; returns (user_id, key_id)
/// pairs actually destroyed (idempotent: already-destroyed rows untouched).
pub async fn destroy_vault_rows(
    conn: &mut PgConnection,
    related: &[String],
    request_id: uuid::Uuid,
) -> Result<Vec<(String, uuid::Uuid)>> {
    let rows: Vec<(String, uuid::Uuid)> = sqlx::query_as(
        "UPDATE identity.pii_vault SET ciphertext=NULL, wrapped_dek=NULL, nonce=NULL, \
         auth_tag=NULL, destroyed_at=clock_timestamp(), destroyed_by_request_id=$2, \
         updated_at=clock_timestamp() \
         WHERE user_id = ANY($1::text[]) AND destroyed_at IS NULL \
         RETURNING user_id, key_id",
    )
    .bind(related)
    .bind(request_id)
    .fetch_all(&mut *conn)
    .await?;
    Ok(rows)
}

// ---------------------------------------------------------------------------
// Key-destruction ledger + per-user key secrets (KDL database, 04 §4.8).
// When OPENENGAGE_KDL_DSN is unset the main DB hosts the same tables (dev).
// ---------------------------------------------------------------------------

pub async fn ensure_kdl_tables(pool: &PgPool) -> Result<()> {
    // Fast path: the ledger tables are created on first use and never
    // dropped; re-running DDL on every encrypt/tick only churns catalog
    // locks and logs "already exists" notices. One catalog probe instead.
    let ready: bool = sqlx::query_scalar(
        "SELECT to_regclass('identity.key_destruction_ledger') IS NOT NULL \
            AND to_regclass('identity.key_secrets') IS NOT NULL \
            AND EXISTS (SELECT 1 FROM information_schema.columns \
                        WHERE table_schema = 'identity' \
                          AND table_name = 'key_destruction_ledger' \
                          AND column_name = 'key_secret_sha256')",
    )
    .fetch_one(pool)
    .await?;
    if ready {
        return Ok(());
    }
    sqlx::query("CREATE SCHEMA IF NOT EXISTS identity")
        .execute(pool)
        .await?;
    sqlx::raw_sql(
        "CREATE TABLE IF NOT EXISTS identity.key_destruction_ledger (\
            destruction_id uuid PRIMARY KEY DEFAULT uuidv7(), \
            user_id text NOT NULL, key_id uuid NOT NULL, request_id uuid, \
            destroyed_at timestamptz NOT NULL, \
            master_key_ref text NOT NULL DEFAULT 'env:v1', \
            reason text NOT NULL DEFAULT 'erasure', applied_at timestamptz, \
            recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(), \
            key_secret_sha256 text, UNIQUE (key_id)); \
         CREATE INDEX IF NOT EXISTS key_destruction_ledger_user_idx \
            ON identity.key_destruction_ledger (user_id); \
         ALTER TABLE identity.key_destruction_ledger \
            ADD COLUMN IF NOT EXISTS key_secret_sha256 text; \
         CREATE TABLE IF NOT EXISTS identity.key_secrets (\
            key_id uuid PRIMARY KEY, user_id text NOT NULL, \
            key_secret bytea, created_at timestamptz NOT NULL DEFAULT clock_timestamp(), \
            destroyed_at timestamptz)",
    )
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn kdl_store_secret(
    pool: &PgPool,
    key_id: uuid::Uuid,
    user_id: &str,
    secret: &[u8],
) -> Result<()> {
    sqlx::query(
        "INSERT INTO identity.key_secrets (key_id, user_id, key_secret) VALUES ($1,$2,$3) \
         ON CONFLICT (key_id) DO NOTHING",
    )
    .bind(key_id)
    .bind(user_id)
    .bind(secret)
    .execute(pool)
    .await?;
    Ok(())
}

type SecretRowTuple = (Option<Vec<u8>>, Option<DateTime<Utc>>);

pub async fn kdl_load_secret(pool: &PgPool, key_id: uuid::Uuid) -> Result<Option<Vec<u8>>> {
    let row: Option<SecretRowTuple> = sqlx::query_as(
        "SELECT key_secret, destroyed_at FROM identity.key_secrets WHERE key_id = $1",
    )
    .bind(key_id)
    .fetch_optional(pool)
    .await?;
    Ok(match row {
        Some((Some(secret), None)) => Some(secret),
        _ => None,
    })
}

/// Destroy the per-user key secret (compact). Returns hex SHA-256 of the
/// secret being destroyed (evidence only; the secret itself is never kept).
pub async fn kdl_destroy_secret(pool: &PgPool, key_id: uuid::Uuid) -> Result<Option<String>> {
    let secret = kdl_load_secret(pool, key_id).await?;
    sqlx::query(
        "UPDATE identity.key_secrets SET key_secret=NULL, destroyed_at=clock_timestamp() \
         WHERE key_id=$1 AND destroyed_at IS NULL",
    )
    .bind(key_id)
    .execute(pool)
    .await?;
    Ok(secret.map(|s| hex::encode(Sha256::digest(&s))))
}

pub struct DestructionRecord {
    pub user_id: String,
    pub key_id: uuid::Uuid,
    pub request_id: Option<uuid::Uuid>,
    pub destroyed_at: DateTime<Utc>,
    pub master_key_ref: String,
    pub reason: String,
    pub key_secret_sha256: Option<String>,
}

pub async fn kdl_record_destruction(pool: &PgPool, r: &DestructionRecord) -> Result<()> {
    sqlx::query(
        "INSERT INTO identity.key_destruction_ledger \
         (user_id, key_id, request_id, destroyed_at, master_key_ref, reason, key_secret_sha256) \
         VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT (key_id) DO NOTHING",
    )
    .bind(&r.user_id)
    .bind(r.key_id)
    .bind(r.request_id)
    .bind(r.destroyed_at)
    .bind(&r.master_key_ref)
    .bind(&r.reason)
    .bind(&r.key_secret_sha256)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn kdl_has_destruction(pool: &PgPool, key_id: uuid::Uuid) -> Result<bool> {
    let row: (bool,) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM identity.key_destruction_ledger WHERE key_id=$1)",
    )
    .bind(key_id)
    .fetch_one(pool)
    .await?;
    Ok(row.0)
}

pub async fn kdl_list_destructions(
    pool: &PgPool,
) -> Result<Vec<(uuid::Uuid, String, DateTime<Utc>, Option<uuid::Uuid>)>> {
    let rows: Vec<(uuid::Uuid, String, DateTime<Utc>, Option<uuid::Uuid>)> = sqlx::query_as(
        "SELECT key_id, user_id, destroyed_at, request_id \
         FROM identity.key_destruction_ledger ORDER BY destroyed_at ASC",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

pub async fn kdl_mark_applied(pool: &PgPool, key_id: uuid::Uuid) -> Result<()> {
    sqlx::query(
        "UPDATE identity.key_destruction_ledger SET applied_at=clock_timestamp() \
         WHERE key_id=$1 AND applied_at IS NULL",
    )
    .bind(key_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// Restore replay (04 §4.8): null vault rows whose key_id is destroyed in
/// the ledger; returns number of vault rows nulled.
pub async fn replay_destructions(
    main: &PgPool,
    destructions: &[(uuid::Uuid, String, DateTime<Utc>, Option<uuid::Uuid>)],
) -> Result<i64> {
    let mut nulled: i64 = 0;
    for (key_id, _user_id, destroyed_at, request_id) in destructions {
        let n = sqlx::query(
            "UPDATE identity.pii_vault SET ciphertext=NULL, wrapped_dek=NULL, nonce=NULL, \
             auth_tag=NULL, destroyed_at=$2, destroyed_by_request_id=$3, \
             updated_at=clock_timestamp() \
             WHERE key_id=$1 AND (destroyed_at IS NULL OR destroyed_at <= $2)",
        )
        .bind(key_id)
        .bind(destroyed_at)
        .bind(request_id)
        .execute(main)
        .await?
        .rows_affected();
        nulled += n as i64;
    }
    Ok(nulled)
}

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

pub const STEP_NAMES: [&str; 9] = [
    "block_sends",
    "destroy_dek",
    "delete_identity_rows",
    "delete_events",
    "delete_delivery_rows",
    "delete_analytics_rows",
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

/// Insert request + 9 steps in the caller's transaction.
pub async fn insert_request(
    conn: &mut PgConnection,
    user_id: &str,
    related: &[String],
    reason: &str,
    requested_by: &str,
) -> Result<uuid::Uuid> {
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
         WHERE r.status IN ('pending','in_progress') AND s.status = 'pending' \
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
         WHERE request_id=$1 AND step_name=$2 AND status='pending'",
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
    pub profiles: i64,
    pub memberships: i64,
    pub dirty_users: i64,
}

pub async fn delete_identity_rows(
    conn: &mut PgConnection,
    related: &[String],
) -> Result<IdentityDeleteCounts> {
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
    let profiles = delete_where(
        conn,
        "DELETE FROM identity.profiles WHERE user_id = ANY($1::text[])",
        related,
    )
    .await?;
    let memberships = delete_where(
        conn,
        "DELETE FROM segments.segment_membership WHERE user_id = ANY($1::text[])",
        related,
    )
    .await?;
    let dirty_users = delete_where(
        conn,
        "DELETE FROM segments.segment_dirty_users WHERE user_id = ANY($1::text[])",
        related,
    )
    .await?;
    Ok(IdentityDeleteCounts {
        identifiers,
        consents,
        merge_log,
        vault,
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
    let file_paths: Vec<(String,)> = sqlx::query_as(
        "SELECT file_path FROM analytics.export_jobs \
         WHERE file_path IS NOT NULL AND params->>'user_id' = ANY($1::text[])",
    )
    .bind(related)
    .fetch_all(&mut *conn)
    .await?;
    let export_jobs =
        sqlx::query("DELETE FROM analytics.export_jobs WHERE params->>'user_id' = ANY($1::text[])")
            .bind(related)
            .execute(&mut *conn)
            .await?
            .rows_affected() as i64;
    let files: Vec<String> = file_paths.into_iter().map(|(p,)| p).collect();
    Ok((
        AnalyticsDeleteCounts {
            user_daily_features: udf,
            usage_counters: usage,
            export_jobs,
        },
        files,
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
         UNION ALL SELECT 'segment_dirty_users', count(*) FROM segments.segment_dirty_users WHERE user_id = ANY($1::text[]) \
         UNION ALL SELECT 'journey_runs', count(*) FROM journeys.journey_runs WHERE user_id = ANY($1::text[]) \
         UNION ALL SELECT 'journey_waiters', count(*) FROM journeys.journey_waiters WHERE user_id = ANY($1::text[]) \
         UNION ALL SELECT 'journey_signals', count(*) FROM journeys.journey_signals WHERE user_id = ANY($1::text[]) \
         UNION ALL SELECT 'journey_goals', count(*) FROM journeys.journey_goals WHERE user_id = ANY($1::text[]) \
         UNION ALL SELECT 'send_ledger', count(*) FROM delivery.send_ledger WHERE user_id = ANY($1::text[]) \
         UNION ALL SELECT 'provider_events', count(*) FROM delivery.provider_events WHERE encode(recipient_hash,'hex') = ANY($2::text[]) \
         UNION ALL SELECT 'outbound_webhook_events', count(*) FROM delivery.outbound_webhook_events WHERE subject_id = ANY($1::text[]) \
         UNION ALL SELECT 'user_daily_features', count(*) FROM analytics.user_daily_features WHERE user_id = ANY($1::text[]) \
         UNION ALL SELECT 'usage_counters', count(*) FROM app.usage_counters WHERE user_id = ANY($1::text[]) \
         UNION ALL SELECT 'erasure_suppressions', count(*) FROM delivery.suppressions WHERE encode(recipient_hash,'hex') = ANY($2::text[]) AND reason='erasure'",
    )
    .bind(related)
    .bind(recipient_hashes_hex)
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

// ---------------------------------------------------------------------------
// Export jobs (analytics.export_jobs)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct ExportJobRow {
    pub export_id: uuid::Uuid,
    pub kind: String,
    pub status: String,
    pub params: Value,
    pub row_count: Option<i64>,
    pub file_path: Option<String>,
    pub file_bytes: Option<i64>,
    pub content_type: String,
    pub created_by: Option<String>,
    pub created_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub expires_at: Option<DateTime<Utc>>,
    pub error: Option<String>,
}

pub fn export_row_from(row: &sqlx::postgres::PgRow) -> ExportJobRow {
    ExportJobRow {
        export_id: row.try_get("export_id").unwrap_or_default(),
        kind: row.try_get("kind").unwrap_or_default(),
        status: row.try_get("status").unwrap_or_default(),
        params: row.try_get("params").unwrap_or(Value::Null),
        row_count: row.try_get("row_count").unwrap_or_default(),
        file_path: row.try_get("file_path").unwrap_or_default(),
        file_bytes: row.try_get("file_bytes").unwrap_or_default(),
        content_type: row
            .try_get("content_type")
            .unwrap_or_else(|_| "application/json".to_string()),
        created_by: row.try_get("created_by").unwrap_or_default(),
        created_at: row
            .try_get("created_at")
            .unwrap_or_else(|_| DateTime::<Utc>::default()),
        started_at: row.try_get("started_at").unwrap_or_default(),
        completed_at: row.try_get("completed_at").unwrap_or_default(),
        expires_at: row.try_get("expires_at").unwrap_or_default(),
        error: row.try_get("error").unwrap_or_default(),
    }
}

const EXPORT_COLS: &str = "export_id, kind, status, params, row_count, file_path, \
    file_bytes, content_type, created_by, created_at, started_at, completed_at, \
    expires_at, error";

pub async fn insert_export_job(
    conn: &mut PgConnection,
    kind: &str,
    params: &Value,
    content_type: &str,
    created_by: &str,
) -> Result<uuid::Uuid> {
    let (id,): (uuid::Uuid,) = sqlx::query_as(
        "INSERT INTO analytics.export_jobs (kind, status, params, content_type, created_by) \
         VALUES ($1,'pending',$2,$3,$4) RETURNING export_id",
    )
    .bind(kind)
    .bind(params)
    .bind(content_type)
    .bind(created_by)
    .fetch_one(&mut *conn)
    .await?;
    Ok(id)
}

pub async fn get_export_job(pool: &PgPool, export_id: uuid::Uuid) -> Result<Option<ExportJobRow>> {
    let row = sqlx::query(&format!(
        "SELECT {EXPORT_COLS} FROM analytics.export_jobs WHERE export_id=$1"
    ))
    .bind(export_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|r| export_row_from(&r)))
}

pub async fn next_pending_export(pool: &PgPool) -> Result<Option<ExportJobRow>> {
    let row = sqlx::query(&format!(
        "SELECT {EXPORT_COLS} FROM analytics.export_jobs \
         WHERE kind='dsar_access' AND status='pending' ORDER BY created_at ASC LIMIT 1"
    ))
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|r| export_row_from(&r)))
}

pub async fn mark_export_running(conn: &mut PgConnection, export_id: uuid::Uuid) -> Result<()> {
    sqlx::query(
        "UPDATE analytics.export_jobs SET status='running', started_at=clock_timestamp() \
         WHERE export_id=$1 AND status='pending'",
    )
    .bind(export_id)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn complete_export_job(
    conn: &mut PgConnection,
    export_id: uuid::Uuid,
    file_path: &str,
    file_bytes: i64,
    row_count: i64,
    expires_at: DateTime<Utc>,
) -> Result<()> {
    sqlx::query(
        "UPDATE analytics.export_jobs SET status='completed', file_path=$2, file_bytes=$3, \
         row_count=$4, completed_at=clock_timestamp(), expires_at=$5, error=NULL \
         WHERE export_id=$1",
    )
    .bind(export_id)
    .bind(file_path)
    .bind(file_bytes)
    .bind(row_count)
    .bind(expires_at)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn fail_export_job(
    conn: &mut PgConnection,
    export_id: uuid::Uuid,
    error: &str,
) -> Result<()> {
    sqlx::query(
        "UPDATE analytics.export_jobs SET status='failed', error=$2, \
         completed_at=clock_timestamp() WHERE export_id=$1",
    )
    .bind(export_id)
    .bind(error)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// DSAR reads (to_jsonb projections; vault PII is merged by the engine)
// ---------------------------------------------------------------------------

pub async fn dsar_profile(pool: &PgPool, user_id: &str) -> Result<Option<Value>> {
    let row: Option<(Value,)> =
        sqlx::query_as("SELECT to_jsonb(p) FROM identity.profiles p WHERE user_id=$1")
            .bind(user_id)
            .fetch_optional(pool)
            .await?;
    Ok(row.map(|r| r.0))
}

pub async fn dsar_identifiers(pool: &PgPool, user_id: &str) -> Result<Vec<Value>> {
    let rows: Vec<(Value,)> = sqlx::query_as(
        "SELECT to_jsonb(i) FROM identity.identifiers i WHERE user_id=$1 ORDER BY created_at",
    )
    .bind(user_id)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|r| r.0).collect())
}

pub async fn dsar_events(pool: &PgPool, user_id: &str) -> Result<Vec<Value>> {
    let rows: Vec<(Value,)> = sqlx::query_as(
        "SELECT to_jsonb(e) FROM events.events e WHERE user_id=$1 ORDER BY occurred_at DESC",
    )
    .bind(user_id)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|r| r.0).collect())
}

pub async fn dsar_consents(pool: &PgPool, user_id: &str) -> Result<Vec<Value>> {
    let rows: Vec<(Value,)> = sqlx::query_as(
        "SELECT to_jsonb(c) FROM identity.consents c WHERE user_id=$1 ORDER BY occurred_at",
    )
    .bind(user_id)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|r| r.0).collect())
}

pub async fn dsar_sends(pool: &PgPool, user_id: &str) -> Result<Vec<Value>> {
    let rows: Vec<(Value,)> = sqlx::query_as(
        "SELECT to_jsonb(s) FROM delivery.send_ledger s WHERE user_id=$1 ORDER BY created_at",
    )
    .bind(user_id)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|r| r.0).collect())
}

pub async fn dsar_erasure_requests(pool: &PgPool, user_id: &str) -> Result<Vec<Value>> {
    let rows: Vec<(Value,)> = sqlx::query_as(
        "SELECT to_jsonb(d) FROM identity.deletion_requests d WHERE user_id=$1 \
         ORDER BY requested_at",
    )
    .bind(user_id)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|r| r.0).collect())
}

pub async fn dsar_suppressions(
    pool: &PgPool,
    recipient_hashes_hex: &[String],
) -> Result<Vec<Value>> {
    // Reason/channel only — never hashes (04 §5.6).
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT channel, reason FROM delivery.suppressions \
         WHERE encode(recipient_hash,'hex') = ANY($1::text[]) ORDER BY channel",
    )
    .bind(recipient_hashes_hex)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(channel, reason)| serde_json::json!({"channel": channel, "reason": reason}))
        .collect())
}

pub async fn dsar_segment_memberships(pool: &PgPool, user_id: &str) -> Result<Vec<Value>> {
    let rows: Vec<(Value,)> =
        sqlx::query_as("SELECT to_jsonb(m) FROM segments.segment_membership m WHERE user_id=$1")
            .bind(user_id)
            .fetch_all(pool)
            .await?;
    Ok(rows.into_iter().map(|r| r.0).collect())
}

pub async fn dsar_journey_runs(pool: &PgPool, user_id: &str) -> Result<Vec<Value>> {
    let rows: Vec<(Value,)> = sqlx::query_as(
        "SELECT to_jsonb(r) FROM journeys.journey_runs r WHERE user_id=$1 ORDER BY started_at",
    )
    .bind(user_id)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|r| r.0).collect())
}

// ---------------------------------------------------------------------------
// Users (console login)
// ---------------------------------------------------------------------------

pub async fn find_user_by_email(
    pool: &PgPool,
    email: &str,
) -> Result<Option<(uuid::Uuid, String, Option<String>, String)>> {
    let row: Option<(uuid::Uuid, String, Option<String>, String)> = sqlx::query_as(
        "SELECT user_id, email, password_hash, status FROM app.users WHERE email=$1",
    )
    .bind(email)
    .fetch_optional(pool)
    .await?;
    Ok(row)
}

pub async fn find_user_by_id(
    pool: &PgPool,
    user_id: uuid::Uuid,
) -> Result<Option<(String, String)>> {
    let row: Option<(String, String)> =
        sqlx::query_as("SELECT email, status FROM app.users WHERE user_id=$1")
            .bind(user_id)
            .fetch_optional(pool)
            .await?;
    Ok(row)
}

/// Console identity row: user profile fields plus the current single-org
/// role (None when the user has no role assignment).
#[derive(Debug, Clone)]
pub struct ConsoleUser {
    pub email: String,
    pub display_name: Option<String>,
    pub status: String,
    pub role: Option<String>,
}

pub async fn find_console_user(pool: &PgPool, user_id: uuid::Uuid) -> Result<Option<ConsoleUser>> {
    let row: Option<(String, Option<String>, String, Option<String>)> = sqlx::query_as(
        "SELECT u.email, u.display_name, u.status, r.role \
           FROM app.users u LEFT JOIN app.roles r ON r.user_id = u.user_id \
          WHERE u.user_id = $1",
    )
    .bind(user_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|(email, display_name, status, role)| ConsoleUser {
        email,
        display_name,
        status,
        role,
    }))
}

pub async fn user_role(pool: &PgPool, user_id: uuid::Uuid) -> Result<Option<String>> {
    let row: Option<(String,)> = sqlx::query_as("SELECT role FROM app.roles WHERE user_id=$1")
        .bind(user_id)
        .fetch_optional(pool)
        .await?;
    Ok(row.map(|r| r.0))
}

pub async fn touch_last_login(pool: &PgPool, user_id: uuid::Uuid) -> Result<()> {
    sqlx::query("UPDATE app.users SET last_login_at=clock_timestamp() WHERE user_id=$1")
        .bind(user_id)
        .execute(pool)
        .await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Usage summary
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct UsageRow {
    pub counter_key: String,
    pub bucket_kind: String,
    pub bucket_start: DateTime<Utc>,
    pub used: i64,
}

pub async fn usage_summary(pool: &PgPool) -> Result<Vec<UsageRow>> {
    let rows: Vec<(String, String, DateTime<Utc>, i64)> = sqlx::query_as(
        "SELECT counter_key, bucket_kind, bucket_start, COALESCE(SUM(value),0)::bigint \
         FROM app.usage_counters \
         WHERE bucket_start >= date_trunc('hour', clock_timestamp()) - interval '1 hour' \
         GROUP BY counter_key, bucket_kind, bucket_start \
         ORDER BY counter_key, bucket_kind, bucket_start DESC",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|r| UsageRow {
            counter_key: r.0,
            bucket_kind: r.1,
            bucket_start: r.2,
            used: r.3,
        })
        .collect())
}

pub async fn count_profiles(pool: &PgPool) -> Result<i64> {
    let (n,): (i64,) = sqlx::query_as("SELECT count(*) FROM identity.profiles")
        .fetch_one(pool)
        .await?;
    Ok(n)
}

pub async fn count_events(pool: &PgPool) -> Result<i64> {
    let (n,): (i64,) = sqlx::query_as("SELECT count(*) FROM events.events")
        .fetch_one(pool)
        .await?;
    Ok(n)
}

// ---------------------------------------------------------------------------
// Retention purge
// ---------------------------------------------------------------------------

pub async fn event_partition_names(pool: &PgPool) -> Result<Vec<String>> {
    let rows: Vec<(String,)> = sqlx::query_as(
        "SELECT child.relname FROM pg_inherits i \
         JOIN pg_class parent ON parent.oid = i.inhparent \
         JOIN pg_class child ON child.oid = i.inhrelid \
         JOIN pg_namespace ns ON ns.oid = child.relnamespace \
         WHERE parent.relname='events' AND ns.nspname='events'",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|r| r.0).collect())
}

/// Only `events_pYYYYMMDD` child tables may be interpolated into DDL/DML.
fn valid_event_partition_name(name: &str) -> bool {
    name.strip_prefix("events_p").is_some_and(|digits| {
        digits.len() == 8
            && digits.chars().all(|c| c.is_ascii_digit())
            && chrono::NaiveDate::parse_from_str(digits, "%Y%m%d").is_ok()
    })
}

pub async fn drop_event_partition(conn: &mut PgConnection, name: &str) -> Result<()> {
    if !valid_event_partition_name(name) {
        return Err(StorageError::Invalid(format!(
            "invalid event partition name: {name}"
        )));
    }
    sqlx::query(&format!("DROP TABLE IF EXISTS events.{name}"))
        .execute(&mut *conn)
        .await?;
    Ok(())
}

pub async fn count_partition_rows(pool: &PgPool, name: &str) -> Result<i64> {
    if !valid_event_partition_name(name) {
        return Err(StorageError::Invalid(format!(
            "invalid event partition name: {name}"
        )));
    }
    let (n,): (i64,) = sqlx::query_as(&format!("SELECT count(*) FROM events.{name}"))
        .fetch_one(pool)
        .await?;
    Ok(n)
}

async fn count_where(pool: &PgPool, sql: &str) -> Result<i64> {
    let (n,): (i64,) = sqlx::query_as(sql).fetch_one(pool).await?;
    Ok(n)
}

/// Run a fixed batched-delete statement (10k rows/tx) until it deletes 0.
async fn batch_delete(conn: &mut PgConnection, sql: &str) -> Result<i64> {
    let mut total: i64 = 0;
    loop {
        let n = sqlx::query(sql).execute(&mut *conn).await?.rows_affected();
        total += n as i64;
        if n < 10000 {
            break;
        }
    }
    Ok(total)
}

#[derive(Debug, Clone, Default)]
pub struct RetentionCounts {
    pub ingest_dedupe: i64,
    pub provider_events: i64,
    pub journey_runs: i64,
    pub jobs_done: i64,
    pub jobs_dead: i64,
    pub analytics_rollups: i64,
    pub send_ledger: i64,
    pub audit_log: i64,
    pub export_jobs: i64,
    pub deletion_requests: i64,
}

/// Candidate counts for purge targets other than event partitions.
/// `cutoff` = now - days rendered by the engine per target via intervals.
pub async fn retention_candidates(pool: &PgPool) -> Result<RetentionCounts> {
    Ok(RetentionCounts {
        ingest_dedupe: count_where(
            pool,
            "SELECT count(*) FROM events.ingest_dedupe WHERE expires_at < clock_timestamp()",
        )
        .await?,
        provider_events: count_where(
            pool,
            "SELECT count(*) FROM delivery.provider_events \
             WHERE received_at < clock_timestamp() - interval '30 days'",
        )
        .await?,
        journey_runs: count_where(
            pool,
            "SELECT count(*) FROM journeys.journey_runs \
             WHERE ended_at IS NOT NULL AND status IN ('completed','exited','cancelled','failed') \
             AND ended_at < clock_timestamp() - interval '90 days'",
        )
        .await?,
        jobs_done: count_where(
            pool,
            "SELECT count(*) FROM delivery.jobs \
             WHERE status='completed' AND updated_at < clock_timestamp() - interval '7 days'",
        )
        .await?,
        jobs_dead: count_where(
            pool,
            "SELECT count(*) FROM delivery.jobs \
             WHERE status='dead' AND updated_at < clock_timestamp() - interval '14 days'",
        )
        .await?,
        analytics_rollups: count_where(
            pool,
            "SELECT count(*) FROM analytics.user_daily_features \
             WHERE day < (CURRENT_DATE - 180)",
        )
        .await?,
        send_ledger: count_where(
            pool,
            "SELECT count(*) FROM delivery.send_ledger \
             WHERE created_at < clock_timestamp() - interval '365 days'",
        )
        .await?,
        audit_log: count_where(
            pool,
            "SELECT count(*) FROM app.audit_log \
             WHERE created_at < clock_timestamp() - interval '365 days'",
        )
        .await?,
        export_jobs: count_where(
            pool,
            "SELECT count(*) FROM analytics.export_jobs \
             WHERE created_at < clock_timestamp() - interval '7 days' \
             AND status IN ('completed','failed','cancelled')",
        )
        .await?,
        deletion_requests: count_where(
            pool,
            "SELECT count(*) FROM identity.deletion_requests \
             WHERE requested_at < clock_timestamp() - interval '365 days' \
             AND status IN ('completed','failed','cancelled')",
        )
        .await?,
    })
}

/// Expired export file paths (engine deletes files, then rows).
pub async fn expired_export_paths(pool: &PgPool) -> Result<Vec<(uuid::Uuid, String)>> {
    let rows: Vec<(uuid::Uuid, String)> = sqlx::query_as(
        "SELECT export_id, file_path FROM analytics.export_jobs \
         WHERE file_path IS NOT NULL \
         AND created_at < clock_timestamp() - interval '7 days' \
         AND status IN ('completed','failed','cancelled')",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

pub struct RetentionDeleted {
    pub ingest_dedupe: i64,
    pub provider_events: i64,
    pub journey_runs: i64,
    pub jobs_done: i64,
    pub jobs_dead: i64,
    pub analytics_rollups: i64,
    pub send_ledger: i64,
    pub audit_log: i64,
    pub export_jobs: i64,
    pub deletion_requests: i64,
}

pub async fn retention_delete_all(conn: &mut PgConnection) -> Result<RetentionDeleted> {
    Ok(RetentionDeleted {
        ingest_dedupe: batch_delete(
            conn,
            "DELETE FROM events.ingest_dedupe WHERE event_id IN \
             (SELECT event_id FROM events.ingest_dedupe \
              WHERE expires_at < clock_timestamp() LIMIT 10000)",
        )
        .await?,
        provider_events: batch_delete(
            conn,
            "DELETE FROM delivery.provider_events WHERE ctid IN \
             (SELECT ctid FROM delivery.provider_events \
              WHERE received_at < clock_timestamp() - interval '30 days' LIMIT 10000)",
        )
        .await?,
        journey_runs: batch_delete(
            conn,
            "DELETE FROM journeys.journey_runs WHERE run_id IN \
             (SELECT run_id FROM journeys.journey_runs \
              WHERE ended_at IS NOT NULL AND status IN ('completed','exited','cancelled','failed') \
              AND ended_at < clock_timestamp() - interval '90 days' LIMIT 10000)",
        )
        .await?,
        jobs_done: batch_delete(
            conn,
            "DELETE FROM delivery.jobs WHERE job_id IN \
             (SELECT job_id FROM delivery.jobs \
              WHERE status='completed' AND updated_at < clock_timestamp() - interval '7 days' \
              LIMIT 10000)",
        )
        .await?,
        jobs_dead: batch_delete(
            conn,
            "DELETE FROM delivery.jobs WHERE job_id IN \
             (SELECT job_id FROM delivery.jobs \
              WHERE status='dead' AND updated_at < clock_timestamp() - interval '14 days' \
              LIMIT 10000)",
        )
        .await?,
        analytics_rollups: batch_delete(
            conn,
            "DELETE FROM analytics.user_daily_features WHERE ctid IN \
             (SELECT ctid FROM analytics.user_daily_features \
              WHERE day < (CURRENT_DATE - 180) LIMIT 10000)",
        )
        .await?,
        send_ledger: batch_delete(
            conn,
            "DELETE FROM delivery.send_ledger WHERE message_id IN \
             (SELECT message_id FROM delivery.send_ledger \
              WHERE created_at < clock_timestamp() - interval '365 days' LIMIT 10000)",
        )
        .await?,
        // NOTE: deleting the oldest audit rows leaves the new head's
        // prev_hash pointing at a deleted entry; verify treats the first
        // surviving row's prev as unchecked (see engine verify_audit).
        audit_log: batch_delete(
            conn,
            "DELETE FROM app.audit_log WHERE seq IN \
             (SELECT seq FROM app.audit_log \
              WHERE created_at < clock_timestamp() - interval '365 days' LIMIT 10000)",
        )
        .await?,
        export_jobs: batch_delete(
            conn,
            "DELETE FROM analytics.export_jobs WHERE export_id IN \
             (SELECT export_id FROM analytics.export_jobs \
              WHERE created_at < clock_timestamp() - interval '7 days' \
              AND status IN ('completed','failed','cancelled') LIMIT 10000)",
        )
        .await?,
        deletion_requests: batch_delete(
            conn,
            "DELETE FROM identity.deletion_requests WHERE request_id IN \
             (SELECT request_id FROM identity.deletion_requests \
              WHERE requested_at < clock_timestamp() - interval '365 days' \
              AND status IN ('completed','failed','cancelled') LIMIT 10000)",
        )
        .await?,
    })
}

/// Claim one due retention.purge job (worker scheduler enqueues daily).
pub async fn claim_retention_job(pool: &PgPool) -> Result<Option<uuid::Uuid>> {
    let mut tx = pool.begin().await?;
    let row: Option<(uuid::Uuid,)> = sqlx::query_as(
        "SELECT job_id FROM delivery.jobs \
         WHERE kind='retention.purge' AND status IN ('pending','failed') \
         AND due_at <= clock_timestamp() \
         ORDER BY due_at, job_id LIMIT 1 FOR UPDATE SKIP LOCKED",
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some((job_id,)) = row else {
        tx.rollback().await?;
        return Ok(None);
    };
    sqlx::query(
        "UPDATE delivery.jobs SET status='processing', lease_id=uuidv7(), \
         lease_until=clock_timestamp()+interval '60 seconds', attempt=attempt+1, \
         updated_at=clock_timestamp() WHERE job_id=$1",
    )
    .bind(job_id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Some(job_id))
}

pub async fn complete_job(pool: &PgPool, job_id: uuid::Uuid, result: &Value) -> Result<()> {
    sqlx::query(
        "UPDATE delivery.jobs SET status='completed', completed_at=clock_timestamp(), \
         lease_id=NULL, lease_until=NULL, result=$2, updated_at=clock_timestamp() \
         WHERE job_id=$1 AND status='processing'",
    )
    .bind(job_id)
    .bind(result)
    .execute(pool)
    .await?;
    Ok(())
}
