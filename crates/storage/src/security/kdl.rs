use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};
use sqlx::postgres::{PgConnection, PgPool};

use crate::Result;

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
    let mut conn = pool.acquire().await?;
    kdl_store_secret_conn(&mut conn, key_id, user_id, secret).await
}

/// Store a key secret on the caller's connection/transaction (same-database
/// KDL deployment) so rollback removes it with the vault rows.
pub async fn kdl_store_secret_conn(
    conn: &mut PgConnection,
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
    .execute(conn)
    .await?;
    Ok(())
}

type SecretRowTuple = (Option<Vec<u8>>, Option<DateTime<Utc>>);

pub async fn kdl_load_secret(pool: &PgPool, key_id: uuid::Uuid) -> Result<Option<Vec<u8>>> {
    let mut conn = pool.acquire().await?;
    kdl_load_secret_conn(&mut conn, key_id).await
}

/// Load a key secret on the caller's connection/transaction so a secret
/// written earlier in the same transaction is visible.
pub async fn kdl_load_secret_conn(
    conn: &mut PgConnection,
    key_id: uuid::Uuid,
) -> Result<Option<Vec<u8>>> {
    let row: Option<SecretRowTuple> = sqlx::query_as(
        "SELECT key_secret, destroyed_at FROM identity.key_secrets WHERE key_id = $1",
    )
    .bind(key_id)
    .fetch_optional(conn)
    .await?;
    Ok(match row {
        Some((Some(secret), None)) => Some(secret),
        _ => None,
    })
}

type ServerIdentity = (String, String, i32);

async fn server_identity_conn(conn: &mut PgConnection) -> Result<ServerIdentity> {
    Ok(sqlx::query_as(
        "SELECT current_database(), coalesce(inet_server_addr()::text, ''), \
                coalesce(inet_server_port(), 0)::int",
    )
    .fetch_one(conn)
    .await?)
}

/// True when `conn` and `kdl` point at the same PostgreSQL database, so KDL
/// writes can join the caller's transaction/savepoint instead of auto-committing.
pub async fn kdl_same_database(conn: &mut PgConnection, kdl: &PgPool) -> Result<bool> {
    let main = server_identity_conn(&mut *conn).await?;
    let mut kconn = kdl.acquire().await?;
    let other = server_identity_conn(&mut kconn).await?;
    Ok(main == other)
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
