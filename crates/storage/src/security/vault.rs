use chrono::{DateTime, Utc};
use sqlx::postgres::PgPool;
use sqlx::PgConnection;

use crate::Result;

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
