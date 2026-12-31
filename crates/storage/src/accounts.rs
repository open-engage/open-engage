//! Single-org operator management queries: users, roles and API keys
//! (CLI bootstrap paths, 04 §2.1–2.3). Runtime auth reads stay in
//! `security.rs`.

use chrono::{DateTime, Utc};
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

use crate::{Result, StorageError};

#[derive(Debug, Clone)]
pub struct ApiKeyRecord {
    pub api_key_id: Uuid,
    pub name: String,
    pub key_prefix: String,
    pub scopes: Vec<String>,
    pub status: String,
    pub created_by: Option<Uuid>,
    pub created_at: DateTime<Utc>,
    pub last_used_at: Option<DateTime<Utc>>,
    pub revoked_at: Option<DateTime<Utc>>,
    pub expires_at: Option<DateTime<Utc>>,
}

fn api_key_from_row(r: &sqlx::postgres::PgRow) -> ApiKeyRecord {
    use sqlx::Row;
    ApiKeyRecord {
        api_key_id: r.get("api_key_id"),
        name: r.get("name"),
        key_prefix: r.get("key_prefix"),
        scopes: r.get("scopes"),
        status: r.get("status"),
        created_by: r.get("created_by"),
        created_at: r.get("created_at"),
        last_used_at: r.get("last_used_at"),
        revoked_at: r.get("revoked_at"),
        expires_at: r.get("expires_at"),
    }
}

const API_KEY_COLS: &str = "api_key_id, name, key_prefix, scopes, status, created_by, \
    created_at, last_used_at, revoked_at, expires_at";

/// Inserts `app.users` + `app.roles` atomically. `StorageError::Conflict`
/// when the email is already registered.
pub async fn create_user(
    pool: &PgPool,
    email: &str,
    display_name: Option<&str>,
    password_hash: &str,
    role: &str,
) -> Result<Uuid> {
    let mut tx = pool.begin().await?;
    let exists: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM app.users WHERE email = $1)")
            .bind(email)
            .fetch_one(&mut *tx)
            .await?;
    if exists {
        return Err(StorageError::Conflict("email_exists".to_string()));
    }
    let user_id: Uuid = sqlx::query_scalar(
        "INSERT INTO app.users (email, display_name, password_hash) VALUES ($1, $2, $3) \
         RETURNING user_id",
    )
    .bind(email)
    .bind(display_name)
    .bind(password_hash)
    .fetch_one(&mut *tx)
    .await
    .map_err(map_unique_email)?;
    sqlx::query("INSERT INTO app.roles (user_id, role) VALUES ($1, $2)")
        .bind(user_id)
        .bind(role)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(user_id)
}

fn map_unique_email(e: sqlx::Error) -> StorageError {
    let is_unique = match &e {
        sqlx::Error::Database(db) => db.code().as_deref() == Some("23505"),
        _ => false,
    };
    if is_unique {
        StorageError::Conflict("email_exists".to_string())
    } else {
        StorageError::Db(e)
    }
}

/// (email, role) for an existing user; None when the user does not exist.
pub async fn user_with_role(
    pool: &PgPool,
    user_id: Uuid,
) -> Result<Option<(String, Option<String>)>> {
    let row: Option<(String, Option<String>)> = sqlx::query_as(
        "SELECT u.email, r.role FROM app.users u \
         LEFT JOIN app.roles r ON r.user_id = u.user_id WHERE u.user_id = $1",
    )
    .bind(user_id)
    .fetch_optional(pool)
    .await?;
    Ok(row)
}

/// Row-locks the user and returns `(email, current_role)` ("FOR UPDATE OF u"
/// so the outer join's nullable role side is allowed).
pub async fn lock_user_with_role(
    conn: &mut PgConnection,
    user_id: Uuid,
) -> Result<Option<(String, Option<String>)>> {
    let row: Option<(String, Option<String>)> = sqlx::query_as(
        "SELECT u.email, r.role FROM app.users u \
         LEFT JOIN app.roles r ON r.user_id = u.user_id \
         WHERE u.user_id = $1 FOR UPDATE OF u",
    )
    .bind(user_id)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row)
}

pub async fn set_role(conn: &mut PgConnection, user_id: Uuid, role: &str) -> Result<()> {
    sqlx::query(
        "INSERT INTO app.roles (user_id, role) VALUES ($1, $2) \
         ON CONFLICT (user_id) DO UPDATE SET role = EXCLUDED.role",
    )
    .bind(user_id)
    .bind(role)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn set_user_status(conn: &mut PgConnection, user_id: Uuid, status: &str) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE app.users SET status = $2, updated_at = clock_timestamp() WHERE user_id = $1",
    )
    .bind(user_id)
    .bind(status)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() > 0)
}

/// Count of users holding the owner role.
pub async fn owner_count(conn: &mut PgConnection) -> Result<i64> {
    let n: i64 = sqlx::query_scalar("SELECT count(*) FROM app.roles WHERE role = 'owner'")
        .fetch_one(&mut *conn)
        .await?;
    Ok(n)
}

/// Oldest active owner user (default creator for CLI-created API keys).
pub async fn first_owner(pool: &PgPool) -> Result<Option<Uuid>> {
    let row: Option<Uuid> = sqlx::query_scalar(
        "SELECT r.user_id FROM app.roles r \
         JOIN app.users u ON u.user_id = r.user_id \
         WHERE r.role = 'owner' AND u.status = 'active' \
         ORDER BY r.created_at, r.user_id LIMIT 1",
    )
    .fetch_optional(pool)
    .await?;
    Ok(row)
}

pub async fn insert_api_key(
    pool: &PgPool,
    name: &str,
    key_prefix: &str,
    key_hash: &str,
    scopes: &[String],
    created_by: Uuid,
    expires_at: Option<DateTime<Utc>>,
) -> Result<Uuid> {
    let id: Uuid = sqlx::query_scalar(
        "INSERT INTO app.api_keys (name, key_prefix, key_hash, scopes, created_by, expires_at) \
         VALUES ($1, $2, $3, $4, $5, $6) RETURNING api_key_id",
    )
    .bind(name)
    .bind(key_prefix)
    .bind(key_hash)
    .bind(scopes)
    .bind(created_by)
    .bind(expires_at)
    .fetch_one(pool)
    .await?;
    Ok(id)
}

pub async fn get_api_key(pool: &PgPool, api_key_id: Uuid) -> Result<Option<ApiKeyRecord>> {
    let row = sqlx::query(&format!(
        "SELECT {API_KEY_COLS} FROM app.api_keys WHERE api_key_id = $1"
    ))
    .bind(api_key_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.as_ref().map(api_key_from_row))
}

/// Rotate: insert the replacement key and cap the old key's expiry at
/// `grace_until` (never extending an existing earlier expiry) in one tx.
#[allow(clippy::too_many_arguments)]
pub async fn rotate_api_key(
    pool: &PgPool,
    old_id: Uuid,
    name: &str,
    new_prefix: &str,
    new_hash: &str,
    scopes: &[String],
    created_by: Uuid,
    new_expires_at: DateTime<Utc>,
    grace_until: DateTime<Utc>,
) -> Result<(Uuid, DateTime<Utc>)> {
    let mut tx = pool.begin().await?;
    let new_id: Uuid = sqlx::query_scalar(
        "INSERT INTO app.api_keys (name, key_prefix, key_hash, scopes, created_by, expires_at) \
         VALUES ($1, $2, $3, $4, $5, $6) RETURNING api_key_id",
    )
    .bind(name)
    .bind(new_prefix)
    .bind(new_hash)
    .bind(scopes)
    .bind(created_by)
    .bind(new_expires_at)
    .fetch_one(&mut *tx)
    .await?;
    let old_expires: DateTime<Utc> = sqlx::query_scalar(
        "UPDATE app.api_keys SET expires_at = LEAST(COALESCE(expires_at, $2), $2) \
         WHERE api_key_id = $1 RETURNING expires_at",
    )
    .bind(old_id)
    .bind(grace_until)
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok((new_id, old_expires))
}

pub async fn revoke_api_key(pool: &PgPool, api_key_id: Uuid) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE app.api_keys SET status = 'revoked', revoked_at = clock_timestamp() \
         WHERE api_key_id = $1 AND status = 'active'",
    )
    .bind(api_key_id)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn list_api_keys(pool: &PgPool) -> Result<Vec<ApiKeyRecord>> {
    let rows = sqlx::query(&format!(
        "SELECT {API_KEY_COLS} FROM app.api_keys ORDER BY created_at DESC, api_key_id DESC"
    ))
    .fetch_all(pool)
    .await?;
    Ok(rows.iter().map(api_key_from_row).collect())
}

#[derive(Debug, Clone)]
pub struct ApiKeyAuthRecord {
    pub api_key_id: Uuid,
    pub key_hash: String,
    pub scopes: Vec<String>,
    pub created_by: Option<Uuid>,
    pub status: String,
    pub expires_at: Option<DateTime<Utc>>,
}

type ApiKeyAuthRow = (
    Uuid,
    String,
    Vec<String>,
    Option<Uuid>,
    String,
    Option<DateTime<Utc>>,
);

pub async fn api_key_by_hash(pool: &PgPool, key_hash: &str) -> Result<Option<ApiKeyAuthRecord>> {
    let row: Option<ApiKeyAuthRow> = sqlx::query_as(
            "SELECT api_key_id, key_hash, scopes, created_by, status, expires_at \
             FROM app.api_keys WHERE key_hash = $1",
        )
        .bind(key_hash)
        .fetch_optional(pool)
        .await?;
    Ok(row.map(
        |(api_key_id, key_hash, scopes, created_by, status, expires_at)| ApiKeyAuthRecord {
            api_key_id,
            key_hash,
            scopes,
            created_by,
            status,
            expires_at,
        },
    ))
}

pub async fn touch_api_key_last_used(pool: &PgPool, api_key_id: Uuid) -> Result<()> {
    sqlx::query(
        "UPDATE app.api_keys SET last_used_at = clock_timestamp() \
         WHERE api_key_id = $1 \
           AND (last_used_at IS NULL OR last_used_at < clock_timestamp() - interval '60 seconds')",
    )
    .bind(api_key_id)
    .execute(pool)
    .await?;
    Ok(())
}
