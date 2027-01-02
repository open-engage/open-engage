//! Storage for Stitch workflow completion: invitations, role permissions,
//! identity providers, MFA, devices, in-app messages, engagement events,
//! channel limits and provider responses.

use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

use crate::{Result, StorageError};

#[derive(Debug, Clone)]
pub struct InvitationRow {
    pub invitation_id: Uuid,
    pub email: String,
    pub display_name: Option<String>,
    pub role: String,
    pub expires_at: DateTime<Utc>,
    pub accepted_at: Option<DateTime<Utc>>,
    pub revoked_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
}

pub fn token_hash(token: &str) -> String {
    hex::encode(Sha256::digest(token.as_bytes()))
}

pub async fn create_invitation(
    pool: &PgPool,
    email: &str,
    display_name: Option<&str>,
    role: &str,
    token_hash: &str,
    invited_by: Uuid,
    expires_at: DateTime<Utc>,
) -> Result<InvitationRow> {
    let row = sqlx::query(
        "INSERT INTO app.invitations (email, display_name, role, token_hash, invited_by, expires_at) \
         VALUES ($1, $2, $3, $4, $5, $6) \
         RETURNING invitation_id, email, display_name, role, expires_at, accepted_at, revoked_at, created_at",
    )
    .bind(email)
    .bind(display_name)
    .bind(role)
    .bind(token_hash)
    .bind(invited_by)
    .bind(expires_at)
    .fetch_one(pool)
    .await
    .map_err(map_conflict)?;
    use sqlx::Row;
    Ok(InvitationRow {
        invitation_id: row.get("invitation_id"),
        email: row.get("email"),
        display_name: row.get("display_name"),
        role: row.get("role"),
        expires_at: row.get("expires_at"),
        accepted_at: row.get("accepted_at"),
        revoked_at: row.get("revoked_at"),
        created_at: row.get("created_at"),
    })
}

fn map_conflict(e: sqlx::Error) -> StorageError {
    if let sqlx::Error::Database(db) = &e {
        if db.code().as_deref() == Some("23505") {
            return StorageError::Conflict("invitation_exists".to_string());
        }
    }
    StorageError::Db(e)
}

pub async fn list_invitations(pool: &PgPool) -> Result<Vec<InvitationRow>> {
    let rows = sqlx::query(
        "SELECT invitation_id, email, display_name, role, expires_at, accepted_at, revoked_at, created_at \
         FROM app.invitations ORDER BY created_at DESC LIMIT 100",
    )
    .fetch_all(pool)
    .await?;
    use sqlx::Row;
    Ok(rows
        .iter()
        .map(|row| InvitationRow {
            invitation_id: row.get("invitation_id"),
            email: row.get("email"),
            display_name: row.get("display_name"),
            role: row.get("role"),
            expires_at: row.get("expires_at"),
            accepted_at: row.get("accepted_at"),
            revoked_at: row.get("revoked_at"),
            created_at: row.get("created_at"),
        })
        .collect())
}

pub async fn find_invitation_by_token(
    pool: &PgPool,
    token_hash: &str,
) -> Result<Option<InvitationRow>> {
    let row = sqlx::query(
        "SELECT invitation_id, email, display_name, role, expires_at, accepted_at, revoked_at, created_at \
         FROM app.invitations WHERE token_hash = $1",
    )
    .bind(token_hash)
    .fetch_optional(pool)
    .await?;
    use sqlx::Row;
    Ok(row.map(|row| InvitationRow {
        invitation_id: row.get("invitation_id"),
        email: row.get("email"),
        display_name: row.get("display_name"),
        role: row.get("role"),
        expires_at: row.get("expires_at"),
        accepted_at: row.get("accepted_at"),
        revoked_at: row.get("revoked_at"),
        created_at: row.get("created_at"),
    }))
}

pub async fn mark_invitation_accepted(
    conn: &mut PgConnection,
    invitation_id: Uuid,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE app.invitations SET accepted_at = clock_timestamp() \
         WHERE invitation_id = $1 AND accepted_at IS NULL AND revoked_at IS NULL AND expires_at > clock_timestamp()",
    )
    .bind(invitation_id)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn revoke_invitation(pool: &PgPool, invitation_id: Uuid) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE app.invitations SET revoked_at = clock_timestamp() \
         WHERE invitation_id = $1 AND accepted_at IS NULL AND revoked_at IS NULL",
    )
    .bind(invitation_id)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

// ---------------------------------------------------------------------------
// Role permissions
// ---------------------------------------------------------------------------

const ROLE_PERMISSION_SELECT: &str = "role, can_read, can_author, can_import, can_dlq_retry, can_privacy_erase, can_admin, version, updated_at, updated_by";

pub async fn list_role_permissions(pool: &PgPool) -> Result<Vec<Value>> {
    let rows = sqlx::query(&format!(
        "SELECT {ROLE_PERMISSION_SELECT} FROM app.role_permissions ORDER BY role"
    ))
    .fetch_all(pool)
    .await?;
    use sqlx::Row;
    Ok(rows
        .iter()
        .map(|row| {
            json!({
                "role": row.get::<String, _>("role"),
                "can_read": row.get::<bool, _>("can_read"),
                "can_author": row.get::<bool, _>("can_author"),
                "can_import": row.get::<bool, _>("can_import"),
                "can_dlq_retry": row.get::<bool, _>("can_dlq_retry"),
                "can_privacy_erase": row.get::<bool, _>("can_privacy_erase"),
                "can_admin": row.get::<bool, _>("can_admin"),
                "version": row.get::<i32, _>("version"),
                "updated_at": row.get::<DateTime<Utc>, _>("updated_at"),
                "updated_by": row.get::<Option<String>, _>("updated_by"),
            })
        })
        .collect())
}

pub enum PermissionWrite {
    Updated(Value),
    Conflict(Value),
}

pub async fn update_role_permissions(
    pool: &PgPool,
    role: &str,
    caps: &Value,
    expected_version: i32,
    actor: &str,
) -> Result<PermissionWrite> {
    let mut tx = pool.begin().await?;
    let current = sqlx::query(&format!(
        "SELECT {ROLE_PERMISSION_SELECT} FROM app.role_permissions WHERE role = $1 FOR UPDATE"
    ))
    .bind(role)
    .fetch_optional(&mut *tx)
    .await?;
    use sqlx::Row;
    let Some(row) = current else {
        return Err(StorageError::NotFound(
            "role_permissions_not_found".to_string(),
        ));
    };
    let version: i32 = row.get("version");
    if version != expected_version {
        let value = json!({
            "role": role,
            "version": version,
            "updated_at": row.get::<DateTime<Utc>, _>("updated_at"),
            "updated_by": row.get::<Option<String>, _>("updated_by"),
            "can_read": row.get::<bool, _>("can_read"),
            "can_author": row.get::<bool, _>("can_author"),
            "can_import": row.get::<bool, _>("can_import"),
            "can_dlq_retry": row.get::<bool, _>("can_dlq_retry"),
            "can_privacy_erase": row.get::<bool, _>("can_privacy_erase"),
            "can_admin": row.get::<bool, _>("can_admin"),
        });
        return Ok(PermissionWrite::Conflict(value));
    }
    let flag = |key: &str| caps.get(key).and_then(Value::as_bool).unwrap_or(false);
    let updated = sqlx::query(&format!(
        "UPDATE app.role_permissions SET can_read = $2, can_author = $3, can_import = $4, \
         can_dlq_retry = $5, can_privacy_erase = $6, can_admin = $7, version = version + 1, \
         updated_at = clock_timestamp(), updated_by = $8 WHERE role = $1 \
         RETURNING {ROLE_PERMISSION_SELECT}"
    ))
    .bind(role)
    .bind(flag("can_read"))
    .bind(flag("can_author"))
    .bind(flag("can_import"))
    .bind(flag("can_dlq_retry"))
    .bind(flag("can_privacy_erase"))
    .bind(flag("can_admin"))
    .bind(actor)
    .fetch_one(&mut *tx)
    .await?;
    let value = json!({
        "role": role,
        "version": updated.get::<i32, _>("version"),
        "updated_at": updated.get::<DateTime<Utc>, _>("updated_at"),
        "updated_by": updated.get::<Option<String>, _>("updated_by"),
        "can_read": updated.get::<bool, _>("can_read"),
        "can_author": updated.get::<bool, _>("can_author"),
        "can_import": updated.get::<bool, _>("can_import"),
        "can_dlq_retry": updated.get::<bool, _>("can_dlq_retry"),
        "can_privacy_erase": updated.get::<bool, _>("can_privacy_erase"),
        "can_admin": updated.get::<bool, _>("can_admin"),
    });
    tx.commit().await?;
    Ok(PermissionWrite::Updated(value))
}

// ---------------------------------------------------------------------------
// Identity providers + MFA
// ---------------------------------------------------------------------------

pub async fn list_identity_providers(pool: &PgPool) -> Result<Vec<Value>> {
    let rows = sqlx::query(
        "SELECT provider_id, provider_type, name, issuer, client_id, scopes, role_mapping, status, updated_at \
         FROM app.identity_providers ORDER BY created_at",
    )
    .fetch_all(pool)
    .await?;
    use sqlx::Row;
    Ok(rows
        .iter()
        .map(|row| {
            json!({
                "provider_id": row.get::<Uuid, _>("provider_id").to_string(),
                "provider_type": row.get::<String, _>("provider_type"),
                "name": row.get::<String, _>("name"),
                "issuer": row.get::<String, _>("issuer"),
                "client_id": row.get::<String, _>("client_id"),
                "scopes": row.get::<Vec<String>, _>("scopes"),
                "role_mapping": row.get::<Value, _>("role_mapping"),
                "status": row.get::<String, _>("status"),
                "updated_at": row.get::<DateTime<Utc>, _>("updated_at"),
            })
        })
        .collect())
}

#[allow(clippy::too_many_arguments)]
pub async fn upsert_identity_provider(
    pool: &PgPool,
    provider_id: Option<Uuid>,
    name: &str,
    issuer: &str,
    client_id: &str,
    client_secret_ciphertext: Option<&[u8]>,
    client_secret_nonce: Option<&[u8]>,
    status: &str,
    role_mapping: &Value,
) -> Result<Value> {
    let row = if let Some(id) = provider_id {
        sqlx::query(
            "UPDATE app.identity_providers SET name = $2, issuer = $3, client_id = $4, \
             client_secret_ciphertext = COALESCE($5, client_secret_ciphertext), \
             client_secret_nonce = COALESCE($6, client_secret_nonce), status = $7, role_mapping = $8, \
             updated_at = clock_timestamp() WHERE provider_id = $1 RETURNING provider_id",
        )
        .bind(id)
        .bind(name)
        .bind(issuer)
        .bind(client_id)
        .bind(client_secret_ciphertext)
        .bind(client_secret_nonce)
        .bind(status)
        .bind(role_mapping)
        .fetch_optional(pool)
        .await?
    } else {
        sqlx::query(
            "INSERT INTO app.identity_providers (name, issuer, client_id, client_secret_ciphertext, \
             client_secret_nonce, status, role_mapping) VALUES ($1,$2,$3,$4,$5,$6,$7) RETURNING provider_id",
        )
        .bind(name)
        .bind(issuer)
        .bind(client_id)
        .bind(client_secret_ciphertext)
        .bind(client_secret_nonce)
        .bind(status)
        .bind(role_mapping)
        .fetch_optional(pool)
        .await?
    };
    use sqlx::Row;
    let Some(row) = row else {
        return Err(StorageError::NotFound(
            "identity_provider_not_found".to_string(),
        ));
    };
    Ok(json!({
        "provider_id": row.get::<Uuid, _>("provider_id").to_string(),
        "name": name, "issuer": issuer, "client_id": client_id, "status": status,
    }))
}

/// Server-side only: encrypted OIDC client secret for one provider.
/// Never included in dashboard projections.
pub async fn get_identity_provider_secret(
    pool: &PgPool,
    provider_id: Uuid,
) -> Result<Option<(String, Option<Vec<u8>>, Option<Vec<u8>>)>> {
    let row = sqlx::query(
        "SELECT client_id, client_secret_ciphertext, client_secret_nonce \
         FROM app.identity_providers WHERE provider_id = $1",
    )
    .bind(provider_id)
    .fetch_optional(pool)
    .await?;
    use sqlx::Row;
    Ok(row.as_ref().map(|row| {
        (
            row.try_get("client_id").unwrap_or_default(),
            row.try_get("client_secret_ciphertext").ok().flatten(),
            row.try_get("client_secret_nonce").ok().flatten(),
        )
    }))
}

pub async fn get_mfa(pool: &PgPool, user_id: Uuid) -> Result<Option<Value>> {
    let row = sqlx::query(
        "SELECT totp_secret, totp_enabled, recovery_codes_hashed, webauthn_credentials, \
         enrolled_at, last_verified_at FROM app.user_mfa WHERE user_id = $1",
    )
    .bind(user_id)
    .fetch_optional(pool)
    .await?;
    use sqlx::Row;
    Ok(row.map(|row| {
        json!({
            "totp_secret": row.get::<Option<String>, _>("totp_secret"),
            "totp_enabled": row.get::<bool, _>("totp_enabled"),
            "recovery_codes_hashed": row.get::<Vec<String>, _>("recovery_codes_hashed"),
            "webauthn_credentials": row.get::<Value, _>("webauthn_credentials"),
            "enrolled_at": row.get::<Option<DateTime<Utc>>, _>("enrolled_at"),
            "last_verified_at": row.get::<Option<DateTime<Utc>>, _>("last_verified_at"),
        })
    }))
}

pub async fn upsert_mfa(
    pool: &PgPool,
    user_id: Uuid,
    totp_secret: Option<&str>,
    totp_enabled: bool,
    recovery_codes_hashed: &[String],
    webauthn_credentials: &Value,
    verified: bool,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO app.user_mfa (user_id, totp_secret, totp_enabled, recovery_codes_hashed, \
         webauthn_credentials, enrolled_at, last_verified_at) \
         VALUES ($1, $2, $3, $4, $5, CASE WHEN $3 THEN clock_timestamp() ELSE NULL END, \
                 CASE WHEN $6 THEN clock_timestamp() ELSE NULL END) \
         ON CONFLICT (user_id) DO UPDATE SET \
           totp_secret = COALESCE(EXCLUDED.totp_secret, app.user_mfa.totp_secret), \
           totp_enabled = EXCLUDED.totp_enabled, \
           recovery_codes_hashed = EXCLUDED.recovery_codes_hashed, \
           webauthn_credentials = EXCLUDED.webauthn_credentials, \
           enrolled_at = COALESCE(app.user_mfa.enrolled_at, EXCLUDED.enrolled_at), \
           last_verified_at = COALESCE(EXCLUDED.last_verified_at, app.user_mfa.last_verified_at), \
           updated_at = clock_timestamp()",
    )
    .bind(user_id)
    .bind(totp_secret)
    .bind(totp_enabled)
    .bind(recovery_codes_hashed)
    .bind(webauthn_credentials)
    .bind(verified)
    .execute(pool)
    .await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Devices (X2)
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
pub async fn register_device(
    pool: &PgPool,
    user_id: &str,
    token_hash: &[u8],
    token_prefix: &str,
    platform: &str,
    provider: Option<&str>,
    locale: Option<&str>,
    token_ciphertext: Option<&[u8]>,
    token_nonce: Option<&[u8]>,
) -> Result<Uuid> {
    register_device_with_connection(
        pool,
        user_id,
        token_hash,
        token_prefix,
        platform,
        provider,
        None,
        locale,
        token_ciphertext,
        token_nonce,
    )
    .await
}

/// Register or refresh a device token with an optional push connection
/// preference. Passing `None` preserves an existing preference.
#[allow(clippy::too_many_arguments)]
pub async fn register_device_with_connection(
    pool: &PgPool,
    user_id: &str,
    token_hash: &[u8],
    token_prefix: &str,
    platform: &str,
    provider: Option<&str>,
    connection_id: Option<Uuid>,
    locale: Option<&str>,
    token_ciphertext: Option<&[u8]>,
    token_nonce: Option<&[u8]>,
) -> Result<Uuid> {
    let id: Uuid = sqlx::query_scalar(
        "INSERT INTO identity.devices (user_id, token_hash, token_prefix, platform, provider, connection_id, locale, token_ciphertext, token_nonce) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) \
         ON CONFLICT (user_id, token_hash) DO UPDATE SET \
           status = 'active', token_prefix = EXCLUDED.token_prefix, platform = EXCLUDED.platform, \
           provider = EXCLUDED.provider, \
           connection_id = COALESCE(EXCLUDED.connection_id, identity.devices.connection_id), \
           locale = EXCLUDED.locale, token_ciphertext = EXCLUDED.token_ciphertext, \
           token_nonce = EXCLUDED.token_nonce, last_seen_at = clock_timestamp(), \
           invalidated_at = NULL, invalidation_reason = NULL \
         RETURNING device_id",
    )
    .bind(user_id)
    .bind(token_hash)
    .bind(token_prefix)
    .bind(platform)
    .bind(provider)
    .bind(connection_id)
    .bind(locale)
    .bind(token_ciphertext)
    .bind(token_nonce)
    .fetch_one(pool)
    .await?;
    Ok(id)
}

/// Set or clear a device's push connection preference. Rejects connections
/// that are not a `push` channel connection.
pub async fn set_device_connection_preference(
    pool: &PgPool,
    user_id: Option<&str>,
    device_id: Uuid,
    connection_id: Option<Uuid>,
) -> Result<bool> {
    if let Some(connection_id) = connection_id {
        let channel: Option<String> = sqlx::query_scalar(
            "SELECT channel FROM delivery.channel_connections WHERE connection_id = $1",
        )
        .bind(connection_id)
        .fetch_optional(pool)
        .await?;
        match channel.as_deref() {
            None => {
                return Err(StorageError::NotFound(format!(
                    "channel connection {connection_id} not found"
                )));
            }
            Some("push") => {}
            Some(other) => {
                return Err(StorageError::Invalid(format!(
                    "device connection must be a push connection, got '{other}'"
                )));
            }
        }
    }
    let res = sqlx::query(
        "UPDATE identity.devices SET connection_id = $3 \
         WHERE device_id = $1 AND ($2::text IS NULL OR user_id = $2) AND status = 'active'",
    )
    .bind(device_id)
    .bind(user_id)
    .bind(connection_id)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn invalidate_device(
    pool: &PgPool,
    user_id: Option<&str>,
    device_id: Uuid,
    reason: &str,
) -> Result<bool> {
    let res = if let Some(user_id) = user_id {
        sqlx::query(
            "UPDATE identity.devices SET status = 'invalidated', invalidated_at = clock_timestamp(), \
             invalidation_reason = $3 WHERE device_id = $1 AND user_id = $2 AND status = 'active'",
        )
        .bind(device_id)
        .bind(user_id)
        .bind(reason)
        .execute(pool)
        .await?
    } else {
        sqlx::query(
            "UPDATE identity.devices SET status = 'invalidated', invalidated_at = clock_timestamp(), \
             invalidation_reason = $2 WHERE device_id = $1 AND status = 'active'",
        )
        .bind(device_id)
        .bind(reason)
        .execute(pool)
        .await?
    };
    Ok(res.rows_affected() > 0)
}

pub async fn invalidate_device_by_token(
    pool: &PgPool,
    user_id: &str,
    token_hash: &[u8],
    reason: &str,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE identity.devices SET status = 'invalidated', invalidated_at = clock_timestamp(), \
         invalidation_reason = $3 WHERE user_id = $1 AND token_hash = $2 AND status = 'active'",
    )
    .bind(user_id)
    .bind(token_hash)
    .bind(reason)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn count_active_devices(pool: &PgPool, user_id: &str) -> Result<i64> {
    let n: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM identity.devices WHERE user_id = $1 AND status = 'active'",
    )
    .bind(user_id)
    .fetch_one(pool)
    .await?;
    Ok(n)
}

#[derive(Debug, Clone)]
pub struct ActiveDevice {
    pub device_id: Uuid,
    pub platform: String,
    pub provider: String,
    pub connection_id: Option<Uuid>,
    pub locale: Option<String>,
    pub token_ciphertext: Option<Vec<u8>>,
    pub token_nonce: Option<Vec<u8>>,
}

pub async fn active_device_tokens(
    pool: &PgPool,
    user_id: &str,
) -> Result<
    Vec<(
        Uuid,
        String,
        String,
        Option<String>,
        Option<Vec<u8>>,
        Option<Vec<u8>>,
    )>,
> {
    Ok(active_devices(pool, user_id)
        .await?
        .into_iter()
        .map(|device| {
            (
                device.device_id,
                device.platform,
                device.provider,
                device.locale,
                device.token_ciphertext,
                device.token_nonce,
            )
        })
        .collect())
}

/// Active devices with provider key and optional connection preference for
/// connection-aware push dispatch.
pub async fn active_devices(pool: &PgPool, user_id: &str) -> Result<Vec<ActiveDevice>> {
    let rows = sqlx::query(
        "SELECT device_id, platform, COALESCE(provider,'fcm') AS provider, connection_id, \
                locale, token_ciphertext, token_nonce \
         FROM identity.devices WHERE user_id = $1 AND status = 'active' \
         ORDER BY last_seen_at DESC LIMIT 50",
    )
    .bind(user_id)
    .fetch_all(pool)
    .await?;
    use sqlx::Row;
    rows.iter()
        .map(|row| {
            Ok(ActiveDevice {
                device_id: row.try_get("device_id")?,
                platform: row.try_get("platform")?,
                provider: row.try_get("provider")?,
                connection_id: row.try_get("connection_id")?,
                locale: row.try_get("locale")?,
                token_ciphertext: row.try_get("token_ciphertext")?,
                token_nonce: row.try_get("token_nonce")?,
            })
        })
        .collect::<Result<Vec<_>>>()
}

// ---------------------------------------------------------------------------
// In-app messages (X2)
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
pub async fn insert_in_app_message(
    pool: &PgPool,
    message_id: &str,
    user_id: &str,
    template_id: Option<Uuid>,
    title: &str,
    body: Option<&str>,
    payload: &Value,
    locale: &str,
    journey_id: Option<Uuid>,
    run_id: Option<Uuid>,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO delivery.in_app_messages (message_id, user_id, template_id, journey_id, run_id, \
         title, body, payload, locale) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT (message_id) DO NOTHING",
    )
    .bind(message_id)
    .bind(user_id)
    .bind(template_id)
    .bind(journey_id)
    .bind(run_id)
    .bind(title)
    .bind(body)
    .bind(payload)
    .bind(locale)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn list_in_app_messages(pool: &PgPool, user_id: &str, limit: i64) -> Result<Vec<Value>> {
    let rows = sqlx::query(
        "SELECT message_id, title, body, payload, locale, status, delivered_at, read_at, expires_at \
         FROM delivery.in_app_messages WHERE user_id = $1 \
           AND (expires_at IS NULL OR expires_at > clock_timestamp()) \
         ORDER BY delivered_at DESC LIMIT $2",
    )
    .bind(user_id)
    .bind(limit.clamp(1, 100))
    .fetch_all(pool)
    .await?;
    use sqlx::Row;
    Ok(rows
        .iter()
        .map(|row| {
            json!({
                "message_id": row.get::<String, _>("message_id"),
                "title": row.get::<String, _>("title"),
                "body": row.get::<Option<String>, _>("body"),
                "payload": row.get::<Value, _>("payload"),
                "locale": row.get::<String, _>("locale"),
                "status": row.get::<String, _>("status"),
                "delivered_at": row.get::<DateTime<Utc>, _>("delivered_at"),
                "read_at": row.get::<Option<DateTime<Utc>>, _>("read_at"),
                "expires_at": row.get::<Option<DateTime<Utc>>, _>("expires_at"),
            })
        })
        .collect())
}

pub async fn mark_in_app_status(
    pool: &PgPool,
    user_id: &str,
    message_id: &str,
    status: &str,
) -> Result<bool> {
    if !matches!(status, "read" | "dismissed") {
        return Err(StorageError::Invalid("invalid in-app status".to_string()));
    }
    let res = sqlx::query(
        "UPDATE delivery.in_app_messages SET status = $3, \
         read_at = CASE WHEN $3 = 'read' THEN clock_timestamp() ELSE read_at END \
         WHERE message_id = $1 AND user_id = $2",
    )
    .bind(message_id)
    .bind(user_id)
    .bind(status)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

// ---------------------------------------------------------------------------
// Engagement events (X3)
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
pub async fn insert_engagement_event(
    pool: &PgPool,
    event_type: &str,
    message_id: Option<&str>,
    user_id: &str,
    channel: &str,
    occurred_at: DateTime<Utc>,
    dedupe_key: &str,
    metadata: &Value,
    retention_days: i64,
) -> Result<bool> {
    let res = sqlx::query(
        "INSERT INTO analytics.engagement_events (event_type, message_id, user_id, channel, \
         occurred_at, dedupe_key, metadata, expires_at) \
         VALUES ($1,$2,$3,$4,$5,$6,$7, $5 + make_interval(days => $8)) \
         ON CONFLICT (dedupe_key) DO NOTHING",
    )
    .bind(event_type)
    .bind(message_id)
    .bind(user_id)
    .bind(channel)
    .bind(occurred_at)
    .bind(dedupe_key)
    .bind(metadata)
    .bind(retention_days.max(1) as i32)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn record_engagement_timestamps(
    pool: &PgPool,
    message_id: &str,
    event_type: &str,
    occurred_at: DateTime<Utc>,
) -> Result<()> {
    sqlx::query(
        "UPDATE delivery.send_ledger SET \
           opened_at = CASE WHEN $2 IN ('opened','clicked','tapped') THEN COALESCE(opened_at, $3) ELSE opened_at END, \
           clicked_at = CASE WHEN $2 IN ('clicked','tapped') THEN COALESCE(clicked_at, $3) ELSE clicked_at END, \
           delivered_at = CASE WHEN $2 = 'delivered' THEN COALESCE(delivered_at, $3) ELSE delivered_at END, \
           updated_at = clock_timestamp() WHERE message_id = $1",
    )
    .bind(message_id)
    .bind(event_type)
    .bind(occurred_at)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn engagement_counts(pool: &PgPool, since: DateTime<Utc>) -> Result<Vec<Value>> {
    let rows = sqlx::query(
        "SELECT event_type, channel, count(*)::bigint AS total FROM analytics.engagement_events \
         WHERE occurred_at >= $1 GROUP BY event_type, channel ORDER BY event_type, channel",
    )
    .bind(since)
    .fetch_all(pool)
    .await?;
    use sqlx::Row;
    Ok(rows
        .iter()
        .map(|row| {
            json!({
                "event_type": row.get::<String, _>("event_type"),
                "channel": row.get::<String, _>("channel"),
                "total": row.get::<i64, _>("total"),
            })
        })
        .collect())
}

// ---------------------------------------------------------------------------
// Channel limits + provider responses
// ---------------------------------------------------------------------------

pub async fn list_channel_limits(pool: &PgPool) -> Result<Vec<Value>> {
    let rows = sqlx::query(
        "SELECT channel, rate_per_second, concurrency, version, updated_at, updated_by \
         FROM delivery.channel_limits ORDER BY channel",
    )
    .fetch_all(pool)
    .await?;
    use sqlx::Row;
    Ok(rows
        .iter()
        .map(|row| {
            json!({
                "channel": row.get::<String, _>("channel"),
                "rate_per_second": row.get::<i32, _>("rate_per_second"),
                "concurrency": row.get::<i32, _>("concurrency"),
                "version": row.get::<i32, _>("version"),
                "updated_at": row.get::<DateTime<Utc>, _>("updated_at"),
                "updated_by": row.get::<Option<String>, _>("updated_by"),
            })
        })
        .collect())
}

pub enum ChannelLimitWrite {
    Updated(Value),
    Conflict(Value),
}

pub async fn update_channel_limit(
    pool: &PgPool,
    channel: &str,
    rate_per_second: i32,
    concurrency: i32,
    expected_version: i32,
    actor: &str,
) -> Result<ChannelLimitWrite> {
    let mut tx = pool.begin().await?;
    let current = sqlx::query(
        "SELECT channel, rate_per_second, concurrency, version, updated_at, updated_by \
         FROM delivery.channel_limits WHERE channel = $1 FOR UPDATE",
    )
    .bind(channel)
    .fetch_optional(&mut *tx)
    .await?;
    use sqlx::Row;
    let Some(row) = current else {
        return Err(StorageError::NotFound("channel_not_found".to_string()));
    };
    let version: i32 = row.get("version");
    if version != expected_version {
        return Ok(ChannelLimitWrite::Conflict(json!({
            "channel": channel,
            "rate_per_second": row.get::<i32, _>("rate_per_second"),
            "concurrency": row.get::<i32, _>("concurrency"),
            "version": version,
        })));
    }
    let updated = sqlx::query(
        "UPDATE delivery.channel_limits SET rate_per_second = $2, concurrency = $3, \
         version = version + 1, updated_at = clock_timestamp(), updated_by = $4 \
         WHERE channel = $1 RETURNING channel, rate_per_second, concurrency, version, updated_at, updated_by",
    )
    .bind(channel)
    .bind(rate_per_second)
    .bind(concurrency)
    .bind(actor)
    .fetch_one(&mut *tx)
    .await?;
    let value = json!({
        "channel": updated.get::<String, _>("channel"),
        "rate_per_second": updated.get::<i32, _>("rate_per_second"),
        "concurrency": updated.get::<i32, _>("concurrency"),
        "version": updated.get::<i32, _>("version"),
        "updated_at": updated.get::<DateTime<Utc>, _>("updated_at"),
        "updated_by": updated.get::<Option<String>, _>("updated_by"),
    });
    tx.commit().await?;
    Ok(ChannelLimitWrite::Updated(value))
}

pub async fn get_channel_limit(pool: &PgPool, channel: &str) -> Result<Option<(i32, i32)>> {
    let row: Option<(i32, i32)> = sqlx::query_as(
        "SELECT rate_per_second, concurrency FROM delivery.channel_limits WHERE channel = $1",
    )
    .bind(channel)
    .fetch_optional(pool)
    .await?;
    Ok(row)
}
