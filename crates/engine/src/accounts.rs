//! Single-org operator account management (04 §2.1–2.3): users, roles and
//! API-key lifecycle. Used by the console CLI commands (`user:*`,
//! `api-key:*`); runtime auth lives in the app's `http/auth.rs`.

use chrono::{Duration, Utc};
use open_engage_domain::{Role, Scope};
use rand::Rng;
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use uuid::Uuid;

use open_engage_storage::accounts as store;
use open_engage_storage::security as secstore;
use open_engage_storage::StorageError;

use crate::{EngineError, Result};

/// Default API-key lifetime (days) when not requested; overridable via
/// `OPENENGAGE_API_KEY_DEFAULT_TTL_DAYS`.
pub const API_KEY_DEFAULT_TTL_DAYS: i64 = 90;
/// Hard maximum API-key lifetime (days).
pub const API_KEY_MAX_TTL_DAYS: i64 = 365;
/// Default rotation grace window (hours); maximum is 7 days.
pub const ROTATE_GRACE_DEFAULT_HOURS: i64 = 24;
pub const ROTATE_GRACE_MAX_HOURS: i64 = 24 * 7;

pub struct CreatedApiKey {
    pub api_key_id: Uuid,
    pub raw_key: String,
    pub key_prefix: String,
    pub expires_at: chrono::DateTime<Utc>,
}

fn map_storage(e: StorageError) -> EngineError {
    match e {
        StorageError::Conflict(m) => EngineError::Conflict(m),
        StorageError::NotFound(m) => EngineError::NotFound(m),
        StorageError::Invalid(m) => EngineError::InvalidInput(m),
        StorageError::Db(e) => EngineError::Database(e),
        StorageError::Runtime(e) => EngineError::Runtime(e),
    }
}

fn normalize_email(raw: &str) -> Result<String> {
    let email = raw.trim().to_lowercase();
    let valid = (3..=320).contains(&email.len())
        && !email.chars().any(char::is_whitespace)
        && match email.split_once('@') {
            Some((local, domain)) => {
                !local.is_empty()
                    && domain.contains('.')
                    && !domain.starts_with('.')
                    && !domain.ends_with('.')
                    && !domain.contains('@')
            }
            None => false,
        };
    if !valid {
        return Err(EngineError::InvalidInput(
            "invalid email address".to_string(),
        ));
    }
    Ok(email)
}

/// Create a console user with a role. Password must be at least 12 chars
/// (Argon2id PHC stored; never the plaintext).
pub async fn create_user(
    pool: &PgPool,
    email: &str,
    display_name: Option<&str>,
    password: &str,
    role: &str,
) -> Result<Uuid> {
    create_user_with_actor(
        pool,
        email,
        display_name,
        password,
        role,
        "system",
        Some("cli"),
    )
    .await
}

/// Owner-console variant of [`create_user`] that attributes the audit entry
/// to the signed-in operator (`user:<id>`).
pub async fn create_user_by(
    pool: &PgPool,
    email: &str,
    display_name: Option<&str>,
    password: &str,
    role: &str,
    actor: &str,
) -> Result<Uuid> {
    create_user_with_actor(
        pool,
        email,
        display_name,
        password,
        role,
        "user",
        Some(actor),
    )
    .await
}

async fn create_user_with_actor(
    pool: &PgPool,
    email: &str,
    display_name: Option<&str>,
    password: &str,
    role: &str,
    actor_type: &str,
    actor_id: Option<&str>,
) -> Result<Uuid> {
    let email = normalize_email(email)?;
    let role = Role::parse(role).ok_or_else(|| {
        EngineError::InvalidInput(
            "role must be one of: owner, admin, growth, analyst, member".to_string(),
        )
    })?;
    let display_name = display_name.map(str::trim).filter(|d| !d.is_empty());
    if display_name.is_some_and(|d| d.chars().count() > 200) {
        return Err(EngineError::InvalidInput(
            "display_name must be at most 200 characters".to_string(),
        ));
    }
    let phc = crate::security::hash_password(password)
        .map_err(|e| EngineError::InvalidInput(e.to_string()))?;
    let user_id = store::create_user(pool, &email, display_name, &phc, role.as_str())
        .await
        .map_err(map_storage)?;
    let _ = crate::security::record_audit(
        pool,
        secstore::NewAudit {
            event_type: "user.created".to_string(),
            actor_type: actor_type.to_string(),
            actor_id: actor_id.map(str::to_string),
            subject_type: Some("user".to_string()),
            subject_id: Some(user_id.to_string()),
            payload: serde_json::json!({"role": role.as_str()}),
        },
    )
    .await;
    Ok(user_id)
}

/// Change a user's role. Demoting the last owner is a conflict.
pub async fn set_role(pool: &PgPool, user_id: Uuid, role: &str) -> Result<()> {
    set_role_with_actor(pool, user_id, role, "system", Some("cli")).await
}

/// Owner-console variant of [`set_role`] attributed to the signed-in operator.
pub async fn set_role_by(pool: &PgPool, user_id: Uuid, role: &str, actor: &str) -> Result<()> {
    set_role_with_actor(pool, user_id, role, "user", Some(actor)).await
}

async fn set_role_with_actor(
    pool: &PgPool,
    user_id: Uuid,
    role: &str,
    actor_type: &str,
    actor_id: Option<&str>,
) -> Result<()> {
    let new_role = Role::parse(role).ok_or_else(|| {
        EngineError::InvalidInput(
            "role must be one of: owner, admin, growth, analyst, member".to_string(),
        )
    })?;
    let mut tx = pool.begin().await?;
    let current = store::lock_user_with_role(&mut tx, user_id)
        .await
        .map_err(map_storage)?
        .ok_or_else(|| EngineError::NotFound("user_not_found".to_string()))?;
    let previous = current.1.clone();
    if previous.as_deref() == Some("owner") && new_role != Role::Owner {
        let owners = store::owner_count(&mut tx).await.map_err(map_storage)?;
        if owners <= 1 {
            return Err(EngineError::Conflict("last_owner".to_string()));
        }
    }
    store::set_role(&mut tx, user_id, new_role.as_str())
        .await
        .map_err(map_storage)?;
    let _ = crate::security::record_audit_conn(
        &mut tx,
        &secstore::NewAudit {
            event_type: "user.role_changed".to_string(),
            actor_type: actor_type.to_string(),
            actor_id: actor_id.map(str::to_string),
            subject_type: Some("user".to_string()),
            subject_id: Some(user_id.to_string()),
            payload: serde_json::json!({"from": previous, "to": new_role.as_str()}),
        },
    )
    .await;
    tx.commit().await?;
    Ok(())
}

/// Disable a console user. Disabling the last owner is a conflict.
pub async fn disable_user(pool: &PgPool, user_id: Uuid) -> Result<()> {
    set_user_status_with_actor(
        pool,
        user_id,
        "disabled",
        "user.disabled",
        "system",
        Some("cli"),
    )
    .await
}

/// Owner-console variant of [`disable_user`] attributed to the operator.
pub async fn disable_user_by(pool: &PgPool, user_id: Uuid, actor: &str) -> Result<()> {
    set_user_status_with_actor(
        pool,
        user_id,
        "disabled",
        "user.disabled",
        "user",
        Some(actor),
    )
    .await
}

/// Re-enable a disabled console user (owner console lifecycle action).
pub async fn enable_user_by(pool: &PgPool, user_id: Uuid, actor: &str) -> Result<()> {
    set_user_status_with_actor(pool, user_id, "active", "user.enabled", "user", Some(actor)).await
}

async fn set_user_status_with_actor(
    pool: &PgPool,
    user_id: Uuid,
    status: &str,
    event_type: &str,
    actor_type: &str,
    actor_id: Option<&str>,
) -> Result<()> {
    let mut tx = pool.begin().await?;
    let current = store::lock_user_with_role(&mut tx, user_id)
        .await
        .map_err(map_storage)?
        .ok_or_else(|| EngineError::NotFound("user_not_found".to_string()))?;
    if status == "disabled" && current.1.as_deref() == Some("owner") {
        let owners = store::owner_count(&mut tx).await.map_err(map_storage)?;
        if owners <= 1 {
            return Err(EngineError::Conflict("last_owner".to_string()));
        }
    }
    if !store::set_user_status(&mut tx, user_id, status)
        .await
        .map_err(map_storage)?
    {
        return Err(EngineError::NotFound("user_not_found".to_string()));
    }
    let _ = crate::security::record_audit_conn(
        &mut tx,
        &secstore::NewAudit {
            event_type: event_type.to_string(),
            actor_type: actor_type.to_string(),
            actor_id: actor_id.map(str::to_string),
            subject_type: Some("user".to_string()),
            subject_id: Some(user_id.to_string()),
            payload: serde_json::json!({}),
        },
    )
    .await;
    tx.commit().await?;
    Ok(())
}

/// Default key lifetime in days (`OPENENGAGE_API_KEY_DEFAULT_TTL_DAYS`,
/// falling back to 90, never above the 365-day maximum).
pub fn default_key_ttl_days() -> i64 {
    std::env::var("OPENENGAGE_API_KEY_DEFAULT_TTL_DAYS")
        .ok()
        .and_then(|v| v.trim().parse::<i64>().ok())
        .filter(|n| (1..=API_KEY_MAX_TTL_DAYS).contains(n))
        .unwrap_or(API_KEY_DEFAULT_TTL_DAYS)
}

fn random_key_secret(len: usize) -> String {
    const ALPHABET: &[u8; 62] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    let mut rng = rand::thread_rng();
    (0..len)
        .map(|_| ALPHABET[rng.gen_range(0..ALPHABET.len())] as char)
        .collect()
}

fn mint_raw_key() -> String {
    format!("oe_live_{}", random_key_secret(35))
}

fn key_prefix(raw: &str) -> String {
    raw.chars().take(12).collect()
}

fn key_hash(raw: &str) -> String {
    hex::encode(Sha256::digest(raw.as_bytes()))
}

fn normalize_scopes(raw: &[String]) -> Result<Vec<Scope>> {
    if raw.is_empty() {
        return Err(EngineError::InvalidInput(
            "at least one scope is required".to_string(),
        ));
    }
    let mut out: Vec<Scope> = Vec::new();
    for s in raw {
        let scope = Scope::parse(s.trim())
            .ok_or_else(|| EngineError::InvalidInput(format!("unknown scope '{}'", s.trim())))?;
        if !out.contains(&scope) {
            out.push(scope);
        }
    }
    Ok(out)
}

/// Create an API key owned by `creator_id`. The requested scopes must fit
/// the creator's role ceiling; the returned raw key is shown once and never
/// stored (only its SHA-256 hash and 12-char prefix are persisted).
pub async fn create_api_key(
    pool: &PgPool,
    name: &str,
    scopes: &[String],
    creator_id: Uuid,
    ttl_days: Option<i64>,
) -> Result<CreatedApiKey> {
    create_api_key_with_actor(pool, name, scopes, creator_id, ttl_days, None).await
}

/// Owner-console variant of [`create_api_key`] attributed to the operator.
pub async fn create_api_key_by(
    pool: &PgPool,
    name: &str,
    scopes: &[String],
    creator_id: Uuid,
    ttl_days: Option<i64>,
    actor: &str,
) -> Result<CreatedApiKey> {
    create_api_key_with_actor(pool, name, scopes, creator_id, ttl_days, Some(actor)).await
}

async fn create_api_key_with_actor(
    pool: &PgPool,
    name: &str,
    scopes: &[String],
    creator_id: Uuid,
    ttl_days: Option<i64>,
    actor: Option<&str>,
) -> Result<CreatedApiKey> {
    let name = name.trim();
    if name.is_empty() || name.chars().count() > 200 {
        return Err(EngineError::InvalidInput(
            "name must be 1..200 characters".to_string(),
        ));
    }
    let creator = secstore::find_console_user(pool, creator_id)
        .await
        .map_err(map_storage)?
        .ok_or_else(|| EngineError::NotFound("creator_not_found".to_string()))?;
    if creator.status != "active" {
        return Err(EngineError::InvalidInput(
            "creator user is not active".to_string(),
        ));
    }
    let role = creator
        .role
        .as_deref()
        .and_then(Role::parse)
        .ok_or_else(|| EngineError::InvalidInput("creator has no role".to_string()))?;
    let scopes = normalize_scopes(scopes)?;
    for scope in &scopes {
        if !role.allows(*scope) {
            return Err(EngineError::InvalidInput(format!(
                "scope '{}' exceeds the creator role ceiling ({})",
                scope.as_str(),
                role.as_str()
            )));
        }
    }
    let ttl = match ttl_days {
        Some(d) if (1..=API_KEY_MAX_TTL_DAYS).contains(&d) => d,
        Some(_) => {
            return Err(EngineError::InvalidInput(format!(
                "expires-in must be 1..={API_KEY_MAX_TTL_DAYS} days"
            )));
        }
        None => default_key_ttl_days(),
    };
    let raw_key = mint_raw_key();
    let prefix = key_prefix(&raw_key);
    let hash = key_hash(&raw_key);
    let expires_at = Utc::now() + Duration::days(ttl);
    let scope_strings: Vec<String> = scopes.iter().map(|s| s.as_str().to_string()).collect();
    let api_key_id = store::insert_api_key(
        pool,
        name,
        &prefix,
        &hash,
        &scope_strings,
        creator_id,
        Some(expires_at),
    )
    .await
    .map_err(map_storage)?;
    let _ = crate::security::record_audit(
        pool,
        secstore::NewAudit {
            event_type: "api_key.created".to_string(),
            actor_type: "user".to_string(),
            actor_id: Some(
                actor
                    .map(str::to_string)
                    .unwrap_or_else(|| creator_id.to_string()),
            ),
            subject_type: Some("api_key".to_string()),
            subject_id: Some(api_key_id.to_string()),
            payload: serde_json::json!({
                "api_key_id": api_key_id.to_string(),
                "key_prefix": prefix,
                "scopes": scope_strings,
                "expires_at": expires_at,
            }),
        },
    )
    .await;
    Ok(CreatedApiKey {
        api_key_id,
        raw_key,
        key_prefix: prefix,
        expires_at,
    })
}

/// Rotate a key: mint a replacement with the same name/scopes/owner and cap
/// the old key's expiry at `min(old_expires_at, now + grace)`.
pub async fn rotate_api_key(
    pool: &PgPool,
    api_key_id: Uuid,
    grace_hours: Option<i64>,
) -> Result<CreatedApiKey> {
    rotate_api_key_with_actor(pool, api_key_id, grace_hours, None).await
}

/// Owner-console variant of [`rotate_api_key`] attributed to the operator.
pub async fn rotate_api_key_by(
    pool: &PgPool,
    api_key_id: Uuid,
    grace_hours: Option<i64>,
    actor: &str,
) -> Result<CreatedApiKey> {
    rotate_api_key_with_actor(pool, api_key_id, grace_hours, Some(actor)).await
}

async fn rotate_api_key_with_actor(
    pool: &PgPool,
    api_key_id: Uuid,
    grace_hours: Option<i64>,
    actor: Option<&str>,
) -> Result<CreatedApiKey> {
    let old = store::get_api_key(pool, api_key_id)
        .await
        .map_err(map_storage)?
        .ok_or_else(|| EngineError::NotFound("api_key_not_found".to_string()))?;
    if old.status != "active" {
        return Err(EngineError::Conflict("api_key_revoked".to_string()));
    }
    let creator = old
        .created_by
        .ok_or_else(|| EngineError::InvalidInput("api key has no creator user".to_string()))?;
    let grace = match grace_hours {
        Some(h) if (1..=ROTATE_GRACE_MAX_HOURS).contains(&h) => h,
        Some(_) => {
            return Err(EngineError::InvalidInput(format!(
                "grace must be 1..={ROTATE_GRACE_MAX_HOURS} hours"
            )));
        }
        None => ROTATE_GRACE_DEFAULT_HOURS,
    };
    let now = Utc::now();
    let raw_key = mint_raw_key();
    let prefix = key_prefix(&raw_key);
    let hash = key_hash(&raw_key);
    let new_expires_at = now + Duration::days(default_key_ttl_days());
    let grace_until = now + Duration::hours(grace);
    let (new_id, old_expires) = store::rotate_api_key(
        pool,
        api_key_id,
        &old.name,
        &prefix,
        &hash,
        &old.scopes,
        creator,
        new_expires_at,
        grace_until,
    )
    .await
    .map_err(map_storage)?;
    let _ = crate::security::record_audit(
        pool,
        secstore::NewAudit {
            event_type: "api_key.rotated".to_string(),
            actor_type: "user".to_string(),
            actor_id: Some(
                actor
                    .map(str::to_string)
                    .unwrap_or_else(|| creator.to_string()),
            ),
            subject_type: Some("api_key".to_string()),
            subject_id: Some(new_id.to_string()),
            payload: serde_json::json!({
                "api_key_id": new_id.to_string(),
                "rotated_from": api_key_id.to_string(),
                "key_prefix": prefix,
                "scopes": old.scopes,
                "expires_at": new_expires_at,
                "old_expires_at": old_expires,
            }),
        },
    )
    .await;
    Ok(CreatedApiKey {
        api_key_id: new_id,
        raw_key,
        key_prefix: prefix,
        expires_at: new_expires_at,
    })
}

/// Revoke a key immediately. Returns false when it was already revoked.
pub async fn revoke_api_key(pool: &PgPool, api_key_id: Uuid) -> Result<bool> {
    revoke_api_key_with_actor(pool, api_key_id, None).await
}

/// Owner-console variant of [`revoke_api_key`] attributed to the operator.
pub async fn revoke_api_key_by(pool: &PgPool, api_key_id: Uuid, actor: &str) -> Result<bool> {
    revoke_api_key_with_actor(pool, api_key_id, Some(actor)).await
}

async fn revoke_api_key_with_actor(
    pool: &PgPool,
    api_key_id: Uuid,
    actor: Option<&str>,
) -> Result<bool> {
    let key = store::get_api_key(pool, api_key_id)
        .await
        .map_err(map_storage)?
        .ok_or_else(|| EngineError::NotFound("api_key_not_found".to_string()))?;
    let changed = store::revoke_api_key(pool, api_key_id)
        .await
        .map_err(map_storage)?;
    if changed {
        let _ = crate::security::record_audit(
            pool,
            secstore::NewAudit {
                event_type: "api_key.revoked".to_string(),
                actor_type: "user".to_string(),
                actor_id: actor
                    .map(str::to_string)
                    .or_else(|| key.created_by.map(|c| c.to_string())),
                subject_type: Some("api_key".to_string()),
                subject_id: Some(api_key_id.to_string()),
                payload: serde_json::json!({
                    "api_key_id": api_key_id.to_string(),
                    "key_prefix": key.key_prefix,
                    "scopes": key.scopes,
                }),
            },
        )
        .await;
    }
    Ok(changed)
}

/// Plain list of keys for CLI display (no secrets exist at rest).
pub async fn list_api_keys(pool: &PgPool) -> Result<Vec<store::ApiKeyRecord>> {
    store::list_api_keys(pool).await.map_err(map_storage)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use open_engage_testkit::TestDb;

    type BoxErr = std::result::Result<(), Box<dyn std::error::Error>>;

    async fn owner(pool: &PgPool) -> Uuid {
        let id = create_user(
            pool,
            "Owner@Example.com",
            Some("Owner"),
            "correct horse battery",
            "owner",
        )
        .await
        .unwrap();
        id
    }

    #[tokio::test]
    async fn user_role_and_last_owner_guard() -> BoxErr {
        let db = TestDb::fresh().await?;
        let owner_id = owner(&db.pool).await;
        // Duplicate email is a conflict (case-insensitive normalisation).
        assert!(matches!(
            create_user(
                &db.pool,
                "owner@example.com",
                None,
                "another long password",
                "member"
            )
            .await,
            Err(EngineError::Conflict(_))
        ));
        let member_id = create_user(
            &db.pool,
            "member@example.com",
            None,
            "member password long",
            "member",
        )
        .await?;
        // Last owner cannot be demoted or disabled.
        assert!(matches!(
            set_role(&db.pool, owner_id, "admin").await,
            Err(EngineError::Conflict(c)) if c == "last_owner"
        ));
        assert!(matches!(
            disable_user(&db.pool, owner_id).await,
            Err(EngineError::Conflict(c)) if c == "last_owner"
        ));
        // Promote member → now two owners; demoting the first is allowed.
        set_role(&db.pool, member_id, "owner").await?;
        set_role(&db.pool, owner_id, "admin").await?;
        disable_user(&db.pool, owner_id).await?;
        // member is now the only owner: neither demote nor disable is allowed.
        assert!(matches!(
            set_role(&db.pool, member_id, "admin").await,
            Err(EngineError::Conflict(c)) if c == "last_owner"
        ));
        assert!(matches!(
            disable_user(&db.pool, member_id).await,
            Err(EngineError::Conflict(c)) if c == "last_owner"
        ));
        let audit = crate::security::verify_audit(&db.pool).await.unwrap();
        assert!(audit.ok);
        assert!(audit.checked >= 5);
        db.teardown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn api_key_lifecycle_and_scope_ceiling() -> BoxErr {
        let db = TestDb::fresh().await?;
        let owner_id = owner(&db.pool).await;
        // Member ceiling: admin scope is rejected; ingest+read allowed.
        let member_id = create_user(
            &db.pool,
            "m@example.com",
            None,
            "member password long",
            "member",
        )
        .await?;
        assert!(matches!(
            create_api_key(&db.pool, "bad", &["admin".into()], member_id, None).await,
            Err(EngineError::InvalidInput(_))
        ));
        assert!(matches!(
            create_api_key(&db.pool, "bad", &["superuser".into()], owner_id, None).await,
            Err(EngineError::InvalidInput(_))
        ));
        let member_key = create_api_key(
            &db.pool,
            "member-ingest",
            &["ingest:write".into(), "read".into()],
            member_id,
            None,
        )
        .await?;
        assert!(member_key.raw_key.starts_with("oe_live_"));
        assert_eq!(member_key.raw_key.len(), "oe_live_".len() + 35);
        assert_eq!(member_key.key_prefix, &member_key.raw_key[..12]);
        // Only the hash is stored.
        let stored: (String,) =
            sqlx::query_as("SELECT key_hash FROM app.api_keys WHERE api_key_id = $1")
                .bind(member_key.api_key_id)
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(stored.0, key_hash(&member_key.raw_key));
        assert!(!stored.0.contains(&member_key.raw_key));

        let owner_key = create_api_key(
            &db.pool,
            "ops",
            &["read".into(), "admin".into()],
            owner_id,
            Some(30),
        )
        .await?;
        // Rotate: new key same scopes/owner; old expiry capped at grace.
        let rotated = rotate_api_key(&db.pool, owner_key.api_key_id, Some(6)).await?;
        assert_ne!(rotated.api_key_id, owner_key.api_key_id);
        let old = store::get_api_key(&db.pool, owner_key.api_key_id)
            .await?
            .unwrap();
        let now = Utc::now();
        assert!(old.expires_at.unwrap() <= now + Duration::hours(7));
        let new = store::get_api_key(&db.pool, rotated.api_key_id)
            .await?
            .unwrap();
        assert_eq!(new.scopes, old.scopes);
        assert_eq!(new.created_by, old.created_by);
        // Revoke twice: first changes, second is a no-op.
        assert!(revoke_api_key(&db.pool, owner_key.api_key_id).await?);
        assert!(!revoke_api_key(&db.pool, owner_key.api_key_id).await?);
        assert!(matches!(
            rotate_api_key(&db.pool, owner_key.api_key_id, None).await,
            Err(EngineError::Conflict(c)) if c == "api_key_revoked"
        ));
        assert!(matches!(
            revoke_api_key(&db.pool, Uuid::now_v7()).await,
            Err(EngineError::NotFound(_))
        ));
        // Audit chain holds and records lifecycle events (never the secret).
        let audit = crate::security::verify_audit(&db.pool).await.unwrap();
        assert!(audit.ok);
        let (created, rotated_n, revoked, leaked): (i64, i64, i64, i64) = sqlx::query_as(
            "SELECT count(*) FILTER (WHERE event_type='api_key.created'), \
                    count(*) FILTER (WHERE event_type='api_key.rotated'), \
                    count(*) FILTER (WHERE event_type='api_key.revoked'), \
                    count(*) FILTER (WHERE payload::text LIKE '%' || $1 || '%') \
             FROM app.audit_log",
        )
        .bind(&member_key.raw_key)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!((created, rotated_n, revoked, leaked), (2, 1, 1, 0));
        assert_eq!(list_api_keys(&db.pool).await?.len(), 3);
        db.teardown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn console_actor_lifecycle_and_enable() -> BoxErr {
        let db = TestDb::fresh().await?;
        let owner_id = owner(&db.pool).await;
        let actor = format!("user:{owner_id}");
        let member_id = create_user_by(
            &db.pool,
            "ui-member@example.com",
            Some("UI Member"),
            "member password long",
            "member",
            &actor,
        )
        .await?;
        let created: (String, Option<String>, String) = sqlx::query_as(
            "SELECT actor_type, actor_id, payload::text FROM app.audit_log \
             WHERE event_type='user.created' AND subject_id=$1",
        )
        .bind(member_id.to_string())
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(created.0, "user");
        assert_eq!(created.1.as_deref(), Some(actor.as_str()));
        assert!(created.2.contains("member"));

        set_role_by(&db.pool, member_id, "admin", &actor).await?;
        let (_, role) = store::user_with_role(&db.pool, member_id).await?.unwrap();
        assert_eq!(role.as_deref(), Some("admin"));

        disable_user_by(&db.pool, member_id, &actor).await?;
        let disabled = secstore::find_console_user(&db.pool, member_id)
            .await?
            .unwrap();
        assert_eq!(disabled.status, "disabled");

        enable_user_by(&db.pool, member_id, &actor).await?;
        let enabled = secstore::find_console_user(&db.pool, member_id)
            .await?
            .unwrap();
        assert_eq!(enabled.status, "active");

        let events: Vec<(String, String, Option<String>)> = sqlx::query_as(
            "SELECT event_type, actor_type, actor_id FROM app.audit_log \
             WHERE subject_id=$1 ORDER BY seq",
        )
        .bind(member_id.to_string())
        .fetch_all(&db.pool)
        .await?;
        let names: Vec<&str> = events.iter().map(|(event, _, _)| event.as_str()).collect();
        assert!(names.contains(&"user.role_changed"));
        assert!(names.contains(&"user.disabled"));
        assert!(names.contains(&"user.enabled"));
        for (_, actor_type, actor_id) in &events {
            assert_eq!(actor_type, "user");
            assert_eq!(actor_id.as_deref(), Some(actor.as_str()));
        }
        assert!(crate::security::verify_audit(&db.pool).await?.ok);
        db.teardown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn console_actor_api_key_audit() -> BoxErr {
        let db = TestDb::fresh().await?;
        let owner_id = owner(&db.pool).await;
        let actor = format!("user:{owner_id}");
        let created = create_api_key_by(
            &db.pool,
            "ui-key",
            &["read".into(), "admin".into()],
            owner_id,
            Some(30),
            &actor,
        )
        .await?;
        let rotated = rotate_api_key_by(&db.pool, created.api_key_id, Some(2), &actor).await?;
        assert!(revoke_api_key_by(&db.pool, created.api_key_id, &actor).await?);
        assert_ne!(rotated.api_key_id, created.api_key_id);

        let rows: Vec<(String, String, Option<String>)> = sqlx::query_as(
            "SELECT event_type, actor_type, actor_id FROM app.audit_log \
             WHERE event_type IN ('api_key.created','api_key.rotated','api_key.revoked') \
             ORDER BY seq",
        )
        .fetch_all(&db.pool)
        .await?;
        assert_eq!(rows.len(), 3);
        for (_, actor_type, actor_id) in rows {
            assert_eq!(actor_type, "user");
            assert_eq!(actor_id.as_deref(), Some(actor.as_str()));
        }
        db.teardown().await?;
        Ok(())
    }
}
