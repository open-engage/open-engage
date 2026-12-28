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
        StorageError::Db(e) => EngineError::Storage(e.to_string()),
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
    let email = normalize_email(email)?;
    let role = Role::parse(role).ok_or_else(|| {
        EngineError::InvalidInput("role must be one of: owner, admin, member".to_string())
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
            actor_type: "system".to_string(),
            actor_id: Some("cli".to_string()),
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
    let new_role = Role::parse(role).ok_or_else(|| {
        EngineError::InvalidInput("role must be one of: owner, admin, member".to_string())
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
            actor_type: "system".to_string(),
            actor_id: Some("cli".to_string()),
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
    let mut tx = pool.begin().await?;
    let current = store::lock_user_with_role(&mut tx, user_id)
        .await
        .map_err(map_storage)?
        .ok_or_else(|| EngineError::NotFound("user_not_found".to_string()))?;
    if current.1.as_deref() == Some("owner") {
        let owners = store::owner_count(&mut tx).await.map_err(map_storage)?;
        if owners <= 1 {
            return Err(EngineError::Conflict("last_owner".to_string()));
        }
    }
    store::set_user_status(&mut tx, user_id, "disabled")
        .await
        .map_err(map_storage)?;
    let _ = crate::security::record_audit_conn(
        &mut tx,
        &secstore::NewAudit {
            event_type: "user.disabled".to_string(),
            actor_type: "system".to_string(),
            actor_id: Some("cli".to_string()),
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
            actor_id: Some(creator_id.to_string()),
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
            actor_id: Some(creator.to_string()),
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
                actor_id: key.created_by.map(|c| c.to_string()),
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
        let Some(db) = TestDb::fresh().await? else {
            return Ok(());
        };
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
        db.teardown().await;
        Ok(())
    }

    #[tokio::test]
    async fn api_key_lifecycle_and_scope_ceiling() -> BoxErr {
        let Some(db) = TestDb::fresh().await? else {
            return Ok(());
        };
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
        db.teardown().await;
        Ok(())
    }
}
