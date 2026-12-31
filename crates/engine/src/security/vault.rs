use chrono::Utc;
use serde_json::Value;
use sqlx::PgPool;

use open_engage_contracts::Config;
use open_engage_storage::security as store;

use super::*;

use super::crypto::{gcm_decrypt, gcm_encrypt};
// ---------------------------------------------------------------------------
// PII vault encrypt/decrypt/destroy (04 §4.5, §4.8)
// ---------------------------------------------------------------------------

pub(super) async fn ensure_kdl(kdl: &PgPool) -> Result<()> {
    store::ensure_kdl_tables(kdl)
        .await
        .map_err(SecurityError::from)
}

pub(super) fn sorted_json_bytes(v: &Value) -> Vec<u8> {
    // serde_json Map is BTree-backed by default (sorted keys), matching
    // the "deterministic key order, no whitespace" plaintext rule.
    serde_json::to_vec(v).unwrap_or_default()
}

/// Encrypt/merge PII fields for a user; returns the vault key_id.
/// Fails closed (503-class KdlUnavailable) when the ledger is unavailable.
pub async fn encrypt_pii_conn(
    conn: &mut sqlx::PgConnection,
    kdl: &PgPool,
    master_key: &[u8],
    user_id: &str,
    fields: &Value,
) -> Result<uuid::Uuid> {
    ensure_kdl(kdl).await?;
    let same_db = store::kdl_same_database(&mut *conn, kdl)
        .await
        .map_err(SecurityError::from)?;
    open_engage_storage::advisory::xact_lock(&mut *conn, &format!("identity.pii_vault:{user_id}"))
        .await
        .map_err(SecurityError::from)?;
    let existing = store::get_vault_conn(&mut *conn, user_id)
        .await
        .map_err(SecurityError::from)?;
    let wrap = wrap_key_id();
    if let Some(row) = existing {
        if row.destroyed_at.is_some() {
            return Err(SecurityError::Destroyed);
        }
        let secret = if same_db {
            store::kdl_load_secret_conn(&mut *conn, row.key_id).await
        } else {
            store::kdl_load_secret(kdl, row.key_id).await
        }
        .map_err(SecurityError::from)?
        .ok_or(SecurityError::KdlUnavailable)?;
        let kek = kek_for(master_key, &secret);
        let wrapped = row.wrapped_dek.clone().ok_or(SecurityError::Destroyed)?;
        let mut dek_arr = [0u8; 32];
        dek_arr
            .copy_from_slice(&kw_unwrap(&kek, &wrapped).map_err(|_| SecurityError::DecryptFailed)?);
        let aad = pii_aad(user_id, row.key_id, &row.wrap_key_id);
        let ct = row.ciphertext.clone().ok_or(SecurityError::Destroyed)?;
        let nonce = row.nonce.clone().ok_or(SecurityError::Destroyed)?;
        let tag = row.auth_tag.clone().ok_or(SecurityError::Destroyed)?;
        let plain = gcm_decrypt(&dek_arr, &aad, &ct, &nonce, &tag)?;
        let mut merged: Value =
            serde_json::from_slice(&plain).map_err(|_| SecurityError::DecryptFailed)?;
        if let (Value::Object(base), Value::Object(extra)) = (&mut merged, fields) {
            for (k, v) in extra {
                base.insert(k.clone(), v.clone());
            }
        }
        let aad = pii_aad(user_id, row.key_id, &row.wrap_key_id);
        let (new_ct, new_nonce, new_tag) =
            gcm_encrypt(&dek_arr, &aad, &sorted_json_bytes(&merged))?;
        store::update_vault(&mut *conn, user_id, &wrapped, &new_ct, &new_nonce, &new_tag)
            .await
            .map_err(SecurityError::from)?;
        let key_id = row.key_id;
        Ok(key_id)
    } else {
        let mut dek = [0u8; 32];
        dek.copy_from_slice(&rand_bytes(32));
        let secret = rand_bytes(32);
        let key_id = uuid::Uuid::now_v7();
        let kek = kek_for(master_key, &secret);
        let wrapped = kw_wrap(&kek, &dek)?;
        let aad = pii_aad(user_id, key_id, &wrap);
        let (ct, nonce, tag) = gcm_encrypt(&dek, &aad, &sorted_json_bytes(fields))?;
        store::insert_vault(
            &mut *conn, user_id, key_id, &wrap, &wrapped, &ct, &nonce, &tag,
        )
        .await
        .map_err(SecurityError::from)?;
        store::set_pii_ref(&mut *conn, user_id, key_id)
            .await
            .map_err(SecurityError::from)?;
        // Write the KDL secret only after the main-DB vault rows succeed.
        // Same-database deployments keep it inside the caller transaction so
        // rollback/savepoint aborts remove it with the vault row; a separate
        // KDL database remains a best-effort write after main rows succeed.
        if same_db {
            store::kdl_store_secret_conn(&mut *conn, key_id, user_id, &secret)
                .await
                .map_err(SecurityError::from)?;
        } else {
            store::kdl_store_secret(kdl, key_id, user_id, &secret)
                .await
                .map_err(SecurityError::from)?;
        }
        Ok(key_id)
    }
}

/// Encrypt/merge PII fields in a fresh transaction (pool convenience wrapper).
pub async fn encrypt_pii(
    pool: &PgPool,
    kdl: &PgPool,
    cfg: &Config,
    user_id: &str,
    fields: &Value,
) -> Result<uuid::Uuid> {
    let mut tx = pool.begin().await.map_err(SecurityError::from)?;
    match encrypt_pii_conn(&mut tx, kdl, &cfg.master_key, user_id, fields).await {
        Ok(k) => {
            tx.commit().await.map_err(SecurityError::from)?;
            Ok(k)
        }
        Err(e) => {
            let _ = tx.rollback().await;
            Err(e)
        }
    }
}

/// Decrypt a user's PII JSON. Refuses when the key_id is in the KDL
/// destruction ledger, the vault row is destroyed, or the secret is gone.
pub async fn decrypt_pii_conn(
    conn: &mut sqlx::PgConnection,
    kdl: &PgPool,
    master_key: &[u8],
    user_id: &str,
) -> Result<Value> {
    let row = store::get_vault_conn(&mut *conn, user_id)
        .await
        .map_err(SecurityError::from)?
        .ok_or(SecurityError::NotFound("profile_not_found".to_string()))?;
    if row.destroyed_at.is_some() {
        return Err(SecurityError::Destroyed);
    }
    if store::kdl_has_destruction(kdl, row.key_id)
        .await
        .map_err(SecurityError::from)?
    {
        return Err(SecurityError::Destroyed);
    }
    let secret = store::kdl_load_secret(kdl, row.key_id)
        .await
        .map_err(SecurityError::from)?
        .ok_or(SecurityError::Destroyed)?;
    let kek = kek_for(master_key, &secret);
    let wrapped = row.wrapped_dek.clone().ok_or(SecurityError::Destroyed)?;
    let dek = kw_unwrap(&kek, &wrapped)?;
    let aad = pii_aad(user_id, row.key_id, &row.wrap_key_id);
    let plain = gcm_decrypt(
        &dek,
        &aad,
        &row.ciphertext.clone().ok_or(SecurityError::Destroyed)?,
        &row.nonce.clone().ok_or(SecurityError::Destroyed)?,
        &row.auth_tag.clone().ok_or(SecurityError::Destroyed)?,
    )?;
    serde_json::from_slice(&plain).map_err(|_| SecurityError::DecryptFailed)
}

/// Decrypt a user's PII JSON via a pooled connection.
pub async fn decrypt_pii(
    pool: &PgPool,
    kdl: &PgPool,
    cfg: &Config,
    user_id: &str,
) -> Result<Value> {
    let mut conn = pool.acquire().await.map_err(SecurityError::from)?;
    decrypt_pii_conn(&mut conn, kdl, &cfg.master_key, user_id).await
}

pub struct DestroyOutcome {
    pub key_id: Option<uuid::Uuid>,
    pub key_secret_sha256: Option<String>,
}

/// Destroy one user's DEK: KDL secret destruction + ledger record first
/// (external), then null vault crypto material in the main DB. Idempotent.
pub async fn destroy_user_dek(
    pool: &PgPool,
    kdl: &PgPool,
    cfg: &Config,
    user_id: &str,
    request_id: Option<uuid::Uuid>,
) -> Result<DestroyOutcome> {
    ensure_kdl(kdl).await?;
    let row = store::get_vault(pool, user_id)
        .await
        .map_err(SecurityError::from)?;
    let Some(row) = row else {
        return Ok(DestroyOutcome {
            key_id: None,
            key_secret_sha256: None,
        });
    };
    if row.destroyed_at.is_some() {
        return Ok(DestroyOutcome {
            key_id: Some(row.key_id),
            key_secret_sha256: None,
        });
    }
    let sha = store::kdl_destroy_secret(kdl, row.key_id)
        .await
        .map_err(SecurityError::from)?;
    let record = store::DestructionRecord {
        user_id: user_id.to_string(),
        key_id: row.key_id,
        request_id,
        destroyed_at: Utc::now(),
        master_key_ref: wrap_key_id(),
        reason: "erasure".to_string(),
        key_secret_sha256: sha.clone(),
    };
    store::kdl_record_destruction(kdl, &record)
        .await
        .map_err(SecurityError::from)?;
    // Mirror into the main DB ledger (dev/same-DB case + replay source).
    if !std::ptr::eq(pool, kdl) {
        let _ = store::ensure_kdl_tables(pool).await;
        let _ = store::kdl_record_destruction(pool, &record).await;
    }
    let mut tx = pool.begin().await.map_err(SecurityError::from)?;
    let destroyed = store::destroy_vault_rows(
        &mut tx,
        &[user_id.to_string()],
        request_id.unwrap_or(row.key_id),
    )
    .await
    .map_err(SecurityError::from)?;
    tx.commit().await.map_err(SecurityError::from)?;
    let _ = destroyed;
    let _ = cfg;
    Ok(DestroyOutcome {
        key_id: Some(row.key_id),
        key_secret_sha256: sha,
    })
}

/// Restore replay (04 §4.8): null vault rows destroyed in the KDL ledger.
/// Returns the number of vault rows nulled.
pub async fn replay_ledger(main: &PgPool, kdl: &PgPool) -> Result<i64> {
    ensure_kdl(kdl).await?;
    let destructions = store::kdl_list_destructions(kdl)
        .await
        .map_err(SecurityError::from)?;
    let nulled = store::replay_destructions(main, &destructions)
        .await
        .map_err(SecurityError::from)?;
    for (key_id, _, _, _) in &destructions {
        let _ = store::kdl_mark_applied(kdl, *key_id).await;
    }
    Ok(nulled)
}
