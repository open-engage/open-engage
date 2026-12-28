//! CARD-010 security plane: audit hash chain, PII vault (per-user DEK,
//! AES-256-GCM envelope, RFC 3394 AES-KW wrap under a master+key_secret
//! derived KEK per 04 §4.2), key-destruction ledger (KDL DB outside the
//! backup set), erasure saga, DSAR export, retention purge, console
//! session helpers. SQL lives in `crates/storage/src/security.rs`.

use chrono::{Duration, Utc};
use rand::RngCore;
use serde_json::{json, Value};
use sqlx::PgPool;
use subtle::ConstantTimeEq;

use crate::crypto::{b64url_nopad, hmac_sha256_parts};

use open_engage_contracts::Config;
use open_engage_storage::security as store;

pub type Result<T> = std::result::Result<T, SecurityError>;

#[derive(Debug, thiserror::Error)]
pub enum SecurityError {
    #[error("invalid input: {0}")]
    InvalidInput(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("conflict: {0}")]
    Conflict(String),
    #[error("user erased")]
    Erased,
    #[error("pii key destroyed")]
    Destroyed,
    #[error("pii decrypt failed")]
    DecryptFailed,
    #[error("key ledger unavailable")]
    KdlUnavailable,
    #[error("crypto: {0}")]
    Crypto(String),
    #[error("storage: {0}")]
    Storage(String),
}

impl From<sqlx::Error> for SecurityError {
    fn from(e: sqlx::Error) -> Self {
        SecurityError::Storage(e.to_string())
    }
}

impl From<open_engage_storage::StorageError> for SecurityError {
    fn from(e: open_engage_storage::StorageError) -> Self {
        match e {
            open_engage_storage::StorageError::Conflict(m) => SecurityError::Conflict(m),
            other => SecurityError::Storage(other.to_string()),
        }
    }
}

const WRAP_KEY_FALLBACK: &str = "env:v1";

/// Active wrap key id (spec-local: env `OPENENGAGE_MASTER_KEY_ID`).
pub fn wrap_key_id() -> String {
    std::env::var("OPENENGAGE_MASTER_KEY_ID")
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| WRAP_KEY_FALLBACK.to_string())
}

fn rand_bytes(n: usize) -> Vec<u8> {
    let mut buf = vec![0u8; n];
    rand::thread_rng().fill_bytes(&mut buf);
    buf
}

// ---------------------------------------------------------------------------
// HKDF-SHA-256 (RFC 5869, single 32-byte block) + HMAC helpers
// ---------------------------------------------------------------------------

pub fn hkdf_sha256(ikm: &[u8], salt: Option<&[u8]>, info: &[u8]) -> [u8; 32] {
    let zero_salt = [0u8; 32];
    let salt = salt.unwrap_or(&zero_salt);
    let prk = hmac_sha256(salt, ikm);
    let mut msg = info.to_vec();
    msg.push(0x01);
    hmac_sha256(&prk, &msg)
}

/// 32-byte HMAC-SHA-256 convenience wrapper (HKDF, session signing).
fn hmac_sha256(key: &[u8], msg: &[u8]) -> [u8; 32] {
    let mac = crate::crypto::hmac_sha256(key, msg);
    let mut arr = [0u8; 32];
    arr.copy_from_slice(&mac[..32.min(mac.len())]);
    arr
}

/// KEK per 04 §4.2: HKDF(master, salt=key_secret, "openengage:v1:pii-wrap").
pub fn kek_for(master_key: &[u8], key_secret: &[u8]) -> [u8; 32] {
    hkdf_sha256(master_key, Some(key_secret), b"openengage:v1:pii-wrap")
}

// ---------------------------------------------------------------------------
// AES-256-KW (RFC 3394) on the `aes` block cipher re-exported by aes-gcm.
// wrapped_dek = 40 bytes (8-byte IV A6A6... || 4 blocks) per 04 §4.2.
// ---------------------------------------------------------------------------

use aes_gcm::aes::cipher::{BlockDecrypt, BlockEncrypt, KeyInit};
use aes_gcm::aes::Aes256;

type Block = aes_gcm::aes::cipher::generic_array::GenericArray<
    u8,
    aes_gcm::aes::cipher::generic_array::typenum::U16,
>;

fn aes256_encrypt_block(key: &[u8; 32], block: &mut [u8; 16]) -> Result<()> {
    let cipher = Aes256::new_from_slice(key)
        .map_err(|_| SecurityError::Crypto("invalid kek length".to_string()))?;
    let mut b = Block::clone_from_slice(block);
    cipher.encrypt_block(&mut b);
    block.copy_from_slice(&b);
    Ok(())
}

fn aes256_decrypt_block(key: &[u8; 32], block: &mut [u8; 16]) -> Result<()> {
    let cipher = Aes256::new_from_slice(key)
        .map_err(|_| SecurityError::Crypto("invalid kek length".to_string()))?;
    let mut b = Block::clone_from_slice(block);
    cipher.decrypt_block(&mut b);
    block.copy_from_slice(&b);
    Ok(())
}

const KW_IV: u64 = 0xA6A6_A6A6_A6A6_A6A6;

/// RFC 3394 wrap of a 32-byte key under a 32-byte KEK -> 40 bytes.
pub fn kw_wrap(kek: &[u8; 32], plaintext: &[u8; 32]) -> Result<Vec<u8>> {
    let mut a: u64 = KW_IV;
    let mut r: [[u8; 8]; 4] = [[0u8; 8]; 4];
    for i in 0..4 {
        r[i].copy_from_slice(&plaintext[i * 8..(i + 1) * 8]);
    }
    for j in 0..6u64 {
        for i in 0..4u64 {
            let idx = (i as usize) % 4;
            let mut block = [0u8; 16];
            block[..8].copy_from_slice(&a.to_be_bytes());
            block[8..].copy_from_slice(&r[idx]);
            aes256_encrypt_block(kek, &mut block)?;
            let t = 4 * j + i + 1;
            let mut msb = [0u8; 8];
            msb.copy_from_slice(&block[..8]);
            a = u64::from_be_bytes(msb) ^ t;
            r[idx].copy_from_slice(&block[8..]);
        }
    }
    let mut out = Vec::with_capacity(40);
    out.extend_from_slice(&a.to_be_bytes());
    for chunk in r.iter() {
        out.extend_from_slice(chunk);
    }
    Ok(out)
}

/// RFC 3394 unwrap; integrity failure -> DecryptFailed (never partial key).
pub fn kw_unwrap(kek: &[u8; 32], wrapped: &[u8]) -> Result<[u8; 32]> {
    if wrapped.len() != 40 {
        return Err(SecurityError::Crypto("wrapped_dek length".to_string()));
    }
    let mut a_bytes = [0u8; 8];
    a_bytes.copy_from_slice(&wrapped[..8]);
    let mut a = u64::from_be_bytes(a_bytes);
    let mut r: [[u8; 8]; 4] = [[0u8; 8]; 4];
    for i in 0..4 {
        r[i].copy_from_slice(&wrapped[8 + i * 8..16 + i * 8]);
    }
    for j in (0..6u64).rev() {
        for i in (0..4u64).rev() {
            let idx = i as usize;
            let t = 4 * j + i + 1;
            let mut block = [0u8; 16];
            block[..8].copy_from_slice(&(a ^ t).to_be_bytes());
            block[8..].copy_from_slice(&r[idx]);
            aes256_decrypt_block(kek, &mut block)?;
            let mut msb = [0u8; 8];
            msb.copy_from_slice(&block[..8]);
            a = u64::from_be_bytes(msb);
            r[idx].copy_from_slice(&block[8..]);
        }
    }
    if a != KW_IV {
        return Err(SecurityError::DecryptFailed);
    }
    let mut out = [0u8; 32];
    for i in 0..4 {
        out[i * 8..(i + 1) * 8].copy_from_slice(&r[i]);
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// AES-256-GCM envelope (04 §4.3). AAD exact:
//   oe:pii:v1|user=<user_id>|key=<key_id>|wrap=<wrap_key_id>
// ---------------------------------------------------------------------------

use aes_gcm::aead::{Aead, Payload};

pub fn pii_aad(user_id: &str, key_id: uuid::Uuid, wrap: &str) -> String {
    format!("oe:pii:v1|user={user_id}|key={key_id}|wrap={wrap}")
}

fn gcm_encrypt(dek: &[u8; 32], aad: &str, plaintext: &[u8]) -> Result<(Vec<u8>, Vec<u8>, Vec<u8>)> {
    use aes_gcm::Aes256Gcm;
    let cipher = Aes256Gcm::new_from_slice(dek)
        .map_err(|_| SecurityError::Crypto("invalid dek length".to_string()))?;
    let nonce = rand_bytes(12);
    let nonce_arr: [u8; 12] = nonce
        .clone()
        .try_into()
        .map_err(|_| SecurityError::Crypto("nonce length".to_string()))?;
    let ct_tag = cipher
        .encrypt(
            aes_gcm::Nonce::from_slice(&nonce_arr),
            Payload {
                msg: plaintext,
                aad: aad.as_bytes(),
            },
        )
        .map_err(|_| SecurityError::Crypto("gcm encrypt failed".to_string()))?;
    if ct_tag.len() < 16 {
        return Err(SecurityError::Crypto("gcm tag missing".to_string()));
    }
    let (ct, tag) = ct_tag.split_at(ct_tag.len() - 16);
    Ok((ct.to_vec(), nonce_arr.to_vec(), tag.to_vec()))
}

fn gcm_decrypt(
    dek: &[u8; 32],
    aad: &str,
    ciphertext: &[u8],
    nonce: &[u8],
    auth_tag: &[u8],
) -> Result<Vec<u8>> {
    use aes_gcm::Aes256Gcm;
    if nonce.len() != 12 || auth_tag.len() != 16 {
        return Err(SecurityError::DecryptFailed);
    }
    let cipher = Aes256Gcm::new_from_slice(dek)
        .map_err(|_| SecurityError::Crypto("invalid dek length".to_string()))?;
    let mut ct_tag = ciphertext.to_vec();
    ct_tag.extend_from_slice(auth_tag);
    cipher
        .decrypt(
            aes_gcm::Nonce::from_slice(nonce),
            Payload {
                msg: &ct_tag,
                aad: aad.as_bytes(),
            },
        )
        .map_err(|_| SecurityError::DecryptFailed)
}

// ---------------------------------------------------------------------------
// Identifier hashing (04 §4.6): HMAC-SHA-256(PII_HASH_KEY, "kind|normalized")
// ---------------------------------------------------------------------------

pub fn normalize_email(raw: &str) -> String {
    raw.trim().to_lowercase()
}

pub fn normalize_phone(raw: &str) -> String {
    raw.chars()
        .filter(|c| !matches!(c, ' ' | '-' | '(' | ')' | '.'))
        .collect()
}

fn identifier_digest(hash_key: &[u8], kind: &str, normalized: &str) -> Vec<u8> {
    hmac_sha256_parts(hash_key, &[format!("{kind}|{normalized}").as_bytes()])
}

pub fn email_digest(cfg: &Config, raw_email: &str) -> Vec<u8> {
    identifier_digest(&cfg.pii_hash_key, "email", &normalize_email(raw_email))
}

pub fn phone_digest(cfg: &Config, raw_phone: &str) -> Vec<u8> {
    identifier_digest(&cfg.pii_hash_key, "phone", &normalize_phone(raw_phone))
}

/// Webhook suppression digest from the opaque user id (04 §5.2 block_sends).
pub fn webhook_digest(cfg: &Config, user_id: &str) -> Vec<u8> {
    identifier_digest(&cfg.pii_hash_key, "webhook", user_id)
}

// ---------------------------------------------------------------------------
// Masking (04 §4.7)
// ---------------------------------------------------------------------------

pub fn mask_email(email: &str) -> String {
    match email.split_once('@') {
        Some((local, domain)) => {
            let first: String = local.chars().take(1).collect();
            if first.is_empty() {
                format!("***@{domain}")
            } else {
                format!("{first}***@{domain}")
            }
        }
        None => "***".to_string(),
    }
}

pub fn mask_phone(phone: &str) -> String {
    let trimmed = phone.trim();
    if trimmed.chars().count() <= 5 {
        return "***".to_string();
    }
    let head: String = trimmed.chars().take(3).collect();
    let tail: String = trimmed
        .chars()
        .rev()
        .take(2)
        .collect::<String>()
        .chars()
        .rev()
        .collect();
    format!("{head}******{tail}")
}

pub fn mask_name(name: &str) -> String {
    let first: String = name.chars().take(1).collect();
    if first.is_empty() {
        "***".to_string()
    } else {
        format!("{first}***")
    }
}

// ---------------------------------------------------------------------------
// PII vault encrypt/decrypt/destroy (04 §4.5, §4.8)
// ---------------------------------------------------------------------------

async fn ensure_kdl(kdl: &PgPool) -> Result<()> {
    store::ensure_kdl_tables(kdl)
        .await
        .map_err(SecurityError::from)
}

fn sorted_json_bytes(v: &Value) -> Vec<u8> {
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
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('identity.pii_vault:' || $1, 0))")
        .bind(user_id)
        .execute(&mut *conn)
        .await?;
    let existing = store::get_vault_conn(&mut *conn, user_id)
        .await
        .map_err(SecurityError::from)?;
    let wrap = wrap_key_id();
    if let Some(row) = existing {
        if row.destroyed_at.is_some() {
            return Err(SecurityError::Destroyed);
        }
        let secret = store::kdl_load_secret(kdl, row.key_id)
            .await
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
        store::kdl_store_secret(kdl, key_id, user_id, &secret)
            .await
            .map_err(SecurityError::from)?;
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

// ---------------------------------------------------------------------------
// Console passwords + signed session cookie (04 §2.2)
// ---------------------------------------------------------------------------

pub fn hash_password(password: &str) -> Result<String> {
    use argon2::password_hash::{PasswordHasher, SaltString};
    use argon2::{Algorithm, Argon2, Params, Version};
    if password.chars().count() < 12 {
        return Err(SecurityError::InvalidInput(
            "password must be at least 12 characters".to_string(),
        ));
    }
    let params = Params::new(65536, 3, 2, Some(32))
        .map_err(|_| SecurityError::Crypto("argon2 params".to_string()))?;
    let argon2 = Argon2::new(Algorithm::Argon2id, Version::V0x13, params);
    let salt = SaltString::generate(&mut argon2::password_hash::rand_core::OsRng);
    let hash = argon2
        .hash_password(password.as_bytes(), &salt)
        .map_err(|_| SecurityError::Crypto("argon2 hash failed".to_string()))?;
    Ok(hash.to_string())
}

pub fn verify_password(password: &str, phc: &str) -> bool {
    use argon2::password_hash::{PasswordHash, PasswordVerifier};
    use argon2::{Algorithm, Argon2, Params, Version};
    let params = match Params::new(65536, 3, 2, Some(32)) {
        Ok(p) => p,
        Err(_) => return false,
    };
    let argon2 = Argon2::new(Algorithm::Argon2id, Version::V0x13, params);
    match PasswordHash::new(phc) {
        Ok(parsed) => argon2.verify_password(password.as_bytes(), &parsed).is_ok(),
        Err(_) => false,
    }
}

pub struct Session {
    pub user_id: uuid::Uuid,
    pub iat: i64,
    pub exp: i64,
    pub csrf: String,
}

fn session_key(master_key: &[u8]) -> [u8; 32] {
    hkdf_sha256(master_key, None, b"openengage:v1:session")
}

/// Sign a console session cookie; returns (cookie value, csrf token).
pub fn sign_session(cfg: &Config, user_id: uuid::Uuid) -> (String, String) {
    let csrf = b64url_nopad(&rand_bytes(16));
    let now = Utc::now().timestamp();
    let payload = json!({
        "sub": user_id.to_string(),
        "iat": now,
        "exp": now + 12 * 3600,
        "csrf": csrf.clone(),
    });
    let payload_b64 = b64url_nopad(payload.to_string().as_bytes());
    let sig = b64url_nopad(&hmac_sha256_parts(
        &session_key(&cfg.master_key),
        &[payload_b64.as_bytes()],
    ));
    (format!("{payload_b64}.{sig}"), csrf)
}

/// Verify a console session cookie (signature + expiry). Role/status are
/// re-checked by the caller per request (04 §2.2).
pub fn verify_session(cfg: &Config, cookie: &str) -> Option<Session> {
    let (payload_b64, sig_b64) = cookie.split_once('.')?;
    let expected = b64url_nopad(&hmac_sha256_parts(
        &session_key(&cfg.master_key),
        &[payload_b64.as_bytes()],
    ));
    let eq: bool = expected.as_bytes().ct_eq(sig_b64.as_bytes()).into();
    if !eq {
        return None;
    }
    use base64::Engine;
    let raw = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload_b64)
        .ok()?;
    let v: Value = serde_json::from_slice(&raw).ok()?;
    let exp = v.get("exp")?.as_i64()?;
    if exp <= Utc::now().timestamp() {
        return None;
    }
    Some(Session {
        user_id: uuid::Uuid::parse_str(v.get("sub")?.as_str()?).ok()?,
        iat: v.get("iat").and_then(Value::as_i64).unwrap_or(0),
        exp,
        csrf: v.get("csrf")?.as_str()?.to_string(),
    })
}

// ---------------------------------------------------------------------------
// Erasure saga (04 §5.2)
// ---------------------------------------------------------------------------

pub struct TickReport {
    pub erasure_step: Option<String>,
    pub dsar_export_processed: bool,
    pub retention_ran: bool,
}

fn valid_erasure_reason(reason: &str) -> bool {
    matches!(reason, "user_request" | "legal" | "admin")
}

/// Create an erasure request (+ 9 steps + audit) in one transaction.
pub async fn create_erasure(
    pool: &PgPool,
    caller: &str,
    user_id: &str,
    reason: &str,
) -> Result<(store::DeletionRequestRow, Vec<store::StepRow>)> {
    if !valid_erasure_reason(reason) {
        return Err(SecurityError::InvalidInput(
            "reason must be one of user_request|legal|admin".to_string(),
        ));
    }
    let status = store::profile_status(pool, user_id)
        .await
        .map_err(SecurityError::from)?;
    match status.as_deref() {
        Some("erased") => return Err(SecurityError::Erased),
        Some(_) => {}
        None => {
            if store::erasure_completed_exists(pool, user_id)
                .await
                .map_err(SecurityError::from)?
            {
                return Err(SecurityError::Erased);
            }
            return Err(SecurityError::NotFound("profile_not_found".to_string()));
        }
    }
    let mut related: Vec<String> = vec![user_id.to_string()];
    for neighbor in store::merge_neighbors(pool, user_id)
        .await
        .map_err(SecurityError::from)?
    {
        if !related.contains(&neighbor) {
            related.push(neighbor);
        }
    }
    let mut tx = pool.begin().await.map_err(SecurityError::from)?;
    let request_id = store::insert_request(&mut tx, user_id, &related, reason, caller)
        .await
        .map_err(SecurityError::from)?;
    store::append_audit(
        &mut tx,
        &store::NewAudit {
            event_type: "erasure.requested".to_string(),
            actor_type: if caller.starts_with("api_key:") {
                "api_key".to_string()
            } else if caller.starts_with("user:") {
                "user".to_string()
            } else {
                "system".to_string()
            },
            actor_id: Some(caller.to_string()),
            subject_type: Some("deletion_request".to_string()),
            subject_id: Some(request_id.to_string()),
            payload: json!({"user_id": user_id, "reason": reason}),
        },
    )
    .await
    .map_err(SecurityError::from)?;
    tx.commit().await.map_err(SecurityError::from)?;
    match store::get_request(pool, request_id).await {
        Ok(Some(pair)) => Ok(pair),
        Ok(None) => Err(SecurityError::Storage(
            "erasure request vanished".to_string(),
        )),
        Err(e) => Err(SecurityError::from(e)),
    }
}

fn actor_type_of(caller: &str) -> String {
    if caller.starts_with("api_key:") {
        "api_key".to_string()
    } else if caller.starts_with("user:") {
        "user".to_string()
    } else {
        "system".to_string()
    }
}

/// Recipient hashes captured by `block_sends` (profiles/identifiers are
/// deleted by later steps, so later steps MUST reuse the stored result).
async fn hashes_hex_for_step(
    pool: &PgPool,
    cfg: &Config,
    request_id: uuid::Uuid,
    related: &[String],
) -> Result<Vec<String>> {
    if let Some((_req, steps)) = store::get_request(pool, request_id)
        .await
        .map_err(SecurityError::from)?
    {
        for s in &steps {
            if s.step_name == "block_sends" {
                if let Some(arr) = s
                    .result
                    .get("recipient_hashes_hex")
                    .and_then(Value::as_array)
                {
                    let hexes: Vec<String> = arr
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect();
                    if !hexes.is_empty() {
                        return Ok(hexes);
                    }
                }
            }
        }
    }
    // Fallback (block_sends not yet recorded): recompute from live rows.
    let mut hexes: Vec<String> = Vec::new();
    for user in related {
        for (_channel, digest) in store::recipient_hashes(pool, user)
            .await
            .map_err(SecurityError::from)?
        {
            let h = hex::encode(&digest);
            if !hexes.contains(&h) {
                hexes.push(h);
            }
        }
    }
    // Always include the webhook digest of the primary user so the
    // canary's positive suppression check has at least one row.
    if let Some(primary) = related.first() {
        let h = hex::encode(webhook_digest(cfg, primary));
        if !hexes.contains(&h) {
            hexes.push(h);
        }
    }
    Ok(hexes)
}

async fn step_block_sends(
    pool: &PgPool,
    cfg: &Config,
    req: &store::DeletionRequestRow,
) -> Result<Value> {
    // Precompute before any deletion (hashes come from profiles/identifiers).
    let mut entries: Vec<(String, Vec<u8>)> = Vec::new();
    for user in &req.related_user_ids {
        for (channel, digest) in store::recipient_hashes(pool, user)
            .await
            .map_err(SecurityError::from)?
        {
            entries.push((channel, digest));
        }
    }
    entries.push((
        "webhook".to_string(),
        webhook_digest(cfg, &req.related_user_ids[0]),
    ));
    let mut tx = pool.begin().await.map_err(SecurityError::from)?;
    for (channel, digest) in &entries {
        store::insert_suppression(&mut tx, channel, digest, "erasure", "erasure")
            .await
            .map_err(SecurityError::from)?;
    }
    let (runs, waiters, outbound) = store::cancel_open_runs(&mut tx, &req.related_user_ids)
        .await
        .map_err(SecurityError::from)?;
    tx.commit().await.map_err(SecurityError::from)?;
    Ok(json!({
        "suppressions": entries.len(),
        "recipient_hashes_hex": entries.iter().map(|(_, d)| hex::encode(d)).collect::<Vec<_>>(),
        "runs_cancelled": runs,
        "waiters_cancelled": waiters,
        "outbound_cancelled": outbound,
    }))
}

async fn step_destroy_dek(
    pool: &PgPool,
    kdl: &PgPool,
    cfg: &Config,
    req: &store::DeletionRequestRow,
) -> Result<Value> {
    let mut destroyed: Vec<Value> = Vec::new();
    for user in &req.related_user_ids {
        let outcome = destroy_user_dek(pool, kdl, cfg, user, Some(req.request_id)).await?;
        if let Some(key_id) = outcome.key_id {
            destroyed.push(json!({
                "user_id": user,
                "key_id": key_id.to_string(),
                "key_secret_sha256": outcome.key_secret_sha256,
            }));
        }
    }
    let mut tx = pool.begin().await.map_err(SecurityError::from)?;
    store::set_key_destroyed(&mut tx, req.request_id)
        .await
        .map_err(SecurityError::from)?;
    tx.commit().await.map_err(SecurityError::from)?;
    Ok(json!({"destroyed": destroyed}))
}

async fn execute_step(
    pool: &PgPool,
    kdl: &PgPool,
    cfg: &Config,
    req: &store::DeletionRequestRow,
    step_name: &str,
) -> Result<Value> {
    match step_name {
        "block_sends" => step_block_sends(pool, cfg, req).await,
        "destroy_dek" => step_destroy_dek(pool, kdl, cfg, req).await,
        "delete_identity_rows" => {
            let mut tx = pool.begin().await.map_err(SecurityError::from)?;
            let c = store::delete_identity_rows(&mut tx, &req.related_user_ids)
                .await
                .map_err(SecurityError::from)?;
            tx.commit().await.map_err(SecurityError::from)?;
            Ok(json!({
                "identifiers": c.identifiers, "consents": c.consents,
                "merge_log": c.merge_log, "pii_vault": c.vault,
                "profiles": c.profiles, "segment_membership": c.memberships,
                "segment_dirty_users": c.dirty_users,
            }))
        }
        "delete_events" => {
            let mut total: i64 = 0;
            loop {
                let mut tx = pool.begin().await.map_err(SecurityError::from)?;
                let n = store::delete_events_rows(&mut tx, &req.related_user_ids)
                    .await
                    .map_err(SecurityError::from)?;
                total += n;
                tx.commit().await.map_err(SecurityError::from)?;
                if n == 0 {
                    break;
                }
            }
            Ok(json!({"events": total}))
        }
        "delete_delivery_rows" => {
            let hashes =
                hashes_hex_for_step(pool, cfg, req.request_id, &req.related_user_ids).await?;
            let mut tx = pool.begin().await.map_err(SecurityError::from)?;
            let c = store::delete_delivery_rows(&mut tx, &req.related_user_ids, &hashes)
                .await
                .map_err(SecurityError::from)?;
            tx.commit().await.map_err(SecurityError::from)?;
            Ok(json!({
                "send_ledger": c.send_ledger, "provider_events": c.provider_events,
                "outbound_webhook_events": c.outbound, "jobs": c.jobs,
                "journey_signals": c.signals, "journey_goals": c.goals,
                "journey_runs": c.runs,
            }))
        }
        "delete_analytics_rows" => {
            let mut tx = pool.begin().await.map_err(SecurityError::from)?;
            let (c, files) = store::delete_analytics_rows(&mut tx, &req.related_user_ids)
                .await
                .map_err(SecurityError::from)?;
            tx.commit().await.map_err(SecurityError::from)?;
            for path in &files {
                let full = format!("{}/{}", cfg_export_dir(cfg), path.trim_start_matches('/'));
                // std::fs: engine has no direct tokio dep (v0.1 export
                // files are small; blocking call is brief).
                let _ = std::fs::remove_file(&full);
            }
            Ok(json!({
                "user_daily_features": c.user_daily_features,
                "usage_counters": c.usage_counters,
                "export_jobs": c.export_jobs,
            }))
        }
        "destination_delete" => {
            let destinations = store::active_destination_ids(pool)
                .await
                .map_err(SecurityError::from)?;
            let mut jobs: Vec<Value> = Vec::new();
            let mut tx = pool.begin().await.map_err(SecurityError::from)?;
            for dest in &destinations {
                let dedupe = format!("profile.deleted:{}", req.request_id);
                let payload = json!({
                    "event_type": "profile.deleted",
                    "request_id": req.request_id.to_string(),
                });
                // Err = already enqueued on a prior attempt: idempotent skip.
                if let Ok((_event_id, job_id)) =
                    store::insert_destination_delete(&mut tx, *dest, &dedupe, &payload).await
                {
                    jobs.push(json!({
                        "destination_id": dest.to_string(),
                        "kind": "profile.deleted",
                        "job_id": job_id.to_string(),
                    }));
                }
            }
            tx.commit().await.map_err(SecurityError::from)?;
            Ok(json!({"destination_jobs": jobs}))
        }
        "canary_reads" => {
            let hashes =
                hashes_hex_for_step(pool, cfg, req.request_id, &req.related_user_ids).await?;
            let counts = store::canary_counts(pool, &req.related_user_ids, &hashes)
                .await
                .map_err(SecurityError::from)?;
            let mut canary = serde_json::Map::new();
            let mut failures: Vec<String> = Vec::new();
            for (name, count) in &counts {
                canary.insert(name.clone(), json!(count));
                if name == "erasure_suppressions" {
                    if *count < 1 {
                        failures.push(name.clone());
                    }
                } else if *count != 0 {
                    failures.push(name.clone());
                }
            }
            // PII must be unreadable: vault row absent/destroyed, or decrypt fails.
            let pii_state = match store::get_vault(pool, &req.user_id).await {
                Ok(None) => "failed_key_destroyed",
                Ok(Some(row)) if row.destroyed_at.is_some() => "failed_key_destroyed",
                Ok(Some(_)) => match decrypt_pii(pool, kdl, cfg, &req.user_id).await {
                    Ok(_) => "readable",
                    Err(_) => "failed_key_destroyed",
                },
                Err(_) => "failed_key_destroyed",
            };
            if pii_state == "readable" {
                failures.push("pii_decrypt".to_string());
            }
            canary.insert("pii_decrypt".to_string(), json!(pii_state));
            let canary_value = Value::Object(canary);
            if !failures.is_empty() {
                return Err(SecurityError::Storage(format!(
                    "canary failed: {}",
                    failures.join(",")
                )));
            }
            let mut tx = pool.begin().await.map_err(SecurityError::from)?;
            store::set_canary_result(&mut tx, req.request_id, &canary_value)
                .await
                .map_err(SecurityError::from)?;
            tx.commit().await.map_err(SecurityError::from)?;
            Ok(json!({"canary_result": canary_value}))
        }
        "audit_bundle" => {
            let (full_req, steps) = store::get_request(pool, req.request_id)
                .await
                .map_err(SecurityError::from)?
                .ok_or_else(|| SecurityError::NotFound("erasure_request_not_found".to_string()))?;
            let mut durations = serde_json::Map::new();
            let mut rows_deleted = serde_json::Map::new();
            let mut key_id: Option<Value> = None;
            let mut key_secret_sha256: Option<Value> = None;
            let mut destination_jobs: Vec<Value> = Vec::new();
            for s in &steps {
                if let (Some(start), Some(end)) = (s.started_at, s.completed_at) {
                    durations.insert(s.step_name.clone(), json!((end - start).num_milliseconds()));
                }
                if let Value::Object(m) = &s.result {
                    for (k, v) in m {
                        if matches!(
                            k.as_str(),
                            "identifiers"
                                | "consents"
                                | "events"
                                | "segment_membership"
                                | "journey_runs"
                                | "send_ledger"
                                | "provider_events"
                        ) {
                            rows_deleted.insert(k.clone(), v.clone());
                        }
                    }
                    if s.step_name == "destroy_dek" {
                        if let Some(arr) = m.get("destroyed").and_then(Value::as_array) {
                            if let Some(first) = arr.first() {
                                key_id = first.get("key_id").cloned();
                                key_secret_sha256 = first.get("key_secret_sha256").cloned();
                            }
                        }
                    }
                    if s.step_name == "destination_delete" {
                        if let Some(arr) = m.get("destination_jobs").and_then(Value::as_array) {
                            destination_jobs = arr.clone();
                        }
                    }
                }
            }
            let bundle = json!({
                "request_id": full_req.request_id.to_string(),
                "user_id": full_req.user_id,
                "related_user_ids": full_req.related_user_ids,
                "requested_at": full_req.requested_at,
                "key_destroyed_at": full_req.key_destroyed_at,
                "key_id": key_id,
                "key_secret_sha256": key_secret_sha256,
                "step_durations_ms": Value::Object(durations),
                "rows_deleted": Value::Object(rows_deleted),
                "canary_result": full_req.canary_result,
                "destination_jobs": destination_jobs,
            });
            let mut tx = pool.begin().await.map_err(SecurityError::from)?;
            store::append_audit(
                &mut tx,
                &store::NewAudit {
                    event_type: "profile.erased".to_string(),
                    actor_type: "system".to_string(),
                    actor_id: None,
                    subject_type: Some("profile".to_string()),
                    subject_id: Some(req.user_id.clone()),
                    payload: json!({
                        "request_id": req.request_id.to_string(),
                        "user_id": req.user_id,
                        "key_id": bundle["key_id"].clone(),
                    }),
                },
            )
            .await
            .map_err(SecurityError::from)?;
            store::complete_request(&mut tx, req.request_id, &bundle)
                .await
                .map_err(SecurityError::from)?;
            tx.commit().await.map_err(SecurityError::from)?;
            Ok(json!({"audit_bundle_recorded": true}))
        }
        other => Err(SecurityError::InvalidInput(format!("unknown step {other}"))),
    }
}

fn cfg_export_dir(cfg: &Config) -> String {
    cfg.export_dir.clone()
}

/// Execute one saga step (mark started -> run -> complete/fail).
async fn run_one_step(
    pool: &PgPool,
    kdl: &PgPool,
    cfg: &Config,
    request_id: uuid::Uuid,
    step_name: &str,
) -> Result<()> {
    let (req, _steps) = store::get_request(pool, request_id)
        .await
        .map_err(SecurityError::from)?
        .ok_or_else(|| SecurityError::NotFound("erasure_request_not_found".to_string()))?;
    {
        let mut tx = pool.begin().await.map_err(SecurityError::from)?;
        store::mark_step_started(&mut tx, request_id, step_name)
            .await
            .map_err(SecurityError::from)?;
        tx.commit().await.map_err(SecurityError::from)?;
    }
    match execute_step(pool, kdl, cfg, &req, step_name).await {
        Ok(result) => {
            let mut tx = pool.begin().await.map_err(SecurityError::from)?;
            store::complete_step(&mut tx, request_id, step_name, &result)
                .await
                .map_err(SecurityError::from)?;
            tx.commit().await.map_err(SecurityError::from)?;
            Ok(())
        }
        Err(e) => {
            let msg = e.to_string();
            let mut tx = pool.begin().await.map_err(SecurityError::from)?;
            let _ = store::fail_step(&mut tx, request_id, step_name, &msg).await;
            let _ = tx.commit().await;
            Err(e)
        }
    }
}

// ---------------------------------------------------------------------------
// DSAR export (04 §5.6; bundle keys exact per 01 §6.7)
// ---------------------------------------------------------------------------

pub fn export_info(job: &store::ExportJobRow) -> Value {
    let download_url = if job.status == "completed" {
        json!(format!("/v1/exports/{}", job.export_id))
    } else {
        Value::Null
    };
    json!({
        "export_id": job.export_id.to_string(),
        "kind": job.kind,
        "status": job.status,
        "params": job.params,
        "row_count": job.row_count,
        "file_bytes": job.file_bytes,
        "content_type": job.content_type,
        "download_url": download_url,
        "created_at": job.created_at,
        "started_at": job.started_at,
        "completed_at": job.completed_at,
        "expires_at": job.expires_at,
        "error": job.error,
    })
}

pub async fn create_dsar_export(
    pool: &PgPool,
    caller: &str,
    user_id: &str,
    format: &str,
) -> Result<store::ExportJobRow> {
    if !matches!(format, "json" | "csv") {
        return Err(SecurityError::InvalidInput(
            "format must be json or csv".to_string(),
        ));
    }
    let status = store::profile_status(pool, user_id)
        .await
        .map_err(SecurityError::from)?;
    match status.as_deref() {
        Some("erased") => return Err(SecurityError::Erased),
        Some(_) => {}
        None => {
            if store::erasure_completed_exists(pool, user_id)
                .await
                .map_err(SecurityError::from)?
            {
                return Err(SecurityError::Erased);
            }
            return Err(SecurityError::NotFound("profile_not_found".to_string()));
        }
    }
    let content_type = if format == "csv" {
        "text/csv"
    } else {
        "application/json"
    };
    let params = json!({"user_id": user_id, "format": format});
    let mut tx = pool.begin().await.map_err(SecurityError::from)?;
    let export_id = store::insert_export_job(&mut tx, "dsar_access", &params, content_type, caller)
        .await
        .map_err(SecurityError::from)?;
    tx.commit().await.map_err(SecurityError::from)?;
    store::get_export_job(pool, export_id)
        .await
        .map_err(SecurityError::from)?
        .ok_or_else(|| SecurityError::Storage("export job vanished".to_string()))
}

fn row_id(row: &Value, keys: &[&str]) -> String {
    for k in keys {
        if let Some(v) = row.get(*k) {
            return match v {
                Value::String(s) => s.clone(),
                Value::Number(n) => n.to_string(),
                _ => continue,
            };
        }
    }
    String::new()
}

fn row_timestamp(row: &Value) -> String {
    for k in [
        "occurred_at",
        "created_at",
        "started_at",
        "requested_at",
        "recorded_at",
        "matched_at",
        "received_at",
    ] {
        if let Some(Value::String(s)) = row.get(k) {
            return s.clone();
        }
    }
    String::new()
}

/// CSV formula-injection escape (04 §6.8): prefix `'` when a cell starts
/// with `= + - @`, tab, CR, LF, or full-width variants.
pub fn escape_csv_cell(cell: &str) -> String {
    let first = cell.chars().next();
    let dangerous = matches!(
        first,
        Some('=')
            | Some('+')
            | Some('-')
            | Some('@')
            | Some('\t')
            | Some('\r')
            | Some('\n')
            | Some('\u{FF1D}')
            | Some('\u{FF0B}')
            | Some('\u{FF0D}')
            | Some('\u{FF20}')
    );
    if dangerous {
        format!("'{cell}")
    } else {
        cell.to_string()
    }
}

fn dsar_to_csv(bundle: &Value) -> Result<Vec<u8>> {
    let mut wtr = csv::Writer::from_writer(Vec::new());
    wtr.write_record(["section", "id", "timestamp", "payload_json"])
        .map_err(|e| SecurityError::Storage(e.to_string()))?;
    let sections: [(&str, &[&str]); 9] = [
        ("profile", &["user_id"]),
        ("identifiers", &["identifier_type", "value"]),
        ("events", &["event_id"]),
        ("consents", &["consent_id"]),
        ("sends", &["message_id"]),
        ("erasure_requests", &["request_id"]),
        ("suppressions", &["channel"]),
        ("segment_memberships", &["segment_id"]),
        ("journey_runs", &["run_id"]),
    ];
    for (section, id_keys) in sections {
        match bundle.get(section) {
            Some(Value::Array(rows)) => {
                for row in rows {
                    wtr.write_record([
                        escape_csv_cell(section),
                        escape_csv_cell(&row_id(row, id_keys)),
                        escape_csv_cell(&row_timestamp(row)),
                        escape_csv_cell(&row.to_string()),
                    ])
                    .map_err(|e| SecurityError::Storage(e.to_string()))?;
                }
            }
            Some(single) => {
                wtr.write_record([
                    escape_csv_cell(section),
                    escape_csv_cell(&row_id(single, id_keys)),
                    escape_csv_cell(&row_timestamp(single)),
                    escape_csv_cell(&single.to_string()),
                ])
                .map_err(|e| SecurityError::Storage(e.to_string()))?;
            }
            None => {}
        }
    }
    let bytes = wtr
        .into_inner()
        .map_err(|e| SecurityError::Storage(e.to_string()))?;
    Ok(bytes)
}

async fn build_dsar_bundle(
    pool: &PgPool,
    kdl: &PgPool,
    cfg: &Config,
    user_id: &str,
) -> Result<Value> {
    let profile = store::dsar_profile(pool, user_id)
        .await
        .map_err(SecurityError::from)?
        .ok_or_else(|| SecurityError::NotFound("profile_not_found".to_string()))?;
    let pii = decrypt_pii(pool, kdl, cfg, user_id)
        .await
        .unwrap_or(Value::Object(serde_json::Map::new()));
    let mut profile_out = profile;
    if let (Value::Object(base), Value::Object(extra)) = (&mut profile_out, &pii) {
        for (k, v) in extra {
            base.insert(k.clone(), v.clone());
        }
    }
    let mut identifiers = store::dsar_identifiers(pool, user_id)
        .await
        .map_err(SecurityError::from)?;
    for ident in &mut identifiers {
        if let Value::Object(m) = ident {
            let kind = m
                .get("identifier_type")
                .and_then(Value::as_str)
                .unwrap_or("");
            if kind == "email" || kind == "phone" {
                if let Some(decrypted) = pii.get(kind).and_then(Value::as_str) {
                    m.insert("value".to_string(), json!(decrypted));
                }
            }
        }
    }
    let hashes = store::recipient_hashes(pool, user_id)
        .await
        .map_err(SecurityError::from)?
        .iter()
        .map(|(_, d)| hex::encode(d))
        .collect::<Vec<_>>();
    Ok(json!({
        "exported_at": Utc::now(),
        "user_id": user_id,
        "profile": profile_out,
        "identifiers": identifiers,
        "events": store::dsar_events(pool, user_id).await.map_err(SecurityError::from)?,
        "consents": store::dsar_consents(pool, user_id).await.map_err(SecurityError::from)?,
        "sends": store::dsar_sends(pool, user_id).await.map_err(SecurityError::from)?,
        "erasure_requests": store::dsar_erasure_requests(pool, user_id).await.map_err(SecurityError::from)?,
        "suppressions": store::dsar_suppressions(pool, &hashes).await.map_err(SecurityError::from)?,
        "segment_memberships": store::dsar_segment_memberships(pool, user_id).await.map_err(SecurityError::from)?,
        "journey_runs": store::dsar_journey_runs(pool, user_id).await.map_err(SecurityError::from)?,
    }))
}

fn bundle_row_count(bundle: &Value) -> i64 {
    let mut n: i64 = 0;
    for key in [
        "identifiers",
        "events",
        "consents",
        "sends",
        "erasure_requests",
        "suppressions",
        "segment_memberships",
        "journey_runs",
    ] {
        if let Some(Value::Array(rows)) = bundle.get(key) {
            n += rows.len() as i64;
        }
    }
    n
}

async fn generate_dsar_export(
    pool: &PgPool,
    kdl: &PgPool,
    cfg: &Config,
    job: &store::ExportJobRow,
) -> Result<()> {
    let user_id = job
        .params
        .get("user_id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let format = job
        .params
        .get("format")
        .and_then(Value::as_str)
        .unwrap_or("json")
        .to_string();
    {
        let mut tx = pool.begin().await.map_err(SecurityError::from)?;
        store::mark_export_running(&mut tx, job.export_id)
            .await
            .map_err(SecurityError::from)?;
        tx.commit().await.map_err(SecurityError::from)?;
    }
    let result = async {
        let bundle = build_dsar_bundle(pool, kdl, cfg, &user_id).await?;
        let row_count = bundle_row_count(&bundle);
        let (bytes, ext) = if format == "csv" {
            (dsar_to_csv(&bundle)?, "csv")
        } else {
            (
                serde_json::to_vec_pretty(&bundle)
                    .map_err(|e| SecurityError::Storage(e.to_string()))?,
                "json",
            )
        };
        let dir = cfg.export_dir.clone();
        std::fs::create_dir_all(&dir).map_err(|e| SecurityError::Storage(e.to_string()))?;
        let file_path = format!("{}.{}", job.export_id, ext);
        let full = format!("{}/{}", dir.trim_end_matches('/'), file_path);
        std::fs::write(&full, &bytes).map_err(|e| SecurityError::Storage(e.to_string()))?;
        let expires_at = Utc::now() + Duration::days(7);
        let mut tx = pool.begin().await.map_err(SecurityError::from)?;
        store::complete_export_job(
            &mut tx,
            job.export_id,
            &file_path,
            bytes.len() as i64,
            row_count,
            expires_at,
        )
        .await
        .map_err(SecurityError::from)?;
        store::append_audit(
            &mut tx,
            &store::NewAudit {
                event_type: "privacy.dsar.exported".to_string(),
                actor_type: actor_type_of(job.created_by.as_deref().unwrap_or("system")),
                actor_id: job.created_by.clone(),
                subject_type: Some("profile".to_string()),
                subject_id: Some(user_id.clone()),
                payload: json!({
                    "export_id": job.export_id.to_string(),
                    "format": format,
                    "row_count": row_count,
                }),
            },
        )
        .await
        .map_err(SecurityError::from)?;
        tx.commit().await.map_err(SecurityError::from)?;
        Ok::<(), SecurityError>(())
    }
    .await;
    if let Err(e) = result {
        let mut tx = pool.begin().await.map_err(SecurityError::from)?;
        let _ = store::fail_export_job(&mut tx, job.export_id, &e.to_string()).await;
        let _ = tx.commit().await;
        return Err(e);
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Retention purge (04 §5.7, §10.1)
// ---------------------------------------------------------------------------

pub fn retention_days() -> Result<i64> {
    let raw = match std::env::var("OPENENGAGE_RAW_RETENTION_DAYS") {
        Ok(v) if !v.is_empty() => v,
        _ => return Ok(30),
    };
    let days: i64 = raw.trim().parse().map_err(|_| {
        SecurityError::InvalidInput("OPENENGAGE_RAW_RETENTION_DAYS invalid".to_string())
    })?;
    if !(7..=90).contains(&days) {
        return Err(SecurityError::InvalidInput(
            "OPENENGAGE_RAW_RETENTION_DAYS must be 7..=90".to_string(),
        ));
    }
    Ok(days)
}

fn retention_days_json(events_days: i64) -> Value {
    json!({
        "events": events_days,
        "ingest_dedupe": 1,
        "provider_events": 30,
        "journey_closed_runs": 90,
        "jobs_done": 7,
        "jobs_dead": 14,
        "send_ledger": 365,
        "audit_log": 365,
        "analytics_rollups": 180,
        "export_files": 7,
        "deletion_requests": 365,
    })
}

fn parse_partition_date(name: &str) -> Option<chrono::NaiveDate> {
    let digits = name.strip_prefix("events_p")?;
    if digits.len() != 8 || !digits.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    chrono::NaiveDate::parse_from_str(digits, "%Y%m%d").ok()
}

async fn retention_candidates(pool: &PgPool, events_days: i64) -> Result<Value> {
    let cutoff = Utc::now().date_naive() - Duration::days(events_days);
    let names = store::event_partition_names(pool)
        .await
        .map_err(SecurityError::from)?;
    let mut partitions: Vec<String> = Vec::new();
    let mut events_rows: i64 = 0;
    for name in &names {
        if let Some(date) = parse_partition_date(name) {
            if date < cutoff {
                events_rows += store::count_partition_rows(pool, name)
                    .await
                    .map_err(SecurityError::from)?;
                partitions.push(name.clone());
            }
        }
    }
    let counts = store::retention_candidates(pool)
        .await
        .map_err(SecurityError::from)?;
    let export_files = store::expired_export_paths(pool)
        .await
        .map_err(SecurityError::from)?
        .len() as i64;
    Ok(json!({
        "events_partitions": partitions,
        "events_rows": events_rows,
        "ingest_dedupe_rows": counts.ingest_dedupe,
        "provider_events_rows": counts.provider_events,
        "journey_runs_rows": counts.journey_runs,
        "jobs_done_rows": counts.jobs_done,
        "jobs_dead_rows": counts.jobs_dead,
        "analytics_rollups_rows": counts.analytics_rollups,
        "export_files": export_files,
    }))
}

/// Retention purge. dry_run=true (default) only counts; false executes
/// (drops event partitions, batched deletes, removes export files).
pub async fn retention_purge(
    pool: &PgPool,
    cfg: &Config,
    caller: &str,
    dry_run: bool,
) -> Result<Value> {
    let days = retention_days()?;
    let candidates = retention_candidates(pool, days).await?;
    let at = Utc::now();
    if dry_run {
        let mut tx = pool.begin().await.map_err(SecurityError::from)?;
        store::append_audit(
            &mut tx,
            &store::NewAudit {
                event_type: "privacy.retention.purge.dry_run".to_string(),
                actor_type: actor_type_of(caller),
                actor_id: Some(caller.to_string()),
                subject_type: Some("retention".to_string()),
                subject_id: None,
                payload: json!({"candidates": candidates.clone()}),
            },
        )
        .await
        .map_err(SecurityError::from)?;
        tx.commit().await.map_err(SecurityError::from)?;
        return Ok(json!({
            "dry_run": true,
            "at": at,
            "retention_days": retention_days_json(days),
            "candidates": candidates,
            "executed": false,
        }));
    }
    // Execute: drop expired partitions (one tx each), then batched deletes.
    if let Some(parts) = candidates
        .get("events_partitions")
        .and_then(Value::as_array)
    {
        for part in parts {
            if let Some(name) = part.as_str() {
                if parse_partition_date(name).is_some() {
                    let mut tx = pool.begin().await.map_err(SecurityError::from)?;
                    store::drop_event_partition(&mut tx, name)
                        .await
                        .map_err(SecurityError::from)?;
                    tx.commit().await.map_err(SecurityError::from)?;
                }
            }
        }
    }
    // Collect expired export files BEFORE the delete removes their rows
    // (otherwise the paths are gone and the files leak on disk).
    let expired = store::expired_export_paths(pool)
        .await
        .map_err(SecurityError::from)?;
    let deleted = {
        let mut tx = pool.begin().await.map_err(SecurityError::from)?;
        let d = store::retention_delete_all(&mut tx)
            .await
            .map_err(SecurityError::from)?;
        tx.commit().await.map_err(SecurityError::from)?;
        d
    };
    for (_id, path) in &expired {
        let full = format!(
            "{}/{}",
            cfg.export_dir.trim_end_matches('/'),
            path.trim_start_matches('/')
        );
        if let Err(e) = std::fs::remove_file(&full) {
            if e.kind() != std::io::ErrorKind::NotFound {
                tracing::warn!(error = %e, "failed to remove expired export file");
            }
        }
    }
    let deleted_json = json!({
        "ingest_dedupe_rows": deleted.ingest_dedupe,
        "provider_events_rows": deleted.provider_events,
        "journey_runs_rows": deleted.journey_runs,
        "jobs_done_rows": deleted.jobs_done,
        "jobs_dead_rows": deleted.jobs_dead,
        "analytics_rollups_rows": deleted.analytics_rollups,
        "send_ledger_rows": deleted.send_ledger,
        "audit_log_rows": deleted.audit_log,
        "export_jobs_rows": deleted.export_jobs,
        "deletion_requests_rows": deleted.deletion_requests,
    });
    let mut tx = pool.begin().await.map_err(SecurityError::from)?;
    store::append_audit(
        &mut tx,
        &store::NewAudit {
            event_type: "privacy.retention.purge.executed".to_string(),
            actor_type: actor_type_of(caller),
            actor_id: Some(caller.to_string()),
            subject_type: Some("retention".to_string()),
            subject_id: None,
            payload: json!({"candidates": candidates.clone(), "deleted": deleted_json.clone()}),
        },
    )
    .await
    .map_err(SecurityError::from)?;
    tx.commit().await.map_err(SecurityError::from)?;
    Ok(json!({
        "dry_run": false,
        "at": at,
        "retention_days": retention_days_json(days),
        "candidates": candidates,
        "deleted": deleted_json,
        "executed": true,
    }))
}

// ---------------------------------------------------------------------------
// Worker tick: one erasure step + one DSAR export + one due retention job.
// ---------------------------------------------------------------------------

pub async fn kdl_pool(pool: &PgPool, cfg: &Config) -> Result<PgPool> {
    resolve_kdl_pool(pool, cfg).await
}

/// KDL pool for this process. A separate `kdl_dsn` is connected once and
/// reused (ticks run every second; opening a pool per tick would churn
/// connections). A changed DSN reconnects.
async fn resolve_kdl_pool(pool: &PgPool, cfg: &Config) -> Result<PgPool> {
    let Some(dsn) = cfg.kdl_dsn.as_deref().filter(|d| !d.is_empty()) else {
        return Ok(pool.clone());
    };
    static KDL_POOL: std::sync::OnceLock<tokio::sync::Mutex<Option<(String, PgPool)>>> =
        std::sync::OnceLock::new();
    let mut guard = KDL_POOL
        .get_or_init(|| tokio::sync::Mutex::new(None))
        .lock()
        .await;
    if let Some((cached_dsn, cached)) = guard.as_ref() {
        if cached_dsn == dsn {
            return Ok(cached.clone());
        }
    }
    let opened = open_engage_storage::connect(dsn)
        .await
        .map_err(SecurityError::from)?;
    *guard = Some((dsn.to_string(), opened.clone()));
    Ok(opened)
}

pub async fn tick(pool: &PgPool, cfg: &Config) -> Result<TickReport> {
    let kdl = resolve_kdl_pool(pool, cfg)
        .await
        .map_err(|_| SecurityError::KdlUnavailable)?;
    ensure_kdl(&kdl)
        .await
        .map_err(|_| SecurityError::KdlUnavailable)?;
    let mut report = TickReport {
        erasure_step: None,
        dsar_export_processed: false,
        retention_ran: false,
    };
    if let Some((request_id, step_name)) = store::next_pending_step(pool)
        .await
        .map_err(SecurityError::from)?
    {
        // Step failures are recorded on the request/step (04 §5.2); tick
        // still reports progress rather than failing the whole loop.
        let _ = run_one_step(pool, &kdl, cfg, request_id, &step_name).await;
        report.erasure_step = Some(step_name);
    }
    if let Some(job) = store::next_pending_export(pool)
        .await
        .map_err(SecurityError::from)?
    {
        let _ = generate_dsar_export(pool, &kdl, cfg, &job).await;
        report.dsar_export_processed = true;
    }
    if let Some(job_id) = store::claim_retention_job(pool)
        .await
        .map_err(SecurityError::from)?
    {
        if let Ok(result) = retention_purge(pool, cfg, "system:retention", false).await {
            let _ = store::complete_job(pool, job_id, &result).await;
            report.retention_ran = true;
        }
    }
    Ok(report)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use open_engage_testkit::TestDb;

    fn test_cfg() -> Config {
        Config {
            database_url: String::new(),
            master_key: vec![7u8; 32],
            pii_hash_key: vec![9u8; 32],
            kdl_dsn: None,
            export_dir: format!(
                "{}/oe_test_exports_{}",
                std::env::temp_dir().display(),
                uuid::Uuid::now_v7()
            ),
            http_addr: "127.0.0.1:0".to_string(),
            metrics_public: false,
            allow_insecure_webhooks: true,
        }
    }

    async fn fresh_pair() -> Option<(TestDb, TestDb)> {
        let main = TestDb::fresh().await.unwrap()?;
        let kdl = TestDb::fresh().await.unwrap()?;
        Some((main, kdl))
    }

    #[test]
    fn aes256_block_matches_fips197() {
        let mut key = [0u8; 32];
        for (i, b) in key.iter_mut().enumerate() {
            *b = i as u8;
        }
        let mut block: [u8; 16] = [
            0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd,
            0xee, 0xff,
        ];
        aes256_encrypt_block(&key, &mut block).unwrap();
        let expected: [u8; 16] = [
            0x8e, 0xa2, 0xb7, 0xca, 0x51, 0x67, 0x45, 0xbf, 0xea, 0xfc, 0x49, 0x90, 0x4b, 0x49,
            0x60, 0x89,
        ];
        assert_eq!(block, expected);
        aes256_decrypt_block(&key, &mut block).unwrap();
        assert_eq!(block[0], 0x00);
        assert_eq!(block[15], 0xff);
    }

    #[test]
    fn kw_wrap_unwrap_roundtrip_and_tamper() {
        let kek = [3u8; 32];
        let mut dek = [0u8; 32];
        for (i, b) in dek.iter_mut().enumerate() {
            *b = (i * 7) as u8;
        }
        let wrapped = kw_wrap(&kek, &dek).unwrap();
        assert_eq!(wrapped.len(), 40);
        let back = kw_unwrap(&kek, &wrapped).unwrap();
        assert_eq!(back, dek);
        let mut tampered = wrapped.clone();
        tampered[20] ^= 0x01;
        assert!(kw_unwrap(&kek, &tampered).is_err());
    }

    #[test]
    fn identifier_hashes_normalize() {
        let cfg = test_cfg();
        assert_eq!(
            email_digest(&cfg, "  Ada@Example.com "),
            email_digest(&cfg, "ada@example.com")
        );
        assert_eq!(
            phone_digest(&cfg, "+90 (555) 123-45.67"),
            phone_digest(&cfg, "+905551234567")
        );
        assert_ne!(
            email_digest(&cfg, "a@example.com"),
            email_digest(&cfg, "b@example.com")
        );
    }

    #[test]
    fn csv_formula_escape_cases() {
        assert_eq!(escape_csv_cell("=cmd"), "'=cmd");
        assert_eq!(escape_csv_cell("+cmd"), "'+cmd");
        assert_eq!(escape_csv_cell("-cmd"), "'-cmd");
        assert_eq!(escape_csv_cell("@cmd"), "'@cmd");
        assert_eq!(escape_csv_cell("\tcmd"), "'\tcmd");
        assert_eq!(escape_csv_cell("safe"), "safe");
        assert_eq!(escape_csv_cell(""), "");
    }

    #[test]
    fn masks_match_spec_examples() {
        assert_eq!(mask_email("ada.lovelace@example.com"), "a***@example.com");
        assert_eq!(mask_phone("+905551234567"), "+90******67");
        assert_eq!(mask_name("Ada"), "A***");
    }

    #[test]
    fn password_hash_and_verify() {
        let phc = hash_password("correct horse battery staple").unwrap();
        assert!(phc.contains("argon2id"));
        assert!(verify_password("correct horse battery staple", &phc));
        assert!(!verify_password("wrong password value", &phc));
        assert!(hash_password("short").is_err());
    }

    #[test]
    fn session_sign_verify_roundtrip_and_tamper() {
        let cfg = test_cfg();
        let user = uuid::Uuid::now_v7();
        let (cookie, csrf) = sign_session(&cfg, user);
        let session = verify_session(&cfg, &cookie).unwrap();
        assert_eq!(session.user_id, user);
        assert_eq!(session.csrf, csrf);
        assert!(verify_session(&cfg, &format!("{cookie}x")).is_none());
        assert!(verify_session(&cfg, "garbage").is_none());
    }

    #[tokio::test]
    async fn audit_append_verify_and_tamper_detection() {
        let Some(main) = TestDb::fresh().await.unwrap() else {
            return;
        };
        let pool = &main.pool;
        for i in 0..3 {
            record_audit(
                pool,
                store::NewAudit {
                    event_type: "segment.updated".to_string(),
                    actor_type: "api_key".to_string(),
                    actor_id: Some("api_key:test".to_string()),
                    subject_type: Some("segment".to_string()),
                    subject_id: Some(format!("seg-{i}")),
                    payload: json!({"i": i}),
                },
            )
            .await
            .unwrap();
        }
        let report = verify_audit(pool).await.unwrap();
        assert!(report.ok, "chain must verify: {:?}", report.first_invalid);
        assert_eq!(report.checked, 3);

        // Tamper: rewrite a payload -> hash_mismatch.
        sqlx::query("UPDATE app.audit_log SET payload = '{\"i\":99}'::jsonb WHERE seq = 2")
            .execute(pool)
            .await
            .unwrap();
        let report = verify_audit(pool).await.unwrap();
        assert!(!report.ok);
        let (seq, _id, reason) = report.first_invalid.unwrap();
        assert_eq!(seq, 2);
        assert_eq!(reason, "hash_mismatch");

        // Restore payload, then delete the middle row -> chain break.
        sqlx::query("UPDATE app.audit_log SET payload = '{\"i\":1}'::jsonb WHERE seq = 2")
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM app.audit_log WHERE seq = 2")
            .execute(pool)
            .await
            .unwrap();
        let report = verify_audit(pool).await.unwrap();
        assert!(!report.ok);
        let (_seq, _id, reason) = report.first_invalid.unwrap();
        assert!(reason == "chain_break" || reason == "prev_hash_mismatch");
        main.teardown().await;
    }

    #[tokio::test]
    async fn vault_roundtrip_destroy_and_restore_replay() {
        let Some((main, kdl_db)) = fresh_pair().await else {
            return;
        };
        let (pool, kdl) = (&main.pool, &kdl_db.pool);
        let cfg = test_cfg();
        sqlx::query("INSERT INTO identity.profiles (user_id) VALUES ('usr_vault')")
            .execute(pool)
            .await
            .unwrap();

        let fields = json!({"email": "ada@example.com", "phone": "+905551234567"});
        let key_id = encrypt_pii(pool, kdl, &cfg, "usr_vault", &fields)
            .await
            .unwrap();
        let decrypted = decrypt_pii(pool, kdl, &cfg, "usr_vault").await.unwrap();
        assert_eq!(decrypted["email"], "ada@example.com");
        assert_eq!(decrypted["phone"], "+905551234567");

        // Merge-write another field; DEK/key_id stay stable.
        let key_id2 = encrypt_pii(pool, kdl, &cfg, "usr_vault", &json!({"first_name": "Ada"}))
            .await
            .unwrap();
        assert_eq!(key_id2, key_id);
        let decrypted = decrypt_pii(pool, kdl, &cfg, "usr_vault").await.unwrap();
        assert_eq!(decrypted["first_name"], "Ada");
        assert_eq!(decrypted["email"], "ada@example.com");

        // Snapshot the live vault row (simulated pre-erasure backup).
        let snapshot = store::get_vault(pool, "usr_vault").await.unwrap().unwrap();
        assert!(snapshot.wrapped_dek.is_some() && snapshot.ciphertext.is_some());

        // Destroy DEK -> decrypt must fail, vault nulled.
        let outcome = destroy_user_dek(pool, kdl, &cfg, "usr_vault", None)
            .await
            .unwrap();
        assert_eq!(outcome.key_id, Some(key_id));
        assert!(outcome.key_secret_sha256.is_some());
        assert!(matches!(
            decrypt_pii(pool, kdl, &cfg, "usr_vault").await,
            Err(SecurityError::Destroyed)
        ));
        let row = store::get_vault(pool, "usr_vault").await.unwrap().unwrap();
        assert!(row.destroyed_at.is_some());
        assert!(row.wrapped_dek.is_none() && row.ciphertext.is_none());

        // Restore the pre-destroy snapshot row (backup restore), then replay.
        sqlx::query(
            "UPDATE identity.pii_vault SET wrapped_dek=$2, ciphertext=$3, nonce=$4, \
             auth_tag=$5, destroyed_at=NULL, destroyed_by_request_id=NULL WHERE user_id=$1",
        )
        .bind("usr_vault")
        .bind(&snapshot.wrapped_dek)
        .bind(&snapshot.ciphertext)
        .bind(&snapshot.nonce)
        .bind(&snapshot.auth_tag)
        .execute(pool)
        .await
        .unwrap();
        // Even before replay the secret is gone from the KDL: unreadable.
        assert!(decrypt_pii(pool, kdl, &cfg, "usr_vault").await.is_err());
        let nulled = replay_ledger(pool, kdl).await.unwrap();
        assert!(nulled >= 1);
        assert!(decrypt_pii(pool, kdl, &cfg, "usr_vault").await.is_err());
        let row = store::get_vault(pool, "usr_vault").await.unwrap().unwrap();
        assert!(row.destroyed_at.is_some());
        assert!(row.ciphertext.is_none());
        main.teardown().await;
        kdl_db.teardown().await;
    }

    async fn seed_erasure_user(pool: &PgPool) -> (uuid::Uuid, uuid::Uuid) {
        sqlx::query("INSERT INTO identity.profiles (user_id, attributes) VALUES ('usr_erase', '{\"country\":\"TR\"}'::jsonb)")
            .execute(pool)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO identity.identifiers (identifier_type, value, user_id) VALUES \
             ('external_id','ext-erase','usr_erase')",
        )
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO identity.consents (user_id, channel, purpose, status, occurred_at) \
             VALUES ('usr_erase','email','marketing','granted', now())",
        )
        .execute(pool)
        .await
        .unwrap();
        let event_id = uuid::Uuid::now_v7();
        sqlx::query(
            "INSERT INTO events.events (occurred_at, event_id, user_id, type, properties) \
             VALUES (now(), $1, 'usr_erase', 'order_completed', '{\"order_id\":\"o1\"}'::jsonb)",
        )
        .bind(event_id)
        .execute(pool)
        .await
        .unwrap();
        // Segment + member.
        let (segment_id,): (uuid::Uuid,) = sqlx::query_as(
            "INSERT INTO segments.segment_defs (name, kind, rule, mode) \
             VALUES ('erase-seg','dynamic','{\"op\":\"and\",\"children\":[]}','reconcile') \
             RETURNING segment_id",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO segments.segment_membership (segment_id, user_id, rule_version) \
             VALUES ($1,'usr_erase',1)",
        )
        .bind(segment_id)
        .execute(pool)
        .await
        .unwrap();
        sqlx::query("INSERT INTO segments.segment_dirty_users (user_id) VALUES ('usr_erase')")
            .execute(pool)
            .await
            .unwrap();
        // Journey def/revision/run/waiter.
        let (journey_id,): (uuid::Uuid,) = sqlx::query_as(
            "INSERT INTO journeys.journey_defs (name, status) \
             VALUES ('erase-journey','draft') RETURNING journey_id",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO journeys.journey_revisions (journey_id, version, definition, status) \
             VALUES ($1,1,'{}','draft')",
        )
        .bind(journey_id)
        .execute(pool)
        .await
        .unwrap();
        sqlx::query("UPDATE journeys.journey_defs SET status='active', active_version=1 WHERE journey_id=$1")
            .bind(journey_id)
            .execute(pool)
            .await
            .unwrap();
        let (run_id,): (uuid::Uuid,) = sqlx::query_as(
            "INSERT INTO journeys.journey_runs (journey_id, journey_version, user_id, status, current_node_id) \
             VALUES ($1,1,'usr_erase','waiting','node_wait') RETURNING run_id",
        )
        .bind(journey_id)
        .fetch_one(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO journeys.journey_waiters (run_id, node_id, journey_id, user_id, wait_type, due_at, status) \
             VALUES ($1,'node_wait',$2,'usr_erase','duration', now() + interval '1 hour','waiting')",
        )
        .bind(run_id)
        .bind(journey_id)
        .execute(pool)
        .await
        .unwrap();
        // Send ledger row.
        sqlx::query(
            "INSERT INTO delivery.send_ledger (message_id, user_id, channel, origin, idempotency_key, provider, status) \
             VALUES ('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', \
             'usr_erase','email','api','api:erase-test','ses','queued')",
        )
        .execute(pool)
        .await
        .unwrap();
        (segment_id, run_id)
    }

    #[tokio::test]
    async fn erasure_saga_end_to_end() {
        let Some(main) = TestDb::fresh().await.unwrap() else {
            return;
        };
        let pool = &main.pool;
        let cfg = test_cfg();
        seed_erasure_user(pool).await;
        // Vault PII (KDL = main DB in this test; separate-KDL covered above).
        encrypt_pii(
            pool,
            pool,
            &cfg,
            "usr_erase",
            &json!({"email": "erase-me@example.com", "phone": "+905551234567"}),
        )
        .await
        .unwrap();
        // Profile digests the saga hashes for suppressions.
        let email_digest = email_digest(&cfg, "erase-me@example.com");
        sqlx::query("UPDATE identity.profiles SET email_hash=$2 WHERE user_id=$1")
            .bind("usr_erase")
            .bind(&email_digest)
            .execute(pool)
            .await
            .unwrap();

        let (req, steps) = create_erasure(pool, "api_key:test", "usr_erase", "user_request")
            .await
            .unwrap();
        assert_eq!(req.status, "pending");
        assert_eq!(steps.len(), 9);
        assert_eq!(steps[0].step_name, "block_sends");
        assert_eq!(steps[8].step_name, "audit_bundle");

        // Duplicate while open -> conflict.
        assert!(matches!(
            create_erasure(pool, "api_key:test", "usr_erase", "user_request").await,
            Err(SecurityError::Conflict(_))
        ));

        for _ in 0..40 {
            tick(pool, &cfg).await.unwrap();
            let (current, _) = store::get_request(pool, req.request_id)
                .await
                .unwrap()
                .unwrap();
            if current.status == "completed" {
                break;
            }
            assert_ne!(
                current.status, "failed",
                "saga must not fail: {:?}",
                current.error
            );
        }
        let (done, done_steps) = store::get_request(pool, req.request_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(done.status, "completed", "error: {:?}", done.error);
        assert!(done_steps.iter().all(|s| s.status == "completed"));
        assert!(done.key_destroyed_at.is_some());

        // Canary zeros + suppression positive check.
        let canary = &done.canary_result;
        for key in [
            "profile",
            "identifiers",
            "pii_vault",
            "consents",
            "merge_log",
            "events",
            "segment_membership",
            "segment_dirty_users",
            "journey_runs",
            "journey_waiters",
            "journey_signals",
            "journey_goals",
            "send_ledger",
            "provider_events",
            "outbound_webhook_events",
            "user_daily_features",
            "usage_counters",
        ] {
            assert_eq!(
                canary.get(key).and_then(Value::as_i64),
                Some(0),
                "canary {key}"
            );
        }
        assert!(canary["erasure_suppressions"].as_i64().unwrap_or(0) >= 2);
        assert_eq!(canary["pii_decrypt"], "failed_key_destroyed");

        // Suppression retained (hash-only), profile/PII gone, audit present.
        let (supp,): (i64,) =
            sqlx::query_as("SELECT count(*) FROM delivery.suppressions WHERE reason='erasure'")
                .fetch_one(pool)
                .await
                .unwrap();
        assert!(supp >= 2);
        assert!(store::profile_status(pool, "usr_erase")
            .await
            .unwrap()
            .is_none());
        assert!(decrypt_pii(pool, pool, &cfg, "usr_erase").await.is_err());
        let (audited,): (i64,) =
            sqlx::query_as("SELECT count(*) FROM app.audit_log WHERE event_type='profile.erased'")
                .fetch_one(pool)
                .await
                .unwrap();
        assert_eq!(audited, 1);
        assert!(verify_audit(pool).await.unwrap().ok);

        // Second erasure after completion -> erased (410-class).
        assert!(matches!(
            create_erasure(pool, "api_key:test", "usr_erase", "user_request").await,
            Err(SecurityError::Erased)
        ));
        // Unknown user -> not found.
        assert!(matches!(
            create_erasure(pool, "api_key:test", "usr_nope", "user_request").await,
            Err(SecurityError::NotFound(_))
        ));
        main.teardown().await;
    }

    #[tokio::test]
    async fn dsar_export_contents_exact_keys_and_no_other_user() {
        let Some(main) = TestDb::fresh().await.unwrap() else {
            return;
        };
        let pool = &main.pool;
        let cfg = test_cfg();
        seed_erasure_user(pool).await;
        encrypt_pii(
            pool,
            pool,
            &cfg,
            "usr_erase",
            &json!({"email": "jane@example.com", "first_name": "Jane"}),
        )
        .await
        .unwrap();
        // Identifier row with the hashed email value (as ingest stores it).
        let digest_hex = hex::encode(email_digest(&cfg, "jane@example.com"));
        sqlx::query(
            "INSERT INTO identity.identifiers (identifier_type, value, user_id) \
             VALUES ('email',$1,'usr_erase') ON CONFLICT DO NOTHING",
        )
        .bind(&digest_hex)
        .execute(pool)
        .await
        .unwrap();
        // A second user whose data must never leak into the export.
        sqlx::query("INSERT INTO identity.profiles (user_id) VALUES ('usr_other')")
            .execute(pool)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO events.events (occurred_at, event_id, user_id, type) \
             VALUES (now(), $1, 'usr_other', 'other_event')",
        )
        .bind(uuid::Uuid::now_v7())
        .execute(pool)
        .await
        .unwrap();

        let job = create_dsar_export(pool, "api_key:test", "usr_erase", "json")
            .await
            .unwrap();
        assert_eq!(job.kind, "dsar_access");
        assert_eq!(job.status, "pending");
        for _ in 0..10 {
            tick(pool, &cfg).await.unwrap();
            let current = store::get_export_job(pool, job.export_id)
                .await
                .unwrap()
                .unwrap();
            if current.status == "completed" {
                break;
            }
        }
        let done = store::get_export_job(pool, job.export_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(done.status, "completed", "error: {:?}", done.error);
        let path = done.file_path.clone().unwrap();
        let bytes = tokio::fs::read(format!("{}/{}", cfg.export_dir, path))
            .await
            .unwrap();
        let text = String::from_utf8(bytes).unwrap();
        let bundle: Value = serde_json::from_str(&text).unwrap();
        let keys: Vec<&str> = bundle
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        let mut sorted = keys.clone();
        sorted.sort_unstable();
        assert_eq!(
            sorted,
            vec![
                "consents",
                "erasure_requests",
                "events",
                "exported_at",
                "identifiers",
                "journey_runs",
                "profile",
                "segment_memberships",
                "sends",
                "suppressions",
                "user_id",
            ]
        );
        // Decrypted email present; other user's canary absent everywhere.
        assert!(text.contains("jane@example.com"));
        assert!(text.contains("Jane"));
        assert!(!text.contains("usr_other"));
        assert!(!text.contains("other_event"));
        assert!(bundle["identifiers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|i| i["value"] == "jane@example.com"));
        assert_eq!(bundle["events"].as_array().unwrap().len(), 1);
        assert_eq!(bundle["sends"].as_array().unwrap().len(), 1);

        // CSV variant: header + long-form rows.
        let csv_job = create_dsar_export(pool, "api_key:test", "usr_erase", "csv")
            .await
            .unwrap();
        for _ in 0..10 {
            tick(pool, &cfg).await.unwrap();
            let current = store::get_export_job(pool, csv_job.export_id)
                .await
                .unwrap()
                .unwrap();
            if current.status == "completed" {
                break;
            }
        }
        let csv_done = store::get_export_job(pool, csv_job.export_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(csv_done.status, "completed");
        let csv_path = csv_done.file_path.clone().unwrap();
        let csv_text = tokio::fs::read_to_string(format!("{}/{}", cfg.export_dir, csv_path))
            .await
            .unwrap();
        assert!(csv_text.starts_with("section,id,timestamp,payload_json"));
        assert!(csv_text.contains("events,"));
        assert!(csv_text.contains("order_completed"));
        main.teardown().await;
    }

    #[tokio::test]
    async fn retention_purge_dry_run_then_execute() {
        let Some(main) = TestDb::fresh().await.unwrap() else {
            return;
        };
        let pool = &main.pool;
        let cfg = test_cfg();
        // Old partition with an old event (partition maintenance normally
        // owns creation; the test creates it directly).
        sqlx::query(
            "CREATE TABLE events.events_p20200101 PARTITION OF events.events \
             FOR VALUES FROM ('2020-01-01 00:00:00+00') TO ('2020-01-02 00:00:00+00')",
        )
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO events.events (occurred_at, event_id, user_id, type) \
             VALUES ('2020-01-01T12:00:00Z', $1, 'usr_old', 'old_event')",
        )
        .bind(uuid::Uuid::now_v7())
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO events.ingest_dedupe (event_id, expires_at) \
             VALUES ($1, now() - interval '2 days')",
        )
        .bind(uuid::Uuid::now_v7())
        .execute(pool)
        .await
        .unwrap();

        let dry = retention_purge(pool, &cfg, "api_key:test", true)
            .await
            .unwrap();
        assert_eq!(dry["dry_run"], true);
        assert_eq!(dry["executed"], false);
        let partitions = dry["candidates"]["events_partitions"]
            .as_array()
            .unwrap()
            .clone();
        assert!(partitions.iter().any(|p| p == "events_p20200101"));
        assert_eq!(dry["candidates"]["events_rows"], 1);
        // Dry run deleted nothing.
        let (still,): (bool,) =
            sqlx::query_as("SELECT to_regclass('events.events_p20200101') IS NOT NULL")
                .fetch_one(pool)
                .await
                .unwrap();
        assert!(still);
        // The dry-run audit entry is committed (not rolled back on return).
        let (dry_audits,): (i64,) = sqlx::query_as(
            "SELECT count(*) FROM app.audit_log \
              WHERE event_type='privacy.retention.purge.dry_run'",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(dry_audits, 1);

        // Expired DSAR export file on disk must be deleted by the purge
        // (its export_jobs row is removed too).
        std::fs::create_dir_all(&cfg.export_dir).unwrap();
        let export_id = uuid::Uuid::now_v7();
        let export_rel = format!("{export_id}.json");
        std::fs::write(format!("{}/{}", cfg.export_dir, export_rel), b"{}").unwrap();
        sqlx::query(
            "INSERT INTO analytics.export_jobs (export_id, kind, status, file_path, created_at) \
             VALUES ($1, 'dsar_access', 'completed', $2, now() - interval '8 days')",
        )
        .bind(export_id)
        .bind(&export_rel)
        .execute(pool)
        .await
        .unwrap();

        let executed = retention_purge(pool, &cfg, "api_key:test", false)
            .await
            .unwrap();
        assert_eq!(executed["executed"], true);
        assert!(
            !std::path::Path::new(&format!("{}/{}", cfg.export_dir, export_rel)).exists(),
            "expired export file must be removed from disk"
        );
        let (export_rows,): (i64,) =
            sqlx::query_as("SELECT count(*) FROM analytics.export_jobs WHERE export_id = $1")
                .bind(export_id)
                .fetch_one(pool)
                .await
                .unwrap();
        assert_eq!(export_rows, 0);
        let (gone,): (bool,) =
            sqlx::query_as("SELECT to_regclass('events.events_p20200101') IS NULL")
                .fetch_one(pool)
                .await
                .unwrap();
        assert!(gone, "expired partition must be dropped");
        let (dedupe_left,): (i64,) = sqlx::query_as("SELECT count(*) FROM events.ingest_dedupe")
            .fetch_one(pool)
            .await
            .unwrap();
        assert_eq!(dedupe_left, 0);
        main.teardown().await;
    }
}
