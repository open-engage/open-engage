use crate::crypto::hmac_sha256_parts;

use open_engage_contracts::Config;

use super::*;

use super::model::rand_bytes;
use aes_gcm::aead::{Aead, Payload};
use aes_gcm::aes::cipher::{BlockCipherDecrypt, BlockCipherEncrypt, KeyInit};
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
pub(super) fn hmac_sha256(key: &[u8], msg: &[u8]) -> [u8; 32] {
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

use aes_gcm::aes::Aes256;

type Block = aes_gcm::aes::Block;

pub(super) fn aes256_encrypt_block(key: &[u8; 32], block: &mut [u8; 16]) -> Result<()> {
    let cipher = Aes256::new_from_slice(key)
        .map_err(|_| SecurityError::Crypto("invalid kek length".to_string()))?;
    let mut b = Block::from(*block);
    cipher.encrypt_block(&mut b);
    block.copy_from_slice(&b);
    Ok(())
}

pub(super) fn aes256_decrypt_block(key: &[u8; 32], block: &mut [u8; 16]) -> Result<()> {
    let cipher = Aes256::new_from_slice(key)
        .map_err(|_| SecurityError::Crypto("invalid kek length".to_string()))?;
    let mut b = Block::from(*block);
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

pub fn pii_aad(user_id: &str, key_id: uuid::Uuid, wrap: &str) -> String {
    format!("oe:pii:v1|user={user_id}|key={key_id}|wrap={wrap}")
}

pub(super) fn gcm_encrypt(
    dek: &[u8; 32],
    aad: &str,
    plaintext: &[u8],
) -> Result<(Vec<u8>, Vec<u8>, Vec<u8>)> {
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
            &aes_gcm::Nonce::from(nonce_arr),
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

pub(super) fn gcm_decrypt(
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
            &aes_gcm::Nonce::from({
                let arr: [u8; 12] = nonce.try_into().map_err(|_| {
                    SecurityError::Crypto("invalid nonce length".to_string())
                })?;
                arr
            }),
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
