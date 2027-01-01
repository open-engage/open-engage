use chrono::{DateTime, Utc};
use open_engage_contracts::Config;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

// ---------------------------------------------------------------------------
// Deterministic message identity (01 §9.1)
// ---------------------------------------------------------------------------

pub fn journey_message_id(run_id: &str, node_id: &str, journey_version: i64) -> (String, String) {
    let input = format!("{run_id}:{node_id}:{journey_version}");
    let message_id = hex::encode(Sha256::digest(input.as_bytes()));
    let key = format!("journey:{run_id}:{node_id}:{journey_version}");
    (message_id, key)
}

pub fn api_message_id(k: &str) -> (String, String) {
    let message_id = hex::encode(Sha256::digest(format!("api:{k}").as_bytes()));
    (message_id, format!("api:{k}"))
}

// ---------------------------------------------------------------------------
// Signed list cursors (keyset on (created_at, id))
// ---------------------------------------------------------------------------

pub fn encode_cursor(key: &[u8], created_at: DateTime<Utc>, id: &str) -> String {
    use base64::Engine;
    let payload = json!({
        "v": 1,
        "created_at": created_at.format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string(),
        "id": id,
        "exp": Utc::now().timestamp() + 3600,
    });
    let payload_b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .encode(serde_json::to_vec(&payload).unwrap_or_default());
    let sig = crate::crypto::hmac_sha256(key, payload_b64.as_bytes());
    let sig_b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(sig);
    format!("{payload_b64}.{sig_b64}")
}

pub fn decode_cursor(key: &[u8], token: &str) -> Option<(DateTime<Utc>, String)> {
    use base64::Engine;
    let (payload_b64, sig_b64) = token.split_once('.')?;
    let sig = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(sig_b64)
        .ok()?;
    let expected = crate::crypto::hmac_sha256(key, payload_b64.as_bytes());
    if !crate::crypto::ct_eq(&sig, &expected) {
        return None;
    }
    let raw = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload_b64)
        .ok()?;
    let v: Value = serde_json::from_slice(&raw).ok()?;
    if v.get("v").and_then(|x| x.as_i64()) != Some(1) {
        return None;
    }
    let exp = v.get("exp").and_then(|x| x.as_i64())?;
    if exp <= Utc::now().timestamp() {
        return None;
    }
    let created = v.get("created_at").and_then(|x| x.as_str())?;
    let dt = DateTime::parse_from_rfc3339(created).ok()?;
    let id = v.get("id").and_then(|x| x.as_str())?.to_string();
    Some((dt.with_timezone(&Utc), id))
}

// ---------------------------------------------------------------------------
// Secret encryption (AES-256-GCM under a key derived from the master key)
// ---------------------------------------------------------------------------

fn derived_key(master_key: &[u8], info: &str) -> [u8; 32] {
    let out = crate::crypto::hmac_sha256(master_key, info.as_bytes());
    let mut key = [0u8; 32];
    key.copy_from_slice(&out[..32]);
    key
}

pub fn encrypt_secret(master_key: &[u8], plaintext: &str) -> Option<(Vec<u8>, Vec<u8>)> {
    use aes_gcm::aead::{Aead, KeyInit};
    use aes_gcm::{Aes256Gcm, Nonce};
    let mut nonce_bytes = [0u8; 12];
    rand::RngCore::fill_bytes(&mut rand::thread_rng(), &mut nonce_bytes);
    let cipher = match Aes256Gcm::new_from_slice(&derived_key(
        master_key,
        "openengage:v1:destination-secret",
    )) {
        Ok(c) => c,
        Err(_) => return None,
    };
    let ct = cipher
        .encrypt(&Nonce::from(nonce_bytes), plaintext.as_bytes())
        .ok()?;
    Some((ct, nonce_bytes.to_vec()))
}

pub fn decrypt_secret(master_key: &[u8], ciphertext: &[u8], nonce: &[u8]) -> Option<String> {
    use aes_gcm::aead::{Aead, KeyInit};
    use aes_gcm::{Aes256Gcm, Nonce};
    if nonce.len() != 12 {
        return None;
    }
    let cipher = match Aes256Gcm::new_from_slice(&derived_key(
        master_key,
        "openengage:v1:destination-secret",
    )) {
        Ok(c) => c,
        Err(_) => return None,
    };
    let nonce_arr: [u8; 12] = nonce.try_into().ok()?;
    let pt = cipher.decrypt(&Nonce::from(nonce_arr), ciphertext).ok()?;
    String::from_utf8(pt).ok()
}

/// Encrypt a PII-vault JSON payload: returns (ciphertext w/o tag, nonce,
/// tag). Decryption tries this direct scheme; vaults written by a future
/// identity worker with wrapped DEKs need that worker's unwrapping (see
/// summary conflict note).
pub fn encrypt_pii_vault(
    master_key: &[u8],
    plaintext_json: &str,
) -> Option<(Vec<u8>, Vec<u8>, Vec<u8>)> {
    use aes_gcm::aead::{Aead, KeyInit};
    use aes_gcm::{Aes256Gcm, Nonce};
    let mut nonce_bytes = [0u8; 12];
    rand::RngCore::fill_bytes(&mut rand::thread_rng(), &mut nonce_bytes);
    let cipher = match Aes256Gcm::new_from_slice(&derived_key(master_key, "openengage:v1:pii")) {
        Ok(c) => c,
        Err(_) => return None,
    };
    let ct = cipher
        .encrypt(&Nonce::from(nonce_bytes), plaintext_json.as_bytes())
        .ok()?;
    if ct.len() < 16 {
        return None;
    }
    let (body, tag) = ct.split_at(ct.len() - 16);
    Some((body.to_vec(), nonce_bytes.to_vec(), tag.to_vec()))
}

pub fn decrypt_pii_vault(
    master_key: &[u8],
    ciphertext: &[u8],
    nonce: &[u8],
    tag: &[u8],
) -> Option<Value> {
    use aes_gcm::aead::{Aead, KeyInit};
    use aes_gcm::{Aes256Gcm, Nonce};
    if nonce.len() != 12 || tag.len() != 16 {
        return None;
    }
    let cipher = match Aes256Gcm::new_from_slice(&derived_key(master_key, "openengage:v1:pii")) {
        Ok(c) => c,
        Err(_) => return None,
    };
    let mut combined = ciphertext.to_vec();
    combined.extend_from_slice(tag);
    let pt = cipher
        .decrypt(
            &{
                let nonce_arr: [u8; 12] = nonce.try_into().ok()?;
                Nonce::from(nonce_arr)
            },
            combined.as_slice(),
        )
        .ok()?;
    serde_json::from_slice(&pt).ok()
}

pub fn generate_signing_secret() -> String {
    use base64::Engine;
    let mut bytes = [0u8; 32];
    rand::RngCore::fill_bytes(&mut rand::thread_rng(), &mut bytes);
    format!(
        "whsec_{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
    )
}

pub fn signing_secret_prefix(secret: &str) -> String {
    secret.chars().take(10).collect()
}

// ---------------------------------------------------------------------------
// Unsubscribe tokens (01 §13.3) + recipient hashing
// ---------------------------------------------------------------------------

pub fn unsubscribe_secret(cfg: &Config) -> Vec<u8> {
    match std::env::var("OPENENGAGE_UNSUBSCRIBE_SECRET") {
        Ok(v) if !v.is_empty() => v.into_bytes(),
        _ => cfg.master_key.clone(),
    }
}

/// Public origin used in unsubscribe links and provider status callbacks:
/// `OPENENGAGE_PUBLIC_BASE_URL`, then the framework's `APP_URL`, then the
/// local development default.
pub fn public_base_url() -> String {
    std::env::var("OPENENGAGE_PUBLIC_BASE_URL")
        .or_else(|_| std::env::var("APP_URL"))
        .unwrap_or_else(|_| "http://localhost:8080".into())
        .trim_end_matches('/')
        .to_string()
}

pub fn mint_unsubscribe_token(secret: &[u8], user_id: &str) -> String {
    let exp = Utc::now().timestamp() + 30 * 86400;
    let payload = json!({
        "user_id": user_id,
        "channel": "email",
        "purpose": "marketing",
        "exp": exp,
    });
    let payload_b64 =
        crate::crypto::b64url_nopad(&serde_json::to_vec(&payload).unwrap_or_default());
    let sig = crate::crypto::hmac_sha256(secret, payload_b64.as_bytes());
    format!("{payload_b64}.{}", crate::crypto::b64url_nopad(&sig))
}

pub fn verify_unsubscribe_token(
    secret: &[u8],
    token: &str,
    now_unix: i64,
) -> std::result::Result<String, String> {
    let (payload_b64, sig_b64) = token
        .split_once('.')
        .ok_or_else(|| "malformed token".to_string())?;
    use base64::Engine;
    let sig = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(sig_b64)
        .map_err(|_| "malformed token".to_string())?;
    if !crate::crypto::ct_eq(
        &sig,
        &crate::crypto::hmac_sha256(secret, payload_b64.as_bytes()),
    ) {
        return Err("bad signature".into());
    }
    let raw = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload_b64)
        .map_err(|_| "malformed token".to_string())?;
    let v: Value = serde_json::from_slice(&raw).map_err(|_| "malformed payload".to_string())?;
    let exp = v
        .get("exp")
        .and_then(|x| x.as_i64())
        .ok_or_else(|| "missing expiry".to_string())?;
    if exp <= now_unix {
        return Err("token expired".into());
    }
    if v.get("channel").and_then(|x| x.as_str()) != Some("email") {
        return Err("wrong channel".into());
    }
    v.get("user_id")
        .and_then(|x| x.as_str())
        .map(|s| s.to_string())
        .ok_or_else(|| "missing user_id".to_string())
}

pub fn hmac_hash(key: &[u8], channel: &str, value: &str) -> Vec<u8> {
    crate::crypto::hmac_sha256(key, format!("{channel}|{value}").as_bytes())
}

pub fn normalize_address(channel: &str, address: &str) -> String {
    let trimmed = address.trim();
    if channel == "email" {
        trimmed.to_lowercase()
    } else {
        trimmed.to_string()
    }
}

/// Recipient hash for ledger/suppressions: the profile's keyed hash when
/// present, otherwise HMAC over the address, otherwise over the user id.
pub fn recipient_hash_for(
    cfg: &Config,
    channel: &str,
    user_id: &str,
    profile_hash: Option<&[u8]>,
    address: Option<&str>,
) -> Vec<u8> {
    if let Some(h) = profile_hash {
        if h.len() == 32 {
            return h.to_vec();
        }
    }
    if let Some(addr) = address {
        if !addr.trim().is_empty() {
            return hmac_hash(
                &cfg.pii_hash_key,
                channel,
                &normalize_address(channel, addr),
            );
        }
    }
    hmac_hash(&cfg.pii_hash_key, channel, user_id)
}
