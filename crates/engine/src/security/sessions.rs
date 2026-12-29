use chrono::Utc;
use serde_json::{json, Value};
use subtle::ConstantTimeEq;

use crate::crypto::{b64url_nopad, hmac_sha256_parts};

use open_engage_contracts::Config;

use super::*;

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
