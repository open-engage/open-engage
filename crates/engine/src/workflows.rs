//! X1–X4 workflow helpers: TOTP, recovery codes, invitations, device tokens,
//! engagement telemetry and channel-limit enforcement.

use hmac::{Hmac, KeyInit, Mac};
use sha1::Sha1;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

const BASE32_ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";

pub fn base32_encode(bytes: &[u8]) -> String {
    let mut out = String::new();
    let mut buffer: u32 = 0;
    let mut bits = 0u32;
    for byte in bytes {
        buffer = (buffer << 8) | u32::from(*byte);
        bits += 8;
        while bits >= 5 {
            let index = ((buffer >> (bits - 5)) & 31) as usize;
            out.push(BASE32_ALPHABET[index] as char);
            bits -= 5;
        }
    }
    if bits > 0 {
        let index = ((buffer << (5 - bits)) & 31) as usize;
        out.push(BASE32_ALPHABET[index] as char);
    }
    out
}

pub fn base32_decode(raw: &str) -> Option<Vec<u8>> {
    let cleaned: Vec<u8> = raw
        .bytes()
        .filter(|b| !b.is_ascii_whitespace() && *b != b'=')
        .map(|b| b.to_ascii_uppercase())
        .collect();
    let mut out = Vec::new();
    let mut buffer: u32 = 0;
    let mut bits = 0u32;
    for ch in cleaned {
        let value = BASE32_ALPHABET.iter().position(|c| *c == ch)? as u32;
        buffer = (buffer << 5) | value;
        bits += 5;
        if bits >= 8 {
            out.push(((buffer >> (bits - 8)) & 0xff) as u8);
            bits -= 8;
        }
    }
    Some(out)
}

pub fn totp_code(secret: &str, counter: u64) -> Option<String> {
    let key = base32_decode(secret)?;
    let Ok(mut mac) = Hmac::<Sha1>::new_from_slice(&key) else {
        return None;
    };
    mac.update(&counter.to_be_bytes());
    let digest = mac.finalize().into_bytes();
    let offset = (digest[digest.len() - 1] & 0x0f) as usize;
    let binary = (u32::from(digest[offset] & 0x7f) << 24)
        | (u32::from(digest[offset + 1]) << 16)
        | (u32::from(digest[offset + 2]) << 8)
        | u32::from(digest[offset + 3]);
    Some(format!("{:06}", binary % 1_000_000))
}

pub fn verify_totp(secret: &str, code: &str, now_secs: u64) -> bool {
    let code = code.trim();
    if code.len() != 6 || !code.chars().all(|c| c.is_ascii_digit()) {
        return false;
    }
    let counter = now_secs / 30;
    for delta in [0i64, -1, 1] {
        let candidate = counter.saturating_add_signed(delta);
        if let Some(expected) = totp_code(secret, candidate) {
            let eq: bool = expected.as_bytes().ct_eq(code.as_bytes()).into();
            if eq {
                return true;
            }
        }
    }
    false
}

pub fn hash_recovery_code(code: &str) -> String {
    hex::encode(Sha256::digest(code.trim().to_uppercase().as_bytes()))
}

pub fn generate_token(bytes: usize) -> String {
    use rand::RngCore;
    let mut buf = vec![0u8; bytes];
    rand::thread_rng().fill_bytes(&mut buf);
    hex::encode(buf)
}

/// Encrypt a TOTP secret at rest (AES-256-GCM via the delivery secret
/// envelope). Stored form: `enc1:<nonce b64url>:<ciphertext b64url>`.
pub fn encrypt_totp_secret(master_key: &[u8], secret: &str) -> Option<String> {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
    let (ct, nonce) = crate::delivery::encrypt_secret(master_key, secret)?;
    Some(format!(
        "enc1:{}:{}",
        URL_SAFE_NO_PAD.encode(nonce),
        URL_SAFE_NO_PAD.encode(ct)
    ))
}

/// Decrypt a stored TOTP secret. Legacy plaintext rows (pre-encryption)
/// are returned unchanged so existing enrollments keep verifying and are
/// migrated to the encrypted form on the next verified upsert.
pub fn decrypt_totp_secret(master_key: &[u8], stored: &str) -> Option<String> {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
    let Some(rest) = stored.strip_prefix("enc1:") else {
        return Some(stored.to_string());
    };
    let (nonce_b64, ct_b64) = rest.split_once(':')?;
    let nonce = URL_SAFE_NO_PAD.decode(nonce_b64).ok()?;
    let ct = URL_SAFE_NO_PAD.decode(ct_b64).ok()?;
    crate::delivery::decrypt_secret(master_key, &ct, &nonce)
}

pub fn generate_totp_secret() -> String {
    let mut buf = [0u8; 20];
    rand::RngCore::fill_bytes(&mut rand::thread_rng(), &mut buf);
    base32_encode(&buf)
}

pub fn generate_recovery_codes(count: usize) -> (Vec<String>, Vec<String>) {
    use rand::RngCore;
    let mut codes = Vec::new();
    let mut hashes = Vec::new();
    for _ in 0..count {
        let mut buf = [0u8; 6];
        rand::thread_rng().fill_bytes(&mut buf);
        let raw = hex::encode(buf).to_uppercase();
        let code = format!("{}-{}", &raw[..4], &raw[4..8]);
        hashes.push(hash_recovery_code(&code));
        codes.push(code);
    }
    (codes, hashes)
}

pub fn verify_recovery_code(code: &str, hashes: &[String]) -> Option<usize> {
    let hash = hash_recovery_code(code);
    hashes.iter().position(|candidate| {
        let eq: bool = candidate.as_bytes().ct_eq(hash.as_bytes()).into();
        eq
    })
}

/// Dedupe key for engagement telemetry. Uses the supplied key when present,
/// otherwise derives a deterministic canonical key from the logical fields.
pub fn engagement_dedupe_key(
    event_type: &str,
    message_id: Option<&str>,
    user_id: &str,
    occurred_at: &str,
    supplied: Option<&str>,
) -> String {
    if let Some(key) = supplied.filter(|k| !k.trim().is_empty()) {
        return key.trim().chars().take(255).collect();
    }
    let input = format!(
        "{}|{}|{}|{}",
        event_type,
        message_id.unwrap_or(""),
        user_id,
        occurred_at
    );
    hex::encode(Sha256::digest(input.as_bytes()))
}

/// Device token fingerprint (never store the raw token).
pub fn device_token_hash(token: &str) -> [u8; 32] {
    let digest = Sha256::digest(token.as_bytes());
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    out
}

pub fn token_prefix(token: &str) -> String {
    token.chars().take(8).collect()
}

/// Compare and consume a recovery code, returning the remaining hashes.
pub fn consume_recovery_code(code: &str, hashes: &[String]) -> Option<Vec<String>> {
    let index = verify_recovery_code(code, hashes)?;
    let mut remaining = hashes.to_vec();
    remaining.remove(index);
    Some(remaining)
}
