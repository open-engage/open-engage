use serde_json::Value;
use sqlx::PgConnection;

// ---------------------------------------------------------------------------
// Identifier normalization / hashing (shared with identity rules 02 §5)
// ---------------------------------------------------------------------------

/// Default blocked placeholder values (`identity.blocked_values` setting,
/// 02-schema-notes §5.3). Checked after normalization, case-insensitive.
pub const DEFAULT_BLOCKED_VALUES: &[&str] = &[
    "",
    "unknown",
    "null",
    "n/a",
    "anonymous",
    "test@test.com",
    "test@example.com",
    "example@example.com",
];

#[derive(Debug, Clone, PartialEq)]
pub enum NormalizeError {
    Blocked,
    Invalid(String),
}

impl std::fmt::Display for NormalizeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            NormalizeError::Blocked => write!(f, "identifier value is blocked"),
            NormalizeError::Invalid(m) => write!(f, "invalid identifier: {m}"),
        }
    }
}

/// Normalized identifier: `logical` is the in-memory canonical form used for
/// parity hashing (never persisted raw for email/phone); `stored` is what
/// lands in `identity.identifiers.value` (hex HMAC for email/phone).
#[derive(Debug, Clone, PartialEq)]
pub struct NormalizedIdentifier {
    pub identifier_type: String,
    pub logical: String,
    pub stored: String,
}

pub fn is_blocked(logical: &str, blocked: &[String]) -> bool {
    let lower = logical.to_lowercase();
    blocked.iter().any(|b| b.to_lowercase() == lower)
}

pub fn normalize_identifier(
    ty: &str,
    raw: &str,
    pii_hash_key: &[u8],
    blocked: &[String],
) -> std::result::Result<NormalizedIdentifier, NormalizeError> {
    let logical = match ty {
        "email" => {
            let v = raw.trim().to_lowercase();
            let v = v.split_whitespace().collect::<Vec<_>>().join(" ");
            if v.len() > 320 || !v.contains('@') {
                return Err(NormalizeError::Invalid("email".into()));
            }
            v
        }
        "phone" => {
            let v: String = raw
                .chars()
                .filter(|c| !matches!(c, ' ' | '-' | '(' | ')' | '.'))
                .collect::<String>()
                .trim()
                .to_string();
            if !valid_e164(&v) {
                return Err(NormalizeError::Invalid("phone".into()));
            }
            v
        }
        "external_id" | "anonymous_id" => {
            let v = raw.trim().to_string();
            if v.is_empty() || v.len() > 255 {
                return Err(NormalizeError::Invalid(ty.into()));
            }
            v
        }
        _ => return Err(NormalizeError::Invalid(ty.into())),
    };
    if is_blocked(&logical, blocked) {
        return Err(NormalizeError::Blocked);
    }
    let stored = if ty == "email" || ty == "phone" {
        hash_identifier(pii_hash_key, ty, &logical)
    } else {
        logical.clone()
    };
    Ok(NormalizedIdentifier {
        identifier_type: ty.to_string(),
        logical,
        stored,
    })
}

fn valid_e164(v: &str) -> bool {
    let bytes = v.as_bytes();
    if bytes.len() < 8 || bytes.len() > 16 || bytes[0] != b'+' {
        return false;
    }
    if !(b'1'..=b'9').contains(&bytes[1]) {
        return false;
    }
    bytes[1..].iter().all(|b| b.is_ascii_digit())
}

/// `HMAC-SHA-256(PII_HASH_KEY, "<type>|<logical>")` as lowercase hex
/// (03 §4.4; 02-schema-notes §5.1 wording differs — see seam note above).
pub fn hash_identifier(pii_hash_key: &[u8], ty: &str, logical: &str) -> String {
    use sha2::{Digest, Sha256};
    // Manual HMAC-SHA-256 (RFC 2104) to avoid fallible key constructors.
    let mut key_block = [0u8; 64];
    if pii_hash_key.len() > 64 {
        let hashed = Sha256::digest(pii_hash_key);
        key_block[..32].copy_from_slice(&hashed);
    } else {
        key_block[..pii_hash_key.len()].copy_from_slice(pii_hash_key);
    }
    let msg = format!("{ty}|{logical}");
    let mut inner = Sha256::new();
    for b in &key_block {
        inner.update([b ^ 0x36]);
    }
    inner.update(msg.as_bytes());
    let inner_hash = inner.finalize();
    let mut outer = Sha256::new();
    for b in &key_block {
        outer.update([b ^ 0x5c]);
    }
    outer.update(inner_hash);
    hex::encode(outer.finalize())
}

pub fn default_blocked_values() -> Vec<String> {
    DEFAULT_BLOCKED_VALUES
        .iter()
        .map(|s| s.to_string())
        .collect()
}

/// Blocked values from `app.settings` (`identity.blocked_values`), falling
/// back to defaults when unset/unreadable.
pub async fn blocked_values(conn: &mut PgConnection) -> Vec<String> {
    let row: Option<(Value,)> =
        sqlx::query_as("SELECT value FROM app.settings WHERE key = 'identity.blocked_values'")
            .fetch_optional(&mut *conn)
            .await
            .ok()
            .flatten();
    match row {
        Some((Value::Array(items),)) => {
            let vals: Vec<String> = items
                .iter()
                .filter_map(|v| v.as_str().map(|s| s.to_string()))
                .collect();
            if vals.is_empty() {
                default_blocked_values()
            } else {
                vals
            }
        }
        _ => default_blocked_values(),
    }
}
