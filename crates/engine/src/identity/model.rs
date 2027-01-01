use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde_json::{Map, Value};
use sqlx::postgres::PgConnection;
use sqlx::PgPool;
use uuid::Uuid;

/// Stable internal customer identifier. New customers receive UUIDv7 values;
/// legacy `usr_*` ids map to a stable UUID alias in `identity.customer_ids`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct CustomerId(Uuid);

impl CustomerId {
    pub fn new_v7() -> Self {
        Self(Uuid::now_v7())
    }

    pub fn from_uuid(uuid: Uuid) -> Self {
        Self(uuid)
    }

    pub fn as_uuid(&self) -> Uuid {
        self.0
    }

    pub fn into_uuid(self) -> Uuid {
        self.0
    }
}

impl fmt::Display for CustomerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for CustomerId {
    type Err = IdentityError;

    fn from_str(value: &str) -> Result<Self> {
        Uuid::parse_str(value)
            .map(CustomerId)
            .map_err(|_| IdentityError::Invalid(format!("invalid customer id: {value}")))
    }
}

#[derive(Debug, Clone)]
pub struct ResolveInput {
    pub identifiers: Vec<IdentifierInput>,
    pub attributes: Option<Map<String, Value>>,
    pub vault_fields: Map<String, Value>,
    pub trigger: String,
}

#[derive(Debug, Clone)]
pub struct MergeRequest {
    pub source_user_id: String,
    pub target_user_id: String,
    pub dry_run: bool,
    pub reason: Option<String>,
    pub trigger: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsentStatus {
    pub user_id: String,
    pub channel: String,
    pub purpose: String,
    pub status: String,
    pub occurred_at: DateTime<Utc>,
    pub recorded_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct QuarantineDisposition {
    pub merge_id: Uuid,
    pub status: String,
    pub source_user_id: String,
    pub target_user_id: String,
    pub applied_merge_id: Option<Uuid>,
}

#[derive(Debug, Clone)]
pub struct IdentityKeys {
    pub pii_hash_key: Vec<u8>,
    pub master_key: Vec<u8>,
    /// Key-destruction-ledger pool (main DB clone when no KDL DSN configured).
    pub kdl: PgPool,
}

#[derive(Debug, thiserror::Error)]
pub enum IdentityError {
    #[error("identifier blocked")]
    Blocked,
    #[error("invalid identifier: {0}")]
    Invalid(String),
    #[error("profile not found")]
    ProfileNotFound,
    #[error("user erased")]
    UserErased,
    #[error("merge not found")]
    MergeNotFound,
    #[error("merge conflict: {0}")]
    MergeConflict(String),
    #[error("unmerge not latest")]
    UnmergeNotLatest,
    #[error("unmerge window expired")]
    UnmergeWindowExpired,
    #[error("storage: {0}")]
    Storage(String),
}

pub type Result<T> = std::result::Result<T, IdentityError>;

impl From<sqlx::Error> for IdentityError {
    fn from(e: sqlx::Error) -> Self {
        IdentityError::Storage(e.to_string())
    }
}

impl From<open_engage_storage::StorageError> for IdentityError {
    fn from(e: open_engage_storage::StorageError) -> Self {
        IdentityError::Storage(e.to_string())
    }
}

pub const BLOCKED_VALUES: [&str; 8] = [
    "",
    "unknown",
    "anonymous",
    "null",
    "n/a",
    "test@test.com",
    "test@example.com",
    "example@example.com",
];

pub const SUPPRESSION_REASONS: [&str; 7] = [
    "bounce",
    "complaint",
    "unsubscribe",
    "manual",
    "erasure",
    "twilio_opt_out",
    "invalid",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdentKind {
    Email,
    Phone,
    AnonymousId,
    ExternalId,
    DeviceId,
}

impl IdentKind {
    pub fn as_str(self) -> &'static str {
        match self {
            IdentKind::Email => "email",
            IdentKind::Phone => "phone",
            IdentKind::AnonymousId => "anonymous_id",
            IdentKind::ExternalId => "external_id",
            IdentKind::DeviceId => "device_id",
        }
    }

    /// Deterministic target priority (lower wins): external > email >
    /// phone > anonymous > device (schema-notes §5.6).
    pub fn priority(self) -> u8 {
        match self {
            IdentKind::ExternalId => 0,
            IdentKind::Email => 1,
            IdentKind::Phone => 2,
            IdentKind::AnonymousId => 3,
            IdentKind::DeviceId => 4,
        }
    }

    pub fn parse(s: &str) -> Option<IdentKind> {
        match s {
            "email" => Some(IdentKind::Email),
            "phone" => Some(IdentKind::Phone),
            "anonymous_id" => Some(IdentKind::AnonymousId),
            "external_id" => Some(IdentKind::ExternalId),
            "device_id" => Some(IdentKind::DeviceId),
            _ => None,
        }
    }

    pub fn is_pii(self) -> bool {
        matches!(self, IdentKind::Email | IdentKind::Phone)
    }
}

#[derive(Debug, Clone)]
pub struct IdentifierInput {
    pub kind: IdentKind,
    pub value: String,
}

#[derive(Debug, Clone)]
pub struct Resolution {
    pub user_id: String,
    pub quarantined: bool,
}

#[derive(Debug, Clone)]
pub struct MergeCounts {
    pub events: i64,
    pub identifiers: i64,
    pub consents: i64,
    pub memberships: i64,
    pub open_runs: i64,
}

#[derive(Debug, Clone)]
pub struct MergeOutcome {
    pub dry_run: bool,
    pub merge_id: Option<Uuid>,
    pub source_user_id: String,
    pub target_user_id: String,
    pub created_by: Option<String>,
    pub created_at: Option<DateTime<Utc>>,
    pub moved: MergeCounts,
    pub conflicts: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct UnmergeOutcome {
    pub merge_id: Uuid,
    pub unmerge_id: Uuid,
    pub source_user_id: String,
    pub target_user_id: String,
    pub unmerged_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct IdView {
    pub type_: String,
    pub value: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct ProfileView {
    pub user_id: String,
    pub anonymous_id: Option<String>,
    pub identifiers: Vec<IdView>,
    pub attributes: Value,
    pub status: String,
    pub merged_into: Option<String>,
    pub erased_at: Option<DateTime<Utc>>,
    pub first_seen_at: DateTime<Utc>,
    pub last_seen_at: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub event_count: i64,
    pub suppressed: bool,
    pub suppression_reasons: Vec<String>,
    pub pii_unmasked: bool,
}

#[derive(Debug, Clone)]
pub struct SuppressOutcome {
    pub user_id: String,
    pub channel: String,
    pub reason: String,
    pub suppressed_at: DateTime<Utc>,
    pub expires_at: Option<DateTime<Utc>>,
    pub cancelled_open_runs: i64,
}

// ---------------------------------------------------------------- primitives

pub use crate::crypto::hmac_sha256;

pub fn pii_hash_bytes(keys: &IdentityKeys, kind: &str, normalized: &str) -> Vec<u8> {
    hmac_sha256(
        &keys.pii_hash_key,
        format!("{kind}|{normalized}").as_bytes(),
    )
}

pub fn new_user_id() -> String {
    format!("usr_{}", Uuid::now_v7().simple())
}

pub fn normalize_email(raw: &str) -> Result<String> {
    let collapsed = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    let lowered = collapsed.to_lowercase();
    if lowered.len() > 320 {
        return Err(IdentityError::Invalid(
            "email exceeds 320 characters".into(),
        ));
    }
    let parts: Vec<&str> = lowered.split('@').collect();
    let well_formed =
        parts.len() == 2 && !parts[0].is_empty() && !parts[1].is_empty() && !lowered.contains(' ');
    match well_formed {
        true => Ok(lowered),
        false => Err(IdentityError::Invalid("email is malformed".into())),
    }
}

pub fn normalize_phone(raw: &str) -> Result<String> {
    let stripped: String = raw
        .chars()
        .filter(|c| !matches!(c, ' ' | '-' | '(' | ')' | '.'))
        .collect();
    let bytes = stripped.as_bytes();
    let digits = bytes.len().saturating_sub(1);
    let first_digit_ok = bytes.get(1).is_some_and(|b| (b'1'..=b'9').contains(b));
    let rest_digits = bytes.iter().skip(1).all(|b| b.is_ascii_digit());
    let ok =
        bytes.first() == Some(&b'+') && first_digit_ok && rest_digits && (8..=15).contains(&digits);
    match ok {
        true => Ok(stripped),
        false => Err(IdentityError::Invalid("phone is not E.164".into())),
    }
}

pub fn is_blocked(normalized_lowercase: &str) -> bool {
    BLOCKED_VALUES.contains(&normalized_lowercase)
}

pub(super) struct Prepared {
    pub(super) kind: IdentKind,
    pub(super) stored_value: String,
    pub(super) normalized: String,
    pub(super) hash_bytes: Option<Vec<u8>>,
}

/// Validate and normalize an external identifier using the same rules as
/// identity resolution (trim, blocked-value check, 1..=255 characters).
pub fn prepare_external_id(keys: &IdentityKeys, value: &str) -> Result<String> {
    let prepared = prepare(
        keys,
        &IdentifierInput {
            kind: IdentKind::ExternalId,
            value: value.to_string(),
        },
    )?;
    Ok(prepared.stored_value)
}

pub(super) fn prepare(keys: &IdentityKeys, input: &IdentifierInput) -> Result<Prepared> {
    let trimmed = input.value.trim();
    // Blocked check runs on the normalized, lowercased value before hashing.
    let blocked_probe = match input.kind {
        IdentKind::Email => trimmed
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .to_lowercase(),
        _ => trimmed.to_lowercase(),
    };
    if is_blocked(&blocked_probe) {
        return Err(IdentityError::Blocked);
    }
    match input.kind {
        IdentKind::Email => {
            let normalized = normalize_email(trimmed)?;
            let hash = pii_hash_bytes(keys, "email", &normalized);
            Ok(Prepared {
                kind: input.kind,
                stored_value: hex::encode(&hash),
                normalized,
                hash_bytes: Some(hash),
            })
        }
        IdentKind::Phone => {
            let normalized = normalize_phone(trimmed)?;
            let hash = pii_hash_bytes(keys, "phone", &normalized);
            Ok(Prepared {
                kind: input.kind,
                stored_value: hex::encode(&hash),
                normalized,
                hash_bytes: Some(hash),
            })
        }
        kind => {
            if trimmed.is_empty() || trimmed.chars().count() > 255 {
                return Err(IdentityError::Invalid(format!(
                    "{} must be 1..=255 characters",
                    kind.as_str()
                )));
            }
            Ok(Prepared {
                kind,
                stored_value: trimmed.to_string(),
                normalized: trimmed.to_string(),
                hash_bytes: None,
            })
        }
    }
}

pub fn mask_email(email: &str) -> String {
    match email.split_once('@') {
        Some((local, domain)) => {
            let first = local.chars().next().unwrap_or('*');
            format!("{first}***@{domain}")
        }
        None => "***".to_string(),
    }
}

pub fn mask_phone(phone: &str) -> String {
    let mut chars = phone.chars();
    let head: String = chars.by_ref().take(3).collect();
    let tail: Vec<char> = phone.chars().rev().take(2).collect();
    let tail: String = tail.into_iter().rev().collect();
    match phone.chars().count() > 5 {
        true => format!("{head}***{tail}"),
        false => "***".to_string(),
    }
}

// ---------------------------------------------------------------- vault crypto
// Delegated to crate::security (canonical 04 §4.2 envelope). The old local
// AES-GCM wrap format was removed in the Revision 3 integration: all vault
// rows are now RFC 3394 AES-KW wrapped DEKs readable by security::decrypt_pii
// and destroyable by the erasure saga.

pub(super) async fn apply_vault_fields(
    conn: &mut PgConnection,
    keys: &IdentityKeys,
    user_id: &str,
    fields: &Map<String, Value>,
) -> Result<()> {
    if fields.is_empty() {
        return Ok(());
    }
    crate::security::encrypt_pii_conn(
        conn,
        &keys.kdl,
        &keys.master_key,
        user_id,
        &Value::Object(fields.clone()),
    )
    .await
    .map_err(|e| IdentityError::Storage(e.to_string()))?;
    Ok(())
}

pub(super) async fn read_vault_group(
    conn: &mut PgConnection,
    keys: &IdentityKeys,
    user_ids: &[String],
) -> Result<Map<String, Value>> {
    let mut merged = Map::new();
    // Earlier ids in the list win (canonical profile first).
    for uid in user_ids.iter().rev() {
        match crate::security::decrypt_pii_conn(conn, &keys.kdl, &keys.master_key, uid).await {
            Ok(Value::Object(fields)) => {
                for (k, v) in fields {
                    merged.insert(k, v);
                }
            }
            Ok(_) => {}
            Err(_) => {
                // Destroyed/missing vault: no fields (erasure-safe default).
            }
        }
    }
    Ok(merged)
}
