//! Identity resolution, merge/unmerge and the PII vault (CARD-004).
//!
//! Deterministic identifiers only. Email/phone are stored as keyed
//! HMAC-SHA-256 hashes (`type|normalized`); plaintext lives solely in
//! `identity.pii_vault`, AES-256-GCM encrypted under a per-user DEK wrapped
//! by the master key from `Config`.
//!
//! Vault crypto is delegated to `crate::security` (04 §4.2: per-user DEK,
//! RFC 3394 AES-KW wrap under HKDF(master, KDL-held key_secret), AAD
//! `oe:pii:v1|user=..|key=..|wrap=..`). Revision 3 integration.

use chrono::{DateTime, Duration, Utc};
use serde_json::{Map, Value};
use sqlx::postgres::PgConnection;
use sqlx::PgPool;
use uuid::Uuid;

use open_engage_storage::identity as idb;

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

struct Prepared {
    kind: IdentKind,
    stored_value: String,
    normalized: String,
    hash_bytes: Option<Vec<u8>>,
}

fn prepare(keys: &IdentityKeys, input: &IdentifierInput) -> Result<Prepared> {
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

async fn apply_vault_fields(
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

async fn read_vault_group(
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

// ---------------------------------------------------------------- helpers

pub async fn follow_merged_into(conn: &mut PgConnection, user_id: &str) -> Result<String> {
    let mut current = user_id.to_string();
    for _ in 0..100 {
        match idb::get_profile(conn, &current).await? {
            Some(p) => match p.merged_into {
                Some(next) if next != current => current = next,
                _ => return Ok(current),
            },
            None => return Ok(current),
        }
    }
    Ok(current)
}

fn snapshot_json(p: &idb::ProfileRow) -> Value {
    serde_json::json!({
        "user_id": p.user_id,
        "status": p.status,
        "merged_into": p.merged_into,
        "pii_ref": p.pii_ref.map(|u| u.to_string()),
        "email_hash": p.email_hash.as_ref().map(hex::encode),
        "phone_hash": p.phone_hash.as_ref().map(hex::encode),
        "attributes": p.attributes,
        "created_at": p.created_at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        "first_seen_at": p.first_seen_at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        "last_seen_at": p.last_seen_at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
    })
}

async fn profile_counts(conn: &mut PgConnection, user_id: &str) -> Result<MergeCounts> {
    Ok(MergeCounts {
        events: idb::count_events(conn, user_id).await?,
        identifiers: idb::list_identifiers(conn, user_id).await?.len() as i64,
        consents: idb::count_consents(conn, user_id).await?,
        memberships: idb::count_memberships(conn, user_id).await?,
        open_runs: idb::count_open_runs(conn, user_id).await?,
    })
}

fn type_conflicts(
    source_ids: &[idb::IdentifierRow],
    target_ids: &[idb::IdentifierRow],
) -> Vec<String> {
    let mut conflicts = Vec::new();
    for t in ["email", "phone", "external_id", "anonymous_id", "device_id"] {
        let s_vals: Vec<&str> = source_ids
            .iter()
            .filter(|i| i.identifier_type == t)
            .map(|i| i.value.as_str())
            .collect();
        let t_vals: Vec<&str> = target_ids
            .iter()
            .filter(|i| i.identifier_type == t)
            .map(|i| i.value.as_str())
            .collect();
        if !s_vals.is_empty() && !t_vals.is_empty() && s_vals != t_vals {
            conflicts.push(t.to_string());
        }
    }
    conflicts
}

/// Execute a deterministic merge inside the caller's transaction. Profiles
/// are locked `FOR UPDATE ORDER BY user_id` (schema-notes §5.6).
async fn execute_merge(
    conn: &mut PgConnection,
    source: &str,
    target: &str,
    trigger: &str,
    identifier: Option<(IdentKind, String)>,
    actor: Option<&str>,
    reason: Option<&str>,
) -> Result<(Uuid, MergeCounts)> {
    if source == target {
        return Err(IdentityError::MergeConflict(
            "source and target are the same profile".into(),
        ));
    }
    let pair = vec![source.to_string(), target.to_string()];
    let locked = idb::lock_profiles(conn, &pair).await?;
    let src = locked
        .iter()
        .find(|p| p.user_id == source)
        .ok_or(IdentityError::ProfileNotFound)?;
    let tgt = locked
        .iter()
        .find(|p| p.user_id == target)
        .ok_or(IdentityError::ProfileNotFound)?;
    if src.status == "erased" || tgt.status == "erased" {
        return Err(IdentityError::UserErased);
    }
    if src.status == "merged" {
        return Err(IdentityError::MergeConflict("source already merged".into()));
    }
    if tgt.status == "merged" {
        return Err(IdentityError::MergeConflict("target already merged".into()));
    }
    let source_before = snapshot_json(src);
    let target_before = snapshot_json(tgt);
    let counts = profile_counts(conn, source).await?;
    let moved_ids = idb::list_identifiers(conn, source).await?;

    idb::move_identifiers(conn, source, target).await?;

    // Attributes: target wins; source-only keys are copied.
    let mut attrs = match tgt.attributes.clone() {
        Value::Object(m) => m,
        _ => Map::new(),
    };
    let mut copied: Vec<String> = Vec::new();
    let mut attr_conflicts: Vec<String> = Vec::new();
    if let Value::Object(src_attrs) = src.attributes.clone() {
        for (k, v) in src_attrs {
            match attrs.contains_key(&k) {
                true => attr_conflicts.push(k),
                false => {
                    attrs.insert(k.clone(), v);
                    copied.push(k);
                }
            }
        }
    }
    idb::update_attributes(conn, target, &Value::Object(attrs)).await?;
    idb::set_hashes(
        conn,
        target,
        src.email_hash.as_deref(),
        src.phone_hash.as_deref(),
    )
    .await?;
    idb::mark_merged(conn, source, target).await?;
    idb::touch_profile(conn, target).await?;

    let moved_json: Vec<Value> = moved_ids
        .iter()
        .map(|i| serde_json::json!({"type": i.identifier_type, "value": i.value}))
        .collect();
    let mut provenance = serde_json::json!({
        "moved_identifiers": moved_json,
        "copied_attributes": copied,
        "attribute_conflicts": attr_conflicts,
    });
    if let Some(r) = reason {
        provenance["reason"] = Value::String(r.to_string());
    }
    let (id_type, id_value) = match &identifier {
        Some((kind, value)) => (Some(kind.as_str()), Some(value.as_str())),
        None => (None, None),
    };
    let src_after_row = idb::get_profile(conn, source).await?;
    let tgt_after_row = idb::get_profile(conn, target).await?;
    let source_after = src_after_row.as_ref().map(snapshot_json);
    let target_after = tgt_after_row.as_ref().map(snapshot_json);
    let merge_id = idb::insert_merge_log(
        conn,
        "merge",
        "applied",
        source,
        target,
        None,
        trigger,
        id_type,
        id_value,
        Some(&source_before),
        Some(&target_before),
        source_after.as_ref(),
        target_after.as_ref(),
        &provenance,
        actor,
    )
    .await?;
    if let Some(a) = actor {
        let payload = serde_json::json!({
            "merge_id": merge_id.to_string(),
            "source_user_id": source,
            "target_user_id": target,
            "trigger_type": trigger,
            "moved_identifiers": moved_ids.len(),
            "attribute_conflicts": attr_conflicts,
        });
        idb::insert_audit(
            conn,
            "profile.merged",
            "api_key",
            Some(a),
            Some("profile"),
            Some(target),
            &payload,
        )
        .await?;
    }
    idb::insert_dirty_user(conn, target, "profile").await?;
    Ok((merge_id, counts))
}

// ---------------------------------------------------------------- resolution

/// Resolve the request's identifiers to one canonical profile, attaching new
/// identifiers, applying trait attributes and vault fields. Deterministic
/// merges happen only when every non-target owner is anonymous-only;
/// anything else is quarantined (never auto-merged).
pub async fn resolve(
    conn: &mut PgConnection,
    keys: &IdentityKeys,
    inputs: &[IdentifierInput],
    attr_updates: Option<&Map<String, Value>>,
    vault_fields: &Map<String, Value>,
    trigger: &str,
) -> Result<Resolution> {
    let mut prepared: Vec<Prepared> = Vec::with_capacity(inputs.len());
    for input in inputs {
        prepared.push(prepare(keys, input)?);
    }
    if prepared.is_empty() {
        return Err(IdentityError::Invalid("no identifiers supplied".into()));
    }
    let now = Utc::now();

    // Locate current owners (expired anonymous rows and erased tombstones
    // do not own identifiers any more).
    struct Owned {
        idx: usize,
        owner: String,
    }
    let mut owned: Vec<Owned> = Vec::new();
    for (idx, p) in prepared.iter().enumerate() {
        if let Some(row) = idb::find_identifier(conn, p.kind.as_str(), &p.stored_value).await? {
            let anon_expired =
                p.kind == IdentKind::AnonymousId && row.expires_at.is_some_and(|e| e <= now);
            match anon_expired {
                true => {
                    idb::delete_identifier(conn, p.kind.as_str(), &p.stored_value).await?;
                }
                false => {
                    let owner_profile = idb::get_profile(conn, &row.user_id).await?;
                    match owner_profile {
                        Some(pr) if pr.status == "erased" => {
                            idb::delete_identifier(conn, p.kind.as_str(), &p.stored_value).await?;
                        }
                        _ => {
                            let canonical = follow_merged_into(conn, &row.user_id).await?;
                            owned.push(Owned {
                                idx,
                                owner: canonical,
                            });
                        }
                    }
                }
            }
        }
    }

    let mut distinct_owners: Vec<String> = Vec::new();
    for o in &owned {
        if !distinct_owners.contains(&o.owner) {
            distinct_owners.push(o.owner.clone());
        }
    }

    let mut quarantined = false;
    let mut created_here: Option<String> = None;
    let canonical: String;

    match distinct_owners.len() {
        0 => {
            let uid = new_user_id();
            idb::insert_profile(conn, &uid, &Value::Object(Map::new())).await?;
            created_here = Some(uid.clone());
            canonical = uid;
        }
        1 => {
            canonical = distinct_owners[0].clone();
        }
        _ => {
            // Highest-priority identifier wins as target; tie-break oldest
            // profile, then smallest user_id.
            let mut best: Option<(u8, DateTime<Utc>, String)> = None;
            for o in &owned {
                let p = &prepared[o.idx];
                let created = idb::get_profile(conn, &o.owner)
                    .await?
                    .map(|pr| pr.created_at)
                    .unwrap_or(now);
                let cand = (p.kind.priority(), created, o.owner.clone());
                let replace = match &best {
                    None => true,
                    Some(b) => (cand.0, cand.1, &cand.2) < (b.0, b.1, &b.2),
                };
                if replace {
                    best = Some(cand);
                }
            }
            let target = best
                .map(|b| b.2)
                .unwrap_or_else(|| distinct_owners[0].clone());
            let mut mergeable = true;
            for owner in &distinct_owners {
                if owner == &target {
                    continue;
                }
                let ids = idb::list_identifiers(conn, owner).await?;
                let anon_only = !ids.is_empty()
                    && ids.iter().all(|i| {
                        i.identifier_type == "anonymous_id" || i.identifier_type == "device_id"
                    });
                if !anon_only {
                    mergeable = false;
                }
            }
            match mergeable {
                true => {
                    for owner in &distinct_owners {
                        if owner != &target {
                            execute_merge(conn, owner, &target, trigger, None, None, None).await?;
                        }
                    }
                    canonical = target;
                }
                false => {
                    // Own profile = owner of the highest-priority identifier.
                    let own = owned
                        .iter()
                        .min_by_key(|o| prepared[o.idx].kind.priority())
                        .map(|o| o.owner.clone())
                        .unwrap_or_else(|| distinct_owners[0].clone());
                    let conflict = owned.iter().find(|o| o.owner != own);
                    if let Some(c) = conflict {
                        let p = &prepared[c.idx];
                        let provenance = serde_json::json!({"reason": "identifier_conflict"});
                        idb::insert_merge_log(
                            conn,
                            "quarantine",
                            "open",
                            &own,
                            &c.owner,
                            None,
                            trigger,
                            Some(p.kind.as_str()),
                            Some(&p.stored_value),
                            None,
                            None,
                            None,
                            None,
                            &provenance,
                            None,
                        )
                        .await?;
                    }
                    quarantined = true;
                    canonical = own;
                }
            }
        }
    }

    // Attach identifiers that are not owned yet; refresh anon expiry.
    let mut canonical = canonical;
    let mut email_hash: Option<Vec<u8>> = None;
    let mut phone_hash: Option<Vec<u8>> = None;
    let mut vault = vault_fields.clone();
    for p in &prepared {
        let expires = match p.kind {
            IdentKind::AnonymousId => Some(now + Duration::days(30)),
            _ => None,
        };
        let existing = idb::find_identifier(conn, p.kind.as_str(), &p.stored_value).await?;
        match existing {
            Some(row) if row.user_id == canonical => {
                idb::refresh_identifier(
                    conn,
                    p.kind.as_str(),
                    &p.stored_value,
                    &canonical,
                    expires,
                )
                .await?;
            }
            Some(row) => {
                // Owned elsewhere. A shell created by this very transaction
                // merges deterministically into the real owner (race fix);
                // pre-existing profiles quarantine instead.
                match &created_here {
                    Some(mine) if *mine == canonical && row.user_id != canonical => {
                        let owner = follow_merged_into(conn, &row.user_id).await?;
                        if owner != canonical {
                            execute_merge(conn, &canonical, &owner, trigger, None, None, None)
                                .await?;
                            canonical = owner;
                            created_here = None;
                            idb::refresh_identifier(
                                conn,
                                p.kind.as_str(),
                                &p.stored_value,
                                &canonical,
                                expires,
                            )
                            .await?;
                        }
                    }
                    _ => {
                        if !quarantined {
                            let provenance = serde_json::json!({"reason": "identifier_conflict"});
                            idb::insert_merge_log(
                                conn,
                                "quarantine",
                                "open",
                                &canonical,
                                &row.user_id,
                                None,
                                trigger,
                                Some(p.kind.as_str()),
                                Some(&p.stored_value),
                                None,
                                None,
                                None,
                                None,
                                &provenance,
                                None,
                            )
                            .await?;
                            quarantined = true;
                        }
                    }
                }
            }
            None => {
                let inserted = idb::insert_identifier(
                    conn,
                    p.kind.as_str(),
                    &p.stored_value,
                    &canonical,
                    expires,
                )
                .await?;
                if !inserted {
                    // Lost a concurrent insert race; re-check ownership.
                    if let Some(row) =
                        idb::find_identifier(conn, p.kind.as_str(), &p.stored_value).await?
                    {
                        match created_here.as_deref() {
                            Some(mine) if mine == canonical && row.user_id != canonical => {
                                let owner = follow_merged_into(conn, &row.user_id).await?;
                                if owner != canonical {
                                    execute_merge(
                                        conn, &canonical, &owner, trigger, None, None, None,
                                    )
                                    .await?;
                                    canonical = owner;
                                    created_here = None;
                                }
                            }
                            _ => {
                                if !quarantined && row.user_id != canonical {
                                    let provenance =
                                        serde_json::json!({"reason": "identifier_conflict"});
                                    idb::insert_merge_log(
                                        conn,
                                        "quarantine",
                                        "open",
                                        &canonical,
                                        &row.user_id,
                                        None,
                                        trigger,
                                        Some(p.kind.as_str()),
                                        Some(&p.stored_value),
                                        None,
                                        None,
                                        None,
                                        None,
                                        &provenance,
                                        None,
                                    )
                                    .await?;
                                    quarantined = true;
                                }
                            }
                        }
                    }
                }
            }
        }
        // Hashes/vault only for identifiers actually attached to canonical.
        let attached_owner = idb::find_identifier(conn, p.kind.as_str(), &p.stored_value).await?;
        let is_attached = attached_owner.is_some_and(|r| r.user_id == canonical);
        match (p.kind, is_attached) {
            (IdentKind::Email, true) => {
                email_hash = p.hash_bytes.clone();
                vault.insert("email".to_string(), Value::String(p.normalized.clone()));
            }
            (IdentKind::Phone, true) => {
                phone_hash = p.hash_bytes.clone();
                vault.insert("phone".to_string(), Value::String(p.normalized.clone()));
            }
            _ => {}
        }
    }

    if email_hash.is_some() || phone_hash.is_some() {
        idb::set_hashes(
            conn,
            &canonical,
            email_hash.as_deref(),
            phone_hash.as_deref(),
        )
        .await?;
    }
    if let Some(updates) = attr_updates {
        if let Some(profile) = idb::get_profile(conn, &canonical).await? {
            let mut attrs = match profile.attributes.clone() {
                Value::Object(m) => m,
                _ => Map::new(),
            };
            for (k, v) in updates {
                attrs.insert(k.clone(), v.clone());
            }
            idb::update_attributes(conn, &canonical, &Value::Object(attrs)).await?;
        }
    }
    apply_vault_fields(conn, keys, &canonical, &vault).await?;
    idb::touch_profile(conn, &canonical).await?;
    Ok(Resolution {
        user_id: canonical,
        quarantined,
    })
}

// ---------------------------------------------------------------- merge API

pub async fn merge_api(
    pool: &PgPool,
    source: &str,
    target: &str,
    dry_run: bool,
    actor: Option<&str>,
    reason: Option<&str>,
) -> Result<MergeOutcome> {
    if source == target {
        return Err(IdentityError::MergeConflict(
            "source and target are the same profile".into(),
        ));
    }
    let mut tx = pool.begin().await?;
    let src = idb::get_profile(&mut tx, source)
        .await?
        .ok_or(IdentityError::ProfileNotFound)?;
    let tgt = idb::get_profile(&mut tx, target)
        .await?
        .ok_or(IdentityError::ProfileNotFound)?;
    if src.status == "erased" || tgt.status == "erased" {
        return Err(IdentityError::UserErased);
    }
    if src.status == "merged" || tgt.status == "merged" {
        return Err(IdentityError::MergeConflict(
            "source or target already merged".into(),
        ));
    }
    let src_ids = idb::list_identifiers(&mut tx, source).await?;
    let tgt_ids = idb::list_identifiers(&mut tx, target).await?;
    let conflicts = type_conflicts(&src_ids, &tgt_ids);
    let counts = profile_counts(&mut tx, source).await?;
    match dry_run {
        true => {
            tx.rollback().await?;
            Ok(MergeOutcome {
                dry_run: true,
                merge_id: None,
                source_user_id: source.to_string(),
                target_user_id: target.to_string(),
                created_by: actor.map(str::to_string),
                created_at: None,
                moved: counts,
                conflicts,
            })
        }
        false => {
            let (merge_id, moved) =
                execute_merge(&mut tx, source, target, "merge_api", None, actor, reason).await?;
            let created_at = open_engage_storage::ingestion::now(&mut tx).await.ok();
            tx.commit().await?;
            Ok(MergeOutcome {
                dry_run: false,
                merge_id: Some(merge_id),
                source_user_id: source.to_string(),
                target_user_id: target.to_string(),
                created_by: actor.map(str::to_string),
                created_at,
                moved,
                conflicts,
            })
        }
    }
}

pub async fn unmerge_api(
    pool: &PgPool,
    merge_id: Uuid,
    actor: Option<&str>,
    reason: Option<&str>,
) -> Result<UnmergeOutcome> {
    let mut tx = pool.begin().await?;
    let original = idb::get_merge_log(&mut tx, merge_id)
        .await?
        .ok_or(IdentityError::MergeNotFound)?;
    if original.action != "merge" {
        return Err(IdentityError::MergeConflict("not a merge record".into()));
    }
    if original.status == "reverted" {
        return Err(IdentityError::MergeConflict(
            "merge already unmerged".into(),
        ));
    }
    if original.status != "applied" {
        return Err(IdentityError::MergeConflict("merge not applied".into()));
    }
    let now = open_engage_storage::ingestion::now(&mut tx).await?;
    if now - original.created_at > Duration::days(30) {
        return Err(IdentityError::UnmergeWindowExpired);
    }
    let later = idb::later_applied_merge_exists(
        &mut tx,
        original.created_at,
        merge_id,
        &original.source_user_id,
        &original.target_user_id,
    )
    .await?;
    if later {
        return Err(IdentityError::UnmergeNotLatest);
    }
    let pair = vec![
        original.source_user_id.clone(),
        original.target_user_id.clone(),
    ];
    let locked = idb::lock_profiles(&mut tx, &pair).await?;
    let src = locked
        .iter()
        .find(|p| p.user_id == original.source_user_id)
        .ok_or(IdentityError::UserErased)?;
    let tgt = locked
        .iter()
        .find(|p| p.user_id == original.target_user_id)
        .ok_or(IdentityError::UserErased)?;
    if src.status == "erased" || tgt.status == "erased" {
        return Err(IdentityError::UserErased);
    }

    // Move back exactly the identifiers the merge recorded.
    let mut restored: Vec<Value> = Vec::new();
    if let Some(moved) = original
        .provenance
        .get("moved_identifiers")
        .and_then(Value::as_array)
    {
        for item in moved {
            let t = item.get("type").and_then(Value::as_str).unwrap_or("");
            let v = item.get("value").and_then(Value::as_str).unwrap_or("");
            if !t.is_empty() && !v.is_empty() {
                idb::move_identifier_back(
                    &mut tx,
                    t,
                    v,
                    &original.source_user_id,
                    &original.target_user_id,
                )
                .await?;
                restored.push(item.clone());
            }
        }
    }

    let decode_hash = |snap: &Option<Value>, key: &str| -> Option<Vec<u8>> {
        let hexstr = snap.as_ref()?.get(key)?.as_str()?;
        hex::decode(hexstr).ok()
    };
    let decode_ref = |snap: &Option<Value>| -> Option<Uuid> {
        snap.as_ref()?
            .get("pii_ref")?
            .as_str()
            .and_then(|s| Uuid::parse_str(s).ok())
    };
    let snap_attrs = |snap: &Option<Value>| -> Value {
        snap.as_ref()
            .and_then(|s| s.get("attributes"))
            .cloned()
            .unwrap_or_else(|| Value::Object(Map::new()))
    };

    // Restore the source profile from its snapshot.
    idb::restore_profile(
        &mut tx,
        &original.source_user_id,
        &snap_attrs(&original.source_before),
        decode_hash(&original.source_before, "email_hash").as_deref(),
        decode_hash(&original.source_before, "phone_hash").as_deref(),
        decode_ref(&original.source_before),
    )
    .await?;

    // Restore target attributes: drop keys the merge added/changed, then
    // re-apply the pre-merge snapshot (later target edits survive).
    let current_attrs = match tgt.attributes.clone() {
        Value::Object(m) => m,
        _ => Map::new(),
    };
    let mut restored_attrs = current_attrs;
    if let Some(after) = original
        .target_after
        .as_ref()
        .and_then(|t| t.get("attributes"))
        .and_then(Value::as_object)
    {
        for (k, v) in after {
            if restored_attrs.get(k) == Some(v) {
                restored_attrs.remove(k);
            }
        }
    }
    if let Value::Object(before) = snap_attrs(&original.target_before) {
        for (k, v) in before {
            restored_attrs.insert(k, v);
        }
    }
    idb::update_attributes(
        &mut tx,
        &original.target_user_id,
        &Value::Object(restored_attrs),
    )
    .await?;

    idb::mark_merge_reverted(&mut tx, merge_id, actor.unwrap_or("system")).await?;
    let mut provenance = serde_json::json!({"restored_identifiers": restored});
    if let Some(r) = reason {
        provenance["reason"] = Value::String(r.to_string());
    }
    let source_after = idb::get_profile(&mut tx, &original.source_user_id)
        .await?
        .map(|p| snapshot_json(&p));
    let target_after = idb::get_profile(&mut tx, &original.target_user_id)
        .await?
        .map(|p| snapshot_json(&p));
    let unmerge_id = idb::insert_merge_log(
        &mut tx,
        "unmerge",
        "applied",
        &original.source_user_id,
        &original.target_user_id,
        Some(merge_id),
        "merge_api",
        None,
        None,
        original.target_after.as_ref(),
        original.source_after.as_ref(),
        source_after.as_ref(),
        target_after.as_ref(),
        &provenance,
        actor,
    )
    .await?;
    if let Some(a) = actor {
        let payload = serde_json::json!({
            "merge_id": merge_id.to_string(),
            "unmerge_id": unmerge_id.to_string(),
            "source_user_id": original.source_user_id,
            "target_user_id": original.target_user_id,
        });
        idb::insert_audit(
            &mut tx,
            "profile.unmerged",
            "api_key",
            Some(a),
            Some("profile"),
            Some(&original.target_user_id),
            &payload,
        )
        .await?;
    }
    idb::insert_dirty_user(&mut tx, &original.source_user_id, "profile").await?;
    idb::insert_dirty_user(&mut tx, &original.target_user_id, "profile").await?;
    let unmerged_at = open_engage_storage::ingestion::now(&mut tx).await?;
    tx.commit().await?;
    Ok(UnmergeOutcome {
        merge_id,
        unmerge_id,
        source_user_id: original.source_user_id,
        target_user_id: original.target_user_id,
        unmerged_at,
    })
}

// ---------------------------------------------------------------- profile read

pub async fn get_profile_view(
    pool: &PgPool,
    keys: &IdentityKeys,
    user_id: &str,
    unmasked: bool,
    audit_actor: Option<&str>,
) -> Result<ProfileView> {
    let mut tx = pool.begin().await?;
    let profile = idb::get_profile(&mut tx, user_id)
        .await?
        .ok_or(IdentityError::ProfileNotFound)?;
    if profile.status == "erased" {
        return Err(IdentityError::UserErased);
    }
    let group = idb::merge_group(&mut tx, user_id).await?;
    let vault_fields = read_vault_group(&mut tx, keys, &group).await?;
    let email_plain = vault_fields
        .get("email")
        .and_then(Value::as_str)
        .map(str::to_string);
    let phone_plain = vault_fields
        .get("phone")
        .and_then(Value::as_str)
        .map(str::to_string);

    let id_rows = idb::list_identifiers(&mut tx, user_id).await?;
    let mut anonymous_id: Option<String> = None;
    let mut identifiers: Vec<IdView> = Vec::new();
    for row in &id_rows {
        let value = match row.identifier_type.as_str() {
            "email" => match (&email_plain, unmasked) {
                (Some(p), true) => p.clone(),
                (Some(p), false) => mask_email(p),
                (None, _) => "***".to_string(),
            },
            "phone" => match (&phone_plain, unmasked) {
                (Some(p), true) => p.clone(),
                (Some(p), false) => mask_phone(p),
                (None, _) => "***".to_string(),
            },
            "anonymous_id" => {
                anonymous_id = Some(row.value.clone());
                row.value.clone()
            }
            _ => row.value.clone(),
        };
        identifiers.push(IdView {
            type_: row.identifier_type.clone(),
            value,
            created_at: row.created_at,
        });
    }

    let event_count = idb::count_events_for_group(&mut tx, &group).await?;

    // Suppression candidates: group email/phone hashes plus the per-user
    // fallback hashes written by the suppress endpoint.
    let mut candidates: Vec<Vec<u8>> = Vec::new();
    for uid in &group {
        if let Some(p) = idb::get_profile(&mut tx, uid).await? {
            if let Some(h) = p.email_hash {
                candidates.push(h);
            }
            if let Some(h) = p.phone_hash {
                candidates.push(h);
            }
        }
        for channel in ["email", "sms", "webhook"] {
            candidates.push(hmac_sha256(
                &keys.pii_hash_key,
                format!("{channel}|{uid}").as_bytes(),
            ));
        }
    }
    let supps = idb::list_suppressions(&mut tx, &candidates).await?;
    let mut reasons: Vec<String> = Vec::new();
    for (_, r) in &supps {
        if !reasons.contains(r) {
            reasons.push(r.clone());
        }
    }
    reasons.sort();

    if unmasked {
        if let Some(actor) = audit_actor {
            let payload = serde_json::json!({"user_id": user_id});
            idb::insert_audit(
                &mut tx,
                "profile.pii.read_unmasked",
                "api_key",
                Some(actor),
                Some("profile"),
                Some(user_id),
                &payload,
            )
            .await?;
        }
    }
    tx.commit().await?;

    Ok(ProfileView {
        user_id: profile.user_id,
        anonymous_id,
        identifiers,
        attributes: profile.attributes,
        status: profile.status,
        merged_into: profile.merged_into,
        erased_at: profile.erased_at,
        first_seen_at: profile.first_seen_at,
        last_seen_at: profile.last_seen_at,
        created_at: profile.created_at,
        updated_at: profile.updated_at,
        event_count,
        suppressed: !supps.is_empty(),
        suppression_reasons: reasons,
        pii_unmasked: unmasked,
    })
}

// ---------------------------------------------------------------- suppress

#[allow(clippy::too_many_arguments)]
pub async fn suppress_profile(
    pool: &PgPool,
    keys: &IdentityKeys,
    user_id: &str,
    channel: Option<&str>,
    reason: &str,
    expires_at: Option<DateTime<Utc>>,
    cancel_open_runs: bool,
    actor: Option<&str>,
) -> Result<SuppressOutcome> {
    if !SUPPRESSION_REASONS.contains(&reason) {
        return Err(IdentityError::Invalid(format!(
            "unknown suppression reason: {reason}"
        )));
    }
    let channels: Vec<&str> = match channel {
        None | Some("all") => vec!["email", "sms", "webhook"],
        Some(c) if ["email", "sms", "webhook"].contains(&c) => vec![c],
        Some(c) => {
            return Err(IdentityError::Invalid(format!("unknown channel: {c}")));
        }
    };
    let channel_label = match channel {
        None | Some("all") => "all".to_string(),
        Some(c) => c.to_string(),
    };
    let mut tx = pool.begin().await?;
    let profile = idb::get_profile(&mut tx, user_id)
        .await?
        .ok_or(IdentityError::ProfileNotFound)?;
    if profile.status == "erased" {
        return Err(IdentityError::UserErased);
    }
    let canonical = follow_merged_into(&mut tx, user_id).await?;
    let mut group = idb::merge_group(&mut tx, &canonical).await?;
    if !group.contains(&user_id.to_string()) {
        group.push(user_id.to_string());
    }
    let meta = serde_json::json!({});
    for ch in &channels {
        let mut hashes: Vec<Vec<u8>> = Vec::new();
        for uid in &group {
            if let Some(p) = idb::get_profile(&mut tx, uid).await? {
                match *ch {
                    "email" => {
                        if let Some(h) = p.email_hash {
                            hashes.push(h);
                        }
                    }
                    "sms" => {
                        if let Some(h) = p.phone_hash {
                            hashes.push(h);
                        }
                    }
                    _ => {}
                }
            }
        }
        if hashes.is_empty() {
            hashes.push(hmac_sha256(
                &keys.pii_hash_key,
                format!("{ch}|{canonical}").as_bytes(),
            ));
        }
        for h in &hashes {
            idb::insert_suppression(&mut tx, ch, h, reason, "api", expires_at, &meta).await?;
        }
    }
    let mut cancelled = 0i64;
    if cancel_open_runs {
        cancelled = idb::cancel_open_runs(&mut tx, &canonical).await?;
        if canonical != user_id {
            cancelled += idb::cancel_open_runs(&mut tx, user_id).await?;
        }
    }
    if let Some(a) = actor {
        let payload = serde_json::json!({
            "user_id": user_id, "channel": channel_label, "reason": reason,
        });
        idb::insert_audit(
            &mut tx,
            "profile.suppressed",
            "api_key",
            Some(a),
            Some("profile"),
            Some(user_id),
            &payload,
        )
        .await?;
    }
    let suppressed_at = open_engage_storage::ingestion::now(&mut tx).await?;
    tx.commit().await?;
    Ok(SuppressOutcome {
        user_id: user_id.to_string(),
        channel: channel_label,
        reason: reason.to_string(),
        suppressed_at,
        expires_at,
        cancelled_open_runs: cancelled,
    })
}

// ---------------------------------------------------------------- consents

pub fn validate_purpose(purpose: &str) -> Result<()> {
    let ok = !purpose.is_empty()
        && purpose.len() <= 100
        && purpose
            .chars()
            .enumerate()
            .all(|(i, c)| c.is_ascii_lowercase() || c == '_' || (i > 0 && c.is_ascii_digit()));
    match ok {
        true => Ok(()),
        false => Err(IdentityError::Invalid(format!(
            "invalid purpose: {purpose}"
        ))),
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn record_consent(
    pool: &PgPool,
    user_id: &str,
    channel: &str,
    purpose: &str,
    status: &str,
    source: &str,
    occurred_at: DateTime<Utc>,
    actor: Option<&str>,
    evidence: &Value,
) -> Result<idb::ConsentRow> {
    if !["email", "sms", "webhook"].contains(&channel) {
        return Err(IdentityError::Invalid(format!(
            "unknown channel: {channel}"
        )));
    }
    if !["granted", "denied", "revoked"].contains(&status) {
        return Err(IdentityError::Invalid(format!(
            "unknown consent status: {status}"
        )));
    }
    if !["api", "import", "webhook", "system"].contains(&source) {
        return Err(IdentityError::Invalid(format!(
            "unknown consent source: {source}"
        )));
    }
    validate_purpose(purpose)?;
    let mut tx = pool.begin().await?;
    let profile = idb::get_profile(&mut tx, user_id)
        .await?
        .ok_or(IdentityError::ProfileNotFound)?;
    if profile.status == "erased" {
        return Err(IdentityError::UserErased);
    }
    let row = idb::insert_consent(
        &mut tx,
        user_id,
        channel,
        purpose,
        status,
        source,
        occurred_at,
        actor,
        evidence,
    )
    .await?;
    if let Some(a) = actor {
        let payload = serde_json::json!({
            "user_id": user_id, "channel": channel, "purpose": purpose, "status": status,
        });
        idb::insert_audit(
            &mut tx,
            "consent.recorded",
            "api_key",
            Some(a),
            Some("profile"),
            Some(user_id),
            &payload,
        )
        .await?;
    }
    tx.commit().await?;
    Ok(row)
}

pub async fn list_consents_api(
    pool: &PgPool,
    user_id: &str,
    history: bool,
    limit: i64,
    offset: i64,
) -> Result<Vec<idb::ConsentRow>> {
    let mut tx = pool.begin().await?;
    let profile = idb::get_profile(&mut tx, user_id)
        .await?
        .ok_or(IdentityError::ProfileNotFound)?;
    if profile.status == "erased" {
        return Err(IdentityError::UserErased);
    }
    let rows = idb::list_consents(&mut tx, user_id, history, limit, offset).await?;
    tx.rollback().await?;
    Ok(rows)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use open_engage_testkit::TestDb;

    type BoxErr = std::result::Result<(), Box<dyn std::error::Error>>;

    fn keys(pool: &PgPool) -> IdentityKeys {
        IdentityKeys {
            pii_hash_key: vec![3u8; 32],
            master_key: vec![7u8; 32],
            kdl: pool.clone(),
        }
    }

    async fn resolve_new(
        pool: &PgPool,
        keys: &IdentityKeys,
        inputs: &[IdentifierInput],
    ) -> Result<Resolution> {
        let mut tx = pool.begin().await?;
        let out = resolve(&mut tx, keys, inputs, None, &Map::new(), "identify").await?;
        tx.commit().await?;
        Ok(out)
    }

    fn ext(v: &str) -> IdentifierInput {
        IdentifierInput {
            kind: IdentKind::ExternalId,
            value: v.to_string(),
        }
    }
    fn anon(v: &str) -> IdentifierInput {
        IdentifierInput {
            kind: IdentKind::AnonymousId,
            value: v.to_string(),
        }
    }
    fn email(v: &str) -> IdentifierInput {
        IdentifierInput {
            kind: IdentKind::Email,
            value: v.to_string(),
        }
    }

    #[test]
    fn normalization_rules() {
        assert_eq!(
            normalize_email("  Jane.Doe@Example.COM ").unwrap(),
            "jane.doe@example.com"
        );
        assert!(normalize_email("not-an-email").is_err());
        assert!(normalize_email("@example.com").is_err());
        assert!(normalize_email("a b@example.com").is_err());
        assert_eq!(
            normalize_phone("+90 532 123 45 67").unwrap(),
            "+905321234567"
        );
        assert_eq!(
            normalize_phone("+1 (555) 010-9999").unwrap(),
            "+15550109999"
        );
        assert!(normalize_phone("05551234567").is_err());
        assert!(normalize_phone("+0123456789").is_err());
        assert!(normalize_phone("+1234567").is_err());
        assert!(is_blocked("unknown"));
        assert!(!is_blocked("jane@example.com"));
    }

    #[tokio::test]
    async fn deterministic_anonymous_merge_keeps_identified_profile() -> BoxErr {
        let Some(db) = TestDb::fresh().await? else {
            return Ok(());
        };
        let pool = &db.pool;
        let keys = keys(pool);
        // Identified profile.
        let p1 = resolve_new(pool, &keys, &[ext("user-1")]).await?.user_id;
        // Separate anonymous-only profile.
        let pa = resolve_new(pool, &keys, &[anon("anon-a")]).await?.user_id;
        assert_ne!(p1, pa);
        // An event carrying both merges the anonymous shell into the
        // identified profile deterministically (no quarantine).
        let res = resolve_new(pool, &keys, &[ext("user-1"), anon("anon-a")]).await?;
        assert_eq!(res.user_id, p1);
        assert!(!res.quarantined);
        let mut conn = pool.acquire().await?;
        let merged = idb::get_profile(conn.as_mut(), &pa).await?.unwrap();
        assert_eq!(merged.status, "merged");
        assert_eq!(merged.merged_into.as_deref(), Some(p1.as_str()));
        let anon_owner = idb::find_identifier(conn.as_mut(), "anonymous_id", "anon-a")
            .await?
            .unwrap();
        assert_eq!(anon_owner.user_id, p1);
        db.teardown().await;
        Ok(())
    }

    #[tokio::test]
    async fn conflicting_identified_profiles_quarantine_not_merge() -> BoxErr {
        let Some(db) = TestDb::fresh().await? else {
            return Ok(());
        };
        let pool = &db.pool;
        let keys = keys(pool);
        let pa = resolve_new(pool, &keys, &[email("a@example.com")])
            .await?
            .user_id;
        let pb = resolve_new(pool, &keys, &[email("b@example.com")])
            .await?
            .user_id;
        assert_ne!(pa, pb);
        let res = resolve_new(
            pool,
            &keys,
            &[email("a@example.com"), email("b@example.com")],
        )
        .await?;
        assert!(res.quarantined, "two identified owners must quarantine");
        let mut conn = pool.acquire().await?;
        for uid in [&pa, &pb] {
            let p = idb::get_profile(&mut conn, uid).await?.unwrap();
            assert_eq!(p.status, "active", "quarantine must not merge profiles");
        }
        let (quarantines,): (i64,) = sqlx::query_as(
            "SELECT count(*) FROM identity.merge_log WHERE action = 'quarantine' AND status = 'open'",
        )
        .fetch_one(pool)
        .await?;
        assert!(quarantines >= 1);
        db.teardown().await;
        Ok(())
    }

    #[tokio::test]
    async fn consents_effective_latest_and_validation() -> BoxErr {
        let Some(db) = TestDb::fresh().await? else {
            return Ok(());
        };
        let pool = &db.pool;
        let keys = keys(pool);
        let uid = resolve_new(pool, &keys, &[ext("user-c")]).await?.user_id;
        let t0 = Utc::now();
        record_consent(
            pool,
            &uid,
            "email",
            "marketing",
            "granted",
            "api",
            t0,
            Some("api_key:x"),
            &serde_json::json!({}),
        )
        .await?;
        record_consent(
            pool,
            &uid,
            "email",
            "marketing",
            "revoked",
            "api",
            t0 + Duration::seconds(1),
            Some("api_key:x"),
            &serde_json::json!({}),
        )
        .await?;
        let effective = list_consents_api(pool, &uid, false, 50, 0).await?;
        assert_eq!(effective.len(), 1);
        assert_eq!(effective[0].status, "revoked");
        let history = list_consents_api(pool, &uid, true, 50, 0).await?;
        assert_eq!(history.len(), 2);
        assert!(matches!(
            record_consent(
                pool,
                &uid,
                "email",
                "Bad Purpose",
                "granted",
                "api",
                t0,
                None,
                &serde_json::json!({}),
            )
            .await,
            Err(IdentityError::Invalid(_))
        ));
        assert!(matches!(
            record_consent(
                pool,
                &uid,
                "fax",
                "marketing",
                "granted",
                "api",
                t0,
                None,
                &serde_json::json!({}),
            )
            .await,
            Err(IdentityError::Invalid(_))
        ));
        // Erased profile refuses new consent rows.
        sqlx::query(
            "UPDATE identity.profiles SET status='erased', erased_at=clock_timestamp() WHERE user_id=$1",
        )
        .bind(&uid)
        .execute(pool)
        .await?;
        assert!(matches!(
            record_consent(
                pool,
                &uid,
                "email",
                "marketing",
                "granted",
                "api",
                t0,
                None,
                &serde_json::json!({}),
            )
            .await,
            Err(IdentityError::UserErased)
        ));
        db.teardown().await;
        Ok(())
    }

    #[tokio::test]
    async fn suppression_uses_hashes_and_is_idempotent() -> BoxErr {
        let Some(db) = TestDb::fresh().await? else {
            return Ok(());
        };
        let pool = &db.pool;
        let keys = keys(pool);
        let uid = resolve_new(pool, &keys, &[ext("user-s"), email("jane@example.com")])
            .await?
            .user_id;
        let out = suppress_profile(
            pool,
            &keys,
            &uid,
            Some("email"),
            "bounce",
            None,
            false,
            Some("api_key:x"),
        )
        .await?;
        assert_eq!(out.channel, "email");
        let (rows,): (i64,) = sqlx::query_as(
            "SELECT count(*) FROM delivery.suppressions WHERE channel='email' AND reason='bounce'",
        )
        .fetch_one(pool)
        .await?;
        assert_eq!(rows, 1);
        // Re-suppress with another reason updates the same hash row.
        suppress_profile(
            pool,
            &keys,
            &uid,
            Some("email"),
            "complaint",
            None,
            false,
            None,
        )
        .await?;
        let (rows, reason): (i64, String) = sqlx::query_as(
            "SELECT count(*), min(reason) FROM delivery.suppressions WHERE channel='email'",
        )
        .fetch_one(pool)
        .await?;
        assert_eq!(rows, 1);
        assert_eq!(reason, "complaint");
        assert!(matches!(
            suppress_profile(pool, &keys, &uid, Some("email"), "bogus", None, false, None).await,
            Err(IdentityError::Invalid(_))
        ));
        db.teardown().await;
        Ok(())
    }
}
