use std::collections::HashSet;

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::PgConnection;
use sqlx::PgPool;

use open_engage_storage::identity as idb;

use super::model::*;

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

pub fn validate_consent_fields(
    channel: &str,
    purpose: &str,
    status: &str,
    source: &str,
) -> Result<()> {
    if !["email", "sms", "webhook", "push", "in_app"].contains(&channel) {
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
    validate_purpose(purpose)
}

/// Validated consent payload shared by both the internal-ID endpoint and the
/// external-ID bridge.
struct ConsentFields<'a> {
    channel: &'a str,
    purpose: &'a str,
    status: &'a str,
    source: &'a str,
    occurred_at: DateTime<Utc>,
    actor: Option<&'a str>,
    evidence: &'a Value,
}

impl ConsentFields<'_> {
    fn validate(&self) -> Result<()> {
        validate_consent_fields(self.channel, self.purpose, self.status, self.source)
    }
}

/// Insert the consent row plus the segment-dirty mark and audit entry inside
/// the caller's transaction. Callers own profile validation (and, for the
/// external bridge, locking) before invoking this.
async fn insert_consent_in_tx(
    conn: &mut PgConnection,
    user_id: &str,
    consent: &ConsentFields<'_>,
) -> Result<idb::ConsentRow> {
    let row = idb::insert_consent(
        conn,
        user_id,
        consent.channel,
        consent.purpose,
        consent.status,
        consent.source,
        consent.occurred_at,
        consent.actor,
        consent.evidence,
    )
    .await?;
    // Consent changes can flip consent predicates; enqueue segment reevaluation
    // in the same transaction (imports also mark affected users dirty).
    open_engage_storage::segments::upsert_dirty(&mut *conn, user_id, &[], "profile").await?;
    if let Some(a) = consent.actor {
        let payload = serde_json::json!({
            "user_id": user_id,
            "channel": consent.channel,
            "purpose": consent.purpose,
            "status": consent.status,
        });
        idb::insert_audit(
            conn,
            "consent.recorded",
            "api_key",
            Some(a),
            Some("profile"),
            Some(user_id),
            &payload,
        )
        .await?;
    }
    Ok(row)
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
    let consent = ConsentFields {
        channel,
        purpose,
        status,
        source,
        occurred_at,
        actor,
        evidence,
    };
    consent.validate()?;
    let mut tx = pool.begin().await?;
    // Same lock order as merge/erasure: privacy gate, then profile row.
    open_engage_storage::segments::lock_privacy_shared(&mut tx).await?;
    let locked = idb::lock_profiles(&mut tx, &[user_id.to_string()]).await?;
    let profile = locked
        .into_iter()
        .next()
        .ok_or(IdentityError::ProfileNotFound)?;
    if profile.status == "erased" {
        return Err(IdentityError::UserErased);
    }
    let row = insert_consent_in_tx(&mut tx, user_id, &consent).await?;
    tx.commit().await?;
    Ok(row)
}

// ------------------------------------------------- external-ID bridge (A03)

/// Failure modes of `record_consent_by_external_id`. Kept distinct from
/// `IdentityError` so the HTTP layer can map the bridge's fail-closed cases
/// (notably `Ambiguous`) without widening the shared identity error type.
#[derive(Debug)]
pub enum ExternalConsentError {
    Blocked,
    Invalid(String),
    ProfileNotFound,
    UserErased,
    Ambiguous,
    Storage(String),
}

impl From<IdentityError> for ExternalConsentError {
    fn from(e: IdentityError) -> Self {
        match e {
            IdentityError::Blocked => ExternalConsentError::Blocked,
            IdentityError::Invalid(m) => ExternalConsentError::Invalid(m),
            IdentityError::ProfileNotFound => ExternalConsentError::ProfileNotFound,
            IdentityError::UserErased => ExternalConsentError::UserErased,
            IdentityError::MergeConflict(_) => ExternalConsentError::Ambiguous,
            other => ExternalConsentError::Storage(other.to_string()),
        }
    }
}

impl From<sqlx::Error> for ExternalConsentError {
    fn from(e: sqlx::Error) -> Self {
        ExternalConsentError::Storage(e.to_string())
    }
}

impl From<open_engage_storage::StorageError> for ExternalConsentError {
    fn from(e: open_engage_storage::StorageError) -> Self {
        ExternalConsentError::Storage(e.to_string())
    }
}

type ExternalResult<T> = std::result::Result<T, ExternalConsentError>;

/// Bound on `merged_into` hops, mirroring `follow_merged_into`.
const MAX_CHAIN_HOPS: usize = 100;
/// Bounded retries when revalidation finds the chain moved to a profile
/// outside the locked set; exhausting them fails closed as `Ambiguous`.
const MAX_EXTERNAL_ATTEMPTS: u32 = 3;

fn identifier_expired(row: &idb::IdentifierRow) -> bool {
    row.expires_at
        .is_some_and(|expires_at| expires_at <= Utc::now())
}

/// Resolve the external identifier's current owner, treating an expired row as
/// unowned so the bridge fails closed without writing.
async fn active_external_owner(
    conn: &mut PgConnection,
    stored_external_id: &str,
) -> Result<Option<String>> {
    let row = idb::find_identifier(conn, "external_id", stored_external_id).await?;
    Ok(match row {
        Some(row) if !identifier_expired(&row) => Some(row.user_id),
        _ => None,
    })
}

/// Collect the profile IDs on the snapshot chain starting at `owner`
/// (including nodes that turn out to be missing), for deterministic locking.
async fn collect_chain_ids(conn: &mut PgConnection, owner: &str) -> Result<Vec<String>> {
    let mut ids = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    let mut current = owner.to_string();
    for _ in 0..MAX_CHAIN_HOPS {
        if !seen.insert(current.clone()) {
            break;
        }
        ids.push(current.clone());
        match idb::get_profile(conn, &current).await? {
            Some(p) => match p.merged_into {
                Some(next) => current = next,
                None => break,
            },
            None => break,
        }
    }
    Ok(ids)
}

enum Revalidation {
    Canonical(String),
    /// Chain now involves a profile outside the locked set; retry the
    /// attempt against a fresh snapshot instead of writing anything.
    Retry,
    Fail(ExternalConsentError),
}

/// Re-read the identifier owner and the whole `merged_into` chain after the
/// candidate profiles are locked. Every visited profile must be in the
/// locked set, the chain must terminate at a single active profile, and no
/// node may be erased; anything else fails closed or retries.
async fn revalidate_locked_chain(
    conn: &mut PgConnection,
    stored_external_id: &str,
    locked_ids: &HashSet<String>,
) -> Revalidation {
    let owner = match active_external_owner(conn, stored_external_id).await {
        Ok(Some(owner)) => owner,
        Ok(None) => return Revalidation::Fail(ExternalConsentError::ProfileNotFound),
        Err(e) => return Revalidation::Fail(ExternalConsentError::from(e)),
    };
    let mut seen: HashSet<String> = HashSet::new();
    let mut current = owner;
    for _ in 0..MAX_CHAIN_HOPS {
        if !seen.insert(current.clone()) {
            return Revalidation::Fail(ExternalConsentError::Ambiguous);
        }
        if !locked_ids.contains(&current) {
            // A chain moved to a profile outside the locked set must be
            // retried from a fresh snapshot; a missing profile is broken.
            return match idb::get_profile(conn, &current).await {
                Ok(Some(_)) => Revalidation::Retry,
                Ok(None) => Revalidation::Fail(ExternalConsentError::Ambiguous),
                Err(e) => Revalidation::Fail(ExternalConsentError::from(e)),
            };
        }
        let profile = match idb::get_profile(conn, &current).await {
            Ok(Some(p)) => p,
            Ok(None) => return Revalidation::Fail(ExternalConsentError::Ambiguous),
            Err(e) => return Revalidation::Fail(ExternalConsentError::from(e)),
        };
        if profile.status == "erased" {
            return Revalidation::Fail(ExternalConsentError::UserErased);
        }
        match profile.merged_into {
            Some(next) => current = next,
            None => {
                return match profile.status == "active" {
                    true => Revalidation::Canonical(current),
                    false => Revalidation::Fail(ExternalConsentError::Ambiguous),
                };
            }
        }
    }
    Revalidation::Fail(ExternalConsentError::Ambiguous)
}

/// Resolve `raw_external_user_id` and record consent atomically in one
/// transaction: shared privacy lock first (the order merge/erasure use,
/// inverse-exclusive), then the snapshot chain's profiles locked
/// `FOR UPDATE ORDER BY user_id`, then full revalidation of the identifier
/// owner and chain before any write, so a raced merge/erase either resolves
/// to the valid current canonical profile or fails closed — never a stale
/// consent or audit row. Returns the consent row and the stored external ID.
#[allow(clippy::too_many_arguments)]
pub async fn record_consent_by_external_id(
    pool: &PgPool,
    keys: &IdentityKeys,
    raw_external_user_id: &str,
    channel: &str,
    purpose: &str,
    status: &str,
    source: &str,
    occurred_at: DateTime<Utc>,
    actor: Option<&str>,
    evidence: &Value,
) -> ExternalResult<(idb::ConsentRow, String)> {
    let consent = ConsentFields {
        channel,
        purpose,
        status,
        source,
        occurred_at,
        actor,
        evidence,
    };
    consent.validate()?;
    let stored = prepare_external_id(keys, raw_external_user_id)?;
    for attempt in 0..MAX_EXTERNAL_ATTEMPTS {
        let mut tx = pool.begin().await?;
        open_engage_storage::segments::lock_privacy_shared(&mut tx).await?;
        let owner = match active_external_owner(&mut tx, &stored).await? {
            Some(owner) => owner,
            None => {
                tx.rollback().await?;
                return Err(ExternalConsentError::ProfileNotFound);
            }
        };
        let candidates = collect_chain_ids(&mut tx, &owner).await?;
        let locked = idb::lock_profiles(&mut tx, &candidates).await?;
        let locked_ids: HashSet<String> = locked.into_iter().map(|p| p.user_id).collect();
        match revalidate_locked_chain(&mut tx, &stored, &locked_ids).await {
            Revalidation::Canonical(canonical) => {
                let row = insert_consent_in_tx(&mut tx, &canonical, &consent).await?;
                tx.commit().await?;
                return Ok((row, stored));
            }
            Revalidation::Retry => {
                tx.rollback().await?;
                if attempt + 1 >= MAX_EXTERNAL_ATTEMPTS {
                    return Err(ExternalConsentError::Ambiguous);
                }
            }
            Revalidation::Fail(e) => {
                tx.rollback().await?;
                return Err(e);
            }
        }
    }
    Err(ExternalConsentError::Ambiguous)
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
