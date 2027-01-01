use open_engage_contracts::Config;
use serde_json::{json, Value};
use sqlx::PgPool;
use uuid::Uuid;

use open_engage_storage::delivery as store;
use open_engage_storage::identity as idb;

use crate::{EngineError, Result};

use super::super::policy::consent_ok;
use super::super::*;

pub(super) enum GuardOutcome {
    Allowed,
    Blocked,
    LeaseLost,
}

pub(super) fn normalize_address(channel: &str, address: &str) -> String {
    match channel {
        "email" => crate::security::normalize_email(address),
        "sms" => crate::security::normalize_phone(address.trim()),
        _ => address.trim().to_string(),
    }
}

pub(super) fn canonical_hash(cur: &Config, channel: &str, address: &str) -> Option<Vec<u8>> {
    match channel {
        "email" => Some(crate::security::email_digest(cur, address)),
        "sms" => Some(crate::security::phone_digest(cur, address)),
        _ => None,
    }
}

async fn is_blocked(
    tx: &mut sqlx::PgConnection,
    cur: &Config,
    ledger: &store::LedgerRecord,
    ledger_hash: Option<&[u8]>,
    resolved_hash: Option<&[u8]>,
    legacy_hash: Option<&[u8]>,
) -> Result<Option<&'static str>> {
    if store::is_erased(&mut *tx, &ledger.user_id).await? {
        return Ok(Some("user_erased"));
    }
    let purpose = ledger
        .metadata
        .get("purpose")
        .and_then(Value::as_str)
        .unwrap_or("marketing");
    let consent =
        store::latest_consent(&mut *tx, &ledger.user_id, &ledger.channel, purpose).await?;
    if !consent_ok(consent.as_deref(), purpose) {
        return Ok(Some("consent_required"));
    }
    let canonical = idb::canonical_user_id(&mut *tx, &ledger.user_id).await?;
    let group = idb::merge_group_canonical(&mut *tx, &canonical).await?;
    let mut candidates: Vec<Vec<u8>> = Vec::new();
    let mut push_candidate = |hash: Vec<u8>| {
        if !candidates.contains(&hash) {
            candidates.push(hash);
        }
    };
    for uid in &group {
        if let Some(profile) = idb::get_profile(&mut *tx, uid).await? {
            let profile_hash = match ledger.channel.as_str() {
                "email" => profile.email_hash,
                "sms" => profile.phone_hash,
                _ => None,
            };
            if let Some(hash) = profile_hash {
                push_candidate(hash);
            }
        }
        push_candidate(recipient_hash_for(cur, &ledger.channel, uid, None, None));
    }
    for hash in [resolved_hash, legacy_hash, ledger_hash]
        .into_iter()
        .flatten()
    {
        push_candidate(hash.to_vec());
    }
    for hash in &candidates {
        if store::is_suppressed(&mut *tx, &ledger.channel, hash).await? {
            return Ok(Some("suppressed"));
        }
    }
    Ok(None)
}

/// Fence on the ledger lease, re-check current send policy and recipient
/// consent/suppression, and atomically complete a suppressed job. Any
/// uncertainty returns without dispatching.
pub(super) async fn guard_before_dispatch(
    pool: &PgPool,
    cur: &Config,
    ledger: &store::LedgerRecord,
    job: &store::JobRecord,
    job_lease: Uuid,
    ledger_lease: Uuid,
    resolved_address: Option<&str>,
) -> Result<GuardOutcome> {
    let resolved_hash = resolved_address.and_then(|a| canonical_hash(cur, &ledger.channel, a));
    let legacy_hash = resolved_address
        .map(|a| recipient_hash_for(cur, &ledger.channel, &ledger.user_id, None, Some(a)));
    let mut tx = pool.begin().await.map_err(EngineError::from)?;
    let ledger_hash = store::lock_sending_recipient_hash(&mut tx, &ledger.message_id, ledger_lease)
        .await
        .map_err(EngineError::from)?;
    let Some(ledger_hash) = ledger_hash else {
        let _ = tx.rollback().await;
        return Ok(GuardOutcome::LeaseLost);
    };
    if let Some(reason) = is_blocked(
        &mut tx,
        cur,
        ledger,
        ledger_hash.as_deref(),
        resolved_hash.as_deref(),
        legacy_hash.as_deref(),
    )
    .await?
    {
        let finished = store::finish_ledger(
            &mut tx,
            &ledger.message_id,
            ledger_lease,
            "suppressed",
            Some(reason),
            None,
            &json!({}),
        )
        .await?;
        let completed = if finished {
            store::complete_job(&mut tx, job.job_id, job_lease, &json!({"suppressed": true}))
                .await?
        } else {
            false
        };
        if finished && completed {
            tx.commit().await.map_err(EngineError::from)?;
            return Ok(GuardOutcome::Blocked);
        }
        let _ = tx.rollback().await;
        return Ok(GuardOutcome::LeaseLost);
    }
    if let Some(hash) = resolved_hash.as_deref() {
        let updated =
            store::set_sending_recipient_hash(&mut tx, &ledger.message_id, ledger_lease, hash)
                .await
                .map_err(EngineError::from)?;
        if !updated {
            let _ = tx.rollback().await;
            return Ok(GuardOutcome::LeaseLost);
        }
    }
    tx.commit().await.map_err(EngineError::from)?;
    Ok(GuardOutcome::Allowed)
}
