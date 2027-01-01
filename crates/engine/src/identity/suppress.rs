use chrono::{DateTime, Utc};
use sqlx::PgPool;

use open_engage_storage::identity as idb;

use super::model::*;
use super::*;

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
    // Same lock order as merge/erasure/consent: privacy gate, then sorted
    // profile row locks.
    open_engage_storage::segments::lock_privacy_shared(&mut tx).await?;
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
    group.sort();
    group.dedup();
    idb::lock_profiles(&mut tx, &group).await?;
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
