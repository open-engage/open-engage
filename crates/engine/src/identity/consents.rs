use chrono::{DateTime, Utc};
use serde_json::Value;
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
    // Consent changes can flip consent predicates; enqueue segment reevaluation
    // in the same transaction (imports also mark affected users dirty).
    open_engage_storage::segments::upsert_dirty(&mut *tx, user_id, &[], "profile").await?;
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
