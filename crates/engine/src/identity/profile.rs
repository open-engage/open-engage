use std::collections::HashMap;

use serde_json::Value;
use sqlx::PgPool;

use open_engage_storage::identity as idb;

use super::model::*;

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

#[derive(Debug, Clone, Default)]
pub struct MaskedContacts {
    pub email: Option<String>,
    pub phone: Option<String>,
}

/// Bounded masked contact projection for directory pages. Vault decryption
/// happens server-side; only masked values leave this function.
pub async fn masked_contacts(
    pool: &PgPool,
    keys: &IdentityKeys,
    user_ids: &[String],
) -> HashMap<String, MaskedContacts> {
    let mut out = HashMap::new();
    if user_ids.is_empty() {
        return out;
    }
    let Ok(mut conn) = pool.acquire().await else {
        return out;
    };
    for user_id in user_ids {
        let Ok(value) =
            crate::security::decrypt_pii_conn(&mut conn, &keys.kdl, &keys.master_key, user_id)
                .await
        else {
            continue;
        };
        let Some(fields) = value.as_object() else {
            continue;
        };
        let email = fields.get("email").and_then(Value::as_str).map(mask_email);
        let phone = fields.get("phone").and_then(Value::as_str).map(mask_phone);
        if email.is_some() || phone.is_some() {
            out.insert(user_id.clone(), MaskedContacts { email, phone });
        }
    }
    out
}

/// Additive deduplicated profile tags; all validation happens at the API
/// boundary and the storage update is atomic with its audit entry.
pub async fn add_tags(
    pool: &PgPool,
    user_id: &str,
    tags: &[String],
    actor: &str,
) -> Result<Vec<String>> {
    idb::add_profile_tags(pool, user_id, tags, actor)
        .await
        .map_err(|e| match e {
            open_engage_storage::StorageError::NotFound(_) => IdentityError::ProfileNotFound,
            open_engage_storage::StorageError::Conflict(code) if code == "user_erased" => {
                IdentityError::UserErased
            }
            open_engage_storage::StorageError::Invalid(message) => IdentityError::Invalid(message),
            other => IdentityError::Storage(other.to_string()),
        })
}
