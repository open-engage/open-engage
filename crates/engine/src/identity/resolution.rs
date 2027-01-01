use chrono::{DateTime, Duration, Utc};
use serde_json::{Map, Value};
use sqlx::postgres::PgConnection;
use uuid::Uuid;

use open_engage_storage::identity as idb;

use super::model::*;
use super::*;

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
    let mut quarantine_ids: Vec<Uuid> = Vec::new();
    let mut attached: Vec<(IdentKind, String)> = Vec::new();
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
                        let merge_id = idb::insert_merge_log(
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
                        quarantine_ids.push(merge_id);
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
                            let merge_id = idb::insert_merge_log(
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
                            quarantine_ids.push(merge_id);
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
                if inserted {
                    attached.push((p.kind, p.stored_value.clone()));
                }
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
                                    let merge_id = idb::insert_merge_log(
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
                                    quarantine_ids.push(merge_id);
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
            match idb::update_attributes(conn, &canonical, &Value::Object(attrs)).await {
                Ok(()) => {}
                Err(open_engage_storage::StorageError::Db(sqlx::Error::Database(db)))
                    if db.code().as_deref() == Some("23514") =>
                {
                    return Err(IdentityError::Invalid(
                        "profile attributes exceed 32768 bytes".into(),
                    ));
                }
                Err(error) => return Err(error.into()),
            }
        }
    }
    apply_vault_fields(conn, keys, &canonical, &vault).await?;
    idb::touch_profile(conn, &canonical).await?;
    let customer_id = idb::ensure_customer_id(&mut *conn, &canonical).await?;
    if idb::identity_outbox_enabled() {
        let resolved = serde_json::json!({
            "user_id": canonical,
            "customer_id": customer_id.to_string(),
            "quarantined": quarantined,
            "trigger": trigger,
        });
        idb::enqueue_identity_outbox(conn, "customer.resolved", &resolved).await?;
        for (kind, value) in &attached {
            let payload = serde_json::json!({
                "user_id": canonical,
                "customer_id": customer_id.to_string(),
                "identifier_type": kind.as_str(),
                "identifier_value": value,
            });
            idb::enqueue_identity_outbox(conn, "identity.identifier_attached", &payload).await?;
        }
        for merge_id in &quarantine_ids {
            let payload = serde_json::json!({
                "merge_id": merge_id.to_string(),
                "user_id": canonical,
                "customer_id": customer_id.to_string(),
                "trigger_type": trigger,
            });
            idb::enqueue_identity_outbox(conn, "identity.quarantine_recorded", &payload).await?;
        }
    }
    Ok(Resolution {
        user_id: canonical,
        quarantined,
    })
}
