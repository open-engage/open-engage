use serde_json::{Map, Value};
use sqlx::postgres::PgConnection;
use sqlx::PgPool;
use uuid::Uuid;

use open_engage_storage::identity as idb;

use super::model::*;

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

pub(super) fn snapshot_json(p: &idb::ProfileRow) -> Value {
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

pub(super) async fn profile_counts(conn: &mut PgConnection, user_id: &str) -> Result<MergeCounts> {
    Ok(MergeCounts {
        events: idb::count_events(conn, user_id).await?,
        identifiers: idb::list_identifiers(conn, user_id).await?.len() as i64,
        consents: idb::count_consents(conn, user_id).await?,
        memberships: idb::count_memberships(conn, user_id).await?,
        open_runs: idb::count_open_runs(conn, user_id).await?,
    })
}

pub(super) fn type_conflicts(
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
pub(super) async fn execute_merge(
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
    // STO-008: erase tombstones prevent merging into or from an erased subject.
    if open_engage_storage::erasure::any_subject_erased(
        conn,
        &[source.to_string(), target.to_string()],
    )
    .await?
    {
        return Err(IdentityError::UserErased);
    }
    // Serialize static capture/upload against canonical identity changes under
    // the same privacy gate used by erasure. Acquisition happens before any
    // profile lock so captures never snapshot a mid-merge identity.
    open_engage_storage::segments::lock_privacy_exclusive(&mut *conn).await?;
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
    // Static/snapshot membership moves happen in this transaction before the
    // profile status trigger fires; the trigger remains a fallback for direct
    // profile updates outside the identity service.
    open_engage_storage::segments::move_static_membership(conn, source, target).await?;
    idb::mark_merged(conn, source, target).await?;
    idb::touch_profile(conn, target).await?;
    open_engage_storage::identity_projection::merge_customer_features(
        conn,
        &[source.to_string()],
        target,
    )
    .await?;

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
    // Invalidate both leases atomically. The inactive source must leave
    // dynamic audiences even if it never receives another event.
    open_engage_storage::segments::mark_dirty_batch(
        &mut *conn,
        &[source, target],
        &[],
        "profile",
    )
    .await?;
    if idb::identity_outbox_enabled() {
        let source_customer = idb::ensure_customer_id(conn, source).await?;
        let target_customer = idb::ensure_customer_id(conn, target).await?;
        let payload = serde_json::json!({
            "merge_id": merge_id.to_string(),
            "source_user_id": source,
            "target_user_id": target,
            "source_customer_id": source_customer.to_string(),
            "target_customer_id": target_customer.to_string(),
            "trigger_type": trigger,
            "moved_events": counts.events,
        });
        idb::enqueue_identity_outbox(conn, "identity.merged", &payload).await?;
    }
    Ok((merge_id, counts))
}

// ---------------------------------------------------------------- merge API

pub(crate) async fn merge_in_tx(
    conn: &mut PgConnection,
    source: &str,
    target: &str,
    dry_run: bool,
    actor: Option<&str>,
    reason: Option<&str>,
    trigger: &str,
) -> Result<MergeOutcome> {
    if source == target {
        return Err(IdentityError::MergeConflict(
            "source and target are the same profile".into(),
        ));
    }
    let src = idb::get_profile(conn, source)
        .await?
        .ok_or(IdentityError::ProfileNotFound)?;
    let tgt = idb::get_profile(conn, target)
        .await?
        .ok_or(IdentityError::ProfileNotFound)?;
    if src.status == "erased" || tgt.status == "erased" {
        return Err(IdentityError::UserErased);
    }
    if open_engage_storage::erasure::any_subject_erased(
        conn,
        &[source.to_string(), target.to_string()],
    )
    .await?
    {
        return Err(IdentityError::UserErased);
    }
    if src.status == "merged" || tgt.status == "merged" {
        return Err(IdentityError::MergeConflict(
            "source or target already merged".into(),
        ));
    }
    let src_ids = idb::list_identifiers(conn, source).await?;
    let tgt_ids = idb::list_identifiers(conn, target).await?;
    let conflicts = type_conflicts(&src_ids, &tgt_ids);
    let counts = profile_counts(conn, source).await?;
    if dry_run {
        return Ok(MergeOutcome {
            dry_run: true,
            merge_id: None,
            source_user_id: source.to_string(),
            target_user_id: target.to_string(),
            created_by: actor.map(str::to_string),
            created_at: None,
            moved: counts,
            conflicts,
        });
    }
    let (merge_id, moved) =
        execute_merge(conn, source, target, trigger, None, actor, reason).await?;
    let created_at = open_engage_storage::ingestion::now(conn).await.ok();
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

pub async fn merge_api(
    pool: &PgPool,
    source: &str,
    target: &str,
    dry_run: bool,
    actor: Option<&str>,
    reason: Option<&str>,
) -> Result<MergeOutcome> {
    let mut tx = pool.begin().await?;
    let outcome = merge_in_tx(&mut tx, source, target, dry_run, actor, reason, "merge_api").await?;
    match dry_run {
        true => tx.rollback().await?,
        false => tx.commit().await?,
    }
    Ok(outcome)
}

// ---------------------------------------------------------------- quarantine

fn quarantine_provenance(
    current: &Value,
    disposition: &str,
    actor: Option<&str>,
    reason: Option<&str>,
    applied_merge_id: Option<Uuid>,
) -> Value {
    let mut provenance = match current.clone() {
        Value::Object(map) => map,
        _ => Map::new(),
    };
    provenance.insert(
        "disposition".to_string(),
        Value::String(disposition.to_string()),
    );
    if let Some(actor) = actor {
        provenance.insert(
            "disposition_actor".to_string(),
            Value::String(actor.to_string()),
        );
    }
    if let Some(reason) = reason {
        provenance.insert(
            "disposition_reason".to_string(),
            Value::String(reason.to_string()),
        );
    }
    if let Some(merge_id) = applied_merge_id {
        provenance.insert(
            "applied_merge_id".to_string(),
            Value::String(merge_id.to_string()),
        );
    }
    provenance.insert(
        "dispositioned_at".to_string(),
        Value::String(chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros, true)),
    );
    Value::Object(provenance)
}

fn audit_actor_type(actor: Option<&str>) -> &'static str {
    match actor {
        Some(actor) if actor.starts_with("api_key:") => "api_key",
        Some(actor) if actor.starts_with("user:") => "user",
        _ => "system",
    }
}

async fn lock_open_quarantine(conn: &mut PgConnection, merge_id: Uuid) -> Result<idb::MergeLogRow> {
    let row = idb::lock_merge_log(conn, merge_id)
        .await?
        .ok_or(IdentityError::MergeNotFound)?;
    if row.action != "quarantine" {
        return Err(IdentityError::MergeConflict(
            "not a quarantine record".into(),
        ));
    }
    if row.status != "open" {
        return Err(IdentityError::MergeConflict(
            "quarantine already closed".into(),
        ));
    }
    Ok(row)
}

pub async fn dismiss_quarantine(
    pool: &PgPool,
    merge_id: Uuid,
    actor: Option<&str>,
    reason: Option<&str>,
) -> Result<QuarantineDisposition> {
    let mut tx = pool.begin().await?;
    open_engage_storage::segments::lock_privacy_exclusive(&mut *tx).await?;
    let row = lock_open_quarantine(&mut tx, merge_id).await?;
    let provenance = quarantine_provenance(&row.provenance, "dismissed", actor, reason, None);
    idb::set_quarantine_status(&mut tx, merge_id, "dismissed", &provenance).await?;
    let audit_payload = serde_json::json!({
        "merge_id": merge_id.to_string(),
        "source_user_id": row.source_user_id,
        "target_user_id": row.target_user_id,
        "reason": reason,
    });
    idb::insert_audit(
        &mut tx,
        "profile.quarantine_dismissed",
        audit_actor_type(actor),
        actor,
        Some("profile"),
        Some(&row.source_user_id),
        &audit_payload,
    )
    .await?;
    tx.commit().await?;
    Ok(QuarantineDisposition {
        merge_id,
        status: "dismissed".to_string(),
        source_user_id: row.source_user_id,
        target_user_id: row.target_user_id,
        applied_merge_id: None,
    })
}

pub async fn resolve_quarantine_merge(
    pool: &PgPool,
    merge_id: Uuid,
    actor: Option<&str>,
    reason: Option<&str>,
) -> Result<QuarantineDisposition> {
    let mut tx = pool.begin().await?;
    open_engage_storage::segments::lock_privacy_exclusive(&mut *tx).await?;
    let row = lock_open_quarantine(&mut tx, merge_id).await?;
    let (applied_merge_id, _) = execute_merge(
        &mut tx,
        &row.source_user_id,
        &row.target_user_id,
        "merge_api",
        None,
        actor,
        reason,
    )
    .await?;
    let provenance = quarantine_provenance(
        &row.provenance,
        "resolved_merge",
        actor,
        reason,
        Some(applied_merge_id),
    );
    idb::set_quarantine_status(&mut tx, merge_id, "resolved", &provenance).await?;
    let audit_payload = serde_json::json!({
        "merge_id": merge_id.to_string(),
        "applied_merge_id": applied_merge_id.to_string(),
        "source_user_id": row.source_user_id,
        "target_user_id": row.target_user_id,
        "reason": reason,
    });
    idb::insert_audit(
        &mut tx,
        "profile.quarantine_resolved",
        audit_actor_type(actor),
        actor,
        Some("profile"),
        Some(&row.target_user_id),
        &audit_payload,
    )
    .await?;
    tx.commit().await?;
    Ok(QuarantineDisposition {
        merge_id,
        status: "resolved".to_string(),
        source_user_id: row.source_user_id,
        target_user_id: row.target_user_id,
        applied_merge_id: Some(applied_merge_id),
    })
}
