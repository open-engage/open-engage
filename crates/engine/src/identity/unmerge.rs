use chrono::Duration;
use serde_json::{Map, Value};
use sqlx::PgPool;
use uuid::Uuid;

use open_engage_storage::identity as idb;

use super::model::*;
use super::*;

pub async fn unmerge_api(
    pool: &PgPool,
    merge_id: Uuid,
    actor: Option<&str>,
    reason: Option<&str>,
) -> Result<UnmergeOutcome> {
    let mut tx = pool.begin().await?;
    // Same exclusive privacy gate as merge/erasure before touching profiles.
    open_engage_storage::segments::lock_privacy_exclusive(&mut tx).await?;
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
    open_engage_storage::segments::upsert_dirty_batch(
        &mut *tx,
        &[&original.source_user_id, &original.target_user_id],
        &[],
        "profile",
    )
    .await?;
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
