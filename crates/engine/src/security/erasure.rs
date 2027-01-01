use serde_json::{json, Value};
use sqlx::PgPool;

use open_engage_contracts::Config;
use open_engage_storage::security as store;

use super::*;

// ---------------------------------------------------------------------------
// Erasure saga (04 §5.2)
// ---------------------------------------------------------------------------

/// LIFE-003 unified erasure target interface (implemented by the built-in
/// saga target steps: rows, blocks, search segments, projections, exports,
/// vault keys and remote connector actions).
pub trait ErasureTarget {
    fn target_type(&self) -> &'static str;
}

/// Verification report proving no readable subject data remains across all
/// representations after completion.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct VerificationReport {
    pub request_id: uuid::Uuid,
    pub canary_counts: std::collections::BTreeMap<String, i64>,
    pub blocks_scanned: i64,
    pub block_rows_matching: i64,
    pub search_segments_scanned: i64,
    pub search_docs_scanned: i64,
    pub search_docs_matching: i64,
    pub erasure_targets_open: i64,
    pub export_files_existing: i64,
    pub pii_state: String,
    pub passed: bool,
    pub failures: Vec<String>,
}

pub struct TickReport {
    pub erasure_step: Option<String>,
    pub dsar_export_processed: bool,
    pub retention_ran: bool,
}

fn valid_erasure_reason(reason: &str) -> bool {
    matches!(reason, "user_request" | "legal" | "admin")
}

/// Create an erasure request (+ 9 steps + audit) in one transaction.
pub async fn create_erasure(
    pool: &PgPool,
    caller: &str,
    user_id: &str,
    reason: &str,
) -> Result<(store::DeletionRequestRow, Vec<store::StepRow>)> {
    if !valid_erasure_reason(reason) {
        return Err(SecurityError::InvalidInput(
            "reason must be one of user_request|legal|admin".to_string(),
        ));
    }
    let status = store::profile_status(pool, user_id)
        .await
        .map_err(SecurityError::from)?;
    match status.as_deref() {
        Some("erased") => return Err(SecurityError::Erased),
        Some(_) => {}
        None => {
            if store::erasure_completed_exists(pool, user_id)
                .await
                .map_err(SecurityError::from)?
            {
                return Err(SecurityError::Erased);
            }
            return Err(SecurityError::NotFound("profile_not_found".to_string()));
        }
    }
    let mut related: Vec<String> = vec![user_id.to_string()];
    for neighbor in store::merge_neighbors(pool, user_id)
        .await
        .map_err(SecurityError::from)?
    {
        if !related.contains(&neighbor) {
            related.push(neighbor);
        }
    }
    let mut tx = pool.begin().await.map_err(SecurityError::from)?;
    let request_id = store::insert_request(&mut tx, user_id, &related, reason, caller)
        .await
        .map_err(SecurityError::from)?;
    store::append_audit(
        &mut tx,
        &store::NewAudit {
            event_type: "erasure.requested".to_string(),
            actor_type: if caller.starts_with("api_key:") {
                "api_key".to_string()
            } else if caller.starts_with("user:") {
                "user".to_string()
            } else {
                "system".to_string()
            },
            actor_id: Some(caller.to_string()),
            subject_type: Some("deletion_request".to_string()),
            subject_id: Some(request_id.to_string()),
            payload: json!({"user_id": user_id, "reason": reason}),
        },
    )
    .await
    .map_err(SecurityError::from)?;
    tx.commit().await.map_err(SecurityError::from)?;
    match store::get_request(pool, request_id).await {
        Ok(Some(pair)) => Ok(pair),
        Ok(None) => Err(SecurityError::Storage(
            "erasure request vanished".to_string(),
        )),
        Err(e) => Err(SecurityError::from(e)),
    }
}

pub(super) fn actor_type_of(caller: &str) -> String {
    if caller.starts_with("api_key:") {
        "api_key".to_string()
    } else if caller.starts_with("user:") {
        "user".to_string()
    } else {
        "system".to_string()
    }
}

/// Recipient hashes captured by `block_sends` (profiles/identifiers are
/// deleted by later steps, so later steps MUST reuse the stored result).
async fn hashes_hex_for_step(
    pool: &PgPool,
    cfg: &Config,
    request_id: uuid::Uuid,
    related: &[String],
) -> Result<Vec<String>> {
    if let Some((_req, steps)) = store::get_request(pool, request_id)
        .await
        .map_err(SecurityError::from)?
    {
        for s in &steps {
            if s.step_name == "block_sends" {
                if let Some(arr) = s
                    .result
                    .get("recipient_hashes_hex")
                    .and_then(Value::as_array)
                {
                    let hexes: Vec<String> = arr
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect();
                    if !hexes.is_empty() {
                        return Ok(hexes);
                    }
                }
            }
        }
    }
    // Fallback (block_sends not yet recorded): recompute from live rows.
    let mut hexes: Vec<String> = Vec::new();
    for user in related {
        for (_channel, digest) in store::recipient_hashes(pool, user)
            .await
            .map_err(SecurityError::from)?
        {
            let h = hex::encode(&digest);
            if !hexes.contains(&h) {
                hexes.push(h);
            }
        }
    }
    // Always include the webhook digest of the primary user so the
    // canary's positive suppression check has at least one row.
    if let Some(primary) = related.first() {
        let h = hex::encode(webhook_digest(cfg, primary));
        if !hexes.contains(&h) {
            hexes.push(h);
        }
    }
    Ok(hexes)
}

async fn step_block_sends(
    pool: &PgPool,
    kdl: &PgPool,
    cfg: &Config,
    req: &store::DeletionRequestRow,
) -> Result<Value> {
    // Precompute before any deletion (hashes come from profiles/identifiers).
    let mut entries: Vec<(String, Vec<u8>)> = Vec::new();
    for user in &req.related_user_ids {
        for (channel, digest) in store::recipient_hashes(pool, user)
            .await
            .map_err(SecurityError::from)?
        {
            entries.push((channel, digest));
        }
    }
    entries.push((
        "webhook".to_string(),
        webhook_digest(cfg, &req.related_user_ids[0]),
    ));
    // Build the connector removal plan while the PII vault and memberships
    // still exist (pre-vault path). This never waits for a remote provider.
    let connector_plan = super::erasure_connectors::build_plan(
        pool,
        kdl,
        cfg,
        req.request_id,
        &req.related_user_ids,
    )
    .await?;
    let mut tx = pool.begin().await.map_err(SecurityError::from)?;
    for (channel, digest) in &entries {
        store::insert_suppression(&mut tx, channel, digest, "erasure", "erasure")
            .await
            .map_err(SecurityError::from)?;
    }
    let (runs, waiters, outbound) = store::cancel_open_runs(&mut tx, &req.related_user_ids)
        .await
        .map_err(SecurityError::from)?;
    let connector_outcome =
        super::erasure_connectors::apply_plan(&mut tx, &connector_plan, &req.related_user_ids)
            .await?;
    open_engage_storage::erasure::lock_subjects_exclusive(&mut tx, &req.related_user_ids)
        .await?;
    let tombstones = open_engage_storage::erasure::insert_tombstones(
        &mut tx,
        req.request_id,
        &req.related_user_ids,
        None,
    )
    .await?;
    tx.commit().await.map_err(SecurityError::from)?;
    let mut result = json!({
        "suppressions": entries.len(),
        "tombstones": tombstones,
        "recipient_hashes_hex": entries.iter().map(|(_, d)| hex::encode(d)).collect::<Vec<_>>(),
        "runs_cancelled": runs,
        "waiters_cancelled": waiters,
        "outbound_cancelled": outbound,
    });
    if let (Some(target), Some(connector)) = (result.as_object_mut(), connector_outcome.as_object())
    {
        for (key, value) in connector {
            target.insert(key.clone(), value.clone());
        }
    }
    Ok(result)
}

async fn step_destroy_dek(
    pool: &PgPool,
    kdl: &PgPool,
    cfg: &Config,
    req: &store::DeletionRequestRow,
) -> Result<Value> {
    let mut destroyed: Vec<Value> = Vec::new();
    for user in &req.related_user_ids {
        let outcome = destroy_user_dek(pool, kdl, cfg, user, Some(req.request_id)).await?;
        if let Some(key_id) = outcome.key_id {
            destroyed.push(json!({
                "user_id": user,
                "key_id": key_id.to_string(),
                "key_secret_sha256": outcome.key_secret_sha256,
            }));
        }
    }
    let mut tx = pool.begin().await.map_err(SecurityError::from)?;
    store::set_key_destroyed(&mut tx, req.request_id)
        .await
        .map_err(SecurityError::from)?;
    tx.commit().await.map_err(SecurityError::from)?;
    Ok(json!({"destroyed": destroyed}))
}

async fn execute_step(
    pool: &PgPool,
    kdl: &PgPool,
    cfg: &Config,
    req: &store::DeletionRequestRow,
    step_name: &str,
) -> Result<Value> {
    match step_name {
        "block_sends" => step_block_sends(pool, kdl, cfg, req).await,
        "destroy_dek" => step_destroy_dek(pool, kdl, cfg, req).await,
        "delete_identity_rows" => {
            let mut tx = pool.begin().await.map_err(SecurityError::from)?;
            let c = store::delete_identity_rows(&mut tx, &req.related_user_ids)
                .await
                .map_err(SecurityError::from)?;
            tx.commit().await.map_err(SecurityError::from)?;
            Ok(json!({
                "identifiers": c.identifiers, "consents": c.consents,
                "merge_log": c.merge_log, "pii_vault": c.vault,
                "profiles": c.profiles, "segment_membership": c.memberships,
                "segment_dirty_users": c.dirty_users,
            }))
        }
        "delete_events" => {
            let mut total: i64 = 0;
            loop {
                let mut tx = pool.begin().await.map_err(SecurityError::from)?;
                let n = store::delete_events_rows(&mut tx, &req.related_user_ids)
                    .await
                    .map_err(SecurityError::from)?;
                total += n;
                tx.commit().await.map_err(SecurityError::from)?;
                if n == 0 {
                    break;
                }
            }
            Ok(json!({"events": total}))
        }
        "rewrite_blocks" => {
            let config = open_engage_storage::erasure::ErasureConfig::from_env();
            let summary = open_engage_storage::erasure::rewrite_blocks_for_request(
                pool,
                req.request_id,
                &req.related_user_ids,
                &config,
            )
            .await?;
            let subject_hash =
                open_engage_storage::erasure::merge_group_hash(&req.related_user_ids);
            let payload = json!({
                "blocks_scanned": summary.blocks_scanned,
                "targets_processed": summary.targets_processed,
                "blocks_rewritten": summary.blocks_rewritten,
                "blocks_retired": summary.blocks_retired,
                "rows_removed": summary.rows_removed,
                "rows_remaining": summary.rows_remaining,
            });
            let mut tx = pool.begin().await.map_err(SecurityError::from)?;
            open_engage_storage::erasure::insert_erasure_evidence(
                &mut tx,
                req.request_id,
                "rewrite_blocks",
                "block_rewrite",
                &subject_hash,
                None,
                &payload,
            )
            .await?;
            tx.commit().await.map_err(SecurityError::from)?;
            Ok(json!({
                "blocks_scanned": summary.blocks_scanned,
                "targets_processed": summary.targets_processed,
                "blocks_rewritten": summary.blocks_rewritten,
                "blocks_retired": summary.blocks_retired,
                "rows_removed": summary.rows_removed,
                "rows_remaining": summary.rows_remaining,
                "output_block_ids": summary
                    .outputs
                    .iter()
                    .map(|id| id.to_string())
                    .collect::<Vec<_>>(),
            }))
        }
        "rewrite_search_segments" => {
            let config = open_engage_storage::erasure::ErasureConfig::from_env();
            let search = open_engage_storage::erasure::purge_derived_targets(
                pool,
                req.request_id,
                &req.related_user_ids,
                "search_segment",
                &config,
            )
            .await?;
            let projection = open_engage_storage::erasure::purge_derived_targets(
                pool,
                req.request_id,
                &req.related_user_ids,
                "projection_bucket",
                &config,
            )
            .await?;
            #[cfg(feature = "search")]
            let search_erased = crate::search_service::erase_subjects_from_index(
                pool,
                &req.related_user_ids,
            )
            .await
            .map_err(|error| SecurityError::Storage(error.to_string()))?;
            #[cfg(not(feature = "search"))]
            let search_erased = 0i64;
            let subject_hash =
                open_engage_storage::erasure::merge_group_hash(&req.related_user_ids);
            let payload = json!({
                "search": search,
                "projection": projection,
                "search_segment_docs_erased": search_erased,
            });
            let mut tx = pool.begin().await.map_err(SecurityError::from)?;
            open_engage_storage::erasure::insert_erasure_evidence(
                &mut tx,
                req.request_id,
                "rewrite_search_segments",
                "derived_purge",
                &subject_hash,
                None,
                &payload,
            )
            .await?;
            tx.commit().await.map_err(SecurityError::from)?;
            Ok(payload)
        }
        "delete_delivery_rows" => {
            let hashes =
                hashes_hex_for_step(pool, cfg, req.request_id, &req.related_user_ids).await?;
            let mut tx = pool.begin().await.map_err(SecurityError::from)?;
            let c = store::delete_delivery_rows(&mut tx, &req.related_user_ids, &hashes)
                .await
                .map_err(SecurityError::from)?;
            tx.commit().await.map_err(SecurityError::from)?;
            Ok(json!({
                "send_ledger": c.send_ledger, "provider_events": c.provider_events,
                "outbound_webhook_events": c.outbound, "jobs": c.jobs,
                "journey_signals": c.signals, "journey_goals": c.goals,
                "journey_runs": c.runs,
            }))
        }
        "delete_analytics_rows" => {
            let mut tx = pool.begin().await.map_err(SecurityError::from)?;
            let (c, _files) = store::delete_analytics_rows(&mut tx, &req.related_user_ids)
                .await
                .map_err(SecurityError::from)?;
            tx.commit().await.map_err(SecurityError::from)?;
            Ok(json!({
                "user_daily_features": c.user_daily_features,
                "usage_counters": c.usage_counters,
                "export_jobs": c.export_jobs,
                "projection_buckets": c.projection_buckets,
            }))
        }
        "delete_exports" => {
            let config = open_engage_storage::erasure::ErasureConfig::from_env();
            let result = open_engage_storage::erasure::delete_exports_for_request(
                pool,
                req.request_id,
                &req.related_user_ids,
                &cfg_export_dir(cfg),
                &config,
            )
            .await?;
            Ok(result)
        }
        "destination_delete" => {
            let destinations = store::active_destination_ids(pool)
                .await
                .map_err(SecurityError::from)?;
            let mut jobs: Vec<Value> = Vec::new();
            let mut tx = pool.begin().await.map_err(SecurityError::from)?;
            for dest in &destinations {
                let dedupe = format!("profile.deleted:{}", req.request_id);
                let payload = json!({
                    "event_type": "profile.deleted",
                    "request_id": req.request_id.to_string(),
                });
                // Err = already enqueued on a prior attempt: idempotent skip.
                if let Ok((_event_id, job_id)) =
                    store::insert_destination_delete(&mut tx, *dest, &dedupe, &payload).await
                {
                    jobs.push(json!({
                        "destination_id": dest.to_string(),
                        "kind": "profile.deleted",
                        "job_id": job_id.to_string(),
                    }));
                }
            }
            tx.commit().await.map_err(SecurityError::from)?;
            Ok(json!({"destination_jobs": jobs}))
        }
        "canary_reads" => {
            let hashes =
                hashes_hex_for_step(pool, cfg, req.request_id, &req.related_user_ids).await?;
            let counts = store::canary_counts(pool, &req.related_user_ids, &hashes)
                .await
                .map_err(SecurityError::from)?;
            let mut canary = serde_json::Map::new();
            let mut failures: Vec<String> = Vec::new();
            for (name, count) in &counts {
                canary.insert(name.clone(), json!(count));
                if name == "erasure_suppressions" {
                    if *count < 1 {
                        failures.push(name.clone());
                    }
                } else if *count != 0 {
                    failures.push(name.clone());
                }
            }
            let connector_refs =
                super::erasure_connectors::count_connector_user_refs(pool, &req.related_user_ids)
                    .await?;
            canary.insert(
                "connector_delivery_user_refs".to_string(),
                json!(connector_refs),
            );
            if connector_refs != 0 {
                failures.push("connector_delivery_user_refs".to_string());
            }
            let block_scan = open_engage_storage::erasure::scan_visible_blocks_for_subjects(
                pool,
                &req.related_user_ids,
            )
            .await?;
            canary.insert("blocks_scanned".to_string(), json!(block_scan.blocks_scanned));
            canary.insert(
                "block_rows_matching".to_string(),
                json!(block_scan.matching_rows),
            );
            if block_scan.matching_rows != 0 {
                failures.push("block_rows_matching".to_string());
            }
            let open_targets =
                open_engage_storage::erasure::count_open_targets(pool, req.request_id).await?;
            canary.insert("erasure_targets_open".to_string(), json!(open_targets));
            if open_targets != 0 {
                failures.push("erasure_targets_open".to_string());
            }
            let export_files = open_engage_storage::erasure::existing_export_file_count(
                pool,
                req.request_id,
                &cfg_export_dir(cfg),
            )
            .await?;
            canary.insert("export_files_existing".to_string(), json!(export_files));
            if export_files != 0 {
                failures.push("export_files_existing".to_string());
            }
            #[cfg(feature = "search")]
            {
                let search_scan = crate::search_service::verify_subjects_absent(
                    pool,
                    &req.related_user_ids,
                )
                .await
                .map_err(|error| SecurityError::Storage(error.to_string()))?;
                canary.insert(
                    "search_segments_scanned".to_string(),
                    json!(search_scan.segments_scanned),
                );
                canary.insert(
                    "search_docs_matching".to_string(),
                    json!(search_scan.matching_docs),
                );
                if search_scan.matching_docs != 0 {
                    failures.push("search_docs_matching".to_string());
                }
            }
            #[cfg(not(feature = "search"))]
            {
                canary.insert("search_docs_matching".to_string(), json!(0));
            }
            // PII must be unreadable: vault row absent/destroyed, or decrypt fails.
            let pii_state = match store::get_vault(pool, &req.user_id).await {
                Ok(None) => "failed_key_destroyed",
                Ok(Some(row)) if row.destroyed_at.is_some() => "failed_key_destroyed",
                Ok(Some(_)) => match decrypt_pii(pool, kdl, cfg, &req.user_id).await {
                    Ok(_) => "readable",
                    Err(_) => "failed_key_destroyed",
                },
                Err(_) => "failed_key_destroyed",
            };
            if pii_state == "readable" {
                failures.push("pii_decrypt".to_string());
            }
            canary.insert("pii_decrypt".to_string(), json!(pii_state));
            let canary_value = Value::Object(canary);
            if !failures.is_empty() {
                let subject_hash = open_engage_storage::erasure::merge_group_hash(
                    &req.related_user_ids,
                );
                if let Ok(mut tx) = pool.begin().await {
                    let _ = open_engage_storage::erasure::insert_erasure_evidence(
                        &mut tx,
                        req.request_id,
                        "canary_reads",
                        "verification_failed",
                        &subject_hash,
                        None,
                        &canary_value,
                    )
                    .await;
                    let _ = tx.commit().await;
                }
                tracing::error!(
                    request_id = %req.request_id,
                    failures = %failures.join(","),
                    "erasure verification scan failed"
                );
                return Err(SecurityError::Storage(format!(
                    "canary failed: {}",
                    failures.join(",")
                )));
            }
            let mut tx = pool.begin().await.map_err(SecurityError::from)?;
            store::set_canary_result(&mut tx, req.request_id, &canary_value)
                .await
                .map_err(SecurityError::from)?;
            tx.commit().await.map_err(SecurityError::from)?;
            Ok(json!({"canary_result": canary_value}))
        }
        "audit_bundle" => {
            let (full_req, steps) = store::get_request(pool, req.request_id)
                .await
                .map_err(SecurityError::from)?
                .ok_or_else(|| SecurityError::NotFound("erasure_request_not_found".to_string()))?;
            let mut durations = serde_json::Map::new();
            let mut rows_deleted = serde_json::Map::new();
            let mut key_id: Option<Value> = None;
            let mut key_secret_sha256: Option<Value> = None;
            let mut destination_jobs: Vec<Value> = Vec::new();
            let mut connector_removals: Vec<Value> = Vec::new();
            let mut connector_obligations_by_capability: Option<Value> = None;
            for s in &steps {
                if let (Some(start), Some(end)) = (s.started_at, s.completed_at) {
                    durations.insert(s.step_name.clone(), json!((end - start).num_milliseconds()));
                }
                if let Value::Object(m) = &s.result {
                    for (k, v) in m {
                        if matches!(
                            k.as_str(),
                            "identifiers"
                                | "consents"
                                | "events"
                                | "segment_membership"
                                | "journey_runs"
                                | "send_ledger"
                                | "provider_events"
                                | "projection_buckets"
                        ) {
                            rows_deleted.insert(k.clone(), v.clone());
                        }
                    }
                    if s.step_name == "destroy_dek" {
                        if let Some(arr) = m.get("destroyed").and_then(Value::as_array) {
                            if let Some(first) = arr.first() {
                                key_id = first.get("key_id").cloned();
                                key_secret_sha256 = first.get("key_secret_sha256").cloned();
                            }
                        }
                    }
                    if s.step_name == "destination_delete" {
                        if let Some(arr) = m.get("destination_jobs").and_then(Value::as_array) {
                            destination_jobs = arr.clone();
                        }
                    }
                    if s.step_name == "block_sends" {
                        if let Some(arr) = m.get("connector_removals").and_then(Value::as_array) {
                            connector_removals = arr.clone();
                        }
                        connector_obligations_by_capability =
                            m.get("connector_obligations_by_capability").cloned();
                    }
                }
            }
            let mut remote_capabilities = serde_json::Map::new();
            for removal in &connector_removals {
                if let Some(provider) = removal
                    .get("provider")
                    .and_then(Value::as_str)
                    .or_else(|| {
                        removal
                            .get("capability")
                            .and_then(Value::as_str)
                    })
                {
                    let caps = crate::integration::provider_capabilities(provider);
                    remote_capabilities.insert(
                        provider.to_string(),
                        json!({
                            "remote_deletion": format!("{:?}", caps.remote_deletion),
                            "idempotency_keys": format!("{:?}", caps.idempotency_keys),
                            "receipts": format!("{:?}", caps.receipts),
                        }),
                    );
                }
            }
            let bundle = json!({
                "remote_capabilities": Value::Object(remote_capabilities),
                "completion_boundary": "application-visible data within configured retention/verification window; backups follow backup retention policy",
                "request_id": full_req.request_id.to_string(),
                "user_id": full_req.user_id,
                "related_user_ids": full_req.related_user_ids,
                "requested_at": full_req.requested_at,
                "key_destroyed_at": full_req.key_destroyed_at,
                "key_id": key_id,
                "key_secret_sha256": key_secret_sha256,
                "step_durations_ms": Value::Object(durations),
                "rows_deleted": Value::Object(rows_deleted),
                "canary_result": full_req.canary_result,
                "destination_jobs": destination_jobs,
                "connector_removals": connector_removals,
                "connector_obligations_by_capability": connector_obligations_by_capability,
            });
            let mut tx = pool.begin().await.map_err(SecurityError::from)?;
            store::append_audit(
                &mut tx,
                &store::NewAudit {
                    event_type: "profile.erased".to_string(),
                    actor_type: "system".to_string(),
                    actor_id: None,
                    subject_type: Some("profile".to_string()),
                    subject_id: Some(req.user_id.clone()),
                    payload: json!({
                        "request_id": req.request_id.to_string(),
                        "user_id": req.user_id,
                        "key_id": bundle["key_id"].clone(),
                    }),
                },
            )
            .await
            .map_err(SecurityError::from)?;
            open_engage_storage::erasure::complete_tombstones(
                &mut tx,
                &req.related_user_ids,
            )
            .await?;
            let subject_hash =
                open_engage_storage::erasure::merge_group_hash(&req.related_user_ids);
            open_engage_storage::erasure::insert_erasure_evidence(
                &mut tx,
                req.request_id,
                "audit_bundle",
                "completion_bundle",
                &subject_hash,
                None,
                &bundle,
            )
            .await?;
            store::complete_request(&mut tx, req.request_id, &bundle)
                .await
                .map_err(SecurityError::from)?;
            tx.commit().await.map_err(SecurityError::from)?;
            Ok(json!({"audit_bundle_recorded": true}))
        }
        other => Err(SecurityError::InvalidInput(format!("unknown step {other}"))),
    }
}

pub(super) fn cfg_export_dir(cfg: &Config) -> String {
    cfg.export_dir.clone()
}

/// Single-step resumable saga interface: claims and executes the next pending
/// step for one request, returning the executed step name when present.
pub struct ErasureSaga;

impl ErasureSaga {
    pub async fn step(
        pool: &PgPool,
        kdl: &PgPool,
        cfg: &Config,
        req_id: uuid::Uuid,
    ) -> Result<Option<String>> {
        let Some(claim) = store::claim_next_step_for_request(pool, req_id)
            .await
            .map_err(SecurityError::from)?
        else {
            return Ok(None);
        };
        run_one_step(pool, kdl, cfg, &claim).await?;
        Ok(Some(claim.step_name))
    }
}

/// Execute one previously claimed saga step and record completion/failure
/// only if the claim is still fenced by its attempt number.
pub(super) async fn run_one_step(
    pool: &PgPool,
    kdl: &PgPool,
    cfg: &Config,
    claim: &store::ClaimedStep,
) -> Result<()> {
    let (req, _steps) = store::get_request(pool, claim.request_id)
        .await
        .map_err(SecurityError::from)?
        .ok_or_else(|| SecurityError::NotFound("erasure_request_not_found".to_string()))?;
    match execute_step(pool, kdl, cfg, &req, &claim.step_name).await {
        Ok(result) => {
            let mut tx = pool.begin().await.map_err(SecurityError::from)?;
            let completed = store::complete_step_claimed(&mut tx, claim, &result)
                .await
                .map_err(SecurityError::from)?;
            tx.commit().await.map_err(SecurityError::from)?;
            if !completed {
                tracing::warn!(
                    request_id = %claim.request_id,
                    step = %claim.step_name,
                    attempt = claim.attempt,
                    "erasure step completion lost its claim"
                );
            }
            Ok(())
        }
        Err(e) => {
            let msg = e.to_string();
            let mut tx = pool.begin().await.map_err(SecurityError::from)?;
            let failed = store::fail_step_claimed(&mut tx, claim, &msg)
                .await
                .map_err(SecurityError::from)?;
            tx.commit().await.map_err(SecurityError::from)?;
            if !failed {
                tracing::warn!(
                    request_id = %claim.request_id,
                    step = %claim.step_name,
                    attempt = claim.attempt,
                    "erasure step failure lost its claim"
                );
            }
            Err(e)
        }
    }
}

/// Execute a durable-claimed saga step; settlement is fenced through the
/// durable task lease.
pub(super) async fn run_one_step_durable(
    pool: &PgPool,
    kdl: &PgPool,
    cfg: &Config,
    request_id: uuid::Uuid,
    step_name: &str,
    adapter: &open_engage_storage::queue_adapters::PrivacyQueueAdapter,
    lease: &open_engage_storage::durable::Lease,
) -> Result<()> {
    let (req, _steps) = store::get_request(pool, request_id)
        .await
        .map_err(SecurityError::from)?
        .ok_or_else(|| SecurityError::NotFound("erasure_request_not_found".to_string()))?;
    match execute_step(pool, kdl, cfg, &req, step_name).await {
        Ok(result) => {
            adapter
                .complete_step(pool, lease, request_id, step_name, &result)
                .await
                .map_err(SecurityError::from)?;
            Ok(())
        }
        Err(e) => {
            let msg = e.to_string();
            if let Err(error) = adapter
                .fail_step(pool, lease, request_id, step_name, &msg)
                .await
            {
                tracing::warn!(%error, "erasure durable step failure settlement failed");
            }
            Err(e)
        }
    }
}
