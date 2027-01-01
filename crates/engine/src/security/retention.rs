use chrono::{Duration, Utc};
use serde_json::{json, Value};
use sqlx::PgPool;

use open_engage_contracts::Config;
use open_engage_storage::maintenance as partitions;
use open_engage_storage::security as store;

use super::erasure::actor_type_of;
use super::*;

// ---------------------------------------------------------------------------
// Retention purge (04 §5.7, §10.1)
// ---------------------------------------------------------------------------

pub fn retention_days() -> Result<i64> {
    let raw = match std::env::var("OPENENGAGE_RAW_RETENTION_DAYS") {
        Ok(v) if !v.is_empty() => v,
        _ => return Ok(30),
    };
    let days: i64 = raw.trim().parse().map_err(|_| {
        SecurityError::InvalidInput("OPENENGAGE_RAW_RETENTION_DAYS invalid".to_string())
    })?;
    if !(7..=90).contains(&days) {
        return Err(SecurityError::InvalidInput(
            "OPENENGAGE_RAW_RETENTION_DAYS must be 7..=90".to_string(),
        ));
    }
    Ok(days)
}

fn retention_days_json(events_days: i64) -> Value {
    json!({
        "events": events_days,
        "ingest_dedupe": 1,
        "provider_events": 30,
        "journey_closed_runs": 90,
        "jobs_done": 7,
        "jobs_dead": 14,
        "send_ledger": 365,
        "audit_log": 365,
        "analytics_rollups": 180,
        "export_files": 7,
        "deletion_requests": 365,
    })
}

fn parse_partition_date(name: &str) -> Option<chrono::NaiveDate> {
    let digits = name.strip_prefix("events_p")?;
    if digits.len() != 8 || !digits.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    chrono::NaiveDate::parse_from_str(digits, "%Y%m%d").ok()
}

async fn retention_candidates(pool: &PgPool, events_days: i64) -> Result<Value> {
    let cutoff = Utc::now().date_naive() - Duration::days(events_days);
    let names = store::event_partition_names(pool)
        .await
        .map_err(SecurityError::from)?;
    let held = partitions::held_partition_names(pool)
        .await
        .map_err(SecurityError::from)?;
    let mut partitions: Vec<String> = Vec::new();
    let mut events_rows: i64 = 0;
    for name in &names {
        if let Some(date) = parse_partition_date(name) {
            if date < cutoff && !held.contains(name) {
                events_rows += store::count_partition_rows(pool, name)
                    .await
                    .map_err(SecurityError::from)?;
                partitions.push(name.clone());
            }
        }
    }
    let counts = store::retention_candidates(pool)
        .await
        .map_err(SecurityError::from)?;
    let export_files = store::expired_export_paths(pool)
        .await
        .map_err(SecurityError::from)?
        .len() as i64;
    Ok(json!({
        "events_partitions": partitions,
        "events_rows": events_rows,
        "ingest_dedupe_rows": counts.ingest_dedupe,
        "provider_events_rows": counts.provider_events,
        "journey_runs_rows": counts.journey_runs,
        "jobs_done_rows": counts.jobs_done,
        "jobs_dead_rows": counts.jobs_dead,
        "analytics_rollups_rows": counts.analytics_rollups,
        "projection_buckets_rows": counts.projection_buckets,
        "export_files": export_files,
    }))
}

/// Retention purge. dry_run=true (default) only counts; false executes
/// (drops event partitions, batched deletes, removes export files).
pub async fn retention_purge(
    pool: &PgPool,
    cfg: &Config,
    caller: &str,
    dry_run: bool,
) -> Result<Value> {
    let days = retention_days()?;
    let candidates = retention_candidates(pool, days).await?;
    let at = Utc::now();
    if dry_run {
        let mut tx = pool.begin().await.map_err(SecurityError::from)?;
        store::append_audit(
            &mut tx,
            &store::NewAudit {
                event_type: "privacy.retention.purge.dry_run".to_string(),
                actor_type: actor_type_of(caller),
                actor_id: Some(caller.to_string()),
                subject_type: Some("retention".to_string()),
                subject_id: None,
                payload: json!({"candidates": candidates.clone()}),
            },
        )
        .await
        .map_err(SecurityError::from)?;
        tx.commit().await.map_err(SecurityError::from)?;
        return Ok(json!({
            "dry_run": true,
            "at": at,
            "retention_days": retention_days_json(days),
            "candidates": candidates,
            "executed": false,
        }));
    }
    // Execute: drop expired partitions (one tx each), then batched deletes.
    if let Some(parts) = candidates
        .get("events_partitions")
        .and_then(Value::as_array)
    {
        for part in parts {
            if let Some(name) = part.as_str() {
                if parse_partition_date(name).is_some() {
                    let mut tx = pool.begin().await.map_err(SecurityError::from)?;
                    partitions::lock_partitions(&mut tx)
                        .await
                        .map_err(SecurityError::from)?;
                    if partitions::partition_held(&mut tx, name)
                        .await
                        .map_err(SecurityError::from)?
                    {
                        tracing::info!(partition = %name, "skipping held event partition in retention purge");
                        tx.rollback().await.map_err(SecurityError::from)?;
                        continue;
                    }
                    match store::drop_event_partition(&mut tx, name).await {
                        Ok(()) => tx.commit().await.map_err(SecurityError::from)?,
                        Err(open_engage_storage::StorageError::Conflict(_)) => {
                            tracing::info!(partition = %name, "skipping held event partition in retention purge");
                            tx.rollback().await.map_err(SecurityError::from)?;
                        }
                        Err(error) => return Err(SecurityError::from(error)),
                    }
                }
            }
        }
    }
    // Collect expired export files BEFORE the delete removes their rows
    // (otherwise the paths are gone and the files leak on disk).
    let expired = store::expired_export_paths(pool)
        .await
        .map_err(SecurityError::from)?;
    let deleted = {
        let mut tx = pool.begin().await.map_err(SecurityError::from)?;
        let d = store::retention_delete_all(&mut tx)
            .await
            .map_err(SecurityError::from)?;
        tx.commit().await.map_err(SecurityError::from)?;
        d
    };
    for (_id, path) in &expired {
        let full = format!(
            "{}/{}",
            cfg.export_dir.trim_end_matches('/'),
            path.trim_start_matches('/')
        );
        if let Err(e) = std::fs::remove_file(&full) {
            if e.kind() != std::io::ErrorKind::NotFound {
                tracing::warn!(error = %e, "failed to remove expired export file");
            }
        }
    }
    let deleted_json = json!({
        "ingest_dedupe_rows": deleted.ingest_dedupe,
        "provider_events_rows": deleted.provider_events,
        "journey_runs_rows": deleted.journey_runs,
        "jobs_done_rows": deleted.jobs_done,
        "jobs_dead_rows": deleted.jobs_dead,
        "analytics_rollups_rows": deleted.analytics_rollups,
        "projection_buckets_rows": deleted.projection_buckets,
        "send_ledger_rows": deleted.send_ledger,
        "audit_log_rows": deleted.audit_log,
        "export_jobs_rows": deleted.export_jobs,
        "deletion_requests_rows": deleted.deletion_requests,
    });
    let mut tx = pool.begin().await.map_err(SecurityError::from)?;
    store::append_audit(
        &mut tx,
        &store::NewAudit {
            event_type: "privacy.retention.purge.executed".to_string(),
            actor_type: actor_type_of(caller),
            actor_id: Some(caller.to_string()),
            subject_type: Some("retention".to_string()),
            subject_id: None,
            payload: json!({"candidates": candidates.clone(), "deleted": deleted_json.clone()}),
        },
    )
    .await
    .map_err(SecurityError::from)?;
    tx.commit().await.map_err(SecurityError::from)?;
    Ok(json!({
        "dry_run": false,
        "at": at,
        "retention_days": retention_days_json(days),
        "candidates": candidates,
        "deleted": deleted_json,
        "executed": true,
    }))
}
