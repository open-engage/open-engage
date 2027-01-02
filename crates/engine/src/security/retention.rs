use chrono::Utc;
use serde_json::{json, Map, Value};
use sqlx::PgPool;

use open_engage_contracts::Config;
use open_engage_storage::retention::{DataClass, LifecycleJob, LifecycleOutcome, LifecycleReport};

use super::SecurityError;

/// Run one bounded, policy-driven retention pass requested by an authorized
/// operator. The durable lifecycle owns legal holds, policy checks, retries,
/// audit records and deletion fencing for every data class.
pub async fn retention_purge(
    pool: &PgPool,
    cfg: &Config,
    caller: &str,
    dry_run: bool,
    preview_run_id: Option<uuid::Uuid>,
) -> Result<Value, SecurityError> {
    let mut config =
        crate::maintenance::retention_config().map_err(SecurityError::RetentionConfig)?;
    // This endpoint is an explicit operator request; the feature flag controls
    // scheduled worker passes. Per-class policies and safety guards still apply.
    config.enabled = true;
    config.dry_run = dry_run;
    config.actor = caller.to_string();
    config.export_dir.clone_from(&cfg.export_dir);
    config.max_jobs_per_run = config.max_jobs_per_run.max(DataClass::ALL.len() as u32);

    let lifecycle = LifecycleJob::new(pool.clone(), config)?;
    let report = if dry_run {
        lifecycle.run_once(Utc::now()).await?
    } else {
        let preview_run_id = preview_run_id.ok_or_else(|| {
            SecurityError::Retention(open_engage_storage::retention::RetentionError::Conflict {
                code: "retention.preview_required",
            })
        })?;
        lifecycle
            .run_once_after_preview(Utc::now(), preview_run_id)
            .await?
    };

    Ok(lifecycle_report_json(&report, dry_run))
}

fn lifecycle_report_json(report: &LifecycleReport, dry_run: bool) -> Value {
    let reported_classes: std::collections::HashSet<DataClass> =
        report.jobs.iter().map(|job| job.data_class).collect();
    let preview_complete = dry_run
        && report.failed_jobs == 0
        && report.deferred_jobs == 0
        && DataClass::ALL
            .iter()
            .all(|data_class| reported_classes.contains(data_class));
    let jobs: Vec<Value> = report
        .jobs
        .iter()
        .map(|job| {
            let mut details = Map::new();
            match &job.outcome {
                LifecycleOutcome::DryRun { candidates, bytes } => {
                    details.insert("state".to_string(), json!("dry_run"));
                    details.insert("rows".to_string(), json!(candidates));
                    details.insert("bytes".to_string(), json!(bytes));
                }
                LifecycleOutcome::Completed => {
                    details.insert("state".to_string(), json!("completed"));
                    details.insert("deleted_rows".to_string(), json!(job.deleted_rows));
                    details.insert("bytes_reclaimed".to_string(), json!(job.bytes_reclaimed));
                }
                LifecycleOutcome::Blocked { reason } => {
                    details.insert("state".to_string(), json!("blocked"));
                    details.insert("reason".to_string(), json!(reason));
                }
                LifecycleOutcome::Deferred => {
                    details.insert("state".to_string(), json!("deferred"));
                    details.insert("deleted_rows".to_string(), json!(job.deleted_rows));
                    details.insert("bytes_reclaimed".to_string(), json!(job.bytes_reclaimed));
                }
                LifecycleOutcome::Failed { code } => {
                    details.insert("state".to_string(), json!("failed"));
                    details.insert("code".to_string(), json!(code));
                }
            }
            details.insert("job_id".to_string(), json!(job.job_id));
            details.insert("data_class".to_string(), json!(job.data_class.as_str()));
            details.insert("window_start".to_string(), json!(job.window_start));
            details.insert("window_end".to_string(), json!(job.window_end));
            details.insert("duration_ms".to_string(), json!(job.duration_ms));
            Value::Object(details)
        })
        .collect();

    json!({
        "run_id": report.run_id.map(|id| id.to_string()),
        "at": Utc::now(),
        "dry_run": dry_run,
        "preview_complete": preview_complete,
        "retention_days": "per data-class policy",
        "jobs": jobs,
        "summary": {
            "jobs": report.jobs.len(),
            "completed": report.completed_jobs,
            "dry_run": report.dry_run_jobs,
            "blocked": report.blocked_jobs,
            "failed": report.failed_jobs,
            "deferred": report.deferred_jobs,
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;
    use open_engage_storage::retention::LifecycleJobReport;

    #[test]
    fn retention_report_keeps_multiple_windows_for_one_data_class() -> Result<(), &'static str> {
        let first_id = uuid::Uuid::now_v7();
        let second_id = uuid::Uuid::now_v7();
        let first_window = Utc::now() - Duration::days(1);
        let report = LifecycleReport {
            run_id: Some(uuid::Uuid::now_v7()),
            dry_run: true,
            jobs: vec![
                LifecycleJobReport {
                    job_id: first_id,
                    data_class: DataClass::RawEvents,
                    window_start: first_window,
                    window_end: first_window + Duration::hours(1),
                    dry_run: true,
                    outcome: LifecycleOutcome::Blocked {
                        reason: "legal_hold".to_string(),
                    },
                    deleted_rows: 0,
                    bytes_reclaimed: 0,
                    duration_ms: 3,
                },
                LifecycleJobReport {
                    job_id: second_id,
                    data_class: DataClass::RawEvents,
                    window_start: first_window + Duration::hours(1),
                    window_end: first_window + Duration::hours(2),
                    dry_run: true,
                    outcome: LifecycleOutcome::DryRun {
                        candidates: 7,
                        bytes: 128,
                    },
                    deleted_rows: 0,
                    bytes_reclaimed: 0,
                    duration_ms: 5,
                },
            ],
            blocked_jobs: 1,
            dry_run_jobs: 1,
            ..Default::default()
        };

        let response = lifecycle_report_json(&report, true);
        let jobs = response["jobs"].as_array().ok_or("jobs array")?;
        assert_eq!(jobs.len(), 2);
        assert_eq!(jobs[0]["job_id"], first_id.to_string());
        assert_eq!(jobs[0]["state"], "blocked");
        assert_eq!(jobs[1]["job_id"], second_id.to_string());
        assert_eq!(jobs[1]["state"], "dry_run");
        assert_ne!(jobs[0]["window_start"], jobs[1]["window_start"]);
        assert_eq!(response["summary"]["blocked"], 1);
        assert_eq!(response["summary"]["dry_run"], 1);
        Ok(())
    }

    #[test]
    fn deferred_retention_job_preserves_committed_deletion_counts() {
        let job_id = uuid::Uuid::now_v7();
        let window_start = Utc::now() - Duration::days(2);
        let report = LifecycleReport {
            run_id: Some(uuid::Uuid::now_v7()),
            dry_run: false,
            jobs: vec![LifecycleJobReport {
                job_id,
                data_class: DataClass::RawEvents,
                window_start,
                window_end: window_start + Duration::hours(1),
                dry_run: false,
                outcome: LifecycleOutcome::Deferred,
                deleted_rows: 12,
                bytes_reclaimed: 2048,
                duration_ms: 25,
            }],
            deferred_jobs: 1,
            ..Default::default()
        };

        let response = lifecycle_report_json(&report, false);
        assert_eq!(response["jobs"][0]["state"], "deferred");
        assert_eq!(response["jobs"][0]["deleted_rows"], 12);
        assert_eq!(response["jobs"][0]["bytes_reclaimed"], 2048);
        assert!(response.get("executed").is_none());
    }
}
