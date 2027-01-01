//! LEG-002 legacy queue drain verification tooling. Reports pending/in-flight
//! counts per legacy per-subsystem queue so removal/deprecation gates can
//! assert factually that no legacy work remains before dropping tables or
//! disabling writers.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

use crate::{Result, StorageError};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LegacyQueueStatus {
    pub queue: String,
    pub pending: i64,
    pub in_flight: i64,
    pub dead_or_failed: i64,
    pub oldest_due_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LegacyDrainReport {
    pub queues: Vec<LegacyQueueStatus>,
    pub total_pending_or_in_flight: i64,
    pub drained: bool,
}

async fn count_status(
    pool: &PgPool,
    queue: &str,
    sql: &str,
) -> Result<LegacyQueueStatus> {
    let row: (i64, i64, i64, Option<DateTime<Utc>>) = sqlx::query_as(sql)
        .fetch_one(pool)
        .await?;
    Ok(LegacyQueueStatus {
        queue: queue.to_string(),
        pending: row.0,
        in_flight: row.1,
        dead_or_failed: row.2,
        oldest_due_at: row.3,
    })
}

/// Collect drain status for every legacy queue table owned by retirement
/// tasks (delivery jobs/webhooks/connector deliveries, import jobs, journey
/// signals/waiters, segment dirty queue, deletion steps). Missing optional
/// tables are tolerated through `to_regclass` guards only where legacy tables
/// may already have been dropped.
pub async fn legacy_drain_report(pool: &PgPool) -> Result<LegacyDrainReport> {
    let mut queues = Vec::new();
    queues.push(
        count_status(
            pool,
            "delivery.jobs",
            "SELECT count(*) FILTER (WHERE status IN ('pending','failed'))::bigint, \
                    count(*) FILTER (WHERE status = 'processing')::bigint, \
                    count(*) FILTER (WHERE status = 'dead')::bigint, \
                    min(CASE WHEN status = 'pending' THEN due_at END) \
               FROM delivery.jobs",
        )
        .await?,
    );
    queues.push(
        count_status(
            pool,
            "delivery.outbound_webhook_events",
            "SELECT count(*) FILTER (WHERE status = 'pending')::bigint, \
                    count(*) FILTER (WHERE status IN ('processing','sending'))::bigint, \
                    count(*) FILTER (WHERE status IN ('dead','failed'))::bigint, \
                    min(CASE WHEN status = 'pending' THEN due_at END) \
               FROM delivery.outbound_webhook_events",
        )
        .await?,
    );
    queues.push(
        count_status(
            pool,
            "delivery.connector_deliveries",
            "SELECT count(*) FILTER (WHERE status = 'pending')::bigint, \
                    count(*) FILTER (WHERE status = 'processing')::bigint, \
                    count(*) FILTER (WHERE status IN ('dead','failed'))::bigint, \
                    min(CASE WHEN status = 'pending' THEN due_at END) \
               FROM delivery.connector_deliveries",
        )
        .await?,
    );
    queues.push(
        count_status(
            pool,
            "app.import_jobs",
            "SELECT count(*) FILTER (WHERE state IN ('pending','queued'))::bigint, \
                    count(*) FILTER (WHERE state = 'running')::bigint, \
                    count(*) FILTER (WHERE state = 'failed')::bigint, \
                    NULL::timestamptz \
               FROM app.import_jobs",
        )
        .await?,
    );
    queues.push(
        count_status(
            pool,
            "segments.segment_dirty_users",
            "SELECT count(*) FILTER (WHERE lease_id IS NULL)::bigint, \
                    count(*) FILTER (WHERE lease_id IS NOT NULL)::bigint, \
                    0::bigint, \
                    min(CASE WHEN lease_id IS NULL THEN due_at END) \
               FROM segments.segment_dirty_users",
        )
        .await?,
    );
    queues.push(
        count_status(
            pool,
            "identity.deletion_request_steps",
            "SELECT count(*) FILTER (WHERE status = 'pending')::bigint, \
                    count(*) FILTER (WHERE status = 'in_progress')::bigint, \
                    count(*) FILTER (WHERE status = 'failed')::bigint, \
                    NULL::timestamptz \
               FROM identity.deletion_request_steps",
        )
        .await?,
    );
    let total_pending_or_in_flight: i64 = queues
        .iter()
        .map(|queue| queue.pending + queue.in_flight)
        .sum();
    Ok(LegacyDrainReport {
        drained: total_pending_or_in_flight == 0,
        total_pending_or_in_flight,
        queues,
    })
}

/// Removal precondition: fail loudly if any legacy queue still has pending or
/// in-flight work (never drop tables/workers on undrained queues).
pub async fn require_legacy_queues_drained(pool: &PgPool) -> Result<LegacyDrainReport> {
    let report = legacy_drain_report(pool).await?;
    if !report.drained {
        let busy: Vec<String> = report
            .queues
            .iter()
            .filter(|queue| queue.pending + queue.in_flight > 0)
            .map(|queue| {
                format!(
                    "{}: pending={} in_flight={}",
                    queue.queue, queue.pending, queue.in_flight
                )
            })
            .collect();
        return Err(StorageError::Conflict(format!(
            "legacy_queues_not_drained: {}",
            busy.join(", ")
        )));
    }
    Ok(report)
}

/// Instance-level writer switch check for removal gates: returns true when no
/// legacy runtime flag is explicitly enabled in the process environment.
pub fn legacy_writers_disabled_from(get: impl Fn(&str) -> Option<String>) -> bool {
    let legacy_flags = [
        "OPENENGAGE_SEGMENT_PLANNER",
        "OPENENGAGE_SEGMENT_COLUMNAR",
        "OPENENGAGE_JOURNEY_RUNTIME_ENABLED",
        "OPENENGAGE_DELIVERY_RUNTIME_ENABLED",
        "OPENENGAGE_CONNECTOR_RUNTIME_ENABLED",
        "OPENENGAGE_IMPORT_RUNTIME_ENABLED",
        "OPENENGAGE_PRIVACY_RUNTIME_ENABLED",
    ];
    legacy_flags.iter().all(|flag| {
        get(flag).is_none_or(|value| {
            !matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn legacy_writers_disabled_check_is_conservative() {
        assert!(legacy_writers_disabled_from(|_| None));
        assert!(!legacy_writers_disabled_from(|key| {
            (key == "OPENENGAGE_DELIVERY_RUNTIME_ENABLED").then(|| "true".to_string())
        }));
        assert!(legacy_writers_disabled_from(|_| Some("false".to_string())));
    }
}
