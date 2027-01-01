//! Connector delivery tick: recover expired connector job+delivery pairs,
//! claim up to 20 `connector.deliver` jobs (short claim transaction each),
//! process them outside any transaction, and never let one bad job abort the
//! tick or wedge a job in `processing`.
//!
//! Recovery is conservative: a delivery whose provider attempt may already
//! have started is never blindly resubmitted; it is marked dead with
//! `ambiguous_provider_outcome` for operator review. Snapshot expansion has
//! no provider side effect and is safe to requeue.

use chrono::Utc;
use open_engage_contracts::Config;
use serde_json::{json, Value};
use sqlx::PgPool;
use uuid::Uuid;

use open_engage_storage::delivery as store;
use store::{ConnectorDeliveryRecord, DeliveryFinish, JobRecord};

use super::http_client;
use super::runtime;

const MAX_JOBS_PER_TICK: usize = 20;
const JOB_LEASE_SECONDS: i64 = 900;
const DELIVERY_LEASE_SECONDS: i64 = 900;
const ERROR_RESCHEDULE_SECONDS: i64 = 30;

async fn complete_only(
    pool: &PgPool,
    job: &JobRecord,
    job_lease: Uuid,
    result: &Value,
) -> crate::Result<()> {
    let mut tx = pool.begin().await?;
    store::complete_job(&mut tx, job.job_id, job_lease, result).await?;
    tx.commit().await?;
    Ok(())
}

/// Safety net after an unexpected processing error.
/// - Snapshot expansion is transactional and makes no provider calls: safe to
///   requeue under the lease until attempts are exhausted.
/// - Any other delivery may already have made a provider call; never retry
///   blindly. Mark it terminal dead with `ambiguous_provider_outcome`.
async fn handle_processing_error(
    pool: &PgPool,
    job: &JobRecord,
    job_lease: Uuid,
    delivery: &ConnectorDeliveryRecord,
) {
    let delivery_lease = delivery.lease_id.unwrap_or_else(Uuid::now_v7);
    let due_at = Utc::now() + chrono::Duration::seconds(ERROR_RESCHEDULE_SECONDS);
    let Ok(mut tx) = pool.begin().await else {
        return;
    };
    if delivery.kind == "audience_snapshot" {
        if delivery.attempts >= delivery.max_attempts.max(1) {
            let n = delivery.item_count.max(1);
            let finish = DeliveryFinish {
                status: "dead".to_string(),
                last_status_code: None,
                last_error: Some("worker_error_max_attempts".to_string()),
                provider_ref: None,
                item_count: n,
                success_count: 0,
                failed_count: n,
                failure_summary: json!([{
                    "reason": "worker_error_max_attempts",
                    "count": n,
                    "retriable": false
                }]),
                request_preview: runtime::sanitize_preview(&delivery.request_preview),
                response_preview: json!({}),
            };
            let _ = store::finish_delivery_fenced(
                &mut tx,
                delivery.delivery_id,
                delivery_lease,
                &finish,
            )
            .await;
            let _ = store::set_flow_last_run(
                &mut tx,
                delivery.flow_id,
                Some("worker_error_max_attempts"),
            )
            .await;
            let result = json!({"status": "dead", "delivery_id": delivery.delivery_id.to_string()});
            let _ = store::complete_job(&mut tx, job.job_id, job_lease, &result).await;
        } else {
            let _ = store::reschedule_job(
                &mut tx,
                job.job_id,
                job_lease,
                due_at,
                "engine error - requeued snapshot expansion",
            )
            .await;
            let _ = store::reschedule_delivery_fenced(
                &mut tx,
                delivery.delivery_id,
                delivery_lease,
                due_at,
                None,
                "engine error - requeued snapshot expansion",
                &json!({}),
            )
            .await;
        }
        let _ = tx.commit().await;
        return;
    }
    let n = delivery.item_count.max(1);
    let finish = DeliveryFinish {
        status: "dead".to_string(),
        last_status_code: None,
        last_error: Some(store::AMBIGUOUS_FAILURE_REASON.to_string()),
        provider_ref: None,
        item_count: n,
        success_count: 0,
        failed_count: n,
        failure_summary: json!([{
            "reason": store::AMBIGUOUS_FAILURE_REASON,
            "count": n,
            "retriable": false
        }]),
        request_preview: runtime::sanitize_preview(&delivery.request_preview),
        response_preview: json!({"error": "worker_error", "ambiguous": true}),
    };
    let updated =
        store::finish_delivery_fenced(&mut tx, delivery.delivery_id, delivery_lease, &finish)
            .await
            .unwrap_or(false);
    if updated {
        let _ = store::set_flow_last_run(
            &mut tx,
            delivery.flow_id,
            Some(store::AMBIGUOUS_FAILURE_REASON),
        )
        .await;
    }
    let result = json!({
        "status": "dead",
        "delivery_id": delivery.delivery_id.to_string(),
        "error": store::AMBIGUOUS_FAILURE_REASON
    });
    let _ = store::complete_job(&mut tx, job.job_id, job_lease, &result).await;
    let _ = tx.commit().await;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectorRuntime {
    Legacy,
    Durable,
}

pub async fn tick(pool: &PgPool, cfg: &Config) -> crate::Result<()> {
    tick_with_mode(pool, cfg, ConnectorRuntime::Legacy).await
}

pub async fn tick_with_batch(
    pool: &PgPool,
    cfg: &Config,
    max_jobs: usize,
) -> crate::Result<()> {
    tick_with_mode_batch(pool, cfg, ConnectorRuntime::Legacy, max_jobs).await
}

pub async fn tick_with_mode(
    pool: &PgPool,
    cfg: &Config,
    runtime: ConnectorRuntime,
) -> crate::Result<()> {
    tick_with_mode_batch(pool, cfg, runtime, MAX_JOBS_PER_TICK).await
}

pub async fn tick_with_mode_batch(
    pool: &PgPool,
    cfg: &Config,
    runtime: ConnectorRuntime,
    max_jobs: usize,
) -> crate::Result<()> {
    if super::connector_ledger_enabled() {
        return super::ledger_adapter::tick_with_ledger(pool, cfg, max_jobs).await;
    }
    match runtime {
        ConnectorRuntime::Legacy => tick_legacy(pool, cfg, max_jobs).await,
        ConnectorRuntime::Durable => tick_durable(pool, cfg, max_jobs).await,
    }
}

async fn tick_legacy(pool: &PgPool, cfg: &Config, max_jobs: usize) -> crate::Result<()> {
    store::recover_connector_work(pool).await?;
    let client = http_client();

    for _ in 0..max_jobs {
        let job_lease = Uuid::now_v7();
        let claimed_job = {
            let mut tx = pool.begin().await?;
            let until = Utc::now() + chrono::Duration::seconds(JOB_LEASE_SECONDS);
            let jobs = store::claim_jobs(
                &mut tx,
                &["connector.deliver"],
                job_lease,
                until,
                "connector-worker",
                1,
            )
            .await?;
            tx.commit().await?;
            jobs.into_iter().next()
        };
        let Some(job) = claimed_job else {
            break;
        };
        process_claimed_job(pool, cfg, &job, job_lease, client).await?;
    }
    Ok(())
}

async fn tick_durable(
    pool: &PgPool,
    cfg: &Config,
    max_jobs: usize,
) -> crate::Result<()> {
    let adapter = open_engage_storage::queue_adapters::ConnectorQueueAdapter::new(
        open_engage_storage::queue_adapters::ConnectorQueueAdapter::default_config(),
    )?;
    adapter.bridge_legacy_rows(pool).await?;
    adapter.reclaim_expired(pool).await?;
    let client = http_client();

    for _ in 0..max_jobs {
        let Some(claimed) = adapter.claim_job(pool).await? else {
            break;
        };
        process_claimed_job(pool, cfg, &claimed.job, claimed.lease_id, client).await?;
    }
    Ok(())
}

async fn process_claimed_job(
    pool: &PgPool,
    cfg: &Config,
    job: &JobRecord,
    job_lease: Uuid,
    client: &reqwest::Client,
) -> crate::Result<()> {
    let delivery_id = job
        .payload
        .get("delivery_id")
        .and_then(Value::as_str)
        .and_then(|s| Uuid::parse_str(s).ok());
    let Some(delivery_id) = delivery_id else {
        complete_only(pool, job, job_lease, &json!({"error": "bad_delivery_id"})).await?;
        return Ok(());
    };

    let claimed_delivery = {
        let mut tx = pool.begin().await?;
        let delivery_lease = Uuid::now_v7();
        let until = Utc::now() + chrono::Duration::seconds(DELIVERY_LEASE_SECONDS);
        let delivery = store::claim_delivery(&mut tx, delivery_id, delivery_lease, until).await?;
        tx.commit().await?;
        delivery
    };
    let Some(delivery) = claimed_delivery else {
        let result = json!({"status": "skipped", "delivery_id": delivery_id.to_string()});
        complete_only(pool, job, job_lease, &result).await?;
        return Ok(());
    };

    if let Err(error) =
        runtime::process_delivery(pool, cfg, job, job_lease, &delivery, client).await
    {
        tracing::warn!(
            job_id = %job.job_id,
            delivery_id = %delivery_id,
            provider = %delivery.provider,
            error = %error,
            "connector delivery processing error"
        );
        handle_processing_error(pool, job, job_lease, &delivery).await;
    }
    Ok(())
}
