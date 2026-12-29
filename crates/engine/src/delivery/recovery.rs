use chrono::Utc;
use open_engage_contracts::Config;
use sqlx::PgPool;
use uuid::Uuid;

use open_engage_storage::delivery as store;

use crate::{EngineError, Result};

use super::*;

use super::adapters::{SesChannelAdapter, TwilioChannelAdapter};
use super::dispatch::process_send_job;
use super::webhooks::process_webhook_job;
// ---------------------------------------------------------------------------
// Tick + reconciler
// ---------------------------------------------------------------------------

/// Process-wide provider adapters. Built once so the HTTP clients (and
/// their connection pools) are reused across ticks and sends instead of
/// being reconstructed every second.
fn default_adapters() -> (&'static SesChannelAdapter, &'static TwilioChannelAdapter) {
    static EMAIL: std::sync::OnceLock<SesChannelAdapter> = std::sync::OnceLock::new();
    static SMS: std::sync::OnceLock<TwilioChannelAdapter> = std::sync::OnceLock::new();
    (
        EMAIL.get_or_init(SesChannelAdapter::from_env),
        SMS.get_or_init(TwilioChannelAdapter::from_env),
    )
}

/// Max jobs claimed per tick (one short claim transaction each).
const TICK_MAX_JOBS: usize = 20;
/// Lease for a claimed delivery job before the reconciler may reclaim it.
const JOB_LEASE_SECONDS: i64 = 300;

pub async fn tick(pool: &PgPool, cfg: &Config) -> Result<()> {
    let (email, sms) = default_adapters();
    tick_with_adapters(pool, cfg, email, sms).await
}

pub async fn tick_with_adapters(
    pool: &PgPool,
    cfg: &Config,
    email_adapter: &dyn ChannelAdapter,
    sms_adapter: &dyn ChannelAdapter,
) -> Result<()> {
    // Reconciler: stale `sending` rows with no scheduled job retry.
    store::reconcile_stale_sending(pool).await?;
    store::recover_webhooks(pool).await?;
    for _ in 0..TICK_MAX_JOBS {
        // Claim one job per short transaction (provider calls happen
        // outside any transaction).
        let job_lease = Uuid::now_v7();
        let claimed = {
            let mut tx = pool.begin().await.map_err(EngineError::from)?;
            let until = Utc::now() + chrono::Duration::seconds(JOB_LEASE_SECONDS);
            let jobs = store::claim_jobs(
                &mut tx,
                &["delivery.send", "delivery.webhook"],
                job_lease,
                until,
                "delivery-worker",
                1,
            )
            .await?;
            tx.commit().await.map_err(EngineError::from)?;
            jobs.into_iter().next()
        };
        let Some(job) = claimed else {
            break;
        };
        let result = if job.kind == "delivery.send" {
            process_send_job(pool, cfg, &job, job_lease, email_adapter, sms_adapter).await
        } else {
            process_webhook_job(pool, cfg, &job, job_lease).await
        };
        if let Err(error) = result {
            tracing::warn!(job_id=%job.job_id,kind=%job.kind,%error,"delivery job failed");
            return Err(error);
        }
    }
    Ok(())
}
