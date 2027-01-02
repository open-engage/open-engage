use chrono::Utc;
use open_engage_connectors::channels::ProviderRegistry;
use open_engage_contracts::Config;
use sqlx::PgPool;

use open_engage_storage::delivery as store;

use crate::Result;

use super::*;

use super::adapters::{SesChannelAdapter, TwilioChannelAdapter};
use super::dispatch::process_send_job;
use super::webhooks::process_webhook_job;
// ---------------------------------------------------------------------------
// Tick + reconciler
// ---------------------------------------------------------------------------

/// Process-wide default adapters for direct connection dispatch.
/// Built once so the HTTP clients (and their connection pools) are reused
/// across ticks and sends instead of being reconstructed every second.
pub(super) fn default_adapters() -> (&'static SesChannelAdapter, &'static TwilioChannelAdapter) {
    static EMAIL: std::sync::OnceLock<SesChannelAdapter> = std::sync::OnceLock::new();
    static SMS: std::sync::OnceLock<TwilioChannelAdapter> = std::sync::OnceLock::new();
    (
        EMAIL.get_or_init(SesChannelAdapter::from_env),
        SMS.get_or_init(TwilioChannelAdapter::from_env),
    )
}

/// Max jobs claimed per tick (one short claim transaction each).
const TICK_MAX_JOBS: usize = 20;
pub async fn tick(pool: &PgPool, cfg: &Config) -> Result<()> {
    tick_with_batch(pool, cfg, TICK_MAX_JOBS).await
}

pub async fn tick_with_batch(pool: &PgPool, cfg: &Config, max_jobs: usize) -> Result<()> {
    let registry = crate::channels::build_registry(pool).await?;
    let (email, sms) = default_adapters();
    tick_durable_run(pool, cfg, &registry, email, sms, max_jobs).await
}

pub async fn tick_with_adapters(
    pool: &PgPool,
    cfg: &Config,
    email_adapter: &dyn ChannelAdapter,
    sms_adapter: &dyn ChannelAdapter,
) -> Result<()> {
    let registry = crate::channels::build_registry(pool).await?;
    tick_durable_run(
        pool,
        cfg,
        &registry,
        email_adapter,
        sms_adapter,
        TICK_MAX_JOBS,
    )
    .await
}

/// Tick with a caller-supplied provider registry (tests/embedded runners).
/// Legacy email/sms adapters are still used for connections that have not
/// been routed through `delivery.channel_connections` yet.
pub async fn tick_with_registry(
    pool: &PgPool,
    cfg: &Config,
    registry: &ProviderRegistry,
) -> Result<()> {
    let (email, sms) = default_adapters();
    tick_durable_run(pool, cfg, registry, email, sms, TICK_MAX_JOBS).await
}

async fn tick_durable_run(
    pool: &PgPool,
    cfg: &Config,
    registry: &ProviderRegistry,
    email_adapter: &dyn ChannelAdapter,
    sms_adapter: &dyn ChannelAdapter,
    max_jobs: usize,
) -> Result<()> {
    let adapter = open_engage_storage::queue_adapters::DeliveryQueueAdapter::new(
        open_engage_storage::queue_adapters::DeliveryQueueAdapter::default_config(),
    )?;
    adapter.bridge_legacy_rows(pool).await?;
    // Reconciler: stale `sending` rows with no scheduled job retry.
    store::reconcile_stale_sending(pool).await?;
    store::recover_webhooks(pool).await?;
    adapter.reclaim_expired(pool).await?;
    if let Err(error) = crate::channels::refresh::enqueue_due_refreshes(pool, Utc::now()).await {
        tracing::warn!(%error, "token refresh enqueue failed");
    }
    for _ in 0..max_jobs {
        let Some(claimed) = adapter.claim_jobs(pool, 1).await?.into_iter().next() else {
            break;
        };
        let job = claimed.job;
        let job_lease = claimed.lease_id;
        let result = match job.kind.as_str() {
            "delivery.send" => {
                process_send_job(
                    pool,
                    cfg,
                    registry,
                    &job,
                    job_lease,
                    email_adapter,
                    sms_adapter,
                )
                .await
            }
            "delivery.webhook" => process_webhook_job(pool, cfg, &job, job_lease).await,
            crate::channels::JOB_KIND_CHANNEL_REFRESH_TOKEN => {
                crate::channels::refresh::process_refresh_job(pool, cfg, registry, &job, job_lease)
                    .await
            }
            _ => Ok(()),
        };
        if let Err(error) = result {
            tracing::warn!(job_id=%job.job_id,kind=%job.kind,%error,"delivery job failed");
            return Err(error);
        }
    }
    Ok(())
}
