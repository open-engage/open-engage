use chrono::Utc;
use open_engage_connectors::channels::ProviderRegistry;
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

/// Process-wide legacy adapters for the pre-routing provider dispatch path.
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
/// Lease for a claimed delivery job before the reconciler may reclaim it.
const JOB_LEASE_SECONDS: i64 = 300;
const JOB_KINDS: &[&str] = &[
    "delivery.send",
    "delivery.webhook",
    crate::channels::JOB_KIND_CHANNEL_REFRESH_TOKEN,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryRuntime {
    Legacy,
    Durable,
}

pub async fn tick(pool: &PgPool, cfg: &Config) -> Result<()> {
    tick_with_mode(pool, cfg, DeliveryRuntime::Legacy).await
}

pub async fn tick_with_batch(pool: &PgPool, cfg: &Config, max_jobs: usize) -> Result<()> {
    tick_with_mode_batch(pool, cfg, DeliveryRuntime::Legacy, max_jobs).await
}

pub async fn tick_with_mode(pool: &PgPool, cfg: &Config, runtime: DeliveryRuntime) -> Result<()> {
    tick_with_mode_batch(pool, cfg, runtime, TICK_MAX_JOBS).await
}

pub async fn tick_with_mode_batch(
    pool: &PgPool,
    cfg: &Config,
    runtime: DeliveryRuntime,
    max_jobs: usize,
) -> Result<()> {
    if crate::connectors::connector_ledger_enabled() {
        crate::connectors::tick_webhooks_with_ledger(pool, cfg, max_jobs).await?;
    }
    if super::delivery_ledger_enabled() {
        return super::tick_with_ledger(pool, cfg, max_jobs).await;
    }
    let registry = crate::channels::build_registry(pool).await?;
    let (email, sms) = default_adapters();
    match runtime {
        DeliveryRuntime::Legacy => {
            tick_inner(pool, cfg, &registry, email, sms, max_jobs).await
        }
        DeliveryRuntime::Durable => {
            tick_durable(pool, cfg, &registry, email, sms, max_jobs).await
        }
    }
}

pub async fn tick_with_adapters(
    pool: &PgPool,
    cfg: &Config,
    email_adapter: &dyn ChannelAdapter,
    sms_adapter: &dyn ChannelAdapter,
) -> Result<()> {
    let registry = crate::channels::build_registry(pool).await?;
    tick_inner(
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
    tick_inner(pool, cfg, registry, email, sms, TICK_MAX_JOBS).await
}

async fn tick_inner(
    pool: &PgPool,
    cfg: &Config,
    registry: &ProviderRegistry,
    email_adapter: &dyn ChannelAdapter,
    sms_adapter: &dyn ChannelAdapter,
    max_jobs: usize,
) -> Result<()> {
    // Reconciler: stale `sending` rows with no scheduled job retry.
    store::reconcile_stale_sending(pool).await?;
    store::recover_webhooks(pool).await?;
    if let Err(error) = crate::channels::refresh::enqueue_due_refreshes(pool, Utc::now()).await {
        tracing::warn!(%error, "token refresh enqueue failed");
    }
    for _ in 0..max_jobs {
        // Claim one job per short transaction (provider calls happen
        // outside any transaction).
        let job_lease = Uuid::now_v7();
        let claimed = {
            let mut tx = pool.begin().await.map_err(EngineError::from)?;
            let until = Utc::now() + chrono::Duration::seconds(JOB_LEASE_SECONDS);
            let jobs =
                store::claim_jobs(&mut tx, JOB_KINDS, job_lease, until, "delivery-worker", 1)
                    .await?;
            tx.commit().await.map_err(EngineError::from)?;
            jobs.into_iter().next()
        };
        let Some(job) = claimed else {
            break;
        };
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

async fn tick_durable(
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

/// INT-003: process one outbound webhook through the existing signed delivery
/// pipeline for the unified side-effect ledger adapter.
pub(crate) async fn process_webhook_for_ledger(
    pool: &PgPool,
    cfg: &Config,
    webhook_event_id: Uuid,
) -> Result<()> {
    let job = store::JobRecord {
        job_id: Uuid::now_v7(),
        kind: "delivery.webhook".to_string(),
        status: "processing".to_string(),
        payload: serde_json::json!({"webhook_event_id": webhook_event_id.to_string()}),
        dedupe_key: None,
        attempt: 1,
        max_attempts: 6,
        due_at: Utc::now(),
        last_error: None,
        created_at: Utc::now(),
        updated_at: Utc::now(),
    };
    process_webhook_job(pool, cfg, &job, Uuid::now_v7()).await
}
