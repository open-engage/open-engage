use sqlx::PgPool;

use open_engage_contracts::Config;
use open_engage_storage::security as store;

use super::*;

// ---------------------------------------------------------------------------
// Worker tick: one erasure step + one DSAR export + one due retention job.
// ---------------------------------------------------------------------------

pub async fn kdl_pool(pool: &PgPool, cfg: &Config) -> Result<PgPool> {
    resolve_kdl_pool(pool, cfg).await
}

/// KDL pool for this process. A separate `kdl_dsn` is connected once and
/// reused (ticks run every second; opening a pool per tick would churn
/// connections). A changed DSN reconnects.
async fn resolve_kdl_pool(pool: &PgPool, cfg: &Config) -> Result<PgPool> {
    let Some(dsn) = cfg.kdl_dsn.as_deref().filter(|d| !d.is_empty()) else {
        return Ok(pool.clone());
    };
    static KDL_POOL: std::sync::OnceLock<tokio::sync::Mutex<Option<(String, PgPool)>>> =
        std::sync::OnceLock::new();
    let mut guard = KDL_POOL
        .get_or_init(|| tokio::sync::Mutex::new(None))
        .lock()
        .await;
    if let Some((cached_dsn, cached)) = guard.as_ref() {
        if cached_dsn == dsn {
            return Ok(cached.clone());
        }
    }
    let opened = open_engage_storage::connect(dsn)
        .await
        .map_err(SecurityError::from)?;
    *guard = Some((dsn.to_string(), opened.clone()));
    Ok(opened)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrivacyRuntime {
    Legacy,
    Durable,
}

pub async fn tick(pool: &PgPool, cfg: &Config) -> Result<TickReport> {
    tick_with_mode(pool, cfg, PrivacyRuntime::Legacy).await
}

pub async fn tick_with_mode(
    pool: &PgPool,
    cfg: &Config,
    runtime: PrivacyRuntime,
) -> Result<TickReport> {
    let kdl = resolve_kdl_pool(pool, cfg)
        .await
        .map_err(|_| SecurityError::KdlUnavailable)?;
    ensure_kdl(&kdl)
        .await
        .map_err(|_| SecurityError::KdlUnavailable)?;
    let mut report = TickReport {
        erasure_step: None,
        dsar_export_processed: false,
        retention_ran: false,
    };
    match runtime {
        PrivacyRuntime::Legacy => {
            if let Some(claim) = store::claim_next_step(pool)
                .await
                .map_err(SecurityError::from)?
            {
                // Step failures are recorded on the request/step (04 §5.2); tick
                // still reports progress rather than failing the whole loop.
                let _ = run_one_step(pool, &kdl, cfg, &claim).await;
                report.erasure_step = Some(claim.step_name);
            }
        }
        PrivacyRuntime::Durable => {
            let adapter =
                open_engage_storage::queue_adapters::PrivacyQueueAdapter::new(
                    open_engage_storage::queue_adapters::PrivacyQueueAdapter::default_config(),
                )?;
            adapter.bridge_legacy_rows(pool).await?;
            adapter.reclaim_expired(pool).await?;
            if let Some(claimed) = adapter.claim_step(pool).await? {
                let _ = run_one_step_durable(
                    pool,
                    &kdl,
                    cfg,
                    claimed.request_id,
                    &claimed.step_name,
                    &adapter,
                    &claimed.task.lease,
                )
                .await;
                report.erasure_step = Some(claimed.step_name);
            }
        }
    }
    if let Some(job) = store::claim_next_export(pool)
        .await
        .map_err(SecurityError::from)?
    {
        let _ = generate_dsar_export(pool, &kdl, cfg, &job).await;
        report.dsar_export_processed = true;
    }
    if let Some(job) = store::claim_retention_job(pool)
        .await
        .map_err(SecurityError::from)?
    {
        if let Ok(result) = retention_purge(pool, cfg, "system:retention", false).await {
            let completed = store::complete_job(pool, job.job_id, job.lease_id, &result)
                .await
                .map_err(SecurityError::from)?;
            if completed {
                report.retention_ran = true;
            } else {
                tracing::warn!(job_id = %job.job_id, "retention job lost its lease");
            }
        }
    }
    Ok(report)
}
