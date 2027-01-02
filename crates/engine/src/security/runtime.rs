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

pub async fn tick(pool: &PgPool, cfg: &Config) -> Result<TickReport> {
    let kdl = resolve_kdl_pool(pool, cfg)
        .await
        .map_err(|_| SecurityError::KdlUnavailable)?;
    ensure_kdl(&kdl)
        .await
        .map_err(|_| SecurityError::KdlUnavailable)?;
    let mut report = TickReport {
        erasure_step: None,
        dsar_export_processed: false,
    };
    let adapter = open_engage_storage::queue_adapters::PrivacyQueueAdapter::new(
        open_engage_storage::queue_adapters::PrivacyQueueAdapter::default_config(),
    )?;
    adapter.bridge_legacy_rows(pool).await?;
    adapter.reclaim_expired(pool).await?;
    if let Some(claimed) = adapter.claim_step(pool).await? {
        if let Err(error) = run_one_step_durable(
            pool,
            &kdl,
            cfg,
            claimed.request_id,
            &claimed.step_name,
            &adapter,
            &claimed.task.lease,
        )
        .await
        {
            tracing::error!(
                request_id = %claimed.request_id,
                step = %claimed.step_name,
                error_code = error.code(),
                "privacy erasure step failed"
            );
        }
        report.erasure_step = Some(claimed.step_name);
    }
    if let Some(job) = store::claim_next_export(pool)
        .await
        .map_err(SecurityError::from)?
    {
        if let Err(error) = generate_dsar_export(pool, &kdl, cfg, &job).await {
            tracing::error!(
                export_id = %job.export_id,
                error_code = error.code(),
                "privacy DSAR export failed"
            );
        }
        report.dsar_export_processed = true;
    }
    Ok(report)
}
