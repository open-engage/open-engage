//! Worker loops (same binary, same process by default).
//! Each engine module exposes `tick(pool, cfg)`; this driver runs them
//! sequentially every second until shutdown. Ticks claim bounded batches
//! internally (lease-fenced), so a slow tick cannot starve shutdown:
//! shutdown is observed between ticks.

use std::sync::Arc;
use std::time::Duration;

use open_engage_contracts::Config;
use sqlx::PgPool;
use tokio::sync::watch;

/// Drive all engine ticks until `shutdown` flips to `true`.
pub async fn run_loops(pool: PgPool, cfg: Arc<Config>, mut shutdown: watch::Receiver<bool>) {
    let mut ticker = tokio::time::interval(Duration::from_secs(1));
    loop {
        tokio::select! {
            _ = ticker.tick() => {
                if *shutdown.borrow() { break; }
                tick_all(&pool, &cfg).await;
            }
            _ = shutdown.changed() => {
                if *shutdown.borrow() { break; }
            }
        }
    }
    tracing::info!("worker loops stopping (drain complete)");
}

async fn tick_all(pool: &PgPool, cfg: &Config) {
    if let Err(e) = open_engage_engine::segments::tick(pool, cfg).await {
        tracing::warn!(error = %e, "segments tick failed");
    }
    if let Err(e) = open_engage_engine::journeys::tick(pool, cfg).await {
        tracing::warn!(error = %e, "journeys tick failed");
    }
    if let Err(e) = open_engage_engine::delivery::tick(pool, cfg).await {
        tracing::warn!(error = %e, "delivery tick failed");
    }
    if let Err(e) = open_engage_engine::security::tick(pool, cfg).await {
        tracing::warn!(error = %e, "security tick failed");
    }
    if let Err(e) = open_engage_engine::import_engine::tick(pool, cfg).await {
        tracing::warn!(error = %e, "import tick failed");
    }
}
