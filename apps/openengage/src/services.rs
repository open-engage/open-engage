//! Shared services handle: the sqlx pool + validated config used by every
//! engine call. Initialized lazily from the environment on first use
//! (framework `run()` owns process lifecycle and CLI dispatch).
//!
//! Only a successful initialization is cached: if the database or config is
//! temporarily unavailable at startup, the next request retries instead of
//! the process staying permanently broken until restarted.

use std::sync::Arc;

use open_engage_contracts::Config;
use sqlx::PgPool;
use tokio::sync::{Mutex, OnceCell};

pub struct Services {
    pub pool: PgPool,
    pub config: Arc<Config>,
}

static SERVICES: OnceCell<Arc<Services>> = OnceCell::const_new();
static INIT_LOCK: Mutex<()> = Mutex::const_new(());

async fn build() -> Result<Arc<Services>, String> {
    let config = Config::from_env().map_err(|e| format!("invalid configuration: {e}"))?;
    let pool = open_engage_storage::connect(&config.database_url)
        .await
        .map_err(|e| format!("postgres unreachable: {e}"))?;
    Ok(Arc::new(Services {
        pool,
        config: Arc::new(config),
    }))
}

pub async fn services() -> laravel::Result<&'static Services> {
    if let Some(svc) = SERVICES.get() {
        return Ok(svc);
    }
    let _guard = INIT_LOCK.lock().await;
    if let Some(svc) = SERVICES.get() {
        return Ok(svc);
    }
    let built = build().await.map_err(laravel::Error::msg)?;
    let _ = SERVICES.set(built);
    SERVICES
        .get()
        .map(|svc| svc.as_ref())
        .ok_or_else(|| laravel::Error::msg("services unavailable"))
}

/// Pool-only handle for CLI management commands that do not need secrets
/// (user/role/API-key bootstrap, audit verify). Reads
/// `OPENENGAGE_DATABASE_URL` then `DATABASE_URL`.
pub async fn database_pool() -> laravel::Result<PgPool> {
    let url = std::env::var("OPENENGAGE_DATABASE_URL")
        .ok()
        .filter(|v| !v.trim().is_empty())
        .or_else(|| {
            std::env::var("DATABASE_URL")
                .ok()
                .filter(|v| !v.trim().is_empty())
        })
        .ok_or_else(|| {
            laravel::Error::msg("DATABASE_URL (or OPENENGAGE_DATABASE_URL) is not set")
        })?;
    open_engage_storage::connect(&url)
        .await
        .map_err(|e| laravel::Error::msg(format!("postgres unreachable: {e}")))
}
