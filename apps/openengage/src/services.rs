//! Shared services handle: the sqlx pool + validated config used by every
//! engine call. Initialized lazily from the environment on first use
//! (framework `run()` owns process lifecycle and CLI dispatch).

use std::sync::Arc;

use open_engage_contracts::Config;
use sqlx::PgPool;
use tokio::sync::OnceCell;

pub struct Services {
    pub pool: PgPool,
    pub config: Arc<Config>,
}

static SERVICES: OnceCell<Arc<Result<Arc<Services>, String>>> = OnceCell::const_new();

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
    let cell = SERVICES
        .get_or_init(|| async { Arc::new(build().await) })
        .await;
    match &**cell {
        Ok(svc) => Ok(svc),
        Err(e) => Err(laravel::Error::msg(e.clone())),
    }
}
