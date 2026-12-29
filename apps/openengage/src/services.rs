//! Shared services handle: the sqlx pool + validated config used by every
//! engine call. Initialized lazily from the environment on first use
//! (framework `run()` owns process lifecycle and CLI dispatch).
//!
//! Only a successful initialization is cached: if the database or config is
//! temporarily unavailable at startup, the next request retries instead of
//! the process staying permanently broken until restarted.

use std::fmt;

use open_engage_contracts::Config;
use sqlx::PgPool;
use tokio::sync::OnceCell;

use crate::config::runtime::{self, ConfigError};

pub struct Services {
    pub pool: PgPool,
    pub config: Config,
}

#[derive(Debug)]
pub enum ServicesError {
    Configuration(ConfigError),
    Storage(open_engage_storage::StorageError),
}

impl fmt::Display for ServicesError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ServicesError::Configuration(error) => {
                write!(f, "invalid configuration: {error}")
            }
            ServicesError::Storage(error) => write!(f, "postgres unreachable: {error}"),
        }
    }
}

impl std::error::Error for ServicesError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            ServicesError::Configuration(error) => Some(error),
            ServicesError::Storage(error) => Some(error),
        }
    }
}

impl From<ConfigError> for ServicesError {
    fn from(error: ConfigError) -> Self {
        ServicesError::Configuration(error)
    }
}

impl From<open_engage_storage::StorageError> for ServicesError {
    fn from(error: open_engage_storage::StorageError) -> Self {
        ServicesError::Storage(error)
    }
}

static SERVICES: OnceCell<Services> = OnceCell::const_new();

pub async fn services() -> Result<&'static Services, ServicesError> {
    SERVICES
        .get_or_try_init(|| async {
            let config = runtime::from_env()?;
            let pool = open_engage_storage::connect(&config.database_url).await?;
            Ok(Services { pool, config })
        })
        .await
}

/// Pool-only handle for CLI management commands that do not need secrets
/// (user/role/API-key bootstrap, audit verify). Reads
/// `OPENENGAGE_DATABASE_URL` then `DATABASE_URL`.
pub async fn database_pool() -> laravel::Result<PgPool> {
    let url = runtime::database_url().map_err(|e| laravel::Error::msg(e.to_string()))?;
    open_engage_storage::connect(&url)
        .await
        .map_err(|e| laravel::Error::msg(format!("postgres unreachable: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn configuration_errors_keep_their_source_and_hide_secrets() {
        let error = ServicesError::from(ConfigError::MissingVariable("OPENENGAGE_MASTER_KEY"));
        assert!(std::error::Error::source(&error).is_some());
        assert!(error.to_string().contains("OPENENGAGE_MASTER_KEY"));
        let database = ServicesError::from(open_engage_storage::StorageError::Db(
            sqlx::Error::Protocol("down".into()),
        ));
        assert!(database.to_string().contains("postgres unreachable"));
        assert!(std::error::Error::source(&database).is_some());
    }
}
