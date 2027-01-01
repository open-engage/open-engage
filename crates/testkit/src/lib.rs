//! Test support: fresh migrated databases on the developer's PostgreSQL 18.
//!
//! Set `OPENENGAGE_TEST_DATABASE_URL` (admin connection, e.g.
//! `postgres://openengage@localhost:5433/postgres`) to run DB-backed tests.
//! Missing configuration is an error: a skipped database test must never be
//! reported as a passing one. Each `TestDb` creates a uniquely named database,
//! applies migrations, verifies the schema, and drops it on explicit teardown.
//! Tests must never share databases.

use sqlx::{Connection, PgConnection, PgPool};

pub mod fault;
pub mod life004;
pub mod parity;
pub mod replay;

#[derive(Debug, thiserror::Error)]
pub enum TestkitError {
    #[error("test database error: {0}")]
    Db(#[from] sqlx::Error),
    #[error("OPENENGAGE_TEST_DATABASE_URL is not set")]
    MissingUrl,
    #[error("migration error: {0}")]
    Migrate(#[from] open_engage_migrators::MigrateError),
    #[error("storage error: {0}")]
    Storage(#[from] open_engage_storage::StorageError),
    #[error("schema probe failed after migration: required schema is missing")]
    SchemaNotReady,
    #[error("setup failed: {original}; cleanup also failed: {cleanup}")]
    SetupAndCleanup { original: String, cleanup: String },
}

pub type Result<T> = std::result::Result<T, TestkitError>;

pub struct TestDb {
    pub pool: PgPool,
    admin_url: String,
    name: String,
}

impl TestDb {
    pub async fn fresh() -> Result<TestDb> {
        let admin_url = admin_url_from_env()?;
        Self::fresh_with_admin_url(&admin_url).await
    }

    /// Create and migrate a database using an explicit admin connection.
    pub async fn fresh_with_admin_url(admin_url: &str) -> Result<TestDb> {
        let db = Self::empty_with_admin_url(admin_url).await?;
        let setup: Result<()> = async {
            open_engage_migrators::up(&db.pool).await?;
            if !open_engage_storage::schema_ready(&db.pool).await? {
                return Err(TestkitError::SchemaNotReady);
            }
            Ok(())
        }
        .await;
        match setup {
            Ok(()) => Ok(db),
            Err(original) => Err(cleanup_preserving_error(db, original).await),
        }
    }

    pub fn url(&self) -> String {
        with_dbname(&self.admin_url, &self.name)
    }

    /// For integration tests exercising the application's real migration CLI.
    pub async fn empty() -> Result<TestDb> {
        let admin_url = admin_url_from_env()?;
        Self::empty_with_admin_url(&admin_url).await
    }

    /// Create an unmigrated database using an explicit admin connection.
    pub async fn empty_with_admin_url(admin_url: &str) -> Result<TestDb> {
        let name = format!("oe_test_{}", uuid::Uuid::now_v7().simple());
        let mut conn = PgConnection::connect(admin_url).await?;
        let created = sqlx::query(&format!("CREATE DATABASE \"{name}\""))
            .execute(&mut conn)
            .await;
        if let Err(error) = created {
            let close = conn.close().await;
            return match close {
                Ok(()) => Err(error.into()),
                Err(close) => Err(TestkitError::SetupAndCleanup {
                    original: error.to_string(),
                    cleanup: close.to_string(),
                }),
            };
        }
        conn.close().await?;
        let url = with_dbname(admin_url, &name);
        match open_engage_storage::connect(&url).await {
            Ok(pool) => Ok(TestDb {
                pool,
                admin_url: admin_url.to_string(),
                name,
            }),
            Err(error) => match drop_database(admin_url, &name).await {
                Ok(()) => Err(error.into()),
                Err(cleanup) => Err(TestkitError::SetupAndCleanup {
                    original: error.to_string(),
                    cleanup: cleanup.to_string(),
                }),
            },
        }
    }

    pub async fn teardown(self) -> Result<()> {
        let name = self.name.clone();
        self.pool.close().await;
        drop_database(&self.admin_url, &name).await
    }
}

pub fn admin_url_from_env() -> Result<String> {
    match std::env::var("OPENENGAGE_TEST_DATABASE_URL") {
        Ok(value) if !value.trim().is_empty() => Ok(value),
        _ => Err(TestkitError::MissingUrl),
    }
}

async fn cleanup_preserving_error(db: TestDb, original: TestkitError) -> TestkitError {
    match db.teardown().await {
        Ok(()) => original,
        Err(cleanup) => TestkitError::SetupAndCleanup {
            original: original.to_string(),
            cleanup: cleanup.to_string(),
        },
    }
}

async fn drop_database(admin_url: &str, name: &str) -> Result<()> {
    let mut conn = PgConnection::connect(admin_url).await?;
    let dropped = sqlx::query(&format!("DROP DATABASE IF EXISTS \"{name}\" WITH (FORCE)"))
        .execute(&mut conn)
        .await;
    let closed = conn.close().await;
    dropped?;
    closed?;
    Ok(())
}

/// Replace the database name in a PostgreSQL URL, preserving its query.
pub fn with_dbname(url: &str, dbname: &str) -> String {
    let (base, query) = match url.split_once('?') {
        Some((b, q)) => (b, Some(q)),
        None => (url, None),
    };
    let authority = base.find("://").map_or(0, |i| i + 3);
    let host_end = base[authority..]
        .find('/')
        .map_or(base.len(), |i| authority + i);
    let result = format!("{}/{dbname}", &base[..host_end]);
    match query {
        Some(q) => format!("{result}?{q}"),
        None => result,
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn with_dbname_replaces_path() {
        let u = super::with_dbname("postgres://u@h:5433/postgres?sslmode=disable", "oe_test_x");
        assert_eq!(
            super::with_dbname("postgres://u@h:5433", "fresh"),
            "postgres://u@h:5433/fresh"
        );
        assert!(u.contains("/oe_test_x?sslmode=disable"), "{u}");
    }
}
