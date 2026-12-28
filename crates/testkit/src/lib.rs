//! Test support: fresh migrated databases on the developer's PostgreSQL 18.
//!
//! Set `OPENENGAGE_TEST_DATABASE_URL` (admin connection, e.g.
//! `postgres://openengage@localhost:5433/postgres`) to run DB-backed tests.
//! Each `TestDb` creates a uniquely named database, applies migrations,
//! and drops the database on drop. Tests must never share databases.

use sqlx::{Connection, PgConnection, PgPool};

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
}

pub type Result<T> = std::result::Result<T, TestkitError>;

pub struct TestDb {
    pub pool: PgPool,
    admin_url: String,
    name: String,
}

impl TestDb {
    pub async fn fresh() -> Result<Option<TestDb>> {
        let admin_url = match std::env::var("OPENENGAGE_TEST_DATABASE_URL") {
            Ok(v) if !v.is_empty() => v,
            _ => return Ok(None),
        };
        let name = format!("oe_test_{}", uuid::Uuid::now_v7().simple()).replace('-', "_");
        let mut conn = PgConnection::connect(&admin_url).await?;
        sqlx::query(&format!("CREATE DATABASE \"{name}\""))
            .execute(&mut conn)
            .await?;
        conn.close().await?;
        let url = with_dbname(&admin_url, &name);
        let pool = open_engage_storage::connect(&url).await?;
        open_engage_migrators::up(&pool).await?;
        Ok(Some(TestDb {
            pool,
            admin_url: admin_url.clone(),
            name,
        }))
    }

    pub async fn teardown(self) {
        let name = self.name.clone();
        self.pool.close().await;
        if let Ok(mut conn) = PgConnection::connect(&self.admin_url).await {
            let _ = sqlx::query(&format!(
                "DROP DATABASE IF EXISTS \"{name}\" WITH (FORCE)"
            ))
            .execute(&mut conn)
            .await;
            let _ = conn.close().await;
        }
    }
}

fn with_dbname(url: &str, dbname: &str) -> String {
    // Replace the path component (after host:port) with /dbname, keeping query.
    let (base, query) = match url.split_once('?') {
        Some((b, q)) => (b, Some(q)),
        None => (url, None),
    };
    let trimmed = base.trim_end_matches('/');
    let result = match trimmed.rfind('/') {
        Some(idx) => format!("{}/{dbname}", &trimmed[..idx]),
        None => format!("{trimmed}/{dbname}"),
    };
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
        assert!(u.contains("/oe_test_x?sslmode=disable"), "{u}");
    }
}
