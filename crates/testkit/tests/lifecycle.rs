#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use open_engage_testkit::{TestDb, TestkitError};
use sqlx::Connection;

type TestResult = Result<(), Box<dyn std::error::Error>>;

#[tokio::test]
async fn fresh_database_is_migrated_and_isolated() -> TestResult {
    let first = TestDb::fresh().await?;
    let second = TestDb::fresh().await?;
    assert_ne!(first.url(), second.url());

    let inserted =
        sqlx::query("INSERT INTO identity.profiles(user_id, attributes) VALUES ('usr_iso','{}')")
            .execute(&first.pool)
            .await?;
    assert_eq!(inserted.rows_affected(), 1);
    let first_count: i64 = sqlx::query_scalar("SELECT count(*) FROM identity.profiles")
        .fetch_one(&first.pool)
        .await?;
    let second_count: i64 = sqlx::query_scalar("SELECT count(*) FROM identity.profiles")
        .fetch_one(&second.pool)
        .await?;
    let cleanup_first = first.teardown().await;
    let cleanup_second = second.teardown().await;
    cleanup_first?;
    cleanup_second?;
    assert_eq!((first_count, second_count), (1, 0));
    Ok(())
}

#[tokio::test]
async fn repeat_upgrade_keeps_the_schema_ready() -> TestResult {
    let db = TestDb::fresh().await?;
    let result = async {
        let first = open_engage_migrators::up(&db.pool).await?;
        let second = open_engage_migrators::up(&db.pool).await?;
        assert_eq!(first, open_engage_migrators::UpOutcome::AlreadyApplied);
        assert_eq!(second, open_engage_migrators::UpOutcome::AlreadyApplied);
        assert!(open_engage_storage::schema_ready(&db.pool).await?);
        Ok::<(), Box<dyn std::error::Error>>(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn readiness_requires_current_untampered_migration_history() -> TestResult {
    let db = TestDb::fresh().await?;
    let result = async {
        assert!(open_engage_storage::schema_ready(&db.pool).await?);
        let expected_checksum = open_engage_migrators::migrations()[0].checksum();
        sqlx::query("UPDATE app.schema_migrations SET checksum = 'tampered' WHERE version = 1")
            .execute(&db.pool)
            .await?;
        assert!(!open_engage_storage::schema_ready(&db.pool).await?);
        sqlx::query("UPDATE app.schema_migrations SET checksum = $1 WHERE version = 1")
            .bind(expected_checksum)
            .execute(&db.pool)
            .await?;
        assert!(open_engage_storage::schema_ready(&db.pool).await?);

        sqlx::query("DELETE FROM app.schema_migrations")
            .execute(&db.pool)
            .await?;
        assert!(!open_engage_storage::schema_ready(&db.pool).await?);
        sqlx::query(
            "INSERT INTO app.schema_migrations (version, name, checksum) \
             VALUES (2, 'future', repeat('0', 64))",
        )
        .execute(&db.pool)
        .await?;
        assert!(!open_engage_storage::schema_ready(&db.pool).await?);
        assert!(matches!(
            open_engage_migrators::up(&db.pool).await,
            Err(open_engage_migrators::MigrateError::NewerSchema { .. })
        ));
        Ok::<(), Box<dyn std::error::Error>>(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn failed_setup_reports_an_error() {
    let error = match TestDb::fresh_with_admin_url("not-a-postgres-url").await {
        Err(error) => error,
        Ok(db) => {
            let _ = db.teardown().await;
            panic!("malformed admin URL should fail setup");
        }
    };
    assert!(matches!(error, TestkitError::Db(_)), "{error}");
}

#[tokio::test]
async fn cleanup_errors_are_surfaced() -> TestResult {
    let admin_url = open_engage_testkit::admin_url_from_env()?;
    let admin_name = format!("oe_admin_{}", uuid::Uuid::now_v7().simple());
    let mut conn = sqlx::PgConnection::connect(&admin_url).await?;
    sqlx::query(&format!("CREATE DATABASE \"{admin_name}\""))
        .execute(&mut conn)
        .await?;
    let temp_admin_url = open_engage_testkit::with_dbname(&admin_url, &admin_name);
    let db = TestDb::empty_with_admin_url(&temp_admin_url).await?;
    sqlx::query(&format!("DROP DATABASE \"{admin_name}\" WITH (FORCE)"))
        .execute(&mut conn)
        .await?;
    let cleanup = db.teardown().await;
    let _ = conn.close().await;
    assert!(matches!(cleanup, Err(TestkitError::Db(_))), "{cleanup:?}");
    Ok(())
}
