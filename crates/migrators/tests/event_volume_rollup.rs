//! ANA-003/LEG-001: event-volume trigger rollup removed from the baseline;
//! the compatibility projection definition is registered and no trigger
//! functions/triggers remain on events.events.
use open_engage_migrators::{status, up, UpOutcome};
use sqlx::{Connection, PgConnection, PgPool};
use std::error::Error;
use std::future::Future;
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

struct TestDatabase {
    pool: PgPool,
    admin_url: String,
    name: String,
}

impl TestDatabase {
    async fn empty() -> Result<TestDatabase, Box<dyn Error>> {
        let admin_url = std::env::var("OPENENGAGE_TEST_DATABASE_URL")?;
        let name = format!("oe_test_migrators_{}", Uuid::now_v7().simple());
        let mut conn = PgConnection::connect(&admin_url).await?;
        sqlx::query(&format!("CREATE DATABASE \"{name}\""))
            .execute(&mut conn)
            .await?;
        conn.close().await?;
        let url = with_dbname(&admin_url, &name);
        let pool = PgPool::connect(&url).await?;
        Ok(TestDatabase { pool, admin_url, name })
    }

    async fn teardown(self) -> Result<(), Box<dyn Error>> {
        let name = self.name;
        self.pool.close().await;
        let mut conn = PgConnection::connect(&self.admin_url).await?;
        sqlx::query(&format!("DROP DATABASE IF EXISTS \"{name}\" WITH (FORCE)"))
            .execute(&mut conn)
            .await?;
        conn.close().await?;
        Ok(())
    }
}

fn with_dbname(url: &str, dbname: &str) -> String {
    let (base, query) = match url.split_once('?') {
        Some((b, q)) => (b, Some(q)),
        None => (url, None),
    };
    let authority = base.find("://").map_or(0, |i| i + 3);
    let host_end = base[authority..].find('/').map_or(base.len(), |i| authority + i);
    let result = format!("{}/{dbname}", &base[..host_end]);
    match query {
        Some(q) => format!("{result}?{q}"),
        None => result,
    }
}

async fn exercise_with<F, Fut>(f: F) -> TestResult
where
    F: FnOnce(PgPool) -> Fut,
    Fut: Future<Output = TestResult>,
{
    let db = TestDatabase::empty().await?;
    let result = f(db.pool.clone()).await;
    let teardown = db.teardown().await;
    result?;
    teardown?;
    Ok(())
}

#[tokio::test]
async fn baseline_removes_trigger_rollup_and_seeds_projection() -> TestResult {
    exercise_with(|pool| async move {
        assert_eq!(up(&pool).await?, UpOutcome::Applied);
        assert!(status(&pool).await?);
        let triggers: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM pg_trigger t \
               JOIN pg_class c ON c.oid = t.tgrelid \
               JOIN pg_namespace n ON n.oid = c.relnamespace \
              WHERE n.nspname = 'events' AND c.relname = 'events' \
                AND NOT t.tgisinternal AND t.tgname LIKE 'events_event_volume_%'",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(triggers, 0);
        let functions: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM pg_proc p \
               JOIN pg_namespace n ON n.oid = p.pronamespace \
              WHERE n.nspname = 'analytics' \
                AND p.proname IN ('event_volume_insert','event_volume_delete','event_volume_update','apply_event_volume_delta')",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(functions, 0);
        let definition: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM analytics.projection_defs \
              WHERE name = 'event_volume_hourly' AND status = 'active'",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(definition, 1);
        let legacy_table: Option<String> =
            sqlx::query_scalar("SELECT to_regclass('analytics.event_volume_hourly')::text")
                .fetch_one(&pool)
                .await?;
        assert!(legacy_table.is_none());
        Ok(())
    })
    .await
}
