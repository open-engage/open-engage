use open_engage_migrators::{status, up, MigrateError, UpOutcome};
use sqlx::{Connection, PgConnection, PgPool};
use std::error::Error;
use std::future::Future;
use uuid::Uuid;

type TestResult = std::result::Result<(), Box<dyn Error>>;
type RollupRow = (i64, i64, i64, i64, i64);

struct TestDatabase {
    pool: PgPool,
    admin_url: String,
    name: String,
}

impl TestDatabase {
    async fn empty() -> std::result::Result<TestDatabase, Box<dyn Error>> {
        let admin_url = std::env::var("OPENENGAGE_TEST_DATABASE_URL")?;
        let name = format!("oe_test_migrators_{}", Uuid::now_v7().simple());
        let mut conn = PgConnection::connect(&admin_url).await?;
        sqlx::query(&format!("CREATE DATABASE \"{name}\""))
            .execute(&mut conn)
            .await?;
        conn.close().await?;
        let url = with_dbname(&admin_url, &name);
        let pool = PgPool::connect(&url).await?;
        Ok(TestDatabase {
            pool,
            admin_url,
            name,
        })
    }

    async fn teardown(self) -> std::result::Result<(), Box<dyn Error>> {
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
    let host_end = base[authority..]
        .find('/')
        .map_or(base.len(), |i| authority + i);
    let result = format!("{}/{dbname}", &base[..host_end]);
    match query {
        Some(q) => format!("{result}?{q}"),
        None => result,
    }
}

async fn insert_event(
    pool: &PgPool,
    occurred_at: i64,
    source: &str,
) -> std::result::Result<Uuid, sqlx::Error> {
    let event_id = Uuid::now_v7();
    sqlx::query(
        "INSERT INTO events.events (occurred_at, event_id, user_id, type, source) \
         VALUES (to_timestamp($1::bigint), $2, $3, 'test_event', $4)",
    )
    .bind(occurred_at)
    .bind(event_id)
    .bind(format!("usr_{}", event_id.simple()))
    .bind(source)
    .execute(pool)
    .await?;
    Ok(event_id)
}

async fn rollup(pool: &PgPool) -> std::result::Result<Vec<RollupRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT bucket, http, batch, sdk, imported \
         FROM analytics.event_volume_hourly ORDER BY bucket",
    )
    .fetch_all(pool)
    .await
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
async fn fresh_install_maintains_rollup_through_insert_update_delete_and_rollback() -> TestResult {
    exercise_with(|pool| async move {
        assert_eq!(up(&pool).await?, UpOutcome::Applied);
        assert!(status(&pool).await?);
        let h1 = 1_800_000_000;
        assert_eq!(h1 % 3600, 0);
        let h2 = h1 + 3600;

        let http_a = insert_event(&pool, h1, "http").await?;
        insert_event(&pool, h1, "http").await?;
        insert_event(&pool, h1, "import").await?;
        insert_event(&pool, h2, "batch").await?;
        let sdk_event = insert_event(&pool, h2, "sdk").await?;
        assert_eq!(
            rollup(&pool).await?,
            vec![(h1, 2, 0, 0, 1), (h2, 0, 1, 1, 0)]
        );

        // Source-only update keeps the bucket and moves one count.
        sqlx::query("UPDATE events.events SET source = 'sdk' WHERE event_id = $1")
            .bind(http_a)
            .execute(&pool)
            .await?;
        assert_eq!(
            rollup(&pool).await?,
            vec![(h1, 1, 0, 1, 1), (h2, 0, 1, 1, 0)]
        );

        // Cross-hour update moves both the bucket and the source count.
        sqlx::query(
            "UPDATE events.events \
             SET occurred_at = to_timestamp($1::bigint), source = 'batch' \
             WHERE event_id = $2",
        )
        .bind(h1)
        .bind(sdk_event)
        .execute(&pool)
        .await?;
        assert_eq!(
            rollup(&pool).await?,
            vec![(h1, 1, 1, 1, 1), (h2, 0, 1, 0, 0)]
        );

        // Deleting the last event in a bucket keeps a zero row.
        sqlx::query("DELETE FROM events.events WHERE occurred_at = to_timestamp($1::bigint)")
            .bind(h2)
            .execute(&pool)
            .await?;
        assert_eq!(
            rollup(&pool).await?,
            vec![(h1, 1, 1, 1, 1), (h2, 0, 0, 0, 0)]
        );

        // Rolled-back writes leave no trace in the rollup.
        let mut tx = pool.begin().await?;
        sqlx::query(
            "INSERT INTO events.events (occurred_at, event_id, user_id, type, source) \
             VALUES (to_timestamp($1::bigint), $2, $3, 'test_event', 'http')",
        )
        .bind(h1)
        .bind(Uuid::now_v7())
        .bind("usr_rollback")
        .execute(&mut *tx)
        .await?;
        sqlx::query("DELETE FROM events.events WHERE event_id = $1")
            .bind(http_a)
            .execute(&mut *tx)
            .await?;
        tx.rollback().await?;
        assert_eq!(
            rollup(&pool).await?,
            vec![(h1, 1, 1, 1, 1), (h2, 0, 0, 0, 0)]
        );

        // A repeated migration is a no-op and must not duplicate counts.
        assert_eq!(up(&pool).await?, UpOutcome::AlreadyApplied);
        assert_eq!(
            rollup(&pool).await?,
            vec![(h1, 1, 1, 1, 1), (h2, 0, 0, 0, 0)]
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn cross_partition_multi_row_moves_keep_rollup_exact() -> TestResult {
    exercise_with(|pool| async move {
        assert_eq!(up(&pool).await?, UpOutcome::Applied);
        sqlx::query(
            "CREATE TABLE events.events_p20300101 PARTITION OF events.events \
             FOR VALUES FROM ('2030-01-01 00:00:00+00') TO ('2030-01-02 00:00:00+00')",
        )
        .execute(&pool)
        .await?;
        sqlx::query(
            "CREATE TABLE events.events_p20300102 PARTITION OF events.events \
             FOR VALUES FROM ('2030-01-02 00:00:00+00') TO ('2030-01-03 00:00:00+00')",
        )
        .execute(&pool)
        .await?;
        let day1: i64 = sqlx::query_scalar(
            "SELECT extract(epoch FROM '2030-01-01 00:00:00+00'::timestamptz)::bigint",
        )
        .fetch_one(&pool)
        .await?;
        let day2 = day1 + 86_400;
        let d1_23 = day1 + 23 * 3600;
        let d2_00 = day2;
        let d2_01 = day2 + 3600;

        insert_event(&pool, d1_23, "http").await?;
        insert_event(&pool, d1_23, "http").await?;
        insert_event(&pool, d1_23 + 1800, "batch").await?;
        insert_event(&pool, d2_00, "sdk").await?;
        insert_event(&pool, d2_00 + 1800, "import").await?;
        assert_eq!(
            rollup(&pool).await?,
            vec![(d1_23, 2, 1, 0, 0), (d2_00, 0, 0, 1, 1)]
        );

        // Shift every event one hour later, moving three rows across a
        // partition boundary in one statement.
        sqlx::query(
            "UPDATE events.events \
             SET occurred_at = occurred_at + interval '1 hour' \
             WHERE occurred_at >= to_timestamp($1::bigint) \
               AND occurred_at < to_timestamp($2::bigint)",
        )
        .bind(d1_23)
        .bind(day2 + 86_400)
        .execute(&pool)
        .await?;
        assert_eq!(
            rollup(&pool).await?,
            vec![
                (d1_23, 0, 0, 0, 0),
                (d2_00, 2, 1, 0, 0),
                (d2_01, 0, 0, 1, 1)
            ]
        );

        // Move the day-two rows back into the earlier day and change sources
        // in the same statement.
        sqlx::query(
            "UPDATE events.events \
             SET occurred_at = to_timestamp($1::bigint), \
                 source = CASE source WHEN 'sdk' THEN 'http' \
                                      WHEN 'import' THEN 'batch' \
                                      WHEN 'batch' THEN 'sdk' \
                                      ELSE 'import' END \
             WHERE occurred_at >= to_timestamp($2::bigint)",
        )
        .bind(d1_23 + 1800)
        .bind(d2_00)
        .execute(&pool)
        .await?;
        assert_eq!(
            rollup(&pool).await?,
            vec![
                (d1_23, 1, 1, 1, 2),
                (d2_00, 0, 0, 0, 0),
                (d2_01, 0, 0, 0, 0)
            ]
        );

        // Deleting across both partitions leaves zero rows and exact counts.
        sqlx::query("DELETE FROM events.events WHERE occurred_at >= to_timestamp($1::bigint)")
            .bind(d1_23)
            .execute(&pool)
            .await?;
        assert_eq!(
            rollup(&pool).await?,
            vec![
                (d1_23, 0, 0, 0, 0),
                (d2_00, 0, 0, 0, 0),
                (d2_01, 0, 0, 0, 0)
            ]
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn upgrade_backfills_all_history_refuses_nonempty_legacy_scale_and_is_idempotent(
) -> TestResult {
    exercise_with(|pool| async move {
        assert_eq!(up(&pool).await?, UpOutcome::Applied);
        // Simulate a database created before the PostgreSQL rollup and
        // reconciliation migrations existed, with the removed optional
        // oe_scale capture installed.
        sqlx::query("DELETE FROM app.schema_migrations WHERE version >= 14")
            .execute(&pool)
            .await?;
        sqlx::raw_sql(
            "DROP TRIGGER events_event_volume_insert ON events.events;
             DROP TRIGGER events_event_volume_delete ON events.events;
             DROP TRIGGER events_event_volume_update ON events.events;
             DROP TABLE analytics.event_volume_hourly;
             CREATE SCHEMA oe_scale;
             CREATE FUNCTION oe_scale.capture_insert() RETURNS trigger
             LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$;
             CREATE TRIGGER oe_scale_capture_insert
                 AFTER INSERT ON events.events
                 REFERENCING NEW TABLE AS new_rows
                 FOR EACH STATEMENT
                 EXECUTE FUNCTION oe_scale.capture_insert();",
        )
        .execute(&pool)
        .await?;

        // History far outside the 720-hour API window must still be backfilled.
        let old_hour = 1_577_836_800; // 2020-01-01T00:00:00Z
        let recent_hour = 1_800_000_000;
        insert_event(&pool, old_hour, "http").await?;
        insert_event(&pool, old_hour, "http").await?;
        insert_event(&pool, old_hour, "import").await?;
        insert_event(&pool, recent_hour, "batch").await?;
        insert_event(&pool, recent_hour, "batch").await?;
        insert_event(&pool, recent_hour, "sdk").await?;

        assert!(!status(&pool).await?);
        let error = match up(&pool).await {
            Err(error) => error,
            Ok(_) => return Err("0014 must refuse to drop oe_scale with objects".into()),
        };
        assert!(
            matches!(&error, MigrateError::Apply { version: 14, .. }),
            "expected 0014 guard failure, got {error:?}"
        );
        assert!(
            error.to_string().contains("oe_scale"),
            "guard error must name oe_scale: {error}"
        );
        assert!(!status(&pool).await?);
        let legacy_schema: Option<String> =
            sqlx::query_scalar("SELECT to_regnamespace('oe_scale')::text")
                .fetch_one(&pool)
                .await?;
        assert_eq!(legacy_schema.as_deref(), Some("oe_scale"));
        let legacy_trigger: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_trigger \
             WHERE tgname = 'oe_scale_capture_insert' \
               AND tgrelid = 'events.events'::regclass)",
        )
        .fetch_one(&pool)
        .await?;
        assert!(legacy_trigger, "guard must not destroy oe_scale objects");
        let ledger: Vec<i64> =
            sqlx::query_scalar("SELECT version FROM app.schema_migrations ORDER BY version")
                .fetch_all(&pool)
                .await?;
        assert_eq!(ledger, (1..=13).collect::<Vec<_>>());

        // Operator drops the trigger/function; now the schema is empty and
        // 0014 succeeds and drops it.
        sqlx::raw_sql(
            "DROP TRIGGER oe_scale_capture_insert ON events.events;
             DROP FUNCTION oe_scale.capture_insert();",
        )
        .execute(&pool)
        .await?;
        assert_eq!(up(&pool).await?, UpOutcome::Applied);
        assert!(status(&pool).await?);
        let legacy_schema: Option<String> =
            sqlx::query_scalar("SELECT to_regnamespace('oe_scale')::text")
                .fetch_one(&pool)
                .await?;
        assert_eq!(legacy_schema, None);
        let legacy_trigger: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_trigger \
             WHERE tgname = 'oe_scale_capture_insert' \
               AND tgrelid = 'events.events'::regclass)",
        )
        .fetch_one(&pool)
        .await?;
        assert!(!legacy_trigger);
        assert_eq!(
            rollup(&pool).await?,
            vec![(old_hour, 2, 0, 0, 1), (recent_hour, 0, 2, 1, 0)]
        );

        // Triggers are active after the upgrade.
        insert_event(&pool, recent_hour, "http").await?;
        assert_eq!(
            rollup(&pool).await?,
            vec![(old_hour, 2, 0, 0, 1), (recent_hour, 1, 2, 1, 0)]
        );

        // Re-running up must not re-backfill or duplicate counts.
        assert_eq!(up(&pool).await?, UpOutcome::AlreadyApplied);
        assert_eq!(
            rollup(&pool).await?,
            vec![(old_hour, 2, 0, 0, 1), (recent_hour, 1, 2, 1, 0)]
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn schema_ready_requires_matching_migration_history() -> TestResult {
    exercise_with(|pool| async move {
        assert_eq!(up(&pool).await?, UpOutcome::Applied);
        assert!(status(&pool).await?);

        sqlx::query("DELETE FROM app.schema_migrations WHERE version >= 24")
            .execute(&pool)
            .await?;
        assert!(!status(&pool).await?);
        assert_eq!(up(&pool).await?, UpOutcome::Applied);
        assert!(status(&pool).await?);

        sqlx::query("UPDATE app.schema_migrations SET checksum = 'tampered' WHERE version = 27")
            .execute(&pool)
            .await?;
        assert!(!status(&pool).await?);
        assert!(up(&pool).await.is_err());
        Ok(())
    })
    .await
}

#[tokio::test]
async fn concurrent_inserts_into_one_bucket_keep_exact_counts() -> TestResult {
    exercise_with(|pool| async move {
        assert_eq!(up(&pool).await?, UpOutcome::Applied);
        let hour = 1_800_000_000;
        let pool = pool.clone();
        let mut handles = Vec::new();
        for _ in 0..16 {
            let pool = pool.clone();
            handles.push(tokio::spawn(async move {
                insert_event(&pool, hour, "sdk").await
            }));
        }
        for handle in handles {
            handle.await??;
        }
        assert_eq!(rollup(&pool).await?, vec![(hour, 0, 0, 16, 0)]);
        Ok(())
    })
    .await
}
