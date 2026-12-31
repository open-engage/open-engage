//! Retention drops an event partition and its UTC day of event-volume rollup
//! rows in one transaction, preserving adjacent days and rolling back on error.
use open_engage_storage::security::drop_event_partition;
use open_engage_storage::StorageError;
use open_engage_testkit::TestDb;

type TestResult = Result<(), Box<dyn std::error::Error>>;
type RollupRow = (i64, i64, i64, i64, i64);

#[tokio::test]
async fn partition_and_rollup_day_commit_or_rollback_together() -> TestResult {
    let db = TestDb::fresh().await?;
    let result = exercise_drop(&db).await;
    db.teardown().await?;
    result
}

async fn rollup(pool: &sqlx::PgPool) -> Result<Vec<RollupRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT bucket, http, batch, sdk, imported \
         FROM analytics.event_volume_hourly ORDER BY bucket",
    )
    .fetch_all(pool)
    .await
}

async fn partition_exists(pool: &sqlx::PgPool, name: &str) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar("SELECT to_regclass('events.' || $1::text) IS NOT NULL")
        .bind(name)
        .fetch_one(pool)
        .await
}

async fn seed_event(
    pool: &sqlx::PgPool,
    occurred_at: i64,
    source: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO events.events (occurred_at, event_id, user_id, type, source) \
         VALUES (to_timestamp($1::bigint), gen_random_uuid(), \
                 'usr_' || gen_random_uuid()::text, 'test_event', $2)",
    )
    .bind(occurred_at)
    .bind(source)
    .execute(pool)
    .await?;
    Ok(())
}

async fn exercise_drop(db: &TestDb) -> TestResult {
    let pool = &db.pool;
    let day1: i64 = sqlx::query_scalar(
        "SELECT extract(epoch FROM '2030-01-01 00:00:00+00'::timestamptz)::bigint",
    )
    .fetch_one(pool)
    .await?;
    let day2 = day1 + 86_400;
    let name = "events_p20300101";
    let other = "events_p20300102";
    sqlx::query(
        "CREATE TABLE events.events_p20300101 PARTITION OF events.events \
         FOR VALUES FROM ('2030-01-01 00:00:00+00') TO ('2030-01-02 00:00:00+00')",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE TABLE events.events_p20300102 PARTITION OF events.events \
         FOR VALUES FROM ('2030-01-02 00:00:00+00') TO ('2030-01-03 00:00:00+00')",
    )
    .execute(pool)
    .await?;

    let previous = day1 - 3600;
    let end_hour = day1 + 23 * 3600;
    seed_event(pool, previous, "sdk").await?;
    seed_event(pool, day1, "http").await?;
    seed_event(pool, end_hour, "batch").await?;
    seed_event(pool, day2, "import").await?;
    let before = vec![
        (previous, 0, 0, 1, 0),
        (day1, 1, 0, 0, 0),
        (end_hour, 0, 1, 0, 0),
        (day2, 0, 0, 0, 1),
    ];
    assert_eq!(rollup(pool).await?, before);

    // Invalid partition names are rejected before any SQL runs.
    let mut tx = pool.begin().await?;
    assert!(matches!(
        drop_event_partition(&mut tx, "events_pbad").await,
        Err(StorageError::Invalid(_))
    ));
    tx.rollback().await?;

    // A rollup delete failure must also roll back the partition drop.
    sqlx::query(
        "CREATE FUNCTION analytics._fail_rollup_delete() RETURNS trigger \
         LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected rollup failure'; END $$",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE TRIGGER _fail_rollup_delete BEFORE DELETE ON analytics.event_volume_hourly \
         FOR EACH ROW EXECUTE FUNCTION analytics._fail_rollup_delete()",
    )
    .execute(pool)
    .await?;
    let mut broken = pool.begin().await?;
    assert!(drop_event_partition(&mut broken, name).await.is_err());
    broken.rollback().await?;
    sqlx::query("DROP TRIGGER _fail_rollup_delete ON analytics.event_volume_hourly")
        .execute(pool)
        .await?;
    sqlx::query("DROP FUNCTION analytics._fail_rollup_delete()")
        .execute(pool)
        .await?;
    assert!(partition_exists(pool, name).await?);
    assert_eq!(rollup(pool).await?, before);

    // Explicit rollback restores both the partition and its rollup day.
    let mut rolled = pool.begin().await?;
    drop_event_partition(&mut rolled, name).await?;
    let exists_in_tx: bool =
        sqlx::query_scalar("SELECT to_regclass('events.' || $1::text) IS NOT NULL")
            .bind(name)
            .fetch_one(&mut *rolled)
            .await?;
    assert!(!exists_in_tx);
    let rollup_in_tx: Vec<RollupRow> = sqlx::query_as(
        "SELECT bucket, http, batch, sdk, imported \
         FROM analytics.event_volume_hourly ORDER BY bucket",
    )
    .fetch_all(&mut *rolled)
    .await?;
    assert_eq!(
        rollup_in_tx,
        vec![(previous, 0, 0, 1, 0), (day2, 0, 0, 0, 1)]
    );
    rolled.rollback().await?;
    assert!(partition_exists(pool, name).await?);
    assert_eq!(rollup(pool).await?, before);

    // Commit removes only the dropped day's hours; adjacent hours survive.
    let mut committed = pool.begin().await?;
    drop_event_partition(&mut committed, name).await?;
    committed.commit().await?;
    assert!(!partition_exists(pool, name).await?);
    assert!(partition_exists(pool, other).await?);
    assert_eq!(
        rollup(pool).await?,
        vec![(previous, 0, 0, 1, 0), (day2, 0, 0, 0, 1)]
    );
    Ok(())
}
