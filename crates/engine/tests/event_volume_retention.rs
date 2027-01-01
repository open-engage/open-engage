//! Retention drops an event partition and the UTC day of projection buckets
//! for that day in one transaction, preserving adjacent days and rolling back.
use open_engage_storage::security::drop_event_partition;
use open_engage_storage::StorageError;
use open_engage_testkit::TestDb;

type TestResult = Result<(), Box<dyn std::error::Error>>;

#[tokio::test]
async fn partition_and_projection_day_commit_or_rollback_together() -> TestResult {
    let db = TestDb::fresh().await?;
    let result = exercise_drop(&db).await;
    db.teardown().await?;
    result
}

async fn bucket_count_conn(
    conn: &mut sqlx::PgConnection,
    start: i64,
    end: i64,
) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT count(*)::bigint FROM analytics.projection_buckets \
          WHERE bucket_start >= to_timestamp($1) AND bucket_start < to_timestamp($2)",
    )
    .bind(start)
    .bind(end)
    .fetch_one(conn)
    .await
}

async fn bucket_count(pool: &sqlx::PgPool, start: i64, end: i64) -> Result<i64, sqlx::Error> {
    let mut conn = pool.acquire().await?;
    bucket_count_conn(&mut conn, start, end).await
}

async fn partition_exists(pool: &sqlx::PgPool, name: &str) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar("SELECT to_regclass('events.' || $1::text) IS NOT NULL")
        .bind(name)
        .fetch_one(pool)
        .await
}

async fn seed_bucket(pool: &sqlx::PgPool, bucket: i64) -> Result<(), sqlx::Error> {
    let (projection_id, version): (uuid::Uuid, i32) = sqlx::query_as(
        "SELECT projection_id, version FROM analytics.projection_defs \
          WHERE name = 'event_volume_hourly' ORDER BY version DESC LIMIT 1",
    )
    .fetch_one(pool)
    .await?;
    sqlx::query(
        "INSERT INTO analytics.projection_buckets \
         (projection_id, version, bucket_start, group_key, measures, source_rows) \
         VALUES ($1, $2, to_timestamp($3), '[\"http\"]', '{\"count\": 1}'::jsonb, 1) \
         ON CONFLICT DO NOTHING",
    )
    .bind(projection_id)
    .bind(version)
    .bind(bucket)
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
    seed_bucket(pool, previous).await?;
    seed_bucket(pool, day1).await?;
    seed_bucket(pool, day1 + 23 * 3600).await?;
    seed_bucket(pool, day2).await?;
    assert_eq!(bucket_count(pool, previous, day2 + 3600).await?, 4);

    let mut tx = pool.begin().await?;
    assert!(matches!(
        drop_event_partition(&mut tx, "events_pbad").await,
        Err(StorageError::Invalid(_))
    ));
    tx.rollback().await?;

    // Explicit rollback restores both the partition and its projection day.
    let mut rolled = pool.begin().await?;
    drop_event_partition(&mut rolled, name).await?;
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT to_regclass('events.' || $1::text) IS NOT NULL")
            .bind(name)
            .fetch_one(&mut *rolled)
            .await?
            == false
    );
    assert_eq!(bucket_count_conn(&mut rolled, day1, day2).await?, 0);
    rolled.rollback().await?;
    assert!(partition_exists(pool, name).await?);
    assert_eq!(bucket_count(pool, previous, day2 + 3600).await?, 4);

    // Commit removes only the dropped day's buckets; adjacent days survive.
    let mut committed = pool.begin().await?;
    drop_event_partition(&mut committed, name).await?;
    committed.commit().await?;
    assert!(!partition_exists(pool, name).await?);
    assert!(partition_exists(pool, other).await?);
    assert_eq!(bucket_count(pool, day1, day2).await?, 0);
    assert_eq!(bucket_count(pool, day2, day2 + 3600).await?, 1);
    assert_eq!(bucket_count(pool, previous, day1).await?, 1);
    Ok(())
}
