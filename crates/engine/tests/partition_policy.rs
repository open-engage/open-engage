#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use chrono::{Duration, NaiveDate, Utc};
use open_engage_storage::maintenance::{
    ensure_event_partition, lock_partitions, partition_name, DropPolicy, DropSkipReason,
    HorizonPolicy, PartitionMaintenance,
};
use open_engage_testkit::TestDb;
use sqlx::PgPool;
use uuid::Uuid;

type TestResult = std::result::Result<(), Box<dyn std::error::Error>>;

fn day(text: &str) -> NaiveDate {
    NaiveDate::parse_from_str(text, "%Y-%m-%d").unwrap()
}

fn partition(day: NaiveDate) -> String {
    partition_name(day)
}

async fn create_partition(pool: &PgPool, day: NaiveDate) -> TestResult {
    let mut tx = pool.begin().await?;
    lock_partitions(&mut tx).await?;
    ensure_event_partition(&mut tx, day).await?;
    tx.commit().await?;
    Ok(())
}

async fn insert_event(pool: &PgPool, day: NaiveDate, user: &str) -> TestResult {
    let occurred_at = day.and_hms_opt(12, 0, 0).unwrap().and_utc();
    sqlx::query(
        "INSERT INTO events.events (occurred_at, event_id, user_id, type) \
         VALUES ($1, $2, $3, 'page_viewed')",
    )
    .bind(occurred_at)
    .bind(Uuid::now_v7())
    .bind(user)
    .execute(pool)
    .await?;
    Ok(())
}

async fn table_exists(pool: &PgPool, name: &str) -> bool {
    let (exists,): (bool,) = sqlx::query_as("SELECT to_regclass($1) IS NOT NULL")
        .bind(format!("events.{name}"))
        .fetch_one(pool)
        .await
        .unwrap();
    exists
}

async fn default_count(pool: &PgPool) -> i64 {
    let (count,): (i64,) = sqlx::query_as("SELECT count(*)::bigint FROM events.events_default")
        .fetch_one(pool)
        .await
        .unwrap();
    count
}

#[tokio::test]
async fn policy_defaults_are_additive_and_cutover_is_off() -> TestResult {
    let db = TestDb::fresh().await?;
    let result = async {
        let policy = PartitionMaintenance::policy(&db.pool).await?;
        assert_eq!(policy.horizon_days, 7);
        assert_eq!(policy.max_default_moves, 7);
        assert_eq!(policy.max_drops, 7);
        assert!(!policy.cutover_enabled);
        Ok::<(), Box<dyn std::error::Error>>(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn ensure_horizon_precreates_bounded_days_and_is_idempotent() -> TestResult {
    let db = TestDb::fresh().await?;
    let result = async {
        let today = day("2030-01-10");
        let first = PartitionMaintenance::ensure_horizon(
            &db.pool,
            HorizonPolicy {
                today,
                horizon_days: 7,
                max_default_moves: 7,
            },
        )
        .await?;
        let expected: Vec<String> = (0..=7)
            .map(|offset| partition(today + Duration::days(offset)))
            .collect();
        assert_eq!(first.created, expected);
        assert!(first.moved_from_default.is_empty());
        assert!(first.default_alert.is_none());
        for name in &expected {
            assert!(table_exists(&db.pool, name).await, "{name} must exist");
        }
        assert!(!table_exists(&db.pool, &partition(today - Duration::days(1))).await);

        let second = PartitionMaintenance::ensure_horizon(
            &db.pool,
            HorizonPolicy {
                today,
                horizon_days: 7,
                max_default_moves: 7,
            },
        )
        .await?;
        assert!(second.created.is_empty());
        assert!(second.moved_from_default.is_empty());
        assert!(second.default_alert.is_none());

        // Horizon remains bounded and invalid policy fails with a stable code.
        let invalid = PartitionMaintenance::ensure_horizon(
            &db.pool,
            HorizonPolicy {
                today,
                horizon_days: 91,
                max_default_moves: 7,
            },
        )
        .await
        .err()
        .ok_or("horizon > 90 must fail")?;
        assert!(invalid
            .to_string()
            .contains("partition_horizon_out_of_range"));
        let invalid = PartitionMaintenance::ensure_horizon(
            &db.pool,
            HorizonPolicy {
                today,
                horizon_days: 7,
                max_default_moves: 31,
            },
        )
        .await
        .err()
        .ok_or("max_default_moves > 30 must fail")?;
        assert!(invalid
            .to_string()
            .contains("partition_max_default_moves_out_of_range"));
        Ok::<(), Box<dyn std::error::Error>>(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn ensure_horizon_moves_stray_default_rows_and_alerts_on_remaining() -> TestResult {
    let db = TestDb::fresh().await?;
    let result = async {
        let today = day("2030-01-10");
        let stray_future = today + Duration::days(20);
        insert_event(&db.pool, stray_future, "usr_stray").await?;
        assert_eq!(default_count(&db.pool).await, 1);

        let report = PartitionMaintenance::ensure_horizon(
            &db.pool,
            HorizonPolicy {
                today,
                horizon_days: 7,
                max_default_moves: 7,
            },
        )
        .await?;
        let name = partition(stray_future);
        assert_eq!(report.moved_from_default.len(), 1);
        assert_eq!(report.moved_from_default[0].partition, name);
        assert_eq!(report.moved_from_default[0].rows, 1);
        let alert = report.default_alert.as_ref().expect("default alert");
        assert_eq!(alert.detected_rows, 1);
        assert_eq!(alert.remaining_rows, 0);
        assert!(alert.earliest.is_some() && alert.latest.is_some());
        assert!(table_exists(&db.pool, &name).await);
        assert_eq!(default_count(&db.pool).await, 0);
        let (in_part,): (i64,) =
            sqlx::query_as(&format!("SELECT count(*)::bigint FROM events.{name}"))
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(in_part, 1);

        // Far out-of-range row stays in DEFAULT and is surfaced loudly.
        let far_future = today + Duration::days(200);
        insert_event(&db.pool, far_future, "usr_far").await?;
        let report = PartitionMaintenance::ensure_horizon(
            &db.pool,
            HorizonPolicy {
                today,
                horizon_days: 7,
                max_default_moves: 7,
            },
        )
        .await?;
        assert!(report.created.is_empty());
        assert!(report.moved_from_default.is_empty());
        let alert = report.default_alert.as_ref().expect("default alert");
        assert_eq!(alert.detected_rows, 1);
        assert_eq!(alert.remaining_rows, 1);
        assert_eq!(default_count(&db.pool).await, 1);
        assert!(!table_exists(&db.pool, &partition(far_future)).await);

        // The alert is audited without PII.
        let (alerts,): (i64,) = sqlx::query_as(
            "SELECT count(*)::bigint FROM events.partition_maintenance_log \
             WHERE action = 'default_alert'",
        )
        .fetch_one(&db.pool)
        .await?;
        assert!(alerts >= 2);
        Ok::<(), Box<dyn std::error::Error>>(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn ensure_horizon_bounds_default_moves_per_run_without_blocking() -> TestResult {
    let db = TestDb::fresh().await?;
    let result = async {
        let today = day("2030-01-10");
        let day_a = today + Duration::days(40);
        let day_b = today + Duration::days(41);
        insert_event(&db.pool, day_a, "usr_a").await?;
        insert_event(&db.pool, day_b, "usr_b").await?;

        let report = PartitionMaintenance::ensure_horizon(
            &db.pool,
            HorizonPolicy {
                today,
                horizon_days: 1,
                max_default_moves: 1,
            },
        )
        .await?;
        assert_eq!(report.moved_from_default.len(), 1);
        assert_eq!(report.moved_from_default[0].partition, partition(day_a));
        let alert = report.default_alert.as_ref().expect("remaining alert");
        assert_eq!(alert.remaining_rows, 1);

        let report = PartitionMaintenance::ensure_horizon(
            &db.pool,
            HorizonPolicy {
                today,
                horizon_days: 1,
                max_default_moves: 1,
            },
        )
        .await?;
        assert_eq!(report.moved_from_default.len(), 1);
        assert_eq!(report.moved_from_default[0].partition, partition(day_b));
        let alert = report.default_alert.as_ref().expect("detected alert");
        assert_eq!(alert.remaining_rows, 0);
        assert_eq!(default_count(&db.pool).await, 0);

        let invalid = PartitionMaintenance::ensure_horizon(
            &db.pool,
            HorizonPolicy {
                today,
                horizon_days: 0,
                max_default_moves: 1,
            },
        )
        .await
        .err()
        .ok_or("horizon 0 must fail")?;
        assert!(invalid
            .to_string()
            .contains("partition_horizon_out_of_range"));
        Ok::<(), Box<dyn std::error::Error>>(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn concurrent_ensure_horizon_serializes_creation_and_default_drain() -> TestResult {
    let db = TestDb::fresh().await?;
    let result = async {
        let today = day("2030-02-01");
        let stray = today + Duration::days(12);
        insert_event(&db.pool, stray, "usr_concurrent").await?;
        let policy = HorizonPolicy {
            today,
            horizon_days: 5,
            max_default_moves: 5,
        };
        let (left, right) = tokio::join!(
            PartitionMaintenance::ensure_horizon(&db.pool, policy),
            PartitionMaintenance::ensure_horizon(&db.pool, policy)
        );
        let left = left?;
        let right = right?;
        let mut created = left.created;
        created.extend(right.created);
        created.sort();
        let mut expected: Vec<String> = (0..=5)
            .map(|offset| partition(today + Duration::days(offset)))
            .collect();
        expected.push(partition(stray));
        expected.sort();
        assert_eq!(created, expected);
        let moved_total: i64 = left
            .moved_from_default
            .iter()
            .chain(right.moved_from_default.iter())
            .map(|moved| moved.rows)
            .sum();
        assert_eq!(moved_total, 1);
        assert_eq!(default_count(&db.pool).await, 0);
        Ok::<(), Box<dyn std::error::Error>>(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn drop_expired_is_bounded_safe_idempotent_and_audited() -> TestResult {
    let db = TestDb::fresh().await?;
    let result = async {
        let today = Utc::now().date_naive();
        let old_a = today - Duration::days(70);
        let old_b = today - Duration::days(56);
        let recent = today - Duration::days(20);
        create_partition(&db.pool, old_a).await?;
        create_partition(&db.pool, old_b).await?;
        create_partition(&db.pool, recent).await?;
        insert_event(&db.pool, old_a, "usr_old").await?;
        insert_event(&db.pool, old_b, "usr_old").await?;
        insert_event(&db.pool, recent, "usr_recent").await?;
        insert_event(&db.pool, today + Duration::days(200), "usr_default").await?;
        let old_hour = old_a.and_hms_opt(12, 0, 0).unwrap().and_utc().timestamp();

        let first = PartitionMaintenance::drop_expired(
            &db.pool,
            DropPolicy {
                today,
                retention_days: 30,
                max_drops: 1,
            },
        )
        .await?;
        assert_eq!(first.dropped.len(), 1);
        assert_eq!(first.dropped[0].partition, partition(old_a));
        assert_eq!(first.dropped[0].rows, 1);
        assert!(first.skipped.is_empty());
        assert!(!table_exists(&db.pool, &partition(old_a)).await);
        assert!(table_exists(&db.pool, &partition(old_b)).await);
        assert!(table_exists(&db.pool, &partition(recent)).await);
        assert!(table_exists(&db.pool, "events_default").await);
        assert_eq!(default_count(&db.pool).await, 1);
        let (old_bucket,): (i64,) = sqlx::query_as(
            "SELECT count(*)::bigint FROM analytics.projection_buckets \
              WHERE bucket_start >= to_timestamp($1) \
                AND bucket_start < to_timestamp($1 + 86400)",
        )
        .bind(old_hour)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(old_bucket, 0, "derived projection buckets for dropped day are removed");
        let (audited,): (i64,) = sqlx::query_as(
            "SELECT count(*)::bigint FROM events.partition_maintenance_log \
             WHERE action = 'dropped' AND partition_name = $1",
        )
        .bind(partition(old_a))
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(audited, 1);

        let second = PartitionMaintenance::drop_expired(
            &db.pool,
            DropPolicy {
                today,
                retention_days: 30,
                max_drops: 7,
            },
        )
        .await?;
        assert_eq!(second.dropped.len(), 1);
        assert_eq!(second.dropped[0].partition, partition(old_b));

        let third = PartitionMaintenance::drop_expired(
            &db.pool,
            DropPolicy {
                today,
                retention_days: 30,
                max_drops: 7,
            },
        )
        .await?;
        assert!(third.dropped.is_empty());
        assert!(third.skipped.is_empty());
        assert!(table_exists(&db.pool, &partition(recent)).await);
        assert!(table_exists(&db.pool, "events_default").await);

        let invalid = PartitionMaintenance::drop_expired(
            &db.pool,
            DropPolicy {
                today,
                retention_days: 6,
                max_drops: 7,
            },
        )
        .await
        .err()
        .ok_or("retention 6 must fail")?;
        assert!(invalid
            .to_string()
            .contains("partition_retention_out_of_range"));
        let invalid = PartitionMaintenance::drop_expired(
            &db.pool,
            DropPolicy {
                today,
                retention_days: 30,
                max_drops: 0,
            },
        )
        .await
        .err()
        .ok_or("max_drops 0 must fail")?;
        assert!(invalid
            .to_string()
            .contains("partition_max_drops_out_of_range"));
        Ok::<(), Box<dyn std::error::Error>>(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn drop_expired_skips_misbounded_and_non_child_relations() -> TestResult {
    let db = TestDb::fresh().await?;
    let result = async {
        let today = Utc::now().date_naive();
        let valid = today - Duration::days(45);
        let misbounded = today - Duration::days(44);
        let standalone = today - Duration::days(43);
        create_partition(&db.pool, valid).await?;
        insert_event(&db.pool, valid, "usr_valid").await?;
        sqlx::query(&format!(
            "CREATE TABLE events.{} PARTITION OF events.events \
             FOR VALUES FROM ('{} 00:00:00+00') TO ('{} 00:00:00+00')",
            partition(misbounded),
            (misbounded + Duration::days(1)).format("%Y-%m-%d"),
            (misbounded + Duration::days(2)).format("%Y-%m-%d"),
        ))
        .execute(&db.pool)
        .await?;
        insert_event(&db.pool, misbounded + Duration::days(1), "usr_misbounded").await?;
        sqlx::query(&format!(
            "CREATE TABLE events.{} (id integer)",
            partition(standalone)
        ))
        .execute(&db.pool)
        .await?;

        let report = PartitionMaintenance::drop_expired(
            &db.pool,
            DropPolicy {
                today,
                retention_days: 30,
                max_drops: 10,
            },
        )
        .await?;
        assert_eq!(report.dropped.len(), 1);
        assert_eq!(report.dropped[0].partition, partition(valid));
        assert_eq!(report.skipped.len(), 1);
        assert_eq!(report.skipped[0].partition, partition(misbounded));
        assert_eq!(report.skipped[0].reason, DropSkipReason::BoundMismatch);
        assert!(!table_exists(&db.pool, &partition(valid)).await);
        assert!(table_exists(&db.pool, &partition(misbounded)).await);
        assert!(table_exists(&db.pool, &partition(standalone)).await);
        assert!(table_exists(&db.pool, "events_default").await);
        let (rows_left,): (i64,) = sqlx::query_as(&format!(
            "SELECT count(*)::bigint FROM events.{}",
            partition(misbounded)
        ))
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(rows_left, 1, "misbounded partition keeps its rows");
        Ok::<(), Box<dyn std::error::Error>>(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn drop_expired_uses_utc_day_boundaries() -> TestResult {
    let db = TestDb::fresh().await?;
    let result = async {
        let today = Utc::now().date_naive();
        let expired = today - Duration::days(31);
        create_partition(&db.pool, expired).await?;
        // today - 31 = 2029-12-10 < cutoff 2029-12-11 => expires; today - 30 stays.
        let boundary = today - Duration::days(30);
        create_partition(&db.pool, boundary).await?;
        let report = PartitionMaintenance::drop_expired(
            &db.pool,
            DropPolicy {
                today,
                retention_days: 30,
                max_drops: 10,
            },
        )
        .await?;
        assert_eq!(report.dropped.len(), 1);
        assert_eq!(report.dropped[0].partition, partition(expired));
        assert!(table_exists(&db.pool, &partition(boundary)).await);
        Ok::<(), Box<dyn std::error::Error>>(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn cutover_flag_keeps_legacy_tick_until_enabled() -> TestResult {
    let db = TestDb::fresh().await?;
    let result = async {
        let today = Utc::now().date_naive();
        let expired = today - Duration::days(60);
        create_partition(&db.pool, expired).await?;
        insert_event(&db.pool, expired, "usr_expired").await?;

        let legacy = open_engage_engine::maintenance::maintain_event_partitions(&db.pool).await?;
        assert!(!legacy.cutover);
        assert!(
            table_exists(&db.pool, &partition(expired)).await,
            "legacy tick must not drop expired partitions"
        );

        sqlx::query(
            "UPDATE events.partition_policy SET cutover_enabled = true \
             WHERE table_name = 'events.events'",
        )
        .execute(&db.pool)
        .await?;
        let policy = open_engage_engine::maintenance::maintain_event_partitions(&db.pool).await?;
        assert!(policy.cutover);
        assert!(
            policy
                .dropped
                .iter()
                .any(|d| d.partition == partition(expired)),
            "cutover tick drops expired partition: {:?}",
            policy.dropped
        );
        assert!(!table_exists(&db.pool, &partition(expired)).await);
        let horizon_end = partition(today + Duration::days(7));
        assert!(table_exists(&db.pool, &horizon_end).await);
        Ok::<(), Box<dyn std::error::Error>>(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn ensure_horizon_alerts_and_audits_rows_arriving_after_snapshot() -> TestResult {
    let db = TestDb::fresh().await?;
    let result = async {
        let today = day("2030-01-10");
        let first = partition(today);
        sqlx::query(&format!(
            "CREATE FUNCTION events.test_inject_default_after_snapshot() \
             RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN \
               IF NEW.action = 'created' AND NEW.partition_name = '{first}' THEN \
                 INSERT INTO events.events_default (occurred_at, event_id, user_id, type) \
                 VALUES ('2030-07-29 12:00:00+00'::timestamptz, \
                         '00000000-0000-0000-0000-000000000001'::uuid, \
                         'usr_after_snapshot', 'page_viewed'); \
               END IF; \
               RETURN NEW; \
             END $$"
        ))
        .execute(&db.pool)
        .await?;
        sqlx::query(
            "CREATE TRIGGER test_inject_default_after_snapshot \
             AFTER INSERT ON events.partition_maintenance_log \
             FOR EACH ROW EXECUTE FUNCTION events.test_inject_default_after_snapshot()",
        )
        .execute(&db.pool)
        .await?;

        let report = PartitionMaintenance::ensure_horizon(
            &db.pool,
            HorizonPolicy {
                today,
                horizon_days: 7,
                max_default_moves: 7,
            },
        )
        .await?;
        let alert = report
            .default_alert
            .as_ref()
            .ok_or("final-state DEFAULT row must raise an alert")?;
        assert_eq!(alert.detected_rows, 1);
        assert_eq!(alert.remaining_rows, 1);
        assert!(alert.earliest.is_some() && alert.latest.is_some());
        assert_eq!(default_count(&db.pool).await, 1);
        let (alerts, audited_rows): (i64, i64) = sqlx::query_as(
            "SELECT count(*)::bigint, coalesce(max(rows_affected), 0)::bigint \
               FROM events.partition_maintenance_log \
              WHERE action = 'default_alert'",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(alerts, 1);
        assert_eq!(audited_rows, 1);
        Ok::<(), Box<dyn std::error::Error>>(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn ensure_horizon_rejects_misbounded_existing_partition() -> TestResult {
    let db = TestDb::fresh().await?;
    let result = async {
        let today = day("2030-01-10");
        let name = partition(today);
        let from = (today + Duration::days(2)).format("%Y-%m-%d");
        let to = (today + Duration::days(3)).format("%Y-%m-%d");
        sqlx::query(&format!(
            "CREATE TABLE events.{name} PARTITION OF events.events \
             FOR VALUES FROM ('{from} 00:00:00+00') TO ('{to} 00:00:00+00')"
        ))
        .execute(&db.pool)
        .await?;

        let error = PartitionMaintenance::ensure_horizon(
            &db.pool,
            HorizonPolicy {
                today,
                horizon_days: 7,
                max_default_moves: 7,
            },
        )
        .await
        .err()
        .ok_or("misbounded horizon child must fail loudly")?;
        let message = error.to_string();
        assert!(message.contains("partition_bound_mismatch"), "{message}");
        assert!(message.contains(&name), "{message}");
        Ok::<(), Box<dyn std::error::Error>>(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}
