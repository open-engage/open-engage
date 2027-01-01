#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! STO-005 backfill smoke test on disposable PostgreSQL 18.

use std::error::Error;

use chrono::{Duration, Utc};
use open_engage_formats::ColumnProjection;
use open_engage_storage::backfill::{BackfillConfig, BackfillJob, BackfillMode};
use open_engage_storage::compaction::{CompactionConfig, DEFAULT_HEADROOM_PATH};
use open_engage_storage::hybrid::{EventQuery, HybridEventReader};
use open_engage_testkit::TestDb;
use serde_json::json;
use uuid::Uuid;

type TestResult = Result<(), Box<dyn Error>>;

#[tokio::test]
async fn backfill_seals_verifies_and_releases_hold_for_closed_partition() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let day = Utc::now().date_naive() - Duration::days(1);
        let window_start = day.and_hms_opt(0, 0, 0).expect("midnight").and_utc();
        let window_end = window_start + Duration::days(1);
        let event_id = Uuid::now_v7();
        sqlx::query(
            "INSERT INTO events.events \
               (occurred_at, event_id, user_id, type, received_at, properties, message_id, source) \
             VALUES ($1, $2, 'cust-backfill-smoke', 'page_viewed', $3, $4, 'msg-smoke', 'http')",
        )
        .bind(window_start + Duration::hours(12))
        .bind(event_id)
        .bind(window_start + Duration::hours(12) + Duration::seconds(1))
        .bind(json!({"smoke": true}))
        .execute(&db.pool)
        .await?;

        let config = BackfillConfig {
            mode: BackfillMode::Blocks,
            owner: "backfill-smoke".to_string(),
            retention_days: 30,
            hold_review_days: 7,
            hold_after_verification: Duration::zero(),
            max_windows: 5,
            step_time_budget: Duration::seconds(30),
            compaction: CompactionConfig {
                window_width: Duration::days(1),
                seal_delay: Duration::zero(),
                lease_ttl: Duration::minutes(5),
                max_attempts: 3,
                retry_backoff: Duration::seconds(1),
                defer_delay: Duration::seconds(1),
                max_rows_per_block: 2,
                max_block_bytes: 256 * 1024 * 1024,
                max_uncompressed_bytes: 256 * 1024 * 1024,
                cleanup_batch_rows: 1,
                orphan_grace: Duration::hours(1),
                sweep_limit: 10,
                headroom_reserve_fraction: 0.0,
                headroom_path: DEFAULT_HEADROOM_PATH.to_string(),
                max_jobs_per_run: 10,
                ..CompactionConfig::default()
            },
        };
        let job = BackfillJob::new(db.pool.clone(), config)?;
        let progress = job.step(job.config().budget()).await?;
        assert_eq!(progress.aborted, 0, "progress: {progress:?}");
        assert_eq!(progress.failed, 0, "progress: {progress:?}");
        assert_eq!(progress.verified, 1, "progress: {progress:?}");

        let source_rows: i64 =
            sqlx::query_scalar("SELECT count(*) FROM events.events WHERE event_id = $1")
                .bind(event_id)
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(
            source_rows, 1,
            "source rows must be retained after verification"
        );

        let ledger: (String, Option<String>, i64) = sqlx::query_as(
            "SELECT status, last_error, row_count FROM ops.backfill_windows \
              WHERE window_start = $1 AND window_end = $2",
        )
        .bind(window_start)
        .bind(window_end)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(ledger.0, "verified");
        assert_eq!(ledger.1, None);
        assert_eq!(ledger.2, 1);

        let holds: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM events.partition_holds WHERE partition_name = $1",
        )
        .bind(format!("events_p{}", day.format("%Y%m%d")))
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(holds, 0, "verified hold with zero grace must be released");

        let blocks: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM events.event_blocks \
              WHERE window_start = $1 AND window_end = $2",
        )
        .bind(window_start)
        .bind(window_end)
        .fetch_one(&db.pool)
        .await?;
        assert!(blocks > 0, "sealed window must produce blocks");

        let reader = HybridEventReader::new(db.pool.clone());
        let stream = reader
            .scan(EventQuery {
                time_range: Some((window_start, window_end)),
                projection: ColumnProjection::All,
                limit: Some(100),
                ..EventQuery::default()
            })
            .await?;
        assert_eq!(stream.events().len(), 1);
        assert_eq!(stream.events()[0].event_id, event_id);
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}
