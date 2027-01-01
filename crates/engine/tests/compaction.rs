#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::too_many_arguments
)]

//! STO-003 compaction engine integration/fault tests on disposable PostgreSQL 18.
//!
//! Run against disposable PostgreSQL:
//!   OPENENGAGE_TEST_DATABASE_URL=... cargo test -p open-engage-engine \
//!     --test compaction -- --test-threads=1

use std::collections::{BTreeSet, HashMap};
use std::error::Error;
use std::time::Duration as StdDuration;

use arrow_array::Array;
use chrono::{DateTime, Duration, TimeZone, Utc};
use open_engage_domain::{
    canonicalize, CustomerId, EventEnvelope, EventId, EventSource, EventType, IngestSeq, MessageId,
    SubjectRef,
};
use open_engage_formats::{
    BlockCodec, BlockCodecV1, ColumnProjection, PromotedPropertyDef, PromotedType,
};
use open_engage_storage::blocks::{
    BlockError, BlockMeta, BlockRepo, BlockState, PgBlockRepo, ReadSnapshot,
};
use open_engage_storage::compaction::{
    decode_block_events, headroom, logical_checksum, should_defer, CompactionBudget,
    CompactionConfig, CompactionError, CompactionWindow, Compactor, Headroom, SealOutcome,
    SealReport, Sealer, DEFAULT_HEADROOM_PATH, DEFAULT_WINDOW_WIDTH_SECONDS,
};
use open_engage_storage::metrics as storage_metrics;
use open_engage_storage::promoted::PromotedProperties;
use open_engage_testkit::TestDb;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Row};
use uuid::Uuid;

type TestResult = Result<(), Box<dyn Error>>;

async fn with_db<F, Fut>(test: F) -> TestResult
where
    F: FnOnce(PgPool) -> Fut,
    Fut: std::future::Future<Output = TestResult>,
{
    let db = TestDb::fresh().await?;
    let result = test(db.pool.clone()).await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

fn aligned_hour_start(at: DateTime<Utc>) -> DateTime<Utc> {
    let secs = at.timestamp();
    Utc.timestamp_opt(secs - secs.rem_euclid(3600), 0)
        .single()
        .expect("valid aligned hour")
}

fn past_window(hours_back: i64) -> CompactionWindow {
    let hour = aligned_hour_start(Utc::now());
    let start = hour - Duration::hours(hours_back);
    CompactionWindow::new(start, start + Duration::hours(1)).expect("valid window")
}

fn test_config() -> CompactionConfig {
    CompactionConfig {
        window_width: Duration::hours(1),
        seal_delay: Duration::zero(),
        lease_ttl: Duration::minutes(5),
        max_attempts: 5,
        retry_backoff: Duration::seconds(30),
        defer_delay: Duration::seconds(60),
        max_rows_per_block: 2,
        max_block_bytes: 256 * 1024 * 1024,
        max_uncompressed_bytes: 256 * 1024 * 1024,
        cleanup_batch_rows: 1,
        orphan_grace: Duration::hours(1),
        sweep_limit: 10,
        headroom_reserve_fraction: 0.0,
        headroom_path: DEFAULT_HEADROOM_PATH.to_string(),
        max_jobs_per_run: 10,
        level_ratio: 10.0,
        size_tier_fanout: 8,
        target_block_bytes: 64 * 1024 * 1024,
        max_merge_blocks: 16,
        max_merge_bytes: 512 * 1024 * 1024,
        reseal_grace: Duration::minutes(5),
        max_reseals_per_hour: 6,
        reseal_backoff_base: Duration::minutes(1),
        reseal_backoff_cap: Duration::hours(1),
        max_concurrent_jobs: 10,
        headroom_reserve_bytes: 0,
        max_bytes_per_sec: 64 * 1024 * 1024,
        max_blocks_per_task: 64,
        paused: false,
    }
}

async fn insert_event(
    pool: &PgPool,
    occurred_at: DateTime<Utc>,
    properties: Value,
    index: usize,
) -> Uuid {
    let event_id = Uuid::now_v7();
    sqlx::query(
        "INSERT INTO events.events \
           (occurred_at, event_id, user_id, type, received_at, properties, message_id, source) \
         VALUES ($1, $2, $3, 'order_completed', $4, $5, $6, 'http')",
    )
    .bind(occurred_at)
    .bind(event_id)
    .bind(format!("cust-{index}"))
    .bind(occurred_at + Duration::seconds(1))
    .bind(properties)
    .bind(format!("msg-{index}"))
    .execute(pool)
    .await
    .expect("insert event");
    event_id
}

async fn insert_window_events(pool: &PgPool, window: CompactionWindow, count: usize) -> Vec<Uuid> {
    let mut ids = Vec::with_capacity(count);
    for index in 0..count {
        let occurred_at = window.window_start + Duration::seconds(index as i64 + 1);
        let properties = json!({"index": index, "plan": if index == 0 { "pro" } else { "free" }});
        ids.push(insert_event(pool, occurred_at, properties, index).await);
    }
    ids
}

fn building_meta(block_id: Uuid, window: CompactionWindow, bytes: &[u8]) -> BlockMeta {
    BlockMeta {
        block_id,
        format_version: 1,
        writer_version: "0.1.0".to_string(),
        schema_fingerprint: [7u8; 32],
        promoted_version: 0,
        level: 0,
        window_start: window.window_start,
        window_end: window.window_end,
        row_count: 1,
        uncompressed_bytes: 16,
        compressed_bytes: bytes.len() as i64,
        codec: "parquet".to_string(),
        checksum_sha256: Sha256::digest(bytes).into(),
        stats: json!({"row_count": 1}),
        generation: 1,
    }
}

async fn stage_building_block(pool: &PgPool, window: CompactionWindow) -> Uuid {
    let repo = PgBlockRepo::new(pool.clone());
    let block_id = Uuid::now_v7();
    let bytes = b"orphan-block-payload".to_vec();
    let meta = building_meta(block_id, window, &bytes);
    let mut tx = pool.begin().await.expect("begin");
    repo.stage_block(&mut tx, &meta, &bytes)
        .await
        .expect("stage block");
    tx.commit().await.expect("commit stage");
    block_id
}

async fn seal_fresh(
    pool: &PgPool,
    config: CompactionConfig,
    window: CompactionWindow,
) -> Result<SealOutcome, CompactionError> {
    let compactor = Compactor::new(pool.clone(), config.clone())?;
    let compactor_outcome = compactor.enqueue_window(window).await?;
    assert!(matches!(
        compactor_outcome,
        open_engage_storage::compaction::EnqueueOutcome::Enqueued(_)
    ));
    let lease = compactor
        .claim_next()
        .await?
        .expect("claimed seal job lease");
    let sealer = Sealer::new(pool.clone(), config)?;
    sealer.seal_window(window, &lease).await
}

fn seal_report(outcome: SealOutcome) -> SealReport {
    match outcome {
        SealOutcome::Sealed(report) => report,
        other => panic!("expected Sealed outcome, got {other:?}"),
    }
}

async fn expire_job_lease(pool: &PgPool, job_id: Uuid) {
    sqlx::query(
        "UPDATE ops.compaction_jobs \
            SET lease_until = clock_timestamp() - interval '1 second' \
          WHERE job_id = $1",
    )
    .bind(job_id)
    .execute(pool)
    .await
    .expect("expire lease");
}

async fn table_count(pool: &PgPool, table: &str) -> i64 {
    sqlx::query_scalar(&format!("SELECT count(*)::bigint FROM {table}"))
        .fetch_one(pool)
        .await
        .expect("count rows")
}

async fn unmarked_events(pool: &PgPool, window: CompactionWindow) -> Vec<Uuid> {
    sqlx::query_scalar(
        "SELECT event_id FROM events.events \
          WHERE occurred_at >= $1 AND occurred_at < $2 AND compacted_seq IS NULL \
          ORDER BY occurred_at, event_id",
    )
    .bind(window.window_start)
    .bind(window.window_end)
    .fetch_all(pool)
    .await
    .expect("unmarked events")
}

async fn visible_events(pool: &PgPool) -> BTreeSet<Uuid> {
    let repo = PgBlockRepo::new(pool.clone());
    let blocks = repo
        .visible_blocks(&ReadSnapshot::latest("dataset"))
        .await
        .expect("visible blocks");
    let mut ids = BTreeSet::new();
    let mut total = 0;
    for meta in blocks {
        let record = repo.load_block(meta.block_id).await.expect("load block");
        let events = decode_block_events(&record.data).expect("decode block");
        total += events.len();
        for event in events {
            ids.insert(event.event_id.as_uuid());
        }
    }
    assert_eq!(
        total,
        ids.len(),
        "visible blocks must not duplicate event ids"
    );
    ids
}

async fn assert_cutoff_is_conservative(
    pool: &PgPool,
) -> Result<Option<DateTime<Utc>>, Box<dyn Error>> {
    let cutoff: Option<DateTime<Utc>> = sqlx::query_scalar(
        "SELECT cutoff FROM events.block_manifest \
          WHERE scope = 'dataset' ORDER BY epoch DESC LIMIT 1",
    )
    .fetch_optional(pool)
    .await?;
    if let Some(cutoff) = cutoff {
        let unretired_below: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM events.events \
              WHERE occurred_at < $1 AND compacted_seq IS NULL",
        )
        .bind(cutoff)
        .fetch_one(pool)
        .await?;
        assert_eq!(
            unretired_below, 0,
            "manifest cutoff {cutoff} must not exclude unretired log rows"
        );
    }
    Ok(cutoff)
}

/// Hybrid reader contract: latest manifest visible blocks plus log rows that are
/// either at/after the manifest cutoff or still unretired (`compacted_seq IS NULL`),
/// deduplicated by event id. Late rows after cutoff stay visible via the marker.
async fn hybrid_reader_events(
    pool: &PgPool,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
) -> Result<BTreeSet<Uuid>, Box<dyn Error>> {
    let repo = PgBlockRepo::new(pool.clone());
    let mut tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *tx)
        .await?;
    let cutoff: Option<DateTime<Utc>> = sqlx::query_scalar(
        "SELECT cutoff FROM events.block_manifest \
          WHERE scope = 'dataset' ORDER BY epoch DESC LIMIT 1",
    )
    .fetch_optional(&mut *tx)
    .await?;
    let visible_meta = repo
        .visible_blocks_in(&mut tx, &ReadSnapshot::latest("dataset"))
        .await?;
    let log_ids: Vec<Uuid> = sqlx::query_scalar(
        "SELECT event_id FROM events.events \
          WHERE occurred_at >= $1 AND occurred_at < $2 \
            AND ($3::timestamptz IS NULL \
                 OR occurred_at >= $3 \
                 OR compacted_seq IS NULL)",
    )
    .bind(from)
    .bind(to)
    .bind(cutoff)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    let mut ids: BTreeSet<Uuid> = log_ids.into_iter().collect();
    for meta in visible_meta {
        let record = repo.load_block(meta.block_id).await?;
        for event in decode_block_events(&record.data)? {
            ids.insert(event.event_id.as_uuid());
        }
    }
    Ok(ids)
}

async fn poll_until<F, Fut>(mut predicate: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + StdDuration::from_secs(10);
    while tokio::time::Instant::now() < deadline {
        if predicate().await {
            return true;
        }
        tokio::time::sleep(StdDuration::from_millis(20)).await;
    }
    false
}

#[test]
fn window_budget_and_config_validation() {
    let end = Utc.timestamp_opt(1_800_000_000, 0).single().unwrap();
    let invalid = CompactionWindow::new(end, end - Duration::seconds(1)).unwrap_err();
    assert_eq!(invalid.code(), "compaction.invalid_window");
    assert!(!invalid.is_retryable());

    let zero_budget = CompactionBudget::new(0).unwrap_err();
    assert!(zero_budget.to_string().contains("compaction"));
    assert!(CompactionBudget::new(1).is_ok());
    assert!(CompactionBudget::new(1_001).is_err());

    let base = CompactionConfig::default();
    assert_eq!(
        base.window_width,
        Duration::seconds(DEFAULT_WINDOW_WIDTH_SECONDS)
    );
    assert!(base.validate().is_ok());
    let invalid_configs = vec![
        CompactionConfig {
            window_width: Duration::zero(),
            ..base.clone()
        },
        CompactionConfig {
            lease_ttl: Duration::zero(),
            ..base.clone()
        },
        CompactionConfig {
            max_attempts: 0,
            ..base.clone()
        },
        CompactionConfig {
            max_rows_per_block: 0,
            ..base.clone()
        },
        CompactionConfig {
            max_block_bytes: 0,
            ..base.clone()
        },
        CompactionConfig {
            cleanup_batch_rows: 0,
            ..base.clone()
        },
        CompactionConfig {
            sweep_limit: 0,
            ..base.clone()
        },
        CompactionConfig {
            headroom_reserve_fraction: 1.5,
            ..base.clone()
        },
        CompactionConfig {
            headroom_reserve_fraction: f64::NAN,
            ..base.clone()
        },
        CompactionConfig {
            headroom_path: String::new(),
            ..base.clone()
        },
        CompactionConfig {
            max_jobs_per_run: 0,
            ..base.clone()
        },
        CompactionConfig {
            window_width: Duration::days(367),
            ..base.clone()
        },
        CompactionConfig {
            seal_delay: Duration::hours(25),
            ..base.clone()
        },
        CompactionConfig {
            lease_ttl: Duration::hours(25),
            ..base.clone()
        },
        CompactionConfig {
            retry_backoff: Duration::hours(25),
            ..base.clone()
        },
        CompactionConfig {
            defer_delay: Duration::hours(25),
            ..base.clone()
        },
        CompactionConfig {
            max_attempts: 101,
            ..base.clone()
        },
        CompactionConfig {
            max_rows_per_block: 1_000_001,
            ..base.clone()
        },
        CompactionConfig {
            max_uncompressed_bytes: 1024 * 1024 * 1024 + 1,
            ..base.clone()
        },
        CompactionConfig {
            cleanup_batch_rows: 100_001,
            ..base.clone()
        },
        CompactionConfig {
            orphan_grace: Duration::days(8),
            ..base.clone()
        },
        CompactionConfig {
            sweep_limit: 10_001,
            ..base.clone()
        },
        CompactionConfig {
            max_jobs_per_run: 1_001,
            ..base.clone()
        },
    ];
    for config in invalid_configs {
        let error = config.validate().unwrap_err();
        assert!(!error.code().is_empty());
    }
}

#[test]
fn headroom_policy_boundaries_and_logical_checksum() {
    let hr = Headroom {
        free_bytes: 100,
        usable_bytes: 1000,
    };
    assert!(!should_defer(hr, 0, 0.1));
    assert!(should_defer(
        Headroom {
            free_bytes: 99,
            usable_bytes: 1000
        },
        0,
        0.1
    ));
    assert!(!should_defer(
        Headroom {
            free_bytes: 150,
            usable_bytes: 1000
        },
        50,
        0.1
    ));
    assert!(should_defer(
        Headroom {
            free_bytes: 149,
            usable_bytes: 1000
        },
        50,
        0.1
    ));
    assert!(should_defer(
        Headroom {
            free_bytes: 999,
            usable_bytes: 1000
        },
        0,
        1.0
    ));
    assert!(!should_defer(
        Headroom {
            free_bytes: 1000,
            usable_bytes: 1000
        },
        0,
        1.0
    ));
    let measured = headroom(".").expect("statvfs headroom");
    assert!(measured.usable_bytes > 0);
    assert!(measured.free_bytes > 0);

    let event = |index: u64| EventEnvelope {
        event_id: EventId::try_new(&format!("019b7f4e-2f3a-7c8b-9a10-{index:012x}")).unwrap(),
        occurred_at: Utc
            .timestamp_opt(1_800_000_000 + index as i64, 0)
            .single()
            .unwrap(),
        received_at: Utc
            .timestamp_opt(1_800_000_100 + index as i64, 0)
            .single()
            .unwrap(),
        event_type: EventType::try_new("order_completed").unwrap(),
        subject: SubjectRef {
            customer_id: Some(CustomerId::try_new("cust-1").unwrap()),
            external_id: None,
            anonymous_id: None,
        },
        message_id: Some(MessageId::try_new("msg-1").unwrap()),
        schema_version: 0,
        format_version: 1,
        properties: canonicalize(&json!({"plan": "pro", "index": index})).unwrap(),
        source: EventSource::Http,
        ingest_seq: Some(IngestSeq(1)),
    };
    let a = event(1);
    let b = event(2);
    let checksum_order_1 = logical_checksum(&[a.clone(), b.clone()]).unwrap();
    let checksum_order_2 = logical_checksum(&[b.clone(), a.clone()]).unwrap();
    assert_eq!(checksum_order_1, checksum_order_2);
    assert_eq!(checksum_order_1.len(), 64);
    let mut mutated = a.clone();
    mutated.properties = canonicalize(&json!({"plan": "enterprise", "index": 1})).unwrap();
    assert_ne!(checksum_order_1, logical_checksum(&[mutated, b]).unwrap());

    let corrupt = decode_block_events(b"not-a-parquet-block").unwrap_err();
    assert!(matches!(corrupt, CompactionError::Corrupt { .. }));
    assert!(!corrupt.is_retryable());
}

#[tokio::test]
async fn seal_window_commits_manifest_then_retires_rows_and_preserves_multiset() -> TestResult {
    with_db(async move |pool| {
        let window = past_window(2);
        let expected_ids = insert_window_events(&pool, window, 4).await;
        let expected: BTreeSet<Uuid> = expected_ids.iter().copied().collect();
        PromotedProperties::new(pool.clone())
            .register(&PromotedPropertyDef {
                event_type: "*".to_string(),
                name: "promoted_plan".to_string(),
                path: vec!["plan".to_string()],
                data_type: PromotedType::Utf8,
                version: 1,
                position: 0,
                active: true,
            })
            .await?;

        let config = test_config();
        let compactor = Compactor::new(pool.clone(), config.clone())?;
        let job_id = match compactor.enqueue_window(window).await? {
            open_engage_storage::compaction::EnqueueOutcome::Enqueued(job_id) => job_id,
            other => panic!("expected Enqueued, got {other:?}"),
        };
        let lease = compactor.claim_next().await?.expect("claimed lease");
        assert_eq!(lease.job_id, job_id);
        assert_eq!(lease.window, window);
        assert_eq!(lease.fencing_token, 1);
        let sealer = Sealer::new(pool.clone(), config)?;
        let outcome = sealer.seal_window(window, &lease).await?;
        let report = seal_report(outcome);

        assert_eq!(report.job_id, job_id);
        assert_eq!(report.window, window);
        assert_eq!(report.generation, 1);
        assert_eq!(report.manifest_epoch, 1);
        assert_eq!(report.row_count, 4);
        assert_eq!(report.output_block_ids.len(), 2);
        assert!(report.logical_input_bytes > 0);
        assert!(report.bytes_written > 0);
        assert_eq!(report.wal_bytes, report.bytes_written);
        assert_eq!(
            report.bytes_read,
            report.logical_input_bytes + report.bytes_written
        );
        assert_eq!(report.temp_bytes_peak, 0);
        assert_eq!(report.cleanup_batches, 4);
        assert_eq!(report.rows_marked, 4);
        assert_eq!(report.logical_checksum.len(), 64);

        // Manifest visibility: two ready blocks, contiguous cumulative ordering.
        let repo = PgBlockRepo::new(pool.clone());
        let snapshot = repo
            .visible_blocks(&ReadSnapshot::latest("dataset"))
            .await?;
        let visible_ids: Vec<Uuid> = snapshot.iter().map(|meta| meta.block_id).collect();
        assert_eq!(visible_ids, report.output_block_ids);
        for meta in &snapshot {
            let record = repo.load_block(meta.block_id).await?;
            assert_eq!(record.state, BlockState::Ready);
            assert_eq!(record.meta.window_start, window.window_start);
            assert_eq!(record.meta.window_end, window.window_end);
            assert_eq!(record.meta.generation, 1);
            assert_eq!(record.meta.codec, "parquet");
            assert!(record.meta.stats.is_object());
            let inspected = BlockCodecV1.inspect(&record.data)?;
            assert_eq!(inspected.promoted_version, 1);
            assert!(inspected
                .promoted_schema
                .columns
                .iter()
                .any(|column| column.name == "promoted_plan"));
            let decoded = decode_block_events(&record.data)?;
            assert_eq!(decoded.len() as i64, record.meta.row_count);
        }
        let visible = visible_events(&pool).await;
        assert_eq!(visible, expected);
        assert!(unmarked_events(&pool, window).await.is_empty());

        // Promoted column extraction is present on the encoded block.
        let first = repo.load_block(report.output_block_ids[0]).await?;
        let stream = BlockCodecV1.read(
            &first.data,
            &ColumnProjection::Columns(vec!["promoted_plan".to_string()]),
            None,
        )?;
        let mut promoted_values = Vec::new();
        for batch in stream {
            let batch = batch?;
            let array = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .expect("promoted_plan string column");
            for row in 0..array.len() {
                if !array.is_null(row) {
                    promoted_values.push(array.value(row).to_string());
                }
            }
        }
        assert!(
            promoted_values.contains(&"pro".to_string()),
            "promoted value missing: {promoted_values:?}"
        );

        // Log retirement markers and window/job state.
        let marked: Vec<(i64, Option<DateTime<Utc>>, Uuid)> = sqlx::query_as(
            "SELECT compacted_seq, compacted_at, event_id FROM events.events \
              WHERE occurred_at >= $1 AND occurred_at < $2",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .fetch_all(&pool)
        .await?;
        assert_eq!(marked.len(), 4);
        for (seq, at, id) in marked {
            assert_eq!(seq, 1);
            assert!(at.is_some());
            assert!(expected.contains(&id));
        }

        let job = sqlx::query(
            "SELECT status, attempt, fencing_token, lease_id, lease_until, bytes_read, \
                    bytes_written, wal_bytes, temp_bytes_peak, rows_in, rows_out, \
                    output_block_id, last_error, result \
               FROM ops.compaction_jobs WHERE job_id = $1",
        )
        .bind(job_id)
        .fetch_one(&pool)
        .await?;
        let status: String = job.try_get("status")?;
        assert_eq!(status, "completed");
        assert_eq!(job.try_get::<i32, _>("attempt")?, 1);
        assert_eq!(job.try_get::<i64, _>("fencing_token")?, 1);
        assert_eq!(job.try_get::<Option<Uuid>, _>("lease_id")?, None);
        assert_eq!(
            job.try_get::<Option<DateTime<Utc>>, _>("lease_until")?,
            None
        );
        assert_eq!(job.try_get::<i64, _>("bytes_read")?, report.bytes_read);
        assert_eq!(
            job.try_get::<i64, _>("bytes_written")?,
            report.bytes_written
        );
        assert_eq!(job.try_get::<i64, _>("wal_bytes")?, report.wal_bytes);
        assert_eq!(job.try_get::<i64, _>("temp_bytes_peak")?, 0);
        assert_eq!(job.try_get::<i64, _>("rows_in")?, 4);
        assert_eq!(job.try_get::<i64, _>("rows_out")?, 4);
        assert_eq!(
            job.try_get::<Option<Uuid>, _>("output_block_id")?,
            Some(report.output_block_ids[0])
        );
        assert_eq!(job.try_get::<Option<String>, _>("last_error")?, None);
        let result: Value = job.try_get("result")?;
        assert_eq!(result["phase"], "completed");
        assert_eq!(result["manifest_epoch"], 1);
        assert_eq!(result["row_count"], 4);

        let window_row = sqlx::query(
            "SELECT state, generation, visible_manifest_rev, sealed_rows, sealed_bytes \
               FROM events.compaction_windows \
              WHERE window_start = $1 AND window_end = $2 AND tenant_id IS NULL",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .fetch_one(&pool)
        .await?;
        assert_eq!(window_row.try_get::<String, _>("state")?, "sealed");
        assert_eq!(window_row.try_get::<i32, _>("generation")?, 1);
        assert_eq!(window_row.try_get::<i64, _>("visible_manifest_rev")?, 1);
        assert_eq!(window_row.try_get::<i64, _>("sealed_rows")?, 4);
        assert_eq!(
            window_row.try_get::<i64, _>("sealed_bytes")?,
            report.bytes_written
        );

        // Storage metrics from committed state.
        let jobs = storage_metrics::compaction_job_counts(&pool).await?;
        assert!(jobs
            .iter()
            .all(|(_, pending, dead)| *pending == 0 && *dead == 0));
        let amplification = storage_metrics::compaction_amplification(&pool).await?;
        assert_eq!(amplification.input_bytes, report.logical_input_bytes);
        assert_eq!(amplification.output_bytes, report.bytes_written);
        assert_eq!(amplification.wal_bytes, report.wal_bytes);
        assert_eq!(amplification.temp_bytes_peak, 0);
        let expected_read = report.bytes_read as f64 / report.logical_input_bytes as f64;
        let expected_write =
            (report.bytes_written + report.wal_bytes) as f64 / report.logical_input_bytes as f64;
        assert!((amplification.read_amplification - expected_read).abs() < 1e-9);
        assert!((amplification.write_amplification - expected_write).abs() < 1e-9);
        let levels = storage_metrics::compaction_block_counts_by_level(&pool).await?;
        assert_eq!(levels, vec![(0, 2)]);
        let (unsealed, lag) = storage_metrics::compaction_window_stats(&pool, 3600).await?;
        assert_eq!(unsealed, 0);
        assert_eq!(lag, 0.0);
        assert!(storage_metrics::compaction_deferred_counts(&pool)
            .await?
            .is_empty());
        Ok(())
    })
    .await
}

#[tokio::test]
async fn resume_after_manifest_commit_retires_remaining_rows_without_new_manifest() -> TestResult {
    with_db(async move |pool| {
        let window = past_window(2);
        let ids = insert_window_events(&pool, window, 3).await;
        let config = test_config();
        let report = seal_report(seal_fresh(&pool, config.clone(), window).await?);
        assert_eq!(report.manifest_epoch, 1);
        assert_eq!(report.output_block_ids.len(), 2);
        let job_id = report.job_id;

        // Simulate crash after manifest commit before cleanup: rows unmarked, job
        // still active with an expired lease and manifest_committed phase.
        sqlx::query(
            "UPDATE events.events SET compacted_seq = NULL, compacted_at = NULL \
              WHERE occurred_at >= $1 AND occurred_at < $2",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .execute(&pool)
        .await?;
        let stale_lease = Uuid::now_v7();
        sqlx::query(
            "UPDATE ops.compaction_jobs \
                SET status = 'manifest_committed', lease_id = $2, \
                    lease_until = clock_timestamp() - interval '1 second', \
                    result = jsonb_set(result, '{phase}', '\"manifest_committed\"') \
              WHERE job_id = $1",
        )
        .bind(job_id)
        .bind(stale_lease)
        .execute(&pool)
        .await?;
        let unmarked_after_unmark: BTreeSet<Uuid> = unmarked_events(&pool, window).await.into_iter().collect();
        assert_eq!(unmarked_after_unmark, ids.iter().copied().collect());

        let compactor = Compactor::new(pool.clone(), config.clone())?;
        let lease2 = compactor.claim_next().await?.expect("reclaimed lease");
        assert_eq!(lease2.job_id, job_id);
        assert_eq!(lease2.fencing_token, 2);
        let sealer = Sealer::new(pool.clone(), config)?;
        let resumed = seal_report(sealer.seal_window(window, &lease2).await?);
        assert_eq!(resumed.manifest_epoch, report.manifest_epoch);
        assert_eq!(resumed.output_block_ids, report.output_block_ids);
        assert_eq!(resumed.row_count, 3);
        assert_eq!(resumed.logical_checksum, report.logical_checksum);
        assert_eq!(resumed.cleanup_batches, 3);
        assert_eq!(resumed.rows_marked, 3);
        assert_eq!(table_count(&pool, "events.block_manifest").await, 1);
        assert_eq!(table_count(&pool, "events.event_blocks").await, 2);
        assert!(unmarked_events(&pool, window).await.is_empty());
        let marked_seq: Vec<i64> = sqlx::query_scalar(
            "SELECT compacted_seq FROM events.events \
              WHERE occurred_at >= $1 AND occurred_at < $2",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .fetch_all(&pool)
        .await?;
        assert_eq!(marked_seq, vec![1, 1, 1]);

        let job = sqlx::query(
            "SELECT status, attempt, fencing_token, lease_id FROM ops.compaction_jobs WHERE job_id = $1",
        )
        .bind(job_id)
        .fetch_one(&pool)
        .await?;
        assert_eq!(job.try_get::<String, _>("status")?, "completed");
        assert_eq!(job.try_get::<i32, _>("attempt")?, 2);
        assert_eq!(job.try_get::<i64, _>("fencing_token")?, 2);
        assert_eq!(job.try_get::<Option<Uuid>, _>("lease_id")?, None);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn crash_before_manifest_leaves_no_visible_state_and_resumes_from_log() -> TestResult {
    with_db(async move |pool| {
        let window = past_window(2);
        let expected_ids = insert_window_events(&pool, window, 2).await;
        let expected: BTreeSet<Uuid> = expected_ids.iter().copied().collect();

        // Simulate crash after block staging/before manifest: one building block
        // not referenced by any manifest, plus an expired claimed job.
        let orphan_id = stage_building_block(&pool, window).await;
        let config = test_config();
        let compactor = Compactor::new(pool.clone(), config.clone())?;
        let job_id = match compactor.enqueue_window(window).await? {
            open_engage_storage::compaction::EnqueueOutcome::Enqueued(id) => id,
            other => panic!("expected Enqueued, got {other:?}"),
        };
        let old_lease = compactor.claim_next().await?.expect("first lease");
        expire_job_lease(&pool, job_id).await;

        // Old building block is old enough to be eligible for orphan GC.
        sqlx::query(
            "UPDATE events.event_blocks SET created_at = clock_timestamp() - interval '2 hours' \
              WHERE block_id = $1",
        )
        .bind(orphan_id)
        .execute(&pool)
        .await?;

        let rescued = compactor.claim_next().await?.expect("reclaimed lease");
        assert_eq!(rescued.job_id, job_id);
        assert_eq!(rescued.fencing_token, 2);
        assert_ne!(rescued.lease_id, old_lease.lease_id);
        let sealer = Sealer::new(pool.clone(), config)?;
        let report = seal_report(sealer.seal_window(window, &rescued).await?);
        assert_eq!(report.manifest_epoch, 1);
        assert_eq!(report.output_block_ids.len(), 1);
        assert_ne!(report.output_block_ids[0], orphan_id);
        let visible = visible_events(&pool).await;
        assert_eq!(visible, expected);
        assert!(unmarked_events(&pool, window).await.is_empty());

        // The orphan building block is not visible and is removed by GC.
        let orphan_state: String =
            sqlx::query_scalar("SELECT state FROM events.event_blocks WHERE block_id = $1")
                .bind(orphan_id)
                .fetch_one(&pool)
                .await?;
        assert_eq!(orphan_state, "building");
        assert_eq!(compactor.sweep_orphans().await?, 1);
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*)::bigint FROM events.event_blocks WHERE block_id = $1"
            )
            .bind(orphan_id)
            .fetch_one(&pool)
            .await?,
            0
        );
        assert_eq!(compactor.sweep_orphans().await?, 0);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn orphan_sweeper_bounds_deletes_and_protects_referenced_or_leased_blocks() -> TestResult {
    with_db(async move |pool| {
        let window = past_window(2);
        let other_window = past_window(3);
        let old_a = stage_building_block(&pool, window).await;
        let old_b = stage_building_block(&pool, window).await;
        let recent = stage_building_block(&pool, window).await;
        let referenced = stage_building_block(&pool, window).await;
        let leased = stage_building_block(&pool, other_window).await;
        sqlx::query(
            "UPDATE events.event_blocks SET created_at = clock_timestamp() - interval '2 hours' \
              WHERE block_id = ANY($1::uuid[])",
        )
        .bind(vec![old_a, old_b, referenced, leased])
        .execute(&pool)
        .await?;
        sqlx::query(
            "INSERT INTO events.block_manifest \
               (scope, epoch, window_start, window_end, visible_blocks, cutoff, notes) \
             VALUES ('legacy-orphan', 1, $1, $2, ARRAY[$3]::uuid[], $2, '{}'::jsonb)",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .bind(referenced)
        .execute(&pool)
        .await?;
        let lease_id = Uuid::now_v7();
        sqlx::query(
            "INSERT INTO ops.compaction_jobs \
               (kind, tenant_id, window_start, window_end, level, status, lease_id, lease_until, attempt) \
             VALUES ('seal', NULL, $1, $2, 0, 'claimed', $3, \
                     clock_timestamp() + interval '1 hour', 1)",
        )
        .bind(other_window.window_start)
        .bind(other_window.window_end)
        .bind(lease_id)
        .execute(&pool)
        .await?;

        let mut config = test_config();
        config.sweep_limit = 1;
        let compactor = Compactor::new(pool.clone(), config)?;
        assert_eq!(compactor.sweep_orphans().await?, 1);
        assert_eq!(compactor.sweep_orphans().await?, 1);
        assert_eq!(compactor.sweep_orphans().await?, 0);
        let remaining: Vec<Uuid> = sqlx::query_scalar(
            "SELECT block_id FROM events.event_blocks \
              WHERE block_id = ANY($1::uuid[]) ORDER BY block_id",
        )
        .bind(vec![old_a, old_b, recent, referenced, leased])
        .fetch_all(&pool)
        .await?;
        let remaining: BTreeSet<Uuid> = remaining.into_iter().collect();
        assert!(remaining.contains(&recent));
        assert!(remaining.contains(&referenced));
        assert!(remaining.contains(&leased));
        assert_eq!(remaining.len(), 3);
        let states: Vec<String> = sqlx::query_scalar(
            "SELECT state FROM events.event_blocks WHERE block_id = ANY($1::uuid[])",
        )
        .bind(vec![recent, referenced, leased])
        .fetch_all(&pool)
        .await?;
        assert!(states.iter().all(|state| state == "building"));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn stale_sealer_is_fenced_and_reclaimed_lease_seals() -> TestResult {
    with_db(async move |pool| {
        let window = past_window(2);
        let _ids = insert_window_events(&pool, window, 2).await;
        let config = test_config();
        let compactor = Compactor::new(pool.clone(), config.clone())?;
        let job_id = match compactor.enqueue_window(window).await? {
            open_engage_storage::compaction::EnqueueOutcome::Enqueued(id) => id,
            other => panic!("expected Enqueued, got {other:?}"),
        };
        let lease1 = compactor.claim_next().await?.expect("lease 1");
        assert_eq!(lease1.fencing_token, 1);
        expire_job_lease(&pool, job_id).await;
        let lease2 = compactor.claim_next().await?.expect("lease 2");
        assert_eq!(lease2.job_id, job_id);
        assert_eq!(lease2.fencing_token, 2);
        assert_ne!(lease2.lease_id, lease1.lease_id);

        let sealer = Sealer::new(pool.clone(), config)?;
        let stale = sealer
            .seal_window(window, &lease1)
            .await
            .expect_err("stale lease must be rejected");
        assert_eq!(stale.code(), "compaction.stale_lease");
        assert!(!stale.is_retryable());
        assert_eq!(table_count(&pool, "events.event_blocks").await, 0);
        assert_eq!(table_count(&pool, "events.block_manifest").await, 0);
        assert_eq!(unmarked_events(&pool, window).await.len(), 2);
        let job = sqlx::query(
            "SELECT status, attempt, fencing_token, lease_id FROM ops.compaction_jobs WHERE job_id = $1",
        )
        .bind(job_id)
        .fetch_one(&pool)
        .await?;
        assert_eq!(job.try_get::<String, _>("status")?, "claimed");
        assert_eq!(job.try_get::<i32, _>("attempt")?, 2);
        assert_eq!(job.try_get::<i64, _>("fencing_token")?, 2);
        assert_eq!(job.try_get::<Option<Uuid>, _>("lease_id")?, Some(lease2.lease_id));

        let report = seal_report(sealer.seal_window(window, &lease2).await?);
        assert_eq!(report.manifest_epoch, 1);
        assert_eq!(report.row_count, 2);
        assert_eq!(report.rows_marked, 2);
        assert!(unmarked_events(&pool, window).await.is_empty());
        assert_eq!(table_count(&pool, "events.block_manifest").await, 1);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn concurrent_compactors_seal_closed_window_once() -> TestResult {
    with_db(async move |pool| {
        let window = past_window(2);
        let _ids = insert_window_events(&pool, window, 3).await;
        let mut config = test_config();
        config.window_width = Duration::hours(1);
        config.seal_delay = Duration::zero();
        config.max_jobs_per_run = 1;
        let c1 = Compactor::new(pool.clone(), config.clone())?;
        let c2 = Compactor::new(pool.clone(), config.clone())?;
        let budget = CompactionBudget::new(1)?;
        let (r1, r2) = tokio::join!(c1.run_once(budget), c2.run_once(budget));
        let r1 = r1?;
        let r2 = r2?;
        assert_eq!(r1.sealed + r2.sealed, 1, "single-writer seal expected");
        assert_eq!(r1.enqueued + r2.enqueued, 1);
        assert_eq!(table_count(&pool, "events.block_manifest").await, 1);
        assert_eq!(table_count(&pool, "events.event_blocks").await, 2);
        assert_eq!(table_count(&pool, "ops.compaction_jobs").await, 1);
        assert!(unmarked_events(&pool, window).await.is_empty());
        Ok(())
    })
    .await
}

#[tokio::test]
async fn concurrent_reader_sees_no_duplicates_or_missing_events_during_cleanup() -> TestResult {
    with_db(async move |pool| {
        let window = past_window(2);
        let expected_ids = insert_window_events(&pool, window, 4).await;
        let expected: BTreeSet<Uuid> = expected_ids.iter().copied().collect();
        let config = test_config();
        let compactor = Compactor::new(pool.clone(), config.clone())?;
        let outcome = compactor.enqueue_window(window).await?;
        assert!(matches!(
            outcome,
            open_engage_storage::compaction::EnqueueOutcome::Enqueued(_)
        ));
        let lease = compactor.claim_next().await?.expect("lease");

        // Hold the earliest source row so the first cleanup batch blocks.
        let mut lock_tx = pool.begin().await?;
        let locked: Uuid = sqlx::query_scalar(
            "SELECT event_id FROM events.events \
              WHERE occurred_at >= $1 AND occurred_at < $2 \
              ORDER BY occurred_at, event_id LIMIT 1 FOR UPDATE",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .fetch_one(&mut *lock_tx)
        .await?;
        assert!(expected.contains(&locked));

        let sealer = Sealer::new(pool.clone(), config)?;
        let task = tokio::spawn(async move { sealer.seal_window(window, &lease).await });

        let pool_poll = pool.clone();
        let blocked = poll_until(|| {
            let pool = pool_poll.clone();
            async move {
                let manifests: i64 = sqlx::query_scalar(
                    "SELECT count(*)::bigint FROM events.block_manifest WHERE scope = 'dataset'",
                )
                .fetch_one(&pool)
                .await
                .unwrap_or(0);
                let waiting: i64 =
                    sqlx::query_scalar("SELECT count(*)::bigint FROM pg_locks WHERE NOT granted")
                        .fetch_one(&pool)
                        .await
                        .unwrap_or(0);
                manifests == 1 && waiting > 0
            }
        })
        .await;
        assert!(blocked, "cleanup must block behind the locked source row");

        // Manifest is visible while source rows are still unmarked: reader unions
        // block events with unmarked log rows and dedupes by event_id.
        let repo = PgBlockRepo::new(pool.clone());
        let mut reader = pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *reader)
            .await?;
        let visible_meta = repo
            .visible_blocks_in(&mut reader, &ReadSnapshot::latest("dataset"))
            .await?;
        assert_eq!(visible_meta.len(), 2);
        let unmarked_in_reader: Vec<Uuid> = sqlx::query_scalar(
            "SELECT event_id FROM events.events \
              WHERE occurred_at >= $1 AND occurred_at < $2 AND compacted_seq IS NULL",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .fetch_all(&mut *reader)
        .await?;
        reader.commit().await?;

        let mut union: BTreeSet<Uuid> = unmarked_in_reader.into_iter().collect();
        for meta in visible_meta {
            let record = repo.load_block(meta.block_id).await?;
            for event in decode_block_events(&record.data)? {
                union.insert(event.event_id.as_uuid());
            }
        }
        assert_eq!(union, expected);
        assert_eq!(union.len(), 4);

        // Release the row lock; cleanup finishes and the final view stays exact.
        lock_tx.rollback().await?;
        let outcome = tokio::time::timeout(StdDuration::from_secs(10), task)
            .await
            .expect("sealer finished")
            .expect("sealer task panicked")?;
        let report = seal_report(outcome);
        assert_eq!(report.manifest_epoch, 1);
        assert_eq!(report.rows_marked, 4);
        assert_eq!(report.cleanup_batches, 4);
        assert!(unmarked_events(&pool, window).await.is_empty());
        assert_eq!(visible_events(&pool).await, expected);
        let visible_log_rows: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM events.events \
              WHERE occurred_at >= $1 AND occurred_at < $2 AND compacted_seq IS NULL",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .fetch_one(&pool)
        .await?;
        assert_eq!(visible_log_rows, 0);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn reconciliation_mismatch_fails_loudly_and_marks_no_rows() -> TestResult {
    with_db(async move |pool| {
        let window = past_window(2);
        let _ids = insert_window_events(&pool, window, 2).await;
        let config = test_config();
        let report = seal_report(seal_fresh(&pool, config.clone(), window).await?);
        sqlx::query(
            "UPDATE events.events SET compacted_seq = NULL, compacted_at = NULL \
              WHERE occurred_at >= $1 AND occurred_at < $2",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .execute(&pool)
        .await?;
        let lease_id = Uuid::now_v7();
        sqlx::query(
            "UPDATE ops.compaction_jobs \
                SET status = 'manifest_committed', lease_id = $2, \
                    lease_until = clock_timestamp() - interval '1 second', \
                    result = jsonb_set(jsonb_set(result, '{phase}', '\"manifest_committed\"'), \
                                       '{logical_checksum}', '\"tampered\"') \
              WHERE job_id = $1",
        )
        .bind(report.job_id)
        .bind(lease_id)
        .execute(&pool)
        .await?;
        let compactor = Compactor::new(pool.clone(), config.clone())?;
        let lease = compactor.claim_next().await?.expect("reclaimed lease");
        let sealer = Sealer::new(pool.clone(), config)?;
        let error = sealer
            .seal_window(window, &lease)
            .await
            .expect_err("checksum mismatch must fail");
        assert_eq!(error.code(), "compaction.reconciliation_failed");
        assert!(!error.is_retryable());
        assert_eq!(unmarked_events(&pool, window).await.len(), 2);
        let job = sqlx::query(
            "SELECT status, lease_id, last_error FROM ops.compaction_jobs WHERE job_id = $1",
        )
        .bind(report.job_id)
        .fetch_one(&pool)
        .await?;
        assert_eq!(job.try_get::<String, _>("status")?, "failed");
        assert_eq!(job.try_get::<Option<Uuid>, _>("lease_id")?, None);
        assert_eq!(
            job.try_get::<Option<String>, _>("last_error")?.as_deref(),
            Some("compaction.reconciliation_failed")
        );
        let failures = storage_metrics::compaction_failed_counts(&pool).await?;
        assert_eq!(
            failures,
            vec![(
                "seal".to_string(),
                "compaction.reconciliation_failed".to_string(),
                1
            )]
        );
        // Manifest remains readable even though reconciliation failed.
        assert_eq!(visible_events(&pool).await.len(), 2);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn corrupt_block_fails_loudly_and_marks_no_rows() -> TestResult {
    with_db(async move |pool| {
        let window = past_window(2);
        let _ids = insert_window_events(&pool, window, 2).await;
        let config = test_config();
        let report = seal_report(seal_fresh(&pool, config.clone(), window).await?);
        sqlx::query(
            "UPDATE events.events SET compacted_seq = NULL, compacted_at = NULL \
              WHERE occurred_at >= $1 AND occurred_at < $2",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .execute(&pool)
        .await?;
        let block_id = report.output_block_ids[0];
        sqlx::query(
            "UPDATE events.event_blocks \
                SET data = set_byte(data, 0, (get_byte(data, 0) + 1) % 256) \
              WHERE block_id = $1",
        )
        .bind(block_id)
        .execute(&pool)
        .await?;
        let lease_id = Uuid::now_v7();
        sqlx::query(
            "UPDATE ops.compaction_jobs \
                SET status = 'manifest_committed', lease_id = $2, \
                    lease_until = clock_timestamp() - interval '1 second', \
                    result = jsonb_set(result, '{phase}', '\"manifest_committed\"') \
              WHERE job_id = $1",
        )
        .bind(report.job_id)
        .bind(lease_id)
        .execute(&pool)
        .await?;
        let compactor = Compactor::new(pool.clone(), config.clone())?;
        let lease = compactor.claim_next().await?.expect("reclaimed lease");
        let sealer = Sealer::new(pool.clone(), config)?;
        let error = sealer
            .seal_window(window, &lease)
            .await
            .expect_err("corrupt block must fail");
        assert_eq!(error.code(), "block.checksum_mismatch");
        assert!(!error.is_retryable());
        assert!(matches!(error, CompactionError::Corrupt { .. }));
        assert_eq!(unmarked_events(&pool, window).await.len(), 2);
        let job =
            sqlx::query("SELECT status, last_error FROM ops.compaction_jobs WHERE job_id = $1")
                .bind(report.job_id)
                .fetch_one(&pool)
                .await?;
        assert_eq!(job.try_get::<String, _>("status")?, "failed");
        assert_eq!(
            job.try_get::<Option<String>, _>("last_error")?.as_deref(),
            Some("block.checksum_mismatch")
        );
        let repo = PgBlockRepo::new(pool.clone());
        let load_error = repo.load_block(block_id).await.expect_err("load must fail");
        assert!(matches!(load_error, BlockError::Corrupt { .. }));
        assert_eq!(load_error.code(), "block.checksum_mismatch");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn headroom_reserve_defers_job_and_releases_lease() -> TestResult {
    with_db(async move |pool| {
        let window = past_window(2);
        let _ids = insert_window_events(&pool, window, 2).await;
        let estimated_bytes: i64 = sqlx::query_scalar(
            "SELECT COALESCE(SUM(octet_length(properties::text) + 256), 0)::bigint \
               FROM events.events \
              WHERE occurred_at >= $1 AND occurred_at < $2 \
                AND compacted_seq IS NULL",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .fetch_one(&pool)
        .await?;
        let mut config = test_config();
        config.headroom_reserve_fraction = 1.0;
        config.defer_delay = Duration::seconds(60);
        let compactor = Compactor::new(pool.clone(), config.clone())?;
        let job_id = match compactor.enqueue_window(window).await? {
            open_engage_storage::compaction::EnqueueOutcome::Enqueued(id) => id,
            other => panic!("expected Enqueued, got {other:?}"),
        };
        let lease = compactor.claim_next().await?.expect("lease");
        let sealer = Sealer::new(pool.clone(), config)?;
        match sealer.seal_window(window, &lease).await? {
            SealOutcome::Deferred {
                job_id: deferred_job,
                window: deferred_window,
                reason,
                free_bytes,
                usable_bytes,
                peak_extra_bytes,
                reserve_bytes,
            } => {
                assert_eq!(deferred_job, job_id);
                assert_eq!(deferred_window, window);
                assert_eq!(reason, "headroom");
                assert!(usable_bytes > 0);
                assert!(free_bytes > 0);
                assert!(peak_extra_bytes > 0);
                assert_eq!(
                    peak_extra_bytes,
                    u64::try_from(estimated_bytes)? * 2,
                    "headroom approximation is 2x estimated row bytes"
                );
                assert_eq!(reserve_bytes, usable_bytes);
                assert!(free_bytes < peak_extra_bytes.saturating_add(usable_bytes));
            }
            other => panic!("expected Deferred, got {other:?}"),
        }
        assert_eq!(table_count(&pool, "events.event_blocks").await, 0);
        assert_eq!(table_count(&pool, "events.block_manifest").await, 0);
        assert_eq!(unmarked_events(&pool, window).await.len(), 2);
        let job = sqlx::query(
            "SELECT status, lease_id, lease_until, attempt, fencing_token, last_error, \
                    due_at > clock_timestamp() AS due_later, result \
               FROM ops.compaction_jobs WHERE job_id = $1",
        )
        .bind(job_id)
        .fetch_one(&pool)
        .await?;
        assert_eq!(job.try_get::<String, _>("status")?, "pending");
        assert_eq!(job.try_get::<Option<Uuid>, _>("lease_id")?, None);
        assert_eq!(
            job.try_get::<Option<DateTime<Utc>>, _>("lease_until")?,
            None
        );
        assert_eq!(job.try_get::<i32, _>("attempt")?, 0);
        assert_eq!(job.try_get::<i64, _>("fencing_token")?, 1);
        assert_eq!(
            job.try_get::<Option<String>, _>("last_error")?.as_deref(),
            Some("compaction.headroom_reserve")
        );
        assert!(job.try_get::<bool, _>("due_later")?);
        let result: Value = job.try_get("result")?;
        assert_eq!(result["deferrals"]["headroom"], 1);
        let state: String = sqlx::query_scalar(
            "SELECT state FROM events.compaction_windows \
              WHERE window_start = $1 AND window_end = $2 AND tenant_id IS NULL",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .fetch_one(&pool)
        .await?;
        assert_eq!(state, "sealable");
        let deferred = storage_metrics::compaction_deferred_counts(&pool).await?;
        assert_eq!(deferred, vec![("headroom".to_string(), 1)]);
        let jobs = storage_metrics::compaction_job_counts(&pool).await?;
        assert_eq!(jobs, vec![("seal".to_string(), 1, 0)]);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn empty_closed_window_seals_without_blocks_or_manifest() -> TestResult {
    with_db(async move |pool| {
        let window = past_window(2);
        let config = test_config();
        let compactor = Compactor::new(pool.clone(), config.clone())?;
        let job_id = match compactor.enqueue_window(window).await? {
            open_engage_storage::compaction::EnqueueOutcome::Enqueued(id) => id,
            other => panic!("expected Enqueued, got {other:?}"),
        };
        let lease = compactor.claim_next().await?.expect("lease");
        let sealer = Sealer::new(pool.clone(), config)?;
        match sealer.seal_window(window, &lease).await? {
            SealOutcome::Empty {
                job_id: empty_job,
                window: empty_window,
            } => {
                assert_eq!(empty_job, job_id);
                assert_eq!(empty_window, window);
            }
            other => panic!("expected Empty, got {other:?}"),
        }
        assert_eq!(table_count(&pool, "events.event_blocks").await, 0);
        assert_eq!(table_count(&pool, "events.block_manifest").await, 0);
        let job = sqlx::query(
            "SELECT status, lease_id, result FROM ops.compaction_jobs WHERE job_id = $1",
        )
        .bind(job_id)
        .fetch_one(&pool)
        .await?;
        assert_eq!(job.try_get::<String, _>("status")?, "completed");
        assert_eq!(job.try_get::<Option<Uuid>, _>("lease_id")?, None);
        let result: Value = job.try_get("result")?;
        assert_eq!(result["phase"], "completed");
        let state: String = sqlx::query_scalar(
            "SELECT state FROM events.compaction_windows \
              WHERE window_start = $1 AND window_end = $2 AND tenant_id IS NULL",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .fetch_one(&pool)
        .await?;
        assert_eq!(state, "sealed");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn scheduler_seals_closed_aligned_windows_with_cumulative_manifests() -> TestResult {
    with_db(async move |pool| {
        let now = Utc::now();
        let hour = aligned_hour_start(now);
        let closed_a = CompactionWindow::new(hour - Duration::hours(2), hour - Duration::hours(1))?;
        let closed_b = CompactionWindow::new(hour - Duration::hours(3), hour - Duration::hours(2))?;
        let open_window = CompactionWindow::new(hour, hour + Duration::hours(1))?;
        insert_window_events(&pool, closed_a, 2).await;
        // Current open window: events at `now` are inside [hour, hour+1h).
        let open_ids = [
            insert_event(&pool, now, json!({"index": 0}), 10).await,
            insert_event(&pool, now, json!({"index": 1}), 11).await,
        ];

        // Old orphan building block should be swept by run_once.
        let orphan = stage_building_block(&pool, closed_a).await;
        sqlx::query(
            "UPDATE events.event_blocks SET created_at = clock_timestamp() - interval '2 hours' \
              WHERE block_id = $1",
        )
        .bind(orphan)
        .execute(&pool)
        .await?;

        let (unsealed, lag) = storage_metrics::compaction_window_stats(&pool, 3600).await?;
        assert_eq!(unsealed, 1);
        assert!(lag > 0.0);

        let mut config = test_config();
        config.seal_delay = Duration::minutes(5);
        config.max_jobs_per_run = 10;
        let compactor = Compactor::new(pool.clone(), config)?;
        let budget = CompactionBudget::new(10)?;
        let run1 = compactor.run_once(budget).await?;
        assert_eq!(run1.swept_orphans, 1);
        assert_eq!(run1.enqueued, 1);
        assert_eq!(run1.claimed, 1);
        assert_eq!(run1.sealed, 1);
        assert_eq!(run1.empty, 0);
        assert_eq!(run1.already_sealed, 0);
        assert_eq!(run1.deferred, 0);
        assert_eq!(run1.outcomes.len(), 1);
        let report1 = match run1.outcomes.clone().into_iter().next().unwrap() {
            SealOutcome::Sealed(report) => report,
            other => panic!("expected Sealed, got {other:?}"),
        };
        assert_eq!(report1.window, closed_a);
        assert_eq!(report1.manifest_epoch, 1);
        assert_eq!(report1.output_block_ids.len(), 1);
        let (unsealed, lag) = storage_metrics::compaction_window_stats(&pool, 3600).await?;
        assert_eq!(unsealed, 0);
        assert_eq!(lag, 0.0);
        let open_unmarked: Vec<Uuid> = sqlx::query_scalar(
            "SELECT event_id FROM events.events \
              WHERE occurred_at >= $1 AND occurred_at < $2 AND compacted_seq IS NULL",
        )
        .bind(open_window.window_start)
        .bind(open_window.window_end)
        .fetch_all(&pool)
        .await?;
        assert_eq!(open_unmarked.len(), 2);
        assert!(open_ids.iter().all(|id| open_unmarked.contains(id)));

        // Second closed window commits a cumulative manifest containing both windows.
        insert_window_events(&pool, closed_b, 2).await;
        let run2 = compactor.run_once(budget).await?;
        assert_eq!(run2.enqueued, 1);
        assert_eq!(run2.sealed, 1);
        let report2 = match run2.outcomes.into_iter().next().unwrap() {
            SealOutcome::Sealed(report) => report,
            other => panic!("expected Sealed, got {other:?}"),
        };
        assert_eq!(report2.window, closed_b);
        assert_eq!(report2.manifest_epoch, 2);
        let mut combined = report1.output_block_ids.clone();
        combined.extend(report2.output_block_ids.iter().copied());
        let repo = PgBlockRepo::new(pool.clone());
        let visible = repo
            .visible_blocks(&ReadSnapshot::latest("dataset"))
            .await?;
        assert_eq!(
            visible.iter().map(|meta| meta.block_id).collect::<Vec<_>>(),
            combined
        );
        let levels = storage_metrics::compaction_block_counts_by_level(&pool).await?;
        assert_eq!(levels, vec![(0, 2)]);
        let two_unsealed: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM events.events \
              WHERE occurred_at >= $1 AND occurred_at < $2 AND compacted_seq IS NULL",
        )
        .bind(open_window.window_start)
        .bind(open_window.window_end)
        .fetch_one(&pool)
        .await?;
        assert_eq!(two_unsealed, 2);
        Ok(())
    })
    .await
}

#[test]
fn compaction_config_env_parsing_defaults_and_validation() {
    use open_engage_engine::maintenance::{compaction_config_from, compaction_enabled_from};

    let defaults = compaction_config_from(|_| None).expect("defaults");
    assert_eq!(defaults.window_width, Duration::hours(24));
    assert_eq!(defaults.seal_delay, Duration::minutes(5));
    assert_eq!(defaults.lease_ttl, Duration::minutes(5));
    assert_eq!(defaults.max_attempts, 5);
    assert_eq!(defaults.retry_backoff, Duration::seconds(30));
    assert_eq!(defaults.defer_delay, Duration::seconds(60));
    assert_eq!(defaults.max_rows_per_block, 10_000);
    assert_eq!(defaults.max_block_bytes, 256 * 1024 * 1024);
    assert_eq!(defaults.max_uncompressed_bytes, 256 * 1024 * 1024);
    assert_eq!(defaults.cleanup_batch_rows, 5_000);
    assert_eq!(defaults.orphan_grace, Duration::hours(1));
    assert_eq!(defaults.sweep_limit, 100);
    assert_eq!(defaults.headroom_reserve_fraction, 0.1);
    assert_eq!(defaults.headroom_path, ".");
    assert_eq!(defaults.max_jobs_per_run, 10);
    assert_eq!(defaults.level_ratio, 10.0);
    assert_eq!(defaults.size_tier_fanout, 8);
    assert_eq!(defaults.target_block_bytes, 64 * 1024 * 1024);
    assert_eq!(defaults.max_merge_blocks, 16);
    assert_eq!(defaults.max_merge_bytes, 512 * 1024 * 1024);
    assert_eq!(defaults.reseal_grace, Duration::minutes(5));
    assert_eq!(defaults.max_reseals_per_hour, 6);
    assert_eq!(defaults.reseal_backoff_base, Duration::minutes(1));
    assert_eq!(defaults.reseal_backoff_cap, Duration::hours(1));
    assert_eq!(defaults.max_concurrent_jobs, 1);
    assert_eq!(defaults.headroom_reserve_bytes, 0);
    assert_eq!(defaults.max_bytes_per_sec, 64 * 1024 * 1024);
    assert_eq!(defaults.max_blocks_per_task, 64);
    assert!(!defaults.paused);

    let env: HashMap<&str, &str> = HashMap::from([
        ("OPENENGAGE_COMPACTION_WINDOW_WIDTH", "1h"),
        ("OPENENGAGE_COMPACTION_SEAL_DELAY", "90s"),
        ("OPENENGAGE_COMPACTION_LEASE_TTL", "5m"),
        ("OPENENGAGE_COMPACTION_MAX_ATTEMPTS", "7"),
        ("OPENENGAGE_COMPACTION_RETRY_BACKOFF", "45s"),
        ("OPENENGAGE_COMPACTION_DEFER_DELAY", "2m"),
        ("OPENENGAGE_COMPACTION_MAX_ROWS_PER_BLOCK", "123"),
        ("OPENENGAGE_COMPACTION_MAX_BLOCK_BYTES", "4096"),
        ("OPENENGAGE_COMPACTION_MAX_UNCOMPRESSED_BYTES", "8192"),
        ("OPENENGAGE_COMPACTION_CLEANUP_BATCH_ROWS", "50"),
        ("OPENENGAGE_COMPACTION_ORPHAN_GRACE", "2h"),
        ("OPENENGAGE_COMPACTION_SWEEP_LIMIT", "11"),
        ("OPENENGAGE_COMPACTION_HEADROOM_FRACTION", "0.25"),
        ("OPENENGAGE_COMPACTION_HEADROOM_PATH", "/tmp"),
        ("OPENENGAGE_COMPACTION_MAX_JOBS_PER_RUN", "3"),
        ("OPENENGAGE_COMPACTION_LEVEL_RATIO", "4.5"),
        ("OPENENGAGE_COMPACTION_SIZE_TIER_FANOUT", "4"),
        ("OPENENGAGE_COMPACTION_TARGET_BLOCK_BYTES", "1024"),
        ("OPENENGAGE_COMPACTION_MAX_MERGE_BLOCKS", "3"),
        ("OPENENGAGE_COMPACTION_MAX_MERGE_BYTES", "2048"),
        ("OPENENGAGE_COMPACTION_RESEAL_GRACE", "2m"),
        ("OPENENGAGE_COMPACTION_MAX_RESEALS_PER_HOUR", "3"),
        ("OPENENGAGE_COMPACTION_RESEAL_BACKOFF_BASE", "30s"),
        ("OPENENGAGE_COMPACTION_RESEAL_BACKOFF_CAP", "10m"),
        ("OPENENGAGE_COMPACTION_MAX_CONCURRENT_JOBS", "2"),
        ("OPENENGAGE_COMPACTION_HEADROOM_RESERVE_BYTES", "4096"),
        ("OPENENGAGE_COMPACTION_MAX_BYTES_PER_SEC", "1048576"),
        ("OPENENGAGE_COMPACTION_MAX_BLOCKS_PER_TASK", "8"),
        ("OPENENGAGE_COMPACTION_PAUSED", "true"),
    ]);
    let parsed = compaction_config_from(|key| env.get(key).map(|value| value.to_string()))
        .expect("parsed config");
    assert_eq!(parsed.window_width, Duration::hours(1));
    assert_eq!(parsed.seal_delay, Duration::seconds(90));
    assert_eq!(parsed.lease_ttl, Duration::minutes(5));
    assert_eq!(parsed.max_attempts, 7);
    assert_eq!(parsed.retry_backoff, Duration::seconds(45));
    assert_eq!(parsed.defer_delay, Duration::minutes(2));
    assert_eq!(parsed.max_rows_per_block, 123);
    assert_eq!(parsed.max_block_bytes, 4096);
    assert_eq!(parsed.max_uncompressed_bytes, 8192);
    assert_eq!(parsed.cleanup_batch_rows, 50);
    assert_eq!(parsed.orphan_grace, Duration::hours(2));
    assert_eq!(parsed.sweep_limit, 11);
    assert_eq!(parsed.headroom_reserve_fraction, 0.25);
    assert_eq!(parsed.headroom_path, "/tmp");
    assert_eq!(parsed.max_jobs_per_run, 3);
    assert_eq!(parsed.level_ratio, 4.5);
    assert_eq!(parsed.size_tier_fanout, 4);
    assert_eq!(parsed.target_block_bytes, 1024);
    assert_eq!(parsed.max_merge_blocks, 3);
    assert_eq!(parsed.max_merge_bytes, 2048);
    assert_eq!(parsed.reseal_grace, Duration::minutes(2));
    assert_eq!(parsed.max_reseals_per_hour, 3);
    assert_eq!(parsed.reseal_backoff_base, Duration::seconds(30));
    assert_eq!(parsed.reseal_backoff_cap, Duration::minutes(10));
    assert_eq!(parsed.max_concurrent_jobs, 2);
    assert_eq!(parsed.headroom_reserve_bytes, 4096);
    assert_eq!(parsed.max_bytes_per_sec, 1_048_576);
    assert_eq!(parsed.max_blocks_per_task, 8);
    assert!(parsed.paused);

    for (key, value) in [
        ("OPENENGAGE_COMPACTION_WINDOW_WIDTH", "abc"),
        ("OPENENGAGE_COMPACTION_WINDOW_WIDTH", "0s"),
        ("OPENENGAGE_COMPACTION_SEAL_DELAY", "-5s"),
        ("OPENENGAGE_COMPACTION_MAX_ATTEMPTS", "0"),
        ("OPENENGAGE_COMPACTION_MAX_ROWS_PER_BLOCK", "0"),
        ("OPENENGAGE_COMPACTION_MAX_BLOCK_BYTES", "0"),
        ("OPENENGAGE_COMPACTION_MAX_BLOCK_BYTES", "999999999"),
        ("OPENENGAGE_COMPACTION_HEADROOM_FRACTION", "1.5"),
        ("OPENENGAGE_COMPACTION_HEADROOM_FRACTION", "NaN"),
        ("OPENENGAGE_COMPACTION_SWEEP_LIMIT", "0"),
        ("OPENENGAGE_COMPACTION_MAX_JOBS_PER_RUN", "0"),
        ("OPENENGAGE_COMPACTION_HEADROOM_PATH", "   "),
        ("OPENENGAGE_COMPACTION_WINDOW_WIDTH", "367d"),
        ("OPENENGAGE_COMPACTION_SEAL_DELAY", "25h"),
        ("OPENENGAGE_COMPACTION_LEASE_TTL", "25h"),
        ("OPENENGAGE_COMPACTION_RETRY_BACKOFF", "25h"),
        ("OPENENGAGE_COMPACTION_DEFER_DELAY", "25h"),
        ("OPENENGAGE_COMPACTION_MAX_ATTEMPTS", "101"),
        ("OPENENGAGE_COMPACTION_MAX_ROWS_PER_BLOCK", "1000001"),
        ("OPENENGAGE_COMPACTION_MAX_UNCOMPRESSED_BYTES", "1073741825"),
        ("OPENENGAGE_COMPACTION_CLEANUP_BATCH_ROWS", "100001"),
        ("OPENENGAGE_COMPACTION_ORPHAN_GRACE", "8d"),
        ("OPENENGAGE_COMPACTION_SWEEP_LIMIT", "10001"),
        ("OPENENGAGE_COMPACTION_MAX_JOBS_PER_RUN", "1001"),
        ("OPENENGAGE_COMPACTION_LEVEL_RATIO", "0.5"),
        ("OPENENGAGE_COMPACTION_LEVEL_RATIO", "NaN"),
        ("OPENENGAGE_COMPACTION_SIZE_TIER_FANOUT", "0"),
        ("OPENENGAGE_COMPACTION_TARGET_BLOCK_BYTES", "0"),
        ("OPENENGAGE_COMPACTION_MAX_MERGE_BLOCKS", "1"),
        ("OPENENGAGE_COMPACTION_MAX_MERGE_BYTES", "0"),
        ("OPENENGAGE_COMPACTION_RESEAL_GRACE", "25h"),
        ("OPENENGAGE_COMPACTION_MAX_RESEALS_PER_HOUR", "0"),
        ("OPENENGAGE_COMPACTION_RESEAL_BACKOFF_BASE", "25h"),
        ("OPENENGAGE_COMPACTION_RESEAL_BACKOFF_CAP", "8d"),
        ("OPENENGAGE_COMPACTION_MAX_CONCURRENT_JOBS", "0"),
        ("OPENENGAGE_COMPACTION_HEADROOM_RESERVE_BYTES", "1099511627777"),
        ("OPENENGAGE_COMPACTION_MAX_BYTES_PER_SEC", "0"),
        ("OPENENGAGE_COMPACTION_MAX_BLOCKS_PER_TASK", "0"),
        ("OPENENGAGE_COMPACTION_PAUSED", "maybe"),
    ] {
        let error =
            compaction_config_from(|requested| (requested == key).then(|| value.to_string()))
                .expect_err("invalid config must be rejected");
        assert!(
            error.to_string().contains("compaction_config_invalid"),
            "{key}={value} error was {error}"
        );
        assert!(matches!(
            error,
            open_engage_engine::EngineError::InvalidInput(_)
        ));
    }

    assert!(!compaction_enabled_from(|_| None).unwrap());
    for value in ["1", "true", "TRUE", "yes", "on"] {
        assert!(compaction_enabled_from(|_| Some(value.to_string())).unwrap());
    }
    for value in ["0", "false", "no", "off"] {
        assert!(!compaction_enabled_from(|_| Some(value.to_string())).unwrap());
    }
    let invalid_flag = compaction_enabled_from(|_| Some("maybe".to_string())).unwrap_err();
    assert!(invalid_flag
        .to_string()
        .contains("compaction_config_invalid"));
}

#[tokio::test]
async fn multi_block_seal_streams_verification_and_cleanup_in_bounded_batches() -> TestResult {
    with_db(async move |pool| {
        let window = past_window(2);
        let ids = insert_window_events(&pool, window, 7).await;
        let expected: BTreeSet<Uuid> = ids.iter().copied().collect();
        let mut config = test_config();
        config.max_rows_per_block = 2;
        config.cleanup_batch_rows = 2;
        let report = seal_report(seal_fresh(&pool, config.clone(), window).await?);
        assert_eq!(report.row_count, 7);
        assert_eq!(report.output_block_ids.len(), 4);
        // 7 events flushed in batches of at most 2: 2+2+2+1.
        assert_eq!(report.cleanup_batches, 4);
        assert_eq!(report.rows_marked, 7);
        assert!(unmarked_events(&pool, window).await.is_empty());
        assert_eq!(visible_events(&pool).await, expected);
        let job = sqlx::query(
            "SELECT status, result->>'rows_marked' AS rows_marked \
               FROM ops.compaction_jobs WHERE job_id = $1",
        )
        .bind(report.job_id)
        .fetch_one(&pool)
        .await?;
        assert_eq!(job.try_get::<String, _>("status")?, "completed");
        assert_eq!(
            job.try_get::<Option<String>, _>("rows_marked")?.as_deref(),
            Some("7")
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn scheduler_skips_sealing_window_with_unmarked_rows() -> TestResult {
    with_db(async move |pool| {
        let window = past_window(2);
        insert_window_events(&pool, window, 2).await;
        sqlx::query(
            "INSERT INTO events.compaction_windows \
               (window_start, window_end, tenant_id, state, updated_at) \
             VALUES ($1, $2, NULL, 'sealing', clock_timestamp())",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .execute(&pool)
        .await?;
        let config = test_config();
        let compactor = Compactor::new(pool.clone(), config)?;
        let budget = CompactionBudget::new(10)?;
        let run = compactor.run_once(budget).await?;
        assert_eq!(run.enqueued, 0);
        assert_eq!(run.claimed, 0);
        assert_eq!(run.sealed, 0);
        assert_eq!(table_count(&pool, "ops.compaction_jobs").await, 0);
        let (unsealed, lag) = storage_metrics::compaction_window_stats(&pool, 3600).await?;
        assert_eq!(unsealed, 1);
        assert!(lag > 0.0);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn manifest_block_cap_fails_with_manifest_full_and_dead_letters_job() -> TestResult {
    with_db(async move |pool| {
        let old_window = past_window(5);
        let new_window = past_window(2);
        insert_window_events(&pool, new_window, 1).await;
        sqlx::query(
            "INSERT INTO events.event_blocks \
                (block_id, format_version, writer_version, schema_fingerprint, \
                 promoted_version, level, window_start, window_end, row_count, \
                 uncompressed_bytes, compressed_bytes, codec, checksum_sha256, stats, \
                 generation, data, state, ready_at) \
             SELECT uuidv7(), 1, '0.1.0', decode(repeat('00', 32), 'hex'), \
                    0, 0, $1, $2, 1, 0, 0, 'parquet', \
                    decode(repeat('00', 32), 'hex'), '{}'::jsonb, 1, ''::bytea, \
                    'ready', now() \
               FROM generate_series(1, 4096)",
        )
        .bind(old_window.window_start)
        .bind(old_window.window_end)
        .execute(&pool)
        .await?;
        sqlx::query(
            "INSERT INTO events.block_manifest \
                (scope, epoch, window_start, window_end, visible_blocks, cutoff, notes) \
             SELECT 'dataset', 1, $1, $2, array_agg(block_id ORDER BY block_id), $2, '{}'::jsonb \
               FROM events.event_blocks",
        )
        .bind(old_window.window_start)
        .bind(old_window.window_end)
        .execute(&pool)
        .await?;

        let mut config = test_config();
        config.max_attempts = 5;
        let compactor = Compactor::new(pool.clone(), config.clone())?;
        let job_id = match compactor.enqueue_window(new_window).await? {
            open_engage_storage::compaction::EnqueueOutcome::Enqueued(id) => id,
            other => panic!("expected Enqueued, got {other:?}"),
        };
        let lease = compactor.claim_next().await?.expect("lease");
        let sealer = Sealer::new(pool.clone(), config.clone())?;
        let error = sealer
            .seal_window(new_window, &lease)
            .await
            .expect_err("manifest block cap must fail");
        assert_eq!(error.code(), "compaction.manifest_full");
        assert!(!error.is_retryable());

        let job = sqlx::query(
            "SELECT status, attempt, last_error FROM ops.compaction_jobs WHERE job_id = $1",
        )
        .bind(job_id)
        .fetch_one(&pool)
        .await?;
        assert_eq!(job.try_get::<String, _>("status")?, "dead");
        assert_eq!(job.try_get::<i32, _>("attempt")?, 1);
        assert_eq!(
            job.try_get::<Option<String>, _>("last_error")?.as_deref(),
            Some("compaction.manifest_full")
        );
        let window_state: String = sqlx::query_scalar(
            "SELECT state FROM events.compaction_windows \
              WHERE window_start = $1 AND window_end = $2 AND tenant_id IS NULL",
        )
        .bind(new_window.window_start)
        .bind(new_window.window_end)
        .fetch_one(&pool)
        .await?;
        assert_eq!(window_state, "sealing");
        assert_eq!(table_count(&pool, "events.block_manifest").await, 1);
        let visible: Vec<Uuid> = sqlx::query_scalar(
            "SELECT visible_blocks FROM events.block_manifest WHERE scope = 'dataset' ORDER BY epoch DESC LIMIT 1",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(visible.len(), 4096);

        let budget = CompactionBudget::new(10)?;
        let _ = compactor.run_once(budget).await?;
        let _ = compactor.run_once(budget).await?;
        assert_eq!(table_count(&pool, "events.block_manifest").await, 1);
        assert_eq!(table_count(&pool, "ops.compaction_jobs").await, 1);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn concurrent_seals_of_distinct_windows_keep_union_of_visible_blocks() -> TestResult {
    with_db(async move |pool| {
        let window_a = past_window(3);
        let window_b = past_window(2);
        let ids_a = insert_window_events(&pool, window_a, 2).await;
        let ids_b = insert_window_events(&pool, window_b, 2).await;
        let mut expected: BTreeSet<Uuid> = ids_a.iter().copied().collect();
        expected.extend(ids_b.iter().copied());

        let config = test_config();
        let compactor = Compactor::new(pool.clone(), config.clone())?;
        let job_a = match compactor.enqueue_window(window_a).await? {
            open_engage_storage::compaction::EnqueueOutcome::Enqueued(id) => id,
            other => panic!("expected Enqueued, got {other:?}"),
        };
        let lease_a = compactor.claim_next().await?.expect("lease a");
        assert_eq!(lease_a.job_id, job_a);
        let job_b = match compactor.enqueue_window(window_b).await? {
            open_engage_storage::compaction::EnqueueOutcome::Enqueued(id) => id,
            other => panic!("expected Enqueued, got {other:?}"),
        };
        let lease_b = compactor.claim_next().await?.expect("lease b");
        assert_eq!(lease_b.job_id, job_b);

        // Serialize both sealers at the manifest advisory lock so both reach the
        // visibility merge boundary before either can commit.
        let mut barrier = pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('events.manifest:dataset', 0))")
            .execute(&mut *barrier)
            .await?;

        let sealer_a = Sealer::new(pool.clone(), config.clone())?;
        let sealer_b = Sealer::new(pool.clone(), config.clone())?;
        let task_a = tokio::spawn(async move { sealer_a.seal_window(window_a, &lease_a).await });
        let task_b = tokio::spawn(async move { sealer_b.seal_window(window_b, &lease_b).await });

        let pool_poll = pool.clone();
        let waiting = poll_until(|| {
            let pool = pool_poll.clone();
            async move {
                let count: i64 = sqlx::query_scalar(
                    "SELECT count(*)::bigint FROM pg_locks \
                      WHERE NOT granted AND locktype = 'advisory'",
                )
                .fetch_one(&pool)
                .await
                .unwrap_or(0);
                count >= 2
            }
        })
        .await;
        assert!(waiting, "both sealers must wait on the manifest lock");
        barrier.rollback().await?;

        let outcome_a = tokio::time::timeout(StdDuration::from_secs(15), task_a)
            .await
            .expect("sealer a finished")
            .expect("sealer a task panicked")?;
        let outcome_b = tokio::time::timeout(StdDuration::from_secs(15), task_b)
            .await
            .expect("sealer b finished")
            .expect("sealer b task panicked")?;
        let report_a = seal_report(outcome_a);
        let report_b = seal_report(outcome_b);

        let mut expected_blocks: BTreeSet<Uuid> =
            report_a.output_block_ids.iter().copied().collect();
        expected_blocks.extend(report_b.output_block_ids.iter().copied());
        let repo = PgBlockRepo::new(pool.clone());
        let latest = repo
            .manifest_epoch("dataset", None)
            .await?
            .expect("latest manifest");
        let visible_blocks: BTreeSet<Uuid> = latest.visible_blocks.into_iter().collect();
        assert_eq!(
            visible_blocks, expected_blocks,
            "latest manifest must contain the union of both windows' blocks"
        );
        assert_eq!(table_count(&pool, "events.block_manifest").await, 2);
        assert_eq!(visible_events(&pool).await, expected);
        assert!(unmarked_events(&pool, window_a).await.is_empty());
        assert!(unmarked_events(&pool, window_b).await.is_empty());
        Ok(())
    })
    .await
}

#[tokio::test]
async fn dead_committed_cleanup_job_reclaims_and_retires_rows_without_new_manifest() -> TestResult {
    with_db(async move |pool| {
        let window = past_window(2);
        let ids = insert_window_events(&pool, window, 3).await;
        let expected: BTreeSet<Uuid> = ids.iter().copied().collect();
        let mut config = test_config();
        config.max_attempts = 1;
        let report = seal_report(seal_fresh(&pool, config.clone(), window).await?);
        assert_eq!(report.manifest_epoch, 1);
        assert_eq!(report.output_block_ids.len(), 2);

        sqlx::query(
            "UPDATE events.events SET compacted_seq = NULL, compacted_at = NULL \
              WHERE occurred_at >= $1 AND occurred_at < $2",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .execute(&pool)
        .await?;
        sqlx::query(
            "UPDATE ops.compaction_jobs \
                SET status = 'dead', attempt = max_attempts, \
                    lease_id = NULL, lease_until = NULL, \
                    due_at = clock_timestamp() - interval '1 second', \
                    result = jsonb_set(result, '{phase}', '\"cleanup_pending\"') \
              WHERE job_id = $1",
        )
        .bind(report.job_id)
        .execute(&pool)
        .await?;
        sqlx::query(
            "UPDATE events.compaction_windows SET state = 'sealed' \
              WHERE window_start = $1 AND window_end = $2 AND tenant_id IS NULL",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .execute(&pool)
        .await?;

        let compactor = Compactor::new(pool.clone(), config)?;
        let run = compactor.run_once(CompactionBudget::new(10)?).await?;
        assert_eq!(run.enqueued, 0);
        assert_eq!(run.claimed, 1);
        assert_eq!(run.sealed, 1);

        let job = sqlx::query(
            "SELECT status, lease_id, result->>'phase' AS phase \
               FROM ops.compaction_jobs WHERE job_id = $1",
        )
        .bind(report.job_id)
        .fetch_one(&pool)
        .await?;
        assert_eq!(job.try_get::<String, _>("status")?, "completed");
        assert_eq!(job.try_get::<Option<Uuid>, _>("lease_id")?, None);
        assert_eq!(job.try_get::<String, _>("phase")?, "completed");
        let window_row = sqlx::query(
            "SELECT state, generation FROM events.compaction_windows \
              WHERE window_start = $1 AND window_end = $2 AND tenant_id IS NULL",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .fetch_one(&pool)
        .await?;
        assert_eq!(window_row.try_get::<String, _>("state")?, "sealed");
        assert_eq!(window_row.try_get::<i32, _>("generation")?, 1);
        assert_eq!(table_count(&pool, "events.block_manifest").await, 1);
        assert_eq!(table_count(&pool, "events.event_blocks").await, 2);
        assert_eq!(table_count(&pool, "ops.compaction_jobs").await, 1);
        assert!(unmarked_events(&pool, window).await.is_empty());
        let repo = PgBlockRepo::new(pool.clone());
        let latest = repo
            .manifest_epoch("dataset", None)
            .await?
            .expect("manifest");
        assert_eq!(latest.epoch, 1);
        assert_eq!(latest.visible_blocks, report.output_block_ids);
        assert_eq!(visible_events(&pool).await, expected);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn expired_cleanup_pending_job_finishes_cleanup_without_reseal() -> TestResult {
    with_db(async move |pool| {
        let window = past_window(2);
        let ids = insert_window_events(&pool, window, 3).await;
        let expected: BTreeSet<Uuid> = ids.iter().copied().collect();
        let mut config = test_config();
        config.max_attempts = 1;
        let report = seal_report(seal_fresh(&pool, config.clone(), window).await?);
        assert_eq!(report.manifest_epoch, 1);
        assert_eq!(report.output_block_ids.len(), 2);

        // Expired cleanup job at max attempts with rows still unretired: it must
        // be reclaimed in cleanup-only mode rather than dead-lettering the rows.
        sqlx::query(
            "UPDATE events.events SET compacted_seq = NULL, compacted_at = NULL \
              WHERE occurred_at >= $1 AND occurred_at < $2",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .execute(&pool)
        .await?;
        sqlx::query(
            "UPDATE ops.compaction_jobs \
                SET status = 'cleanup_pending', attempt = max_attempts, \
                    lease_id = $2, lease_until = clock_timestamp() - interval '1 second', \
                    result = jsonb_set(result, '{phase}', '\"cleanup_pending\"') \
              WHERE job_id = $1",
        )
        .bind(report.job_id)
        .bind(Uuid::now_v7())
        .execute(&pool)
        .await?;
        sqlx::query(
            "UPDATE events.compaction_windows SET state = 'sealing' \
              WHERE window_start = $1 AND window_end = $2 AND tenant_id IS NULL",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .execute(&pool)
        .await?;

        let compactor = Compactor::new(pool.clone(), config)?;
        let budget = CompactionBudget::new(10)?;
        let run = compactor.run_once(budget).await?;
        assert_eq!(run.enqueued, 0);
        assert_eq!(run.claimed, 1);
        assert_eq!(run.sealed, 1);
        let _ = compactor.run_once(budget).await?;

        let job = sqlx::query(
            "SELECT status, lease_id, attempt FROM ops.compaction_jobs WHERE job_id = $1",
        )
        .bind(report.job_id)
        .fetch_one(&pool)
        .await?;
        assert_eq!(job.try_get::<String, _>("status")?, "completed");
        assert_eq!(job.try_get::<Option<Uuid>, _>("lease_id")?, None);
        let window_row = sqlx::query(
            "SELECT state, generation FROM events.compaction_windows \
              WHERE window_start = $1 AND window_end = $2 AND tenant_id IS NULL",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .fetch_one(&pool)
        .await?;
        assert_eq!(window_row.try_get::<String, _>("state")?, "sealed");
        assert_eq!(window_row.try_get::<i32, _>("generation")?, 1);
        assert_eq!(table_count(&pool, "events.block_manifest").await, 1);
        assert_eq!(table_count(&pool, "events.event_blocks").await, 2);
        assert_eq!(table_count(&pool, "ops.compaction_jobs").await, 1);
        assert!(unmarked_events(&pool, window).await.is_empty());
        let repo = PgBlockRepo::new(pool.clone());
        let latest = repo
            .manifest_epoch("dataset", None)
            .await?
            .expect("manifest");
        assert_eq!(latest.epoch, 1);
        assert_eq!(latest.visible_blocks, report.output_block_ids);
        assert_eq!(visible_events(&pool).await, expected);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn record_failure_dead_committed_job_keeps_window_sealed_without_reseal() -> TestResult {
    with_db(async move |pool| {
        let window = past_window(2);
        let ids = insert_window_events(&pool, window, 3).await;
        let expected: BTreeSet<Uuid> = ids.iter().copied().collect();
        let mut config = test_config();
        config.max_attempts = 1;
        let report = seal_report(seal_fresh(&pool, config.clone(), window).await?);

        sqlx::query(
            "UPDATE events.events SET compacted_seq = NULL, compacted_at = NULL \
              WHERE occurred_at >= $1 AND occurred_at < $2",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .execute(&pool)
        .await?;
        let block_id = report.output_block_ids[0];
        sqlx::query(
            "UPDATE events.event_blocks \
                SET data = set_byte(data, 0, (get_byte(data, 0) + 1) % 256) \
              WHERE block_id = $1",
        )
        .bind(block_id)
        .execute(&pool)
        .await?;
        sqlx::query(
            "UPDATE ops.compaction_jobs \
                SET status = 'manifest_committed', attempt = 0, \
                    lease_id = $2, lease_until = clock_timestamp() - interval '1 second', \
                    result = jsonb_set(result, '{phase}', '\"manifest_committed\"') \
              WHERE job_id = $1",
        )
        .bind(report.job_id)
        .bind(Uuid::now_v7())
        .execute(&pool)
        .await?;
        sqlx::query(
            "UPDATE events.compaction_windows SET state = 'sealing' \
              WHERE window_start = $1 AND window_end = $2 AND tenant_id IS NULL",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .execute(&pool)
        .await?;

        let compactor = Compactor::new(pool.clone(), config.clone())?;
        let lease = compactor.claim_next().await?.expect("reclaimed lease");
        assert_eq!(lease.job_id, report.job_id);
        let sealer = Sealer::new(pool.clone(), config)?;
        let error = sealer
            .seal_window(window, &lease)
            .await
            .expect_err("corrupt block must fail");
        assert_eq!(error.code(), "block.checksum_mismatch");

        let budget = CompactionBudget::new(10)?;
        let _ = compactor.run_once(budget).await?;
        let _ = compactor.run_once(budget).await?;

        let job = sqlx::query("SELECT status FROM ops.compaction_jobs WHERE job_id = $1")
            .bind(report.job_id)
            .fetch_one(&pool)
            .await?;
        assert_eq!(job.try_get::<String, _>("status")?, "dead");
        let window_row = sqlx::query(
            "SELECT state, generation FROM events.compaction_windows \
              WHERE window_start = $1 AND window_end = $2 AND tenant_id IS NULL",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .fetch_one(&pool)
        .await?;
        assert_eq!(window_row.try_get::<String, _>("state")?, "sealed");
        assert_eq!(window_row.try_get::<i32, _>("generation")?, 1);
        assert_eq!(table_count(&pool, "events.block_manifest").await, 1);
        assert_eq!(table_count(&pool, "events.event_blocks").await, 2);
        assert_eq!(table_count(&pool, "ops.compaction_jobs").await, 1);
        let repo = PgBlockRepo::new(pool.clone());
        let latest = repo
            .manifest_epoch("dataset", None)
            .await?
            .expect("manifest");
        assert_eq!(latest.visible_blocks, report.output_block_ids);
        let unmarked: BTreeSet<Uuid> = unmarked_events(&pool, window).await.into_iter().collect();
        assert_eq!(unmarked, expected);

        // Corrupt committed-manifest retries are bounded: once dead at max
        // attempts the job is quarantined and must not be reclaimed.
        let job = sqlx::query(
            "SELECT status, attempt, last_error, result \
               FROM ops.compaction_jobs WHERE job_id = $1",
        )
        .bind(report.job_id)
        .fetch_one(&pool)
        .await?;
        assert_eq!(job.try_get::<String, _>("status")?, "dead");
        assert_eq!(job.try_get::<i32, _>("attempt")?, 1);
        assert_eq!(
            job.try_get::<Option<String>, _>("last_error")?.as_deref(),
            Some("block.checksum_mismatch")
        );
        let result: Value = job.try_get("result")?;
        assert_eq!(result["terminal"], "corrupt");
        let failures = storage_metrics::compaction_failed_counts(&pool).await?;
        assert_eq!(
            failures,
            vec![("seal".to_string(), "block.checksum_mismatch".to_string(), 1)]
        );

        sqlx::query(
            "UPDATE ops.compaction_jobs SET due_at = clock_timestamp() - interval '1 second' \
              WHERE job_id = $1",
        )
        .bind(report.job_id)
        .execute(&pool)
        .await?;
        assert!(
            compactor.claim_next().await?.is_none(),
            "quarantined corrupt committed job must not be reclaimed"
        );
        let run = compactor.run_once(CompactionBudget::new(10)?).await?;
        assert_eq!(run.claimed, 0);
        assert_eq!(run.sealed, 0);
        let job = sqlx::query(
            "SELECT status, attempt, last_error, result \
               FROM ops.compaction_jobs WHERE job_id = $1",
        )
        .bind(report.job_id)
        .fetch_one(&pool)
        .await?;
        assert_eq!(job.try_get::<String, _>("status")?, "dead");
        assert_eq!(job.try_get::<i32, _>("attempt")?, 1);
        assert_eq!(
            job.try_get::<Option<String>, _>("last_error")?.as_deref(),
            Some("block.checksum_mismatch")
        );
        let result: Value = job.try_get("result")?;
        assert_eq!(result["terminal"], "corrupt");
        assert_eq!(table_count(&pool, "events.block_manifest").await, 1);
        assert_eq!(table_count(&pool, "events.event_blocks").await, 2);
        assert_eq!(table_count(&pool, "ops.compaction_jobs").await, 1);
        let unmarked: BTreeSet<Uuid> = unmarked_events(&pool, window).await.into_iter().collect();
        assert_eq!(unmarked, expected);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn corrupt_committed_job_stops_retrying_at_max_attempts() -> TestResult {
    with_db(async move |pool| {
        let window = past_window(2);
        let ids = insert_window_events(&pool, window, 3).await;
        let expected: BTreeSet<Uuid> = ids.iter().copied().collect();
        let mut config = test_config();
        config.max_attempts = 2;
        let report = seal_report(seal_fresh(&pool, config.clone(), window).await?);

        sqlx::query(
            "UPDATE events.events SET compacted_seq = NULL, compacted_at = NULL \
              WHERE occurred_at >= $1 AND occurred_at < $2",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .execute(&pool)
        .await?;
        sqlx::query(
            "UPDATE events.event_blocks \
                SET data = set_byte(data, 0, (get_byte(data, 0) + 1) % 256) \
              WHERE block_id = $1",
        )
        .bind(report.output_block_ids[0])
        .execute(&pool)
        .await?;
        sqlx::query(
            "UPDATE ops.compaction_jobs \
                SET status = 'manifest_committed', attempt = 0, \
                    lease_id = $2, lease_until = clock_timestamp() - interval '1 second', \
                    result = jsonb_set(result, '{phase}', '\"manifest_committed\"') \
              WHERE job_id = $1",
        )
        .bind(report.job_id)
        .bind(Uuid::now_v7())
        .execute(&pool)
        .await?;
        sqlx::query(
            "UPDATE events.compaction_windows SET state = 'sealing' \
              WHERE window_start = $1 AND window_end = $2 AND tenant_id IS NULL",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .execute(&pool)
        .await?;

        let compactor = Compactor::new(pool.clone(), config.clone())?;
        let sealer = Sealer::new(pool.clone(), config)?;
        let lease = compactor.claim_next().await?.expect("first retry");
        let error = sealer
            .seal_window(window, &lease)
            .await
            .expect_err("corrupt block must fail");
        assert_eq!(error.code(), "block.checksum_mismatch");
        let job = sqlx::query(
            "SELECT status, attempt, last_error, result \
               FROM ops.compaction_jobs WHERE job_id = $1",
        )
        .bind(report.job_id)
        .fetch_one(&pool)
        .await?;
        assert_eq!(job.try_get::<String, _>("status")?, "failed");
        assert_eq!(job.try_get::<i32, _>("attempt")?, 1);
        let result: Value = job.try_get("result")?;
        assert!(result.get("terminal").is_none());

        sqlx::query(
            "UPDATE ops.compaction_jobs SET due_at = clock_timestamp() - interval '1 second' \
              WHERE job_id = $1",
        )
        .bind(report.job_id)
        .execute(&pool)
        .await?;
        let lease = compactor.claim_next().await?.expect("second retry");
        let error = sealer
            .seal_window(window, &lease)
            .await
            .expect_err("corrupt block still fails");
        assert_eq!(error.code(), "block.checksum_mismatch");
        let job = sqlx::query(
            "SELECT status, attempt, last_error, result \
               FROM ops.compaction_jobs WHERE job_id = $1",
        )
        .bind(report.job_id)
        .fetch_one(&pool)
        .await?;
        assert_eq!(job.try_get::<String, _>("status")?, "dead");
        assert_eq!(job.try_get::<i32, _>("attempt")?, 2);
        assert_eq!(
            job.try_get::<Option<String>, _>("last_error")?.as_deref(),
            Some("block.checksum_mismatch")
        );
        let result: Value = job.try_get("result")?;
        assert_eq!(result["terminal"], "corrupt");

        sqlx::query(
            "UPDATE ops.compaction_jobs SET due_at = clock_timestamp() - interval '1 second' \
              WHERE job_id = $1",
        )
        .bind(report.job_id)
        .execute(&pool)
        .await?;
        assert!(
            compactor.claim_next().await?.is_none(),
            "corrupt committed job stopped at max attempts must not be reclaimed"
        );
        let job = sqlx::query("SELECT status, attempt FROM ops.compaction_jobs WHERE job_id = $1")
            .bind(report.job_id)
            .fetch_one(&pool)
            .await?;
        assert_eq!(job.try_get::<String, _>("status")?, "dead");
        assert_eq!(job.try_get::<i32, _>("attempt")?, 2);
        let window_row = sqlx::query(
            "SELECT state, generation FROM events.compaction_windows \
              WHERE window_start = $1 AND window_end = $2 AND tenant_id IS NULL",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .fetch_one(&pool)
        .await?;
        assert_eq!(window_row.try_get::<String, _>("state")?, "sealed");
        assert_eq!(window_row.try_get::<i32, _>("generation")?, 1);
        assert_eq!(table_count(&pool, "events.block_manifest").await, 1);
        assert_eq!(table_count(&pool, "events.event_blocks").await, 2);
        assert_eq!(table_count(&pool, "ops.compaction_jobs").await, 1);
        let unmarked: BTreeSet<Uuid> = unmarked_events(&pool, window).await.into_iter().collect();
        assert_eq!(unmarked, expected);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn high_attempt_max_retry_backoff_records_bounded_due_at() -> TestResult {
    with_db(async move |pool| {
        let window = past_window(2);
        insert_window_events(&pool, window, 2).await;
        let mut config = test_config();
        config.max_attempts = 100;
        config.retry_backoff = Duration::hours(24);
        let report = seal_report(seal_fresh(&pool, config.clone(), window).await?);

        sqlx::query(
            "UPDATE events.events SET compacted_seq = NULL, compacted_at = NULL \
              WHERE occurred_at >= $1 AND occurred_at < $2",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .execute(&pool)
        .await?;
        sqlx::query(
            "UPDATE ops.compaction_jobs \
                SET status = 'manifest_committed', attempt = 99, \
                    lease_id = $2, lease_until = clock_timestamp() - interval '1 second', \
                    result = (result - 'logical_checksum') \
                             || '{\"phase\":\"manifest_committed\"}'::jsonb \
              WHERE job_id = $1",
        )
        .bind(report.job_id)
        .bind(Uuid::now_v7())
        .execute(&pool)
        .await?;
        sqlx::query(
            "UPDATE events.compaction_windows SET state = 'sealing' \
              WHERE window_start = $1 AND window_end = $2 AND tenant_id IS NULL",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .execute(&pool)
        .await?;

        let compactor = Compactor::new(pool.clone(), config.clone())?;
        let lease = compactor.claim_next().await?.expect("high-attempt lease");
        let sealer = Sealer::new(pool.clone(), config)?;
        let error = sealer
            .seal_window(window, &lease)
            .await
            .expect_err("incomplete stored result must fail");
        assert_eq!(error.code(), "compaction.reconciliation_failed");

        let job = sqlx::query(
            "SELECT status, attempt, last_error, \
                    due_at > clock_timestamp() AS due_future, \
                    due_at <= clock_timestamp() + interval '24 hours 1 minute' AS due_bounded \
               FROM ops.compaction_jobs WHERE job_id = $1",
        )
        .bind(report.job_id)
        .fetch_one(&pool)
        .await?;
        assert_eq!(job.try_get::<String, _>("status")?, "dead");
        assert_eq!(job.try_get::<i32, _>("attempt")?, 100);
        assert_eq!(
            job.try_get::<Option<String>, _>("last_error")?.as_deref(),
            Some("compaction.reconciliation_failed")
        );
        assert!(
            job.try_get::<bool, _>("due_future")?,
            "bounded retry backoff must schedule a future due_at"
        );
        assert!(
            job.try_get::<bool, _>("due_bounded")?,
            "max retry backoff must stay bounded instead of overflowing timestamptz"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn expired_committed_job_without_valid_phase_is_reclaimed_and_cleaned() -> TestResult {
    with_db(async move |pool| {
        let window = past_window(2);
        let ids = insert_window_events(&pool, window, 3).await;
        let expected: BTreeSet<Uuid> = ids.iter().copied().collect();
        let mut config = test_config();
        config.max_attempts = 1;
        let report = seal_report(seal_fresh(&pool, config.clone(), window).await?);
        let compactor = Compactor::new(pool.clone(), config)?;

        for (status, invalid_phase) in [
            ("manifest_committed", None),
            ("cleanup_pending", Some("bogus-phase")),
        ] {
            sqlx::query(
                "UPDATE events.events SET compacted_seq = NULL, compacted_at = NULL \
                  WHERE occurred_at >= $1 AND occurred_at < $2",
            )
            .bind(window.window_start)
            .bind(window.window_end)
            .execute(&pool)
            .await?;
            if let Some(phase) = invalid_phase {
                sqlx::query(
                    "UPDATE ops.compaction_jobs \
                        SET status = $2, attempt = max_attempts, lease_id = $3, \
                            lease_until = clock_timestamp() - interval '1 second', \
                            result = jsonb_set(result, '{phase}', to_jsonb($4::text)) \
                      WHERE job_id = $1",
                )
                .bind(report.job_id)
                .bind(status)
                .bind(Uuid::now_v7())
                .bind(phase)
                .execute(&pool)
                .await?;
            } else {
                sqlx::query(
                    "UPDATE ops.compaction_jobs \
                        SET status = $2, attempt = max_attempts, lease_id = $3, \
                            lease_until = clock_timestamp() - interval '1 second', \
                            result = result - 'phase' \
                      WHERE job_id = $1",
                )
                .bind(report.job_id)
                .bind(status)
                .bind(Uuid::now_v7())
                .execute(&pool)
                .await?;
            }
            sqlx::query(
                "UPDATE events.compaction_windows SET state = 'sealing' \
                  WHERE window_start = $1 AND window_end = $2 AND tenant_id IS NULL",
            )
            .bind(window.window_start)
            .bind(window.window_end)
            .execute(&pool)
            .await?;

            let run = compactor.run_once(CompactionBudget::new(10)?).await?;
            assert_eq!(run.enqueued, 0);
            assert_eq!(
                run.claimed, 1,
                "expired committed job with status {status} and phase {invalid_phase:?} must be reclaimed"
            );
            assert_eq!(
                run.sealed, 1,
                "expired committed job with status {status} and phase {invalid_phase:?} must finish cleanup"
            );
            let job = sqlx::query(
                "SELECT status, lease_id, output_block_id \
                   FROM ops.compaction_jobs WHERE job_id = $1",
            )
            .bind(report.job_id)
            .fetch_one(&pool)
            .await?;
            assert_eq!(job.try_get::<String, _>("status")?, "completed");
            assert_eq!(job.try_get::<Option<Uuid>, _>("lease_id")?, None);
            assert!(job.try_get::<Option<Uuid>, _>("output_block_id")?.is_some());
            let window_row = sqlx::query(
                "SELECT state, generation FROM events.compaction_windows \
                  WHERE window_start = $1 AND window_end = $2 AND tenant_id IS NULL",
            )
            .bind(window.window_start)
            .bind(window.window_end)
            .fetch_one(&pool)
            .await?;
            assert_eq!(window_row.try_get::<String, _>("state")?, "sealed");
            assert_eq!(window_row.try_get::<i32, _>("generation")?, 1);
            assert_eq!(table_count(&pool, "events.block_manifest").await, 1);
            assert_eq!(table_count(&pool, "events.event_blocks").await, 2);
            assert_eq!(table_count(&pool, "ops.compaction_jobs").await, 1);
            assert!(unmarked_events(&pool, window).await.is_empty());
            assert_eq!(visible_events(&pool).await, expected);
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn lease_renews_across_slow_multi_block_seal() -> TestResult {
    with_db(async move |pool| {
        let window = past_window(2);
        let ids = insert_window_events(&pool, window, 8).await;
        let expected: BTreeSet<Uuid> = ids.iter().copied().collect();
        sqlx::query(
            "CREATE OR REPLACE FUNCTION events.sto003_sleep_insert() \
             RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN PERFORM pg_sleep(0.35); RETURN NEW; END $$",
        )
        .execute(&pool)
        .await?;
        sqlx::query(
            "CREATE TRIGGER sto003_sleep_insert BEFORE INSERT ON events.event_blocks \
             FOR EACH ROW EXECUTE FUNCTION events.sto003_sleep_insert()",
        )
        .execute(&pool)
        .await?;
        let mut config = test_config();
        config.lease_ttl = Duration::milliseconds(900);
        config.max_rows_per_block = 2;
        config.cleanup_batch_rows = 1;
        config.max_attempts = 1;

        let outcome = tokio::time::timeout(
            StdDuration::from_secs(20),
            seal_fresh(&pool, config, window),
        )
        .await
        .expect("seal finished")?;
        let report = seal_report(outcome);
        assert_eq!(report.row_count, 8);
        assert_eq!(report.output_block_ids.len(), 4);
        assert_eq!(report.rows_marked, 8);
        assert!(unmarked_events(&pool, window).await.is_empty());
        assert_eq!(visible_events(&pool).await, expected);
        let job = sqlx::query("SELECT status FROM ops.compaction_jobs WHERE job_id = $1")
            .bind(report.job_id)
            .fetch_one(&pool)
            .await?;
        assert_eq!(job.try_get::<String, _>("status")?, "completed");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn manifest_cutoff_is_conservative_for_out_of_order_seals() -> TestResult {
    with_db(async move |pool| {
        let older = past_window(3);
        let newer = past_window(2);
        let older_ids = insert_window_events(&pool, older, 2).await;
        let newer_ids = insert_window_events(&pool, newer, 2).await;
        let expected: BTreeSet<Uuid> = older_ids.iter().chain(newer_ids.iter()).copied().collect();
        let config = test_config();

        // Seal the newer window before the older one is sealed.
        let newer_report = seal_report(seal_fresh(&pool, config.clone(), newer).await?);
        assert_eq!(newer_report.manifest_epoch, 1);
        let cutoff_newer = assert_cutoff_is_conservative(&pool)
            .await?
            .expect("manifest cutoff");
        assert_eq!(
            cutoff_newer,
            older.window_start + Duration::seconds(1),
            "unsealed older rows must hold the cutoff at their earliest occurred_at"
        );
        assert!(cutoff_newer < newer.window_start);
        assert_eq!(
            hybrid_reader_events(&pool, older.window_start, newer.window_end).await?,
            expected,
            "hybrid reader must see every event once before older cleanup"
        );

        let older_report = seal_report(seal_fresh(&pool, config, older).await?);
        assert_eq!(older_report.manifest_epoch, 2);
        let repo = PgBlockRepo::new(pool.clone());
        let latest = repo
            .manifest_epoch("dataset", None)
            .await?
            .expect("latest manifest");
        assert_eq!(latest.epoch, 2);
        assert_eq!(
            latest.cutoff,
            older.window_start + Duration::seconds(1),
            "cutoff must not advance past rows that were unretired at commit"
        );
        assert!(latest.cutoff >= cutoff_newer);
        assert_cutoff_is_conservative(&pool).await?;
        let mut expected_blocks: BTreeSet<Uuid> =
            newer_report.output_block_ids.iter().copied().collect();
        expected_blocks.extend(older_report.output_block_ids.iter().copied());
        assert_eq!(
            latest.visible_blocks.into_iter().collect::<BTreeSet<_>>(),
            expected_blocks
        );
        assert_eq!(
            hybrid_reader_events(&pool, older.window_start, newer.window_end).await?,
            expected
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn late_row_in_sealed_window_stays_visible_and_holds_next_cutoff() -> TestResult {
    with_db(async move |pool| {
        let window = past_window(3);
        let next = past_window(2);
        let original_ids = insert_window_events(&pool, window, 2).await;
        let next_ids = insert_window_events(&pool, next, 1).await;
        let config = test_config();

        let first = seal_report(seal_fresh(&pool, config.clone(), window).await?);
        assert_eq!(first.manifest_epoch, 1);
        assert!(unmarked_events(&pool, window).await.is_empty());

        // Late event inside the already-sealed window, before the committed cutoff.
        let late_at = window.window_start + Duration::milliseconds(500);
        let late_id = insert_event(&pool, late_at, json!({"late": true}), 99).await;
        let mut expected: BTreeSet<Uuid> = original_ids.iter().copied().collect();
        expected.insert(late_id);
        assert_eq!(
            hybrid_reader_events(&pool, window.window_start, window.window_end).await?,
            expected,
            "late unretired row inside a sealed window must remain visible"
        );

        // Sealing the next window must account for the late unmarked row.
        let second = seal_report(seal_fresh(&pool, config, next).await?);
        assert_eq!(second.manifest_epoch, 2);
        let cutoff = assert_cutoff_is_conservative(&pool)
            .await?
            .expect("manifest cutoff");
        assert!(
            cutoff <= late_at,
            "late unretired row must hold the cutoff at or before {late_at}, got {cutoff}"
        );
        expected.extend(next_ids);
        assert_eq!(
            hybrid_reader_events(&pool, window.window_start, next.window_end).await?,
            expected,
            "hybrid reader must keep the late row visible after the next manifest"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn concurrent_insert_during_seal_is_seen_once_by_hybrid_reader() -> TestResult {
    with_db(async move |pool| {
        let window = past_window(2);
        let original_ids = insert_window_events(&pool, window, 4).await;
        let config = test_config();
        let compactor = Compactor::new(pool.clone(), config.clone())?;
        let outcome = compactor.enqueue_window(window).await?;
        assert!(matches!(
            outcome,
            open_engage_storage::compaction::EnqueueOutcome::Enqueued(_)
        ));
        let lease = compactor.claim_next().await?.expect("lease");

        // Hold the earliest source row so cleanup blocks after manifest commit.
        let mut lock_tx = pool.begin().await?;
        let locked: Uuid = sqlx::query_scalar(
            "SELECT event_id FROM events.events \
              WHERE occurred_at >= $1 AND occurred_at < $2 \
              ORDER BY occurred_at, event_id LIMIT 1 FOR UPDATE",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .fetch_one(&mut *lock_tx)
        .await?;
        assert!(original_ids.contains(&locked));

        let sealer = Sealer::new(pool.clone(), config)?;
        let task = tokio::spawn(async move { sealer.seal_window(window, &lease).await });

        let pool_poll = pool.clone();
        let blocked = poll_until(|| {
            let pool = pool_poll.clone();
            async move {
                let manifests: i64 = sqlx::query_scalar(
                    "SELECT count(*)::bigint FROM events.block_manifest WHERE scope = 'dataset'",
                )
                .fetch_one(&pool)
                .await
                .unwrap_or(0);
                let waiting: i64 =
                    sqlx::query_scalar("SELECT count(*)::bigint FROM pg_locks WHERE NOT granted")
                        .fetch_one(&pool)
                        .await
                        .unwrap_or(0);
                manifests == 1 && waiting > 0
            }
        })
        .await;
        assert!(blocked, "cleanup must block behind the locked source row");

        // While cleanup is pending, the cutoff must not exclude unretired rows.
        assert_cutoff_is_conservative(&pool).await?;

        // Concurrent insert into the window while manifest is visible and cleanup pending.
        let inserted_at = window.window_start + Duration::seconds(5);
        let inserted_id = insert_event(&pool, inserted_at, json!({"concurrent": true}), 77).await;
        let mut expected: BTreeSet<Uuid> = original_ids.iter().copied().collect();
        expected.insert(inserted_id);
        assert_eq!(
            hybrid_reader_events(&pool, window.window_start, window.window_end).await?,
            expected,
            "reader must see the concurrent insert exactly once"
        );

        lock_tx.rollback().await?;
        let outcome = tokio::time::timeout(StdDuration::from_secs(10), task)
            .await
            .expect("sealer finished")
            .expect("sealer task panicked")?;
        let report = seal_report(outcome);
        assert_eq!(report.manifest_epoch, 1);
        assert_eq!(report.rows_marked, 4);
        assert_eq!(table_count(&pool, "events.block_manifest").await, 1);
        assert_eq!(table_count(&pool, "events.event_blocks").await, 2);
        assert_eq!(
            hybrid_reader_events(&pool, window.window_start, window.window_end).await?,
            expected,
            "post-cleanup reader must keep the concurrent insert once"
        );
        assert_eq!(unmarked_events(&pool, window).await, vec![inserted_id]);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn partial_cleanup_resume_marks_only_remaining_rows() -> TestResult {
    with_db(async move |pool| {
        let window = past_window(2);
        let ids = insert_window_events(&pool, window, 4).await;
        let mut config = test_config();
        config.cleanup_batch_rows = 2;
        let report = seal_report(seal_fresh(&pool, config.clone(), window).await?);
        assert_eq!(report.rows_marked, 4);
        assert_eq!(report.cleanup_batches, 2);

        for id in ids.iter().skip(2) {
            sqlx::query(
                "UPDATE events.events \
                    SET compacted_seq = NULL, compacted_at = NULL \
                  WHERE event_id = $1",
            )
            .bind(id)
            .execute(&pool)
            .await?;
        }
        let unmarked: BTreeSet<Uuid> = unmarked_events(&pool, window).await.into_iter().collect();
        assert_eq!(unmarked, ids.iter().skip(2).copied().collect());

        sqlx::query(
            "UPDATE ops.compaction_jobs \
                SET status = 'cleanup_pending', lease_id = $2, \
                    lease_until = clock_timestamp() - interval '1 second', \
                    result = jsonb_set(result, '{phase}', '\"cleanup_pending\"') \
              WHERE job_id = $1",
        )
        .bind(report.job_id)
        .bind(Uuid::now_v7())
        .execute(&pool)
        .await?;
        let compactor = Compactor::new(pool.clone(), config.clone())?;
        let lease = compactor.claim_next().await?.expect("reclaimed lease");
        let sealer = Sealer::new(pool.clone(), config)?;
        let resumed = seal_report(sealer.seal_window(window, &lease).await?);
        assert_eq!(resumed.manifest_epoch, report.manifest_epoch);
        assert_eq!(resumed.output_block_ids, report.output_block_ids);
        assert_eq!(resumed.cleanup_batches, 2);
        assert_eq!(resumed.rows_marked, 2);
        assert!(unmarked_events(&pool, window).await.is_empty());
        let seqs: Vec<Option<i64>> = sqlx::query_scalar(
            "SELECT compacted_seq FROM events.events \
              WHERE occurred_at >= $1 AND occurred_at < $2",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .fetch_all(&pool)
        .await?;
        assert_eq!(seqs, vec![Some(1), Some(1), Some(1), Some(1)]);
        assert_eq!(table_count(&pool, "events.block_manifest").await, 1);
        assert_eq!(table_count(&pool, "events.event_blocks").await, 2);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn reconciliation_mismatch_detects_extra_rows_marked_same_epoch() -> TestResult {
    with_db(async move |pool| {
        let window = past_window(2);
        let _ids = insert_window_events(&pool, window, 2).await;
        let config = test_config();
        let report = seal_report(seal_fresh(&pool, config.clone(), window).await?);
        let late_id = insert_event(
            &pool,
            window.window_start + Duration::seconds(30),
            json!({"index": 9}),
            9,
        )
        .await;
        sqlx::query(
            "UPDATE events.events SET compacted_seq = NULL, compacted_at = NULL \
              WHERE occurred_at >= $1 AND occurred_at < $2",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .execute(&pool)
        .await?;
        sqlx::query(
            "UPDATE events.events \
                SET compacted_seq = 1, compacted_at = clock_timestamp() \
              WHERE event_id = $1",
        )
        .bind(late_id)
        .execute(&pool)
        .await?;
        sqlx::query(
            "UPDATE ops.compaction_jobs \
                SET status = 'cleanup_pending', lease_id = $2, \
                    lease_until = clock_timestamp() - interval '1 second', \
                    result = jsonb_set(result, '{phase}', '\"cleanup_pending\"') \
              WHERE job_id = $1",
        )
        .bind(report.job_id)
        .bind(Uuid::now_v7())
        .execute(&pool)
        .await?;

        let compactor = Compactor::new(pool.clone(), config.clone())?;
        let lease = compactor.claim_next().await?.expect("reclaimed lease");
        let sealer = Sealer::new(pool.clone(), config)?;
        let error = sealer
            .seal_window(window, &lease)
            .await
            .expect_err("extra retired rows must fail reconciliation");
        assert_eq!(error.code(), "compaction.reconciliation_failed");
        assert!(!error.is_retryable());
        let job =
            sqlx::query("SELECT status, last_error FROM ops.compaction_jobs WHERE job_id = $1")
                .bind(report.job_id)
                .fetch_one(&pool)
                .await?;
        assert_eq!(job.try_get::<String, _>("status")?, "failed");
        assert_eq!(
            job.try_get::<Option<String>, _>("last_error")?.as_deref(),
            Some("compaction.reconciliation_failed")
        );
        let retired = sealer
            .reconcile_window(window, report.manifest_epoch)
            .await?;
        assert_eq!(retired, 3);
        assert_eq!(table_count(&pool, "events.block_manifest").await, 1);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn cleanup_resume_requires_complete_stored_result_metadata() -> TestResult {
    with_db(async move |pool| {
        let window = past_window(2);
        let _ids = insert_window_events(&pool, window, 2).await;
        let mut config = test_config();
        config.max_attempts = 50;
        let report = seal_report(seal_fresh(&pool, config.clone(), window).await?);
        let original: Value =
            sqlx::query_scalar("SELECT result FROM ops.compaction_jobs WHERE job_id = $1")
                .bind(report.job_id)
                .fetch_one(&pool)
                .await?;

        let mut cases: Vec<(String, Value)> = Vec::new();
        for key in [
            "bytes_read",
            "wal_bytes",
            "temp_bytes_peak",
            "job_id",
            "window_start",
            "window_end",
        ] {
            let mut tampered = original.clone();
            tampered
                .as_object_mut()
                .expect("result is an object")
                .remove(key);
            tampered["phase"] = json!("cleanup_pending");
            cases.push((format!("missing {key}"), tampered));
        }
        let mut wrong_job = original.clone();
        wrong_job["job_id"] = json!("00000000-0000-0000-0000-000000000001");
        wrong_job["phase"] = json!("cleanup_pending");
        cases.push(("wrong job_id".to_string(), wrong_job));
        let mut wrong_window = original.clone();
        wrong_window["window_end"] =
            serde_json::to_value(window.window_end + Duration::seconds(1))?;
        wrong_window["phase"] = json!("cleanup_pending");
        cases.push(("wrong window_end".to_string(), wrong_window));
        let mut negative = original.clone();
        negative["bytes_read"] = json!(-1);
        negative["phase"] = json!("cleanup_pending");
        cases.push(("negative bytes_read".to_string(), negative));

        let compactor = Compactor::new(pool.clone(), config.clone())?;
        let sealer = Sealer::new(pool.clone(), config)?;
        for (label, tampered) in cases {
            sqlx::query(
                "UPDATE events.events SET compacted_seq = NULL, compacted_at = NULL \
                  WHERE occurred_at >= $1 AND occurred_at < $2",
            )
            .bind(window.window_start)
            .bind(window.window_end)
            .execute(&pool)
            .await?;
            sqlx::query(
                "UPDATE ops.compaction_jobs \
                    SET status = 'cleanup_pending', lease_id = $2, \
                        lease_until = clock_timestamp() - interval '1 second', \
                        attempt = 1, result = $3 \
                  WHERE job_id = $1",
            )
            .bind(report.job_id)
            .bind(Uuid::now_v7())
            .bind(&tampered)
            .execute(&pool)
            .await?;
            let lease = compactor.claim_next().await?.expect("reclaimed lease");
            let error = sealer
                .seal_window(window, &lease)
                .await
                .expect_err("incomplete stored result must fail");
            assert_eq!(error.code(), "compaction.reconciliation_failed", "{label}");
            let job =
                sqlx::query("SELECT status, last_error FROM ops.compaction_jobs WHERE job_id = $1")
                    .bind(report.job_id)
                    .fetch_one(&pool)
                    .await?;
            assert_eq!(job.try_get::<String, _>("status")?, "failed", "{label}");
            assert_eq!(
                job.try_get::<Option<String>, _>("last_error")?.as_deref(),
                Some("compaction.reconciliation_failed"),
                "{label}"
            );
        }
        assert_eq!(unmarked_events(&pool, window).await.len(), 2);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn resume_cleanup_rejects_manifest_notes_mismatch() -> TestResult {
    with_db(async move |pool| {
        let window = past_window(2);
        let _ids = insert_window_events(&pool, window, 2).await;
        let config = test_config();
        let report = seal_report(seal_fresh(&pool, config.clone(), window).await?);
        sqlx::query(
            "UPDATE events.events SET compacted_seq = NULL, compacted_at = NULL \
              WHERE occurred_at >= $1 AND occurred_at < $2",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .execute(&pool)
        .await?;
        sqlx::query(
            "UPDATE events.block_manifest \
                SET notes = jsonb_set(notes, '{job_id}', \
                                      '\"00000000-0000-0000-0000-000000000001\"') \
              WHERE scope = 'dataset' AND epoch = $1",
        )
        .bind(report.manifest_epoch)
        .execute(&pool)
        .await?;
        sqlx::query(
            "UPDATE ops.compaction_jobs \
                SET status = 'cleanup_pending', lease_id = $2, \
                    lease_until = clock_timestamp() - interval '1 second', \
                    result = jsonb_set(result, '{phase}', '\"cleanup_pending\"') \
              WHERE job_id = $1",
        )
        .bind(report.job_id)
        .bind(Uuid::now_v7())
        .execute(&pool)
        .await?;

        let compactor = Compactor::new(pool.clone(), config.clone())?;
        let lease = compactor.claim_next().await?.expect("reclaimed lease");
        let sealer = Sealer::new(pool.clone(), config)?;
        let error = sealer
            .seal_window(window, &lease)
            .await
            .expect_err("manifest notes mismatch must fail");
        assert_eq!(error.code(), "compaction.reconciliation_failed");
        assert_eq!(unmarked_events(&pool, window).await.len(), 2);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn empty_window_rechecks_rows_before_sealing() -> TestResult {
    with_db(async move |pool| {
        let window = past_window(2);
        let mut config = test_config();
        config.retry_backoff = Duration::zero();
        let compactor = Compactor::new(pool.clone(), config.clone())?;
        let job_id = match compactor.enqueue_window(window).await? {
            open_engage_storage::compaction::EnqueueOutcome::Enqueued(id) => id,
            other => panic!("expected Enqueued, got {other:?}"),
        };
        let lease = compactor.claim_next().await?.expect("lease");

        // Hold the job row so the sealer blocks inside complete_empty's transaction.
        let mut blocker = pool.begin().await?;
        sqlx::query("SELECT job_id FROM ops.compaction_jobs WHERE job_id = $1 FOR UPDATE")
            .bind(job_id)
            .fetch_one(&mut *blocker)
            .await?;

        let sealer = Sealer::new(pool.clone(), config.clone())?;
        let task = tokio::spawn(async move { sealer.seal_window(window, &lease).await });
        let pool_poll = pool.clone();
        let waiting = poll_until(|| {
            let pool = pool_poll.clone();
            async move {
                let count: i64 =
                    sqlx::query_scalar("SELECT count(*)::bigint FROM pg_locks WHERE NOT granted")
                        .fetch_one(&pool)
                        .await
                        .unwrap_or(0);
                count >= 1
            }
        })
        .await;
        assert!(waiting, "sealer must wait for the job row lock");

        let late_id = insert_event(
            &pool,
            window.window_start + Duration::seconds(5),
            json!({"index": 0}),
            0,
        )
        .await;
        blocker.rollback().await?;

        let result = tokio::time::timeout(StdDuration::from_secs(15), task)
            .await
            .expect("sealer finished")
            .expect("sealer task panicked");
        let error = result.expect_err("late row must abort empty seal");
        assert_eq!(error.code(), "compaction.reconciliation_failed");
        assert_eq!(unmarked_events(&pool, window).await, vec![late_id]);
        assert_eq!(table_count(&pool, "events.block_manifest").await, 0);

        let retry_lease = compactor.claim_next().await?.expect("retry lease");
        assert_eq!(retry_lease.job_id, job_id);
        let retry_sealer = Sealer::new(pool.clone(), config)?;
        let report = seal_report(retry_sealer.seal_window(window, &retry_lease).await?);
        assert_eq!(report.row_count, 1);
        assert!(unmarked_events(&pool, window).await.is_empty());
        assert_eq!(table_count(&pool, "events.block_manifest").await, 1);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn scheduler_skips_sealed_windows_with_unmarked_rows_and_metrics_count_them() -> TestResult {
    with_db(async move |pool| {
        let old = past_window(3);
        let mid = past_window(2);
        let recent = past_window(1);
        let old_ids = insert_window_events(&pool, old, 1).await;
        insert_window_events(&pool, mid, 2).await;
        insert_window_events(&pool, recent, 1).await;
        sqlx::query(
            "INSERT INTO events.compaction_windows \
               (window_start, window_end, tenant_id, state, updated_at) \
             VALUES ($1, $2, NULL, 'sealed', clock_timestamp())",
        )
        .bind(old.window_start)
        .bind(old.window_end)
        .execute(&pool)
        .await?;

        let (unsealed, lag) = storage_metrics::compaction_window_stats(&pool, 3600).await?;
        assert_eq!(
            unsealed, 3,
            "sealed window with unmarked rows must stay visible in metrics"
        );
        assert!(lag > 0.0);

        let mut config = test_config();
        config.max_jobs_per_run = 1;
        let compactor = Compactor::new(pool.clone(), config)?;
        let budget = CompactionBudget::new(10)?;
        let run = compactor.run_once(budget).await?;
        assert_eq!(run.enqueued, 1);
        assert_eq!(run.sealed, 1);
        assert_eq!(run.job_durations[0].0, "seal");
        assert_eq!(run.job_durations[0].1, "total");
        assert!(run.job_durations[0].2 > StdDuration::ZERO);
        for phase in ["block_encode", "block_verify", "manifest_commit", "cleanup"] {
            let observed = run
                .job_durations
                .iter()
                .find(|(kind, label, _)| kind == "seal" && label == phase)
                .unwrap_or_else(|| panic!("missing child phase duration {phase}"));
            assert!(
                observed.2 > StdDuration::ZERO,
                "{phase} duration must be > 0"
            );
        }
        assert_eq!(table_count(&pool, "ops.compaction_jobs").await, 1);
        let job_window: (DateTime<Utc>, DateTime<Utc>) =
            sqlx::query_as("SELECT window_start, window_end FROM ops.compaction_jobs LIMIT 1")
                .fetch_one(&pool)
                .await?;
        assert_eq!(
            (job_window.0, job_window.1),
            (mid.window_start, mid.window_end)
        );
        assert_eq!(
            unmarked_events(&pool, old).await,
            old_ids,
            "sealed window rows are not re-sealed"
        );
        assert!(unmarked_events(&pool, mid).await.is_empty());
        assert_eq!(unmarked_events(&pool, recent).await.len(), 1);
        let (unsealed, lag) = storage_metrics::compaction_window_stats(&pool, 3600).await?;
        assert_eq!(unsealed, 2);
        assert!(lag > 0.0);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn amplification_accounting_matches_documented_approximations() -> TestResult {
    with_db(async move |pool| {
        let window = past_window(2);
        insert_window_events(&pool, window, 3).await;
        let config = test_config();
        let report = seal_report(seal_fresh(&pool, config, window).await?);
        assert!(report.logical_input_bytes > 0);
        assert!(report.bytes_written > 0);
        assert_eq!(
            report.bytes_read,
            report.logical_input_bytes + report.bytes_written
        );
        assert_eq!(report.wal_bytes, report.bytes_written);
        assert_eq!(report.temp_bytes_peak, 0);
        let job = sqlx::query(
            "SELECT bytes_read, bytes_written, wal_bytes, temp_bytes_peak, \
                    rows_in, rows_out \
               FROM ops.compaction_jobs WHERE job_id = $1",
        )
        .bind(report.job_id)
        .fetch_one(&pool)
        .await?;
        assert_eq!(job.try_get::<i64, _>("bytes_read")?, report.bytes_read);
        assert_eq!(
            job.try_get::<i64, _>("bytes_written")?,
            report.bytes_written
        );
        assert_eq!(job.try_get::<i64, _>("wal_bytes")?, report.wal_bytes);
        assert_eq!(job.try_get::<i64, _>("temp_bytes_peak")?, 0);
        assert_eq!(job.try_get::<i64, _>("rows_in")?, 3);
        assert_eq!(job.try_get::<i64, _>("rows_out")?, 3);
        let amplification = storage_metrics::compaction_amplification(&pool).await?;
        assert_eq!(amplification.input_bytes, report.logical_input_bytes);
        assert_eq!(amplification.output_bytes, report.bytes_written);
        assert_eq!(amplification.wal_bytes, report.bytes_written);
        assert_eq!(amplification.temp_bytes_peak, 0);
        Ok(())
    })
    .await
}
