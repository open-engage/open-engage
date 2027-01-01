#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! DUR-003 durable segment dirty-user adapter smoke tests on PostgreSQL 18.

use open_engage_contracts::Config;
use open_engage_domain::CustomerId;
use open_engage_engine::segments::{self, EvaluatorMode, SegmentRuntime};
use open_engage_storage::StorageError;
use open_engage_storage::durable::RuntimeError;
use open_engage_storage::segments as store;
use open_engage_storage::segments::{
    DirtyTaskOutcome, DirtyUsers, DirtyUsersConfig, SegmentIds, drain_dirty_bridge,
};
use open_engage_testkit::TestDb;
use serde_json::{Value, json};
use sqlx::PgPool;
use uuid::Uuid;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn cfg() -> Config {
    Config {
        database_url: String::new(),
        master_key: Vec::new(),
        pii_hash_key: Vec::new(),
        kdl_dsn: None,
        export_dir: String::new(),
        http_addr: String::new(),
        metrics_public: false,
        allow_insecure_webhooks: false,
    }
}

async fn seed_profile(pool: &PgPool, user: &str, attrs: serde_json::Value) -> TestResult {
    sqlx::query(
        "INSERT INTO identity.profiles (user_id, attributes) VALUES ($1, $2) \
         ON CONFLICT (user_id) DO UPDATE SET attributes = EXCLUDED.attributes",
    )
    .bind(user)
    .bind(attrs)
    .execute(pool)
    .await?;
    Ok(())
}

async fn dynamic_segment(pool: &PgPool, name: &str) -> TestResult<store::Segment> {
    Ok(store::create_segment(
        pool,
        name,
        None,
        "dynamic",
        Some(json!({"type": "attribute", "attribute": "country", "op": "eq", "value": "TR"})),
        None,
    )
    .await?)
}

#[tokio::test]
async fn durable_enqueue_claim_fences_replays_and_evaluates() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let pool = &db.pool;
        seed_profile(pool, "usr_a", json!({"country": "TR"})).await?;
        seed_profile(pool, "usr_tick", json!({"country": "TR"})).await?;
        let seg = dynamic_segment(pool, "dur003 dyn").await?;
        let adapter = DirtyUsers::new(DirtyUsersConfig::default())?;

        let mut tx = pool.begin().await?;
        adapter
            .enqueue(
                &mut tx,
                CustomerId::try_new("usr_a")?,
                SegmentIds(Vec::new()),
            )
            .await?;
        tx.commit().await?;
        assert_eq!(store::current_user_epoch(pool, "usr_a").await?, 1);
        let pending: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM ops.tasks WHERE kind = $1 AND status = 'pending' \
             AND payload ->> 'user_id' = 'usr_a'",
        )
        .bind(store::KIND_DIRTY_USER)
        .fetch_one(pool)
        .await?;
        assert_eq!(pending, 1);

        let first = adapter.claim_due(pool).await?;
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].user_id, "usr_a");
        assert_eq!(first[0].epoch, 1);
        assert_eq!(first[0].task.attempts, 1);

        // Newer input while claimed replays the task without membership writes.
        let mut tx = pool.begin().await?;
        adapter
            .enqueue(
                &mut tx,
                CustomerId::try_new("usr_a")?,
                SegmentIds(Vec::new()),
            )
            .await?;
        tx.commit().await?;
        let stale_eval = store::Evaluation {
            segment_id: seg.segment_id,
            user_id: "usr_a",
            rule_version: seg.rule_version,
            matched: true,
            expected_epoch: Some(first[0].epoch),
        };
        assert_eq!(
            adapter.apply_claimed(pool, &first[0], &[stale_eval]).await?,
            DirtyTaskOutcome::Replayed
        );
        assert_eq!(store::count_members(pool, seg.segment_id).await?, 0);
        let state: (String, i64) = sqlx::query_as(
            "SELECT status, fencing_token FROM ops.tasks WHERE id = $1",
        )
        .bind(first[0].task.lease.task_id)
        .fetch_one(pool)
        .await?;
        assert_eq!(state, ("pending".to_string(), 1));

        let second = adapter.claim_due(pool).await?;
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].epoch, 2);
        let current_eval = store::Evaluation {
            segment_id: seg.segment_id,
            user_id: "usr_a",
            rule_version: seg.rule_version,
            matched: true,
            expected_epoch: Some(second[0].epoch),
        };
        assert_eq!(
            adapter.apply_claimed(pool, &second[0], &[current_eval]).await?,
            DirtyTaskOutcome::Completed {
                added: 1,
                removed: 0
            }
        );
        assert_eq!(store::count_members(pool, seg.segment_id).await?, 1);

        // Expired claim is reclaimed; the stale owner cannot settle.
        let mut tx = pool.begin().await?;
        adapter
            .enqueue(
                &mut tx,
                CustomerId::try_new("usr_tick")?,
                SegmentIds(vec![seg.segment_id]),
            )
            .await?;
        tx.commit().await?;
        let stale_claim = adapter.claim_due(pool).await?;
        assert_eq!(stale_claim.len(), 1);
        sqlx::query("UPDATE ops.tasks SET lease_until = now() - interval '1 second' WHERE id = $1")
            .bind(stale_claim[0].task.lease.task_id)
            .execute(pool)
            .await?;
        assert_eq!(adapter.reclaim_expired(pool).await?.requeued, 1);
        let live = adapter.claim_due(pool).await?;
        assert_eq!(live.len(), 1);
        assert_ne!(
            live[0].task.lease.fencing_token,
            stale_claim[0].task.lease.fencing_token
        );
        let stale_eval = store::Evaluation {
            segment_id: seg.segment_id,
            user_id: "usr_tick",
            rule_version: seg.rule_version,
            matched: true,
            expected_epoch: Some(stale_claim[0].epoch),
        };
        let error = adapter
            .apply_claimed(pool, &stale_claim[0], &[stale_eval])
            .await
            .expect_err("stale lease must be rejected");
        assert!(matches!(
            error,
            StorageError::Runtime(RuntimeError::StaleLease { .. })
        ));
        assert_eq!(store::count_members(pool, seg.segment_id).await?, 1);
        let live_eval = store::Evaluation {
            segment_id: seg.segment_id,
            user_id: "usr_tick",
            rule_version: seg.rule_version,
            matched: true,
            expected_epoch: Some(live[0].epoch),
        };
        assert_eq!(
            adapter.apply_claimed(pool, &live[0], &[live_eval]).await?,
            DirtyTaskOutcome::Completed {
                added: 1,
                removed: 0
            }
        );
        assert_eq!(store::count_members(pool, seg.segment_id).await?, 2);

        // Worker path settles through the durable runtime.
        seed_profile(pool, "usr_worker", json!({"country": "TR"})).await?;
        let mut tx = pool.begin().await?;
        adapter
            .enqueue(
                &mut tx,
                CustomerId::try_new("usr_worker")?,
                SegmentIds(Vec::new()),
            )
            .await?;
        tx.commit().await?;
        segments::tick_with_runtime(pool, &cfg(), EvaluatorMode::Legacy, SegmentRuntime::Durable)
            .await?;
        assert_eq!(store::count_members(pool, seg.segment_id).await?, 3);
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn bridge_drain_and_absence_sweep_preserve_semantics() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let pool = &db.pool;
        seed_profile(pool, "usr_bridge", json!({"country": "TR"})).await?;
        let seg = dynamic_segment(pool, "dur003 bridge").await?;
        sqlx::query(
            "INSERT INTO segments.segment_dirty_users (user_id, segment_ids, reason) \
             VALUES ($1, $2, 'event')",
        )
        .bind("usr_bridge")
        .bind(Vec::<Uuid>::new())
        .execute(pool)
        .await?;
        let adapter = DirtyUsers::new(DirtyUsersConfig::default())?;
        assert_eq!(adapter.bridge_legacy_rows(pool).await?.rows_bridged, 1);
        assert_eq!(adapter.bridge_legacy_rows(pool).await?.rows_bridged, 0);
        let legacy_rows: i64 = sqlx::query_scalar("SELECT count(*) FROM segments.segment_dirty_users")
            .fetch_one(pool)
            .await?;
        assert_eq!(legacy_rows, 0);
        assert_eq!(
            store::current_user_epoch(pool, "usr_bridge").await?,
            0,
            "bridge must not bump epochs"
        );
        let bridged: (Value, i64) = sqlx::query_as(
            "SELECT payload, count(*) OVER () FROM ops.tasks WHERE kind = $1",
        )
        .bind(store::KIND_DIRTY_USER)
        .fetch_one(pool)
        .await?;
        assert_eq!(bridged.0["user_id"], "usr_bridge");
        assert_eq!(bridged.1, 1);

        let drained = drain_dirty_bridge(pool, 100).await?;
        assert_eq!((drained.tasks_deleted, drained.legacy_restored), (1, 1));
        let restored: (Vec<Uuid>, String, bool) = sqlx::query_as(
            "SELECT segment_ids, reason, lease_id IS NULL \
             FROM segments.segment_dirty_users WHERE user_id = 'usr_bridge'",
        )
        .fetch_one(pool)
        .await?;
        assert_eq!(restored, (Vec::new(), "event".to_string(), true));
        assert_eq!(drain_dirty_bridge(pool, 100).await?.tasks_deleted, 0);
        sqlx::query("DELETE FROM segments.segment_dirty_users")
            .execute(pool)
            .await?;

        // Absence sweep enqueue does not bump epochs; apply fences and bumps.
        assert_eq!(adapter.enqueue_absence_sweep(pool, 50).await?, 1);
        assert_eq!(store::current_user_epoch(pool, "usr_bridge").await?, 0);
        let absent = adapter.claim_due(pool).await?;
        assert_eq!(absent.len(), 1);
        assert_eq!(absent[0].reason, "absence_sweep");
        assert_eq!(absent[0].epoch, 0);
        let evaluation = store::Evaluation {
            segment_id: seg.segment_id,
            user_id: "usr_bridge",
            rule_version: seg.rule_version,
            matched: true,
            expected_epoch: Some(absent[0].epoch),
        };
        assert_eq!(
            adapter.apply_claimed(pool, &absent[0], &[evaluation]).await?,
            DirtyTaskOutcome::Completed {
                added: 1,
                removed: 0
            }
        );
        assert_eq!(store::current_user_epoch(pool, "usr_bridge").await?, 1);
        assert_eq!(store::count_members(pool, seg.segment_id).await?, 1);

        let mut conn = pool.acquire().await?;
        let bad_reason = adapter
            .enqueue_users(&mut conn, &["usr_bridge"], &[], "bogus")
            .await
            .expect_err("reason must validate");
        assert!(matches!(
            bad_reason,
            StorageError::Runtime(RuntimeError::InvalidInput {
                code: "runtime.invalid_reason",
                ..
            })
        ));
        let bad_user = adapter
            .enqueue_users(&mut conn, &["bad user"], &[], "event")
            .await
            .expect_err("user must validate");
        assert!(matches!(
            bad_user,
            StorageError::Runtime(RuntimeError::InvalidInput {
                code: "runtime.invalid_user_id",
                ..
            })
        ));
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}
