#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use open_engage_storage::journeys as store;
use open_engage_testkit::TestDb;
use serde_json::json;
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn wait_definition() -> serde_json::Value {
    json!({
        "trigger": {"type": "api"},
        "entry_node_id": "wait",
        "nodes": [
            {"id": "wait", "type": "wait_duration", "duration": "P1D"},
            {"id": "end", "type": "end", "outcome": "completed"}
        ],
        "edges": [{"from": "wait", "to": "end", "label": "next"}]
    })
}

#[tokio::test]
async fn waiting_runs_rotate_and_user_scan_is_not_blocked_by_global_waiters() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let journey =
            store::create_journey(&db.pool, "recovery", "always", wait_definition(), None).await?;
        store::activate_journey(&db.pool, journey.journey_id, journey.version).await?;
        let mut run_ids = Vec::new();
        for user in ["usr_a", "usr_b", "usr_c"] {
            let run = store::create_run(
                &db.pool,
                journey.journey_id,
                journey.version,
                user,
                1,
                "wait",
                json!({"trigger_type": "api"}),
            )
            .await?;
            sqlx::query("UPDATE journeys.journey_runs SET status='waiting' WHERE run_id=$1")
                .bind(run.run_id)
                .execute(&db.pool)
                .await?;
            run_ids.push(run.run_id);
        }
        run_ids.sort();

        let first = store::next_waiting_runs_page(&db.pool, 2).await?;
        assert_eq!(first.len(), 2);
        assert_eq!(
            first.iter().map(|r| r.run_id).collect::<Vec<_>>(),
            run_ids[..2]
        );
        let second = store::next_waiting_runs_page(&db.pool, 2).await?;
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].run_id, run_ids[2]);
        let wrapped = store::next_waiting_runs_page(&db.pool, 2).await?;
        assert_eq!(wrapped.len(), 2);
        assert_eq!(
            wrapped.iter().map(|r| r.run_id).collect::<Vec<_>>(),
            run_ids[..2]
        );

        let target = format!("usr_target_{}", Uuid::now_v7().simple());
        let target_run = store::create_run(
            &db.pool,
            journey.journey_id,
            journey.version,
            &target,
            1,
            "wait",
            json!({"trigger_type": "api"}),
        )
        .await?;
        sqlx::query("UPDATE journeys.journey_runs SET status='waiting' WHERE run_id=$1")
            .bind(target_run.run_id)
            .execute(&db.pool)
            .await?;
        sqlx::query(
            "INSERT INTO journeys.journey_runs \
             (journey_id, journey_version, user_id, entry_epoch, current_node_id, status, context, updated_at) \
             SELECT $1, $2, 'usr_bulk_' || n, 1, 'wait', 'waiting', '{}'::jsonb, \
                    clock_timestamp() - interval '1 hour' + make_interval(secs => n) \
             FROM generate_series(1, 205) n",
        )
        .bind(journey.journey_id)
        .bind(journey.version)
        .execute(&db.pool)
        .await?;
        sqlx::query("UPDATE journeys.journey_runs SET updated_at=clock_timestamp() WHERE run_id=$1")
            .bind(target_run.run_id)
            .execute(&db.pool)
            .await?;

        let global = store::list_waiting_runs(&db.pool, 200).await?;
        assert!(global.iter().all(|run| run.user_id != target));
        let scoped = store::list_waiting_runs_for_user(&db.pool, &target, 200).await?;
        assert_eq!(scoped.len(), 1);
        assert_eq!(scoped[0].run_id, target_run.run_id);
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn scheduled_fanout_preserves_snapshot_and_dedupes_replayed_occurrence() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        for user in ["usr_a", "usr_b", "usr_c"] {
            sqlx::query("INSERT INTO identity.profiles (user_id) VALUES ($1)")
                .bind(user)
                .execute(&db.pool)
                .await?;
        }
        let segment = open_engage_storage::segments::create_segment(
            &db.pool,
            "scheduled-audience",
            None,
            "static",
            None,
            None,
        )
        .await?;
        for user in ["usr_a", "usr_b"] {
            open_engage_storage::segments::apply_membership(
                &db.pool,
                segment.segment_id,
                user,
                true,
                1,
            )
            .await?;
        }
        let def = json!({
            "trigger": {
                "type": "scheduled",
                // Never-matching calendar date isolates this test to the
                // explicitly inserted occurrence (materialize_scheduled does
                // not add a cron occurrence at current membership).
                "cron": "0 0 31 2 *",
                "timezone": "UTC",
                "segment_id": segment.segment_id.to_string()
            },
            "entry_node_id": "end",
            "nodes": [{"id": "end", "type": "end", "outcome": "completed"}],
            "edges": []
        });
        let journey =
            store::create_journey(&db.pool, "scheduled-flow", "always", def, None).await?;
        store::activate_journey(&db.pool, journey.journey_id, journey.version).await?;

        let signal = Uuid::now_v7();
        sqlx::query(
            "INSERT INTO journeys.journey_signals \
             (signal_id, signal_type, dedupe_key, user_id, occurred_at, payload) \
             VALUES ($1, 'scheduled', $2, 'system', clock_timestamp(), $3)",
        )
        .bind(signal)
        .bind(format!("scheduled:{}:occ-1", journey.journey_id))
        .bind(json!({
            "journey_id": journey.journey_id.to_string(),
            "segment_id": segment.segment_id.to_string()
        }))
        .execute(&db.pool)
        .await?;

        // Snapshot at occurrence time, then change live membership before the
        // worker processes its bounded pages.
        store::ensure_scheduled_snapshot(&db.pool, signal, segment.segment_id).await?;
        open_engage_storage::segments::apply_membership(
            &db.pool,
            segment.segment_id,
            "usr_b",
            false,
            1,
        )
        .await?;
        open_engage_storage::segments::apply_membership(
            &db.pool,
            segment.segment_id,
            "usr_c",
            true,
            1,
        )
        .await?;

        open_engage_engine::journeys::tick(&db.pool, &scheduled_config()).await?;
        let created: Vec<String> = sqlx::query_scalar(
            "SELECT user_id FROM journeys.journey_runs WHERE journey_id=$1 ORDER BY user_id",
        )
        .bind(journey.journey_id)
        .fetch_all(&db.pool)
        .await?;
        assert_eq!(created, vec!["usr_a".to_string(), "usr_b".to_string()]);

        // Replay the same occurrence after runs are terminal under `always`:
        // the per-occurrence dedupe prevents a second run.
        sqlx::query("UPDATE journeys.journey_runs SET status='completed', ended_at=clock_timestamp() WHERE journey_id=$1")
            .bind(journey.journey_id)
            .execute(&db.pool)
            .await?;
        sqlx::query(
            "UPDATE journeys.journey_signals SET status='processing', lease_id=uuidv7(), \
             lease_until=clock_timestamp()-interval '1 second' WHERE signal_id=$1",
        )
        .bind(signal)
        .execute(&db.pool)
        .await?;
        open_engage_engine::journeys::tick(&db.pool, &scheduled_config()).await?;
        let total: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM journeys.journey_runs WHERE journey_id=$1",
        )
        .bind(journey.journey_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(total, 2, "replayed occurrence must not create a second run");
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

fn scheduled_config() -> open_engage_contracts::Config {
    open_engage_contracts::Config {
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
