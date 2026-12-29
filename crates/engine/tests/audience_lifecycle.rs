use open_engage_contracts::Config;
use open_engage_storage::segments as store;
use open_engage_testkit::TestDb;
use serde_json::{json, Value};
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn test_err(message: &str) -> Box<dyn std::error::Error> {
    Box::new(std::io::Error::other(message.to_string()))
}

fn cfg() -> Config {
    Config {
        database_url: String::new(),
        master_key: Vec::new(),
        pii_hash_key: Vec::new(),
        kdl_dsn: None,
        export_dir: std::env::temp_dir()
            .join(format!("oe-audience-test-{}", Uuid::now_v7()))
            .to_string_lossy()
            .to_string(),
        http_addr: String::new(),
        metrics_public: false,
        allow_insecure_webhooks: false,
    }
}

async fn seed_profile(pool: &sqlx::PgPool, user: &str, attrs: serde_json::Value) -> TestResult {
    sqlx::query(
        "INSERT INTO identity.profiles (user_id, attributes) VALUES ($1,$2) \
         ON CONFLICT (user_id) DO UPDATE SET attributes=EXCLUDED.attributes",
    )
    .bind(user)
    .bind(attrs)
    .execute(pool)
    .await?;
    Ok(())
}

#[tokio::test]
async fn rule_capture_goes_beyond_preview_and_freezes_membership() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let pool = &db.pool;
        sqlx::query(
            "INSERT INTO identity.profiles (user_id, attributes) \
             SELECT 'usr_'||lpad(n::text,4,'0'), '{\"country\":\"TR\"}'::jsonb \
             FROM generate_series(1,505) n",
        )
        .execute(pool)
        .await?;
        let rule = json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"});
        let keys = open_engage_engine::identity::IdentityKeys {
            pii_hash_key: vec![1; 32],
            master_key: vec![0; 32],
            kdl: pool.clone(),
        };
        let preview = open_engage_engine::segments::preview_rule(pool, &keys, &rule, 5).await?;
        assert_eq!(preview["count"], 500);
        assert_eq!(preview["count_exact"], false);

        let seg =
            store::create_segment(pool, "capture", None, "static", Some(rule.clone()), None)
                .await?;
        assert_eq!(seg.kind, "static");
        assert_eq!(seg.rule, None);
        assert_eq!(seg.membership_origin, "snapshot");
        assert_eq!(seg.membership_status, "pending");
        assert!(!seg.member_count_exact);
        let signals: i64 = sqlx::query_scalar("SELECT count(*) FROM journeys.journey_signals")
            .fetch_one(pool)
            .await?;
        assert_eq!(signals, 0);
        let native_jobs: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM delivery.jobs WHERE kind='segment.snapshot'",
        )
        .fetch_one(pool)
        .await?;
        assert_eq!(native_jobs, 1);
        let snapshot_rule: Option<serde_json::Value> = sqlx::query_scalar(
            "SELECT source_rule FROM segments.segment_snapshots WHERE target_segment_id=$1",
        )
        .bind(seg.segment_id)
        .fetch_one(pool)
        .await?;
        assert_eq!(snapshot_rule, Some(rule.clone()));

        open_engage_engine::segments::tick(pool, &cfg()).await?;
        let ready = store::get_segment(pool, seg.segment_id)
            .await?
            .ok_or_else(|| test_err("captured segment missing"))?;
        assert_eq!(ready.membership_status, "ready");
        assert!(ready.member_count_exact);
        assert_eq!(ready.member_count, 505);
        assert!(ready.captured_at.is_some());
        assert_eq!(store::count_members(pool, seg.segment_id).await?, 505);
        let signals: i64 = sqlx::query_scalar("SELECT count(*) FROM journeys.journey_signals")
            .fetch_one(pool)
            .await?;
        assert_eq!(signals, 0, "static capture must not emit transitions");

        // Mutate profile data and introduce a new match: dynamic membership
        // follows the equal-size substitution while the frozen snapshot keeps
        // the exact original identities (not just the same count).
        let frozen_ids = store::member_ids(pool, seg.segment_id).await?;
        sqlx::query("UPDATE identity.profiles SET attributes='{\"country\":\"US\"}' WHERE user_id='usr_0001'")
            .execute(pool)
            .await?;
        seed_profile(pool, "usr_new", json!({"country":"TR"})).await?;
        store::upsert_dirty(pool, "usr_0001", &[], "profile").await?;
        store::upsert_dirty(pool, "usr_new", &[], "profile").await?;
        let dynamic = store::create_segment(
            pool,
            "dynamic compare",
            None,
            "dynamic",
            Some(json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"})),
            None,
        )
        .await?;
        open_engage_engine::segments::tick(pool, &cfg()).await?;
        let dynamic_ids = store::member_ids(pool, dynamic.segment_id).await?;
        assert_eq!(frozen_ids.len(), 505);
        assert_eq!(dynamic_ids.len(), 505);
        assert!(frozen_ids.contains(&"usr_0001".to_string()));
        assert!(!frozen_ids.contains(&"usr_new".to_string()));
        assert!(!dynamic_ids.contains(&"usr_0001".to_string()));
        assert!(dynamic_ids.contains(&"usr_new".to_string()));
        assert_ne!(frozen_ids, dynamic_ids);
        assert_eq!(store::member_ids(pool, seg.segment_id).await?, frozen_ids);

        // CSV cannot mutate a frozen snapshot.
        let err = match open_engage_engine::segments::import_static_members(
            pool,
            &ready,
            "user_id\nusr_new\n",
        )
        .await
        {
            Ok(_) => return Err(test_err("frozen snapshot rejects CSV")),
            Err(error) => error,
        };
        assert!(err.to_string().contains("segment_frozen"), "{err}");
        assert_eq!(store::member_ids(pool, seg.segment_id).await?, frozen_ids);
        Ok(())
    }
    .await;
    db.teardown().await?;
    result
}

#[tokio::test]
async fn source_snapshot_requires_ready_version_and_keeps_provenance() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let pool = &db.pool;
        seed_profile(pool, "usr_a", json!({"country":"TR"})).await?;
        let rule = json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"});
        let dynamic =
            store::create_segment(pool, "dynamic", None, "dynamic", Some(rule), None).await?;
        assert_eq!(dynamic.membership_status, "pending");
        let err = match store::snapshot_segment(pool, dynamic.segment_id, "too early", None).await {
            Ok(_) => return Err(test_err("pending rule version must reject snapshot")),
            Err(error) => error,
        };
        assert!(err.to_string().contains("segment_not_ready"), "{err}");
        open_engage_engine::segments::tick(pool, &cfg()).await?;
        let ready = store::get_segment(pool, dynamic.segment_id)
            .await?
            .ok_or_else(|| test_err("dynamic segment not ready"))?;
        assert_eq!(ready.membership_status, "ready");

        let target = store::snapshot_segment(pool, dynamic.segment_id, "frozen", None).await?;
        assert_eq!(target.kind, "static");
        assert_eq!(target.membership_origin, "snapshot");
        assert_eq!(target.membership_status, "ready");
        assert_eq!(target.snapshot_of, Some(dynamic.segment_id));
        assert_eq!(target.snapshot_rule_version, Some(1));
        assert_eq!(target.member_count, 1);
        assert!(target.member_count_exact);
        assert!(target.captured_at.is_some());

        // Later identity/data changes do not reevaluate the frozen target.
        seed_profile(pool, "usr_b", json!({"country":"US"})).await?;
        store::upsert_dirty(pool, "usr_b", &[], "profile").await?;
        open_engage_engine::segments::tick(pool, &cfg()).await?;
        assert_eq!(store::count_members(pool, target.segment_id).await?, 1);

        // Deleting the source preserves the target's provenance.
        store::delete_segment(pool, dynamic.segment_id, "tester").await?;
        let after = store::get_segment(pool, target.segment_id)
            .await?
            .ok_or_else(|| test_err("target did not survive source delete"))?;
        assert_eq!(after.snapshot_of, Some(dynamic.segment_id));
        assert_eq!(after.membership_origin, "snapshot");
        Ok(())
    }
    .await;
    db.teardown().await?;
    result
}

#[tokio::test]
async fn stale_evaluation_and_erasure_cannot_resurrect_membership() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let pool = &db.pool;
        seed_profile(pool, "usr_stale", json!({"country":"TR"})).await?;
        let rule = json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"});
        let seg =
            store::create_segment(pool, "stale", None, "dynamic", Some(rule.clone()), None).await?;
        open_engage_engine::segments::tick(pool, &cfg()).await?;
        assert_eq!(
            store::member_ids(pool, seg.segment_id).await?,
            vec!["usr_stale"]
        );

        let preds = open_engage_engine::segments::collect_event_preds(&rule);
        let stale_input =
            store::evaluation_inputs(pool, store::Candidates::User("usr_stale"), &preds, &[])
                .await?
                .pop()
                .ok_or_else(|| test_err("stale input missing"))?;
        let stale = store::Evaluation {
            segment_id: seg.segment_id,
            user_id: "usr_stale",
            rule_version: seg.rule_version,
            matched: true,
            expected_epoch: Some(stale_input.epoch),
        };
        // Newer input changes the result and the dirty worker exits the user.
        seed_profile(pool, "usr_stale", json!({"country":"US"})).await?;
        store::upsert_dirty(pool, "usr_stale", &[], "profile").await?;
        open_engage_engine::segments::tick(pool, &cfg()).await?;
        assert!(store::member_ids(pool, seg.segment_id).await?.is_empty());
        let before: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM journeys.journey_signals WHERE signal_type='segment_enter'",
        )
        .fetch_one(pool)
        .await?;

        // Applying the stale evaluation (old epoch) must be a no-op and emit
        // no signal even though its rule version still matches.
        assert_eq!(
            store::apply_evaluations(pool, &[stale], None).await?,
            (0, 0)
        );
        assert!(store::member_ids(pool, seg.segment_id).await?.is_empty());
        let after: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM journeys.journey_signals WHERE signal_type='segment_enter'",
        )
        .fetch_one(pool)
        .await?;
        assert_eq!(before, after);

        // Erasure fence: a stale matched row for an erased profile cannot be
        // re-inserted even with the same epoch.
        seed_profile(pool, "usr_erase", json!({"country":"TR"})).await?;
        store::upsert_dirty(pool, "usr_erase", &[], "profile").await?;
        open_engage_engine::segments::tick(pool, &cfg()).await?;
        assert_eq!(
            store::member_ids(pool, seg.segment_id).await?,
            vec!["usr_erase"]
        );
        let erase_input =
            store::evaluation_inputs(pool, store::Candidates::User("usr_erase"), &preds, &[])
                .await?
                .pop()
                .ok_or_else(|| test_err("erase input missing"))?;
        let stale_erase = store::Evaluation {
            segment_id: seg.segment_id,
            user_id: "usr_erase",
            rule_version: seg.rule_version,
            matched: true,
            expected_epoch: Some(erase_input.epoch),
        };
        let mut tx = pool.begin().await?;
        open_engage_storage::security::delete_identity_rows(&mut tx, &["usr_erase".to_string()])
            .await?;
        tx.commit().await?;
        let checks = all_counts(pool, &seg.segment_id).await?;
        assert_eq!(checks.1, 0, "membership removed");
        let _ = checks;
        let (_, removed) = store::apply_evaluations(pool, &[stale_erase], None).await?;
        assert_eq!(removed, 0);
        assert!(store::member_ids(pool, seg.segment_id).await?.is_empty());
        Ok(())
    }
    .await;
    db.teardown().await?;
    result
}

async fn all_counts(pool: &sqlx::PgPool, segment: &Uuid) -> Result<(i64, i64), sqlx::Error> {
    let members: i64 =
        sqlx::query_scalar("SELECT count(*) FROM segments.segment_membership WHERE segment_id=$1")
            .bind(segment)
            .fetch_one(pool)
            .await?;
    let defs: i64 =
        sqlx::query_scalar("SELECT member_count FROM segments.segment_defs WHERE segment_id=$1")
            .bind(segment)
            .fetch_one(pool)
            .await?;
    Ok((members, defs))
}

#[tokio::test]
async fn csv_lists_accept_active_only_and_keep_atomic_counts() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let pool = &db.pool;
        let list = store::create_segment(pool, "list", None, "static", None, None).await?;
        assert_eq!(list.membership_origin, "list");
        assert_eq!(list.membership_status, "ready");
        seed_profile(pool, "usr_a", json!({})).await?;
        seed_profile(pool, "usr_b", json!({})).await?;
        sqlx::query(
            "INSERT INTO identity.profiles(user_id,status,merged_into) VALUES ('usr_m','merged','usr_a')",
        )
        .execute(pool)
        .await?;
        let outcome = open_engage_engine::segments::import_static_members(
            pool,
            &list,
            "user_id\nusr_a\nusr_m\nusr_missing\n",
        )
        .await?;
        assert_eq!(outcome.accepted, 1);
        assert_eq!(outcome.rejected, 2);
        assert!(outcome.errors.iter().any(|e| e.code == "profile_merged"));

        // Concurrent uploads serialize and agree with the materialized count.
        let seg_a = list.clone();
        let seg_b = list.clone();
        let ids_b = vec!["usr_b".to_string()];
        let ids_c = vec!["usr_c".to_string()];
        let (r1, r2) = tokio::try_join!(
            store::import_static_members(pool, seg_a.segment_id, 1, &ids_b),
            store::import_static_members(pool, seg_b.segment_id, 1, &ids_c)
        )?;
        let _ = (r1, r2);
        // usr_c has no profile in low-level helper; count still equals rows.
        let (rows, count) = all_counts(pool, &list.segment_id).await?;
        assert_eq!(rows, count, "member_count must equal materialized rows");
        Ok(())
    }
    .await;
    db.teardown().await?;
    result
}

#[tokio::test]
async fn merge_and_unmerge_correct_static_membership() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let pool = &db.pool;
        seed_profile(pool, "usr_1", json!({"country":"TR"})).await?;
        seed_profile(pool, "usr_2", json!({"country":"TR"})).await?;
        let rule = json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"});
        let dynamic = store::create_segment(pool, "dyn", None, "dynamic", Some(rule), None).await?;
        open_engage_engine::segments::tick(pool, &cfg()).await?;
        let snap = store::snapshot_segment(pool, dynamic.segment_id, "snap", None).await?;
        assert_eq!(store::count_members(pool, snap.segment_id).await?, 2);

        let merged =
            open_engage_engine::identity::merge_api(pool, "usr_1", "usr_2", false, None, None)
                .await?;
        let members = store::member_ids(pool, snap.segment_id).await?;
        assert_eq!(
            members,
            vec!["usr_2"],
            "canonical merge collapses static row"
        );
        let after = store::get_segment(pool, snap.segment_id)
            .await?
            .ok_or_else(|| test_err("snapshot missing after merge"))?;
        assert_eq!(after.member_count, 1);
        let merge_id = merged
            .merge_id
            .ok_or_else(|| test_err("merge id missing"))?;
        let _ = open_engage_engine::identity::unmerge_api(pool, merge_id, None, None).await?;
        let restored = store::member_ids(pool, snap.segment_id).await?;
        assert_eq!(
            restored,
            vec!["usr_1", "usr_2"],
            "unmerge restores original static rows"
        );
        let after = store::get_segment(pool, snap.segment_id)
            .await?
            .ok_or_else(|| test_err("snapshot missing after unmerge"))?;
        assert_eq!(after.member_count, 2);
        Ok(())
    }
    .await;
    db.teardown().await?;
    result
}

async fn wait_advisory_lock(pool: &sqlx::PgPool, mode: &str, granted: bool) -> TestResult {
    for _ in 0..100 {
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_locks \
             WHERE locktype='advisory' AND database = (SELECT oid FROM pg_database WHERE datname=current_database()) \
               AND mode=$1 AND granted=$2",
        )
        .bind(mode)
        .bind(granted)
        .fetch_one(pool)
        .await?;
        if count > 0 {
            return Ok(());
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    Err("advisory lock state not observed".into())
}

#[tokio::test]
async fn reconcile_recount_uses_fresh_statement_after_definition_lock() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let pool = &db.pool;
        let rule = json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"});
        let seg =
            store::create_segment(pool, "count-race", None, "dynamic", Some(rule), None).await?;
        let lease = Uuid::now_v7();
        let jobs = store::claim_jobs(pool, "segment.reconcile", lease, 5).await?;
        let job = jobs
            .iter()
            .find(|j| j.payload["segment_id"] == seg.segment_id.to_string())
            .ok_or_else(|| test_err("reconcile job missing"))?;
        let run_id = job.payload["run_id"]
            .as_str()
            .ok_or_else(|| test_err("reconcile job run_id missing"))?
            .parse::<Uuid>()?;
        let claim = store::JobClaim {
            job_id: job.job_id,
            lease_id: lease,
        };

        // Session A holds the definition lock and inserts a member, committing
        // only after Session B has started its finalize.
        let mut lock_tx = pool.begin().await?;
        let _: i32 = sqlx::query_scalar(
            "SELECT rule_version FROM segments.segment_defs WHERE segment_id=$1 FOR UPDATE",
        )
        .bind(seg.segment_id)
        .fetch_one(&mut *lock_tx)
        .await?;
        sqlx::query(
            "INSERT INTO segments.segment_membership(segment_id,user_id,rule_version,source) \
             VALUES ($1,'usr_race',1,'evaluator') ON CONFLICT DO NOTHING",
        )
        .bind(seg.segment_id)
        .execute(&mut *lock_tx)
        .await?;
        sqlx::query("UPDATE segments.segment_defs SET member_count=1 WHERE segment_id=$1")
            .bind(seg.segment_id)
            .execute(&mut *lock_tx)
            .await?;

        let pool_b = pool.clone();
        let finalize = tokio::spawn(async move {
            store::finalize_reconcile_success(
                &pool_b,
                seg.segment_id,
                seg.rule_version,
                run_id,
                1,
                1,
                0,
                Some(claim),
            )
            .await
        });
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        lock_tx.commit().await?;
        let finish = finalize.await??;
        assert_eq!(
            finish,
            store::ReconcileFinish::Completed { member_count: 1 }
        );
        let (def_count, run_count, status, result): (i64, Option<i64>, String, Option<Value>) =
            sqlx::query_as(
                "SELECT d.member_count, r.member_count, j.status, j.result \
                 FROM segments.segment_defs d \
                 JOIN segments.segment_runs r ON r.run_id=$2 \
                 JOIN delivery.jobs j ON j.job_id=$3 WHERE d.segment_id=$1",
            )
            .bind(seg.segment_id)
            .bind(run_id)
            .bind(job.job_id)
            .fetch_one(pool)
            .await?;
        assert_eq!(def_count, 1);
        assert_eq!(run_count, Some(1));
        assert_eq!(status, "completed");
        let result = result.ok_or_else(|| test_err("job result missing"))?;
        assert_eq!(result["member_count"], 1);
        Ok(())
    }
    .await;
    db.teardown().await?;
    result
}

#[tokio::test]
async fn rule_capture_publishes_canonical_identity_after_concurrent_merge() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let pool = &db.pool;
        seed_profile(pool, "usr_a", json!({"country":"TR"})).await?;
        seed_profile(pool, "usr_b", json!({"country":"TR"})).await?;
        let rule = json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"});
        let target =
            store::create_segment(pool, "rule-capture-merge", None, "static", Some(rule), None)
                .await?;

        // Block the capture after it acquires the shared privacy lock and
        // repeatable-read snapshot, on the target definition row.
        let mut blocker = pool.begin().await?;
        let _: i32 = sqlx::query_scalar(
            "SELECT 1 FROM segments.segment_defs WHERE segment_id=$1 FOR UPDATE",
        )
        .bind(target.segment_id)
        .fetch_one(&mut *blocker)
        .await?;
        let pool_tick = pool.clone();
        let tick =
            tokio::spawn(
                async move { open_engage_engine::segments::tick(&pool_tick, &cfg()).await },
            );
        wait_advisory_lock(pool, "ShareLock", true).await?;
        let pool_merge = pool.clone();
        let merge = tokio::spawn(async move {
            open_engage_engine::identity::merge_api(
                &pool_merge,
                "usr_a",
                "usr_b",
                false,
                None,
                None,
            )
            .await
        });
        wait_advisory_lock(pool, "ExclusiveLock", false).await?;
        blocker.commit().await?;
        tick.await??;
        let _ = merge.await??;
        assert_eq!(
            store::member_ids(pool, target.segment_id).await?,
            vec!["usr_b"]
        );
        let state = store::get_segment(pool, target.segment_id)
            .await?
            .ok_or_else(|| test_err("capture target missing"))?;
        assert_eq!(state.membership_status, "ready");
        assert_eq!(state.member_count, 1);
        Ok(())
    }
    .await;
    db.teardown().await?;
    result
}

#[tokio::test]
async fn source_snapshot_serializes_with_concurrent_merge() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let pool = &db.pool;
        seed_profile(pool, "usr_s1", json!({"country":"TR"})).await?;
        seed_profile(pool, "usr_s2", json!({"country":"TR"})).await?;
        let rule = json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"});
        let source =
            store::create_segment(pool, "sync-source", None, "dynamic", Some(rule), None).await?;
        open_engage_engine::segments::tick(pool, &cfg()).await?;
        let mut blocker = pool.begin().await?;
        let _: i32 = sqlx::query_scalar(
            "SELECT 1 FROM segments.segment_defs WHERE segment_id=$1 FOR UPDATE",
        )
        .bind(source.segment_id)
        .fetch_one(&mut *blocker)
        .await?;
        let pool_snap = pool.clone();
        let source_id = source.segment_id;
        let snapshot = tokio::spawn(async move {
            store::snapshot_segment(&pool_snap, source_id, "sync-snapshot", None).await
        });
        wait_advisory_lock(pool, "ShareLock", true).await?;
        let pool_merge = pool.clone();
        let merge = tokio::spawn(async move {
            open_engage_engine::identity::merge_api(
                &pool_merge,
                "usr_s1",
                "usr_s2",
                false,
                None,
                None,
            )
            .await
        });
        wait_advisory_lock(pool, "ExclusiveLock", false).await?;
        blocker.commit().await?;
        let target = snapshot.await??;
        let _ = merge.await??;
        assert_eq!(
            store::member_ids(pool, target.segment_id).await?,
            vec!["usr_s2"]
        );
        assert_eq!(store::count_members(pool, target.segment_id).await?, 1);
        Ok(())
    }
    .await;
    db.teardown().await?;
    result
}

#[tokio::test]
async fn absence_sweep_bumps_epoch_and_fences_stale_reconcile_page() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let pool = &db.pool;
        seed_profile(pool, "usr_sweep", json!({})).await?;
        sqlx::query(
            "INSERT INTO events.events(occurred_at,event_id,user_id,type) \
             VALUES (clock_timestamp() - interval '2 seconds', uuidv7(), 'usr_sweep', 'purchase')",
        )
        .execute(pool)
        .await?;
        let rule = json!({"type":"event","event":"purchase","window":"PT10S","op":"gte","count":1});
        let seg = store::create_segment(
            pool,
            "sweep-fence",
            None,
            "dynamic",
            Some(rule.clone()),
            None,
        )
        .await?;
        open_engage_engine::segments::tick(pool, &cfg()).await?;
        assert_eq!(
            store::member_ids(pool, seg.segment_id).await?,
            vec!["usr_sweep"]
        );

        let preds = open_engage_engine::segments::collect_event_preds(&rule);
        let stale_input =
            store::evaluation_inputs(pool, store::Candidates::User("usr_sweep"), &preds, &[])
                .await?
                .pop()
                .ok_or_else(|| test_err("sweep stale input missing"))?;
        let stale = store::Evaluation {
            segment_id: seg.segment_id,
            user_id: "usr_sweep",
            rule_version: seg.rule_version,
            matched: true,
            expected_epoch: Some(stale_input.epoch),
        };
        // Time-only expiry without a new event or dirty upsert.
        sqlx::query(
            "UPDATE events.events SET occurred_at = clock_timestamp() - interval '20 seconds' \
             WHERE user_id='usr_sweep' AND type='purchase'",
        )
        .execute(pool)
        .await?;
        sqlx::query(
            "INSERT INTO segments.segment_dirty_users(user_id, reason, segment_ids) \
             VALUES ('usr_sweep','absence_sweep','{}'::uuid[]) \
             ON CONFLICT (user_id) DO UPDATE SET reason='absence_sweep', \
               segment_ids='{}'::uuid[], lease_id=NULL, lease_until=NULL, due_at=clock_timestamp()",
        )
        .execute(pool)
        .await?;
        let epoch_before: i64 = sqlx::query_scalar(
            "SELECT generation FROM segments.segment_user_epochs \
             WHERE user_key=sha256(convert_to('usr_sweep','UTF8'))",
        )
        .fetch_one(pool)
        .await?;
        open_engage_engine::segments::tick(pool, &cfg()).await?;
        assert!(store::member_ids(pool, seg.segment_id).await?.is_empty());
        let epoch_after: i64 = sqlx::query_scalar(
            "SELECT generation FROM segments.segment_user_epochs \
             WHERE user_key=sha256(convert_to('usr_sweep','UTF8'))",
        )
        .fetch_one(pool)
        .await?;
        assert!(
            epoch_after > epoch_before,
            "sweep consumption must advance epoch"
        );
        let before_signals: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM journeys.journey_signals WHERE signal_type='segment_enter'",
        )
        .fetch_one(pool)
        .await?;
        assert_eq!(
            store::apply_evaluations(pool, &[stale], None).await?,
            (0, 0)
        );
        assert!(store::member_ids(pool, seg.segment_id).await?.is_empty());
        let after_signals: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM journeys.journey_signals WHERE signal_type='segment_enter'",
        )
        .fetch_one(pool)
        .await?;
        assert_eq!(before_signals, after_signals);
        Ok(())
    }
    .await;
    db.teardown().await?;
    result
}

#[tokio::test]
async fn reclaimed_lease_and_abandoned_run_fences() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let pool = &db.pool;
        let rule = json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"});
        let seg = store::create_segment(pool, "lease-fence", None, "dynamic", Some(rule.clone()), None).await?;
        let job_rows: Vec<(Uuid,)> = sqlx::query_as(
            "SELECT job_id FROM delivery.jobs WHERE kind='segment.reconcile' \
             AND payload->>'segment_id'=$1",
        )
        .bind(seg.segment_id.to_string())
        .fetch_all(pool)
        .await?;
        assert_eq!(job_rows.len(), 1);
        let job_id = job_rows[0].0;
        let payload: Value = sqlx::query_scalar("SELECT payload FROM delivery.jobs WHERE job_id=$1")
            .bind(job_id)
            .fetch_one(pool)
            .await?;
        let run_id = payload["run_id"]
            .as_str()
            .ok_or_else(|| test_err("automatic job did not persist run_id"))?
            .parse::<Uuid>()?;
        let run_status: String = sqlx::query_scalar("SELECT status FROM segments.segment_runs WHERE run_id=$1")
            .bind(run_id)
            .fetch_one(pool)
            .await?;
        assert_eq!(run_status, "running");

        let lease1 = Uuid::now_v7();
        let claimed1 = store::claim_jobs(pool, "segment.reconcile", lease1, 5).await?;
        assert!(claimed1.iter().any(|j| j.job_id == job_id));
        sqlx::query(
            "UPDATE delivery.jobs SET lease_until=clock_timestamp()-interval '1 second' WHERE job_id=$1",
        )
        .bind(job_id)
        .execute(pool)
        .await?;
        let lease2 = Uuid::now_v7();
        let claimed2 = store::claim_jobs(pool, "segment.reconcile", lease2, 5).await?;
        assert!(claimed2.iter().any(|j| j.job_id == job_id));
        let stale_claim = store::JobClaim { job_id, lease_id: lease1 };
        let live_claim = store::JobClaim { job_id, lease_id: lease2 };

        assert!(store::apply_evaluations_for_job(pool, &[], stale_claim).await?.is_none());
        assert_eq!(
            store::finalize_reconcile_success(
                pool, seg.segment_id, seg.rule_version, run_id, 0, 0, 0, Some(stale_claim)
            )
            .await?,
            store::ReconcileFinish::ClaimLost
        );
        assert!(!store::fail_reconcile_attempt(
            pool, stale_claim, seg.segment_id, seg.rule_version, Some(run_id), "stale"
        )
        .await?);
        let (status, lease): (String, Option<Uuid>) =
            sqlx::query_as("SELECT status, lease_id FROM delivery.jobs WHERE job_id=$1")
                .bind(job_id)
                .fetch_one(pool)
                .await?;
        assert_eq!(status, "processing");
        assert_eq!(lease, Some(lease2));
        assert_eq!(
            store::finalize_reconcile_success(
                pool, seg.segment_id, seg.rule_version, run_id, 0, 0, 0, Some(live_claim)
            )
            .await?,
            store::ReconcileFinish::Completed { member_count: 0 }
        );

        // Orphan running rows do not block ready; a later failed run is the
        // latest authoritative outcome and blocks snapshots; a later completed
        // run restores readiness. Enrichment and snapshot guard agree.
        sqlx::query(
            "INSERT INTO segments.segment_runs(segment_id,run_type,rule_version,status,started_at) \
             VALUES ($1,'reconcile',$2,'running',clock_timestamp()+interval '5 seconds')",
        )
        .bind(seg.segment_id)
        .bind(seg.rule_version)
        .execute(pool)
        .await?;
        let state = store::get_segment(pool, seg.segment_id)
            .await?
            .ok_or_else(|| test_err("segment missing after live finalize"))?;
        assert_eq!(state.membership_status, "ready");
        let _ = store::snapshot_segment(pool, seg.segment_id, "ready-empty", None).await?;

        sqlx::query(
            "INSERT INTO segments.segment_runs(segment_id,run_type,rule_version,status,completed_at) \
             VALUES ($1,'reconcile',$2,'failed',clock_timestamp()+interval '6 seconds')",
        )
        .bind(seg.segment_id)
        .bind(seg.rule_version)
        .execute(pool)
        .await?;
        let failed = store::get_segment(pool, seg.segment_id)
            .await?
            .ok_or_else(|| test_err("segment missing after failed run"))?;
        assert_eq!(failed.membership_status, "failed");
        assert!(!failed.member_count_exact);
        let snap_err = match store::snapshot_segment(pool, seg.segment_id, "blocked", None).await {
            Ok(_) => return Err(test_err("failed latest outcome must block snapshot")),
            Err(error) => error,
        };
        assert!(snap_err.to_string().contains("segment_not_ready"), "{snap_err}");

        sqlx::query(
            "INSERT INTO segments.segment_runs(segment_id,run_type,rule_version,status,completed_at) \
             VALUES ($1,'reconcile',$2,'completed',clock_timestamp()+interval '7 seconds')",
        )
        .bind(seg.segment_id)
        .bind(seg.rule_version)
        .execute(pool)
        .await?;
        let ready = store::get_segment(pool, seg.segment_id)
            .await?
            .ok_or_else(|| test_err("segment missing after recovery"))?;
        assert_eq!(ready.membership_status, "ready");
        let _ = store::snapshot_segment(pool, seg.segment_id, "recovered", None).await?;
        Ok(())
    }
    .await;
    db.teardown().await?;
    result
}

#[tokio::test]
async fn scheduled_journey_defers_pending_audience_and_preserves_resumed_snapshot() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let pool = &db.pool;
        seed_profile(pool, "usr_u", json!({"country":"TR"})).await?;
        let rule = json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"});
        let segment =
            store::create_segment(pool, "sched-aud", None, "dynamic", Some(rule), None).await?;
        let def = json!({
            "trigger": {"type":"api"},
            "entry_node_id": "end",
            "nodes": [{"id":"end","type":"end","outcome":"completed"}],
            "edges": []
        });
        let journey = open_engage_storage::journeys::create_journey(
            pool,
            "sched-pending",
            "always",
            def,
            None,
        )
        .await?;
        open_engage_storage::journeys::activate_journey(pool, journey.journey_id, journey.version)
            .await?;
        let signal = Uuid::now_v7();
        sqlx::query(
            "INSERT INTO journeys.journey_signals \
             (signal_id,signal_type,dedupe_key,user_id,occurred_at,payload) \
             VALUES ($1,'scheduled',$2,'system',clock_timestamp(),$3)",
        )
        .bind(signal)
        .bind(format!("scheduled:{}:pending-1", journey.journey_id))
        .bind(json!({
            "journey_id": journey.journey_id.to_string(),
            "segment_id": segment.segment_id.to_string()
        }))
        .execute(pool)
        .await?;

        open_engage_engine::journeys::tick(pool, &cfg()).await?;
        let (status, error): (String, Option<String>) =
            sqlx::query_as("SELECT status, error FROM journeys.journey_signals WHERE signal_id=$1")
                .bind(signal)
                .fetch_one(pool)
                .await?;
        assert_eq!(status, "pending");
        assert_eq!(error.as_deref(), Some("audience_pending"));
        let runs: i64 =
            sqlx::query_scalar("SELECT count(*) FROM journeys.journey_runs WHERE journey_id=$1")
                .bind(journey.journey_id)
                .fetch_one(pool)
                .await?;
        assert_eq!(runs, 0);
        let progress: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM journeys.schedule_fanout_progress WHERE signal_id=$1",
        )
        .bind(signal)
        .fetch_one(pool)
        .await?;
        let members: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM journeys.schedule_fanout_members WHERE signal_id=$1",
        )
        .bind(signal)
        .fetch_one(pool)
        .await?;
        assert_eq!((progress, members), (0, 0));

        open_engage_engine::segments::tick(pool, &cfg()).await?;
        let ready = store::get_segment(pool, segment.segment_id)
            .await?
            .ok_or_else(|| test_err("scheduled audience missing"))?;
        assert_eq!(ready.membership_status, "ready");
        open_engage_engine::journeys::tick(pool, &cfg()).await?;
        let runs: Vec<String> = sqlx::query_scalar(
            "SELECT user_id FROM journeys.journey_runs WHERE journey_id=$1 ORDER BY user_id",
        )
        .bind(journey.journey_id)
        .fetch_all(pool)
        .await?;
        assert_eq!(runs, vec!["usr_u"]);
        let processed: String =
            sqlx::query_scalar("SELECT status FROM journeys.journey_signals WHERE signal_id=$1")
                .bind(signal)
                .fetch_one(pool)
                .await?;
        assert_eq!(processed, "processed");

        // Resumed occurrence: audience becomes pending again and the signal is
        // re-claimed, but the already materialized snapshot is preserved.
        store::request_reconcile(pool, segment.segment_id).await?;
        sqlx::query(
            "UPDATE journeys.journey_signals SET status='processing', lease_id=uuidv7(), \
             lease_until=clock_timestamp()-interval '1 second' WHERE signal_id=$1",
        )
        .bind(signal)
        .execute(pool)
        .await?;
        open_engage_engine::journeys::tick(pool, &cfg()).await?;
        let runs: i64 =
            sqlx::query_scalar("SELECT count(*) FROM journeys.journey_runs WHERE journey_id=$1")
                .bind(journey.journey_id)
                .fetch_one(pool)
                .await?;
        let members: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM journeys.schedule_fanout_members WHERE signal_id=$1",
        )
        .bind(signal)
        .fetch_one(pool)
        .await?;
        assert_eq!(
            (runs, members),
            (1, 1),
            "resumed snapshot must not be rematerialized"
        );
        Ok(())
    }
    .await;
    db.teardown().await?;
    result
}
