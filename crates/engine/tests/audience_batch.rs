use open_engage_contracts::Config;
use open_engage_storage::segments as store;
use open_engage_testkit::TestDb;
use serde_json::{json, Value};
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn cfg() -> Config {
    Config {
        database_url: String::new(),
        master_key: Vec::new(),
        pii_hash_key: Vec::new(),
        kdl_dsn: None,
        export_dir: std::env::temp_dir()
            .join(format!("oe-batch-test-{}", Uuid::now_v7()))
            .to_string_lossy()
            .to_string(),
        http_addr: String::new(),
        metrics_public: false,
        allow_insecure_webhooks: false,
    }
}

async fn seed_profile(pool: &sqlx::PgPool, user: &str, attrs: Value) -> TestResult {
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

async fn seed_merged_descendant(pool: &sqlx::PgPool, user: &str, root: &str) -> TestResult {
    sqlx::query(
        "INSERT INTO identity.profiles (user_id, status, merged_into) VALUES ($1,'merged',$2)",
    )
    .bind(user)
    .bind(root)
    .execute(pool)
    .await?;
    Ok(())
}

async fn seed_event(pool: &sqlx::PgPool, user: &str, ty: &str, properties: Value) -> TestResult {
    sqlx::query(
        "INSERT INTO events.events (occurred_at, event_id, user_id, type, properties) \
         VALUES (now(), $1, $2, $3, $4)",
    )
    .bind(Uuid::now_v7())
    .bind(user)
    .bind(ty)
    .bind(properties)
    .execute(pool)
    .await?;
    Ok(())
}

async fn seed_consent(
    pool: &sqlx::PgPool,
    user: &str,
    channel: &str,
    purpose: &str,
    status: &str,
    occurred_at: chrono::DateTime<chrono::Utc>,
) -> TestResult {
    sqlx::query(
        "INSERT INTO identity.consents (user_id, channel, purpose, status, occurred_at) \
         VALUES ($1,$2,$3,$4,$5)",
    )
    .bind(user)
    .bind(channel)
    .bind(purpose)
    .bind(status)
    .bind(occurred_at)
    .execute(pool)
    .await?;
    Ok(())
}

async fn insert_membership(pool: &sqlx::PgPool, segment: Uuid, user: &str) -> TestResult {
    sqlx::query(
        "INSERT INTO segments.segment_membership (segment_id, user_id, rule_version, source) \
         VALUES ($1,$2,1,'evaluator')",
    )
    .bind(segment)
    .bind(user)
    .execute(pool)
    .await?;
    Ok(())
}

#[tokio::test]
async fn ordinary_dirty_batch_preserves_filters_consent_lineage_and_stale_exits() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let pool = &db.pool;
        let rule_web = json!({"type":"and","children":[
            {"type":"attribute","attribute":"country","op":"eq","value":"TR"},
            {"type":"event","event":"purchase","window":"P7D","op":"gte","count":1,
             "filters":[{"property":"channel","op":"eq","value":"web"}]},
            {"type":"consent","channel":"email","purpose":"marketing","status":"granted"}
        ]});
        let rule_us = json!({"type":"attribute","attribute":"country","op":"eq","value":"US"});
        let seg_web =
            store::create_segment(pool, "web_tr", None, "dynamic", Some(rule_web), None).await?;
        let seg_us =
            store::create_segment(pool, "us", None, "dynamic", Some(rule_us), None).await?;
        // Drain initial reconcile jobs before seeding the users under test.
        open_engage_engine::segments::tick(pool, &cfg()).await?;

        let now = chrono::Utc::now();
        for (user, attrs) in [
            ("usr_a", json!({"country":"TR"})),
            ("usr_b", json!({"country":"TR"})),
            ("usr_c", json!({"country":"TR"})),
            ("usr_root", json!({"country":"TR"})),
            ("usr_us", json!({"country":"US"})),
            ("usr_erased", json!({"country":"TR"})),
        ] {
            seed_profile(pool, user, attrs).await?;
        }
        seed_merged_descendant(pool, "usr_leaf", "usr_root").await?;
        sqlx::query("UPDATE identity.profiles SET status='erased', erased_at=now() WHERE user_id='usr_erased'")
            .execute(pool)
            .await?;

        // u_a: matching event property and granted consent.
        seed_event(pool, "usr_a", "purchase", json!({"channel":"web"})).await?;
        seed_consent(pool, "usr_a", "email", "marketing", "granted", now).await?;
        // u_b: same event but the property filter does not match.
        seed_event(pool, "usr_b", "purchase", json!({"channel":"app"})).await?;
        seed_consent(pool, "usr_b", "email", "marketing", "granted", now).await?;
        // u_c: matching event but the latest effective consent is revoked.
        seed_event(pool, "usr_c", "purchase", json!({"channel":"web"})).await?;
        seed_consent(
            pool,
            "usr_c",
            "email",
            "marketing",
            "granted",
            now - chrono::Duration::days(10),
        )
        .await?;
        seed_consent(
            pool,
            "usr_c",
            "email",
            "marketing",
            "revoked",
            now - chrono::Duration::days(1),
        )
        .await?;
        // root matches through its merged descendant's event.
        seed_event(pool, "usr_leaf", "purchase", json!({"channel":"web"})).await?;
        seed_consent(pool, "usr_root", "email", "marketing", "granted", now).await?;

        // Stale memberships for an erased profile and a user with no profile.
        insert_membership(pool, seg_web.segment_id, "usr_erased").await?;
        insert_membership(pool, seg_web.segment_id, "usr_missing").await?;

        for user in [
            "usr_a",
            "usr_b",
            "usr_c",
            "usr_root",
            "usr_us",
            "usr_erased",
            "usr_missing",
        ] {
            store::upsert_dirty(pool, user, &[], "profile").await?;
        }
        open_engage_engine::segments::tick(pool, &cfg()).await?;

        assert_eq!(
            store::member_ids(pool, seg_web.segment_id).await?,
            vec!["usr_a", "usr_root"],
            "property filter, consent, descendant contribution and stale exits"
        );
        assert_eq!(
            store::member_ids(pool, seg_us.segment_id).await?,
            vec!["usr_us"],
            "all dynamic segments evaluated in the shared batch"
        );
        let versions: Vec<(String, i32)> = sqlx::query_as(
            "SELECT user_id, rule_version FROM segments.segment_membership WHERE segment_id=$1 ORDER BY user_id",
        )
        .bind(seg_web.segment_id)
        .fetch_all(pool)
        .await?;
        assert_eq!(
            versions,
            vec![("usr_a".to_string(), 1), ("usr_root".to_string(), 1)]
        );
        Ok(())
    }
    .await;
    db.teardown().await?;
    result
}

#[tokio::test]
async fn targeted_dirty_claim_stays_narrow() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let pool = &db.pool;
        let rule = json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"});
        let seg_a =
            store::create_segment(pool, "a", None, "dynamic", Some(rule.clone()), None).await?;
        let seg_b = store::create_segment(pool, "b", None, "dynamic", Some(rule), None).await?;
        open_engage_engine::segments::tick(pool, &cfg()).await?;

        seed_profile(pool, "usr_target", json!({"country":"TR"})).await?;
        store::upsert_dirty(pool, "usr_target", &[], "profile").await?;
        open_engage_engine::segments::tick(pool, &cfg()).await?;
        assert_eq!(
            store::member_ids(pool, seg_a.segment_id).await?,
            vec!["usr_target"]
        );
        assert_eq!(
            store::member_ids(pool, seg_b.segment_id).await?,
            vec!["usr_target"]
        );

        seed_profile(pool, "usr_target", json!({"country":"US"})).await?;
        store::upsert_dirty(pool, "usr_target", &[seg_a.segment_id], "profile").await?;
        open_engage_engine::segments::tick(pool, &cfg()).await?;
        assert!(
            store::member_ids(pool, seg_a.segment_id).await?.is_empty(),
            "targeted segment is reevaluated"
        );
        assert_eq!(
            store::member_ids(pool, seg_b.segment_id).await?,
            vec!["usr_target"],
            "unrelated segment is not touched by a targeted claim"
        );

        store::upsert_dirty(pool, "usr_target", &[], "profile").await?;
        open_engage_engine::segments::tick(pool, &cfg()).await?;
        assert!(store::member_ids(pool, seg_b.segment_id).await?.is_empty());
        Ok(())
    }
    .await;
    db.teardown().await?;
    result
}

#[tokio::test]
async fn superseded_user_stays_queued_while_batch_peers_publish() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let pool = &db.pool;
        let rule =
            json!({"type":"consent","channel":"email","purpose":"marketing","status":"granted"});
        let seg =
            store::create_segment(pool, "consented", None, "dynamic", Some(rule), None).await?;
        open_engage_engine::segments::tick(pool, &cfg()).await?;

        let now = chrono::Utc::now();
        for user in ["usr_u1", "usr_u2", "usr_u3"] {
            seed_profile(pool, user, json!({})).await?;
            seed_consent(pool, user, "email", "marketing", "granted", now).await?;
            store::upsert_dirty(pool, user, &[], "profile").await?;
        }

        // Block input reads on a relation the batch query touches, so the
        // worker claims all three dirty leases and then waits.
        let mut blocker = pool.begin().await?;
        sqlx::query("LOCK TABLE identity.consents IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *blocker)
            .await?;
        let pool_tick = pool.clone();
        let tick =
            tokio::spawn(
                async move { open_engage_engine::segments::tick(&pool_tick, &cfg()).await },
            );

        let users = vec![
            "usr_u1".to_string(),
            "usr_u2".to_string(),
            "usr_u3".to_string(),
        ];
        let mut claimed = false;
        for _ in 0..200 {
            let leased: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM segments.segment_dirty_users \
                 WHERE user_id = ANY($1) AND lease_id IS NOT NULL",
            )
            .bind(&users)
            .fetch_one(pool)
            .await?;
            if leased == 3 {
                claimed = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        assert!(claimed, "worker did not claim the dirty batch");

        // Supersede one person's work after the batch read was initiated.
        store::upsert_dirty(pool, "usr_u2", &[], "profile").await?;
        blocker.commit().await?;
        tick.await??;

        assert_eq!(
            store::member_ids(pool, seg.segment_id).await?,
            vec!["usr_u1", "usr_u3"],
            "valid peer results publish independently"
        );
        let (lease, reason): (Option<Uuid>, String) = sqlx::query_as(
            "SELECT lease_id, reason FROM segments.segment_dirty_users WHERE user_id='usr_u2'",
        )
        .fetch_one(pool)
        .await?;
        assert_eq!(lease, None, "superseded work stays queued for retry");
        assert_eq!(reason, "profile");

        open_engage_engine::segments::tick(pool, &cfg()).await?;
        let mut members = store::member_ids(pool, seg.segment_id).await?;
        members.sort();
        assert_eq!(members, vec!["usr_u1", "usr_u2", "usr_u3"]);
        Ok(())
    }
    .await;
    db.teardown().await?;
    result
}

#[tokio::test]
async fn batched_and_individual_input_reads_are_equivalent() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let pool = &db.pool;
        let rule = json!({"type":"and","children":[
            {"type":"attribute","attribute":"country","op":"eq","value":"TR"},
            {"type":"event","event":"purchase","window":"P7D","op":"gte","count":1,
             "filters":[{"property":"channel","op":"eq","value":"web"}]},
            {"type":"consent","channel":"email","purpose":"marketing","status":"granted"}
        ]});
        let now = chrono::Utc::now();
        // Matching profile, two events, granted consent, epoch bumped once.
        seed_profile(pool, "usr_match", json!({"country":"TR","tier":2})).await?;
        seed_event(pool, "usr_match", "purchase", json!({"channel":"web"})).await?;
        seed_event(pool, "usr_match", "purchase", json!({"channel":"web"})).await?;
        seed_consent(pool, "usr_match", "email", "marketing", "granted", now).await?;
        store::upsert_dirty(pool, "usr_match", &[], "profile").await?;
        // Non-matching attribute, wrong event property, revoked consent, epoch bumped twice.
        seed_profile(pool, "usr_mixed", json!({"country":"US"})).await?;
        seed_event(pool, "usr_mixed", "purchase", json!({"channel":"app"})).await?;
        seed_consent(pool, "usr_mixed", "email", "marketing", "revoked", now).await?;
        store::upsert_dirty(pool, "usr_mixed", &[], "profile").await?;
        store::upsert_dirty(pool, "usr_mixed", &[], "profile").await?;
        // Existing profile with no events or consents, epoch bumped once.
        seed_profile(pool, "usr_empty", json!({})).await?;
        store::upsert_dirty(pool, "usr_empty", &[], "profile").await?;
        // Missing profile and no epoch row.
        let users: Vec<String> = ["usr_empty", "usr_match", "usr_missing", "usr_mixed"]
            .into_iter()
            .map(str::to_string)
            .collect();

        let preds = open_engage_engine::segments::collect_event_preds(&rule);
        let consent_preds = open_engage_engine::segments::collect_consent_preds(&rule);
        let mut individual: Vec<store::EvaluationInput> = Vec::new();
        for user in &users {
            let rows = store::evaluation_inputs(
                pool,
                store::Candidates::User(user),
                &preds,
                &consent_preds,
            )
            .await?;
            assert_eq!(rows.len(), 1);
            individual.extend(rows);
        }
        let batched = store::evaluation_inputs(
            pool,
            store::Candidates::Users(&users),
            &preds,
            &consent_preds,
        )
        .await?;

        assert_eq!(batched.len(), users.len());
        for (single, batch) in individual.iter().zip(&batched) {
            assert_eq!(batch.user_id, single.user_id);
            assert_eq!(batch.attributes, single.attributes);
            assert_eq!(batch.counts, single.counts);
            assert_eq!(batch.consents, single.consents);
            assert_eq!(batch.epoch, single.epoch);
        }
        assert_eq!(
            batched
                .iter()
                .map(|r| r.user_id.as_str())
                .collect::<Vec<_>>(),
            users.iter().map(String::as_str).collect::<Vec<_>>()
        );
        let by_user: std::collections::HashMap<&str, &store::EvaluationInput> =
            batched.iter().map(|r| (r.user_id.as_str(), r)).collect();
        assert_eq!(
            by_user["usr_match"].attributes,
            Some(json!({"country":"TR","tier":2}))
        );
        assert_eq!(by_user["usr_match"].counts, vec![2]);
        assert_eq!(
            by_user["usr_match"].consents,
            vec![Some("granted".to_string())]
        );
        assert_eq!(by_user["usr_match"].epoch, 1);
        assert_eq!(
            by_user["usr_mixed"].attributes,
            Some(json!({"country":"US"}))
        );
        assert_eq!(by_user["usr_mixed"].counts, vec![0]);
        assert_eq!(
            by_user["usr_mixed"].consents,
            vec![Some("revoked".to_string())]
        );
        assert_eq!(by_user["usr_mixed"].epoch, 2);
        assert_eq!(by_user["usr_empty"].attributes, Some(json!({})));
        assert_eq!(by_user["usr_empty"].counts, vec![0]);
        assert_eq!(by_user["usr_empty"].consents, vec![None]);
        assert_eq!(by_user["usr_empty"].epoch, 1);
        assert_eq!(by_user["usr_missing"].attributes, None);
        assert_eq!(by_user["usr_missing"].counts, vec![0]);
        assert_eq!(by_user["usr_missing"].consents, vec![None]);
        assert_eq!(by_user["usr_missing"].epoch, 0);
        Ok(())
    }
    .await;
    db.teardown().await?;
    result
}
