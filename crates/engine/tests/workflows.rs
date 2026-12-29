use open_engage_engine::segments::{parse_duration_secs, parse_static_csv};
use open_engage_storage::{journeys, segments};
use open_engage_testkit::TestDb;
use serde_json::json;
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

#[test]
fn csv_uses_logical_records_and_unescapes_quoted_fields() -> TestResult {
    let rows =
        parse_static_csv("\u{feff}note,user_id\r\n\"one,\ntwo\",\"usr,\"\"1\"\r\nmissing,\r\n")?;
    assert_eq!(rows, ["usr,\"1", ""]);
    assert!(parse_static_csv("user_id,user_id\na,b").is_err());
    assert!(parse_static_csv(&format!("user_id\n{}", "abc\n".repeat(100_001))).is_err());
    Ok(())
}

#[test]
fn durations_follow_the_same_grammar_as_the_builder() {
    assert_eq!(parse_duration_secs("P1DT2H3M4S"), Some(93784));
    for input in [
        "PT1H1H",
        "PT2S1H",
        "P+3D",
        "PT0S",
        "P9223372036854775807D",
        "PT9223372036854775807H",
    ] {
        assert_eq!(parse_duration_secs(input), None, "{input}");
    }
}

#[tokio::test]
async fn new_work_supersedes_a_claim_instead_of_being_acknowledged_by_it() -> TestResult {
    let db = TestDb::fresh().await?;
    let pool = &db.pool;
    let old = Uuid::now_v7();
    segments::upsert_dirty(pool, "usr_a", &[Uuid::now_v7()], "event").await?;
    assert_eq!(segments::claim_dirty_batch(pool, old, 1).await?.len(), 1);
    journeys::update_attribute(pool, "usr_a", json!({"country":"TR"})).await?;
    let stale = segments::complete_dirty(pool, "usr_a", old).await?;
    let pending = segments::claim_dirty_batch(pool, Uuid::now_v7(), 1).await?;
    db.teardown().await?;
    assert!(!stale);
    assert_eq!(pending.len(), 1);
    assert!(pending[0].segment_ids.is_empty());
    Ok(())
}

async fn destinations(pool: &sqlx::PgPool) -> TestResult {
    sqlx::query("INSERT INTO delivery.destinations
        (name,endpoint_url,signing_secret_ciphertext,signing_secret_nonce,event_types,status)
        SELECT n,'https://example.invalid', 'x',decode(repeat('00',12),'hex'),events,st
        FROM (VALUES ('all','{}'::text[],'active'),('segment',ARRAY['segment.membership.changed'],'active'),
        ('off','{}'::text[],'disabled')) d(n,events,st)").execute(pool).await?;
    Ok(())
}

#[tokio::test]
async fn each_membership_transition_queues_a_deliverable_event_per_subscriber() -> TestResult {
    let db = TestDb::fresh().await?;
    let pool = &db.pool;
    destinations(pool).await?;
    let seg = segments::create_segment(pool, "members", None, "static", None, None).await?;
    for matched in [true, true, false, false] {
        segments::apply_membership(pool, seg.segment_id, "usr_a", matched, 1).await?;
    }
    let counts: (i64, i64, i64) = sqlx::query_as(
        "SELECT count(*),count(j.job_id),count(distinct e.payload->>'event_id')
        FROM delivery.outbound_webhook_events e LEFT JOIN delivery.jobs j ON
        j.payload->>'webhook_event_id'=e.webhook_event_id::text AND j.kind='delivery.webhook'",
    )
    .fetch_one(pool)
    .await?;
    db.teardown().await?;
    assert_eq!(counts, (4, 4, 2));
    Ok(())
}

fn config() -> open_engage_contracts::Config {
    open_engage_contracts::Config {
        database_url: String::new(),
        master_key: vec![0; 32],
        pii_hash_key: vec![1; 32],
        kdl_dsn: None,
        export_dir: String::new(),
        http_addr: String::new(),
        metrics_public: false,
        allow_insecure_webhooks: false,
    }
}

#[tokio::test]
async fn journey_webhook_is_targeted_and_fenced_and_consent_is_rechecked() -> TestResult {
    let db = TestDb::fresh().await?;
    let pool = &db.pool;
    destinations(pool).await?;
    sqlx::query(
        "INSERT INTO identity.profiles(user_id,attributes) VALUES ('usr_a','{\"plan\":\"pro\"}')",
    )
    .execute(pool)
    .await?;
    let target: Uuid =
        sqlx::query_scalar("SELECT destination_id FROM delivery.destinations WHERE name='segment'")
            .fetch_one(pool)
            .await?;
    let def = json!({"trigger":{"type":"api"},"entry_node_id":"hook","nodes":[
        {"id":"hook","type":"webhook","destination_id":target,"payload":{"key":"{{ user_id }}"}},
        {"id":"end","type":"end","outcome":"completed"}],
        "edges":[{"from":"hook","to":"end","label":"next"}]});
    let journey = journeys::create_journey(pool, "flow", "always", def, None).await?;
    journeys::activate_journey(pool, journey.journey_id, 1).await?;
    let run = journeys::create_run(
        pool,
        journey.journey_id,
        1,
        "usr_a",
        1,
        "hook",
        json!({"trigger_type":"api"}),
    )
    .await?;
    assert!(
        !journeys::set_run_state(
            pool,
            run.run_id,
            Some(Uuid::now_v7()),
            "exited",
            None,
            None,
            None
        )
        .await?
    );
    open_engage_engine::journeys::tick(pool, &config()).await?;
    open_engage_engine::journeys::tick(pool, &config()).await?;
    let rows: Vec<(String, String, serde_json::Value)> = sqlx::query_as(
        "SELECT e.event_type,d.name,e.payload
        FROM delivery.outbound_webhook_events e JOIN delivery.destinations d USING(destination_id)
        JOIN delivery.jobs j ON j.payload->>'webhook_event_id'=e.webhook_event_id::text
        WHERE j.kind='delivery.webhook' ORDER BY e.event_type",
    )
    .fetch_all(pool)
    .await?;
    sqlx::query(
        "INSERT INTO identity.consents (user_id,channel,purpose,status,source,occurred_at)
        VALUES ('usr_a','webhook','analytics','denied','api',now())",
    )
    .execute(pool)
    .await?;
    open_engage_engine::delivery::tick(pool, &config()).await?;
    let cancelled: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM delivery.outbound_webhook_events
         WHERE status='cancelled' AND last_error='consent_required'",
    )
    .fetch_one(pool)
    .await?;
    db.teardown().await?;
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].0, "journey.completed");
    assert_eq!(rows[1].2["data"]["trigger_type"], "api");
    assert_eq!(rows[2].0, "journey.webhook");
    assert_eq!(rows[2].1, "segment");
    assert_eq!(rows[2].2["data"]["payload"]["key"], "usr_a");
    assert_eq!(cancelled, 3);
    Ok(())
}

#[tokio::test]
async fn failed_backfill_enqueue_rolls_back_the_segment() -> TestResult {
    let db = TestDb::fresh().await?;
    let pool = &db.pool;
    sqlx::query(
        "ALTER TABLE delivery.jobs ADD CONSTRAINT test_refuse CHECK (kind <> 'segment.reconcile')",
    )
    .execute(pool)
    .await?;
    let result = segments::create_segment(
        pool,
        "broken",
        None,
        "dynamic",
        Some(json!({"type":"attribute","attribute":"a","op":"exists","value":true})),
        None,
    )
    .await;
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM segments.segment_defs")
        .fetch_one(pool)
        .await?;
    db.teardown().await?;
    assert!(result.is_err());
    assert_eq!(count, 0);
    Ok(())
}

#[tokio::test]
async fn draft_preview_and_multi_page_reconcile_share_window_semantics() -> TestResult {
    use open_engage_engine::segments as engine;
    let db = TestDb::fresh().await?;
    let pool = &db.pool;
    sqlx::query("INSERT INTO identity.profiles(user_id,attributes)
        SELECT 'usr_'||lpad(n::text,4,'0'),jsonb_build_object('plan','pro') FROM generate_series(1,501) n")
        .execute(pool).await?;
    sqlx::query(
        "INSERT INTO events.events(user_id,event_id,type,occurred_at)
        SELECT user_id,uuidv7(),'purchase',now()-interval '2 days' FROM identity.profiles",
    )
    .execute(pool)
    .await?;
    let rule = json!({"type":"and","children":[
        {"type":"attribute","attribute":"plan","op":"eq","value":"pro"},
        {"type":"event","event":"purchase","op":"gte","window":"P7D","count":1},
        {"type":"event","event":"purchase","op":"lte","window":"P1D","count":0}
    ]});
    let keys = open_engage_engine::identity::IdentityKeys {
        pii_hash_key: vec![1; 32],
        master_key: vec![0; 32],
        kdl: pool.clone(),
    };
    let preview = engine::preview_rule(pool, &keys, &rule, 3).await?;
    assert_eq!(preview["profiles_evaluated"], 500);
    assert_eq!(preview["count"], 500);
    assert_eq!(preview["count_exact"], false);
    assert_eq!(preview["sample"].as_array().map(Vec::len), Some(3));
    let jobs: i64 = sqlx::query_scalar("SELECT count(*) FROM delivery.jobs")
        .fetch_one(pool)
        .await?;
    assert_eq!(jobs, 0);
    let seg =
        segments::create_segment(pool, "active", None, "dynamic", Some(rule.clone()), None).await?;
    assert!(!seg.member_count_exact);
    engine::tick(pool, &config()).await?;
    assert_eq!(segments::count_members(pool, seg.segment_id).await?, 501);
    let updated =
        segments::update_segment(pool, seg.segment_id, None, None, Some(rule.clone()), None)
            .await?;
    assert_eq!(updated.rule_version, 1);
    assert!(updated.member_count_exact);
    let other = json!({"type":"attribute","attribute":"plan","op":"eq","value":"free"});
    let empty = engine::preview_rule(pool, &keys, &other, 2).await?;
    assert_eq!(empty["count"], 0);
    assert_eq!(segments::count_members(pool, seg.segment_id).await?, 501);
    segments::update_segment(pool, seg.segment_id, None, None, Some(other), None).await?;
    engine::tick(pool, &config()).await?;
    assert!(!segments::apply_membership(pool, seg.segment_id, "usr_0001", true, 1).await?);
    assert_eq!(segments::count_members(pool, seg.segment_id).await?, 0);
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn webhook_lease_expiry_retries_or_dead_letters_both_rows() -> TestResult {
    let db = TestDb::fresh().await?;
    let pool = &db.pool;
    destinations(pool).await?;
    let seg = segments::create_segment(pool, "members", None, "static", None, None).await?;
    segments::apply_membership(pool, seg.segment_id, "usr_a", true, 1).await?;
    sqlx::query("UPDATE delivery.jobs j SET status='processing',lease_id=uuidv7(),
        lease_until=now()-interval '1 second',attempt=CASE WHEN d.name='all' THEN 1 ELSE j.max_attempts END
        FROM delivery.outbound_webhook_events e JOIN delivery.destinations d USING(destination_id)
        WHERE j.payload->>'webhook_event_id'=e.webhook_event_id::text").execute(pool).await?;
    sqlx::query(
        "UPDATE delivery.outbound_webhook_events SET status='delivering',
        lease_id=uuidv7(),lease_until=now()-interval '1 second'",
    )
    .execute(pool)
    .await?;
    open_engage_storage::delivery::recover_webhooks(pool).await?;
    let statuses:Vec<String>=sqlx::query_scalar("SELECT j.status FROM delivery.jobs j
        JOIN delivery.outbound_webhook_events e ON j.payload->>'webhook_event_id'=e.webhook_event_id::text
        WHERE j.status=e.status AND j.lease_id IS NULL AND e.lease_id IS NULL ORDER BY j.status")
        .fetch_all(pool).await?;
    db.teardown().await?;
    assert_eq!(statuses, ["dead", "failed"]);
    Ok(())
}

#[tokio::test]
async fn absence_sweep_visits_nonmembers_and_wraps_without_new_events() -> TestResult {
    let db = TestDb::fresh().await?;
    let pool = &db.pool;
    sqlx::query("INSERT INTO identity.profiles(user_id) VALUES ('a'),('b'),('c')")
        .execute(pool)
        .await?;
    let mut pages = Vec::new();
    for _ in 0..3 {
        segments::enqueue_absence_sweep(pool, 2).await?;
        let mut ids: Vec<String> =
            sqlx::query_scalar("DELETE FROM segments.segment_dirty_users RETURNING user_id")
                .fetch_all(pool)
                .await?;
        ids.sort();
        pages.push(ids);
    }
    db.teardown().await?;
    assert_eq!(pages, [vec!["a", "b"], vec!["c"], vec!["a", "b"]]);
    Ok(())
}
