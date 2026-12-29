use super::*;
use open_engage_contracts::Config;
use open_engage_storage::journeys as store;
use open_engage_testkit::TestDb;
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use uuid::Uuid;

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

fn must<T>(r: std::result::Result<T, impl std::fmt::Debug>) -> T {
    match r {
        Ok(v) => v,
        Err(e) => {
            assert!(false, "expected Ok, got {e:?}");
            std::process::abort()
        }
    }
}

async fn seed_profile(pool: &PgPool, user: &str, attrs: Value) {
    let _ = sqlx::query(
        "INSERT INTO identity.profiles (user_id, attributes) VALUES ($1, $2) \
             ON CONFLICT (user_id) DO UPDATE SET attributes = EXCLUDED.attributes",
    )
    .bind(user)
    .bind(attrs)
    .execute(pool)
    .await;
}

async fn seed_template(pool: &PgPool, channel: &str) -> Uuid {
    must(sqlx::query_scalar::<_, Uuid>(
            "INSERT INTO delivery.templates (name, channel, version, body) VALUES ($1, $2, 1, 'x') RETURNING template_id",
        )
        .bind(format!("tpl_{channel}_{}", Uuid::now_v7()))
        .bind(channel)
        .fetch_one(pool)
        .await)
}

fn simple_def(template_email: Uuid, template_sms: Uuid) -> Value {
    serde_json::json!({
        "name": "j1",
        "description": "test",
        "trigger": {"type":"api"},
        "entry_conditions": null,
        "exit_conditions": [],
        "goals": [{"name":"purchase","event":"order_completed","window":"P7D"}],
        "entry_node_id": "wait_1",
        "nodes": [
            {"id":"wait_1","type":"wait_duration","duration":"P1D"},
            {"id":"send_1","type":"send_email","template_id": template_email},
            {"id":"goal_1","type":"goal","goal":"purchase"},
            {"id":"end_1","type":"end","outcome":"completed"}
        ],
        "edges": [
            {"from":"wait_1","to":"send_1","label":"next"},
            {"from":"send_1","to":"goal_1","label":"next"},
            {"from":"goal_1","to":"end_1","label":"next"}
        ],
        "_sms": template_sms
    })
}

#[test]
fn ab_split_deterministic_and_message_id() {
    let jid = Uuid::now_v7();
    let rid = Uuid::now_v7();
    let variants = vec![("control".to_string(), 50), ("variant_a".to_string(), 50)];
    let a = ab_variant(jid, rid, "split_email", &variants);
    let b = ab_variant(jid, rid, "split_email", &variants);
    assert_eq!(a, b);
    // Recompute §8.7 formula independently.
    let input = format!("{jid}:{rid}:split_email");
    let digest = Sha256::digest(input.as_bytes());
    let mut first = [0u8; 8];
    first.copy_from_slice(&digest[..8]);
    let bucket = u64::from_be_bytes(first) % 100;
    let expect = if bucket < 50 { "control" } else { "variant_a" };
    assert_eq!(a, expect);
    let mid = journey_message_id(rid, "send_1", 2);
    assert_eq!(mid.len(), 64);
    assert_eq!(mid, journey_message_id(rid, "send_1", 2));
    assert_ne!(mid, journey_message_id(rid, "send_1", 3));
}

#[tokio::test]
async fn journey_timer_wake_advances_and_sends_once() {
    let db = TestDb::fresh()
        .await
        .expect("create migrated test database");
    let pool = &db.pool;
    seed_profile(
        pool,
        "usr_00000000000000000000000000000001",
        serde_json::json!({}),
    )
    .await;
    let te = seed_template(pool, "email").await;
    let ts = seed_template(pool, "sms").await;
    let mut def = simple_def(te, ts);
    if let Some(obj) = def.as_object_mut() {
        obj.remove("_sms");
    }
    let journey = must(store::create_journey(pool, "j1", "after_completion", def, None).await);
    assert!(must(
        store::activate_journey(pool, journey.journey_id, 1).await
    ));
    let active =
        must(store::get_active_journey(pool, journey.journey_id).await).unwrap_or_else(|| {
            assert!(false, "active journey");
            std::process::abort()
        });
    let run = must(
        try_create_run(
            pool,
            &active,
            "usr_00000000000000000000000000000001",
            "api",
            serde_json::json!({}),
        )
        .await,
    )
    .unwrap_or_else(|| {
        assert!(false, "run created");
        std::process::abort()
    });
    // First tick: run reaches wait_duration.
    assert!(tick(pool, &cfg()).await.is_ok());
    let waiting = must(store::get_run(pool, run.run_id).await).unwrap_or_else(|| {
        assert!(false, "run");
        std::process::abort()
    });
    assert_eq!(waiting.status, "waiting");
    assert!(waiting.waiting_on.is_some());
    // Rewind due_at to the past; tick should fire timer, send, goal, end.
    let _ = sqlx::query(
            "UPDATE journeys.journey_waiters SET due_at = clock_timestamp() - interval '1 second' WHERE run_id = $1",
        )
        .bind(run.run_id)
        .execute(pool)
        .await;
    assert!(tick(pool, &cfg()).await.is_ok());
    let done = must(store::get_run(pool, run.run_id).await).unwrap_or_else(|| {
        assert!(false, "run");
        std::process::abort()
    });
    assert_eq!(done.status, "completed", "{done:?}");
    assert_eq!(done.goal_name.as_deref(), Some("purchase"));
    // Exactly one ledger row + one send job (duplicate tick is a no-op).
    let ledger: i64 = must(
        sqlx::query_scalar("SELECT count(*) FROM delivery.send_ledger WHERE run_id = $1")
            .bind(run.run_id)
            .fetch_one(pool)
            .await,
    );
    assert_eq!(ledger, 1);
    assert!(tick(pool, &cfg()).await.is_ok());
    let jobs: i64 = must(sqlx::query_scalar("SELECT count(*) FROM delivery.jobs WHERE kind = 'delivery.send' AND payload->>'message_id' IS NOT NULL")
            .fetch_one(pool).await);
    assert_eq!(jobs, 1);
    db.teardown().await.expect("teardown test database");
}

#[tokio::test]
async fn event_wait_exit_via_signal_no_send() {
    let db = TestDb::fresh()
        .await
        .expect("create migrated test database");
    let pool = &db.pool;
    seed_profile(
        pool,
        "usr_00000000000000000000000000000001",
        serde_json::json!({}),
    )
    .await;
    let te = seed_template(pool, "email").await;
    let def = serde_json::json!({
        "name":"exitj",
        "trigger":{"type":"api"},
        "entry_conditions": null,
        "exit_conditions":[{"type":"event","event":"order_completed","window":"P7D","op":"gte","count":1}],
        "goals":[],
        "entry_node_id":"wait_1",
        "nodes":[
            {"id":"wait_1","type":"wait_duration","duration":"P1D"},
            {"id":"send_1","type":"send_email","template_id": te},
            {"id":"end_1","type":"end","outcome":"completed"}
        ],
        "edges":[
            {"from":"wait_1","to":"send_1","label":"next"},
            {"from":"send_1","to":"end_1","label":"next"}
        ]
    });
    let journey = must(store::create_journey(pool, "exitj", "always", def, None).await);
    assert!(must(
        store::activate_journey(pool, journey.journey_id, 1).await
    ));
    let active =
        must(store::get_active_journey(pool, journey.journey_id).await).unwrap_or_else(|| {
            assert!(false, "active");
            std::process::abort()
        });
    let run = must(
        try_create_run(
            pool,
            &active,
            "usr_00000000000000000000000000000001",
            "api",
            serde_json::json!({}),
        )
        .await,
    )
    .unwrap_or_else(|| {
        assert!(false, "run");
        std::process::abort()
    });
    assert!(tick(pool, &cfg()).await.is_ok());
    let waiting = must(store::get_run(pool, run.run_id).await).unwrap_or_else(|| {
        assert!(false, "run");
        std::process::abort()
    });
    assert_eq!(waiting.status, "waiting");
    // Order event + signal (as ingest would write), then tick exits the run.
    let ev_id = Uuid::now_v7();
    let _ = sqlx::query(
            "INSERT INTO events.events (occurred_at, event_id, user_id, type) VALUES (clock_timestamp(), $1, $2, 'order_completed')",
        )
        .bind(ev_id)
        .bind("usr_00000000000000000000000000000001")
        .execute(pool)
        .await;
    let _ = sqlx::query(
            "INSERT INTO journeys.journey_signals (signal_type, dedupe_key, event_id, event_type, user_id, occurred_at) \
             VALUES ('event', $1, $2, 'order_completed', 'usr_00000000000000000000000000000001', clock_timestamp()) \
             ON CONFLICT (dedupe_key) DO NOTHING",
        )
        .bind(format!("event:{ev_id}"))
        .bind(ev_id)
        .execute(pool)
        .await;
    assert!(tick(pool, &cfg()).await.is_ok());
    let after = must(store::get_run(pool, run.run_id).await).unwrap_or_else(|| {
        assert!(false, "run");
        std::process::abort()
    });
    assert_eq!(after.status, "exited", "{after:?}");
    assert_eq!(after.end_reason.as_deref(), Some("exit_condition"));
    let ledger: i64 = must(
        sqlx::query_scalar("SELECT count(*) FROM delivery.send_ledger WHERE run_id = $1")
            .bind(run.run_id)
            .fetch_one(pool)
            .await,
    );
    assert_eq!(ledger, 0, "no send enqueued on exit-while-waiting");
    db.teardown().await.expect("teardown test database");
}

#[tokio::test]
async fn reentry_blocked_while_active() {
    let db = TestDb::fresh()
        .await
        .expect("create migrated test database");
    let pool = &db.pool;
    seed_profile(
        pool,
        "usr_00000000000000000000000000000001",
        serde_json::json!({}),
    )
    .await;
    let def = serde_json::json!({
        "name":"rej",
        "trigger":{"type":"api"},
        "entry_conditions":null,"exit_conditions":[],"goals":[],
        "entry_node_id":"wait_1",
        "nodes":[
            {"id":"wait_1","type":"wait_duration","duration":"P1D"},
            {"id":"end_1","type":"end","outcome":"completed"}
        ],
        "edges":[{"from":"wait_1","to":"end_1","label":"next"}]
    });
    let journey = must(store::create_journey(pool, "rej", "after_completion", def, None).await);
    assert!(must(
        store::activate_journey(pool, journey.journey_id, 1).await
    ));
    let active =
        must(store::get_active_journey(pool, journey.journey_id).await).unwrap_or_else(|| {
            assert!(false, "active");
            std::process::abort()
        });
    let first = must(
        try_create_run(
            pool,
            &active,
            "usr_00000000000000000000000000000001",
            "api",
            serde_json::json!({}),
        )
        .await,
    );
    assert!(first.is_some());
    assert!(tick(pool, &cfg()).await.is_ok());
    let second = must(
        try_create_run(
            pool,
            &active,
            "usr_00000000000000000000000000000001",
            "api",
            serde_json::json!({}),
        )
        .await,
    );
    assert!(second.is_none(), "re-entry blocked while active");
    db.teardown().await.expect("teardown test database");
}

#[tokio::test]
async fn event_wait_matched_advances() {
    let db = TestDb::fresh()
        .await
        .expect("create migrated test database");
    let pool = &db.pool;
    seed_profile(
        pool,
        "usr_00000000000000000000000000000001",
        serde_json::json!({}),
    )
    .await;
    let def = serde_json::json!({
        "name":"waitj",
        "trigger":{"type":"api"},
        "entry_conditions":null,"exit_conditions":[],
        "goals":[{"name":"purchase","event":"order_completed","window":"P7D"}],
        "entry_node_id":"wait_ev",
        "nodes":[
            {"id":"wait_ev","type":"wait_until_event","event":"order_completed","timeout":"P2D"},
            {"id":"goal_1","type":"goal","goal":"purchase"},
            {"id":"end_1","type":"end","outcome":"completed"},
            {"id":"end_t","type":"end","outcome":"completed"}
        ],
        "edges":[
            {"from":"wait_ev","to":"goal_1","label":"matched"},
            {"from":"wait_ev","to":"end_t","label":"timeout"},
            {"from":"goal_1","to":"end_1","label":"next"}
        ]
    });
    let journey = must(store::create_journey(pool, "waitj", "always", def, None).await);
    assert!(must(
        store::activate_journey(pool, journey.journey_id, 1).await
    ));
    let active =
        must(store::get_active_journey(pool, journey.journey_id).await).unwrap_or_else(|| {
            assert!(false, "active");
            std::process::abort()
        });
    let run = must(
        try_create_run(
            pool,
            &active,
            "usr_00000000000000000000000000000001",
            "api",
            serde_json::json!({}),
        )
        .await,
    )
    .unwrap_or_else(|| {
        assert!(false, "run");
        std::process::abort()
    });
    assert!(tick(pool, &cfg()).await.is_ok());
    let ev_id = Uuid::now_v7();
    let _ = sqlx::query(
            "INSERT INTO events.events (occurred_at, event_id, user_id, type) VALUES (clock_timestamp(), $1, $2, 'order_completed')",
        )
        .bind(ev_id)
        .bind("usr_00000000000000000000000000000001")
        .execute(pool)
        .await;
    let _ = sqlx::query(
            "INSERT INTO journeys.journey_signals (signal_type, dedupe_key, event_id, event_type, user_id, occurred_at) \
             VALUES ('event', $1, $2, 'order_completed', 'usr_00000000000000000000000000000001', clock_timestamp()) \
             ON CONFLICT (dedupe_key) DO NOTHING",
        )
        .bind(format!("event:{ev_id}"))
        .bind(ev_id)
        .execute(pool)
        .await;
    assert!(tick(pool, &cfg()).await.is_ok());
    let after = must(store::get_run(pool, run.run_id).await).unwrap_or_else(|| {
        assert!(false, "run");
        std::process::abort()
    });
    assert_eq!(after.status, "completed", "{after:?}");
    assert_eq!(after.goal_name.as_deref(), Some("purchase"));
    db.teardown().await.expect("teardown test database");
}

#[tokio::test]
async fn validate_reports_codes() {
    let db = TestDb::fresh()
        .await
        .expect("create migrated test database");
    let pool = &db.pool;
    let bad = serde_json::json!({
        "name":"bad","trigger":{"type":"nope"},"entry_node_id":"missing",
        "nodes":[{"id":"a","type":"wait_duration","duration":"P999D"}],
        "edges":[]
    });
    let (errors, warnings) = validate_journey(pool, &bad, "bogus").await;
    let codes: Vec<&str> = errors.iter().map(|e| e.code.as_str()).collect();
    assert!(codes.contains(&"journey_invalid_reentry"), "{codes:?}");
    assert!(codes.contains(&"journey_no_entry_node"), "{codes:?}");
    assert!(codes.contains(&"journey_invalid_duration"), "{codes:?}");
    assert!(codes.contains(&"journey_trigger_invalid"), "{codes:?}");
    assert!(codes.contains(&"journey_edge_invalid"), "{codes:?}");
    assert!(warnings.iter().any(|w| w.code == "journey_no_goal"));
    db.teardown().await.expect("teardown test database");
}

#[tokio::test]
async fn static_segment_enter_rejected_but_scheduled_static_allowed() {
    let db = TestDb::fresh()
        .await
        .expect("create migrated test database");
    let pool = &db.pool;
    let static_seg = must(
        open_engage_storage::segments::create_segment(pool, "frozen", None, "static", None, None)
            .await,
    );
    let dynamic_seg = must(
        open_engage_storage::segments::create_segment(
            pool,
            "live",
            None,
            "dynamic",
            Some(serde_json::json!({"type":"attribute","attribute":"x","op":"eq","value":1})),
            None,
        )
        .await,
    );
    let def = |trigger: Value| {
        serde_json::json!({
            "name":"trigger-check",
            "trigger": trigger,
            "entry_node_id":"end",
            "nodes":[{"id":"end","type":"end","outcome":"completed"}],
            "edges":[]
        })
    };

    let (errors, _) = validate_journey(
        pool,
        &def(serde_json::json!({
            "type":"segment_enter",
            "segment_id": static_seg.segment_id.to_string()
        })),
        "never",
    )
    .await;
    assert!(
        errors.iter().any(|e| e.field == "trigger.segment_id"
            && e.code == "journey_trigger_invalid"
            && e.message
                .contains("static lists can be used with a scheduled trigger")),
        "{errors:?}"
    );

    let (errors, _) = validate_journey(
        pool,
        &def(serde_json::json!({
            "type":"segment_enter",
            "segment_id": dynamic_seg.segment_id.to_string()
        })),
        "never",
    )
    .await;
    assert!(
        errors.is_empty(),
        "dynamic segment_enter should validate: {errors:?}"
    );

    let scheduled_static = def(serde_json::json!({
        "type":"scheduled",
        "cron":"0 9 * * *",
        "timezone":"UTC",
        "segment_id": static_seg.segment_id.to_string()
    }));
    let (errors, _) = validate_journey(pool, &scheduled_static, "never").await;
    assert!(
        errors.is_empty(),
        "ready static segment must remain valid for scheduled drafts: {errors:?}"
    );

    db.teardown().await.expect("teardown test database");
}
