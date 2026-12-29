use chrono::{DateTime, Utc};
use open_engage_contracts::Config;
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use open_engage_storage::segments as store;

use super::*;
use open_engage_testkit::TestDb;

fn cfg() -> Config {
    Config {
        database_url: String::new(),
        master_key: Vec::new(),
        pii_hash_key: Vec::new(),
        kdl_dsn: None,
        export_dir: std::env::temp_dir()
            .join(format!("oe-seg-test-{}", Uuid::now_v7()))
            .to_string_lossy()
            .to_string(),
        http_addr: String::new(),
        metrics_public: false,
        allow_insecure_webhooks: false,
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

async fn seed_event(pool: &PgPool, user: &str, ty: &str, occurred_at: DateTime<Utc>) {
    let _ = sqlx::query(
        "INSERT INTO events.events (occurred_at, event_id, user_id, type) VALUES ($1, $2, $3, $4)",
    )
    .bind(occurred_at)
    .bind(Uuid::now_v7())
    .bind(user)
    .bind(ty)
    .execute(pool)
    .await;
}

async fn members(pool: &PgPool, seg: Uuid) -> Vec<String> {
    store::member_ids(pool, seg)
        .await
        .expect("list segment members")
}

#[test]
fn rule_validation_codes() {
    let bad_window =
        serde_json::json!({"type":"event","event":"x_y","window":"P999D","op":"gte","count":1});
    let errs = validate_rule(&bad_window);
    assert!(errs.iter().any(|e| e.code == "invalid_window"), "{errs:?}");
    let bad_op =
        serde_json::json!({"type":"attribute","attribute":"country","op":"bogus","value":"TR"});
    assert!(validate_rule(&bad_op)
        .iter()
        .any(|e| e.code == "unknown_attribute_operator"));
    let deep = serde_json::json!({"type":"not","child":{"type":"not","child":{"type":"not","child":{"type":"not","child":{"type":"not","child":{"type":"not","child":{"type":"not","child":{"type":"not","child":{"type":"attribute","attribute":"a","op":"exists","value":true}}}}}}}}});
    assert!(
        validate_rule(&deep)
            .iter()
            .any(|e| e.code == "rule_depth_exceeded"),
        "{:?}",
        validate_rule(&deep)
    );
    let ok = serde_json::json!({"type":"and","children":[
            {"type":"attribute","attribute":"country","op":"eq","value":"TR"},
            {"type":"event","event":"cart_item_added","window":"P7D","op":"gte","count":2},
            {"type":"not","child":{"type":"event","event":"order_completed","window":"P30D","op":"gte","count":1}}]});
    assert!(validate_rule(&ok).is_empty(), "{:?}", validate_rule(&ok));
    assert_eq!(parse_duration_secs("P7D"), Some(7 * 86_400));
    assert_eq!(parse_duration_secs("PT1H"), Some(3_600));
    assert_eq!(parse_duration_secs("bogus"), None);
}

#[tokio::test]
async fn dirty_user_membership_attribute_count_absence() {
    let db = TestDb::fresh()
        .await
        .expect("create migrated test database");
    let pool = &db.pool;
    let now = Utc::now();
    // u1: TR, 2 cart adds in 7d, no purchase -> member.
    seed_profile(
        pool,
        "usr_00000000000000000000000000000001",
        serde_json::json!({"country":"TR"}),
    )
    .await;
    seed_event(
        pool,
        "usr_00000000000000000000000000000001",
        "cart_item_added",
        now,
    )
    .await;
    seed_event(
        pool,
        "usr_00000000000000000000000000000001",
        "cart_item_added",
        now,
    )
    .await;
    // u2: TR, 2 cart adds, purchased -> not member.
    seed_profile(
        pool,
        "usr_00000000000000000000000000000002",
        serde_json::json!({"country":"TR"}),
    )
    .await;
    seed_event(
        pool,
        "usr_00000000000000000000000000000002",
        "cart_item_added",
        now,
    )
    .await;
    seed_event(
        pool,
        "usr_00000000000000000000000000000002",
        "cart_item_added",
        now,
    )
    .await;
    seed_event(
        pool,
        "usr_00000000000000000000000000000002",
        "order_completed",
        now,
    )
    .await;
    // u3: US -> not member.
    seed_profile(
        pool,
        "usr_00000000000000000000000000000003",
        serde_json::json!({"country":"US"}),
    )
    .await;
    seed_event(
        pool,
        "usr_00000000000000000000000000000003",
        "cart_item_added",
        now,
    )
    .await;
    seed_event(
        pool,
        "usr_00000000000000000000000000000003",
        "cart_item_added",
        now,
    )
    .await;
    // u4: only 1 cart add -> not member.
    seed_profile(
        pool,
        "usr_00000000000000000000000000000004",
        serde_json::json!({"country":"TR"}),
    )
    .await;
    seed_event(
        pool,
        "usr_00000000000000000000000000000004",
        "cart_item_added",
        now,
    )
    .await;
    // u5: cart adds older than 7d window -> not member (window boundary).
    seed_profile(
        pool,
        "usr_00000000000000000000000000000005",
        serde_json::json!({"country":"TR"}),
    )
    .await;
    seed_event(
        pool,
        "usr_00000000000000000000000000000005",
        "cart_item_added",
        now - chrono::Duration::days(8),
    )
    .await;
    seed_event(
        pool,
        "usr_00000000000000000000000000000005",
        "cart_item_added",
        now - chrono::Duration::days(8),
    )
    .await;

    let rule = serde_json::json!({"type":"and","children":[
            {"type":"attribute","attribute":"country","op":"eq","value":"TR"},
            {"type":"event","event":"cart_item_added","window":"P7D","op":"gte","count":2},
            {"type":"not","child":{"type":"event","event":"order_completed","window":"P30D","op":"gte","count":1}}]});
    let seg = store::create_segment(pool, "cart_tr", None, "dynamic", Some(rule), None)
        .await
        .unwrap_or_else(|_| {
            eprintln!("create segment failed");
            std::process::abort()
        });
    for i in 1..=5u8 {
        let _ = store::upsert_dirty(
            pool,
            &format!("usr_0000000000000000000000000000000{i}"),
            &[],
            "event",
        )
        .await;
    }
    assert!(tick(pool, &cfg()).await.is_ok());
    assert_eq!(
        members(pool, seg.segment_id).await,
        vec!["usr_00000000000000000000000000000001".to_string()]
    );

    // Late backdated purchase for u1 -> exits on next tick.
    seed_event(
        pool,
        "usr_00000000000000000000000000000001",
        "order_completed",
        now - chrono::Duration::days(1),
    )
    .await;
    let _ = store::upsert_dirty(pool, "usr_00000000000000000000000000000001", &[], "event").await;
    assert!(tick(pool, &cfg()).await.is_ok());
    assert!(members(pool, seg.segment_id).await.is_empty());
    db.teardown().await.expect("teardown test database");
}

#[tokio::test]
async fn reconcile_converges_after_rule_change() {
    let db = TestDb::fresh()
        .await
        .expect("create migrated test database");
    let pool = &db.pool;
    seed_profile(
        pool,
        "usr_00000000000000000000000000000001",
        serde_json::json!({"country":"TR"}),
    )
    .await;
    seed_profile(
        pool,
        "usr_00000000000000000000000000000002",
        serde_json::json!({"country":"US"}),
    )
    .await;
    let rule_tr =
        serde_json::json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"});
    let seg = store::create_segment(pool, "by_country", None, "dynamic", Some(rule_tr), None)
        .await
        .unwrap_or_else(|_| {
            eprintln!("create failed");
            std::process::abort()
        });
    let _ = store::upsert_dirty(pool, "usr_00000000000000000000000000000001", &[], "profile").await;
    let _ = store::upsert_dirty(pool, "usr_00000000000000000000000000000002", &[], "profile").await;
    assert!(tick(pool, &cfg()).await.is_ok());
    assert_eq!(members(pool, seg.segment_id).await.len(), 1);

    // Rule change TR -> US, reconcile converges to the other user.
    let rule_us =
        serde_json::json!({"type":"attribute","attribute":"country","op":"eq","value":"US"});
    let _ = store::update_segment(pool, seg.segment_id, None, None, Some(rule_us), None).await;
    assert!(reconcile_segment(pool, seg.segment_id, None).await.is_ok());
    assert_eq!(
        members(pool, seg.segment_id).await,
        vec!["usr_00000000000000000000000000000002".to_string()]
    );
    let after = store::get_segment(pool, seg.segment_id)
        .await
        .unwrap_or_default();
    assert!(after.is_some_and(|s| s.reconciled_at.is_some() && s.member_count == 1));
    db.teardown().await.expect("teardown test database");
}

#[tokio::test]
async fn absence_sweep_enters_and_exits() {
    let db = TestDb::fresh()
        .await
        .expect("create migrated test database");
    let pool = &db.pool;
    let now = Utc::now();
    // Rule: has cart add in last 10s (PT10S window lets the sweep expire it).
    seed_profile(
        pool,
        "usr_00000000000000000000000000000001",
        serde_json::json!({}),
    )
    .await;
    seed_event(
        pool,
        "usr_00000000000000000000000000000001",
        "cart_item_added",
        now - chrono::Duration::seconds(20),
    )
    .await;
    // Absence rule user: enters via sweep when no recent purchase.
    seed_profile(
        pool,
        "usr_00000000000000000000000000000002",
        serde_json::json!({"country":"TR"}),
    )
    .await;
    seed_event(
        pool,
        "usr_00000000000000000000000000000002",
        "order_completed",
        now - chrono::Duration::days(31),
    )
    .await;

    let recent = serde_json::json!({"type":"event","event":"cart_item_added","window":"PT10S","op":"gte","count":1});
    let seg_recent =
        store::create_segment(pool, "recent_cart", None, "dynamic", Some(recent), None)
            .await
            .unwrap_or_else(|_| {
                eprintln!("create failed");
                std::process::abort()
            });
    // Pre-seed a stale membership: the sweep must remove it (event expired).
    let _ = sqlx::query(
        "INSERT INTO segments.segment_membership (segment_id, user_id, rule_version, source) \
             VALUES ($1, 'usr_00000000000000000000000000000001', 1, 'evaluator')",
    )
    .bind(seg_recent.segment_id)
    .execute(pool)
    .await;
    let absence = serde_json::json!({"type":"and","children":[
            {"type":"attribute","attribute":"country","op":"eq","value":"TR"},
            {"type":"not","child":{"type":"event","event":"order_completed","window":"P30D","op":"gte","count":1}}]});
    let seg_abs =
        store::create_segment(pool, "no_purchase_tr", None, "dynamic", Some(absence), None)
            .await
            .unwrap_or_else(|_| {
                eprintln!("create failed");
                std::process::abort()
            });

    assert!(tick(pool, &cfg()).await.is_ok());
    assert!(
        members(pool, seg_recent.segment_id).await.is_empty(),
        "expired member removed by sweep"
    );
    assert_eq!(
        members(pool, seg_abs.segment_id).await,
        vec!["usr_00000000000000000000000000000002".to_string()],
        "absence user enters via sweep"
    );
    db.teardown().await.expect("teardown test database");
}

#[tokio::test]
async fn membership_apply_is_atomic_under_concurrency() {
    let db = TestDb::fresh()
        .await
        .expect("create migrated test database");
    let pool = &db.pool;
    let seg = match store::create_segment(pool, "atomic", None, "static", None, None).await {
        Ok(s) => s,
        Err(e) => {
            eprintln!("create failed: {e}");
            std::process::abort()
        }
    };
    let user = "usr_00000000000000000000000000000009";
    let mut handles = Vec::new();
    for _ in 0..8 {
        let pool = pool.clone();
        let sid = seg.segment_id;
        handles.push(tokio::spawn(async move {
            store::apply_membership(&pool, sid, user, true, 1)
                .await
                .unwrap_or(false)
        }));
    }
    let mut true_count = 0;
    for h in handles {
        if matches!(h.await, Ok(true)) {
            true_count += 1;
        }
    }
    assert_eq!(true_count, 1, "exactly one enter wins the race");
    let (members,): (i64,) =
        sqlx::query_as("SELECT count(*) FROM segments.segment_membership WHERE segment_id = $1")
            .bind(seg.segment_id)
            .fetch_one(pool)
            .await
            .unwrap_or((0,));
    assert_eq!(members, 1);
    let (count,): (i64,) =
        sqlx::query_as("SELECT member_count FROM segments.segment_defs WHERE segment_id = $1")
            .bind(seg.segment_id)
            .fetch_one(pool)
            .await
            .unwrap_or((0,));
    assert_eq!(count, 1, "member_count must not double-count");
    let (enters,): (i64,) = sqlx::query_as(
        "SELECT count(*) FROM journeys.journey_signals \
             WHERE signal_type = 'segment_enter' AND user_id = $1",
    )
    .bind(user)
    .fetch_one(pool)
    .await
    .unwrap_or((0,));
    assert_eq!(enters, 1, "only the winning enter emits a signal");

    // Now race N exits: only one may decrement / emit an exit signal.
    let mut handles = Vec::new();
    for _ in 0..8 {
        let pool = pool.clone();
        let sid = seg.segment_id;
        handles.push(tokio::spawn(async move {
            store::apply_membership(&pool, sid, user, false, 1)
                .await
                .unwrap_or(false)
        }));
    }
    let mut true_count = 0;
    for h in handles {
        if matches!(h.await, Ok(true)) {
            true_count += 1;
        }
    }
    assert_eq!(true_count, 1, "exactly one exit wins the race");
    let (count,): (i64,) =
        sqlx::query_as("SELECT member_count FROM segments.segment_defs WHERE segment_id = $1")
            .bind(seg.segment_id)
            .fetch_one(pool)
            .await
            .unwrap_or((0,));
    assert_eq!(count, 0);
    let (exits,): (i64,) = sqlx::query_as(
        "SELECT count(*) FROM journeys.journey_signals \
             WHERE signal_type = 'segment_exit' AND user_id = $1",
    )
    .bind(user)
    .fetch_one(pool)
    .await
    .unwrap_or((0,));
    assert_eq!(exits, 1, "only the winning exit emits a signal");
    db.teardown().await.expect("teardown test database");
}

#[tokio::test]
async fn static_csv_import_batches_and_classifies() {
    let db = TestDb::fresh()
        .await
        .expect("create migrated test database");
    let pool = &db.pool;
    let seg = match store::create_segment(pool, "csv_static", None, "static", None, None).await {
        Ok(s) => s,
        Err(e) => {
            eprintln!("create failed: {e}");
            std::process::abort()
        }
    };
    let a = "usr_00000000000000000000000000000011";
    let b = "usr_00000000000000000000000000000012";
    let erased = "usr_00000000000000000000000000000013";
    let missing = "usr_00000000000000000000000000000014";
    seed_profile(pool, a, serde_json::json!({})).await;
    seed_profile(pool, b, serde_json::json!({})).await;
    let _ = sqlx::query(
        "INSERT INTO identity.profiles (user_id, status, erased_at) \
             VALUES ($1, 'erased', clock_timestamp())",
    )
    .bind(erased)
    .execute(pool)
    .await;
    let csv = format!("\u{feff}user_id,extra\n{a},x\n{b},x\n{b},x\n{erased},x\n{missing},x\n\n");
    let outcome = import_static_members(pool, &seg, &csv)
        .await
        .expect("first CSV upload");
    assert_eq!(outcome.received, 5);
    assert_eq!(outcome.accepted, 2);
    assert_eq!(outcome.duplicates, 1);
    assert_eq!(outcome.rejected, 2);
    assert!(outcome.errors.iter().any(|e| e.code == "profile_not_found"));
    assert!(outcome.errors.iter().any(|e| e.code == "user_erased"));
    assert_eq!(members(pool, seg.segment_id).await.len(), 2);
    let seg_after = store::get_segment(pool, seg.segment_id)
        .await
        .unwrap_or_default();
    assert!(seg_after.is_some_and(|s| s.member_count == 2));

    // Second upload: existing members count as duplicates, nothing new.
    let outcome2 = import_static_members(pool, &seg, &csv)
        .await
        .expect("repeat CSV upload");
    assert_eq!(outcome2.accepted, 0);
    assert_eq!(outcome2.duplicates, 3);
    assert_eq!(outcome2.rejected, 2);
    assert_eq!(members(pool, seg.segment_id).await.len(), 2);
    db.teardown().await.expect("teardown test database");
}

#[tokio::test]
async fn upsert_dirty_unions_affected_segments() {
    let db = TestDb::fresh()
        .await
        .expect("create migrated test database");
    let pool = &db.pool;
    let a = Uuid::now_v7();
    let b = Uuid::now_v7();
    let user = "usr_00000000000000000000000000000021";
    let _ = store::upsert_dirty(pool, user, &[a], "event").await;
    let _ = store::upsert_dirty(pool, user, &[b], "profile").await;
    let lease = Uuid::now_v7();
    let batch = store::claim_dirty_batch(pool, lease, 10)
        .await
        .unwrap_or_default();
    let dirty = batch.iter().find(|d| d.user_id == user);
    assert!(
        dirty.is_some_and(|d| d.segment_ids.contains(&a) && d.segment_ids.contains(&b)),
        "pending segment ids must be unioned, not overwritten"
    );
    let _ = store::complete_dirty(pool, user, lease).await;
    // An "all segments" marker (empty array) absorbs any later specific ids.
    let _ = store::upsert_dirty(pool, user, &[], "event").await;
    let _ = store::upsert_dirty(pool, user, &[a], "profile").await;
    let batch = store::claim_dirty_batch(pool, Uuid::now_v7(), 10)
        .await
        .unwrap_or_default();
    let dirty = batch.iter().find(|d| d.user_id == user);
    assert!(
        dirty.is_some_and(|d| d.segment_ids.is_empty()),
        "empty segment_ids means all active dynamic segments"
    );
    db.teardown().await.expect("teardown test database");
}

#[tokio::test]
async fn list_segments_enriches_in_batches() {
    let db = TestDb::fresh()
        .await
        .expect("create migrated test database");
    let pool = &db.pool;
    let rule = serde_json::json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"});
    let s1 = store::create_segment(pool, "b1", None, "dynamic", Some(rule), None)
        .await
        .unwrap_or_else(|_| {
            eprintln!("create failed");
            std::process::abort()
        });
    let _ = store::create_segment(pool, "b2", None, "static", None, None).await;
    tick(pool, &cfg()).await.expect("finish initial backfill");
    let listed = store::list_segments(pool, None, None, 0, 50)
        .await
        .unwrap_or_default();
    assert_eq!(listed.len(), 2);
    let first = listed.iter().find(|s| s.segment_id == s1.segment_id);
    assert!(first.is_some_and(|s| s.member_count_exact));
    // A pending reconcile job makes the dynamic segment's count inexact.
    store::request_reconcile(pool, s1.segment_id)
        .await
        .expect("queue manual reconcile");
    let listed = store::list_segments(pool, None, None, 0, 50)
        .await
        .unwrap_or_default();
    let first = listed.iter().find(|s| s.segment_id == s1.segment_id);
    assert!(first.is_some_and(|s| !s.member_count_exact));
    db.teardown().await.expect("teardown test database");
}

#[tokio::test]
async fn export_job_writes_csv() {
    let db = TestDb::fresh()
        .await
        .expect("create migrated test database");
    let pool = &db.pool;
    let cfg = cfg();
    let seg = store::create_segment(pool, "exp_seg", None, "static", None, None)
        .await
        .expect("create segment");
    let mut ids: Vec<_> = (0..512).map(|n| format!("usr_{n:04}")).collect();
    ids.push("usr_a,quoted".to_owned());
    store::import_static_members(pool, seg.segment_id, 1, &ids)
        .await
        .expect("import static members");
    let export = store::create_export(
        pool,
        "segment_members",
        serde_json::json!({"segment_id": seg.segment_id, "format":"csv"}),
        None,
    )
    .await
    .expect("queue export");
    tick(pool, &cfg).await.expect("run export");
    let done = store::get_export(pool, export.export_id)
        .await
        .expect("poll export")
        .expect("export exists");
    let path = std::path::Path::new(&cfg.export_dir).join(format!("{}.csv", export.export_id));
    let body = tokio::fs::read_to_string(path).await.expect("read CSV");
    tokio::fs::remove_dir_all(&cfg.export_dir)
        .await
        .expect("remove test output");
    assert_eq!(done.status, "completed");
    assert_eq!(done.row_count, Some(513));
    assert_eq!(done.file_bytes, Some(body.len() as i64));
    assert_eq!(parse_static_csv(&body).expect("round trip CSV"), ids);
    db.teardown().await.expect("teardown test database");
}

#[tokio::test]
async fn consent_predicates_use_consents_not_profile_attributes_and_reevaluate() {
    let db = TestDb::fresh()
        .await
        .expect("create migrated test database");
    let pool = &db.pool;
    seed_profile(
        pool,
        "usr_00000000000000000000000000000001",
        serde_json::json!({"country": "TR", "email_consent": "granted"}),
    )
    .await;
    seed_profile(
        pool,
        "usr_00000000000000000000000000000002",
        serde_json::json!({"country": "TR", "consent.email.marketing": "granted"}),
    )
    .await;
    let rule = serde_json::json!({
        "type": "consent",
        "channel": "email",
        "purpose": "marketing",
        "status": "granted"
    });
    assert!(validate_rule(&rule).is_empty());
    let bad = serde_json::json!({"type":"consent","channel":"carrier-pigeon","purpose":"Bad Purpose","status":"maybe"});
    let codes: Vec<_> = validate_rule(&bad).into_iter().map(|e| e.code).collect();
    assert!(
        codes.iter().all(|code| code == "invalid_value"),
        "{codes:?}"
    );
    assert_eq!(codes.len(), 3, "channel, purpose and status all rejected");
    let seg = store::create_segment(pool, "email_consented", None, "dynamic", Some(rule), None)
        .await
        .expect("segment");
    // Attribute-only users are not members.
    assert!(tick(pool, &cfg()).await.is_ok());
    assert!(members(pool, seg.segment_id).await.is_empty());

    crate::identity::record_consent(
        pool,
        "usr_00000000000000000000000000000001",
        "email",
        "marketing",
        "granted",
        "api",
        Utc::now(),
        None,
        &serde_json::json!({}),
    )
    .await
    .expect("record granted consent");
    assert!(tick(pool, &cfg()).await.is_ok());
    assert_eq!(
        members(pool, seg.segment_id).await,
        vec!["usr_00000000000000000000000000000001".to_string()]
    );

    crate::identity::record_consent(
        pool,
        "usr_00000000000000000000000000000001",
        "email",
        "marketing",
        "revoked",
        "api",
        Utc::now() + chrono::Duration::seconds(1),
        None,
        &serde_json::json!({}),
    )
    .await
    .expect("record revoked consent");
    assert!(tick(pool, &cfg()).await.is_ok());
    assert!(members(pool, seg.segment_id).await.is_empty());
    db.teardown().await.expect("teardown test database");
}

#[tokio::test]
async fn preview_reports_zero_bounded_500_and_501_with_reachability() {
    let db = TestDb::fresh()
        .await
        .expect("create migrated test database");
    let pool = &db.pool;
    let keys = crate::identity::IdentityKeys {
        pii_hash_key: vec![7u8; 32],
        master_key: vec![9u8; 32],
        kdl: pool.clone(),
    };
    let rule = serde_json::json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"});

    let empty = preview_rule(pool, &keys, &rule, 5)
        .await
        .expect("empty preview");
    assert_eq!(empty["count"], 0);
    assert_eq!(empty["profiles_evaluated"], 0);
    assert_eq!(empty["profile_total"], 0);
    assert_eq!(empty["count_exact"], true);
    assert_eq!(empty["partial_coverage"], false);
    assert_eq!(empty["reachable_counts"]["email"], 0);
    assert!(empty["duration_ms"].is_u64());

    // First 10 profiles have email contact + granted marketing consent; 2 are suppressed.
    let mut suppressed_hashes: Vec<Vec<u8>> = Vec::new();
    for i in 1..=500u32 {
        let id = format!("usr_{i:032x}");
        let email_hash = if i <= 10 {
            let hash = vec![i as u8; 32];
            if i <= 2 {
                suppressed_hashes.push(hash.clone());
            }
            Some(hash)
        } else {
            None
        };
        sqlx::query("INSERT INTO identity.profiles(user_id, attributes, email_hash) VALUES ($1, '{\"country\":\"TR\"}'::jsonb, $2)")
            .bind(&id)
            .bind(email_hash.as_deref())
            .execute(pool)
            .await
            .expect("seed profile");
        if i <= 10 {
            sqlx::query("INSERT INTO identity.consents(user_id, channel, purpose, status, occurred_at) VALUES ($1,'email','marketing','granted',clock_timestamp())")
                .bind(&id)
                .execute(pool)
                .await
                .expect("seed consent");
        }
    }
    for hash in &suppressed_hashes {
        sqlx::query("INSERT INTO delivery.suppressions(channel, recipient_hash, reason, source) VALUES ('email',$1,'manual','api')")
            .bind(hash)
            .execute(pool)
            .await
            .expect("seed suppression");
    }
    let exact = preview_rule(pool, &keys, &rule, 5)
        .await
        .expect("500 preview");
    assert_eq!(exact["count"], 500);
    assert_eq!(exact["profiles_evaluated"], 500);
    assert_eq!(exact["profile_total"], 500);
    assert_eq!(exact["count_exact"], true);
    assert_eq!(exact["partial_coverage"], false);
    assert_eq!(exact["reachable_counts"]["email"], 8);
    assert_eq!(exact["reachable_counts"]["sms"], 0);
    assert_eq!(exact["reachable_counts"]["webhook"], 0);
    assert_eq!(exact["channel_reachability"]["email"]["suppressed"], 2);
    assert_eq!(
        exact["channel_reachability"]["email"]["consent_not_granted"],
        490
    );

    sqlx::query("INSERT INTO identity.profiles(user_id, attributes) VALUES ('usr_00000000000000000000000000000000', '{\"country\":\"TR\"}'::jsonb)")
        .execute(pool)
        .await
        .expect("seed 501st profile");
    let partial = preview_rule(pool, &keys, &rule, 5)
        .await
        .expect("501 preview");
    assert_eq!(partial["profiles_evaluated"], 500);
    assert_eq!(partial["profile_total"], 501);
    assert_eq!(partial["count"], 500, "only checked profiles counted");
    assert_eq!(partial["count_exact"], false);
    assert_eq!(partial["partial_coverage"], true);
    assert_eq!(partial["reachable_counts"]["email"], 8);
    db.teardown().await.expect("teardown test database");
}

async fn seed_event_props(
    pool: &PgPool,
    user: &str,
    ty: &str,
    occurred_at: DateTime<Utc>,
    props: Value,
) {
    let _ = sqlx::query(
        "INSERT INTO events.events (occurred_at, event_id, user_id, type, properties) \
         VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(occurred_at)
    .bind(Uuid::now_v7())
    .bind(user)
    .bind(ty)
    .bind(props)
    .execute(pool)
    .await;
}

#[test]
fn event_filter_validation_and_native_eq() {
    let ev = |extra: Value| {
        let mut base = serde_json::json!({"type":"event","event":"order_completed","window":"P14D","op":"gte","count":2});
        base.as_object_mut()
            .expect("object")
            .extend(extra.as_object().expect("object").clone());
        base
    };
    let ok = ev(serde_json::json!({"filters":[
        {"property":"currency","op":"eq","value":"USD"},
        {"property":"total","op":"gte","value":100},
        {"property":"details.sku","op":"neq","value":"X"},
        {"property":"coupon","op":"exists","value":false},
        {"property":"qty","op":"lt","value":3}
    ]}));
    assert!(
        validate_rule_with_retention(&ok, 90).is_empty(),
        "{:?}",
        validate_rule_with_retention(&ok, 90)
    );
    let field_has = |rule: &Value, needle: &str| {
        validate_rule_with_retention(rule, 90)
            .iter()
            .any(|e| e.field.contains(needle))
    };
    assert!(field_has(&ev(serde_json::json!({"filters":[]})), "filters"));
    assert!(field_has(
        &ev(serde_json::json!({"filters":[{"property":"a","op":"eq","value":1,"bogus":1}]})),
        "filters[0].bogus"
    ));
    assert!(field_has(
        &ev(serde_json::json!({"filters":[{"property":"a.b.c.d.e","op":"eq","value":1}]})),
        "filters[0].property"
    ));
    assert!(
        field_has(
            &ev(serde_json::json!({"filters":[{"property":"a","op":"in","value":1}]})),
            "unknown_filter_operator"
        ) || field_has(
            &ev(serde_json::json!({"filters":[{"property":"a","op":"in","value":1}]})),
            "filters[0].op"
        )
    );
    assert!(field_has(
        &ev(serde_json::json!({"filters":[{"property":"a","op":"eq","value":null}]})),
        "filters[0].value"
    ));
    assert!(field_has(
        &ev(serde_json::json!({"filters":[{"property":"a","op":"eq","value":[1]}]})),
        "filters[0].value"
    ));
    assert!(field_has(
        &ev(serde_json::json!({"filters":[{"property":"total","op":"gte","value":"100"}]})),
        "filters[0].value"
    ));
    assert!(field_has(
        &ev(serde_json::json!({"filters":[{"property":"a","op":"exists","value":"true"}]})),
        "filters[0].value"
    ));
    let long = "x".repeat(1025);
    assert!(field_has(
        &ev(serde_json::json!({"filters":[{"property":"a","op":"eq","value":long}]})),
        "filters[0].value"
    ));
    let six: Vec<Value> = (0..6)
        .map(|_| serde_json::json!({"property":"a","op":"eq","value":1}))
        .collect();
    assert!(field_has(
        &ev(serde_json::json!({"filters": six})),
        "filters"
    ));
    // Native eq counts, with overflow-safe integer validation.
    for (count, valid) in [
        (serde_json::json!(0), true),
        (serde_json::json!(2), true),
        (serde_json::json!(1_000_000), true),
        (serde_json::json!(1_000_001), false),
        (serde_json::json!(-1), false),
        (serde_json::json!(1.5), false),
        (serde_json::json!("2"), false),
        (serde_json::json!(u64::MAX), false),
    ] {
        let rule = serde_json::json!({"type":"event","event":"order_completed","window":"P14D","op":"eq","count":count});
        let errs = validate_rule_with_retention(&rule, 90);
        assert_eq!(errs.is_empty(), valid, "count={count} errs={errs:?}");
    }
}

#[test]
fn retention_window_validation_explicit_days() {
    let rule30 = serde_json::json!({"type":"event","event":"order_completed","window":"P30D","op":"gte","count":1});
    let errs = validate_rule_with_retention(&rule30, 14);
    assert!(
        errs.iter()
            .any(|e| e.code == "invalid_window" && e.message.contains("P14D")),
        "{errs:?}"
    );
    assert!(validate_rule_with_retention(&rule30, 30).is_empty());
    let rule7 = serde_json::json!({"type":"event","event":"order_completed","window":"P7D","op":"eq","count":0});
    assert!(validate_rule_with_retention(&rule7, 7).is_empty());
    assert!(!validate_rule_with_retention(&rule7, 6).is_empty());
}

#[test]
fn eval_rule_native_eq_counts() {
    use std::collections::HashMap;
    let key = open_engage_storage::segments::EventPredicate {
        event: "order_completed".into(),
        window_secs: 14 * 86_400,
        filters: vec![],
    };
    let mut counts = HashMap::new();
    counts.insert(key, 2i64);
    let consents = HashMap::new();
    for (op, want) in [("gte", true), ("lte", true), ("eq", true)] {
        let rule = serde_json::json!({"type":"event","event":"order_completed","window":"P14D","op":op,"count":2});
        assert_eq!(
            eval_rule(&rule, &serde_json::json!({}), &counts, &consents),
            want,
            "op={op}"
        );
    }
    let rule = serde_json::json!({"type":"event","event":"order_completed","window":"P14D","op":"eq","count":3});
    assert!(!eval_rule(
        &rule,
        &serde_json::json!({}),
        &counts,
        &consents
    ));
    let zero = serde_json::json!({"type":"event","event":"order_completed","window":"P14D","op":"eq","count":0});
    assert!(!eval_rule(
        &zero,
        &serde_json::json!({}),
        &counts,
        &consents
    ));
}

#[tokio::test]
async fn event_filters_same_occurrence_distinct_aggregates_preview_reconcile() {
    let db = TestDb::fresh()
        .await
        .expect("create migrated test database");
    let pool = &db.pool;
    let now = Utc::now();
    let (a, b, c) = (
        "usr_f00000000000000000000000000000a1",
        "usr_f00000000000000000000000000000b2",
        "usr_f00000000000000000000000000000c3",
    );
    for u in [a, b, c] {
        seed_profile(pool, u, serde_json::json!({})).await;
    }
    // A: high USD once, plus high EUR and low USD — no two qualify together.
    seed_event_props(
        pool,
        a,
        "order_completed",
        now,
        serde_json::json!({"currency":"USD","total":150}),
    )
    .await;
    seed_event_props(
        pool,
        a,
        "order_completed",
        now,
        serde_json::json!({"currency":"EUR","total":200}),
    )
    .await;
    seed_event_props(
        pool,
        a,
        "order_completed",
        now,
        serde_json::json!({"currency":"USD","total":10}),
    )
    .await;
    // B: two qualifying orders.
    seed_event_props(
        pool,
        b,
        "order_completed",
        now,
        serde_json::json!({"currency":"USD","total":150}),
    )
    .await;
    seed_event_props(
        pool,
        b,
        "order_completed",
        now,
        serde_json::json!({"currency":"USD","total":120}),
    )
    .await;
    // C: one high EUR order.
    seed_event_props(
        pool,
        c,
        "order_completed",
        now,
        serde_json::json!({"currency":"EUR","total":200}),
    )
    .await;

    let rule_usd = serde_json::json!({"type":"event","event":"order_completed","window":"P30D","op":"gte","count":2,"filters":[
        {"property":"currency","op":"eq","value":"USD"},
        {"property":"total","op":"gte","value":100}]});
    let seg = store::create_segment(
        pool,
        "high_usd_orders",
        None,
        "dynamic",
        Some(rule_usd.clone()),
        None,
    )
    .await
    .expect("segment");
    let rule_eur = serde_json::json!({"type":"event","event":"order_completed","window":"P30D","op":"gte","count":1,"filters":[
        {"property":"currency","op":"eq","value":"EUR"},
        {"property":"total","op":"gte","value":50}]});
    let seg_eur = store::create_segment(
        pool,
        "high_eur_orders",
        None,
        "dynamic",
        Some(rule_eur),
        None,
    )
    .await
    .expect("eur segment");
    for u in [a, b, c] {
        let _ = store::upsert_dirty(pool, u, &[], "event").await;
    }
    assert!(tick(pool, &cfg()).await.is_ok());
    assert_eq!(members(pool, seg.segment_id).await, vec![b.to_string()]);
    let mut eur_members = members(pool, seg_eur.segment_id).await;
    eur_members.sort();
    assert_eq!(eur_members, vec![a.to_string(), c.to_string()]);

    let keys = crate::identity::IdentityKeys {
        pii_hash_key: vec![7u8; 32],
        master_key: vec![9u8; 32],
        kdl: pool.clone(),
    };
    let preview = preview_rule(pool, &keys, &rule_usd, 5)
        .await
        .expect("preview");
    assert_eq!(preview["count"], 1);
    assert_eq!(preview["count_exact"], true);
    assert!(evaluate_profile(pool, b, &rule_usd).await.expect("eval b"));
    assert!(!evaluate_profile(pool, a, &rule_usd).await.expect("eval a"));

    reconcile_segment(pool, seg.segment_id, None)
        .await
        .expect("reconcile");
    assert_eq!(members(pool, seg.segment_id).await, vec![b.to_string()]);
    db.teardown().await.expect("teardown test database");
}

#[tokio::test]
async fn event_filters_missing_null_types_nested_and_exists_false() {
    let db = TestDb::fresh()
        .await
        .expect("create migrated test database");
    let pool = &db.pool;
    let now = Utc::now();
    let (d, e, f, g) = (
        "usr_f00000000000000000000000000000d4",
        "usr_f00000000000000000000000000000e5",
        "usr_f00000000000000000000000000000f6",
        "usr_f000000000000000000000000000007",
    );
    for u in [d, e, f, g] {
        seed_profile(pool, u, serde_json::json!({})).await;
    }
    // D qualifies once via the fully matching occurrence; junk must not error or count.
    seed_event_props(
        pool,
        d,
        "order_completed",
        now,
        serde_json::json!({"currency":"USD","total":"100","details":{"sku":"A1"}}),
    )
    .await;
    seed_event_props(
        pool,
        d,
        "order_completed",
        now,
        serde_json::json!({"currency":null,"total":999,"details":{"sku":"A1"}}),
    )
    .await;
    seed_event_props(pool, d, "order_completed", now, serde_json::json!({})).await;
    seed_event_props(
        pool,
        d,
        "order_completed",
        now,
        serde_json::json!({"currency":"USD","total":100,"details":{"sku":"A1"}}),
    )
    .await;
    // E: numeric string total never coerces. F: wrong nested sku. G: missing details.
    seed_event_props(
        pool,
        e,
        "order_completed",
        now,
        serde_json::json!({"currency":"USD","total":"100","details":{"sku":"A1"}}),
    )
    .await;
    seed_event_props(
        pool,
        f,
        "order_completed",
        now,
        serde_json::json!({"currency":"USD","total":150,"details":{"sku":"B2"}}),
    )
    .await;
    seed_event_props(
        pool,
        g,
        "order_completed",
        now,
        serde_json::json!({"currency":"USD","total":150}),
    )
    .await;
    let rule = serde_json::json!({"type":"event","event":"order_completed","window":"P30D","op":"gte","count":1,"filters":[
        {"property":"currency","op":"eq","value":"USD"},
        {"property":"total","op":"gte","value":100},
        {"property":"details.sku","op":"eq","value":"A1"}]});
    let seg = store::create_segment(pool, "usd_a1_orders", None, "dynamic", Some(rule), None)
        .await
        .expect("segment");
    // exists false: missing and null coupon both qualify, a value does not.
    let (h, i, j) = (
        "usr_f00000000000000000000000000000h8",
        "usr_f00000000000000000000000000000i9",
        "usr_f00000000000000000000000000000j0",
    );
    for u in [h, i, j] {
        seed_profile(pool, u, serde_json::json!({})).await;
    }
    seed_event_props(pool, h, "page_viewed", now, serde_json::json!({})).await;
    seed_event_props(
        pool,
        i,
        "page_viewed",
        now,
        serde_json::json!({"coupon":null}),
    )
    .await;
    seed_event_props(
        pool,
        j,
        "page_viewed",
        now,
        serde_json::json!({"coupon":"X"}),
    )
    .await;
    let rule2 = serde_json::json!({"type":"event","event":"page_viewed","window":"P30D","op":"gte","count":1,"filters":[
        {"property":"coupon","op":"exists","value":false}]});
    let seg2 = store::create_segment(pool, "no_coupon_views", None, "dynamic", Some(rule2), None)
        .await
        .expect("segment2");
    for u in [d, e, f, g, h, i, j] {
        let _ = store::upsert_dirty(pool, u, &[], "event").await;
    }
    assert!(tick(pool, &cfg()).await.is_ok());
    assert_eq!(members(pool, seg.segment_id).await, vec![d.to_string()]);
    let mut m2 = members(pool, seg2.segment_id).await;
    m2.sort();
    assert_eq!(m2, vec![h.to_string(), i.to_string()]);
    db.teardown().await.expect("teardown test database");
}

#[tokio::test]
async fn merged_descendant_events_count_for_root_and_unmerge_removes() {
    let db = TestDb::fresh()
        .await
        .expect("create migrated test database");
    let pool = &db.pool;
    let now = Utc::now();
    let (root, mid, leaf) = (
        "usr_f00000000000000000000000000000r0",
        "usr_f00000000000000000000000000000m1",
        "usr_f00000000000000000000000000000l2",
    );
    seed_profile(pool, root, serde_json::json!({})).await;
    for (u, into) in [(mid, root), (leaf, mid)] {
        let _ = sqlx::query(
            "INSERT INTO identity.profiles (user_id, status, merged_into) VALUES ($1, 'merged', $2)",
        )
        .bind(u)
        .bind(into)
        .execute(pool)
        .await;
    }
    seed_event_props(
        pool,
        leaf,
        "order_completed",
        now,
        serde_json::json!({"currency":"USD","total":150}),
    )
    .await;
    seed_event_props(
        pool,
        mid,
        "order_completed",
        now,
        serde_json::json!({"currency":"USD","total":120}),
    )
    .await;
    let rule = serde_json::json!({"type":"event","event":"order_completed","window":"P30D","op":"gte","count":2,"filters":[
        {"property":"currency","op":"eq","value":"USD"},
        {"property":"total","op":"gte","value":100}]});
    let seg = store::create_segment(
        pool,
        "merged_high_orders",
        None,
        "dynamic",
        Some(rule.clone()),
        None,
    )
    .await
    .expect("segment");
    // Native eq-zero segment: root qualifies via its expanded history, a
    // brand-new profile with no orders also qualifies.
    let rule_zero = serde_json::json!({"type":"event","event":"order_completed","window":"P30D","op":"eq","count":0});
    let seg_zero = store::create_segment(
        pool,
        "no_orders",
        None,
        "dynamic",
        Some(rule_zero.clone()),
        None,
    )
    .await
    .expect("zero segment");
    let newbie = "usr_f00000000000000000000000000000n3";
    seed_profile(pool, newbie, serde_json::json!({})).await;
    for u in [root, newbie] {
        let _ = store::upsert_dirty(pool, u, &[], "event").await;
    }
    assert!(tick(pool, &cfg()).await.is_ok());
    assert_eq!(members(pool, seg.segment_id).await, vec![root.to_string()]);
    assert_eq!(
        members(pool, seg_zero.segment_id).await,
        vec![newbie.to_string()]
    );
    assert!(evaluate_profile(pool, root, &rule)
        .await
        .expect("eval root"));
    assert!(
        !evaluate_profile(pool, leaf, &rule)
            .await
            .expect("eval leaf"),
        "merged descendants never become members"
    );
    reconcile_segment(pool, seg.segment_id, None)
        .await
        .expect("reconcile");
    assert_eq!(members(pool, seg.segment_id).await, vec![root.to_string()]);

    // Unmerge leaf back to active: its event no longer counts toward root.
    let _ = sqlx::query(
        "UPDATE identity.profiles SET status='active', merged_into=NULL WHERE user_id=$1",
    )
    .bind(leaf)
    .execute(pool)
    .await;
    let _ = store::upsert_dirty(pool, root, &[], "profile").await;
    assert!(tick(pool, &cfg()).await.is_ok());
    assert!(
        members(pool, seg.segment_id).await.is_empty(),
        "unmerged contribution removed on reevaluation"
    );
    assert!(
        !evaluate_profile(pool, leaf, &rule)
            .await
            .expect("eval leaf after unmerge"),
        "leaf alone has one qualifying order"
    );
    db.teardown().await.expect("teardown test database");
}
