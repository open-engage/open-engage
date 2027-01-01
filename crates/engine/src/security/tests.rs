use open_engage_contracts::Config;
use serde_json::{json, Value};
use sqlx::PgPool;

use open_engage_storage::security as store;

use super::*;
use open_engage_testkit::TestDb;

fn test_cfg() -> Config {
    Config {
        database_url: String::new(),
        master_key: vec![7u8; 32],
        pii_hash_key: vec![9u8; 32],
        kdl_dsn: None,
        export_dir: format!(
            "{}/oe_test_exports_{}",
            std::env::temp_dir().display(),
            uuid::Uuid::now_v7()
        ),
        http_addr: "127.0.0.1:0".to_string(),
        metrics_public: false,
        allow_insecure_webhooks: true,
    }
}

async fn fresh_pair() -> (TestDb, TestDb) {
    let main = TestDb::fresh()
        .await
        .expect("create migrated test database");
    let kdl = TestDb::fresh()
        .await
        .expect("create migrated test database");
    (main, kdl)
}

#[test]
fn aes256_block_matches_fips197() {
    let mut key = [0u8; 32];
    for (i, b) in key.iter_mut().enumerate() {
        *b = i as u8;
    }
    let mut block: [u8; 16] = [
        0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee,
        0xff,
    ];
    aes256_encrypt_block(&key, &mut block).unwrap();
    let expected: [u8; 16] = [
        0x8e, 0xa2, 0xb7, 0xca, 0x51, 0x67, 0x45, 0xbf, 0xea, 0xfc, 0x49, 0x90, 0x4b, 0x49, 0x60,
        0x89,
    ];
    assert_eq!(block, expected);
    aes256_decrypt_block(&key, &mut block).unwrap();
    assert_eq!(block[0], 0x00);
    assert_eq!(block[15], 0xff);
}

#[test]
fn kw_wrap_unwrap_roundtrip_and_tamper() {
    let kek = [3u8; 32];
    let mut dek = [0u8; 32];
    for (i, b) in dek.iter_mut().enumerate() {
        *b = (i * 7) as u8;
    }
    let wrapped = kw_wrap(&kek, &dek).unwrap();
    assert_eq!(wrapped.len(), 40);
    let back = kw_unwrap(&kek, &wrapped).unwrap();
    assert_eq!(back, dek);
    let mut tampered = wrapped.clone();
    tampered[20] ^= 0x01;
    assert!(kw_unwrap(&kek, &tampered).is_err());
}

#[test]
fn identifier_hashes_normalize() {
    let cfg = test_cfg();
    assert_eq!(
        email_digest(&cfg, "  Ada@Example.com "),
        email_digest(&cfg, "ada@example.com")
    );
    assert_eq!(
        phone_digest(&cfg, "+90 (555) 123-45.67"),
        phone_digest(&cfg, "+905551234567")
    );
    assert_ne!(
        email_digest(&cfg, "a@example.com"),
        email_digest(&cfg, "b@example.com")
    );
}

#[test]
fn csv_formula_escape_cases() {
    assert_eq!(escape_csv_cell("=cmd"), "'=cmd");
    assert_eq!(escape_csv_cell("+cmd"), "'+cmd");
    assert_eq!(escape_csv_cell("-cmd"), "'-cmd");
    assert_eq!(escape_csv_cell("@cmd"), "'@cmd");
    assert_eq!(escape_csv_cell("\tcmd"), "'\tcmd");
    assert_eq!(escape_csv_cell("safe"), "safe");
    assert_eq!(escape_csv_cell(""), "");
}

#[test]
fn masks_match_spec_examples() {
    assert_eq!(mask_email("ada.lovelace@example.com"), "a***@example.com");
    assert_eq!(mask_phone("+905551234567"), "+90******67");
    assert_eq!(mask_name("Ada"), "A***");
}

#[test]
fn password_hash_and_verify() {
    let phc = hash_password("correct horse battery staple").unwrap();
    assert!(phc.contains("argon2id"));
    assert!(verify_password("correct horse battery staple", &phc));
    assert!(!verify_password("wrong password value", &phc));
    assert!(hash_password("short").is_err());
}

#[test]
fn session_sign_verify_roundtrip_and_tamper() {
    let cfg = test_cfg();
    let user = uuid::Uuid::now_v7();
    let (cookie, csrf) = sign_session(&cfg, user);
    let session = verify_session(&cfg, &cookie).unwrap();
    assert_eq!(session.user_id, user);
    assert_eq!(session.csrf, csrf);
    assert!(verify_session(&cfg, &format!("{cookie}x")).is_none());
    assert!(verify_session(&cfg, "garbage").is_none());
}

#[tokio::test]
async fn audit_append_verify_and_tamper_detection() {
    let main = TestDb::fresh()
        .await
        .expect("create migrated test database");
    let pool = &main.pool;
    for i in 0..3 {
        record_audit(
            pool,
            store::NewAudit {
                event_type: "segment.updated".to_string(),
                actor_type: "api_key".to_string(),
                actor_id: Some("api_key:test".to_string()),
                subject_type: Some("segment".to_string()),
                subject_id: Some(format!("seg-{i}")),
                payload: json!({"i": i}),
            },
        )
        .await
        .unwrap();
    }
    let report = verify_audit(pool).await.unwrap();
    assert!(report.ok, "chain must verify: {:?}", report.first_invalid);
    assert_eq!(report.checked, 3);

    // Tamper: rewrite a payload -> hash_mismatch.
    sqlx::query("UPDATE app.audit_log SET payload = '{\"i\":99}'::jsonb WHERE seq = 2")
        .execute(pool)
        .await
        .unwrap();
    let report = verify_audit(pool).await.unwrap();
    assert!(!report.ok);
    let (seq, _id, reason) = report.first_invalid.unwrap();
    assert_eq!(seq, 2);
    assert_eq!(reason, "hash_mismatch");

    // Restore payload, then delete the middle row -> chain break.
    sqlx::query("UPDATE app.audit_log SET payload = '{\"i\":1}'::jsonb WHERE seq = 2")
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM app.audit_log WHERE seq = 2")
        .execute(pool)
        .await
        .unwrap();
    let report = verify_audit(pool).await.unwrap();
    assert!(!report.ok);
    let (_seq, _id, reason) = report.first_invalid.unwrap();
    assert!(reason == "chain_break" || reason == "prev_hash_mismatch");
    main.teardown().await.expect("teardown test database");
}

#[tokio::test]
async fn vault_roundtrip_destroy_and_restore_replay() {
    let (main, kdl_db) = fresh_pair().await;
    let (pool, kdl) = (&main.pool, &kdl_db.pool);
    let cfg = test_cfg();
    sqlx::query("INSERT INTO identity.profiles (user_id) VALUES ('usr_vault')")
        .execute(pool)
        .await
        .unwrap();

    let fields = json!({"email": "ada@example.com", "phone": "+905551234567"});
    let key_id = encrypt_pii(pool, kdl, &cfg, "usr_vault", &fields)
        .await
        .unwrap();
    let decrypted = decrypt_pii(pool, kdl, &cfg, "usr_vault").await.unwrap();
    assert_eq!(decrypted["email"], "ada@example.com");
    assert_eq!(decrypted["phone"], "+905551234567");

    // Merge-write another field; DEK/key_id stay stable.
    let key_id2 = encrypt_pii(pool, kdl, &cfg, "usr_vault", &json!({"first_name": "Ada"}))
        .await
        .unwrap();
    assert_eq!(key_id2, key_id);
    let decrypted = decrypt_pii(pool, kdl, &cfg, "usr_vault").await.unwrap();
    assert_eq!(decrypted["first_name"], "Ada");
    assert_eq!(decrypted["email"], "ada@example.com");

    // Snapshot the live vault row (simulated pre-erasure backup).
    let snapshot = store::get_vault(pool, "usr_vault").await.unwrap().unwrap();
    assert!(snapshot.wrapped_dek.is_some() && snapshot.ciphertext.is_some());

    // Destroy DEK -> decrypt must fail, vault nulled.
    let outcome = destroy_user_dek(pool, kdl, &cfg, "usr_vault", None)
        .await
        .unwrap();
    assert_eq!(outcome.key_id, Some(key_id));
    assert!(outcome.key_secret_sha256.is_some());
    assert!(matches!(
        decrypt_pii(pool, kdl, &cfg, "usr_vault").await,
        Err(SecurityError::Destroyed)
    ));
    let row = store::get_vault(pool, "usr_vault").await.unwrap().unwrap();
    assert!(row.destroyed_at.is_some());
    assert!(row.wrapped_dek.is_none() && row.ciphertext.is_none());

    // Restore the pre-destroy snapshot row (backup restore), then replay.
    sqlx::query(
        "UPDATE identity.pii_vault SET wrapped_dek=$2, ciphertext=$3, nonce=$4, \
             auth_tag=$5, destroyed_at=NULL, destroyed_by_request_id=NULL WHERE user_id=$1",
    )
    .bind("usr_vault")
    .bind(&snapshot.wrapped_dek)
    .bind(&snapshot.ciphertext)
    .bind(&snapshot.nonce)
    .bind(&snapshot.auth_tag)
    .execute(pool)
    .await
    .unwrap();
    // Even before replay the secret is gone from the KDL: unreadable.
    assert!(decrypt_pii(pool, kdl, &cfg, "usr_vault").await.is_err());
    let nulled = replay_ledger(pool, kdl).await.unwrap();
    assert!(nulled >= 1);
    assert!(decrypt_pii(pool, kdl, &cfg, "usr_vault").await.is_err());
    let row = store::get_vault(pool, "usr_vault").await.unwrap().unwrap();
    assert!(row.destroyed_at.is_some());
    assert!(row.ciphertext.is_none());
    main.teardown().await.expect("teardown test database");
    kdl_db.teardown().await.expect("teardown test database");
}

async fn seed_erasure_user(pool: &PgPool) -> (uuid::Uuid, uuid::Uuid) {
    sqlx::query("INSERT INTO identity.profiles (user_id, attributes) VALUES ('usr_erase', '{\"country\":\"TR\"}'::jsonb)")
            .execute(pool)
            .await
            .unwrap();
    sqlx::query(
        "INSERT INTO identity.identifiers (identifier_type, value, user_id) VALUES \
             ('external_id','ext-erase','usr_erase')",
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO identity.consents (user_id, channel, purpose, status, occurred_at) \
             VALUES ('usr_erase','email','marketing','granted', now())",
    )
    .execute(pool)
    .await
    .unwrap();
    let event_id = uuid::Uuid::now_v7();
    sqlx::query(
        "INSERT INTO events.events (occurred_at, event_id, user_id, type, properties) \
             VALUES (now(), $1, 'usr_erase', 'order_completed', '{\"order_id\":\"o1\"}'::jsonb)",
    )
    .bind(event_id)
    .execute(pool)
    .await
    .unwrap();
    // Segment + member.
    let (segment_id,): (uuid::Uuid,) = sqlx::query_as(
        "INSERT INTO segments.segment_defs (name, kind, rule, mode) \
             VALUES ('erase-seg','dynamic','{\"op\":\"and\",\"children\":[]}','reconcile') \
             RETURNING segment_id",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO segments.segment_membership (segment_id, user_id, rule_version) \
             VALUES ($1,'usr_erase',1)",
    )
    .bind(segment_id)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO segments.segment_dirty_users (user_id) VALUES ('usr_erase')")
        .execute(pool)
        .await
        .unwrap();
    // Journey def/revision/run/waiter.
    let (journey_id,): (uuid::Uuid,) = sqlx::query_as(
        "INSERT INTO journeys.journey_defs (name, status) \
             VALUES ('erase-journey','draft') RETURNING journey_id",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO journeys.journey_revisions (journey_id, version, definition, status) \
             VALUES ($1,1,'{}','draft')",
    )
    .bind(journey_id)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE journeys.journey_defs SET status='active', active_version=1 WHERE journey_id=$1",
    )
    .bind(journey_id)
    .execute(pool)
    .await
    .unwrap();
    let (run_id,): (uuid::Uuid,) = sqlx::query_as(
            "INSERT INTO journeys.journey_runs (journey_id, journey_version, user_id, status, current_node_id) \
             VALUES ($1,1,'usr_erase','waiting','node_wait') RETURNING run_id",
        )
        .bind(journey_id)
        .fetch_one(pool)
        .await
        .unwrap();
    sqlx::query(
            "INSERT INTO journeys.journey_waiters (run_id, node_id, journey_id, user_id, wait_type, due_at, status) \
             VALUES ($1,'node_wait',$2,'usr_erase','duration', now() + interval '1 hour','waiting')",
        )
        .bind(run_id)
        .bind(journey_id)
        .execute(pool)
        .await
        .unwrap();
    // Send ledger row.
    sqlx::query(
            "INSERT INTO delivery.send_ledger (message_id, user_id, channel, origin, idempotency_key, provider, status) \
             VALUES ('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', \
             'usr_erase','email','api','api:erase-test','ses','queued')",
        )
        .execute(pool)
        .await
        .unwrap();
    (segment_id, run_id)
}

#[tokio::test]
async fn erasure_saga_end_to_end() {
    let main = TestDb::fresh()
        .await
        .expect("create migrated test database");
    let pool = &main.pool;
    let cfg = test_cfg();
    seed_erasure_user(pool).await;
    // Vault PII (KDL = main DB in this test; separate-KDL covered above).
    encrypt_pii(
        pool,
        pool,
        &cfg,
        "usr_erase",
        &json!({"email": "erase-me@example.com", "phone": "+905551234567"}),
    )
    .await
    .unwrap();
    // Profile digests the saga hashes for suppressions.
    let email_digest = email_digest(&cfg, "erase-me@example.com");
    sqlx::query("UPDATE identity.profiles SET email_hash=$2 WHERE user_id=$1")
        .bind("usr_erase")
        .bind(&email_digest)
        .execute(pool)
        .await
        .unwrap();

    let (req, steps) = create_erasure(pool, "api_key:test", "usr_erase", "user_request")
        .await
        .unwrap();
    assert_eq!(req.status, "pending");
    assert_eq!(steps.len(), 12);
    assert_eq!(steps[0].step_name, "block_sends");
    assert_eq!(steps[11].step_name, "audit_bundle");

    // Duplicate while open -> conflict.
    assert!(matches!(
        create_erasure(pool, "api_key:test", "usr_erase", "user_request").await,
        Err(SecurityError::Conflict(_))
    ));

    for _ in 0..40 {
        tick(pool, &cfg).await.unwrap();
        let (current, _) = store::get_request(pool, req.request_id)
            .await
            .unwrap()
            .unwrap();
        if current.status == "completed" {
            break;
        }
        assert_ne!(
            current.status, "failed",
            "saga must not fail: {:?}",
            current.error
        );
    }
    let (done, done_steps) = store::get_request(pool, req.request_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(done.status, "completed", "error: {:?}", done.error);
    assert!(done_steps.iter().all(|s| s.status == "completed"));
    assert!(done.key_destroyed_at.is_some());

    // Canary zeros + suppression positive check.
    let canary = &done.canary_result;
    for key in [
        "profile",
        "identifiers",
        "pii_vault",
        "consents",
        "merge_log",
        "events",
        "segment_membership",
        "segment_dirty_users",
        "journey_runs",
        "journey_waiters",
        "journey_signals",
        "journey_goals",
        "send_ledger",
        "provider_events",
        "outbound_webhook_events",
        "user_daily_features",
        "usage_counters",
        "projection_buckets",
    ] {
        assert_eq!(
            canary.get(key).and_then(Value::as_i64),
            Some(0),
            "canary {key}"
        );
    }
    assert!(canary["erasure_suppressions"].as_i64().unwrap_or(0) >= 2);
    assert_eq!(canary["pii_decrypt"], "failed_key_destroyed");

    // Suppression retained (hash-only), profile/PII gone, audit present.
    let (supp,): (i64,) =
        sqlx::query_as("SELECT count(*) FROM delivery.suppressions WHERE reason='erasure'")
            .fetch_one(pool)
            .await
            .unwrap();
    assert!(supp >= 2);
    assert!(store::profile_status(pool, "usr_erase")
        .await
        .unwrap()
        .is_none());
    assert!(decrypt_pii(pool, pool, &cfg, "usr_erase").await.is_err());
    let (audited,): (i64,) =
        sqlx::query_as("SELECT count(*) FROM app.audit_log WHERE event_type='profile.erased'")
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(audited, 1);
    assert!(verify_audit(pool).await.unwrap().ok);

    // Second erasure after completion -> erased (410-class).
    assert!(matches!(
        create_erasure(pool, "api_key:test", "usr_erase", "user_request").await,
        Err(SecurityError::Erased)
    ));
    // Unknown user -> not found.
    assert!(matches!(
        create_erasure(pool, "api_key:test", "usr_nope", "user_request").await,
        Err(SecurityError::NotFound(_))
    ));
    main.teardown().await.expect("teardown test database");
}

#[tokio::test]
async fn dsar_export_contents_exact_keys_and_no_other_user() {
    let main = TestDb::fresh()
        .await
        .expect("create migrated test database");
    let pool = &main.pool;
    let cfg = test_cfg();
    seed_erasure_user(pool).await;
    encrypt_pii(
        pool,
        pool,
        &cfg,
        "usr_erase",
        &json!({"email": "jane@example.com", "first_name": "Jane"}),
    )
    .await
    .unwrap();
    // Identifier row with the hashed email value (as ingest stores it).
    let digest_hex = hex::encode(email_digest(&cfg, "jane@example.com"));
    sqlx::query(
        "INSERT INTO identity.identifiers (identifier_type, value, user_id) \
             VALUES ('email',$1,'usr_erase') ON CONFLICT DO NOTHING",
    )
    .bind(&digest_hex)
    .execute(pool)
    .await
    .unwrap();
    // A second user whose data must never leak into the export.
    sqlx::query("INSERT INTO identity.profiles (user_id) VALUES ('usr_other')")
        .execute(pool)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO events.events (occurred_at, event_id, user_id, type) \
             VALUES (now(), $1, 'usr_other', 'other_event')",
    )
    .bind(uuid::Uuid::now_v7())
    .execute(pool)
    .await
    .unwrap();

    let job = create_dsar_export(pool, "api_key:test", "usr_erase", "json")
        .await
        .unwrap();
    assert_eq!(job.kind, "dsar_access");
    assert_eq!(job.status, "pending");
    for _ in 0..10 {
        tick(pool, &cfg).await.unwrap();
        let current = store::get_export_job(pool, job.export_id)
            .await
            .unwrap()
            .unwrap();
        if current.status == "completed" {
            break;
        }
    }
    let done = store::get_export_job(pool, job.export_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(done.status, "completed", "error: {:?}", done.error);
    let path = done.file_path.clone().unwrap();
    let bytes = tokio::fs::read(format!("{}/{}", cfg.export_dir, path))
        .await
        .unwrap();
    let text = String::from_utf8(bytes).unwrap();
    let bundle: Value = serde_json::from_str(&text).unwrap();
    let keys: Vec<&str> = bundle
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    let mut sorted = keys.clone();
    sorted.sort_unstable();
    assert_eq!(
        sorted,
        vec![
            "consents",
            "erasure_requests",
            "events",
            "exported_at",
            "identifiers",
            "journey_runs",
            "profile",
            "segment_memberships",
            "sends",
            "suppressions",
            "user_id",
        ]
    );
    // Decrypted email present; other user's canary absent everywhere.
    assert!(text.contains("jane@example.com"));
    assert!(text.contains("Jane"));
    assert!(!text.contains("usr_other"));
    assert!(!text.contains("other_event"));
    assert!(bundle["identifiers"]
        .as_array()
        .unwrap()
        .iter()
        .any(|i| i["value"] == "jane@example.com"));
    assert_eq!(bundle["events"].as_array().unwrap().len(), 1);
    assert_eq!(bundle["sends"].as_array().unwrap().len(), 1);

    // CSV variant: header + long-form rows.
    let csv_job = create_dsar_export(pool, "api_key:test", "usr_erase", "csv")
        .await
        .unwrap();
    for _ in 0..10 {
        tick(pool, &cfg).await.unwrap();
        let current = store::get_export_job(pool, csv_job.export_id)
            .await
            .unwrap()
            .unwrap();
        if current.status == "completed" {
            break;
        }
    }
    let csv_done = store::get_export_job(pool, csv_job.export_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(csv_done.status, "completed");
    let csv_path = csv_done.file_path.clone().unwrap();
    let csv_text = tokio::fs::read_to_string(format!("{}/{}", cfg.export_dir, csv_path))
        .await
        .unwrap();
    assert!(csv_text.starts_with("section,id,timestamp,payload_json"));
    assert!(csv_text.contains("events,"));
    assert!(csv_text.contains("order_completed"));
    main.teardown().await.expect("teardown test database");
}

#[tokio::test]
async fn retention_purge_dry_run_then_execute() {
    let main = TestDb::fresh()
        .await
        .expect("create migrated test database");
    let pool = &main.pool;
    let cfg = test_cfg();
    // Old partition with an old event (partition maintenance normally
    // owns creation; the test creates it directly).
    sqlx::query(
        "CREATE TABLE events.events_p20200101 PARTITION OF events.events \
             FOR VALUES FROM ('2020-01-01 00:00:00+00') TO ('2020-01-02 00:00:00+00')",
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO events.events (occurred_at, event_id, user_id, type) \
             VALUES ('2020-01-01T12:00:00Z', $1, 'usr_old', 'old_event')",
    )
    .bind(uuid::Uuid::now_v7())
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO events.ingest_dedupe (event_id, expires_at) \
             VALUES ($1, now() - interval '2 days')",
    )
    .bind(uuid::Uuid::now_v7())
    .execute(pool)
    .await
    .unwrap();

    let dry = retention_purge(pool, &cfg, "api_key:test", true)
        .await
        .unwrap();
    assert_eq!(dry["dry_run"], true);
    assert_eq!(dry["executed"], false);
    let partitions = dry["candidates"]["events_partitions"]
        .as_array()
        .unwrap()
        .clone();
    assert!(partitions.iter().any(|p| p == "events_p20200101"));
    assert_eq!(dry["candidates"]["events_rows"], 1);
    // Dry run deleted nothing.
    let (still,): (bool,) =
        sqlx::query_as("SELECT to_regclass('events.events_p20200101') IS NOT NULL")
            .fetch_one(pool)
            .await
            .unwrap();
    assert!(still);
    // The dry-run audit entry is committed (not rolled back on return).
    let (dry_audits,): (i64,) = sqlx::query_as(
        "SELECT count(*) FROM app.audit_log \
              WHERE event_type='privacy.retention.purge.dry_run'",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(dry_audits, 1);

    // Expired DSAR export file on disk must be deleted by the purge
    // (its export_jobs row is removed too).
    std::fs::create_dir_all(&cfg.export_dir).unwrap();
    let export_id = uuid::Uuid::now_v7();
    let export_rel = format!("{export_id}.json");
    std::fs::write(format!("{}/{}", cfg.export_dir, export_rel), b"{}").unwrap();
    sqlx::query(
        "INSERT INTO analytics.export_jobs (export_id, kind, status, file_path, created_at) \
             VALUES ($1, 'dsar_access', 'completed', $2, now() - interval '8 days')",
    )
    .bind(export_id)
    .bind(&export_rel)
    .execute(pool)
    .await
    .unwrap();

    let executed = retention_purge(pool, &cfg, "api_key:test", false)
        .await
        .unwrap();
    assert_eq!(executed["executed"], true);
    assert!(
        !std::path::Path::new(&format!("{}/{}", cfg.export_dir, export_rel)).exists(),
        "expired export file must be removed from disk"
    );
    let (export_rows,): (i64,) =
        sqlx::query_as("SELECT count(*) FROM analytics.export_jobs WHERE export_id = $1")
            .bind(export_id)
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(export_rows, 0);
    let (gone,): (bool,) = sqlx::query_as("SELECT to_regclass('events.events_p20200101') IS NULL")
        .fetch_one(pool)
        .await
        .unwrap();
    assert!(gone, "expired partition must be dropped");
    let (dedupe_left,): (i64,) = sqlx::query_as("SELECT count(*) FROM events.ingest_dedupe")
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(dedupe_left, 0);
    main.teardown().await.expect("teardown test database");
}
