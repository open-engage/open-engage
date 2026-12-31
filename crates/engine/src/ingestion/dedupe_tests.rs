use super::*;
use crate::identity::IdentityKeys;
use crate::ingestion::content::{content_fingerprint, CONTENT_FINGERPRINT_VERSION};
use chrono::{Duration, Utc};
use serde_json::{json, Value};
use sqlx::PgPool;
use uuid::Uuid;

type BoxErr = std::result::Result<(), Box<dyn std::error::Error>>;

async fn fresh_db() -> std::result::Result<open_engage_testkit::TestDb, Box<dyn std::error::Error>>
{
    Ok(open_engage_testkit::TestDb::fresh().await?)
}

fn test_keys(pool: &PgPool) -> IdentityKeys {
    IdentityKeys {
        pii_hash_key: vec![3u8; 32],
        master_key: vec![7u8; 32],
        kdl: pool.clone(),
    }
}

async fn count(pool: &PgPool, sql: &str) -> std::result::Result<i64, Box<dyn std::error::Error>> {
    Ok(sqlx::query_scalar(sql).fetch_one(pool).await?)
}

async fn seed_profile(pool: &PgPool, user_id: &str, external_id: &str) -> BoxErr {
    sqlx::query("INSERT INTO identity.profiles (user_id, attributes) VALUES ($1, $2)")
        .bind(user_id)
        .bind(json!({"plan": "pro"}))
        .execute(pool)
        .await?;
    sqlx::query(
        "INSERT INTO identity.identifiers (identifier_type, value, user_id) \
         VALUES ('external_id', $1, $2)",
    )
    .bind(external_id)
    .bind(user_id)
    .execute(pool)
    .await?;
    Ok(())
}

fn track(user: &str, mid: &str, properties: Value) -> Value {
    json!({
        "type": "track",
        "userId": user,
        "event": "cart_item_added",
        "messageId": mid,
        "properties": properties,
    })
}

fn parse(raw: &Value) -> std::result::Result<ParsedCall, Box<dyn std::error::Error>> {
    parse_call_with_retention(raw, None, Utc::now(), RETENTION_DAYS)
        .map_err(|e| format!("parse failed: {}", e.message).into())
}

fn uuid_spellings(uuid: Uuid) -> [String; 4] {
    [
        uuid.to_string(),
        uuid.to_string().to_uppercase(),
        uuid.simple().to_string(),
        format!("{{{}}}", uuid.to_string().to_uppercase()),
    ]
}

#[test]
fn content_fingerprint_normalizes_uuid_spelling_time_and_ignores_pii() -> BoxErr {
    let now = Utc::now();
    let past = now - Duration::hours(1);
    let Some(plus_three) = chrono::FixedOffset::east_opt(3 * 3600) else {
        return Err("invalid fixed offset".into());
    };
    let same_instant_plus_three = past.with_timezone(&plus_three).to_rfc3339();
    let uuid = Uuid::now_v7();
    let first = parse(&json!({
        "type": "track",
        "userId": "u_fp_unit",
        "event": "cart_item_added",
        "messageId": uuid.to_string().to_uppercase(),
        "timestamp": past.to_rfc3339(),
        "properties": {"sku": "S", "email": "one@example.org", "nested": {"phone": "+1"}},
    }))?;
    let second = parse(&json!({
        "type": "track",
        "userId": "u_fp_unit",
        "event": "cart_item_added",
        "messageId": uuid.simple().to_string(),
        "timestamp": same_instant_plus_three,
        "properties": {"sku": "S", "email": "two@example.org", "nested": {"phone": "+2"}},
    }))?;
    assert_eq!(content_fingerprint(&first), content_fingerprint(&second));

    let changed = parse(&json!({
        "type": "track",
        "userId": "u_fp_unit",
        "event": "cart_item_added",
        "messageId": uuid.to_string(),
        "timestamp": past.to_rfc3339(),
        "properties": {"sku": "DIFFERENT", "email": "one@example.org"},
    }))?;
    assert_ne!(content_fingerprint(&first), content_fingerprint(&changed));
    assert_eq!(content_fingerprint(&first).0, CONTENT_FINGERPRINT_VERSION);
    assert_eq!(content_fingerprint(&first).1.len(), 32);

    // Unknown/transport fields (request id, attempt time) are not in the
    // canonical field set and cannot alter the digest.
    let with_metadata = parse(&json!({
        "type": "track",
        "userId": "u_fp_unit",
        "event": "cart_item_added",
        "messageId": uuid.to_string(),
        "timestamp": past.to_rfc3339(),
        "properties": {"sku": "S", "email": "one@example.org", "nested": {"phone": "+1"}},
        "request_id": "req-attempt-1",
        "received_at": "2030-01-01T00:00:00Z",
    }))?;
    assert_eq!(
        content_fingerprint(&first),
        content_fingerprint(&with_metadata)
    );
    Ok(())
}

#[tokio::test]
async fn default_24h_window_and_retained_evidence_after_expiry() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(&db.pool);
    let item = track("u_exp", "m-exp-1", json!({"sku": "A"}));
    let first = ingest_batch_versioned(&db.pool, &keys, std::slice::from_ref(&item), true).await?;
    assert_eq!(
        (first.accepted, first.duplicates, first.rejected),
        (1, 0, 0)
    );

    let (version, hash_len, window_secs): (i16, i32, i64) = sqlx::query_as(
        "SELECT content_version, octet_length(content_hash), \
                extract(epoch FROM expires_at - received_at)::bigint \
         FROM events.ingest_dedupe WHERE message_id = 'm-exp-1'",
    )
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(version, CONTENT_FINGERPRINT_VERSION);
    assert_eq!(hash_len, 32);
    assert_eq!(window_secs, 24 * 3600);

    // 23h59m elapsed: inside the guaranteed window.
    sqlx::query(
        "UPDATE events.ingest_dedupe \
         SET received_at = clock_timestamp() - interval '23 hours 59 minutes', \
             expires_at = clock_timestamp() + interval '1 minute' \
         WHERE message_id = 'm-exp-1'",
    )
    .execute(&db.pool)
    .await?;
    let inside = ingest_batch_versioned(&db.pool, &keys, std::slice::from_ref(&item), true).await?;
    assert_eq!(
        (inside.accepted, inside.duplicates, inside.rejected),
        (0, 1, 0)
    );

    // 24h01m elapsed and 25h elapsed: the ID is still retained evidence, so
    // replay remains a duplicate and the original expiry is never extended.
    sqlx::query(
        "UPDATE events.ingest_dedupe \
         SET received_at = clock_timestamp() - interval '24 hours 1 minute', \
             expires_at = clock_timestamp() - interval '1 minute' \
         WHERE message_id = 'm-exp-1'",
    )
    .execute(&db.pool)
    .await?;
    let expires_before: chrono::DateTime<Utc> = sqlx::query_scalar(
        "SELECT expires_at FROM events.ingest_dedupe WHERE message_id = 'm-exp-1'",
    )
    .fetch_one(&db.pool)
    .await?;
    let after_expiry =
        ingest_batch_versioned(&db.pool, &keys, std::slice::from_ref(&item), true).await?;
    assert_eq!(
        (
            after_expiry.accepted,
            after_expiry.duplicates,
            after_expiry.rejected
        ),
        (0, 1, 0)
    );
    let expires_after: chrono::DateTime<Utc> = sqlx::query_scalar(
        "SELECT expires_at FROM events.ingest_dedupe WHERE message_id = 'm-exp-1'",
    )
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(
        expires_after, expires_before,
        "retry must not extend expiry"
    );

    // Changed content after expiry is still an explicit conflict for v2.
    let changed = track("u_exp", "m-exp-1", json!({"sku": "DIFFERENT"}));
    let conflict = ingest_batch_versioned(&db.pool, &keys, &[changed], true).await?;
    assert_eq!(
        (conflict.accepted, conflict.duplicates, conflict.rejected),
        (0, 0, 1)
    );
    assert_eq!(conflict.results[0].status, "rejected");
    assert_eq!(conflict.results[0].code.as_deref(), Some("id_conflict"));

    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await?,
        1
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await?,
        1
    );
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn unattempted_25h_event_and_lost_ack_25h_are_distinct_cases() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(&db.pool);
    // Never-attempted event 25h old: local TTL/retention governs it and the
    // server accepts its first delivery.
    let old_timestamp = (Utc::now() - Duration::hours(25)).to_rfc3339();
    let unattempted = json!({
        "type": "track",
        "userId": "u_25h",
        "event": "cart_item_added",
        "messageId": "m-unattempted-25h",
        "timestamp": old_timestamp,
        "properties": {"sku": "A"},
    });
    let first =
        ingest_batch_versioned(&db.pool, &keys, std::slice::from_ref(&unattempted), true).await?;
    assert_eq!(
        (first.accepted, first.duplicates, first.rejected),
        (1, 0, 0)
    );

    // Attempted once, ACK lost, retried 25h later: still the same ID, still a
    // duplicate even though expires_at has passed and cleanup has not run.
    let attempted = track("u_25h", "m-lost-ack-25h", json!({"sku": "B"}));
    let accepted =
        ingest_batch_versioned(&db.pool, &keys, std::slice::from_ref(&attempted), true).await?;
    assert_eq!(accepted.accepted, 1);
    sqlx::query(
        "UPDATE events.ingest_dedupe \
         SET received_at = clock_timestamp() - interval '25 hours', \
             expires_at = clock_timestamp() - interval '1 hour' \
         WHERE message_id = 'm-lost-ack-25h'",
    )
    .execute(&db.pool)
    .await?;
    let retried =
        ingest_batch_versioned(&db.pool, &keys, std::slice::from_ref(&attempted), true).await?;
    assert_eq!(
        (retried.accepted, retried.duplicates, retried.rejected),
        (0, 1, 0)
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await?,
        2
    );
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn v2_reports_id_conflict_while_v1_and_legacy_rows_keep_duplicate_event() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(&db.pool);
    let original = track("u_conf", "m-conf-1", json!({"sku": "A"}));
    let changed = track("u_conf", "m-conf-1", json!({"sku": "B"}));

    let first = ingest_batch(&db.pool, &keys, std::slice::from_ref(&original)).await?;
    assert_eq!(first.accepted, 1);
    let v1_replay = ingest_batch(&db.pool, &keys, std::slice::from_ref(&changed)).await?;
    assert_eq!(
        (v1_replay.accepted, v1_replay.duplicates, v1_replay.rejected),
        (0, 1, 0)
    );
    assert_eq!(v1_replay.errors[0].code, "duplicate_event");

    let v2_replay =
        ingest_batch_versioned(&db.pool, &keys, std::slice::from_ref(&changed), true).await?;
    assert_eq!(
        (v2_replay.accepted, v2_replay.duplicates, v2_replay.rejected),
        (0, 0, 1)
    );
    assert_eq!(v2_replay.results[0].status, "rejected");
    assert_eq!(v2_replay.results[0].code.as_deref(), Some("id_conflict"));
    assert_eq!(v2_replay.errors[0].code, "id_conflict");
    assert_eq!(v2_replay.errors[0].index, 0);

    let v2_same =
        ingest_batch_versioned(&db.pool, &keys, std::slice::from_ref(&original), true).await?;
    assert_eq!(
        (v2_same.accepted, v2_same.duplicates, v2_same.rejected),
        (0, 1, 0)
    );
    assert_eq!(v2_same.results[0].code.as_deref(), Some("duplicate_event"));

    // Single API remains v1: changed content still reports duplicate_event.
    match ingest_single(&db.pool, &keys, CallType::Track, &changed).await {
        Err(IngestError::Duplicate { .. }) => {}
        other => return Err(format!("expected single duplicate, got {other:?}").into()),
    }

    // Pre-migration row without a fingerprint keeps original duplicate behavior.
    let legacy_mid = "legacy-conflict-id";
    sqlx::query("INSERT INTO events.ingest_dedupe (event_id, message_id) VALUES ($1, $2)")
        .bind(Uuid::now_v7())
        .bind(legacy_mid)
        .execute(&db.pool)
        .await?;
    let legacy = track("u_legacy", legacy_mid, json!({"sku": "Z"}));
    let legacy_out = ingest_batch_versioned(&db.pool, &keys, &[legacy], true).await?;
    assert_eq!(
        (
            legacy_out.accepted,
            legacy_out.duplicates,
            legacy_out.rejected
        ),
        (0, 1, 0)
    );
    assert_eq!(
        legacy_out.results[0].code.as_deref(),
        Some("duplicate_event")
    );

    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await?,
        1
    );
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn normalized_uuid_spellings_dedupe_and_conflict_on_changed_content() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(&db.pool);
    let uuid = Uuid::parse_str("019b0000-0000-7000-8000-0000000000ab")?;
    let spellings = uuid_spellings(uuid);

    let original = track("u_uuid", &spellings[1], json!({"sku": "A"}));
    let first = ingest_batch_versioned(&db.pool, &keys, &[original], true).await?;
    assert_eq!(first.accepted, 1);

    for spelling in [&spellings[0], &spellings[2], &spellings[3]] {
        let same = track("u_uuid", spelling, json!({"sku": "A"}));
        let replay = ingest_batch_versioned(&db.pool, &keys, &[same], true).await?;
        assert_eq!(
            (replay.accepted, replay.duplicates, replay.rejected),
            (0, 1, 0),
            "spelling {spelling} must dedupe as the same UUID"
        );
        assert_eq!(
            replay.results[0].message_id.as_deref(),
            Some(spelling.as_str())
        );
    }

    let changed = track("u_uuid", &spellings[2], json!({"sku": "B"}));
    let conflict = ingest_batch_versioned(&db.pool, &keys, &[changed], true).await?;
    assert_eq!(
        (conflict.accepted, conflict.duplicates, conflict.rejected),
        (0, 0, 1)
    );
    assert_eq!(conflict.results[0].code.as_deref(), Some("id_conflict"));
    assert_eq!(
        conflict.results[0].message_id.as_deref(),
        Some(spellings[2].as_str())
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await?,
        1
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await?,
        1
    );
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn fast_and_slow_paths_store_same_fingerprint_and_ignore_pii_values() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(&db.pool);
    seed_profile(&db.pool, "usr_fp_fast", "ext_fp_fast").await?;

    let fast_item = track(
        "ext_fp_fast",
        "fp-fast",
        json!({"sku": "S", "nested": {"a": 1}}),
    );
    let fast = ingest_batch_versioned(&db.pool, &keys, &[fast_item], true).await?;
    assert_eq!(fast.accepted, 1);

    // The PII key forces the full path, while the classified value is stripped
    // before fingerprinting so the non-PII canonical content is identical.
    let slow_item = track(
        "ext_fp_fast",
        "fp-slow",
        json!({"sku": "S", "nested": {"a": 1}, "email": "secret-fp@example.org"}),
    );
    let slow = ingest_batch_versioned(&db.pool, &keys, &[slow_item], true).await?;
    assert_eq!(slow.accepted, 1);

    let rows: Vec<(String, i16, Vec<u8>)> = sqlx::query_as(
        "SELECT message_id, content_version, content_hash \
         FROM events.ingest_dedupe \
         WHERE message_id IN ('fp-fast', 'fp-slow') ORDER BY message_id",
    )
    .fetch_all(&db.pool)
    .await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].1, CONTENT_FINGERPRINT_VERSION);
    assert_eq!(rows[1].1, CONTENT_FINGERPRINT_VERSION);
    assert_eq!(rows[0].2, rows[1].2);
    assert_eq!(rows[0].2.len(), 32);

    let pii_rows = count(
        &db.pool,
        "SELECT count(*) FROM events.ingest_dedupe \
         WHERE encode(content_hash, 'escape') LIKE '%secret-fp%'",
    )
    .await?;
    assert_eq!(pii_rows, 0);

    // Different PII value, same non-PII content: still a duplicate, never a
    // conflict and never a second effect.
    let pii_changed_id = track(
        "ext_fp_fast",
        "fp-fast",
        json!({"sku": "S", "nested": {"a": 1}, "email": "other-fp@example.org"}),
    );
    let replay = ingest_batch_versioned(&db.pool, &keys, &[pii_changed_id], true).await?;
    assert_eq!(
        (replay.accepted, replay.duplicates, replay.rejected),
        (0, 1, 0)
    );
    assert_eq!(replay.results[0].code.as_deref(), Some("duplicate_event"));

    for (mid, props) in [
        ("fp-fast", json!({"sku": "DIFFERENT"})),
        ("fp-slow", json!({"sku": "DIFFERENT"})),
    ] {
        let changed = track("ext_fp_fast", mid, props);
        let conflict = ingest_batch_versioned(&db.pool, &keys, &[changed], true).await?;
        assert_eq!(
            (conflict.accepted, conflict.duplicates, conflict.rejected),
            (0, 0, 1),
            "{mid} changed content must conflict"
        );
        assert_eq!(conflict.results[0].code.as_deref(), Some("id_conflict"));
    }
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await?,
        2
    );
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn concurrent_64_batches_with_uuid_spellings_accept_once() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(&db.pool);
    seed_profile(&db.pool, "usr_c64", "ext_c64").await?;
    let uuid = Uuid::parse_str("019b2222-0000-7000-8000-0000000000cd")?;
    let spellings = uuid_spellings(uuid);

    let mut handles = Vec::new();
    for i in 0..64usize {
        let pool = db.pool.clone();
        let keys = keys.clone();
        let item = track("ext_c64", &spellings[i % spellings.len()], json!({"n": 1}));
        handles.push(tokio::spawn(async move {
            ingest_batch_versioned(&pool, &keys, &[item], true)
                .await
                .map_err(|e| e.to_string())
        }));
    }
    let (mut accepted, mut duplicates, mut rejected) = (0usize, 0usize, 0usize);
    for handle in handles {
        let out = handle.await??;
        accepted += out.accepted;
        duplicates += out.duplicates;
        rejected += out.rejected;
    }
    assert_eq!((accepted, duplicates, rejected), (1, 63, 0));
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await?,
        1
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await?,
        1
    );
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn concurrent_64_changed_content_races_yield_one_effect_and_conflicts() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(&db.pool);
    seed_profile(&db.pool, "usr_c64_conf", "ext_c64_conf").await?;
    let uuid = Uuid::parse_str("019b3333-0000-7000-8000-0000000000ef")?;
    let spellings = uuid_spellings(uuid);

    let mut handles = Vec::new();
    for i in 0..64usize {
        let pool = db.pool.clone();
        let keys = keys.clone();
        let variant = if i % 2 == 0 { "a" } else { "b" };
        let item = track(
            "ext_c64_conf",
            &spellings[i % spellings.len()],
            json!({"variant": variant}),
        );
        handles.push(tokio::spawn(async move {
            ingest_batch_versioned(&pool, &keys, &[item], true)
                .await
                .map_err(|e| e.to_string())
        }));
    }
    let (mut accepted, mut duplicates, mut rejected, mut conflicts) =
        (0usize, 0usize, 0usize, 0usize);
    for handle in handles {
        let out = handle.await??;
        accepted += out.accepted;
        duplicates += out.duplicates;
        rejected += out.rejected;
        for result in &out.results {
            if result.status == "rejected" && result.code.as_deref() == Some("id_conflict") {
                conflicts += 1;
            }
        }
    }
    assert_eq!((accepted, duplicates, rejected), (1, 31, 32));
    assert_eq!(conflicts, 32);
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await?,
        1
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await?,
        1
    );
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn concurrent_64_single_and_batch_race_accept_once() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(&db.pool);
    let uuid = Uuid::parse_str("019b4444-0000-7000-8000-000000000010")?;
    let spellings = uuid_spellings(uuid);

    let mut handles = Vec::new();
    for i in 0..64usize {
        let pool = db.pool.clone();
        let keys = keys.clone();
        let item = track(
            "u_c64_mix",
            &spellings[i % spellings.len()],
            json!({"n": 7}),
        );
        handles.push(tokio::spawn(async move {
            if i % 2 == 0 {
                match ingest_single(&pool, &keys, CallType::Track, &item).await {
                    Ok(ack) => Ok::<usize, String>(usize::from(ack.accepted)),
                    Err(IngestError::Duplicate { .. }) => Ok(0),
                    Err(e) => Err(e.to_string()),
                }
            } else {
                let out = ingest_batch_versioned(&pool, &keys, &[item], true)
                    .await
                    .map_err(|e| e.to_string())?;
                Ok(out.accepted)
            }
        }));
    }
    let mut accepted = 0usize;
    for handle in handles {
        accepted += handle.await??;
    }
    assert_eq!(accepted, 1);
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await?,
        1
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await?,
        1
    );
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn rollback_discards_dedupe_reservation_and_retry_succeeds() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(&db.pool);
    for sql in [
        "CREATE SEQUENCE public.oe_dedupe_rollback_seq",
        "CREATE FUNCTION public.oe_dedupe_rollback_fail_once() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN \
           IF nextval('public.oe_dedupe_rollback_seq') = 1 THEN \
             RAISE EXCEPTION 'forced serialization failure' USING ERRCODE = '40001'; \
           END IF; \
           RETURN NEW; \
         END \
         $$",
        "CREATE TRIGGER oe_dedupe_rollback_fail_once BEFORE INSERT ON events.events \
         FOR EACH ROW EXECUTE FUNCTION public.oe_dedupe_rollback_fail_once()",
    ] {
        sqlx::query(sql).execute(&db.pool).await?;
    }

    let items = vec![
        json!({"type":"track","userId":"u_rb","anonymousId":"anon_rb","event":"cart_item_added","messageId":"rb-1","properties":{"sku":"S1"}}),
        json!({"type":"track","userId":"u_rb","anonymousId":"anon_rb","event":"cart_item_added","messageId":"rb-2","properties":{"sku":"S2"}}),
    ];
    let failed = ingest_batch_versioned(&db.pool, &keys, &items, true).await;
    assert!(failed.is_err(), "forced first failure must abort the chunk");
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await?,
        0
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await?,
        0
    );

    let retried = ingest_batch_versioned(&db.pool, &keys, &items, true).await?;
    assert_eq!(
        (retried.accepted, retried.duplicates, retried.rejected),
        (2, 0, 0)
    );
    let replay = ingest_batch_versioned(&db.pool, &keys, &items, true).await?;
    assert_eq!(
        (replay.accepted, replay.duplicates, replay.rejected),
        (0, 2, 0)
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await?,
        2
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await?,
        2
    );
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn purged_dedupe_evidence_allows_new_effect_after_cleanup() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(&db.pool);
    let item = track("u_purge", "m-purge-1", json!({"sku": "A"}));
    let first = ingest_batch_versioned(&db.pool, &keys, std::slice::from_ref(&item), true).await?;
    assert_eq!(first.accepted, 1);

    sqlx::query(
        "UPDATE events.ingest_dedupe \
         SET expires_at = clock_timestamp() - interval '1 minute' \
         WHERE message_id = 'm-purge-1'",
    )
    .execute(&db.pool)
    .await?;
    let mut conn = db.pool.acquire().await?;
    open_engage_storage::security::retention_delete_all(&mut conn).await?;
    drop(conn);
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await?,
        0
    );

    // Documented limitation: once real retention cleanup physically removes
    // the dedupe row, the same ID has no evidence and can create a new effect.
    let after_purge =
        ingest_batch_versioned(&db.pool, &keys, std::slice::from_ref(&item), true).await?;
    assert_eq!(
        (
            after_purge.accepted,
            after_purge.duplicates,
            after_purge.rejected
        ),
        (1, 0, 0)
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await?,
        2
    );
    db.teardown().await?;
    Ok(())
}
