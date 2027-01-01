use super::types::is_retryable_message;

use super::*;

#[path = "schema_quarantine_tests.rs"]
mod schema_quarantine_tests;

#[path = "fast_track_tests.rs"]
mod fast_track_tests;

#[path = "dedupe_tests.rs"]
mod dedupe_tests;

#[path = "unified_tests.rs"]
mod unified_tests;

#[path = "receipt_tests.rs"]
mod receipt_tests;
use crate::identity as idmod;
use crate::identity::IdentityKeys;
use chrono::{Duration, Utc};
use serde_json::Value;
use sqlx::PgPool;

#[test]
fn classified_keys_do_not_bypass_scrubbing_in_deep_import_values() {
    let mut value = serde_json::json!({"email":"secret","keep":1});
    for _ in 0..70 {
        value = serde_json::Value::Array(vec![value]);
    }
    for scrubbed in [
        strip_classified_value(&value),
        redact_classified_value(&value),
    ] {
        let text = scrubbed.to_string();
        assert!(!text.contains("secret"));
        assert!(text.contains("keep"));
    }
}

fn test_keys(kdl: PgPool) -> IdentityKeys {
    IdentityKeys {
        pii_hash_key: vec![3u8; 32],
        master_key: vec![7u8; 32],
        kdl,
    }
}

#[test]
fn retryable_classification_matches_transient_conflicts() {
    assert!(is_retryable_message("deadlock detected"));
    assert!(is_retryable_message(
        "could not serialize access due to concurrent update"
    ));
    assert!(is_retryable_message(
        "canceling statement due to lock timeout"
    ));
    assert!(!is_retryable_message("connection refused"));
    let retryable = IngestError::Internal {
        message: "deadlock detected".into(),
        retryable: true,
    };
    assert!(retryable.is_retryable());
    let fatal = IngestError::Internal {
        message: "boom".into(),
        retryable: false,
    };
    assert!(!fatal.is_retryable());
    assert!(!IngestError::Validation(RecordError::invalid("event", "bad")).is_retryable());
}

#[test]
fn classified_walker_strips_and_redacts_at_any_depth() {
    let value = serde_json::json!({
        "sku": "SKU-1",
        "buyer": {"email": "a@b.org", "tier": "gold", "contacts": [{"phone": "+90555", "kind": "mobile"}, {"kind": "work"}]},
        "Email": "case@x.org",
        "PHONE_NUMBER": "+1",
        "tags": ["new", {"ip_address": "1.2.3.4", "label": "vip"}],
        "count": 3,
    });
    assert_eq!(
        strip_classified_value(&value),
        serde_json::json!({
            "sku": "SKU-1",
            "buyer": {"tier": "gold", "contacts": [{"kind": "mobile"}, {"kind": "work"}]},
            "tags": ["new", {"label": "vip"}],
            "count": 3,
        })
    );
    assert_eq!(
        redact_classified_value(&value),
        serde_json::json!({
            "sku": "SKU-1",
            "buyer": {"email": "[redacted]", "tier": "gold", "contacts": [{"phone": "[redacted]", "kind": "mobile"}, {"kind": "work"}]},
            "Email": "[redacted]",
            "PHONE_NUMBER": "[redacted]",
            "tags": ["new", {"ip_address": "[redacted]", "label": "vip"}],
            "count": 3,
        })
    );
    // Scalars pass through untouched.
    assert_eq!(
        strip_classified_value(&Value::String("x@y.org".into())),
        Value::String("x@y.org".into())
    );
}

#[test]
fn retention_window_is_configurable_and_bounded() {
    let now = Utc::now();
    let ten_days_ago = (now - Duration::days(10)).to_rfc3339();
    let raw = serde_json::json!({
        "userId": "u1", "event": "x_y", "timestamp": ten_days_ago
    });
    // 7-day window rejects; 30-day window accepts.
    let rejected = parse_call_with_retention(&raw, Some(CallType::Track), now, 7).err();
    assert_eq!(
        rejected.map(|e| e.code),
        Some("event_out_of_retention".to_string())
    );
    assert!(
        parse_call_with_retention(&raw, Some(CallType::Track), now, 30).is_ok(),
        "10-day-old event is within a 30-day window"
    );
    // Future skew stays at 300s regardless of retention.
    let too_far = (now + Duration::seconds(FUTURE_SKEW_SECONDS + 61)).to_rfc3339();
    let raw_future = serde_json::json!({
        "userId": "u1", "event": "x_y", "timestamp": too_far
    });
    let rejected = parse_call_with_retention(&raw_future, Some(CallType::Track), now, 30).err();
    assert_eq!(
        rejected.map(|e| e.code),
        Some("invalid_timestamp".to_string())
    );
}

type BoxErr = std::result::Result<(), Box<dyn std::error::Error>>;

async fn fresh_db() -> std::result::Result<open_engage_testkit::TestDb, Box<dyn std::error::Error>>
{
    Ok(open_engage_testkit::TestDb::fresh().await?)
}

async fn count(pool: &PgPool, sql: &str) -> i64 {
    let row: (i64,) = sqlx::query_as(sql).fetch_one(pool).await.unwrap_or((0,));
    row.0
}

fn track(user: &str, mid: &str) -> Value {
    serde_json::json!({
        "userId": user,
        "event": "cart_item_added",
        "messageId": mid,
        "properties": {"sku": "SKU-1"}
    })
}

fn code_of(r: &std::result::Result<ParsedCall, RecordError>) -> String {
    match r {
        Err(e) => e.code.clone(),
        Ok(_) => "ok".to_string(),
    }
}

#[test]
fn parse_rejects_missing_identity_and_bad_timestamps() {
    let now = Utc::now();
    let missing = parse_call(
        &serde_json::json!({"event": "x_y", "messageId": "m1"}),
        Some(CallType::Track),
        now,
    );
    assert_eq!(code_of(&missing), "missing_identity");
    let numeric = parse_call(
        &serde_json::json!({"userId": "u1", "event": "x_y", "timestamp": 123}),
        Some(CallType::Track),
        now,
    );
    assert_eq!(code_of(&numeric), "invalid_payload");
    let garbage = parse_call(
        &serde_json::json!({"userId": "u1", "event": "x_y", "timestamp": "yesterday"}),
        Some(CallType::Track),
        now,
    );
    assert_eq!(code_of(&garbage), "invalid_timestamp");
    let future = (now + Duration::seconds(3600)).to_rfc3339();
    let too_new = parse_call(
        &serde_json::json!({"userId": "u1", "event": "x_y", "timestamp": future}),
        Some(CallType::Track),
        now,
    );
    assert_eq!(code_of(&too_new), "invalid_timestamp");
}

#[tokio::test]
async fn duplicate_message_id_three_times_yields_one_event() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(db.pool.clone());
    let first = ingest_single(&db.pool, &keys, CallType::Track, &track("u_dup", "m-dup-1")).await?;
    assert_eq!(first.status, 200);
    assert!(first.accepted);
    let second = ingest_single(&db.pool, &keys, CallType::Track, &track("u_dup", "m-dup-1")).await;
    match second {
        Err(IngestError::Duplicate { .. }) => {}
        other => return Err(format!("expected duplicate, got {other:?}").into()),
    }
    let different = serde_json::json!({
        "userId": "u_dup", "event": "order_completed", "messageId": "m-dup-1",
        "properties": {"sku": "OTHER"}
    });
    let third = ingest_single(&db.pool, &keys, CallType::Track, &different).await;
    match third {
        Err(IngestError::Duplicate { .. }) => {}
        other => return Err(format!("expected duplicate, got {other:?}").into()),
    }
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await,
        1
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await,
        1
    );
    assert_eq!(
        count(
            &db.pool,
            "SELECT count(*) FROM segments.segment_dirty_users"
        )
        .await,
        1
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM journeys.journey_signals").await,
        1
    );
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn concurrent_identify_and_track_one_profile() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(db.pool.clone());
    let mut futures = Vec::new();
    for i in 0..16 {
        let pool = db.pool.clone();
        let keys = keys.clone();
        let mid = format!("m-conc-{i}");
        futures.push(async move {
            if i % 2 == 0 {
                let p = serde_json::json!({
                    "userId": "u_conc", "anonymousId": "anon_conc",
                    "messageId": mid, "traits": {"country": "TR"}
                });
                ingest_single(&pool, &keys, CallType::Identify, &p).await
            } else {
                let p = serde_json::json!({
                    "userId": "u_conc", "anonymousId": "anon_conc",
                    "event": "cart_item_added", "messageId": mid,
                    "properties": {"sku": "S"}
                });
                ingest_single(&pool, &keys, CallType::Track, &p).await
            }
        });
    }
    let results = futures_util::future::join_all(futures).await;
    for r in &results {
        match r {
            Ok(ack) => assert!(ack.accepted),
            Err(e) => return Err(format!("concurrent ingest failed: {e:?}").into()),
        }
    }
    let profiles = count(
            &db.pool,
            "SELECT count(*) FROM identity.identifiers i \
             JOIN identity.profiles p ON p.user_id = i.user_id \
             WHERE i.identifier_type = 'external_id' AND i.value = 'u_conc' AND p.status = 'active'",
        )
        .await;
    assert_eq!(profiles, 1);
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await,
        8
    );
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn shared_email_claim_quarantines_without_merge() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(db.pool.clone());
    let a = serde_json::json!({
        "userId": "u_a", "messageId": "m-a1",
        "traits": {"email": "shared@example.org"}
    });
    let ack_a = ingest_single(&db.pool, &keys, CallType::Identify, &a).await?;
    assert!(!ack_a.quarantined);
    // B already exists as its own known profile before claiming A's email.
    let b_seed = serde_json::json!({"userId": "u_b", "messageId": "m-b0"});
    let ack_b_seed = ingest_single(&db.pool, &keys, CallType::Identify, &b_seed).await?;
    assert_ne!(ack_a.user_id, ack_b_seed.user_id);
    let b = serde_json::json!({
        "userId": "u_b", "messageId": "m-b1",
        "traits": {"email": "shared@example.org"}
    });
    let ack_b = ingest_single(&db.pool, &keys, CallType::Identify, &b).await?;
    assert!(ack_b.quarantined);
    assert_ne!(ack_a.user_id, ack_b.user_id);
    assert_eq!(
            count(&db.pool, "SELECT count(*) FROM identity.merge_log WHERE action = 'quarantine' AND status = 'open'").await,
            1
        );
    assert_eq!(
        count(
            &db.pool,
            "SELECT count(*) FROM identity.identifiers WHERE identifier_type = 'email'"
        )
        .await,
        1
    );
    assert_eq!(
        count(
            &db.pool,
            "SELECT count(*) FROM identity.merge_log WHERE action = 'merge'"
        )
        .await,
        0
    );
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn merge_dry_run_writes_nothing_then_unmerge_restores() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(db.pool.clone());
    let a1 = ingest_single(&db.pool, &keys, CallType::Track, &track("u_target", "m-t1")).await?;
    ingest_single(&db.pool, &keys, CallType::Track, &track("u_target", "m-t2")).await?;
    let b1 = ingest_single(&db.pool, &keys, CallType::Track, &track("u_source", "m-s1")).await?;

    let dry = idmod::merge_api(
        &db.pool,
        &b1.user_id,
        &a1.user_id,
        true,
        Some("api_key:test"),
        None,
    )
    .await?;
    assert!(dry.dry_run);
    assert!(dry.merge_id.is_none());
    assert_eq!(dry.moved.events, 1);
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM identity.merge_log").await,
        0
    );
    assert_eq!(
        count(
            &db.pool,
            "SELECT count(*) FROM identity.profiles WHERE status = 'merged'"
        )
        .await,
        0
    );

    let real = idmod::merge_api(
        &db.pool,
        &b1.user_id,
        &a1.user_id,
        false,
        Some("api_key:test"),
        None,
    )
    .await?;
    let merge_id = match real.merge_id {
        Some(id) => id,
        None => return Err("real merge must return merge_id".into()),
    };
    assert_eq!(
        count(
            &db.pool,
            &format!(
                "SELECT count(*) FROM identity.profiles WHERE user_id = '{}' AND status = 'merged'",
                b1.user_id
            )
        )
        .await,
        1
    );
    // Source event rows keep their original user_id (merge-group reads).
    assert_eq!(
        count(
            &db.pool,
            &format!(
                "SELECT count(*) FROM events.events WHERE user_id = '{}'",
                b1.user_id
            )
        )
        .await,
        1
    );

    let unmerged = idmod::unmerge_api(&db.pool, merge_id, Some("api_key:test"), None).await?;
    assert_eq!(unmerged.source_user_id, b1.user_id);
    assert_eq!(
        count(
            &db.pool,
            &format!(
                "SELECT count(*) FROM identity.profiles WHERE user_id = '{}' AND status = 'active'",
                b1.user_id
            )
        )
        .await,
        1
    );
    assert_eq!(
            count(&db.pool, &format!("SELECT count(*) FROM identity.identifiers WHERE user_id = '{}' AND identifier_type = 'external_id' AND value = 'u_source'", b1.user_id)).await,
            1
        );
    // Double unmerge conflicts.
    let again = idmod::unmerge_api(&db.pool, merge_id, Some("api_key:test"), None).await;
    match again {
        Err(idmod::IdentityError::MergeConflict(_)) => {}
        other => return Err(format!("expected merge_conflict, got {other:?}").into()),
    }
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn erased_identifier_reingests_as_new_profile_suppression_kept() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(db.pool.clone());
    let first = serde_json::json!({
        "userId": "u_erased", "messageId": "m-e1",
        "traits": {"email": "gone@example.org"}
    });
    let ack1 = ingest_single(&db.pool, &keys, CallType::Identify, &first).await?;
    // Simulate the erasure saga's surviving state: hash-only suppression,
    // identity rows gone.
    let hash = idmod::pii_hash_bytes(&keys, "email", "gone@example.org");
    sqlx::query(
        "INSERT INTO delivery.suppressions (channel, recipient_hash, reason, source) \
             VALUES ('email', $1, 'erasure', 'erasure')",
    )
    .bind(&hash)
    .execute(&db.pool)
    .await?;
    sqlx::query("DELETE FROM identity.identifiers WHERE user_id = $1")
        .bind(&ack1.user_id)
        .execute(&db.pool)
        .await?;
    sqlx::query("DELETE FROM identity.pii_vault WHERE user_id = $1")
        .bind(&ack1.user_id)
        .execute(&db.pool)
        .await?;
    sqlx::query("DELETE FROM identity.profiles WHERE user_id = $1")
        .bind(&ack1.user_id)
        .execute(&db.pool)
        .await?;

    let second = serde_json::json!({
        "userId": "u_erased", "messageId": "m-e2",
        "traits": {"email": "gone@example.org"}
    });
    let ack2 = ingest_single(&db.pool, &keys, CallType::Identify, &second).await?;
    assert_ne!(ack1.user_id, ack2.user_id);
    assert_eq!(
        count(
            &db.pool,
            "SELECT count(*) FROM delivery.suppressions WHERE reason = 'erasure'"
        )
        .await,
        1
    );
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn batch_partial_errors_shape() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(db.pool.clone());
    let items = vec![
        serde_json::json!({"type": "identify", "userId": "u_batch", "messageId": "b-1", "traits": {"country": "TR"}}),
        serde_json::json!({"type": "track", "userId": "u_batch", "event": "cart_item_added", "messageId": "b-2", "properties": {"sku": "S"}}),
        serde_json::json!({"type": "track", "event": "cart_item_added", "messageId": "b-3"}),
        serde_json::json!({"type": "track", "userId": "u_batch", "event": "cart_item_added", "messageId": "b-2", "properties": {"sku": "S2"}}),
    ];
    let out = ingest_batch(&db.pool, &keys, &items).await?;
    assert_eq!(out.received, 4);
    assert_eq!(out.accepted, 2);
    assert_eq!(out.duplicates, 1);
    assert_eq!(out.rejected, 1);
    assert_eq!(out.received, out.accepted + out.duplicates + out.rejected);
    assert_eq!(out.errors.len(), 2);
    assert_eq!(out.errors[0].index, 2);
    assert_eq!(out.errors[0].code, "missing_identity");
    assert_eq!(out.errors[1].index, 3);
    assert_eq!(out.errors[1].code, "duplicate_event");
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await,
        1
    );
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn quota_tiny_limit_returns_429() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(db.pool.clone());
    sqlx::query(
        "INSERT INTO app.limits (limit_key, limit_value) VALUES ('ingest.events_per_minute', 1) \
             ON CONFLICT (limit_key) DO UPDATE SET limit_value = 1",
    )
    .execute(&db.pool)
    .await?;
    ingest_single(&db.pool, &keys, CallType::Track, &track("u_q", "m-q1")).await?;
    let second = ingest_single(&db.pool, &keys, CallType::Track, &track("u_q", "m-q2")).await;
    match second {
        Err(IngestError::RateLimited { code, rate, .. }) => {
            assert_eq!(code, "quota_exceeded");
            assert_eq!(rate.limit, 1);
            assert_eq!(rate.remaining, 0);
            assert!(rate.retry_after >= 1);
        }
        other => return Err(format!("expected rate limited, got {other:?}").into()),
    }
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await,
        1
    );
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn versioned_console_limit_update_throttles_live_admission() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(db.pool.clone());
    let outcome = open_engage_storage::security::set_limit_versioned(
        &db.pool,
        "ingest.events_per_second",
        1,
        0,
        "user:owner",
    )
    .await?;
    assert!(matches!(
        outcome,
        open_engage_storage::security::LimitWriteOutcome::Updated(ref row)
            if row.limit_value == 1 && row.version == 1
    ));
    ingest_single(
        &db.pool,
        &keys,
        CallType::Track,
        &track("u_live", "m-live-1"),
    )
    .await?;
    let second = ingest_single(
        &db.pool,
        &keys,
        CallType::Track,
        &track("u_live", "m-live-2"),
    )
    .await;
    match second {
        Err(IngestError::RateLimited { rate, .. }) => assert_eq!(rate.limit, 1),
        other => return Err(format!("expected rate limited, got {other:?}").into()),
    }
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn strict_schema_violation_quarantines() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(db.pool.clone());
    sqlx::query(
        "INSERT INTO events.event_schemas (event_type, version, json_schema, mode, status) \
             VALUES ('order_completed', 1, $1, 'strict', 'active')",
    )
    .bind(serde_json::json!({
        "type": "object",
        "required": ["order_id"],
        "properties": {"order_id": {"type": "string"}}
    }))
    .execute(&db.pool)
    .await?;
    let valid = serde_json::json!({
        "userId": "u_schema", "event": "order_completed", "messageId": "s-1",
        "properties": {"order_id": "o_1"}
    });
    let ok = ingest_single(&db.pool, &keys, CallType::Track, &valid).await?;
    assert_eq!(ok.status, 200);
    let invalid = serde_json::json!({
        "userId": "u_schema", "event": "order_completed", "messageId": "s-2",
        "properties": {"order_id": 42, "email": "x@y.org"}
    });
    let bad = ingest_single(&db.pool, &keys, CallType::Track, &invalid).await?;
    assert_eq!(bad.status, 202);
    assert!(!bad.accepted);
    assert!(bad.quarantined);
    assert_eq!(bad.errors[0].0, "properties.order_id");
    assert_eq!(
        count(
            &db.pool,
            "SELECT count(*) FROM events.events WHERE type = 'order_completed'"
        )
        .await,
        1
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.event_quarantine").await,
        1
    );
    let leaked = count(
            &db.pool,
            "SELECT count(*) FROM events.event_quarantine WHERE payload_redacted::text LIKE '%x@y.org%'",
        )
        .await;
    assert_eq!(leaked, 0);
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn nested_classified_pii_never_persisted() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(db.pool.clone());
    let tracked = serde_json::json!({
        "userId": "u_nested", "event": "order_completed", "messageId": "n-1",
        "properties": {
            "sku": "SKU-9",
            "buyer": {"email": "nested-spy@example.org", "name": "Nested Name", "tier": "gold"},
            "contacts": [{"phone": "+90 999 888 77 66", "kind": "mobile"}],
            "note": {"ip": "203.0.113.7", "text": "keep-me"}
        },
        "context": {"device": {"ip_address": "198.51.100.9", "type": "web"}}
    });
    let ack = ingest_single(&db.pool, &keys, CallType::Track, &tracked).await?;
    assert_eq!(ack.status, 200);
    let leaked_event = count(
        &db.pool,
        "SELECT count(*) FROM events.events WHERE properties::text LIKE '%nested-spy%' \
         OR properties::text LIKE '%Nested Name%' OR properties::text LIKE '%999 888%' \
         OR properties::text LIKE '%203.0.113.7%' OR properties::text LIKE '%198.51.100.9%'",
    )
    .await;
    assert_eq!(
        leaked_event, 0,
        "classified values leaked into events.events"
    );
    let leaked_signal = count(
        &db.pool,
        "SELECT count(*) FROM journeys.journey_signals WHERE payload::text LIKE '%nested-spy%' \
         OR payload::text LIKE '%Nested Name%' OR payload::text LIKE '%999 888%' \
         OR payload::text LIKE '%203.0.113.7%' OR payload::text LIKE '%198.51.100.9%'",
    )
    .await;
    assert_eq!(
        leaked_signal, 0,
        "classified values leaked into journey signal payload"
    );
    // Non-classified nested fields survive; context ip never reaches the event.
    let kept = count(
        &db.pool,
        "SELECT count(*) FROM events.events WHERE properties::text LIKE '%gold%' \
         AND properties::text LIKE '%mobile%' AND properties::text LIKE '%keep-me%' \
         AND properties::text LIKE '%SKU-9%'",
    )
    .await;
    assert_eq!(kept, 1);
    // Nested classified values are dropped, not promoted: no vault row for the
    // track (no top-level classified keys, and nested email must not vault).
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM identity.pii_vault").await,
        0
    );

    // Identify traits: nested classified keys stripped from profile attributes,
    // while top-level trait routing (vault/identifier) is unchanged.
    let identified = serde_json::json!({
        "userId": "u_nested", "messageId": "n-2",
        "traits": {
            "country": "TR",
            "profile": {"email": "trait-spy@example.org", "first_name": "Trait", "plan": "pro"}
        }
    });
    let ack2 = ingest_single(&db.pool, &keys, CallType::Identify, &identified).await?;
    let view = idmod::get_profile_view(&db.pool, &keys, &ack2.user_id, false, None).await?;
    let attrs_text = view.attributes.to_string();
    assert!(
        !attrs_text.contains("trait-spy"),
        "nested trait email persisted: {attrs_text}"
    );
    assert!(
        attrs_text.contains("\"plan\":\"pro\""),
        "non-classified trait lost: {attrs_text}"
    );
    assert!(attrs_text.contains("\"country\":\"TR\""));
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn quarantine_redacts_nested_classified_values() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(db.pool.clone());
    sqlx::query(
        "INSERT INTO events.event_schemas (event_type, version, json_schema, mode, status) \
             VALUES ('order_completed', 1, $1, 'strict', 'active')",
    )
    .bind(serde_json::json!({
        "type": "object",
        "required": ["order_id"],
        "properties": {"order_id": {"type": "string"}}
    }))
    .execute(&db.pool)
    .await?;
    let invalid = serde_json::json!({
        "userId": "u_q", "event": "order_completed", "messageId": "q-1",
        "properties": {
            "order_id": 42,
            "buyer": {"email": "quarantine-spy@example.org", "tier": "gold"},
            "contacts": [{"phone": "+90 111 222 33 44"}]
        }
    });
    let bad = ingest_single(&db.pool, &keys, CallType::Track, &invalid).await?;
    assert_eq!(bad.status, 202);
    let leaked = count(
        &db.pool,
        "SELECT count(*) FROM events.event_quarantine WHERE payload_redacted::text LIKE '%quarantine-spy%' \
         OR payload_redacted::text LIKE '%111 222%'",
    )
    .await;
    assert_eq!(leaked, 0);
    let redacted = count(
        &db.pool,
        "SELECT count(*) FROM events.event_quarantine WHERE payload_redacted::text LIKE '%[redacted]%' \
         AND payload_redacted::text LIKE '%gold%' AND payload_redacted::text LIKE '%42%'",
    )
    .await;
    assert_eq!(redacted, 1);
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn blocked_identifier_and_vault_plaintext_guards() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(db.pool.clone());
    let blocked = serde_json::json!({
        "userId": "unknown", "messageId": "blk-1", "traits": {"country": "TR"}
    });
    let r = ingest_single(&db.pool, &keys, CallType::Identify, &blocked).await;
    match r {
        Err(IngestError::Validation(e)) => assert_eq!(e.code, "identifier_blocked"),
        other => return Err(format!("expected identifier_blocked, got {other:?}").into()),
    }
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM identity.profiles").await,
        0
    );

    let good = serde_json::json!({
        "userId": "u_vault", "messageId": "v-1",
        "traits": {"email": "Jane.Doe@Example.ORG", "phone": "+90 555 111 22 33", "country": "TR"}
    });
    let ack = ingest_single(&db.pool, &keys, CallType::Identify, &good).await?;
    assert_eq!(
        count(
            &db.pool,
            "SELECT count(*) FROM identity.identifiers WHERE value LIKE '%jane.doe%'"
        )
        .await,
        0
    );
    assert_eq!(
            count(&db.pool, "SELECT count(*) FROM identity.pii_vault WHERE octet_length(nonce) = 12 AND octet_length(auth_tag) = 16 AND wrapped_dek IS NOT NULL AND ciphertext IS NOT NULL").await,
            1
        );
    let masked = idmod::get_profile_view(&db.pool, &keys, &ack.user_id, false, None).await?;
    assert!(!masked.pii_unmasked);
    let email_view = masked.identifiers.iter().find(|i| i.type_ == "email");
    match email_view {
        Some(v) => assert_eq!(v.value, "j***@example.org"),
        None => return Err("email identifier missing".into()),
    }
    let unmasked =
        idmod::get_profile_view(&db.pool, &keys, &ack.user_id, true, Some("api_key:test")).await?;
    let email_view = unmasked.identifiers.iter().find(|i| i.type_ == "email");
    match email_view {
        Some(v) => assert_eq!(v.value, "jane.doe@example.org"),
        None => return Err("email identifier missing".into()),
    }
    let audit = count(
        &db.pool,
        "SELECT count(*) FROM app.audit_log WHERE event_type = 'profile.pii.read_unmasked'",
    )
    .await;
    assert_eq!(audit, 1);
    // PII never lands in attributes.
    assert_eq!(
        count(
            &db.pool,
            "SELECT count(*) FROM identity.profiles WHERE attributes::text LIKE '%jane.doe%'"
        )
        .await,
        0
    );
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn anonymous_to_known_association_keeps_profile() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(db.pool.clone());
    let anon_track = serde_json::json!({
        "anonymousId": "anon_link_1", "event": "page_view", "messageId": "a-1",
        "properties": {"path": "/"}
    });
    // page_view is not snake-invalid; any track event name works.
    let first = ingest_single(&db.pool, &keys, CallType::Track, &anon_track).await?;
    let identify = serde_json::json!({
        "anonymousId": "anon_link_1", "userId": "u_linked", "messageId": "a-2",
        "traits": {"plan": "pro"}
    });
    let second = ingest_single(&db.pool, &keys, CallType::Identify, &identify).await?;
    assert_eq!(first.user_id, second.user_id);
    assert_eq!(
        count(
            &db.pool,
            "SELECT count(*) FROM identity.profiles WHERE status = 'active'"
        )
        .await,
        1
    );
    db.teardown().await?;
    Ok(())
}
