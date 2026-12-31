use super::*;
use serde_json::Value;

async fn strict_order_schema(db: &open_engage_testkit::TestDb) -> BoxErr {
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
    Ok(())
}

async fn assert_no_accepted_side_effects(pool: &PgPool) {
    for table in [
        "identity.profiles",
        "identity.identifiers",
        "identity.merge_log",
        "identity.pii_vault",
        "segments.segment_dirty_users",
        "events.events",
        "events.ingest_dedupe",
        "journeys.journey_signals",
    ] {
        assert_eq!(
            count(pool, &format!("SELECT count(*) FROM {table}")).await,
            0,
            "unexpected side effect in {table}"
        );
    }
}

fn invalid_order() -> Value {
    serde_json::json!({
        "type": "track", "userId": "u_schema_iso", "event": "order_completed", "messageId": "iso-1",
        "properties": {
            "order_id": 42,
            "buyer": {"email": "quarantine-spy@example.org", "tier": "gold"}
        }
    })
}

fn valid_order() -> Value {
    serde_json::json!({
        "type": "track", "userId": "u_schema_iso", "event": "order_completed", "messageId": "iso-1",
        "properties": {"order_id": "o_1"}
    })
}

async fn assert_redacted_quarantine(pool: &PgPool) {
    let leaked = count(
        pool,
        "SELECT count(*) FROM events.event_quarantine WHERE payload_redacted::text LIKE '%quarantine-spy%'",
    )
    .await;
    assert_eq!(leaked, 0);
    let redacted = count(
        pool,
        "SELECT count(*) FROM events.event_quarantine WHERE payload_redacted::text LIKE '%[redacted]%' \
         AND payload_redacted::text LIKE '%gold%' AND payload_redacted::text LIKE '%42%'",
    )
    .await;
    assert_eq!(redacted, 1);
}

#[tokio::test]
async fn single_schema_rejection_writes_only_quarantine_then_recovers() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(db.pool.clone());
    strict_order_schema(&db).await?;

    let bad = ingest_single(&db.pool, &keys, CallType::Track, &invalid_order()).await?;
    assert_eq!(bad.status, 202);
    assert!(!bad.accepted);
    assert!(bad.quarantined);
    assert_eq!(bad.user_id, "");
    assert!(!bad.errors.is_empty());
    assert_no_accepted_side_effects(&db.pool).await;
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.event_quarantine").await,
        1
    );
    assert_redacted_quarantine(&db.pool).await;

    let ok = ingest_single(&db.pool, &keys, CallType::Track, &valid_order()).await?;
    assert_eq!(ok.status, 200);
    assert!(ok.accepted);
    assert_ne!(ok.user_id, "");
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await,
        1
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await,
        1
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.event_quarantine").await,
        1
    );

    for payload in [valid_order(), invalid_order()] {
        match ingest_single(&db.pool, &keys, CallType::Track, &payload).await {
            Err(IngestError::Duplicate { .. }) => {}
            other => return Err(format!("expected duplicate, got {other:?}").into()),
        }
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
        count(&db.pool, "SELECT count(*) FROM events.event_quarantine").await,
        1
    );
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn batch_schema_rejection_writes_only_quarantine_then_recovers() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(db.pool.clone());
    strict_order_schema(&db).await?;

    let invalid = invalid_order();
    let first = ingest_batch(&db.pool, &keys, std::slice::from_ref(&invalid)).await?;
    assert_eq!(
        (
            first.received,
            first.accepted,
            first.duplicates,
            first.rejected
        ),
        (1, 0, 0, 1)
    );
    assert_eq!(first.errors.len(), 1);
    assert_eq!(first.errors[0].code, "schema_violation");
    assert_no_accepted_side_effects(&db.pool).await;
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.event_quarantine").await,
        1
    );
    assert_redacted_quarantine(&db.pool).await;

    let second = ingest_batch(&db.pool, &keys, &[valid_order(), valid_order()]).await?;
    assert_eq!(
        (
            second.received,
            second.accepted,
            second.duplicates,
            second.rejected
        ),
        (2, 1, 1, 0)
    );
    assert_eq!(second.errors.len(), 1);
    assert_eq!(second.errors[0].index, 1);
    assert_eq!(second.errors[0].code, "duplicate_event");
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await,
        1
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await,
        1
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.event_quarantine").await,
        1
    );

    let third = ingest_batch(&db.pool, &keys, &[invalid]).await?;
    assert_eq!(
        (
            third.received,
            third.accepted,
            third.duplicates,
            third.rejected
        ),
        (1, 0, 1, 0)
    );
    assert_eq!(third.errors[0].code, "duplicate_event");
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.event_quarantine").await,
        1
    );
    db.teardown().await?;
    Ok(())
}
