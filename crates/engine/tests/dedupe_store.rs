#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! ING-002: focused storage contract smoke test on disposable PostgreSQL 18.

use chrono::Utc;
use open_engage_storage::dedupe::{DedupeConfig, DedupeOutcome, DedupeStore};
use open_engage_storage::event_log::PreparedEvent;
use open_engage_testkit::TestDb;
use serde_json::json;
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn prepared(event_id: Uuid, message_id: &str, hash_byte: u8) -> PreparedEvent {
    PreparedEvent {
        occurred_at: Utc::now(),
        event_id,
        user_id: "usr_ing002".to_string(),
        event_type: "cart_item_added".to_string(),
        properties: json!({"sku": "A"}),
        message_id: Some(message_id.to_string()),
        anonymous_id: None,
        source: "http".to_string(),
        content_version: 1,
        content_hash: [hash_byte; 32],
    }
}

#[tokio::test]
async fn configurable_window_conflict_and_bounded_purge() -> TestResult {
    let db = TestDb::fresh().await?;
    let store = DedupeStore::new(DedupeConfig::new(3600)?.with_purge_batch_rows(1)?);
    let event_id = Uuid::now_v7();

    let mut tx = db.pool.begin().await?;
    let outcome = store
        .check_and_insert(&mut tx, prepared(event_id, "ing002-msg", 11))
        .await?;
    assert_eq!(outcome, DedupeOutcome::Inserted);
    tx.commit().await?;

    let window_secs: i64 = sqlx::query_scalar(
        "SELECT extract(epoch FROM expires_at - received_at)::bigint \
         FROM events.ingest_dedupe WHERE event_id = $1",
    )
    .bind(event_id)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(window_secs, 3600);

    let mut tx = db.pool.begin().await?;
    let replay = store
        .check_and_insert(&mut tx, prepared(event_id, "ing002-msg", 11))
        .await?;
    assert_eq!(
        replay,
        DedupeOutcome::Duplicate {
            winner_event_id: event_id
        }
    );
    let changed = store
        .check_and_insert(&mut tx, prepared(event_id, "ing002-msg", 12))
        .await?;
    assert_eq!(
        changed,
        DedupeOutcome::ContentConflict {
            winner_event_id: event_id
        }
    );
    let message_conflict = store
        .check_and_insert(&mut tx, prepared(Uuid::now_v7(), "ing002-msg", 13))
        .await?;
    assert_eq!(
        message_conflict,
        DedupeOutcome::ContentConflict {
            winner_event_id: event_id
        }
    );
    tx.rollback().await?;

    for byte in [21u8, 22, 23] {
        let mut tx = db.pool.begin().await?;
        let outcome = store
            .check_and_insert(
                &mut tx,
                prepared(Uuid::now_v7(), &format!("ing002-{byte}"), byte),
            )
            .await?;
        assert_eq!(outcome, DedupeOutcome::Inserted);
        tx.commit().await?;
    }
    sqlx::query(
        "UPDATE events.ingest_dedupe SET expires_at = clock_timestamp() - interval '1 second'",
    )
    .execute(&db.pool)
    .await?;

    let mut conn = db.pool.acquire().await?;
    assert_eq!(store.purge_expired(&mut conn).await?, 1);
    let remaining: i64 = sqlx::query_scalar("SELECT count(*) FROM events.ingest_dedupe")
        .fetch_one(&db.pool)
        .await?;
    assert_eq!(remaining, 3);
    assert_eq!(store.purge_expired(&mut conn).await?, 1);
    drop(conn);

    db.teardown().await?;
    Ok(())
}
