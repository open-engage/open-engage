#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use open_engage_engine::identity::{
    self, merge_api, unmerge_api, IdentKind, IdentifierInput, IdentityError, IdentityKeys,
};
use open_engage_engine::ingestion::{ingest_batch, ingest_single, CallType};
use open_engage_testkit::TestDb;
use serde_json::{json, Map};

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn keys(db: &TestDb) -> IdentityKeys {
    IdentityKeys {
        pii_hash_key: vec![3; 32],
        master_key: vec![7; 32],
        kdl: db.pool.clone(),
    }
}

#[tokio::test]
async fn concurrent_duplicate_messages_persist_once() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let keys = keys(&db);
        let payload = json!({
            "userId": "u_dup",
            "event": "order_completed",
            "messageId": "dup-message-1",
            "properties": {"order": 1}
        });
        let (first, second) = tokio::join!(
            ingest_single(&db.pool, &keys, CallType::Track, &payload),
            ingest_single(&db.pool, &keys, CallType::Track, &payload)
        );
        let accepted = [first, second]
            .into_iter()
            .filter(|result| matches!(result, Ok(ack) if ack.accepted))
            .count();
        assert_eq!(accepted, 1, "exactly one concurrent copy is accepted");
        let events: i64 = sqlx::query_scalar("SELECT count(*) FROM events.events")
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(events, 1);
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn batch_reports_partial_rejection_without_losing_valid_rows() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let keys = keys(&db);
        let items = vec![
            json!({"type": "track", "userId": "u_batch", "event": "order_completed", "messageId": "b-1"}),
            json!({"type": "track", "userId": "u_batch", "event": "Bad Event", "messageId": "b-2"}),
        ];
        let outcome = ingest_batch(&db.pool, &keys, &items).await?;
        assert_eq!(outcome.received, 2);
        assert_eq!(outcome.accepted, 1);
        assert_eq!(outcome.duplicates, 0);
        assert_eq!(outcome.rejected, 1);
        assert_eq!(outcome.errors.len(), 1);
        assert_eq!(outcome.errors[0].index, 1);
        let stored: i64 = sqlx::query_scalar("SELECT count(*) FROM events.events")
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(stored, 1);

        let duplicate = ingest_batch(&db.pool, &keys, &items[..1]).await?;
        assert_eq!(duplicate.duplicates, 1);
        assert_eq!(duplicate.accepted, 0);
        let stored: i64 = sqlx::query_scalar("SELECT count(*) FROM events.events")
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(stored, 1);
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn blocked_identifier_is_rejected_before_profile_creation() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let keys = keys(&db);
        let mut tx = db.pool.begin().await?;
        let err = identity::resolve(
            &mut tx,
            &keys,
            &[IdentifierInput {
                kind: IdentKind::Email,
                value: "test@example.com".to_string(),
            }],
            None,
            &Map::new(),
            "test",
        )
        .await
        .expect_err("blocked email must fail");
        tx.rollback().await?;
        assert!(matches!(err, IdentityError::Blocked), "{err:?}");
        let profiles: i64 = sqlx::query_scalar("SELECT count(*) FROM identity.profiles")
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(profiles, 0);
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn merge_then_unmerge_restores_both_profiles() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let keys = keys(&db);
        let mut tx = db.pool.begin().await?;
        let source = identity::resolve(
            &mut tx,
            &keys,
            &[IdentifierInput {
                kind: IdentKind::ExternalId,
                value: "ext_source".to_string(),
            }],
            Some(&Map::from_iter([("plan".to_string(), json!("pro"))])),
            &Map::new(),
            "test",
        )
        .await?;
        tx.commit().await?;
        let mut tx = db.pool.begin().await?;
        let target = identity::resolve(
            &mut tx,
            &keys,
            &[IdentifierInput {
                kind: IdentKind::ExternalId,
                value: "ext_target".to_string(),
            }],
            None,
            &Map::new(),
            "test",
        )
        .await?;
        tx.commit().await?;

        let merged = merge_api(
            &db.pool,
            &source.user_id,
            &target.user_id,
            false,
            Some("user:test"),
            Some("duplicate profile"),
        )
        .await?;
        let merge_id = merged.merge_id.expect("merge id");
        let source_status: String =
            sqlx::query_scalar("SELECT status FROM identity.profiles WHERE user_id=$1")
                .bind(&source.user_id)
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(source_status, "merged");

        let unmerged = unmerge_api(&db.pool, merge_id, Some("user:test"), Some("restore")).await?;
        assert_eq!(unmerged.source_user_id, source.user_id);
        let source_status: String =
            sqlx::query_scalar("SELECT status FROM identity.profiles WHERE user_id=$1")
                .bind(&source.user_id)
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(source_status, "active");
        let owners: Vec<(String, String)> = sqlx::query_as(
            "SELECT identifier_type, user_id FROM identity.identifiers ORDER BY user_id",
        )
        .fetch_all(&db.pool)
        .await?;
        assert_eq!(
            owners,
            vec![
                ("external_id".to_string(), source.user_id.clone()),
                ("external_id".to_string(), target.user_id.clone()),
            ]
        );
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn customer_features_incremental_matches_rebuild_across_merge_unmerge() -> TestResult {
    use chrono::{DateTime, Duration, Utc};
    use open_engage_storage::identity_projection;
    use uuid::Uuid;

    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let keys = keys(&db);
        let mut tx = db.pool.begin().await?;
        let source = identity::resolve(
            &mut tx,
            &keys,
            &[IdentifierInput {
                kind: IdentKind::ExternalId,
                value: "proj_source".to_string(),
            }],
            None,
            &Map::new(),
            "system",
        )
        .await?;
        tx.commit().await?;
        let mut tx = db.pool.begin().await?;
        let target = identity::resolve(
            &mut tx,
            &keys,
            &[IdentifierInput {
                kind: IdentKind::ExternalId,
                value: "proj_target".to_string(),
            }],
            None,
            &Map::new(),
            "system",
        )
        .await?;
        tx.commit().await?;

        let mapping: (String,) = sqlx::query_as(
            "SELECT customer_id::text FROM identity.customer_ids WHERE user_id = $1",
        )
        .bind(&source.user_id)
        .fetch_one(&db.pool)
        .await?;
        let mapped = Uuid::parse_str(&mapping.0)?;
        assert_eq!(mapped.get_version_num(), 7);

        let base = DateTime::parse_from_rfc3339("2027-01-01T10:00:00.123456Z")?.with_timezone(&Utc);
        let mut tx = db.pool.begin().await?;
        for (offset, user, event_type) in [
            (0_i64, &source.user_id, "page_viewed"),
            (5, &source.user_id, "order_completed"),
            (15, &target.user_id, "page_viewed"),
        ] {
            open_engage_storage::ingestion::insert_event(
                &mut tx,
                base + Duration::seconds(offset),
                Uuid::now_v7(),
                user,
                event_type,
                &json!({}),
                None,
                None,
                "sdk",
            )
            .await?;
        }
        tx.commit().await?;

        let read = |user_id: String| {
            let pool = db.pool.clone();
            async move {
                let mut conn = pool.acquire().await?;
                identity_projection::features_for_customer(&mut conn, &user_id).await
            }
        };
        let incremental = read(source.user_id.clone()).await?;
        let rebuilt =
            identity_projection::rebuild_customer_features(&db.pool, &source.user_id).await?;
        assert_eq!(incremental, rebuilt);

        let merged = merge_api(
            &db.pool,
            &source.user_id,
            &target.user_id,
            false,
            Some("user:test"),
            None,
        )
        .await?;
        let combined = read(target.user_id.clone()).await?;
        assert_eq!(combined.event_count, 3);
        assert_eq!(combined.first_seen_at, Some(base));
        assert_eq!(combined.event_types.get("page_viewed"), Some(&2_i64));
        let rebuilt_target =
            identity_projection::rebuild_customer_features(&db.pool, &target.user_id).await?;
        assert_eq!(combined, rebuilt_target);

        unmerge_api(
            &db.pool,
            merged.merge_id.expect("merge id"),
            Some("user:test"),
            None,
        )
        .await?;
        let source_after = read(source.user_id.clone()).await?;
        assert_eq!(source_after.event_count, 2);
        assert_eq!(
            source_after,
            identity_projection::rebuild_customer_features(&db.pool, &source.user_id).await?
        );
        let target_after = read(target.user_id.clone()).await?;
        assert_eq!(target_after.event_count, 1);
        assert_eq!(
            target_after,
            identity_projection::rebuild_customer_features(&db.pool, &target.user_id).await?
        );
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}
