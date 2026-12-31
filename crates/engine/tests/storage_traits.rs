#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! Adapter delegation tests on disposable PostgreSQL (CORE-004).
//!
//! Proves each storage trait adapter delegates to the existing storage
//! repository/query functions with identical behavior.

use chrono::{Duration, Utc};
use open_engage_storage::analytics;
use open_engage_storage::ingestion;
use open_engage_storage::{
    EventReader, EventStore, EventVolumeProjectionStore, NewEvent, ProfileEventQuery,
    ProjectionStore, RowLogEventReader, RowLogEventStore,
};
use open_engage_testkit::TestDb;
use serde_json::json;
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

#[tokio::test]
async fn storage_trait_adapters_delegate_to_existing_repositories() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let store = RowLogEventStore::new(db.pool.clone());
        let reader = RowLogEventReader::new(db.pool.clone());
        let projections = EventVolumeProjectionStore::new(db.pool.clone());

        let occurred_at = Utc::now();
        let event = NewEvent {
            occurred_at,
            event_id: Uuid::now_v7(),
            user_id: "usr_core004".to_string(),
            event_type: "order_completed".to_string(),
            properties: json!({"source": "trait", "nested": {"n": 1.5}}),
            message_id: Some("core004-msg".to_string()),
            anonymous_id: Some("anon_core004".to_string()),
            source: "http".to_string(),
        };
        let received_at = EventStore::append(&store, event.clone()).await?;
        assert!(
            received_at >= occurred_at - Duration::seconds(1),
            "received_at must come from the insert returning clause"
        );

        let query = ProfileEventQuery {
            user_ids: vec!["usr_core004".to_string()],
            event_type: None,
            from: None,
            to: None,
            cursor: None,
            limit: 10,
        };
        let rows = EventReader::profile_events(&reader, query).await?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].event_id, event.event_id);
        assert_eq!(rows[0].user_id, event.user_id);
        assert_eq!(rows[0].type_, event.event_type);
        assert_eq!(rows[0].properties, event.properties);
        assert_eq!(rows[0].message_id, event.message_id);
        assert_eq!(rows[0].anonymous_id, event.anonymous_id);
        assert_eq!(rows[0].source, event.source);

        let mut conn = db.pool.acquire().await?;
        let direct = ingestion::list_profile_events(
            &mut conn,
            &["usr_core004".to_string()],
            None,
            None,
            None,
            None,
            10,
        )
        .await?;
        assert_eq!(rows.len(), direct.len());
        assert_eq!(rows[0].event_id, direct[0].event_id);
        assert_eq!(rows[0].type_, direct[0].type_);
        assert_eq!(rows[0].properties, direct[0].properties);

        let anchor = ProjectionStore::report_anchor_hour(&projections).await?;
        assert_eq!(anchor, analytics::report_anchor_hour(&db.pool).await?);
        let start = anchor - 3_600;
        let end = anchor + 3_600;
        let via_trait =
            ProjectionStore::event_volume_hourly(&projections, start, end, 3_000).await?;
        let direct_buckets = analytics::event_volume_hourly(&db.pool, start, end, 3_000).await?;
        assert_eq!(via_trait, direct_buckets);
        let hour_bucket = occurred_at.timestamp().div_euclid(3_600) * 3_600;
        let bucket = via_trait
            .iter()
            .find(|row| row.bucket == hour_bucket)
            .ok_or("appended event must be visible through the projection adapter rollup")?;
        assert!(bucket.http >= 1);
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}
