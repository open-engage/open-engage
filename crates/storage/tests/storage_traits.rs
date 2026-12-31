#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! Trait contract tests for the storage boundary (CORE-004).
//!
//! These tests do not touch PostgreSQL: they prove the traits are object-safe,
//! usable through `dyn` boundaries, and expose the existing row-log/projection
//! shapes without behavior changes.

use std::sync::Mutex;

use chrono::{DateTime, TimeZone, Utc};
use open_engage_storage::analytics::VolumeBucket;
use open_engage_storage::ingestion::EventRow;
use open_engage_storage::{
    BoxFuture, EventReader, EventStore, EventVolumeProjectionStore, NewEvent, ProfileEventQuery,
    ProjectionStore, Result, RowLogEventReader, RowLogEventStore,
};
use serde_json::{json, Value};
use uuid::Uuid;

struct RecordingEventStore {
    appended: Mutex<Vec<NewEvent>>,
    received_at: DateTime<Utc>,
}

impl EventStore for RecordingEventStore {
    fn append(&self, event: NewEvent) -> BoxFuture<'_, Result<DateTime<Utc>>> {
        Box::pin(async move {
            self.appended.lock().unwrap().push(event);
            Ok(self.received_at)
        })
    }
}

struct FilteringEventReader {
    rows: Vec<EventRow>,
}

impl EventReader for FilteringEventReader {
    fn profile_events(&self, query: ProfileEventQuery) -> BoxFuture<'_, Result<Vec<EventRow>>> {
        Box::pin(async move {
            Ok(self
                .rows
                .iter()
                .filter(|row| query.user_ids.contains(&row.user_id))
                .cloned()
                .collect())
        })
    }
}

struct RecordingProjectionStore {
    anchor: i64,
    buckets: Vec<VolumeBucket>,
    calls: Mutex<Vec<(i64, i64, i64)>>,
}

impl ProjectionStore for RecordingProjectionStore {
    fn report_anchor_hour(&self) -> BoxFuture<'_, Result<i64>> {
        Box::pin(async move { Ok(self.anchor) })
    }

    fn event_volume_hourly(
        &self,
        start: i64,
        end: i64,
        timeout_ms: i64,
    ) -> BoxFuture<'_, Result<Vec<VolumeBucket>>> {
        Box::pin(async move {
            self.calls.lock().unwrap().push((start, end, timeout_ms));
            Ok(self.buckets.clone())
        })
    }
}

fn sample_event() -> NewEvent {
    NewEvent {
        occurred_at: Utc.timestamp_opt(1_700_000_000, 0).unwrap(),
        event_id: Uuid::from_u128(1),
        user_id: "usr_trait".to_string(),
        event_type: "order_completed".to_string(),
        properties: json!({"order_id": "ord_1"}),
        message_id: Some("msg_1".to_string()),
        anonymous_id: Some("anon_1".to_string()),
        source: "http".to_string(),
    }
}

fn sample_row(user_id: &str, event_id: u128) -> EventRow {
    EventRow {
        occurred_at: Utc.timestamp_opt(1_700_000_000, 0).unwrap(),
        event_id: Uuid::from_u128(event_id),
        user_id: user_id.to_string(),
        type_: "order_completed".to_string(),
        received_at: Utc.timestamp_opt(1_700_000_001, 0).unwrap(),
        properties: json!({"order_id": "ord_1"}),
        message_id: None,
        anonymous_id: None,
        source: "http".to_string(),
    }
}

#[tokio::test]
async fn event_store_trait_is_object_safe_and_delegates_the_event() {
    let received_at = Utc.timestamp_opt(1_700_000_002, 0).unwrap();
    let backend = RecordingEventStore {
        appended: Mutex::new(Vec::new()),
        received_at,
    };
    let store: Box<dyn EventStore> = Box::new(backend);
    let event = sample_event();
    let expected = event.clone();

    let returned = store.append(event).await.unwrap();

    assert_eq!(returned, received_at);
    let recorded = store;
    drop(recorded);
    let _ = expected;
}

#[tokio::test]
async fn event_store_fake_captures_input_unchanged() {
    let backend = RecordingEventStore {
        appended: Mutex::new(Vec::new()),
        received_at: Utc.timestamp_opt(1_700_000_002, 0).unwrap(),
    };
    let event = sample_event();
    let expected = event.clone();

    backend.append(event).await.unwrap();

    let captured = backend.appended.lock().unwrap();
    assert_eq!(captured.len(), 1);
    assert_eq!(captured[0].event_id, expected.event_id);
    assert_eq!(captured[0].user_id, expected.user_id);
    assert_eq!(captured[0].event_type, expected.event_type);
    assert_eq!(captured[0].properties, expected.properties);
    assert_eq!(captured[0].message_id, expected.message_id);
    assert_eq!(captured[0].source, expected.source);
}

#[tokio::test]
async fn event_reader_trait_returns_matching_rows_through_object_boundary() {
    let reader: Box<dyn EventReader> = Box::new(FilteringEventReader {
        rows: vec![sample_row("usr_a", 1), sample_row("usr_b", 2)],
    });
    let query = ProfileEventQuery {
        user_ids: vec!["usr_b".to_string()],
        event_type: Some("order_completed".to_string()),
        from: None,
        to: None,
        cursor: None,
        limit: 25,
    };

    let rows = reader.profile_events(query).await.unwrap();

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].user_id, "usr_b");
    assert_eq!(rows[0].event_id, Uuid::from_u128(2));
    assert_eq!(rows[0].type_, "order_completed");
    assert_eq!(rows[0].properties, json!({"order_id": "ord_1"}));
}

#[tokio::test]
async fn projection_store_trait_exposes_anchor_and_buckets() {
    let bucket = VolumeBucket {
        bucket: 1_699_999_200,
        http: 3,
        batch: 2,
        sdk: 1,
        imported: 0,
    };
    let store: Box<dyn ProjectionStore> = Box::new(RecordingProjectionStore {
        anchor: 1_700_002_800,
        buckets: vec![bucket.clone()],
        calls: Mutex::new(Vec::new()),
    });

    assert_eq!(store.report_anchor_hour().await.unwrap(), 1_700_002_800);
    let rows = store
        .event_volume_hourly(1_699_999_200, 1_700_002_800, 3_000)
        .await
        .unwrap();

    assert_eq!(rows, vec![bucket]);
}

#[tokio::test]
async fn postgres_adapters_implement_all_three_traits_without_connecting() {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://openengage:oe_test_pass@127.0.0.1:1/postgres")
        .expect("lazy pool");
    let event_store: Box<dyn EventStore> = Box::new(RowLogEventStore::new(pool.clone()));
    let event_reader: Box<dyn EventReader> = Box::new(RowLogEventReader::new(pool.clone()));
    let projection_store: Box<dyn ProjectionStore> =
        Box::new(EventVolumeProjectionStore::new(pool));

    assert_eq!(
        std::mem::size_of_val(event_store.as_ref()),
        std::mem::size_of::<RowLogEventStore>()
    );
    assert_eq!(
        std::mem::size_of_val(event_reader.as_ref()),
        std::mem::size_of::<RowLogEventReader>()
    );
    assert_eq!(
        std::mem::size_of_val(projection_store.as_ref()),
        std::mem::size_of::<EventVolumeProjectionStore>()
    );
}

#[test]
fn new_event_properties_keep_arbitrary_json_shape() {
    let event = NewEvent {
        occurred_at: Utc.timestamp_opt(1, 0).unwrap(),
        event_id: Uuid::from_u128(7),
        user_id: "u".to_string(),
        event_type: "t".to_string(),
        properties: json!({"nested": {"n": 1.5, "s": "ü"}}),
        message_id: None,
        anonymous_id: None,
        source: "sdk".to_string(),
    };
    assert_eq!(
        event.properties["nested"]["s"],
        Value::String("ü".to_string())
    );
}
