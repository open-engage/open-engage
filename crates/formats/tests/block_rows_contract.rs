#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! Contract tests for decoding projected Parquet batches into logical rows.

use chrono::{DateTime, Duration, TimeZone, Utc};
use open_engage_domain::{
    canonicalize, CustomerId, EventEnvelope, EventId, EventSource, EventType, SubjectRef,
};
use open_engage_formats::block_rows::{decode_block_batch, ProjectedBlockRows};
use open_engage_formats::{BlockCodec, BlockCodecV1, BlockWriteOptions, ColumnProjection};
use serde_json::json;

fn event_at(index: u64) -> EventEnvelope {
    let occurred_at: DateTime<Utc> = Utc
        .with_ymd_and_hms(2026, 12, 31, 10, 0, 0)
        .single()
        .unwrap()
        + Duration::seconds(index as i64);
    EventEnvelope {
        event_id: EventId::try_new(&format!("019b7f4e-2f3a-7c8b-9a10-{index:012x}")).unwrap(),
        occurred_at,
        received_at: occurred_at + Duration::seconds(5),
        event_type: EventType::try_new("order_completed").unwrap(),
        subject: SubjectRef {
            customer_id: Some(CustomerId::try_new(format!("cust-{index}")).unwrap()),
            external_id: None,
            anonymous_id: Some(format!("anon-{index}")),
        },
        message_id: Some(open_engage_domain::MessageId::try_new(format!("msg-{index}")).unwrap()),
        schema_version: 1,
        format_version: 1,
        properties: canonicalize(&json!({"index": index, "plan": "pro"})).unwrap(),
        source: EventSource::Http,
        ingest_seq: None,
    }
}

#[test]
fn projected_batches_decode_to_logical_rows_without_missing_columns() {
    let events: Vec<EventEnvelope> = (0..3).map(event_at).collect();
    let options = BlockWriteOptions {
        row_group_rows: 2,
        ..BlockWriteOptions::default()
    };
    let written = BlockCodecV1
        .write(events.iter().cloned().map(Ok), &options)
        .unwrap();

    let stream = BlockCodecV1
        .read(
            &written.bytes,
            &ColumnProjection::columns(["event_id", "occurred_at", "event_type", "customer_id"]),
            None,
        )
        .unwrap();
    let mut rows = Vec::new();
    for batch in stream {
        rows.extend(decode_block_batch(&batch.unwrap()).unwrap());
    }
    assert_eq!(rows.len(), 3);
    for (index, row) in rows.iter().enumerate() {
        assert_eq!(
            row.event_id,
            Some(*events[index].event_id.as_uuid().as_bytes())
        );
        assert_eq!(row.occurred_at, Some(events[index].occurred_at));
        assert_eq!(row.event_type.as_deref(), Some("order_completed"));
        assert_eq!(
            row.customer_id.as_deref(),
            Some(format!("cust-{index}").as_str())
        );
        assert_eq!(row.received_at, None);
        assert_eq!(row.properties, None);
    }

    let all_stream = BlockCodecV1
        .read(
            &written.bytes,
            &ColumnProjection::Columns(vec![
                "event_id".into(),
                "occurred_at".into(),
                "received_at".into(),
                "event_type".into(),
                "customer_id".into(),
                "message_id".into(),
                "anonymous_id".into(),
                "source".into(),
                "properties".into(),
            ]),
            None,
        )
        .unwrap();
    let mut all_rows = Vec::new();
    for batch in all_stream {
        all_rows.extend(decode_block_batch(&batch.unwrap()).unwrap());
    }
    assert_eq!(all_rows.len(), 3);
    assert_eq!(
        all_rows[1].properties,
        Some(json!({"index": 1, "plan": "pro"}))
    );
    assert_eq!(all_rows[1].source.as_deref(), Some("http"));
    assert_eq!(all_rows[1].message_id.as_deref(), Some("msg-1"));
    assert_eq!(all_rows[1].anonymous_id.as_deref(), Some("anon-1"));
    assert_eq!(all_rows[1].received_at, Some(events[1].received_at));
}

#[test]
fn decode_block_batch_rejects_corrupt_properties_json() {
    use arrow_array::{RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    let schema = Arc::new(Schema::new(vec![Field::new(
        "properties",
        DataType::Utf8,
        true,
    )]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(StringArray::from(vec![Some("{not-json")]))],
    )
    .unwrap();
    let error = decode_block_batch(&batch).expect_err("invalid JSON must fail loudly");
    assert_eq!(error.code(), "corrupt_block");
}

#[test]
fn decode_block_batch_rejects_mismatched_column_types() {
    use arrow_array::{RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    let schema = Arc::new(Schema::new(vec![Field::new(
        "event_id",
        DataType::Utf8,
        true,
    )]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(StringArray::from(vec![Some("not-bytes")]))],
    )
    .unwrap();
    let error = decode_block_batch(&batch).expect_err("wrong event_id type must fail loudly");
    assert_eq!(error.code(), "invalid_schema");
}

#[test]
fn projected_rows_decode_key_lazily_and_defer_corrupt_properties() {
    use arrow_array::{FixedSizeBinaryArray, RecordBatch, StringArray, TimestampMicrosecondArray};
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use std::sync::Arc;

    let micros = 1_800_000_000_000_000_i64;
    let schema = Arc::new(Schema::new(vec![
        Field::new("event_id", DataType::FixedSizeBinary(16), false),
        Field::new(
            "occurred_at",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
        Field::new("properties", DataType::Utf8, false),
    ]));
    let ids = FixedSizeBinaryArray::try_from_iter([[7_u8; 16], [8_u8; 16]].into_iter()).unwrap();
    let timestamps =
        TimestampMicrosecondArray::from(vec![micros, micros + 1_000]).with_timezone("UTC");
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(ids),
            Arc::new(timestamps),
            Arc::new(StringArray::from(vec![Some("{not-json"), Some("{}")])),
        ],
    )
    .unwrap();

    let rows = ProjectedBlockRows::new(&batch).expect("type validation must not decode values");
    assert_eq!(rows.len(), 2);
    assert!(!rows.is_empty());
    let key = rows.key(0).unwrap().expect("key row 0");
    assert_eq!(key.event_id, [7_u8; 16]);
    assert_eq!(key.occurred_at.timestamp_micros(), micros);
    let error = rows
        .get(0)
        .expect_err("corrupt properties must fail when the row is decoded");
    assert_eq!(error.code(), "corrupt_block");
    let decoded = rows.get(1).unwrap();
    assert_eq!(decoded.properties, Some(json!({})));
}

#[test]
fn projected_rows_validate_column_types_at_construction() {
    use arrow_array::{RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    let schema = Arc::new(Schema::new(vec![Field::new(
        "event_id",
        DataType::Utf8,
        true,
    )]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(StringArray::from(vec![Some("not-bytes")]))],
    )
    .unwrap();
    let error = ProjectedBlockRows::new(&batch).expect_err("invalid column type must fail");
    assert_eq!(error.code(), "invalid_schema");
}
