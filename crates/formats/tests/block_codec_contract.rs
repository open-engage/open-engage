//! RED tests for FMT-002 Parquet block codec.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;

use arrow_array::types::{UInt16Type, UInt8Type};
use arrow_array::{
    Array, DictionaryArray, FixedSizeBinaryArray, RecordBatch, StringArray,
    TimestampMicrosecondArray, UInt16Array, UInt64Array,
};
use arrow_schema::{DataType, TimeUnit};
use chrono::{DateTime, TimeZone, Timelike, Utc};
use open_engage_domain::{
    canonicalize, CanonicalJson, CustomerId, EventEnvelope, EventId, EventSource, EventType,
    IngestSeq, MessageId, SubjectRef,
};
use open_engage_formats::{
    BlockCodec, BlockCodecV1, BlockPredicate, BlockReadOptions, BlockStats, BlockWriteOptions,
    CancellationToken, CodecError, ColumnProjection, PromotedColumn, PromotedSchema, PromotedType,
    BLOCK_FORMAT_VERSION_V1, MAX_BLOCK_BYTES,
};
use parquet::basic::Compression;
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};
use parquet::file::statistics::Statistics;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

fn ts(sec: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 31, 10, 0, sec)
        .single()
        .unwrap()
}

fn base_micros() -> i64 {
    ts(0).timestamp_micros()
}

fn event_at(index: i64) -> DateTime<Utc> {
    DateTime::<Utc>::from_timestamp_micros(base_micros() + index * 1_000_000).unwrap()
}

fn event_id_for(index: u64) -> EventId {
    EventId::try_new(&format!("019b7f4e-2f3a-7c8b-9a10-{index:012x}")).unwrap()
}

fn source_for(index: u64) -> EventSource {
    match index % 5 {
        0 => EventSource::Http,
        1 => EventSource::Batch,
        2 => EventSource::Sdk,
        3 => EventSource::Import,
        _ => EventSource::Internal,
    }
}

fn props(value: Value) -> CanonicalJson {
    canonicalize(&value).unwrap()
}

fn sample_event(index: u64) -> EventEnvelope {
    EventEnvelope {
        event_id: event_id_for(index),
        occurred_at: event_at(index as i64),
        received_at: event_at(index as i64 + 100),
        event_type: EventType::try_new(if index.is_multiple_of(2) {
            "order_completed"
        } else {
            "page_view"
        })
        .unwrap(),
        subject: SubjectRef {
            customer_id: if index.is_multiple_of(3) {
                None
            } else {
                Some(CustomerId::try_new(format!("cust-{index}")).unwrap())
            },
            external_id: if index.is_multiple_of(4) {
                None
            } else {
                Some(format!("ext-{index}"))
            },
            anonymous_id: if index.is_multiple_of(5) {
                None
            } else {
                Some(format!("anon-{index}"))
            },
        },
        message_id: if index.is_multiple_of(6) {
            None
        } else {
            Some(MessageId::try_new(format!("msg-{index}")).unwrap())
        },
        schema_version: (index % 3) as u16,
        format_version: 1,
        properties: props(json!({
            "idx": index,
            "unicode": "İstanbul 🚀",
            "nested": {"α": index, "β": [1, 2, 3]},
        })),
        source: source_for(index),
        ingest_seq: if index.is_multiple_of(7) {
            None
        } else {
            Some(IngestSeq(index as i64))
        },
    }
}

fn sorted(events: &mut [EventEnvelope]) {
    events.sort_by_key(|a| (a.occurred_at, a.event_id));
}

fn collect_batches(stream: open_engage_formats::BlockStream) -> Vec<RecordBatch> {
    let mut batches = Vec::new();
    for batch in stream {
        batches.push(batch.unwrap());
    }
    batches
}

fn decode_events(stream: open_engage_formats::BlockStream) -> Vec<EventEnvelope> {
    let batches = collect_batches(stream);
    let mut events = Vec::new();
    for batch in &batches {
        let event_id = column::<FixedSizeBinaryArray>(batch, "event_id");
        let occurred_at = column::<TimestampMicrosecondArray>(batch, "occurred_at");
        let received_at = column::<TimestampMicrosecondArray>(batch, "received_at");
        let event_type = dict_u16(batch, "event_type");
        let schema_version = column::<UInt16Array>(batch, "schema_version");
        let format_version = column::<UInt16Array>(batch, "format_version");
        let customer_id = column::<StringArray>(batch, "customer_id");
        let external_id = column::<StringArray>(batch, "external_id");
        let anonymous_id = column::<StringArray>(batch, "anonymous_id");
        let message_id = column::<StringArray>(batch, "message_id");
        let source = dict_u8(batch, "source");
        let ingest_seq = column::<UInt64Array>(batch, "ingest_seq");
        let properties = column::<StringArray>(batch, "properties");
        for row in 0..batch.num_rows() {
            let id = event_id.value(row);
            let id_text = uuid_text(id);
            events.push(EventEnvelope {
                event_id: EventId::try_new(&id_text).unwrap(),
                occurred_at: DateTime::<Utc>::from_timestamp_micros(occurred_at.value(row))
                    .unwrap(),
                received_at: DateTime::<Utc>::from_timestamp_micros(received_at.value(row))
                    .unwrap(),
                event_type: EventType::try_new(&event_type[row]).unwrap(),
                subject: SubjectRef {
                    customer_id: optional(customer_id, row)
                        .map(|value| CustomerId::try_new(value).unwrap()),
                    external_id: optional(external_id, row),
                    anonymous_id: optional(anonymous_id, row),
                },
                message_id: optional(message_id, row)
                    .map(|value| MessageId::try_new(value).unwrap()),
                schema_version: schema_version.value(row),
                format_version: format_version.value(row),
                properties: CanonicalJson::parse_json(properties.value(row)).unwrap(),
                source: match source[row].as_str() {
                    "http" => EventSource::Http,
                    "batch" => EventSource::Batch,
                    "sdk" => EventSource::Sdk,
                    "import" => EventSource::Import,
                    "internal" => EventSource::Internal,
                    other => panic!("unexpected source {other}"),
                },
                ingest_seq: if ingest_seq.is_null(row) {
                    None
                } else {
                    Some(IngestSeq(ingest_seq.value(row) as i64))
                },
            });
        }
    }
    events
}

fn column<'a, T: 'static>(batch: &'a RecordBatch, name: &str) -> &'a T {
    let index = batch
        .schema()
        .fields()
        .iter()
        .position(|field| field.name() == name)
        .unwrap();
    batch
        .column(index)
        .as_any()
        .downcast_ref::<T>()
        .unwrap_or_else(|| panic!("column {name} not a {}", std::any::type_name::<T>()))
}

fn optional(array: &StringArray, row: usize) -> Option<String> {
    if array.is_null(row) {
        None
    } else {
        Some(array.value(row).to_string())
    }
}

fn dict_u16(batch: &RecordBatch, name: &str) -> Vec<String> {
    let index = batch
        .schema()
        .fields()
        .iter()
        .position(|field| field.name() == name)
        .unwrap();
    let dict = batch
        .column(index)
        .as_any()
        .downcast_ref::<DictionaryArray<UInt16Type>>()
        .unwrap();
    let values = dict
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    (0..dict.len())
        .map(|row| values.value(dict.keys().value(row) as usize).to_string())
        .collect()
}

fn dict_u8(batch: &RecordBatch, name: &str) -> Vec<String> {
    let index = batch
        .schema()
        .fields()
        .iter()
        .position(|field| field.name() == name)
        .unwrap();
    let dict = batch
        .column(index)
        .as_any()
        .downcast_ref::<DictionaryArray<UInt8Type>>()
        .unwrap();
    let values = dict
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    (0..dict.len())
        .map(|row| values.value(dict.keys().value(row) as usize).to_string())
        .collect()
}

fn uuid_text(bytes: &[u8]) -> String {
    assert_eq!(bytes.len(), 16);
    let hex = hex::encode(bytes);
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

fn write_sample(count: u64, opts: &BlockWriteOptions) -> open_engage_formats::BlockWriteResult {
    BlockCodecV1
        .write((0..count).map(|index| Ok(sample_event(index))), opts)
        .unwrap()
}

fn parse_metadata(bytes: &[u8]) -> ParquetMetaData {
    let owned = bytes::Bytes::copy_from_slice(bytes);
    ParquetMetaDataReader::new()
        .parse_and_finish(&owned)
        .unwrap()
}

fn metadata_start(bytes: &[u8]) -> usize {
    let len =
        u32::from_le_bytes(bytes[bytes.len() - 8..bytes.len() - 4].try_into().unwrap()) as usize;
    bytes.len() - 8 - len
}

fn footer_key_offset(bytes: &[u8], key: &str) -> usize {
    let start = metadata_start(bytes);
    start
        + bytes[start..]
            .windows(key.len())
            .position(|window| window == key.as_bytes())
            .unwrap_or_else(|| panic!("missing footer key {key}"))
}

fn tamper_footer_value(bytes: &[u8], key: &str, expected: &[u8], replacement: &[u8]) -> Vec<u8> {
    assert_eq!(expected.len(), replacement.len());
    let key_start = footer_key_offset(bytes, key);
    let search_start = key_start + key.len();
    let search_end = (search_start + 16).min(bytes.len());
    let relative = bytes[search_start..search_end]
        .windows(expected.len())
        .position(|window| window == expected)
        .unwrap_or_else(|| panic!("missing value for footer key {key}"));
    let start = search_start + relative;
    let mut out = bytes.to_vec();
    out[start..start + replacement.len()].copy_from_slice(replacement);
    out
}

fn tamper_footer_key(bytes: &[u8], key: &str, replacement: &str) -> Vec<u8> {
    assert_eq!(key.len(), replacement.len());
    let start = footer_key_offset(bytes, key);
    let mut out = bytes.to_vec();
    out[start..start + key.len()].copy_from_slice(replacement.as_bytes());
    out
}

fn sha256(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

#[test]
fn round_trip_preserves_events_unicode_extremes_and_canonical_properties() {
    let mut events: Vec<EventEnvelope> = (0..18).map(sample_event).collect();
    let mut special = sample_event(90);
    special.properties = props(json!({
        "β": "value with \"quotes\" and \\backslash",
        "α": {"İstanbul": "🚀", "emoji": "👩‍👩‍👧‍👦"},
        "large": "x".repeat(20_000),
        "float_max": f64::MAX,
        "float_min_positive": f64::MIN_POSITIVE,
        "tiny_negative": -1.0e-300,
        "zero": 0,
        "flag": false,
        "nothing": null,
    }));
    special.subject = SubjectRef::default();
    special.message_id = None;
    special.ingest_seq = None;
    events.push(special);

    let expected_properties: Vec<(String, Vec<u8>)> = events
        .iter()
        .map(|event| {
            (
                event.event_id.to_string(),
                event.properties.as_bytes().to_vec(),
            )
        })
        .collect();

    let opts = BlockWriteOptions {
        row_group_rows: 7,
        ..BlockWriteOptions::default()
    };
    let result = BlockCodecV1
        .write(events.clone().into_iter().map(Ok), &opts)
        .unwrap();
    assert_eq!(result.row_count, events.len() as u64);
    assert_eq!(result.checksum, sha256(&result.bytes));
    assert_eq!(result.schema_fingerprint.len(), 32);

    BlockCodecV1
        .verify(&result.bytes, &result.checksum)
        .unwrap();

    let decoded = decode_events(
        BlockCodecV1
            .read(&result.bytes, &ColumnProjection::All, None)
            .unwrap(),
    );
    let mut sorted_expected = events;
    sorted(&mut sorted_expected);
    assert_eq!(decoded, sorted_expected);

    let mut decoded_properties: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    for event in &decoded {
        assert!(event.properties.as_bytes().len() <= 32 * 1024);
        decoded_properties.insert(
            event.event_id.to_string(),
            event.properties.as_bytes().to_vec(),
        );
    }
    for (id, bytes) in expected_properties {
        assert_eq!(decoded_properties.get(&id), Some(&bytes));
    }
}

fn lcg_next(state: &mut u64) -> u64 {
    *state = state
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    *state
}

fn generated_event(state: &mut u64, index: u64) -> EventEnvelope {
    let pick = lcg_next(state);
    let names = [
        "order_completed",
        "page_view",
        "item_added",
        "checkout_started",
    ];
    let event_type = names[(pick % names.len() as u64) as usize];
    let mut map = Map::new();
    map.insert("i".into(), json!(index));
    map.insert("rand".into(), json!((pick % 10_000) as i64 - 5_000));
    if pick.is_multiple_of(2) {
        map.insert(
            "text".into(),
            json!(format!("hello-{}-{}", index, "İstanbul 🚀")),
        );
    }
    if pick.is_multiple_of(3) {
        map.insert("float".into(), json!(((pick % 1000) as f64) / 7.0));
    }
    if pick.is_multiple_of(5) {
        map.insert(
            "nested".into(),
            json!({"a": [pick % 7, pick % 11], "b": null}),
        );
    }
    if pick.is_multiple_of(4) {
        map.insert("nothing".into(), Value::Null);
    }
    EventEnvelope {
        event_id: event_id_for(index),
        occurred_at: event_at((pick % 23) as i64),
        received_at: event_at((pick % 97) as i64),
        event_type: EventType::try_new(event_type).unwrap(),
        subject: SubjectRef {
            customer_id: if pick.is_multiple_of(2) {
                Some(CustomerId::try_new(format!("c-{index}")).unwrap())
            } else {
                None
            },
            external_id: if pick.is_multiple_of(3) {
                Some(format!("e-{index}"))
            } else {
                None
            },
            anonymous_id: if pick.is_multiple_of(5) {
                Some(format!("a-{index}"))
            } else {
                None
            },
        },
        message_id: if pick.is_multiple_of(7) {
            Some(MessageId::try_new(format!("m-{index}")).unwrap())
        } else {
            None
        },
        schema_version: (pick % 4) as u16,
        format_version: 1,
        properties: props(Value::Object(map)),
        source: source_for(pick),
        ingest_seq: if pick.is_multiple_of(6) {
            Some(IngestSeq(index as i64))
        } else {
            None
        },
    }
}

#[test]
fn generated_events_round_trip_and_produce_deterministic_bytes() {
    let mut state = 0x5eed_1234_abcd_9876u64;
    let events: Vec<EventEnvelope> = (0..180)
        .map(|index| generated_event(&mut state, index))
        .collect();
    let mut reversed = events.clone();
    reversed.reverse();

    let opts = BlockWriteOptions {
        row_group_rows: 31,
        ..BlockWriteOptions::default()
    };
    let first = BlockCodecV1
        .write(events.clone().into_iter().map(Ok), &opts)
        .unwrap();
    let second = BlockCodecV1
        .write(reversed.into_iter().map(Ok), &opts)
        .unwrap();
    assert_eq!(first.bytes, second.bytes);
    assert_eq!(first.checksum, second.checksum);
    assert_eq!(first.schema_fingerprint, second.schema_fingerprint);
    assert_eq!(first.stats, second.stats);

    let decoded = decode_events(
        BlockCodecV1
            .read(&first.bytes, &ColumnProjection::All, None)
            .unwrap(),
    );
    let mut expected = events;
    sorted(&mut expected);
    assert_eq!(decoded, expected);
    assert_eq!(first.stats.row_groups.len(), 6);
}

#[test]
fn checksum_verification_and_corruption_are_loud() {
    let opts = BlockWriteOptions {
        row_group_rows: 4,
        ..BlockWriteOptions::default()
    };
    let result = write_sample(10, &opts);
    BlockCodecV1
        .verify(&result.bytes, &result.checksum)
        .unwrap();

    let mut wrong = result.checksum;
    wrong[0] ^= 0xff;
    assert_eq!(
        BlockCodecV1.verify(&result.bytes, &wrong),
        Err(CodecError::ChecksumMismatch)
    );

    let mut corrupted = result.bytes.clone();
    let last = corrupted.len() - 1;
    corrupted[last] ^= 0x01;
    assert_eq!(
        BlockCodecV1.verify(&corrupted, &result.checksum),
        Err(CodecError::ChecksumMismatch)
    );
    assert_eq!(
        BlockCodecV1.verify(&[], &result.checksum),
        Err(CodecError::ChecksumMismatch)
    );
}

#[test]
fn unknown_format_version_and_missing_metadata_are_loud() {
    let opts = BlockWriteOptions {
        row_group_rows: 3,
        ..BlockWriteOptions::default()
    };
    let result = write_sample(6, &opts);

    let future = tamper_footer_value(&result.bytes, "open_engage.format_version", b"1", b"2");
    assert_eq!(
        BlockCodecV1
            .read(&future, &ColumnProjection::All, None)
            .err(),
        Some(CodecError::UnsupportedFormatVersion { found: 2 })
    );
    let future_checksum = sha256(&future);
    assert_eq!(
        BlockCodecV1.verify(&future, &future_checksum),
        Err(CodecError::UnsupportedFormatVersion { found: 2 })
    );

    let missing_key = tamper_footer_key(
        &result.bytes,
        "open_engage.format_version",
        "open_engage.format_versioX",
    );
    assert!(matches!(
        BlockCodecV1.read(&missing_key, &ColumnProjection::All, None),
        Err(CodecError::CorruptMetadata(_))
    ));
    let missing_checksum = sha256(&missing_key);
    assert!(matches!(
        BlockCodecV1.verify(&missing_key, &missing_checksum),
        Err(CodecError::CorruptMetadata(_))
    ));

    let bad_row_count = tamper_footer_value(&result.bytes, "open_engage.row_count", b"6", b"7");
    assert!(matches!(
        BlockCodecV1.read(&bad_row_count, &ColumnProjection::All, None),
        Err(CodecError::CorruptMetadata(_))
    ));
}

#[test]
fn malformed_and_truncated_blocks_fail_loudly() {
    let opts = BlockWriteOptions {
        row_group_rows: 4,
        ..BlockWriteOptions::default()
    };
    let result = write_sample(8, &opts);

    for bad in [
        Vec::new(),
        b"PAR1".to_vec(),
        vec![0u8; 64],
        result.bytes[..result.bytes.len() / 2].to_vec(),
        result.bytes[..result.bytes.len() - 1].to_vec(),
    ] {
        assert!(
            matches!(
                BlockCodecV1.read(&bad, &ColumnProjection::All, None),
                Err(CodecError::CorruptMetadata(_))
            ),
            "expected CorruptMetadata for malformed input length {}",
            bad.len()
        );
    }

    let mut bad_magic = result.bytes.clone();
    bad_magic[0] = b'X';
    assert!(matches!(
        BlockCodecV1.read(&bad_magic, &ColumnProjection::All, None),
        Err(CodecError::CorruptMetadata(_))
    ));

    let mut corrupt_page = result.bytes.clone();
    assert!(metadata_start(&corrupt_page) > 16);
    corrupt_page[4] ^= 0xff;
    match BlockCodecV1.read(&corrupt_page, &ColumnProjection::All, None) {
        Err(error) => assert!(
            matches!(
                error,
                CodecError::CorruptBlock(_) | CodecError::ChecksumMismatch
            ),
            "corrupt page must fail loudly, got {error:?}"
        ),
        Ok(mut stream) => assert!(
            matches!(
                stream.next(),
                Some(Err(CodecError::CorruptBlock(_))) | Some(Err(CodecError::ChecksumMismatch))
            ),
            "corrupt page must fail loudly during decode"
        ),
    }

    let mut trailing = result.bytes.clone();
    trailing.extend_from_slice(b"junk");
    assert!(matches!(
        BlockCodecV1.read(&trailing, &ColumnProjection::All, None),
        Err(CodecError::CorruptMetadata(_))
    ));
}

#[test]
fn projection_returns_only_requested_columns_and_missing_columns_are_loud() {
    let opts = BlockWriteOptions {
        row_group_rows: 5,
        ..BlockWriteOptions::default()
    };
    let mut events: Vec<EventEnvelope> = (0..12).map(sample_event).collect();
    let result = BlockCodecV1
        .write(events.clone().into_iter().map(Ok), &opts)
        .unwrap();
    sorted(&mut events);

    let projection = ColumnProjection::columns(["properties", "occurred_at"]);
    let stream = BlockCodecV1.read(&result.bytes, &projection, None).unwrap();
    let names: Vec<String> = stream
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    assert_eq!(names, vec!["properties", "occurred_at"]);
    let batches = collect_batches(stream);
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 12);
    let mut rows = Vec::new();
    for batch in &batches {
        assert_eq!(batch.num_columns(), 2);
        assert_eq!(batch.schema().field(0).name(), "properties");
        let properties = column::<StringArray>(batch, "properties");
        let occurred_at = column::<TimestampMicrosecondArray>(batch, "occurred_at");
        for row in 0..batch.num_rows() {
            rows.push((properties.value(row).to_string(), occurred_at.value(row)));
        }
    }
    for (decoded, expected) in rows.iter().zip(events.iter()) {
        assert_eq!(decoded.0.as_str(), expected.properties.as_str());
        assert_eq!(decoded.1, expected.occurred_at.timestamp_micros());
    }

    let missing = BlockCodecV1
        .read(
            &result.bytes,
            &ColumnProjection::columns(["does_not_exist"]),
            None,
        )
        .err();
    assert_eq!(
        missing,
        Some(CodecError::MissingColumn {
            column: "does_not_exist".to_string()
        })
    );

    assert!(matches!(
        BlockCodecV1.read(
            &result.bytes,
            &ColumnProjection::columns(["properties", "properties"]),
            None
        ),
        Err(CodecError::InvalidOptions(_))
    ));
    assert!(matches!(
        BlockCodecV1.read(&result.bytes, &ColumnProjection::Columns(vec![]), None),
        Err(CodecError::InvalidOptions(_))
    ));

    let all = collect_batches(
        BlockCodecV1
            .read(&result.bytes, &ColumnProjection::All, None)
            .unwrap(),
    );
    let schema = all[0].schema();
    let expected_fields: Vec<(&str, DataType, bool)> = vec![
        ("event_id", DataType::FixedSizeBinary(16), false),
        (
            "occurred_at",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
        (
            "received_at",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
        (
            "event_type",
            DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8)),
            false,
        ),
        ("schema_version", DataType::UInt16, false),
        ("format_version", DataType::UInt16, false),
        ("customer_id", DataType::Utf8, true),
        ("external_id", DataType::Utf8, true),
        ("anonymous_id", DataType::Utf8, true),
        ("message_id", DataType::Utf8, true),
        (
            "source",
            DataType::Dictionary(Box::new(DataType::UInt8), Box::new(DataType::Utf8)),
            false,
        ),
        ("ingest_seq", DataType::UInt64, true),
        ("properties", DataType::Utf8, false),
    ];
    assert_eq!(schema.fields().len(), expected_fields.len());
    for (field, (name, data_type, nullable)) in schema.fields().iter().zip(expected_fields) {
        assert_eq!(field.name(), name);
        assert_eq!(field.data_type(), &data_type);
        assert_eq!(field.is_nullable(), nullable);
    }
}

#[test]
fn stats_and_metadata_are_present_and_accurate() {
    let opts = BlockWriteOptions {
        row_group_rows: 4,
        ..BlockWriteOptions::default()
    };
    let mut events: Vec<EventEnvelope> = (0..10).map(sample_event).collect();
    let result = BlockCodecV1
        .write(events.clone().into_iter().map(Ok), &opts)
        .unwrap();
    sorted(&mut events);

    let stats = &result.stats;
    assert_eq!(stats.row_count, 10);
    assert_eq!(stats.row_groups.len(), 3);
    let row_group_counts: Vec<u64> = stats
        .row_groups
        .iter()
        .map(|group| group.row_count)
        .collect();
    assert_eq!(row_group_counts, vec![4, 4, 2]);
    for (group, expected_count) in stats.row_groups.iter().zip([4u64, 4, 2]) {
        assert_eq!(group.row_count, expected_count);
        for column in [
            "event_id",
            "occurred_at",
            "received_at",
            "event_type",
            "schema_version",
            "format_version",
            "customer_id",
            "external_id",
            "anonymous_id",
            "message_id",
            "source",
            "ingest_seq",
            "properties",
        ] {
            assert!(
                group.columns.contains_key(column),
                "missing stats for {column}"
            );
        }
    }
    for column in [
        "event_id",
        "occurred_at",
        "received_at",
        "event_type",
        "schema_version",
        "format_version",
        "customer_id",
        "external_id",
        "anonymous_id",
        "message_id",
        "source",
        "ingest_seq",
        "properties",
    ] {
        assert!(
            stats.columns.contains_key(column),
            "missing block stats for {column}"
        );
    }

    let occurred_min = events
        .iter()
        .map(|event| event.occurred_at.timestamp_micros())
        .min()
        .unwrap();
    let occurred_max = events
        .iter()
        .map(|event| event.occurred_at.timestamp_micros())
        .max()
        .unwrap();
    let occurred_stats = &stats.columns["occurred_at"];
    assert_eq!(occurred_stats.min, Some(json!(occurred_min)));
    assert_eq!(occurred_stats.max, Some(json!(occurred_max)));
    assert_eq!(occurred_stats.null_count, 0);

    let event_types: Vec<&str> = events
        .iter()
        .map(|event| event.event_type.as_str())
        .collect();
    let type_stats = &stats.columns["event_type"];
    assert_eq!(
        type_stats.min,
        Some(json!(event_types.iter().min().unwrap()))
    );
    assert_eq!(
        type_stats.max,
        Some(json!(event_types.iter().max().unwrap()))
    );

    let event_ids: Vec<String> = events
        .iter()
        .map(|event| hex::encode(event.event_id.as_uuid().as_bytes()))
        .collect();
    assert_eq!(
        stats.columns["event_id"].min,
        Some(json!(event_ids.iter().min().unwrap()))
    );
    assert_eq!(
        stats.columns["event_id"].max,
        Some(json!(event_ids.iter().max().unwrap()))
    );

    let external_nulls = events
        .iter()
        .filter(|event| event.subject.external_id.is_none())
        .count() as u64;
    assert_eq!(stats.columns["external_id"].null_count, external_nulls);
    assert_eq!(
        stats.columns["message_id"].null_count,
        events
            .iter()
            .filter(|event| event.message_id.is_none())
            .count() as u64
    );
    assert_eq!(
        stats.columns["ingest_seq"].null_count,
        events
            .iter()
            .filter(|event| event.ingest_seq.is_none())
            .count() as u64
    );

    let metadata = parse_metadata(&result.bytes);
    assert_eq!(metadata.num_row_groups(), 3);
    let footer_row_counts: Vec<i64> = metadata
        .row_groups()
        .iter()
        .map(|group| group.num_rows())
        .collect();
    assert_eq!(footer_row_counts, vec![4, 4, 2]);
    let total_uncompressed: i64 = metadata
        .row_groups()
        .iter()
        .map(|group| group.total_byte_size())
        .sum();
    assert!(total_uncompressed > 0);
    assert!(result.uncompressed_bytes > 0);
    assert_eq!(
        metadata.file_metadata().created_by().unwrap(),
        format!("open-engage-formats {}", env!("CARGO_PKG_VERSION"))
    );

    let key_values: BTreeMap<String, String> = metadata
        .file_metadata()
        .key_value_metadata()
        .unwrap()
        .iter()
        .map(|kv| (kv.key.clone(), kv.value.clone().unwrap_or_default()))
        .collect();
    assert!(key_values.contains_key("ARROW:schema"));
    assert_eq!(key_values["open_engage.format_version"], "1");
    assert_eq!(
        key_values["open_engage.writer_version"],
        env!("CARGO_PKG_VERSION")
    );
    assert_eq!(
        key_values["open_engage.schema_fingerprint"],
        hex::encode(result.schema_fingerprint)
    );
    assert_eq!(key_values["open_engage.codec"], "zstd");
    assert_eq!(key_values["open_engage.zstd_level"], "3");
    assert_eq!(key_values["open_engage.promoted_schema_version"], "0");
    assert_eq!(
        serde_json::from_str::<PromotedSchema>(&key_values["open_engage.promoted_schema"]).unwrap(),
        PromotedSchema::default()
    );
    assert_eq!(key_values["open_engage.row_count"], "10");
    assert_eq!(
        key_values["open_engage.uncompressed_bytes"],
        result.uncompressed_bytes.to_string()
    );
    assert_eq!(
        serde_json::from_str::<BlockStats>(&key_values["open_engage.stats"]).unwrap(),
        result.stats
    );
    assert_eq!(key_values["open_engage.checksum_algorithm"], "sha256");
    assert_eq!(key_values["open_engage.checksum_scope"], "whole_block");

    for group in metadata.row_groups() {
        for column in group.columns() {
            assert!(matches!(column.compression(), Compression::ZSTD(_)));
        }
    }

    let schema_desc = metadata.file_metadata().schema_descr();
    let occurred_index = schema_desc
        .columns()
        .iter()
        .position(|column| column.name() == "occurred_at")
        .unwrap();
    let schema_version_index = schema_desc
        .columns()
        .iter()
        .position(|column| column.name() == "schema_version")
        .unwrap();
    let external_index = schema_desc
        .columns()
        .iter()
        .position(|column| column.name() == "external_id")
        .unwrap();
    let group0 = &stats.row_groups[0];
    match metadata
        .row_group(0)
        .column(occurred_index)
        .statistics()
        .unwrap()
    {
        Statistics::Int64(typed) => {
            assert_eq!(
                Some(*typed.min_opt().unwrap()),
                group0.columns["occurred_at"].min.as_ref().unwrap().as_i64()
            );
            assert_eq!(
                Some(*typed.max_opt().unwrap()),
                group0.columns["occurred_at"].max.as_ref().unwrap().as_i64()
            );
        }
        other => panic!("unexpected occurred_at statistics: {other:?}"),
    }
    match metadata
        .row_group(0)
        .column(schema_version_index)
        .statistics()
        .unwrap()
    {
        Statistics::Int32(typed) => {
            assert_eq!(
                Some(*typed.min_opt().unwrap() as i64),
                group0.columns["schema_version"]
                    .min
                    .as_ref()
                    .unwrap()
                    .as_i64()
            );
            assert_eq!(
                Some(*typed.max_opt().unwrap() as i64),
                group0.columns["schema_version"]
                    .max
                    .as_ref()
                    .unwrap()
                    .as_i64()
            );
        }
        other => panic!("unexpected schema_version statistics: {other:?}"),
    }
    let external_stats = metadata
        .row_group(0)
        .column(external_index)
        .statistics()
        .unwrap();
    assert_eq!(
        external_stats.null_count_opt().unwrap_or(0),
        group0.columns["external_id"].null_count
    );

    let inspected = BlockCodecV1.inspect(&result.bytes).unwrap();
    assert_eq!(inspected.format_version, BLOCK_FORMAT_VERSION_V1);
    assert_eq!(inspected.writer_version, env!("CARGO_PKG_VERSION"));
    assert_eq!(inspected.codec, "zstd");
    assert_eq!(inspected.zstd_level, 3);
    assert_eq!(inspected.schema_fingerprint, result.schema_fingerprint);
    assert_eq!(inspected.row_count, result.row_count);
    assert_eq!(inspected.uncompressed_bytes, result.uncompressed_bytes);
    assert_eq!(inspected.stats, result.stats);
    assert_eq!(inspected.promoted_schema, PromotedSchema::default());
}

fn promoted_schema() -> PromotedSchema {
    PromotedSchema {
        version: 9,
        columns: vec![
            PromotedColumn {
                name: "promoted_plan".into(),
                path: vec!["plan".into()],
                data_type: PromotedType::Utf8,
            },
            PromotedColumn {
                name: "promoted_amount".into(),
                path: vec!["order".into(), "amount".into()],
                data_type: PromotedType::Int64,
            },
            PromotedColumn {
                name: "promoted_ratio".into(),
                path: vec!["order".into(), "ratio".into()],
                data_type: PromotedType::Float64,
            },
            PromotedColumn {
                name: "promoted_active".into(),
                path: vec!["active".into()],
                data_type: PromotedType::Bool,
            },
            PromotedColumn {
                name: "promoted_seen_at".into(),
                path: vec!["seen_at".into()],
                data_type: PromotedType::TimestampMicrosUtc,
            },
        ],
    }
}

fn promoted_event(index: u64, properties: Value) -> EventEnvelope {
    let mut event = sample_event(index);
    event.properties = props(properties);
    event
}

#[test]
fn promoted_columns_extract_types_nulls_and_invalid_counts() {
    let events = vec![
        promoted_event(
            0,
            json!({
                "plan": "pro",
                "order": {"amount": 42, "ratio": 1.5},
                "active": true,
                "seen_at": "2026-12-31T10:00:00Z",
            }),
        ),
        promoted_event(
            1,
            json!({
                "plan": null,
                "order": {"amount": null, "ratio": null},
                "active": null,
                "seen_at": null,
            }),
        ),
        promoted_event(
            2,
            json!({
                "plan": 7,
                "order": "not-an-object",
                "ratio": "x",
                "active": "yes",
                "seen_at": "not-a-time",
            }),
        ),
        promoted_event(
            3,
            json!({
                "plan": "free",
                "order": {"amount": 7, "ratio": 2},
                "active": false,
                "seen_at": "2026-12-31T10:00:00.000000123Z",
            }),
        ),
        promoted_event(4, json!({"order": {"ratio": -2.25}, "active": false})),
    ];
    let opts = BlockWriteOptions {
        row_group_rows: 3,
        promoted: promoted_schema(),
        ..BlockWriteOptions::default()
    };
    let result = BlockCodecV1
        .write(events.clone().into_iter().map(Ok), &opts)
        .unwrap();

    assert_eq!(
        result.stats.promoted_invalid_counts.get("promoted_plan"),
        Some(&2)
    );
    assert_eq!(
        result.stats.promoted_invalid_counts.get("promoted_amount"),
        Some(&2)
    );
    assert_eq!(
        result.stats.promoted_invalid_counts.get("promoted_ratio"),
        Some(&1)
    );
    assert_eq!(
        result.stats.promoted_invalid_counts.get("promoted_active"),
        Some(&1)
    );
    assert_eq!(
        result.stats.promoted_invalid_counts.get("promoted_seen_at"),
        Some(&3)
    );
    assert_eq!(result.stats.columns["promoted_plan"].null_count, 3);
    assert_eq!(result.stats.columns["promoted_amount"].null_count, 3);
    assert_eq!(result.stats.columns["promoted_ratio"].null_count, 2);
    assert_eq!(result.stats.columns["promoted_active"].null_count, 2);
    assert_eq!(result.stats.columns["promoted_seen_at"].null_count, 4);
    assert_eq!(result.stats.columns["promoted_amount"].min, Some(json!(7)));
    assert_eq!(result.stats.columns["promoted_amount"].max, Some(json!(42)));
    assert_eq!(
        result.stats.columns["promoted_ratio"].min,
        Some(json!(-2.25))
    );
    assert_eq!(result.stats.columns["promoted_ratio"].max, Some(json!(2.0)));
    assert_eq!(
        result.stats.columns["promoted_active"].min,
        Some(json!(false))
    );
    assert_eq!(
        result.stats.columns["promoted_active"].max,
        Some(json!(true))
    );
    assert_eq!(
        result.stats.columns["promoted_seen_at"].min,
        Some(json!(ts(0).timestamp_micros()))
    );
    assert_eq!(
        result.stats.columns["promoted_seen_at"].max,
        Some(json!(ts(0).timestamp_micros()))
    );

    let stream = BlockCodecV1
        .read(&result.bytes, &ColumnProjection::All, None)
        .unwrap();
    let schema = stream.schema().clone();
    let names: Vec<&str> = schema
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect();
    assert_eq!(
        &names[12..],
        &[
            "promoted_plan",
            "promoted_amount",
            "promoted_ratio",
            "promoted_active",
            "promoted_seen_at",
            "properties"
        ]
    );
    assert_eq!(schema.field(12).data_type(), &DataType::Utf8);
    assert_eq!(schema.field(13).data_type(), &DataType::Int64);
    assert_eq!(schema.field(14).data_type(), &DataType::Float64);
    assert_eq!(schema.field(15).data_type(), &DataType::Boolean);
    assert_eq!(
        schema.field(16).data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
    );
    for index in 12..17 {
        assert!(schema.field(index).is_nullable());
    }

    let batches = collect_batches(stream);
    let mut plan_values = Vec::new();
    let mut amount_values = Vec::new();
    let mut seen_values = Vec::new();
    let mut active_values = Vec::new();
    let mut ratio_values = Vec::new();
    for batch in &batches {
        let plan = column::<StringArray>(batch, "promoted_plan");
        let amount = column::<arrow_array::Int64Array>(batch, "promoted_amount");
        let ratio = column::<arrow_array::Float64Array>(batch, "promoted_ratio");
        let active = column::<arrow_array::BooleanArray>(batch, "promoted_active");
        let seen = column::<TimestampMicrosecondArray>(batch, "promoted_seen_at");
        for row in 0..batch.num_rows() {
            plan_values.push(optional(plan, row));
            amount_values.push(if amount.is_null(row) {
                None
            } else {
                Some(amount.value(row))
            });
            ratio_values.push(if ratio.is_null(row) {
                None
            } else {
                Some(ratio.value(row))
            });
            active_values.push(if active.is_null(row) {
                None
            } else {
                Some(active.value(row))
            });
            seen_values.push(if seen.is_null(row) {
                None
            } else {
                Some(seen.value(row))
            });
        }
    }
    assert_eq!(
        plan_values,
        vec![
            Some("pro".to_string()),
            None,
            None,
            Some("free".to_string()),
            None
        ]
    );
    assert_eq!(amount_values, vec![Some(42), None, None, Some(7), None]);
    assert_eq!(
        ratio_values,
        vec![Some(1.5), None, None, Some(2.0), Some(-2.25)]
    );
    assert_eq!(
        active_values,
        vec![Some(true), None, None, Some(false), Some(false)]
    );
    assert_eq!(
        seen_values,
        vec![Some(ts(0).timestamp_micros()), None, None, None, None]
    );

    let projected = collect_batches(
        BlockCodecV1
            .read(
                &result.bytes,
                &ColumnProjection::columns(["promoted_amount", "promoted_seen_at"]),
                None,
            )
            .unwrap(),
    );
    assert_eq!(
        projected[0]
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        vec!["promoted_amount", "promoted_seen_at"]
    );

    let metadata = parse_metadata(&result.bytes);
    let key_values: BTreeMap<String, String> = metadata
        .file_metadata()
        .key_value_metadata()
        .unwrap()
        .iter()
        .map(|kv| (kv.key.clone(), kv.value.clone().unwrap_or_default()))
        .collect();
    assert_eq!(key_values["open_engage.promoted_schema_version"], "9");
    assert_eq!(
        serde_json::from_str::<PromotedSchema>(&key_values["open_engage.promoted_schema"]).unwrap(),
        promoted_schema()
    );
    let inspected = BlockCodecV1.inspect(&result.bytes).unwrap();
    assert_eq!(inspected.promoted_schema, promoted_schema());
}

#[test]
fn write_options_and_bounds_are_enforced() {
    let base = BlockWriteOptions::default();
    assert_eq!(base.row_group_rows, 65_536);
    assert_eq!(base.zstd_level, 3);
    assert_eq!(base.max_block_bytes, 256 * 1024 * 1024);
    assert_eq!(base.max_uncompressed_bytes, 1024 * 1024 * 1024);
    assert_eq!(base.max_properties_bytes, 32 * 1024);

    let invalid_options = [
        BlockWriteOptions {
            row_group_rows: 0,
            ..base.clone()
        },
        BlockWriteOptions {
            zstd_level: 23,
            ..base.clone()
        },
        BlockWriteOptions {
            zstd_level: -131_073,
            ..base.clone()
        },
        BlockWriteOptions {
            max_block_bytes: 0,
            ..base.clone()
        },
        BlockWriteOptions {
            max_block_bytes: MAX_BLOCK_BYTES + 1,
            ..base.clone()
        },
        BlockWriteOptions {
            max_uncompressed_bytes: 0,
            ..base.clone()
        },
        BlockWriteOptions {
            max_rows: 0,
            ..base.clone()
        },
        BlockWriteOptions {
            max_properties_bytes: 0,
            ..base.clone()
        },
        BlockWriteOptions {
            max_properties_bytes: 32 * 1024 + 1,
            ..base.clone()
        },
        BlockWriteOptions {
            promoted: PromotedSchema {
                version: 1,
                columns: vec![PromotedColumn {
                    name: "not_promoted".into(),
                    path: vec!["x".into()],
                    data_type: PromotedType::Utf8,
                }],
            },
            ..base.clone()
        },
        BlockWriteOptions {
            promoted: PromotedSchema {
                version: 1,
                columns: vec![PromotedColumn {
                    name: "promoted_".into(),
                    path: vec!["x".into()],
                    data_type: PromotedType::Utf8,
                }],
            },
            ..base.clone()
        },
        BlockWriteOptions {
            promoted: PromotedSchema {
                version: 1,
                columns: vec![PromotedColumn {
                    name: "promoted_x".into(),
                    path: vec![],
                    data_type: PromotedType::Utf8,
                }],
            },
            ..base.clone()
        },
        BlockWriteOptions {
            promoted: PromotedSchema {
                version: 1,
                columns: vec![
                    PromotedColumn {
                        name: "promoted_x".into(),
                        path: vec!["a".into()],
                        data_type: PromotedType::Utf8,
                    },
                    PromotedColumn {
                        name: "promoted_x".into(),
                        path: vec!["b".into()],
                        data_type: PromotedType::Utf8,
                    },
                ],
            },
            ..base.clone()
        },
    ];
    for options in invalid_options {
        let result = BlockCodecV1.write(std::iter::empty(), &options);
        assert!(
            matches!(result, Err(CodecError::InvalidOptions(_))),
            "expected InvalidOptions, got {result:?}"
        );
    }

    assert_eq!(
        BlockCodecV1.write(std::iter::empty(), &base),
        Err(CodecError::EmptyBlock)
    );

    let too_many_rows = BlockWriteOptions {
        max_rows: 2,
        ..base.clone()
    };
    assert_eq!(
        write_result_for_bounds(3, &too_many_rows),
        Err(CodecError::RowLimitExceeded { max: 2 })
    );
    assert_eq!(
        CodecError::RowLimitExceeded { max: 2 }.code(),
        "row_limit_exceeded"
    );

    let tiny_block = BlockWriteOptions {
        max_block_bytes: 64,
        ..base.clone()
    };
    assert_eq!(
        write_result_for_bounds(4, &tiny_block),
        Err(CodecError::MemoryLimitExceeded { limit: 64 })
    );

    let tiny_uncompressed = BlockWriteOptions {
        max_uncompressed_bytes: 64,
        ..base.clone()
    };
    assert_eq!(
        write_result_for_bounds(4, &tiny_uncompressed),
        Err(CodecError::MemoryLimitExceeded { limit: 64 })
    );

    let tight_properties = BlockWriteOptions {
        max_properties_bytes: 8,
        ..base.clone()
    };
    match write_result_for_bounds(1, &tight_properties) {
        Err(CodecError::InvalidEvent { code, .. }) => assert_eq!(code, "payload_too_large"),
        other => panic!("expected InvalidEvent payload_too_large, got {other:?}"),
    }

    let huge_properties = sample_event(1);
    let huge = EventEnvelope {
        properties: canonicalize(&json!({"blob": "x".repeat(33_000)})).unwrap(),
        ..huge_properties
    };
    match BlockCodecV1.write(std::iter::once(Ok(huge)), &base) {
        Err(CodecError::InvalidEvent { code, .. }) => assert_eq!(code, "payload_too_large"),
        other => panic!("expected payload_too_large, got {other:?}"),
    }

    let non_object = EventEnvelope {
        properties: canonicalize(&json!("not an object")).unwrap(),
        ..sample_event(2)
    };
    match BlockCodecV1.write(std::iter::once(Ok(non_object)), &base) {
        Err(CodecError::InvalidEvent { code, .. }) => assert_eq!(code, "validation_failed"),
        other => panic!("expected validation_failed, got {other:?}"),
    }

    let sub_micro = EventEnvelope {
        occurred_at: ts(0).with_nanosecond(123).unwrap(),
        ..sample_event(3)
    };
    match BlockCodecV1.write(std::iter::once(Ok(sub_micro)), &base) {
        Err(CodecError::InvalidEvent { code, .. }) => {
            assert_eq!(code, "invalid_timestamp_precision")
        }
        other => panic!("expected invalid_timestamp_precision, got {other:?}"),
    }

    let iterator_error =
        BlockCodecV1.write(std::iter::once(Err(CodecError::ChecksumMismatch)), &base);
    assert_eq!(iterator_error, Err(CodecError::ChecksumMismatch));

    let grouping = BlockWriteOptions {
        row_group_rows: 3,
        ..base
    };
    let result = write_sample(7, &grouping);
    assert_eq!(
        result
            .stats
            .row_groups
            .iter()
            .map(|group| group.row_count)
            .collect::<Vec<_>>(),
        vec![3, 3, 1]
    );
}

fn write_result_for_bounds(
    count: u64,
    opts: &BlockWriteOptions,
) -> Result<open_engage_formats::BlockWriteResult, CodecError> {
    BlockCodecV1.write((0..count).map(|index| Ok(sample_event(index))), opts)
}

#[test]
fn streaming_reader_is_bounded_and_cancellable() {
    let opts = BlockWriteOptions {
        row_group_rows: 4,
        ..BlockWriteOptions::default()
    };
    let result = write_sample(12, &opts);

    let read_options = BlockReadOptions {
        batch_rows: 3,
        ..BlockReadOptions::default()
    };
    let stream = BlockCodecV1
        .read_with_options(&result.bytes, &ColumnProjection::All, None, &read_options)
        .unwrap();
    assert_eq!(stream.total_row_groups(), 3);
    assert_eq!(stream.selected_row_groups(), &[0, 1, 2]);
    assert_eq!(stream.pruned_row_groups(), 0);
    let batches = collect_batches(stream);
    assert!(batches.iter().all(|batch| batch.num_rows() <= 3));
    assert!(batches.iter().all(|batch| batch.num_rows() > 0));
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 12);

    let limited = BlockReadOptions {
        batch_rows: 2,
        max_rows: Some(4),
        ..BlockReadOptions::default()
    };
    let limited_batches = collect_batches(
        BlockCodecV1
            .read_with_options(&result.bytes, &ColumnProjection::All, None, &limited)
            .unwrap(),
    );
    assert_eq!(
        limited_batches
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        4
    );

    let zero_rows = BlockReadOptions {
        max_rows: Some(0),
        ..BlockReadOptions::default()
    };
    let zero_batches = collect_batches(
        BlockCodecV1
            .read_with_options(&result.bytes, &ColumnProjection::All, None, &zero_rows)
            .unwrap(),
    );
    assert_eq!(
        zero_batches
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        0
    );

    let compressed_limit = BlockReadOptions {
        max_compressed_bytes: result.bytes.len() - 1,
        ..BlockReadOptions::default()
    };
    assert_eq!(
        BlockCodecV1
            .read_with_options(
                &result.bytes,
                &ColumnProjection::All,
                None,
                &compressed_limit
            )
            .err(),
        Some(CodecError::MemoryLimitExceeded {
            limit: result.bytes.len() - 1
        })
    );

    let uncompressed_limit = BlockReadOptions {
        max_uncompressed_bytes: (result.uncompressed_bytes as usize).saturating_sub(1),
        ..BlockReadOptions::default()
    };
    assert!(matches!(
        BlockCodecV1.read_with_options(
            &result.bytes,
            &ColumnProjection::All,
            None,
            &uncompressed_limit
        ),
        Err(CodecError::MemoryLimitExceeded { .. })
    ));

    for bad in [
        BlockReadOptions {
            batch_rows: 0,
            ..BlockReadOptions::default()
        },
        BlockReadOptions {
            max_uncompressed_bytes: 0,
            ..BlockReadOptions::default()
        },
        BlockReadOptions {
            max_compressed_bytes: 0,
            ..BlockReadOptions::default()
        },
    ] {
        assert!(matches!(
            BlockCodecV1.read_with_options(&result.bytes, &ColumnProjection::All, None, &bad),
            Err(CodecError::InvalidOptions(_))
        ));
    }

    let token = CancellationToken::new();
    token.cancel();
    let cancelled = BlockReadOptions {
        cancellation: token,
        ..BlockReadOptions::default()
    };
    assert_eq!(
        BlockCodecV1
            .read_with_options(&result.bytes, &ColumnProjection::All, None, &cancelled)
            .err(),
        Some(CodecError::Cancelled)
    );

    let mid_token = CancellationToken::new();
    let mid_options = BlockReadOptions {
        batch_rows: 2,
        cancellation: mid_token.clone(),
        ..BlockReadOptions::default()
    };
    let mut mid_stream = BlockCodecV1
        .read_with_options(&result.bytes, &ColumnProjection::All, None, &mid_options)
        .unwrap();
    let first = mid_stream.next().unwrap().unwrap();
    assert_eq!(first.num_rows(), 2);
    mid_token.cancel();
    assert!(matches!(
        mid_stream.next(),
        Some(Err(CodecError::Cancelled))
    ));
    assert!(mid_stream.next().is_none());
    assert_eq!(CodecError::Cancelled.code(), "cancelled");
}

#[test]
fn predicate_pushdown_prunes_row_groups() {
    let opts = BlockWriteOptions {
        row_group_rows: 3,
        ..BlockWriteOptions::default()
    };
    let events: Vec<EventEnvelope> = (0..12).map(sample_event).collect();
    let result = BlockCodecV1
        .write(events.into_iter().map(Ok), &opts)
        .unwrap();

    let lower = json!(event_at(3).timestamp_micros());
    let upper = json!(event_at(5).timestamp_micros());
    let predicate = BlockPredicate::range("occurred_at", lower.clone(), upper.clone());
    let stream = BlockCodecV1
        .read(
            &result.bytes,
            &ColumnProjection::columns(["event_id"]),
            Some(&predicate),
        )
        .unwrap();
    assert_eq!(stream.total_row_groups(), 4);
    assert_eq!(stream.selected_row_groups(), &[1]);
    assert_eq!(stream.pruned_row_groups(), 3);
    let batches = collect_batches(stream);
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
    for batch in &batches {
        assert_eq!(batch.num_columns(), 1);
        assert_eq!(batch.schema().field(0).name(), "event_id");
    }

    let eq = BlockPredicate::eq("occurred_at", lower.clone());
    let eq_stream = BlockCodecV1
        .read(&result.bytes, &ColumnProjection::All, Some(&eq))
        .unwrap();
    assert_eq!(eq_stream.selected_row_groups(), &[1]);
    let eq_batches = collect_batches(eq_stream);
    assert_eq!(
        eq_batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
        3
    );

    let none = BlockPredicate::range(
        "occurred_at",
        json!(event_at(100).timestamp_micros()),
        json!(event_at(200).timestamp_micros()),
    );
    let empty_stream = BlockCodecV1
        .read(
            &result.bytes,
            &ColumnProjection::columns(["event_id"]),
            Some(&none),
        )
        .unwrap();
    assert!(empty_stream.selected_row_groups().is_empty());
    assert_eq!(empty_stream.pruned_row_groups(), 4);
    assert!(collect_batches(empty_stream).is_empty());

    let all = BlockPredicate::range(
        "occurred_at",
        json!(event_at(-1).timestamp_micros()),
        json!(event_at(50).timestamp_micros()),
    );
    let all_stream = BlockCodecV1
        .read(&result.bytes, &ColumnProjection::All, Some(&all))
        .unwrap();
    assert_eq!(all_stream.selected_row_groups(), &[0, 1, 2, 3]);

    let missing = BlockCodecV1
        .read(
            &result.bytes,
            &ColumnProjection::All,
            Some(&BlockPredicate::eq("does_not_exist", json!(1))),
        )
        .err();
    assert_eq!(
        missing,
        Some(CodecError::MissingColumn {
            column: "does_not_exist".to_string()
        })
    );

    let bad_type = BlockCodecV1
        .read(
            &result.bytes,
            &ColumnProjection::All,
            Some(&BlockPredicate::eq("occurred_at", json!("not-a-number"))),
        )
        .err();
    assert!(matches!(bad_type, Some(CodecError::InvalidOptions(_))));

    let bad_bound = BlockCodecV1
        .read(
            &result.bytes,
            &ColumnProjection::All,
            Some(&BlockPredicate {
                column: "occurred_at".into(),
                min: Some(json!(10)),
                max: Some(json!(5)),
            }),
        )
        .err();
    assert!(matches!(bad_bound, Some(CodecError::InvalidOptions(_))));
}

fn bounds_fragment(column: &open_engage_formats::ColumnStats) -> String {
    format!(
        r#""min":{},"max":{}"#,
        serde_json::to_string(&column.min).unwrap(),
        serde_json::to_string(&column.max).unwrap()
    )
}

fn replace_substring_nth(
    bytes: &[u8],
    expected: &str,
    replacement: &str,
    occurrence: usize,
) -> Vec<u8> {
    assert_eq!(expected.len(), replacement.len());
    let start = metadata_start(bytes);
    let mut seen = 0usize;
    let mut relative = None;
    for index in 0..=bytes[start..].len().saturating_sub(expected.len()) {
        if bytes[start + index..].starts_with(expected.as_bytes()) {
            if seen == occurrence {
                relative = Some(index);
                break;
            }
            seen += 1;
        }
    }
    let index = relative.unwrap_or_else(|| panic!("missing substring occurrence {occurrence}"));
    let absolute = start + index;
    let mut out = bytes.to_vec();
    out[absolute..absolute + replacement.len()].copy_from_slice(replacement.as_bytes());
    out
}

fn padded_null_bounds(expected_len: usize) -> String {
    let mut replacement = r#""min":null,"max":null"#.to_string();
    assert!(
        expected_len >= replacement.len(),
        "expected substring too short for null bounds: {expected_len}"
    );
    replacement.push_str(&" ".repeat(expected_len - replacement.len()));
    replacement
}

#[test]
fn stats_contract_rejects_bounds_for_all_null_nullable_columns() {
    let opts = BlockWriteOptions {
        row_group_rows: 4,
        ..BlockWriteOptions::default()
    };
    let event = sample_event(3);
    assert!(event.subject.customer_id.is_none());
    let result = BlockCodecV1
        .write(std::iter::once(Ok(event)), &opts)
        .unwrap();
    let expected = bounds_fragment(&result.stats.columns["customer_id"]);
    assert_eq!(expected, r#""min":null,"max":null"#);

    let replacement = r#""min":"","max":""    "#;
    assert_eq!(expected.len(), replacement.len());
    for occurrence in 0..2 {
        let tampered =
            replace_substring_nth(&result.bytes, &expected, replacement, occurrence);
        assert!(
            matches!(
                BlockCodecV1.inspect(&tampered),
                Err(CodecError::CorruptMetadata(_))
            ),
            "bounds on all-null nullable column must be rejected at occurrence {occurrence}"
        );
    }
}

#[test]
fn stats_contract_rejects_missing_bounds_for_non_nullable_columns() {
    let opts = BlockWriteOptions {
        row_group_rows: 4,
        ..BlockWriteOptions::default()
    };
    let event = sample_event(0);
    let result = BlockCodecV1
        .write(std::iter::once(Ok(event)), &opts)
        .unwrap();
    for column in ["event_id", "occurred_at", "event_type", "source", "properties"] {
        let expected = bounds_fragment(&result.stats.columns[column]);
        let replacement = padded_null_bounds(expected.len());
        for occurrence in 0..2 {
            let tampered =
                replace_substring_nth(&result.bytes, &expected, &replacement, occurrence);
            assert!(
                matches!(
                    BlockCodecV1.inspect(&tampered),
                    Err(CodecError::CorruptMetadata(_))
                ),
                "missing bounds for non-nullable {column} must be rejected at occurrence {occurrence}"
            );
        }
    }
}

#[test]
fn stats_contract_rejects_row_group_tampering() {
    let opts = BlockWriteOptions {
        row_group_rows: 4,
        ..BlockWriteOptions::default()
    };
    let events: Vec<EventEnvelope> = (0..10).map(sample_event).collect();
    let result = BlockCodecV1
        .write(events.into_iter().map(Ok), &opts)
        .unwrap();
    let group = &result.stats.row_groups[0];
    let column = &group.columns["occurred_at"];
    let expected = bounds_fragment(column);
    let min = serde_json::to_string(&column.min).unwrap();
    let max = serde_json::to_string(&column.max).unwrap();
    let swapped = format!(r#""min":{max},"max":{min}"#);
    assert_eq!(expected.len(), swapped.len());
    let tampered = replace_substring_nth(&result.bytes, &expected, &swapped, 0);
    assert!(matches!(
        BlockCodecV1.inspect(&tampered),
        Err(CodecError::CorruptMetadata(_))
    ));

    let block_column = &result.stats.columns["occurred_at"];
    let expected_block = bounds_fragment(block_column);
    let nulled = padded_null_bounds(expected_block.len());
    let block_index = 0;
    // Find block-level occurrence after row-group occurrences by replacing from the end.
    let tampered = replace_last_substring(&result.bytes, &expected_block, &nulled);
    assert!(block_index == 0);
    assert!(matches!(
        BlockCodecV1.inspect(&tampered),
        Err(CodecError::CorruptMetadata(_))
    ));
}

fn replace_last_substring(bytes: &[u8], expected: &str, replacement: &str) -> Vec<u8> {
    assert_eq!(expected.len(), replacement.len());
    let start = metadata_start(bytes);
    let mut found = None;
    for index in 0..=bytes[start..].len().saturating_sub(expected.len()) {
        if bytes[start + index..].starts_with(expected.as_bytes()) {
            found = Some(start + index);
        }
    }
    let absolute = found.expect("missing substring");
    let mut out = bytes.to_vec();
    out[absolute..absolute + replacement.len()].copy_from_slice(replacement.as_bytes());
    out
}

#[test]
fn inspect_with_options_honors_limits_and_cancellation() {
    let result = write_sample(4, &BlockWriteOptions::default());
    let inspected = BlockCodecV1
        .inspect_with_options(&result.bytes, &BlockReadOptions::default())
        .unwrap();
    assert_eq!(inspected.stats, result.stats);

    let compressed = BlockReadOptions {
        max_compressed_bytes: result.bytes.len() - 1,
        ..BlockReadOptions::default()
    };
    assert_eq!(
        BlockCodecV1
            .inspect_with_options(&result.bytes, &compressed)
            .err(),
        Some(CodecError::MemoryLimitExceeded {
            limit: result.bytes.len() - 1
        })
    );

    let uncompressed = BlockReadOptions {
        max_uncompressed_bytes: (result.uncompressed_bytes as usize).saturating_sub(1),
        ..BlockReadOptions::default()
    };
    assert!(matches!(
        BlockCodecV1.inspect_with_options(&result.bytes, &uncompressed),
        Err(CodecError::MemoryLimitExceeded { .. })
    ));

    let token = CancellationToken::new();
    token.cancel();
    let cancelled = BlockReadOptions {
        cancellation: token,
        ..BlockReadOptions::default()
    };
    assert_eq!(
        BlockCodecV1
            .inspect_with_options(&result.bytes, &cancelled)
            .err(),
        Some(CodecError::Cancelled)
    );
    let invalid = BlockReadOptions {
        batch_rows: 0,
        ..BlockReadOptions::default()
    };
    assert!(matches!(
        BlockCodecV1.inspect_with_options(&result.bytes, &invalid),
        Err(CodecError::InvalidOptions(_))
    ));
}
