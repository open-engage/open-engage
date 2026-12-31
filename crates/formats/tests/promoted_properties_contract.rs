//! RED tests for FMT-004 promoted property columns and reader schema evolution.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;

use arrow_array::{
    Array, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use arrow_schema::DataType;
use chrono::{DateTime, TimeZone, Utc};
use open_engage_domain::{
    canonicalize, CanonicalJson, CustomerId, EventEnvelope, EventId, EventSource, EventType,
    IngestSeq, MessageId, SubjectRef,
};
use open_engage_formats::{
    resolve_promoted_schema, BlockCodec, BlockCodecV1, BlockMetadata, BlockPredicate,
    BlockReadOptions, BlockStream, BlockWriteOptions, CodecError, ColumnProjection, PromotedColumn,
    PromotedPropertyDef, PromotedSchema, PromotedType, MAX_PROMOTED_COLUMNS,
    MAX_PROMOTED_PATH_CHARS, MAX_PROMOTED_PATH_DEPTH, MAX_PROMOTED_POSITION, MAX_PROMOTED_VERSION,
};
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

fn event_id_for(index: u64) -> EventId {
    EventId::try_new(&format!("019b7f4e-2f3a-7c8b-9a10-{index:012x}")).unwrap()
}

fn ts(sec: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 31, 10, 0, 0)
        .single()
        .unwrap()
        + chrono::Duration::seconds(i64::from(sec))
}

fn props(value: Value) -> CanonicalJson {
    canonicalize(&value).unwrap()
}

fn event_at(event_type: &str, index: u64, properties: Value) -> EventEnvelope {
    EventEnvelope {
        event_id: event_id_for(index),
        occurred_at: ts(index as u32),
        received_at: ts(index as u32 + 100),
        event_type: EventType::try_new(event_type).unwrap(),
        subject: SubjectRef {
            customer_id: Some(CustomerId::try_new(format!("cust-{index}")).unwrap()),
            external_id: None,
            anonymous_id: None,
        },
        message_id: Some(MessageId::try_new(format!("msg-{index}")).unwrap()),
        schema_version: 1,
        format_version: 1,
        properties: props(properties),
        source: EventSource::Http,
        ingest_seq: Some(IngestSeq(index as i64)),
    }
}

fn def(
    event_type: &str,
    name: &str,
    path: &[&str],
    data_type: PromotedType,
    version: u32,
    position: u32,
    active: bool,
) -> PromotedPropertyDef {
    PromotedPropertyDef {
        event_type: event_type.to_string(),
        name: name.to_string(),
        path: path.iter().map(|segment| segment.to_string()).collect(),
        data_type,
        version,
        position,
        active,
    }
}

fn collect_batches(stream: BlockStream) -> Vec<RecordBatch> {
    stream.map(|batch| batch.unwrap()).collect()
}

fn column<'a, T: 'static>(batch: &'a RecordBatch, name: &str) -> &'a T {
    let index = batch
        .schema()
        .fields()
        .iter()
        .position(|field| field.name() == name)
        .unwrap_or_else(|| panic!("missing column {name}"));
    batch
        .column(index)
        .as_any()
        .downcast_ref::<T>()
        .unwrap_or_else(|| panic!("column {name} is not {}", std::any::type_name::<T>()))
}

fn footer_metadata(bytes: &[u8]) -> ParquetMetaData {
    let owned = bytes::Bytes::copy_from_slice(bytes);
    ParquetMetaDataReader::new()
        .parse_and_finish(&owned)
        .unwrap()
}

fn key_values(bytes: &[u8]) -> BTreeMap<String, String> {
    footer_metadata(bytes)
        .file_metadata()
        .key_value_metadata()
        .unwrap()
        .iter()
        .map(|kv| (kv.key.clone(), kv.value.clone().unwrap_or_default()))
        .collect()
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
    let search_end = (search_start + expected.len() + 16).min(bytes.len());
    let relative = bytes[search_start..search_end]
        .windows(expected.len())
        .position(|window| window == expected)
        .unwrap_or_else(|| panic!("missing value for footer key {key}"));
    let start = search_start + relative;
    let mut out = bytes.to_vec();
    out[start..start + replacement.len()].copy_from_slice(replacement);
    out
}

fn sha256(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

fn row_strings(batch: &RecordBatch, name: &str) -> Vec<Option<String>> {
    let array = column::<StringArray>(batch, name);
    (0..batch.num_rows())
        .map(|row| {
            if array.is_null(row) {
                None
            } else {
                Some(array.value(row).to_string())
            }
        })
        .collect()
}

fn row_values<T: 'static + Copy, F>(batch: &RecordBatch, read: F) -> Vec<Option<T>>
where
    F: Fn(&RecordBatch, usize) -> Option<T>,
{
    (0..batch.num_rows()).map(|row| read(batch, row)).collect()
}

#[test]
fn promoted_property_def_validation_enforces_bounds_and_names() {
    let valid = def(
        "*",
        "promoted_plan",
        &["plan"],
        PromotedType::Utf8,
        1,
        0,
        true,
    );
    valid.validate().unwrap();
    for (data_type, db_name) in [
        (PromotedType::Utf8, "utf8"),
        (PromotedType::Int64, "int64"),
        (PromotedType::Float64, "float64"),
        (PromotedType::Bool, "bool"),
        (PromotedType::TimestampMicrosUtc, "timestamp_micros_utc"),
    ] {
        assert_eq!(data_type.db_name(), db_name);
        assert_eq!(PromotedType::from_db_name(db_name), Some(data_type));
    }
    assert_eq!(PromotedType::from_db_name("unknown"), None);

    let too_long_event_type = "a".repeat(101);
    let too_long_name = format!("promoted_{}", "x".repeat(100));
    let too_long_segment = "s".repeat(129);
    let too_wide_path = vec!["a".repeat(120); 5];
    let deep_path: Vec<&str> = vec!["a"; MAX_PROMOTED_PATH_DEPTH + 1];

    let invalid: Vec<(PromotedPropertyDef, &str, &str)> = vec![
        (
            PromotedPropertyDef {
                event_type: String::new(),
                ..valid.clone()
            },
            "event_type",
            "promoted.invalid_event_type",
        ),
        (
            PromotedPropertyDef {
                event_type: "OrderCompleted".to_string(),
                ..valid.clone()
            },
            "event_type",
            "promoted.invalid_event_type",
        ),
        (
            PromotedPropertyDef {
                event_type: "**".to_string(),
                ..valid.clone()
            },
            "event_type",
            "promoted.invalid_event_type",
        ),
        (
            PromotedPropertyDef {
                event_type: too_long_event_type,
                ..valid.clone()
            },
            "event_type",
            "promoted.invalid_event_type",
        ),
        (
            PromotedPropertyDef {
                name: "plan".to_string(),
                ..valid.clone()
            },
            "column_name",
            "promoted.invalid_column_name",
        ),
        (
            PromotedPropertyDef {
                name: "promoted_".to_string(),
                ..valid.clone()
            },
            "column_name",
            "promoted.invalid_column_name",
        ),
        (
            PromotedPropertyDef {
                name: "promoted_Plan".to_string(),
                ..valid.clone()
            },
            "column_name",
            "promoted.invalid_column_name",
        ),
        (
            PromotedPropertyDef {
                name: too_long_name,
                ..valid.clone()
            },
            "column_name",
            "promoted.invalid_column_name",
        ),
        (
            PromotedPropertyDef {
                path: Vec::new(),
                ..valid.clone()
            },
            "path",
            "promoted.invalid_path",
        ),
        (
            PromotedPropertyDef {
                path: vec![String::new()],
                ..valid.clone()
            },
            "path",
            "promoted.invalid_path",
        ),
        (
            PromotedPropertyDef {
                path: deep_path.into_iter().map(str::to_string).collect(),
                ..valid.clone()
            },
            "path",
            "promoted.invalid_path",
        ),
        (
            PromotedPropertyDef {
                path: vec![too_long_segment],
                ..valid.clone()
            },
            "path",
            "promoted.invalid_path",
        ),
        (
            PromotedPropertyDef {
                path: too_wide_path,
                ..valid.clone()
            },
            "path",
            "promoted.invalid_path",
        ),
        (
            PromotedPropertyDef {
                version: 0,
                ..valid.clone()
            },
            "version",
            "promoted.invalid_version",
        ),
        (
            PromotedPropertyDef {
                version: MAX_PROMOTED_VERSION + 1,
                ..valid.clone()
            },
            "version",
            "promoted.invalid_version",
        ),
        (
            PromotedPropertyDef {
                position: MAX_PROMOTED_POSITION + 1,
                ..valid.clone()
            },
            "position",
            "promoted.invalid_position",
        ),
    ];
    for (candidate, field, code) in invalid {
        let error = candidate.validate().unwrap_err();
        assert_eq!(error.field(), field, "{candidate:?}");
        assert_eq!(error.code(), code, "{candidate:?}");
        assert_eq!(error.to_string(), format!("invalid {field}: {code}"));
    }
    assert_eq!(MAX_PROMOTED_PATH_CHARS, 512);
}

#[test]
fn pure_registry_resolves_ordered_event_scoped_versioned_schema() {
    let defs = vec![
        def(
            "*",
            "promoted_plan",
            &["plan"],
            PromotedType::Utf8,
            1,
            2,
            true,
        ),
        def(
            "order_completed",
            "promoted_amount",
            &["order", "amount"],
            PromotedType::Int64,
            2,
            1,
            true,
        ),
        def(
            "page_view",
            "promoted_ratio",
            &["ratio"],
            PromotedType::Float64,
            3,
            0,
            true,
        ),
        def(
            "order_completed",
            "promoted_inactive",
            &["inactive"],
            PromotedType::Bool,
            1,
            0,
            false,
        ),
        def(
            "order_completed",
            "promoted_late",
            &["late"],
            PromotedType::Bool,
            4,
            3,
            true,
        ),
    ];

    let latest = resolve_promoted_schema("order_completed", &defs, None).unwrap();
    assert_eq!(latest.version, 4);
    assert_eq!(
        latest
            .columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>(),
        vec!["promoted_amount", "promoted_plan", "promoted_late"]
    );
    assert_eq!(
        latest.columns[0],
        PromotedColumn {
            name: "promoted_amount".to_string(),
            path: vec!["order".to_string(), "amount".to_string()],
            data_type: PromotedType::Int64,
        }
    );

    let versioned = resolve_promoted_schema("order_completed", &defs, Some(2)).unwrap();
    assert_eq!(versioned.version, 2);
    assert_eq!(
        versioned
            .columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>(),
        vec!["promoted_amount", "promoted_plan"]
    );

    let page = resolve_promoted_schema("page_view", &defs, None).unwrap();
    assert_eq!(page.version, 3);
    assert_eq!(
        page.columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>(),
        vec!["promoted_ratio", "promoted_plan"]
    );

    let only_wildcard = resolve_promoted_schema("unknown_type", &defs, None).unwrap();
    assert_eq!(only_wildcard.version, 1);
    assert_eq!(only_wildcard.columns.len(), 1);
    assert_eq!(only_wildcard.columns[0].name, "promoted_plan");

    let empty = resolve_promoted_schema("order_completed", &defs, Some(0)).unwrap();
    assert_eq!(empty, PromotedSchema::default());

    let no_defs = resolve_promoted_schema("order_completed", &[], None).unwrap();
    assert_eq!(no_defs, PromotedSchema::default());

    let duplicate_columns = vec![
        def("*", "promoted_x", &["a"], PromotedType::Utf8, 1, 0, true),
        def(
            "order_completed",
            "promoted_x",
            &["b"],
            PromotedType::Utf8,
            1,
            1,
            true,
        ),
    ];
    let error = resolve_promoted_schema("order_completed", &duplicate_columns, None).unwrap_err();
    assert_eq!(error.code(), "promoted.duplicate_column");

    let duplicate_paths = vec![
        def("*", "promoted_x", &["a"], PromotedType::Utf8, 1, 0, true),
        def(
            "order_completed",
            "promoted_y",
            &["a"],
            PromotedType::Utf8,
            1,
            1,
            true,
        ),
    ];
    let error = resolve_promoted_schema("order_completed", &duplicate_paths, None).unwrap_err();
    assert_eq!(error.code(), "promoted.duplicate_path");

    let mut too_many = Vec::new();
    for index in 0..=MAX_PROMOTED_COLUMNS {
        too_many.push(def(
            "*",
            &format!("promoted_{index}"),
            &[&format!("p{index}")],
            PromotedType::Utf8,
            1,
            index as u32,
            true,
        ));
    }
    let error = resolve_promoted_schema("order_completed", &too_many, None).unwrap_err();
    assert_eq!(error.code(), "promoted.too_many_columns");

    let invalid_event_type = resolve_promoted_schema("Bad-Type", &defs, None).unwrap_err();
    assert_eq!(invalid_event_type.code(), "promoted.invalid_event_type");

    for invalid_version in [MAX_PROMOTED_VERSION + 1, u32::MAX] {
        let error =
            resolve_promoted_schema("order_completed", &defs, Some(invalid_version)).unwrap_err();
        assert_eq!(error.field(), "version");
        assert_eq!(error.code(), "promoted.invalid_version");
        assert_eq!(
            error.to_string(),
            "invalid version: promoted.invalid_version"
        );
    }
}

#[test]
fn seal_extracts_registry_defs_with_event_scope_and_preserves_properties() {
    let defs = vec![
        def(
            "*",
            "promoted_plan",
            &["plan"],
            PromotedType::Utf8,
            1,
            0,
            true,
        ),
        def(
            "order_completed",
            "promoted_amount",
            &["order", "amount"],
            PromotedType::Int64,
            2,
            1,
            true,
        ),
        def(
            "page_view",
            "promoted_ratio",
            &["ratio"],
            PromotedType::Float64,
            2,
            2,
            true,
        ),
        def(
            "order_completed",
            "promoted_inactive",
            &["inactive"],
            PromotedType::Bool,
            1,
            3,
            false,
        ),
    ];
    let events = vec![
        event_at(
            "order_completed",
            0,
            json!({"plan": "pro", "order": {"amount": 42}, "inactive": true, "ratio": 1.5}),
        ),
        event_at(
            "order_completed",
            1,
            json!({"plan": null, "order": {"amount": null}}),
        ),
        event_at(
            "order_completed",
            2,
            json!({"plan": 7, "order": "not-an-object"}),
        ),
        event_at("order_completed", 3, json!({"plan": "free"})),
        event_at(
            "page_view",
            4,
            json!({"plan": "view", "ratio": 2.5, "order": {"amount": 9}}),
        ),
        event_at(
            "page_view",
            5,
            json!({"ratio": "not-a-number", "extra": {"nested": [1, 2, 3]}}),
        ),
    ];
    let expected_properties: Vec<Vec<u8>> = events
        .iter()
        .map(|event| event.properties.as_bytes().to_vec())
        .collect();

    let opts = BlockWriteOptions {
        row_group_rows: 2,
        promoted_definitions: defs.clone(),
        ..BlockWriteOptions::default()
    };
    let result = BlockCodecV1
        .write(events.clone().into_iter().map(Ok), &opts)
        .unwrap();
    let inspected = BlockCodecV1.inspect(&result.bytes).unwrap();
    assert_eq!(inspected.promoted_version, 2);
    assert_eq!(inspected.promoted_schema.version, 2);
    assert_eq!(
        inspected
            .promoted_schema
            .columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>(),
        vec!["promoted_plan", "promoted_amount", "promoted_ratio"]
    );
    assert_eq!(inspected.schema_fingerprint, result.schema_fingerprint);

    let metadata = key_values(&result.bytes);
    assert_eq!(metadata["open_engage.promoted_version"], "2");
    assert_eq!(metadata["open_engage.promoted_schema_version"], "2");
    assert_eq!(
        serde_json::from_str::<PromotedSchema>(&metadata["open_engage.promoted_schema"]).unwrap(),
        inspected.promoted_schema
    );

    assert_eq!(
        result.stats.promoted_invalid_counts,
        BTreeMap::from([
            ("promoted_plan".to_string(), 2),
            ("promoted_amount".to_string(), 2),
            ("promoted_ratio".to_string(), 1),
        ])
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
            "properties"
        ]
    );
    assert_eq!(schema.field(12).data_type(), &DataType::Utf8);
    assert_eq!(schema.field(13).data_type(), &DataType::Int64);
    assert_eq!(schema.field(14).data_type(), &DataType::Float64);
    for index in 12..15 {
        assert!(schema.field(index).is_nullable());
    }
    let batches = collect_batches(stream);
    let mut plans = Vec::new();
    let mut amounts = Vec::new();
    let mut ratios = Vec::new();
    let mut properties = Vec::new();
    for batch in &batches {
        plans.extend(row_strings(batch, "promoted_plan"));
        let amount = column::<Int64Array>(batch, "promoted_amount");
        amounts.extend(row_values(batch, |_, row| {
            (!amount.is_null(row)).then(|| amount.value(row))
        }));
        let ratio = column::<Float64Array>(batch, "promoted_ratio");
        ratios.extend(row_values(batch, |_, row| {
            (!ratio.is_null(row)).then(|| ratio.value(row))
        }));
        let raw = column::<StringArray>(batch, "properties");
        properties.extend((0..batch.num_rows()).map(|row| raw.value(row).as_bytes().to_vec()));
    }
    assert_eq!(
        plans,
        vec![
            Some("pro".to_string()),
            None,
            None,
            Some("free".to_string()),
            Some("view".to_string()),
            None,
        ]
    );
    assert_eq!(amounts, vec![Some(42), None, None, None, None, None]);
    assert_eq!(ratios, vec![None, None, None, None, Some(2.5), None]);
    assert_eq!(properties, expected_properties);

    let mut reversed = events.clone();
    reversed.reverse();
    let repeated = BlockCodecV1
        .write(reversed.into_iter().map(Ok), &opts)
        .unwrap();
    assert_eq!(result.bytes, repeated.bytes);
    assert_eq!(result.schema_fingerprint, repeated.schema_fingerprint);
    let smaller = BlockWriteOptions {
        row_group_rows: 2,
        promoted_definitions: vec![defs[0].clone()],
        ..BlockWriteOptions::default()
    };
    let narrowed = BlockCodecV1
        .write(events.clone().into_iter().map(Ok), &smaller)
        .unwrap();
    assert_ne!(narrowed.schema_fingerprint, result.schema_fingerprint);
    let narrowed_meta = BlockCodecV1.inspect(&narrowed.bytes).unwrap();
    assert_eq!(narrowed_meta.promoted_version, 1);
    assert_eq!(narrowed_meta.promoted_schema.columns.len(), 1);

    let legacy_schema = PromotedSchema {
        version: 9,
        columns: vec![PromotedColumn {
            name: "promoted_amount".to_string(),
            path: vec!["order".to_string(), "amount".to_string()],
            data_type: PromotedType::Int64,
        }],
    };
    let legacy_opts = BlockWriteOptions {
        promoted: legacy_schema.clone(),
        ..BlockWriteOptions::default()
    };
    let legacy = BlockCodecV1
        .write(events.clone().into_iter().map(Ok), &legacy_opts)
        .unwrap();
    let legacy_inspected = BlockCodecV1.inspect(&legacy.bytes).unwrap();
    assert_eq!(legacy_inspected.promoted_version, 9);
    assert_eq!(legacy_inspected.promoted_schema, legacy_schema);
    assert_eq!(
        key_values(&legacy.bytes)["open_engage.promoted_version"],
        "9"
    );

    let mut bad_def = defs[0].clone();
    bad_def.name = "not_promoted".to_string();
    let invalid_cases = [
        BlockWriteOptions {
            promoted_definitions: vec![bad_def],
            ..BlockWriteOptions::default()
        },
        BlockWriteOptions {
            promoted: legacy_schema,
            promoted_definitions: defs.clone(),
            ..BlockWriteOptions::default()
        },
        BlockWriteOptions {
            promoted_definitions: vec![
                defs[0].clone(),
                def(
                    "*",
                    "promoted_plan",
                    &["other"],
                    PromotedType::Utf8,
                    1,
                    1,
                    true,
                ),
            ],
            ..BlockWriteOptions::default()
        },
        BlockWriteOptions {
            promoted: PromotedSchema {
                version: MAX_PROMOTED_VERSION + 1,
                columns: Vec::new(),
            },
            ..BlockWriteOptions::default()
        },
    ];
    for invalid in invalid_cases {
        let outcome = BlockCodecV1.write(events.clone().into_iter().map(Ok), &invalid);
        assert!(
            matches!(outcome, Err(CodecError::InvalidOptions(_))),
            "expected InvalidOptions, got {outcome:?}"
        );
    }
    let _ = (MAX_PROMOTED_PATH_CHARS, MAX_PROMOTED_PATH_DEPTH);
}

fn v1_defs() -> Vec<PromotedPropertyDef> {
    vec![
        def(
            "*",
            "promoted_plan",
            &["plan"],
            PromotedType::Utf8,
            1,
            0,
            true,
        ),
        def(
            "order_completed",
            "promoted_amount",
            &["order", "amount"],
            PromotedType::Int64,
            1,
            1,
            true,
        ),
    ]
}

fn v2_defs() -> Vec<PromotedPropertyDef> {
    let mut defs = v1_defs();
    defs.push(def(
        "*",
        "promoted_region",
        &["region"],
        PromotedType::Utf8,
        2,
        2,
        true,
    ));
    defs
}

fn evolution_events() -> Vec<EventEnvelope> {
    vec![
        event_at(
            "order_completed",
            0,
            json!({"plan": "pro", "order": {"amount": 42}, "region": "eu", "note": "İstanbul 🚀"}),
        ),
        event_at(
            "order_completed",
            1,
            json!({"plan": "free", "region": null}),
        ),
        event_at(
            "order_completed",
            2,
            json!({"plan": null, "order": {"amount": 7}, "region": 9}),
        ),
    ]
}

fn write_with_defs(
    events: &[EventEnvelope],
    defs: Vec<PromotedPropertyDef>,
    row_group_rows: usize,
) -> open_engage_formats::BlockWriteResult {
    let opts = BlockWriteOptions {
        row_group_rows,
        promoted_definitions: defs,
        ..BlockWriteOptions::default()
    };
    BlockCodecV1
        .write(events.iter().cloned().map(Ok), &opts)
        .unwrap()
}

fn promoted_strings(batches: &[RecordBatch], name: &str) -> Vec<Option<String>> {
    batches
        .iter()
        .flat_map(|batch| row_strings(batch, name))
        .collect()
}

fn promoted_ints(batches: &[RecordBatch], name: &str) -> Vec<Option<i64>> {
    batches
        .iter()
        .flat_map(|batch| {
            let array = column::<Int64Array>(batch, name);
            row_values(batch, |_, row| {
                (!array.is_null(row)).then(|| array.value(row))
            })
        })
        .collect()
}

fn raw_properties(batches: &[RecordBatch]) -> Vec<Vec<u8>> {
    batches
        .iter()
        .flat_map(|batch| {
            let array = column::<StringArray>(batch, "properties");
            (0..batch.num_rows())
                .map(|row| array.value(row).as_bytes().to_vec())
                .collect::<Vec<_>>()
        })
        .collect()
}

#[test]
fn reader_evolves_schemas_across_promoted_versions_v1_to_v2() {
    let events = evolution_events();
    let expected_properties: Vec<Vec<u8>> = events
        .iter()
        .map(|event| event.properties.as_bytes().to_vec())
        .collect();
    let old_block = write_with_defs(&events, v1_defs(), 2);
    let new_block = write_with_defs(&events, v2_defs(), 1);
    let old_meta = BlockCodecV1.inspect(&old_block.bytes).unwrap();
    let new_meta = BlockCodecV1.inspect(&new_block.bytes).unwrap();
    assert_eq!(old_meta.promoted_version, 1);
    assert_eq!(new_meta.promoted_version, 2);
    assert_ne!(old_block.schema_fingerprint, new_block.schema_fingerprint);

    let old_schema = resolve_promoted_schema("order_completed", &v1_defs(), None).unwrap();
    let new_schema = resolve_promoted_schema("order_completed", &v2_defs(), None).unwrap();
    assert_eq!(old_schema.version, 1);
    assert_eq!(new_schema.version, 2);
    assert_eq!(old_meta.promoted_schema, old_schema);

    // Old block + new reader: the new promoted column is synthesized as typed nulls.
    let stream = BlockCodecV1
        .read_evolved(&old_block.bytes, &new_schema, &ColumnProjection::All, None)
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
            "promoted_region",
            "properties"
        ]
    );
    assert_eq!(schema.field(14).data_type(), &DataType::Utf8);
    assert!(schema.field(14).is_nullable());
    let old_with_new = collect_batches(stream);
    assert_eq!(
        promoted_strings(&old_with_new, "promoted_plan"),
        vec![Some("pro".to_string()), Some("free".to_string()), None]
    );
    assert_eq!(
        promoted_ints(&old_with_new, "promoted_amount"),
        vec![Some(42), None, Some(7)]
    );
    assert_eq!(
        promoted_strings(&old_with_new, "promoted_region"),
        vec![None, None, None]
    );
    assert_eq!(raw_properties(&old_with_new), expected_properties);

    let projected = collect_batches(
        BlockCodecV1
            .read_evolved(
                &old_block.bytes,
                &new_schema,
                &ColumnProjection::columns(["promoted_plan", "promoted_region", "properties"]),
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
        vec!["promoted_plan", "promoted_region", "properties"]
    );
    assert_eq!(
        promoted_strings(&projected, "promoted_region"),
        vec![None, None, None]
    );
    assert_eq!(raw_properties(&projected), expected_properties);

    let only_missing = collect_batches(
        BlockCodecV1
            .read_evolved(
                &old_block.bytes,
                &new_schema,
                &ColumnProjection::columns(["promoted_region"]),
                None,
            )
            .unwrap(),
    );
    assert!(!only_missing.is_empty());
    assert_eq!(
        only_missing
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        3
    );
    assert!(only_missing.iter().all(|batch| {
        batch
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>()
            == vec!["promoted_region"]
    }));
    assert_eq!(
        promoted_strings(&only_missing, "promoted_region"),
        vec![None, None, None]
    );

    let reversed = collect_batches(
        BlockCodecV1
            .read_evolved(
                &old_block.bytes,
                &new_schema,
                &ColumnProjection::columns(["promoted_region", "promoted_plan"]),
                None,
            )
            .unwrap(),
    );
    assert_eq!(
        reversed[0]
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        vec!["promoted_region", "promoted_plan"]
    );
    assert!(matches!(
        BlockCodecV1
            .read_evolved(
                &old_block.bytes,
                &new_schema,
                &ColumnProjection::columns(["promoted_unknown"]),
                None
            )
            .err(),
        Some(CodecError::MissingColumn { column }) if column == "promoted_unknown"
    ));

    // Default reader still returns exactly the block schema and metadata.
    let plain = collect_batches(
        BlockCodecV1
            .read(&old_block.bytes, &ColumnProjection::All, None)
            .unwrap(),
    );
    assert_eq!(
        plain[0]
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        vec![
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
            "promoted_plan",
            "promoted_amount",
            "properties",
        ]
    );

    // Streaming options bound synthesized null columns as well.
    let streaming = BlockReadOptions {
        batch_rows: 1,
        max_rows: Some(2),
        ..BlockReadOptions::default()
    };
    let streamed = collect_batches(
        BlockCodecV1
            .read_with_promoted_schema(
                &old_block.bytes,
                &new_schema,
                &ColumnProjection::All,
                None,
                &streaming,
            )
            .unwrap(),
    );
    assert_eq!(streamed.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    assert!(streamed.iter().all(|batch| batch.num_rows() <= 1));
    assert_eq!(
        promoted_strings(&streamed, "promoted_region"),
        vec![None, None]
    );

    // Predicate on a synthesized all-null promoted column cannot match any row group.
    let null_predicate = BlockPredicate::eq("promoted_region", json!("eu"));
    let pruned = BlockCodecV1
        .read_evolved(
            &old_block.bytes,
            &new_schema,
            &ColumnProjection::All,
            Some(&null_predicate),
        )
        .unwrap();
    assert!(pruned.selected_row_groups().is_empty());
    assert!(collect_batches(pruned).is_empty());
    let known_predicate = BlockPredicate::eq("promoted_plan", json!("free"));
    let selected = BlockCodecV1
        .read_evolved(
            &old_block.bytes,
            &new_schema,
            &ColumnProjection::columns(["promoted_plan"]),
            Some(&known_predicate),
        )
        .unwrap();
    assert_eq!(selected.selected_row_groups(), &[0]);

    // New block + new reader extracts the new column and preserves raw JSON.
    let new_batches = collect_batches(
        BlockCodecV1
            .read_evolved(&new_block.bytes, &new_schema, &ColumnProjection::All, None)
            .unwrap(),
    );
    assert_eq!(
        promoted_strings(&new_batches, "promoted_region"),
        vec![Some("eu".to_string()), None, None]
    );
    assert_eq!(
        promoted_ints(&new_batches, "promoted_amount"),
        vec![Some(42), None, Some(7)]
    );
    assert_eq!(raw_properties(&new_batches), expected_properties);

    // New block + old reader/target: extra columns do not break old projections.
    let new_with_old = collect_batches(
        BlockCodecV1
            .read_evolved(
                &new_block.bytes,
                &old_schema,
                &ColumnProjection::columns(["promoted_plan", "properties"]),
                None,
            )
            .unwrap(),
    );
    assert_eq!(
        promoted_strings(&new_with_old, "promoted_plan"),
        vec![Some("pro".to_string()), Some("free".to_string()), None]
    );
    assert_eq!(raw_properties(&new_with_old), expected_properties);
    let new_plain = collect_batches(
        BlockCodecV1
            .read(&new_block.bytes, &ColumnProjection::All, None)
            .unwrap(),
    );
    assert_eq!(
        new_plain[0].schema().index_of("promoted_region").unwrap(),
        14
    );

    // Mixed block generations/promoted versions project under one v2 schema.
    let v1_block = write_with_defs(&events, v1_defs(), 1);
    let v2_block = write_with_defs(&events, v2_defs(), 1);
    let projection = ColumnProjection::columns(["promoted_plan", "promoted_region", "properties"]);
    let v1_rows = collect_batches(
        BlockCodecV1
            .read_evolved(&v1_block.bytes, &new_schema, &projection, None)
            .unwrap(),
    );
    let v2_rows = collect_batches(
        BlockCodecV1
            .read_evolved(&v2_block.bytes, &new_schema, &projection, None)
            .unwrap(),
    );
    assert_eq!(
        promoted_strings(&v1_rows, "promoted_region"),
        vec![None, None, None]
    );
    assert_eq!(
        promoted_strings(&v2_rows, "promoted_region"),
        vec![Some("eu".to_string()), None, None]
    );
    assert_eq!(raw_properties(&v1_rows), expected_properties);
    assert_eq!(raw_properties(&v2_rows), expected_properties);

    // Promoted type changes are never silently reinterpreted.
    let conflicting = PromotedSchema {
        version: 2,
        columns: vec![PromotedColumn {
            name: "promoted_amount".to_string(),
            path: vec!["order".to_string(), "amount".to_string()],
            data_type: PromotedType::Float64,
        }],
    };
    assert!(matches!(
        BlockCodecV1
            .read_evolved(&old_block.bytes, &conflicting, &ColumnProjection::All, None)
            .err(),
        Some(CodecError::InvalidSchema(_))
    ));

    // Invalid target schemas and future format versions are loud failures.
    let invalid_target = PromotedSchema {
        version: 2,
        columns: vec![PromotedColumn {
            name: "bad_name".to_string(),
            path: vec!["x".to_string()],
            data_type: PromotedType::Utf8,
        }],
    };
    assert!(matches!(
        BlockCodecV1
            .read_evolved(
                &old_block.bytes,
                &invalid_target,
                &ColumnProjection::All,
                None
            )
            .err(),
        Some(CodecError::InvalidOptions(_))
    ));
    for invalid_version in [MAX_PROMOTED_VERSION + 1, u32::MAX] {
        let out_of_range = PromotedSchema {
            version: invalid_version,
            columns: Vec::new(),
        };
        assert!(matches!(
            BlockCodecV1
                .read_evolved(
                    &old_block.bytes,
                    &out_of_range,
                    &ColumnProjection::All,
                    None
                )
                .err(),
            Some(CodecError::InvalidOptions(_))
        ));
    }

    let future = tamper_footer_value(&old_block.bytes, "open_engage.format_version", b"1", b"7");
    assert_eq!(
        BlockCodecV1
            .read_evolved(&future, &new_schema, &ColumnProjection::All, None)
            .err(),
        Some(CodecError::UnsupportedFormatVersion { found: 7 })
    );
    let future_checksum = sha256(&future);
    assert_eq!(
        BlockCodecV1.verify(&future, &future_checksum),
        Err(CodecError::UnsupportedFormatVersion { found: 7 })
    );

    // Fingerprint mismatch is loud.
    let fingerprint = hex::encode(old_block.schema_fingerprint);
    let replacement = if let Some(rest) = fingerprint.strip_prefix('0') {
        format!("1{rest}")
    } else {
        format!("0{}", &fingerprint[1..])
    };
    let bad_fingerprint = tamper_footer_value(
        &old_block.bytes,
        "open_engage.schema_fingerprint",
        fingerprint.as_bytes(),
        replacement.as_bytes(),
    );
    assert!(matches!(
        BlockCodecV1
            .read_evolved(&bad_fingerprint, &new_schema, &ColumnProjection::All, None)
            .err(),
        Some(CodecError::InvalidSchema(_))
    ));

    // Checksum verification stays mandatory and loud.
    BlockCodecV1
        .verify(&new_block.bytes, &new_block.checksum)
        .unwrap();
    let mut corrupted = new_block.bytes.clone();
    let last = corrupted.len() - 1;
    corrupted[last] ^= 0x01;
    assert_eq!(
        BlockCodecV1.verify(&corrupted, &new_block.checksum),
        Err(CodecError::ChecksumMismatch)
    );
    assert_eq!(CodecError::ChecksumMismatch.code(), "checksum_mismatch");
}

fn lcg_next(state: &mut u64) -> u64 {
    *state = state
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    *state
}

#[test]
fn registry_extraction_matches_independent_reference_for_generated_events() {
    let defs = vec![
        def("*", "promoted_i", &["i"], PromotedType::Int64, 1, 0, true),
        def(
            "page_view",
            "promoted_text",
            &["text"],
            PromotedType::Utf8,
            1,
            1,
            true,
        ),
        def(
            "*",
            "promoted_ratio",
            &["nested", "ratio"],
            PromotedType::Float64,
            1,
            2,
            true,
        ),
        def(
            "*",
            "promoted_flag",
            &["flag"],
            PromotedType::Bool,
            1,
            3,
            true,
        ),
        def(
            "*",
            "promoted_seen",
            &["seen"],
            PromotedType::TimestampMicrosUtc,
            1,
            4,
            true,
        ),
    ];
    let mut state = 0xabcd_1234_5678_9ef0u64;
    let mut events = Vec::new();
    let mut expected = Vec::new();
    for index in 0..80u64 {
        let pick = lcg_next(&mut state);
        let event_type = if pick.is_multiple_of(2) {
            "page_view"
        } else {
            "order_completed"
        };
        let mut map = serde_json::Map::new();
        map.insert("i".to_string(), json!(index));
        if pick.is_multiple_of(3) {
            map.insert("text".to_string(), json!(format!("t-{index}")));
        }
        if pick.is_multiple_of(4) {
            map.insert(
                "nested".to_string(),
                json!({"ratio": (pick % 100) as f64 / 4.0}),
            );
        }
        if pick.is_multiple_of(5) {
            map.insert("flag".to_string(), json!(true));
        }
        if pick.is_multiple_of(7) {
            map.insert("seen".to_string(), json!("2026-12-31T10:00:00Z"));
        }
        if pick.is_multiple_of(11) {
            map.insert("i".to_string(), json!("wrong-type"));
        }
        let value = Value::Object(map);
        let expected_value = value.clone();
        events.push(event_at(event_type, index, value));
        expected.push((event_type.to_string(), expected_value, pick));
    }
    // Events have unique, increasing occurred_at values, so row order is 0..80.
    let sorted_indices: Vec<usize> = (0..events.len()).collect();

    let opts = BlockWriteOptions {
        row_group_rows: 7,
        promoted_definitions: defs,
        ..BlockWriteOptions::default()
    };
    let result = BlockCodecV1
        .write(events.clone().into_iter().map(Ok), &opts)
        .unwrap();
    let batches = collect_batches(
        BlockCodecV1
            .read(&result.bytes, &ColumnProjection::All, None)
            .unwrap(),
    );

    let mut expected_i = Vec::new();
    let mut expected_text = Vec::new();
    let mut expected_ratio = Vec::new();
    let mut expected_flag = Vec::new();
    let mut expected_seen = Vec::new();
    let mut expected_invalid = BTreeMap::from([
        ("promoted_i".to_string(), 0u64),
        ("promoted_text".to_string(), 0u64),
        ("promoted_ratio".to_string(), 0u64),
        ("promoted_flag".to_string(), 0u64),
        ("promoted_seen".to_string(), 0u64),
    ]);
    for original_index in &sorted_indices {
        let (event_type, value, _) = &expected[*original_index];
        let i_column = value.get("i");
        expected_i.push(match i_column.and_then(Value::as_i64) {
            Some(number) => Some(number),
            None => {
                *expected_invalid.get_mut("promoted_i").unwrap() += 1;
                None
            }
        });
        if event_type == "page_view" {
            expected_text.push(match value.get("text").and_then(Value::as_str) {
                Some(text) => Some(text.to_string()),
                None => {
                    *expected_invalid.get_mut("promoted_text").unwrap() += 1;
                    None
                }
            });
        } else {
            expected_text.push(None);
        }
        let ratio = value
            .get("nested")
            .and_then(|nested| nested.get("ratio"))
            .and_then(Value::as_f64)
            .filter(|number| number.is_finite());
        expected_ratio.push(match ratio {
            Some(number) => Some(number),
            None => {
                *expected_invalid.get_mut("promoted_ratio").unwrap() += 1;
                None
            }
        });
        expected_flag.push(match value.get("flag").and_then(Value::as_bool) {
            Some(flag) => Some(flag),
            None => {
                *expected_invalid.get_mut("promoted_flag").unwrap() += 1;
                None
            }
        });
        expected_seen.push(match value.get("seen").and_then(Value::as_str) {
            Some("2026-12-31T10:00:00Z") => Some(ts(0).timestamp_micros()),
            _ => {
                *expected_invalid.get_mut("promoted_seen").unwrap() += 1;
                None
            }
        });
    }

    assert_eq!(result.stats.promoted_invalid_counts, expected_invalid);
    assert_eq!(promoted_ints(&batches, "promoted_i"), expected_i);
    assert_eq!(promoted_strings(&batches, "promoted_text"), expected_text);
    let ratio_values: Vec<Option<f64>> = batches
        .iter()
        .flat_map(|batch| {
            let array = column::<Float64Array>(batch, "promoted_ratio");
            row_values(batch, |_, row| {
                (!array.is_null(row)).then(|| array.value(row))
            })
        })
        .collect();
    assert_eq!(ratio_values, expected_ratio);
    let flag_values: Vec<Option<bool>> = batches
        .iter()
        .flat_map(|batch| {
            let array = column::<BooleanArray>(batch, "promoted_flag");
            row_values(batch, |_, row| {
                (!array.is_null(row)).then(|| array.value(row))
            })
        })
        .collect();
    assert_eq!(flag_values, expected_flag);
    let seen_values: Vec<Option<i64>> = batches
        .iter()
        .flat_map(|batch| {
            let array = column::<TimestampMicrosecondArray>(batch, "promoted_seen");
            row_values(batch, |_, row| {
                (!array.is_null(row)).then(|| array.value(row))
            })
        })
        .collect();
    assert_eq!(seen_values, expected_seen);
    let expected_props: Vec<Vec<u8>> = sorted_indices
        .iter()
        .map(|idx| events[*idx].properties.as_bytes().to_vec())
        .collect();
    assert_eq!(raw_properties(&batches), expected_props);
    let _: Option<BlockMetadata> = None;
}

#[test]
fn seal_version_reflects_only_materialized_definitions() {
    let events = vec![event_at(
        "order_completed",
        0,
        json!({"plan": "pro", "ratio": 1.5}),
    )];
    let defs = vec![
        def(
            "*",
            "promoted_plan",
            &["plan"],
            PromotedType::Utf8,
            1,
            0,
            true,
        ),
        def(
            "page_view",
            "promoted_ratio",
            &["ratio"],
            PromotedType::Float64,
            7,
            1,
            true,
        ),
    ];
    let result = write_with_defs(&events, defs.clone(), 64);
    let metadata = BlockCodecV1.inspect(&result.bytes).unwrap();
    assert_eq!(metadata.promoted_version, 1);
    assert_eq!(metadata.promoted_schema.version, 1);
    assert_eq!(
        metadata.promoted_schema,
        resolve_promoted_schema("order_completed", &defs, Some(metadata.promoted_version)).unwrap()
    );
    assert_eq!(
        metadata
            .promoted_schema
            .columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>(),
        vec!["promoted_plan"]
    );
    assert_eq!(
        key_values(&result.bytes)["open_engage.promoted_version"],
        "1"
    );

    let only_unrelated = vec![def(
        "page_view",
        "promoted_ratio",
        &["ratio"],
        PromotedType::Float64,
        7,
        1,
        true,
    )];
    let empty = write_with_defs(&events, only_unrelated.clone(), 64);
    let empty_metadata = BlockCodecV1.inspect(&empty.bytes).unwrap();
    assert_eq!(empty_metadata.promoted_version, 0);
    assert_eq!(empty_metadata.promoted_schema, PromotedSchema::default());
    assert_eq!(
        empty_metadata.promoted_schema,
        resolve_promoted_schema(
            "order_completed",
            &only_unrelated,
            Some(empty_metadata.promoted_version)
        )
        .unwrap()
    );
    assert_eq!(
        key_values(&empty.bytes)["open_engage.promoted_version"],
        "0"
    );
}

#[test]
fn evolved_all_projection_uses_target_order_across_block_generations() {
    let old_defs = vec![
        def(
            "*",
            "promoted_plan",
            &["plan"],
            PromotedType::Utf8,
            1,
            2,
            true,
        ),
        def(
            "order_completed",
            "promoted_amount",
            &["order", "amount"],
            PromotedType::Int64,
            1,
            3,
            true,
        ),
    ];
    let mut new_defs = old_defs.clone();
    new_defs.push(def(
        "*",
        "promoted_region",
        &["region"],
        PromotedType::Utf8,
        2,
        1,
        true,
    ));
    let events = evolution_events();
    let expected_properties: Vec<Vec<u8>> = events
        .iter()
        .map(|event| event.properties.as_bytes().to_vec())
        .collect();
    let old_block = write_with_defs(&events, old_defs.clone(), 2);
    let new_block = write_with_defs(&events, new_defs.clone(), 1);
    let target = resolve_promoted_schema("order_completed", &new_defs, None).unwrap();
    assert_eq!(
        target
            .columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>(),
        vec!["promoted_region", "promoted_plan", "promoted_amount"]
    );

    let old_batches = collect_batches(
        BlockCodecV1
            .read_evolved(&old_block.bytes, &target, &ColumnProjection::All, None)
            .unwrap(),
    );
    let new_batches = collect_batches(
        BlockCodecV1
            .read_evolved(&new_block.bytes, &target, &ColumnProjection::All, None)
            .unwrap(),
    );
    let old_schema = old_batches[0].schema();
    let new_schema = new_batches[0].schema();
    assert_eq!(old_schema, new_schema);
    let names: Vec<&str> = old_schema
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect();
    assert_eq!(
        &names[12..],
        &[
            "promoted_region",
            "promoted_plan",
            "promoted_amount",
            "properties"
        ]
    );
    assert_eq!(
        promoted_strings(&old_batches, "promoted_region"),
        vec![None, None, None]
    );
    assert_eq!(
        promoted_strings(&new_batches, "promoted_region"),
        vec![Some("eu".to_string()), None, None]
    );
    assert_eq!(
        promoted_strings(&old_batches, "promoted_plan"),
        vec![Some("pro".to_string()), Some("free".to_string()), None]
    );
    assert_eq!(
        promoted_strings(&new_batches, "promoted_plan"),
        vec![Some("pro".to_string()), Some("free".to_string()), None]
    );
    assert_eq!(
        promoted_ints(&old_batches, "promoted_amount"),
        vec![Some(42), None, Some(7)]
    );
    assert_eq!(
        promoted_ints(&new_batches, "promoted_amount"),
        vec![Some(42), None, Some(7)]
    );
    assert_eq!(raw_properties(&old_batches), expected_properties);
    assert_eq!(raw_properties(&new_batches), expected_properties);

    // A target schema that predates a block column still returns target order.
    let old_target = resolve_promoted_schema("order_completed", &old_defs, None).unwrap();
    let new_with_old_all = collect_batches(
        BlockCodecV1
            .read_evolved(&new_block.bytes, &old_target, &ColumnProjection::All, None)
            .unwrap(),
    );
    let old_target_schema = new_with_old_all[0].schema();
    let old_target_names: Vec<&str> = old_target_schema
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect();
    assert_eq!(
        &old_target_names[12..],
        &["promoted_plan", "promoted_amount", "properties"]
    );

    // Explicit projections keep caller-requested order.
    let projected = collect_batches(
        BlockCodecV1
            .read_evolved(
                &new_block.bytes,
                &target,
                &ColumnProjection::columns(["promoted_region", "promoted_plan", "properties"]),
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
        vec!["promoted_region", "promoted_plan", "properties"]
    );
    assert_eq!(
        promoted_strings(&projected, "promoted_region"),
        vec![Some("eu".to_string()), None, None]
    );
}
