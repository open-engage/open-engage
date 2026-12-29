#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use open_engage_engine::import_engine::presets;
use open_engage_engine::import_engine::{
    compute_fingerprint, decode_row, mapping_from_value, parse_and_validate_mapping,
    resolve_options, truncate_utf8, DecodedRow, RecordScanner, Redactor,
};
use serde_json::json;
use sha2::{Digest, Sha256};

const PRESET_DIGESTS: &[(&str, &str)] = &[
    (
        "generic.csv_profiles_events",
        "2177aa254fef0eddfbfdec3fa043aad5ae9edd7ad7746b5dc28a00e757feb30b",
    ),
    (
        "generic.ndjson_track",
        "9b2e1145f472242ab6d011e67bf7c50fe88bf19f73b1a0be3f791cb6b0fd5820",
    ),
    (
        "generic.ndjson_identify",
        "4f7347a8d86f62b4708fb4f52c0e31de7d6ae49b633bbbec2928de9030feddba",
    ),
];

#[test]
fn presets_match_original_bytes_and_validate() {
    assert_eq!(
        presets::names(),
        PRESET_DIGESTS.iter().map(|(n, _)| *n).collect::<Vec<_>>()
    );
    for (name, expected) in PRESET_DIGESTS {
        let yaml = presets::get(name).expect("preset exists");
        let digest = hex::encode(Sha256::digest(yaml.as_bytes()));
        assert_eq!(digest, *expected, "{name}");
        let (_, mapping) = parse_and_validate_mapping(yaml.as_bytes())
            .unwrap_or_else(|errors| panic!("{name} must validate: {errors:?}"));
        assert!(!mapping.provider().is_empty());
    }
    assert!(presets::get("generic/ndjson_identify.yaml").is_some());
}

#[test]
fn mapping_parse_reports_invalid_utf8_unknown_and_missing_fields() {
    let errs = parse_and_validate_mapping(&[0xff, 0xfe]).unwrap_err();
    assert_eq!(
        (errs[0].field.as_str(), errs[0].code.as_str()),
        ("mapping", "import_dsl_invalid")
    );

    let unknown = br"dsl_version: 1
source:
  format: csv
mystery: true
";
    let errs = parse_and_validate_mapping(unknown).unwrap_err();
    assert_eq!(
        (errs[0].field.as_str(), errs[0].code.as_str()),
        ("mystery", "import_dsl_unknown_field")
    );

    let missing = br"dsl_version: 1
";
    let errs = parse_and_validate_mapping(missing).unwrap_err();
    assert_eq!(
        (errs[0].field.as_str(), errs[0].code.as_str()),
        ("source", "import_dsl_missing_field")
    );
}

#[test]
fn validation_preserves_field_error_order_and_paths() {
    let value = json!({
        "dsl_version": 2,
        "provider": "bogus",
        "source": {
            "format": "xml",
            "encoding": "latin1",
            "csv": {"delimiter": "||"}
        },
        "profile": {
            "enabled": true,
            "identifiers": [{"type": "bogus", "from": "$["}],
            "attributes": {
                "Bad": {
                    "from": "$.missing",
                    "type": "weird",
                    "transforms": ["not_a_transform"]
                }
            }
        }
    });
    let mapping = mapping_from_value(value).unwrap();
    let errors = open_engage_engine::import_engine::validate_mapping(&mapping).unwrap_err();
    let fields: Vec<&str> = errors.iter().map(|e| e.field.as_str()).collect();
    assert_eq!(
        fields,
        vec![
            "dsl_version",
            "provider",
            "source.format",
            "source.encoding",
            "source.csv.delimiter",
            "profile.identifiers[0].type",
            "profile.identifiers[0].from",
            "profile.attributes.Bad",
            "profile.attributes.Bad.type",
            "profile.attributes.Bad.transforms",
        ]
    );
    assert_eq!(errors[5].code, "import_dsl_invalid_identifier_type");
    assert_eq!(errors[6].code, "import_dsl_invalid_path");
    assert_eq!(errors[9].code, "import_dsl_unknown_transform");
}

#[test]
fn scanner_handles_quoted_multiline_and_oversized_records() {
    let dir = std::env::temp_dir().join(format!("oe-import-scan-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("input.csv");
    let mut bytes = vec![0xEF, 0xBB, 0xBF];
    bytes.extend_from_slice(b"id,note\r\n1,\"hello,\nworld\"\r\n2,");
    bytes.extend(std::iter::repeat_n(b'x', 80));
    bytes.extend_from_slice(b"\r\n3,ok\r\n");
    std::fs::write(&path, &bytes).unwrap();

    let mut scanner = RecordScanner::open(&path, 0).unwrap();
    let header = scanner.next_record(true, 1024).unwrap().unwrap();
    assert_eq!(header.bytes, b"id,note");
    let quoted = scanner.next_record(true, 1024).unwrap().unwrap();
    assert_eq!(quoted.start, header.end);
    assert_eq!(quoted.bytes, b"1,\"hello,\nworld\"");
    assert!(!quoted.oversize);
    let oversized = scanner.next_record(true, 40).unwrap().unwrap();
    assert_eq!(oversized.start, quoted.end);
    assert!(oversized.oversize);
    assert!(oversized.bytes.len() <= 41);
    let last = scanner.next_record(true, 1024).unwrap().unwrap();
    assert_eq!(last.start, oversized.end);
    assert_eq!(last.bytes, b"3,ok");
    assert_eq!(last.end, bytes.len() as u64);
    assert!(scanner.next_record(true, 1024).unwrap().is_none());
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn truncated_utf8_rows_fail_with_malformed_code() {
    let mapping = mapping_from_value(json!({
        "dsl_version": 1,
        "source": {"format": "ndjson"},
        "events": {"enabled": true}
    }))
    .unwrap();
    let err = decode_row(&mapping, &[], &[0xff, 0xfe]).unwrap_err();
    assert_eq!(err.code, "import_row_malformed");
    assert_eq!(err.message, "invalid UTF-8");
}

#[test]
fn redaction_removes_pii_from_csv_json_and_lossy_rows() {
    let mapping = mapping_from_value(json!({
        "dsl_version": 1,
        "source": {"format": "csv", "csv": {"header": true}},
        "profile": {
            "enabled": true,
            "identifiers": [{"type": "email", "from": "$.email", "required": true}],
            "pii_paths": ["$.email"]
        }
    }))
    .unwrap();
    let redactor = Redactor::build(&mapping);
    let headers = vec!["email".to_string(), "name".to_string()];
    let decoded = DecodedRow::Csv {
        fields: vec!["jane@example.com".to_string(), "Jane".to_string()],
    };
    assert_eq!(
        redactor.redact(&mapping, &headers, &decoded),
        "[REDACTED],Jane"
    );
    assert_eq!(
        redactor.redact_lossy(&mapping, &headers, b"jane@example.com,Jane"),
        "[REDACTED],Jane"
    );
}

#[test]
fn redaction_handles_nested_json_and_truncation() {
    let mapping = mapping_from_value(json!({
        "dsl_version": 1,
        "source": {"format": "ndjson"},
        "profile": {
            "enabled": true,
            "identifiers": [{"type": "email", "from": "$.user.email", "required": true}],
            "pii_paths": ["$.user.email"]
        }
    }))
    .unwrap();
    let redactor = Redactor::build(&mapping);
    let decoded = DecodedRow::Json {
        value: json!({"user": {"email": "jane@example.com", "name": "Jane"}}),
    };
    let redacted: serde_json::Value =
        serde_json::from_str(&redactor.redact(&mapping, &[], &decoded)).unwrap();
    assert_eq!(
        redacted,
        json!({"user": {"email": "[REDACTED]", "name": "Jane"}})
    );
    assert_eq!(truncate_utf8("aé", 2), ("a".to_string(), true));
    assert_eq!(truncate_utf8("aé", 3), ("aé".to_string(), false));
}

#[test]
fn fingerprint_is_stable_and_sensitive_to_inputs() {
    let options = resolve_options(&json!({"dry_run": true})).unwrap();
    let files = vec![("a.csv".to_string(), 10, "deadbeef".to_string())];
    let first = compute_fingerprint("abc", &options, &files);
    assert_eq!(
        first,
        "sha256:57912d900d54c076ab58bd34ac5606ed181a050569b147fc23f57d6933abe7c0"
    );
    assert_eq!(compute_fingerprint("abc", &options, &files), first);
    assert_ne!(compute_fingerprint("abd", &options, &files), first);
    assert_ne!(
        compute_fingerprint(
            "abc",
            &options,
            &[("b.csv".to_string(), 10, "deadbeef".to_string())]
        ),
        first
    );
    let changed = resolve_options(&json!({"backfill": false})).unwrap();
    assert_ne!(compute_fingerprint("abc", &changed, &files), first);
}

#[tokio::test]
async fn mapping_preview_is_bounded_redacted_and_uses_existing_parser() {
    use open_engage_engine::import_engine::{presets, preview_mapping};
    let yaml = presets::get("generic.ndjson_identify").expect("preset");
    let csv_like_problem = preview_mapping(yaml.as_bytes(), "{\"userId\":\"u1\",\"traits\":{\"email\":\"a@example.com\",\"first_name\":\"A\"}}\n{\"userId\":\"u2\",\"traits\":{\"email\":\"not-an-email\"}}\nnot json\n");
    // generic.ndjson_identify expects ndjson identify rows; malformed line skipped, mapped rows bounded and redacted.
    let preview = csv_like_problem.expect("preview");
    assert_eq!(preview["sample_bounded"], true);
    assert_eq!(preview["rows_sampled"], 3);
    assert_eq!(preview["rows_mapped"], 1);
    assert_eq!(preview["rows_skipped"], 2);
    assert_eq!(preview["required_ids_ok"], true);
    assert!(preview["sample_rows"][0]["identifiers"][0]["value"] == "[REDACTED]");
    let text = preview.to_string();
    assert!(!text.contains("a@example.com"));
    assert!(!text.contains("not-an-email"));
    assert!(preview["selectors"].as_array().is_some_and(|s| s.len() > 2));
    assert!(preview["mapping_yaml"]
        .as_str()
        .is_some_and(|s| s.contains("dsl_version")));
    assert!(preview["mapping_json"].is_object());

    // Quoted CSV with a header, duplicate columns must be rejected by the parser.
    let generic = presets::get("generic.csv_profiles_events").expect("generic");
    let preview = preview_mapping(
        generic.as_bytes(),
        "external_id,email,first_name,extra,event_name,event_at,sku,price\n\"usr,1\",\"a@example.com\",\"A, B\",skip,order_completed,2026-12-29T00:00:00Z,SKU1,1.20\n",
    )
    .expect("csv preview");
    assert_eq!(preview["source_format"], "csv");
    assert_eq!(preview["rows_mapped"], 1);
    for column in ["sku", "price"] {
        assert!(preview["selectors"]
            .as_array()
            .unwrap()
            .iter()
            .any(|selector| {
                selector["source"] == format!("$.{column}")
                    && selector["target"] == format!("event.properties.{column}")
            }));
    }
    assert_eq!(preview["unmapped_count"], 1);
    assert!(preview["unmapped_columns"]
        .as_array()
        .unwrap()
        .iter()
        .any(|v| v == "extra"));
    assert!(!preview.to_string().contains("a@example.com"));

    let dup = preview_mapping(
        generic.as_bytes(),
        "external_id,email,email\nu1,a@b.co,c@d.co\n",
    )
    .unwrap_err();
    assert_eq!(dup.status, 422);
    assert!(dup.detail.contains("duplicate"));
}
