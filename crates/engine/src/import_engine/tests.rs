use super::*;

fn generic_csv_mapping() -> &'static str {
    presets::get("generic.csv_profiles_events").unwrap_or("")
}

#[test]
fn all_builtin_presets_validate() {
    for (name, yaml) in presets::PRESETS {
        let (_json, _mapping) = parse_and_validate_mapping(yaml.as_bytes())
            .unwrap_or_else(|error| panic!("preset {name} invalid: {error:?}"));
    }
    assert_eq!(presets::names().len(), 3);
    assert!(presets::get("generic/ndjson_identify.yaml").is_some());
}

#[test]
fn mapping_dsl_rejects_invalid_fields_and_transforms() {
    let base = generic_csv_mapping();
    assert!(!base.is_empty(), "built-in CSV preset must be present");
    let check = |yaml: &str, code: &str| {
        let errors = parse_and_validate_mapping(yaml.as_bytes()).unwrap_err();
        assert!(
            errors.iter().any(|error| error.code == code),
            "expected {code} in {errors:?}"
        );
    };
    check(
        &format!("{base}\nbogus_top_key: 1\n"),
        "import_dsl_unknown_field",
    );
    check(
        &base.replace("dsl_version: 1", "dsl_version: 2"),
        "import_dsl_unsupported_version",
    );
    check(
        &base.replace("transforms: [trim]", "transforms: [frobnicate]"),
        "import_dsl_unknown_transform",
    );
    check(
        &base.replace("from: \"$.external_id\"", "from: \"external_id\""),
        "import_dsl_invalid_path",
    );
    check(
        &base.replace("first_name:", "user_id:"),
        "import_dsl_reserved_attribute",
    );
    check(
        &base.replace("type: external_id", "type: carrier_pigeon"),
        "import_dsl_invalid_identifier_type",
    );
    check(
        &base.replace("rows_per_batch: 500", "rows_per_batch: 10"),
        "import_dsl_invalid_chunk_size",
    );
}

#[test]
fn file_names_globs_and_date_formats_are_normalized() {
    let safe_name = sanitize_file_name("../../etc/passwd");
    assert!(!safe_name.contains(".."));
    assert!(!safe_name.starts_with('.'));
    assert!(safe_name.ends_with("etc_passwd"));
    assert_eq!(sanitize_file_name(""), "file");
    assert!(glob_match("internal_*", "internal_test_event"));
    assert!(!glob_match("internal_*", "order_completed"));

    let seconds = serde_json::json!(1766841600);
    let parsed = parse_date_value(&seconds, &["auto".into()], None).unwrap();
    assert_eq!(parsed.timestamp(), 1766841600);
    let milliseconds = serde_json::json!(1766841600000i64);
    let parsed = parse_date_value(&milliseconds, &["auto".into()], None).unwrap();
    assert_eq!(parsed.timestamp(), 1766841600);
    let text = serde_json::Value::String("27/12/2026 10:05".into());
    let parsed = parse_date_value(
        &text,
        &["strptime".into()],
        Some("%d/%m/%Y %H:%M"),
    )
    .unwrap();
    assert_eq!(parsed.format("%Y-%m-%d %H:%M").to_string(), "2026-12-27 10:05");
}

#[test]
fn preset_catalog_exposes_generic_formats_and_required_identifiers() {
    let catalog = presets::catalog();
    assert_eq!(catalog.len(), 3);
    let providers: std::collections::HashSet<_> = catalog
        .iter()
        .filter_map(|entry| entry["provider_label"].as_str())
        .collect();
    assert_eq!(
        providers,
        std::collections::HashSet::from(["Generic formats"])
    );
    let csv = catalog
        .iter()
        .find(|entry| entry["key"] == "generic.csv_profiles_events")
        .unwrap();
    assert_eq!(csv["entity"], "csv_profiles_events");
    assert_eq!(csv["source_format"], "csv");
    assert!(csv["required_ids"]
        .as_array()
        .is_some_and(|ids| ids.iter().any(|id| id["type"] == "external_id")));
    assert!(csv["yaml"]
        .as_str()
        .is_some_and(|yaml| yaml.contains("dsl_version")));
}
