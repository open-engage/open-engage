//! Generic import presets: plain mapping-DSL v1 YAML documents for CSV and
//! NDJSON exports. Provider-specific presets were removed for now; uploads
//! map through these generic presets or a custom mapping.
//!
//! Dry-run surfaces unmapped columns/missing paths before any real run.

pub const PRESETS: &[(&str, &str)] = &[
    (
        "generic.csv_profiles_events",
        include_str!("../resources/import_presets/generic.csv_profiles_events.yaml"),
    ),
    (
        "generic.ndjson_track",
        include_str!("../resources/import_presets/generic.ndjson_track.yaml"),
    ),
    (
        "generic.ndjson_identify",
        include_str!("../resources/import_presets/generic.ndjson_identify.yaml"),
    ),
];

/// Look up a preset by dotted name (`generic.ndjson_identify`) or slash
/// path (`generic/ndjson_identify`, `presets/imports/generic/ndjson_identify.yaml`).
pub fn get(name: &str) -> Option<&'static str> {
    let normalized = name
        .trim()
        .trim_start_matches("presets/imports/")
        .trim_end_matches(".yaml")
        .replace('/', ".");
    PRESETS
        .iter()
        .find(|(k, _)| *k == normalized)
        .map(|(_, v)| *v)
}

pub fn names() -> Vec<&'static str> {
    PRESETS.iter().map(|(k, _)| *k).collect()
}

/// Catalog metadata for the imports wizard, parsed from the same embedded
/// definitions used by uploads. The raw YAML is returned for the advanced
/// editor; metadata is derived from the existing mapping parser.
pub fn catalog() -> Vec<serde_json::Value> {
    use super::parse_and_validate_mapping;

    PRESETS
        .iter()
        .filter_map(|(key, yaml)| {
            let (_json, mapping) = parse_and_validate_mapping(yaml.as_bytes()).ok()?;
            let provider = mapping.dsl.provider.clone().unwrap_or_else(|| "generic".to_string());
            let entity = key.rsplit('.').next().unwrap_or("import");
            let source = mapping.dsl.source.format.clone();
            let profile = mapping.dsl.profile.as_ref();
            let identifiers: Vec<serde_json::Value> = profile
                .and_then(|p| p.identifiers.as_ref())
                .map(|ids| {
                    ids.iter()
                        .map(|id| {
                            serde_json::json!({
                                "type": id.type_,
                                "from": id.from,
                                "required": id.required.unwrap_or(false),
                                "transforms": id.transforms,
                                "target": format!("profile.{}", id.type_),
                            })
                        })
                        .collect()
                })
                .unwrap_or_default();
            let attributes: Vec<serde_json::Value> = profile
                .and_then(|p| p.attributes.as_ref())
                .map(|attrs| {
                    attrs
                        .iter()
                        .map(|(name, spec)| {
                            serde_json::json!({
                                "name": name,
                                "from": spec.from,
                                "type": spec.type_,
                                "pii": spec.pii.unwrap_or(false),
                                "target": format!("attributes.{name}"),
                            })
                        })
                        .collect()
                })
                .unwrap_or_default();
            let events = mapping.dsl.events.as_ref().map(|ev| {
                serde_json::json!({
                    "enabled": ev.enabled.unwrap_or(true),
                    "mode": ev.mode,
                    "name_from": ev.name.as_ref().and_then(|n| n.from.clone()),
                    "occurred_at_from": ev.occurred_at.as_ref().and_then(|o| o.from.clone()),
                    "properties_from": ev.properties.as_ref().and_then(|p| p.from.clone()),
                })
            });
            Some(serde_json::json!({
                "key": key,
                "name": mapping.dsl.name.clone().unwrap_or_else(|| key.to_string()),
                "provider": provider,
                "provider_label": "Generic formats",
                "entity": entity,
                "source_format": source,
                "yaml": yaml,
                "identifiers": identifiers,
                "attributes": attributes,
                "events": events,
                "required_ids": identifiers.iter().filter(|id| id["required"] == serde_json::Value::Bool(true)).cloned().collect::<Vec<_>>(),
            }))
        })
        .collect()
}
