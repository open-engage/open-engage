use chrono::Utc;
use serde_json::{json, Map, Value};
use uuid::Uuid;

use super::*;
use crate::identity::IdentityKeys;

fn sample_froms(raw: &Value) -> Vec<String> {
    match raw {
        Value::String(s) => vec![s.clone()],
        Value::Array(items) => items
            .iter()
            .filter_map(|item| item.as_str().map(str::to_string))
            .collect(),
        _ => Vec::new(),
    }
}

fn source_header_names(mapping: &Mapping) -> Vec<String> {
    let mut names: Vec<String> = Vec::new();
    let add = |raw: &Value, names: &mut Vec<String>| {
        for path in sample_froms(raw) {
            let rest = path.trim().trim_start_matches('$').trim_start_matches('.');
            let key = rest.split(['.', '[', '\'']).next().unwrap_or("").trim();
            if !key.is_empty() && !key.starts_with('_') && !names.contains(&key.to_string()) {
                names.push(key.to_string());
            }
        }
    };
    if let Some(profile) = &mapping.dsl.profile {
        for id in profile.identifiers.iter().flatten() {
            add(&id.from, &mut names);
        }
        if let Some(attrs) = &profile.attributes {
            for spec in attrs.values() {
                if let Some(from) = &spec.from {
                    add(from, &mut names);
                }
            }
        }
        for attr_from in profile.attributes_from.iter().flatten() {
            add(&attr_from.from, &mut names);
        }
        for path in profile.pii_paths.iter().flatten() {
            add(&Value::String(path.clone()), &mut names);
        }
    }
    if let Some(events) = &mapping.dsl.events {
        if let Some(name) = &events.name {
            if let Some(from) = &name.from {
                add(from, &mut names);
            }
        }
        if let Some(occ) = &events.occurred_at {
            if let Some(from) = &occ.from {
                add(from, &mut names);
            }
        }
    }
    names
}

// Mirror the explicit event property projection used by rows.rs. Expose
// the target paths only, never source values from the unredacted CSV.
fn add_property_columns(
    mapping: &Mapping,
    headers: &[String],
    mapped: &mut Vec<String>,
    selectors: &mut Vec<Value>,
) {
    let Some(props) = mapping
        .dsl
        .events
        .as_ref()
        .filter(|e| e.enabled != Some(false))
        .and_then(|e| e.properties.as_ref())
    else {
        return;
    };
    let mut project = |column: &str, target: &str| {
        mapped.push(column.to_owned());
        selectors.push(json!({"source": format!("$.{column}"), "target": format!("event.properties.{target}"), "kind":"event_property"}));
    };
    for (name, spec) in props.map.iter().flatten() {
        if let Some(from) = &spec.from {
            for path in sample_froms(from) {
                if let Some(column) = path.strip_prefix("$.") {
                    project(column, name);
                }
            }
        }
    }
    if props.from.as_deref().unwrap_or("$") == "$" {
        for column in headers {
            let included = props
                .include
                .as_ref()
                .is_none_or(|patterns| patterns.iter().any(|p| glob_match(p, column)));
            let excluded = props
                .exclude
                .iter()
                .flatten()
                .any(|p| glob_match(p, column));
            if included && !excluded {
                let target = props
                    .rename
                    .as_ref()
                    .and_then(|names| names.get(column))
                    .unwrap_or(column);
                project(column, target);
            }
        }
    }
}

/// Bounded mapping preview used by the imports wizard. Reads at most 10
/// sampled rows already truncated by the caller; returns redacted mapped
/// targets, field selectors, skip/unmapped counts and required-ID checks.
pub fn preview_mapping(mapping_bytes: &[u8], sample: &str) -> Result<Value, ImportError> {
    if mapping_bytes.len() > MAX_MAPPING_BYTES {
        return Err(ImportError::new(
            413,
            "payload_too_large",
            "mapping exceeds 1 MiB",
        ));
    }
    if sample.len() > 65_536 {
        return Err(ImportError::new(
            413,
            "payload_too_large",
            "sample exceeds 64 KiB",
        ));
    }
    let (mapping_json, mapping) =
        parse_and_validate_mapping(mapping_bytes).map_err(|errors| ImportError {
            status: 422,
            code: "invalid_payload".to_string(),
            detail: "mapping validation failed".to_string(),
            errors,
        })?;
    let mapping_yaml = serde_yaml::to_string(&canonical_sorted_value(&mapping_json))
        .unwrap_or_default();
    let mut selectors = selectors_for(&mapping);
    let required_identifiers: Vec<Value> = mapping
        .dsl
        .profile
        .as_ref()
        .and_then(|p| p.identifiers.as_ref())
        .map(|ids| {
            ids.iter()
                .map(|id| {
                    json!({
                        "type": id.type_,
                        "required": id.required.unwrap_or(false),
                        "source": id.from,
                        "target": format!("profile.{}", id.type_),
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    let redactor = Redactor::build(&mapping);
    // map_row does not query through ctx.keys; blocked values are empty here.
    let lazy = sqlx::PgPool::connect_lazy("postgres://127.0.0.1:1/none")
        .map_err(|_| ImportError::new(500, "internal_error", "preview pool unavailable"))?;
    let empty_keys = IdentityKeys {
        pii_hash_key: Vec::new(),
        master_key: Vec::new(),
        kdl: lazy,
    };
    let ctx = IdentityCtx {
        keys: &empty_keys,
        blocked: &[],
    };
    let import_id = Uuid::nil();
    let now = Utc::now();
    let mut rows_sampled = 0usize;
    let mut rows_mapped = 0usize;
    let mut rows_skipped = 0usize;
    let mut errors: Vec<Value> = Vec::new();
    let mut sample_rows: Vec<Value> = Vec::new();
    let mut present_identifiers: Vec<String> = Vec::new();
    let mut headers: Vec<String> = Vec::new();
    let mut unmapped_columns: Vec<String> = Vec::new();

    let is_csv = mapping.dsl.source.format != "ndjson";
    struct Decoded {
        row_number: i64,
        decoded: DecodedRow,
        root: Value,
        redacted: String,
    }
    let mut decoded_rows: Vec<Decoded> = Vec::new();
    if is_csv {
        let cfg = mapping.dsl.source.csv.clone().unwrap_or_default();
        let escape = cfg
            .escape
            .as_deref()
            .and_then(|s| s.as_bytes().first().copied());
        let mut reader = csv::ReaderBuilder::new()
            .has_headers(false)
            .flexible(true)
            .delimiter(cfg.delimiter_byte())
            .quote(cfg.quote_byte())
            .escape(escape)
            .double_quote(true)
            .from_reader(sample.as_bytes());
        let mut records: Vec<Vec<String>> = Vec::new();
        for record in reader.records().take(12) {
            match record {
                Ok(rec) => records.push(rec.iter().map(str::to_string).collect()),
                Err(_) => {
                    rows_skipped += 1;
                    errors.push(json!({"row_number": records.len() + 1, "field": "$", "code": "import_row_malformed", "message": "malformed CSV record"}));
                    break;
                }
            }
        }
        let mut data_records = records;
        if cfg.header() {
            if let Some(first) = data_records.first() {
                headers = if cfg.trim_headers() {
                    first.iter().map(|h| h.trim().to_string()).collect()
                } else {
                    first.clone()
                };
                let mut seen = std::collections::HashSet::new();
                let mut duplicate = false;
                for h in &headers {
                    if h.is_empty() || !seen.insert(h.clone()) {
                        duplicate = true;
                    }
                }
                if duplicate {
                    return Err(ImportError {
                        status: 422,
                        code: "invalid_payload".to_string(),
                        detail: "duplicate or empty CSV header".to_string(),
                        errors: vec![FieldProblem {
                            field: "headers".to_string(),
                            code: "import_dsl_invalid_value".to_string(),
                            message: "duplicate or empty CSV header".to_string(),
                        }],
                    });
                }
                let mut mapped = source_header_names(&mapping);
                add_property_columns(&mapping, &headers, &mut mapped, &mut selectors);
                unmapped_columns = headers
                    .iter()
                    .filter(|h| !mapped.iter().any(|m| m == *h))
                    .cloned()
                    .collect();
                data_records.remove(0);
            }
        } else {
            headers = cfg.columns.clone().unwrap_or_default();
        }
        let cfg_for_decode = mapping.dsl.source.csv.clone().unwrap_or_default();
        let nulls = cfg_for_decode.null_values();
        for (index, fields) in data_records.iter().take(10).enumerate() {
            rows_sampled += 1;
            let mut map = Map::new();
            for (i, header) in headers.iter().enumerate() {
                let value = fields
                    .get(i)
                    .filter(|f| !nulls.iter().any(|n| n == *f))
                    .map(|f| Value::String(f.clone()))
                    .unwrap_or(Value::Null);
                map.insert(header.clone(), value);
            }
            let root = Value::Object(map);
            let decoded = DecodedRow::Csv {
                fields: fields.clone(),
            };
            let redacted = redactor.redact(&mapping, &headers, &decoded);
            decoded_rows.push(Decoded {
                row_number: index as i64 + 1,
                decoded,
                root,
                redacted,
            });
        }
    } else {
        for (index, line) in sample.lines().take(10).enumerate() {
            if line.trim().is_empty() {
                continue;
            }
            rows_sampled += 1;
            let bytes = line.as_bytes();
            match decode_row(&mapping, &[], bytes) {
                Ok((decoded, root)) => {
                    let redacted = redactor.redact(&mapping, &[], &decoded);
                    decoded_rows.push(Decoded {
                        row_number: index as i64 + 1,
                        decoded,
                        root,
                        redacted,
                    });
                }
                Err(error) => {
                    rows_skipped += 1;
                    errors.push(json!({
                        "row_number": index as i64 + 1,
                        "field": error.field,
                        "code": error.code,
                        "message": error.message,
                    }));
                }
            }
        }
    }

    for row in decoded_rows {
        let vars = RowVars {
            row_number: row.row_number,
            ..RowVars::default()
        };
        match map_row(&mapping, &row.root, &vars, &ctx, import_id, now, 30) {
            Ok(outcome) => {
                rows_mapped += 1;
                for ident in &outcome.identifiers {
                    let ty = ident.kind.as_str().to_string();
                    if !present_identifiers.contains(&ty) {
                        present_identifiers.push(ty);
                    }
                }
                let mut attributes = Map::new();
                for (key, value) in &outcome.attributes {
                    let safe = match value {
                        Value::String(s) => Value::String(s.chars().take(120).collect()),
                        other => other.clone(),
                    };
                    attributes.insert(key.clone(), safe);
                }
                for key in outcome.pii_attributes.keys() {
                    attributes.insert(key.clone(), Value::String("[REDACTED]".to_string()));
                }
                let events: Vec<Value> = outcome
                    .events
                    .iter()
                    .map(|ev| json!({"type": ev.event_type, "occurred_at": format_ts(ev.occurred_at)}))
                    .collect();
                let identifiers: Vec<Value> = outcome
                    .identifiers
                    .iter()
                    .map(|ident| {
                        json!({
                            "type": ident.kind.as_str(),
                            "value": "[REDACTED]",
                            "target": format!("profile.{}", ident.kind.as_str()),
                        })
                    })
                    .collect();
                if sample_rows.len() < 5 {
                    sample_rows.push(json!({
                        "row_number": row.row_number,
                        "redacted_source": truncate_utf8(&row.redacted, 300).0,
                        "identifiers": identifiers,
                        "attributes": attributes,
                        "events": events,
                        "events_filtered": outcome.events_filtered,
                    }));
                }
            }
            Err(error) => {
                rows_skipped += 1;
                if errors.len() < 20 {
                    errors.push(json!({
                        "row_number": row.row_number,
                        "field": error.field,
                        "code": error.code,
                        "message": error.message,
                    }));
                }
                if sample_rows.len() < 5 {
                    sample_rows.push(json!({
                        "row_number": row.row_number,
                        "redacted_source": truncate_utf8(&row.redacted, 300).0,
                        "error": {"field": error.field, "code": error.code, "message": error.message},
                    }));
                }
            }
        }
        let _ = row.decoded;
    }

    let required_checks: Vec<Value> = required_identifiers
        .iter()
        .map(|entry| {
            let ty = entry.get("type").and_then(Value::as_str).unwrap_or("");
            let required = entry
                .get("required")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            json!({
                "type": ty,
                "required": required,
                "present_in_sample": present_identifiers.iter().any(|p| p == ty),
                "source": entry.get("source").cloned().unwrap_or(Value::Null),
                "target": entry.get("target").cloned().unwrap_or(Value::Null),
            })
        })
        .collect();
    let required_ok = required_checks.iter().all(|entry| {
        !entry
            .get("required")
            .and_then(Value::as_bool)
            .unwrap_or(false)
            || entry
                .get("present_in_sample")
                .and_then(Value::as_bool)
                .unwrap_or(false)
    });

    Ok(json!({
        "source_format": mapping.dsl.source.format,
        "provider": mapping.provider(),
        "mapping_yaml": mapping_yaml,
        "mapping_json": mapping_json,
        "selectors": selectors,
        "headers": headers,
        "unmapped_columns": unmapped_columns,
        "unmapped_count": unmapped_columns.len(),
        "sample_rows": sample_rows,
        "rows_sampled": rows_sampled,
        "rows_mapped": rows_mapped,
        "rows_skipped": rows_skipped,
        "errors": errors,
        "required_identifiers": required_checks,
        "required_ids_ok": required_ok,
        "sample_bounded": true,
    }))
}

/// Deterministic JSON key ordering for YAML serialization/hash output,
/// independent of serde_json's `preserve_order` feature unification.
fn canonical_sorted_value(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut sorted: Vec<(&String, &Value)> = map.iter().collect();
            sorted.sort_by(|a, b| a.0.cmp(b.0));
            let mut out = serde_json::Map::new();
            for (key, child) in sorted {
                out.insert(key.clone(), canonical_sorted_value(child));
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.iter().map(canonical_sorted_value).collect()),
        other => other.clone(),
    }
}

fn selectors_for(mapping: &Mapping) -> Vec<Value> {
    let mut out: Vec<Value> = Vec::new();
    if let Some(profile) = &mapping.dsl.profile {
        for id in profile.identifiers.iter().flatten() {
            out.push(json!({
                "source": id.from,
                "target": format!("profile.{}", id.type_),
                "kind": "identifier",
                "required": id.required.unwrap_or(false),
                "transforms": id.transforms,
                "pii": matches!(id.type_.as_str(), "email" | "phone"),
            }));
        }
        if let Some(attrs) = &profile.attributes {
            for (name, spec) in attrs {
                out.push(json!({
                    "source": spec.from,
                    "target": format!("attributes.{name}"),
                    "kind": "attribute",
                    "type": spec.type_,
                    "pii": spec.pii.unwrap_or(false),
                    "transforms": spec.transforms,
                }));
            }
        }
        for attr_from in profile.attributes_from.iter().flatten() {
            out.push(json!({
                "source": attr_from.from,
                "target": "attributes.*",
                "kind": "attribute_dynamic",
                "exclude": attr_from.exclude,
                "pii": attr_from.pii,
            }));
        }
    }
    if let Some(events) = &mapping.dsl.events {
        if let Some(name) = &events.name {
            out.push(json!({
                "source": name.from,
                "target": "event.name",
                "kind": "event",
                "map": name.map,
            }));
        }
        if let Some(occ) = &events.occurred_at {
            out.push(json!({
                "source": occ.from,
                "target": "event.occurred_at",
                "kind": "event",
                "formats": occ.formats,
            }));
        }
        if let Some(props) = &events.properties {
            out.push(json!({
                "source": props.from,
                "target": "event.properties",
                "kind": "event_properties",
                "include": props.include,
                "exclude": props.exclude,
            }));
        }
    }
    out
}
