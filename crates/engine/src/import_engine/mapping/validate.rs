use std::collections::HashSet;

use super::parse::prob;
use super::*;
use crate::import_engine::{
    parse_path, parse_transforms, path_top_key, FieldProblem, DATE_FORMATS, KNOWN_TRANSFORMS,
    MAX_LINE_BYTES_CAP, MAX_ROW_BYTES_CAP,
};
use serde_json::Value;

const PROVIDERS: &[&str] = &["generic"];
pub(crate) const RESERVED_ATTRS: &[&str] = &[
    "user_id",
    "anonymous_id",
    "created_at",
    "updated_at",
    "merged_into",
    "deleted_at",
    "__import_id",
];

pub(crate) fn valid_attr_name(name: &str) -> bool {
    let mut chars = name.chars();
    match chars.next() {
        Some(c) if c.is_ascii_lowercase() => {}
        _ => return false,
    }
    name.len() <= 64
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

pub(crate) fn valid_event_name(name: &str) -> bool {
    let mut chars = name.chars();
    match chars.next() {
        Some(c) if c.is_ascii_lowercase() => {}
        _ => return false,
    }
    name.len() <= 100
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

fn check_transforms(raw: &Option<Vec<Value>>, field: &str, errs: &mut Vec<FieldProblem>) {
    let Some(raw) = raw else { return };
    let transforms = match parse_transforms(&Value::Array(raw.clone())) {
        Ok(t) => t,
        Err(m) => {
            errs.push(prob(field, "import_dsl_invalid_value", &m));
            return;
        }
    };
    for t in &transforms {
        if !KNOWN_TRANSFORMS.contains(&t.name.as_str()) {
            errs.push(prob(
                field,
                "import_dsl_unknown_transform",
                "unknown transform",
            ));
            continue;
        }
        let argc_ok = match t.name.as_str() {
            "trim" | "lowercase" | "uppercase" | "parse_number" | "parse_int" | "parse_bool"
            | "parse_json" | "hash_sha256" => t.args.is_empty(),
            "parse_date" => {
                let f = t.args.first().and_then(|a| a.as_str()).unwrap_or("auto");
                if !DATE_FORMATS.contains(&f) {
                    errs.push(prob(
                        field,
                        "import_dsl_invalid_value",
                        "unknown date format",
                    ));
                    false
                } else if f == "strptime" {
                    let pat_ok = t
                        .args
                        .get(1)
                        .and_then(|a| a.as_str())
                        .is_some_and(|p| !p.is_empty());
                    if !pat_ok {
                        errs.push(prob(
                            field,
                            "import_dsl_invalid_value",
                            "parse_date strptime requires a pattern argument",
                        ));
                    }
                    pat_ok && t.args.len() <= 2
                } else {
                    t.args.len() <= 2
                }
            }
            "concat" => t.args.len() <= 1 && t.args.first().is_none_or(|a| a.is_string()),
            "default" => t.args.len() == 1,
            "prefix" | "suffix" => t.args.len() == 1 && t.args[0].is_string(),
            "regex_replace" => {
                t.args.len() == 2
                    && t.args[0].as_str().is_some_and(|s| s.chars().count() <= 256)
                    && t.args[1].as_str().is_some_and(|s| s.chars().count() <= 256)
            }
            _ => true,
        };
        if !argc_ok {
            errs.push(prob(
                field,
                "import_dsl_invalid_value",
                "invalid transform arguments",
            ));
        }
    }
}

fn check_from_paths(raw: &Value, field: &str, errs: &mut Vec<FieldProblem>) {
    let paths: Vec<String> = match raw {
        Value::String(s) => vec![s.clone()],
        Value::Array(arr) => arr
            .iter()
            .filter_map(|v| v.as_str().map(|s| s.to_string()))
            .collect(),
        _ => {
            errs.push(prob(
                field,
                "import_dsl_invalid_value",
                "from must be a path or list of paths",
            ));
            return;
        }
    };
    if paths.is_empty() || paths.len() > 8 {
        errs.push(prob(
            field,
            "import_dsl_invalid_value",
            "from must have 1..8 paths",
        ));
        return;
    }
    for p in &paths {
        if parse_path(p).is_err() {
            errs.push(prob(field, "import_dsl_invalid_path", "invalid value path"));
        }
    }
}

fn check_on_error(v: &Option<String>, field: &str, errs: &mut Vec<FieldProblem>) {
    if let Some(v) = v {
        if !matches!(v.as_str(), "skip" | "quarantine" | "fail") {
            errs.push(prob(
                field,
                "import_dsl_invalid_value",
                "on_error must be skip|quarantine|fail",
            ));
        }
    }
}

fn check_attr_spec(spec: &AttrSpec, field: &str, errs: &mut Vec<FieldProblem>, require_from: bool) {
    match &spec.from {
        Some(f) => check_from_paths(f, &format!("{field}.from"), errs),
        None if require_from => {
            errs.push(prob(
                &format!("{field}.from"),
                "import_dsl_missing_field",
                "from is required",
            ));
        }
        None => {}
    }
    if let Some(t) = &spec.type_ {
        if !matches!(
            t.as_str(),
            "string" | "number" | "int" | "bool" | "datetime" | "json"
        ) {
            errs.push(prob(
                &format!("{field}.type"),
                "import_dsl_invalid_value",
                "unknown value type",
            ));
        }
    }
    if let Some(ml) = spec.max_length {
        if ml == 0 || ml > 65_536 {
            errs.push(prob(
                &format!("{field}.max_length"),
                "import_dsl_invalid_value",
                "max_length out of range",
            ));
        }
    }
    check_transforms(&spec.transforms, &format!("{field}.transforms"), errs);
}

pub fn validate_mapping(m: &Mapping) -> Result<(), Vec<FieldProblem>> {
    let mut errs: Vec<FieldProblem> = Vec::new();
    let d = &m.dsl;
    if d.dsl_version != Some(1) {
        errs.push(prob(
            "dsl_version",
            "import_dsl_unsupported_version",
            "dsl_version must be 1",
        ));
    }
    if let Some(name) = &d.name {
        if name.is_empty() || name.chars().count() > 100 {
            errs.push(prob(
                "name",
                "import_dsl_invalid_value",
                "name must be 1..100 chars",
            ));
        }
    }
    if let Some(p) = &d.provider {
        if !PROVIDERS.contains(&p.as_str()) {
            errs.push(prob(
                "provider",
                "import_dsl_unknown_provider",
                "unknown provider",
            ));
        }
    }
    // source
    let src = &d.source;
    if !matches!(src.format.as_str(), "csv" | "ndjson") {
        errs.push(prob(
            "source.format",
            "import_dsl_invalid_value",
            "format must be csv|ndjson",
        ));
    }
    if let Some(enc) = &src.encoding {
        if enc != "utf-8" {
            errs.push(prob(
                "source.encoding",
                "import_dsl_invalid_value",
                "only utf-8 is supported",
            ));
        }
    }
    if let Some(n) = src.max_row_bytes {
        if !(1024..=MAX_ROW_BYTES_CAP).contains(&n) {
            errs.push(prob(
                "source.max_row_bytes",
                "import_dsl_invalid_value",
                "max_row_bytes out of range",
            ));
        }
    }
    if let Some(csv) = &src.csv {
        for (val, field) in [
            (&csv.delimiter, "source.csv.delimiter"),
            (&csv.quote, "source.csv.quote"),
        ] {
            if let Some(v) = val {
                if v.chars().count() != 1 || !v.is_ascii() {
                    errs.push(prob(
                        field,
                        "import_dsl_invalid_value",
                        "must be a single ASCII char",
                    ));
                }
            }
        }
        if let Some(e) = &csv.escape {
            if e.chars().count() > 1 || !e.is_ascii() {
                errs.push(prob(
                    "source.csv.escape",
                    "import_dsl_invalid_value",
                    "escape must be 0..1 ASCII chars",
                ));
            }
        }
        if !csv.header() {
            match &csv.columns {
                Some(cols) if !cols.is_empty() && cols.iter().all(|c| !c.is_empty()) => {}
                _ => errs.push(prob(
                    "source.csv.columns",
                    "import_dsl_missing_field",
                    "columns required when header is false",
                )),
            }
        }
    }
    if let Some(nd) = &src.ndjson {
        if let Some(n) = nd.max_line_bytes {
            if !(1024..=MAX_LINE_BYTES_CAP).contains(&n) {
                errs.push(prob(
                    "source.ndjson.max_line_bytes",
                    "import_dsl_invalid_value",
                    "max_line_bytes out of range",
                ));
            }
        }
    }

    let profile_on = m.profile_enabled();
    let events_on = m.events_enabled();
    if !profile_on && !events_on {
        errs.push(prob(
            "profile.enabled|events.enabled",
            "import_dsl_missing_field",
            "at least one of profile.enabled / events.enabled must be true",
        ));
    }

    // profile
    if let Some(p) = &d.profile {
        check_on_error(&p.on_error, "profile.on_error", &mut errs);
        if profile_on {
            match &p.identifiers {
                Some(ids) if !ids.is_empty() && ids.len() <= 8 => {
                    for (i, id) in ids.iter().enumerate() {
                        let f = format!("profile.identifiers[{i}]");
                        if !matches!(
                            id.type_.as_str(),
                            "email" | "phone" | "external_id" | "anonymous_id"
                        ) {
                            errs.push(prob(
                                &format!("{f}.type"),
                                "import_dsl_invalid_identifier_type",
                                "unknown identifier type",
                            ));
                        }
                        check_from_paths(&id.from, &format!("{f}.from"), &mut errs);
                        check_transforms(&id.transforms, &format!("{f}.transforms"), &mut errs);
                    }
                }
                _ => errs.push(prob(
                    "profile.identifiers",
                    "import_dsl_missing_field",
                    "profile.identifiers (1..8) required when profile enabled",
                )),
            }
        }
        if let Some(attrs) = &p.attributes {
            if attrs.len() > 200 {
                errs.push(prob(
                    "profile.attributes",
                    "import_dsl_invalid_value",
                    "too many attributes",
                ));
            }
            for (name, spec) in attrs {
                if RESERVED_ATTRS.contains(&name.as_str()) || !valid_attr_name(name) {
                    errs.push(prob(
                        &format!("profile.attributes.{name}"),
                        "import_dsl_reserved_attribute",
                        "reserved or invalid attribute name",
                    ));
                }
                check_attr_spec(spec, &format!("profile.attributes.{name}"), &mut errs, true);
            }
        }
        if let Some(list) = &p.attributes_from {
            if list.len() > 10 {
                errs.push(prob(
                    "profile.attributes_from",
                    "import_dsl_invalid_value",
                    "at most 10 attributes_from entries",
                ));
            }
            for (i, item) in list.iter().enumerate() {
                let f = format!("profile.attributes_from[{i}]");
                check_from_paths(&item.from, &format!("{f}.from"), &mut errs);
                if let Some(kt) = &item.key_transform {
                    if !matches!(kt.as_str(), "snake_case" | "none") {
                        errs.push(prob(
                            &format!("{f}.key_transform"),
                            "import_dsl_invalid_value",
                            "key_transform must be snake_case|none",
                        ));
                    }
                }
                if let Some(ml) = item.max_length {
                    if ml == 0 || ml > 65_536 {
                        errs.push(prob(
                            &format!("{f}.max_length"),
                            "import_dsl_invalid_value",
                            "max_length out of range",
                        ));
                    }
                }
            }
        }
        if let Some(consents) = &p.consents {
            if consents.len() > 8 {
                errs.push(prob(
                    "profile.consents",
                    "import_dsl_invalid_value",
                    "at most 8 consent mappings",
                ));
            }
            for (i, spec) in consents.iter().enumerate() {
                let f = format!("profile.consents[{i}]");
                if !matches!(
                    spec.channel.as_str(),
                    "email" | "sms" | "push" | "webhook" | "in_app"
                ) {
                    errs.push(prob(
                        &format!("{f}.channel"),
                        "import_dsl_invalid_channel",
                        "unknown consent channel",
                    ));
                }
                if let Some(purpose) = &spec.purpose {
                    let ok = !purpose.is_empty()
                        && purpose.len() <= 100
                        && purpose.chars().enumerate().all(|(idx, c)| {
                            c.is_ascii_lowercase() || c == '_' || (idx > 0 && c.is_ascii_digit())
                        });
                    if !ok {
                        errs.push(prob(
                            &format!("{f}.purpose"),
                            "import_dsl_invalid_value",
                            "invalid consent purpose",
                        ));
                    }
                }
                check_from_paths(&spec.from, &format!("{f}.from"), &mut errs);
                if let Some(occ) = &spec.occurred_at {
                    check_from_paths(occ, &format!("{f}.occurred_at"), &mut errs);
                }
            }
        }
        if let Some(paths) = &p.pii_paths {
            for (i, path) in paths.iter().enumerate() {
                if parse_path(path).is_err() {
                    errs.push(prob(
                        &format!("profile.pii_paths[{i}]"),
                        "import_dsl_invalid_path",
                        "invalid pii path",
                    ));
                }
            }
        }
    }

    // events
    if let Some(e) = &d.events {
        check_on_error(&e.on_error, "events.on_error", &mut errs);
        let mode = e.mode.as_deref().unwrap_or("row");
        if !matches!(mode, "row" | "json_array") {
            errs.push(prob(
                "events.mode",
                "import_dsl_invalid_value",
                "mode must be row|json_array",
            ));
        }
        if mode == "json_array" {
            match &e.array_path {
                Some(p) if parse_path(p).is_ok() => {}
                Some(_) => errs.push(prob(
                    "events.array_path",
                    "import_dsl_invalid_path",
                    "invalid array_path",
                )),
                None => errs.push(prob(
                    "events.array_path",
                    "import_dsl_missing_field",
                    "array_path required for json_array mode",
                )),
            }
        }
        if events_on {
            match &e.occurred_at {
                Some(o) => {
                    match &o.from {
                        Some(f) => check_from_paths(f, "events.occurred_at.from", &mut errs),
                        None => errs.push(prob(
                            "events.occurred_at.from",
                            "import_dsl_missing_field",
                            "occurred_at.from required",
                        )),
                    }
                    if let Some(fmts) = &o.formats {
                        for f in fmts {
                            if !DATE_FORMATS.contains(&f.as_str()) {
                                errs.push(prob(
                                    "events.occurred_at.formats",
                                    "import_dsl_invalid_value",
                                    "unknown date format",
                                ));
                            }
                        }
                        if fmts.iter().any(|f| f == "strptime")
                            && o.pattern.as_deref().is_none_or(|p| p.is_empty())
                        {
                            errs.push(prob(
                                "events.occurred_at.pattern",
                                "import_dsl_missing_field",
                                "pattern required for strptime format",
                            ));
                        }
                    }
                }
                None => errs.push(prob(
                    "events.occurred_at",
                    "import_dsl_missing_field",
                    "events.occurred_at required when events enabled",
                )),
            }
            match &e.name {
                Some(n) => {
                    if n.from.is_none() && n.default.is_none() {
                        errs.push(prob(
                            "events.name.from",
                            "import_dsl_missing_field",
                            "events.name.from or default required",
                        ));
                    }
                    if let Some(from) = &n.from {
                        check_from_paths(from, "events.name.from", &mut errs);
                    }
                    if let Some(def) = &n.default {
                        if !valid_event_name(def) {
                            errs.push(prob(
                                "events.name.default",
                                "import_dsl_invalid_value",
                                "default event name must be snake_case",
                            ));
                        }
                    }
                    if let Some(map) = &n.map {
                        for v in map.values() {
                            if !valid_event_name(v) {
                                errs.push(prob(
                                    "events.name.map",
                                    "import_dsl_invalid_value",
                                    "mapped event name must be snake_case",
                                ));
                            }
                        }
                    }
                    if let Some(ou) = &n.on_unmapped {
                        if !matches!(ou.as_str(), "error" | "skip") {
                            errs.push(prob(
                                "events.name.on_unmapped",
                                "import_dsl_invalid_value",
                                "on_unmapped must be error|skip",
                            ));
                        }
                    }
                }
                None => errs.push(prob(
                    "events.name",
                    "import_dsl_missing_field",
                    "events.name.from or default required",
                )),
            }
            if let Some(props) = &e.properties {
                if let Some(mb) = props.max_bytes {
                    if mb == 0 || mb > 262_144 {
                        errs.push(prob(
                            "events.properties.max_bytes",
                            "import_dsl_invalid_value",
                            "max_bytes out of range",
                        ));
                    }
                }
                if let Some(from) = &props.from {
                    if parse_path(from).is_err() {
                        errs.push(prob(
                            "events.properties.from",
                            "import_dsl_invalid_path",
                            "invalid properties.from",
                        ));
                    }
                }
                if let Some(map) = &props.map {
                    for (name, spec) in map {
                        check_attr_spec(
                            spec,
                            &format!("events.properties.map.{name}"),
                            &mut errs,
                            true,
                        );
                    }
                }
                // PII-in-properties rule (03 §5.6).
                let from_is_root = props.from.as_deref().unwrap_or("$") == "$";
                let include_star = props
                    .include
                    .as_ref()
                    .is_some_and(|inc| inc.iter().any(|g| g == "*"));
                if mode == "row" && from_is_root && include_star {
                    let exclude: HashSet<String> = props
                        .exclude
                        .clone()
                        .unwrap_or_default()
                        .into_iter()
                        .collect();
                    let mut required_keys: HashSet<String> = HashSet::new();
                    if let Some(p) = &d.profile {
                        if let Some(ids) = &p.identifiers {
                            for id in ids {
                                for k in from_top_keys(&id.from) {
                                    required_keys.insert(k);
                                }
                            }
                        }
                        if let Some(attrs) = &p.attributes {
                            for spec in attrs.values() {
                                if spec.pii.unwrap_or(false) {
                                    if let Some(f) = &spec.from {
                                        for k in from_top_keys(f) {
                                            required_keys.insert(k);
                                        }
                                    }
                                }
                            }
                        }
                    }
                    if required_keys.iter().any(|k| !exclude.contains(k)) {
                        errs.push(prob(
                            "events.properties.include",
                            "import_dsl_pii_in_properties",
                            "identifier/PII top-level keys must be in events.properties.exclude when include contains *",
                        ));
                    }
                }
            }
            // Event rows still need identity: identifiers must exist somewhere.
            let has_ids = d
                .profile
                .as_ref()
                .and_then(|p| p.identifiers.as_ref())
                .is_some_and(|ids| !ids.is_empty());
            if !has_ids {
                errs.push(prob(
                    "profile.identifiers",
                    "import_dsl_missing_field",
                    "identifiers required to resolve event users",
                ));
            }
        }
    }

    // dedupe
    if events_on {
        if let Some(dd) = &d.dedupe {
            let mode = dd.mode.as_deref().unwrap_or("hash");
            if !matches!(mode, "hash" | "source_id" | "none") {
                errs.push(prob(
                    "dedupe.mode",
                    "import_dsl_invalid_value",
                    "mode must be hash|source_id|none",
                ));
            }
            if mode == "source_id" {
                match &dd.from {
                    Some(f) if parse_path(f).is_ok() => {}
                    Some(_) => errs.push(prob(
                        "dedupe.from",
                        "import_dsl_invalid_path",
                        "invalid dedupe.from",
                    )),
                    None => errs.push(prob(
                        "dedupe.from",
                        "import_dsl_missing_field",
                        "dedupe.from required for source_id mode",
                    )),
                }
            }
            if mode == "hash" {
                if let Some(fields) = &dd.fields {
                    if fields.is_empty() || fields.len() > 8 {
                        errs.push(prob(
                            "dedupe.fields",
                            "import_dsl_invalid_value",
                            "hash fields must be 1..8 paths",
                        ));
                    }
                    for f in fields {
                        if parse_path(f).is_err() {
                            errs.push(prob(
                                "dedupe.fields",
                                "import_dsl_invalid_path",
                                "invalid dedupe field path",
                            ));
                        }
                    }
                }
            }
            if mode == "none" && dd.allow_non_idempotent != Some(true) {
                errs.push(prob(
                    "dedupe.allow_non_idempotent",
                    "import_dsl_invalid_value",
                    "mode none requires allow_non_idempotent: true",
                ));
            }
        }
    }

    // chunking
    if let Some(c) = &d.chunking {
        if let Some(rpb) = c.rows_per_batch {
            let ok = if events_on {
                (50..=500).contains(&rpb)
            } else {
                (1..=500).contains(&rpb)
            };
            if !ok {
                errs.push(prob(
                    "chunking.rows_per_batch",
                    "import_dsl_invalid_chunk_size",
                    "rows_per_batch out of range",
                ));
            }
            if let Some(rpc) = c.rows_per_chunk {
                if rpc < rpb || rpc > 50_000 {
                    errs.push(prob(
                        "chunking.rows_per_chunk",
                        "import_dsl_invalid_chunk_size",
                        "rows_per_chunk must be >= rows_per_batch and <= 50000",
                    ));
                }
            }
        }
        if let Some(mr) = c.max_rows {
            if mr == 0 {
                errs.push(prob(
                    "chunking.max_rows",
                    "import_dsl_invalid_chunk_size",
                    "max_rows must be >= 1",
                ));
            }
        }
    }

    // error_handling
    if let Some(eh) = &d.error_handling {
        check_on_error(&eh.on_error, "error_handling.on_error", &mut errs);
        if let Some(r) = eh.max_error_rate {
            if !(0.0..=1.0).contains(&r) {
                errs.push(prob(
                    "error_handling.max_error_rate",
                    "import_dsl_invalid_value",
                    "max_error_rate must be 0..1",
                ));
            }
        }
        if let Some(t) = eh.quarantine_raw_truncate_bytes {
            if !(64..=4096).contains(&t) {
                errs.push(prob(
                    "error_handling.quarantine_raw_truncate_bytes",
                    "import_dsl_invalid_value",
                    "truncate bytes must be 64..4096",
                ));
            }
        }
    }

    // parity
    if let Some(p) = &d.parity {
        if let Some(ss) = p.sample_size {
            if !(1..=1000).contains(&ss) {
                errs.push(prob(
                    "parity.sample_size",
                    "import_dsl_invalid_value",
                    "sample_size must be 1..1000",
                ));
            }
        }
        if let Some(r) = p.max_error_rate {
            if !(0.0..=1.0).contains(&r) {
                errs.push(prob(
                    "parity.max_error_rate",
                    "import_dsl_invalid_value",
                    "max_error_rate must be 0..1",
                ));
            }
        }
        if let Some(exp) = &p.expected {
            for (v, f) in [
                (exp.rows, "parity.expected.rows"),
                (exp.profiles, "parity.expected.profiles"),
                (exp.events, "parity.expected.events"),
            ] {
                if let Some(v) = v {
                    if v < 0 {
                        errs.push(prob(
                            f,
                            "import_dsl_invalid_value",
                            "expected counts must be >= 0",
                        ));
                    }
                }
            }
        }
    }

    if errs.is_empty() {
        Ok(())
    } else {
        Err(errs)
    }
}

pub(crate) fn from_top_keys(from: &Value) -> Vec<String> {
    let mut out = Vec::new();
    match from {
        Value::String(s) => {
            if let Ok(p) = parse_path(s) {
                if let Some(k) = path_top_key(&p) {
                    out.push(k);
                }
            }
        }
        Value::Array(arr) => {
            for v in arr {
                out.extend(from_top_keys(v));
            }
        }
        _ => {}
    }
    out
}
