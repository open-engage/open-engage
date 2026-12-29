use chrono::{DateTime, Utc};
use serde_json::{Map, Value};
use std::collections::HashSet;
use uuid::Uuid;

use super::mapping::validate::{valid_attr_name, valid_event_name, RESERVED_ATTRS};
use super::transform::is_canonical_uuid;
use super::*;
use crate::identity::{self, IdentKind, IdentityKeys};
use crate::ingestion::{is_classified_key, strip_classified_value};

// ---------------------------------------------------------------------------
// Row mapping (03 §5.5/§5.6/§6.7 deterministic order)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct RawIdentifier {
    pub kind: IdentKind,
    pub raw: String,
    pub logical: String,
}

#[derive(Debug, Clone)]
pub struct MappedEvent {
    pub event_type: String,
    pub occurred_at: DateTime<Utc>,
    pub properties: Value,
    pub message_id: Option<String>,
    pub anonymous_id: Option<String>,
    pub event_id: Uuid,
}

#[derive(Debug, Clone)]
pub struct MappedConsent {
    pub channel: String,
    pub purpose: String,
    pub status: String,
    pub occurred_at: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Clone)]
pub struct RowOutcome {
    pub identifiers: Vec<RawIdentifier>,
    pub attributes: Map<String, Value>,
    pub write_null_keys: Vec<String>,
    pub pii_attributes: Map<String, Value>,
    pub consents: Vec<MappedConsent>,
    pub events: Vec<MappedEvent>,
    pub events_filtered: i64,
}

fn map_consents(
    m: &Mapping,
    root: &Value,
    vars: &RowVars,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<Vec<MappedConsent>, RowErr> {
    let mut out = Vec::new();
    let Some(profile) = &m.dsl.profile else {
        return Ok(out);
    };
    let Some(specs) = &profile.consents else {
        return Ok(out);
    };
    for (i, spec) in specs.iter().enumerate() {
        let field = format!("profile.consents[{i}]");
        let values = resolve_froms(&spec.from, root, vars);
        let Some(cell) = values.first() else {
            continue;
        };
        let text = match cell {
            Value::String(s) => s.trim().to_lowercase(),
            Value::Bool(b) => b.to_string(),
            Value::Number(n) => n.to_string(),
            Value::Null => continue,
            _ => {
                return Err(RowErr::new(
                    "import_row_invalid_consent",
                    &field,
                    "consent value must be a scalar",
                ))
            }
        };
        if text.is_empty() {
            continue;
        }
        let granted_custom: Vec<String> = spec
            .granted_values
            .clone()
            .unwrap_or_default()
            .iter()
            .map(|v| v.trim().to_lowercase())
            .collect();
        let denied_custom: Vec<String> = spec
            .denied_values
            .clone()
            .unwrap_or_default()
            .iter()
            .map(|v| v.trim().to_lowercase())
            .collect();
        let status = if granted_custom.contains(&text)
            || matches!(
                text.as_str(),
                "granted" | "opted_in" | "opted-in" | "true" | "yes" | "1" | "subscribed"
            ) {
            "granted"
        } else if denied_custom.contains(&text)
            || matches!(
                text.as_str(),
                "denied"
                    | "revoked"
                    | "opted_out"
                    | "opted-out"
                    | "false"
                    | "no"
                    | "0"
                    | "unsubscribed"
            )
        {
            "denied"
        } else {
            return Err(RowErr::new(
                "import_row_invalid_consent",
                &field,
                "unknown consent value; expected a granted/denied value",
            ));
        };
        let occurred_at = match &spec.occurred_at {
            Some(raw) => {
                let vals = resolve_froms(raw, root, vars);
                match vals.first().and_then(Value::as_str) {
                    Some(s) => chrono::DateTime::parse_from_rfc3339(s)
                        .map(|d| d.with_timezone(&chrono::Utc))
                        .unwrap_or(now),
                    None => now,
                }
            }
            None => now,
        };
        out.push(MappedConsent {
            channel: spec.channel.clone(),
            purpose: spec
                .purpose
                .clone()
                .unwrap_or_else(|| "marketing".to_string()),
            status: status.to_string(),
            occurred_at,
        });
    }
    Ok(out)
}

pub struct IdentityCtx<'a> {
    pub keys: &'a IdentityKeys,
    pub blocked: &'a [String],
}

pub(super) fn from_paths(raw: &Value) -> Vec<PathExpr> {
    match raw {
        Value::String(s) => parse_path(s).map(|p| vec![p]).unwrap_or_default(),
        Value::Array(arr) => arr
            .iter()
            .filter_map(|v| v.as_str())
            .filter_map(|s| parse_path(s).ok())
            .collect(),
        _ => Vec::new(),
    }
}

fn resolve_froms(raw: &Value, root: &Value, vars: &RowVars) -> Vec<Value> {
    from_paths(raw)
        .iter()
        .map(|p| resolve_path(p, root, vars))
        .collect()
}

fn spec_transforms(raw: &Option<Vec<Value>>) -> Vec<Transform> {
    match raw {
        Some(v) => parse_transforms(&Value::Array(v.clone())).unwrap_or_default(),
        None => Vec::new(),
    }
}

fn scalar_string(v: &Value, field: &str, code: &str) -> Result<String, RowErr> {
    canonical_scalar(v).ok_or_else(|| RowErr::new(code, field, "value must be a scalar"))
}

pub fn logical_identifier(kind: IdentKind, raw: &str) -> Result<String, String> {
    match kind {
        IdentKind::Email => identity::normalize_email(raw).map_err(|e| e.to_string()),
        IdentKind::Phone => identity::normalize_phone(raw).map_err(|e| e.to_string()),
        _ => {
            let t = raw.trim();
            if t.is_empty() || t.chars().count() > 255 {
                return Err("identifier must be 1..=255 chars".into());
            }
            Ok(t.to_string())
        }
    }
}

fn blocked_probe(kind: IdentKind, raw: &str) -> String {
    match kind {
        IdentKind::Email => raw
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .to_lowercase(),
        _ => raw.trim().to_lowercase(),
    }
}

/// Resolve + validate profile identifiers for one row (also used by parity).
pub fn map_identifiers(
    m: &Mapping,
    root: &Value,
    vars: &RowVars,
    ctx: &IdentityCtx<'_>,
) -> Result<Vec<RawIdentifier>, RowErr> {
    let profile = m.dsl.profile.as_ref();
    let on_error = profile.and_then(|p| p.on_error.clone());
    let mut out: Vec<RawIdentifier> = Vec::new();
    let Some(profile) = profile else {
        return Ok(out);
    };
    let Some(specs) = &profile.identifiers else {
        return Ok(out);
    };
    let mut required_missing: Option<String> = None;
    for (i, spec) in specs.iter().enumerate() {
        let field = format!("profile.identifiers[{i}]");
        let kind = IdentKind::parse(&spec.type_).unwrap_or(IdentKind::ExternalId);
        let values = resolve_froms(&spec.from, root, vars);
        let xs = spec_transforms(&spec.transforms);
        let mut v = apply_transforms(&values, &xs, &field)
            .map_err(|e| e.with_on_error(on_error.clone()))?;
        v = apply_spec_default(v, &spec.default);
        if v.is_null() {
            if spec.required.unwrap_or(false) && required_missing.is_none() {
                required_missing = Some(field.clone());
            }
            continue;
        }
        let raw = scalar_string(&v, &field, "import_row_invalid_identifier")
            .map_err(|e| e.with_on_error(on_error.clone()))?;
        if ctx
            .blocked
            .iter()
            .any(|b| b.to_lowercase() == blocked_probe(kind, &raw))
        {
            return Err(
                RowErr::new("identifier_blocked", &field, "identifier value is blocked")
                    .with_on_error(on_error),
            );
        }
        let logical = logical_identifier(kind, &raw).map_err(|_| {
            RowErr::new(
                "import_row_invalid_identifier",
                &field,
                "identifier failed normalization or validation",
            )
            .with_on_error(on_error.clone())
        })?;
        if logical.is_empty() {
            if spec.required.unwrap_or(false) && required_missing.is_none() {
                required_missing = Some(field.clone());
            }
            continue;
        }
        if !out
            .iter()
            .any(|r| r.kind.as_str() == kind.as_str() && r.logical == logical)
        {
            out.push(RawIdentifier { kind, raw, logical });
        }
    }
    if out.is_empty() && (m.profile_enabled() || m.events_enabled()) {
        return Err(RowErr::new(
            "import_row_missing_identifier",
            "profile.identifiers",
            "no identifier resolved for row",
        )
        .with_on_error(on_error));
    }
    if let Some(field) = required_missing {
        return Err(RowErr::new(
            "import_map_missing_field",
            &field,
            "required identifier resolved to null",
        )
        .with_on_error(on_error));
    }
    Ok(out)
}

fn snake_case_key(key: &str) -> String {
    let mut out = String::new();
    let mut prev_sep = true; // trims leading separators
    for c in key.chars() {
        if c.is_ascii_lowercase() || c.is_ascii_digit() {
            out.push(c);
            prev_sep = false;
        } else if c.is_ascii_uppercase() {
            out.push(c.to_ascii_lowercase());
            prev_sep = false;
        } else {
            if !prev_sep {
                out.push('_');
                prev_sep = true;
            }
        }
    }
    while out.ends_with('_') {
        out.pop();
    }
    if out.chars().next().is_some_and(|c| c.is_ascii_digit()) {
        format!("_{out}")
    } else {
        out
    }
}

pub fn map_row(
    m: &Mapping,
    root: &Value,
    vars: &RowVars,
    ctx: &IdentityCtx<'_>,
    import_id: Uuid,
    now: DateTime<Utc>,
    retention_days: i64,
) -> Result<RowOutcome, RowErr> {
    let profile = m.dsl.profile.as_ref();
    let profile_on_error = profile.and_then(|p| p.on_error.clone());
    let identifiers = map_identifiers(m, root, vars, ctx)?;

    let mut attributes: Map<String, Value> = Map::new();
    let mut write_null_keys: Vec<String> = Vec::new();
    let mut pii_attributes: Map<String, Value> = Map::new();

    if m.profile_enabled() {
        if let Some(profile) = profile {
            // (2) named attributes.
            if let Some(attrs) = &profile.attributes {
                for (name, spec) in attrs {
                    let field = format!("profile.attributes.{name}");
                    let values = spec
                        .from
                        .as_ref()
                        .map(|f| resolve_froms(f, root, vars))
                        .unwrap_or_default();
                    let xs = spec_transforms(&spec.transforms);
                    let mut v = apply_transforms(&values, &xs, &field)
                        .map_err(|e| e.with_on_error(profile_on_error.clone()))?;
                    v = apply_spec_default(v, &spec.default);
                    let ty = spec.type_.as_deref().unwrap_or("string");
                    let max_len = spec.max_length.unwrap_or(4096) as usize;
                    let v = coerce_value(&v, ty, max_len, &field)
                        .map_err(|e| e.with_on_error(profile_on_error.clone()))?;
                    if v.is_null() {
                        if spec.write_null.unwrap_or(false)
                            && !spec.pii.unwrap_or(false)
                            && !is_classified_key(name)
                        {
                            attributes.insert(name.clone(), Value::Null);
                            write_null_keys.push(name.clone());
                        }
                        continue;
                    }
                    // Data minimization: approved PII attributes keep the vault
                    // path (nested classified keys inside their values are
                    // stripped); unapproved classified attribute names are
                    // dropped rather than written to ordinary profile JSON.
                    if spec.pii.unwrap_or(false) {
                        pii_attributes.insert(name.clone(), strip_classified_value(&v));
                    } else if !is_classified_key(name) {
                        attributes.insert(name.clone(), strip_classified_value(&v));
                    }
                }
            }
            // (3) attributes_from expansions, source keys ascending.
            if let Some(list) = &profile.attributes_from {
                for item in list {
                    let field = "profile.attributes_from".to_string();
                    let from_value = resolve_froms(&item.from, root, vars)
                        .into_iter()
                        .next()
                        .unwrap_or(Value::Null);
                    if from_value.is_null() {
                        continue;
                    }
                    let obj = from_value.as_object().ok_or_else(|| {
                        RowErr::new(
                            "import_map_type_coercion_failed",
                            &field,
                            "attributes_from.from must be an object",
                        )
                        .with_on_error(profile_on_error.clone())
                    })?;
                    let exclude: HashSet<String> = item
                        .exclude
                        .clone()
                        .unwrap_or_default()
                        .into_iter()
                        .collect();
                    let pii_keys: HashSet<String> =
                        item.pii.clone().unwrap_or_default().into_iter().collect();
                    let max_len = item.max_length.unwrap_or(4096) as usize;
                    for (src_key, src_val) in obj {
                        if exclude.contains(src_key) {
                            continue;
                        }
                        let renamed = item
                            .rename
                            .as_ref()
                            .and_then(|r| r.get(src_key))
                            .cloned()
                            .unwrap_or_else(|| src_key.clone());
                        let key_transform = item.key_transform.as_deref().unwrap_or("none");
                        let target_key = if key_transform == "snake_case" {
                            snake_case_key(&renamed)
                        } else {
                            renamed.clone()
                        };
                        let key_invalid = !valid_attr_name(&target_key);
                        let reserved = RESERVED_ATTRS.contains(&target_key.as_str());
                        if reserved {
                            return Err(RowErr::new(
                                "import_map_reserved_attribute",
                                &field,
                                "dynamic attribute key is reserved",
                            )
                            .with_on_error(profile_on_error.clone()));
                        }
                        if key_invalid {
                            let code = if key_transform == "none" {
                                "import_map_transform_failed"
                            } else {
                                "import_map_reserved_attribute"
                            };
                            return Err(RowErr::new(code, &field, "invalid attribute key")
                                .with_on_error(profile_on_error.clone()));
                        }
                        if let Value::String(s) = src_val {
                            if s.chars().count() > max_len {
                                return Err(RowErr::new(
                                    "import_map_value_too_long",
                                    &field,
                                    "attribute value exceeds max_length",
                                )
                                .with_on_error(profile_on_error.clone()));
                            }
                        }
                        if pii_keys.contains(src_key) {
                            pii_attributes.insert(target_key, strip_classified_value(src_val));
                        } else if !is_classified_key(&target_key) {
                            if !src_val.is_null() {
                                write_null_keys.retain(|k| k != &target_key);
                            }
                            attributes.insert(target_key, strip_classified_value(src_val));
                        }
                    }
                }
            }
        }
    }

    let consents = if m.profile_enabled() {
        map_consents(m, root, vars, now)?
    } else {
        Vec::new()
    };

    // (4) events.
    let mut events: Vec<MappedEvent> = Vec::new();
    let mut events_filtered: i64 = 0;
    if m.events_enabled() {
        let (mapped, filtered) =
            map_events(m, root, vars, import_id, now, retention_days, &identifiers)?;
        events = mapped;
        events_filtered = filtered;
    }
    let _ = ctx;
    Ok(RowOutcome {
        identifiers,
        attributes,
        write_null_keys,
        pii_attributes,
        consents,
        events,
        events_filtered,
    })
}

fn map_events(
    m: &Mapping,
    root: &Value,
    vars: &RowVars,
    import_id: Uuid,
    now: DateTime<Utc>,
    retention_days: i64,
    identifiers: &[RawIdentifier],
) -> Result<(Vec<MappedEvent>, i64), RowErr> {
    let Some(ev) = m.dsl.events.as_ref() else {
        return Ok((Vec::new(), 0));
    };
    let on_error = ev.on_error.clone();
    let mode = ev.mode.as_deref().unwrap_or("row");
    let mut items: Vec<(Value, Option<i64>)> = Vec::new();
    if mode == "json_array" {
        let arr_path =
            parse_path(ev.array_path.as_deref().unwrap_or("$")).unwrap_or(PathExpr::Root);
        let arr = resolve_path(&arr_path, root, vars);
        match arr {
            Value::Null => return Ok((Vec::new(), 1)),
            Value::Array(list) => {
                if list.is_empty() {
                    return Ok((Vec::new(), 1));
                }
                for (i, item) in list.into_iter().enumerate() {
                    items.push((item, Some(i as i64)));
                }
            }
            _ => {
                return Err(RowErr::new(
                    "import_map_type_coercion_failed",
                    "events.array_path",
                    "array_path must resolve to an array",
                )
                .with_on_error(on_error));
            }
        }
    } else {
        items.push((root.clone(), None));
    }

    let mut out: Vec<MappedEvent> = Vec::new();
    let mut filtered: i64 = 0;
    for (item_root, item_index) in &items {
        let mut item_vars = vars.clone();
        item_vars.item_index = *item_index;
        match map_one_event(
            m,
            ev,
            root,
            item_root,
            &item_vars,
            import_id,
            now,
            retention_days,
            identifiers,
        ) {
            Ok(Some(me)) => out.push(me),
            Ok(None) => filtered += 1,
            Err(e) => return Err(e.with_on_error(on_error.clone())),
        }
    }
    Ok((out, filtered))
}

#[allow(clippy::too_many_arguments)]
fn map_one_event(
    m: &Mapping,
    ev: &EventsCfg,
    outer_root: &Value,
    item_root: &Value,
    vars: &RowVars,
    import_id: Uuid,
    now: DateTime<Utc>,
    retention_days: i64,
    identifiers: &[RawIdentifier],
) -> Result<Option<MappedEvent>, RowErr> {
    // Event name resolution (03 §5.6 steps 1-5).
    let name_spec = ev.name.as_ref();
    let src_name: Option<String> = match name_spec.and_then(|n| n.from.as_ref()) {
        Some(from) => {
            let v = resolve_froms(from, item_root, vars)
                .into_iter()
                .find(|v| !v.is_null())
                .unwrap_or(Value::Null);
            canonical_scalar(&v)
        }
        None => None,
    };
    let target: String = match &src_name {
        Some(src) => {
            // Filter globs on pre-map name; exclude wins.
            let (include, exclude) = match &ev.filter {
                Some(f) => (
                    f.include.clone().unwrap_or_else(|| vec!["*".into()]),
                    f.exclude.clone().unwrap_or_default(),
                ),
                None => (vec!["*".into()], Vec::new()),
            };
            if exclude.iter().any(|g| glob_match(g, src)) {
                return Ok(None);
            }
            if !include.iter().any(|g| glob_match(g, src)) {
                return Ok(None);
            }
            match name_spec.and_then(|n| n.map.as_ref()) {
                Some(map) if !map.is_empty() => match map.get(src) {
                    Some(t) => t.clone(),
                    None => {
                        let ou = name_spec
                            .and_then(|n| n.on_unmapped.as_deref())
                            .unwrap_or("error");
                        if ou == "skip" {
                            return Ok(None);
                        }
                        return Err(RowErr::new(
                            "import_row_event_name_not_allowed",
                            "events.name",
                            "event name has no mapping",
                        ));
                    }
                },
                _ => src.clone(),
            }
        }
        None => match name_spec.and_then(|n| n.default.clone()) {
            Some(d) => d,
            None => {
                return Err(RowErr::new(
                    "import_row_missing_event_name",
                    "events.name",
                    "no event name and no default",
                ));
            }
        },
    };
    if !valid_event_name(&target) {
        return Err(RowErr::new(
            "import_row_event_name_invalid",
            "events.name",
            "event type must be snake_case",
        ));
    }

    // occurred_at.
    let Some(occ) = ev.occurred_at.as_ref() else {
        return Err(RowErr::new(
            "import_map_missing_field",
            "events.occurred_at",
            "events.occurred_at is required",
        ));
    };
    let occ_field = "events.occurred_at".to_string();
    let occ_raw = occ
        .from
        .as_ref()
        .map(|f| {
            resolve_froms(f, item_root, vars)
                .into_iter()
                .find(|v| !v.is_null())
                .unwrap_or(Value::Null)
        })
        .unwrap_or(Value::Null);
    if occ_raw.is_null() || occ_raw.as_str() == Some("") {
        return Err(RowErr::new(
            "import_map_missing_field",
            &occ_field,
            "occurred_at resolved to null",
        ));
    }
    let formats = occ.formats.clone().unwrap_or_else(|| vec!["auto".into()]);
    let occurred_at =
        parse_date_value(&occ_raw, &formats, occ.pattern.as_deref()).ok_or_else(|| {
            RowErr::new(
                "import_map_date_parse_failed",
                &occ_field,
                "could not parse timestamp",
            )
        })?;
    if occurred_at > now + chrono::Duration::seconds(crate::ingestion::FUTURE_SKEW_SECONDS) {
        return Err(RowErr::new(
            "invalid_timestamp",
            &occ_field,
            "occurred_at is more than 300s in the future",
        ));
    }
    let cutoff = now - chrono::Duration::days(retention_days.max(0));
    if occurred_at < cutoff {
        return Err(RowErr::new(
            "event_out_of_retention",
            &occ_field,
            "occurred_at is before the retention cutoff",
        ));
    }

    // properties.
    let props_spec = ev.properties.as_ref();
    let (include, exclude, rename, max_bytes) = match props_spec {
        Some(p) => (
            p.include.clone().unwrap_or_else(|| vec!["*".into()]),
            p.exclude.clone().unwrap_or_default(),
            p.rename.clone().unwrap_or_default(),
            p.max_bytes.unwrap_or(32_768),
        ),
        None => (
            vec!["*".into()],
            Vec::new(),
            std::collections::BTreeMap::new(),
            32_768,
        ),
    };
    let from_path = props_spec.and_then(|p| p.from.as_deref()).unwrap_or("$");
    let from_expr = parse_path(from_path).unwrap_or(PathExpr::Root);
    let src_obj_val = resolve_path(&from_expr, item_root, vars);
    let src_obj: Map<String, Value> = match &src_obj_val {
        Value::Null => Map::new(),
        Value::Object(o) => o.clone(),
        _ => {
            return Err(RowErr::new(
                "import_map_type_coercion_failed",
                "events.properties.from",
                "properties source must be an object",
            ));
        }
    };
    let mut properties: Map<String, Value> = Map::new();
    for (k, v) in &src_obj {
        if !include.iter().any(|g| glob_match(g, k)) {
            continue;
        }
        if exclude.iter().any(|g| glob_match(g, k)) {
            continue;
        }
        let target_key = rename.get(k).cloned().unwrap_or_else(|| k.clone());
        properties.insert(target_key, v.clone());
    }
    if let Some(map) = props_spec.and_then(|p| p.map.as_ref()) {
        for (name, spec) in map {
            let field = format!("events.properties.map.{name}");
            let values = spec
                .from
                .as_ref()
                .map(|f| resolve_froms(f, item_root, vars))
                .unwrap_or_default();
            let xs = spec_transforms(&spec.transforms);
            let mut v = apply_transforms(&values, &xs, &field)?;
            v = apply_spec_default(v, &spec.default);
            let ty = spec.type_.as_deref().unwrap_or("string");
            let v = coerce_value(&v, ty, spec.max_length.unwrap_or(4096) as usize, &field)?;
            if v.is_null() {
                continue;
            }
            properties.insert(name.clone(), v);
        }
    }
    if properties.contains_key("__import_id") {
        return Err(RowErr::new(
            "import_map_reserved_attribute",
            "events.properties.__import_id",
            "__import_id is reserved for import tagging",
        ));
    }
    // Data minimization: classified keys are dropped at any depth before the
    // properties are sized, deduped or written (imports have no vault routing
    // for event properties, and nested values are never promoted).
    let props_value = strip_classified_value(&Value::Object(properties));
    // DB CHECK caps properties at 32768 bytes; count the injected tag too.
    let effective_max = (max_bytes as usize).min(32_768);
    let tag_bytes = format!("\"__import_id\":\"{import_id}\"").len() + 1;
    let ser_len = serde_json::to_string(&props_value)
        .map(|s| s.len())
        .unwrap_or(usize::MAX);
    if ser_len + tag_bytes > effective_max && ser_len > 2 {
        return Err(RowErr::new(
            "import_row_properties_too_large",
            "events.properties",
            "serialized properties exceed max_bytes",
        ));
    }

    // dedupe / event_id (dedupe $ = outer row).
    let (event_id, message_id) = derive_dedupe(m, outer_root, vars, occurred_at)?;
    let anonymous_id = identifiers
        .iter()
        .find(|i| i.kind == IdentKind::AnonymousId)
        .map(|i| i.logical.clone());
    Ok(Some(MappedEvent {
        event_type: target,
        occurred_at,
        properties: props_value,
        message_id,
        anonymous_id,
        event_id,
    }))
}

fn derive_dedupe(
    m: &Mapping,
    outer_root: &Value,
    vars: &RowVars,
    occurred_at: DateTime<Utc>,
) -> Result<(Uuid, Option<String>), RowErr> {
    let ns = m.dedupe_namespace();
    let dd = m.dsl.dedupe.as_ref();
    let mode = dd.and_then(|d| d.mode.as_deref()).unwrap_or("hash");
    match mode {
        "none" => Ok((Uuid::now_v7(), None)),
        "source_id" => {
            let from = dd.and_then(|d| d.from.as_deref()).unwrap_or("$");
            let expr = parse_path(from).unwrap_or(PathExpr::Root);
            let v = resolve_path(&expr, outer_root, vars);
            if v.is_null() {
                return Err(RowErr::new(
                    "import_map_missing_field",
                    "dedupe.from",
                    "source_id resolved to null",
                ));
            }
            let s = canonical_scalar(&v).ok_or_else(|| {
                RowErr::new(
                    "import_map_type_coercion_failed",
                    "dedupe.from",
                    "source_id must be a scalar",
                )
            })?;
            if s.chars().count() > 100 {
                return Err(RowErr::new(
                    "import_map_value_too_long",
                    "dedupe.from",
                    "message_id exceeds 100 chars",
                ));
            }
            if is_canonical_uuid(&s) {
                let id = s
                    .to_lowercase()
                    .parse::<Uuid>()
                    .unwrap_or_else(|_| Uuid::now_v7());
                return Ok((id, Some(s)));
            }
            let material = format!("oe-import-event-v1\n{ns}\n{s}");
            Ok((derive_event_id(occurred_at, &material), Some(s)))
        }
        _ => {
            let fields: Vec<String> = dd
                .and_then(|d| d.fields.clone())
                .unwrap_or_else(|| vec!["$__file_sha256".into(), "$__row_number".into()]);
            let mut parts: Vec<String> = Vec::new();
            for f in &fields {
                let expr = parse_path(f).unwrap_or(PathExpr::Root);
                let v = resolve_path(&expr, outer_root, vars);
                parts.push(canonical_value(&v));
            }
            let material = format!("oe-import-event-v1\n{ns}\n{}", parts.join("\n"));
            Ok((derive_event_id(occurred_at, &material), None))
        }
    }
}
