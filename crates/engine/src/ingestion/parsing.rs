use chrono::{DateTime, Duration, Utc};
use serde_json::{Map, Value};

use super::types::PII_KEYS;
use super::*;

#[derive(Debug, Clone)]
pub struct ParsedCall {
    pub call_type: CallType,
    pub user_id: Option<String>,
    pub anonymous_id: Option<String>,
    pub message_id: Option<String>,
    pub timestamp: Option<DateTime<Utc>>,
    pub event: Option<String>,
    pub name: Option<String>,
    pub group_id: Option<String>,
    pub previous_id: Option<String>,
    pub properties: Map<String, Value>,
    pub traits: Map<String, Value>,
    pub context: Map<String, Value>,
}

fn json_depth(v: &Value) -> usize {
    match v {
        Value::Object(m) => 1 + m.values().map(json_depth).max().unwrap_or(0),
        Value::Array(a) => 1 + a.iter().map(json_depth).max().unwrap_or(0),
        _ => 0,
    }
}

fn get_str<'a>(
    obj: &'a Map<String, Value>,
    field: &str,
) -> std::result::Result<Option<&'a str>, RecordError> {
    match obj.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.as_str())),
        Some(_) => Err(RecordError::invalid(field, "must be a string")),
    }
}

fn get_obj(
    obj: &Map<String, Value>,
    field: &str,
) -> std::result::Result<Map<String, Value>, RecordError> {
    match obj.get(field) {
        None | Some(Value::Null) => Ok(Map::new()),
        Some(Value::Object(m)) => {
            if m.len() > 500 {
                return Err(RecordError::invalid(field, "exceeds 500 keys"));
            }
            for k in m.keys() {
                if k.chars().count() > 256 {
                    return Err(RecordError::invalid(
                        field,
                        "property key exceeds 256 characters",
                    ));
                }
            }
            Ok(m.clone())
        }
        Some(_) => Err(RecordError::invalid(field, "must be an object")),
    }
}

pub(super) fn snake_ok(s: &str) -> bool {
    let mut chars = s.chars();
    match chars.next() {
        Some(c) if c.is_ascii_lowercase() => {}
        _ => return false,
    }
    s.len() <= 100
        && s.chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

/// Effective raw-retention window for ingest timestamp rejection
/// (`OPENENGAGE_RAW_RETENTION_DAYS`, default 30, clamped 7–90).
pub fn event_retention_days() -> i64 {
    std::env::var("OPENENGAGE_RAW_RETENTION_DAYS")
        .ok()
        .and_then(|v| v.trim().parse::<i64>().ok())
        .unwrap_or(RETENTION_DAYS)
        .clamp(MIN_RETENTION_DAYS, MAX_RETENTION_DAYS)
}

fn parse_timestamp(
    raw: &Value,
    now: DateTime<Utc>,
    retention_days: i64,
) -> std::result::Result<Option<DateTime<Utc>>, RecordError> {
    match raw {
        Value::Null => Ok(None),
        Value::String(s) => {
            let parsed = DateTime::parse_from_rfc3339(s)
                .map(|d| d.with_timezone(&Utc))
                .map_err(|_| {
                    RecordError::new(
                        422,
                        "invalid_timestamp",
                        "timestamp",
                        "unparseable timestamp",
                    )
                })?;
            if parsed > now + Duration::seconds(FUTURE_SKEW_SECONDS) {
                return Err(RecordError::new(
                    422,
                    "invalid_timestamp",
                    "timestamp",
                    "timestamp is more than 300s in the future",
                ));
            }
            if parsed < now - Duration::days(retention_days) {
                return Err(RecordError::new(
                    422,
                    "event_out_of_retention",
                    "timestamp",
                    "timestamp is older than the raw retention window",
                ));
            }
            Ok(Some(parsed))
        }
        _ => Err(RecordError::invalid(
            "timestamp",
            "must be an RFC 3339 string",
        )),
    }
}

/// Parse and validate one ingest envelope. Unknown top-level fields are
/// ignored (never stored or echoed).
pub fn parse_call(
    raw: &Value,
    forced: Option<CallType>,
    now: DateTime<Utc>,
) -> std::result::Result<ParsedCall, RecordError> {
    parse_call_with_retention(raw, forced, now, event_retention_days())
}

/// `parse_call` with an explicit retention window (callers with a
/// configured runtime pass `event_retention_days()` once per request).
pub fn parse_call_with_retention(
    raw: &Value,
    forced: Option<CallType>,
    now: DateTime<Utc>,
    retention_days: i64,
) -> std::result::Result<ParsedCall, RecordError> {
    let obj = match raw.as_object() {
        Some(o) => o,
        None => {
            return Err(RecordError::new(
                400,
                "invalid_payload",
                "",
                "envelope must be a JSON object",
            ));
        }
    };
    if json_depth(raw) > 32 {
        return Err(RecordError::new(
            422,
            "invalid_payload",
            "",
            "JSON nesting exceeds depth 32",
        ));
    }
    let call_type = match (forced, get_str(obj, "type")?) {
        (Some(t), _) => t,
        (None, Some(s)) => CallType::parse(s)
            .ok_or_else(|| RecordError::new(400, "invalid_payload", "type", "unknown call type"))?,
        (None, None) => {
            return Err(RecordError::new(
                400,
                "invalid_payload",
                "type",
                "missing call type",
            ));
        }
    };

    let user_id = get_str(obj, "userId")?.map(str::to_string);
    let anonymous_id = get_str(obj, "anonymousId")?.map(str::to_string);
    for (field, val) in [("userId", &user_id), ("anonymousId", &anonymous_id)] {
        if let Some(v) = val {
            if v.chars().count() > 256 {
                return Err(RecordError::invalid(field, "exceeds 256 characters"));
            }
        }
    }
    if user_id.is_none() && anonymous_id.is_none() {
        return Err(RecordError::new(
            400,
            "missing_identity",
            "userId",
            "at least one of userId or anonymousId is required",
        ));
    }

    let message_id = get_str(obj, "messageId")?.map(str::to_string);
    if let Some(m) = &message_id {
        if m.chars().count() > MESSAGE_ID_MAX_CHARS {
            return Err(RecordError::invalid("messageId", "exceeds 100 characters"));
        }
        if m.is_empty() {
            return Err(RecordError::invalid("messageId", "must not be empty"));
        }
    }

    let timestamp = match obj.get("timestamp") {
        Some(v) => parse_timestamp(v, now, retention_days)?,
        None => None,
    };

    let properties = get_obj(obj, "properties")?;
    let traits = get_obj(obj, "traits")?;
    let context = get_obj(obj, "context")?;

    let event = match call_type {
        CallType::Track => {
            let e = get_str(obj, "event")?
                .ok_or_else(|| RecordError::invalid("event", "event is required for track"))?;
            if !snake_ok(e) {
                return Err(RecordError::invalid(
                    "event",
                    "event must match ^[a-z][a-z0-9_]*$",
                ));
            }
            Some(e.to_string())
        }
        _ => None,
    };

    let name = match get_str(obj, "name")? {
        Some(n) if n.chars().count() <= 256 => Some(n.to_string()),
        Some(_) => return Err(RecordError::invalid("name", "exceeds 256 characters")),
        None => None,
    };

    let group_id = match call_type {
        CallType::Group => {
            let g = get_str(obj, "groupId")?
                .ok_or_else(|| RecordError::invalid("groupId", "groupId is required for group"))?;
            if g.chars().count() > 256 {
                return Err(RecordError::invalid("groupId", "exceeds 256 characters"));
            }
            Some(g.to_string())
        }
        _ => None,
    };

    let previous_id = match call_type {
        CallType::Alias => {
            let p = get_str(obj, "previousId")?.ok_or_else(|| {
                RecordError::invalid("previousId", "previousId is required for alias")
            })?;
            if user_id.is_none() {
                return Err(RecordError::invalid(
                    "userId",
                    "userId is required for alias",
                ));
            }
            if p.chars().count() > 256 {
                return Err(RecordError::invalid("previousId", "exceeds 256 characters"));
            }
            Some(p.to_string())
        }
        _ => None,
    };

    Ok(ParsedCall {
        call_type,
        user_id,
        anonymous_id,
        message_id,
        timestamp,
        event,
        name,
        group_id,
        previous_id,
        properties,
        traits,
        context,
    })
}

const ALLOWED_SOURCES: [&str; 4] = ["http", "batch", "sdk", "import"];

fn valid_source(source: &str) -> bool {
    ALLOWED_SOURCES.contains(&source)
}

fn validate_timestamp_bounds(
    timestamp: DateTime<Utc>,
    now: DateTime<Utc>,
    retention_days: i64,
) -> std::result::Result<(), RecordError> {
    if timestamp > now + Duration::seconds(FUTURE_SKEW_SECONDS) {
        return Err(RecordError::new(
            422,
            "invalid_timestamp",
            "timestamp",
            "timestamp is more than 300s in the future",
        ));
    }
    if timestamp < now - Duration::days(retention_days) {
        return Err(RecordError::new(
            422,
            "event_out_of_retention",
            "timestamp",
            "timestamp is older than the raw retention window",
        ));
    }
    Ok(())
}

fn validate_identifier_bound(value: &str, field: &str) -> std::result::Result<(), RecordError> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(RecordError::invalid(field, "must not be blank"));
    }
    if trimmed.chars().count() > 255 {
        return Err(RecordError::invalid(field, "exceeds 255 characters"));
    }
    Ok(())
}

/// Pre-validate parsed record fields against the database bounds so a bad
/// record is rejected per record instead of failing its whole chunk.
pub fn validate_parsed_record(
    parsed: &ParsedCall,
    source: &str,
    ctx: &RequestCtx,
) -> std::result::Result<(), RecordError> {
    if !valid_source(source) {
        return Err(RecordError::invalid("source", "unsupported source"));
    }
    if let Some(user_id) = &parsed.user_id {
        validate_identifier_bound(user_id, "userId")?;
    }
    if let Some(anonymous_id) = &parsed.anonymous_id {
        validate_identifier_bound(anonymous_id, "anonymousId")?;
    }
    if let Some(message_id) = &parsed.message_id {
        if message_id.is_empty() {
            return Err(RecordError::invalid("messageId", "must not be empty"));
        }
        if message_id.chars().count() > MESSAGE_ID_MAX_CHARS {
            return Err(RecordError::invalid("messageId", "exceeds 100 characters"));
        }
    }
    if parsed.call_type == CallType::Track {
        match parsed.event.as_deref() {
            Some(event) if snake_ok(event) => {}
            Some(_) => {
                return Err(RecordError::invalid(
                    "event",
                    "event must match ^[a-z][a-z0-9_]*$",
                ))
            }
            None => return Err(RecordError::invalid("event", "event is required for track")),
        }
    }
    if let Some(timestamp) = parsed.timestamp {
        validate_timestamp_bounds(timestamp, ctx.now, ctx.retention_days)?;
    }
    Ok(())
}

/// Pre-validate a prepared event against the `events.events` constraints
/// before it reaches the event-log repository.
pub fn validate_prepared_event(
    event: &open_engage_storage::event_log::PreparedEvent,
    ctx: &RequestCtx,
) -> std::result::Result<(), RecordError> {
    if event.user_id.is_empty()
        || event.user_id.chars().count() > 128
        || event.user_id.chars().any(char::is_whitespace)
    {
        return Err(RecordError::invalid(
            "userId",
            "must be 1..=128 characters without whitespace",
        ));
    }
    if !snake_ok(&event.event_type) {
        return Err(RecordError::invalid(
            "event",
            "event must match ^[a-z][a-z0-9_]*$",
        ));
    }
    if !event.properties.is_object() {
        return Err(RecordError::invalid("properties", "must be an object"));
    }
    if event
        .message_id
        .as_deref()
        .is_some_and(|m| m.chars().count() > MESSAGE_ID_MAX_CHARS)
    {
        return Err(RecordError::invalid("messageId", "exceeds 100 characters"));
    }
    if event
        .anonymous_id
        .as_deref()
        .is_some_and(|a| a.chars().count() > 255)
    {
        return Err(RecordError::invalid(
            "anonymousId",
            "exceeds 255 characters",
        ));
    }
    if !valid_source(&event.source) {
        return Err(RecordError::invalid("source", "unsupported source"));
    }
    validate_timestamp_bounds(event.occurred_at, ctx.now, ctx.retention_days)?;
    Ok(())
}

// ---------------------------------------------------------------- minimal JSON-schema validation

fn type_matches(expected: &str, v: &Value) -> bool {
    match expected {
        "string" => v.is_string(),
        "number" => v.is_number(),
        "integer" => v.as_i64().is_some() || v.as_u64().is_some(),
        "boolean" => v.is_boolean(),
        "object" => v.is_object(),
        "array" => v.is_array(),
        "null" => v.is_null(),
        _ => true,
    }
}

pub(super) fn validate_schema(
    schema: &Value,
    value: &Value,
    path: &str,
    errors: &mut Vec<(String, String)>,
) {
    let obj = match schema.as_object() {
        Some(o) => o,
        None => return,
    };
    if let Some(types) = obj.get("type") {
        let expected: Vec<String> = match types {
            Value::String(s) => vec![s.clone()],
            Value::Array(a) => a
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect(),
            _ => Vec::new(),
        };
        if !expected.is_empty() && !expected.iter().any(|t| type_matches(t, value)) {
            errors.push((
                path.to_string(),
                format!(
                    "expected type {}, got {}",
                    expected.join("|"),
                    json_kind(value)
                ),
            ));
            return;
        }
    }
    if let Some(enum_vals) = obj.get("enum").and_then(Value::as_array) {
        if !enum_vals.contains(value) {
            errors.push((path.to_string(), "value not in enum".to_string()));
        }
    }
    if let Some(c) = obj.get("const") {
        if c != value {
            errors.push((path.to_string(), "value does not equal const".to_string()));
        }
    }
    if let (Some(n), Some(min)) = (value.as_f64(), obj.get("minimum").and_then(Value::as_f64)) {
        if n < min {
            errors.push((path.to_string(), format!("below minimum {min}")));
        }
    }
    if let (Some(n), Some(max)) = (value.as_f64(), obj.get("maximum").and_then(Value::as_f64)) {
        if n > max {
            errors.push((path.to_string(), format!("above maximum {max}")));
        }
    }
    if let Some(s) = value.as_str() {
        if let Some(min) = obj.get("minLength").and_then(Value::as_u64) {
            if (s.chars().count() as u64) < min {
                errors.push((path.to_string(), "string shorter than minLength".into()));
            }
        }
        if let Some(max) = obj.get("maxLength").and_then(Value::as_u64) {
            if (s.chars().count() as u64) > max {
                errors.push((path.to_string(), "string longer than maxLength".into()));
            }
        }
    }
    if let Some(arr) = value.as_array() {
        if let Some(min) = obj.get("minItems").and_then(Value::as_u64) {
            if (arr.len() as u64) < min {
                errors.push((path.to_string(), "array shorter than minItems".into()));
            }
        }
        if let Some(item_schema) = obj.get("items") {
            for (i, item) in arr.iter().enumerate() {
                validate_schema(item_schema, item, &format!("{path}[{i}]"), errors);
            }
        }
    }
    if let Some(map) = value.as_object() {
        if let Some(required) = obj.get("required").and_then(Value::as_array) {
            for r in required.iter().filter_map(Value::as_str) {
                if !map.contains_key(r) {
                    errors.push((
                        format!("{path}.{r}"),
                        "required property missing".to_string(),
                    ));
                }
            }
        }
        let props = obj.get("properties").and_then(Value::as_object);
        if let Some(additional) = obj.get("additionalProperties") {
            for (k, v) in map {
                let declared = props.is_some_and(|p| p.contains_key(k));
                match (declared, additional) {
                    (false, Value::Bool(false)) => {
                        errors.push((
                            format!("{path}.{k}"),
                            "additional property not allowed".into(),
                        ));
                    }
                    (false, schema2) if schema2.is_object() => {
                        validate_schema(schema2, v, &format!("{path}.{k}"), errors);
                    }
                    _ => {}
                }
            }
        }
        if let Some(p) = props {
            for (k, sub) in p {
                if let Some(v) = map.get(k) {
                    validate_schema(sub, v, &format!("{path}.{k}"), errors);
                }
            }
        }
    }
}

fn json_kind(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

pub fn is_classified_key(key: &str) -> bool {
    PII_KEYS
        .iter()
        .any(|classified| key.eq_ignore_ascii_case(classified))
}

/// True when any object key at any depth is PII-classified. Used by the
/// set-based ingestion path to fall back to the full PII scrubber/vault path.
pub(super) fn contains_classified_key(map: &Map<String, Value>) -> bool {
    let mut pending: Vec<&Value> = Vec::new();
    for (key, child) in map {
        if is_classified_key(key) {
            return true;
        }
        pending.push(child);
    }
    while let Some(node) = pending.pop() {
        match node {
            Value::Object(map) => {
                for (key, child) in map {
                    if is_classified_key(key) {
                        return true;
                    }
                    pending.push(child);
                }
            }
            Value::Array(items) => pending.extend(items),
            _ => {}
        }
    }
    false
}

/// Import values may be deeper than the HTTP envelope limit. Visit every
/// object and array without promoting a nested identity to the profile vault.
fn sanitize_classified(value: &Value, redact: bool) -> Value {
    let mut result = value.clone();
    let mut pending = vec![&mut result];
    while let Some(node) = pending.pop() {
        match node {
            Value::Object(map) => {
                map.retain(|key, value| {
                    if !is_classified_key(key) {
                        return true;
                    }
                    if redact {
                        *value = Value::String("[redacted]".into());
                    }
                    redact
                });
                pending.extend(map.values_mut());
            }
            Value::Array(items) => pending.extend(items.iter_mut()),
            _ => {}
        }
    }
    result
}

pub fn strip_classified_value(value: &Value) -> Value {
    sanitize_classified(value, false)
}

pub fn redact_classified_value(value: &Value) -> Value {
    sanitize_classified(value, true)
}
