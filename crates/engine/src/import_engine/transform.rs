use super::*;
use chrono::{DateTime, NaiveDate, NaiveDateTime, SecondsFormat, Utc};
use serde_json::Value;
use sha2::{Digest, Sha256};
use uuid::Uuid;

// ---------------------------------------------------------------------------
// Paths (03 §5.2 subset)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub enum Segment {
    Key(String),
    Index(usize),
}

#[derive(Debug, Clone, PartialEq)]
pub enum PathExpr {
    Root,
    Var(String),
    Segments(Vec<Segment>),
}

pub fn parse_path(input: &str) -> Result<PathExpr, String> {
    let s = input.trim();
    if s == "$" {
        return Ok(PathExpr::Root);
    }
    if let Some(var) = s.strip_prefix("$__") {
        const VARS: &[&str] = &[
            "file_index",
            "file_name",
            "file_sha256",
            "row_number",
            "byte_offset",
            "item_index",
        ];
        if VARS.contains(&var) && var.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return Ok(PathExpr::Var(var.to_string()));
        }
        return Err(format!("unknown row variable ${var}"));
    }
    let rest = s
        .strip_prefix('$')
        .ok_or_else(|| "path must start with $".to_string())?;
    if rest.is_empty() {
        return Ok(PathExpr::Root);
    }
    let bytes = rest.as_bytes();
    let mut i = 0usize;
    let mut segs = Vec::new();
    while i < bytes.len() {
        match bytes[i] {
            b'.' => {
                i += 1;
                let start = i;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                if start == i {
                    return Err("empty path segment".into());
                }
                let name = &rest[start..i];
                let first = name.chars().next().unwrap_or(' ');
                if !(first.is_ascii_alphabetic() || first == '_') {
                    return Err("invalid path segment".into());
                }
                segs.push(Segment::Key(name.to_string()));
            }
            b'[' => {
                i += 1;
                if i >= bytes.len() {
                    return Err("unterminated bracket".into());
                }
                if bytes[i] == b'\'' || bytes[i] == b'"' {
                    let quote = bytes[i];
                    i += 1;
                    let mut key = String::new();
                    let mut closed = false;
                    while i < bytes.len() {
                        let c = rest[i..].chars().next().unwrap_or(' ');
                        if c == '\\' && i + 1 < bytes.len() {
                            let n = rest[i + 1..].chars().next().unwrap_or(' ');
                            if n == '\'' || n == '"' || n == '\\' {
                                key.push(n);
                                i += 1 + n.len_utf8();
                                continue;
                            }
                            key.push(c);
                            i += 1;
                            continue;
                        }
                        if bytes[i] == quote {
                            closed = true;
                            i += 1;
                            break;
                        }
                        key.push(c);
                        i += c.len_utf8();
                    }
                    if !closed || i >= bytes.len() || bytes[i] != b']' {
                        return Err("unterminated bracket key".into());
                    }
                    i += 1;
                    segs.push(Segment::Key(key));
                } else {
                    let start = i;
                    while i < bytes.len() && bytes[i].is_ascii_digit() {
                        i += 1;
                    }
                    if start == i || i >= bytes.len() || bytes[i] != b']' {
                        return Err(
                            "invalid array index (wildcards/slices/filters unsupported)".into()
                        );
                    }
                    let n: usize = rest[start..i]
                        .parse()
                        .map_err(|_| "array index out of range".to_string())?;
                    i += 1;
                    segs.push(Segment::Index(n));
                }
            }
            _ => return Err("invalid path syntax".into()),
        }
    }
    Ok(PathExpr::Segments(segs))
}

#[derive(Debug, Clone, Default)]
pub struct RowVars {
    pub file_index: i64,
    pub file_name: String,
    pub file_sha256: String,
    pub row_number: i64,
    pub byte_offset: i64,
    pub item_index: Option<i64>,
}

pub fn resolve_path(path: &PathExpr, root: &Value, vars: &RowVars) -> Value {
    match path {
        PathExpr::Root => root.clone(),
        PathExpr::Var(name) => match name.as_str() {
            "file_index" => Value::Number(vars.file_index.into()),
            "file_name" => Value::String(vars.file_name.clone()),
            "file_sha256" => Value::String(vars.file_sha256.clone()),
            "row_number" => Value::Number(vars.row_number.into()),
            "byte_offset" => Value::Number(vars.byte_offset.into()),
            "item_index" => vars
                .item_index
                .map(|v| Value::Number(v.into()))
                .unwrap_or(Value::Null),
            _ => Value::Null,
        },
        PathExpr::Segments(segs) => {
            let mut cur = root;
            for seg in segs {
                match seg {
                    Segment::Key(k) => match cur.get(k.as_str()) {
                        Some(v) => cur = v,
                        None => return Value::Null,
                    },
                    Segment::Index(n) => match cur.get(*n) {
                        Some(v) => cur = v,
                        None => return Value::Null,
                    },
                }
            }
            cur.clone()
        }
    }
}

/// First key segment of a path (for PII top-level key extraction), if any.
pub fn path_top_key(path: &PathExpr) -> Option<String> {
    match path {
        PathExpr::Segments(segs) => segs.iter().find_map(|s| match s {
            Segment::Key(k) => Some(k.clone()),
            Segment::Index(_) => None,
        }),
        _ => None,
    }
}

pub fn glob_match(pattern: &str, value: &str) -> bool {
    // `*` matches any sequence; iterative two-pointer glob.
    let p: Vec<char> = pattern.chars().collect();
    let v: Vec<char> = value.chars().collect();
    let (mut pi, mut vi) = (0usize, 0usize);
    let (mut star, mut retry) = (usize::MAX, 0usize);
    while vi < v.len() {
        if pi < p.len() && p[pi] == '*' {
            star = pi;
            retry = vi;
            pi += 1;
        } else if pi < p.len() && p[pi] == v[vi] {
            pi += 1;
            vi += 1;
        } else if star != usize::MAX {
            pi = star + 1;
            retry += 1;
            vi = retry;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

// ---------------------------------------------------------------------------
// Transforms + coercion (03 §5.3/§5.4)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct Transform {
    pub name: String,
    pub args: Vec<Value>,
}

pub const KNOWN_TRANSFORMS: &[&str] = &[
    "trim",
    "lowercase",
    "uppercase",
    "parse_date",
    "parse_number",
    "parse_int",
    "parse_bool",
    "concat",
    "default",
    "prefix",
    "suffix",
    "parse_json",
    "hash_sha256",
    "regex_replace",
];

pub const DATE_FORMATS: &[&str] = &[
    "iso8601", "rfc2822", "epoch_s", "epoch_ms", "epoch_us", "strptime", "auto",
];

pub fn parse_transforms(raw: &Value) -> Result<Vec<Transform>, String> {
    let arr = raw
        .as_array()
        .ok_or_else(|| "transforms must be an array".to_string())?;
    let mut out = Vec::new();
    for entry in arr {
        match entry {
            Value::String(s) => out.push(parse_transform_str(s)?),
            Value::Object(map) => {
                let name = map
                    .get("name")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| "transform object needs name".to_string())?
                    .to_string();
                let args = map
                    .get("args")
                    .cloned()
                    .unwrap_or_else(|| Value::Array(vec![]))
                    .as_array()
                    .cloned()
                    .ok_or_else(|| "transform args must be an array".to_string())?;
                out.push(Transform { name, args });
            }
            _ => return Err("transform entries must be strings or objects".into()),
        }
    }
    Ok(out)
}

fn parse_transform_str(s: &str) -> Result<Transform, String> {
    let s = s.trim();
    if s.is_empty() {
        return Err("empty transform".into());
    }
    match s.find('(') {
        None => Ok(Transform {
            name: s.to_string(),
            args: Vec::new(),
        }),
        Some(open) => {
            if !s.ends_with(')') {
                return Err("unbalanced transform parentheses".into());
            }
            let name = s[..open].trim().to_string();
            let inner = s[open + 1..s.len() - 1].trim();
            let args: Vec<Value> = if inner.is_empty() {
                Vec::new()
            } else {
                let wrapped = format!("[{inner}]");
                serde_json::from_str::<Vec<Value>>(&wrapped)
                    .map_err(|e| format!("invalid transform args: {e}"))?
            };
            Ok(Transform { name, args })
        }
    }
}

pub fn canonical_scalar(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

pub fn canonical_value(v: &Value) -> String {
    match v {
        Value::Null => "null".to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => n.to_string(),
        Value::String(s) => s.clone(),
        Value::Array(_) | Value::Object(_) => {
            serde_json::to_string(v).unwrap_or_else(|_| "null".to_string())
        }
    }
}

pub fn parse_number_strict(raw: &str) -> Option<f64> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    let bytes = s.as_bytes();
    let mut i = 0usize;
    if bytes[i] == b'+' || bytes[i] == b'-' {
        i += 1;
    }
    let int_start = i;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        i += 1;
    }
    if i == int_start {
        return None;
    }
    if i < bytes.len() && bytes[i] == b'.' {
        i += 1;
        let frac_start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i == frac_start {
            return None;
        }
    }
    if i < bytes.len() && (bytes[i] == b'e' || bytes[i] == b'E') {
        i += 1;
        if i < bytes.len() && (bytes[i] == b'+' || bytes[i] == b'-') {
            i += 1;
        }
        let exp_start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i == exp_start {
            return None;
        }
    }
    if i != bytes.len() {
        return None;
    }
    s.parse::<f64>().ok().filter(|v| v.is_finite())
}

pub fn parse_int_strict(raw: &str) -> Option<i64> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    let bytes = s.as_bytes();
    let mut i = 0usize;
    if bytes[i] == b'+' || bytes[i] == b'-' {
        i += 1;
    }
    if i >= bytes.len() {
        return None;
    }
    if !bytes[i..].iter().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse::<i64>().ok()
}

pub fn parse_bool_strict(raw: &str) -> Option<bool> {
    match raw.trim().to_lowercase().as_str() {
        "true" | "1" | "yes" | "y" | "on" => Some(true),
        "false" | "0" | "no" | "n" | "off" => Some(false),
        _ => None,
    }
}

fn epoch_to_dt(micros: i128) -> Option<DateTime<Utc>> {
    let micros_i64 = i64::try_from(micros).ok()?;
    DateTime::from_timestamp_micros(micros_i64)
}

fn try_parse_date_with_format(
    v: &Value,
    format: &str,
    pattern: Option<&str>,
) -> Option<DateTime<Utc>> {
    match format {
        "iso8601" => {
            let s = canonical_scalar(v)?;
            if let Ok(dt) = DateTime::parse_from_rfc3339(&s) {
                return Some(dt.with_timezone(&Utc));
            }
            let date = NaiveDate::parse_from_str(&s, "%Y-%m-%d").ok()?;
            date.and_hms_opt(0, 0, 0).map(|n| n.and_utc())
        }
        "rfc2822" => {
            let s = canonical_scalar(v)?;
            DateTime::parse_from_rfc2822(&s)
                .ok()
                .map(|dt| dt.with_timezone(&Utc))
        }
        "epoch_s" | "epoch_ms" | "epoch_us" | "auto" => {
            let num: f64 = match v {
                Value::Number(n) => n.as_f64()?,
                Value::String(s) => {
                    if format == "auto" && parse_number_strict(s.trim()).is_none() {
                        return None;
                    }
                    s.trim().parse::<f64>().ok()?
                }
                _ => return None,
            };
            if !num.is_finite() {
                return None;
            }
            let eff = if format == "auto" {
                let a = num.abs();
                if a >= 1e14 {
                    "epoch_us"
                } else if a >= 1e11 {
                    "epoch_ms"
                } else {
                    "epoch_s"
                }
            } else {
                format
            };
            if eff == "auto" {
                // auto on a non-numeric string already returned None above;
                // numeric strings fall through with magnitude rules.
                let a = num.abs();
                if a >= 1e14 {
                    return epoch_to_dt(num as i128);
                }
                if a >= 1e11 {
                    return epoch_to_dt((num * 1_000.0) as i128);
                }
                return epoch_to_dt((num * 1_000_000.0) as i128);
            }
            match eff {
                "epoch_s" => epoch_to_dt((num * 1_000_000.0) as i128),
                "epoch_ms" => epoch_to_dt((num * 1_000.0) as i128),
                _ => epoch_to_dt(num as i128),
            }
        }
        "strptime" => {
            let s = canonical_scalar(v)?;
            let pat = pattern?;
            if pat.contains("%z") {
                if let Ok(dt) = DateTime::parse_from_str(&s, pat) {
                    return Some(dt.with_timezone(&Utc));
                }
                return None;
            }
            let naive = NaiveDateTime::parse_from_str(&s, pat).ok()?;
            Some(naive.and_utc())
        }
        _ => None,
    }
}

pub fn parse_date_value(
    v: &Value,
    formats: &[String],
    pattern: Option<&str>,
) -> Option<DateTime<Utc>> {
    if formats.is_empty() {
        return try_parse_date_with_format(v, "auto", pattern);
    }
    for f in formats {
        if f == "auto" {
            // auto: iso8601 first for strings, magnitude rules for numbers.
            if let Value::String(s) = v {
                if parse_number_strict(s).is_some() {
                    if let Some(dt) = try_parse_date_with_format(v, "auto", pattern) {
                        return Some(dt);
                    }
                    continue;
                }
            }
            if let Some(dt) = try_parse_date_with_format(v, "iso8601", pattern) {
                return Some(dt);
            }
            if let Some(dt) = try_parse_date_with_format(v, "auto", pattern) {
                return Some(dt);
            }
            continue;
        }
        if let Some(dt) = try_parse_date_with_format(v, f, pattern) {
            return Some(dt);
        }
    }
    None
}

pub fn format_ts(dt: DateTime<Utc>) -> String {
    dt.to_rfc3339_opts(SecondsFormat::AutoSi, true)
}

fn transform_error(code: &str, field: &str) -> RowErr {
    RowErr::new(code, field, "transform or coercion failed")
}

/// Apply ordered transforms. `values` are the resolved multi-path values;
/// `concat` (if present) switches to join-all-non-null semantics.
pub fn apply_transforms(
    values: &[Value],
    transforms: &[Transform],
    field: &str,
) -> Result<Value, RowErr> {
    let concat_pos = transforms.iter().position(|t| t.name == "concat");
    let mut current: Value = match concat_pos {
        Some(k) => {
            let sep = transforms[k]
                .args
                .first()
                .and_then(|a| a.as_str())
                .unwrap_or("")
                .to_string();
            let mut parts: Vec<String> = Vec::new();
            for v in values.iter().filter(|v| !v.is_null()) {
                let mut cur = v.clone();
                for t in &transforms[..k] {
                    cur = apply_one(t, cur, field)?;
                }
                if cur.is_null() {
                    continue;
                }
                match canonical_scalar(&cur) {
                    Some(s) => parts.push(s),
                    None => {
                        return Err(transform_error("import_map_transform_failed", field));
                    }
                }
            }
            if parts.is_empty() {
                Value::Null
            } else {
                Value::String(parts.join(&sep))
            }
        }
        None => {
            let picked = values
                .iter()
                .find(|v| !v.is_null() && !(v.as_str() == Some("")))
                .cloned()
                .unwrap_or(Value::Null);
            picked
        }
    };
    let start = concat_pos.map(|k| k + 1).unwrap_or(0);
    for t in &transforms[start..] {
        current = apply_one(t, current, field)?;
    }
    Ok(current)
}

fn apply_one(t: &Transform, v: Value, field: &str) -> Result<Value, RowErr> {
    if v.is_null() && t.name != "default" {
        return Ok(Value::Null);
    }
    match t.name.as_str() {
        "trim" => {
            let s = v
                .as_str()
                .ok_or_else(|| transform_error("import_map_transform_failed", field))?;
            Ok(Value::String(s.trim().to_string()))
        }
        "lowercase" => {
            let s = v
                .as_str()
                .ok_or_else(|| transform_error("import_map_transform_failed", field))?;
            Ok(Value::String(s.to_lowercase()))
        }
        "uppercase" => {
            let s = v
                .as_str()
                .ok_or_else(|| transform_error("import_map_transform_failed", field))?;
            Ok(Value::String(s.to_uppercase()))
        }
        "parse_date" => {
            let format = t.args.first().and_then(|a| a.as_str()).unwrap_or("auto");
            let pattern = t.args.get(1).and_then(|a| a.as_str());
            match parse_date_value(&v, &[format.to_string()], pattern) {
                Some(dt) => Ok(Value::String(format_ts(dt))),
                None => Err(transform_error("import_map_date_parse_failed", field)),
            }
        }
        "parse_number" => {
            let n = match &v {
                Value::Number(n) => n.as_f64(),
                Value::String(s) => parse_number_strict(s),
                _ => None,
            };
            match n {
                Some(n) if n.is_finite() => Ok(serde_json::json!(n)),
                _ => Err(transform_error("import_map_number_parse_failed", field)),
            }
        }
        "parse_int" => {
            let n = match &v {
                Value::Number(n) => n
                    .as_i64()
                    .or_else(|| n.as_u64().and_then(|u| i64::try_from(u).ok())),
                Value::String(s) => parse_int_strict(s),
                _ => None,
            };
            match n {
                Some(n) => Ok(Value::Number(n.into())),
                None => Err(transform_error("import_map_number_parse_failed", field)),
            }
        }
        "parse_bool" => {
            let b = match &v {
                Value::Bool(b) => Some(*b),
                Value::String(s) => parse_bool_strict(s),
                _ => None,
            };
            match b {
                Some(b) => Ok(Value::Bool(b)),
                None => Err(transform_error("import_map_bool_parse_failed", field)),
            }
        }
        "concat" => Ok(v), // handled multi-path; single-value is identity
        "default" => {
            if v.is_null() || v.as_str() == Some("") {
                Ok(t.args.first().cloned().unwrap_or(Value::Null))
            } else {
                Ok(v)
            }
        }
        "prefix" => {
            let text = t
                .args
                .first()
                .and_then(|a| a.as_str())
                .ok_or_else(|| transform_error("import_map_transform_failed", field))?;
            let s = v
                .as_str()
                .ok_or_else(|| transform_error("import_map_transform_failed", field))?;
            Ok(Value::String(format!("{text}{s}")))
        }
        "suffix" => {
            let text = t
                .args
                .first()
                .and_then(|a| a.as_str())
                .ok_or_else(|| transform_error("import_map_transform_failed", field))?;
            let s = v
                .as_str()
                .ok_or_else(|| transform_error("import_map_transform_failed", field))?;
            Ok(Value::String(format!("{s}{text}")))
        }
        "parse_json" => {
            let s = v
                .as_str()
                .ok_or_else(|| transform_error("import_map_transform_failed", field))?;
            if s.len() > 262_144 {
                return Err(transform_error("import_map_transform_failed", field));
            }
            serde_json::from_str(s)
                .map_err(|_| transform_error("import_map_transform_failed", field))
        }
        "hash_sha256" => {
            let s = canonical_scalar(&v)
                .ok_or_else(|| transform_error("import_map_transform_failed", field))?;
            Ok(Value::String(hex::encode(Sha256::digest(s.as_bytes()))))
        }
        "regex_replace" => {
            // shortcut: no regex crate in the frozen lockfile; literal only.
            let pattern = t.args.first().and_then(|a| a.as_str()).unwrap_or("");
            let replacement = t.args.get(1).and_then(|a| a.as_str()).unwrap_or("");
            if pattern.chars().any(|c| ".^$*+?()[]{}|\\".contains(c)) {
                return Err(transform_error("import_map_transform_failed", field));
            }
            let s = v
                .as_str()
                .ok_or_else(|| transform_error("import_map_transform_failed", field))?;
            if pattern.is_empty() {
                return Ok(v);
            }
            Ok(Value::String(s.replace(pattern, replacement)))
        }
        _ => Err(transform_error("import_dsl_unknown_transform", field)),
    }
}

pub fn coerce_value(v: &Value, ty: &str, max_length: usize, field: &str) -> Result<Value, RowErr> {
    if v.is_null() {
        return Ok(Value::Null);
    }
    match ty {
        "string" => {
            let s = canonical_scalar(v)
                .ok_or_else(|| transform_error("import_map_type_coercion_failed", field))?;
            if s.chars().count() > max_length {
                return Err(transform_error("import_map_value_too_long", field));
            }
            Ok(Value::String(s))
        }
        "number" => {
            let n = match v {
                Value::Number(n) => n.as_f64(),
                Value::String(s) => parse_number_strict(s),
                _ => None,
            };
            match n {
                Some(n) if n.is_finite() => Ok(serde_json::json!(n)),
                _ => Err(transform_error("import_map_number_parse_failed", field)),
            }
        }
        "int" => {
            let n = match v {
                Value::Number(n) => n
                    .as_i64()
                    .or_else(|| n.as_u64().and_then(|u| i64::try_from(u).ok())),
                Value::String(s) => parse_int_strict(s),
                _ => None,
            };
            match n {
                Some(n) => Ok(Value::Number(n.into())),
                None => Err(transform_error("import_map_number_parse_failed", field)),
            }
        }
        "bool" => {
            let b = match v {
                Value::Bool(b) => Some(*b),
                Value::String(s) => parse_bool_strict(s),
                _ => None,
            };
            match b {
                Some(b) => Ok(Value::Bool(b)),
                None => Err(transform_error("import_map_bool_parse_failed", field)),
            }
        }
        "datetime" => match v {
            Value::String(s) => match parse_date_value(v, &["iso8601".to_string()], None) {
                Some(dt) => Ok(Value::String(format_ts(dt))),
                None => {
                    let _ = s;
                    Err(transform_error("import_map_date_parse_failed", field))
                }
            },
            _ => Err(transform_error("import_map_date_parse_failed", field)),
        },
        "json" => {
            let ser = serde_json::to_string(v).unwrap_or_default();
            if ser.len() > max_length {
                return Err(transform_error("import_map_value_too_long", field));
            }
            Ok(v.clone())
        }
        _ => Err(transform_error("import_map_type_coercion_failed", field)),
    }
}

pub fn apply_spec_default(v: Value, default: &Option<Value>) -> Value {
    match default {
        Some(d) if v.is_null() || v.as_str() == Some("") => d.clone(),
        _ => v,
    }
}

// ---------------------------------------------------------------------------
// Dedupe event_id derivation (03 §5.7)
// ---------------------------------------------------------------------------

pub fn derive_event_id(occurred_at: DateTime<Utc>, material: &str) -> Uuid {
    let h = Sha256::digest(material.as_bytes());
    let ms = occurred_at.timestamp_millis();
    let mut b = [0u8; 16];
    b[0..6].copy_from_slice(&ms.to_be_bytes()[2..8]);
    b[6] = 0x70 | (h[6] & 0x0f);
    b[7] = h[7];
    b[8] = 0x80 | (h[8] & 0x3f);
    b[9..16].copy_from_slice(&h[9..16]);
    Uuid::from_bytes(b)
}

pub(super) fn is_canonical_uuid(s: &str) -> bool {
    let bytes = s.as_bytes();
    if bytes.len() != 36 {
        return false;
    }
    for (i, c) in bytes.iter().enumerate() {
        match i {
            8 | 13 | 18 | 23 => {
                if *c != b'-' {
                    return false;
                }
            }
            _ => {
                if !c.is_ascii_hexdigit() {
                    return false;
                }
            }
        }
    }
    true
}
