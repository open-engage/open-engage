use super::rows::from_paths;
use super::*;
use serde_json::Value;
use std::collections::HashSet;

// ---------------------------------------------------------------------------
// PII redaction for DLQ raw_row (03 §10.1)
// ---------------------------------------------------------------------------

pub struct Redactor {
    /// Full paths to redact inside JSON rows.
    pub paths: Vec<PathExpr>,
    /// Top-level keys to redact in CSV fields (by header name).
    pub top_keys: HashSet<String>,
}

impl Redactor {
    pub fn build(m: &Mapping) -> Self {
        let mut paths: Vec<PathExpr> = Vec::new();
        let mut top_keys: HashSet<String> = HashSet::new();
        let add_path = |raw: &Value, paths: &mut Vec<PathExpr>, top: &mut HashSet<String>| {
            for p in from_paths(raw) {
                if let Some(k) = path_top_key(&p) {
                    top.insert(k);
                }
                paths.push(p);
            }
        };
        if let Some(profile) = &m.dsl.profile {
            if let Some(ids) = &profile.identifiers {
                for id in ids {
                    add_path(&id.from, &mut paths, &mut top_keys);
                }
            }
            if let Some(attrs) = &profile.attributes {
                for spec in attrs.values() {
                    if spec.pii.unwrap_or(false) {
                        if let Some(f) = &spec.from {
                            add_path(f, &mut paths, &mut top_keys);
                        }
                    }
                }
            }
            if let Some(list) = &profile.attributes_from {
                for item in list {
                    for k in item.pii.clone().unwrap_or_default() {
                        top_keys.insert(k);
                    }
                }
            }
            for p in profile.pii_paths.clone().unwrap_or_default() {
                if let Ok(expr) = parse_path(&p) {
                    if let Some(k) = path_top_key(&expr) {
                        top_keys.insert(k);
                    }
                    paths.push(expr);
                }
            }
        }
        Redactor { paths, top_keys }
    }

    pub fn redact(&self, m: &Mapping, headers: &[String], decoded: &DecodedRow) -> String {
        match decoded {
            DecodedRow::Csv { fields } => {
                let delim = m
                    .dsl
                    .source
                    .csv
                    .as_ref()
                    .and_then(|c| c.delimiter.clone())
                    .unwrap_or_else(|| ",".to_string());
                let parts: Vec<String> = fields
                    .iter()
                    .enumerate()
                    .map(|(i, f)| {
                        let h = headers.get(i).map(|s| s.as_str()).unwrap_or("");
                        if self.top_keys.contains(h) {
                            "[REDACTED]".to_string()
                        } else {
                            f.clone()
                        }
                    })
                    .collect();
                parts.join(&delim)
            }
            DecodedRow::Json { value } => {
                let mut v = value.clone();
                for p in &self.paths {
                    redact_at_path(&mut v, p);
                }
                serde_json::to_string(&sorted_json_value(&v)).unwrap_or_default()
            }
        }
    }

    /// Fallback for malformed/too-large rows: naive delimiter split for CSV,
    /// lossy text otherwise. Truncated by caller.
    pub fn redact_lossy(&self, m: &Mapping, headers: &[String], bytes: &[u8]) -> String {
        let text = String::from_utf8_lossy(bytes).to_string();
        if m.dsl.source.format == "csv" {
            let delim = m
                .dsl
                .source
                .csv
                .as_ref()
                .and_then(|c| c.delimiter.clone())
                .unwrap_or_else(|| ",".to_string());
            let dchar = delim.chars().next().unwrap_or(',');
            let parts: Vec<&str> = text.split(dchar).collect();
            if parts.len() == headers.len() && !headers.is_empty() {
                return parts
                    .iter()
                    .enumerate()
                    .map(|(i, f)| {
                        if self.top_keys.contains(&headers[i]) {
                            "[REDACTED]"
                        } else {
                            f
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(&delim);
            }
        }
        text
    }
}

/// Stable key ordering for redacted JSON source previews, independent of
/// serde_json `preserve_order` feature unification.
fn sorted_json_value(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut entries: Vec<(&String, &Value)> = map.iter().collect();
            entries.sort_by(|a, b| a.0.cmp(b.0));
            let mut out = serde_json::Map::new();
            for (key, child) in entries {
                out.insert(key.clone(), sorted_json_value(child));
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.iter().map(sorted_json_value).collect()),
        other => other.clone(),
    }
}

fn redact_at_path(v: &mut Value, path: &PathExpr) {
    match path {
        PathExpr::Root => *v = Value::String("[REDACTED]".into()),
        PathExpr::Var(_) => {}
        PathExpr::Segments(segs) => redact_segments(v, segs),
    }
}

fn redact_segments(v: &mut Value, segs: &[Segment]) {
    if segs.is_empty() {
        *v = Value::String("[REDACTED]".into());
        return;
    }
    match &segs[0] {
        Segment::Key(k) => {
            if let Value::Object(map) = v {
                if let Some(child) = map.get_mut(k) {
                    redact_segments(child, &segs[1..]);
                }
            }
        }
        Segment::Index(n) => {
            if let Value::Array(arr) = v {
                if let Some(child) = arr.get_mut(*n) {
                    redact_segments(child, &segs[1..]);
                }
            }
        }
    }
}

pub fn truncate_utf8(s: &str, cap: usize) -> (String, bool) {
    if s.len() <= cap {
        return (s.to_string(), false);
    }
    let mut end = cap;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    (s[..end].to_string(), true)
}
