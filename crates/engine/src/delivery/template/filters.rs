use serde_json::{json, Value};

use super::renderer::{html_escape_once, num_result, num_value, value_to_string};
use super::*;

pub(super) fn apply_filter(name: &str, value: Value, args: &[Value]) -> Value {
    let arg = |i: usize| args.get(i).cloned().unwrap_or(Value::Null);
    match name {
        "default" => {
            let empty = value.is_null()
                || value == Value::Bool(false)
                || (value.as_str().is_some_and(|s| s.is_empty()))
                || (value.as_array().is_some_and(|a| a.is_empty()));
            if empty {
                arg(0)
            } else {
                value
            }
        }
        "upcase" => Value::String(value_to_string(&value).to_uppercase()),
        "downcase" => Value::String(value_to_string(&value).to_lowercase()),
        "capitalize" => {
            let s = value_to_string(&value);
            let mut chars = s.chars();
            match chars.next() {
                Some(first) => {
                    let mut out: String = first.to_uppercase().collect();
                    out.extend(chars);
                    Value::String(out)
                }
                None => Value::String(String::new()),
            }
        }
        "strip" => Value::String(value_to_string(&value).trim().to_string()),
        "escape" => Value::String(html_escape_once(&value_to_string(&value))),
        "size" => {
            let n = match &value {
                Value::String(s) => s.chars().count(),
                Value::Array(a) => a.len(),
                Value::Object(o) => o.len(),
                _ => 0,
            };
            json!(n)
        }
        "first" => match &value {
            Value::Array(a) => a.first().cloned().unwrap_or(Value::Null),
            Value::String(s) => s
                .chars()
                .next()
                .map(|c| Value::String(c.to_string()))
                .unwrap_or(Value::Null),
            _ => Value::Null,
        },
        "last" => match &value {
            Value::Array(a) => a.last().cloned().unwrap_or(Value::Null),
            Value::String(s) => s
                .chars()
                .last()
                .map(|c| Value::String(c.to_string()))
                .unwrap_or(Value::Null),
            _ => Value::Null,
        },
        "join" => {
            let sep = value_to_string(&arg(0));
            match &value {
                Value::Array(a) => {
                    Value::String(a.iter().map(value_to_string).collect::<Vec<_>>().join(&sep))
                }
                other => other.clone(),
            }
        }
        "split" => {
            let sep = value_to_string(&arg(0));
            let s = value_to_string(&value);
            let parts: Vec<Value> = if sep.is_empty() {
                s.chars().map(|c| Value::String(c.to_string())).collect()
            } else {
                s.split(&sep)
                    .map(|p| Value::String(p.to_string()))
                    .collect()
            };
            Value::Array(parts)
        }
        "slice" => {
            let start = num_value(&arg(0)) as i64;
            let len_arg = if args.len() > 1 {
                Some(num_value(&arg(1)) as usize)
            } else {
                None
            };
            match &value {
                Value::String(s) => {
                    let chars: Vec<char> = s.chars().collect();
                    let begin = if start < 0 {
                        (chars.len() as i64 + start).max(0) as usize
                    } else {
                        (start as usize).min(chars.len())
                    };
                    let end = len_arg.map_or(chars.len(), |l| (begin + l).min(chars.len()));
                    Value::String(chars[begin..end].iter().collect())
                }
                Value::Array(a) => {
                    let begin = if start < 0 {
                        (a.len() as i64 + start).max(0) as usize
                    } else {
                        (start as usize).min(a.len())
                    };
                    let end = len_arg.map_or(a.len(), |l| (begin + l).min(a.len()));
                    Value::Array(a[begin..end].to_vec())
                }
                _ => value,
            }
        }
        "replace" => {
            let from = value_to_string(&arg(0));
            let to = value_to_string(&arg(1));
            if from.is_empty() {
                Value::String(value_to_string(&value))
            } else {
                Value::String(value_to_string(&value).replace(&from, &to))
            }
        }
        "truncate" => {
            let s = value_to_string(&value);
            let n = if args.is_empty() {
                50
            } else {
                (num_value(&arg(0)) as i64).max(0) as usize
            };
            let ellipsis = if args.len() > 1 {
                value_to_string(&arg(1))
            } else {
                "...".to_string()
            };
            let chars: Vec<char> = s.chars().collect();
            if chars.len() <= n {
                Value::String(s)
            } else {
                let keep = n.saturating_sub(ellipsis.chars().count());
                let mut out: String = chars[..keep].iter().collect();
                out.push_str(&ellipsis);
                Value::String(out)
            }
        }
        "truncatewords" => {
            let s = value_to_string(&value);
            let n = if args.is_empty() {
                15
            } else {
                (num_value(&arg(0)) as i64).max(0) as usize
            };
            let ellipsis = if args.len() > 1 {
                value_to_string(&arg(1))
            } else {
                "...".to_string()
            };
            let words: Vec<&str> = s.split_whitespace().collect();
            if words.len() <= n || n == 0 {
                Value::String(s)
            } else {
                let mut out = words[..n].join(" ");
                out.push_str(&ellipsis);
                Value::String(out)
            }
        }
        "plus" => num_result(num_value(&value) + num_value(&arg(0))),
        "minus" => num_result(num_value(&value) - num_value(&arg(0))),
        "times" => num_result(num_value(&value) * num_value(&arg(0))),
        "divided_by" => {
            let d = num_value(&arg(0));
            if d == 0.0 {
                Value::Null
            } else {
                num_result(num_value(&value) / d)
            }
        }
        "date" => {
            let format = value_to_string(&arg(0));
            let raw = value_to_string(&value);
            let dt: Option<DateTime<Utc>> = if raw == "now" || raw == "today" {
                Some(Utc::now())
            } else if let Ok(d) = DateTime::parse_from_rfc3339(&raw) {
                Some(d.with_timezone(&Utc))
            } else if let Ok(d) = chrono::NaiveDateTime::parse_from_str(&raw, "%Y-%m-%d %H:%M:%S") {
                Some(Utc.from_utc_datetime(&d))
            } else if let Ok(d) = chrono::NaiveDate::parse_from_str(&raw, "%Y-%m-%d") {
                d.and_hms_opt(0, 0, 0).map(|nd| Utc.from_utc_datetime(&nd))
            } else {
                None
            };
            match dt {
                Some(dt) => Value::String(dt.format(&format).to_string()),
                None => Value::String(raw),
            }
        }
        "json" => Value::String(serde_json::to_string(&value).unwrap_or_default()),
        _ => value,
    }
}

pub(super) fn compare_values(l: &Value, op: &str, r: &Value) -> bool {
    match op {
        "==" => l == r,
        "!=" => l != r,
        "contains" => match (l, r) {
            (Value::String(s), Value::String(needle)) => s.contains(needle.as_str()),
            (Value::Array(a), needle) => a.iter().any(|x| x == needle),
            _ => false,
        },
        ">" | "<" | ">=" | "<=" => {
            let (a, b) = if l.is_number() && r.is_number() {
                (num_value(l), num_value(r))
            } else {
                (0.0, 0.0)
            };
            if l.is_number() && r.is_number() {
                match op {
                    ">" => a > b,
                    "<" => a < b,
                    ">=" => a >= b,
                    _ => a <= b,
                }
            } else {
                let (ls, rs) = (value_to_string(l), value_to_string(r));
                match op {
                    ">" => ls > rs,
                    "<" => ls < rs,
                    ">=" => ls >= rs,
                    _ => ls <= rs,
                }
            }
        }
        _ => false,
    }
}
