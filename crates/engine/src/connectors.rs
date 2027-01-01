//! Connector worker: claims `connector.deliver` jobs, resolves PII at send
//! time, dispatches to provider adapters and records delivery outcomes.

use chrono::{DateTime, Utc};
use serde_json::{Map, Value};
use uuid::Uuid;

pub(crate) mod pii;
pub mod privacy;
pub mod removal;
mod ledger_adapter;
mod runtime;
mod snapshot;
mod worker;

pub use ledger_adapter::{
    connector_ledger_enabled, connector_ledger_enabled_from, tick_webhooks_with_ledger,
};
pub use worker::{
    tick, tick_with_batch, tick_with_mode, tick_with_mode_batch, ConnectorRuntime,
};

/// Process-wide HTTP client shared by every tick (connection pools reused).
pub(crate) fn http_client() -> &'static reqwest::Client {
    static CLIENT: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
    CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .no_proxy()
            .timeout(std::time::Duration::from_secs(30))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap_or_else(|_| reqwest::Client::new())
    })
}

/// User ids for a delivery: `payload.user_ids[]`, else `payload.user_id`,
/// else the delivery `subject_id`.
pub(crate) fn extract_user_ids(payload: &Value, subject_id: Option<&str>) -> Vec<String> {
    if let Some(arr) = payload.get("user_ids").and_then(Value::as_array) {
        let ids: Vec<String> = arr
            .iter()
            .filter_map(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .map(str::to_string)
            .collect();
        if !ids.is_empty() {
            return ids;
        }
    }
    if let Some(uid) = payload
        .get("user_id")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
    {
        return vec![uid.to_string()];
    }
    match subject_id.filter(|s| !s.trim().is_empty()) {
        Some(uid) => vec![uid.to_string()],
        None => Vec::new(),
    }
}

/// Event occurrence time from `payload.occurred_at` (RFC3339 string or unix
/// seconds); falls back to now.
pub(crate) fn event_occurred_at(payload: &Value) -> DateTime<Utc> {
    match payload.get("occurred_at") {
        Some(Value::String(s)) => DateTime::parse_from_rfc3339(s)
            .ok()
            .map(|dt| dt.with_timezone(&Utc))
            .unwrap_or_else(Utc::now),
        Some(Value::Number(n)) => n
            .as_i64()
            .and_then(|ts| DateTime::from_timestamp(ts, 0))
            .unwrap_or_else(Utc::now),
        _ => Utc::now(),
    }
}

/// Retry delay in seconds: provider `Retry-After` when present, else
/// `30s << (attempts-1)` (attempts clamped to 1..=6), plus a small
/// per-delivery jitter, capped at 30 minutes.
pub(crate) fn backoff_secs(attempts: i32, retry_after: Option<u64>, delivery_id: Uuid) -> u64 {
    let shift = attempts.saturating_sub(1).clamp(0, 5) as u32;
    let base = retry_after.unwrap_or(30u64 << shift);
    let jitter = (delivery_id.as_u128() % 7) as u64;
    base.saturating_add(jitter).min(1800)
}

/// Template variables for notification rendering: the delivery payload
/// object, then scalar `properties` fields merged on top, plus `flow_name`.
pub(crate) fn notification_vars(payload: &Value, flow_name: &str) -> Value {
    let mut obj = Map::new();
    if let Some(src) = payload.as_object() {
        for (key, value) in src {
            obj.insert(key.clone(), value.clone());
        }
    }
    if !obj.contains_key("flow_name") {
        obj.insert(
            "flow_name".to_string(),
            Value::String(flow_name.to_string()),
        );
    }
    if let Some(props) = payload.get("properties").and_then(Value::as_object) {
        for (key, value) in props {
            match value {
                Value::String(_) | Value::Number(_) | Value::Bool(_) => {
                    obj.insert(key.clone(), value.clone());
                }
                _ => {}
            }
        }
    }
    Value::Object(obj)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn extract_user_ids_variants() {
        assert_eq!(
            extract_user_ids(&json!({"user_ids": ["a", "b"]}), Some("c")),
            vec!["a".to_string(), "b".to_string()]
        );
        assert_eq!(
            extract_user_ids(&json!({"user_ids": [], "user_id": "u1"}), Some("c")),
            vec!["u1".to_string()]
        );
        assert_eq!(
            extract_user_ids(&json!({}), Some("subj")),
            vec!["subj".to_string()]
        );
        assert_eq!(extract_user_ids(&json!({}), None), Vec::<String>::new());
    }

    #[test]
    fn event_occurred_at_parses_rfc3339_and_unix() {
        assert_eq!(
            event_occurred_at(&json!({"occurred_at": "2024-01-01T00:00:00Z"})).timestamp(),
            1_704_067_200
        );
        assert_eq!(
            event_occurred_at(&json!({"occurred_at": 1700000000})).timestamp(),
            1_700_000_000
        );
    }

    #[test]
    fn backoff_secs_bounds() {
        assert_eq!(backoff_secs(1, None, Uuid::nil()), 30);
        assert_eq!(backoff_secs(3, None, Uuid::nil()), 120);
        assert_eq!(backoff_secs(10, None, Uuid::nil()), 960);
        assert_eq!(backoff_secs(1, Some(99_999), Uuid::nil()), 1800);
    }

    #[test]
    fn notification_vars_merges_scalar_properties() {
        let vars = notification_vars(
            &json!({"event_type": "entered", "properties": {"plan": "pro", "nested": {"x": 1}}}),
            "My Flow",
        );
        assert_eq!(
            vars.get("event_type").and_then(Value::as_str),
            Some("entered")
        );
        assert_eq!(vars.get("plan").and_then(Value::as_str), Some("pro"));
        assert_eq!(vars.get("nested"), None);
        assert_eq!(
            vars.get("flow_name").and_then(Value::as_str),
            Some("My Flow")
        );
    }
}
