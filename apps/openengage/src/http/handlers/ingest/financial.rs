//! Opt-in trusted-source enforcement for catalogued financial events.
//!
//! `OPENENGAGE_FINANCIAL_EVENT_KEY_IDS` is a comma-separated allowlist of
//! backend API key UUID identifiers (`Principal.api_key_id`), never secrets.
//! Unset preserves legacy acceptance; a configured empty or malformed value
//! fails closed for financial events. Source trust comes only from the
//! authenticated key id, never payload `context` or client-declared tags.

use std::collections::HashSet;

use open_engage_engine::ingestion::CallType;
use serde_json::Value;
use uuid::Uuid;

pub(super) const ENV_VAR: &str = "OPENENGAGE_FINANCIAL_EVENT_KEY_IDS";
pub(super) const ERROR_CODE: &str = "financial_source_untrusted";
const FINANCIAL_EVENTS: [&str; 2] = ["order_completed", "order_refunded"];

enum Policy {
    Unset,
    Allowlist(HashSet<Uuid>),
    Malformed,
}

fn policy() -> Policy {
    match std::env::var(ENV_VAR) {
        Err(std::env::VarError::NotPresent) => Policy::Unset,
        Err(_) => Policy::Malformed,
        Ok(raw) => match parse_allowlist(&raw) {
            Some(ids) => Policy::Allowlist(ids),
            None => Policy::Malformed,
        },
    }
}

fn parse_allowlist(raw: &str) -> Option<HashSet<Uuid>> {
    if raw.trim().is_empty() {
        return None;
    }
    let mut ids = HashSet::new();
    for part in raw.split(',') {
        let token = part.trim();
        if token.is_empty() {
            return None;
        }
        let id = Uuid::parse_str(token).ok()?;
        // Nil is the console-session sentinel, not a backend API key id.
        if id.is_nil() {
            return None;
        }
        ids.insert(id);
    }
    Some(ids)
}

fn trusted(api_key_id: Uuid) -> bool {
    match policy() {
        Policy::Unset => true,
        Policy::Allowlist(ids) => ids.contains(&api_key_id),
        Policy::Malformed => false,
    }
}

fn is_financial(name: &str) -> bool {
    FINANCIAL_EVENTS.contains(&name)
}

fn is_track_financial(call_type: Option<CallType>, obj: &serde_json::Map<String, Value>) -> bool {
    call_type == Some(CallType::Track)
        && obj
            .get("event")
            .and_then(Value::as_str)
            .is_some_and(is_financial)
}

pub(super) fn rejects_single(api_key_id: Uuid, forced: CallType, payload: &Value) -> bool {
    let financial = payload
        .as_object()
        .is_some_and(|obj| is_track_financial(Some(forced), obj));
    financial && !trusted(api_key_id)
}

pub(super) fn rejects_batch(api_key_id: Uuid, items: &[Value]) -> bool {
    let financial = items.iter().any(|item| {
        item.as_object().is_some_and(|obj| {
            let call_type = obj
                .get("type")
                .and_then(Value::as_str)
                .and_then(CallType::parse);
            is_track_financial(call_type, obj)
        })
    });
    financial && !trusted(api_key_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allowlist_requires_non_empty_uuid_identifiers() {
        let id = Uuid::now_v7();
        let simple_upper = id.simple().to_string().to_uppercase();
        let parsed = parse_allowlist(&format!(" {simple_upper} , {id} ")).unwrap_or_default();
        assert_eq!(parsed.len(), 1);
        assert!(parsed.contains(&id));
        assert!(parse_allowlist("").is_none());
        assert!(parse_allowlist("  ").is_none());
        assert!(parse_allowlist(&format!("{id},")).is_none());
        assert!(parse_allowlist(&format!(",{id}")).is_none());
        assert!(parse_allowlist("not-a-uuid").is_none());
        assert!(parse_allowlist(&format!("{id},not-a-uuid")).is_none());
        assert!(parse_allowlist("oe_live_abcdefgh1234").is_none());
        assert!(parse_allowlist("00000000-0000-0000-0000-000000000000").is_none());
    }

    fn track_shape(event: &str) -> serde_json::Map<String, Value> {
        match serde_json::json!({"event": event}) {
            Value::Object(obj) => obj,
            _ => serde_json::Map::new(),
        }
    }

    #[test]
    fn detects_forced_track_and_batch_track_only() {
        let financial = track_shape("order_completed");
        let plain = track_shape("cart_item_added");
        assert!(is_track_financial(Some(CallType::Track), &financial));
        assert!(!is_track_financial(Some(CallType::Identify), &financial));
        assert!(!is_track_financial(Some(CallType::Track), &plain));
        let items = [
            serde_json::json!({"type": "page", "event": "order_completed"}),
            serde_json::json!({"type": "track", "event": "order_refunded"}),
        ];
        let found = items.iter().any(|item| {
            item.as_object().is_some_and(|obj| {
                is_track_financial(
                    obj.get("type")
                        .and_then(Value::as_str)
                        .and_then(CallType::parse),
                    obj,
                )
            })
        });
        assert!(found);
    }
}
