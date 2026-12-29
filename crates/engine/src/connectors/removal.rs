//! Erasure-scoped, hashed-only audience removal payloads.
//!
//! The marker is constructed only by the engine's erasure saga. It carries no
//! raw identifiers and no user-id references: only provider-native hashes.
//! Normal replay handlers must refuse to copy a delivery whose payload has
//! this marker.

use open_engage_connectors::providers::{
    self, AudienceBatch, AudienceOp, BatchOutcome, ProviderError, UserIdentifiers,
};
use serde_json::{json, Value};
use uuid::Uuid;

pub const ERASURE_REMOVAL_MARKER: &str = "__oe_erasure_removal";

const PROVIDERS: [&str; 4] = ["meta", "google_ads", "tiktok", "mailchimp"];

fn provider_hash_fields(provider: &str) -> &'static [(&'static str, usize)] {
    match provider {
        "meta" => &[
            ("email_sha256", 64),
            ("phone_sha256", 64),
            ("external_id_sha256", 64),
        ],
        "google_ads" => &[("google_email_sha256", 64), ("google_phone_sha256", 64)],
        "tiktok" => &[("email_sha256", 64), ("phone_sha256", 64)],
        "mailchimp" => &[("mailchimp_md5", 32)],
        _ => &[],
    }
}

fn provider_binding_keys(provider: &str) -> &'static [&'static str] {
    match provider {
        "meta" => &["audience_id"],
        "google_ads" => &["customer_id", "user_list_resource_name"],
        "tiktok" => &["audience_id", "advertiser_id"],
        "mailchimp" => &["list_id"],
        _ => &[],
    }
}

fn non_empty_str(value: Option<&Value>) -> Option<String> {
    value
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

fn clean_digits(raw: &str) -> String {
    raw.chars().filter(|c| c.is_ascii_digit()).collect()
}

/// Nonsecret concrete destination address captured at erasure time. A later
/// flow target edit must not redirect a queued removal to a new destination.
pub fn removal_binding(provider: &str, target: &Value, conn_config: &Value) -> Option<Value> {
    match provider {
        "meta" => {
            let audience_id = non_empty_str(target.get("audience_id"))?;
            Some(json!({"audience_id": audience_id}))
        }
        "google_ads" => {
            let customer_id = non_empty_str(target.get("customer_id"))
                .or_else(|| non_empty_str(conn_config.get("customer_id")))
                .map(|raw| clean_digits(&raw))
                .filter(|digits| !digits.is_empty())?;
            let resource = non_empty_str(target.get("user_list_resource_name"))?;
            Some(json!({
                "customer_id": customer_id,
                "user_list_resource_name": resource,
            }))
        }
        "tiktok" => {
            let audience_id = non_empty_str(target.get("audience_id"))
                .or_else(|| non_empty_str(target.get("custom_audience_id")))?;
            let advertiser_id = non_empty_str(target.get("advertiser_id"))
                .or_else(|| non_empty_str(conn_config.get("advertiser_id")))
                .or_else(|| {
                    conn_config
                        .get("advertiser_ids")
                        .and_then(Value::as_array)
                        .and_then(|arr| arr.first())
                        .and_then(|value| match value {
                            Value::String(s) => {
                                let trimmed = s.trim();
                                (!trimmed.is_empty()).then_some(trimmed.to_string())
                            }
                            Value::Number(n) => Some(n.to_string()),
                            _ => None,
                        })
                })?;
            Some(json!({
                "audience_id": audience_id,
                "advertiser_id": advertiser_id,
            }))
        }
        "mailchimp" => {
            let list_id = non_empty_str(target.get("list_id"))?;
            Some(json!({"list_id": list_id}))
        }
        _ => None,
    }
}

pub fn build_erasure_removal_payload(
    request_id: Uuid,
    provider: &str,
    hashes: Vec<Value>,
    binding: Value,
) -> Value {
    json!({
        ERASURE_REMOVAL_MARKER: {
            "request_id": request_id.to_string(),
            "provider": provider,
            "hashes": hashes,
            "binding": binding,
        }
    })
}

fn valid_hash_string(value: &str, expected_len: usize) -> bool {
    value.len() == expected_len
        && value
            .chars()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
}

fn validate_hashes(provider: &str, hashes: &[Value]) -> bool {
    let allowed = provider_hash_fields(provider);
    if allowed.is_empty() || hashes.is_empty() {
        return false;
    }
    for hash in hashes {
        let Some(obj) = hash.as_object() else {
            return false;
        };
        let mut any = false;
        for (key, value) in obj {
            let Some((_, len)) = allowed.iter().find(|(allowed_key, _)| allowed_key == key) else {
                return false;
            };
            let Some(text) = value.as_str() else {
                return false;
            };
            if !valid_hash_string(text, *len) {
                return false;
            }
            any = true;
        }
        if !any {
            return false;
        }
    }
    true
}

/// Strict parser for the internal erasure-removal marker. Returns
/// `(request_id, provider, hashes)` only for a well-formed marker.
fn valid_binding(provider: &str, value: &Value) -> bool {
    let Some(obj) = value.as_object() else {
        return false;
    };
    let expected = provider_binding_keys(provider);
    if expected.is_empty() || obj.len() != expected.len() {
        return false;
    }
    expected.iter().all(|key| {
        obj.contains_key(*key)
            && obj
                .get(*key)
                .and_then(Value::as_str)
                .is_some_and(|text| !text.trim().is_empty())
    })
}

fn parse_marker(payload: &Value) -> Option<(Uuid, String, Vec<Value>, Value)> {
    let outer = payload.as_object()?;
    if outer.len() != 1 || !outer.contains_key(ERASURE_REMOVAL_MARKER) {
        return None;
    }
    let marker = outer.get(ERASURE_REMOVAL_MARKER)?.as_object()?;
    if marker.len() != 4 {
        return None;
    }
    let request_id = Uuid::parse_str(marker.get("request_id")?.as_str()?).ok()?;
    let provider = marker.get("provider")?.as_str()?.to_string();
    if !PROVIDERS.contains(&provider.as_str()) {
        return None;
    }
    let hashes = marker.get("hashes")?.as_array()?.clone();
    if !validate_hashes(&provider, &hashes) {
        return None;
    }
    let binding = marker.get("binding")?.clone();
    if !valid_binding(&provider, &binding) {
        return None;
    }
    Some((request_id, provider, hashes, binding))
}

pub fn parse_erasure_removal(payload: &Value) -> Option<(Uuid, String, Vec<Value>)> {
    parse_marker(payload).map(|(request_id, provider, hashes, _)| (request_id, provider, hashes))
}

pub fn is_erasure_removal(payload: &Value) -> bool {
    parse_marker(payload).is_some()
}

/// True when the flow target has the remote identifier needed for a remove;
/// removal must never auto-create a new remote audience/list.
pub fn erasure_target_ready(provider: &str, target: &Value, conn_config: &Value) -> bool {
    removal_binding(provider, target, conn_config).is_some()
}

pub async fn send_erasure_removal(
    client: &reqwest::Client,
    provider: &str,
    target: &Value,
    conn_config: &Value,
    credentials: &Value,
    payload: &Value,
) -> Result<BatchOutcome, ProviderError> {
    let Some((request_id, marker_provider, hashes, marker_binding)) = parse_marker(payload) else {
        return Err(ProviderError::Config(
            "invalid erasure removal payload".to_string(),
        ));
    };
    if marker_provider != provider {
        return Err(ProviderError::Config(
            "erasure removal provider mismatch".to_string(),
        ));
    }
    let Some(current_binding) = removal_binding(provider, target, conn_config) else {
        return Err(ProviderError::Permanent {
            status: None,
            reason: "erasure_removal_binding_mismatch".to_string(),
            message: "erasure removal destination binding does not match current target"
                .to_string(),
            auth_invalid: false,
        });
    };
    if current_binding != marker_binding {
        return Err(ProviderError::Permanent {
            status: None,
            reason: "erasure_removal_binding_mismatch".to_string(),
            message: "erasure removal destination binding does not match current target"
                .to_string(),
            auth_invalid: false,
        });
    }
    // Meta/Google accept one identifier schema per row; split a hashed
    // identity into one synthetic user per identifier while keeping TikTok
    // (single configured calculate_type) and Mailchimp (one MD5 hash) whole.
    let split_per_identifier = matches!(provider, "meta" | "google_ads");
    let mut normalized_hashes: Vec<Value> = Vec::new();
    for hash in hashes {
        if split_per_identifier {
            if let Some(obj) = hash.as_object() {
                for (key, value) in obj {
                    let mut single = serde_json::Map::new();
                    single.insert(key.clone(), value.clone());
                    normalized_hashes.push(Value::Object(single));
                }
                continue;
            }
        }
        normalized_hashes.push(hash);
    }
    let estimated_total = i64::try_from(normalized_hashes.len()).unwrap_or(i64::MAX);
    let users: Vec<UserIdentifiers> = normalized_hashes
        .into_iter()
        .enumerate()
        .map(|(index, hash)| UserIdentifiers {
            user_id: format!("erasure:{}:{index}", request_id.simple()),
            email: None,
            phone: None,
            external_id: None,
            attributes: json!({
                open_engage_connectors::providers::common::REMOVAL_HASHES_KEY: hash
            }),
        })
        .collect();
    let batch = AudienceBatch {
        target: target.clone(),
        conn_config: conn_config.clone(),
        credentials: credentials.clone(),
        op: AudienceOp::Remove,
        users,
        session_id: None,
        estimated_total,
        batch_seq: 1,
        last_batch_flag: true,
        is_first_batch: true,
    };
    providers::send_audience_for(provider, client, &batch).await
}
