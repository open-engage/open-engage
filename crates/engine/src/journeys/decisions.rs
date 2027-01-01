use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use uuid::Uuid;

use crate::segments::{evaluate_profile, evaluate_profile_tx};
use crate::{EngineError, Result};
use open_engage_storage::journeys as store;

/// Deterministic A/B bucket per §8.7: SHA256(journey_id:run_id:node_id),
/// big-endian u64 from the first 8 bytes mod 100, cumulative over variants
/// sorted ascending by key.
pub fn ab_variant(
    journey_id: Uuid,
    run_id: Uuid,
    node_id: &str,
    variants: &[(String, i64)],
) -> String {
    let input = format!("{journey_id}:{run_id}:{node_id}");
    let digest = Sha256::digest(input.as_bytes());
    let mut first = [0u8; 8];
    first.copy_from_slice(&digest[..8]);
    let bucket = i64::from_be_bytes(first) as u64 % 100;
    let mut sorted: Vec<(String, i64)> = variants.to_vec();
    sorted.sort_by(|a, b| a.0.cmp(&b.0));
    let mut cum: u64 = 0;
    for (key, weight) in &sorted {
        cum += (*weight).max(0) as u64;
        if bucket < cum {
            return key.clone();
        }
    }
    sorted
        .last()
        .map(|v| v.0.clone())
        .unwrap_or_else(|| "control".to_string())
}

/// Deterministic journey message_id (§0/§9.1 formula).
pub fn journey_message_id(run_id: Uuid, node_id: &str, version: i32) -> String {
    let input = format!("{run_id}:{node_id}:{version}");
    hex::encode(Sha256::digest(input.as_bytes()))
}

/// Re-entry check. Returns true when a new run may start.
pub async fn reentry_allowed(
    pool: &PgPool,
    journey: &store::Journey,
    user_id: &str,
) -> Result<bool> {
    if store::has_active_run(pool, journey.journey_id, user_id).await? {
        return Ok(false);
    }
    match journey.reentry_policy.as_str() {
        "never" => Ok(store::count_runs(pool, journey.journey_id, user_id).await? == 0),
        "after_completion" => Ok(!store::has_run_in_statuses(
            pool,
            journey.journey_id,
            user_id,
            &["cancelled", "failed"],
        )
        .await?),
        _ => Ok(true), // always
    }
}

/// Trigger frequency cap as (window hours, max entries); None when unset.
pub(super) fn frequency_cap(definition: &Value) -> Option<(i64, i64)> {
    definition
        .get("trigger")
        .and_then(|trigger| trigger.get("frequency_cap"))
        .and_then(|cap| {
            let window = cap.get("window").and_then(Value::as_str)?;
            let hours = match window {
                "24h" => 24,
                "7d" => 168,
                _ => return None,
            };
            let max = cap.get("max").and_then(Value::as_i64).unwrap_or(1);
            Some((hours, max.max(1)))
        })
}

/// Creates a run when re-entry allows. Returns None when blocked.
pub async fn try_create_run(
    pool: &PgPool,
    journey: &store::Journey,
    user_id: &str,
    trigger_type: &str,
    extra_context: Value,
) -> Result<Option<store::JourneyRun>> {
    if !reentry_allowed(pool, journey, user_id).await? {
        return Ok(None);
    }
    let max_entries = frequency_cap(&journey.definition);
    let entry = journey
        .definition
        .get("entry_node_id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let epoch = store::count_runs(pool, journey.journey_id, user_id).await? + 1;
    let mut ctx = serde_json::json!({"trigger_type": trigger_type});
    if let Some(obj) = extra_context.as_object() {
        for (k, v) in obj {
            ctx[k] = v.clone();
        }
    }
    match store::create_run_limited(
        pool,
        journey.journey_id,
        journey.version,
        user_id,
        epoch as i32,
        &entry,
        ctx,
        &journey.reentry_policy,
        max_entries,
    )
    .await
    {
        Ok(run) => Ok(run),
        Err(open_engage_storage::StorageError::Conflict(_)) => Ok(None),
        Err(e) => Err(EngineError::Storage(e)),
    }
}

pub(super) fn node_by_id<'a>(def: &'a Value, id: &str) -> Option<&'a Value> {
    def.get("nodes")
        .and_then(Value::as_array)
        .and_then(|nodes| {
            nodes
                .iter()
                .find(|n| n.get("id").and_then(Value::as_str) == Some(id))
        })
}

pub(super) fn next_node(def: &Value, from: &str, label: &str) -> Option<String> {
    def.get("edges")
        .and_then(Value::as_array)
        .and_then(|edges| {
            edges.iter().find_map(|e| {
                if e.get("from").and_then(Value::as_str) == Some(from)
                    && e.get("label").and_then(Value::as_str) == Some(label)
                {
                    e.get("to").and_then(Value::as_str).map(str::to_string)
                } else {
                    None
                }
            })
        })
}

pub(super) async fn exit_condition_met_tx(
    conn: &mut sqlx::PgConnection,
    def: &Value,
    user_id: &str,
) -> Result<bool> {
    let exits = def
        .get("exit_conditions")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    for rule in &exits {
        if evaluate_profile_tx(&mut *conn, user_id, rule).await? {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) async fn exit_condition_met(pool: &PgPool, def: &Value, user_id: &str) -> Result<bool> {
    let exits = def
        .get("exit_conditions")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    for rule in &exits {
        if evaluate_profile(pool, user_id, rule).await? {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) fn render_webhook(value: &mut Value, context: &Value, budget: &mut usize) -> Result<()> {
    match value {
        Value::Object(map) => {
            for child in map.values_mut() {
                render_webhook(child, context, budget)?;
            }
        }
        Value::Array(list) => {
            for child in list {
                render_webhook(child, context, budget)?;
            }
        }
        Value::String(text) => {
            if text.contains("{{") || text.contains("{%") {
                *text = crate::delivery::render_template(text, context, false)
                    .map_err(EngineError::InvalidInput)?
                    .text;
            }
            *budget = budget
                .checked_sub(text.len())
                .ok_or_else(|| EngineError::InvalidInput("webhook payload too large".into()))?;
        }
        _ => {}
    }
    Ok(())
}
