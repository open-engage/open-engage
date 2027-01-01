use std::collections::HashMap;
use std::time::Instant;

use serde_json::Value;
use sqlx::{PgConnection, PgPool};

use crate::{EngineError, Result};
use open_engage_storage::segments as store;

use super::*;
use crate::identity::IdentityKeys;

fn resolve_attr<'a>(attrs: &'a Value, path: &str) -> Option<&'a Value> {
    let mut cur = attrs;
    for seg in path.split('.') {
        cur = cur.get(seg)?;
    }
    Some(cur)
}

fn json_num(v: &Value) -> Option<f64> {
    v.as_f64()
}

/// Pure rule evaluation. `counts` maps (event, window-secs, canonical
/// filters) -> qualified occurrence count; `consents` maps (channel, purpose)
/// -> latest effective consent status.
pub fn eval_rule(
    rule: &Value,
    attrs: &Value,
    counts: &HashMap<store::EventPredicate, i64>,
    consents: &HashMap<(String, String), Option<String>>,
) -> bool {
    let obj = match rule.as_object() {
        Some(o) => o,
        None => return false,
    };
    match obj.get("type").and_then(Value::as_str) {
        Some("attribute") => eval_attribute(obj, attrs),
        Some("event") => {
            let key = event_predicate(obj);
            let c = counts.get(&key).copied().unwrap_or(0);
            let n = obj.get("count").and_then(Value::as_i64).unwrap_or(0);
            match obj.get("op").and_then(Value::as_str) {
                Some("gte") => c >= n,
                Some("lte") => c <= n,
                Some("eq") => c == n,
                _ => false,
            }
        }
        Some("consent") => {
            let channel = obj.get("channel").and_then(Value::as_str).unwrap_or("");
            let purpose = obj.get("purpose").and_then(Value::as_str).unwrap_or("");
            let want = obj.get("status").and_then(Value::as_str).unwrap_or("");
            consents
                .get(&(channel.to_string(), purpose.to_string()))
                .and_then(|status| status.as_deref())
                .is_some_and(|status| status == want)
        }
        Some("and") => obj
            .get("children")
            .and_then(Value::as_array)
            .is_some_and(|ch| {
                !ch.is_empty() && ch.iter().all(|c| eval_rule(c, attrs, counts, consents))
            }),
        Some("or") => obj
            .get("children")
            .and_then(Value::as_array)
            .is_some_and(|ch| ch.iter().any(|c| eval_rule(c, attrs, counts, consents))),
        Some("not") => match obj.get("child") {
            Some(child) => !eval_rule(child, attrs, counts, consents),
            None => false,
        },
        _ => false,
    }
}

fn eval_attribute(obj: &serde_json::Map<String, Value>, attrs: &Value) -> bool {
    let path = obj.get("attribute").and_then(Value::as_str).unwrap_or("");
    let resolved = resolve_attr(attrs, path);
    let present = resolved.is_some_and(|v| !v.is_null());
    let value = obj.get("value").cloned().unwrap_or(Value::Null);
    match obj.get("op").and_then(Value::as_str) {
        Some("eq") => match resolved {
            Some(v) => v == &value,
            None => value.is_null(),
        },
        Some("neq") => present && resolved != Some(&value),
        Some("in") => match (resolved, value.as_array()) {
            (Some(v), Some(items)) => present && items.iter().any(|i| i == v),
            _ => false,
        },
        Some("gt") | Some("gte") | Some("lt") | Some("lte") => {
            let (a, b) = match (resolved.and_then(json_num), json_num(&value)) {
                (Some(a), Some(b)) => (a, b),
                _ => return false,
            };
            match obj.get("op").and_then(Value::as_str).unwrap_or("") {
                "gt" => a > b,
                "gte" => a >= b,
                "lt" => a < b,
                _ => a <= b,
            }
        }
        Some("exists") => {
            let want = value.as_bool().unwrap_or(true);
            present == want
        }
        Some("contains") => match resolved {
            Some(Value::String(s)) => value.as_str().is_some_and(|sub| s.contains(sub)),
            Some(Value::Array(items)) => present && items.iter().any(|i| i == &value),
            _ => false,
        },
        _ => false,
    }
}

pub(super) fn counts_for(
    preds: &[store::EventPredicate],
    counts: Vec<i64>,
) -> HashMap<store::EventPredicate, i64> {
    preds.iter().cloned().zip(counts).collect()
}

pub(super) fn consents_for(
    preds: &[(String, String, String)],
    values: &[Option<String>],
) -> HashMap<(String, String), Option<String>> {
    preds
        .iter()
        .zip(values)
        .map(|((channel, purpose, _), value)| ((channel.clone(), purpose.clone()), value.clone()))
        .collect()
}

/// Read attributes, window counts and effective consent from one snapshot.
pub async fn evaluate_profile(pool: &PgPool, user: &str, rule: &Value) -> Result<bool> {
    evaluate_profile_with_mode(pool, user, rule, super::evaluator_mode()).await
}

pub async fn evaluate_profile_with_mode(
    pool: &PgPool,
    user: &str,
    rule: &Value,
    mode: super::EvaluatorMode,
) -> Result<bool> {
    match mode {
        super::EvaluatorMode::Legacy => {
            let preds = collect_event_preds(rule);
            let consent_preds = collect_consent_preds(rule);
            let row = load_input(pool, user, &preds, &consent_preds).await?;
            let counts = counts_for(&preds, row.counts);
            let consents = consents_for(&consent_preds, &row.consents);
            Ok(row
                .attributes
                .as_ref()
                .is_some_and(|a| eval_rule(rule, a, &counts, &consents)))
        }
        super::EvaluatorMode::Planned => {
            let plan = super::planned::logical_plan_for_rule(rule)?;
            let rows = super::planned::evaluate_planned(
                pool,
                store::Candidates::User(user),
                &[&plan],
            )
            .await?;
            Ok(rows
                .first()
                .and_then(|row| row.matched.first().copied())
                .unwrap_or(false))
        }
    }
}

/// Same evaluation pinned to the caller's transaction/connection so journey
/// workflow transitions can evaluate rules while holding run fences.
pub async fn evaluate_profile_tx(
    conn: &mut PgConnection,
    user: &str,
    rule: &Value,
) -> Result<bool> {
    match super::evaluator_mode() {
        super::EvaluatorMode::Legacy => {
            let preds = collect_event_preds(rule);
            let consent_preds = collect_consent_preds(rule);
            let row = store::evaluation_inputs(
                &mut *conn,
                store::Candidates::User(user),
                &preds,
                &consent_preds,
            )
            .await?
            .pop()
            .ok_or_else(|| EngineError::NotFound("evaluation input missing".into()))?;
            let counts = counts_for(&preds, row.counts);
            let consents = consents_for(&consent_preds, &row.consents);
            Ok(row
                .attributes
                .as_ref()
                .is_some_and(|a| eval_rule(rule, a, &counts, &consents)))
        }
        super::EvaluatorMode::Planned => {
            let plan = super::planned::logical_plan_for_rule(rule)?;
            let rows = store::evaluate_plans(
                &mut *conn,
                store::Candidates::User(user),
                &[&plan],
            )
            .await?;
            Ok(rows
                .first()
                .and_then(|row| row.matched.first().copied())
                .unwrap_or(false))
        }
    }
}

pub(super) async fn load_input(
    pool: &PgPool,
    user: &str,
    preds: &[store::EventPredicate],
    consent_preds: &[(String, String, String)],
) -> Result<store::EvaluationInput> {
    store::evaluation_inputs(pool, store::Candidates::User(user), preds, consent_preds)
        .await?
        .pop()
        .ok_or_else(|| EngineError::NotFound("evaluation input missing".into()))
}

const MAX_PREVIEW_PROFILES: usize = 500;

struct MatchedProfile {
    user_id: String,
    email_hash: Option<Vec<u8>>,
    phone_hash: Option<Vec<u8>>,
    marketing_consents: [Option<String>; 5],
    has_active_device: bool,
}

struct PreviewSummary {
    evaluated: usize,
    profile_total: i64,
    exact: bool,
    count: usize,
    sample: Vec<Value>,
    matched: Vec<MatchedProfile>,
}

/// A bounded, deterministic slice. Never extrapolate a population estimate
/// from the first page or persist changes while previewing an unsaved rule.
pub async fn preview_rule(
    pool: &PgPool,
    keys: &IdentityKeys,
    rule: &Value,
    limit: usize,
) -> Result<Value> {
    preview_rule_with_mode(pool, keys, rule, limit, super::evaluator_mode()).await
}

pub async fn preview_rule_with_mode(
    pool: &PgPool,
    keys: &IdentityKeys,
    rule: &Value,
    limit: usize,
    mode: super::EvaluatorMode,
) -> Result<Value> {
    let started = Instant::now();
    match mode {
        super::EvaluatorMode::Legacy => preview_rule_legacy(pool, keys, rule, limit, started).await,
        super::EvaluatorMode::Planned => {
            preview_rule_planned(pool, keys, rule, limit, started).await
        }
    }
}

async fn preview_rule_legacy(
    pool: &PgPool,
    keys: &IdentityKeys,
    rule: &Value,
    limit: usize,
    started: Instant,
) -> Result<Value> {
    let preds = collect_event_preds(rule);
    let consent_preds = collect_consent_preds(rule);
    let mut rows = store::evaluation_inputs(
        pool,
        store::Candidates::Preview((MAX_PREVIEW_PROFILES + 1) as i64),
        &preds,
        &consent_preds,
    )
    .await?;
    let exact = rows.len() <= MAX_PREVIEW_PROFILES;
    rows.truncate(MAX_PREVIEW_PROFILES);
    let evaluated = rows.len();
    let profile_total = store::active_profile_count(pool).await?;
    let mut count = 0usize;
    let mut sample = Vec::new();
    let mut matched = Vec::new();
    for row in &rows {
        let Some(attrs) = row.attributes.as_ref() else {
            continue;
        };
        let counts = counts_for(&preds, row.counts.clone());
        let consents = consents_for(&consent_preds, &row.consents);
        if eval_rule(rule, attrs, &counts, &consents) {
            count += 1;
            if sample.len() < limit {
                sample.push(serde_json::json!({
                    "user_id": row.user_id,
                    "attributes": attrs,
                    "matched_at": null
                }));
            }
            matched.push(MatchedProfile {
                user_id: row.user_id.clone(),
                email_hash: row.email_hash.clone(),
                phone_hash: row.phone_hash.clone(),
                marketing_consents: row.marketing_consents.clone(),
                has_active_device: row.has_active_device,
            });
        }
    }
    preview_response(
        pool,
        keys,
        started,
        PreviewSummary {
            evaluated,
            profile_total,
            exact,
            count,
            sample,
            matched,
        },
    )
    .await
}

async fn preview_rule_planned(
    pool: &PgPool,
    keys: &IdentityKeys,
    rule: &Value,
    limit: usize,
    started: Instant,
) -> Result<Value> {
    let plan = super::planned::logical_plan_for_rule(rule)?;
    let mut rows =
        super::planned::preview_planned(pool, &plan, (MAX_PREVIEW_PROFILES + 1) as i64).await?;
    let exact = rows.len() <= MAX_PREVIEW_PROFILES;
    rows.truncate(MAX_PREVIEW_PROFILES);
    let evaluated = rows.len();
    let profile_total = store::active_profile_count(pool).await?;
    let mut count = 0usize;
    let mut sample = Vec::new();
    let mut matched = Vec::new();
    for row in rows {
        if !row.matched {
            continue;
        }
        let Some(attrs) = row.attributes else {
            continue;
        };
        count += 1;
        if sample.len() < limit {
            sample.push(serde_json::json!({
                "user_id": &row.user_id,
                "attributes": &attrs,
                "matched_at": null
            }));
        }
        matched.push(MatchedProfile {
            user_id: row.user_id,
            email_hash: row.email_hash,
            phone_hash: row.phone_hash,
            marketing_consents: row.marketing_consents,
            has_active_device: row.has_active_device,
        });
    }
    preview_response(
        pool,
        keys,
        started,
        PreviewSummary {
            evaluated,
            profile_total,
            exact,
            count,
            sample,
            matched,
        },
    )
    .await
}

async fn preview_response(
    pool: &PgPool,
    keys: &IdentityKeys,
    started: Instant,
    summary: PreviewSummary,
) -> Result<Value> {
    let PreviewSummary {
        evaluated,
        profile_total,
        exact,
        count,
        sample,
        matched,
    } = summary;
    let reachability = matched_reachability(pool, keys, &matched).await?;
    Ok(serde_json::json!({
        "count": count,
        "count_exact": exact,
        "profiles_evaluated": evaluated,
        "profile_total": profile_total,
        "partial_coverage": !exact,
        "denominator": "evaluated_active_profiles",
        "duration_ms": started.elapsed().as_millis() as u64,
        "reachable_counts": reachability["reachable"],
        "channel_reachability": reachability["channels"],
        "estimate": false,
        "job_id": null,
        "sample": sample
    }))
}

fn identity_hash(keys: &IdentityKeys, label: &str) -> Vec<u8> {
    crate::identity::hmac_sha256(&keys.pii_hash_key, format!("webhook|{label}").as_bytes())
}

async fn matched_reachability(
    pool: &PgPool,
    keys: &IdentityKeys,
    matched: &[MatchedProfile],
) -> Result<Value> {
    let mut all_hashes: Vec<Vec<u8>> = Vec::new();
    for row in matched {
        if let Some(hash) = &row.email_hash {
            all_hashes.push(hash.clone());
        }
        if let Some(hash) = &row.phone_hash {
            all_hashes.push(hash.clone());
        }
        all_hashes.push(identity_hash(keys, &row.user_id));
    }
    all_hashes.sort();
    all_hashes.dedup();
    let suppressions = store::active_suppressions_for_hashes(pool, &all_hashes).await?;

    let mut stats: [HashMap<&str, usize>; 5] = [
        HashMap::new(),
        HashMap::new(),
        HashMap::new(),
        HashMap::new(),
        HashMap::new(),
    ];
    for row in matched {
        let channels = ["email", "sms", "webhook", "push", "in_app"];
        for (idx, channel) in channels.iter().enumerate() {
            let entry = stats[idx].entry("matched").or_insert(0);
            *entry += 1;
            let (contact_hash, has_contact, consent_ok) = match *channel {
                "email" => (
                    row.email_hash.clone(),
                    row.email_hash.is_some(),
                    row.marketing_consents[0].as_deref() == Some("granted"),
                ),
                "sms" => (
                    row.phone_hash.clone(),
                    row.phone_hash.is_some(),
                    row.marketing_consents[1].as_deref() == Some("granted"),
                ),
                "push" => (
                    Some(identity_hash(keys, &row.user_id)),
                    row.has_active_device,
                    row.marketing_consents[3].as_deref() == Some("granted"),
                ),
                "in_app" => (
                    Some(identity_hash(keys, &row.user_id)),
                    true,
                    row.marketing_consents[4].as_deref() == Some("granted"),
                ),
                _ => (
                    Some(identity_hash(keys, &row.user_id)),
                    true,
                    row.marketing_consents[2].as_deref() == Some("granted"),
                ),
            };
            if !has_contact {
                *stats[idx].entry("contact_missing").or_insert(0) += 1;
            }
            let suppressed = contact_hash
                .as_ref()
                .is_some_and(|hash| suppressions.contains(&((*channel).to_string(), hash.clone())));
            if suppressed {
                *stats[idx].entry("suppressed").or_insert(0) += 1;
            }
            if !consent_ok {
                *stats[idx].entry("consent_not_granted").or_insert(0) += 1;
            }
            if has_contact && consent_ok && !suppressed {
                *stats[idx].entry("reachable").or_insert(0) += 1;
            }
        }
    }
    let value_for = |idx: usize| -> Value {
        let get = |key: &str| stats[idx].get(key).copied().unwrap_or(0);
        serde_json::json!({
            "matched": get("matched"),
            "reachable": get("reachable"),
            "contact_missing": get("contact_missing"),
            "suppressed": get("suppressed"),
            "consent_not_granted": get("consent_not_granted"),
        })
    };
    let reachable = serde_json::json!({
        "email": stats[0].get("reachable").copied().unwrap_or(0),
        "sms": stats[1].get("reachable").copied().unwrap_or(0),
        "webhook": stats[2].get("reachable").copied().unwrap_or(0),
        "push": stats[3].get("reachable").copied().unwrap_or(0),
        "in_app": stats[4].get("reachable").copied().unwrap_or(0),
    });
    Ok(serde_json::json!({
        "reachable": reachable,
        "channels": {
            "email": value_for(0),
            "sms": value_for(1),
            "webhook": value_for(2),
            "push": value_for(3),
            "in_app": value_for(4),
        }
    }))
}
