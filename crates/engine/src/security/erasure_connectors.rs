//! Connector participation in the erasure saga.
//!
//! Runs in `block_sends` before `destroy_dek`/identity deletion. Captures
//! provider-minimal hashes, queues hashed-only removal deliveries for
//! supported audience flows (including paused flows with historical remote
//! membership), redacts prior local connector history while preserving other
//! batch members, and records honest obligations for external actions the
//! supported APIs cannot perform. No raw identifiers leave this module and no
//! user-id references are stored in removal payloads/jobs.

use std::collections::{BTreeMap, HashSet};

use open_engage_connectors::providers::common as pcommon;
use open_engage_storage::delivery as dstore;
use serde_json::{json, Map, Value};
use sqlx::{PgConnection, PgPool, Row};
use uuid::Uuid;

use open_engage_contracts::Config;

use super::SecurityError;
use crate::connectors::pii::{load_identity_material, IdentityMaterial};
use crate::connectors::removal::{build_erasure_removal_payload, removal_binding};

type ErasureResult<T> = std::result::Result<T, SecurityError>;

const SUPPORTED_REMOVAL_PROVIDERS: [&str; 4] = ["meta", "google_ads", "tiktok", "mailchimp"];

struct RemovalSpec {
    flow_id: Uuid,
    provider: String,
    payload: Value,
    item_count: i32,
}

pub(super) struct ConnectorErasurePlan {
    request_id: Uuid,
    removals: Vec<RemovalSpec>,
    obligations: Vec<Value>,
}

fn obligation(
    flow_id: Uuid,
    provider: &str,
    flow_kind: &str,
    flow_status: &str,
    capability: &str,
    reason: &str,
) -> Value {
    json!({
        "flow_id": flow_id.to_string(),
        "provider": provider,
        "flow_kind": flow_kind,
        "flow_status": flow_status,
        "capability": capability,
        "outcome": "operator_action_required",
        "reason": reason,
    })
}

fn allowed_hash_keys(provider: &str, target: &Value) -> Vec<&'static str> {
    let priority_kinds = |default: &[&str]| -> Vec<String> {
        let parsed: Vec<String> = target
            .get("identifier_priority")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();
        if parsed.is_empty() {
            default.iter().map(|s| (*s).to_string()).collect()
        } else {
            parsed
        }
    };
    match provider {
        "meta" => priority_kinds(&["email", "phone", "external_id"])
            .into_iter()
            .filter_map(|kind| match kind.as_str() {
                "email" => Some("email_sha256"),
                "phone" => Some("phone_sha256"),
                "external_id" => Some("external_id_sha256"),
                _ => None,
            })
            .collect(),
        "google_ads" => priority_kinds(&["email", "phone"])
            .into_iter()
            .filter_map(|kind| match kind.as_str() {
                "email" => Some("google_email_sha256"),
                "phone" => Some("google_phone_sha256"),
                _ => None,
            })
            .collect(),
        "tiktok" => {
            let calculate_type = target
                .get("calculate_type")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or_default();
            let is_phone = calculate_type == "PHONE_SHA256"
                || (calculate_type.is_empty()
                    && priority_kinds(&["email"])
                        .first()
                        .is_some_and(|first| first == "phone"));
            vec![if is_phone {
                "phone_sha256"
            } else {
                "email_sha256"
            }]
        }
        "mailchimp" => vec!["mailchimp_md5"],
        _ => Vec::new(),
    }
}

fn hash_material_for_provider(
    provider: &str,
    target: &Value,
    materials: &[IdentityMaterial],
) -> Vec<Value> {
    let allowed = allowed_hash_keys(provider, target);
    let mut seen: HashSet<String> = HashSet::new();
    let mut out = Vec::new();
    for material in materials {
        let mut obj = Map::new();
        let email_norm = material
            .email
            .as_deref()
            .map(pcommon::normalize_email)
            .filter(|value| !value.is_empty());
        let phone_digits = material
            .phone
            .as_deref()
            .map(pcommon::normalize_phone_digits)
            .filter(|value| !value.is_empty());
        let external = material
            .external_id
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty());
        match provider {
            "meta" => {
                if let Some(email) = email_norm.as_deref() {
                    obj.insert(
                        "email_sha256".to_string(),
                        json!(pcommon::sha256_hex(email)),
                    );
                }
                if let Some(phone) = phone_digits.as_deref() {
                    obj.insert(
                        "phone_sha256".to_string(),
                        json!(pcommon::sha256_hex(phone)),
                    );
                }
                if let Some(external) = external {
                    obj.insert(
                        "external_id_sha256".to_string(),
                        json!(pcommon::sha256_hex(external)),
                    );
                }
            }
            "google_ads" => {
                if let Some(raw_email) = material.email.as_deref() {
                    let normalized = pcommon::normalize_email_google(raw_email);
                    if !normalized.is_empty() {
                        obj.insert(
                            "google_email_sha256".to_string(),
                            json!(pcommon::sha256_hex(&normalized)),
                        );
                    }
                }
                if let Some(phone) = phone_digits.as_deref() {
                    obj.insert(
                        "google_phone_sha256".to_string(),
                        json!(pcommon::sha256_hex(phone)),
                    );
                }
            }
            "tiktok" => {
                if let Some(email) = email_norm.as_deref() {
                    obj.insert(
                        "email_sha256".to_string(),
                        json!(pcommon::sha256_hex(email)),
                    );
                }
                if let Some(phone) = phone_digits.as_deref() {
                    obj.insert(
                        "phone_sha256".to_string(),
                        json!(pcommon::sha256_hex(phone)),
                    );
                }
            }
            "mailchimp" => {
                if let Some(email) = email_norm.as_deref() {
                    obj.insert(
                        "mailchimp_md5".to_string(),
                        json!(pcommon::md5_hex(email.as_bytes()).to_lowercase()),
                    );
                }
            }
            _ => {}
        }
        obj.retain(|key, _| allowed.contains(&key.as_str()));
        if obj.is_empty() {
            continue;
        }
        let value = Value::Object(obj);
        let key = value.to_string();
        if seen.insert(key) {
            out.push(value);
        }
    }
    out
}

/// Read current flows/membership/history and PII vault (before deletion) to
/// build the hashed removal plan. No database writes happen here.
pub(super) async fn build_plan(
    pool: &PgPool,
    kdl: &PgPool,
    cfg: &Config,
    request_id: Uuid,
    related: &[String],
) -> ErasureResult<ConnectorErasurePlan> {
    let flow_rows = sqlx::query(
        "SELECT f.flow_id, f.kind, f.status AS flow_status, f.target, \
                c.provider, c.status AS connection_status, c.public_config \
         FROM delivery.connector_flows f \
         JOIN delivery.connector_connections c ON c.connection_id = f.connection_id \
         WHERE (f.kind = 'audience_sync' AND ( \
                  EXISTS (SELECT 1 FROM delivery.connector_deliveries d \
                          WHERE d.flow_id = f.flow_id \
                            AND d.op IN ('add','replace','upsert') \
                            AND d.status <> 'cancelled' \
                            AND (d.subject_id = ANY($1::text[]) \
                                 OR d.payload->>'user_id' = ANY($1::text[]) \
                                 OR EXISTS (SELECT 1 FROM jsonb_array_elements_text( \
                                      COALESCE(d.payload->'user_ids', '[]'::jsonb)) u \
                                    WHERE u = ANY($1::text[])))) \
                  OR (f.segment_id IS NOT NULL AND EXISTS ( \
                      SELECT 1 FROM segments.segment_membership sm \
                      WHERE sm.segment_id = f.segment_id AND sm.user_id = ANY($1::text[]))) \
                )) \
           OR (f.kind IN ('record_sync','event_forward','notification') AND EXISTS ( \
                SELECT 1 FROM delivery.connector_deliveries d \
                WHERE d.flow_id = f.flow_id \
                  AND (d.subject_id = ANY($1::text[]) \
                       OR d.payload->>'user_id' = ANY($1::text[]) \
                       OR EXISTS (SELECT 1 FROM jsonb_array_elements_text( \
                            COALESCE(d.payload->'user_ids', '[]'::jsonb)) u \
                          WHERE u = ANY($1::text[])))))",
    )
    .bind(related)
    .fetch_all(pool)
    .await?;

    let mut materials = Vec::with_capacity(related.len());
    for user_id in related {
        materials.push(load_identity_material(pool, cfg, Some(kdl), user_id).await);
    }

    let mut removals = Vec::new();
    let mut obligations = Vec::new();
    for row in &flow_rows {
        let flow_id: Uuid = row.try_get("flow_id")?;
        let kind: String = row.try_get("kind")?;
        let flow_status: String = row.try_get("flow_status")?;
        let target: Value = row.try_get("target")?;
        let provider: String = row.try_get("provider")?;
        let public_config: Value = row.try_get("public_config")?;

        match kind.as_str() {
            "audience_sync" => {
                if !SUPPORTED_REMOVAL_PROVIDERS.contains(&provider.as_str()) {
                    obligations.push(obligation(
                        flow_id,
                        &provider,
                        &kind,
                        &flow_status,
                        "audience_removal",
                        "provider_removal_unsupported",
                    ));
                    continue;
                }
                let Some(binding) = removal_binding(&provider, &target, &public_config) else {
                    obligations.push(obligation(
                        flow_id,
                        &provider,
                        &kind,
                        &flow_status,
                        "audience_removal",
                        "remote_target_missing",
                    ));
                    continue;
                };
                let hashes = hash_material_for_provider(&provider, &target, &materials);
                if hashes.is_empty() {
                    obligations.push(obligation(
                        flow_id,
                        &provider,
                        &kind,
                        &flow_status,
                        "audience_removal",
                        "no_provider_identifier_material",
                    ));
                    continue;
                }
                let item_count = i32::try_from(hashes.len()).unwrap_or(i32::MAX);
                let payload = build_erasure_removal_payload(request_id, &provider, hashes, binding);
                removals.push(RemovalSpec {
                    flow_id,
                    provider,
                    payload,
                    item_count,
                });
            }
            "record_sync" => obligations.push(obligation(
                flow_id,
                &provider,
                &kind,
                &flow_status,
                "contact_delete",
                "provider_delete_not_implemented",
            )),
            "event_forward" => obligations.push(obligation(
                flow_id,
                &provider,
                &kind,
                &flow_status,
                "event_recall",
                "historical_events_not_recallable",
            )),
            "notification" => obligations.push(obligation(
                flow_id,
                &provider,
                &kind,
                &flow_status,
                "message_recall",
                "historical_messages_not_recallable",
            )),
            _ => obligations.push(obligation(
                flow_id,
                &provider,
                &kind,
                &flow_status,
                "connector_history",
                "unsupported_flow_kind",
            )),
        }
    }

    Ok(ConnectorErasurePlan {
        request_id,
        removals,
        obligations,
    })
}

fn payload_has_related_user(payload: &Value, related: &HashSet<String>) -> bool {
    let Some(obj) = payload.as_object() else {
        return false;
    };
    if obj
        .get("user_id")
        .and_then(Value::as_str)
        .is_some_and(|id| related.contains(id))
    {
        return true;
    }
    obj.get("user_ids")
        .and_then(Value::as_array)
        .is_some_and(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .any(|id| related.contains(id))
        })
}

/// Apply cleanup (preserving other batch members) and queue hashed removal
/// deliveries in the caller's block_sends transaction.
pub(super) async fn apply_plan(
    conn: &mut PgConnection,
    plan: &ConnectorErasurePlan,
    related: &[String],
) -> ErasureResult<Value> {
    let related_set: HashSet<String> = related.iter().cloned().collect();
    let affected_rows = sqlx::query(
        "SELECT delivery_id, payload, subject_id \
         FROM delivery.connector_deliveries \
         WHERE subject_id = ANY($1::text[]) \
            OR payload->>'user_id' = ANY($1::text[]) \
            OR EXISTS (SELECT 1 FROM jsonb_array_elements_text( \
                 COALESCE(payload->'user_ids', '[]'::jsonb)) u WHERE u = ANY($1::text[])) \
         FOR UPDATE",
    )
    .bind(related)
    .fetch_all(&mut *conn)
    .await?;

    let mut rows_redacted: i64 = 0;
    let mut rows_cancelled: i64 = 0;
    let mut jobs_deleted: i64 = 0;

    for row in &affected_rows {
        let delivery_id: Uuid = row.try_get("delivery_id")?;
        let payload: Value = row.try_get("payload").unwrap_or(Value::Null);
        let subject_id: Option<String> = row.try_get("subject_id").ok().flatten();
        if !payload_has_related_user(&payload, &related_set)
            && !subject_id
                .as_deref()
                .is_some_and(|subject| related_set.contains(subject))
        {
            continue;
        }
        let mut new_payload = Map::new();
        if let Some(obj) = payload.as_object() {
            for (key, value) in obj {
                if key == "user_ids" {
                    if let Some(arr) = value.as_array() {
                        let kept: Vec<Value> = arr
                            .iter()
                            .filter(|entry| {
                                entry
                                    .as_str()
                                    .map(|id| !related_set.contains(id))
                                    .unwrap_or(true)
                            })
                            .cloned()
                            .collect();
                        if !kept.is_empty() {
                            new_payload.insert(key.clone(), Value::Array(kept));
                        }
                    }
                } else if key == "user_id" {
                    let related_scalar = value.as_str().is_some_and(|id| related_set.contains(id));
                    if !related_scalar {
                        new_payload.insert(key.clone(), value.clone());
                    }
                } else {
                    new_payload.insert(key.clone(), value.clone());
                }
            }
        }
        let subject_was_related = subject_id
            .as_deref()
            .is_some_and(|subject| related_set.contains(subject));
        let new_subject = if subject_was_related {
            None
        } else {
            subject_id.clone()
        };
        let still_has_members = new_payload
            .get("user_ids")
            .and_then(Value::as_array)
            .is_some_and(|arr| !arr.is_empty())
            || new_payload.get("user_id").and_then(Value::as_str).is_some();

        if still_has_members {
            sqlx::query(
                "UPDATE delivery.connector_deliveries \
                 SET payload=$2, subject_id=$3, request_preview='{}'::jsonb, \
                     response_preview='{}'::jsonb, updated_at=clock_timestamp() \
                 WHERE delivery_id=$1",
            )
            .bind(delivery_id)
            .bind(Value::Object(new_payload))
            .bind(new_subject.as_deref())
            .execute(&mut *conn)
            .await?;
            rows_redacted += 1;
            continue;
        }

        // No remaining members: redact the row and cancel pending work.
        let status: String = sqlx::query_scalar(
            "UPDATE delivery.connector_deliveries \
             SET payload='{}'::jsonb, subject_id=NULL, request_preview='{}'::jsonb, \
                 response_preview='{}'::jsonb, \
                 status=CASE WHEN status IN ('pending','failed','processing') \
                             THEN 'cancelled' ELSE status END, \
                 last_error=CASE WHEN status IN ('pending','failed','processing') \
                                 THEN 'profile_erased' ELSE last_error END, \
                 lease_id=NULL, lease_until=NULL, updated_at=clock_timestamp() \
             WHERE delivery_id=$1 RETURNING status",
        )
        .bind(delivery_id)
        .fetch_one(&mut *conn)
        .await?;
        rows_redacted += 1;
        if status == "cancelled" {
            rows_cancelled += 1;
        }
        // Any remaining pending/failed work for a fully redacted delivery is
        // dead; delete it so it cannot be claimed after erasure.
        let deleted = sqlx::query(
            "DELETE FROM delivery.jobs \
             WHERE kind='connector.deliver' AND payload->>'delivery_id'=$1 \
               AND status IN ('pending','failed')",
        )
        .bind(delivery_id.to_string())
        .execute(&mut *conn)
        .await?
        .rows_affected();
        jobs_deleted += deleted as i64;
    }

    let mut removal_entries = Vec::new();
    let mut obligations_by_capability: BTreeMap<String, usize> = BTreeMap::new();
    for spec in &plan.removals {
        let dedupe_key = format!("erasure:{}:{}", plan.request_id, spec.flow_id);
        let input = dstore::NewDelivery {
            flow_id: spec.flow_id,
            kind: "audience_batch".to_string(),
            op: "remove".to_string(),
            subject_id: None,
            dedupe_key: dedupe_key.clone(),
            payload: spec.payload.clone(),
            max_attempts: None,
            due_at: None,
            item_count: spec.item_count,
        };
        let inserted = dstore::insert_delivery_and_job(&mut *conn, &input)
            .await
            .map_err(SecurityError::from)?;
        let delivery_id = match inserted {
            Some(id) => id,
            None => {
                // Already queued on a retried step for the same flow/request.
                let existing: Option<Uuid> = sqlx::query_scalar(
                    "SELECT delivery_id FROM delivery.connector_deliveries \
                     WHERE flow_id=$1 AND dedupe_key=$2",
                )
                .bind(spec.flow_id)
                .bind(&dedupe_key)
                .fetch_optional(&mut *conn)
                .await?;
                match existing {
                    Some(id) => id,
                    None => {
                        // Flow disappeared between planning and apply; record an
                        // honest obligation instead of failing the erasure saga.
                        let flow_status: Option<String> = sqlx::query_scalar(
                            "SELECT status FROM delivery.connector_flows WHERE flow_id=$1",
                        )
                        .bind(spec.flow_id)
                        .fetch_optional(&mut *conn)
                        .await?;
                        if flow_status.is_none() {
                            *obligations_by_capability
                                .entry("audience_removal".to_string())
                                .or_insert(0) += 1;
                            removal_entries.push(json!({
                                "flow_id": spec.flow_id.to_string(),
                                "provider": spec.provider,
                                "capability": "audience_removal",
                                "outcome": "operator_action_required",
                                "reason": "flow_removed_before_queue",
                            }));
                        }
                        continue;
                    }
                }
            }
        };
        removal_entries.push(json!({
            "flow_id": spec.flow_id.to_string(),
            "provider": spec.provider,
            "capability": "audience_removal",
            "outcome": "queued",
            "delivery_id": delivery_id.to_string(),
        }));
    }

    for entry in &plan.obligations {
        if let Some(capability) = entry.get("capability").and_then(Value::as_str) {
            *obligations_by_capability
                .entry(capability.to_string())
                .or_insert(0) += 1;
        }
        removal_entries.push(entry.clone());
    }

    Ok(json!({
        "connector_rows_redacted": rows_redacted,
        "connector_rows_cancelled": rows_cancelled,
        "connector_jobs_deleted": jobs_deleted,
        "connector_removals": removal_entries,
        "connector_obligations_by_capability": obligations_by_capability,
    }))
}

/// Canary query: no local connector delivery may still reference the erased
/// user id in subject or payload fields.
pub(super) async fn count_connector_user_refs(
    pool: &PgPool,
    related: &[String],
) -> ErasureResult<i64> {
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM delivery.connector_deliveries d \
         WHERE d.subject_id = ANY($1::text[]) \
            OR d.payload->>'user_id' = ANY($1::text[]) \
            OR EXISTS (SELECT 1 FROM jsonb_array_elements_text( \
                 COALESCE(d.payload->'user_ids', '[]'::jsonb)) u WHERE u = ANY($1::text[]))",
    )
    .bind(related)
    .fetch_one(pool)
    .await?;
    Ok(count)
}
