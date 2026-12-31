use serde_json::{Map, Value};
use sqlx::postgres::PgConnection;
use uuid::Uuid;

use open_engage_storage::identity as idb;
use open_engage_storage::ingestion as gdb;

use crate::identity::{self, IdentKind, IdentifierInput, IdentityKeys};

use super::content::content_fingerprint;
use super::parsing::validate_schema;
use super::types::PII_KEYS;
use super::*;

// ---------------------------------------------------------------- record pipeline

fn extract_pii(map: &Map<String, Value>, into: &mut Map<String, Value>) -> Map<String, Value> {
    // Top-level classified keys keep the existing vault routing (values moved
    // to `into` by canonical lower-case key). Classified keys nested inside
    // the remaining values are stripped recursively and never promoted.
    let mut kept = Map::new();
    for (k, v) in map {
        let lower = k.to_lowercase();
        if PII_KEYS.contains(&lower.as_str()) {
            let canonical = match lower.as_str() {
                "phone_number" => "phone",
                "ip_address" => "ip",
                other => other,
            };
            into.insert(canonical.to_string(), v.clone());
        } else {
            kept.insert(k.clone(), strip_classified_value(v));
        }
    }
    kept
}

fn redact(map: &Map<String, Value>) -> Value {
    // Quarantine payloads keep their shape: classified values are replaced
    // with "[redacted]" at any depth, non-classified fields preserved.
    redact_classified_value(&Value::Object(map.clone()))
}

fn event_type_of(parsed: &ParsedCall) -> Option<String> {
    match parsed.call_type {
        CallType::Track => parsed.event.clone(),
        CallType::Page => Some("page".to_string()),
        CallType::Screen => Some("screen".to_string()),
        CallType::Group => Some("group".to_string()),
        _ => None,
    }
}

fn stored_properties_pre_strip(parsed: &ParsedCall) -> Map<String, Value> {
    match parsed.call_type {
        CallType::Group => {
            let mut m = parsed.properties.clone();
            if let Some(g) = &parsed.group_id {
                m.insert("group_id".to_string(), Value::String(g.clone()));
            }
            m.insert("traits".to_string(), Value::Object(parsed.traits.clone()));
            m
        }
        CallType::Page | CallType::Screen => {
            let mut m = parsed.properties.clone();
            if let Some(n) = &parsed.name {
                m.insert("name".to_string(), Value::String(n.clone()));
            }
            m
        }
        _ => parsed.properties.clone(),
    }
}

pub(super) enum RecordOutcome {
    Accepted {
        user_id: String,
        quarantined_identity: bool,
    },
    Duplicate,
    Conflict,
    SchemaViolation {
        user_id: String,
        errors: Vec<(String, String)>,
    },
}

/// Process one parsed call inside `conn` under a caller-managed savepoint.
/// The caller rolls back to the savepoint on `Duplicate` or error and
/// releases it otherwise.
#[allow(clippy::result_large_err)]
pub(super) async fn process_record(
    conn: &mut PgConnection,
    keys: &IdentityKeys,
    parsed: &ParsedCall,
    source: &str,
) -> Result<(RecordOutcome, Uuid, Option<String>)> {
    let event_id: Uuid = match &parsed.message_id {
        Some(m) => Uuid::parse_str(m).unwrap_or_else(|_| Uuid::now_v7()),
        None => Uuid::now_v7(),
    };
    let message_id = parsed.message_id.clone();
    let (content_version, content_hash) = content_fingerprint(parsed);

    // Strict-schema check (read-only) runs before any write.
    let pre_strip = stored_properties_pre_strip(parsed);
    let mut schema_errors: Vec<(String, String)> = Vec::new();
    let mut schema_version: Option<i32> = None;
    if parsed.call_type.writes_event() {
        if let Some(et) = event_type_of(parsed) {
            if let Some((version, schema)) = gdb::active_strict_schema(conn, &et).await? {
                schema_version = Some(version);
                validate_schema(
                    &schema,
                    &Value::Object(pre_strip.clone()),
                    "properties",
                    &mut schema_errors,
                );
            }
        }
    }

    // Schema failures write only quarantine evidence: no dedupe reservation or
    // identity side effects, so a corrected resubmission can still succeed.
    if !schema_errors.is_empty() {
        if let Some(decision) = gdb::dedupe_status(
            conn,
            event_id,
            message_id.as_deref(),
            content_version,
            &content_hash,
        )
        .await?
        {
            let outcome = match decision {
                gdb::DedupeDecision::Conflict => RecordOutcome::Conflict,
                gdb::DedupeDecision::Duplicate | gdb::DedupeDecision::Inserted => {
                    RecordOutcome::Duplicate
                }
            };
            return Ok((outcome, event_id, message_id));
        }
        let et = event_type_of(parsed).unwrap_or_default();
        let errors_json: Vec<Value> = schema_errors
            .iter()
            .map(|(field, message)| {
                serde_json::json!({
                    "field": field,
                    "code": "schema_violation",
                    "message": message,
                })
            })
            .collect();
        let redacted = redact(&pre_strip);
        let canonical_payload =
            serde_json::to_vec(&Value::Object(pre_strip.clone())).unwrap_or_default();
        let digest = sha256_bytes(&canonical_payload);
        gdb::insert_quarantine(
            conn,
            Some(event_id),
            message_id.as_deref(),
            &et,
            schema_version,
            &Value::Array(errors_json),
            &redacted,
            &digest,
        )
        .await?;
        return Ok((
            RecordOutcome::SchemaViolation {
                user_id: String::new(),
                errors: schema_errors,
            },
            event_id,
            message_id,
        ));
    }

    // Dedupe first: a duplicate/conflict must produce zero downstream rows.
    match gdb::reserve_dedupe(
        conn,
        event_id,
        message_id.as_deref(),
        content_version,
        &content_hash,
    )
    .await?
    {
        gdb::DedupeDecision::Inserted => {}
        gdb::DedupeDecision::Duplicate => {
            return Ok((RecordOutcome::Duplicate, event_id, message_id));
        }
        gdb::DedupeDecision::Conflict => {
            return Ok((RecordOutcome::Conflict, event_id, message_id));
        }
    }

    // --- identity resolution
    let mut vault_fields: Map<String, Value> = Map::new();
    let mut identifier_inputs: Vec<IdentifierInput> = Vec::new();
    if let Some(u) = &parsed.user_id {
        identifier_inputs.push(IdentifierInput {
            kind: IdentKind::ExternalId,
            value: u.clone(),
        });
    }
    if let Some(a) = &parsed.anonymous_id {
        identifier_inputs.push(IdentifierInput {
            kind: IdentKind::AnonymousId,
            value: a.clone(),
        });
    }
    if parsed.call_type == CallType::Alias {
        if let Some(prev) = &parsed.previous_id {
            // previousId may be an old anonymous id or an old user id;
            // resolve whichever namespace owns it, else treat as anonymous.
            let as_anon = gdb_lookup_owner(conn, "anonymous_id", prev).await?;
            let kind = match as_anon.is_some() {
                true => IdentKind::AnonymousId,
                false => match gdb_lookup_owner(conn, "external_id", prev).await? {
                    Some(_) => IdentKind::ExternalId,
                    None => IdentKind::AnonymousId,
                },
            };
            let already = identifier_inputs
                .iter()
                .any(|i| i.kind == kind && i.value == *prev);
            if !already {
                identifier_inputs.push(IdentifierInput {
                    kind,
                    value: prev.clone(),
                });
            }
        }
    }
    // PII extraction: traits (identify), properties and context.
    let traits_clean = extract_pii(&parsed.traits, &mut vault_fields);
    let mut props_clean = extract_pii(&pre_strip, &mut vault_fields);
    // Page/screen `name` is the page title, not a person's name: it was
    // copied into properties before stripping, so restore it after.
    if matches!(parsed.call_type, CallType::Page | CallType::Screen) {
        if let Some(n) = &parsed.name {
            props_clean.insert("name".to_string(), Value::String(n.clone()));
        }
    }
    let _context_clean = extract_pii(&parsed.context, &mut vault_fields);

    let mut attr_updates: Option<Map<String, Value>> = None;
    if parsed.call_type == CallType::Identify {
        // email/phone in traits become identifiers of the resolved profile.
        for (key, kind) in [("email", IdentKind::Email), ("phone", IdentKind::Phone)] {
            if let Some(Value::String(v)) = parsed.traits.get(key) {
                identifier_inputs.push(IdentifierInput {
                    kind,
                    value: v.clone(),
                });
            }
        }
        attr_updates = Some(traits_clean.clone());
    }

    let resolution = identity::resolve(
        conn,
        keys,
        &identifier_inputs,
        attr_updates.as_ref(),
        &vault_fields,
        parsed.call_type.trigger(),
    )
    .await?;

    let received_at = gdb::now(conn).await?;
    if parsed.call_type.writes_event() {
        let et = event_type_of(parsed).unwrap_or_default();
        let occurred_at = parsed.timestamp.unwrap_or(received_at);
        let payload = serde_json::json!({
            "event_type": et,
            "properties": Value::Object(props_clean.clone()),
        });
        gdb::insert_event(
            conn,
            occurred_at,
            event_id,
            &resolution.user_id,
            &et,
            &Value::Object(props_clean),
            message_id.as_deref(),
            parsed.anonymous_id.as_deref(),
            source,
        )
        .await?;
        gdb::insert_journey_signal(
            conn,
            event_id,
            &resolution.user_id,
            &et,
            occurred_at,
            &payload,
        )
        .await?;
        open_engage_storage::segments::upsert_dirty(&mut *conn, &resolution.user_id, &[], "event")
            .await?;
    } else {
        open_engage_storage::segments::upsert_dirty(
            &mut *conn,
            &resolution.user_id,
            &[],
            "profile",
        )
        .await?;
    }

    Ok((
        RecordOutcome::Accepted {
            user_id: resolution.user_id,
            quarantined_identity: resolution.quarantined,
        },
        event_id,
        message_id,
    ))
}

async fn gdb_lookup_owner(
    conn: &mut PgConnection,
    kind: &str,
    value: &str,
) -> Result<Option<String>> {
    Ok(idb::find_identifier(conn, kind, value)
        .await?
        .map(|r| r.user_id))
}

fn sha256_bytes(data: &[u8]) -> Vec<u8> {
    use sha2::{Digest, Sha256};
    Sha256::digest(data).to_vec()
}

pub(super) async fn set_tx_timeouts(conn: &mut PgConnection) {
    let _ = sqlx::query("SET LOCAL statement_timeout = '5s'")
        .execute(&mut *conn)
        .await;
    let _ = sqlx::query("SET LOCAL lock_timeout = '2s'")
        .execute(&mut *conn)
        .await;
    let _ = sqlx::query("SET LOCAL idle_in_transaction_session_timeout = '30s'")
        .execute(&mut *conn)
        .await;
}

pub(super) async fn savepoint(conn: &mut PgConnection, name: &str) -> Result<()> {
    sqlx::query(&format!("SAVEPOINT {name}"))
        .execute(&mut *conn)
        .await?;
    Ok(())
}

pub(super) async fn rollback_savepoint(conn: &mut PgConnection, name: &str) -> Result<()> {
    sqlx::query(&format!("ROLLBACK TO SAVEPOINT {name}"))
        .execute(&mut *conn)
        .await?;
    sqlx::query(&format!("RELEASE SAVEPOINT {name}"))
        .execute(&mut *conn)
        .await?;
    Ok(())
}

pub(super) async fn release_savepoint(conn: &mut PgConnection, name: &str) -> Result<()> {
    sqlx::query(&format!("RELEASE SAVEPOINT {name}"))
        .execute(&mut *conn)
        .await?;
    Ok(())
}
