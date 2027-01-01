use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::PgConnection;
use sqlx::PgPool;
use tracing::Instrument;
use uuid::Uuid;

use open_engage_storage::ingestion::{self as gdb, TrackEventInsert};

use crate::identity::{prepare_external_id, IdentityKeys};

use super::admission::record_committed_events_at;
use super::content::content_fingerprint;
use super::parsing::{contains_classified_key, snake_ok};
use super::records::{
    process_record, release_savepoint, rollback_savepoint, savepoint, set_tx_timeouts,
    RecordOutcome,
};
use super::types::record_encoded_size;
use super::*;

// ---------------------------------------------------------------- batch

#[derive(Debug, Clone)]
pub struct BatchRecordError {
    pub index: usize,
    pub message_id: Option<String>,
    pub field: String,
    pub code: String,
    pub message: String,
}

/// Per-item outcome at its original batch index. `status` is one of
/// "accepted" | "duplicate" | "rejected"; `code` is null for a plain
/// acceptance, "identity_quarantined" for an accepted-with-warning item,
/// and the first error code otherwise. `message_id` is the sender's
/// original messageId, or null when the item carried no string messageId.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchItemResult {
    pub index: usize,
    pub message_id: Option<String>,
    pub status: String,
    pub code: Option<String>,
}

#[derive(Debug, Clone)]
pub struct BatchOutcome {
    pub received: usize,
    pub accepted: usize,
    pub duplicates: usize,
    pub rejected: usize,
    pub errors: Vec<BatchRecordError>,
    /// Exactly one result per received item, at its original index.
    pub results: Vec<BatchItemResult>,
    pub rate: RateInfo,
}

struct ParsedBatchItem {
    index: usize,
    message_id: Option<String>,
    parsed: ParsedCall,
}

struct FastTrackInput {
    event_id: Uuid,
    message_id: Option<String>,
    external_id: String,
    event_type: String,
    occurred_at: Option<DateTime<Utc>>,
    properties: Value,
    content_version: i16,
    content_hash: Vec<u8>,
}

pub(super) fn raw_message_id(item: &Value) -> Option<String> {
    item.get("messageId")
        .and_then(Value::as_str)
        .map(str::to_string)
}

/// Why a record cannot use the set-based Track fast path, if it cannot.
pub fn fast_path_ineligible_reason(parsed: &ParsedCall) -> Option<&'static str> {
    if parsed.call_type != CallType::Track {
        return Some("not_track");
    }
    let Some(user_id) = parsed.user_id.as_deref() else {
        return Some("missing_user_id");
    };
    if user_id.trim().is_empty() {
        return Some("blank_user_id");
    }
    if parsed.anonymous_id.is_some() {
        return Some("anonymous_id");
    }
    let Some(event_type) = parsed.event.as_deref() else {
        return Some("missing_event");
    };
    if !snake_ok(event_type) {
        return Some("invalid_event");
    }
    if contains_classified_key(&parsed.traits)
        || contains_classified_key(&parsed.properties)
        || contains_classified_key(&parsed.context)
    {
        return Some("classified_pii");
    }
    None
}

/// Explicit predicate for the set-based Track fast path. Any record outside
/// this shape is handled by the per-record repository path.
pub fn fast_path_eligible(parsed: &ParsedCall) -> bool {
    fast_path_ineligible_reason(parsed).is_none()
}

fn fast_track_input(parsed: &ParsedCall, keys: &IdentityKeys) -> Option<FastTrackInput> {
    if !fast_path_eligible(parsed) {
        return None;
    }
    let user_id = parsed.user_id.as_deref()?;
    let event_type = parsed.event.as_deref()?;
    let external_id = prepare_external_id(keys, user_id).ok()?;
    let message_id = parsed.message_id.clone();
    let event_id = match &message_id {
        Some(m) => Uuid::parse_str(m).unwrap_or_else(|_| Uuid::now_v7()),
        None => Uuid::now_v7(),
    };
    let (content_version, content_hash) = content_fingerprint(parsed);
    Some(FastTrackInput {
        event_id,
        message_id,
        external_id,
        event_type: event_type.to_string(),
        occurred_at: parsed.timestamp,
        properties: Value::Object(parsed.properties.clone()),
        content_version,
        content_hash,
    })
}

enum FastChunkOutcome {
    Committed(Vec<Uuid>),
    Fallback(&'static str),
}

async fn fast_chunk_body(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    inputs: &[FastTrackInput],
    emit_outbox: bool,
) -> Result<FastChunkOutcome> {
    let event_types: Vec<String> = inputs
        .iter()
        .map(|input| input.event_type.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();

    // Match single/ordinary ingest: reserve dedupe before taking identifier
    // and profile row locks. A duplicate then falls back without waiting on
    // another path's identity locks. Sort with UUID spellings normalized so
    // concurrent batches acquire unique-index entries in one order.
    type DedupeRow = (Option<String>, Uuid, Option<String>, i16, Vec<u8>);
    let mut dedupe: Vec<DedupeRow> = inputs
        .iter()
        .map(|input| {
            let key = input.message_id.as_deref().map(|raw| {
                Uuid::parse_str(raw)
                    .map(|uuid| uuid.to_string())
                    .unwrap_or_else(|_| raw.to_string())
            });
            (
                key,
                input.event_id,
                input.message_id.clone(),
                input.content_version,
                input.content_hash.clone(),
            )
        })
        .collect();
    dedupe.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    let dedupe_mids: Vec<Option<String>> = dedupe
        .iter()
        .map(|(_, _, message_id, _, _)| message_id.clone())
        .collect();
    let dedupe_ids: Vec<Uuid> = dedupe
        .iter()
        .map(|(_, event_id, _, _, _)| *event_id)
        .collect();
    let dedupe_versions: Vec<i16> = dedupe
        .iter()
        .map(|(_, _, _, version, _)| *version)
        .collect();
    let dedupe_hashes: Vec<Vec<u8>> = dedupe
        .iter()
        .map(|(_, _, _, _, hash)| hash.clone())
        .collect();
    let inserted = gdb::insert_dedupe_batch(
        tx,
        &dedupe_ids,
        &dedupe_mids,
        &dedupe_versions,
        &dedupe_hashes,
    )
    .await?;
    if inserted != inputs.len() as u64 {
        return Ok(FastChunkOutcome::Fallback("dedupe_conflict"));
    }

    let external_ids: Vec<String> = inputs
        .iter()
        .map(|input| input.external_id.clone())
        .collect();
    let Some(owners) = gdb::lock_active_external_owners(tx, &external_ids).await? else {
        return Ok(FastChunkOutcome::Fallback("identifier_missing"));
    };
    // Check after any identifier/profile lock wait so a schema or flow
    // enabled while this chunk waited is observed before commit.
    if gdb::fast_track_blocked(tx, &event_types).await? {
        return Ok(FastChunkOutcome::Fallback("schema_or_connector"));
    }
    if inputs
        .iter()
        .any(|input| !owners.contains_key(&input.external_id))
    {
        return Ok(FastChunkOutcome::Fallback("identifier_missing"));
    }
    let values_users: BTreeMap<String, String> = owners
        .iter()
        .map(|(value, user)| (value.clone(), user.clone()))
        .collect();
    let profile_ids: Vec<String> = owners
        .values()
        .cloned()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();

    // STO-008: tombstoned subjects fall back to the per-record path so the
    // affected events can be rejected with `subject_erased` while others commit.
    let mut subject_keys: Vec<String> = profile_ids.clone();
    subject_keys.sort();
    subject_keys.dedup();
    for subject in &subject_keys {
        open_engage_storage::advisory::xact_lock_shared(
            &mut **tx,
            &open_engage_storage::erasure::subject_lock_key(subject),
        )
        .await?;
    }
    if !subject_keys.is_empty() {
        let erased: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM identity.erased_subjects \
             WHERE subject_id = ANY($1::text[]))",
        )
        .bind(&subject_keys)
        .fetch_one(&mut **tx)
        .await?;
        if erased {
            return Ok(FastChunkOutcome::Fallback("subject_erased"));
        }
    }

    let values: Vec<String> = values_users.keys().cloned().collect();
    let value_users: Vec<String> = values_users.values().cloned().collect();
    let refreshed = gdb::refresh_external_identifiers_batch(tx, &values, &value_users).await?;
    if refreshed != values.len() as u64 {
        return Ok(FastChunkOutcome::Fallback("identifier_refresh_mismatch"));
    }
    let touched = gdb::touch_profiles_batch(tx, &profile_ids).await?;
    if touched != profile_ids.len() as u64 {
        return Ok(FastChunkOutcome::Fallback("profile_touch_mismatch"));
    }

    let stamped_at = gdb::now(tx).await?;
    let mut rows = Vec::with_capacity(inputs.len());
    let mut ids = Vec::with_capacity(inputs.len());
    for input in inputs {
        let Some(user_id) = owners.get(&input.external_id).cloned() else {
            return Ok(FastChunkOutcome::Fallback("identifier_missing"));
        };
        ids.push(input.event_id);
        rows.push(TrackEventInsert {
            event_id: input.event_id,
            message_id: input.message_id.clone(),
            user_id,
            event_type: input.event_type.clone(),
            occurred_at: Some(input.occurred_at.unwrap_or(stamped_at)),
            properties: input.properties.clone(),
        });
    }

    let (events, signals) = gdb::insert_track_events_and_signals(tx, &rows).await?;
    if events != rows.len() as u64 || signals != rows.len() as u64 {
        return Ok(FastChunkOutcome::Fallback("event_insert_mismatch"));
    }
    if emit_outbox {
        let outbox: Vec<gdb::EventOutboxIntent<'_>> = rows
            .iter()
            .map(|row| gdb::EventOutboxIntent {
                event_id: row.event_id,
                user_id: &row.user_id,
                event_type: &row.event_type,
                occurred_at: row.occurred_at.unwrap_or(stamped_at),
                source: "batch",
            })
            .collect();
        gdb::insert_event_outbox_batch(tx, &outbox).await?;
    }
    let dirty_users: Vec<&str> = profile_ids.iter().map(String::as_str).collect();
    open_engage_storage::segments::mark_dirty_batch(&mut **tx, &dirty_users, &[], "event")
        .await?;
    record_committed_events_at(tx, stamped_at, rows.len() as i64).await?;
    Ok(FastChunkOutcome::Committed(ids))
}

pub(super) enum FastChunkAttempt {
    Committed(Vec<Uuid>),
    Fallback(&'static str),
}

/// Set-based path returning committed event ids in input order. Any condition
/// the fast path cannot reproduce rolls back speculative writes and reports a
/// fallback reason, so the caller can replay through the full path.
pub(super) async fn try_fast_ingest_chunk_with_results(
    pool: &PgPool,
    keys: &IdentityKeys,
    parsed: &[&ParsedCall],
    emit_outbox: bool,
) -> Result<FastChunkAttempt> {
    if parsed.is_empty() {
        return Ok(FastChunkAttempt::Committed(Vec::new()));
    }
    let mut inputs = Vec::with_capacity(parsed.len());
    for record in parsed {
        let Some(input) = fast_track_input(record, keys) else {
            return Ok(FastChunkAttempt::Fallback("ineligible"));
        };
        inputs.push(input);
    }
    let mut tx = pool.begin().await?;
    set_tx_timeouts(&mut tx).await;
    match fast_chunk_body(&mut tx, &inputs, emit_outbox).await {
        Ok(FastChunkOutcome::Committed(ids)) => {
            let commit_span = tracing::info_span!("ingest.commit", path = "fast", rows = ids.len());
            async { tx.commit().await }
                .instrument(commit_span)
                .await
                .map_err(IngestError::from)?;
            Ok(FastChunkAttempt::Committed(ids))
        }
        Ok(FastChunkOutcome::Fallback(reason)) => {
            tx.rollback().await?;
            Ok(FastChunkAttempt::Fallback(reason))
        }
        Err(error) => {
            let _ = tx.rollback().await;
            Err(error)
        }
    }
}

/// Compatibility wrapper returning the committed count without outbox
/// emission (legacy/default path).
pub(super) async fn try_fast_ingest_chunk(
    pool: &PgPool,
    keys: &IdentityKeys,
    parsed: &[&ParsedCall],
) -> Result<Option<usize>> {
    match try_fast_ingest_chunk_with_results(pool, keys, parsed, false).await? {
        FastChunkAttempt::Committed(ids) => Ok(Some(ids.len())),
        FastChunkAttempt::Fallback(_) => Ok(None),
    }
}

#[derive(Default)]
struct BatchAccumulator {
    accepted: usize,
    duplicates: usize,
    rejected: usize,
    errors: Vec<BatchRecordError>,
    results: Vec<BatchItemResult>,
}

async fn process_original_chunk(
    pool: &PgPool,
    keys: &IdentityKeys,
    chunk: &[ParsedBatchItem],
    receipt_v2: bool,
    acc: &mut BatchAccumulator,
) -> Result<()> {
    let mut tx = pool.begin().await?;
    set_tx_timeouts(&mut tx).await;
    let mut sp_counter = 0usize;
    // Buffered until this chunk commits: no result is exposed for a
    // transaction that did not succeed.
    let mut chunk_acc = BatchAccumulator {
        results: Vec::with_capacity(chunk.len()),
        ..BatchAccumulator::default()
    };
    let mut committed_events: i64 = 0;

    for item in chunk {
        let index = item.index;
        let item_message_id = &item.message_id;
        sp_counter += 1;
        let sp_name = format!("sp_{sp_counter}");
        let conn: &mut PgConnection = &mut tx;
        savepoint(conn, &sp_name).await?;
        let result = process_record(conn, keys, &item.parsed, "batch").await;
        let (outcome, _event_id, rec_message_id) = match result {
            Ok(v) => v,
            Err(IngestError::Validation(error)) => {
                let _ = rollback_savepoint(conn, &sp_name).await;
                chunk_acc.rejected += 1;
                chunk_acc.results.push(BatchItemResult {
                    index,
                    message_id: item_message_id.clone(),
                    status: "rejected".to_string(),
                    code: Some(error.code.clone()),
                });
                chunk_acc.errors.push(BatchRecordError {
                    index,
                    message_id: item_message_id.clone(),
                    field: error.field,
                    code: error.code,
                    message: error.message,
                });
                continue;
            }
            Err(e) => {
                let _ = rollback_savepoint(conn, &sp_name).await;
                let _ = tx.rollback().await;
                return Err(e);
            }
        };
        match outcome {
            RecordOutcome::Invalid(error) => {
                rollback_savepoint(conn, &sp_name).await?;
                chunk_acc.rejected += 1;
                chunk_acc.results.push(BatchItemResult {
                    index,
                    message_id: item_message_id.clone(),
                    status: "rejected".to_string(),
                    code: Some(error.code.clone()),
                });
                chunk_acc.errors.push(BatchRecordError {
                    index,
                    message_id: rec_message_id.or_else(|| item_message_id.clone()),
                    field: error.field,
                    code: error.code,
                    message: error.message,
                });
            }
            RecordOutcome::Duplicate { .. } => {
                rollback_savepoint(conn, &sp_name).await?;
                chunk_acc.duplicates += 1;
                chunk_acc.results.push(BatchItemResult {
                    index,
                    message_id: item_message_id.clone(),
                    status: "duplicate".to_string(),
                    code: Some("duplicate_event".to_string()),
                });
                chunk_acc.errors.push(BatchRecordError {
                    index,
                    message_id: rec_message_id.or_else(|| item_message_id.clone()),
                    field: "messageId".to_string(),
                    code: "duplicate_event".to_string(),
                    message: "event already accepted within the dedupe window".to_string(),
                });
            }
            RecordOutcome::Conflict { .. } if receipt_v2 => {
                rollback_savepoint(conn, &sp_name).await?;
                chunk_acc.rejected += 1;
                chunk_acc.results.push(BatchItemResult {
                    index,
                    message_id: item_message_id.clone(),
                    status: "rejected".to_string(),
                    code: Some("id_conflict".to_string()),
                });
                chunk_acc.errors.push(BatchRecordError {
                    index,
                    message_id: rec_message_id.or_else(|| item_message_id.clone()),
                    field: "messageId".to_string(),
                    code: "id_conflict".to_string(),
                    message: "messageId already accepted with different content".to_string(),
                });
            }
            // v1 clients keep the original duplicate response for changed
            // content on an existing messageId.
            RecordOutcome::Conflict { .. } => {
                rollback_savepoint(conn, &sp_name).await?;
                chunk_acc.duplicates += 1;
                chunk_acc.results.push(BatchItemResult {
                    index,
                    message_id: item_message_id.clone(),
                    status: "duplicate".to_string(),
                    code: Some("duplicate_event".to_string()),
                });
                chunk_acc.errors.push(BatchRecordError {
                    index,
                    message_id: rec_message_id.or_else(|| item_message_id.clone()),
                    field: "messageId".to_string(),
                    code: "duplicate_event".to_string(),
                    message: "event already accepted within the dedupe window".to_string(),
                });
            }
            RecordOutcome::SchemaViolation { errors: serrs, .. } => {
                release_savepoint(conn, &sp_name).await?;
                chunk_acc.rejected += 1;
                chunk_acc.results.push(BatchItemResult {
                    index,
                    message_id: item_message_id.clone(),
                    status: "rejected".to_string(),
                    code: Some("schema_violation".to_string()),
                });
                let before = chunk_acc.errors.len();
                for (field, message) in serrs {
                    chunk_acc.errors.push(BatchRecordError {
                        index,
                        message_id: rec_message_id.clone().or_else(|| item_message_id.clone()),
                        field,
                        code: "schema_violation".to_string(),
                        message,
                    });
                }
                if chunk_acc.errors.len() == before {
                    chunk_acc.errors.push(BatchRecordError {
                        index,
                        message_id: rec_message_id.or_else(|| item_message_id.clone()),
                        field: String::new(),
                        code: "schema_violation".to_string(),
                        message: "strict schema violation".to_string(),
                    });
                }
            }
            RecordOutcome::Accepted {
                quarantined_identity,
                ..
            } => {
                release_savepoint(conn, &sp_name).await?;
                chunk_acc.accepted += 1;
                if item.parsed.call_type.writes_event() {
                    committed_events += 1;
                }
                chunk_acc.results.push(BatchItemResult {
                    index,
                    message_id: item_message_id.clone(),
                    status: "accepted".to_string(),
                    code: quarantined_identity.then(|| "identity_quarantined".to_string()),
                });
                if quarantined_identity {
                    chunk_acc.errors.push(BatchRecordError {
                        index,
                        message_id: rec_message_id.or_else(|| item_message_id.clone()),
                        field: String::new(),
                        code: "identity_quarantined".to_string(),
                        message:
                            "identifier conflict quarantined; record accepted under its own profile"
                                .to_string(),
                    });
                }
            }
        }
    }
    if committed_events > 0 {
        let now = gdb::now(&mut tx).await?;
        record_committed_events_at(&mut tx, now, committed_events).await?;
    }
    tx.commit().await?;
    acc.accepted += chunk_acc.accepted;
    acc.duplicates += chunk_acc.duplicates;
    acc.rejected += chunk_acc.rejected;
    acc.errors.extend(chunk_acc.errors);
    acc.results.extend(chunk_acc.results);
    Ok(())
}

pub async fn ingest_batch(
    pool: &PgPool,
    keys: &IdentityKeys,
    items: &[Value],
) -> Result<BatchOutcome> {
    ingest_batch_versioned(pool, keys, items, false).await
}

/// `receipt_v2` only selects the per-item conflict semantics for negotiated
/// receipts; v1 keeps its original duplicate_event behavior and counts.
pub async fn ingest_batch_versioned(
    pool: &PgPool,
    keys: &IdentityKeys,
    items: &[Value],
    receipt_v2: bool,
) -> Result<BatchOutcome> {
    let total_bytes: usize = items.iter().map(record_encoded_size).sum();
    let rate = admit_cost(pool, items.len() as i64, total_bytes as i64, true).await?;
    let retention_days = event_retention_days();
    let received = items.len();
    let mut acc = BatchAccumulator {
        results: Vec::with_capacity(received),
        ..BatchAccumulator::default()
    };
    let mut parsed_items: Vec<ParsedBatchItem> = Vec::new();

    for (index, item) in items.iter().enumerate() {
        let item_message_id = raw_message_id(item);
        // Per-item size limit (canonical serialization).
        let size = serde_json::to_vec(item).map(|b| b.len()).unwrap_or(0);
        if size > SINGLE_MAX_BYTES {
            acc.rejected += 1;
            acc.results.push(BatchItemResult {
                index,
                message_id: item_message_id.clone(),
                status: "rejected".to_string(),
                code: Some("payload_too_large".to_string()),
            });
            acc.errors.push(BatchRecordError {
                index,
                message_id: item_message_id,
                field: String::new(),
                code: "payload_too_large".to_string(),
                message: format!("item exceeds {SINGLE_MAX_BYTES} bytes"),
            });
            continue;
        }
        let parsed = match parse_call_with_retention(item, None, Utc::now(), retention_days) {
            Ok(p) => p,
            Err(e) => {
                acc.rejected += 1;
                acc.results.push(BatchItemResult {
                    index,
                    message_id: item_message_id.clone(),
                    status: "rejected".to_string(),
                    code: Some(e.code.clone()),
                });
                acc.errors.push(BatchRecordError {
                    index,
                    message_id: item_message_id,
                    field: e.field,
                    code: e.code,
                    message: e.message,
                });
                continue;
            }
        };
        parsed_items.push(ParsedBatchItem {
            index,
            message_id: item_message_id,
            parsed,
        });
    }

    for chunk in parsed_items.chunks(CHUNK_SIZE) {
        let refs: Vec<&ParsedCall> = chunk.iter().map(|item| &item.parsed).collect();
        if let Some(count) = try_fast_ingest_chunk(pool, keys, &refs).await? {
            // The fast path only returns Some when every chunk item was
            // inserted and the chunk committed; anything else is an
            // internal mismatch, never a partial acceptance.
            if count != chunk.len() {
                return Err(crate::ingestion::IngestError::Internal {
                    message: "fast ingest chunk count mismatch".to_string(),
                    retryable: false,
                });
            }
            acc.accepted += count;
            for item in chunk {
                acc.results.push(BatchItemResult {
                    index: item.index,
                    message_id: item.message_id.clone(),
                    status: "accepted".to_string(),
                    code: None,
                });
            }
            continue;
        }
        process_original_chunk(pool, keys, chunk, receipt_v2, &mut acc).await?;
    }

    acc.errors.sort_by_key(|e| e.index);
    acc.results.sort_by_key(|r| r.index);
    Ok(BatchOutcome {
        received,
        accepted: acc.accepted,
        duplicates: acc.duplicates,
        rejected: acc.rejected,
        errors: acc.errors,
        results: acc.results,
        rate,
    })
}
