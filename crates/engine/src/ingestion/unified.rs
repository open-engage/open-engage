//! ING-001 unified ingestion engine: bounded chunk planning, transactional
//! chunk commits through `EventLogRepo`, explicit fast-path predicate with
//! fallback, and per-record receipt v2 results. Routing defaults to unified;
//! `OPENENGAGE_INGEST_LEGACY_ENDPOINTS` rolls an endpoint back to the retained
//! legacy path until LEG-002 removes it.

use std::collections::{BTreeSet, HashSet};
use std::time::Instant;

use chrono::{DateTime, Utc};
use open_engage_storage::event_log::{AppendLimits, PgEventLogRepo};
use open_engage_storage::ingestion as gdb;
use open_engage_storage::BoxFuture;
use serde_json::Value;
use sqlx::postgres::PgConnection;
use sqlx::PgPool;
use tracing::Instrument;
use uuid::Uuid;

use crate::identity::IdentityKeys;

use super::admission::record_committed_events_at;
use super::batch::{
    fast_path_ineligible_reason, raw_message_id, try_fast_ingest_chunk_with_results,
    BatchItemResult, BatchOutcome, BatchRecordError, FastChunkAttempt,
};
use super::parsing::{event_retention_days, validate_parsed_record};
use super::records::{
    process_record_via_repo, release_savepoint, rollback_savepoint, savepoint, set_tx_timeouts,
    stored_properties_for, RecordOutcome,
};
use super::types::record_encoded_size;
use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProtocolVersion {
    V1,
    V2,
}

#[derive(Debug, Clone)]
pub struct IngestBatch {
    pub records: Vec<Value>,
    pub protocol: ProtocolVersion,
}

impl IngestBatch {
    pub fn new(records: Vec<Value>, protocol: ProtocolVersion) -> Self {
        Self { records, protocol }
    }
}

#[derive(Debug, Clone)]
pub struct RequestCtx {
    pub now: DateTime<Utc>,
    pub retention_days: i64,
}

impl RequestCtx {
    pub fn new() -> Self {
        Self {
            now: Utc::now(),
            retention_days: event_retention_days(),
        }
    }
}

impl Default for RequestCtx {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordStatus {
    Accepted,
    Duplicate,
    Rejected,
}

impl RecordStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            RecordStatus::Accepted => "accepted",
            RecordStatus::Duplicate => "duplicate",
            RecordStatus::Rejected => "rejected",
        }
    }
}

#[derive(Debug, Clone)]
pub struct RecordErrorDetail {
    pub field: String,
    pub code: String,
    pub message: String,
}

#[derive(Debug, Clone)]
pub struct RecordResult {
    pub index: usize,
    pub message_id: Option<String>,
    pub status: RecordStatus,
    pub code: Option<String>,
    pub event_id: Option<Uuid>,
    pub errors: Vec<RecordErrorDetail>,
}

#[derive(Debug, Clone)]
pub struct ChunkTelemetry {
    pub fast_path: bool,
    pub fallback_reason: Option<&'static str>,
    pub commit_seconds: f64,
    pub outbox_rows: u32,
}

#[derive(Debug, Clone, Default)]
pub struct IngestTelemetry {
    pub chunks: Vec<ChunkTelemetry>,
}

#[derive(Debug, Clone)]
pub struct ReceiptV2 {
    pub results: Vec<RecordResult>,
    pub committed: u32,
    pub duplicates: u32,
    pub rejected: u32,
    pub rate: RateInfo,
    pub telemetry: IngestTelemetry,
}

impl ReceiptV2 {
    /// Convert to the frozen batch wire outcome without exposing event ids.
    pub fn into_batch_outcome(self) -> BatchOutcome {
        let ReceiptV2 {
            results: raw_results,
            committed,
            duplicates,
            rejected,
            rate,
            telemetry: _,
        } = self;
        let received = raw_results.len();
        let mut errors = Vec::new();
        let mut results = Vec::with_capacity(received);
        for result in raw_results {
            for detail in &result.errors {
                errors.push(BatchRecordError {
                    index: result.index,
                    message_id: result.message_id.clone(),
                    field: detail.field.clone(),
                    code: detail.code.clone(),
                    message: detail.message.clone(),
                });
            }
            results.push(BatchItemResult {
                index: result.index,
                message_id: result.message_id,
                status: result.status.as_str().to_string(),
                code: result.code,
            });
        }
        BatchOutcome {
            received,
            accepted: committed as usize,
            duplicates: duplicates as usize,
            rejected: rejected as usize,
            errors,
            results,
            rate,
        }
    }
}

/// Bounded chunk plan over the caller's original record indexes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkPlan {
    pub chunks: Vec<Vec<usize>>,
    pub max_records: usize,
    pub max_bytes: usize,
}

impl ChunkPlan {
    pub fn plan(records: &[Value], limits: AppendLimits) -> Self {
        let sizes: Vec<usize> = records.iter().map(record_encoded_size).collect();
        Self::plan_with_sizes(&sizes, limits)
    }

    pub fn plan_with_sizes(sizes: &[usize], limits: AppendLimits) -> Self {
        let max_records = limits.max_rows();
        let max_bytes = limits.max_bytes();
        let mut chunks: Vec<Vec<usize>> = Vec::new();
        let mut current: Vec<usize> = Vec::new();
        let mut current_bytes = 0usize;
        for (index, size) in sizes.iter().enumerate() {
            let bytes = size.saturating_add(128);
            if !current.is_empty()
                && (current.len() >= max_records || current_bytes.saturating_add(bytes) > max_bytes)
            {
                chunks.push(std::mem::take(&mut current));
                current_bytes = 0;
            }
            current.push(index);
            current_bytes = current_bytes.saturating_add(bytes);
        }
        if !current.is_empty() {
            chunks.push(current);
        }
        Self {
            chunks,
            max_records,
            max_bytes,
        }
    }
}

/// Unified ingestion entry point. Object-safe so handlers can switch paths
/// behind a flag without leaking implementation types.
pub trait Ingestor: Send + Sync {
    fn ingest<'a>(
        &'a self,
        ctx: &'a RequestCtx,
        batch: IngestBatch,
    ) -> BoxFuture<'a, Result<ReceiptV2>>;
}

pub struct PgIngestor {
    pool: PgPool,
    keys: IdentityKeys,
    repo: PgEventLogRepo,
    limits: AppendLimits,
}

impl PgIngestor {
    pub fn new(pool: PgPool, keys: IdentityKeys) -> Self {
        Self::with_limits(pool, keys, AppendLimits::default())
    }

    pub fn with_limits(pool: PgPool, keys: IdentityKeys, limits: AppendLimits) -> Self {
        Self {
            pool,
            keys,
            repo: PgEventLogRepo::new(),
            limits,
        }
    }

    async fn ingest_batch_inner(&self, ctx: &RequestCtx, batch: IngestBatch) -> Result<ReceiptV2> {
        let request_started = Instant::now();
        let sizes: Vec<usize> = batch.records.iter().map(record_encoded_size).collect();
        let total_bytes: usize = sizes.iter().sum();
        validate_batch_request_caps(batch.records.len(), total_bytes)?;
        let rate = admit_cost(
            &self.pool,
            batch.records.len() as i64,
            total_bytes as i64,
            true,
        )
        .await?;
        let received = batch.records.len();
        let mut results: Vec<Option<RecordResult>> = (0..received).map(|_| None).collect();
        let mut prepared: Vec<ReadyRecord> = Vec::new();

        for (index, item) in batch.records.iter().enumerate() {
            let item_message_id = raw_message_id(item);
            if sizes[index] > SINGLE_MAX_BYTES {
                results[index] = Some(rejected_payload_too_large(
                    index,
                    item_message_id,
                    String::new(),
                    format!("item exceeds {SINGLE_MAX_BYTES} bytes"),
                ));
                continue;
            }
            let parsed = match parse_call_with_retention(item, None, ctx.now, ctx.retention_days) {
                Ok(parsed) => parsed,
                Err(error) => {
                    results[index] = Some(rejected_record_error(index, item_message_id, error));
                    continue;
                }
            };
            if let Err(error) = validate_parsed_record(&parsed, "batch", ctx) {
                results[index] = Some(rejected_record_error(index, item_message_id, error));
                continue;
            }
            prepared.push(ReadyRecord {
                index,
                message_id: item_message_id,
                parsed,
            });
        }

        // Exact jsonb column size check before chunking so an oversized event
        // property payload rejects only its own record.
        let event_indices: Vec<(usize, Value)> = prepared
            .iter()
            .enumerate()
            .filter_map(|(position, record)| {
                if record.parsed.call_type.writes_event() {
                    Some((
                        position,
                        Value::Object(stored_properties_for(&record.parsed)),
                    ))
                } else {
                    None
                }
            })
            .collect();
        if !event_indices.is_empty() {
            let values: Vec<Value> = event_indices
                .iter()
                .map(|(_, properties)| properties.clone())
                .collect();
            let mut conn = self.pool.acquire().await?;
            let sizes = gdb::jsonb_column_size_batch(&mut conn, &values).await?;
            if sizes.len() != values.len() {
                return Err(IngestError::Internal {
                    message: "property size result count mismatch".to_string(),
                    retryable: false,
                });
            }
            let mut oversized: HashSet<usize> = HashSet::new();
            for ((position, _), size) in event_indices.iter().zip(sizes) {
                if size > SINGLE_MAX_BYTES as i32 {
                    let record = &prepared[*position];
                    results[record.index] = Some(rejected_payload_too_large(
                        record.index,
                        record.message_id.clone(),
                        "properties".to_string(),
                        format!("properties exceed {SINGLE_MAX_BYTES} bytes"),
                    ));
                    oversized.insert(*position);
                }
            }
            if !oversized.is_empty() {
                prepared = prepared
                    .into_iter()
                    .enumerate()
                    .filter(|(position, _)| !oversized.contains(position))
                    .map(|(_, record)| record)
                    .collect();
            }
        }

        let plan = ChunkPlan::plan_with_sizes(&sizes, self.limits);
        let mut telemetry = IngestTelemetry::default();
        let mut completed_chunks = 0usize;
        let mut chunk_failure: Option<IngestError> = None;
        for (chunk_index, chunk) in plan.chunks.iter().enumerate() {
            let chunk_indices: BTreeSet<usize> = chunk.iter().copied().collect();
            let chunk_items: Vec<&ReadyRecord> = prepared
                .iter()
                .filter(|record| chunk_indices.contains(&record.index))
                .collect();
            if chunk_items.is_empty() {
                continue;
            }
            let fast_gate = match chunk_items.len() == chunk.len() {
                true => chunk_items
                    .iter()
                    .find_map(|record| fast_path_ineligible_reason(&record.parsed)),
                false => Some("partial_chunk"),
            };
            let chunk_span = tracing::info_span!(
                "ingest.chunk",
                chunk_index = chunk_index,
                records = chunk_items.len(),
                fast_candidate = fast_gate.is_none(),
            );
            let outcome = self
                .execute_chunk(ctx, batch.protocol, &chunk_items, fast_gate)
                .instrument(chunk_span)
                .await;
            match outcome {
                Ok((processed, chunk_telemetry)) => {
                    telemetry.chunks.push(chunk_telemetry);
                    for result in processed {
                        let index = result.index;
                        results[index] = Some(result);
                    }
                    completed_chunks += 1;
                }
                Err(error) => {
                    if completed_chunks == 0 {
                        return Err(error);
                    }
                    tracing::warn!(
                        chunk_index = chunk_index,
                        code = error.code(),
                        "ingest chunk failed after committed prefix"
                    );
                    chunk_failure = Some(error);
                    break;
                }
            }
        }

        if let Some(error) = chunk_failure {
            let code = error.code().to_string();
            for (index, slot) in results.iter_mut().enumerate() {
                if slot.is_none() {
                    let detail = RecordErrorDetail {
                        field: String::new(),
                        code: code.clone(),
                        message: format!("record was not committed ({code})"),
                    };
                    *slot = Some(RecordResult {
                        index,
                        message_id: raw_message_id(&batch.records[index]),
                        status: RecordStatus::Rejected,
                        code: Some(code.clone()),
                        event_id: None,
                        errors: vec![detail],
                    });
                }
            }
        }

        let mut final_results = Vec::with_capacity(received);
        for slot in results {
            let Some(result) = slot else {
                return Err(IngestError::Internal {
                    message: "ingest result missing".to_string(),
                    retryable: false,
                });
            };
            final_results.push(result);
        }
        let committed = final_results
            .iter()
            .filter(|result| result.status == RecordStatus::Accepted)
            .count() as u32;
        let duplicates = final_results
            .iter()
            .filter(|result| result.status == RecordStatus::Duplicate)
            .count() as u32;
        let rejected = final_results
            .iter()
            .filter(|result| result.status == RecordStatus::Rejected)
            .count() as u32;
        let fast_chunks = telemetry
            .chunks
            .iter()
            .filter(|chunk| chunk.fast_path)
            .count();
        let outbox_rows: u64 = telemetry
            .chunks
            .iter()
            .map(|chunk| u64::from(chunk.outbox_rows))
            .sum();
        tracing::info!(
            records = received,
            chunks = telemetry.chunks.len(),
            fast_chunks = fast_chunks,
            committed = committed,
            duplicates = duplicates,
            rejected = rejected,
            outbox_rows = outbox_rows,
            latency_ms = request_started.elapsed().as_secs_f64() * 1000.0,
            "ingest request completed"
        );
        Ok(ReceiptV2 {
            results: final_results,
            committed,
            duplicates,
            rejected,
            rate,
            telemetry,
        })
    }

    async fn execute_chunk(
        &self,
        ctx: &RequestCtx,
        protocol: ProtocolVersion,
        chunk_items: &[&ReadyRecord],
        fast_gate: Option<&'static str>,
    ) -> Result<(Vec<RecordResult>, ChunkTelemetry)> {
        let mut fallback_reason = fast_gate;
        if fallback_reason.is_none() {
            let parsed_refs: Vec<&ParsedCall> =
                chunk_items.iter().map(|record| &record.parsed).collect();
            let started = Instant::now();
            // Concurrent identity creation can deadlock on profile and
            // identifier row locks; a fresh transaction is safe because
            // dedupe makes replay idempotent and quota is already charged.
            let mut attempt: u32 = 0;
            let fast = loop {
                attempt += 1;
                match try_fast_ingest_chunk_with_results(&self.pool, &self.keys, &parsed_refs, true)
                    .await
                {
                    Err(e) if e.is_retryable() && attempt < TX_RETRY_MAX_ATTEMPTS => {
                        super::single::backoff(attempt).await;
                    }
                    other => break other?,
                }
            };
            match fast {
                FastChunkAttempt::Committed(ids) => {
                    let commit_seconds = started.elapsed().as_secs_f64();
                    if ids.len() != chunk_items.len() {
                        return Err(IngestError::Internal {
                            message: "fast ingest chunk count mismatch".to_string(),
                            retryable: false,
                        });
                    }
                    let outbox_rows = ids.len() as u32;
                    let results = chunk_items
                        .iter()
                        .zip(ids)
                        .map(|(record, event_id)| RecordResult {
                            index: record.index,
                            message_id: record.message_id.clone(),
                            status: RecordStatus::Accepted,
                            code: None,
                            event_id: Some(event_id),
                            errors: Vec::new(),
                        })
                        .collect();
                    let chunk_telemetry = ChunkTelemetry {
                        fast_path: true,
                        fallback_reason: None,
                        commit_seconds,
                        outbox_rows,
                    };
                    tracing::debug!(
                        fast_path = true,
                        fallback_reason = "none",
                        commit_seconds = commit_seconds,
                        outbox_rows = outbox_rows,
                        "ingest chunk committed"
                    );
                    return Ok((results, chunk_telemetry));
                }
                FastChunkAttempt::Fallback(reason) => {
                    fallback_reason = Some(reason);
                }
            }
        }
        let started = Instant::now();
        let mut attempt: u32 = 0;
        let processed = loop {
            attempt += 1;
            match self.run_ordinary_chunk(ctx, protocol, chunk_items).await {
                Err(e) if e.is_retryable() && attempt < TX_RETRY_MAX_ATTEMPTS => {
                    super::single::backoff(attempt).await;
                }
                other => break other?,
            }
        };
        let commit_seconds = started.elapsed().as_secs_f64();
        let outbox_rows = processed
            .iter()
            .zip(chunk_items.iter())
            .filter(|(result, item)| {
                result.status == RecordStatus::Accepted && item.parsed.call_type.writes_event()
            })
            .count() as u32;
        let chunk_telemetry = ChunkTelemetry {
            fast_path: false,
            fallback_reason,
            commit_seconds,
            outbox_rows,
        };
        tracing::debug!(
            fast_path = false,
            fallback_reason = fallback_reason.unwrap_or("none"),
            commit_seconds = commit_seconds,
            outbox_rows = outbox_rows,
            "ingest chunk committed"
        );
        Ok((processed, chunk_telemetry))
    }

    async fn run_ordinary_chunk(
        &self,
        ctx: &RequestCtx,
        protocol: ProtocolVersion,
        chunk: &[&ReadyRecord],
    ) -> Result<Vec<RecordResult>> {
        let mut tx = self.pool.begin().await?;
        set_tx_timeouts(&mut tx).await;
        let buffered = match self
            .ordinary_chunk_body(&mut tx, ctx, protocol, chunk)
            .await
        {
            Ok(buffered) => buffered,
            Err(error) => {
                let _ = tx.rollback().await;
                return Err(error);
            }
        };
        let commit_span =
            tracing::info_span!("ingest.commit", path = "ordinary", rows = chunk.len());
        async { tx.commit().await }
            .instrument(commit_span)
            .await
            .map_err(IngestError::from)?;
        Ok(buffered)
    }

    async fn ordinary_chunk_body(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        ctx: &RequestCtx,
        protocol: ProtocolVersion,
        chunk: &[&ReadyRecord],
    ) -> Result<Vec<RecordResult>> {
        let mut chunk_results = Vec::with_capacity(chunk.len());
        let mut committed_events: i64 = 0;
        let mut sp_counter = 0usize;
        for item in chunk {
            let item = *item;
            sp_counter += 1;
            let sp_name = format!("sp_{sp_counter}");
            let conn: &mut PgConnection = tx;
            savepoint(conn, &sp_name).await?;
            let result =
                process_record_via_repo(conn, &self.keys, &item.parsed, "batch", &self.repo, ctx)
                    .await;
            let (outcome, event_id, _rec_message_id) = match result {
                Ok(value) => value,
                Err(IngestError::Validation(error)) => {
                    let _ = rollback_savepoint(conn, &sp_name).await;
                    chunk_results.push(rejected_record_error(
                        item.index,
                        item.message_id.clone(),
                        error,
                    ));
                    continue;
                }
                Err(error) => {
                    let _ = rollback_savepoint(conn, &sp_name).await;
                    return Err(error);
                }
            };
            let rollback = matches!(
                outcome,
                RecordOutcome::Duplicate { .. }
                    | RecordOutcome::Conflict { .. }
                    | RecordOutcome::Invalid(_)
            );
            if rollback {
                rollback_savepoint(conn, &sp_name).await?;
            } else {
                release_savepoint(conn, &sp_name).await?;
            }
            if matches!(&outcome, RecordOutcome::Accepted { .. })
                && item.parsed.call_type.writes_event()
            {
                committed_events += 1;
            }
            chunk_results.push(outcome_result(item, protocol, outcome, event_id));
        }
        if committed_events > 0 {
            let now = gdb::now(tx).await?;
            record_committed_events_at(tx, now, committed_events).await?;
        }
        Ok(chunk_results)
    }
}

impl Ingestor for PgIngestor {
    fn ingest<'a>(
        &'a self,
        ctx: &'a RequestCtx,
        batch: IngestBatch,
    ) -> BoxFuture<'a, Result<ReceiptV2>> {
        Box::pin(async move {
            let span = tracing::info_span!("ingest.request", records = batch.records.len());
            async { self.ingest_batch_inner(ctx, batch).await }
                .instrument(span)
                .await
        })
    }
}

struct ReadyRecord {
    index: usize,
    message_id: Option<String>,
    parsed: ParsedCall,
}

fn rejected_record_error(
    index: usize,
    message_id: Option<String>,
    error: RecordError,
) -> RecordResult {
    RecordResult {
        index,
        message_id,
        status: RecordStatus::Rejected,
        code: Some(error.code.clone()),
        event_id: None,
        errors: vec![RecordErrorDetail {
            field: error.field,
            code: error.code,
            message: error.message,
        }],
    }
}

fn rejected_payload_too_large(
    index: usize,
    message_id: Option<String>,
    field: String,
    message: String,
) -> RecordResult {
    RecordResult {
        index,
        message_id,
        status: RecordStatus::Rejected,
        code: Some("payload_too_large".to_string()),
        event_id: None,
        errors: vec![RecordErrorDetail {
            field,
            code: "payload_too_large".to_string(),
            message,
        }],
    }
}

fn outcome_result(
    item: &ReadyRecord,
    protocol: ProtocolVersion,
    outcome: RecordOutcome,
    event_id: Uuid,
) -> RecordResult {
    let duplicate_error = || RecordErrorDetail {
        field: "messageId".to_string(),
        code: "duplicate_event".to_string(),
        message: "event already accepted within the dedupe window".to_string(),
    };
    match outcome {
        RecordOutcome::Accepted {
            quarantined_identity,
            ..
        } => RecordResult {
            index: item.index,
            message_id: item.message_id.clone(),
            status: RecordStatus::Accepted,
            code: quarantined_identity.then(|| "identity_quarantined".to_string()),
            event_id: Some(event_id),
            errors: if quarantined_identity {
                vec![RecordErrorDetail {
                    field: String::new(),
                    code: "identity_quarantined".to_string(),
                    message:
                        "identifier conflict quarantined; record accepted under its own profile"
                            .to_string(),
                }]
            } else {
                Vec::new()
            },
        },
        RecordOutcome::Duplicate { event_id: winner } => RecordResult {
            index: item.index,
            message_id: item.message_id.clone(),
            status: RecordStatus::Duplicate,
            code: Some("duplicate_event".to_string()),
            event_id: Some(winner),
            errors: vec![duplicate_error()],
        },
        RecordOutcome::Conflict { event_id: winner } if protocol == ProtocolVersion::V2 => {
            RecordResult {
                index: item.index,
                message_id: item.message_id.clone(),
                status: RecordStatus::Rejected,
                code: Some("id_conflict".to_string()),
                event_id: Some(winner),
                errors: vec![RecordErrorDetail {
                    field: "messageId".to_string(),
                    code: "id_conflict".to_string(),
                    message: "messageId already accepted with different content".to_string(),
                }],
            }
        }
        RecordOutcome::Conflict { event_id: winner } => RecordResult {
            index: item.index,
            message_id: item.message_id.clone(),
            status: RecordStatus::Duplicate,
            code: Some("duplicate_event".to_string()),
            event_id: Some(winner),
            errors: vec![duplicate_error()],
        },
        RecordOutcome::SchemaViolation { errors, .. } => {
            let mut details: Vec<RecordErrorDetail> = errors
                .into_iter()
                .map(|(field, message)| RecordErrorDetail {
                    field,
                    code: "schema_violation".to_string(),
                    message,
                })
                .collect();
            if details.is_empty() {
                details.push(RecordErrorDetail {
                    field: String::new(),
                    code: "schema_violation".to_string(),
                    message: "strict schema violation".to_string(),
                });
            }
            RecordResult {
                index: item.index,
                message_id: item.message_id.clone(),
                status: RecordStatus::Rejected,
                code: Some("schema_violation".to_string()),
                event_id: None,
                errors: details,
            }
        }
        RecordOutcome::Invalid(error) => RecordResult {
            index: item.index,
            message_id: item.message_id.clone(),
            status: RecordStatus::Rejected,
            code: Some(error.code.clone()),
            event_id: None,
            errors: vec![RecordErrorDetail {
                field: error.field,
                code: error.code,
                message: error.message,
            }],
        },
    }
}

// ---------------------------------------------------------------- routing flag

/// Parse the comma-separated endpoint allowlist for the unified engine.
pub fn parse_endpoint_flags(raw: &str) -> BTreeSet<String> {
    raw.split(',')
        .map(|endpoint| endpoint.trim().to_ascii_lowercase())
        .filter(|endpoint| !endpoint.is_empty())
        .collect()
}

pub fn endpoint_enabled_in(raw: &str, endpoint: &str) -> bool {
    let endpoint = endpoint.trim().to_ascii_lowercase();
    !endpoint.is_empty() && parse_endpoint_flags(raw).contains(&endpoint)
}

/// True unless `OPENENGAGE_INGEST_LEGACY_ENDPOINTS` lists `endpoint`.
/// Unified is the default; the flag is the rollback to the legacy path.
pub fn unified_endpoint_enabled(endpoint: &str) -> bool {
    let endpoint = endpoint.trim().to_ascii_lowercase();
    if endpoint.is_empty() {
        return false;
    }
    let raw = std::env::var("OPENENGAGE_INGEST_LEGACY_ENDPOINTS").unwrap_or_default();
    !endpoint_enabled_in(&raw, &endpoint)
}
