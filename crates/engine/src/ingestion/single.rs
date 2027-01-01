use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use open_engage_storage::ingestion as gdb;

use crate::identity::IdentityKeys;

use super::admission::record_committed_events_at;
use super::records::{
    process_record, release_savepoint, rollback_savepoint, savepoint, set_tx_timeouts,
    RecordOutcome,
};
use super::types::record_encoded_size;
use super::*;

// ---------------------------------------------------------------- single

#[derive(Debug, Clone)]
pub struct SingleAck {
    pub status: u16,
    pub accepted: bool,
    pub quarantined: bool,
    pub event_id: Uuid,
    pub message_id: Option<String>,
    pub user_id: String,
    pub received_at: DateTime<Utc>,
    pub errors: Vec<(String, String)>,
    pub rate: RateInfo,
}

pub(super) async fn backoff(attempt: u32) {
    tokio::time::sleep(std::time::Duration::from_millis(
        TX_RETRY_BASE_BACKOFF_MS * u64::from(attempt),
    ))
    .await;
}

#[allow(clippy::result_large_err)]
pub async fn ingest_single(
    pool: &PgPool,
    keys: &IdentityKeys,
    forced: CallType,
    raw: &Value,
) -> Result<SingleAck> {
    let now = Utc::now();
    let parsed = parse_call_with_retention(raw, Some(forced), now, event_retention_days())
        .map_err(IngestError::Validation)?;

    // A failed admission transaction commits no charge, so retrying it is
    // safe. Once it succeeds the request is charged exactly once.
    let cost_bytes = record_encoded_size(raw) as i64;
    let mut attempt: u32 = 0;
    let rate = loop {
        attempt += 1;
        match admit_cost(pool, 1, cost_bytes, false).await {
            Err(e) if e.is_retryable() && attempt < TX_RETRY_MAX_ATTEMPTS => {
                backoff(attempt).await;
            }
            other => break other?,
        }
    };

    // Concurrent identity creation can deadlock on profile/identifier row
    // locks; the dedupe ledger makes a fresh-transaction retry safe without
    // charging quota again.
    let mut attempt: u32 = 0;
    loop {
        attempt += 1;
        match ingest_single_record(pool, keys, &parsed, rate.clone()).await {
            Err(e) if e.is_retryable() && attempt < TX_RETRY_MAX_ATTEMPTS => {
                backoff(attempt).await;
            }
            other => return other,
        }
    }
}

async fn ingest_single_record(
    pool: &PgPool,
    keys: &IdentityKeys,
    parsed: &ParsedCall,
    rate: RateInfo,
) -> Result<SingleAck> {
    let mut tx = pool.begin().await?;
    set_tx_timeouts(&mut tx).await;
    savepoint(&mut tx, "sp_single").await?;
    let (outcome, event_id, message_id) = match process_record(&mut tx, keys, parsed, "http").await
    {
        Ok(v) => v,
        Err(e) => {
            let _ = rollback_savepoint(&mut tx, "sp_single").await;
            tx.rollback().await?;
            return Err(e);
        }
    };
    match outcome {
        // Single ingest remains v1: changed content on an existing ID keeps
        // the original duplicate_event response instead of negotiating v2.
        RecordOutcome::Duplicate { .. } | RecordOutcome::Conflict { .. } => {
            let _ = rollback_savepoint(&mut tx, "sp_single").await;
            tx.rollback().await?;
            Err(IngestError::Duplicate {
                message_id: message_id.unwrap_or_default(),
            })
        }
        RecordOutcome::Invalid(error) => {
            let _ = rollback_savepoint(&mut tx, "sp_single").await;
            tx.rollback().await?;
            Err(IngestError::Validation(error))
        }
        RecordOutcome::SchemaViolation { user_id, errors } => {
            release_savepoint(&mut tx, "sp_single").await?;
            let received_at = gdb::now(&mut tx).await?;
            tx.commit().await?;
            Ok(SingleAck {
                status: 202,
                accepted: false,
                quarantined: true,
                event_id,
                message_id,
                user_id,
                received_at,
                errors,
                rate,
            })
        }
        RecordOutcome::Accepted {
            user_id,
            quarantined_identity,
        } => {
            release_savepoint(&mut tx, "sp_single").await?;
            let received_at = gdb::now(&mut tx).await?;
            if parsed.call_type.writes_event() {
                record_committed_events_at(&mut tx, received_at, 1).await?;
            }
            tx.commit().await?;
            Ok(SingleAck {
                status: 200,
                accepted: true,
                quarantined: quarantined_identity,
                event_id,
                message_id,
                user_id,
                received_at,
                errors: Vec::new(),
                rate,
            })
        }
    }
}

#[cfg(test)]
#[path = "single_retry_tests.rs"]
mod single_retry_tests;
