use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use open_engage_storage::ingestion as gdb;

use crate::identity::IdentityKeys;

use super::records::{
    process_record, release_savepoint, rollback_savepoint, savepoint, set_tx_timeouts,
    RecordOutcome,
};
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

#[allow(clippy::result_large_err)]
pub async fn ingest_single(
    pool: &PgPool,
    keys: &IdentityKeys,
    forced: CallType,
    raw: &Value,
) -> Result<SingleAck> {
    // Concurrent identity creation can deadlock on profile/identifier row
    // locks; the dedupe ledger makes a fresh-transaction retry safe.
    let mut attempt: u32 = 0;
    loop {
        attempt += 1;
        match ingest_single_once(pool, keys, forced, raw).await {
            Err(e) if e.is_retryable() && attempt < TX_RETRY_MAX_ATTEMPTS => {
                tokio::time::sleep(std::time::Duration::from_millis(
                    TX_RETRY_BASE_BACKOFF_MS * u64::from(attempt),
                ))
                .await;
            }
            other => return other,
        }
    }
}

async fn ingest_single_once(
    pool: &PgPool,
    keys: &IdentityKeys,
    forced: CallType,
    raw: &Value,
) -> Result<SingleAck> {
    let now = Utc::now();
    let parsed = parse_call_with_retention(raw, Some(forced), now, event_retention_days())
        .map_err(IngestError::Validation)?;
    let rate = admit(pool, 1, false).await?;
    let mut tx = pool.begin().await?;
    set_tx_timeouts(&mut tx).await;
    savepoint(&mut tx, "sp_single").await?;
    let (outcome, event_id, message_id) = match process_record(&mut tx, keys, &parsed, "http").await
    {
        Ok(v) => v,
        Err(e) => {
            let _ = rollback_savepoint(&mut tx, "sp_single").await;
            tx.rollback().await?;
            return Err(e);
        }
    };
    match outcome {
        RecordOutcome::Duplicate => {
            let _ = rollback_savepoint(&mut tx, "sp_single").await;
            tx.rollback().await?;
            Err(IngestError::Duplicate {
                message_id: message_id.unwrap_or_default(),
            })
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
