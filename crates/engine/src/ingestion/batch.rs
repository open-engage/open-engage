use chrono::Utc;
use serde_json::Value;
use sqlx::postgres::PgConnection;
use sqlx::PgPool;

use crate::identity::IdentityKeys;

use super::records::{
    process_record, release_savepoint, rollback_savepoint, savepoint, set_tx_timeouts,
    RecordOutcome,
};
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

#[derive(Debug, Clone)]
pub struct BatchOutcome {
    pub received: usize,
    pub accepted: usize,
    pub duplicates: usize,
    pub rejected: usize,
    pub errors: Vec<BatchRecordError>,
    pub rate: RateInfo,
}

fn raw_message_id(item: &Value) -> Option<String> {
    item.get("messageId")
        .and_then(Value::as_str)
        .map(str::to_string)
}

pub async fn ingest_batch(
    pool: &PgPool,
    keys: &IdentityKeys,
    items: &[Value],
) -> Result<BatchOutcome> {
    let rate = admit(pool, items.len() as i64, true).await?;
    let retention_days = event_retention_days();
    let received = items.len();
    let mut accepted = 0usize;
    let mut duplicates = 0usize;
    let mut rejected = 0usize;
    let mut errors: Vec<BatchRecordError> = Vec::new();

    let mut tx: Option<sqlx::Transaction<'_, sqlx::Postgres>> = None;
    let mut in_chunk = 0usize;
    let mut sp_counter = 0usize;

    for (index, item) in items.iter().enumerate() {
        let item_message_id = raw_message_id(item);
        // Per-item size limit (canonical serialization).
        let size = serde_json::to_vec(item).map(|b| b.len()).unwrap_or(0);
        if size > SINGLE_MAX_BYTES {
            rejected += 1;
            errors.push(BatchRecordError {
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
                rejected += 1;
                errors.push(BatchRecordError {
                    index,
                    message_id: item_message_id,
                    field: e.field,
                    code: e.code,
                    message: e.message,
                });
                continue;
            }
        };
        if tx.is_none() {
            let mut t = pool.begin().await?;
            set_tx_timeouts(&mut t).await;
            tx = Some(t);
            in_chunk = 0;
        }
        sp_counter += 1;
        let sp_name = format!("sp_{sp_counter}");
        let conn: &mut PgConnection = match tx.as_mut() {
            Some(t) => t,
            None => {
                return Err(IngestError::Internal {
                    message: "ingestion chunk transaction missing".to_string(),
                    retryable: false,
                });
            }
        };
        savepoint(conn, &sp_name).await?;
        let result = process_record(conn, keys, &parsed, "batch").await;
        let (outcome, _event_id, rec_message_id) = match result {
            Ok(v) => v,
            Err(e) => {
                let _ = rollback_savepoint(conn, &sp_name).await;
                if let Some(t) = tx.take() {
                    let _ = t.rollback().await;
                }
                return Err(e);
            }
        };
        match outcome {
            RecordOutcome::Duplicate => {
                rollback_savepoint(conn, &sp_name).await?;
                duplicates += 1;
                errors.push(BatchRecordError {
                    index,
                    message_id: rec_message_id.or(item_message_id),
                    field: "messageId".to_string(),
                    code: "duplicate_event".to_string(),
                    message: "event already accepted within the dedupe window".to_string(),
                });
            }
            RecordOutcome::SchemaViolation { errors: serrs, .. } => {
                release_savepoint(conn, &sp_name).await?;
                rejected += 1;
                for (field, message) in serrs {
                    errors.push(BatchRecordError {
                        index,
                        message_id: rec_message_id.clone().or_else(|| item_message_id.clone()),
                        field,
                        code: "schema_violation".to_string(),
                        message,
                    });
                }
                if errors.iter().filter(|e| e.index == index).count() == 0 {
                    errors.push(BatchRecordError {
                        index,
                        message_id: rec_message_id.or(item_message_id),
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
                accepted += 1;
                if quarantined_identity {
                    errors.push(BatchRecordError {
                        index,
                        message_id: rec_message_id.or(item_message_id),
                        field: String::new(),
                        code: "identity_quarantined".to_string(),
                        message:
                            "identifier conflict quarantined; record accepted under its own profile"
                                .to_string(),
                    });
                }
            }
        }
        in_chunk += 1;
        if in_chunk >= CHUNK_SIZE {
            if let Some(t) = tx.take() {
                t.commit().await?;
            }
            in_chunk = 0;
        }
    }
    if let Some(t) = tx.take() {
        t.commit().await?;
    }
    errors.sort_by_key(|e| e.index);
    Ok(BatchOutcome {
        received,
        accepted,
        duplicates,
        rejected,
        errors,
        rate,
    })
}
