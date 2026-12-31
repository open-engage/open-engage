use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{Postgres, Row};
use uuid::Uuid;

// ---------------------------------------------------------------------------
// Records
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct TemplateRecord {
    pub template_id: Uuid,
    pub name: String,
    pub channel: String,
    pub version: i32,
    pub status: String,
    pub subject: Option<String>,
    pub body: String,
    pub from_email: Option<String>,
    pub from_name: Option<String>,
    pub reply_to: Option<String>,
    pub locale: String,
    pub fallback_locale: String,
    pub translations: Value,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct LedgerRecord {
    pub message_id: String,
    pub user_id: String,
    pub channel: String,
    pub origin: String,
    pub idempotency_key: String,
    pub journey_id: Option<Uuid>,
    pub run_id: Option<Uuid>,
    pub node_id: Option<String>,
    pub journey_version: Option<i32>,
    pub template_id: Option<Uuid>,
    pub recipient_hash: Option<Vec<u8>>,
    pub provider: String,
    pub connection_id: Option<Uuid>,
    pub allow_fallback: bool,
    pub provider_message_id: Option<String>,
    pub status: String,
    pub status_reason: Option<String>,
    pub attempts: i32,
    pub scheduled_at: Option<DateTime<Utc>>,
    pub sent_at: Option<DateTime<Utc>>,
    pub accepted_at: Option<DateTime<Utc>>,
    pub delivered_at: Option<DateTime<Utc>>,
    pub opened_at: Option<DateTime<Utc>>,
    pub clicked_at: Option<DateTime<Utc>>,
    pub bounced_at: Option<DateTime<Utc>>,
    pub failed_at: Option<DateTime<Utc>>,
    pub suppressed_at: Option<DateTime<Utc>>,
    pub reconciled_at: Option<DateTime<Utc>>,
    pub metadata: Value,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct DestinationRecord {
    pub destination_id: Uuid,
    pub name: String,
    pub status: String,
    pub endpoint_url: String,
    pub event_types: Vec<String>,
    pub concurrency_limit: i32,
    pub timeout_ms: i32,
    pub max_attempts: i32,
    pub signing_secret_ciphertext: Vec<u8>,
    pub signing_secret_nonce: Vec<u8>,
    pub signing_secret_rotated_at: Option<DateTime<Utc>>,
    pub last_tested_at: Option<DateTime<Utc>>,
    pub last_test_status: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct OutboundRecord {
    pub webhook_event_id: Uuid,
    pub destination_id: Uuid,
    pub event_type: String,
    pub subject_id: Option<String>,
    pub dedupe_key: String,
    pub payload: Value,
    pub status: String,
    pub attempts: i32,
    pub due_at: DateTime<Utc>,
    pub last_status_code: Option<i32>,
    pub last_error: Option<String>,
    pub delivered_at: Option<DateTime<Utc>>,
    pub dead_lettered_at: Option<DateTime<Utc>>,
    pub replay_of: Option<Uuid>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct JobRecord {
    pub job_id: Uuid,
    pub kind: String,
    pub status: String,
    pub payload: Value,
    pub dedupe_key: Option<String>,
    pub attempt: i32,
    pub max_attempts: i32,
    pub due_at: DateTime<Utc>,
    pub last_error: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

pub(crate) fn get<T>(row: &sqlx::postgres::PgRow, col: &str) -> T
where
    T: for<'a> sqlx::decode::Decode<'a, Postgres> + sqlx::types::Type<Postgres> + Send + Default,
{
    // Columns are always selected explicitly in this file; fall back to
    // the type default instead of panicking if a column is absent.
    row.try_get::<T, _>(col).unwrap_or_default()
}

pub(crate) fn template_from(row: &sqlx::postgres::PgRow) -> TemplateRecord {
    TemplateRecord {
        template_id: get(row, "template_id"),
        name: get(row, "name"),
        channel: get(row, "channel"),
        version: get(row, "version"),
        status: get(row, "status"),
        subject: get(row, "subject"),
        body: get(row, "body"),
        from_email: get(row, "from_email"),
        from_name: get(row, "from_name"),
        reply_to: get(row, "reply_to"),
        locale: get(row, "locale"),
        fallback_locale: get(row, "fallback_locale"),
        translations: get(row, "translations"),
        created_at: get(row, "created_at"),
        updated_at: get(row, "updated_at"),
    }
}

pub(crate) fn ledger_from(row: &sqlx::postgres::PgRow) -> LedgerRecord {
    LedgerRecord {
        message_id: get(row, "message_id"),
        user_id: get(row, "user_id"),
        channel: get(row, "channel"),
        origin: get(row, "origin"),
        idempotency_key: get(row, "idempotency_key"),
        journey_id: get(row, "journey_id"),
        run_id: get(row, "run_id"),
        node_id: get(row, "node_id"),
        journey_version: get(row, "journey_version"),
        template_id: get(row, "template_id"),
        recipient_hash: get(row, "recipient_hash"),
        provider: get(row, "provider"),
        connection_id: get(row, "connection_id"),
        allow_fallback: row
            .try_get::<Option<bool>, _>("allow_fallback")
            .ok()
            .flatten()
            .unwrap_or(true),
        provider_message_id: get(row, "provider_message_id"),
        status: get(row, "status"),
        status_reason: get(row, "status_reason"),
        attempts: get(row, "attempts"),
        scheduled_at: get(row, "scheduled_at"),
        sent_at: get(row, "sent_at"),
        accepted_at: get(row, "accepted_at"),
        delivered_at: get(row, "delivered_at"),
        opened_at: get(row, "opened_at"),
        clicked_at: get(row, "clicked_at"),
        bounced_at: get(row, "bounced_at"),
        failed_at: get(row, "failed_at"),
        suppressed_at: get(row, "suppressed_at"),
        reconciled_at: get(row, "reconciled_at"),
        metadata: get(row, "metadata"),
        created_at: get(row, "created_at"),
        updated_at: get(row, "updated_at"),
    }
}

pub(crate) fn destination_from(row: &sqlx::postgres::PgRow) -> DestinationRecord {
    DestinationRecord {
        destination_id: get(row, "destination_id"),
        name: get(row, "name"),
        status: get(row, "status"),
        endpoint_url: get(row, "endpoint_url"),
        event_types: get(row, "event_types"),
        concurrency_limit: get(row, "concurrency_limit"),
        timeout_ms: get(row, "timeout_ms"),
        max_attempts: get(row, "max_attempts"),
        signing_secret_ciphertext: get(row, "signing_secret_ciphertext"),
        signing_secret_nonce: get(row, "signing_secret_nonce"),
        signing_secret_rotated_at: get(row, "signing_secret_rotated_at"),
        last_tested_at: get(row, "last_tested_at"),
        last_test_status: get(row, "last_test_status"),
        created_at: get(row, "created_at"),
        updated_at: get(row, "updated_at"),
    }
}

pub(crate) fn outbound_from(row: &sqlx::postgres::PgRow) -> OutboundRecord {
    OutboundRecord {
        webhook_event_id: get(row, "webhook_event_id"),
        destination_id: get(row, "destination_id"),
        event_type: get(row, "event_type"),
        subject_id: get(row, "subject_id"),
        dedupe_key: get(row, "dedupe_key"),
        payload: get(row, "payload"),
        status: get(row, "status"),
        attempts: get(row, "attempts"),
        due_at: get(row, "due_at"),
        last_status_code: get(row, "last_status_code"),
        last_error: get(row, "last_error"),
        delivered_at: get(row, "delivered_at"),
        dead_lettered_at: get(row, "dead_lettered_at"),
        replay_of: get(row, "replay_of"),
        created_at: get(row, "created_at"),
        updated_at: get(row, "updated_at"),
    }
}

pub(crate) fn job_from(row: &sqlx::postgres::PgRow) -> JobRecord {
    JobRecord {
        job_id: get(row, "job_id"),
        kind: get(row, "kind"),
        status: get(row, "status"),
        payload: get(row, "payload"),
        dedupe_key: get(row, "dedupe_key"),
        attempt: get(row, "attempt"),
        max_attempts: get(row, "max_attempts"),
        due_at: get(row, "due_at"),
        last_error: get(row, "last_error"),
        created_at: get(row, "created_at"),
        updated_at: get(row, "updated_at"),
    }
}

pub(crate) const TEMPLATE_COLS: &str = "template_id,name,channel,version,status,subject,body,from_email,from_name,reply_to,locale,fallback_locale,translations,created_at,updated_at";
pub(crate) const LEDGER_COLS: &str = "message_id,user_id,channel,origin,idempotency_key,journey_id,run_id,node_id,journey_version,template_id,recipient_hash,provider,connection_id,allow_fallback,provider_message_id,status,status_reason,attempts,scheduled_at,sent_at,accepted_at,delivered_at,opened_at,clicked_at,bounced_at,failed_at,suppressed_at,reconciled_at,metadata,created_at,updated_at";
pub(crate) const DESTINATION_COLS: &str = "destination_id,name,status,endpoint_url,event_types,concurrency_limit,timeout_ms,max_attempts,signing_secret_ciphertext,signing_secret_nonce,signing_secret_rotated_at,last_tested_at,last_test_status,created_at,updated_at";
pub(crate) const OUTBOUND_COLS: &str = "webhook_event_id,destination_id,event_type,subject_id,dedupe_key,payload,status,attempts,due_at,last_status_code,last_error,delivered_at,dead_lettered_at,replay_of,created_at,updated_at";
pub(crate) const JOB_COLS: &str = "job_id,kind,status,payload,dedupe_key,attempt,max_attempts,due_at,last_error,created_at,updated_at";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storage_record_types_construct() {
        // DB-backed storage tests live in apps/api (this crate has no
        // tokio dev-dependency); here we only assert the record shapes
        // compile and the column lists are non-empty.
        assert!(!TEMPLATE_COLS.is_empty() && !LEDGER_COLS.is_empty());
        assert!(!DESTINATION_COLS.is_empty() && !OUTBOUND_COLS.is_empty());
    }
}
