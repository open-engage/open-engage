//! Unified side-effect ledger repository (INT-001, ADR-013).
//!
//! Durable intent / attempt / receipt / disposition persistence with explicit
//! state transitions, DUR-001 style leases + fencing tokens, idempotency
//! conflict detection, and conservative unknown-outcome handling. All SQL for
//! the ledger lives here; callers pass an open connection or pool.

use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::postgres::{PgPool, PgRow};
use sqlx::{PgConnection, Row};
use uuid::Uuid;

pub const MAX_PAYLOAD_BYTES: usize = 65_536;
pub const MAX_RECEIPT_PAYLOAD_BYTES: usize = 32_768;
pub const MAX_ERROR_BYTES: usize = 2_048;
pub const MAX_RESPONSE_EXCERPT_BYTES: usize = 2_048;
pub const MAX_DEDUPE_KEY_CHARS: usize = 255;
pub const MAX_PROVIDER_CHARS: usize = 100;
pub const MAX_REASON_CHARS: usize = 500;
pub const MAX_ACTOR_CHARS: usize = 255;
pub const MAX_BATCH_REF_CHARS: usize = 255;
pub const MAX_BATCH_SIZE: usize = 1_000;
pub const MAX_LEASE_TTL: Duration = Duration::from_secs(24 * 60 * 60);
pub const DEFAULT_MAX_ATTEMPTS: i32 = 8;
pub const MAX_ATTEMPTS_LIMIT: i32 = 50;

const INTENT_COLUMNS: &str = "side_effect_id, kind, provider_key, connection_id, channel, \
    subject_ref, dedupe_key, idempotency_key, payload_ref, payload_sha256, status, due_at, \
    attempts, max_attempts, lease_id, lease_until, fencing_token, replay_of, last_error, \
    created_at, updated_at";

const RECEIPT_COLUMNS: &str = "receipt_id, side_effect_id, attempt_id, provider_key, \
    provider_receipt_id, status, verified, occurred_at, payload, received_at";

#[derive(Debug, thiserror::Error)]
pub enum LedgerError {
    /// Sanitized database failure; raw driver/server detail is discarded.
    #[error("database error")]
    Db { retryable: bool },
    #[error("invalid {field}: {detail} ({code})")]
    InvalidInput {
        field: &'static str,
        code: &'static str,
        detail: String,
    },
    #[error("invalid side-effect transition {from:?} -> {to:?}")]
    InvalidTransition {
        from: SideEffectStatus,
        to: SideEffectStatus,
    },
    #[error("stale lease for side effect {side_effect_id}")]
    StaleLease { side_effect_id: Uuid },
    #[error("idempotency key conflict")]
    IdempotencyConflict,
    #[error("side effect not found: {side_effect_id}")]
    NotFound { side_effect_id: Uuid },
    #[error("conflict")]
    Conflict,
}

impl LedgerError {
    pub fn invalid(
        field: &'static str,
        code: &'static str,
        detail: impl Into<String>,
    ) -> LedgerError {
        LedgerError::InvalidInput {
            field,
            code,
            detail: detail.into(),
        }
    }

    /// Stable machine-readable problem code.
    pub fn code(&self) -> &'static str {
        match self {
            LedgerError::Db { .. } => "integration.db_error",
            LedgerError::InvalidInput { code, .. } => code,
            LedgerError::InvalidTransition { .. } => "integration.invalid_transition",
            LedgerError::StaleLease { .. } => "integration.stale_lease",
            LedgerError::IdempotencyConflict => "integration.idempotency_conflict",
            LedgerError::NotFound { .. } => "integration.not_found",
            LedgerError::Conflict => "integration.conflict",
        }
    }

    /// Whether retrying the same call later may succeed.
    pub fn retryable(&self) -> bool {
        match self {
            LedgerError::Db { retryable } => *retryable,
            LedgerError::InvalidInput { .. }
            | LedgerError::InvalidTransition { .. }
            | LedgerError::StaleLease { .. }
            | LedgerError::IdempotencyConflict
            | LedgerError::NotFound { .. }
            | LedgerError::Conflict => false,
        }
    }
}

impl From<sqlx::Error> for LedgerError {
    fn from(error: sqlx::Error) -> Self {
        LedgerError::Db {
            retryable: crate::durable::is_retryable_db_error(&error),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SideEffectKind {
    ChannelSend,
    OutboundWebhook,
    ConnectorOperation,
    RemoteErasure,
    JourneyStep,
}

impl SideEffectKind {
    pub fn as_str(self) -> &'static str {
        match self {
            SideEffectKind::ChannelSend => "channel_send",
            SideEffectKind::OutboundWebhook => "outbound_webhook",
            SideEffectKind::ConnectorOperation => "connector_operation",
            SideEffectKind::RemoteErasure => "remote_erasure",
            SideEffectKind::JourneyStep => "journey_step",
        }
    }

    pub fn parse(value: &str) -> Result<Self, LedgerError> {
        match value {
            "channel_send" => Ok(SideEffectKind::ChannelSend),
            "outbound_webhook" => Ok(SideEffectKind::OutboundWebhook),
            "connector_operation" => Ok(SideEffectKind::ConnectorOperation),
            "remote_erasure" => Ok(SideEffectKind::RemoteErasure),
            "journey_step" => Ok(SideEffectKind::JourneyStep),
            _ => Err(LedgerError::invalid(
                "kind",
                "integration.invalid_kind",
                "unknown side-effect kind",
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SideEffectStatus {
    Pending,
    Claimed,
    InFlight,
    Accepted,
    Processed,
    Failed,
    Unknown,
    NeedsReview,
    Resolved,
    Cancelled,
}

const ALLOWED_TRANSITIONS: &[(SideEffectStatus, SideEffectStatus)] = &[
    (SideEffectStatus::Pending, SideEffectStatus::Claimed),
    (SideEffectStatus::Pending, SideEffectStatus::Cancelled),
    (SideEffectStatus::Claimed, SideEffectStatus::InFlight),
    (SideEffectStatus::Claimed, SideEffectStatus::Pending),
    (SideEffectStatus::Claimed, SideEffectStatus::Failed),
    (SideEffectStatus::InFlight, SideEffectStatus::Accepted),
    (SideEffectStatus::InFlight, SideEffectStatus::Processed),
    (SideEffectStatus::InFlight, SideEffectStatus::Pending),
    (SideEffectStatus::InFlight, SideEffectStatus::Failed),
    (SideEffectStatus::InFlight, SideEffectStatus::Unknown),
    (SideEffectStatus::InFlight, SideEffectStatus::NeedsReview),
    (SideEffectStatus::Accepted, SideEffectStatus::Processed),
    (SideEffectStatus::Unknown, SideEffectStatus::NeedsReview),
    (SideEffectStatus::Unknown, SideEffectStatus::Pending),
    (SideEffectStatus::Unknown, SideEffectStatus::Resolved),
    (SideEffectStatus::Unknown, SideEffectStatus::Cancelled),
    (SideEffectStatus::Unknown, SideEffectStatus::Processed),
    (SideEffectStatus::NeedsReview, SideEffectStatus::Resolved),
    (SideEffectStatus::NeedsReview, SideEffectStatus::Cancelled),
    (SideEffectStatus::NeedsReview, SideEffectStatus::Processed),
    (SideEffectStatus::Failed, SideEffectStatus::Resolved),
    (SideEffectStatus::Failed, SideEffectStatus::Cancelled),
];

impl SideEffectStatus {
    pub const ALL: [SideEffectStatus; 10] = [
        SideEffectStatus::Pending,
        SideEffectStatus::Claimed,
        SideEffectStatus::InFlight,
        SideEffectStatus::Accepted,
        SideEffectStatus::Processed,
        SideEffectStatus::Failed,
        SideEffectStatus::Unknown,
        SideEffectStatus::NeedsReview,
        SideEffectStatus::Resolved,
        SideEffectStatus::Cancelled,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            SideEffectStatus::Pending => "pending",
            SideEffectStatus::Claimed => "claimed",
            SideEffectStatus::InFlight => "in_flight",
            SideEffectStatus::Accepted => "accepted",
            SideEffectStatus::Processed => "processed",
            SideEffectStatus::Failed => "failed",
            SideEffectStatus::Unknown => "unknown",
            SideEffectStatus::NeedsReview => "needs_review",
            SideEffectStatus::Resolved => "resolved",
            SideEffectStatus::Cancelled => "cancelled",
        }
    }

    pub fn parse(value: &str) -> Result<Self, LedgerError> {
        match value {
            "pending" => Ok(SideEffectStatus::Pending),
            "claimed" => Ok(SideEffectStatus::Claimed),
            "in_flight" => Ok(SideEffectStatus::InFlight),
            "accepted" => Ok(SideEffectStatus::Accepted),
            "processed" => Ok(SideEffectStatus::Processed),
            "failed" => Ok(SideEffectStatus::Failed),
            "unknown" => Ok(SideEffectStatus::Unknown),
            "needs_review" => Ok(SideEffectStatus::NeedsReview),
            "resolved" => Ok(SideEffectStatus::Resolved),
            "cancelled" => Ok(SideEffectStatus::Cancelled),
            _ => Err(LedgerError::invalid(
                "status",
                "integration.invalid_status",
                "unknown side-effect status",
            )),
        }
    }

    pub fn can_transition_to(self, to: SideEffectStatus) -> bool {
        ALLOWED_TRANSITIONS.contains(&(self, to))
    }

    pub fn validate_transition(self, to: SideEffectStatus) -> Result<(), LedgerError> {
        if self.can_transition_to(to) {
            Ok(())
        } else {
            Err(LedgerError::InvalidTransition { from: self, to })
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttemptOutcome {
    Dispatching,
    Accepted,
    Processed,
    FailedRetryable,
    FailedPermanent,
    Ambiguous,
    Suppressed,
}

impl AttemptOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            AttemptOutcome::Dispatching => "dispatching",
            AttemptOutcome::Accepted => "accepted",
            AttemptOutcome::Processed => "processed",
            AttemptOutcome::FailedRetryable => "failed_retryable",
            AttemptOutcome::FailedPermanent => "failed_permanent",
            AttemptOutcome::Ambiguous => "ambiguous",
            AttemptOutcome::Suppressed => "suppressed",
        }
    }

    pub fn parse(value: &str) -> Result<Self, LedgerError> {
        match value {
            "dispatching" => Ok(AttemptOutcome::Dispatching),
            "accepted" => Ok(AttemptOutcome::Accepted),
            "processed" => Ok(AttemptOutcome::Processed),
            "failed_retryable" => Ok(AttemptOutcome::FailedRetryable),
            "failed_permanent" => Ok(AttemptOutcome::FailedPermanent),
            "ambiguous" => Ok(AttemptOutcome::Ambiguous),
            "suppressed" => Ok(AttemptOutcome::Suppressed),
            _ => Err(LedgerError::invalid(
                "outcome",
                "integration.invalid_outcome",
                "unknown attempt outcome",
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReceiptStatus {
    Accepted,
    Processed,
    Delivered,
    Bounced,
    Clicked,
    Opened,
    Failed,
    Unsubscribed,
    Unknown,
}

impl ReceiptStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            ReceiptStatus::Accepted => "accepted",
            ReceiptStatus::Processed => "processed",
            ReceiptStatus::Delivered => "delivered",
            ReceiptStatus::Bounced => "bounced",
            ReceiptStatus::Clicked => "clicked",
            ReceiptStatus::Opened => "opened",
            ReceiptStatus::Failed => "failed",
            ReceiptStatus::Unsubscribed => "unsubscribed",
            ReceiptStatus::Unknown => "unknown",
        }
    }

    pub fn parse(value: &str) -> Result<Self, LedgerError> {
        match value {
            "accepted" => Ok(ReceiptStatus::Accepted),
            "processed" => Ok(ReceiptStatus::Processed),
            "delivered" => Ok(ReceiptStatus::Delivered),
            "bounced" => Ok(ReceiptStatus::Bounced),
            "clicked" => Ok(ReceiptStatus::Clicked),
            "opened" => Ok(ReceiptStatus::Opened),
            "failed" => Ok(ReceiptStatus::Failed),
            "unsubscribed" => Ok(ReceiptStatus::Unsubscribed),
            "unknown" => Ok(ReceiptStatus::Unknown),
            _ => Err(LedgerError::invalid(
                "status",
                "integration.invalid_receipt_status",
                "unknown receipt status",
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutcomeClass {
    Accepted,
    Processed,
    RetryableFailure,
    PermanentFailure,
    Unknown,
}

impl OutcomeClass {
    pub fn attempt_outcome(self) -> AttemptOutcome {
        match self {
            OutcomeClass::Accepted => AttemptOutcome::Accepted,
            OutcomeClass::Processed => AttemptOutcome::Processed,
            OutcomeClass::RetryableFailure => AttemptOutcome::FailedRetryable,
            OutcomeClass::PermanentFailure => AttemptOutcome::FailedPermanent,
            OutcomeClass::Unknown => AttemptOutcome::Ambiguous,
        }
    }

    pub fn receipt_status(self) -> Option<ReceiptStatus> {
        match self {
            OutcomeClass::Accepted => Some(ReceiptStatus::Accepted),
            OutcomeClass::Processed => Some(ReceiptStatus::Processed),
            OutcomeClass::RetryableFailure
            | OutcomeClass::PermanentFailure
            | OutcomeClass::Unknown => None,
        }
    }

    pub fn retryable(self) -> bool {
        matches!(self, OutcomeClass::RetryableFailure)
    }

    pub fn target_status(self, exhausted: bool) -> SideEffectStatus {
        match self {
            OutcomeClass::Accepted => SideEffectStatus::Accepted,
            OutcomeClass::Processed => SideEffectStatus::Processed,
            OutcomeClass::RetryableFailure => {
                if exhausted {
                    SideEffectStatus::Failed
                } else {
                    SideEffectStatus::Pending
                }
            }
            OutcomeClass::PermanentFailure => SideEffectStatus::Failed,
            OutcomeClass::Unknown => SideEffectStatus::Unknown,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdempotencyKey(pub String);

impl IdempotencyKey {
    /// Deterministic per logical effect; provider scoped.
    pub fn derive(provider: &str, dedupe: &str) -> Self {
        let mut hasher = Sha256::new();
        hasher.update(provider.as_bytes());
        hasher.update([0]);
        hasher.update(dedupe.as_bytes());
        IdempotencyKey(hex::encode(hasher.finalize()))
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum IdempotentSend {
    #[default]
    Unknown,
    Verified,
    SupportedUnverified,
    Unsupported,
}

impl IdempotentSend {
    pub fn as_str(self) -> &'static str {
        match self {
            IdempotentSend::Unknown => "unknown",
            IdempotentSend::Verified => "verified",
            IdempotentSend::SupportedUnverified => "supported_unverified",
            IdempotentSend::Unsupported => "unsupported",
        }
    }

    pub fn from_db(value: &str) -> Self {
        match value {
            "verified" => IdempotentSend::Verified,
            "supported_unverified" => IdempotentSend::SupportedUnverified,
            "unsupported" => IdempotentSend::Unsupported,
            _ => IdempotentSend::Unknown,
        }
    }
}

/// Conservative idempotency proof: adapter support AND verified DB capability.
pub fn provider_proves_idempotency(adapter_capable: bool, capability: IdempotentSend) -> bool {
    adapter_capable && matches!(capability, IdempotentSend::Verified)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fence {
    pub side_effect_id: Uuid,
    pub attempt_id: Uuid,
    pub lease_id: Uuid,
    pub fencing_token: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderCapability {
    pub provider_key: String,
    pub idempotent_send: IdempotentSend,
    pub supports_delete: String,
    pub receipt_status_verified: bool,
    pub reconcile_query: String,
    pub deletion_reported_basis: String,
    pub verified_at: Option<DateTime<Utc>>,
    pub notes: Option<String>,
}

impl ProviderCapability {
    pub fn unknown(provider_key: impl Into<String>) -> Self {
        Self {
            provider_key: provider_key.into(),
            idempotent_send: IdempotentSend::Unknown,
            supports_delete: "unknown".to_string(),
            receipt_status_verified: false,
            reconcile_query: "unknown".to_string(),
            deletion_reported_basis: "unknown".to_string(),
            verified_at: None,
            notes: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct NewIntent {
    pub kind: SideEffectKind,
    pub provider_key: String,
    pub connection_id: Option<Uuid>,
    pub channel: Option<String>,
    pub subject_ref: Option<String>,
    pub dedupe_key: String,
    pub idempotency_key: IdempotencyKey,
    pub payload_ref: Value,
    pub due_at: Option<DateTime<Utc>>,
    pub max_attempts: Option<i32>,
    pub replay_of: Option<Uuid>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SideEffectIntent {
    pub side_effect_id: Uuid,
    pub kind: SideEffectKind,
    pub provider_key: String,
    pub connection_id: Option<Uuid>,
    pub channel: Option<String>,
    pub subject_ref: Option<String>,
    pub dedupe_key: String,
    pub idempotency_key: IdempotencyKey,
    pub payload_ref: Value,
    pub payload_sha256: Vec<u8>,
    pub status: SideEffectStatus,
    pub due_at: DateTime<Utc>,
    pub attempts: i32,
    pub max_attempts: i32,
    pub lease_id: Option<Uuid>,
    pub lease_until: Option<DateTime<Utc>>,
    pub fencing_token: i64,
    pub replay_of: Option<Uuid>,
    pub last_error: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SideEffectAttempt {
    pub attempt_id: Uuid,
    pub side_effect_id: Uuid,
    pub attempt_no: i32,
    pub kind: SideEffectKind,
    pub provider_key: String,
    pub connection_id: Option<Uuid>,
    pub channel: Option<String>,
    pub subject_ref: Option<String>,
    pub idempotency_key: IdempotencyKey,
    pub payload_ref: Value,
    pub lease_id: Option<Uuid>,
    pub fencing_token: i64,
    pub started_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CreateOutcome {
    Created(SideEffectIntent),
    Existing(SideEffectIntent),
}

#[derive(Debug, Clone, PartialEq)]
pub struct ClaimedIntent {
    pub intent: SideEffectIntent,
    pub attempt: SideEffectAttempt,
    pub fence: Fence,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AttemptResult {
    pub outcome: OutcomeClass,
    pub http_status: Option<i32>,
    pub provider_ref: Option<String>,
    pub error: Option<String>,
    pub error_code: Option<String>,
    pub retryable: Option<bool>,
    pub response_excerpt: Option<String>,
    pub receipt_payload: Option<Value>,
    pub retry_after_secs: Option<u64>,
}

impl AttemptResult {
    pub fn new(outcome: OutcomeClass) -> Self {
        let error_code = match outcome {
            OutcomeClass::RetryableFailure => Some("adapter_retryable".to_string()),
            OutcomeClass::PermanentFailure => Some("adapter_permanent".to_string()),
            OutcomeClass::Unknown => Some("adapter_ambiguous".to_string()),
            OutcomeClass::Accepted | OutcomeClass::Processed => None,
        };
        let retryable = match outcome {
            OutcomeClass::RetryableFailure => Some(true),
            OutcomeClass::PermanentFailure | OutcomeClass::Unknown => Some(false),
            OutcomeClass::Accepted | OutcomeClass::Processed => None,
        };
        Self {
            outcome,
            http_status: None,
            provider_ref: None,
            error: None,
            error_code,
            retryable,
            response_excerpt: None,
            receipt_payload: None,
            retry_after_secs: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedAttempt {
    pub side_effect_id: Uuid,
    pub attempt_id: Uuid,
    pub status: SideEffectStatus,
    pub attempt_outcome: AttemptOutcome,
    pub receipt_id: Option<Uuid>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AmbiguityDecision {
    pub status: SideEffectStatus,
    pub retried: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReclaimReport {
    pub claimed_requeued: u64,
    pub claimed_failed: u64,
    pub in_flight_unknown: u64,
}

#[derive(Debug, Clone)]
pub struct NewReceipt {
    pub side_effect_id: Option<Uuid>,
    pub attempt_id: Option<Uuid>,
    pub provider_key: String,
    pub provider_receipt_id: Option<String>,
    pub status: ReceiptStatus,
    pub verified: bool,
    pub occurred_at: DateTime<Utc>,
    pub payload: Value,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SideEffectReceipt {
    pub receipt_id: Uuid,
    pub side_effect_id: Option<Uuid>,
    pub attempt_id: Option<Uuid>,
    pub provider_key: String,
    pub provider_receipt_id: Option<String>,
    pub status: ReceiptStatus,
    pub verified: bool,
    pub occurred_at: DateTime<Utc>,
    pub payload: Value,
    pub received_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ReceiptOutcome {
    Inserted(SideEffectReceipt),
    Duplicate(SideEffectReceipt),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DispositionAction {
    AcceptRisk,
    ResendNewIntent,
    Discard,
    MarkDelivered,
}

impl DispositionAction {
    pub fn as_str(self) -> &'static str {
        match self {
            DispositionAction::AcceptRisk => "accept_risk",
            DispositionAction::ResendNewIntent => "resend_new_intent",
            DispositionAction::Discard => "discard",
            DispositionAction::MarkDelivered => "mark_delivered",
        }
    }

    pub fn target_status(self) -> SideEffectStatus {
        match self {
            DispositionAction::AcceptRisk | DispositionAction::ResendNewIntent => {
                SideEffectStatus::Resolved
            }
            DispositionAction::Discard => SideEffectStatus::Cancelled,
            DispositionAction::MarkDelivered => SideEffectStatus::Processed,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum DispositionScope {
    #[default]
    Intent,
    Batch,
}

impl DispositionScope {
    pub fn as_str(self) -> &'static str {
        match self {
            DispositionScope::Intent => "intent",
            DispositionScope::Batch => "batch",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewDisposition {
    pub side_effect_id: Uuid,
    pub disposition: DispositionAction,
    pub actor: String,
    pub reason: String,
    pub scope: DispositionScope,
    pub batch_ref: Option<String>,
}

impl NewDisposition {
    pub fn new(
        side_effect_id: Uuid,
        disposition: DispositionAction,
        actor: impl Into<String>,
        reason: impl Into<String>,
    ) -> Self {
        Self {
            side_effect_id,
            disposition,
            actor: actor.into(),
            reason: reason.into(),
            scope: DispositionScope::Intent,
            batch_ref: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispositionOutcome {
    pub side_effect_id: Uuid,
    pub original_status: SideEffectStatus,
    pub new_status: SideEffectStatus,
    pub replay_side_effect_id: Option<Uuid>,
    pub audit_seq: i64,
}

/// Longest backoff/retry-after delay honoring Retry-After up to 24h.
pub fn retry_delay_secs(attempts: i32, retry_after_secs: Option<u64>) -> u64 {
    let exponent = (attempts.max(1) - 1).clamp(0, 6) as u32;
    let base = 4_u64.saturating_pow(exponent).min(3_600);
    let honor = retry_after_secs.map_or(0, |seconds| seconds.min(86_400));
    base.max(honor)
}

// ---------------------------------------------------------------------------
// Repository operations
// ---------------------------------------------------------------------------

pub async fn create_intent(
    conn: &mut PgConnection,
    intent: NewIntent,
) -> Result<CreateOutcome, LedgerError> {
    validate_provider(&intent.provider_key)?;
    validate_channel(intent.channel.as_deref())?;
    validate_dedupe_key(&intent.dedupe_key)?;
    validate_idempotency_key(&intent.idempotency_key.0)?;
    let max_attempts = intent.max_attempts.unwrap_or(DEFAULT_MAX_ATTEMPTS);
    validate_max_attempts(max_attempts)?;
    let (payload_sha256, payload_bytes) = payload_fingerprint(conn, &intent.payload_ref).await?;
    if payload_bytes > MAX_PAYLOAD_BYTES as i64 {
        return Err(LedgerError::invalid(
            "payload_ref",
            "integration.invalid_payload_size",
            format!(
                "payload_ref is {payload_bytes} bytes as jsonb text; limit is {MAX_PAYLOAD_BYTES}"
            ),
        ));
    }

    let insert_sql = format!(
        "INSERT INTO integration.side_effects \
         (kind, provider_key, connection_id, channel, subject_ref, dedupe_key, \
          idempotency_key, payload_ref, payload_sha256, due_at, max_attempts, replay_of) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, COALESCE($10, now()), $11, $12) \
         ON CONFLICT DO NOTHING RETURNING {INTENT_COLUMNS}"
    );
    let inserted: Option<PgRow> = sqlx::query(&insert_sql)
        .bind(intent.kind.as_str())
        .bind(&intent.provider_key)
        .bind(intent.connection_id)
        .bind(intent.channel.as_deref())
        .bind(intent.subject_ref.as_deref())
        .bind(&intent.dedupe_key)
        .bind(&intent.idempotency_key.0)
        .bind(&intent.payload_ref)
        .bind(&payload_sha256)
        .bind(intent.due_at)
        .bind(max_attempts)
        .bind(intent.replay_of)
        .fetch_optional(&mut *conn)
        .await?;
    if let Some(row) = inserted {
        return Ok(CreateOutcome::Created(intent_from_row(&row)?));
    }

    let select_sql = format!(
        "SELECT {INTENT_COLUMNS} FROM integration.side_effects \
         WHERE (kind = $1 AND dedupe_key = $2) OR idempotency_key = $3 \
         ORDER BY (kind = $1 AND dedupe_key = $2) DESC, created_at \
         LIMIT 1"
    );
    let existing = sqlx::query(&select_sql)
        .bind(intent.kind.as_str())
        .bind(&intent.dedupe_key)
        .bind(&intent.idempotency_key.0)
        .fetch_optional(&mut *conn)
        .await?;
    let Some(row) = existing else {
        return Err(LedgerError::Conflict);
    };
    let existing = intent_from_row(&row)?;
    if existing.payload_sha256 != payload_sha256 {
        return Err(LedgerError::IdempotencyConflict);
    }
    Ok(CreateOutcome::Existing(existing))
}

pub async fn get_intent(
    conn: &mut PgConnection,
    side_effect_id: Uuid,
) -> Result<SideEffectIntent, LedgerError> {
    let sql =
        format!("SELECT {INTENT_COLUMNS} FROM integration.side_effects WHERE side_effect_id = $1");
    let row = sqlx::query(&sql)
        .bind(side_effect_id)
        .fetch_optional(&mut *conn)
        .await?;
    let Some(row) = row else {
        return Err(LedgerError::NotFound { side_effect_id });
    };
    intent_from_row(&row)
}

pub async fn claim_due(
    conn: &mut PgConnection,
    limit: usize,
    lease_ttl: Duration,
) -> Result<Vec<ClaimedIntent>, LedgerError> {
    claim_due_inner(conn, None, limit, lease_ttl).await
}

pub async fn claim_due_for_provider(
    conn: &mut PgConnection,
    provider_key: &str,
    limit: usize,
    lease_ttl: Duration,
) -> Result<Vec<ClaimedIntent>, LedgerError> {
    validate_provider(provider_key)?;
    claim_due_inner(conn, Some(provider_key), limit, lease_ttl).await
}

async fn claim_due_inner(
    conn: &mut PgConnection,
    provider_key: Option<&str>,
    limit: usize,
    lease_ttl: Duration,
) -> Result<Vec<ClaimedIntent>, LedgerError> {
    validate_batch_size(limit)?;
    let lease_ms = validate_lease_ttl(lease_ttl)?;
    let limit = i64::try_from(limit)
        .map_err(|_| LedgerError::invalid("limit", "integration.invalid_batch_size", "overflow"))?;
    let lease_id = Uuid::now_v7();
    let rows = sqlx::query(
        "WITH picked AS ( \
             SELECT s.side_effect_id FROM integration.side_effects s \
             WHERE s.status = 'pending' AND s.due_at <= now() \
               AND ($2::text IS NULL OR s.provider_key = $2) \
             ORDER BY s.due_at, s.side_effect_id \
             FOR UPDATE SKIP LOCKED \
             LIMIT $4 \
         ), updated AS ( \
             UPDATE integration.side_effects s \
             SET status = 'claimed', \
                 lease_id = $1, \
                 lease_until = now() + make_interval(secs => ($3::bigint / 1000.0)::double precision), \
                 fencing_token = s.fencing_token + 1, \
                 attempts = s.attempts + 1, \
                 updated_at = now() \
             FROM picked \
             WHERE s.side_effect_id = picked.side_effect_id \
             RETURNING s.* \
         ), inserted AS ( \
             INSERT INTO integration.attempts \
                 (side_effect_id, attempt_no, outcome, lease_id, fencing_token, request_fingerprint) \
             SELECT u.side_effect_id, u.attempts, 'dispatching', u.lease_id, u.fencing_token, \
                    sha256(convert_to( \
                        u.side_effect_id::text || ':' || u.attempts::text || ':' || \
                        encode(u.payload_sha256, 'hex'), 'UTF8')) \
             FROM updated u \
             RETURNING attempt_id, side_effect_id, attempt_no, started_at \
         ) \
         SELECT u.*, i.attempt_id AS claimed_attempt_id, \
                i.started_at AS attempt_started_at \
         FROM updated u \
         JOIN inserted i ON i.side_effect_id = u.side_effect_id AND i.attempt_no = u.attempts \
         ORDER BY u.due_at, u.side_effect_id",
    )
    .bind(lease_id)
    .bind(provider_key)
    .bind(lease_ms)
    .bind(limit)
    .fetch_all(&mut *conn)
    .await?;

    let mut claimed = Vec::with_capacity(rows.len());
    for row in &rows {
        let intent = intent_from_row(row)?;
        let attempt_id: Uuid = row.try_get("claimed_attempt_id")?;
        let started_at: DateTime<Utc> = row.try_get("attempt_started_at")?;
        let lease_id = intent.lease_id.ok_or_else(|| {
            LedgerError::invalid(
                "lease_id",
                "integration.invalid_state",
                "claimed intent missing lease",
            )
        })?;
        let attempt = SideEffectAttempt {
            attempt_id,
            side_effect_id: intent.side_effect_id,
            attempt_no: intent.attempts,
            kind: intent.kind,
            provider_key: intent.provider_key.clone(),
            connection_id: intent.connection_id,
            channel: intent.channel.clone(),
            subject_ref: intent.subject_ref.clone(),
            idempotency_key: intent.idempotency_key.clone(),
            payload_ref: intent.payload_ref.clone(),
            lease_id: Some(lease_id),
            fencing_token: intent.fencing_token,
            started_at,
        };
        claimed.push(ClaimedIntent {
            fence: Fence {
                side_effect_id: intent.side_effect_id,
                attempt_id,
                lease_id,
                fencing_token: intent.fencing_token,
            },
            intent,
            attempt,
        });
    }
    Ok(claimed)
}

pub async fn mark_in_flight(conn: &mut PgConnection, fence: &Fence) -> Result<(), LedgerError> {
    SideEffectStatus::Claimed.validate_transition(SideEffectStatus::InFlight)?;
    let res = sqlx::query(
        "UPDATE integration.side_effects s \
         SET status = 'in_flight', updated_at = now() \
         WHERE s.side_effect_id = $1 AND s.lease_id = $2 AND s.fencing_token = $3 \
           AND s.status = 'claimed' \
           AND EXISTS ( \
               SELECT 1 FROM integration.attempts a \
               WHERE a.attempt_id = $4 AND a.side_effect_id = s.side_effect_id \
                 AND a.lease_id = s.lease_id AND a.fencing_token = s.fencing_token \
                 AND a.outcome = 'dispatching' \
           )",
    )
    .bind(fence.side_effect_id)
    .bind(fence.lease_id)
    .bind(fence.fencing_token)
    .bind(fence.attempt_id)
    .execute(&mut *conn)
    .await?;
    if res.rows_affected() != 1 {
        return Err(LedgerError::StaleLease {
            side_effect_id: fence.side_effect_id,
        });
    }
    Ok(())
}

pub async fn record_attempt_result(
    conn: &mut PgConnection,
    fence: &Fence,
    result: AttemptResult,
) -> Result<RecordedAttempt, LedgerError> {
    let base_status = result.outcome.target_status(false);
    let exhausted_status = result.outcome.target_status(true);
    SideEffectStatus::InFlight.validate_transition(base_status)?;
    SideEffectStatus::InFlight.validate_transition(exhausted_status)?;

    let receipt_status = result.outcome.receipt_status();
    let receipt_payload = result.receipt_payload.clone().unwrap_or_else(|| json!({}));
    if receipt_status.is_some() {
        validate_receipt_payload(conn, &receipt_payload).await?;
    }
    let response_excerpt = truncate_text(
        result.response_excerpt.as_deref(),
        MAX_RESPONSE_EXCERPT_BYTES,
    );
    let last_error = match base_status {
        SideEffectStatus::Pending | SideEffectStatus::Failed | SideEffectStatus::Unknown => {
            truncate_text(result.error.as_deref(), MAX_ERROR_BYTES)
        }
        _ => None,
    };
    let retry_after = result
        .retry_after_secs
        .map(|seconds| i64::try_from(seconds.min(86_400)).unwrap_or(86_400));
    let attempt_outcome = result.outcome.attempt_outcome();

    let row = sqlx::query(
        "WITH fenced AS ( \
             UPDATE integration.side_effects s \
             SET status = CASE WHEN s.attempts >= s.max_attempts AND $6::text <> $5::text \
                               THEN $6::text ELSE $5::text END, \
                 lease_id = NULL, \
                 lease_until = NULL, \
                 last_error = $13, \
                 due_at = CASE WHEN $5::text = 'pending' AND s.attempts < s.max_attempts \
                     THEN now() + make_interval(secs => GREATEST( \
                         LEAST(3600.0, power(4.0, LEAST(GREATEST(s.attempts - 1, 0), 6))), \
                         LEAST(COALESCE($14::bigint, 0), 86400)::double precision)::double precision) \
                     ELSE s.due_at END, \
                 updated_at = now() \
             WHERE s.side_effect_id = $1 AND s.lease_id = $2 AND s.fencing_token = $3 \
               AND s.status = 'in_flight' \
               AND EXISTS ( \
                   SELECT 1 FROM integration.attempts a \
                   WHERE a.attempt_id = $4 AND a.side_effect_id = s.side_effect_id \
                     AND a.lease_id = s.lease_id AND a.fencing_token = s.fencing_token \
                     AND a.outcome = 'dispatching' \
               ) \
             RETURNING s.side_effect_id, s.provider_key, s.status, s.attempts \
         ), closed AS ( \
             UPDATE integration.attempts a \
             SET outcome = $7, finished_at = now(), http_status = $8, provider_ref = $9, \
                 error_code = $10, retryable = $11, response_excerpt = $12 \
             FROM fenced f \
             WHERE a.attempt_id = $4 AND a.side_effect_id = f.side_effect_id \
               AND a.outcome = 'dispatching' \
             RETURNING a.attempt_id, a.side_effect_id \
         ), receipt AS ( \
             INSERT INTO integration.receipts \
                 (side_effect_id, attempt_id, provider_key, provider_receipt_id, status, \
                  verified, occurred_at, payload) \
             SELECT f.side_effect_id, c.attempt_id, f.provider_key, $9, $15, false, now(), $16 \
             FROM fenced f \
             JOIN closed c ON c.side_effect_id = f.side_effect_id \
             WHERE $15::text IS NOT NULL \
             ON CONFLICT (provider_key, provider_receipt_id) DO NOTHING \
             RETURNING receipt_id \
         ) \
         SELECT f.side_effect_id, f.status, c.attempt_id, \
                (SELECT receipt_id FROM receipt) AS receipt_id \
         FROM fenced f \
         JOIN closed c ON c.side_effect_id = f.side_effect_id",
    )
    .bind(fence.side_effect_id)
    .bind(fence.lease_id)
    .bind(fence.fencing_token)
    .bind(fence.attempt_id)
    .bind(base_status.as_str())
    .bind(exhausted_status.as_str())
    .bind(attempt_outcome.as_str())
    .bind(result.http_status)
    .bind(result.provider_ref.as_deref())
    .bind(result.error_code.as_deref())
    .bind(result.retryable)
    .bind(response_excerpt.as_deref())
    .bind(last_error.as_deref())
    .bind(retry_after)
    .bind(receipt_status.map(ReceiptStatus::as_str))
    .bind(&receipt_payload)
    .fetch_optional(&mut *conn)
    .await?;

    let Some(row) = row else {
        return Err(LedgerError::StaleLease {
            side_effect_id: fence.side_effect_id,
        });
    };
    let status: String = row.try_get("status")?;
    let attempt_id: Uuid = row.try_get("attempt_id")?;
    let receipt_id: Option<Uuid> = row.try_get("receipt_id")?;
    Ok(RecordedAttempt {
        side_effect_id: fence.side_effect_id,
        attempt_id,
        status: SideEffectStatus::parse(&status)?,
        attempt_outcome,
        receipt_id,
    })
}

pub async fn classify_ambiguity(
    conn: &mut PgConnection,
    side_effect_id: Uuid,
    provider_proves_idempotency: bool,
) -> Result<AmbiguityDecision, LedgerError> {
    let target = if provider_proves_idempotency {
        SideEffectStatus::Pending
    } else {
        SideEffectStatus::NeedsReview
    };
    SideEffectStatus::Unknown.validate_transition(target)?;
    let row: Option<(String,)> = sqlx::query_as(
        "UPDATE integration.side_effects \
         SET status = CASE WHEN $2 AND attempts < max_attempts THEN 'pending' ELSE 'needs_review' END, \
             due_at = CASE WHEN $2 AND attempts < max_attempts THEN now() ELSE due_at END, \
             lease_id = NULL, lease_until = NULL, updated_at = now() \
         WHERE side_effect_id = $1 AND status = 'unknown' \
         RETURNING status",
    )
    .bind(side_effect_id)
    .bind(provider_proves_idempotency)
    .fetch_optional(&mut *conn)
    .await?;
    let Some((status,)) = row else {
        let current = get_intent(conn, side_effect_id).await?;
        return Err(LedgerError::InvalidTransition {
            from: current.status,
            to: target,
        });
    };
    let status = SideEffectStatus::parse(&status)?;
    Ok(AmbiguityDecision {
        status,
        retried: status == SideEffectStatus::Pending,
    })
}

pub async fn reclaim_expired(
    conn: &mut PgConnection,
    limit: usize,
) -> Result<ReclaimReport, LedgerError> {
    validate_batch_size(limit)?;
    let limit = i64::try_from(limit)
        .map_err(|_| LedgerError::invalid("limit", "integration.invalid_batch_size", "overflow"))?;
    let rows: Vec<(String, String, i64)> = sqlx::query_as(
        "WITH stale AS ( \
             SELECT side_effect_id, status FROM integration.side_effects \
             WHERE status IN ('claimed', 'in_flight') AND lease_until < now() \
             ORDER BY lease_until, side_effect_id \
             FOR UPDATE SKIP LOCKED \
             LIMIT $1 \
         ), updated AS ( \
             UPDATE integration.side_effects s \
             SET status = CASE \
                     WHEN s.status = 'in_flight' THEN 'unknown' \
                     WHEN s.attempts >= s.max_attempts THEN 'failed' \
                     ELSE 'pending' \
                 END, \
                 lease_id = NULL, \
                 lease_until = NULL, \
                 fencing_token = s.fencing_token + 1, \
                 last_error = CASE WHEN s.status = 'in_flight' \
                     THEN 'lease_expired_ambiguous' ELSE 'lease_expired_before_dispatch' END, \
                 due_at = CASE WHEN s.status = 'claimed' AND s.attempts < s.max_attempts \
                     THEN now() ELSE s.due_at END, \
                 updated_at = now() \
             FROM stale \
             WHERE s.side_effect_id = stale.side_effect_id \
             RETURNING s.side_effect_id, s.status, stale.status AS previous_status \
         ), closed AS ( \
             UPDATE integration.attempts a \
             SET outcome = CASE WHEN u.previous_status = 'in_flight' \
                                THEN 'ambiguous' ELSE 'failed_retryable' END, \
                 finished_at = now(), \
                 error_code = CASE WHEN u.previous_status = 'in_flight' \
                     THEN 'lease_expired_ambiguous' ELSE 'lease_expired_before_dispatch' END, \
                 retryable = (u.previous_status = 'claimed') \
             FROM updated u \
             WHERE a.side_effect_id = u.side_effect_id AND a.outcome = 'dispatching' \
             RETURNING a.attempt_id \
         ) \
         SELECT u.previous_status, u.status, (SELECT count(*) FROM closed) AS closed_count \
         FROM updated u",
    )
    .bind(limit)
    .fetch_all(&mut *conn)
    .await?;
    let mut report = ReclaimReport::default();
    for (previous, status, _) in rows {
        if previous == "in_flight" {
            report.in_flight_unknown += 1;
        } else if status == "failed" {
            report.claimed_failed += 1;
        } else {
            report.claimed_requeued += 1;
        }
    }
    Ok(report)
}

pub async fn record_receipt(
    conn: &mut PgConnection,
    receipt: NewReceipt,
) -> Result<ReceiptOutcome, LedgerError> {
    validate_provider(&receipt.provider_key)?;
    validate_receipt_payload(conn, &receipt.payload).await?;
    let inserted = sqlx::query(
        "WITH inserted AS ( \
             INSERT INTO integration.receipts \
                 (side_effect_id, attempt_id, provider_key, provider_receipt_id, status, \
                  verified, occurred_at, payload) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8) \
             ON CONFLICT (provider_key, provider_receipt_id) DO NOTHING \
             RETURNING receipt_id, side_effect_id, attempt_id, provider_key, \
                       provider_receipt_id, status, verified, occurred_at, payload, received_at \
         ), advanced AS ( \
             UPDATE integration.side_effects s \
             SET status = 'processed', lease_id = NULL, lease_until = NULL, updated_at = now() \
             FROM inserted i \
             WHERE i.verified \
               AND i.status IN ('processed', 'delivered') \
               AND s.side_effect_id = i.side_effect_id \
               AND s.status IN ('accepted', 'unknown', 'needs_review') \
             RETURNING s.side_effect_id \
         ) \
         SELECT i.*, (SELECT count(*) FROM advanced) AS advanced_count FROM inserted i",
    )
    .bind(receipt.side_effect_id)
    .bind(receipt.attempt_id)
    .bind(&receipt.provider_key)
    .bind(receipt.provider_receipt_id.as_deref())
    .bind(receipt.status.as_str())
    .bind(receipt.verified)
    .bind(receipt.occurred_at)
    .bind(&receipt.payload)
    .fetch_optional(&mut *conn)
    .await?;
    if let Some(row) = inserted {
        return Ok(ReceiptOutcome::Inserted(receipt_from_row(&row)?));
    }
    let select_sql = format!(
        "SELECT {RECEIPT_COLUMNS} FROM integration.receipts \
         WHERE provider_key = $1 AND provider_receipt_id IS NOT DISTINCT FROM $2 \
         LIMIT 1"
    );
    let existing = sqlx::query(&select_sql)
        .bind(&receipt.provider_key)
        .bind(receipt.provider_receipt_id.as_deref())
        .fetch_optional(&mut *conn)
        .await?;
    let Some(row) = existing else {
        return Err(LedgerError::Conflict);
    };
    Ok(ReceiptOutcome::Duplicate(receipt_from_row(&row)?))
}

pub async fn get_capability(
    conn: &mut PgConnection,
    provider_key: &str,
) -> Result<ProviderCapability, LedgerError> {
    validate_provider(provider_key)?;
    let row = sqlx::query(
        "SELECT provider_key, idempotent_send, supports_delete, receipt_status_verified, \
                reconcile_query, deletion_reported_basis, verified_at, notes \
         FROM integration.capabilities WHERE provider_key = $1",
    )
    .bind(provider_key)
    .fetch_optional(&mut *conn)
    .await?;
    let Some(row) = row else {
        return Ok(ProviderCapability::unknown(provider_key));
    };
    let idempotent: String = row.try_get("idempotent_send")?;
    Ok(ProviderCapability {
        provider_key: row.try_get("provider_key")?,
        idempotent_send: IdempotentSend::from_db(&idempotent),
        supports_delete: row.try_get("supports_delete")?,
        receipt_status_verified: row.try_get("receipt_status_verified")?,
        reconcile_query: row.try_get("reconcile_query")?,
        deletion_reported_basis: row.try_get("deletion_reported_basis")?,
        verified_at: row.try_get("verified_at")?,
        notes: row.try_get("notes")?,
    })
}

pub async fn resolve_disposition(
    pool: &PgPool,
    disposition: NewDisposition,
) -> Result<DispositionOutcome, LedgerError> {
    let reason = disposition.reason.trim();
    if reason.is_empty() || reason.chars().count() > MAX_REASON_CHARS {
        return Err(LedgerError::invalid(
            "reason",
            "integration.invalid_reason",
            "reason must be 1..=500 nonblank characters",
        ));
    }
    let actor = disposition.actor.trim();
    if actor.is_empty() || actor.chars().count() > MAX_ACTOR_CHARS {
        return Err(LedgerError::invalid(
            "actor",
            "integration.invalid_actor",
            "actor must be nonblank and at most 255 characters",
        ));
    }
    let batch_ref =
        validate_disposition_scope(disposition.scope, disposition.batch_ref.as_deref())?;
    let new_status = disposition.disposition.target_status();

    let mut tx = pool.begin().await?;
    let select_sql = format!(
        "SELECT {INTENT_COLUMNS} FROM integration.side_effects \
         WHERE side_effect_id = $1 FOR UPDATE"
    );
    let original = sqlx::query(&select_sql)
        .bind(disposition.side_effect_id)
        .fetch_optional(&mut *tx)
        .await?;
    let Some(row) = original else {
        tx.rollback().await?;
        return Err(LedgerError::NotFound {
            side_effect_id: disposition.side_effect_id,
        });
    };
    let original = intent_from_row(&row)?;
    if let Err(error) = original.status.validate_transition(new_status) {
        tx.rollback().await?;
        return Err(error);
    }

    let updated = sqlx::query(
        "UPDATE integration.side_effects \
         SET status = $2, lease_id = NULL, lease_until = NULL, updated_at = now() \
         WHERE side_effect_id = $1 AND status = $3",
    )
    .bind(disposition.side_effect_id)
    .bind(new_status.as_str())
    .bind(original.status.as_str())
    .execute(&mut *tx)
    .await?;
    if updated.rows_affected() != 1 {
        tx.rollback().await?;
        return Err(LedgerError::InvalidTransition {
            from: original.status,
            to: new_status,
        });
    }

    let replay_side_effect_id =
        if matches!(disposition.disposition, DispositionAction::ResendNewIntent) {
            let replay_id = Uuid::now_v7();
            let dedupe_key = replay_dedupe_key(&original.dedupe_key, replay_id);
            let idempotency_key = IdempotencyKey::derive(&original.provider_key, &dedupe_key);
            let inserted: (Uuid,) = sqlx::query_as(
                "INSERT INTO integration.side_effects \
             (side_effect_id, kind, provider_key, connection_id, channel, subject_ref, \
              dedupe_key, idempotency_key, payload_ref, payload_sha256, due_at, max_attempts, \
              replay_of) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, now(), $11, $12) \
             RETURNING side_effect_id",
            )
            .bind(replay_id)
            .bind(original.kind.as_str())
            .bind(&original.provider_key)
            .bind(original.connection_id)
            .bind(original.channel.as_deref())
            .bind(original.subject_ref.as_deref())
            .bind(&dedupe_key)
            .bind(&idempotency_key.0)
            .bind(&original.payload_ref)
            .bind(&original.payload_sha256)
            .bind(original.max_attempts)
            .bind(original.side_effect_id)
            .fetch_one(&mut *tx)
            .await?;
            Some(inserted.0)
        } else {
            None
        };

    let (audit_seq, _) = crate::security::append_audit(
        &mut tx,
        &crate::security::NewAudit {
            event_type: "integration.disposition".to_string(),
            actor_type: actor_type(actor).to_string(),
            actor_id: Some(actor.to_string()),
            subject_type: Some("side_effect".to_string()),
            subject_id: Some(disposition.side_effect_id.to_string()),
            payload: json!({
                "disposition": disposition.disposition.as_str(),
                "reason": reason,
                "original_status": original.status.as_str(),
                "new_status": new_status.as_str(),
                "scope": disposition.scope.as_str(),
                "batch_ref": batch_ref,
                "replay_side_effect_id": replay_side_effect_id.map(|id| id.to_string()),
            }),
        },
    )
    .await
    .map_err(|error| match error {
        crate::StorageError::Db(error) => LedgerError::from(error),
        _ => LedgerError::Conflict,
    })?;

    sqlx::query(
        "INSERT INTO integration.dispositions \
         (side_effect_id, disposition, reason, actor, original_status, new_status, scope, \
          batch_ref, replay_side_effect_id, audit_seq) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
    )
    .bind(disposition.side_effect_id)
    .bind(disposition.disposition.as_str())
    .bind(reason)
    .bind(actor)
    .bind(original.status.as_str())
    .bind(new_status.as_str())
    .bind(disposition.scope.as_str())
    .bind(batch_ref.as_deref())
    .bind(replay_side_effect_id)
    .bind(audit_seq)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(DispositionOutcome {
        side_effect_id: disposition.side_effect_id,
        original_status: original.status,
        new_status,
        replay_side_effect_id,
        audit_seq,
    })
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn actor_type(actor: &str) -> &'static str {
    if actor.starts_with("user:") {
        "user"
    } else if actor.starts_with("api_key:") {
        "api_key"
    } else {
        "system"
    }
}

fn validate_disposition_scope(
    scope: DispositionScope,
    batch_ref: Option<&str>,
) -> Result<Option<String>, LedgerError> {
    match scope {
        DispositionScope::Intent => {
            if batch_ref.is_some_and(|value| !value.trim().is_empty()) {
                return Err(LedgerError::invalid(
                    "scope",
                    "integration.invalid_scope",
                    "intent scope must not carry batch_ref",
                ));
            }
            Ok(None)
        }
        DispositionScope::Batch => match batch_ref {
            Some(value)
                if !value.trim().is_empty()
                    && value.trim().chars().count() <= MAX_BATCH_REF_CHARS =>
            {
                Ok(Some(value.trim().to_string()))
            }
            _ => Err(LedgerError::invalid(
                "scope",
                "integration.invalid_scope",
                "batch scope requires batch_ref of 1..=255 nonblank characters",
            )),
        },
    }
}

fn validate_provider(value: &str) -> Result<(), LedgerError> {
    let trimmed = value.trim();
    if trimmed.is_empty() || trimmed.chars().count() > MAX_PROVIDER_CHARS {
        return Err(LedgerError::invalid(
            "provider_key",
            "integration.invalid_provider",
            "provider_key must be 1..=100 nonblank characters",
        ));
    }
    Ok(())
}

fn validate_channel(value: Option<&str>) -> Result<(), LedgerError> {
    const CHANNELS: &[&str] = &["email", "sms", "push", "in_app", "webhook", "connector"];
    if let Some(channel) = value {
        if !CHANNELS.contains(&channel) {
            return Err(LedgerError::invalid(
                "channel",
                "integration.invalid_channel",
                "channel must be email, sms, push, in_app, webhook, or connector",
            ));
        }
    }
    Ok(())
}

fn validate_dedupe_key(value: &str) -> Result<(), LedgerError> {
    let trimmed = value.trim();
    if trimmed.is_empty() || trimmed.chars().count() > MAX_DEDUPE_KEY_CHARS {
        return Err(LedgerError::invalid(
            "dedupe_key",
            "integration.invalid_dedupe_key",
            "dedupe_key must be 1..=255 nonblank characters",
        ));
    }
    Ok(())
}

fn validate_idempotency_key(value: &str) -> Result<(), LedgerError> {
    if value.trim().is_empty() || value.chars().count() > 255 {
        return Err(LedgerError::invalid(
            "idempotency_key",
            "integration.invalid_idempotency_key",
            "idempotency_key must be 1..=255 characters",
        ));
    }
    Ok(())
}

fn validate_max_attempts(max_attempts: i32) -> Result<(), LedgerError> {
    if !(1..=MAX_ATTEMPTS_LIMIT).contains(&max_attempts) {
        return Err(LedgerError::invalid(
            "max_attempts",
            "integration.invalid_max_attempts",
            format!("max_attempts must be between 1 and {MAX_ATTEMPTS_LIMIT}"),
        ));
    }
    Ok(())
}

fn validate_batch_size(limit: usize) -> Result<(), LedgerError> {
    if limit == 0 || limit > MAX_BATCH_SIZE {
        return Err(LedgerError::invalid(
            "limit",
            "integration.invalid_batch_size",
            format!("limit must be between 1 and {MAX_BATCH_SIZE}"),
        ));
    }
    Ok(())
}

fn validate_lease_ttl(ttl: Duration) -> Result<i64, LedgerError> {
    if ttl.is_zero() || ttl > MAX_LEASE_TTL {
        return Err(LedgerError::invalid(
            "lease_ttl",
            "integration.invalid_lease_ttl",
            "lease_ttl must be greater than zero and at most 24 hours",
        ));
    }
    i64::try_from(ttl.as_millis()).map_err(|_| {
        LedgerError::invalid(
            "lease_ttl",
            "integration.invalid_lease_ttl",
            "duration overflow",
        )
    })
}

async fn payload_fingerprint(
    conn: &mut PgConnection,
    payload: &Value,
) -> Result<(Vec<u8>, i64), LedgerError> {
    if !payload.is_object() {
        return Err(LedgerError::invalid(
            "payload_ref",
            "integration.invalid_payload_size",
            "payload_ref must be a JSON object",
        ));
    }
    let row: (Vec<u8>, i64) = sqlx::query_as(
        "SELECT sha256(convert_to(($1::jsonb)::text, 'UTF8')), \
                octet_length(($1::jsonb)::text)::bigint",
    )
    .bind(payload)
    .fetch_one(&mut *conn)
    .await?;
    Ok(row)
}

async fn validate_receipt_payload(
    conn: &mut PgConnection,
    payload: &Value,
) -> Result<(), LedgerError> {
    if !payload.is_object() {
        return Err(LedgerError::invalid(
            "payload",
            "integration.invalid_payload_size",
            "receipt payload must be a JSON object",
        ));
    }
    let bytes: i64 = sqlx::query_scalar("SELECT octet_length(($1::jsonb)::text)::bigint")
        .bind(payload)
        .fetch_one(&mut *conn)
        .await?;
    if bytes > MAX_RECEIPT_PAYLOAD_BYTES as i64 {
        return Err(LedgerError::invalid(
            "payload",
            "integration.invalid_payload_size",
            format!(
                "receipt payload is {bytes} bytes as jsonb text; limit is {MAX_RECEIPT_PAYLOAD_BYTES}"
            ),
        ));
    }
    Ok(())
}

fn truncate_text(value: Option<&str>, max_bytes: usize) -> Option<String> {
    let text = value?;
    if text.len() <= max_bytes {
        return Some(text.to_string());
    }
    let mut end = max_bytes;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    Some(text[..end].to_string())
}

fn replay_dedupe_key(original: &str, replay_id: Uuid) -> String {
    let suffix = format!(":replay:{replay_id}");
    let max_prefix = MAX_DEDUPE_KEY_CHARS.saturating_sub(suffix.chars().count());
    let prefix: String = original.chars().take(max_prefix).collect();
    format!("{prefix}{suffix}")
}

fn intent_from_row(row: &PgRow) -> Result<SideEffectIntent, LedgerError> {
    let kind: String = row.try_get("kind")?;
    let status: String = row.try_get("status")?;
    let idempotency_key: String = row.try_get("idempotency_key")?;
    Ok(SideEffectIntent {
        side_effect_id: row.try_get("side_effect_id")?,
        kind: SideEffectKind::parse(&kind)?,
        provider_key: row.try_get("provider_key")?,
        connection_id: row.try_get("connection_id")?,
        channel: row.try_get("channel")?,
        subject_ref: row.try_get("subject_ref")?,
        dedupe_key: row.try_get("dedupe_key")?,
        idempotency_key: IdempotencyKey(idempotency_key),
        payload_ref: row.try_get("payload_ref")?,
        payload_sha256: row.try_get("payload_sha256")?,
        status: SideEffectStatus::parse(&status)?,
        due_at: row.try_get("due_at")?,
        attempts: row.try_get("attempts")?,
        max_attempts: row.try_get("max_attempts")?,
        lease_id: row.try_get("lease_id")?,
        lease_until: row.try_get("lease_until")?,
        fencing_token: row.try_get("fencing_token")?,
        replay_of: row.try_get("replay_of")?,
        last_error: row.try_get("last_error")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

fn receipt_from_row(row: &PgRow) -> Result<SideEffectReceipt, LedgerError> {
    let status: String = row.try_get("status")?;
    Ok(SideEffectReceipt {
        receipt_id: row.try_get("receipt_id")?,
        side_effect_id: row.try_get("side_effect_id")?,
        attempt_id: row.try_get("attempt_id")?,
        provider_key: row.try_get("provider_key")?,
        provider_receipt_id: row.try_get("provider_receipt_id")?,
        status: ReceiptStatus::parse(&status)?,
        verified: row.try_get("verified")?,
        occurred_at: row.try_get("occurred_at")?,
        payload: row.try_get("payload")?,
        received_at: row.try_get("received_at")?,
    })
}
