//! Unified side-effect ledger repository (INT-001, ADR-013).
//!
//! Durable intent / attempt / receipt / disposition persistence with explicit
//! state transitions, DUR-001 style leases + fencing tokens, idempotency
//! conflict detection, claim-check/redaction at the persistence boundary, and
//! conservative unknown-outcome handling. All SQL for the ledger lives here;
//! callers pass an open connection or pool. Deployment scope follows ADR-019:
//! one organization per database/deployment, expressed by an explicit
//! [`DeploymentContext`] guard at the runtime boundary (no tenant_id/RLS).

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::postgres::{PgPool, PgRow};
use sqlx::{Acquire, PgConnection, Row};
use uuid::Uuid;

use crate::durable::{
    ClaimedTask, Completion, FailOutcome, Failure, Lease, NewTask, RuntimeConfig, RuntimeError,
    TaskQueue,
};

pub use crate::redaction::{redact_identifier, redact_json, redact_text, validate_payload_ref};

pub const MAX_PAYLOAD_BYTES: usize = 65_536;
pub const MAX_RECEIPT_PAYLOAD_BYTES: usize = 32_768;
pub const MAX_ERROR_BYTES: usize = 2_048;
pub const MAX_RESPONSE_EXCERPT_BYTES: usize = 2_048;
pub const MAX_DEDUPE_KEY_CHARS: usize = 255;
pub const MAX_PROVIDER_CHARS: usize = 100;
pub const MAX_REASON_CHARS: usize = 500;
pub const MAX_SUBJECT_REF_CHARS: usize = 255;
pub const MAX_ACTOR_CHARS: usize = 255;
pub const MAX_BATCH_REF_CHARS: usize = 255;
pub const MAX_BATCH_SIZE: usize = 1_000;
pub const MAX_LEASE_TTL: Duration = Duration::from_secs(24 * 60 * 60);
pub const DEFAULT_MAX_ATTEMPTS: i32 = 8;
pub const MAX_ATTEMPTS_LIMIT: i32 = 50;
pub const MAX_REPLAY_DEPTH: i32 = 3;
pub const MAX_CORRELATION_CHARS: usize = 255;

const INTENT_COLUMNS: &str = "side_effect_id, kind, provider_key, connection_id, channel, \
    subject_ref, dedupe_key, idempotency_key, payload_ref, payload_sha256, status, due_at, \
    attempts, dispatch_attempts, max_attempts, lease_id, lease_until, fencing_token, task_id, \
    replay_of, replay_depth, correlation_id, last_error, accepted_at, processed_at, created_at, \
    updated_at";

const TASK_KIND_PREFIX: &str = "integration.dispatch:";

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
    #[error("disposition {action:?} is not allowed from {original_status:?}")]
    DispositionNotAllowed {
        action: DispositionAction,
        original_status: SideEffectStatus,
    },
    #[error("actor is not authorized to resolve side-effect dispositions")]
    UnauthorizedActor,
    #[error("replay chain limit reached for side effect {side_effect_id}")]
    ReplayLimit { side_effect_id: Uuid },
    #[error("receipt conflict for provider {provider_key}")]
    ReceiptConflict {
        provider_key: String,
        provider_receipt_id: Option<String>,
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
            LedgerError::DispositionNotAllowed { .. } => "integration.invalid_disposition",
            LedgerError::UnauthorizedActor => "integration.unauthorized_actor",
            LedgerError::ReplayLimit { .. } => "integration.replay_limit",
            LedgerError::ReceiptConflict { .. } => "integration.receipt_conflict",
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
            | LedgerError::DispositionNotAllowed { .. }
            | LedgerError::UnauthorizedActor
            | LedgerError::ReplayLimit { .. }
            | LedgerError::ReceiptConflict { .. }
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

/// Explicit deployment/organization boundary per ADR-019. The database itself
/// is the tenant boundary (one organization per database/deployment); this
/// context makes that boundary explicit to runtime entry points instead of
/// pretending a tenant_id/RLS column exists.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeploymentContext {
    organization_ref: String,
    deployment_ref: String,
}

impl DeploymentContext {
    pub fn new(
        organization_ref: impl Into<String>,
        deployment_ref: impl Into<String>,
    ) -> Result<Self, LedgerError> {
        let organization = normalize_context_part("organization_ref", organization_ref.into())?;
        let deployment = normalize_context_part("deployment_ref", deployment_ref.into())?;
        Ok(Self {
            organization_ref: organization,
            deployment_ref: deployment,
        })
    }

    pub fn organization_ref(&self) -> &str {
        &self.organization_ref
    }

    pub fn deployment_ref(&self) -> &str {
        &self.deployment_ref
    }

    pub fn guard(&self) -> Result<DeploymentGuard<'_>, LedgerError> {
        if self.organization_ref.trim().is_empty() || self.deployment_ref.trim().is_empty() {
            return Err(LedgerError::invalid(
                "deployment_context",
                "integration.invalid_deployment_context",
                "deployment context requires nonblank organization_ref and deployment_ref",
            ));
        }
        Ok(DeploymentGuard { context: self })
    }
}

impl Default for DeploymentContext {
    fn default() -> Self {
        Self {
            organization_ref: "default-organization".to_string(),
            deployment_ref: "default-deployment".to_string(),
        }
    }
}

/// Validated deployment guard returned by [`DeploymentContext::guard`].
#[derive(Debug, Clone, Copy)]
pub struct DeploymentGuard<'a> {
    context: &'a DeploymentContext,
}

impl DeploymentGuard<'_> {
    pub fn organization_ref(&self) -> &str {
        self.context.organization_ref()
    }

    pub fn deployment_ref(&self) -> &str {
        self.context.deployment_ref()
    }
}

fn normalize_context_part(field: &'static str, value: String) -> Result<String, LedgerError> {
    let trimmed = value.trim();
    if trimmed.is_empty() || trimmed.chars().count() > MAX_CORRELATION_CHARS {
        return Err(LedgerError::invalid(
            field,
            "integration.invalid_deployment_context",
            format!("{field} must be 1..={MAX_CORRELATION_CHARS} nonblank characters"),
        ));
    }
    Ok(trimmed.to_string())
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

/// Central transition matrix. Migration 0023's SQL trigger mirrors these
/// exact edges; `transition_matrix_is_explicit_and_rejects_invalid_transitions`
/// and the SQL trigger test keep them aligned.
pub const ALLOWED_TRANSITIONS: &[(SideEffectStatus, SideEffectStatus)] = &[
    (SideEffectStatus::Pending, SideEffectStatus::Claimed),
    (SideEffectStatus::Pending, SideEffectStatus::Cancelled),
    (SideEffectStatus::Pending, SideEffectStatus::Processed),
    (SideEffectStatus::Claimed, SideEffectStatus::InFlight),
    (SideEffectStatus::Claimed, SideEffectStatus::Pending),
    (SideEffectStatus::Claimed, SideEffectStatus::Failed),
    (SideEffectStatus::Claimed, SideEffectStatus::Processed),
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
    (SideEffectStatus::Failed, SideEffectStatus::Processed),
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
    ExpiredBeforeDispatch,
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
            AttemptOutcome::ExpiredBeforeDispatch => "expired_before_dispatch",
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
            "expired_before_dispatch" => Ok(AttemptOutcome::ExpiredBeforeDispatch),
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
    pub task_id: i64,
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
    pub correlation_id: Option<String>,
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
    pub dispatch_attempts: i32,
    pub max_attempts: i32,
    pub lease_id: Option<Uuid>,
    pub lease_until: Option<DateTime<Utc>>,
    pub fencing_token: i64,
    pub task_id: Option<i64>,
    pub replay_of: Option<Uuid>,
    pub replay_depth: i32,
    pub correlation_id: Option<String>,
    pub last_error: Option<String>,
    pub accepted_at: Option<DateTime<Utc>>,
    pub processed_at: Option<DateTime<Utc>>,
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
    pub correlation_id: Option<String>,
    pub payload_ref: Value,
    pub lease_id: Option<Uuid>,
    pub fencing_token: i64,
    pub task_id: Option<i64>,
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
    pub processed: u64,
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
    Linked(SideEffectReceipt),
}

impl ReceiptOutcome {
    pub fn receipt(&self) -> &SideEffectReceipt {
        match self {
            ReceiptOutcome::Inserted(receipt)
            | ReceiptOutcome::Duplicate(receipt)
            | ReceiptOutcome::Linked(receipt) => receipt,
        }
    }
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

    /// Action/original-status eligibility matching
    /// `dispositions_action_original_status` in migration 0023.
    pub fn allows_original_status(self, status: SideEffectStatus) -> bool {
        match self {
            DispositionAction::AcceptRisk | DispositionAction::MarkDelivered => {
                matches!(
                    status,
                    SideEffectStatus::Unknown | SideEffectStatus::NeedsReview
                )
            }
            DispositionAction::ResendNewIntent | DispositionAction::Discard => matches!(
                status,
                SideEffectStatus::Unknown
                    | SideEffectStatus::NeedsReview
                    | SideEffectStatus::Failed
            ),
        }
    }

    pub fn validate_original_status(self, status: SideEffectStatus) -> Result<(), LedgerError> {
        if self.allows_original_status(status) {
            Ok(())
        } else {
            Err(LedgerError::DispositionNotAllowed {
                action: self,
                original_status: status,
            })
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
pub struct NewDispositionBatch {
    pub side_effect_ids: Vec<Uuid>,
    pub disposition: DispositionAction,
    pub actor: String,
    pub reason: String,
    pub batch_ref: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispositionOutcome {
    pub side_effect_id: Uuid,
    pub original_status: SideEffectStatus,
    pub new_status: SideEffectStatus,
    pub replay_side_effect_id: Option<Uuid>,
    pub audit_seq: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchDispositionOutcome {
    pub batch_ref: String,
    pub outcomes: Vec<DispositionOutcome>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CleanupReport {
    pub side_effects_deleted: u64,
    pub receipts_deleted: u64,
}

/// Longest backoff/retry-after delay honoring Retry-After up to 24h.
pub fn retry_delay_secs(attempts: i32, retry_after_secs: Option<u64>) -> u64 {
    let exponent = attempts.max(1).clamp(1, 6) as u32;
    let base = 4_u64.saturating_pow(exponent).min(3_600);
    let honor = retry_after_secs.map_or(0, |seconds| seconds.min(86_400));
    base.max(honor)
}

/// Exponential backoff with deterministic ±10% jitter seeded by ledger ids.
/// Retry-After is a hard floor; the total delay is capped at 24h.
pub fn retry_delay_with_jitter(attempts: i32, retry_after_secs: Option<u64>, seed: &str) -> f64 {
    let exponent = attempts.max(1).clamp(1, 6) as u32;
    let base = 4_u64.saturating_pow(exponent).min(3_600) as f64;
    let digest = Sha256::digest(seed.as_bytes());
    let mut bytes = [0_u8; 8];
    bytes.copy_from_slice(&digest[..8]);
    let sample = u64::from_be_bytes(bytes) % 200_001;
    let factor = 0.9 + (sample as f64 / 1_000_000.0);
    let honor = retry_after_secs.map_or(0.0, |seconds| seconds.min(86_400) as f64);
    (base * factor).max(honor).min(86_400.0)
}

// ---------------------------------------------------------------------------
// DUR-001 dispatch task helpers
// ---------------------------------------------------------------------------

fn dispatch_kind(provider_key: &str) -> String {
    format!("{TASK_KIND_PREFIX}{provider_key}")
}

fn dispatch_payload(side_effect_id: Uuid) -> Value {
    json!({ "side_effect_id": side_effect_id.to_string() })
}

fn payload_links_side_effect(payload: &Value, side_effect_id: Uuid) -> bool {
    payload
        .get("side_effect_id")
        .and_then(Value::as_str)
        .and_then(|value| Uuid::parse_str(value).ok())
        == Some(side_effect_id)
}

fn dispatch_queue() -> Result<TaskQueue, LedgerError> {
    let config = RuntimeConfig {
        max_batch: crate::durable::MAX_BATCH_SIZE,
        default_max_attempts: crate::durable::MAX_ATTEMPTS_LIMIT,
        max_payload_bytes: crate::durable::DEFAULT_MAX_PAYLOAD_BYTES,
        max_lease_ttl: crate::durable::MAX_LEASE_TTL,
        ..RuntimeConfig::default()
    };
    TaskQueue::new(config).map_err(|error| map_runtime_error(error, Uuid::nil()))
}

fn map_runtime_error(error: RuntimeError, side_effect_id: Uuid) -> LedgerError {
    match error {
        RuntimeError::Db { retryable } => LedgerError::Db { retryable },
        RuntimeError::InvalidInput {
            field,
            code,
            detail,
        } => LedgerError::InvalidInput {
            field,
            code,
            detail,
        },
        RuntimeError::StaleLease { .. } => LedgerError::StaleLease { side_effect_id },
        RuntimeError::Conflict { .. }
        | RuntimeError::CheckpointMissing { .. }
        | RuntimeError::CheckpointConflict { .. } => LedgerError::Conflict,
    }
}

fn fence_lease(fence: &Fence) -> Lease {
    Lease {
        task_id: fence.task_id,
        lease_id: fence.lease_id,
        fencing_token: fence.fencing_token,
    }
}

/// Create or synchronize the authoritative DUR-001 dispatch task for a side
/// effect. The caller must already hold the side-effect row lock. Terminal or
/// orphaned tasks are re-armed; pending tasks sync their schedule; claimed
/// tasks are only re-armed when the caller explicitly owns stale reclaim.
async fn ensure_dispatch_task(
    conn: &mut PgConnection,
    queue: &TaskQueue,
    side_effect_id: Uuid,
    provider_key: &str,
    due_at: DateTime<Utc>,
    base_token: i64,
    rearm_claimed: bool,
) -> Result<(i64, i64), LedgerError> {
    let kind = dispatch_kind(provider_key);
    let task = NewTask::new(kind, dispatch_payload(side_effect_id))
        .dedupe_key(format!("side_effect:{side_effect_id}"))
        .due_at(due_at)
        .max_attempts(crate::durable::MAX_ATTEMPTS_LIMIT);
    let outcome = queue
        .enqueue(&mut *conn, task)
        .await
        .map_err(|error| map_runtime_error(error, side_effect_id))?;
    let task_id = outcome.id();
    let task: Option<(String, i64)> =
        sqlx::query_as("SELECT status, fencing_token FROM ops.tasks WHERE id = $1 FOR UPDATE")
            .bind(task_id)
            .fetch_optional(&mut *conn)
            .await?;
    let Some((status, task_token)) = task else {
        return Err(LedgerError::Conflict);
    };
    let task_token = if matches!(status.as_str(), "done" | "cancelled" | "dead")
        || (rearm_claimed && status == "claimed")
    {
        sqlx::query_scalar(
            "UPDATE ops.tasks \
                SET status = 'pending', attempts = 0, due_at = $2, \
                    lease_id = NULL, lease_until = NULL, last_error = NULL, \
                    fencing_token = GREATEST(fencing_token, $3::bigint) + 1, \
                    updated_at = now() \
              WHERE id = $1 RETURNING fencing_token",
        )
        .bind(task_id)
        .bind(due_at)
        .bind(base_token)
        .fetch_one(&mut *conn)
        .await?
    } else if status == "pending" {
        sqlx::query_scalar(
            "UPDATE ops.tasks \
                SET due_at = $2, \
                    fencing_token = GREATEST(fencing_token, $3::bigint), \
                    updated_at = now() \
              WHERE id = $1 RETURNING fencing_token",
        )
        .bind(task_id)
        .bind(due_at)
        .bind(base_token)
        .fetch_one(&mut *conn)
        .await?
    } else {
        task_token
    };
    let side_token: i64 = sqlx::query_scalar(
        "UPDATE integration.side_effects \
            SET task_id = $1, \
                fencing_token = GREATEST(fencing_token, $2::bigint), \
                updated_at = now() \
          WHERE side_effect_id = $3 RETURNING fencing_token",
    )
    .bind(task_id)
    .bind(task_token)
    .bind(side_effect_id)
    .fetch_one(&mut *conn)
    .await?;
    Ok((task_id, side_token))
}

// ---------------------------------------------------------------------------
// Repository operations
// ---------------------------------------------------------------------------

pub async fn create_intent(
    conn: &mut PgConnection,
    intent: NewIntent,
) -> Result<CreateOutcome, LedgerError> {
    let provider_key = validate_provider(&intent.provider_key)?;
    validate_channel(intent.channel.as_deref())?;
    validate_dedupe_key(&intent.dedupe_key)?;
    validate_idempotency_key(&intent.idempotency_key.0)?;
    let max_attempts = intent.max_attempts.unwrap_or(DEFAULT_MAX_ATTEMPTS);
    validate_max_attempts(max_attempts)?;
    validate_payload_ref(&intent.payload_ref).map_err(|detail| {
        LedgerError::invalid("payload_ref", "integration.sensitive_payload", detail)
    })?;
    let subject_ref = normalize_subject_ref(intent.subject_ref.as_deref())?;
    let correlation_id = normalize_correlation_id(intent.correlation_id.as_deref())?;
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

    let queue = dispatch_queue()?;
    let mut tx = conn.begin().await?;
    let insert_sql = format!(
        "INSERT INTO integration.side_effects \
         (kind, provider_key, connection_id, channel, subject_ref, dedupe_key, \
          idempotency_key, payload_ref, payload_sha256, due_at, max_attempts, replay_of, \
          correlation_id) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, COALESCE($10, now()), $11, $12, $13) \
         ON CONFLICT DO NOTHING RETURNING {INTENT_COLUMNS}"
    );
    let inserted: Option<PgRow> = sqlx::query(&insert_sql)
        .bind(intent.kind.as_str())
        .bind(&provider_key)
        .bind(intent.connection_id)
        .bind(intent.channel.as_deref())
        .bind(subject_ref.as_deref())
        .bind(&intent.dedupe_key)
        .bind(&intent.idempotency_key.0)
        .bind(&intent.payload_ref)
        .bind(&payload_sha256)
        .bind(intent.due_at)
        .bind(max_attempts)
        .bind(intent.replay_of)
        .bind(correlation_id.as_deref())
        .fetch_optional(&mut *tx)
        .await?;
    if let Some(row) = inserted {
        let created = intent_from_row(&row)?;
        ensure_dispatch_task(
            &mut *tx,
            &queue,
            created.side_effect_id,
            &provider_key,
            created.due_at,
            0,
            false,
        )
        .await?;
        let refreshed_sql = format!(
            "SELECT {INTENT_COLUMNS} FROM integration.side_effects WHERE side_effect_id = $1"
        );
        let refreshed = sqlx::query(&refreshed_sql)
            .bind(created.side_effect_id)
            .fetch_one(&mut *tx)
            .await?;
        let created = intent_from_row(&refreshed)?;
        tx.commit().await?;
        return Ok(CreateOutcome::Created(created));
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
        .fetch_optional(&mut *tx)
        .await?;
    let Some(row) = existing else {
        return Err(LedgerError::Conflict);
    };
    let existing = intent_from_row(&row)?;
    if existing.payload_sha256 != payload_sha256 {
        return Err(LedgerError::IdempotencyConflict);
    }
    tx.commit().await?;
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

/// Latest attempt id for an intent, used to link provider reconciliation
/// receipts without duplicating ledger SQL in the engine runtime.
pub async fn latest_attempt_id(
    conn: &mut PgConnection,
    side_effect_id: Uuid,
) -> Result<Option<Uuid>, LedgerError> {
    let attempt_id = sqlx::query_scalar(
        "SELECT attempt_id FROM integration.attempts \
         WHERE side_effect_id = $1 ORDER BY attempt_no DESC LIMIT 1",
    )
    .bind(side_effect_id)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(attempt_id)
}

pub async fn list_recovery_queue(
    conn: &mut PgConnection,
    limit: usize,
) -> Result<Vec<SideEffectIntent>, LedgerError> {
    list_intents_by_status(conn, &["unknown", "needs_review"], limit).await
}

pub async fn list_unknown_intents(
    conn: &mut PgConnection,
    limit: usize,
) -> Result<Vec<SideEffectIntent>, LedgerError> {
    list_intents_by_status(conn, &["unknown"], limit).await
}

pub async fn list_intents_by_status(
    conn: &mut PgConnection,
    statuses: &[&str],
    limit: usize,
) -> Result<Vec<SideEffectIntent>, LedgerError> {
    list_intents_by_status_inner(conn, None, statuses, limit).await
}

/// Provider-scoped recovery listing used by runtime ticks to classify
/// ambiguous outcomes without touching other providers' work.
pub async fn list_intents_by_status_for_provider(
    conn: &mut PgConnection,
    provider_key: &str,
    statuses: &[&str],
    limit: usize,
) -> Result<Vec<SideEffectIntent>, LedgerError> {
    let provider_key = validate_provider(provider_key)?;
    list_intents_by_status_inner(conn, Some(&provider_key), statuses, limit).await
}

async fn list_intents_by_status_inner(
    conn: &mut PgConnection,
    provider_key: Option<&str>,
    statuses: &[&str],
    limit: usize,
) -> Result<Vec<SideEffectIntent>, LedgerError> {
    validate_batch_size(limit)?;
    if statuses.is_empty() {
        return Ok(Vec::new());
    }
    let limit = i64::try_from(limit)
        .map_err(|_| LedgerError::invalid("limit", "integration.invalid_batch_size", "overflow"))?;
    let statuses: Vec<String> = statuses.iter().map(|s| (*s).to_string()).collect();
    let sql = format!(
        "SELECT {INTENT_COLUMNS} FROM integration.side_effects \
         WHERE status = ANY($1) AND ($3::text IS NULL OR provider_key = $3) \
         ORDER BY updated_at, side_effect_id LIMIT $2"
    );
    let rows = sqlx::query(&sql)
        .bind(&statuses)
        .bind(limit)
        .bind(provider_key)
        .fetch_all(&mut *conn)
        .await?;
    rows.iter().map(intent_from_row).collect()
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
    let provider_key = validate_provider(provider_key)?;
    claim_due_inner(conn, Some(&provider_key), limit, lease_ttl).await
}

async fn claim_due_inner(
    conn: &mut PgConnection,
    provider_key: Option<&str>,
    limit: usize,
    lease_ttl: Duration,
) -> Result<Vec<ClaimedIntent>, LedgerError> {
    validate_batch_size(limit)?;
    validate_lease_ttl(lease_ttl)?;
    let limit = i64::try_from(limit)
        .map_err(|_| LedgerError::invalid("limit", "integration.invalid_batch_size", "overflow"))?;
    let queue = dispatch_queue()?;
    struct Candidate {
        intent: SideEffectIntent,
        task_id: i64,
    }
    let mut tx = conn.begin().await?;
    let select_sql = format!(
        "SELECT {INTENT_COLUMNS} FROM integration.side_effects s \
          WHERE s.status = 'pending' AND s.due_at <= now() \
            AND s.dispatch_attempts < s.max_attempts \
            AND ($1::text IS NULL OR s.provider_key = $1) \
          ORDER BY s.due_at, s.side_effect_id \
          FOR UPDATE OF s SKIP LOCKED \
          LIMIT $2"
    );
    let rows = sqlx::query(&select_sql)
        .bind(provider_key)
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;
    let selected: Vec<SideEffectIntent> = rows.iter().map(intent_from_row).collect::<Result<_, _>>()?;
    let mut by_kind: BTreeMap<String, Vec<Candidate>> = BTreeMap::new();
    for intent in selected {
        let (task_id, _) = ensure_dispatch_task(
            &mut *tx,
            &queue,
            intent.side_effect_id,
            &intent.provider_key,
            intent.due_at,
            intent.fencing_token,
            false,
        )
        .await?;
        by_kind
            .entry(dispatch_kind(&intent.provider_key))
            .or_default()
            .push(Candidate { intent, task_id });
    }

    let mut claimed = Vec::new();
    for (kind, candidates) in by_kind {
        let task_ids: Vec<i64> = candidates.iter().map(|candidate| candidate.task_id).collect();
        let claimed_tasks = queue
            .claim_selected(&mut *tx, &kind, lease_ttl, &task_ids)
            .await
            .map_err(|error| map_runtime_error(error, Uuid::nil()))?;
        let mut by_task: HashMap<i64, ClaimedTask> = claimed_tasks
            .into_iter()
            .map(|task| (task.lease.task_id, task))
            .collect();
        for candidate in candidates {
            let Some(task) = by_task.remove(&candidate.task_id) else {
                continue;
            };
            if task.kind != kind
                || !payload_links_side_effect(&task.payload, candidate.intent.side_effect_id)
            {
                continue;
            }
            let update_sql = format!(
                "UPDATE integration.side_effects \
                    SET status = 'claimed', lease_id = $2, lease_until = $3, \
                        fencing_token = $4, task_id = $5, attempts = attempts + 1, \
                        updated_at = now() \
                  WHERE side_effect_id = $1 AND status = 'pending' \
                  RETURNING {INTENT_COLUMNS}"
            );
            let row = sqlx::query(&update_sql)
                .bind(candidate.intent.side_effect_id)
                .bind(task.lease.lease_id)
                .bind(task.lease_until)
                .bind(task.lease.fencing_token)
                .bind(candidate.task_id)
                .fetch_optional(&mut *tx)
                .await?;
            let Some(row) = row else {
                continue;
            };
            let intent = intent_from_row(&row)?;
            let inserted: Option<(Uuid, DateTime<Utc>)> = sqlx::query_as(
                "INSERT INTO integration.attempts \
                     (side_effect_id, attempt_no, outcome, lease_id, fencing_token, task_id, \
                      request_fingerprint, idempotency_key, correlation_id) \
                 VALUES ($1, $2, 'dispatching', $3, $4, $5, \
                         sha256(convert_to($1::text || ':' || $2::text || ':' || \
                             encode($6, 'hex'), 'UTF8')), \
                         $7, $8) \
                 RETURNING attempt_id, started_at",
            )
            .bind(intent.side_effect_id)
            .bind(intent.attempts)
            .bind(task.lease.lease_id)
            .bind(task.lease.fencing_token)
            .bind(candidate.task_id)
            .bind(&intent.payload_sha256)
            .bind(&intent.idempotency_key.0)
            .bind(intent.correlation_id.as_deref())
            .fetch_optional(&mut *tx)
            .await?;
            let Some((attempt_id, started_at)) = inserted else {
                continue;
            };
            let lease_id = intent.lease_id.ok_or_else(|| {
                LedgerError::invalid(
                    "lease_id",
                    "integration.invalid_state",
                    "claimed intent missing lease",
                )
            })?;
            let logged_provider = redact_identifier(&intent.provider_key);
            let logged_correlation = intent
                .correlation_id
                .as_deref()
                .map(redact_identifier)
                .unwrap_or_default();
            tracing::debug!(
                side_effect_id = %intent.side_effect_id,
                attempt_id = %attempt_id,
                provider_key = logged_provider.as_str(),
                correlation_id = logged_correlation.as_str(),
                "claimed side-effect intent"
            );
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
                correlation_id: intent.correlation_id.clone(),
                payload_ref: intent.payload_ref.clone(),
                lease_id: Some(lease_id),
                fencing_token: intent.fencing_token,
                task_id: intent.task_id,
                started_at,
            };
            claimed.push(ClaimedIntent {
                fence: Fence {
                    side_effect_id: intent.side_effect_id,
                    attempt_id,
                    lease_id,
                    fencing_token: intent.fencing_token,
                    task_id: candidate.task_id,
                },
                intent,
                attempt,
            });
        }
    }
    claimed.sort_by(|a, b| {
        a.intent
            .due_at
            .cmp(&b.intent.due_at)
            .then_with(|| a.intent.side_effect_id.cmp(&b.intent.side_effect_id))
    });
    tx.commit().await?;
    Ok(claimed)
}

pub async fn mark_in_flight(conn: &mut PgConnection, fence: &Fence) -> Result<(), LedgerError> {
    SideEffectStatus::Claimed.validate_transition(SideEffectStatus::InFlight)?;
    let stale = || LedgerError::StaleLease {
        side_effect_id: fence.side_effect_id,
    };
    let mut tx = conn.begin().await?;
    let side_row: Option<(String, Option<Uuid>, i64, Option<i64>, i32, i32, String)> =
        sqlx::query_as(
            "SELECT status, lease_id, fencing_token, task_id, dispatch_attempts, max_attempts, \
                    provider_key \
               FROM integration.side_effects WHERE side_effect_id = $1 FOR UPDATE",
        )
        .bind(fence.side_effect_id)
        .fetch_optional(&mut *tx)
        .await?;
    let Some((side_status, side_lease, side_token, side_task_id, dispatch_attempts, max_attempts, provider_key)) =
        side_row
    else {
        return Err(stale());
    };
    if side_status != "claimed"
        || side_lease != Some(fence.lease_id)
        || side_token != fence.fencing_token
        || side_task_id != Some(fence.task_id)
        || dispatch_attempts >= max_attempts
    {
        return Err(stale());
    }
    let task_row: Option<(String, Option<Uuid>, i64, String, Value)> = sqlx::query_as(
        "SELECT status, lease_id, fencing_token, kind, payload \
           FROM ops.tasks WHERE id = $1 FOR UPDATE",
    )
    .bind(fence.task_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((task_status, task_lease, task_token, task_kind, task_payload)) = task_row else {
        return Err(stale());
    };
    if task_status != "claimed"
        || task_lease != Some(fence.lease_id)
        || task_token != fence.fencing_token
        || task_kind != dispatch_kind(&provider_key)
        || !payload_links_side_effect(&task_payload, fence.side_effect_id)
    {
        return Err(stale());
    }
    let attempt_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM integration.attempts \
          WHERE attempt_id = $1 AND side_effect_id = $2 AND lease_id = $3 \
            AND fencing_token = $4 AND task_id = $5 AND outcome = 'dispatching'",
    )
    .bind(fence.attempt_id)
    .bind(fence.side_effect_id)
    .bind(fence.lease_id)
    .bind(fence.fencing_token)
    .bind(fence.task_id)
    .fetch_one(&mut *tx)
    .await?;
    if attempt_count != 1 {
        return Err(stale());
    }
    let updated = sqlx::query(
        "UPDATE integration.side_effects \
            SET status = 'in_flight', \
                dispatch_attempts = dispatch_attempts + 1, \
                updated_at = now() \
          WHERE side_effect_id = $1 AND status = 'claimed'",
    )
    .bind(fence.side_effect_id)
    .execute(&mut *tx)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(stale());
    }
    tx.commit().await?;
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
    let receipt_payload = if receipt_status.is_some() {
        let redacted = redact_json(result.receipt_payload.as_ref().unwrap_or(&json!({})));
        validate_receipt_payload(conn, &redacted).await?;
        Some(redacted)
    } else {
        None
    };
    let provider_ref = result
        .provider_ref
        .as_deref()
        .map(redact_identifier)
        .map(|value| truncate_chars(&value, 255));
    let response_excerpt = result
        .response_excerpt
        .as_deref()
        .map(redact_text)
        .and_then(|value| truncate_text(Some(&value), MAX_RESPONSE_EXCERPT_BYTES));
    let result_error = match base_status {
        SideEffectStatus::Pending | SideEffectStatus::Failed | SideEffectStatus::Unknown => result
            .error
            .as_deref()
            .map(redact_text)
            .and_then(|value| truncate_text(Some(&value), MAX_ERROR_BYTES)),
        _ => None,
    };
    let error_code = result
        .error_code
        .as_deref()
        .map(redact_identifier)
        .map(|value| truncate_chars(&value, 100));
    let normal_attempt_outcome = result.outcome.attempt_outcome();
    let lease = fence_lease(fence);
    let stale = || LedgerError::StaleLease {
        side_effect_id: fence.side_effect_id,
    };
    let queue = dispatch_queue()?;
    let mut tx = conn.begin().await?;
    let side_row: Option<(String, String, Option<Uuid>, i64, Option<i64>, i32, i32)> =
        sqlx::query_as(
            "SELECT status, provider_key, lease_id, fencing_token, task_id, \
                    dispatch_attempts, max_attempts \
               FROM integration.side_effects WHERE side_effect_id = $1 FOR UPDATE",
        )
        .bind(fence.side_effect_id)
        .fetch_optional(&mut *tx)
        .await?;
    let Some((
        side_status,
        side_provider_key,
        side_lease,
        side_token,
        side_task_id,
        dispatch_attempts,
        max_attempts,
    )) = side_row
    else {
        return Err(stale());
    };
    if side_status != "in_flight"
        || side_lease != Some(fence.lease_id)
        || side_token != fence.fencing_token
        || side_task_id != Some(fence.task_id)
    {
        return Err(stale());
    }
    let task_row: Option<(String, Option<Uuid>, i64, String, Value)> = sqlx::query_as(
        "SELECT status, lease_id, fencing_token, kind, payload \
           FROM ops.tasks WHERE id = $1 FOR UPDATE",
    )
    .bind(fence.task_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((task_status, task_lease, task_token, task_kind, task_payload)) = task_row else {
        return Err(stale());
    };
    if task_status != "claimed"
        || task_lease != Some(fence.lease_id)
        || task_token != fence.fencing_token
        || task_kind != dispatch_kind(&side_provider_key)
        || !payload_links_side_effect(&task_payload, fence.side_effect_id)
    {
        return Err(stale());
    }
    let attempt_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM integration.attempts \
          WHERE attempt_id = $1 AND side_effect_id = $2 AND lease_id = $3 \
            AND fencing_token = $4 AND task_id = $5 AND outcome = 'dispatching'",
    )
    .bind(fence.attempt_id)
    .bind(fence.side_effect_id)
    .bind(fence.lease_id)
    .bind(fence.fencing_token)
    .bind(fence.task_id)
    .fetch_one(&mut *tx)
    .await?;
    if attempt_count != 1 {
        return Err(stale());
    }

    // A verified terminal receipt is authoritative evidence. Do not overwrite
    // it or persist a conflicting synchronous receipt from the attempt result.
    let verified_terminal_receipt_id: Option<Uuid> = sqlx::query_scalar(
        "SELECT receipt_id FROM integration.receipts \
         WHERE side_effect_id = $1 AND verified AND status IN ('processed', 'delivered') \
         ORDER BY occurred_at, receipt_id LIMIT 1 FOR UPDATE",
    )
    .bind(fence.side_effect_id)
    .fetch_optional(&mut *tx)
    .await?;

    let (status, attempt_outcome, receipt_id) =
        if let Some(verified_receipt_id) = verified_terminal_receipt_id {
            sqlx::query(
                "UPDATE integration.side_effects \
                    SET status = 'processed', lease_id = NULL, lease_until = NULL, \
                        last_error = NULL, updated_at = now() \
                  WHERE side_effect_id = $1",
            )
            .bind(fence.side_effect_id)
            .execute(&mut *tx)
            .await?;
            sqlx::query(
                "UPDATE integration.attempts \
                    SET outcome = 'processed', finished_at = now(), http_status = $2, \
                        provider_ref = $3, error_code = NULL, retryable = NULL, \
                        response_excerpt = $4 \
                  WHERE attempt_id = $1 AND outcome = 'dispatching'",
            )
            .bind(fence.attempt_id)
            .bind(result.http_status)
            .bind(provider_ref.as_deref())
            .bind(response_excerpt.as_deref())
            .execute(&mut *tx)
            .await?;
            queue
                .complete(&mut *tx, &lease, Completion::done())
                .await
                .map_err(|error| map_runtime_error(error, fence.side_effect_id))?;
            (
                SideEffectStatus::Processed,
                AttemptOutcome::Processed,
                Some(verified_receipt_id),
            )
        } else {
            let retryable_retry =
                base_status == SideEffectStatus::Pending && dispatch_attempts < max_attempts;
            let mut final_status = if base_status == SideEffectStatus::Pending
                && dispatch_attempts >= max_attempts
            {
                SideEffectStatus::Failed
            } else {
                base_status
            };
            let task_due = if retryable_retry {
                let delay = retry_delay_with_jitter(
                    dispatch_attempts,
                    result.retry_after_secs,
                    &format!("{}:{}", fence.side_effect_id, fence.attempt_id),
                );
                let not_before: DateTime<Utc> = sqlx::query_scalar(
                    "SELECT now() + make_interval(secs => $1::double precision)",
                )
                .bind(delay)
                .fetch_one(&mut *tx)
                .await?;
                match queue
                    .fail_not_before(
                        &mut *tx,
                        &lease,
                        Failure::transient("attempt failed retryably"),
                        Some(not_before),
                    )
                    .await
                    .map_err(|error| map_runtime_error(error, fence.side_effect_id))?
                {
                    FailOutcome::Retried { due_at } => Some(due_at),
                    FailOutcome::Dead => {
                        final_status = SideEffectStatus::Failed;
                        None
                    }
                }
            } else {
                queue
                    .complete(&mut *tx, &lease, Completion::done())
                    .await
                    .map_err(|error| map_runtime_error(error, fence.side_effect_id))?;
                None
            };
            let last_error = match final_status {
                SideEffectStatus::Pending
                | SideEffectStatus::Failed
                | SideEffectStatus::Unknown => result_error.as_deref(),
                _ => None,
            };
            sqlx::query(
                "UPDATE integration.side_effects \
                    SET status = $2, lease_id = NULL, lease_until = NULL, \
                        last_error = $3, due_at = COALESCE($4, due_at), updated_at = now() \
                  WHERE side_effect_id = $1",
            )
            .bind(fence.side_effect_id)
            .bind(final_status.as_str())
            .bind(last_error)
            .bind(task_due)
            .execute(&mut *tx)
            .await?;
            sqlx::query(
                "UPDATE integration.attempts \
                    SET outcome = $2, finished_at = now(), http_status = $3, \
                        provider_ref = $4, error_code = $5, retryable = $6, \
                        response_excerpt = $7 \
                  WHERE attempt_id = $1 AND outcome = 'dispatching'",
            )
            .bind(fence.attempt_id)
            .bind(normal_attempt_outcome.as_str())
            .bind(result.http_status)
            .bind(provider_ref.as_deref())
            .bind(error_code.as_deref())
            .bind(result.retryable)
            .bind(response_excerpt.as_deref())
            .execute(&mut *tx)
            .await?;
            let receipt_id = if let (Some(receipt_status), Some(payload)) =
                (receipt_status, receipt_payload)
            {
                let persisted = persist_receipt_tx(
                    &mut *tx,
                    ReceiptInput {
                        side_effect_id: Some(fence.side_effect_id),
                        attempt_id: Some(fence.attempt_id),
                        provider_key: side_provider_key,
                        provider_receipt_id: provider_ref,
                        status: receipt_status,
                        verified: false,
                        occurred_at: Utc::now(),
                        payload,
                    },
                )
                .await?;
                Some(persisted.receipt().receipt_id)
            } else {
                None
            };
            (final_status, normal_attempt_outcome, receipt_id)
        };

    tx.commit().await?;
    tracing::debug!(
        side_effect_id = %fence.side_effect_id,
        attempt_id = %fence.attempt_id,
        status = status.as_str(),
        outcome = attempt_outcome.as_str(),
        "recorded side-effect attempt result"
    );
    Ok(RecordedAttempt {
        side_effect_id: fence.side_effect_id,
        attempt_id: fence.attempt_id,
        status,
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
    let queue = dispatch_queue()?;
    let mut tx = conn.begin().await?;
    let row: Option<(String, i32, i32, Option<i64>, i64, String)> = sqlx::query_as(
        "SELECT status, dispatch_attempts, max_attempts, task_id, fencing_token, provider_key \
           FROM integration.side_effects WHERE side_effect_id = $1 FOR UPDATE",
    )
    .bind(side_effect_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((status, dispatch_attempts, max_attempts, task_id, side_token, provider_key)) = row
    else {
        return Err(LedgerError::NotFound { side_effect_id });
    };
    if status != "unknown" {
        let current = SideEffectStatus::parse(&status)?;
        return Err(LedgerError::InvalidTransition {
            from: current,
            to: target,
        });
    }
    let retry = provider_proves_idempotency && dispatch_attempts < max_attempts;
    let decision = if retry {
        let due_at: DateTime<Utc> = sqlx::query_scalar(
            "UPDATE integration.side_effects \
                SET status = 'pending', due_at = now(), lease_id = NULL, lease_until = NULL, \
                    updated_at = now() \
              WHERE side_effect_id = $1 RETURNING due_at",
        )
        .bind(side_effect_id)
        .fetch_one(&mut *tx)
        .await?;
        let base_token = if let Some(task_id) = task_id {
            let task_token: Option<i64> = sqlx::query_scalar(
                "SELECT fencing_token FROM ops.tasks WHERE id = $1 FOR UPDATE",
            )
            .bind(task_id)
            .fetch_optional(&mut *tx)
            .await?;
            match task_token {
                Some(task_token) => task_token.max(side_token),
                None => side_token + 1,
            }
        } else {
            side_token + 1
        };
        ensure_dispatch_task(
            &mut *tx,
            &queue,
            side_effect_id,
            &provider_key,
            due_at,
            base_token,
            true,
        )
        .await?;
        AmbiguityDecision {
            status: SideEffectStatus::Pending,
            retried: true,
        }
    } else {
        sqlx::query(
            "UPDATE integration.side_effects \
                SET status = 'needs_review', lease_id = NULL, lease_until = NULL, \
                    updated_at = now() \
              WHERE side_effect_id = $1",
        )
        .bind(side_effect_id)
        .execute(&mut *tx)
        .await?;
        if let Some(task_id) = task_id {
            queue
                .cancel(&mut *tx, task_id)
                .await
                .map_err(|error| map_runtime_error(error, side_effect_id))?;
        }
        AmbiguityDecision {
            status: SideEffectStatus::NeedsReview,
            retried: false,
        }
    };
    tx.commit().await?;
    tracing::debug!(
        side_effect_id = %side_effect_id,
        status = decision.status.as_str(),
        "classified ambiguous side-effect outcome"
    );
    Ok(decision)
}

pub async fn reclaim_expired(
    conn: &mut PgConnection,
    limit: usize,
) -> Result<ReclaimReport, LedgerError> {
    SideEffectStatus::Claimed.validate_transition(SideEffectStatus::Pending)?;
    SideEffectStatus::Claimed.validate_transition(SideEffectStatus::Failed)?;
    SideEffectStatus::Claimed.validate_transition(SideEffectStatus::Processed)?;
    SideEffectStatus::InFlight.validate_transition(SideEffectStatus::Unknown)?;
    SideEffectStatus::InFlight.validate_transition(SideEffectStatus::Processed)?;
    validate_batch_size(limit)?;
    let limit_count = limit;
    let limit = i64::try_from(limit)
        .map_err(|_| LedgerError::invalid("limit", "integration.invalid_batch_size", "overflow"))?;
    let queue = dispatch_queue()?;
    let mut tx = conn.begin().await?;
    let kinds: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT kind FROM ops.tasks \
          WHERE status = 'claimed' AND lease_until < now() \
            AND kind LIKE $1 AND char_length(kind) <= 255 \
          ORDER BY kind LIMIT $2",
    )
    .bind(format!("{TASK_KIND_PREFIX}%"))
    .bind(limit)
    .fetch_all(&mut *tx)
    .await?;
    let mut remaining = limit_count;
    for kind in kinds {
        if remaining == 0 {
            break;
        }
        let outcome = queue
            .reclaim_expired(&mut *tx, &kind, remaining)
            .await
            .map_err(|error| map_runtime_error(error, Uuid::nil()))?;
        let reclaimed =
            usize::try_from(outcome.requeued + outcome.dead).unwrap_or(remaining);
        remaining = remaining.saturating_sub(reclaimed);
    }

    enum ReclaimAction {
        Processed,
        Unknown,
        Failed,
        Pending,
    }
    let stale_sides: Vec<(Uuid, String, Option<i64>, i64, String, i32, i32)> = sqlx::query_as(
        "SELECT s.side_effect_id, s.status, s.task_id, s.fencing_token, s.provider_key, \
                s.dispatch_attempts, s.max_attempts \
           FROM integration.side_effects s \
          WHERE s.status IN ('claimed', 'in_flight') AND s.lease_until < now() \
            AND NOT EXISTS ( \
                SELECT 1 FROM ops.tasks t \
                 WHERE s.task_id IS NOT NULL AND t.id = s.task_id \
                   AND t.status = 'claimed' \
                   AND t.lease_id = s.lease_id AND t.fencing_token = s.fencing_token \
            ) \
          ORDER BY s.lease_until, s.side_effect_id \
          FOR UPDATE OF s SKIP LOCKED \
          LIMIT $1",
    )
    .bind(limit)
    .fetch_all(&mut *tx)
    .await?;
    let mut report = ReclaimReport::default();
    for (
        side_effect_id,
        previous_status,
        task_id,
        side_token,
        provider_key,
        dispatch_attempts,
        max_attempts,
    ) in stale_sides
    {
        let linked_task: Option<(String, i64)> = match task_id {
            Some(task_id) => {
                sqlx::query_as(
                    "SELECT status, fencing_token FROM ops.tasks WHERE id = $1 FOR UPDATE",
                )
                .bind(task_id)
                .fetch_optional(&mut *tx)
                .await?
            }
            None => None,
        };
        let token_base = linked_task
            .as_ref()
            .map(|(_, task_token)| (*task_token).max(side_token))
            .unwrap_or(side_token + 1);
        let verified_receipt_id: Option<Uuid> = sqlx::query_scalar(
            "SELECT receipt_id FROM integration.receipts \
              WHERE side_effect_id = $1 AND verified AND status IN ('processed', 'delivered') \
              ORDER BY occurred_at, receipt_id LIMIT 1 FOR UPDATE",
        )
        .bind(side_effect_id)
        .fetch_optional(&mut *tx)
        .await?;
        let action = match (
            previous_status.as_str(),
            verified_receipt_id.is_some(),
            dispatch_attempts >= max_attempts,
        ) {
            (_, true, _) => ReclaimAction::Processed,
            ("in_flight", false, _) => ReclaimAction::Unknown,
            ("claimed", false, true) => ReclaimAction::Failed,
            _ => ReclaimAction::Pending,
        };
        match action {
            ReclaimAction::Processed => {
                sqlx::query(
                    "UPDATE integration.side_effects \
                        SET status = 'processed', lease_id = NULL, lease_until = NULL, \
                            fencing_token = $2, last_error = NULL, updated_at = now() \
                      WHERE side_effect_id = $1",
                )
                .bind(side_effect_id)
                .bind(token_base)
                .execute(&mut *tx)
                .await?;
                sqlx::query(
                    "UPDATE integration.attempts \
                        SET outcome = 'processed', finished_at = now(), \
                            error_code = NULL, retryable = NULL \
                      WHERE side_effect_id = $1 AND outcome = 'dispatching'",
                )
                .bind(side_effect_id)
                .execute(&mut *tx)
                .await?;
                if let Some(task_id) = task_id {
                    queue
                        .cancel(&mut *tx, task_id)
                        .await
                        .map_err(|error| map_runtime_error(error, side_effect_id))?;
                }
                report.processed += 1;
            }
            ReclaimAction::Unknown => {
                sqlx::query(
                    "UPDATE integration.side_effects \
                        SET status = 'unknown', lease_id = NULL, lease_until = NULL, \
                            fencing_token = $2, last_error = 'lease_expired_ambiguous', \
                            updated_at = now() \
                      WHERE side_effect_id = $1",
                )
                .bind(side_effect_id)
                .bind(token_base)
                .execute(&mut *tx)
                .await?;
                sqlx::query(
                    "UPDATE integration.attempts \
                        SET outcome = 'ambiguous', finished_at = now(), \
                            error_code = 'lease_expired_ambiguous', retryable = false \
                      WHERE side_effect_id = $1 AND outcome = 'dispatching'",
                )
                .bind(side_effect_id)
                .execute(&mut *tx)
                .await?;
                if let Some(task_id) = task_id {
                    queue
                        .cancel(&mut *tx, task_id)
                        .await
                        .map_err(|error| map_runtime_error(error, side_effect_id))?;
                }
                report.in_flight_unknown += 1;
                tracing::warn!(
                    previous_status = "in_flight",
                    status = "unknown",
                    "reclaimed expired in-flight side effect conservatively"
                );
            }
            ReclaimAction::Failed => {
                sqlx::query(
                    "UPDATE integration.side_effects \
                        SET status = 'failed', lease_id = NULL, lease_until = NULL, \
                            fencing_token = $2, last_error = 'lease_expired_before_dispatch', \
                            updated_at = now() \
                      WHERE side_effect_id = $1",
                )
                .bind(side_effect_id)
                .bind(token_base)
                .execute(&mut *tx)
                .await?;
                sqlx::query(
                    "UPDATE integration.attempts \
                        SET outcome = 'expired_before_dispatch', finished_at = now(), \
                            error_code = 'lease_expired_before_dispatch', retryable = false \
                      WHERE side_effect_id = $1 AND outcome = 'dispatching'",
                )
                .bind(side_effect_id)
                .execute(&mut *tx)
                .await?;
                if let Some(task_id) = task_id {
                    queue
                        .cancel(&mut *tx, task_id)
                        .await
                        .map_err(|error| map_runtime_error(error, side_effect_id))?;
                }
                report.claimed_failed += 1;
            }
            ReclaimAction::Pending => {
                let due_at: DateTime<Utc> = sqlx::query_scalar(
                    "UPDATE integration.side_effects \
                        SET status = 'pending', lease_id = NULL, lease_until = NULL, \
                            last_error = 'lease_expired_before_dispatch', due_at = now(), \
                            updated_at = now() \
                      WHERE side_effect_id = $1 RETURNING due_at",
                )
                .bind(side_effect_id)
                .fetch_one(&mut *tx)
                .await?;
                ensure_dispatch_task(
                    &mut *tx,
                    &queue,
                    side_effect_id,
                    &provider_key,
                    due_at,
                    token_base,
                    true,
                )
                .await?;
                sqlx::query(
                    "UPDATE integration.attempts \
                        SET outcome = 'expired_before_dispatch', finished_at = now(), \
                            error_code = 'lease_expired_before_dispatch', retryable = false \
                      WHERE side_effect_id = $1 AND outcome = 'dispatching'",
                )
                .bind(side_effect_id)
                .execute(&mut *tx)
                .await?;
                report.claimed_requeued += 1;
            }
        }
    }
    tx.commit().await?;
    Ok(report)
}

pub async fn record_receipt(
    conn: &mut PgConnection,
    receipt: NewReceipt,
) -> Result<ReceiptOutcome, LedgerError> {
    let NewReceipt {
        side_effect_id: input_side_effect_id,
        attempt_id,
        provider_key,
        provider_receipt_id,
        status,
        verified,
        occurred_at,
        payload,
    } = receipt;
    let provider_key = validate_provider(&provider_key)?;
    validate_occurred_at(occurred_at)?;
    let payload = redact_json(&payload);
    validate_receipt_payload(conn, &payload).await?;
    let mut tx = conn.begin().await?;
    let side_effect_id = match input_side_effect_id {
        Some(side_effect_id) => Some(side_effect_id),
        None => match attempt_id {
            Some(attempt_id) => {
                sqlx::query_scalar(
                    "SELECT side_effect_id FROM integration.attempts WHERE attempt_id = $1",
                )
                .bind(attempt_id)
                .fetch_optional(&mut *tx)
                .await?
            }
            None => None,
        },
    };
    if let Some(side_effect_id) = side_effect_id {
        let side_row: Option<(String, Option<Uuid>, i64, Option<i64>)> = sqlx::query_as(
            "SELECT status, lease_id, fencing_token, task_id \
               FROM integration.side_effects WHERE side_effect_id = $1 FOR UPDATE",
        )
        .bind(side_effect_id)
        .fetch_optional(&mut *tx)
        .await?;
        if let Some((_status, _lease_id, _fencing_token, Some(task_id))) = side_row {
            let _ = sqlx::query("SELECT id FROM ops.tasks WHERE id = $1 FOR UPDATE")
                .bind(task_id)
                .fetch_optional(&mut *tx)
                .await?;
        }
    }
    let verified_terminal =
        verified && matches!(status, ReceiptStatus::Processed | ReceiptStatus::Delivered);
    let duplicate_verified: Option<SideEffectReceipt> =
        if verified_terminal && provider_receipt_id.is_none() {
            if let Some(side_effect_id) = side_effect_id {
                let select_sql = format!(
                    "SELECT {RECEIPT_COLUMNS} FROM integration.receipts \
                      WHERE side_effect_id = $1 AND provider_key = $2 AND verified \
                        AND status IN ('processed', 'delivered') \
                      ORDER BY occurred_at, receipt_id LIMIT 1 FOR UPDATE"
                );
                match sqlx::query(&select_sql)
                    .bind(side_effect_id)
                    .bind(&provider_key)
                    .fetch_optional(&mut *tx)
                    .await?
                {
                    Some(row) => Some(receipt_from_row(&row)?),
                    None => None,
                }
            } else {
                None
            }
        } else {
            None
        };
    let outcome = match duplicate_verified {
        Some(existing) => ReceiptOutcome::Duplicate(existing),
        None => {
            persist_receipt_tx(
                &mut *tx,
                ReceiptInput {
                    side_effect_id,
                    attempt_id,
                    provider_key: provider_key.clone(),
                    provider_receipt_id,
                    status,
                    verified,
                    occurred_at,
                    payload,
                },
            )
            .await?
        }
    };
    let stored = outcome.receipt().clone();
    let stored_verified_terminal = stored.verified
        && matches!(
            stored.status,
            ReceiptStatus::Processed | ReceiptStatus::Delivered
        );
    if let (true, Some(side_effect_id)) = (stored_verified_terminal, stored.side_effect_id) {
        apply_verified_terminal_finality_tx(&mut *tx, side_effect_id).await?;
    }
    tx.commit().await?;
    Ok(outcome)
}

async fn apply_verified_terminal_finality_tx(
    conn: &mut PgConnection,
    side_effect_id: Uuid,
) -> Result<(), LedgerError> {
    let queue = dispatch_queue()?;
    let row: Option<(String, Option<Uuid>, i64, Option<i64>)> = sqlx::query_as(
        "SELECT status, lease_id, fencing_token, task_id \
           FROM integration.side_effects WHERE side_effect_id = $1 FOR UPDATE",
    )
    .bind(side_effect_id)
    .fetch_optional(&mut *conn)
    .await?;
    let Some((status, lease_id, fencing_token, task_id)) = row else {
        return Ok(());
    };
    let status = SideEffectStatus::parse(&status)?;
    match status {
        SideEffectStatus::Pending
        | SideEffectStatus::Claimed
        | SideEffectStatus::InFlight
        | SideEffectStatus::Accepted
        | SideEffectStatus::Failed
        | SideEffectStatus::Unknown
        | SideEffectStatus::NeedsReview => {
            sqlx::query(
                "UPDATE integration.side_effects \
                    SET status = 'processed', lease_id = NULL, lease_until = NULL, \
                        last_error = NULL, updated_at = now() \
                  WHERE side_effect_id = $1 AND status = $2",
            )
            .bind(side_effect_id)
            .bind(status.as_str())
            .execute(&mut *conn)
            .await?;
        }
        SideEffectStatus::Processed | SideEffectStatus::Resolved | SideEffectStatus::Cancelled => {}
    }
    sqlx::query(
        "UPDATE integration.attempts \
            SET outcome = 'processed', finished_at = now(), \
                error_code = NULL, retryable = NULL \
          WHERE side_effect_id = $1 AND outcome = 'dispatching'",
    )
    .bind(side_effect_id)
    .execute(&mut *conn)
    .await?;
    if let Some(task_id) = task_id {
        let task: Option<(String, Option<Uuid>, i64)> = sqlx::query_as(
            "SELECT status, lease_id, fencing_token FROM ops.tasks WHERE id = $1 FOR UPDATE",
        )
        .bind(task_id)
        .fetch_optional(&mut *conn)
        .await?;
        if let Some((task_status, task_lease, task_token)) = task {
            let matches_side_lease = matches!(
                (lease_id, task_lease),
                (Some(side_lease), Some(task_lease)) if side_lease == task_lease
            );
            if task_status == "claimed" && matches_side_lease && task_token == fencing_token {
                if let Some(task_lease_id) = task_lease {
                    let lease = Lease {
                        task_id,
                        lease_id: task_lease_id,
                        fencing_token: task_token,
                    };
                    match queue.complete(&mut *conn, &lease, Completion::done()).await {
                        Ok(()) => {}
                        Err(RuntimeError::StaleLease { .. }) => {
                            queue
                                .cancel(&mut *conn, task_id)
                                .await
                                .map_err(|error| map_runtime_error(error, side_effect_id))?;
                        }
                        Err(error) => return Err(map_runtime_error(error, side_effect_id)),
                    }
                } else {
                    queue
                        .cancel(&mut *conn, task_id)
                        .await
                        .map_err(|error| map_runtime_error(error, side_effect_id))?;
                }
            } else {
                queue
                    .cancel(&mut *conn, task_id)
                    .await
                    .map_err(|error| map_runtime_error(error, side_effect_id))?;
            }
        }
    }
    Ok(())
}

struct ReceiptInput {
    side_effect_id: Option<Uuid>,
    attempt_id: Option<Uuid>,
    provider_key: String,
    provider_receipt_id: Option<String>,
    status: ReceiptStatus,
    verified: bool,
    occurred_at: DateTime<Utc>,
    payload: Value,
}

async fn persist_receipt_tx(
    conn: &mut PgConnection,
    input: ReceiptInput,
) -> Result<ReceiptOutcome, LedgerError> {
    let provider_receipt_id = input.provider_receipt_id.as_deref().map(redact_identifier);
    let dedupe_key = receipt_dedupe_key(
        &mut *conn,
        &input.provider_key,
        provider_receipt_id.as_deref(),
        input.status,
        input.occurred_at,
        &input.payload,
    )
    .await?;
    let insert_sql = format!(
        "INSERT INTO integration.receipts \
             (side_effect_id, attempt_id, provider_key, provider_receipt_id, status, \
              verified, occurred_at, payload, receipt_dedupe_key) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) \
         ON CONFLICT (provider_key, receipt_dedupe_key) DO NOTHING \
         RETURNING {RECEIPT_COLUMNS}"
    );
    let inserted = sqlx::query(&insert_sql)
        .bind(input.side_effect_id)
        .bind(input.attempt_id)
        .bind(&input.provider_key)
        .bind(provider_receipt_id.as_deref())
        .bind(input.status.as_str())
        .bind(input.verified)
        .bind(input.occurred_at)
        .bind(&input.payload)
        .bind(&dedupe_key)
        .fetch_optional(&mut *conn)
        .await?;
    if let Some(row) = inserted {
        return Ok(ReceiptOutcome::Inserted(receipt_from_row(&row)?));
    }

    let select_sql = format!(
        "SELECT {RECEIPT_COLUMNS} FROM integration.receipts \
         WHERE provider_key = $1 AND receipt_dedupe_key = $2 FOR UPDATE"
    );
    let existing = sqlx::query(&select_sql)
        .bind(&input.provider_key)
        .bind(&dedupe_key)
        .fetch_optional(&mut *conn)
        .await?;
    let Some(row) = existing else {
        return Err(LedgerError::Conflict);
    };
    let existing = receipt_from_row(&row)?;
    let conflict = || LedgerError::ReceiptConflict {
        provider_key: input.provider_key.clone(),
        provider_receipt_id: provider_receipt_id.clone(),
    };
    if matches!((existing.side_effect_id, input.side_effect_id), (Some(old), Some(new)) if old != new)
    {
        return Err(conflict());
    }
    if matches!((existing.attempt_id, input.attempt_id), (Some(old), Some(new)) if old != new) {
        return Err(conflict());
    }
    if existing.status != input.status
        || existing.verified != input.verified
        || existing.payload != input.payload
    {
        return Err(conflict());
    }
    let linked_side_effect = existing.side_effect_id.or(input.side_effect_id);
    let linked_attempt = existing.attempt_id.or(input.attempt_id);
    if linked_side_effect != existing.side_effect_id || linked_attempt != existing.attempt_id {
        let update_sql = format!(
            "UPDATE integration.receipts \
             SET side_effect_id = $1, attempt_id = $2 \
             WHERE receipt_id = $3 RETURNING {RECEIPT_COLUMNS}"
        );
        let linked = sqlx::query(&update_sql)
            .bind(linked_side_effect)
            .bind(linked_attempt)
            .bind(existing.receipt_id)
            .fetch_one(&mut *conn)
            .await?;
        return Ok(ReceiptOutcome::Linked(receipt_from_row(&linked)?));
    }
    Ok(ReceiptOutcome::Duplicate(existing))
}

pub async fn get_capability(
    conn: &mut PgConnection,
    provider_key: &str,
) -> Result<ProviderCapability, LedgerError> {
    let provider_key = validate_provider(provider_key)?;
    let row = sqlx::query(
        "SELECT provider_key, idempotent_send, supports_delete, receipt_status_verified, \
                reconcile_query, deletion_reported_basis, verified_at, notes \
         FROM integration.capabilities WHERE provider_key = $1",
    )
    .bind(&provider_key)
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

struct AuthorizedDispositionActor {
    actor_type: &'static str,
    actor_id: String,
}

async fn authorize_disposition_actor(
    conn: &mut PgConnection,
    actor: &str,
) -> Result<AuthorizedDispositionActor, LedgerError> {
    if let Some(raw_id) = actor.strip_prefix("user:") {
        let Ok(user_id) = Uuid::parse_str(raw_id.trim()) else {
            return Err(LedgerError::UnauthorizedActor);
        };
        let row: Option<(String, Option<String>, Option<bool>)> = sqlx::query_as(
            "SELECT u.status, r.role, \
                    (r.role = 'owner' OR COALESCE(rp.can_admin, false) \
                     OR COALESCE(rp.can_dlq_retry, false)) \
               FROM app.users u \
               LEFT JOIN app.roles r ON r.user_id = u.user_id \
               LEFT JOIN app.role_permissions rp ON rp.role = r.role \
              WHERE u.user_id = $1",
        )
        .bind(user_id)
        .fetch_optional(&mut *conn)
        .await?;
        let Some((status, role, allowed)) = row else {
            return Err(LedgerError::UnauthorizedActor);
        };
        if status != "active" || role.is_none() || !allowed.unwrap_or(false) {
            return Err(LedgerError::UnauthorizedActor);
        }
        return Ok(AuthorizedDispositionActor {
            actor_type: "user",
            actor_id: format!("user:{user_id}"),
        });
    }
    if let Some(raw_id) = actor.strip_prefix("api_key:") {
        let Ok(api_key_id) = Uuid::parse_str(raw_id.trim()) else {
            return Err(LedgerError::UnauthorizedActor);
        };
        type ApiKeyActorRow = (
            String,
            Option<DateTime<Utc>>,
            Vec<String>,
            Option<String>,
            Option<String>,
            Option<bool>,
        );
        let row: Option<ApiKeyActorRow> = sqlx::query_as(
            "SELECT k.status, k.expires_at, k.scopes, u.status, r.role, \
                        (r.role = 'owner' OR COALESCE(rp.can_admin, false) \
                         OR COALESCE(rp.can_dlq_retry, false)) \
                   FROM app.api_keys k \
                   LEFT JOIN app.users u ON u.user_id = k.created_by \
                   LEFT JOIN app.roles r ON r.user_id = u.user_id \
                   LEFT JOIN app.role_permissions rp ON rp.role = r.role \
                  WHERE k.api_key_id = $1",
        )
        .bind(api_key_id)
        .fetch_optional(&mut *conn)
        .await?;
        let Some((status, expires_at, scopes, creator_status, role, allowed)) = row else {
            return Err(LedgerError::UnauthorizedActor);
        };
        let expired = expires_at.is_some_and(|at| at <= Utc::now());
        if status != "active"
            || expired
            || creator_status.as_deref() != Some("active")
            || role.is_none()
            || !allowed.unwrap_or(false)
            || !scopes.iter().any(|scope| scope == "admin")
        {
            return Err(LedgerError::UnauthorizedActor);
        }
        return Ok(AuthorizedDispositionActor {
            actor_type: "api_key",
            actor_id: format!("api_key:{api_key_id}"),
        });
    }
    Err(LedgerError::UnauthorizedActor)
}

pub async fn resolve_disposition(
    pool: &PgPool,
    disposition: NewDisposition,
) -> Result<DispositionOutcome, LedgerError> {
    if disposition.scope != DispositionScope::Intent {
        return Err(LedgerError::invalid(
            "scope",
            "integration.invalid_scope",
            "single-intent resolve_disposition requires intent scope; use resolve_disposition_batch for batch scope",
        ));
    }
    let reason = validate_reason(&disposition.reason)?;
    let actor = validate_actor_input(&disposition.actor)?;
    validate_disposition_scope(disposition.scope, disposition.batch_ref.as_deref())?;

    let mut tx = pool.begin().await?;
    let authorized = authorize_disposition_actor(&mut tx, &actor).await?;
    let select_sql = format!(
        "SELECT {INTENT_COLUMNS} FROM integration.side_effects \
         WHERE side_effect_id = $1 FOR UPDATE"
    );
    let original = sqlx::query(&select_sql)
        .bind(disposition.side_effect_id)
        .fetch_optional(&mut *tx)
        .await?;
    let Some(row) = original else {
        return Err(LedgerError::NotFound {
            side_effect_id: disposition.side_effect_id,
        });
    };
    let original = intent_from_row(&row)?;
    let outcome = apply_disposition_tx(
        &mut tx,
        &original,
        disposition.disposition,
        &authorized,
        &reason,
        DispositionScope::Intent,
        None,
    )
    .await?;
    tx.commit().await?;
    Ok(outcome)
}

pub async fn resolve_disposition_batch(
    pool: &PgPool,
    disposition: NewDispositionBatch,
) -> Result<BatchDispositionOutcome, LedgerError> {
    if disposition.side_effect_ids.is_empty() || disposition.side_effect_ids.len() > MAX_BATCH_SIZE
    {
        return Err(LedgerError::invalid(
            "side_effect_ids",
            "integration.invalid_batch",
            format!("batch size must be between 1 and {MAX_BATCH_SIZE}"),
        ));
    }
    let mut ids = disposition.side_effect_ids.clone();
    ids.sort_unstable();
    let before = ids.len();
    ids.dedup();
    if ids.len() != before {
        return Err(LedgerError::invalid(
            "side_effect_ids",
            "integration.invalid_batch",
            "batch must not contain duplicate side_effect_ids",
        ));
    }
    let reason = validate_reason(&disposition.reason)?;
    let actor = validate_actor_input(&disposition.actor)?;
    let batch_ref = validate_batch_ref(&disposition.batch_ref)?;

    let mut tx = pool.begin().await?;
    let authorized = authorize_disposition_actor(&mut tx, &actor).await?;
    let select_sql = format!(
        "SELECT {INTENT_COLUMNS} FROM integration.side_effects \
         WHERE side_effect_id = ANY($1) ORDER BY side_effect_id FOR UPDATE"
    );
    let rows = sqlx::query(&select_sql)
        .bind(&ids)
        .fetch_all(&mut *tx)
        .await?;
    if rows.len() != ids.len() {
        let found: std::collections::HashSet<Uuid> = rows
            .iter()
            .map(|row| row.try_get::<Uuid, _>("side_effect_id"))
            .collect::<Result<_, _>>()?;
        if let Some(missing) = ids.iter().find(|id| !found.contains(id)) {
            return Err(LedgerError::NotFound {
                side_effect_id: *missing,
            });
        }
    }
    let mut by_id = std::collections::HashMap::new();
    for row in &rows {
        let intent = intent_from_row(row)?;
        by_id.insert(intent.side_effect_id, intent);
    }
    let mut outcomes = Vec::with_capacity(ids.len());
    for id in &ids {
        let original = by_id.get(id).ok_or(LedgerError::NotFound {
            side_effect_id: *id,
        })?;
        let outcome = apply_disposition_tx(
            &mut tx,
            original,
            disposition.disposition,
            &authorized,
            &reason,
            DispositionScope::Batch,
            Some(&batch_ref),
        )
        .await?;
        outcomes.push(outcome);
    }
    tx.commit().await?;
    Ok(BatchDispositionOutcome {
        batch_ref,
        outcomes,
    })
}

#[allow(clippy::too_many_arguments)]
async fn apply_disposition_tx(
    tx: &mut PgConnection,
    original: &SideEffectIntent,
    action: DispositionAction,
    actor: &AuthorizedDispositionActor,
    reason: &str,
    scope: DispositionScope,
    batch_ref: Option<&str>,
) -> Result<DispositionOutcome, LedgerError> {
    let new_status = action.target_status();
    original.status.validate_transition(new_status)?;
    action.validate_original_status(original.status)?;
    let replay_requested = matches!(action, DispositionAction::ResendNewIntent);
    if replay_requested && original.replay_depth >= MAX_REPLAY_DEPTH {
        return Err(LedgerError::ReplayLimit {
            side_effect_id: original.side_effect_id,
        });
    }

    let updated = sqlx::query(
        "UPDATE integration.side_effects \
         SET status = $2, lease_id = NULL, lease_until = NULL, updated_at = now() \
         WHERE side_effect_id = $1 AND status = $3",
    )
    .bind(original.side_effect_id)
    .bind(new_status.as_str())
    .bind(original.status.as_str())
    .execute(&mut *tx)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(LedgerError::InvalidTransition {
            from: original.status,
            to: new_status,
        });
    }
    let queue = dispatch_queue()?;
    if let Some(task_id) = original.task_id {
        queue
            .cancel(&mut *tx, task_id)
            .await
            .map_err(|error| map_runtime_error(error, original.side_effect_id))?;
    }

    let replay_side_effect_id = if replay_requested {
        let replay_id = Uuid::now_v7();
        let dedupe_key = replay_dedupe_key(&original.dedupe_key, replay_id);
        let idempotency_key = IdempotencyKey::derive(&original.provider_key, &dedupe_key);
        let inserted: (Uuid, DateTime<Utc>) = sqlx::query_as(
            "INSERT INTO integration.side_effects \
             (side_effect_id, kind, provider_key, connection_id, channel, subject_ref, \
              dedupe_key, idempotency_key, payload_ref, payload_sha256, due_at, max_attempts, \
              replay_of, replay_depth, correlation_id) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, now(), $11, $12, $13, $14) \
             RETURNING side_effect_id, due_at",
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
        .bind(original.replay_depth + 1)
        .bind(original.correlation_id.as_deref())
        .fetch_one(&mut *tx)
        .await?;
        ensure_dispatch_task(
            &mut *tx,
            &queue,
            inserted.0,
            &original.provider_key,
            inserted.1,
            0,
            false,
        )
        .await?;
        Some(inserted.0)
    } else {
        None
    };

    let audit_payload = json!({
        "disposition": action.as_str(),
        "reason": reason,
        "original_status": original.status.as_str(),
        "new_status": new_status.as_str(),
        "scope": scope.as_str(),
        "batch_ref": batch_ref,
        "replay_side_effect_id": replay_side_effect_id.map(|id| id.to_string()),
        "correlation_id": original.correlation_id,
    });
    let (audit_seq, _) = crate::security::append_audit(
        tx,
        &crate::security::NewAudit {
            event_type: "integration.disposition".to_string(),
            actor_type: actor.actor_type.to_string(),
            actor_id: Some(actor.actor_id.clone()),
            subject_type: Some("side_effect".to_string()),
            subject_id: Some(original.side_effect_id.to_string()),
            payload: audit_payload,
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
    .bind(original.side_effect_id)
    .bind(action.as_str())
    .bind(reason)
    .bind(&actor.actor_id)
    .bind(original.status.as_str())
    .bind(new_status.as_str())
    .bind(scope.as_str())
    .bind(batch_ref)
    .bind(replay_side_effect_id)
    .bind(audit_seq)
    .execute(&mut *tx)
    .await?;

    Ok(DispositionOutcome {
        side_effect_id: original.side_effect_id,
        original_status: original.status,
        new_status,
        replay_side_effect_id,
        audit_seq,
    })
}

/// Bounded retention cleanup: delete terminal side effects older than the
/// cutoff unless referenced by replay or owning operator disposition evidence
/// (attempts and receipts follow their FK actions), plus old orphan receipts.
/// Audit rows are intentionally never deleted.
pub async fn cleanup_retention(
    pool: &PgPool,
    older_than: Duration,
    limit: usize,
) -> Result<CleanupReport, LedgerError> {
    validate_batch_size(limit)?;
    if older_than.is_zero() {
        return Err(LedgerError::invalid(
            "older_than",
            "integration.invalid_retention",
            "retention duration must be greater than zero",
        ));
    }
    let delta = chrono::Duration::from_std(older_than).map_err(|_| {
        LedgerError::invalid(
            "older_than",
            "integration.invalid_retention",
            "retention duration is out of range",
        )
    })?;
    let cutoff = Utc::now() - delta;
    let limit = i64::try_from(limit)
        .map_err(|_| LedgerError::invalid("limit", "integration.invalid_batch_size", "overflow"))?;
    let mut tx = pool.begin().await?;
    let deleted_side_effects = sqlx::query(
        "WITH doomed AS ( \
             SELECT s.side_effect_id FROM integration.side_effects s \
             WHERE s.status IN ('processed', 'resolved', 'cancelled') \
               AND s.updated_at < $1 \
               AND NOT EXISTS ( \
                   SELECT 1 FROM integration.side_effects r \
                   WHERE r.replay_of = s.side_effect_id \
               ) \
               AND NOT EXISTS ( \
                   SELECT 1 FROM integration.dispositions d \
                   WHERE d.replay_side_effect_id = s.side_effect_id \
                      OR d.side_effect_id = s.side_effect_id \
               ) \
             ORDER BY s.side_effect_id \
             FOR UPDATE SKIP LOCKED \
             LIMIT $2 \
         ) \
         DELETE FROM integration.side_effects s \
         USING doomed d \
         WHERE s.side_effect_id = d.side_effect_id",
    )
    .bind(cutoff)
    .bind(limit)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    let deleted_receipts = sqlx::query(
        "WITH doomed AS ( \
             SELECT receipt_id FROM integration.receipts \
             WHERE side_effect_id IS NULL AND received_at < $1 \
             ORDER BY receipt_id \
             LIMIT $2 \
         ) \
         DELETE FROM integration.receipts r \
         USING doomed d \
         WHERE r.receipt_id = d.receipt_id",
    )
    .bind(cutoff)
    .bind(limit)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    tx.commit().await?;
    Ok(CleanupReport {
        side_effects_deleted: deleted_side_effects,
        receipts_deleted: deleted_receipts,
    })
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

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
        DispositionScope::Batch => Err(LedgerError::invalid(
            "scope",
            "integration.invalid_scope",
            "use resolve_disposition_batch for batch scope",
        )),
    }
}

fn validate_reason(value: &str) -> Result<String, LedgerError> {
    let trimmed = value.trim();
    if trimmed.is_empty() || trimmed.chars().count() > MAX_REASON_CHARS {
        return Err(LedgerError::invalid(
            "reason",
            "integration.invalid_reason",
            "reason must be 1..=500 nonblank characters",
        ));
    }
    let redacted = redact_text(trimmed);
    if redacted.chars().count() > MAX_REASON_CHARS {
        return Err(LedgerError::invalid(
            "reason",
            "integration.invalid_reason",
            "reason must be 1..=500 nonblank characters",
        ));
    }
    Ok(redacted)
}

fn validate_actor_input(value: &str) -> Result<String, LedgerError> {
    let trimmed = value.trim();
    if trimmed.is_empty() || trimmed.chars().count() > MAX_ACTOR_CHARS {
        return Err(LedgerError::invalid(
            "actor",
            "integration.invalid_actor",
            "actor must be nonblank and at most 255 characters",
        ));
    }
    Ok(trimmed.to_string())
}

fn validate_batch_ref(value: &str) -> Result<String, LedgerError> {
    let trimmed = value.trim();
    if trimmed.is_empty() || trimmed.chars().count() > MAX_BATCH_REF_CHARS {
        return Err(LedgerError::invalid(
            "scope",
            "integration.invalid_scope",
            "batch scope requires batch_ref of 1..=255 nonblank characters",
        ));
    }
    let redacted = redact_identifier(trimmed);
    if redacted.is_empty() || redacted.chars().count() > MAX_BATCH_REF_CHARS {
        return Err(LedgerError::invalid(
            "scope",
            "integration.invalid_scope",
            "batch scope requires batch_ref of 1..=255 nonblank characters",
        ));
    }
    Ok(redacted)
}

/// Canonical provider keys are ASCII `[A-Za-z0-9._-]`, at most 100 bytes, and
/// contain no redactable PII/credential-like substrings. The same predicate
/// decides when a metric label can be emitted verbatim.
pub fn is_canonical_provider_key(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_PROVIDER_CHARS
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
        && redact_identifier(value) == value
}

/// Metric-safe provider label: canonical keys are preserved verbatim; any
/// other legacy/dirty value collapses to a fixed redacted label.
pub fn normalize_provider_metric_label(value: &str) -> String {
    let trimmed = value.trim();
    if is_canonical_provider_key(trimmed) {
        trimmed.to_string()
    } else {
        "redacted".to_string()
    }
}

fn validate_provider(value: &str) -> Result<String, LedgerError> {
    let trimmed = value.trim();
    if trimmed.is_empty() || trimmed.chars().count() > MAX_PROVIDER_CHARS {
        return Err(LedgerError::invalid(
            "provider_key",
            "integration.invalid_provider",
            "provider_key must be 1..=100 nonblank characters",
        ));
    }
    if !is_canonical_provider_key(trimmed) {
        return Err(LedgerError::invalid(
            "provider_key",
            "integration.invalid_provider",
            "provider_key must contain only ASCII letters, digits, '.', '_' or '-' and must not contain PII or secrets",
        ));
    }
    Ok(trimmed.to_string())
}

fn validate_channel(value: Option<&str>) -> Result<(), LedgerError> {
    const CHANNELS: &[&str] = &["email", "sms", "push", "in_app", "webhook", "connector"];
    match value {
        Some(channel) if CHANNELS.contains(&channel) => Ok(()),
        Some(_) => Err(LedgerError::invalid(
            "channel",
            "integration.invalid_channel",
            "channel must be email, sms, push, in_app, webhook, or connector",
        )),
        None => Ok(()),
    }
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

fn normalize_subject_ref(value: Option<&str>) -> Result<Option<String>, LedgerError> {
    let Some(value) = value else {
        return Ok(None);
    };
    let trimmed = value.trim();
    if trimmed.is_empty() || trimmed.chars().count() > MAX_SUBJECT_REF_CHARS {
        return Err(LedgerError::invalid(
            "subject_ref",
            "integration.invalid_subject_ref",
            format!("subject_ref must be 1..={MAX_SUBJECT_REF_CHARS} nonblank characters"),
        ));
    }
    let redacted = redact_identifier(trimmed);
    if redacted.is_empty() || redacted.chars().count() > MAX_SUBJECT_REF_CHARS {
        return Err(LedgerError::invalid(
            "subject_ref",
            "integration.invalid_subject_ref",
            format!("subject_ref must be 1..={MAX_SUBJECT_REF_CHARS} nonblank characters"),
        ));
    }
    Ok(Some(redacted))
}

fn normalize_correlation_id(value: Option<&str>) -> Result<Option<String>, LedgerError> {
    let Some(value) = value else {
        return Ok(None);
    };
    let trimmed = value.trim();
    if trimmed.is_empty() || trimmed.chars().count() > MAX_CORRELATION_CHARS {
        return Err(LedgerError::invalid(
            "correlation_id",
            "integration.invalid_correlation_id",
            format!("correlation_id must be 1..={MAX_CORRELATION_CHARS} nonblank characters"),
        ));
    }
    let redacted = redact_identifier(trimmed);
    if redacted.chars().count() > MAX_CORRELATION_CHARS {
        return Err(LedgerError::invalid(
            "correlation_id",
            "integration.invalid_correlation_id",
            format!("correlation_id must be 1..={MAX_CORRELATION_CHARS} nonblank characters"),
        ));
    }
    Ok(Some(redacted))
}

fn validate_occurred_at(value: DateTime<Utc>) -> Result<(), LedgerError> {
    if value.timestamp() <= 0 {
        return Err(LedgerError::invalid(
            "occurred_at",
            "integration.invalid_receipt_time",
            "occurred_at must be a positive timestamp",
        ));
    }
    Ok(())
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

async fn receipt_dedupe_key(
    conn: &mut PgConnection,
    provider_key: &str,
    provider_receipt_id: Option<&str>,
    status: ReceiptStatus,
    occurred_at: DateTime<Utc>,
    payload: &Value,
) -> Result<String, LedgerError> {
    // Computed in PostgreSQL so it matches migration 0023's backfill exactly
    // (UTC timestamp format and canonical jsonb payload text).
    let key: String = sqlx::query_scalar(
        "SELECT CASE \
             WHEN $2::text IS NOT NULL THEN \
                 'id:' || encode(sha256(convert_to($1::text || '|' || $2::text, 'UTF8')), 'hex') \
             ELSE \
                 'null:' || encode(sha256(convert_to( \
                     $1::text || '|' || $3::text || '|' || \
                     to_char($4::timestamptz AT TIME ZONE 'UTC', \
                             'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') || '|' || \
                     ($5::jsonb)::text, 'UTF8')), 'hex') \
         END",
    )
    .bind(provider_key)
    .bind(provider_receipt_id)
    .bind(status.as_str())
    .bind(occurred_at)
    .bind(payload)
    .fetch_one(&mut *conn)
    .await?;
    Ok(key)
}

fn truncate_chars(value: &str, max_chars: usize) -> String {
    value.chars().take(max_chars).collect()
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
        dispatch_attempts: row.try_get("dispatch_attempts")?,
        max_attempts: row.try_get("max_attempts")?,
        lease_id: row.try_get("lease_id")?,
        lease_until: row.try_get("lease_until")?,
        fencing_token: row.try_get("fencing_token")?,
        task_id: row.try_get("task_id")?,
        replay_of: row.try_get("replay_of")?,
        replay_depth: row.try_get("replay_depth")?,
        correlation_id: row.try_get("correlation_id")?,
        last_error: row.try_get("last_error")?,
        accepted_at: row.try_get("accepted_at")?,
        processed_at: row.try_get("processed_at")?,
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
