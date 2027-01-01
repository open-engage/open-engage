//! Unified side-effect ledger runtime (INT-001).
//!
//! Thin adapter-facing runtime over `open_engage_storage::integration`: provider
//! adapters stay pure, the claim/outcome commits use DUR-001 leases + fencing,
//! and ambiguous outcomes are never blindly retried.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use sqlx::{PgConnection, PgPool};
use tracing::Instrument;
use uuid::Uuid;

pub use open_engage_storage::integration::*;
use serde_json::Value;

pub trait SideEffectAdapter: Send + Sync {
    fn provider_key(&self) -> &str;
    fn idempotency_capable(&self) -> bool;
    fn build_idempotency_key(&self, intent: &SideEffectIntent) -> IdempotencyKey;
    fn execute<'a>(
        &'a self,
        attempt: &'a SideEffectAttempt,
    ) -> Pin<Box<dyn Future<Output = Result<ProviderReceipt, AdapterError>> + Send + 'a>>;
    fn reconcile<'a>(
        &'a self,
        intent: &'a SideEffectIntent,
    ) -> Pin<Box<dyn Future<Output = Result<Option<ProviderReceipt>, AdapterError>> + Send + 'a>>
    {
        Box::pin(async move {
            let _ = intent;
            Ok(None)
        })
    }
}

impl<T: SideEffectAdapter + ?Sized> SideEffectAdapter for Arc<T> {
    fn provider_key(&self) -> &str {
        (**self).provider_key()
    }

    fn idempotency_capable(&self) -> bool {
        (**self).idempotency_capable()
    }

    fn build_idempotency_key(&self, intent: &SideEffectIntent) -> IdempotencyKey {
        (**self).build_idempotency_key(intent)
    }

    fn execute<'a>(
        &'a self,
        attempt: &'a SideEffectAttempt,
    ) -> Pin<Box<dyn Future<Output = Result<ProviderReceipt, AdapterError>> + Send + 'a>> {
        (**self).execute(attempt)
    }

    fn reconcile<'a>(
        &'a self,
        intent: &'a SideEffectIntent,
    ) -> Pin<Box<dyn Future<Output = Result<Option<ProviderReceipt>, AdapterError>> + Send + 'a>>
    {
        (**self).reconcile(intent)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdapterError {
    Config(String),
    Retryable {
        reason: String,
        retry_after_secs: Option<u64>,
    },
    Permanent {
        reason: String,
        http_status: Option<i32>,
    },
    Ambiguous {
        reason: String,
        http_status: Option<i32>,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct ProviderReceipt {
    pub provider_receipt_id: Option<String>,
    pub outcome: OutcomeClass,
    pub http_status: Option<i32>,
    pub response_excerpt: Option<String>,
    pub receipt_payload: Option<Value>,
}

#[derive(Debug, Clone)]
pub struct IntentDraft {
    pub kind: SideEffectKind,
    pub provider_key: String,
    pub connection_id: Option<Uuid>,
    pub channel: Option<String>,
    pub subject_ref: Option<String>,
    pub dedupe_key: String,
    pub payload_ref: Value,
    pub due_at: Option<DateTime<Utc>>,
    pub max_attempts: Option<i32>,
    pub correlation_id: Option<String>,
}

pub const MAX_ADAPTER_TIMEOUT: Duration = Duration::from_secs(24 * 60 * 60);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LedgerConfig {
    pub batch_size: usize,
    pub lease_ttl: Duration,
    pub adapter_timeout: Duration,
}

impl Default for LedgerConfig {
    fn default() -> Self {
        Self {
            batch_size: 100,
            lease_ttl: Duration::from_secs(60),
            adapter_timeout: Duration::from_secs(30),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TickReport {
    pub claimed: u64,
    pub accepted: u64,
    pub processed: u64,
    pub retry_scheduled: u64,
    pub failed: u64,
    pub unknown: u64,
    pub needs_review: u64,
    pub reclaimed: u64,
    pub reconciled: u64,
    pub stale: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReconcileOutcome {
    Reconciled {
        receipt_id: Uuid,
        status: SideEffectStatus,
    },
    NoRecord,
    Unsupported,
    NotApplicable,
    Inconclusive,
    AdapterError {
        retryable: bool,
    },
}

fn validate_adapter_timeout(timeout: Duration) -> Result<(), LedgerError> {
    if timeout.is_zero() || timeout > MAX_ADAPTER_TIMEOUT {
        return Err(LedgerError::invalid(
            "adapter_timeout",
            "integration.invalid_adapter_timeout",
            "adapter_timeout must be greater than zero and at most 24 hours",
        ));
    }
    Ok(())
}

fn capability_supports_reconcile(capability: &ProviderCapability) -> bool {
    capability.reconcile_query == "supported_unverified" && capability.receipt_status_verified
}

/// Ask a provider adapter to look up a previously ambiguous intent. Only a
/// capability with both a reconciliation query and verified receipts allows a
/// provider call; a proven processed result records a verified receipt and
/// advances unknown/needs_review intents to processed.
pub async fn reconcile_intent(
    pool: &PgPool,
    adapter: &dyn SideEffectAdapter,
    side_effect_id: Uuid,
    config: LedgerConfig,
) -> Result<ReconcileOutcome, LedgerError> {
    validate_adapter_timeout(config.adapter_timeout)?;
    let mut conn = pool.acquire().await?;
    let intent = get_intent(&mut conn, side_effect_id).await?;
    if adapter.provider_key().trim() != intent.provider_key {
        return Err(LedgerError::invalid(
            "provider_key",
            "integration.invalid_provider",
            "adapter provider_key does not match intent provider_key",
        ));
    }
    let capability = get_capability(&mut conn, &intent.provider_key).await?;
    drop(conn);
    if !capability_supports_reconcile(&capability) {
        return Ok(ReconcileOutcome::Unsupported);
    }
    reconcile_intent_inner(pool, adapter, intent, config.adapter_timeout).await
}

async fn reconcile_intent_inner(
    pool: &PgPool,
    adapter: &dyn SideEffectAdapter,
    intent: SideEffectIntent,
    timeout: Duration,
) -> Result<ReconcileOutcome, LedgerError> {
    if !matches!(
        intent.status,
        SideEffectStatus::Unknown | SideEffectStatus::NeedsReview
    ) {
        return Ok(ReconcileOutcome::NotApplicable);
    }
    let logged_correlation = intent
        .correlation_id
        .as_deref()
        .map(redact_identifier)
        .unwrap_or_default();
    let span = tracing::info_span!(
        "delivery.reconcile",
        side_effect_id = %intent.side_effect_id,
        correlation_id = logged_correlation.as_str(),
        provider_key = %redact_identifier(&intent.provider_key),
    );
    let reply = tokio::time::timeout(timeout, adapter.reconcile(&intent).instrument(span)).await;
    let receipt = match reply {
        Err(_) => {
            return Ok(ReconcileOutcome::AdapterError { retryable: true });
        }
        Ok(Err(error)) => {
            return Ok(ReconcileOutcome::AdapterError {
                retryable: matches!(
                    error,
                    AdapterError::Retryable { .. } | AdapterError::Ambiguous { .. }
                ),
            });
        }
        Ok(Ok(None)) => return Ok(ReconcileOutcome::NoRecord),
        Ok(Ok(Some(receipt))) => receipt,
    };
    if receipt.outcome != OutcomeClass::Processed {
        return Ok(ReconcileOutcome::Inconclusive);
    }
    let mut conn = pool.acquire().await?;
    let attempt_id = latest_attempt_id(&mut conn, intent.side_effect_id).await?;
    let payload = receipt
        .receipt_payload
        .unwrap_or_else(|| serde_json::json!({"source": "reconciliation"}));
    let recorded = record_receipt(
        &mut conn,
        NewReceipt {
            side_effect_id: Some(intent.side_effect_id),
            attempt_id,
            provider_key: intent.provider_key.clone(),
            provider_receipt_id: receipt.provider_receipt_id,
            status: ReceiptStatus::Processed,
            verified: true,
            occurred_at: Utc::now(),
            payload,
        },
    )
    .await?;
    Ok(ReconcileOutcome::Reconciled {
        receipt_id: recorded.receipt().receipt_id,
        status: SideEffectStatus::Processed,
    })
}

/// Derive the idempotency key through the adapter and create/dedupe the intent.
/// The deployment context guard makes the ADR-019 database/deployment scope
/// boundary explicit at this runtime entry point.
pub async fn create_intent_for_adapter(
    conn: &mut PgConnection,
    adapter: &dyn SideEffectAdapter,
    context: &DeploymentContext,
    draft: IntentDraft,
) -> Result<CreateOutcome, LedgerError> {
    let guard = context.guard()?;
    let logged_organization = redact_identifier(guard.organization_ref());
    let logged_deployment = redact_identifier(guard.deployment_ref());
    let logged_provider = redact_identifier(draft.provider_key.trim());
    let logged_correlation_id = draft.correlation_id.as_deref().map(redact_identifier);
    tracing::debug!(
        organization_ref = logged_organization.as_str(),
        deployment_ref = logged_deployment.as_str(),
        provider_key = logged_provider.as_str(),
        correlation_id = logged_correlation_id.as_deref().unwrap_or(""),
        "creating side-effect intent"
    );
    let provider_key = draft.provider_key.trim().to_string();
    if adapter.provider_key().trim() != provider_key {
        return Err(LedgerError::invalid(
            "provider_key",
            "integration.invalid_provider",
            "adapter provider_key does not match intent draft provider_key",
        ));
    }
    let now = Utc::now();
    let due_at = draft.due_at.unwrap_or(now);
    let provisional = SideEffectIntent {
        side_effect_id: Uuid::now_v7(),
        kind: draft.kind,
        provider_key: provider_key.clone(),
        connection_id: draft.connection_id,
        channel: draft.channel.clone(),
        subject_ref: draft
            .subject_ref
            .as_deref()
            .map(|value| redact_identifier(value.trim())),
        dedupe_key: draft.dedupe_key.clone(),
        idempotency_key: IdempotencyKey(String::new()),
        payload_ref: draft.payload_ref.clone(),
        payload_sha256: vec![0; 32],
        status: SideEffectStatus::Pending,
        due_at,
        attempts: 0,
        max_attempts: draft.max_attempts.unwrap_or(DEFAULT_MAX_ATTEMPTS),
        lease_id: None,
        lease_until: None,
        fencing_token: 0,
        task_id: None,
        replay_of: None,
        replay_depth: 0,
        correlation_id: draft.correlation_id.clone(),
        last_error: None,
        accepted_at: None,
        processed_at: None,
        created_at: now,
        updated_at: now,
        dispatch_attempts: 0,
    };
    let idempotency_key = adapter.build_idempotency_key(&provisional);
    let new_intent = NewIntent {
        kind: draft.kind,
        provider_key,
        connection_id: draft.connection_id,
        channel: draft.channel,
        subject_ref: draft.subject_ref,
        dedupe_key: draft.dedupe_key,
        idempotency_key,
        payload_ref: draft.payload_ref,
        due_at: Some(due_at),
        max_attempts: draft.max_attempts,
        replay_of: None,
        correlation_id: draft.correlation_id,
    };
    create_intent(conn, new_intent).await
}

/// Read the verified capability and classify an ambiguous outcome. Retry only
/// when both the adapter and the DB capability claim verified idempotency.
pub async fn classify_ambiguity_for_adapter(
    conn: &mut PgConnection,
    adapter: &dyn SideEffectAdapter,
    side_effect_id: Uuid,
) -> Result<AmbiguityDecision, LedgerError> {
    let intent = get_intent(&mut *conn, side_effect_id).await?;
    let capability = get_capability(&mut *conn, &intent.provider_key).await?;
    let proves =
        provider_proves_idempotency(adapter.idempotency_capable(), capability.idempotent_send);
    classify_ambiguity(conn, side_effect_id, proves).await
}

/// Reclaim expired leases, automatically classify provider-scoped ambiguous
/// outcomes (conservatively: `needs_review` unless the provider proves
/// idempotency), then claim a bounded provider-scoped batch, call the adapter
/// outside the DB connection, and commit each fenced result. Stale workers are
/// counted, not applied.
pub async fn tick(
    pool: &PgPool,
    adapter: &dyn SideEffectAdapter,
    config: LedgerConfig,
    context: &DeploymentContext,
) -> Result<TickReport, LedgerError> {
    let guard = context.guard()?;
    if config.batch_size == 0 || config.batch_size > MAX_BATCH_SIZE {
        return Err(LedgerError::invalid(
            "batch_size",
            "integration.invalid_batch_size",
            format!("batch_size must be between 1 and {MAX_BATCH_SIZE}"),
        ));
    }
    if config.lease_ttl.is_zero() || config.lease_ttl > MAX_LEASE_TTL {
        return Err(LedgerError::invalid(
            "lease_ttl",
            "integration.invalid_lease_ttl",
            "lease_ttl must be greater than zero and at most 24 hours",
        ));
    }
    validate_adapter_timeout(config.adapter_timeout)?;
    let logged_organization = redact_identifier(guard.organization_ref());
    let logged_deployment = redact_identifier(guard.deployment_ref());
    let logged_provider = redact_identifier(adapter.provider_key());
    tracing::debug!(
        organization_ref = logged_organization.as_str(),
        deployment_ref = logged_deployment.as_str(),
        provider_key = logged_provider.as_str(),
        "starting side-effect ledger tick"
    );
    let mut report = TickReport::default();
    {
        let mut conn = pool.acquire().await?;
        let reclaimed = reclaim_expired(&mut conn, config.batch_size).await?;
        report.reclaimed = reclaimed.claimed_requeued
            + reclaimed.claimed_failed
            + reclaimed.in_flight_unknown
            + reclaimed.processed;
    }
    let reconcile_candidates = {
        let mut conn = pool.acquire().await?;
        let capability = get_capability(&mut conn, adapter.provider_key()).await?;
        if capability_supports_reconcile(&capability) {
            list_intents_by_status_for_provider(
                &mut conn,
                adapter.provider_key(),
                &["unknown", "needs_review"],
                config.batch_size,
            )
            .await?
        } else {
            Vec::new()
        }
    };
    for intent in reconcile_candidates {
        if let ReconcileOutcome::Reconciled { .. } =
            reconcile_intent_inner(pool, adapter, intent, config.adapter_timeout).await?
        {
            report.reconciled += 1;
        }
    }
    {
        let mut conn = pool.acquire().await?;
        // Reclaimed in-flight attempts and any prior ambiguous outcomes for
        // this provider are classified automatically; unproven providers go to
        // manual review and are never blindly retried.
        let ambiguous = list_intents_by_status_for_provider(
            &mut conn,
            adapter.provider_key(),
            &["unknown"],
            config.batch_size,
        )
        .await?;
        for intent in ambiguous {
            match classify_ambiguity_for_adapter(&mut conn, adapter, intent.side_effect_id).await {
                Ok(decision) => {
                    if decision.retried {
                        report.retry_scheduled += 1;
                    } else {
                        report.needs_review += 1;
                    }
                }
                Err(error) if error.code() == "integration.invalid_transition" => {}
                Err(error) => return Err(error),
            }
        }
    }
    let claimed = {
        let mut conn = pool.acquire().await?;
        claim_due_for_provider(
            &mut conn,
            adapter.provider_key(),
            config.batch_size,
            config.lease_ttl,
        )
        .await?
    };
    report.claimed = claimed.len() as u64;
    for item in claimed {
        {
            let mut conn = pool.acquire().await?;
            match mark_in_flight(&mut conn, &item.fence).await {
                Ok(()) => {}
                Err(error) if error.code() == "integration.stale_lease" => {
                    report.stale += 1;
                    continue;
                }
                Err(error) => return Err(error),
            }
        }
        let logged_correlation = item
            .attempt
            .correlation_id
            .as_deref()
            .map(redact_identifier)
            .unwrap_or_default();
        let logged_attempt_provider = redact_identifier(&item.attempt.provider_key);
        tracing::debug!(
            organization_ref = logged_organization.as_str(),
            deployment_ref = logged_deployment.as_str(),
            side_effect_id = %item.fence.side_effect_id,
            attempt_id = %item.fence.attempt_id,
            correlation_id = logged_correlation.as_str(),
            provider_key = logged_attempt_provider.as_str(),
            "dispatching side effect attempt"
        );
        let attempt_span = tracing::info_span!(
            "delivery.attempt",
            side_effect_id = %item.fence.side_effect_id,
            attempt_id = %item.fence.attempt_id,
            correlation_id = logged_correlation.as_str(),
            provider_key = %redact_identifier(&item.attempt.provider_key),
        );
        let result = match tokio::time::timeout(
            config.adapter_timeout,
            adapter.execute(&item.attempt).instrument(attempt_span),
        )
        .await
        {
            Ok(Ok(receipt)) => receipt_result(receipt),
            Ok(Err(error)) => adapter_result(error),
            Err(_) => timeout_result(config.adapter_timeout),
        };
        let mut conn = pool.acquire().await?;
        let recorded = match record_attempt_result(&mut conn, &item.fence, result).await {
            Ok(recorded) => recorded,
            Err(error) if error.code() == "integration.stale_lease" => {
                report.stale += 1;
                continue;
            }
            Err(error) => return Err(error),
        };
        match recorded.status {
            SideEffectStatus::Accepted => report.accepted += 1,
            SideEffectStatus::Processed => report.processed += 1,
            SideEffectStatus::Pending => report.retry_scheduled += 1,
            SideEffectStatus::Failed => report.failed += 1,
            SideEffectStatus::Unknown => {
                report.unknown += 1;
                match classify_ambiguity_for_adapter(&mut conn, adapter, item.fence.side_effect_id)
                    .await
                {
                    Ok(decision) => {
                        if decision.retried {
                            report.retry_scheduled += 1;
                        } else {
                            report.needs_review += 1;
                        }
                    }
                    Err(error) if error.code() == "integration.invalid_transition" => {}
                    Err(error) => return Err(error),
                }
            }
            _ => {}
        }
    }
    Ok(report)
}

fn receipt_result(receipt: ProviderReceipt) -> AttemptResult {
    let mut result = AttemptResult::new(receipt.outcome);
    result.http_status = receipt.http_status;
    result.provider_ref = receipt.provider_receipt_id;
    result.response_excerpt = receipt.response_excerpt;
    result.receipt_payload = receipt.receipt_payload;
    result
}

fn timeout_result(timeout: Duration) -> AttemptResult {
    let mut result = AttemptResult::new(OutcomeClass::Unknown);
    result.error = Some(format!(
        "adapter timed out after {} ms",
        timeout.as_millis()
    ));
    result.error_code = Some("adapter_timeout".to_string());
    result.retryable = Some(false);
    result
}

fn adapter_result(error: AdapterError) -> AttemptResult {
    match error {
        AdapterError::Config(reason) => {
            let mut result = AttemptResult::new(OutcomeClass::PermanentFailure);
            result.error = Some(reason);
            result.error_code = Some("adapter_config".to_string());
            result.retryable = Some(false);
            result
        }
        AdapterError::Retryable {
            reason,
            retry_after_secs,
        } => {
            let mut result = AttemptResult::new(OutcomeClass::RetryableFailure);
            result.error = Some(reason);
            result.error_code = Some("adapter_retryable".to_string());
            result.retryable = Some(true);
            result.retry_after_secs = retry_after_secs;
            result
        }
        AdapterError::Permanent {
            reason,
            http_status,
        } => {
            let mut result = AttemptResult::new(OutcomeClass::PermanentFailure);
            result.error = Some(reason);
            result.error_code = Some("adapter_permanent".to_string());
            result.retryable = Some(false);
            result.http_status = http_status;
            result
        }
        AdapterError::Ambiguous {
            reason,
            http_status,
        } => {
            let mut result = AttemptResult::new(OutcomeClass::Unknown);
            result.error = Some(reason);
            result.error_code = Some("adapter_ambiguous".to_string());
            result.retryable = Some(false);
            result.http_status = http_status;
            result
        }
    }
}

// ---------------------------------------------------------------------------
// INT-004 provider capability matrix and retry decision (OQ-15)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Capability {
    Supported,
    Unsupported,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReceiptGranularity {
    AcceptedOnly,
    AcceptedAndProcessed,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallbackKind {
    SignatureVerified,
    None,
    Unknown,
}

/// Declared external-provider guarantees (see
/// `docs/engineering/provider-capability-matrix.md`, OQ-15). Missing primary
/// documentation is recorded as `Unknown`, never assumed supported.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProviderCapabilities {
    pub idempotency_keys: Capability,
    pub remote_deletion: Capability,
    pub receipts: ReceiptGranularity,
    pub callback_verification: CallbackKind,
}

pub trait ProviderContract {
    fn capabilities(&self) -> ProviderCapabilities;
    /// Timeout during execute after dispatch is Unknown unless the adapter
    /// can prove the request was never sent or provider idempotency verified.
    fn classify_timeout(&self) -> OutcomeClass {
        OutcomeClass::Unknown
    }
}

/// Conservative capability matrix per provider key. Unlisted providers are
/// Unknown for every dimension (fails closed to manual review).
pub fn provider_capabilities(provider_key: &str) -> ProviderCapabilities {
    let unknown = ProviderCapabilities {
        idempotency_keys: Capability::Unknown,
        remote_deletion: Capability::Unknown,
        receipts: ReceiptGranularity::Unknown,
        callback_verification: CallbackKind::Unknown,
    };
    match provider_key {
        "ses" => ProviderCapabilities {
            idempotency_keys: Capability::Unsupported,
            remote_deletion: Capability::Unsupported,
            receipts: ReceiptGranularity::AcceptedOnly,
            callback_verification: CallbackKind::SignatureVerified,
        },
        "twilio" => ProviderCapabilities {
            idempotency_keys: Capability::Unsupported,
            remote_deletion: Capability::Unsupported,
            receipts: ReceiptGranularity::AcceptedAndProcessed,
            callback_verification: CallbackKind::SignatureVerified,
        },
        "fcm" | "apns" => ProviderCapabilities {
            idempotency_keys: Capability::Unknown,
            remote_deletion: Capability::Unknown,
            receipts: ReceiptGranularity::Unknown,
            callback_verification: CallbackKind::None,
        },
        "webhook" => ProviderCapabilities {
            idempotency_keys: Capability::Unsupported,
            remote_deletion: Capability::Unknown,
            receipts: ReceiptGranularity::AcceptedOnly,
            callback_verification: CallbackKind::SignatureVerified,
        },
        "meta" | "google_ads" | "tiktok" | "google_analytics" | "hubspot"
        | "mailchimp" | "slack" => ProviderCapabilities {
            idempotency_keys: Capability::Unknown,
            remote_deletion: Capability::Unknown,
            receipts: ReceiptGranularity::Unknown,
            callback_verification: CallbackKind::None,
        },
        _ => unknown,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryDecision {
    /// Explicitly retryable and safe (no side effect occurred or verified
    /// idempotency proof exists).
    Retry,
    /// Not safe to retry automatically; route to manual review/unknown.
    ManualReview,
    /// Permanent failure, no retry.
    Fail,
}

/// Central retry decision consumed by ledger/adapters. Unsafe automatic
/// retries are impossible by construction:
/// - unknown outcome retries ONLY with verified idempotency capability;
/// - missing/unknown capability fails closed to manual review.
pub fn decide_retry(
    capabilities: &ProviderCapabilities,
    outcome: OutcomeClass,
    idempotency_verified: bool,
) -> RetryDecision {
    match outcome {
        OutcomeClass::Processed | OutcomeClass::Accepted => RetryDecision::Fail,
        OutcomeClass::PermanentFailure => RetryDecision::Fail,
        OutcomeClass::RetryableFailure => match capabilities.idempotency_keys {
            Capability::Supported if idempotency_verified => RetryDecision::Retry,
            Capability::Unsupported => RetryDecision::Retry,
            Capability::Unknown => RetryDecision::ManualReview,
            Capability::Supported => RetryDecision::ManualReview,
        },
        OutcomeClass::Unknown => match capabilities.idempotency_keys {
            Capability::Supported if idempotency_verified => RetryDecision::Retry,
            _ => RetryDecision::ManualReview,
        },
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod capability_tests {
    use super::*;

    #[test]
    fn unknown_provider_fails_closed_and_timeout_is_unknown() {
        let caps = provider_capabilities("mystery_provider");
        assert_eq!(caps.idempotency_keys, Capability::Unknown);
        assert_eq!(
            decide_retry(&caps, OutcomeClass::Unknown, true),
            RetryDecision::ManualReview
        );
        assert_eq!(
            decide_retry(&caps, OutcomeClass::RetryableFailure, false),
            RetryDecision::ManualReview
        );
    }

    #[test]
    fn retry_table_never_retries_unknown_without_verified_idempotency() {
        for provider in ["ses", "twilio", "webhook", "meta", "unknown"] {
            let caps = provider_capabilities(provider);
            assert_eq!(
                decide_retry(&caps, OutcomeClass::Unknown, false),
                RetryDecision::ManualReview,
                "{provider}"
            );
            if caps.idempotency_keys != Capability::Supported {
                assert_eq!(
                    decide_retry(&caps, OutcomeClass::Unknown, true),
                    RetryDecision::ManualReview,
                    "{provider}"
                );
            }
            assert_eq!(
                decide_retry(&caps, OutcomeClass::PermanentFailure, true),
                RetryDecision::Fail
            );
        }
        let supported = ProviderCapabilities {
            idempotency_keys: Capability::Supported,
            remote_deletion: Capability::Unsupported,
            receipts: ReceiptGranularity::AcceptedAndProcessed,
            callback_verification: CallbackKind::SignatureVerified,
        };
        assert_eq!(
            decide_retry(&supported, OutcomeClass::Unknown, true),
            RetryDecision::Retry
        );
        assert_eq!(
            decide_retry(&supported, OutcomeClass::Unknown, false),
            RetryDecision::ManualReview
        );
    }
}
