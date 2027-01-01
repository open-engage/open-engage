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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LedgerConfig {
    pub batch_size: usize,
    pub lease_ttl: Duration,
}

impl Default for LedgerConfig {
    fn default() -> Self {
        Self {
            batch_size: 100,
            lease_ttl: Duration::from_secs(60),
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
    pub stale: u64,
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
    let logged_correlation_id = draft.correlation_id.as_deref().map(redact_identifier);
    tracing::debug!(
        organization_ref = guard.organization_ref(),
        deployment_ref = guard.deployment_ref(),
        provider_key = draft.provider_key.as_str(),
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
    tracing::debug!(
        organization_ref = guard.organization_ref(),
        deployment_ref = guard.deployment_ref(),
        provider_key = adapter.provider_key(),
        "starting side-effect ledger tick"
    );
    let mut report = TickReport::default();
    {
        let mut conn = pool.acquire().await?;
        let reclaimed = reclaim_expired(&mut conn, config.batch_size).await?;
        report.reclaimed =
            reclaimed.claimed_requeued + reclaimed.claimed_failed + reclaimed.in_flight_unknown;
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
        tracing::debug!(
            organization_ref = guard.organization_ref(),
            deployment_ref = guard.deployment_ref(),
            side_effect_id = %item.fence.side_effect_id,
            attempt_id = %item.fence.attempt_id,
            correlation_id = item.attempt.correlation_id.as_deref().unwrap_or(""),
            provider_key = item.attempt.provider_key.as_str(),
            "dispatching side effect attempt"
        );
        let result = match adapter.execute(&item.attempt).await {
            Ok(receipt) => receipt_result(receipt),
            Err(error) => adapter_result(error),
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
