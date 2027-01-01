#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::explicit_auto_deref,
    clippy::err_expect
)]

//! INT-001 unified side-effect ledger integration and unit tests on disposable
//! PostgreSQL 18.
//!
//! Run against disposable PostgreSQL:
//!   OPENENGAGE_TEST_DATABASE_URL=... cargo test -p open-engage-engine \
//!     --test side_effect_ledger -- --test-threads=1

use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::Utc;
use open_engage_engine::integration::{
    claim_due, claim_due_for_provider, classify_ambiguity, classify_ambiguity_for_adapter,
    cleanup_retention, create_intent_for_adapter, get_intent, list_intents_by_status,
    list_intents_by_status_for_provider, list_recovery_queue, list_unknown_intents, mark_in_flight,
    provider_proves_idempotency, reclaim_expired, reconcile_intent, record_attempt_result,
    record_receipt, resolve_disposition, resolve_disposition_batch, retry_delay_with_jitter, tick,
    AdapterError, AttemptOutcome, AttemptResult, CleanupReport, CreateOutcome, DeploymentContext,
    DispositionAction, DispositionScope, IdempotencyKey, IdempotentSend, IntentDraft, LedgerConfig,
    LedgerError, NewDisposition, NewDispositionBatch, NewReceipt, OutcomeClass, ProviderReceipt,
    ReceiptOutcome, ReceiptStatus, ReconcileOutcome, SideEffectAdapter, SideEffectAttempt,
    SideEffectIntent, SideEffectKind, SideEffectStatus, MAX_REPLAY_DEPTH,
};
use open_engage_storage::metrics::{integration_ledger_metrics, DISPATCH_ATTEMPT_BUCKETS};
use open_engage_storage::redaction::{validate_payload_ref, REDACTED};
use open_engage_storage::security::{append_audit, audit_entry_hash, NewAudit};
use open_engage_testkit::TestDb;
use serde_json::json;
use tokio::sync::Barrier;
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

type AuditRow = (
    serde_json::Value,
    String,
    String,
    String,
    chrono::DateTime<Utc>,
    String,
    Option<String>,
    Option<String>,
);

async fn finish(db: TestDb, result: TestResult) -> TestResult {
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[derive(Clone, Default)]
struct LogCapture {
    lines: Arc<Mutex<Vec<String>>>,
    next_span: Arc<AtomicU64>,
}

impl LogCapture {
    fn lines(&self) -> Vec<String> {
        self.lines.lock().expect("log capture lock").clone()
    }
}

struct CaptureVisitor(String);

impl tracing::field::Visit for CaptureVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        use std::fmt::Write;
        let _ = write!(self.0, " {}={value:?}", field.name());
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        use std::fmt::Write;
        let _ = write!(self.0, " {}={value}", field.name());
    }
}

impl tracing::Subscriber for LogCapture {
    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        let id = self.next_span.fetch_add(1, Ordering::Relaxed) + 1;
        let mut visitor = CaptureVisitor(format!("SPAN {}", span.metadata().name()));
        span.record(&mut visitor);
        self.lines.lock().expect("log capture lock").push(visitor.0);
        tracing::span::Id::from_u64(id)
    }

    fn record(&self, span: &tracing::span::Id, values: &tracing::span::Record<'_>) {
        let mut visitor = CaptureVisitor(format!("RECORD span={}", span.into_u64()));
        values.record(&mut visitor);
        self.lines.lock().expect("log capture lock").push(visitor.0);
    }

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        let mut visitor = CaptureVisitor(event.metadata().name().to_string());
        event.record(&mut visitor);
        self.lines.lock().expect("log capture lock").push(visitor.0);
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

#[derive(Debug, Clone)]
struct CallRecord {
    side_effect_id: Uuid,
    attempt_id: Uuid,
    attempt_no: i32,
    idempotency_key: String,
    payload: serde_json::Value,
}

enum FakeResponse {
    Receipt(ProviderReceipt),
    Error(AdapterError),
}

struct FakeAdapter {
    provider: String,
    idempotent: bool,
    calls: Mutex<Vec<CallRecord>>,
    responses: Mutex<VecDeque<FakeResponse>>,
    hang: Mutex<Option<Duration>>,
    reconcile_calls: Mutex<Vec<Uuid>>,
    reconcile_responses: Mutex<VecDeque<Result<Option<ProviderReceipt>, AdapterError>>>,
    reconcile_hang: Mutex<Option<Duration>>,
}

impl FakeAdapter {
    fn new(provider: &str) -> Arc<Self> {
        Arc::new(Self {
            provider: provider.to_string(),
            idempotent: false,
            calls: Mutex::new(Vec::new()),
            responses: Mutex::new(VecDeque::new()),
            hang: Mutex::new(None),
            reconcile_calls: Mutex::new(Vec::new()),
            reconcile_responses: Mutex::new(VecDeque::new()),
            reconcile_hang: Mutex::new(None),
        })
    }

    fn reconcile_processed(&self, receipt_id: &str) {
        self.reconcile_responses
            .lock()
            .unwrap()
            .push_back(Ok(Some(ProviderReceipt {
                provider_receipt_id: Some(receipt_id.to_string()),
                outcome: OutcomeClass::Processed,
                http_status: Some(200),
                response_excerpt: Some("reconciled processed".to_string()),
                receipt_payload: Some(json!({"status": "processed"})),
            })));
    }

    fn reconcile_none(&self) {
        self.reconcile_responses.lock().unwrap().push_back(Ok(None));
    }

    fn reconcile_error(&self, error: AdapterError) {
        self.reconcile_responses
            .lock()
            .unwrap()
            .push_back(Err(error));
    }

    fn reconcile_hang(&self, duration: Duration) {
        *self.reconcile_hang.lock().unwrap() = Some(duration);
    }

    fn reconcile_calls(&self) -> Vec<Uuid> {
        self.reconcile_calls.lock().unwrap().clone()
    }

    fn clear_reconcile_responses(&self) {
        self.reconcile_responses.lock().unwrap().clear();
    }

    fn hang(&self, duration: Duration) {
        *self.hang.lock().unwrap() = Some(duration);
    }

    fn idempotent(mut self: Arc<Self>) -> Arc<Self> {
        if let Some(inner) = Arc::get_mut(&mut self) {
            inner.idempotent = true;
        }
        self
    }

    fn push(&self, response: FakeResponse) {
        self.responses.lock().unwrap().push_back(response);
    }

    fn accept(&self, receipt_id: &str) {
        self.push(FakeResponse::Receipt(ProviderReceipt {
            provider_receipt_id: Some(receipt_id.to_string()),
            outcome: OutcomeClass::Accepted,
            http_status: Some(202),
            response_excerpt: Some("accepted".to_string()),
            receipt_payload: Some(json!({"status": "accepted"})),
        }));
    }

    fn processed(&self, receipt_id: &str) {
        self.push(FakeResponse::Receipt(ProviderReceipt {
            provider_receipt_id: Some(receipt_id.to_string()),
            outcome: OutcomeClass::Processed,
            http_status: Some(200),
            response_excerpt: Some("processed".to_string()),
            receipt_payload: Some(json!({"status": "processed"})),
        }));
    }

    fn error(&self, error: AdapterError) {
        self.push(FakeResponse::Error(error));
    }

    fn calls(&self) -> Vec<CallRecord> {
        self.calls.lock().unwrap().clone()
    }
}

impl SideEffectAdapter for FakeAdapter {
    fn provider_key(&self) -> &str {
        &self.provider
    }

    fn idempotency_capable(&self) -> bool {
        self.idempotent
    }

    fn build_idempotency_key(&self, intent: &SideEffectIntent) -> IdempotencyKey {
        IdempotencyKey::derive(self.provider_key(), &intent.dedupe_key)
    }

    fn execute<'a>(
        &'a self,
        attempt: &'a SideEffectAttempt,
    ) -> Pin<Box<dyn Future<Output = Result<ProviderReceipt, AdapterError>> + Send + 'a>> {
        self.calls.lock().unwrap().push(CallRecord {
            side_effect_id: attempt.side_effect_id,
            attempt_id: attempt.attempt_id,
            attempt_no: attempt.attempt_no,
            idempotency_key: attempt.idempotency_key.0.clone(),
            payload: attempt.payload_ref.clone(),
        });
        let response = self.responses.lock().unwrap().pop_front();
        let hang = *self.hang.lock().unwrap();
        Box::pin(async move {
            if let Some(duration) = hang {
                tokio::time::sleep(duration).await;
            }
            match response {
                Some(FakeResponse::Receipt(receipt)) => Ok(receipt),
                Some(FakeResponse::Error(error)) => Err(error),
                None => Err(AdapterError::Config("no fake response queued".into())),
            }
        })
    }

    fn reconcile<'a>(
        &'a self,
        intent: &'a SideEffectIntent,
    ) -> Pin<Box<dyn Future<Output = Result<Option<ProviderReceipt>, AdapterError>> + Send + 'a>>
    {
        self.reconcile_calls
            .lock()
            .unwrap()
            .push(intent.side_effect_id);
        let response = self.reconcile_responses.lock().unwrap().pop_front();
        let hang = *self.reconcile_hang.lock().unwrap();
        Box::pin(async move {
            if let Some(duration) = hang {
                tokio::time::sleep(duration).await;
            }
            match response {
                Some(result) => result,
                None => Ok(None),
            }
        })
    }
}

fn context() -> DeploymentContext {
    DeploymentContext::new("test-org", "test-deployment").expect("valid deployment context")
}

fn draft(provider: &str, dedupe: &str, payload: serde_json::Value) -> IntentDraft {
    IntentDraft {
        kind: SideEffectKind::ChannelSend,
        provider_key: provider.to_string(),
        connection_id: None,
        channel: Some("email".to_string()),
        subject_ref: None,
        dedupe_key: dedupe.to_string(),
        payload_ref: payload,
        due_at: None,
        max_attempts: None,
        correlation_id: Some(format!("corr-{dedupe}")),
    }
}

async fn create_with(
    pool: &sqlx::PgPool,
    adapter: &FakeAdapter,
    draft: IntentDraft,
) -> Result<CreateOutcome, LedgerError> {
    let mut conn = pool.acquire().await.map_err(LedgerError::from)?;
    create_intent_for_adapter(&mut conn, adapter, &context(), draft).await
}

async fn seed_user(
    pool: &sqlx::PgPool,
    role: Option<&str>,
    status: &str,
) -> Result<Uuid, sqlx::Error> {
    let user_id: Uuid = sqlx::query_scalar(
        "INSERT INTO app.users (email, display_name, status) \
         VALUES ($1, 'Ledger Operator', $2) RETURNING user_id",
    )
    .bind(format!("ledger-{}@example.test", Uuid::now_v7()))
    .bind(status)
    .fetch_one(pool)
    .await?;
    if let Some(role) = role {
        sqlx::query("INSERT INTO app.roles (user_id, role) VALUES ($1, $2)")
            .bind(user_id)
            .bind(role)
            .execute(pool)
            .await?;
    }
    Ok(user_id)
}

async fn seed_api_key(
    pool: &sqlx::PgPool,
    created_by: Uuid,
    scopes: &[&str],
    status: &str,
    expires_at: Option<chrono::DateTime<Utc>>,
) -> Result<Uuid, sqlx::Error> {
    let key_hash = format!("{}{}", Uuid::now_v7().simple(), Uuid::now_v7().simple());
    let scopes: Vec<String> = scopes.iter().map(|scope| (*scope).to_string()).collect();
    sqlx::query_scalar(
        "INSERT INTO app.api_keys \
         (name, key_prefix, key_hash, scopes, status, created_by, expires_at) \
         VALUES ('ledger test key', 'ledg', $1, $2, $3, $4, $5) RETURNING api_key_id",
    )
    .bind(&key_hash)
    .bind(&scopes)
    .bind(status)
    .bind(created_by)
    .bind(expires_at)
    .fetch_one(pool)
    .await
}

async fn seed_admin_user(pool: &sqlx::PgPool) -> Result<Uuid, sqlx::Error> {
    seed_user(pool, Some("admin"), "active").await
}

async fn apply_status_update(
    pool: &sqlx::PgPool,
    id: Uuid,
    status: SideEffectStatus,
) -> Result<(), sqlx::Error> {
    let needs_lease = matches!(
        status,
        SideEffectStatus::Claimed | SideEffectStatus::InFlight
    );
    if needs_lease {
        sqlx::query(
            "UPDATE integration.side_effects \
             SET status = $2, \
                 lease_id = COALESCE(lease_id, uuidv7()), \
                 lease_until = COALESCE(lease_until, now() + interval '1 hour'), \
                 updated_at = now() \
             WHERE side_effect_id = $1",
        )
        .bind(id)
        .bind(status.as_str())
        .execute(pool)
        .await?;
    } else {
        sqlx::query(
            "UPDATE integration.side_effects \
             SET status = $2, lease_id = NULL, lease_until = NULL, updated_at = now() \
             WHERE side_effect_id = $1",
        )
        .bind(id)
        .bind(status.as_str())
        .execute(pool)
        .await?;
    }
    Ok(())
}

/// Move a fresh pending intent to `target` using only legal matrix edges.
async fn force_status(
    pool: &sqlx::PgPool,
    id: Uuid,
    target: SideEffectStatus,
) -> Result<(), sqlx::Error> {
    use SideEffectStatus as S;
    let path: &[SideEffectStatus] = match target {
        S::Pending => &[],
        S::Claimed => &[S::Claimed],
        S::InFlight => &[S::Claimed, S::InFlight],
        S::Accepted => &[S::Claimed, S::InFlight, S::Accepted],
        S::Processed => &[S::Claimed, S::InFlight, S::Accepted, S::Processed],
        S::Failed => &[S::Claimed, S::Failed],
        S::Unknown => &[S::Claimed, S::InFlight, S::Unknown],
        S::NeedsReview => &[S::Claimed, S::InFlight, S::Unknown, S::NeedsReview],
        S::Resolved => &[S::Claimed, S::InFlight, S::Unknown, S::Resolved],
        S::Cancelled => &[S::Cancelled],
    };
    for status in path {
        apply_status_update(pool, id, *status).await?;
    }
    Ok(())
}

fn assert_sqlstate(error: &sqlx::Error, expected: &str, contains: Option<&str>) {
    match error {
        sqlx::Error::Database(db) => {
            assert_eq!(
                db.code().as_deref(),
                Some(expected),
                "unexpected sqlstate: {db}"
            );
            if let Some(text) = contains {
                assert!(
                    db.message().contains(text),
                    "message {:?} missing {text:?}",
                    db.message()
                );
            }
        }
        other => panic!("expected database error, got {other:?}"),
    }
}

async fn needs_review_intent(
    pool: &sqlx::PgPool,
    adapter: &FakeAdapter,
    dedupe: &str,
) -> Result<SideEffectIntent, Box<dyn std::error::Error>> {
    adapter.error(AdapterError::Ambiguous {
        reason: format!("ambiguous {dedupe}"),
        http_status: None,
    });
    let intent = created_intent(
        pool,
        adapter,
        draft(&adapter.provider, dedupe, json!({"fixture_ref": dedupe})),
    )
    .await;
    let report = tick(pool, adapter, LedgerConfig::default(), &context()).await?;
    assert_eq!(report.unknown, 1, "ambiguous {dedupe} must record unknown");
    assert_eq!(
        report.needs_review, 1,
        "unverified provider must route {dedupe} to needs_review"
    );
    Ok(intent)
}

#[allow(clippy::too_many_arguments)]
fn new_receipt(
    provider: &str,
    receipt_id: Option<&str>,
    side_effect_id: Option<Uuid>,
    attempt_id: Option<Uuid>,
    status: ReceiptStatus,
    verified: bool,
    occurred_at: chrono::DateTime<Utc>,
    payload: serde_json::Value,
) -> NewReceipt {
    NewReceipt {
        side_effect_id,
        attempt_id,
        provider_key: provider.to_string(),
        provider_receipt_id: receipt_id.map(str::to_string),
        status,
        verified,
        occurred_at,
        payload,
    }
}

async fn created_intent(
    pool: &sqlx::PgPool,
    adapter: &FakeAdapter,
    draft: IntentDraft,
) -> SideEffectIntent {
    match create_with(pool, adapter, draft).await.expect("create") {
        CreateOutcome::Created(intent) | CreateOutcome::Existing(intent) => intent,
    }
}

async fn expire_lease(pool: &sqlx::PgPool, id: Uuid) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE integration.side_effects \
         SET lease_until = now() - interval '1 second' \
         WHERE side_effect_id = $1",
    )
    .bind(id)
    .execute(pool)
    .await?;
    sqlx::query(
        "UPDATE ops.tasks SET lease_until = now() - interval '1 second' \
         WHERE id = (SELECT task_id FROM integration.side_effects WHERE side_effect_id = $1) \
           AND status = 'claimed'",
    )
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
}

async fn make_due_now(pool: &sqlx::PgPool, id: Uuid) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE integration.side_effects SET due_at = now() - interval '1 second' \
         WHERE side_effect_id = $1",
    )
    .bind(id)
    .execute(pool)
    .await?;
    sqlx::query(
        "UPDATE ops.tasks SET due_at = now() - interval '1 second' \
         WHERE id = (SELECT task_id FROM integration.side_effects WHERE side_effect_id = $1) \
           AND status = 'pending'",
    )
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
}

async fn insert_verified_capability(
    pool: &sqlx::PgPool,
    provider: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO integration.capabilities (provider_key, idempotent_send, verified_at, notes) \
         VALUES ($1, 'verified', now(), 'test verified') \
         ON CONFLICT (provider_key) DO UPDATE SET idempotent_send = 'verified'",
    )
    .bind(provider)
    .execute(pool)
    .await?;
    Ok(())
}

async fn set_reconcile_capability(
    pool: &sqlx::PgPool,
    provider: &str,
    reconcile_query: &str,
    receipt_status_verified: bool,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO integration.capabilities \
         (provider_key, reconcile_query, receipt_status_verified, verified_at, notes) \
         VALUES ($1, $2, $3, now(), 'test reconcile capability') \
         ON CONFLICT (provider_key) DO UPDATE \
         SET reconcile_query = EXCLUDED.reconcile_query, \
             receipt_status_verified = EXCLUDED.receipt_status_verified, \
             verified_at = now(), updated_at = now()",
    )
    .bind(provider)
    .bind(reconcile_query)
    .bind(receipt_status_verified)
    .execute(pool)
    .await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Unit tests: transition matrix, idempotency derivation, classification,
// ambiguity policy.
// ---------------------------------------------------------------------------

#[test]
fn transition_matrix_is_explicit_and_rejects_invalid_transitions() {
    let allowed = [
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
    for from in SideEffectStatus::ALL {
        for to in SideEffectStatus::ALL {
            let expected = allowed.contains(&(from, to));
            assert_eq!(
                from.can_transition_to(to),
                expected,
                "transition {from:?} -> {to:?}"
            );
            if !expected {
                let error = from
                    .validate_transition(to)
                    .expect_err("invalid transition must be typed error");
                assert_eq!(error.code(), "integration.invalid_transition");
            } else {
                assert!(from.validate_transition(to).is_ok());
            }
        }
    }
    assert!(!SideEffectStatus::Accepted.can_transition_to(SideEffectStatus::Pending));
    assert!(!SideEffectStatus::Processed.can_transition_to(SideEffectStatus::Failed));
    assert!(!SideEffectStatus::Resolved.can_transition_to(SideEffectStatus::Pending));
    assert!(!SideEffectStatus::Cancelled.can_transition_to(SideEffectStatus::Pending));
    assert!(!SideEffectStatus::Pending.can_transition_to(SideEffectStatus::Accepted));
}

#[test]
fn idempotency_key_derivation_is_deterministic_and_bounded() {
    let first = IdempotencyKey::derive("ses", "message-1");
    let second = IdempotencyKey::derive("ses", "message-1");
    let other_provider = IdempotencyKey::derive("twilio", "message-1");
    let other_dedupe = IdempotencyKey::derive("ses", "message-2");
    assert_eq!(first, second);
    assert_ne!(first, other_provider);
    assert_ne!(first, other_dedupe);
    assert_eq!(first.0.len(), 64);
    assert!(first.0.chars().all(|c| c.is_ascii_hexdigit()));
    assert!(!first.0.is_empty());
    assert!(first.0.len() <= 255);
}

#[test]
fn outcome_classification_and_retry_policy_are_explicit() {
    let accepted = OutcomeClass::Accepted;
    assert_eq!(accepted.attempt_outcome(), AttemptOutcome::Accepted);
    assert_eq!(accepted.receipt_status(), Some(ReceiptStatus::Accepted));
    assert!(!accepted.retryable());

    let processed = OutcomeClass::Processed;
    assert_eq!(processed.attempt_outcome(), AttemptOutcome::Processed);
    assert_eq!(processed.receipt_status(), Some(ReceiptStatus::Processed));
    assert!(!processed.retryable());

    let retryable = OutcomeClass::RetryableFailure;
    assert_eq!(retryable.attempt_outcome(), AttemptOutcome::FailedRetryable);
    assert_eq!(retryable.receipt_status(), None);
    assert!(retryable.retryable());

    let permanent = OutcomeClass::PermanentFailure;
    assert_eq!(permanent.attempt_outcome(), AttemptOutcome::FailedPermanent);
    assert_eq!(permanent.receipt_status(), None);
    assert!(!permanent.retryable());

    let unknown = OutcomeClass::Unknown;
    assert_eq!(unknown.attempt_outcome(), AttemptOutcome::Ambiguous);
    assert_eq!(unknown.receipt_status(), None);
    assert!(!unknown.retryable());

    assert_eq!(SideEffectStatus::Pending.as_str(), "pending");
    assert_eq!(
        SideEffectStatus::parse("needs_review").unwrap(),
        SideEffectStatus::NeedsReview
    );
    assert!(SideEffectStatus::parse("bogus").is_err());
    assert_eq!(
        OutcomeClass::Unknown.target_status(false),
        SideEffectStatus::Unknown
    );
    assert_eq!(
        OutcomeClass::RetryableFailure.target_status(false),
        SideEffectStatus::Pending
    );
    assert_eq!(
        OutcomeClass::RetryableFailure.target_status(true),
        SideEffectStatus::Failed
    );
    assert_eq!(
        OutcomeClass::PermanentFailure.target_status(false),
        SideEffectStatus::Failed
    );
    assert_eq!(
        OutcomeClass::Accepted.target_status(true),
        SideEffectStatus::Accepted
    );
    assert_eq!(
        OutcomeClass::Processed.target_status(true),
        SideEffectStatus::Processed
    );
}

#[test]
fn ambiguity_policy_requires_adapter_and_verified_capability() {
    assert!(!provider_proves_idempotency(
        false,
        IdempotentSend::Verified
    ));
    assert!(!provider_proves_idempotency(true, IdempotentSend::Unknown));
    assert!(!provider_proves_idempotency(
        true,
        IdempotentSend::SupportedUnverified
    ));
    assert!(!provider_proves_idempotency(
        true,
        IdempotentSend::Unsupported
    ));
    assert!(provider_proves_idempotency(true, IdempotentSend::Verified));
}

// ---------------------------------------------------------------------------
// Integration tests on disposable PostgreSQL 18.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn intent_attempt_receipt_flow_records_receipts_atomically() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let adapter = FakeAdapter::new("fake_provider");
        adapter.accept("prov-1");
        adapter.processed("prov-2");

        let intent = created_intent(
            &db.pool,
            &adapter,
            draft("fake_provider", "message-1", json!({"message_id": "m1"})),
        )
        .await;
        assert_eq!(intent.status, SideEffectStatus::Pending);
        assert_eq!(intent.attempts, 0);
        assert_eq!(intent.dispatch_attempts, 0);
        assert_eq!(intent.replay_depth, 0);
        assert_eq!(intent.correlation_id.as_deref(), Some("corr-message-1"));
        assert!(intent.accepted_at.is_none());
        assert!(intent.processed_at.is_none());
        assert_eq!(intent.payload_sha256.len(), 32);
        let expected_key = adapter.build_idempotency_key(&intent);
        assert_eq!(intent.idempotency_key, expected_key);
        assert_eq!(intent.idempotency_key.0.len(), 64);

        let report = tick(&db.pool, &adapter, LedgerConfig::default(), &context()).await?;
        assert_eq!(report.claimed, 1);
        assert_eq!(report.accepted, 1);
        assert_eq!(report.processed, 0);
        assert_eq!(report.retry_scheduled, 0);
        assert_eq!(report.failed, 0);
        assert_eq!(report.unknown, 0);
        assert_eq!(report.needs_review, 0);
        assert_eq!(report.reclaimed, 0);
        assert_eq!(report.stale, 0);

        let calls = adapter.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].side_effect_id, intent.side_effect_id);
        assert_eq!(calls[0].attempt_no, 1);
        assert_eq!(calls[0].idempotency_key, intent.idempotency_key.0);
        assert_eq!(calls[0].payload, json!({"message_id": "m1"}));

        let accepted = get_intent(&mut *db.pool.acquire().await?, intent.side_effect_id).await?;
        assert_eq!(accepted.status, SideEffectStatus::Accepted);
        assert_eq!(accepted.attempts, 1);
        assert_eq!(accepted.dispatch_attempts, 1);
        assert_eq!(accepted.fencing_token, 1);
        assert!(accepted.lease_id.is_none());
        assert!(accepted.lease_until.is_none());
        assert!(accepted.last_error.is_none());
        assert!(accepted.accepted_at.is_some(), "accepted timestamp recorded");
        assert!(accepted.processed_at.is_none(), "not processed yet");

        let attempt_row: (i32, String, String, bool, i64, i32, String, Option<String>) =
            sqlx::query_as(
                "SELECT attempt_no, outcome, provider_ref, finished_at IS NOT NULL, \
                        fencing_token, octet_length(request_fingerprint), \
                        idempotency_key, correlation_id \
                 FROM integration.attempts WHERE side_effect_id = $1",
            )
            .bind(intent.side_effect_id)
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(
            attempt_row,
            (
                1,
                "accepted".to_string(),
                "prov-1".to_string(),
                true,
                1,
                32,
                intent.idempotency_key.0.clone(),
                Some("corr-message-1".to_string()),
            )
        );

        let receipt_row: (String, Option<String>, Option<String>, String, bool) = sqlx::query_as(
            "SELECT r.status, r.provider_receipt_id, r.attempt_id::text, r.provider_key, r.verified \
             FROM integration.receipts r WHERE r.side_effect_id = $1",
        )
        .bind(intent.side_effect_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            receipt_row,
            (
                "accepted".to_string(),
                Some("prov-1".to_string()),
                Some(calls[0].attempt_id.to_string()),
                "fake_provider".to_string(),
                false,
            )
        );

        let processed_intent = created_intent(
            &db.pool,
            &adapter,
            draft("fake_provider", "message-2", json!({"message_id": "m2"})),
        )
        .await;
        let report = tick(&db.pool, &adapter, LedgerConfig::default(), &context()).await?;
        assert_eq!(report.claimed, 1);
        assert_eq!(report.processed, 1);
        assert_eq!(report.accepted, 0);
        let processed =
            get_intent(&mut *db.pool.acquire().await?, processed_intent.side_effect_id).await?;
        assert_eq!(processed.status, SideEffectStatus::Processed);
        assert_eq!(processed.dispatch_attempts, 1);
        assert!(processed.accepted_at.is_some());
        assert!(processed.processed_at.is_some(), "processed timestamp recorded");
        let receipt_status: String = sqlx::query_scalar(
            "SELECT status FROM integration.receipts WHERE side_effect_id = $1",
        )
        .bind(processed_intent.side_effect_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(receipt_status, "processed");

        // Duplicate create returns the existing intent; a different payload with
        // the same logical key is an explicit conflict, never an overwrite.
        match create_with(
            &db.pool,
            &adapter,
            draft("fake_provider", "message-1", json!({"message_id": "m1"})),
        )
        .await?
        {
            CreateOutcome::Existing(existing) => {
                assert_eq!(existing.side_effect_id, intent.side_effect_id)
            }
            CreateOutcome::Created(_) => return Err("duplicate create must not insert".into()),
        }
        let conflict = create_with(
            &db.pool,
            &adapter,
            draft("fake_provider", "message-1", json!({"message_id": "different"})),
        )
        .await
        .err()
        .ok_or("different payload with same key must conflict")?;
        assert_eq!(conflict.code(), "integration.idempotency_conflict");
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM integration.side_effects")
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(count, 2);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn retryable_failure_reschedules_then_exhausts_and_permanent_fails() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let adapter = FakeAdapter::new("fake_provider");
        adapter.error(AdapterError::Retryable {
            reason: "rate limited".to_string(),
            retry_after_secs: Some(0),
        });
        adapter.error(AdapterError::Retryable {
            reason: "still limited".to_string(),
            retry_after_secs: Some(0),
        });
        let mut retry_draft = draft("fake_provider", "retry-1", json!({"m": 1}));
        retry_draft.max_attempts = Some(2);
        let intent = created_intent(&db.pool, &adapter, retry_draft).await;

        let report = tick(&db.pool, &adapter, LedgerConfig::default(), &context()).await?;
        assert_eq!(report.retry_scheduled, 1);
        assert_eq!(report.failed, 0);
        let after_first = get_intent(&mut *db.pool.acquire().await?, intent.side_effect_id).await?;
        assert_eq!(after_first.status, SideEffectStatus::Pending);
        assert_eq!(after_first.attempts, 1);
        assert_eq!(after_first.dispatch_attempts, 1);
        assert_eq!(after_first.last_error.as_deref(), Some("rate limited"));
        assert!(after_first.lease_id.is_none());
        assert!(after_first.accepted_at.is_none());
        assert!(after_first.processed_at.is_none());
        let due_delay_ms: f64 = sqlx::query_scalar(
            "SELECT (EXTRACT(EPOCH FROM (due_at - now())) * 1000.0)::float8 \
             FROM integration.side_effects WHERE side_effect_id = $1",
        )
        .bind(intent.side_effect_id)
        .fetch_one(&db.pool)
        .await?;
        // First retry backoff is 4s ±10% (3.6s..4.4s) with a small clock margin.
        assert!(
            (3_400.0..=4_600.0).contains(&due_delay_ms),
            "retry delay must be jittered within ±10% of 4s, got {due_delay_ms}ms"
        );

        // Not due yet: claim_due must not claim it.
        let mut conn = db.pool.acquire().await?;
        let early = claim_due(&mut conn, 10, Duration::from_secs(30)).await?;
        assert!(early.is_empty());
        drop(conn);

        make_due_now(&db.pool, intent.side_effect_id).await?;
        let report = tick(&db.pool, &adapter, LedgerConfig::default(), &context()).await?;
        assert_eq!(report.claimed, 1);
        assert_eq!(report.failed, 1);
        assert_eq!(report.retry_scheduled, 0);
        let exhausted = get_intent(&mut *db.pool.acquire().await?, intent.side_effect_id).await?;
        assert_eq!(exhausted.status, SideEffectStatus::Failed);
        assert_eq!(exhausted.attempts, 2);
        assert_eq!(exhausted.dispatch_attempts, 2);
        assert_eq!(exhausted.last_error.as_deref(), Some("still limited"));
        // Attempt rows describe the provider error class (retryable), not the
        // terminal intent status: the exhausted intent is `failed`, while its
        // final attempt remains `failed_retryable`/retryable=true.
        let attempt_outcomes: Vec<(i32, String, Option<bool>, Option<String>)> = sqlx::query_as(
            "SELECT attempt_no, outcome, retryable, error_code FROM integration.attempts \
             WHERE side_effect_id = $1 ORDER BY attempt_no",
        )
        .bind(intent.side_effect_id)
        .fetch_all(&db.pool)
        .await?;
        assert_eq!(
            attempt_outcomes,
            vec![
                (
                    1,
                    "failed_retryable".to_string(),
                    Some(true),
                    Some("adapter_retryable".to_string())
                ),
                (
                    2,
                    "failed_retryable".to_string(),
                    Some(true),
                    Some("adapter_retryable".to_string())
                ),
            ]
        );
        make_due_now(&db.pool, intent.side_effect_id).await?;
        let mut conn = db.pool.acquire().await?;
        assert!(claim_due(&mut conn, 10, Duration::from_secs(30))
            .await?
            .is_empty());
        drop(conn);
        assert_eq!(adapter.calls().len(), 2);

        // Permanent failure terminates immediately and is never retried.
        adapter.error(AdapterError::Permanent {
            reason: "invalid recipient".to_string(),
            http_status: Some(422),
        });
        let permanent = created_intent(
            &db.pool,
            &adapter,
            draft("fake_provider", "permanent-1", json!({"m": 2})),
        )
        .await;
        let report = tick(&db.pool, &adapter, LedgerConfig::default(), &context()).await?;
        assert_eq!(report.failed, 1);
        let failed = get_intent(&mut *db.pool.acquire().await?, permanent.side_effect_id).await?;
        assert_eq!(failed.status, SideEffectStatus::Failed);
        assert_eq!(failed.attempts, 1);
        assert_eq!(failed.dispatch_attempts, 1);
        assert_eq!(failed.last_error.as_deref(), Some("invalid recipient"));
        let attempt: (String, Option<bool>, Option<i32>, Option<String>) = sqlx::query_as(
            "SELECT outcome, retryable, http_status, error_code FROM integration.attempts \
             WHERE side_effect_id = $1",
        )
        .bind(permanent.side_effect_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            attempt,
            (
                "failed_permanent".to_string(),
                Some(false),
                Some(422),
                Some("adapter_permanent".to_string()),
            )
        );
        make_due_now(&db.pool, permanent.side_effect_id).await?;
        let mut conn = db.pool.acquire().await?;
        assert!(claim_due(&mut conn, 10, Duration::from_secs(30))
            .await?
            .is_empty());
        drop(conn);
        assert_eq!(adapter.calls().len(), 3);

        // Retry-After is honored even when the exponential backoff is smaller.
        let delay = open_engage_engine::integration::retry_delay_secs(1, Some(5));
        assert_eq!(delay, 5);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn ambiguous_outcome_is_automatically_classified_conservatively_and_blocks_retry(
) -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let admin = seed_admin_user(&db.pool).await?;
        let admin_actor = format!("user:{admin}");
        let adapter = FakeAdapter::new("fake_provider");
        adapter.error(AdapterError::Ambiguous {
            reason: "timeout after send".to_string(),
            http_status: None,
        });
        let intent = created_intent(
            &db.pool,
            &adapter,
            draft("fake_provider", "ambiguous-1", json!({"m": 1})),
        )
        .await;

        // The tick records unknown and immediately classifies it: unverified
        // providers route conservatively to needs_review, never blind retry.
        let report = tick(&db.pool, &adapter, LedgerConfig::default(), &context()).await?;
        assert_eq!(report.unknown, 1);
        assert_eq!(report.needs_review, 1);
        assert_eq!(report.retry_scheduled, 0);
        assert_eq!(report.claimed, 1);
        let classified = get_intent(&mut *db.pool.acquire().await?, intent.side_effect_id).await?;
        assert_eq!(classified.status, SideEffectStatus::NeedsReview);
        assert_eq!(classified.attempts, 1);
        assert_eq!(classified.dispatch_attempts, 1);
        assert_eq!(classified.last_error.as_deref(), Some("timeout after send"));
        assert!(classified.lease_id.is_none());
        let attempt: (String, Option<bool>, Option<String>) = sqlx::query_as(
            "SELECT outcome, retryable, error_code FROM integration.attempts \
             WHERE side_effect_id = $1",
        )
        .bind(intent.side_effect_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            attempt,
            (
                "ambiguous".to_string(),
                Some(false),
                Some("adapter_ambiguous".to_string()),
            )
        );
        let receipts: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM integration.receipts WHERE side_effect_id = $1",
        )
        .bind(intent.side_effect_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(receipts, 0);

        // needs_review is never claimed, even if due_at is in the past.
        make_due_now(&db.pool, intent.side_effect_id).await?;
        let mut conn = db.pool.acquire().await?;
        assert!(claim_due(&mut conn, 10, Duration::from_secs(30))
            .await?
            .is_empty());
        drop(conn);
        let report = tick(&db.pool, &adapter, LedgerConfig::default(), &context()).await?;
        assert_eq!(report.claimed, 0);
        assert_eq!(report.reclaimed, 0);
        assert_eq!(adapter.calls().len(), 1);

        // Reclassifying a needs_review item is a typed invalid transition.
        let mut conn = db.pool.acquire().await?;
        let decision = classify_ambiguity_for_adapter(&mut conn, &adapter, intent.side_effect_id)
            .await
            .err()
            .ok_or("classifying needs_review again must fail")?;
        assert_eq!(decision.code(), "integration.invalid_transition");
        drop(conn);

        // Operator disposition resolves and appends audit chain linkage.
        let disposition = resolve_disposition(
            &db.pool,
            NewDisposition::new(
                intent.side_effect_id,
                DispositionAction::AcceptRisk,
                &admin_actor,
                "provider dashboard confirms no duplicate risk",
            ),
        )
        .await?;
        assert_eq!(disposition.original_status, SideEffectStatus::NeedsReview);
        assert_eq!(disposition.new_status, SideEffectStatus::Resolved);
        assert!(disposition.replay_side_effect_id.is_none());
        assert!(disposition.audit_seq >= 1);
        let resolved = get_intent(&mut *db.pool.acquire().await?, intent.side_effect_id).await?;
        assert_eq!(resolved.status, SideEffectStatus::Resolved);
        let audit: (String, String, String, String, String) = sqlx::query_as(
            "SELECT event_type, actor_type, actor_id, subject_type, subject_id \
             FROM app.audit_log WHERE seq = $1",
        )
        .bind(disposition.audit_seq)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            audit,
            (
                "integration.disposition".to_string(),
                "user".to_string(),
                admin_actor.clone(),
                "side_effect".to_string(),
                intent.side_effect_id.to_string(),
            )
        );
        let disposition_audit_seq: i64 = sqlx::query_scalar(
            "SELECT audit_seq FROM integration.dispositions WHERE side_effect_id = $1",
        )
        .bind(intent.side_effect_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(disposition_audit_seq, disposition.audit_seq);

        let second = resolve_disposition(
            &db.pool,
            NewDisposition::new(
                intent.side_effect_id,
                DispositionAction::Discard,
                &admin_actor,
                "second attempt must fail",
            ),
        )
        .await
        .err()
        .ok_or("second disposition must fail")?;
        assert_eq!(second.code(), "integration.invalid_transition");
        let disposition_count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM integration.dispositions")
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(disposition_count, 1);

        // Verified idempotent provider may automatically retry the same key:
        // the tick classifies unknown -> pending, and the next tick sends again.
        let verified_adapter = FakeAdapter::new("verified_provider").idempotent();
        insert_verified_capability(&db.pool, "verified_provider").await?;
        verified_adapter.error(AdapterError::Ambiguous {
            reason: "lost response".to_string(),
            http_status: None,
        });
        verified_adapter.accept("prov-9");
        let idempotent_intent = created_intent(
            &db.pool,
            &verified_adapter,
            draft("verified_provider", "ambiguous-2", json!({"m": 2})),
        )
        .await;
        let report = tick(
            &db.pool,
            &verified_adapter,
            LedgerConfig::default(),
            &context(),
        )
        .await?;
        assert_eq!(report.unknown, 1);
        assert_eq!(report.retry_scheduled, 1);
        assert_eq!(report.needs_review, 0);
        let retried = get_intent(
            &mut *db.pool.acquire().await?,
            idempotent_intent.side_effect_id,
        )
        .await?;
        assert_eq!(retried.status, SideEffectStatus::Pending);
        assert_eq!(retried.attempts, 1);
        assert_eq!(retried.dispatch_attempts, 1);
        let report = tick(
            &db.pool,
            &verified_adapter,
            LedgerConfig::default(),
            &context(),
        )
        .await?;
        assert_eq!(report.claimed, 1);
        assert_eq!(report.accepted, 1);
        let final_intent = get_intent(
            &mut *db.pool.acquire().await?,
            idempotent_intent.side_effect_id,
        )
        .await?;
        assert_eq!(final_intent.status, SideEffectStatus::Accepted);
        assert_eq!(final_intent.attempts, 2);
        assert_eq!(final_intent.dispatch_attempts, 2);
        let calls = verified_adapter.calls();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].idempotency_key, final_intent.idempotency_key.0);
        assert_eq!(calls[1].idempotency_key, final_intent.idempotency_key.0);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn crash_after_provider_accept_before_db_write_leaves_unknown_and_no_blind_retry(
) -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let adapter = FakeAdapter::new("fake_provider");
        adapter.accept("prov-crash");
        adapter.accept("prov-should-not-be-called");
        let intent = created_intent(
            &db.pool,
            &adapter,
            draft("fake_provider", "crash-1", json!({"m": 1})),
        )
        .await;

        // Claim + transition to in-flight, then provider accepts, then the
        // worker "crashes" before recording the result.
        let mut conn = db.pool.acquire().await?;
        let claimed = claim_due(&mut conn, 10, Duration::from_secs(30)).await?;
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].intent.status, SideEffectStatus::Claimed);
        assert_eq!(claimed[0].attempt.attempt_no, 1);
        mark_in_flight(&mut conn, &claimed[0].fence).await?;
        let in_flight = get_intent(&mut conn, intent.side_effect_id).await?;
        assert_eq!(in_flight.status, SideEffectStatus::InFlight);
        drop(conn);

        let receipt = adapter
            .execute(&claimed[0].attempt)
            .await
            .expect("provider accept");
        assert_eq!(receipt.outcome, OutcomeClass::Accepted);
        assert_eq!(adapter.calls().len(), 1);
        let attempt_after_call: String =
            sqlx::query_scalar("SELECT outcome FROM integration.attempts WHERE attempt_id = $1")
                .bind(claimed[0].attempt.attempt_id)
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(attempt_after_call, "dispatching");

        // Recover after lease expiry: open in-flight attempt becomes unknown.
        expire_lease(&db.pool, intent.side_effect_id).await?;
        let mut conn = db.pool.acquire().await?;
        let report = reclaim_expired(&mut conn, 10).await?;
        assert_eq!(report.in_flight_unknown, 1);
        assert_eq!(report.claimed_requeued, 0);
        let recovered = get_intent(&mut conn, intent.side_effect_id).await?;
        assert_eq!(recovered.status, SideEffectStatus::Unknown);
        assert_eq!(recovered.attempts, 1);
        assert_eq!(recovered.dispatch_attempts, 1);
        assert_eq!(recovered.fencing_token, 2);
        assert!(recovered.lease_id.is_none());
        assert_eq!(
            recovered.last_error.as_deref(),
            Some("lease_expired_ambiguous")
        );
        let attempt_row: (String, Option<String>, Option<String>, Option<bool>, bool) =
            sqlx::query_as(
                "SELECT outcome, error_code, provider_ref, retryable, finished_at IS NOT NULL \
                 FROM integration.attempts WHERE attempt_id = $1",
            )
            .bind(claimed[0].attempt.attempt_id)
            .fetch_one(&mut *conn)
            .await?;
        assert_eq!(
            attempt_row,
            (
                "ambiguous".to_string(),
                Some("lease_expired_ambiguous".to_string()),
                None,
                Some(false),
                true,
            )
        );
        drop(conn);

        let receipts: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM integration.receipts WHERE side_effect_id = $1",
        )
        .bind(intent.side_effect_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(receipts, 0);

        // Unknown is not claimable; the next tick automatically classifies it
        // conservatively to needs_review without sending again.
        make_due_now(&db.pool, intent.side_effect_id).await?;
        let mut conn = db.pool.acquire().await?;
        assert!(claim_due(&mut conn, 10, Duration::from_secs(30))
            .await?
            .is_empty());
        drop(conn);
        let report = tick(&db.pool, &adapter, LedgerConfig::default(), &context()).await?;
        assert_eq!(report.claimed, 0);
        assert_eq!(report.unknown, 0);
        assert_eq!(report.needs_review, 1);
        assert_eq!(report.reclaimed, 0);
        assert_eq!(adapter.calls().len(), 1);
        let review = get_intent(&mut *db.pool.acquire().await?, intent.side_effect_id).await?;
        assert_eq!(review.status, SideEffectStatus::NeedsReview);

        // Subsequent ticks cannot touch needs_review either.
        let report = tick(&db.pool, &adapter, LedgerConfig::default(), &context()).await?;
        assert_eq!(report.claimed, 0);
        assert_eq!(report.needs_review, 0);
        assert_eq!(adapter.calls().len(), 1);
        let never_called = adapter
            .calls()
            .iter()
            .all(|call| call.attempt_no == 1 && call.side_effect_id == intent.side_effect_id);
        assert!(never_called);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn lease_expiry_requeues_unsent_claimed_work_and_rejects_stale_frames() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let adapter = FakeAdapter::new("fake_provider");
        adapter.accept("prov-1");
        let intent = created_intent(
            &db.pool,
            &adapter,
            draft("fake_provider", "lease-1", json!({"m": 1})),
        )
        .await;

        let mut conn = db.pool.acquire().await?;
        let claimed = claim_due(&mut conn, 10, Duration::from_secs(30)).await?;
        assert_eq!(claimed.len(), 1);
        let old_fence = claimed[0].fence;
        assert_eq!(claimed[0].intent.attempts, 1);
        assert_eq!(claimed[0].intent.dispatch_attempts, 0);
        assert_eq!(claimed[0].intent.fencing_token, 1);
        drop(conn);

        expire_lease(&db.pool, intent.side_effect_id).await?;
        let mut conn = db.pool.acquire().await?;
        let report = reclaim_expired(&mut conn, 10).await?;
        assert_eq!(report.claimed_requeued, 1);
        let requeued = get_intent(&mut conn, intent.side_effect_id).await?;
        assert_eq!(requeued.status, SideEffectStatus::Pending);
        assert_eq!(requeued.attempts, 1);
        assert_eq!(requeued.dispatch_attempts, 0);
        assert_eq!(requeued.fencing_token, 2);
        assert!(requeued.lease_id.is_none());
        assert_eq!(
            requeued.last_error.as_deref(),
            Some("lease_expired_before_dispatch")
        );

        let first_attempt: (String, String, Option<bool>, bool) = sqlx::query_as(
            "SELECT outcome, error_code, retryable, finished_at IS NOT NULL \
             FROM integration.attempts WHERE side_effect_id = $1 AND attempt_no = 1",
        )
        .bind(intent.side_effect_id)
        .fetch_one(&mut *conn)
        .await?;
        assert_eq!(
            first_attempt,
            (
                "expired_before_dispatch".to_string(),
                "lease_expired_before_dispatch".to_string(),
                Some(false),
                true,
            )
        );

        // Stale worker cannot transition or record results after reclaim.
        let stale_mark = mark_in_flight(&mut conn, &old_fence)
            .await
            .err()
            .ok_or("stale mark_in_flight must fail")?;
        assert_eq!(stale_mark.code(), "integration.stale_lease");
        let stale_result = record_attempt_result(
            &mut conn,
            &old_fence,
            AttemptResult::new(OutcomeClass::Accepted),
        )
        .await
        .err()
        .ok_or("stale record_attempt_result must fail")?;
        assert_eq!(stale_result.code(), "integration.stale_lease");
        let receipts: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM integration.receipts WHERE side_effect_id = $1",
        )
        .bind(intent.side_effect_id)
        .fetch_one(&mut *conn)
        .await?;
        assert_eq!(receipts, 0);
        drop(conn);

        // Fresh tick claims the requeued intent with a new fence/attempt number.
        let report = tick(&db.pool, &adapter, LedgerConfig::default(), &context()).await?;
        assert_eq!(report.claimed, 1);
        assert_eq!(report.accepted, 1);
        let final_intent =
            get_intent(&mut *db.pool.acquire().await?, intent.side_effect_id).await?;
        assert_eq!(final_intent.status, SideEffectStatus::Accepted);
        assert_eq!(final_intent.attempts, 2);
        assert_eq!(final_intent.dispatch_attempts, 1);
        assert_eq!(final_intent.fencing_token, 3);
        let attempt_rows: Vec<(i32, String)> = sqlx::query_as(
            "SELECT attempt_no, outcome FROM integration.attempts \
             WHERE side_effect_id = $1 ORDER BY attempt_no",
        )
        .bind(intent.side_effect_id)
        .fetch_all(&db.pool)
        .await?;
        assert_eq!(
            attempt_rows,
            vec![
                (1, "expired_before_dispatch".to_string()),
                (2, "accepted".to_string()),
            ]
        );

        // While in-flight, a stale fence (wrong token/lease) is also rejected.
        adapter.accept("prov-2");
        let second = created_intent(
            &db.pool,
            &adapter,
            draft("fake_provider", "lease-2", json!({"m": 2})),
        )
        .await;
        let mut conn = db.pool.acquire().await?;
        let claimed = claim_due(&mut conn, 10, Duration::from_secs(30)).await?;
        assert_eq!(claimed.len(), 1);
        let fence = claimed[0].fence;
        mark_in_flight(&mut conn, &fence).await?;
        let mut wrong = fence;
        wrong.fencing_token += 1;
        let rejected = record_attempt_result(
            &mut conn,
            &wrong,
            AttemptResult::new(OutcomeClass::Accepted),
        )
        .await
        .err()
        .ok_or("wrong fencing token must fail")?;
        assert_eq!(rejected.code(), "integration.stale_lease");
        let unchanged = get_intent(&mut conn, second.side_effect_id).await?;
        assert_eq!(unchanged.status, SideEffectStatus::InFlight);
        drop(conn);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn repeated_pre_dispatch_lease_expiry_does_not_consume_dispatch_budget() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let adapter = FakeAdapter::new("fake_provider");
        adapter.accept("prov-budget");
        let mut budget_draft = draft("fake_provider", "predispatch-budget", json!({"m": 1}));
        budget_draft.max_attempts = Some(1);
        let intent = created_intent(&db.pool, &adapter, budget_draft).await;

        for expected_attempts in 1..=2 {
            let mut conn = db.pool.acquire().await?;
            let claimed = claim_due(&mut conn, 10, Duration::from_secs(30)).await?;
            assert_eq!(claimed.len(), 1);
            assert_eq!(claimed[0].intent.side_effect_id, intent.side_effect_id);
            assert_eq!(claimed[0].intent.attempts, expected_attempts);
            assert_eq!(
                claimed[0].intent.dispatch_attempts, 0,
                "claimed but never dispatched must not consume provider budget"
            );
            drop(conn);

            expire_lease(&db.pool, intent.side_effect_id).await?;
            let mut conn = db.pool.acquire().await?;
            let report = reclaim_expired(&mut conn, 10).await?;
            assert_eq!(report.claimed_requeued, 1);
            assert_eq!(report.claimed_failed, 0);
            let requeued = get_intent(&mut conn, intent.side_effect_id).await?;
            assert_eq!(requeued.status, SideEffectStatus::Pending);
            assert_eq!(requeued.attempts, expected_attempts);
            assert_eq!(requeued.dispatch_attempts, 0);
            assert!(requeued.lease_id.is_none());
            drop(conn);
            make_due_now(&db.pool, intent.side_effect_id).await?;
        }

        // Even though claim attempts (2) exceeded max_attempts (1), the provider
        // attempt budget was never consumed, so one dispatch is still allowed.
        let report = tick(&db.pool, &adapter, LedgerConfig::default(), &context()).await?;
        assert_eq!(report.claimed, 1);
        assert_eq!(report.accepted, 1);
        let final_intent =
            get_intent(&mut *db.pool.acquire().await?, intent.side_effect_id).await?;
        assert_eq!(final_intent.status, SideEffectStatus::Accepted);
        assert_eq!(final_intent.attempts, 3);
        assert_eq!(final_intent.dispatch_attempts, 1);
        let attempt_rows: Vec<(i32, String, Option<String>, Option<bool>)> = sqlx::query_as(
            "SELECT attempt_no, outcome, error_code, retryable FROM integration.attempts \
             WHERE side_effect_id = $1 ORDER BY attempt_no",
        )
        .bind(intent.side_effect_id)
        .fetch_all(&db.pool)
        .await?;
        assert_eq!(
            attempt_rows,
            vec![
                (
                    1,
                    "expired_before_dispatch".to_string(),
                    Some("lease_expired_before_dispatch".to_string()),
                    Some(false),
                ),
                (
                    2,
                    "expired_before_dispatch".to_string(),
                    Some("lease_expired_before_dispatch".to_string()),
                    Some(false),
                ),
                (3, "accepted".to_string(), None, None),
            ]
        );
        assert_eq!(adapter.calls().len(), 1);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn concurrent_claims_are_disjoint_and_dispositions_serialize() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let adapter = FakeAdapter::new("fake_provider");
        let mut expected = HashSet::new();
        for n in 0..12 {
            let intent = created_intent(
                &db.pool,
                &adapter,
                draft("fake_provider", &format!("concurrent-{n}"), json!({"n": n})),
            )
            .await;
            expected.insert(intent.side_effect_id);
        }

        let barrier = Arc::new(Barrier::new(4));
        let mut handles = Vec::new();
        for _ in 0..4 {
            let pool = db.pool.clone();
            let barrier = Arc::clone(&barrier);
            handles.push(tokio::spawn(async move {
                barrier.wait().await;
                let mut claimed_ids = Vec::new();
                loop {
                    let mut conn = pool.acquire().await.map_err(|e| format!("acquire: {e}"))?;
                    let claimed = claim_due(&mut conn, 4, Duration::from_secs(30))
                        .await
                        .map_err(|e| format!("claim: {}", e.code()))?;
                    if claimed.is_empty() {
                        break;
                    }
                    for item in claimed {
                        claimed_ids.push((
                            item.intent.side_effect_id,
                            item.fence.lease_id,
                            item.fence.fencing_token,
                            item.intent.attempts,
                        ));
                    }
                }
                Ok::<_, String>(claimed_ids)
            }));
        }
        let mut seen = HashSet::new();
        for handle in handles {
            let claimed = handle.await.map_err(|e| format!("join: {e}"))??;
            for (id, lease, token, attempts) in claimed {
                assert!(seen.insert(id), "intent {id} was claimed twice");
                assert_ne!(lease, Uuid::nil());
                assert_eq!(token, 1);
                assert_eq!(attempts, 1);
            }
        }
        assert_eq!(seen, expected);

        // Concurrent operator dispositions: one winner, one audit entry.
        let review_intent = created_intent(
            &db.pool,
            &adapter,
            draft("fake_provider", "disposition-race", json!({"m": 3})),
        )
        .await;
        // Use the same adapter queue for a claim on this single intent by
        // directly claiming it after clearing other claimed work is unnecessary:
        // all 12 are already claimed, so only the new one is pending.
        let mut conn = db.pool.acquire().await?;
        let claimed = claim_due(&mut conn, 10, Duration::from_secs(30)).await?;
        assert_eq!(claimed.len(), 1);
        assert_eq!(
            claimed[0].intent.side_effect_id,
            review_intent.side_effect_id
        );
        mark_in_flight(&mut conn, &claimed[0].fence).await?;
        let result_value = AttemptResult {
            error: Some("ambiguous".to_string()),
            ..AttemptResult::new(OutcomeClass::Unknown)
        };
        record_attempt_result(&mut conn, &claimed[0].fence, result_value).await?;
        classify_ambiguity(&mut conn, review_intent.side_effect_id, false).await?;
        drop(conn);

        let operator_a = format!("user:{}", seed_admin_user(&db.pool).await?);
        let operator_b = format!("user:{}", seed_admin_user(&db.pool).await?);
        let barrier = Arc::new(Barrier::new(2));
        let mut handles = Vec::new();
        for actor in [operator_a, operator_b] {
            let pool = db.pool.clone();
            let barrier = Arc::clone(&barrier);
            let id = review_intent.side_effect_id;
            handles.push(tokio::spawn(async move {
                barrier.wait().await;
                resolve_disposition(
                    &pool,
                    NewDisposition::new(id, DispositionAction::Discard, actor, "operator decision"),
                )
                .await
                .map_err(|e| e.code().to_string())
            }));
        }
        let mut successes = 0;
        let mut failures = 0;
        for handle in handles {
            match handle.await.map_err(|e| format!("join: {e}"))? {
                Ok(outcome) => {
                    assert_eq!(outcome.new_status, SideEffectStatus::Cancelled);
                    successes += 1;
                }
                Err(code) => {
                    assert_eq!(code, "integration.invalid_transition");
                    failures += 1;
                }
            }
        }
        assert_eq!((successes, failures), (1, 1));
        let disposition_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM integration.dispositions WHERE side_effect_id = $1",
        )
        .bind(review_intent.side_effect_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(disposition_count, 1);
        let audit_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM app.audit_log WHERE event_type = 'integration.disposition'",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(audit_count, 1);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn duplicate_callbacks_are_idempotent_and_verified_receipts_advance_state() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let adapter = FakeAdapter::new("fake_provider");
        adapter.accept("prov-1");
        adapter.accept("prov-2");
        let first = created_intent(
            &db.pool,
            &adapter,
            draft("fake_provider", "callback-1", json!({"m": 1})),
        )
        .await;
        let second = created_intent(
            &db.pool,
            &adapter,
            draft("fake_provider", "callback-2", json!({"m": 2})),
        )
        .await;
        let report = tick(&db.pool, &adapter, LedgerConfig::default(), &context()).await?;
        assert_eq!(report.accepted, 2);

        let mut conn = db.pool.acquire().await?;
        let callback = NewReceipt {
            side_effect_id: Some(first.side_effect_id),
            attempt_id: None,
            provider_key: "fake_provider".to_string(),
            provider_receipt_id: Some("cb-1".to_string()),
            status: ReceiptStatus::Delivered,
            verified: true,
            occurred_at: Utc::now(),
            payload: json!({"status": "delivered"}),
        };
        let inserted = record_receipt(&mut conn, callback.clone()).await?;
        let receipt_id = match inserted {
            ReceiptOutcome::Inserted(receipt) => receipt.receipt_id,
            ReceiptOutcome::Duplicate(_) | ReceiptOutcome::Linked(_) => {
                return Err("first callback must insert".into());
            }
        };
        let advanced = get_intent(&mut conn, first.side_effect_id).await?;
        assert_eq!(advanced.status, SideEffectStatus::Processed);
        assert!(advanced.processed_at.is_some());

        match record_receipt(&mut conn, callback).await? {
            ReceiptOutcome::Duplicate(receipt) => assert_eq!(receipt.receipt_id, receipt_id),
            ReceiptOutcome::Inserted(_) | ReceiptOutcome::Linked(_) => {
                return Err("duplicate callback must not insert".into());
            }
        }
        let receipt_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM integration.receipts WHERE side_effect_id = $1",
        )
        .bind(first.side_effect_id)
        .fetch_one(&mut *conn)
        .await?;
        // One synchronous accepted receipt + one callback receipt.
        assert_eq!(receipt_count, 2);
        let still_processed = get_intent(&mut conn, first.side_effect_id).await?;
        assert_eq!(still_processed.status, SideEffectStatus::Processed);

        // Unverified callback is stored but cannot advance accepted -> processed.
        let unverified = NewReceipt {
            side_effect_id: Some(second.side_effect_id),
            attempt_id: None,
            provider_key: "fake_provider".to_string(),
            provider_receipt_id: Some("cb-2".to_string()),
            status: ReceiptStatus::Processed,
            verified: false,
            occurred_at: Utc::now(),
            payload: json!({}),
        };
        assert!(matches!(
            record_receipt(&mut conn, unverified).await?,
            ReceiptOutcome::Inserted(_)
        ));
        let unchanged = get_intent(&mut conn, second.side_effect_id).await?;
        assert_eq!(unchanged.status, SideEffectStatus::Accepted);

        // Oversized receipt payload is rejected loudly.
        let oversized = NewReceipt {
            side_effect_id: Some(second.side_effect_id),
            attempt_id: None,
            provider_key: "fake_provider".to_string(),
            provider_receipt_id: Some("cb-3".to_string()),
            status: ReceiptStatus::Processed,
            verified: false,
            occurred_at: Utc::now(),
            // Short, non-sensitive values survive redaction, so the payload is
            // still over the 32 KiB limit at validation time.
            payload: json!({"items": vec!["abcdefghij"; 3_000]}),
        };
        let error = record_receipt(&mut conn, oversized)
            .await
            .err()
            .ok_or("oversized receipt payload must fail")?;
        assert_eq!(error.code(), "integration.invalid_payload_size");
        drop(conn);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn verified_terminal_receipt_survives_interleaved_attempt_results() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let adapter = FakeAdapter::new("finality_provider");
        // Same-connection callback persisted while the attempt is in flight,
        // then a late worker result with the same provider receipt id arrives.
        let first = created_intent(
            &db.pool,
            &adapter,
            draft("finality_provider", "finality-same-conn", json!({"m": 1})),
        )
        .await;
        let mut conn = db.pool.acquire().await?;
        let claimed =
            claim_due_for_provider(&mut conn, "finality_provider", 10, Duration::from_secs(30))
                .await?;
        assert_eq!(claimed.len(), 1);
        let fence = claimed[0].fence;
        mark_in_flight(&mut conn, &fence).await?;
        let verified = new_receipt(
            "finality_provider",
            Some("final-1"),
            Some(first.side_effect_id),
            None,
            ReceiptStatus::Processed,
            true,
            Utc::now(),
            json!({"status": "processed"}),
        );
        let receipt_id = match record_receipt(&mut conn, verified).await? {
            ReceiptOutcome::Inserted(receipt) => receipt.receipt_id,
            ReceiptOutcome::Duplicate(_) | ReceiptOutcome::Linked(_) => {
                return Err("callback receipt must insert".into());
            }
        };
        let advanced = get_intent(&mut conn, first.side_effect_id).await?;
        assert_eq!(advanced.status, SideEffectStatus::Processed);
        assert!(advanced.accepted_at.is_some());
        assert!(advanced.processed_at.is_some());
        let task_status: String = sqlx::query_scalar(
            "SELECT status FROM ops.tasks WHERE id = (SELECT task_id FROM integration.side_effects \
             WHERE side_effect_id = $1)",
        )
        .bind(first.side_effect_id)
        .fetch_one(&mut *conn)
        .await?;
        assert_eq!(task_status, "done");
        let mut late = AttemptResult::new(OutcomeClass::PermanentFailure);
        late.provider_ref = Some("final-1".to_string());
        late.error = Some("late worker failure".to_string());
        late.receipt_payload = Some(json!({"status": "failed"}));
        let error = record_attempt_result(&mut conn, &fence, late)
            .await
            .err()
            .ok_or("late worker result must be rejected after terminal callback")?;
        assert_eq!(error.code(), "integration.stale_lease");
        let intent = get_intent(&mut conn, first.side_effect_id).await?;
        assert_eq!(intent.status, SideEffectStatus::Processed);
        assert!(intent.accepted_at.is_some());
        assert!(intent.processed_at.is_some());
        let receipts: Vec<(Uuid, bool, String)> = sqlx::query_as(
            "SELECT receipt_id, verified, status FROM integration.receipts \
             WHERE side_effect_id = $1 ORDER BY receipt_id",
        )
        .bind(first.side_effect_id)
        .fetch_all(&mut *conn)
        .await?;
        assert_eq!(receipts, vec![(receipt_id, true, "processed".to_string())]);
        let attempt: (String, Option<String>, Option<bool>) = sqlx::query_as(
            "SELECT outcome, error_code, retryable FROM integration.attempts WHERE attempt_id = $1",
        )
        .bind(fence.attempt_id)
        .fetch_one(&mut *conn)
        .await?;
        assert_eq!(attempt, ("processed".to_string(), None, None));
        drop(conn);

        // Committed concurrent callback from a second connection arrives
        // before the worker commits its own attempt result.
        let second = created_intent(
            &db.pool,
            &adapter,
            draft("finality_provider", "finality-concurrent", json!({"m": 2})),
        )
        .await;
        let mut worker = db.pool.acquire().await?;
        let claimed = claim_due_for_provider(
            &mut worker,
            "finality_provider",
            10,
            Duration::from_secs(30),
        )
        .await?;
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].intent.side_effect_id, second.side_effect_id);
        let fence = claimed[0].fence;
        mark_in_flight(&mut worker, &fence).await?;
        let mut callback_conn = db.pool.acquire().await?;
        let verified = new_receipt(
            "finality_provider",
            Some("final-2"),
            Some(second.side_effect_id),
            None,
            ReceiptStatus::Delivered,
            true,
            Utc::now(),
            json!({"status": "delivered"}),
        );
        let receipt_id = match record_receipt(&mut callback_conn, verified).await? {
            ReceiptOutcome::Inserted(receipt) => receipt.receipt_id,
            ReceiptOutcome::Duplicate(_) | ReceiptOutcome::Linked(_) => {
                return Err("concurrent callback receipt must insert".into());
            }
        };
        drop(callback_conn);
        let mut accepted = AttemptResult::new(OutcomeClass::Accepted);
        accepted.http_status = Some(202);
        accepted.provider_ref = Some("final-2".to_string());
        accepted.receipt_payload = Some(json!({"status": "accepted"}));
        let error = record_attempt_result(&mut worker, &fence, accepted)
            .await
            .err()
            .ok_or("worker result must be rejected after concurrent terminal callback")?;
        assert_eq!(error.code(), "integration.stale_lease");
        let intent = get_intent(&mut worker, second.side_effect_id).await?;
        assert_eq!(intent.status, SideEffectStatus::Processed);
        assert!(intent.processed_at.is_some());
        let receipts: Vec<(Uuid, bool, String)> = sqlx::query_as(
            "SELECT receipt_id, verified, status FROM integration.receipts \
             WHERE side_effect_id = $1 ORDER BY receipt_id",
        )
        .bind(second.side_effect_id)
        .fetch_all(&mut *worker)
        .await?;
        assert_eq!(receipts, vec![(receipt_id, true, "delivered".to_string())]);
        let attempt: (String, Option<String>, Option<bool>) = sqlx::query_as(
            "SELECT outcome, error_code, retryable FROM integration.attempts WHERE attempt_id = $1",
        )
        .bind(fence.attempt_id)
        .fetch_one(&mut *worker)
        .await?;
        assert_eq!(attempt, ("processed".to_string(), None, None));
        drop(worker);

        // Unverified terminal receipts do not override a failed attempt result.
        let third = created_intent(
            &db.pool,
            &adapter,
            draft("finality_provider", "finality-unverified", json!({"m": 3})),
        )
        .await;
        let mut conn = db.pool.acquire().await?;
        let claimed =
            claim_due_for_provider(&mut conn, "finality_provider", 10, Duration::from_secs(30))
                .await?;
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].intent.side_effect_id, third.side_effect_id);
        let fence = claimed[0].fence;
        mark_in_flight(&mut conn, &fence).await?;
        let unverified = new_receipt(
            "finality_provider",
            Some("final-3"),
            Some(third.side_effect_id),
            None,
            ReceiptStatus::Processed,
            false,
            Utc::now(),
            json!({"status": "processed"}),
        );
        assert!(matches!(
            record_receipt(&mut conn, unverified).await?,
            ReceiptOutcome::Inserted(_)
        ));
        let mut permanent = AttemptResult::new(OutcomeClass::PermanentFailure);
        permanent.provider_ref = Some("final-3".to_string());
        let recorded = record_attempt_result(&mut conn, &fence, permanent).await?;
        assert_eq!(recorded.status, SideEffectStatus::Failed);
        assert_eq!(
            get_intent(&mut conn, third.side_effect_id).await?.status,
            SideEffectStatus::Failed
        );
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn adapter_timeout_maps_to_unknown_and_unverified_routes_to_needs_review() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let adapter = FakeAdapter::new("timeout_provider");
        adapter.hang(Duration::from_secs(5));
        let intent = created_intent(
            &db.pool,
            &adapter,
            draft("timeout_provider", "timeout-1", json!({"m": 1})),
        )
        .await;
        for bad in [Duration::ZERO, Duration::from_secs(24 * 60 * 60 + 1)] {
            let error = tick(
                &db.pool,
                &adapter,
                LedgerConfig {
                    adapter_timeout: bad,
                    ..LedgerConfig::default()
                },
                &context(),
            )
            .await
            .err()
            .expect("invalid adapter_timeout must be rejected");
            assert_eq!(error.code(), "integration.invalid_adapter_timeout");
        }
        let started = std::time::Instant::now();
        let config = LedgerConfig {
            adapter_timeout: Duration::from_millis(50),
            ..LedgerConfig::default()
        };
        let report = tick(&db.pool, &adapter, config, &context()).await?;
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "tick must not wait for a hung adapter"
        );
        assert_eq!(report.claimed, 1);
        assert_eq!(report.unknown, 1);
        assert_eq!(report.needs_review, 1);
        let stored = get_intent(&mut *db.pool.acquire().await?, intent.side_effect_id).await?;
        assert_eq!(stored.status, SideEffectStatus::NeedsReview);
        let last_error = stored.last_error.unwrap_or_default();
        assert!(
            last_error.contains("adapter timed out"),
            "timeout error expected: {last_error}"
        );
        let (outcome, error_code, retryable): (String, Option<String>, Option<bool>) =
            sqlx::query_as(
                "SELECT outcome, error_code, retryable FROM integration.attempts \
                 WHERE side_effect_id = $1",
            )
            .bind(intent.side_effect_id)
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(outcome, "ambiguous");
        assert_eq!(error_code.as_deref(), Some("adapter_timeout"));
        assert_eq!(retryable, Some(false));
        let receipts: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM integration.receipts WHERE side_effect_id = $1",
        )
        .bind(intent.side_effect_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(receipts, 0);
        let second = tick(&db.pool, &adapter, config, &context()).await?;
        assert_eq!(second.claimed, 0);
        assert_eq!(
            adapter.calls().len(),
            1,
            "timeout must not trigger blind retry"
        );
        assert_eq!(
            get_intent(&mut *db.pool.acquire().await?, intent.side_effect_id)
                .await?
                .status,
            SideEffectStatus::NeedsReview
        );
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn disposition_replay_creates_bounded_new_intent_with_audit() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let admin = seed_admin_user(&db.pool).await?;
        let admin_actor = format!("user:{admin}");
        let api_key = seed_api_key(&db.pool, admin, &["admin"], "active", None).await?;
        let api_actor = format!("api_key:{api_key}");

        let adapter = FakeAdapter::new("fake_provider");
        adapter.error(AdapterError::Ambiguous {
            reason: "ambiguous".to_string(),
            http_status: None,
        });
        adapter.accept("prov-replay");
        let original = created_intent(
            &db.pool,
            &adapter,
            draft("fake_provider", "replay-1", json!({"m": 1})),
        )
        .await;
        let report = tick(&db.pool, &adapter, LedgerConfig::default(), &context()).await?;
        assert_eq!(report.unknown, 1);
        assert_eq!(report.needs_review, 1);
        let original_review =
            get_intent(&mut *db.pool.acquire().await?, original.side_effect_id).await?;
        assert_eq!(original_review.status, SideEffectStatus::NeedsReview);

        let outcome = resolve_disposition(
            &db.pool,
            NewDisposition::new(
                original.side_effect_id,
                DispositionAction::ResendNewIntent,
                &api_actor,
                "provider confirmed message was not processed",
            ),
        )
        .await?;
        assert_eq!(outcome.original_status, SideEffectStatus::NeedsReview);
        assert_eq!(outcome.new_status, SideEffectStatus::Resolved);
        let replay_id = outcome
            .replay_side_effect_id
            .ok_or("resend disposition must create replay intent")?;
        let original_after =
            get_intent(&mut *db.pool.acquire().await?, original.side_effect_id).await?;
        assert_eq!(original_after.status, SideEffectStatus::Resolved);
        let replay = get_intent(&mut *db.pool.acquire().await?, replay_id).await?;
        assert_eq!(replay.status, SideEffectStatus::Pending);
        assert_eq!(replay.replay_of, Some(original.side_effect_id));
        assert_eq!(replay.replay_depth, 1);
        assert_eq!(replay.correlation_id, original.correlation_id);
        assert_ne!(replay.idempotency_key, original.idempotency_key);
        assert_ne!(replay.dedupe_key, original.dedupe_key);
        assert_eq!(replay.payload_ref, original.payload_ref);
        assert_eq!(replay.kind, original.kind);
        assert_eq!(replay.provider_key, original.provider_key);

        let disposition_row: (String, String, String, String, Option<String>, i64) =
            sqlx::query_as(
                "SELECT disposition, scope, actor, original_status, batch_ref, audit_seq \
                 FROM integration.dispositions WHERE side_effect_id = $1",
            )
            .bind(original.side_effect_id)
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(
            disposition_row,
            (
                "resend_new_intent".to_string(),
                "intent".to_string(),
                api_actor.clone(),
                "needs_review".to_string(),
                None,
                outcome.audit_seq,
            )
        );
        let audit: (String, String, String, serde_json::Value) = sqlx::query_as(
            "SELECT event_type, actor_type, actor_id, payload FROM app.audit_log WHERE seq = $1",
        )
        .bind(outcome.audit_seq)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(audit.0, "integration.disposition");
        assert_eq!(audit.1, "api_key");
        assert_eq!(audit.2, api_actor);
        assert_eq!(audit.3["disposition"], "resend_new_intent");
        assert_eq!(audit.3["scope"], "intent");
        assert!(audit.3["batch_ref"].is_null());
        assert_eq!(audit.3["replay_side_effect_id"], replay_id.to_string());

        // Replay is bounded: a second disposition on the original fails.
        let second_disposition = resolve_disposition(
            &db.pool,
            NewDisposition::new(
                original.side_effect_id,
                DispositionAction::ResendNewIntent,
                &admin_actor,
                "second resend",
            ),
        )
        .await
        .err()
        .ok_or("second disposition on resolved intent must fail")?;
        assert_eq!(second_disposition.code(), "integration.invalid_transition");
        let replayed: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM integration.side_effects WHERE replay_of = $1",
        )
        .bind(original.side_effect_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(replayed, 1);

        let report = tick(&db.pool, &adapter, LedgerConfig::default(), &context()).await?;
        assert_eq!(report.accepted, 1);
        let replay_after = get_intent(&mut *db.pool.acquire().await?, replay_id).await?;
        assert_eq!(replay_after.status, SideEffectStatus::Accepted);

        // mark_delivered resolves manual review (auto-classified from the
        // ambiguous outcome) into processed and records processed_at.
        let manual_adapter = FakeAdapter::new("manual_provider");
        manual_adapter.error(AdapterError::Ambiguous {
            reason: "ambiguous".to_string(),
            http_status: None,
        });
        let manual = created_intent(
            &db.pool,
            &manual_adapter,
            draft("manual_provider", "manual-1", json!({"m": 3})),
        )
        .await;
        let report = tick(
            &db.pool,
            &manual_adapter,
            LedgerConfig::default(),
            &context(),
        )
        .await?;
        assert_eq!(report.unknown, 1);
        assert_eq!(report.needs_review, 1);
        let outcome = resolve_disposition(
            &db.pool,
            NewDisposition::new(
                manual.side_effect_id,
                DispositionAction::MarkDelivered,
                &admin_actor,
                "provider portal shows delivered",
            ),
        )
        .await?;
        assert_eq!(outcome.original_status, SideEffectStatus::NeedsReview);
        assert_eq!(outcome.new_status, SideEffectStatus::Processed);
        let manual_after =
            get_intent(&mut *db.pool.acquire().await?, manual.side_effect_id).await?;
        assert_eq!(manual_after.status, SideEffectStatus::Processed);
        assert!(manual_after.processed_at.is_some());

        // Validation of disposition inputs.
        let fresh = created_intent(
            &db.pool,
            &manual_adapter,
            draft("manual_provider", "validation-1", json!({"m": 4})),
        )
        .await;
        let empty_reason = resolve_disposition(
            &db.pool,
            NewDisposition::new(
                fresh.side_effect_id,
                DispositionAction::Discard,
                &admin_actor,
                "   ",
            ),
        )
        .await
        .err()
        .ok_or("empty reason must fail")?;
        assert_eq!(empty_reason.code(), "integration.invalid_reason");
        let batch_on_single = resolve_disposition(
            &db.pool,
            NewDisposition {
                side_effect_id: fresh.side_effect_id,
                disposition: DispositionAction::Discard,
                actor: admin_actor.clone(),
                reason: "valid reason".to_string(),
                scope: DispositionScope::Batch,
                batch_ref: Some("batch-1".to_string()),
            },
        )
        .await
        .err()
        .ok_or("batch scope must be rejected by single-intent API")?;
        assert_eq!(batch_on_single.code(), "integration.invalid_scope");
        let bad_scope = resolve_disposition(
            &db.pool,
            NewDisposition {
                side_effect_id: fresh.side_effect_id,
                disposition: DispositionAction::Discard,
                actor: admin_actor,
                reason: "valid reason".to_string(),
                scope: DispositionScope::Intent,
                batch_ref: Some("batch-1".to_string()),
            },
        )
        .await
        .err()
        .ok_or("intent scope with batch_ref must fail")?;
        assert_eq!(bad_scope.code(), "integration.invalid_scope");
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn validation_bounds_and_response_truncation_are_enforced() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let adapter = FakeAdapter::new("fake_provider");

        // Short non-sensitive values survive redaction, so the payload is still
        // over the 64 KiB limit at size validation.
        let oversized = create_with(
            &db.pool,
            &adapter,
            draft(
                "fake_provider",
                "huge",
                json!({"items": vec!["abcdefghij"; 6_000]}),
            ),
        )
        .await
        .err()
        .ok_or("oversized payload must fail")?;
        assert_eq!(oversized.code(), "integration.invalid_payload_size");

        let mut bad_channel = draft("fake_provider", "bad-channel", json!({}));
        bad_channel.channel = Some("fax".to_string());
        let error = create_with(&db.pool, &adapter, bad_channel)
            .await
            .err()
            .ok_or("invalid channel must fail")?;
        assert_eq!(error.code(), "integration.invalid_channel");

        let mut bad_attempts = draft("fake_provider", "bad-attempts", json!({}));
        bad_attempts.max_attempts = Some(0);
        let error = create_with(&db.pool, &adapter, bad_attempts)
            .await
            .err()
            .ok_or("invalid max_attempts must fail")?;
        assert_eq!(error.code(), "integration.invalid_max_attempts");

        let mut empty_dedupe = draft("fake_provider", "   ", json!({}));
        empty_dedupe.provider_key = "fake_provider".to_string();
        let error = create_with(&db.pool, &adapter, empty_dedupe)
            .await
            .err()
            .ok_or("empty dedupe key must fail")?;
        assert_eq!(error.code(), "integration.invalid_dedupe_key");

        // Draft provider and adapter provider differ only when adapter is built
        // for another provider; build a second adapter to exercise the guard.
        let other = FakeAdapter::new("other_provider");
        let error = create_intent_for_adapter(
            &mut *db.pool.acquire().await?,
            &other,
            &context(),
            draft("fake_provider", "mismatch-2", json!({})),
        )
        .await
        .err()
        .ok_or("adapter/provider mismatch must fail")?;
        assert_eq!(error.code(), "integration.invalid_provider");

        // Long response excerpt is truncated on a UTF-8 boundary (<= 2048 bytes).
        let long_excerpt = "é".repeat(1_500);
        adapter.push(FakeResponse::Receipt(ProviderReceipt {
            provider_receipt_id: Some("prov-long".to_string()),
            outcome: OutcomeClass::Accepted,
            http_status: Some(200),
            response_excerpt: Some(long_excerpt),
            receipt_payload: Some(json!({"ok": true})),
        }));
        let intent = created_intent(
            &db.pool,
            &adapter,
            draft("fake_provider", "long-excerpt", json!({"m": 1})),
        )
        .await;
        let report = tick(&db.pool, &adapter, LedgerConfig::default(), &context()).await?;
        assert_eq!(report.accepted, 1);
        let excerpt: Option<String> = sqlx::query_scalar(
            "SELECT response_excerpt FROM integration.attempts WHERE side_effect_id = $1",
        )
        .bind(intent.side_effect_id)
        .fetch_one(&db.pool)
        .await?;
        let excerpt = excerpt.expect("excerpt stored");
        assert!(
            excerpt.len() <= 2_048,
            "unexpected excerpt len {}",
            excerpt.len()
        );
        assert!(excerpt.is_char_boundary(excerpt.len()));
        assert!(excerpt.len() >= 2_040);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[test]
fn disposition_eligibility_matrix_returns_typed_errors() {
    for action in [
        DispositionAction::AcceptRisk,
        DispositionAction::ResendNewIntent,
        DispositionAction::Discard,
        DispositionAction::MarkDelivered,
    ] {
        for status in SideEffectStatus::ALL {
            let expected = match action {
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
            };
            assert_eq!(
                action.allows_original_status(status),
                expected,
                "{action:?} from {status:?}"
            );
            match action.validate_original_status(status) {
                Ok(()) => assert!(expected),
                Err(error) => {
                    assert!(!expected);
                    assert_eq!(error.code(), "integration.invalid_disposition");
                }
            }
            if expected {
                assert!(
                    status.can_transition_to(action.target_status()),
                    "eligible {action:?} from {status:?} must be a legal transition"
                );
            } else if status.can_transition_to(action.target_status()) {
                assert_eq!(
                    action
                        .validate_original_status(status)
                        .expect_err("eligibility must reject")
                        .code(),
                    "integration.invalid_disposition"
                );
            } else {
                assert_eq!(
                    status
                        .validate_transition(action.target_status())
                        .expect_err("transition must reject")
                        .code(),
                    "integration.invalid_transition"
                );
            }
        }
    }
}

#[test]
fn retry_jitter_is_deterministic_bounded_and_capped() {
    let first = retry_delay_with_jitter(1, None, "seed-a");
    assert_eq!(first, retry_delay_with_jitter(1, None, "seed-a"));
    assert!((3.6..=4.4).contains(&first), "unexpected {first}");
    assert_eq!(retry_delay_with_jitter(0, None, "seed-a"), first);
    assert!((14.4..=17.6).contains(&retry_delay_with_jitter(2, None, "seed-b")));
    assert!(
        (0..16).any(|index| {
            let other = format!("seed-{index}");
            retry_delay_with_jitter(1, None, &other) != first
        }),
        "jitter must vary with seed"
    );
    assert_eq!(retry_delay_with_jitter(1, Some(100), "seed-a"), 100.0);
    assert_eq!(
        retry_delay_with_jitter(10, Some(100_000), "seed-a"),
        86_400.0
    );
    let capped = retry_delay_with_jitter(50, None, "seed-a");
    assert!((3_240.0..=3_960.0).contains(&capped), "unexpected {capped}");
}

#[test]
fn deployment_context_is_explicit_and_bounded() {
    for (org, deployment) in [("", "dep"), ("   ", "dep"), ("org", " "), ("org", "dep")] {
        let result = DeploymentContext::new(org, deployment);
        if org.trim().is_empty() || deployment.trim().is_empty() {
            let error = result.err().expect("blank context must be rejected");
            assert_eq!(error.code(), "integration.invalid_deployment_context");
        } else {
            assert!(result.is_ok());
        }
    }
    let long = "x".repeat(256);
    assert_eq!(
        DeploymentContext::new(long.clone(), "dep")
            .err()
            .expect("long org")
            .code(),
        "integration.invalid_deployment_context"
    );
    assert_eq!(
        DeploymentContext::new("org", long)
            .err()
            .expect("long deployment")
            .code(),
        "integration.invalid_deployment_context"
    );
    let trimmed = DeploymentContext::new("  org-a  ", "  dep-1 ").expect("trimmed context");
    assert_eq!(trimmed.organization_ref(), "org-a");
    assert_eq!(trimmed.deployment_ref(), "dep-1");
    let guard = trimmed.guard().expect("valid guard");
    assert_eq!(guard.organization_ref(), "org-a");
    assert_eq!(guard.deployment_ref(), "dep-1");
    let default = DeploymentContext::default();
    let guard = default.guard().expect("default guard");
    assert_eq!(guard.organization_ref(), "default-organization");
    assert_eq!(guard.deployment_ref(), "default-deployment");
}

#[tokio::test]
async fn deployment_scope_is_database_level_without_tenant_column_or_rls() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let tenant_columns: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM information_schema.columns \
             WHERE table_schema = 'integration' AND column_name = 'tenant_id'",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            tenant_columns, 0,
            "ADR-019: one organization per database/deployment; no tenant_id column"
        );
        let rls_tables: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = 'integration' AND c.relrowsecurity",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(rls_tables, 0, "ADR-019 default has no RLS tenant layer");

        let adapter = FakeAdapter::new("deployment_provider");
        adapter.accept("prov-deploy");
        let explicit = DeploymentContext::new("  org-a ", " dep-1  ").expect("valid context");
        let intent = match create_intent_for_adapter(
            &mut *db.pool.acquire().await?,
            &adapter,
            &explicit,
            draft(
                "deployment_provider",
                "deploy-1",
                json!({"fixture_ref": "d1"}),
            ),
        )
        .await?
        {
            CreateOutcome::Created(intent) | CreateOutcome::Existing(intent) => intent,
        };
        let report = tick(&db.pool, &adapter, LedgerConfig::default(), &explicit).await?;
        assert_eq!(report.accepted, 1);
        let stored = get_intent(&mut *db.pool.acquire().await?, intent.side_effect_id).await?;
        assert_eq!(stored.status, SideEffectStatus::Accepted);
        // Deployment context is runtime scope metadata, not persisted per row.
        let correlation_refs: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM integration.side_effects \
             WHERE correlation_id = 'corr-deploy-1' AND provider_key = 'deployment_provider'",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(correlation_refs, 1);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn redaction_policy_guards_payloads_metadata_receipts_and_audit() -> TestResult {
    let db = TestDb::fresh().await?;
    let logs = LogCapture::default();
    let _log_guard = tracing::subscriber::set_default(logs.clone());
    let result: TestResult = async {
        // Claim-check policy: sensitive/body keys and secret/PII values are
        // rejected before persistence.
        assert!(validate_payload_ref(&json!({
            "message_ref": "m-1",
            "correlation": "0193a5f0-7b2c-7d3e-8f40-123456789abc"
        }))
        .is_ok());
        for bad in [
            json!({"email": "alice@example.com"}),
            json!({"recipient_email": "alice@example.com"}),
            json!({"body": "hello"}),
            json!({"nested": {"html": "<p>hi</p>"}}),
            json!({"subject": "welcome"}),
            json!({"note": "write alice@example.com"}),
            json!({"note": "token sk_live_ABCDEF123456"}),
            json!({"note": "call +1 555 123 4567"}),
            json!({"note": "ghp_abcdefghijklmnop"}),
            json!(["not", "an", "object"]),
        ] {
            assert!(
                validate_payload_ref(&bad).is_err(),
                "claim-check must reject {bad}"
            );
        }

        let adapter = FakeAdapter::new("redaction_provider");
        for (index, payload) in [
            json!({"email": "alice@example.com"}),
            json!({"body": "hello"}),
            json!({"note": "write alice@example.com"}),
            json!({"note": "sk_live_ABCDEF123456"}),
        ]
        .into_iter()
        .enumerate()
        {
            let error = create_with(
                &db.pool,
                &adapter,
                draft("redaction_provider", &format!("reject-{index}"), payload),
            )
            .await
            .err()
            .expect("sensitive payload_ref must be rejected");
            assert_eq!(error.code(), "integration.sensitive_payload");
        }
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM integration.side_effects")
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(count, 0, "rejected payloads must not persist rows");

        let mut overlong_subject = draft(
            "redaction_provider",
            "reject-subject-long",
            json!({"message_ref": "m-long"}),
        );
        overlong_subject.subject_ref = Some("x".repeat(256));
        let error = create_with(&db.pool, &adapter, overlong_subject)
            .await
            .err()
            .expect("overlong subject_ref must be rejected");
        assert_eq!(error.code(), "integration.invalid_subject_ref");

        // Operational metadata with PII is redacted, not rejected.
        let mut with_pii_correlation = draft(
            "redaction_provider",
            "pii-correlation",
            json!({"message_ref": "m-1"}),
        );
        with_pii_correlation.correlation_id = Some("support alice@example.com".to_string());
        with_pii_correlation.subject_ref =
            Some("support alice@example.com sk_live_ABCDEF123456".to_string());
        let receipt_intent = created_intent(&db.pool, &adapter, with_pii_correlation).await;
        assert_eq!(
            receipt_intent.correlation_id.as_deref(),
            Some("support [REDACTED]")
        );
        assert_eq!(
            receipt_intent.subject_ref.as_deref(),
            Some("support [REDACTED] [REDACTED]")
        );
        let stored_subject: Option<String> = sqlx::query_scalar(
            "SELECT subject_ref FROM integration.side_effects WHERE side_effect_id = $1",
        )
        .bind(receipt_intent.side_effect_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            stored_subject.as_deref(),
            Some("support [REDACTED] [REDACTED]")
        );

        adapter.push(FakeResponse::Receipt(ProviderReceipt {
            provider_receipt_id: Some("sk_live_ABCDEF123456".to_string()),
            outcome: OutcomeClass::Accepted,
            http_status: Some(202),
            response_excerpt: Some(
                "sent to alice@example.com with sk_live_ABCDEF123456 and +1 555 123 4567"
                    .to_string(),
            ),
            receipt_payload: Some(json!({
                "email": "alice@example.com",
                "access_token": "tok-123",
                "body": "hello body",
                "note": "write alice@example.com",
                "status": "accepted"
            })),
        }));
        let report = tick(&db.pool, &adapter, LedgerConfig::default(), &context()).await?;
        assert_eq!(report.accepted, 1);
        let attempt: (String, Option<String>) = sqlx::query_as(
            "SELECT provider_ref, response_excerpt FROM integration.attempts \
             WHERE side_effect_id = $1",
        )
        .bind(receipt_intent.side_effect_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(attempt.0, REDACTED);
        let excerpt = attempt.1.expect("excerpt stored");
        assert!(excerpt.contains(REDACTED));
        for raw in [
            "alice@example.com",
            "sk_live_ABCDEF123456",
            "555 123 4567",
            "tok-123",
        ] {
            assert!(
                !excerpt.contains(raw),
                "response excerpt leaked {raw}: {excerpt}"
            );
        }
        let receipt_payload: serde_json::Value = sqlx::query_scalar(
            "SELECT payload FROM integration.receipts WHERE side_effect_id = $1",
        )
        .bind(receipt_intent.side_effect_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(receipt_payload["email"], REDACTED);
        assert_eq!(receipt_payload["access_token"], REDACTED);
        assert_eq!(receipt_payload["body"], REDACTED);
        assert_eq!(receipt_payload["note"], format!("write {REDACTED}"));
        assert_eq!(receipt_payload["status"], "accepted");
        let receipt_ref: String = sqlx::query_scalar(
            "SELECT provider_receipt_id FROM integration.receipts WHERE side_effect_id = $1",
        )
        .bind(receipt_intent.side_effect_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(receipt_ref, REDACTED);

        // Attempt errors, response excerpts and provider refs are redacted in
        // the storage boundary before persistence.
        let failing = created_intent(
            &db.pool,
            &adapter,
            draft(
                "redaction_provider",
                "failing-pii",
                json!({"message_ref": "m-2"}),
            ),
        )
        .await;
        let mut conn = db.pool.acquire().await?;
        let claimed =
            claim_due_for_provider(&mut conn, "redaction_provider", 10, Duration::from_secs(30))
                .await?;
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].intent.side_effect_id, failing.side_effect_id);
        mark_in_flight(&mut conn, &claimed[0].fence).await?;
        let mut result = AttemptResult::new(OutcomeClass::RetryableFailure);
        result.http_status = Some(429);
        result.provider_ref = Some("ghp_abcdefghijklmnop".to_string());
        result.error = Some(
            "send to alice@example.com token sk_live_ABCDEF123456 phone +1 555 123 4567"
                .to_string(),
        );
        result.error_code = Some("secret=topsecretvalue".to_string());
        result.response_excerpt = Some("alice@example.com said hi".to_string());
        record_attempt_result(&mut conn, &claimed[0].fence, result).await?;
        drop(conn);

        let failed_intent =
            get_intent(&mut *db.pool.acquire().await?, failing.side_effect_id).await?;
        assert_eq!(failed_intent.status, SideEffectStatus::Pending);
        assert_eq!(failed_intent.attempts, 1);
        assert_eq!(failed_intent.dispatch_attempts, 1);
        let last_error = failed_intent.last_error.expect("last_error stored");
        assert!(last_error.contains(REDACTED));
        for raw in ["alice@example.com", "sk_live_ABCDEF123456", "555 123 4567"] {
            assert!(!last_error.contains(raw), "last_error leaked {raw}");
        }
        let attempt_meta: (String, String, String) = sqlx::query_as(
            "SELECT provider_ref, error_code, response_excerpt FROM integration.attempts \
             WHERE side_effect_id = $1",
        )
        .bind(failing.side_effect_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(attempt_meta.0, REDACTED);
        assert_eq!(attempt_meta.1, format!("secret={REDACTED}"));
        assert_eq!(attempt_meta.2, format!("{REDACTED} said hi"));

        // Audit payloads are redacted before hashing; the chain commits to the
        // redacted evidence.
        let (audit_seq, _) = append_audit(
            &mut *db.pool.acquire().await?,
            &NewAudit {
                event_type: "integration.test_redaction".to_string(),
                actor_type: "system".to_string(),
                actor_id: None,
                subject_type: Some("side_effect".to_string()),
                subject_id: Some(receipt_intent.side_effect_id.to_string()),
                payload: json!({
                    "email": "alice@example.com",
                    "note": "call +1 555 123 4567 token sk_live_ABCDEF123456",
                    "nested": {"access_token": "tok-abc"}
                }),
            },
        )
        .await?;
        let (
            stored_payload,
            payload_text,
            entry_hash,
            prev_hash,
            created_at,
            event_type,
            subject_type,
            subject_id,
        ): AuditRow = sqlx::query_as(
            "SELECT payload, payload::text, entry_hash, prev_hash, created_at, \
                    event_type, subject_type, subject_id \
             FROM app.audit_log WHERE seq = $1",
        )
        .bind(audit_seq)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(stored_payload["email"], REDACTED);
        assert_eq!(stored_payload["nested"]["access_token"], REDACTED);
        let note = stored_payload["note"].as_str().expect("note is text");
        assert!(note.contains(REDACTED));
        for raw in ["alice@example.com", "555 123 4567", "sk_live_ABCDEF123456"] {
            assert!(!payload_text.contains(raw), "audit payload leaked {raw}");
            assert!(!note.contains(raw), "audit note leaked {raw}");
        }
        assert_eq!(
            audit_entry_hash(
                &prev_hash,
                audit_seq,
                &event_type,
                subject_type.as_deref(),
                subject_id.as_deref(),
                &payload_text,
                created_at,
            ),
            entry_hash,
            "audit hash must match redacted payload text"
        );

        // Disposition reason and batch_ref are redacted in both dispositions
        // and audit evidence.
        let admin = seed_admin_user(&db.pool).await?;
        let admin_actor = format!("user:{admin}");
        let first_review = created_intent(
            &db.pool,
            &adapter,
            draft(
                "redaction_provider",
                "redact-batch-1",
                json!({"message_ref": "m-3"}),
            ),
        )
        .await;
        let second_review = created_intent(
            &db.pool,
            &adapter,
            draft(
                "redaction_provider",
                "redact-batch-2",
                json!({"message_ref": "m-4"}),
            ),
        )
        .await;
        force_status(
            &db.pool,
            first_review.side_effect_id,
            SideEffectStatus::NeedsReview,
        )
        .await?;
        force_status(
            &db.pool,
            second_review.side_effect_id,
            SideEffectStatus::NeedsReview,
        )
        .await?;
        let batch = resolve_disposition_batch(
            &db.pool,
            NewDispositionBatch {
                side_effect_ids: vec![first_review.side_effect_id, second_review.side_effect_id],
                disposition: DispositionAction::Discard,
                actor: admin_actor.clone(),
                reason: "operator note: alice@example.com sk_live_ABCDEF123456".to_string(),
                batch_ref: "batch alice@example.com".to_string(),
            },
        )
        .await?;
        assert_eq!(batch.batch_ref, format!("batch {REDACTED}"));
        let stored_batch: Vec<(String, String, String)> = sqlx::query_as(
            "SELECT reason, batch_ref, actor FROM integration.dispositions \
             WHERE side_effect_id = ANY($1) ORDER BY side_effect_id",
        )
        .bind(vec![
            first_review.side_effect_id,
            second_review.side_effect_id,
        ])
        .fetch_all(&db.pool)
        .await?;
        assert_eq!(stored_batch.len(), 2);
        for (reason, batch_ref, actor) in stored_batch {
            assert!(reason.contains(REDACTED));
            assert!(!reason.contains("alice@example.com"));
            assert!(!reason.contains("sk_live_ABCDEF123456"));
            assert_eq!(batch_ref, format!("batch {REDACTED}"));
            assert_eq!(actor, admin_actor);
        }
        for outcome in &batch.outcomes {
            let (payload, payload_text): (serde_json::Value, String) =
                sqlx::query_as("SELECT payload, payload::text FROM app.audit_log WHERE seq = $1")
                    .bind(outcome.audit_seq)
                    .fetch_one(&db.pool)
                    .await?;
            assert_eq!(
                payload["reason"],
                format!("operator note: {REDACTED} {REDACTED}")
            );
            assert_eq!(payload["batch_ref"], format!("batch {REDACTED}"));
            assert!(!payload_text.contains("alice@example.com"));
            assert!(!payload_text.contains("sk_live_ABCDEF123456"));
        }

        // Seeded PII/secret values must not appear in ledger logs either.
        let captured = logs.lines();
        assert!(
            !captured.is_empty(),
            "tracing subscriber must capture ledger events"
        );
        let joined = captured.join("\n");
        for raw in [
            "alice@example.com",
            "sk_live_ABCDEF123456",
            "555 123 4567",
            "tok-123",
            "ghp_abcdefghijklmnop",
            "topsecretvalue",
            "tok-abc",
        ] {
            assert!(!joined.contains(raw), "ledger logs leaked {raw}: {joined}");
        }
        assert!(joined.contains(REDACTED), "redacted log evidence expected");
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn redaction_regressions_cover_escaped_assignments_base64_reference_keys_and_audit(
) -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        // Reference keys bypass PII key tokens but not secret tokens/phrases;
        // escaped/base64/assignment values are still rejected.
        assert!(validate_payload_ref(&json!({
            "recipient_ref": "15551234567",
            "email_ref": "profile-0193a5f0-7b2c-7d3e-8f40-123456789abc",
            "provider_receipt_ref": "provider_receipt_0123456789abcdefghijklmnopqrstuvwxyz"
        }))
        .is_ok());
        for bad in [
            json!({"note": "alice\\u0040example.com"}),
            json!({"note": "c2VjcmV0X3Rva2VuX2FiYzEyMw=="}),
            json!({"note": "password = hunter2"}),
            json!({"note": "Authorization: Basic dXNlcjpwYXNzd29yZA=="}),
            json!({"full_name": "Alice Example"}),
            json!({"email_ref": "alice@example.com"}),
            json!({"api_key_ref": "abc"}),
            json!({"token_ref": "sk_live_ABCDEF123456"}),
        ] {
            assert!(validate_payload_ref(&bad).is_err(), "must reject {bad}");
        }

        let base64 = "c2VjcmV0X3Rva2VuX2FiYzEyMw==";
        let basic = "dXNlcjpwYXNzd29yZA==";
        let adapter = FakeAdapter::new("redaction_regression_provider");
        let escaped_excerpt = format!(
            "escaped alice\\u0040example.com password = hunter2 \
             Authorization: Basic {basic} token {base64} line1\\nline2"
        );
        adapter.push(FakeResponse::Receipt(ProviderReceipt {
            provider_receipt_id: Some("ref alice\\u0040example.com".to_string()),
            outcome: OutcomeClass::Accepted,
            http_status: Some(202),
            response_excerpt: Some(escaped_excerpt.clone()),
            receipt_payload: Some(json!({"status": "accepted"})),
        }));
        adapter.error(AdapterError::Retryable {
            reason: format!(
                "failed alice\\u0040example.com password = hunter2 \
                 Authorization: Basic {basic} token {base64} keep\\ntext"
            ),
            retry_after_secs: None,
        });
        let accepted = created_intent(
            &db.pool,
            &adapter,
            draft(
                "redaction_regression_provider",
                "redact-reg-accepted",
                json!({"message_ref": "rr1"}),
            ),
        )
        .await;
        let retrying = created_intent(
            &db.pool,
            &adapter,
            draft(
                "redaction_regression_provider",
                "redact-reg-retry",
                json!({"message_ref": "rr2"}),
            ),
        )
        .await;
        let report = tick(&db.pool, &adapter, LedgerConfig::default(), &context()).await?;
        assert_eq!(report.accepted, 1);
        assert_eq!(report.retry_scheduled, 1);

        let (provider_ref, response_excerpt): (Option<String>, Option<String>) = sqlx::query_as(
            "SELECT provider_ref, response_excerpt FROM integration.attempts \
             WHERE side_effect_id = $1",
        )
        .bind(accepted.side_effect_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(provider_ref.as_deref(), Some("ref [REDACTED]"));
        let excerpt = response_excerpt.expect("excerpt stored");
        assert!(excerpt.contains(REDACTED), "{excerpt}");
        assert!(
            excerpt.contains("line1\\nline2"),
            "benign escape altered: {excerpt}"
        );
        for raw in ["alice", "example.com", "hunter2", basic, base64] {
            assert!(!excerpt.contains(raw), "excerpt leaked {raw}: {excerpt}");
        }

        let last_error = get_intent(&mut *db.pool.acquire().await?, retrying.side_effect_id)
            .await?
            .last_error
            .expect("last_error stored");
        assert!(last_error.contains(REDACTED), "{last_error}");
        assert!(
            last_error.contains("keep\\ntext"),
            "benign escape altered: {last_error}"
        );
        for raw in ["alice", "example.com", "hunter2", basic, base64] {
            assert!(
                !last_error.contains(raw),
                "last_error leaked {raw}: {last_error}"
            );
        }

        // Disposition reason, batch_ref and audit payload apply the same
        // escaped/assignment/base64 redaction.
        let admin = seed_admin_user(&db.pool).await?;
        let admin_actor = format!("user:{admin}");
        let review = created_intent(
            &db.pool,
            &adapter,
            draft(
                "redaction_regression_provider",
                "redact-reg-review",
                json!({"message_ref": "rr3"}),
            ),
        )
        .await;
        force_status(
            &db.pool,
            review.side_effect_id,
            SideEffectStatus::NeedsReview,
        )
        .await?;
        let reason = format!("note alice\\u0040example.com password = hunter2 token {base64}");
        let batch_ref = format!("batch Authorization: Basic {basic} {base64}");
        let batch = resolve_disposition_batch(
            &db.pool,
            NewDispositionBatch {
                side_effect_ids: vec![review.side_effect_id],
                disposition: DispositionAction::Discard,
                actor: admin_actor,
                reason,
                batch_ref,
            },
        )
        .await?;
        let stored_reason: String = sqlx::query_scalar(
            "SELECT reason FROM integration.dispositions WHERE side_effect_id = $1",
        )
        .bind(review.side_effect_id)
        .fetch_one(&db.pool)
        .await?;
        let stored_batch = batch.batch_ref.clone();
        for raw in ["alice", "example.com", "hunter2", basic, base64] {
            assert!(
                !stored_reason.contains(raw),
                "reason leaked {raw}: {stored_reason}"
            );
            assert!(
                !stored_batch.contains(raw),
                "batch_ref leaked {raw}: {stored_batch}"
            );
        }
        assert!(stored_reason.contains(REDACTED));
        assert!(stored_batch.contains(REDACTED));
        let outcome = &batch.outcomes[0];
        let (payload, payload_text): (serde_json::Value, String) =
            sqlx::query_as("SELECT payload, payload::text FROM app.audit_log WHERE seq = $1")
                .bind(outcome.audit_seq)
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(payload["reason"], stored_reason);
        assert_eq!(payload["batch_ref"], stored_batch);
        let payload_string = payload.to_string();
        for raw in ["alice", "example.com", "hunter2", basic, base64] {
            assert!(
                !payload_text.contains(raw) && !payload_string.contains(raw),
                "audit payload leaked {raw}: {payload_text}"
            );
        }
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn logs_and_spans_never_emit_raw_context_provider_or_correlation() -> TestResult {
    let db = TestDb::fresh().await?;
    let logs = LogCapture::default();
    let _log_guard = tracing::subscriber::set_default(logs.clone());
    let result: TestResult = async {
        let raw_org = "org alice@example.com";
        let raw_deploy = "deploy sk_live_ABCDEF123456";
        let provider = "safe_provider";
        let raw_correlation = "corr alice@example.com sk_live_ABCDEF123456";
        let explicit = DeploymentContext::new(raw_org, raw_deploy)?;
        let adapter = FakeAdapter::new(provider);
        adapter.accept("log-provider-receipt");
        let mut intent_draft = draft(
            provider,
            "log-redaction-1",
            json!({"fixture_ref": "log"}),
        );
        intent_draft.correlation_id = Some(raw_correlation.to_string());
        let mut conn = db.pool.acquire().await?;
        let created =
            create_intent_for_adapter(&mut conn, adapter.as_ref(), &explicit, intent_draft).await?;
        assert!(matches!(created, CreateOutcome::Created(_)));
        drop(conn);
        let report = tick(&db.pool, &adapter, LedgerConfig::default(), &explicit).await?;
        assert_eq!(report.accepted, 1);

        // Exercise the reconcile span as well: force a second fresh intent to
        // Unknown, enable verified reconciliation and return no provider record.
        let reconcile_target = created_intent(
            &db.pool,
            &adapter,
            draft(
                provider,
                "log-redaction-reconcile",
                json!({"fixture_ref": "reconcile"}),
            ),
        )
        .await;
        assert_eq!(
            reconcile_target.correlation_id.as_deref(),
            Some("corr-log-redaction-reconcile")
        );
        force_status(
            &db.pool,
            reconcile_target.side_effect_id,
            SideEffectStatus::Unknown,
        )
        .await?;
        set_reconcile_capability(&db.pool, provider, "supported_unverified", true).await?;
        adapter.reconcile_none();
        let outcome = reconcile_intent(
            &db.pool,
            &adapter,
            reconcile_target.side_effect_id,
            LedgerConfig::default(),
        )
        .await?;
        assert_eq!(outcome, ReconcileOutcome::NoRecord);

        let captured = logs.lines();
        let joined = captured.join("\n");
        let attempt_span = captured
            .iter()
            .find(|line| line.starts_with("SPAN delivery.attempt"))
            .ok_or("attempt span must be captured")?;
        let reconcile_span = captured
            .iter()
            .find(|line| line.starts_with("SPAN delivery.reconcile"))
            .ok_or("reconcile span must be captured")?;
        assert!(
            attempt_span.contains("correlation_id=")
                && reconcile_span.contains("correlation_id="),
            "both spans must carry redacted correlation_id: {joined}"
        );
        assert!(
            attempt_span.contains("provider_key=safe_provider")
                && reconcile_span.contains("provider_key=safe_provider"),
            "safe provider keys must be preserved: {joined}"
        );
        assert!(
            joined.contains("side_effect_id=") && joined.contains("attempt_id="),
            "span fields must be captured: {joined}"
        );
        for raw in ["alice@example.com", "sk_live_ABCDEF123456"] {
            assert!(!joined.contains(raw), "logs/spans leaked {raw}: {joined}");
        }
        assert!(
            joined.contains(REDACTED),
            "redaction markers expected in logs/spans: {joined}"
        );
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn operational_identifiers_are_preserved_and_distinct_receipts_do_not_conflict() -> TestResult
{
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let adapter = FakeAdapter::new("identifier_provider");
        let long_correlation = "0123456789abcdef0123456789abcdef";
        let mut with_correlation = draft(
            "identifier_provider",
            "identifier-correlation",
            json!({"message_ref": "id-1"}),
        );
        with_correlation.correlation_id = Some(long_correlation.to_string());
        let first = created_intent(&db.pool, &adapter, with_correlation).await;
        assert_eq!(first.correlation_id.as_deref(), Some(long_correlation));

        // Prefixed UUID and long opaque provider receipt ids are operational
        // evidence, not secrets: they must survive redaction so distinct
        // receipts never collapse onto the same dedupe identity.
        let prefixed_uuid_receipt =
            "identifier_provider-0193a5f0-7b2c-7d3e-8f40-123456789abc".to_string();
        let long_opaque_receipt =
            "identifier_provider_receipt_0123456789abcdefghijklmnopqrstuvwxyz".to_string();
        assert!(long_opaque_receipt.len() >= 32);
        adapter.accept(&prefixed_uuid_receipt);
        let report = tick(&db.pool, &adapter, LedgerConfig::default(), &context()).await?;
        assert_eq!(report.accepted, 1);

        let second = created_intent(
            &db.pool,
            &adapter,
            draft(
                "identifier_provider",
                "identifier-second",
                json!({"message_ref": "id-2"}),
            ),
        )
        .await;
        adapter.accept(&long_opaque_receipt);
        let report = tick(&db.pool, &adapter, LedgerConfig::default(), &context()).await?;
        assert_eq!(report.accepted, 1);

        let stored: Vec<(Uuid, String)> = sqlx::query_as(
            "SELECT side_effect_id, provider_receipt_id FROM integration.receipts \
             WHERE provider_key = 'identifier_provider' ORDER BY received_at",
        )
        .fetch_all(&db.pool)
        .await?;
        assert_eq!(stored.len(), 2);
        let by_side: HashMap<Uuid, String> = stored.into_iter().collect();
        assert_eq!(
            by_side.get(&first.side_effect_id).map(String::as_str),
            Some(prefixed_uuid_receipt.as_str())
        );
        assert_eq!(
            by_side.get(&second.side_effect_id).map(String::as_str),
            Some(long_opaque_receipt.as_str())
        );
        let attempt_refs: Vec<(Uuid, String)> = sqlx::query_as(
            "SELECT a.side_effect_id, a.provider_ref FROM integration.attempts a \
             JOIN integration.side_effects s USING (side_effect_id) \
             WHERE s.provider_key = 'identifier_provider' AND a.outcome = 'accepted'",
        )
        .fetch_all(&db.pool)
        .await?;
        assert_eq!(attempt_refs.len(), 2);
        for (side, provider_ref) in attempt_refs {
            assert_eq!(by_side.get(&side), Some(&provider_ref));
        }

        // Direct callback receipts are redacted at the same persistence boundary.
        let mut conn = db.pool.acquire().await?;
        let callback = new_receipt(
            "identifier_provider",
            Some("sk_live_ABCDEF123456"),
            None,
            None,
            ReceiptStatus::Accepted,
            false,
            Utc::now(),
            json!({"status": "accepted"}),
        );
        assert!(matches!(
            record_receipt(&mut conn, callback).await?,
            ReceiptOutcome::Inserted(_)
        ));
        let redacted_ref: String = sqlx::query_scalar(
            "SELECT provider_receipt_id FROM integration.receipts \
             WHERE provider_key = 'identifier_provider' AND side_effect_id IS NULL",
        )
        .fetch_one(&mut *conn)
        .await?;
        assert_eq!(redacted_ref, REDACTED);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn receipt_dedupe_links_conflicts_and_rollback_are_safe() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let occurred = Utc::now();
        let mut conn = db.pool.acquire().await?;

        // NULL provider_receipt_id receipts dedupe by full evidence fingerprint.
        let null_first = new_receipt(
            "null_provider",
            None,
            None,
            None,
            ReceiptStatus::Processed,
            false,
            occurred,
            json!({"fixture_ref": "null-1"}),
        );
        let first = record_receipt(&mut conn, null_first.clone()).await?;
        let first_id = match first {
            ReceiptOutcome::Inserted(receipt) => receipt.receipt_id,
            _ => return Err("first NULL-id receipt must insert".into()),
        };
        let stored_null_key: String = sqlx::query_scalar(
            "SELECT receipt_dedupe_key FROM integration.receipts WHERE receipt_id = $1",
        )
        .bind(first_id)
        .fetch_one(&mut *conn)
        .await?;
        let expected_null_key: String = sqlx::query_scalar(
            "SELECT 'null:' || encode(sha256(convert_to( \
                provider_key || '|' || status || '|' || \
                to_char(occurred_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') || '|' || \
                payload::text, 'UTF8')), 'hex') \
             FROM integration.receipts WHERE receipt_id = $1",
        )
        .bind(first_id)
        .fetch_one(&mut *conn)
        .await?;
        assert_eq!(
            stored_null_key, expected_null_key,
            "runtime dedupe key must match migration 0023 backfill SQL"
        );
        match record_receipt(&mut conn, null_first.clone()).await? {
            ReceiptOutcome::Duplicate(receipt) => assert_eq!(receipt.receipt_id, first_id),
            _ => return Err("identical NULL-id receipt must duplicate".into()),
        }
        let mut different_payload = null_first.clone();
        different_payload.payload = json!({"fixture_ref": "null-2"});
        match record_receipt(&mut conn, different_payload).await? {
            ReceiptOutcome::Inserted(receipt) => assert_ne!(receipt.receipt_id, first_id),
            _ => return Err("different NULL-id payload must insert distinctly".into()),
        }
        let mut different_time = null_first.clone();
        different_time.occurred_at = occurred + chrono::Duration::seconds(1);
        match record_receipt(&mut conn, different_time).await? {
            ReceiptOutcome::Inserted(_) => {}
            _ => return Err("different NULL-id occurred_at must insert distinctly".into()),
        }
        let mut different_provider = null_first.clone();
        different_provider.provider_key = "null_provider_other".to_string();
        match record_receipt(&mut conn, different_provider).await? {
            ReceiptOutcome::Inserted(_) => {}
            _ => return Err("different provider NULL-id receipt must insert".into()),
        }
        let null_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM integration.receipts \
             WHERE provider_receipt_id IS NULL AND provider_key LIKE 'null_provider%'",
        )
        .fetch_one(&mut *conn)
        .await?;
        assert_eq!(null_count, 4);

        // A callback first seen unlinked is linked when the side effect becomes
        // known, then duplicates are idempotent.
        let adapter = FakeAdapter::new("receipt_provider");
        let link_intent = created_intent(
            &db.pool,
            &adapter,
            draft("receipt_provider", "link-1", json!({"fixture_ref": "l1"})),
        )
        .await;
        let callback = new_receipt(
            "receipt_provider",
            Some("cb-link"),
            None,
            None,
            ReceiptStatus::Processed,
            false,
            occurred,
            json!({"fixture_ref": "link"}),
        );
        let stored = match record_receipt(&mut conn, callback.clone()).await? {
            ReceiptOutcome::Inserted(receipt) => receipt,
            _ => return Err("unlinked callback must insert".into()),
        };
        let mut linked_input = callback.clone();
        linked_input.side_effect_id = Some(link_intent.side_effect_id);
        let linked = match record_receipt(&mut conn, linked_input.clone()).await? {
            ReceiptOutcome::Linked(receipt) => receipt,
            _ => return Err("known side effect must link existing receipt".into()),
        };
        assert_eq!(linked.receipt_id, stored.receipt_id);
        assert_eq!(linked.side_effect_id, Some(link_intent.side_effect_id));
        match record_receipt(&mut conn, linked_input).await? {
            ReceiptOutcome::Duplicate(receipt) => {
                assert_eq!(receipt.receipt_id, stored.receipt_id);
                assert_eq!(receipt.side_effect_id, Some(link_intent.side_effect_id));
            }
            _ => return Err("linked callback must duplicate".into()),
        }

        // Conflicting side effect or payload for an existing provider receipt id
        // fails loudly and leaves the original receipt untouched.
        let conflict_intent = created_intent(
            &db.pool,
            &adapter,
            draft(
                "receipt_provider",
                "conflict-1",
                json!({"fixture_ref": "c1"}),
            ),
        )
        .await;
        let original_conflict = new_receipt(
            "receipt_provider",
            Some("cb-conflict"),
            Some(link_intent.side_effect_id),
            None,
            ReceiptStatus::Accepted,
            false,
            occurred,
            json!({"fixture_ref": "conflict"}),
        );
        assert!(matches!(
            record_receipt(&mut conn, original_conflict.clone()).await?,
            ReceiptOutcome::Inserted(_)
        ));
        let mut side_mismatch = original_conflict.clone();
        side_mismatch.side_effect_id = Some(conflict_intent.side_effect_id);
        assert_eq!(
            record_receipt(&mut conn, side_mismatch)
                .await
                .err()
                .expect("side-effect mismatch must conflict")
                .code(),
            "integration.receipt_conflict"
        );
        let mut payload_mismatch = original_conflict.clone();
        payload_mismatch.payload = json!({"fixture_ref": "other"});
        assert_eq!(
            record_receipt(&mut conn, payload_mismatch)
                .await
                .err()
                .expect("payload mismatch must conflict")
                .code(),
            "integration.receipt_conflict"
        );
        let conflict_rows: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM integration.receipts \
             WHERE provider_key = 'receipt_provider' AND provider_receipt_id = 'cb-conflict'",
        )
        .fetch_one(&mut *conn)
        .await?;
        assert_eq!(conflict_rows, 1);
        let conflict_side: Option<Uuid> = sqlx::query_scalar(
            "SELECT side_effect_id FROM integration.receipts \
             WHERE provider_key = 'receipt_provider' AND provider_receipt_id = 'cb-conflict'",
        )
        .fetch_one(&mut *conn)
        .await?;
        assert_eq!(conflict_side, Some(link_intent.side_effect_id));

        // Attempt mismatch conflicts as well.
        let attempt_provider = FakeAdapter::new("attempt_provider");
        let attempt_a = created_intent(
            &db.pool,
            &attempt_provider,
            draft("attempt_provider", "attempt-a", json!({"fixture_ref": "a"})),
        )
        .await;
        let attempt_b = created_intent(
            &db.pool,
            &attempt_provider,
            draft("attempt_provider", "attempt-b", json!({"fixture_ref": "b"})),
        )
        .await;
        let claimed =
            claim_due_for_provider(&mut conn, "attempt_provider", 10, Duration::from_secs(30))
                .await?;
        let first_attempt = claimed
            .iter()
            .find(|item| item.intent.side_effect_id == attempt_a.side_effect_id)
            .ok_or("attempt A not claimed")?
            .attempt
            .attempt_id;
        let second_attempt = claimed
            .iter()
            .find(|item| item.intent.side_effect_id == attempt_b.side_effect_id)
            .ok_or("attempt B not claimed")?
            .attempt
            .attempt_id;
        assert_ne!(first_attempt, second_attempt);
        let attempt_receipt = new_receipt(
            "attempt_provider",
            Some("cb-attempt"),
            Some(attempt_a.side_effect_id),
            Some(first_attempt),
            ReceiptStatus::Accepted,
            false,
            occurred,
            json!({"fixture_ref": "attempt"}),
        );
        assert!(matches!(
            record_receipt(&mut conn, attempt_receipt.clone()).await?,
            ReceiptOutcome::Inserted(_)
        ));
        let mut attempt_mismatch = attempt_receipt;
        attempt_mismatch.attempt_id = Some(second_attempt);
        assert_eq!(
            record_receipt(&mut conn, attempt_mismatch)
                .await
                .err()
                .expect("attempt mismatch must conflict")
                .code(),
            "integration.receipt_conflict"
        );
        drop(conn);

        // A receipt conflict while recording an attempt rolls back the fenced
        // side-effect/attempt update, leaving work recoverable.
        let rollback_adapter = FakeAdapter::new("rollback_provider");
        let rollback_intent = created_intent(
            &db.pool,
            &rollback_adapter,
            draft(
                "rollback_provider",
                "rollback-1",
                json!({"fixture_ref": "r"}),
            ),
        )
        .await;
        let mut conn = db.pool.acquire().await?;
        let preexisting = new_receipt(
            "rollback_provider",
            Some("cb-rollback"),
            Some(link_intent.side_effect_id),
            None,
            ReceiptStatus::Accepted,
            false,
            occurred,
            json!({"fixture_ref": "rollback"}),
        );
        assert!(matches!(
            record_receipt(&mut conn, preexisting).await?,
            ReceiptOutcome::Inserted(_)
        ));
        let claimed =
            claim_due_for_provider(&mut conn, "rollback_provider", 10, Duration::from_secs(30))
                .await?;
        assert_eq!(claimed.len(), 1);
        let fence = claimed[0].fence;
        mark_in_flight(&mut conn, &fence).await?;
        let mut result = AttemptResult::new(OutcomeClass::Accepted);
        result.http_status = Some(200);
        result.provider_ref = Some("cb-rollback".to_string());
        result.receipt_payload = Some(json!({"fixture_ref": "rollback"}));
        assert_eq!(
            record_attempt_result(&mut conn, &fence, result)
                .await
                .err()
                .expect("receipt conflict must fail the attempt record")
                .code(),
            "integration.receipt_conflict"
        );
        let still_in_flight = get_intent(&mut conn, rollback_intent.side_effect_id).await?;
        assert_eq!(still_in_flight.status, SideEffectStatus::InFlight);
        assert!(still_in_flight.lease_id.is_some());
        assert_eq!(still_in_flight.dispatch_attempts, 1);
        let attempt_state: (String, Option<chrono::DateTime<Utc>>) = sqlx::query_as(
            "SELECT outcome, finished_at FROM integration.attempts WHERE attempt_id = $1",
        )
        .bind(fence.attempt_id)
        .fetch_one(&mut *conn)
        .await?;
        assert_eq!(attempt_state.0, "dispatching");
        assert!(attempt_state.1.is_none());
        let rollback_receipts: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM integration.receipts \
             WHERE side_effect_id = $1 OR attempt_id = $2",
        )
        .bind(rollback_intent.side_effect_id)
        .bind(fence.attempt_id)
        .fetch_one(&mut *conn)
        .await?;
        assert_eq!(rollback_receipts, 0);
        let task_state: (String, Option<Uuid>, i64) = sqlx::query_as(
            "SELECT status, lease_id, fencing_token FROM ops.tasks WHERE id = $1",
        )
        .bind(fence.task_id)
        .fetch_one(&mut *conn)
        .await?;
        assert_eq!(
            task_state,
            (
                "claimed".to_string(),
                Some(fence.lease_id),
                fence.fencing_token
            )
        );
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn recovery_queue_lists_and_tick_scopes_provider_work() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let adapter_a = FakeAdapter::new("provider_a");
        let adapter_b = FakeAdapter::new("provider_b");
        let unknown_a = created_intent(
            &db.pool,
            &adapter_a,
            draft(
                "provider_a",
                "recover-a-unknown",
                json!({"fixture_ref": "a1"}),
            ),
        )
        .await;
        let review_a = created_intent(
            &db.pool,
            &adapter_a,
            draft(
                "provider_a",
                "recover-a-review",
                json!({"fixture_ref": "a2"}),
            ),
        )
        .await;
        let review_b = created_intent(
            &db.pool,
            &adapter_b,
            draft(
                "provider_b",
                "recover-b-review",
                json!({"fixture_ref": "b1"}),
            ),
        )
        .await;
        let pending_a = created_intent(
            &db.pool,
            &adapter_a,
            draft(
                "provider_a",
                "recover-a-pending",
                json!({"fixture_ref": "a3"}),
            ),
        )
        .await;
        force_status(
            &db.pool,
            unknown_a.side_effect_id,
            SideEffectStatus::Unknown,
        )
        .await?;
        force_status(
            &db.pool,
            review_a.side_effect_id,
            SideEffectStatus::NeedsReview,
        )
        .await?;
        force_status(
            &db.pool,
            review_b.side_effect_id,
            SideEffectStatus::NeedsReview,
        )
        .await?;

        let mut conn = db.pool.acquire().await?;
        let queue = list_recovery_queue(&mut conn, 10).await?;
        let queue_ids: HashSet<Uuid> = queue.iter().map(|intent| intent.side_effect_id).collect();
        assert_eq!(
            queue_ids,
            HashSet::from([
                unknown_a.side_effect_id,
                review_a.side_effect_id,
                review_b.side_effect_id,
            ])
        );
        assert!(
            queue.iter().all(|intent| matches!(
                intent.status,
                SideEffectStatus::Unknown | SideEffectStatus::NeedsReview
            )),
            "recovery queue must only include unknown/needs_review"
        );
        let unknown = list_unknown_intents(&mut conn, 10).await?;
        assert_eq!(unknown.len(), 1);
        assert_eq!(unknown[0].side_effect_id, unknown_a.side_effect_id);
        let needs_review = list_intents_by_status(&mut conn, &["needs_review"], 10).await?;
        let review_ids: HashSet<Uuid> = needs_review
            .iter()
            .map(|intent| intent.side_effect_id)
            .collect();
        assert_eq!(
            review_ids,
            HashSet::from([review_a.side_effect_id, review_b.side_effect_id])
        );
        let provider_a = list_intents_by_status_for_provider(
            &mut conn,
            "provider_a",
            &["unknown", "needs_review"],
            10,
        )
        .await?;
        let provider_a_ids: HashSet<Uuid> = provider_a
            .iter()
            .map(|intent| intent.side_effect_id)
            .collect();
        assert_eq!(
            provider_a_ids,
            HashSet::from([unknown_a.side_effect_id, review_a.side_effect_id])
        );
        let limited = list_intents_by_status_for_provider(
            &mut conn,
            "provider_a",
            &["unknown", "needs_review"],
            1,
        )
        .await?;
        assert_eq!(limited.len(), 1);
        assert_eq!(
            list_intents_by_status_for_provider(&mut conn, "  ", &["unknown"], 10)
                .await
                .err()
                .expect("blank provider rejected")
                .code(),
            "integration.invalid_provider"
        );
        assert_eq!(
            list_recovery_queue(&mut conn, 0)
                .await
                .err()
                .expect("zero limit rejected")
                .code(),
            "integration.invalid_batch_size"
        );
        assert_eq!(
            list_recovery_queue(&mut conn, 1_001)
                .await
                .err()
                .expect("oversized limit rejected")
                .code(),
            "integration.invalid_batch_size"
        );
        drop(conn);

        // A provider-A tick classifies only provider-A unknown work and claims
        // only provider-A pending work; provider-B needs_review is untouched.
        adapter_a.accept("prov-a-pending");
        let report = tick(&db.pool, &adapter_a, LedgerConfig::default(), &context()).await?;
        assert_eq!(
            report.needs_review, 1,
            "provider_a unknown conservatively classified"
        );
        assert_eq!(report.claimed, 1, "only provider_a pending claimed");
        assert_eq!(report.accepted, 1);
        let classified_a =
            get_intent(&mut *db.pool.acquire().await?, unknown_a.side_effect_id).await?;
        assert_eq!(classified_a.status, SideEffectStatus::NeedsReview);
        let still_pending_b =
            get_intent(&mut *db.pool.acquire().await?, review_b.side_effect_id).await?;
        assert_eq!(still_pending_b.status, SideEffectStatus::NeedsReview);
        let accepted_pending =
            get_intent(&mut *db.pool.acquire().await?, pending_a.side_effect_id).await?;
        assert_eq!(accepted_pending.status, SideEffectStatus::Accepted);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn tick_reclaims_expired_leases_automatically() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let adapter = FakeAdapter::new("tick_reclaim_provider");
        adapter.accept("prov-after-reclaim");
        let intent = created_intent(
            &db.pool,
            &adapter,
            draft("tick_reclaim_provider", "tick-reclaim", json!({"fixture_ref": "t"})),
        )
        .await;
        let mut conn = db.pool.acquire().await?;
        let claimed = claim_due_for_provider(
            &mut conn,
            "tick_reclaim_provider",
            10,
            Duration::from_secs(30),
        )
        .await?;
        assert_eq!(claimed.len(), 1);
        drop(conn);
        expire_lease(&db.pool, intent.side_effect_id).await?;

        let report = tick(&db.pool, &adapter, LedgerConfig::default(), &context()).await?;
        assert_eq!(report.reclaimed, 1);
        assert_eq!(report.claimed, 1);
        assert_eq!(report.accepted, 1);
        let stored = get_intent(&mut *db.pool.acquire().await?, intent.side_effect_id).await?;
        assert_eq!(stored.status, SideEffectStatus::Accepted);
        assert_eq!(stored.attempts, 2);
        assert_eq!(stored.dispatch_attempts, 1);
        let outcomes: Vec<String> = sqlx::query_scalar(
            "SELECT outcome FROM integration.attempts WHERE side_effect_id = $1 ORDER BY attempt_no",
        )
        .bind(intent.side_effect_id)
        .fetch_all(&db.pool)
        .await?;
        assert_eq!(
            outcomes,
            vec!["expired_before_dispatch".to_string(), "accepted".to_string()]
        );
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn ledger_metrics_snapshot_tracks_statuses_recovery_stale_leases_and_receipts() -> TestResult
{
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let adapter = FakeAdapter::new("metrics_provider");
        adapter.processed("metrics-receipt-1");
        let processed = created_intent(
            &db.pool,
            &adapter,
            draft(
                "metrics_provider",
                "metrics-processed",
                json!({"fixture_ref": "m1"}),
            ),
        )
        .await;
        let report = tick(&db.pool, &adapter, LedgerConfig::default(), &context()).await?;
        assert_eq!(report.processed, 1);

        adapter.error(AdapterError::Ambiguous {
            reason: "metrics ambiguous".to_string(),
            http_status: None,
        });
        let review = created_intent(
            &db.pool,
            &adapter,
            draft(
                "metrics_provider",
                "metrics-review",
                json!({"fixture_ref": "m2"}),
            ),
        )
        .await;
        let report = tick(&db.pool, &adapter, LedgerConfig::default(), &context()).await?;
        assert_eq!(report.needs_review, 1);

        adapter.error(AdapterError::Permanent {
            reason: "metrics permanent".to_string(),
            http_status: Some(400),
        });
        adapter.processed("unused-metrics-receipt");
        let failed = created_intent(
            &db.pool,
            &adapter,
            draft(
                "metrics_provider",
                "metrics-failed",
                json!({"fixture_ref": "m2f"}),
            ),
        )
        .await;
        let report = tick(&db.pool, &adapter, LedgerConfig::default(), &context()).await?;
        assert_eq!(report.failed, 1);

        let stale = created_intent(
            &db.pool,
            &adapter,
            draft(
                "metrics_provider",
                "metrics-stale",
                json!({"fixture_ref": "m3"}),
            ),
        )
        .await;
        let mut conn = db.pool.acquire().await?;
        let claimed =
            claim_due_for_provider(&mut conn, "metrics_provider", 10, Duration::from_secs(30))
                .await?;
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].intent.side_effect_id, stale.side_effect_id);
        drop(conn);
        expire_lease(&db.pool, stale.side_effect_id).await?;

        let pending = created_intent(
            &db.pool,
            &adapter,
            draft(
                "metrics_provider",
                "metrics-pending",
                json!({"fixture_ref": "m4"}),
            ),
        )
        .await;
        let unknown = created_intent(
            &db.pool,
            &adapter,
            draft(
                "metrics_provider",
                "metrics-unknown",
                json!({"fixture_ref": "m5"}),
            ),
        )
        .await;
        force_status(&db.pool, unknown.side_effect_id, SideEffectStatus::Unknown).await?;
        let mut conn = db.pool.acquire().await?;
        assert_eq!(
            get_intent(&mut conn, processed.side_effect_id)
                .await?
                .status,
            SideEffectStatus::Processed
        );
        assert_eq!(
            get_intent(&mut conn, review.side_effect_id).await?.status,
            SideEffectStatus::NeedsReview
        );
        assert_eq!(
            get_intent(&mut conn, pending.side_effect_id).await?.status,
            SideEffectStatus::Pending
        );
        assert_eq!(
            get_intent(&mut conn, failed.side_effect_id).await?.status,
            SideEffectStatus::Failed
        );
        drop(conn);
        sqlx::query(
            "UPDATE integration.side_effects SET due_at = now() - interval '120 seconds' \
             WHERE side_effect_id = $1",
        )
        .bind(pending.side_effect_id)
        .execute(&db.pool)
        .await?;

        let metrics = integration_ledger_metrics(&db.pool).await?;
        assert_eq!(
            metrics.side_effects_by_status,
            vec![
                ("claimed".to_string(), 1),
                ("failed".to_string(), 1),
                ("needs_review".to_string(), 1),
                ("pending".to_string(), 1),
                ("processed".to_string(), 1),
                ("unknown".to_string(), 1),
            ]
        );
        assert_eq!(
            metrics.side_effects_by_kind_provider_status,
            vec![
                (
                    "channel_send".to_string(),
                    "metrics_provider".to_string(),
                    "claimed".to_string(),
                    1
                ),
                (
                    "channel_send".to_string(),
                    "metrics_provider".to_string(),
                    "failed".to_string(),
                    1
                ),
                (
                    "channel_send".to_string(),
                    "metrics_provider".to_string(),
                    "needs_review".to_string(),
                    1
                ),
                (
                    "channel_send".to_string(),
                    "metrics_provider".to_string(),
                    "pending".to_string(),
                    1
                ),
                (
                    "channel_send".to_string(),
                    "metrics_provider".to_string(),
                    "processed".to_string(),
                    1
                ),
                (
                    "channel_send".to_string(),
                    "metrics_provider".to_string(),
                    "unknown".to_string(),
                    1
                ),
            ]
        );
        assert!(metrics.attempts_by_provider_outcome.contains(&(
            "metrics_provider".to_string(),
            "processed".to_string(),
            1
        )));
        assert!(metrics.attempts_by_provider_outcome.contains(&(
            "metrics_provider".to_string(),
            "failed_permanent".to_string(),
            1
        )));
        assert!(metrics.attempts_by_provider_outcome.contains(&(
            "metrics_provider".to_string(),
            "ambiguous".to_string(),
            1
        )));
        assert_eq!(
            metrics.unknown_total_by_provider,
            vec![("metrics_provider".to_string(), 1)]
        );
        assert!(metrics.retries_by_provider.is_empty());
        assert_eq!(metrics.needs_review, 1);
        assert_eq!(metrics.dlq_depth, 1);
        assert_eq!(metrics.dispositions_pending, 3);
        assert!(metrics.disposition_lag_seconds >= 0.0);
        assert!(
            metrics.due_lag_seconds >= 119.0,
            "overdue pending lag expected, got {}",
            metrics.due_lag_seconds
        );
        assert_eq!(metrics.lease_reclaims, 0);
        let error_rate = metrics
            .provider_error_rates
            .iter()
            .find(|(provider, _)| provider == "metrics_provider")
            .map(|(_, rate)| *rate)
            .expect("provider error rate present");
        assert!(
            (error_rate - 0.5).abs() < 1e-6,
            "failed_permanent + ambiguous out of 4 attempts expected, got {error_rate}"
        );
        assert!((metrics.unknown_outcome_rate - 0.25).abs() < 1e-6);
        let histogram = metrics
            .dispatch_attempts
            .iter()
            .find(|histogram| histogram.provider_key == "metrics_provider")
            .expect("dispatch histogram present");
        assert_eq!(histogram.count, 3);
        assert_eq!(histogram.buckets.len(), DISPATCH_ATTEMPT_BUCKETS.len());
        assert_eq!(
            histogram.buckets.last().copied(),
            Some(histogram.count),
            "all finished attempts must fit the largest bucket"
        );
        assert_eq!(metrics.recovery_queue, 2);
        assert_eq!(metrics.stale_leases, 1);
        assert_eq!(metrics.receipts, 1);
        assert_eq!(metrics.open_attempts, 1);
        let by_status: HashMap<String, i64> = metrics.side_effects_by_status.into_iter().collect();
        assert_eq!(by_status.get("pending").copied(), Some(1));
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn retention_cleanup_is_bounded_and_preserves_referenced_rows_and_audit() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let admin = seed_admin_user(&db.pool).await?;
        let admin_actor = format!("user:{admin}");
        let adapter = FakeAdapter::new("cleanup_provider");

        // Old terminal processed side effect (A) with a linked receipt.
        adapter.processed("cleanup-r1");
        let processed_old = created_intent(
            &db.pool,
            &adapter,
            draft(
                "cleanup_provider",
                "cleanup-processed-old",
                json!({"fixture_ref": "p"}),
            ),
        )
        .await;
        let report = tick(&db.pool, &adapter, LedgerConfig::default(), &context()).await?;
        assert_eq!(report.processed, 1);
        let linked_receipt_id: Uuid = sqlx::query_scalar(
            "SELECT receipt_id FROM integration.receipts WHERE side_effect_id = $1",
        )
        .bind(processed_old.side_effect_id)
        .fetch_one(&db.pool)
        .await?;

        // Old cancelled side effect (B).
        let cancelled_old = created_intent(
            &db.pool,
            &adapter,
            draft(
                "cleanup_provider",
                "cleanup-cancelled-old",
                json!({"fixture_ref": "c"}),
            ),
        )
        .await;
        force_status(
            &db.pool,
            cancelled_old.side_effect_id,
            SideEffectStatus::Cancelled,
        )
        .await?;

        // Replay chain: C resolved -> D processed, where D.replay_of = C and
        // C's disposition replays into D. Both are old but must be preserved.
        let original = created_intent(
            &db.pool,
            &adapter,
            draft(
                "cleanup_provider",
                "cleanup-replay-original",
                json!({"fixture_ref": "o"}),
            ),
        )
        .await;
        force_status(
            &db.pool,
            original.side_effect_id,
            SideEffectStatus::NeedsReview,
        )
        .await?;
        let outcome = resolve_disposition(
            &db.pool,
            NewDisposition::new(
                original.side_effect_id,
                DispositionAction::ResendNewIntent,
                &admin_actor,
                "retention replay test",
            ),
        )
        .await?;
        let replay_id = outcome
            .replay_side_effect_id
            .ok_or("resend must create replay side effect")?;
        force_status(&db.pool, replay_id, SideEffectStatus::NeedsReview).await?;
        resolve_disposition(
            &db.pool,
            NewDisposition::new(
                replay_id,
                DispositionAction::MarkDelivered,
                &admin_actor,
                "retention replay delivered",
            ),
        )
        .await?;

        // Old resolved side effect (G) owning a disposition must keep its
        // disposition evidence; cleanup must not cascade it away.
        let resolved_old = created_intent(
            &db.pool,
            &adapter,
            draft(
                "cleanup_provider",
                "cleanup-disposition-old",
                json!({"fixture_ref": "g"}),
            ),
        )
        .await;
        force_status(
            &db.pool,
            resolved_old.side_effect_id,
            SideEffectStatus::NeedsReview,
        )
        .await?;
        resolve_disposition(
            &db.pool,
            NewDisposition::new(
                resolved_old.side_effect_id,
                DispositionAction::AcceptRisk,
                &admin_actor,
                "retention disposition evidence",
            ),
        )
        .await?;

        // Old non-terminal pending (E) and recent processed (F) survive.
        let pending_old = created_intent(
            &db.pool,
            &adapter,
            draft(
                "cleanup_provider",
                "cleanup-pending-old",
                json!({"fixture_ref": "e"}),
            ),
        )
        .await;
        // Process recent work with a separate provider so pending_old stays put.
        let recent_adapter = FakeAdapter::new("cleanup_recent_provider");
        recent_adapter.processed("cleanup-r2");
        let processed_recent = match create_with(
            &db.pool,
            &recent_adapter,
            draft(
                "cleanup_recent_provider",
                "cleanup-processed-recent",
                json!({"fixture_ref": "f"}),
            ),
        )
        .await?
        {
            CreateOutcome::Created(intent) | CreateOutcome::Existing(intent) => intent,
        };
        let report = tick(
            &db.pool,
            &recent_adapter,
            LedgerConfig::default(),
            &context(),
        )
        .await?;
        assert_eq!(report.processed, 1);

        // Old orphan receipts are eligible; linked recent receipt is preserved
        // after its side effect is deleted.
        let mut conn = db.pool.acquire().await?;
        record_receipt(
            &mut conn,
            new_receipt(
                "cleanup_provider",
                Some("cleanup-orphan-1"),
                None,
                None,
                ReceiptStatus::Processed,
                false,
                Utc::now(),
                json!({"fixture_ref": "orphan-1"}),
            ),
        )
        .await?;
        record_receipt(
            &mut conn,
            new_receipt(
                "cleanup_provider",
                Some("cleanup-orphan-2"),
                None,
                None,
                ReceiptStatus::Processed,
                false,
                Utc::now(),
                json!({"fixture_ref": "orphan-2"}),
            ),
        )
        .await?;
        drop(conn);

        let old_cutoff =
            "UPDATE integration.side_effects SET updated_at = now() - interval '60 days' \
                          WHERE side_effect_id = $1";
        for id in [
            processed_old.side_effect_id,
            cancelled_old.side_effect_id,
            original.side_effect_id,
            replay_id,
            resolved_old.side_effect_id,
            pending_old.side_effect_id,
        ] {
            sqlx::query(old_cutoff).bind(id).execute(&db.pool).await?;
        }
        sqlx::query(
            "UPDATE integration.receipts SET received_at = now() - interval '60 days' \
             WHERE provider_key = 'cleanup_provider' \
               AND provider_receipt_id IN ('cleanup-orphan-1', 'cleanup-orphan-2')",
        )
        .execute(&db.pool)
        .await?;

        let audit_before: i64 = sqlx::query_scalar("SELECT count(*) FROM app.audit_log")
            .fetch_one(&db.pool)
            .await?;
        assert!(audit_before >= 2);

        assert_eq!(
            cleanup_retention(&db.pool, Duration::from_secs(0), 10)
                .await
                .err()
                .expect("zero retention rejected")
                .code(),
            "integration.invalid_retention"
        );
        assert_eq!(
            cleanup_retention(&db.pool, Duration::from_secs(60), 0)
                .await
                .err()
                .expect("zero limit rejected")
                .code(),
            "integration.invalid_batch_size"
        );

        let first = cleanup_retention(&db.pool, Duration::from_secs(30 * 24 * 60 * 60), 1).await?;
        assert_eq!(first.side_effects_deleted, 1);
        assert_eq!(first.receipts_deleted, 1);
        let second =
            cleanup_retention(&db.pool, Duration::from_secs(30 * 24 * 60 * 60), 10).await?;
        assert_eq!(second.side_effects_deleted, 1);
        assert_eq!(second.receipts_deleted, 1);
        let third = cleanup_retention(&db.pool, Duration::from_secs(30 * 24 * 60 * 60), 10).await?;
        assert_eq!(third, CleanupReport::default());

        let remaining: Vec<Uuid> = sqlx::query_scalar(
            "SELECT side_effect_id FROM integration.side_effects ORDER BY side_effect_id",
        )
        .fetch_all(&db.pool)
        .await?;
        let remaining: HashSet<Uuid> = remaining.into_iter().collect();
        for id in [processed_old.side_effect_id, cancelled_old.side_effect_id] {
            assert!(!remaining.contains(&id), "old terminal row must be deleted");
        }
        for id in [
            original.side_effect_id,
            replay_id,
            resolved_old.side_effect_id,
            pending_old.side_effect_id,
            processed_recent.side_effect_id,
        ] {
            assert!(
                remaining.contains(&id),
                "referenced/non-terminal/recent row must survive cleanup"
            );
        }
        let retained_dispositions: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM integration.dispositions WHERE side_effect_id = $1",
        )
        .bind(resolved_old.side_effect_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            retained_dispositions, 1,
            "disposition evidence must survive retention cleanup"
        );
        let linked_exists: Option<Option<Uuid>> = sqlx::query_scalar(
            "SELECT side_effect_id FROM integration.receipts WHERE receipt_id = $1",
        )
        .bind(linked_receipt_id)
        .fetch_optional(&db.pool)
        .await?;
        assert_eq!(
            linked_exists,
            Some(None),
            "linked receipt is orphaned by SET NULL rather than deleted (recent received_at)"
        );
        let orphan_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM integration.receipts \
             WHERE provider_receipt_id IN ('cleanup-orphan-1', 'cleanup-orphan-2')",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(orphan_count, 0);
        let audit_after: i64 = sqlx::query_scalar("SELECT count(*) FROM app.audit_log")
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(
            audit_after, audit_before,
            "cleanup must never touch audit rows"
        );
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn disposition_matrix_is_enforced_by_runtime_and_db_checks() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let admin = seed_admin_user(&db.pool).await?;
        let actor = format!("user:{admin}");
        let adapter = FakeAdapter::new("matrix_provider");
        let actions = [
            DispositionAction::AcceptRisk,
            DispositionAction::ResendNewIntent,
            DispositionAction::Discard,
            DispositionAction::MarkDelivered,
        ];
        for action in actions {
            for status in SideEffectStatus::ALL {
                let intent = created_intent(
                    &db.pool,
                    &adapter,
                    draft(
                        "matrix_provider",
                        &format!("matrix-{}-{}", action.as_str(), status.as_str()),
                        json!({"fixture_ref": "matrix"}),
                    ),
                )
                .await;
                force_status(&db.pool, intent.side_effect_id, status).await?;
                let outcome = resolve_disposition(
                    &db.pool,
                    NewDisposition::new(
                        intent.side_effect_id,
                        action,
                        &actor,
                        "matrix disposition decision",
                    ),
                )
                .await;
                let transition_ok = status.can_transition_to(action.target_status());
                let eligible = action.allows_original_status(status);
                if eligible {
                    let outcome = outcome.unwrap_or_else(|error| {
                        panic!("{action:?} from {status:?} should succeed: {error}")
                    });
                    assert_eq!(outcome.original_status, status);
                    assert_eq!(outcome.new_status, action.target_status());
                    if matches!(action, DispositionAction::ResendNewIntent) {
                        assert!(outcome.replay_side_effect_id.is_some());
                    } else {
                        assert!(outcome.replay_side_effect_id.is_none());
                    }
                } else if !transition_ok {
                    assert_eq!(
                        outcome.err().expect("invalid transition must fail").code(),
                        "integration.invalid_transition",
                        "{action:?} from {status:?}"
                    );
                } else {
                    assert_eq!(
                        outcome
                            .err()
                            .expect("eligibility rejection must fail")
                            .code(),
                        "integration.invalid_disposition",
                        "{action:?} from {status:?}"
                    );
                }
            }
        }
        let disposition_count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM integration.dispositions")
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(disposition_count, 10);
        let replays: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM integration.side_effects \
             WHERE replay_of IS NOT NULL AND replay_depth = 1",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(replays, 3);

        // Direct SQL constraints mirror the Rust eligibility/target mapping.
        let mut conn = db.pool.acquire().await?;
        let (audit_seq, _) = append_audit(
            &mut conn,
            &NewAudit {
                event_type: "integration.matrix_audit".to_string(),
                actor_type: "system".to_string(),
                actor_id: None,
                subject_type: None,
                subject_id: None,
                payload: json!({}),
            },
        )
        .await?;
        drop(conn);
        let base_statuses = [
            SideEffectStatus::Unknown,
            SideEffectStatus::NeedsReview,
            SideEffectStatus::Failed,
        ];
        for action in actions {
            for status in SideEffectStatus::ALL {
                let intent = created_intent(
                    &db.pool,
                    &adapter,
                    draft(
                        "matrix_provider",
                        &format!("dbcheck-{}-{}", action.as_str(), status.as_str()),
                        json!({"fixture_ref": "dbcheck"}),
                    ),
                )
                .await;
                let replay_id = if matches!(action, DispositionAction::ResendNewIntent) {
                    Some(intent.side_effect_id)
                } else {
                    None
                };
                let result = sqlx::query(
                    "INSERT INTO integration.dispositions \
                     (side_effect_id, disposition, reason, actor, original_status, new_status, \
                      scope, replay_side_effect_id, audit_seq) \
                     VALUES ($1, $2, 'constraint test', 'user:test', $3, $4, 'intent', $5, $6)",
                )
                .bind(intent.side_effect_id)
                .bind(action.as_str())
                .bind(status.as_str())
                .bind(action.target_status().as_str())
                .bind(replay_id)
                .bind(audit_seq)
                .execute(&db.pool)
                .await;
                let internally_allowed =
                    base_statuses.contains(&status) && action.allows_original_status(status);
                if internally_allowed {
                    assert!(
                        result.is_ok(),
                        "{action:?} from {status:?} should satisfy DB CHECK: {result:?}"
                    );
                } else {
                    let error = result.expect_err("DB CHECK must reject ineligible row");
                    let expected_constraint = if base_statuses.contains(&status)
                        && !action.allows_original_status(status)
                    {
                        Some("dispositions_action_original_status")
                    } else {
                        None
                    };
                    assert_sqlstate(&error, "23514", expected_constraint);
                }
            }
            // Wrong target status for an otherwise eligible action/status fails
            // the action->new_status CHECK.
            for status in base_statuses {
                if !action.allows_original_status(status) {
                    continue;
                }
                let intent = created_intent(
                    &db.pool,
                    &adapter,
                    draft(
                        "matrix_provider",
                        &format!("target-{}-{}", action.as_str(), status.as_str()),
                        json!({"fixture_ref": "target"}),
                    ),
                )
                .await;
                let wrong_target = match action.target_status() {
                    SideEffectStatus::Resolved => SideEffectStatus::Cancelled,
                    SideEffectStatus::Cancelled => SideEffectStatus::Processed,
                    SideEffectStatus::Processed => SideEffectStatus::Resolved,
                    other => other,
                };
                let result = sqlx::query(
                    "INSERT INTO integration.dispositions \
                     (side_effect_id, disposition, reason, actor, original_status, new_status, \
                      scope, replay_side_effect_id, audit_seq) \
                     VALUES ($1, $2, 'constraint test', 'user:test', $3, $4, 'intent', $5, $6)",
                )
                .bind(intent.side_effect_id)
                .bind(action.as_str())
                .bind(status.as_str())
                .bind(wrong_target.as_str())
                .bind(if matches!(action, DispositionAction::ResendNewIntent) {
                    Some(intent.side_effect_id)
                } else {
                    None
                })
                .bind(audit_seq)
                .execute(&db.pool)
                .await;
                assert_sqlstate(
                    &result.expect_err("wrong target must violate DB CHECK"),
                    "23514",
                    Some("dispositions_action_target_status"),
                );
            }
        }
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn sql_transition_guard_mirrors_the_central_matrix() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let adapter = FakeAdapter::new("sql_matrix_provider");
        let insert_sql = "INSERT INTO integration.side_effects \
             (kind, provider_key, dedupe_key, idempotency_key, payload_sha256, status, \
              lease_id, lease_until) \
             VALUES ('channel_send', 'sql_matrix_provider', $1, $2, \
                     sha256(convert_to('{}', 'UTF8')), $3, $4, $5) \
             RETURNING side_effect_id";
        let valid_id: Uuid = sqlx::query_scalar(insert_sql)
            .bind("sql-direct-pending")
            .bind("sql-direct-pending-key")
            .bind(SideEffectStatus::Pending.as_str())
            .bind(Option::<Uuid>::None)
            .bind(Option::<chrono::DateTime<Utc>>::None)
            .fetch_one(&db.pool)
            .await?;
        assert!(!valid_id.is_nil());

        for (index, status) in SideEffectStatus::ALL.into_iter().enumerate() {
            if status == SideEffectStatus::Pending {
                continue;
            }
            let needs_lease = matches!(
                status,
                SideEffectStatus::Claimed | SideEffectStatus::InFlight
            );
            let result = sqlx::query(insert_sql)
                .bind(format!("sql-direct-bad-status-{index}"))
                .bind(format!("sql-direct-bad-key-{index}"))
                .bind(status.as_str())
                .bind(needs_lease.then(Uuid::now_v7))
                .bind(needs_lease.then(|| Utc::now() + chrono::Duration::minutes(5)))
                .execute(&db.pool)
                .await;
            assert_sqlstate(
                &result.expect_err("new side effect must start pending"),
                "23514",
                Some("new side effect must start pending"),
            );
        }

        for from in SideEffectStatus::ALL {
            for to in SideEffectStatus::ALL {
                let intent = created_intent(
                    &db.pool,
                    &adapter,
                    draft(
                        "sql_matrix_provider",
                        &format!("sql-matrix-{}-{}", from.as_str(), to.as_str()),
                        json!({"fixture_ref": "sql-matrix"}),
                    ),
                )
                .await;
                force_status(&db.pool, intent.side_effect_id, from).await?;
                let needs_lease =
                    matches!(to, SideEffectStatus::Claimed | SideEffectStatus::InFlight);
                let result = if needs_lease {
                    sqlx::query(
                        "UPDATE integration.side_effects \
                         SET status = $2, \
                             lease_id = COALESCE(lease_id, uuidv7()), \
                             lease_until = COALESCE(lease_until, now() + interval '5 minutes'), \
                             updated_at = now() \
                         WHERE side_effect_id = $1",
                    )
                    .bind(intent.side_effect_id)
                    .bind(to.as_str())
                    .execute(&db.pool)
                    .await
                } else {
                    sqlx::query(
                        "UPDATE integration.side_effects \
                         SET status = $2, lease_id = NULL, lease_until = NULL, updated_at = now() \
                         WHERE side_effect_id = $1",
                    )
                    .bind(intent.side_effect_id)
                    .bind(to.as_str())
                    .execute(&db.pool)
                    .await
                };
                let allowed = from == to || from.can_transition_to(to);
                if allowed {
                    assert!(
                        result.is_ok(),
                        "SQL transition {from:?} -> {to:?} should be allowed: {result:?}"
                    );
                } else {
                    assert_sqlstate(
                        &result.expect_err("invalid SQL transition must be rejected"),
                        "23514",
                        Some("invalid side-effect transition"),
                    );
                }
            }
        }

        // Trigger stamps accepted_at/processed_at on legal transitions.
        let stamped = created_intent(
            &db.pool,
            &adapter,
            draft(
                "sql_matrix_provider",
                "sql-matrix-timestamps",
                json!({"fixture_ref": "timestamps"}),
            ),
        )
        .await;
        force_status(&db.pool, stamped.side_effect_id, SideEffectStatus::Accepted).await?;
        let accepted = get_intent(&mut *db.pool.acquire().await?, stamped.side_effect_id).await?;
        assert!(accepted.accepted_at.is_some());
        assert!(accepted.processed_at.is_none());
        apply_status_update(
            &db.pool,
            stamped.side_effect_id,
            SideEffectStatus::Processed,
        )
        .await?;
        let processed = get_intent(&mut *db.pool.acquire().await?, stamped.side_effect_id).await?;
        assert!(processed.accepted_at.is_some());
        assert!(processed.processed_at.is_some());
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn disposition_actor_authorization_matrix_is_enforced() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let admin = seed_admin_user(&db.pool).await?;
        let owner = seed_user(&db.pool, Some("owner"), "active").await?;
        let growth = seed_user(&db.pool, Some("growth"), "active").await?;
        let member = seed_user(&db.pool, Some("member"), "active").await?;
        let analyst = seed_user(&db.pool, Some("analyst"), "active").await?;
        let disabled_admin = seed_user(&db.pool, Some("admin"), "disabled").await?;
        let no_role = seed_user(&db.pool, None, "active").await?;
        let api_key_active = seed_api_key(&db.pool, admin, &["admin"], "active", None).await?;
        let api_key_no_admin = seed_api_key(&db.pool, admin, &["read"], "active", None).await?;
        let api_key_revoked = seed_api_key(&db.pool, admin, &["admin"], "revoked", None).await?;
        let api_key_expired = seed_api_key(
            &db.pool,
            admin,
            &["admin"],
            "active",
            Some(Utc::now() - chrono::Duration::hours(1)),
        )
        .await?;
        let api_key_member_creator =
            seed_api_key(&db.pool, member, &["admin"], "active", None).await?;
        let api_key_disabled_creator =
            seed_api_key(&db.pool, disabled_admin, &["admin"], "active", None).await?;

        let denied = vec![
            format!("user:{member}"),
            format!("user:{analyst}"),
            format!("user:{disabled_admin}"),
            format!("user:{no_role}"),
            format!("api_key:{api_key_no_admin}"),
            format!("api_key:{api_key_revoked}"),
            format!("api_key:{api_key_expired}"),
            format!("api_key:{api_key_member_creator}"),
            format!("api_key:{api_key_disabled_creator}"),
            "user:not-a-uuid".to_string(),
            "api_key:not-a-uuid".to_string(),
            format!("operator:{admin}"),
        ];
        let adapter = FakeAdapter::new("auth_provider");
        let review = needs_review_intent(&db.pool, &adapter, "auth-denied").await?;
        for actor in denied {
            let error = resolve_disposition(
                &db.pool,
                NewDisposition::new(
                    review.side_effect_id,
                    DispositionAction::Discard,
                    &actor,
                    "denied actor attempt",
                ),
            )
            .await
            .err()
            .unwrap_or_else(|| panic!("actor {actor} must be unauthorized"));
            assert_eq!(
                error.code(),
                "integration.unauthorized_actor",
                "actor {actor}"
            );
        }
        let unchanged = get_intent(&mut *db.pool.acquire().await?, review.side_effect_id).await?;
        assert_eq!(unchanged.status, SideEffectStatus::NeedsReview);
        let disposition_count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM integration.dispositions")
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(disposition_count, 0);

        let allowed = [
            format!("user:{owner}"),
            format!("user:{admin}"),
            format!("user:{growth}"),
            format!("api_key:{api_key_active}"),
        ];
        for (index, actor) in allowed.iter().enumerate() {
            let intent =
                needs_review_intent(&db.pool, &adapter, &format!("auth-allowed-{index}")).await?;
            let outcome = resolve_disposition(
                &db.pool,
                NewDisposition::new(
                    intent.side_effect_id,
                    DispositionAction::Discard,
                    actor,
                    "authorized actor decision",
                ),
            )
            .await?;
            assert_eq!(outcome.new_status, SideEffectStatus::Cancelled);
            let stored_actor: String = sqlx::query_scalar(
                "SELECT actor FROM integration.dispositions WHERE side_effect_id = $1",
            )
            .bind(intent.side_effect_id)
            .fetch_one(&db.pool)
            .await?;
            assert_eq!(stored_actor, *actor);
        }
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn batch_disposition_is_bounded_audited_and_all_or_nothing() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let admin = seed_admin_user(&db.pool).await?;
        let actor = format!("user:{admin}");
        let adapter = FakeAdapter::new("batch_provider");
        let first = needs_review_intent(&db.pool, &adapter, "batch-a").await?;
        let second = needs_review_intent(&db.pool, &adapter, "batch-b").await?;
        let batch = resolve_disposition_batch(
            &db.pool,
            NewDispositionBatch {
                side_effect_ids: vec![second.side_effect_id, first.side_effect_id],
                disposition: DispositionAction::Discard,
                actor: actor.clone(),
                reason: "batch operator decision".to_string(),
                batch_ref: "batch-2027-01".to_string(),
            },
        )
        .await?;
        assert_eq!(batch.batch_ref, "batch-2027-01");
        assert_eq!(batch.outcomes.len(), 2);
        for outcome in &batch.outcomes {
            assert_eq!(outcome.original_status, SideEffectStatus::NeedsReview);
            assert_eq!(outcome.new_status, SideEffectStatus::Cancelled);
        }
        let rows: Vec<(String, String, String, Option<String>, String)> = sqlx::query_as(
            "SELECT scope, actor, disposition, batch_ref, new_status \
             FROM integration.dispositions WHERE side_effect_id = ANY($1) \
             ORDER BY side_effect_id",
        )
        .bind(vec![first.side_effect_id, second.side_effect_id])
        .fetch_all(&db.pool)
        .await?;
        assert_eq!(rows.len(), 2);
        for row in rows {
            assert_eq!(
                row,
                (
                    "batch".to_string(),
                    actor.clone(),
                    "discard".to_string(),
                    Some("batch-2027-01".to_string()),
                    "cancelled".to_string(),
                )
            );
        }
        let audit_rows: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM app.audit_log WHERE event_type = 'integration.disposition'",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(audit_rows, 2);
        for outcome in &batch.outcomes {
            let payload: serde_json::Value =
                sqlx::query_scalar("SELECT payload FROM app.audit_log WHERE seq = $1")
                    .bind(outcome.audit_seq)
                    .fetch_one(&db.pool)
                    .await?;
            assert_eq!(payload["scope"], "batch");
            assert_eq!(payload["batch_ref"], "batch-2027-01");
        }

        // Validation bounds.
        for (ids, batch_ref, reason, expected) in [
            (vec![], "batch-x", "reason", "integration.invalid_batch"),
            (
                vec![
                    first.side_effect_id,
                    second.side_effect_id,
                    first.side_effect_id,
                ],
                "batch-x",
                "reason",
                "integration.invalid_batch",
            ),
            (
                (0..1_001).map(|_| Uuid::now_v7()).collect::<Vec<_>>(),
                "batch-x",
                "reason",
                "integration.invalid_batch",
            ),
            (
                vec![first.side_effect_id],
                "   ",
                "reason",
                "integration.invalid_scope",
            ),
            (
                vec![first.side_effect_id],
                "batch-x",
                "   ",
                "integration.invalid_reason",
            ),
        ] {
            assert_eq!(
                resolve_disposition_batch(
                    &db.pool,
                    NewDispositionBatch {
                        side_effect_ids: ids,
                        disposition: DispositionAction::Discard,
                        actor: actor.clone(),
                        reason: reason.to_string(),
                        batch_ref: batch_ref.to_string(),
                    },
                )
                .await
                .err()
                .expect("invalid batch must be rejected")
                .code(),
                expected
            );
        }

        // All-or-nothing on missing id: no row changes and no new audit rows.
        let third = needs_review_intent(&db.pool, &adapter, "batch-c").await?;
        let fourth = needs_review_intent(&db.pool, &adapter, "batch-d").await?;
        let audit_before: i64 = sqlx::query_scalar("SELECT count(*) FROM app.audit_log")
            .fetch_one(&db.pool)
            .await?;
        let missing = Uuid::now_v7();
        let err = resolve_disposition_batch(
            &db.pool,
            NewDispositionBatch {
                side_effect_ids: vec![third.side_effect_id, fourth.side_effect_id, missing],
                disposition: DispositionAction::Discard,
                actor: actor.clone(),
                reason: "batch with missing id".to_string(),
                batch_ref: "batch-missing".to_string(),
            },
        )
        .await
        .err()
        .expect("missing id must fail batch");
        assert_eq!(err.code(), "integration.not_found");
        for id in [third.side_effect_id, fourth.side_effect_id] {
            let stored = get_intent(&mut *db.pool.acquire().await?, id).await?;
            assert_eq!(stored.status, SideEffectStatus::NeedsReview);
        }
        let audit_after_missing: i64 = sqlx::query_scalar("SELECT count(*) FROM app.audit_log")
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(audit_after_missing, audit_before);

        // All-or-nothing on an ineligible member: earlier member update and
        // audit insert roll back.
        let pending = created_intent(
            &db.pool,
            &adapter,
            draft(
                "batch_provider",
                "batch-pending",
                json!({"fixture_ref": "p"}),
            ),
        )
        .await;
        let err = resolve_disposition_batch(
            &db.pool,
            NewDispositionBatch {
                side_effect_ids: vec![third.side_effect_id, pending.side_effect_id],
                disposition: DispositionAction::Discard,
                actor: actor.clone(),
                reason: "batch with ineligible member".to_string(),
                batch_ref: "batch-ineligible".to_string(),
            },
        )
        .await
        .err()
        .expect("ineligible batch member must fail batch");
        assert_eq!(err.code(), "integration.invalid_disposition");
        let third_after = get_intent(&mut *db.pool.acquire().await?, third.side_effect_id).await?;
        assert_eq!(third_after.status, SideEffectStatus::NeedsReview);
        let pending_after =
            get_intent(&mut *db.pool.acquire().await?, pending.side_effect_id).await?;
        assert_eq!(pending_after.status, SideEffectStatus::Pending);
        let audit_after_ineligible: i64 = sqlx::query_scalar("SELECT count(*) FROM app.audit_log")
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(audit_after_ineligible, audit_before);
        let disposition_count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM integration.dispositions")
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(
            disposition_count, 2,
            "only the first successful batch persisted"
        );
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn replay_chain_is_bounded_and_preserves_depth_and_correlation() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let admin = seed_admin_user(&db.pool).await?;
        let actor = format!("user:{admin}");
        let adapter = FakeAdapter::new("replay_chain_provider");
        let mut current = needs_review_intent(&db.pool, &adapter, "replay-chain-0").await?;
        assert_eq!(current.replay_depth, 0);
        let correlation = current.correlation_id.clone();
        assert_eq!(correlation.as_deref(), Some("corr-replay-chain-0"));

        for depth in 1..=MAX_REPLAY_DEPTH {
            let previous = current.clone();
            let outcome = resolve_disposition(
                &db.pool,
                NewDisposition::new(
                    current.side_effect_id,
                    DispositionAction::ResendNewIntent,
                    &actor,
                    "bounded replay decision",
                ),
            )
            .await?;
            let replay_id = outcome
                .replay_side_effect_id
                .ok_or("resend must create replay side effect")?;
            let replay = get_intent(&mut *db.pool.acquire().await?, replay_id).await?;
            assert_eq!(replay.status, SideEffectStatus::Pending);
            assert_eq!(replay.replay_depth, depth);
            assert_eq!(replay.replay_of, Some(previous.side_effect_id));
            assert_eq!(replay.correlation_id, correlation);
            assert_ne!(replay.idempotency_key, previous.idempotency_key);
            assert_ne!(replay.dedupe_key, previous.dedupe_key);
            force_status(&db.pool, replay_id, SideEffectStatus::NeedsReview).await?;
            current = get_intent(&mut *db.pool.acquire().await?, replay_id).await?;
            assert_eq!(current.status, SideEffectStatus::NeedsReview);
        }
        assert_eq!(current.replay_depth, MAX_REPLAY_DEPTH);

        let side_effects_before: i64 =
            sqlx::query_scalar("SELECT count(*) FROM integration.side_effects")
                .fetch_one(&db.pool)
                .await?;
        let dispositions_before: i64 =
            sqlx::query_scalar("SELECT count(*) FROM integration.dispositions")
                .fetch_one(&db.pool)
                .await?;
        let audit_before: i64 = sqlx::query_scalar("SELECT count(*) FROM app.audit_log")
            .fetch_one(&db.pool)
            .await?;
        let limit = resolve_disposition(
            &db.pool,
            NewDisposition::new(
                current.side_effect_id,
                DispositionAction::ResendNewIntent,
                &actor,
                "over replay limit",
            ),
        )
        .await
        .err()
        .expect("replay chain limit must reject resend");
        assert_eq!(limit.code(), "integration.replay_limit");
        assert_eq!(
            get_intent(&mut *db.pool.acquire().await?, current.side_effect_id)
                .await?
                .status,
            SideEffectStatus::NeedsReview
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM integration.side_effects")
                .fetch_one(&db.pool)
                .await?,
            side_effects_before
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM integration.dispositions")
                .fetch_one(&db.pool)
                .await?,
            dispositions_before
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM app.audit_log")
                .fetch_one(&db.pool)
                .await?,
            audit_before
        );

        // Non-replay dispositions remain allowed at the replay depth limit.
        let outcome = resolve_disposition(
            &db.pool,
            NewDisposition::new(
                current.side_effect_id,
                DispositionAction::Discard,
                &actor,
                "discard at max replay depth",
            ),
        )
        .await?;
        assert_eq!(outcome.new_status, SideEffectStatus::Cancelled);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[derive(serde::Deserialize)]
struct AlertRule {
    alert: String,
    expr: String,
    #[serde(rename = "for")]
    duration: String,
    severity: String,
    owner: String,
    spec: String,
    runbook: String,
    summary: String,
}

#[derive(serde::Deserialize)]
struct AlertFile {
    version: u32,
    rules: Vec<AlertRule>,
}

fn evaluate_alert_expr(expr: &str, metric_value: f64) -> bool {
    let (lhs, rhs) = expr
        .split_once('>')
        .unwrap_or_else(|| panic!("alert expression must be `>`, got {expr}"));
    assert!(!rhs.contains(">"), "unsupported compound expression {expr}");
    let threshold: f64 = rhs.trim().parse().expect("numeric threshold");
    let lhs = lhs.trim();
    let wrapped = lhs
        .strip_prefix("sum(")
        .or_else(|| lhs.strip_prefix("max("))
        .and_then(|rest| rest.strip_suffix(')'));
    if wrapped.is_none() {
        assert!(
            lhs.starts_with("openengage_"),
            "alert expression must reference an openengage metric: {expr}"
        );
    }
    metric_value > threshold
}

#[test]
fn alert_rules_define_metadata_and_trigger_only_above_thresholds() {
    let parsed: AlertFile =
        serde_yaml::from_str(include_str!("../../../ops/alerts/integration-ledger.yaml"))
            .expect("alert YAML parses");
    assert_eq!(parsed.version, 1);
    let expected_alerts = [
        "IntegrationNeedsReviewBacklog",
        "IntegrationUnknownOutcomeRate",
        "IntegrationProviderErrorRate",
        "IntegrationDispositionsPending",
        "IntegrationDispositionLag",
        "IntegrationDueBacklog",
        "IntegrationDlqDepth",
        "IntegrationStaleLeases",
        "IntegrationLeaseReclaims",
    ];
    let actual: Vec<&str> = parsed
        .rules
        .iter()
        .map(|rule| rule.alert.as_str())
        .collect();
    for alert in expected_alerts {
        assert!(actual.contains(&alert), "missing alert {alert}: {actual:?}");
    }
    assert_eq!(actual.len(), expected_alerts.len());
    for rule in &parsed.rules {
        assert!(!rule.summary.trim().is_empty());
        assert!(!rule.owner.trim().is_empty());
        assert!(rule.spec.starts_with("docs/engineering/specifications/"));
        assert!(rule.runbook.contains('#'));
        assert!(rule.severity == "warning" || rule.severity == "critical");
        assert!(rule.duration.ends_with('m') || rule.duration.ends_with('s'));
        let threshold: f64 = rule
            .expr
            .split_once('>')
            .and_then(|(_, rhs)| rhs.trim().parse().ok())
            .unwrap_or_else(|| panic!("numeric threshold expected in {}", rule.expr));
        assert!(
            !evaluate_alert_expr(&rule.expr, threshold - 0.1),
            "{} must not fire below threshold",
            rule.alert
        );
        assert!(
            !evaluate_alert_expr(&rule.expr, threshold),
            "{} must not fire at threshold",
            rule.alert
        );
        assert!(
            evaluate_alert_expr(&rule.expr, threshold + 0.1),
            "{} must fire above threshold",
            rule.alert
        );
    }
}

#[tokio::test]
async fn reconciliation_requires_supported_verified_capability_and_resolves_unknown() -> TestResult
{
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let adapter = FakeAdapter::new("reconcile_provider");
        adapter.error(AdapterError::Ambiguous {
            reason: "ambiguous for reconcile".to_string(),
            http_status: None,
        });
        let intent = created_intent(
            &db.pool,
            &adapter,
            draft(
                "reconcile_provider",
                "reconcile-unknown",
                json!({"fixture_ref": "rec1"}),
            ),
        )
        .await;
        let report = tick(&db.pool, &adapter, LedgerConfig::default(), &context()).await?;
        assert_eq!(report.needs_review, 1);
        let execute_calls_before = adapter.calls().len();

        // Capability present but receipt verification unproven: no adapter call.
        set_reconcile_capability(
            &db.pool,
            "reconcile_provider",
            "supported_unverified",
            false,
        )
        .await?;
        adapter.reconcile_processed("reconcile-receipt-unverified");
        let outcome = reconcile_intent(
            &db.pool,
            &adapter,
            intent.side_effect_id,
            LedgerConfig::default(),
        )
        .await?;
        assert_eq!(outcome, ReconcileOutcome::Unsupported);
        assert!(adapter.reconcile_calls().is_empty());

        // Unsupported query capability: no adapter call, status unchanged.
        set_reconcile_capability(&db.pool, "reconcile_provider", "unsupported", true).await?;
        let outcome = reconcile_intent(
            &db.pool,
            &adapter,
            intent.side_effect_id,
            LedgerConfig::default(),
        )
        .await?;
        assert_eq!(outcome, ReconcileOutcome::Unsupported);
        assert!(adapter.reconcile_calls().is_empty());

        set_reconcile_capability(&db.pool, "reconcile_provider", "supported_unverified", true)
            .await?;
        adapter.clear_reconcile_responses();

        // Provider lookup returns no record: stays needs_review, no receipt.
        adapter.reconcile_none();
        let outcome = reconcile_intent(
            &db.pool,
            &adapter,
            intent.side_effect_id,
            LedgerConfig::default(),
        )
        .await?;
        assert_eq!(outcome, ReconcileOutcome::NoRecord);
        let mut conn = db.pool.acquire().await?;
        assert_eq!(
            get_intent(&mut conn, intent.side_effect_id).await?.status,
            SideEffectStatus::NeedsReview
        );
        drop(conn);

        // Verified processed lookup resolves unknown/needs_review with a verified receipt.
        adapter.reconcile_processed("reconcile-receipt-verified");
        let outcome = reconcile_intent(
            &db.pool,
            &adapter,
            intent.side_effect_id,
            LedgerConfig::default(),
        )
        .await?;
        let ReconcileOutcome::Reconciled { receipt_id, status } = outcome else {
            panic!("expected reconciled outcome, got {outcome:?}");
        };
        assert_eq!(status, SideEffectStatus::Processed);
        let mut conn = db.pool.acquire().await?;
        assert_eq!(
            get_intent(&mut conn, intent.side_effect_id).await?.status,
            SideEffectStatus::Processed
        );
        drop(conn);
        let (receipt_verified, receipt_status, linked_id): (bool, String, Option<Uuid>) =
            sqlx::query_as(
                "SELECT verified, status, side_effect_id FROM integration.receipts \
                 WHERE receipt_id = $1",
            )
            .bind(receipt_id)
            .fetch_one(&db.pool)
            .await?;
        assert!(receipt_verified);
        assert_eq!(receipt_status, "processed");
        assert_eq!(linked_id, Some(intent.side_effect_id));
        assert_eq!(adapter.calls().len(), execute_calls_before);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn tick_reconciles_supported_provider_and_never_calls_unsupported_reconcile() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let supported = FakeAdapter::new("tick_reconcile_provider");
        supported.reconcile_processed("tick-reconcile-receipt");
        set_reconcile_capability(
            &db.pool,
            "tick_reconcile_provider",
            "supported_unverified",
            true,
        )
        .await?;
        supported.error(AdapterError::Ambiguous {
            reason: "ambiguous reconcile tick".to_string(),
            http_status: None,
        });
        let supported_intent = created_intent(
            &db.pool,
            &supported,
            draft(
                "tick_reconcile_provider",
                "tick-reconcile-unknown",
                json!({"fixture_ref": "tr1"}),
            ),
        )
        .await;
        let report = tick(&db.pool, &supported, LedgerConfig::default(), &context()).await?;
        assert_eq!(report.needs_review, 1);
        assert_eq!(report.reconciled, 0);

        // The next tick reconciles the needs_review row before claiming work.
        let report = tick(&db.pool, &supported, LedgerConfig::default(), &context()).await?;
        assert_eq!(report.reconciled, 1);
        let execute_calls = supported.calls().len();
        let mut conn = db.pool.acquire().await?;
        assert_eq!(
            get_intent(&mut conn, supported_intent.side_effect_id)
                .await?
                .status,
            SideEffectStatus::Processed
        );
        drop(conn);
        assert_eq!(execute_calls, 1, "reconciliation must not resend");

        // Unsupported provider: tick leaves unknown/needs_review alone and makes no reconcile call.
        let unsupported = FakeAdapter::new("tick_no_reconcile_provider");
        set_reconcile_capability(&db.pool, "tick_no_reconcile_provider", "unsupported", false)
            .await?;
        unsupported.reconcile_processed("never-used-receipt");
        unsupported.error(AdapterError::Ambiguous {
            reason: "ambiguous unsupported reconcile".to_string(),
            http_status: None,
        });
        let unsupported_intent = created_intent(
            &db.pool,
            &unsupported,
            draft(
                "tick_no_reconcile_provider",
                "tick-no-reconcile-unknown",
                json!({"fixture_ref": "tr2"}),
            ),
        )
        .await;
        let report = tick(&db.pool, &unsupported, LedgerConfig::default(), &context()).await?;
        assert_eq!(report.needs_review, 1);
        let report = tick(&db.pool, &unsupported, LedgerConfig::default(), &context()).await?;
        assert_eq!(report.reconciled, 0);
        assert!(unsupported.reconcile_calls().is_empty());
        let mut conn = db.pool.acquire().await?;
        assert_eq!(
            get_intent(&mut conn, unsupported_intent.side_effect_id)
                .await?
                .status,
            SideEffectStatus::NeedsReview
        );
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn provider_keys_are_canonicalized_and_pii_or_secret_keys_are_rejected() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let bad_cases = [
            "user@example.com".to_string(),
            "sk_live_ABCDEF123456".to_string(),
            "provider with space".to_string(),
            "provider/../escape".to_string(),
            "ümlaut".to_string(),
            "a".repeat(101),
            "   ".to_string(),
        ];
        for (index, raw) in bad_cases.iter().enumerate() {
            let adapter = FakeAdapter::new(raw);
            let error = create_with(
                &db.pool,
                &adapter,
                draft(raw, &format!("bad-provider-{index}"), json!({})),
            )
            .await
            .err()
            .ok_or_else(|| format!("provider {raw:?} must be rejected"))?;
            assert_eq!(
                error.code(),
                "integration.invalid_provider",
                "provider {raw:?}"
            );
        }
        let side_count: i64 = sqlx::query_scalar("SELECT count(*) FROM integration.side_effects")
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(side_count, 0);
        let task_count: i64 = sqlx::query_scalar("SELECT count(*) FROM ops.tasks")
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(task_count, 0);

        // Safe provider keys are trimmed/canonicalized and preserved.
        let adapter = FakeAdapter::new("safe_provider-1");
        let padded = draft("  safe_provider-1  ", "canonical-provider", json!({}));
        let created = created_intent(&db.pool, &adapter, padded).await;
        assert_eq!(created.provider_key, "safe_provider-1");
        assert!(created.task_id.is_some());
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn dispatch_tasks_are_authoritative_and_stale_fences_are_rejected() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let adapter = FakeAdapter::new("task_provider");
        let intent = created_intent(
            &db.pool,
            &adapter,
            draft("task_provider", "task-link-1", json!({"fixture_ref": "t1"})),
        )
        .await;
        let task_id = intent
            .task_id
            .ok_or("created intent must link a dispatch task")?;
        let (kind, dedupe, payload, status): (String, Option<String>, serde_json::Value, String) =
            sqlx::query_as("SELECT kind, dedupe_key, payload, status FROM ops.tasks WHERE id = $1")
                .bind(task_id)
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(kind, "integration.dispatch:task_provider");
        let expected_dedupe = format!("side_effect:{}", intent.side_effect_id);
        assert_eq!(dedupe.as_deref(), Some(expected_dedupe.as_str()));
        assert_eq!(payload, json!({"side_effect_id": intent.side_effect_id}));
        assert_eq!(status, "pending");

        let mut conn = db.pool.acquire().await?;
        let claimed =
            claim_due_for_provider(&mut conn, "task_provider", 10, Duration::from_secs(30))
                .await?;
        assert_eq!(claimed.len(), 1);
        let fence = claimed[0].fence;
        assert_eq!(fence.task_id, task_id);
        let (task_status, task_lease, task_token): (String, Option<Uuid>, i64) = sqlx::query_as(
            "SELECT status, lease_id, fencing_token FROM ops.tasks WHERE id = $1",
        )
        .bind(task_id)
        .fetch_one(&mut *conn)
        .await?;
        assert_eq!(task_status, "claimed");
        assert_eq!(task_lease, Some(fence.lease_id));
        assert_eq!(task_token, fence.fencing_token);
        let side_claimed = get_intent(&mut conn, intent.side_effect_id).await?;
        assert_eq!(side_claimed.status, SideEffectStatus::Claimed);
        assert_eq!(side_claimed.task_id, Some(task_id));
        assert_eq!(side_claimed.lease_id, Some(fence.lease_id));
        assert_eq!(side_claimed.fencing_token, fence.fencing_token);

        mark_in_flight(&mut conn, &fence).await?;
        let attempt_row: (Option<i64>, Option<Uuid>, i64, String) = sqlx::query_as(
            "SELECT task_id, lease_id, fencing_token, outcome \
               FROM integration.attempts WHERE attempt_id = $1",
        )
        .bind(fence.attempt_id)
        .fetch_one(&mut *conn)
        .await?;
        assert_eq!(
            attempt_row,
            (
                Some(task_id),
                Some(fence.lease_id),
                fence.fencing_token,
                "dispatching".to_string()
            )
        );

        let mut stale = fence;
        stale.fencing_token += 1;
        let mut accepted = AttemptResult::new(OutcomeClass::Accepted);
        accepted.provider_ref = Some("task-provider-receipt".to_string());
        let error = record_attempt_result(&mut conn, &stale, accepted)
            .await
            .err()
            .ok_or("stale fence must be rejected")?;
        assert_eq!(error.code(), "integration.stale_lease");
        let still_in_flight = get_intent(&mut conn, intent.side_effect_id).await?;
        assert_eq!(still_in_flight.status, SideEffectStatus::InFlight);
        assert_eq!(still_in_flight.fencing_token, fence.fencing_token);
        let still_claimed: (String, Option<Uuid>, i64) = sqlx::query_as(
            "SELECT status, lease_id, fencing_token FROM ops.tasks WHERE id = $1",
        )
        .bind(task_id)
        .fetch_one(&mut *conn)
        .await?;
        assert_eq!(
            still_claimed,
            (
                "claimed".to_string(),
                Some(fence.lease_id),
                fence.fencing_token
            )
        );
        let attempt_open: String =
            sqlx::query_scalar("SELECT outcome FROM integration.attempts WHERE attempt_id = $1")
                .bind(fence.attempt_id)
                .fetch_one(&mut *conn)
                .await?;
        assert_eq!(attempt_open, "dispatching");

        let mut accepted = AttemptResult::new(OutcomeClass::Accepted);
        accepted.provider_ref = Some("task-provider-receipt".to_string());
        let recorded = record_attempt_result(&mut conn, &fence, accepted).await?;
        assert_eq!(recorded.status, SideEffectStatus::Accepted);
        let done: (String, Option<Uuid>) =
            sqlx::query_as("SELECT status, lease_id FROM ops.tasks WHERE id = $1")
                .bind(task_id)
                .fetch_one(&mut *conn)
                .await?;
        assert_eq!(done, ("done".to_string(), None));
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn taskless_legacy_rows_reclaim_with_fencing_and_link_new_tasks() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let claimed_id = Uuid::now_v7();
        let in_flight_id = Uuid::now_v7();
        let sha = vec![9u8; 32];
        for (id, dedupe, idempotency, target) in [
            (
                claimed_id,
                "legacy-claimed",
                "legacy-idem-claimed",
                "claimed",
            ),
            (
                in_flight_id,
                "legacy-in-flight",
                "legacy-idem-in-flight",
                "in_flight",
            ),
        ] {
            sqlx::query(
                "INSERT INTO integration.side_effects \
                 (side_effect_id, kind, provider_key, channel, dedupe_key, idempotency_key, \
                  payload_ref, payload_sha256, status, due_at, attempts, max_attempts) \
                 VALUES ($1, 'channel_send', 'legacy_provider', 'email', $2, $3, \
                  '{\"legacy\": true}'::jsonb, $4, 'pending', \
                  now() - interval '5 seconds', 0, 3)",
            )
            .bind(id)
            .bind(dedupe)
            .bind(idempotency)
            .bind(&sha)
            .execute(&db.pool)
            .await?;
            sqlx::query(
                "UPDATE integration.side_effects \
                    SET status = 'claimed', lease_id = $2, \
                        lease_until = now() - interval '1 second', \
                        attempts = 1, fencing_token = 1, updated_at = now() \
                  WHERE side_effect_id = $1",
            )
            .bind(id)
            .bind(Uuid::now_v7())
            .execute(&db.pool)
            .await?;
            if target == "in_flight" {
                sqlx::query(
                    "UPDATE integration.side_effects SET status = 'in_flight', updated_at = now() \
                      WHERE side_effect_id = $1",
                )
                .bind(id)
                .execute(&db.pool)
                .await?;
            }
        }

        let mut conn = db.pool.acquire().await?;
        let report = reclaim_expired(&mut conn, 10).await?;
        assert_eq!(report.claimed_requeued, 1);
        assert_eq!(report.in_flight_unknown, 1);
        assert_eq!(report.processed, 0);
        let requeued = get_intent(&mut conn, claimed_id).await?;
        assert_eq!(requeued.status, SideEffectStatus::Pending);
        assert_eq!(requeued.fencing_token, 2);
        assert!(requeued.lease_id.is_none());
        assert!(
            requeued.task_id.is_some(),
            "reclaim must attach a dispatch task"
        );
        let unknown = get_intent(&mut conn, in_flight_id).await?;
        assert_eq!(unknown.status, SideEffectStatus::Unknown);
        assert_eq!(unknown.fencing_token, 2);
        assert_eq!(
            unknown.last_error.as_deref(),
            Some("lease_expired_ambiguous")
        );
        assert!(unknown.task_id.is_none());
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn verified_terminal_receipts_finalize_every_nonterminal_status_and_dedupe_null_ids(
) -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let adapter = FakeAdapter::new("finality_all_provider");
        let statuses = [
            SideEffectStatus::Pending,
            SideEffectStatus::Claimed,
            SideEffectStatus::InFlight,
            SideEffectStatus::Accepted,
            SideEffectStatus::Failed,
            SideEffectStatus::Unknown,
            SideEffectStatus::NeedsReview,
        ];
        let mut conn = db.pool.acquire().await?;
        for status in statuses {
            let intent = created_intent(
                &db.pool,
                &adapter,
                draft(
                    "finality_all_provider",
                    &format!("finalize-{status:?}"),
                    json!({"fixture_ref": format!("{status:?}")}),
                ),
            )
            .await;
            force_status(&db.pool, intent.side_effect_id, status).await?;
            let receipt_id = format!("finalize-receipt-{status:?}");
            let receipt = new_receipt(
                "finality_all_provider",
                Some(&receipt_id),
                Some(intent.side_effect_id),
                None,
                ReceiptStatus::Processed,
                true,
                Utc::now(),
                json!({"status": "processed"}),
            );
            assert!(matches!(
                record_receipt(&mut conn, receipt).await?,
                ReceiptOutcome::Inserted(_)
            ));
            let finalized = get_intent(&mut conn, intent.side_effect_id).await?;
            assert_eq!(
                finalized.status,
                SideEffectStatus::Processed,
                "status {status:?}"
            );
            assert!(
                finalized.processed_at.is_some(),
                "processed_at for {status:?}"
            );
            assert!(
                finalized.accepted_at.is_some(),
                "accepted_at for {status:?}"
            );
            assert!(finalized.lease_id.is_none(), "lease cleared for {status:?}");
            assert!(
                finalized.last_error.is_none(),
                "last_error cleared for {status:?}"
            );
        }

        // Null provider_receipt_id verified terminal receipt dedupes once the
        // side effect is known, ignoring differing payload/time.
        let intent = created_intent(
            &db.pool,
            &adapter,
            draft(
                "finality_all_provider",
                "finalize-null-id",
                json!({"fixture_ref": "null"}),
            ),
        )
        .await;
        let first = new_receipt(
            "finality_all_provider",
            None,
            Some(intent.side_effect_id),
            None,
            ReceiptStatus::Delivered,
            true,
            Utc::now(),
            json!({"source": "first"}),
        );
        let first_id = match record_receipt(&mut conn, first).await? {
            ReceiptOutcome::Inserted(receipt) => receipt.receipt_id,
            _ => return Err("first null-id verified receipt must insert".into()),
        };
        let second = new_receipt(
            "finality_all_provider",
            None,
            Some(intent.side_effect_id),
            None,
            ReceiptStatus::Processed,
            true,
            Utc::now() + chrono::Duration::seconds(5),
            json!({"source": "second"}),
        );
        match record_receipt(&mut conn, second).await? {
            ReceiptOutcome::Duplicate(receipt) => assert_eq!(receipt.receipt_id, first_id),
            _ => return Err("second null-id verified terminal receipt must duplicate".into()),
        }
        let terminal_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM integration.receipts \
              WHERE side_effect_id = $1 AND verified AND status IN ('processed','delivered')",
        )
        .bind(intent.side_effect_id)
        .fetch_one(&mut *conn)
        .await?;
        assert_eq!(terminal_count, 1);
        assert_eq!(
            get_intent(&mut conn, intent.side_effect_id).await?.status,
            SideEffectStatus::Processed
        );
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn two_connection_terminal_receipt_and_worker_race_converges_to_processed() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let adapter = FakeAdapter::new("race_provider");
        for iteration in 0..6 {
            let intent = created_intent(
                &db.pool,
                &adapter,
                draft(
                    "race_provider",
                    &format!("race-{iteration}"),
                    json!({"iteration": iteration}),
                ),
            )
            .await;
            let mut setup = db.pool.acquire().await?;
            let claimed =
                claim_due_for_provider(&mut setup, "race_provider", 10, Duration::from_secs(30))
                    .await?;
            assert_eq!(claimed.len(), 1);
            let fence = claimed[0].fence;
            mark_in_flight(&mut setup, &fence).await?;
            drop(setup);

            let receipt_id = format!("race-receipt-{iteration}");
            let receipt = new_receipt(
                "race_provider",
                Some(&receipt_id),
                Some(intent.side_effect_id),
                None,
                ReceiptStatus::Processed,
                true,
                Utc::now(),
                json!({"status": "processed"}),
            );
            let mut worker_result = AttemptResult::new(OutcomeClass::PermanentFailure);
            worker_result.provider_ref = Some(format!("worker-ref-{iteration}"));
            let mut callback_conn = db.pool.acquire().await?;
            let mut worker_conn = db.pool.acquire().await?;
            let (callback, worker) = tokio::join!(
                record_receipt(&mut callback_conn, receipt),
                record_attempt_result(&mut worker_conn, &fence, worker_result),
            );
            assert!(
                matches!(callback?, ReceiptOutcome::Inserted(_)),
                "callback must insert the verified receipt"
            );
            match worker {
                Ok(recorded) => {
                    assert_eq!(recorded.attempt_outcome, AttemptOutcome::FailedPermanent)
                }
                Err(error) => assert_eq!(error.code(), "integration.stale_lease"),
            }
            drop(callback_conn);
            drop(worker_conn);
            let mut verify = db.pool.acquire().await?;
            let side = get_intent(&mut verify, intent.side_effect_id).await?;
            assert_eq!(
                side.status,
                SideEffectStatus::Processed,
                "iteration {iteration}"
            );
            assert!(side.processed_at.is_some());
            let task_status: String =
                sqlx::query_scalar("SELECT status FROM ops.tasks WHERE id = $1")
                    .bind(fence.task_id)
                    .fetch_one(&mut *verify)
                    .await?;
            assert_eq!(task_status, "done", "iteration {iteration}");
            let receipts: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM integration.receipts \
                  WHERE side_effect_id = $1 AND verified AND status IN ('processed','delivered')",
            )
            .bind(intent.side_effect_id)
            .fetch_one(&mut *verify)
            .await?;
            assert_eq!(receipts, 1, "iteration {iteration}");
        }
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn concurrent_reconciliation_ticks_do_not_duplicate_verified_receipts() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let adapter = FakeAdapter::new("reconcile_race_provider");
        adapter.error(AdapterError::Ambiguous {
            reason: "ambiguous before reconcile".to_string(),
            http_status: None,
        });
        let intent = created_intent(
            &db.pool,
            &adapter,
            draft(
                "reconcile_race_provider",
                "reconcile-race",
                json!({"fixture_ref": "rr"}),
            ),
        )
        .await;
        let report = tick(&db.pool, &adapter, LedgerConfig::default(), &context()).await?;
        assert_eq!(report.needs_review, 1);
        set_reconcile_capability(
            &db.pool,
            "reconcile_race_provider",
            "supported_unverified",
            true,
        )
        .await?;
        adapter.reconcile_processed("reconcile-race-receipt");
        adapter.reconcile_processed("reconcile-race-receipt");
        let race_context = context();
        let (first, second) = tokio::join!(
            tick(&db.pool, &adapter, LedgerConfig::default(), &race_context),
            tick(&db.pool, &adapter, LedgerConfig::default(), &race_context),
        );
        let first = first?;
        let second = second?;
        assert!(first.reconciled <= 1 && second.reconciled <= 1);
        let mut conn = db.pool.acquire().await?;
        let stored = get_intent(&mut conn, intent.side_effect_id).await?;
        assert_eq!(stored.status, SideEffectStatus::Processed);
        let receipts: Vec<(Uuid, Option<String>, bool, String)> = sqlx::query_as(
            "SELECT receipt_id, provider_receipt_id, verified, status FROM integration.receipts \
              WHERE side_effect_id = $1 AND verified AND status IN ('processed','delivered')",
        )
        .bind(intent.side_effect_id)
        .fetch_all(&mut *conn)
        .await?;
        assert_eq!(receipts.len(), 1);
        assert_eq!(
            receipts[0].1.as_deref(),
            Some("reconcile-race-receipt")
        );
        assert!(receipts[0].2);
        let duplicate_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM integration.receipts \
              WHERE provider_key = 'reconcile_race_provider' \
                AND provider_receipt_id = 'reconcile-race-receipt'",
        )
        .fetch_one(&mut *conn)
        .await?;
        assert_eq!(duplicate_count, 1);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn reconcile_timeout_and_adapter_error_leave_state_unknown_for_followup() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let adapter = FakeAdapter::new("reconcile_error_provider");
        set_reconcile_capability(
            &db.pool,
            "reconcile_error_provider",
            "supported_unverified",
            true,
        )
        .await?;
        let intent = created_intent(
            &db.pool,
            &adapter,
            draft(
                "reconcile_error_provider",
                "reconcile-timeout",
                json!({"fixture_ref": "re1"}),
            ),
        )
        .await;
        force_status(&db.pool, intent.side_effect_id, SideEffectStatus::Unknown).await?;

        adapter.reconcile_error(AdapterError::Retryable {
            reason: "lookup unavailable".to_string(),
            retry_after_secs: None,
        });
        let outcome = reconcile_intent(
            &db.pool,
            &adapter,
            intent.side_effect_id,
            LedgerConfig::default(),
        )
        .await?;
        assert_eq!(outcome, ReconcileOutcome::AdapterError { retryable: true });

        adapter.reconcile_hang(Duration::from_millis(250));
        let config = LedgerConfig {
            adapter_timeout: Duration::from_millis(20),
            ..LedgerConfig::default()
        };
        let outcome = reconcile_intent(&db.pool, &adapter, intent.side_effect_id, config).await?;
        assert_eq!(outcome, ReconcileOutcome::AdapterError { retryable: true });
        let mut conn = db.pool.acquire().await?;
        assert_eq!(
            get_intent(&mut conn, intent.side_effect_id).await?.status,
            SideEffectStatus::Unknown
        );
        Ok(())
    }
    .await;
    finish(db, result).await
}
