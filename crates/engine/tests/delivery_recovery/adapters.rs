use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use open_engage_engine::delivery::{AdapterError, ChannelAdapter, OutboundMessage, SendOutcome};
use tokio::sync::Notify;

pub(super) type ObservedPolicyState = (Option<String>, bool);

fn accepted(msg: &OutboundMessage) -> Result<SendOutcome, AdapterError> {
    Ok(SendOutcome {
        provider_message_id: format!("pid-{}", msg.message_id),
        status_code: Some(200),
        headers: Default::default(),
        body: None,
        truncated: false,
    })
}

pub(super) struct AcceptAdapter {
    pub(super) calls: Arc<AtomicUsize>,
}

impl ChannelAdapter for AcceptAdapter {
    fn send<'a>(
        &'a self,
        msg: &'a OutboundMessage,
    ) -> Pin<Box<dyn Future<Output = Result<SendOutcome, AdapterError>> + Send + 'a>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move { accepted(msg) })
    }
}

pub(super) struct ObserveAccept {
    pub(super) calls: Arc<AtomicUsize>,
    pub(super) pool: sqlx::PgPool,
    pub(super) observed: Arc<Mutex<Vec<ObservedPolicyState>>>,
}

impl ChannelAdapter for ObserveAccept {
    fn send<'a>(
        &'a self,
        msg: &'a OutboundMessage,
    ) -> Pin<Box<dyn Future<Output = Result<SendOutcome, AdapterError>> + Send + 'a>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            let state: ObservedPolicyState = sqlx::query_as(
                "SELECT status_reason, metadata ? 'policy_reason' \
                 FROM delivery.send_ledger WHERE message_id=$1",
            )
            .bind(&msg.message_id)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| AdapterError::Config(e.to_string()))?;
            self.observed
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(state);
            accepted(msg)
        })
    }
}

pub(super) struct RetryThenAccept {
    pub(super) calls: Arc<AtomicUsize>,
    pub(super) pool: sqlx::PgPool,
    pub(super) observed_reason: Arc<Mutex<Vec<Option<String>>>>,
}

impl ChannelAdapter for RetryThenAccept {
    fn send<'a>(
        &'a self,
        msg: &'a OutboundMessage,
    ) -> Pin<Box<dyn Future<Output = Result<SendOutcome, AdapterError>> + Send + 'a>> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        if call == 0 {
            return Box::pin(async {
                Err(AdapterError::Retryable {
                    retry_after_secs: Some(0),
                    reason: "provider rate limited".to_string(),
                })
            });
        }
        Box::pin(async move {
            let reason: Option<String> = sqlx::query_scalar(
                "SELECT status_reason FROM delivery.send_ledger WHERE message_id=$1",
            )
            .bind(&msg.message_id)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| AdapterError::Config(e.to_string()))?;
            self.observed_reason
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(reason);
            accepted(msg)
        })
    }
}

pub(super) struct BlockingRetryAdapter {
    pub(super) calls: Arc<AtomicUsize>,
    pub(super) entered: Arc<Notify>,
}

impl ChannelAdapter for BlockingRetryAdapter {
    fn send<'a>(
        &'a self,
        _msg: &'a OutboundMessage,
    ) -> Pin<Box<dyn Future<Output = Result<SendOutcome, AdapterError>> + Send + 'a>> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        if call == 0 {
            return Box::pin(async {
                Err(AdapterError::Retryable {
                    retry_after_secs: Some(0),
                    reason: "provider rate limited".to_string(),
                })
            });
        }
        let entered = self.entered.clone();
        Box::pin(async move {
            entered.notify_one();
            let () = std::future::pending::<()>().await;
            Err(AdapterError::Retryable {
                retry_after_secs: None,
                reason: "pending".to_string(),
            })
        })
    }
}

pub(super) struct AmbiguousAdapter {
    pub(super) calls: Arc<AtomicUsize>,
}

impl ChannelAdapter for AmbiguousAdapter {
    fn send<'a>(
        &'a self,
        _msg: &'a OutboundMessage,
    ) -> Pin<Box<dyn Future<Output = Result<SendOutcome, AdapterError>> + Send + 'a>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err(AdapterError::Ambiguous("lost acknowledgement".to_string())) })
    }
}

pub(super) struct UnusedSms;

impl ChannelAdapter for UnusedSms {
    fn send<'a>(
        &'a self,
        _msg: &'a OutboundMessage,
    ) -> Pin<Box<dyn Future<Output = Result<SendOutcome, AdapterError>> + Send + 'a>> {
        Box::pin(async { Err(AdapterError::Config("sms not used".to_string())) })
    }
}
