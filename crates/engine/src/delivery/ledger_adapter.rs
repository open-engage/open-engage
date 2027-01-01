//! INT-002 delivery adapter: executes channel sends through the unified
//! side-effect ledger while preserving templates, consent/suppression checks
//! at dispatch time, provider receipt states and delivery log shapes.

use std::future::Future;
use std::pin::Pin;

use serde_json::Value;
use sqlx::PgPool;

use open_engage_contracts::Config;
use open_engage_storage::delivery as store;
use crate::integration::{
    AdapterError, IdempotencyKey, OutcomeClass, ProviderReceipt, SideEffectAdapter,
    SideEffectAttempt, SideEffectIntent, SideEffectKind,
};

use super::adapters::{AdapterError as ChannelError, OutboundMessage};
use super::message::{
    mint_unsubscribe_token, public_base_url, recipient_hash_for, unsubscribe_secret,
};
use crate::{EngineError, Result};

/// Delivery cutover switch. Defaults off; only exact trimmed `true` routes
/// delivery sends through the unified ledger.
pub fn delivery_ledger_enabled_from(get: impl Fn(&str) -> Option<String>) -> bool {
    get("OPENENGAGE_DELIVERY_LEDGER_ENABLED").is_some_and(|value| value.trim() == "true")
}

pub fn delivery_ledger_enabled() -> bool {
    delivery_ledger_enabled_from(|name| std::env::var(name).ok())
}

pub struct DeliveryLedgerAdapter {
    pool: PgPool,
    config: Config,
}

impl DeliveryLedgerAdapter {
    pub fn new(pool: PgPool, config: Config) -> Self {
        Self { pool, config }
    }

    fn message_ref(payload_ref: &Value) -> Option<String> {
        payload_ref
            .get("message_ref")
            .and_then(Value::as_str)
            .map(str::to_string)
            .filter(|id| !id.trim().is_empty())
    }
}

impl SideEffectAdapter for DeliveryLedgerAdapter {
    fn provider_key(&self) -> &str {
        // Provider is persisted per intent; tick constructs a provider-scoped
        // wrapper through `DeliveryProviderAdapter`.
        ""
    }

    fn idempotency_capable(&self) -> bool {
        // OQ-15 provider capability matrix is not finalized: conservative
        // unknown-outcome default (no blind retry without verified DB proof).
        false
    }

    fn build_idempotency_key(&self, intent: &SideEffectIntent) -> IdempotencyKey {
        match Self::message_ref(&intent.payload_ref) {
            Some(message_id) => IdempotencyKey(format!("delivery.send:{message_id}")),
            None => IdempotencyKey(intent.dedupe_key.clone()),
        }
    }

    fn execute<'a>(
        &'a self,
        attempt: &'a SideEffectAttempt,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<ProviderReceipt, AdapterError>> + Send + 'a>> {
        Box::pin(async move { self.execute_attempt(attempt).await })
    }
}

/// Provider-scoped adapter view used by the ledger tick for a specific
/// provider key (claim_due_for_provider filters by provider).
pub struct DeliveryProviderAdapter<'a> {
    inner: &'a DeliveryLedgerAdapter,
    provider: &'a str,
}

impl<'a> DeliveryProviderAdapter<'a> {
    pub fn new(inner: &'a DeliveryLedgerAdapter, provider: &'a str) -> Self {
        Self { inner, provider }
    }
}

impl SideEffectAdapter for DeliveryProviderAdapter<'_> {
    fn provider_key(&self) -> &str {
        self.provider
    }
    fn idempotency_capable(&self) -> bool {
        self.inner.idempotency_capable()
    }
    fn build_idempotency_key(&self, intent: &SideEffectIntent) -> IdempotencyKey {
        self.inner.build_idempotency_key(intent)
    }
    fn execute<'b>(
        &'b self,
        attempt: &'b SideEffectAttempt,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<ProviderReceipt, AdapterError>> + Send + 'b>> {
        Box::pin(async move { self.inner.execute_attempt(attempt).await })
    }
}

impl DeliveryLedgerAdapter {
    async fn execute_attempt(
        &self,
        attempt: &SideEffectAttempt,
    ) -> std::result::Result<ProviderReceipt, AdapterError> {
        if attempt.kind != SideEffectKind::ChannelSend {
            return Err(AdapterError::Permanent {
                reason: "unsupported_side_effect_kind".to_string(),
                http_status: None,
            });
        }
        let Some(message_id) = Self::message_ref(&attempt.payload_ref) else {
            return Err(AdapterError::Permanent {
                reason: "invalid_message_ref".to_string(),
                http_status: None,
            });
        };
        let ledger = store::get_ledger(&self.pool, &message_id)
            .await
            .map_err(|_| AdapterError::Retryable {
                reason: "delivery_ledger_read_failed".to_string(),
                retry_after_secs: Some(5),
            })?
            .ok_or_else(|| AdapterError::Permanent {
                reason: "message_not_found".to_string(),
                http_status: None,
            })?;

        // Dispatch-time consent/suppression/erasure gate: revocation after
        // queueing blocks the provider call and marks the delivery suppressed.
        let recipient_hash = match &ledger.recipient_hash {
            Some(hash) => hash.clone(),
            None => recipient_hash_for(
                &self.config,
                &ledger.channel,
                &ledger.user_id,
                None,
                None,
            ),
        };
        let blocked_reason = self
            .dispatch_gate(&ledger, &recipient_hash)
            .await
            .map_err(|_| AdapterError::Retryable {
                reason: "delivery_gate_read_failed".to_string(),
                retry_after_secs: Some(5),
            })?;
        if let Some(reason) = blocked_reason {
            let _ = store::sync_delivery_outcome(
                &self.pool,
                &message_id,
                "suppressed",
                Some(reason),
                None,
            )
            .await;
            return Err(AdapterError::Permanent {
                reason: reason.to_string(),
                http_status: None,
            });
        }

        let template = match ledger.template_id {
            Some(id) => store::get_template(&self.pool, id)
                .await
                .map_err(|_| AdapterError::Retryable {
                    reason: "template_read_failed".to_string(),
                    retry_after_secs: Some(5),
                })?,
            None => None,
        };
        let Some(template) = template else {
            let _ = store::sync_delivery_outcome(
                &self.pool,
                &message_id,
                "failed",
                Some("template_render_error"),
                None,
            )
            .await;
            return Err(AdapterError::Permanent {
                reason: "template_render_error".to_string(),
                http_status: None,
            });
        };

        let is_email = ledger.channel == "email";
        let data = ledger
            .metadata
            .get("data")
            .cloned()
            .unwrap_or_else(|| serde_json::json!({}));
        let context =
            super::dispatch::render_context(&self.pool, &self.config, &ledger, is_email, &data)
                .await;
        let rendered_body = match super::render_template(&template.body, &context, is_email) {
            Ok(rendered) => rendered.text,
            Err(_) => {
                let _ = store::sync_delivery_outcome(
                    &self.pool,
                    &message_id,
                    "failed",
                    Some("template_render_error"),
                    None,
                )
                .await;
                return Err(AdapterError::Permanent {
                    reason: "template_render_error".to_string(),
                    http_status: None,
                });
            }
        };
        let rendered_subject = match (&template.subject, is_email) {
            (Some(subject), true) => super::render_template(subject, &context, false)
                .ok()
                .map(|r| r.text),
            (Some(subject), false) => super::render_template(subject, &context, false)
                .ok()
                .map(|r| r.text),
            (None, _) => None,
        };
        let (address, _hash) =
            super::dispatch::resolve_recipient(&self.pool, &self.config, &ledger.user_id, &ledger.channel)
                .await;
        let Some(to) = address else {
            let _ = store::sync_delivery_outcome(
                &self.pool,
                &message_id,
                "failed",
                Some("invalid_recipient"),
                None,
            )
            .await;
            return Err(AdapterError::Permanent {
                reason: "invalid_recipient".to_string(),
                http_status: None,
            });
        };
        let unsubscribe_url = if is_email {
            let token = mint_unsubscribe_token(&unsubscribe_secret(&self.config), &ledger.user_id);
            Some(format!("{}/unsubscribe/{token}", public_base_url()))
        } else {
            None
        };
        let outbound = OutboundMessage {
            channel: ledger.channel.clone(),
            to,
            from: template.from_email.clone(),
            subject: rendered_subject.or_else(|| Some(template.name.clone())),
            html: is_email.then(|| rendered_body.clone()),
            text: (!is_email).then_some(rendered_body),
            message_id: message_id.clone(),
            unsubscribe_url,
        };
        let (email_adapter, sms_adapter) = super::recovery::default_adapters();
        let adapter: &dyn super::adapters::ChannelAdapter = if is_email {
            email_adapter
        } else {
            sms_adapter
        };
        match adapter.send(&outbound).await {
            Ok(outcome) => {
                let provider_message_id = (!outcome.provider_message_id.is_empty())
                    .then_some(outcome.provider_message_id.as_str());
                let _ = store::sync_delivery_outcome(
                    &self.pool,
                    &message_id,
                    "accepted",
                    None,
                    provider_message_id,
                )
                .await;
                Ok(ProviderReceipt {
                    provider_receipt_id: provider_message_id.map(str::to_string),
                    outcome: OutcomeClass::Accepted,
                    http_status: outcome.status_code.map(i32::from),
                    response_excerpt: None,
                    receipt_payload: Some(serde_json::json!({
                        "truncated": outcome.truncated,
                    })),
                })
            }
            Err(ChannelError::Retryable {
                retry_after_secs,
                reason,
            }) => {
                let _ = store::sync_delivery_outcome(
                    &self.pool,
                    &message_id,
                    "failed",
                    Some(&reason),
                    None,
                )
                .await;
                Err(AdapterError::Retryable {
                    reason,
                    retry_after_secs,
                })
            }
            Err(ChannelError::Permanent { reason, .. }) => {
                let _ = store::sync_delivery_outcome(
                    &self.pool,
                    &message_id,
                    "failed",
                    Some(&reason),
                    None,
                )
                .await;
                Err(AdapterError::Permanent {
                    reason,
                    http_status: None,
                })
            }
            Err(ChannelError::Config(reason)) => Err(AdapterError::Config(reason)),
            Err(ChannelError::Ambiguous(reason)) => {
                let _ = store::sync_delivery_outcome(
                    &self.pool,
                    &message_id,
                    "failed",
                    Some("ambiguous_outcome"),
                    None,
                )
                .await;
                Err(AdapterError::Ambiguous {
                    reason,
                    http_status: None,
                })
            }
        }
    }

    async fn dispatch_gate(
        &self,
        ledger: &store::LedgerRecord,
        recipient_hash: &[u8],
    ) -> Result<Option<&'static str>> {
        if store::is_erased(&self.pool, &ledger.user_id).await? {
            return Ok(Some("user_erased"));
        }
        if store::is_suppressed(&self.pool, &ledger.channel, recipient_hash).await? {
            return Ok(Some("suppressed"));
        }
        let purpose = ledger
            .metadata
            .get("purpose")
            .and_then(Value::as_str)
            .unwrap_or("marketing");
        let consent =
            store::latest_consent(&self.pool, &ledger.user_id, &ledger.channel, purpose).await?;
        let allowed = if purpose == "marketing" {
            consent.as_deref() == Some("granted")
        } else {
            !matches!(consent.as_deref(), Some("denied") | Some("revoked"))
        };
        Ok((!allowed).then_some("consent_required"))
    }
}

/// Bridge legacy queued sends and drive the unified ledger for channel sends.
pub async fn tick_with_ledger(pool: &PgPool, cfg: &Config, max_jobs: usize) -> Result<()> {
    let bridge = store::bridge_pending_sends(pool, 500).await?;
    if bridge.scanned > 0 {
        tracing::debug!(
            scanned = bridge.scanned,
            enqueued = bridge.enqueued,
            "delivery ledger bridge drained legacy sends"
        );
    }
    store::reconcile_stale_sending(pool).await?;
    let adapter = DeliveryLedgerAdapter::new(pool.clone(), cfg.clone());
    let config = crate::integration::LedgerConfig {
        batch_size: max_jobs.clamp(1, 500),
        ..crate::integration::LedgerConfig::default()
    };
    let context = crate::integration::DeploymentContext::default();
    // Provider-scoped ticks keep SES/Twilio attempts isolated; both use the
    // same adapter implementation against their provider key.
    for provider in ["ses", "twilio"] {
        let view = DeliveryProviderAdapter::new(&adapter, provider);
        crate::integration::tick(pool, &view, config, &context)
            .await
            .map_err(|error| EngineError::Internal(error.to_string()))?;
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn ledger_flag_defaults_off_and_requires_exact_true() {
        assert!(!delivery_ledger_enabled_from(|_| None));
        assert!(!delivery_ledger_enabled_from(|key| {
            (key == "OPENENGAGE_DELIVERY_LEDGER_ENABLED").then(|| "1".to_string())
        }));
        assert!(delivery_ledger_enabled_from(|key| {
            (key == "OPENENGAGE_DELIVERY_LEDGER_ENABLED").then(|| " true ".to_string())
        }));
    }

    #[tokio::test]
    async fn adapter_is_conservative_about_idempotency() {
        let pool = PgPool::connect_lazy("postgres://x:y@127.0.0.1:9/z").unwrap();
        let adapter = DeliveryLedgerAdapter::new(
            pool,
            open_engage_contracts::Config {
                database_url: String::new(),
                master_key: vec![1; 32],
                pii_hash_key: vec![2; 32],
                kdl_dsn: None,
                export_dir: "./data/exports".to_string(),
                http_addr: "127.0.0.1:0".to_string(),
                metrics_public: false,
                allow_insecure_webhooks: false,
            },
        );
        assert!(!adapter.idempotency_capable());
    }
}
