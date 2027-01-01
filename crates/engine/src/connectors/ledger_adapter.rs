//! INT-003 connector/outbound-webhook adapter over the unified side-effect
//! ledger. Preserves existing snapshot/reconciliation/signing/DLQ pipelines by
//! delegating a claimed artefact to the existing worker runtime once per
//! fenced ledger attempt.

use std::future::Future;
use std::pin::Pin;

use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use open_engage_contracts::Config;
use open_engage_storage::delivery as store;
use crate::integration::{
    AdapterError, IdempotencyKey, OutcomeClass, ProviderReceipt, SideEffectAdapter,
    SideEffectAttempt, SideEffectIntent, SideEffectKind,
};
use crate::{EngineError, Result};

/// INT-003 per-capability cutover flag. Defaults off; exact trimmed `true`
/// routes connector deliveries and outbound webhooks through the ledger.
pub fn connector_ledger_enabled_from(get: impl Fn(&str) -> Option<String>) -> bool {
    get("OPENENGAGE_CONNECTOR_LEDGER_ENABLED").is_some_and(|value| value.trim() == "true")
}

pub fn connector_ledger_enabled() -> bool {
    connector_ledger_enabled_from(|name| std::env::var(name).ok())
}

pub struct ConnectorSourceAdapter {
    pool: PgPool,
    config: Config,
    provider: String,
    allow_connectors: bool,
}

impl ConnectorSourceAdapter {
    pub fn new(pool: PgPool, config: Config, provider: impl Into<String>, allow_connectors: bool) -> Self {
        Self {
            pool,
            config,
            provider: provider.into(),
            allow_connectors,
        }
    }

    fn ref_id(&self, payload_ref: &Value, key: &str) -> Option<Uuid> {
        payload_ref
            .get(key)
            .and_then(Value::as_str)
            .and_then(|raw| Uuid::parse_str(raw).ok())
    }
}

impl SideEffectAdapter for ConnectorSourceAdapter {
    fn provider_key(&self) -> &str {
        &self.provider
    }
    fn idempotency_capable(&self) -> bool {
        false
    }
    fn build_idempotency_key(&self, intent: &SideEffectIntent) -> IdempotencyKey {
        let source = match intent.kind {
            SideEffectKind::OutboundWebhook => intent
                .payload_ref
                .get("webhook_ref")
                .and_then(Value::as_str)
                .map(|id| format!("delivery.webhook:{id}")),
            _ => intent
                .payload_ref
                .get("delivery_ref")
                .and_then(Value::as_str)
                .map(|id| format!("connector.delivery:{id}")),
        };
        IdempotencyKey(source.unwrap_or_else(|| intent.dedupe_key.clone()))
    }
    fn execute<'a>(
        &'a self,
        attempt: &'a SideEffectAttempt,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<ProviderReceipt, AdapterError>> + Send + 'a>> {
        Box::pin(async move { self.execute_attempt(attempt).await })
    }
}

impl ConnectorSourceAdapter {
    async fn execute_attempt(
        &self,
        attempt: &SideEffectAttempt,
    ) -> std::result::Result<ProviderReceipt, AdapterError> {
        match attempt.kind {
            SideEffectKind::OutboundWebhook => self.execute_webhook(attempt).await,
            SideEffectKind::ConnectorOperation if self.allow_connectors => {
                self.execute_connector(attempt).await
            }
            _ => Err(AdapterError::Permanent {
                reason: "unsupported_side_effect_kind".to_string(),
                http_status: None,
            }),
        }
    }

    async fn execute_webhook(
        &self,
        attempt: &SideEffectAttempt,
    ) -> std::result::Result<ProviderReceipt, AdapterError> {
        let Some(id) = self.ref_id(&attempt.payload_ref, "webhook_ref") else {
            return Err(AdapterError::Permanent {
                reason: "invalid_webhook_ref".to_string(),
                http_status: None,
            });
        };
        if let Err(error) =
            crate::delivery::process_webhook_for_ledger(&self.pool, &self.config, id).await
        {
            tracing::warn!(webhook_event_id = %id, %error, "webhook ledger attempt failed");
        }
        let outbound = store::get_outbound(&self.pool, id)
            .await
            .map_err(|_| AdapterError::Retryable {
                reason: "webhook_read_failed".to_string(),
                retry_after_secs: Some(5),
            })?
            .ok_or_else(|| AdapterError::Permanent {
                reason: "webhook_not_found".to_string(),
                http_status: None,
            })?;
        match outbound.status.as_str() {
            "delivered" => Ok(ProviderReceipt {
                provider_receipt_id: Some(id.to_string()),
                outcome: OutcomeClass::Accepted,
                http_status: outbound.last_status_code,
                response_excerpt: None,
                receipt_payload: Some(serde_json::json!({"status": outbound.status})),
            }),
            "dead" | "cancelled" => Err(AdapterError::Permanent {
                reason: outbound
                    .last_error
                    .unwrap_or_else(|| "webhook_dead".to_string()),
                http_status: outbound.last_status_code,
            }),
            "failed" | "pending" => Err(AdapterError::Retryable {
                reason: outbound
                    .last_error
                    .unwrap_or_else(|| "webhook_retry".to_string()),
                retry_after_secs: None,
            }),
            _ => Err(AdapterError::Ambiguous {
                reason: format!("webhook_status_{}", outbound.status),
                http_status: outbound.last_status_code,
            }),
        }
    }

    async fn execute_connector(
        &self,
        attempt: &SideEffectAttempt,
    ) -> std::result::Result<ProviderReceipt, AdapterError> {
        let Some(id) = self.ref_id(&attempt.payload_ref, "delivery_ref") else {
            return Err(AdapterError::Permanent {
                reason: "invalid_delivery_ref".to_string(),
                http_status: None,
            });
        };
        let lease = Uuid::now_v7();
        let until = chrono::Utc::now() + chrono::Duration::seconds(120);
        let claimed = {
            let mut tx = self.pool.begin().await.map_err(|_| AdapterError::Retryable {
                reason: "connector_claim_tx_failed".to_string(),
                retry_after_secs: Some(5),
            })?;
            let delivery = store::claim_delivery(&mut tx, id, lease, until)
                .await
                .map_err(|_| AdapterError::Retryable {
                    reason: "connector_claim_failed".to_string(),
                    retry_after_secs: Some(5),
                })?;
            tx.commit().await.map_err(|_| AdapterError::Retryable {
                reason: "connector_claim_commit_failed".to_string(),
                retry_after_secs: Some(5),
            })?;
            delivery
        };
        let Some(delivery) = claimed else {
            let current = store::get_delivery(&self.pool, id)
                .await
                .map_err(|_| AdapterError::Retryable {
                    reason: "connector_read_failed".to_string(),
                    retry_after_secs: Some(5),
                })?;
            return match current {
                Some(d) if matches!(d.status.as_str(), "delivered" | "partial") => {
                    Ok(ProviderReceipt {
                        provider_receipt_id: d.provider_ref.clone(),
                        outcome: OutcomeClass::Accepted,
                        http_status: d.last_status_code,
                        response_excerpt: None,
                        receipt_payload: Some(serde_json::json!({"status": d.status})),
                    })
                }
                Some(d) if d.status == "dead" => Err(AdapterError::Permanent {
                    reason: d.last_error.unwrap_or_else(|| "connector_dead".to_string()),
                    http_status: d.last_status_code,
                }),
                _ => Err(AdapterError::Retryable {
                    reason: "connector_not_claimable".to_string(),
                    retry_after_secs: Some(10),
                }),
            };
        };
        let job = store::JobRecord {
            job_id: Uuid::now_v7(),
            kind: "connector.deliver".to_string(),
            status: "processing".to_string(),
            payload: serde_json::json!({"delivery_id": id.to_string()}),
            dedupe_key: None,
            attempt: delivery.attempts.max(1),
            max_attempts: delivery.max_attempts,
            due_at: chrono::Utc::now(),
            last_error: None,
            created_at: chrono::Utc::now(),
            updated_at: chrono::Utc::now(),
        };
        if let Err(error) = super::runtime::process_delivery(
            &self.pool,
            &self.config,
            &job,
            Uuid::now_v7(),
            &delivery,
            super::http_client(),
        )
        .await
        {
            tracing::warn!(delivery_id = %id, %error, "connector ledger attempt failed");
        }
        let current = store::get_delivery(&self.pool, id)
            .await
            .map_err(|_| AdapterError::Retryable {
                reason: "connector_read_failed".to_string(),
                retry_after_secs: Some(5),
            })?
            .ok_or_else(|| AdapterError::Permanent {
                reason: "connector_delivery_not_found".to_string(),
                http_status: None,
            })?;
        match current.status.as_str() {
            "delivered" | "partial" => Ok(ProviderReceipt {
                provider_receipt_id: current.provider_ref.clone(),
                outcome: OutcomeClass::Accepted,
                http_status: current.last_status_code,
                response_excerpt: None,
                receipt_payload: Some(serde_json::json!({"status": current.status})),
            }),
            "failed" | "pending" => Err(AdapterError::Retryable {
                reason: current
                    .last_error
                    .unwrap_or_else(|| "connector_retry".to_string()),
                retry_after_secs: None,
            }),
            "dead" | "cancelled" => Err(AdapterError::Permanent {
                reason: current
                    .last_error
                    .unwrap_or_else(|| "connector_dead".to_string()),
                http_status: current.last_status_code,
            }),
            other => Err(AdapterError::Ambiguous {
                reason: format!("connector_status_{other}"),
                http_status: current.last_status_code,
            }),
        }
    }
}

async fn tick_provider(
    pool: &PgPool,
    cfg: &Config,
    provider: &str,
    allow_connectors: bool,
) -> Result<()> {
    let adapter = ConnectorSourceAdapter::new(
        pool.clone(),
        cfg.clone(),
        provider,
        allow_connectors,
    );
    let config = crate::integration::LedgerConfig::default();
    let context = crate::integration::DeploymentContext::default();
    crate::integration::tick(pool, &adapter, config, &context)
        .await
        .map_err(|error| EngineError::Internal(error.to_string()))?;
    Ok(())
}

/// Bridge and execute connector deliveries (connector worker path).
pub async fn tick_with_ledger(pool: &PgPool, cfg: &Config, max_jobs: usize) -> Result<()> {
    let _ = max_jobs;
    store::bridge_connector_and_webhooks(pool, 500).await?;
    let providers = store::pending_source_providers(pool).await?;
    for (kind, provider) in providers {
        if kind == "connector_operation" {
            tick_provider(pool, cfg, &provider, true).await?;
        }
    }
    Ok(())
}

/// Bridge and execute outbound webhook deliveries (delivery worker path).
pub async fn tick_webhooks_with_ledger(
    pool: &PgPool,
    cfg: &Config,
    max_jobs: usize,
) -> Result<()> {
    let _ = max_jobs;
    store::bridge_connector_and_webhooks(pool, 500).await?;
    let providers = store::pending_source_providers(pool).await?;
    for (kind, provider) in providers {
        if kind == "outbound_webhook" && provider == "webhook" {
            tick_provider(pool, cfg, &provider, false).await?;
        }
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn connector_ledger_flag_defaults_off_and_requires_exact_true() {
        assert!(!connector_ledger_enabled_from(|_| None));
        assert!(!connector_ledger_enabled_from(|key| {
            (key == "OPENENGAGE_CONNECTOR_LEDGER_ENABLED").then(|| "1".to_string())
        }));
        assert!(connector_ledger_enabled_from(|key| {
            (key == "OPENENGAGE_CONNECTOR_LEDGER_ENABLED").then(|| " true ".to_string())
        }));
    }
}
