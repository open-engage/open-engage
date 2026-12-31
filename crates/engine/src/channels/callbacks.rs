//! Generic provider callback service: resolve connection/provider, verify
//! before any DB write, parse normalized events, persist scoped provider
//! events with dedupe and apply ledger/suppression/message side effects.

use chrono::{DateTime, Utc};
use open_engage_connectors::channels::credentials::strip_secret_fields;
use open_engage_connectors::channels::env_credentials::resolve_environment_credentials_from_process;
use open_engage_connectors::channels::http::shared_client;
use open_engage_connectors::channels::{
    NormalizedEvent, ProviderContext, ProviderError, ProviderRegistry, RawCallback,
};
use open_engage_contracts::Config;
use open_engage_storage::channels as cstore;
use open_engage_storage::channels::ChannelConnection;
use open_engage_storage::delivery as store;
use open_engage_storage::StorageError;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use uuid::Uuid;

use crate::delivery::{apply_suppression_for_recipients, enqueue_message_event, public_base_url};
use crate::{EngineError, Result};

use super::router::safe_health_detail;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallbackOutcome {
    Applied { events: usize },
    Duplicate,
}

#[derive(Debug, thiserror::Error)]
pub enum CallbackError {
    #[error("connection not found")]
    ConnectionNotFound { connection_id: Uuid },
    #[error("unknown provider")]
    UnknownProvider { provider: String },
    #[error("provider mismatch")]
    ProviderMismatch { provider: String },
    #[error("provider config invalid")]
    Config { detail: String },
    #[error("callback verification failed")]
    Verification { detail: String },
    #[error("invalid callback payload")]
    Parse { detail: String },
    #[error("storage unavailable")]
    Storage { detail: String },
    #[error("callback apply failed")]
    Engine { detail: String },
}

impl CallbackError {
    pub fn code(&self) -> &'static str {
        match self {
            CallbackError::ConnectionNotFound { .. } => "connection_not_found",
            CallbackError::UnknownProvider { .. } => "invalid_provider",
            CallbackError::ProviderMismatch { .. } => "callback_provider_mismatch",
            CallbackError::Config { .. } => "provider_config_invalid",
            CallbackError::Verification { .. } => "callback_signature_invalid",
            CallbackError::Parse { .. } => "invalid_callback_payload",
            CallbackError::Storage { .. } => "storage_unavailable",
            CallbackError::Engine { .. } => "callback_apply_failed",
        }
    }

    pub fn http_status(&self) -> u16 {
        match self {
            CallbackError::ConnectionNotFound { .. } => 404,
            CallbackError::UnknownProvider { .. } => 404,
            CallbackError::ProviderMismatch { .. } => 400,
            CallbackError::Config { .. } => 503,
            CallbackError::Verification { .. } => 401,
            CallbackError::Parse { .. } => 400,
            CallbackError::Storage { .. } => 503,
            CallbackError::Engine { .. } => 503,
        }
    }
}

fn map_storage_error(error: StorageError, credentials: &Value) -> CallbackError {
    CallbackError::Storage {
        detail: safe_health_detail(&error.to_string(), credentials),
    }
}

fn map_engine_error(error: EngineError, credentials: &Value) -> CallbackError {
    let detail = safe_health_detail(&error.to_string(), credentials);
    match error {
        EngineError::Storage(_) => CallbackError::Storage { detail },
        _ => CallbackError::Engine { detail },
    }
}

fn map_verify_error(error: ProviderError, credentials: &Value) -> CallbackError {
    let detail = safe_health_detail(&error.to_string(), credentials);
    match error {
        ProviderError::Config(_) | ProviderError::AuthExpired(_) => {
            CallbackError::Config { detail }
        }
        ProviderError::Permanent { reason, .. } if reason == "invalid_callback_payload" => {
            CallbackError::Parse { detail }
        }
        ProviderError::Permanent { .. } => CallbackError::Verification { detail },
        _ => CallbackError::Engine { detail },
    }
}

fn map_parse_error(error: ProviderError, credentials: &Value) -> CallbackError {
    let detail = safe_health_detail(&error.to_string(), credentials);
    match error {
        ProviderError::Permanent { .. } => CallbackError::Parse { detail },
        ProviderError::Config(_) | ProviderError::AuthExpired(_) => {
            CallbackError::Config { detail }
        }
        _ => CallbackError::Engine { detail },
    }
}

fn persisted_event_type(raw: &str) -> &str {
    match raw {
        "opt_out" | "opt_in" => "unsubscribed",
        "sent" | "queued" | "accepted" | "scheduled" | "subscription_confirmation" | "unknown" => {
            "delivered"
        }
        other => other,
    }
}

fn event_recipients(ev: &NormalizedEvent) -> Vec<String> {
    if !ev.recipients.is_empty() {
        return ev.recipients.clone();
    }
    ev.recipient.clone().into_iter().collect()
}

fn recipient_hash(cfg: &Config, channel: &str, recipient: &str) -> Vec<u8> {
    match channel {
        "email" => crate::crypto::hmac_sha256(
            &cfg.pii_hash_key,
            format!("email|{}", crate::security::normalize_email(recipient)).as_bytes(),
        ),
        "sms" => crate::crypto::hmac_sha256(
            &cfg.pii_hash_key,
            format!("sms|{}", crate::security::normalize_phone(recipient.trim())).as_bytes(),
        ),
        other => crate::crypto::hmac_sha256(
            &cfg.pii_hash_key,
            format!("{other}|{}", recipient.trim()).as_bytes(),
        ),
    }
}

fn sanitized_event_payload(ev: &NormalizedEvent) -> Value {
    json!({
        "provider_event_id": ev.provider_event_id,
        "event_type": ev.event_type,
        "provider_message_id": ev.provider_message_id,
        "occurred_at": ev.occurred_at,
        "error_code": ev.error_code,
        "raw_type": ev.raw_type,
        "metadata": strip_secret_fields(&ev.metadata),
    })
}

async fn lookup_ledger(
    tx: &mut sqlx::PgConnection,
    provider_key: &str,
    provider_message_id: Option<&str>,
    connection_id: Uuid,
) -> Result<Option<store::LedgerRecord>> {
    let Some(pid) = provider_message_id else {
        return Ok(None);
    };
    let ledger = store::get_ledger_by_provider(&mut *tx, provider_key, pid).await?;
    Ok(match ledger {
        Some(ledger)
            if ledger.connection_id.is_some() && ledger.connection_id != Some(connection_id) =>
        {
            None
        }
        other => other,
    })
}

async fn transition_ledger(
    tx: &mut sqlx::PgConnection,
    ledger: Option<&store::LedgerRecord>,
    from: &[&str],
    to: &str,
    reason: Option<&str>,
) -> Result<bool> {
    match ledger {
        Some(ledger) => {
            store::transition_ledger(&mut *tx, &ledger.message_id, from, to, reason, &json!({}))
                .await
                .map_err(EngineError::from)
        }
        None => Ok(false),
    }
}

async fn emit_message_event(
    tx: &mut sqlx::PgConnection,
    event_type: &str,
    ledger: Option<&store::LedgerRecord>,
    reason: Option<&str>,
    extra: Value,
) -> Result<()> {
    let Some(ledger) = ledger else {
        return Ok(());
    };
    let mut fresh = ledger.clone();
    fresh.status_reason = reason.map(str::to_string);
    enqueue_message_event(tx, event_type, &fresh, extra).await
}

async fn apply_normalized_event(
    tx: &mut sqlx::PgConnection,
    cfg: &Config,
    connection: &ChannelConnection,
    ev: &NormalizedEvent,
    ledger: Option<&store::LedgerRecord>,
) -> Result<()> {
    let raw = ev.event_type.trim().to_ascii_lowercase();
    let channel = connection.channel.as_str();
    let recipients = event_recipients(ev);
    match raw.as_str() {
        "opt_out" => {
            apply_suppression_for_recipients(
                tx,
                cfg,
                channel,
                "provider_opt_out",
                "provider",
                &recipients,
                ledger,
            )
            .await?;
        }
        "opt_in" => {
            let mut hashes: Vec<Vec<u8>> = Vec::new();
            if let Some(hash) = ledger.and_then(|l| l.recipient_hash.clone()) {
                hashes.push(hash);
            }
            for recipient in &recipients {
                let hash = recipient_hash(cfg, channel, recipient);
                if !hashes.contains(&hash) {
                    hashes.push(hash);
                }
            }
            for hash in &hashes {
                let _ =
                    store::delete_suppression_reason(tx, channel, hash, "provider_opt_out").await?;
                let _ =
                    store::delete_suppression_reason(tx, channel, hash, "twilio_opt_out").await?;
            }
            let _ = store::insert_audit(
                tx,
                "suppression.deleted",
                "system",
                None,
                Some("user"),
                ledger.map(|l| l.user_id.as_str()),
                &json!({
                    "channel": channel,
                    "reasons": ["provider_opt_out", "twilio_opt_out"],
                }),
            )
            .await?;
        }
        "sent" => {
            if transition_ledger(
                tx,
                ledger,
                &["queued", "sending", "reconciled"],
                "accepted",
                None,
            )
            .await?
            {
                emit_message_event(tx, "message.sent", ledger, None, json!({})).await?;
            }
        }
        "delivered" => {
            if transition_ledger(
                tx,
                ledger,
                &["queued", "sending", "accepted", "reconciled"],
                "delivered",
                None,
            )
            .await?
            {
                emit_message_event(
                    tx,
                    "message.delivered",
                    ledger,
                    None,
                    json!({
                        "delivered_at": Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string()
                    }),
                )
                .await?;
            }
        }
        "bounced" => {
            let bounce_type = ev
                .metadata
                .get("bounce_type")
                .and_then(Value::as_str)
                .map(str::to_string);
            let bounce_sub_type = ev
                .metadata
                .get("bounce_sub_type")
                .or_else(|| ev.metadata.get("bounce_subtype"))
                .and_then(Value::as_str)
                .map(str::to_string);
            match bounce_type {
                Some(kind) if kind.eq_ignore_ascii_case("Permanent") => {
                    if transition_ledger(
                        tx,
                        ledger,
                        &["queued", "sending", "accepted", "delivered", "reconciled"],
                        "bounced",
                        Some("bounce"),
                    )
                    .await?
                    {
                        emit_message_event(
                            tx,
                            "message.bounced",
                            ledger,
                            Some("bounce"),
                            json!({
                                "bounce_type": kind,
                                "bounce_subtype": bounce_sub_type,
                                "bounced_at": Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
                            }),
                        )
                        .await?;
                    }
                    apply_suppression_for_recipients(
                        tx,
                        cfg,
                        channel,
                        "bounce",
                        "provider",
                        &recipients,
                        ledger,
                    )
                    .await?;
                }
                Some(_kind) => {
                    if transition_ledger(
                        tx,
                        ledger,
                        &["queued", "sending", "accepted", "reconciled"],
                        "failed",
                        Some("soft_bounce"),
                    )
                    .await?
                    {
                        emit_message_event(
                            tx,
                            "message.failed",
                            ledger,
                            Some("soft_bounce"),
                            json!({}),
                        )
                        .await?;
                    }
                }
                None => {
                    if transition_ledger(
                        tx,
                        ledger,
                        &["queued", "sending", "accepted", "delivered", "reconciled"],
                        "bounced",
                        Some("bounce"),
                    )
                    .await?
                    {
                        emit_message_event(
                            tx,
                            "message.bounced",
                            ledger,
                            Some("bounce"),
                            json!({
                                "bounced_at": Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string()
                            }),
                        )
                        .await?;
                    }
                }
            }
        }
        "complained" => {
            if transition_ledger(
                tx,
                ledger,
                &["queued", "sending", "accepted", "delivered", "reconciled"],
                "bounced",
                Some("complaint"),
            )
            .await?
            {
                emit_message_event(
                    tx,
                    "message.bounced",
                    ledger,
                    Some("complaint"),
                    json!({
                        "bounce_type": "Complaint",
                        "bounced_at": Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
                    }),
                )
                .await?;
            }
            apply_suppression_for_recipients(
                tx,
                cfg,
                channel,
                "complaint",
                "provider",
                &recipients,
                ledger,
            )
            .await?;
        }
        "failed" => {
            let raw_type = ev
                .raw_type
                .as_deref()
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase();
            let reason = match raw_type.as_str() {
                "reject" => "provider_rejected",
                "rendering failure" | "rendering_failure" => "template_render_error",
                _ => "provider_failed",
            };
            if transition_ledger(
                tx,
                ledger,
                &["queued", "sending", "accepted", "reconciled"],
                "failed",
                Some(reason),
            )
            .await?
            {
                emit_message_event(tx, "message.failed", ledger, Some(reason), json!({})).await?;
            }
        }
        "undelivered" => {
            if transition_ledger(
                tx,
                ledger,
                &["queued", "sending", "accepted", "reconciled"],
                "failed",
                Some("provider_undelivered"),
            )
            .await?
            {
                emit_message_event(
                    tx,
                    "message.failed",
                    ledger,
                    Some("provider_undelivered"),
                    json!({}),
                )
                .await?;
            }
        }
        "opened" => {
            let _ = transition_ledger(tx, ledger, &["delivered"], "opened", None).await?;
        }
        "clicked" => {
            let _ =
                transition_ledger(tx, ledger, &["delivered", "opened"], "clicked", None).await?;
        }
        _ => {}
    }
    Ok(())
}

async fn resolve_credentials(
    pool: &PgPool,
    cfg: &Config,
    connection: &ChannelConnection,
) -> std::result::Result<Value, CallbackError> {
    match connection.credential_source.as_str() {
        "database" => {
            let runtime = cstore::load_channel_connection_runtime_config(
                pool,
                &cfg.master_key,
                connection.connection_id,
            )
            .await
            .map_err(|error| match error {
                StorageError::NotFound(_) => CallbackError::ConnectionNotFound {
                    connection_id: connection.connection_id,
                },
                other => map_storage_error(other, &json!({})),
            })?;
            runtime.credentials.ok_or_else(|| CallbackError::Config {
                detail: "connection credentials are not available".into(),
            })
        }
        "environment" => resolve_environment_credentials_from_process(
            &connection.provider_key,
            connection.channel,
            &connection.public_config,
        )
        .map_err(|error| CallbackError::Config {
            detail: safe_health_detail(&error.to_string(), &json!({})),
        }),
        _ => Ok(json!({})),
    }
}

async fn apply_for_connection(
    pool: &PgPool,
    cfg: &Config,
    registry: &ProviderRegistry,
    expected_provider: Option<&str>,
    connection_id: Uuid,
    raw: &RawCallback,
) -> std::result::Result<CallbackOutcome, CallbackError> {
    let connection = cstore::get_channel_connection(pool, connection_id)
        .await
        .map_err(|error| map_storage_error(error, &json!({})))?
        .ok_or(CallbackError::ConnectionNotFound { connection_id })?;
    let advertise = registry.resolve(
        &connection.provider_key,
        connection.channel,
        &connection.public_config,
    );
    let adapter = advertise.map_err(|error| match error {
        ProviderError::Config(message)
            if message.to_ascii_lowercase().contains("unknown provider") =>
        {
            CallbackError::UnknownProvider {
                provider: connection.provider_key.clone(),
            }
        }
        other => CallbackError::Config {
            detail: safe_health_detail(&other.to_string(), &json!({})),
        },
    })?;
    let manifest = adapter.manifest();
    if let Some(expected) = expected_provider {
        let effective = registry
            .effective_key(&connection.provider_key, &connection.public_config)
            .unwrap_or(&connection.provider_key);
        if expected != connection.provider_key
            && expected != effective
            && expected != manifest.provider_key
        {
            return Err(CallbackError::ProviderMismatch {
                provider: expected.to_string(),
            });
        }
    }
    let credentials = resolve_credentials(pool, cfg, &connection).await?;
    adapter
        .validate_config(&connection.public_config, &credentials)
        .map_err(|error| CallbackError::Config {
            detail: safe_health_detail(&error.to_string(), &credentials),
        })?;
    let client = shared_client().map_err(|error| CallbackError::Config {
        detail: safe_health_detail(&error.to_string(), &credentials),
    })?;
    let ctx = ProviderContext::new(
        &client,
        connection.connection_id,
        connection.channel,
        &connection.provider_key,
        &credentials,
        &connection.public_config,
        public_base_url(),
    );
    let auth = adapter
        .verify_callback(&ctx, raw)
        .await
        .map_err(|error| map_verify_error(error, &credentials))?;
    if !auth.verified {
        return Err(CallbackError::Verification {
            detail: "callback verification failed".into(),
        });
    }
    let events = adapter
        .parse_callback(&ctx, raw)
        .map_err(|error| map_parse_error(error, &credentials))?;
    if events.is_empty() {
        return Ok(CallbackOutcome::Applied { events: 0 });
    }
    let raw_sha256: [u8; 32] = Sha256::digest(&raw.body).into();
    let mut tx = pool
        .begin()
        .await
        .map_err(|error| map_storage_error(StorageError::from(error), &credentials))?;
    let mut inserted_count = 0usize;
    for ev in &events {
        let ledger = lookup_ledger(
            &mut tx,
            &connection.provider_key,
            ev.provider_message_id.as_deref(),
            connection.connection_id,
        )
        .await
        .map_err(|error| map_engine_error(error, &credentials))?;
        let recipient_hash = ledger
            .as_ref()
            .and_then(|l| l.recipient_hash.clone())
            .or_else(|| {
                let recipient = ev
                    .recipient
                    .as_deref()
                    .or_else(|| ev.recipients.first().map(String::as_str))?;
                Some(recipient_hash(cfg, connection.channel.as_str(), recipient))
            });
        let occurred_at = ev
            .occurred_at
            .as_deref()
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|dt| dt.with_timezone(&Utc));
        let payload = sanitized_event_payload(ev);
        let event_type = ev.event_type.trim().to_ascii_lowercase();
        let persisted_type = persisted_event_type(&event_type);
        let inserted = store::insert_scoped_provider_event(
            &mut tx,
            Some(connection.connection_id),
            &connection.provider_key,
            &ev.provider_event_id,
            persisted_type,
            ledger.as_ref().map(|l| l.message_id.as_str()),
            ev.provider_message_id.as_deref(),
            recipient_hash.as_deref(),
            occurred_at,
            &payload,
            &raw_sha256,
        )
        .await
        .map_err(|error| map_engine_error(EngineError::from(error), &credentials))?;
        if !inserted {
            continue;
        }
        inserted_count += 1;
        apply_normalized_event(&mut tx, cfg, &connection, ev, ledger.as_ref())
            .await
            .map_err(|error| map_engine_error(error, &credentials))?;
        store::mark_scoped_provider_event_processed(
            &mut tx,
            Some(connection.connection_id),
            &connection.provider_key,
            &ev.provider_event_id,
            None,
        )
        .await
        .map_err(|error| map_engine_error(EngineError::from(error), &credentials))?;
    }
    tx.commit()
        .await
        .map_err(|error| map_storage_error(StorageError::from(error), &credentials))?;
    if inserted_count == 0 {
        Ok(CallbackOutcome::Duplicate)
    } else {
        Ok(CallbackOutcome::Applied {
            events: inserted_count,
        })
    }
}

/// Apply a callback scoped by connection id.
pub async fn apply_callback(
    pool: &PgPool,
    cfg: &Config,
    registry: &ProviderRegistry,
    connection_id: Uuid,
    raw: &RawCallback,
) -> std::result::Result<CallbackOutcome, CallbackError> {
    apply_for_connection(pool, cfg, registry, None, connection_id, raw).await
}

/// Apply a callback when the route names the expected provider key, which
/// must match the connection's stored/effective/manifest provider.
pub async fn apply_provider_callback(
    pool: &PgPool,
    cfg: &Config,
    registry: &ProviderRegistry,
    provider_key: &str,
    connection_id: Uuid,
    raw: &RawCallback,
) -> std::result::Result<CallbackOutcome, CallbackError> {
    apply_for_connection(pool, cfg, registry, Some(provider_key), connection_id, raw).await
}
