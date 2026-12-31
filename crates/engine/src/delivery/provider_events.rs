use chrono::{DateTime, Utc};
use open_engage_contracts::Config;
use serde_json::{json, Value};
use sqlx::PgPool;

use open_engage_storage::delivery as store;

use crate::{EngineError, Result};

use super::*;

use super::dispatch::{enqueue_message_event, exit_runs_and_enqueue};
// ---------------------------------------------------------------------------
// Provider-event application (persist-first, applied in the same tx)
// ---------------------------------------------------------------------------

pub struct SesEventInput {
    pub provider_event_id: String,
    pub provider_message_id: Option<String>,
    pub event_type_raw: String,
    pub bounce_type: Option<String>,
    pub bounce_sub_type: Option<String>,
    pub recipients: Vec<String>,
    pub occurred_at: Option<DateTime<Utc>>,
    pub raw_sha256: [u8; 32],
    pub payload: Value,
}

pub struct TwilioEventInput {
    pub message_sid: String,
    pub status_raw: String,
    pub error_code: Option<String>,
    pub body: Option<String>,
    pub to: Option<String>,
    pub occurred_at: Option<DateTime<Utc>>,
    pub raw_sha256: [u8; 32],
    pub payload: Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderApplyOutcome {
    Applied,
    Duplicate,
    NotPersisted,
}

const SES_OPT_OUT_KEYWORDS: &[&str] = &["STOP", "STOPALL", "UNSUBSCRIBE", "CANCEL", "END", "QUIT"];

fn user_for_ses_recipient(cur: &Config, email: &str) -> Vec<u8> {
    hmac_hash(
        &cur.pii_hash_key,
        "email",
        &normalize_address("email", email),
    )
}

pub(crate) async fn apply_suppression_for_recipients(
    conn: &mut sqlx::PgConnection,
    cur: &Config,
    channel: &str,
    reason: &str,
    source: &str,
    recipients: &[String],
    ledger: Option<&store::LedgerRecord>,
) -> Result<()> {
    if let Some(l) = ledger {
        if let Some(hash) = &l.recipient_hash {
            store::upsert_suppression(
                conn,
                channel,
                hash,
                reason,
                source,
                &json!({}),
                Some(&l.user_id),
            )
            .await?;
            exit_runs_and_enqueue(conn, &l.user_id, "suppressed").await?;
            return Ok(());
        }
    }
    for recipient in recipients {
        let hash = if channel == "sms" {
            hmac_hash(
                &cur.pii_hash_key,
                "sms",
                &normalize_address("sms", recipient),
            )
        } else if channel == "email" {
            user_for_ses_recipient(cur, recipient)
        } else {
            hmac_hash(&cur.pii_hash_key, channel, recipient.trim())
        };
        let user_id = store::find_user_by_hash(&mut *conn, channel, &hash).await?;
        // The profile hash column equals this HMAC for email/phone, so a
        // lookup by computed hash finds the user; fall back to the hash.
        store::upsert_suppression(
            &mut *conn,
            channel,
            &hash,
            reason,
            source,
            &json!({}),
            user_id.as_deref(),
        )
        .await?;
        if let Some(uid) = user_id {
            exit_runs_and_enqueue(conn, &uid, "suppressed").await?;
        }
    }
    Ok(())
}

async fn ses_transition(
    tx: &mut sqlx::PgConnection,
    ledger: Option<&store::LedgerRecord>,
    from: &[&str],
    to: &str,
    reason: Option<&str>,
) -> Result<bool> {
    match ledger {
        Some(l) => {
            store::transition_ledger(tx, &l.message_id.clone(), from, to, reason, &json!({}))
                .await
                .map_err(EngineError::from)
        }
        None => Ok(false),
    }
}

async fn legacy_connection_id(
    conn: &mut sqlx::PgConnection,
    channel: &str,
    provider: &str,
) -> Result<Option<uuid::Uuid>> {
    let id: Option<uuid::Uuid> = sqlx::query_scalar(
        "SELECT connection_id FROM delivery.channel_connections \
         WHERE credential_source = 'environment' AND channel = $1 AND provider_key = $2 \
         ORDER BY created_at, connection_id LIMIT 1",
    )
    .bind(channel)
    .bind(provider)
    .fetch_optional(&mut *conn)
    .await
    .map_err(EngineError::from)?;
    Ok(id)
}

fn filter_ledger_for_connection(
    ledger: Option<store::LedgerRecord>,
    connection_id: Option<uuid::Uuid>,
) -> Option<store::LedgerRecord> {
    match ledger {
        Some(ledger) if ledger.connection_id.is_some() && ledger.connection_id != connection_id => {
            None
        }
        other => other,
    }
}

pub async fn apply_ses_event(
    pool: &PgPool,
    cur: &Config,
    ev: &SesEventInput,
) -> Result<ProviderApplyOutcome> {
    let raw_type = ev.event_type_raw.trim().to_lowercase();
    if raw_type == "send" || raw_type == "subscription" {
        return Ok(ProviderApplyOutcome::NotPersisted);
    }
    let (event_type, _ledger_status): (&str, ()) = match raw_type.as_str() {
        "delivery" => ("delivered", ()),
        "bounce" => ("bounced", ()),
        "complaint" => ("complained", ()),
        "reject" => ("failed", ()),
        "rendering failure" => ("failed", ()),
        "deliverydelay" => ("undelivered", ()),
        "delivery_delay" => ("undelivered", ()),
        "open" => ("opened", ()),
        "click" => ("clicked", ()),
        _ => ("failed", ()),
    };
    let mut tx = pool.begin().await.map_err(EngineError::from)?;
    let connection_id = legacy_connection_id(&mut tx, "email", "ses").await?;
    let ledger = match &ev.provider_message_id {
        Some(pid) => filter_ledger_for_connection(
            store::get_ledger_by_provider(&mut *tx, "ses", pid).await?,
            connection_id,
        ),
        None => None,
    };
    let recipient_hash = ledger
        .as_ref()
        .and_then(|l| l.recipient_hash.clone())
        .or_else(|| {
            ev.recipients
                .first()
                .map(|r| user_for_ses_recipient(cur, r))
        });
    let inserted = store::insert_scoped_provider_event(
        &mut tx,
        connection_id,
        "ses",
        &ev.provider_event_id,
        event_type,
        ledger.as_ref().map(|l| l.message_id.as_str()),
        ev.provider_message_id.as_deref(),
        recipient_hash.as_deref(),
        ev.occurred_at,
        &ev.payload,
        &ev.raw_sha256,
    )
    .await?;
    if !inserted {
        tx.commit().await.map_err(EngineError::from)?;
        return Ok(ProviderApplyOutcome::Duplicate);
    }
    // Apply mappings (first terminal wins via guarded transitions).
    let known = matches!(
        raw_type.as_str(),
        "delivery"
            | "bounce"
            | "complaint"
            | "reject"
            | "rendering failure"
            | "deliverydelay"
            | "delivery_delay"
            | "open"
            | "click"
    );
    if known {
        match raw_type.as_str() {
            "delivery" => {
                if ses_transition(
                    &mut tx,
                    ledger.as_ref(),
                    &["queued", "sending", "accepted", "reconciled"],
                    "delivered",
                    None,
                )
                .await?
                {
                    if let Some(l) = &ledger {
                        let mut l2 = l.clone();
                        l2.status_reason = None;
                        let _ = enqueue_message_event(
                            &mut tx,
                            "message.delivered",
                            &l2,
                            json!({
                                "delivered_at": Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string()
                            }),
                        )
                        .await;
                    }
                }
            }
            "bounce" => {
                let bounce_type = ev.bounce_type.clone().unwrap_or_default();
                if bounce_type.eq_ignore_ascii_case("Permanent") {
                    let done = ses_transition(
                        &mut tx,
                        ledger.as_ref(),
                        &["queued", "sending", "accepted", "delivered", "reconciled"],
                        "bounced",
                        Some("bounce"),
                    )
                    .await?;
                    if let Some(l) = &ledger {
                        let mut l2 = l.clone();
                        l2.status_reason = Some("bounce".into());
                        if done {
                            let _ = enqueue_message_event(&mut tx, "message.bounced", &l2, json!({
                                "bounce_type": bounce_type,
                                "bounce_subtype": ev.bounce_sub_type,
                                "bounced_at": Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
                            })).await;
                        }
                    }
                    apply_suppression_for_recipients(
                        &mut tx,
                        cur,
                        "email",
                        "bounce",
                        "provider",
                        &ev.recipients,
                        ledger.as_ref(),
                    )
                    .await?;
                } else {
                    // Transient / Undetermined: soft bounce -> failed.
                    let done = ses_transition(
                        &mut tx,
                        ledger.as_ref(),
                        &["queued", "sending", "accepted", "reconciled"],
                        "failed",
                        Some("soft_bounce"),
                    )
                    .await?;
                    if done {
                        if let Some(l) = &ledger {
                            let mut l2 = l.clone();
                            l2.status_reason = Some("soft_bounce".into());
                            let _ =
                                enqueue_message_event(&mut tx, "message.failed", &l2, json!({}))
                                    .await;
                        }
                    }
                }
            }
            "complaint" => {
                let done = ses_transition(
                    &mut tx,
                    ledger.as_ref(),
                    &["queued", "sending", "accepted", "delivered", "reconciled"],
                    "bounced",
                    Some("complaint"),
                )
                .await?;
                if done {
                    if let Some(l) = &ledger {
                        let mut l2 = l.clone();
                        l2.status_reason = Some("complaint".into());
                        let _ = enqueue_message_event(
                            &mut tx,
                            "message.bounced",
                            &l2,
                            json!({
                                "bounce_type": "Complaint",
                                "bounced_at": Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
                            }),
                        )
                        .await;
                    }
                }
                apply_suppression_for_recipients(
                    &mut tx,
                    cur,
                    "email",
                    "complaint",
                    "provider",
                    &ev.recipients,
                    ledger.as_ref(),
                )
                .await?;
            }
            "reject" => {
                if ses_transition(
                    &mut tx,
                    ledger.as_ref(),
                    &["queued", "sending", "accepted", "reconciled"],
                    "failed",
                    Some("provider_rejected"),
                )
                .await?
                {
                    if let Some(l) = &ledger {
                        let mut l2 = l.clone();
                        l2.status_reason = Some("provider_rejected".into());
                        let _ =
                            enqueue_message_event(&mut tx, "message.failed", &l2, json!({})).await;
                    }
                }
            }
            "rendering failure" => {
                if ses_transition(
                    &mut tx,
                    ledger.as_ref(),
                    &["queued", "sending", "accepted", "reconciled"],
                    "failed",
                    Some("template_render_error"),
                )
                .await?
                {
                    if let Some(l) = &ledger {
                        let mut l2 = l.clone();
                        l2.status_reason = Some("template_render_error".into());
                        let _ =
                            enqueue_message_event(&mut tx, "message.failed", &l2, json!({})).await;
                    }
                }
            }
            "open" => {
                let _ = ses_transition(&mut tx, ledger.as_ref(), &["delivered"], "opened", None)
                    .await?;
            }
            "click" => {
                let _ = ses_transition(
                    &mut tx,
                    ledger.as_ref(),
                    &["delivered", "opened"],
                    "clicked",
                    None,
                )
                .await?;
            }
            _ => {}
        }
    }
    store::mark_scoped_provider_event_processed(
        &mut tx,
        connection_id,
        "ses",
        &ev.provider_event_id,
        None,
    )
    .await?;
    tx.commit().await.map_err(EngineError::from)?;
    Ok(ProviderApplyOutcome::Applied)
}

pub async fn apply_twilio_event(
    pool: &PgPool,
    cur: &Config,
    ev: &TwilioEventInput,
) -> Result<ProviderApplyOutcome> {
    let status = ev.status_raw.trim().to_lowercase();
    let body_upper = ev
        .body
        .as_deref()
        .map(|b| b.trim().to_uppercase())
        .unwrap_or_default();
    // Inbound opt-out / opt-in keywords.
    if SES_OPT_OUT_KEYWORDS.contains(&body_upper.as_str()) && !body_upper.is_empty() {
        let mut tx = pool.begin().await.map_err(EngineError::from)?;
        let connection_id = legacy_connection_id(&mut tx, "sms", "twilio").await?;
        let ledger = filter_ledger_for_connection(
            store::get_ledger_by_provider(&mut *tx, "twilio", &ev.message_sid).await?,
            connection_id,
        );
        let event_id = format!("{}:unsubscribed:{body_upper}", ev.message_sid);
        let hash = ledger
            .as_ref()
            .and_then(|l| l.recipient_hash.clone())
            .or_else(|| {
                ev.to
                    .as_ref()
                    .map(|to| hmac_hash(&cur.pii_hash_key, "sms", to.trim()))
            });
        let inserted = store::insert_scoped_provider_event(
            &mut tx,
            connection_id,
            "twilio",
            &event_id,
            "unsubscribed",
            ledger.as_ref().map(|l| l.message_id.as_str()),
            Some(&ev.message_sid),
            hash.as_deref(),
            ev.occurred_at,
            &ev.payload,
            &ev.raw_sha256,
        )
        .await?;
        if inserted {
            apply_suppression_for_recipients(
                &mut tx,
                cur,
                "sms",
                "twilio_opt_out",
                "provider",
                ev.to
                    .as_ref()
                    .map(|t| vec![t.clone()])
                    .unwrap_or_default()
                    .as_slice(),
                ledger.as_ref(),
            )
            .await?;
            store::mark_scoped_provider_event_processed(
                &mut tx,
                connection_id,
                "twilio",
                &event_id,
                None,
            )
            .await?;
        }
        tx.commit().await.map_err(EngineError::from)?;
        return Ok(if inserted {
            ProviderApplyOutcome::Applied
        } else {
            ProviderApplyOutcome::Duplicate
        });
    }
    if body_upper == "START" || body_upper == "UNSTOP" {
        let mut tx = pool.begin().await.map_err(EngineError::from)?;
        let connection_id = legacy_connection_id(&mut tx, "sms", "twilio").await?;
        let ledger = filter_ledger_for_connection(
            store::get_ledger_by_provider(&mut *tx, "twilio", &ev.message_sid).await?,
            connection_id,
        );
        let mut candidates: Vec<Vec<u8>> = Vec::new();
        if let Some(l) = &ledger {
            if let Some(h) = &l.recipient_hash {
                candidates.push(h.clone());
            }
        }
        if let Some(to) = &ev.to {
            candidates.push(hmac_hash(&cur.pii_hash_key, "sms", to.trim()));
        }
        for hash in &candidates {
            let _ =
                store::delete_suppression_reason(&mut tx, "sms", hash, "twilio_opt_out").await?;
            let _ =
                store::delete_suppression_reason(&mut tx, "sms", hash, "provider_opt_out").await?;
        }
        store::insert_audit(
            &mut tx,
            "suppression.deleted",
            "system",
            None,
            Some("user"),
            ledger.as_ref().map(|l| l.user_id.as_str()),
            &json!({ "channel": "sms", "reasons": ["twilio_opt_out", "provider_opt_out"] }),
        )
        .await?;
        tx.commit().await.map_err(EngineError::from)?;
        return Ok(ProviderApplyOutcome::NotPersisted);
    }
    match status.as_str() {
        "accepted" | "scheduled" | "queued" | "read" => {
            return Ok(ProviderApplyOutcome::NotPersisted)
        }
        "sent" => {
            let mut tx = pool.begin().await.map_err(EngineError::from)?;
            let connection_id = legacy_connection_id(&mut tx, "sms", "twilio").await?;
            let ledger = filter_ledger_for_connection(
                store::get_ledger_by_provider(&mut *tx, "twilio", &ev.message_sid).await?,
                connection_id,
            );
            let event_id = format!("{}:{}", ev.message_sid, ev.status_raw);
            let inserted = store::insert_scoped_provider_event(
                &mut tx,
                connection_id,
                "twilio",
                &event_id,
                "delivered",
                ledger.as_ref().map(|l| l.message_id.as_str()),
                Some(&ev.message_sid),
                ledger.as_ref().and_then(|l| l.recipient_hash.as_deref()),
                ev.occurred_at,
                &ev.payload,
                &ev.raw_sha256,
            )
            .await?;
            if !inserted {
                tx.commit().await.map_err(EngineError::from)?;
                return Ok(ProviderApplyOutcome::Duplicate);
            }
            if let Some(l) = &ledger {
                let done = store::transition_ledger(
                    &mut tx,
                    &l.message_id.clone(),
                    &["queued", "sending", "reconciled"],
                    "accepted",
                    None,
                    &json!({}),
                )
                .await?;
                if done {
                    let mut l2 = l.clone();
                    l2.status_reason = None;
                    let _ = enqueue_message_event(&mut tx, "message.sent", &l2, json!({})).await;
                }
            }
            store::mark_scoped_provider_event_processed(
                &mut tx,
                connection_id,
                "twilio",
                &event_id,
                None,
            )
            .await?;
            tx.commit().await.map_err(EngineError::from)?;
            return Ok(ProviderApplyOutcome::Applied);
        }
        _ => {}
    }
    let (event_type, to_status, reason): (&str, &str, Option<&str>) = match status.as_str() {
        "delivered" => ("delivered", "delivered", None),
        "undelivered" => ("undelivered", "failed", Some("provider_undelivered")),
        "failed" => ("failed", "failed", Some("provider_failed")),
        "canceled" => ("failed", "failed", Some("provider_cancelled")),
        "partially_delivered" => ("failed", "failed", Some("provider_partially_delivered")),
        _ => ("failed", "failed", None),
    };
    let known = matches!(
        status.as_str(),
        "delivered" | "undelivered" | "failed" | "canceled" | "partially_delivered"
    );
    let provider_event_id = format!("{}:{}", ev.message_sid, ev.status_raw);
    let mut tx = pool.begin().await.map_err(EngineError::from)?;
    let connection_id = legacy_connection_id(&mut tx, "sms", "twilio").await?;
    let ledger = filter_ledger_for_connection(
        store::get_ledger_by_provider(&mut *tx, "twilio", &ev.message_sid).await?,
        connection_id,
    );
    let mut meta = json!({});
    if let Some(code) = &ev.error_code {
        meta = json!({ "twilio_error_code": code });
    }
    let inserted = store::insert_scoped_provider_event(
        &mut tx,
        connection_id,
        "twilio",
        &provider_event_id,
        event_type,
        ledger.as_ref().map(|l| l.message_id.as_str()),
        Some(&ev.message_sid),
        ledger
            .as_ref()
            .and_then(|l| l.recipient_hash.clone())
            .as_deref(),
        ev.occurred_at,
        &ev.payload,
        &ev.raw_sha256,
    )
    .await?;
    if !inserted {
        tx.commit().await.map_err(EngineError::from)?;
        return Ok(ProviderApplyOutcome::Duplicate);
    }
    if known {
        if let Some(l) = &ledger {
            let from: &[&str] = if to_status == "delivered" {
                &["queued", "sending", "accepted", "reconciled"]
            } else {
                &["queued", "sending", "accepted", "delivered", "reconciled"]
            };
            let done = store::transition_ledger(
                &mut tx,
                &l.message_id.clone(),
                from,
                to_status,
                reason,
                &meta,
            )
            .await?;
            if done {
                let mut l2 = l.clone();
                l2.status_reason = reason.map(|s| s.to_string());
                let outbound_type = if to_status == "delivered" {
                    "message.delivered"
                } else {
                    "message.failed"
                };
                let extra = if to_status == "delivered" {
                    json!({ "delivered_at": Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string() })
                } else {
                    json!({})
                };
                let _ = enqueue_message_event(&mut tx, outbound_type, &l2, extra).await;
            }
        }
    }
    store::mark_scoped_provider_event_processed(
        &mut tx,
        connection_id,
        "twilio",
        &provider_event_id,
        None,
    )
    .await?;
    tx.commit().await.map_err(EngineError::from)?;
    Ok(ProviderApplyOutcome::Applied)
}
