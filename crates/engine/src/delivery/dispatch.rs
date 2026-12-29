use chrono::{DateTime, Utc};
use open_engage_contracts::Config;
use serde_json::{json, Value};
use sqlx::PgPool;
use uuid::Uuid;

use open_engage_storage::delivery as store;
use open_engage_storage::workflows as wstore;

use crate::{EngineError, Result};

use super::*;

use super::adapters::*;
use super::policy::{gate_and_claim, jitter_frac, GateOutcome};
use super::template::render_template;
// ---------------------------------------------------------------------------
// Recipient resolution
// ---------------------------------------------------------------------------

async fn profile_vault_value(pool: &PgPool, cur: &Config, user_id: &str) -> Option<Value> {
    // Canonical 04 §4.2 envelope via crate::security (KDL-held key_secret).
    if let Ok(kdl) = crate::security::kdl_pool(pool, cur).await {
        if let Ok(v) = crate::security::decrypt_pii(pool, &kdl, cur, user_id).await {
            return Some(v);
        }
    }
    // Legacy fallback: rows written by the pre-migration direct format
    // (greenfield installs have none; kept so older fixtures still read).
    let (ct, nonce, tag) = store::pii_vault(pool, user_id).await.ok().flatten()?;
    decrypt_pii_vault(&cur.master_key, &ct, &nonce, &tag)
}

/// Resolve (address, profile email/phone hash) for a user+channel.
async fn resolve_recipient(
    pool: &PgPool,
    cur: &Config,
    user_id: &str,
    channel: &str,
    ledger: &store::LedgerRecord,
) -> (Option<String>, Option<Vec<u8>>) {
    let info = store::profile_info(pool, user_id).await.ok();
    let profile_hash = match (channel, &info) {
        ("email", Some(i)) => i.email_hash.clone(),
        ("sms", Some(i)) => i.phone_hash.clone(),
        _ => None,
    };
    let hash = profile_hash
        .clone()
        .or_else(|| ledger.recipient_hash.clone());
    // Vault first, then attributes fallbacks (see encrypt_pii_vault note).
    let vault = profile_vault_value(pool, cur, user_id).await;
    let key = if channel == "email" { "email" } else { "phone" };
    let address = vault
        .as_ref()
        .and_then(|v| v.get(key))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .or_else(|| {
            info.as_ref().and_then(|i| {
                i.attributes
                    .get(key)
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string())
            })
        });
    let resolved_hash = match (hash, &address) {
        (Some(h), _) => Some(h),
        (None, Some(addr)) => Some(recipient_hash_for(cur, channel, user_id, None, Some(addr))),
        (None, None) => None,
    };
    (address, resolved_hash)
}

async fn run_context(pool: &PgPool, run_id: Option<Uuid>) -> Value {
    let Some(run_id) = run_id else {
        return json!({});
    };
    let row: Option<(Value,)> =
        sqlx::query_as("SELECT context FROM journeys.journey_runs WHERE run_id=$1")
            .bind(run_id)
            .fetch_optional(pool)
            .await
            .ok()
            .flatten();
    row.map(|r| r.0).unwrap_or_else(|| json!({}))
}

pub(super) async fn enqueue_message_event(
    conn: &mut sqlx::PgConnection,
    event_type: &str,
    ledger: &store::LedgerRecord,
    extra: Value,
) -> Result<()> {
    let mut data = json!({
        "message_id": ledger.message_id,
        "user_id": ledger.user_id,
        "channel": ledger.channel,
        "provider": ledger.provider,
        "provider_message_id": ledger.provider_message_id,
    });
    if let Some(obj) = data.as_object_mut() {
        if let Some(extra_obj) = extra.as_object() {
            for (k, v) in extra_obj {
                obj.insert(k.clone(), v.clone());
            }
        }
        if event_type == "message.sent" {
            obj.insert(
                "sent_at".into(),
                json!(Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string()),
            );
        }
        if event_type == "message.failed" {
            obj.insert(
                "failed_at".into(),
                json!(Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string()),
            );
            obj.insert("status_reason".into(), json!(ledger.status_reason.clone()));
        }
    }
    let payload = store::outbound_envelope(event_type, Utc::now(), data);
    store::enqueue_outbound_for_event(
        conn,
        event_type,
        Some(&ledger.user_id),
        &format!("{event_type}:{}", ledger.message_id),
        &payload,
    )
    .await?;
    Ok(())
}

/// Exit all open runs for a user (unsubscribe / suppression paths).
pub async fn exit_user_runs(pool: &PgPool, user_id: &str, reason: &str) -> Result<usize> {
    let mut tx = pool.begin().await.map_err(EngineError::from)?;
    let runs = exit_runs_and_enqueue(&mut tx, user_id, reason).await?;
    let count = runs.len();
    tx.commit().await.map_err(EngineError::from)?;
    Ok(count)
}

pub(super) async fn exit_runs_and_enqueue(
    conn: &mut sqlx::PgConnection,
    user_id: &str,
    reason: &str,
) -> Result<Vec<(Uuid, Uuid, i32)>> {
    let runs = store::exit_open_runs(conn, user_id, reason).await?;
    for (run_id, journey_id, version) in &runs {
        let payload = store::outbound_envelope(
            "journey.exited",
            Utc::now(),
            json!({
                "journey_id": journey_id.to_string(),
                "version": version,
                "run_id": run_id.to_string(),
                "user_id": user_id,
                "reason": reason,
                "exited_at": Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            }),
        );
        store::enqueue_outbound_for_event(
            conn,
            "journey.exited",
            Some(user_id),
            &format!("journey.exited:{run_id}:v{version}"),
            &payload,
        )
        .await?;
    }
    Ok(runs)
}

// ---------------------------------------------------------------------------
// Send job processing
// ---------------------------------------------------------------------------

async fn extend_sending_lease(
    conn: &mut sqlx::PgConnection,
    message_id: &str,
    lease_id: Uuid,
    lease_until: DateTime<Utc>,
    reason: &str,
    metadata_merge: &Value,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE delivery.send_ledger \
         SET lease_until=$3, status_reason=$4, metadata=metadata || $5::jsonb, updated_at=clock_timestamp() \
         WHERE message_id=$1 AND lease_id=$2 AND status='sending'",
    )
    .bind(message_id)
    .bind(lease_id)
    .bind(lease_until)
    .bind(reason)
    .bind(metadata_merge)
    .execute(&mut *conn)
    .await
    .map_err(EngineError::from)?;
    Ok(res.rows_affected() == 1)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn process_send_job(
    pool: &PgPool,
    cur: &Config,
    job: &store::JobRecord,
    job_lease: Uuid,
    email_adapter: &dyn ChannelAdapter,
    sms_adapter: &dyn ChannelAdapter,
) -> Result<()> {
    let message_id = job
        .payload
        .get("message_id")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    if message_id.is_empty() {
        let mut tx = pool.begin().await.map_err(EngineError::from)?;
        let _ = store::complete_job(
            &mut tx,
            job.job_id,
            job_lease,
            &json!({"error": "missing_message_id"}),
        )
        .await;
        let _ = tx.commit().await;
        return Ok(());
    }
    let ledger_lease = Uuid::now_v7();
    let ledger_lease_until = Utc::now() + chrono::Duration::seconds(180);
    // Claim transaction (gate + counters + sending lease).
    let outcome = {
        let mut tx = pool.begin().await.map_err(EngineError::from)?;
        let out = gate_and_claim(&mut tx, cur, &message_id, ledger_lease, ledger_lease_until).await;
        match out {
            Ok(outcome) => {
                tx.commit().await.map_err(EngineError::from)?;
                outcome
            }
            Err(e) => {
                let _ = tx.rollback().await;
                return Err(e);
            }
        }
    };
    match outcome {
        GateOutcome::NotFound | GateOutcome::Terminal => {
            let mut tx = pool.begin().await.map_err(EngineError::from)?;
            let _ = store::complete_job(&mut tx, job.job_id, job_lease, &json!({"skipped": true}))
                .await?;
            tx.commit().await.map_err(EngineError::from)?;
            Ok(())
        }
        GateOutcome::Suppressed => {
            let mut tx = pool.begin().await.map_err(EngineError::from)?;
            let _ =
                store::complete_job(&mut tx, job.job_id, job_lease, &json!({"suppressed": true}))
                    .await?;
            tx.commit().await.map_err(EngineError::from)?;
            Ok(())
        }
        GateOutcome::Hold(when) => {
            let mut tx = pool.begin().await.map_err(EngineError::from)?;
            let _ = store::reschedule_job(&mut tx, job.job_id, job_lease, when, "quiet_hours_hold")
                .await?;
            tx.commit().await.map_err(EngineError::from)?;
            Ok(())
        }
        GateOutcome::AlreadySending => {
            let due = Utc::now() + chrono::Duration::seconds(5);
            let mut tx = pool.begin().await.map_err(EngineError::from)?;
            let _ = store::reschedule_job(&mut tx, job.job_id, job_lease, due, "already_sending")
                .await?;
            tx.commit().await.map_err(EngineError::from)?;
            Ok(())
        }
        GateOutcome::Claimed { retry_refence, .. } => {
            process_claimed_send(
                pool,
                cur,
                job,
                job_lease,
                &message_id,
                ledger_lease,
                retry_refence,
                email_adapter,
                sms_adapter,
            )
            .await
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn process_claimed_send(
    pool: &PgPool,
    cur: &Config,
    job: &store::JobRecord,
    job_lease: Uuid,
    message_id: &str,
    ledger_lease: Uuid,
    retry_refence: bool,
    email_adapter: &dyn ChannelAdapter,
    sms_adapter: &dyn ChannelAdapter,
) -> Result<()> {
    let ledger = store::get_ledger(pool, message_id)
        .await?
        .ok_or_else(|| EngineError::NotFound(message_id.to_string()))?;
    // Re-fenced retries are only safe when the provider explicitly told us
    // it did not accept the previous attempt. A recorded provider id is
    // reconciled; any other ambiguous or crashed dispatch stays terminal and
    // operator-visible instead of being sent twice.
    if retry_refence && ledger.status_reason.as_deref() != Some("provider_rate_limited") {
        let mut tx = pool.begin().await.map_err(EngineError::from)?;
        let (status, reason, result) = if ledger.provider_message_id.is_some() {
            (
                "reconciled",
                "ambiguous_timeout",
                json!({"reconciled": true}),
            )
        } else {
            (
                "failed",
                "ambiguous_unresolved",
                json!({"unresolved": true, "manual_review_required": true}),
            )
        };
        let _ = store::finish_ledger(
            &mut tx,
            message_id,
            ledger_lease,
            status,
            Some(reason),
            None,
            &json!({"manual_review_required": ledger.provider_message_id.is_none()}),
        )
        .await?;
        let _ = store::complete_job(&mut tx, job.job_id, job_lease, &result).await?;
        tx.commit().await.map_err(EngineError::from)?;
        return Ok(());
    }
    // Template + recipient (PII resolved at send time only).
    let template = match ledger.template_id {
        Some(tid) => store::get_template(pool, tid).await?,
        None => None,
    };
    let Some(mut template) = template else {
        return finish_send_failed(
            pool,
            job,
            job_lease,
            message_id,
            ledger_lease,
            "template_render_error",
        )
        .await;
    };
    // Locale resolution: send-node locale → profile locale → template
    // default, with the send-node/template fallback locale when the
    // requested translation is absent.
    {
        let profile_locale = store::profile_info(pool, &ledger.user_id)
            .await
            .ok()
            .and_then(|info| {
                info.attributes
                    .get("locale")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            });
        let desired = ledger
            .metadata
            .get("locale")
            .and_then(Value::as_str)
            .map(str::to_string)
            .or(profile_locale)
            .unwrap_or_else(|| template.locale.clone());
        let fallback = ledger
            .metadata
            .get("fallback_locale")
            .and_then(Value::as_str)
            .map(str::to_string)
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| {
                if template.fallback_locale.trim().is_empty() {
                    template.locale.clone()
                } else {
                    template.fallback_locale.clone()
                }
            });
        let pick = |locale: &str| -> Option<(Option<String>, String)> {
            let entry = template.translations.get(locale)?;
            let body = entry.get("body").and_then(Value::as_str)?.to_string();
            let subject = entry
                .get("subject")
                .and_then(Value::as_str)
                .map(str::to_string);
            Some((subject, body))
        };
        if let Some((subject, body)) = pick(&desired) {
            if subject.is_some() {
                template.subject = subject;
            }
            template.body = body;
        } else if let Some((subject, body)) = pick(&fallback) {
            if subject.is_some() {
                template.subject = subject;
            }
            template.body = body;
        }
    }
    if template.status == "archived" {
        return finish_send_failed(
            pool,
            job,
            job_lease,
            message_id,
            ledger_lease,
            "template_render_error",
        )
        .await;
    }
    if ledger.channel == "in_app" {
        let body_context = json!({
            "profile": { "user_id": ledger.user_id },
            "data": ledger.metadata.get("data").cloned().unwrap_or_else(|| json!({})),
        });
        let title = template
            .subject
            .clone()
            .unwrap_or_else(|| template.name.clone());
        let title = render_template(&title, &body_context, false)
            .map(|r| r.text)
            .unwrap_or(title);
        let body = render_template(&template.body, &body_context, false)
            .map(|r| r.text)
            .ok();
        let stored = wstore::insert_in_app_message(
            pool,
            message_id,
            &ledger.user_id,
            ledger.template_id,
            &title,
            body.as_deref(),
            &ledger
                .metadata
                .get("data")
                .cloned()
                .unwrap_or_else(|| json!({})),
            &ledger
                .metadata
                .get("locale")
                .and_then(Value::as_str)
                .unwrap_or("en"),
            ledger.journey_id,
            ledger.run_id,
        )
        .await;
        let mut tx = pool.begin().await.map_err(EngineError::from)?;
        let finished = store::finish_ledger(
            &mut tx,
            message_id,
            ledger_lease,
            if stored.is_ok() {
                "delivered"
            } else {
                "failed"
            },
            if stored.is_ok() {
                None
            } else {
                Some("in_app_store_failed")
            },
            None,
            &json!({"in_app": true}),
        )
        .await?;
        if finished && stored.is_ok() {
            let mut fresh = ledger.clone();
            fresh.status_reason = None;
            let _ = enqueue_message_event(&mut tx, "message.sent", &fresh, json!({})).await;
        }
        let _ = store::complete_job(
            &mut tx,
            job.job_id,
            job_lease,
            &json!({"in_app": stored.is_ok()}),
        )
        .await?;
        tx.commit().await.map_err(EngineError::from)?;
        return Ok(());
    }
    if ledger.channel == "push" {
        let devices = wstore::active_device_tokens(pool, &ledger.user_id)
            .await
            .map_err(EngineError::from)?;
        if devices.is_empty() {
            return finish_send_failed(
                pool,
                job,
                job_lease,
                message_id,
                ledger_lease,
                "no_device_token",
            )
            .await;
        }
        let context = json!({
            "profile": { "user_id": ledger.user_id },
            "data": ledger.metadata.get("data").cloned().unwrap_or_else(|| json!({})),
        });
        let title = render_template(
            template.subject.as_deref().unwrap_or(&template.name),
            &context,
            false,
        )
        .map(|r| r.text)
        .unwrap_or_else(|_| template.name.clone());
        let body = render_template(&template.body, &context, false)
            .map(|r| r.text)
            .ok();
        let mut accepted_id: Option<String> = None;
        let mut accepted_response: Option<(
            u16,
            std::collections::BTreeMap<String, String>,
            String,
        )> = None;
        let mut saw_ambiguous = false;
        let mut saw_retryable = false;
        let mut saw_permanent = false;
        let mut saw_config = false;
        let mut usable = false;
        for (device_id, _platform, provider, locale, ciphertext, nonce) in devices {
            let token = match (ciphertext, nonce) {
                (Some(ct), Some(nonce)) => decrypt_secret(&cur.master_key, &ct, &nonce),
                _ => None,
            };
            let Some(token) = token else {
                saw_config = true;
                continue;
            };
            let adapter = match PushAdapter::from_env(&provider) {
                Ok(adapter) => adapter,
                Err(PushError::Config(_)) => {
                    saw_config = true;
                    continue;
                }
                Err(_) => {
                    saw_retryable = true;
                    continue;
                }
            };
            usable = true;
            let request = PushSendRequest {
                token,
                title: title.clone(),
                body: body.clone(),
                data: ledger
                    .metadata
                    .get("data")
                    .cloned()
                    .unwrap_or_else(|| json!({})),
                locale,
            };
            match adapter.send(&request).await {
                Ok(outcome) => {
                    if accepted_id.is_none() {
                        accepted_response = Some((
                            outcome.response.status_code,
                            outcome.response.headers.clone(),
                            outcome.response.body.clone(),
                        ));
                        accepted_id = Some(outcome.provider_message_id);
                    }
                }
                Err(PushError::Retryable { .. }) => saw_retryable = true,
                Err(PushError::Permanent { message }) => {
                    saw_permanent = true;
                    let _ =
                        wstore::invalidate_device(pool, Some(&ledger.user_id), device_id, &message)
                            .await;
                }
                Err(PushError::Ambiguous(_)) => saw_ambiguous = true,
                Err(PushError::Config(_)) => saw_config = true,
            }
        }
        if let Some(provider_message_id) = accepted_id {
            let mut tx = pool.begin().await.map_err(EngineError::from)?;
            if let Some((status_code, headers, body)) = &accepted_response {
                let headers_json = serde_json::to_value(headers).unwrap_or_else(|_| json!({}));
                let _ = store::insert_provider_response(
                    &mut *tx,
                    "send",
                    message_id,
                    Some(*status_code as i32),
                    &headers_json,
                    Some(body),
                )
                .await;
            }
            let finished = store::finish_ledger(
                &mut tx,
                message_id,
                ledger_lease,
                "accepted",
                None,
                Some(&provider_message_id),
                &json!({"push": true}),
            )
            .await?;
            if finished {
                let mut fresh = ledger.clone();
                fresh.provider_message_id = Some(provider_message_id.clone());
                fresh.status_reason = None;
                let _ = enqueue_message_event(&mut tx, "message.sent", &fresh, json!({})).await;
            }
            let _ = store::complete_job(&mut tx, job.job_id, job_lease, &json!({"accepted": true}))
                .await?;
            tx.commit().await.map_err(EngineError::from)?;
            return Ok(());
        }
        if saw_ambiguous {
            // Never blind-retry an ambiguous push (timeout/network after the
            // provider may have accepted): stay in `sending` for the
            // reconciler, mirroring the SES/Twilio ambiguous branch.
            let delay = open_engage_connectors::webhooks::provider_backoff_secs(
                job.attempt.max(1) as u32,
                jitter_frac(0.1),
            );
            let due = Utc::now() + chrono::Duration::seconds(delay.max(5) as i64);
            let mut tx = pool.begin().await.map_err(EngineError::from)?;
            let _ = extend_sending_lease(
                &mut tx,
                message_id,
                ledger_lease,
                Utc::now() + chrono::Duration::seconds(180),
                "provider_unavailable",
                &json!({ "ambiguous": true, "push": true }),
            )
            .await;
            let dead = job.attempt >= job.max_attempts;
            let _ = store::fail_job(
                &mut tx,
                job.job_id,
                job_lease,
                "push ambiguous outcome",
                due,
                dead,
            )
            .await?;
            tx.commit().await.map_err(EngineError::from)?;
            return Ok(());
        }
        if saw_retryable {
            return retryable_outcome(
                pool,
                job,
                job_lease,
                message_id,
                ledger_lease,
                0,
                "push_retryable",
            )
            .await;
        }
        if usable || saw_permanent {
            return finish_send_failed(
                pool,
                job,
                job_lease,
                message_id,
                ledger_lease,
                "push_permanent_failure",
            )
            .await;
        }
        let _ = saw_config;
        return finish_send_failed(
            pool,
            job,
            job_lease,
            message_id,
            ledger_lease,
            "push_provider_unconfigured",
        )
        .await;
    }
    let (address, _hash) =
        resolve_recipient(pool, cur, &ledger.user_id, &ledger.channel, &ledger).await;
    let Some(address) = address else {
        return finish_send_failed(
            pool,
            job,
            job_lease,
            message_id,
            ledger_lease,
            "invalid_recipient",
        )
        .await;
    };
    let info = store::profile_info(pool, &ledger.user_id)
        .await
        .map_err(EngineError::from)
        .ok();
    let vault = profile_vault_value(pool, cur, &ledger.user_id).await;
    let profile_obj = json!({
        "user_id": ledger.user_id,
        "email": vault.as_ref().and_then(|v| v.get("email")).and_then(|v| v.as_str()),
        "phone": vault.as_ref().and_then(|v| v.get("phone")).and_then(|v| v.as_str()),
        "attributes": info.as_ref().map(|i| i.attributes.clone()).unwrap_or_else(|| json!({})),
    });
    let run_ctx = run_context(pool, ledger.run_id).await;
    let data = ledger
        .metadata
        .get("data")
        .cloned()
        .unwrap_or_else(|| json!({}));
    let mut context = json!({
        "profile": profile_obj,
        "data": data,
        "vars": run_ctx,
        "event": Value::Null,
        "journey": {
            "journey_id": ledger.journey_id.map(|u| u.to_string()),
            "version": ledger.journey_version,
            "name": Value::Null,
        },
        "run": {
            "run_id": ledger.run_id.map(|u| u.to_string()),
            "entry_epoch": Value::Null,
        },
        "now": Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
    });
    if ledger.channel == "email" {
        if let Some(obj) = context.as_object_mut() {
            let token = mint_unsubscribe_token(&unsubscribe_secret(cur), &ledger.user_id);
            obj.insert(
                "unsubscribe_url".into(),
                json!(format!("{}/unsubscribe/{token}", public_base_url())),
            );
        }
    }
    let is_email = ledger.channel == "email";
    let rendered_body = match render_template(&template.body, &context, is_email) {
        Ok(r) => r.text,
        Err(_) => {
            return finish_send_failed(
                pool,
                job,
                job_lease,
                message_id,
                ledger_lease,
                "template_render_error",
            )
            .await
        }
    };
    let rendered_subject = match (&template.subject, is_email) {
        (Some(s), true) => match render_template(s, &context, false) {
            Ok(r) => Some(r.text),
            Err(_) => {
                return finish_send_failed(
                    pool,
                    job,
                    job_lease,
                    message_id,
                    ledger_lease,
                    "template_render_error",
                )
                .await
            }
        },
        _ => None,
    };
    let unsubscribe_url = if is_email {
        let token = mint_unsubscribe_token(&unsubscribe_secret(cur), &ledger.user_id);
        Some(format!("{}/unsubscribe/{token}", public_base_url()))
    } else {
        None
    };
    let outbound = OutboundMessage {
        channel: ledger.channel.clone(),
        to: address,
        from: template.from_email.clone(),
        subject: rendered_subject,
        html: if is_email {
            Some(rendered_body.clone())
        } else {
            None
        },
        text: Some(if is_email {
            // SES requires at least a text body in our adapter when Html
            // present is fine either way; send rendered body as Html only.
            rendered_body.clone()
        } else {
            rendered_body.clone()
        }),
        message_id: message_id.to_string(),
        unsubscribe_url,
    };
    // For email we pass Html=rendered and Text=None to the adapter: adjust.
    let outbound = if is_email {
        OutboundMessage {
            html: Some(rendered_body),
            text: None,
            ..outbound
        }
    } else {
        outbound
    };
    let adapter: &dyn ChannelAdapter = if is_email { email_adapter } else { sms_adapter };
    let result = adapter.send(&outbound).await;
    match result {
        Ok(outcome) => {
            let mut tx = pool.begin().await.map_err(EngineError::from)?;
            {
                let headers_json =
                    serde_json::to_value(&outcome.headers).unwrap_or_else(|_| json!({}));
                let _ = store::insert_provider_response(
                    &mut *tx,
                    "send",
                    message_id,
                    outcome.status_code.map(|c| c as i32),
                    &headers_json,
                    outcome.body.as_deref(),
                )
                .await;
            }
            let finished = store::finish_ledger(
                &mut tx,
                message_id,
                ledger_lease,
                "accepted",
                None,
                Some(&outcome.provider_message_id),
                &json!({ "ambiguous": false }),
            )
            .await?;
            if finished {
                let mut fresh = ledger.clone();
                fresh.provider_message_id = Some(outcome.provider_message_id.clone());
                fresh.status_reason = None;
                let _ = enqueue_message_event(&mut tx, "message.sent", &fresh, json!({})).await;
            }
            let _ = store::complete_job(&mut tx, job.job_id, job_lease, &json!({"accepted": true}))
                .await?;
            tx.commit().await.map_err(EngineError::from)?;
            Ok(())
        }
        Err(AdapterError::Permanent { reason, opt_out }) => {
            let mut tx = pool.begin().await.map_err(EngineError::from)?;
            if opt_out {
                let hash = ledger.recipient_hash.clone().unwrap_or_else(|| {
                    recipient_hash_for(cur, &ledger.channel, &ledger.user_id, None, None)
                });
                let _ = store::upsert_suppression(
                    &mut tx,
                    "sms",
                    &hash,
                    "twilio_opt_out",
                    "provider",
                    &json!({}),
                    Some(&ledger.user_id),
                )
                .await;
            }
            let _ = store::finish_ledger(
                &mut tx,
                message_id,
                ledger_lease,
                "failed",
                Some(&reason),
                None,
                &json!({}),
            )
            .await?;
            let _ = store::complete_job(&mut tx, job.job_id, job_lease, &json!({"failed": reason}))
                .await?;
            tx.commit().await.map_err(EngineError::from)?;
            Ok(())
        }
        Err(AdapterError::Ambiguous(msg)) => {
            // Stay in `sending`; the reconciler owns ambiguous rows. Extend
            // the lease a little and fail the job with backoff (the retry
            // path refences and reconciles instead of blind-resending
            // when a provider id is known).
            let delay = open_engage_connectors::webhooks::provider_backoff_secs(
                job.attempt.max(1) as u32,
                jitter_frac(0.1),
            );
            let due = Utc::now() + chrono::Duration::seconds(delay.max(5) as i64);
            let mut tx = pool.begin().await.map_err(EngineError::from)?;
            let _ = extend_sending_lease(
                &mut tx,
                message_id,
                ledger_lease,
                Utc::now() + chrono::Duration::seconds(180),
                "provider_unavailable",
                &json!({ "ambiguous": true }),
            )
            .await;
            let dead = job.attempt >= job.max_attempts;
            let _ = store::fail_job(&mut tx, job.job_id, job_lease, &msg, due, dead).await?;
            tx.commit().await.map_err(EngineError::from)?;
            Ok(())
        }
        Err(AdapterError::Retryable {
            retry_after_secs,
            reason,
        }) => {
            retryable_outcome(
                pool,
                job,
                job_lease,
                message_id,
                ledger_lease,
                retry_after_secs.unwrap_or(0),
                &reason,
            )
            .await
        }
        Err(AdapterError::Config(reason)) => {
            retryable_outcome(pool, job, job_lease, message_id, ledger_lease, 0, &reason).await
        }
    }
}

async fn retryable_outcome(
    pool: &PgPool,
    job: &store::JobRecord,
    job_lease: Uuid,
    message_id: &str,
    ledger_lease: Uuid,
    retry_after_secs: u64,
    reason: &str,
) -> Result<()> {
    let backoff = open_engage_connectors::webhooks::provider_backoff_secs(
        job.attempt.max(1) as u32,
        jitter_frac(0.1),
    );
    let delay = backoff.max(retry_after_secs).min(3600);
    let due = Utc::now() + chrono::Duration::seconds(delay as i64);
    let mut tx = pool.begin().await.map_err(EngineError::from)?;
    if job.attempt >= job.max_attempts {
        let _ = store::finish_ledger(
            &mut tx,
            message_id,
            ledger_lease,
            "failed",
            Some("provider_unavailable"),
            None,
            &json!({}),
        )
        .await?;
        let _ = store::fail_job(&mut tx, job.job_id, job_lease, reason, due, true).await?;
    } else {
        // Stay `sending` with lease extended to the retry time; the job
        // retry refences the lease without re-running the gate.
        let _ = extend_sending_lease(
            &mut tx,
            message_id,
            ledger_lease,
            due,
            "provider_rate_limited",
            &json!({}),
        )
        .await;
        let _ = store::fail_job(&mut tx, job.job_id, job_lease, reason, due, false).await?;
    }
    tx.commit().await.map_err(EngineError::from)?;
    Ok(())
}

async fn finish_send_failed(
    pool: &PgPool,
    job: &store::JobRecord,
    job_lease: Uuid,
    message_id: &str,
    ledger_lease: Uuid,
    reason: &str,
) -> Result<()> {
    let mut tx = pool.begin().await.map_err(EngineError::from)?;
    let _ = store::finish_ledger(
        &mut tx,
        message_id,
        ledger_lease,
        "failed",
        Some(reason),
        None,
        &json!({}),
    )
    .await?;
    let _ = store::complete_job(&mut tx, job.job_id, job_lease, &json!({"failed": reason})).await?;
    tx.commit().await.map_err(EngineError::from)?;
    Ok(())
}
