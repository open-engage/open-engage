use chrono::{DateTime, Utc};
use open_engage_connectors::channels::http::shared_client;
use open_engage_connectors::channels::{
    ChannelMessage, ProviderContext, ProviderError, ProviderRegistry,
    SendOutcome as ProviderSendOutcome,
};
use open_engage_contracts::Config;
use open_engage_domain::ChannelKind;
use open_engage_storage::channels::{begin_send_attempt, finish_send_attempt, SendAttemptFinish};
use open_engage_storage::delivery as store;
use open_engage_storage::workflows as wstore;
use serde_json::{json, Value};
use sqlx::PgPool;
use uuid::Uuid;

use crate::channels::refresh::ensure_fresh_credentials;
use crate::channels::router::{
    ledger_channel, mark_connection_degraded, mark_connection_healthy, mark_connection_unhealthy,
    resolve_candidate_credentials, resolve_candidates, RouteCandidate, RouteError,
    REASON_UNCONFIGURED,
};
use crate::{EngineError, Result};

use super::*;

use super::adapters::*;
use super::policy::{gate_and_claim, jitter_frac, GateOutcome};
use super::template::render_template;

mod recipient;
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

/// Resolve (normalized address, canonical address hash) for a user+channel.
async fn resolve_recipient(
    pool: &PgPool,
    cur: &Config,
    user_id: &str,
    channel: &str,
) -> (Option<String>, Option<Vec<u8>>) {
    let info = store::profile_info(pool, user_id).await.ok();
    // Vault first, then attributes fallbacks (see encrypt_pii_vault note).
    let vault = profile_vault_value(pool, cur, user_id).await;
    let key = if channel == "email" { "email" } else { "phone" };
    let raw = vault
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
    let address = raw.map(|a| recipient::normalize_address(channel, &a));
    let hash = address
        .as_deref()
        .and_then(|a| recipient::canonical_hash(cur, channel, a));
    (address, hash)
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

async fn render_context(
    pool: &PgPool,
    cur: &Config,
    ledger: &store::LedgerRecord,
    is_email: bool,
    data: &Value,
) -> Value {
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
    if is_email {
        if let Some(obj) = context.as_object_mut() {
            let token = mint_unsubscribe_token(&unsubscribe_secret(cur), &ledger.user_id);
            obj.insert(
                "unsubscribe_url".into(),
                json!(format!("{}/unsubscribe/{token}", public_base_url())),
            );
        }
    }
    context
}

pub(crate) async fn enqueue_message_event(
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

pub(crate) async fn exit_runs_and_enqueue(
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

async fn update_ledger_route(
    conn: &mut sqlx::PgConnection,
    message_id: &str,
    provider_key: &str,
    connection_id: Option<Uuid>,
) -> Result<()> {
    sqlx::query(
        "UPDATE delivery.send_ledger SET provider=$2, connection_id=$3, \
         updated_at=clock_timestamp() WHERE message_id=$1",
    )
    .bind(message_id)
    .bind(provider_key)
    .bind(connection_id)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn process_send_job(
    pool: &PgPool,
    cur: &Config,
    registry: &ProviderRegistry,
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
        GateOutcome::Hold { when, reason } => {
            let mut tx = pool.begin().await.map_err(EngineError::from)?;
            let _ = store::reschedule_job(&mut tx, job.job_id, job_lease, when, reason).await?;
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
                registry,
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
    registry: &ProviderRegistry,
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
    // A re-fenced claim is an ambiguous prior attempt: reconcile or fail for
    // operator review instead of dispatching again. Explicit retries are
    // admitted by the gate with retry_refence=false and the marker cleared.
    if retry_refence {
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

    if is_legacy_email_sms(pool, &ledger).await? {
        return process_legacy_send(
            pool,
            cur,
            job,
            job_lease,
            &ledger,
            ledger_lease,
            &template,
            email_adapter,
            sms_adapter,
        )
        .await;
    }

    let Some(channel) = ledger_channel(&ledger) else {
        return retryable_outcome(
            pool,
            job,
            job_lease,
            message_id,
            ledger_lease,
            0,
            REASON_UNCONFIGURED,
        )
        .await;
    };
    if channel == ChannelKind::Push {
        return process_push_send(
            pool,
            cur,
            registry,
            job,
            job_lease,
            &ledger,
            ledger_lease,
            &template,
        )
        .await;
    }
    process_routed_send(
        pool,
        cur,
        registry,
        job,
        job_lease,
        &ledger,
        ledger_lease,
        &template,
        channel,
    )
    .await
}

/// Legacy bridge: pre-routing workspaces with no channel connections keep
/// dispatching email/sms through the injected SES/Twilio adapters.
async fn is_legacy_email_sms(pool: &PgPool, ledger: &store::LedgerRecord) -> Result<bool> {
    let expected = match ledger.channel.as_str() {
        "email" => "ses",
        "sms" => "twilio",
        _ => return Ok(false),
    };
    if ledger.connection_id.is_some() {
        return Ok(false);
    }
    let provider = ledger.provider.trim();
    if !(provider.is_empty() || provider == "route" || provider == expected) {
        return Ok(false);
    }
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM delivery.channel_connections WHERE channel = $1")
            .bind(&ledger.channel)
            .fetch_one(pool)
            .await
            .map_err(EngineError::from)?;
    Ok(count == 0)
}

async fn finish_attempt(
    pool: &PgPool,
    message_id: &str,
    attempt_no: i32,
    status: &str,
    provider_message_id: Option<&str>,
    error_code: Option<&str>,
    retryable: Option<bool>,
) -> Result<()> {
    finish_send_attempt(
        pool,
        message_id,
        attempt_no,
        &SendAttemptFinish {
            status,
            provider_message_id,
            error_code,
            retryable,
        },
    )
    .await?;
    Ok(())
}

async fn finish_attempt_for_error(
    pool: &PgPool,
    message_id: &str,
    attempt_no: i32,
    error: &ProviderError,
) -> Result<()> {
    let status = if matches!(error, ProviderError::Ambiguous(_)) {
        "ambiguous"
    } else {
        "failed"
    };
    let retryable = Some(matches!(
        error,
        ProviderError::Retryable { .. } | ProviderError::RateLimited { .. }
    ));
    finish_attempt(
        pool,
        message_id,
        attempt_no,
        status,
        None,
        Some(error.error_code()),
        retryable,
    )
    .await
}

async fn update_candidate_health(
    pool: &PgPool,
    cur: &Config,
    candidate: &RouteCandidate,
    error: &ProviderError,
    credentials: &Value,
) {
    let now = Utc::now();
    match error {
        ProviderError::Config(_) | ProviderError::AuthExpired(_) => {
            mark_connection_unhealthy(
                pool,
                &cur.master_key,
                candidate.connection_id,
                &error.to_string(),
                credentials,
                now,
            )
            .await;
        }
        ProviderError::Retryable { .. } | ProviderError::RateLimited { .. } => {
            mark_connection_degraded(
                pool,
                candidate.connection_id,
                &error.to_string(),
                credentials,
                now,
            )
            .await;
        }
        ProviderError::Permanent { .. } | ProviderError::Ambiguous(_) => {}
    }
}

async fn prepare_candidate(
    pool: &PgPool,
    cur: &Config,
    candidate: &RouteCandidate,
) -> std::result::Result<(Value, reqwest::Client), Box<(ProviderError, Value)>> {
    let credentials = match resolve_candidate_credentials(pool, &cur.master_key, candidate).await {
        Ok(credentials) => credentials,
        Err(error) => return Err(Box::new((error, json!({})))),
    };
    let credentials = if candidate.manifest.capabilities.token_refresh
        && candidate.credential_source == "database"
    {
        match ensure_fresh_credentials(pool, &cur.master_key, candidate, &credentials, Utc::now())
            .await
        {
            Ok(credentials) => credentials,
            Err(error) => return Err(Box::new((error, credentials))),
        }
    } else {
        credentials
    };
    if let Err(error) = candidate
        .adapter
        .validate_config(&candidate.public_config, &credentials)
    {
        return Err(Box::new((error, credentials)));
    }
    match shared_client() {
        Ok(client) => Ok((credentials, client)),
        Err(error) => Err(Box::new((error, credentials))),
    }
}

async fn insert_outcome_response(
    conn: &mut sqlx::PgConnection,
    message_id: &str,
    candidate: &RouteCandidate,
    outcome: &ProviderSendOutcome,
) {
    if let Some(response) = &outcome.response {
        let headers_json = serde_json::to_value(&response.headers).unwrap_or_else(|_| json!({}));
        let _ = store::insert_scoped_provider_response(
            &mut *conn,
            "send",
            message_id,
            candidate.connection_id,
            Some(&candidate.provider_key),
            Some(response.status_code as i32),
            &headers_json,
            Some(&response.body),
        )
        .await;
    } else if let Some(status_code) = outcome.status_code {
        let _ = store::insert_scoped_provider_response(
            &mut *conn,
            "send",
            message_id,
            candidate.connection_id,
            Some(&candidate.provider_key),
            Some(status_code as i32),
            &json!({}),
            None,
        )
        .await;
    }
}

async fn finish_routed_ambiguous(
    pool: &PgPool,
    job: &store::JobRecord,
    job_lease: Uuid,
    message_id: &str,
    ledger_lease: Uuid,
    message: &str,
    push: bool,
) -> Result<()> {
    let delay = open_engage_connectors::webhooks::provider_backoff_secs(
        job.attempt.max(1) as u32,
        jitter_frac(0.1),
    );
    let due = Utc::now() + chrono::Duration::seconds(delay.max(5) as i64);
    let metadata = if push {
        json!({ "ambiguous": true, "push": true })
    } else {
        json!({ "ambiguous": true })
    };
    let mut tx = pool.begin().await.map_err(EngineError::from)?;
    let _ = extend_sending_lease(
        &mut tx,
        message_id,
        ledger_lease,
        Utc::now() + chrono::Duration::seconds(180),
        "provider_unavailable",
        &metadata,
    )
    .await;
    let dead = job.attempt >= job.max_attempts;
    let _ = store::fail_job(&mut tx, job.job_id, job_lease, message, due, dead).await?;
    tx.commit().await.map_err(EngineError::from)?;
    Ok(())
}

async fn finish_routed_pre_accept_error(
    pool: &PgPool,
    job: &store::JobRecord,
    job_lease: Uuid,
    message_id: &str,
    ledger_lease: Uuid,
    error: &ProviderError,
) -> Result<()> {
    match error {
        ProviderError::Ambiguous(message) => {
            finish_routed_ambiguous(
                pool,
                job,
                job_lease,
                message_id,
                ledger_lease,
                message,
                false,
            )
            .await
        }
        _ => {
            retryable_outcome(
                pool,
                job,
                job_lease,
                message_id,
                ledger_lease,
                error.retry_after().unwrap_or(0),
                error.error_code(),
            )
            .await
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn finish_routed_permanent(
    pool: &PgPool,
    ledger: &store::LedgerRecord,
    job: &store::JobRecord,
    job_lease: Uuid,
    ledger_lease: Uuid,
    candidate: &RouteCandidate,
    error: &ProviderError,
    opt_out: bool,
    suppression_channel: &str,
    hash: &[u8],
) -> Result<()> {
    let message_id = ledger.message_id.as_str();
    let reason = error.error_code();
    let mut tx = pool.begin().await.map_err(EngineError::from)?;
    if opt_out {
        let _ = store::upsert_suppression(
            &mut tx,
            suppression_channel,
            hash,
            "provider_opt_out",
            "provider",
            &json!({}),
            Some(&ledger.user_id),
        )
        .await;
    }
    let finished = store::finish_ledger(
        &mut tx,
        message_id,
        ledger_lease,
        "failed",
        Some(reason),
        None,
        &json!({}),
    )
    .await?;
    if finished {
        update_ledger_route(
            &mut tx,
            message_id,
            &candidate.provider_key,
            candidate.connection_id,
        )
        .await?;
    }
    let _ = store::complete_job(&mut tx, job.job_id, job_lease, &json!({"failed": reason})).await?;
    tx.commit().await.map_err(EngineError::from)?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn finish_routed_accepted(
    pool: &PgPool,
    ledger: &store::LedgerRecord,
    job: &store::JobRecord,
    job_lease: Uuid,
    ledger_lease: Uuid,
    candidate: &RouteCandidate,
    outcome: &ProviderSendOutcome,
) -> Result<()> {
    let message_id = ledger.message_id.as_str();
    let provider_message_id =
        (!outcome.provider_message_id.is_empty()).then_some(outcome.provider_message_id.as_str());
    let mut metadata = json!({"ambiguous": false});
    if let (Some(outcome_meta), Some(meta)) =
        (outcome.metadata.as_object(), metadata.as_object_mut())
    {
        for (key, value) in outcome_meta {
            meta.insert(key.clone(), value.clone());
        }
    }
    let mut tx = pool.begin().await.map_err(EngineError::from)?;
    insert_outcome_response(&mut tx, message_id, candidate, outcome).await;
    let finished = store::finish_ledger(
        &mut tx,
        message_id,
        ledger_lease,
        "accepted",
        None,
        provider_message_id,
        &metadata,
    )
    .await?;
    if finished {
        update_ledger_route(
            &mut tx,
            message_id,
            &candidate.provider_key,
            candidate.connection_id,
        )
        .await?;
        let mut fresh = ledger.clone();
        fresh.provider = candidate.provider_key.clone();
        fresh.connection_id = candidate.connection_id;
        fresh.provider_message_id = provider_message_id.map(str::to_string);
        fresh.status_reason = None;
        let _ = enqueue_message_event(&mut tx, "message.sent", &fresh, json!({})).await;
    }
    let _ = store::complete_job(&mut tx, job.job_id, job_lease, &json!({"accepted": true})).await?;
    tx.commit().await.map_err(EngineError::from)?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn process_routed_send(
    pool: &PgPool,
    cur: &Config,
    registry: &ProviderRegistry,
    job: &store::JobRecord,
    job_lease: Uuid,
    ledger: &store::LedgerRecord,
    ledger_lease: Uuid,
    template: &store::TemplateRecord,
    channel: ChannelKind,
) -> Result<()> {
    let message_id = ledger.message_id.as_str();
    let is_email = channel == ChannelKind::Email;
    let address_channel = matches!(channel, ChannelKind::Email | ChannelKind::Sms);
    let (address, resolved_hash) = if address_channel {
        let (address, hash) = resolve_recipient(pool, cur, &ledger.user_id, channel.as_str()).await;
        if address.is_none() {
            match recipient::guard_before_dispatch(
                pool,
                cur,
                ledger,
                job,
                job_lease,
                ledger_lease,
                None,
            )
            .await?
            {
                recipient::GuardOutcome::Allowed => {}
                recipient::GuardOutcome::Blocked | recipient::GuardOutcome::LeaseLost => {
                    return Ok(())
                }
            }
            return finish_send_failed(
                pool,
                job,
                job_lease,
                message_id,
                ledger_lease,
                "invalid_recipient",
            )
            .await;
        }
        (address, hash)
    } else {
        (None, None)
    };
    let data = ledger
        .metadata
        .get("data")
        .cloned()
        .unwrap_or_else(|| json!({}));
    let context = render_context(pool, cur, ledger, is_email, &data).await;
    let rendered_body = match render_template(&template.body, &context, is_email) {
        Ok(rendered) => rendered.text,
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
        (Some(subject), true) => match render_template(subject, &context, false) {
            Ok(rendered) => Some(rendered.text),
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
        (Some(subject), false) => render_template(subject, &context, false)
            .ok()
            .map(|rendered| rendered.text),
        (None, _) => None,
    };
    let title = rendered_subject
        .clone()
        .unwrap_or_else(|| template.name.clone());
    match recipient::guard_before_dispatch(
        pool,
        cur,
        ledger,
        job,
        job_lease,
        ledger_lease,
        address.as_deref(),
    )
    .await?
    {
        recipient::GuardOutcome::Allowed => {}
        recipient::GuardOutcome::Blocked | recipient::GuardOutcome::LeaseLost => return Ok(()),
    }
    let candidates = match resolve_candidates(pool, registry, ledger, None).await {
        Ok(candidates) => candidates,
        Err(error) => {
            return retryable_outcome(
                pool,
                job,
                job_lease,
                message_id,
                ledger_lease,
                0,
                error.reason(),
            )
            .await
        }
    };
    let locale = ledger
        .metadata
        .get("locale")
        .and_then(Value::as_str)
        .map(str::to_string);
    let unsubscribe_url = if is_email {
        let token = mint_unsubscribe_token(&unsubscribe_secret(cur), &ledger.user_id);
        Some(format!("{}/unsubscribe/{token}", public_base_url()))
    } else {
        None
    };
    let to = match channel {
        ChannelKind::Email | ChannelKind::Sms => address.clone().unwrap_or_default(),
        ChannelKind::InApp => ledger.user_id.clone(),
        ChannelKind::Webhook | ChannelKind::Push => {
            address.clone().unwrap_or_else(|| ledger.user_id.clone())
        }
    };
    let subject = match channel {
        ChannelKind::Email | ChannelKind::Webhook => rendered_subject.clone(),
        ChannelKind::InApp | ChannelKind::Push => Some(title.clone()),
        ChannelKind::Sms => None,
    };
    let (body, html) = if is_email {
        (None, Some(rendered_body.clone()))
    } else {
        (Some(rendered_body.clone()), None)
    };
    let message = ChannelMessage {
        message_id: message_id.to_string(),
        to,
        from: template.from_email.clone(),
        subject,
        body,
        html,
        data: data.clone(),
        locale: locale.clone(),
        unsubscribe_url,
        tags: vec![("message_id".to_string(), message_id.to_string())],
        status_callback: None,
    };
    for (index, candidate) in candidates.iter().enumerate() {
        let is_last = index + 1 == candidates.len();
        let attempt = begin_send_attempt(
            pool,
            message_id,
            candidate.connection_id,
            &candidate.provider_key,
            None,
        )
        .await?;
        let (credentials, client) = match prepare_candidate(pool, cur, candidate).await {
            Ok(prepared) => prepared,
            Err(error) => {
                let (error, credentials) = *error;
                finish_attempt_for_error(pool, message_id, attempt.attempt_no, &error).await?;
                update_candidate_health(pool, cur, candidate, &error, &credentials).await;
                if error.allows_fallback() && ledger.allow_fallback && !is_last {
                    continue;
                }
                match &error {
                    ProviderError::Ambiguous(_) => {
                        return finish_routed_pre_accept_error(
                            pool,
                            job,
                            job_lease,
                            message_id,
                            ledger_lease,
                            &error,
                        )
                        .await
                    }
                    ProviderError::Permanent { opt_out, .. } => {
                        let hash = resolved_hash
                            .clone()
                            .or_else(|| ledger.recipient_hash.clone())
                            .unwrap_or_else(|| {
                                recipient_hash_for(
                                    cur,
                                    channel.as_str(),
                                    &ledger.user_id,
                                    None,
                                    None,
                                )
                            });
                        return finish_routed_permanent(
                            pool,
                            ledger,
                            job,
                            job_lease,
                            ledger_lease,
                            candidate,
                            &error,
                            *opt_out,
                            channel.as_str(),
                            &hash,
                        )
                        .await;
                    }
                    _ => {
                        return finish_routed_pre_accept_error(
                            pool,
                            job,
                            job_lease,
                            message_id,
                            ledger_lease,
                            &error,
                        )
                        .await
                    }
                }
            }
        };
        let adapter = candidate.adapter.as_ref();
        let ctx = ProviderContext::new(
            &client,
            candidate.connection_id.unwrap_or(Uuid::nil()),
            candidate.channel,
            &candidate.provider_key,
            &credentials,
            &candidate.public_config,
            public_base_url(),
        );
        match adapter.send(&ctx, &message).await {
            Ok(outcome) => {
                if outcome
                    .metadata
                    .get("engine_insert_required")
                    .and_then(Value::as_bool)
                    == Some(true)
                {
                    let provider_message_id = (!outcome.provider_message_id.is_empty())
                        .then_some(outcome.provider_message_id.as_str());
                    let stored = wstore::insert_in_app_message(
                        pool,
                        message_id,
                        &ledger.user_id,
                        ledger.template_id,
                        &title,
                        Some(&rendered_body),
                        &data,
                        locale.as_deref().unwrap_or("en"),
                        ledger.journey_id,
                        ledger.run_id,
                    )
                    .await;
                    match stored {
                        Ok(()) => {
                            finish_attempt(
                                pool,
                                message_id,
                                attempt.attempt_no,
                                "accepted",
                                provider_message_id,
                                None,
                                None,
                            )
                            .await?;
                            mark_connection_healthy(
                                pool,
                                &cur.master_key,
                                candidate.connection_id,
                                Utc::now(),
                            )
                            .await;
                            let mut tx = pool.begin().await.map_err(EngineError::from)?;
                            let finished = store::finish_ledger(
                                &mut tx,
                                message_id,
                                ledger_lease,
                                "delivered",
                                None,
                                provider_message_id,
                                &json!({"in_app": true}),
                            )
                            .await?;
                            if finished {
                                update_ledger_route(
                                    &mut tx,
                                    message_id,
                                    &candidate.provider_key,
                                    candidate.connection_id,
                                )
                                .await?;
                                let mut fresh = ledger.clone();
                                fresh.provider = candidate.provider_key.clone();
                                fresh.connection_id = candidate.connection_id;
                                fresh.provider_message_id = provider_message_id.map(str::to_string);
                                fresh.status_reason = None;
                                let _ = enqueue_message_event(
                                    &mut tx,
                                    "message.sent",
                                    &fresh,
                                    json!({}),
                                )
                                .await;
                            }
                            let _ = store::complete_job(
                                &mut tx,
                                job.job_id,
                                job_lease,
                                &json!({"in_app": true}),
                            )
                            .await?;
                            tx.commit().await.map_err(EngineError::from)?;
                            return Ok(());
                        }
                        Err(_) => {
                            finish_attempt(
                                pool,
                                message_id,
                                attempt.attempt_no,
                                "failed",
                                None,
                                Some("in_app_store_failed"),
                                Some(false),
                            )
                            .await?;
                            let mut tx = pool.begin().await.map_err(EngineError::from)?;
                            let _ = store::finish_ledger(
                                &mut tx,
                                message_id,
                                ledger_lease,
                                "failed",
                                Some("in_app_store_failed"),
                                None,
                                &json!({"in_app": false}),
                            )
                            .await?;
                            let _ = store::complete_job(
                                &mut tx,
                                job.job_id,
                                job_lease,
                                &json!({"in_app": false}),
                            )
                            .await?;
                            tx.commit().await.map_err(EngineError::from)?;
                            return Ok(());
                        }
                    }
                }
                let provider_message_id = (!outcome.provider_message_id.is_empty())
                    .then_some(outcome.provider_message_id.as_str());
                finish_attempt(
                    pool,
                    message_id,
                    attempt.attempt_no,
                    "accepted",
                    provider_message_id,
                    None,
                    None,
                )
                .await?;
                mark_connection_healthy(pool, &cur.master_key, candidate.connection_id, Utc::now())
                    .await;
                return finish_routed_accepted(
                    pool,
                    ledger,
                    job,
                    job_lease,
                    ledger_lease,
                    candidate,
                    &outcome,
                )
                .await;
            }
            Err(error) => {
                finish_attempt_for_error(pool, message_id, attempt.attempt_no, &error).await?;
                update_candidate_health(pool, cur, candidate, &error, &credentials).await;
                if error.allows_fallback() && ledger.allow_fallback && !is_last {
                    continue;
                }
                match &error {
                    ProviderError::Ambiguous(_) => {
                        return finish_routed_pre_accept_error(
                            pool,
                            job,
                            job_lease,
                            message_id,
                            ledger_lease,
                            &error,
                        )
                        .await
                    }
                    ProviderError::Permanent { opt_out, .. } => {
                        let hash = resolved_hash
                            .clone()
                            .or_else(|| ledger.recipient_hash.clone())
                            .unwrap_or_else(|| {
                                recipient_hash_for(
                                    cur,
                                    channel.as_str(),
                                    &ledger.user_id,
                                    None,
                                    None,
                                )
                            });
                        return finish_routed_permanent(
                            pool,
                            ledger,
                            job,
                            job_lease,
                            ledger_lease,
                            candidate,
                            &error,
                            *opt_out,
                            channel.as_str(),
                            &hash,
                        )
                        .await;
                    }
                    _ => {
                        return finish_routed_pre_accept_error(
                            pool,
                            job,
                            job_lease,
                            message_id,
                            ledger_lease,
                            &error,
                        )
                        .await
                    }
                }
            }
        }
    }
    // The candidate list is never empty (router guarantees at least one).
    finish_send_failed(
        pool,
        job,
        job_lease,
        message_id,
        ledger_lease,
        "no_healthy_provider",
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn process_push_send(
    pool: &PgPool,
    cur: &Config,
    registry: &ProviderRegistry,
    job: &store::JobRecord,
    job_lease: Uuid,
    ledger: &store::LedgerRecord,
    ledger_lease: Uuid,
    template: &store::TemplateRecord,
) -> Result<()> {
    let message_id = ledger.message_id.as_str();
    let devices = wstore::active_devices(pool, &ledger.user_id)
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
    let data = ledger
        .metadata
        .get("data")
        .cloned()
        .unwrap_or_else(|| json!({}));
    let context = render_context(pool, cur, ledger, false, &data).await;
    let rendered_body = match render_template(&template.body, &context, false) {
        Ok(rendered) => rendered.text,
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
    let rendered_subject = match &template.subject {
        Some(subject) => render_template(subject, &context, false)
            .ok()
            .map(|rendered| rendered.text),
        None => None,
    };
    let title = rendered_subject.unwrap_or_else(|| template.name.clone());
    match recipient::guard_before_dispatch(pool, cur, ledger, job, job_lease, ledger_lease, None)
        .await?
    {
        recipient::GuardOutcome::Allowed => {}
        recipient::GuardOutcome::Blocked | recipient::GuardOutcome::LeaseLost => return Ok(()),
    }

    let mut eligible_count: usize = 0;
    let mut accepted_count: usize = 0;
    let mut accepted_meta = json!({});
    let mut first_accepted: Option<(RouteCandidate, ProviderSendOutcome)> = None;
    let mut saw_ambiguous = false;
    let mut saw_retryable = false;
    let mut saw_permanent = false;
    let mut saw_config = false;
    let mut usable = false;

    for device in devices {
        let mut candidates =
            match resolve_candidates(pool, registry, ledger, Some(&device.provider)).await {
                Ok(candidates) => candidates,
                Err(RouteError::Storage(error)) => return Err(EngineError::from(error)),
                Err(RouteError::Unconfigured(_)) => {
                    saw_config = true;
                    continue;
                }
                Err(RouteError::NoHealthy(_)) => continue,
            };
        eligible_count += 1;
        if ledger.connection_id.is_none() {
            if let Some(connection_id) = device.connection_id {
                if let Some(position) = candidates
                    .iter()
                    .position(|candidate| candidate.connection_id == Some(connection_id))
                {
                    let preferred = candidates.remove(position);
                    candidates.insert(0, preferred);
                }
            }
        }
        let token = match (
            device.token_ciphertext.as_deref(),
            device.token_nonce.as_deref(),
        ) {
            (Some(ciphertext), Some(nonce)) => decrypt_secret(&cur.master_key, ciphertext, nonce),
            _ => None,
        };
        let Some(token) = token else {
            saw_config = true;
            if let Some(first) = candidates.first() {
                let attempt = begin_send_attempt(
                    pool,
                    message_id,
                    first.connection_id,
                    &first.provider_key,
                    Some(device.device_id),
                )
                .await?;
                finish_attempt(
                    pool,
                    message_id,
                    attempt.attempt_no,
                    "failed",
                    None,
                    Some("provider_config_invalid"),
                    Some(false),
                )
                .await?;
                mark_connection_unhealthy(
                    pool,
                    &cur.master_key,
                    first.connection_id,
                    "device token unavailable",
                    &json!({}),
                    Utc::now(),
                )
                .await;
            }
            continue;
        };
        for (index, candidate) in candidates.iter().enumerate() {
            let is_last = index + 1 == candidates.len();
            let attempt = begin_send_attempt(
                pool,
                message_id,
                candidate.connection_id,
                &candidate.provider_key,
                Some(device.device_id),
            )
            .await?;
            let (credentials, client) = match prepare_candidate(pool, cur, candidate).await {
                Ok(prepared) => prepared,
                Err(error) => {
                    let (error, credentials) = *error;
                    finish_attempt_for_error(pool, message_id, attempt.attempt_no, &error).await?;
                    update_candidate_health(pool, cur, candidate, &error, &credentials).await;
                    if error.allows_fallback() && ledger.allow_fallback && !is_last {
                        continue;
                    }
                    match &error {
                        ProviderError::Config(_) | ProviderError::AuthExpired(_) => {
                            saw_config = true
                        }
                        ProviderError::Retryable { .. } | ProviderError::RateLimited { .. } => {
                            saw_retryable = true
                        }
                        ProviderError::Ambiguous(_) => saw_ambiguous = true,
                        ProviderError::Permanent { .. } => saw_permanent = true,
                    }
                    break;
                }
            };
            usable = true;
            let adapter = candidate.adapter.as_ref();
            let ctx = ProviderContext::new(
                &client,
                candidate.connection_id.unwrap_or(Uuid::nil()),
                candidate.channel,
                &candidate.provider_key,
                &credentials,
                &candidate.public_config,
                public_base_url(),
            );
            let message = ChannelMessage {
                message_id: message_id.to_string(),
                to: token.clone(),
                from: template.from_email.clone(),
                subject: Some(title.clone()),
                body: Some(rendered_body.clone()),
                html: None,
                data: data.clone(),
                locale: device.locale.clone(),
                unsubscribe_url: None,
                tags: vec![("message_id".to_string(), message_id.to_string())],
                status_callback: None,
            };
            match adapter.send(&ctx, &message).await {
                Ok(outcome) => {
                    let provider_message_id = (!outcome.provider_message_id.is_empty())
                        .then_some(outcome.provider_message_id.as_str());
                    finish_attempt(
                        pool,
                        message_id,
                        attempt.attempt_no,
                        "accepted",
                        provider_message_id,
                        None,
                        None,
                    )
                    .await?;
                    mark_connection_healthy(
                        pool,
                        &cur.master_key,
                        candidate.connection_id,
                        Utc::now(),
                    )
                    .await;
                    accepted_count += 1;
                    if let Some(outcome_meta) = outcome.metadata.as_object() {
                        if let Some(meta) = accepted_meta.as_object_mut() {
                            for (key, value) in outcome_meta {
                                meta.insert(key.clone(), value.clone());
                            }
                        }
                    }
                    if first_accepted.is_none() {
                        first_accepted = Some((candidate.clone(), outcome));
                    }
                    break;
                }
                Err(error) => {
                    finish_attempt_for_error(pool, message_id, attempt.attempt_no, &error).await?;
                    update_candidate_health(pool, cur, candidate, &error, &credentials).await;
                    if error.allows_fallback() && ledger.allow_fallback && !is_last {
                        continue;
                    }
                    match &error {
                        ProviderError::Permanent {
                            reason,
                            opt_out,
                            message,
                        } => {
                            saw_permanent = true;
                            if reason == "invalid_device_token" {
                                let safe = crate::channels::router::safe_health_detail(
                                    message,
                                    &credentials,
                                );
                                let _ = wstore::invalidate_device(
                                    pool,
                                    Some(&ledger.user_id),
                                    device.device_id,
                                    &safe,
                                )
                                .await;
                            }
                            if *opt_out {
                                let hash = ledger.recipient_hash.clone().unwrap_or_else(|| {
                                    recipient_hash_for(cur, "push", &ledger.user_id, None, None)
                                });
                                let mut tx = pool.begin().await.map_err(EngineError::from)?;
                                let _ = store::upsert_suppression(
                                    &mut tx,
                                    "push",
                                    &hash,
                                    "provider_opt_out",
                                    "provider",
                                    &json!({}),
                                    Some(&ledger.user_id),
                                )
                                .await;
                                tx.commit().await.map_err(EngineError::from)?;
                            }
                        }
                        ProviderError::Ambiguous(_) => saw_ambiguous = true,
                        ProviderError::Config(_) | ProviderError::AuthExpired(_) => {
                            saw_config = true
                        }
                        ProviderError::Retryable { .. } | ProviderError::RateLimited { .. } => {
                            saw_retryable = true
                        }
                    }
                    break;
                }
            }
        }
    }

    if accepted_count > 0 {
        let Some((candidate, outcome)) = first_accepted else {
            return finish_send_failed(
                pool,
                job,
                job_lease,
                message_id,
                ledger_lease,
                "no_device_token",
            )
            .await;
        };
        let mut metadata = match accepted_meta {
            Value::Object(map) => Value::Object(map),
            _ => json!({}),
        };
        if let Some(meta) = metadata.as_object_mut() {
            meta.insert("push".into(), json!(true));
            meta.insert("partial".into(), json!(accepted_count < eligible_count));
        }
        let provider_message_id = (!outcome.provider_message_id.is_empty())
            .then_some(outcome.provider_message_id.as_str());
        let mut tx = pool.begin().await.map_err(EngineError::from)?;
        insert_outcome_response(&mut tx, message_id, &candidate, &outcome).await;
        let finished = store::finish_ledger(
            &mut tx,
            message_id,
            ledger_lease,
            "accepted",
            None,
            provider_message_id,
            &metadata,
        )
        .await?;
        if finished {
            update_ledger_route(
                &mut tx,
                message_id,
                &candidate.provider_key,
                candidate.connection_id,
            )
            .await?;
            let mut fresh = ledger.clone();
            fresh.provider = candidate.provider_key.clone();
            fresh.connection_id = candidate.connection_id;
            fresh.provider_message_id = provider_message_id.map(str::to_string);
            fresh.status_reason = None;
            let _ = enqueue_message_event(&mut tx, "message.sent", &fresh, json!({})).await;
        }
        let _ =
            store::complete_job(&mut tx, job.job_id, job_lease, &json!({"accepted": true})).await?;
        tx.commit().await.map_err(EngineError::from)?;
        return Ok(());
    }
    if saw_ambiguous {
        return finish_routed_ambiguous(
            pool,
            job,
            job_lease,
            message_id,
            ledger_lease,
            "push ambiguous outcome",
            true,
        )
        .await;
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
    if saw_config {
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
    finish_send_failed(
        pool,
        job,
        job_lease,
        message_id,
        ledger_lease,
        "no_healthy_provider",
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn process_legacy_send(
    pool: &PgPool,
    cur: &Config,
    job: &store::JobRecord,
    job_lease: Uuid,
    ledger: &store::LedgerRecord,
    ledger_lease: Uuid,
    template: &store::TemplateRecord,
    email_adapter: &dyn ChannelAdapter,
    sms_adapter: &dyn ChannelAdapter,
) -> Result<()> {
    let message_id = ledger.message_id.as_str();
    let (address, resolved_hash) =
        resolve_recipient(pool, cur, &ledger.user_id, &ledger.channel).await;
    let Some(address) = address else {
        match recipient::guard_before_dispatch(
            pool,
            cur,
            ledger,
            job,
            job_lease,
            ledger_lease,
            None,
        )
        .await?
        {
            recipient::GuardOutcome::Allowed => {}
            recipient::GuardOutcome::Blocked | recipient::GuardOutcome::LeaseLost => return Ok(()),
        }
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
    let is_email = ledger.channel == "email";
    let data = ledger
        .metadata
        .get("data")
        .cloned()
        .unwrap_or_else(|| json!({}));
    let context = render_context(pool, cur, ledger, is_email, &data).await;
    let rendered_body = match render_template(&template.body, &context, is_email) {
        Ok(rendered) => rendered.text,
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
        (Some(subject), true) => match render_template(subject, &context, false) {
            Ok(rendered) => Some(rendered.text),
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
        text: Some(rendered_body.clone()),
        message_id: message_id.to_string(),
        unsubscribe_url,
    };
    // For email we pass Html=rendered and Text=None to the adapter.
    let outbound = if is_email {
        OutboundMessage {
            html: Some(rendered_body),
            text: None,
            ..outbound
        }
    } else {
        outbound
    };
    match recipient::guard_before_dispatch(
        pool,
        cur,
        ledger,
        job,
        job_lease,
        ledger_lease,
        Some(outbound.to.as_str()),
    )
    .await?
    {
        recipient::GuardOutcome::Allowed => {}
        recipient::GuardOutcome::Blocked | recipient::GuardOutcome::LeaseLost => return Ok(()),
    }
    let adapter: &dyn ChannelAdapter = if is_email { email_adapter } else { sms_adapter };
    let legacy_provider = if is_email { "ses" } else { "twilio" };
    let attempt = begin_send_attempt(pool, message_id, None, legacy_provider, None).await?;
    let result = adapter.send(&outbound).await;
    match result {
        Ok(outcome) => {
            let provider_message_id = (!outcome.provider_message_id.is_empty())
                .then_some(outcome.provider_message_id.as_str());
            finish_attempt(
                pool,
                message_id,
                attempt.attempt_no,
                "accepted",
                provider_message_id,
                None,
                None,
            )
            .await?;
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
                provider_message_id,
                &json!({ "ambiguous": false }),
            )
            .await?;
            if finished {
                let mut fresh = ledger.clone();
                fresh.provider_message_id = provider_message_id.map(str::to_string);
                fresh.status_reason = None;
                let _ = enqueue_message_event(&mut tx, "message.sent", &fresh, json!({})).await;
            }
            let _ = store::complete_job(&mut tx, job.job_id, job_lease, &json!({"accepted": true}))
                .await?;
            tx.commit().await.map_err(EngineError::from)?;
            Ok(())
        }
        Err(AdapterError::Permanent { reason, opt_out }) => {
            let attempt_code = if opt_out || reason == "recipient_suppressed" {
                "recipient_suppressed"
            } else if reason == "provider_failed" {
                "provider_failed"
            } else {
                "provider_rejected"
            };
            finish_attempt(
                pool,
                message_id,
                attempt.attempt_no,
                "failed",
                None,
                Some(attempt_code),
                Some(false),
            )
            .await?;
            let mut tx = pool.begin().await.map_err(EngineError::from)?;
            if opt_out {
                let hash = resolved_hash
                    .clone()
                    .or_else(|| ledger.recipient_hash.clone())
                    .unwrap_or_else(|| {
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
            finish_attempt(
                pool,
                message_id,
                attempt.attempt_no,
                "ambiguous",
                None,
                Some("provider_ambiguous"),
                Some(false),
            )
            .await?;
            // Stay in `sending`; the reconciler owns ambiguous rows. Extend
            // the lease a little and fail the job with backoff (a re-fenced
            // retry reconciles instead of blind-resending; a recorded
            // provider id is reconciled, otherwise it fails for review).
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
            finish_attempt(
                pool,
                message_id,
                attempt.attempt_no,
                "failed",
                None,
                Some("provider_unavailable"),
                Some(true),
            )
            .await?;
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
            finish_attempt(
                pool,
                message_id,
                attempt.attempt_no,
                "failed",
                None,
                Some("provider_config_invalid"),
                Some(false),
            )
            .await?;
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
        // Stay `sending` with lease extended to the retry time and the
        // explicit retry marker set; the gate admits that marker
        // (retry_refence=false, marker cleared) instead of reconciling.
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
