use std::sync::Arc;

use chrono::{DateTime, Utc};
use open_engage_contracts::Config;
use serde_json::json;
use sqlx::PgPool;
use uuid::Uuid;

use open_engage_storage::delivery as store;

use crate::{EngineError, Result};

use super::*;

use open_engage_connectors::webhooks::{
    classify_status, deliver, signed_headers, webhook_backoff_secs, WEBHOOK_BACKOFF_SECS,
};

use super::policy::jitter_frac;
// ---------------------------------------------------------------------------
// Webhook job processing (ActivationPolicyGate; caps/quiet never apply)
// ---------------------------------------------------------------------------

async fn activation_gate(
    conn: &mut sqlx::PgConnection,
    cur: &Config,
    outbound: &store::OutboundRecord,
) -> Result<Option<String>> {
    let Some(user_id) = &outbound.subject_id else {
        return Ok(None);
    };
    let hashes = [
        hmac_hash(&cur.pii_hash_key, "webhook", user_id),
        hmac_hash(&cur.pii_hash_key, "", user_id),
    ];
    store::activation_block(conn, user_id, &hashes)
        .await
        .map_err(EngineError::from)
}

pub(super) async fn process_webhook_job(
    pool: &PgPool,
    cur: &Config,
    job: &store::JobRecord,
    job_lease: Uuid,
) -> Result<()> {
    let event_id_str = job
        .payload
        .get("webhook_event_id")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let Ok(event_id) = event_id_str.parse::<Uuid>() else {
        let mut tx = pool.begin().await.map_err(EngineError::from)?;
        let _ = store::complete_job(
            &mut tx,
            job.job_id,
            job_lease,
            &json!({"error": "bad_webhook_event_id"}),
        )
        .await;
        let _ = tx.commit().await;
        return Ok(());
    };
    claim_and_deliver(pool, cur, job, job_lease, event_id).await
}

async fn claim_and_deliver(
    pool: &PgPool,
    cur: &Config,
    job: &store::JobRecord,
    job_lease: Uuid,
    event_id: Uuid,
) -> Result<()> {
    #[allow(clippy::large_enum_variant)]
    enum Claim2 {
        Deliver {
            outbound: store::OutboundRecord,
            destination: store::DestinationRecord,
            lease: Uuid,
        },
        Done,
        Reschedule(DateTime<Utc>, String),
    }
    let claim = {
        let mut tx = pool.begin().await.map_err(EngineError::from)?;
        let outbound = store::get_outbound(&mut *tx, event_id).await?;
        let result = match outbound {
            None => Claim2::Done,
            Some(ob) if ob.status != "pending" && ob.status != "failed" => Claim2::Done,
            Some(ob) => {
                let dest = store::get_destination(&mut *tx, ob.destination_id).await?;
                match dest {
                    None => Claim2::Done,
                    Some(dest) if dest.status != "active" => {
                        let _ = store::cancel_outbound(&mut tx, event_id, "destination_disabled")
                            .await?;
                        Claim2::Done
                    }
                    Some(dest) => {
                        if store::count_delivering(&mut *tx, dest.destination_id).await?
                            >= dest.concurrency_limit as i64
                        {
                            Claim2::Reschedule(
                                Utc::now() + chrono::Duration::seconds(2),
                                "destination_concurrency".into(),
                            )
                        } else if let Some(reason) = activation_gate(&mut tx, cur, &ob).await? {
                            let _ = store::cancel_outbound(&mut tx, event_id, &reason).await?;
                            Claim2::Done
                        } else {
                            let lease = Uuid::now_v7();
                            let until = Utc::now()
                                + chrono::Duration::milliseconds(
                                    dest.timeout_ms.max(1000) as i64 + 30_000,
                                );
                            let ok = store::claim_outbound(&mut tx, event_id, lease, until).await?;
                            if ok {
                                Claim2::Deliver {
                                    outbound: ob,
                                    destination: dest,
                                    lease,
                                }
                            } else {
                                Claim2::Reschedule(
                                    Utc::now() + chrono::Duration::seconds(5),
                                    "claim_race".into(),
                                )
                            }
                        }
                    }
                }
            }
        };
        tx.commit().await.map_err(EngineError::from)?;
        result
    };
    match claim {
        Claim2::Done => {
            let mut tx = pool.begin().await.map_err(EngineError::from)?;
            let _ =
                store::complete_job(&mut tx, job.job_id, job_lease, &json!({"done": true})).await?;
            tx.commit().await.map_err(EngineError::from)?;
            Ok(())
        }
        Claim2::Reschedule(due, why) => {
            let mut tx = pool.begin().await.map_err(EngineError::from)?;
            let _ = store::reschedule_job(&mut tx, job.job_id, job_lease, due, &why).await?;
            tx.commit().await.map_err(EngineError::from)?;
            Ok(())
        }
        Claim2::Deliver {
            outbound,
            destination,
            lease,
        } => deliver_outbound(pool, cur, job, job_lease, &outbound, &destination, lease).await,
    }
}

async fn deliver_outbound(
    pool: &PgPool,
    cur: &Config,
    job: &store::JobRecord,
    job_lease: Uuid,
    outbound: &store::OutboundRecord,
    destination: &store::DestinationRecord,
    lease: Uuid,
) -> Result<()> {
    let secret = decrypt_secret(
        &cur.master_key,
        &destination.signing_secret_ciphertext,
        &destination.signing_secret_nonce,
    );
    let Some(secret) = secret else {
        let mut tx = pool.begin().await.map_err(EngineError::from)?;
        let _ = store::finish_outbound(
            &mut tx,
            outbound.webhook_event_id,
            lease,
            "dead",
            None,
            Some("secret_undecryptable"),
            None,
        )
        .await?;
        let _ = store::fail_job(
            &mut tx,
            job.job_id,
            job_lease,
            "secret_undecryptable",
            Utc::now(),
            true,
        )
        .await?;
        tx.commit().await.map_err(EngineError::from)?;
        return Ok(());
    };
    let raw_body = serde_json::to_vec(&outbound.payload).unwrap_or_default();
    let event_id = outbound
        .payload
        .get("event_id")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let timestamp = Utc::now().timestamp().to_string();
    let attempt_no = (outbound.attempts + 1) as u32;
    let headers = signed_headers(
        &secret,
        &event_id,
        &outbound.event_type,
        &outbound.webhook_event_id.to_string(),
        attempt_no,
        &timestamp,
        &raw_body,
    );
    let mut policy = SsrfPolicy::from_env();
    policy.allow_insecure_loopback = policy.allow_insecure_loopback || cur.allow_insecure_webhooks;
    let resolver: Arc<dyn DnsResolver> = Arc::new(SystemResolver);
    let req = open_engage_connectors::webhooks::WebhookRequest {
        url: destination.endpoint_url.clone(),
        body: raw_body,
        headers,
        timeout_ms: destination.timeout_ms.max(100) as u64,
    };
    let result = deliver(&policy, resolver.as_ref(), &req).await;
    let attempts_total = outbound.attempts + 1;
    let max_attempts = destination.max_attempts.max(1);
    let mut tx = pool.begin().await.map_err(EngineError::from)?;
    if let Ok(outcome) = &result {
        let headers_json =
            serde_json::to_value(&outcome.headers).unwrap_or_else(|_| serde_json::json!({}));
        let body_text = String::from_utf8_lossy(&outcome.body_preview).to_string();
        if let store::ProviderResponseCapture::Failed { sqlstate } =
            store::capture_scoped_provider_response(
                &mut tx,
                "webhook",
                &outbound.webhook_event_id.to_string(),
                outbound.subject_id.as_deref(),
                None,
                None,
                Some(outcome.status as i32),
                &headers_json,
                Some(&body_text),
            )
            .await?
        {
            tracing::error!(
                webhook_event_id = %outbound.webhook_event_id,
                destination_id = %outbound.destination_id,
                sqlstate = %sqlstate.as_deref().unwrap_or("unavailable"),
                "webhook response audit capture failed"
            );
        }
    }
    match result {
        Ok(outcome) if classify_status(outcome.status) == "success" => {
            let _ = store::finish_outbound(
                &mut tx,
                outbound.webhook_event_id,
                lease,
                "delivered",
                Some(outcome.status as i32),
                None,
                None,
            )
            .await?;
            let _ =
                store::complete_job(&mut tx, job.job_id, job_lease, &json!({"delivered": true}))
                    .await?;
        }
        Ok(outcome) if classify_status(outcome.status) == "retryable" => {
            let error = format!("http status {}", outcome.status);
            retry_or_dead(
                &mut tx,
                job,
                job_lease,
                outbound,
                lease,
                attempts_total,
                max_attempts,
                Some(outcome.status as i32),
                &error,
                outcome.retry_after_secs,
            )
            .await?;
        }
        Ok(outcome) => {
            let error = format!("http status {}", outcome.status);
            let _ = store::finish_outbound(
                &mut tx,
                outbound.webhook_event_id,
                lease,
                "dead",
                Some(outcome.status as i32),
                Some(&error),
                None,
            )
            .await?;
            let _ =
                store::fail_job(&mut tx, job.job_id, job_lease, &error, Utc::now(), true).await?;
        }
        Err(DeliverError::Blocked(reason)) => {
            let error = format!("destination_url_blocked:{reason}");
            let _ = store::finish_outbound(
                &mut tx,
                outbound.webhook_event_id,
                lease,
                "dead",
                None,
                Some(&error),
                None,
            )
            .await?;
            let _ =
                store::fail_job(&mut tx, job.job_id, job_lease, &error, Utc::now(), true).await?;
        }
        Err(DeliverError::Permanent(msg)) => {
            let _ = store::finish_outbound(
                &mut tx,
                outbound.webhook_event_id,
                lease,
                "dead",
                None,
                Some(&msg),
                None,
            )
            .await?;
            let _ = store::fail_job(&mut tx, job.job_id, job_lease, &msg, Utc::now(), true).await?;
        }
        Err(DeliverError::Retryable(msg)) => {
            let error = msg.chars().take(500).collect::<String>();
            retry_or_dead(
                &mut tx,
                job,
                job_lease,
                outbound,
                lease,
                attempts_total,
                max_attempts,
                None,
                &error,
                None,
            )
            .await?;
        }
    }
    tx.commit().await.map_err(EngineError::from)?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn retry_or_dead(
    tx: &mut sqlx::PgConnection,
    job: &store::JobRecord,
    job_lease: Uuid,
    outbound: &store::OutboundRecord,
    lease: Uuid,
    attempts_total: i32,
    max_attempts: i32,
    http_status: Option<i32>,
    error: &str,
    retry_after_secs: Option<u64>,
) -> Result<()> {
    if attempts_total >= max_attempts || job.attempt >= job.max_attempts {
        store::finish_outbound(
            tx,
            outbound.webhook_event_id,
            lease,
            "dead",
            http_status,
            Some(error),
            None,
        )
        .await?;
        store::fail_job(tx, job.job_id, job_lease, error, Utc::now(), true).await?;
        return Ok(());
    }
    let mut delay = webhook_backoff_secs(attempts_total as u32, jitter_frac(0.2));
    if let Some(ra) = retry_after_secs {
        delay = delay.max(ra.min(WEBHOOK_BACKOFF_SECS[6]));
    }
    let due = Utc::now() + chrono::Duration::seconds(delay as i64);
    store::finish_outbound(
        tx,
        outbound.webhook_event_id,
        lease,
        "failed",
        http_status,
        Some(error),
        Some(due),
    )
    .await?;
    store::fail_job(tx, job.job_id, job_lease, error, due, false).await?;
    Ok(())
}
