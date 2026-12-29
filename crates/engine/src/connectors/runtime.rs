//! Provider dispatch for one claimed connector delivery. All credential
//! decryption and provider HTTPS calls happen outside any transaction;
//! results are persisted in one short, lease-fenced transaction that also
//! completes the job. Erasure removals take a separate trusted path; normal
//! work is gated by current eligibility and segment membership before I/O.

use chrono::Utc;
use open_engage_connectors::providers::{
    self, common as pcommon, AudienceBatch, AudienceOp, BatchOutcome, EventBatch, EventItem,
    NotificationBatch, ProviderError, RecordBatch, RecordOp,
};
use open_engage_contracts::Config;
use serde_json::{json, Map, Value};
use sqlx::PgPool;
use uuid::Uuid;

use open_engage_storage::delivery as store;
use store::{
    ConnectionRecord, ConnectorDeliveryRecord, DeliveryFinish, FlowPatch, FlowRecord, JobRecord,
};

use super::pii;
use super::privacy::{self, DispatchDecision};
use super::removal;
use super::snapshot;
use super::{backoff_secs, event_occurred_at, extract_user_ids, notification_vars};

fn decrypt_credentials(cfg: &Config, conn: &ConnectionRecord) -> Option<Value> {
    crate::delivery::decrypt_secret(
        &cfg.master_key,
        &conn.credentials_ciphertext,
        &conn.credentials_nonce,
    )
    .and_then(|s| serde_json::from_str::<Value>(&s).ok())
}

fn is_snapshot_child(d: &ConnectorDeliveryRecord) -> bool {
    d.payload
        .get("snapshot_parent")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.is_empty())
}

/// Remove PII-shaped keys from stored previews. Provider adapters already
/// redact secrets, but hashed/auxiliary request payloads can still embed IP,
/// user-agent or source URLs; those must never be persisted in the ledger.
pub(crate) fn sanitize_preview(value: &Value) -> Value {
    match value {
        Value::Object(obj) => {
            let mut out = Map::new();
            for (key, child) in obj {
                let lower = key.to_lowercase();
                let forbidden = lower.contains("email")
                    || lower.contains("phone")
                    || lower.contains("token")
                    || lower.contains("secret")
                    || lower.contains("password")
                    || lower.contains("authorization")
                    || lower.contains("cookie")
                    || lower.contains("ip_address")
                    || lower.contains("user_agent")
                    || lower.contains("event_source_url")
                    || lower == "fbc"
                    || lower == "fbp";
                if forbidden {
                    continue;
                }
                out.insert(key.clone(), sanitize_preview(child));
            }
            Value::Object(out)
        }
        Value::Array(arr) => Value::Array(arr.iter().map(sanitize_preview).collect()),
        other => other.clone(),
    }
}

fn normalize_failure_summary(value: &Value) -> Vec<Value> {
    value.as_array().cloned().unwrap_or_default()
}

#[derive(Debug, Clone, Default)]
struct OutcomeAdjust {
    excluded: i32,
    failure_entries: Vec<Value>,
    preview_extra: Map<String, Value>,
}

impl OutcomeAdjust {
    fn from_decision(decision: &DispatchDecision) -> Self {
        let mut failure_entries = Vec::new();
        if let Some(arr) = decision.gated_failure_summary().as_array() {
            failure_entries.extend(arr.iter().cloned());
        }
        let mut preview_extra = Map::new();
        preview_extra.insert("gating".to_string(), decision.gated_preview());
        Self {
            excluded: i32::try_from(decision.gated.len()).unwrap_or(i32::MAX),
            failure_entries,
            preview_extra,
        }
    }

    fn add_excluded(&mut self, reason: &str, count: usize) {
        if count == 0 {
            return;
        }
        let n = i32::try_from(count).unwrap_or(i32::MAX);
        self.excluded = self.excluded.saturating_add(n);
        self.failure_entries.push(json!({
            "reason": reason,
            "count": n,
            "retriable": false
        }));
        self.preview_extra
            .insert(format!("excluded_{reason}"), json!(n));
    }

    fn preview_with(&self, base: &Value) -> Value {
        let mut map = base.as_object().cloned().unwrap_or_default();
        for (k, v) in &self.preview_extra {
            map.insert(k.clone(), v.clone());
        }
        sanitize_preview(&Value::Object(map))
    }

    fn apply_to_outcome(&self, outcome: &mut BatchOutcome) {
        if self.excluded <= 0 && self.failure_entries.is_empty() {
            return;
        }
        let provider_item = outcome.item_count.max(0);
        let total = provider_item.saturating_add(self.excluded);
        let mut failed = outcome.failed_count.max(0).saturating_add(self.excluded);
        let missing = total
            .saturating_sub(outcome.success_count.max(0))
            .saturating_sub(failed);
        failed = failed.saturating_add(missing);
        outcome.item_count = total;
        outcome.failed_count = failed;
        let mut summary = normalize_failure_summary(&outcome.failure_summary);
        summary.extend(self.failure_entries.iter().cloned());
        outcome.failure_summary = Value::Array(summary);
        outcome.request_preview = self.preview_with(&outcome.request_preview);
    }
}

fn normalize_outcome(mut outcome: BatchOutcome, d: &ConnectorDeliveryRecord) -> BatchOutcome {
    // A provider that accepted nothing, or returned fewer counted items than
    // the batch, must never be reported as a successful delivery.
    let declared = d.item_count.max(0);
    if outcome.item_count <= 0 && declared > 0 {
        outcome.item_count = declared;
    }
    if outcome.success_count < 0 {
        outcome.success_count = 0;
    }
    if outcome.success_count + outcome.failed_count != outcome.item_count {
        let accounted = outcome.success_count.saturating_add(outcome.failed_count);
        if outcome.item_count > accounted {
            outcome.failed_count = outcome
                .failed_count
                .saturating_add(outcome.item_count.saturating_sub(accounted));
        }
    }
    if outcome.success_count == 0 && outcome.failed_count == 0 && outcome.item_count > 0 {
        outcome.failed_count = outcome.item_count;
        let mut summary = normalize_failure_summary(&outcome.failure_summary);
        if !summary
            .iter()
            .any(|item| item.get("reason").and_then(Value::as_str) == Some("no_accepted_items"))
        {
            summary.push(json!({
                "reason": "no_accepted_items",
                "count": outcome.item_count,
                "retriable": false
            }));
        }
        outcome.failure_summary = Value::Array(summary);
    }
    outcome.request_preview = sanitize_preview(&outcome.request_preview);
    outcome.response_preview = sanitize_preview(&outcome.response_preview);
    outcome
}

async fn complete_in_tx(
    tx: &mut sqlx::PgConnection,
    job: &JobRecord,
    job_lease: Uuid,
    result: &Value,
) -> crate::Result<()> {
    let _ = store::complete_job(tx, job.job_id, job_lease, result).await?;
    Ok(())
}

async fn update_flow_finish_tx(
    tx: &mut sqlx::PgConnection,
    flow: &FlowRecord,
    d: &ConnectorDeliveryRecord,
    finish: &DeliveryFinish,
) -> crate::Result<()> {
    if is_snapshot_child(d) {
        // Parent aggregation owns flow-level last run/success for snapshots.
        return Ok(());
    }
    store::set_flow_last_run(tx, flow.flow_id, finish.last_error.as_deref()).await?;
    if matches!(finish.status.as_str(), "delivered" | "partial") {
        store::set_flow_last_success(tx, flow.flow_id, &finish.status).await?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn finish_and_complete_fenced(
    pool: &PgPool,
    cfg: &Config,
    job: &JobRecord,
    job_lease: Uuid,
    flow: &FlowRecord,
    conn: &ConnectionRecord,
    d: &ConnectorDeliveryRecord,
    delivery_lease: Uuid,
    finish: &DeliveryFinish,
    outcome_updates: Option<&(Value, Option<Value>)>,
    result: &Value,
) -> crate::Result<bool> {
    let encrypted = outcome_updates
        .and_then(|(_, creds)| creds.as_ref())
        .and_then(|v| crate::delivery::encrypt_secret(&cfg.master_key, &v.to_string()));
    let mut tx = pool.begin().await?;
    let updated =
        store::finish_delivery_fenced(&mut tx, d.delivery_id, delivery_lease, finish).await?;
    if !updated {
        tx.rollback().await?;
        return Ok(false);
    }
    if let Some((target_updates, _)) = outcome_updates {
        apply_outcome_updates(&mut tx, flow, conn, target_updates, encrypted.as_ref()).await?;
    }
    update_flow_finish_tx(&mut tx, flow, d, finish).await?;
    complete_in_tx(&mut tx, job, job_lease, result).await?;
    tx.commit().await?;
    Ok(true)
}

#[allow(clippy::too_many_arguments)]
async fn cancel_and_complete(
    pool: &PgPool,
    job: &JobRecord,
    job_lease: Uuid,
    flow: Option<&FlowRecord>,
    d: &ConnectorDeliveryRecord,
    delivery_lease: Uuid,
    reason: &str,
    extra_summary: Vec<Value>,
    request_preview: Value,
) -> crate::Result<()> {
    let n = d.item_count.max(1);
    let mut summary = vec![json!({
        "reason": reason,
        "count": n,
        "retriable": false
    })];
    summary.extend(extra_summary);
    let finish = DeliveryFinish {
        status: "cancelled".to_string(),
        last_status_code: None,
        last_error: Some(reason.to_string()),
        provider_ref: None,
        item_count: d.item_count,
        success_count: 0,
        failed_count: 0,
        failure_summary: Value::Array(summary),
        request_preview: sanitize_preview(&request_preview),
        response_preview: json!({"note": "cancelled before provider dispatch"}),
    };
    let mut tx = pool.begin().await?;
    let updated =
        store::finish_delivery_fenced(&mut tx, d.delivery_id, delivery_lease, &finish).await?;
    if !updated {
        tx.rollback().await?;
        return Ok(());
    }
    if let Some(flow) = flow {
        update_flow_finish_tx(&mut tx, flow, d, &finish).await?;
    }
    let result =
        json!({"status": "cancelled", "delivery_id": d.delivery_id.to_string(), "reason": reason});
    complete_in_tx(&mut tx, job, job_lease, &result).await?;
    tx.commit().await?;
    Ok(())
}

fn top_failure_reason(summary: &Value) -> Option<String> {
    summary
        .as_array()
        .and_then(|arr| arr.first())
        .and_then(|item| item.get("reason"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// Persist auto-created target fields (e.g. `audience_id`) and refreshed
/// credentials from a provider outcome. Target merge is fenced on the flow
/// target and effective connection config the worker loaded, so a stale
/// async response cannot overwrite a newer destination.
async fn apply_outcome_updates(
    tx: &mut sqlx::PgConnection,
    flow: &FlowRecord,
    conn: &ConnectionRecord,
    target_updates: &Value,
    encrypted_credentials: Option<&(Vec<u8>, Vec<u8>)>,
) -> crate::Result<()> {
    let has_updates = target_updates
        .as_object()
        .is_some_and(|obj| !obj.is_empty());
    if has_updates {
        if let Some(merged) = store::merge_flow_target_guarded(
            tx,
            flow.flow_id,
            flow.connection_id,
            conn.secret_version,
            &flow.target,
            &conn.public_config,
            target_updates,
        )
        .await?
        {
            if merged.status == "active" {
                let fingerprint = store::flow_fingerprint(
                    &merged.kind,
                    &merged.target,
                    merged.connection_id,
                    conn.secret_version,
                    &conn.public_config,
                );
                store::record_flow_test(tx, flow.flow_id, &fingerprint, true, None).await?;
            }
        }
    }
    if let Some((ct, nonce)) = encrypted_credentials {
        store::save_connection_credentials(tx, conn.connection_id, ct, nonce).await?;
    }
    Ok(())
}

fn retryable_summary(summary: &Value) -> bool {
    summary.as_array().is_some_and(|arr| {
        arr.iter()
            .any(|item| item.get("retriable").and_then(Value::as_bool) == Some(true))
    })
}

/// Schedule the next attempt: lease-fenced delivery reschedule, complete the
/// current job and insert a fresh retry job — in the caller's transaction.
#[allow(clippy::too_many_arguments)]
async fn schedule_retry_in_tx(
    tx: &mut sqlx::PgConnection,
    job: &JobRecord,
    job_lease: Uuid,
    d: &ConnectorDeliveryRecord,
    delivery_lease: Uuid,
    due_at: chrono::DateTime<Utc>,
    status_code: Option<i32>,
    error: &str,
    response_preview: &Value,
) -> crate::Result<bool> {
    let updated = store::reschedule_delivery_fenced(
        tx,
        d.delivery_id,
        delivery_lease,
        due_at,
        status_code,
        error,
        &sanitize_preview(response_preview),
    )
    .await?;
    if !updated {
        return Ok(false);
    }
    let result = json!({"retry_at": due_at.to_rfc3339(), "delivery_id": d.delivery_id.to_string()});
    let completed = store::complete_job(tx, job.job_id, job_lease, &result).await?;
    if !completed {
        return Ok(false);
    }
    let dedupe_key = format!(
        "connector:retry:{}:{}:{}",
        d.delivery_id.simple(),
        d.attempts,
        Uuid::now_v7().simple()
    );
    store::insert_job(
        tx,
        "connector.deliver",
        &json!({"delivery_id": d.delivery_id.to_string()}),
        Some(&dedupe_key),
        d.max_attempts,
        Some(due_at),
    )
    .await?;
    Ok(true)
}

#[allow(clippy::too_many_arguments)]
async fn handle_outcome(
    pool: &PgPool,
    cfg: &Config,
    d: &ConnectorDeliveryRecord,
    job: &JobRecord,
    job_lease: Uuid,
    delivery_lease: Uuid,
    flow: &FlowRecord,
    conn: &ConnectionRecord,
    outcome: BatchOutcome,
) -> crate::Result<()> {
    let outcome = normalize_outcome(outcome, d);
    let (final_status, needs_retry): (&str, bool) =
        if outcome.success_count > 0 && outcome.failed_count <= 0 {
            ("delivered", false)
        } else if outcome.success_count > 0 {
            ("partial", false)
        } else {
            let retriable_hint = retryable_summary(&outcome.failure_summary)
                || matches!(outcome.status_code, 408 | 425 | 429)
                || outcome.status_code >= 500;
            if retriable_hint && d.attempts < d.max_attempts {
                ("failed", true)
            } else {
                ("dead", false)
            }
        };

    if needs_retry {
        let delay = backoff_secs(d.attempts, None, d.delivery_id);
        let due_at = Utc::now() + chrono::Duration::seconds(delay as i64);
        let last_error = top_failure_reason(&outcome.failure_summary)
            .unwrap_or_else(|| format!("{} failed", outcome.failed_count));
        let encrypted = outcome
            .new_credentials
            .as_ref()
            .and_then(|v| crate::delivery::encrypt_secret(&cfg.master_key, &v.to_string()));
        let mut tx = pool.begin().await?;
        apply_outcome_updates(
            &mut tx,
            flow,
            conn,
            &outcome.target_updates,
            encrypted.as_ref(),
        )
        .await?;
        let scheduled = schedule_retry_in_tx(
            &mut tx,
            job,
            job_lease,
            d,
            delivery_lease,
            due_at,
            Some(i32::from(outcome.status_code)),
            &last_error,
            &outcome.response_preview,
        )
        .await?;
        if scheduled {
            tx.commit().await?;
        } else {
            tx.rollback().await?;
            tracing::warn!(delivery_id=%d.delivery_id, "connector retry skipped: lease lost");
        }
        return Ok(());
    }

    let last_error = if final_status == "delivered" {
        None
    } else {
        Some(
            top_failure_reason(&outcome.failure_summary)
                .unwrap_or_else(|| format!("{} failed", outcome.failed_count)),
        )
    };
    let finish = DeliveryFinish {
        status: final_status.to_string(),
        last_status_code: Some(i32::from(outcome.status_code)),
        last_error: last_error.clone(),
        provider_ref: outcome.provider_ref.clone(),
        item_count: outcome.item_count,
        success_count: outcome.success_count,
        failed_count: outcome.failed_count,
        failure_summary: outcome.failure_summary.clone(),
        request_preview: outcome.request_preview.clone(),
        response_preview: outcome.response_preview.clone(),
    };
    let result = json!({"status": final_status, "delivery_id": d.delivery_id.to_string()});
    let updates = (
        outcome.target_updates.clone(),
        outcome.new_credentials.clone(),
    );
    let updated = finish_and_complete_fenced(
        pool,
        cfg,
        job,
        job_lease,
        flow,
        conn,
        d,
        delivery_lease,
        &finish,
        Some(&updates),
        &result,
    )
    .await?;
    if !updated {
        tracing::warn!(delivery_id=%d.delivery_id, "connector finish skipped: lease lost");
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn handle_provider_error(
    pool: &PgPool,
    cfg: &Config,
    d: &ConnectorDeliveryRecord,
    job: &JobRecord,
    job_lease: Uuid,
    delivery_lease: Uuid,
    flow: &FlowRecord,
    conn: &ConnectionRecord,
    error: ProviderError,
) -> crate::Result<()> {
    let safe = error.safe_message();
    let status_code = error.status_code().map(i32::from);
    let n = d.item_count.max(1);

    if error.is_auth_invalid() {
        let finish = DeliveryFinish {
            status: "dead".to_string(),
            last_status_code: status_code,
            last_error: Some(safe.clone()),
            provider_ref: None,
            item_count: n,
            success_count: 0,
            failed_count: n,
            failure_summary: json!([{"reason": "auth_invalid", "count": n, "retriable": false}]),
            request_preview: sanitize_preview(&d.request_preview),
            response_preview: json!({"status": error.status_code(), "error": safe}),
        };
        let mut tx = pool.begin().await?;
        store::mark_connection_auth_failed(&mut tx, conn.connection_id, &safe).await?;
        let updated =
            store::finish_delivery_fenced(&mut tx, d.delivery_id, delivery_lease, &finish).await?;
        if updated {
            update_flow_finish_tx(&mut tx, flow, d, &finish).await?;
            let result = json!({"error": "auth_invalid", "delivery_id": d.delivery_id.to_string()});
            complete_in_tx(&mut tx, job, job_lease, &result).await?;
        }
        tx.commit().await?;
        return Ok(());
    }

    let is_ambiguous = matches!(error, ProviderError::Ambiguous(_));
    let retryable = matches!(error, ProviderError::Retryable { .. });
    if is_ambiguous {
        let finish = DeliveryFinish {
            status: "dead".to_string(),
            last_status_code: status_code,
            last_error: Some(store::AMBIGUOUS_FAILURE_REASON.to_string()),
            provider_ref: None,
            item_count: n,
            success_count: 0,
            failed_count: n,
            failure_summary: json!([{
                "reason": store::AMBIGUOUS_FAILURE_REASON,
                "count": n,
                "retriable": false
            }]),
            request_preview: sanitize_preview(&d.request_preview),
            response_preview: json!({"status": error.status_code(), "error": safe, "ambiguous": true}),
        };
        let result = json!({
            "status": "dead",
            "delivery_id": d.delivery_id.to_string(),
            "error": store::AMBIGUOUS_FAILURE_REASON
        });
        let _ = finish_and_complete_fenced(
            pool,
            cfg,
            job,
            job_lease,
            flow,
            conn,
            d,
            delivery_lease,
            &finish,
            None,
            &result,
        )
        .await?;
        return Ok(());
    }

    if retryable && d.attempts < d.max_attempts {
        let delay = backoff_secs(d.attempts, error.retry_after_secs(), d.delivery_id);
        let due_at = Utc::now() + chrono::Duration::seconds(delay as i64);
        let preview = json!({"status": error.status_code(), "error": safe});
        let mut tx = pool.begin().await?;
        let scheduled = schedule_retry_in_tx(
            &mut tx,
            job,
            job_lease,
            d,
            delivery_lease,
            due_at,
            status_code,
            &safe,
            &preview,
        )
        .await?;
        if scheduled {
            tx.commit().await?;
        } else {
            tx.rollback().await?;
            tracing::warn!(delivery_id=%d.delivery_id, "connector error retry skipped: lease lost");
        }
        return Ok(());
    }

    let reason_tag = match &error {
        ProviderError::Config(_) => "provider_config",
        _ if retryable => "max_attempts_exhausted",
        _ => "provider_permanent",
    };
    let finish = DeliveryFinish {
        status: "dead".to_string(),
        last_status_code: status_code,
        last_error: Some(safe.clone()),
        provider_ref: None,
        item_count: n,
        success_count: 0,
        failed_count: n,
        failure_summary: json!([{"reason": reason_tag, "count": n, "retriable": false}]),
        request_preview: sanitize_preview(&d.request_preview),
        response_preview: json!({"status": error.status_code(), "error": safe}),
    };
    let result = json!({"status": "dead", "delivery_id": d.delivery_id.to_string(), "error": safe});
    let _ = finish_and_complete_fenced(
        pool,
        cfg,
        job,
        job_lease,
        flow,
        conn,
        d,
        delivery_lease,
        &finish,
        None,
        &result,
    )
    .await?;
    Ok(())
}

async fn erasure_pause_action_required(
    pool: &PgPool,
    job: &JobRecord,
    job_lease: Uuid,
    flow: &FlowRecord,
    d: &ConnectorDeliveryRecord,
    delivery_lease: Uuid,
    reason: &str,
) -> crate::Result<()> {
    let n = d.item_count.max(1);
    let finish = DeliveryFinish {
        status: "dead".to_string(),
        last_status_code: None,
        last_error: Some(reason.to_string()),
        provider_ref: None,
        item_count: n,
        success_count: 0,
        failed_count: n,
        failure_summary: json!([{
            "reason": "erasure_action_required",
            "count": n,
            "retriable": false
        }]),
        request_preview: json!({
            "kind": "erasure_removal",
            "reason": reason,
            "item_count": n
        }),
        response_preview: json!({"action_required": reason}),
    };
    let mut tx = pool.begin().await?;
    let updated =
        store::finish_delivery_fenced(&mut tx, d.delivery_id, delivery_lease, &finish).await?;
    if updated {
        store::set_flow_last_run(&mut tx, flow.flow_id, Some(reason)).await?;
        let result = json!({
            "status": "dead",
            "delivery_id": d.delivery_id.to_string(),
            "error": reason
        });
        complete_in_tx(&mut tx, job, job_lease, &result).await?;
    }
    tx.commit().await?;
    Ok(())
}

pub(crate) async fn process_delivery(
    pool: &PgPool,
    cfg: &Config,
    job: &JobRecord,
    job_lease: Uuid,
    d: &ConnectorDeliveryRecord,
    client: &reqwest::Client,
) -> crate::Result<()> {
    let delivery_lease = match d.lease_id {
        Some(lease) => lease,
        None => {
            return Err(crate::EngineError::Conflict(
                "connector delivery has no active lease".to_string(),
            ));
        }
    };
    let flow_opt = store::get_flow(pool, d.flow_id).await?;
    let connection_id = if d.connection_id == Uuid::nil() {
        flow_opt
            .as_ref()
            .map(|flow| flow.connection_id)
            .unwrap_or(d.connection_id)
    } else {
        d.connection_id
    };
    let conn_opt = store::get_connection(pool, connection_id).await?;
    let (Some(flow), Some(conn)) = (flow_opt, conn_opt) else {
        cancel_and_complete(
            pool,
            job,
            job_lease,
            None,
            d,
            delivery_lease,
            "flow_or_connection_missing",
            Vec::new(),
            json!({}),
        )
        .await?;
        return Ok(());
    };

    // Trusted erasure obligations are independent of pause/test/eligibility
    // and carry hashed identifiers only. Never let pause turn them into
    // success; record action required when target/credentials are unavailable.
    if removal::is_erasure_removal(&d.payload) {
        if flow.kind != "audience_sync" {
            return erasure_pause_action_required(
                pool,
                job,
                job_lease,
                &flow,
                d,
                delivery_lease,
                "erasure_removal_requires_audience_flow",
            )
            .await;
        }
        let Some(credentials) = decrypt_credentials(cfg, &conn) else {
            return erasure_pause_action_required(
                pool,
                job,
                job_lease,
                &flow,
                d,
                delivery_lease,
                "erasure_credentials_unavailable",
            )
            .await;
        };
        if !removal::erasure_target_ready(&conn.provider, &flow.target, &conn.public_config) {
            return erasure_pause_action_required(
                pool,
                job,
                job_lease,
                &flow,
                d,
                delivery_lease,
                "erasure_removal_remote_target_missing",
            )
            .await;
        }
        let conn_config = conn.public_config.clone();
        let target = flow.target.clone();
        let result = removal::send_erasure_removal(
            client,
            &conn.provider,
            &target,
            &conn_config,
            &credentials,
            &d.payload,
        )
        .await;
        return match result {
            Ok(outcome) => {
                handle_outcome(
                    pool,
                    cfg,
                    d,
                    job,
                    job_lease,
                    delivery_lease,
                    &flow,
                    &conn,
                    outcome,
                )
                .await
            }
            Err(error) => {
                handle_provider_error(
                    pool,
                    cfg,
                    d,
                    job,
                    job_lease,
                    delivery_lease,
                    &flow,
                    &conn,
                    error,
                )
                .await
            }
        };
    }

    if flow.status != "active" || conn.status != "connected" {
        let reason = if conn.status == "connected"
            && flow.status == "paused"
            && !store::flow_tested_ok(&flow, &conn)
        {
            "flow_test_required"
        } else {
            "flow_not_active_or_connection_inactive"
        };
        cancel_and_complete(
            pool,
            job,
            job_lease,
            Some(&flow),
            d,
            delivery_lease,
            reason,
            Vec::new(),
            json!({}),
        )
        .await?;
        return Ok(());
    }

    if !store::flow_tested_ok(&flow, &conn) {
        let mut tx = pool.begin().await?;
        let finish = DeliveryFinish {
            status: "cancelled".to_string(),
            last_status_code: None,
            last_error: Some("flow_test_required".to_string()),
            provider_ref: None,
            item_count: d.item_count,
            success_count: 0,
            failed_count: 0,
            failure_summary: json!([{
                "reason": "flow_test_required",
                "count": d.item_count.max(1),
                "retriable": false
            }]),
            request_preview: json!({}),
            response_preview: json!({"note": "cancelled before provider dispatch"}),
        };
        let updated =
            store::finish_delivery_fenced(&mut tx, d.delivery_id, delivery_lease, &finish).await?;
        if updated {
            let patch = FlowPatch {
                status: Some("paused".to_string()),
                tested_config_sha256: Some(None),
                last_error: Some("Settings changed — run flow test before activating".to_string()),
                ..Default::default()
            };
            store::update_flow(&mut tx, flow.flow_id, &patch).await?;
            if !is_snapshot_child(d) {
                store::set_flow_last_run(&mut tx, flow.flow_id, Some("flow_test_required")).await?;
            }
            let result = json!({
                "status": "cancelled",
                "delivery_id": d.delivery_id.to_string(),
                "reason": "flow_test_required"
            });
            complete_in_tx(&mut tx, job, job_lease, &result).await?;
        }
        tx.commit().await?;
        return Ok(());
    }

    let Some(credentials) = decrypt_credentials(cfg, &conn) else {
        let n = d.item_count.max(1);
        let finish = DeliveryFinish {
            status: "dead".to_string(),
            last_status_code: None,
            last_error: Some("credential_decrypt_failed".to_string()),
            provider_ref: None,
            item_count: n,
            success_count: 0,
            failed_count: n,
            failure_summary: json!([{"reason": "credential_decrypt_failed", "count": n, "retriable": false}]),
            request_preview: sanitize_preview(&d.request_preview),
            response_preview: json!({}),
        };
        let result = json!({"status": "dead", "delivery_id": d.delivery_id.to_string(), "error": "credential_decrypt_failed"});
        let _ = finish_and_complete_fenced(
            pool,
            cfg,
            job,
            job_lease,
            &flow,
            &conn,
            d,
            delivery_lease,
            &finish,
            None,
            &result,
        )
        .await?;
        return Ok(());
    };

    if d.kind == "audience_snapshot" {
        return snapshot::expand_snapshot(pool, d, job, job_lease, delivery_lease, &flow, &conn)
            .await;
    }

    let target = flow.target.clone();
    let conn_config = conn.public_config.clone();
    let is_remove = flow.kind == "audience_sync" && d.op == "remove";

    if flow.kind == "audience_sync" && d.op == "replace" {
        return cancel_and_complete(
            pool,
            job,
            job_lease,
            Some(&flow),
            d,
            delivery_lease,
            "replace_sync_unsupported",
            Vec::new(),
            json!({"note": "destructive replace batches are blocked"}),
        )
        .await;
    }
    if is_remove && !removal::erasure_target_ready(&conn.provider, &target, &conn_config) {
        let n = d.item_count.max(1);
        let finish = DeliveryFinish {
            status: "dead".to_string(),
            last_status_code: None,
            last_error: Some("target_audience_missing".to_string()),
            provider_ref: None,
            item_count: n,
            success_count: 0,
            failed_count: n,
            failure_summary: json!([{
                "reason": "target_audience_missing",
                "count": n,
                "retriable": false
            }]),
            request_preview: json!({
                "kind": "remove_target_preflight",
                "item_count": n
            }),
            response_preview: json!({"action_required": "existing target audience is required for removals"}),
        };
        let result = json!({
            "status": "dead",
            "delivery_id": d.delivery_id.to_string(),
            "error": "target_audience_missing"
        });
        let _ = finish_and_complete_fenced(
            pool,
            cfg,
            job,
            job_lease,
            &flow,
            &conn,
            d,
            delivery_lease,
            &finish,
            None,
            &result,
        )
        .await?;
        return Ok(());
    }

    if conn.provider == "google_ads" && flow.kind == "audience_sync" && !is_remove {
        let user_data_ok =
            target.get("ad_user_data_consent").and_then(Value::as_str) == Some("GRANTED");
        let personalization_ok = target
            .get("ad_personalization_consent")
            .and_then(Value::as_str)
            == Some("GRANTED");
        if !user_data_ok || !personalization_ok {
            let n = d.item_count.max(1);
            let finish = DeliveryFinish {
                status: "dead".to_string(),
                last_status_code: None,
                last_error: Some("google_ads_consent_not_granted".to_string()),
                provider_ref: None,
                item_count: n,
                success_count: 0,
                failed_count: n,
                failure_summary: json!([{
                    "reason": "google_ads_consent_not_granted",
                    "count": n,
                    "retriable": false
                }]),
                request_preview: json!({
                    "kind": "google_ads_consent_preflight",
                    "item_count": n,
                    "ad_user_data_consent_granted": user_data_ok,
                    "ad_personalization_consent_granted": personalization_ok
                }),
                response_preview: json!({"action_required": "explicit Google Ads consents must be GRANTED"}),
            };
            let result = json!({
                "status": "dead",
                "delivery_id": d.delivery_id.to_string(),
                "error": "google_ads_consent_not_granted"
            });
            let _ = finish_and_complete_fenced(
                pool,
                cfg,
                job,
                job_lease,
                &flow,
                &conn,
                d,
                delivery_lease,
                &finish,
                None,
                &result,
            )
            .await?;
            return Ok(());
        }
    }

    let user_ids = extract_user_ids(&d.payload, d.subject_id.as_deref());
    let original_count = d
        .item_count
        .max(i32::try_from(user_ids.len()).unwrap_or(i32::MAX))
        .max(1);

    let mut adjust = OutcomeAdjust::default();
    let mut effective_user_ids = user_ids.clone();
    let mut decision: Option<DispatchDecision> = None;

    if !is_remove {
        let dcs = privacy::evaluate_dispatch(pool, &flow.kind, &conn.provider, &effective_user_ids)
            .await?;
        if dcs.all_gated() {
            let n = d.item_count.max(dcs.gated_count() as i32).max(1);
            let finish = DeliveryFinish {
                status: "cancelled".to_string(),
                last_status_code: None,
                last_error: Some(privacy::GATED_FAILURE_REASON.to_string()),
                provider_ref: None,
                item_count: n,
                success_count: 0,
                failed_count: 0,
                failure_summary: dcs.gated_failure_summary(),
                request_preview: dcs.gated_preview(),
                response_preview: json!({"note": "cancelled before provider dispatch; eligibility gated"}),
            };
            let result = json!({
                "status": "cancelled",
                "delivery_id": d.delivery_id.to_string(),
                "reason": privacy::GATED_FAILURE_REASON
            });
            let updated = finish_and_complete_fenced(
                pool,
                cfg,
                job,
                job_lease,
                &flow,
                &conn,
                d,
                delivery_lease,
                &finish,
                None,
                &result,
            )
            .await?;
            if !updated {
                tracing::warn!(delivery_id=%d.delivery_id, "gated cancel skipped: lease lost");
            }
            return Ok(());
        }
        if dcs.gated_count() > 0 {
            adjust = OutcomeAdjust::from_decision(&dcs);
            effective_user_ids = dcs.allowed.clone();
        }
        decision = Some(dcs);
    }
    let _ = &decision;

    // Segment-bound work is fenced against current membership. Journey steps
    // are explicit actions and are exempt; stale snapshots/diffs must not
    // re-add someone who left or remove a still-qualifying canonical identity.
    let fenced_segment = match (flow.segment_id, flow.kind.as_str(), d.kind.as_str()) {
        (Some(id), "audience_sync" | "record_sync", kind) if kind != "journey_step" => Some(id),
        _ => None,
    };
    if let Some(segment_id) = fenced_segment {
        if is_remove {
            let retained =
                store::segment_retained_users(pool, segment_id, &effective_user_ids).await?;
            if !retained.is_empty() {
                let retained_set: std::collections::HashSet<&str> =
                    retained.iter().map(String::as_str).collect();
                let before = effective_user_ids.len();
                effective_user_ids.retain(|u| !retained_set.contains(u.as_str()));
                adjust.add_excluded("membership_retained", before - effective_user_ids.len());
            }
            if effective_user_ids.is_empty() {
                let finish = DeliveryFinish {
                    status: "cancelled".to_string(),
                    last_status_code: None,
                    last_error: Some("membership_retained".to_string()),
                    provider_ref: None,
                    item_count: original_count,
                    success_count: 0,
                    failed_count: 0,
                    failure_summary: Value::Array(adjust.failure_entries.clone()),
                    request_preview: adjust.preview_with(&json!({
                        "kind": "membership_fence",
                        "item_count": original_count
                    })),
                    response_preview: json!({"note": "cancelled before provider dispatch; still qualifying member"}),
                };
                let result = json!({
                    "status": "cancelled",
                    "delivery_id": d.delivery_id.to_string(),
                    "reason": "membership_retained"
                });
                let _ = finish_and_complete_fenced(
                    pool,
                    cfg,
                    job,
                    job_lease,
                    &flow,
                    &conn,
                    d,
                    delivery_lease,
                    &finish,
                    None,
                    &result,
                )
                .await?;
                return Ok(());
            }
        } else {
            let current =
                store::segment_current_members(pool, segment_id, &effective_user_ids).await?;
            if current.len() != effective_user_ids.len() {
                let current_set: std::collections::HashSet<&str> =
                    current.iter().map(String::as_str).collect();
                let before = effective_user_ids.len();
                effective_user_ids.retain(|u| current_set.contains(u.as_str()));
                adjust.add_excluded("membership_stale", before - effective_user_ids.len());
            }
            if effective_user_ids.is_empty() {
                let finish = DeliveryFinish {
                    status: "cancelled".to_string(),
                    last_status_code: None,
                    last_error: Some("membership_stale".to_string()),
                    provider_ref: None,
                    item_count: original_count,
                    success_count: 0,
                    failed_count: 0,
                    failure_summary: Value::Array(adjust.failure_entries.clone()),
                    request_preview: adjust.preview_with(&json!({
                        "kind": "membership_fence",
                        "item_count": original_count
                    })),
                    response_preview: json!({"note": "cancelled before provider dispatch; no longer in segment"}),
                };
                let result = json!({
                    "status": "cancelled",
                    "delivery_id": d.delivery_id.to_string(),
                    "reason": "membership_stale"
                });
                let _ = finish_and_complete_fenced(
                    pool,
                    cfg,
                    job,
                    job_lease,
                    &flow,
                    &conn,
                    d,
                    delivery_lease,
                    &finish,
                    None,
                    &result,
                )
                .await?;
                return Ok(());
            }
        }
    }

    let result: Result<BatchOutcome, ProviderError> = match flow.kind.as_str() {
        "audience_sync" => {
            let mut loaded = pii::load_users(pool, cfg, &effective_user_ids).await;
            loaded.retain(|user| !user.skip_for_send || is_remove);
            let users: Vec<providers::UserIdentifiers> =
                loaded.into_iter().map(|user| user.ids).collect();
            if users.is_empty() {
                let reason = if is_remove {
                    "no_removal_identifiers"
                } else {
                    "no_sendable_users"
                };
                let finish = DeliveryFinish {
                    status: "cancelled".to_string(),
                    last_status_code: None,
                    last_error: Some(reason.to_string()),
                    provider_ref: None,
                    item_count: original_count,
                    success_count: 0,
                    failed_count: 0,
                    failure_summary: json!([{
                        "reason": reason,
                        "count": original_count,
                        "retriable": false
                    }]),
                    request_preview: adjust.preview_with(&json!({
                        "kind": "audience_sync",
                        "item_count": original_count
                    })),
                    response_preview: json!({"note": "cancelled before provider dispatch; no identifiers"}),
                };
                let result_json = json!({
                    "status": "cancelled",
                    "delivery_id": d.delivery_id.to_string(),
                    "reason": reason
                });
                let _ = finish_and_complete_fenced(
                    pool,
                    cfg,
                    job,
                    job_lease,
                    &flow,
                    &conn,
                    d,
                    delivery_lease,
                    &finish,
                    None,
                    &result_json,
                )
                .await?;
                return Ok(());
            }
            let op = match d.op.as_str() {
                "remove" => AudienceOp::Remove,
                "replace" => AudienceOp::Replace,
                _ => AudienceOp::Add,
            };
            let batch = AudienceBatch {
                target,
                conn_config,
                credentials,
                op,
                users,
                session_id: d.payload.get("session_id").and_then(Value::as_i64),
                estimated_total: d
                    .payload
                    .get("estimated_total")
                    .and_then(Value::as_i64)
                    .unwrap_or(0),
                batch_seq: d
                    .payload
                    .get("batch_seq")
                    .and_then(Value::as_i64)
                    .unwrap_or(1)
                    .max(1),
                last_batch_flag: d
                    .payload
                    .get("last_batch_flag")
                    .and_then(Value::as_bool)
                    .unwrap_or(true),
                is_first_batch: d
                    .payload
                    .get("is_first_batch")
                    .and_then(Value::as_bool)
                    .unwrap_or(true),
            };
            let batch = AudienceBatch {
                estimated_total: if batch.estimated_total > 0 {
                    batch.estimated_total
                } else {
                    batch.users.len() as i64
                },
                ..batch
            };
            providers::send_audience_for(&conn.provider, client, &batch).await
        }
        "event_forward" => {
            let mut loaded = pii::load_users(pool, cfg, &effective_user_ids).await;
            let user = if loaded.is_empty() {
                None
            } else {
                Some(loaded.remove(0).ids)
            };
            let default_event_id = d.delivery_id.to_string();
            let event_id = d
                .payload
                .get("event_id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .unwrap_or(default_event_id);
            let original_name = d
                .payload
                .get("event_name")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or("event");
            let properties = d
                .payload
                .get("properties")
                .cloned()
                .unwrap_or_else(|| json!({}));
            let item = EventItem {
                event_id,
                event_name: pcommon::map_event_name(&target, original_name),
                occurred_at: event_occurred_at(&d.payload),
                user,
                event_source_url: properties
                    .get("event_source_url")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                ip_address: properties
                    .get("ip_address")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                user_agent: properties
                    .get("user_agent")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                properties,
                extra: json!({}),
            };
            let batch = EventBatch {
                target,
                conn_config,
                credentials,
                events: vec![item],
            };
            providers::send_events_for(&conn.provider, client, &batch).await
        }
        "record_sync" => {
            let mut loaded = pii::load_users(pool, cfg, &effective_user_ids).await;
            loaded.retain(|user| !user.skip_for_send);
            let users: Vec<providers::UserIdentifiers> =
                loaded.into_iter().map(|user| user.ids).collect();
            if users.is_empty() {
                let finish = DeliveryFinish {
                    status: "cancelled".to_string(),
                    last_status_code: None,
                    last_error: Some("no_sendable_users".to_string()),
                    provider_ref: None,
                    item_count: original_count,
                    success_count: 0,
                    failed_count: 0,
                    failure_summary: json!([{
                        "reason": "no_sendable_users",
                        "count": original_count,
                        "retriable": false
                    }]),
                    request_preview: adjust.preview_with(&json!({
                        "kind": "record_sync",
                        "item_count": original_count
                    })),
                    response_preview: json!({"note": "cancelled before provider dispatch; no identifiers"}),
                };
                let result_json = json!({
                    "status": "cancelled",
                    "delivery_id": d.delivery_id.to_string(),
                    "reason": "no_sendable_users"
                });
                let _ = finish_and_complete_fenced(
                    pool,
                    cfg,
                    job,
                    job_lease,
                    &flow,
                    &conn,
                    d,
                    delivery_lease,
                    &finish,
                    None,
                    &result_json,
                )
                .await?;
                return Ok(());
            }
            let batch = RecordBatch {
                target,
                conn_config,
                credentials,
                op: RecordOp::Upsert,
                users,
            };
            providers::send_records_for(&conn.provider, client, &batch).await
        }
        "notification" => {
            let template = target
                .get("text_template")
                .and_then(Value::as_str)
                .map(str::to_string)
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| {
                    "Open-Engage alert: {{event_type}} (user {{user_id}})".to_string()
                });
            let vars = notification_vars(&d.payload, &flow.name);
            let rendered = pcommon::render_template(&template, &vars);
            let text: String = rendered.chars().take(3500).collect();
            let batch = NotificationBatch {
                target,
                conn_config,
                credentials,
                text,
                user_ids_sample: effective_user_ids.iter().take(5).cloned().collect(),
            };
            providers::send_notification_for(&conn.provider, client, &batch).await
        }
        other => Err(ProviderError::Config(format!(
            "unsupported_flow_kind:{other}"
        ))),
    };

    match result {
        Ok(mut outcome) => {
            adjust.apply_to_outcome(&mut outcome);
            handle_outcome(
                pool,
                cfg,
                d,
                job,
                job_lease,
                delivery_lease,
                &flow,
                &conn,
                outcome,
            )
            .await
        }
        Err(error) => {
            handle_provider_error(
                pool,
                cfg,
                d,
                job,
                job_lease,
                delivery_lease,
                &flow,
                &conn,
                error,
            )
            .await
        }
    }
}
