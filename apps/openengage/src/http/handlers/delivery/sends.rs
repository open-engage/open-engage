use open_engage_domain::Scope;
use open_engage_engine::delivery as eng;
use open_engage_storage::delivery as store;
use serde_json::json;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::super::common::{
    authorize_scope, field_err, internal, json_resp, prob, problem_field, query_map,
    svc_or_internal,
};

use super::*;

// ---------------------------------------------------------------------------
// Messages (01 section 9.5)
// ---------------------------------------------------------------------------

fn ledger_accepted(record: &store::LedgerRecord, replayed: bool) -> Response {
    let mut resp = json_resp(ledger_json(record), 202);
    if replayed {
        resp = resp.with_header("idempotent-replayed", "true");
    }
    resp
}

pub(super) async fn send_message(request: &Request) -> Result<Response, Response> {
    let _principal = authorize_scope(request, Scope::Admin).await?;
    // Idempotency-Key format (01 section 1.6 for admin writes).
    let idem_header = request.header("idempotency-key").map(|s| s.to_string());
    if let Some(k) = &idem_header
        && (k.is_empty() || k.len() > 255 || !k.chars().all(|c| c.is_ascii_graphic() && c != ' '))
    {
        return Err(field_err(
            "Idempotency-Key",
            "invalid_payload",
            "Idempotency-Key must be 1..255 visible ASCII chars",
        ));
    }
    let value = parse_json_body(request, body_bytes(request), false)?;
    let obj = value.as_object().cloned().unwrap_or_default();
    if let Some(p) = reject_unknown(&obj, &["user_id", "template_id", "channel", "data"]) {
        return Err(p);
    }
    let user_id = str_field(&obj, "user_id").unwrap_or("").to_string();
    if user_id.is_empty() {
        return Err(field_err(
            "user_id",
            "invalid_payload",
            "user_id is required",
        ));
    }
    let template_raw = str_field(&obj, "template_id").unwrap_or("");
    let Ok(template_id) = template_raw.parse::<Uuid>() else {
        return Err(template_not_found());
    };
    let channel = str_field(&obj, "channel").unwrap_or("").to_string();
    if channel != "email" && channel != "sms" {
        return Err(field_err(
            "channel",
            "invalid_payload",
            "channel must be email or sms",
        ));
    }
    let data = obj.get("data").cloned().unwrap_or_else(|| json!({}));
    if !data.is_object() {
        return Err(field_err(
            "data",
            "invalid_payload",
            "data must be an object",
        ));
    }
    let k = idem_header.unwrap_or_else(|| format!("auto_{}", Uuid::now_v7()));
    let (message_id, idempotency_key) = eng::api_message_id(&k);
    let fingerprint_src = json!({
        "user_id": user_id,
        "template_id": template_raw,
        "channel": channel,
        "data": data,
    });
    let request_hash = hex::encode(Sha256::digest(
        serde_json::to_vec(&fingerprint_src).unwrap_or_default(),
    ));

    let svc = svc_or_internal().await?;
    let mut tx = svc.pool.begin().await.map_err(|_| internal())?;
    // Idempotent replay / conflict on the deterministic key.
    if let Some(existing) = store::get_ledger_by_idempotency(&mut *tx, &idempotency_key)
        .await
        .map_err(|_| internal())?
    {
        let prev_hash = existing
            .metadata
            .get("request_hash")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        if prev_hash != request_hash {
            return Err(prob(
                409,
                "idempotency_key_conflict",
                "Idempotency key conflict",
                "Idempotency-Key was already used with a different request body",
            ));
        }
        return Ok(ledger_accepted(&existing, true));
    }
    let info = store::profile_info(&svc.pool, &user_id)
        .await
        .map_err(|_| internal())?;
    if !info.exists && !info.erased {
        return Err(prob(
            404,
            "profile_not_found",
            "Profile not found",
            "no such profile",
        ));
    }
    if info.erased {
        return Err(prob(
            410,
            "user_erased",
            "User erased",
            "profile has been erased",
        ));
    }
    let template = store::get_template(&mut *tx, template_id)
        .await
        .map_err(|_| internal())?
        .ok_or_else(template_not_found)?;
    if template.channel != channel {
        return Err(field_err(
            "channel",
            "invalid_payload",
            "template channel does not match channel",
        ));
    }
    let profile_hash = if channel == "email" {
        info.email_hash.clone()
    } else {
        info.phone_hash.clone()
    };
    let mut vault_address: Option<String> = None;
    if profile_hash.is_none()
        && let Some((ct, nonce, tag)) = store::pii_vault(&svc.pool, &user_id)
            .await
            .map_err(|_| internal())?
        && let Some(vault) = eng::decrypt_pii_vault(&svc.config.master_key, &ct, &nonce, &tag)
    {
        let key = if channel == "email" { "email" } else { "phone" };
        vault_address = vault
            .get(key)
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
    }
    let recipient_hash = eng::recipient_hash_for(
        &svc.config,
        &channel,
        &user_id,
        profile_hash.as_deref(),
        vault_address.as_deref(),
    );
    if store::is_suppressed(&svc.pool, &channel, &recipient_hash)
        .await
        .map_err(|_| internal())?
    {
        return Err(problem_field(
            422,
            "recipient_suppressed",
            "Recipient suppressed",
            "recipient is suppressed for this channel",
            "user_id",
            "recipient_suppressed",
            "recipient is suppressed for this channel",
        ));
    }
    let consent = store::latest_consent(&svc.pool, &user_id, &channel, "marketing")
        .await
        .map_err(|_| internal())?;
    if consent.as_deref() != Some("granted") {
        return Err(problem_field(
            422,
            "consent_required",
            "Consent required",
            "no granted marketing consent for this channel",
            "user_id",
            "consent_required",
            "no granted marketing consent for this channel",
        ));
    }
    let provider = if channel == "email" { "ses" } else { "twilio" };
    let new_ledger = store::NewLedger {
        message_id: message_id.clone(),
        user_id: user_id.clone(),
        channel: channel.clone(),
        origin: "api".into(),
        idempotency_key: idempotency_key.clone(),
        journey_id: None,
        run_id: None,
        node_id: None,
        journey_version: None,
        template_id: Some(template_id),
        recipient_hash: Some(recipient_hash),
        provider: provider.into(),
        metadata: json!({ "data": data, "request_hash": request_hash }),
    };
    let (record, inserted) = store::insert_ledger(&mut tx, &new_ledger)
        .await
        .map_err(|_| internal())?;
    if !inserted {
        // Lost a race on the same key: treat as replay/conflict.
        let prev_hash = record
            .metadata
            .get("request_hash")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        if prev_hash != request_hash {
            return Err(prob(
                409,
                "idempotency_key_conflict",
                "Idempotency key conflict",
                "Idempotency-Key was already used with a different request body",
            ));
        }
        return Ok(ledger_accepted(&record, true));
    }
    store::insert_job(
        &mut tx,
        "delivery.send",
        &json!({ "message_id": message_id }),
        Some(&format!("send:{message_id}")),
        8,
        None,
    )
    .await
    .map_err(|_| internal())?;
    tx.commit().await.map_err(|_| internal())?;
    Ok(ledger_accepted(&record, false))
}

pub(super) async fn list_messages(request: &Request) -> Result<Response, Response> {
    authorize_scope(request, Scope::Read).await?;
    let query = query_map(request);
    let limit = parse_limit(&query)?;
    let status = query.get("status").map(|s| s.as_str());
    if let Some(s) = status
        && !LEDGER_STATUSES.contains(&s)
    {
        return Err(field_err("status", "invalid_payload", "unknown status"));
    }
    let channel = query.get("channel").map(|s| s.as_str());
    if let Some(c) = channel
        && c != "email"
        && c != "sms"
    {
        return Err(field_err(
            "channel",
            "invalid_payload",
            "channel must be email or sms",
        ));
    }
    let journey_id = match query.get("journey_id") {
        Some(raw) => Some(raw.parse::<Uuid>().map_err(|_| {
            field_err("journey_id", "invalid_payload", "journey_id must be a uuid")
        })?),
        None => None,
    };
    let run_id = match query.get("run_id") {
        Some(raw) => Some(
            raw.parse::<Uuid>()
                .map_err(|_| field_err("run_id", "invalid_payload", "run_id must be a uuid"))?,
        ),
        None => None,
    };
    let svc = svc_or_internal().await?;
    let cursor = parse_cursor_str(svc, &query)?;
    let rows = store::list_ledger(
        &svc.pool,
        query.get("user_id").map(|s| s.as_str()),
        status,
        channel,
        journey_id,
        run_id,
        cursor,
        limit + 1,
    )
    .await
    .map_err(|_| internal())?;
    let has_more = rows.len() as i64 > limit;
    let page: Vec<&store::LedgerRecord> = rows.iter().take(limit as usize).collect();
    let next_cursor = if has_more {
        page.last()
            .map(|l| eng::encode_cursor(&svc.config.master_key, l.created_at, &l.message_id))
    } else {
        None
    };
    Ok(json_resp(
        json!({
            "data": page.iter().map(|l| ledger_json(l)).collect::<Vec<_>>(),
            "next_cursor": next_cursor,
        }),
        200,
    ))
}
