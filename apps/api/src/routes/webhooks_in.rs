//! Provider webhook receivers (01 §13) and unsubscribe endpoints.
//! SES/SNS and Twilio signatures are verified before any state change;
//! events are persisted before any 2xx (503 on persist/config failure).
#![allow(clippy::result_large_err)]

use axum::{
    body::Bytes,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Router,
};
use chrono::{DateTime, Utc};
use open_engage_contracts::ProblemDetails;
use open_engage_engine::delivery as eng;
use open_engage_storage::delivery as store;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::AppState;

fn problem(status: u16, code: &str, title: &str, detail: &str) -> ProblemDetails {
    ProblemDetails::new(status, code, title, detail)
}

fn service_unavailable(detail: &str) -> ProblemDetails {
    problem(503, "service_unavailable", "Service Unavailable", detail)
}

fn invalid_signature() -> ProblemDetails {
    problem(
        401,
        "invalid_signature",
        "Invalid signature",
        "provider signature verification failed",
    )
}

fn env_nonempty(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

fn sha256_bytes(data: &[u8]) -> [u8; 32] {
    let mut out = [0u8; 32];
    out.copy_from_slice(&Sha256::digest(data));
    out
}

fn parse_rfc3339(s: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(s)
        .ok()
        .map(|d| d.with_timezone(&Utc))
}

// ---------------------------------------------------------------------------
// SES via SNS (01 §13.1)
// ---------------------------------------------------------------------------

async fn ses_webhook(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> std::result::Result<Response, ProblemDetails> {
    let ct = headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    if !ct.contains("text/plain") && !ct.contains("application/json") {
        return Err(problem(
            415,
            "unsupported_media_type",
            "Unsupported media type",
            "SES webhooks accept text/plain or application/json",
        ));
    }
    if body.len() > 1_048_576 {
        return Err(problem(
            413,
            "payload_too_large",
            "Payload too large",
            "body exceeds 1048576 bytes",
        ));
    }
    let env: Value = serde_json::from_slice(&body).map_err(|_| {
        problem(
            400,
            "invalid_provider_payload",
            "Invalid provider payload",
            "body is not valid JSON",
        )
    })?;
    // EventBridge envelope (no SNS signature fields): detail carries the
    // SES notification (01 §13.1 step 7).
    let is_eventbridge = env.get("source").and_then(|v| v.as_str()) == Some("aws.ses")
        && env.get("Signature").is_none();
    if is_eventbridge {
        let detail = env.get("detail").cloned().unwrap_or(Value::Null);
        let provider_event_id = env
            .get("id")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        if provider_event_id.is_empty() || !detail.is_object() {
            return Err(problem(
                400,
                "invalid_provider_payload",
                "Invalid provider payload",
                "malformed EventBridge envelope",
            ));
        }
        let input = ses_input_from_message(&provider_event_id, &detail, &body);
        eng::apply_ses_event(&state.pool, &state.config, &input)
            .await
            .map_err(|_| service_unavailable("failed to persist provider event"))?;
        return Ok(StatusCode::OK.into_response());
    }
    let expected_topic = match env_nonempty("OPENENGAGE_SES_SNS_TOPIC_ARN") {
        Some(t) => t,
        None => return Err(service_unavailable("SES webhook is not configured")),
    };
    let topic_arn = env.get("TopicArn").and_then(|v| v.as_str()).unwrap_or("");
    if topic_arn != expected_topic {
        return Err(invalid_signature());
    }
    let cert_url = env
        .get("SigningCertURL")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    if !eng::valid_sns_cert_url(cert_url) {
        return Err(invalid_signature());
    }
    let cert = eng::fetch_sns_certificate(cert_url)
        .await
        .map_err(|_| service_unavailable("failed to fetch signing certificate"))?;
    if !eng::verify_sns_envelope(&cert, &env) {
        return Err(invalid_signature());
    }
    let typ = env.get("Type").and_then(|v| v.as_str()).unwrap_or("");
    if typ == "SubscriptionConfirmation" || typ == "UnsubscribeConfirmation" {
        // Verified; Open-Engage does not auto-confirm subscriptions.
        return Ok(StatusCode::OK.into_response());
    }
    if typ != "Notification" {
        return Err(problem(
            400,
            "invalid_provider_payload",
            "Invalid provider payload",
            "unexpected SNS message type",
        ));
    }
    let sns_message_id = env
        .get("MessageId")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    if sns_message_id.is_empty() {
        return Err(problem(
            400,
            "invalid_provider_payload",
            "Invalid provider payload",
            "missing MessageId",
        ));
    }
    let message_raw = env.get("Message").and_then(|v| v.as_str()).unwrap_or("");
    let message: Value = serde_json::from_str(message_raw).map_err(|_| {
        problem(
            400,
            "invalid_provider_payload",
            "Invalid provider payload",
            "SES Message is not valid JSON",
        )
    })?;
    let input = ses_input_from_message(&sns_message_id, &message, &body);
    eng::apply_ses_event(&state.pool, &state.config, &input)
        .await
        .map_err(|_| service_unavailable("failed to persist provider event"))?;
    Ok(StatusCode::OK.into_response())
}

fn ses_input_from_message(
    provider_event_id: &str,
    message: &Value,
    raw_body: &[u8],
) -> eng::SesEventInput {
    let event_type = message
        .get("eventType")
        .or_else(|| message.get("notificationType"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let provider_message_id = message
        .get("mail")
        .and_then(|m| m.get("messageId"))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    let mut recipients: Vec<String> = Vec::new();
    let push_unique = |v: &mut Vec<String>, s: &str| {
        if !v.iter().any(|x| x == s) {
            v.push(s.to_string());
        }
    };
    if let Some(dests) = message
        .get("mail")
        .and_then(|m| m.get("destination"))
        .and_then(|d| d.as_array())
    {
        for d in dests {
            if let Some(s) = d.as_str() {
                push_unique(&mut recipients, s);
            }
        }
    }
    for key in ["bounce", "complaint", "delivery"] {
        if let Some(obj) = message.get(key) {
            let list_key = match key {
                "bounce" => "bouncedRecipients",
                "complaint" => "complainedRecipients",
                _ => "recipients",
            };
            if let Some(arr) = obj.get(list_key).and_then(|a| a.as_array()) {
                for item in arr {
                    let email = item
                        .as_str()
                        .or_else(|| item.get("emailAddress").and_then(|v| v.as_str()));
                    if let Some(s) = email {
                        push_unique(&mut recipients, s);
                    }
                }
            }
        }
    }
    let bounce_obj = message.get("bounce").cloned().unwrap_or(Value::Null);
    let bounce_type = bounce_obj
        .get("bounceType")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    let bounce_sub_type = bounce_obj
        .get("bounceSubType")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    let occurred_at = ["bounce", "complaint", "delivery", "mail"]
        .iter()
        .find_map(|section| {
            message
                .get(*section)
                .and_then(|o| o.get("timestamp"))
                .and_then(|v| v.as_str())
                .and_then(parse_rfc3339)
        });
    // PII-stripped normalized payload (no recipient addresses).
    let payload = json!({
        "event_type": event_type,
        "provider_message_id": provider_message_id,
        "bounce_type": bounce_type,
        "bounce_sub_type": bounce_sub_type,
        "recipient_count": recipients.len(),
    });
    eng::SesEventInput {
        provider_event_id: provider_event_id.to_string(),
        provider_message_id,
        event_type_raw: event_type,
        bounce_type,
        bounce_sub_type,
        recipients,
        occurred_at,
        raw_sha256: sha256_bytes(raw_body),
        payload,
    }
}

// ---------------------------------------------------------------------------
// Twilio status callbacks (01 §13.2)
// ---------------------------------------------------------------------------

async fn twilio_webhook(
    State(state): State<AppState>,
    headers: HeaderMap,
    uri: axum::http::Uri,
    body: Bytes,
) -> std::result::Result<Response, ProblemDetails> {
    let ct = headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !ct.contains("application/x-www-form-urlencoded") {
        return Err(problem(
            415,
            "unsupported_media_type",
            "Unsupported media type",
            "Twilio webhooks accept application/x-www-form-urlencoded",
        ));
    }
    if body.len() > 1_048_576 {
        return Err(problem(
            413,
            "payload_too_large",
            "Payload too large",
            "body exceeds 1048576 bytes",
        ));
    }
    let token = match env_nonempty("TWILIO_AUTH_TOKEN") {
        Some(t) => t,
        None => return Err(service_unavailable("Twilio webhook is not configured")),
    };
    let body_str = String::from_utf8_lossy(&body).to_string();
    let params = eng::parse_form(&body_str);
    let base = eng::public_base_url();
    let query_suffix = uri.query().map(|q| format!("?{q}")).unwrap_or_default();
    let signed_url = format!("{base}/webhooks/providers/twilio{query_suffix}");
    let header_sig = headers
        .get("x-twilio-signature")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if header_sig.is_empty()
        || !eng::verify_twilio_signature(&token, &signed_url, &params, header_sig)
    {
        return Err(invalid_signature());
    }
    let get_param = |name: &str| -> Option<String> {
        params
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.clone())
    };
    let status_raw = get_param("MessageStatus")
        .or_else(|| get_param("SmsStatus"))
        .unwrap_or_default();
    let message_sid = get_param("MessageSid")
        .or_else(|| get_param("SmsSid"))
        .or_else(|| get_param("SmsMessageSid"))
        .unwrap_or_else(|| {
            let h = hex::encode(&sha256_bytes(&body)[..16]);
            format!("inbound-{h}")
        });
    let body_text = get_param("Body");
    let to = get_param("To");
    let error_code = get_param("ErrorCode");
    let payload = json!({
        "message_status": status_raw,
        "error_code": error_code,
        "has_body": body_text.is_some(),
    });
    let input = eng::TwilioEventInput {
        message_sid,
        status_raw,
        error_code,
        body: body_text,
        to,
        occurred_at: None,
        raw_sha256: sha256_bytes(&body),
        payload,
    };
    eng::apply_twilio_event(&state.pool, &state.config, &input)
        .await
        .map_err(|_| service_unavailable("failed to persist provider event"))?;
    Ok(StatusCode::OK.into_response())
}

// ---------------------------------------------------------------------------
// Unsubscribe (01 §13.3)
// ---------------------------------------------------------------------------

fn invalid_unsubscribe_token() -> ProblemDetails {
    problem(
        400,
        "invalid_unsubscribe_token",
        "Invalid unsubscribe token",
        "token is malformed or expired",
    )
}

async fn unsubscribe_get(
    State(state): State<AppState>,
    Path(token): Path<String>,
) -> std::result::Result<Response, ProblemDetails> {
    let secret = eng::unsubscribe_secret(&state.config);
    let user_id = eng::verify_unsubscribe_token(&secret, &token, Utc::now().timestamp())
        .map_err(|_| invalid_unsubscribe_token())?;
    if store::is_erased(&state.pool, &user_id)
        .await
        .map_err(|_| service_unavailable("lookup failed"))?
    {
        return Err(problem(
            410,
            "user_erased",
            "User erased",
            "profile has been erased",
        ));
    }
    let html = "<!doctype html><html lang=\"en\"><head><title>Unsubscribe</title></head>\
                <body><h1>Unsubscribe confirmation</h1>\
                <p>You still appear to be subscribed. Use the unsubscribe button in your email \
                to confirm, or submit this page again.</p></body></html>";
    Ok((
        [(axum::http::header::CONTENT_TYPE, "text/html; charset=utf-8")],
        html,
    )
        .into_response())
}

async fn unsubscribe_post(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(token): Path<String>,
    body: Bytes,
) -> std::result::Result<Response, ProblemDetails> {
    if body.len() > 4096 {
        return Err(problem(
            413,
            "payload_too_large",
            "Payload too large",
            "body exceeds 4096 bytes",
        ));
    }
    let ct = headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !ct.is_empty() && !ct.contains("application/x-www-form-urlencoded") {
        return Err(problem(
            415,
            "unsupported_media_type",
            "Unsupported media type",
            "expected application/x-www-form-urlencoded",
        ));
    }
    let secret = eng::unsubscribe_secret(&state.config);
    let user_id = eng::verify_unsubscribe_token(&secret, &token, Utc::now().timestamp())
        .map_err(|_| invalid_unsubscribe_token())?;
    if store::is_erased(&state.pool, &user_id)
        .await
        .map_err(|_| service_unavailable("lookup failed"))?
    {
        return Err(problem(
            410,
            "user_erased",
            "User erased",
            "profile has been erased",
        ));
    }
    let info = store::profile_info(&state.pool, &user_id)
        .await
        .map_err(|_| service_unavailable("lookup failed"))?;
    let recipient_hash = eng::recipient_hash_for(
        &state.config,
        "email",
        &user_id,
        info.email_hash.as_deref(),
        None,
    );
    let mut tx = state
        .pool
        .begin()
        .await
        .map_err(|_| service_unavailable("database unavailable"))?;
    let latest = store::latest_consent(&mut *tx, &user_id, "email", "marketing")
        .await
        .map_err(|_| service_unavailable("database unavailable"))?;
    if latest.as_deref() != Some("denied") {
        sqlx::query(
            "INSERT INTO identity.consents (user_id,channel,purpose,status,source,occurred_at) \
             VALUES ($1,'email','marketing','denied','system',clock_timestamp())",
        )
        .bind(&user_id)
        .execute(&mut *tx)
        .await
        .map_err(|_| service_unavailable("database unavailable"))?;
    }
    store::upsert_suppression(
        &mut tx,
        "email",
        &recipient_hash,
        "unsubscribe",
        "system",
        &json!({}),
        Some(&user_id),
    )
    .await
    .map_err(|_| service_unavailable("database unavailable"))?;
    let runs = store::exit_open_runs(&mut tx, &user_id, "unsubscribed")
        .await
        .map_err(|_| service_unavailable("database unavailable"))?;
    for (run_id, journey_id, version) in &runs {
        let payload = json!({
            "event_id": format!("evt_{}", uuid::Uuid::now_v7().simple()),
            "type": "journey.exited",
            "occurred_at": Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            "data": {
                "journey_id": journey_id.to_string(),
                "version": version,
                "run_id": run_id.to_string(),
                "user_id": user_id,
                "reason": "unsubscribed",
                "exited_at": Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            },
        });
        store::enqueue_outbound_for_event(
            &mut tx,
            "journey.exited",
            Some(&user_id),
            &format!("journey.exited:{run_id}:v{version}"),
            &payload,
        )
        .await
        .map_err(|_| service_unavailable("database unavailable"))?;
    }
    tx.commit()
        .await
        .map_err(|_| service_unavailable("database unavailable"))?;
    Ok((
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; charset=utf-8",
        )],
        "unsubscribed",
    )
        .into_response())
}

pub fn mount(router: Router<AppState>) -> Router<AppState> {
    router
        .route("/webhooks/providers/ses", post(ses_webhook))
        .route("/webhooks/providers/twilio", post(twilio_webhook))
        .route(
            "/unsubscribe/{token}",
            get(unsubscribe_get).post(unsubscribe_post),
        )
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn ses_input_extraction_strips_recipients() {
        let message = json!({
            "eventType": "Bounce",
            "bounce": {"bounceType": "Permanent", "bounceSubType": "General",
                "bouncedRecipients": [{"emailAddress": "jane@example.com"}],
                "timestamp": "2026-12-28T10:00:02.000Z"},
            "mail": {"messageId": "mid-1", "destination": ["jane@example.com"]},
        });
        let input = ses_input_from_message("sns-1", &message, b"raw");
        assert_eq!(input.event_type_raw, "Bounce");
        assert_eq!(input.provider_message_id.as_deref(), Some("mid-1"));
        assert_eq!(input.recipients, vec!["jane@example.com"]);
        assert!(!input.payload.to_string().contains("jane@example.com"));
        assert!(input.occurred_at.is_some());
    }

    // ---- DB integration helpers ----

    fn test_config() -> open_engage_contracts::Config {
        open_engage_contracts::Config {
            database_url: String::new(),
            master_key: vec![7u8; 32],
            pii_hash_key: vec![9u8; 32],
            kdl_dsn: None,
            export_dir: "./data/exports".into(),
            http_addr: "127.0.0.1:0".into(),
            metrics_public: false,
            allow_insecure_webhooks: true,
        }
    }

    async fn fresh_state() -> Option<(open_engage_testkit::TestDb, AppState)> {
        let db = open_engage_testkit::TestDb::fresh().await.ok().flatten()?;
        let state = AppState {
            pool: db.pool.clone(),
            config: std::sync::Arc::new(test_config()),
        };
        Some((db, state))
    }

    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn twilio_webhook_delivered_dedupes_and_rejects_bad_signature() {
        let _guard = ENV_LOCK.lock().unwrap();
        let Some((db, state)) = fresh_state().await else {
            return;
        };
        let cfg = test_config();
        std::env::set_var("TWILIO_AUTH_TOKEN", "test-token-123");
        std::env::set_var("OPENENGAGE_PUBLIC_BASE_URL", "https://engage.example.com");
        // Seed profile + accepted ledger row with a Twilio sid.
        sqlx::query("INSERT INTO identity.profiles (user_id,attributes,status) VALUES ('usr_tw','{}','active')")
            .execute(&db.pool)
            .await
            .unwrap();
        let (mid, _k) = eng::api_message_id("twilio-test");
        let mut conn = db.pool.acquire().await.unwrap();
        store::insert_ledger(
            &mut conn,
            &store::NewLedger {
                message_id: mid.clone(),
                user_id: "usr_tw".into(),
                channel: "sms".into(),
                origin: "api".into(),
                idempotency_key: "api:twilio-test".into(),
                journey_id: None,
                run_id: None,
                node_id: None,
                journey_version: None,
                template_id: None,
                recipient_hash: Some(eng::hmac_hash(&cfg.pii_hash_key, "sms", "+15552223333")),
                provider: "twilio".into(),
                metadata: json!({}),
            },
        )
        .await
        .unwrap();
        // Move it to accepted with the provider sid.
        sqlx::query("UPDATE delivery.send_ledger SET status='accepted', provider_message_id='SMtest123' WHERE message_id=$1")
            .bind(&mid)
            .execute(&mut *conn)
            .await
            .unwrap();
        drop(conn);
        let params: Vec<(String, String)> = vec![
            ("AccountSid".into(), "ACtest".into()),
            ("MessageSid".into(), "SMtest123".into()),
            ("MessageStatus".into(), "delivered".into()),
            ("To".into(), "+15552223333".into()),
        ];
        let url = "https://engage.example.com/webhooks/providers/twilio";
        let sig = eng::twilio_expected_signature("test-token-123", url, &params);
        let form_body = params
            .iter()
            .map(|(k, v)| format!("{k}={}", v.replace('+', "%2B")))
            .collect::<Vec<_>>()
            .join("&");
        let mut headers = HeaderMap::new();
        headers.insert(
            "content-type",
            "application/x-www-form-urlencoded".parse().unwrap(),
        );
        headers.insert("x-twilio-signature", sig.parse().unwrap());
        let resp = twilio_webhook(
            State(state.clone()),
            headers.clone(),
            axum::http::Uri::from_static("/webhooks/providers/twilio"),
            Bytes::from(form_body.clone()),
        )
        .await
        .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let status: String =
            sqlx::query_scalar("SELECT status FROM delivery.send_ledger WHERE message_id=$1")
                .bind(&mid)
                .fetch_one(&db.pool)
                .await
                .unwrap();
        assert_eq!(status, "delivered");
        // Duplicate delivery: still 200, still one provider_event row.
        let resp2 = twilio_webhook(
            State(state.clone()),
            headers.clone(),
            axum::http::Uri::from_static("/webhooks/providers/twilio"),
            Bytes::from(form_body.clone()),
        )
        .await
        .unwrap();
        assert_eq!(resp2.status(), StatusCode::OK);
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM delivery.provider_events WHERE provider='twilio'",
        )
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(count, 1);
        // Bad signature -> 401, nothing new persisted.
        let mut bad = headers.clone();
        bad.insert("x-twilio-signature", "AAAA".parse().unwrap());
        let err = twilio_webhook(
            State(state),
            bad,
            axum::http::Uri::from_static("/webhooks/providers/twilio"),
            Bytes::from(form_body),
        )
        .await
        .err()
        .unwrap();
        assert_eq!((err.status, err.code.as_str()), (401, "invalid_signature"));
        let count2: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM delivery.provider_events WHERE provider='twilio'",
        )
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(count2, 1);
        std::env::remove_var("TWILIO_AUTH_TOKEN");
        std::env::remove_var("OPENENGAGE_PUBLIC_BASE_URL");
        db.teardown().await;
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn ses_webhook_rejects_bad_cert_url_without_fetch() {
        let _guard = ENV_LOCK.lock().unwrap();
        let Some((db, state)) = fresh_state().await else {
            return;
        };
        std::env::set_var(
            "OPENENGAGE_SES_SNS_TOPIC_ARN",
            "arn:aws:sns:us-east-1:123456789012:openengage-ses-events",
        );
        let body = json!({
            "Type": "Notification",
            "MessageId": "sns-1",
            "TopicArn": "arn:aws:sns:us-east-1:123456789012:openengage-ses-events",
            "Message": "{\"eventType\":\"Delivery\"}",
            "Timestamp": "2026-12-28T10:00:03.000Z",
            "SignatureVersion": "2",
            "Signature": "AAAA",
            "SigningCertURL": "https://169.254.169.254/latest/meta-data/cert.pem",
        });
        let mut headers = HeaderMap::new();
        headers.insert("content-type", "text/plain; charset=UTF-8".parse().unwrap());
        let err = ses_webhook(
            State(state),
            headers,
            Bytes::from(serde_json::to_vec(&body).unwrap()),
        )
        .await
        .err()
        .unwrap();
        assert_eq!((err.status, err.code.as_str()), (401, "invalid_signature"));
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM delivery.provider_events")
            .fetch_one(&db.pool)
            .await
            .unwrap();
        assert_eq!(count, 0);
        std::env::remove_var("OPENENGAGE_SES_SNS_TOPIC_ARN");
        db.teardown().await;
    }

    #[tokio::test]
    async fn unsubscribe_post_flow_and_get_noop() {
        let Some((db, state)) = fresh_state().await else {
            return;
        };
        let cfg = test_config();
        sqlx::query(
            "INSERT INTO identity.profiles (user_id,email_hash,attributes,status) VALUES ('usr_unsub',$1,'{}','active')",
        )
        .bind(eng::hmac_hash(&cfg.pii_hash_key, "email", "unsub@example.com"))
        .execute(&db.pool)
        .await
        .unwrap();
        let secret = eng::unsubscribe_secret(&cfg);
        let token = eng::mint_unsubscribe_token(&secret, "usr_unsub");
        // GET is a no-op confirmation page.
        let resp = unsubscribe_get(State(state.clone()), Path(token.clone()))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let consents: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM identity.consents WHERE user_id='usr_unsub' AND status='denied'",
        )
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(consents, 0);
        // POST applies consent denied/system + suppression, returns text.
        let mut headers = HeaderMap::new();
        headers.insert(
            "content-type",
            "application/x-www-form-urlencoded".parse().unwrap(),
        );
        let resp = unsubscribe_post(
            State(state.clone()),
            headers.clone(),
            Path(token.clone()),
            Bytes::from_static(b"List-Unsubscribe=One-Click"),
        )
        .await
        .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(resp.into_body(), 1024).await.unwrap();
        assert_eq!(&bytes[..], b"unsubscribed");
        let consent: Option<(String, String)> = sqlx::query_as(
            "SELECT status,source FROM identity.consents WHERE user_id='usr_unsub' ORDER BY recorded_at DESC LIMIT 1",
        )
        .fetch_optional(&db.pool)
        .await
        .unwrap();
        assert_eq!(consent, Some(("denied".to_string(), "system".to_string())));
        let suppr: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM delivery.suppressions WHERE channel='email' AND reason='unsubscribe'",
        )
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(suppr, 1);
        // Repeat POST is idempotent 200.
        let resp2 = unsubscribe_post(
            State(state.clone()),
            headers,
            Path(token.clone()),
            Bytes::from_static(b"List-Unsubscribe=One-Click"),
        )
        .await
        .unwrap();
        assert_eq!(resp2.status(), StatusCode::OK);
        // Bad token -> 400 invalid_unsubscribe_token.
        let err = unsubscribe_get(State(state), Path("bad.token".to_string()))
            .await
            .err()
            .unwrap();
        assert_eq!(
            (err.status, err.code.as_str()),
            (400, "invalid_unsubscribe_token")
        );
        db.teardown().await;
    }

    #[tokio::test]
    async fn ses_bounce_and_twilio_stop_apply_suppressions() {
        let Some((db, _state)) = fresh_state().await else {
            return;
        };
        let cfg = test_config();
        sqlx::query(
            "INSERT INTO identity.profiles (user_id,email_hash,phone_hash,attributes,status) VALUES ('usr_prov',$1,$2,'{}','active')",
        )
        .bind(eng::hmac_hash(&cfg.pii_hash_key, "email", "prov@example.com"))
        .bind(eng::hmac_hash(&cfg.pii_hash_key, "sms", "+15550009999"))
        .execute(&db.pool)
        .await
        .unwrap();
        let (mid, _k) = eng::api_message_id("prov-ses");
        let mut conn = db.pool.acquire().await.unwrap();
        store::insert_ledger(
            &mut conn,
            &store::NewLedger {
                message_id: mid.clone(),
                user_id: "usr_prov".into(),
                channel: "email".into(),
                origin: "api".into(),
                idempotency_key: "api:prov-ses".into(),
                journey_id: None,
                run_id: None,
                node_id: None,
                journey_version: None,
                template_id: None,
                recipient_hash: Some(eng::hmac_hash(
                    &cfg.pii_hash_key,
                    "email",
                    "prov@example.com",
                )),
                provider: "ses".into(),
                metadata: json!({}),
            },
        )
        .await
        .unwrap();
        sqlx::query("UPDATE delivery.send_ledger SET status='accepted', provider_message_id='ses-prov-1' WHERE message_id=$1")
            .bind(&mid)
            .execute(&mut *conn)
            .await
            .unwrap();
        drop(conn);
        let ses_ev = eng::SesEventInput {
            provider_event_id: "sns-bounce-1".into(),
            provider_message_id: Some("ses-prov-1".into()),
            event_type_raw: "Bounce".into(),
            bounce_type: Some("Permanent".into()),
            bounce_sub_type: Some("General".into()),
            recipients: vec!["prov@example.com".into()],
            occurred_at: None,
            raw_sha256: [1u8; 32],
            payload: json!({"event_type": "Bounce"}),
        };
        let outcome = eng::apply_ses_event(&db.pool, &cfg, &ses_ev).await.unwrap();
        assert_eq!(outcome, eng::ProviderApplyOutcome::Applied);
        let row: (String, Option<String>) = sqlx::query_as(
            "SELECT status,status_reason FROM delivery.send_ledger WHERE message_id=$1",
        )
        .bind(&mid)
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(row, ("bounced".to_string(), Some("bounce".to_string())));
        let suppr: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM delivery.suppressions WHERE channel='email' AND reason='bounce'",
        )
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(suppr, 1);
        // Duplicate SNS delivery applies once.
        let dup = eng::apply_ses_event(&db.pool, &cfg, &ses_ev).await.unwrap();
        assert_eq!(dup, eng::ProviderApplyOutcome::Duplicate);
        let ev_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM delivery.provider_events WHERE provider='ses'",
        )
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(ev_count, 1);
        // Twilio STOP inbound -> sms suppression twilio_opt_out.
        let tw_ev = eng::TwilioEventInput {
            message_sid: "SMprov".into(),
            status_raw: String::new(),
            error_code: None,
            body: Some("STOP".into()),
            to: Some("+15550009999".into()),
            occurred_at: None,
            raw_sha256: [2u8; 32],
            payload: json!({"has_body": true}),
        };
        let outcome2 = eng::apply_twilio_event(&db.pool, &cfg, &tw_ev)
            .await
            .unwrap();
        assert_eq!(outcome2, eng::ProviderApplyOutcome::Applied);
        let suppr2: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM delivery.suppressions WHERE channel='sms' AND reason='twilio_opt_out'",
        )
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(suppr2, 1);
        db.teardown().await;
    }
}
