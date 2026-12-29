use chrono::{DateTime, Utc};
use laravel::http::NoContent;
use open_engage_engine::delivery as eng;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::super::common::{prob, service_unavailable, svc_or_unavailable};

use super::*;

// ---------------------------------------------------------------------------
// Provider webhooks (01 section 13.1-13.2). 2xx only after durable
// persist; persist/config failure is 503 so the provider retries.
// ---------------------------------------------------------------------------

fn invalid_signature() -> Response {
    prob(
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

pub(super) async fn ses_webhook(request: &Request) -> Result<Response, Response> {
    let ct = request.header("content-type").unwrap_or("").to_string();
    if !ct.contains("text/plain") && !ct.contains("application/json") {
        return Err(prob(
            415,
            "unsupported_media_type",
            "Unsupported media type",
            "SES webhooks accept text/plain or application/json",
        ));
    }
    let body = body_bytes(request).unwrap_or(&[]);
    if body.len() > 1_048_576 {
        return Err(prob(
            413,
            "payload_too_large",
            "Payload too large",
            "body exceeds 1048576 bytes",
        ));
    }
    let env: Value = serde_json::from_slice(body).map_err(|_| {
        prob(
            400,
            "invalid_provider_payload",
            "Invalid provider payload",
            "body is not valid JSON",
        )
    })?;
    let svc = svc_or_unavailable("database unavailable").await?;
    // EventBridge envelope (no SNS signature fields): detail carries the
    // SES notification (01 section 13.1 step 7).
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
            return Err(prob(
                400,
                "invalid_provider_payload",
                "Invalid provider payload",
                "malformed EventBridge envelope",
            ));
        }
        let input = ses_input_from_message(&provider_event_id, &detail, body);
        eng::apply_ses_event(&svc.pool, &svc.config, &input)
            .await
            .map_err(|_| service_unavailable("failed to persist provider event"))?;
        return Ok(Response::new(NoContent).with_status(200));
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
        return Ok(Response::new(NoContent).with_status(200));
    }
    if typ != "Notification" {
        return Err(prob(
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
        return Err(prob(
            400,
            "invalid_provider_payload",
            "Invalid provider payload",
            "missing MessageId",
        ));
    }
    let message_raw = env.get("Message").and_then(|v| v.as_str()).unwrap_or("");
    let message: Value = serde_json::from_str(message_raw).map_err(|_| {
        prob(
            400,
            "invalid_provider_payload",
            "Invalid provider payload",
            "SES Message is not valid JSON",
        )
    })?;
    let input = ses_input_from_message(&sns_message_id, &message, body);
    eng::apply_ses_event(&svc.pool, &svc.config, &input)
        .await
        .map_err(|_| service_unavailable("failed to persist provider event"))?;
    Ok(Response::new(NoContent).with_status(200))
}

pub(super) async fn twilio_webhook(request: &Request) -> Result<Response, Response> {
    let ct = request.header("content-type").unwrap_or("");
    if !ct.contains("application/x-www-form-urlencoded") {
        return Err(prob(
            415,
            "unsupported_media_type",
            "Unsupported media type",
            "Twilio webhooks accept application/x-www-form-urlencoded",
        ));
    }
    let body = body_bytes(request).unwrap_or(&[]);
    if body.len() > 1_048_576 {
        return Err(prob(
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
    let body_str = String::from_utf8_lossy(body).to_string();
    let params = eng::parse_form(&body_str);
    let base = eng::public_base_url();
    let query_suffix = request
        .uri()
        .query()
        .map(|q| format!("?{q}"))
        .unwrap_or_default();
    let signed_url = format!("{base}/webhooks/providers/twilio{query_suffix}");
    let header_sig = request.header("x-twilio-signature").unwrap_or("");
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
            let h = hex::encode(&sha256_bytes(body)[..16]);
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
        raw_sha256: sha256_bytes(body),
        payload,
    };
    let svc = svc_or_unavailable("database unavailable").await?;
    eng::apply_twilio_event(&svc.pool, &svc.config, &input)
        .await
        .map_err(|_| service_unavailable("failed to persist provider event"))?;
    Ok(Response::new(NoContent).with_status(200))
}
