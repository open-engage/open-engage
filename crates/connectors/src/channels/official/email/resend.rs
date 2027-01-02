//! Resend official email adapter (`POST /emails`, Svix webhook signatures).

use std::time::Instant;

use base64::Engine;
use open_engage_domain::ChannelKind;
use serde_json::{json, Map, Value};

use super::common::{
    callback_invalid, callback_payload_invalid, callback_verified, config_mailbox, config_secrets,
    event_timestamp, execute_probe, execute_send, header_string, hmac_sha256_bytes, is_success,
    logo, optional_string, parse_replay_timestamp, probe_ok, require_object, required_string,
    resolve_base_url, resolve_message, safe_text, scalar_string, stable_event_id,
    within_replay_window, HttpResult, Mailbox,
};
use crate::channels::types::{
    classify_http_status, BoxAdapterFuture, CallbackAuth, ChannelMessage, ChannelProviderAdapter,
    FieldSpec, NonDestructiveTest, NormalizedEvent, OAuthStatus, ProviderCapabilities,
    ProviderContext, ProviderError, ProviderManifest, ProviderSource, RawCallback, SendOutcome,
    TestOutcome,
};
use crate::webhooks::constant_time_eq_pub;

const PROVIDER_KEY: &str = "resend";
const DEFAULT_BASE_URL: &str = "https://api.resend.com";
const REPLAY_WINDOW_SECS: i64 = 300;
const MAX_IDEMPOTENCY_KEY_LEN: usize = 256;

pub struct ResendAdapter;

struct ResendConfig {
    api_key: String,
    base_url: String,
    from: Mailbox,
    reply_to: Option<String>,
    webhook_signing_secret: Option<String>,
}

impl ResendAdapter {
    pub fn manifest() -> ProviderManifest {
        let fields = vec![
            FieldSpec::secret("api_key", "API key", true),
            FieldSpec::text("from_email", "From email", true),
            FieldSpec::text("reply_to", "Reply-to email", false),
            FieldSpec::text("domain", "Sending domain (optional)", false),
            FieldSpec::secret("webhook_signing_secret", "Webhook signing secret", false),
            FieldSpec::text("endpoint_url", "Endpoint URL override (testing)", false),
        ];
        ProviderManifest {
            provider_key: PROVIDER_KEY.into(),
            channel: ChannelKind::Email,
            name: "Resend".into(),
            provider_label: "Resend".into(),
            description: "Send email through Resend.".into(),
            source: ProviderSource::Builtin,
            logo: logo("resend", "Resend"),
            accent: "#000000".into(),
            short: "RE".into(),
            auth_types: vec!["api_key".into()],
            oauth: Some(OAuthStatus::UNSUPPORTED),
            setup_fields: fields.clone(),
            config_schema: fields,
            capabilities: ProviderCapabilities {
                direct_send: true,
                event_webhook: true,
                inbound_callbacks: true,
                delivery_receipts: true,
                opt_out_keywords: false,
                token_refresh: false,
                non_destructive_test: NonDestructiveTest::ApiProbe,
                test_send: true,
                attachments: false,
                batch: false,
                device_providers: Vec::new(),
                custom_request_mapping: false,
                max_body_bytes: Some(40 * 1024 * 1024),
            },
            docs_url: Some("https://resend.com/docs/api-reference/emails/send-email".into()),
            legacy: false,
            deprecated: false,
            status: None,
        }
    }

    fn resolve_config(public: &Value, credentials: &Value) -> Result<ResendConfig, ProviderError> {
        require_object(public, "public_config")?;
        require_object(credentials, "credentials")?;
        let api_key = required_string(credentials, "api_key", "Resend api_key")?;
        let from_email = required_string(public, "from_email", "Resend from_email")?;
        let from = config_mailbox(&from_email, None, "Resend from_email")?;
        let reply_to = optional_string(public, "reply_to", "Resend reply_to")?;
        if let Some(raw) = &reply_to {
            let _ = config_mailbox(raw, None, "Resend reply_to")?;
        }
        let _ = optional_string(public, "domain", "Resend domain")?;
        let webhook_signing_secret = optional_string(
            credentials,
            "webhook_signing_secret",
            "Resend webhook_signing_secret",
        )?;
        let override_url = optional_string(public, "endpoint_url", "Resend endpoint_url")?;
        let base_url = resolve_base_url(DEFAULT_BASE_URL, override_url.as_deref())?;
        Ok(ResendConfig {
            api_key,
            base_url,
            from,
            reply_to,
            webhook_signing_secret,
        })
    }
}

fn map_error(result: &HttpResult, secrets: &[String]) -> ProviderError {
    let parsed = serde_json::from_slice::<Value>(&result.body).ok();
    let detail = parsed
        .as_ref()
        .and_then(|value| {
            value
                .get("message")
                .or_else(|| value.get("error"))
                .and_then(Value::as_str)
        })
        .map(str::to_string)
        .unwrap_or_else(|| result.safe_text.clone());
    let detail = safe_text(&detail, secrets);
    let message = format!("Resend returned {}: {detail}", result.status);
    classify_http_status(result.status, result.retry_after, message, true)
}

fn idempotency_key(message_id: &str) -> Result<String, ProviderError> {
    let key = message_id.trim();
    if key.is_empty()
        || key.len() > MAX_IDEMPOTENCY_KEY_LEN
        || !key.chars().all(|c| c.is_ascii_graphic())
    {
        return Err(ProviderError::config(
            "message_id cannot be used as a Resend Idempotency-Key (printable ASCII, max 256 chars)",
        ));
    }
    Ok(key.to_string())
}

fn map_resend_event(raw: &str) -> &'static str {
    match raw.trim().to_ascii_lowercase().as_str() {
        "email.sent" => "sent",
        "email.scheduled" => "queued",
        "email.delivered" => "delivered",
        "email.delivery_delayed" => "undelivered",
        "email.bounced" => "bounced",
        "email.complained" => "complained",
        "email.opened" => "opened",
        "email.clicked" => "clicked",
        "email.failed" => "failed",
        "email.suppressed" => "failed",
        _ => "unknown",
    }
}

fn decode_webhook_secret(raw: &str) -> Option<Vec<u8>> {
    let trimmed = raw.trim();
    let encoded = trimmed.strip_prefix("whsec_").unwrap_or(trimmed).trim();
    if encoded.is_empty() {
        return None;
    }
    base64::engine::general_purpose::STANDARD
        .decode(encoded.as_bytes())
        .ok()
        .filter(|bytes| !bytes.is_empty())
}

/// Resend/Svix `svix-signature` header: space-separated `v1,<base64>` entries.
fn signature_matches(
    header: &str,
    secret: &[u8],
    signed_content: &[u8],
) -> Result<bool, ProviderError> {
    let expected = hmac_sha256_bytes(secret, signed_content)?;
    let mut matched = false;
    for entry in header.split_whitespace() {
        let Some((version, signature)) = entry.split_once(',') else {
            continue;
        };
        if version != "v1" {
            continue;
        }
        let Ok(provided) = base64::engine::general_purpose::STANDARD.decode(signature.trim())
        else {
            continue;
        };
        if constant_time_eq_pub(&expected, &provided) {
            matched = true;
        }
    }
    Ok(matched)
}

fn parse_resend_event(
    payload: &Value,
    svix_id: Option<&str>,
) -> Result<NormalizedEvent, ProviderError> {
    let obj = payload
        .as_object()
        .ok_or_else(|| callback_payload_invalid("Resend callback payload must be a JSON object"))?;
    let raw_type = scalar_string(obj.get("type"))
        .ok_or_else(|| callback_payload_invalid("Resend event is missing 'type'"))?;
    let event_type = map_resend_event(&raw_type);
    let data = obj.get("data").and_then(Value::as_object);
    let provider_message_id = data.and_then(|value| scalar_string(value.get("email_id")));
    let recipients: Vec<String> = data
        .and_then(|value| value.get("to"))
        .map(|to| match to {
            Value::Array(items) => items
                .iter()
                .filter_map(|item| scalar_string(Some(item)))
                .collect(),
            Value::String(value) => vec![value.clone()],
            _ => Vec::new(),
        })
        .unwrap_or_default();
    let recipient = recipients.first().cloned();
    let occurred_at = data
        .and_then(|value| event_timestamp(value.get("created_at")))
        .or_else(|| event_timestamp(obj.get("created_at")));
    let bounce = data
        .and_then(|value| value.get("bounce"))
        .and_then(Value::as_object);
    let bounce_type = bounce.and_then(|value| scalar_string(value.get("type")));
    let bounce_sub_type = bounce.and_then(|value| scalar_string(value.get("subType")));
    let bounce_message = bounce.and_then(|value| scalar_string(value.get("message")));
    let error_code = bounce_type.clone().or_else(|| bounce_message.clone());
    let provider_event_id = svix_id
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| {
            stable_event_id(
                "resend",
                &[
                    &raw_type,
                    provider_message_id.as_deref().unwrap_or(""),
                    recipient.as_deref().unwrap_or(""),
                    occurred_at.as_deref().unwrap_or(""),
                ],
            )
        });
    let mut metadata = Map::new();
    metadata.insert("event_type".into(), Value::String(raw_type.clone()));
    metadata.insert("bounce_type".into(), json!(bounce_type));
    metadata.insert("bounce_sub_type".into(), json!(bounce_sub_type));
    if let Some(data) = data {
        for key in ["subject", "from", "click", "open", "tag"] {
            if let Some(value) = data.get(key) {
                metadata.insert(key.into(), value.clone());
            }
        }
    }
    Ok(NormalizedEvent {
        provider_event_id,
        event_type: event_type.into(),
        provider_message_id,
        recipient,
        recipients,
        body: None,
        occurred_at,
        error_code,
        raw_type: Some(raw_type),
        metadata: Value::Object(metadata),
    })
}

impl ChannelProviderAdapter for ResendAdapter {
    fn manifest(&self) -> ProviderManifest {
        Self::manifest()
    }

    fn validate_config(&self, public: &Value, credentials: &Value) -> Result<(), ProviderError> {
        let config = Self::resolve_config(public, credentials)?;
        if let Some(secret) = &config.webhook_signing_secret {
            if decode_webhook_secret(secret).is_none() {
                return Err(ProviderError::config(
                    "Resend webhook_signing_secret must be base64 (optionally prefixed with whsec_)",
                ));
            }
        }
        Ok(())
    }

    fn test_connection<'a>(
        &'a self,
        ctx: &'a ProviderContext<'a>,
    ) -> BoxAdapterFuture<'a, Result<TestOutcome, ProviderError>> {
        Box::pin(async move {
            let config = Self::resolve_config(ctx.public_config, ctx.credentials)?;
            let secrets = config_secrets(ctx.public_config, ctx.credentials);
            let started = Instant::now();
            let url = format!("{}/domains", config.base_url);
            let request = ctx
                .client
                .get(&url)
                .header(
                    reqwest::header::AUTHORIZATION,
                    format!("Bearer {}", config.api_key),
                )
                .header(reqwest::header::ACCEPT, "application/json");
            let result = execute_probe(request, &secrets).await?;
            if !is_success(result.status) {
                return Err(map_error(&result, &secrets));
            }
            Ok(probe_ok("Resend domains probe succeeded", started))
        })
    }

    fn send<'a>(
        &'a self,
        ctx: &'a ProviderContext<'a>,
        msg: &'a ChannelMessage,
    ) -> BoxAdapterFuture<'a, Result<SendOutcome, ProviderError>> {
        Box::pin(async move {
            let config = Self::resolve_config(ctx.public_config, ctx.credentials)?;
            let validated = resolve_message(msg, &config.from)?;
            let idempotency_key = idempotency_key(&validated.message_id)?;
            let secrets = config_secrets(ctx.public_config, ctx.credentials);
            let mut payload = Map::new();
            payload.insert(
                "from".into(),
                Value::String(super::common::format_mailbox(&validated.from)),
            );
            payload.insert("to".into(), json!([validated.recipient.email.clone()]));
            payload.insert("subject".into(), Value::String(validated.subject.clone()));
            if let Some(text) = &validated.text {
                payload.insert("text".into(), Value::String(text.clone()));
            }
            if let Some(html) = &validated.html {
                payload.insert("html".into(), Value::String(html.clone()));
            }
            if let Some(reply_to) = &config.reply_to {
                payload.insert("reply_to".into(), Value::String(reply_to.clone()));
            }
            if let Some(header) = &validated.unsubscribe_header {
                payload.insert("headers".into(), json!({"List-Unsubscribe": header}));
            }
            if !validated.tags.is_empty() {
                let tags: Vec<Value> = validated
                    .tags
                    .iter()
                    .filter_map(|(key, value)| {
                        let key = key.trim();
                        if key.is_empty() {
                            None
                        } else {
                            Some(json!({"name": key, "value": value}))
                        }
                    })
                    .collect();
                if !tags.is_empty() {
                    payload.insert("tags".into(), Value::Array(tags));
                }
            }
            let url = format!("{}/emails", config.base_url);
            let request = ctx
                .client
                .post(&url)
                .header(
                    reqwest::header::AUTHORIZATION,
                    format!("Bearer {}", config.api_key),
                )
                .header("Idempotency-Key", idempotency_key)
                .header(reqwest::header::ACCEPT, "application/json")
                .json(&Value::Object(payload));
            let result = execute_send(ctx.traced_request(request), &secrets).await?;
            if !is_success(result.status) {
                return Err(map_error(&result, &secrets));
            }
            let parsed: Value = serde_json::from_slice(&result.body).map_err(|_| {
                ProviderError::ambiguous(format!(
                    "Resend returned {} with a non-JSON response",
                    result.status
                ))
            })?;
            let provider_message_id = parsed
                .get("id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|id| !id.is_empty())
                .map(str::to_string)
                .ok_or_else(|| {
                    ProviderError::ambiguous(format!(
                        "Resend accepted message (status {}) without an id",
                        result.status
                    ))
                })?;
            let replayed = header_string(&result.headers, "idempotent-replayed")
                .is_some_and(|value| value.eq_ignore_ascii_case("true"));
            Ok(SendOutcome {
                provider_message_id,
                status_code: Some(result.status),
                response: Some(result.capture),
                metadata: json!({"idempotent_replayed": replayed}),
            })
        })
    }

    fn verify_callback<'a>(
        &'a self,
        ctx: &'a ProviderContext<'a>,
        req: &'a RawCallback,
    ) -> BoxAdapterFuture<'a, Result<CallbackAuth, ProviderError>> {
        Box::pin(async move {
            let secret_raw = optional_string(
                ctx.credentials,
                "webhook_signing_secret",
                "Resend webhook_signing_secret",
            )?
            .ok_or_else(|| callback_invalid("Resend webhook signing secret is not configured"))?;
            let secret = decode_webhook_secret(&secret_raw)
                .ok_or_else(|| callback_invalid("Resend webhook signing secret is invalid"))?;
            let svix_id = req
                .header("svix-id")
                .ok_or_else(|| callback_invalid("Svix id header is missing"))?;
            let svix_timestamp = req
                .header("svix-timestamp")
                .ok_or_else(|| callback_invalid("Svix timestamp header is missing"))?;
            let svix_signature = req
                .header("svix-signature")
                .ok_or_else(|| callback_invalid("Svix signature header is missing"))?;
            let timestamp_secs = parse_replay_timestamp(svix_timestamp)
                .ok_or_else(|| callback_invalid("Svix timestamp is invalid"))?;
            if !within_replay_window(timestamp_secs, REPLAY_WINDOW_SECS) {
                return Err(callback_invalid(
                    "Svix timestamp outside allowed replay window",
                ));
            }
            let mut signed = Vec::new();
            signed.extend_from_slice(svix_id.as_bytes());
            signed.push(b'.');
            signed.extend_from_slice(svix_timestamp.as_bytes());
            signed.push(b'.');
            signed.extend_from_slice(&req.body);
            if !signature_matches(svix_signature, &secret, &signed)? {
                return Err(callback_invalid("Svix signature verification failed"));
            }
            Ok(callback_verified("resend_svix", None))
        })
    }

    fn parse_callback(
        &self,
        _ctx: &ProviderContext<'_>,
        req: &RawCallback,
    ) -> Result<Vec<NormalizedEvent>, ProviderError> {
        let parsed: Value = serde_json::from_slice(&req.body)
            .map_err(|_| callback_payload_invalid("Resend callback body is not valid JSON"))?;
        let svix_id = req.header("svix-id");
        match parsed {
            Value::Array(items) => {
                let mut out = Vec::with_capacity(items.len());
                for item in &items {
                    out.push(parse_resend_event(item, svix_id)?);
                }
                Ok(out)
            }
            Value::Object(_) => Ok(vec![parse_resend_event(&parsed, svix_id)?]),
            _ => Err(callback_payload_invalid(
                "Resend callback body must be a JSON object",
            )),
        }
    }
}
