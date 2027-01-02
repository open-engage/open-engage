//! Twilio SendGrid official email adapter (`POST /v3/mail/send`, ECDSA P-256
//! event webhook verification).

use std::time::Instant;

use base64::Engine;
use open_engage_domain::ChannelKind;
use ring::signature::{UnparsedPublicKey, ECDSA_P256_SHA256_ASN1};
use serde_json::{json, Value};

use super::common::{
    self, boolean_field, callback_invalid, callback_payload_invalid, callback_verified,
    config_mailbox, config_secrets, event_timestamp, execute_probe, execute_send, header_string,
    helped, is_success, logo, lookup_region, optional_bool, optional_string, optional_text_string,
    parse_replay_timestamp, probe_ok, require_object, required_string, resolve_base_url,
    resolve_message, safe_text, scalar_string, stable_event_id, textarea_field,
    within_replay_window, HttpResult,
};
use crate::channels::types::classify_http_status;
use crate::channels::types::{
    BoxAdapterFuture, CallbackAuth, ChannelMessage, ChannelProviderAdapter, FieldSpec,
    NormalizedEvent, OAuthStatus, ProviderCapabilities, ProviderContext, ProviderError,
    ProviderManifest, ProviderSource, RawCallback, SendOutcome, TestOutcome,
};

const PROVIDER_KEY: &str = "sendgrid";
const DEFAULT_BASE_URL: &str = "https://api.sendgrid.com";
const REGIONS: &[(&str, &str)] = &[
    ("global", DEFAULT_BASE_URL),
    ("eu", "https://api.eu.sendgrid.com"),
];
const REPLAY_WINDOW_SECS: i64 = 300;

pub struct SendGridAdapter;

struct SendGridConfig {
    api_key: String,
    base_url: String,
    from: common::Mailbox,
    sandbox_mode: bool,
    webhook_verification_key: Option<String>,
}

impl SendGridAdapter {
    pub fn manifest() -> ProviderManifest {
        let fields = vec![
            FieldSpec::secret("api_key", "API key", true),
            FieldSpec::text("from_email", "From email", true),
            FieldSpec::text("from_name", "From name", false),
            FieldSpec::select("region", "Region", false, "global", &["global", "eu"]),
            boolean_field("sandbox_mode", "Sandbox mode"),
            helped(
                textarea_field("webhook_verification_key", "Event webhook verification key"),
                "SendGrid Event Webhook public ECDSA P-256 key (PEM or base64 DER).",
            ),
            FieldSpec::text("endpoint_url", "Endpoint URL override (testing)", false),
        ];
        ProviderManifest {
            provider_key: PROVIDER_KEY.into(),
            channel: ChannelKind::Email,
            name: "SendGrid".into(),
            provider_label: "Twilio SendGrid".into(),
            description: "Send email through your Twilio SendGrid account.".into(),
            source: ProviderSource::Builtin,
            logo: logo("sendgrid", "SendGrid"),
            accent: "#1A82E2".into(),
            short: "SG".into(),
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
                non_destructive_test: crate::channels::types::NonDestructiveTest::ApiProbe,
                test_send: true,
                attachments: false,
                batch: false,
                device_providers: Vec::new(),
                custom_request_mapping: false,
                max_body_bytes: Some(30 * 1024 * 1024),
            },
            docs_url: Some("https://docs.sendgrid.com/api-reference/mail-send/mail-send".into()),
            legacy: false,
            deprecated: false,
            status: None,
        }
    }

    fn resolve_config(
        public: &Value,
        credentials: &Value,
    ) -> Result<SendGridConfig, ProviderError> {
        require_object(public, "public_config")?;
        require_object(credentials, "credentials")?;
        let api_key = required_string(credentials, "api_key", "SendGrid api_key")?;
        let from_email = required_string(public, "from_email", "SendGrid from_email")?;
        let from_name = optional_string(public, "from_name", "SendGrid from_name")?;
        let from = config_mailbox(&from_email, from_name.as_deref(), "SendGrid from_email")?;
        let region = optional_string(public, "region", "SendGrid region")?
            .unwrap_or_else(|| "global".to_string());
        let default_base = lookup_region(&region, REGIONS, "SendGrid")?;
        let override_url = optional_string(public, "endpoint_url", "SendGrid endpoint_url")?;
        let base_url = resolve_base_url(&default_base, override_url.as_deref())?;
        let sandbox_mode = optional_bool(public, "sandbox_mode", "SendGrid sandbox_mode")?;
        let webhook_verification_key = optional_text_string(
            public,
            "webhook_verification_key",
            "SendGrid webhook_verification_key",
        )?;
        Ok(SendGridConfig {
            api_key,
            base_url,
            from,
            sandbox_mode,
            webhook_verification_key,
        })
    }
}

fn decode_ecdsa_public_key(raw: &str) -> Result<Vec<u8>, String> {
    let compact: String = if raw.contains("-----BEGIN") {
        raw.lines()
            .filter(|line| !line.trim_start().starts_with("-----"))
            .flat_map(|line| line.chars().filter(|c| !c.is_whitespace()))
            .collect()
    } else {
        raw.chars().filter(|c| !c.is_whitespace()).collect()
    };
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(compact.as_bytes())
        .map_err(|_| "webhook verification key is not valid base64".to_string())?;
    if decoded.len() == 65 && decoded[0] == 0x04 {
        return Ok(decoded);
    }
    if decoded.len() >= 65 {
        let start = decoded.len() - 65;
        if decoded[start] == 0x04 {
            return Ok(decoded[start..].to_vec());
        }
    }
    Err("webhook verification key is not a P-256 public key".to_string())
}

fn map_error(result: &HttpResult, secrets: &[String]) -> ProviderError {
    let parsed = serde_json::from_slice::<Value>(&result.body).ok();
    let detail = parsed
        .as_ref()
        .and_then(|value| value.get("errors"))
        .and_then(Value::as_array)
        .and_then(|errors| errors.first())
        .and_then(|first| first.get("message"))
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| result.safe_text.clone());
    let detail = safe_text(&detail, secrets);
    let message = format!("SendGrid returned {}: {detail}", result.status);
    classify_http_status(result.status, result.retry_after, message, true)
}

fn map_sendgrid_event(raw: &str, bounce_type: Option<&str>, reason: Option<&str>) -> &'static str {
    match raw.trim().to_ascii_lowercase().as_str() {
        "delivered" => "delivered",
        "bounce" => {
            if bounce_type.is_some_and(|value| value.eq_ignore_ascii_case("blocked")) {
                "failed"
            } else {
                "bounced"
            }
        }
        "dropped" => map_dropped_reason(reason),
        "deferred" => "undelivered",
        "spamreport" => "complained",
        "unsubscribe" | "group_unsubscribe" => "opt_out",
        "group_resubscribe" => "opt_in",
        "open" => "opened",
        "click" => "clicked",
        "processed" => "sent",
        _ => "unknown",
    }
}

fn map_dropped_reason(reason: Option<&str>) -> &'static str {
    let reason = reason.unwrap_or("").to_ascii_lowercase();
    if reason.contains("unsubscrib") {
        "opt_out"
    } else if reason.contains("bounce") {
        "bounced"
    } else if reason.contains("spam") || reason.contains("abuse") {
        "complained"
    } else {
        "failed"
    }
}

impl ChannelProviderAdapter for SendGridAdapter {
    fn manifest(&self) -> ProviderManifest {
        Self::manifest()
    }

    fn validate_config(&self, public: &Value, credentials: &Value) -> Result<(), ProviderError> {
        let config = Self::resolve_config(public, credentials)?;
        if let Some(key) = &config.webhook_verification_key {
            decode_ecdsa_public_key(key).map_err(ProviderError::config)?;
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
            let url = format!("{}/v3/scopes", config.base_url);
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
            Ok(probe_ok("SendGrid scopes probe succeeded", started))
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
            let secrets = config_secrets(ctx.public_config, ctx.credentials);
            let from = match validated.from.name.as_deref() {
                Some(name) => json!({"email": validated.from.email, "name": name}),
                None => json!({"email": validated.from.email}),
            };
            let mut personalization = json!({
                "to": [{"email": validated.recipient.email}],
                "subject": validated.subject,
            });
            if let Some(header) = &validated.unsubscribe_header {
                personalization["headers"] = json!({"List-Unsubscribe": header});
            }
            let mut content = Vec::new();
            if let Some(text) = &validated.text {
                content.push(json!({"type": "text/plain", "value": text}));
            }
            if let Some(html) = &validated.html {
                content.push(json!({"type": "text/html", "value": html}));
            }
            let mut payload = json!({
                "personalizations": [personalization],
                "from": from,
                "content": content,
            });
            if config.sandbox_mode {
                payload["mail_settings"] = json!({"sandbox_mode": {"enable": true}});
            }
            if !validated.tags.is_empty() {
                let mut custom_args = serde_json::Map::new();
                for (key, value) in &validated.tags {
                    let key = key.trim();
                    if !key.is_empty() {
                        custom_args.insert(key.to_string(), Value::String(value.clone()));
                    }
                }
                if !custom_args.is_empty() {
                    payload["custom_args"] = Value::Object(custom_args);
                }
            }
            let url = format!("{}/v3/mail/send", config.base_url);
            let request = ctx
                .client
                .post(&url)
                .header(
                    reqwest::header::AUTHORIZATION,
                    format!("Bearer {}", config.api_key),
                )
                .json(&payload);
            let result = execute_send(ctx.traced_request(request), &secrets).await?;
            if !is_success(result.status) {
                return Err(map_error(&result, &secrets));
            }
            let provider_message_id =
                header_string(&result.headers, "x-message-id").ok_or_else(|| {
                    ProviderError::ambiguous(format!(
                        "SendGrid accepted message (status {}) without X-Message-Id",
                        result.status
                    ))
                })?;
            Ok(SendOutcome {
                provider_message_id,
                status_code: Some(result.status),
                response: Some(result.capture),
                metadata: json!({"sandbox_mode": config.sandbox_mode}),
            })
        })
    }

    fn verify_callback<'a>(
        &'a self,
        ctx: &'a ProviderContext<'a>,
        req: &'a RawCallback,
    ) -> BoxAdapterFuture<'a, Result<CallbackAuth, ProviderError>> {
        Box::pin(async move {
            let key_raw = optional_text_string(
                ctx.public_config,
                "webhook_verification_key",
                "SendGrid webhook_verification_key",
            )?
            .ok_or_else(|| {
                callback_invalid("SendGrid webhook verification key is not configured")
            })?;
            let point = decode_ecdsa_public_key(&key_raw)
                .map_err(|_| callback_invalid("SendGrid webhook verification key is invalid"))?;
            let signature_header = req
                .header("X-Twilio-Email-Event-Webhook-Signature")
                .ok_or_else(|| callback_invalid("SendGrid webhook signature header is missing"))?;
            let timestamp = req
                .header("X-Twilio-Email-Event-Webhook-Timestamp")
                .ok_or_else(|| callback_invalid("SendGrid webhook timestamp header is missing"))?;
            let timestamp_secs = parse_replay_timestamp(timestamp)
                .ok_or_else(|| callback_invalid("SendGrid webhook timestamp is invalid"))?;
            if !within_replay_window(timestamp_secs, REPLAY_WINDOW_SECS) {
                return Err(callback_invalid(
                    "SendGrid webhook timestamp outside allowed window",
                ));
            }
            let signature = base64::engine::general_purpose::STANDARD
                .decode(signature_header.trim().as_bytes())
                .map_err(|_| callback_invalid("SendGrid webhook signature is not valid base64"))?;
            let mut signed = Vec::with_capacity(timestamp.len() + req.body.len());
            signed.extend_from_slice(timestamp.as_bytes());
            signed.extend_from_slice(&req.body);
            let verifier = UnparsedPublicKey::new(&ECDSA_P256_SHA256_ASN1, point.as_slice());
            verifier
                .verify(&signed, &signature)
                .map_err(|_| callback_invalid("SendGrid webhook signature verification failed"))?;
            Ok(callback_verified("sendgrid_ecdsa_p256", None))
        })
    }

    fn parse_callback(
        &self,
        _ctx: &ProviderContext<'_>,
        req: &RawCallback,
    ) -> Result<Vec<NormalizedEvent>, ProviderError> {
        let parsed: Value = serde_json::from_slice(&req.body)
            .map_err(|_| callback_payload_invalid("SendGrid callback body is not valid JSON"))?;
        let events = match parsed {
            Value::Array(items) => items,
            Value::Object(_) => vec![parsed],
            _ => {
                return Err(callback_payload_invalid(
                    "SendGrid callback body must be a JSON array",
                ))
            }
        };
        let mut out = Vec::with_capacity(events.len());
        for event in events {
            let Some(obj) = event.as_object() else {
                return Err(callback_payload_invalid(
                    "SendGrid event must be a JSON object",
                ));
            };
            let raw_type = obj
                .get("event")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .ok_or_else(|| callback_payload_invalid("SendGrid event is missing 'event'"))?
                .to_string();
            let email = obj
                .get("email")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_string);
            let smg_id = scalar_string(obj.get("sg_message_id"));
            let smtp_id = scalar_string(obj.get("smtp-id"));
            let provider_message_id = smg_id.or(smtp_id);
            let timestamp_value = obj.get("timestamp");
            let occurred_at = event_timestamp(timestamp_value);
            let timestamp_string = scalar_string(timestamp_value).unwrap_or_default();
            let status = scalar_string(obj.get("status"));
            let reason = scalar_string(obj.get("reason"));
            let bounce_type = scalar_string(obj.get("type"));
            let bounce_classification = scalar_string(obj.get("bounce_classification"));
            let event_type =
                map_sendgrid_event(&raw_type, bounce_type.as_deref(), reason.as_deref());
            let provider_event_id = scalar_string(obj.get("sg_event_id")).unwrap_or_else(|| {
                stable_event_id(
                    "sendgrid",
                    &[
                        &raw_type,
                        email.as_deref().unwrap_or(""),
                        &timestamp_string,
                        provider_message_id.as_deref().unwrap_or(""),
                    ],
                )
            });
            let error_code = status
                .clone()
                .or_else(|| bounce_type.clone())
                .or_else(|| reason.clone());
            let mut recipients = Vec::new();
            if let Some(addr) = &email {
                recipients.push(addr.clone());
            }
            let recipient = recipients.first().cloned();
            out.push(NormalizedEvent {
                provider_event_id,
                event_type: event_type.into(),
                provider_message_id,
                recipient,
                recipients,
                body: None,
                occurred_at,
                error_code,
                raw_type: Some(raw_type.clone()),
                metadata: json!({
                    "event_type": raw_type,
                    "reason": reason,
                    "status": status,
                    "bounce_type": bounce_type,
                    "bounce_classification": bounce_classification,
                    "category": obj.get("category").cloned().unwrap_or(Value::Null),
                    "url": scalar_string(obj.get("url")),
                }),
            });
        }
        Ok(out)
    }
}
