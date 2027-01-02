//! Mailgun official email adapter (`POST /v3/{domain}/messages`, HMAC-SHA256
//! webhook signing).

use std::time::Instant;

use open_engage_domain::ChannelKind;
use serde_json::{json, Map, Value};

use super::common::{
    basic_auth_value, boolean_field, callback_invalid, callback_payload_invalid, callback_verified,
    config_mailbox, config_secrets, event_timestamp, execute_probe, execute_send, hmac_sha256_hex,
    is_success, logo, lookup_region, optional_bool, optional_string, parse_replay_timestamp,
    probe_ok, require_object, required_string, resolve_base_url, resolve_message, safe_text,
    scalar_string, stable_event_id, validate_domain, within_replay_window, HttpResult, Mailbox,
    MAX_RETRY_AFTER_SECS,
};
use crate::channels::types::{
    classify_http_status, BoxAdapterFuture, CallbackAuth, ChannelMessage, ChannelProviderAdapter,
    FieldSpec, NonDestructiveTest, NormalizedEvent, OAuthStatus, ProviderCapabilities,
    ProviderContext, ProviderError, ProviderManifest, ProviderSource, RawCallback, SendOutcome,
    TestOutcome,
};
use crate::webhooks::constant_time_eq_pub;

const PROVIDER_KEY: &str = "mailgun";
const DEFAULT_BASE_URL: &str = "https://api.mailgun.net";
const REGIONS: &[(&str, &str)] = &[
    ("us", DEFAULT_BASE_URL),
    ("eu", "https://api.eu.mailgun.net"),
    ("au", "https://api.au.mailgun.net"),
];
const REPLAY_WINDOW_SECS: i64 = 900;

pub struct MailgunAdapter;

struct MailgunConfig {
    api_key: String,
    domain: String,
    base_url: String,
    from: Mailbox,
    test_mode: bool,
}

impl MailgunAdapter {
    pub fn manifest() -> ProviderManifest {
        let fields = vec![
            FieldSpec::secret("api_key", "API key", true),
            FieldSpec::secret("webhook_signing_key", "Webhook signing key", false),
            FieldSpec::text("domain", "Sending domain", true),
            FieldSpec::select("region", "Region", false, "us", &["us", "eu", "au"]),
            FieldSpec::text("from_email", "From email", true),
            boolean_field("test_mode", "Test mode"),
            FieldSpec::text("endpoint_url", "Endpoint URL override (testing)", false),
        ];
        ProviderManifest {
            provider_key: PROVIDER_KEY.into(),
            channel: ChannelKind::Email,
            name: "Mailgun".into(),
            provider_label: "Mailgun".into(),
            description: "Send email through your Mailgun sending domain.".into(),
            source: ProviderSource::Builtin,
            logo: logo("mailgun", "Mailgun"),
            accent: "#F06A6A".into(),
            short: "MG".into(),
            auth_types: vec!["basic".into()],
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
                max_body_bytes: Some(25 * 1024 * 1024),
            },
            docs_url: Some(
                "https://documentation.mailgun.com/docs/mailgun/api-reference/send/mailgun/messages"
                    .into(),
            ),
            legacy: false,
            deprecated: false,
            status: None,
        }
    }

    fn resolve_config(public: &Value, credentials: &Value) -> Result<MailgunConfig, ProviderError> {
        require_object(public, "public_config")?;
        require_object(credentials, "credentials")?;
        let api_key = required_string(credentials, "api_key", "Mailgun api_key")?;
        let _ = optional_string(
            credentials,
            "webhook_signing_key",
            "Mailgun webhook_signing_key",
        )?;
        let domain_raw = required_string(public, "domain", "Mailgun domain")?;
        let domain = validate_domain(&domain_raw, "Mailgun domain")?;
        let region =
            optional_string(public, "region", "Mailgun region")?.unwrap_or_else(|| "us".into());
        let default_base = lookup_region(&region, REGIONS, "Mailgun")?;
        let override_url = optional_string(public, "endpoint_url", "Mailgun endpoint_url")?;
        let base_url = resolve_base_url(&default_base, override_url.as_deref())?;
        let from_email = required_string(public, "from_email", "Mailgun from_email")?;
        let from = config_mailbox(&from_email, None, "Mailgun from_email")?;
        let test_mode = optional_bool(public, "test_mode", "Mailgun test_mode")?;
        Ok(MailgunConfig {
            api_key,
            domain,
            base_url,
            from,
            test_mode,
        })
    }
}

fn map_error(result: &HttpResult, secrets: &[String]) -> ProviderError {
    let parsed = serde_json::from_slice::<Value>(&result.body).ok();
    let body_message = parsed
        .as_ref()
        .and_then(|value| value.get("message"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let detail = safe_text(
        &body_message.unwrap_or_else(|| result.safe_text.clone()),
        secrets,
    );
    let retry_after = result.retry_after.or_else(|| {
        parsed
            .as_ref()
            .and_then(|value| value.get("retry-seconds"))
            .and_then(|value| {
                value
                    .as_u64()
                    .or_else(|| value.as_str().and_then(|s| s.parse::<u64>().ok()))
            })
            .map(|secs| secs.min(MAX_RETRY_AFTER_SECS))
    });
    let message = format!("Mailgun returned {}: {detail}", result.status);
    if result.status == 420 {
        return ProviderError::permanent("provider_rejected", message);
    }
    classify_http_status(result.status, retry_after, message, true)
}

fn map_mailgun_event(raw: &str) -> &'static str {
    match raw.trim().to_ascii_lowercase().as_str() {
        "delivered" => "delivered",
        "permanent_fail" => "bounced",
        "temporary_fail" => "undelivered",
        "failed" => "failed",
        "complained" => "complained",
        "unsubscribed" => "opt_out",
        "opened" => "opened",
        "clicked" => "clicked",
        "accepted" => "sent",
        _ => "unknown",
    }
}

fn encode_form(pairs: &[(String, String)]) -> String {
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    for (key, value) in pairs {
        serializer.append_pair(key, value);
    }
    serializer.finish()
}

struct SignatureFields {
    timestamp: String,
    token: String,
    signature: String,
}

fn field_string(map: &Map<String, Value>, key: &str) -> Option<String> {
    match map.get(key)? {
        Value::String(raw) if !raw.trim().is_empty() => Some(raw.clone()),
        Value::Number(number) => Some(number.to_string()),
        _ => None,
    }
}

fn signature_fields_from_map(map: &Map<String, Value>) -> Option<SignatureFields> {
    let nested = match map.get("signature") {
        Some(Value::Object(obj)) => Some(obj),
        _ => None,
    };
    let source = nested.unwrap_or(map);
    Some(SignatureFields {
        timestamp: field_string(source, "timestamp")?,
        token: field_string(source, "token")?,
        signature: field_string(source, "signature")?,
    })
}

fn form_body_map(body: &[u8]) -> Map<String, Value> {
    let mut map = Map::new();
    for (key, value) in url::form_urlencoded::parse(body) {
        map.insert(key.into_owned(), Value::String(value.into_owned()));
    }
    map
}

fn extract_signature_fields(req: &RawCallback) -> Option<SignatureFields> {
    if let Ok(Value::Object(map)) = serde_json::from_slice::<Value>(&req.body) {
        if let Some(fields) = signature_fields_from_map(&map) {
            return Some(fields);
        }
    }
    let mut map = Map::new();
    for (key, value) in &req.query {
        map.insert(key.clone(), Value::String(value.clone()));
    }
    if !req.body.is_empty() {
        for (key, value) in form_body_map(&req.body) {
            map.insert(key, value);
        }
    }
    if let Some(Value::String(raw)) = map.get("signature") {
        if let Ok(Value::Object(nested)) = serde_json::from_str::<Value>(raw) {
            if let Some(fields) = signature_fields_from_map(&nested) {
                return Some(fields);
            }
        }
    }
    signature_fields_from_map(&map)
}

fn parse_json_or_form(body: &[u8]) -> Result<Value, ProviderError> {
    if let Ok(value) = serde_json::from_slice::<Value>(body) {
        return Ok(value);
    }
    if body.is_empty() {
        return Err(callback_payload_invalid("Mailgun callback body is empty"));
    }
    Ok(Value::Object(form_body_map(body)))
}

fn event_message_id(obj: &Map<String, Value>) -> Option<String> {
    if let Some(headers) = obj
        .get("message")
        .and_then(|message| message.get("headers"))
        .and_then(Value::as_object)
    {
        for (key, value) in headers {
            if key.eq_ignore_ascii_case("message-id") {
                if let Some(id) = scalar_string(Some(value)) {
                    return Some(id);
                }
            }
        }
    }
    scalar_string(obj.get("message-id"))
}

impl ChannelProviderAdapter for MailgunAdapter {
    fn manifest(&self) -> ProviderManifest {
        Self::manifest()
    }

    fn validate_config(&self, public: &Value, credentials: &Value) -> Result<(), ProviderError> {
        let _ = Self::resolve_config(public, credentials)?;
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
            let url = format!("{}/v3/domains/{}", config.base_url, config.domain);
            let request = ctx
                .client
                .get(&url)
                .header(
                    reqwest::header::AUTHORIZATION,
                    basic_auth_value("api", &config.api_key),
                )
                .header(reqwest::header::ACCEPT, "application/json");
            let result = execute_probe(request, &secrets).await?;
            if !is_success(result.status) {
                return Err(map_error(&result, &secrets));
            }
            Ok(probe_ok("Mailgun domain probe succeeded", started))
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
            let mut form: Vec<(String, String)> = vec![
                (
                    "from".into(),
                    super::common::format_mailbox(&validated.from),
                ),
                ("to".into(), validated.recipient.email.clone()),
                ("subject".into(), validated.subject.clone()),
            ];
            if let Some(text) = &validated.text {
                form.push(("text".into(), text.clone()));
            }
            if let Some(html) = &validated.html {
                form.push(("html".into(), html.clone()));
            }
            if config.test_mode {
                form.push(("o:testmode".into(), "yes".into()));
            }
            if let Some(header) = &validated.unsubscribe_header {
                form.push(("h:List-Unsubscribe".into(), header.clone()));
            }
            for (key, value) in &validated.tags {
                let key = key.trim();
                if !key.is_empty() {
                    form.push((format!("v:{key}"), value.clone()));
                }
            }
            let body = encode_form(&form);
            let url = format!("{}/v3/{}/messages", config.base_url, config.domain);
            let request = ctx
                .client
                .post(&url)
                .header(
                    reqwest::header::AUTHORIZATION,
                    basic_auth_value("api", &config.api_key),
                )
                .header(
                    reqwest::header::CONTENT_TYPE,
                    "application/x-www-form-urlencoded",
                )
                .body(body);
            let result = execute_send(ctx.traced_request(request), &secrets).await?;
            if !is_success(result.status) {
                return Err(map_error(&result, &secrets));
            }
            let parsed: Value = serde_json::from_slice(&result.body).map_err(|_| {
                ProviderError::ambiguous(format!(
                    "Mailgun returned {} with a non-JSON response",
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
                        "Mailgun accepted message (status {}) without an id",
                        result.status
                    ))
                })?;
            Ok(SendOutcome {
                provider_message_id,
                status_code: Some(result.status),
                response: Some(result.capture),
                metadata: Value::Null,
            })
        })
    }

    fn verify_callback<'a>(
        &'a self,
        ctx: &'a ProviderContext<'a>,
        req: &'a RawCallback,
    ) -> BoxAdapterFuture<'a, Result<CallbackAuth, ProviderError>> {
        Box::pin(async move {
            let signing_key = optional_string(
                ctx.credentials,
                "webhook_signing_key",
                "Mailgun webhook_signing_key",
            )?
            .ok_or_else(|| callback_invalid("Mailgun webhook signing key is not configured"))?;
            let fields = extract_signature_fields(req)
                .ok_or_else(|| callback_invalid("Mailgun webhook signature fields are missing"))?;
            let timestamp_secs = parse_replay_timestamp(&fields.timestamp)
                .ok_or_else(|| callback_invalid("Mailgun webhook timestamp is invalid"))?;
            if !within_replay_window(timestamp_secs, REPLAY_WINDOW_SECS) {
                return Err(callback_invalid(
                    "Mailgun webhook timestamp outside allowed window",
                ));
            }
            let payload = format!("{}{}", fields.timestamp, fields.token);
            let expected = hmac_sha256_hex(signing_key.as_bytes(), payload.as_bytes())?;
            let provided = fields.signature.trim().to_ascii_lowercase();
            if !constant_time_eq_pub(expected.as_bytes(), provided.as_bytes()) {
                return Err(callback_invalid(
                    "Mailgun webhook signature verification failed",
                ));
            }
            Ok(callback_verified("mailgun_hmac_sha256", None))
        })
    }

    fn parse_callback(
        &self,
        _ctx: &ProviderContext<'_>,
        req: &RawCallback,
    ) -> Result<Vec<NormalizedEvent>, ProviderError> {
        let payload = parse_json_or_form(&req.body)?;
        let obj = payload
            .get("event-data")
            .and_then(Value::as_object)
            .or_else(|| payload.as_object())
            .ok_or_else(|| {
                callback_payload_invalid("Mailgun callback payload must be a JSON object")
            })?;
        let raw_type = scalar_string(obj.get("event"))
            .ok_or_else(|| callback_payload_invalid("Mailgun event is missing 'event'"))?;
        let event_type = map_mailgun_event(&raw_type);
        let provider_message_id = event_message_id(obj);
        let delivery_status = obj.get("delivery-status").and_then(Value::as_object);
        let recipient = scalar_string(obj.get("recipient"))
            .or_else(|| delivery_status.and_then(|status| scalar_string(status.get("recipient"))));
        let occurred_at = event_timestamp(obj.get("timestamp"));
        let severity = scalar_string(obj.get("severity"));
        let reason = scalar_string(obj.get("reason"));
        let delivery_code = delivery_status.and_then(|status| scalar_string(status.get("code")));
        let delivery_description =
            delivery_status.and_then(|status| scalar_string(status.get("description")));
        let error_code = delivery_code
            .clone()
            .or_else(|| delivery_description.clone())
            .or_else(|| reason.clone());
        let provider_event_id = scalar_string(obj.get("id")).unwrap_or_else(|| {
            let token = scalar_string(obj.get("token"))
                .or_else(|| extract_signature_fields(req).map(|fields| fields.token));
            if let Some(token) = token.filter(|token| !token.is_empty()) {
                return token;
            }
            stable_event_id(
                "mailgun",
                &[
                    &raw_type,
                    recipient.as_deref().unwrap_or(""),
                    occurred_at.as_deref().unwrap_or(""),
                    provider_message_id.as_deref().unwrap_or(""),
                ],
            )
        });
        let recipients: Vec<String> = recipient.iter().cloned().collect();
        Ok(vec![NormalizedEvent {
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
                "severity": severity,
                "reason": reason,
                "delivery_status_code": delivery_code,
                "delivery_status_description": delivery_description,
                "tags": obj.get("tags").cloned().unwrap_or(Value::Null),
            }),
        }])
    }
}
