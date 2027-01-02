//! Postmark official email adapter (`POST /email`). Postmark does not provide
//! HMAC webhook signatures; callbacks are verified with per-connection HTTP
//! Basic Auth (plus operator-configured source IP allowlisting at the proxy).

use std::time::Instant;

use open_engage_domain::ChannelKind;
use serde_json::{json, Map, Value};

use super::common::{
    basic_auth_matches, callback_invalid, callback_payload_invalid, callback_verified,
    config_mailbox, config_secrets, defaulted_text_field, event_timestamp, execute_probe,
    execute_send, helped, is_success, logo, optional_string, probe_ok, require_object,
    required_string, resolve_base_url, resolve_message, safe_text, scalar_string, stable_event_id,
    HttpResult, Mailbox,
};
use crate::channels::types::{
    classify_http_status, BoxAdapterFuture, CallbackAuth, ChannelMessage, ChannelProviderAdapter,
    FieldSpec, NonDestructiveTest, NormalizedEvent, OAuthStatus, ProviderCapabilities,
    ProviderContext, ProviderError, ProviderManifest, ProviderSource, RawCallback, SendOutcome,
    TestOutcome,
};

const PROVIDER_KEY: &str = "postmark";
const DEFAULT_BASE_URL: &str = "https://api.postmarkapp.com";

pub struct PostmarkAdapter;

struct PostmarkConfig {
    server_token: String,
    base_url: String,
    from: Mailbox,
    message_stream: String,
}

impl PostmarkAdapter {
    pub fn manifest() -> ProviderManifest {
        let fields = vec![
            FieldSpec::secret("server_token", "Server token", true),
            FieldSpec::text("from_email", "From email", true),
            FieldSpec::text("from_name", "From name", false),
            defaulted_text_field("message_stream", "Message stream", "outbound"),
            FieldSpec::text("webhook_username", "Webhook Basic Auth username", false),
            FieldSpec::secret("webhook_password", "Webhook Basic Auth password", false),
            helped(
                FieldSpec::text("webhook_ip_allowlist", "Webhook IP allowlist", false),
                "Comma-separated Postmark IP ranges for reverse-proxy enforcement; callbacks do not expose a client IP to the adapter.",
            ),
            FieldSpec::text("endpoint_url", "Endpoint URL override (testing)", false),
        ];
        ProviderManifest {
            provider_key: PROVIDER_KEY.into(),
            channel: ChannelKind::Email,
            name: "Postmark".into(),
            provider_label: "Postmark".into(),
            description: "Send transactional email through Postmark.".into(),
            source: ProviderSource::Builtin,
            logo: logo("postmark", "Postmark"),
            accent: "#FFD24A".into(),
            short: "PM".into(),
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
                max_body_bytes: Some(10 * 1024 * 1024),
            },
            docs_url: Some("https://postmarkapp.com/developer/api/email-api".into()),
            legacy: false,
            deprecated: false,
            status: None,
        }
    }

    fn resolve_config(
        public: &Value,
        credentials: &Value,
    ) -> Result<PostmarkConfig, ProviderError> {
        require_object(public, "public_config")?;
        require_object(credentials, "credentials")?;
        let server_token = required_string(credentials, "server_token", "Postmark server_token")?;
        let from_email = required_string(public, "from_email", "Postmark from_email")?;
        let from_name = optional_string(public, "from_name", "Postmark from_name")?;
        let from = config_mailbox(&from_email, from_name.as_deref(), "Postmark from_email")?;
        let message_stream = optional_string(public, "message_stream", "Postmark message_stream")?
            .unwrap_or_else(|| "outbound".to_string());
        let default_base = DEFAULT_BASE_URL;
        let override_url = optional_string(public, "endpoint_url", "Postmark endpoint_url")?;
        let base_url = resolve_base_url(default_base, override_url.as_deref())?;
        Ok(PostmarkConfig {
            server_token,
            base_url,
            from,
            message_stream,
        })
    }
}

fn webhook_credentials(
    public: &Value,
    credentials: &Value,
) -> Result<Option<(String, String)>, ProviderError> {
    let username = optional_string(public, "webhook_username", "Postmark webhook_username")?;
    let password = optional_string(credentials, "webhook_password", "Postmark webhook_password")?;
    match (username, password) {
        (Some(username), Some(password)) => {
            if username.contains(':') {
                return Err(ProviderError::config(
                    "Postmark webhook_username must not contain ':'",
                ));
            }
            Ok(Some((username, password)))
        }
        (None, None) => Ok(None),
        _ => Err(ProviderError::config(
            "Postmark webhook_username and webhook_password must be configured together",
        )),
    }
}

fn map_error(result: &HttpResult, secrets: &[String]) -> ProviderError {
    let parsed = serde_json::from_slice::<Value>(&result.body).ok();
    let error_code = parsed
        .as_ref()
        .and_then(|value| value.get("ErrorCode"))
        .and_then(|value| {
            value
                .as_i64()
                .or_else(|| value.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
        });
    let body_message = parsed
        .as_ref()
        .and_then(|value| value.get("Message"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let detail = safe_text(
        &body_message.unwrap_or_else(|| result.safe_text.clone()),
        secrets,
    );
    let code_part = error_code
        .map(|code| format!(" [ErrorCode {code}]"))
        .unwrap_or_default();
    let message = format!("Postmark returned {}{code_part}: {detail}", result.status);
    if result.status == 406 || error_code == Some(406) {
        return ProviderError::Permanent {
            reason: "recipient_suppressed".into(),
            opt_out: true,
            message,
        };
    }
    classify_http_status(result.status, result.retry_after, message, true)
}

fn map_postmark_event(raw: &str, hard_bounce: bool) -> &'static str {
    match raw.trim().to_ascii_lowercase().as_str() {
        "delivery" => "delivered",
        "bounce" => {
            if hard_bounce {
                "bounced"
            } else {
                "undelivered"
            }
        }
        "spamcomplaint" | "spam_complaint" => "complained",
        "subscriptionchange" | "subscription_change" => "opt_out",
        "open" => "opened",
        "click" => "clicked",
        _ => "unknown",
    }
}

const EVENT_TIMESTAMP_KEYS: &[&str] = &[
    "DeliveredAt",
    "BouncedAt",
    "ComplainedAt",
    "ChangedAt",
    "ReceivedAt",
    "OpenedAt",
    "ClickedAt",
];
const RECIPIENT_KEYS: &[&str] = &["Recipient", "Email", "To", "OriginalRecipient"];

fn parse_postmark_event(obj: &Map<String, Value>) -> Result<NormalizedEvent, ProviderError> {
    let raw_type = scalar_string(obj.get("RecordType"))
        .ok_or_else(|| callback_payload_invalid("Postmark event is missing 'RecordType'"))?;
    let bounce = obj.get("Bounce").and_then(Value::as_object);
    let type_code = bounce
        .and_then(|value| scalar_string(value.get("TypeCode")))
        .or_else(|| scalar_string(obj.get("TypeCode")));
    let bounce_type = bounce
        .and_then(|value| scalar_string(value.get("Type")))
        .or_else(|| scalar_string(obj.get("Type")));
    let hard_bounce = type_code.as_deref() == Some("1")
        || bounce_type
            .as_deref()
            .is_some_and(|value| value.eq_ignore_ascii_case("hardbounce"));
    let event_type = map_postmark_event(&raw_type, hard_bounce);
    let provider_message_id = scalar_string(obj.get("MessageID"));
    let recipient = RECIPIENT_KEYS
        .iter()
        .find_map(|key| scalar_string(obj.get(*key)));
    let occurred_at = EVENT_TIMESTAMP_KEYS
        .iter()
        .find_map(|key| event_timestamp(obj.get(*key)));
    let bounce_name = bounce
        .and_then(|value| scalar_string(value.get("Name")))
        .or_else(|| scalar_string(obj.get("Name")));
    let bounce_details = bounce
        .and_then(|value| scalar_string(value.get("Details")))
        .or_else(|| scalar_string(obj.get("Details")));
    let inactive = bounce
        .and_then(|value| value.get("Inactive"))
        .or_else(|| obj.get("Inactive"))
        .and_then(Value::as_bool);
    let can_activate = bounce
        .and_then(|value| value.get("CanActivate"))
        .or_else(|| obj.get("CanActivate"))
        .and_then(Value::as_bool);
    let error_code = bounce_name.clone().or_else(|| type_code.clone());
    let provider_event_id = stable_event_id(
        "postmark",
        &[
            provider_message_id.as_deref().unwrap_or(""),
            &raw_type,
            occurred_at.as_deref().unwrap_or(""),
            recipient.as_deref().unwrap_or(""),
            type_code.as_deref().unwrap_or(""),
        ],
    );
    let recipients: Vec<String> = recipient.iter().cloned().collect();
    Ok(NormalizedEvent {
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
            "record_type": raw_type,
            "type_code": type_code,
            "bounce_name": bounce_name,
            "bounce_details": bounce_details,
            "inactive": inactive,
            "can_activate": can_activate,
            "message_stream": scalar_string(obj.get("MessageStream")),
        }),
    })
}

impl ChannelProviderAdapter for PostmarkAdapter {
    fn manifest(&self) -> ProviderManifest {
        Self::manifest()
    }

    fn validate_config(&self, public: &Value, credentials: &Value) -> Result<(), ProviderError> {
        let _ = Self::resolve_config(public, credentials)?;
        let _ = webhook_credentials(public, credentials)?;
        let _ = optional_string(
            public,
            "webhook_ip_allowlist",
            "Postmark webhook_ip_allowlist",
        )?;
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
            let url = format!("{}/server", config.base_url);
            let request = ctx
                .client
                .get(&url)
                .header("X-Postmark-Server-Token", &config.server_token)
                .header(reqwest::header::ACCEPT, "application/json");
            let result = execute_probe(request, &secrets).await?;
            if !is_success(result.status) {
                return Err(map_error(&result, &secrets));
            }
            Ok(probe_ok("Postmark server probe succeeded", started))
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
            let mut payload = Map::new();
            payload.insert(
                "From".into(),
                Value::String(super::common::format_mailbox(&validated.from)),
            );
            payload.insert(
                "To".into(),
                Value::String(validated.recipient.email.clone()),
            );
            payload.insert("Subject".into(), Value::String(validated.subject.clone()));
            if let Some(text) = &validated.text {
                payload.insert("TextBody".into(), Value::String(text.clone()));
            }
            if let Some(html) = &validated.html {
                payload.insert("HtmlBody".into(), Value::String(html.clone()));
            }
            payload.insert(
                "MessageStream".into(),
                Value::String(config.message_stream.clone()),
            );
            if let Some(header) = &validated.unsubscribe_header {
                payload.insert(
                    "Headers".into(),
                    json!([{"Name": "List-Unsubscribe", "Value": header}]),
                );
            }
            if !validated.tags.is_empty() {
                let mut metadata = Map::new();
                for (key, value) in validated.tags.iter().take(10) {
                    let key = key.trim();
                    if !key.is_empty() {
                        metadata.insert(key.to_string(), Value::String(value.clone()));
                    }
                }
                if !metadata.is_empty() {
                    payload.insert("Metadata".into(), Value::Object(metadata));
                }
            }
            let url = format!("{}/email", config.base_url);
            let request = ctx
                .client
                .post(&url)
                .header("X-Postmark-Server-Token", &config.server_token)
                .header(reqwest::header::ACCEPT, "application/json")
                .json(&Value::Object(payload));
            let result = execute_send(ctx.traced_request(request), &secrets).await?;
            if !is_success(result.status) {
                return Err(map_error(&result, &secrets));
            }
            let parsed: Value = serde_json::from_slice(&result.body).map_err(|_| {
                ProviderError::ambiguous(format!(
                    "Postmark returned {} with a non-JSON response",
                    result.status
                ))
            })?;
            let provider_message_id = parsed
                .get("MessageID")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|id| !id.is_empty())
                .map(str::to_string)
                .ok_or_else(|| {
                    ProviderError::ambiguous(format!(
                        "Postmark accepted message (status {}) without MessageID",
                        result.status
                    ))
                })?;
            let submitted_at = scalar_string(parsed.get("SubmittedAt"));
            let metadata = match submitted_at {
                Some(value) => json!({"submitted_at": value}),
                None => Value::Null,
            };
            Ok(SendOutcome {
                provider_message_id,
                status_code: Some(result.status),
                response: Some(result.capture),
                metadata,
            })
        })
    }

    fn verify_callback<'a>(
        &'a self,
        ctx: &'a ProviderContext<'a>,
        req: &'a RawCallback,
    ) -> BoxAdapterFuture<'a, Result<CallbackAuth, ProviderError>> {
        Box::pin(async move {
            let username = optional_string(
                ctx.public_config,
                "webhook_username",
                "Postmark webhook_username",
            )
            .map_err(|_| callback_invalid("Postmark webhook Basic Auth credentials are invalid"))?;
            let password = optional_string(
                ctx.credentials,
                "webhook_password",
                "Postmark webhook_password",
            )
            .map_err(|_| callback_invalid("Postmark webhook Basic Auth credentials are invalid"))?;
            let (Some(username), Some(password)) = (username, password) else {
                return Err(callback_invalid(
                    "Postmark webhook Basic Auth credentials are not configured for this connection",
                ));
            };
            if username.contains(':') {
                return Err(callback_invalid(
                    "Postmark webhook Basic Auth credentials are invalid",
                ));
            }
            let header = req.header("Authorization").ok_or_else(|| {
                callback_invalid("Postmark webhook Authorization header is missing")
            })?;
            if !basic_auth_matches(header, &username, &password) {
                return Err(callback_invalid(
                    "Postmark webhook Basic Auth verification failed",
                ));
            }
            Ok(callback_verified(
                "postmark_basic_auth",
                Some(
                    "Postmark does not support HMAC signatures; verified with per-connection HTTP Basic Auth. Restrict source IPs at the reverse proxy.",
                ),
            ))
        })
    }

    fn parse_callback(
        &self,
        _ctx: &ProviderContext<'_>,
        req: &RawCallback,
    ) -> Result<Vec<NormalizedEvent>, ProviderError> {
        let parsed: Value = serde_json::from_slice(&req.body)
            .map_err(|_| callback_payload_invalid("Postmark callback body is not valid JSON"))?;
        match parsed {
            Value::Object(obj) => Ok(vec![parse_postmark_event(&obj)?]),
            Value::Array(items) => {
                let mut out = Vec::with_capacity(items.len());
                for item in items {
                    let Some(obj) = item.as_object() else {
                        return Err(callback_payload_invalid(
                            "Postmark event must be a JSON object",
                        ));
                    };
                    out.push(parse_postmark_event(obj)?);
                }
                Ok(out)
            }
            _ => Err(callback_payload_invalid(
                "Postmark callback body must be a JSON object",
            )),
        }
    }
}
