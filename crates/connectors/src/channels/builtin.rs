//! Builtin channel adapters: SES, Twilio, legacy push compatibility,
//! in-app placeholder adapter (engine owns the DB/inbox insert).

use std::time::Instant;

use base64::Engine;
use open_engage_domain::ChannelKind;
use serde_json::{json, Value};

use crate::push::{PushAdapter, PushConfig, PushError, PushSendRequest};
use crate::ses::{
    fetch_sns_certificate_with_client, sigv4_headers, valid_sns_cert_url, verify_sns_envelope,
    SesAdapter, SesConfig, SesError, SesSendRequest,
};
use crate::twilio::{
    parse_form, verify_twilio_signature, TwilioAdapter, TwilioConfig, TwilioError,
    TwilioSendRequest,
};

use super::credentials::{first_str, redact_text, secret_strings_in};
use super::http::{read_bounded_body, retry_after_from_headers, truncate_error_text};
use super::manifest::{
    BUILTIN_APNS_LEGACY, BUILTIN_FCM_LEGACY, BUILTIN_IN_APP, BUILTIN_SES, BUILTIN_TWILIO,
};
use super::types::{
    BoxAdapterFuture, CallbackAuth, ChannelMessage, ChannelProviderAdapter, CredentialRotation,
    FieldSpec, NonDestructiveTest, OAuthStatus, ProviderCapabilities, ProviderContext,
    ProviderError, ProviderLogo, ProviderManifest, ProviderSource, RawCallback, SendOutcome,
    TestOutcome,
};

fn object_or_empty(value: &Value) -> bool {
    value.is_null() || value.is_object()
}

fn require_object<'a>(value: &'a Value, label: &str) -> Result<&'a Value, ProviderError> {
    if object_or_empty(value) {
        Ok(value)
    } else {
        Err(ProviderError::config(format!(
            "{label} must be a JSON object"
        )))
    }
}

fn logo(key: &str, src_name: &str, alt: &str, background: Option<&str>) -> ProviderLogo {
    ProviderLogo {
        key: key.into(),
        src: format!("/provider-logos/{src_name}.svg"),
        alt: alt.into(),
        background: background.map(str::to_string),
        dark: None,
    }
}

fn auth_expired_or_permanent(status: u16, message: String) -> ProviderError {
    match status {
        401 | 403 => ProviderError::auth_expired(message),
        429 => ProviderError::rate_limited(message, None),
        408 | 425 | 500..=599 => ProviderError::retryable(message, None),
        _ => ProviderError::permanent("provider_rejected", message),
    }
}

fn map_ses_error(err: SesError) -> ProviderError {
    match err {
        SesError::Config(message) => ProviderError::Config(message),
        SesError::Retryable {
            retry_after_secs,
            message,
        } => ProviderError::Retryable {
            retry_after: retry_after_secs,
            message,
        },
        SesError::Permanent { reason, message } => ProviderError::Permanent {
            reason,
            opt_out: false,
            message,
        },
        SesError::Ambiguous(message) => ProviderError::Ambiguous(message),
    }
}

fn map_twilio_error(err: TwilioError) -> ProviderError {
    match err {
        TwilioError::Config(message) => ProviderError::Config(message),
        TwilioError::Retryable {
            retry_after_secs,
            message,
            ..
        } => ProviderError::Retryable {
            retry_after: retry_after_secs,
            message,
        },
        TwilioError::Permanent {
            reason,
            message,
            opt_out,
            ..
        } => ProviderError::Permanent {
            reason,
            opt_out,
            message,
        },
        TwilioError::Ambiguous(message) => ProviderError::Ambiguous(message),
    }
}

// ---------------------------------------------------------------------------
// SES
// ---------------------------------------------------------------------------

pub struct SesChannelAdapter;

impl SesChannelAdapter {
    pub fn manifest() -> ProviderManifest {
        let fields = vec![
            FieldSpec::text("access_key_id", "Access key ID", true),
            FieldSpec::secret("secret_access_key", "Secret access key", true),
            FieldSpec::select(
                "region",
                "Region",
                true,
                "us-east-1",
                &[
                    "us-east-1",
                    "us-west-2",
                    "eu-west-1",
                    "eu-central-1",
                    "ap-southeast-1",
                    "ap-northeast-1",
                ],
            ),
            FieldSpec::text("from_email", "From email", false),
            FieldSpec::text("endpoint_url", "Endpoint URL override (testing)", false),
            FieldSpec::text("sns_topic_arn", "SNS topic ARN for event callbacks", false),
        ];
        ProviderManifest {
            provider_key: BUILTIN_SES.into(),
            channel: ChannelKind::Email,
            name: "Amazon SES".into(),
            provider_label: "Amazon Web Services".into(),
            description: "Send email through your own AWS SES identity.".into(),
            source: ProviderSource::Builtin,
            logo: logo("ses", "ses", "Amazon SES", Some("#FF9900")),
            accent: "#FF9900".into(),
            short: "SES".into(),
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
            docs_url: Some("https://docs.aws.amazon.com/ses/latest/dg/send-email-api.html".into()),
            legacy: false,
            deprecated: false,
            status: None,
        }
    }

    fn resolve_config(
        public: &Value,
        credentials: &Value,
    ) -> Result<(SesConfig, String), ProviderError> {
        require_object(public, "public_config")?;
        require_object(credentials, "credentials")?;
        let access_key_id = first_str(credentials, &["access_key_id"])
            .or_else(|| first_str(public, &["access_key_id"]))
            .ok_or_else(|| ProviderError::config("SES access_key_id is required"))?;
        let secret_access_key = first_str(credentials, &["secret_access_key"])
            .ok_or_else(|| ProviderError::config("SES secret_access_key is required"))?;
        let region = first_str(public, &["region"])
            .or_else(|| first_str(credentials, &["region"]))
            .unwrap_or_else(|| "us-east-1".to_string());
        let from_email =
            first_str(public, &["from_email"]).or_else(|| first_str(credentials, &["from_email"]));
        let endpoint = first_str(public, &["endpoint_url"])
            .or_else(|| first_str(credentials, &["endpoint_url"]))
            .unwrap_or_else(|| format!("https://email.{region}.amazonaws.com"));
        let config = SesConfig {
            access_key_id,
            secret_access_key,
            region,
            from_email,
        };
        Ok((config, endpoint))
    }

    fn sns_topic_arn(public: &Value, credentials: &Value) -> Option<String> {
        first_str(public, &["sns_topic_arn"]).or_else(|| first_str(credentials, &["sns_topic_arn"]))
    }
}

impl ChannelProviderAdapter for SesChannelAdapter {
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
            let (config, endpoint) = Self::resolve_config(ctx.public_config, ctx.credentials)?;
            let started = Instant::now();
            let url = format!("{}/v2/email/account", endpoint.trim_end_matches('/'));
            let (auth, amz_date, content_hash) =
                sigv4_headers(&config, "GET", &url, b"", now_amz_pair());
            let response = ctx
                .client
                .get(&url)
                .header("content-type", "application/json")
                .header("x-amz-date", &amz_date)
                .header("x-amz-content-sha256", &content_hash)
                .header("authorization", &auth)
                .send()
                .await;
            let response = match response {
                Ok(r) => r,
                Err(e) if e.is_timeout() || e.is_connect() => {
                    return Err(ProviderError::retryable(
                        format!("SES probe failed: {}", e.without_url()),
                        None,
                    ))
                }
                Err(e) => {
                    return Err(ProviderError::retryable(
                        format!("SES probe failed: {}", e.without_url()),
                        None,
                    ))
                }
            };
            let status = response.status().as_u16();
            let (body, _) = read_bounded_body(response, 16_384).await?;
            let text = String::from_utf8_lossy(&body).to_string();
            let secrets = secret_strings_in(ctx.credentials);
            let safe_text = truncate_error_text(&redact_text(&text, &secrets), 300);
            if status == 200 {
                Ok(TestOutcome::ok(
                    NonDestructiveTest::ApiProbe,
                    "SES account probe succeeded",
                    started.elapsed().as_millis() as u64,
                ))
            } else {
                Err(auth_expired_or_permanent(
                    status,
                    format!("SES account probe returned {status}: {safe_text}"),
                ))
            }
        })
    }

    fn send<'a>(
        &'a self,
        ctx: &'a ProviderContext<'a>,
        msg: &'a ChannelMessage,
    ) -> BoxAdapterFuture<'a, Result<SendOutcome, ProviderError>> {
        Box::pin(async move {
            let (config, endpoint) = Self::resolve_config(ctx.public_config, ctx.credentials)?;
            let from = msg
                .from
                .clone()
                .filter(|s| !s.trim().is_empty())
                .or_else(|| config.from_email.clone())
                .ok_or_else(|| {
                    ProviderError::config("SES from address is required (connection or message)")
                })?;
            if msg.to.trim().is_empty() {
                return Err(ProviderError::config("SES recipient is required"));
            }
            let subject = msg
                .subject
                .clone()
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| ProviderError::config("SES subject is required"))?;
            let adapter = SesAdapter::with_client(config, endpoint, ctx.client.clone());
            let request = SesSendRequest {
                from,
                to: msg.to.clone(),
                subject,
                html: msg.html.clone(),
                text: msg.body.clone(),
                tags: msg.tags.clone(),
                unsubscribe_url: msg.unsubscribe_url.clone(),
            };
            let outcome = adapter.send_email(&request).await.map_err(map_ses_error)?;
            Ok(SendOutcome {
                provider_message_id: outcome.provider_message_id,
                status_code: Some(outcome.response.status_code),
                response: Some(outcome.response),
                metadata: Value::Null,
            })
        })
    }

    fn refresh_credentials<'a>(
        &'a self,
        _ctx: &'a mut ProviderContext<'a>,
    ) -> BoxAdapterFuture<'a, Result<Option<CredentialRotation>, ProviderError>> {
        Box::pin(async { Ok(None) })
    }

    fn verify_callback<'a>(
        &'a self,
        ctx: &'a ProviderContext<'a>,
        req: &'a RawCallback,
    ) -> BoxAdapterFuture<'a, Result<CallbackAuth, ProviderError>> {
        Box::pin(async move {
            let env: Value = serde_json::from_slice(&req.body).map_err(|_| {
                ProviderError::permanent(
                    "invalid_callback_payload",
                    "SNS callback body is not valid JSON",
                )
            })?;
            let typ = env.get("Type").and_then(Value::as_str).unwrap_or("");
            if !matches!(
                typ,
                "Notification" | "SubscriptionConfirmation" | "UnsubscribeConfirmation"
            ) {
                return Err(ProviderError::permanent(
                    "callback_signature_invalid",
                    "unexpected SNS message type",
                ));
            }
            let expected_topic = Self::sns_topic_arn(ctx.public_config, ctx.credentials)
                .ok_or_else(|| {
                    ProviderError::permanent(
                        "callback_signature_invalid",
                        "SNS topic ARN is not configured for this connection",
                    )
                })?;
            let topic = env.get("TopicArn").and_then(Value::as_str).unwrap_or("");
            if topic != expected_topic {
                return Err(ProviderError::permanent(
                    "callback_signature_invalid",
                    "SNS topic ARN mismatch",
                ));
            }
            let cert_url = env
                .get("SigningCertURL")
                .and_then(Value::as_str)
                .unwrap_or("");
            if !valid_sns_cert_url(cert_url) {
                return Err(ProviderError::permanent(
                    "callback_signature_invalid",
                    "invalid SNS signing certificate URL",
                ));
            }
            let cert = fetch_sns_certificate_with_client(ctx.client, cert_url)
                .await
                .map_err(|_| {
                    ProviderError::retryable("SNS signing certificate fetch failed", None)
                })?;
            if !verify_sns_envelope(&cert, &env) {
                return Err(ProviderError::permanent(
                    "callback_signature_invalid",
                    "SNS signature verification failed",
                ));
            }
            Ok(CallbackAuth::verified("aws_sns_rsa"))
        })
    }

    fn parse_callback(
        &self,
        _ctx: &ProviderContext<'_>,
        req: &RawCallback,
    ) -> Result<Vec<super::types::NormalizedEvent>, ProviderError> {
        parse_ses_callback(req)
    }
}

fn now_amz_pair() -> (String, String) {
    let now = chrono::Utc::now();
    (
        now.format("%Y%m%dT%H%M%SZ").to_string(),
        now.format("%Y%m%d").to_string(),
    )
}

fn parse_ses_callback(
    req: &RawCallback,
) -> Result<Vec<super::types::NormalizedEvent>, ProviderError> {
    use super::types::NormalizedEvent;
    let env: Value = serde_json::from_slice(&req.body).map_err(|_| {
        ProviderError::permanent(
            "invalid_callback_payload",
            "callback body is not valid JSON",
        )
    })?;
    let typ = env.get("Type").and_then(Value::as_str).unwrap_or("");
    if typ == "SubscriptionConfirmation" || typ == "UnsubscribeConfirmation" {
        let event_id = env
            .get("MessageId")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        return Ok(vec![NormalizedEvent {
            provider_event_id: event_id,
            event_type: "subscription_confirmation".into(),
            provider_message_id: None,
            recipient: None,
            recipients: Vec::new(),
            body: None,
            occurred_at: None,
            error_code: None,
            raw_type: Some(typ.to_string()),
            metadata: json!({
                "subscribe_url": env.get("SubscribeURL").and_then(Value::as_str),
                "topic_arn": env.get("TopicArn").and_then(Value::as_str),
            }),
        }]);
    }
    let sns_message_id = env
        .get("MessageId")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let message_raw = env.get("Message").and_then(Value::as_str);
    let message: Value = match message_raw {
        Some(raw) => serde_json::from_str(raw).map_err(|_| {
            ProviderError::permanent("invalid_callback_payload", "SES Message is not valid JSON")
        })?,
        None => env.clone(),
    };
    let event_type = message
        .get("eventType")
        .or_else(|| message.get("notificationType"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let normalized = ses_normalized_type(&event_type);
    let provider_message_id = message
        .get("mail")
        .and_then(|m| m.get("messageId"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let mut recipients: Vec<String> = Vec::new();
    let mut push_unique = |s: &str| {
        if !s.is_empty() && !recipients.iter().any(|x| x == s) {
            recipients.push(s.to_string());
        }
    };
    if let Some(dests) = message
        .get("mail")
        .and_then(|m| m.get("destination"))
        .and_then(Value::as_array)
    {
        for d in dests {
            if let Some(s) = d.as_str() {
                push_unique(s);
            }
        }
    }
    for (section, list_key) in [
        ("bounce", "bouncedRecipients"),
        ("complaint", "complainedRecipients"),
        ("delivery", "recipients"),
    ] {
        if let Some(arr) = message
            .get(section)
            .and_then(|o| o.get(list_key))
            .and_then(Value::as_array)
        {
            for item in arr {
                let email = item
                    .as_str()
                    .or_else(|| item.get("emailAddress").and_then(Value::as_str));
                if let Some(s) = email {
                    push_unique(s);
                }
            }
        }
    }
    let occurred_at = ["bounce", "complaint", "delivery", "mail"]
        .iter()
        .find_map(|section| {
            message
                .get(*section)
                .and_then(|o| o.get("timestamp"))
                .and_then(Value::as_str)
                .map(str::to_string)
        });
    let bounce_type = message
        .get("bounce")
        .and_then(|o| o.get("bounceType"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let bounce_sub_type = message
        .get("bounce")
        .and_then(|o| o.get("bounceSubType"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let provider_event_id = if sns_message_id.is_empty() {
        let fallback = format!(
            "{}:{}",
            provider_message_id.clone().unwrap_or_default(),
            event_type
        );
        fallback
    } else {
        sns_message_id
    };
    let recipient = recipients.first().cloned();
    Ok(vec![NormalizedEvent {
        provider_event_id,
        event_type: normalized.into(),
        provider_message_id,
        recipient,
        recipients,
        body: None,
        occurred_at,
        error_code: bounce_type.clone(),
        raw_type: Some(event_type.clone()),
        metadata: json!({
            "event_type": event_type,
            "bounce_type": bounce_type,
            "bounce_sub_type": bounce_sub_type,
        }),
    }])
}

fn ses_normalized_type(raw: &str) -> &'static str {
    match raw.trim().to_ascii_lowercase().as_str() {
        "delivery" => "delivered",
        "bounce" => "bounced",
        "complaint" => "complained",
        "reject" | "rendering failure" | "rendering_failure" => "failed",
        "deliverydelay" | "delivery_delay" => "undelivered",
        "open" => "opened",
        "click" => "clicked",
        "send" => "sent",
        _ => "failed",
    }
}

// ---------------------------------------------------------------------------
// Twilio
// ---------------------------------------------------------------------------

pub struct TwilioChannelAdapter;

impl TwilioChannelAdapter {
    pub fn manifest() -> ProviderManifest {
        let fields = vec![
            FieldSpec::text("account_sid", "Account SID", true),
            FieldSpec::secret("auth_token", "Auth token", true),
            FieldSpec::text("from_number", "From number", true),
            FieldSpec::text("endpoint_url", "Endpoint URL override (testing)", false),
        ];
        ProviderManifest {
            provider_key: BUILTIN_TWILIO.into(),
            channel: ChannelKind::Sms,
            name: "Twilio".into(),
            provider_label: "Twilio".into(),
            description: "Send SMS through your Twilio account.".into(),
            source: ProviderSource::Builtin,
            logo: logo("twilio", "twilio", "Twilio", Some("#F22F46")),
            accent: "#F22F46".into(),
            short: "Tw".into(),
            auth_types: vec!["basic".into()],
            oauth: Some(OAuthStatus::UNSUPPORTED),
            setup_fields: fields.clone(),
            config_schema: fields,
            capabilities: ProviderCapabilities {
                direct_send: true,
                event_webhook: true,
                inbound_callbacks: true,
                delivery_receipts: true,
                opt_out_keywords: true,
                token_refresh: false,
                non_destructive_test: NonDestructiveTest::ApiProbe,
                test_send: true,
                attachments: false,
                batch: false,
                device_providers: Vec::new(),
                custom_request_mapping: false,
                max_body_bytes: None,
            },
            docs_url: Some("https://www.twilio.com/docs/messaging/api/message-resource".into()),
            legacy: false,
            deprecated: false,
            status: None,
        }
    }

    fn resolve_config(
        public: &Value,
        credentials: &Value,
    ) -> Result<(TwilioConfig, String), ProviderError> {
        require_object(public, "public_config")?;
        require_object(credentials, "credentials")?;
        let account_sid = first_str(credentials, &["account_sid"])
            .or_else(|| first_str(public, &["account_sid"]))
            .ok_or_else(|| ProviderError::config("Twilio account_sid is required"))?;
        let auth_token = first_str(credentials, &["auth_token"])
            .ok_or_else(|| ProviderError::config("Twilio auth_token is required"))?;
        let from_number = first_str(public, &["from_number"])
            .or_else(|| first_str(credentials, &["from_number"]))
            .ok_or_else(|| ProviderError::config("Twilio from_number is required"))?;
        let endpoint = first_str(public, &["endpoint_url"])
            .or_else(|| first_str(credentials, &["endpoint_url"]))
            .unwrap_or_else(|| {
                "https://api.twilio.com/2010-04-01/Accounts/{sid}/Messages.json".to_string()
            });
        Ok((
            TwilioConfig {
                account_sid,
                auth_token,
                from_number,
            },
            endpoint,
        ))
    }

    fn probe_url(public: &Value, credentials: &Value, account_sid: &str) -> Option<String> {
        first_str(public, &["account_endpoint_url"])
            .or_else(|| first_str(credentials, &["account_endpoint_url"]))
            .or_else(|| {
                let messages = first_str(public, &["endpoint_url"])
                    .or_else(|| first_str(credentials, &["endpoint_url"]))
                    .unwrap_or_else(|| {
                        format!(
                            "https://api.twilio.com/2010-04-01/Accounts/{account_sid}/Messages.json"
                        )
                    });
                let rendered = messages.replace("{sid}", account_sid);
                rendered
                    .strip_suffix("/Messages.json")
                    .map(|base| format!("{base}.json"))
            })
    }
}

impl ChannelProviderAdapter for TwilioChannelAdapter {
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
            let (config, _) = Self::resolve_config(ctx.public_config, ctx.credentials)?;
            let Some(url) =
                Self::probe_url(ctx.public_config, ctx.credentials, &config.account_sid)
            else {
                return Err(ProviderError::permanent(
                    "provider_unsupported_capability",
                    "Twilio safe account probe URL could not be derived",
                ));
            };
            let started = Instant::now();
            let basic = base64::engine::general_purpose::STANDARD
                .encode(format!("{}:{}", config.account_sid, config.auth_token));
            let response = ctx
                .client
                .get(&url)
                .header(reqwest::header::AUTHORIZATION, format!("Basic {basic}"))
                .send()
                .await
                .map_err(|e| {
                    ProviderError::retryable(
                        format!("Twilio probe failed: {}", e.without_url()),
                        None,
                    )
                })?;
            let status = response.status().as_u16();
            let retry_after = retry_after_from_headers(response.headers());
            let (body, _) = read_bounded_body(response, 16_384).await?;
            let text = String::from_utf8_lossy(&body).to_string();
            let secrets = secret_strings_in(ctx.credentials);
            let safe_text = truncate_error_text(&redact_text(&text, &secrets), 300);
            if status == 200 {
                Ok(TestOutcome::ok(
                    NonDestructiveTest::ApiProbe,
                    "Twilio account probe succeeded",
                    started.elapsed().as_millis() as u64,
                ))
            } else if status == 429 {
                Err(ProviderError::rate_limited(
                    format!("Twilio account probe returned 429: {safe_text}"),
                    retry_after,
                ))
            } else if (500..=599).contains(&status) || status == 408 || status == 425 {
                Err(ProviderError::retryable(
                    format!("Twilio account probe returned {status}: {safe_text}"),
                    retry_after,
                ))
            } else if status == 401 || status == 403 {
                Err(ProviderError::auth_expired(format!(
                    "Twilio account probe returned {status}: {safe_text}"
                )))
            } else {
                Err(ProviderError::permanent(
                    "provider_rejected",
                    format!("Twilio account probe returned {status}: {safe_text}"),
                ))
            }
        })
    }

    fn send<'a>(
        &'a self,
        ctx: &'a ProviderContext<'a>,
        msg: &'a ChannelMessage,
    ) -> BoxAdapterFuture<'a, Result<SendOutcome, ProviderError>> {
        Box::pin(async move {
            let (config, endpoint) = Self::resolve_config(ctx.public_config, ctx.credentials)?;
            if msg.to.trim().is_empty() {
                return Err(ProviderError::config("Twilio recipient is required"));
            }
            let body = msg.text_body();
            if body.trim().is_empty() {
                return Err(ProviderError::config("Twilio message body is required"));
            }
            let status_callback = msg
                .status_callback
                .clone()
                .or_else(|| first_str(ctx.public_config, &["status_callback_url"]))
                .or_else(|| {
                    if ctx.callback_base_url.is_empty() {
                        None
                    } else {
                        Some(format!(
                            "{}/webhooks/providers/{}/{}",
                            ctx.callback_base_url.trim_end_matches('/'),
                            ctx.provider_key,
                            ctx.connection_id
                        ))
                    }
                });
            let adapter = TwilioAdapter::with_client(config, endpoint, ctx.client.clone());
            let outcome = adapter
                .send_sms(&TwilioSendRequest {
                    to: msg.to.clone(),
                    body,
                    status_callback,
                })
                .await
                .map_err(map_twilio_error)?;
            Ok(SendOutcome {
                provider_message_id: outcome.provider_message_id,
                status_code: Some(outcome.response.status_code),
                response: Some(outcome.response),
                metadata: Value::Null,
            })
        })
    }

    fn refresh_credentials<'a>(
        &'a self,
        _ctx: &'a mut ProviderContext<'a>,
    ) -> BoxAdapterFuture<'a, Result<Option<CredentialRotation>, ProviderError>> {
        Box::pin(async { Ok(None) })
    }

    fn verify_callback<'a>(
        &'a self,
        ctx: &'a ProviderContext<'a>,
        req: &'a RawCallback,
    ) -> BoxAdapterFuture<'a, Result<CallbackAuth, ProviderError>> {
        Box::pin(async move {
            let token = first_str(ctx.credentials, &["auth_token"])
                .ok_or_else(|| ProviderError::config("Twilio auth_token is required"))?;
            let header = req.header("x-twilio-signature").unwrap_or("");
            if header.is_empty() {
                return Err(ProviderError::permanent(
                    "callback_signature_invalid",
                    "missing X-Twilio-Signature",
                ));
            }
            let url = if !req.url.trim().is_empty() {
                req.url.clone()
            } else {
                format!(
                    "{}{}",
                    ctx.callback_base_url.trim_end_matches('/'),
                    req.path
                )
            };
            let params = parse_form(&req.body_str());
            if !verify_twilio_signature(&token, &url, &params, header) {
                return Err(ProviderError::permanent(
                    "callback_signature_invalid",
                    "Twilio signature verification failed",
                ));
            }
            Ok(CallbackAuth::verified("twilio_hmac_sha1"))
        })
    }

    fn parse_callback(
        &self,
        _ctx: &ProviderContext<'_>,
        req: &RawCallback,
    ) -> Result<Vec<super::types::NormalizedEvent>, ProviderError> {
        let params = parse_form(&req.body_str());
        let get = |name: &str| {
            params
                .iter()
                .find(|(k, _)| k == name)
                .map(|(_, v)| v.clone())
        };
        let status_raw = get("MessageStatus")
            .or_else(|| get("SmsStatus"))
            .unwrap_or_default();
        let message_sid = get("MessageSid")
            .or_else(|| get("SmsSid"))
            .or_else(|| get("SmsMessageSid"))
            .unwrap_or_else(|| {
                let hash = crate::webhooks::hmac_sha256_hex("twilio-inbound", &req.body);
                format!("inbound-{}", hash.chars().take(32).collect::<String>())
            });
        let body = get("Body");
        let to = get("To");
        let error_code = get("ErrorCode");
        let keyword = body
            .as_deref()
            .map(|b| {
                b.split_whitespace()
                    .next()
                    .unwrap_or("")
                    .to_ascii_uppercase()
            })
            .unwrap_or_default();
        let event_type = if matches!(
            keyword.as_str(),
            "STOP" | "STOPALL" | "UNSUBSCRIBE" | "CANCEL" | "END" | "QUIT"
        ) {
            "opt_out"
        } else if matches!(keyword.as_str(), "START" | "UNSTOP") {
            "opt_in"
        } else {
            twilio_normalized_status(&status_raw)
        };
        let provider_event_id = if status_raw.trim().is_empty() {
            format!("{message_sid}:{event_type}")
        } else {
            format!("{message_sid}:{status_raw}")
        };
        Ok(vec![super::types::NormalizedEvent {
            provider_event_id,
            event_type: event_type.into(),
            provider_message_id: Some(message_sid),
            recipient: to,
            recipients: Vec::new(),
            body,
            occurred_at: None,
            error_code,
            raw_type: Some(status_raw.clone()),
            metadata: json!({
                "message_status": status_raw,
            }),
        }])
    }
}

fn twilio_normalized_status(raw: &str) -> &'static str {
    match raw.trim().to_ascii_lowercase().as_str() {
        "delivered" => "delivered",
        "sent" => "sent",
        "failed" => "failed",
        "undelivered" => "undelivered",
        "queued" | "accepted" | "scheduled" | "sending" => "queued",
        "received" => "sent",
        "" => "unknown",
        _ => "unknown",
    }
}

// ---------------------------------------------------------------------------
// Legacy push (FCM legacy server key / static APNs bearer)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LegacyPushKind {
    Fcm,
    Apns,
}

pub struct LegacyPushChannelAdapter {
    kind: LegacyPushKind,
}

impl LegacyPushChannelAdapter {
    pub fn fcm_legacy() -> Self {
        LegacyPushChannelAdapter {
            kind: LegacyPushKind::Fcm,
        }
    }

    pub fn apns_legacy() -> Self {
        LegacyPushChannelAdapter {
            kind: LegacyPushKind::Apns,
        }
    }

    pub fn manifest_for(&self) -> ProviderManifest {
        match self.kind {
            LegacyPushKind::Fcm => Self::fcm_manifest(),
            LegacyPushKind::Apns => Self::apns_manifest(),
        }
    }

    pub fn fcm_manifest() -> ProviderManifest {
        let fields = vec![
            FieldSpec::secret("server_key", "FCM legacy server key", true),
            FieldSpec::text("endpoint_url", "Endpoint URL", false),
        ];
        ProviderManifest {
            provider_key: BUILTIN_FCM_LEGACY.into(),
            channel: ChannelKind::Push,
            name: "Firebase Cloud Messaging (legacy server key)".into(),
            provider_label: "Google".into(),
            description: "Deprecated FCM legacy HTTP server-key compatibility connection. Prefer FCM HTTP v1.".into(),
            source: ProviderSource::Builtin,
            logo: logo("fcm", "fcm", "Firebase Cloud Messaging (FCM)", Some("#DD2C00")),
            accent: "#DD2C00".into(),
            short: "FCM".into(),
            auth_types: vec!["api_key".into()],
            oauth: Some(OAuthStatus::UNSUPPORTED),
            setup_fields: fields.clone(),
            config_schema: fields,
            capabilities: ProviderCapabilities {
                direct_send: true,
                event_webhook: false,
                inbound_callbacks: false,
                delivery_receipts: false,
                opt_out_keywords: false,
                token_refresh: false,
                non_destructive_test: NonDestructiveTest::ConfigOnly,
                test_send: true,
                attachments: false,
                batch: false,
                device_providers: vec!["fcm".into()],
                custom_request_mapping: false,
                max_body_bytes: None,
            },
            docs_url: Some("https://firebase.google.com/docs/cloud-messaging/migrate-v1".into()),
            legacy: true,
            deprecated: true,
            status: None,
        }
    }

    pub fn apns_manifest() -> ProviderManifest {
        let fields = vec![
            FieldSpec::secret("bearer_token", "APNs legacy bearer token", true),
            FieldSpec::text("endpoint_url", "Endpoint URL", true),
        ];
        ProviderManifest {
            provider_key: BUILTIN_APNS_LEGACY.into(),
            channel: ChannelKind::Push,
            name: "Apple Push Notification service (legacy bearer)".into(),
            provider_label: "Apple".into(),
            description: "Deprecated APNs static bearer-token compatibility connection. Prefer APNs token auth (.p8 JWT).".into(),
            source: ProviderSource::Builtin,
            logo: logo("apns", "apns", "Apple Push Notification service (APNs)", None),
            accent: "#000000".into(),
            short: "APNs".into(),
            auth_types: vec!["token".into()],
            oauth: Some(OAuthStatus::UNSUPPORTED),
            setup_fields: fields.clone(),
            config_schema: fields,
            capabilities: ProviderCapabilities {
                direct_send: true,
                event_webhook: false,
                inbound_callbacks: false,
                delivery_receipts: false,
                opt_out_keywords: false,
                token_refresh: false,
                non_destructive_test: NonDestructiveTest::ConfigOnly,
                test_send: true,
                attachments: false,
                batch: false,
                device_providers: vec!["apns".into()],
                custom_request_mapping: false,
                max_body_bytes: None,
            },
            docs_url: Some("https://developer.apple.com/documentation/usernotifications".into()),
            legacy: true,
            deprecated: true,
            status: None,
        }
    }

    fn resolve(
        &self,
        public: &Value,
        credentials: &Value,
    ) -> Result<(String, String, &'static str, &'static str), ProviderError> {
        require_object(public, "public_config")?;
        require_object(credentials, "credentials")?;
        match self.kind {
            LegacyPushKind::Fcm => {
                let server_key = first_str(credentials, &["server_key", "api_key"])
                    .ok_or_else(|| ProviderError::config("FCM legacy server_key is required"))?;
                let endpoint = first_str(public, &["endpoint_url"])
                    .or_else(|| first_str(credentials, &["endpoint_url"]))
                    .unwrap_or_else(|| "https://fcm.googleapis.com/fcm/send".to_string());
                Ok((endpoint, server_key, "fcm", "key"))
            }
            LegacyPushKind::Apns => {
                let token = first_str(credentials, &["bearer_token", "token"])
                    .ok_or_else(|| ProviderError::config("APNs legacy bearer_token is required"))?;
                let endpoint = first_str(public, &["endpoint_url"])
                    .or_else(|| first_str(credentials, &["endpoint_url"]))
                    .ok_or_else(|| ProviderError::config("APNs legacy endpoint_url is required"))?;
                Ok((endpoint, token, "apns", "Bearer"))
            }
        }
    }
}

impl ChannelProviderAdapter for LegacyPushChannelAdapter {
    fn manifest(&self) -> ProviderManifest {
        self.manifest_for()
    }

    fn validate_config(&self, public: &Value, credentials: &Value) -> Result<(), ProviderError> {
        let _ = self.resolve(public, credentials)?;
        Ok(())
    }

    fn test_connection<'a>(
        &'a self,
        ctx: &'a ProviderContext<'a>,
    ) -> BoxAdapterFuture<'a, Result<TestOutcome, ProviderError>> {
        Box::pin(async move {
            let _ = self.resolve(ctx.public_config, ctx.credentials)?;
            Ok(TestOutcome::ok(
                NonDestructiveTest::ConfigOnly,
                "Legacy push configuration is valid; no safe non-destructive probe is available",
                0,
            ))
        })
    }

    fn send<'a>(
        &'a self,
        ctx: &'a ProviderContext<'a>,
        msg: &'a ChannelMessage,
    ) -> BoxAdapterFuture<'a, Result<SendOutcome, ProviderError>> {
        Box::pin(async move {
            let (endpoint, auth, provider, scheme) =
                self.resolve(ctx.public_config, ctx.credentials)?;
            if msg.to.trim().is_empty() {
                return Err(ProviderError::config("push device token is required"));
            }
            let adapter = PushAdapter::with_client(
                PushConfig {
                    provider: provider.to_string(),
                    endpoint,
                    auth,
                    auth_scheme: scheme.to_string(),
                },
                ctx.client.clone(),
            );
            let request = PushSendRequest {
                token: msg.to.clone(),
                title: msg.subject.clone().unwrap_or_default(),
                body: msg.body.clone(),
                data: msg.data.clone(),
                locale: msg.locale.clone(),
            };
            let outcome = adapter.send(&request).await.map_err(|err| match err {
                PushError::Config(m) => ProviderError::Config(m),
                PushError::Retryable { message } => ProviderError::Retryable {
                    retry_after: None,
                    message,
                },
                PushError::Permanent { message } => {
                    let reason = if message.contains("NotRegistered")
                        || message.contains("InvalidRegistration")
                        || message.contains("MismatchSenderId")
                        || message.contains("DeviceTokenNotForTopic")
                        || message.contains("BadDeviceToken")
                    {
                        "invalid_device_token"
                    } else {
                        "provider_rejected"
                    };
                    ProviderError::Permanent {
                        reason: reason.into(),
                        opt_out: false,
                        message,
                    }
                }
                PushError::Ambiguous(m) => ProviderError::Ambiguous(m),
            })?;
            Ok(SendOutcome {
                provider_message_id: outcome.provider_message_id,
                status_code: Some(outcome.response.status_code),
                response: Some(outcome.response),
                metadata: json!({ "legacy_push": true }),
            })
        })
    }

    fn refresh_credentials<'a>(
        &'a self,
        _ctx: &'a mut ProviderContext<'a>,
    ) -> BoxAdapterFuture<'a, Result<Option<CredentialRotation>, ProviderError>> {
        Box::pin(async { Ok(None) })
    }

    fn verify_callback<'a>(
        &'a self,
        _ctx: &'a ProviderContext<'a>,
        _req: &'a RawCallback,
    ) -> BoxAdapterFuture<'a, Result<CallbackAuth, ProviderError>> {
        Box::pin(async { Err(super::types::unsupported_capability("inbound callbacks")) })
    }

    fn parse_callback(
        &self,
        _ctx: &ProviderContext<'_>,
        _req: &RawCallback,
    ) -> Result<Vec<super::types::NormalizedEvent>, ProviderError> {
        Err(super::types::unsupported_capability("inbound callbacks"))
    }
}

// ---------------------------------------------------------------------------
// In-app
// ---------------------------------------------------------------------------

pub struct InAppAdapter;

impl InAppAdapter {
    pub fn manifest() -> ProviderManifest {
        ProviderManifest {
            provider_key: BUILTIN_IN_APP.into(),
            channel: ChannelKind::InApp,
            name: "Open-Engage In-App".into(),
            provider_label: "Open-Engage".into(),
            description:
                "Built-in in-app inbox delivery. No external provider credentials are required."
                    .into(),
            source: ProviderSource::Builtin,
            logo: logo(
                "openengage_in_app",
                "openengage_in_app",
                "Open-Engage In-App",
                None,
            ),
            accent: "#60A5FA".into(),
            short: "In-App".into(),
            auth_types: vec!["none".into()],
            oauth: Some(OAuthStatus::UNSUPPORTED),
            setup_fields: Vec::new(),
            config_schema: Vec::new(),
            capabilities: ProviderCapabilities {
                direct_send: true,
                event_webhook: false,
                inbound_callbacks: false,
                delivery_receipts: false,
                opt_out_keywords: false,
                token_refresh: false,
                non_destructive_test: NonDestructiveTest::ConfigOnly,
                test_send: false,
                attachments: false,
                batch: false,
                device_providers: Vec::new(),
                custom_request_mapping: false,
                max_body_bytes: None,
            },
            docs_url: None,
            legacy: false,
            deprecated: false,
            status: None,
        }
    }
}

impl ChannelProviderAdapter for InAppAdapter {
    fn manifest(&self) -> ProviderManifest {
        Self::manifest()
    }

    fn validate_config(&self, _public: &Value, _credentials: &Value) -> Result<(), ProviderError> {
        Ok(())
    }

    fn test_connection<'a>(
        &'a self,
        _ctx: &'a ProviderContext<'a>,
    ) -> BoxAdapterFuture<'a, Result<TestOutcome, ProviderError>> {
        Box::pin(async {
            Ok(TestOutcome::ok(
                NonDestructiveTest::ConfigOnly,
                "Built-in in-app delivery is available",
                0,
            ))
        })
    }

    fn send<'a>(
        &'a self,
        _ctx: &'a ProviderContext<'a>,
        msg: &'a ChannelMessage,
    ) -> BoxAdapterFuture<'a, Result<SendOutcome, ProviderError>> {
        Box::pin(async move {
            if msg.message_id.trim().is_empty() || msg.to.trim().is_empty() {
                return Err(ProviderError::config(
                    "in-app send requires message_id and recipient user id",
                ));
            }
            // Engine performs the actual DB/inbox insert exactly once on acceptance.
            let mut outcome = SendOutcome::accepted(msg.message_id.clone());
            outcome.metadata = json!({
                "channel": "in_app",
                "local_delivery": true,
                "engine_insert_required": true,
            });
            Ok(outcome)
        })
    }

    fn refresh_credentials<'a>(
        &'a self,
        _ctx: &'a mut ProviderContext<'a>,
    ) -> BoxAdapterFuture<'a, Result<Option<CredentialRotation>, ProviderError>> {
        Box::pin(async { Ok(None) })
    }

    fn verify_callback<'a>(
        &'a self,
        _ctx: &'a ProviderContext<'a>,
        _req: &'a RawCallback,
    ) -> BoxAdapterFuture<'a, Result<CallbackAuth, ProviderError>> {
        Box::pin(async { Err(super::types::unsupported_capability("inbound callbacks")) })
    }

    fn parse_callback(
        &self,
        _ctx: &ProviderContext<'_>,
        _req: &RawCallback,
    ) -> Result<Vec<super::types::NormalizedEvent>, ProviderError> {
        Err(super::types::unsupported_capability("inbound callbacks"))
    }
}

/// Builtin non-official adapters in deterministic key order.
pub fn builtin_adapters() -> Vec<std::sync::Arc<dyn ChannelProviderAdapter>> {
    use std::sync::Arc;
    vec![
        Arc::new(SesChannelAdapter),
        Arc::new(TwilioChannelAdapter),
        Arc::new(LegacyPushChannelAdapter::fcm_legacy()),
        Arc::new(LegacyPushChannelAdapter::apns_legacy()),
        Arc::new(InAppAdapter),
        Arc::new(super::webhook_bridge::SignedWebhookBridgeAdapter),
    ]
}
