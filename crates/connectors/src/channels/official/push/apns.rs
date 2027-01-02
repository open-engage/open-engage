//! APNs token-based provider API adapter: `.p8` ES256 provider JWT cached
//! for 50 minutes, HTTP/2 JSON requests, per-device payload/header mapping and
//! APNs `reason` classification.

use std::time::{Duration, Instant};

use open_engage_domain::ChannelKind;
use serde_json::{json, Map, Value};
use uuid::Uuid;

use super::shared::{
    capture_safe, data_badge, data_string, device_invalid, field, fingerprint, join_url, logo,
    now_unix, parse_bool, payload_too_large, push_body, push_title, read_response, require_objects,
    retry_after, safe_detail, secret_list, send_transport_error, sign_es256_jwt, validate_ec_key,
    validate_path_segment, AsyncTokenCache, CachedToken, EndpointGuard,
};
use crate::channels::credentials::{config_or_credential, first_str};
use crate::channels::http::DEFAULT_MAX_RESPONSE_BYTES;
use crate::channels::types::{
    BoxAdapterFuture, CallbackAuth, ChannelMessage, ChannelProviderAdapter, CredentialRotation,
    NonDestructiveTest, OAuthStatus, ProviderCapabilities, ProviderContext, ProviderError,
    ProviderManifest, ProviderSource, RawCallback, SendOutcome, TestOutcome,
};
use crate::webhooks::SsrfPolicy;

pub const APNS_PROVIDER_KEY: &str = "apns";
const APNS_PRODUCTION_URL: &str = "https://api.push.apple.com";
const APNS_SANDBOX_URL: &str = "https://api.sandbox.push.apple.com";
const APNS_MAX_PAYLOAD_BYTES: usize = 4096;
const APNS_TOKEN_TTL_SECS: u64 = 50 * 60;
const APNS_PUSH_TYPES: &[&str] = &[
    "alert",
    "background",
    "voip",
    "liveactivity",
    "complication",
    "fileprovider",
    "mdm",
    "location",
    "pushes",
];

struct ApnsConfig {
    team_id: String,
    key_id: String,
    private_key: String,
    bundle_id: String,
    endpoint_url: String,
    default_push_type: String,
    default_priority: String,
}

impl ApnsConfig {
    fn resolve(
        public: &Value,
        credentials: &Value,
        guard: &EndpointGuard,
    ) -> Result<Self, ProviderError> {
        require_objects(public, credentials)?;
        let team_id = config_or_credential(public, credentials, &["team_id"], None)
            .ok_or_else(|| ProviderError::config("APNs team_id is required"))?;
        validate_path_segment(&team_id, "APNs team_id")?;
        let key_id = config_or_credential(public, credentials, &["key_id"], None)
            .ok_or_else(|| ProviderError::config("APNs key_id is required"))?;
        validate_path_segment(&key_id, "APNs key_id")?;
        let private_key = first_str(credentials, &["private_key"])
            .ok_or_else(|| ProviderError::config("APNs private_key is required"))?;
        let bundle_id = config_or_credential(
            public,
            credentials,
            &["bundle_id", "topic", "apns_topic"],
            None,
        )
        .ok_or_else(|| ProviderError::config("APNs bundle_id is required"))?;
        validate_path_segment(&bundle_id, "APNs bundle_id")?;

        let environment =
            config_or_credential(public, credentials, &["environment"], Some("production"))
                .unwrap_or_else(|| "production".to_string());
        let default_host = match environment.trim().to_ascii_lowercase().as_str() {
            "production" => APNS_PRODUCTION_URL,
            "sandbox" => APNS_SANDBOX_URL,
            _ => {
                return Err(ProviderError::config(
                    "APNs environment must be 'production' or 'sandbox'",
                ))
            }
        };
        let raw_endpoint = config_or_credential(public, credentials, &["endpoint_url"], None)
            .unwrap_or_else(|| default_host.to_string());
        let endpoint_url =
            guard.validate_or_trusted(&raw_endpoint, &[APNS_PRODUCTION_URL, APNS_SANDBOX_URL])?;

        let default_push_type = config_or_credential(
            public,
            credentials,
            &["default_push_type", "push_type"],
            Some("alert"),
        )
        .unwrap_or_else(|| "alert".to_string());
        if !APNS_PUSH_TYPES.contains(&default_push_type.as_str()) {
            return Err(ProviderError::config(
                "APNs default_push_type is not a supported push type",
            ));
        }
        let default_priority =
            config_or_credential(public, credentials, &["default_priority"], Some("10"))
                .unwrap_or_else(|| "10".to_string());
        if !matches!(default_priority.as_str(), "10" | "5" | "1") {
            return Err(ProviderError::config(
                "APNs default_priority must be 10, 5, or 1",
            ));
        }
        Ok(ApnsConfig {
            team_id,
            key_id,
            private_key,
            bundle_id,
            endpoint_url,
            default_push_type,
            default_priority,
        })
    }

    fn cache_key(&self, connection_id: Uuid) -> String {
        format!(
            "apns:{connection_id}:{}",
            fingerprint(&[
                &self.team_id,
                &self.key_id,
                &self.private_key,
                &self.endpoint_url,
            ])
        )
    }

    fn redaction_secrets(&self, credentials: &Value) -> Vec<String> {
        secret_list(credentials, &[&self.private_key])
    }
}

fn apns_manifest() -> ProviderManifest {
    let fields = vec![
        field("team_id", "Apple team ID", "text", true, None, &[], None),
        field("key_id", "APNs key ID", "text", true, None, &[], None),
        field(
            "private_key",
            "APNs auth key (.p8 contents)",
            "secret",
            true,
            None,
            &[],
            None,
        ),
        field(
            "bundle_id",
            "Bundle ID (apns-topic)",
            "text",
            true,
            None,
            &[],
            None,
        ),
        field(
            "environment",
            "Environment",
            "select",
            true,
            Some(json!("production")),
            &["production", "sandbox"],
            None,
        ),
        field(
            "default_push_type",
            "Default push type",
            "select",
            false,
            Some(json!("alert")),
            APNS_PUSH_TYPES,
            None,
        ),
        field(
            "default_priority",
            "Default priority",
            "select",
            false,
            Some(json!("10")),
            &["10", "5", "1"],
            None,
        ),
        field(
            "endpoint_url",
            "Endpoint URL override (testing)",
            "text",
            false,
            None,
            &[],
            None,
        ),
    ];
    ProviderManifest {
        provider_key: APNS_PROVIDER_KEY.into(),
        channel: ChannelKind::Push,
        name: "Apple Push Notification service (token auth)".into(),
        provider_label: "Apple".into(),
        description: "Send push notifications through APNs using a token-based .p8 key.".into(),
        source: ProviderSource::Builtin,
        logo: logo("apns", "Apple Push Notification service (APNs)", None),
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
            token_refresh: true,
            non_destructive_test: NonDestructiveTest::ConfigOnly,
            test_send: false,
            attachments: false,
            batch: false,
            device_providers: vec!["apns".into()],
            custom_request_mapping: false,
            max_body_bytes: Some(APNS_MAX_PAYLOAD_BYTES),
        },
        docs_url: Some(
            "https://developer.apple.com/documentation/usernotifications/sending-notification-requests-to-apns"
                .into(),
        ),
        legacy: false,
        deprecated: false,
        status: None,
    }
}

pub struct ApnsAdapter {
    guard: EndpointGuard,
    tokens: AsyncTokenCache,
}

impl Default for ApnsAdapter {
    fn default() -> Self {
        Self::new()
    }
}

impl ApnsAdapter {
    pub fn new() -> Self {
        ApnsAdapter {
            guard: EndpointGuard::new(),
            tokens: AsyncTokenCache::new(),
        }
    }

    pub fn with_policy(policy: SsrfPolicy) -> Self {
        ApnsAdapter {
            guard: EndpointGuard::with_policy(policy),
            tokens: AsyncTokenCache::new(),
        }
    }
}

fn mint_provider_token(config: &ApnsConfig) -> Result<CachedToken, ProviderError> {
    let claims = json!({
        "iss": config.team_id,
        "iat": now_unix(),
    });
    let token = sign_es256_jwt(&config.private_key, &config.key_id, &claims)?;
    Ok(CachedToken {
        token,
        ttl: Duration::from_secs(APNS_TOKEN_TTL_SECS),
    })
}

fn build_apns_payload(
    msg: &ChannelMessage,
    config: &ApnsConfig,
) -> Result<(Value, String, String), ProviderError> {
    let title = push_title(msg);
    let body = push_body(msg);
    let has_alert = title.is_some() || body.is_some();
    let content_available = msg
        .data
        .get("content_available")
        .map(|value| parse_bool(Some(value)))
        .unwrap_or(false);
    let push_type = msg
        .data
        .get("push_type")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| APNS_PUSH_TYPES.contains(value))
        .unwrap_or(&config.default_push_type)
        .to_string();
    let is_background = push_type == "background";
    let priority = if is_background {
        "5".to_string()
    } else {
        config.default_priority.clone()
    };

    let mut aps = Map::new();
    if is_background || !has_alert {
        aps.insert("content-available".into(), json!(1));
    } else {
        let mut alert = Map::new();
        if let Some(title) = &title {
            alert.insert("title".into(), json!(title));
        }
        if let Some(body) = &body {
            alert.insert("body".into(), json!(body));
        }
        if !alert.is_empty() {
            aps.insert("alert".into(), Value::Object(alert));
        }
        let sound = data_string(&msg.data, "sound").unwrap_or_else(|| "default".to_string());
        aps.insert("sound".into(), json!(sound));
        if let Some(badge) = data_badge(&msg.data) {
            aps.insert("badge".into(), badge);
        }
        if content_available {
            aps.insert("content-available".into(), json!(1));
        }
    }
    if has_alert && content_available && !aps.contains_key("content-available") {
        aps.insert("content-available".into(), json!(1));
    }

    let mut payload = Map::new();
    payload.insert("aps".into(), Value::Object(aps));
    if let Some(custom) = msg.data.as_object() {
        for (key, value) in custom {
            if key == "aps" {
                continue;
            }
            payload.insert(key.clone(), value.clone());
        }
    }
    let payload_value = Value::Object(payload);
    let bytes = serde_json::to_vec(&payload_value)
        .map_err(|_| ProviderError::config("failed to encode APNs payload"))?;
    if bytes.len() > APNS_MAX_PAYLOAD_BYTES {
        return Err(payload_too_large(format!(
            "APNs payload is {} bytes, limit is {} bytes",
            bytes.len(),
            APNS_MAX_PAYLOAD_BYTES
        )));
    }
    Ok((payload_value, push_type, priority))
}

fn valid_device_token(token: &str) -> bool {
    !token.is_empty()
        && token.len() <= 4096
        && token
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

fn parse_apns_reason(body: &str) -> Option<String> {
    let parsed: Value = serde_json::from_str(body).ok()?;
    parsed
        .get("reason")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

fn map_apns_error(
    status: u16,
    body: &str,
    reason: Option<&str>,
    retry_after: Option<u64>,
    secrets: &[String],
) -> ProviderError {
    let reason_text = reason.unwrap_or("").trim();
    let detail_raw = if reason_text.is_empty() {
        body.to_string()
    } else {
        format!("{reason_text}: {body}")
    };
    let mut detail = safe_detail(&detail_raw, secrets);
    if detail.is_empty() {
        detail = format!("APNs returned HTTP {status}");
    }
    let reason_owned = reason_text.to_string();
    let reason_lower = reason_owned.to_ascii_lowercase();

    if status == 400 {
        if matches!(
            reason_text,
            "BadDeviceToken" | "DeviceTokenNotForTopic" | "MissingDeviceToken"
        ) || reason_lower.contains("devicetoken")
            || reason_lower == "missingdevicetoken"
        {
            return device_invalid(format!("APNs device token is invalid: {detail}"));
        }
        if reason_text == "PayloadTooLarge" || reason_lower.contains("payloadtoolarge") {
            return payload_too_large(format!("APNs payload too large: {detail}"));
        }
        return ProviderError::permanent(
            "provider_rejected",
            format!("APNs rejected request: {detail}"),
        );
    }
    if status == 403 {
        return match reason_text {
            "ExpiredProviderToken"
            | "InvalidProviderToken"
            | "MissingProviderToken"
            | "UnrelatedKeyIdInToken"
            | "BadEnvironmentKeyIdInToken"
            | "BadCertificate"
            | "BadCertificateEnvironment" => {
                ProviderError::config(format!("APNs provider authentication failed: {detail}"))
            }
            _ => ProviderError::permanent(
                "provider_rejected",
                format!("APNs rejected request: {detail}"),
            ),
        };
    }
    if status == 404 || status == 405 {
        return ProviderError::permanent(
            "provider_rejected",
            format!("APNs rejected request: {detail}"),
        );
    }
    if status == 410 {
        return device_invalid(format!("APNs device token is no longer active: {detail}"));
    }
    if status == 413 || reason_text == "PayloadTooLarge" {
        return payload_too_large(format!("APNs payload too large: {detail}"));
    }
    if status == 429 {
        return ProviderError::rate_limited(format!("APNs rate limited: {detail}"), retry_after);
    }
    if status == 408 || status == 425 || (500..=599).contains(&status) {
        return ProviderError::retryable(
            format!("APNs temporarily unavailable: {detail}"),
            retry_after,
        );
    }
    ProviderError::permanent(
        "provider_rejected",
        format!("APNs rejected request: {detail}"),
    )
}

impl ChannelProviderAdapter for ApnsAdapter {
    fn manifest(&self) -> ProviderManifest {
        apns_manifest()
    }

    fn validate_config(&self, public: &Value, credentials: &Value) -> Result<(), ProviderError> {
        let config = ApnsConfig::resolve(public, credentials, &self.guard)?;
        validate_ec_key(&config.private_key)?;
        Ok(())
    }

    fn test_connection<'a>(
        &'a self,
        ctx: &'a ProviderContext<'a>,
    ) -> BoxAdapterFuture<'a, Result<TestOutcome, ProviderError>> {
        Box::pin(async move {
            let started = Instant::now();
            let config = ApnsConfig::resolve(ctx.public_config, ctx.credentials, &self.guard)?;
            validate_ec_key(&config.private_key)?;
            let _ = mint_provider_token(&config)?;
            Ok(TestOutcome::ok(
                NonDestructiveTest::ConfigOnly,
                "APNs .p8 key and token settings are valid; no safe non-destructive remote probe is available",
                started.elapsed().as_millis() as u64,
            ))
        })
    }

    fn send<'a>(
        &'a self,
        ctx: &'a ProviderContext<'a>,
        msg: &'a ChannelMessage,
    ) -> BoxAdapterFuture<'a, Result<SendOutcome, ProviderError>> {
        Box::pin(async move {
            let config = ApnsConfig::resolve(ctx.public_config, ctx.credentials, &self.guard)?;
            let token = msg.to.trim();
            if !valid_device_token(token) {
                return Err(device_invalid(
                    "APNs device token must be non-empty and contain only URL-safe characters",
                ));
            }
            let (payload, push_type, priority) = build_apns_payload(msg, &config)?;
            let url = join_url(&config.endpoint_url, &format!("/3/device/{token}"));
            let apns_id = Uuid::new_v4().to_string();
            let base_secrets = config.redaction_secrets(ctx.credentials);
            let key = config.cache_key(ctx.connection_id);
            let client = ctx.client;
            let mut attempt = 0usize;
            loop {
                let provider_token = self
                    .tokens
                    .get_or_fetch(&key, || std::future::ready(mint_provider_token(&config)))
                    .await?;
                let mut secrets = base_secrets.clone();
                secrets.push(provider_token.clone());
                let response = ctx
                    .traced_request(
                        client
                            .post(&url)
                            .header(
                                reqwest::header::AUTHORIZATION,
                                format!("bearer {provider_token}"),
                            )
                            .header("apns-topic", &config.bundle_id)
                            .header("apns-push-type", &push_type)
                            .header("apns-priority", &priority)
                            .header("apns-id", &apns_id)
                            .json(&payload),
                    )
                    .send()
                    .await
                    .map_err(|err| send_transport_error("APNs", err, &secrets))?;
                let response = read_response(response, DEFAULT_MAX_RESPONSE_BYTES).await?;
                let text = String::from_utf8_lossy(&response.body).to_string();
                let reason = parse_apns_reason(&text);
                if response.status == 403
                    && attempt == 0
                    && matches!(
                        reason.as_deref(),
                        Some("ExpiredProviderToken") | Some("InvalidProviderToken")
                    )
                {
                    self.tokens.invalidate(&key);
                    attempt += 1;
                    continue;
                }
                if (200..300).contains(&response.status) {
                    let capture = capture_safe(response.status, &response.headers, &text, &secrets);
                    return Ok(SendOutcome {
                        provider_message_id: apns_id.clone(),
                        status_code: Some(response.status),
                        response: Some(capture),
                        metadata: json!({
                            "apns_id": apns_id,
                            "apns_topic": config.bundle_id,
                            "push_type": push_type,
                            "priority": priority,
                        }),
                    });
                }
                return Err(map_apns_error(
                    response.status,
                    &text,
                    reason.as_deref(),
                    retry_after(&response.headers),
                    &secrets,
                ));
            }
        })
    }

    fn refresh_credentials<'a>(
        &'a self,
        ctx: &'a mut ProviderContext<'a>,
    ) -> BoxAdapterFuture<'a, Result<Option<CredentialRotation>, ProviderError>> {
        Box::pin(async move {
            let config = ApnsConfig::resolve(ctx.public_config, ctx.credentials, &self.guard)?;
            let key = config.cache_key(ctx.connection_id);
            self.tokens.invalidate(&key);
            let _ = self
                .tokens
                .get_or_fetch(&key, || std::future::ready(mint_provider_token(&config)))
                .await?;
            Ok(None)
        })
    }

    fn verify_callback<'a>(
        &'a self,
        _ctx: &'a ProviderContext<'a>,
        _req: &'a RawCallback,
    ) -> BoxAdapterFuture<'a, Result<CallbackAuth, ProviderError>> {
        Box::pin(async {
            Err(crate::channels::types::unsupported_capability(
                "inbound callbacks",
            ))
        })
    }

    fn parse_callback(
        &self,
        _ctx: &ProviderContext<'_>,
        _req: &RawCallback,
    ) -> Result<Vec<crate::channels::types::NormalizedEvent>, ProviderError> {
        Err(crate::channels::types::unsupported_capability(
            "inbound callbacks",
        ))
    }
}
