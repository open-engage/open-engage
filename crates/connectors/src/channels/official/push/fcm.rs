//! FCM HTTP v1 adapter: service-account RS256 OAuth assertion exchange,
//! per-connection access-token cache with single-flight refresh, message
//! mapping and FCM error/stale-token classification.

use std::time::{Duration, Instant};

use open_engage_domain::ChannelKind;
use serde_json::{json, Map, Value};

use super::shared::{
    capture_safe, data_badge, data_string, device_invalid, field, fingerprint, join_url, logo,
    now_unix, parse_bool, payload_too_large, pre_accept_transport_error, push_body, push_title,
    read_response, require_objects, retry_after, safe_detail, secret_list, send_transport_error,
    sign_rs256_jwt, validate_path_segment, validate_rsa_key, AsyncTokenCache, CachedToken,
    EndpointGuard,
};
use crate::channels::credentials::{config_or_credential, first_str};
use crate::channels::http::DEFAULT_MAX_RESPONSE_BYTES;
use crate::channels::types::{
    BoxAdapterFuture, CallbackAuth, ChannelMessage, ChannelProviderAdapter, CredentialRotation,
    NonDestructiveTest, OAuthStatus, ProviderCapabilities, ProviderContext, ProviderError,
    ProviderManifest, ProviderSource, RawCallback, SendOutcome, TestOutcome,
};
use crate::webhooks::SsrfPolicy;

pub const FCM_PROVIDER_KEY: &str = "fcm";
const FCM_BASE_URL: &str = "https://fcm.googleapis.com";
const FCM_TOKEN_URI: &str = "https://oauth2.googleapis.com/token";
const FCM_SCOPE: &str = "https://www.googleapis.com/auth/firebase.messaging";
const FCM_MAX_PAYLOAD_BYTES: usize = 4096;

struct FcmConfig {
    project_id: String,
    client_email: String,
    private_key: String,
    private_key_id: Option<String>,
    token_uri: String,
    endpoint_url: String,
    validate_only_default: bool,
}

fn parse_only_flag(public: &Value, credentials: &Value) -> bool {
    let value = public
        .get("validate_only_default")
        .or_else(|| credentials.get("validate_only_default"));
    parse_bool(value)
}

impl FcmConfig {
    fn resolve(
        public: &Value,
        credentials: &Value,
        guard: &EndpointGuard,
    ) -> Result<Self, ProviderError> {
        require_objects(public, credentials)?;
        let project_id = config_or_credential(public, credentials, &["project_id"], None)
            .ok_or_else(|| ProviderError::config("FCM project_id is required"))?;
        validate_path_segment(&project_id, "FCM project_id")?;
        let client_email = config_or_credential(public, credentials, &["client_email"], None)
            .ok_or_else(|| ProviderError::config("FCM client_email is required"))?;
        if client_email.len() > 512 || client_email.chars().any(char::is_control) {
            return Err(ProviderError::config("FCM client_email is invalid"));
        }
        let private_key = first_str(credentials, &["private_key"])
            .ok_or_else(|| ProviderError::config("FCM private_key is required"))?;
        let private_key_id =
            config_or_credential(public, credentials, &["private_key_id", "kid"], None);
        let raw_token_uri =
            config_or_credential(public, credentials, &["token_uri"], Some(FCM_TOKEN_URI))
                .unwrap_or_else(|| FCM_TOKEN_URI.to_string());
        let token_uri = guard.validate_or_trusted(&raw_token_uri, &[FCM_TOKEN_URI])?;
        let raw_endpoint =
            config_or_credential(public, credentials, &["endpoint_url"], Some(FCM_BASE_URL))
                .unwrap_or_else(|| FCM_BASE_URL.to_string());
        let endpoint_url = guard.validate_or_trusted(&raw_endpoint, &[FCM_BASE_URL])?;
        let validate_only_default = parse_only_flag(public, credentials);
        Ok(FcmConfig {
            project_id,
            client_email,
            private_key,
            private_key_id,
            token_uri,
            endpoint_url,
            validate_only_default,
        })
    }

    fn cache_key(&self, connection_id: uuid::Uuid) -> String {
        format!(
            "fcm:{connection_id}:{}",
            fingerprint(&[
                &self.client_email,
                self.private_key_id.as_deref().unwrap_or(""),
                &self.private_key,
                &self.token_uri,
                &self.project_id,
            ])
        )
    }

    fn redaction_secrets(&self, credentials: &Value) -> Vec<String> {
        secret_list(credentials, &[&self.private_key, &self.client_email])
    }
}

fn fcm_manifest() -> ProviderManifest {
    let fields = vec![
        field(
            "project_id",
            "Firebase project ID",
            "text",
            true,
            None,
            &[],
            None,
        ),
        field(
            "client_email",
            "Service-account client email",
            "text",
            true,
            None,
            &[],
            None,
        ),
        field(
            "private_key",
            "Service-account private key (PKCS#8 PEM)",
            "secret",
            true,
            None,
            &[],
            None,
        ),
        field(
            "private_key_id",
            "Private key ID (JWT kid)",
            "text",
            false,
            None,
            &[],
            None,
        ),
        field(
            "token_uri",
            "OAuth token URI",
            "text",
            false,
            Some(json!(FCM_TOKEN_URI)),
            &[],
            None,
        ),
        field(
            "validate_only_default",
            "Validate only by default (dry run)",
            "boolean",
            false,
            Some(json!(false)),
            &[],
            Some("Validate the request without delivering to a device."),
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
        provider_key: FCM_PROVIDER_KEY.into(),
        channel: ChannelKind::Push,
        name: "Firebase Cloud Messaging (HTTP v1)".into(),
        provider_label: "Google".into(),
        description: "Send push notifications through FCM HTTP v1 using a service account.".into(),
        source: ProviderSource::Builtin,
        logo: logo("fcm", "Firebase Cloud Messaging (FCM)", Some("#DD2C00")),
        accent: "#DD2C00".into(),
        short: "FCM".into(),
        auth_types: vec!["service_account".into()],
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
            non_destructive_test: NonDestructiveTest::ApiProbe,
            test_send: false,
            attachments: false,
            batch: false,
            device_providers: vec!["fcm".into()],
            custom_request_mapping: false,
            max_body_bytes: Some(FCM_MAX_PAYLOAD_BYTES),
        },
        docs_url: Some("https://firebase.google.com/docs/cloud-messaging/send/v1-api".into()),
        legacy: false,
        deprecated: false,
        status: None,
    }
}

pub struct FcmAdapter {
    guard: EndpointGuard,
    tokens: AsyncTokenCache,
}

impl Default for FcmAdapter {
    fn default() -> Self {
        Self::new()
    }
}

impl FcmAdapter {
    pub fn new() -> Self {
        FcmAdapter {
            guard: EndpointGuard::new(),
            tokens: AsyncTokenCache::new(),
        }
    }

    pub fn with_policy(policy: SsrfPolicy) -> Self {
        FcmAdapter {
            guard: EndpointGuard::with_policy(policy),
            tokens: AsyncTokenCache::new(),
        }
    }
}

async fn exchange_access_token(
    client: &reqwest::Client,
    config: &FcmConfig,
    secrets: &[String],
) -> Result<CachedToken, ProviderError> {
    let now = now_unix();
    let claims = json!({
        "iss": config.client_email,
        "scope": FCM_SCOPE,
        "aud": config.token_uri,
        "iat": now,
        "exp": now + 3600,
    });
    let assertion = sign_rs256_jwt(
        &config.private_key,
        config.private_key_id.as_deref(),
        &claims,
    )?;
    let body =
        format!("grant_type=urn:ietf:params:oauth:grant-type:jwt-bearer&assertion={assertion}");
    let response = client
        .post(&config.token_uri)
        .header(
            reqwest::header::CONTENT_TYPE,
            "application/x-www-form-urlencoded",
        )
        .header(reqwest::header::ACCEPT, "application/json")
        .body(body)
        .send()
        .await
        .map_err(|err| pre_accept_transport_error("FCM token exchange", err, secrets))?;
    let response = read_response(response, DEFAULT_MAX_RESPONSE_BYTES).await?;
    let text = String::from_utf8_lossy(&response.body).to_string();
    if !(200..300).contains(&response.status) {
        let detail = oauth_error_detail(&text, secrets);
        return Err(match response.status {
            429 => ProviderError::rate_limited(
                format!("FCM token exchange rate limited: {detail}"),
                retry_after(&response.headers),
            ),
            408 | 425 | 500..=599 => ProviderError::retryable(
                format!("FCM token exchange temporarily unavailable: {detail}"),
                retry_after(&response.headers),
            ),
            _ => ProviderError::config(format!(
                "FCM token exchange failed ({}): {detail}",
                response.status
            )),
        });
    }
    let parsed: Value = serde_json::from_str(&text)
        .map_err(|_| ProviderError::config("FCM token exchange returned invalid JSON"))?;
    let access_token = parsed
        .get("access_token")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| ProviderError::config("FCM token exchange response missing access_token"))?
        .to_string();
    let expires_in = parsed
        .get("expires_in")
        .and_then(Value::as_u64)
        .or_else(|| {
            parsed
                .get("expires_in")
                .and_then(Value::as_str)
                .and_then(|value| value.trim().parse::<u64>().ok())
        })
        .unwrap_or(3600);
    let ttl = Duration::from_secs(expires_in.saturating_sub(60));
    Ok(CachedToken {
        token: access_token,
        ttl,
    })
}

fn oauth_error_detail(body: &str, secrets: &[String]) -> String {
    let parsed: Value = serde_json::from_str(body).unwrap_or(Value::Null);
    let mut parts: Vec<String> = Vec::new();
    for key in ["error", "error_description", "message"] {
        if let Some(value) = parsed.get(key).and_then(Value::as_str) {
            let trimmed = value.trim();
            if !trimmed.is_empty() && !parts.iter().any(|part| part == trimmed) {
                parts.push(trimmed.to_string());
            }
        }
    }
    let raw = if parts.is_empty() {
        body.to_string()
    } else {
        parts.join(": ")
    };
    let detail = safe_detail(&raw, secrets);
    if detail.is_empty() {
        "provider rejected token request".to_string()
    } else {
        detail
    }
}

struct FcmErrorInfo {
    code: Option<String>,
    message: Option<String>,
    status: Option<String>,
}

fn parse_fcm_error(body: &str) -> FcmErrorInfo {
    let parsed: Value = serde_json::from_str(body).unwrap_or(Value::Null);
    let error = parsed.get("error");
    let message = error
        .and_then(|value| value.get("message"))
        .and_then(Value::as_str)
        .or_else(|| parsed.get("message").and_then(Value::as_str))
        .map(str::to_string);
    let status = error
        .and_then(|value| value.get("status"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let mut code = None;
    if let Some(details) = error
        .and_then(|value| value.get("details"))
        .and_then(Value::as_array)
    {
        for detail in details {
            if let Some(value) = detail
                .get("errorCode")
                .or_else(|| detail.get("reason"))
                .and_then(Value::as_str)
            {
                code = Some(value.to_string());
                break;
            }
        }
    }
    if code.is_none() {
        code = error
            .and_then(|value| value.get("errorCode"))
            .and_then(Value::as_str)
            .or_else(|| parsed.get("errorCode").and_then(Value::as_str))
            .or_else(|| parsed.get("error").and_then(Value::as_str))
            .map(str::to_string);
    }
    FcmErrorInfo {
        code,
        message,
        status,
    }
}

fn fcm_detail(info: &FcmErrorInfo, body: &str, secrets: &[String]) -> String {
    let mut parts: Vec<String> = Vec::new();
    if let Some(message) = &info.message {
        let trimmed = message.trim();
        if !trimmed.is_empty() {
            parts.push(trimmed.to_string());
        }
    }
    for value in [&info.code, &info.status].into_iter().flatten() {
        let trimmed = value.trim();
        if !trimmed.is_empty() && !parts.iter().any(|part| part == trimmed) {
            parts.push(trimmed.to_string());
        }
    }
    let raw = if parts.is_empty() {
        body.to_string()
    } else if parts.len() == 1 {
        parts[0].clone()
    } else {
        format!("{} ({})", parts[0], parts[1..].join(", "))
    };
    let detail = safe_detail(&raw, secrets);
    if detail.is_empty() {
        "provider rejected request".to_string()
    } else {
        detail
    }
}

fn map_fcm_error(
    status: u16,
    body: &str,
    retry_after: Option<u64>,
    secrets: &[String],
) -> ProviderError {
    let info = parse_fcm_error(body);
    let detail = fcm_detail(&info, body, secrets);
    let code = info.code.as_deref().unwrap_or("").to_ascii_uppercase();
    let message_lower = info.message.as_deref().unwrap_or("").to_ascii_lowercase();

    if status == 404 || code == "UNREGISTERED" {
        return device_invalid(format!("FCM device token is not registered: {detail}"));
    }
    if matches!(
        code.as_str(),
        "SENDER_ID_MISMATCH" | "THIRD_PARTY_PERMISSION_DENIED" | "THIRD_PARTY_AUTH_ERROR"
    ) {
        return ProviderError::config(format!("FCM authentication/configuration failed: {detail}"));
    }
    if status == 400 {
        let token_related = message_lower.contains("registration token")
            || message_lower.contains("device token")
            || (message_lower.contains("token")
                && (message_lower.contains("invalid")
                    || message_lower.contains("not a valid")
                    || message_lower.contains("malformed")));
        if token_related {
            return device_invalid(format!("FCM rejected device token: {detail}"));
        }
        if message_lower.contains("too large") || message_lower.contains("payload size") {
            return payload_too_large(format!("FCM payload too large: {detail}"));
        }
        return ProviderError::permanent(
            "provider_rejected",
            format!("FCM rejected request: {detail}"),
        );
    }
    if status == 401 || status == 403 {
        return ProviderError::config(format!("FCM authentication/configuration failed: {detail}"));
    }
    if status == 429 || code == "QUOTA_EXCEEDED" {
        return ProviderError::rate_limited(format!("FCM quota exceeded: {detail}"), retry_after);
    }
    if status == 408
        || status == 425
        || (500..=599).contains(&status)
        || matches!(code.as_str(), "UNAVAILABLE" | "INTERNAL")
    {
        return ProviderError::retryable(
            format!("FCM temporarily unavailable: {detail}"),
            retry_after,
        );
    }
    ProviderError::permanent(
        "provider_rejected",
        format!("FCM rejected request: {detail}"),
    )
}

fn string_data_map(data: &Value) -> Map<String, Value> {
    let mut out = Map::new();
    let Some(object) = data.as_object() else {
        return out;
    };
    for (key, value) in object {
        match value {
            Value::Null => {}
            Value::String(text) => {
                out.insert(key.clone(), Value::String(text.clone()));
            }
            Value::Number(_) | Value::Bool(_) => {
                out.insert(key.clone(), Value::String(value.to_string()));
            }
            other => {
                let encoded = serde_json::to_string(other).unwrap_or_default();
                out.insert(key.clone(), Value::String(encoded));
            }
        }
    }
    out
}

fn build_fcm_message(msg: &ChannelMessage, validate_only: bool) -> Result<Value, ProviderError> {
    let token = msg.to.trim();
    if token.is_empty() {
        return Err(ProviderError::config("FCM device token is required"));
    }
    let title = push_title(msg);
    let body = push_body(msg);
    let content_available = msg
        .data
        .get("content_available")
        .map(|value| parse_bool(Some(value)))
        .unwrap_or(false);
    let has_alert = title.is_some() || body.is_some();

    let mut message = Map::new();
    message.insert("token".into(), json!(token));

    if has_alert {
        let mut notification = Map::new();
        if let Some(title) = &title {
            notification.insert("title".into(), json!(title));
        }
        if let Some(body) = &body {
            notification.insert("body".into(), json!(body));
        }
        message.insert("notification".into(), Value::Object(notification));
    }

    let data = string_data_map(&msg.data);
    if !data.is_empty() {
        message.insert("data".into(), Value::Object(data));
    }

    message.insert("android".into(), json!({"priority": "high"}));

    let mut aps = Map::new();
    if has_alert {
        let mut alert = Map::new();
        if let Some(title) = &title {
            alert.insert("title".into(), json!(title));
        }
        if let Some(body) = &body {
            alert.insert("body".into(), json!(body));
        }
        aps.insert("alert".into(), Value::Object(alert));
        let sound = data_string(&msg.data, "sound").unwrap_or_else(|| "default".to_string());
        aps.insert("sound".into(), json!(sound));
        if let Some(badge) = data_badge(&msg.data) {
            aps.insert("badge".into(), badge);
        }
    }
    if content_available || !has_alert {
        aps.insert("content-available".into(), json!(1));
    }
    message.insert(
        "apns".into(),
        json!({"payload": {"aps": Value::Object(aps)}}),
    );

    if has_alert {
        let mut web_notification = Map::new();
        if let Some(title) = &title {
            web_notification.insert("title".into(), json!(title));
        }
        if let Some(body) = &body {
            web_notification.insert("body".into(), json!(body));
        }
        message.insert(
            "webpush".into(),
            json!({"notification": Value::Object(web_notification)}),
        );
    }

    let message_value = Value::Object(message);
    let bytes = serde_json::to_vec(&message_value)
        .map_err(|_| ProviderError::config("failed to encode FCM message payload"))?;
    if bytes.len() > FCM_MAX_PAYLOAD_BYTES {
        return Err(payload_too_large(format!(
            "FCM payload is {} bytes, limit is {} bytes",
            bytes.len(),
            FCM_MAX_PAYLOAD_BYTES
        )));
    }
    Ok(json!({
        "message": message_value,
        "validate_only": validate_only,
    }))
}

impl ChannelProviderAdapter for FcmAdapter {
    fn manifest(&self) -> ProviderManifest {
        fcm_manifest()
    }

    fn validate_config(&self, public: &Value, credentials: &Value) -> Result<(), ProviderError> {
        let config = FcmConfig::resolve(public, credentials, &self.guard)?;
        validate_rsa_key(&config.private_key)?;
        Ok(())
    }

    fn test_connection<'a>(
        &'a self,
        ctx: &'a ProviderContext<'a>,
    ) -> BoxAdapterFuture<'a, Result<TestOutcome, ProviderError>> {
        Box::pin(async move {
            let started = Instant::now();
            let config = FcmConfig::resolve(ctx.public_config, ctx.credentials, &self.guard)?;
            validate_rsa_key(&config.private_key)?;
            let secrets = config.redaction_secrets(ctx.credentials);
            let key = config.cache_key(ctx.connection_id);
            let client = ctx.client;
            self.tokens
                .get_or_fetch(&key, || exchange_access_token(client, &config, &secrets))
                .await?;
            Ok(TestOutcome::ok(
                NonDestructiveTest::ApiProbe,
                "FCM service-account token exchange succeeded",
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
            let config = FcmConfig::resolve(ctx.public_config, ctx.credentials, &self.guard)?;
            let body = build_fcm_message(msg, config.validate_only_default)?;
            let url = join_url(
                &config.endpoint_url,
                &format!("/v1/projects/{}/messages:send", config.project_id),
            );
            let base_secrets = config.redaction_secrets(ctx.credentials);
            let key = config.cache_key(ctx.connection_id);
            let client = ctx.client;
            let mut attempt = 0usize;
            loop {
                let access_token = self
                    .tokens
                    .get_or_fetch(&key, || {
                        exchange_access_token(client, &config, &base_secrets)
                    })
                    .await?;
                let mut secrets = base_secrets.clone();
                secrets.push(access_token.clone());
                let response = ctx
                    .traced_request(
                        client
                            .post(&url)
                            .header(
                                reqwest::header::AUTHORIZATION,
                                format!("Bearer {access_token}"),
                            )
                            .json(&body),
                    )
                    .send()
                    .await
                    .map_err(|err| send_transport_error("FCM", err, &secrets))?;
                let response = read_response(response, DEFAULT_MAX_RESPONSE_BYTES).await?;
                let text = String::from_utf8_lossy(&response.body).to_string();
                if response.status == 401 && attempt == 0 {
                    self.tokens.invalidate(&key);
                    attempt += 1;
                    continue;
                }
                if (200..300).contains(&response.status) {
                    let parsed: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
                    let provider_id = parsed
                        .get("name")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|value| !value.is_empty())
                        .unwrap_or("accepted")
                        .to_string();
                    let capture = capture_safe(response.status, &response.headers, &text, &secrets);
                    return Ok(SendOutcome {
                        provider_message_id: provider_id,
                        status_code: Some(response.status),
                        response: Some(capture),
                        metadata: json!({"validate_only": config.validate_only_default}),
                    });
                }
                return Err(map_fcm_error(
                    response.status,
                    &text,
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
            let config = FcmConfig::resolve(ctx.public_config, ctx.credentials, &self.guard)?;
            let secrets = config.redaction_secrets(ctx.credentials);
            let key = config.cache_key(ctx.connection_id);
            self.tokens.invalidate(&key);
            let client = ctx.client;
            let _ = self
                .tokens
                .get_or_fetch(&key, || exchange_access_token(client, &config, &secrets))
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
