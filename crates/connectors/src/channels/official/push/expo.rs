//! Expo Push adapter: optional bearer access token, `/--/api/v2/push/send`
//! ticket sending, ticket/request error classification and config-only probe.

use std::time::Instant;

use open_engage_domain::ChannelKind;
use serde_json::{json, Map, Value};

use super::shared::{
    capture_safe, data_badge, data_string, device_invalid, field, join_url, logo,
    payload_too_large, push_body, push_title, read_response, require_objects, retry_after,
    safe_detail, secret_list, send_transport_error, EndpointGuard,
};
use crate::channels::credentials::{config_or_credential, first_str};
use crate::channels::http::DEFAULT_MAX_RESPONSE_BYTES;
use crate::channels::types::{
    BoxAdapterFuture, CallbackAuth, ChannelMessage, ChannelProviderAdapter, NonDestructiveTest,
    NormalizedEvent, OAuthStatus, ProviderCapabilities, ProviderContext, ProviderError,
    ProviderManifest, ProviderSource, RawCallback, SendOutcome, TestOutcome,
};
use crate::webhooks::SsrfPolicy;

pub const EXPO_PROVIDER_KEY: &str = "expo";
const EXPO_BASE_URL: &str = "https://exp.host";
const EXPO_SEND_PATH: &str = "/--/api/v2/push/send";
const EXPO_MAX_PAYLOAD_BYTES: usize = 4096;

struct ExpoConfig {
    access_token: Option<String>,
    project_id: Option<String>,
    base_url: String,
}

fn validate_project_ids(value: &Value) -> Result<(), ProviderError> {
    match value {
        Value::Null => Ok(()),
        Value::String(text) => {
            let trimmed = text.trim();
            if trimmed.is_empty() {
                return Ok(());
            }
            if trimmed.split(',').any(|part| part.trim().is_empty()) {
                return Err(ProviderError::config(
                    "Expo project_ids must not contain empty entries",
                ));
            }
            Ok(())
        }
        Value::Array(items) => {
            for item in items {
                let valid = item
                    .as_str()
                    .map(str::trim)
                    .is_some_and(|text| !text.is_empty());
                if !valid {
                    return Err(ProviderError::config(
                        "Expo project_ids entries must be non-empty strings",
                    ));
                }
            }
            Ok(())
        }
        _ => Err(ProviderError::config(
            "Expo project_ids must be an array of strings or a comma-separated string",
        )),
    }
}

impl ExpoConfig {
    fn resolve(
        public: &Value,
        credentials: &Value,
        guard: &EndpointGuard,
    ) -> Result<Self, ProviderError> {
        require_objects(public, credentials)?;
        let access_token = first_str(credentials, &["access_token"]);
        let project_id = config_or_credential(public, credentials, &["project_id"], None);
        if let Some(value) = public
            .get("project_ids")
            .or_else(|| credentials.get("project_ids"))
        {
            validate_project_ids(value)?;
        }
        let raw_base = config_or_credential(
            public,
            credentials,
            &["base_url", "endpoint_url"],
            Some(EXPO_BASE_URL),
        )
        .unwrap_or_else(|| EXPO_BASE_URL.to_string());
        let base_url = guard.validate_or_trusted(&raw_base, &[EXPO_BASE_URL])?;
        Ok(ExpoConfig {
            access_token,
            project_id,
            base_url,
        })
    }

    fn redaction_secrets(&self, credentials: &Value) -> Vec<String> {
        let extra: Vec<&str> = self.access_token.as_deref().into_iter().collect();
        secret_list(credentials, &extra)
    }
}

fn expo_manifest() -> ProviderManifest {
    let fields = vec![
        field(
            "access_token",
            "Expo access token (Push Security)",
            "secret",
            false,
            None,
            &[],
            Some("Required only when Push Security is enabled for the Expo project."),
        ),
        field(
            "project_id",
            "EAS project ID",
            "text",
            false,
            None,
            &[],
            None,
        ),
        field(
            "project_ids",
            "EAS project IDs for receipts",
            "text",
            false,
            None,
            &[],
            Some("Comma-separated list or JSON array of owned project IDs."),
        ),
        field(
            "base_url",
            "API base URL",
            "text",
            false,
            Some(json!(EXPO_BASE_URL)),
            &[],
            None,
        ),
    ];
    ProviderManifest {
        provider_key: EXPO_PROVIDER_KEY.into(),
        channel: ChannelKind::Push,
        name: "Expo Push".into(),
        provider_label: "Expo".into(),
        description: "Send push notifications to Expo push tokens.".into(),
        source: ProviderSource::Builtin,
        logo: logo("expo", "Expo", Some("#4630EB")),
        accent: "#4630EB".into(),
        short: "Ex".into(),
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
            test_send: false,
            attachments: false,
            batch: false,
            device_providers: vec!["expo".into()],
            custom_request_mapping: false,
            max_body_bytes: Some(EXPO_MAX_PAYLOAD_BYTES),
        },
        docs_url: Some("https://docs.expo.dev/push-notifications/sending-notifications/".into()),
        legacy: false,
        deprecated: false,
        status: None,
    }
}

pub struct ExpoAdapter {
    guard: EndpointGuard,
}

impl Default for ExpoAdapter {
    fn default() -> Self {
        Self::new()
    }
}

impl ExpoAdapter {
    pub fn new() -> Self {
        ExpoAdapter {
            guard: EndpointGuard::new(),
        }
    }

    pub fn with_policy(policy: SsrfPolicy) -> Self {
        ExpoAdapter {
            guard: EndpointGuard::with_policy(policy),
        }
    }
}

fn build_expo_message(msg: &ChannelMessage) -> Result<Value, ProviderError> {
    let target = msg.to.trim();
    if target.is_empty() {
        return Err(ProviderError::config("Expo push token is required"));
    }
    let mut message = Map::new();
    message.insert("to".into(), json!(target));
    if let Some(title) = push_title(msg) {
        message.insert("title".into(), json!(title));
    }
    if let Some(body) = push_body(msg) {
        message.insert("body".into(), json!(body));
    }
    if !msg.data.is_null() {
        message.insert("data".into(), msg.data.clone());
    }
    let sound = data_string(&msg.data, "sound").unwrap_or_else(|| "default".to_string());
    message.insert("sound".into(), json!(sound));
    if let Some(badge) = data_badge(&msg.data) {
        message.insert("badge".into(), badge);
    }
    let value = Value::Object(message);
    let bytes = serde_json::to_vec(&value)
        .map_err(|_| ProviderError::config("failed to encode Expo message payload"))?;
    if bytes.len() > EXPO_MAX_PAYLOAD_BYTES {
        return Err(payload_too_large(format!(
            "Expo payload is {} bytes, limit is {} bytes",
            bytes.len(),
            EXPO_MAX_PAYLOAD_BYTES
        )));
    }
    Ok(value)
}

fn select_ticket(parsed: &Value) -> Option<&Value> {
    match parsed.get("data") {
        Some(Value::Object(_)) => parsed.get("data"),
        Some(Value::Array(items)) => items.first(),
        _ if parsed.get("status").is_some() => Some(parsed),
        _ => None,
    }
}

fn extract_expo_error(parsed: &Value, raw: &str, secrets: &[String]) -> (Option<String>, String) {
    let mut code: Option<String> = None;
    let mut messages: Vec<String> = Vec::new();
    if let Some(errors) = parsed.get("errors").and_then(Value::as_array) {
        for item in errors {
            if code.is_none() {
                code = item
                    .get("code")
                    .and_then(Value::as_str)
                    .or_else(|| {
                        item.get("details")
                            .and_then(|details| details.get("error"))
                            .and_then(Value::as_str)
                    })
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .map(str::to_string);
            }
            if let Some(message) = item
                .get("message")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
            {
                if !messages.iter().any(|existing| existing == message) {
                    messages.push(message.to_string());
                }
            }
        }
    }
    if code.is_none() {
        code = parsed
            .get("code")
            .and_then(Value::as_str)
            .or_else(|| parsed.get("error").and_then(Value::as_str))
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string);
    }
    let raw_detail = if messages.is_empty() {
        raw.to_string()
    } else {
        messages.join("; ")
    };
    let detail = safe_detail(&raw_detail, secrets);
    let detail = if detail.is_empty() {
        "provider rejected request".to_string()
    } else {
        detail
    };
    (code, detail)
}

fn map_expo_error_code(code: Option<&str>, detail: &str, retry: Option<u64>) -> ProviderError {
    match code.unwrap_or("") {
        "DeviceNotRegistered" => {
            device_invalid(format!("Expo device token is not registered: {detail}"))
        }
        "MessageTooBig" => payload_too_large(format!("Expo payload too large: {detail}")),
        "InvalidCredentials" | "MismatchSenderId" | "UNAUTHORIZED" => ProviderError::config(
            format!("Expo authentication/configuration failed: {detail}"),
        ),
        "MessageRateExceeded" | "TOO_MANY_REQUESTS" => {
            ProviderError::rate_limited(format!("Expo rate limited the request: {detail}"), retry)
        }
        "TOO_MANY_NOTIFICATIONS"
        | "PUSH_TOO_MANY_EXPERIENCE_IDS"
        | "PUSH_TOO_MANY_NOTIFICATIONS"
        | "PUSH_TOO_MANY_RECEIPTS"
        | "PlatformNotSupported" => ProviderError::permanent(
            "provider_rejected",
            format!("Expo rejected the request: {detail}"),
        ),
        _ => ProviderError::permanent(
            "provider_rejected",
            format!("Expo rejected the request: {detail}"),
        ),
    }
}

fn map_expo_http_error(
    status: u16,
    body: &str,
    retry: Option<u64>,
    secrets: &[String],
) -> ProviderError {
    let parsed: Value = serde_json::from_str(body).unwrap_or(Value::Null);
    let (code, detail) = extract_expo_error(&parsed, body, secrets);
    let code_upper = code
        .as_deref()
        .map(str::trim)
        .unwrap_or("")
        .to_ascii_uppercase();
    if status == 429 || code_upper == "TOO_MANY_REQUESTS" {
        return ProviderError::rate_limited(
            format!("Expo rate limited the request: {detail}"),
            retry,
        );
    }
    if status == 401 || status == 403 || code_upper == "UNAUTHORIZED" {
        return ProviderError::config(format!(
            "Expo authentication/configuration failed ({status}): {detail}"
        ));
    }
    if status == 408 || status == 425 || (500..=599).contains(&status) {
        return ProviderError::retryable(format!("Expo temporarily unavailable: {detail}"), retry);
    }
    map_expo_error_code(code.as_deref(), &format!("({status}) {detail}"), retry)
}

impl ChannelProviderAdapter for ExpoAdapter {
    fn manifest(&self) -> ProviderManifest {
        expo_manifest()
    }

    fn validate_config(&self, public: &Value, credentials: &Value) -> Result<(), ProviderError> {
        let _ = ExpoConfig::resolve(public, credentials, &self.guard)?;
        Ok(())
    }

    fn test_connection<'a>(
        &'a self,
        ctx: &'a ProviderContext<'a>,
    ) -> BoxAdapterFuture<'a, Result<TestOutcome, ProviderError>> {
        Box::pin(async move {
            let started = Instant::now();
            let _ = ExpoConfig::resolve(ctx.public_config, ctx.credentials, &self.guard)?;
            Ok(TestOutcome::ok(
                NonDestructiveTest::ConfigOnly,
                "Expo push configuration is valid; no safe non-destructive remote probe is available",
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
            let config = ExpoConfig::resolve(ctx.public_config, ctx.credentials, &self.guard)?;
            let payload = build_expo_message(msg)?;
            let secrets = config.redaction_secrets(ctx.credentials);
            let url = join_url(&config.base_url, EXPO_SEND_PATH);
            let mut builder = ctx
                .client
                .post(&url)
                .header(reqwest::header::ACCEPT, "application/json")
                .json(&payload);
            if let Some(token) = &config.access_token {
                builder = builder.header(reqwest::header::AUTHORIZATION, format!("Bearer {token}"));
            }
            let response = ctx
                .traced_request(builder)
                .send()
                .await
                .map_err(|err| send_transport_error("Expo", err, &secrets))?;
            let response = read_response(response, DEFAULT_MAX_RESPONSE_BYTES).await?;
            let text = String::from_utf8_lossy(&response.body).to_string();
            if !(200..300).contains(&response.status) {
                return Err(map_expo_http_error(
                    response.status,
                    &text,
                    retry_after(&response.headers),
                    &secrets,
                ));
            }
            let parsed: Value = serde_json::from_str(&text)
                .map_err(|_| ProviderError::config("Expo returned invalid JSON"))?;
            let Some(ticket) = select_ticket(&parsed) else {
                let (code, detail) = extract_expo_error(&parsed, &text, &secrets);
                if code.is_some() || parsed.get("errors").is_some() {
                    return Err(map_expo_error_code(
                        code.as_deref(),
                        &detail,
                        retry_after(&response.headers),
                    ));
                }
                return Err(ProviderError::permanent(
                    "provider_rejected",
                    "Expo response did not include a push ticket",
                ));
            };
            let status = ticket
                .get("status")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or("");
            if status.eq_ignore_ascii_case("ok") {
                let Some(ticket_id) = ticket
                    .get("id")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                else {
                    return Err(ProviderError::permanent(
                        "provider_rejected",
                        "Expo push ticket is missing an id",
                    ));
                };
                let capture = capture_safe(response.status, &response.headers, &text, &secrets);
                return Ok(SendOutcome {
                    provider_message_id: ticket_id.to_string(),
                    status_code: Some(response.status),
                    response: Some(capture),
                    metadata: json!({
                        "ticket_status": "ok",
                        "receipts_deferred": true,
                        "project_id": config.project_id,
                    }),
                });
            }
            let code = ticket
                .get("details")
                .and_then(|details| details.get("error"))
                .and_then(Value::as_str)
                .or_else(|| ticket.get("code").and_then(Value::as_str));
            let message = ticket
                .get("message")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .unwrap_or("Expo ticket error");
            let detail = safe_detail(
                &match code {
                    Some(code) if !code.trim().is_empty() => format!("{message} ({code})"),
                    _ => message.to_string(),
                },
                &secrets,
            );
            Err(map_expo_error_code(
                code,
                &detail,
                retry_after(&response.headers),
            ))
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
    ) -> Result<Vec<NormalizedEvent>, ProviderError> {
        Err(crate::channels::types::unsupported_capability(
            "inbound callbacks",
        ))
    }
}
