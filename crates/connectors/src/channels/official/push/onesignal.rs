//! OneSignal adapter: `Key` app API key auth, alias/subscription targeting,
//! idempotency-keyed create-message sends, safe app probe and Event Streams
//! callback verification/parsing.

use std::time::Instant;

use open_engage_domain::ChannelKind;
use serde_json::{json, Map, Value};

use super::shared::{
    capture_safe, field, fingerprint, join_url, logo, pre_accept_transport_error, push_body,
    push_title, read_response, require_objects, retry_after, safe_detail, secret_list,
    send_transport_error, validate_header_name, validate_path_segment, EndpointGuard,
};
use crate::channels::credentials::{config_or_credential, first_str};
use crate::channels::http::DEFAULT_MAX_RESPONSE_BYTES;
use crate::channels::types::{
    BoxAdapterFuture, CallbackAuth, ChannelMessage, ChannelProviderAdapter, NonDestructiveTest,
    NormalizedEvent, OAuthStatus, ProviderCapabilities, ProviderContext, ProviderError,
    ProviderManifest, ProviderSource, RawCallback, SendOutcome, TestOutcome,
};
use crate::webhooks::{constant_time_eq_pub, SsrfPolicy};

pub const ONESIGNAL_PROVIDER_KEY: &str = "onesignal";
const ONESIGNAL_BASE_URL: &str = "https://api.onesignal.com";
const ONESIGNAL_DEFAULT_EVENT_HEADER: &str = "Authorization";

struct OneSignalConfig {
    app_id: String,
    api_key: String,
    base_url: String,
    event_stream_secret: Option<String>,
}

impl OneSignalConfig {
    fn resolve(
        public: &Value,
        credentials: &Value,
        guard: &EndpointGuard,
    ) -> Result<Self, ProviderError> {
        require_objects(public, credentials)?;
        let app_id = config_or_credential(public, credentials, &["app_id"], None)
            .ok_or_else(|| ProviderError::config("OneSignal app_id is required"))?;
        validate_path_segment(&app_id, "OneSignal app_id")?;
        let api_key = first_str(credentials, &["api_key"])
            .ok_or_else(|| ProviderError::config("OneSignal api_key is required"))?;
        let raw_base = config_or_credential(
            public,
            credentials,
            &["base_url", "endpoint_url"],
            Some(ONESIGNAL_BASE_URL),
        )
        .unwrap_or_else(|| ONESIGNAL_BASE_URL.to_string());
        let base_url = guard.validate_or_trusted(&raw_base, &[ONESIGNAL_BASE_URL])?;
        let event_stream_secret = first_str(credentials, &["event_stream_secret"])
            .or_else(|| first_str(public, &["event_stream_secret"]));
        let event_stream_header = config_or_credential(
            public,
            credentials,
            &["event_stream_header"],
            Some(ONESIGNAL_DEFAULT_EVENT_HEADER),
        )
        .unwrap_or_else(|| ONESIGNAL_DEFAULT_EVENT_HEADER.to_string());
        validate_header_name(&event_stream_header)?;
        Ok(OneSignalConfig {
            app_id,
            api_key,
            base_url,
            event_stream_secret,
        })
    }

    fn redaction_secrets(&self, credentials: &Value) -> Vec<String> {
        let extra: Vec<&str> = std::iter::once(self.api_key.as_str())
            .chain(self.event_stream_secret.as_deref())
            .collect();
        secret_list(credentials, &extra)
    }
}

fn onesignal_manifest() -> ProviderManifest {
    let fields = vec![
        field("app_id", "OneSignal App ID", "text", true, None, &[], None),
        field(
            "api_key",
            "OneSignal App API key",
            "secret",
            true,
            None,
            &[],
            None,
        ),
        field(
            "base_url",
            "API base URL",
            "text",
            false,
            Some(json!(ONESIGNAL_BASE_URL)),
            &[],
            None,
        ),
        field(
            "event_stream_secret",
            "Event Streams auth header secret",
            "secret",
            false,
            None,
            &[],
            Some("Shared value placed in the configured OneSignal Event Streams header."),
        ),
        field(
            "event_stream_header",
            "Event Streams auth header name",
            "text",
            false,
            Some(json!(ONESIGNAL_DEFAULT_EVENT_HEADER)),
            &[],
            None,
        ),
    ];
    ProviderManifest {
        provider_key: ONESIGNAL_PROVIDER_KEY.into(),
        channel: ChannelKind::Push,
        name: "OneSignal".into(),
        provider_label: "OneSignal".into(),
        description: "Send push notifications through OneSignal by alias or subscription ID."
            .into(),
        source: ProviderSource::Builtin,
        logo: logo("onesignal", "OneSignal", Some("#1E54F5")),
        accent: "#1E54F5".into(),
        short: "OS".into(),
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
            test_send: false,
            attachments: false,
            batch: false,
            device_providers: vec!["onesignal".into()],
            custom_request_mapping: false,
            max_body_bytes: None,
        },
        docs_url: Some("https://documentation.onesignal.com/reference/create-message".into()),
        legacy: false,
        deprecated: false,
        status: None,
    }
}

pub struct OneSignalAdapter {
    guard: EndpointGuard,
}

impl Default for OneSignalAdapter {
    fn default() -> Self {
        Self::new()
    }
}

impl OneSignalAdapter {
    pub fn new() -> Self {
        OneSignalAdapter {
            guard: EndpointGuard::new(),
        }
    }

    pub fn with_policy(policy: SsrfPolicy) -> Self {
        OneSignalAdapter {
            guard: EndpointGuard::with_policy(policy),
        }
    }
}

fn collect_error_strings(value: &Value, out: &mut Vec<String>) {
    match value {
        Value::String(text) => {
            let trimmed = text.trim();
            if !trimmed.is_empty() && !out.iter().any(|item| item == trimmed) {
                out.push(trimmed.to_string());
            }
        }
        Value::Number(number) => out.push(number.to_string()),
        Value::Array(items) => {
            for item in items {
                collect_error_strings(item, out);
            }
        }
        Value::Object(map) => {
            for key in ["errors", "error", "message", "detail", "code"] {
                if let Some(item) = map.get(key) {
                    collect_error_strings(item, out);
                }
            }
        }
        Value::Null | Value::Bool(_) => {}
    }
}

fn onesignal_error_detail(body: &str, secrets: &[String]) -> String {
    let parsed: Value = serde_json::from_str(body).unwrap_or(Value::Null);
    let mut parts = Vec::new();
    collect_error_strings(&parsed, &mut parts);
    let raw = if parts.is_empty() {
        body.to_string()
    } else {
        parts.join("; ")
    };
    let detail = safe_detail(&raw, secrets);
    if detail.is_empty() {
        "provider rejected request".to_string()
    } else {
        detail
    }
}

fn map_probe_error(
    status: u16,
    body: &str,
    retry: Option<u64>,
    secrets: &[String],
) -> ProviderError {
    let detail = onesignal_error_detail(body, secrets);
    if matches!(status, 400 | 401 | 403 | 404 | 422) {
        return ProviderError::config(format!(
            "OneSignal configuration check failed ({status}): {detail}"
        ));
    }
    if status == 429 {
        return ProviderError::rate_limited(
            format!("OneSignal rate limited the configuration check: {detail}"),
            retry,
        );
    }
    if status == 408 || status == 425 || (500..=599).contains(&status) {
        return ProviderError::retryable(
            format!("OneSignal configuration check failed temporarily: {detail}"),
            retry,
        );
    }
    ProviderError::permanent(
        "provider_rejected",
        format!("OneSignal configuration check rejected ({status}): {detail}"),
    )
}

fn map_send_error(
    status: u16,
    body: &str,
    retry: Option<u64>,
    secrets: &[String],
) -> ProviderError {
    let detail = onesignal_error_detail(body, secrets);
    if status == 401 || status == 403 || status == 404 {
        return ProviderError::config(format!(
            "OneSignal authentication/configuration failed ({status}): {detail}"
        ));
    }
    if status == 429 {
        return ProviderError::rate_limited(
            format!("OneSignal rate limited the request: {detail}"),
            retry,
        );
    }
    if status == 408 || status == 425 || (500..=599).contains(&status) {
        return ProviderError::retryable(
            format!("OneSignal temporarily unavailable: {detail}"),
            retry,
        );
    }
    ProviderError::permanent(
        "provider_rejected",
        format!("OneSignal rejected the request ({status}): {detail}"),
    )
}

fn apply_target(body: &mut Map<String, Value>, raw_target: &str) -> Result<(), ProviderError> {
    let target = raw_target.trim();
    if target.is_empty() {
        return Err(ProviderError::config("OneSignal recipient is required"));
    }
    let (kind, value) = match target.split_once(':') {
        Some(("subscription", rest)) => ("subscription", rest),
        Some(("sub", rest)) => ("subscription", rest),
        Some(("onesignal_id", rest)) => ("onesignal_id", rest),
        Some(("external_id", rest)) => ("external_id", rest),
        _ => ("external_id", target),
    };
    let value = value.trim();
    if value.is_empty() {
        return Err(ProviderError::config(
            "OneSignal recipient identifier must not be empty",
        ));
    }
    match kind {
        "subscription" => {
            body.insert("include_subscription_ids".into(), json!([value]));
        }
        "onesignal_id" => {
            body.insert("include_aliases".into(), json!({"onesignal_id": [value]}));
        }
        _ => {
            body.insert("include_aliases".into(), json!({"external_id": [value]}));
        }
    }
    Ok(())
}

fn build_notification(
    config: &OneSignalConfig,
    msg: &ChannelMessage,
) -> Result<Value, ProviderError> {
    let mut body = Map::new();
    body.insert("app_id".into(), json!(config.app_id));
    body.insert("target_channel".into(), json!("push"));
    let idempotency_key = msg.message_id.trim();
    let idempotency_key = if idempotency_key.is_empty() {
        uuid::Uuid::new_v4().to_string()
    } else {
        msg.message_id.clone()
    };
    body.insert("idempotency_key".into(), json!(idempotency_key));
    apply_target(&mut body, &msg.to)?;

    let language = msg
        .locale
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("en")
        .to_string();
    let title = push_title(msg);
    let content = push_body(msg);
    if let Some(title) = title {
        let mut headings = Map::new();
        headings.insert(language.clone(), Value::String(title));
        body.insert("headings".into(), Value::Object(headings));
    }
    if let Some(content) = content {
        let mut contents = Map::new();
        contents.insert(language, Value::String(content));
        body.insert("contents".into(), Value::Object(contents));
    } else if !body.contains_key("headings") {
        let mut contents = Map::new();
        contents.insert(language, Value::String(String::new()));
        body.insert("contents".into(), Value::Object(contents));
    }
    if !msg.data.is_null() {
        body.insert("data".into(), msg.data.clone());
    }
    Ok(Value::Object(body))
}

fn strip_auth_scheme(value: &str) -> Option<&str> {
    for prefix in ["bearer ", "basic "] {
        if value.len() > prefix.len() {
            let head = value.get(..prefix.len())?;
            if head.eq_ignore_ascii_case(prefix) {
                return Some(value[prefix.len()..].trim());
            }
        }
    }
    None
}

fn path_str(root: &Value, path: &[&str]) -> Option<String> {
    let mut current = root;
    for segment in path {
        current = current.get(*segment)?;
    }
    match current {
        Value::String(text) => {
            let trimmed = text.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            }
        }
        Value::Number(number) => Some(number.to_string()),
        _ => None,
    }
}

fn first_path_str(root: &Value, paths: &[&[&str]]) -> Option<String> {
    paths.iter().find_map(|path| path_str(root, path))
}

fn map_event_type(kind: &str) -> (&'static str, bool) {
    let lower = kind.to_ascii_lowercase();
    if lower.contains("unsubscribed") {
        return ("failed", true);
    }
    if lower.contains("opt_out") || lower.contains("opted_out") {
        return ("opt_out", false);
    }
    if lower.contains("opt_in") || lower.contains("opted_in") {
        return ("opt_in", false);
    }
    if lower.ends_with("undelivered") {
        return ("undelivered", false);
    }
    if lower.contains("bounce") {
        return ("bounced", false);
    }
    if lower.ends_with(".failed") || lower.ends_with("_failed") {
        return ("failed", false);
    }
    if lower.ends_with(".clicked") || lower.ends_with("_clicked") {
        return ("clicked", false);
    }
    if lower.ends_with(".opened") || lower.ends_with("_opened") {
        return ("opened", false);
    }
    if lower.ends_with(".delivered") || lower.ends_with(".received") {
        return ("delivered", false);
    }
    if lower.ends_with(".sent") {
        return ("sent", false);
    }
    if lower.contains("impression") {
        return ("delivered", false);
    }
    if lower.contains("queued") {
        return ("queued", false);
    }
    if lower.contains("accepted") {
        return ("accepted", false);
    }
    ("unknown", false)
}

fn parse_one_event(root: &Value) -> Result<NormalizedEvent, ProviderError> {
    let Some(object) = root.as_object() else {
        return Err(ProviderError::permanent(
            "invalid_callback_payload",
            "OneSignal event must be a JSON object",
        ));
    };
    let event = object.get("event");
    let event_object = event.filter(|value| value.is_object());

    let kind = event_object
        .and_then(|value| value.get("kind"))
        .and_then(Value::as_str)
        .or_else(|| event.and_then(Value::as_str))
        .or_else(|| object.get("kind").and_then(Value::as_str))
        .or_else(|| object.get("event_kind").and_then(Value::as_str))
        .or_else(|| object.get("type").and_then(Value::as_str))
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .ok_or_else(|| {
            ProviderError::permanent(
                "invalid_callback_payload",
                "OneSignal event kind is missing",
            )
        })?;

    let event_scope = event_object.unwrap_or(root);
    let app_id = first_path_str(event_scope, &[&["app_id"]])
        .or_else(|| first_path_str(root, &[&["app_id"]]));
    let subscription_id = first_path_str(event_scope, &[&["subscription_id"]])
        .or_else(|| first_path_str(root, &[&["subscription_id"], &["subscription", "id"]]));
    let onesignal_id = first_path_str(event_scope, &[&["onesignal_id"], &["user", "onesignal_id"]])
        .or_else(|| {
            first_path_str(
                root,
                &[
                    &["onesignal_id"],
                    &["user", "onesignal_id"],
                    &["subscription", "onesignal_id"],
                ],
            )
        });
    let external_id = first_path_str(event_scope, &[&["external_id"], &["user", "external_id"]])
        .or_else(|| {
            first_path_str(
                root,
                &[
                    &["external_id"],
                    &["user", "external_id"],
                    &["subscription", "external_id"],
                ],
            )
        });
    let occurred_at = first_path_str(event_scope, &[&["datetime"], &["timestamp"]])
        .or_else(|| first_path_str(root, &[&["datetime"], &["timestamp"]]));
    let message_id = first_path_str(
        event_scope,
        &[&["message_id"], &["data", "message_id"], &["message", "id"]],
    )
    .or_else(|| {
        first_path_str(
            root,
            &[
                &["message_id"],
                &["message", "id"],
                &["message", "message_id"],
                &["data", "message_id"],
            ],
        )
    });
    let failure_reason = first_path_str(
        event_scope,
        &[
            &["data", "failure_reason"],
            &["failure_reason"],
            &["data", "error"],
        ],
    )
    .or_else(|| {
        first_path_str(
            root,
            &[
                &["failure_reason"],
                &["data", "failure_reason"],
                &["errors", "failure_reason"],
            ],
        )
    });
    let fallback_recipient = first_path_str(
        root,
        &[
            &["user", "id"],
            &["subscription", "id"],
            &["user", "external_id"],
        ],
    );
    let recipient = external_id
        .clone()
        .or(subscription_id.clone())
        .or(onesignal_id.clone())
        .or(fallback_recipient);

    let event_id = first_path_str(
        root,
        &[
            &["event", "id"],
            &["event_id"],
            &["id"],
            &["message", "event_id"],
        ],
    )
    .unwrap_or_else(|| {
        let digest = fingerprint(&[
            &kind,
            occurred_at.as_deref().unwrap_or(""),
            message_id.as_deref().unwrap_or(""),
            subscription_id.as_deref().unwrap_or(""),
            onesignal_id.as_deref().unwrap_or(""),
            external_id.as_deref().unwrap_or(""),
            app_id.as_deref().unwrap_or(""),
        ]);
        format!("onesignal-{}", &digest[..32])
    });

    let (event_type, stale_subscription) = map_event_type(&kind);
    let mut metadata = Map::new();
    if let Some(value) = &app_id {
        metadata.insert("app_id".into(), json!(value));
    }
    if let Some(value) = &subscription_id {
        metadata.insert("subscription_id".into(), json!(value));
    }
    if let Some(value) = &onesignal_id {
        metadata.insert("onesignal_id".into(), json!(value));
    }
    if let Some(value) = &external_id {
        metadata.insert("external_id".into(), json!(value));
    }
    if let Some(value) = &failure_reason {
        metadata.insert("failure_reason".into(), json!(value));
    }
    if stale_subscription {
        metadata.insert("stale_subscription".into(), json!(true));
    }
    let error_code = if stale_subscription {
        Some("unsubscribed".to_string())
    } else if event_type == "failed" {
        failure_reason.clone()
    } else {
        None
    };

    Ok(NormalizedEvent {
        provider_event_id: event_id,
        event_type: event_type.to_string(),
        provider_message_id: message_id,
        recipient,
        recipients: Vec::new(),
        body: None,
        occurred_at,
        error_code,
        raw_type: Some(kind),
        metadata: Value::Object(metadata),
    })
}

fn parse_events(parsed: &Value) -> Result<Vec<NormalizedEvent>, ProviderError> {
    match parsed {
        Value::Array(items) => {
            let mut events = Vec::with_capacity(items.len());
            for item in items {
                events.push(parse_one_event(item)?);
            }
            Ok(events)
        }
        Value::Object(map) => {
            if let Some(Value::Array(items)) = map.get("events") {
                let mut events = Vec::with_capacity(items.len());
                for item in items {
                    events.push(parse_one_event(item)?);
                }
                Ok(events)
            } else {
                Ok(vec![parse_one_event(parsed)?])
            }
        }
        _ => Err(ProviderError::permanent(
            "invalid_callback_payload",
            "OneSignal callback body must be a JSON object or array",
        )),
    }
}

impl ChannelProviderAdapter for OneSignalAdapter {
    fn manifest(&self) -> ProviderManifest {
        onesignal_manifest()
    }

    fn validate_config(&self, public: &Value, credentials: &Value) -> Result<(), ProviderError> {
        let _ = OneSignalConfig::resolve(public, credentials, &self.guard)?;
        Ok(())
    }

    fn test_connection<'a>(
        &'a self,
        ctx: &'a ProviderContext<'a>,
    ) -> BoxAdapterFuture<'a, Result<TestOutcome, ProviderError>> {
        Box::pin(async move {
            let started = Instant::now();
            let config = OneSignalConfig::resolve(ctx.public_config, ctx.credentials, &self.guard)?;
            let secrets = config.redaction_secrets(ctx.credentials);
            let url = join_url(&config.base_url, &format!("/apps/{}", config.app_id));
            let response = ctx
                .client
                .get(&url)
                .header(
                    reqwest::header::AUTHORIZATION,
                    format!("Key {}", config.api_key),
                )
                .header(reqwest::header::ACCEPT, "application/json")
                .send()
                .await
                .map_err(|err| {
                    pre_accept_transport_error("OneSignal configuration check", err, &secrets)
                })?;
            let response = read_response(response, DEFAULT_MAX_RESPONSE_BYTES).await?;
            let text = String::from_utf8_lossy(&response.body).to_string();
            if (200..300).contains(&response.status) {
                return Ok(TestOutcome::ok(
                    NonDestructiveTest::ApiProbe,
                    "OneSignal app configuration is valid",
                    started.elapsed().as_millis() as u64,
                ));
            }
            Err(map_probe_error(
                response.status,
                &text,
                retry_after(&response.headers),
                &secrets,
            ))
        })
    }

    fn send<'a>(
        &'a self,
        ctx: &'a ProviderContext<'a>,
        msg: &'a ChannelMessage,
    ) -> BoxAdapterFuture<'a, Result<SendOutcome, ProviderError>> {
        Box::pin(async move {
            let config = OneSignalConfig::resolve(ctx.public_config, ctx.credentials, &self.guard)?;
            let body = build_notification(&config, msg)?;
            let secrets = config.redaction_secrets(ctx.credentials);
            let url = join_url(&config.base_url, "/notifications");
            let response = ctx
                .traced_request(
                    ctx.client
                        .post(&url)
                        .header(
                            reqwest::header::AUTHORIZATION,
                            format!("Key {}", config.api_key),
                        )
                        .header(reqwest::header::ACCEPT, "application/json")
                        .json(&body),
                )
                .send()
                .await
                .map_err(|err| send_transport_error("OneSignal", err, &secrets))?;
            let response = read_response(response, DEFAULT_MAX_RESPONSE_BYTES).await?;
            let text = String::from_utf8_lossy(&response.body).to_string();
            if (200..300).contains(&response.status) {
                let parsed: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
                let Some(provider_id) = parsed
                    .get("id")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                else {
                    return Err(ProviderError::permanent(
                        "no_recipients",
                        format!(
                            "OneSignal accepted no recipients: {}",
                            onesignal_error_detail(&text, &secrets)
                        ),
                    ));
                };
                let capture = capture_safe(response.status, &response.headers, &text, &secrets);
                let mut metadata = Map::new();
                if let Some(recipients) = parsed.get("recipients") {
                    metadata.insert("recipients".into(), recipients.clone());
                }
                if let Some(errors) = parsed.get("errors") {
                    metadata.insert("errors".into(), errors.clone());
                }
                if let Some(external_id) = parsed.get("external_id") {
                    metadata.insert("external_id".into(), external_id.clone());
                }
                return Ok(SendOutcome {
                    provider_message_id: provider_id.to_string(),
                    status_code: Some(response.status),
                    response: Some(capture),
                    metadata: Value::Object(metadata),
                });
            }
            Err(map_send_error(
                response.status,
                &text,
                retry_after(&response.headers),
                &secrets,
            ))
        })
    }

    fn verify_callback<'a>(
        &'a self,
        ctx: &'a ProviderContext<'a>,
        req: &'a RawCallback,
    ) -> BoxAdapterFuture<'a, Result<CallbackAuth, ProviderError>> {
        Box::pin(async move {
            require_objects(ctx.public_config, ctx.credentials)?;
            let header = config_or_credential(
                ctx.public_config,
                ctx.credentials,
                &["event_stream_header"],
                Some(ONESIGNAL_DEFAULT_EVENT_HEADER),
            )
            .unwrap_or_else(|| ONESIGNAL_DEFAULT_EVENT_HEADER.to_string());
            validate_header_name(&header).map_err(|_| {
                ProviderError::permanent(
                    "callback_signature_invalid",
                    "OneSignal event stream header name is invalid",
                )
            })?;
            let secret = first_str(ctx.credentials, &["event_stream_secret"])
                .or_else(|| first_str(ctx.public_config, &["event_stream_secret"]))
                .ok_or_else(|| {
                    ProviderError::permanent(
                        "callback_signature_invalid",
                        "OneSignal event_stream_secret is not configured",
                    )
                })?;
            let supplied = req.header(&header).ok_or_else(|| {
                ProviderError::permanent(
                    "callback_signature_invalid",
                    format!("missing OneSignal event stream header '{header}'"),
                )
            })?;
            let trimmed = supplied.trim();
            let mut matched = constant_time_eq_pub(trimmed.as_bytes(), secret.as_bytes());
            if let Some(stripped) = strip_auth_scheme(trimmed) {
                matched = matched || constant_time_eq_pub(stripped.as_bytes(), secret.as_bytes());
            }
            if !matched {
                return Err(ProviderError::permanent(
                    "callback_signature_invalid",
                    "OneSignal event stream authentication failed",
                ));
            }
            Ok(CallbackAuth::verified("onesignal_event_stream_header"))
        })
    }

    fn parse_callback(
        &self,
        _ctx: &ProviderContext<'_>,
        req: &RawCallback,
    ) -> Result<Vec<NormalizedEvent>, ProviderError> {
        let parsed: Value = serde_json::from_slice(&req.body).map_err(|_| {
            ProviderError::permanent(
                "invalid_callback_payload",
                "OneSignal callback body is not valid JSON",
            )
        })?;
        parse_events(&parsed)
    }
}
