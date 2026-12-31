//! Declarative custom HTTP providers: strict templates, response mapping,
//! SSRF-safe sending, optional HMAC callbacks and non-destructive probes.

use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine;
use open_engage_domain::ChannelKind;
use serde_json::{json, Map, Value};

use crate::webhooks::{
    constant_time_eq_pub, hmac_sha256_hex, DnsResolver, SsrfPolicy, SystemResolver,
};

use super::credentials::{first_str, redact_text};
use super::http::{
    pinned_client, read_bounded_body, retry_after_from_headers, truncate_error_text,
    validate_provider_url, DEFAULT_MAX_RESPONSE_BYTES, DEFAULT_TIMEOUT,
};
use super::manifest::{
    field_specs_from_value, validate_fields_against_values, validate_manifest,
    validate_provider_key, CUSTOM_PROVIDER_AUTH_TYPES,
};
use super::types::{
    capabilities_from_value, classify_http_status, unsupported_capability, BoxAdapterFuture,
    CallbackAuth, ChannelMessage, ChannelProviderAdapter, CredentialRotation, FieldSpec,
    NonDestructiveTest, OAuthStatus, ProviderCapabilities, ProviderContext, ProviderError,
    ProviderLogo, ProviderManifest, ProviderSource, RawCallback, SendOutcome, TestOutcome,
};

pub const CUSTOM_LOGO_KEY: &str = "custom";
pub const CUSTOM_LOGO_SRC: &str = "/provider-logos/custom.svg";
pub const DEFAULT_PROVIDER_MESSAGE_ID_POINTER: &str = "/id";
pub const CALLBACK_SECRET_KEYS: &[&str] =
    &["callback_secret", "signing_secret", "hmac_secret", "secret"];
pub const BEARER_TOKEN_KEYS: &[&str] = &["token", "api_key", "bearer_token", "access_token"];
pub const HMAC_TIMESTAMP_WINDOW_SECS: i64 = 300;
pub const TEMPLATE_MAX_LEN: usize = 16_384;

/// Input mirroring the W1 `delivery.custom_providers` row. W4 can construct
/// this directly from storage DTOs without importing storage into connectors.
#[derive(Debug, Clone)]
pub struct CustomProviderDefinition {
    pub provider_key: String,
    pub channel: ChannelKind,
    pub name: String,
    pub description: Option<String>,
    pub accent: Option<String>,
    pub initials: Option<String>,
    pub auth_type: String,
    pub config_schema: Value,
    pub request_template: Value,
    pub response_mapping: Value,
    pub callback_enabled: bool,
    pub capabilities: Value,
    pub status: String,
}

impl CustomProviderDefinition {
    /// Convenience constructor for tests and API draft validation.
    pub fn new(
        provider_key: impl Into<String>,
        channel: ChannelKind,
        name: impl Into<String>,
        auth_type: impl Into<String>,
        config_schema: Value,
        request_template: Value,
        response_mapping: Value,
    ) -> Self {
        CustomProviderDefinition {
            provider_key: provider_key.into(),
            channel,
            name: name.into(),
            description: None,
            accent: None,
            initials: None,
            auth_type: auth_type.into(),
            config_schema,
            request_template,
            response_mapping,
            callback_enabled: false,
            capabilities: json!({}),
            status: "active".into(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CustomAuthType {
    None,
    Bearer,
    Basic,
    Hmac,
}

impl CustomAuthType {
    pub fn parse(raw: &str) -> Result<Self, ProviderError> {
        if !CUSTOM_PROVIDER_AUTH_TYPES.contains(&raw) {
            return Err(ProviderError::config(format!(
                "invalid custom auth_type '{raw}': expected none, bearer, basic or hmac"
            )));
        }
        match raw {
            "none" => Ok(CustomAuthType::None),
            "bearer" => Ok(CustomAuthType::Bearer),
            "basic" => Ok(CustomAuthType::Basic),
            "hmac" => Ok(CustomAuthType::Hmac),
            other => Err(ProviderError::config(format!(
                "invalid custom auth_type '{other}'"
            ))),
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            CustomAuthType::None => "none",
            CustomAuthType::Bearer => "bearer",
            CustomAuthType::Basic => "basic",
            CustomAuthType::Hmac => "hmac",
        }
    }

    pub fn sends_auth_header(&self) -> bool {
        matches!(self, CustomAuthType::Bearer | CustomAuthType::Basic)
    }
}

// ---------------------------------------------------------------------------
// Strict templates
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
enum TemplateVar {
    Config(String),
    Credentials(String),
    MessageTo,
    MessageSubject,
    MessageBody,
    MessageHtml,
    MessageData(String),
    MessageMessageId,
    MessageLocale,
}

impl TemplateVar {
    fn parse(inner: &str) -> Result<Self, ProviderError> {
        let trimmed = inner.trim();
        if trimmed.is_empty() || trimmed.contains("{{") || trimmed.contains("}}") {
            return Err(ProviderError::config("invalid template variable"));
        }
        let Some((prefix, rest)) = trimmed.split_once('.') else {
            return Err(ProviderError::config(format!(
                "unsupported template variable '{trimmed}'"
            )));
        };
        match prefix {
            "config" => {
                validate_path(rest)?;
                Ok(TemplateVar::Config(rest.to_string()))
            }
            "credentials" => {
                validate_path(rest)?;
                Ok(TemplateVar::Credentials(rest.to_string()))
            }
            "message" => match rest {
                "to" => Ok(TemplateVar::MessageTo),
                "subject" => Ok(TemplateVar::MessageSubject),
                "body" => Ok(TemplateVar::MessageBody),
                "html" => Ok(TemplateVar::MessageHtml),
                "message_id" => Ok(TemplateVar::MessageMessageId),
                "locale" => Ok(TemplateVar::MessageLocale),
                other if other.starts_with("data.") => {
                    let path = &other["data.".len()..];
                    validate_path(path)?;
                    Ok(TemplateVar::MessageData(path.to_string()))
                }
                other => Err(ProviderError::config(format!(
                    "unsupported template variable 'message.{other}'"
                ))),
            },
            _ => Err(ProviderError::config(format!(
                "unsupported template variable '{trimmed}'"
            ))),
        }
    }

    fn is_message_var(&self) -> bool {
        !matches!(self, TemplateVar::Config(_) | TemplateVar::Credentials(_))
    }
}

fn validate_path(path: &str) -> Result<(), ProviderError> {
    let valid = !path.is_empty()
        && !path.starts_with('.')
        && !path.ends_with('.')
        && path.split('.').all(|seg| {
            !seg.is_empty()
                && seg.len() <= 64
                && seg
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-'))
        });
    if valid {
        Ok(())
    } else {
        Err(ProviderError::config(format!(
            "invalid template variable path '{path}'"
        )))
    }
}

#[derive(Debug, Clone)]
enum TemplatePart {
    Literal(String),
    Var(TemplateVar),
}

#[derive(Debug, Clone)]
struct StrTemplate {
    parts: Vec<TemplatePart>,
}

impl StrTemplate {
    fn parse(raw: &str) -> Result<Self, ProviderError> {
        if raw.len() > TEMPLATE_MAX_LEN {
            return Err(ProviderError::config(
                "template is too long (max 16384 characters)",
            ));
        }
        let mut parts = Vec::new();
        let mut cursor = 0usize;
        while cursor < raw.len() {
            let rest = &raw[cursor..];
            let Some(open_rel) = rest.find("{{") else {
                if rest.contains("}}") {
                    return Err(ProviderError::config("template contains an unmatched '}}'"));
                }
                if !rest.is_empty() {
                    parts.push(TemplatePart::Literal(rest.to_string()));
                }
                break;
            };
            let open = cursor + open_rel;
            let literal = &raw[cursor..open];
            if literal.contains("}}") {
                return Err(ProviderError::config("template contains an unmatched '}}'"));
            }
            if !literal.is_empty() {
                parts.push(TemplatePart::Literal(literal.to_string()));
            }
            let after_open = &raw[open + 2..];
            let Some(close_rel) = after_open.find("}}") else {
                return Err(ProviderError::config("template has an unclosed '{{'"));
            };
            let inner = &after_open[..close_rel];
            parts.push(TemplatePart::Var(TemplateVar::parse(inner)?));
            cursor = open + 2 + close_rel + 2;
        }
        Ok(StrTemplate { parts })
    }

    fn uses_message_vars(&self) -> bool {
        self.parts
            .iter()
            .any(|p| matches!(p, TemplatePart::Var(v) if v.is_message_var()))
    }

    fn single_var(&self) -> Option<&TemplateVar> {
        match self.parts.as_slice() {
            [TemplatePart::Var(v)] => Some(v),
            _ => None,
        }
    }

    fn render_plain(
        &self,
        public: &Value,
        credentials: &Value,
        message: Option<&ChannelMessage>,
    ) -> Result<String, ProviderError> {
        let mut out = String::new();
        for part in &self.parts {
            match part {
                TemplatePart::Literal(text) => out.push_str(text),
                TemplatePart::Var(var) => {
                    let value = resolve_var(var, public, credentials, message)?;
                    out.push_str(&value_to_string(&value));
                }
            }
        }
        Ok(out)
    }

    fn render_url(
        &self,
        public: &Value,
        credentials: &Value,
        message: Option<&ChannelMessage>,
    ) -> Result<String, ProviderError> {
        if let Some(var) = self.single_var() {
            let value = resolve_var(var, public, credentials, message)?;
            let raw = value_to_string(&value);
            if raw.chars().any(|c| c.is_control()) {
                return Err(ProviderError::config(
                    "rendered URL contains control characters",
                ));
            }
            return Ok(raw);
        }
        let mut out = String::new();
        for part in &self.parts {
            match part {
                TemplatePart::Literal(text) => out.push_str(text),
                TemplatePart::Var(var) => {
                    let value = resolve_var(var, public, credentials, message)?;
                    let raw = value_to_string(&value);
                    if var.is_message_var() {
                        out.push_str(&encode_url_component(&raw));
                    } else {
                        out.push_str(&raw);
                    }
                }
            }
        }
        if out.chars().any(|c| c.is_control()) {
            return Err(ProviderError::config(
                "rendered URL contains control characters",
            ));
        }
        Ok(out)
    }
}

#[derive(Debug, Clone)]
enum JsonTemplate {
    String(StrTemplate),
    Array(Vec<JsonTemplate>),
    Object(Vec<(String, JsonTemplate)>),
    Literal(Value),
}

impl JsonTemplate {
    fn compile(value: &Value, allow_message: bool) -> Result<Self, ProviderError> {
        match value {
            Value::String(s) => {
                let template = StrTemplate::parse(s)?;
                if !allow_message && template.uses_message_vars() {
                    return Err(ProviderError::config(
                        "template must not reference message fields here",
                    ));
                }
                Ok(JsonTemplate::String(template))
            }
            Value::Array(items) => {
                let mut out = Vec::with_capacity(items.len());
                for item in items {
                    out.push(JsonTemplate::compile(item, allow_message)?);
                }
                Ok(JsonTemplate::Array(out))
            }
            Value::Object(map) => {
                let mut out = Vec::with_capacity(map.len());
                for (key, val) in map {
                    out.push((key.clone(), JsonTemplate::compile(val, allow_message)?));
                }
                Ok(JsonTemplate::Object(out))
            }
            other => Ok(JsonTemplate::Literal(other.clone())),
        }
    }

    fn render(
        &self,
        public: &Value,
        credentials: &Value,
        message: Option<&ChannelMessage>,
    ) -> Result<Value, ProviderError> {
        match self {
            JsonTemplate::String(template) => {
                if let Some(var) = template.single_var() {
                    return resolve_var(var, public, credentials, message);
                }
                Ok(Value::String(template.render_plain(
                    public,
                    credentials,
                    message,
                )?))
            }
            JsonTemplate::Array(items) => {
                let mut out = Vec::with_capacity(items.len());
                for item in items {
                    out.push(item.render(public, credentials, message)?);
                }
                Ok(Value::Array(out))
            }
            JsonTemplate::Object(entries) => {
                let mut out = Map::new();
                for (key, node) in entries {
                    out.insert(key.clone(), node.render(public, credentials, message)?);
                }
                Ok(Value::Object(out))
            }
            JsonTemplate::Literal(value) => Ok(value.clone()),
        }
    }
}

fn lookup_path<'a>(value: &'a Value, path: &str) -> Option<&'a Value> {
    let mut current = value;
    for segment in path.split('.') {
        current = match current {
            Value::Object(map) => map.get(segment)?,
            Value::Array(items) => items.get(segment.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    Some(current)
}

fn resolve_var(
    var: &TemplateVar,
    public: &Value,
    credentials: &Value,
    message: Option<&ChannelMessage>,
) -> Result<Value, ProviderError> {
    match var {
        TemplateVar::Config(path) => lookup_path(public, path)
            .cloned()
            .ok_or_else(|| ProviderError::config(format!("config.{path} is not set"))),
        TemplateVar::Credentials(path) => lookup_path(credentials, path)
            .cloned()
            .ok_or_else(|| ProviderError::config(format!("credentials.{path} is not set"))),
        TemplateVar::MessageMessageId => Ok(Value::String(
            message.map(|m| m.message_id.clone()).unwrap_or_default(),
        )),
        TemplateVar::MessageTo => Ok(Value::String(
            message.map(|m| m.to.clone()).unwrap_or_default(),
        )),
        TemplateVar::MessageSubject => Ok(optional_message_string(
            message.and_then(|m| m.subject.clone()),
        )),
        TemplateVar::MessageBody => Ok(optional_message_string(
            message.and_then(|m| m.body.clone()),
        )),
        TemplateVar::MessageHtml => Ok(optional_message_string(
            message.and_then(|m| m.html.clone()),
        )),
        TemplateVar::MessageLocale => Ok(optional_message_string(
            message.and_then(|m| m.locale.clone()),
        )),
        TemplateVar::MessageData(path) => {
            let Some(msg) = message else {
                return Ok(Value::Null);
            };
            Ok(lookup_path(&msg.data, path).cloned().unwrap_or(Value::Null))
        }
    }
}

fn optional_message_string(value: Option<String>) -> Value {
    Value::String(value.unwrap_or_default())
}

fn value_to_string(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        Value::Null => String::new(),
        other => serde_json::to_string(other).unwrap_or_default(),
    }
}

fn encode_url_component(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for byte in raw.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char)
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

fn message_placeholder() -> ChannelMessage {
    ChannelMessage {
        message_id: "placeholder".into(),
        to: "placeholder@example.invalid".into(),
        from: None,
        subject: Some("placeholder".into()),
        body: Some("placeholder".into()),
        html: Some("<p>placeholder</p>".into()),
        data: json!({}),
        locale: Some("en".into()),
        unsubscribe_url: None,
        tags: Vec::new(),
        status_callback: None,
    }
}

// ---------------------------------------------------------------------------
// Compiled request / response mapping
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct CompiledHeader {
    name: String,
    value: StrTemplate,
}

#[derive(Debug, Clone)]
struct CompiledRequest {
    method: reqwest::Method,
    url: StrTemplate,
    headers: Vec<CompiledHeader>,
    body: Option<JsonTemplate>,
}

#[derive(Debug, Clone)]
struct ResponseMapping {
    provider_message_id: String,
    status: Option<String>,
    error_code: Option<String>,
    retryable: Option<String>,
    error_message: Option<String>,
}

fn json_pointer_field(
    map: &Map<String, Value>,
    key: &str,
    required: bool,
) -> Result<Option<String>, ProviderError> {
    match map.get(key) {
        None | Some(Value::Null) if !required => Ok(None),
        Some(Value::String(pointer)) if pointer.starts_with('/') && pointer.len() <= 256 => {
            Ok(Some(pointer.clone()))
        }
        Some(_) => Err(ProviderError::config(format!(
            "response_mapping.{key} must be a JSON pointer string starting with '/'"
        ))),
        None if required => Err(ProviderError::config(format!(
            "response_mapping.{key} is required"
        ))),
        _ => Ok(None),
    }
}

fn compile_response_mapping(value: &Value) -> Result<ResponseMapping, ProviderError> {
    let Some(map) = value.as_object() else {
        return Err(ProviderError::config(
            "response_mapping must be a JSON object",
        ));
    };
    for key in map.keys() {
        if !matches!(
            key.as_str(),
            "provider_message_id" | "status" | "error_code" | "retryable" | "error_message"
        ) {
            return Err(ProviderError::config(format!(
                "unknown response_mapping key '{key}'"
            )));
        }
    }
    let provider_message_id = json_pointer_field(map, "provider_message_id", false)?
        .unwrap_or_else(|| DEFAULT_PROVIDER_MESSAGE_ID_POINTER.to_string());
    Ok(ResponseMapping {
        provider_message_id,
        status: json_pointer_field(map, "status", false)?,
        error_code: json_pointer_field(map, "error_code", false)?,
        retryable: json_pointer_field(map, "retryable", false)?,
        error_message: json_pointer_field(map, "error_message", false)?,
    })
}

fn is_forbidden_header(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "host"
            | "content-length"
            | "transfer-encoding"
            | "connection"
            | "upgrade"
            | "te"
            | "trailer"
            | "proxy-authorization"
    )
}

fn valid_header_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name.bytes().all(|b| {
            b.is_ascii_alphanumeric()
                || matches!(
                    b,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                )
        })
}

fn parse_method(raw: &str) -> Result<reqwest::Method, ProviderError> {
    match raw.trim().to_ascii_uppercase().as_str() {
        "GET" => Ok(reqwest::Method::GET),
        "POST" => Ok(reqwest::Method::POST),
        "PUT" => Ok(reqwest::Method::PUT),
        "PATCH" => Ok(reqwest::Method::PATCH),
        "DELETE" => Ok(reqwest::Method::DELETE),
        other => Err(ProviderError::config(format!(
            "unsupported request method '{other}'"
        ))),
    }
}

fn compile_headers(
    value: Option<&Value>,
    allow_message: bool,
) -> Result<Vec<CompiledHeader>, ProviderError> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };
    if value.is_null() {
        return Ok(Vec::new());
    }
    let Some(map) = value.as_object() else {
        return Err(ProviderError::config(
            "request headers must be a JSON object",
        ));
    };
    let mut out = Vec::with_capacity(map.len());
    for (name, template_value) in map {
        if !valid_header_name(name) {
            return Err(ProviderError::config(format!(
                "invalid header name '{name}'"
            )));
        }
        if is_forbidden_header(name) {
            return Err(ProviderError::config(format!(
                "header '{name}' is not allowed in a custom request template"
            )));
        }
        let Some(raw) = template_value.as_str() else {
            return Err(ProviderError::config(format!(
                "header '{name}' value must be a template string"
            )));
        };
        let template = StrTemplate::parse(raw)?;
        if !allow_message && template.uses_message_vars() {
            return Err(ProviderError::config(format!(
                "header '{name}' must not reference message fields here"
            )));
        }
        out.push(CompiledHeader {
            name: name.clone(),
            value: template,
        });
    }
    Ok(out)
}

fn compile_body(
    value: Option<&Value>,
    allow_message: bool,
) -> Result<Option<JsonTemplate>, ProviderError> {
    let Some(value) = value else {
        return Ok(None);
    };
    if value.is_null() {
        return Ok(None);
    }
    let normalized = match value {
        Value::String(s) if s.trim_start().starts_with(['{', '[']) => {
            serde_json::from_str::<Value>(s).map_err(|_| {
                ProviderError::config("request body template string must be valid JSON")
            })?
        }
        other => other.clone(),
    };
    Ok(Some(JsonTemplate::compile(&normalized, allow_message)?))
}

fn compile_request(value: &Value, allow_message: bool) -> Result<CompiledRequest, ProviderError> {
    let Some(map) = value.as_object() else {
        return Err(ProviderError::config(
            "request_template must be a JSON object",
        ));
    };
    for key in map.keys() {
        if !matches!(
            key.as_str(),
            "method"
                | "url"
                | "url_template"
                | "headers"
                | "body"
                | "body_template"
                | "test_probe"
                | "probe"
                | "test"
        ) {
            return Err(ProviderError::config(format!(
                "unknown request_template key '{key}'"
            )));
        }
    }
    let method_raw = map.get("method").and_then(Value::as_str).unwrap_or("POST");
    let method = parse_method(method_raw)?;
    let url_raw = map
        .get("url")
        .or_else(|| map.get("url_template"))
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| {
            ProviderError::config("request_template.url is required and must be a template string")
        })?;
    let url = StrTemplate::parse(url_raw)?;
    if !allow_message && url.uses_message_vars() {
        return Err(ProviderError::config(
            "probe URL must not reference message fields",
        ));
    }
    let headers = compile_headers(map.get("headers"), allow_message)?;
    let body = compile_body(
        map.get("body").or_else(|| map.get("body_template")),
        allow_message,
    )?;
    Ok(CompiledRequest {
        method,
        url,
        headers,
        body,
    })
}

// ---------------------------------------------------------------------------
// Compiled provider + adapter
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct CompiledCustomProvider {
    pub definition: CustomProviderDefinition,
    pub manifest: ProviderManifest,
    auth_type: CustomAuthType,
    fields: Vec<FieldSpec>,
    request: Option<CompiledRequest>,
    probe: Option<CompiledRequest>,
    response: ResponseMapping,
    callback_enabled: bool,
    max_body_bytes: usize,
}

impl CompiledCustomProvider {
    pub fn provider_key(&self) -> &str {
        &self.definition.provider_key
    }

    pub fn channel(&self) -> ChannelKind {
        self.definition.channel
    }
}

fn derive_short(definition: &CustomProviderDefinition) -> String {
    if let Some(initials) = definition.initials.as_deref() {
        let trimmed: String = initials
            .trim()
            .chars()
            .filter(|c| !c.is_control())
            .take(4)
            .collect();
        if !trimmed.is_empty() {
            return trimmed;
        }
    }
    let derived: String = definition
        .name
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .take(2)
        .collect::<String>()
        .to_ascii_uppercase();
    if derived.is_empty() {
        "CP".into()
    } else {
        derived
    }
}

fn compiled_capabilities(
    definition: &CustomProviderDefinition,
    has_probe: bool,
) -> ProviderCapabilities {
    let mut caps: ProviderCapabilities = capabilities_from_value(&definition.capabilities);
    let raw = definition.capabilities.as_object();
    let has = |key: &str| raw.is_some_and(|m| m.contains_key(key));
    let direct = definition.channel != ChannelKind::Webhook;
    if !has("direct_send") {
        caps.direct_send = direct;
    }
    if !has("event_webhook") {
        caps.event_webhook = definition.callback_enabled;
    }
    if !has("inbound_callbacks") {
        caps.inbound_callbacks = definition.callback_enabled;
    }
    if !has("delivery_receipts") {
        caps.delivery_receipts = definition.callback_enabled;
    }
    if !has("non_destructive_test") {
        caps.non_destructive_test = if has_probe {
            NonDestructiveTest::ApiProbe
        } else {
            NonDestructiveTest::ConfigOnly
        };
    }
    if !has("test_send") {
        caps.test_send = direct;
    }
    if !has("custom_request_mapping") {
        caps.custom_request_mapping = true;
    }
    if !has("token_refresh") {
        caps.token_refresh = false;
    }
    caps
}

/// Validate + compile a custom provider definition (pure; no network).
pub fn compile_custom_provider(
    definition: &CustomProviderDefinition,
) -> Result<CompiledCustomProvider, ProviderError> {
    validate_provider_key(&definition.provider_key, ProviderSource::Custom)?;
    if definition.channel == ChannelKind::InApp {
        return Err(ProviderError::config(
            "custom providers are not supported for the in_app channel",
        ));
    }
    if definition.name.trim().is_empty() {
        return Err(ProviderError::config(
            "custom provider name must not be empty",
        ));
    }
    if !matches!(definition.status.as_str(), "active" | "disabled") {
        return Err(ProviderError::config("invalid custom provider status"));
    }
    let auth_type = CustomAuthType::parse(&definition.auth_type)?;

    let fields = field_specs_from_value(&definition.config_schema)?;
    let is_direct = definition.channel != ChannelKind::Webhook;
    let request = if is_direct {
        if definition.request_template.is_null() || definition.request_template == json!({}) {
            return Err(ProviderError::config(
                "request_template is required for direct-send custom providers",
            ));
        }
        Some(compile_request(&definition.request_template, true)?)
    } else if definition.request_template.is_null()
        || definition
            .request_template
            .as_object()
            .is_some_and(Map::is_empty)
    {
        None
    } else {
        Some(compile_request(&definition.request_template, true)?)
    };

    let probe_value = definition
        .request_template
        .get("test_probe")
        .or_else(|| definition.request_template.get("probe"))
        .or_else(|| definition.request_template.get("test"));
    let probe = match probe_value {
        Some(v) if !v.is_null() => Some(compile_request(v, false)?),
        _ => None,
    };

    let response_mapping = compile_response_mapping(&definition.response_mapping)?;
    let caps = compiled_capabilities(definition, probe.is_some());
    let manifest = ProviderManifest {
        provider_key: definition.provider_key.clone(),
        channel: definition.channel,
        name: definition.name.clone(),
        provider_label: definition.name.clone(),
        description: definition
            .description
            .clone()
            .unwrap_or_else(|| format!("Custom HTTP provider for {}", definition.name)),
        source: ProviderSource::Custom,
        logo: ProviderLogo {
            key: CUSTOM_LOGO_KEY.into(),
            src: CUSTOM_LOGO_SRC.into(),
            alt: definition.name.clone(),
            background: None,
            dark: None,
        },
        accent: definition
            .accent
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "#64748B".into()),
        short: derive_short(definition),
        auth_types: vec![definition.auth_type.clone()],
        oauth: Some(OAuthStatus::UNSUPPORTED),
        setup_fields: fields.clone(),
        config_schema: fields.clone(),
        capabilities: caps.clone(),
        docs_url: None,
        legacy: false,
        deprecated: false,
        status: Some(definition.status.clone()),
    };
    validate_manifest(&manifest)?;
    Ok(CompiledCustomProvider {
        definition: definition.clone(),
        manifest,
        auth_type,
        fields,
        request,
        probe,
        response: response_mapping,
        callback_enabled: definition.callback_enabled,
        max_body_bytes: caps
            .max_body_bytes
            .unwrap_or(DEFAULT_MAX_RESPONSE_BYTES)
            .clamp(1, 1024 * 1024),
    })
}

/// Convenience: compile and return only the manifest (catalog/validation).
pub fn custom_provider_manifest(
    definition: &CustomProviderDefinition,
) -> Result<ProviderManifest, ProviderError> {
    Ok(compile_custom_provider(definition)?.manifest)
}

/// Draft validation helper for the API: validates manifest/schema/templates
/// and response mapping without any network access.
pub fn validate_custom_provider_definition(
    definition: &CustomProviderDefinition,
) -> Result<(), ProviderError> {
    let _ = compile_custom_provider(definition)?;
    Ok(())
}

#[derive(Clone)]
pub struct CustomHttpAdapter {
    compiled: Arc<CompiledCustomProvider>,
    policy: SsrfPolicy,
    resolver: Arc<dyn DnsResolver>,
    timeout: Duration,
}

impl std::fmt::Debug for CustomHttpAdapter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CustomHttpAdapter")
            .field("provider_key", &self.compiled.definition.provider_key)
            .field("channel", &self.compiled.definition.channel)
            .finish()
    }
}

impl CustomHttpAdapter {
    pub fn new(definition: &CustomProviderDefinition) -> Result<Self, ProviderError> {
        let compiled = compile_custom_provider(definition)?;
        Ok(CustomHttpAdapter {
            compiled: Arc::new(compiled),
            policy: SsrfPolicy::from_env(),
            resolver: Arc::new(SystemResolver),
            timeout: DEFAULT_TIMEOUT,
        })
    }

    pub fn from_compiled(compiled: CompiledCustomProvider) -> Self {
        CustomHttpAdapter {
            compiled: Arc::new(compiled),
            policy: SsrfPolicy::from_env(),
            resolver: Arc::new(SystemResolver),
            timeout: DEFAULT_TIMEOUT,
        }
    }

    pub fn with_policy(mut self, policy: SsrfPolicy) -> Self {
        self.policy = policy;
        self
    }

    pub fn with_resolver(mut self, resolver: Arc<dyn DnsResolver>) -> Self {
        self.resolver = resolver;
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn compiled(&self) -> &CompiledCustomProvider {
        &self.compiled
    }

    fn check_object(value: &Value, label: &str) -> Result<(), ProviderError> {
        if value.is_null() || value.is_object() {
            Ok(())
        } else {
            Err(ProviderError::config(format!(
                "{label} must be a JSON object"
            )))
        }
    }

    fn validate_auth_credentials(&self, credentials: &Value) -> Result<(), ProviderError> {
        match self.compiled.auth_type {
            CustomAuthType::None => {}
            CustomAuthType::Bearer => {
                if first_str(credentials, BEARER_TOKEN_KEYS).is_none() {
                    return Err(ProviderError::config(
                        "custom bearer provider requires a credentials.token, api_key or bearer_token",
                    ));
                }
            }
            CustomAuthType::Basic => {
                if first_str(credentials, &["username"]).is_none()
                    || first_str(credentials, &["password"]).is_none()
                {
                    return Err(ProviderError::config(
                        "custom basic provider requires credentials.username and credentials.password",
                    ));
                }
            }
            CustomAuthType::Hmac => {
                if first_str(credentials, CALLBACK_SECRET_KEYS).is_none() {
                    return Err(ProviderError::config(
                        "custom hmac provider requires credentials.callback_secret or signing_secret",
                    ));
                }
            }
        }
        if self.compiled.callback_enabled && first_str(credentials, CALLBACK_SECRET_KEYS).is_none()
        {
            return Err(ProviderError::config(
                "custom provider callbacks require credentials.callback_secret or signing_secret",
            ));
        }
        Ok(())
    }

    fn validate_fields_and_auth(
        &self,
        public: &Value,
        credentials: &Value,
    ) -> Result<(), ProviderError> {
        Self::check_object(public, "public_config")?;
        Self::check_object(credentials, "credentials")?;
        validate_fields_against_values(&self.compiled.fields, public, credentials)?;
        self.validate_auth_credentials(credentials)?;
        Ok(())
    }

    fn auth_header(&self, credentials: &Value) -> Result<Option<String>, ProviderError> {
        match self.compiled.auth_type {
            CustomAuthType::Bearer => {
                let token = first_str(credentials, BEARER_TOKEN_KEYS)
                    .ok_or_else(|| ProviderError::config("bearer token is not configured"))?;
                Ok(Some(format!("Bearer {token}")))
            }
            CustomAuthType::Basic => {
                let username = first_str(credentials, &["username"])
                    .ok_or_else(|| ProviderError::config("basic username is not configured"))?;
                let password = first_str(credentials, &["password"])
                    .ok_or_else(|| ProviderError::config("basic password is not configured"))?;
                let encoded = base64::engine::general_purpose::STANDARD
                    .encode(format!("{username}:{password}"));
                Ok(Some(format!("Basic {encoded}")))
            }
            CustomAuthType::None | CustomAuthType::Hmac => Ok(None),
        }
    }

    fn redaction_secrets(&self, credentials: &Value) -> Vec<String> {
        let mut secrets: Vec<String> = Vec::new();
        collect_credential_strings(credentials, &mut secrets);
        if let Ok(Some(header)) = self.auth_header(credentials) {
            if let Some(encoded) = header.split_once(' ').map(|(_, v)| v) {
                secrets.push(encoded.to_string());
            }
            secrets.push(header);
        }
        secrets.sort();
        secrets.dedup();
        secrets
    }

    fn validate_message_for_channel(&self, msg: &ChannelMessage) -> Result<(), ProviderError> {
        if msg.message_id.trim().is_empty() {
            return Err(ProviderError::config("message_id is required"));
        }
        if msg.to.trim().is_empty() {
            return Err(ProviderError::config("recipient is required"));
        }
        match self.compiled.definition.channel {
            ChannelKind::Email => {
                let has_subject = msg.subject.as_deref().is_some_and(|s| !s.trim().is_empty());
                if !has_subject {
                    return Err(ProviderError::config("email subject is required"));
                }
                let has_body = msg.body.as_deref().is_some_and(|s| !s.trim().is_empty())
                    || msg.html.as_deref().is_some_and(|s| !s.trim().is_empty());
                if !has_body {
                    return Err(ProviderError::config("email body or html is required"));
                }
                let has_sender = msg.from.as_deref().is_some_and(|s| !s.trim().is_empty());
                if !has_sender {
                    // Sender may come from template config; validate_config/send
                    // rendering will fail if referenced and missing.
                }
            }
            ChannelKind::Sms => {
                if !msg.body.as_deref().is_some_and(|s| !s.trim().is_empty()) {
                    return Err(ProviderError::config("sms body is required"));
                }
            }
            ChannelKind::Push => {
                let has_content = msg.subject.as_deref().is_some_and(|s| !s.trim().is_empty())
                    || msg.body.as_deref().is_some_and(|s| !s.trim().is_empty());
                if !has_content {
                    return Err(ProviderError::config("push title or body is required"));
                }
            }
            ChannelKind::Webhook | ChannelKind::InApp => {
                return Err(unsupported_capability("direct send"));
            }
        }
        Ok(())
    }

    fn render_request(
        &self,
        request: &CompiledRequest,
        public: &Value,
        credentials: &Value,
        message: Option<&ChannelMessage>,
    ) -> Result<RenderedRequest, ProviderError> {
        let url = request.url.render_url(public, credentials, message)?;
        let mut headers = Vec::with_capacity(request.headers.len());
        for header in &request.headers {
            let value = header.value.render_plain(public, credentials, message)?;
            if value.chars().any(|c| c.is_control()) {
                return Err(ProviderError::config(format!(
                    "rendered header '{}' contains control characters",
                    header.name
                )));
            }
            headers.push((header.name.clone(), value));
        }
        if let Some(auth) = self.auth_header(credentials)? {
            let has_auth = headers
                .iter()
                .any(|(name, _)| name.eq_ignore_ascii_case("authorization"));
            if !has_auth {
                headers.push(("authorization".into(), auth));
            }
        }
        let body = match &request.body {
            Some(template) => Some(template.render(public, credentials, message)?),
            None => None,
        };
        Ok(RenderedRequest {
            method: request.method.clone(),
            url,
            headers,
            body,
        })
    }

    fn validate_rendered_url(
        &self,
        raw_url: &str,
    ) -> Result<crate::webhooks::VettedUrl, ProviderError> {
        validate_provider_url(raw_url, &self.policy, self.resolver.as_ref())
    }

    async fn execute_rendered(
        &self,
        rendered: &RenderedRequest,
        secrets: &[String],
    ) -> Result<ExecutionResult, ProviderError> {
        let vetted = self.validate_rendered_url(&rendered.url)?;
        let client = pinned_client(&vetted, self.timeout)?;
        let mut builder = client.request(rendered.method.clone(), vetted.url.clone());
        let mut has_content_type = false;
        for (name, value) in &rendered.headers {
            if name.eq_ignore_ascii_case("content-type") {
                has_content_type = true;
            }
            builder = builder.header(name, value);
        }
        if let Some(body) = &rendered.body {
            let bytes = serde_json::to_vec(body).map_err(|e| {
                ProviderError::config(format!("custom request body could not be encoded: {e}"))
            })?;
            if !has_content_type {
                builder = builder.header(reqwest::header::CONTENT_TYPE, "application/json");
            }
            builder = builder.body(bytes);
        }
        let response = builder.send().await.map_err(|err| {
            let timed_out = err.is_timeout();
            let safe =
                truncate_error_text(&redact_text(&err.without_url().to_string(), secrets), 300);
            if timed_out {
                ProviderError::ambiguous(format!("custom provider request timed out: {safe}"))
            } else {
                ProviderError::retryable(format!("custom provider request failed: {safe}"), None)
            }
        })?;
        let status = response.status().as_u16();
        let headers = response.headers().clone();
        let retry_after = retry_after_from_headers(&headers);
        let (body, truncated) = read_bounded_body(response, self.compiled.max_body_bytes).await?;
        let raw_text = String::from_utf8_lossy(&body).to_string();
        let safe_text = redact_text(&raw_text, secrets);
        let capture = crate::capture_response(status, &headers, &safe_text);
        Ok(ExecutionResult {
            status,
            retry_after,
            body: body.to_vec(),
            safe_text,
            truncated,
            capture,
        })
    }

    fn map_success(&self, result: &ExecutionResult) -> Result<SendOutcome, ProviderError> {
        let mapping = &self.compiled.response;
        let parsed: Value = serde_json::from_slice(&result.body).map_err(|_| {
            ProviderError::ambiguous(format!(
                "custom provider returned {} with a non-JSON response",
                result.status
            ))
        })?;
        if let Some(failure) = mapped_failure(&parsed, mapping) {
            return Err(self.failure_to_error(
                failure,
                result.status,
                result.retry_after,
                &result.safe_text,
            ));
        }
        let id_value = parsed.pointer(&mapping.provider_message_id);
        let provider_message_id = match id_value {
            Some(Value::String(s)) if !s.trim().is_empty() => s.clone(),
            Some(Value::Number(n)) => n.to_string(),
            _ => {
                return Err(ProviderError::ambiguous(format!(
                    "custom provider response mapping '{}' did not resolve a provider_message_id",
                    mapping.provider_message_id
                )))
            }
        };
        Ok(SendOutcome {
            provider_message_id,
            status_code: Some(result.status),
            response: Some(result.capture.clone()),
            metadata: json!({ "response_mapped": true }),
        })
    }

    fn map_error(&self, result: &ExecutionResult, secrets: &[String]) -> ProviderError {
        let mapping = &self.compiled.response;
        let parsed = serde_json::from_slice::<Value>(&result.body).ok();
        let mut code = None;
        let mut detail = None;
        let mut retryable = None;
        if let Some(json) = parsed.as_ref() {
            code = mapping
                .error_code
                .as_deref()
                .and_then(|p| json.pointer(p))
                .and_then(value_scalar_string);
            detail = mapping
                .error_message
                .as_deref()
                .and_then(|p| json.pointer(p))
                .and_then(value_scalar_string);
            retryable = mapping
                .retryable
                .as_deref()
                .and_then(|p| json.pointer(p))
                .and_then(Value::as_bool);
        }
        let safe_detail = truncate_error_text(
            &redact_text(
                detail.as_deref().unwrap_or(result.safe_text.as_str()),
                secrets,
            ),
            300,
        );
        let code_part = code
            .as_deref()
            .map(|c| format!(" [{c}]"))
            .unwrap_or_default();
        let message = format!(
            "custom provider returned {}{code_part}: {safe_detail}",
            result.status
        );
        if retryable == Some(true) {
            return ProviderError::Retryable {
                retry_after: result.retry_after,
                message,
            };
        }
        if retryable == Some(false) {
            if self.compiled.auth_type.sends_auth_header() && matches!(result.status, 401 | 403) {
                return ProviderError::AuthExpired(message);
            }
            return ProviderError::Permanent {
                reason: "provider_rejected".into(),
                opt_out: false,
                message,
            };
        }
        classify_http_status(
            result.status,
            result.retry_after,
            message,
            self.compiled.auth_type.sends_auth_header(),
        )
    }

    fn failure_to_error(
        &self,
        failure: MappedFailure,
        http_status: u16,
        retry_after: Option<u64>,
        safe_text: &str,
    ) -> ProviderError {
        let code_part = failure
            .code
            .as_deref()
            .map(|c| format!(" [{c}]"))
            .unwrap_or_default();
        let detail = failure.message.as_deref().unwrap_or(safe_text);
        let message = format!(
            "custom provider rejected request{code_part}: {}",
            truncate_error_text(detail, 300)
        );
        if failure.retryable {
            return ProviderError::Retryable {
                retry_after,
                message,
            };
        }
        if let Some(status) = failure.status {
            if matches!(status, 401 | 403) && self.compiled.auth_type.sends_auth_header() {
                return ProviderError::AuthExpired(message);
            }
            return classify_http_status(
                status,
                retry_after,
                message,
                self.compiled.auth_type.sends_auth_header(),
            );
        }
        if matches!(http_status, 401 | 403) && self.compiled.auth_type.sends_auth_header() {
            return ProviderError::AuthExpired(message);
        }
        ProviderError::Permanent {
            reason: "provider_rejected".into(),
            opt_out: false,
            message,
        }
    }

    fn callback_secret(&self, credentials: &Value) -> Option<String> {
        first_str(credentials, CALLBACK_SECRET_KEYS)
    }
}

#[derive(Debug)]
struct RenderedRequest {
    method: reqwest::Method,
    url: String,
    headers: Vec<(String, String)>,
    body: Option<Value>,
}

struct ExecutionResult {
    status: u16,
    retry_after: Option<u64>,
    body: Vec<u8>,
    safe_text: String,
    truncated: bool,
    capture: crate::ProviderResponseCapture,
}

struct MappedFailure {
    retryable: bool,
    status: Option<u16>,
    code: Option<String>,
    message: Option<String>,
}

fn value_scalar_string(value: &Value) -> Option<String> {
    match value {
        Value::String(s) if !s.trim().is_empty() => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

fn mapped_status_failure(value: &Value) -> Option<(bool, Option<u16>)> {
    match value {
        Value::Bool(success) => (!*success).then_some((false, None)),
        Value::Number(n) => n.as_i64().and_then(|code| {
            if (200..300).contains(&code) {
                None
            } else {
                let status = u16::try_from(code).ok().filter(|s| (100..600).contains(s));
                Some((false, status))
            }
        }),
        Value::String(s) => {
            let lower = s.trim().to_ascii_lowercase();
            if lower.is_empty() {
                return None;
            }
            if let Ok(code) = lower.parse::<i64>() {
                return mapped_status_failure(&json!(code));
            }
            let failure = matches!(
                lower.as_str(),
                "failed"
                    | "failure"
                    | "error"
                    | "rejected"
                    | "invalid"
                    | "bounced"
                    | "undeliverable"
                    | "declined"
            );
            failure.then_some((false, None))
        }
        _ => None,
    }
}

fn mapped_failure(parsed: &Value, mapping: &ResponseMapping) -> Option<MappedFailure> {
    let status_failure = mapping
        .status
        .as_deref()
        .and_then(|pointer| parsed.pointer(pointer))
        .is_some_and(|value| mapped_status_failure(value).is_some());
    let mapped_status = mapping
        .status
        .as_deref()
        .and_then(|pointer| parsed.pointer(pointer))
        .and_then(mapped_status_failure)
        .and_then(|(_, status)| status);
    let retryable = mapping
        .retryable
        .as_deref()
        .and_then(|pointer| parsed.pointer(pointer))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if !status_failure && !retryable {
        return None;
    }
    let code = mapping
        .error_code
        .as_deref()
        .and_then(|pointer| parsed.pointer(pointer))
        .and_then(value_scalar_string);
    let message = mapping
        .error_message
        .as_deref()
        .and_then(|pointer| parsed.pointer(pointer))
        .and_then(value_scalar_string);
    Some(MappedFailure {
        retryable,
        status: mapped_status,
        code,
        message,
    })
}

fn collect_credential_strings(value: &Value, out: &mut Vec<String>) {
    match value {
        Value::Object(map) => {
            for val in map.values() {
                collect_credential_strings(val, out);
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_credential_strings(item, out);
            }
        }
        Value::String(s) if !s.is_empty() => out.push(s.clone()),
        _ => {}
    }
}

impl ChannelProviderAdapter for CustomHttpAdapter {
    fn manifest(&self) -> ProviderManifest {
        self.compiled.manifest.clone()
    }

    fn validate_config(&self, public: &Value, credentials: &Value) -> Result<(), ProviderError> {
        self.validate_fields_and_auth(public, credentials)?;
        if let Some(request) = &self.compiled.request {
            let placeholder = message_placeholder();
            let rendered = self.render_request(request, public, credentials, Some(&placeholder))?;
            let _ = self.validate_rendered_url(&rendered.url)?;
        }
        if let Some(probe) = &self.compiled.probe {
            let rendered = self.render_request(probe, public, credentials, None)?;
            let _ = self.validate_rendered_url(&rendered.url)?;
        }
        Ok(())
    }

    fn test_connection<'a>(
        &'a self,
        ctx: &'a ProviderContext<'a>,
    ) -> BoxAdapterFuture<'a, Result<TestOutcome, ProviderError>> {
        Box::pin(async move {
            self.validate_fields_and_auth(ctx.public_config, ctx.credentials)?;
            let Some(probe) = &self.compiled.probe else {
                self.validate_config(ctx.public_config, ctx.credentials)?;
                return Ok(TestOutcome::ok(
                    NonDestructiveTest::ConfigOnly,
                    "custom provider configuration is valid; no safe probe request is configured",
                    0,
                ));
            };
            let started = Instant::now();
            let rendered = self.render_request(probe, ctx.public_config, ctx.credentials, None)?;
            let secrets = self.redaction_secrets(ctx.credentials);
            let result = self.execute_rendered(&rendered, &secrets).await?;
            if (200..300).contains(&result.status) {
                return Ok(TestOutcome::ok(
                    NonDestructiveTest::ApiProbe,
                    "custom provider probe request succeeded",
                    started.elapsed().as_millis() as u64,
                ));
            }
            let error = if let Ok(parsed) = serde_json::from_slice::<Value>(&result.body) {
                if let Some(failure) = mapped_failure(&parsed, &self.compiled.response) {
                    self.failure_to_error(
                        failure,
                        result.status,
                        result.retry_after,
                        &result.safe_text,
                    )
                } else {
                    self.map_error(&result, &secrets)
                }
            } else {
                self.map_error(&result, &secrets)
            };
            Err(error)
        })
    }

    fn send<'a>(
        &'a self,
        ctx: &'a ProviderContext<'a>,
        msg: &'a ChannelMessage,
    ) -> BoxAdapterFuture<'a, Result<SendOutcome, ProviderError>> {
        Box::pin(async move {
            let Some(request) = &self.compiled.request else {
                return Err(unsupported_capability("direct send"));
            };
            self.validate_message_for_channel(msg)?;
            self.validate_fields_and_auth(ctx.public_config, ctx.credentials)?;
            let rendered =
                self.render_request(request, ctx.public_config, ctx.credentials, Some(msg))?;
            let secrets = self.redaction_secrets(ctx.credentials);
            let result = self.execute_rendered(&rendered, &secrets).await?;
            if (200..300).contains(&result.status) {
                let outcome = self.map_success(&result)?;
                if result.truncated {
                    tracing::debug!(
                        provider = %self.compiled.definition.provider_key,
                        "custom provider response was truncated at configured cap"
                    );
                }
                return Ok(outcome);
            }
            Err(self.map_error(&result, &secrets))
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
            if !self.compiled.callback_enabled {
                return Err(unsupported_capability("inbound callbacks"));
            }
            let secret = self.callback_secret(ctx.credentials).ok_or_else(|| {
                ProviderError::permanent(
                    "callback_signature_invalid",
                    "custom provider callback secret is not configured",
                )
            })?;
            let signature = req.header("x-openengage-signature").ok_or_else(|| {
                ProviderError::permanent(
                    "callback_signature_invalid",
                    "missing X-OpenEngage-Signature",
                )
            })?;
            let timestamp = req.header("x-openengage-timestamp").ok_or_else(|| {
                ProviderError::permanent(
                    "callback_signature_invalid",
                    "missing X-OpenEngage-Timestamp",
                )
            })?;
            let parsed_ts = timestamp.trim().parse::<i64>().map_err(|_| {
                ProviderError::permanent(
                    "callback_signature_invalid",
                    "invalid X-OpenEngage-Timestamp",
                )
            })?;
            let now = chrono::Utc::now().timestamp();
            if (now - parsed_ts).abs() > HMAC_TIMESTAMP_WINDOW_SECS {
                return Err(ProviderError::permanent(
                    "callback_signature_invalid",
                    "callback timestamp is outside the allowed 5-minute window",
                ));
            }
            let payload = format!("{timestamp}.");
            let mut signing_input = payload.into_bytes();
            signing_input.extend_from_slice(&req.body);
            let expected = format!("sha256={}", hmac_sha256_hex(&secret, &signing_input));
            if !constant_time_eq_pub(expected.as_bytes(), signature.as_bytes()) {
                return Err(ProviderError::permanent(
                    "callback_signature_invalid",
                    "custom provider HMAC signature verification failed",
                ));
            }
            Ok(CallbackAuth::verified("custom_hmac_sha256"))
        })
    }

    fn parse_callback(
        &self,
        _ctx: &ProviderContext<'_>,
        req: &RawCallback,
    ) -> Result<Vec<super::types::NormalizedEvent>, ProviderError> {
        parse_custom_callback(req)
    }
}

fn parse_custom_callback(
    req: &RawCallback,
) -> Result<Vec<super::types::NormalizedEvent>, ProviderError> {
    use super::types::NormalizedEvent;
    let payload: Value = serde_json::from_slice(&req.body).map_err(|_| {
        ProviderError::permanent(
            "invalid_callback_payload",
            "custom provider callback body is not valid JSON",
        )
    })?;
    let Some(obj) = payload.as_object() else {
        return Err(ProviderError::permanent(
            "invalid_callback_payload",
            "custom provider callback body must be a JSON object",
        ));
    };
    let string_field = |keys: &[&str]| -> Option<String> {
        keys.iter()
            .find_map(|key| obj.get(*key).and_then(value_scalar_string))
    };
    let raw_type = string_field(&["event_type", "type", "status", "event"])
        .unwrap_or_else(|| "unknown".into());
    let event_type = normalize_custom_event_type(&raw_type);
    let provider_event_id = string_field(&["provider_event_id", "event_id", "id"])
        .or_else(|| {
            req.header("x-openengage-event-id")
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        })
        .unwrap_or_else(|| {
            let hash = hmac_sha256_hex("custom-provider-callback", &req.body);
            format!("evt-{}", hash.chars().take(32).collect::<String>())
        });
    let provider_message_id = string_field(&["provider_message_id", "message_id"]);
    let recipient = string_field(&["recipient", "to", "email", "phone"]);
    let recipients = obj
        .get("recipients")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(value_scalar_string)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let body = string_field(&["body", "text"]);
    let occurred_at = string_field(&["occurred_at", "timestamp", "ts"]);
    let error_code = string_field(&["error_code", "error", "code"]);
    let metadata = obj
        .get("metadata")
        .cloned()
        .or_else(|| obj.get("data").cloned())
        .unwrap_or_else(|| json!({}));
    Ok(vec![NormalizedEvent {
        provider_event_id,
        event_type: event_type.into(),
        provider_message_id,
        recipient,
        recipients,
        body,
        occurred_at,
        error_code,
        raw_type: Some(raw_type),
        metadata,
    }])
}

fn normalize_custom_event_type(raw: &str) -> &'static str {
    let lower = raw.trim().to_ascii_lowercase();
    match lower.as_str() {
        "delivered" | "delivery" => "delivered",
        "sent" | "send" => "sent",
        "accepted" | "accept" => "accepted",
        "queued" | "queue" => "queued",
        "opened" | "open" => "opened",
        "clicked" | "click" => "clicked",
        "bounced" | "bounce" | "hard_bounce" | "soft_bounce" => "bounced",
        "complained" | "complaint" | "spam" => "complained",
        "undelivered" => "undelivered",
        "failed" | "failure" | "error" | "rejected" | "declined" => "failed",
        "opt_out" | "unsubscribe" | "stop" => "opt_out",
        "opt_in" | "subscribe" | "start" => "opt_in",
        "subscription_confirmation" | "subscribe_confirmation" => "subscription_confirmation",
        _ => "unknown",
    }
}
