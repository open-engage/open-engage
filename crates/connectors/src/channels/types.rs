//! Provider-agnostic channel integration types and adapter contract.

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;

use chrono::{DateTime, Utc};
use open_engage_domain::ChannelKind;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::ProviderResponseCapture;

/// Where a provider manifest came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderSource {
    Builtin,
    Custom,
}

impl ProviderSource {
    pub fn as_str(&self) -> &'static str {
        match self {
            ProviderSource::Builtin => "builtin",
            ProviderSource::Custom => "custom",
        }
    }
}

/// Local-only logo metadata. `src` is an app-relative path; remote URLs are
/// never accepted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderLogo {
    pub key: String,
    pub src: String,
    pub alt: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dark: Option<String>,
}

/// One selectable option for a `select` setup/config field.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FieldOption {
    pub value: String,
    pub label: String,
}

/// A public or secret setup/config field descriptor.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FieldSpec {
    pub key: String,
    pub label: String,
    /// `text|secret|select|url|textarea|boolean|number|password`
    pub kind: String,
    #[serde(default)]
    pub required: bool,
    /// Secret fields are stored in encrypted credentials, never public config.
    #[serde(default)]
    pub secret: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub options: Vec<FieldOption>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub help: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placeholder: Option<String>,
}

impl FieldSpec {
    pub fn text(key: &str, label: &str, required: bool) -> Self {
        FieldSpec {
            key: key.into(),
            label: label.into(),
            kind: "text".into(),
            required,
            secret: false,
            default: None,
            options: Vec::new(),
            help: None,
            placeholder: None,
        }
    }

    pub fn secret(key: &str, label: &str, required: bool) -> Self {
        FieldSpec {
            key: key.into(),
            label: label.into(),
            kind: "secret".into(),
            required,
            secret: true,
            default: None,
            options: Vec::new(),
            help: None,
            placeholder: None,
        }
    }

    pub fn select(key: &str, label: &str, required: bool, default: &str, options: &[&str]) -> Self {
        FieldSpec {
            key: key.into(),
            label: label.into(),
            kind: "select".into(),
            required,
            secret: false,
            default: Some(Value::String(default.into())),
            options: options
                .iter()
                .map(|v| FieldOption {
                    value: (*v).into(),
                    label: (*v).into(),
                })
                .collect(),
            help: None,
            placeholder: None,
        }
    }
}

pub type SetupField = FieldSpec;

/// How (and whether) a non-destructive connection test can probe a provider.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum NonDestructiveTest {
    ApiProbe,
    ConfigOnly,
    #[default]
    Unsupported,
}

impl NonDestructiveTest {
    pub fn as_str(&self) -> &'static str {
        match self {
            NonDestructiveTest::ApiProbe => "api_probe",
            NonDestructiveTest::ConfigOnly => "config_only",
            NonDestructiveTest::Unsupported => "unsupported",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "api_probe" => Some(NonDestructiveTest::ApiProbe),
            "config_only" => Some(NonDestructiveTest::ConfigOnly),
            "unsupported" => Some(NonDestructiveTest::Unsupported),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ProviderCapabilities {
    pub direct_send: bool,
    pub event_webhook: bool,
    pub inbound_callbacks: bool,
    pub delivery_receipts: bool,
    pub opt_out_keywords: bool,
    pub token_refresh: bool,
    pub non_destructive_test: NonDestructiveTest,
    pub test_send: bool,
    pub attachments: bool,
    pub batch: bool,
    pub device_providers: Vec<String>,
    pub custom_request_mapping: bool,
    pub max_body_bytes: Option<usize>,
}

impl Default for ProviderCapabilities {
    fn default() -> Self {
        ProviderCapabilities {
            direct_send: false,
            event_webhook: false,
            inbound_callbacks: false,
            delivery_receipts: false,
            opt_out_keywords: false,
            token_refresh: false,
            non_destructive_test: NonDestructiveTest::Unsupported,
            test_send: false,
            attachments: false,
            batch: false,
            device_providers: Vec::new(),
            custom_request_mapping: false,
            max_body_bytes: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct OAuthStatus {
    pub supported: bool,
    pub configured: bool,
}

impl OAuthStatus {
    pub const UNSUPPORTED: OAuthStatus = OAuthStatus {
        supported: false,
        configured: false,
    };
}

/// Compiled builtin or workspace custom provider manifest.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProviderManifest {
    pub provider_key: String,
    pub channel: ChannelKind,
    pub name: String,
    pub provider_label: String,
    pub description: String,
    pub source: ProviderSource,
    pub logo: ProviderLogo,
    pub accent: String,
    pub short: String,
    pub auth_types: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oauth: Option<OAuthStatus>,
    #[serde(default)]
    pub setup_fields: Vec<FieldSpec>,
    #[serde(default)]
    pub config_schema: Vec<FieldSpec>,
    #[serde(default)]
    pub capabilities: ProviderCapabilities,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub docs_url: Option<String>,
    #[serde(default)]
    pub legacy: bool,
    #[serde(default)]
    pub deprecated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
}

/// Alias used by catalog/API surfaces.
pub type ProviderIntegration = ProviderManifest;

/// Per-connection adapter execution context. `credentials` are decrypted
/// server-side only and are redacted from `Debug`.
pub struct ProviderContext<'a> {
    pub client: &'a reqwest::Client,
    /// Bounded correlation headers for a durable delivery attempt.
    pub(crate) trace_headers: reqwest::header::HeaderMap,
    pub connection_id: Uuid,
    pub channel: ChannelKind,
    pub provider_key: &'a str,
    pub credentials: &'a Value,
    pub public_config: &'a Value,
    pub callback_base_url: String,
}

impl fmt::Debug for ProviderContext<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProviderContext")
            .field("connection_id", &self.connection_id)
            .field("channel", &self.channel)
            .field("provider_key", &self.provider_key)
            .field("credentials", &"<redacted>")
            .field("public_config", &self.public_config)
            .field("callback_base_url", &self.callback_base_url)
            .finish()
    }
}

impl<'a> ProviderContext<'a> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        client: &'a reqwest::Client,
        connection_id: Uuid,
        channel: ChannelKind,
        provider_key: &'a str,
        credentials: &'a Value,
        public_config: &'a Value,
        callback_base_url: impl Into<String>,
    ) -> Self {
        ProviderContext {
            client,
            trace_headers: reqwest::header::HeaderMap::new(),
            connection_id,
            channel,
            provider_key,
            credentials,
            public_config,
            callback_base_url: callback_base_url.into(),
        }
    }

    pub fn with_trace_headers(mut self, trace_headers: reqwest::header::HeaderMap) -> Self {
        self.trace_headers = trace_headers;
        self
    }

    /// Add request-scoped correlation headers without changing provider auth
    /// or other request headers.
    pub(crate) fn traced_request(
        &self,
        request: reqwest::RequestBuilder,
    ) -> reqwest::RequestBuilder {
        if self.trace_headers.is_empty() {
            request
        } else {
            request.headers(self.trace_headers.clone())
        }
    }
}

/// Normalized message passed to any channel provider adapter.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChannelMessage {
    pub message_id: String,
    pub to: String,
    #[serde(default)]
    pub from: Option<String>,
    #[serde(default)]
    pub subject: Option<String>,
    /// Plain-text body (email text part, SMS body, push body, template body).
    #[serde(default)]
    pub body: Option<String>,
    #[serde(default)]
    pub html: Option<String>,
    #[serde(default)]
    pub data: Value,
    #[serde(default)]
    pub locale: Option<String>,
    #[serde(default)]
    pub unsubscribe_url: Option<String>,
    #[serde(default)]
    pub tags: Vec<(String, String)>,
    #[serde(default)]
    pub status_callback: Option<String>,
}

impl ChannelMessage {
    pub fn text_body(&self) -> String {
        self.body.clone().unwrap_or_default()
    }
}

/// Successful provider acceptance.
#[derive(Debug, Clone, PartialEq)]
pub struct SendOutcome {
    pub provider_message_id: String,
    pub status_code: Option<u16>,
    pub response: Option<ProviderResponseCapture>,
    pub metadata: Value,
}

impl SendOutcome {
    pub fn accepted(provider_message_id: impl Into<String>) -> Self {
        SendOutcome {
            provider_message_id: provider_message_id.into(),
            status_code: None,
            response: None,
            metadata: Value::Null,
        }
    }
}

/// Result of a non-destructive connection test.
#[derive(Debug, Clone, PartialEq)]
pub struct TestOutcome {
    pub ok: bool,
    pub capability: NonDestructiveTest,
    pub detail: String,
    pub latency_ms: u64,
    pub checked_at: DateTime<Utc>,
    pub rotated_credentials: Option<CredentialRotation>,
}

impl TestOutcome {
    pub fn ok(capability: NonDestructiveTest, detail: impl Into<String>, latency_ms: u64) -> Self {
        TestOutcome {
            ok: true,
            capability,
            detail: detail.into(),
            latency_ms,
            checked_at: Utc::now(),
            rotated_credentials: None,
        }
    }
}

/// Rotated credential set returned by refresh/test hooks. Storage owns
/// encryption and secret-version bumps.
#[derive(Clone, PartialEq)]
pub struct CredentialRotation {
    pub credentials: Value,
    pub expires_at: Option<DateTime<Utc>>,
    pub scopes: Option<Vec<String>>,
    pub reason: Option<String>,
}

impl fmt::Debug for CredentialRotation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CredentialRotation")
            .field("credentials", &"<redacted>")
            .field("expires_at", &self.expires_at)
            .field("scopes", &self.scopes)
            .field("reason", &self.reason)
            .finish()
    }
}

/// Raw inbound provider callback before verification/parsing.
#[derive(Debug, Clone, Default)]
pub struct RawCallback {
    /// Header names may be any case; lookup is case-insensitive.
    pub headers: BTreeMap<String, String>,
    pub query: BTreeMap<String, String>,
    pub body: Vec<u8>,
    pub method: String,
    pub path: String,
    /// Full public callback URL used by providers that sign the URL (Twilio).
    pub url: String,
}

impl RawCallback {
    pub fn header(&self, name: &str) -> Option<&str> {
        if let Some(value) = self.headers.get(name) {
            return Some(value.as_str());
        }
        let lower = name.to_ascii_lowercase();
        if let Some(value) = self.headers.get(&lower) {
            return Some(value.as_str());
        }
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    pub fn body_str(&self) -> std::borrow::Cow<'_, str> {
        String::from_utf8_lossy(&self.body)
    }
}

/// Verification result; verification failures are returned as `Err`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallbackAuth {
    pub verified: bool,
    pub mechanism: String,
    pub detail: Option<String>,
}

impl CallbackAuth {
    pub fn verified(mechanism: impl Into<String>) -> Self {
        CallbackAuth {
            verified: true,
            mechanism: mechanism.into(),
            detail: None,
        }
    }
}

/// Provider-agnostic normalized event produced by callback parsers.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NormalizedEvent {
    pub provider_event_id: String,
    /// `delivered|bounced|complained|failed|undelivered|opened|clicked|sent|
    /// accepted|queued|opt_out|opt_in|subscription_confirmation|unknown`
    pub event_type: String,
    pub provider_message_id: Option<String>,
    pub recipient: Option<String>,
    /// All affected recipients (SES bounce/complaint can target several).
    #[serde(default)]
    pub recipients: Vec<String>,
    /// Inbound message text where relevant (SMS STOP/START keywords).
    #[serde(default)]
    pub body: Option<String>,
    #[serde(default)]
    pub occurred_at: Option<String>,
    #[serde(default)]
    pub error_code: Option<String>,
    #[serde(default)]
    pub raw_type: Option<String>,
    #[serde(default)]
    pub metadata: Value,
}

impl NormalizedEvent {
    pub fn is_opt_out(&self) -> bool {
        self.event_type == "opt_out"
    }

    pub fn is_opt_in(&self) -> bool {
        self.event_type == "opt_in"
    }
}

/// Central provider error taxonomy used by router/fallback logic.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum ProviderError {
    #[error("provider config: {0}")]
    Config(String),
    #[error("provider auth expired: {0}")]
    AuthExpired(String),
    #[error("provider retryable: {message}")]
    Retryable {
        retry_after: Option<u64>,
        message: String,
    },
    #[error("provider rate limited: {message}")]
    RateLimited {
        retry_after: Option<u64>,
        message: String,
    },
    #[error("provider permanent: {message}")]
    Permanent {
        reason: String,
        opt_out: bool,
        message: String,
    },
    #[error("provider ambiguous: {0}")]
    Ambiguous(String),
}

impl ProviderError {
    /// Only pre-accept config/auth/transient failures may trigger fallback.
    pub fn allows_fallback(&self) -> bool {
        matches!(
            self,
            ProviderError::Config(_)
                | ProviderError::AuthExpired(_)
                | ProviderError::Retryable { .. }
                | ProviderError::RateLimited { .. }
        )
    }

    pub fn is_pre_accept(&self) -> bool {
        self.allows_fallback()
    }

    pub fn retry_after(&self) -> Option<u64> {
        match self {
            ProviderError::RateLimited { retry_after, .. }
            | ProviderError::Retryable { retry_after, .. } => *retry_after,
            _ => None,
        }
    }

    /// Stable provider-agnostic reason/error code for delivery attempts.
    pub fn error_code(&self) -> &'static str {
        match self {
            ProviderError::Config(_) => "provider_config_invalid",
            ProviderError::AuthExpired(_) => "provider_auth_failed",
            ProviderError::Retryable { .. } => "provider_unavailable",
            ProviderError::RateLimited { .. } => "provider_rate_limited",
            ProviderError::Permanent {
                reason, opt_out, ..
            } if *opt_out || reason == "recipient_suppressed" => "recipient_suppressed",
            ProviderError::Permanent { reason, .. } if reason == "provider_failed" => {
                "provider_failed"
            }
            ProviderError::Permanent { .. } => "provider_rejected",
            ProviderError::Ambiguous(_) => "provider_ambiguous",
        }
    }

    pub fn permanent(reason: impl Into<String>, message: impl Into<String>) -> Self {
        ProviderError::Permanent {
            reason: reason.into(),
            opt_out: false,
            message: message.into(),
        }
    }

    pub fn config(message: impl Into<String>) -> Self {
        ProviderError::Config(message.into())
    }

    pub fn retryable(message: impl Into<String>, retry_after: Option<u64>) -> Self {
        ProviderError::Retryable {
            retry_after,
            message: message.into(),
        }
    }

    pub fn rate_limited(message: impl Into<String>, retry_after: Option<u64>) -> Self {
        ProviderError::RateLimited {
            retry_after,
            message: message.into(),
        }
    }

    pub fn auth_expired(message: impl Into<String>) -> Self {
        ProviderError::AuthExpired(message.into())
    }

    pub fn ambiguous(message: impl Into<String>) -> Self {
        ProviderError::Ambiguous(message.into())
    }
}

/// Classify an HTTP failure into the shared taxonomy. `auth_failure` marks
/// credential-level 401/403 responses for custom providers.
pub fn classify_http_status(
    status: u16,
    retry_after: Option<u64>,
    message: String,
    auth_failure: bool,
) -> ProviderError {
    if status == 429 {
        return ProviderError::RateLimited {
            retry_after,
            message,
        };
    }
    if status == 408 || status == 425 || (500..=599).contains(&status) {
        return ProviderError::Retryable {
            retry_after,
            message,
        };
    }
    if auth_failure && (status == 401 || status == 403) {
        return ProviderError::AuthExpired(message);
    }
    ProviderError::Permanent {
        reason: "provider_rejected".into(),
        opt_out: false,
        message,
    }
}

/// Convert a persisted custom-provider capabilities blob into typed flags.
pub fn capabilities_from_value(value: &Value) -> ProviderCapabilities {
    if value.is_null() {
        return ProviderCapabilities::default();
    }
    serde_json::from_value(value.clone()).unwrap_or_default()
}

/// Generic reason payload for unsupported adapter operations.
pub fn unsupported_capability(operation: &str) -> ProviderError {
    ProviderError::Permanent {
        reason: "provider_unsupported_capability".into(),
        opt_out: false,
        message: format!("provider does not support {operation}"),
    }
}

/// A closure-based adapter future helper for wrapper implementations.
pub type BoxAdapterFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The provider-oriented adapter contract (research 05 §3.3). `verify_callback`
/// is async (boxed) so SES can fetch/verify SNS certs with the shared client.
pub trait ChannelProviderAdapter: Send + Sync {
    fn manifest(&self) -> ProviderManifest;

    fn validate_config(&self, public: &Value, credentials: &Value) -> Result<(), ProviderError>;

    fn test_connection<'a>(
        &'a self,
        ctx: &'a ProviderContext<'a>,
    ) -> BoxAdapterFuture<'a, Result<TestOutcome, ProviderError>>;

    fn send<'a>(
        &'a self,
        ctx: &'a ProviderContext<'a>,
        msg: &'a ChannelMessage,
    ) -> BoxAdapterFuture<'a, Result<SendOutcome, ProviderError>>;

    fn refresh_credentials<'a>(
        &'a self,
        ctx: &'a mut ProviderContext<'a>,
    ) -> BoxAdapterFuture<'a, Result<Option<CredentialRotation>, ProviderError>> {
        let _ = ctx;
        Box::pin(async { Ok(None) })
    }

    fn verify_callback<'a>(
        &'a self,
        ctx: &'a ProviderContext<'a>,
        req: &'a RawCallback,
    ) -> BoxAdapterFuture<'a, Result<CallbackAuth, ProviderError>>;

    fn parse_callback(
        &self,
        ctx: &ProviderContext<'_>,
        req: &RawCallback,
    ) -> Result<Vec<NormalizedEvent>, ProviderError>;
}

/// Convenience JSON helper for an empty event metadata object.
pub fn empty_metadata() -> Value {
    json!({})
}
