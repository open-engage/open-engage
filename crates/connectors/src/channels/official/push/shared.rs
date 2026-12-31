//! Shared push-adapter helpers: JWT signing (RS256/ES256), PKCS#8 PEM decoding,
//! per-connection async token cache with single-flight refresh, endpoint guard,
//! bounded response capture and secret redaction.

use std::collections::HashMap;
use std::future::{poll_fn, Future};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::Poll;
use std::time::{Duration, Instant};

use base64::Engine;
use chrono::Utc;
use ring::rand::SystemRandom;
use ring::signature::{self, EcdsaKeyPair, RsaKeyPair};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use crate::channels::credentials::{redact_text, secret_strings_in};
use crate::channels::http::{
    read_bounded_body, retry_after_from_headers, truncate_error_text, validate_provider_url,
};
use crate::channels::types::{ChannelMessage, FieldSpec, ProviderError, ProviderLogo};
use crate::webhooks::{DnsResolver, SsrfPolicy, SystemResolver};
use crate::ProviderResponseCapture as Capture;

pub const B64URL: base64::engine::general_purpose::GeneralPurpose =
    base64::engine::general_purpose::URL_SAFE_NO_PAD;

pub fn b64url(data: &[u8]) -> String {
    B64URL.encode(data)
}

pub fn logo(key: &str, alt: &str, background: Option<&str>) -> ProviderLogo {
    ProviderLogo {
        key: key.into(),
        src: format!("/provider-logos/{key}.svg"),
        alt: alt.into(),
        background: background.map(str::to_string),
        dark: None,
    }
}

#[allow(clippy::too_many_arguments)]
pub fn field(
    key: &str,
    label: &str,
    kind: &str,
    required: bool,
    default: Option<Value>,
    options: &[&str],
    help: Option<&str>,
) -> FieldSpec {
    FieldSpec {
        key: key.into(),
        label: label.into(),
        kind: kind.into(),
        required,
        secret: kind == "secret" || kind == "password",
        default,
        options: options
            .iter()
            .map(|o| crate::channels::types::FieldOption {
                value: (*o).into(),
                label: (*o).into(),
            })
            .collect(),
        help: help.map(str::to_string),
        placeholder: None,
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn require_object(value: &Value, label: &str) -> Result<(), ProviderError> {
    if value.is_null() || value.is_object() {
        Ok(())
    } else {
        Err(ProviderError::config(format!(
            "{label} must be a JSON object"
        )))
    }
}

pub fn require_objects(public: &Value, credentials: &Value) -> Result<(), ProviderError> {
    require_object(public, "public_config")?;
    require_object(credentials, "credentials")
}

pub fn validate_path_segment(value: &str, label: &str) -> Result<(), ProviderError> {
    let valid = !value.is_empty()
        && value.len() <= 256
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'));
    if valid {
        Ok(())
    } else {
        Err(ProviderError::config(format!(
            "{label} contains unsupported characters"
        )))
    }
}

pub fn validate_header_name(value: &str) -> Result<(), ProviderError> {
    let valid = !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'));
    if valid {
        Ok(())
    } else {
        Err(ProviderError::config("event stream header name is invalid"))
    }
}

pub fn parse_bool(value: Option<&Value>) -> bool {
    match value {
        Some(Value::Bool(v)) => *v,
        Some(Value::String(s)) => {
            matches!(s.trim().to_ascii_lowercase().as_str(), "true" | "1" | "yes")
        }
        _ => false,
    }
}

pub fn secret_list(credentials: &Value, extra: &[&str]) -> Vec<String> {
    let mut secrets = secret_strings_in(credentials);
    for value in extra {
        let trimmed = value.trim();
        if trimmed.len() >= 3 {
            secrets.push(trimmed.to_string());
        }
    }
    secrets.sort();
    secrets.dedup();
    secrets
}

pub fn safe_detail(text: &str, secrets: &[String]) -> String {
    truncate_error_text(&redact_text(text, secrets), 300)
}

// ---------------------------------------------------------------------------
// Push message helpers
// ---------------------------------------------------------------------------

pub fn push_title(msg: &ChannelMessage) -> Option<String> {
    msg.subject
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

pub fn push_body(msg: &ChannelMessage) -> Option<String> {
    msg.body
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

pub fn data_string(data: &Value, key: &str) -> Option<String> {
    data.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

pub fn data_badge(data: &Value) -> Option<Value> {
    match data.get("badge") {
        Some(Value::Number(n)) => Some(Value::Number(n.clone())),
        Some(Value::String(s)) if !s.trim().is_empty() => Some(Value::String(s.clone())),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// PKCS#8 PEM / JWT signing (ring)
// ---------------------------------------------------------------------------

pub fn pem_pkcs8_bytes(pem: &str) -> Result<Vec<u8>, ProviderError> {
    let begin = "-----BEGIN PRIVATE KEY-----";
    let end = "-----END PRIVATE KEY-----";
    let start = pem
        .find(begin)
        .ok_or_else(|| ProviderError::config("private_key must be a PKCS#8 PEM private key"))?;
    let rest = &pem[start + begin.len()..];
    let finish = rest
        .find(end)
        .ok_or_else(|| ProviderError::config("private_key must be a PKCS#8 PEM private key"))?;
    let body: String = rest[..finish]
        .chars()
        .filter(|c| !c.is_whitespace())
        .collect();
    if body.is_empty() {
        return Err(ProviderError::config(
            "private_key PEM body must not be empty",
        ));
    }
    base64::engine::general_purpose::STANDARD
        .decode(body.as_bytes())
        .map_err(|_| ProviderError::config("private_key PEM is not valid base64"))
}

pub fn validate_rsa_key(pem: &str) -> Result<(), ProviderError> {
    let der = pem_pkcs8_bytes(pem)?;
    RsaKeyPair::from_pkcs8(&der)
        .map(|_| ())
        .map_err(|_| ProviderError::config("private_key is not a valid RSA PKCS#8 key"))
}

pub fn validate_ec_key(pem: &str) -> Result<(), ProviderError> {
    let der = pem_pkcs8_bytes(pem)?;
    let rng = SystemRandom::new();
    EcdsaKeyPair::from_pkcs8(&signature::ECDSA_P256_SHA256_FIXED_SIGNING, &der, &rng)
        .map(|_| ())
        .map_err(|_| ProviderError::config("private_key is not a valid P-256 PKCS#8 key"))
}

fn signing_input(header: &Value, claims: &Value) -> Result<String, ProviderError> {
    let header_json = serde_json::to_vec(header)
        .map_err(|_| ProviderError::config("failed to encode JWT header"))?;
    let claims_json = serde_json::to_vec(claims)
        .map_err(|_| ProviderError::config("failed to encode JWT claims"))?;
    Ok(format!("{}.{}", b64url(&header_json), b64url(&claims_json)))
}

pub fn sign_rs256_jwt(
    pem: &str,
    key_id: Option<&str>,
    claims: &Value,
) -> Result<String, ProviderError> {
    let mut header = Map::new();
    header.insert("alg".into(), json!("RS256"));
    header.insert("typ".into(), json!("JWT"));
    if let Some(kid) = key_id.filter(|k| !k.trim().is_empty()) {
        header.insert("kid".into(), json!(kid));
    }
    let input = signing_input(&Value::Object(header), claims)?;
    let der = pem_pkcs8_bytes(pem)?;
    let key = RsaKeyPair::from_pkcs8(&der)
        .map_err(|_| ProviderError::config("private_key is not a valid RSA PKCS#8 key"))?;
    let rng = SystemRandom::new();
    let mut signature = vec![0u8; key.public().modulus_len()];
    key.sign(
        &signature::RSA_PKCS1_SHA256,
        &rng,
        input.as_bytes(),
        &mut signature,
    )
    .map_err(|_| ProviderError::config("failed to sign RS256 JWT assertion"))?;
    Ok(format!("{input}.{}", b64url(&signature)))
}

pub fn sign_es256_jwt(pem: &str, key_id: &str, claims: &Value) -> Result<String, ProviderError> {
    let header = json!({"alg": "ES256", "kid": key_id});
    let input = signing_input(&header, claims)?;
    let der = pem_pkcs8_bytes(pem)?;
    let rng = SystemRandom::new();
    let key = EcdsaKeyPair::from_pkcs8(&signature::ECDSA_P256_SHA256_FIXED_SIGNING, &der, &rng)
        .map_err(|_| ProviderError::config("private_key is not a valid P-256 PKCS#8 key"))?;
    let signature = key
        .sign(&rng, input.as_bytes())
        .map_err(|_| ProviderError::config("failed to sign ES256 JWT"))?;
    Ok(format!("{input}.{}", b64url(signature.as_ref())))
}

pub fn now_unix() -> i64 {
    Utc::now().timestamp()
}

// ---------------------------------------------------------------------------
// Endpoint URL guard (shared SSRF policy for explicit overrides)
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub struct EndpointGuard {
    policy: SsrfPolicy,
    resolver: Arc<dyn DnsResolver>,
}

impl Default for EndpointGuard {
    fn default() -> Self {
        EndpointGuard {
            policy: SsrfPolicy::from_env(),
            resolver: Arc::new(SystemResolver),
        }
    }
}

impl EndpointGuard {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_policy(policy: SsrfPolicy) -> Self {
        EndpointGuard {
            policy,
            resolver: Arc::new(SystemResolver),
        }
    }

    /// Trusted official endpoints skip DNS; any other value is validated with
    /// the shared SSRF policy and pinned-client-compatible URL checks.
    pub fn validate_or_trusted(
        &self,
        raw: &str,
        trusted: &[&str],
    ) -> Result<String, ProviderError> {
        let trimmed = raw.trim().trim_end_matches('/');
        for trusted_url in trusted {
            if trimmed.eq_ignore_ascii_case(trusted_url) {
                return Ok((*trusted_url).to_string());
            }
        }
        let vetted = validate_provider_url(trimmed, &self.policy, self.resolver.as_ref())?;
        Ok(vetted.url.to_string().trim_end_matches('/').to_string())
    }
}

pub fn join_url(base: &str, suffix: &str) -> String {
    format!("{}{}", base.trim_end_matches('/'), suffix)
}

// ---------------------------------------------------------------------------
// HTTP response helpers
// ---------------------------------------------------------------------------

pub struct RawResponse {
    pub status: u16,
    pub headers: reqwest::header::HeaderMap,
    pub body: Vec<u8>,
}

pub async fn read_response(
    response: reqwest::Response,
    max_bytes: usize,
) -> Result<RawResponse, ProviderError> {
    let status = response.status().as_u16();
    let headers = response.headers().clone();
    let (body, _truncated) = read_bounded_body(response, max_bytes).await?;
    Ok(RawResponse {
        status,
        headers,
        body,
    })
}

pub fn capture_safe(
    status: u16,
    headers: &reqwest::header::HeaderMap,
    body: &str,
    secrets: &[String],
) -> Capture {
    let safe_body = redact_text(body, secrets);
    let mut capture = crate::capture_response(status, headers, &safe_body);
    capture.body = safe_body.chars().take(4096).collect();
    capture.truncated = body.chars().count() > 4096;
    capture
}

pub fn retry_after(headers: &reqwest::header::HeaderMap) -> Option<u64> {
    retry_after_from_headers(headers)
}

/// Transport failure while sending a message: connection failures happen
/// before write (retryable); other failures may occur after write (ambiguous).
pub fn send_transport_error(
    label: &str,
    error: reqwest::Error,
    secrets: &[String],
) -> ProviderError {
    let before_write = error.is_connect() || error.is_builder();
    let safe = safe_detail(&error.without_url().to_string(), secrets);
    if before_write {
        ProviderError::retryable(format!("{label} connection failed: {safe}"), None)
    } else {
        ProviderError::ambiguous(format!("{label} transport error: {safe}"))
    }
}

/// Transport failure for a probe/token exchange that never sends a message.
pub fn pre_accept_transport_error(
    label: &str,
    error: reqwest::Error,
    secrets: &[String],
) -> ProviderError {
    let safe = safe_detail(&error.without_url().to_string(), secrets);
    ProviderError::retryable(format!("{label} failed: {safe}"), None)
}

pub fn device_invalid(message: impl Into<String>) -> ProviderError {
    ProviderError::Permanent {
        reason: "invalid_device_token".into(),
        opt_out: false,
        message: message.into(),
    }
}

pub fn payload_too_large(message: impl Into<String>) -> ProviderError {
    ProviderError::Permanent {
        reason: "payload_too_large".into(),
        opt_out: false,
        message: message.into(),
    }
}

// ---------------------------------------------------------------------------
// Per-connection async token cache with single-flight refresh
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub struct CachedToken {
    pub token: String,
    pub ttl: Duration,
}

struct CachedEntry {
    token: String,
    expires_at: Instant,
}

#[derive(Default)]
struct Gate {
    in_flight: std::collections::HashSet<String>,
    waiters: HashMap<String, Vec<std::task::Waker>>,
}

pub struct AsyncTokenCache {
    entries: Mutex<HashMap<String, CachedEntry>>,
    gate: Mutex<Gate>,
}

impl Default for AsyncTokenCache {
    fn default() -> Self {
        Self::new()
    }
}

impl AsyncTokenCache {
    pub fn new() -> Self {
        AsyncTokenCache {
            entries: Mutex::new(HashMap::new()),
            gate: Mutex::new(Gate::default()),
        }
    }

    fn peek(&self, key: &str) -> Option<String> {
        let now = Instant::now();
        let mut entries = lock(&self.entries);
        match entries.get(key) {
            Some(entry) if entry.expires_at > now => Some(entry.token.clone()),
            Some(_) => {
                entries.remove(key);
                None
            }
            None => None,
        }
    }

    fn store(&self, key: &str, cached: &CachedToken) {
        let expires_at = Instant::now() + cached.ttl;
        let mut entries = lock(&self.entries);
        if entries.len() >= 512 {
            let now = Instant::now();
            entries.retain(|_, entry| entry.expires_at > now);
        }
        entries.insert(
            key.to_string(),
            CachedEntry {
                token: cached.token.clone(),
                expires_at,
            },
        );
    }

    pub fn invalidate(&self, key: &str) {
        lock(&self.entries).remove(key);
    }

    /// Return a cached token or run `fetch` once for all concurrent callers.
    /// Waiters re-check the cache after the leader completes and become the
    /// leader themselves if the refresh failed.
    pub async fn get_or_fetch<F, Fut>(&self, key: &str, fetch: F) -> Result<String, ProviderError>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<CachedToken, ProviderError>>,
    {
        loop {
            if let Some(token) = self.peek(key) {
                return Ok(token);
            }
            let leader = {
                let mut gate = lock(&self.gate);
                gate.in_flight.insert(key.to_string())
            };
            if leader {
                let result = fetch().await;
                if let Ok(cached) = &result {
                    self.store(key, cached);
                }
                let waiters = {
                    let mut gate = lock(&self.gate);
                    gate.in_flight.remove(key);
                    gate.waiters.remove(key).unwrap_or_default()
                };
                for waker in waiters {
                    waker.wake();
                }
                return result.map(|cached| cached.token);
            }
            let cache = self;
            poll_fn(|cx| {
                let mut gate = lock(&cache.gate);
                if !gate.in_flight.contains(key) {
                    return Poll::Ready(());
                }
                let waiters = gate.waiters.entry(key.to_string()).or_default();
                if !waiters.iter().any(|waker| waker.will_wake(cx.waker())) {
                    waiters.push(cx.waker().clone());
                }
                Poll::Pending
            })
            .await;
        }
    }
}

/// Stable non-reversible cache key from connection id and credential material.
pub fn fingerprint(parts: &[&str]) -> String {
    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update((part.len() as u64).to_le_bytes());
        hasher.update(part.as_bytes());
    }
    hex::encode(hasher.finalize())
}
