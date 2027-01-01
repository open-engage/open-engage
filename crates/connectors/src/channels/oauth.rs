//! Generic channel-provider OAuth helpers: HMAC-signed short-lived state,
//! authorize URL construction, authorization-code exchange, refresh, and
//! token-to-credential mapping. No provider is enabled for OAuth in W2;
//! official adapters/manifests opt in when they support it.

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use chrono::{DateTime, Duration, Utc};
use open_engage_domain::ChannelKind;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use crate::webhooks::constant_time_eq_pub;

use super::credentials::redact_text;
use super::http::{read_bounded_body, retry_after_from_headers, truncate_error_text};
use super::types::{CredentialRotation, OAuthStatus, ProviderError};

pub const OAUTH_STATE_TTL_SECS: i64 = 600;

/// Signed OAuth state payload. Expiry is unix seconds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OAuthState {
    pub provider_key: String,
    pub channel: ChannelKind,
    pub actor_id: String,
    pub nonce: String,
    pub exp: i64,
}

impl OAuthState {
    pub fn new(
        provider_key: impl Into<String>,
        channel: ChannelKind,
        actor_id: impl Into<String>,
        now_ts: i64,
        ttl_secs: i64,
    ) -> Self {
        OAuthState {
            provider_key: provider_key.into(),
            channel,
            actor_id: actor_id.into(),
            nonce: uuid::Uuid::new_v4().simple().to_string(),
            exp: now_ts.saturating_add(ttl_secs.max(1)),
        }
    }

    pub fn is_expired(&self, now_ts: i64) -> bool {
        self.exp < now_ts
    }
}

fn state_error(message: &str) -> ProviderError {
    ProviderError::Permanent {
        reason: "oauth_state_invalid".into(),
        opt_out: false,
        message: message.to_string(),
    }
}

fn hmac_sha256_bytes(secret: &[u8], msg: &[u8]) -> Result<[u8; 32], ProviderError> {
    use hmac::{Hmac, KeyInit, Mac};
    use sha2::Sha256;
    let mut mac = Hmac::<Sha256>::new_from_slice(secret)
        .map_err(|_| ProviderError::config("invalid OAuth state signing key"))?;
    mac.update(msg);
    let bytes = mac.finalize().into_bytes();
    let mut out = [0u8; 32];
    out.copy_from_slice(&bytes);
    Ok(out)
}

/// Sign state as `base64url(json).base64url(hmac-sha256)`.
pub fn sign_oauth_state(secret: &[u8], state: &OAuthState) -> Result<String, ProviderError> {
    let payload = serde_json::to_vec(state)
        .map_err(|e| ProviderError::config(format!("OAuth state encoding failed: {e}")))?;
    let mac = hmac_sha256_bytes(secret, &payload)?;
    Ok(format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(&payload),
        URL_SAFE_NO_PAD.encode(mac)
    ))
}

/// Create and sign a fresh state token for an OAuth start request.
pub fn create_oauth_state(
    secret: &[u8],
    provider_key: &str,
    channel: ChannelKind,
    actor_id: &str,
    now_ts: i64,
) -> Result<(String, OAuthState), ProviderError> {
    if actor_id.trim().is_empty() {
        return Err(ProviderError::config(
            "actor_id is required for OAuth state",
        ));
    }
    let state = OAuthState::new(
        provider_key,
        channel,
        actor_id,
        now_ts,
        OAUTH_STATE_TTL_SECS,
    );
    let token = sign_oauth_state(secret, &state)?;
    Ok((token, state))
}

/// Verify signature, shape and expiry. Any tamper/expiry/shape failure yields
/// `Permanent { reason: "oauth_state_invalid" }`.
pub fn verify_oauth_state(
    secret: &[u8],
    token: &str,
    now_ts: i64,
) -> Result<OAuthState, ProviderError> {
    let mut parts = token.split('.');
    let (Some(payload_part), Some(mac_part), None) = (parts.next(), parts.next(), parts.next())
    else {
        return Err(state_error("OAuth state format is invalid"));
    };
    if payload_part.is_empty() || mac_part.is_empty() {
        return Err(state_error("OAuth state format is invalid"));
    }
    let payload = URL_SAFE_NO_PAD
        .decode(payload_part)
        .map_err(|_| state_error("OAuth state payload is invalid"))?;
    let received_mac = URL_SAFE_NO_PAD
        .decode(mac_part)
        .map_err(|_| state_error("OAuth state signature is invalid"))?;
    let expected_mac = hmac_sha256_bytes(secret, &payload)?;
    if !constant_time_eq_pub(&expected_mac, &received_mac) {
        return Err(state_error("OAuth state signature verification failed"));
    }
    let state: OAuthState = serde_json::from_slice(&payload)
        .map_err(|_| state_error("OAuth state payload is invalid"))?;
    if state.provider_key.trim().is_empty()
        || state.actor_id.trim().is_empty()
        || state.nonce.trim().is_empty()
    {
        return Err(state_error("OAuth state is missing required fields"));
    }
    if state.is_expired(now_ts) {
        return Err(state_error("OAuth state has expired"));
    }
    Ok(state)
}

// ---------------------------------------------------------------------------
// App credentials / authorize URL
// ---------------------------------------------------------------------------

#[derive(Clone, PartialEq, Eq)]
pub struct OAuthAppConfig {
    pub client_id: String,
    pub client_secret: String,
}

impl std::fmt::Debug for OAuthAppConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OAuthAppConfig")
            .field("client_id", &self.client_id)
            .field("client_secret", &"<redacted>")
            .finish()
    }
}

fn env_nonempty(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

/// Deployment-env OAuth app client pair (channel OAuth app credentials stay
/// operator config, not workspace settings).
pub fn oauth_app_config_from_env(id_key: &str, secret_key: &str) -> Option<OAuthAppConfig> {
    let client_id = env_nonempty(id_key)?;
    let client_secret = env_nonempty(secret_key)?;
    Some(OAuthAppConfig {
        client_id,
        client_secret,
    })
}

pub fn oauth_app_configured_from_env(id_key: &str, secret_key: &str) -> bool {
    oauth_app_config_from_env(id_key, secret_key).is_some()
}

/// Manifest/catalog OAuth status: server app configured only when supported.
pub fn oauth_status_for_manifest(supported: bool, app_configured: bool) -> OAuthStatus {
    OAuthStatus {
        supported,
        configured: supported && app_configured,
    }
}

/// Build an authorize URL from a base endpoint, preserving any existing query
/// parameters and appending standard OAuth parameters.
pub fn build_authorize_url(
    authorize_url: &str,
    client_id: &str,
    redirect_uri: &str,
    state: &str,
    scopes: &[String],
    extra_params: &[(&str, &str)],
) -> Result<String, ProviderError> {
    let mut url = reqwest::Url::parse(authorize_url)
        .map_err(|_| ProviderError::config("invalid OAuth authorize URL"))?;
    if url.scheme() != "https" {
        return Err(ProviderError::config("OAuth authorize URL must use https"));
    }
    {
        let mut query = url.query_pairs_mut();
        query.append_pair("client_id", client_id);
        query.append_pair("redirect_uri", redirect_uri);
        query.append_pair("response_type", "code");
        query.append_pair("state", state);
        if !scopes.is_empty() {
            query.append_pair("scope", &scopes.join(" "));
        }
        for (key, value) in extra_params {
            query.append_pair(key, value);
        }
    }
    Ok(url.to_string())
}

// ---------------------------------------------------------------------------
// Token endpoint requests
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct OAuthTokenEndpoint {
    pub token_url: String,
    pub client_id: String,
    pub client_secret: String,
}

impl OAuthTokenEndpoint {
    pub fn new(token_url: impl Into<String>, app: &OAuthAppConfig) -> Self {
        OAuthTokenEndpoint {
            token_url: token_url.into(),
            client_id: app.client_id.clone(),
            client_secret: app.client_secret.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OAuthTokens {
    pub access_token: String,
    pub refresh_token: Option<String>,
    pub expires_at: Option<DateTime<Utc>>,
    pub scopes: Option<Vec<String>>,
    pub token_type: Option<String>,
}

fn form_encode(pairs: &[(&str, &str)]) -> Vec<u8> {
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    for (key, value) in pairs {
        serializer.append_pair(key, value);
    }
    serializer.finish().into_bytes()
}

fn token_request_error(status: u16, body: &str, secrets: &[String]) -> ProviderError {
    let safe = truncate_error_text(&redact_text(body, secrets), 300);
    let lower = safe.to_ascii_lowercase();
    if lower.contains("invalid_grant") || lower.contains("invalid_client") {
        return ProviderError::AuthExpired(format!(
            "OAuth token endpoint rejected credentials: {safe}"
        ));
    }
    match status {
        400 | 401 | 403 | 404 => {
            ProviderError::AuthExpired(format!("OAuth token endpoint returned {status}: {safe}"))
        }
        429 => {
            ProviderError::rate_limited(format!("OAuth token endpoint returned 429: {safe}"), None)
        }
        _ => ProviderError::retryable(
            format!("OAuth token endpoint returned {status}: {safe}"),
            None,
        ),
    }
}

fn parse_token_response(response: &Value) -> Result<OAuthTokens, ProviderError> {
    let access_token = response
        .get("access_token")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ProviderError::Permanent {
            reason: "oauth_exchange_failed".into(),
            opt_out: false,
            message: "OAuth token response is missing access_token".into(),
        })?
        .to_string();
    let refresh_token = response
        .get("refresh_token")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let expires_in = response.get("expires_in").and_then(|v| {
        v.as_i64()
            .or_else(|| v.as_str().and_then(|s| s.trim().parse().ok()))
    });
    let expires_at = expires_in
        .filter(|secs| *secs > 0)
        .and_then(|secs| Utc::now().checked_add_signed(Duration::seconds(secs)));
    let scopes = response
        .get("scope")
        .and_then(Value::as_str)
        .map(|s| {
            s.split_whitespace()
                .filter(|p| !p.is_empty())
                .map(str::to_string)
                .collect::<Vec<_>>()
        })
        .filter(|v| !v.is_empty());
    let token_type = response
        .get("token_type")
        .and_then(Value::as_str)
        .map(str::to_string);
    Ok(OAuthTokens {
        access_token,
        refresh_token,
        expires_at,
        scopes,
        token_type,
    })
}

async fn token_request(
    client: &reqwest::Client,
    endpoint: &OAuthTokenEndpoint,
    pairs: &[(&str, &str)],
    secrets: &[String],
) -> Result<OAuthTokens, ProviderError> {
    let body = form_encode(pairs);
    let response = client
        .post(&endpoint.token_url)
        .header(
            reqwest::header::CONTENT_TYPE,
            "application/x-www-form-urlencoded",
        )
        .header(reqwest::header::ACCEPT, "application/json")
        .body(body)
        .send()
        .await
        .map_err(|e| {
            let safe =
                truncate_error_text(&redact_text(&e.without_url().to_string(), secrets), 300);
            ProviderError::retryable(format!("OAuth token request failed: {safe}"), None)
        })?;
    let status = response.status().as_u16();
    let retry_after = retry_after_from_headers(response.headers());
    let (body, _) = read_bounded_body(response, 64 * 1024).await?;
    let text = String::from_utf8_lossy(&body);
    if !(200..300).contains(&status) {
        let mut err = token_request_error(status, &text, secrets);
        if let ProviderError::RateLimited {
            message,
            retry_after: None,
        } = err
        {
            err = ProviderError::rate_limited(message, retry_after);
        }
        return Err(err);
    }
    let parsed: Value = serde_json::from_slice(&body).map_err(|_| ProviderError::Permanent {
        reason: "oauth_exchange_failed".into(),
        opt_out: false,
        message: "OAuth token response is not valid JSON".into(),
    })?;
    parse_token_response(&parsed)
}

/// Exchange an authorization code at the token endpoint.
pub async fn exchange_authorization_code(
    client: &reqwest::Client,
    endpoint: &OAuthTokenEndpoint,
    code: &str,
    redirect_uri: &str,
) -> Result<OAuthTokens, ProviderError> {
    if code.trim().is_empty() {
        return Err(ProviderError::config("OAuth authorization code is empty"));
    }
    let secrets = vec![endpoint.client_secret.clone(), code.to_string()];
    token_request(
        client,
        endpoint,
        &[
            ("grant_type", "authorization_code"),
            ("code", code),
            ("client_id", &endpoint.client_id),
            ("client_secret", &endpoint.client_secret),
            ("redirect_uri", redirect_uri),
        ],
        &secrets,
    )
    .await
}

/// Refresh an expired access token using a refresh token.
pub async fn refresh_access_token(
    client: &reqwest::Client,
    endpoint: &OAuthTokenEndpoint,
    refresh_token: &str,
) -> Result<OAuthTokens, ProviderError> {
    if refresh_token.trim().is_empty() {
        return Err(ProviderError::config("OAuth refresh token is empty"));
    }
    let secrets = vec![endpoint.client_secret.clone(), refresh_token.to_string()];
    token_request(
        client,
        endpoint,
        &[
            ("grant_type", "refresh_token"),
            ("refresh_token", refresh_token),
            ("client_id", &endpoint.client_id),
            ("client_secret", &endpoint.client_secret),
        ],
        &secrets,
    )
    .await
}

// ---------------------------------------------------------------------------
// Token <-> credential mapping
// ---------------------------------------------------------------------------

/// Merge OAuth token credentials over an existing credential object. A
/// refresh response without a new refresh_token preserves the existing one.
pub fn apply_oauth_tokens(existing: &Value, tokens: &OAuthTokens) -> Value {
    let mut merged = existing.as_object().cloned().unwrap_or_else(Map::new);
    merged.insert("access_token".into(), json!(tokens.access_token));
    if let Some(refresh) = &tokens.refresh_token {
        merged.insert("refresh_token".into(), json!(refresh));
    }
    if let Some(expires_at) = tokens.expires_at {
        merged.insert("expires_at".into(), json!(expires_at.to_rfc3339()));
    }
    if let Some(scopes) = &tokens.scopes {
        merged.insert("scopes".into(), json!(scopes));
    }
    if let Some(token_type) = &tokens.token_type {
        merged.insert("token_type".into(), json!(token_type));
    }
    Value::Object(merged)
}

/// Rotation payload for storage to encrypt and persist.
pub fn tokens_to_rotation(
    existing: &Value,
    tokens: &OAuthTokens,
    reason: &str,
) -> CredentialRotation {
    let credentials = apply_oauth_tokens(existing, tokens);
    CredentialRotation {
        credentials,
        expires_at: tokens.expires_at,
        scopes: tokens.scopes.clone(),
        reason: Some(reason.to_string()),
    }
}
