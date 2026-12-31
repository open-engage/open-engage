//! Shared HTTP client construction, SSRF validation/pinning, bounded response
//! reads, and redaction helpers for channel adapters.

use std::net::SocketAddr;
use std::time::Duration;

use reqwest::header::HeaderMap;

use crate::webhooks::{validate_url, DnsResolver, SsrfPolicy, VettedUrl};

use super::types::ProviderError;

pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
pub const DEFAULT_MAX_RESPONSE_BYTES: usize = 65_536;

/// Shared no-redirect/no-proxy client builder.
pub fn shared_client_builder(timeout: Duration) -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(timeout)
        .connect_timeout(DEFAULT_CONNECT_TIMEOUT)
}

/// Shared provider HTTP client: no redirects, no proxy, bounded timeout.
pub fn shared_client() -> Result<reqwest::Client, ProviderError> {
    shared_client_builder(DEFAULT_TIMEOUT)
        .build()
        .map_err(|e| ProviderError::config(format!("failed to build HTTP client: {e}")))
}

pub fn shared_client_with_timeout(timeout: Duration) -> Result<reqwest::Client, ProviderError> {
    shared_client_builder(timeout)
        .build()
        .map_err(|e| ProviderError::config(format!("failed to build HTTP client: {e}")))
}

fn map_ssrf_reason(raw_reason: &str) -> ProviderError {
    let reason = match raw_reason {
        "scheme_not_allowed" | "userinfo_not_allowed" | "port_not_allowed" => {
            "invalid_endpoint_url"
        }
        _ => "ssrf_blocked",
    };
    ProviderError::Permanent {
        reason: reason.into(),
        opt_out: false,
        message: format!("provider endpoint rejected: {raw_reason}"),
    }
}

/// Validate a provider endpoint URL with the shared SSRF policy. HTTPS is
/// required unless the policy's explicit local-dev loopback exception applies.
pub fn validate_provider_url(
    raw: &str,
    policy: &SsrfPolicy,
    resolver: &dyn DnsResolver,
) -> Result<VettedUrl, ProviderError> {
    validate_url(raw, policy, resolver).map_err(|reason| map_ssrf_reason(&reason))
}

/// Build a per-request client pinned to the vetted IP. No redirects/proxy.
/// Pinning after validation prevents DNS rebinding between check and connect.
pub fn pinned_client(
    vetted: &VettedUrl,
    timeout: Duration,
) -> Result<reqwest::Client, ProviderError> {
    let Some(addr) = vetted.addrs.first() else {
        return Err(ProviderError::permanent(
            "ssrf_blocked",
            "no vetted address for provider endpoint",
        ));
    };
    let mut builder =
        shared_client_builder(timeout).resolve(&vetted.host, SocketAddr::new(*addr, vetted.port));
    if timeout > DEFAULT_TIMEOUT {
        builder = builder.timeout(timeout);
    }
    builder
        .build()
        .map_err(|e| ProviderError::config(format!("failed to build pinned HTTP client: {e}")))
}

/// Parse Retry-After (seconds or HTTP date) from response headers.
pub fn retry_after_from_headers(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .and_then(crate::ses::parse_retry_after)
}

/// Read a response body up to `max_bytes`, stopping without draining more.
pub async fn read_bounded_body(
    mut response: reqwest::Response,
    max_bytes: usize,
) -> Result<(Vec<u8>, bool), ProviderError> {
    let cap = max_bytes.max(1);
    let mut body: Vec<u8> = Vec::new();
    let mut truncated = false;
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                let room = cap.saturating_sub(body.len());
                if chunk.len() > room {
                    body.extend_from_slice(&chunk[..room]);
                    truncated = true;
                    break;
                }
                body.extend_from_slice(&chunk);
                if body.len() >= cap {
                    truncated = true;
                    break;
                }
            }
            Ok(None) => break,
            Err(e) => {
                return Err(ProviderError::retryable(
                    format!("provider response read failed: {}", e.without_url()),
                    None,
                ))
            }
        }
    }
    Ok((body, truncated))
}

/// Remove userinfo, query and fragment so URLs can appear in errors/logs.
pub fn redact_url(raw: &str) -> String {
    match url::Url::parse(raw) {
        Ok(mut url) => {
            let _ = url.set_username("");
            let _ = url.set_password(None);
            url.set_query(None);
            url.set_fragment(None);
            url.to_string()
        }
        Err(_) => "<invalid-url>".to_string(),
    }
}

/// Truncate error text to a bounded, readable prefix.
pub fn truncate_error_text(text: &str, max_chars: usize) -> String {
    let cleaned: String = text
        .chars()
        .filter(|c| !c.is_control() || *c == ' ')
        .take(max_chars)
        .collect();
    cleaned.trim().to_string()
}

/// Safe header capture map for logs/inspection (no auth/cookie/signature).
pub fn safe_header_summary(headers: &[(String, String)]) -> Vec<(String, String)> {
    headers
        .iter()
        .filter(|(name, _)| {
            let n = name.to_ascii_lowercase();
            !(n.contains("authorization")
                || n.contains("cookie")
                || n.contains("secret")
                || n.contains("token")
                || n.contains("signature")
                || n.contains("key"))
        })
        .map(|(name, value)| (name.clone(), value.chars().take(200).collect()))
        .collect()
}
