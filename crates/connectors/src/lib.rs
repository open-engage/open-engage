//! Provider connectors: SES (email), Twilio (SMS), signed webhooks.
//! Trait `ChannelAdapter`/`Destination` live here; workers implement them.

pub mod channels;
pub mod providers;
pub mod push;
pub mod ses;
pub mod twilio;
pub mod webhooks;

#[derive(Debug, thiserror::Error)]
pub enum ConnectorError {
    #[error("provider http: {0}")]
    Http(String),
    #[error("provider rejected: {0}")]
    Rejected(String),
    #[error("invalid webhook signature")]
    InvalidSignature,
    #[error("ssrf blocked: {0}")]
    SsrfBlocked(String),
}

pub type Result<T> = std::result::Result<T, ConnectorError>;

/// Bounded capture of a provider HTTP response for the delivery inspector.
/// Headers are allow-listed (no credentials) and the body is truncated.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ProviderResponseCapture {
    pub status_code: u16,
    pub headers: std::collections::BTreeMap<String, String>,
    pub body: String,
    pub truncated: bool,
}

pub fn capture_response(
    status_code: u16,
    headers: &reqwest::header::HeaderMap,
    body: &str,
) -> ProviderResponseCapture {
    let mut captured = std::collections::BTreeMap::new();
    for (name, value) in headers.iter() {
        let key = name.as_str().to_lowercase();
        let allowed = key == "content-type"
            || key == "retry-after"
            || key == "date"
            || key == "server"
            || (key.starts_with("x-")
                && !key.contains("token")
                && !key.contains("secret")
                && !key.contains("signature")
                && !key.contains("key"));
        if !allowed {
            continue;
        }
        let text: String = value
            .to_str()
            .unwrap_or_default()
            .chars()
            .take(200)
            .collect();
        captured.insert(key, text);
        if captured.len() >= 24 {
            break;
        }
    }
    let truncated = body.chars().count() > 4096;
    ProviderResponseCapture {
        status_code,
        headers: captured,
        body: body.chars().take(4096).collect(),
        truncated,
    }
}
