//! Push provider adapters (FCM / APNs) configured from environment. Missing
//! configuration yields a typed config error; no live provider is required to
//! build or test the workflow.

use serde_json::{json, Value};

#[derive(Debug, Clone)]
pub struct PushConfig {
    pub provider: String,
    pub endpoint: String,
    pub auth: String,
    pub auth_scheme: String,
}

#[derive(Debug, thiserror::Error, Clone, PartialEq)]
pub enum PushError {
    #[error("push config: {0}")]
    Config(String),
    #[error("push retryable: {message}")]
    Retryable { message: String },
    #[error("push permanent: {message}")]
    Permanent { message: String },
    #[error("push ambiguous: {0}")]
    Ambiguous(String),
}

#[derive(Debug, Clone)]
pub struct PushSendRequest {
    pub token: String,
    pub title: String,
    pub body: Option<String>,
    pub data: Value,
    pub locale: Option<String>,
}

#[derive(Debug, Clone)]
pub struct PushOutcome {
    pub provider_message_id: String,
    pub response: crate::ProviderResponseCapture,
}

fn env_nonempty(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

pub struct PushAdapter {
    config: PushConfig,
    client: reqwest::Client,
}

impl PushAdapter {
    pub fn from_env(provider: &str) -> Result<Self, PushError> {
        let (endpoint, auth, scheme) = match provider {
            "fcm" => {
                let key = env_nonempty("OPENENGAGE_FCM_SERVER_KEY").ok_or_else(|| {
                    PushError::Config("OPENENGAGE_FCM_SERVER_KEY is not set".into())
                })?;
                let endpoint = env_nonempty("OPENENGAGE_FCM_ENDPOINT")
                    .unwrap_or_else(|| "https://fcm.googleapis.com/fcm/send".to_string());
                (endpoint, key, "key".to_string())
            }
            "apns" => {
                let token = env_nonempty("OPENENGAGE_APNS_BEARER_TOKEN").ok_or_else(|| {
                    PushError::Config("OPENENGAGE_APNS_BEARER_TOKEN is not set".into())
                })?;
                let endpoint = env_nonempty("OPENENGAGE_APNS_ENDPOINT").ok_or_else(|| {
                    PushError::Config("OPENENGAGE_APNS_ENDPOINT is not set".into())
                })?;
                (endpoint, token, "Bearer".to_string())
            }
            other => {
                return Err(PushError::Config(format!(
                    "unsupported push provider '{other}'"
                )));
            }
        };
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(std::time::Duration::from_secs(10))
            .build()
            .map_err(|e| PushError::Config(e.to_string()))?;
        Ok(PushAdapter::with_client(
            PushConfig {
                provider: provider.to_string(),
                endpoint,
                auth,
                auth_scheme: scheme,
            },
            client,
        ))
    }

    /// Construct with explicit config and a shared provider HTTP client.
    pub fn with_client(config: PushConfig, client: reqwest::Client) -> Self {
        PushAdapter { config, client }
    }

    pub fn is_configured(provider: &str) -> bool {
        match provider {
            "fcm" => env_nonempty("OPENENGAGE_FCM_SERVER_KEY").is_some(),
            "apns" => {
                env_nonempty("OPENENGAGE_APNS_BEARER_TOKEN").is_some()
                    && env_nonempty("OPENENGAGE_APNS_ENDPOINT").is_some()
            }
            _ => false,
        }
    }

    pub fn config(&self) -> &PushConfig {
        &self.config
    }

    pub async fn send(&self, req: &PushSendRequest) -> Result<PushOutcome, PushError> {
        let payload = if self.config.provider == "fcm" {
            json!({
                "to": req.token,
                "notification": { "title": req.title, "body": req.body.clone().unwrap_or_default() },
                "data": req.data,
                "content_available": true,
            })
        } else {
            json!({
                "token": req.token,
                "notification": { "title": req.title, "body": req.body },
                "payload": req.data,
                "locale": req.locale,
            })
        };
        let header_value = if self.config.auth_scheme == "key" {
            format!("key={}", self.config.auth)
        } else {
            format!("Bearer {}", self.config.auth)
        };
        let response = self
            .client
            .post(&self.config.endpoint)
            .header("authorization", header_value)
            .json(&payload)
            .send()
            .await
            .map_err(|e| {
                PushError::Ambiguous(format!("push timeout/network: {}", e.without_url()))
            })?;
        let status = response.status();
        let resp_headers = response.headers().clone();
        let body = response.text().await.unwrap_or_default();
        let capture = crate::capture_response(status.as_u16(), &resp_headers, &body);
        if status.is_success() {
            let parsed: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
            let id = parsed
                .pointer("/results/0/message_id")
                .and_then(Value::as_str)
                .or_else(|| parsed.get("name").and_then(Value::as_str))
                .unwrap_or("accepted")
                .to_string();
            return Ok(PushOutcome {
                provider_message_id: id,
                response: capture,
            });
        }
        let message = body.chars().take(240).collect::<String>();
        if status.as_u16() == 429 || status.is_server_error() {
            Err(PushError::Retryable { message })
        } else {
            Err(PushError::Permanent { message })
        }
    }
}
