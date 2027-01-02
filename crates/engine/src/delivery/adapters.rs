use std::future::Future;
use std::pin::Pin;

use open_engage_connectors::ses::{SesAdapter, SesError, SesSendRequest};
use open_engage_connectors::twilio::{TwilioAdapter, TwilioError, TwilioSendRequest};

use super::*;

// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct OutboundMessage {
    pub channel: String,
    pub to: String,
    pub from: Option<String>,
    pub subject: Option<String>,
    pub html: Option<String>,
    pub text: Option<String>,
    pub message_id: String,
    pub unsubscribe_url: Option<String>,
    pub trace_headers: reqwest::header::HeaderMap,
}

#[derive(Debug, Clone)]
pub struct SendOutcome {
    pub provider_message_id: String,
    pub status_code: Option<u16>,
    pub headers: std::collections::BTreeMap<String, String>,
    pub body: Option<String>,
    pub truncated: bool,
}

fn outcome_from_capture(
    provider_message_id: String,
    capture: open_engage_connectors::ProviderResponseCapture,
) -> SendOutcome {
    SendOutcome {
        provider_message_id,
        status_code: Some(capture.status_code),
        headers: capture.headers,
        body: Some(capture.body),
        truncated: capture.truncated,
    }
}

#[derive(Debug, Clone)]
pub enum AdapterError {
    Config(String),
    Retryable {
        retry_after_secs: Option<u64>,
        reason: String,
    },
    Permanent {
        reason: String,
        opt_out: bool,
    },
    Ambiguous(String),
}

pub trait ChannelAdapter: Send + Sync {
    fn send<'a>(
        &'a self,
        msg: &'a OutboundMessage,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<SendOutcome, AdapterError>> + Send + 'a>>;
}

pub struct SesChannelAdapter {
    inner: Option<SesAdapter>,
}

impl SesChannelAdapter {
    pub fn new(inner: Option<SesAdapter>) -> Self {
        SesChannelAdapter { inner }
    }
    pub fn from_env() -> Self {
        SesChannelAdapter {
            inner: SesAdapter::from_env().ok(),
        }
    }
}

impl ChannelAdapter for SesChannelAdapter {
    fn send<'a>(
        &'a self,
        msg: &'a OutboundMessage,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<SendOutcome, AdapterError>> + Send + 'a>>
    {
        Box::pin(async move {
            let Some(adapter) = &self.inner else {
                return Err(AdapterError::Config(
                    "ses credentials not configured".into(),
                ));
            };
            let from = msg
                .from
                .clone()
                .or_else(|| adapter.from_email().map(|s| s.to_string()))
                .ok_or_else(|| AdapterError::Config("ses from address not configured".into()))?;
            let req = SesSendRequest {
                from,
                to: msg.to.clone(),
                subject: msg.subject.clone().unwrap_or_default(),
                html: msg.html.clone(),
                text: msg.text.clone(),
                tags: vec![("message_id".into(), msg.message_id.clone())],
                unsubscribe_url: msg.unsubscribe_url.clone(),
                trace_headers: msg.trace_headers.clone(),
            };
            match adapter.send_email(&req).await {
                Ok(out) => Ok(outcome_from_capture(out.provider_message_id, out.response)),
                Err(SesError::Config(m)) => Err(AdapterError::Config(m)),
                Err(SesError::Retryable {
                    retry_after_secs,
                    message,
                }) => Err(AdapterError::Retryable {
                    retry_after_secs,
                    reason: message,
                }),
                Err(SesError::Permanent { reason, .. }) => Err(AdapterError::Permanent {
                    reason,
                    opt_out: false,
                }),
                Err(SesError::Ambiguous(m)) => Err(AdapterError::Ambiguous(m)),
            }
        })
    }
}

impl ChannelAdapter for SesAdapter {
    fn send<'a>(
        &'a self,
        msg: &'a OutboundMessage,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<SendOutcome, AdapterError>> + Send + 'a>>
    {
        let wrapper = SesChannelAdapter {
            inner: Some(self.clone()),
        };
        Box::pin(async move {
            let req = SesSendRequest {
                from: msg
                    .from
                    .clone()
                    .or_else(|| {
                        wrapper
                            .inner
                            .as_ref()
                            .and_then(|a| a.from_email().map(|s| s.to_string()))
                    })
                    .ok_or_else(|| AdapterError::Config("ses from not configured".into()))?,
                to: msg.to.clone(),
                subject: msg.subject.clone().unwrap_or_default(),
                html: msg.html.clone(),
                text: msg.text.clone(),
                tags: vec![("message_id".into(), msg.message_id.clone())],
                unsubscribe_url: msg.unsubscribe_url.clone(),
                trace_headers: msg.trace_headers.clone(),
            };
            let Some(adapter) = &wrapper.inner else {
                return Err(AdapterError::Config("ses not configured".into()));
            };
            match adapter.send_email(&req).await {
                Ok(out) => Ok(outcome_from_capture(out.provider_message_id, out.response)),
                Err(SesError::Config(m)) => Err(AdapterError::Config(m)),
                Err(SesError::Retryable {
                    retry_after_secs,
                    message,
                }) => Err(AdapterError::Retryable {
                    retry_after_secs,
                    reason: message,
                }),
                Err(SesError::Permanent { reason, .. }) => Err(AdapterError::Permanent {
                    reason,
                    opt_out: false,
                }),
                Err(SesError::Ambiguous(m)) => Err(AdapterError::Ambiguous(m)),
            }
        })
    }
}

pub struct TwilioChannelAdapter {
    inner: Option<TwilioAdapter>,
    status_callback: Option<String>,
}

impl TwilioChannelAdapter {
    pub fn new(inner: Option<TwilioAdapter>, status_callback: Option<String>) -> Self {
        TwilioChannelAdapter {
            inner,
            status_callback,
        }
    }
    pub fn from_env() -> Self {
        let callback = format!("{}/webhooks/providers/twilio", public_base_url());
        TwilioChannelAdapter {
            inner: TwilioAdapter::from_env().ok(),
            status_callback: Some(callback),
        }
    }
}

fn map_twilio_error(e: TwilioError) -> AdapterError {
    match e {
        TwilioError::Config(m) => AdapterError::Config(m),
        TwilioError::Retryable {
            retry_after_secs,
            message,
            ..
        } => AdapterError::Retryable {
            retry_after_secs,
            reason: message,
        },
        TwilioError::Permanent {
            reason, opt_out, ..
        } => AdapterError::Permanent { reason, opt_out },
        TwilioError::Ambiguous(m) => AdapterError::Ambiguous(m),
    }
}

impl ChannelAdapter for TwilioChannelAdapter {
    fn send<'a>(
        &'a self,
        msg: &'a OutboundMessage,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<SendOutcome, AdapterError>> + Send + 'a>>
    {
        Box::pin(async move {
            let Some(adapter) = &self.inner else {
                return Err(AdapterError::Config(
                    "twilio credentials not configured".into(),
                ));
            };
            let req = TwilioSendRequest {
                to: msg.to.clone(),
                body: msg.text.clone().unwrap_or_default(),
                status_callback: self.status_callback.clone(),
                trace_headers: msg.trace_headers.clone(),
            };
            match adapter.send_sms(&req).await {
                Ok(out) => Ok(outcome_from_capture(out.provider_message_id, out.response)),
                Err(e) => Err(map_twilio_error(e)),
            }
        })
    }
}

impl ChannelAdapter for TwilioAdapter {
    fn send<'a>(
        &'a self,
        msg: &'a OutboundMessage,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<SendOutcome, AdapterError>> + Send + 'a>>
    {
        Box::pin(async move {
            let req = TwilioSendRequest {
                to: msg.to.clone(),
                body: msg.text.clone().unwrap_or_default(),
                status_callback: Some(format!("{}/webhooks/providers/twilio", public_base_url())),
                trace_headers: msg.trace_headers.clone(),
            };
            match self.send_sms(&req).await {
                Ok(out) => Ok(outcome_from_capture(out.provider_message_id, out.response)),
                Err(e) => Err(map_twilio_error(e)),
            }
        })
    }
}

/// Adapter used when provider credentials are absent: gated sends then
/// retry with backoff and eventually dead-letter instead of panicking.
pub struct MissingAdapter(pub String);

impl ChannelAdapter for MissingAdapter {
    fn send<'a>(
        &'a self,
        _msg: &'a OutboundMessage,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<SendOutcome, AdapterError>> + Send + 'a>>
    {
        let message = self.0.clone();
        Box::pin(async move { Err(AdapterError::Config(message)) })
    }
}
