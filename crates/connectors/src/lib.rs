//! Provider connectors: SES (email), Twilio (SMS), signed webhooks.
//! Trait `ChannelAdapter`/`Destination` live here; workers implement them.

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
