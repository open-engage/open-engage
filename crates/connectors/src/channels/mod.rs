//! Provider-agnostic channel integrations: manifests, adapter contract,
//! builtin/custom adapters, credential/test/OAuth/refresh primitives.

pub mod builtin;
pub mod credentials;
pub mod custom;
pub mod env_credentials;
pub mod http;
pub mod manifest;
pub mod oauth;
pub mod official;
pub mod refresh;
pub mod registry;
pub mod types;
pub mod webhook_bridge;

#[cfg(test)]
mod tests;

pub use registry::ProviderRegistry;
pub use types::{
    CallbackAuth, ChannelMessage, ChannelProviderAdapter, CredentialRotation, FieldSpec,
    NonDestructiveTest, NormalizedEvent, OAuthStatus, ProviderCapabilities, ProviderContext,
    ProviderError, ProviderIntegration, ProviderLogo, ProviderManifest, ProviderSource,
    RawCallback, SendOutcome, TestOutcome,
};
