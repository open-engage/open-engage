//! Catalog/summary bridge for signed outbound webhook destinations. Existing
//! destinations remain the source of truth; channel sends are not supported.

use open_engage_domain::ChannelKind;
use serde_json::Value;

use super::manifest::BUILTIN_SIGNED_WEBHOOK;
use super::types::{
    unsupported_capability, BoxAdapterFuture, CallbackAuth, ChannelMessage, ChannelProviderAdapter,
    FieldSpec, NonDestructiveTest, OAuthStatus, ProviderCapabilities, ProviderContext,
    ProviderError, ProviderLogo, ProviderManifest, ProviderSource, RawCallback, SendOutcome,
    TestOutcome,
};

pub struct SignedWebhookBridgeAdapter;

impl SignedWebhookBridgeAdapter {
    pub fn manifest() -> ProviderManifest {
        ProviderManifest {
            provider_key: BUILTIN_SIGNED_WEBHOOK.into(),
            channel: ChannelKind::Webhook,
            name: "Signed Webhook".into(),
            provider_label: "Open-Engage".into(),
            description: "Signed outbound webhook destinations (managed on the Webhooks page)."
                .into(),
            source: ProviderSource::Builtin,
            logo: ProviderLogo {
                key: "signed_webhook".into(),
                src: "/provider-logos/signed_webhook.svg".into(),
                alt: "Signed webhook".into(),
                background: None,
                dark: None,
            },
            accent: "#0EA5E9".into(),
            short: "Webhook".into(),
            auth_types: vec!["none".into()],
            oauth: Some(OAuthStatus::UNSUPPORTED),
            setup_fields: Vec::<FieldSpec>::new(),
            config_schema: Vec::new(),
            capabilities: ProviderCapabilities {
                direct_send: false,
                event_webhook: true,
                inbound_callbacks: false,
                delivery_receipts: true,
                opt_out_keywords: false,
                token_refresh: false,
                non_destructive_test: NonDestructiveTest::Unsupported,
                test_send: false,
                attachments: false,
                batch: false,
                device_providers: Vec::new(),
                custom_request_mapping: false,
                max_body_bytes: None,
            },
            docs_url: None,
            legacy: false,
            deprecated: false,
            status: None,
        }
    }
}

impl ChannelProviderAdapter for SignedWebhookBridgeAdapter {
    fn manifest(&self) -> ProviderManifest {
        Self::manifest()
    }

    fn validate_config(&self, public: &Value, credentials: &Value) -> Result<(), ProviderError> {
        if !public.is_null() && !public.is_object() {
            return Err(ProviderError::config("public_config must be a JSON object"));
        }
        if !credentials.is_null() && !credentials.is_object() {
            return Err(ProviderError::config("credentials must be a JSON object"));
        }
        Ok(())
    }

    fn test_connection<'a>(
        &'a self,
        _ctx: &'a ProviderContext<'a>,
    ) -> BoxAdapterFuture<'a, Result<TestOutcome, ProviderError>> {
        Box::pin(async {
            Err(unsupported_capability(
                "non-destructive provider test (use webhook destination test)",
            ))
        })
    }

    fn send<'a>(
        &'a self,
        _ctx: &'a ProviderContext<'a>,
        _msg: &'a ChannelMessage,
    ) -> BoxAdapterFuture<'a, Result<SendOutcome, ProviderError>> {
        Box::pin(async {
            Err(unsupported_capability(
                "direct recipient webhook send (webhooks are event destinations)",
            ))
        })
    }

    fn verify_callback<'a>(
        &'a self,
        _ctx: &'a ProviderContext<'a>,
        _req: &'a RawCallback,
    ) -> BoxAdapterFuture<'a, Result<CallbackAuth, ProviderError>> {
        Box::pin(async { Err(unsupported_capability("inbound callbacks")) })
    }

    fn parse_callback(
        &self,
        _ctx: &ProviderContext<'_>,
        _req: &RawCallback,
    ) -> Result<Vec<super::types::NormalizedEvent>, ProviderError> {
        Err(unsupported_capability("inbound callbacks"))
    }
}
