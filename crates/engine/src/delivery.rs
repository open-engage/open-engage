//! Delivery engine (CARD-007/008): `SendPolicyGate` + `ActivationPolicyGate`,
//! ledger claiming, provider dispatch outside the claim transaction, the
//! job tick/reconciler, outbound webhook delivery, provider-event
//! application, and the minimal Liquid-subset template renderer.
//! SQL lives in `crates/storage/src/delivery.rs`.

use chrono::{DateTime, TimeZone, Utc};

pub use open_engage_connectors::ses::{
    fetch_sns_certificate, valid_sns_cert_url, verify_sns_envelope,
};
pub use open_engage_connectors::ses::{SesAdapter, SesConfig, SesOutcome, SesSendRequest};
pub use open_engage_connectors::twilio::{
    parse_form, twilio_expected_signature, verify_twilio_signature,
};
pub use open_engage_connectors::twilio::{
    TwilioAdapter, TwilioConfig, TwilioOutcome, TwilioSendRequest,
};
pub use open_engage_connectors::webhooks::verify as webhook_verify;
pub use open_engage_connectors::webhooks::MockDestination;
pub use open_engage_connectors::webhooks::{
    deliver as webhook_deliver, signed_headers as webhook_signed_headers,
    validate_url as validate_webhook_url, DeliverError, DnsResolver, SsrfPolicy, SystemResolver,
    WebhookRequest,
};

mod adapters;
mod dispatch;
mod ledger_adapter;
mod message;
mod policy;
mod provider_events;
mod recovery;
mod template;
mod webhooks;

pub use adapters::*;
pub(crate) use dispatch::enqueue_message_event;
pub use dispatch::exit_user_runs;
pub use ledger_adapter::{
    delivery_ledger_enabled, delivery_ledger_enabled_from, tick_with_ledger,
    DeliveryLedgerAdapter, DeliveryProviderAdapter,
};
pub use message::*;
pub use open_engage_connectors::push::{PushAdapter, PushError, PushSendRequest};
pub(crate) use provider_events::apply_suppression_for_recipients;
pub use provider_events::*;
pub(crate) use recovery::process_webhook_for_ledger;
pub use recovery::{
    tick, tick_with_adapters, tick_with_batch, tick_with_mode, tick_with_mode_batch,
    tick_with_registry, DeliveryRuntime,
};
pub use template::*;

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
