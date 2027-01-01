//! Delivery storage: templates, send ledger, jobs, suppressions, provider
//! events, destinations/outbound webhooks, usage counters, audit chain.
//! All SQL for CARD-007/008 lives here; engine/routes call these helpers.

pub type Result<T> = std::result::Result<T, crate::StorageError>;

pub(crate) mod connectors;
mod dispositions;
mod erasure;
mod hooks;
mod jobs;
mod ledger;
mod ledger_bridge;
mod model;
mod outbox;
mod policy;
mod provider_events;
mod provider_responses;
mod templates;

pub use connectors::*;
pub use dispositions::*;
pub use erasure::*;
pub use hooks::*;
pub use jobs::*;
pub use ledger::*;
pub use ledger_bridge::*;
pub use model::*;
pub use outbox::*;
pub use policy::*;
pub use provider_events::*;
pub use provider_responses::*;
pub use templates::*;
