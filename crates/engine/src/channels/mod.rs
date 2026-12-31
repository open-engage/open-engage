//! Provider-agnostic channel integrations: registry builder, late-bound
//! routing, generic callbacks and token refresh/health workers.

pub mod callbacks;
pub mod refresh;
pub mod router;

pub use callbacks::{apply_callback, apply_provider_callback, CallbackError, CallbackOutcome};
pub use open_engage_storage::channels::JOB_KIND_CHANNEL_REFRESH_TOKEN;
pub use refresh::{enqueue_due_refreshes, ensure_fresh_credentials, process_refresh_job};
pub use router::{
    ledger_channel, mark_connection_degraded, mark_connection_healthy, mark_connection_unhealthy,
    provider_override, resolve_candidate_credentials, resolve_candidates, safe_health_detail,
    RouteCandidate, RouteError,
};

use open_engage_connectors::channels::custom::CustomProviderDefinition;
use open_engage_connectors::channels::ProviderRegistry;
use open_engage_storage::channels as cstore;
use sqlx::PgPool;

use crate::{EngineError, Result};

/// Build the provider registry from builtin/official adapters plus persisted
/// workspace custom providers. Invalid/duplicate custom rows are skipped with
/// a non-secret warning.
pub async fn build_registry(pool: &PgPool) -> Result<ProviderRegistry> {
    let mut registry = ProviderRegistry::with_builtins()
        .map_err(|error| EngineError::Internal(error.to_string()))?;
    let custom = cstore::list_custom_providers(pool).await?;
    for provider in custom {
        let definition = CustomProviderDefinition {
            provider_key: provider.provider_key.clone(),
            channel: provider.channel,
            name: provider.name,
            description: provider.description,
            accent: provider.accent,
            initials: provider.initials,
            auth_type: provider.auth_type,
            config_schema: provider.config_schema,
            request_template: provider.request_template,
            response_mapping: provider.response_mapping,
            callback_enabled: provider.callback_enabled,
            capabilities: provider.capabilities,
            status: provider.status,
        };
        if let Err(error) = registry.register_custom(&definition) {
            tracing::warn!(
                provider_key = %provider.provider_key,
                %error,
                "skipping invalid custom provider"
            );
        }
    }
    Ok(registry)
}
