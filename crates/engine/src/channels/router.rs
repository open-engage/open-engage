//! Late-bound provider router: turns a ledger's channel / pin / provider
//! override into ordered eligible candidates using persisted connections and
//! routes plus the adapter registry. No provider-name branching lives here.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use open_engage_connectors::channels::credentials::{redact_text, secret_strings_in};
use open_engage_connectors::channels::env_credentials::resolve_environment_credentials_from_process;
use open_engage_connectors::channels::http::truncate_error_text;
use open_engage_connectors::channels::{
    ChannelProviderAdapter, ProviderError, ProviderManifest, ProviderRegistry,
};
use open_engage_domain::ChannelKind;
use open_engage_storage::channels as cstore;
use open_engage_storage::channels::ChannelConnection;
use open_engage_storage::delivery::LedgerRecord;
use open_engage_storage::{Result as StorageResult, StorageError};
use serde_json::{json, Value};
use sqlx::PgPool;
use uuid::Uuid;

pub const REASON_UNCONFIGURED: &str = "channel_provider_unconfigured";
pub const REASON_NO_HEALTHY: &str = "no_healthy_provider";

#[derive(Debug, thiserror::Error)]
pub enum RouteError {
    #[error("channel provider unconfigured")]
    Unconfigured(String),
    #[error("no healthy provider")]
    NoHealthy(String),
    #[error("storage: {0}")]
    Storage(#[from] StorageError),
}

impl RouteError {
    pub fn reason(&self) -> &'static str {
        match self {
            RouteError::Unconfigured(_) => REASON_UNCONFIGURED,
            RouteError::NoHealthy(_) => REASON_NO_HEALTHY,
            RouteError::Storage(_) => REASON_NO_HEALTHY,
        }
    }
}

#[derive(Clone)]
pub struct RouteCandidate {
    pub connection_id: Option<Uuid>,
    /// Provider key stored on the connection (or builtin key).
    pub provider_key: String,
    /// Key the registry actually resolved (`fcm` may resolve to `fcm_legacy`).
    pub effective_key: String,
    pub channel: ChannelKind,
    pub public_config: Value,
    pub credential_source: String,
    pub adapter: Arc<dyn ChannelProviderAdapter>,
    pub manifest: ProviderManifest,
    pub connectionless: bool,
    pub legacy: bool,
}

impl std::fmt::Debug for RouteCandidate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RouteCandidate")
            .field("connection_id", &self.connection_id)
            .field("provider_key", &self.provider_key)
            .field("effective_key", &self.effective_key)
            .field("channel", &self.channel)
            .field("connectionless", &self.connectionless)
            .field("legacy", &self.legacy)
            .finish()
    }
}

impl RouteCandidate {
    pub fn supports_device_provider(&self, device_provider: &str) -> bool {
        self.channel != ChannelKind::Push
            || self
                .manifest
                .capabilities
                .device_providers
                .iter()
                .any(|p| p == device_provider)
    }
}

pub fn ledger_channel(ledger: &LedgerRecord) -> Option<ChannelKind> {
    match ledger.channel.as_str() {
        "in_app_webhook" => Some(ChannelKind::InApp),
        other => ChannelKind::parse(other),
    }
}

/// Resolve the ledger provider field into an explicit provider override.
/// Returns `None` for route sentinels (`""`, `"route"`, channel aliases).
pub fn provider_override(provider: &str, channel: ChannelKind) -> Option<String> {
    let trimmed = provider.trim();
    if trimmed.is_empty() || trimmed == "route" {
        return None;
    }
    let sentinel = match channel {
        ChannelKind::Email | ChannelKind::Sms => matches!(trimmed, "route"),
        ChannelKind::Push => matches!(trimmed, "route" | "push" | "in_app" | "in_app_webhook"),
        ChannelKind::InApp => matches!(trimmed, "route" | "in_app" | "in_app_webhook"),
        ChannelKind::Webhook => matches!(trimmed, "route" | "webhook"),
    };
    if sentinel {
        None
    } else {
        Some(trimmed.to_string())
    }
}

fn connection_is_eligible(conn: &ChannelConnection, channel: ChannelKind) -> bool {
    conn.channel == channel && conn.status == "connected" && conn.health_status != "unhealthy"
}

fn build_candidate(
    registry: &ProviderRegistry,
    channel: ChannelKind,
    provider_key: &str,
    public_config: &Value,
    connection_id: Option<Uuid>,
    credential_source: &str,
    connectionless: bool,
) -> Result<RouteCandidate, ProviderError> {
    let adapter = registry.resolve(provider_key, channel, public_config)?;
    let manifest = adapter.manifest();
    if manifest.channel != channel {
        return Err(ProviderError::config("provider channel mismatch"));
    }
    if !manifest.capabilities.direct_send {
        return Err(ProviderError::config(
            "provider does not support direct sends",
        ));
    }
    if manifest.status.as_deref() == Some("disabled") {
        return Err(ProviderError::config("provider is disabled"));
    }
    let effective_key = registry
        .effective_key(provider_key, public_config)
        .map(str::to_string)
        .unwrap_or_else(|| manifest.provider_key.clone());
    Ok(RouteCandidate {
        connection_id,
        provider_key: provider_key.to_string(),
        effective_key,
        channel,
        public_config: public_config.clone(),
        credential_source: credential_source.to_string(),
        adapter,
        manifest,
        connectionless,
        legacy: false,
    })
}

fn candidate_matches_override(cand: &RouteCandidate, override_key: &str) -> bool {
    cand.provider_key == override_key
        || cand.effective_key == override_key
        || cand.manifest.provider_key == override_key
}

/// Resolve ordered candidates for a ledger message. When `device_provider` is
/// supplied (push dispatch), only device-compatible providers are eligible.
pub async fn resolve_candidates(
    pool: &PgPool,
    registry: &ProviderRegistry,
    ledger: &LedgerRecord,
    device_provider: Option<&str>,
) -> Result<Vec<RouteCandidate>, RouteError> {
    let channel = ledger_channel(ledger)
        .ok_or_else(|| RouteError::Unconfigured(format!("unknown channel '{}'", ledger.channel)))?;
    if !channel.supports_direct_send() {
        return Err(RouteError::NoHealthy(format!(
            "channel '{}' does not support direct sends",
            channel.as_str()
        )));
    }
    let connections = cstore::list_channel_connections(pool, Some(channel)).await?;
    let routes = cstore::list_channel_routes(pool, Some(channel)).await?;

    // Pinned connection: only that connection, never fallback.
    if let Some(pin) = ledger.connection_id {
        let Some(conn) = connections.iter().find(|c| c.connection_id == pin).cloned() else {
            return Err(RouteError::Unconfigured(format!(
                "pinned connection {pin} not found for channel '{}'",
                channel.as_str()
            )));
        };
        if !connection_is_eligible(&conn, channel) {
            return Err(RouteError::NoHealthy(format!(
                "pinned connection {pin} is not eligible"
            )));
        }
        let cand = build_candidate(
            registry,
            channel,
            &conn.provider_key,
            &conn.public_config,
            Some(conn.connection_id),
            &conn.credential_source,
            false,
        )
        .map_err(|e| RouteError::NoHealthy(e.to_string()))?;
        if let Some(provider) = device_provider {
            if !cand.supports_device_provider(provider) {
                return Err(RouteError::NoHealthy(format!(
                    "pinned connection {pin} does not support device provider '{provider}'"
                )));
            }
        }
        return Ok(vec![cand]);
    }

    let override_key = provider_override(&ledger.provider, channel);
    let mut ordered: Vec<RouteCandidate> = Vec::new();
    let mut seen: Vec<Uuid> = Vec::new();
    let by_id = |id: Uuid| -> Option<&ChannelConnection> {
        connections.iter().find(|c| c.connection_id == id)
    };

    // Enabled routes in default-desc/priority-asc order (storage order).
    for route in routes.iter().filter(|r| r.enabled) {
        let Some(conn) = by_id(route.connection_id) else {
            continue;
        };
        if seen.contains(&conn.connection_id) || !connection_is_eligible(conn, channel) {
            continue;
        }
        let Ok(cand) = build_candidate(
            registry,
            channel,
            &conn.provider_key,
            &conn.public_config,
            Some(conn.connection_id),
            &conn.credential_source,
            false,
        ) else {
            continue;
        };
        if let Some(key) = &override_key {
            if !candidate_matches_override(&cand, key) {
                continue;
            }
        }
        if let Some(provider) = device_provider {
            if !cand.supports_device_provider(provider) {
                continue;
            }
        }
        seen.push(conn.connection_id);
        ordered.push(cand);
    }

    // Remaining connections in list order; skip disabled routes.
    for conn in connections.iter() {
        if seen.contains(&conn.connection_id) || conn.route_enabled == Some(false) {
            continue;
        }
        if !connection_is_eligible(conn, channel) {
            continue;
        }
        let Ok(cand) = build_candidate(
            registry,
            channel,
            &conn.provider_key,
            &conn.public_config,
            Some(conn.connection_id),
            &conn.credential_source,
            false,
        ) else {
            continue;
        };
        if let Some(key) = &override_key {
            if !candidate_matches_override(&cand, key) {
                continue;
            }
        }
        if let Some(provider) = device_provider {
            if !cand.supports_device_provider(provider) {
                continue;
            }
        }
        seen.push(conn.connection_id);
        ordered.push(cand);
    }

    // Built-in connectionless in-app delivery when no DB in-app routing exists.
    if channel == ChannelKind::InApp && connections.is_empty() && routes.is_empty() {
        let builtin = cstore::BUILTIN_IN_APP_PROVIDER_KEY;
        let allowed = override_key.as_deref().is_none_or(|key| key == builtin);
        if allowed {
            if let Ok(cand) = build_candidate(
                registry,
                channel,
                builtin,
                &json!({}),
                None,
                "builtin",
                true,
            ) {
                ordered.push(cand);
            }
        }
    }

    if ordered.is_empty() {
        let has_any = connections
            .iter()
            .any(|c| c.channel == channel && c.health_status != "unhealthy");
        return Err(if has_any {
            RouteError::NoHealthy(format!(
                "no eligible healthy provider for channel '{}'",
                channel.as_str()
            ))
        } else {
            RouteError::Unconfigured(format!(
                "no provider connection configured for channel '{}'",
                channel.as_str()
            ))
        });
    }
    if !ledger.allow_fallback {
        ordered.truncate(1);
    }
    Ok(ordered)
}

/// Resolve credentials for a candidate from the environment or encrypted DB.
/// Never logs secret material.
pub async fn resolve_candidate_credentials(
    pool: &PgPool,
    master_key: &[u8],
    candidate: &RouteCandidate,
) -> Result<Value, ProviderError> {
    if candidate.connectionless {
        return Ok(json!({}));
    }
    if candidate.credential_source == "environment" {
        return resolve_environment_credentials_from_process(
            &candidate.provider_key,
            candidate.channel,
            &candidate.public_config,
        );
    }
    let Some(connection_id) = candidate.connection_id else {
        return Ok(json!({}));
    };
    let runtime = cstore::load_channel_connection_runtime_config(pool, master_key, connection_id)
        .await
        .map_err(|e| {
            ProviderError::config(format!("unable to load connection credentials: {e}"))
        })?;
    runtime
        .credentials
        .ok_or_else(|| ProviderError::config("connection credentials are not available"))
}

/// Redact known secret values from a human-readable error detail and bound it.
pub fn safe_health_detail(detail: &str, credentials: &Value) -> String {
    let secrets = secret_strings_in(credentials);
    let redacted = redact_text(detail, &secrets);
    truncate_error_text(&redacted, 300)
}

async fn promote_status(pool: &PgPool, master_key: &[u8], connection_id: Uuid, status: &str) {
    let Ok(Some(conn)) = cstore::get_channel_connection(pool, connection_id).await else {
        return;
    };
    if conn.credential_source != "database" || conn.status == "disabled" || conn.status == status {
        return;
    }
    let patch = cstore::ChannelConnectionPatch {
        status: Some(status.to_string()),
        ..Default::default()
    };
    if let Err(error) =
        cstore::update_channel_connection(pool, master_key, connection_id, &patch).await
    {
        tracing::warn!(%connection_id, %error, "connection status update failed");
    }
}

pub async fn mark_connection_healthy(
    pool: &PgPool,
    master_key: &[u8],
    connection_id: Option<Uuid>,
    now: DateTime<Utc>,
) {
    let Some(connection_id) = connection_id else {
        return;
    };
    if let Err(error) = cstore::update_channel_connection_health(
        pool,
        connection_id,
        "healthy",
        "",
        Some(now),
        None,
    )
    .await
    {
        tracing::warn!(%connection_id, %error, "connection health update failed");
        return;
    }
    promote_status(pool, master_key, connection_id, "connected").await;
}

pub async fn mark_connection_unhealthy(
    pool: &PgPool,
    master_key: &[u8],
    connection_id: Option<Uuid>,
    detail: &str,
    credentials: &Value,
    now: DateTime<Utc>,
) {
    let Some(connection_id) = connection_id else {
        return;
    };
    let safe = safe_health_detail(detail, credentials);
    if let Err(error) = cstore::update_channel_connection_health(
        pool,
        connection_id,
        "unhealthy",
        &safe,
        None,
        Some(now),
    )
    .await
    {
        tracing::warn!(%connection_id, %error, "connection health update failed");
        return;
    }
    promote_status(pool, master_key, connection_id, "needs_attention").await;
}

pub async fn mark_connection_degraded(
    pool: &PgPool,
    connection_id: Option<Uuid>,
    detail: &str,
    credentials: &Value,
    now: DateTime<Utc>,
) {
    let Some(connection_id) = connection_id else {
        return;
    };
    let safe = safe_health_detail(detail, credentials);
    if let Err(error) = cstore::update_channel_connection_health(
        pool,
        connection_id,
        "degraded",
        &safe,
        None,
        Some(now),
    )
    .await
    {
        tracing::warn!(%connection_id, %error, "connection health update failed");
    }
}

/// Storage result helper for callers that need to distinguish no rows.
pub fn storage_unavailable(err: StorageError) -> StorageError {
    err
}

pub type RouterResult<T> = StorageResult<T>;
