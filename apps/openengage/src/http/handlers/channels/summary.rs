use super::common::*;
use crate::services::ServiceState;

use open_engage_domain::Scope;
use open_engage_storage::channels::{ChannelSummary, ChannelSummaryReport};

fn status_of(row: &ChannelSummary) -> &'static str {
    if row.builtin {
        "builtin"
    } else if row.verified {
        "connected"
    } else if row.needs_attention > 0 {
        "needs_attention"
    } else if row.configured {
        "configured_unverified"
    } else {
        "not_configured"
    }
}

fn provider_json(
    registry: &open_engage_connectors::channels::ProviderRegistry,
    provider_key: &str,
) -> Value {
    let manifest = manifest_lookup(registry, provider_key, &json!({}));
    match manifest {
        Some(manifest) => json!({
            "provider_key": manifest.provider_key,
            "name": manifest.name,
            "logo": manifest.logo,
        }),
        None => json!({
            "provider_key": provider_key,
            "name": provider_key,
            "logo": Value::Null,
        }),
    }
}

fn detail_of(row: &ChannelSummary, default_name: Option<&str>, status: &str) -> String {
    if row.builtin {
        return "Built in — stored and served by Open-Engage".to_string();
    }
    let default_suffix = default_name
        .map(|name| format!(" · default {name}"))
        .unwrap_or_default();
    match status {
        "connected" => {
            let count = row.connected.max(1);
            let noun = if count == 1 {
                "connected provider"
            } else {
                "connected providers"
            };
            format!("{count} {noun}{default_suffix}")
        }
        "needs_attention" => {
            let count = row.needs_attention;
            let noun = if count == 1 {
                "connection needs attention"
            } else {
                "connections need attention"
            };
            format!("{count} {noun}{default_suffix}")
        }
        "configured_unverified" => format!("Credentials saved — not verified{default_suffix}"),
        _ => "Not configured".to_string(),
    }
}

fn channel_json(
    row: &ChannelSummary,
    registry: &open_engage_connectors::channels::ProviderRegistry,
) -> Value {
    let status = status_of(row);
    let connected = row.builtin || row.verified;
    let default_provider = row.default_provider_key.as_deref().map(|key| {
        let mut provider = provider_json(registry, key);
        if let Some(name) = row.default_connection_name.as_deref()
            && let Some(obj) = provider.as_object_mut()
        {
            obj.insert("connection_name".into(), json!(name));
        }
        provider
    });
    let default_name = default_provider
        .as_ref()
        .and_then(|p| p.get("name"))
        .and_then(Value::as_str);
    json!({
        "channel": row.channel.as_str(),
        "label": channel_label(row.channel),
        "status": status,
        "connected": connected,
        "configured": row.configured,
        "verified": row.verified,
        "test_passed": row.test_passed,
        "builtin": row.builtin,
        "detail": detail_of(row, default_name, status),
        "connected_providers": if row.builtin { 1 } else { row.connected },
        "active_connections": row.total_connections,
        "pending_connections": row.pending,
        "needs_attention": row.needs_attention,
        "unverified_connections": row.unverified,
        "total_connections": row.total_connections,
        "enabled_route_count": row.enabled_route_count,
        "fallback_count": row.fallback_count,
        "default_connection_id": row.default_connection_id.map(|id| id.to_string()),
        "default_connection_name": row.default_connection_name,
        "default_provider": default_provider,
        "default_credential_source": row.default_credential_source,
        "default_is_environment": row.default_is_environment,
        "default_last_test_status": row.default_last_test_status,
        "default_last_tested_at": fmt_opt(row.default_last_tested_at),
        "default_health_status": row.default_health_status,
        "builtin_status": row.builtin_status,
        "webhook_bridge": row.webhook_bridge,
    })
}

pub(crate) fn report_json(
    report: &ChannelSummaryReport,
    registry: &open_engage_connectors::channels::ProviderRegistry,
) -> Value {
    let rows: Vec<Value> = report
        .channels
        .iter()
        .map(|row| channel_json(row, registry))
        .collect();
    let channels_total = rows.len() as i64;
    let channels_connected = report
        .channels
        .iter()
        .filter(|row| row.builtin || row.verified)
        .count() as i64;
    let channels_needs_attention = report
        .channels
        .iter()
        .filter(|row| status_of(row) == "needs_attention")
        .count() as i64;
    let channels_configured = report.channels.iter().filter(|row| row.configured).count() as i64;
    let channels_unverified = report
        .channels
        .iter()
        .filter(|row| status_of(row) == "configured_unverified")
        .count() as i64;
    json!({
        "data": rows,
        "summary": {
            "channels_total": channels_total,
            "channels_connected": channels_connected,
            "channels_needs_attention": channels_needs_attention,
            "channels_configured": channels_configured,
            "channels_unverified": channels_unverified,
            "provider_channels_total": report.provider_channels_total,
            "provider_channels_configured": report.provider_channels_configured,
            "provider_channels_verified": report.provider_channels_verified,
        }
    })
}

pub(crate) async fn summary(request: &Request, state: &ServiceState) -> Result<Response, Response> {
    let _principal = authorize_scope(request, Scope::Read, state).await?;
    let svc = svc_or_internal(state).await?;
    let report = cstore::channel_summary(&svc.pool).await.map_err(|error| {
        tracing::warn!(%error, "channel summary failed");
        internal()
    })?;
    let registry = registry_or_internal(&svc.pool).await?;
    Ok(json_resp(report_json(&report, &registry), 200))
}
