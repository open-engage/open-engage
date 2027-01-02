//! Integrations directory: a read-only, curated catalog over the
//! paths that already work. Viewing this page never sends data anywhere and
//! never probes a provider. Statuses report persisted *evidence* only:
//! channel connections/summary, built-in in-app availability, and the signed
//! webhook bridge summary; `unknown` when a read failed. Setup, test,
//! rotation and disablement stay on the pages linked per entry.

use super::*;
use crate::http::handlers::connectors::common::{conn_json, flow_json_with_map, stats_json};
use laravel::inertia::{self, props};
use open_engage_storage::channels::ChannelSummary;
use open_engage_storage::delivery as dstore;
use serde_json::{Value, json};

/// Safe configuration evidence for the catalog. No credential values, URLs
/// with secrets, tokens or customer data are ever collected here.
#[derive(Debug, Clone, Default)]
struct Indicators {
    /// Persisted five-channel summary rows; `None` when the read failed.
    channels: Option<Vec<ChannelSummary>>,
}

#[derive(Debug, Clone, Default)]
struct WebhookEvidence {
    active: i64,
    disabled: i64,
    last_tested_at: Option<String>,
    last_test_delivered: bool,
}

#[derive(Debug, Clone, Default)]
struct ProviderCounts {
    total: i64,
    connected: i64,
    attention: i64,
    tested_ok: i64,
    flow_errors: i64,
}

#[derive(Debug, Clone, Default)]
struct ConnectorCounts {
    by_provider: std::collections::HashMap<String, ProviderCounts>,
    read_failed: bool,
}

fn counts_from_connections(conns: &[dstore::ConnectionRecord]) -> ConnectorCounts {
    let mut cc = ConnectorCounts::default();
    for c in conns {
        let pc = cc.by_provider.entry(c.provider.clone()).or_default();
        pc.total += 1;
        if c.status == "connected" {
            pc.connected += 1;
            if c.last_test_status.as_deref() == Some("passed") {
                pc.tested_ok += 1;
            }
        }
        if c.status == "needs_attention" {
            pc.attention += 1;
        }
    }
    cc
}

fn account_word(n: i64) -> &'static str {
    if n == 1 { "account" } else { "accounts" }
}

fn connector_purpose(provider_id: &str) -> &'static str {
    match provider_id {
        "meta" => {
            "Sync segment audiences to Custom Audiences and forward conversion events to Pixel with deduplication."
        }
        "google_ads" => {
            "Sync SHA-256 hashed email and phone lists into Customer Match user lists via Offline User Data Jobs."
        }
        "tiktok" => {
            "Build TikTok Custom Audiences and send server events to Events API for ad optimization."
        }
        "google_analytics" => {
            "Forward server-side and offline conversion events into GA4 with user_id and custom parameters."
        }
        "hubspot" => {
            "Upsert contact properties from profile traits and map segments to CRM fields."
        }
        "mailchimp" => {
            "Sync audience segments to Mailchimp lists as subscribed or unsubscribed with merge fields."
        }
        "slack" => {
            "Post alerts to Slack channels when high-value users enter a segment or lifecycle event fires."
        }
        _ => "Sync data to this provider.",
    }
}

fn connector_cards(cc: &ConnectorCounts) -> Vec<Value> {
    let manifests = crate::http::handlers::connectors::catalog::manifests();
    let mut out = Vec::with_capacity(manifests.len());
    for m in &manifests {
        let provider_id = m["id"].as_str().unwrap_or_default().to_string();
        let pc = cc
            .by_provider
            .get(&provider_id)
            .cloned()
            .unwrap_or_default();
        let name = m["name"].as_str().unwrap_or_default().to_string();
        let provider_label = m["provider_label"].as_str().unwrap_or(&name).to_string();
        let supports_oauth = m["supports_oauth"].as_bool().unwrap_or(false);
        let status = if cc.read_failed {
            "unknown"
        } else if pc.total == 0 {
            "not_configured"
        } else if pc.tested_ok > 0 {
            "configured"
        } else {
            "configured_unverified"
        };
        let ui_status = if cc.read_failed {
            "unknown"
        } else if pc.total == 0 {
            "not_connected"
        } else if pc.attention + pc.flow_errors > 0 {
            "needs_attention"
        } else if pc.connected > 0 {
            "connected"
        } else {
            "configured"
        };
        let status_detail = if cc.read_failed {
            "Connector connections could not be read, so the status is unknown. Try again later."
                .to_string()
        } else if pc.total == 0 {
            "No account connected yet. Connect one to start syncing.".to_string()
        } else if pc.tested_ok > 0 {
            let flow_note = if pc.flow_errors > 0 {
                format!(" · {} flow(s) need attention", pc.flow_errors)
            } else {
                String::new()
            };
            format!(
                "Connected: {} {} · last test passed{}",
                pc.connected,
                account_word(pc.connected),
                flow_note
            )
        } else if pc.connected > 0 {
            format!(
                "Connected: {} {} · not yet verified with a passing test",
                pc.connected,
                account_word(pc.connected)
            )
        } else {
            format!(
                "{} {} configured · {} need attention",
                pc.total,
                account_word(pc.total),
                pc.attention + pc.flow_errors
            )
        };
        let capabilities_summary: Vec<String> = m["capabilities"]
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(|c| c["label"].as_str())
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();
        let keywords = format!(
            "{} connector marketplace third party ",
            m["keywords"].as_str().unwrap_or_default()
        );
        out.push(json!({
            "id": format!("connector-{provider_id}"),
            "name": name,
            "provider": provider_label,
            "category": m["category"].clone(),
            "direction": "Data out",
            "purpose": connector_purpose(&provider_id),
            "setup_method": if supports_oauth {
                "OAuth or manual token / API key in console"
            } else {
                "Token / API key in console (encrypted at rest)"
            },
            "status": status,
            "status_detail": status_detail,
            "evidence": "delivery.connector_connections rows and last recorded test (no live probe on page load)",
            "verification": if pc.tested_ok > 0 { "last_test_delivered" } else { "not_probed" },
            "data_exchanged": m["data_exchanged"].clone(),
            "prerequisites": m["prerequisites"].clone(),
            "instructions": m["instructions"].clone(),
            "action_href": format!("/integrations/setup?provider={provider_id}"),
            "action_label": if pc.total == 0 { "Connect" } else { "Add flow" },
            "requires_scope": "admin",
            "keywords": keywords,
            "entry_type": "connector",
            "connector_provider": provider_id,
            "ui_status": ui_status,
            "connected_count": pc.connected,
            "total_count": pc.total,
            "attention_count": pc.attention + pc.flow_errors,
            "capabilities_summary": capabilities_summary,
            "accent": m["accent"].clone(),
            "short": m["short"].clone(),
            "supports_oauth": supports_oauth,
            "oauth_configured": m["oauth_configured"].clone(),
            "manifest": m.clone(),
        }));
    }
    out
}

#[cfg(test)]
const ALLOWED_STATUSES: &[&str] = &[
    "available",
    "configured",
    "connected",
    "configured_unverified",
    "needs_attention",
    "not_configured",
    "unknown",
];

const CHANNEL_CARD_DEFS: [(ChannelKind, &str, &str, &str); 4] = [
    (ChannelKind::Email, "ses-email", "ses", "Email"),
    (ChannelKind::Sms, "twilio-sms", "twilio", "SMS"),
    (ChannelKind::Push, "push-notifications", "fcm", "Push"),
    (
        ChannelKind::InApp,
        "in-app-messages",
        "openengage_in_app",
        "In-app messages",
    ),
];

fn empty_webhook_bridge() -> open_engage_storage::channels::WebhookBridgeSummary {
    open_engage_storage::channels::WebhookBridgeSummary {
        active_destinations: 0,
        total_destinations: 0,
        tested_destinations: 0,
        passed_destinations: 0,
        last_tested_at: None,
        last_test_status: None,
    }
}

fn webhook_evidence(ind: &Indicators) -> Option<WebhookEvidence> {
    let rows = ind.channels.as_ref()?;
    let row = rows.iter().find(|r| r.channel == ChannelKind::Webhook)?;
    let bridge = row
        .webhook_bridge
        .clone()
        .unwrap_or_else(empty_webhook_bridge);
    Some(WebhookEvidence {
        active: bridge.active_destinations,
        disabled: (bridge.total_destinations - bridge.active_destinations).max(0),
        last_tested_at: bridge.last_tested_at.map(fmt_ts),
        last_test_delivered: bridge.passed_destinations > 0,
    })
}

fn channel_copy(channel: ChannelKind) -> (&'static str, Vec<&'static str>, Vec<&'static str>) {
    match channel {
        ChannelKind::Email => (
            "Send template email through a configured provider connection, with delivery \
             feedback updating the send ledger and suppressions.",
            vec![
                "A connected email provider with a verified sending identity",
                "Credentials saved under Channels (or supplied by the deployment environment)",
                "Inbound callbacks configured if you want bounce and complaint feedback",
            ],
            vec![
                "Open Channels, pick an email provider and save a connection.",
                "Send a test from the connection page to verify delivery works.",
                "Create an email template, preview it, then send a test message to yourself.",
            ],
        ),
        ChannelKind::Sms => (
            "Send template SMS through a configured provider connection, with opt-out and \
             carrier feedback handled as suppressions.",
            vec![
                "A connected SMS provider with a sending number",
                "Credentials saved under Channels (or supplied by the deployment environment)",
                "Inbound callbacks configured so opt-outs suppress the recipient automatically",
            ],
            vec![
                "Open Channels, pick an SMS provider and save a connection.",
                "Send a test from the connection page to verify credentials.",
                "Create an SMS template and send a test message that journey consent and caps allow.",
            ],
        ),
        ChannelKind::Push => (
            "Send push notifications to registered device tokens through a configured push provider.",
            vec![
                "A compatible push provider connection configured under Channels",
                "Devices registered through the SDK device API",
            ],
            vec![
                "Open Channels, choose a push provider and save a connection.",
                "Register a test device token, then send a push template to that profile.",
                "Check Delivery Logs; permanently rejected tokens are invalidated automatically.",
            ],
        ),
        ChannelKind::InApp => (
            "Store in-app messages in this workspace and serve them to your app over the \
             authenticated SDK/API.",
            vec!["An in-app template and a journey or API send that passes consent and caps"],
            vec![
                "Create an in-app template and add a send step to a journey (or use the messages API).",
                "Fetch messages for a test profile with the SDK/API and confirm read tracking.",
            ],
        ),
        ChannelKind::Webhook => (
            "Receive signed outbound events at your own HTTPS endpoint.",
            vec![],
            vec![],
        ),
    }
}

fn channel_card(
    ind: &Indicators,
    registry: Option<&ProviderRegistry>,
    channel: ChannelKind,
    id: &str,
    default_provider_key: &str,
    fallback_name: &str,
) -> Value {
    let row = ind
        .channels
        .as_ref()
        .and_then(|rows| rows.iter().find(|row| row.channel == channel));
    let (status, ui_status, verification, status_detail) = match row {
        None => (
            "unknown",
            "unknown",
            "not_probed",
            if ind.channels.is_none() {
                "Channel status could not be read, so the status is unknown. Try again later."
                    .to_string()
            } else {
                "Channel status is unavailable. Try again later.".to_string()
            },
        ),
        Some(row) if row.builtin => (
            "available",
            "builtin",
            "not_applicable",
            summary_detail(row, None, "builtin"),
        ),
        Some(row) => {
            let default_name = row
                .default_provider_key
                .as_deref()
                .map(|key| summary_provider_json(registry, key))
                .and_then(|p| p.get("name").and_then(Value::as_str).map(str::to_string));
            let native = summary_status(row);
            let detail = summary_detail(row, default_name.as_deref(), native);
            match native {
                "connected" => (
                    "connected",
                    "connected",
                    if row.default_last_test_status.as_deref() == Some("passed") {
                        "last_test_passed"
                    } else {
                        "last_test_delivered"
                    },
                    detail,
                ),
                "needs_attention" => ("needs_attention", "needs_attention", "not_probed", detail),
                "configured_unverified" => (
                    "configured_unverified",
                    "configured_unverified",
                    "not_probed",
                    detail,
                ),
                _ => ("not_configured", "not_connected", "not_probed", detail),
            }
        }
    };
    let provider_key = row
        .and_then(|row| row.default_provider_key.clone())
        .unwrap_or_else(|| default_provider_key.to_string());
    let manifest =
        registry.and_then(|reg| chcommon::manifest_lookup(reg, &provider_key, &json!({})));
    let name = manifest
        .as_ref()
        .map(|m| m.name.clone())
        .unwrap_or_else(|| fallback_name.to_string());
    let provider = manifest
        .as_ref()
        .map(|m| {
            if m.provider_label.trim().is_empty() {
                m.name.clone()
            } else {
                m.provider_label.clone()
            }
        })
        .unwrap_or_else(|| name.clone());
    let (logo, logo_key) = match &manifest {
        Some(m) => (json!(m.logo), json!(m.logo.key)),
        None => (Value::Null, Value::Null),
    };
    let accent = manifest
        .as_ref()
        .map(|m| m.accent.clone())
        .unwrap_or_else(|| "#64748B".to_string());
    let short = manifest
        .as_ref()
        .map(|m| m.short.clone())
        .unwrap_or_else(|| fallback_name.chars().take(4).collect());
    let sanitized_manifest = manifest.as_ref().map(sanitized_manifest_json);
    let (purpose, prerequisites, instructions) = channel_copy(channel);
    let action_href = if channel == ChannelKind::InApp {
        "/delivery-logs?channel=in_app".to_string()
    } else {
        format!("/channels/{}/setup", channel.as_str())
    };
    let action_label = if channel == ChannelKind::InApp {
        "Open in-app delivery logs"
    } else {
        "Configure channel"
    };
    let keywords = format!(
        "{} channel provider connection {} {} {}",
        chcommon::channel_label(channel),
        name,
        provider,
        channel.as_str()
    );
    json!({
        "id": id,
        "name": name,
        "provider": provider,
        "category": "Channels",
        "direction": "Data out",
        "channel": channel.as_str(),
        "provider_key": provider_key,
        "logo": logo,
        "logo_key": logo_key,
        "manifest": sanitized_manifest.unwrap_or(Value::Null),
        "purpose": purpose,
        "setup_method": "Provider connection managed under Channels (credentials encrypted at rest; environment-provided connections read-only)",
        "status": status,
        "status_detail": status_detail,
        "evidence": "Persisted delivery.channel_connections rows and delivery.destinations bridge summary (no live probe on page load).",
        "verification": verification,
        "data_exchanged": match channel {
            ChannelKind::Email => vec![
                "Rendered subject and body, recipient address resolved at send time",
                "List-Unsubscribe headers pointing back to this workspace",
            ],
            ChannelKind::Sms => vec![
                "Rendered message body and recipient number resolved at send time",
                "Nothing else: templates render server-side and bodies are not stored in the send ledger",
            ],
            ChannelKind::Push => vec![
                "Rendered title/body and your data payload, per device token",
                "Device tokens stay encrypted at rest and are only decrypted at send time",
            ],
            _ => vec![
                "Rendered title/body and data payload, stored per profile",
                "Read status updates from your app",
            ],
        },
        "prerequisites": prerequisites,
        "instructions": instructions,
        "action_href": action_href,
        "action_label": action_label,
        "requires_scope": "admin",
        "keywords": keywords,
        "accent": accent,
        "short": short,
        "default_provider_key": row.and_then(|row| row.default_provider_key.clone()),
        "ui_status": ui_status,
    })
}

/// The full catalog for one set of indicators. Pure so registry integrity
/// can be tested across every indicator combination without a database.
fn catalog(ind: &Indicators, registry: Option<&ProviderRegistry>) -> Vec<Value> {
    let webhook_evidence = webhook_evidence(ind);
    let (webhook_status, webhook_detail, webhook_evidence_text, webhook_verification) =
        match &webhook_evidence {
            None => (
                "unknown",
                "Destinations could not be read, so the webhook status is unknown. \
                 Try again later."
                    .to_string(),
                "Database read failed while loading this page.",
                "not_probed",
            ),
            Some(ev) if ev.active > 0 => {
                let test_note = if ev.last_test_delivered {
                    format!(
                        " A test delivery succeeded{} (see Destinations).",
                        ev.last_tested_at
                            .as_deref()
                            .map(|at| format!(" at {at}"))
                            .unwrap_or_default()
                    )
                } else {
                    " No successful test delivery is recorded yet; use Test on a \
                     destination to verify an endpoint."
                        .to_string()
                };
                (
                    "configured",
                    format!(
                        "{} active webhook destination(s), {} disabled.{}",
                        ev.active, ev.disabled, test_note
                    ),
                    "Counted from active rows in delivery.destinations, plus the \
                     last recorded test result per destination.",
                    if ev.last_test_delivered {
                        "last_test_delivered"
                    } else {
                        "not_probed"
                    },
                )
            }
            Some(ev) => (
                "not_configured",
                format!(
                    "No active webhook destination ({} disabled). Create one to \
                     receive signed outbound events.",
                    ev.disabled
                ),
                "Counted from rows in delivery.destinations.",
                "not_probed",
            ),
        };
    let mut entries = vec![
        json!({
            "id": "http-sdk-ingestion",
            "name": "HTTP API & SDK ingestion",
            "provider": "Open-Engage",
            "category": "Ingestion",
            "direction": "Data in",
            "purpose": "Send customer events and profile traits into this workspace from \
             your site, app or server.",
            "setup_method": "Issued API key + SDK or direct HTTP calls",
            "status": "available",
            "status_detail": "The ingestion API and the JavaScript, Rust, iOS and Android SDKs \
             ship with this deployment. No external account is needed.",
            "evidence": "Part of this deployment; requires a scoped API key.",
            "verification": "not_applicable",
            "data_exchanged": [
                "Events (name, timestamp, properties)",
                "Identify traits (profile attributes such as email or phone)",
            ],
            "prerequisites": [
                "An API key with the ingest:write scope, issued by an owner",
                "Stable message IDs if you retry sends (duplicates are de-duplicated)",
            ],
            "instructions": [
                "Issue a scoped key under Governance → API Keys (never paste a production key into example code or tickets).",
                "Install the SDK for your platform, or send a POST request to /v1/track with the key.",
                "Send one event, then confirm it under Profiles before wiring journeys.",
            ],
            "action_href": "/usage?tab=keys",
            "action_label": "Open API Keys",
            "requires_scope": "owner",
            "keywords": "track identify event api sdk javascript ios android server http collect"
        }),
        json!({
            "id": "file-imports",
            "name": "File imports",
            "provider": "Open-Engage",
            "category": "Ingestion",
            "direction": "Data in",
            "purpose": "Load existing profiles and events from CSV or NDJSON exports \
             (for example a migration from another engagement tool).",
            "setup_method": "Browser upload with a mapping preset or custom mapping",
            "status": "available",
            "status_detail": "Review a dry run to confirm column mappings before importing.",
            "evidence": "Built-in generic presets; no external connection is made.",
            "verification": "not_applicable",
            "data_exchanged": [
                "Profile identifiers and attributes from your file",
                "Historical events, if your mapping includes them",
            ],
            "prerequisites": [
                "An export file in CSV or NDJSON",
                "The import:manage scope to start a run",
            ],
            "instructions": [
                "Export profiles/events from the source tool as CSV or NDJSON.",
                "Start an import, pick a generic preset or map columns, and run the dry-run preview.",
                "Review unmapped columns and rejected rows, then run the real import.",
            ],
            "action_href": "/imports?create=1",
            "action_label": "Start an import",
            "requires_scope": "import:manage",
            "keywords": "csv ndjson upload migrate migration bulk profiles historical import"
        }),
        json!({
            "id": "signed-webhooks",
            "name": "Signed webhook destinations",
            "provider": "Open-Engage",
            "category": "Delivery",
            "direction": "Data out",
            "status": webhook_status,
            "status_detail": webhook_detail,
            "evidence": webhook_evidence_text,
            "verification": webhook_verification,
            "purpose": "Receive signed outbound events (journey and message lifecycle, \
             segment membership changes, profile deletions) at your own HTTPS endpoint.",
            "setup_method": "Create a destination in the console; secret shown once",
            "data_exchanged": [
                "Event IDs, types and timestamps",
                "Related journey, segment, message and user IDs (references only, no raw email or phone)",
                "A profile.deleted event when a profile is erased",
            ],
            "prerequisites": [
                "A public HTTPS endpoint you control (HTTP is only allowed to loopback in local development)",
                "The admin scope to create, test, rotate or disable a destination",
            ],
            "instructions": [
                "Create the destination under Destinations and copy the signing secret — it is shown only once.",
                "Verify signatures (HMAC) and de-duplicate on the event/delivery IDs.",
                "Use Test, then watch deliveries and replay failures from Delivery Logs.",
            ],
            "action_href": "/destinations",
            "action_label": "Open Destinations",
            "requires_scope": "admin",
            "keywords": "webhook http events outbound signed hmac endpoint notify integration"
        }),
    ];
    for (channel, id, default_provider_key, fallback_name) in CHANNEL_CARD_DEFS {
        entries.push(channel_card(
            ind,
            registry,
            channel,
            id,
            default_provider_key,
            fallback_name,
        ));
    }
    for e in &mut entries {
        if let Some(obj) = e.as_object_mut() {
            obj.insert("entry_type".to_string(), json!("builtin"));
        }
    }
    entries
}

pub(super) async fn integrations_index(
    state: Inject<ServiceState>,
    request: Request,
) -> laravel::Result<Page> {
    let svc = svc_or_500(&state).await?;
    let session = match gate(&request, &state).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let query = query_map(&request);
    let summary_result = cstore::channel_summary(&svc.pool).await;
    let (summary, summary_read_failed) = match summary_result {
        Ok(report) => (Some(report), false),
        Err(error) => {
            tracing::error!(%error, "integrations channel summary read failed");
            (None, true)
        }
    };
    let registry = open_engage_engine::channels::build_registry(&svc.pool)
        .await
        .map_err(|error| {
            tracing::warn!(%error, "integrations channel registry build failed");
        })
        .ok();
    let ind = Indicators {
        channels: summary.as_ref().map(|report| report.channels.clone()),
    };
    let conn_result = dstore::list_connections(&svc.pool).await;
    let conn_read_failed = conn_result.is_err();
    let connections: Vec<dstore::ConnectionRecord> = match &conn_result {
        Ok(v) => v.clone(),
        Err(error) => {
            tracing::error!(%error, "integrations connections read failed");
            Vec::new()
        }
    };
    let mut cc = counts_from_connections(&connections);
    cc.read_failed = conn_read_failed;
    let (flows, flows_unavailable) = match dstore::list_flows(&svc.pool, None, None).await {
        Ok(rows) => (rows, false),
        Err(error) => {
            tracing::warn!(%error, "integrations flows read failed");
            (Vec::new(), true)
        }
    };
    let conns_map: std::collections::HashMap<Uuid, dstore::ConnectionRecord> = connections
        .iter()
        .map(|c| (c.connection_id, c.clone()))
        .collect();
    for flow in &flows {
        if flow.last_error.is_some()
            && let Some(conn) = conns_map.get(&flow.connection_id)
        {
            cc.by_provider
                .entry(conn.provider.clone())
                .or_default()
                .flow_errors += 1;
        }
    }
    let (stats, stats_unavailable) = match dstore::delivery_stats(&svc.pool).await {
        Ok(stats) => (stats, false),
        Err(error) => {
            tracing::warn!(%error, "integrations delivery stats read failed");
            (dstore::DeliveryStats::default(), true)
        }
    };
    let connector_card_list = connector_cards(&cc);
    let builtin_cards = catalog(&ind, registry.as_ref());
    let connected_apps = (!conn_read_failed).then_some(
        connections
            .iter()
            .filter(|c| c.status == "connected")
            .count() as i64,
    );
    let active_flows = (!flows_unavailable)
        .then_some(flows.iter().filter(|f| f.status == "active").count() as i64);
    let connection_attention = (!conn_read_failed).then_some(
        connections
            .iter()
            .filter(|c| c.status == "needs_attention")
            .count() as i64,
    );
    let flow_attention = (!flows_unavailable)
        .then_some(flows.iter().filter(|f| f.last_error.is_some()).count() as i64);
    let delivery_attention = (!stats_unavailable).then_some(stats.needs_action + stats.retrying);
    let channel_attention = summary
        .as_ref()
        .map(|report| {
            report
                .channels
                .iter()
                .filter(|row| summary_status(row) == "needs_attention")
                .count() as i64
        })
        .filter(|_| !summary_read_failed);
    let needs_attention = match (
        connection_attention,
        flow_attention,
        delivery_attention,
        channel_attention,
    ) {
        (Some(c), Some(f), Some(d), Some(ch)) => Some(c + f + d + ch),
        (Some(c), Some(f), Some(d), None) if summary_read_failed => Some(c + f + d),
        _ => None,
    };
    let channel_summary_props = match (&summary, &summary_read_failed) {
        (Some(report), false) => summary_counts_json(report),
        _ => empty_summary_counts_json(),
    };
    Ok(inertia::render(
        "Dashboard/Integrations",
        props! {
            "integrations" => json!({
                "data": builtin_cards,
                "next_cursor": Value::Null,
            }),
            "connector_cards" => json!({
                "data": connector_card_list,
            }),
            "connections" => json!({
                "data": connections.iter().map(conn_json).collect::<Vec<_>>(),
            }),
            "flows" => json!({
                "data": flows.iter().map(|f| flow_json_with_map(f, &conns_map)).collect::<Vec<_>>(),
            }),
            "summary" => json!({
                "connected_apps": connected_apps,
                "active_flows": active_flows,
                "delivered_24h": (!stats_unavailable).then_some(stats.delivered_24h),
                "needs_attention": needs_attention,
                "attention": {
                    "connections": connection_attention,
                    "flows": flow_attention,
                    "deliveries": delivery_attention,
                    "channels": channel_attention,
                },
                "provider_channels_total": channel_summary_props["provider_channels_total"],
                "provider_channels_configured": channel_summary_props["provider_channels_configured"],
                "provider_channels_verified": channel_summary_props["provider_channels_verified"],
                "channels_total": channel_summary_props["channels_total"],
                "channels_connected": channel_summary_props["channels_connected"],
                "channels_needs_attention": channel_summary_props["channels_needs_attention"],
                "channels_configured": channel_summary_props["channels_configured"],
                "channels_unverified": channel_summary_props["channels_unverified"],
            }),
            "sync_stats" => if stats_unavailable { Value::Null } else { stats_json(&stats) },
            "roadmap" => json!(crate::http::handlers::connectors::catalog::roadmap_items()),
            "env" => open_engage_connectors::providers::oauth::env_status(),
            "indicators_unavailable" => summary_read_failed || conn_read_failed,
            "webhooks_unavailable" => summary_read_failed,
            "connections_unavailable" => conn_read_failed,
            "flows_unavailable" => flows_unavailable,
            "deliveries_unavailable" => stats_unavailable,
            "filters" => json!({
                "q": query.get("q").cloned().unwrap_or_default(),
                "category": query.get("category").cloned().unwrap_or_default(),
                "tab": query.get("tab").cloned().unwrap_or_default(),
                "connection_id": query.get("connection_id").cloned().unwrap_or_default(),
                "segment_id": query.get("segment_id").cloned().unwrap_or_default(),
            }),
            "session" => session_json(&session),
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;

    fn summary_row(channel: ChannelKind) -> ChannelSummary {
        let builtin = channel == ChannelKind::InApp;
        ChannelSummary {
            channel,
            connected: 0,
            pending: 0,
            needs_attention: 0,
            unverified: 0,
            total_connections: 0,
            configured: builtin,
            verified: builtin,
            test_passed: builtin,
            default_connection_id: None,
            default_connection_name: None,
            default_provider_key: builtin.then(|| "openengage_in_app".to_string()),
            default_credential_source: None,
            default_last_test_status: None,
            default_last_tested_at: None,
            default_health_status: None,
            enabled_route_count: 0,
            fallback_count: 0,
            builtin,
            builtin_status: builtin.then(|| "available".to_string()),
            default_is_environment: false,
            webhook_bridge: (channel == ChannelKind::Webhook).then(empty_webhook_bridge),
        }
    }

    fn default_rows() -> Vec<ChannelSummary> {
        ChannelKind::ALL.iter().map(|c| summary_row(*c)).collect()
    }

    fn indicators() -> Indicators {
        Indicators {
            channels: Some(default_rows()),
        }
    }

    fn registry() -> ProviderRegistry {
        ProviderRegistry::with_builtins().unwrap_or_else(|_| ProviderRegistry::new())
    }

    fn all_entries(ind: &Indicators, cc: &ConnectorCounts) -> Vec<Value> {
        let reg = registry();
        let mut v = connector_cards(cc);
        v.extend(catalog(ind, Some(&reg)));
        v
    }

    fn by_id(entries: &[Value]) -> std::collections::HashMap<&str, &Value> {
        entries
            .iter()
            .map(|e| (e["id"].as_str().unwrap_or_default(), e))
            .collect()
    }

    fn assert_registry_sound(entries: &[Value]) {
        let mut ids = Vec::new();
        for e in entries {
            let id = e["id"].as_str().unwrap_or_default();
            assert!(!id.is_empty());
            ids.push(id);
            assert!(ALLOWED_STATUSES.contains(&e["status"].as_str().unwrap_or("")));
            assert!(e["action_href"].as_str().unwrap_or("").starts_with('/'));
            for key in [
                "name",
                "provider",
                "category",
                "direction",
                "purpose",
                "setup_method",
                "status_detail",
                "evidence",
                "verification",
                "action_label",
                "keywords",
            ] {
                assert!(
                    !e[key].as_str().unwrap_or("").is_empty(),
                    "{id} missing {key}"
                );
            }
            for key in ["data_exchanged", "prerequisites", "instructions"] {
                let list = e[key].as_array().map(Vec::as_slice).unwrap_or_default();
                assert!(!list.is_empty(), "{id} empty {key}");
                assert!(list.iter().all(|v| !v.as_str().unwrap_or("").is_empty()));
            }
        }
        ids.sort();
        ids.dedup();
        assert_eq!(ids.len(), entries.len(), "duplicate catalog ids");
        // No credential material may ever be serialized into console props.
        let text = serde_json::to_string(entries).unwrap_or_default();
        for forbidden in [
            "signing_secret",
            "auth_token",
            "secret_access",
            "client_secret",
            "credentials_ciphertext",
            "server_key",
        ] {
            assert!(!text.contains(forbidden), "leaked {forbidden}");
        }
    }

    #[test]
    fn registry_sound_when_nothing_configured() {
        let entries = all_entries(&indicators(), &ConnectorCounts::default());
        assert_eq!(entries.len(), 14);
        assert_registry_sound(&entries);
        let by_id = by_id(&entries);
        assert_eq!(by_id["signed-webhooks"]["status"], "not_configured");
        assert_eq!(by_id["ses-email"]["status"], "not_configured");
        assert_eq!(by_id["ses-email"]["ui_status"], "not_connected");
        assert_eq!(by_id["twilio-sms"]["status"], "not_configured");
        assert_eq!(by_id["push-notifications"]["status"], "not_configured");
        assert_eq!(by_id["http-sdk-ingestion"]["status"], "available");
        assert_eq!(by_id["in-app-messages"]["status"], "available");
        assert_eq!(by_id["in-app-messages"]["ui_status"], "builtin");
        assert_eq!(by_id["http-sdk-ingestion"]["entry_type"], "builtin");
        assert_eq!(by_id["ses-email"]["entry_type"], "builtin");
        assert_eq!(by_id["ses-email"]["channel"], "email");
        assert_eq!(by_id["ses-email"]["action_href"], "/channels/email/setup");
        assert_eq!(
            by_id["in-app-messages"]["action_href"],
            "/delivery-logs?channel=in_app"
        );
        assert_eq!(by_id["ses-email"]["logo_key"], "ses");
        assert!(by_id["ses-email"]["manifest"].is_object());
        for provider in [
            "meta",
            "google_ads",
            "tiktok",
            "google_analytics",
            "hubspot",
            "mailchimp",
            "slack",
        ] {
            let key = format!("connector-{provider}");
            let card = by_id[key.as_str()];
            assert_eq!(card["status"], "not_configured", "{key}");
            assert_eq!(card["ui_status"], "not_connected", "{key}");
            assert_eq!(card["entry_type"], "connector", "{key}");
            assert_eq!(card["connector_provider"], provider, "{key}");
        }
    }

    #[test]
    fn connector_cards_reflect_configured_and_attention() {
        let mut cc = ConnectorCounts::default();
        cc.by_provider.insert(
            "meta".to_string(),
            ProviderCounts {
                total: 1,
                connected: 1,
                attention: 0,
                tested_ok: 1,
                flow_errors: 0,
            },
        );
        cc.by_provider.insert(
            "tiktok".to_string(),
            ProviderCounts {
                total: 1,
                connected: 0,
                attention: 1,
                tested_ok: 0,
                flow_errors: 0,
            },
        );
        let entries = all_entries(&indicators(), &cc);
        assert_registry_sound(&entries);
        let map = by_id(&entries);
        assert_eq!(map["connector-meta"]["status"], "configured");
        assert_eq!(map["connector-meta"]["ui_status"], "connected");
        assert_eq!(map["connector-meta"]["connected_count"], 1);
        assert_eq!(map["connector-tiktok"]["ui_status"], "needs_attention");
    }

    #[test]
    fn connector_cards_flag_flow_errors_even_when_connected() {
        let mut cc = ConnectorCounts::default();
        cc.by_provider.insert(
            "meta".to_string(),
            ProviderCounts {
                total: 1,
                connected: 1,
                attention: 0,
                tested_ok: 1,
                flow_errors: 2,
            },
        );
        let entries = connector_cards(&cc);
        let map = by_id(&entries);
        assert_eq!(map["connector-meta"]["ui_status"], "needs_attention");
        assert_eq!(map["connector-meta"]["attention_count"], 2);
        assert!(
            map["connector-meta"]["status_detail"]
                .as_str()
                .unwrap_or_default()
                .contains("2 flow(s) need attention")
        );
    }

    #[test]
    fn registry_sound_when_summary_unreadable() {
        let ind = Indicators { channels: None };
        let cc = ConnectorCounts {
            read_failed: true,
            ..Default::default()
        };
        let entries = all_entries(&ind, &cc);
        assert_registry_sound(&entries);
        let map = by_id(&entries);
        assert_eq!(map["ses-email"]["status"], "unknown");
        assert_eq!(map["ses-email"]["ui_status"], "unknown");
        assert_eq!(map["signed-webhooks"]["status"], "unknown");
        assert_eq!(map["connector-meta"]["status"], "unknown");
        assert!(
            map["push-notifications"]["status_detail"]
                .as_str()
                .unwrap_or_default()
                .contains("could not be read")
        );
    }

    #[test]
    fn channel_cards_map_summary_statuses() {
        let mut rows = default_rows();
        for row in &mut rows {
            match row.channel {
                ChannelKind::Email => {
                    row.connected = 1;
                    row.total_connections = 1;
                    row.configured = true;
                    row.verified = true;
                    row.test_passed = true;
                    row.default_provider_key = Some("postmark".to_string());
                    row.default_connection_name = Some("Main email".to_string());
                    row.default_last_test_status = Some("passed".to_string());
                    row.default_credential_source = Some("database".to_string());
                }
                ChannelKind::Sms => {
                    row.needs_attention = 1;
                    row.total_connections = 1;
                    row.configured = true;
                    row.default_provider_key = Some("twilio".to_string());
                }
                ChannelKind::Push => {
                    row.unverified = 1;
                    row.total_connections = 1;
                    row.configured = true;
                    row.default_provider_key = Some("fcm".to_string());
                }
                _ => {}
            }
        }
        let ind = Indicators {
            channels: Some(rows),
        };
        let reg = registry();
        let entries = catalog(&ind, Some(&reg));
        let map = by_id(&entries);
        assert_eq!(map["ses-email"]["status"], "connected");
        assert_eq!(map["ses-email"]["verification"], "last_test_passed");
        assert_eq!(map["ses-email"]["provider_key"], "postmark");
        assert_eq!(map["ses-email"]["name"], "Postmark");
        assert_eq!(map["twilio-sms"]["status"], "needs_attention");
        assert_eq!(map["push-notifications"]["status"], "configured_unverified");
        assert_eq!(map["in-app-messages"]["status"], "available");
        assert_eq!(map["in-app-messages"]["ui_status"], "builtin");
    }

    #[test]
    fn webhook_status_distinguishes_active_and_last_test() {
        let mut rows = default_rows();
        assert!(rows.iter().any(|r| r.channel == ChannelKind::Webhook));
        let Some(webhook) = rows.iter_mut().find(|r| r.channel == ChannelKind::Webhook) else {
            return;
        };
        webhook.webhook_bridge = Some(open_engage_storage::channels::WebhookBridgeSummary {
            active_destinations: 2,
            total_destinations: 3,
            tested_destinations: 1,
            passed_destinations: 1,
            last_tested_at: Some(
                DateTime::parse_from_rfc3339("2026-12-29T10:00:00Z")
                    .map(|d| d.with_timezone(&Utc))
                    .unwrap_or_else(|_| Utc::now()),
            ),
            last_test_status: Some("passed".to_string()),
        });
        let entries = catalog(
            &Indicators {
                channels: Some(rows),
            },
            Some(&registry()),
        );
        let wh = entries
            .iter()
            .find(|e| e["id"] == "signed-webhooks")
            .unwrap_or(&Value::Null);
        assert_eq!(wh["status"], "configured");
        assert_eq!(wh["verification"], "last_test_delivered");
        assert!(
            wh["status_detail"]
                .as_str()
                .unwrap_or_default()
                .contains("A test delivery succeeded")
        );
        assert!(
            wh["status_detail"]
                .as_str()
                .unwrap_or_default()
                .contains("1 disabled")
        );
    }
}
