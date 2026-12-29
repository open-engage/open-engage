//! Integrations directory: a read-only, curated catalog over the
//! paths that already work. Viewing this page never sends data anywhere and
//! never probes a provider. Statuses report configuration *evidence* only:
//! environment presence for operator-set providers, active destinations and
//! the last recorded test for webhooks, and `unknown` when a read failed.
//! Setup, test, rotation and disablement stay on the pages linked per entry.

use super::*;
use crate::http::handlers::connectors::common::{conn_json, flow_json_with_map, stats_json};
use laravel::inertia::{self, props};
use open_engage_storage::delivery as dstore;
use serde_json::{Value, json};

/// Safe configuration evidence for the catalog. No credential values, URLs
/// with secrets, tokens or customer data are ever collected here.
#[derive(Debug, Clone, Default)]
struct Indicators {
    ses: bool,
    twilio: bool,
    fcm: bool,
    apns: bool,
    /// `None` = the destinations read failed, so webhook status is unknown.
    webhooks: Option<WebhookEvidence>,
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
    "configured_unverified",
    "not_configured",
    "unknown",
];

/// The full catalog for one set of indicators. Pure so registry integrity
/// can be tested across every indicator combination without a database.
fn catalog(ind: &Indicators) -> Vec<Value> {
    let (webhook_status, webhook_detail, webhook_evidence, webhook_verification) =
        match &ind.webhooks {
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
    let push_detail = match (ind.fcm, ind.apns) {
        (true, true) => {
            "FCM and APNs credentials are present in the environment. Connectivity \
             is not probed and no test is sent from this page."
        }
        (true, false) => {
            "FCM credentials are present; APNs credentials are not set in the \
             environment. Connectivity is not probed."
        }
        (false, true) => {
            "APNs credentials are present; FCM credentials are not set in the \
             environment. Connectivity is not probed."
        }
        (false, false) => {
            "No FCM or APNs credentials are set in the environment. Push sends \
             fail as unconfigured until a deployment operator sets them and \
             restarts the process."
        }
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
            "purpose": "Receive signed outbound events (journey and message lifecycle, \
             segment membership changes, profile deletions) at your own HTTPS endpoint.",
            "setup_method": "Create a destination in the console; secret shown once",
            "status": webhook_status,
            "status_detail": webhook_detail,
            "evidence": webhook_evidence,
            "verification": webhook_verification,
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
        json!({
            "id": "ses-email",
            "name": "Email sending (Amazon SES)",
            "provider": "Amazon SES",
            "category": "Channels",
            "direction": "Data out",
            "purpose": "Send template email through your own AWS SES identity, with bounce \
             and complaint feedback suppressing recipients.",
            "setup_method": "Deployment environment variables (operator-set, restart required)",
            "status": (if ind.ses {
                "configured_unverified"
            } else {
                "not_configured"
            }),
            "status_detail": (if ind.ses {
                "SES credentials are present in the environment. Connectivity is \
                 not probed from this page, so this does not prove delivery works."
            } else {
                "No SES credentials are set in the environment. Email sends fail \
                 as unconfigured until a deployment operator sets them and \
                 restarts the process."
            }),
            "evidence": "Environment presence only; values are never shown.",
            "verification": "not_probed",
            "data_exchanged": [
                "Rendered subject and body, recipient address resolved at send time",
                "List-Unsubscribe headers pointing back to this workspace",
            ],
            "prerequisites": [
                "An AWS account with SES access and a verified sending identity",
                "OPENENGAGE_SES_* (or AWS_*) credentials set by the deployment operator",
                "SNS topic configuration if you want bounce/complaint feedback",
            ],
            "instructions": [
                "Have the deployment operator set the SES environment variables and restart the process.",
                "Create an email template, preview it, then send a test message to yourself.",
                "Check Sends and Delivery Logs for acceptance, bounces and suppressions.",
            ],
            "action_href": "/sends",
            "action_label": "Open Sends",
            "requires_scope": "admin",
            "keywords": "email mail ses aws transactional"
        }),
        json!({
            "id": "twilio-sms",
            "name": "SMS sending (Twilio)",
            "provider": "Twilio",
            "category": "Channels",
            "direction": "Data out",
            "purpose": "Send template SMS through your own Twilio number, with opt-out and \
             carrier feedback handled as suppressions.",
            "setup_method": "Deployment environment variables (operator-set, restart required)",
            "status": (if ind.twilio {
                "configured_unverified"
            } else {
                "not_configured"
            }),
            "status_detail": (if ind.twilio {
                "Twilio credentials are present in the environment. Connectivity \
                 is not probed from this page, so this does not prove delivery works."
            } else {
                "No Twilio credentials are set in the environment. SMS sends fail \
                 as unconfigured until a deployment operator sets them and \
                 restarts the process."
            }),
            "evidence": "Environment presence only; values are never shown.",
            "verification": "not_probed",
            "data_exchanged": [
                "Rendered message body and recipient number resolved at send time",
                "Nothing else: templates render server-side and bodies are not stored in the send ledger",
            ],
            "prerequisites": [
                "A Twilio account, number and credentials (account SID, auth token, from-number)",
                "TWILIO_* variables set by the deployment operator; the auth token also verifies status callbacks",
            ],
            "instructions": [
                "Have the deployment operator set the Twilio environment variables and restart the process.",
                "Create an SMS template and send a test message that journey consent and caps allow.",
                "Check Sends and Delivery Logs; STOP replies suppress the recipient automatically.",
            ],
            "action_href": "/sends",
            "action_label": "Open Sends",
            "requires_scope": "admin",
            "keywords": "sms text twilio phone message mobile"
        }),
        json!({
            "id": "push-notifications",
            "name": "Push notifications (FCM / APNs)",
            "provider": "Google FCM / Apple APNs",
            "category": "Channels",
            "direction": "Data out",
            "purpose": "Send push notifications to registered device tokens.",
            "setup_method": "Deployment environment variables (operator-set, restart required)",
            "status": (if ind.fcm || ind.apns {
                "configured_unverified"
            } else {
                "not_configured"
            }),
            "status_detail": push_detail,
            "evidence": "Environment presence per provider; values are never shown.",
            "verification": "not_probed",
            "data_exchanged": [
                "Rendered title/body and your data payload, per device token",
                "Device tokens stay encrypted at rest and are only decrypted at send time",
            ],
            "prerequisites": [
                "A compatible push provider. The FCM adapter uses a legacy server key. Check compatibility before relying on push delivery.",
                "Devices registered through the SDK device API",
            ],
            "instructions": [
                "Have the deployment operator set the FCM/APNs environment variables and restart the process.",
                "Register a test device token, then send a push template to that profile.",
                "Check Delivery Logs; permanently rejected tokens are invalidated automatically.",
            ],
            "action_href": "/delivery-logs?channel=push",
            "action_label": "Open push delivery logs",
            "requires_scope": "admin",
            "keywords": "push notification fcm apns firebase apple google mobile device"
        }),
        json!({
            "id": "in-app-messages",
            "name": "In-app messages",
            "provider": "Open-Engage",
            "category": "Channels",
            "direction": "Data out",
            "purpose": "Store in-app messages in this workspace and serve them to your app \
             over the authenticated SDK/API.",
            "setup_method": "Built in — journey/API sends only, no external provider",
            "status": "available",
            "status_detail": "Available without external credentials. Messages are stored in \
             PostgreSQL and read back by your app with the profile's key.",
            "evidence": "Database-backed channel in this deployment.",
            "verification": "not_applicable",
            "data_exchanged": [
                "Rendered title/body and data payload, stored per profile",
                "Read status updates from your app",
            ],
            "prerequisites": ["An in-app template and a journey or API send that passes consent and caps"],
            "instructions": [
                "Create an in-app template and add a send step to a journey (or use the messages API).",
                "Fetch messages for a test profile with the SDK/API and confirm read tracking.",
            ],
            "action_href": "/delivery-logs?channel=in_app_webhook",
            "action_label": "Open in-app delivery logs",
            "requires_scope": "admin",
            "keywords": "in-app inbox message sdk app internal"
        }),
    ];
    for e in &mut entries {
        if let Some(obj) = e.as_object_mut() {
            obj.insert("entry_type".to_string(), json!("builtin"));
        }
    }
    entries
}

pub(super) async fn integrations_index(request: Request) -> laravel::Result<Page> {
    let svc = svc_or_500().await?;
    let session = match gate(&request, svc).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let query = query_map(&request);
    let env = provider_env_status();
    let (webhooks, indicators_unavailable) = match dstore::destination_summary(&svc.pool).await {
        Ok((active, disabled, last_success)) => (
            Some(WebhookEvidence {
                active,
                disabled,
                last_tested_at: last_success.map(fmt_ts),
                last_test_delivered: last_success.is_some(),
            }),
            false,
        ),
        Err(error) => {
            tracing::error!(%error, "integrations destinations read failed");
            (None, true)
        }
    };
    let ind = Indicators {
        ses: env.ses,
        twilio: env.twilio,
        fcm: env.fcm,
        apns: env.apns,
        webhooks,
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
    let builtin_cards = catalog(&ind);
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
    let needs_attention = match (connection_attention, flow_attention, delivery_attention) {
        (Some(c), Some(f), Some(d)) => Some(c + f + d),
        _ => None,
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
                },
            }),
            "sync_stats" => if stats_unavailable { Value::Null } else { stats_json(&stats) },
            "roadmap" => json!(crate::http::handlers::connectors::catalog::roadmap_items()),
            "env" => open_engage_connectors::providers::oauth::env_status(),
            "indicators_unavailable" => indicators_unavailable || conn_read_failed,
            "webhooks_unavailable" => indicators_unavailable,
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

    fn indicators(webhooks: Option<WebhookEvidence>) -> Indicators {
        Indicators {
            ses: false,
            twilio: false,
            fcm: false,
            apns: false,
            webhooks,
        }
    }

    fn all_entries(ind: &Indicators, cc: &ConnectorCounts) -> Vec<Value> {
        let mut v = connector_cards(cc);
        v.extend(catalog(ind));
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
        ] {
            assert!(!text.contains(forbidden), "leaked {forbidden}");
        }
    }

    #[test]
    fn registry_sound_when_nothing_configured() {
        let entries = all_entries(
            &indicators(Some(WebhookEvidence::default())),
            &ConnectorCounts::default(),
        );
        assert_eq!(entries.len(), 14);
        assert_registry_sound(&entries);
        let by_id = by_id(&entries);
        assert_eq!(by_id["signed-webhooks"]["status"], "not_configured");
        assert_eq!(by_id["ses-email"]["status"], "not_configured");
        assert_eq!(by_id["twilio-sms"]["status"], "not_configured");
        assert_eq!(by_id["push-notifications"]["status"], "not_configured");
        assert_eq!(by_id["http-sdk-ingestion"]["status"], "available");
        assert_eq!(by_id["in-app-messages"]["status"], "available");
        assert_eq!(by_id["http-sdk-ingestion"]["entry_type"], "builtin");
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
        let entries = all_entries(&indicators(Some(WebhookEvidence::default())), &cc);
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
    fn registry_sound_when_configured_and_destinations_unreadable() {
        let mut ind = indicators(None);
        ind.ses = true;
        ind.twilio = true;
        ind.fcm = true;
        let cc = ConnectorCounts {
            read_failed: true,
            ..Default::default()
        };
        let entries = all_entries(&ind, &cc);
        assert_registry_sound(&entries);
        let map = by_id(&entries);
        assert_eq!(map["ses-email"]["status"], "configured_unverified");
        assert_eq!(map["signed-webhooks"]["status"], "unknown");
        assert_eq!(map["connector-meta"]["status"], "unknown");
        assert!(
            map["push-notifications"]["status_detail"]
                .as_str()
                .unwrap_or_default()
                .contains("APNs credentials are not set")
        );
    }

    #[test]
    fn webhook_status_distinguishes_active_and_last_test() {
        let ev = WebhookEvidence {
            active: 2,
            disabled: 1,
            last_tested_at: Some("2026-12-29T10:00:00Z".to_string()),
            last_test_delivered: true,
        };
        let entries = catalog(&indicators(Some(ev)));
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
    }
}
