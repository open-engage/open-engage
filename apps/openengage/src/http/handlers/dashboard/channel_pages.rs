//! Channel page shells: the Channels and ChannelSetup Inertia pages fetch
//! their data from the `/v1/channels` API, so the server only gates access
//! and provides the initial summary/session props.

use super::*;

use crate::http::handlers::channels::summary as channel_summary;
use crate::http::handlers::common::route_param;

async fn channels_summary(svc: &Services) -> Option<Value> {
    let report = match cstore::channel_summary(&svc.pool).await {
        Ok(report) => report,
        Err(error) => {
            tracing::error!(%error, "channels page summary read failed");
            return None;
        }
    };
    let registry = match open_engage_engine::channels::build_registry(&svc.pool).await {
        Ok(registry) => registry,
        Err(error) => {
            tracing::warn!(%error, "channels page registry build failed");
            return None;
        }
    };
    Some(channel_summary::report_json(&report, &registry))
}

pub(super) async fn channels_index(
    state: Inject<ServiceState>,
    request: Request,
) -> laravel::Result<Page> {
    let svc = svc_or_500(&state).await?;
    let session = match gate(&request, &state).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let summary = channels_summary(&svc).await;
    Ok(inertia::render(
        "Dashboard/Channels",
        props! {
            "summary" => json!(summary),
            "session" => session_json(&session),
        },
    ))
}

pub(super) async fn channel_setup_index(
    state: Inject<ServiceState>,
    request: Request,
) -> laravel::Result<Page> {
    let session = match gate(&request, &state).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let channel = route_param(&request, "channel").to_string();
    let query = query_map(&request);
    Ok(inertia::render(
        "Dashboard/ChannelSetup",
        props! {
            "channel" => channel,
            "provider" => json!(query.get("provider")),
            "connection_id" => json!(query.get("connection_id")),
            "session" => session_json(&session),
        },
    ))
}
