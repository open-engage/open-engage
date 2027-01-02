use super::common::*;
use crate::services::ServiceState;

use open_engage_domain::Scope;

pub(crate) async fn providers(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let _principal = authorize_scope(request, Scope::Read, state).await?;
    let channel = channel_from_route(request)?;
    let svc = svc_or_internal(state).await?;
    let registry = registry_or_internal(&svc.pool).await?;
    let manifests = registry.manifests_for_channel(channel, false);
    let data: Vec<Value> = manifests.iter().map(manifest_json).collect();
    Ok(json_resp(
        json!({
            "channel": channel.as_str(),
            "channel_label": channel_label(channel),
            "count": data.len(),
            "data": data,
        }),
        200,
    ))
}
