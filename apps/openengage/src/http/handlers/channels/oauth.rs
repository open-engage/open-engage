use super::common::*;
use crate::services::ServiceState;

use crate::http::handlers::common::{query_param, service_unavailable};
use chrono::Utc;
use open_engage_connectors::channels::oauth::verify_oauth_state;
use open_engage_connectors::channels::types::OAuthStatus;
use open_engage_domain::ChannelKind;
use open_engage_domain::Scope;

fn redirect(location: String) -> Response {
    json_resp(json!({}), 302).with_header("location", location)
}

fn setup_error_redirect(channel: ChannelKind, provider_key: &str, code: &str) -> Response {
    redirect(format!(
        "/channels/{}/setup?provider={}&oauth=error&code={}",
        channel.as_str(),
        urlencode(provider_key),
        urlencode(code)
    ))
}

fn state_error_redirect(code: &str) -> Response {
    redirect(format!("/channels?oauth=error&code={}", urlencode(code)))
}

pub(crate) async fn start(request: &Request, state: &ServiceState) -> Result<Response, Response> {
    let _principal = authorize_scope(request, Scope::Admin, state).await?;
    let provider_key = route_param(request, "provider_key");
    let Some(channel_raw) = query_param(request, "channel") else {
        return Err(invalid_channel());
    };
    let channel = ChannelKind::parse(&channel_raw).ok_or_else(invalid_channel)?;
    let svc = svc_or_internal(state).await?;
    let registry = registry_or_internal(&svc.pool).await?;
    let adapter = registry
        .resolve(provider_key, channel, &json!({}))
        .map_err(|error| provider_error_response(&error, &json!({})))?;
    let manifest = adapter.manifest();
    let oauth = manifest.oauth.unwrap_or(OAuthStatus::UNSUPPORTED);
    if !oauth.supported {
        return Err(prob(
            422,
            "provider_unsupported_capability",
            "Unprocessable Entity",
            "this provider does not support OAuth",
        ));
    }
    if !oauth.configured {
        return Err(prob(
            422,
            "oauth_not_configured",
            "Unprocessable Entity",
            "OAuth app credentials are not configured for this provider",
        ));
    }
    // W2 manifests currently expose only OAuth status, not authorize/token
    // endpoints; no provider can complete an authorize redirect yet.
    Err(prob(
        422,
        "provider_unsupported_capability",
        "Unprocessable Entity",
        "provider OAuth authorization endpoints are not available",
    ))
}

pub(crate) async fn callback(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let svc = svc_or_internal(state).await?;
    let q = query_map(request);
    let Some(state_token) = q.get("state").filter(|value| !value.trim().is_empty()) else {
        return Ok(state_error_redirect("oauth_state_invalid"));
    };
    let state =
        match verify_oauth_state(&svc.config.master_key, state_token, Utc::now().timestamp()) {
            Ok(state) => state,
            Err(_) => return Ok(state_error_redirect("oauth_state_invalid")),
        };
    // INT-003: configured public callback URL validation (no open redirect).
    if let Ok(expected_base) = std::env::var("OPENENGAGE_PUBLIC_URL") {
        let expected = expected_base.trim().trim_end_matches('/');
        let actual = public_base_url(request);
        if !expected.is_empty() && expected != actual.trim_end_matches('/') {
            tracing::warn!("channel oauth callback base URL does not match configured public URL");
            return Ok(state_error_redirect("oauth_redirect_mismatch"));
        }
    }
    // INT-003: single-use state consumption (atomic insert-once).
    let state_key = format!(
        "channel:{}:{}:{}",
        state.provider_key,
        state.channel.as_str(),
        state.nonce
    );
    match open_engage_storage::channels::consume_oauth_state_once(
        &svc.pool,
        &state_key,
        Utc::now() + chrono::Duration::seconds(600),
    )
    .await
    {
        Ok(true) => {}
        Ok(false) => return Ok(state_error_redirect("oauth_state_reused")),
        Err(error) => {
            tracing::warn!(%error, "channel oauth state consumption failed");
            return Ok(service_unavailable("oauth callback unavailable"));
        }
    }
    if q.get("error").is_some_and(|value| !value.trim().is_empty()) {
        return Ok(setup_error_redirect(
            state.channel,
            &state.provider_key,
            "oauth_exchange_failed",
        ));
    }
    let registry = match open_engage_engine::channels::build_registry(&svc.pool).await {
        Ok(registry) => registry,
        Err(error) => {
            tracing::warn!(%error, "channel oauth callback registry build failed");
            return Ok(service_unavailable("oauth callback unavailable"));
        }
    };
    let manifest = registry
        .resolve(&state.provider_key, state.channel, &json!({}))
        .map(|adapter| adapter.manifest());
    let Ok(manifest) = manifest else {
        return Ok(setup_error_redirect(
            state.channel,
            &state.provider_key,
            "provider_unsupported_capability",
        ));
    };
    let oauth = manifest.oauth.unwrap_or(OAuthStatus::UNSUPPORTED);
    if !oauth.supported || !oauth.configured {
        return Ok(setup_error_redirect(
            state.channel,
            &state.provider_key,
            "provider_unsupported_capability",
        ));
    }
    if q.get("code").is_none_or(|value| value.trim().is_empty()) {
        return Ok(setup_error_redirect(
            state.channel,
            &state.provider_key,
            "oauth_exchange_failed",
        ));
    }
    Ok(setup_error_redirect(
        state.channel,
        &state.provider_key,
        "oauth_exchange_failed",
    ))
}
