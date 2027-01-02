use crate::services::ServiceState;
use std::collections::BTreeMap;

use open_engage_connectors::channels::RawCallback;
use open_engage_engine::channels::CallbackOutcome;
use uuid::Uuid;

use super::common::*;

use crate::http::handlers::common::{
    body_bytes, prob, query_map, route_param, service_unavailable, svc_or_unavailable,
};

const MAX_CALLBACK_BODY: usize = 1_048_576;

fn title_for_status(status: u16) -> &'static str {
    match status {
        400 => "Bad Request",
        401 => "Unauthorized",
        404 => "Not Found",
        503 => "Service Unavailable",
        _ => "Bad Request",
    }
}

fn safe_callback_detail(code: &str) -> &'static str {
    match code {
        "connection_not_found" => "connection not found",
        "invalid_provider" => "provider not found",
        "callback_provider_mismatch" => "callback provider does not match connection",
        "callback_signature_invalid" => "provider signature verification failed",
        "invalid_callback_payload" => "invalid callback payload",
        "provider_config_invalid" => "provider configuration error",
        "storage_unavailable" => "callback storage unavailable",
        "callback_apply_failed" => "callback apply failed",
        _ => "callback rejected",
    }
}

fn not_found() -> Response {
    prob(
        404,
        "connection_not_found",
        "Not Found",
        "connection not found",
    )
}

pub(crate) async fn provider_callback(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let provider_key = route_param(request, "provider_key").to_string();
    let connection_id =
        Uuid::parse_str(route_param(request, "connection_id")).map_err(|_| not_found())?;
    let body = body_bytes(request);
    if body.len() > MAX_CALLBACK_BODY {
        return Err(prob(
            413,
            "payload_too_large",
            "Payload Too Large",
            "body exceeds 1048576 bytes",
        ));
    }
    let path = request.path().to_string();
    let query_string = request.uri().query().unwrap_or("");
    let path_and_query = if query_string.is_empty() {
        path.clone()
    } else {
        format!("{path}?{query_string}")
    };
    let base = public_base_url(request);
    let query: BTreeMap<String, String> = query_map(request).into_iter().collect();
    let raw = RawCallback {
        headers: btree_headers(request),
        query,
        body: body.to_vec(),
        method: request.method().as_str().to_string(),
        path,
        url: format!("{}{}", base.trim_end_matches('/'), path_and_query),
    };
    let svc = svc_or_unavailable(state, "database unavailable").await?;
    let registry = open_engage_engine::channels::build_registry(&svc.pool)
        .await
        .map_err(|error| {
            tracing::warn!(%error, "channel callback registry build failed");
            service_unavailable("database unavailable")
        })?;
    match open_engage_engine::channels::apply_provider_callback(
        &svc.pool,
        &svc.config,
        &registry,
        &provider_key,
        connection_id,
        &raw,
    )
    .await
    {
        Ok(CallbackOutcome::Applied { events }) => Ok(json_resp(
            json!({
                "received": true,
                "applied": true,
                "duplicate": false,
                "events": events,
            }),
            200,
        )),
        Ok(CallbackOutcome::Duplicate) => Ok(json_resp(
            json!({
                "received": true,
                "applied": false,
                "duplicate": true,
                "events": 0,
            }),
            200,
        )),
        Err(error) => {
            let status = error.http_status();
            let code = error.code();
            let detail = safe_callback_detail(code);
            if let Err(audit_error) = write_audit(
                &svc.pool,
                "provider_event.rejected",
                "system",
                None,
                "channel_connection",
                &connection_id.to_string(),
                &json!({
                    "provider_key": provider_key,
                    "connection_id": connection_id.to_string(),
                    "code": code,
                    "status": status,
                }),
            )
            .await
            {
                tracing::warn!(%audit_error, "provider_event.rejected audit write failed");
            }
            Err(prob(status, code, title_for_status(status), detail))
        }
    }
}
