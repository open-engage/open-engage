use chrono::Utc;
use open_engage_engine::delivery as eng;
use open_engage_storage::delivery as store;
use serde_json::json;

use super::super::common::{prob, route_param, service_unavailable, svc_or_unavailable};

use super::*;

// ---------------------------------------------------------------------------
// Unsubscribe (01 section 13.3)
// ---------------------------------------------------------------------------

fn invalid_unsubscribe_token() -> Response {
    prob(
        400,
        "invalid_unsubscribe_token",
        "Invalid unsubscribe token",
        "token is malformed or expired",
    )
}

fn user_erased() -> Response {
    prob(410, "user_erased", "User erased", "profile has been erased")
}

pub(super) async fn unsubscribe_get(request: &Request) -> Result<Response, Response> {
    let token = route_param(request, "token");
    let svc = svc_or_unavailable("database unavailable").await?;
    let secret = eng::unsubscribe_secret(&svc.config);
    let user_id = eng::verify_unsubscribe_token(&secret, token, Utc::now().timestamp())
        .map_err(|_| invalid_unsubscribe_token())?;
    if store::is_erased(&svc.pool, &user_id)
        .await
        .map_err(|_| service_unavailable("lookup failed"))?
    {
        return Err(user_erased());
    }
    let html = "<!doctype html><html lang=\"en\"><head><title>Unsubscribe</title></head>\
                <body><h1>Unsubscribe confirmation</h1>\
                <p>You still appear to be subscribed. Use the unsubscribe button in your email \
                to confirm, or submit this page again.</p></body></html>";
    Ok(Response::new(html).with_header("content-type", "text/html; charset=utf-8"))
}

pub(super) async fn unsubscribe_post(request: &Request) -> Result<Response, Response> {
    let body = body_bytes(request).unwrap_or(&[]);
    if body.len() > 4096 {
        return Err(prob(
            413,
            "payload_too_large",
            "Payload too large",
            "body exceeds 4096 bytes",
        ));
    }
    let ct = request.header("content-type").unwrap_or("");
    if !ct.is_empty() && !ct.contains("application/x-www-form-urlencoded") {
        return Err(prob(
            415,
            "unsupported_media_type",
            "Unsupported media type",
            "expected application/x-www-form-urlencoded",
        ));
    }
    let token = route_param(request, "token");
    let svc = svc_or_unavailable("database unavailable").await?;
    let secret = eng::unsubscribe_secret(&svc.config);
    let user_id = eng::verify_unsubscribe_token(&secret, token, Utc::now().timestamp())
        .map_err(|_| invalid_unsubscribe_token())?;
    if store::is_erased(&svc.pool, &user_id)
        .await
        .map_err(|_| service_unavailable("lookup failed"))?
    {
        return Err(user_erased());
    }
    let info = store::profile_info(&svc.pool, &user_id)
        .await
        .map_err(|_| service_unavailable("lookup failed"))?;
    let recipient_hash = eng::recipient_hash_for(
        &svc.config,
        "email",
        &user_id,
        info.email_hash.as_deref(),
        None,
    );
    let mut tx = svc
        .pool
        .begin()
        .await
        .map_err(|_| service_unavailable("database unavailable"))?;
    let latest = store::latest_consent(&mut *tx, &user_id, "email", "marketing")
        .await
        .map_err(|_| service_unavailable("database unavailable"))?;
    if latest.as_deref() != Some("denied") {
        open_engage_storage::identity::insert_consent(
            &mut tx,
            &user_id,
            "email",
            "marketing",
            "denied",
            "system",
            chrono::Utc::now(),
            None,
            &json!({}),
        )
        .await
        .map_err(|_| service_unavailable("database unavailable"))?;
    }
    store::upsert_suppression(
        &mut tx,
        "email",
        &recipient_hash,
        "unsubscribe",
        "system",
        &json!({}),
        Some(&user_id),
    )
    .await
    .map_err(|_| service_unavailable("database unavailable"))?;
    let runs = store::exit_open_runs(&mut tx, &user_id, "unsubscribed")
        .await
        .map_err(|_| service_unavailable("database unavailable"))?;
    for (run_id, journey_id, version) in &runs {
        let payload = json!({
            "event_id": format!("evt_{}", uuid::Uuid::now_v7().simple()),
            "type": "journey.exited",
            "occurred_at": Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            "data": {
                "journey_id": journey_id.to_string(),
                "version": version,
                "run_id": run_id.to_string(),
                "user_id": user_id,
                "reason": "unsubscribed",
                "exited_at": Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            },
        });
        store::enqueue_outbound_for_event(
            &mut tx,
            "journey.exited",
            Some(&user_id),
            &format!("journey.exited:{run_id}:v{version}"),
            &payload,
        )
        .await
        .map_err(|_| service_unavailable("database unavailable"))?;
    }
    tx.commit()
        .await
        .map_err(|_| service_unavailable("database unavailable"))?;
    Ok(Response::new("unsubscribed").with_header("content-type", "text/plain; charset=utf-8"))
}
