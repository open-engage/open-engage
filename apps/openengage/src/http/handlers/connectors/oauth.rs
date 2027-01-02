use super::common::*;
use crate::services::ServiceState;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, Mac};
use sha2::Sha256;
use subtle::ConstantTimeEq;

type HmacSha256 = Hmac<Sha256>;

fn sign_state(master_key: &[u8], provider: &str, actor_id: &str, now_ts: i64) -> Option<String> {
    let nonce_hex = hex::encode(rand::random::<[u8; 16]>());
    let payload = json!({
        "p": provider,
        "a": actor_id,
        "n": nonce_hex,
        "exp": now_ts + 600
    });
    let payload_bytes = serde_json::to_vec(&payload).ok()?;
    let mut mac = HmacSha256::new_from_slice(master_key).ok()?;
    mac.update(&payload_bytes);
    let mac_bytes = mac.finalize().into_bytes();
    Some(format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(&payload_bytes),
        URL_SAFE_NO_PAD.encode(mac_bytes)
    ))
}

fn verify_state(master_key: &[u8], state: &str, now_ts: i64) -> Option<(String, String)> {
    if state.matches('.').count() != 1 {
        return None;
    }
    let (payload_part, mac_part) = state.split_once('.')?;
    let payload_bytes = URL_SAFE_NO_PAD.decode(payload_part).ok()?;
    let decoded_mac = URL_SAFE_NO_PAD.decode(mac_part).ok()?;
    let mut mac = HmacSha256::new_from_slice(master_key).ok()?;
    mac.update(&payload_bytes);
    let expected = mac.finalize().into_bytes();
    if !bool::from(<[u8]>::ct_eq(&expected[..], &decoded_mac[..])) {
        return None;
    }
    let payload: Value = serde_json::from_slice(&payload_bytes).ok()?;
    let provider = payload.get("p").and_then(Value::as_str)?;
    if !matches!(provider, "meta" | "google_ads" | "tiktok") {
        return None;
    }
    let actor_id = payload
        .get("a")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())?;
    let exp = payload.get("exp").and_then(Value::as_i64)?;
    if exp < now_ts {
        return None;
    }
    Some((provider.to_string(), actor_id.to_string()))
}

fn callback_url(request: &Request) -> String {
    format!("{}/integrations/oauth/callback", public_base_url(request))
}

fn redirect302(location: String) -> Response {
    json_resp(json!({}), 302)
        .with_status(302)
        .with_header("location", location)
}

fn setup_redirect(provider: Option<&str>, key: &str, val: &str) -> String {
    let capped: String = val.chars().take(300).collect();
    let mut query = String::new();
    if let Some(p) = provider {
        query.push_str(&format!("provider={}", urlencode(p)));
    }
    if !query.is_empty() {
        query.push('&');
    }
    query.push_str(&format!("{}={}", key, urlencode(&capped)));
    format!("/integrations/setup?{query}")
}

pub(crate) async fn oauth_start(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin, state).await?;
    let svc = svc_or_internal(state).await?;
    let provider = route_param(request, "provider");
    if !matches!(provider, "meta" | "google_ads" | "tiktok") {
        return Err(prob(
            404,
            "not_found",
            "Not Found",
            "unsupported OAuth provider",
        ));
    }
    let Some((client_id, _secret)) = providers::oauth::oauth_client_creds(provider) else {
        return Err(field_err(
            "provider",
            "oauth_not_configured",
            "OAuth app credentials are not configured on this server (set OPENENGAGE_* env vars) or use manual token entry.",
        ));
    };
    let redirect_uri = callback_url(request);
    let state = sign_state(
        &svc.config.master_key,
        provider,
        &actor_id_of(&principal),
        Utc::now().timestamp(),
    )
    .ok_or_else(internal)?;
    let url = providers::oauth::build_authorize_url(provider, &client_id, &redirect_uri, &state)
        .map_err(|_| internal())?;
    Ok(redirect302(url))
}

async fn callback_inner(request: &Request, state: &ServiceState) -> Result<Response, Response> {
    let svc = svc_or_internal(state).await?;
    let q = query_map(request);
    if let Some(err_code) = q.get("error").filter(|s| !s.trim().is_empty()) {
        let provider_opt: Option<String> = q
            .get("state")
            .and_then(|state| verify_state(&svc.config.master_key, state, Utc::now().timestamp()))
            .map(|(p, _a)| p);
        let raw = q
            .get("error_description")
            .filter(|s| !s.trim().is_empty())
            .map_or(err_code.as_str(), String::as_str);
        let capped: String = raw.chars().take(160).collect();
        let message = format!("OAuth authorization declined: {capped}");
        return Ok(redirect302(setup_redirect(
            provider_opt.as_deref(),
            "oauth_error",
            &message,
        )));
    }
    let Some(state) = q.get("state").filter(|s| !s.trim().is_empty()) else {
        return Ok(redirect302(
            "/integrations/setup?oauth_error=missing_state".to_string(),
        ));
    };
    let Some((provider, actor_id)) =
        verify_state(&svc.config.master_key, state, Utc::now().timestamp())
    else {
        return Ok(redirect302(
            "/integrations/setup?oauth_error=invalid_or_expired_state".to_string(),
        ));
    };
    if let Ok(expected_base) = std::env::var("OPENENGAGE_PUBLIC_URL") {
        let expected = expected_base.trim().trim_end_matches('/');
        let actual = public_base_url(request);
        if !expected.is_empty() && expected != actual.trim_end_matches('/') {
            tracing::warn!(
                "connector oauth callback base URL does not match configured public URL"
            );
            return Ok(redirect302(setup_redirect(
                Some(&provider),
                "oauth_error",
                "oauth_redirect_mismatch",
            )));
        }
    }
    let mut hasher = Sha256::new();
    use sha2::Digest as _;
    hasher.update(state.as_bytes());
    let state_key = format!("connector:{}", hex::encode(hasher.finalize()));
    match open_engage_storage::channels::consume_oauth_state_once(
        &svc.pool,
        &state_key,
        Utc::now() + chrono::Duration::seconds(600),
    )
    .await
    {
        Ok(true) => {}
        Ok(false) => {
            return Ok(redirect302(setup_redirect(
                Some(&provider),
                "oauth_error",
                "oauth_state_reused",
            )));
        }
        Err(error) => {
            tracing::warn!(%error, "connector oauth state consumption failed");
            return Err(internal());
        }
    }
    let code_opt: Option<String> = q
        .get("code")
        .or_else(|| q.get("auth_code"))
        .filter(|s| !s.trim().is_empty())
        .cloned();
    let Some(code) = code_opt else {
        return Ok(redirect302(setup_redirect(
            Some(&provider),
            "oauth_error",
            "missing_authorization_code",
        )));
    };
    let redirect_uri = callback_url(request);
    let (creds, pub_cfg) =
        match providers::oauth::exchange_code(shared_client(), &provider, &code, &redirect_uri)
            .await
        {
            Ok(v) => v,
            Err(e) => {
                return Ok(redirect302(setup_redirect(
                    Some(&provider),
                    "oauth_error",
                    &e.safe_message(),
                )));
            }
        };
    let Some((ct, nonce)) = encrypt_credentials_json(&svc.config.master_key, &creds) else {
        return Ok(redirect302(setup_redirect(
            Some(&provider),
            "oauth_error",
            "token_encryption_failed",
        )));
    };
    let simple = Uuid::now_v7().simple().to_string();
    let suffix = simple.get(..8).unwrap_or(&simple);
    let name = format!("{} OAuth {}", provider_label(&provider), suffix);
    let actor_for_audit = actor_id.clone();
    let mut tx = match svc.pool.begin().await {
        Ok(tx) => tx,
        Err(_) => {
            return Ok(redirect302(setup_redirect(
                Some(&provider),
                "oauth_error",
                "connection_save_failed",
            )));
        }
    };
    let record = match dstore::insert_connection(
        &mut tx,
        &dstore::NewConnection {
            provider: provider.clone(),
            name,
            auth_type: "oauth".to_string(),
            credentials_ciphertext: ct,
            credentials_nonce: nonce,
            public_config: pub_cfg,
            created_by: Some(actor_id),
            initial_status: Some("connected".to_string()),
        },
    )
    .await
    {
        Ok(r) => r,
        Err(_) => {
            return Ok(redirect302(setup_redirect(
                Some(&provider),
                "oauth_error",
                "connection_save_failed",
            )));
        }
    };
    if audit_conn(
        &mut tx,
        "oauth.connected",
        &actor_for_audit,
        "connector_connection",
        &record.connection_id.to_string(),
        &json!({"provider": provider}),
    )
    .await
    .is_err()
    {
        return Ok(redirect302(setup_redirect(
            Some(&provider),
            "oauth_error",
            "connection_save_failed",
        )));
    }
    if tx.commit().await.is_err() {
        return Ok(redirect302(setup_redirect(
            Some(&provider),
            "oauth_error",
            "connection_save_failed",
        )));
    }
    Ok(redirect302(format!(
        "/integrations/setup?provider={}&connection_id={}",
        urlencode(&provider),
        record.connection_id
    )))
}

pub(crate) async fn oauth_callback_handler(
    state: laravel::container::Inject<ServiceState>,
    request: Request,
) -> laravel::Result<Response> {
    Ok(match callback_inner(&request, &state).await {
        Ok(r) => r,
        Err(r) => r,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn state_roundtrip_tamper_and_expiry() {
        let key: &[u8] = b"0123456789abcdef0123456789abcdef";
        let opt = sign_state(key, "meta", "actor-1", 1_000);
        assert!(opt.is_some(), "sign_state returned None");
        let Some(state) = opt else { return };
        assert_eq!(
            verify_state(key, &state, 1_100),
            Some(("meta".to_string(), "actor-1".to_string()))
        );
        assert_eq!(verify_state(key, &state, 2_000), None);
        let mut tampered = state.clone();
        if !tampered.is_empty() {
            let replacement = if tampered.starts_with('A') { "B" } else { "A" };
            tampered.replace_range(0..1, replacement);
        }
        assert_eq!(verify_state(key, &tampered, 1_100), None);
        assert_eq!(
            verify_state(b"wrong-key-wrong-key-wrong-key-12", &state, 1_100),
            None
        );
        assert_eq!(verify_state(key, "no-dot-here", 1_100), None);
    }
}
