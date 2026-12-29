//! OAuth authorize URLs and code exchange for Meta, Google Ads and TikTok.
//! Secrets and authorization codes are passed to `execute_request` for
//! redaction and never appear in error messages or logged URLs.

use chrono::{DateTime, Duration, Utc};
use serde_json::{json, Map, Value};

use super::common::{
    classify_http_error, env_base_url, execute_request, HttpRequestSpec, ProviderError,
};

fn env_nonempty(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

fn env_pair(id_key: &str, secret_key: &str) -> Option<(String, String)> {
    match (env_nonempty(id_key), env_nonempty(secret_key)) {
        (Some(id), Some(secret)) => Some((id, secret)),
        _ => None,
    }
}

pub fn oauth_configured(provider: &str) -> bool {
    oauth_client_creds(provider).is_some()
}

pub fn oauth_client_creds(provider: &str) -> Option<(String, String)> {
    match provider {
        "meta" => env_pair("OPENENGAGE_META_APP_ID", "OPENENGAGE_META_APP_SECRET"),
        "google_ads" => env_pair(
            "OPENENGAGE_GOOGLE_CLIENT_ID",
            "OPENENGAGE_GOOGLE_CLIENT_SECRET",
        ),
        "tiktok" => env_pair("OPENENGAGE_TIKTOK_APP_ID", "OPENENGAGE_TIKTOK_SECRET"),
        _ => None,
    }
}

pub fn env_status() -> Value {
    json!({
        "meta_oauth": oauth_configured("meta"),
        "google_oauth": oauth_configured("google_ads"),
        "google_developer_token": env_nonempty("OPENENGAGE_GOOGLE_ADS_DEVELOPER_TOKEN").is_some(),
        "tiktok_oauth": oauth_configured("tiktok"),
    })
}

fn build_url(base: &str, pairs: &[(&str, &str)]) -> Result<String, ProviderError> {
    let mut url = reqwest::Url::parse(base)
        .map_err(|_| ProviderError::Config("invalid provider url".to_string()))?;
    {
        let mut query = url.query_pairs_mut();
        for (k, v) in pairs {
            query.append_pair(k, v);
        }
    }
    Ok(url.to_string())
}

pub fn build_authorize_url(
    provider: &str,
    client_id: &str,
    redirect_uri: &str,
    state: &str,
) -> Result<String, ProviderError> {
    match provider {
        "meta" => {
            let base = env_nonempty("OPENENGAGE_META_OAUTH_DIALOG_URL")
                .unwrap_or_else(|| "https://www.facebook.com/v25.0/dialog/oauth".to_string());
            build_url(
                &base,
                &[
                    ("client_id", client_id),
                    ("redirect_uri", redirect_uri),
                    ("state", state),
                    ("response_type", "code"),
                    ("scope", "ads_management,business_management"),
                ],
            )
        }
        "google_ads" => {
            let base = env_nonempty("OPENENGAGE_GOOGLE_OAUTH_AUTH_URL")
                .unwrap_or_else(|| "https://accounts.google.com/o/oauth2/v2/auth".to_string());
            build_url(
                &base,
                &[
                    ("client_id", client_id),
                    ("redirect_uri", redirect_uri),
                    ("state", state),
                    ("response_type", "code"),
                    ("scope", "https://www.googleapis.com/auth/adwords"),
                    ("access_type", "offline"),
                    ("prompt", "consent"),
                ],
            )
        }
        "tiktok" => {
            let base = env_nonempty("OPENENGAGE_TIKTOK_OAUTH_AUTHORIZE_URL")
                .unwrap_or_else(|| "https://ads.tiktok.com/marketing_api/auth".to_string());
            build_url(
                &base,
                &[
                    ("app_id", client_id),
                    ("state", state),
                    ("redirect_uri", redirect_uri),
                ],
            )
        }
        other => Err(ProviderError::Config(format!("unknown provider {other}"))),
    }
}

fn form_body(pairs: &[(&str, &str)]) -> Vec<u8> {
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    for (k, v) in pairs {
        serializer.append_pair(k, v);
    }
    serializer.finish().into_bytes()
}

fn json_str(v: &Value, key: &str) -> Option<String> {
    v.get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn expires_at_rfc3339(secs: i64) -> String {
    (Utc::now() + Duration::seconds(secs)).to_rfc3339()
}

async fn meta_exchange(
    client: &reqwest::Client,
    code: &str,
    redirect_uri: &str,
) -> Result<(Value, Value), ProviderError> {
    let Some((client_id, client_secret)) = oauth_client_creds("meta") else {
        return Err(ProviderError::Config(
            "meta oauth not configured".to_string(),
        ));
    };
    let graph_base = env_base_url("OPENENGAGE_META_BASE_URL", "https://graph.facebook.com");
    let ver = "v25.0";
    let token_url = format!("{graph_base}/{ver}/oauth/access_token");
    let url = build_url(
        &token_url,
        &[
            ("client_id", &client_id),
            ("redirect_uri", redirect_uri),
            ("client_secret", &client_secret),
            ("code", code),
        ],
    )?;
    let secrets: [&str; 2] = [client_secret.as_str(), code];
    let reply = execute_request(
        client,
        &HttpRequestSpec {
            method: reqwest::Method::GET,
            url,
            headers: Vec::new(),
            body: None,
            content_type: None,
        },
        &secrets,
    )
    .await?;
    if !reply.ok {
        return Err(classify_http_error(
            reply.status,
            reply.retry_after.as_deref(),
            &reply.body,
            &secrets,
        ));
    }
    let parsed: Value =
        serde_json::from_str(&reply.body).map_err(|_| ProviderError::Permanent {
            status: Some(reply.status),
            reason: "provider_error".to_string(),
            message: "meta token response invalid".to_string(),
            auth_invalid: false,
        })?;
    let Some(mut access_token) = json_str(&parsed, "access_token") else {
        return Err(ProviderError::Permanent {
            status: Some(reply.status),
            reason: "provider_error".to_string(),
            message: "meta access_token missing".to_string(),
            auth_invalid: false,
        });
    };
    let mut expires_in = parsed
        .get("expires_in")
        .and_then(Value::as_i64)
        .unwrap_or(5_184_000);
    // Best-effort long-lived exchange; keep the short-lived token on failure.
    let long_lived_url = build_url(
        &token_url,
        &[
            ("grant_type", "fb_exchange_token"),
            ("client_id", &client_id),
            ("client_secret", &client_secret),
            ("fb_exchange_token", &access_token),
        ],
    )?;
    let long_secrets: [&str; 3] = [client_secret.as_str(), access_token.as_str(), code];
    if let Ok(long_reply) = execute_request(
        client,
        &HttpRequestSpec {
            method: reqwest::Method::GET,
            url: long_lived_url,
            headers: Vec::new(),
            body: None,
            content_type: None,
        },
        &long_secrets,
    )
    .await
    {
        if long_reply.ok {
            if let Ok(long_parsed) = serde_json::from_str::<Value>(&long_reply.body) {
                if let Some(long_token) = json_str(&long_parsed, "access_token") {
                    access_token = long_token;
                    expires_in = long_parsed
                        .get("expires_in")
                        .and_then(Value::as_i64)
                        .unwrap_or(expires_in);
                }
            }
        }
    }
    let expires_at = expires_at_rfc3339(expires_in);
    Ok((
        json!({"access_token": access_token, "expires_at": expires_at}),
        json!({"graph_api_version": "v25.0", "auth_method": "oauth"}),
    ))
}

async fn google_exchange(
    client: &reqwest::Client,
    code: &str,
    redirect_uri: &str,
) -> Result<(Value, Value), ProviderError> {
    let Some((client_id, client_secret)) = oauth_client_creds("google_ads") else {
        return Err(ProviderError::Config(
            "google oauth not configured".to_string(),
        ));
    };
    let token_url = env_base_url(
        "OPENENGAGE_GOOGLE_OAUTH_TOKEN_URL",
        "https://oauth2.googleapis.com/token",
    );
    let body = form_body(&[
        ("grant_type", "authorization_code"),
        ("code", code),
        ("client_id", &client_id),
        ("client_secret", &client_secret),
        ("redirect_uri", redirect_uri),
    ]);
    let secrets: [&str; 2] = [client_secret.as_str(), code];
    let reply = execute_request(
        client,
        &HttpRequestSpec {
            method: reqwest::Method::POST,
            url: token_url,
            headers: Vec::new(),
            body: Some(body),
            content_type: Some("application/x-www-form-urlencoded".to_string()),
        },
        &secrets,
    )
    .await?;
    if !reply.ok {
        return Err(classify_http_error(
            reply.status,
            reply.retry_after.as_deref(),
            &reply.body,
            &secrets,
        ));
    }
    let parsed: Value =
        serde_json::from_str(&reply.body).map_err(|_| ProviderError::Permanent {
            status: Some(reply.status),
            reason: "provider_error".to_string(),
            message: "google token response invalid".to_string(),
            auth_invalid: false,
        })?;
    let Some(access_token) = json_str(&parsed, "access_token") else {
        return Err(ProviderError::Permanent {
            status: Some(reply.status),
            reason: "provider_error".to_string(),
            message: "google access_token missing".to_string(),
            auth_invalid: false,
        });
    };
    let expires_in = parsed
        .get("expires_in")
        .and_then(Value::as_i64)
        .unwrap_or(3600);
    let mut creds = Map::new();
    creds.insert("access_token".to_string(), json!(access_token));
    if let Some(rt) = json_str(&parsed, "refresh_token") {
        creds.insert("refresh_token".to_string(), json!(rt));
    }
    creds.insert(
        "expires_at".to_string(),
        json!(expires_at_rfc3339(expires_in)),
    );
    Ok((Value::Object(creds), json!({"auth_method": "oauth"})))
}

async fn tiktok_exchange(
    client: &reqwest::Client,
    code: &str,
) -> Result<(Value, Value), ProviderError> {
    let Some((app_id, secret)) = oauth_client_creds("tiktok") else {
        return Err(ProviderError::Config(
            "tiktok oauth not configured".to_string(),
        ));
    };
    let token_url = env_base_url(
        "OPENENGAGE_TIKTOK_OAUTH_TOKEN_URL",
        "https://business-api.tiktok.com/open_api/v2.0/oauth2/access_token/",
    );
    let payload = json!({
        "app_id": app_id,
        "secret": secret,
        "auth_code": code,
        "is_long_term": true,
        "return_advertiser_ids": true,
    });
    let body = serde_json::to_vec(&payload)
        .map_err(|_| ProviderError::Config("tiktok token request invalid".to_string()))?;
    let secrets: [&str; 2] = [secret.as_str(), code];
    let reply = execute_request(
        client,
        &HttpRequestSpec {
            method: reqwest::Method::POST,
            url: token_url,
            headers: vec![("Content-Type".to_string(), "application/json".to_string())],
            body: Some(body),
            content_type: Some("application/json".to_string()),
        },
        &secrets,
    )
    .await?;
    if !reply.ok {
        return Err(classify_http_error(
            reply.status,
            reply.retry_after.as_deref(),
            &reply.body,
            &secrets,
        ));
    }
    let parsed: Value =
        serde_json::from_str(&reply.body).map_err(|_| ProviderError::Permanent {
            status: Some(reply.status),
            reason: "provider_error".to_string(),
            message: "tiktok token response invalid".to_string(),
            auth_invalid: false,
        })?;
    let code_num = parsed
        .get("code")
        .and_then(|v| v.as_i64().or_else(|| v.as_u64().map(|u| u as i64)));
    if let Some(code_value) = code_num {
        if code_value != 0 {
            let msg = parsed
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            if code_value == 40100 || code_value == 40002 {
                return Err(ProviderError::Retryable {
                    status: Some(reply.status),
                    message: format!("tiktok code {code_value}: {msg}"),
                    retry_after_secs: None,
                });
            }
            let lower_body = reply.body.to_lowercase();
            let auth_invalid = lower_body.contains("token") && lower_body.contains("invalid");
            return Err(ProviderError::Permanent {
                status: Some(reply.status),
                reason: "tiktok_error".to_string(),
                message: format!("tiktok code {code_value}: {msg}"),
                auth_invalid,
            });
        }
    }
    let Some(data) = parsed.get("data") else {
        return Err(ProviderError::Permanent {
            status: Some(reply.status),
            reason: "provider_error".to_string(),
            message: "tiktok token data missing".to_string(),
            auth_invalid: false,
        });
    };
    let Some(access_token) = json_str(data, "access_token") else {
        return Err(ProviderError::Permanent {
            status: Some(reply.status),
            reason: "provider_error".to_string(),
            message: "tiktok access_token missing".to_string(),
            auth_invalid: false,
        });
    };
    let mut creds = Map::new();
    creds.insert("access_token".to_string(), json!(access_token));
    if let Some(rt) = json_str(data, "refresh_token") {
        creds.insert("refresh_token".to_string(), json!(rt));
    }
    if let Some(expires_in) = data.get("expires_in").and_then(Value::as_i64) {
        creds.insert(
            "expires_at".to_string(),
            json!(expires_at_rfc3339(expires_in)),
        );
    }
    let advertiser_ids: Vec<String> = data
        .get("advertiser_ids")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| match v {
                    Value::String(s) => Some(s.clone()),
                    Value::Number(n) => Some(n.to_string()),
                    _ => None,
                })
                .collect()
        })
        .unwrap_or_default();
    let mut public = Map::new();
    public.insert("auth_method".to_string(), json!("oauth"));
    public.insert(
        "advertiser_ids".to_string(),
        Value::Array(
            advertiser_ids
                .iter()
                .map(|s| Value::String(s.clone()))
                .collect(),
        ),
    );
    if let Some(first) = advertiser_ids.first() {
        if !first.is_empty() {
            public.insert("advertiser_id".to_string(), json!(first));
        }
    }
    Ok((Value::Object(creds), Value::Object(public)))
}

pub async fn exchange_code(
    client: &reqwest::Client,
    provider: &str,
    code: &str,
    redirect_uri: &str,
) -> Result<(Value, Value), ProviderError> {
    match provider {
        "meta" => meta_exchange(client, code, redirect_uri).await,
        "google_ads" => google_exchange(client, code, redirect_uri).await,
        "tiktok" => tiktok_exchange(client, code).await,
        other => Err(ProviderError::Config(format!("unknown provider {other}"))),
    }
}

fn parse_expires_at(v: &Value) -> Option<DateTime<Utc>> {
    match v {
        Value::String(s) => {
            if let Ok(parsed) = DateTime::parse_from_rfc3339(s) {
                return Some(parsed.with_timezone(&Utc));
            }
            s.trim()
                .parse::<i64>()
                .ok()
                .and_then(|secs| DateTime::from_timestamp(secs, 0))
        }
        Value::Number(n) => n
            .as_i64()
            .and_then(|secs| DateTime::from_timestamp(secs, 0)),
        _ => None,
    }
}

pub async fn google_access_token(
    client: &reqwest::Client,
    credentials: &Value,
) -> Result<(String, Option<Value>), ProviderError> {
    let existing = json_str(credentials, "access_token");
    if let Some(token) = existing {
        let fresh = match credentials.get("expires_at") {
            None => true,
            Some(exp) => match parse_expires_at(exp) {
                None => true,
                Some(at) => at > Utc::now() + Duration::seconds(60),
            },
        };
        if fresh {
            return Ok((token, None));
        }
    }
    let Some(refresh_token) = json_str(credentials, "refresh_token") else {
        return Err(ProviderError::Config(
            "google refresh_token missing".to_string(),
        ));
    };
    let env_creds = oauth_client_creds("google_ads");
    let client_id =
        json_str(credentials, "client_id").or_else(|| env_creds.as_ref().map(|(id, _)| id.clone()));
    let client_secret = json_str(credentials, "client_secret")
        .or_else(|| env_creds.as_ref().map(|(_, secret)| secret.clone()));
    let (Some(client_id), Some(client_secret)) = (client_id, client_secret) else {
        return Err(ProviderError::Config(
            "google oauth client credentials missing".to_string(),
        ));
    };
    let token_url = env_base_url(
        "OPENENGAGE_GOOGLE_OAUTH_TOKEN_URL",
        "https://oauth2.googleapis.com/token",
    );
    let body = form_body(&[
        ("grant_type", "refresh_token"),
        ("client_id", &client_id),
        ("client_secret", &client_secret),
        ("refresh_token", &refresh_token),
    ]);
    let secrets: [&str; 2] = [client_secret.as_str(), refresh_token.as_str()];
    let reply = execute_request(
        client,
        &HttpRequestSpec {
            method: reqwest::Method::POST,
            url: token_url,
            headers: Vec::new(),
            body: Some(body),
            content_type: Some("application/x-www-form-urlencoded".to_string()),
        },
        &secrets,
    )
    .await?;
    if !reply.ok {
        let err = classify_http_error(
            reply.status,
            reply.retry_after.as_deref(),
            &reply.body,
            &secrets,
        );
        if reply.body.contains("invalid_grant") {
            return Err(match err {
                ProviderError::Permanent {
                    status, message, ..
                } => ProviderError::Permanent {
                    status,
                    reason: "invalid_grant".to_string(),
                    message,
                    auth_invalid: true,
                },
                other => other,
            });
        }
        return Err(err);
    }
    let parsed: Value =
        serde_json::from_str(&reply.body).map_err(|_| ProviderError::Permanent {
            status: Some(reply.status),
            reason: "provider_error".to_string(),
            message: "google token response invalid".to_string(),
            auth_invalid: false,
        })?;
    let Some(access_token) = json_str(&parsed, "access_token") else {
        return Err(ProviderError::Permanent {
            status: Some(reply.status),
            reason: "provider_error".to_string(),
            message: "google access_token missing".to_string(),
            auth_invalid: false,
        });
    };
    let expires_in = parsed
        .get("expires_in")
        .and_then(Value::as_i64)
        .unwrap_or(3600);
    let mut merged = credentials.as_object().cloned().unwrap_or_default();
    merged.insert("access_token".to_string(), json!(access_token.clone()));
    merged.insert(
        "expires_at".to_string(),
        json!(expires_at_rfc3339(expires_in)),
    );
    if let Some(rt) = json_str(&parsed, "refresh_token") {
        merged.insert("refresh_token".to_string(), json!(rt));
    }
    Ok((access_token, Some(Value::Object(merged))))
}
