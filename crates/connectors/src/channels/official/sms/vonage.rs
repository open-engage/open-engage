//! Vonage Messages API v1 SMS adapter (W8B).
//!
//! Outbound auth supports either Basic (`api_key:api_secret`) or RS256
//! application JWT (`application_id` + PEM private key). Webhook callbacks are
//! authenticated with Vonage's `Authorization: Bearer <HS256 JWT>` signed with
//! the account signature secret.

use std::time::Instant;

use base64::Engine;
use hmac::{Hmac, Mac};
use open_engage_domain::ChannelKind;
use ring::rand::SystemRandom;
use ring::signature::{RsaKeyPair, RSA_PKCS1_SHA256};
use serde_json::{json, Value};
use sha2::Sha256;

use crate::channels::types::{
    BoxAdapterFuture, CallbackAuth, ChannelMessage, ChannelProviderAdapter, CredentialRotation,
    FieldSpec, NonDestructiveTest, NormalizedEvent, OAuthStatus, ProviderCapabilities,
    ProviderContext, ProviderError, ProviderManifest, ProviderSource, RawCallback, SendOutcome,
    TestOutcome,
};
use crate::webhooks::constant_time_eq_pub;

use super::common::{
    callback_url, fallback_event_id, http_error, invalid_payload, invalid_signature,
    json_error_detail, keyword_event_type, logo, normalize_vonage_number, public_str,
    read_captured, redaction_secrets, request_error, require_object, scalar_string, secret_str,
    sha256_hex,
};

type HmacSha256 = Hmac<Sha256>;

const PROVIDER: &str = "vonage";
const DEFAULT_ENDPOINT: &str = "https://api.nexmo.com/v1/messages";
const DEFAULT_PROBE_URL: &str = "https://rest.nexmo.com/account/get-balance";
const CALLBACK_SKEW_SECS: i64 = 300;

pub struct VonageAdapter;

struct VonageConfig {
    api_key: String,
    api_secret: Option<String>,
    application_id: Option<String>,
    private_key: Option<String>,
    signature_secret: Option<String>,
    from: String,
    endpoint: String,
    probe_url: String,
}

fn b64url(bytes: &[u8]) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

fn b64url_decode(raw: &str) -> Result<Vec<u8>, ProviderError> {
    let trimmed = raw.trim_end_matches('=');
    base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(trimmed)
        .map_err(|_| invalid_signature("Vonage webhook JWT has invalid base64url encoding"))
}

fn parse_private_key(raw: &str) -> Result<RsaKeyPair, ProviderError> {
    let trimmed = raw.trim();
    let pem = trimmed.contains("-----BEGIN");
    let pkcs1 = trimmed.contains("BEGIN RSA PRIVATE KEY");
    let der_text = if pem {
        trimmed
            .lines()
            .filter(|line| !line.starts_with("-----"))
            .collect::<Vec<_>>()
            .join("")
    } else {
        trimmed.to_string()
    };
    let der = base64::engine::general_purpose::STANDARD
        .decode(der_text.trim())
        .map_err(|_| {
            ProviderError::config("Vonage private_key could not be decoded (expected PEM RSA key)")
        })?;
    let parsed = if pkcs1 {
        RsaKeyPair::from_der(&der).or_else(|_| RsaKeyPair::from_pkcs8(&der))
    } else {
        RsaKeyPair::from_pkcs8(&der).or_else(|_| RsaKeyPair::from_der(&der))
    };
    parsed.map_err(|_| {
        ProviderError::config("Vonage private_key is not a valid RSA PKCS#8 or PKCS#1 private key")
    })
}

fn sign_rs256_jwt(application_id: &str, private_key: &str) -> Result<String, ProviderError> {
    let key = parse_private_key(private_key)?;
    let now = chrono::Utc::now().timestamp();
    let header = serde_json::to_vec(&json!({"alg": "RS256", "typ": "JWT"}))
        .map_err(|_| ProviderError::config("Vonage JWT header could not be encoded"))?;
    let claims = serde_json::to_vec(&json!({
        "application_id": application_id,
        "iat": now,
        "exp": now + 3600,
        "jti": uuid::Uuid::new_v4().to_string(),
    }))
    .map_err(|_| ProviderError::config("Vonage JWT claims could not be encoded"))?;
    let signing_input = format!("{}.{}", b64url(&header), b64url(&claims));
    let rng = SystemRandom::new();
    let mut signature = vec![0u8; key.public().modulus_len()];
    key.sign(
        &RSA_PKCS1_SHA256,
        &rng,
        signing_input.as_bytes(),
        &mut signature,
    )
    .map_err(|_| ProviderError::config("Vonage private_key could not sign the JWT"))?;
    Ok(format!("{signing_input}.{}", b64url(&signature)))
}

fn bearer_token(header: &str) -> Option<&str> {
    let (scheme, token) = header.trim().split_once(char::is_whitespace)?;
    if scheme.eq_ignore_ascii_case("bearer") && !token.trim().is_empty() {
        Some(token.trim())
    } else {
        None
    }
}

fn probe_origin_probe_url(endpoint: &str) -> Option<String> {
    let parsed = url::Url::parse(endpoint).ok()?;
    let host = parsed.host_str()?;
    let authority = if host.contains(':') {
        format!("[{host}]")
    } else {
        host.to_string()
    };
    let port = parsed.port().map(|p| format!(":{p}")).unwrap_or_default();
    Some(format!(
        "{}://{authority}{port}/account/get-balance",
        parsed.scheme()
    ))
}

impl VonageAdapter {
    pub fn manifest() -> ProviderManifest {
        let fields = vec![
            FieldSpec::text("api_key", "API key", true),
            FieldSpec::secret("api_secret", "API secret (Basic auth)", false),
            FieldSpec::text("application_id", "Application ID (JWT auth)", false),
            FieldSpec::secret(
                "private_key",
                "Application private key PEM (JWT auth)",
                false,
            ),
            FieldSpec::secret("signature_secret", "Webhook signature secret", false),
            FieldSpec::text("from", "From number or sender", true),
            FieldSpec::text("status_callback_url", "Status callback URL override", false),
            FieldSpec::text(
                "endpoint_url",
                "Messages endpoint URL override (testing)",
                false,
            ),
            FieldSpec::text("probe_url", "Account probe URL override (testing)", false),
        ];
        ProviderManifest {
            provider_key: PROVIDER.into(),
            channel: ChannelKind::Sms,
            name: "Vonage Messages API v1".into(),
            provider_label: "Vonage".into(),
            description: "Send and receive SMS through the Vonage Messages API v1.".into(),
            source: ProviderSource::Builtin,
            logo: logo("vonage", "Vonage"),
            accent: "#111111".into(),
            short: "Vo".into(),
            auth_types: vec!["basic".into(), "token".into()],
            oauth: Some(OAuthStatus::UNSUPPORTED),
            setup_fields: fields.clone(),
            config_schema: fields,
            capabilities: ProviderCapabilities {
                direct_send: true,
                event_webhook: true,
                inbound_callbacks: true,
                delivery_receipts: true,
                opt_out_keywords: true,
                token_refresh: false,
                non_destructive_test: NonDestructiveTest::ApiProbe,
                test_send: false,
                attachments: false,
                batch: false,
                device_providers: Vec::new(),
                custom_request_mapping: false,
                max_body_bytes: None,
            },
            docs_url: Some("https://developer.vonage.com/en/messages/overview".into()),
            legacy: false,
            deprecated: false,
            status: None,
        }
    }

    fn resolve_config(public: &Value, credentials: &Value) -> Result<VonageConfig, ProviderError> {
        require_object(public, "public_config")?;
        require_object(credentials, "credentials")?;
        let api_key = public_str(public, credentials, &["api_key"])
            .ok_or_else(|| ProviderError::config("Vonage api_key is required"))?;
        let api_secret = secret_str(credentials, &["api_secret"]);
        let application_id = public_str(public, credentials, &["application_id"]);
        let private_key = secret_str(credentials, &["private_key"]);
        let signature_secret = secret_str(credentials, &["signature_secret"]);
        let from = public_str(public, credentials, &["from"])
            .ok_or_else(|| ProviderError::config("Vonage from sender is required"))?;

        match (&application_id, &private_key) {
            (Some(_), Some(_)) => {}
            (None, None) if api_secret.is_some() => {}
            (Some(_), None) => {
                return Err(ProviderError::config(
                    "Vonage application_id requires private_key for JWT auth",
                ))
            }
            (None, Some(_)) if api_secret.is_none() => {
                return Err(ProviderError::config(
                    "Vonage private_key requires application_id for JWT auth",
                ))
            }
            _ => {
                return Err(ProviderError::config(
                    "Vonage requires api_secret or application_id + private_key",
                ))
            }
        }

        let endpoint_override = public_str(public, credentials, &["endpoint_url"]);
        let endpoint = endpoint_override
            .clone()
            .unwrap_or_else(|| DEFAULT_ENDPOINT.to_string());
        let probe_url = public_str(public, credentials, &["probe_url"])
            .or_else(|| {
                endpoint_override
                    .as_deref()
                    .and_then(probe_origin_probe_url)
            })
            .unwrap_or_else(|| {
                if api_secret.is_some() {
                    DEFAULT_PROBE_URL.to_string()
                } else if let Some(app_id) = application_id.as_deref() {
                    format!("https://api.nexmo.com/v2/applications/{app_id}")
                } else {
                    DEFAULT_PROBE_URL.to_string()
                }
            });

        Ok(VonageConfig {
            api_key,
            api_secret,
            application_id,
            private_key,
            signature_secret,
            from,
            endpoint,
            probe_url,
        })
    }

    fn outbound_auth(config: &VonageConfig) -> Result<String, ProviderError> {
        if let (Some(app_id), Some(private_key)) = (&config.application_id, &config.private_key) {
            let token = sign_rs256_jwt(app_id, private_key)?;
            return Ok(format!("Bearer {token}"));
        }
        if let Some(secret) = &config.api_secret {
            let encoded = base64::engine::general_purpose::STANDARD
                .encode(format!("{}:{secret}", config.api_key));
            return Ok(format!("Basic {encoded}"));
        }
        Err(ProviderError::config(
            "Vonage requires api_secret or application_id + private_key",
        ))
    }

    fn probe_auth(config: &VonageConfig) -> Result<String, ProviderError> {
        if let Some(secret) = &config.api_secret {
            let encoded = base64::engine::general_purpose::STANDARD
                .encode(format!("{}:{secret}", config.api_key));
            return Ok(format!("Basic {encoded}"));
        }
        Self::outbound_auth(config)
    }

    fn config_secrets(config: &VonageConfig) -> Vec<String> {
        let mut extra = Vec::new();
        if let Some(secret) = &config.api_secret {
            extra.push(format!("{}:{secret}", config.api_key));
            let encoded = base64::engine::general_purpose::STANDARD
                .encode(format!("{}:{secret}", config.api_key));
            extra.push(encoded.clone());
            extra.push(format!("Basic {encoded}"));
        }
        redaction_secrets(&Value::Null, &extra)
    }
}

fn vonage_status_event_type(raw: &str) -> &'static str {
    match raw.trim().to_ascii_lowercase().as_str() {
        "submitted" => "accepted",
        "delivered" => "delivered",
        "rejected" => "failed",
        "undeliverable" => "undelivered",
        "read" => "unknown",
        _ => "unknown",
    }
}

impl ChannelProviderAdapter for VonageAdapter {
    fn manifest(&self) -> ProviderManifest {
        Self::manifest()
    }

    fn validate_config(&self, public: &Value, credentials: &Value) -> Result<(), ProviderError> {
        let config = Self::resolve_config(public, credentials)?;
        if let Some(private_key) = config.private_key.as_deref() {
            let _ = parse_private_key(private_key)?;
        }
        Ok(())
    }

    fn test_connection<'a>(
        &'a self,
        ctx: &'a ProviderContext<'a>,
    ) -> BoxAdapterFuture<'a, Result<TestOutcome, ProviderError>> {
        Box::pin(async move {
            let config = Self::resolve_config(ctx.public_config, ctx.credentials)?;
            let auth = Self::probe_auth(&config)?;
            let secrets = redaction_secrets(ctx.credentials, &Self::config_secrets(&config));
            let started = Instant::now();
            let response = ctx
                .client
                .get(&config.probe_url)
                .header(reqwest::header::ACCEPT, "application/json")
                .header(reqwest::header::AUTHORIZATION, auth)
                .send()
                .await
                .map_err(|err| request_error("Vonage probe", err, &secrets))?;
            let captured = read_captured(response, &secrets).await?;
            if (200..300).contains(&captured.status) {
                Ok(TestOutcome::ok(
                    NonDestructiveTest::ApiProbe,
                    "Vonage account probe succeeded",
                    started.elapsed().as_millis() as u64,
                ))
            } else {
                let detail =
                    json_error_detail(&captured.body, &["title", "detail", "message", "error"]);
                Err(http_error(
                    "Vonage account probe",
                    &captured,
                    detail.as_deref(),
                    &secrets,
                ))
            }
        })
    }

    fn send<'a>(
        &'a self,
        ctx: &'a ProviderContext<'a>,
        msg: &'a ChannelMessage,
    ) -> BoxAdapterFuture<'a, Result<SendOutcome, ProviderError>> {
        Box::pin(async move {
            let config = Self::resolve_config(ctx.public_config, ctx.credentials)?;
            if msg.to.trim().is_empty() {
                return Err(ProviderError::config("Vonage recipient is required"));
            }
            let text = msg.text_body();
            if text.trim().is_empty() {
                return Err(ProviderError::config("Vonage message body is required"));
            }
            let from = msg
                .from
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(config.from.as_str());
            let auth = Self::outbound_auth(&config)?;
            let secrets = redaction_secrets(ctx.credentials, &Self::config_secrets(&config));

            let mut payload = json!({
                "message_type": "text",
                "text": text,
                "to": normalize_vonage_number(&msg.to),
                "from": normalize_vonage_number(from),
                "channel": "sms",
            });
            if let Some(url) = callback_url(ctx, ctx.public_config, msg.status_callback.as_deref())
            {
                payload["webhook_url"] = json!(url);
                payload["webhook_version"] = json!("v1");
            }

            let response = ctx
                .traced_request(
                    ctx.client
                        .post(&config.endpoint)
                        .header(reqwest::header::CONTENT_TYPE, "application/json")
                        .header(reqwest::header::ACCEPT, "application/json")
                        .header(reqwest::header::AUTHORIZATION, auth)
                        .json(&payload),
                )
                .send()
                .await
                .map_err(|err| request_error("Vonage", err, &secrets))?;
            let captured = read_captured(response, &secrets).await?;
            if (200..300).contains(&captured.status) {
                let parsed: Value = serde_json::from_slice(&captured.body).map_err(|_| {
                    ProviderError::ambiguous(format!(
                        "Vonage returned HTTP {} with a non-JSON response",
                        captured.status
                    ))
                })?;
                let uuid = parsed
                    .get("message_uuid")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
                let Some(uuid) = uuid else {
                    return Err(ProviderError::ambiguous(format!(
                        "Vonage returned HTTP {} without message_uuid",
                        captured.status
                    )));
                };
                return Ok(SendOutcome {
                    provider_message_id: uuid,
                    status_code: Some(captured.status),
                    response: Some(captured.capture),
                    metadata: Value::Null,
                });
            }
            let detail =
                json_error_detail(&captured.body, &["title", "detail", "message", "error"]);
            Err(http_error("Vonage", &captured, detail.as_deref(), &secrets))
        })
    }

    fn refresh_credentials<'a>(
        &'a self,
        _ctx: &'a mut ProviderContext<'a>,
    ) -> BoxAdapterFuture<'a, Result<Option<CredentialRotation>, ProviderError>> {
        Box::pin(async { Ok(None) })
    }

    fn verify_callback<'a>(
        &'a self,
        ctx: &'a ProviderContext<'a>,
        req: &'a RawCallback,
    ) -> BoxAdapterFuture<'a, Result<CallbackAuth, ProviderError>> {
        Box::pin(async move {
            let config = Self::resolve_config(ctx.public_config, ctx.credentials)?;
            let Some(secret) = config.signature_secret.as_deref() else {
                return Err(ProviderError::config(
                    "Vonage signature_secret is required for callback verification",
                ));
            };
            let header = req.header("authorization").unwrap_or("");
            let token = bearer_token(header)
                .ok_or_else(|| invalid_signature("missing Bearer JWT on Vonage callback"))?;
            let mut parts = token.split('.');
            let (Some(header_part), Some(payload_part), Some(signature_part)) =
                (parts.next(), parts.next(), parts.next())
            else {
                return Err(invalid_signature("malformed Vonage webhook JWT"));
            };
            if parts.next().is_some() {
                return Err(invalid_signature("malformed Vonage webhook JWT"));
            }
            let header_json: Value = serde_json::from_slice(&b64url_decode(header_part)?)
                .map_err(|_| invalid_signature("Vonage webhook JWT header is not valid JSON"))?;
            if header_json.get("alg").and_then(Value::as_str) != Some("HS256") {
                return Err(invalid_signature("Vonage webhook JWT must use HS256"));
            }
            let signature = b64url_decode(signature_part)?;
            let mut mac = HmacSha256::new_from_slice(secret.as_bytes()).map_err(|_| {
                ProviderError::config("Vonage signature_secret could not initialize HMAC")
            })?;
            mac.update(format!("{header_part}.{payload_part}").as_bytes());
            let expected = mac.finalize().into_bytes();
            if !constant_time_eq_pub(&signature, &expected) {
                return Err(invalid_signature(
                    "Vonage webhook JWT signature verification failed",
                ));
            }
            let claims: Value = serde_json::from_slice(&b64url_decode(payload_part)?)
                .map_err(|_| invalid_signature("Vonage webhook JWT payload is not valid JSON"))?;
            let api_key_claim = claims.get("api_key").and_then(Value::as_str).unwrap_or("");
            if !constant_time_eq_pub(api_key_claim.as_bytes(), config.api_key.as_bytes()) {
                return Err(invalid_signature("Vonage webhook api_key mismatch"));
            }
            if let Some(expected_app) = config.application_id.as_deref() {
                let app_claim = claims
                    .get("application_id")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                if app_claim != expected_app {
                    return Err(invalid_signature("Vonage webhook application_id mismatch"));
                }
            }
            let now = chrono::Utc::now().timestamp();
            let iat = claims
                .get("iat")
                .and_then(Value::as_i64)
                .ok_or_else(|| invalid_signature("Vonage webhook JWT missing iat claim"))?;
            if (now - iat).abs() > CALLBACK_SKEW_SECS {
                return Err(invalid_signature(
                    "Vonage webhook JWT timestamp outside allowed window",
                ));
            }
            if let Some(exp_value) = claims.get("exp") {
                let exp = exp_value
                    .as_i64()
                    .ok_or_else(|| invalid_signature("Vonage webhook JWT has invalid exp claim"))?;
                if now > exp.saturating_add(CALLBACK_SKEW_SECS) {
                    return Err(invalid_signature("Vonage webhook JWT has expired"));
                }
            }
            if let Some(nbf_value) = claims.get("nbf") {
                let nbf = nbf_value
                    .as_i64()
                    .ok_or_else(|| invalid_signature("Vonage webhook JWT has invalid nbf claim"))?;
                if now.saturating_add(CALLBACK_SKEW_SECS) < nbf {
                    return Err(invalid_signature("Vonage webhook JWT is not yet valid"));
                }
            }
            if let Some(payload_hash) = claims.get("payload_hash") {
                let claimed = payload_hash.as_str().ok_or_else(|| {
                    invalid_signature("Vonage webhook JWT has invalid payload_hash claim")
                })?;
                let computed = sha256_hex(&req.body);
                if !constant_time_eq_pub(
                    claimed.to_ascii_lowercase().as_bytes(),
                    computed.as_bytes(),
                ) {
                    return Err(invalid_signature("Vonage webhook payload_hash mismatch"));
                }
            }
            Ok(CallbackAuth::verified("vonage_webhook_jwt_hs256"))
        })
    }

    fn parse_callback(
        &self,
        _ctx: &ProviderContext<'_>,
        req: &RawCallback,
    ) -> Result<Vec<NormalizedEvent>, ProviderError> {
        let payload: Value = serde_json::from_slice(&req.body)
            .map_err(|_| invalid_payload("Vonage callback body is not valid JSON"))?;
        let Some(obj) = payload.as_object() else {
            return Err(invalid_payload(
                "Vonage callback body must be a JSON object",
            ));
        };
        let status_raw = obj
            .get("status")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let message_uuid = obj
            .get("message_uuid")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let from = obj.get("from").and_then(Value::as_str).map(str::to_string);
        let to = obj.get("to").and_then(Value::as_str).map(str::to_string);
        let occurred_at = obj
            .get("timestamp")
            .and_then(Value::as_str)
            .map(str::to_string);
        let channel = obj
            .get("channel")
            .and_then(Value::as_str)
            .map(str::to_string);
        let error_obj = obj.get("error");
        let error_code = error_obj
            .and_then(|err| err.get("code"))
            .and_then(scalar_string)
            .or_else(|| error_obj.and_then(Value::as_str).map(str::to_string));
        let error_reason = error_obj
            .and_then(|err| err.get("reason"))
            .and_then(Value::as_str)
            .map(str::to_string);
        let id_base = message_uuid
            .clone()
            .unwrap_or_else(|| fallback_event_id(req));

        if let Some(status_raw) = status_raw {
            let event_type = vonage_status_event_type(&status_raw);
            let provider_event_id = format!("{id_base}:{}", status_raw.to_ascii_lowercase());
            return Ok(vec![NormalizedEvent {
                provider_event_id,
                event_type: event_type.into(),
                provider_message_id: message_uuid,
                recipient: to.clone(),
                recipients: Vec::new(),
                body: None,
                occurred_at,
                error_code: error_code.clone(),
                raw_type: Some(status_raw.clone()),
                metadata: json!({
                    "message_status": status_raw,
                    "channel": channel,
                    "from": from,
                    "to": to,
                    "error_code": error_code,
                    "error_reason": error_reason,
                }),
            }]);
        }

        let text = obj
            .get("text")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let keyword_claim = obj
            .get("sms")
            .and_then(|sms| sms.get("keyword"))
            .and_then(Value::as_str)
            .map(str::to_string);
        let keyword_source = text.as_deref().or(keyword_claim.as_deref()).unwrap_or("");
        let event_type = keyword_event_type(keyword_source).unwrap_or("unknown");
        let provider_event_id = format!("{id_base}:{event_type}");
        Ok(vec![NormalizedEvent {
            provider_event_id,
            event_type: event_type.into(),
            provider_message_id: message_uuid,
            recipient: from.clone(),
            recipients: Vec::new(),
            body: text.or(keyword_claim.clone()),
            occurred_at,
            error_code: None,
            raw_type: Some("inbound".into()),
            metadata: json!({
                "channel": channel,
                "from": from,
                "to": to,
                "keyword": keyword_claim,
            }),
        }])
    }
}
