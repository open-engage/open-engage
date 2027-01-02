//! Plivo Messaging API SMS adapter (W8B).
//!
//! Outbound requests use HTTP Basic (`auth_id:auth_token`). Callbacks are
//! authenticated with the V3 HMAC-SHA256 signature over the canonical URL,
//! sorted query/form parameters and nonce.

use std::time::Instant;

use base64::Engine;
use hmac::{Hmac, Mac};
use open_engage_domain::ChannelKind;
use serde_json::{json, Value};
use sha2::Sha256;
use url::Url;

use crate::channels::types::{
    BoxAdapterFuture, CallbackAuth, ChannelMessage, ChannelProviderAdapter, CredentialRotation,
    FieldSpec, NonDestructiveTest, NormalizedEvent, OAuthStatus, ProviderCapabilities,
    ProviderContext, ProviderError, ProviderManifest, ProviderSource, RawCallback, SendOutcome,
    TestOutcome,
};
use crate::twilio::parse_form;
use crate::webhooks::constant_time_eq_pub;

use super::common::{
    callback_url, fallback_event_id, http_error, invalid_payload, invalid_signature,
    json_error_detail, keyword_event_type, logo, public_str, read_captured, redaction_secrets,
    request_error, require_object, secret_str,
};

type HmacSha256 = Hmac<Sha256>;

const PROVIDER: &str = "plivo";

pub struct PlivoAdapter;

struct PlivoConfig {
    auth_id: String,
    auth_token: String,
    src: String,
    endpoint: String,
    probe_url: String,
}

fn standard_b64(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

fn build_origin_path(parsed: &Url) -> Result<String, ProviderError> {
    let host = parsed
        .host_str()
        .ok_or_else(|| invalid_signature("Plivo callback URL has no host"))?;
    let authority = if host.contains(':') {
        format!("[{host}]")
    } else {
        host.to_string()
    };
    let port = parsed.port().map(|p| format!(":{p}")).unwrap_or_default();
    let path = parsed.path();
    let path = if path.is_empty() { "/" } else { path };
    Ok(format!("{}://{authority}{port}{path}", parsed.scheme()))
}

fn canonical_query_string(mut pairs: Vec<(String, String)>) -> String {
    pairs.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    pairs
        .into_iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect::<Vec<_>>()
        .join("&")
}

fn canonical_post_params(mut pairs: Vec<(String, String)>) -> String {
    pairs.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    pairs
        .into_iter()
        .map(|(key, value)| format!("{key}{value}"))
        .collect::<Vec<_>>()
        .join("")
}

fn callback_canonical_base(
    ctx: &ProviderContext<'_>,
    req: &RawCallback,
) -> Result<(String, Vec<(String, String)>), ProviderError> {
    let raw_url = if req.url.trim().is_empty() {
        format!(
            "{}{}",
            ctx.callback_base_url.trim_end_matches('/'),
            req.path
        )
    } else {
        req.url.trim().to_string()
    };
    let parsed =
        Url::parse(&raw_url).map_err(|_| invalid_signature("Plivo callback URL is invalid"))?;
    let origin_path = build_origin_path(&parsed)?;
    let query_pairs = match parsed.query().filter(|q| !q.is_empty()) {
        Some(query) => parse_form(query),
        None => req
            .query
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
    };
    Ok((origin_path, query_pairs))
}

fn canonical_plivo_payload(
    ctx: &ProviderContext<'_>,
    req: &RawCallback,
    method: &str,
) -> Result<String, ProviderError> {
    let (origin_path, query_pairs) = callback_canonical_base(ctx, req)?;
    let query_string = canonical_query_string(query_pairs);
    if method == "GET" {
        return Ok(if query_string.is_empty() {
            origin_path
        } else {
            format!("{origin_path}?{query_string}")
        });
    }
    let post_params = canonical_post_params(parse_form(&req.body_str()));
    if post_params.is_empty() {
        return Ok(if query_string.is_empty() {
            origin_path
        } else {
            format!("{origin_path}?{query_string}")
        });
    }
    let mut signed = format!("{origin_path}?{query_string}");
    if !query_string.is_empty() {
        signed.push('.');
    }
    signed.push_str(&post_params);
    Ok(signed)
}

fn plivo_expected_signature(
    auth_token: &str,
    canonical: &str,
    nonce: &str,
) -> Result<String, ProviderError> {
    let mut mac = HmacSha256::new_from_slice(auth_token.as_bytes())
        .map_err(|_| ProviderError::config("Plivo auth_token could not initialize HMAC"))?;
    mac.update(format!("{canonical}.{nonce}").as_bytes());
    Ok(standard_b64(&mac.finalize().into_bytes()))
}

fn probe_url_from_endpoint(endpoint: &str, auth_id: &str) -> String {
    let trimmed = endpoint.trim_end_matches('/');
    if let Some(base) = trimmed.strip_suffix("/Message") {
        return format!("{base}/");
    }
    if let Ok(parsed) = Url::parse(endpoint) {
        if let Some(host) = parsed.host_str() {
            let authority = if host.contains(':') {
                format!("[{host}]")
            } else {
                host.to_string()
            };
            let port = parsed.port().map(|p| format!(":{p}")).unwrap_or_default();
            return format!(
                "{}://{authority}{port}/v1/Account/{auth_id}/",
                parsed.scheme()
            );
        }
    }
    format!("https://api.plivo.com/v1/Account/{auth_id}/")
}

fn plivo_status_event_type(raw: &str) -> &'static str {
    match raw.trim().to_ascii_lowercase().as_str() {
        "queued" => "queued",
        "sent" => "sent",
        "delivered" => "delivered",
        "failed" => "failed",
        "undelivered" => "undelivered",
        "read" => "unknown",
        _ => "unknown",
    }
}

impl PlivoAdapter {
    pub fn manifest() -> ProviderManifest {
        let fields = vec![
            FieldSpec::text("auth_id", "Auth ID", true),
            FieldSpec::secret("auth_token", "Auth token", true),
            FieldSpec::text("src", "Source number or sender ID", true),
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
            name: "Plivo Messaging API".into(),
            provider_label: "Plivo".into(),
            description: "Send and receive SMS through the Plivo Messaging API.".into(),
            source: ProviderSource::Builtin,
            logo: logo("plivo", "Plivo"),
            accent: "#111111".into(),
            short: "Pl".into(),
            auth_types: vec!["basic".into()],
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
            docs_url: Some("https://www.plivo.com/docs/messaging/".into()),
            legacy: false,
            deprecated: false,
            status: None,
        }
    }

    fn resolve_config(public: &Value, credentials: &Value) -> Result<PlivoConfig, ProviderError> {
        require_object(public, "public_config")?;
        require_object(credentials, "credentials")?;
        let auth_id = public_str(public, credentials, &["auth_id"])
            .ok_or_else(|| ProviderError::config("Plivo auth_id is required"))?;
        let auth_token = secret_str(credentials, &["auth_token"])
            .ok_or_else(|| ProviderError::config("Plivo auth_token is required"))?;
        let src = public_str(public, credentials, &["src", "from"])
            .ok_or_else(|| ProviderError::config("Plivo src sender is required"))?;
        let endpoint_override = public_str(public, credentials, &["endpoint_url"]);
        let endpoint = endpoint_override
            .clone()
            .unwrap_or_else(|| format!("https://api.plivo.com/v1/Account/{auth_id}/Message/"))
            .replace("{auth_id}", &auth_id);
        let probe_url = public_str(public, credentials, &["probe_url"])
            .or_else(|| {
                endpoint_override
                    .as_deref()
                    .map(|endpoint| probe_url_from_endpoint(endpoint, &auth_id))
            })
            .unwrap_or_else(|| format!("https://api.plivo.com/v1/Account/{auth_id}/"))
            .replace("{auth_id}", &auth_id);
        Ok(PlivoConfig {
            auth_id,
            auth_token,
            src,
            endpoint,
            probe_url,
        })
    }

    fn basic_auth(config: &PlivoConfig) -> String {
        let encoded = standard_b64(format!("{}:{}", config.auth_id, config.auth_token).as_bytes());
        format!("Basic {encoded}")
    }

    fn extra_secrets(config: &PlivoConfig) -> Vec<String> {
        let encoded = standard_b64(format!("{}:{}", config.auth_id, config.auth_token).as_bytes());
        vec![
            format!("{}:{}", config.auth_id, config.auth_token),
            encoded.clone(),
            format!("Basic {encoded}"),
        ]
    }
}

impl ChannelProviderAdapter for PlivoAdapter {
    fn manifest(&self) -> ProviderManifest {
        Self::manifest()
    }

    fn validate_config(&self, public: &Value, credentials: &Value) -> Result<(), ProviderError> {
        let _ = Self::resolve_config(public, credentials)?;
        Ok(())
    }

    fn test_connection<'a>(
        &'a self,
        ctx: &'a ProviderContext<'a>,
    ) -> BoxAdapterFuture<'a, Result<TestOutcome, ProviderError>> {
        Box::pin(async move {
            let config = Self::resolve_config(ctx.public_config, ctx.credentials)?;
            let secrets = redaction_secrets(ctx.credentials, &Self::extra_secrets(&config));
            let started = Instant::now();
            let response = ctx
                .client
                .get(&config.probe_url)
                .header(reqwest::header::ACCEPT, "application/json")
                .header(reqwest::header::AUTHORIZATION, Self::basic_auth(&config))
                .send()
                .await
                .map_err(|err| request_error("Plivo probe", err, &secrets))?;
            let captured = read_captured(response, &secrets).await?;
            if (200..300).contains(&captured.status) {
                Ok(TestOutcome::ok(
                    NonDestructiveTest::ApiProbe,
                    "Plivo account probe succeeded",
                    started.elapsed().as_millis() as u64,
                ))
            } else {
                let detail = json_error_detail(&captured.body, &["error", "message", "error_code"]);
                Err(http_error(
                    "Plivo account probe",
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
                return Err(ProviderError::config("Plivo recipient is required"));
            }
            let text = msg.text_body();
            if text.trim().is_empty() {
                return Err(ProviderError::config("Plivo message body is required"));
            }
            let src = msg
                .from
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(config.src.as_str());
            let secrets = redaction_secrets(ctx.credentials, &Self::extra_secrets(&config));

            let mut payload = json!({
                "src": src,
                "dst": msg.to.trim(),
                "text": text,
            });
            if let Some(url) = callback_url(ctx, ctx.public_config, msg.status_callback.as_deref())
            {
                payload["url"] = json!(url);
                payload["method"] = json!("POST");
            }

            let response = ctx
                .traced_request(
                    ctx.client
                        .post(&config.endpoint)
                        .header(reqwest::header::CONTENT_TYPE, "application/json")
                        .header(reqwest::header::ACCEPT, "application/json")
                        .header(reqwest::header::AUTHORIZATION, Self::basic_auth(&config))
                        .json(&payload),
                )
                .send()
                .await
                .map_err(|err| request_error("Plivo", err, &secrets))?;
            let captured = read_captured(response, &secrets).await?;
            if (200..300).contains(&captured.status) {
                let parsed: Value = serde_json::from_slice(&captured.body).map_err(|_| {
                    ProviderError::ambiguous(format!(
                        "Plivo returned HTTP {} with a non-JSON response",
                        captured.status
                    ))
                })?;
                let uuid = parsed.get("message_uuid").and_then(|value| match value {
                    Value::Array(items) => items.iter().find_map(|item| {
                        item.as_str()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_string)
                    }),
                    Value::String(s) => {
                        let trimmed = s.trim();
                        (!trimmed.is_empty()).then(|| trimmed.to_string())
                    }
                    _ => None,
                });
                let Some(uuid) = uuid else {
                    return Err(ProviderError::ambiguous(format!(
                        "Plivo returned HTTP {} without message_uuid",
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
            let detail = json_error_detail(&captured.body, &["error", "message", "error_code"]);
            Err(http_error("Plivo", &captured, detail.as_deref(), &secrets))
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
            let signature_header = req
                .header("x-plivo-signature-v3")
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| invalid_signature("missing X-Plivo-Signature-V3 header"))?;
            let nonce = req
                .header("x-plivo-signature-v3-nonce")
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| invalid_signature("missing X-Plivo-Signature-V3-Nonce header"))?;
            let method = if req.method.trim().is_empty() {
                "POST"
            } else {
                req.method.trim()
            }
            .to_ascii_uppercase();
            if method != "POST" && method != "GET" {
                return Err(invalid_signature(
                    "Plivo V3 signature only supports GET or POST callbacks",
                ));
            }
            let canonical = canonical_plivo_payload(ctx, req, &method)?;
            let expected = plivo_expected_signature(&config.auth_token, &canonical, nonce)?;
            let matched = signature_header.split(',').any(|candidate| {
                constant_time_eq_pub(candidate.trim().as_bytes(), expected.as_bytes())
            });
            if !matched {
                return Err(invalid_signature("Plivo V3 signature verification failed"));
            }
            Ok(CallbackAuth::verified("plivo_v3_hmac_sha256"))
        })
    }

    fn parse_callback(
        &self,
        _ctx: &ProviderContext<'_>,
        req: &RawCallback,
    ) -> Result<Vec<NormalizedEvent>, ProviderError> {
        let mut pairs = parse_form(&req.body_str());
        if pairs.is_empty() {
            pairs = req
                .query
                .iter()
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect();
        }
        if pairs.is_empty() {
            return Err(invalid_payload("Plivo callback payload is empty"));
        }
        let get = |name: &str| -> Option<String> {
            pairs
                .iter()
                .find(|(key, _)| key == name)
                .or_else(|| pairs.iter().find(|(key, _)| key.eq_ignore_ascii_case(name)))
                .map(|(_, value)| value.trim().to_string())
                .filter(|value| !value.is_empty())
        };

        let status_raw = get("Status");
        let message_uuid = get("MessageUUID");
        let from = get("From");
        let to = get("To");
        let text = get("Text");
        let message_type = get("Type");
        let occurred_at = get("Timestamp").or_else(|| get("Time"));
        let error_code = get("ErrorCode")
            .map(|code| code.trim().to_string())
            .filter(|code| !code.is_empty() && code != "000" && code != "0");
        let id_base = message_uuid
            .clone()
            .unwrap_or_else(|| fallback_event_id(req));

        if let Some(status_raw) = status_raw {
            let status_norm = status_raw.to_ascii_lowercase();
            let opt_out = error_code.as_deref() == Some("200");
            let event_type = if opt_out {
                "opt_out"
            } else {
                plivo_status_event_type(&status_norm)
            };
            let provider_event_id = match &error_code {
                Some(code) => format!("{id_base}:{status_norm}:{code}"),
                None => format!("{id_base}:{status_norm}"),
            };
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
                    "error_code": error_code,
                    "from": from,
                    "to": to,
                    "type": message_type,
                }),
            }]);
        }

        let has_inbound_signal = text.is_some()
            || from.is_some()
            || to.is_some()
            || message_uuid.is_some()
            || message_type.is_some();
        if !has_inbound_signal {
            return Err(invalid_payload(
                "Plivo callback payload has no status or inbound fields",
            ));
        }
        let keyword = keyword_event_type(text.as_deref().unwrap_or(""));
        let event_type = keyword.unwrap_or("unknown");
        let provider_event_id = format!("{id_base}:{event_type}");
        Ok(vec![NormalizedEvent {
            provider_event_id,
            event_type: event_type.into(),
            provider_message_id: message_uuid,
            recipient: from.clone(),
            recipients: Vec::new(),
            body: text,
            occurred_at,
            error_code: None,
            raw_type: Some(message_type.clone().unwrap_or_else(|| "inbound".into())),
            metadata: json!({
                "from": from,
                "to": to,
                "type": message_type,
                "keyword": keyword,
            }),
        }])
    }
}
