#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::{BTreeMap, HashMap};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use base64::Engine;
use chrono::{Duration as ChronoDuration, Utc};
use open_engage_domain::ChannelKind;
use serde_json::{json, Value};
use uuid::Uuid;

use super::builtin::{
    InAppAdapter, LegacyPushChannelAdapter, SesChannelAdapter, TwilioChannelAdapter,
};
use super::credentials::{
    is_secret_field_name, merge_credential_rotation, next_secret_version, redact_secret_fields,
    redact_text, required_secret_fields_present, secret_strings_in, strip_secret_fields,
    validate_rotation,
};
use super::custom::{
    compile_custom_provider, validate_custom_provider_definition, CustomHttpAdapter,
    CustomProviderDefinition,
};
use super::env_credentials::resolve_environment_credentials;
use super::http::shared_client;
use super::manifest::{validate_manifest, BUILTIN_APNS_LEGACY, BUILTIN_FCM_LEGACY};
use super::oauth::{
    apply_oauth_tokens, build_authorize_url, create_oauth_state, exchange_authorization_code,
    oauth_status_for_manifest, refresh_access_token, tokens_to_rotation, verify_oauth_state,
    OAuthAppConfig, OAuthState, OAuthTokenEndpoint,
};
use super::official;
use super::refresh::{
    credential_expiry, needs_refresh, refresh_credentials_now, refresh_if_due, rotation_expiry,
};
use super::registry::ProviderRegistry;
use super::types::{
    BoxAdapterFuture, CallbackAuth, ChannelMessage, ChannelProviderAdapter, CredentialRotation,
    FieldSpec, NonDestructiveTest, NormalizedEvent, ProviderContext, ProviderError,
    ProviderManifest, ProviderSource, RawCallback, SendOutcome, TestOutcome,
};
use crate::webhooks::{hmac_sha256_hex, SsrfPolicy};

// ---------------------------------------------------------------------------
// Local fake HTTP server (no live network)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct FakeRequest {
    method: String,
    target: String,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

impl FakeRequest {
    fn path(&self) -> &str {
        self.target.split('?').next().unwrap_or("")
    }

    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .get(&name.to_ascii_lowercase())
            .map(String::as_str)
    }

    fn body_text(&self) -> String {
        String::from_utf8_lossy(&self.body).to_string()
    }

    fn body_json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap()
    }
}

#[derive(Debug, Clone)]
struct FakeResponse {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl FakeResponse {
    fn json(status: u16, value: Value) -> Self {
        FakeResponse {
            status,
            headers: vec![("content-type".into(), "application/json".into())],
            body: serde_json::to_vec(&value).unwrap(),
        }
    }

    fn with_header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }
}

struct FakeServer {
    addr: SocketAddr,
    requests: Arc<Mutex<Vec<FakeRequest>>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl FakeServer {
    fn start<F>(responder: F) -> Self
    where
        F: Fn(&FakeRequest) -> FakeResponse + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let responder: Arc<dyn Fn(&FakeRequest) -> FakeResponse + Send + Sync> =
            Arc::new(responder);
        let requests_thread = requests.clone();
        let stop_thread = stop.clone();
        let handle = thread::spawn(move || {
            while !stop_thread.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        if let Some(req) = read_request(stream.try_clone().unwrap()) {
                            requests_thread.lock().unwrap().push(req.clone());
                            let response = responder(&req);
                            write_response(stream, &response);
                        }
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2));
                    }
                    Err(_) => break,
                }
            }
        });
        FakeServer {
            addr,
            requests,
            stop,
            handle: Some(handle),
        }
    }

    fn url(&self, path: &str) -> String {
        format!("http://{}{}", self.addr, path)
    }

    fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn requests(&self) -> Vec<FakeRequest> {
        self.requests.lock().unwrap().clone()
    }
}

impl Drop for FakeServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn read_request(mut stream: TcpStream) -> Option<FakeRequest> {
    stream.set_nonblocking(false).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(2))).ok()?;
    let mut buf = Vec::new();
    let mut header_end = None;
    while header_end.is_none() {
        let mut chunk = [0u8; 4096];
        let n = stream.read(&mut chunk).ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
        header_end = buf.windows(4).position(|w| w == b"\r\n\r\n");
    }
    let header_end = header_end?;
    let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let mut lines = head.split("\r\n");
    let request_line = lines.next()?;
    let mut parts = request_line.split_whitespace();
    let method = parts.next()?.to_string();
    let target = parts.next()?.to_string();
    let mut headers = BTreeMap::new();
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_string());
        }
    }
    let content_length = headers
        .get("content-length")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(0);
    let body_start = header_end + 4;
    while buf.len() < body_start + content_length {
        let mut chunk = [0u8; 4096];
        let n = stream.read(&mut chunk).ok()?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    let body = buf[body_start..buf.len().min(body_start + content_length)].to_vec();
    Some(FakeRequest {
        method,
        target,
        headers,
        body,
    })
}

fn write_response(mut stream: TcpStream, response: &FakeResponse) {
    let reason = match response.status {
        200 => "OK",
        201 => "Created",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        _ => "Response",
    };
    let mut out = format!("HTTP/1.1 {} {reason}\r\n", response.status);
    let mut has_content_type = false;
    for (name, value) in &response.headers {
        if name.eq_ignore_ascii_case("content-type") {
            has_content_type = true;
        }
        out.push_str(&format!("{name}: {value}\r\n"));
    }
    if !has_content_type {
        out.push_str("content-type: application/json\r\n");
    }
    out.push_str(&format!(
        "content-length: {}\r\nconnection: close\r\n\r\n",
        response.body.len()
    ));
    let _ = stream.write_all(out.as_bytes());
    let _ = stream.write_all(&response.body);
    let _ = stream.flush();
}

fn test_client() -> reqwest::Client {
    shared_client().unwrap()
}

// ---------------------------------------------------------------------------
// Test helpers
// ---------------------------------------------------------------------------

fn sample_message(_channel: ChannelKind) -> ChannelMessage {
    ChannelMessage {
        message_id: "msg-1".into(),
        to: "user+tag@example.com".into(),
        from: Some("sender@example.com".into()),
        subject: Some("Hello \"world\"".into()),
        body: Some("Plain body".into()),
        html: Some("<p>Html body</p>".into()),
        data: json!({"payload": {"x": 1}, "id": "abc"}),
        locale: Some("en".into()),
        unsubscribe_url: None,
        tags: Vec::new(),
        status_callback: None,
    }
}

fn ctx<'a>(
    client: &'a reqwest::Client,
    channel: ChannelKind,
    provider_key: &'a str,
    credentials: &'a Value,
    public: &'a Value,
) -> ProviderContext<'a> {
    ProviderContext::new(
        client,
        Uuid::nil(),
        channel,
        provider_key,
        credentials,
        public,
        "https://app.example",
    )
}

struct StubAdapter {
    manifest: ProviderManifest,
    rotation: Option<CredentialRotation>,
}

impl ChannelProviderAdapter for StubAdapter {
    fn manifest(&self) -> ProviderManifest {
        self.manifest.clone()
    }

    fn validate_config(&self, _public: &Value, _credentials: &Value) -> Result<(), ProviderError> {
        Ok(())
    }

    fn test_connection<'a>(
        &'a self,
        _ctx: &'a ProviderContext<'a>,
    ) -> BoxAdapterFuture<'a, Result<TestOutcome, ProviderError>> {
        Box::pin(async {
            Ok(TestOutcome::ok(
                NonDestructiveTest::ConfigOnly,
                "stub ok",
                0,
            ))
        })
    }

    fn send<'a>(
        &'a self,
        _ctx: &'a ProviderContext<'a>,
        _msg: &'a ChannelMessage,
    ) -> BoxAdapterFuture<'a, Result<SendOutcome, ProviderError>> {
        Box::pin(async { Ok(SendOutcome::accepted("stub-id")) })
    }

    fn refresh_credentials<'a>(
        &'a self,
        _ctx: &'a mut ProviderContext<'a>,
    ) -> BoxAdapterFuture<'a, Result<Option<CredentialRotation>, ProviderError>> {
        Box::pin(async move { Ok(self.rotation.clone()) })
    }

    fn verify_callback<'a>(
        &'a self,
        _ctx: &'a ProviderContext<'a>,
        _req: &'a RawCallback,
    ) -> BoxAdapterFuture<'a, Result<CallbackAuth, ProviderError>> {
        Box::pin(async { Err(ProviderError::permanent("unsupported", "unsupported")) })
    }

    fn parse_callback(
        &self,
        _ctx: &ProviderContext<'_>,
        _req: &RawCallback,
    ) -> Result<Vec<NormalizedEvent>, ProviderError> {
        Err(ProviderError::permanent("unsupported", "unsupported"))
    }
}

fn custom_definition(base: &str) -> CustomProviderDefinition {
    let mut def = CustomProviderDefinition::new(
        "custom_acme",
        ChannelKind::Email,
        "Acme Mail",
        "bearer",
        json!([
            {"key": "tenant", "label": "Tenant", "kind": "text", "required": true},
            {"key": "api_key", "label": "API key", "kind": "secret", "required": true, "secret": true}
        ]),
        json!({
            "method": "POST",
            "url": format!("{base}/send?id={{{{message.data.id}}}}&to={{{{message.to}}}}"),
            "headers": {"X-Tenant": "{{config.tenant}}"},
            "body": {
                "to": "{{message.to}}",
                "subject": "{{message.subject}}",
                "body": "{{message.body}}",
                "html": "{{message.html}}",
                "data": "{{message.data.payload}}",
                "message_id": "{{message.message_id}}"
            }
        }),
        json!({
            "provider_message_id": "/result/id",
            "status": "/status",
            "error_code": "/error/code",
            "retryable": "/error/retryable",
            "error_message": "/error/message"
        }),
    );
    def.description = Some("Test custom provider".into());
    def
}

fn custom_credentials() -> Value {
    json!({"api_key": "secret-token-123"})
}

fn custom_public() -> Value {
    json!({"tenant": "tenant-a"})
}

fn loopback_policy() -> SsrfPolicy {
    SsrfPolicy {
        allow_insecure_loopback: true,
        deny_cidrs: Vec::new(),
        allowlist: Vec::new(),
    }
}

// ---------------------------------------------------------------------------
// Registry, seams and manifests
// ---------------------------------------------------------------------------

#[test]
fn registry_integrity_and_official_seams() {
    assert_eq!(official::email::adapters().len(), 4);
    assert_eq!(official::sms::adapters().len(), 2);
    assert_eq!(official::push::adapters().len(), 4);

    let registry = ProviderRegistry::with_builtins().unwrap();
    let mut keys = registry.keys();
    keys.sort();
    assert_eq!(
        keys,
        vec![
            "apns",
            "apns_legacy",
            "expo",
            "fcm",
            "fcm_legacy",
            "mailgun",
            "onesignal",
            "openengage_in_app",
            "plivo",
            "postmark",
            "resend",
            "sendgrid",
            "ses",
            "signed_webhook",
            "twilio",
            "vonage"
        ]
    );
    let manifests = registry.manifests();
    assert_eq!(manifests.len(), 16);
    let unique: std::collections::HashSet<&str> =
        manifests.iter().map(|m| m.provider_key.as_str()).collect();
    assert_eq!(unique.len(), manifests.len());
    for manifest in &manifests {
        validate_manifest(manifest).unwrap();
        assert!(manifest.logo.src.starts_with("/provider-logos/"));
    }
    assert_eq!(
        registry
            .manifests_for_channel(ChannelKind::Email, false)
            .iter()
            .map(|m| m.provider_key.as_str())
            .collect::<Vec<_>>(),
        vec!["mailgun", "postmark", "resend", "sendgrid", "ses"]
    );
    assert_eq!(
        registry
            .manifests_for_channel(ChannelKind::Sms, false)
            .len(),
        3
    );
    assert_eq!(
        registry
            .manifests_for_channel(ChannelKind::Push, false)
            .len(),
        6
    );
    assert_eq!(
        registry
            .manifests_for_channel(ChannelKind::InApp, false)
            .len(),
        1
    );
    assert_eq!(
        registry
            .manifests_for_channel(ChannelKind::Webhook, false)
            .len(),
        1
    );
    let webhook = registry.manifest("signed_webhook").unwrap();
    assert!(!webhook.capabilities.direct_send);
    let fcm_legacy = registry.manifest(BUILTIN_FCM_LEGACY).unwrap();
    assert!(fcm_legacy.legacy && fcm_legacy.deprecated);
    let apns_legacy = registry.manifest(BUILTIN_APNS_LEGACY).unwrap();
    assert!(apns_legacy.legacy && apns_legacy.deprecated);
}

#[test]
fn registry_alias_resolution_and_duplicate_registration() {
    let mut registry = ProviderRegistry::with_builtins().unwrap();

    let legacy_fcm = registry
        .resolve(
            "fcm",
            ChannelKind::Push,
            &json!({"provider_mode": "legacy_server_key", "legacy": true}),
        )
        .unwrap();
    assert_eq!(legacy_fcm.manifest().provider_key, "fcm_legacy");

    let legacy_apns = registry
        .resolve(
            "apns",
            ChannelKind::Push,
            &json!({"provider_mode": "legacy_bearer"}),
        )
        .unwrap();
    assert_eq!(legacy_apns.manifest().provider_key, "apns_legacy");

    let modern = registry
        .resolve(
            "fcm",
            ChannelKind::Push,
            &json!({"provider_mode": "fcm_v1"}),
        )
        .unwrap();
    assert_eq!(modern.manifest().provider_key, "fcm");

    let modern_apns = registry
        .resolve(
            "apns",
            ChannelKind::Push,
            &json!({"provider_mode": "token"}),
        )
        .unwrap();
    assert_eq!(modern_apns.manifest().provider_key, "apns");

    // Channel mismatch is rejected.
    let err = registry
        .resolve("ses", ChannelKind::Sms, &json!({}))
        .err()
        .unwrap();
    assert!(matches!(err, ProviderError::Config(_)));

    // Duplicate key rejected.
    let duplicate = registry.get("ses").unwrap();
    let err = registry.register(duplicate).err().unwrap();
    assert!(matches!(err, ProviderError::Config(_)));
}

#[test]
fn registry_custom_provider_registration_and_disabled_filtering() {
    let mut registry = ProviderRegistry::with_builtins().unwrap();
    let def = custom_definition("https://api.example.invalid");
    let adapter = registry.register_custom(&def).unwrap();
    assert_eq!(adapter.manifest().provider_key, "custom_acme");
    assert_eq!(adapter.manifest().source, ProviderSource::Custom);
    assert_eq!(adapter.manifest().logo.src, "/provider-logos/custom.svg");

    let email_manifests = registry.manifests_for_channel(ChannelKind::Email, false);
    assert!(email_manifests
        .iter()
        .any(|m| m.provider_key == "custom_acme"));

    // Duplicate custom key rejected.
    let err = registry.register_custom(&def).err().unwrap();
    assert!(matches!(err, ProviderError::Config(_)));

    // Disabled custom provider is filtered from default catalog and rejected by resolve.
    let mut disabled = custom_definition("https://api.example.invalid");
    disabled.provider_key = "custom_disabled".into();
    disabled.status = "disabled".into();
    registry.register_custom(&disabled).unwrap();
    assert!(!registry
        .manifests_for_channel(ChannelKind::Email, false)
        .iter()
        .any(|m| m.provider_key == "custom_disabled"));
    assert!(registry
        .manifests_for_channel(ChannelKind::Email, true)
        .iter()
        .any(|m| m.provider_key == "custom_disabled"));
    let err = registry
        .resolve("custom_disabled", ChannelKind::Email, &json!({}))
        .err()
        .unwrap();
    assert!(matches!(err, ProviderError::Config(_)));

    // Invalid custom key prefix.
    let mut bad = custom_definition("https://api.example.invalid");
    bad.provider_key = "acme_mail".into();
    assert!(registry.register_custom(&bad).is_err());

    // Channel mismatch for custom provider.
    assert!(registry
        .resolve("custom_acme", ChannelKind::Sms, &json!({}))
        .is_err());
}

#[test]
fn manifest_validation_rejects_unsafe_or_inconsistent_manifests() {
    let mut manifest = SesChannelAdapter::manifest();
    manifest.logo.src = "https://evil.example/logo.svg".into();
    assert!(validate_manifest(&manifest).is_err());

    let mut manifest = SesChannelAdapter::manifest();
    manifest.auth_types = vec!["bearer".into()];
    assert!(validate_manifest(&manifest).is_err());

    let mut manifest = SesChannelAdapter::manifest();
    manifest.provider_key = "Bad-Key".into();
    assert!(validate_manifest(&manifest).is_err());

    let mut manifest = InAppAdapter::manifest();
    manifest.setup_fields = vec![FieldSpec {
        key: "token".into(),
        label: "Token".into(),
        kind: "secret".into(),
        required: true,
        secret: false,
        default: None,
        options: Vec::new(),
        help: None,
        placeholder: None,
    }];
    assert!(validate_manifest(&manifest).is_err());
}

// ---------------------------------------------------------------------------
// SES / Twilio / legacy push / in-app / signed webhook
// ---------------------------------------------------------------------------

#[tokio::test]
async fn ses_adapter_request_shape_probe_and_error_classification() {
    let success = FakeServer::start(|req| match req.path() {
        "/v2/email/outbound-emails" => FakeResponse::json(200, json!({"MessageId": "ses-123"})),
        "/v2/email/account" => FakeResponse::json(200, json!({"ok": true})),
        _ => FakeResponse::json(404, json!({"message": "not found"})),
    });

    let client = test_client();
    let creds = json!({
        "access_key_id": "AKIDTEST",
        "secret_access_key": "super-secret-ses-key"
    });
    let public = json!({
        "region": "us-west-2",
        "from_email": "from@example.com",
        "endpoint_url": success.base_url()
    });
    let adapter = SesChannelAdapter;
    let context = ctx(&client, ChannelKind::Email, "ses", &creds, &public);
    let msg = sample_message(ChannelKind::Email);
    let outcome = adapter.send(&context, &msg).await.unwrap();
    assert_eq!(outcome.provider_message_id, "ses-123");
    assert_eq!(outcome.status_code, Some(200));

    let requests = success.requests();
    let req = &requests[0];
    assert_eq!(req.method, "POST");
    assert_eq!(req.path(), "/v2/email/outbound-emails");
    let auth = req.header("authorization").unwrap();
    assert!(auth.starts_with("AWS4-HMAC-SHA256 Credential=AKIDTEST/"));
    assert!(auth.contains("/us-west-2/ses/aws4_request"));
    assert!(req.header("x-amz-content-sha256").is_some());
    let body = req.body_json();
    assert_eq!(body["FromEmailAddress"], "sender@example.com");
    assert_eq!(body["Destination"]["ToAddresses"][0], msg.to);
    assert_eq!(
        body["Content"]["Simple"]["Subject"]["Data"],
        msg.subject.as_deref().unwrap()
    );

    let probe = adapter.test_connection(&context).await.unwrap();
    assert!(probe.ok);
    assert_eq!(probe.capability, NonDestructiveTest::ApiProbe);
    let requests = success.requests();
    let probe_req = requests.last().unwrap();
    assert_eq!(probe_req.method, "GET");
    assert_eq!(probe_req.path(), "/v2/email/account");

    for (status, expected) in [(429, "retryable"), (500, "retryable"), (400, "permanent")] {
        let server = FakeServer::start(move |_| {
            let response = FakeResponse::json(status, json!({"message": "provider failure"}));
            if status == 429 {
                response.with_header("retry-after", "5")
            } else {
                response
            }
        });
        let public = json!({
            "region": "us-east-1",
            "from_email": "from@example.com",
            "endpoint_url": server.base_url()
        });
        let context = ctx(&client, ChannelKind::Email, "ses", &creds, &public);
        let err = adapter.send(&context, &msg).await.unwrap_err();
        match (expected, err) {
            ("retryable", ProviderError::Retryable { retry_after, .. }) => {
                if status == 429 {
                    assert_eq!(retry_after, Some(5));
                } else {
                    assert_eq!(retry_after, None);
                }
            }
            ("permanent", ProviderError::Permanent { reason, .. }) => {
                assert_eq!(reason, "provider_rejected");
            }
            other => panic!("unexpected SES classification: {other:?}"),
        }
    }
}

#[tokio::test]
async fn twilio_adapter_auth_form_probe_and_error_mapping() {
    let success = FakeServer::start(|req| match req.method.as_str() {
        "POST" => FakeResponse::json(201, json!({"sid": "SM123"})),
        "GET" => FakeResponse::json(200, json!({"sid": "AC123"})),
        _ => FakeResponse::json(404, json!({})),
    });
    let client = test_client();
    let creds = json!({
        "account_sid": "AC123",
        "auth_token": "twilio-secret-token",
        "from_number": "+15550001111"
    });
    let public = json!({
        "from_number": "+15550001111",
        "endpoint_url": format!("{}/2010-04-01/Accounts/{{sid}}/Messages.json", success.base_url()),
        "status_callback_url": "https://app.example/status"
    });
    let adapter = TwilioChannelAdapter;
    let context = ctx(&client, ChannelKind::Sms, "twilio", &creds, &public);
    let mut msg = sample_message(ChannelKind::Sms);
    msg.body = Some("Hello Twilio".into());
    let outcome = adapter.send(&context, &msg).await.unwrap();
    assert_eq!(outcome.provider_message_id, "SM123");
    assert_eq!(outcome.status_code, Some(201));

    let requests = success.requests();
    let req = &requests[0];
    assert_eq!(req.path(), "/2010-04-01/Accounts/AC123/Messages.json");
    assert_eq!(
        req.header("authorization").unwrap(),
        format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode("AC123:twilio-secret-token")
        )
    );
    let form = crate::twilio::parse_form(&req.body_text());
    let field = |name: &str| {
        form.iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
            .unwrap_or("")
    };
    assert_eq!(field("From"), "+15550001111");
    assert_eq!(field("To"), "user+tag@example.com");
    assert_eq!(field("Body"), "Hello Twilio");
    assert_eq!(field("StatusCallback"), "https://app.example/status");

    let probe = adapter.test_connection(&context).await.unwrap();
    assert!(probe.ok);
    let requests = success.requests();
    let probe_req = requests.last().unwrap();
    assert_eq!(probe_req.method, "GET");
    assert_eq!(probe_req.path(), "/2010-04-01/Accounts/AC123.json");

    let err_server = FakeServer::start(|req| {
        let code = if req.body_text().contains("OPT-OUT") {
            21610
        } else {
            21211
        };
        FakeResponse::json(400, json!({"code": code, "message": "provider rejected"}))
    });
    let public = json!({
        "from_number": "+15550001111",
        "endpoint_url": format!("{}/2010-04-01/Accounts/{{sid}}/Messages.json", err_server.base_url())
    });
    let context = ctx(&client, ChannelKind::Sms, "twilio", &creds, &public);
    let mut opted_out = msg.clone();
    opted_out.body = Some("OPT-OUT".into());
    let err = adapter.send(&context, &opted_out).await.unwrap_err();
    match err {
        ProviderError::Permanent {
            reason, opt_out, ..
        } => {
            assert_eq!(reason, "recipient_suppressed");
            assert!(opt_out);
        }
        other => panic!("unexpected Twilio error: {other:?}"),
    }
    let mut invalid = msg.clone();
    invalid.body = Some("bad number".into());
    let err = adapter.send(&context, &invalid).await.unwrap_err();
    assert!(matches!(err, ProviderError::Permanent { .. }));
}

#[tokio::test]
async fn twilio_callback_verification_and_parsing() {
    let adapter = TwilioChannelAdapter;
    let client = test_client();
    let creds = json!({"auth_token": "twilio-secret-token"});
    let public = json!({});
    let context = ctx(&client, ChannelKind::Sms, "twilio", &creds, &public);
    let body = "MessageSid=SM999&MessageStatus=delivered&To=%2B15551234567&From=%2B15550001111";
    let params = crate::twilio::parse_form(body);
    let url = "https://app.example/webhooks/providers/twilio/conn-1";
    let signature = crate::twilio::twilio_expected_signature("twilio-secret-token", url, &params);
    let mut headers = BTreeMap::new();
    headers.insert("X-Twilio-Signature".into(), signature.clone());
    let callback = RawCallback {
        headers,
        query: BTreeMap::new(),
        body: body.as_bytes().to_vec(),
        method: "POST".into(),
        path: "/webhooks/providers/twilio/conn-1".into(),
        url: url.into(),
    };
    let verified = adapter.verify_callback(&context, &callback).await.unwrap();
    assert!(verified.verified);
    assert_eq!(verified.mechanism, "twilio_hmac_sha1");
    let events = adapter.parse_callback(&context, &callback).unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].event_type, "delivered");
    assert_eq!(events[0].provider_message_id.as_deref(), Some("SM999"));

    let mut bad = callback.clone();
    bad.headers
        .insert("X-Twilio-Signature".into(), "bad-signature".into());
    let err = adapter.verify_callback(&context, &bad).await.unwrap_err();
    assert!(matches!(
        err,
        ProviderError::Permanent { ref reason, .. } if reason == "callback_signature_invalid"
    ));

    let stop_body = "MessageSid=SM1000&Body=STOP&To=%2B15551234567&From=%2B15550001111";
    let stop_callback = RawCallback {
        body: stop_body.as_bytes().to_vec(),
        headers: BTreeMap::new(),
        ..callback
    };
    let events = adapter.parse_callback(&context, &stop_callback).unwrap();
    assert_eq!(events[0].event_type, "opt_out");
    assert_eq!(events[0].body.as_deref(), Some("STOP"));
}

#[tokio::test]
async fn legacy_push_payloads_and_error_mapping() {
    let client = test_client();
    let fcm_server = FakeServer::start(|req| {
        if req.header("authorization") == Some("key=legacy-server-key") {
            FakeResponse::json(200, json!({"results": [{"message_id": "fcm-message-1"}]}))
        } else {
            FakeResponse::json(401, json!({"error": "bad auth"}))
        }
    });
    let fcm_adapter = LegacyPushChannelAdapter::fcm_legacy();
    let creds = json!({"server_key": "legacy-server-key"});
    let public = json!({"endpoint_url": fcm_server.url("/fcm/send")});
    let context = ctx(&client, ChannelKind::Push, "fcm_legacy", &creds, &public);
    let msg = sample_message(ChannelKind::Push);
    let outcome = fcm_adapter.send(&context, &msg).await.unwrap();
    assert_eq!(outcome.provider_message_id, "fcm-message-1");
    assert_eq!(outcome.metadata["legacy_push"], true);
    let requests = fcm_server.requests();
    let req = &requests[0];
    assert_eq!(req.path(), "/fcm/send");
    let body = req.body_json();
    assert_eq!(body["to"], msg.to);
    assert_eq!(body["notification"]["title"], "Hello \"world\"");
    assert_eq!(body["notification"]["body"], "Plain body");
    assert_eq!(body["data"], msg.data);
    assert_eq!(body["content_available"], true);
    let probe = fcm_adapter.test_connection(&context).await.unwrap();
    assert_eq!(probe.capability, NonDestructiveTest::ConfigOnly);
    assert!(probe.ok);

    let fcm_error = FakeServer::start(|_| {
        FakeResponse::json(400, json!({"results": [{"error": "NotRegistered"}]}))
    });
    let public = json!({"endpoint_url": fcm_error.url("/fcm/send")});
    let context = ctx(&client, ChannelKind::Push, "fcm_legacy", &creds, &public);
    let err = fcm_adapter.send(&context, &msg).await.unwrap_err();
    assert!(matches!(
        err,
        ProviderError::Permanent { ref reason, .. } if reason == "invalid_device_token"
    ));

    let apns_server = FakeServer::start(|_| FakeResponse::json(200, json!({"name": "apns-id-1"})));
    let apns_adapter = LegacyPushChannelAdapter::apns_legacy();
    let creds = json!({"bearer_token": "apns-bearer-token"});
    let public = json!({"endpoint_url": apns_server.url("/3/device/device-token")});
    let context = ctx(&client, ChannelKind::Push, "apns_legacy", &creds, &public);
    let outcome = apns_adapter.send(&context, &msg).await.unwrap();
    assert_eq!(outcome.provider_message_id, "apns-id-1");
    let requests = apns_server.requests();
    let req = &requests[0];
    assert_eq!(
        req.header("authorization"),
        Some("Bearer apns-bearer-token")
    );
    let body = req.body_json();
    assert_eq!(body["token"], msg.to);
    assert_eq!(body["notification"]["title"], "Hello \"world\"");
    assert_eq!(body["payload"], msg.data);
    assert_eq!(body["locale"], "en");
}

#[tokio::test]
async fn in_app_and_signed_webhook_bridge_adapters() {
    let client = test_client();
    let creds = json!({});
    let public = json!({});
    let in_app = InAppAdapter;
    in_app.validate_config(&public, &creds).unwrap();
    let context = ctx(
        &client,
        ChannelKind::InApp,
        "openengage_in_app",
        &creds,
        &public,
    );
    let probe = in_app.test_connection(&context).await.unwrap();
    assert_eq!(probe.capability, NonDestructiveTest::ConfigOnly);
    assert!(probe.ok);
    let msg = sample_message(ChannelKind::InApp);
    let outcome = in_app.send(&context, &msg).await.unwrap();
    assert_eq!(outcome.provider_message_id, "msg-1");
    assert_eq!(outcome.metadata["engine_insert_required"], true);
    assert_eq!(outcome.metadata["local_delivery"], true);
    let mut bad = msg.clone();
    bad.to.clear();
    assert!(in_app.send(&context, &bad).await.is_err());

    let webhook = super::webhook_bridge::SignedWebhookBridgeAdapter;
    assert!(!webhook.manifest().capabilities.direct_send);
    let context = ctx(
        &client,
        ChannelKind::Webhook,
        "signed_webhook",
        &creds,
        &public,
    );
    let err = webhook
        .send(&context, &sample_message(ChannelKind::Webhook))
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        ProviderError::Permanent { ref reason, .. } if reason == "provider_unsupported_capability"
    ));
    assert!(webhook.test_connection(&context).await.is_err());
    assert!(webhook.validate_config(&json!("nope"), &public).is_err());
}

// ---------------------------------------------------------------------------
// Custom HTTP providers
// ---------------------------------------------------------------------------

#[test]
fn custom_provider_validation_and_template_strictness() {
    let def = custom_definition("https://api.example.invalid");
    validate_custom_provider_definition(&def).unwrap();
    let compiled = compile_custom_provider(&def).unwrap();
    assert_eq!(compiled.manifest.provider_key, "custom_acme");
    assert_eq!(
        compiled.manifest.capabilities.non_destructive_test,
        NonDestructiveTest::ConfigOnly
    );

    let mut bad_template = custom_definition("https://api.example.invalid");
    bad_template.request_template = json!({
        "method": "POST",
        "url": "https://api.example.invalid/send",
        "body": {"x": "{{env.SECRET}}"}
    });
    let err = validate_custom_provider_definition(&bad_template).unwrap_err();
    assert!(matches!(err, ProviderError::Config(_)));

    let mut bad_message_var = custom_definition("https://api.example.invalid");
    bad_message_var.request_template = json!({
        "method": "POST",
        "url": "https://api.example.invalid/send",
        "body": {"x": "{{message.nope}}"}
    });
    assert!(validate_custom_provider_definition(&bad_message_var).is_err());

    let mut bad_pointer = custom_definition("https://api.example.invalid");
    bad_pointer.response_mapping = json!({"provider_message_id": "result.id"});
    assert!(validate_custom_provider_definition(&bad_pointer).is_err());

    let mut bad_auth = custom_definition("https://api.example.invalid");
    bad_auth.auth_type = "oauth".into();
    assert!(validate_custom_provider_definition(&bad_auth).is_err());

    let mut in_app = custom_definition("https://api.example.invalid");
    in_app.channel = ChannelKind::InApp;
    assert!(validate_custom_provider_definition(&in_app).is_err());

    let mut webhook = custom_definition("https://api.example.invalid");
    webhook.channel = ChannelKind::Webhook;
    webhook.request_template = Value::Null;
    webhook.response_mapping = json!({});
    webhook.capabilities = json!({"direct_send": true});
    assert!(validate_custom_provider_definition(&webhook).is_err());
    webhook.capabilities = json!({"direct_send": false});
    let compiled = compile_custom_provider(&webhook).unwrap();
    assert!(!compiled.manifest.capabilities.direct_send);

    let mut missing_probe = custom_definition("https://api.example.invalid");
    missing_probe.request_template = json!({
        "method": "POST",
        "url": "https://api.example.invalid/send",
        "headers": {"Authorization": "Bearer {{credentials.api_key}}"},
        "body": {"to": "{{message.to}}"},
        "test_probe": {
            "method": "GET",
            "url": "https://api.example.invalid/probe",
            "headers": {"Authorization": "Bearer {{credentials.api_key}}"}
        }
    });
    assert!(validate_custom_provider_definition(&missing_probe).is_ok());
}

#[tokio::test]
async fn custom_http_send_template_response_mapping_and_redaction() {
    let server = FakeServer::start(|req| {
        if req.path() == "/send" {
            let body = req.body_json();
            if body["subject"] == "fail" {
                FakeResponse::json(
                    400,
                    json!({
                        "error": {
                            "code": "bad_request",
                            "message": "token secret-token-123 rejected",
                            "retryable": false
                        }
                    }),
                )
            } else if body["subject"] == "retry" {
                FakeResponse::json(
                    200,
                    json!({
                        "result": {"id": "ignored"},
                        "status": "failed",
                        "error": {"code": "rate", "message": "slow down", "retryable": true}
                    }),
                )
            } else if body["subject"] == "auth" {
                FakeResponse::json(
                    401,
                    json!({"error": {"code": "unauthorized", "message": "bad auth", "retryable": false}}),
                )
            } else {
                FakeResponse::json(
                    200,
                    json!({"result": {"id": "custom-msg-1"}, "status": "ok"}),
                )
            }
        } else {
            FakeResponse::json(404, json!({"error": "not found"}))
        }
    });
    let mut def = custom_definition(&server.base_url());
    def.callback_enabled = true;
    let adapter = CustomHttpAdapter::new(&def)
        .unwrap()
        .with_policy(loopback_policy());
    let client = test_client();
    let credentials = json!({"api_key": "secret-token-123", "callback_secret": "cb-secret"});
    let public = custom_public();
    let context = ctx(
        &client,
        ChannelKind::Email,
        "custom_acme",
        &credentials,
        &public,
    );
    let msg = sample_message(ChannelKind::Email);
    let outcome = adapter.send(&context, &msg).await.unwrap();
    assert_eq!(outcome.provider_message_id, "custom-msg-1");
    assert_eq!(outcome.metadata["response_mapped"], true);
    assert!(outcome.response.is_some());

    let requests = server.requests();
    let req = &requests[0];
    assert_eq!(req.method, "POST");
    assert_eq!(req.path(), "/send");
    assert_eq!(req.target, "/send?id=abc&to=user%2Btag%40example.com");
    assert_eq!(req.header("x-tenant"), Some("tenant-a"));
    assert_eq!(req.header("authorization"), Some("Bearer secret-token-123"));
    let body = req.body_json();
    assert_eq!(body["to"], msg.to);
    assert_eq!(body["subject"], "Hello \"world\"");
    assert_eq!(body["data"], json!({"x": 1}));
    assert_eq!(body["message_id"], "msg-1");

    // Mapped failure over a 2xx body -> retryable.
    let mut retry_msg = msg.clone();
    retry_msg.subject = Some("retry".into());
    let err = adapter.send(&context, &retry_msg).await.unwrap_err();
    assert!(matches!(err, ProviderError::Retryable { .. }));

    // Mapped HTTP error redacts credential secrets and includes mapped code.
    let mut fail_msg = msg.clone();
    fail_msg.subject = Some("fail".into());
    let err = adapter.send(&context, &fail_msg).await.unwrap_err();
    let text = err.to_string();
    assert!(text.contains("bad_request"));
    assert!(!text.contains("secret-token-123"));
    assert!(text.contains("[REDACTED]"));

    // Provider auth failure -> AuthExpired for bearer providers.
    let mut auth_msg = msg.clone();
    auth_msg.subject = Some("auth".into());
    let err = adapter.send(&context, &auth_msg).await.unwrap_err();
    assert!(matches!(err, ProviderError::AuthExpired(_)));

    // Missing required config/credentials fails before network.
    let mut missing = public.clone();
    missing.as_object_mut().unwrap().remove("tenant");
    let missing_context = ctx(
        &client,
        ChannelKind::Email,
        "custom_acme",
        &credentials,
        &missing,
    );
    assert!(adapter.send(&missing_context, &msg).await.is_err());
    assert_eq!(server.requests().len(), 4);
}

#[tokio::test]
async fn custom_http_probe_never_calls_send_and_config_only_sends_nothing() {
    let server = FakeServer::start(|_| {
        FakeResponse::json(200, json!({"result": {"id": "probe-ok"}, "status": "ok"}))
    });
    let mut def = custom_definition(&server.base_url());
    def.request_template = json!({
        "method": "POST",
        "url": format!("{}/send", server.base_url()),
        "headers": {"Authorization": "Bearer {{credentials.api_key}}"},
        "body": {"to": "{{message.to}}"},
        "test_probe": {
            "method": "GET",
            "url": format!("{}/probe", server.base_url()),
            "headers": {"Authorization": "Bearer {{credentials.api_key}}"}
        }
    });
    let adapter = CustomHttpAdapter::new(&def)
        .unwrap()
        .with_policy(loopback_policy());
    let client = test_client();
    let credentials = custom_credentials();
    let public = custom_public();
    let context = ctx(
        &client,
        ChannelKind::Email,
        "custom_acme",
        &credentials,
        &public,
    );
    let outcome = adapter.test_connection(&context).await.unwrap();
    assert!(outcome.ok);
    assert_eq!(outcome.capability, NonDestructiveTest::ApiProbe);
    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "GET");
    assert_eq!(requests[0].path(), "/probe");

    let mut config_only = custom_definition(&server.base_url());
    config_only.request_template = json!({
        "method": "POST",
        "url": format!("{}/send", server.base_url()),
        "headers": {"Authorization": "Bearer {{credentials.api_key}}"},
        "body": {"to": "{{message.to}}"}
    });
    let adapter = CustomHttpAdapter::new(&config_only)
        .unwrap()
        .with_policy(loopback_policy());
    let outcome = adapter.test_connection(&context).await.unwrap();
    assert!(outcome.ok);
    assert_eq!(outcome.capability, NonDestructiveTest::ConfigOnly);
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test]
async fn custom_http_ssrf_rejects_private_and_insecure_endpoints() {
    let private = CustomProviderDefinition::new(
        "custom_private",
        ChannelKind::Email,
        "Private",
        "none",
        json!([]),
        json!({"method": "POST", "url": "{{config.endpoint}}", "body": {"to": "{{message.to}}"}}),
        json!({}),
    );
    let adapter = CustomHttpAdapter::new(&private).unwrap();
    let client = test_client();
    let msg = sample_message(ChannelKind::Email);
    let creds = json!({});
    let public_metadata = json!({"endpoint": "https://169.254.169.254/latest/meta-data"});
    let context = ctx(
        &client,
        ChannelKind::Email,
        "custom_private",
        &creds,
        &public_metadata,
    );
    let err = adapter.send(&context, &msg).await.unwrap_err();
    assert!(matches!(
        err,
        ProviderError::Permanent { ref reason, .. } if reason == "ssrf_blocked"
    ));

    let public_http = json!({"endpoint": "http://169.254.169.254/latest/meta-data"});
    let context = ctx(
        &client,
        ChannelKind::Email,
        "custom_private",
        &creds,
        &public_http,
    );
    let err = adapter.send(&context, &msg).await.unwrap_err();
    assert!(matches!(
        err,
        ProviderError::Permanent { ref reason, .. } if reason == "invalid_endpoint_url"
    ));

    let public_loopback = json!({"endpoint": "https://127.0.0.1/send"});
    let context = ctx(
        &client,
        ChannelKind::Email,
        "custom_private",
        &creds,
        &public_loopback,
    );
    let err = adapter
        .validate_config(context.public_config, &creds)
        .unwrap_err();
    assert!(matches!(
        err,
        ProviderError::Permanent { ref reason, .. } if reason == "ssrf_blocked"
    ));
}

#[tokio::test]
async fn custom_http_callback_hmac_verification_and_parsing() {
    let mut def = custom_definition("https://api.example.invalid");
    def.callback_enabled = true;
    let adapter = CustomHttpAdapter::new(&def).unwrap();
    let client = test_client();
    let credentials = json!({"api_key": "secret-token-123", "callback_secret": "cb-secret"});
    let public = custom_public();
    let context = ctx(
        &client,
        ChannelKind::Email,
        "custom_acme",
        &credentials,
        &public,
    );
    let body = br#"{"event_type":"delivered","provider_message_id":"pm-1","recipient":"user@example.com","metadata":{"attempt":1}}"#;
    let now = Utc::now().timestamp();
    let timestamp = now.to_string();
    let mut signing_input = format!("{timestamp}.").into_bytes();
    signing_input.extend_from_slice(body);
    let signature = format!("sha256={}", hmac_sha256_hex("cb-secret", &signing_input));
    let mut headers = BTreeMap::new();
    headers.insert("X-OpenEngage-Signature".into(), signature.clone());
    headers.insert("X-OpenEngage-Timestamp".into(), timestamp.clone());
    headers.insert("X-OpenEngage-Event-Id".into(), "evt-1".into());
    let callback = RawCallback {
        headers: headers.clone(),
        query: BTreeMap::new(),
        body: body.to_vec(),
        method: "POST".into(),
        path: "/webhooks/providers/custom_acme/conn".into(),
        url: "https://app.example/webhooks/providers/custom_acme/conn".into(),
    };
    let verified = adapter.verify_callback(&context, &callback).await.unwrap();
    assert!(verified.verified);
    assert_eq!(verified.mechanism, "custom_hmac_sha256");
    let events = adapter.parse_callback(&context, &callback).unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].event_type, "delivered");
    assert_eq!(events[0].provider_event_id, "evt-1");
    assert_eq!(events[0].provider_message_id.as_deref(), Some("pm-1"));
    assert_eq!(events[0].recipient.as_deref(), Some("user@example.com"));

    let mut tampered = callback.clone();
    tampered.body = br#"{"event_type":"failed"}"#.to_vec();
    let err = adapter
        .verify_callback(&context, &tampered)
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        ProviderError::Permanent { ref reason, .. } if reason == "callback_signature_invalid"
    ));

    let mut bad_sig = callback.clone();
    bad_sig
        .headers
        .insert("X-OpenEngage-Signature".into(), "sha256=deadbeef".into());
    assert!(adapter.verify_callback(&context, &bad_sig).await.is_err());

    let mut missing = callback.clone();
    missing.headers.remove("X-OpenEngage-Signature");
    assert!(adapter.verify_callback(&context, &missing).await.is_err());

    let stale_ts = (now - 301).to_string();
    let mut stale_input = format!("{stale_ts}.").into_bytes();
    stale_input.extend_from_slice(body);
    let mut stale = callback.clone();
    stale
        .headers
        .insert("X-OpenEngage-Timestamp".into(), stale_ts);
    stale.headers.insert(
        "X-OpenEngage-Signature".into(),
        format!("sha256={}", hmac_sha256_hex("cb-secret", &stale_input)),
    );
    let err = adapter.verify_callback(&context, &stale).await.unwrap_err();
    assert!(matches!(
        err,
        ProviderError::Permanent { ref reason, .. } if reason == "callback_signature_invalid"
    ));

    let mut disabled = custom_definition("https://api.example.invalid");
    disabled.callback_enabled = false;
    let disabled_adapter = CustomHttpAdapter::new(&disabled).unwrap();
    assert!(disabled_adapter
        .verify_callback(&context, &callback)
        .await
        .is_err());
}

// ---------------------------------------------------------------------------
// Environment credentials
// ---------------------------------------------------------------------------

fn env_map(pairs: &[(&str, &str)]) -> HashMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect()
}

#[test]
fn environment_credential_resolver_mapping() {
    let ses_env = env_map(&[
        ("OPENENGAGE_SES_ACCESS_KEY_ID", "AKID"),
        ("OPENENGAGE_SES_SECRET_ACCESS_KEY", "SECRET"),
        ("OPENENGAGE_SES_REGION", "eu-west-1"),
        ("OPENENGAGE_SES_FROM_EMAIL", "from@example.com"),
        (
            "OPENENGAGE_SES_ENDPOINT_URL",
            "https://email.example.invalid",
        ),
        ("OPENENGAGE_SES_SNS_TOPIC_ARN", "arn:topic"),
    ]);
    let ses =
        resolve_environment_credentials("ses", ChannelKind::Email, &json!({}), &ses_env).unwrap();
    assert_eq!(ses["access_key_id"], "AKID");
    assert_eq!(ses["secret_access_key"], "SECRET");
    assert_eq!(ses["region"], "eu-west-1");
    assert_eq!(ses["from_email"], "from@example.com");
    assert_eq!(ses["sns_topic_arn"], "arn:topic");

    let aws_fallback = env_map(&[
        ("AWS_ACCESS_KEY_ID", "AWSKEY"),
        ("AWS_SECRET_ACCESS_KEY", "AWSSECRET"),
        ("AWS_REGION", "us-east-2"),
    ]);
    let ses = resolve_environment_credentials("ses", ChannelKind::Email, &json!({}), &aws_fallback)
        .unwrap();
    assert_eq!(ses["access_key_id"], "AWSKEY");
    assert_eq!(ses["secret_access_key"], "AWSSECRET");
    assert_eq!(ses["region"], "us-east-2");

    let twilio_env = env_map(&[
        ("TWILIO_ACCOUNT_SID", "ACENV"),
        ("TWILIO_AUTH_TOKEN", "TOKEN"),
        ("TWILIO_FROM_NUMBER", "+1555"),
        (
            "OPENENGAGE_TWILIO_ENDPOINT_URL",
            "https://twilio.example.invalid",
        ),
    ]);
    let twilio =
        resolve_environment_credentials("twilio", ChannelKind::Sms, &json!({}), &twilio_env)
            .unwrap();
    assert_eq!(twilio["account_sid"], "ACENV");
    assert_eq!(twilio["auth_token"], "TOKEN");
    assert_eq!(twilio["from_number"], "+1555");
    assert_eq!(twilio["endpoint_url"], "https://twilio.example.invalid");

    let legacy_fcm_env = env_map(&[
        ("OPENENGAGE_FCM_SERVER_KEY", "fcm-server-key"),
        (
            "OPENENGAGE_FCM_ENDPOINT",
            "https://fcm.example.invalid/send",
        ),
    ]);
    let legacy_fcm = resolve_environment_credentials(
        "fcm",
        ChannelKind::Push,
        &json!({"provider_mode": "legacy_server_key", "legacy": true}),
        &legacy_fcm_env,
    )
    .unwrap();
    assert_eq!(legacy_fcm["server_key"], "fcm-server-key");
    assert_eq!(
        legacy_fcm["endpoint_url"],
        "https://fcm.example.invalid/send"
    );

    let service_account = json!({
        "private_key": "-----BEGIN PRIVATE KEY-----\nabc\n-----END PRIVATE KEY-----",
        "client_email": "svc@example.iam.gserviceaccount.com",
        "project_id": "proj-1",
        "token_uri": "https://oauth2.example.invalid/token"
    })
    .to_string();
    let modern_fcm_env = env_map(&[(
        "OPENENGAGE_FCM_SERVICE_ACCOUNT_JSON",
        service_account.as_str(),
    )]);
    let modern_fcm = resolve_environment_credentials(
        "fcm",
        ChannelKind::Push,
        &json!({"provider_mode": "fcm_v1"}),
        &modern_fcm_env,
    )
    .unwrap();
    assert_eq!(
        modern_fcm["client_email"],
        "svc@example.iam.gserviceaccount.com"
    );
    assert_eq!(modern_fcm["project_id"], "proj-1");
    assert!(modern_fcm["private_key"]
        .as_str()
        .unwrap()
        .contains("BEGIN PRIVATE KEY"));
    assert_eq!(
        modern_fcm["token_uri"],
        "https://oauth2.example.invalid/token"
    );

    let apns_env = env_map(&[
        ("OPENENGAGE_APNS_KEY_ID", "KEYID"),
        ("OPENENGAGE_APNS_TEAM_ID", "TEAMID"),
        ("OPENENGAGE_APNS_BUNDLE_ID", "com.example.app"),
        (
            "OPENENGAGE_APNS_PRIVATE_KEY",
            "-----BEGIN PRIVATE KEY-----\npem\n-----END PRIVATE KEY-----",
        ),
        ("OPENENGAGE_APNS_ENVIRONMENT", "sandbox"),
    ]);
    let apns =
        resolve_environment_credentials("apns", ChannelKind::Push, &json!({}), &apns_env).unwrap();
    assert_eq!(apns["key_id"], "KEYID");
    assert_eq!(apns["team_id"], "TEAMID");
    assert_eq!(apns["bundle_id"], "com.example.app");
    assert_eq!(apns["environment"], "sandbox");
    assert!(apns["private_key"]
        .as_str()
        .unwrap()
        .contains("BEGIN PRIVATE KEY"));

    let legacy_apns_env = env_map(&[
        ("OPENENGAGE_APNS_BEARER_TOKEN", "apns-bearer"),
        ("OPENENGAGE_APNS_ENDPOINT", "https://apns.example.invalid"),
    ]);
    let legacy_apns = resolve_environment_credentials(
        "apns",
        ChannelKind::Push,
        &json!({"provider_mode": "legacy_bearer"}),
        &legacy_apns_env,
    )
    .unwrap();
    assert_eq!(legacy_apns["bearer_token"], "apns-bearer");
    assert_eq!(legacy_apns["endpoint_url"], "https://apns.example.invalid");

    assert_eq!(
        resolve_environment_credentials(
            "openengage_in_app",
            ChannelKind::InApp,
            &json!({}),
            &env_map(&[])
        )
        .unwrap(),
        json!({})
    );
    assert_eq!(
        resolve_environment_credentials(
            "signed_webhook",
            ChannelKind::Webhook,
            &json!({}),
            &env_map(&[])
        )
        .unwrap(),
        json!({})
    );
    assert!(resolve_environment_credentials(
        "custom_x",
        ChannelKind::Email,
        &json!({}),
        &env_map(&[])
    )
    .is_err());
    assert!(resolve_environment_credentials(
        "unknown",
        ChannelKind::Email,
        &json!({}),
        &env_map(&[])
    )
    .is_err());
}

// ---------------------------------------------------------------------------
// Credentials / redaction / rotation
// ---------------------------------------------------------------------------

#[test]
fn credential_helpers_redaction_and_rotation() {
    assert!(is_secret_field_name("api_key"));
    assert!(is_secret_field_name("Authorization"));
    assert!(is_secret_field_name("private_key"));
    assert!(!is_secret_field_name("region"));

    let value = json!({
        "region": "us-east-1",
        "api_key": "k-123",
        "nested": {"auth_secret": "s-456", "keep": true}
    });
    let stripped = strip_secret_fields(&value);
    assert_eq!(stripped["region"], "us-east-1");
    assert!(stripped.get("api_key").is_none());
    assert!(stripped["nested"].get("auth_secret").is_none());
    assert_eq!(stripped["nested"]["keep"], true);
    let redacted = redact_secret_fields(&value);
    assert_eq!(redacted["api_key"], "[REDACTED]");
    assert_eq!(redacted["nested"]["auth_secret"], "[REDACTED]");
    assert_eq!(redacted["region"], "us-east-1");

    let secrets = secret_strings_in(&value);
    assert!(secrets.contains(&"k-123".to_string()));
    assert!(secrets.contains(&"s-456".to_string()));
    let text = format!(
        "key=k-123 base64={} auth=Bearer s-456",
        base64::engine::general_purpose::STANDARD.encode("k-123")
    );
    let safe = redact_text(&text, &secrets);
    assert!(!safe.contains("k-123"));
    assert!(!safe.contains("s-456"));
    assert!(safe.contains("[REDACTED]"));

    let existing = json!({"access_token": "old", "refresh_token": "keep", "legacy": "x"});
    let rotation = CredentialRotation {
        credentials: json!({"access_token": "new", "legacy": null, "added": "y"}),
        expires_at: None,
        scopes: None,
        reason: Some("test".into()),
    };
    validate_rotation(&rotation).unwrap();
    let merged = merge_credential_rotation(&existing, &rotation).unwrap();
    assert_eq!(merged["access_token"], "new");
    assert_eq!(merged["refresh_token"], "keep");
    assert!(merged.get("legacy").is_none());
    assert_eq!(merged["added"], "y");
    assert!(merge_credential_rotation(
        &existing,
        &CredentialRotation {
            credentials: json!("not-object"),
            expires_at: None,
            scopes: None,
            reason: None,
        }
    )
    .is_err());
    let empty = CredentialRotation {
        credentials: json!({}),
        expires_at: None,
        scopes: None,
        reason: None,
    };
    assert!(validate_rotation(&empty).is_err());
    assert_eq!(next_secret_version(0), 1);
    assert_eq!(next_secret_version(4), 5);

    let manifest = SesChannelAdapter::manifest();
    assert!(required_secret_fields_present(&manifest, &json!({"secret_access_key": "x"})).is_ok());
    assert!(required_secret_fields_present(&manifest, &json!({})).is_err());

    // Debug/Display must not leak credentials.
    let client = test_client();
    let creds = json!({"api_key": "do-not-leak"});
    let public = json!({});
    let context = ctx(&client, ChannelKind::Email, "custom_acme", &creds, &public);
    let debug = format!("{context:?}");
    assert!(!debug.contains("do-not-leak"));
    assert!(debug.contains("<redacted>"));
    let rotation = CredentialRotation {
        credentials: json!({"access_token": "do-not-leak"}),
        expires_at: None,
        scopes: None,
        reason: Some("rotated".into()),
    };
    let debug = format!("{rotation:?}");
    assert!(!debug.contains("do-not-leak"));
    assert!(debug.contains("<redacted>"));
}

// ---------------------------------------------------------------------------
// OAuth core
// ---------------------------------------------------------------------------

#[test]
fn oauth_state_signing_and_rejections() {
    let secret = b"master-key-for-tests";
    let now = 1_700_000_000i64;
    let (token, state) =
        create_oauth_state(secret, "postmark", ChannelKind::Email, "actor-1", now).unwrap();
    assert_eq!(state.exp, now + super::oauth::OAUTH_STATE_TTL_SECS);
    let verified = verify_oauth_state(secret, &token, now + 10).unwrap();
    assert_eq!(verified, state);

    // Tampered payload or signature rejected.
    let mut tampered = token.clone();
    let last = tampered.pop().unwrap();
    tampered.push(if last == 'A' { 'B' } else { 'A' });
    let err = verify_oauth_state(secret, &tampered, now).unwrap_err();
    assert!(matches!(
        err,
        ProviderError::Permanent { ref reason, .. } if reason == "oauth_state_invalid"
    ));

    let wrong_secret = verify_oauth_state(b"other-key", &token, now).unwrap_err();
    assert!(matches!(
        wrong_secret,
        ProviderError::Permanent { ref reason, .. } if reason == "oauth_state_invalid"
    ));

    let expired = verify_oauth_state(secret, &token, state.exp + 1).unwrap_err();
    assert!(matches!(
        expired,
        ProviderError::Permanent { ref reason, .. } if reason == "oauth_state_invalid"
    ));

    assert!(verify_oauth_state(secret, "not-a-token", now).is_err());
    assert!(verify_oauth_state(secret, "a.b.c", now).is_err());
    assert!(create_oauth_state(secret, "postmark", ChannelKind::Email, "", now).is_err());
    let signed_manual = super::oauth::sign_oauth_state(
        secret,
        &OAuthState {
            provider_key: "".into(),
            channel: ChannelKind::Email,
            actor_id: "actor".into(),
            nonce: "n".into(),
            exp: now + 10,
        },
    )
    .unwrap();
    assert!(verify_oauth_state(secret, &signed_manual, now).is_err());
}

#[test]
fn oauth_authorize_url_and_status_helpers() {
    let url = build_authorize_url(
        "https://provider.example/oauth/authorize?prompt=consent",
        "client-1",
        "https://app.example/v1/channels/oauth/callback",
        "state-token",
        &["read".into(), "write".into()],
        &[("access_type", "offline")],
    )
    .unwrap();
    let parsed = reqwest::Url::parse(&url).unwrap();
    let pairs: HashMap<String, String> = parsed.query_pairs().into_owned().collect();
    assert_eq!(pairs.get("prompt").map(String::as_str), Some("consent"));
    assert_eq!(pairs.get("client_id").map(String::as_str), Some("client-1"));
    assert_eq!(pairs.get("response_type").map(String::as_str), Some("code"));
    assert_eq!(pairs.get("state").map(String::as_str), Some("state-token"));
    assert_eq!(pairs.get("scope").map(String::as_str), Some("read write"));
    assert_eq!(
        pairs.get("access_type").map(String::as_str),
        Some("offline")
    );
    assert!(build_authorize_url(
        "http://provider.example/auth",
        "c",
        "https://app.example/cb",
        "s",
        &[],
        &[]
    )
    .is_err());

    let status = oauth_status_for_manifest(true, true);
    assert!(status.supported && status.configured);
    let status = oauth_status_for_manifest(false, true);
    assert!(!status.supported && !status.configured);

    let app = OAuthAppConfig {
        client_id: "client-id".into(),
        client_secret: "very-secret".into(),
    };
    let debug = format!("{app:?}");
    assert!(!debug.contains("very-secret"));
    assert!(debug.contains("<redacted>"));
}

fn parse_form_pairs(body: &[u8]) -> HashMap<String, String> {
    url::form_urlencoded::parse(body)
        .into_owned()
        .collect::<HashMap<_, _>>()
}

#[tokio::test]
async fn oauth_code_exchange_refresh_mapping_and_error_redaction() {
    let server = FakeServer::start(|req| {
        if req.path() == "/token" {
            let form = parse_form_pairs(&req.body);
            match form.get("grant_type").map(String::as_str) {
                Some("authorization_code") => FakeResponse::json(
                    200,
                    json!({
                        "access_token": "access-1",
                        "refresh_token": "refresh-1",
                        "expires_in": 3600,
                        "scope": "read write",
                        "token_type": "Bearer"
                    }),
                ),
                Some("refresh_token") => {
                    FakeResponse::json(200, json!({"access_token": "access-2", "expires_in": 7200}))
                }
                _ => FakeResponse::json(400, json!({"error": "invalid_request"})),
            }
        } else if req.path() == "/token-error" {
            FakeResponse::json(
                400,
                json!({
                    "error": "invalid_grant",
                    "echo": "client-secret-123 code-123 rejected"
                }),
            )
        } else if req.path() == "/token-429" {
            FakeResponse::json(429, json!({"error": "slow_down"})).with_header("retry-after", "7")
        } else {
            FakeResponse::json(500, json!({"error": "server_error"}))
        }
    });
    let client = test_client();
    let app = OAuthAppConfig {
        client_id: "client-id".into(),
        client_secret: "client-secret-123".into(),
    };
    let endpoint = OAuthTokenEndpoint::new(server.url("/token"), &app);
    let tokens = exchange_authorization_code(
        &client,
        &endpoint,
        "code-123",
        "https://app.example/v1/channels/oauth/callback",
    )
    .await
    .unwrap();
    assert_eq!(tokens.access_token, "access-1");
    assert_eq!(tokens.refresh_token.as_deref(), Some("refresh-1"));
    assert_eq!(
        tokens.scopes,
        Some(vec!["read".to_string(), "write".to_string()])
    );
    assert_eq!(tokens.token_type.as_deref(), Some("Bearer"));
    assert!(tokens.expires_at.is_some());

    let requests = server.requests();
    let req = &requests[0];
    assert_eq!(req.method, "POST");
    assert_eq!(req.path(), "/token");
    assert_eq!(req.target, "/token");
    assert!(req
        .header("content-type")
        .unwrap()
        .starts_with("application/x-www-form-urlencoded"));
    let form = parse_form_pairs(&req.body);
    assert_eq!(
        form.get("grant_type").map(String::as_str),
        Some("authorization_code")
    );
    assert_eq!(form.get("code").map(String::as_str), Some("code-123"));
    assert_eq!(form.get("client_id").map(String::as_str), Some("client-id"));
    assert_eq!(
        form.get("client_secret").map(String::as_str),
        Some("client-secret-123")
    );
    assert_eq!(
        form.get("redirect_uri").map(String::as_str),
        Some("https://app.example/v1/channels/oauth/callback")
    );

    // Refresh uses grant_type=refresh_token and preserves existing refresh token on merge.
    let refreshed = refresh_access_token(&client, &endpoint, "refresh-1")
        .await
        .unwrap();
    assert_eq!(refreshed.access_token, "access-2");
    assert!(refreshed.refresh_token.is_none());
    let requests = server.requests();
    let refresh_form = parse_form_pairs(&requests.last().unwrap().body);
    assert_eq!(
        refresh_form.get("grant_type").map(String::as_str),
        Some("refresh_token")
    );
    assert_eq!(
        refresh_form.get("refresh_token").map(String::as_str),
        Some("refresh-1")
    );

    let existing = json!({"refresh_token": "refresh-1", "keep": true});
    let merged = apply_oauth_tokens(&existing, &refreshed);
    assert_eq!(merged["access_token"], "access-2");
    assert_eq!(merged["refresh_token"], "refresh-1");
    assert_eq!(merged["keep"], true);
    assert!(merged["expires_at"].as_str().is_some());
    let rotation = tokens_to_rotation(&existing, &tokens, "oauth_connected");
    assert_eq!(rotation.reason.as_deref(), Some("oauth_connected"));
    assert_eq!(rotation.scopes, tokens.scopes);
    assert_eq!(rotation.credentials["access_token"], "access-1");

    // Error bodies echoing secrets are redacted; invalid_grant maps to AuthExpired.
    let err_endpoint = OAuthTokenEndpoint::new(server.url("/token-error"), &app);
    let err =
        exchange_authorization_code(&client, &err_endpoint, "code-123", "https://app.example/cb")
            .await
            .unwrap_err();
    assert!(matches!(err, ProviderError::AuthExpired(_)));
    let text = err.to_string();
    assert!(!text.contains("client-secret-123"));
    assert!(!text.contains("code-123"));
    assert!(text.contains("[REDACTED]"));

    let limited_endpoint = OAuthTokenEndpoint::new(server.url("/token-429"), &app);
    let err =
        exchange_authorization_code(&client, &limited_endpoint, "code", "https://app.example/cb")
            .await
            .unwrap_err();
    match err {
        ProviderError::RateLimited { retry_after, .. } => assert_eq!(retry_after, Some(7)),
        other => panic!("unexpected error: {other:?}"),
    }

    let server_err_endpoint = OAuthTokenEndpoint::new(server.url("/token-500"), &app);
    let err = exchange_authorization_code(
        &client,
        &server_err_endpoint,
        "code",
        "https://app.example/cb",
    )
    .await
    .unwrap_err();
    assert!(matches!(err, ProviderError::Retryable { .. }));
}

// ---------------------------------------------------------------------------
// Refresh hook
// ---------------------------------------------------------------------------

fn refresh_manifest() -> ProviderManifest {
    let mut manifest = LegacyPushChannelAdapter::fcm_manifest();
    manifest.provider_key = "stub_refresh".into();
    manifest.capabilities.token_refresh = true;
    manifest
}

#[tokio::test]
async fn refresh_hook_expiry_and_rotation_validation() {
    let now = Utc::now();
    assert!(credential_expiry(&json!({"expires_at": now.to_rfc3339()})).is_some());
    let secs = (now + ChronoDuration::seconds(120)).timestamp();
    let parsed = credential_expiry(&json!({"expires_at": secs})).unwrap();
    assert_eq!(parsed.timestamp(), secs);
    let millis = (now + ChronoDuration::seconds(120)).timestamp_millis();
    let parsed = credential_expiry(&json!({"expires_at": millis})).unwrap();
    assert_eq!(parsed.timestamp(), millis / 1000);
    assert!(credential_expiry(&json!({})).is_none());

    let soon = json!({"expires_at": (now + ChronoDuration::seconds(60)).timestamp()});
    let later = json!({"expires_at": (now + ChronoDuration::seconds(600)).timestamp()});
    assert!(needs_refresh(&soon, now));
    assert!(!needs_refresh(&later, now));
    assert!(!needs_refresh(&json!({}), now));

    let rotation = CredentialRotation {
        credentials: json!({"access_token": "fresh", "expires_at": (now + ChronoDuration::seconds(3600)).timestamp()}),
        expires_at: Some(now + ChronoDuration::seconds(3600)),
        scopes: Some(vec!["read".into()]),
        reason: Some("refresh".into()),
    };
    assert_eq!(rotation_expiry(&rotation), rotation.expires_at);

    let server = FakeServer::start(|_| FakeResponse::json(200, json!({})));
    let client = test_client();
    let manifest = refresh_manifest();
    let adapter = StubAdapter {
        manifest: manifest.clone(),
        rotation: Some(rotation.clone()),
    };
    let public = json!({});
    let creds = soon.clone();
    let mut context = ctx(&client, ChannelKind::Push, "stub_refresh", &creds, &public);
    let rotated = refresh_if_due(&adapter, &mut context, now).await.unwrap();
    assert_eq!(rotated, Some(rotation.clone()));
    let mut context = ctx(&client, ChannelKind::Push, "stub_refresh", &creds, &public);
    let rotated = refresh_credentials_now(&adapter, &mut context)
        .await
        .unwrap();
    assert_eq!(rotated, Some(rotation.clone()));

    // Not due -> no refresh.
    let creds_later = later.clone();
    let mut context = ctx(
        &client,
        ChannelKind::Push,
        "stub_refresh",
        &creds_later,
        &public,
    );
    assert!(refresh_if_due(&adapter, &mut context, now)
        .await
        .unwrap()
        .is_none());

    // Manifest without token_refresh -> no refresh even when due.
    let mut no_refresh = manifest.clone();
    no_refresh.capabilities.token_refresh = false;
    let no_refresh_adapter = StubAdapter {
        manifest: no_refresh,
        rotation: Some(rotation.clone()),
    };
    let mut context = ctx(&client, ChannelKind::Push, "stub_refresh", &creds, &public);
    assert!(refresh_if_due(&no_refresh_adapter, &mut context, now)
        .await
        .unwrap()
        .is_none());

    // Empty rotation rejected before persistence.
    let bad_rotation = StubAdapter {
        manifest,
        rotation: Some(CredentialRotation {
            credentials: json!({}),
            expires_at: None,
            scopes: None,
            reason: None,
        }),
    };
    let mut context = ctx(&client, ChannelKind::Push, "stub_refresh", &creds, &public);
    assert!(refresh_credentials_now(&bad_rotation, &mut context)
        .await
        .is_err());
    let _ = server;
}
