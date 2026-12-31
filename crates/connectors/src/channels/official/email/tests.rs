#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use base64::Engine;
use chrono::Utc;
use ring::rand::SystemRandom;
use ring::signature::{EcdsaKeyPair, ECDSA_P256_SHA256_ASN1_SIGNING};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::channels::http::{shared_client, shared_client_with_timeout};
use crate::channels::types::{
    ChannelMessage, ChannelProviderAdapter, NonDestructiveTest, ProviderContext, ProviderError,
    RawCallback,
};
use crate::webhooks::hmac_sha256_hex;

use super::mailgun::MailgunAdapter;
use super::postmark::PostmarkAdapter;
use super::resend::ResendAdapter;
use super::sendgrid::SendGridAdapter;
use super::{adapters, common};

type StatusHeaderCase = (u16, Option<(&'static str, &'static str)>, &'static str);
type StatusHeaderBodyCase = (
    u16,
    Option<(&'static str, &'static str)>,
    Option<Value>,
    &'static str,
);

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

    fn empty(status: u16) -> Self {
        FakeResponse {
            status,
            headers: Vec::new(),
            body: Vec::new(),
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
    let mut out = format!("HTTP/1.1 {} Response\r\n", response.status);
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

fn ctx<'a>(
    client: &'a reqwest::Client,
    provider_key: &'a str,
    credentials: &'a Value,
    public: &'a Value,
) -> ProviderContext<'a> {
    ProviderContext::new(
        client,
        Uuid::nil(),
        open_engage_domain::ChannelKind::Email,
        provider_key,
        credentials,
        public,
        "https://app.example",
    )
}

fn sample_message() -> ChannelMessage {
    ChannelMessage {
        message_id: "msg-1".into(),
        to: "user@example.com".into(),
        from: None,
        subject: Some("Hello".into()),
        body: Some("Plain body".into()),
        html: Some("<p>Html body</p>".into()),
        data: json!({}),
        locale: Some("en".into()),
        unsubscribe_url: Some("https://app.example/unsubscribe".into()),
        tags: vec![("campaign".into(), "welcome".into())],
        status_callback: None,
    }
}

fn callback(headers: &[(&str, &str)], body: &str) -> RawCallback {
    let mut map = BTreeMap::new();
    for (name, value) in headers {
        map.insert((*name).to_string(), (*value).to_string());
    }
    RawCallback {
        headers: map,
        query: BTreeMap::new(),
        body: body.as_bytes().to_vec(),
        method: "POST".into(),
        path: "/webhooks".into(),
        url: "https://app.example/webhooks".into(),
    }
}

fn assert_callback_invalid(err: ProviderError) {
    assert!(
        matches!(
            &err,
            ProviderError::Permanent { reason, .. } if reason == "callback_signature_invalid"
        ),
        "{err}"
    );
}

// ---------------------------------------------------------------------------
// Seam, manifests and logos
// ---------------------------------------------------------------------------

#[test]
fn adapters_expose_all_four_email_manifests() {
    let adapters = adapters();
    assert_eq!(adapters.len(), 4);
    let keys: Vec<String> = adapters
        .iter()
        .map(|adapter| adapter.manifest().provider_key)
        .collect();
    for key in ["sendgrid", "mailgun", "postmark", "resend"] {
        assert!(keys.iter().any(|value| value == key), "missing {key}");
    }
    for adapter in adapters {
        let manifest = adapter.manifest();
        assert_eq!(manifest.channel, open_engage_domain::ChannelKind::Email);
        assert_eq!(manifest.logo.key, manifest.provider_key);
        assert_eq!(
            manifest.logo.src,
            format!("/provider-logos/{}.svg", manifest.provider_key)
        );
        assert_eq!(manifest.logo.background.as_deref(), Some("light"));
        assert!(manifest.capabilities.direct_send);
        assert!(manifest.capabilities.event_webhook);
        assert!(manifest.capabilities.inbound_callbacks);
        assert!(manifest.capabilities.delivery_receipts);
        assert!(manifest.capabilities.test_send);
        assert_eq!(
            manifest.capabilities.non_destructive_test,
            NonDestructiveTest::ApiProbe
        );
        assert_eq!(
            manifest.source,
            crate::channels::types::ProviderSource::Builtin
        );
        assert!(!manifest.capabilities.attachments);
        assert!(!manifest.capabilities.batch);
        assert!(manifest.setup_fields.iter().any(|field| field.secret));
    }
}

// ---------------------------------------------------------------------------
// SendGrid
// ---------------------------------------------------------------------------

const SENDGRID_SPKI: &str = "MFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAE0iDMeygj1jXVyydHBdQyRT4i1vgK4svjI0Kd8uz0iimNBVMUvtBrlhoC0YSlKMfTF+9IDG+NEUQ63xhS/+2TIw==";
const SENDGRID_PKCS8: &str = "MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgGI0mK70tFuA1WMTDmXuKhXgRu9WIYYtB4xh4Br+kXMyhRANCAATSIMx7KCPWNdXLJ0cF1DJFPiLW+Ariy+MjQp3y7PSKKY0FUxS+0GuWGgLRhKUox9MX70gMb40RRDrfGFL/7ZMj";

fn sign_sendgrid(timestamp: &str, body: &[u8]) -> String {
    let rng = SystemRandom::new();
    let pkcs8 = base64::engine::general_purpose::STANDARD
        .decode(SENDGRID_PKCS8)
        .unwrap();
    let key = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &pkcs8, &rng).unwrap();
    let mut signed = timestamp.as_bytes().to_vec();
    signed.extend_from_slice(body);
    let sig = key.sign(&rng, &signed).unwrap();
    base64::engine::general_purpose::STANDARD.encode(sig.as_ref())
}

fn sendgrid_config(server: &FakeServer) -> (Value, Value) {
    (
        json!({"api_key": "SG.secret-key-123"}),
        json!({
            "from_email": "sender@example.com",
            "from_name": "Sender",
            "endpoint_url": server.base_url(),
            "webhook_verification_key": SENDGRID_SPKI,
        }),
    )
}

#[tokio::test]
async fn sendgrid_send_uses_bearer_json_and_extracts_message_id() {
    let server = FakeServer::start(|_req| {
        FakeResponse::empty(202).with_header("X-Message-Id", "sg-msg-123")
    });
    let client = test_client();
    let (credentials, public) = sendgrid_config(&server);
    let context = ctx(&client, "sendgrid", &credentials, &public);
    let outcome = SendGridAdapter
        .send(&context, &sample_message())
        .await
        .unwrap();
    assert_eq!(outcome.provider_message_id, "sg-msg-123");
    assert_eq!(outcome.status_code, Some(202));

    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    let req = &requests[0];
    assert_eq!(req.method, "POST");
    assert_eq!(req.path(), "/v3/mail/send");
    assert_eq!(
        req.header("authorization"),
        Some("Bearer SG.secret-key-123")
    );
    let body = req.body_json();
    assert_eq!(body["from"]["email"], "sender@example.com");
    assert_eq!(body["from"]["name"], "Sender");
    assert_eq!(
        body["personalizations"][0]["to"][0]["email"],
        "user@example.com"
    );
    assert_eq!(body["personalizations"][0]["subject"], "Hello");
    assert_eq!(
        body["personalizations"][0]["headers"]["List-Unsubscribe"],
        "<https://app.example/unsubscribe>"
    );
    assert_eq!(body["content"][0]["type"], "text/plain");
    assert_eq!(body["content"][1]["type"], "text/html");
    assert_eq!(body["custom_args"]["campaign"], "welcome");
}

#[tokio::test]
async fn sendgrid_sandbox_mode_and_missing_message_id_is_ambiguous() {
    let server = FakeServer::start(|_req| FakeResponse::empty(202));
    let client = test_client();
    let (credentials, mut public) = sendgrid_config(&server);
    public["sandbox_mode"] = json!(true);
    let context = ctx(&client, "sendgrid", &credentials, &public);
    let err = SendGridAdapter
        .send(&context, &sample_message())
        .await
        .unwrap_err();
    assert!(matches!(err, ProviderError::Ambiguous(_)), "{err}");
    assert!(server.requests()[0].body_json()["mail_settings"]["sandbox_mode"]["enable"] == true);
}

#[tokio::test]
async fn sendgrid_probe_never_calls_send_endpoint_and_maps_errors() {
    let server = FakeServer::start(|req| match req.path() {
        "/v3/scopes" => FakeResponse::json(200, json!({"scopes": []})),
        _ => FakeResponse::json(500, json!({"errors": [{"message": "unexpected"}]})),
    });
    let client = test_client();
    let (credentials, public) = sendgrid_config(&server);
    let context = ctx(&client, "sendgrid", &credentials, &public);
    let outcome = SendGridAdapter.test_connection(&context).await.unwrap();
    assert!(outcome.ok);
    assert_eq!(outcome.capability, NonDestructiveTest::ApiProbe);
    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "GET");
    assert_eq!(requests[0].path(), "/v3/scopes");
    assert!(requests.iter().all(|req| req.path() != "/v3/mail/send"));
}

#[tokio::test]
async fn sendgrid_error_classification_and_redaction() {
    let cases: Vec<StatusHeaderCase> = vec![
        (400, None, "provider_rejected"),
        (401, None, "provider_auth_failed"),
        (403, None, "provider_auth_failed"),
        (413, None, "provider_rejected"),
        (429, Some(("Retry-After", "120")), "provider_rate_limited"),
        (500, Some(("Retry-After", "30")), "provider_unavailable"),
    ];
    for (status, header, expected_code) in cases {
        let server = FakeServer::start(move |_req| {
            let mut response = FakeResponse::json(
                status,
                json!({"errors": [{"message": "failure SG.secret-key-123"}]}),
            );
            if let Some((name, value)) = header {
                response = response.with_header(name, value);
            }
            response
        });
        let client = test_client();
        let (credentials, public) = sendgrid_config(&server);
        let context = ctx(&client, "sendgrid", &credentials, &public);
        let err = SendGridAdapter
            .send(&context, &sample_message())
            .await
            .unwrap_err();
        assert_eq!(err.error_code(), expected_code, "status {status}: {err}");
        assert!(!err.to_string().contains("SG.secret-key-123"), "{err}");
        if status == 429 {
            assert_eq!(err.retry_after(), Some(120));
        }
        if status == 500 {
            assert_eq!(err.retry_after(), Some(30));
        }
    }
}

#[tokio::test]
async fn sendgrid_timeout_is_ambiguous_and_connect_failure_retryable() {
    let server = FakeServer::start(|_req| {
        thread::sleep(Duration::from_millis(200));
        FakeResponse::empty(202).with_header("X-Message-Id", "late")
    });
    let client = shared_client_with_timeout(Duration::from_millis(40)).unwrap();
    let (credentials, public) = sendgrid_config(&server);
    let context = ctx(&client, "sendgrid", &credentials, &public);
    let err = SendGridAdapter
        .send(&context, &sample_message())
        .await
        .unwrap_err();
    assert!(matches!(err, ProviderError::Ambiguous(_)), "{err}");

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let credentials = json!({"api_key": "SG.secret-key-123"});
    let public =
        json!({"from_email": "sender@example.com", "endpoint_url": format!("http://{addr}")});
    let context = ctx(&client, "sendgrid", &credentials, &public);
    let err = SendGridAdapter
        .send(&context, &sample_message())
        .await
        .unwrap_err();
    assert!(matches!(err, ProviderError::Retryable { .. }), "{err}");
}

#[tokio::test]
async fn sendgrid_webhook_verification_and_event_parsing() {
    let client = test_client();
    let (credentials, public) = sendgrid_config(&FakeServer::start(|_| FakeResponse::empty(200)));
    let context = ctx(&client, "sendgrid", &credentials, &public);
    let timestamp = Utc::now().timestamp().to_string();
    let body = r#"[{"event":"delivered","email":"user@example.com","sg_message_id":"sg-1","sg_event_id":"evt-1","timestamp":1700000000,"smtp-id":"<m1>"},{"event":"bounce","email":"user@example.com","sg_message_id":"sg-2","timestamp":1700000001,"type":"bounce","status":"550","reason":"mailbox unavailable"},{"event":"unsubscribe","email":"user@example.com","sg_message_id":"sg-3","timestamp":1700000002,"sg_event_id":"evt-3"}]"#;
    let signature = sign_sendgrid(&timestamp, body.as_bytes());
    let req = callback(
        &[
            ("X-Twilio-Email-Event-Webhook-Signature", &signature),
            ("X-Twilio-Email-Event-Webhook-Timestamp", &timestamp),
        ],
        body,
    );
    let auth = SendGridAdapter
        .verify_callback(&context, &req)
        .await
        .unwrap();
    assert!(auth.verified);
    assert_eq!(auth.mechanism, "sendgrid_ecdsa_p256");

    let events = SendGridAdapter.parse_callback(&context, &req).unwrap();
    assert_eq!(events.len(), 3);
    assert_eq!(events[0].event_type, "delivered");
    assert_eq!(events[0].provider_event_id, "evt-1");
    assert_eq!(events[0].provider_message_id.as_deref(), Some("sg-1"));
    assert_eq!(events[0].recipient.as_deref(), Some("user@example.com"));
    assert_eq!(events[1].event_type, "bounced");
    assert_eq!(events[1].error_code.as_deref(), Some("550"));
    assert_eq!(events[2].event_type, "opt_out");

    let stable_body =
        r#"[{"event":"delivered","email":"user@example.com","timestamp":1700000000}]"#;
    let req2 = callback(&[], stable_body);
    let first = SendGridAdapter.parse_callback(&context, &req2).unwrap();
    let second = SendGridAdapter.parse_callback(&context, &req2).unwrap();
    assert_eq!(first[0].provider_event_id, second[0].provider_event_id);
}

#[tokio::test]
async fn sendgrid_webhook_rejects_invalid_and_stale_signatures() {
    let client = test_client();
    let (credentials, public) = sendgrid_config(&FakeServer::start(|_| FakeResponse::empty(200)));
    let context = ctx(&client, "sendgrid", &credentials, &public);
    let body = r#"[{"event":"delivered","email":"user@example.com","timestamp":1700000000}]"#;

    let timestamp = Utc::now().timestamp().to_string();
    let bad_sig = sign_sendgrid(&timestamp, b"different");
    let req = callback(
        &[
            ("X-Twilio-Email-Event-Webhook-Signature", &bad_sig),
            ("X-Twilio-Email-Event-Webhook-Timestamp", &timestamp),
        ],
        body,
    );
    assert_callback_invalid(
        SendGridAdapter
            .verify_callback(&context, &req)
            .await
            .unwrap_err(),
    );

    let stale_timestamp = (Utc::now().timestamp() - 600).to_string();
    let stale_sig = sign_sendgrid(&stale_timestamp, body.as_bytes());
    let req = callback(
        &[
            ("X-Twilio-Email-Event-Webhook-Signature", &stale_sig),
            ("X-Twilio-Email-Event-Webhook-Timestamp", &stale_timestamp),
        ],
        body,
    );
    assert_callback_invalid(
        SendGridAdapter
            .verify_callback(&context, &req)
            .await
            .unwrap_err(),
    );

    let req = callback(
        &[
            ("X-Twilio-Email-Event-Webhook-Signature", "bm90LWEtc2ln"),
            ("X-Twilio-Email-Event-Webhook-Timestamp", &timestamp),
        ],
        body,
    );
    assert_callback_invalid(
        SendGridAdapter
            .verify_callback(&context, &req)
            .await
            .unwrap_err(),
    );
}

#[test]
fn sendgrid_validation_rejects_bad_config() {
    let public =
        json!({"from_email": "sender@example.com", "webhook_verification_key": "not-a-key"});
    let err = SendGridAdapter
        .validate_config(&public, &json!({"api_key": "SG.key"}))
        .unwrap_err();
    assert!(matches!(err, ProviderError::Config(_)), "{err}");

    let err = SendGridAdapter
        .validate_config(
            &json!({"from_email": "sender@example.com", "region": "mars"}),
            &json!({"api_key": "SG.key"}),
        )
        .unwrap_err();
    assert!(matches!(err, ProviderError::Config(_)), "{err}");

    let err = SendGridAdapter
        .validate_config(&json!({"from_email": "sender@example.com"}), &json!({}))
        .unwrap_err();
    assert!(matches!(err, ProviderError::Config(_)), "{err}");
}

// ---------------------------------------------------------------------------
// Mailgun
// ---------------------------------------------------------------------------

fn mailgun_config(server: &FakeServer) -> (Value, Value) {
    (
        json!({"api_key": "key-secret-123", "webhook_signing_key": "mailgun-signing-key"}),
        json!({
            "domain": "mg.example.com",
            "region": "eu",
            "from_email": "sender@example.com",
            "endpoint_url": server.base_url(),
        }),
    )
}

#[tokio::test]
async fn mailgun_send_uses_basic_auth_form_and_extracts_id() {
    let server = FakeServer::start(|_req| {
        FakeResponse::json(
            200,
            json!({"id": "<abc@mg.example.com>", "message": "Queued. key-secret-123"}),
        )
    });
    let client = test_client();
    let (credentials, public) = mailgun_config(&server);
    let context = ctx(&client, "mailgun", &credentials, &public);
    let outcome = MailgunAdapter
        .send(&context, &sample_message())
        .await
        .unwrap();
    assert_eq!(outcome.provider_message_id, "<abc@mg.example.com>");
    assert_eq!(outcome.status_code, Some(200));
    let capture = outcome.response.unwrap();
    assert!(!capture.body.contains("key-secret-123"), "{}", capture.body);

    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    let req = &requests[0];
    assert_eq!(req.method, "POST");
    assert_eq!(req.path(), "/v3/mg.example.com/messages");
    let expected_auth = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode("api:key-secret-123")
    );
    assert_eq!(req.header("authorization"), Some(expected_auth.as_str()));
    assert_eq!(
        req.header("content-type"),
        Some("application/x-www-form-urlencoded")
    );
    let pairs: BTreeMap<String, String> = url::form_urlencoded::parse(&req.body)
        .into_owned()
        .collect();
    assert_eq!(
        pairs.get("from").map(String::as_str),
        Some("sender@example.com")
    );
    assert_eq!(
        pairs.get("to").map(String::as_str),
        Some("user@example.com")
    );
    assert_eq!(pairs.get("subject").map(String::as_str), Some("Hello"));
    assert_eq!(pairs.get("text").map(String::as_str), Some("Plain body"));
    assert_eq!(
        pairs.get("html").map(String::as_str),
        Some("<p>Html body</p>")
    );
    assert_eq!(
        pairs.get("h:List-Unsubscribe").map(String::as_str),
        Some("<https://app.example/unsubscribe>")
    );
    assert_eq!(pairs.get("v:campaign").map(String::as_str), Some("welcome"));
}

#[tokio::test]
async fn mailgun_probe_never_calls_send_endpoint() {
    let server = FakeServer::start(|req| match req.path() {
        "/v3/domains/mg.example.com" => {
            FakeResponse::json(200, json!({"domain": {"name": "mg.example.com"}}))
        }
        _ => FakeResponse::json(500, json!({"message": "unexpected"})),
    });
    let client = test_client();
    let (credentials, public) = mailgun_config(&server);
    let context = ctx(&client, "mailgun", &credentials, &public);
    let outcome = MailgunAdapter.test_connection(&context).await.unwrap();
    assert!(outcome.ok);
    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "GET");
    assert_eq!(requests[0].path(), "/v3/domains/mg.example.com");
    assert!(requests
        .iter()
        .all(|req| !req.path().ends_with("/messages")));
}

#[tokio::test]
async fn mailgun_error_classification_including_420_and_retry_seconds() {
    let cases: Vec<StatusHeaderBodyCase> = vec![
        (400, None, None, "provider_rejected"),
        (401, None, None, "provider_auth_failed"),
        (404, None, None, "provider_rejected"),
        (420, None, None, "provider_rejected"),
        (
            429,
            Some(("Retry-After", "90")),
            None,
            "provider_rate_limited",
        ),
        (
            429,
            None,
            Some(json!({"message": "slow down", "retry-seconds": 45})),
            "provider_rate_limited",
        ),
        (500, None, None, "provider_unavailable"),
    ];
    for (status, header, body_extra, expected_code) in cases {
        let server = FakeServer::start(move |_req| {
            let mut value = json!({"message": "failed key-secret-123"});
            if let Some(extra) = body_extra.clone() {
                if let (Some(target), Some(extra)) = (value.as_object_mut(), extra.as_object()) {
                    for (k, v) in extra {
                        target.insert(k.clone(), v.clone());
                    }
                }
            }
            let mut response = FakeResponse::json(status, value);
            if let Some((name, value)) = header {
                response = response.with_header(name, value);
            }
            response
        });
        let client = test_client();
        let (credentials, public) = mailgun_config(&server);
        let context = ctx(&client, "mailgun", &credentials, &public);
        let err = MailgunAdapter
            .send(&context, &sample_message())
            .await
            .unwrap_err();
        assert_eq!(err.error_code(), expected_code, "status {status}: {err}");
        assert!(!err.to_string().contains("key-secret-123"), "{err}");
        if status == 429 && header.is_some() {
            assert_eq!(err.retry_after(), Some(90));
        }
        if status == 429 && header.is_none() {
            assert_eq!(err.retry_after(), Some(45));
        }
    }
}

#[tokio::test]
async fn mailgun_webhook_verification_and_event_parsing() {
    let client = test_client();
    let (credentials, public) = mailgun_config(&FakeServer::start(|_| FakeResponse::empty(200)));
    let context = ctx(&client, "mailgun", &credentials, &public);
    let timestamp = Utc::now().timestamp().to_string();
    let token = "token-abc";
    let signature = hmac_sha256_hex(
        "mailgun-signing-key",
        format!("{timestamp}{token}").as_bytes(),
    );
    let body = json!({
        "signature": {"timestamp": timestamp, "token": token, "signature": signature},
        "event-data": {
            "event": "delivered",
            "id": "evt-1",
            "timestamp": 1700000000,
            "recipient": "user@example.com",
            "message": {"headers": {"message-id": "<m1@mg>"}},
            "delivery-status": {"code": 250, "description": "OK"},
        }
    })
    .to_string();
    let req = callback(&[], &body);
    let auth = MailgunAdapter
        .verify_callback(&context, &req)
        .await
        .unwrap();
    assert!(auth.verified);
    assert_eq!(auth.mechanism, "mailgun_hmac_sha256");

    let events = MailgunAdapter.parse_callback(&context, &req).unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].event_type, "delivered");
    assert_eq!(events[0].provider_event_id, "evt-1");
    assert_eq!(events[0].provider_message_id.as_deref(), Some("<m1@mg>"));
    assert_eq!(events[0].recipient.as_deref(), Some("user@example.com"));
    assert_eq!(events[0].error_code.as_deref(), Some("250"));
    assert!(events[0].occurred_at.is_some());

    let permanent = r#"{"event-data":{"event":"permanent_fail","id":"evt-2","timestamp":1700000001,"recipient":"user@example.com","severity":"permanent","reason":"bounce"}}"#;
    let parsed = MailgunAdapter
        .parse_callback(&context, &callback(&[], permanent))
        .unwrap();
    assert_eq!(parsed[0].event_type, "bounced");

    let legacy =
        "event=temporary_fail&timestamp=1700000002&recipient=user%40example.com&token=legacy-token";
    let parsed = MailgunAdapter
        .parse_callback(&context, &callback(&[], legacy))
        .unwrap();
    assert_eq!(parsed[0].event_type, "undelivered");
    assert_eq!(parsed[0].provider_event_id, "legacy-token");

    let unsub =
        "event=unsubscribed&timestamp=1700000003&recipient=user%40example.com&token=unsub-token";
    let parsed = MailgunAdapter
        .parse_callback(&context, &callback(&[], unsub))
        .unwrap();
    assert_eq!(parsed[0].event_type, "opt_out");
    assert!(parsed[0].is_opt_out());
}

#[tokio::test]
async fn mailgun_webhook_rejects_invalid_and_stale() {
    let client = test_client();
    let (credentials, public) = mailgun_config(&FakeServer::start(|_| FakeResponse::empty(200)));
    let context = ctx(&client, "mailgun", &credentials, &public);
    let timestamp = Utc::now().timestamp().to_string();
    let token = "token-abc";

    let body =
        json!({"signature": {"timestamp": timestamp, "token": token, "signature": "deadbeef"}})
            .to_string();
    assert_callback_invalid(
        MailgunAdapter
            .verify_callback(&context, &callback(&[], &body))
            .await
            .unwrap_err(),
    );

    let stale = (Utc::now().timestamp() - 1200).to_string();
    let signature = hmac_sha256_hex("mailgun-signing-key", format!("{stale}{token}").as_bytes());
    let body = json!({"signature": {"timestamp": stale, "token": token, "signature": signature}})
        .to_string();
    assert_callback_invalid(
        MailgunAdapter
            .verify_callback(&context, &callback(&[], &body))
            .await
            .unwrap_err(),
    );

    let body = json!({"event-data": {"event": "delivered"}}).to_string();
    assert_callback_invalid(
        MailgunAdapter
            .verify_callback(&context, &callback(&[], &body))
            .await
            .unwrap_err(),
    );
}

#[test]
fn mailgun_validation_rejects_bad_domain_region_and_key() {
    let public = json!({"domain": "bad domain!", "from_email": "sender@example.com"});
    let credentials = json!({"api_key": "key"});
    let err = MailgunAdapter
        .validate_config(&public, &credentials)
        .unwrap_err();
    assert!(matches!(err, ProviderError::Config(_)), "{err}");

    let public = json!({"domain": "mg.example.com", "from_email": "sender@example.com", "region": "nowhere"});
    let err = MailgunAdapter
        .validate_config(&public, &credentials)
        .unwrap_err();
    assert!(matches!(err, ProviderError::Config(_)), "{err}");

    let err = MailgunAdapter
        .validate_config(
            &json!({"domain": "mg.example.com", "from_email": "sender@example.com"}),
            &json!({}),
        )
        .unwrap_err();
    assert!(matches!(err, ProviderError::Config(_)), "{err}");
}

// ---------------------------------------------------------------------------
// Postmark
// ---------------------------------------------------------------------------

fn postmark_config(server: &FakeServer) -> (Value, Value) {
    (
        json!({"server_token": "pm-secret-token", "webhook_password": "hook-pass-123"}),
        json!({
            "from_email": "sender@example.com",
            "from_name": "Sender",
            "webhook_username": "hook-user",
            "endpoint_url": server.base_url(),
        }),
    )
}

#[tokio::test]
async fn postmark_send_uses_server_token_json_and_extracts_message_id() {
    let server = FakeServer::start(|_req| {
        FakeResponse::json(
            200,
            json!({"MessageID": "pm-msg-123", "SubmittedAt": "2026-12-30T00:00:00Z", "ErrorCode": 0}),
        )
    });
    let client = test_client();
    let (credentials, public) = postmark_config(&server);
    let context = ctx(&client, "postmark", &credentials, &public);
    let outcome = PostmarkAdapter
        .send(&context, &sample_message())
        .await
        .unwrap();
    assert_eq!(outcome.provider_message_id, "pm-msg-123");
    assert_eq!(outcome.metadata["submitted_at"], "2026-12-30T00:00:00Z");

    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    let req = &requests[0];
    assert_eq!(req.method, "POST");
    assert_eq!(req.path(), "/email");
    assert_eq!(
        req.header("x-postmark-server-token"),
        Some("pm-secret-token")
    );
    let body = req.body_json();
    assert_eq!(body["From"], "Sender <sender@example.com>");
    assert_eq!(body["To"], "user@example.com");
    assert_eq!(body["Subject"], "Hello");
    assert_eq!(body["TextBody"], "Plain body");
    assert_eq!(body["HtmlBody"], "<p>Html body</p>");
    assert_eq!(body["MessageStream"], "outbound");
    assert_eq!(body["Headers"][0]["Name"], "List-Unsubscribe");
    assert_eq!(body["Metadata"]["campaign"], "welcome");
}

#[tokio::test]
async fn postmark_probe_uses_safe_server_endpoint() {
    let server = FakeServer::start(|req| match req.path() {
        "/server" => FakeResponse::json(200, json!({"Name": "server", "ID": 1})),
        _ => FakeResponse::json(500, json!({"Message": "unexpected"})),
    });
    let client = test_client();
    let (credentials, public) = postmark_config(&server);
    let context = ctx(&client, "postmark", &credentials, &public);
    let outcome = PostmarkAdapter.test_connection(&context).await.unwrap();
    assert!(outcome.ok);
    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "GET");
    assert_eq!(requests[0].path(), "/server");
    assert!(requests.iter().all(|req| req.path() != "/email"));
}

#[tokio::test]
async fn postmark_error_classification_and_suppression() {
    let cases: Vec<(u16, Value, &'static str)> = vec![
        (
            401,
            json!({"ErrorCode": 401, "Message": "bad token"}),
            "provider_auth_failed",
        ),
        (
            403,
            json!({"ErrorCode": 403, "Message": "forbidden"}),
            "provider_auth_failed",
        ),
        (
            422,
            json!({"ErrorCode": 300, "Message": "invalid"}),
            "provider_rejected",
        ),
        (
            429,
            json!({"ErrorCode": 429, "Message": "slow"}),
            "provider_rate_limited",
        ),
        (
            500,
            json!({"ErrorCode": 500, "Message": "server"}),
            "provider_unavailable",
        ),
    ];
    for (status, body, expected_code) in cases {
        let server = FakeServer::start(move |_req| FakeResponse::json(status, body.clone()));
        let client = test_client();
        let (credentials, public) = postmark_config(&server);
        let context = ctx(&client, "postmark", &credentials, &public);
        let err = PostmarkAdapter
            .send(&context, &sample_message())
            .await
            .unwrap_err();
        assert_eq!(err.error_code(), expected_code, "status {status}: {err}");
    }

    let server = FakeServer::start(|_req| {
        FakeResponse::json(
            422,
            json!({"ErrorCode": 406, "Message": "inactive recipient"}),
        )
    });
    let client = test_client();
    let (credentials, public) = postmark_config(&server);
    let context = ctx(&client, "postmark", &credentials, &public);
    let err = PostmarkAdapter
        .send(&context, &sample_message())
        .await
        .unwrap_err();
    assert_eq!(err.error_code(), "recipient_suppressed");
    assert!(
        matches!(err, ProviderError::Permanent { opt_out: true, .. }),
        "{err}"
    );

    let server = FakeServer::start(|_req| {
        FakeResponse::json(
            406,
            json!({"ErrorCode": 406, "Message": "inactive recipient"}),
        )
    });
    let client = test_client();
    let (credentials, public) = postmark_config(&server);
    let context = ctx(&client, "postmark", &credentials, &public);
    let err = PostmarkAdapter
        .send(&context, &sample_message())
        .await
        .unwrap_err();
    assert_eq!(err.error_code(), "recipient_suppressed");
}

#[tokio::test]
async fn postmark_webhook_uses_basic_auth_and_never_pretends_hmac() {
    let client = test_client();
    let (credentials, public) = postmark_config(&FakeServer::start(|_| FakeResponse::empty(200)));
    let context = ctx(&client, "postmark", &credentials, &public);
    let body = r#"{"RecordType":"Delivery","MessageID":"pm-1","Recipient":"user@example.com","DeliveredAt":"2026-12-30T00:00:00Z"}"#;
    let header = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode("hook-user:hook-pass-123")
    );
    let req = callback(&[("Authorization", &header)], body);
    let auth = PostmarkAdapter
        .verify_callback(&context, &req)
        .await
        .unwrap();
    assert!(auth.verified);
    assert_eq!(auth.mechanism, "postmark_basic_auth");
    assert!(auth.detail.unwrap().contains("does not support HMAC"));

    let wrong = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode("hook-user:wrong")
    );
    let req = callback(&[("Authorization", &wrong)], body);
    assert_callback_invalid(
        PostmarkAdapter
            .verify_callback(&context, &req)
            .await
            .unwrap_err(),
    );

    let req = callback(&[], body);
    assert_callback_invalid(
        PostmarkAdapter
            .verify_callback(&context, &req)
            .await
            .unwrap_err(),
    );

    let missing = json!({"webhook_username": "hook-user"});
    let credentials = json!({"server_token": "pm-secret-token"});
    let context = ctx(&client, "postmark", &credentials, &missing);
    let req = callback(&[("Authorization", &header)], body);
    assert_callback_invalid(
        PostmarkAdapter
            .verify_callback(&context, &req)
            .await
            .unwrap_err(),
    );
}

#[test]
fn postmark_validation_rejects_half_webhook_credentials() {
    let public = json!({"from_email": "sender@example.com", "webhook_username": "hook-user"});
    let credentials = json!({"server_token": "pm-secret-token"});
    let err = PostmarkAdapter
        .validate_config(&public, &credentials)
        .unwrap_err();
    assert!(matches!(err, ProviderError::Config(_)), "{err}");

    let public = json!({"from_email": "sender@example.com", "webhook_username": "bad:user", "webhook_password": "pw"});
    let credentials = json!({"server_token": "pm-secret-token"});
    let err = PostmarkAdapter
        .validate_config(&public, &credentials)
        .unwrap_err();
    assert!(matches!(err, ProviderError::Config(_)), "{err}");
}

#[tokio::test]
async fn postmark_parses_delivery_bounce_complaint_and_subscription_events() {
    let client = test_client();
    let (credentials, public) = postmark_config(&FakeServer::start(|_| FakeResponse::empty(200)));
    let context = ctx(&client, "postmark", &credentials, &public);
    let payloads = [
        (
            "Delivery",
            json!({"RecordType": "Delivery", "MessageID": "pm-1", "Recipient": "user@example.com", "DeliveredAt": "2026-12-30T00:00:00Z"}),
            "delivered",
        ),
        (
            "Bounce",
            json!({"RecordType": "Bounce", "MessageID": "pm-2", "Email": "user@example.com", "BouncedAt": "2026-12-30T00:00:01Z", "TypeCode": 1, "Type": "HardBounce", "Name": "HardBounce", "Details": "550"}),
            "bounced",
        ),
        (
            "Bounce",
            json!({"RecordType": "Bounce", "MessageID": "pm-3", "Email": "user@example.com", "BouncedAt": "2026-12-30T00:00:02Z", "TypeCode": 2, "Type": "SoftBounce", "Name": "SoftBounce", "Details": "450"}),
            "undelivered",
        ),
        (
            "SpamComplaint",
            json!({"RecordType": "SpamComplaint", "MessageID": "pm-4", "Email": "user@example.com", "ComplainedAt": "2026-12-30T00:00:03Z"}),
            "complained",
        ),
        (
            "SubscriptionChange",
            json!({"RecordType": "SubscriptionChange", "MessageID": "pm-5", "Recipient": "user@example.com", "ChangedAt": "2026-12-30T00:00:04Z", "SuppressSending": true}),
            "opt_out",
        ),
    ];
    for (name, payload, expected) in payloads {
        let req = callback(&[], &payload.to_string());
        let events = PostmarkAdapter.parse_callback(&context, &req).unwrap();
        assert_eq!(events.len(), 1, "{name}");
        assert_eq!(events[0].event_type, expected, "{name}");
        let again = PostmarkAdapter.parse_callback(&context, &req).unwrap();
        assert_eq!(
            events[0].provider_event_id, again[0].provider_event_id,
            "{name}"
        );
    }
}

// ---------------------------------------------------------------------------
// Resend
// ---------------------------------------------------------------------------

const RESEND_WEBHOOK_SECRET_B64: &str = "cmVzZW5kLXNlY3JldA==";

fn resend_config(server: &FakeServer) -> (Value, Value) {
    (
        json!({
            "api_key": "re-secret-key-123",
            "webhook_signing_secret": format!("whsec_{RESEND_WEBHOOK_SECRET_B64}"),
        }),
        json!({
            "from_email": "sender@example.com",
            "reply_to": "reply@example.com",
            "endpoint_url": server.base_url(),
        }),
    )
}

#[tokio::test]
async fn resend_send_uses_bearer_idempotency_key_and_extracts_id() {
    let server = FakeServer::start(|_req| FakeResponse::json(200, json!({"id": "re-msg-123"})));
    let client = test_client();
    let (credentials, public) = resend_config(&server);
    let context = ctx(&client, "resend", &credentials, &public);
    let outcome = ResendAdapter
        .send(&context, &sample_message())
        .await
        .unwrap();
    assert_eq!(outcome.provider_message_id, "re-msg-123");
    assert_eq!(outcome.metadata["idempotent_replayed"], false);

    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    let req = &requests[0];
    assert_eq!(req.method, "POST");
    assert_eq!(req.path(), "/emails");
    assert_eq!(
        req.header("authorization"),
        Some("Bearer re-secret-key-123")
    );
    assert_eq!(req.header("idempotency-key"), Some("msg-1"));
    let body = req.body_json();
    assert_eq!(body["from"], "sender@example.com");
    assert_eq!(body["to"][0], "user@example.com");
    assert_eq!(body["subject"], "Hello");
    assert_eq!(body["text"], "Plain body");
    assert_eq!(body["html"], "<p>Html body</p>");
    assert_eq!(body["reply_to"], "reply@example.com");
    assert_eq!(
        body["headers"]["List-Unsubscribe"],
        "<https://app.example/unsubscribe>"
    );
    assert_eq!(body["tags"][0]["name"], "campaign");
    assert_eq!(body["tags"][0]["value"], "welcome");
}

#[tokio::test]
async fn resend_idempotent_replay_metadata_is_reported() {
    let server = FakeServer::start(|_req| {
        FakeResponse::json(200, json!({"id": "re-msg-123"}))
            .with_header("Idempotent-Replayed", "true")
    });
    let client = test_client();
    let (credentials, public) = resend_config(&server);
    let context = ctx(&client, "resend", &credentials, &public);
    let outcome = ResendAdapter
        .send(&context, &sample_message())
        .await
        .unwrap();
    assert_eq!(outcome.metadata["idempotent_replayed"], true);
}

#[tokio::test]
async fn resend_probe_uses_domains_endpoint_only() {
    let server = FakeServer::start(|req| match req.path() {
        "/domains" => FakeResponse::json(200, json!({"data": []})),
        _ => FakeResponse::json(500, json!({"message": "unexpected"})),
    });
    let client = test_client();
    let (credentials, public) = resend_config(&server);
    let context = ctx(&client, "resend", &credentials, &public);
    let outcome = ResendAdapter.test_connection(&context).await.unwrap();
    assert!(outcome.ok);
    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "GET");
    assert_eq!(requests[0].path(), "/domains");
    assert!(requests.iter().all(|req| req.path() != "/emails"));
}

#[tokio::test]
async fn resend_error_classification_and_redaction() {
    let cases: Vec<StatusHeaderCase> = vec![
        (401, None, "provider_auth_failed"),
        (403, None, "provider_auth_failed"),
        (422, None, "provider_rejected"),
        (429, Some(("Retry-After", "60")), "provider_rate_limited"),
        (500, Some(("Retry-After", "15")), "provider_unavailable"),
    ];
    for (status, header, expected_code) in cases {
        let server = FakeServer::start(move |_req| {
            let mut response =
                FakeResponse::json(status, json!({"message": "failed re-secret-key-123"}));
            if let Some((name, value)) = header {
                response = response.with_header(name, value);
            }
            response
        });
        let client = test_client();
        let (credentials, public) = resend_config(&server);
        let context = ctx(&client, "resend", &credentials, &public);
        let err = ResendAdapter
            .send(&context, &sample_message())
            .await
            .unwrap_err();
        assert_eq!(err.error_code(), expected_code, "status {status}: {err}");
        assert!(!err.to_string().contains("re-secret-key-123"), "{err}");
        if status == 429 {
            assert_eq!(err.retry_after(), Some(60));
        }
        if status == 500 {
            assert_eq!(err.retry_after(), Some(15));
        }
    }
}

#[tokio::test]
async fn resend_svix_verification_valid_invalid_stale_and_multi_signature() {
    let client = test_client();
    let (credentials, public) = resend_config(&FakeServer::start(|_| FakeResponse::empty(200)));
    let context = ctx(&client, "resend", &credentials, &public);
    let body = r#"{"type":"email.delivered","created_at":"2026-12-30T00:00:00Z","data":{"email_id":"re-1","to":["user@example.com"]}}"#;
    let timestamp = Utc::now().timestamp().to_string();
    let id = "msg_svix_1";
    let signed = format!("{id}.{timestamp}.{body}");
    let secret = base64::engine::general_purpose::STANDARD
        .decode(RESEND_WEBHOOK_SECRET_B64)
        .unwrap();
    let signature = base64::engine::general_purpose::STANDARD
        .encode(common::hmac_sha256_bytes(&secret, signed.as_bytes()).unwrap());
    let header = format!("v1,bm90LWEtc2ln v1,{signature}");

    let req = callback(
        &[
            ("svix-id", id),
            ("svix-timestamp", &timestamp),
            ("svix-signature", &header),
        ],
        body,
    );
    let auth = ResendAdapter.verify_callback(&context, &req).await.unwrap();
    assert!(auth.verified);
    assert_eq!(auth.mechanism, "resend_svix");

    let events = ResendAdapter.parse_callback(&context, &req).unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].event_type, "delivered");
    assert_eq!(events[0].provider_event_id, id);
    assert_eq!(events[0].provider_message_id.as_deref(), Some("re-1"));
    assert_eq!(events[0].recipient.as_deref(), Some("user@example.com"));
    assert_eq!(
        events[0].occurred_at.as_deref(),
        Some("2026-12-30T00:00:00Z")
    );

    let bad = callback(
        &[
            ("svix-id", id),
            ("svix-timestamp", &timestamp),
            ("svix-signature", "v1,AAAA"),
        ],
        body,
    );
    assert_callback_invalid(
        ResendAdapter
            .verify_callback(&context, &bad)
            .await
            .unwrap_err(),
    );

    let stale_ts = (Utc::now().timestamp() - 600).to_string();
    let stale_req = callback(
        &[
            ("svix-id", id),
            ("svix-timestamp", &stale_ts),
            ("svix-signature", &header),
        ],
        body,
    );
    assert_callback_invalid(
        ResendAdapter
            .verify_callback(&context, &stale_req)
            .await
            .unwrap_err(),
    );

    let missing = callback(&[("svix-id", id)], body);
    assert_callback_invalid(
        ResendAdapter
            .verify_callback(&context, &missing)
            .await
            .unwrap_err(),
    );
}

#[tokio::test]
async fn resend_parses_event_mappings() {
    let client = test_client();
    let (credentials, public) = resend_config(&FakeServer::start(|_| FakeResponse::empty(200)));
    let context = ctx(&client, "resend", &credentials, &public);
    let cases = [
        ("email.sent", "sent"),
        ("email.scheduled", "queued"),
        ("email.delivered", "delivered"),
        ("email.delivery_delayed", "undelivered"),
        ("email.bounced", "bounced"),
        ("email.complained", "complained"),
        ("email.opened", "opened"),
        ("email.clicked", "clicked"),
        ("email.failed", "failed"),
        ("email.suppressed", "failed"),
        ("email.unknown_future", "unknown"),
    ];
    for (raw_type, expected) in cases {
        let payload = json!({
            "type": raw_type,
            "created_at": "2026-12-30T00:00:00Z",
            "data": {
                "email_id": "re-1",
                "to": ["user@example.com"],
                "bounce": if raw_type == "email.bounced" {
                    json!({"type": "Permanent", "subType": "General", "message": "mailbox unavailable"})
                } else {
                    Value::Null
                }
            }
        });
        let req = callback(&[("svix-id", "evt-1")], &payload.to_string());
        let events = ResendAdapter.parse_callback(&context, &req).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event_type, expected, "{raw_type}");
        assert_eq!(events[0].raw_type.as_deref(), Some(raw_type));
        assert_eq!(events[0].provider_event_id, "evt-1");
        if raw_type == "email.bounced" {
            assert_eq!(events[0].error_code.as_deref(), Some("Permanent"));
        }
    }
}

#[test]
fn resend_validation_rejects_bad_config_and_secret() {
    let credentials = json!({"api_key": "re-key", "webhook_signing_secret": "not base64!"});
    let public = json!({"from_email": "sender@example.com"});
    let err = ResendAdapter
        .validate_config(&public, &credentials)
        .unwrap_err();
    assert!(matches!(err, ProviderError::Config(_)), "{err}");

    let credentials = json!({"api_key": "re-key"});
    let public = json!({"from_email": "sender@example.com", "reply_to": "bad"});
    let err = ResendAdapter
        .validate_config(&public, &credentials)
        .unwrap_err();
    assert!(matches!(err, ProviderError::Config(_)), "{err}");

    let public = json!({"from_email": "sender@example.com", "endpoint_url": "ftp://example.com"});
    let err = ResendAdapter
        .validate_config(&public, &credentials)
        .unwrap_err();
    assert!(matches!(err, ProviderError::Config(_)), "{err}");
}

// ---------------------------------------------------------------------------
// Cross-provider safety
// ---------------------------------------------------------------------------

#[test]
fn debug_context_and_messages_never_expose_secrets() {
    let client = test_client();
    let credentials =
        json!({"api_key": "super-secret-value", "webhook_signing_key": "hmac-secret"});
    let public = json!({"from_email": "sender@example.com", "domain": "mg.example.com"});
    let context = ctx(&client, "mailgun", &credentials, &public);
    let rendered = format!("{context:?}");
    assert!(!rendered.contains("super-secret-value"));
    assert!(!rendered.contains("hmac-secret"));
    let _ = common::config_secrets(&public, &credentials);
}

#[test]
fn message_validation_rejects_missing_subject_body_and_bad_recipient() {
    let adapter = ResendAdapter;
    let public = json!({"from_email": "sender@example.com"});
    let credentials = json!({"api_key": "re-key"});
    let mut msg = sample_message();
    msg.subject = Some("   ".into());
    assert!(matches!(
        adapter.validate_config(&public, &credentials),
        Ok(())
    ));
    let err = common::resolve_message(
        &msg,
        &common::config_mailbox("sender@example.com", None, "from").unwrap(),
    )
    .unwrap_err();
    assert!(matches!(err, ProviderError::Config(_)), "{err}");

    let mut msg = sample_message();
    msg.subject = None;
    let err = common::resolve_message(
        &msg,
        &common::config_mailbox("sender@example.com", None, "from").unwrap(),
    )
    .unwrap_err();
    assert!(matches!(err, ProviderError::Config(_)), "{err}");

    let mut msg = sample_message();
    msg.body = None;
    msg.html = None;
    let err = common::resolve_message(
        &msg,
        &common::config_mailbox("sender@example.com", None, "from").unwrap(),
    )
    .unwrap_err();
    assert!(matches!(err, ProviderError::Config(_)), "{err}");

    let mut msg = sample_message();
    msg.to = "not-an-email".into();
    let err = common::resolve_message(
        &msg,
        &common::config_mailbox("sender@example.com", None, "from").unwrap(),
    )
    .unwrap_err();
    assert!(matches!(err, ProviderError::Config(_)), "{err}");
}

#[test]
fn adapters_are_send_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<SendGridAdapter>();
    assert_send_sync::<MailgunAdapter>();
    assert_send_sync::<PostmarkAdapter>();
    assert_send_sync::<ResendAdapter>();
    let _ = ChannelMessage {
        message_id: String::new(),
        to: String::new(),
        from: None,
        subject: None,
        body: None,
        html: None,
        data: Value::Null,
        locale: None,
        unsubscribe_url: None,
        tags: Vec::new(),
        status_callback: None,
    };
    let _: Box<dyn ChannelProviderAdapter> = Box::new(SendGridAdapter);
}
