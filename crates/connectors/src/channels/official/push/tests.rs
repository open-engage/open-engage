#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use base64::Engine;
use chrono::Utc;
use open_engage_domain::ChannelKind;
use ring::rand::SystemRandom;
use ring::signature::{self, EcdsaKeyPair, KeyPair, UnparsedPublicKey};
use serde_json::{json, Value};
use uuid::Uuid;

use super::shared::{AsyncTokenCache, CachedToken, B64URL};
use super::{adapters, ApnsAdapter, ExpoAdapter, FcmAdapter, OneSignalAdapter};
use crate::channels::http::shared_client;
use crate::channels::manifest::validate_manifest;
use crate::channels::types::{
    ChannelMessage, ChannelProviderAdapter, FieldSpec, NonDestructiveTest, ProviderContext,
    ProviderError, ProviderManifest, ProviderSource, RawCallback,
};
use crate::webhooks::SsrfPolicy;

// ---------------------------------------------------------------------------
// Throwaway test-only keys (never used against a live provider)
// ---------------------------------------------------------------------------

const RSA_PRIVATE_KEY: &str = r#"-----BEGIN PRIVATE KEY-----
MIIEvAIBADANBgkqhkiG9w0BAQEFAASCBKYwggSiAgEAAoIBAQDA6a/cXXChz/G2
n3m99c6I//3XsjiIZH+19sKvpXiWKdKdjt3KJ3xr7vlNBC0bhsTbKxO3g4NBcIo0
m9M7053eH38s0BQaMIJBWyX0Fk71B5QyexRQW5pnTEoacECtPzNo2/BwsyPhjcQ2
XlzbBwQe2BI4gdsr2VzmgIFIl9j89wPlUyK/Qc5RC6WN3g9KMpRSnRfvUuTqr46C
vBepsIUIl3QjMoEOA1GudqdOnsL42WpYrgGBh7mIyjS1/EY02gDZXVXyqYNG6dsV
X2adoIynhtzJMf7qQgmXeFNh8+hMbw/oh/7jGjR5TcGibaoqXy9JEatewrrgoz/W
ohoXURuFAgMBAAECggEAWpdi9mEK23IDWHdbfFFKRBuy4O/YjHRlZNYUZteV4S6S
sVq93IjebPE0MW6coCiRmTqJb8xafwiSXlIuyBGAOSchWbH9Pq84++gJ0q4HNhnx
BiO2TmY2A/xXcEL2nGTph3yBVOtLFki0s7Nsd4676KAfLloMynKwpa4DCEwGogOs
/iVetB6U/OKzcya/cBFgecIxbdVUNN3xSUOXcJZw5nDA/OZ+XPo78KjrLtUviOZo
i9jMUi3dEwz30+wUzGeMR4LK21GWItSTiARgN1VDJkfO7R9TrfC7+VDQxOU5iemp
flJc6yNtOKu0yKdx72a7pn8IDjLAE5g7VpGguaM4oQKBgQDmV90Sn6bNCcytnLco
eTT6qkRN8cQOpXn8ypcrF0n2zNd/x9Fl6aIv5aWzDrhOpxeUYaLTfyFup9crDCWp
jAqIoa4c5qQQ2ZgVJuwPHGIiHIeXd/1uRzxlMR/DEUup3/UdSsQcV8VeCQG9CvV2
oSfAIzB0cOZj60ogaq/xgqEezwKBgQDWZoMy2QYAL0rPkRvVZC6jvxVJF4Ve3qUd
VoxUahd8wgZMN2Hxp80xqio5264JmLYtpy2VEDkMQH3T0iHeZvX+YXuQXsRJdwMy
XLeMgrqRtW2xWIozwyBxrNgdJOMVPUTh+uWHqgGFFg3ArdwyjCOUCYJVOvajsu7s
229FCPnVawKBgB9eZdfscA3KQNp/1h2n7AQa/fRTcWzBMkyv1khjAoqeuNZJAwZK
+/Bj6N3qqkTj0n09kqwUyxvDtbTCEbr2PFUBF7IN4tf8mg5/X3RrXB3jHsAM8jF7
eAkb2IR7LX+z5TCZBv4JIfK9bUQuYuFF7yDmaenhmi6PU2f4v383V/PXAoGAaj10
B89IzPCiVoamTzCMd/Go/4YbPa6ADTCk6vODXfvbGQtcil3HLTQQJol4DSNSKv8r
dDEMw8h1UXBP/h/xB7OQgjKje2/w8pTFE2h4QNmxWG7yVMH9IrcuhAqSSCULLBui
f347sJIEEJVWhumwe5vWrJtCOk3hXRdDZOcUva8CgYAuPZ2RL6nxf83orZxkaAwc
tsGM5zUe+rl7SO3AUTE0e/dSPkM0FRg48xv5SdKQubbS/JeaTsyVAsORbvoo6ddF
tYVbFQdKEA56JfPNxftIJFLmrdJn0MbxWw9QBkM61U8bjgz3c/rZ4Dm4Oc7H/uhs
PifzmKBUrzHBzlRb6IJw1A==
-----END PRIVATE KEY-----"#;

const RSA_PUBLIC_KEY_PEM: &str = r#"-----BEGIN RSA PUBLIC KEY-----
MIIBCgKCAQEAwOmv3F1woc/xtp95vfXOiP/917I4iGR/tfbCr6V4linSnY7dyid8
a+75TQQtG4bE2ysTt4ODQXCKNJvTO9Od3h9/LNAUGjCCQVsl9BZO9QeUMnsUUFua
Z0xKGnBArT8zaNvwcLMj4Y3ENl5c2wcEHtgSOIHbK9lc5oCBSJfY/PcD5VMiv0HO
UQuljd4PSjKUUp0X71Lk6q+OgrwXqbCFCJd0IzKBDgNRrnanTp7C+NlqWK4BgYe5
iMo0tfxGNNoA2V1V8qmDRunbFV9mnaCMp4bcyTH+6kIJl3hTYfPoTG8P6If+4xo0
eU3Bom2qKl8vSRGrXsK64KM/1qIaF1EbhQIDAQAB
-----END RSA PUBLIC KEY-----"#;

const EC_PRIVATE_KEY: &str = r#"-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQganRiCTZHEi3nDChj
l6aAlEVIxpUetsPrO88yAA172QahRANCAARP2YPw5gKfmXJUVX5zfp1hxMoPFpJu
fsxpg9H85PBN+yk9+Sd3y1YU1v4tRzyg8B9zCVkqRs2ubgfYw51K5zw0
-----END PRIVATE KEY-----"#;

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
        202 => "Accepted",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        410 => "Gone",
        413 => "Payload Too Large",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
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

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn test_client() -> reqwest::Client {
    shared_client().unwrap()
}

fn loopback_policy() -> SsrfPolicy {
    SsrfPolicy {
        allow_insecure_loopback: true,
        deny_cidrs: Vec::new(),
        allowlist: Vec::new(),
    }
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
        ChannelKind::Push,
        provider_key,
        credentials,
        public,
        "https://app.example",
    )
}

fn push_msg(to: &str) -> ChannelMessage {
    ChannelMessage {
        message_id: "msg-push-1".into(),
        to: to.into(),
        from: None,
        subject: Some("Hello".into()),
        body: Some("World".into()),
        html: None,
        data: json!({"order_id": "o-1", "count": 3, "flag": true}),
        locale: Some("en".into()),
        unsubscribe_url: None,
        tags: Vec::new(),
        status_callback: None,
    }
}

fn pem_der(pem: &str, label: &str) -> Vec<u8> {
    let begin = format!("-----BEGIN {label}-----");
    let end = format!("-----END {label}-----");
    let start = pem.find(&begin).unwrap() + begin.len();
    let rest = &pem[start..];
    let finish = rest.find(&end).unwrap();
    let body: String = rest[..finish]
        .chars()
        .filter(|c| !c.is_whitespace())
        .collect();
    base64::engine::general_purpose::STANDARD
        .decode(body.as_bytes())
        .unwrap()
}

fn decode_jwt(token: &str) -> (Value, Value, Vec<u8>) {
    let parts: Vec<&str> = token.split('.').collect();
    assert_eq!(parts.len(), 3, "JWT must have 3 segments");
    let header = serde_json::from_slice(&B64URL.decode(parts[0]).unwrap()).unwrap();
    let claims = serde_json::from_slice(&B64URL.decode(parts[1]).unwrap()).unwrap();
    let signature = B64URL.decode(parts[2]).unwrap();
    (header, claims, signature)
}

fn verify_rs256(token: &str) {
    let (input, sig_b64) = token.rsplit_once('.').unwrap();
    let signature = B64URL.decode(sig_b64).unwrap();
    let public_key = pem_der(RSA_PUBLIC_KEY_PEM, "RSA PUBLIC KEY");
    UnparsedPublicKey::new(&signature::RSA_PKCS1_2048_8192_SHA256, public_key)
        .verify(input.as_bytes(), &signature)
        .unwrap();
}

fn ec_public_key() -> Vec<u8> {
    let der = pem_der(EC_PRIVATE_KEY, "PRIVATE KEY");
    let rng = SystemRandom::new();
    let pair =
        EcdsaKeyPair::from_pkcs8(&signature::ECDSA_P256_SHA256_FIXED_SIGNING, &der, &rng).unwrap();
    pair.public_key().as_ref().to_vec()
}

fn verify_es256(token: &str) {
    let (input, sig_b64) = token.rsplit_once('.').unwrap();
    let signature = B64URL.decode(sig_b64).unwrap();
    UnparsedPublicKey::new(&signature::ECDSA_P256_SHA256_FIXED, ec_public_key())
        .verify(input.as_bytes(), &signature)
        .unwrap();
}

fn assert_config_error(err: ProviderError) {
    match err {
        ProviderError::Config(_) => {}
        other => panic!("expected Config error, got {other:?}"),
    }
}

fn assert_permanent_reason(err: ProviderError, expected: &str) {
    match err {
        ProviderError::Permanent {
            reason, opt_out, ..
        } => {
            assert_eq!(reason, expected);
            assert!(!opt_out);
        }
        other => panic!("expected Permanent({expected}), got {other:?}"),
    }
}

fn assert_invalid_token(err: ProviderError) {
    assert_permanent_reason(err, "invalid_device_token");
}

fn assert_rate_limited(err: ProviderError, expected_retry: Option<u64>) {
    match err {
        ProviderError::RateLimited { retry_after, .. } => {
            assert_eq!(retry_after, expected_retry);
        }
        other => panic!("expected RateLimited, got {other:?}"),
    }
}

fn assert_retryable(err: ProviderError, expected_retry: Option<u64>) {
    match err {
        ProviderError::Retryable { retry_after, .. } => {
            assert_eq!(retry_after, expected_retry);
        }
        other => panic!("expected Retryable, got {other:?}"),
    }
}

fn assert_invalid_endpoint(err: ProviderError) {
    assert_permanent_reason(err, "invalid_endpoint_url");
}

// ---------------------------------------------------------------------------
// Manifests
// ---------------------------------------------------------------------------

#[test]
fn manifests_match_push_contracts_and_validate() {
    let adapters = adapters();
    let keys: Vec<String> = adapters
        .iter()
        .map(|adapter| adapter.manifest().provider_key)
        .collect();
    assert_eq!(keys, vec!["fcm", "apns", "onesignal", "expo"]);

    for adapter in &adapters {
        let manifest = adapter.manifest();
        validate_manifest(&manifest).unwrap();
        assert_eq!(manifest.channel, ChannelKind::Push);
        assert_eq!(manifest.source, ProviderSource::Builtin);
        assert!(!manifest.legacy);
        assert!(!manifest.deprecated);
        assert_eq!(manifest.logo.key, manifest.provider_key);
        assert_eq!(
            manifest.logo.src,
            format!("/provider-logos/{}.svg", manifest.provider_key)
        );
        assert_eq!(manifest.setup_fields, manifest.config_schema);
        assert!(manifest.capabilities.direct_send);
        assert!(!manifest.capabilities.test_send);
    }

    let manifest_for = |key: &str| -> ProviderManifest {
        adapters
            .iter()
            .find(|adapter| adapter.manifest().provider_key == key)
            .unwrap()
            .manifest()
    };
    let field = |manifest: &ProviderManifest, key: &str| -> FieldSpec {
        manifest
            .setup_fields
            .iter()
            .find(|field| field.key == key)
            .unwrap()
            .clone()
    };

    let fcm = manifest_for("fcm");
    assert_eq!(
        fcm.setup_fields
            .iter()
            .map(|field| field.key.as_str())
            .collect::<Vec<_>>(),
        vec![
            "project_id",
            "client_email",
            "private_key",
            "private_key_id",
            "token_uri",
            "validate_only_default",
            "endpoint_url"
        ]
    );
    assert!(field(&fcm, "private_key").secret);
    assert_eq!(fcm.auth_types, vec!["service_account"]);
    assert_eq!(fcm.capabilities.device_providers, vec!["fcm"]);
    assert!(fcm.capabilities.token_refresh);
    assert_eq!(
        fcm.capabilities.non_destructive_test,
        NonDestructiveTest::ApiProbe
    );
    assert_eq!(fcm.capabilities.max_body_bytes, Some(4096));

    let apns = manifest_for("apns");
    assert_eq!(
        apns.setup_fields
            .iter()
            .map(|field| field.key.as_str())
            .collect::<Vec<_>>(),
        vec![
            "team_id",
            "key_id",
            "private_key",
            "bundle_id",
            "environment",
            "default_push_type",
            "default_priority",
            "endpoint_url"
        ]
    );
    assert!(field(&apns, "private_key").secret);
    assert_eq!(apns.auth_types, vec!["token"]);
    assert_eq!(apns.capabilities.device_providers, vec!["apns"]);
    assert!(apns.capabilities.token_refresh);
    assert_eq!(
        apns.capabilities.non_destructive_test,
        NonDestructiveTest::ConfigOnly
    );
    assert_eq!(apns.capabilities.max_body_bytes, Some(4096));

    let onesignal = manifest_for("onesignal");
    assert_eq!(
        onesignal
            .setup_fields
            .iter()
            .map(|field| field.key.as_str())
            .collect::<Vec<_>>(),
        vec![
            "app_id",
            "api_key",
            "base_url",
            "event_stream_secret",
            "event_stream_header"
        ]
    );
    assert!(field(&onesignal, "api_key").secret);
    assert!(field(&onesignal, "event_stream_secret").secret);
    assert_eq!(onesignal.auth_types, vec!["api_key"]);
    assert_eq!(onesignal.capabilities.device_providers, vec!["onesignal"]);
    assert!(onesignal.capabilities.event_webhook);
    assert!(onesignal.capabilities.inbound_callbacks);
    assert!(onesignal.capabilities.delivery_receipts);
    assert!(!onesignal.capabilities.token_refresh);
    assert!(!onesignal.capabilities.batch);
    assert_eq!(
        onesignal.capabilities.non_destructive_test,
        NonDestructiveTest::ApiProbe
    );
    assert_eq!(onesignal.capabilities.max_body_bytes, None);

    let expo = manifest_for("expo");
    assert_eq!(
        expo.setup_fields
            .iter()
            .map(|field| field.key.as_str())
            .collect::<Vec<_>>(),
        vec!["access_token", "project_id", "project_ids", "base_url"]
    );
    assert!(field(&expo, "access_token").secret);
    assert_eq!(expo.auth_types, vec!["token"]);
    assert_eq!(expo.capabilities.device_providers, vec!["expo"]);
    assert!(!expo.capabilities.delivery_receipts);
    assert_eq!(
        expo.capabilities.non_destructive_test,
        NonDestructiveTest::ConfigOnly
    );
    assert_eq!(expo.capabilities.max_body_bytes, Some(4096));
}

// ---------------------------------------------------------------------------
// FCM
// ---------------------------------------------------------------------------

fn fcm_public(server: &FakeServer) -> Value {
    json!({
        "project_id": "proj-123",
        "client_email": "service@proj.iam.gserviceaccount.com",
        "private_key_id": "kid-123",
        "token_uri": server.url("/token"),
        "endpoint_url": server.base_url()
    })
}

fn fcm_credentials() -> Value {
    json!({"private_key": RSA_PRIVATE_KEY})
}

#[tokio::test]
async fn fcm_probe_exchanges_rs256_assertion_without_sending() {
    let server = FakeServer::start(|req| match req.path() {
        "/token" => FakeResponse::json(
            200,
            json!({"access_token": "fcm-access-token", "expires_in": 3600}),
        ),
        _ => FakeResponse::json(404, json!({"error": "unexpected"})),
    });
    let client = test_client();
    let public = fcm_public(&server);
    let credentials = fcm_credentials();
    let adapter = FcmAdapter::with_policy(loopback_policy());
    let context = ctx(&client, "fcm", &credentials, &public);

    adapter.validate_config(&public, &credentials).unwrap();
    let outcome = adapter.test_connection(&context).await.unwrap();
    assert!(outcome.ok);
    assert_eq!(outcome.capability, NonDestructiveTest::ApiProbe);

    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    let request = &requests[0];
    assert_eq!(request.method, "POST");
    assert_eq!(request.path(), "/token");
    assert_eq!(
        request.header("content-type"),
        Some("application/x-www-form-urlencoded")
    );
    let body = request.body_text();
    let assertion = body
        .strip_prefix("grant_type=urn:ietf:params:oauth:grant-type:jwt-bearer&assertion=")
        .unwrap();
    let (header, claims, _) = decode_jwt(assertion);
    assert_eq!(header["alg"], "RS256");
    assert_eq!(header["typ"], "JWT");
    assert_eq!(header["kid"], "kid-123");
    assert_eq!(claims["iss"], "service@proj.iam.gserviceaccount.com");
    assert_eq!(
        claims["scope"],
        "https://www.googleapis.com/auth/firebase.messaging"
    );
    assert_eq!(claims["aud"], server.url("/token"));
    let now = Utc::now().timestamp();
    let iat = claims["iat"].as_i64().unwrap();
    let exp = claims["exp"].as_i64().unwrap();
    assert!(iat <= now + 1);
    assert_eq!(exp - iat, 3600);
    verify_rs256(assertion);

    assert_config_error(
        adapter
            .validate_config(&json!([]), &credentials)
            .unwrap_err(),
    );
    let mut bad_public = fcm_public(&server);
    bad_public["project_id"] = json!("bad/project");
    assert_config_error(
        adapter
            .validate_config(&bad_public, &credentials)
            .unwrap_err(),
    );
    assert_config_error(
        adapter
            .validate_config(&public, &json!({"private_key": "not-a-key"}))
            .unwrap_err(),
    );
}

#[tokio::test]
async fn fcm_send_maps_http_v1_payload_and_response() {
    let server = FakeServer::start(|req| match req.path() {
        "/token" => FakeResponse::json(
            200,
            json!({"access_token": "fcm-access-token", "expires_in": 3600}),
        ),
        "/v1/projects/proj-123/messages:send" => {
            FakeResponse::json(200, json!({"name": "projects/proj-123/messages/msg-1"}))
        }
        _ => FakeResponse::json(404, json!({"error": "unexpected"})),
    });
    let client = test_client();
    let mut public = fcm_public(&server);
    public["validate_only_default"] = json!(true);
    let credentials = fcm_credentials();
    let adapter = FcmAdapter::with_policy(loopback_policy());
    let context = ctx(&client, "fcm", &credentials, &public);
    let mut message = push_msg("device-token-abc");
    message.data = json!({
        "order_id": "o-1",
        "count": 3,
        "flag": true,
        "nested": {"x": 1},
        "sound": "custom.aiff",
        "badge": 7,
        "content_available": true
    });

    let outcome = adapter.send(&context, &message).await.unwrap();
    assert_eq!(
        outcome.provider_message_id,
        "projects/proj-123/messages/msg-1"
    );
    assert_eq!(outcome.status_code, Some(200));
    assert_eq!(outcome.metadata["validate_only"], json!(true));
    assert!(outcome
        .response
        .as_ref()
        .unwrap()
        .body
        .contains("messages/msg-1"));

    let requests = server.requests();
    let request = requests
        .iter()
        .find(|request| request.path() == "/v1/projects/proj-123/messages:send")
        .unwrap();
    assert_eq!(request.method, "POST");
    assert_eq!(
        request.header("authorization"),
        Some("Bearer fcm-access-token")
    );
    let sent = request.body_json();
    assert_eq!(sent["validate_only"], json!(true));
    let message_json = &sent["message"];
    assert_eq!(message_json["token"], "device-token-abc");
    assert_eq!(message_json["notification"]["title"], "Hello");
    assert_eq!(message_json["notification"]["body"], "World");
    assert_eq!(message_json["data"]["order_id"], "o-1");
    assert_eq!(message_json["data"]["count"], "3");
    assert_eq!(message_json["data"]["flag"], "true");
    assert_eq!(message_json["data"]["nested"], "{\"x\":1}");
    assert_eq!(message_json["android"]["priority"], "high");
    assert_eq!(
        message_json["apns"]["payload"]["aps"]["alert"]["title"],
        "Hello"
    );
    assert_eq!(
        message_json["apns"]["payload"]["aps"]["alert"]["body"],
        "World"
    );
    assert_eq!(
        message_json["apns"]["payload"]["aps"]["sound"],
        "custom.aiff"
    );
    assert_eq!(message_json["apns"]["payload"]["aps"]["badge"], 7);
    assert_eq!(
        message_json["apns"]["payload"]["aps"]["content-available"],
        1
    );
    assert_eq!(message_json["webpush"]["notification"]["title"], "Hello");
    assert_eq!(message_json["webpush"]["notification"]["body"], "World");
}

#[tokio::test]
async fn fcm_cache_reuses_tokens_and_refresh_credentials_forces_exchange() {
    let token_calls = Arc::new(AtomicUsize::new(0));
    let counter = token_calls.clone();
    let server = FakeServer::start(move |req| match req.path() {
        "/token" => {
            let n = counter.fetch_add(1, Ordering::SeqCst) + 1;
            FakeResponse::json(
                200,
                json!({"access_token": format!("token-{n}"), "expires_in": 3600}),
            )
        }
        "/v1/projects/proj-123/messages:send" => {
            FakeResponse::json(200, json!({"name": "projects/proj-123/messages/ok"}))
        }
        _ => FakeResponse::json(404, json!({"error": "unexpected"})),
    });
    let client = test_client();
    let public = fcm_public(&server);
    let credentials = fcm_credentials();
    let adapter = FcmAdapter::with_policy(loopback_policy());
    let context = ctx(&client, "fcm", &credentials, &public);
    let message = push_msg("device-token-abc");

    adapter.send(&context, &message).await.unwrap();
    adapter.send(&context, &message).await.unwrap();
    assert_eq!(token_calls.load(Ordering::SeqCst), 1);

    let mut refresh_context = ctx(&client, "fcm", &credentials, &public);
    let rotated = adapter
        .refresh_credentials(&mut refresh_context)
        .await
        .unwrap();
    assert!(rotated.is_none());
    assert_eq!(token_calls.load(Ordering::SeqCst), 2);

    adapter.send(&context, &message).await.unwrap();
    let authorizations: Vec<String> = server
        .requests()
        .into_iter()
        .filter(|request| request.path() == "/v1/projects/proj-123/messages:send")
        .map(|request| request.header("authorization").unwrap().to_string())
        .collect();
    assert_eq!(
        authorizations,
        vec![
            "Bearer token-1".to_string(),
            "Bearer token-1".to_string(),
            "Bearer token-2".to_string()
        ]
    );
}

#[tokio::test]
async fn fcm_short_lived_token_is_not_reused() {
    let token_calls = Arc::new(AtomicUsize::new(0));
    let counter = token_calls.clone();
    let server = FakeServer::start(move |req| match req.path() {
        "/token" => {
            let n = counter.fetch_add(1, Ordering::SeqCst) + 1;
            FakeResponse::json(
                200,
                json!({"access_token": format!("short-{n}"), "expires_in": 30}),
            )
        }
        "/v1/projects/proj-123/messages:send" => FakeResponse::json(200, json!({})),
        _ => FakeResponse::json(404, json!({"error": "unexpected"})),
    });
    let client = test_client();
    let public = fcm_public(&server);
    let credentials = fcm_credentials();
    let adapter = FcmAdapter::with_policy(loopback_policy());
    let context = ctx(&client, "fcm", &credentials, &public);
    let message = push_msg("device-token-abc");

    adapter.send(&context, &message).await.unwrap();
    adapter.send(&context, &message).await.unwrap();
    assert_eq!(token_calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn fcm_401_refreshes_token_and_retries_once() {
    let token_calls = Arc::new(AtomicUsize::new(0));
    let send_calls = Arc::new(AtomicUsize::new(0));
    let token_counter = token_calls.clone();
    let send_counter = send_calls.clone();
    let server = FakeServer::start(move |req| match req.path() {
        "/token" => {
            let n = token_counter.fetch_add(1, Ordering::SeqCst) + 1;
            FakeResponse::json(
                200,
                json!({"access_token": format!("retry-token-{n}"), "expires_in": 3600}),
            )
        }
        "/v1/projects/proj-123/messages:send" => {
            let n = send_counter.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                FakeResponse::json(
                    401,
                    json!({"error": {"message": "expired", "status": "UNAUTHENTICATED"}}),
                )
            } else {
                FakeResponse::json(
                    200,
                    json!({"name": "projects/proj-123/messages/after-retry"}),
                )
            }
        }
        _ => FakeResponse::json(404, json!({"error": "unexpected"})),
    });
    let client = test_client();
    let public = fcm_public(&server);
    let credentials = fcm_credentials();
    let adapter = FcmAdapter::with_policy(loopback_policy());
    let context = ctx(&client, "fcm", &credentials, &public);
    let message = push_msg("device-token-abc");

    let outcome = adapter.send(&context, &message).await.unwrap();
    assert_eq!(
        outcome.provider_message_id,
        "projects/proj-123/messages/after-retry"
    );
    assert_eq!(token_calls.load(Ordering::SeqCst), 2);
    assert_eq!(send_calls.load(Ordering::SeqCst), 2);
    let auths: Vec<String> = server
        .requests()
        .into_iter()
        .filter(|request| request.path() == "/v1/projects/proj-123/messages:send")
        .map(|request| request.header("authorization").unwrap().to_string())
        .collect();
    assert_eq!(
        auths,
        vec![
            "Bearer retry-token-1".to_string(),
            "Bearer retry-token-2".to_string()
        ]
    );
}

#[tokio::test]
async fn fcm_payload_limit_and_empty_token_make_no_requests() {
    let server = FakeServer::start(|_| FakeResponse::json(500, json!({"error": "unexpected"})));
    let client = test_client();
    let public = fcm_public(&server);
    let credentials = fcm_credentials();
    let adapter = FcmAdapter::with_policy(loopback_policy());
    let context = ctx(&client, "fcm", &credentials, &public);

    let mut oversized = push_msg("device-token-abc");
    oversized.body = Some("x".repeat(5000));
    let err = adapter.send(&context, &oversized).await.unwrap_err();
    assert_permanent_reason(err, "payload_too_large");

    let err = adapter.send(&context, &push_msg("   ")).await.unwrap_err();
    assert_config_error(err);
    assert!(server.requests().is_empty());
}

async fn fcm_send_error(status: u16, body: Value, retry_after: Option<&str>) -> ProviderError {
    let retry = retry_after.map(str::to_string);
    let server = FakeServer::start(move |req| match req.path() {
        "/token" => FakeResponse::json(
            200,
            json!({"access_token": "fcm-access-token", "expires_in": 3600}),
        ),
        "/v1/projects/proj-123/messages:send" => {
            let mut response = FakeResponse::json(status, body.clone());
            if let Some(value) = &retry {
                response = response.with_header("retry-after", value);
            }
            response
        }
        _ => FakeResponse::json(404, json!({"error": "unexpected"})),
    });
    let client = test_client();
    let public = fcm_public(&server);
    let credentials = fcm_credentials();
    let adapter = FcmAdapter::with_policy(loopback_policy());
    let context = ctx(&client, "fcm", &credentials, &public);
    adapter
        .send(&context, &push_msg("device-token-abc"))
        .await
        .unwrap_err()
}

#[tokio::test]
async fn fcm_error_mapping_and_redaction() {
    assert_invalid_token(
        fcm_send_error(
            404,
            json!({"error": {"message": "Requested entity was not found.", "status": "NOT_FOUND"}}),
            None,
        )
        .await,
    );
    assert_invalid_token(
        fcm_send_error(
            400,
            json!({"error": {"message": "The registration token is not a valid FCM registration token", "status": "INVALID_ARGUMENT"}}),
            None,
        )
        .await,
    );
    assert_permanent_reason(
        fcm_send_error(
            400,
            json!({"error": {"message": "Payload too large for FCM", "status": "INVALID_ARGUMENT"}}),
            None,
        )
        .await,
        "payload_too_large",
    );
    assert_permanent_reason(
        fcm_send_error(
            400,
            json!({"error": {"message": "bad request", "status": "INVALID_ARGUMENT"}}),
            None,
        )
        .await,
        "provider_rejected",
    );
    assert_config_error(
        fcm_send_error(
            401,
            json!({"error": {"message": "unauthorized", "status": "UNAUTHENTICATED"}}),
            None,
        )
        .await,
    );
    assert_config_error(
        fcm_send_error(
            403,
            json!({"error": {"message": "SenderId mismatch", "status": "PERMISSION_DENIED", "details": [{"errorCode": "SENDER_ID_MISMATCH"}]}}),
            None,
        )
        .await,
    );
    assert_rate_limited(
        fcm_send_error(
            429,
            json!({"error": {"message": "quota exhausted", "status": "RESOURCE_EXHAUSTED"}}),
            Some("7"),
        )
        .await,
        Some(7),
    );
    assert_retryable(
        fcm_send_error(
            503,
            json!({"error": {"message": "unavailable", "status": "UNAVAILABLE"}}),
            Some("3"),
        )
        .await,
        Some(3),
    );
    let err = fcm_send_error(
        400,
        json!({"error": {"message": "leaked token fcm-access-token", "status": "INVALID_ARGUMENT"}}),
        None,
    )
    .await;
    let text = err.to_string();
    assert!(!text.contains("fcm-access-token"), "{text}");
    assert!(text.contains("[REDACTED]"), "{text}");
}

// ---------------------------------------------------------------------------
// APNs
// ---------------------------------------------------------------------------

fn apns_public(server: &FakeServer) -> Value {
    json!({
        "team_id": "TEAM123456",
        "key_id": "KEY1234567",
        "bundle_id": "com.example.app",
        "environment": "sandbox",
        "endpoint_url": server.base_url()
    })
}

fn apns_credentials() -> Value {
    json!({"private_key": EC_PRIVATE_KEY})
}

#[tokio::test]
async fn apns_config_validation_and_config_only_probe() {
    let server = FakeServer::start(|_| FakeResponse::json(500, json!({"reason": "Unexpected"})));
    let client = test_client();
    let public = apns_public(&server);
    let credentials = apns_credentials();
    let adapter = ApnsAdapter::with_policy(loopback_policy());
    let context = ctx(&client, "apns", &credentials, &public);

    adapter.validate_config(&public, &credentials).unwrap();
    let outcome = adapter.test_connection(&context).await.unwrap();
    assert!(outcome.ok);
    assert_eq!(outcome.capability, NonDestructiveTest::ConfigOnly);
    assert!(server.requests().is_empty());

    let mut bad = apns_public(&server);
    bad["environment"] = json!("staging");
    assert_config_error(adapter.validate_config(&bad, &credentials).unwrap_err());
    let mut bad = apns_public(&server);
    bad["team_id"] = json!("bad/team");
    assert_config_error(adapter.validate_config(&bad, &credentials).unwrap_err());
    let mut bad = apns_public(&server);
    bad["default_priority"] = json!("9");
    assert_config_error(adapter.validate_config(&bad, &credentials).unwrap_err());
    assert_config_error(
        adapter
            .validate_config(&public, &json!({"private_key": RSA_PRIVATE_KEY}))
            .unwrap_err(),
    );
}

#[tokio::test]
async fn apns_send_maps_payload_headers_and_es256_token() {
    let server = FakeServer::start(|req| match req.path() {
        "/3/device/device-token-abc" => FakeResponse::empty(200),
        _ => FakeResponse::json(404, json!({"reason": "NotFound"})),
    });
    let client = test_client();
    let public = apns_public(&server);
    let credentials = apns_credentials();
    let adapter = ApnsAdapter::with_policy(loopback_policy());
    let context = ctx(&client, "apns", &credentials, &public);
    let mut message = push_msg("device-token-abc");
    message.data = json!({
        "order_id": "o-1",
        "sound": "ping.aiff",
        "badge": 7,
        "content_available": true
    });

    let outcome = adapter.send(&context, &message).await.unwrap();
    assert_eq!(outcome.status_code, Some(200));
    assert_eq!(outcome.metadata["apns_topic"], "com.example.app");
    assert_eq!(outcome.metadata["push_type"], "alert");
    assert_eq!(outcome.metadata["priority"], "10");

    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    let request = &requests[0];
    assert_eq!(request.method, "POST");
    assert_eq!(request.path(), "/3/device/device-token-abc");
    let authorization = request.header("authorization").unwrap();
    let provider_token = authorization.strip_prefix("bearer ").unwrap();
    let (header, claims, _) = decode_jwt(provider_token);
    assert_eq!(header["alg"], "ES256");
    assert_eq!(header["kid"], "KEY1234567");
    assert_eq!(claims["iss"], "TEAM123456");
    let now = Utc::now().timestamp();
    let iat = claims["iat"].as_i64().unwrap();
    assert!(iat <= now + 1);
    assert!(claims.get("exp").is_none());
    verify_es256(provider_token);
    assert_eq!(request.header("apns-topic"), Some("com.example.app"));
    assert_eq!(request.header("apns-push-type"), Some("alert"));
    assert_eq!(request.header("apns-priority"), Some("10"));
    let apns_id = request.header("apns-id").unwrap();
    assert_eq!(outcome.provider_message_id, apns_id);
    assert_eq!(outcome.metadata["apns_id"], apns_id);
    Uuid::parse_str(apns_id).unwrap();

    let payload = request.body_json();
    assert_eq!(payload["aps"]["alert"]["title"], "Hello");
    assert_eq!(payload["aps"]["alert"]["body"], "World");
    assert_eq!(payload["aps"]["sound"], "ping.aiff");
    assert_eq!(payload["aps"]["badge"], 7);
    assert_eq!(payload["aps"]["content-available"], 1);
    assert_eq!(payload["order_id"], "o-1");
}

#[tokio::test]
async fn apns_background_payload_uses_content_available_and_priority_five() {
    let server = FakeServer::start(|_| FakeResponse::empty(200));
    let client = test_client();
    let public = apns_public(&server);
    let credentials = apns_credentials();
    let adapter = ApnsAdapter::with_policy(loopback_policy());
    let context = ctx(&client, "apns", &credentials, &public);
    let mut message = push_msg("device-token-bg");
    message.subject = None;
    message.body = None;
    message.data = json!({"push_type": "background", "job": "sync"});

    let outcome = adapter.send(&context, &message).await.unwrap();
    assert_eq!(outcome.metadata["push_type"], "background");
    assert_eq!(outcome.metadata["priority"], "5");
    let requests = server.requests();
    let request = &requests[0];
    assert_eq!(request.header("apns-push-type"), Some("background"));
    assert_eq!(request.header("apns-priority"), Some("5"));
    let payload = request.body_json();
    assert_eq!(payload["aps"], json!({"content-available": 1}));
    assert_eq!(payload["job"], "sync");
}

#[tokio::test]
async fn apns_403_expired_token_refreshes_and_retries_once() {
    let send_calls = Arc::new(AtomicUsize::new(0));
    let counter = send_calls.clone();
    let server = FakeServer::start(move |req| {
        if req.path().starts_with("/3/device/") {
            let n = counter.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                FakeResponse::json(403, json!({"reason": "ExpiredProviderToken"}))
            } else {
                FakeResponse::empty(200)
            }
        } else {
            FakeResponse::json(404, json!({"reason": "NotFound"}))
        }
    });
    let client = test_client();
    let public = apns_public(&server);
    let credentials = apns_credentials();
    let adapter = ApnsAdapter::with_policy(loopback_policy());
    let context = ctx(&client, "apns", &credentials, &public);

    let outcome = adapter
        .send(&context, &push_msg("device-token-abc"))
        .await
        .unwrap();
    assert_eq!(outcome.status_code, Some(200));
    assert_eq!(send_calls.load(Ordering::SeqCst), 2);
    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    let first = requests[0].header("authorization").unwrap().to_string();
    let second = requests[1].header("authorization").unwrap().to_string();
    assert!(first.starts_with("bearer "));
    assert!(second.starts_with("bearer "));
    assert_ne!(first, second);
}

#[tokio::test]
async fn apns_token_cache_reuses_and_refreshes_provider_token() {
    let server = FakeServer::start(|_| FakeResponse::empty(200));
    let client = test_client();
    let public = apns_public(&server);
    let credentials = apns_credentials();
    let adapter = ApnsAdapter::with_policy(loopback_policy());
    let context = ctx(&client, "apns", &credentials, &public);
    let message = push_msg("device-token-abc");

    adapter.send(&context, &message).await.unwrap();
    adapter.send(&context, &message).await.unwrap();
    let mut refresh_context = ctx(&client, "apns", &credentials, &public);
    let rotated = adapter
        .refresh_credentials(&mut refresh_context)
        .await
        .unwrap();
    assert!(rotated.is_none());
    adapter.send(&context, &message).await.unwrap();

    let authorizations: Vec<String> = server
        .requests()
        .into_iter()
        .map(|request| request.header("authorization").unwrap().to_string())
        .collect();
    assert_eq!(authorizations.len(), 3);
    assert_eq!(authorizations[0], authorizations[1]);
    assert_ne!(authorizations[0], authorizations[2]);
}

async fn apns_send_error(status: u16, body: Value, retry_after: Option<&str>) -> ProviderError {
    let retry = retry_after.map(str::to_string);
    let server = FakeServer::start(move |req| {
        if req.path().starts_with("/3/device/") {
            let mut response = FakeResponse::json(status, body.clone());
            if let Some(value) = &retry {
                response = response.with_header("retry-after", value);
            }
            response
        } else {
            FakeResponse::json(404, json!({"reason": "NotFound"}))
        }
    });
    let client = test_client();
    let public = apns_public(&server);
    let credentials = apns_credentials();
    let adapter = ApnsAdapter::with_policy(loopback_policy());
    let context = ctx(&client, "apns", &credentials, &public);
    adapter
        .send(&context, &push_msg("device-token-abc"))
        .await
        .unwrap_err()
}

#[tokio::test]
async fn apns_error_mapping_and_redaction() {
    for reason in [
        "BadDeviceToken",
        "DeviceTokenNotForTopic",
        "MissingDeviceToken",
    ] {
        assert_invalid_token(apns_send_error(400, json!({"reason": reason}), None).await);
    }
    assert_permanent_reason(
        apns_send_error(400, json!({"reason": "PayloadTooLarge"}), None).await,
        "payload_too_large",
    );
    assert_permanent_reason(
        apns_send_error(400, json!({"reason": "BadTopic"}), None).await,
        "provider_rejected",
    );
    assert_config_error(
        apns_send_error(403, json!({"reason": "InvalidProviderToken"}), None).await,
    );
    assert_config_error(
        apns_send_error(403, json!({"reason": "MissingProviderToken"}), None).await,
    );
    assert_invalid_token(apns_send_error(410, json!({"reason": "Unregistered"}), None).await);
    assert_permanent_reason(
        apns_send_error(413, json!({"reason": "PayloadTooLarge"}), None).await,
        "payload_too_large",
    );
    assert_rate_limited(
        apns_send_error(429, json!({"reason": "TooManyRequests"}), Some("7")).await,
        Some(7),
    );
    assert_retryable(
        apns_send_error(503, json!({"reason": "ServiceUnavailable"}), Some("3")).await,
        Some(3),
    );
    assert_permanent_reason(
        apns_send_error(404, json!({"reason": "NotFound"}), None).await,
        "provider_rejected",
    );

    let server = FakeServer::start(|req| {
        if req.path().starts_with("/3/device/") {
            let authorization = req.header("authorization").unwrap_or("").to_string();
            FakeResponse::json(
                400,
                json!({"reason": "BadDeviceToken", "detail": authorization}),
            )
        } else {
            FakeResponse::json(404, json!({"reason": "NotFound"}))
        }
    });
    let client = test_client();
    let public = apns_public(&server);
    let credentials = apns_credentials();
    let adapter = ApnsAdapter::with_policy(loopback_policy());
    let context = ctx(&client, "apns", &credentials, &public);
    let err = adapter
        .send(&context, &push_msg("device-token-abc"))
        .await
        .unwrap_err();
    let jwt = server.requests()[0]
        .header("authorization")
        .unwrap()
        .strip_prefix("bearer ")
        .unwrap()
        .to_string();
    let text = err.to_string();
    assert!(!text.contains(&jwt), "{text}");
    assert!(text.contains("[REDACTED]"), "{text}");
}

#[tokio::test]
async fn apns_preflight_rejects_bad_token_and_oversized_payload_without_network() {
    let server = FakeServer::start(|_| FakeResponse::json(500, json!({"reason": "Unexpected"})));
    let client = test_client();
    let public = apns_public(&server);
    let credentials = apns_credentials();
    let adapter = ApnsAdapter::with_policy(loopback_policy());
    let context = ctx(&client, "apns", &credentials, &public);

    assert_invalid_token(
        adapter
            .send(&context, &push_msg("bad token"))
            .await
            .unwrap_err(),
    );
    let mut oversized = push_msg("device-token-abc");
    oversized.body = Some("x".repeat(5000));
    assert_permanent_reason(
        adapter.send(&context, &oversized).await.unwrap_err(),
        "payload_too_large",
    );
    assert!(server.requests().is_empty());
}

// ---------------------------------------------------------------------------
// OneSignal
// ---------------------------------------------------------------------------

fn onesignal_public(server: &FakeServer) -> Value {
    json!({
        "app_id": "app-123",
        "base_url": server.base_url()
    })
}

fn onesignal_credentials() -> Value {
    json!({
        "api_key": "os-secret-key",
        "event_stream_secret": "os-event-secret"
    })
}

#[tokio::test]
async fn onesignal_config_validation_and_probe() {
    let server = FakeServer::start(|req| match req.path() {
        "/apps/app-123" => FakeResponse::json(200, json!({"id": "app-123"})),
        _ => FakeResponse::json(404, json!({"errors": ["not found"]})),
    });
    let client = test_client();
    let public = onesignal_public(&server);
    let credentials = onesignal_credentials();
    let adapter = OneSignalAdapter::with_policy(loopback_policy());
    let context = ctx(&client, "onesignal", &credentials, &public);

    adapter.validate_config(&public, &credentials).unwrap();
    let outcome = adapter.test_connection(&context).await.unwrap();
    assert!(outcome.ok);
    assert_eq!(outcome.capability, NonDestructiveTest::ApiProbe);
    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "GET");
    assert_eq!(requests[0].path(), "/apps/app-123");
    assert_eq!(
        requests[0].header("authorization"),
        Some("Key os-secret-key")
    );

    let mut bad = onesignal_public(&server);
    bad["app_id"] = json!("bad/app");
    assert_config_error(adapter.validate_config(&bad, &credentials).unwrap_err());
    let mut bad = onesignal_public(&server);
    bad["event_stream_header"] = json!("Bad Header");
    assert_config_error(adapter.validate_config(&bad, &credentials).unwrap_err());
    assert_config_error(
        adapter
            .validate_config(&public, &json!({"event_stream_secret": "only"}))
            .unwrap_err(),
    );
}

#[tokio::test]
async fn onesignal_send_maps_notification_and_redacts_capture() {
    let server = FakeServer::start(|req| match req.path() {
        "/notifications" => FakeResponse::json(
            200,
            json!({
                "id": "os-msg-1",
                "recipients": 1,
                "external_id": "ext-1",
                "echo": "os-secret-key"
            }),
        ),
        _ => FakeResponse::json(404, json!({"errors": ["not found"]})),
    });
    let client = test_client();
    let public = onesignal_public(&server);
    let credentials = onesignal_credentials();
    let adapter = OneSignalAdapter::with_policy(loopback_policy());
    let context = ctx(&client, "onesignal", &credentials, &public);
    let mut message = push_msg("external_id:ext-1");
    message.data = json!({"order_id": "o-1", "nested": {"x": 1}});

    let outcome = adapter.send(&context, &message).await.unwrap();
    assert_eq!(outcome.provider_message_id, "os-msg-1");
    assert_eq!(outcome.status_code, Some(200));
    assert_eq!(outcome.metadata["recipients"], 1);
    assert_eq!(outcome.metadata["external_id"], "ext-1");
    let capture = outcome.response.as_ref().unwrap();
    assert!(!capture.body.contains("os-secret-key"));
    assert!(capture.body.contains("[REDACTED]"));

    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    let request = &requests[0];
    assert_eq!(request.method, "POST");
    assert_eq!(request.path(), "/notifications");
    assert_eq!(request.header("authorization"), Some("Key os-secret-key"));
    let sent = request.body_json();
    assert_eq!(sent["app_id"], "app-123");
    assert_eq!(sent["target_channel"], "push");
    assert_eq!(sent["idempotency_key"], "msg-push-1");
    assert_eq!(sent["include_aliases"]["external_id"], json!(["ext-1"]));
    assert_eq!(sent["headings"]["en"], "Hello");
    assert_eq!(sent["contents"]["en"], "World");
    assert_eq!(sent["data"], json!({"order_id": "o-1", "nested": {"x": 1}}));
}

#[tokio::test]
async fn onesignal_target_prefixes_and_empty_target_handling() {
    let server = FakeServer::start(|_| FakeResponse::json(200, json!({"id": "os-id"})));
    let client = test_client();
    let public = onesignal_public(&server);
    let credentials = onesignal_credentials();
    let adapter = OneSignalAdapter::with_policy(loopback_policy());
    let context = ctx(&client, "onesignal", &credentials, &public);

    let cases = [
        (
            "subscription:sub-1",
            "include_subscription_ids",
            json!(["sub-1"]),
            true,
        ),
        (
            "sub:sub-2",
            "include_subscription_ids",
            json!(["sub-2"]),
            true,
        ),
        (
            "onesignal_id:os-1",
            "include_aliases",
            json!({"onesignal_id": ["os-1"]}),
            false,
        ),
        (
            "external_id:ext-2",
            "include_aliases",
            json!({"external_id": ["ext-2"]}),
            false,
        ),
        (
            "plain-user",
            "include_aliases",
            json!({"external_id": ["plain-user"]}),
            false,
        ),
    ];
    for (target, key, expected, uses_subscriptions) in cases {
        let outcome = adapter.send(&context, &push_msg(target)).await.unwrap();
        assert_eq!(outcome.provider_message_id, "os-id");
        let requests = server.requests();
        let sent = requests.last().unwrap().body_json();
        assert_eq!(sent[key], expected);
        if uses_subscriptions {
            assert!(sent.get("include_aliases").is_none());
        } else {
            assert!(sent.get("include_subscription_ids").is_none());
        }
    }
    assert_eq!(server.requests().len(), 5);

    assert_config_error(
        adapter
            .send(&context, &push_msg("subscription:"))
            .await
            .unwrap_err(),
    );
    assert_config_error(adapter.send(&context, &push_msg("   ")).await.unwrap_err());
    assert_eq!(server.requests().len(), 5);
}

#[tokio::test]
async fn onesignal_no_recipients_and_send_error_mapping() {
    let no_recipients = FakeServer::start(|_| FakeResponse::json(200, json!({"errors": ["none"]})));
    let client = test_client();
    let public = onesignal_public(&no_recipients);
    let credentials = onesignal_credentials();
    let adapter = OneSignalAdapter::with_policy(loopback_policy());
    let context = ctx(&client, "onesignal", &credentials, &public);
    assert_permanent_reason(
        adapter
            .send(&context, &push_msg("external_id:ext-1"))
            .await
            .unwrap_err(),
        "no_recipients",
    );

    async fn send_error(status: u16, body: Value, retry_after: Option<&str>) -> ProviderError {
        let retry = retry_after.map(str::to_string);
        let server = FakeServer::start(move |req| match req.path() {
            "/notifications" => {
                let mut response = FakeResponse::json(status, body.clone());
                if let Some(value) = &retry {
                    response = response.with_header("retry-after", value);
                }
                response
            }
            _ => FakeResponse::json(404, json!({"errors": ["not found"]})),
        });
        let client = test_client();
        let public = onesignal_public(&server);
        let credentials = onesignal_credentials();
        let adapter = OneSignalAdapter::with_policy(loopback_policy());
        let context = ctx(&client, "onesignal", &credentials, &public);
        adapter
            .send(&context, &push_msg("external_id:ext-1"))
            .await
            .unwrap_err()
    }

    for status in [401, 403, 404] {
        assert_config_error(send_error(status, json!({"errors": ["auth"]}), None).await);
    }
    assert_rate_limited(
        send_error(429, json!({"errors": ["slow down"]}), Some("7")).await,
        Some(7),
    );
    assert_retryable(
        send_error(503, json!({"errors": ["unavailable"]}), Some("3")).await,
        Some(3),
    );
    assert_permanent_reason(
        send_error(400, json!({"errors": ["bad request"]}), None).await,
        "provider_rejected",
    );
    let err = send_error(500, json!({"errors": ["leaked os-secret-key"]}), None).await;
    let text = err.to_string();
    assert!(!text.contains("os-secret-key"), "{text}");
    assert!(text.contains("[REDACTED]"), "{text}");
}

#[tokio::test]
async fn onesignal_probe_error_mapping() {
    async fn probe_error(status: u16, retry_after: Option<&str>) -> ProviderError {
        let retry = retry_after.map(str::to_string);
        let server = FakeServer::start(move |req| match req.path() {
            "/apps/app-123" => {
                let mut response = FakeResponse::json(status, json!({"errors": ["probe failed"]}));
                if let Some(value) = &retry {
                    response = response.with_header("retry-after", value);
                }
                response
            }
            _ => FakeResponse::json(404, json!({"errors": ["not found"]})),
        });
        let client = test_client();
        let public = onesignal_public(&server);
        let credentials = onesignal_credentials();
        let adapter = OneSignalAdapter::with_policy(loopback_policy());
        let context = ctx(&client, "onesignal", &credentials, &public);
        adapter.test_connection(&context).await.unwrap_err()
    }

    for status in [400, 401, 403, 404, 422] {
        assert_config_error(probe_error(status, None).await);
    }
    assert_rate_limited(probe_error(429, Some("5")).await, Some(5));
    assert_retryable(probe_error(503, Some("2")).await, Some(2));
    assert_permanent_reason(probe_error(409, None).await, "provider_rejected");
}

fn raw_callback(body: &[u8]) -> RawCallback {
    RawCallback {
        headers: BTreeMap::new(),
        query: BTreeMap::new(),
        body: body.to_vec(),
        method: "POST".into(),
        path: "/hooks/onesignal".into(),
        url: "https://app.example/hooks/onesignal".into(),
    }
}

#[tokio::test]
async fn onesignal_callback_verification() {
    let client = test_client();
    let adapter = OneSignalAdapter::with_policy(loopback_policy());
    let public = json!({"app_id": "app-123", "event_stream_header": "X-Event-Token"});
    let credentials = onesignal_credentials();
    let context = ctx(&client, "onesignal", &credentials, &public);
    let mut callback = raw_callback(b"{}");
    callback
        .headers
        .insert("x-event-token".into(), "os-event-secret".into());
    let auth = adapter.verify_callback(&context, &callback).await.unwrap();
    assert!(auth.verified);
    assert_eq!(auth.mechanism, "onesignal_event_stream_header");

    for value in ["Bearer os-event-secret", "Basic os-event-secret"] {
        callback
            .headers
            .insert("x-event-token".into(), value.into());
        assert!(
            adapter
                .verify_callback(&context, &callback)
                .await
                .unwrap()
                .verified
        );
    }

    callback
        .headers
        .insert("x-event-token".into(), "wrong".into());
    let err = adapter
        .verify_callback(&context, &callback)
        .await
        .unwrap_err();
    assert_permanent_reason(err, "callback_signature_invalid");

    callback.headers.remove("x-event-token");
    let err = adapter
        .verify_callback(&context, &callback)
        .await
        .unwrap_err();
    assert_permanent_reason(err, "callback_signature_invalid");

    let no_secret = json!({"api_key": "os-secret-key"});
    let no_secret_context = ctx(&client, "onesignal", &no_secret, &public);
    callback
        .headers
        .insert("x-event-token".into(), "os-event-secret".into());
    let err = adapter
        .verify_callback(&no_secret_context, &callback)
        .await
        .unwrap_err();
    assert_permanent_reason(err, "callback_signature_invalid");

    let default_public = json!({"app_id": "app-123"});
    let default_context = ctx(&client, "onesignal", &credentials, &default_public);
    let mut authorization_callback = raw_callback(b"{}");
    authorization_callback
        .headers
        .insert("Authorization".into(), "os-event-secret".into());
    assert!(
        adapter
            .verify_callback(&default_context, &authorization_callback)
            .await
            .unwrap()
            .verified
    );
}

#[test]
fn onesignal_callback_parses_nested_flat_and_batches() {
    let client = test_client();
    let adapter = OneSignalAdapter::new();
    let public = json!({"app_id": "app-123"});
    let credentials = onesignal_credentials();
    let context = ctx(&client, "onesignal", &credentials, &public);

    let nested = json!({
        "event": {
            "id": "evt-1",
            "kind": "message.push.delivered",
            "datetime": "2026-01-01T00:00:00Z",
            "app_id": "app-123",
            "subscription_id": "sub-1",
            "external_id": "ext-1",
            "message_id": "msg-1"
        },
        "message": {"id": "msg-1"},
        "user": {"id": "user-1"}
    });
    let events = adapter
        .parse_callback(&context, &raw_callback(nested.to_string().as_bytes()))
        .unwrap();
    assert_eq!(events.len(), 1);
    let event = &events[0];
    assert_eq!(event.provider_event_id, "evt-1");
    assert_eq!(event.event_type, "delivered");
    assert_eq!(event.provider_message_id.as_deref(), Some("msg-1"));
    assert_eq!(event.recipient.as_deref(), Some("ext-1"));
    assert_eq!(event.occurred_at.as_deref(), Some("2026-01-01T00:00:00Z"));
    assert_eq!(event.raw_type.as_deref(), Some("message.push.delivered"));
    assert_eq!(event.metadata["app_id"], "app-123");
    assert_eq!(event.metadata["subscription_id"], "sub-1");
    assert_eq!(event.metadata["external_id"], "ext-1");

    let flat = json!({
        "id": "evt-2",
        "kind": "message.push.clicked",
        "message_id": "msg-2",
        "subscription_id": "sub-2",
        "datetime": "2026-01-01T00:00:01Z"
    });
    let events = adapter
        .parse_callback(&context, &raw_callback(flat.to_string().as_bytes()))
        .unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].provider_event_id, "evt-2");
    assert_eq!(events[0].event_type, "clicked");
    assert_eq!(events[0].recipient.as_deref(), Some("sub-2"));

    let batch = json!({"events": [
        {"id": "e3", "kind": "message.push.received", "message_id": "m3", "user": {"external_id": "u3"}},
        {"id": "e4", "kind": "message.push.opened", "message_id": "m4"}
    ]});
    let events = adapter
        .parse_callback(&context, &raw_callback(batch.to_string().as_bytes()))
        .unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].event_type, "delivered");
    assert_eq!(events[0].recipient.as_deref(), Some("u3"));
    assert_eq!(events[1].event_type, "opened");

    let array = json!([
        {"id": "e5", "kind": "message.push.sent", "message_id": "m5"},
        {"id": "e6", "kind": "message.push.failed", "message_id": "m6"}
    ]);
    let events = adapter
        .parse_callback(&context, &raw_callback(array.to_string().as_bytes()))
        .unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].event_type, "sent");
    assert_eq!(events[1].event_type, "failed");
}

#[test]
fn onesignal_callback_maps_kinds_and_flags_unsubscribed_as_stale() {
    let client = test_client();
    let adapter = OneSignalAdapter::new();
    let public = json!({"app_id": "app-123"});
    let credentials = onesignal_credentials();
    let context = ctx(&client, "onesignal", &credentials, &public);
    let payload = json!([
        {"id": "e1", "kind": "message.push.unsubscribed", "subscription_id": "sub-1", "message_id": "m1"},
        {"id": "e2", "kind": "message.push.bounced", "message_id": "m2"},
        {"id": "e3", "kind": "message.push.undelivered", "message_id": "m3"},
        {"id": "e4", "kind": "message.push.failed", "message_id": "m4", "data": {"failure_reason": "invalid_token"}},
        {"id": "e5", "kind": "message.push.opt_out"},
        {"id": "e6", "kind": "message.push.opt_in"},
        {"id": "e7", "kind": "message.push.queued"},
        {"id": "e8", "kind": "message.push.accepted"},
        {"id": "e9", "kind": "message.push.unknown_thing"},
        {"id": "e10", "kind": "message.push.impression"}
    ]);
    let events = adapter
        .parse_callback(&context, &raw_callback(payload.to_string().as_bytes()))
        .unwrap();
    assert_eq!(events.len(), 10);
    assert_eq!(events[0].event_type, "failed");
    assert_eq!(events[0].error_code.as_deref(), Some("unsubscribed"));
    assert_eq!(events[0].metadata["stale_subscription"], true);
    assert_eq!(events[0].recipient.as_deref(), Some("sub-1"));
    assert_eq!(events[1].event_type, "bounced");
    assert_eq!(events[2].event_type, "undelivered");
    assert_eq!(events[3].event_type, "failed");
    assert_eq!(events[3].error_code.as_deref(), Some("invalid_token"));
    assert_eq!(events[3].metadata["failure_reason"], "invalid_token");
    assert_eq!(events[4].event_type, "opt_out");
    assert!(events[4].is_opt_out());
    assert_eq!(events[5].event_type, "opt_in");
    assert!(events[5].is_opt_in());
    assert_eq!(events[6].event_type, "queued");
    assert_eq!(events[7].event_type, "accepted");
    assert_eq!(events[8].event_type, "unknown");
    assert_eq!(events[9].event_type, "delivered");
}

#[test]
fn onesignal_callback_rejects_invalid_payloads() {
    let client = test_client();
    let adapter = OneSignalAdapter::new();
    let public = json!({"app_id": "app-123"});
    let credentials = onesignal_credentials();
    let context = ctx(&client, "onesignal", &credentials, &public);

    let err = adapter
        .parse_callback(&context, &raw_callback(b"not-json"))
        .unwrap_err();
    assert_permanent_reason(err, "invalid_callback_payload");
    let err = adapter
        .parse_callback(&context, &raw_callback(br#"{"event": {}}"#))
        .unwrap_err();
    assert_permanent_reason(err, "invalid_callback_payload");
    let err = adapter
        .parse_callback(&context, &raw_callback(br#""string""#))
        .unwrap_err();
    assert_permanent_reason(err, "invalid_callback_payload");
}

// ---------------------------------------------------------------------------
// Expo
// ---------------------------------------------------------------------------

fn expo_public(server: &FakeServer) -> Value {
    json!({
        "project_id": "proj-expo-1",
        "base_url": server.base_url()
    })
}

fn expo_credentials() -> Value {
    json!({"access_token": "expo-secret-token"})
}

#[tokio::test]
async fn expo_config_validation_and_config_only_probe() {
    let server = FakeServer::start(|_| FakeResponse::json(500, json!({"error": "unexpected"})));
    let client = test_client();
    let public = expo_public(&server);
    let credentials = expo_credentials();
    let adapter = ExpoAdapter::with_policy(loopback_policy());
    let context = ctx(&client, "expo", &credentials, &public);

    adapter.validate_config(&public, &credentials).unwrap();
    adapter.validate_config(&public, &json!({})).unwrap();
    let outcome = adapter.test_connection(&context).await.unwrap();
    assert!(outcome.ok);
    assert_eq!(outcome.capability, NonDestructiveTest::ConfigOnly);
    assert!(server.requests().is_empty());

    let mut valid = expo_public(&server);
    valid["project_ids"] = json!(["proj-1", "proj-2"]);
    adapter.validate_config(&valid, &credentials).unwrap();
    valid["project_ids"] = json!("proj-1, proj-2");
    adapter.validate_config(&valid, &credentials).unwrap();

    for invalid in [json!("proj-1,,proj-2"), json!([""]), json!([1]), json!(42)] {
        let mut bad = expo_public(&server);
        bad["project_ids"] = invalid;
        assert_config_error(adapter.validate_config(&bad, &credentials).unwrap_err());
    }
    assert_config_error(
        adapter
            .validate_config(&json!([]), &credentials)
            .unwrap_err(),
    );
}

#[tokio::test]
async fn expo_send_maps_ticket_object_and_array() {
    let server = FakeServer::start(|req| match req.path() {
        "/--/api/v2/push/send" => FakeResponse::json(
            200,
            json!({"data": {"status": "ok", "id": "ticket-1", "echo": "expo-secret-token"}}),
        ),
        _ => FakeResponse::json(404, json!({"error": "unexpected"})),
    });
    let client = test_client();
    let public = expo_public(&server);
    let credentials = expo_credentials();
    let adapter = ExpoAdapter::with_policy(loopback_policy());
    let context = ctx(&client, "expo", &credentials, &public);
    let mut message = push_msg("ExponentPushToken[device-1]");
    message.data = json!({"order_id": "o-1", "sound": "ping.aiff", "badge": 4});

    let outcome = adapter.send(&context, &message).await.unwrap();
    assert_eq!(outcome.provider_message_id, "ticket-1");
    assert_eq!(outcome.status_code, Some(200));
    assert_eq!(outcome.metadata["ticket_status"], "ok");
    assert_eq!(outcome.metadata["receipts_deferred"], true);
    assert_eq!(outcome.metadata["project_id"], "proj-expo-1");
    let capture = outcome.response.as_ref().unwrap();
    assert!(!capture.body.contains("expo-secret-token"));
    assert!(capture.body.contains("[REDACTED]"));

    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    let request = &requests[0];
    assert_eq!(request.method, "POST");
    assert_eq!(request.path(), "/--/api/v2/push/send");
    assert_eq!(
        request.header("authorization"),
        Some("Bearer expo-secret-token")
    );
    let sent = request.body_json();
    assert_eq!(sent["to"], "ExponentPushToken[device-1]");
    assert_eq!(sent["title"], "Hello");
    assert_eq!(sent["body"], "World");
    assert_eq!(sent["sound"], "ping.aiff");
    assert_eq!(sent["badge"], 4);
    assert_eq!(sent["data"]["order_id"], "o-1");

    let server_without_token = FakeServer::start(|req| match req.path() {
        "/--/api/v2/push/send" => {
            FakeResponse::json(200, json!({"data": [{"status": "ok", "id": "ticket-2"}]}))
        }
        _ => FakeResponse::json(404, json!({"error": "unexpected"})),
    });
    let public_without_token = json!({"base_url": server_without_token.base_url()});
    let credentials_without_token = json!({});
    let context_without_token = ctx(
        &client,
        "expo",
        &credentials_without_token,
        &public_without_token,
    );
    let outcome = adapter
        .send(
            &context_without_token,
            &push_msg("ExponentPushToken[device-2]"),
        )
        .await
        .unwrap();
    assert_eq!(outcome.provider_message_id, "ticket-2");
    assert!(outcome.metadata["project_id"].is_null());
    let requests = server_without_token.requests();
    assert_eq!(requests.len(), 1);
    assert!(requests[0].header("authorization").is_none());
}

async fn expo_ticket_error(ticket: Value, retry_after: Option<&str>) -> ProviderError {
    let retry = retry_after.map(str::to_string);
    let server = FakeServer::start(move |req| match req.path() {
        "/--/api/v2/push/send" => {
            let mut response = FakeResponse::json(200, json!({"data": ticket.clone()}));
            if let Some(value) = &retry {
                response = response.with_header("retry-after", value);
            }
            response
        }
        _ => FakeResponse::json(404, json!({"error": "unexpected"})),
    });
    let client = test_client();
    let public = expo_public(&server);
    let credentials = expo_credentials();
    let adapter = ExpoAdapter::with_policy(loopback_policy());
    let context = ctx(&client, "expo", &credentials, &public);
    adapter
        .send(&context, &push_msg("ExponentPushToken[device-1]"))
        .await
        .unwrap_err()
}

#[tokio::test]
async fn expo_ticket_error_mapping() {
    let ticket_error = |code: &str, message: &str| {
        json!({
            "status": "error",
            "message": message,
            "details": {"error": code}
        })
    };

    assert_invalid_token(
        expo_ticket_error(
            ticket_error("DeviceNotRegistered", "Device is not registered"),
            None,
        )
        .await,
    );
    assert_permanent_reason(
        expo_ticket_error(ticket_error("MessageTooBig", "Payload too big"), None).await,
        "payload_too_large",
    );
    for code in ["InvalidCredentials", "MismatchSenderId", "UNAUTHORIZED"] {
        assert_config_error(expo_ticket_error(ticket_error(code, "auth failed"), None).await);
    }
    assert_rate_limited(
        expo_ticket_error(ticket_error("MessageRateExceeded", "slow down"), Some("7")).await,
        Some(7),
    );
    assert_rate_limited(
        expo_ticket_error(ticket_error("TOO_MANY_REQUESTS", "slow down"), Some("5")).await,
        Some(5),
    );
    for code in [
        "PUSH_TOO_MANY_NOTIFICATIONS",
        "PlatformNotSupported",
        "SomethingElse",
    ] {
        assert_permanent_reason(
            expo_ticket_error(ticket_error(code, "rejected"), None).await,
            "provider_rejected",
        );
    }
    assert_permanent_reason(
        expo_ticket_error(json!({"status": "ok"}), None).await,
        "provider_rejected",
    );
    assert_permanent_reason(
        expo_ticket_error(Value::Null, None).await,
        "provider_rejected",
    );
}

async fn expo_http_error(status: u16, body: Value, retry_after: Option<&str>) -> ProviderError {
    let retry = retry_after.map(str::to_string);
    let server = FakeServer::start(move |req| match req.path() {
        "/--/api/v2/push/send" => {
            let mut response = FakeResponse::json(status, body.clone());
            if let Some(value) = &retry {
                response = response.with_header("retry-after", value);
            }
            response
        }
        _ => FakeResponse::json(404, json!({"error": "unexpected"})),
    });
    let client = test_client();
    let public = expo_public(&server);
    let credentials = expo_credentials();
    let adapter = ExpoAdapter::with_policy(loopback_policy());
    let context = ctx(&client, "expo", &credentials, &public);
    adapter
        .send(&context, &push_msg("ExponentPushToken[device-1]"))
        .await
        .unwrap_err()
}

#[tokio::test]
async fn expo_http_error_mapping_and_redaction() {
    assert_config_error(
        expo_http_error(
            401,
            json!({"errors": [{"code": "UNAUTHORIZED", "message": "bad auth"}]}),
            None,
        )
        .await,
    );
    assert_config_error(expo_http_error(403, json!({"error": "Forbidden"}), None).await);
    assert_rate_limited(
        expo_http_error(
            429,
            json!({"errors": [{"code": "TOO_MANY_REQUESTS", "message": "slow"}]}),
            Some("7"),
        )
        .await,
        Some(7),
    );
    assert_retryable(
        expo_http_error(503, json!({"error": "Unavailable"}), Some("3")).await,
        Some(3),
    );
    assert_invalid_token(
        expo_http_error(
            400,
            json!({"errors": [{"code": "DeviceNotRegistered", "message": "gone"}]}),
            None,
        )
        .await,
    );
    assert_permanent_reason(
        expo_http_error(
            400,
            json!({"errors": [{"code": "MessageTooBig", "message": "big"}]}),
            None,
        )
        .await,
        "payload_too_large",
    );
    assert_permanent_reason(
        expo_http_error(400, json!({"error": "Bad request"}), None).await,
        "provider_rejected",
    );
    let err = expo_http_error(500, json!({"error": "leaked expo-secret-token"}), None).await;
    let text = err.to_string();
    assert!(!text.contains("expo-secret-token"), "{text}");
    assert!(text.contains("[REDACTED]"), "{text}");
}

#[tokio::test]
async fn expo_payload_limit_and_unsupported_callbacks() {
    let server = FakeServer::start(|_| FakeResponse::json(500, json!({"error": "unexpected"})));
    let client = test_client();
    let public = expo_public(&server);
    let credentials = expo_credentials();
    let adapter = ExpoAdapter::with_policy(loopback_policy());
    let context = ctx(&client, "expo", &credentials, &public);

    let mut oversized = push_msg("ExponentPushToken[device-1]");
    oversized.body = Some("x".repeat(5000));
    assert_permanent_reason(
        adapter.send(&context, &oversized).await.unwrap_err(),
        "payload_too_large",
    );
    assert_config_error(adapter.send(&context, &push_msg("   ")).await.unwrap_err());
    assert!(server.requests().is_empty());

    let callback = raw_callback(b"{}");
    let err = adapter
        .verify_callback(&context, &callback)
        .await
        .unwrap_err();
    assert_permanent_reason(err, "provider_unsupported_capability");
    let err = adapter.parse_callback(&context, &callback).unwrap_err();
    assert_permanent_reason(err, "provider_unsupported_capability");
}

// ---------------------------------------------------------------------------
// Shared guard and cache
// ---------------------------------------------------------------------------

#[test]
fn loopback_overrides_are_blocked_by_default_ssrf_policy() {
    let base = "http://127.0.0.1:9";
    let policy = SsrfPolicy::default();

    let fcm = FcmAdapter::with_policy(policy.clone());
    let fcm_public = json!({
        "project_id": "proj-123",
        "client_email": "service@example.com",
        "token_uri": format!("{base}/token"),
        "endpoint_url": base
    });
    let fcm_credentials = json!({"private_key": RSA_PRIVATE_KEY});
    assert_invalid_endpoint(
        fcm.validate_config(&fcm_public, &fcm_credentials)
            .unwrap_err(),
    );

    let apns = ApnsAdapter::with_policy(policy.clone());
    let apns_public = json!({
        "team_id": "TEAM123456",
        "key_id": "KEY1234567",
        "bundle_id": "com.example.app",
        "environment": "production",
        "endpoint_url": base
    });
    let apns_credentials = json!({"private_key": EC_PRIVATE_KEY});
    assert_invalid_endpoint(
        apns.validate_config(&apns_public, &apns_credentials)
            .unwrap_err(),
    );

    let onesignal = OneSignalAdapter::with_policy(policy.clone());
    assert_invalid_endpoint(
        onesignal
            .validate_config(
                &json!({"app_id": "app-123", "base_url": base}),
                &json!({"api_key": "os-secret-key"}),
            )
            .unwrap_err(),
    );

    let expo = ExpoAdapter::with_policy(policy);
    assert_invalid_endpoint(
        expo.validate_config(
            &json!({"base_url": base}),
            &json!({"access_token": "expo-secret-token"}),
        )
        .unwrap_err(),
    );
}

#[tokio::test]
async fn async_token_cache_single_flight_and_invalidation() {
    let cache = Arc::new(AsyncTokenCache::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let mut handles = Vec::new();
    for _ in 0..2 {
        let cache = cache.clone();
        let calls = calls.clone();
        let barrier = barrier.clone();
        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            cache
                .get_or_fetch("key", || async {
                    let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    Ok(CachedToken {
                        token: format!("token-{n}"),
                        ttl: Duration::from_secs(60),
                    })
                })
                .await
                .unwrap()
        }));
    }
    let first = handles.remove(0).await.unwrap();
    let second = handles.remove(0).await.unwrap();
    assert_eq!(first, second);
    assert_eq!(first, "token-1");
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    cache.invalidate("key");
    let third = cache
        .get_or_fetch("key", || async {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(CachedToken {
                token: "token-2".into(),
                ttl: Duration::from_secs(60),
            })
        })
        .await
        .unwrap();
    assert_eq!(third, "token-2");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}
