#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use base64::Engine;
use hmac::{Hmac, KeyInit, Mac};
use open_engage_domain::ChannelKind;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::channels::http::shared_client;
use crate::channels::types::{
    ChannelMessage, ChannelProviderAdapter, NonDestructiveTest, ProviderContext, ProviderError,
    RawCallback, TestOutcome,
};

use super::plivo::PlivoAdapter;
use super::vonage::VonageAdapter;

type HmacSha256 = Hmac<Sha256>;

const TEST_PRIVATE_KEY: &str = r#"-----BEGIN PRIVATE KEY-----
MIIEvgIBADANBgkqhkiG9w0BAQEFAASCBKgwggSkAgEAAoIBAQDmpwJ0DHGPfPyh
jpKKV4HTuyz8fE7rYB3ZlQNFzE2RoW8tzyW0j6joGoNuymklJerGq7AwZV3+nKxA
VQoofQH6vtiRyxqd4TSktQg1KOKyImnug/rJaQDiADCIItggo4R+n6OxvvahsCcE
TM6lFlPaa4N+cdk/oNe1hoKJuHcokf7UwqwKYshoU+5Os269yYlG2P6iscWyuWGP
muYKf5KkJt7gBM9crhT/BKid1nJxOTqfNBCxswhNzZrRuDtf84UFj1szfrXVO4hQ
IeAHzYXH53c/Vu61404SciRaHDFtCzS8jcNMMzPbK/6+G2jfM9YieZzbPQp4Dnew
R7kZdokFAgMBAAECggEAYYM8A0n7fLlPqRG4nGowhg49D6WSS+p/1CwujQS5ypbg
hRJtk2+k7jO/W0iRuVXVcxbEz0EbwvgDztLlD4cCHjsvHjwqzZKXigbLKIZXiQ4J
kQAVN69/4wxHeFaa3vmim1Hsh8n/RQ5PAH9kYeEVpGMN3ZhOS5s5dxIeABGPtwNs
qIAC477bSMlVXPCsw4MfuLyc+TK/M5kZLsY7iLFOF1ZIPVPe/sPv8lfEGljBHJ53
wvXv0FtBvgkSfMwqyUCl0us04nOvWDutrRmG4LNE9g3I4wqD19GNqwuKEDrcwIg5
KulB3F6xzGlrh42teIlF4+cLF1cTqz2Y4XHOQ2Y0hQKBgQD2LMc1cyIeRQtKP+L8
fOAift+DMOxzfRNRSDRmcv70NfNxupHuF/oVaXfDnRwOjqRwbG54HJ+E6CIOynvA
trO6CAW6S4p8BmzL+fmOy1DJcHlTb5SRrTiVrjXHtfz5sl+/+SbXLOSLuhllprTi
Db5AbxPTWVV9RUpomZ/JBDwfKwKBgQDv26JmUn6IRNrDSPVVUqS4yItXHcR3p3x/
NcR67TEA9HwlPRBiKdERkivdsX24F0Af2E0ReqHKxRkKO30yXfh7P3Yiij3GQkYe
4zc4jiw0/Q0nKGsNAdEUD42v9MipbWZRwz209NivSfJE9zLi+K78cV9Y5HFSgXv6
6w64oBNgjwKBgEhFTRZ7/oA0dOQPbWwCnSqDZMr3CfO9vHYYZInPKNo5HIc+5qin
kVvH4skizqHXbp8ythu9C3fRTm5ZM4uYF5t9z3CpzLYsjLQ1ZvZs6gK5amT8VPmP
iRUoV9GRs/r6SvHpC2YQX+hFcj9Neb0Dm97+vStHBroIJZgfwbEZ9SyRAoGBAJa6
jvN+I8W+fzr5PjLAHIOCgw3bxvrqZXILd81IAON4wAsmtIT7gkZodOh8AWUON13L
r6KsTb/+3B1yBNsB8oSA/Nv3w5ozS51da/Y+YclqvDk/TQZ/fcP9gixwxyixdvsq
ljyBISoGbhiov3GilVROanySEiSm+iJUVIvxDDxBAoGBAMlK6XpeHHSe6UH5bMC4
GBB3B/sdBcoe7Dnbwr1JVq7QKKVcvSUqydfKiX6ETdhUXK4BVICAAehSB09RDPUV
vRxXf+5T24VoN9xS0pewKlm2xGbkM9t4Sa/SBtN8Sia4M6jYin+3pKxYJjb75hiX
h3jLvCtL67EtcGhayddNrGdX
-----END PRIVATE KEY-----"#;

const TEST_PUBLIC_KEY: &str = r#"-----BEGIN RSA PUBLIC KEY-----
MIIBCgKCAQEA5qcCdAxxj3z8oY6SileB07ss/HxO62Ad2ZUDRcxNkaFvLc8ltI+o
6BqDbsppJSXqxquwMGVd/pysQFUKKH0B+r7YkcsaneE0pLUINSjisiJp7oP6yWkA
4gAwiCLYIKOEfp+jsb72obAnBEzOpRZT2muDfnHZP6DXtYaCibh3KJH+1MKsCmLI
aFPuTrNuvcmJRtj+orHFsrlhj5rmCn+SpCbe4ATPXK4U/wSondZycTk6nzQQsbMI
Tc2a0bg7X/OFBY9bM3611TuIUCHgB82Fx+d3P1buteNOEnIkWhwxbQs0vI3DTDMz
2yv+vhto3zPWInmc2z0KeA53sEe5GXaJBQIDAQAB
-----END RSA PUBLIC KEY-----"#;

const PLIVO_POST_SIGNATURE: &str = "EFY91ROWv8zhv8B5Sm/3uOzkKUK5x87WsWK2Df/KbZQ=";
const PLIVO_GET_SIGNATURE: &str = "Aq45PYeYu/NA+r0FuE2NJ+F0vmIEzKnNKTBnBhGqhsw=";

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
                            write_response(stream, &responder(&req));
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
        202 => "Accepted",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        422 => "Unprocessable Entity",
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
// Test helpers
// ---------------------------------------------------------------------------

fn test_client() -> reqwest::Client {
    shared_client().unwrap()
}

fn context<'a>(
    client: &'a reqwest::Client,
    provider_key: &'a str,
    credentials: &'a Value,
    public: &'a Value,
) -> ProviderContext<'a> {
    ProviderContext::new(
        client,
        Uuid::nil(),
        ChannelKind::Sms,
        provider_key,
        credentials,
        public,
        "https://app.example",
    )
}

fn sms_message() -> ChannelMessage {
    ChannelMessage {
        message_id: "msg-1".into(),
        to: "+15551234567".into(),
        from: None,
        subject: None,
        body: Some("Hello".into()),
        html: None,
        data: Value::Null,
        locale: None,
        unsubscribe_url: None,
        tags: Vec::new(),
        status_callback: None,
    }
}

fn b64url(bytes: &[u8]) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

fn decode_b64url(raw: &str) -> Vec<u8> {
    base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(raw.trim_end_matches('='))
        .unwrap()
}

fn pem_der(pem: &str) -> Vec<u8> {
    let body: String = pem
        .lines()
        .filter(|line| !line.starts_with("-----"))
        .collect::<Vec<_>>()
        .join("");
    base64::engine::general_purpose::STANDARD
        .decode(body)
        .unwrap()
}

fn hs256_jwt(secret: &str, claims: &Value) -> String {
    let header = b64url(br#"{"alg":"HS256","typ":"JWT"}"#);
    let payload = b64url(&serde_json::to_vec(claims).unwrap());
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes()).unwrap();
    mac.update(format!("{header}.{payload}").as_bytes());
    let signature = b64url(&mac.finalize().into_bytes());
    format!("{header}.{payload}.{signature}")
}

fn assert_error_reason(err: &ProviderError, expected: &str) {
    let matched = matches!(err, ProviderError::Permanent { reason, .. } if reason == expected);
    assert!(matched, "unexpected error: {err:?}");
}

fn vonage_signed_callback(body: &Value, claims: Value, secret: &str) -> RawCallback {
    let token = hs256_jwt(secret, &claims);
    let mut headers = BTreeMap::new();
    headers.insert("Authorization".into(), format!("Bearer {token}"));
    RawCallback {
        headers,
        query: BTreeMap::new(),
        body: serde_json::to_vec(body).unwrap(),
        method: "POST".into(),
        path: "/webhooks/providers/vonage/conn-1".into(),
        url: "https://app.example/webhooks/providers/vonage/conn-1".into(),
    }
}

fn plivo_callback(
    body: &str,
    url: &str,
    signature: Option<&str>,
    nonce: Option<&str>,
    method: &str,
) -> RawCallback {
    let mut headers = BTreeMap::new();
    if let Some(signature) = signature {
        headers.insert("X-Plivo-Signature-V3".into(), signature.into());
    }
    if let Some(nonce) = nonce {
        headers.insert("X-Plivo-Signature-V3-Nonce".into(), nonce.into());
    }
    RawCallback {
        headers,
        query: BTreeMap::new(),
        body: body.as_bytes().to_vec(),
        method: method.into(),
        path: "/webhooks/providers/plivo/conn-1".into(),
        url: url.into(),
    }
}

// ---------------------------------------------------------------------------
// Manifests
// ---------------------------------------------------------------------------

#[test]
fn manifests_expose_truthful_capabilities_and_logos() {
    let adapters = super::adapters();
    let mut keys: Vec<String> = adapters
        .iter()
        .map(|adapter| adapter.manifest().provider_key)
        .collect();
    keys.sort();
    assert_eq!(keys, vec!["plivo", "vonage"]);

    for adapter in adapters {
        let manifest = adapter.manifest();
        crate::channels::manifest::validate_manifest(&manifest).unwrap();
        assert_eq!(manifest.channel, ChannelKind::Sms);
        assert_eq!(
            manifest.source,
            crate::channels::types::ProviderSource::Builtin
        );
        assert_eq!(
            manifest.logo.src,
            format!("/provider-logos/{}.svg", manifest.provider_key)
        );
        assert_eq!(manifest.logo.key, manifest.provider_key);
        assert!(manifest.capabilities.direct_send);
        assert!(manifest.capabilities.event_webhook);
        assert!(manifest.capabilities.inbound_callbacks);
        assert!(manifest.capabilities.delivery_receipts);
        assert!(manifest.capabilities.opt_out_keywords);
        assert_eq!(
            manifest.capabilities.non_destructive_test,
            NonDestructiveTest::ApiProbe
        );
        assert!(!manifest.capabilities.token_refresh);
        assert!(!manifest.capabilities.test_send);
        assert!(manifest
            .docs_url
            .as_deref()
            .is_some_and(|url| url.starts_with("https://")));
        assert!(manifest
            .setup_fields
            .iter()
            .any(|field| field.key == "from" || field.key == "src"));
        assert!(manifest
            .setup_fields
            .iter()
            .any(|field| field.key == "endpoint_url"));
        assert!(manifest.setup_fields.iter().any(|field| field.secret));
    }
}

// ---------------------------------------------------------------------------
// Vonage
// ---------------------------------------------------------------------------

#[tokio::test]
async fn vonage_basic_send_probe_capture_and_number_normalization() {
    let server = FakeServer::start(|req| match (req.method.as_str(), req.path()) {
        ("GET", "/account/get-balance") => FakeResponse::json(200, json!({"balance": 10.0})),
        ("POST", "/v1/messages") => FakeResponse::json(
            202,
            json!({
                "message_uuid": "von-uuid-1",
                "echo": "vonage-secret-123",
                "echo_basic": format!(
                    "Basic {}",
                    base64::engine::general_purpose::STANDARD
                        .encode("vonage-key:vonage-secret-123")
                ),
                "padding": "x".repeat(5000),
            }),
        )
        .with_header("x-request-id", "von-req-1")
        .with_header("x-secret-token", "must-not-capture"),
        _ => FakeResponse::json(404, json!({"title": "not found"})),
    });
    let client = test_client();
    let creds = json!({"api_secret": "vonage-secret-123"});
    let public = json!({
        "api_key": "vonage-key",
        "from": "0015550001111",
        "endpoint_url": server.url("/v1/messages"),
    });
    let context = context(&client, "vonage", &creds, &public);
    let adapter = VonageAdapter;
    let mut msg = sms_message();
    msg.body = Some("Hello Vonage".into());

    let outcome = adapter.send(&context, &msg).await.unwrap();
    assert_eq!(outcome.provider_message_id, "von-uuid-1");
    assert_eq!(outcome.status_code, Some(202));
    let capture = outcome.response.unwrap();
    assert_eq!(capture.status_code, 202);
    assert!(capture.truncated);
    assert_eq!(capture.body.chars().count(), 4096);
    assert!(capture.body.contains("von-uuid-1"));
    assert!(capture.body.contains("[REDACTED]"));
    assert!(!capture.body.contains("vonage-secret-123"));
    let encoded_vonage_basic =
        base64::engine::general_purpose::STANDARD.encode("vonage-key:vonage-secret-123");
    assert!(!capture.body.contains(&encoded_vonage_basic));
    assert_eq!(
        capture.headers.get("x-request-id").map(String::as_str),
        Some("von-req-1")
    );
    assert!(!capture.headers.contains_key("x-secret-token"));

    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    let req = &requests[0];
    assert_eq!(req.method, "POST");
    assert_eq!(req.path(), "/v1/messages");
    let expected_auth = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode("vonage-key:vonage-secret-123")
    );
    assert_eq!(req.header("authorization"), Some(expected_auth.as_str()));
    let body = req.body_json();
    assert_eq!(body["message_type"], "text");
    assert_eq!(body["text"], "Hello Vonage");
    assert_eq!(body["to"], "15551234567");
    assert_eq!(body["from"], "15550001111");
    assert_eq!(body["channel"], "sms");
    assert_eq!(
        body["webhook_url"],
        "https://app.example/webhooks/providers/vonage/00000000-0000-0000-0000-000000000000"
    );
    assert_eq!(body["webhook_version"], "v1");

    let probe = adapter.test_connection(&context).await.unwrap();
    assert!(probe.ok);
    assert_eq!(probe.capability, NonDestructiveTest::ApiProbe);
    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    let probe_req = requests.last().unwrap();
    assert_eq!(probe_req.method, "GET");
    assert_eq!(probe_req.path(), "/account/get-balance");
    assert_eq!(
        probe_req.header("authorization"),
        Some(expected_auth.as_str())
    );
    assert_eq!(
        requests.iter().filter(|req| req.method == "POST").count(),
        1
    );
}

#[tokio::test]
async fn vonage_jwt_send_and_probe_use_rs256_bearer() {
    let server = FakeServer::start(|req| match (req.method.as_str(), req.path()) {
        ("POST", "/v1/messages") => {
            FakeResponse::json(202, json!({"message_uuid": "von-jwt-uuid"}))
        }
        ("GET", "/probe") => FakeResponse::json(200, json!({"ok": true})),
        _ => FakeResponse::json(404, json!({"title": "not found"})),
    });
    let client = test_client();
    let creds = json!({"private_key": TEST_PRIVATE_KEY});
    let public = json!({
        "api_key": "vonage-key",
        "from": "+15550001111",
        "application_id": "app-123",
        "endpoint_url": server.url("/v1/messages"),
        "probe_url": server.url("/probe"),
    });
    let context = context(&client, "vonage", &creds, &public);
    let adapter = VonageAdapter;
    let mut msg = sms_message();
    msg.body = Some("Hello JWT".into());

    let outcome = adapter.send(&context, &msg).await.unwrap();
    assert_eq!(outcome.provider_message_id, "von-jwt-uuid");

    let requests = server.requests();
    let req = &requests[0];
    assert_eq!(req.method, "POST");
    let authorization = req.header("authorization").unwrap();
    let token = authorization.strip_prefix("Bearer ").unwrap();
    let parts: Vec<&str> = token.split('.').collect();
    assert_eq!(parts.len(), 3);
    let header: Value = serde_json::from_slice(&decode_b64url(parts[0])).unwrap();
    assert_eq!(header["alg"], "RS256");
    let claims: Value = serde_json::from_slice(&decode_b64url(parts[1])).unwrap();
    assert_eq!(claims["application_id"], "app-123");
    let now = chrono::Utc::now().timestamp();
    let iat = claims["iat"].as_i64().unwrap();
    let exp = claims["exp"].as_i64().unwrap();
    assert!((now - iat).abs() <= 60);
    assert_eq!(exp - iat, 3600);
    assert!(claims["jti"].as_str().is_some_and(|jti| !jti.is_empty()));
    let public_der = pem_der(TEST_PUBLIC_KEY);
    let verifier = ring::signature::UnparsedPublicKey::new(
        &ring::signature::RSA_PKCS1_2048_8192_SHA256,
        &public_der,
    );
    let signature = decode_b64url(parts[2]);
    verifier
        .verify(format!("{}.{}", parts[0], parts[1]).as_bytes(), &signature)
        .unwrap();

    let probe = adapter.test_connection(&context).await.unwrap();
    assert!(probe.ok);
    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    let probe_req = requests.last().unwrap();
    assert_eq!(probe_req.method, "GET");
    assert_eq!(probe_req.path(), "/probe");
    assert!(probe_req
        .header("authorization")
        .is_some_and(|value| value.starts_with("Bearer ")));
    assert_eq!(
        requests.iter().filter(|req| req.method == "POST").count(),
        1
    );
}

async fn vonage_send_error(
    status: u16,
    headers: Vec<(String, String)>,
    body: Value,
) -> ProviderError {
    let server = FakeServer::start(move |_| {
        let mut response = FakeResponse::json(status, body.clone());
        for (name, value) in &headers {
            response = response.with_header(name, value);
        }
        response
    });
    let client = test_client();
    let creds = json!({"api_secret": "vonage-secret-err"});
    let public = json!({
        "api_key": "vonage-key",
        "from": "15550001111",
        "endpoint_url": server.url("/v1/messages"),
    });
    let context = context(&client, "vonage", &creds, &public);
    let adapter = VonageAdapter;
    adapter.send(&context, &sms_message()).await.unwrap_err()
}

#[tokio::test]
async fn vonage_errors_map_to_provider_taxonomy_with_retry_after_and_redaction() {
    let err = vonage_send_error(
        401,
        Vec::new(),
        json!({"title": "Unauthorized", "detail": "bad credentials vonage-secret-err"}),
    )
    .await;
    assert!(matches!(err, ProviderError::AuthExpired(_)));
    assert!(!err.to_string().contains("vonage-secret-err"));
    assert!(err.to_string().contains("[REDACTED]"));

    let err = vonage_send_error(
        422,
        Vec::new(),
        json!({"title": "Unprocessable", "detail": "invalid recipient"}),
    )
    .await;
    assert_error_reason(&err, "provider_rejected");
    assert!(err.to_string().contains("HTTP 422"));
    assert!(err.to_string().contains("invalid recipient"));

    let err = vonage_send_error(
        429,
        vec![("retry-after".into(), "7".into())],
        json!({"title": "Too many requests"}),
    )
    .await;
    match err {
        ProviderError::RateLimited {
            retry_after,
            message,
        } => {
            assert_eq!(retry_after, Some(7));
            assert!(message.contains("Too many requests"));
        }
        other => panic!("unexpected Vonage 429 error: {other:?}"),
    }

    let err = vonage_send_error(503, Vec::new(), json!({"title": "Service unavailable"})).await;
    match err {
        ProviderError::Retryable {
            retry_after,
            message,
        } => {
            assert_eq!(retry_after, None);
            assert!(message.contains("HTTP 503"));
        }
        other => panic!("unexpected Vonage 503 error: {other:?}"),
    }

    let err = vonage_send_error(202, Vec::new(), json!({})).await;
    assert!(matches!(err, ProviderError::Ambiguous(_)));
    assert!(err.to_string().contains("without message_uuid"));
}

#[tokio::test]
async fn vonage_callback_jwt_verification_and_event_parsing() {
    let client = test_client();
    let creds = json!({
        "api_secret": "vonage-secret-123",
        "signature_secret": "vonage-callback-secret-456",
        "private_key": TEST_PRIVATE_KEY,
    });
    let public = json!({
        "api_key": "vonage-key",
        "from": "15550001111",
        "application_id": "app-123",
    });
    let context = context(&client, "vonage", &creds, &public);
    let adapter = VonageAdapter;
    let now = chrono::Utc::now().timestamp();
    let claims = json!({
        "api_key": "vonage-key",
        "application_id": "app-123",
        "iat": now,
    });
    let dlr = json!({
        "message_uuid": "von-uuid-9",
        "status": "delivered",
        "to": "+15551234567",
        "from": "15550001111",
        "timestamp": "2026-12-30T00:00:00Z",
        "channel": "sms",
    });

    let callback = vonage_signed_callback(&dlr, claims.clone(), "vonage-callback-secret-456");
    let verified = adapter.verify_callback(&context, &callback).await.unwrap();
    assert!(verified.verified);
    assert_eq!(verified.mechanism, "vonage_webhook_jwt_hs256");

    let mut hash_claims = claims.clone();
    hash_claims["payload_hash"] = json!(hex::encode(Sha256::digest(&callback.body)));
    let hash_callback =
        vonage_signed_callback(&dlr, hash_claims.clone(), "vonage-callback-secret-456");
    assert!(
        adapter
            .verify_callback(&context, &hash_callback)
            .await
            .unwrap()
            .verified
    );
    hash_claims["payload_hash"] = json!("0".repeat(64));
    let bad_hash_callback = vonage_signed_callback(&dlr, hash_claims, "vonage-callback-secret-456");
    let err = adapter
        .verify_callback(&context, &bad_hash_callback)
        .await
        .unwrap_err();
    assert_error_reason(&err, "callback_signature_invalid");

    let bad_secret = vonage_signed_callback(&dlr, claims.clone(), "wrong-secret");
    let err = adapter
        .verify_callback(&context, &bad_secret)
        .await
        .unwrap_err();
    assert_error_reason(&err, "callback_signature_invalid");

    let bad_key = vonage_signed_callback(
        &dlr,
        json!({"api_key": "other-key", "application_id": "app-123", "iat": now}),
        "vonage-callback-secret-456",
    );
    let err = adapter
        .verify_callback(&context, &bad_key)
        .await
        .unwrap_err();
    assert_error_reason(&err, "callback_signature_invalid");

    let bad_app = vonage_signed_callback(
        &dlr,
        json!({"api_key": "vonage-key", "application_id": "other-app", "iat": now}),
        "vonage-callback-secret-456",
    );
    let err = adapter
        .verify_callback(&context, &bad_app)
        .await
        .unwrap_err();
    assert_error_reason(&err, "callback_signature_invalid");

    let expired = vonage_signed_callback(
        &dlr,
        json!({"api_key": "vonage-key", "application_id": "app-123", "iat": now - 1000}),
        "vonage-callback-secret-456",
    );
    let err = adapter
        .verify_callback(&context, &expired)
        .await
        .unwrap_err();
    assert_error_reason(&err, "callback_signature_invalid");

    let mut missing_header = callback.clone();
    missing_header.headers.clear();
    let err = adapter
        .verify_callback(&context, &missing_header)
        .await
        .unwrap_err();
    assert_error_reason(&err, "callback_signature_invalid");

    let events = adapter.parse_callback(&context, &callback).unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].event_type, "delivered");
    assert_eq!(events[0].provider_message_id.as_deref(), Some("von-uuid-9"));
    assert_eq!(events[0].recipient.as_deref(), Some("+15551234567"));
    assert_eq!(events[0].provider_event_id, "von-uuid-9:delivered");
    assert_eq!(events[0].raw_type.as_deref(), Some("delivered"));

    for (status, want) in [
        ("submitted", "accepted"),
        ("delivered", "delivered"),
        ("rejected", "failed"),
        ("undeliverable", "undelivered"),
        ("read", "unknown"),
        ("other", "unknown"),
    ] {
        let provider_uuid = format!("uuid-{status}");
        let body = json!({
            "message_uuid": provider_uuid,
            "status": status,
            "to": "+15551234567",
            "from": "15550001111",
        });
        let callback = RawCallback {
            body: serde_json::to_vec(&body).unwrap(),
            ..Default::default()
        };
        let events = adapter.parse_callback(&context, &callback).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event_type, want);
        assert_eq!(
            events[0].provider_event_id,
            format!("uuid-{status}:{}", status.to_ascii_lowercase())
        );
        assert_eq!(events[0].recipient.as_deref(), Some("+15551234567"));
    }

    let failed_body = json!({
        "message_uuid": "uuid-failed",
        "status": "rejected",
        "error": {"code": 404, "reason": "invalid number"},
        "to": "+15551234567",
    });
    let failed_callback = RawCallback {
        body: serde_json::to_vec(&failed_body).unwrap(),
        ..Default::default()
    };
    let events = adapter.parse_callback(&context, &failed_callback).unwrap();
    assert_eq!(events[0].event_type, "failed");
    assert_eq!(events[0].error_code.as_deref(), Some("404"));
    assert_eq!(events[0].metadata["error_reason"], "invalid number");

    for (text, want) in [
        ("STOP", "opt_out"),
        ("stop all", "opt_out"),
        ("UNSUBSCRIBE", "opt_out"),
        ("START", "opt_in"),
        ("unstop", "opt_in"),
        ("hello there", "unknown"),
    ] {
        let body = json!({
            "message_uuid": "uuid-inbound",
            "from": "+15550001111",
            "to": "15552223333",
            "text": text,
        });
        let callback = RawCallback {
            body: serde_json::to_vec(&body).unwrap(),
            ..Default::default()
        };
        let events = adapter.parse_callback(&context, &callback).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event_type, want);
        assert_eq!(events[0].recipient.as_deref(), Some("+15550001111"));
        assert_eq!(events[0].body.as_deref(), Some(text));
        assert_eq!(events[0].provider_event_id, format!("uuid-inbound:{want}"));
    }

    let keyword_body = json!({
        "message_uuid": "uuid-keyword",
        "from": "+15550001111",
        "to": "15552223333",
        "sms": {"keyword": "STOP"},
    });
    let keyword_callback = RawCallback {
        body: serde_json::to_vec(&keyword_body).unwrap(),
        ..Default::default()
    };
    let events = adapter.parse_callback(&context, &keyword_callback).unwrap();
    assert_eq!(events[0].event_type, "opt_out");
    assert_eq!(events[0].body.as_deref(), Some("STOP"));

    let fallback_body = br#"{"from":"+15550001111","to":"15552223333","text":"STOP"}"#.to_vec();
    let fallback = RawCallback {
        body: fallback_body,
        ..Default::default()
    };
    let events = adapter.parse_callback(&context, &fallback).unwrap();
    let (fallback_base, fallback_type) = events[0].provider_event_id.split_once(':').unwrap();
    assert!(fallback_base.starts_with("callback-"));
    assert_eq!(fallback_base.len(), 9 + 32);
    assert_eq!(fallback_type, "opt_out");

    let invalid = RawCallback {
        body: b"not-json".to_vec(),
        ..Default::default()
    };
    let err = adapter.parse_callback(&context, &invalid).unwrap_err();
    assert_error_reason(&err, "invalid_callback_payload");
}

// ---------------------------------------------------------------------------
// Plivo
// ---------------------------------------------------------------------------

#[tokio::test]
async fn plivo_send_probe_payload_callback_and_capture() {
    let server = FakeServer::start(|req| match (req.method.as_str(), req.path()) {
        ("GET", "/v1/Account/MA123/") => FakeResponse::json(200, json!({"account": "ok"})),
        ("POST", "/v1/Account/MA123/Message/") => FakeResponse::json(
            200,
            json!({
                "message_uuid": ["plivo-uuid-1"],
                "echo": "plivo-secret-123",
                "echo_basic": format!(
                    "Basic {}",
                    base64::engine::general_purpose::STANDARD
                        .encode("MA123:plivo-secret-123")
                ),
                "padding": "x".repeat(5000),
            }),
        )
        .with_header("x-request-id", "plivo-req-1")
        .with_header("x-auth-token", "must-not-capture"),
        _ => FakeResponse::json(404, json!({"error": "not found"})),
    });
    let client = test_client();
    let creds = json!({"auth_token": "plivo-secret-123"});
    let public = json!({
        "auth_id": "MA123",
        "src": "+15550001111",
        "endpoint_url": server.url("/v1/Account/{auth_id}/Message/"),
    });
    let context = context(&client, "plivo", &creds, &public);
    let adapter = PlivoAdapter;
    let mut msg = sms_message();
    msg.body = Some("Hello Plivo".into());
    msg.status_callback = Some("https://app.example/plivo-status".into());

    let outcome = adapter.send(&context, &msg).await.unwrap();
    assert_eq!(outcome.provider_message_id, "plivo-uuid-1");
    assert_eq!(outcome.status_code, Some(200));
    let capture = outcome.response.unwrap();
    assert_eq!(capture.status_code, 200);
    assert!(capture.truncated);
    assert_eq!(capture.body.chars().count(), 4096);
    assert!(capture.body.contains("plivo-uuid-1"));
    assert!(capture.body.contains("[REDACTED]"));
    assert!(!capture.body.contains("plivo-secret-123"));
    let encoded_plivo_basic =
        base64::engine::general_purpose::STANDARD.encode("MA123:plivo-secret-123");
    assert!(!capture.body.contains(&encoded_plivo_basic));
    assert_eq!(
        capture.headers.get("x-request-id").map(String::as_str),
        Some("plivo-req-1")
    );
    assert!(!capture.headers.contains_key("x-auth-token"));

    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    let req = &requests[0];
    assert_eq!(req.method, "POST");
    assert_eq!(req.path(), "/v1/Account/MA123/Message/");
    let expected_auth = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode("MA123:plivo-secret-123")
    );
    assert_eq!(req.header("authorization"), Some(expected_auth.as_str()));
    let body = req.body_json();
    assert_eq!(body["src"], "+15550001111");
    assert_eq!(body["dst"], "+15551234567");
    assert_eq!(body["text"], "Hello Plivo");
    assert_eq!(body["url"], "https://app.example/plivo-status");
    assert_eq!(body["method"], "POST");

    let probe: TestOutcome = adapter.test_connection(&context).await.unwrap();
    assert!(probe.ok);
    assert_eq!(probe.capability, NonDestructiveTest::ApiProbe);
    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    let probe_req = requests.last().unwrap();
    assert_eq!(probe_req.method, "GET");
    assert_eq!(probe_req.path(), "/v1/Account/MA123/");
    assert_eq!(
        probe_req.header("authorization"),
        Some(expected_auth.as_str())
    );
    assert_eq!(
        requests.iter().filter(|req| req.method == "POST").count(),
        1
    );
}

async fn plivo_send_error(
    status: u16,
    headers: Vec<(String, String)>,
    body: Value,
) -> ProviderError {
    let server = FakeServer::start(move |_| {
        let mut response = FakeResponse::json(status, body.clone());
        for (name, value) in &headers {
            response = response.with_header(name, value);
        }
        response
    });
    let client = test_client();
    let creds = json!({"auth_token": "plivo-secret-err"});
    let public = json!({
        "auth_id": "MA123",
        "src": "15550001111",
        "endpoint_url": server.url("/v1/Account/MA123/Message/"),
    });
    let context = context(&client, "plivo", &creds, &public);
    let adapter = PlivoAdapter;
    adapter.send(&context, &sms_message()).await.unwrap_err()
}

#[tokio::test]
async fn plivo_errors_map_to_provider_taxonomy_with_retry_after_and_redaction() {
    let err = plivo_send_error(
        401,
        Vec::new(),
        json!({"error": "bad token plivo-secret-err"}),
    )
    .await;
    assert!(matches!(err, ProviderError::AuthExpired(_)));
    assert!(!err.to_string().contains("plivo-secret-err"));
    assert!(err.to_string().contains("[REDACTED]"));

    let err = plivo_send_error(
        429,
        vec![("retry-after".into(), "11".into())],
        json!({"error": "rate limited"}),
    )
    .await;
    match err {
        ProviderError::RateLimited {
            retry_after,
            message,
        } => {
            assert_eq!(retry_after, Some(11));
            assert!(message.contains("rate limited"));
        }
        other => panic!("unexpected Plivo 429 error: {other:?}"),
    }

    let err = plivo_send_error(500, Vec::new(), json!({"error": "server down"})).await;
    match err {
        ProviderError::Retryable {
            retry_after,
            message,
        } => {
            assert_eq!(retry_after, None);
            assert!(message.contains("HTTP 500"));
        }
        other => panic!("unexpected Plivo 500 error: {other:?}"),
    }

    let err = plivo_send_error(400, Vec::new(), json!({"error": "invalid number"})).await;
    assert_error_reason(&err, "provider_rejected");
    assert!(err.to_string().contains("invalid number"));

    let err = plivo_send_error(200, Vec::new(), json!({})).await;
    assert!(matches!(err, ProviderError::Ambiguous(_)));
    assert!(err.to_string().contains("without message_uuid"));
}

#[tokio::test]
async fn plivo_v3_callback_signature_canonicalization_and_rejections() {
    let client = test_client();
    let creds = json!({"auth_token": "test-auth-token"});
    let public = json!({"auth_id": "MA123", "src": "15550001111"});
    let context = context(&client, "plivo", &creds, &public);
    let adapter = PlivoAdapter;
    let url = "https://app.example/webhooks/providers/plivo/conn-1?event=dlr&foo=bar";
    let body = "From=%2B15550001111&MessageUUID=uuid-1&Status=delivered&To=%2B15551234567";

    let callback = plivo_callback(
        body,
        url,
        Some(PLIVO_POST_SIGNATURE),
        Some("nonce-1"),
        "POST",
    );
    let verified = adapter.verify_callback(&context, &callback).await.unwrap();
    assert!(verified.verified);
    assert_eq!(verified.mechanism, "plivo_v3_hmac_sha256");

    let reordered_url = "https://app.example/webhooks/providers/plivo/conn-1?foo=bar&event=dlr";
    let reordered_body =
        "To=%2B15551234567&Status=delivered&MessageUUID=uuid-1&From=%2B15550001111";
    let reordered = plivo_callback(
        reordered_body,
        reordered_url,
        Some(PLIVO_POST_SIGNATURE),
        Some("nonce-1"),
        "POST",
    );
    assert!(
        adapter
            .verify_callback(&context, &reordered)
            .await
            .unwrap()
            .verified
    );

    let comma_header = format!("not-a-signature, {PLIVO_POST_SIGNATURE}");
    let comma = plivo_callback(body, url, Some(&comma_header), Some("nonce-1"), "POST");
    assert!(
        adapter
            .verify_callback(&context, &comma)
            .await
            .unwrap()
            .verified
    );

    let get = plivo_callback("", url, Some(PLIVO_GET_SIGNATURE), Some("nonce-1"), "GET");
    assert!(
        adapter
            .verify_callback(&context, &get)
            .await
            .unwrap()
            .verified
    );

    let bad = plivo_callback(body, url, Some("bad-signature"), Some("nonce-1"), "POST");
    let err = adapter.verify_callback(&context, &bad).await.unwrap_err();
    assert_error_reason(&err, "callback_signature_invalid");

    let missing_header = plivo_callback(body, url, None, Some("nonce-1"), "POST");
    let err = adapter
        .verify_callback(&context, &missing_header)
        .await
        .unwrap_err();
    assert_error_reason(&err, "callback_signature_invalid");

    let missing_nonce = plivo_callback(body, url, Some(PLIVO_POST_SIGNATURE), None, "POST");
    let err = adapter
        .verify_callback(&context, &missing_nonce)
        .await
        .unwrap_err();
    assert_error_reason(&err, "callback_signature_invalid");

    let unsupported_method = plivo_callback(
        body,
        url,
        Some(PLIVO_POST_SIGNATURE),
        Some("nonce-1"),
        "PUT",
    );
    let err = adapter
        .verify_callback(&context, &unsupported_method)
        .await
        .unwrap_err();
    assert_error_reason(&err, "callback_signature_invalid");
}

#[tokio::test]
async fn plivo_callback_parses_dlr_opt_out_inbound_and_query_fallback() {
    let client = test_client();
    let creds = json!({"auth_token": "test-auth-token"});
    let public = json!({"auth_id": "MA123", "src": "15550001111"});
    let context = context(&client, "plivo", &creds, &public);
    let adapter = PlivoAdapter;

    for (status, want) in [
        ("queued", "queued"),
        ("sent", "sent"),
        ("delivered", "delivered"),
        ("failed", "failed"),
        ("undelivered", "undelivered"),
        ("read", "unknown"),
        ("other", "unknown"),
    ] {
        let provider_uuid = format!("uuid-{status}");
        let body = format!(
            "Status={status}&MessageUUID={provider_uuid}&To=%2B15551234567&From=%2B15550001111"
        );
        let callback = RawCallback {
            body: body.into_bytes(),
            ..Default::default()
        };
        let events = adapter.parse_callback(&context, &callback).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event_type, want);
        assert_eq!(
            events[0].provider_message_id.as_deref(),
            Some(provider_uuid.as_str())
        );
        assert_eq!(events[0].recipient.as_deref(), Some("+15551234567"));
        assert_eq!(
            events[0].provider_event_id,
            format!("{provider_uuid}:{}", status.to_ascii_lowercase())
        );
    }

    let opt_out_callback = RawCallback {
        body: b"Status=delivered&MessageUUID=uuid-optout&To=%2B15551234567&ErrorCode=200&From=%2B15550001111".to_vec(),
        ..Default::default()
    };
    let events = adapter.parse_callback(&context, &opt_out_callback).unwrap();
    assert_eq!(events[0].event_type, "opt_out");
    assert_eq!(events[0].error_code.as_deref(), Some("200"));
    assert_eq!(events[0].provider_event_id, "uuid-optout:delivered:200");

    for (i, (encoded_text, decoded_text, want)) in [
        ("STOP", "STOP", "opt_out"),
        ("STOP+ALL", "STOP ALL", "opt_out"),
        ("START", "START", "opt_in"),
        ("unstop", "unstop", "opt_in"),
        ("hello", "hello", "unknown"),
    ]
    .into_iter()
    .enumerate()
    {
        let provider_uuid = format!("uuid-in-{i}");
        let body = format!(
            "Text={encoded_text}&From=%2B15550001111&To=%2B15551234567&MessageUUID={provider_uuid}&Type=sms"
        );
        let callback = RawCallback {
            body: body.into_bytes(),
            ..Default::default()
        };
        let events = adapter.parse_callback(&context, &callback).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event_type, want);
        assert_eq!(events[0].recipient.as_deref(), Some("+15550001111"));
        assert_eq!(events[0].body.as_deref(), Some(decoded_text));
        assert_eq!(events[0].raw_type.as_deref(), Some("sms"));
        assert_eq!(
            events[0].provider_event_id,
            format!("{provider_uuid}:{want}")
        );
    }

    let mut query = BTreeMap::new();
    query.insert("Status".into(), "delivered".into());
    query.insert("MessageUUID".into(), "uuid-query".into());
    query.insert("To".into(), "+15551234567".into());
    query.insert("From".into(), "+15550001111".into());
    let query_callback = RawCallback {
        query,
        ..Default::default()
    };
    let events = adapter.parse_callback(&context, &query_callback).unwrap();
    assert_eq!(events[0].event_type, "delivered");
    assert_eq!(events[0].provider_message_id.as_deref(), Some("uuid-query"));
    assert_eq!(events[0].recipient.as_deref(), Some("+15551234567"));

    let empty = RawCallback::default();
    let err = adapter.parse_callback(&context, &empty).unwrap_err();
    assert_error_reason(&err, "invalid_callback_payload");
}

// ---------------------------------------------------------------------------
// Config validation and no-op refresh
// ---------------------------------------------------------------------------

#[tokio::test]
async fn config_validation_and_refresh_are_enforced_without_network() {
    let client = test_client();
    let vonage = VonageAdapter;
    let vonage_public = json!({"api_key": "k", "from": "15550001111"});
    assert!(vonage
        .validate_config(&vonage_public, &json!({"api_secret": "s"}))
        .is_ok());
    assert!(vonage
        .validate_config(&json!({}), &json!({"api_secret": "s"}))
        .is_err());
    assert!(vonage.validate_config(&vonage_public, &json!({})).is_err());
    assert!(vonage
        .validate_config(
            &json!({"api_key": "k", "from": "15550001111", "application_id": "app"}),
            &json!({}),
        )
        .is_err());
    assert!(vonage
        .validate_config(
            &json!({"api_key": "k", "from": "15550001111", "application_id": "app"}),
            &json!({"private_key": TEST_PRIVATE_KEY}),
        )
        .is_ok());
    assert!(vonage
        .validate_config(
            &json!({"api_key": "k", "from": "15550001111", "application_id": "app"}),
            &json!({"private_key": "not-a-key"}),
        )
        .is_err());
    assert!(vonage
        .validate_config(
            &json!({"api_key": "k", "from": "15550001111", "application_id": "app"}),
            &json!({"api_secret": "s", "private_key": "not-a-key"}),
        )
        .is_err());
    assert!(vonage
        .validate_config(
            &json!({"api_key": "k", "from": "15550001111", "application_id": "app"}),
            &json!({"api_secret": "s", "private_key": TEST_PRIVATE_KEY}),
        )
        .is_ok());
    assert!(vonage
        .validate_config(&json!("not-an-object"), &json!({}))
        .is_err());

    let plivo = PlivoAdapter;
    let plivo_public = json!({"auth_id": "MA123", "src": "15550001111"});
    let plivo_creds = json!({"auth_token": "tok"});
    assert!(plivo.validate_config(&plivo_public, &plivo_creds).is_ok());
    assert!(plivo
        .validate_config(&json!({"src": "1555"}), &plivo_creds)
        .is_err());
    assert!(plivo.validate_config(&plivo_public, &json!({})).is_err());
    assert!(plivo
        .validate_config(&json!({"auth_id": "MA123"}), &plivo_creds)
        .is_err());
    assert!(plivo
        .validate_config(&json!("not-an-object"), &plivo_creds)
        .is_err());

    let vonage_creds = json!({"api_secret": "s"});
    let mut vonage_ctx = context(&client, "vonage", &vonage_creds, &vonage_public);
    assert_eq!(
        vonage.refresh_credentials(&mut vonage_ctx).await.unwrap(),
        None
    );
    let mut plivo_ctx = context(&client, "plivo", &plivo_creds, &plivo_public);
    assert_eq!(
        plivo.refresh_credentials(&mut plivo_ctx).await.unwrap(),
        None
    );

    let missing_callback_secret = context(&client, "vonage", &vonage_creds, &vonage_public);
    let err = vonage
        .verify_callback(&missing_callback_secret, &RawCallback::default())
        .await
        .unwrap_err();
    assert!(matches!(err, ProviderError::Config(_)));
}
