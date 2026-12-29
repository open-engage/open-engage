//! Wire-level integration tests for the Meta and TikTok adapters.
//!
//! Each scenario runs against a local mock HTTP server on 127.0.0.1 and
//! asserts the exact requests the adapter puts on the wire. Adapters read
//! their base URL from process env vars, so every scenario runs sequentially
//! inside one test function (never concurrently).

use std::error::Error;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use open_engage_connectors::providers::common::{
    md5_hex, sha256_hex, AudienceBatch, AudienceOp, EventBatch, EventItem, ProviderError,
    UserIdentifiers,
};
use open_engage_connectors::providers::{meta, tiktok};
use serde_json::{json, Value};

type BoxError = Box<dyn Error>;

const META_TOKEN: &str = "meta_tok_secret_abc123";
const TT_TOKEN: &str = "tt_tok_secret_xyz789";
const META_ENV: &str = "OPENENGAGE_META_BASE_URL";
const TT_ENV: &str = "OPENENGAGE_TIKTOK_BASE_URL";

// ---------------------------------------------------------------------------
// Mock HTTP server (std threads, no tokio networking)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct RecordedRequest {
    method: String,
    target: String,
    headers: Vec<(String, String)>,
    body: String,
}

impl RecordedRequest {
    fn path(&self) -> &str {
        self.target.split('?').next().unwrap_or("")
    }

    fn header(&self, name: &str) -> Option<String> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.clone())
    }
}

#[derive(Debug, Clone)]
struct MockResponse {
    status: u16,
    content_type: String,
    body: String,
    extra_headers: Vec<(String, String)>,
}

impl MockResponse {
    fn json(status: u16, body: &str) -> Self {
        MockResponse {
            status,
            content_type: "application/json".to_string(),
            body: body.to_string(),
            extra_headers: Vec::new(),
        }
    }

    fn with_header(mut self, name: &str, value: &str) -> Self {
        self.extra_headers
            .push((name.to_string(), value.to_string()));
        self
    }
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || haystack.len() < needle.len() {
        return None;
    }
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn parse_content_length(header_bytes: &[u8]) -> usize {
    let text = String::from_utf8_lossy(header_bytes);
    for line in text.lines().skip(1) {
        if let Some((name, value)) = line.split_once(':') {
            if name.trim().eq_ignore_ascii_case("content-length") {
                return value.trim().parse::<usize>().unwrap_or(0);
            }
        }
    }
    0
}

fn read_request(stream: &mut TcpStream) -> Option<RecordedRequest> {
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let mut buf: Vec<u8> = Vec::new();
    let mut chunk = [0u8; 8192];
    let mut header_end: Option<usize> = None;
    let mut content_length: usize = 0;
    loop {
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                buf.extend_from_slice(&chunk[..n]);
                if header_end.is_none() {
                    if let Some(pos) = find_subslice(&buf, b"\r\n\r\n") {
                        content_length = parse_content_length(&buf[..pos]);
                        header_end = Some(pos);
                    }
                }
                if let Some(pos) = header_end {
                    if buf.len() >= pos + 4 + content_length {
                        break;
                    }
                }
                if buf.len() > 16 * 1024 * 1024 {
                    break;
                }
            }
            Err(_) => break,
        }
    }
    if buf.is_empty() {
        return None;
    }
    let pos = match header_end {
        Some(p) => p,
        None => find_subslice(&buf, b"\r\n\r\n").unwrap_or(buf.len()),
    };
    let header_text = String::from_utf8_lossy(&buf[..pos]).to_string();
    let mut lines = header_text.lines();
    let first_line = lines.next().unwrap_or("");
    let mut parts = first_line.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let target = parts.next().unwrap_or("").to_string();
    let mut headers: Vec<(String, String)> = Vec::new();
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            headers.push((name.trim().to_lowercase(), value.trim().to_string()));
        }
    }
    let body: String = if pos + 4 <= buf.len() {
        let end = (pos + 4 + content_length).min(buf.len());
        String::from_utf8_lossy(&buf[pos + 4..end]).to_string()
    } else {
        String::new()
    };
    Some(RecordedRequest {
        method,
        target,
        headers,
        body,
    })
}

fn write_response(stream: &mut TcpStream, resp: &MockResponse) {
    let reason = match resp.status {
        200 => "OK",
        400 => "Bad Request",
        401 => "Unauthorized",
        404 => "Not Found",
        429 => "Too Many Requests",
        _ => "Error",
    };
    let mut head = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: {}\r\n",
        resp.status, reason, resp.content_type
    );
    for (name, value) in &resp.extra_headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str(&format!(
        "Content-Length: {}\r\nConnection: close\r\n\r\n",
        resp.body.len()
    ));
    let _ = stream.write_all(head.as_bytes());
    let _ = stream.write_all(resp.body.as_bytes());
    let _ = stream.flush();
}

struct MockServer {
    base_url: String,
    addr: std::net::SocketAddr,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
    stop: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl MockServer {
    fn start<F>(handler: F) -> Result<MockServer, BoxError>
    where
        F: Fn(&RecordedRequest) -> MockResponse + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?;
        listener.set_nonblocking(true)?;
        let base_url = format!("http://{addr}");
        let requests: Arc<Mutex<Vec<RecordedRequest>>> = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let handler: Arc<dyn Fn(&RecordedRequest) -> MockResponse + Send + Sync> =
            Arc::new(handler);
        let thread_requests = Arc::clone(&requests);
        let thread_stop = Arc::clone(&stop);
        let handle = std::thread::spawn(move || loop {
            if thread_stop.load(Ordering::SeqCst) {
                break;
            }
            match listener.accept() {
                Ok((mut stream, _)) => {
                    if thread_stop.load(Ordering::SeqCst) {
                        break;
                    }
                    if let Some(req) = read_request(&mut stream) {
                        match thread_requests.lock() {
                            Ok(mut guard) => guard.push(req.clone()),
                            Err(poisoned) => poisoned.into_inner().push(req.clone()),
                        }
                        let resp = handler(&req);
                        write_response(&mut stream, &resp);
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(_) => break,
            }
        });
        Ok(MockServer {
            base_url,
            addr,
            requests,
            stop,
            handle: Some(handle),
        })
    }

    fn requests(&self) -> Vec<RecordedRequest> {
        match self.requests.lock() {
            Ok(guard) => guard.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        }
    }

    fn clear(&self) {
        match self.requests.lock() {
            Ok(mut guard) => guard.clear(),
            Err(poisoned) => poisoned.into_inner().clear(),
        }
    }
}

impl Drop for MockServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        // Wake the non-blocking accept loop so it notices the stop flag.
        let _ = TcpStream::connect(self.addr);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

// ---------------------------------------------------------------------------
// Shared helpers
// ---------------------------------------------------------------------------

fn user(
    id: &str,
    email: Option<&str>,
    phone: Option<&str>,
    external_id: Option<&str>,
) -> UserIdentifiers {
    UserIdentifiers {
        user_id: id.to_string(),
        email: email.map(str::to_string),
        phone: phone.map(str::to_string),
        external_id: external_id.map(str::to_string),
        attributes: json!({}),
    }
}

fn fixed_time() -> Result<DateTime<Utc>, BoxError> {
    match DateTime::from_timestamp(1_700_000_000, 0) {
        Some(t) => Ok(t),
        None => Err("fixed timestamp out of range".into()),
    }
}

fn set_meta_env(url: &str) {
    std::env::set_var(META_ENV, url);
}

fn set_tt_env(url: &str) {
    std::env::set_var(TT_ENV, url);
}

fn clear_env() {
    std::env::remove_var(META_ENV);
    std::env::remove_var(TT_ENV);
}

fn req_at(reqs: &[RecordedRequest], idx: usize) -> Result<RecordedRequest, BoxError> {
    match reqs.get(idx) {
        Some(r) => Ok(r.clone()),
        None => Err(format!(
            "expected request at index {idx}, got {} requests",
            reqs.len()
        )
        .into()),
    }
}

fn all_bodies(reqs: &[RecordedRequest]) -> String {
    reqs.iter()
        .map(|r| r.body.as_str())
        .collect::<Vec<_>>()
        .join("\n")
}

fn parse_body(req: &RecordedRequest) -> Result<Value, BoxError> {
    Ok(serde_json::from_str(&req.body)?)
}

fn str_field<'a>(v: &'a Value, key: &str) -> Option<&'a str> {
    v.get(key).and_then(Value::as_str)
}

fn extract_multipart_field(body: &str, field: &str) -> Option<String> {
    let needle = format!("name=\"{field}\"");
    let start = body.find(&needle)?;
    let rest = &body[start..];
    let value_start = rest.find("\r\n\r\n")? + 4;
    let rest = &rest[value_start..];
    let end = rest.find("\r\n")?;
    Some(rest[..end].to_string())
}

fn is_32_hex(s: &str) -> bool {
    s.len() == 32 && s.chars().all(|c| c.is_ascii_hexdigit())
}

// ---------------------------------------------------------------------------
// Meta scenarios
// ---------------------------------------------------------------------------

async fn scenario_meta_audience_add(client: &reqwest::Client) -> Result<(), BoxError> {
    let server = MockServer::start(|req| {
        if req.path().contains("/aud_777/users") {
            MockResponse::json(200, "{\"success\":true}")
        } else {
            MockResponse::json(404, "{\"error\":{\"message\":\"not found\"}}")
        }
    })?;
    set_meta_env(&server.base_url);
    let batch = AudienceBatch {
        target: json!({"audience_id":"aud_777","identifier_priority":["email","phone"],"graph_api_version":"v25.0"}),
        conn_config: json!({"graph_api_version":"v25.0"}),
        credentials: json!({"access_token": META_TOKEN}),
        op: AudienceOp::Add,
        users: vec![
            user("u1", Some(" Test@Example.COM "), None, None),
            user("u2", Some("Second@Example.com"), None, None),
        ],
        session_id: None,
        estimated_total: 0,
        batch_seq: 1,
        last_batch_flag: true,
        is_first_batch: true,
    };
    let outcome = meta::send_audience(client, &batch).await?;
    assert_eq!(
        outcome.failed_count, 0,
        "meta add failures: {}",
        outcome.failure_summary
    );
    assert!(
        outcome.success_count > 0,
        "expected success_count > 0, got {}",
        outcome.success_count
    );

    let reqs = server.requests();
    assert!(!reqs.is_empty(), "meta add: no requests recorded");
    assert!(
        reqs.iter().all(|r| r.method == "POST"
            && r.target.contains("/aud_777/users")
            && r.target.contains("v25.0")
            && !r.target.contains("customaudiences")),
        "meta add targets: {:?}",
        reqs.iter().map(|r| r.target.clone()).collect::<Vec<_>>()
    );

    let first = req_at(&reqs, 0)?;
    let auth_ok = first
        .header("authorization")
        .map(|v| v.contains(META_TOKEN))
        .unwrap_or(false)
        || first.target.contains("access_token=");
    assert!(auth_ok, "meta add: auth header missing token");

    let body_json = parse_body(&first)?;
    assert_eq!(
        body_json
            .get("payload")
            .and_then(|p| p.get("schema"))
            .and_then(Value::as_str),
        Some("EMAIL_SHA256")
    );
    let rows: Vec<Value> = body_json
        .get("payload")
        .and_then(|p| p.get("data"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let flat: Vec<String> = rows
        .iter()
        .filter_map(Value::as_array)
        .flat_map(|arr| arr.iter())
        .filter_map(Value::as_str)
        .map(str::to_string)
        .collect();
    assert!(
        flat.contains(&sha256_hex("test@example.com")),
        "meta add: hashed email missing from payload data {flat:?}"
    );
    assert!(flat.contains(&sha256_hex("second@example.com")));

    let joined = all_bodies(&reqs);
    assert!(
        !joined.contains("Test@Example.COM"),
        "plaintext email leaked on the wire"
    );
    assert!(
        !joined.contains("test@example.com"),
        "normalized plaintext email leaked on the wire"
    );

    assert!(
        !outcome.request_preview.to_string().contains(META_TOKEN),
        "token in request_preview"
    );
    assert!(
        !outcome.response_preview.to_string().contains(META_TOKEN),
        "token in response_preview"
    );

    clear_env();
    Ok(())
}

async fn scenario_meta_audience_remove_replace(client: &reqwest::Client) -> Result<(), BoxError> {
    // Remove -> DELETE /{aud}/users with payload only.
    let server = MockServer::start(|req| {
        if req.path().contains("/aud_777/users") {
            MockResponse::json(200, "{\"success\":true}")
        } else {
            MockResponse::json(404, "{\"error\":{\"message\":\"not found\"}}")
        }
    })?;
    set_meta_env(&server.base_url);
    let batch = AudienceBatch {
        target: json!({"audience_id":"aud_777","identifier_priority":["email"],"graph_api_version":"v25.0"}),
        conn_config: json!({"graph_api_version":"v25.0"}),
        credentials: json!({"access_token": META_TOKEN}),
        op: AudienceOp::Remove,
        users: vec![user("u1", Some("remove@example.com"), None, None)],
        session_id: None,
        estimated_total: 0,
        batch_seq: 1,
        last_batch_flag: true,
        is_first_batch: false,
    };
    let outcome = meta::send_audience(client, &batch).await?;
    assert_eq!(
        outcome.failed_count, 0,
        "meta remove failures: {}",
        outcome.failure_summary
    );
    assert!(outcome.success_count > 0);
    let reqs = server.requests();
    let first = req_at(&reqs, 0)?;
    assert_eq!(first.method, "DELETE", "meta remove must use DELETE");
    assert!(
        first.target.contains("/aud_777/users"),
        "meta remove target: {}",
        first.target
    );
    let body_json = parse_body(&first)?;
    assert_eq!(
        body_json
            .get("payload")
            .and_then(|p| p.get("schema"))
            .and_then(Value::as_str),
        Some("EMAIL_SHA256")
    );
    clear_env();

    // Replace -> POST /{aud}/usersreplace with session + payload.
    let server = MockServer::start(|req| {
        if req.path().contains("/aud_777/usersreplace") {
            MockResponse::json(200, "{\"success\":true}")
        } else {
            MockResponse::json(404, "{\"error\":{\"message\":\"not found\"}}")
        }
    })?;
    set_meta_env(&server.base_url);
    let batch = AudienceBatch {
        target: json!({"audience_id":"aud_777","identifier_priority":["email"],"graph_api_version":"v25.0"}),
        conn_config: json!({"graph_api_version":"v25.0"}),
        credentials: json!({"access_token": META_TOKEN}),
        op: AudienceOp::Replace,
        users: vec![user("u1", Some("replace@example.com"), None, None)],
        session_id: None,
        estimated_total: 0,
        batch_seq: 1,
        last_batch_flag: true,
        is_first_batch: true,
    };
    let outcome = meta::send_audience(client, &batch).await?;
    assert_eq!(
        outcome.failed_count, 0,
        "meta replace failures: {}",
        outcome.failure_summary
    );
    assert!(outcome.success_count > 0);
    let reqs = server.requests();
    let first = req_at(&reqs, 0)?;
    assert_eq!(first.method, "POST", "meta replace must use POST");
    assert!(
        first.target.contains("/aud_777/usersreplace"),
        "meta replace target: {}",
        first.target
    );
    let body_json = parse_body(&first)?;
    assert!(
        body_json.get("session").is_some(),
        "meta replace body must carry session"
    );
    assert!(
        body_json.get("payload").is_some(),
        "meta replace body must carry payload"
    );
    clear_env();
    Ok(())
}

async fn scenario_meta_audience_autocreate(client: &reqwest::Client) -> Result<(), BoxError> {
    let server = MockServer::start(|req| {
        let path = req.path();
        if path.contains("/act_55/customaudiences") {
            MockResponse::json(200, "{\"id\":\"aud_new_999\"}")
        } else if path.contains("/aud_new_999/users") {
            MockResponse::json(200, "{\"success\":true}")
        } else {
            MockResponse::json(404, "{\"error\":{\"message\":\"not found\"}}")
        }
    })?;
    set_meta_env(&server.base_url);
    let batch = AudienceBatch {
        target: json!({"ad_account_id":"act_55","audience_name":"My OE Audience"}),
        conn_config: json!({"graph_api_version":"v25.0"}),
        credentials: json!({"access_token": META_TOKEN}),
        op: AudienceOp::Add,
        users: vec![user("u1", Some("newaud@example.com"), None, None)],
        session_id: None,
        estimated_total: 0,
        batch_seq: 1,
        last_batch_flag: true,
        is_first_batch: true,
    };
    let outcome = meta::send_audience(client, &batch).await?;
    assert_eq!(
        outcome.failed_count, 0,
        "meta autocreate failures: {}",
        outcome.failure_summary
    );
    assert!(outcome.success_count > 0);
    assert_eq!(
        str_field(&outcome.target_updates, "audience_id"),
        Some("aud_new_999"),
        "target_updates: {}",
        outcome.target_updates
    );
    let reqs = server.requests();
    assert_eq!(
        reqs.len(),
        2,
        "expected create + upload requests, got {:?}",
        reqs.iter().map(|r| r.target.clone()).collect::<Vec<_>>()
    );
    let create = req_at(&reqs, 0)?;
    assert_eq!(create.method, "POST");
    assert!(
        create.target.contains("/act_55/customaudiences"),
        "create target: {}",
        create.target
    );
    let upload = req_at(&reqs, 1)?;
    assert!(
        upload.target.contains("/aud_new_999/users"),
        "upload target: {}",
        upload.target
    );
    clear_env();
    Ok(())
}

async fn scenario_meta_capi(client: &reqwest::Client) -> Result<(), BoxError> {
    let server = MockServer::start(|req| {
        if req.path().contains("/px_123/events") {
            MockResponse::json(200, "{\"events_received\":1,\"fbtrace_id\":\"trace_1\"}")
        } else {
            MockResponse::json(404, "{\"error\":{\"message\":\"not found\"}}")
        }
    })?;
    set_meta_env(&server.base_url);
    let ev = EventItem {
        event_id: "evt_dedupe_1".to_string(),
        event_name: "Purchase".to_string(),
        occurred_at: fixed_time()?,
        user: Some(user("u9", Some("Buyer@Example.com"), None, None)),
        properties: json!({"amount": 42.5, "email": "Buyer@Example.com", "currency": "USD"}),
        event_source_url: None,
        ip_address: None,
        user_agent: None,
        extra: json!({}),
    };
    let batch = EventBatch {
        target: json!({
            "pixel_id":"px_123",
            "test_event_code":"TEST99",
            "event_mappings":{"order_completed":"Purchase"},
            "param_mapping":{"amount":"value"},
            "action_source":"website"
        }),
        conn_config: json!({"graph_api_version":"v25.0"}),
        credentials: json!({"access_token": META_TOKEN}),
        events: vec![ev],
    };
    let outcome = meta::send_events(client, &batch).await?;
    assert_eq!(
        outcome.failed_count, 0,
        "meta capi failures: {}",
        outcome.failure_summary
    );
    assert_eq!(outcome.success_count, 1);

    let reqs = server.requests();
    assert_eq!(reqs.len(), 1, "expected exactly one capi POST");
    let first = req_at(&reqs, 0)?;
    assert_eq!(first.method, "POST");
    assert!(
        first.target.contains("/px_123/events"),
        "capi target: {}",
        first.target
    );

    let body_json = parse_body(&first)?;
    assert_eq!(str_field(&body_json, "test_event_code"), Some("TEST99"));
    let data: Vec<Value> = body_json
        .get("data")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    assert_eq!(data.len(), 1, "capi data must hold one event");
    let d0 = match data.first() {
        Some(v) => v.clone(),
        None => return Err("capi data empty".into()),
    };
    assert_eq!(str_field(&d0, "event_name"), Some("Purchase"));
    assert_eq!(str_field(&d0, "event_id"), Some("evt_dedupe_1"));
    let event_time = d0.get("event_time").cloned().unwrap_or(Value::Null);
    assert!(
        event_time.is_number(),
        "event_time must be a number, got {event_time}"
    );
    assert_eq!(event_time.as_i64(), Some(1_700_000_000));
    assert_eq!(str_field(&d0, "action_source"), Some("website"));

    let em: Vec<String> = d0
        .get("user_data")
        .and_then(|u| u.get("em"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
        .iter()
        .filter_map(Value::as_str)
        .map(str::to_string)
        .collect();
    assert!(
        em.contains(&sha256_hex("buyer@example.com")),
        "user_data.em must contain buyer hash, got {em:?}"
    );

    let custom = d0.get("custom_data").cloned().unwrap_or(Value::Null);
    assert_eq!(
        custom.get("value").and_then(Value::as_f64),
        Some(42.5),
        "custom_data.value mapping failed: {custom}"
    );
    assert!(
        custom.get("email").is_none(),
        "custom_data must scrub email: {custom}"
    );

    assert!(
        !first.body.contains("Buyer@Example.com"),
        "raw buyer email leaked in capi body"
    );
    assert!(
        !first.body.contains("buyer@example.com"),
        "normalized buyer email leaked in capi body"
    );

    assert!(
        !outcome.request_preview.to_string().contains(META_TOKEN),
        "token in request_preview"
    );
    assert!(
        !outcome.response_preview.to_string().contains(META_TOKEN),
        "token in response_preview"
    );

    clear_env();
    Ok(())
}

async fn scenario_meta_errors(client: &reqwest::Client) -> Result<(), BoxError> {
    let creds = json!({"access_token": META_TOKEN});

    // HTTP 400 + OAuthException/code 190 -> auth_invalid.
    let server = MockServer::start(|_req| {
        MockResponse::json(
            400,
            "{\"error\":{\"message\":\"Invalid OAuth access token - expired\",\"type\":\"OAuthException\",\"code\":190}}",
        )
    })?;
    set_meta_env(&server.base_url);
    match meta::test_connection(client, &json!({}), &creds).await {
        Ok(_) => return Err("meta auth error: expected Err, got Ok".into()),
        Err(e) => {
            assert!(e.is_auth_invalid(), "expected auth_invalid, got {e:?}");
            assert!(!e.to_string().contains(META_TOKEN), "token in error string");
        }
    }
    clear_env();

    // HTTP 429 + Retry-After -> Retryable.
    let server = MockServer::start(|_req| {
        MockResponse::json(
            429,
            "{\"error\":{\"code\":17,\"message\":\"User request limit reached\"}}",
        )
        .with_header("Retry-After", "2")
    })?;
    set_meta_env(&server.base_url);
    match meta::test_connection(client, &json!({}), &creds).await {
        Ok(_) => return Err("meta 429: expected Err, got Ok".into()),
        Err(e) => {
            assert!(
                matches!(e, ProviderError::Retryable { .. }),
                "expected Retryable, got {e:?}"
            );
            assert_eq!(e.retry_after_secs(), Some(2));
            assert!(!e.to_string().contains(META_TOKEN), "token in error string");
        }
    }
    clear_env();
    Ok(())
}

async fn scenario_meta_nondestructive(client: &reqwest::Client) -> Result<(), BoxError> {
    let server = MockServer::start(|req| {
        let path = req.path();
        if path.contains("/px_123") {
            MockResponse::json(200, "{\"id\":\"px_123\",\"name\":\"Test\"}")
        } else if path.contains("/aud_777") {
            MockResponse::json(
                200,
                "{\"id\":\"aud_777\",\"name\":\"Test\",\"approximate_count_lower_bound\":123}",
            )
        } else {
            MockResponse::json(200, "{\"id\":\"me_1\",\"name\":\"Test\"}")
        }
    })?;
    set_meta_env(&server.base_url);
    let creds = json!({"access_token": META_TOKEN});

    let conn = meta::test_connection(client, &json!({}), &creds).await?;
    assert!(conn.ok, "meta test_connection not ok: {}", conn.detail);
    assert!(
        conn.detail.contains("Test"),
        "meta test_connection detail: {}",
        conn.detail
    );
    let reqs = server.requests();
    assert!(!reqs.is_empty());
    assert!(
        reqs.iter().all(|r| r.method == "GET"),
        "meta test_connection must be GET-only: {:?}",
        reqs.iter().map(|r| r.method.clone()).collect::<Vec<_>>()
    );
    server.clear();

    let aud = meta::test_target(
        client,
        &json!({"audience_id":"aud_777"}),
        &json!({"graph_api_version":"v25.0"}),
        &creds,
    )
    .await?;
    assert!(aud.ok, "meta test_target(audience) not ok: {}", aud.detail);
    assert!(
        aud.detail.contains("Test"),
        "meta test_target(audience) detail: {}",
        aud.detail
    );
    let reqs = server.requests();
    assert!(!reqs.is_empty());
    assert!(
        reqs.iter().all(|r| r.method == "GET"),
        "meta test_target(audience) must be GET-only"
    );
    server.clear();

    let pix = meta::test_target(
        client,
        &json!({"pixel_id":"px_123"}),
        &json!({"graph_api_version":"v25.0"}),
        &creds,
    )
    .await?;
    assert!(pix.ok, "meta test_target(pixel) not ok: {}", pix.detail);
    let reqs = server.requests();
    assert!(!reqs.is_empty());
    assert!(
        reqs.iter().all(|r| r.method == "GET"),
        "meta test_target(pixel) must be GET-only"
    );

    clear_env();
    Ok(())
}

// ---------------------------------------------------------------------------
// TikTok scenarios
// ---------------------------------------------------------------------------

fn tiktok_dmp_server() -> Result<MockServer, BoxError> {
    MockServer::start(|req| {
        let path = req.path();
        if path.contains("/dmp/custom_audience/file/upload/") {
            MockResponse::json(
                200,
                "{\"code\":0,\"message\":\"OK\",\"data\":{\"file_path\":\"fp_path_1\"}}",
            )
        } else if path.contains("/dmp/custom_audience/update/") {
            MockResponse::json(200, "{\"code\":0,\"message\":\"OK\",\"data\":{}}")
        } else if path.contains("/dmp/custom_audience/create/") {
            MockResponse::json(
                200,
                "{\"code\":0,\"data\":{\"audience_id\":\"ca_new_555\"}}",
            )
        } else {
            MockResponse::json(404, "{\"code\":40400,\"message\":\"unknown path\"}")
        }
    })
}

async fn scenario_tiktok_nondestructive(client: &reqwest::Client) -> Result<(), BoxError> {
    let server = MockServer::start(|req| {
        let path = req.path();
        if path.contains("advertiser/info") {
            MockResponse::json(
                200,
                "{\"code\":0,\"message\":\"OK\",\"data\":{\"list\":[{\"advertiser_id\":\"7291840012\",\"name\":\"Acme Ads\"}]}}",
            )
        } else if path.contains("custom_audience/get") {
            MockResponse::json(
                200,
                "{\"code\":0,\"data\":{\"list\":[{\"audience_id\":\"ca_1\",\"custom_audience_name\":\"VIP\",\"name\":\"VIP\"}]}}",
            )
        } else {
            MockResponse::json(404, "{\"code\":40400,\"message\":\"unknown path\"}")
        }
    })?;
    set_tt_env(&server.base_url);
    let creds = json!({"access_token": TT_TOKEN});
    let conn_config = json!({"advertiser_id":"7291840012"});

    let conn = tiktok::test_connection(client, &conn_config, &creds).await?;
    assert!(conn.ok, "tiktok test_connection not ok: {}", conn.detail);
    assert!(
        conn.detail.contains("7291840012"),
        "detail: {}",
        conn.detail
    );
    assert!(conn.detail.contains("Acme Ads"), "detail: {}", conn.detail);
    let reqs = server.requests();
    assert!(!reqs.is_empty());
    assert!(
        reqs.iter().all(|r| r.method == "GET"),
        "tiktok test_connection must be GET-only"
    );
    assert!(
        reqs.iter()
            .all(|r| r.header("access-token").as_deref() == Some(TT_TOKEN)),
        "every request must carry Access-Token"
    );
    assert!(
        reqs.iter().all(|r| r.header("authorization").is_none()),
        "tiktok must not send an Authorization Bearer header"
    );
    server.clear();

    let aud = tiktok::test_target(
        client,
        &json!({"audience_id":"ca_1","advertiser_id":"7291840012"}),
        &conn_config,
        &creds,
    )
    .await?;
    assert!(
        aud.ok,
        "tiktok test_target(audience) not ok: {}",
        aud.detail
    );
    assert_eq!(aud.provider_ref.as_deref(), Some("ca_1"));
    assert!(aud.detail.contains("ca_1"), "detail: {}", aud.detail);
    let reqs = server.requests();
    assert!(!reqs.is_empty());
    assert!(
        reqs.iter().all(|r| r.method == "GET"),
        "tiktok test_target(audience) must be GET-only"
    );
    assert!(
        reqs.iter()
            .all(|r| r.header("access-token").as_deref() == Some(TT_TOKEN)),
        "every request must carry Access-Token"
    );
    assert!(
        reqs.iter().all(|r| r.header("authorization").is_none()),
        "tiktok must not send an Authorization Bearer header"
    );

    clear_env();
    Ok(())
}

async fn scenario_tiktok_audience_update(client: &reqwest::Client) -> Result<(), BoxError> {
    let creds = json!({"access_token": TT_TOKEN});
    let target =
        json!({"audience_id":"ca_99","advertiser_id":"7291840012","calculate_type":"EMAIL_SHA256"});

    // Add (APPEND): one valid email + one user without an identifier (skip path).
    let server = tiktok_dmp_server()?;
    set_tt_env(&server.base_url);
    let batch = AudienceBatch {
        target: target.clone(),
        conn_config: json!({}),
        credentials: creds.clone(),
        op: AudienceOp::Add,
        users: vec![
            user("u1", Some("Alice@Example.com"), None, None),
            user("u2", None, None, None),
        ],
        session_id: None,
        estimated_total: 0,
        batch_seq: 1,
        last_batch_flag: true,
        is_first_batch: true,
    };
    let outcome = tiktok::send_audience(client, &batch).await?;
    assert_eq!(outcome.item_count, 2);
    assert_eq!(
        outcome.success_count, 1,
        "one submitted hash expected, failures: {}",
        outcome.failure_summary
    );
    assert_eq!(outcome.failed_count, 1, "one skipped user expected");

    let reqs = server.requests();
    assert_eq!(
        reqs.len(),
        2,
        "expected upload + update, got {:?}",
        reqs.iter().map(|r| r.target.clone()).collect::<Vec<_>>()
    );

    let upload = req_at(&reqs, 0)?;
    assert_eq!(upload.method, "POST");
    assert!(
        upload
            .target
            .contains("/v1.3/dmp/custom_audience/file/upload/"),
        "upload target: {}",
        upload.target
    );
    assert_eq!(upload.header("access-token").as_deref(), Some(TT_TOKEN));
    let ct = upload.header("content-type").unwrap_or_default();
    assert!(
        ct.starts_with("multipart/form-data; boundary="),
        "upload content-type: {ct}"
    );
    assert!(
        upload.body.contains("7291840012"),
        "advertiser_id missing from multipart body"
    );
    assert!(
        upload.body.contains("EMAIL_SHA256"),
        "calculate_type missing from multipart body"
    );
    let alice_hash = sha256_hex("alice@example.com");
    assert!(
        upload.body.contains(&alice_hash),
        "hashed alice email missing from multipart body"
    );
    assert!(
        !upload.body.contains("Alice@Example.com"),
        "plaintext email leaked in multipart body"
    );
    assert!(
        !upload.body.contains("alice@example.com"),
        "normalized plaintext leaked in multipart body"
    );
    let sig = match extract_multipart_field(&upload.body, "file_signature") {
        Some(s) => s,
        None => return Err("file_signature field missing from multipart body".into()),
    };
    assert!(
        is_32_hex(&sig),
        "file_signature must be 32 hex chars, got {sig:?}"
    );
    assert_eq!(
        sig,
        md5_hex(format!("{alice_hash}\n").as_bytes()),
        "file_signature must be md5 of file content"
    );

    let update = req_at(&reqs, 1)?;
    assert_eq!(update.method, "POST");
    assert!(
        update.target.contains("/v1.3/dmp/custom_audience/update/"),
        "update target: {}",
        update.target
    );
    assert_eq!(update.header("access-token").as_deref(), Some(TT_TOKEN));
    let update_json = parse_body(&update)?;
    assert_eq!(str_field(&update_json, "advertiser_id"), Some("7291840012"));
    assert_eq!(str_field(&update_json, "custom_audience_id"), Some("ca_99"));
    let file_paths: Vec<String> = update_json
        .get("file_paths")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
        .iter()
        .filter_map(Value::as_str)
        .map(str::to_string)
        .collect();
    assert!(
        file_paths.contains(&"fp_path_1".to_string()),
        "file_paths: {file_paths:?}"
    );
    assert_eq!(str_field(&update_json, "action"), Some("APPEND"));

    assert!(
        !outcome.request_preview.to_string().contains(TT_TOKEN),
        "token in request_preview"
    );
    assert!(
        !outcome.response_preview.to_string().contains(TT_TOKEN),
        "token in response_preview"
    );
    clear_env();

    // Remove -> action REMOVE.
    let server = tiktok_dmp_server()?;
    set_tt_env(&server.base_url);
    let batch = AudienceBatch {
        target: target.clone(),
        conn_config: json!({}),
        credentials: creds.clone(),
        op: AudienceOp::Remove,
        users: vec![user("u1", Some("Alice@Example.com"), None, None)],
        session_id: None,
        estimated_total: 0,
        batch_seq: 1,
        last_batch_flag: true,
        is_first_batch: false,
    };
    let outcome = tiktok::send_audience(client, &batch).await?;
    assert_eq!(outcome.success_count, 1);
    let reqs = server.requests();
    assert_eq!(reqs.len(), 2);
    let update = req_at(&reqs, 1)?;
    let update_json = parse_body(&update)?;
    assert_eq!(str_field(&update_json, "action"), Some("REMOVE"));
    clear_env();

    // Replace -> action REPLACE.
    let server = tiktok_dmp_server()?;
    set_tt_env(&server.base_url);
    let batch = AudienceBatch {
        target,
        conn_config: json!({}),
        credentials: creds,
        op: AudienceOp::Replace,
        users: vec![user("u1", Some("Alice@Example.com"), None, None)],
        session_id: None,
        estimated_total: 0,
        batch_seq: 1,
        last_batch_flag: true,
        is_first_batch: true,
    };
    let outcome = tiktok::send_audience(client, &batch).await?;
    assert_eq!(outcome.success_count, 1);
    let reqs = server.requests();
    assert_eq!(reqs.len(), 2);
    let update = req_at(&reqs, 1)?;
    let update_json = parse_body(&update)?;
    assert_eq!(str_field(&update_json, "action"), Some("REPLACE"));
    clear_env();
    Ok(())
}

async fn scenario_tiktok_audience_create(client: &reqwest::Client) -> Result<(), BoxError> {
    let server = tiktok_dmp_server()?;
    set_tt_env(&server.base_url);
    let batch = AudienceBatch {
        target: json!({"advertiser_id":"7291840012","audience_name":"My TikTok Audience","calculate_type":"EMAIL_SHA256"}),
        conn_config: json!({}),
        credentials: json!({"access_token": TT_TOKEN}),
        op: AudienceOp::Add,
        users: vec![
            user("u1", Some("bob@example.com"), None, None),
            user("u2", Some("carol@example.com"), None, None),
        ],
        session_id: None,
        estimated_total: 0,
        batch_seq: 1,
        last_batch_flag: true,
        is_first_batch: true,
    };
    let outcome = tiktok::send_audience(client, &batch).await?;
    assert_eq!(
        outcome.success_count, 2,
        "failures: {}",
        outcome.failure_summary
    );
    assert_eq!(outcome.failed_count, 0);
    assert_eq!(
        str_field(&outcome.target_updates, "audience_id"),
        Some("ca_new_555"),
        "target_updates: {}",
        outcome.target_updates
    );
    let reqs = server.requests();
    assert_eq!(reqs.len(), 2, "expected upload + create");
    let create = req_at(&reqs, 1)?;
    assert_eq!(create.method, "POST");
    assert!(
        create.target.contains("/dmp/custom_audience/create/"),
        "create target: {}",
        create.target
    );
    let create_json = parse_body(&create)?;
    assert_eq!(
        str_field(&create_json, "custom_audience_name"),
        Some("My TikTok Audience")
    );
    assert_eq!(
        str_field(&create_json, "calculate_type"),
        Some("EMAIL_SHA256")
    );
    assert_eq!(str_field(&create_json, "advertiser_id"), Some("7291840012"));
    let file_paths: Vec<String> = create_json
        .get("file_paths")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
        .iter()
        .filter_map(Value::as_str)
        .map(str::to_string)
        .collect();
    assert!(
        file_paths.contains(&"fp_path_1".to_string()),
        "file_paths: {file_paths:?}"
    );
    clear_env();
    Ok(())
}

async fn scenario_tiktok_errors(client: &reqwest::Client) -> Result<(), BoxError> {
    let creds = json!({"access_token": TT_TOKEN});
    let conn_config = json!({"advertiser_id":"7291840012"});

    // code 40105 on HTTP 200 -> auth_invalid.
    let server = MockServer::start(|_req| {
        MockResponse::json(200, "{\"code\":40105,\"message\":\"Invalid access token\"}")
    })?;
    set_tt_env(&server.base_url);
    match tiktok::test_connection(client, &conn_config, &creds).await {
        Ok(_) => return Err("tiktok 40105: expected Err, got Ok".into()),
        Err(e) => {
            assert!(e.is_auth_invalid(), "expected auth_invalid, got {e:?}");
            assert!(!e.to_string().contains(TT_TOKEN), "token in error string");
        }
    }
    clear_env();

    // code 40100 on HTTP 200 -> Retryable.
    let server = MockServer::start(|_req| {
        MockResponse::json(200, "{\"code\":40100,\"message\":\"Too many requests\"}")
    })?;
    set_tt_env(&server.base_url);
    match tiktok::test_connection(client, &conn_config, &creds).await {
        Ok(_) => return Err("tiktok 40100: expected Err, got Ok".into()),
        Err(e) => {
            assert!(
                matches!(e, ProviderError::Retryable { .. }),
                "expected Retryable, got {e:?}"
            );
            assert!(!e.is_auth_invalid());
            assert!(!e.to_string().contains(TT_TOKEN), "token in error string");
        }
    }
    clear_env();

    // Minimum-size failure on the update call -> non-auth Permanent mentioning 1,000.
    let server = MockServer::start(|req| {
        let path = req.path();
        if path.contains("/dmp/custom_audience/file/upload/") {
            MockResponse::json(
                200,
                "{\"code\":0,\"message\":\"OK\",\"data\":{\"file_path\":\"fp_x\"}}",
            )
        } else if path.contains("/dmp/custom_audience/update/") {
            MockResponse::json(
                200,
                "{\"code\":40000,\"message\":\"audience size must be larger than 1,000\"}",
            )
        } else {
            MockResponse::json(404, "{\"code\":40400,\"message\":\"unknown path\"}")
        }
    })?;
    set_tt_env(&server.base_url);
    let batch = AudienceBatch {
        target: json!({"audience_id":"ca_99","advertiser_id":"7291840012","calculate_type":"EMAIL_SHA256"}),
        conn_config: json!({}),
        credentials: creds,
        op: AudienceOp::Add,
        users: vec![user("u1", Some("alice@example.com"), None, None)],
        session_id: None,
        estimated_total: 0,
        batch_seq: 1,
        last_batch_flag: true,
        is_first_batch: true,
    };
    match tiktok::send_audience(client, &batch).await {
        Ok(_) => return Err("tiktok min-size: expected Err, got Ok".into()),
        Err(e) => {
            assert!(
                !e.is_auth_invalid(),
                "min-size must not be auth_invalid, got {e:?}"
            );
            assert!(
                matches!(e, ProviderError::Permanent { .. }),
                "expected Permanent, got {e:?}"
            );
            assert!(
                e.to_string().contains("1,000"),
                "error must mention 1,000: {e}"
            );
            assert!(!e.to_string().contains(TT_TOKEN), "token in error string");
        }
    }
    clear_env();
    Ok(())
}

async fn scenario_tiktok_events(client: &reqwest::Client) -> Result<(), BoxError> {
    let server = MockServer::start(|req| {
        if req.path().contains("/v1.3/pixel/track/") {
            MockResponse::json(
                200,
                "{\"code\":0,\"message\":\"OK\",\"request_id\":\"req_tt_1\",\"data\":{}}",
            )
        } else {
            MockResponse::json(404, "{\"code\":40400,\"message\":\"unknown path\"}")
        }
    })?;
    set_tt_env(&server.base_url);
    let t = fixed_time()?;
    let ev1 = EventItem {
        event_id: "tt_evt_1".to_string(),
        event_name: "Purchase".to_string(),
        occurred_at: t,
        user: Some(user(
            "u1",
            Some("BuyerTT@Example.com"),
            Some("+1 555 010 2030"),
            None,
        )),
        properties: json!({"value": 10, "currency": "USD", "email": "raw@example.com"}),
        event_source_url: None,
        ip_address: None,
        user_agent: None,
        extra: json!({}),
    };
    let ev2 = EventItem {
        event_id: "tt_evt_2".to_string(),
        event_name: "CompletePayment".to_string(),
        occurred_at: t,
        user: Some(user("u2", Some("SecondTT@Example.com"), None, None)),
        properties: json!({"value": 20, "currency": "USD", "email": "raw@example.com"}),
        event_source_url: None,
        ip_address: None,
        user_agent: None,
        extra: json!({}),
    };
    let batch = EventBatch {
        target: json!({"pixel_code":"PIXEL_C123"}),
        conn_config: json!({}),
        credentials: json!({"access_token": TT_TOKEN}),
        events: vec![ev1, ev2],
    };
    let outcome = tiktok::send_events(client, &batch).await?;
    assert_eq!(
        outcome.success_count, 2,
        "failures: {}",
        outcome.failure_summary
    );
    assert_eq!(outcome.failed_count, 0);

    let reqs = server.requests();
    assert_eq!(
        reqs.len(),
        2,
        "expected one POST per event, got {:?}",
        reqs.iter().map(|r| r.target.clone()).collect::<Vec<_>>()
    );
    let expected_events = ["Purchase", "CompletePayment"];
    let expected_ids = ["tt_evt_1", "tt_evt_2"];
    let expected_emails = ["buyertt@example.com", "secondtt@example.com"];
    let expected_values: Vec<i64> = vec![10, 20];
    for (idx, req) in reqs.iter().enumerate() {
        assert_eq!(req.method, "POST");
        assert!(
            req.target.contains("/v1.3/pixel/track/"),
            "track target: {}",
            req.target
        );
        assert_eq!(req.header("access-token").as_deref(), Some(TT_TOKEN));
        let body = parse_body(req)?;
        assert!(
            body.is_object(),
            "event body must be a JSON object, got {body}"
        );
        assert!(
            body.get("data").is_none(),
            "event body must not be wrapped in data: {body}"
        );
        assert_eq!(str_field(&body, "pixel_code"), Some("PIXEL_C123"));
        assert_eq!(str_field(&body, "event"), Some(expected_events[idx]));
        assert_eq!(str_field(&body, "event_id"), Some(expected_ids[idx]));
        let ts = str_field(&body, "timestamp").unwrap_or_default();
        assert!(
            !ts.is_empty() && ts.contains('T'),
            "timestamp must be non-empty ISO, got {ts:?}"
        );
        let email_hash = body
            .get("context")
            .and_then(|c| c.get("user"))
            .and_then(|u| u.get("email"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        assert_eq!(
            email_hash,
            sha256_hex(expected_emails[idx]),
            "context.user.email must be the sha256 of the normalized email"
        );
        assert_eq!(
            body.get("properties")
                .and_then(|p| p.get("value"))
                .and_then(Value::as_i64),
            Some(expected_values[idx]),
            "properties.value missing"
        );
        assert!(
            !req.body.contains("raw@example.com"),
            "raw properties email leaked on the wire"
        );
        assert!(
            !req.body.contains("BuyerTT@Example.com"),
            "plaintext user email leaked"
        );
        assert!(
            !req.body.contains("SecondTT@Example.com"),
            "plaintext user email leaked"
        );
    }
    // First event also carries a hashed phone number.
    let first = req_at(&reqs, 0)?;
    let first_body = parse_body(&first)?;
    let phone_hash = first_body
        .get("context")
        .and_then(|c| c.get("user"))
        .and_then(|u| u.get("phone_number"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    assert_eq!(phone_hash, sha256_hex("15550102030"));

    assert!(
        !outcome.request_preview.to_string().contains(TT_TOKEN),
        "token in request_preview"
    );
    assert!(
        !outcome.response_preview.to_string().contains(TT_TOKEN),
        "token in response_preview"
    );

    clear_env();
    Ok(())
}

// ---------------------------------------------------------------------------
// Single sequential test (env vars are process-global)
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn meta_and_tiktok_wire_tests() -> Result<(), BoxError> {
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()?;

    scenario_meta_audience_add(&client).await?;
    scenario_meta_audience_remove_replace(&client).await?;
    scenario_meta_audience_autocreate(&client).await?;
    scenario_meta_capi(&client).await?;
    scenario_meta_errors(&client).await?;
    scenario_meta_nondestructive(&client).await?;

    scenario_tiktok_nondestructive(&client).await?;
    scenario_tiktok_audience_update(&client).await?;
    scenario_tiktok_audience_create(&client).await?;
    scenario_tiktok_errors(&client).await?;
    scenario_tiktok_events(&client).await?;

    clear_env();
    Ok(())
}
