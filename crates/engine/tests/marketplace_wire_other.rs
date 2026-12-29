//! Wire-level mock-HTTP tests for Google Ads, GA4, Slack, HubSpot and
//! Mailchimp adapters. All scenarios run sequentially in one test because
//! adapters read base URLs from process-global env vars.

use std::error::Error;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine;
use open_engage_connectors::providers::common as pcommon;
use open_engage_connectors::providers::{
    ga4, google_ads, hubspot, mailchimp, slack, AudienceBatch, AudienceOp, EventBatch, EventItem,
    NotificationBatch, ProviderError, RecordBatch, RecordOp, UserIdentifiers,
};
use serde_json::{json, Value};

type BoxErr = Box<dyn Error>;

const ENV_KEYS: &[&str] = &[
    "OPENENGAGE_GOOGLE_ADS_BASE_URL",
    "OPENENGAGE_GOOGLE_ADS_DEVELOPER_TOKEN",
    "OPENENGAGE_GOOGLE_OAUTH_TOKEN_URL",
    "OPENENGAGE_GOOGLE_CLIENT_ID",
    "OPENENGAGE_GOOGLE_CLIENT_SECRET",
    "OPENENGAGE_GA4_MP_BASE_URL",
    "OPENENGAGE_SLACK_BASE_URL",
    "OPENENGAGE_HUBSPOT_BASE_URL",
    "OPENENGAGE_MAILCHIMP_BASE_URL",
];

fn cleanup_env() {
    for key in ENV_KEYS {
        std::env::remove_var(key);
    }
}

fn set_env(key: &str, value: &str) {
    std::env::set_var(key, value);
}

fn client() -> Result<reqwest::Client, BoxErr> {
    Ok(reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()?)
}

// ---------------------------------------------------------------------------
// Mock HTTP server (std TcpListener in a thread)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct RecordedRequest {
    method: String,
    target: String,
    headers: Vec<(String, String)>,
    body: String,
}

#[derive(Debug, Clone)]
struct MockResponse {
    status: u16,
    content_type: String,
    headers: Vec<(String, String)>,
    body: String,
}

impl MockResponse {
    fn json(status: u16, body: &str) -> Self {
        Self {
            status,
            content_type: "application/json".to_string(),
            headers: Vec::new(),
            body: body.to_string(),
        }
    }

    fn json_with_headers(status: u16, body: &str, headers: Vec<(String, String)>) -> Self {
        Self {
            status,
            content_type: "application/json".to_string(),
            headers,
            body: body.to_string(),
        }
    }

    fn empty(status: u16) -> Self {
        Self {
            status,
            content_type: "application/json".to_string(),
            headers: Vec::new(),
            body: String::new(),
        }
    }
}

type Handler = Arc<dyn Fn(&RecordedRequest) -> MockResponse + Send + Sync>;

struct MockServer {
    port: u16,
    base: String,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
    stop: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

fn reason_phrase(status: u16) -> &'static str {
    match status {
        200 => "OK",
        204 => "No Content",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        _ => "OK",
    }
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn parse_content_length(header_text: &str) -> usize {
    for line in header_text.lines().skip(1) {
        if let Some((name, value)) = line.split_once(':') {
            if name.trim().eq_ignore_ascii_case("content-length") {
                return value.trim().parse::<usize>().unwrap_or(0);
            }
        }
    }
    0
}

fn read_request(stream: &mut TcpStream) -> Option<RecordedRequest> {
    let mut buf: Vec<u8> = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        if let Some(header_end) = find_header_end(&buf) {
            let header_text = String::from_utf8_lossy(&buf[..header_end]).to_string();
            let content_length = parse_content_length(&header_text);
            if buf.len() >= header_end + 4 + content_length {
                break;
            }
        }
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
            Err(_) => break,
        }
    }
    let header_end = find_header_end(&buf)?;
    let header_text = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let content_length = parse_content_length(&header_text);
    let body_start = header_end + 4;
    let body_end = buf.len().min(body_start + content_length);
    let body = if body_end > body_start {
        String::from_utf8_lossy(&buf[body_start..body_end]).to_string()
    } else {
        String::new()
    };
    let mut lines = header_text.lines();
    let first = lines.next()?;
    let mut parts = first.split_whitespace();
    let method = parts.next()?.to_string();
    let target = parts.next().unwrap_or_default().to_string();
    let mut headers: Vec<(String, String)> = Vec::new();
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            headers.push((name.trim().to_lowercase(), value.trim().to_string()));
        }
    }
    Some(RecordedRequest {
        method,
        target,
        headers,
        body,
    })
}

impl MockServer {
    fn start(handler: Handler) -> Result<Self, BoxErr> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let port = listener.local_addr()?.port();
        listener.set_nonblocking(true)?;
        let requests: Arc<Mutex<Vec<RecordedRequest>>> = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let thread_requests = Arc::clone(&requests);
        let thread_stop = Arc::clone(&stop);
        let handle = std::thread::spawn(move || {
            while !thread_stop.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                        let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
                        if let Some(req) = read_request(&mut stream) {
                            match thread_requests.lock() {
                                Ok(mut guard) => guard.push(req.clone()),
                                Err(poisoned) => poisoned.into_inner().push(req.clone()),
                            }
                            let resp = handler(&req);
                            let mut extra = String::new();
                            for (name, value) in &resp.headers {
                                extra.push_str(&format!("{name}: {value}\r\n"));
                            }
                            let wire = format!(
                                "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n{}\r\n{}",
                                resp.status,
                                reason_phrase(resp.status),
                                resp.content_type,
                                resp.body.len(),
                                extra,
                                resp.body
                            );
                            let _ = stream.write_all(wire.as_bytes());
                            let _ = stream.flush();
                        }
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                }
            }
        });
        Ok(Self {
            port,
            base: format!("http://127.0.0.1:{port}"),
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
        let _ = TcpStream::connect(("127.0.0.1", self.port));
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn header_value(req: &RecordedRequest, name: &str) -> Option<String> {
    req.headers
        .iter()
        .find(|(k, _)| k == name)
        .map(|(_, v)| v.clone())
}

fn req_json(req: &RecordedRequest) -> Value {
    serde_json::from_str(&req.body).unwrap_or(Value::Null)
}

fn user(id: &str, email: Option<&str>, attributes: Value) -> UserIdentifiers {
    UserIdentifiers {
        user_id: id.to_string(),
        email: email.map(str::to_string),
        phone: None,
        external_id: None,
        attributes,
    }
}

fn future_ts() -> String {
    (chrono::Utc::now() + chrono::Duration::hours(1)).to_rfc3339()
}

fn permanent_reason(err: &ProviderError) -> String {
    match err {
        ProviderError::Permanent { reason, .. } => reason.clone(),
        _ => String::new(),
    }
}

fn assert_no_token(err: &ProviderError, secret: &str) {
    assert!(
        !err.safe_message().contains(secret),
        "error message leaked secret: {}",
        err.safe_message()
    );
    assert!(
        !err.to_string().contains(secret),
        "error display leaked secret: {err}"
    );
}

fn google_creds() -> Value {
    json!({"access_token": "g_ads_tok_secret", "expires_at": future_ts()})
}

fn google_conn() -> Value {
    json!({"customer_id": "4128892041", "login_customer_id": "1002218890"})
}

fn setup_google(mock: &MockServer) {
    set_env("OPENENGAGE_GOOGLE_ADS_BASE_URL", &mock.base);
    set_env("OPENENGAGE_GOOGLE_ADS_DEVELOPER_TOKEN", "dev_tok_env_123");
}

fn google_job_handler(req: &RecordedRequest) -> MockResponse {
    if req.target.contains("userLists:mutate") {
        MockResponse::json(
            200,
            "{\"results\":[{\"resourceName\":\"customers/4128892041/userLists/555\"}]}",
        )
    } else if req.target.contains("offlineUserDataJobs:create") {
        MockResponse::json(
            200,
            "{\"resourceName\":\"customers/4128892041/offlineUserDataJobs/777\"}",
        )
    } else if req.target.contains(":addOperations") {
        MockResponse::json(200, "{}")
    } else if req.target.contains(":run") {
        MockResponse::json(
            200,
            "{\"name\":\"customers/4128892041/offlineUserDataJobs/777/operations/1\"}",
        )
    } else {
        MockResponse::json(404, "{\"error\":{\"code\":404,\"message\":\"not found\"}}")
    }
}

// ---------------------------------------------------------------------------
// Scenarios
// ---------------------------------------------------------------------------

async fn scenario_google_test_connection(client: &reqwest::Client) -> Result<(), BoxErr> {
    let mock = MockServer::start(Arc::new(|req: &RecordedRequest| {
        if req.target.contains("googleAds:searchStream") {
            MockResponse::json(200, "[{\"results\":[{\"customer\":{\"id\":4128892041,\"resourceName\":\"customers/4128892041\",\"descriptiveName\":\"Acme\"}}]}]")
        } else if req.target.contains("listAccessibleCustomers") {
            MockResponse::json(200, "{\"resourceNames\":[\"customers/4128892041\"]}")
        } else {
            MockResponse::json(404, "{\"error\":{\"code\":404,\"message\":\"not found\"}}")
        }
    }))?;
    setup_google(&mock);
    let outcome = google_ads::test_connection(client, &google_conn(), &google_creds()).await?;
    assert!(
        outcome.ok,
        "google test_connection not ok: {}",
        outcome.detail
    );
    let reqs = mock.requests();
    assert!(!reqs.is_empty(), "no google requests recorded");
    for req in &reqs {
        assert_eq!(
            header_value(req, "developer-token").as_deref(),
            Some("dev_tok_env_123")
        );
        assert_eq!(
            header_value(req, "login-customer-id").as_deref(),
            Some("1002218890")
        );
        assert_eq!(
            header_value(req, "authorization").as_deref(),
            Some("Bearer g_ads_tok_secret")
        );
        assert!(
            !req.target.contains("userLists:mutate") && !req.target.contains("offlineUserDataJobs"),
            "mutating endpoint hit during test_connection: {}",
            req.target
        );
    }
    cleanup_env();
    Ok(())
}

async fn scenario_google_test_target(client: &reqwest::Client) -> Result<(), BoxErr> {
    // Existing list found.
    let mock = MockServer::start(Arc::new(|req: &RecordedRequest| {
        if req.target.contains("googleAds:searchStream") {
            MockResponse::json(200, "[{\"results\":[{\"userList\":{\"id\":999,\"name\":\"My List\",\"resourceName\":\"customers/4128892041/userLists/999\"}}]}]")
        } else {
            MockResponse::json(404, "{\"error\":{\"code\":404,\"message\":\"not found\"}}")
        }
    }))?;
    setup_google(&mock);
    let target = json!({"user_list_resource_name": "customers/4128892041/userLists/999"});
    let outcome = google_ads::test_target(client, &target, &google_conn(), &google_creds()).await?;
    assert!(outcome.ok, "test_target not ok: {}", outcome.detail);
    assert!(
        mock.requests()
            .iter()
            .all(|r| !r.target.contains("offlineUserDataJobs")),
        "offlineUserDataJobs hit during test_target"
    );

    // Empty results -> Err user_list_not_found, not auth_invalid.
    let mock2 = MockServer::start(Arc::new(|req: &RecordedRequest| {
        if req.target.contains("googleAds:searchStream") {
            MockResponse::json(200, "{\"results\":[]}")
        } else {
            MockResponse::json(404, "{\"error\":{\"code\":404,\"message\":\"not found\"}}")
        }
    }))?;
    setup_google(&mock2);
    let result = google_ads::test_target(client, &target, &google_conn(), &google_creds()).await;
    match &result {
        Err(e) => {
            assert!(
                !e.is_auth_invalid(),
                "empty results must not be auth_invalid: {e}"
            );
            assert_eq!(permanent_reason(e), "user_list_not_found");
            assert!(
                e.safe_message().contains("not found"),
                "unexpected message: {}",
                e.safe_message()
            );
            assert_no_token(e, "g_ads_tok_secret");
        }
        Ok(outcome) => {
            return Err(format!(
                "expected Err for missing user list, got Ok {}",
                outcome.detail
            )
            .into());
        }
    }
    assert!(
        mock2
            .requests()
            .iter()
            .all(|r| !r.target.contains("offlineUserDataJobs")),
        "offlineUserDataJobs hit during test_target (empty)"
    );
    cleanup_env();
    Ok(())
}

async fn scenario_google_send_audience(client: &reqwest::Client) -> Result<(), BoxErr> {
    let mock = MockServer::start(Arc::new(|req: &RecordedRequest| google_job_handler(req)))?;
    setup_google(&mock);
    let batch = AudienceBatch {
        target: json!({"user_list_resource_name": "customers/4128892041/userLists/999", "identifier_priority": ["email"]}),
        conn_config: google_conn(),
        credentials: google_creds(),
        op: AudienceOp::Add,
        users: vec![user("u1", Some("John.Doe+tag@gmail.com"), json!({}))],
        session_id: None,
        estimated_total: 1,
        batch_seq: 0,
        last_batch_flag: true,
        is_first_batch: true,
    };
    let outcome = google_ads::send_audience(client, &batch).await?;
    assert_eq!(outcome.success_count, 1);
    assert_eq!(outcome.failed_count, 0);
    let provider_ref = outcome.provider_ref.clone().unwrap_or_default();
    assert!(
        provider_ref.contains("777"),
        "provider_ref missing 777: {provider_ref}"
    );

    let reqs = mock.requests();
    assert_eq!(reqs.len(), 3, "expected 3 calls, got {}", reqs.len());
    assert!(
        reqs[0].target.contains("offlineUserDataJobs:create"),
        "call 0 not create: {}",
        reqs[0].target
    );
    assert!(
        reqs[1].target.contains(":addOperations"),
        "call 1 not addOperations: {}",
        reqs[1].target
    );
    assert!(
        reqs[2].target.contains("offlineUserDataJobs/777:run"),
        "call 2 not run: {}",
        reqs[2].target
    );

    let create_body = req_json(&reqs[0]);
    assert_eq!(
        create_body["job"]["customerMatchUserListMetadata"]["userList"],
        json!("customers/4128892041/userLists/999")
    );
    let consent = &create_body["job"]["customerMatchUserListMetadata"]["consent"];
    assert!(
        consent.get("adUserData").is_some() && consent.get("adPersonalization").is_some(),
        "consent fields missing: {consent}"
    );

    let add_body = req_json(&reqs[1]);
    assert_eq!(add_body.get("enablePartialFailure"), Some(&json!(true)));
    assert!(
        add_body.get("partialFailure").is_none(),
        "partialFailure key must not be used: {add_body}"
    );
    let hashed = add_body["operations"][0]["create"]["userIdentifiers"][0]["hashedEmail"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    assert_eq!(hashed, pcommon::sha256_hex("johndoe@gmail.com"));

    let joined: String = reqs
        .iter()
        .map(|r| r.body.clone())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        !joined.contains("johndoe@gmail.com"),
        "plaintext email on wire"
    );
    assert!(!joined.contains("John.Doe"), "plaintext local part on wire");
    assert!(
        !outcome
            .request_preview
            .to_string()
            .contains("johndoe@gmail.com"),
        "request preview leaked email"
    );
    cleanup_env();
    Ok(())
}

async fn scenario_google_autocreate_list(client: &reqwest::Client) -> Result<(), BoxErr> {
    let mock = MockServer::start(Arc::new(|req: &RecordedRequest| google_job_handler(req)))?;
    setup_google(&mock);
    let batch = AudienceBatch {
        target: json!({"user_list_resource_name": "", "identifier_priority": ["email"]}),
        conn_config: google_conn(),
        credentials: google_creds(),
        op: AudienceOp::Add,
        users: vec![user("u1", Some("jane@example.com"), json!({}))],
        session_id: None,
        estimated_total: 1,
        batch_seq: 0,
        last_batch_flag: true,
        is_first_batch: true,
    };
    let outcome = google_ads::send_audience(client, &batch).await?;
    assert_eq!(
        outcome.target_updates["user_list_resource_name"],
        json!("customers/4128892041/userLists/555")
    );
    let reqs = mock.requests();
    assert!(
        reqs[0].target.contains("userLists:mutate"),
        "first call not userLists:mutate: {}",
        reqs[0].target
    );
    let create_req = reqs
        .iter()
        .find(|r| r.target.contains("offlineUserDataJobs:create"));
    let create_req = match create_req {
        Some(r) => r,
        None => return Err("no job create request recorded".into()),
    };
    assert_eq!(
        req_json(create_req)["job"]["customerMatchUserListMetadata"]["userList"],
        json!("customers/4128892041/userLists/555")
    );
    cleanup_env();
    Ok(())
}

async fn scenario_google_partial_failure(client: &reqwest::Client) -> Result<(), BoxErr> {
    let mock = MockServer::start(Arc::new(|req: &RecordedRequest| {
        if req.target.contains(":addOperations") {
            MockResponse::json(200, "{\"partialFailureError\":{\"code\":3,\"message\":\"2 operations failed\",\"details\":[{\"errors\":[{\"message\":\"invalid email\"},{\"message\":\"duplicate\"}]}]}}")
        } else {
            google_job_handler(req)
        }
    }))?;
    setup_google(&mock);
    let batch = AudienceBatch {
        target: json!({"user_list_resource_name": "customers/4128892041/userLists/999", "identifier_priority": ["email"]}),
        conn_config: google_conn(),
        credentials: google_creds(),
        op: AudienceOp::Add,
        users: vec![
            user("u1", Some("a@example.com"), json!({})),
            user("u2", Some("b@example.com"), json!({})),
            user("u3", Some("c@example.com"), json!({})),
        ],
        session_id: None,
        estimated_total: 3,
        batch_seq: 0,
        last_batch_flag: true,
        is_first_batch: true,
    };
    let outcome = google_ads::send_audience(client, &batch).await?;
    assert!(
        outcome.failed_count > 0,
        "expected failed_count > 0, got {}",
        outcome.failed_count
    );
    assert_eq!(outcome.failed_count, 2);
    let summary = outcome
        .failure_summary
        .as_array()
        .cloned()
        .unwrap_or_default();
    assert!(!summary.is_empty(), "failure_summary empty");
    for entry in &summary {
        assert!(
            entry.get("reason").is_some(),
            "summary missing reason: {entry}"
        );
        assert!(
            entry.get("count").is_some(),
            "summary missing count: {entry}"
        );
        assert!(
            entry.get("retriable").is_some(),
            "summary missing retriable: {entry}"
        );
    }
    cleanup_env();
    Ok(())
}

async fn scenario_google_oauth_refresh(client: &reqwest::Client) -> Result<(), BoxErr> {
    let mock = MockServer::start(Arc::new(|req: &RecordedRequest| {
        if req.target.starts_with("/oauth/token") {
            MockResponse::json(
                200,
                "{\"access_token\":\"fresh_access_tok_777\",\"expires_in\":3600,\"token_type\":\"Bearer\"}",
            )
        } else {
            google_job_handler(req)
        }
    }))?;
    setup_google(&mock);
    set_env(
        "OPENENGAGE_GOOGLE_OAUTH_TOKEN_URL",
        &format!("{}/oauth/token", mock.base),
    );
    let credentials = json!({
        "refresh_token": "refresh_tok_secret_99",
        "client_id": "cid_test",
        "client_secret": "client_secret_xyz",
        "access_token": "expired_access",
        "expires_at": "2020-01-01T00:00:00Z"
    });
    let batch = AudienceBatch {
        target: json!({"user_list_resource_name": "customers/4128892041/userLists/999", "identifier_priority": ["email"]}),
        conn_config: google_conn(),
        credentials: credentials.clone(),
        op: AudienceOp::Add,
        users: vec![user("u1", Some("jane@example.com"), json!({}))],
        session_id: None,
        estimated_total: 1,
        batch_seq: 0,
        last_batch_flag: true,
        is_first_batch: true,
    };
    let outcome = google_ads::send_audience(client, &batch).await?;
    let reqs = mock.requests();
    let token_reqs: Vec<&RecordedRequest> = reqs
        .iter()
        .filter(|r| r.target.starts_with("/oauth/token"))
        .collect();
    assert_eq!(
        token_reqs.len(),
        1,
        "token endpoint called {} times",
        token_reqs.len()
    );
    assert!(
        token_reqs[0].body.contains("grant_type=refresh_token"),
        "token body missing grant_type: {}",
        token_reqs[0].body
    );
    assert!(
        token_reqs[0]
            .body
            .contains("refresh_token=refresh_tok_secret_99"),
        "token body missing refresh_token: {}",
        token_reqs[0].body
    );
    let ads_reqs: Vec<&RecordedRequest> = reqs
        .iter()
        .filter(|r| !r.target.starts_with("/oauth/token"))
        .collect();
    assert_eq!(ads_reqs.len(), 3);
    for req in &ads_reqs {
        assert_eq!(
            header_value(req, "authorization").as_deref(),
            Some("Bearer fresh_access_tok_777"),
            "ads call did not use fresh token: {}",
            req.target
        );
    }
    let new_creds = outcome.new_credentials.clone().unwrap_or(Value::Null);
    assert!(
        new_creds.to_string().contains("fresh_access_tok_777"),
        "new_credentials missing fresh token: {new_creds}"
    );
    assert!(
        !outcome
            .request_preview
            .to_string()
            .contains("refresh_tok_secret_99")
            && !outcome
                .request_preview
                .to_string()
                .contains("client_secret_xyz")
            && !outcome
                .response_preview
                .to_string()
                .contains("refresh_tok_secret_99")
            && !outcome
                .response_preview
                .to_string()
                .contains("client_secret_xyz"),
        "previews leaked oauth secrets"
    );
    cleanup_env();
    Ok(())
}

async fn scenario_ga4_test(client: &reqwest::Client) -> Result<(), BoxErr> {
    let creds = json!({"api_secret": "ga4_secret_super_sensitive"});
    let conn = json!({"measurement_id": "G-TEST123"});

    let mock = MockServer::start(Arc::new(|req: &RecordedRequest| {
        if req.target.starts_with("/debug/mp/collect") {
            MockResponse::json(200, "{\"validationMessages\":[]}")
        } else {
            MockResponse::json(404, "{}")
        }
    }))?;
    set_env("OPENENGAGE_GA4_MP_BASE_URL", &mock.base);
    let outcome = ga4::test_connection(client, &conn, &creds).await?;
    assert!(outcome.ok, "ga4 test_connection not ok: {}", outcome.detail);
    let outcome2 = ga4::test_target(client, &json!({}), &conn, &creds).await?;
    assert!(outcome2.ok, "ga4 test_target not ok: {}", outcome2.detail);
    let reqs = mock.requests();
    assert!(!reqs.is_empty());
    let non_debug_count = reqs
        .iter()
        .filter(|r| r.target.starts_with("/mp/collect"))
        .count();
    assert_eq!(non_debug_count, 0, "test hit non-debug /mp/collect");
    for req in &reqs {
        assert!(
            req.target.starts_with("/debug/mp/collect"),
            "target not debug path: {}",
            req.target
        );
        assert!(
            req.target.contains("measurement_id="),
            "missing measurement_id: {}",
            req.target
        );
        assert!(
            req.target.contains("api_secret="),
            "missing api_secret query: {}",
            req.target
        );
    }

    // Validation failure.
    let mock2 = MockServer::start(Arc::new(|req: &RecordedRequest| {
        if req.target.starts_with("/debug/mp/collect") {
            MockResponse::json(
                200,
                "{\"validationMessages\":[{\"message\":\"Invalid api_secret\"}]}",
            )
        } else {
            MockResponse::json(404, "{}")
        }
    }))?;
    set_env("OPENENGAGE_GA4_MP_BASE_URL", &mock2.base);
    match ga4::test_connection(client, &conn, &creds).await {
        Ok(outcome) => {
            assert!(
                !outcome.ok,
                "expected failure outcome, got ok: {}",
                outcome.detail
            );
            assert!(
                outcome.detail.to_lowercase().contains("validation"),
                "detail should mention validation: {}",
                outcome.detail
            );
        }
        Err(e) => {
            assert!(
                !e.is_auth_invalid(),
                "validation failure marked auth_invalid: {e}"
            );
            assert!(
                e.safe_message().to_lowercase().contains("validation"),
                "error should mention validation: {}",
                e.safe_message()
            );
            assert_no_token(&e, "ga4_secret_super_sensitive");
        }
    }
    cleanup_env();
    Ok(())
}

async fn scenario_ga4_send_events(client: &reqwest::Client) -> Result<(), BoxErr> {
    let mock = MockServer::start(Arc::new(|req: &RecordedRequest| {
        if req.target.starts_with("/mp/collect") && !req.target.starts_with("/debug/") {
            MockResponse::empty(204)
        } else {
            MockResponse::json(404, "{}")
        }
    }))?;
    set_env("OPENENGAGE_GA4_MP_BASE_URL", &mock.base);
    let batch = EventBatch {
        target: json!({"param_mapping": {"order_value": "value"}}),
        conn_config: json!({"measurement_id": "G-TEST123"}),
        credentials: json!({"api_secret": "ga4_secret_super_sensitive"}),
        events: vec![EventItem {
            event_id: "ev1".to_string(),
            event_name: "purchase".to_string(),
            occurred_at: chrono::Utc::now(),
            user: Some(user("u1", Some("person@example.com"), json!({}))),
            properties: json!({"order_value": 42, "email": "person@example.com"}),
            event_source_url: None,
            ip_address: None,
            user_agent: None,
            extra: json!({}),
        }],
    };
    let outcome = ga4::send_events(client, &batch).await?;
    assert_eq!(outcome.failed_count, 0);
    assert_eq!(outcome.success_count, 1);
    let reqs = mock.requests();
    assert_eq!(reqs.len(), 1);
    let req = &reqs[0];
    assert!(
        req.target.starts_with("/mp/collect"),
        "not /mp/collect: {}",
        req.target
    );
    assert!(
        !req.target.starts_with("/debug/"),
        "send_events hit debug endpoint"
    );
    assert!(
        req.target.contains("measurement_id=G-TEST123"),
        "wire missing measurement_id: {}",
        req.target
    );
    assert!(
        req.target.contains("api_secret="),
        "wire missing api_secret: {}",
        req.target
    );
    let body = req_json(req);
    let cid = body["client_id"].as_str().unwrap_or_default();
    assert!(!cid.is_empty(), "client_id empty: {body}");
    let events = body["events"].as_array().cloned().unwrap_or_default();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["name"], json!("purchase"));
    assert!(
        events[0].get("params").is_some(),
        "event missing params: {body}"
    );
    assert_eq!(events[0]["params"]["value"], json!(42));
    assert!(
        !req.body.contains("person@example.com"),
        "raw email in GA4 wire body: {}",
        req.body
    );
    assert!(
        !outcome
            .request_preview
            .to_string()
            .contains("ga4_secret_super_sensitive"),
        "request_preview leaked api_secret"
    );
    assert!(
        !outcome
            .response_preview
            .to_string()
            .contains("ga4_secret_super_sensitive"),
        "response_preview leaked api_secret"
    );
    let endpoint = outcome.request_preview["endpoint"]
        .as_str()
        .unwrap_or_default();
    assert!(
        !endpoint.contains('?'),
        "endpoint preview contains query: {endpoint}"
    );
    cleanup_env();
    Ok(())
}

async fn scenario_slack_test(client: &reqwest::Client) -> Result<(), BoxErr> {
    let mock = MockServer::start(Arc::new(|req: &RecordedRequest| {
        if req.target.contains("auth.test") {
            MockResponse::json(
                200,
                "{\"ok\":true,\"team\":\"Acme\",\"team_id\":\"T01\",\"user\":\"bot\"}",
            )
        } else if req.target.contains("conversations.info") {
            MockResponse::json(
                200,
                "{\"ok\":true,\"channel\":{\"id\":\"C01\",\"name\":\"alerts\"}}",
            )
        } else {
            MockResponse::json(404, "{\"ok\":false,\"error\":\"unknown\"}")
        }
    }))?;
    set_env("OPENENGAGE_SLACK_BASE_URL", &format!("{}/api", mock.base));
    let creds = json!({"access_token": "xoxb-secret-999"});
    let outcome = slack::test_connection(client, &json!({}), &creds).await?;
    assert!(
        outcome.ok,
        "slack test_connection not ok: {}",
        outcome.detail
    );
    let outcome2 =
        slack::test_target(client, &json!({"channel": "C01"}), &json!({}), &creds).await?;
    assert!(outcome2.ok, "slack test_target not ok: {}", outcome2.detail);
    let reqs = mock.requests();
    assert!(
        reqs.iter().all(|r| !r.target.contains("chat.postMessage")),
        "chat.postMessage hit during slack tests"
    );
    for req in &reqs {
        assert_eq!(
            header_value(req, "authorization").as_deref(),
            Some("Bearer xoxb-secret-999")
        );
    }
    cleanup_env();
    Ok(())
}

fn slack_batch(text: &str) -> NotificationBatch {
    NotificationBatch {
        target: json!({"channel": "C01"}),
        conn_config: json!({}),
        credentials: json!({"access_token": "xoxb-secret-999"}),
        text: text.to_string(),
        user_ids_sample: Vec::new(),
    }
}

async fn scenario_slack_send(client: &reqwest::Client) -> Result<(), BoxErr> {
    // Success.
    let mock = MockServer::start(Arc::new(|req: &RecordedRequest| {
        if req.target.contains("chat.postMessage") || req.target.contains("auth.test") {
            MockResponse::json(200, "{\"ok\":true,\"ts\":\"1712345678.123\"}")
        } else {
            MockResponse::json(404, "{\"ok\":false,\"error\":\"unknown\"}")
        }
    }))?;
    set_env("OPENENGAGE_SLACK_BASE_URL", &format!("{}/api", mock.base));
    let outcome = slack::send_notification(client, &slack_batch("Hello alerts")).await?;
    assert_eq!(outcome.success_count, 1);
    assert!(
        outcome
            .provider_ref
            .clone()
            .unwrap_or_default()
            .contains("1712345678.123"),
        "provider_ref missing ts"
    );
    let reqs = mock.requests();
    let post = reqs.iter().find(|r| r.target.contains("chat.postMessage"));
    let post = match post {
        Some(r) => r,
        None => return Err("no chat.postMessage recorded".into()),
    };
    let body = req_json(post);
    assert_eq!(body["channel"], json!("C01"));
    assert_eq!(body["text"], json!("Hello alerts"));

    // invalid_auth on HTTP 200.
    let mock2 = MockServer::start(Arc::new(|_req: &RecordedRequest| {
        MockResponse::json(200, "{\"ok\":false,\"error\":\"invalid_auth\"}")
    }))?;
    set_env("OPENENGAGE_SLACK_BASE_URL", &format!("{}/api", mock2.base));
    match slack::send_notification(client, &slack_batch("hi")).await {
        Err(e) => {
            assert!(
                e.is_auth_invalid(),
                "invalid_auth not marked auth_invalid: {e}"
            );
            assert_no_token(&e, "xoxb-secret-999");
        }
        Ok(_) => return Err("expected Err for invalid_auth".into()),
    }
    match slack::test_connection(
        client,
        &json!({}),
        &json!({"access_token": "xoxb-secret-999"}),
    )
    .await
    {
        Err(e) => {
            assert!(
                e.is_auth_invalid(),
                "test_connection invalid_auth not auth_invalid: {e}"
            );
            assert_no_token(&e, "xoxb-secret-999");
        }
        Ok(_) => return Err("expected Err for invalid_auth test_connection".into()),
    }

    // ratelimited envelope on HTTP 200.
    let mock3 = MockServer::start(Arc::new(|_req: &RecordedRequest| {
        MockResponse::json(200, "{\"ok\":false,\"error\":\"ratelimited\"}")
    }))?;
    set_env("OPENENGAGE_SLACK_BASE_URL", &format!("{}/api", mock3.base));
    match slack::send_notification(client, &slack_batch("hi")).await {
        Err(e) => {
            assert!(
                matches!(e, ProviderError::Retryable { .. }),
                "ratelimited envelope not Retryable: {e}"
            );
            assert_no_token(&e, "xoxb-secret-999");
        }
        Ok(_) => return Err("expected Err for ratelimited".into()),
    }

    // HTTP 429.
    let mock4 = MockServer::start(Arc::new(|_req: &RecordedRequest| {
        MockResponse::json_with_headers(
            429,
            "{\"ok\":false,\"error\":\"ratelimited\"}",
            vec![("Retry-After".to_string(), "17".to_string())],
        )
    }))?;
    set_env("OPENENGAGE_SLACK_BASE_URL", &format!("{}/api", mock4.base));
    match slack::send_notification(client, &slack_batch("hi")).await {
        Err(e) => {
            assert!(
                matches!(e, ProviderError::Retryable { .. }),
                "HTTP 429 not Retryable: {e}"
            );
            assert_eq!(e.retry_after_secs(), Some(17));
            assert_no_token(&e, "xoxb-secret-999");
        }
        Ok(_) => return Err("expected Err for HTTP 429".into()),
    }

    // channel_not_found on HTTP 200.
    let mock5 = MockServer::start(Arc::new(|_req: &RecordedRequest| {
        MockResponse::json(200, "{\"ok\":false,\"error\":\"channel_not_found\"}")
    }))?;
    set_env("OPENENGAGE_SLACK_BASE_URL", &format!("{}/api", mock5.base));
    match slack::send_notification(client, &slack_batch("hi")).await {
        Err(e) => {
            assert!(
                !e.is_auth_invalid(),
                "channel_not_found marked auth_invalid: {e}"
            );
            assert!(
                matches!(&e, ProviderError::Permanent { reason, .. } if reason == "channel_not_found"),
                "expected channel_not_found permanent, got: {e}"
            );
            assert_no_token(&e, "xoxb-secret-999");
        }
        Ok(_) => return Err("expected Err for channel_not_found".into()),
    }
    cleanup_env();
    Ok(())
}

async fn scenario_hubspot_test(client: &reqwest::Client) -> Result<(), BoxErr> {
    let mock = MockServer::start(Arc::new(|req: &RecordedRequest| {
        if req.target.contains("/crm/") && req.target.contains("/contacts") {
            MockResponse::json(200, "{\"results\":[]}")
        } else {
            MockResponse::json(404, "{\"message\":\"not found\"}")
        }
    }))?;
    set_env("OPENENGAGE_HUBSPOT_BASE_URL", &mock.base);
    let creds = json!({"access_token": "hub_pat_secret"});
    let outcome = hubspot::test_connection(client, &json!({}), &creds).await?;
    assert!(
        outcome.ok,
        "hubspot test_connection not ok: {}",
        outcome.detail
    );
    let reqs = mock.requests();
    assert!(!reqs.is_empty());
    for req in &reqs {
        assert_eq!(req.method, "GET");
        assert!(
            req.target.contains("/crm/"),
            "missing /crm/: {}",
            req.target
        );
        assert!(
            req.target.contains("/contacts"),
            "missing /contacts: {}",
            req.target
        );
        assert!(
            req.target.contains("limit=1"),
            "missing limit=1: {}",
            req.target
        );
        assert_eq!(
            header_value(req, "authorization").as_deref(),
            Some("Bearer hub_pat_secret")
        );
    }
    cleanup_env();
    Ok(())
}

async fn scenario_hubspot_send_records(client: &reqwest::Client) -> Result<(), BoxErr> {
    let mock = MockServer::start(Arc::new(|req: &RecordedRequest| {
        if req.target.ends_with("/contacts/batch/upsert") {
            let parsed = req_json(req);
            let inputs = parsed["inputs"].as_array().cloned().unwrap_or_default();
            let results: Vec<Value> = inputs
                .iter()
                .enumerate()
                .map(|(i, _)| json!({"id": (i + 1).to_string()}))
                .collect();
            let body = json!({"results": results, "status": "COMPLETE"}).to_string();
            MockResponse::json(200, &body)
        } else {
            MockResponse::json(404, "{\"message\":\"not found\"}")
        }
    }))?;
    set_env("OPENENGAGE_HUBSPOT_BASE_URL", &mock.base);
    let mut users: Vec<UserIdentifiers> = Vec::new();
    for i in 0..205 {
        users.push(user(
            &format!("u{i}"),
            Some(&format!("person{i}@example.com")),
            json!({"first_name": format!("First{i}")}),
        ));
    }
    let batch = RecordBatch {
        target: json!({"id_property": "email", "field_mappings": {"email": "email", "first_name": "firstname"}}),
        conn_config: json!({}),
        credentials: json!({"access_token": "hub_pat_secret"}),
        op: RecordOp::Upsert,
        users,
    };
    let outcome = hubspot::send_records(client, &batch).await?;
    assert_eq!(outcome.item_count, 205);
    assert_eq!(outcome.success_count, 205);
    assert_eq!(outcome.failed_count, 0);
    let reqs = mock.requests();
    let posts: Vec<&RecordedRequest> = reqs
        .iter()
        .filter(|r| r.target.ends_with("/contacts/batch/upsert"))
        .collect();
    assert_eq!(
        posts.len(),
        3,
        "expected 3 batch posts, got {}",
        posts.len()
    );
    let mut counts: Vec<usize> = Vec::new();
    for post in &posts {
        assert_eq!(post.method, "POST");
        let body = req_json(post);
        let inputs = body["inputs"].as_array().cloned().unwrap_or_default();
        counts.push(inputs.len());
        assert!(!inputs.is_empty());
        assert_eq!(inputs[0]["idProperty"], json!("email"));
    }
    assert_eq!(counts, vec![100, 100, 5]);
    let first_body = req_json(posts[0]);
    assert_eq!(
        first_body["inputs"][0]["properties"]["firstname"],
        json!("First0")
    );
    assert_eq!(
        first_body["inputs"][0]["properties"]["email"],
        json!("person0@example.com")
    );
    assert!(
        !outcome
            .response_preview
            .to_string()
            .contains("person0@example.com"),
        "response_preview leaked email"
    );
    assert!(
        !outcome
            .request_preview
            .to_string()
            .contains("person0@example.com"),
        "request_preview leaked email"
    );
    cleanup_env();
    Ok(())
}

fn expected_basic_auth() -> String {
    let encoded =
        base64::engine::general_purpose::STANDARD.encode("anystring:mc_secret_key_123-us21");
    format!("Basic {encoded}")
}

async fn scenario_mailchimp_test(client: &reqwest::Client) -> Result<(), BoxErr> {
    let mock = MockServer::start(Arc::new(|req: &RecordedRequest| {
        if req.target.contains("/3.0/lists/list123") {
            MockResponse::json(200, "{\"id\":\"list123\",\"name\":\"Newsletter\"}")
        } else if req.target.starts_with("/3.0/") || req.target.starts_with("/3.0?") {
            MockResponse::json(200, "{\"account_name\":\"Acme Co\"}")
        } else {
            MockResponse::json(404, "{\"title\":\"Not Found\",\"detail\":\"no\"}")
        }
    }))?;
    set_env("OPENENGAGE_MAILCHIMP_BASE_URL", &mock.base);
    let creds = json!({"api_key": "mc_secret_key_123-us21"});
    let outcome = mailchimp::test_connection(client, &json!({}), &creds).await?;
    assert!(
        outcome.ok,
        "mailchimp test_connection not ok: {}",
        outcome.detail
    );
    let outcome2 =
        mailchimp::test_target(client, &json!({"list_id": "list123"}), &json!({}), &creds).await?;
    assert!(
        outcome2.ok,
        "mailchimp test_target not ok: {}",
        outcome2.detail
    );
    let expected = expected_basic_auth();
    let reqs = mock.requests();
    assert_eq!(reqs.len(), 2);
    for req in &reqs {
        assert_eq!(
            header_value(req, "authorization").as_deref(),
            Some(expected.as_str()),
            "basic auth mismatch for {}",
            req.target
        );
    }
    cleanup_env();
    Ok(())
}

async fn scenario_mailchimp_send(client: &reqwest::Client) -> Result<(), BoxErr> {
    let expected_hash = pcommon::md5_hex(b"member@example.com");
    let canned =
        "{\"id\":\"abc\",\"email_address\":\"member@example.com\",\"status\":\"subscribed\"}"
            .to_string();
    let canned_for_handler = canned.clone();
    let mock = MockServer::start(Arc::new(move |_req: &RecordedRequest| {
        MockResponse::json(200, &canned_for_handler)
    }))?;
    set_env("OPENENGAGE_MAILCHIMP_BASE_URL", &mock.base);
    let creds = json!({"api_key": "mc_secret_key_123-us21"});
    let member = user(
        "u1",
        Some("Member@Example.com"),
        json!({"first_name": "Jane"}),
    );

    // Add: merge_fields inversion (source first_name -> FNAME)
    let batch_add = AudienceBatch {
        target: json!({"list_id": "list123", "status_on_add": "subscribed", "merge_fields": {"first_name": "FNAME"}}),
        conn_config: json!({}),
        credentials: creds.clone(),
        op: AudienceOp::Add,
        users: vec![member.clone()],
        session_id: None,
        estimated_total: 1,
        batch_seq: 0,
        last_batch_flag: true,
        is_first_batch: true,
    };
    let outcome = mailchimp::send_audience(client, &batch_add).await?;
    assert_eq!(outcome.success_count, 1);
    let reqs = mock.requests();
    assert_eq!(reqs.len(), 1);
    assert_eq!(reqs[0].method, "PUT");
    let expected_suffix = format!("/3.0/lists/list123/members/{expected_hash}");
    assert!(
        reqs[0].target.ends_with(&expected_suffix),
        "member path mismatch: {} expected suffix {expected_suffix}",
        reqs[0].target
    );
    let body = req_json(&reqs[0]);
    assert_eq!(body["merge_fields"]["FNAME"], json!("Jane"));
    assert_eq!(body["status_if_new"], json!("subscribed"));
    assert!(
        !outcome
            .request_preview
            .to_string()
            .contains("member@example.com"),
        "request_preview leaked email"
    );
    assert!(
        !outcome
            .response_preview
            .to_string()
            .contains("member@example.com"),
        "response_preview leaked email (adapter must scrub): {}",
        outcome.response_preview
    );

    // Remove default: PUT status unsubscribed
    mock.clear();
    let batch_remove = AudienceBatch {
        target: json!({"list_id": "list123", "status_on_add": "subscribed", "merge_fields": {"first_name": "FNAME"}}),
        conn_config: json!({}),
        credentials: creds.clone(),
        op: AudienceOp::Remove,
        users: vec![member.clone()],
        session_id: None,
        estimated_total: 1,
        batch_seq: 0,
        last_batch_flag: true,
        is_first_batch: true,
    };
    let outcome2 = mailchimp::send_audience(client, &batch_remove).await?;
    assert_eq!(outcome2.success_count, 1);
    let reqs2 = mock.requests();
    assert_eq!(reqs2.len(), 1);
    assert_eq!(reqs2[0].method, "PUT");
    assert_eq!(req_json(&reqs2[0])["status"], json!("unsubscribed"));

    // Remove with unsubscribe_on_remove=false: DELETE
    mock.clear();
    let batch_delete = AudienceBatch {
        target: json!({"list_id": "list123", "unsubscribe_on_remove": false}),
        conn_config: json!({}),
        credentials: creds,
        op: AudienceOp::Remove,
        users: vec![member],
        session_id: None,
        estimated_total: 1,
        batch_seq: 0,
        last_batch_flag: true,
        is_first_batch: true,
    };
    let outcome3 = mailchimp::send_audience(client, &batch_delete).await?;
    assert_eq!(outcome3.success_count, 1);
    let reqs3 = mock.requests();
    assert_eq!(reqs3.len(), 1);
    assert_eq!(reqs3[0].method, "DELETE");
    cleanup_env();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn marketplace_wire_other() -> Result<(), BoxErr> {
    cleanup_env();
    let client = client()?;
    scenario_google_test_connection(&client).await?;
    scenario_google_test_target(&client).await?;
    scenario_google_send_audience(&client).await?;
    scenario_google_autocreate_list(&client).await?;
    scenario_google_partial_failure(&client).await?;
    scenario_google_oauth_refresh(&client).await?;
    scenario_ga4_test(&client).await?;
    scenario_ga4_send_events(&client).await?;
    scenario_slack_test(&client).await?;
    scenario_slack_send(&client).await?;
    scenario_hubspot_test(&client).await?;
    scenario_hubspot_send_records(&client).await?;
    scenario_mailchimp_test(&client).await?;
    scenario_mailchimp_send(&client).await?;
    cleanup_env();
    Ok(())
}
