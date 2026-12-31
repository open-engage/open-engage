//! W9 environment compatibility matrix: env-only SES/Twilio bootstrap,
//! idempotent bootstrap, secret-free storage, real wire dispatch/auth,
//! env secret rotation without DB credential writes, and env removal
//! disabling connections/routes.

use std::error::Error;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine;
use open_engage_connectors::ses::{sigv4_headers, SesConfig};
use open_engage_contracts::Config;
use open_engage_domain::ChannelKind;
use open_engage_engine::channels::build_registry;
use open_engage_engine::delivery::tick_with_registry;
use open_engage_storage::channels::{
    bootstrap_environment_channels, list_channel_connections, list_channel_routes,
    list_send_attempts,
};
use open_engage_storage::delivery as store;
use open_engage_testkit::TestDb;
use serde_json::{json, Value};
use sqlx::PgPool;
use uuid::Uuid;

type BoxError = Box<dyn Error>;
type TestResult = Result<(), BoxError>;
type EnvCredentialRow = (Option<Vec<u8>>, Option<Vec<u8>>, String);
type EnvSecretVersionRow = (Option<Vec<u8>>, Option<Vec<u8>>, i32);

const ENV_KEYS: &[&str] = &[
    "OPENENGAGE_SES_ACCESS_KEY_ID",
    "OPENENGAGE_SES_SECRET_ACCESS_KEY",
    "OPENENGAGE_SES_REGION",
    "OPENENGAGE_SES_FROM_EMAIL",
    "OPENENGAGE_SES_ENDPOINT_URL",
    "OPENENGAGE_SES_SNS_TOPIC_ARN",
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_REGION",
    "TWILIO_ACCOUNT_SID",
    "TWILIO_AUTH_TOKEN",
    "TWILIO_FROM_NUMBER",
    "OPENENGAGE_TWILIO_ENDPOINT_URL",
    "OPENENGAGE_FCM_SERVICE_ACCOUNT_JSON",
    "OPENENGAGE_FCM_SERVER_KEY",
    "OPENENGAGE_FCM_ENDPOINT",
    "OPENENGAGE_APNS_KEY_ID",
    "OPENENGAGE_APNS_TEAM_ID",
    "OPENENGAGE_APNS_BUNDLE_ID",
    "OPENENGAGE_APNS_PRIVATE_KEY",
    "OPENENGAGE_APNS_BEARER_TOKEN",
    "OPENENGAGE_APNS_ENDPOINT",
    "OPENENGAGE_PUBLIC_BASE_URL",
    "APP_URL",
];

struct EnvGuard {
    saved: Vec<(String, Option<String>)>,
}

impl EnvGuard {
    fn clean() -> Self {
        let saved = ENV_KEYS
            .iter()
            .map(|key| ((*key).to_string(), std::env::var(key).ok()))
            .collect();
        let guard = EnvGuard { saved };
        for key in ENV_KEYS {
            std::env::remove_var(key);
        }
        guard
    }

    fn set(&self, key: &str, value: &str) {
        std::env::set_var(key, value);
    }

    fn clear_all(&self) {
        for key in ENV_KEYS {
            std::env::remove_var(key);
        }
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        for (key, value) in &self.saved {
            match value {
                Some(value) => std::env::set_var(key, value),
                None => std::env::remove_var(key),
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Minimal local mock HTTP server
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

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || haystack.len() < needle.len() {
        return None;
    }
    haystack.windows(needle.len()).position(|w| w == needle)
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
                        let head = String::from_utf8_lossy(&buf[..pos]);
                        for line in head.lines().skip(1) {
                            if let Some((name, value)) = line.split_once(':') {
                                if name.trim().eq_ignore_ascii_case("content-length") {
                                    content_length = value.trim().parse().unwrap_or(0);
                                }
                            }
                        }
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
    let pos = header_end.unwrap_or(buf.len());
    let header_text = String::from_utf8_lossy(&buf[..pos]).to_string();
    let mut lines = header_text.lines();
    let first = lines.next().unwrap_or("");
    let mut parts = first.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let target = parts.next().unwrap_or("").to_string();
    let mut headers = Vec::new();
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            headers.push((name.trim().to_lowercase(), value.trim().to_string()));
        }
    }
    let body = if pos + 4 <= buf.len() {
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

fn write_json(stream: &mut TcpStream, status: u16, body: &str) {
    let reason = if status == 200 || status == 201 {
        "OK"
    } else {
        "Error"
    };
    let head = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let _ = stream.write_all(head.as_bytes());
    let _ = stream.write_all(body.as_bytes());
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
    fn start(handler: fn(&RecordedRequest) -> (u16, String)) -> Result<MockServer, BoxError> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?;
        listener.set_nonblocking(true)?;
        let requests: Arc<Mutex<Vec<RecordedRequest>>> = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let thread_requests = Arc::clone(&requests);
        let thread_stop = Arc::clone(&stop);
        let handle = std::thread::spawn(move || {
            while !thread_stop.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        if let Some(req) = read_request(&mut stream) {
                            match thread_requests.lock() {
                                Ok(mut guard) => guard.push(req.clone()),
                                Err(poisoned) => poisoned.into_inner().push(req.clone()),
                            }
                            let (status, body) = handler(&req);
                            write_json(&mut stream, status, &body);
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });
        Ok(MockServer {
            base_url: format!("http://{addr}"),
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
}

impl Drop for MockServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.addr);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn mock_handler(req: &RecordedRequest) -> (u16, String) {
    static SES_COUNTER: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    static TWILIO_COUNTER: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    if req.method == "POST" && req.path() == "/v2/email/outbound-emails" {
        let n = SES_COUNTER.fetch_add(1, Ordering::SeqCst) + 1;
        (
            200,
            json!({"MessageId": format!("ses-env-msg-{n}")}).to_string(),
        )
    } else if req.method == "POST" && req.path() == "/2010-04-01/Accounts/ACENV123/Messages.json" {
        let n = TWILIO_COUNTER.fetch_add(1, Ordering::SeqCst) + 1;
        (201, json!({"sid": format!("SM-env-msg-{n}")}).to_string())
    } else {
        (404, json!({"error": "unknown mock path"}).to_string())
    }
}

// ---------------------------------------------------------------------------
// Seeding helpers
// ---------------------------------------------------------------------------

fn config() -> Config {
    Config {
        database_url: String::new(),
        master_key: vec![7; 32],
        pii_hash_key: vec![9; 32],
        kdl_dsn: None,
        export_dir: std::env::temp_dir().to_string_lossy().to_string(),
        http_addr: "127.0.0.1:0".to_string(),
        metrics_public: false,
        allow_insecure_webhooks: false,
    }
}

async fn seed_defaults(pool: &PgPool) -> TestResult {
    sqlx::query(
        "INSERT INTO app.settings (key, value) VALUES ('delivery.quiet_hours', \
         '{\"start\":\"00:00\",\"end\":\"00:00\"}'::jsonb) \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .execute(pool)
    .await?;
    Ok(())
}

async fn seed_user(pool: &PgPool, email: &str, phone: &str) -> Result<String, BoxError> {
    let user = format!("usr_{}", Uuid::now_v7().simple());
    sqlx::query(
        "INSERT INTO identity.profiles (user_id, attributes) VALUES ($1, $2) \
         ON CONFLICT (user_id) DO UPDATE SET attributes = EXCLUDED.attributes",
    )
    .bind(&user)
    .bind(json!({"email": email, "phone": phone}))
    .execute(pool)
    .await?;
    Ok(user)
}

async fn seed_template(pool: &PgPool, channel: &str) -> Result<Uuid, BoxError> {
    let id: Uuid = sqlx::query_scalar(
        "INSERT INTO delivery.templates (name, channel, subject, body) \
         VALUES ($1, $2, CASE WHEN $2 = 'email' THEN 'Hello' ELSE NULL END, \
                 'Body {{ profile.user_id }}') RETURNING template_id",
    )
    .bind(format!("tpl_{channel}_{}", Uuid::now_v7()))
    .bind(channel)
    .fetch_one(pool)
    .await?;
    Ok(id)
}

async fn seed_dispatch_ledger(
    pool: &PgPool,
    channel: &str,
    user: &str,
) -> Result<(String, Uuid), BoxError> {
    let template_id = seed_template(pool, channel).await?;
    let message_id = format!("{:064x}", Uuid::now_v7().as_u128());
    let cols = store::NewLedger {
        message_id: message_id.clone(),
        user_id: user.to_string(),
        channel: channel.to_string(),
        origin: "api".into(),
        idempotency_key: format!("idem-{message_id}"),
        journey_id: None,
        run_id: None,
        node_id: None,
        journey_version: None,
        template_id: Some(template_id),
        recipient_hash: None,
        provider: "route".into(),
        metadata: json!({"purpose": "transactional"}),
    };
    let mut tx = pool.begin().await?;
    store::insert_ledger_with_routing(&mut tx, &cols, None, true).await?;
    let job_id = store::insert_job(
        &mut tx,
        "delivery.send",
        &json!({"message_id": message_id}),
        Some(&message_id),
        1,
        None,
    )
    .await?
    .ok_or("job insert returned none")?;
    tx.commit().await?;
    Ok((message_id, job_id))
}

async fn ledger_state(
    pool: &PgPool,
    message_id: &str,
) -> Result<
    (
        String,
        Option<String>,
        Option<String>,
        Option<Uuid>,
        Option<String>,
    ),
    BoxError,
> {
    Ok(sqlx::query_as(
        "SELECT status, status_reason, provider, connection_id, provider_message_id \
         FROM delivery.send_ledger WHERE message_id=$1",
    )
    .bind(message_id)
    .fetch_one(pool)
    .await?)
}

async fn response_count(pool: &PgPool, message_id: &str) -> Result<i64, BoxError> {
    Ok(sqlx::query_scalar(
        "SELECT count(*) FROM delivery.provider_responses \
         WHERE source='send' AND record_id=$1",
    )
    .bind(message_id)
    .fetch_one(pool)
    .await?)
}

fn ses_expected_auth(
    secret: &str,
    request: &RecordedRequest,
    endpoint: &str,
) -> Result<String, BoxError> {
    let amz_date = request.header("x-amz-date").ok_or("missing x-amz-date")?;
    let date_stamp = amz_date.get(..8).ok_or("short x-amz-date")?.to_string();
    let config = SesConfig {
        access_key_id: "AKIAENV".into(),
        secret_access_key: secret.into(),
        region: "us-east-1".into(),
        from_email: Some("env-from@example.com".into()),
    };
    let url = format!("{endpoint}/v2/email/outbound-emails");
    let (auth, _, _) = sigv4_headers(
        &config,
        "POST",
        &url,
        request.body.as_bytes(),
        (amz_date, date_stamp),
    );
    Ok(auth)
}

fn twilio_basic(request: &RecordedRequest) -> Result<String, BoxError> {
    let header = request
        .header("authorization")
        .ok_or("missing authorization")?;
    let encoded = header.strip_prefix("Basic ").ok_or("not basic auth")?;
    let decoded = base64::engine::general_purpose::STANDARD.decode(encoded)?;
    Ok(String::from_utf8(decoded)?)
}

#[tokio::test]
async fn environment_channels_bootstrap_dispatch_rotate_and_disable() -> TestResult {
    let guard = EnvGuard::clean();
    let db = TestDb::fresh().await?;
    let cfg = config();
    let server = MockServer::start(mock_handler)?;
    let result: TestResult = async {
        seed_defaults(&db.pool).await?;
        guard.set("OPENENGAGE_PUBLIC_BASE_URL", "https://hooks.example.test");
        guard.set("OPENENGAGE_SES_ACCESS_KEY_ID", "AKIAENV");
        guard.set("OPENENGAGE_SES_SECRET_ACCESS_KEY", "env-ses-secret-v1");
        guard.set("OPENENGAGE_SES_REGION", "us-east-1");
        guard.set("OPENENGAGE_SES_FROM_EMAIL", "env-from@example.com");
        guard.set("OPENENGAGE_SES_ENDPOINT_URL", &server.base_url);
        guard.set("TWILIO_ACCOUNT_SID", "ACENV123");
        guard.set("TWILIO_AUTH_TOKEN", "env-twilio-token-v1");
        guard.set("TWILIO_FROM_NUMBER", "+15550009999");
        guard.set(
            "OPENENGAGE_TWILIO_ENDPOINT_URL",
            &format!("{}/2010-04-01/Accounts/{{sid}}/Messages.json", server.base_url),
        );

        // Bootstrap is deterministic and idempotent.
        let first = bootstrap_environment_channels(&db.pool).await?;
        assert_eq!(first.upserted, 2);
        assert_eq!(first.default_routes_created, 2);
        assert_eq!(first.disabled, 0);
        let connections = list_channel_connections(&db.pool, None).await?;
        let ses = connections
            .iter()
            .find(|c| c.channel == ChannelKind::Email && c.provider_key == "ses")
            .ok_or("SES env connection missing")?;
        let twilio = connections
            .iter()
            .find(|c| c.channel == ChannelKind::Sms && c.provider_key == "twilio")
            .ok_or("Twilio env connection missing")?;
        let ses_id = ses.connection_id;
        let twilio_id = twilio.connection_id;
        for conn in [ses, twilio] {
            assert_eq!(conn.credential_source, "environment");
            assert_eq!(conn.status, "connected");
            assert!(!conn.has_credentials);
            assert_eq!(conn.created_by.as_deref(), Some("environment"));
            assert_eq!(conn.secret_version, 1);
        }
        let stored_config = format!("{} {}", ses.public_config, twilio.public_config);
        for secret in [
            "env-ses-secret-v1",
            "env-twilio-token-v1",
            "credentials_ciphertext",
        ] {
            assert!(!stored_config.contains(secret), "public_config leaked {secret}");
        }
        let raw: Vec<EnvCredentialRow> = sqlx::query_as(
            "SELECT credentials_ciphertext, credentials_nonce, created_by \
             FROM delivery.channel_connections WHERE credential_source='environment' \
             ORDER BY channel",
        )
        .fetch_all(&db.pool)
        .await?;
        assert_eq!(raw.len(), 2);
        for (ciphertext, nonce, created_by) in raw {
            assert!(ciphertext.is_none() && nonce.is_none());
            assert_eq!(created_by, "environment");
        }
        let email_routes = list_channel_routes(&db.pool, Some(ChannelKind::Email)).await?;
        let sms_routes = list_channel_routes(&db.pool, Some(ChannelKind::Sms)).await?;
        assert_eq!(email_routes.len(), 1);
        assert!(email_routes[0].is_default && email_routes[0].enabled);
        assert_eq!(email_routes[0].connection_id, ses_id);
        assert_eq!(sms_routes.len(), 1);
        assert!(sms_routes[0].is_default && sms_routes[0].enabled);
        assert_eq!(sms_routes[0].connection_id, twilio_id);

        let second = bootstrap_environment_channels(&db.pool).await?;
        assert_eq!(second.upserted, 2);
        assert_eq!(second.default_routes_created, 0);
        assert_eq!(second.disabled, 0);
        let after_second = list_channel_connections(&db.pool, None).await?;
        assert_eq!(after_second.len(), 2);
        assert!(after_second.iter().any(|c| c.connection_id == ses_id));
        assert!(after_second.iter().any(|c| c.connection_id == twilio_id));

        let registry = build_registry(&db.pool).await?;
        let user = seed_user(&db.pool, "env@example.com", "+15550001234").await?;
        let (email_msg, email_job) =
            seed_dispatch_ledger(&db.pool, "email", &user).await?;
        let (sms_msg, sms_job) = seed_dispatch_ledger(&db.pool, "sms", &user).await?;
        tick_with_registry(&db.pool, &cfg, &registry).await?;

        let requests = server.requests();
        assert_eq!(requests.len(), 2, "requests: {requests:?}");
        let ses_req = requests
            .iter()
            .find(|r| r.path() == "/v2/email/outbound-emails")
            .ok_or("missing SES request")?
            .clone();
        let twilio_req = requests
            .iter()
            .find(|r| r.path() == "/2010-04-01/Accounts/ACENV123/Messages.json")
            .ok_or("missing Twilio request")?
            .clone();
        assert_eq!(ses_req.method, "POST");
        let ses_auth_v1 = ses_expected_auth("env-ses-secret-v1", &ses_req, &server.base_url)?;
        assert_eq!(ses_req.header("authorization").as_deref(), Some(ses_auth_v1.as_str()));
        assert_ne!(
            ses_req.header("authorization").as_deref(),
            Some(ses_expected_auth("env-ses-secret-v2", &ses_req, &server.base_url)?.as_str())
        );
        let ses_body: Value = serde_json::from_str(&ses_req.body)?;
        assert_eq!(ses_body["FromEmailAddress"], "env-from@example.com");
        assert_eq!(ses_body["Destination"]["ToAddresses"][0], "env@example.com");
        assert_eq!(ses_body["Content"]["Simple"]["Subject"]["Data"], "Hello");
        assert!(
            !ses_req.body.contains("env-ses-secret-v1"),
            "SES request leaked secret"
        );
        let (email_status, _, email_provider, email_conn, email_pm) =
            ledger_state(&db.pool, &email_msg).await?;
        assert_eq!(email_status, "accepted");
        assert_eq!(email_provider.as_deref(), Some("ses"));
        assert_eq!(email_conn, Some(ses_id));
        assert_eq!(email_pm.as_deref(), Some("ses-env-msg-1"));
        let email_attempts = list_send_attempts(&db.pool, &email_msg).await?;
        assert_eq!(email_attempts.len(), 1);
        assert_eq!(email_attempts[0].status, "accepted");
        assert_eq!(email_attempts[0].connection_id, Some(ses_id));
        assert_eq!(response_count(&db.pool, &email_msg).await?, 1);
        let email_job_state: String =
            sqlx::query_scalar("SELECT status FROM delivery.jobs WHERE job_id=$1")
                .bind(email_job)
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(email_job_state, "completed");

        assert_eq!(twilio_req.method, "POST");
        assert_eq!(
            twilio_basic(&twilio_req)?,
            "ACENV123:env-twilio-token-v1"
        );
        assert!(twilio_req.body.contains("From=%2B15550009999"));
        assert!(twilio_req.body.contains("To=%2B15550001234"));
        assert!(twilio_req.body.contains("Body="));
        let callback = format!(
            "StatusCallback=https%3A%2F%2Fhooks.example.test%2Fwebhooks%2Fproviders%2Ftwilio%2F{twilio_id}"
        );
        assert!(
            twilio_req.body.contains(&callback),
            "status callback missing: {}",
            twilio_req.body
        );
        assert!(
            !twilio_req.body.contains("env-twilio-token-v1"),
            "Twilio request leaked secret"
        );
        let (sms_status, _, sms_provider, sms_conn, sms_pm) =
            ledger_state(&db.pool, &sms_msg).await?;
        assert_eq!(sms_status, "accepted");
        assert_eq!(sms_provider.as_deref(), Some("twilio"));
        assert_eq!(sms_conn, Some(twilio_id));
        assert_eq!(sms_pm.as_deref(), Some("SM-env-msg-1"));
        let sms_attempts = list_send_attempts(&db.pool, &sms_msg).await?;
        assert_eq!(sms_attempts.len(), 1);
        assert_eq!(sms_attempts[0].status, "accepted");
        assert_eq!(sms_attempts[0].connection_id, Some(twilio_id));
        assert_eq!(response_count(&db.pool, &sms_msg).await?, 1);
        let sms_job_state: String =
            sqlx::query_scalar("SELECT status FROM delivery.jobs WHERE job_id=$1")
                .bind(sms_job)
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(sms_job_state, "completed");

        // Rotate env secrets at runtime: wire auth changes, DB stays secret-free.
        guard.set("OPENENGAGE_SES_SECRET_ACCESS_KEY", "env-ses-secret-v2");
        guard.set("TWILIO_AUTH_TOKEN", "env-twilio-token-v2");
        let (email_msg2, _) = seed_dispatch_ledger(&db.pool, "email", &user).await?;
        let (sms_msg2, _) = seed_dispatch_ledger(&db.pool, "sms", &user).await?;
        tick_with_registry(&db.pool, &cfg, &registry).await?;
        let rotated_requests = server.requests();
        assert_eq!(rotated_requests.len(), 4, "requests: {rotated_requests:?}");
        let ses_req2 = rotated_requests
            .iter()
            .filter(|r| r.path() == "/v2/email/outbound-emails")
            .nth(1)
            .ok_or("missing rotated SES request")?
            .clone();
        let twilio_req2 = rotated_requests
            .iter()
            .filter(|r| r.path() == "/2010-04-01/Accounts/ACENV123/Messages.json")
            .nth(1)
            .ok_or("missing rotated Twilio request")?
            .clone();
        let ses_auth_v2 = ses_expected_auth("env-ses-secret-v2", &ses_req2, &server.base_url)?;
        assert_eq!(
            ses_req2.header("authorization").as_deref(),
            Some(ses_auth_v2.as_str())
        );
        assert_ne!(
            ses_req2.header("authorization").as_deref(),
            Some(ses_expected_auth("env-ses-secret-v1", &ses_req2, &server.base_url)?.as_str())
        );
        assert_ne!(
            ses_req.header("authorization"),
            ses_req2.header("authorization")
        );
        assert_eq!(
            twilio_basic(&twilio_req2)?,
            "ACENV123:env-twilio-token-v2"
        );
        let (email2_status, _, _, _, email2_pm) =
            ledger_state(&db.pool, &email_msg2).await?;
        assert_eq!(email2_status, "accepted");
        assert_eq!(email2_pm.as_deref(), Some("ses-env-msg-2"));
        let (sms2_status, _, _, _, sms2_pm) = ledger_state(&db.pool, &sms_msg2).await?;
        assert_eq!(sms2_status, "accepted");
        assert_eq!(sms2_pm.as_deref(), Some("SM-env-msg-2"));
        let raw_after: Vec<EnvSecretVersionRow> = sqlx::query_as(
            "SELECT credentials_ciphertext, credentials_nonce, secret_version \
             FROM delivery.channel_connections WHERE credential_source='environment'",
        )
        .fetch_all(&db.pool)
        .await?;
        assert_eq!(raw_after.len(), 2);
        for (ciphertext, nonce, secret_version) in raw_after {
            assert!(ciphertext.is_none() && nonce.is_none());
            assert_eq!(secret_version, 1);
        }

        // Removing env disables connections and routes; dispatch fails without
        // any provider HTTP call.
        guard.clear_all();
        let removed = bootstrap_environment_channels(&db.pool).await?;
        assert_eq!(removed.upserted, 0);
        assert_eq!(removed.disabled, 2);
        assert_eq!(removed.default_routes_created, 0);
        let after_remove = list_channel_connections(&db.pool, None).await?;
        assert_eq!(after_remove.len(), 2);
        assert!(after_remove.iter().all(|c| c.status == "disabled"));
        for channel in [ChannelKind::Email, ChannelKind::Sms] {
            let routes = list_channel_routes(&db.pool, Some(channel)).await?;
            assert_eq!(routes.len(), 1);
            assert!(!routes[0].enabled && !routes[0].is_default);
        }
        let (removed_msg, removed_job) =
            seed_dispatch_ledger(&db.pool, "email", &user).await?;
        tick_with_registry(&db.pool, &cfg, &registry).await?;
        assert_eq!(server.requests().len(), 4, "provider called after env removal");
        assert_eq!(list_send_attempts(&db.pool, &removed_msg).await?.len(), 0);
        let (removed_status, removed_reason, _, _, _) =
            ledger_state(&db.pool, &removed_msg).await?;
        assert_eq!(removed_status, "failed");
        assert_eq!(removed_reason.as_deref(), Some("provider_unavailable"));
        let (job_status, last_error): (String, Option<String>) =
            sqlx::query_as("SELECT status, last_error FROM delivery.jobs WHERE job_id=$1")
                .bind(removed_job)
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(job_status, "dead");
        assert_eq!(last_error.as_deref(), Some("no_healthy_provider"));
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}
