#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! Integration tests against a scripted raw-TCP HTTP server (tokio test).
//! The server records every request (method, path, headers, body) and replies
//! from a FIFO script of canned responses, so retry counts, headers and
//! envelope bytes are asserted exactly. Run: cargo test -p open-engage-sdk

use open_engage_sdk::{
    BatchItem, CallOptions, Client, ClientConfig, ConsentGrant, ConsentInput, Error,
    ReceiptItemStatus, RetryBudget, RetryDecision,
};
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[derive(Debug, Clone)]
struct Recorded {
    method: String,
    path: String,
    headers: Vec<(String, String)>,
    body: Value,
}
impl Recorded {
    fn header(&self, name: &str) -> Option<String> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.clone())
    }
}

#[derive(Clone)]
struct Scripted {
    requests: Arc<Mutex<Vec<Recorded>>>,
    responses: Arc<Mutex<VecDeque<String>>>,
    default_status: u16,
    default_body: String,
}

fn http_response(status: u16, extra_headers: &str, body: &str) -> String {
    let reason = match status {
        200 => "OK",
        201 => "Created",
        202 => "Accepted",
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        409 => "Conflict",
        422 => "Unprocessable Entity",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        _ => "Status",
    };
    // extra_headers, when given, already ends with \r\n.
    format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{extra_headers}\r\n{body}",
        body.len()
    )
}

fn problem_json(code: &str, status: u16, detail: &str) -> String {
    json!({
        "type": format!("https://docs.openengage.dev/problems/{code}"),
        "title": code, "status": status, "detail": detail,
        "instance": "urn:openengage:request:req-42",
        "code": code, "request_id": "req-42", "errors": []
    })
    .to_string()
}

fn ack_json() -> String {
    json!({
        "accepted": true, "duplicate": false, "quarantined": false,
        "event_id": "evt-1", "message_id": "m", "user_id": "u_1",
        "received_at": "2026-12-28T10:00:00Z"
    })
    .to_string()
}

async fn read_request(stream: &mut TcpStream) -> Option<Recorded> {
    let mut buf: Vec<u8> = Vec::new();
    let mut chunk = [0u8; 8192];
    let header_end = loop {
        if let Some(pos) = find(&buf, b"\r\n\r\n") {
            break pos;
        }
        match stream.read(&mut chunk).await {
            Ok(0) => return None,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
            Err(_) => return None,
        }
    };
    let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let mut lines = head.lines();
    let first = lines.next().unwrap_or("");
    let mut parts = first.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let path = parts.next().unwrap_or("").to_string();
    let mut headers = Vec::new();
    let mut content_length = 0usize;
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            let v = v.trim().to_string();
            if k.trim().eq_ignore_ascii_case("content-length") {
                content_length = v.parse().unwrap_or(0);
            }
            headers.push((k.trim().to_string(), v));
        }
    }
    let body_start = header_end + 4;
    while buf.len() < body_start + content_length {
        match stream.read(&mut chunk).await {
            Ok(0) => break,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
            Err(_) => break,
        }
    }
    let body_text =
        String::from_utf8_lossy(&buf[body_start..(body_start + content_length).min(buf.len())])
            .to_string();
    let body: Value = serde_json::from_str(&body_text).unwrap_or(Value::Null);
    Some(Recorded {
        method,
        path,
        headers,
        body,
    })
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn server_with(responses: Vec<String>) -> (Scripted, String) {
    let scripted = Scripted {
        requests: Arc::new(Mutex::new(Vec::new())),
        responses: Arc::new(Mutex::new(responses.into_iter().collect::<VecDeque<_>>())),
        default_status: 200,
        default_body: ack_json(),
    };
    // Serve on a dedicated runtime thread (sync setup helper used by #[tokio::test]s).
    let (tx, rx) = std::sync::mpsc::channel::<String>();
    let s = scripted.clone();
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async move {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let _ = tx.send(format!("http://{addr}"));
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let s = s.clone();
                tokio::spawn(async move {
                    loop {
                        let Some(req) = read_request(&mut stream).await else {
                            break;
                        };
                        s.requests.lock().unwrap().push(req);
                        let resp = s.responses.lock().unwrap().pop_front().unwrap_or_else(|| {
                            http_response(s.default_status, "", &s.default_body)
                        });
                        if stream.write_all(resp.as_bytes()).await.is_err() {
                            break;
                        }
                        let _ = stream.flush().await;
                    }
                });
            }
        });
    });
    (scripted, rx.recv().unwrap())
}

fn client_for(base: &str) -> Client {
    Client::new(ClientConfig {
        base_url: Some(base.to_string()),
        write_key: "oe_test_secret".to_string(),
        max_retries: 3,
        ..ClientConfig::default()
    })
}
fn requests(s: &Scripted) -> Vec<Recorded> {
    s.requests.lock().unwrap().clone()
}

#[tokio::test]
async fn identify_sends_x_write_key_and_envelope() {
    let (srv, base) = server_with(vec![http_response(200, "", &ack_json())]);
    let c = client_for(&base);
    let ack = c.identify("u_1", json!({ "plan": "pro" })).await.unwrap();
    assert!(ack.accepted);
    let reqs = requests(&srv);
    assert_eq!(reqs.len(), 1);
    assert_eq!(reqs[0].method, "POST");
    assert_eq!(reqs[0].path, "/v1/identify");
    assert_eq!(
        reqs[0].header("x-write-key").as_deref(),
        Some("oe_test_secret")
    );
    let b = &reqs[0].body;
    assert_eq!(b["type"], "identify");
    assert_eq!(b["userId"], "u_1");
    assert_eq!(b["traits"], json!({ "plan": "pro" }));
    assert_eq!(b["context"]["library"]["name"], "openengage-server-rust");
    let mid = b["messageId"].as_str().unwrap();
    assert_eq!(&mid[14..15], "7", "UUIDv7 version nibble");
}

#[tokio::test]
async fn generated_message_ids_distinct_per_call_and_stable_on_retry() {
    let (srv, base) = server_with(vec![
        http_response(500, "", &problem_json("internal_error", 500, "boom")),
        http_response(200, "", &ack_json()),
        http_response(200, "", &ack_json()),
    ]);
    let c = client_for(&base);
    c.track("u_1", "ev_one", json!({})).await.unwrap();
    c.track("u_1", "ev_two", json!({})).await.unwrap();
    let reqs = requests(&srv);
    assert_eq!(reqs.len(), 3);
    let id1 = reqs[0].body["messageId"].clone();
    assert_eq!(reqs[1].body["messageId"], id1, "retry reuses messageId");
    assert_eq!(
        reqs[0].body["timestamp"], reqs[1].body["timestamp"],
        "retry reuses original timestamp"
    );
    assert_ne!(reqs[2].body["messageId"], id1, "new call, new id");
}

#[tokio::test]
async fn problem_400_no_retry_typed_fields() {
    let (srv, base) = server_with(vec![http_response(
        400,
        "",
        &problem_json("invalid_payload", 400, "bad event"),
    )]);
    let c = client_for(&base);
    let err = c.track("u_1", "ev", json!({})).await.unwrap_err();
    match err {
        Error::Problem(p) => {
            assert_eq!(p.code, "invalid_payload");
            assert_eq!(p.status, 400);
            assert_eq!(p.detail, "bad event");
            assert_eq!(p.request_id, "req-42");
            assert_eq!(
                p.type_,
                "https://docs.openengage.dev/problems/invalid_payload"
            );
        }
        other => panic!("expected Problem, got {other:?}"),
    }
    assert_eq!(requests(&srv).len(), 1, "4xx must not retry");
}

#[tokio::test]
async fn read_key_403_insufficient_scope_once() {
    let (srv, base) = server_with(vec![http_response(
        403,
        "",
        &problem_json("insufficient_scope", 403, "missing ingest:write"),
    )]);
    let c = client_for(&base);
    let err = c.track("u_1", "ev", json!({})).await.unwrap_err();
    match err {
        Error::Problem(p) => assert_eq!(p.code, "insufficient_scope"),
        other => panic!("expected Problem, got {other:?}"),
    }
    assert_eq!(requests(&srv).len(), 1);
}

#[tokio::test]
async fn duplicate_409_surfaced_without_retry() {
    let (srv, base) = server_with(vec![http_response(
        409,
        "",
        &problem_json("duplicate_event", 409, "dup"),
    )]);
    let c = client_for(&base);
    let err = c.track("u_1", "ev", json!({})).await.unwrap_err();
    match err {
        Error::Problem(p) => assert_eq!(p.code, "duplicate_event"),
        other => panic!("expected Problem, got {other:?}"),
    }
    assert_eq!(requests(&srv).len(), 1);
}

#[tokio::test]
async fn retries_500_then_succeeds_three_attempts() {
    let (srv, base) = server_with(vec![
        http_response(500, "", &problem_json("internal_error", 500, "x")),
        http_response(500, "", &problem_json("internal_error", 500, "x")),
        http_response(200, "", &ack_json()),
    ]);
    let c = client_for(&base);
    let start = Instant::now();
    c.track("u_1", "ev", json!({})).await.unwrap();
    assert_eq!(requests(&srv).len(), 3);
    // backoff floor: attempt0 >= 1000ms
    assert!(start.elapsed() >= Duration::from_millis(1000));
}

#[tokio::test]
async fn retry_after_429_honoured() {
    let (srv, base) = server_with(vec![
        http_response(
            429,
            "Retry-After: 1\r\n",
            &problem_json("rate_limited", 429, "slow down"),
        ),
        http_response(200, "", &ack_json()),
    ]);
    let c = client_for(&base);
    let start = Instant::now();
    c.track("u_1", "ev", json!({})).await.unwrap();
    assert!(
        start.elapsed() >= Duration::from_secs(1),
        "waited Retry-After"
    );
    assert_eq!(requests(&srv).len(), 2);
}

#[tokio::test]
async fn batch_requires_a_complete_receipt() {
    for body in [
        "{}",
        r#"{"received":1,"accepted":0,"duplicates":0,"rejected":0}"#,
    ] {
        let (_server, base) = server_with(vec![http_response(202, "", body)]);
        let result = client_for(&base)
            .batch(vec![BatchItem::track("u_1", "ev", json!({}))])
            .await;
        assert!(matches!(result, Err(Error::Problem(p)) if p.code == "invalid_response"));
    }
}

#[tokio::test]
async fn batch_chunks_at_250_and_rebases_indexes() {
    let chunk1 = json!({"request_id":"r1","received":250,"accepted":250,"duplicates":0,"rejected":0,"errors":[]}).to_string();
    let chunk2 = json!({"request_id":"r2","received":10,"accepted":9,"duplicates":0,"rejected":1,"errors":[{"index":0,"messageId":"m250","field":"event","code":"invalid_payload","message":"bad"}]}).to_string();
    let (srv, base) = server_with(vec![
        http_response(202, "", &chunk1),
        http_response(202, "", &chunk2),
    ]);
    let c = client_for(&base);
    let items: Vec<BatchItem> = (0..260)
        .map(|i| BatchItem::track("u_1", "ev", json!({ "i": i })).with_message_id(&format!("m{i}")))
        .collect();
    let res = c.batch(items).await.unwrap();
    assert_eq!(res.received, 260);
    assert_eq!(res.accepted, 259);
    assert_eq!(res.rejected, 1);
    assert_eq!(res.errors.len(), 1);
    assert_eq!(
        res.errors[0].index, 250,
        "index re-based to original position"
    );
    let reqs = requests(&srv);
    assert_eq!(reqs.len(), 2);
    assert_eq!(reqs[0].body["batch"].as_array().unwrap().len(), 250);
    assert_eq!(reqs[1].body["batch"].as_array().unwrap().len(), 10);
    assert_eq!(
        reqs[0].header("x-write-key").as_deref(),
        Some("oe_test_secret")
    );
}

#[tokio::test]
async fn batch_oversized_item_reported_mates_succeed() {
    let ok =
        json!({"request_id":"r","received":2,"accepted":2,"duplicates":0,"rejected":0,"errors":[]})
            .to_string();
    let (srv, base) = server_with(vec![http_response(202, "", &ok)]);
    let c = client_for(&base);
    let items = vec![
        BatchItem::track("u_1", "ev", json!({})).with_message_id("good1"),
        BatchItem::track("u_1", "ev", json!({ "blob": "x".repeat(40000) })).with_message_id("big"),
        BatchItem::track("u_1", "ev", json!({})).with_message_id("good2"),
    ];
    let res = c.batch(items).await.unwrap();
    assert_eq!(res.accepted, 2);
    assert_eq!(res.rejected, 1);
    assert_eq!(res.errors[0].index, 1);
    assert_eq!(res.errors[0].code, "payload_too_large");
    let reqs = requests(&srv);
    assert_eq!(reqs.len(), 1);
    let sent_ids: Vec<&str> = reqs[0].body["batch"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["messageId"].as_str().unwrap())
        .collect();
    assert_eq!(
        sent_ids,
        vec!["good1", "good2"],
        "oversized item never sent"
    );
}

#[tokio::test]
async fn consent_sequential_stop_on_first_error_with_partial() {
    let rec = json!({"consent_id":"c1","user_id":"usr_1","channel":"email","purpose":"marketing","status":"granted","source":"api","occurred_at":"2026-12-28T09:30:00Z","recorded_at":"2026-12-28T09:30:00Z"}).to_string();
    let (srv, base) = server_with(vec![
        http_response(201, "", &rec),
        http_response(
            403,
            "",
            &problem_json("insufficient_scope", 403, "missing admin"),
        ),
    ]);
    let c = client_for(&base);
    let input = ConsentInput {
        grants: vec![
            ConsentGrant::new("email", "marketing", "granted"),
            ConsentGrant::new("sms", "marketing", "granted"),
            ConsentGrant::new("webhook", "analytics", "denied"),
        ],
    };
    let err = c.consent("usr_1", input).await.unwrap_err();
    match err {
        Error::ConsentPartial {
            completed,
            completed_count,
            total,
            problem,
        } => {
            assert_eq!(completed_count, 1);
            assert_eq!(completed.len(), 1);
            assert_eq!(total, 3);
            assert_eq!(problem.code, "insufficient_scope");
            assert_eq!(completed[0].channel, "email");
        }
        other => panic!("expected ConsentPartial, got {other:?}"),
    }
    let reqs = requests(&srv);
    assert_eq!(reqs.len(), 2, "third grant never sent after failure");
    assert_eq!(reqs[0].path, "/v1/profiles/usr_1/consents");
    assert_eq!(
        reqs[0].header("authorization").as_deref(),
        Some("Bearer oe_test_secret")
    );
    assert_eq!(reqs[0].body["channel"], "email");
}

#[tokio::test]
async fn consent_success_returns_all_records() {
    let rec = json!({"consent_id":"c1","user_id":"usr_1","channel":"email","purpose":"marketing","status":"granted","recorded_at":"2026-12-28T09:30:00Z"}).to_string();
    let (srv, base) = server_with(vec![
        http_response(201, "", &rec),
        http_response(201, "", &rec),
    ]);
    let c = client_for(&base);
    let out = c
        .consent(
            "usr_1",
            ConsentInput::from(vec![
                ConsentGrant::new("email", "marketing", "granted"),
                ConsentGrant::new("sms", "marketing", "denied"),
            ]),
        )
        .await
        .unwrap();
    assert_eq!(out.len(), 2);
    assert_eq!(requests(&srv).len(), 2);
}

#[tokio::test]
async fn flush_and_reset_are_noop_no_network() {
    let (srv, base) = server_with(vec![]);
    let c = client_for(&base);
    let f = c.flush().await;
    assert_eq!((f.sent, f.duplicates, f.rejected), (0, 0, 0));
    assert!(f.errors.is_empty());
    c.reset().await;
    assert_eq!(requests(&srv).len(), 0);
}

#[tokio::test]
async fn concurrent_calls_on_cloned_client() {
    let (srv, base) = server_with(vec![]); // default 200 ack for every request
    let c = client_for(&base);
    let mut handles = Vec::new();
    for i in 0..32 {
        let cc = c.clone();
        handles.push(tokio::spawn(async move {
            cc.track("u_1", "ev", json!({ "i": i })).await
        }));
    }
    for h in handles {
        let r = h.await.unwrap().unwrap();
        assert!(r.accepted);
    }
    assert_eq!(requests(&srv).len(), 32);
}

#[tokio::test]
async fn alias_wire_shape_previous_first() {
    let (srv, base) = server_with(vec![http_response(200, "", &ack_json())]);
    let c = client_for(&base);
    c.alias("anon_old", "u_new").await.unwrap();
    let reqs = requests(&srv);
    assert_eq!(reqs[0].path, "/v1/alias");
    assert_eq!(reqs[0].body["userId"], "u_new");
    assert_eq!(reqs[0].body["previousId"], "anon_old");
    assert_eq!(reqs[0].body["type"], "alias");
}

#[tokio::test]
async fn group_and_screen_and_page_envelopes() {
    let (srv, base) = server_with(vec![]); // default 200 ack
    let c = client_for(&base);
    c.group("u_1", "g_1", json!({ "name": "Initech" }))
        .await
        .unwrap();
    c.screen("u_1", Some("Home"), json!({})).await.unwrap();
    c.page("u_1", Some("Product"), json!({ "path": "/p" }))
        .await
        .unwrap();
    let reqs = requests(&srv);
    assert_eq!(reqs[0].path, "/v1/group");
    assert_eq!(reqs[0].body["groupId"], "g_1");
    assert_eq!(reqs[0].body["traits"]["name"], "Initech");
    assert_eq!(reqs[1].path, "/v1/screen");
    assert_eq!(reqs[1].body["name"], "Home");
    assert_eq!(reqs[2].path, "/v1/page");
    assert_eq!(reqs[2].body["name"], "Product");
    assert_eq!(reqs[2].body["properties"]["path"], "/p");
}

fn client_no_retries(base: &str) -> Client {
    Client::new(ClientConfig {
        base_url: Some(base.to_string()),
        write_key: "oe_test_secret".to_string(),
        max_retries: 0,
        ..ClientConfig::default()
    })
}

fn wire_fixture() -> Value {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../crates/contracts/fixtures/wire.json");
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

fn accepted_v2(ids: &[String]) -> String {
    let results: Vec<Value> = ids
        .iter()
        .enumerate()
        .map(|(i, id)| {
            json!({
                "index": i,
                "messageId": id,
                "status": "accepted",
                "code": null
            })
        })
        .collect();
    json!({
        "request_id": "req-chunk",
        "received": ids.len(),
        "accepted": ids.len(),
        "duplicates": 0,
        "rejected": 0,
        "receipt_version": 2,
        "results": results,
        "errors": []
    })
    .to_string()
}

#[tokio::test]
async fn single_call_options_preserve_id_timestamp_context_and_retry_envelope() {
    let (srv, base) = server_with(vec![
        http_response(500, "", &problem_json("internal_error", 500, "boom")),
        http_response(200, "", &ack_json()),
    ]);
    let c = client_for(&base);
    let opts = CallOptions::new()
        .with_message_id("order-evt-1")
        .with_timestamp("2026-12-28T10:00:00Z")
        .with_context(json!({ "tenant": "acme" }))
        .with_integrations(json!({ "warehouse": true }));
    c.track_with("u_1", "order_completed", json!({ "order_id": "o_1" }), opts)
        .await
        .unwrap();
    let reqs = requests(&srv);
    assert_eq!(reqs.len(), 2);
    for req in &reqs {
        assert_eq!(req.body["messageId"], "order-evt-1");
        assert_eq!(req.body["timestamp"], "2026-12-28T10:00:00Z");
        assert_eq!(req.body["context"]["tenant"], "acme");
        assert_eq!(
            req.body["context"]["library"]["name"],
            "openengage-server-rust"
        );
        assert_eq!(req.body["integrations"]["warehouse"], true);
    }
    assert_eq!(reqs[0].body, reqs[1].body, "retry body is byte-stable");
}

#[tokio::test]
async fn send_item_anonymous_with_options_and_batch_header_absent_on_single() {
    let (srv, base) = server_with(vec![http_response(200, "", &ack_json())]);
    let c = client_for(&base);
    let item = BatchItem::track("u_1", "ev", json!({})).with_anonymous_id("anon_1");
    c.send_item(
        item,
        CallOptions::new()
            .with_message_id("anon-evt-1")
            .with_timestamp("2026-12-28T10:00:00Z"),
    )
    .await
    .unwrap();
    let reqs = requests(&srv);
    assert_eq!(reqs.len(), 1);
    assert_eq!(reqs[0].path, "/v1/track");
    assert_eq!(reqs[0].body["anonymousId"], "anon_1");
    assert_eq!(reqs[0].body["messageId"], "anon-evt-1");
    assert_eq!(reqs[0].body["timestamp"], "2026-12-28T10:00:00Z");
    assert!(reqs[0].header("x-openengage-receipt-version").is_none());
}

#[tokio::test]
async fn single_empty_and_missing_2xx_are_never_positive_acks() {
    let (srv, base) = server_with(vec![
        http_response(200, "", ""),
        http_response(200, "", "{}"),
        http_response(200, "", r#"{"accepted":"yes"}"#),
        http_response(200, "", r#"[1,2]"#),
        http_response(200, "", "not json"),
    ]);
    let c = client_for(&base);
    for _ in 0..5 {
        let err = c.track("u_1", "ev", json!({})).await.unwrap_err();
        assert!(
            matches!(err, Error::Problem(ref p) if p.code == "invalid_response"),
            "expected invalid_response, got {err:?}"
        );
    }
    assert_eq!(requests(&srv).len(), 5, "malformed 2xx is not retried");
}

#[tokio::test]
async fn single_202_quarantine_carries_typed_errors_and_409_duplicate_is_typed() {
    let quarantine = json!({
        "accepted": false,
        "duplicate": false,
        "quarantined": true,
        "event_id": "evt-9",
        "message_id": "m-quar",
        "user_id": "u_1",
        "received_at": "2026-12-28T10:00:00Z",
        "errors": [
            { "field": "properties.price", "code": "schema_violation", "message": "expected number" }
        ]
    })
    .to_string();
    let (srv, base) = server_with(vec![http_response(202, "", &quarantine)]);
    let c = client_for(&base);
    let ack = c
        .track_with(
            "u_1",
            "order_completed",
            json!({ "price": "bad" }),
            CallOptions::new().with_message_id("m-quar"),
        )
        .await
        .unwrap();
    assert!(!ack.accepted);
    assert!(ack.quarantined);
    assert_eq!(ack.message_id.as_deref(), Some("m-quar"));
    assert_eq!(ack.errors.len(), 1);
    assert_eq!(ack.errors[0].field, "properties.price");
    assert_eq!(ack.errors[0].code, "schema_violation");
    assert_eq!(ack.errors[0].message, "expected number");
    assert_eq!(requests(&srv).len(), 1);

    let dup = json!({
        "type": "https://docs.openengage.dev/problems/duplicate_event",
        "title": "Duplicate",
        "status": 409,
        "detail": "already accepted",
        "instance": "urn:openengage:request:req-dup",
        "code": "duplicate_event",
        "request_id": "req-dup",
        "errors": [
            { "field": "messageId", "code": "duplicate_event", "message": "event already accepted" }
        ]
    })
    .to_string();
    let (srv, base) = server_with(vec![http_response(409, "", &dup)]);
    let c = client_for(&base);
    let err = c
        .track_with(
            "u_1",
            "ev",
            json!({}),
            CallOptions::new().with_message_id("m-dup"),
        )
        .await
        .unwrap_err();
    match err {
        Error::Problem(p) => {
            assert_eq!(p.code, "duplicate_event");
            assert_eq!(p.status, 409);
            assert_eq!(p.errors.len(), 1);
            assert_eq!(p.errors[0].field, "messageId");
            assert_eq!(p.errors[0].code, "duplicate_event");
        }
        other => panic!("expected typed duplicate_event Problem, got {other:?}"),
    }
    assert_eq!(requests(&srv).len(), 1, "single duplicate never retries");
}

#[tokio::test]
async fn batch_negotiates_v2_and_applies_shared_partial_fixture() {
    let wire = wire_fixture();
    let v2 = &wire["receipts_v2"];
    let ids: Vec<String> = v2["message_ids"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect();
    let partial = v2["partial"].to_string();
    let (srv, base) = server_with(vec![http_response(202, "", &partial)]);
    let c = client_for(&base);
    let items: Vec<BatchItem> = ids
        .iter()
        .enumerate()
        .map(|(i, id)| BatchItem::track("u_1", "ev", json!({ "i": i })).with_message_id(id))
        .collect();
    let outcome = c.batch_with_outcomes(items).await;
    assert!(outcome.problem.is_none());
    assert!(outcome.is_complete());
    assert!(outcome.ambiguous.is_empty());
    assert!(outcome.unattempted.is_empty());
    assert_eq!(outcome.result.received, 4);
    assert_eq!(outcome.result.accepted, 2);
    assert_eq!(outcome.result.duplicates, 1);
    assert_eq!(outcome.result.rejected, 1);
    assert_eq!(outcome.result.errors.len(), 3);
    assert_eq!(outcome.result.errors[0].field, "");
    assert_eq!(outcome.result.errors[2].field, "properties.price");
    assert_eq!(outcome.confirmed.len(), 4);
    assert_eq!(outcome.confirmed[0].status, ReceiptItemStatus::Accepted);
    assert_eq!(outcome.confirmed[0].code, None);
    assert_eq!(outcome.confirmed[1].status, ReceiptItemStatus::Accepted);
    assert_eq!(
        outcome.confirmed[1].code.as_deref(),
        Some("identity_quarantined"),
        "identity_quarantined is accepted with warning"
    );
    assert_eq!(outcome.confirmed[2].status, ReceiptItemStatus::Duplicate);
    assert_eq!(
        outcome.confirmed[2].code.as_deref(),
        Some("duplicate_event")
    );
    assert_eq!(outcome.confirmed[3].status, ReceiptItemStatus::Rejected);
    assert_eq!(
        outcome.confirmed[3].code.as_deref(),
        Some("schema_violation")
    );
    let reqs = requests(&srv);
    assert_eq!(reqs.len(), 1);
    assert_eq!(
        reqs[0].header("x-openengage-receipt-version").as_deref(),
        Some("2"),
        "batch negotiates receipt v2"
    );
}

#[tokio::test]
async fn v2_invalid_fixtures_leave_every_row_ambiguous_and_never_retry() {
    let wire = wire_fixture();
    let v2 = &wire["receipts_v2"];
    let ids = [
        "m-100".to_string(),
        "m-101".to_string(),
        "m-100".to_string(),
    ];
    for key in ["invalid_index", "invalid_id"] {
        let body = v2[key].to_string();
        let (srv, base) = server_with(vec![http_response(202, "", &body)]);
        let c = client_no_retries(&base);
        let items: Vec<BatchItem> = ids
            .iter()
            .map(|id| BatchItem::track("u_1", "ev", json!({})).with_message_id(id))
            .collect();
        let outcome = c.batch_with_outcomes(items).await;
        assert!(outcome.confirmed.is_empty(), "{key} closes no rows");
        assert_eq!(outcome.ambiguous.len(), 3, "{key} keeps all rows ambiguous");
        assert_eq!(
            outcome
                .ambiguous
                .iter()
                .map(|a| a.message_id.as_str())
                .collect::<Vec<_>>(),
            vec!["m-100", "m-101", "m-100"],
            "{key} preserves original IDs and indexes"
        );
        assert_eq!(
            outcome
                .ambiguous
                .iter()
                .map(|a| a.index)
                .collect::<Vec<_>>(),
            vec![0, 1, 2]
        );
        assert_eq!(
            outcome.problem.as_ref().map(|p| p.code.as_str()),
            Some("invalid_response")
        );
        assert!(outcome.unattempted.is_empty());
        assert_eq!(requests(&srv).len(), 1, "{key} is not retried");
    }
}

#[tokio::test]
async fn v2_contradictory_codes_errors_and_partial_v2_fields_are_invalid() {
    let item = vec![BatchItem::track("u_1", "ev", json!({})).with_message_id("m-1")];
    let valid_result =
        json!([{ "index": 0, "messageId": "m-1", "status": "accepted", "code": null }]);
    let cases: Vec<(&str, Value)> = vec![
        (
            "missing code key on accepted",
            json!({"received":1,"accepted":1,"duplicates":0,"rejected":0,"receipt_version":2,"results":[{"index":0,"messageId":"m-1","status":"accepted"}],"errors":[]}),
        ),
        (
            "duplicate with wrong code",
            json!({"received":1,"accepted":0,"duplicates":1,"rejected":0,"receipt_version":2,"results":[{"index":0,"messageId":"m-1","status":"duplicate","code":"id_conflict"}],"errors":[{"index":0,"messageId":"m-1","code":"id_conflict"}]}),
        ),
        (
            "rejected with null code",
            json!({"received":1,"accepted":0,"duplicates":0,"rejected":1,"receipt_version":2,"results":[{"index":0,"messageId":"m-1","status":"rejected","code":null}],"errors":[{"index":0,"messageId":"m-1","code":"schema_violation"}]}),
        ),
        (
            "rejected with quarantined warning code",
            json!({"received":1,"accepted":0,"duplicates":0,"rejected":1,"receipt_version":2,"results":[{"index":0,"messageId":"m-1","status":"rejected","code":"identity_quarantined"}],"errors":[{"index":0,"messageId":"m-1","code":"identity_quarantined"}]}),
        ),
        (
            "accepted with plain error code",
            json!({"received":1,"accepted":1,"duplicates":0,"rejected":0,"receipt_version":2,"results":[{"index":0,"messageId":"m-1","status":"accepted","code":"schema_violation"}],"errors":[{"index":0,"messageId":"m-1","code":"schema_violation"}]}),
        ),
        (
            "missing error for duplicate",
            json!({"received":1,"accepted":0,"duplicates":1,"rejected":0,"receipt_version":2,"results":[{"index":0,"messageId":"m-1","status":"duplicate","code":"duplicate_event"}],"errors":[]}),
        ),
        (
            "missing error for rejected",
            json!({"received":1,"accepted":0,"duplicates":0,"rejected":1,"receipt_version":2,"results":[{"index":0,"messageId":"m-1","status":"rejected","code":"id_conflict"}],"errors":[]}),
        ),
        (
            "missing warning error for quarantine",
            json!({"received":1,"accepted":1,"duplicates":0,"rejected":0,"receipt_version":2,"results":[{"index":0,"messageId":"m-1","status":"accepted","code":"identity_quarantined"}],"errors":[]}),
        ),
        (
            "contradictory error code",
            json!({"received":1,"accepted":0,"duplicates":0,"rejected":1,"receipt_version":2,"results":[{"index":0,"messageId":"m-1","status":"rejected","code":"id_conflict"}],"errors":[{"index":0,"messageId":"m-1","code":"schema_violation"}]}),
        ),
        (
            "error messageId mismatch",
            json!({"received":1,"accepted":0,"duplicates":0,"rejected":1,"receipt_version":2,"results":[{"index":0,"messageId":"m-1","status":"rejected","code":"id_conflict"}],"errors":[{"index":0,"messageId":"m-other","code":"id_conflict"}]}),
        ),
        (
            "error index out of range",
            json!({"received":1,"accepted":0,"duplicates":0,"rejected":1,"receipt_version":2,"results":[{"index":0,"messageId":"m-1","status":"rejected","code":"id_conflict"}],"errors":[{"index":1,"messageId":"m-1","code":"id_conflict"}]}),
        ),
        (
            "receipt_version without results",
            json!({"received":1,"accepted":1,"duplicates":0,"rejected":0,"receipt_version":2,"errors":[]}),
        ),
        (
            "results without receipt_version",
            json!({"received":1,"accepted":1,"duplicates":0,"rejected":0,"results":valid_result,"errors":[]}),
        ),
    ];
    for (name, body) in cases {
        let (srv, base) = server_with(vec![http_response(202, "", &body.to_string())]);
        let c = client_no_retries(&base);
        let outcome = c.batch_with_outcomes(item.clone()).await;
        assert!(outcome.confirmed.is_empty(), "{name}: no row may close");
        assert_eq!(outcome.ambiguous.len(), 1, "{name}: row stays ambiguous");
        assert_eq!(outcome.ambiguous[0].message_id, "m-1");
        assert_eq!(
            outcome.problem.as_ref().map(|p| p.code.as_str()),
            Some("invalid_response"),
            "{name}"
        );
        assert_eq!(requests(&srv).len(), 1, "{name}: no internal retry");
    }
}

#[tokio::test]
async fn v2_id_conflict_is_terminal_rejected_not_duplicate_or_success() {
    let body = json!({
        "request_id": "req-conflict",
        "received": 1,
        "accepted": 0,
        "duplicates": 0,
        "rejected": 1,
        "receipt_version": 2,
        "results": [
            { "index": 0, "messageId": "m-conflict", "status": "rejected", "code": "id_conflict" }
        ],
        "errors": [
            {
                "index": 0,
                "messageId": "m-conflict",
                "field": "messageId",
                "code": "id_conflict",
                "message": "messageId already accepted with different content"
            }
        ]
    })
    .to_string();
    let (srv, base) = server_with(vec![http_response(202, "", &body)]);
    let c = client_no_retries(&base);
    let outcome = c
        .batch_with_outcomes(vec![
            BatchItem::track("u_1", "ev", json!({})).with_message_id("m-conflict")
        ])
        .await;
    assert!(outcome.problem.is_none());
    assert_eq!(outcome.confirmed.len(), 1);
    let only = &outcome.confirmed[0];
    assert_eq!(only.status, ReceiptItemStatus::Rejected);
    assert_eq!(only.code.as_deref(), Some("id_conflict"));
    assert_ne!(only.status, ReceiptItemStatus::Duplicate);
    assert_ne!(only.status, ReceiptItemStatus::Accepted);
    assert!(outcome.ambiguous.is_empty());
    assert_eq!(outcome.result.accepted, 0);
    assert_eq!(outcome.result.duplicates, 0);
    assert_eq!(outcome.result.rejected, 1);
    assert_eq!(outcome.result.errors.len(), 1);
    assert_eq!(outcome.result.errors[0].code, "id_conflict");
    assert_eq!(
        requests(&srv).len(),
        1,
        "id_conflict is terminal and never auto-retried"
    );
}

#[tokio::test]
async fn multi_field_schema_rejections_settle_once_for_v1_and_v2() {
    let errors = json!([
        { "index": 0, "messageId": "m-schema", "field": "properties.order_id", "code": "schema_violation", "message": "expected string" },
        { "index": 0, "messageId": "m-schema", "field": "properties.total", "code": "schema_violation", "message": "expected number" }
    ]);
    let bodies = [
        json!({
            "request_id": "req-v1-schema",
            "received": 1,
            "accepted": 0,
            "duplicates": 0,
            "rejected": 1,
            "errors": errors
        }),
        json!({
            "request_id": "req-v2-schema",
            "received": 1,
            "accepted": 0,
            "duplicates": 0,
            "rejected": 1,
            "receipt_version": 2,
            "results": [
                { "index": 0, "messageId": "m-schema", "status": "rejected", "code": "schema_violation" }
            ],
            "errors": errors
        }),
    ];
    for body in bodies {
        let (srv, base) = server_with(vec![http_response(202, "", &body.to_string())]);
        let c = client_no_retries(&base);
        let outcome = c
            .batch_with_outcomes(vec![
                BatchItem::track("u_1", "order_completed", json!({})).with_message_id("m-schema")
            ])
            .await;
        assert!(outcome.problem.is_none());
        assert!(outcome.is_complete());
        assert_eq!(outcome.confirmed.len(), 1);
        assert_eq!(outcome.confirmed[0].status, ReceiptItemStatus::Rejected);
        assert_eq!(
            outcome.confirmed[0].code.as_deref(),
            Some("schema_violation")
        );
        assert_eq!(outcome.result.rejected, 1);
        assert_eq!(outcome.result.errors.len(), 2, "field errors preserved");
        assert_eq!(outcome.result.errors[0].field, "properties.order_id");
        assert_eq!(outcome.result.errors[1].field, "properties.total");
        assert_eq!(requests(&srv).len(), 1, "settled once, no retry");
    }
}

#[tokio::test]
async fn v1_fallback_valid_only_when_both_v2_fields_absent_and_indexes_valid() {
    let wire = wire_fixture();
    let partial = wire["receipts"]["partial"].to_string();
    let ids = ["p0", "p1", "p2"];
    let items: Vec<BatchItem> = ids
        .iter()
        .map(|id| BatchItem::track("u_1", "ev", json!({})).with_message_id(id))
        .collect();
    let (srv, base) = server_with(vec![http_response(202, "", &partial)]);
    let c = client_no_retries(&base);
    let outcome = c.batch_with_outcomes(items).await;
    assert!(outcome.problem.is_none());
    assert!(outcome.is_complete());
    assert_eq!(outcome.result.accepted, 1);
    assert_eq!(outcome.result.duplicates, 1);
    assert_eq!(outcome.result.rejected, 1);
    assert_eq!(outcome.result.errors.len(), 1);
    assert_eq!(outcome.confirmed.len(), 3);
    assert_eq!(outcome.confirmed[2].status, ReceiptItemStatus::Rejected);
    assert_eq!(
        outcome.confirmed[2].code.as_deref(),
        Some("schema_violation")
    );
    assert_eq!(requests(&srv).len(), 1);

    let bad_v1 = json!({
        "request_id": "req-v1-bad",
        "received": 3,
        "accepted": 2,
        "duplicates": 0,
        "rejected": 1,
        "errors": [
            { "index": 3, "messageId": "p3", "code": "schema_violation", "message": "out of range" }
        ]
    })
    .to_string();
    let (srv, base) = server_with(vec![http_response(202, "", &bad_v1)]);
    let c = client_no_retries(&base);
    let outcome = c
        .batch_with_outcomes(vec![
            BatchItem::track("u_1", "ev", json!({})).with_message_id("p0")
        ])
        .await;
    assert!(outcome.confirmed.is_empty());
    assert_eq!(outcome.ambiguous.len(), 1);
    assert_eq!(
        outcome.problem.as_ref().map(|p| p.code.as_str()),
        Some("invalid_response")
    );
    assert_eq!(requests(&srv).len(), 1);
}

#[tokio::test]
async fn batch_partial_second_chunk_ack_loss_preserves_ids_and_skips_rest() {
    let items: Vec<BatchItem> = (0..501)
        .map(|i| BatchItem::track("u_1", "ev", json!({ "i": i })).with_message_id(&format!("m{i}")))
        .collect();
    let chunk1_ids: Vec<String> = (0..250).map(|i| format!("m{i}")).collect();
    let chunk1 = accepted_v2(&chunk1_ids);
    // Second chunk's 202 body is a malformed receipt (ACK lost/corrupted).
    let (srv, base) = server_with(vec![
        http_response(202, "", &chunk1),
        http_response(202, "", "{}"),
    ]);
    let c = client_no_retries(&base);
    let outcome = c.batch_with_outcomes(items.clone()).await;
    assert_eq!(outcome.confirmed.len(), 250);
    assert_eq!(
        outcome
            .confirmed
            .iter()
            .map(|c| c.index)
            .collect::<Vec<_>>(),
        (0..250).collect::<Vec<_>>()
    );
    assert_eq!(outcome.ambiguous.len(), 250);
    assert_eq!(
        outcome
            .ambiguous
            .iter()
            .map(|a| a.index)
            .collect::<Vec<_>>(),
        (250..500).collect::<Vec<_>>()
    );
    assert_eq!(outcome.ambiguous[0].message_id, "m250");
    assert_eq!(outcome.ambiguous[0].chunk, 1);
    assert_eq!(outcome.unattempted.len(), 1);
    assert_eq!(outcome.unattempted[0].index, 500);
    assert_eq!(outcome.unattempted[0].message_id, "m500");
    assert_eq!(outcome.unattempted[0].chunk, 2);
    assert!(outcome.problem.is_some());
    assert_eq!(outcome.result.accepted, 250);
    assert_eq!(outcome.result.received, 250);
    let reqs = requests(&srv);
    assert_eq!(reqs.len(), 2, "third chunk never sent");
    assert_eq!(reqs[0].body["batch"].as_array().unwrap().len(), 250);
    assert_eq!(reqs[1].body["batch"].as_array().unwrap().len(), 250);
    assert_eq!(
        reqs[1].body["batch"][0]["messageId"].as_str(),
        Some("m250"),
        "original ID preserved on ambiguous chunk"
    );
    assert!(
        reqs[1].body["batch"][0]["timestamp"].is_string(),
        "chunk envelope keeps a stable timestamp"
    );

    // batch() surfaces the same partial outcome as a typed error.
    let (srv2, base2) = server_with(vec![
        http_response(202, "", &chunk1),
        http_response(500, "", &problem_json("internal_error", 500, "boom")),
    ]);
    let c2 = client_no_retries(&base2);
    match c2.batch(items).await {
        Err(Error::BatchPartial(outcome)) => {
            assert_eq!(outcome.confirmed.len(), 250);
            assert_eq!(outcome.ambiguous.len(), 250);
            assert_eq!(outcome.unattempted.len(), 1);
            assert_eq!(
                outcome.problem.as_ref().map(|p| p.code.as_str()),
                Some("internal_error")
            );
        }
        other => panic!("expected BatchPartial, got {other:?}"),
    }
    assert_eq!(requests(&srv2).len(), 2);
}

#[tokio::test]
async fn batch_whole_409_is_ambiguous_for_single_multi_and_empty_bodies() {
    let duplicate = problem_json("duplicate_event", 409, "duplicate");
    let cases = [
        (
            "multi duplicate_event",
            vec!["m409a", "m409b"],
            duplicate.as_str(),
        ),
        ("single duplicate_event", vec!["m409s"], duplicate.as_str()),
        ("empty 409", vec!["m409a", "m409b"], ""),
        ("malformed 409", vec!["m409s"], "not json"),
    ];
    for (name, ids, body) in cases {
        let (srv, base) = server_with(vec![http_response(409, "", body)]);
        let c = client_no_retries(&base);
        let items: Vec<BatchItem> = ids
            .iter()
            .map(|id| BatchItem::track("u_1", "ev", json!({})).with_message_id(id))
            .collect();
        let outcome = c.batch_with_outcomes(items).await;
        assert!(
            outcome.confirmed.is_empty(),
            "{name}: batch 409 confirms nothing"
        );
        assert_eq!(outcome.ambiguous.len(), ids.len(), "{name}");
        assert_eq!(
            outcome
                .ambiguous
                .iter()
                .map(|a| a.message_id.as_str())
                .collect::<Vec<_>>(),
            ids,
            "{name}: original IDs retained"
        );
        assert_eq!(
            outcome
                .ambiguous
                .iter()
                .map(|a| a.index)
                .collect::<Vec<_>>(),
            (0..ids.len()).collect::<Vec<_>>(),
            "{name}: original indexes retained"
        );
        assert_eq!(
            outcome.problem.as_ref().map(|p| p.status),
            Some(409),
            "{name}"
        );
        assert_eq!(outcome.result.accepted, 0, "{name}");
        assert_eq!(outcome.result.duplicates, 0, "{name}");
        assert_eq!(requests(&srv).len(), 1, "{name}: not retried");
    }

    // The legacy batch() entry point uses the same rule: a whole-batch 409 is
    // a typed Problem, never an accepted/duplicate receipt.
    let (srv, base) = server_with(vec![http_response(409, "", "")]);
    let c = client_no_retries(&base);
    let result = c
        .batch(vec![
            BatchItem::track("u_1", "ev", json!({})).with_message_id("m409s")
        ])
        .await;
    match result {
        Err(Error::Problem(p)) => assert_eq!(p.status, 409),
        other => panic!("expected whole-batch Problem, got {other:?}"),
    }
    assert_eq!(requests(&srv).len(), 1);
}

#[tokio::test]
async fn batch_non_202_receipt_like_json_never_confirms_and_recovers_on_202() {
    let ids = vec!["m200a".to_string(), "m200b".to_string()];
    let items: Vec<BatchItem> = ids
        .iter()
        .map(|id| BatchItem::track("u_1", "ev", json!({})).with_message_id(id))
        .collect();
    let valid_v2 = accepted_v2(&ids);
    let valid_v1 =
        json!({"request_id":"r","received":2,"accepted":2,"duplicates":0,"rejected":0,"errors":[]})
            .to_string();
    let cases = [
        ("200 valid v2 receipt", 200, valid_v2.as_str()),
        ("200 valid v1 receipt", 200, valid_v1.as_str()),
        ("201 valid v2 receipt", 201, valid_v2.as_str()),
        ("203 receipt-looking JSON", 203, valid_v2.as_str()),
    ];
    for (name, status, body) in cases {
        let (srv, base) = server_with(vec![http_response(status, "", body)]);
        let c = client_no_retries(&base);
        let outcome = c.batch_with_outcomes(items.clone()).await;
        assert!(
            outcome.confirmed.is_empty(),
            "{name}: non-202 confirms nothing"
        );
        assert_eq!(outcome.ambiguous.len(), 2, "{name}");
        assert_eq!(
            outcome
                .ambiguous
                .iter()
                .map(|a| a.message_id.as_str())
                .collect::<Vec<_>>(),
            vec!["m200a", "m200b"],
            "{name}: same IDs retained"
        );
        assert_eq!(outcome.result.accepted, 0, "{name}");
        assert_eq!(outcome.result.duplicates, 0, "{name}");
        assert_eq!(outcome.result.received, 0, "{name}");
        let problem = outcome.problem.as_ref().expect("safe diagnostic");
        assert_eq!(problem.status, status, "{name}");
        assert_eq!(problem.code, "invalid_response", "{name}");
        assert_eq!(requests(&srv).len(), 1, "{name}: not retried");
    }

    // Recovery: the same rows and IDs are retried and settle only on a valid
    // HTTP 202 receipt.
    let (srv, base) = server_with(vec![
        http_response(409, "", ""),
        http_response(200, "", &valid_v2),
        http_response(202, "", &valid_v2),
    ]);
    let c = client_no_retries(&base);
    let first = c.batch_with_outcomes(items.clone()).await;
    assert_eq!(first.ambiguous.len(), 2);
    let second = c.batch_with_outcomes(items.clone()).await;
    assert_eq!(second.ambiguous.len(), 2, "200 still leaves rows ambiguous");
    let third = c.batch_with_outcomes(items).await;
    assert!(third.problem.is_none());
    assert!(third.ambiguous.is_empty());
    assert!(third.unattempted.is_empty());
    assert_eq!(third.confirmed.len(), 2);
    assert_eq!(third.result.accepted, 2);
    assert_eq!(third.result.received, 2);
    let reqs = requests(&srv);
    assert_eq!(reqs.len(), 3);
    for req in &reqs {
        let sent: Vec<&str> = req.body["batch"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["messageId"].as_str().unwrap())
            .collect();
        assert_eq!(sent, vec!["m200a", "m200b"], "same IDs on every retry");
    }
}

#[test]
fn retry_budget_separates_ambiguous_deadline_from_unattempted_ttl() {
    use chrono::{TimeZone, Utc};
    let budget = RetryBudget::default();
    assert_eq!(budget.dedupe_window, open_engage_sdk::DEFAULT_DEDUPE_WINDOW);
    assert_eq!(budget.safety_margin, open_engage_sdk::DEFAULT_SAFETY_MARGIN);
    assert_eq!(
        budget.unattempted_ttl,
        open_engage_sdk::DEFAULT_UNATTEMPTED_TTL
    );
    let first = Utc.with_ymd_and_hms(2026, 12, 28, 10, 0, 0).unwrap();
    let enqueued = Utc.with_ymd_and_hms(2026, 12, 1, 10, 0, 0).unwrap();
    assert_eq!(
        budget.ambiguous_deadline(first),
        Utc.with_ymd_and_hms(2026, 12, 29, 9, 55, 0).unwrap(),
        "24h minus 5m safety margin"
    );
    assert_eq!(
        budget.unattempted_deadline(enqueued),
        Utc.with_ymd_and_hms(2026, 12, 31, 10, 0, 0).unwrap(),
        "30d local unattempted TTL"
    );
    assert!(budget.can_retry_ambiguous(first, first + chrono::Duration::hours(23)));
    assert!(!budget.can_retry_ambiguous(first, budget.ambiguous_deadline(first)));
    assert_eq!(
        budget.decision(Some(first), enqueued, first + chrono::Duration::hours(1)),
        RetryDecision::Retry
    );
    assert_eq!(
        budget.decision(Some(first), enqueued, budget.ambiguous_deadline(first)),
        RetryDecision::ExpiredAmbiguous
    );
    assert_eq!(
        budget.decision(None, enqueued, enqueued + chrono::Duration::days(29)),
        RetryDecision::Retry,
        "unattempted rows use the longer 30d TTL, not the ambiguous budget"
    );
    assert_eq!(
        budget.decision(None, enqueued, budget.unattempted_deadline(enqueued)),
        RetryDecision::ExpiredUnattempted
    );
}

#[tokio::test]
async fn conformance_ids_retry_keeps_same_message_id() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../conformance/ids.json");
    let ids: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let retry = &ids["retries"];
    let message_id = retry["messageId"].as_str().unwrap();
    let transient = &retry["transientResponse"];
    let status = transient["status"].as_u64().unwrap() as u16;
    let body = transient["body"].to_string();
    let (srv, base) = server_with(vec![
        http_response(status, "", &body),
        http_response(200, "", &ack_json()),
    ]);
    let c = client_for(&base);
    let opts = CallOptions::new().with_message_id(message_id);
    c.track_with(
        "u_1",
        retry["event"].as_str().unwrap(),
        retry["properties"].clone(),
        opts,
    )
    .await
    .unwrap();
    let reqs = requests(&srv);
    let expected: Vec<String> = retry["expectedWireMessageIds"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect();
    assert_eq!(reqs.len(), expected.len());
    for (req, id) in reqs.iter().zip(&expected) {
        assert_eq!(req.body["messageId"], *id);
    }
}
