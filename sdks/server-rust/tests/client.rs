#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! Integration tests against a scripted raw-TCP HTTP server (tokio test).
//! The server records every request (method, path, headers, body) and replies
//! from a FIFO script of canned responses, so retry counts, headers and
//! envelope bytes are asserted exactly. Run: cargo test -p open-engage-sdk

use open_engage_sdk::{BatchItem, Client, ClientConfig, ConsentGrant, ConsentInput, Error};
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
    let chunk2 = json!({"request_id":"r2","received":10,"accepted":9,"duplicates":0,"rejected":1,"errors":[{"index":0,"messageId":"x","field":"event","code":"invalid_payload","message":"bad"}]}).to_string();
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
