# ts1 — Test Swarm: Wire-level mock HTTP tests for Meta & TikTok adapters

Phase: **Testing** (all development waves are DONE — user said run tests after development; now write and RUN tests and verify they pass).

You are Worker **ts1**. Your job: write comprehensive wire-level integration tests against local mock HTTP servers for Meta (`meta.rs`) and TikTok (`tiktok.rs`) adapters and run them until all valid tests pass.

## You may create/edit (ONLY this ONE new file)
- `crates/engine/tests/marketplace_wire_meta_tiktok.rs`

Do NOT edit `crates/connectors/**`, `crates/engine/src/**`, `Cargo.toml`, `Cargo.lock`, or any other test file. Other test workers are working in parallel — never touch their files. Do NOT edit product code: if a test exposes a genuine product bug, leave the failing assertion in place (or isolate it clearly with a message naming the bug), verify it is a product bug and not a wrong test expectation (check against adapter code & CONTRACTS), and report it in your final summary under `PRODUCT BUGS FOUND:` with exact repro, expected vs actual, and file/line pointers. Product bugs you report are then fixed by the coordinator's fix swarm.

## Environment & crate facts (verified — follow to avoid compile dead-ends)
- `crates/engine` is **edition 2021**. Its direct dependencies include `serde_json`, `serde`, `reqwest` (0.12, `json` feature), `chrono`, `uuid`, `open-engage-connectors` (crate name `open_engage_connectors`), `sqlx`, `tokio` (features `macros`, `rt-multi-thread`, `time`, etc.), and dev-dep `open-engage-testkit`. **`anyhow` is NOT a dependency of `crates/engine`** — use `Result<(), Box<dyn std::error::Error>>` and `assert!`/`assert_eq!` (never `anyhow::...`). Clippy workspace lints `unwrap_used`/`expect_used`/`panic` — avoid `.unwrap()`/`.expect()` in test code too (use `?` on Result-returning helpers, `match`/`let ... else` for Options, return `Err("msg".into())` from helpers when precondition missing).
- Adapter `reqwest` calls are async — test async via `#[tokio::test(flavor = "multi_thread", worker_threads = 2)]`.
- Because adapters read base URL overrides from **process env vars**, and env vars are process-global, DO NOT run env-dependent scenarios concurrently inside your test binary: put all scenarios inside **ONE sequential `#[tokio::test(flavor = "multi_thread", worker_threads = 2)] async fn ... -> Result<(), Box<dyn std::error::Error>>`** that calls sequential `async fn scenario_x() -> Result<(), Box<dyn std::error::Error>>` helpers in order! Before each scenario set that provider's base URL env var to ITS OWN fresh mock server URL (`std::env::set_var("OPENENGAGE_META_BASE_URL", ...)` — edition 2021 so safe fn, no `unsafe` block needed) and call `std::env::remove_var(...)` at scenario end. Within one process no other scenario runs concurrently, and separate cargo test binaries run in separate processes so they never share env!
- Build test reqwest client with `reqwest::Client::builder().no_proxy().timeout(std::time::Duration::from_secs(5)).build()?` so loopback calls never use system proxy and never hang.

## Mock HTTP server pattern (use this reliable std-thread pattern — NO `tokio::net` needed)
Implement inside your test file:
- `std::net::TcpListener::bind("127.0.0.1:0")` → get `local_addr()`. Set listener non-blocking (`set_nonblocking(true)`).
- Spawn a `std::thread` accept loop that:
  - `listener.accept()` — on `WouldBlock` sleep `std::time::Duration::from_millis(5)` and check an `Arc<AtomicBool>` running flag; on other error break.
  - On accepted `TcpStream`: set `stream.set_read_timeout(Some(Duration::from_secs(5)))`, read request bytes into `Vec<u8>` until `\r\n\r\n` found (scan buffer windows — don't use `windows` infinite loop; check slice ends/position via helper `find_subslice(&buf, b"\r\n\r\n")`), parse `Content-Length` header (case-insensitive) and keep reading until full header+body length received.
  - Parse request line into `method: String`, `target: String` (path + query string — keep full target string for tests!), headers into `Vec<(String, String)>` (lowercase header names for easy lookup), and body bytes/String (`body_str`).
  - Record into `Arc<Mutex<Vec<RecordedRequest>>>` (derive `Clone, Debug`: `method`, `target`, `headers: Vec<(String,String)>`, `body: String`).
  - Compute response from a handler closure `Arc<dyn Fn(&RecordedRequest) -> (u16, String, String) + Send + Sync>` returning `(status_code, content_type, body_string)` (and optionally extra headers if you want — or fixed `Content-Type` from tuple). Handler can inspect `RecordedRequest` (`body` JSON parse or `target` path matching) to return per-endpoint canned responses (e.g. TikTok upload URL returns `file_path`, create returns `audience_id`).
  - Write HTTP response: `HTTP/1.1 {status} OK\r\nContent-Type: {ct}\r\nContent-Length: {byte_len}\r\nConnection: close\r\n\r\n{body}` (use proper reason phrase like `OK` or `Error` — reqwest ignores reason phrase text — always include **`Connection: close`** and accurate `Content-Length` in bytes via `body.as_bytes().len()`, then `stream.flush()` and drop stream so socket closes cleanly!).
- Provide `struct MockServer { base_url: String, requests: Arc<Mutex<Vec<RecordedRequest>>>, stop: Arc<AtomicBool>, handle: Option<std::thread::JoinHandle<()>> }` implementing `Drop` (set `stop = true`, wake listener via `std::net::TcpStream::connect(addr)` ignore result, join thread — `let _ = self.handle.take().map(|h| h.join())` without `.unwrap()`). Provide `fn requests(&self) -> Vec<RecordedRequest>` returning clone snapshot and `fn clear(&self)` to drain recorded list between sub-checks.

## Scenarios to implement (make assertions thorough and exact against CONTRACTS & adapter source — read `crates/connectors/src/providers/meta.rs` and `tiktok.rs` and `common.rs` first to know exact field shapes!)

### Meta (`OPENENGAGE_META_BASE_URL` = mock base URL; pass `credentials = json!({"access_token": "meta_tok_secret_abc123"})` and `conn_config` with `graph_api_version: "v25.0"` as needed)
1. **Custom Audience Add (`AudienceBatch` `AudienceOp::Add`)**: `target` `{"audience_id":"aud_777","identifier_priority":["email","phone"]}`, users `[UserIdentifiers{user_id:"u1", email:Some(" Test@Example.COM ".into()), phone:None, external_id:None, attributes:json!({})}, ...]`:
   - Mock returns `200` `{"id":"sess_ok"}` (Meta `/users` response may be `{"success":true}` or session info — adapter treats HTTP 200 as success; check `meta.rs` for exact success condition!).
   - Assert `Ok(BatchOutcome)` with `failed_count == 0` and `success_count` > 0.
   - Assert mock received POST request(s) whose `target` contains `/aud_777/users` and `v25.0` (and NOT `customaudiences` create since `audience_id` given).
   - Assert auth is sent (`Authorization` header contains `meta_tok_secret_abc123` OR `target` contains `access_token=`) — never in URL logged by adapter preview.
   - Assert `body` JSON `payload.schema` == `"EMAIL_SHA256"`, `payload.data` rows contain SHA-256 hex of `"test@example.com"` (`pcommon::sha256_hex("test@example.com")` — compute expected with `open_engage_connectors::providers::common::sha256_hex` or `sha2` — `sha2` IS engine dep so use `open_engage_connectors::providers::common::sha256_hex`).
   - Assert raw concatenated request bodies **do NOT contain** `"Test@Example.COM"` or `"test@example.com"` (plaintext never sent!).
   - Assert `request_preview.to_string()` and `response_preview.to_string()` do **NOT** contain `"meta_tok_secret_abc123"` (token never in previews!).
2. **Custom Audience Remove & Replace**: `AudienceOp::Remove` → DELETE (or POST per adapter — assert path targets `/users` and uses expected method from `meta.rs`) to `aud_777`; `AudienceOp::Replace` with `is_first_batch: true` → `/usersreplace` path.
3. **Auto-create audience (`audience_id` empty)**: `target` `{"ad_account_id":"act_55","audience_name":"My OE Audience"}` — mock returns `{"id":"aud_new_999"}` on `POST .../customaudiences` and `200` success on `/aud_new_999/users` → assert `target_updates["audience_id"] == "aud_new_999"` and upload went to `aud_new_999`.
4. **Conversions API (`send_events`)**: `target` `{"pixel_id":"px_123","test_event_code":"TEST99","event_mappings":{"order_completed":"Purchase"},"param_mapping":{"amount":"value"},"action_source":"website"}` — `EventItem` `event_name: "Purchase"` (engine maps name — pass mapped `"Purchase"` directly to adapter with `event_id: "evt_dedupe_1"`, `occurred_at: Utc::now()`, `user` with email `"Buyer@Example.com"`, `properties: json!({"amount": 42.5, "email": "Buyer@Example.com", "currency": "USD"})` — include raw `email` inside `properties` on purpose to prove adapter scrubs PII from `custom_data`!). Assert:
   - `POST` target contains `/px_123/events`.
   - `data[0]`: `event_name == "Purchase"`, `event_id == "evt_dedupe_1"`, `event_time` is integer number, `action_source == "website"`, `user_data.em` array contains sha256 of `"buyer@example.com"`, `custom_data.value` == `42.5` (or from mapping), `custom_data` does NOT have `"email"` key, and raw body does **NOT** contain `"Buyer@Example.com"` or `"buyer@example.com"` (only hash!).
   - Top-level body has `"test_event_code": "TEST99"`.
5. **Meta error mapping**: mock returns HTTP 400 `{"error":{"message":"Invalid OAuth access token - expired","type":"OAuthException","code":190}}` → `send_events` (or `test_connection`) returns `Err(e)` with `e.is_auth_invalid() == true`. Mock returns HTTP 429 with header `Retry-After: 2` and body `{"error":{"code":17,"message":"User request limit reached"}}` → `Err` is `Retryable` (`matches!(e, ProviderError::Retryable{..})`).
6. **Non-destructive tests**: `test_connection` and `test_target` (audience target with `audience_id`, and event target with `pixel_id`) → mock returns valid Graph GET objects `{"id":...,"name":"Test"}`; assert `Ok(TestOutcome)` `ok == true` and **every recorded request method == `"GET"`** (no POST/DELETE side effects from tests!).

### TikTok (`OPENENGAGE_TIKTOK_BASE_URL` = mock base URL — adapter appends `/v1.3/...`, so base URL is just mock origin `http://127.0.0.1:{port}`; `credentials = json!({"access_token":"tt_tok_secret_xyz789"})`)
7. **Non-destructive `test_connection` & `test_target`**: `conn_config` `{"advertiser_id":"7291840012"}` → mock handles `advertiser/info/` returning `{"code":0,"message":"OK","data":{"list":[{"advertiser_id":"7291840012","name":"Acme Ads"}]}}` and `custom_audience/get/` returning `{"code":0,"data":{"list":[{"audience_id":"ca_1","custom_audience_name":"VIP"}]}}` (check `tiktok.rs` exact field name it reads from list item — read `tiktok.rs` before asserting detail text; assert `ok == true` and requests carry `Access-Token` header == `"tt_tok_secret_xyz789"` and NO `Authorization` Bearer header, and all methods == `GET`).
8. **DMP audience update flow (`audience_id` set)**:
   - `send_audience` `AudienceOp::Add` with 2 users (one with email `"Alice@Example.com"`, one with no email to exercise skip path — or 2 valid emails for clean append test plus separate skip check) and `target` `{"audience_id":"ca_99","advertiser_id":"7291840012","calculate_type":"EMAIL_SHA256"}`.
   - Mock for upload path `/dmp/custom_audience/file/upload/` returns `{"code":0,"message":"OK","data":{"file_path":"fp_path_1"}}`; for update path `/dmp/custom_audience/update/` returns `{"code":0,"message":"OK","data":{}}`.
   - Assert exactly 2 HTTP calls in order:
     - Call 1: POST to `/v1.3/dmp/custom_audience/file/upload/` with `access-token` header `tt_tok_secret_xyz789` and `content-type` starting with `multipart/form-data; boundary=`. Body contains `advertiser_id`, `calculate_type` `EMAIL_SHA256`, `file_signature` (32-hex MD5 of file content — verify `file_signature` field is non-empty 32 hex chars), and contains sha256 of `"alice@example.com"`. Raw body does **NOT** contain `"Alice@Example.com"`.
     - Call 2: POST to `/v1.3/dmp/custom_audience/update/` with JSON body snake_case keys `advertiser_id`, `custom_audience_id` == `"ca_99"`, `file_paths` array containing `"fp_path_1"`, `action` == `"APPEND"`.
   - Also check `AudienceOp::Remove` sends `action: "REMOVE"` and `AudienceOp::Replace` sends `action: "REPLACE"`.
9. **DMP create when `audience_id` empty**: mock create path `/dmp/custom_audience/create/` returns `{"code":0,"data":{"audience_id":"ca_new_555"}}` → assert request JSON has `custom_audience_name`, `calculate_type`, `file_paths` (snake_case!) and `target_updates["audience_id"]` string == `"ca_new_555"`.
10. **TikTok `code != 0` on HTTP 200**:
    - Envelope `{"code":40105,"message":"Invalid access token"}` → `Err` with `is_auth_invalid() == true`.
    - Envelope `{"code":40100,"message":"Too many requests"}` → `Err` `Retryable`.
    - Update failure with message `"audience size must be larger than 1,000"` and non-zero `code` → `Err` non-auth Permanent (`is_auth_invalid()` false and message mentions size/1,000).
    - Assert token `"tt_tok_secret_xyz789"` never appears in `err.to_string()` or `BatchOutcome` previews.
11. **TikTok `send_events` (`/pixel/track/` — one object per POST)**:
    - `EventBatch` with 2 `EventItem`s (`event_name` `"Purchase"` / `"CompletePayment"`, distinct `event_id`s, `user` with emails & phones, `properties` `{"value":10,"currency":"USD","email":"raw@example.com"}`) and `target` `{"pixel_code":"PIXEL_C123"}`.
    - Mock returns `{"code":0,"message":"OK","request_id":"req_tt_1","data":{}}` for `/v1.3/pixel/track/`.
    - Assert exactly **2** POST requests to path containing `/v1.3/pixel/track/` with `Access-Token` header.
    - Each body parses as a **JSON object (not array, not `{"data":...}`)** with `pixel_code == "PIXEL_C123"`, matching `event` and `event_id`, non-empty ISO `timestamp` string, `context.user.email` equal to sha256 of normalized email, `properties.value` present, and raw bodies do **NOT** contain raw `"raw@example.com"` or plaintext user email!

## Running & finishing
- Run your test with:
  `cargo test -p open-engage-engine --test marketplace_wire_meta_tiktok -- --test-threads=1 --nocapture`
  (Set shell timeout ≥ 600000 ms because first compile of engine test binary may take a few minutes. Do NOT set `OPENENGAGE_TEST_DATABASE_URL` — these wire tests do not need a database; they use mock HTTP only!).
- If your test fails because your own test expectation was wrong (e.g. misread field name), fix the test and re-run. If it fails due to a genuine product bug in `meta.rs`/`tiktok.rs`, do NOT edit `meta.rs`/`tiktok.rs` — record the exact failure & root cause and report it under `PRODUCT BUGS FOUND:` in your final response.
- Clippy check at end on your file: `cargo clippy -p open-engage-engine --test marketplace_wire_meta_tiktok` — fix warnings/errors in your test file.
- Finish with `worker_done` reporting: number of tests/scenarios, `cargo test` exact result line (pass/fail counts), any product bugs found (or "none"), and `filesModified` = only your test file.

Placement: this machine (local), local workspace shared with coordinator and swarm.
