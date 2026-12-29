# ts2 — Test Swarm: Wire-level mock HTTP tests for Google Ads, GA4, Slack, HubSpot, Mailchimp adapters

Phase: **Testing** (development waves are complete — now write and RUN tests).

You are Worker **ts2**. Write and run wire-level integration tests with local mock HTTP servers for `google_ads.rs`, `ga4.rs`, `slack.rs`, `hubspot.rs`, `mailchimp.rs` until all valid tests pass.

## You may create/edit (ONLY this ONE new file)
- `crates/engine/tests/marketplace_wire_other.rs`

Do NOT edit `crates/connectors/**`, `crates/engine/src/**`, `Cargo.toml`, `Cargo.lock`, or any other test file (`marketplace_wire_meta_tiktok.rs` belongs to `ts1`!). Other test workers run in parallel — never touch their files or run broad `pkill`. If you find a genuine product bug, do NOT edit product files — isolate/record the failing assertion and report under `PRODUCT BUGS FOUND:` with exact expected vs actual, mock request log evidence, and source file/line pointers. Coordinator's fix swarm will fix product code after you report.

## Environment & crate facts (verified)
- `crates/engine` is **edition 2021**. Direct deps: `serde_json`, `reqwest` (0.12 json), `chrono`, `uuid`, `open_engage_connectors`, `base64` (`base64` is in engine deps — check `crates/engine/Cargo.toml` line 23: yes `base64 = { workspace = true }` — use for Basic auth verification!), `tokio` (`macros`, `rt-multi-thread`, `time`). **`anyhow` is NOT a dependency of `crates/engine`** — use `Result<(), Box<dyn std::error::Error>>` and `assert!`/`assert_eq!` (no `anyhow::...`).
- Avoid `.unwrap()`/`.expect()`/`panic!` (workspace clippy denies them; return `Err("...".into())` or `match`/`let ... else` in `Result` helpers; `assert!` macro itself is fine in tests — `panic = "deny"` clippy lint applies to `panic!` macro calls, `assert!` is standard in tests and clippy `panic` does not flag `assert!`).
- Run scenarios sequentially inside **ONE `#[tokio::test(flavor = "multi_thread", worker_threads = 2)] async fn ... -> Result<(), Box<dyn std::error::Error>>`** calling sequential `async fn` helpers so process-global env vars (`OPENENGAGE_*_BASE_URL`, `OPENENGAGE_GOOGLE_OAUTH_TOKEN_URL`, `OPENENGAGE_GOOGLE_ADS_DEVELOPER_TOKEN`) never race across threads! Clean up env vars (`std::env::remove_var`) after each scenario.
- Test `reqwest::Client`: `reqwest::Client::builder().no_proxy().timeout(Duration::from_secs(5)).build()?`.

## Mock HTTP server (std::net::TcpListener in std::thread — no `tokio::net`)
Build an in-file reusable mock server:
- Bind `std::net::TcpListener::bind("127.0.0.1:0")`, `set_nonblocking(true)`, spawn thread loop checking `Arc<AtomicBool>` stop flag (`thread::sleep(Duration::from_millis(5))` on `WouldBlock`).
- For each accepted stream: `set_read_timeout(Some(Duration::from_secs(5)))`, read until `\r\n\r\n` plus `Content-Length` body bytes fully received. Parse `method`, `target` (full path + query string), lowercase-name headers into `Vec<(String,String)>`, and body `String` (lossy utf8 ok).
- Push `RecordedRequest` into `Arc<Mutex<Vec<RecordedRequest>>>`.
- Compute response via `Arc<dyn Fn(&RecordedRequest) -> MockResponse + Send + Sync>` where `MockResponse { status: u16, content_type: String, headers: Vec<(String,String)>, body: String }` (helper constructors `MockResponse::json(status, &str)` for `application/json` and `json_with_headers(status, body, extra_headers)` for `Retry-After` / OAuth). Respond with `HTTP/1.1 <status> <reason>\r\nContent-Type: ...\r\nContent-Length: <bytes>\r\nConnection: close\r\n<extra headers>\r\n\r\n<body>` — always `Connection: close` so reqwest never stalls on keep-alive reuse, accurate byte length, flush & close socket.
- `Drop` for `MockServer`: set stop flag, connect once to `127.0.0.1:port` to wake accept thread, join thread (handle `Result` without unwrap). Expose `requests()` snapshot and `clear()`.

Read adapter sources first so your mock responses match what each adapter actually parses: `crates/connectors/src/providers/{google_ads,ga4,slack,hubspot,mailchimp,common,oauth}.rs`.

## Scenarios to implement

### Google Ads (`google_ads.rs`)
Env: `OPENENGAGE_GOOGLE_ADS_BASE_URL` = `{mock_base}` — NOTE adapter builds URLs like `{base}/customers/...` (check `google_ads.rs` whether default base includes `/v26` and how adapter uses `base`: default is `https://googleads.googleapis.com/v26` so `base` includes version — set `OPENENGAGE_GOOGLE_ADS_BASE_URL` to `{mock_base}` or `{mock_base}/v26` and match assertions to what you set — simplest set env to `{mock_base}` and assert paths end with expected `/customers/...` suffix). Also set `OPENENGAGE_GOOGLE_ADS_DEVELOPER_TOKEN` = `"dev_tok_env_123"` for scenarios not passing `developer_token` in credentials.
`conn_config`: `{"customer_id":"4128892041", "login_customer_id":"1002218890"}`; `credentials`: `{"access_token":"g_ads_tok_secret", "expires_at": <now+3600 RFC3339>}` (build via `(chrono::Utc::now() + chrono::Duration::hours(1)).to_rfc3339()`).
1. **Non-destructive `test_connection`**: mock `googleAds:searchStream` (POST) or `customers:listAccessibleCustomers` (GET — read `google_ads.rs` which call it makes) → return valid Google response (`[{"results":[{"customer":{"id":4128892041,"resourceName":"customers/4128892041"}}]}]` for `searchStream` array format — read adapter parsing to give exact shape!) → assert `ok == true` and requests carry `developer-token` == `"dev_tok_env_123"` and `login-customer-id` == `"1002218890"`. Assert zero mutating endpoints (`userLists:mutate`, `offlineUserDataJobs` create/run) hit during `test_connection`/`test_target`!
2. **Non-destructive `test_target`** (existing `user_list_resource_name`): mock `searchStream` user_list query returning non-empty `results` with the resource name → `ok == true`; second sub-case mock returns `{"results":[]}` (empty results) → assert returns `Err` (user list not found) and NOT `auth_invalid`. Zero OfflineUserDataJob creation calls recorded.
3. **`send_audience` full OfflineUserDataJob sequence**:
   - `target` `{"user_list_resource_name":"customers/4128892041/userLists/999","identifier_priority":["email"]}`.
   - Mock sequence by path: `:create` on `offlineUserDataJobs` → `{"resourceName":"customers/4128892041/offlineUserDataJobs/777"}`; `:addOperations` → `{}` (or `{"results":[]}`); `:run` → `{"name":"customers/4128892041/offlineUserDataJobs/777/operations/1"}` (read adapter expectations).
   - Use user email `"John.Doe+tag@gmail.com"` → expected Google normalized email is `"johndoe@gmail.com"` → assert `hashedEmail` equals `sha256_hex("johndoe@gmail.com")` (`open_engage_connectors::providers::common::sha256_hex`).
   - Assert **3 calls in order**: create job (`body.job.customerMatchUserListMetadata.userList == "customers/4128892041/userLists/999"`, consent fields present), addOperations (`enablePartialFailure == true` — assert key `"enablePartialFailure"` exists and is true and `"partialFailure"` is NOT used!), run job (`path` contains `offlineUserDataJobs/777:run`). Assert raw bodies contain **NO** plaintext email (`"johndoe@gmail.com"`/`"John.Doe"` not in body strings). Assert `provider_ref` contains `"777"`.
4. **Auto-create user list when `user_list_resource_name` empty**: mock `userLists:mutate` → `{"results":[{"resourceName":"customers/4128892041/userLists/555"}]}`, then job create/add/run → assert `target_updates["user_list_resource_name"] == "customers/4128892041/userLists/555"` and job create uses `customers/4128892041/userLists/555`.
5. **Partial failure parsing**: mock `addOperations` returns HTTP 200 with `{"partialFailureError":{"code":3,"message":"2 operations failed","details":[{"errors":[{"message":"invalid email"},{"message":"duplicate"}]}]}}` (or exact structure adapter parses — read `google_ads.rs`!) while create & run succeed → assert `Ok(BatchOutcome)` with `failed_count > 0` (not whole batch error) and `failure_summary` non-empty array of `{reason,count,retriable}`.
6. **Google OAuth refresh inside `google_access_token` (tested through `send_audience` or `test_connection`)**:
   - `OPENENGAGE_GOOGLE_OAUTH_TOKEN_URL` = `{mock_base}/oauth/token` (env override read by `oauth.rs` — check exact env var name in `oauth.rs`!).
   - Credentials: `{"refresh_token":"refresh_tok_secret_99", "access_token":"expired_access", "expires_at":"2020-01-01T00:00:00Z"}` (expired).
   - Mock `/oauth/token` returns `{"access_token":"fresh_access_tok_777","expires_in":3600,"token_type":"Bearer"}`; Ads API mock requires `Authorization: Bearer fresh_access_tok_777`.
   - Assert token endpoint called once with form body containing `grant_type=refresh_token` and `refresh_token=refresh_tok_secret_99`, Ads calls use `fresh_access_tok_777` in Authorization header, and `outcome.new_credentials` is `Some` containing `"fresh_access_tok_777"`. Assert token `"refresh_tok_secret_99"` and client secret do NOT appear in error/preview strings.

### GA4 (`ga4.rs`, `OPENENGAGE_GA4_MP_BASE_URL` = mock origin `http://127.0.0.1:{port}` — adapter appends `/mp/collect` and `/debug/mp/collect`)
7. **`test_target` / `test_connection` uses `/debug/mp/collect` (never `/mp/collect`)**:
   - Mock `/debug/mp/collect` returns `{"validationMessages":[]}` → `ok == true`, `target` query contains `measurement_id=` and `api_secret=` (query params allowed on wire — that's the MP protocol!), and path starts with `/debug/mp/collect`. Record `count` of requests to non-debug `/mp/collect` == **0**.
   - Mock returns `{"validationMessages":[{"message":"Invalid api_secret"}]}` → returns `Err` (or `Ok(TestOutcome{ok:false})` — assert `!ok` failure result and detail mentions validation).
8. **`send_events` posts to `/mp/collect` with valid body and NEVER leaks `api_secret` in previews**:
   - `conn_config` `{"measurement_id":"G-TEST123"}` + `target` `{"param_mapping":{"order_value":"value"}}`, `credentials` `{"api_secret":"ga4_secret_super_sensitive"}`.
   - Mock `/mp/collect` returns status `204` with empty body `""` (real GA4 MP returns 204!). Adapter `execute_request` must handle 204 empty body without error.
   - Assert `reply` / `outcome` success (`failed_count == 0`), request target contains `/mp/collect` (not debug) and `measurement_id=G-TEST123` and `api_secret=` on the wire (query param sent over HTTP), body JSON has `client_id` (non-empty string) and `events` array with `name` and `params`, and body does NOT contain raw email even if `properties` included `"email"`.
   - Assert `request_preview.to_string()` and `response_preview.to_string()` do **NOT** contain `"ga4_secret_super_sensitive"` and `request_preview["endpoint"]` has **NO** `'?'` query string!

### Slack (`slack.rs`, `OPENENGAGE_SLACK_BASE_URL` = mock origin e.g. `http://127.0.0.1:{port}` — adapter appends `/api/...` or `/chat.postMessage`? Check `slack.rs` exact path construction! Read `slack.rs` before asserting target paths.)
9. **`test_connection` & `test_target` non-destructive**:
   - Mock `auth.test` → `{"ok":true,"team":"Acme","team_id":"T01","user":"bot"}`; `conversations.info` (if called) → `{"ok":true,"channel":{"id":"C01","name":"alerts"}}`.
   - `conn_config` `{}`, `credentials` `{"access_token":"xoxb-secret-999"}`, `target` `{"channel":"C01"}` → both `test_connection` and `test_target` return `ok == true`, and **NO request to `chat.postMessage` was made** (assert recorded requests' targets contain none with `chat.postMessage`).
10. **`send_notification` success and Slack `ok:false` envelope on HTTP 200**:
    - Success: `chat.postMessage` returns `{"ok":true,"ts":"1712345678.123"}` → `BatchOutcome.provider_ref` contains `"1712345678.123"`, `success_count == 1`, body JSON `channel` & `text` match.
    - `{"ok":false,"error":"invalid_auth"}` (HTTP 200!) → `send_notification` returns `Err(e)` with `e.is_auth_invalid() == true` (or TestOutcome failure — `send_notification` per CONTRACTS returns `Err`). Assert via `test_connection` too (`test_connection` → `Err` auth_invalid).
    - `{"ok":false,"error":"ratelimited"}` (HTTP 200) OR HTTP 429 → `Retryable`.
    - `{"ok":false,"error":"channel_not_found"}` (HTTP 200) → `Permanent` with `is_auth_invalid() == false`.
    - Assert error strings and previews never contain `"xoxb-secret-999"`.

### HubSpot (`hubspot.rs`, `OPENENGAGE_HUBSPOT_BASE_URL` = mock origin `http://127.0.0.1:{port}`)
11. **`test_connection` read-only**: mock GET path containing `/crm/` and `/contacts` with query `limit=1` → `200 {"results":[]}` → `ok == true`, only GET requests recorded, Bearer header `hub_pat_secret` sent.
12. **`send_records` batch upsert chunking (205 users → 3 requests of 100, 100, 5) and mapping/privacy**:
    - Generate 205 `UserIdentifiers` (`user_id: format!("u{i}")`, `email: Some(format!("person{i}@example.com"))`, `attributes: json!({"first_name": format!("First{i}")})`).
    - `target` `{"id_property":"email", "field_mappings": {"email":"email", "first_name":"firstname"}}` (source → destination). `credentials` `{"access_token":"hub_pat_secret"}`.
    - Mock batch/upsert returns `200 {"results":[{"id":"1"},{"id":"2"}],"status":"COMPLETE"}`? Careful — if adapter counts `results.len()` for `success_count` and mock returns 2 `results` for 100 inputs, success count could read 2! Return realistic `results` array matching `inputs.len()` from request body in mock handler (`parse body.inputs.len()` and build that many `{"id":"x"}` results — easy in closure!). Read `hubspot.rs` counting logic first and make mock response realistic.
    - Assert exactly **3** POST requests to path ending `/contacts/batch/upsert` with input counts `[100, 100, 5]`, each `inputs[0]` has `idProperty == "email"`, `properties.firstname` mapped from `first_name`, and **`response_preview` and `request_preview` strings do NOT contain `"person0@example.com"`** (PII scrubbed from previews!).

### Mailchimp (`mailchimp.rs`, `OPENENGAGE_MAILCHIMP_BASE_URL` = mock origin `http://127.0.0.1:{port}`)
13. **`test_connection` Basic auth & `test_target` list check**:
    - `credentials` `{"api_key":"mc_secret_key_123-us21"}` → Basic auth header expected = `format!("Basic {}", base64::engine::general_purpose::STANDARD.encode("anystring:mc_secret_key_123-us21"))` (`use base64::Engine;`).
    - Mock `/3.0/` (or `/3.0?...` — `target` path check) returns `{"account_name":"Acme Co"}` and `/3.0/lists/list123` returns `{"id":"list123","name":"Newsletter"}` → `test_connection` & `test_target` (`target {"list_id":"list123"}`) return `ok == true` and Basic header present.
14. **`send_audience` Add merge_fields inversion & Remove unsubscribe vs DELETE & PII masking**:
    - User email `"Member@Example.com"` (normalized `"member@example.com"`, subscriber hash = `md5_hex("member@example.com")` via `pcommon::md5_hex`), `attributes` `{"first_name":"Jane"}`.
    - `target` `{"list_id":"list123", "status_on_add":"subscribed", "merge_fields":{"first_name":"FNAME"}}` — source→destination in `target`, adapter must produce Mailchimp API body `"merge_fields":{"FNAME":"Jane"}`!
    - Add (`AudienceOp::Add`): assert PUT request path ends `/3.0/lists/list123/members/<expected_md5>` and body JSON `merge_fields.FNAME == "Jane"`, `status_if_new == "subscribed"`. Assert `request_preview` and `response_preview` strings do **NOT** contain `"member@example.com"` (mock response include `"email_address":"member@example.com"` in canned body to prove adapter scrubs it!).
    - Remove default (`unsubscribe_on_remove` omitted) → PUT with `status == "unsubscribed"`; with `"unsubscribe_on_remove": false` → DELETE method.

## Running & finishing
- Run ONLY your test target (avoid competing with other workers' full builds):
  `cargo test -p open-engage-engine --test marketplace_wire_other -- --test-threads=1 --nocapture`
  (Shell timeout ≥ 600000 ms; cargo serializes compile via lock — let it wait, never kill cargo or run `pkill`.)
- Do NOT set `OPENENGAGE_TEST_DATABASE_URL` (these are pure HTTP wire tests, no DB needed).
- Run `cargo clippy -p open-engage-engine --test marketplace_wire_other` and fix clippy warnings in YOUR file only.
- Finish with `worker_done` reporting exact pass/fail counts, `PRODUCT BUGS FOUND:` list (with repro details, or "none"), and confirm only `crates/engine/tests/marketplace_wire_other.rs` was created/edited.

Placement: this machine (local), local workspace shared with coordinator and swarm.
