# ts3 — Test Swarm: PostgreSQL storage, migrations, fan-out and engine worker end-to-end tests

Phase: **Testing** (development waves are complete — now write and RUN database-backed tests).

You are Worker **ts3**. Write and run PostgreSQL integration tests covering migrations, storage repository rules, transactional fan-out from segment/ingestion events, journey partner sync queueing, and the real `open_engage_engine::connectors::tick` worker executing jobs against local mock HTTP servers.

## You may create/edit (ONLY this ONE new file)
- `crates/engine/tests/marketplace_db_worker.rs`

Do NOT edit `crates/storage/**`, `crates/engine/src/**`, `crates/connectors/**`, `migrators/**`, `Cargo.toml`, `Cargo.lock`, or any other test file (`marketplace_wire_*.rs` belong to `ts1`/`ts2`!). Other test workers run in parallel — never edit their files or touch live port 8080 or its database. Do NOT modify product code: if a test uncovers a genuine product bug, confirm it's not a wrong test expectation (read the product code carefully), keep the failing test/assertion with a clear message, and report it under `PRODUCT BUGS FOUND:` in `worker_done` with exact repro SQL/API sequence and DB state evidence. Coordinator runs a fix swarm on product code after your report.

## Environment & test DB setup
- Disposable PostgreSQL 18 container is ALREADY RUNNING for you at:
  `postgres://postgres:postgres@127.0.0.1:28771/postgres`
- Run tests with these env vars (prefix on every `cargo test` command):
  `OPENENGAGE_TEST_DATABASE_URL='postgres://postgres:postgres@127.0.0.1:28771/postgres' OPENENGAGE_DB_MAX_CONNECTIONS=4 cargo test -p open-engage-engine --test marketplace_db_worker -- --test-threads=1`
  (`--test-threads=1` serializes tests in your binary so env base URLs never race AND Postgres connections stay low while 4 test workers share this container; `TestDb::fresh()` creates its own uniquely named database per test so data never collides).
- Shell timeout on `cargo test` must be ≥ 600000 ms. Cargo uses a build lock — let concurrent workers' cargo invocations wait their turn; never kill cargo.
- `crates/engine` edition 2021, **`anyhow` is NOT an engine dependency** — use `Result<(), Box<dyn std::error::Error>>` and `assert!`/`assert_eq!` (not `anyhow::ensure!`). Avoid `.unwrap()`/`.expect()` (`match`, `?` into `Box<dyn Error>`, or helper `fn req(x: Option<T>, msg: &str) -> Result<T, Box<dyn std::error::Error>>`).

## Key things to read on disk BEFORE writing tests
1. `crates/testkit/src/lib.rs` — `TestDb::fresh()` (runs `migrators::up` + `schema_ready`), `TestDb::empty()` (no migration — for fresh-vs-upgrade migration tests!), `db.pool`, and **`db.teardown().await?`** (`TestDb` does NOT drop its DB on drop unless `teardown` is called — always call `db.teardown().await` before returning from each test so databases are cleaned up on the shared PG server!). Use a tiny wrapper helper `async fn finish<T>(db: TestDb, res: Result<T, Box<dyn std::error::Error>>) -> Result<T, Box<dyn std::error::Error>>` like `apps/openengage/tests/runtime.rs` so teardown always runs even when a test assertion/Result fails early.
2. `open_engage_contracts::Config` — find how existing engine tests construct `Config` (grep `Config {` in `crates/engine/src/delivery/tests.rs` or `crates/engine/tests/delivery_recovery.rs` or `crates/engine/src/security/tests.rs` — copy an existing test `Config` builder with `master_key` and `pii_hash_key` set to test bytes and `kdl_dsn: None` so KDL pool falls back to `db.pool` — we verified `kdl_pool` returns `pool.clone()` when `kdl_dsn` is None!). Look for a public test config helper (`grep -rn "pub fn.*Config\|test_config" crates/engine/src crates/contracts/src`).
3. `crates/storage/src/delivery/connectors.rs` — exact signatures on disk for `NewConnection`, `ConnectionPatch`, `NewFlow`, `FlowPatch`, `NewDelivery`, `insert_connection`, `update_connection`, `insert_flow`, `update_flow`, `record_flow_test`, `flow_fingerprint`, `flow_tested_ok`, `list_flows`, `get_delivery`, `list_deliveries`, `delivery_stats`, `merge_flow_target`, `enqueue_partner_sync_for_run`, `flow_exists`.
4. `crates/storage/src/delivery/outbox.rs` — `enqueue_outbound_for_event(conn: &mut PgConnection, event_type: &str, subject_id: Option<&str>, dedupe_key: &str, payload: &Value) -> Result<Vec<Uuid>>` and `outbound_envelope(event_type, at, data)` — public functions you call to simulate real webhook/lifecycle emission!
   **Important**: `enqueue_outbound_for_event` also fans out to `delivery.destinations` (webhook destinations) — that's fine (0 destinations in test DB or create a disabled one), it calls `enqueue_events` internally which calls our `fan_out_lifecycle`. Verify on disk `enqueue_outbound_for_event` actually routes through `enqueue_events` (read lines ~236–250 of `outbox.rs`) — yes `enqueue_outbound` calls `enqueue_events(conn, event_type, &events, target)` where `target` is `None` for `enqueue_outbound_for_event`.
5. `crates/storage/src/ingestion.rs` — `pub async fn insert_journey_signal(conn: &mut PgConnection, event_id: Uuid, user_id: &str, event_type: &str, occurred_at: DateTime<Utc>, payload: &Value) -> Result<()>` and `crates/storage/src/ingestion.rs` module visibility in `crates/storage/src/lib.rs` (`pub mod ingestion` — verify; if `ingestion` module is `pub mod` yes check).
6. `crates/engine/src/connectors/` (`pii.rs`, `worker.rs`, `snapshot.rs`, `runtime.rs`) — read how worker resolves PII (`attributes.email` fallback — check `pii.rs` whether `attributes.email` is used when no vault row exists! If `pii.rs` ONLY decrypts vault and doesn't fall back to `attributes`, then seed profiles via ingestion PII vault helper OR insert PII vault rows via `crate`? Integration tests can't call private fns — if `pii.rs` has `attributes` fallback you're fine inserting `identity.profiles` with `attributes={"email":...}`; if `pii.rs` needs vault, use public ingestion path `open_engage_engine` ingestion to create profiles with email PII OR check what `pii.rs` does and seed accordingly — read `pii.rs` first!).
7. `docs/specs/02-database-schema.sql` around `identity.profiles` (line ~454), `segments.segment_defs` (~1042), `segments.segment_membership` (~1079), `journeys.journey_runs` (grep `CREATE TABLE journeys.journey_runs` — read NOT NULL columns & FKs needed to insert a minimal valid `journey_runs` row for partner sync run-lease test; if `journey_runs` has heavy FK chain to `journey_defs` insert minimal `journey_defs` parent row too by reading its DDL — keep SQL only in tests where allowed, `sqlx::query` in integration tests is normal and expected).

## Mock HTTP server for worker end-to-end tests
Use a `std::net::TcpListener` on `127.0.0.1:0` in a `std::thread` with non-blocking accept + `Arc<AtomicBool>` stop flag (same pattern: parse headers+Content-Length body into `RecordedRequest{method, target, headers, body}`, record into `Arc<Mutex<Vec<RecordedRequest>>>`, respond via `Arc<dyn Fn(&RecordedRequest)->(u16, Vec<(String,String)>, String)> + Send + Sync` with `Content-Length` and **`Connection: close`**, `Drop` stops flag + wakes via `TcpStream::connect` + joins thread). Build `reqwest` calls in worker via engine's internal client (engine uses its own `OnceLock` client — fine because env `OPENENGAGE_META_BASE_URL` points at loopback mock; ensure mock handler responds in < 50ms so engine's 30s timeout never stalls).

## Scenarios to implement (separate `#[tokio::test]` fns, run with `--test-threads=1`)

### 1. Migration fresh + idempotent upgrade + jobs kind CHECK
- `TestDb::empty().await?` → `open_engage_migrators::up(&db.pool).await?` → assert `Ok(UpOutcome::Applied)` or `AlreadyApplied` — match via `matches!(..., open_engage_migrators::UpOutcome::Applied)`.
- Assert `to_regclass('delivery.connector_connections')`, `'delivery.connector_flows'`, `'delivery.connector_deliveries'` are all non-null (`sqlx::query_scalar::<_, Option<String>>("SELECT to_regclass(...)::text")` — or `SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema='delivery' AND table_name='connector_connections')` clean bool).
- Assert `open_engage_storage::schema_ready(&db.pool).await?` is still `true`.
- Insert a job of `kind='connector.deliver'` directly via SQL `INSERT INTO delivery.jobs (kind, payload) VALUES ('connector.deliver', '{"delivery_id":null}'::jsonb)` — wait `payload` CHECK `jsonb_typeof(payload)='object'` and `delivery_id` null inside object is valid JSON object — use `'{"test":true}'` — succeeds (proves new kind CHECK applied on fresh DDL)!
- Also insert old kinds `'delivery.send'` and `'segment.reconcile'` — succeed (12-value CHECK didn't drop old kinds!).
- Simulate pre-existing DB missing our upgrade (e.g. run `open_engage_migrators::up` a second and third time — `AlreadyApplied` path executes `CONNECTOR_MARKETPLACE_UPGRADE` again — assert succeeds without error and tables/jobs intact!). Also test real `AlreadyApplied` branch on a DB that already existed: `TestDb::fresh()` (fresh DDL + upgrades) then call `up` twice → `AlreadyApplied` and idempotent, `schema_ready` true.

### 2. Storage repository invariants & secret hygiene
- In tx insert `NewConnection` (`provider: "meta"`, `name: "Meta test"`, `credentials_ciphertext` = encrypt of `{"access_token":"db_secret_tok_999"}` via `open_engage_engine::delivery::encrypt_secret(&cfg.master_key, ...)` — assert Some, `nonce` 12 bytes).
- Assert `conn.secret_version == 1`, `status == "connected"`, `active_flow_count == 0`.
- `insert_flow` (`audience_sync`, `target: {"audience_id":"aud_1"}`) → `status == "paused"`, `tested_config_sha256.is_none()`, `flow_tested_ok` false.
- Compute `fp = flow_fingerprint(...)`, call `record_flow_test(..., &fp, true, None)` → `flow_tested_ok` true; `flow_fingerprint` with `secret_version + 1` differs.
- `update_flow` with `FlowPatch { status: Some("active"), ..Default }` → `status == "active"` and still `flow_tested_ok` (no target change).
- `update_flow` with `target` changed (`audience_id: "aud_2"`) → status auto-pauses to `"paused"` and `tested_config_sha256` becomes `None` (`flow_tested_ok` false).
- Rotate credentials via `update_connection` `ConnectionPatch { credentials_ciphertext: Some(new_ct), credentials_nonce: Some(new_nonce), .. }` → `secret_version == 2`, `last_test_status` cleared to None.
- Assert `format!("{:?}", conn)` / DB row does not expose plaintext token in ciphertext bytes (`String::from_utf8_lossy(&conn.credentials_ciphertext)` does NOT contain `"db_secret_tok_999"`).

### 3. Transactional segment fan-out (`segment.membership.changed` and `profile.deleted`)
- Create segment row in `segments.segment_defs` (`sqlx` insert with `name`, `rule` if NOT NULL without default — check DDL — minimal required columns) + `profile` rows if FK needed (`segment_membership` FK to `segment_defs` yes; `profile` needed only for `user_id` references? FK on `segment_membership` is on `segment_id` only — insert `segment_membership` if needed for snapshot test).
- Insert active `audience_sync` flow bound to `segment_id` on connected `meta` connection with `target {"audience_id":"aud_1","remove_on_exit":true}`, `record_flow_test` fingerprint & activate flow (`update_flow` status active).
- Also insert a **paused** `audience_sync` flow on same segment (must NOT receive fan-out) and an active flow on a DIFFERENT segment (must NOT receive fan-out).
- Call `open_engage_storage::delivery::enqueue_outbound_for_event(&mut *tx, "segment.membership.changed", Some("usr_1"), "test-dedupe-1", &envelope)` inside a transaction and commit, where `envelope = outbound_envelope("segment.membership.changed", Utc::now(), json!({"segment_id": seg_id.to_string(), "user_id": "usr_1", "action": "entered", "rule_version": 1, "changed_at": ...}))`.
  - Assert active matching flow got exactly **1** `connector_deliveries` row with `op == "add"`, `kind == "audience_batch"`, `status == "pending"`, and a corresponding `delivery.jobs` row with `kind == 'connector.deliver'` and `status == 'pending'` whose `payload->>'delivery_id'` equals that delivery id.
  - Assert paused flow and other-segment flow got **0** deliveries.
- Emit `exited` for `usr_1` with `remove_on_exit` true → new delivery with `op == "remove"`; set `remove_on_exit: false` on a flow and test `exited` skips `remove` for that flow.
- Call same `enqueue_outbound_for_event` with identical `dedupe_key` (`test-dedupe-1` — note `delivery.outbound_webhook_events` dedupe happens on webhook destinations, our `connector_deliveries` dedupe is on envelope `event_id` — call with SAME envelope (`event_id` inside `envelope` unchanged!) and different `dedupe_key` so webhook dedupe doesn't hide test: assert fan-out dedupe on `(flow_id, event_id)` prevents duplicate connector delivery rows for identical envelope `event_id`!).
- Emit `profile.deleted` envelope (`outbound_envelope("profile.deleted", Utc::now(), json!({"user_id": "usr_1"}))` with `subject_id Some("usr_1")`) → assert active `audience_sync` flow receives `op == "remove"` delivery (erasure cleanup) while `record_sync` flow does NOT.

### 4. Tracked custom event fan-out (`insert_journey_signal`) & PII scrubbing
- Create active `event_forward` Meta flow (`segment_id = None`) with `target {"pixel_id":"px_1","event_names":["Purchase"],"event_mappings":{"Purchase":"Purchase"}}` and tested + active.
- Also create active `event_forward` flow for `"Signup"` only (should NOT match `"Purchase"`), and an active `notification` Slack flow with `segment_id = None` and `target {"channel":"C1","event_types":["Purchase"]}`.
- Call `open_engage_storage::ingestion::insert_journey_signal(&mut *tx, event_id, "usr_1", "Purchase", Utc::now(), &json!({"event_type":"Purchase","properties":{"value":19.99,"currency":"USD","email":"raw_pii@example.com"}}))` inside tx & commit.
  - Assert Meta `event_forward` flow got `kind == 'event'`, `op == 'send'` delivery whose `payload` `properties` contains `"value":19.99` and **does NOT contain `"raw_pii@example.com"`** (PII stripped in payload `properties`!) — check `payload.to_string()` does NOT contain `"raw_pii@example.com"`.
  - Assert `"Signup"` flow got 0 deliveries; Slack flow got `notification` delivery.
  - Call `insert_journey_signal` again with the **same `event_id`** (dedupe key `event:{event_id}` conflicts → `rows_affected() == 0`) → assert delivery counts for Meta flow unchanged (no double-forward on retried ingestion!).
  - Insert a custom event `"UnmappedEvent"` → assert Meta flow with `event_names:["Purchase"]` gets **0** new rows.

### 5. End-to-end engine worker `tick` against mock HTTP (Meta Custom Audience happy path + auto-target save)
- Start `MockServer` returning `200 {"id":"aud_created_123"}` for `customaudiences` create and `200 {"success":true}` for `/users` (or route by target path in mock closure!). Set `std::env::set_var("OPENENGAGE_META_BASE_URL", server.base_url.clone())` at start of test and `std::env::remove_var("OPENENGAGE_META_BASE_URL")` before teardown/return (use guard struct `EnvGuard` with `Drop` calling `remove_var` so panic/early return also cleans env — edition 2021 safe).
- Create connection (`credentials` JSON `{"access_token":"worker_secret_tok_abc"}` encrypted with `cfg.master_key`, `public_config` `{"ad_account_id":"act_42"}`), flow `audience_sync` `segment_id` with `target {"audience_name":"Auto Audience","identifier_priority":["email"]}` (audience_id intentionally empty to test auto-create!), record test fingerprint (`flow_fingerprint` on initial target) and set status `'active'`.
- Insert `identity.profiles` row for `"usr_w1"` with `attributes = json!({"email":"WorkerUser@Example.com"})` (or minimal columns from DDL — `user_id` and defaults suffice; set `attributes`) and `segments.segment_membership` row if needed (fan-out only needs `segment_defs` FK — insert `segment_membership` for snapshot path).
- Enqueue a `segment.membership.changed` `entered` event via `enqueue_outbound_for_event` for `"usr_w1"` → call `open_engage_engine::connectors::tick(&db.pool, &cfg).await?` once (or loop up to 3 times with small sleep until delivery leaves `pending` — snapshot creates child jobs that need a subsequent tick to execute child batches! For normal `audience_batch` single tick processes it directly; loop `for _ in 0..5 { tick(...).await?; if pending==0 {break;} sleep(50ms).await; }` handles both!).
- Assert:
  - Delivery row(s) reached `status == "delivered"` (`failed_count == 0`, `delivered_at` Some).
  - Mock received POST to `customaudiences` AND POST to `/aud_created_123/users` with body containing sha256 of `"workeruser@example.com"` and NOT containing plaintext `"WorkerUser@Example.com"`.
  - `flow.target` now has `"audience_id": "aud_created_123"` merged (`merge_flow_target` path worked!) and flow `status` is still `"active"` and `flow_tested_ok(&flow, &conn)` is still `true` (fingerprint updated after auto-create!).
  - DB `request_preview::text` and `response_preview::text` and `payload::text` contain **NO** `"worker_secret_tok_abc"` and **NO** `"WorkerUser@Example.com"`.
  - `delivery.jobs` has **0** jobs left in `'processing'` status (all claimed jobs completed cleanly, no stuck leases!).

### 6. Worker auth-failure, retryable-429, and stale-fingerprint gates
Run as sequential sub-checks (or separate `#[tokio::test]` fns):
- **Auth invalid (Meta code 190)**: flow active & tested, mock returns HTTP 400 `{"error":{"code":190,"type":"OAuthException","message":"Invalid token"}}` on send. Enqueue `entered` for `"usr_w1"`, run tick loop. Assert delivery `status == "dead"`, connection `status == "needs_attention"`, flow `status == "paused"` (flows paused on auth invalid — Braze behavior!), and `delivery.jobs` 0 left `'processing'`.
- **Retryable 429**: fresh flow/connection (or reactivate after reconnect — simplest create a fresh flow + connection for isolation!). Mock returns HTTP 429 with header `Retry-After: 60` and body `{"error":{"code":17,"message":"rate"}}`. Enqueue event, run **ONE** `tick`. Assert delivery `status` is back to `"pending"` (rescheduled, `due_at > now()` — not `processing`!) and its job(s) are not stuck in `'processing'`. Also assert mock request count == 1 (did not hammer).
- **Stale fingerprint after credential rotation**: fresh flow active & tested. Rotate connection credentials via `update_connection` with new ciphertext (`secret_version` bumps). Enqueue event, run `tick`. Assert delivery was **cancelled** (`status == "cancelled"`) with reason mentioning test required / stale, flow became `'paused'`, and mock received **0** send calls (no data sent to provider with untested rotated config!). Clean up env var via guard.

### 7. Journey `partner_sync` queueing (`enqueue_partner_sync_for_run`)
- Create `audience_sync` flow (active + connection `connected`) and an inactive (`paused`) `audience_sync` flow.
- Minimal `journeys.journey_runs` row (read `journeys.journey_runs` and parent FK `journey_defs` DDL in `docs/specs/02-database-schema.sql` and insert required parent + run rows with `status='running'`, `lease_id = <some uuid>`, `lease_until = clock_timestamp() + interval '5 minutes'`, `user_id='usr_j1'`) — if inserting `journey_runs` requires `journey_version` or `context` fields supply valid minimal values from DDL.
- Call `open_engage_storage::delivery::enqueue_partner_sync_for_run(&db.pool, run_id, lease_id, journey_id, "usr_j1", "node_1", active_flow_id, "add", "fail").await?` → returns `Ok(())`; assert 1 `journey_step` delivery row created with `op='add'` and `payload.user_ids == ["usr_j1"]`, and job `kind='connector.deliver'` exists. Call again with same args → returns `Ok(())` and **no duplicate** delivery (`dedupe_key` idempotent!).
- Call with wrong `lease_id` (different UUID) → returns `Err(StorageError::Conflict(...))` (run lease check works!).
- Call with inactive flow and `on_missing_flow = "continue"` → `Ok(())` and **no** delivery inserted; with `on_missing_flow = "fail"` → `Err(StorageError::NotFound(...))`.

## Finishing
- Run until all tests pass (or only genuine product bugs remain failing — report them clearly with exact failure output). Re-run command:
  `OPENENGAGE_TEST_DATABASE_URL='postgres://postgres:postgres@127.0.0.1:28771/postgres' OPENENGAGE_DB_MAX_CONNECTIONS=4 cargo test -p open-engage-engine --test marketplace_db_worker -- --test-threads=1`
- Run `cargo clippy -p open-engage-engine --test marketplace_db_worker` and fix clippy warnings in your file only. Do NOT leave `unwrap()`/`expect()` in your file (`clippy::unwrap_used` is deny!).
- Confirm every test calls `db.teardown()` (via `finish` wrapper) so test databases are dropped; optionally verify via SQL `SELECT count(*) FROM pg_database WHERE datname LIKE 'oe_test_%'` after your run and drop leftover databases from YOUR run only if cleanup failed.
- Report in `worker_done`: exact `cargo test` result line (N passed, M failed), list of `PRODUCT BUGS FOUND` (each with minimal repro and evidence, or "none"), and confirm ONLY `crates/engine/tests/marketplace_db_worker.rs` was created/edited.

Placement: this machine (local), local workspace shared with coordinator and swarm.
