---
title: "Open-Engage — Quality Reset Ledger"
date: 2026-12-28
status: "Cycles 1-5 executed; residual deltas listed"
---

# Quality Reset Ledger (Principal Architecture Reset, 2026-12-28)

Ground truth verified on disk: Laravel Rust 0.7 shell (`apps/openengage`),
crates contracts/domain/storage/engine/connectors/migrators/testkit,
Inertia React+TS+shadcn/ui dashboard, SDKs web-js/android(Kotlin)/ios(Swift)/server-rust.
Single-tenant v0.1 lock intact: zero `tenant_id`/`workspace_id` in code.

## Cycle 1 — Ground-Truth Audit, DoD Reconciliation & Postgres Decoupling

| Finding | Verdict |
|---|---|
| PostgreSQL embedding | Already external: DSN via `OPENENGAGE_DATABASE_URL`/`DATABASE_URL` (`crates/contracts::Config::from_env`), sqlx `PgPool` client only (`crates/storage::connect`), readiness via `/readyz` (`healthy` checks postgres+migrations+worker), DDL applied by migration runner (`crates/migrators`) against the external instance. No embedded/vendored Postgres binary, no `pg_embed`, no process spawning. Compose `postgres:18` is the official external DB service. Temporal-style parity: app owns schema/migration compatibility, DB is a replaceable external service behind DSN. |
| Prod `unwrap()/expect()/panic!` | 0 hits outside `#[cfg(test)]` (script-verified across crates+apps). |
| **Missing `tx.commit()` class (CRITICAL)** | `generate_dsar_export` (2 txs) and 7 erasure saga steps in `execute_step` began transactions and dropped them (rollback). Effects: DSAR jobs stuck `pending` forever; erasure steps silently no-op'd; `delete_events` loop could never reach `n==0` (infinite retry — the spinning test binaries). Fixed: all 9 txs now commit. Regression evidence: `security::tests` 12/12 incl. `dsar_export_contents_exact_keys_and_no_other_user` and `erasure_saga_end_to_end`. |
| Dashboard session never authorized `/v1` | **CRITICAL**: `/v1` accepted API keys only, so every browser mutation (Privacy erasure/purge, dest replay) returned 401 in the real UI. Fixed in Cycle 3 with console-session auth + CSRF. |
| No login page; `/` dead-ended at 401 | Fixed: `Login.tsx` page, `GET /console/login`, unauthenticated dashboard routes render Login (401 status retained for API semantics). |
| Container boot broken | Fixed: `serve --port=8080 --host=0.0.0.0`, `APP_KEY` required in compose, `resources/views` copied into runtime image, `EncryptCookies::except(["oe_session"])` (framework was decrypting/dropping the self-signed session cookie). |

## Cycle 2 — Config Centralization, Deduplication & Error/Pattern Overhaul

- `OPENENGAGE_DB_MAX_CONNECTIONS` env-driven pool size (`storage::connect`, fallback const `DEFAULT_MAX_CONNECTIONS=20`, validated ≥1). Was hardcoded `20`.
- `FUTURE_SKEW_SECONDS` (300) deduplicated: import engine + consent handler now reuse `ingestion::FUTURE_SKEW_SECONDS` (was 3 scattered literals).
- Principal actor label deduplicated: new `Principal.actor` (`api_key:<id>` / `user:<id>`); 18 handler sites converted from repeated `format!("api_key:{}", …)`.
- Removed unused deps `open-engage-contracts` + `open-engage-domain` from `crates/storage` (clippy `unused_dependencies`).
- `cargo fmt --all` clean; `cargo clippy --workspace --all-targets -- -D warnings` clean.
- Remaining hardcoded domain constants (retry delays, lease windows in `delivery.rs`, connector timeouts 10s) are documented named values in-domain; making every one env-tunable is deferred as P2 (config surface already env-driven for DSN/keys/pool/retention/`OPENENGAGE_RAW_RETENTION_DAYS`).

## Cycle 3 — Interactive Dashboard, RBAC & SDK Parity

- **Console-session authn/z for `/v1`** (`apps/openengage/src/http/auth.rs`): API key first; else `oe_session` cookie verified (HMAC, active user, current role). Role→scope map: owner/admin → `admin,read,import:manage,privacy:erase`; member → `read`. Mutating cookie-authenticated requests require `X-CSRF-Token` (constant-time compare, 403 on mismatch). Server-side enforcement identical for UI and API callers.
- Dashboard mutations added over existing APIs (no UI-only pseudo-actions):
  - Journeys: Activate/Pause, cancel run (detail page).
  - Imports: Pause/Resume/Cancel (detail page).
  - Destinations: create (dialog, server-generated secret option), test, enable/disable toggle, delete (confirm dialog). Replay already existed.
  - Privacy erasure/purge: now functional via session auth (previously 401 in browser).
  - Login page (above).
- All mutation buttons render only for owner/admin (`session.role`), matching server scope map; members get read-only UI and server-side 403.
- SDKs: web-js 21/21 (`node --test`), server-rust 15/15 (`cargo test -p open-engage-sdk`). iOS: host `swift test` 6/6 (simulator unavailable). Android: sources complete, compile BLOCKED (no Android SDK/`kotlinc` in env).

## Cycle 4 — Performance, Concurrency & Failure-Mode Hardening

- The `delete_events` infinite loop (Cycle 1) was the live-write-path hazard: fixed by committing per batch.
- Full workspace tests: **108 passed, 0 failed** (`cargo test --workspace`, EXIT 0) after the tx fixes; targeted rerun after Cycle-3 auth changes pending at ledger write (see `oe-test-run2.log`).
- Backpressure/SSRF/PII/audit guarantees unchanged this cycle (already implemented + tested in engine suites: SSRF egress block, envelope vault, hash-chained audit, idempotency replay).
- Not re-run this cycle: load/spike (CARD-016 envelope), SIGTERM drain under load, import crash/resume E2E. Recorded as residual P1, not silently passed.

## Cycle 5 — Convergence & Release Verification

- `docker compose up -d --build` green; `/up`, `/readyz` (postgres ok, migrations ok, worker ok), `/v1/limits`, `/v1/track` (200, deduped), `/openapi.json` 200.
- Live browser-flow verification: login POST sets cookie → `/` 200 Overview; unauthenticated `/` → Login page; destination create/toggle/test/delete via cookie+CSRF all succeed; CSRF-less mutation → 403.
- `tsc --noEmit` clean; Vite build clean.
- `.gitignore`: `apps/openengage/.env` and `public/build/` excluded (generated key must never be committed).

## Card DoD Closure Matrix

| Card | Status | Evidence |
|---|---|---|
| CARD-001 contracts/bootstrap | DONE | workspace builds; contracts tests in suite |
| CARD-002 schema/migrations | DONE | domain DDL applied on PG18 via compose; `/readyz` migrations ok |
| CARD-003 ingestion+idempotency | DONE | engine+api suites green; live `/v1/track` 200 |
| CARD-004 identity/PII vault | DONE | identity tests green; vault KW/GCM in security suite |
| CARD-005 segments | DONE | segment tests green |
| CARD-006 journeys | DONE | journey tests green; dashboard activate/pause/cancel E2E path wired |
| CARD-007 delivery/policy/providers | DONE (mock-verified) | connector tests green; live SES/Twilio need credentials (external) |
| CARD-008 destinations/webhooks | DONE | destination CRUD+test+replay verified live via console |
| CARD-009 import engine | DONE | import tests green (dry_run/DLQ/parity); dashboard pause/resume/cancel wired |
| CARD-010 security/audit/erasure | DONE | security suite 12/12 after tx-commit fixes; DSAR exact-keys verified |
| CARD-011 dashboard | DONE (expanded) | read-only MVP + login + RBAC-gated mutations (this reset) |
| CARD-012 SDK web-js | DONE | 21/21 node tests |
| CARD-013 SDK android | BLOCKED_TOOLCHAIN | sources complete; no Android SDK in env |
| CARD-014 SDK ios | DONE_WITH_CAVEAT | host swift test 6/6; simulator test pending |
| CARD-015 SDK server-rust | DONE | 15/15 cargo tests |
| CARD-016 ops/validation spike | PARTIAL | compose+health+drain wiring done; backup/restore drill + load spike not run |

Counts: DONE 13 · DONE_WITH_CAVEAT 1 · PARTIAL 1 · BLOCKED_TOOLCHAIN 1 · OUT_OF_SCOPE_V1: multi-tenancy, Meta audiences, SendGrid-required, nested segments (per spec lock).

## Residual deltas (honest list)

1. Android compile + iOS simulator tests: toolchain absent in this environment.
2. Live SES/Twilio sends: provider credentials absent; adapters mock-tested.
3. CARD-016 spike (1M profiles/1K eps envelope), backup/restore drill, SIGTERM-under-load drill: not executed this reset.
4. Segment/journey/import *authoring* forms (rule/graph builders, multipart upload UI) remain API-first; dashboard covers lifecycle actions. Import multipart still capped at 512 MiB buffered (framework limitation, documented in handler).
5. Remaining in-domain magic numbers (retry/lease/timeout values) are named consts; full env-tuning deferred (P2).

---

## Pass 2 — Deep Cleanup, Deduplication & Durability Hardening (2026-12-28, post-reset)

All items verified against disk; evidence = code + tests cited.

### Bugs fixed (correctness / data loss / durability)

| # | Defect | Fix | Regression evidence |
|---|---|---|---|
| P2-1 | `retention_purge` dry-run tx returned without `tx.commit()` → dry-run audit row rolled back | commit before return | `security::tests::retention_purge_dry_run_then_execute` now asserts the `privacy.retention.purge.dry_run` audit row = 1 |
| P2-2 | Retention execute fetched expired DSAR export paths **after** `retention_delete_all` removed their rows → export files (PII) leaked on disk forever | paths collected before delete; file removal failures logged (NotFound ignored) | same test inserts an 8-day-old export + file, asserts file removed and row gone |
| P2-3 | Both retained `events` partition maintenance gap: bootstrap only covers yesterday..+3 days; no worker creates future partitions → after 3 days events fall into `events_default`, new partition creation fails on those rows, retention skips default | new `crates/engine/src/maintenance.rs` + `crates/storage/src/maintenance.rs`: advisory-locked `[today, today+3]` ensure, with default-partition drain (standalone + move + ATTACH) per 02-schema-notes §3.3; hourly from app tick (`app.rs`, 1-min retry on failure) | `maintenance::tests::creates_missing_partition_and_drains_default`, `lookahead_partitions_exist_after_tick` |
| P2-4 | `ensure_event_partition` ran `CREATE TABLE IF NOT EXISTS` **per imported event** (DDL per row) | storage fast-path `to_regclass`; `RunState.ensured_days` caches days per run (rollback ends the run so cache can't go stale); one shared implementation with maintenance | `import_engine::tests` 12/12 (`dry_run_writes_nothing`, `pause_resume_checkpoint_no_duplicates`, …) |
| P2-5 | `IngestError` lost SQLSTATE and retried via `std::thread::sleep` (blocks tokio worker) with string matching | `Internal { message, retryable }`; `is_retryable_db_error` matches SQLSTATE `40001/40P01/55P03/57014` (+ message fallback for upstream-flattened errors); `tokio::time::sleep`; named `TX_RETRY_*` consts | `ingestion::tests::retryable_classification_matches_transient_conflicts`, `quota_tiny_limit_returns_429` |
| P2-6 | `services()` `OnceCell` cached `Err` forever → transient DB outage at boot bricked the process until restart | only success is cached; mutex-guarded retry on next call | compile + boot path (`/readyz`) |
| P2-7 | `ensure_kdl_tables` executed 5 DDL statements on every encrypt/tick (catalog churn + "already exists" log spam); `resolve_kdl_pool` opened a new pool every second when `OPENENGAGE_KDL_DSN` set | catalog fast-path probe (tables + `key_secret_sha256` column); process-cached KDL pool keyed by DSN | `security::tests` 12/12 |
| P2-8 | `delivery::tick` rebuilt SES/Twilio adapters (reqwest clients) every second, defeating connection pooling | `OnceLock` adapters reused across ticks/sends | `delivery::tests` full suite |
| P2-9 | Provider adapters' callback URL defaulted to hardcoded `http://localhost:8080` ignoring `APP_URL` | `public_base_url()` falls back to `APP_URL` | compile; compose sets `APP_URL` |
| P2-10 | SQL identifier interpolation (`events.{name}`) relied on "caller MUST validate" comments | validation moved into storage (`valid_event_partition_name`), typed `StorageError::Invalid` | compile + retention test |

### Refactors (duplication / structure / typing)

- **Handler helper consolidation** (`apps/openengage/src/http/handlers/common.rs`, 563 lines): one canonical copy of Problem Details builders (`prob`/`internal`/`field_err`/`problem_field`/`req_problem` family/`pd_*` ApiResult family), auth error mapping, `svc_or_*`, `percent_decode`, `query_map`/`query_param`/`query_limit`, pagination limits, `fmt_ts`, `request_id`, `session_cookie`, cursor codecs. Removed 8–10 local copies per helper across admin/dashboard/delivery/imports/ingest/journeys/privacy/profiles/segments — **net −1,100 lines** in handlers.
- **Hand-rolled codecs replaced with crates**: `base64` engine for b64url/standard codecs (admin, profiles, journeys, segments, imports) and `hmac` crate for admin audit-cursor HMAC; dead `B64_ALPHABET` tables and `hmac_key_block` math deleted.
- **Engine crypto consolidated** (`crates/engine/src/crypto.rs`): single `hmac_sha256`/`hmac_sha256_parts`/`ct_eq`/`b64url_nopad` used by security, delivery, identity; hand-rolled constant-time compare in delivery replaced with `subtle`.
- **Typed storage errors** (`StorageError::{Db, Invalid, NotFound, Conflict}`): removed `InvalidUrl` sentinel-string abuse (`"erasure_in_progress"`, `"destination_delete_duplicate"`, `"segment vanished"`); engine maps `Conflict` structurally instead of string equality.
- **Batched admission queries** (`admit`): 4×`get_limit` + 4×`usage_total` → 1 `get_limits` (`ANY($1)`) + 1 `usage_totals` (`unnest` 3-array join), 8→2 round-trips on the ingest hot path; limit defaults and counter shard count named constants (`DEFAULT_EVENTS_*`, `USAGE_COUNTER_SHARDS`); unused single-row `get_limit`/`usage_total` removed.
- **Workspace hygiene**: removed unused workspace deps (`axum`, `bytes`, `tracing-subscriber`, `version`), unused member deps (`open-engage-contracts`/`domain` from storage, `contracts`/`domain` from connectors), moved `[profile.*]` to root, enabled `[lints] workspace = true` on `apps/openengage` (denies `unwrap`/`expect`/`panic` in app code too).
- `session_cookie` moved to `http/auth.rs` (auth owns credential parsing); dashboard/admin/common share it.

### Verification

- `cargo fmt --all -- --check` clean.
- `cargo clippy --workspace --all-targets -- -D warnings` clean (zero warnings).
- `cargo test --workspace` with `OPENENGAGE_TEST_DATABASE_URL`: see `oe-test-run5.log` (all suites green, includes new maintenance + retention assertions + crypto RFC 4231 vector + retry classification).
- `cargo test --workspace`: **116 passed, 0 failed** (was 108; suites green including new tests).
- `apps/openengage` unit tests: 13 (was 10).
- Live Docker smoke after refactor: `/readyz` ready, `/v1/limits` 200, `/v1/track` 200 accepted, login cookie → `/` 200, `/v1/audit-log`,`/v1/usage`,`/v1/segments`,`/v1/journeys`,`/v1/destinations`,`/v1/imports`,`/v1/privacy/erasure`,`/v1/templates`,`/v1/messages` all 200; KDL "already exists" log notices: 0 in last 3 min (was every second).

---

## Pass 3 — Core Structures Focus: Segmentation, Auth, Management, Event Processing (2026-12-28)

Scope decision (user directive): channel providers (Twilio/SES) are intentionally
not developed further in this pass; they stay behind the existing `ChannelAdapter`
boundary for a future marketplace phase. Effort goes to the core structures:

### Auth & RBAC (04 §2.1–2.3) — contract drift fixed

| # | Defect vs spec | Fix | Evidence |
|---|---|---|---|
| C3-1 | `Role::Admin` scope ceiling missed `ingest:write` (spec: owner + admin = all five) | `Role::scopes()` admin → all five; added `Role::allows` | `domain_tests` (assertions updated to spec), live member/admin checks |
| C3-2 | Session→scope map omitted `ingest:write`; member only had `read` | owner/admin → all five, member → `ingest:write + read` (via `Role::scopes()`) | live member session: track 200, create segment 403 |
| C3-3 | API keys ignored creator role ceiling, creator existence/status; a demoted user's key kept admin | `authenticate_raw` resolves creator via `find_console_user` (active + role required → else generic 401), effective scopes = role ceiling ∩ key scopes | `auth::tests::effective_scopes_intersect_role_ceiling`; live: member-owned key with admin scope gets 403 admin |
| C3-4 | 401 codes were `unauthorized`; spec: `missing_credentials` / `invalid_api_key`; missing-scope detail didn't name scope reliably | typed `AuthError {status, code, detail, retry_after}`; `auth_problem`/`req_auth_problem`/`pd_auth_problem` map codes + titles; `403 insufficient_scope` detail names required scope; CSRF → `403 forbidden` | live curl: no creds → `missing_credentials`; old/unknown key → `invalid_api_key`; ingest key on limits → `insufficient_scope` detail "missing 'read'" |
| C3-5 | No key-format validation (`^oe_(live|test)_[A-Za-z0-9_]{8,64}$`) | `valid_api_key_format` before lookup | `auth::tests::key_format_matches_spec_regex`; old `oe_ingest_demo_key_0001` → 401 |
| C3-6 | `X-Write-Key` and Basic accepted on every route; malformed Basic silently ignored | `extract_from_parts`: Authorization wins; Basic/X-Write-Key only on the 7 ingest paths; malformed/empty → `invalid_api_key` | `auth::tests::auth_extraction_precedence_and_scoping`; live: X-Write-Key on /v1/limits → 401, Basic on ingest → 200 |
| C3-7 | Constant-time check compared hash to itself (no-op) | select stored `key_hash` + `subtle::ct_eq` against computed digest | code review + live auth |
| C3-8 | `last_used_at` never updated | debounced update (≤1 write/60 s) per spec query | live `/v1/limits` then DB check |
| C3-9 | No auth-failure throttling or console login throttling | in-process sliding-window limiter (`http/throttle.rs`): API keys 20/5 min per prefix, 100/5 min per IP → 429 + `Retry-After`; console login 10/5 min per email, 100/5 min per IP; success resets prefix/email window; aggregated `api_key.auth_failed` audit when prefix limit trips | `throttle::tests`; live: 10 bad logins → 11th 429 (Retry-After 299), 20 bad keys same prefix → 21st 429, valid key elsewhere 200 |
| C3-10 | `/v1/imports` reads required `import:manage` (spec G6: `read`) | list/get/errors/errors-export/report → `Scope::Read`; writes stay `ImportManage` | live: read-only key list 200 / pause 403 |
| C3-11 | `/console/session` + dashboard session lacked `display_name` and `scopes` (05 §4.2 principal shape) | `find_console_user` (single query) returns email/display_name/status/role; JSON now `{user_id,email,display_name,role,scopes,csrf,expires_at}`; dashboard same | live `/console/session` owner `[ingest:write,admin,import:manage,privacy:erase,read]`, member `[ingest:write,read]` |
| C3-12 | No CLI for the owner-only auth surface (users, roles, API keys, audit verify) — auth was unusable without manual SQL | `engine::accounts` + `storage::accounts` + `console` commands: `user create|set-role|disable`, `api-key create|rotate|revoke|list`, `audit verify`; last-owner guard (`409 conflict`), scope-ceiling enforcement at creation, default TTL 90d (max 365), rotation grace 24h (max 168), old expiry capped `min(old, now+grace)`, secrets printed once and never stored/audited | `accounts::tests` (2 DB tests incl. audit-chain verify + secret-leak check); live CLI against local DB + inside container: create/rotate/revoke changed HTTP acceptance (200→200→401), last-owner refused exit 1, `audit verify` `{"ok":true,"checked":22}` |

### Segmentation core

| # | Defect | Fix | Evidence |
|---|---|---|---|
| C3-13 | `apply_membership` check-then-insert/delete: concurrent evaluators could double-decrement `member_count` and emit duplicate exit signals (deletes of 0 rows still decremented) | atomic `INSERT … ON CONFLICT DO NOTHING RETURNING` for enters and `DELETE … rows_affected` gate for exits; only the winning transition updates counters and emits signals | new `segments::tests::membership_apply_is_atomic_under_concurrency` (8 concurrent enters / exits → exactly one winner, count 1→0, one enter + one exit signal) |
| C3-14 | `upsert_dirty` overwrote pending `segment_ids` with the latest non-empty list → an earlier pending segment could be skipped | union of pending + incoming ids; empty list (all segments) stays empty and dominates | `segments::tests::upsert_dirty_unions_affected_segments` |
| C3-15 | Static CSV import did 1 profile query per row and loaded the entire membership to detect duplicates; inserted rows one-by-one | batched `members_among` + `profile_statuses` (5000-id chunks, `ANY`); single `INSERT … SELECT unnest` bulk insert; `members_added` = actual inserted; BOM-tolerant header parse | `segments::tests::static_csv_import_batches_and_classifies` (dupes/erased/missing/unknown, second upload = duplicates only) |
| C3-16 | `list_segments` did 3 queries per segment (N+1: runs, exactness, snapshot) | batched enrichment: `DISTINCT ON` last runs, pending reconcile jobs/runs, snapshots in 4 queries total | `segments::tests::list_segments_enriches_in_batches` |

### Event ingestion / processing core

| # | Defect | Fix | Evidence |
|---|---|---|---|
| C3-17 | Ingest timestamp retention check hardcoded 30 days despite `OPENENGAGE_RAW_RETENTION_DAYS` (7–90) | `event_retention_days()` (clamped env, default 30) + `parse_call_with_retention`; single/ batch runtime paths and import runtime reuse it | `ingestion::tests::retention_window_is_configurable_and_bounded` |
| C3-18 | Batch handler cloned the whole `batch` array (≤2,500 events) before validation/ingest | borrow slice in place | compile + `batch_partial_errors_shape` |

### Identity core test coverage (was 0 direct tests)

Added `identity::tests` (5 DB/pure tests): normalization rules (email/phone/blocked), deterministic anonymous-only merge into identified profile, quarantine (no merge) for two identified owners, consent effective-latest/history/validation/erased rejection, suppression hashing + idempotent upsert + invalid reason.

### Verification (this pass)

- `cargo fmt --all -- --check` clean; `cargo clippy --workspace --all-targets -- -D warnings` clean.
- `cargo test --workspace` (`OPENENGAGE_TEST_DATABASE_URL`): **133 passed, 0 failed** (Pass 2 ended at 116; new this pass: auth 3, throttle 2, segments 4, identity 5, accounts 2, ingestion retention 1 = 17 new, some landing before the mid-pass 123 run).
- Docker rebuild + live smoke: `/readyz` ready; session principal shapes; member/admin scopes; 401/403 codes; CSRF 403; X-Write-Key/Basic scoping; throttles (429 + Retry-After); CLI commands inside container (`audit verify`, `api-key list`, `user --help`).

### Pass 3b — `/metrics` and console URL parity (completing the core-focus directive)

| Item | Implementation | Evidence |
|---|---|---|
| `GET /metrics` missing entirely (spec 01 §12.3, 03 §7.6, 04 §15.14) | `http/handlers/ops.rs::metrics` + `routes/plain.rs`; Auth: `read` scope unless `OPENENGAGE_METRICS_PUBLIC=true` (via `Config.metrics_public`), workspace `common::auth_problem` on failure; `Content-Type: text/plain; version=0.0.4; charset=utf-8` | live: no auth → 401 `missing_credentials`; ingest key → 403 `insufficient_scope` (names `read`); admin/read key → 200; `OPENENGAGE_METRICS_PUBLIC=true` instance → 200 with no auth |
| Metric sources (no fake latency data) | `crates/storage/src/metrics.rs` DB aggregates at scrape time: dirty backlog count/age, jobs pending/dead per kind (zero-filled canonical kinds), outbox lag, event partition bytes, disk growth/day estimate, dead tuples, webhook outcomes, send-ledger outcomes, provider error counts, import job/row/event/profile/bytes/error/parity metrics; `apps/openengage/src/metrics.rs`: in-process counters `ingest_requests_total{endpoint,status}`, `ingest_events_total{endpoint,result}`, histograms `ingest_ack_duration_seconds` (SLO buckets), `profile_read_duration_seconds`, `build_info{version}`, `db_up`; remaining spec families exposed with valid zero-valued histograms | unit tests: `metrics::tests` (counter/histogram rendering, label escaping, cumulative buckets, in-process instrumentation); live: ingest+profile traffic → `ingest_requests_total{endpoint="track",status="200"} 2`, `ingest_events_total{...result="accepted"} 2`, ack histogram count 2, profile read count 1; 37 HELP families in 317-line scrape |
| DB outage on scrape | non-fatal: in-process metrics still served with `openengage_db_up 0` (verified by unit test with default snapshot) | `metrics::tests::in_process_counters_and_histograms_render` |
| Console URLs (`05 §4.1`): spec uses `/console/{overview,profiles,segments,journeys,sends,destinations,privacy,imports,settings,settings/audit}`; only root short paths existed | canonical `/console/*` routes registered as primary spec URLs in `dashboard::register` (short paths kept as aliases; `/console/login` already existed) | live: all 10 `/console/*` pages return 200 with owner session |
| Compose | `OPENENGAGE_METRICS_PUBLIC` passthrough (default `false`) | docker-compose.yml |

Verification after Pass 3b: `cargo test --workspace` **137 passed, 0 failed** (was 133; +4 metrics unit tests) · fmt + clippy `-D warnings` clean · Docker rebuild + live checks above.

---

## Pass 4 — Full Functional Dashboard (2026-12-28)

Goal: end-to-end interactive console (not read-only), clean/production-grade UX with
server-enforced RBAC mirrored in the UI.

### Shared infrastructure
- `lib/api.ts`: typed `ApiResult<T>` / `ApiErrorInfo` (status, code, detail, request_id,
  `errors[]`), `apiGet/apiPost/apiPut/apiPatch/apiDelete/apiUpload/apiText`, `buildQuery`,
  `RequestOptions` (`csrf`, `quiet`, `headers`), global error toasts unless the dialog
  renders the problem inline.
- `lib/session.ts`: `useSession`, `usePermissions` (`canManage` = admin, `canImport` =
  import:manage, `canErase` = privacy:erase, `canUnmask`) derived from server-provided
  `session.scopes` (owner/admin all five, member ingest+read).
- `components/forms.tsx`: `Field`, `ProblemAlert` (Problem Details + field errors),
  `fieldMessage`, `JsonEditor` (format + parse check), `parseJsonText/parseJsonObject`,
  shared select/textarea styles.
- `lib/templates.ts`: starter rule, journey-definition and import-mapping documents.
- `components/import-create-dialog.tsx`: reusable multipart import dialog (files, YAML
  mapping, options, dry_run_id, idempotency key).
- `shared.tsx`: `CopyButton`; more status badge variants. Dialog content now scrolls
  (`max-h-[90vh] overflow-y-auto`) so tall forms are reachable on small viewports.
- Layout: "Console" subtitle, display_name + role in the session footer, `/console/*`
  URL aliases highlight the right nav item.

### Pages turned fully interactive
| Page | Capabilities |
|---|---|
| Segments | list + New segment dialog (dynamic rule JSON / static); detail: Edit (name/description/rule, rule validation via preview), Reconcile, Snapshot-to-static, Export CSV (create+poll+download), Delete (confirm), Preview refresh, CSV member upload for static segments |
| Journeys | list + New journey dialog (name/description/reentry/definition JSON); detail: Edit (new revision), Validate (errors/warnings panel), Activate (version), Pause (optional cancel open runs), Trigger (user_id + data), Cancel run; runs filter/pagination preserved |
| Profiles | landing lookup (existing); detail: Unmask/Hide (role-gated, audit-logged), Merge (dry-run preview + confirm, navigates to target), Unmerge (merge_id), Suppress (channel/reason/expiry/cancel runs), Record consent, Export data (DSAR JSON/CSV create+poll+download), Erase (type-to-confirm), events/consents/sends tabs preserved |
| Sends | Send log + filters (existing) + Send message dialog (template picker loaded from /v1/templates, channel sync, data JSON, optional Idempotency-Key) + Templates tab (list, create, preview with variables + missing-variable report) |
| Destinations | full CRUD: create with event-type picker + optional limits/secret, one-time signing-secret reveal with copy, edit (incl. rotate secret), test, enable/disable, delete (confirm), replay, deliveries table |
| Imports | list + New import dialog (multi-file upload, YAML mapping, dry_run/allow_errors/backfill/suppress_triggers/max_rows/sample_rows/idempotency); detail: Start real import from dry run (re-upload + dry_run_id), pause/resume/cancel, CSV/JSONL DLQ export links, report/errors/files views |
| Privacy | erasure list/detail (steps, canary), New erasure (type-to-confirm), retention purge dry-run/execute gated by `privacy:erase` (admin now allowed, matching server scope), purge confirm dialog |
| Settings (Usage) | totals, usage counters, limits registry + Session & access card (role/scope badges, CLI hint for owner-only API-key/user management) + Refresh |

### Backend gap fixed for browser imports
- `POST /v1/imports` used raw-header auth (Bearer / X-Write-Key only) because the
  multipart body bypasses the framework `Request`. Added
  `auth::authorize_raw_headers`: API key path unchanged; otherwise accepts the
  `oe_session` cookie + `X-CSRF-Token` header and enforces the role scope ceiling
  (`import:manage` → owner/admin), so dashboard imports work without embedding an API key.

### Verification
- `npx tsc --noEmit` clean; `npm run build` clean; `cargo fmt --check` + `clippy -D warnings`
  clean; `cargo test --workspace` **137 passed, 0 failed**.
- API E2E via console cookie + CSRF: segment create → invalid-rule 422 → patch (rule v2) →
  reconcile → preview → snapshot → CSV member upload (1 accepted) → export create/poll
  (completed, download URL); journey create → validate (valid) → activate → trigger (run
  created) → pause; template create → preview; destination create (secret returned) → patch
  → disable → delete; import dry run (2 rows ok, passed) → real run (2 profiles/2 events,
  parity pass) → errors CSV export; DSAR create → poll completed → download (200; no-auth 401);
  consent record → send message 202 → idempotent replay header; destination delete 204.
- Browser E2E (agent-browser): login → Overview renders; `/console/*` all 10 pages render
  with zero page errors; segment create dialog creates and navigates; segment edit dialog
  saves ("Segment updated." toast); Sends Templates tab loads templates, preview dialog
  opens; New journey / New import / New erasure dialogs open; profile page shows all action
  buttons; member session sees zero mutating buttons on every list/detail page (server 403s
  verified by scope tests).

### Follow-up polish (session expiry + navigation feedback)
- `lib/api.ts`: a 401 from any API call now sends the browser to `/console/login` (unless
  already there), so an expired session on a mutation lands on the sign-in screen instead of
  only toasting an error.
- `Login.tsx`: when the server renders the sign-in page for a deep console URL (401 after
  session expiry during Inertia navigation), the address bar is normalized to
  `/console/login`, so refresh/back behave predictably.
- `app.tsx`: slim 2px top progress bar on Inertia visits (`start` / `finish` /
  `httpException` / `networkError`); fixed TS event name (`exception` → the real
  `httpException` + `networkError` events).
- Verified in agent-browser: expired cookie + segment Reconcile (API mutation) → redirected
  to `/console/login`; expired cookie + profile Unmask (Inertia visit) → sign-in page with
  URL `/console/login`; progress bar element present; all 24 console URLs and filtered list
  URLs return 200; `tsc` + `vite build` clean; `cargo fmt --check`, `clippy -D warnings`
  clean; `cargo test --workspace` 137 passed.

### Follow-up polish (journey run inspector)
- `JourneyDetail`: runs table now has an always-visible **Inspect** action (read scope) that
  fetches `GET /v1/journey-runs/{run_id}` and opens a detail dialog with user link, status,
  version, entry epoch, current node, goal, end reason, waiting state, timestamps, and
  expandable Context/Waiting state JSON. Cancel stays owner/admin-only. Verified via
  agent-browser against a real run (dialog opens, zero page errors).

---

## Pass 5 — Segment Query Builder (2026-12-28)

Goal: give segmentation a visual query builder so operators select audiences cleanly
without hand-writing Rule IR JSON, with production-grade code architecture and clean
boundaries between domain logic, state, and UI.

### Architecture (clean separation)
- `resources/js/lib/segmentRule/model.ts` — pure domain layer for Rule IR v1:
  - typed drafts (`AttributeDraft`, `EventDraft`, `GroupDraft`) with stable ids and explicit
    value types (`string | number | boolean | null`) so partial edits stay representable;
  - lossless conversions `parseRule` (Rule IR → draft, unwraps double NOT, canonicalises
    ISO-8601 windows to the largest exact unit) and `buildRule` / `serializeDraft`
    (draft → Rule IR);
  - validation mirroring server limits (attr path grammar, event naming, window ≤ 90 days,
    count bounds, `in` 1–100 scalars, depth 8, 100 nodes, 20 children, 20 event / 50
    attribute predicates, value lengths) with structured `RuleIssue { nodeId, field, message }`;
  - immutable tree helpers (`mapDraftNode`, `addChild`, `removeNode`, `draftStats`);
  - human summaries (`summarizeDraft`, `describeRule`) for live previews and detail pages;
  - operator/unit/limit metadata and curated attribute/event suggestions (datalists).
- `resources/js/lib/segmentRule/useRuleComposer.ts` — state controller hook syncing the
  visual draft and raw JSON text, exposing a single `build()` for save + validate in both
  modes. Valid Rule IR shapes outside the visual subset open in JSON mode, keep the visual
  tab disabled, and save verbatim (validated by the server) instead of being dropped.
- `resources/js/components/segments/RuleBuilder.tsx` — recursive visual builder:
  nested AND/OR groups (All/Any), per-node NOT toggles, attribute rows (operator, typed
  value/list/value-less null, exists), event rows (at least/at most × count in window
  seconds/minutes/hours/days), add/remove controls gated by limits, datalist suggestions,
  per-field errors, node/limit counters.
- `resources/js/components/segments/RuleEditor.tsx` — Visual builder ↔ JSON toggle,
  synced JSON editor, live "Reads as" sentence, unsupported-shape notice.
- Wired into `Segments.tsx` (create) and `SegmentDetail.tsx` (edit + Validate rule via
  preview endpoint); detail page now renders the readable query summary + raw JSON.

### Tests
- `resources/js/lib/segmentRule/model.test.ts` + `useRuleComposer.test.ts` (Vitest,
  `npm run test:unit`): **30 passed** — golden-path round trip, single-predicate wrapping,
  double-NOT normalisation, typed values (`in` strings/numbers/booleans, comparisons,
  null, exists), window unit normalisation (`P1DT2H` → 26 hours etc.), malformed shape
  rejection, all validation limits, NOT/group serialisation, summaries/parenthesisation,
  immutable tree helpers, JSON parsing (syntax, non-object, supported, exotic).
- `npx tsc --noEmit` clean; `npm run build` clean; `vp check --no-fmt` zero warnings in
  new/modified files; existing untouched warnings remain in the repo.
- `cargo test --workspace` **137 passed, 0 failed** (21 suites, exit 0).
- Live browser E2E (agent-browser, real Postgres/app container):
  - created a segment via the visual builder with attribute + event + nested negated OR
    group, verified summary, stats, and stored Rule IR JSON in Postgres;
  - Save with a blank attribute shows inline "Attribute is required." and blocks the PATCH;
    fixing the field clears the error; Validate rule returns "Rule is valid.";
  - edit dialog pre-fills from existing Rule IR; saving value change bumps rule_version to
    2 and updates the detail "Reads as" sentence;
  - JSON mode: invalid JSON blocks save and shows the parse error; switching back restores
    the last valid draft; valid JSON edit updates the builder (`plan is "pro"`) on switch
    to Visual and saves (rule_version 3);
  - exotic API-created rule (`eq` with array) opens in JSON mode with Visual disabled,
    saves verbatim after name change, Validate rule succeeds;
  - end-to-end evaluation: OR rule `country is "TR" OR country is "US"` built in the UI
    evaluated to the two matching profiles (members table shows both), proving the builder
    output drives the real segmentation engine.

---

## Pass 6 — shadcn/ui preset upgrade (Base UI + Phosphor, Sera style) (2026-12-28)

### Setup
- Installed the shadcn skill package: `npx skills add shadcn/ui -g -s '*'` → `shadcn` and
  `migrate-radix-to-base` installed into `~/.agents/skills`.
- The project had no `components.json`, so `apply` required initialization first:
  `npx shadcn@latest init --preset becIkRR1E -y --force --no-reinstall` (Vite/Tailwind v4
  detected; wrote `components.json`, rebuilt `resources/js/lib/utils.ts` to
  `export { cn } from "cn"`, added `@base-ui/react`, `@phosphor-icons/react`,
  `@fontsource-variable/raleway`, `@fontsource-variable/noto-sans`, `cn`, `shadcn`).
- Ran the requested command: `npx shadcn@latest apply --preset becIkRR1E -y`
  (`base-sera`, zinc base, indigo theme, radius default, Phosphor icons, Raleway +
  Noto Sans). It regenerated all 13 existing `components/ui` wrappers and updated
  `resources/css/app.css` (fonts, tokens, `shadcn/tailwind.css`; removed duplicate
  `tw-animate-css` import).
- Added the missing shadcn components via CLI: `toast`, `field`, `separator`,
  `textarea`, `native-select`, `alert-dialog`, `empty`, `toggle-group`, `toggle`,
  `spinner`, `checkbox`.

### Refactor / old-version removal
- Removed old UI stack: deleted `components/ui/sonner.tsx`; uninstalled `@radix-ui/*`,
  `lucide-react`, `sonner`, `next-themes`, `clsx`, `tailwind-merge`.
- Toast: new `lib/toast.ts` adapter over the Base UI shadcn `toast` manager; `Toaster`
  wraps the Inertia app in `app.tsx`; all `toast.*` consumers migrated.
- Icons: all app files import `@phosphor-icons/react`; button icons use `data-icon`
  with no manual sizing classes.
- Forms/primitives: `forms.tsx` uses Field/FieldLabel/FieldDescription/FieldError,
  Alert for ProblemAlert, Textarea for JsonEditor; every raw `<select>` →
  `NativeSelect`, every raw `<textarea>` → `Textarea`, every checkbox → `Checkbox`;
  `selectClass`/`textareaClass` deleted.
- Dialogs/confirmations: `confirm-dialog.tsx` rebuilt on `AlertDialog`; DashboardLayout
  mobile sheet uses Base UI `render` trigger; link-buttons use `Button render`.
- `RuleBuilder`/`RuleEditor`: Toggle & ToggleGroup for NOT/All-Any/Visual-JSON, Badge
  for kind chips, NativeSelect/Label/Input/Button, Alert for JSON issues.
- `vite.config.ts` + `vitest.config.ts`: `@` → `resources/js` alias for registry imports.
- `components/ui/dialog.tsx`: kept `max-h-[90vh] overflow-y-auto` + `sm:max-w-lg`
  wrapper default so tall forms scroll; call sites use `sm:max-w-*` overrides.
- Migration reports written under `apps/openengage/.migration/` (per-component +
  `project.md`); derived leftover count: **0 wrappers remain on Radix**.

### Verification
- `npx tsc --noEmit` clean; `npm run test:unit` **30 passed**; `npm run build` clean;
  `npx vp check --no-fmt` → **0 errors** (only pre-existing warnings outside touched
  code).
- Old-stack grep across `resources/js` + `package.json`: no `lucide-react`, `@radix-ui`,
  `sonner`, `next-themes`, `IconPlaceholder`, `asChild`, `selectClass`, raw
  `<select>`/`<textarea>` outside `components/ui`.
- Browser E2E (agent-browser, container): login renders new Sera theme; all 10 dashboard
  pages render with zero page errors; New segment dialog creates a segment via visual
  builder (NativeSelect/ToggleGroup) and shows the Base UI toast; Edit dialog saves
  ("Segment updated." toast); AlertDialog delete confirm opens and cancels; Import
  dialog Checkboxes toggle; Sends Templates tab switches.

### Pass 6 cleanup — old code removed
- Deleted dead Laravel starter code: `resources/js/pages/Welcome.tsx`, `resources/js/welcome/artwork.tsx`,
  `src/http/handlers/welcome.rs` and the `pub mod welcome;` declaration.
- Deleted unused UI wrappers left from the old set: `components/ui/dropdown-menu.tsx`,
  `skeleton.tsx`, `spinner.tsx` (all app-used components remain).
- Refactored `pages/Error.tsx` from hardcoded Laravel hex colors to semantic theme tokens.
- Verified: tsc clean, vitest 30 passed, vite build clean, `cargo check --workspace` clean,
  `vp check --no-fmt` 0 errors, container `/readyz` 200 and login + pages render with zero
  browser errors.
