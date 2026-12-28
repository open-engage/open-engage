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
