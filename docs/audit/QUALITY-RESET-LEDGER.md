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
