---
title: "Open-Engage — Laravel Rust Migration (Wave 0 Inventory & Locked Decisions)"
date: 2026-12-28
status: "Authoritative for the Laravel Rust refactor (supersedes stack sections of 00/07 where they conflict)"
inputs:
  - docs/research/audit/FINAL-ACTION-PLAN.md
  - docs/specs/00-SPEC-INDEX.md
  - docs/specs/07-runtime-and-workspace.md
verified:
  - "laravel-rust 0.7.0 (crates.io, 2026-12-27, MIT, MSRV 1.99) — Context7 /websites/laravel_rust + laravel/rust skeleton build/smoke (migrate, /up, /api/version) on PostgreSQL 18.7"
---

# Laravel Rust Migration — Wave 0 Inventory & Locked Decisions

## 1. Verified framework facts (no guessing)

| Fact | Evidence |
|---|---|
| Crate `laravel-rust` **0.7.0**, MIT, MSRV 1.99 (local rustc 1.100.1 OK) | crates.io page fetched during audit |
| App skeleton `laravel/rust`: lib name `app`, `src/app.rs` with `Application::configure().with_migrations/with_schema/with_auth/with_routing/with_middleware`, `src/main.rs` → `app::configure().run()`, CLI commands (`serve`, `migrate`, `queue:work`, `schedule:run`, `schedule:work`, `workflow:*`, `route:list`, `db:seed`, `key:generate`, …) | Skeleton clone + `--help`/`list` runs |
| Routing: `web`/`api`/`routes` groups, `api_prefix(...)`, `#[middleware]` fns, `Authenticate` / `Authenticate::via::<Guard>()` | Context7 /websites/laravel_rust (routing, middleware, authentication docs) |
| Validation: `#[laravel::input]` structs + `Valid<T>` extractor (422 JSON for API clients) | Context7 (requests docs) |
| Migrations: Rust files in `database/migrations/`, `migrate(tx)` with `tx.schema()` builder **or** `db.query(...).statement()` raw SQL on `&Connection` (no-transaction variant for concurrent indexes); driver macros `laravel::cache::tables!()`, `laravel::queue::tables!()`, `laravel::session::table!()`, `laravel::workflow::tables!()` | Context7 (migrations/schema docs) + skeleton migrations |
| DB: own `Connection` abstraction (`laravel-rust-database`), PostgreSQL via `database-postgres` feature; **not** a raw sqlx `PgPool` re-export | Crate source inspection (`db/connection.rs`) |
| Queues: database queue (`jobs` table via macro), `queue:work` worker command, delays/batches; scheduler via `schedule:run` (cron, per-minute) or `schedule:work` | Context7 (queues/deployment/scheduling) |
| Ticks: `ApplicationBuilder::with_ticks(...)`, `ticks.every(30.seconds(), || async {}).name("...").immediately()` — in-process periodic tasks during `serve` | Crate source `foundation/mod.rs` |
| Workflows: durable code-defined workflows (`workflow:*` commands, `laravel::workflow::tables!()`) | Context7 + CLI list |
| Inertia: `inertia::render("Page", props!{...})`, React 19 + `@inertiajs/react` 3.11, Vite (vite-plus), Tailwind 4 in skeleton `package.json` | Skeleton `package.json`, `app.tsx`, Context7 (inertia/responses) |
| Auth: session guard + `ApiTokens` RequestGuard pattern (SHA-256 hashed bearer lookup), `#[policy]` structs, `Authenticated<User>` extractor | Context7 (authentication/authorization) |
| Mail/notifications: `Mailable`, `#[notification]` with `mail()`/`sms()` methods, `sms::to(...).send(...)` | Context7 (notifications/sms) |
| Testing: `laravel::testing::prelude::*`, `#[laravel::test]`, `refresh_database()`, `assert_database_has/count` | Context7 (testing/prelude) |
| Spike verified locally: skeleton builds; `migrate` applies 4 framework migrations on PG 18.7 (Docker); `serve` answers `/up` and `/api/version` → `{"laravel":"0.7.0"}` (root `/` needs Vite assets built) | Local runs 2026-12-28 |

## 2. Inventory (KEEP / REFACTOR-TO-NATIVE / DELETE)

### KEEP (domain core, framework-agnostic)

| Component | Rationale |
|---|---|
| `crates/domain` (pure types, scopes, errors, backoff, predicate core) | Zero I/O by design; framework-independent |
| `crates/contracts` (DTOs, `limits.json`, `openapi.json`, `ProblemDetails`) | Single source of truth for SDKs/dashboard; drop the axum `IntoResponse` impl (framework error mapping replaces it) |
| `crates/storage` (sqlx repositories: partitioned events, claim SQL, saga SQL) | Framework `Connection`/query-builder does not expose sqlx pools or partitioned-table ergonomics; raw-SQL domain workloads stay justified adapters behind storage fns |
| `crates/engine` (ingestion, identity, segments, journeys, delivery, security, import) | All product logic; handlers become thin framework adapters over these use-cases |
| `crates/migrators` (embedded DDL runner) | Partitioned schema + concurrent-index constraints exceed the schema builder; invoked from the framework migration (see §3) |
| `crates/connectors` (SES SigV4, Twilio, signed webhooks, SSRF guard, SNS/Twilio verification) | Provider-event feedback loops (bounce/complaint/dedupe) are domain-specific; framework mail/sms do not cover SNS-delivered SES events or Twilio status callbacks |
| `crates/testkit`, `sdks/*` (web-js, android, ios, server-rust) | Test fixtures and SDKs are framework-independent; server-rust SDK unchanged |

### REFACTOR TO NATIVE LARAVEL RUST

| Current (hand-rolled) | Native replacement | Notes |
|---|---|---|
| `apps/api` axum `Router` + hand-written handlers | Laravel routing (`api_prefix("/v1")` group + `web` group + ungrouped `routes`), handlers as framework functions | Engine/storage signatures unchanged; handlers rewritten per domain by workers |
| `apps/api` auth helpers (`authenticate`, `require_scope`, cursor signing) | Framework `[middleware]` API-key middleware per scope group (ingest/read/admin/import/privacy), principal stored on request | Same SQL/hash logic, framework wiring; `Authenticate` session guard **not** adopted (see §3 decision D2) |
| `apps/worker` manual 1 s tick loop + `apps/openengage` subcommand wiring | `with_ticks(...every(1.second(), ...))` in `serve`; framework CLI (`serve`, `migrate`, `queue:work`, `schedule:work`) | Tick bodies call existing `engine::*::tick` fns unchanged |
| `apps/dashboard` vanilla static console | Inertia React + TypeScript + Tailwind + **shadcn/ui** pages in `resources/js` (Vite build, assets served by framework) | Pages mirror the vanilla IA; server-rendered props from handlers |
| `openengage migrate` custom subcommand | Framework `migrate` running `database/migrations/*`; domain DDL applied by the domain migration delegating to `crates/migrators` | One `migrate` command, two layers (framework tables + domain schema) |
| Console session cookie (custom HMAC) | **Keep for now** (decision D2) | Framework session auth requires its `users` model (u64 `id`); our operator model is `app.users` (uuid PK) + roles — see §3 |
| Manual `ProblemDetails` JSON responses | Framework `Json<T>` + error mapping to RFC 9457 (errors module) | Contracts types unchanged; axum-specific impl deleted |

### DELETE

| Item | Why |
|---|---|
| `apps/api/` crate (axum router, routes, auth helpers) | Replaced by Laravel routing/handlers in `apps/openengage` |
| `apps/worker/` crate (manual loop driver) | Replaced by framework ticks during `serve` |
| `apps/dashboard/` vanilla assets (`index.html`, `app.js`, `styles.css`) | Replaced by Inertia React + shadcn/ui |
| Old `apps/openengage/src/main.rs` subcommand wiring (`serve/api/worker/import/doctor` manual dispatch) | Replaced by framework CLI (`configure().run()`) + console commands (`import` becomes a console command delegating to engine) |
| Axum-specific `IntoResponse` impl in `crates/contracts` | Framework error mapping owns HTTP rendering |
| Any remaining Flutter/Dart/server-go/`packages/*` references | Banned by lock (already 0 in specs/cards except tombstone/history notes) |
| Duplicate DTOs between contracts and handler-local structs | Handlers consume contracts DTOs/`Valid<T>` inputs only |

## 3. Locked decisions

- **D1 — App shape.** `apps/openengage` becomes the Laravel application package: `[lib] name = "app"`, `[[bin]] name = "openengage"` (`src/main.rs` → `app::configure().run()`), edition 2024 for this package only, `laravel-rust = { version = "0.7", features = ["database-postgres"] }` (no redis/sqs features — single-container PG-only default). Workspace crates stay as path dependencies.
- **D2 — Operator auth stays custom (documented deviation).** Framework session auth requires its `User` model (`id: u64`, `users` table). Our operators live in `app.users` (uuid PK) + `app.roles`, with API keys (`created_by` FK) and audit actors built on it. Migrating operators to the framework `users` table is a schema change touching DDL + storage + fixtures; it is **deferred to a named trigger** (see §4) rather than forced into this refactor. Dashboard login keeps the W5 HMAC session cookie (mounted as plain routes, no framework session middleware dependency); API-key auth becomes framework middleware with the same hashing/scope logic.
- **D3 — Migrations.** Framework migrations directory contains: (a) skeleton framework-table migrations only if their drivers are enabled (none enabled in v0.1 — no session/cache/queue/workflow tables), and (b) one domain migration `0001_01_01_000000_create_openengage_schema.rs` whose `migrate` connects via `crates/migrators::up` (own sqlx pool from `DATABASE_URL`, transactional + advisory lock, existence-checked) and `rollback` via `migrators::down`. Rationale: partitioned events, partial unique indexes and CHECK vocabularies exceed the schema builder; raw-SQL-via-`db.query().statement()` per statement was rejected because splitting the 178-statement DDL on `;` is fragile.
- **D4 — Background work.** Engine ticks run as framework ticks during `serve` (`with_ticks`, every 1 s). Framework queued jobs (`queue:work`, database driver) are **not** adopted for domain jobs in v0.1: `delivery.jobs` is a transactional outbox written in the same tx as business changes (ingest, journey transitions, send ledger claims) — framework dispatch cannot join those transactions. Re-entry trigger in §4.
- **D5 — Journeys stay data-defined.** Framework durable workflows are code-defined; our journey DAGs are user-defined data. Journey runtime (`journey_runs/waiters/signals`) is kept; ticks drive it. Re-entry trigger in §4.
- **D6 — Dashboard.** Inertia + React + TypeScript + Tailwind + shadcn/ui (Radix primitives vendored as `components/ui/*` source, `lucide-react` icons, `sonner` toasts). Vite build runs in the Docker build stage; no separate frontend container. Pages are server-rendered props (handlers call engine/storage read models server-side); destructive actions (erasure create, purge execute, delivery replay, import resume) are explicit POSTs with CSRF (web group) + type-to-confirm.
- **D7 — API prefix.** Framework `api` group with `api_prefix("/v1")`; handler route paths omit the prefix (`/identify`, `/profiles/{user_id}`, …) and resolve to the canonical `/v1/...` URLs in `00-SPEC-INDEX.md` §5. Provider webhooks + unsubscribe live in the ungrouped `routes` file (no prefix/session/CSRF), mirroring skeleton docs.
- **D8 — Services access in handlers.** Handlers obtain `PgPool + Config` via a `OnceCell<Arc<Services>>` initialized lazily from env by the first tick/handler (framework `run()` owns the runtime; init in `main` before `run()` covers CLI commands too). No global mutable state beyond this write-once cell.
- **D9 — Version lock.** `laravel-rust = "0.7"` pinned in `apps/openengage/Cargo.toml` and `Cargo.lock`; upgrades are deliberate (0.x breaks freely — re-verify APIs per §1 before bumping).

## 4. Re-entry triggers (deferred framework features)

| Deferred item | Trigger to adopt |
|---|---|
| Framework session auth + `users` table for operators | Operator model unified in a schema v2 (drop `app.users`/`app.roles`, `api_keys.created_by` → framework user FK) — schedule as its own card when dashboard auth is next touched |
| Framework database queue for generic jobs | >5 generic job kinds, or >2 queue-maintenance incidents/30 d, or hard need for queue UI/pause/resume operations |
| Framework durable workflows for journeys | Journeys need arbitrary durable code/versioning/replay, or open waiters >5–10M, or ≥2 duplicate/stuck-timer incidents in 30 days after fencing tests |
| Framework mailer/notifications for SES/Twilio sends | Provider feedback handling (bounce/complaint dedupe) can be expressed natively without losing suppression semantics — evaluate per provider |
| Redis/SQS features | A queue/cache backend beyond PostgreSQL is triggered (see prune matrix in REVIEW log) |

## 5. Execution waves

- **Wave 1 (orchestrator):** Laravel app skeleton in `apps/openengage` (config, migrations incl. domain migration, routes with health/version/openapi/limits, ticks wiring, Inertia minimal page). Delete `apps/api`/`apps/worker` only after handlers port (Wave 2) to keep the tree green.
- **Wave 2 (parallel workers by domain):** port HTTP handlers (ingest+profiles, segments+journeys, delivery+destinations+webhooks, privacy+admin) into `apps/openengage/src/http/handlers/*` calling existing engine fns; register routes in `routes/api.rs` via per-domain `register` fns (orchestrator-owned file, workers fill handler modules only).
- **Wave 3:** Inertia + shadcn/ui dashboard pages (worker); console commands (`import`, `doctor`); delete `apps/api`, `apps/worker`, vanilla `apps/dashboard`; update specs (`00`, `01` HTTP notes, cards status) in sync.
- **Wave 4:** gates — `cargo test --workspace` (real PG via Docker), clippy `-D warnings`, `cargo fmt --check`, `npm run build` + `tsc --noEmit`, docker compose build/up, golden-path curls, SIGTERM drain, SSRF/IDOR spot checks. Android compile remains blocked on toolchain (no kotlinc/Android SDK in env) — reported once in the final report.
