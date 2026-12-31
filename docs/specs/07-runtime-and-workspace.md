---
title: "Open-Engage v0.1 — Runtime, Workspace, Container & Dependency-Minimalism Spec"
status: "Authoritative for deployment topology, Rust workspace/layout, runtime loops, and component prune decisions in v0.1"
date: 2026-12-28
inputs:
  - docs/specs/00-SPEC-INDEX.md
  - docs/research/audit/FINAL-ACTION-PLAN.md §§0-3
  - docs/research/audit/03-stack-simplification.md §§1-4
ground-truth-overrides:
  - "MULTI_TENANCY = OUT_OF_SCOPE_V1 (single company, self-hosted, single-org RBAC; no tenant_id/workspace_id/RLS/switcher/metering)"
  - "Rust-first: one unified binary, one container for the app, dashboard assets embedded"
  - "crates/contracts is canonical; SDKs = sdks/web-js, sdks/android, sdks/ios, sdks/server-rust; NO Flutter/Dart"
---

# 07 — Runtime & Workspace

> **How to read conflicts.** `00-SPEC-INDEX.md` was revised to Revision 3 (single-tenant,
> Rust-first, five API-key scopes) and matches this file's ground truth. Earlier draft notes
> that `00-SPEC-INDEX.md` was stale are superseded; §7 records the applied cross-file fixes.
> Audit triggers are from `FINAL-ACTION-PLAN.md` §2 / `03-stack-simplification.md` §2,
> adapted to single-tenant + Rust + single-container.

## 1. Default deployment profile

### 1.1 What "single-container default" means (and does not)

| Container | Image / process | Role |
|---|---|---|
| `postgres` | Stock `postgres:18` (18.7 today, per audit C7; pin `18.x`, re-evaluate at PG 18 EOL) | **Only external stateful service.** All durable state: control plane, identity, events, segments, journeys, jobs/outbox, send ledger, suppressions, counters, audit, rollups |
| `app` | One image, **one binary `openengage`**, **one process by default**: `openengage serve` | API server + worker loop + scheduler loop + provider-webhook receivers in one process. Dashboard is static assets **embedded in the binary/image** and served by the API loop — there is no `apps/dashboard` service/container |

**2 services total in `docker compose`** (`postgres`, `app`). Calling this "single-container"
is shorthand for *one app container*; PostgreSQL is the sole sidecar and is unavoidable
(durable state must live somewhere). No other container is needed because: queues are a
Postgres table (§3, §5), timers/cron are due-rows claimed by the worker/scheduler loops,
partition maintenance is app code, rate limits are Postgres counter rows, exports default
to local disk, and observability is `/metrics` + JSON logs (§4).

### 1.2 Profiles (hardware floors, not claims to exceed without a trigger)

| | Profile S — default install / dev | Profile M — v0.1 certification reference |
|---|---|---|
| CPU / RAM | **2 vCPU / 4 GB** (host floor for compose) | **8 vCPU / 32 GB** |
| Disk | Sized to retention; dev only | **≥4 TB NVMe or a separate backup target** — 30 d at 1K eps ≈ 1.3–2.6 TB raw events, ≈3.8–4.4 TB incl. backups/WAL `[ESTIMATE]` (audit D1/D15) |
| Envelope | <100K profiles, <50 eps, 7–30 d retention | 1M profiles (schema proven to 10M), ≤1K eps sustained 24–72 h, 5K eps 60 s burst, 30 d default retention |
| Backup | `pg_dump` recipe (dev; no PITR promise) | pgBackRest PITR + restore drill (§1.5) |
| Processes | 1 (`serve`) | 1 default; `api`/`worker` subcommands only for scale-out (§2.4) |

Event-volume analytics stay in the same PostgreSQL database and add no
service. Statement-level triggers on `events.events` maintain
`analytics.event_volume_hourly` transactionally for completed and open UTC
hours, including backdated writes, updates and deletes. Retention removes a
dropped UTC day's rollup rows in the same transaction as its partition drop.
The authenticated report reads only this rollup with bounded concurrency and
statement/request timeout.

### 1.3 Config & secrets (runtime invariants)

- All configuration via environment/config file read at startup; secrets only from env or
  secret files — **never baked into the image, never stored in the DB**. In particular the
  PII master/wrapping key and the key-destruction ledger live **outside** the DB/backup set
  (see `04-security-and-reliability.md`; keys in backups would resurrect erased PII on restore).
- DB credentials least-privilege per role; app sets `statement_timeout`, `lock_timeout`,
  `idle_in_transaction_session_timeout` on its connections (audit §3.3).
- No network egress required to *start*: `serve` boots against local Postgres with zero
  provider credentials for dev/profile reads. SES/Twilio credentials gate only sends.

### 1.4 Health, readiness, metrics semantics

| Endpoint | Meaning | Returns non-OK when |
|---|---|---|
| `GET /healthz` | **Liveness**: process event loop responds. Says nothing about Postgres. | Process wedged/deadlocked |
| `GET /readyz` | **Readiness**: may accept traffic. Requires: Postgres ping OK **and** schema version == binary's expected version **and** not draining (§1.6) **and** worker/scheduler loops alive (in `serve` mode) | DB down, pending migrations, draining, loop dead |
| `GET /metrics` | Prometheus text: queue/due lag, claim/lease outcomes, provider errors, dead tuples via PG stats. No collector required (§4) | — (scrape target) |

Compose healthcheck gates `app` on `readyz` of a *migrated* DB: operators run
`openengage migrate` explicitly (§2.4) before/with first boot; `serve` never auto-migrates
every replica. A not-yet-migrated DB must make `readyz` fail, not crash-loop silently.

### 1.5 Backup, WAL, restore

- **Ops recipe, not a daemon in compose:** pgBackRest (MIT, audit B5) scheduled by the
  operator (cron/host job/external container profile), full + incremental + **WAL archive**
  to a target separate from the data volume where possible. Profile S dev: `pg_dump` recipe.
- **RPO target (Profile M): ≤5 min** (WAL archive cadence). **RTO: measured, then published** —
  do not claim "≤1 h" for a 2.6 TB restore without measurement (audit D10: ≥0.72 GB/s needed;
  community 1 TB restores are far slower). Publish the measured number from the drill.
- **Restore drill is a release gate:** restore latest full+WAL to a fresh instance, run
  `openengage doctor` + smoke queries (profile read, segment count, ledger canary), record
  duration. Drill also after any major migration. Erasure canary: a user erased before backup
  must remain unreadable after restore (DEK destruction is outside the backup set, §1.3).
- Retention default for raw events: **30 d (configurable 7–90 d)**, enforced by
  `DROP PARTITION` (§3 scheduler), which also bounds backup size growth.

### 1.6 Graceful shutdown (SIGTERM/SIGINT drain sequence)

One signal begins an ordered drain; a second signal aborts after the current step:

1. `readyz` → 503 immediately (stop routing new traffic to this process).
2. HTTP server stops accepting; in-flight requests finish or hit the drain deadline
   (configurable, default 30 s `[UNVERIFIED — tune against p99 ingest + provider timeouts]`).
3. Worker stops **claiming** new jobs/due rows; scheduler stops scheduling new passes.
4. In-flight job handlers finish their current transaction. Provider calls already sent
   outside a transaction are **not blind-retried** — the `sending` ledger state is reconciled
   by lease expiry / next claim, never by re-sending (invariant I3, audit §3.7).
5. Flush logs/metrics buffers; close DB pool; exit 0.

SIGKILL/`kill -9` is safe by construction: leases expire, fencing (`lease_id`+`lease_until`)
rejects stale completions, and un-acked ingest is retried by clients. No in-memory state is
truth (§3).

### 1.7 Upgrade story

Explicit `openengage migrate` (advisory-locked, idempotent, forward-only per release) →
single `serve` replica restart → `readyz` green. Expand/contract migrations only; never
auto-migrate on boot in multi-replica scale-out.

## 2. Rust workspace layout & dependency graph

### 2.1 Crates and apps

| Path | Kind | Owns | May depend on | Must never |
|---|---|---|---|---|
| `crates/domain` | lib | Domain types, invariants, **port traits** (§5), typed error enums. Zero I/O | std only (+ error-derive crate if adopted, §3.3) | Depend on storage/connectors/engine/contracts/apps; open sockets/files/DB |
| `crates/contracts` | lib | DTOs, JSON-Schema inputs, **source of truth generating OpenAPI/JSON Schema** served at `/openapi.json` | `domain` (shared ID/value types only) | Depend on storage/engine/connectors/apps; contain business logic or SQL |
| `crates/storage` | lib | Postgres repositories — **the only crate containing SQL** | `domain`, `contracts` | Depend on engine/connectors/apps/migrators; be imported by domain/contracts |
| `crates/engine` | lib | Segmentation, journey runtime, delivery/policy services; use-case orchestration in one tx per flow | `domain`, `contracts` | Import concrete storage/connectors; contain SQL or provider HTTP; depend on apps/migrators |
| `crates/migrators` | lib | Embedded migration SQL files, schema-version runner, partition DDL helpers | `storage` (pool/config types), `domain`, `contracts` | Be depended on by storage/engine (runner is invoked only from the binary, §2.4) |
| `crates/connectors` | lib | SES / Twilio / signed-webhook adapters; provider webhook parsing | `domain`, `contracts` | Depend on apps/storage/engine; contain journey/segment logic |
| `crates/testkit` | lib (**dev-only**) | Fixtures, fakes (in-memory port impls), test Postgres helpers | anything except apps binaries; consumers use it via **dev-dependencies** only | Be a normal dependency of any prod crate |
| `apps/api` | lib | HTTP handlers/router wiring, auth middleware, embedded dashboard serving, `/healthz`/`/readyz`/`/metrics` | `domain`, `contracts`, `engine` | Contain SQL, provider calls, or background loops; be a deployable binary by itself |
| `apps/worker` | lib | Loop wiring: claim/dispatch/schedule given engine services + ports (§3) | `domain`, `contracts`, `engine`, `connectors` (types via `domain` ports) | Contain SQL or domain rules; be a deployable binary by itself |
| `apps/openengage` | **bin** `openengage` | Composition root only: parse subcommand, build config, wire concrete adapters (`storage`+`connectors`) into `engine`/`apps` libs, run | `domain`, `contracts`, `storage`, `engine`, `connectors`, `migrators`, `apps/api`, `apps/worker` | Contain business logic, SQL, or handlers |

Why ports live in `domain`: engine defines services against traits, storage/connectors
implement traits — `storage → domain`, `engine → domain`, `connectors → domain` are all
one-directional; no crate needs to depend "upward". Transaction handles in port signatures
must be domain-owned abstractions, never a driver-specific tx type leaking into `domain`
(the concrete binding is storage's private concern; exact shape is the storage/engine
specs' joint problem — see §7).

### 2.2 Dependency DAG (acyclic)

```mermaid
flowchart TD
  domain["crates/domain\n(types · ports · typed errors)"]
  contracts["crates/contracts\n(DTOs · OpenAPI/JSON-Schema codegen)"]
  storage["crates/storage\n(Postgres repositories · only SQL)"]
  engine["crates/engine\n(segment · journey · delivery services)"]
  migrators["crates/migrators\n(schema/migration runner)"]
  connectors["crates/connectors\n(SES · Twilio · webhooks)"]
  testkit["crates/testkit\n(fixtures/fakes · dev-only)"]
  api["apps/api (lib)\n(HTTP wiring)"]
  worker["apps/worker (lib)\n(loop wiring)"]
  bin["apps/openengage (bin)\nopenengage serve|api|worker|migrate|import|doctor"]
  contracts --> domain
  storage --> domain
  storage --> contracts
  engine --> domain
  engine --> contracts
  migrators --> storage
  migrators --> domain
  connectors --> domain
  connectors --> contracts
  testkit -. "dev-dependencies only" .-> engine
  api --> engine
  api --> contracts
  worker --> engine
  worker --> connectors
  worker --> domain
  bin --> api
  bin --> worker
  bin --> storage
  bin --> connectors
  bin --> migrators
  bin --> engine
```

### 2.3 Forbidden edges (CI-enforced, see §6)

- `domain → storage | connectors | engine | contracts | apps/*` (domain depends on nothing)
- `contracts → storage | engine | connectors | apps/*`
- `storage → engine | connectors | migrators | apps/*` (storage is depended on, never depends up)
- `engine → storage | connectors | migrators | apps/*` (engine sees ports, not concretes)
- `connectors → apps/* | storage | engine`
- `migrators → apps/* | engine | connectors`; and nothing except the bin may depend on `migrators`
- Any prod crate `→ testkit` outside dev-dependencies
- SQL strings outside `crates/storage` and `crates/migrators`; provider HTTP outside `crates/connectors`

Enforcement: `cargo metadata`-based DAG assertion in CI (or equivalent dependency lint
`[UNVERIFIED — exact tooling chosen at scaffold]`), plus code review. A forbidden edge
fails CI even if it compiles.

### 2.4 One binary, subcommands — how `apps/*` maps

There is exactly **one `[[bin]]` target: `openengage`** (composition root `apps/openengage`).
`apps/api` and `apps/worker` are **library crates**, not services/binaries; the subcommands
select which wiring the single binary runs. This keeps one image, one config surface, one
version skew surface — microservices would need separate deploy/version/backoff machinery
to protect boundaries that the crate graph already protects.

| Subcommand | Runs | When |
|---|---|---|
| `openengage serve` **(default)** | API loop + worker loop + scheduler loop + provider-webhook receivers, one process | Default install, Profile S/M |
| `openengage api` | API loop only | Scale-out: separate HTTP replicas (needs `worker` running elsewhere) |
| `openengage worker` | Worker + scheduler loops only (no public HTTP; liveness via process supervisor) | Scale-out: dedicated delivery/journey replicas |
| `openengage migrate` | Schema migrations to latest, advisory-locked, then exit | Every upgrade, before/with first boot (§1.7) |
| `openengage import` | One-shot/resumable import driver over engine import use-cases (checkpoints in DB) | Operator-run imports (spec `03`) |
| `openengage doctor` | Checks: DB reachability, schema version, config presence (never prints secret values), writable export dir, clock skew | Install, upgrade, restore drill (§1.5) |

Dashboard: built static assets embedded into the binary at build time
(exact embedding mechanism/crate `[UNVERIFIED — chosen at scaffold; requirement is only
"served by the API loop with zero extra containers"]`, built in the image's build stage —
no Node runtime in the final image).

## 3. Runtime loops in one process

### 3.1 Loops

| Loop | Lives in | Claims/acts on | Notes |
|---|---|---|---|
| API server | `apps/api` via `serve`/`api` | HTTP incl. ingest, admin, provider-webhook receivers | Ingest: one tx = dedupe → event → dirty-user → outbox/signal; ack only after commit |
| Worker — jobs/delivery | `apps/worker` via `serve`/`worker` | `delivery.jobs` (`FOR UPDATE SKIP LOCKED`, `lease_id`/`lease_until` fencing, backoff, DLQ) | Provider calls **outside** tx; claim batch bounded |
| Worker — journeys | same | Due `journey_waiters` + `journey_signals` | Exits evaluated while waiting; one tx per transition |
| Worker — segments | same | `segment_dirty_users` | One indexed pass per dirty user per batch (`count(*) FILTER`), never per-rule queries |
| Scheduler | same process, periodic due-rows (not a role/service) | Retention purge, partition create/drop (default lookahead: create next partitions before they are needed), rollup refresh, dedupe cleanup, DLQ sweep, export expiry | Leaderless by claim/lease; safe if two workers race |
| Provider-webhook receivers | API loop | `POST /webhooks/providers/ses`, `.../twilio` | Verify signature **before** DB; persist `provider_events` durably, then 2xx |

`LISTEN/NOTIFY` may wake loops early but is **never truth**: every loop also polls
(250 ms–1 s fallback, audit §3.3). Process memory (queues, caches) is ephemeral; restart
rebuilds from Postgres.

### 3.2 Backpressure & bounded queues

- **Postgres is the durable queue; in-process queues are bounded hints only.** Channels
  between loops, if used, have finite capacity from config; a full channel sheds work back
  to the DB claim loop — it never grows unboundedly and never acks ingest.
- Saturation surfaces as `429` (rate limit) / `503` + `Retry-After` (backpressure) with
  `x-ratelimit-*` headers — never silent drops, never unbounded buffering.
- Per-provider and per-destination concurrency caps enforced at claim/dispatch;
  SES/Twilio `429`/`Retry-After` honored via job rescheduling, not tight retry loops.
- Every network/DB call has a timeout and is cancellation-aware during drain (§1.6).

### 3.3 Panic & error policy

- **No `unwrap`/`expect`/`panic!`/`unreachable!`/`todo!` in production paths**
  (`domain`, `contracts`, `storage`, `engine`, `connectors`, `apps/*` wiring).
  Tests and `testkit` may unwrap. Enforced by lint + grep gate (§6; exact lint names
  `[UNVERIFIED — pinned at scaffold]`).
- Typed error enums in `domain`/`contracts` (domain errors), repository errors in
  `storage`, provider errors classified in `connectors` (`retry | permanent | rate_limited | suppress_recipient`).
- **`anyhow` only at the `apps/*` boundary** and **`thiserror` only to derive typed enums**:
  both verified via Context7 2026-12-28 for purpose only (anyhow = trait-object error with
  context for applications; thiserror = `std::error::Error` derive) — **no versions or
  features beyond that are claimed**; pin at scaffold and re-verify.
- A handler returning `Err` fails its job with backoff/DLQ per lease rules; a panic in a
  worker task must be contained to that task (loop logs, backs off, lease expires) — panic
  is a bug to alert on (`/metrics` counter), never a control-flow mechanism. `main` may
  fail fast on invalid config before serving.

## 4. Component audit / prune table

Decisions: KEEP (v0.1 default) · DEFER (named later profile/trigger) · KILL (not shipped;
re-entry only as stated). Triggers are exact metrics adapted to single-tenant Rust.

| Component | Decision | Rationale | Numeric re-entry trigger |
|---|---|---|---|
| PostgreSQL 18 (stock `postgres:18`, 18.7) | **KEEP** | Only stateful system: events, profiles, jobs, journeys, ledger, counters, audit | n/a — pin `18.x`; re-evaluate at PG 18 EOL |
| `delivery.jobs` own queue table | **KEEP** | Transactional outbox + lease-fenced claim/retry/DLQ in the same DB/tx as business writes | n/a (see River/pg-boss/pgmq rows) |
| Journey state machine (own tables) | **KEEP** | Journeys are data-defined DAGs; SQL-observable, no second store | → Temporal row below |
| Sharded PG time-bucket counters | **KEEP** | Atomic caps/quotas via `INSERT … ON CONFLICT DO UPDATE`, 10–100 shards/hot key | → Valkey row below |
| pgBackRest (ops recipe) | **KEEP** | MIT; PITR/WAL needed for production RPO (§1.5); not a compose service | Required for Profile M; `pg_dump` suffices for Profile S dev |
| River (Go, MPL-2.0) / pg-boss (TS, MIT) | **KILL as required; DEFER as concept** | Wrong-language libraries: adopting either forces a second process/runtime into a Rust binary, defeating §2. A Rust-native PG queue library would be evaluated fresh at the trigger `[UNVERIFIED — no Rust candidate named or verified here]` | >5 generic job kinds **or** >2 queue-maintenance incidents/30 d **or** hard requirement for a job UI — then evaluate a Rust-native adapter behind `JobQueue` (not River/pg-boss processes) |
| pgmq | **DEFER** | SQL queue primitive; no benefit over own table + contract tests in Rust; extension or SQL-only install | Team wants visibility-timeout semantics without owning SQL; PG 15–18 only (audit) |
| DuckDB / pg_duckdb | **DEFER** (first analytics add-on) | No daemon, but pg_duckdb needs a custom PG image; embedded DuckDB binding in Rust `[UNVERIFIED]` | Analytics/preview p95 >3 s for 3 consecutive days **or** analytics >30% PG CPU/IO at peak **or** events >0.5–1 TB **or** rollup lag >5 min (audit D14 behaviour triggers; pick ONE path at trigger) |
| Valkey (BSD-3) | **DEFER** (Profile M add-on) | Second stateful process; PG counters cover v0.1 caps | Counter lock-wait p99 >50 ms **or** policy-gate p99 >100 ms attributable to PG **or** counter writes/WAL >20–30% DB load **or** >1 replica needs shared exact caps, 3 consecutive days |
| Redis 8 | **KILL** | AGPLv3/RSALv2/SSPLv1 — fails §6 license allowlist | None; use Valkey if a cache daemon is ever earned |
| NATS JetStream | **DEFER** (Profile M/L) | Second stateful system; outbox covers v0.1 fan-out | >2 independent durable consumer groups **or** replay >24 h **or** outbox polling >20% PG CPU/IO **or** healthy-worker backlog >10K rows / oldest >30 s **or** one event copied to >3 queues |
| Apache Kafka | **DEFER** (Profile L) | JVM ops burden; only Kafka API/connectors justify it | Kafka wire API/connectors are a hard requirement **or** NATS measured insufficient |
| Redpanda | **KILL as default** | License ambiguous (RCL, 50-core org cap, tiered storage Enterprise-only per audit B3/B17); never describe as Apache-2.0 | Only if deploying org explicitly accepts RCL terms in writing **and** needs no tiered storage |
| ClickHouse (+ Keeper) | **DEFER** (Profile L; Keeper only if CH replicated) | Separate server/Keeper/backups; PG + rollups (+DuckDB at trigger) serve v0.1 | Analytics p95 >3–5 s under >10–20 concurrent heavy queries **or** sustained >5–10K eps **or** >100M events/day **or** multi-TB history **or** freshness <1 min required |
| Temporal | **DEFER** (Profile L) / **KILL in v0.1** | Server+UI+2 DBs, no small-deploy HA, fixed history shards; own state machine is proportional | Journeys need arbitrary durable code/versioning/replay **or** open waiters >5–10M **or** ≥2 duplicate/stuck-timer incidents/30 d after fencing tests pass |
| Restate | **KILL** (v0.1/v0.2) | BUSL-1.1 (fails allowlist), own non-Postgres store | Only if it becomes Apache-2.0 **and** a second stateful store is acceptable |
| DBOS | **DEFER** (watchlist) | Workflows-as-code on PG, but multi-worker HA needs commercial Conductor (audit); Rust availability `[UNVERIFIED]` | Workflows-as-code becomes a hard requirement **and** single-node recovery acceptable **or** OSS multi-worker HA ships (and Rust support verified) |
| ScyllaDB / Cassandra | **DEFER** (Profile L); Scylla not default | ScyllaDB source-available since 2026-04-12 (Never Customers, 10 TB/50 vCPU caps — not OSI); license-clean swap is Apache Cassandra 5.x or sharded Postgres | >50–100M profiles **or** >1B lifetime events **and** profile point-read p99 >50 ms for 3 days |
| MinIO | **KILL** | AGPL-3.0, archived/unmaintained, source-only; a third container | None — operators run their own S3 if wanted, outside our compose |
| S3-compatible (external) | **OPTIONAL** (config only) | Off-box exports/backups; local disk is default | Operator configures endpoint for backup/export retention beyond local disk |
| PgBouncer | **OPTIONAL** | Driver pool is enough for one process; transaction pooling restricts session state (dedicated conn for LISTEN) | >1 app replica **or** >50–100 connections **or** pool-wait p95 >10 ms |
| pg_cron / pg_partman | **OPTIONAL** (custom image) | Not in stock `postgres:18`; app worker does partition maintenance in ~50 lines | Operator on self-managed PG prefers DB-side maintenance **or** >2 partition-maintenance bugs/30 d |
| OpenTelemetry Collector | **OPTIONAL** (SDK later) | Prometheus `/metrics` + JSON logs suffice in v0.1; Collector is another process + backend | Operator needs OTLP export or multi-process trace debugging |
| Streaming read replica | **OPTIONAL** (Profile M production) | Offloads reads/standby; second PG to monitor | Primary CPU >60–70% from reads for 3 days **or** production RTO/RPO requires standby **or** analytics contention degrades primary p95 |
| Kubernetes / Helm | **KILL as v0.1 requirement** | Compose is the v0.1 install story; K8s is Profile L packaging | Profile L topology adopted (>1 node, HA) — then Helm is packaging, not architecture |
| TimescaleDB | **KILL** | TSL-only compression/CAGGs/retention fails allowlist (audit C8) | Only if used features become permissive-licensed |
| Separate `api`/`worker`/`scheduler` containers | **KILL as default** | One process by default (§2.4); scheduler is a loop, not a role | >1 replica / measured contention → subcommands, still one image/binary |

## 5. Ports & optional adapters

One port = one real (default) implementation in v0.1. Ports are traits in `crates/domain`
(§2.1); concrete wiring happens once in `apps/openengage`.

| Port | Default v0.1 impl | The ONE future swap target |
|---|---|---|
| `EventStore` | Postgres partitioned `events` | ClickHouse read path (Profile L) |
| `ProfileStore` | Postgres profiles/identifiers/merge_log | Sharded Postgres / Apache Cassandra (Profile L) |
| `JobQueue` | Postgres `delivery.jobs` | Rust-native PG queue adapter (evaluated at §4 trigger) |
| `JourneyRuntime` | Postgres runs/waiters/signals state machine | Temporal (Profile L) |
| `RateLimiter` | Postgres sharded time-bucket counters | Valkey token buckets |
| `ChannelAdapter` | SES (email), Twilio (SMS) | Push (FCM/APNs) adapters (v0.2) |
| `Destination` | Signed webhooks (+ mock in CI) | Meta Custom Audiences (v0.2) |
| `AnalyticsQueries` | Postgres SQL + rollups | pg_duckdb **or** embedded DuckDB+Parquet (pick one, §4) |
| `ObjectStore` | Local filesystem | External S3-compatible endpoint |
| `EventBus` | Postgres outbox/jobs row | NATS JetStream (then Kafka only per §4) |
| `SegmentEvaluator` | Postgres dirty-user SQL | ClickHouse/stream evaluator (Profile L) |
| `TemplateRenderer` | In-process minimal Liquid subset (§01) | Richer renderer (not planned) |
| `PiiVault` | Postgres ciphertext + per-user DEK wrapped by external/env master key | External KMS/HSM |

**Runtime vs compile-time selection:** prefer **runtime config + trait objects**
(`Arc<dyn Port>` built by the composition root) so operators flip adapters without
rebuilds and tests can substitute fakes. Cargo features are reserved for genuinely
compile-time-optional heavy dependencies (a future DuckDB/ClickHouse client), must be
**off by default**, and must never change the default binary's dependency/license surface.
No speculative multi-implementation traits: a second impl is written when its §4 trigger
fires, not before.

## 6. Cargo/workspace hygiene

Illustrative layout (not scaffold copy-paste; see `07-cargo-workspace.toml.example`):

- `[workspace] members = ["crates/*", "apps/*"]`, `resolver` + edition pinned at scaffold
  `[UNVERIFIED — exact current values to verify with the toolchain at scaffold time]`.
- **`[workspace.lints]`** shared by all members (`[lints] workspace = true` per crate):
  deny `unwrap_used`/`expect_used`/`panic` in prod crates, `-D warnings` in CI
  (exact lint-table keys `[UNVERIFIED]` — Context7 query for Rust workspace lints returned
  no docs in this pass; verify syntax against the pinned toolchain before enabling).
- `rust-version` (MSRV) set once in `[workspace.package]`; CI builds MSRV **and** stable.
  Exact MSRV number `[UNVERIFIED — derive from locked deps at scaffold, do not invent here]`.
  Pin toolchain via `rust-toolchain.toml`; `cargo fmt --check` in CI.
- **Lockfile committed** (`Cargo.lock` at workspace root — binary workspace) and builds use
  `--locked` (CI + Docker). No floating deps in releases.
- **SBOM** generated per release from the lockfile and archived with image digest
  (generator tool `[UNVERIFIED — chosen at release tooling time]`).
- **License allowlist CI gate:** every required (non-dev) dependency must be permissive
  (MIT / Apache-2.0 / BSD-family / ISC etc.). **Fail on AGPL, ELv2, BUSL, SSPL, RCL, TSL**
  anywhere in the required set; MPL-2.0 or similar weak-copyleft requires an explicit,
  reviewed allowlist entry (precedent: audit's River MPL-2.0 note). Checker tooling `[UNVERIFIED]`.
- **Offline/vendored builds:** `cargo vendor` is the supported air-gap path for self-hosters
  `[UNVERIFIED — workflow validated at packaging time]`; Docker build uses `--locked` with
  a cache mount, build-time network only — the running app needs no registry/network egress
  beyond configured providers/DB.
- Image rules: multi-stage build, minimal runtime base with CA certificates (HTTPS to
  SES/Twilio is mandatory — a bare scratch image will fail TLS), non-root user, only the
  export dir writable (mounted volume). Exact base image `[UNVERIFIED]`.

## 7. Cross-file changes needed (for orchestrator / other reviewers — NOT edited here)

> **Status (orchestrator sweep, 2026-12-28):** applied — `00-SPEC-INDEX.md` rewritten to Revision 3; `01`/`02` single-tenanted with 5 scopes (`workspace_id` = 0, re-verified by grep + `pglast` 178 statements); `03`/`04` scrubbed (`workspace_id` = 0); `05-ui-ux-and-sdks.md` created (web-js/android/ios/server-rust, no Flutter); `06-test-strategy.md` rewritten (no Flutter placeholder, SDK-020s = Android, SDK-040s = iOS, SDK-060s = server-rust, `SDK-030` tombstoned); 16 cards created with acyclic DAG. Remaining §7 items are closed except the `[UNVERIFIED]` tooling notes in §8. See `REVIEW-AND-REFACTOR-LOG.md`.

Ground truth to apply everywhere: single-org (no `workspace_id`/`tenant_id`/RLS/workspaces
endpoint/switcher/metering), scopes exactly `ingest:write, admin, import:manage,
privacy:erase, read`, Rust crates (`crates/*`, `apps/openengage` bin + `apps/api`/`apps/worker`
libs), SDKs `sdks/web-js|android|ios|server-rust`, no Flutter/Dart, this file added to the doc map.

- **`00-SPEC-INDEX.md`** (§1 row "Other SDKs", §1 "Event store", §2.8, §3, §4, §5, §6, §8–§10):
  replace `` `sdks/server-go` is a thin v0.1 HTTP client `` → `` `sdks/server-rust` ``; delete
  `` `sdks/flutter` is an `OUT_OF_SCOPE_V1` placeholder `` → `sdks/android`, `sdks/ios` (v0.2,
  `OUT_OF_SCOPE_V1` tag kept, no Flutter anywhere); `(workspace_id, user_id, occurred_at)` →
  `(user_id, occurred_at)`; §4 "Workspace" row and every `workspace_id`-leading index/hash
  (`message_id = hash(workspace_id, run_id, node_id, journey_version)`) → drop the component;
  "27 canonical scopes" list → the 5 ground-truth scopes; delete `GET /v1/workspaces`,
  `workspaces:read`, `app.workspaces`/`usage_counters` per-workspace keys; §9 owners
  `packages/contracts`, `apps/dashboard` → `crates/contracts`, embedded dashboard (§2.4);
  add `07-runtime-and-workspace.md` to §8 doc map; §1 Application row: append
  subcommands `import|doctor` and "apps/api, apps/worker are libraries; one bin".
- **`01-api-contracts.md`** (§1.3 scope list + role bundles "All 27 scopes", §5.2
  "Server Go SDK (`sdks/server-go`)", `packages/contracts/limits.json` refs, `/openapi.json`
  generation paragraph, all `workspace_id` DTO/cursor/principal text ~135 hits):
  scopes → 5-scope ground truth (role bundles redefined by 04 owner); Go SDK section →
  `sdks/server-rust`; `packages/contracts` → `crates/contracts`; remove `workspace_id`
  from payloads, cursor `w` field, and principal derivation (principal = single-org user/key);
  delete `GET /v1/workspaces` + `workspaces:read` rows.
- **`02-database-schema.sql` + `02-schema-notes.md`** (`app.workspaces`, `workspace_id` in
  ~211/226 places, `Owner: apps/api…` comments, scope CHECKs, hash inputs):
  drop `workspaces` table and every `workspace_id` column/PK/index-leading component;
  `app.roles (workspace_id, user_id)` → single-org `(user_id)`; `api_keys.scopes` CHECK →
  5 scopes; dedupe/unique keys minus workspace; `message_id` hash minus workspace;
  `key_destruction_ledger UNIQUE (workspace_id, key_id)` → `(key_id)`;
  owner comments → `crates/storage` (SQL owner) / `apps/openengage` wiring.
- **`03-migration-and-import.md`** (`workspace_id` ~43 hits, owner/package refs):
  remove workspace from import dedupe keys, checkpoints, mapping presets, parity checks,
  error reports; package owners → `crates/*`.
- **`04-security-and-reliability.md`** (HC-8 tenant isolation, §3 L1–L4 + RLS block,
  T-13/T-17/T-19/T-21/T-23, session payload `"ws"`, cursor `"w"`, HMAC inputs containing
  `workspace_id`, export path `<workspace_id>/<export_id>`, `packages/pii|contracts`,
  `crypto/rand` reference): replace tenant-isolation model with single-org RBAC + scope
  checks (cross-tenant tests become cross-user/scope tests); **delete RLS** `PROFILE_M_OPTIONAL`
  block (`OUT_OF_SCOPE_V1`); session/cursor/HMAC shapes minus workspace; export path →
  `<export_id>.<ext>`; owners → `crates/*`; Go crypto reference → Rust CSPRNG
  (implementing crate `[UNVERIFIED]` for 04 owner to pin).
- **`05-*`**: no `05` file exists under `docs/specs/` in this worktree at review time —
  whichever reviewer creates it must use `crates/*` paths, the 5 scopes, no workspaces.
- **`06-test-strategy.md`** (§SDK rows "Server Go SDK", "Flutter placeholder check",
  `SDK-030`, Go/pgx load/contract harness ~36 hits, workspace-isolation suites):
  delete all Flutter/Dart/`sdks/flutter`/`sdks/server-go` suites → `sdks/web-js` +
  `sdks/server-rust` contract tests (Android/iOS `OUT_OF_SCOPE_V1` with **no** placeholder
  assertions); Go load harness → Rust/HTTP load driver (tool unnamed here);
  cross-tenant isolation suite (INT-110 family) → single-org scope/role isolation suite;
  add §2.3 forbidden-edge DAG test and §3.3 panic-policy grep gate (§6).
- **`docs/cards/`**: directory absent in this worktree — when cards are (re)created, their
  `Target packages` must use `crates/*`, `apps/openengage`, `apps/api`, `apps/worker`,
  `sdks/web-js|server-rust` only; any `packages/*`, `apps/dashboard` service, `sdks/flutter`,
  or `workspace_id` acceptance criterion is a defect per §7 above.
- **Audit docs (history, annotate-don't-rewrite):** `FINAL-ACTION-PLAN.md` §2/§3.4 and
  `03-stack-simplification.md` §2–§3 name River/pg-boss/pgmq/Temporal and Go/TS-flavoured
  port signatures; add a Revision-4 banner note: language = Rust, River/pg-boss are
  wrong-language for the binary (§4), triggers otherwise unchanged. Orchestrator owns banners.

## 8. Open questions (for orchestrator)

- Exact Rust MSRV, edition, async/Postgres/HTTP crate choices: `[UNVERIFIED]` — scaffold-time
  decisions (§6), none invented here.
- Port transaction-handle shape (§2.1 note): jointly owned by 02 (storage) and engine spec.
- Measured RTO (§1.5) and drain deadline (§1.6): publish after first drill/load test.
