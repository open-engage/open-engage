# Current state (repository archaeological audit)

Scope: repository audit at branch `desxz/melusine`, HEAD `4606307` ("feat: add PostgreSQL
event rollups, channel integrations and SDK reliability"), updated for the implemented
CORE-004/MIG-002 changes (single versioned SQL migration chain, ledger-derived readiness,
`storage -> migrators` dependency). Everything below is **verified** from source unless
labelled otherwise. Sizes are approximate line counts of tracked source.

> **Historical snapshot:** this audit predates the first-release cleanup and describes
> earlier module and schema shapes. For current runtime ownership, use
> [`ARCHITECTURE.md`](ARCHITECTURE.md) and the active subsystem specifications. Generic
> WF-001 `WorkflowRuntime` is not shipped; customer Journeys remain active through
> `JourneyRuntimeAdapter` over `journeys.*` and shared `ops.tasks`/`ops.outbox`. The
> development-schema archive rehearsal for `workflow_legacy` passed on disposable PostgreSQL
> 18.7 on 2027-01-02; see the [upgrade rehearsal record](../operations/upgrade-notes-validation.md#first-release-generic-workflow-archive-rehearsal-pass).

## 1. Repository shape

| Area | Location | Size / notes |
| --- | --- | --- |
| Rust workspace | `Cargo.toml` | members: `crates/{domain,contracts,storage,engine,migrators,connectors,testkit}`, `apps/openengage`, `sdks/server-rust` |
| Rust application + crates | `crates/`, `apps/openengage/src` | ~106k lines in crates, ~27k lines in `apps/openengage/src` |
| Dashboard (React/TypeScript, Inertia) | `apps/openengage/resources/js` | ~40 pages/components, unit tests (vitest) alongside source |
| Database DDL | `crates/migrators/migrations/0001_initial_schema.sql` | single baseline migration (unreleased; former 0002–0027 folded in place), compiled with `include_str!`; SHA-256 checksummed in `app.schema_migrations` |
| Legacy schema reference | `docs/specs/02-database-schema.sql` | Retained as a design reference until `LEG-004`; no longer embedded, copied into the image, or used by runtime/readiness |
| Legacy framework migrations | removed (was `apps/openengage/database/migrations/*.rs`) | Removed by MIG-002; pre-baseline adoption removed on 2027-01-01 because the project is unreleased |
| SDKs | `sdks/web-js`, `sdks/ios`, `sdks/android`, `sdks/server-rust` | ~5.8k lines |
| Benchmarks | `bench/v0.1`, `bench/sdk-pipeline`, `bench/scale` | harnesses; no stored raw result artifacts |
| CI | `.github/workflows/quality.yml` | PostgreSQL 18 service; quality gate + ignored SDK pipeline + Android/iOS SDK jobs |
| Docs (as found) | `docs/` | 2.7 MB: `audit/`, `cards/`, `plans/`, `specs/`, plus four operator/SDK docs. Archived per `docs/archive/README.md` |

## 2. Runtime architecture

One Rust process (`apps/openengage`) built on an in-tree Laravel-style framework (`laravel`
crate: routing, Inertia, migrations, ticks) and `axum` HTTP. It serves:

- `/v1/*` JSON API (routes registered in `apps/openengage/src/routes/api.rs` through `handlers::*`),
- `/console/*` Inertia dashboard (web routes),
- plain routes and health/readiness (`/up`, `/readyz`).

Workers are **in-process periodic ticks** registered in `apps/openengage/src/app.rs`:

| Worker | Cadence | Owns (per module docs) |
| --- | --- | --- |
| `segments` | 1 s | incremental dirty-user evaluation, sweeps, reconcile, snapshots |
| `journeys` | 1 s | timer waiters, event waits, transitions, scheduled fan-out |
| `delivery` | 1 s | send ledger dispatch, provider events/callbacks, outbound webhooks |
| `security` (PRIVACY) | 1 s | deletion requests, PII key destruction, retention jobs |
| `import_engine` | 1 s | import jobs, batch commits, cleanup |
| `connectors` | 1 s | connector flows, deliveries, sync/reconciliation |
| partition maintenance | 60 s | creates future daily event partitions and drains DEFAULT; retention lifecycle owns expiry/drop |

Readiness (`workers_ready`) requires recent successful passes for all five domain beats;
each worker shares one `PgPool` (default max 20 connections, `OPENENGAGE_DB_MAX_CONNECTIONS`).

Configuration (`apps/openengage/src/config/runtime.rs`): `OPENENGAGE_DATABASE_URL`/`DATABASE_URL`,
`OPENENGAGE_MASTER_KEY` and `PII_HASH_KEY` (32-byte base64url), optional `OPENENGAGE_KDL_DSN`,
`OPENENGAGE_EXPORT_DIR`, `OPENENGAGE_HTTP_ADDR` (default `127.0.0.1:8080`), metrics flag,
insecure-webhook switch. No external broker, cache, search engine or object store is required.

## 3. Crate/module map

| Crate | Responsibility | Notes |
| --- | --- | --- |
| `domain` | pure domain types, channel catalogue (`channel.rs`, `lib.rs`) | includes scope vocabulary; single-tenant comment in `lib.rs` |
| `contracts` | wire types, problem details, config, wire fixtures | shared across Rust SDK/API |
| `storage` | **all SQL**; repositories per domain | ~56k lines incl. tests; largest: `delivery/connectors.rs` (2.8k), `channels.rs` (2.2k), `dashboard.rs` (1.2k), `identity.rs` (915) |
| `engine` | use-cases and workers | `ingestion/` (parsing, batch, fast path), `identity/`, `segments/`, `journeys/`, `delivery/` (dispatch 2.1k), `connectors/` (runtime 1.5k), `security/` (erasure), `import_engine/`, `channels/` (callbacks), `accounts`, `workflows`, `maintenance` |
| `migrators` | single ordered checksummed SQL migration chain, runner, fail-closed legacy adoption, ledger status | no workspace dependency; `storage` depends on it for readiness |
| `connectors` | provider adapters (email/SMS/push/webhooks, marketplace partners, OAuth) | ~channels + providers |
| `testkit` | `TestDb::fresh` disposable PostgreSQL databases, lifecycle tests | used by integration tests and benchmark harnesses |
| `apps/openengage` | HTTP/Inertia app, CLI (`migrate`, `user`, `api-key`, `audit`), workers | handlers split per domain; 13 integration test files + `sdk_pipeline` |
| `sdks/server-rust` | synchronous server SDK with outbox example | no offline queue by design |

## 4. Database model (single organization)

Schemas: `app`, `identity`, `events`, `segments`, `journeys`, `delivery`, `analytics`.
The schema is **deployment-scoped for one organization** — there is no `tenant_id` /
`workspace_id` / `organization_id` column anywhere; isolation is one database per deployment.

### Core tables (verified)

- **Control plane (`app.*`)**: `users`, `roles`/`role_permissions`, `api_keys` (hashed,
  scopes, status), `audit_log` (hash-chained verification), `usage_counters`, `limits`,
  `settings`, `idempotency_keys`, `import_jobs/files/errors`, `invitations`.
- **Identity (`identity.*`)**: `profiles` (email/phone hashes, status, merge pointer),
  `identifiers` (external/anonymous identifiers with expiry), `devices`, `merge_log`,
  `consents` (append-only latest view), `deletion_requests` + `deletion_request_steps`
  (durable saga), `pii_vault` (AES-GCM encrypted values, per-subject key),
  `key_destruction_ledger`.
- **Events (`events.*`)**: `events.events` is the append-only canonical store, daily RANGE
  partitions on `occurred_at` with a DEFAULT partition, composite PK `(occurred_at, event_id)`,
  `properties jsonb` (≤32 KB, non-PII by policy), `message_id`, `anonymous_id`, `source`,
  two secondary B-trees (`(user_id, occurred_at DESC)`, `(type, user_id, occurred_at DESC)`).
  `ingest_dedupe` (PK `event_id`, unique `message_id`, 24 h expiry, content hash v1),
  `event_schemas` (JSON Schema registry, permissive/strict), `event_quarantine`.
- **Segments (`segments.*`)**: `segment_defs` (rule JSONB up to 1 MB, version, mode,
  provenance/status), `segment_membership` (materialised rows), `segment_dirty_users`
  (lease-based queue), `segment_runs`, `segment_snapshots`, `segment_user_epochs`,
  `segment_identity_moves`, `sweep_cursor`, plus legacy/static membership tables.
- **Journeys (`journeys.*`)**: `journey_defs`, `journey_revisions`, `journey_runs`,
  `journey_waiters` (timer/event waits), `journey_signals` (outbox-like trigger signals with
  leases/claims), `schedule_fanout_progress`/`schedule_fanout_members`,
  `waiting_sweep_cursor`, `journey_goals`.
- **Delivery (`delivery.*`)**: `jobs` (generic lease queue), `send_ledger` (state machine,
  provider idempotency, lease), `send_attempts`, `suppressions`, `provider_events`,
  `provider_responses`, `templates`, `destinations`, `outbound_webhook_events` (lease
  outbox), `channel_connections`/`channel_routes`/`custom_providers`/`channel_limits`,
  `connector_connections`/`connector_flows`/`connector_deliveries`, `operator_dispositions`.
- **Analytics (`analytics.*`)**: `engagement_events`, `event_volume_hourly` maintained by
  three **statement-level triggers** on `events.events` (insert/delete/update) in the writing
  transaction, `user_daily_features`, `segment_counts_daily`, `export_jobs`.

## 5. Event lifecycle (as implemented)

1. **SDK** buffers events locally (web-js IndexedDB; iOS/Android persistent stores; server
   Rust uses caller-driven retry/outbox example) with stable message IDs.
2. **HTTP ingest** (`POST /v1/{identify,track,page,screen,group,alias,batch}`): auth
   (`ingest:write` scope) → content type/size limits (512 KB body, 2,500 records/batch) →
   per-record parse/validate → schema check (strict may reject/quarantine) → PII
   classification/stripping → identity resolution/merge → dedupe check (`ingest_dedupe`) →
   insert into `events.events` + upsert `ingest_dedupe` + journey signals + segment dirty
   rows + analytics triggers + connector fan-out in the same transaction. Receipt v2
   per-record results; v1 fallback when negotiation header absent.
3. **Fast path**: set-based writes for batches of `track` calls with known external IDs,
   no anonymous ID/classified keys, resolvable active identities, and no applicable strict
   schema/connected flows; anything else falls back to the ordinary path.
4. **Downstream**: in-process ticks claim work with leases from `segments.segment_dirty_users`,
   `journeys.journey_signals`/`journey_waiters`, `delivery.jobs`/`send_ledger`,
   `delivery.outbound_webhook_events`, `delivery.connector_deliveries`,
   `identity.deletion_request_steps`, `app.import_jobs`.

## 6. Observed architectural characteristics (evidence-backed)

- **Single baseline migration**: `crates/migrators/migrations/0001_initial_schema.sql` is
  applied by `open_engage_migrators::MigrationRunner` under a dedicated-connection advisory
  lock with bounded timeouts, recorded with SHA-256 checksums in `app.schema_migrations`.
  The project is unreleased, so schema changes are folded into the baseline and the former
  legacy/framework adoption path was removed. Readiness derives from the migration ledger
  rather than handwritten catalog probes.
- **Row-per-event storage** with JSONB and two B-tree indexes; `analytics.event_volume_hourly`
  triggers add a per-statement rollup update inside every ingest transaction (potential hot
  row/contention and write amplification at high event rates, and extra WAL).
- **Single-process workers** all polling on 1 s ticks in one binary; resource isolation
  between ingestion, analytics, delivery and maintenance relies only on one shared pool.
- **No analytical columnar format, no DataFusion/DuckDB/Parquet/Arrow dependency** in
  workspace manifests (verified `Cargo.toml`/`Cargo.lock`), no embedded search index
  (PostgreSQL `LIKE`/filters/JSONB queries only), no bitmap index; segmentation evaluates
  rules by loading candidates from PostgreSQL.
- **Dedupe is bounded (24 h default) and row-based**; sequence-generated offsets are not
  used; consumers use leases/fencing and idempotency ledgers.
- **Delivery side effects** already incorporate ambiguous-ack handling, provider receipts
  and explicit operator dispositions in several adapters (evidence: audit doc and storage
  code), but consistency is implemented per subsystem rather than via one runtime.
- **PII/erasure**: per-subject encrypted vault + key-destruction ledger; event payloads
  contain non-PII policy only.
- **Tests**: extensive unit/integration tests; PostgreSQL disposable DB via `testkit`;
  CI runs fmt/clippy/tests + dashboard checks + SDK checks. Benchmarks exist as opt-in
  harnesses (`bench/scale/README.md`), with historical results only in the archived plan.

## 7. Data ownership map (as implemented)

| Data | Owner module(s) | Source of truth |
| --- | --- | --- |
| Profiles/identifiers/merges/consents | `engine::identity`, `storage::identity` | `identity.*` |
| PII vault & erasure sagas | `engine::security`, `storage::security` | `identity.pii_vault`, `identity.deletion_requests*` |
| Events & dedupe & schemas | `engine::ingestion`, `storage::ingestion` | `events.*` |
| Segments & membership | `engine::segments`, `storage::segments` | `segments.*` |
| Journeys/runs/waiters/signals | `engine::journeys`, `storage::journeys` | `journeys.*` |
| Sends/templates/suppressions/providers | `engine::delivery`, `storage::delivery` | `delivery.*` |
| Connector flows/deliveries | `engine::connectors`, `storage::delivery::connectors` | `delivery.connector_*` |
| Channels/OAuth/callbacks | `engine::channels`, `storage::channels`, `connectors::channels` | `delivery.channel_*`, `delivery.custom_providers` |
| Imports | `engine::import_engine`, `storage::imports` | `app.import_*` |
| Accounts/governance/audit | `engine::accounts`, `storage::accounts` | `app.*` |
| Dashboard reads | `storage::dashboard`, `storage::analytics` | read models over above |
| Rollups | PostgreSQL triggers | `analytics.event_volume_hourly` |

## 8. Bottleneck and risk register (summary; full list in `TECHNICAL_DEBT.md`)

1. Event storage scales as heap rows + JSONB + 2 B-trees + dedupe + signals + dirty rows;
   historical per-event database growth ≈1,124 bytes (historical measurement, synthetic
   payload) vs 512-byte raw payload — ~2.2× before WAL/replicas/backups.
2. Analytical queries scan JSONB row partitions in PostgreSQL; no columnar pruning.
3. Hourly rollup maintained by triggers in the ingest transaction couples ingest throughput
   to a single rollup row per source/hour (lock contention) and adds WAL.
4. All workers + HTTP share one pool (20 default) and one process; no CPU/memory/queue
   isolation, no admission control separating analytics from ingest.
5. Search/filtering over dynamic event properties is unindexed SQL/JSONB; no lexical search.
6. ~~Two migration paths and an embedded 2.7k-line DDL create upgrade fragility.~~ Resolved
   by MIG-002's single immutable SQL chain; remaining operational risk is legacy adoption
   failure on drifted/non-contiguous installations (fail-closed, manual repair required).
7. Single-organization schema with no tenant key limits shared/hosted multi-tenant options.
8. Durable execution patterns (leases, outboxes, idempotency, sagas) are re-implemented per
   subsystem with subtly different semantics.
9. No compacted/columnar storage format, no schema-evolution/format versioning for events
   beyond JSONB and `content_version`.
10. Storage lifecycle (retention, erasure across blocks, compaction) is not a first-class
    subsystem; retention is partition drops plus per-table jobs.
