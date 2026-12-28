---
title: "Open-Engage v0.1 — Spec & Card Index, Scope Lock, and Shared Conventions"
status: "Authoritative for docs/specs/* and docs/cards/* (Revision 3, adversarial-audit sweep)"
date: 2026-12-28
inputs:
  - docs/research/audit/FINAL-ACTION-PLAN.md
  - docs/research/audit/03-stack-simplification.md
  - docs/research/audit/04-product-verdict.md
  - docs/specs/07-runtime-and-workspace.md
supersedes: "Revision 2 multi-tenant scope lock (2026-12-27)"
---

# Open-Engage v0.1 — Spec & Card Index, Scope Lock, and Shared Conventions

This file is the **single source of truth for v0.1 scope, naming, and cross-document conventions**. Every spec in `docs/specs/` and every card in `docs/cards/` must conform to it. The locked product/stack verdict is `docs/research/audit/FINAL-ACTION-PLAN.md`; this index is the Revision 3 application of that verdict (single-tenant, Rust-first, single-container). Flag conflicts here or in the owning spec's "Open questions" section — do not invent a third answer.

## 1. Locked v0.1 stack (do not change in specs)

| Layer | v0.1 decision |
|---|---|
| Tenancy | **Single-tenant only** (`MULTI_TENANCY = OUT_OF_SCOPE_V1`): one company self-hosts one instance. No `workspace_id`/`tenant_id`, no RLS, no workspace switcher, no billing/metering abstractions. Single-org RBAC (`owner`/`admin`/`member`) plus exactly five API-key scopes: `ingest:write`, `admin`, `import:manage`, `privacy:erase`, `read`. |
| Stateful system | **Stock PostgreSQL 18** (18.7; PostgreSQL 19 was released 2026-11-19 — pin 18.x). One database, schemas `app`, `identity`, `events`, `segments`, `journeys`, `delivery`, `analytics`. No required extensions. |
| Application | **One Rust workspace, one binary `openengage`** (`apps/openengage` composition root; `apps/api`/`apps/worker` are libraries; subcommands `serve|api|worker|migrate|import|doctor`). **One process by default**: `openengage serve` = API + worker + scheduler loops; dashboard assets embedded. `openengage migrate` is explicit. Crates: `crates/domain` (pure, zero I/O), `crates/contracts` (pure DTO/schema/codegen source of truth), `crates/storage` (SQL), `crates/engine` (domain services), `crates/migrators`, `crates/connectors`, `crates/testkit`. See `07-runtime-and-workspace.md` for the acyclic DAG and forbidden edges. |
| Background work | Own `delivery.jobs` outbox/queue table behind the `JobQueue` port: `FOR UPDATE SKIP LOCKED`, `lease_id` + `lease_until` fencing, exponential backoff, DLQ, cleanup. **No required queue library** (River/pg-boss/pgmq are optional later adapters; River is Go-only/MPL-2.0 and pg-boss is Node-only — neither may be required by a Rust binary). |
| Event store | `events.events`, `PARTITION BY RANGE (occurred_at)` (daily partitions), PK `(occurred_at, event_id)`, B-tree `(user_id, occurred_at)` (+ `(type, user_id, occurred_at)`), sparse `JSONB` properties (≤32 KiB), retention by partition drop (default **30 days**, configurable 7–90). |
| Segmentation | Dirty-user incremental evaluation in Postgres: `segment_dirty_users` → one indexed pass per dirty user per batch using `count(*) FILTER` (never one query per rule) → `segment_membership`; scheduled reconcile; absence/window expiry sweep; rollups for counts. |
| Journeys | Own Postgres state machine: `journey_runs`, `journey_waiters` (PK `run_id, node_id`), `journey_signals`, `send_ledger`; `due_at` timers; partial index for event waits; exits evaluated **while waiting**. No Temporal/Restate/DBOS in v0.1. |
| Rate limits / caps / quotas | Postgres time-bucketed counter rows (`1s`, `1m`, `1h`), hot keys sharded across 10–100 rows, atomic `INSERT … ON CONFLICT DO UPDATE`. No Redis/Valkey in v0.1. |
| Channels | Email via **Amazon SES** (required; SendGrid adapter is optional/v0.2), SMS via **Twilio** (required), **signed outbound webhooks** (required). Meta Custom Audiences is v0.2 (`Destination` port + webhook reference adapter + mock destination in CI now). |
| Templates | In-process renderer supporting a **documented minimal Liquid subset** (`{{ var }}`, `{% if %}`, `{% for %}`, core filters, `default`), with preview. Exact subset is defined in `01-api-contracts.md`. |
| SDKs | `sdks/web-js` (build first), `sdks/server-rust` (build second), `sdks/android` (Kotlin) and `sdks/ios` (Swift) — **v0.1 specs now**, implementation sequenced in cards. **No Flutter/Dart anywhere** (directory, package, toolchain, or test). See `05-ui-ux-and-sdks.md`. |
| Dashboard | `apps/dashboard` assets **embedded in the binary**, read-only console (profile/event lookup, segment list + preview/count, journey run viewer, send log, erasure requests, usage/limits, import status/DLQ). Authoring via API + JSON examples + validation endpoint. No separate frontend service. |
| Ops / observability | `docker compose` = 2 services (`postgres`, `app`); `/healthz`, `/readyz`, `/metrics` (Prometheus text; requires `read` unless `OPENENGAGE_METRICS_PUBLIC=true`), structured JSON logs, `pg_stat_statements`/`auto_explain` (in server package); explicit `openengage migrate`; pgBackRest (MIT) recipe + restore drill; `/v1/limits` and `/v1/usage`. |
| Deployment | Docker Compose only for v0.1. No Kubernetes requirement, no MinIO/S3 requirement (local disk default; external S3-compatible endpoint optional). |

## 2. In-scope capabilities (v0.1)

1. **Ingestion HTTP API** (Segment-compatible wire shape): `identify`, `track`, `page`, `screen`, `group`, `alias`, `batch` under `/v1/*`; `messageId`/`event_id` idempotency; per-request validation; single-instance quotas; 429 + `Retry-After` + `x-ratelimit-*`; no silent failure.
2. **Profiles & identity:** deterministic identifier graph (`type`, `value`) with `value_limit = 1` default, blocked placeholder values, 30-day `anonymous_id` association, merge dry-run/audit/unmerge (last deterministic merge ≤30 days, refuses if erased), conflict quarantine (never auto-merge on shared identifiers), canonical `user_id`, typed hot columns + sparse JSONB attributes, PII vault refs.
3. **Segments:** dynamic rules (attribute predicates + event occurrence/count in rolling windows + AND/OR/NOT), static CSV segments, snapshot-to-static, preview (sample + count; exact counts async with `estimate: true`), async local CSV export, freshness metadata `mode`, `rule_version`, `evaluated_at`, `reconciled_at`, `freshness_slo` (`"5s"`).
4. **Journeys:** triggers (event, segment enter, API, scheduled), nodes (wait duration, wait-until-event, condition, A/B split 2–4 + control, send email/SMS, webhook, update attribute, goal, end), draft → active versioning + validation endpoint, re-entry policy, exits while waiting, goals.
5. **Delivery:** `send_ledger` with deterministic `message_id` (journey: `hash(run_id, node_id, journey_version)`; API: `hash("api:" + Idempotency-Key)`), `SendPolicyGate` (suppression → consent → global cross-journey cap → per-channel cap → quiet hours hold/reschedule with jitter + re-check → provider 429/`Retry-After` handling), `ActivationPolicyGate` (consent + suppression + erasure only for webhooks/destinations — caps/quiet hours never apply there), SES + Twilio adapters, provider webhook feedback loop (bounce/complaint/unsubscribe → suppression/profile/caps/journey signals).
6. **Signed outbound webhooks** with HMAC + timestamp, per-destination concurrency cap, retries, DLQ, replay; `Destination` port + mock destination in CI.
7. **Privacy & compliance:** consent events (channel × purpose), DSAR access export, erasure saga with canary reads and audit bundle, per-user DEK PII vault wrapped by an external/env master key never stored in the DB or backups, key-destruction ledger **outside** the backup set (`OPENENGAGE_KDL_DSN` in production), 30-day default retention + purge job with dry-run counts.
8. **Single-org access:** roles `owner`/`admin`/`member`, scoped API keys (exactly five scopes in §4), audit log, single-instance quotas, limits registry (`/v1/limits`), usage endpoint.
9. **Import/migration:** CSV/NDJSON import plus mapping presets for Braze, Insider One, dEngage, Customer.io, Salesforce; mandatory `dry_run`, declarative mapping, resumable chunked checkpoints, DLQ error report, parity check, rollback (`source = 'import'` + `__import_id`; no purge endpoint).
10. **Observability & ops:** `/healthz`, `/readyz`, `/metrics`, structured logs, compose, migrations, backup/restore drill, quickstart fixture (≤15 minutes to first segment).

## 3. OUT_OF_SCOPE_V1 (explicit; do not spec as v0.1 functionality)

Every deferred item must be tagged `OUT_OF_SCOPE_V1` wherever mentioned, with its trigger kept as a note only.

- **Multi-tenancy (entirely):** `workspace_id`/`tenant_id`, RLS theater, workspace switcher, per-workspace quotas/metering/billing, `GET /v1/workspaces`.
- **Additional stateful systems / scale add-ons:** ClickHouse, Apache Kafka, Redpanda, NATS JetStream, Redis/Valkey, DuckDB/pg_duckdb, TimescaleDB, ScyllaDB/Cassandra, CDC/Debezium, OpenSearch, MinIO, OpenTelemetry Collector (SDK later), PgBouncer (optional trigger), streaming read replica (optional Profile M production), Kubernetes/Helm requirement, River/pg-boss as required dependencies.
- **Channels/SDKs:** Flutter/Dart (banned entirely), React Native, FCM/APNs push, web push, in-app messages/inbox/embedded, on-site modals/banners/Content Cards, WhatsApp, RCS, LINE, KakaoTalk, voice, payment/order objects. (Android Kotlin and iOS Swift **specs** are v0.1; their implementation is sequenced in cards.)
- **Destinations:** Meta Custom Audiences, Google Customer Match, TikTok/LinkedIn/Snapchat/Amazon ads, reverse ETL, S3 export, warehouse-native zero-copy segments, Snowflake/BigQuery connectors.
- **Identity/AI/experiments:** probabilistic/fuzzy identity matching, B2B objects/relationships (accept and store `group` as a plain event only), predictive ML, RFM scoring, send-time optimization, experiment analytics/auto-winner/holdouts, recommendations, LLM/agent features.
- **Admin/UX:** SSO/OIDC/SAML, SCIM, fine-grained RBAC beyond owner/admin/member, multi-environment sandboxes, drag-and-drop segment builder, journey editor UI, dry-run simulation, visual email builder, analytics dashboards/attribution.
- **Platform:** multi-region cells/data-residency routing, dedicated tenant clusters, white-label, marketplace/plugins, customer-support inbox, SOC2/ISO certification.
- **Data model extras:** scheduled batch segments (use snapshot-to-static), nested segment references (depth >1), S3 export, SendGrid as a required adapter, provider failover, custom DSLs.

## 4. Canonical identifiers & naming conventions

| Concept | Convention |
|---|---|
| Organization | Single implicit org. There is **no** `workspace_id`, `tenant_id`, or workspaces table/endpoint. Do not reintroduce them. |
| API key scopes (exactly 5) | `ingest:write` (all `/v1/{identify,track,page,screen,group,alias,batch}`); `read` (all GETs incl. audit-log, limits/usage, export poll/download, previews; `/metrics` unless public); `admin` (all non-import/non-privacy writes: segments/journeys/templates/destinations/messages, merge/unmerge/suppress, consents POST, DSAR export create/poll); `import:manage` (all `/v1/imports*` writes); `privacy:erase` (`DELETE /v1/profiles/{user_id}`, privacy erasure + retention purge incl. execute). Missing scope → `403 insufficient_scope`. |
| Canonical profile | `user_id` (opaque string assigned by Open-Engage; stable across merges; PK); `anonymous_id` from SDK; identifiers `(identifier_type, value)` unique (normalized; `value_limit = 1` active value, historical values kept for resolution only) |
| Event | `event_id` UUID v7 (client-supplied or generated); `type` (string, snake_case, ≤100 chars); `occurred_at` + `received_at` timestamptz UTC; `properties` JSONB (≤32 KiB) |
| Segment | `segment_id` UUID; `rule_version` monotonic integer per segment |
| Journey | `journey_id` UUID; `version` integer; `run_id` UUID; `node_id` string; `entry_epoch` integer |
| Message | journey send `message_id` = deterministic hash of `(run_id, node_id, journey_version)`; API send `message_id` = `hash("api:" + Idempotency-Key)`; `idempotency_key` unique in `send_ledger`; prefixes `journey:<run>:<node>:<ver>`, `api:<K>` |
| Job | `job_id` UUID; `kind`, `lease_id` UUID, `lease_until`, `attempt`, `max_attempts`, `due_at` |
| Timestamps | ISO-8601 with `Z` in JSON (`2026-12-28T10:00:00Z`); Postgres `timestamptz`; short durations like `P30D` / `7d` only in rule windows |
| JSON naming | snake_case for API fields (`user_id`, `event_id`, `occurred_at`); camelCase only inside Segment-compatible ingest payload (`userId`, `anonymousId`, `messageId`, `timestamp`, `properties`, `traits`, `context`) |
| IDs in paths | opaque strings; never expose internal numeric PKs |
| Error format | RFC 9457 Problem Details (`application/problem+json`): `type`, `title`, `status`, `detail`, `instance`, `code`, `request_id`, `errors[]` (each with `field`, `code`, `message`) |
| Auth header | `Authorization: Bearer <api_key>`; ingest also accepts `X-Write-Key` and HTTP Basic (`base64(api_key + ":")`) for Segment-client compatibility; `Idempotency-Key` header supported on mutating admin endpoints (payload-mismatch replay → `409`) |
| Rate-limit headers | `X-RateLimit-Limit`, `X-RateLimit-Remaining`, `X-RateLimit-Reset`, and `Retry-After` on 429 |
| Pagination | Cursor-based: `GET` lists accept `limit` (default 50, max 200) and `cursor`; response `{ "data": [...], "next_cursor": "..." }` |
| Status codes | 200/201 created/202 accepted (async, per-record errors)/204 no content; 400 malformed envelope; 401 unauthenticated; 403 forbidden; 404 not found; 409 conflict; 410 erased/gone; 413 payload too large; 415 unsupported media type; 422 semantic/schema validation; 429 rate-limited; 500 internal; 503 unavailable/backpressure |

## 5. Canonical API surface (v0.1)

| Area | Methods & paths |
|---|---|
| Ingest | `POST /v1/identify`, `POST /v1/track`, `POST /v1/page`, `POST /v1/screen`, `POST /v1/group`, `POST /v1/alias`, `POST /v1/batch` |
| Profiles | `GET /v1/profiles/{user_id}`, `GET /v1/profiles/{user_id}/events`, `DELETE /v1/profiles/{user_id}` (erasure), `POST /v1/profiles/merge` (with `dry_run`), `POST /v1/profiles/merges/{merge_id}/unmerge`, `POST /v1/profiles/{user_id}/suppress`, `POST /v1/profiles/{user_id}/export` (DSAR access export) |
| Consents | `POST /v1/profiles/{user_id}/consents`, `GET /v1/profiles/{user_id}/consents` |
| Segments | `POST /v1/segments`, `GET /v1/segments`, `GET /v1/segments/{segment_id}`, `PATCH /v1/segments/{segment_id}`, `DELETE /v1/segments/{segment_id}`, `POST /v1/segments/{segment_id}/preview`, `GET /v1/segments/{segment_id}/members`, `POST /v1/segments/{segment_id}/members` (static CSV), `POST /v1/segments/{segment_id}/snapshot`, `POST /v1/segments/{segment_id}/reconcile`, `POST /v1/segments/{segment_id}/export` |
| Journeys | `POST /v1/journeys`, `GET /v1/journeys`, `GET /v1/journeys/{journey_id}`, `PUT /v1/journeys/{journey_id}`, `POST /v1/journeys/{journey_id}/validate`, `POST /v1/journeys/{journey_id}/activate`, `POST /v1/journeys/{journey_id}/pause`, `POST /v1/journeys/{journey_id}/trigger`, `GET /v1/journeys/{journey_id}/runs`, `GET /v1/journey-runs/{run_id}`, `POST /v1/journey-runs/{run_id}/cancel` |
| Templates & messages | `POST /v1/templates`, `GET /v1/templates`, `GET /v1/templates/{template_id}`, `POST /v1/templates/{template_id}/preview`, `POST /v1/messages/send`, `GET /v1/messages` |
| Destinations | `POST /v1/destinations`, `GET /v1/destinations`, `GET /v1/destinations/{destination_id}`, `PATCH /v1/destinations/{destination_id}`, `DELETE /v1/destinations/{destination_id}`, `POST /v1/destinations/{destination_id}/test`, `GET /v1/destinations/{destination_id}/deliveries`, `POST /v1/destinations/{destination_id}/deliveries/{delivery_id}/replay` |
| Privacy | `POST /v1/privacy/erasure`, `GET /v1/privacy/erasure`, `GET /v1/privacy/erasure/{request_id}`, `POST /v1/privacy/retention/purge` (dry-run supported) |
| Exports | `GET /v1/exports/{export_id}`, `GET /v1/profiles/{user_id}/export/{export_id}`, `GET /v1/segments/{segment_id}/export/{export_id}` |
| Imports | `POST /v1/imports`, `GET /v1/imports`, `GET /v1/imports/{import_id}`, `POST /v1/imports/{import_id}/pause`, `POST /v1/imports/{import_id}/resume`, `POST /v1/imports/{import_id}/cancel`, `GET /v1/imports/{import_id}/errors`, `GET /v1/imports/{import_id}/errors/export`, `GET /v1/imports/{import_id}/report` |
| Admin/ops | `GET /healthz`, `GET /readyz`, `GET /metrics`, `GET /openapi.json`, `GET /v1/limits`, `GET /v1/usage`, `GET /v1/audit-log` |
| Provider webhooks | `POST /webhooks/providers/ses`, `POST /webhooks/providers/twilio` (signature-verified; 2xx only after durable persist; persist failure → `503`) |
| Unsubscribe | `GET /unsubscribe/{token}`, `POST /unsubscribe/{token}` |
| Outbound webhooks | Signed HMAC-SHA256 (`X-OpenEngage-Signature`, `X-OpenEngage-Timestamp`), event types: `journey.entered`, `journey.completed`, `journey.exited`, `message.sent`, `message.delivered`, `message.bounced`, `message.failed`, `segment.membership.changed`, `profile.deleted` |

Unknown endpoints return 404 with the standard error body (this includes the removed `/v1/workspaces`). Unknown query parameters are ignored; unknown body fields on admin endpoints are rejected (422) unless the endpoint says otherwise. Ingest endpoints are permissive for `properties` by default (stored), strict tenant schema is opt-in per event type. (The word "tenant" here means a row-level schema opt-in by event type, not multi-tenancy.)

## 6. Canonical data model (tables)

- `app`: `users` (PK `user_id`; single-org roles), `roles` (PK `user_id`), `api_keys` (scopes CHECK = the five scopes), `audit_log` (hash-chained, PK `seq`), `usage_counters`, `limits`, `settings` (singleton KV), `idempotency_keys`, `import_jobs`, `import_files`, `import_errors`
- `identity`: `profiles` (PK `user_id`), `identifiers` (PK `(identifier_type, value)`), `merge_log`, `consents`, `pii_vault` (PK `user_id`, `UNIQUE(key_id)`), `key_destruction_ledger` (`UNIQUE(key_id)`; production store outside the backup set via `OPENENGAGE_KDL_DSN`), `deletion_requests`, `deletion_request_steps`
- `events`: `events` (partitioned), `ingest_dedupe`, `event_schemas`, `event_quarantine`
- `segments`: `segment_defs`, `segment_membership` (PK `(segment_id, user_id)`), `segment_dirty_users`, `segment_runs`, `segment_snapshots`
- `journeys`: `journey_defs`, `journey_revisions`, `journey_runs`, `journey_waiters` (PK `(run_id, node_id)`), `journey_signals`, `journey_goals`
- `delivery`: `jobs`, `send_ledger`, `suppressions` (PK `(channel, recipient_hash)`), `provider_events`, `destinations`, `templates`, `outbound_webhook_events`
- `analytics`: `user_daily_features`, `segment_counts_daily`, `export_jobs`

The authoritative DDL is `docs/specs/02-database-schema.sql`; notes and rationale are in `docs/specs/02-schema-notes.md`. **No `workspaces` table exists.** The canonical API key scope count is **5** (`ingest:write`, `admin`, `import:manage`, `privacy:erase`, `read`); async export metadata lives in `analytics.export_jobs` (there is no `app.export_jobs`). The key-destruction ledger is stored in the PostgreSQL database at `OPENENGAGE_KDL_DSN` (outside the backup set in production); there is no file-path ledger variable.

## 7. Latency & reliability targets (v0.1 acceptance)

| Metric | Target |
|---|---|
| Ingest ack | p95 ≤150 ms, p99 ≤300 ms (mandatory micro-batching ≥50 events/tx) |
| Profile read | p95 ≤50 ms |
| Segment membership (event → membership delta) | p95 ≤5 s; aggregate/absence worst case ≤60 s |
| Journey timer wake | p95 ≤30 s after due |
| Event wait / exit-while-wait | p95 ≤5 s |
| Delivery handoff (decision → provider attempt, excl. provider) | p95 ≤30 s |
| Provider webhook → caps/profile | p95 ≤60 s |
| Send policy gate | p95 ≤100 ms |
| Duplicate logical sends in chaos suite | 0 |
| Erasure | key ≤60 s; hot tables ≤5 min; full saga ≤24 h |
| Envelope | 1M profiles; 1K eps sustained 24–72 h; 5K eps 60 s burst; 30-day raw retention (1.3–2.6 TB raw + backups ≈ 3.8–4.4 TB); 8 vCPU / 32 GB reference; Profile S dev 2 vCPU / 4 GB |
| Compose | `docker compose up` healthy <3 min; golden path ≤30 min; time-to-first-segment ≤15 min |

## 8. Document map

| File | Owner | Purpose |
|---|---|---|
| `docs/specs/00-SPEC-INDEX.md` | Orchestrator | Scope lock, conventions (this file) |
| `docs/specs/01-api-contracts.md` | Spec Agent 1 | API surface, auth (5 scopes), errors, pagination, idempotency, examples, webhook/SDK contracts |
| `docs/specs/02-database-schema.sql` | Spec Agent 2 | Authoritative DDL (PostgreSQL 18) |
| `docs/specs/02-schema-notes.md` | Spec Agent 2 | Rationale: partitioning/retention, identity-merge rules, erasure semantics, index list, traces |
| `docs/specs/03-migration-and-import.md` | Spec Agent 3 | Provider mapping DSL, dry-run, checkpoints, DLQ, parity, cutover/rollback |
| `docs/specs/04-security-and-reliability.md` | Spec Agent 4 | Threat model, authz (single-org), SSRF/KMS/PII, rate limits, DLQ/circuit breakers, deletion cascades |
| `docs/specs/05-ui-ux-and-sdks.md` | Reviewer 4 | Dashboard UX (read-only) + SDK contracts (web-js, android/Kotlin, ios/Swift, server-rust) |
| `docs/specs/06-test-strategy.md` | Reviewer 5 | Contract, integration, migration parity, SDK offline-queue, concurrency, security test matrix + gates |
| `docs/specs/07-runtime-and-workspace.md` | Reviewer 1 | Runtime, Rust workspace DAG, single-container profile, prune triggers |
| `docs/specs/06-reconciliation-log.md` | Reconciler | Resolution of parallel-spec conflicts (R1–R12) |
| `docs/specs/REVIEW-AND-REFACTOR-LOG.md` | Orchestrator | Adversarial audit + refactor ledger (this pass) |
| `docs/cards/README.md` | Reviewer 5 | Card index, P0 execution order (DAG), deferred list with triggers |
| `docs/cards/CARD-00X-*.md` | Reviewer 5 | Executable engineering cards (structure in §9) |

## 9. Mandatory card structure (every card)

Every card in `docs/cards/` must contain these sections, in this order, with the exact headings:

1. `## Header` — table: `ID`, `Title`, `Priority` (`P0`/`P1`), `Target packages`, `Depends on`, `Status` (`READY` / `OUT_OF_SCOPE_V1`).
2. `## Outcome` — concrete system/user behaviour and scope boundaries (what is in, what is explicitly not).
3. `## Contracts` — exact endpoints/payloads/events/interfaces (reference spec sections; never restate a field differently from `01-api-contracts.md` / `02-database-schema.sql`).
4. `## Edge Cases & Failure Modes` — concurrency, limits, partial failures, retries, poison messages, clock/timezone.
5. `## Security & Privacy Controls` — auth/scopes, single-org access, PII/SSRF/erasure checks, audit.
6. `## Mandatory Real Tests` — concrete fixtures, actions, negative cases, assertions (no trivial assertions, no over-mocking; real Postgres/real HTTP/real queue where applicable).
7. `## Definition of Done (DoD)` — objective, verifiable checklist.

## 10. Evidence conventions

- Every number, limit or external claim in a spec must cite either a spec section, a `docs/research/audit/*` finding, or a primary URL; otherwise tag `[UNVERIFIED]`.
- Scope tags: `IN_SCOPE_V1`, `OUT_OF_SCOPE_V1`, `PROFILE_M_OPTIONAL`, `PROFILE_L_OPTIONAL`.
- Owners in cards are monorepo paths (e.g., `crates/contracts`, `crates/storage`, `crates/engine`, `apps/api`, `sdks/web-js`, `sdks/android`, `sdks/ios`, `sdks/server-rust`).
