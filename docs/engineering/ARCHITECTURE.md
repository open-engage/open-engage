# Target architecture

Status: **Recommended for owner review** (not owner-approved). This document is the single
authoritative system-wide overview. Subsystem details live in `specifications/`; decisions
in `adr/` and `TECHNOLOGY_DECISIONS.md`; numbers in `benchmarks/`.

Evidence labels: **[V]** verified in repo, **[H]** historical measurement requiring
reproduction, **[C]** calculated, **[M]** modelled, **[A]** assumption, **[U]** unresolved.

## 1. Design principles

1. **One mandatory dependency: PostgreSQL 18.** Vanilla when possible. The whole platform
   (API, dashboard, workers, compaction, analytics) must run with a Rust binary and a
   standard PostgreSQL instance. Extensions, object storage, extra nodes are optional tiers.
2. **Rust-native, modular monolith.** One codebase, role-selectable processes; no
   microservices by default; embedded libraries (Parquet/Arrow, DataFusion, Tantivy, Zstd)
   over sidecars.
3. **PostgreSQL is the durable substrate.** Durability, ordering, leases, checkpoints,
   manifests, outbox and idempotency all commit in PostgreSQL transactions. `LISTEN/NOTIFY`
   is a wake-up hint only, never the durable delivery mechanism.
4. **Durable log first, columnar for history.** Hot events are durable rows in a partitioned
   append log. Closed windows become immutable columnar blocks (Parquet in `BYTEA`) through
   crash-safe compaction. One canonical logical event model; derived representations
   (search segments, projections, rollups) are rebuildable.
5. **Measure before multiplying.** Every complexity (bitmap index, projection, shard)
   requires a measured bottleneck; ADRs carry an experiment gate where evidence is missing.
6. **Never trade durability/correctness/isolation for throughput.** Acknowledged = committed.
7. **Preserve the product.** The dashboard, rule language and provider catalogue remain;
   backend internals and contracts are redesigned behind compatibility adapters.

## 2. System context

```
Browser SDK / Mobile SDK / Server SDK ──HTTP(S) JSON batch──▶ ┌──────────────────────────┐
                                                              │  openengage process(es)   │
Dashboard (Inertia/React, unchanged) ──HTTP/JSON /console──▶  │  roles: api | worker |    │
Operator / API clients ──/v1 REST───────────────────────────▶ │  analytics | compact |    │
Third-party providers ◀──side effects (email/SMS/push/webhook) │  all-in-one (default)     │
                        ──callbacks/OAuth──────────────────▶  └───────────┬──────────────┘
                                                                          │ SQL (sqlx)
                                                              ┌───────────▼──────────────┐
                                                              │ PostgreSQL 18 (one       │
                                                              │ cluster, optionally      │
                                                              │ sharded later)           │
                                                              │ row log + Parquet blocks │
                                                              │ manifests + outbox + ops │
                                                              └──────────────────────────┘
                                      Optional tiers (never mandatory): read replica,
                                      object storage for cold blocks, multiple nodes/shards
```

Tenancy: the product is **one organization per deployment** [V] (`crates/domain/src/lib.rs`).
The default blueprint keeps the deployment (database) as the tenant boundary. A shared
multi-tenant mode (a `tenant_id` on every domain row, RLS-ready) is designed in ADR-019 for
hosted/sharded deployments but not required for the default install.

## 3. Component architecture

| Component | Responsibility | Source of truth | Notes |
| --- | --- | --- | --- |
| `openengage` app (roles) | HTTP API, console, ingest, worker loops, compaction, analytics serving | stateless process | role-selectable binaries/flags; default one process runs all roles |
| PostgreSQL | durable event log, blocks, manifests, identity, segments, journeys, delivery, outbox, projections, audit | all durable state | single mandatory dependency |
| Event store | canonical append log + immutable Parquet blocks + manifest | `events.event_log`, `events.event_blocks`, `events.block_manifest` | replaces row-only history; row log name may alias existing `events.events` during migration |
| Durable runtime | outbox, task queue with leases/fencing, timers, checkpoints, idempotency/receipt ledger, workflows | `ops.*` tables (design) | replaces per-subsystem bespoke queues incrementally |
| Search | transactional entity search in PG; historical event search via immutable Tantivy segments stored in PG | PG + `search.segment_blocks` | derived, rebuildable |
| Analytics | embedded DataFusion over Parquet blocks + PG table scans; projections/rollups | blocks + `analytics.*` projections | provisional engine choice; experiment gate |
| Segmentation | rule AST → planner (SQL / bitmap / columnar scan / rollup) → membership | `segments.*` | differential parity with old evaluator |
| Identity | profiles, identifiers, merge/unmerge, consent, PII vault | `identity.*` | stable internal ID |
| Workflow/journeys | versioned definitions, deterministic runs, durable timers/signals | `journeys.*`/`workflow.*` | Temporal-inspired on PostgreSQL |
| Integration execution | provider adapters, connector flows, outbound webhooks, side-effect ledger | `delivery.*` | at-least-once + idempotency + unknown-outcome review |
| Storage lifecycle | compaction, retention, erasure across log/blocks/search/projections, backup drills | manifests + lifecycle jobs | first-class subsystem |
| Resource management | role pools/queues, per-tenant quotas, admission, timeouts/cancel, fairness | config + runtime | prevents analytics/compaction starving ingest |

## 4. Canonical event model

Logical envelope v1 (see `specifications/event-model.md` for full Rust types):

```rust
pub struct EventEnvelope {
    pub event_id: EventId,          // UUIDv7, client-supplied or generated
    pub occurred_at: DateTime<Utc>, // event time; partition/window key
    pub received_at: DateTime<Utc>, // server receipt time
    pub event_type: EventType,      // snake_case, 1..=100 chars
    pub subject: SubjectRef,        // canonical customer id + external/anonymous refs
    pub message_id: Option<MessageId>, // producer stable id (dedupe)
    pub schema_version: u16,        // typed schema registry version (0 = permissive)
    pub properties: CanonicalJson,  // bounded 32 KB, non-PII by policy
    pub source: EventSource,        // http | batch | sdk | import
    pub ingest_seq: IngestSeq,      // internal ordering/lineage (target)
}
```

- **Canonicalization:** properties serialized deterministically (sorted keys, UTF-8, RFC 8259
  number handling) for hashing/dedupe and stable encoding. Logical model is JSON; physical
  encoding is columnar.
- **Identity vs payload:** tenant/org, `event_id`, `received_at`, `ingest_seq` are server-owned
  and cannot be overridden by payload data.
- **Schema evolution:** envelope `format_version` + event `schema_version`; blocks carry
  writer schema (Arrow schema + Parquet metadata). Readers must read all prior format
  versions; unknown properties preserved. Promoted/indexed properties are additive.
- **Canonical representation for replay/search/analytics/segmentation:** yes — the logical
  envelope + canonical properties is the single source of truth; search segments, projections,
  bitmaps and rollups are derived, rebuildable representations.

## 5. Storage model

Hybrid log + immutable columnar blocks (ADR-002/003/004/006; specs `storage-engine.md`,
`storage-format.md`):

1. **Durable append log** (`events.event_log`, daily RANGE partitions on `occurred_at`,
   `fillfactor=100`, existing default partition safety net). One row per accepted event;
   JSONB or canonical bytes properties; indexes only for hot access paths (`user_id, occurred_at`,
   `type, user_id, occurred_at`) while in the log. This is the acknowledgement target and the
   hot working set (recent window, e.g. hours to days configurable).
2. **Immutable Parquet blocks** (`events.event_blocks`): `block_id`, `format_version`, `level`,
   `window_start/window_end`, `row_count`, `uncompressed_bytes`, `compressed_bytes`,
   `codec`, `checksum`, `data BYTEA`, statistics (min/max per column, row-group metadata).
   Block layout: fixed envelope columns + `properties` as canonical JSON bytes + optional
   **promoted property columns** for registered event types/properties (extracted at seal time),
   row groups (~65k–131k rows), target block uncompressed ~64–256 MB (calibrate by experiment).
3. **Manifest** (`events.block_manifest`): crash-safe state machine per block/window
   (`building → ready → retiring → deleted`, `superseded_by`), atomic pointer updates in
   transactions. Readers resolve the visible block set from one snapshot; log rows with
   `occurred_at` in sealed windows and `compacted_seq ≤ manifest_cutoff` are not re-read.
4. **Compaction** (spec `compaction.md`): time-window seal (hourly/daily) + size-tiered/leveled
   merge. Crash-safe: write block row (verified checksum) → commit manifest pointer → delete
   source log rows/old blocks in batches. Late events in a closed window trigger re-seal of
   that window into a new generation (`superseded_by`), never mutate old blocks.
5. **Retention** (spec `retention.md`): drop whole expired log partitions; delete blocks past
   retention per event type/workspace; compaction headroom reserve; optional cold tier.
6. **Erasure** (spec `customer-erasure.md`): tombstone the subject, rewrite affected blocks
   (and search segments) into new generations excluding/masking the subject's rows, destroy
   vault keys, record completion evidence; resumable and idempotent.
7. **Physical estimates** (modelled; see `benchmarks/storage-cost-model.md`): Parquet+Zstd on
   event-like data typically compresses 512-byte JSON payloads materially better than heap
   rows; a **hypothesis to measure**, not assumed. Historical current-state growth is
   ≈1,124 B/event [H] for synthetic small payloads.

Why not row-only PostgreSQL (current): heap tuple + JSONB + 2 B-trees + TOAST dedupe/signals
grow linearly and analytical scans read whole rows/JSONB; WAL bytes per event stay high.
Why not immediate Parquet only: small writes (few rows) produce tiny row groups and poor
compression/compaction cost; hot point access and dedupe need indexed rows. Why Parquet over
Arrow IPC/custom: mature columnar format, row-group stats, projection pushdown, widely
implemented readers, Zstd/dictionary/encoding support; Arrow IPC is the in-memory/stream
representation (DataFusion reads Parquet natively). Custom binary format rejected for
maintenance risk.

## 6. Ingestion and durability boundary

- **Protocol:** HTTPS REST JSON (mandatory) with optional `Content-Encoding: gzip|zstd`,
  batch body limit 512 KB and 2,500 records (preserved), single and batch endpoints, receipt
  v2 per-record results with v1 fallback (preserved). Optional gRPC/Protobuf/streaming for
  high-volume producers later (not mandatory). See `specifications/ingestion-engine.md`,
  `sdk-protocol.md`.
- **Acceptance lifecycle:** received → authenticated → parsed/validated (size, schema, PII
  classification) → dedupe checked → identity resolved → **committed** (event log row + dedupe
  + outbox/signals + dirty markers in one transaction per bounded chunk) → acknowledged →
  downstream processed asynchronously. States `received/validated/queued/persisted/committed/
  replicated/downstream-processed` are distinct; only **committed** is acknowledged.
- **Durability boundary:** PostgreSQL commit with `synchronous_commit=on` (default) and
  `fsync=on`. Replicas/backups are operator durability; the app acknowledges at primary commit.
- **Batch chunking:** large requests split into bounded transactions (≤250 records fast path /
  chunk) so a request cannot monopolize locks/connections; partial success reported honestly
  per record; retries use stable message IDs.
- **Admission/backpressure:** per-tenant token buckets (events/s, /min, /hour, batch/s,
  single/s), byte-based memory limits, decompression limits, `429`/`Retry-After`; clients
  batch and back off with jitter. Limits are admission, not hardware capacity.
- **Deduplication:** bounded window (default 24 h, configurable per tenant; ADR-007): PK
  `event_id`, unique `message_id`, canonical content hash; duplicate within window returns
  duplicate and creates no side effect; after window duplicates possible (documented
  non-guarantee). Producer sequence numbers / batch idempotency optional extensions;
  exact global dedupe rejected (unbounded storage).
- **SDKs:** stable message IDs, durable local buffer for browser/mobile, synchronous outbox
  example for server Rust, exponential backoff + jitter, honor `Retry-After`, never hold
  admin keys, receipt validation before dropping local copies.

## 7. Event consumption and durable processing

PostgreSQL-backed durable execution primitives (`specifications/streaming-engine.md`,
`workflow-engine.md`, ADR-012):

- **Transactional outbox:** domain transactions write outbox rows; consumers claim with
  `FOR UPDATE SKIP LOCKED` and leases; local effects + checkpoint/ack commit atomically.
- **Commit-order-safe checkpoints:** never rely on a bare sequence/identity as a committed
  watermark. Options: (a) claim by row id and mark processed (no global cursor), or (b) track
  `xmin`/snapshot horizon (`pg_snapshot_xmin(pg_current_snapshot())`) and only advance a
  checkpoint past rows below the oldest active transaction, or (c) a single-writer, ordered
  allocator per stream. The blueprint chooses (a) outbox state transitions for work queues
  plus (b) horizon-safe watermark for ordered streams, proven by a concurrency test.
- **Tasks/leases/fencing:** task table (`kind, payload, due_at, attempts, lease_id, lease_until,
  fencing_token`); every state mutation validates fencing token in the same statement.
- **Timers:** rows with `due_at`; indexed claim; tick/wake via `NOTIFY` optimization only.
- **Workflows:** versioned definitions; run state + append-only history; deterministic replay
  of recorded decisions; activities idempotent with idempotency keys; retry policy with
  backoff; manual disposition for ambiguous external outcomes.
- **Consumers:** analytics projections, search segment builder, customer projections,
  segmentation dirty users, journeys, delivery, integrations. Each has an explicit guarantee
  (at-least-once + idempotent effect) and lag/freshness metric.

## 8. Search architecture

Workload split (`specifications/search-engine.md`, ADR-010):

| Workload | Strategy |
| --- | --- |
| Transactional entity lookup (profile by id/email hash/phone hash, segment/journey by id) | PostgreSQL B-tree (existing) |
| Profile attribute filtering / directory search | PostgreSQL B-tree + trigram (`pg_trgm`) where justified; promoted customer attributes table |
| Full-text / prefix / fuzzy over names/attributes/event type | Tantivy immutable segments (embedded), only configured fields |
| Historical event exploration / dynamic property filtering | Columnar blocks + promoted properties + zone maps (analytics scans); optional Tantivy segment over configured event fields |
| Segmentation predicates | Planner selects SQL/bitmap/columnar scan; not via Tantivy |

- **Tantivy segments in PostgreSQL:** build immutable tantivy segment files from blocks/log;
  store bytes in `search.segment_blocks` (BYTEA) + manifest; readers load/validate cache
  locally (mmap temp file or memory) and can rebuild from canonical events. Index bytes per
  event measured; no indexing of arbitrary event properties by default; per-tenant indexes
  for isolation; incremental updates via new small segments + compaction merge.
- **Resource limits:** per-query term/memory/time limits; cancellation; fresh index flag.

## 9. Analytics architecture

- **Engine:** embedded **Apache DataFusion** (Rust-native, Arrow streaming, vectorized,
  custom `TableProvider` for PostgreSQL-stored Parquet blocks + PostgreSQL tables, memory
  pools, spill, cancellation) is **provisional/recommended** pending experiment
  `EXP-001`/`ADR-008` against DuckDB (C FFI, embedded, mature). Selection criteria: shared
  Arrow/Parquet representation with storage, projection/predicate pushdown into block reader,
  bounded memory, cancellation, async/streaming, single binary, license Apache-2.0.
- **Data path:** DataFusion reads block bytes from PostgreSQL with projection pushdown
  (only requested columns/row groups via manifest stats) and PG relational tables via SQL;
  hybrid planning across raw event scans, rollups/projections, bitmap indexes and PG-native
  execution. Late materialization; streaming aggregation; spill-to-disk with explicit limits;
  per-query cancel.
- **Rollups/projections:** declarative projection definitions (group keys, time buckets,
  measures); maintained asynchronously via outbox with watermark/live-state metadata;
  rebuildable from blocks; late events upsert affected buckets; retention/erasure propagate.
  Never used for consent, send eligibility or correctness-critical totals.
- **Workloads:** funnels, cohorts, retention, sessionization, behavioral analytics, sequence
  matching, attribution, CLV, time-series aggregation, historical exploration. Initial
  implementations via SQL over DataFusion/PG; specialised operators only with measured need.
- **Decommission:** trigger-maintained `analytics.event_volume_hourly` replaced by a
  projection with explicit freshness; dashboard reads switch behind compatibility adapter.

## 10. Customer identity and state

- Stable internal `CustomerId` (UUIDv7). External identifiers (`external_id`, email/phone
  hashes, anonymous IDs, device IDs) map via `identity.identifiers`; anonymous ID expiry
  policy preserved [V].
- Merge: deterministic canonical selection; records `identity.merge_log`; moves events,
  identifiers, consents, segment memberships (with provenance `segment_identity_moves`),
  and workflow/segment projections; unmerge restores prior identity where supported.
- Incremental customer projections (attributes, last-seen, order stats, feature store) are
  derived, rebuildable; compute on identity event or from blocks; no dual source of truth.
- Consent/suppression remain authoritative append-only-ish tables; latest-state lookup
  indexed; erasure removes/keys-destroys encrypted PII and reports remote actions.

## 11. Segmentation architecture

- Rule AST/JSON contract preserved (nested AND/OR/NOT, attribute predicates, event counts,
  property filters, rolling windows, exact/at-least counts) [V].
- **Planner** (`specifications/segmentation-engine.md`): compile AST to logical plan; choose
  physical strategy per predicate:
  - small/hot candidate sets + attribute predicates → PostgreSQL SQL/indexes;
  - event counts/rolling windows on recent log → PostgreSQL bounded SQL;
  - large historical behavioral/sequence predicates → DataFusion scan of blocks with
    predicate pushdown;
  - repeated predicates/intersections → Roaring bitmap indexes over stable customer IDs
    (per tenant/segment/predicate buckets, materialised incrementally);
  - pre-aggregated counters → incremental projections (with freshness, rebuild).
- Incremental path: ingestion marks dirty users (`segment_dirty_users` equivalent); workers
  evaluate dirty users; time-only changes (window expiry) handled by rotating sweep cursor
  (improve with indexed due-time scheduler if experiment shows need); reconcile full
  evaluations fenced by rule version/epochs; snapshots/static lists preserve provenance and
  identity moves. Preview remains bounded (documented) and side-effect-free.
- Late events: cause re-evaluation of affected window/users (dirty user) not whole rebuild.

## 12. Durable workflows and integration execution

- **Workflows/journeys:** definitions + immutable revisions; runs with state machine, history,
  waiters/timers/signals; deterministic transitions; re-entry rules, frequency caps, quiet
  hours, goal exits, exit-while-waiting; scheduled fan-out via bounded paged snapshots
  (no full-list loads); retries/backoff; fencing. Migrate existing journey tables behind
  runtime primitives; preserve semantics.
- **Integrations/delivery:** outbound side effects through a unified **side-effect ledger**:
  durable intent → claim → attempt with idempotency key → receipt (accepted/processed/failed/
  unknown) → retry only when retryable and not ambiguous. Provider adapters remain in
  `crates/connectors`; connector flows (audience sync, CAPI, partner sync) use the same
  runtime; consent/suppression checked at dispatch; remote reconciliation reported honestly;
  operational dispositions for unknown/DLQ; rate limits per channel/provider.
- **Delivery channels:** email/SMS/push/in-app/webhooks keep existing provider catalogue,
  routing, templates, suppression, callback verification, retryability labels.

## 13. Resource management

- Role-separated connection budgets: `api`, `worker`, `analytics`, `compaction` pools with
  explicit max connections/bytes/semaphores; default all-in-one still bounded.
- Fair scheduling per tenant (weighted round-robin/concurrency cap), global admission for
  heavy analytics/imports/compaction; `statement_timeout`, `idle_in_transaction_timeout`,
  work_mem budgets, query cancellation; bounded claim batches, byte-bounded in-memory queues,
  backpressure signals; decompression/body limits.
- Separate pools do not give physical isolation: document CPU/IO contention; role process
  separation is the scaling/isolation tier.

## 14. Storage lifecycle and economics (summary)

Hot log window → sealed Parquet blocks (warm) → optional cold tier (object storage offload
of old blocks; never mandatory) → retention expiry. Compaction uses size-tiered within a
time window and leveled merges across levels; headroom reserve for peak disk. Erasure rewrites
blocks. Model in `benchmarks/storage-cost-model.md` covers payload, compression, heap/WAL,
blocks, indexes, dedupe, projections, WAL, replicas, backups, compaction headroom; distinguishes
lossless compression vs lossy reduction/sampling/aggregation/retention. Costs per billion
ingested/retained events computed with explicit equations and assumptions.

## 15. Scaling architecture

Progressive modes (ADR-015, `specifications/distributed-execution.md`):

1. **One app + one PostgreSQL** (default, full platform).
2. **Multiple app nodes sharing PostgreSQL** (stateless HTTP; workers use leases/fencing;
   advisory locks for single-writer tasks).
3. **Role-separated processes** (api/worker/compaction/analytics; independent sizing).
4. **Multiple PostgreSQL shards** via **virtual shards** (e.g., 256/1024 logical shards
   assigned to physical databases), tenant/customer partitioning, rendezvous hashing for
   placement, ownership fencing, migration/rebalancing, hot-tenant isolation. Cross-shard
   queries: scatter-gather with partial aggregation only where needed; cross-shard
   transactions avoided (single-shard ownership per tenant).
5. **Optional advanced storage tiers** (read replicas, object storage cold blocks).

Single-instance limits and when sharding is necessary are quantified in
`benchmarks/capacity-model.md` (with explicit assumptions and measured gaps).

## 16. Security, failure, recovery

- **Security model** (`specifications/security-model.md`): authn (session/OIDC/WebAuthn/API
  keys with scopes), authz matrix, tenant isolation, PII classification/vault/erasure,
  secret handling (env keys, one-time secrets), OAuth state single-use + configured public
  URLs, webhook signing/replay windows, compression bomb/body limits, query resource limits,
  audit chain, dependency/license policy (Apache-2.0-compatible), least privilege DB roles.
- **Failure model** (`specifications/failure-model.md`): app crash, PostgreSQL crash,
  network partition, ambiguous commit/side effect, duplicate delivery, partial writes,
  worker crash/expired lease/stale worker, disk/memory exhaustion, corrupted block,
  interrupted compaction/migration, tenant isolation violation, compression bomb, query
  exhaustion, credential leakage; each maps to detection, recovery, invariant preserved.
- **Recovery model:** transactional commits + WAL PITR; manifest crash safety; idempotent
  resumable sagas (erasure, imports, compaction, migration); restore drills; explicit RPO=0
  for acknowledged commits on primary (with synchronous commit) and operator-configured
  replica/backup RPO for disaster; RTO measured per tier in benchmarks.

## 17. Repository architecture (target)

```
crates/
  domain/         pure taxonomy, IDs, rule AST, event model (no IO)
  contracts/      wire types, receipts, problem details, config, cross-language fixtures
  storage/        PostgreSQL repositories + migration runner bindings (no SQL elsewhere)
  formats/        (new) canonical event encoding, Parquet block codec, checksums, schema evolution
  storage-blocks/ (new, or module in storage) block store/manifest/compaction I/O
  engine/         use-cases: ingestion, identity, segments, journeys, delivery, connectors,
                  security, imports, maintenance (workers call these)
  analytics/      (new) DataFusion integration, projection definitions/refresh
  search/         (new) Tantivy segment build/query, segment store integration
  durable/        (new) outbox/task/lease/fencing/timer/idempotency primitives + workflow runtime
  connectors/     provider adapters, OAuth, webhook/channel clients (no storage)
  migrators/      ordered versioned migrations (replaces embedded DDL)
  testkit/        disposable PostgreSQL, fixtures, fault-injection helpers
apps/openengage/  HTTP/Inertia app, CLI, role binaries (serve/worker/compact/etc.)
sdks/             web-js, ios, android, server-rust
experiments/      (isolated, excluded from workspace) benchmark/POC harnesses
```

Dependency direction: domain ← contracts ← storage/formats/durable/analytics/search ← engine ←
app. No SQL outside storage/migrators. Adapters (connectors) stay pure. Avoid premature new
crates: add a crate only when ownership/compile-time isolation is earned; modules inside
existing crates are acceptable initially (see ADR-016).

## 18. Migration architecture

Strangler-fig migration with compatibility adapters (see `migration/`):
freeze behavior with parity tests → introduce traits/dual-read → backfill/dual-run →
cut over per capability behind flags → drain legacy queues → remove legacy code/tables.
Legacy removal requires parity, shadow agreement, exercised rollback and no legacy writers.
No big-bang rewrite; dashboard untouched.
