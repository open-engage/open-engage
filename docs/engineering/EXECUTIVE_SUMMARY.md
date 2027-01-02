# Executive summary

Goal: research, architecture and an implementation-ready blueprint for reconstructing
Open-Engage's infrastructure. **No production code, schema or dashboard was modified, and
no task in the graph has been executed.** Every decision is recommended for owner review.

> This is the historical research snapshot at HEAD `4606307`, not a current release
> inventory. The customer-facing Journeys API, dashboard and PostgreSQL-backed journey
> worker are active. The separate generic WF-001 `WorkflowRuntime` prototype is not shipped;
> see the current [Journey execution specification](specifications/workflow-engine.md).

## 1. What the repository is today (verified at HEAD `4606307`)

- A single Rust application (in-tree Laravel-style framework + axum + Inertia/React dashboard)
  with PostgreSQL 18 as the only external service; seven in-process worker ticks (segments,
  journeys, delivery, privacy, imports, connectors, partition maintenance) run in the same
  process and share one 20-connection pool.
- Events are stored row-per-event in daily RANGE partitions with JSONB payloads (≤32 KB),
  two B-tree indexes, a 24-hour dedupe table, and an hourly rollup maintained by
  **statement-level triggers inside every ingest transaction**.
- Identity is rich (profiles, identifiers, devices, merges, consent, encrypted PII vault
  with key destruction, deletion saga); segments use a JSONB rule language evaluated from
  PostgreSQL rows; journeys and delivery implement durable patterns (leases, outbox-like
  signals, idempotency, sagas) separately per subsystem.
- Dashboard has substantial product functionality (16 capability areas: overview, profiles,
  segment builder, snapshots/static lists, journeys, delivery/channels, templates, webhooks,
  integrations/marketplace, imports, privacy/erasure, governance/SSO/audit, usage, exports,
  SDKs, `/v1` API). It must be preserved.
- Schema is **single-organization per deployment** (no tenant column); two schema migration
  paths exist (a 2,769-line DDL file embedded at compile time + framework migrations +
  hand-written readiness probes).

## 2. Main architectural problems

1. **Storage cannot scale economically or to high throughput**: heap+JSONB+indexes grow
   ≈2× raw payload (historical synthetic ≈1,124 B/event) before WAL/replicas/backups;
   analytical scans read JSONB rows; no columnar format.
2. **Trigger-maintained rollup** adds per-event write amplification, a hot-row bottleneck
   and couples ingest latency to analytics.
3. **No analytical/search/segmentation execution substrate**: no Arrow/Parquet/DataFusion,
   no search index, no bitmap indexes, no projection framework; all queries are SQL over
   rows/JSONB.
4. **Durable execution is fragmented**: six bespoke queues/lease protocols with different
   semantics; commit-order safety, fencing and idempotency policies are re-derived per
   subsystem.
5. **No workload isolation**: all workers + API share one pool and process; analytics,
   imports and compaction can starve ingest; no per-tenant fairness.
6. **Migration/schema drift risk** and **deployment-scoped tenancy** limit safe evolution
   and hosted/sharded options.
7. **No compaction/storage lifecycle abstraction**: retention, erasure and format evolution
   are not first-class across derived representations.

## 3. Recommended target architecture

- **PostgreSQL 18 is the sole mandatory durable substrate**; optional tiers never hidden.
- **Hybrid event store**: partitioned durable row log (hot, acknowledgement target) →
  immutable **Parquet blocks in `BYTEA`** with row-group statistics, Zstd, promoted property
  columns, checksums and a **crash-safe manifest**; time-window + size-tiered/leveled
  compaction; late events re-seal a window into a new generation.
- **One canonical event envelope** (UUIDv7 event id, occurred/received time, type, subject,
  message id, schema/format version, canonical JSON properties ≤32 KB, source, ingest seq)
  with server-owned identity fields; derived search/projections/rollups rebuildable.
- **Ingestion**: HTTPS JSON batch (gzip/zstd), bounded chunked transactions, existing fast
  path + fallback, receipt v2 + v1 fallback; bounded 24 h dedupe (configurable) with explicit
  non-guarantees; PostgreSQL commit is the durable acknowledgement boundary; admission/quota/
  decompression limits.
- **Durable runtime**: transactional outbox + task queue with leases/fencing/timers +
  commit-order-safe checkpoints (row-state claims for queues; snapshot-horizon watermark for
  ordered streams — never bare sequence cursors); customer Journeys execute on these
  PostgreSQL primitives; the unified side-effect ledger uses idempotency keys and keeps
  ambiguous outcomes visible for manual review.
- **Analytics**: embedded **DataFusion** over Parquet blocks + PostgreSQL tables (custom
  TableProvider, pushdown, memory pools, cancellation) — **experiment-gated vs DuckDB**.
  Declarative rebuildable projections replace trigger rollups.
- **Search**: transactional entity search stays in PostgreSQL; event/full-text search via
  columnar scans plus configured **Tantivy** segments stored in PostgreSQL (rebuildable,
  tenant-isolated, no indexing of all properties).
- **Segmentation**: preserved rule AST → planner choosing PostgreSQL SQL, columnar
  DataFusion scans, experiment-gated Roaring bitmaps, or projections; incremental dirty-user
  evaluation and fenced reconcile.
- **Scaling**: single process/all-in-one default → multiple app nodes → role-selectable
  processes → virtual shards (256/1024) with rendezvous placement/fencing → optional cold
  storage/replicas; no distributed transactions, no microservices by default.
- **Repository**: modular monolith; new crates for formats/analytics/search/durable; SQL only
  in storage/migrators; dashboard untouched behind compatibility adapters.

## 4. Selected and rejected technologies

- **Selected/recommended:** Rust, PostgreSQL 18 (vanilla default), Apache Parquet + Arrow,
  Zstandard, DataFusion (provisional), Tantivy (configured fields, experiment-gated),
  Roaring bitmaps (experiment-gated), embedded in-process runtime, SQLx, existing framework.
- **Rejected as mandatory:** Kafka/Redpanda, Redis/RabbitMQ/NATS, Elasticsearch/OpenSearch/
  Quickwit service, ClickHouse, MongoDB/Cassandra/Scylla, Temporal Server, mandatory object
  storage, microservices, row-per-event-only at scale, global exactly-once, trigger-only
  rollups, indexing every property, bare sequence consumer offsets.

## 5. Evidence and experiments

- **Verified:** repository shape, tables, routes, workers, limits, tests, migration paths,
  single-org schema.
- **Historical measurements (not re-run):** ~8,876 events/s synthetic short-batch engine
  throughput vs ~452 before (5-run median on an Apple M1/Docker/PG18.7); 1M synthetic events
  in ~8,415 events/s engine time; DB growth ≈1,124 B/event; read latencies (timeline 0.76/
  1.18 ms; profile directory 22/27 ms; aggregate SQL 508/635 ms); overview reporting 327 ms
  vs 1,043 ms.
- **Not measured in this goal:** no new benchmarks, no WAL/block/searh/bitmap/DataFusion
  results, no restore drill. Eight experiments (EXP-001..008) are specified with acceptance
  criteria and gate the uncertain defaults.

## 6. Economics and scaling summary

Using the 1M events/s × 512 B reference (16.15 PB/year raw), the blueprint models explicit
equations for log, blocks, indexes, projections, WAL, replicas, backups and compaction
headroom at 1/7/30/90/365-day retention, with sensitivity for compression ratio (3×/5×/10×)
and amplification (1.5×/2.5×/4×). Single-instance PostgreSQL has a realistic write envelope
that must be measured; sharding via virtual shards is the designed next step, and optional
object storage is only justified when modelled cold-block savings exceed operational cost.
No single-instance performance is promised for 1M/s.

## 7. Migration and preservation

Strangler-fig: freeze parity corpus/oracle (M00) → decisions/contracts/migrations/experiments
(M01) → formats and hybrid storage with backfill verification (M02–M03) → ingestion/SDK
(M04) → durable runtime/resource management/observability (M05) → search/analytics/identity/
segmentation (M06–M08) → workflows/integrations (M09) → lifecycle/erasure/recovery (M10) →
dashboard/product parity (M11) → legacy removal (M12) → performance/scaling (M13) →
reliability/security (M14) → operational readiness/acceptance (M15).

Dashboard remains unchanged; API contracts preserved through adapters; legacy removal only
after parity, shadow agreement, drained queues and exercised rollback.

## 8. Blueprint deliverables

- 14 top-level documents (this summary, current state, capabilities, parity matrix, debt,
  architecture, invariants, decision register, risk register, open questions, handoff,
  status, report, mission).
- 23 ADRs (`adr/ADR-001..023`).
- 21 implementation specifications (`specifications/`).
- 12 research documents + primary-source `sources.yaml`.
- 6 benchmark/economic documents; 7 migration documents; 4 implementation planning docs.
- **80 pending tasks** in `implementation/TASK_GRAPH.yaml` (validated: no missing deps, no
  cycles, max depth 17) with per-task specs `implementation/tasks/<ID>.md`, including 8
  experiments and 1 owner decision gate.

## 9. Critical path and parallel opportunities

Critical path (17 tasks deep): `BASE-001 → BASE-002 → CORE-001 → FMT-001 → FMT-002 →
FMT-003 → STO-002 → STO-003 → STO-004 → ANA-001 → SEG-002 → SEG-006 → PROD-001 → PROD-002 →
PROD-003 → LEG-* → ACC-001`. Parallel early: all experiments, MIG-002, ingestion (after
STO-001), durable runtime, search entity indexes, identity core, segmentation planner.

## 10. Decisions needing owner approval / unresolved

1. **OQ-01 multi-tenant scope** (blocking, ADR-019).
2. Retention defaults (OQ-02), target throughput tiers/hardware envelope (OQ-03), dedupe
   window acceptance (OQ-09), durability settings (OQ-11).
3. Experiment-gated choices: DataFusion vs DuckDB (OQ-04), block/compression parameters
   (OQ-05), column chunks (OQ-06), search index fields/Tantivy (OQ-07), bitmaps (OQ-08).
4. Optional cold storage (OQ-10), sharding threshold (OQ-12), legacy data horizon (OQ-13),
   API compatibility window (OQ-14), provider capability matrix (OQ-15), packaging (OQ-16),
   extensions (OQ-17), erasure SLA/backups (OQ-18), audit/ledger retention (OQ-19),
   rollup history (OQ-20).

**Research completion status:** blueprint produced and validated against repository and
quality gates; live-database experiments and new benchmarks were not executed and are
explicitly specified as required experiments. The next goal must not begin production
implementation until the owner approves this architecture and the blocking decisions.
