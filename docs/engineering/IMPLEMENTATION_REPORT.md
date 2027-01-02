> **Historical engineering record:** This document preserves earlier planning, test commands and results. Removed integration, database, end-to-end, contract, OpenAPI-test, fault-injection, load and benchmark checks are not current gates or current-tree evidence. Follow root `AGENTS.md` and `implementation/TEST_STRATEGY.md` for current validation.

# Final research report for the project owner

Date: 2026-12-31 · Branch `desxz/melusine` · HEAD `4606307` · Research goal (no production
implementation). Evidence labels: **V** verified, **H** historical measurement (not re-run),
**C** calculated, **M** modelled, **A** assumption, **U** unresolved.

## 1. Current architectural problems

1. Row-per-event heap + JSONB + B-trees cannot scale economically/throughput-wise; historical
   synthetic growth ≈1,124 B/event [H] vs 512 B payload before WAL/replicas/backups.
2. Trigger-maintained `analytics.event_volume_hourly` adds write amplification and hot-row
   contention inside every ingest transaction [V].
3. No columnar/embedded analytical engine, no search index, no bitmap/projection substrate:
   all reads are SQL over JSONB rows [V].
4. Durable patterns (leases, outboxes, idempotency, sagas) are re-implemented separately
   across six subsystems with divergent semantics [V].
5. One process, one 20-connection pool shared by API + six 1 s worker ticks + partition
   maintenance; no workload/tenant isolation [V].
6. Two schema migration paths + compile-time embedded 2.7k-line DDL + handwritten readiness
   probes create drift risk [V].
7. Deployment-scoped single-organization schema (no tenant key) limits hosted/sharded modes [V].
8. No first-class storage lifecycle (compaction/format evolution/erasure across derived
   representations) [V].

## 2. Most important repository findings

- Rust workspace ~190k source lines across `crates/{domain,contracts,storage,engine,migrators,connectors,testkit}`, `apps/openengage`, `sdks/server-rust`; React/Inertia dashboard ~40k lines; four SDKs; three benchmark harnesses [V].
- Schema: schemas `app, identity, events, segments, journeys, delivery, analytics`; rich privacy
  (PII vault, key destruction, deletion saga), journeys, delivery, connectors/marketplace,
  imports, governance, audit [V].
- 16 product capability areas (F1–F16) documented in `PRODUCT_CAPABILITIES.md`; dashboard
  can stay unchanged behind compatibility adapters [V].
- Excellent test infrastructure (disposable PostgreSQL via testkit, HTTP suites, SDK suites)
  but no fault-injection/property suites and benchmark harnesses not in CI [V].
- Historical performance: ~8,876 events/s synthetic short-batch engine throughput [H],
  1M events ~8,415 events/s engine time, DB growth ≈1,124 B/event [H]; overview reporting
  327 ms vs 1,043 ms [H].

## 3. Recommended target architecture

PostgreSQL 18-only durable substrate; hybrid partitioned row log (hot/ack target) → immutable
Parquet blocks in `BYTEA` + crash-safe manifest + time-window/leveled compaction + late
re-seal; canonical versioned event envelope; HTTPS JSON batch ingestion with bounded chunked
transactions, bounded dedupe, admission/quotas; transactional outbox + lease/fencing tasks +
commit-order-safe checkpoints; PostgreSQL-backed Temporal-inspired workflows; unified
side-effect ledger; embedded DataFusion analytics over blocks/PG tables + declarative
rebuildable projections; PostgreSQL entity search + configured Tantivy segments in PG; rule
AST segmentation planner (SQL/columnar/bitmap/projections); role-selectable processes with
bounded pools/queues/fairness; virtual-shard scaling path; modular monolith crates and a
single versioned migration chain. Full detail: `ARCHITECTURE.md`, 23 ADRs, 21 specs.

## 4. Selected technology stack

Rust, PostgreSQL 18 (vanilla default), SQLx, existing framework/app/dashboard, Apache
Parquet + Arrow, Zstandard, Apache DataFusion (**provisional vs DuckDB, EXP-001**), Tantivy
(**EXP-005**), Roaring bitmaps (**EXP-006**), existing provider adapters and SDKs,
OpenTelemetry-compatible observability.

## 5. Rejected alternatives and reasons

Kafka/Redpanda (mandatory broker), Redis/RabbitMQ/NATS (coordination/queue outside PG),
Elasticsearch/OpenSearch/Quickwit service (external search), ClickHouse (second store/hidden
dependency), MongoDB/Cassandra/Scylla (second database), Temporal Server (external runtime),
mandatory object storage, microservices, row-per-event-only at scale, global exactly-once,
trigger-only rollups, indexing all event properties, bare sequence consumer offsets. Reasons
and reconsideration conditions in ADR-023.

## 6. Measured experimental results

**None produced in this goal.** No live PostgreSQL session/benchmark executed. Eight
experiments are specified with protocols and acceptance: EXP-001 DataFusion vs DuckDB;
EXP-002 Parquet/Arrow/row-log format/compression; EXP-003 whole block vs column chunks;
EXP-004 row vs block WAL/storage/amplification; EXP-005 Tantivy bytes/freshness; EXP-006
bitmap segmentation; EXP-007 commit-order checkpoint concurrency; EXP-008 restore/PITR drill.
Historical numbers [H] are quoted separately and must be reproduced by BASE-001.

## 7. Storage and infrastructure economics

Modelled with explicit equations in `benchmarks/capacity-model.md` and
`benchmarks/storage-cost-model.md` for 1k–multi-million events/s tiers, 1/7/30/90/365-day
retention, 512 B reference payload (1M/s = 86.4B/day, 31.536T/year, 16.15 PB raw/year [C]),
compression 3×/5×/10× and amplification 1.5×/2.5×/4× sensitivity; components include log heap/
TOAST, blocks, B-trees/indexes, dedupe, signals/outbox, projections, search/bitmap indexes,
WAL, replicas, backups, compaction headroom; hot/warm/cold tiers and optional object storage
comparison; lossless compression vs lossy reduction/sampling/aggregation/retention. All
costs are modelled assumptions except cited historical figures.

## 8. Single-instance PostgreSQL limitations

A single instance has a finite write envelope (fsync/commit latency, WAL/IO bandwidth, CPU,
connections/locks); modelled in capacity-model with assumptions and must be measured by
PERF-001. No promise of 1M events/s sustained on one instance. Single instance is the default
for small/medium installs; thresholds trigger sharding (OQ-12).

## 9. Horizontal scaling strategy

Modes: one app+PG → multiple app nodes → role-separated processes → virtual shards
(256/1024 logical, rendezvous placement, ownership fencing, migration/rebalancing, hot-tenant
isolation, cross-shard partial aggregation, no cross-shard transactions) → optional replicas/
cold tiers. Prototype and threshold task: SCALE-001.

## 10. Dashboard preservation strategy

Keep Inertia/React dashboard unchanged; compatibility adapters preserve server props/JSON
envelopes, rule AST, journey vocabulary, provider manifests, loading/empty/error/permission
states; contract-only diffs reviewed; no visual redesign; existing unit/type/build tests plus
page parity/smoke tests. Tasks PROD-001..003.

## 11. Migration strategy

Strangler-fig: freeze parity corpus/oracle (M00) → decisions/contracts/migrations/experiments
(M01) → formats/storage with backfill verification (M02–M03) → ingest/SDK (M04) → durable
runtime/resources/observability (M05) → search/analytics/identity/segmentation (M06–M08) →
workflows/integrations (M09) → lifecycle/recovery (M10) → product migration/parity (M11) →
legacy removal (M12) → performance/scaling (M13) → reliability/security (M14) → readiness/
acceptance (M15). Adapters, shadow/dual-run, flags, drain-and-remove, rollback drills.

## 12. Legacy removal strategy

Ordered tasks LEG-001..004: remove row read paths/trigger rollup; bespoke queues/workers;
legacy segment evaluator; embedded DDL bridge/obsolete tables. Preconditions: parity tests,
shadow agreement, drained/expired queues, no legacy writers, exercised rollback. Details in
`migration/legacy-removal.md`.

## 13. Implementation milestones

M00 baseline/parity; M01 decisions/contracts/migrations/experiments; M02 formats; M03 durable
storage/compaction/erasure; M04 ingestion/SDK; M05 durable runtime/resources/observability;
M06 search; M07 analytics/projections; M08 identity/segmentation; M09 workflows/integrations;
M10 lifecycle/recovery; M11 product migration; M12 legacy elimination; M13 performance/
scaling; M14 reliability/security; M15 readiness/acceptance. Entry/exit gates in
`implementation/MILESTONES.md`.

## 14. Number of implementation tasks

**80 tasks** (all pending) in `implementation/TASK_GRAPH.yaml`, including 8 experiments and
1 owner-decision gate, with per-task specs in `implementation/tasks/<ID>.md`. Validated: no
missing dependencies, no dependency cycles, max dependency depth 17. Estimated complexity:
S/M/L recorded per task; no time estimates (team size unknown).

## 15. Critical path

`BASE-001 → BASE-002 → CORE-001 → FMT-001 → FMT-002 → FMT-003 → STO-002 → STO-003 → STO-004
→ ANA-001 → SEG-002 → SEG-006 → PROD-001 → PROD-002 → PROD-003 → LEG-* → ACC-001`.

## 16. Parallel implementation opportunities

All 8 experiments concurrently; after CORE-001: FMT-001/SEG-001/ID-001/BASE-002; after
DUR-001: DUR-003/004/005/RES-001/ANA-002; after STO-004: SRCH-002/ANA-001/ANA-002/STO-005/006/
007; M04 ingestion alongside M05 runtime; M06/M07/M08 largely parallel; M09 workflow and
integration streams parallel. Detail in `implementation/ROADMAP.md`.

## 17. Major risks

R-01 block format/compression unvalidated; R-02 DataFusion integration cost; R-03 compaction
amplification; R-04 crash-safety bugs; R-05 late-event re-seal storms; R-06 expensive
block-aware erasure; R-07 single-instance bottleneck; R-08 commit-order checkpoint bug;
R-09 ambiguous external side effects; R-10 migration divergence; R-11 dashboard breakage;
R-12 segmentation divergence; R-13 late multi-tenant requirement; R-14 resource exhaustion;
R-15 migration path drift; R-16 Tantivy sizing; R-17 bitmap cost; R-18 scope overwhelm;
R-19 misleading extrapolation; R-20 owner-decision delay; R-21 license; R-22 provider/OAuth
regression; R-23 hidden dependency; R-24 untested restore. Mitigations in `RISK_REGISTER.md`.

## 18. Unresolved questions

OQ-01 tenant scope (blocking); OQ-02 retention defaults; OQ-03 guaranteed tiers/hardware;
OQ-04 DataFusion vs DuckDB; OQ-05 block/codec params; OQ-06 column chunks; OQ-07 search fields/
Tantivy; OQ-08 bitmaps; OQ-09 dedupe window; OQ-10 cold storage; OQ-11 durability settings;
OQ-12 sharding threshold; OQ-13 legacy event horizon; OQ-14 API compatibility window;
OQ-15 provider capability matrix; OQ-16 packaging; OQ-17 extensions; OQ-18 erasure SLA/
backups; OQ-19 audit/ledger retention; OQ-20 rollup history. See `OPEN_QUESTIONS.md`.

## 19. Decisions requiring owner approval

The architecture and all 23 ADRs; OQ-01 tenant model; OQ-02 retention defaults; OQ-03 target
tiers/durability; OQ-09 dedupe window; optional-tier/scope choices (OQ-10/12/13/14/16/17/18/
19/20); experiment gating acceptance (OQ-04/05/06/07/08); activation of separate
implementation goal.

## 20. Research completion status

Blueprint complete and validated against repository evidence and quality gates (see
`IMPLEMENTATION_STATUS.md`). **Critical gaps not waived:** no new experiments/benchmarks or
live-database measurements were executed (specified as EXP-001..008; historical measurements
not reproduced); owner approvals outstanding. Production implementation has **not** begun and
must not begin until explicit approval and activation of the implementation goal.
