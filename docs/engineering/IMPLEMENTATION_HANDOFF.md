# Implementation handoff contract

Authoritative entry point for the next engineering goal. It must be able to start from this
document plus the referenced blueprint files without rereading the full research corpus.

## 1. Mission summary

Reconstruct Open-Engage's foundational infrastructure — event storage, ingestion, durable
consumption, search, analytics, identity/segmentation, workflows/integrations, storage
lifecycle and resource management — on PostgreSQL 18 + Rust only, while preserving all
dashboard/product functionality. The research goal produced architecture, ADRs, specs,
models and a pending task graph. **No production code was modified; the graph is not
executed.**

## 2. Existing product preservation requirements

- Dashboard (Inertia/React), visual identity and interaction patterns stay unchanged; no
  visual redesign.
- Preserve segment rule language (AST/JSON), preview/count semantics, snapshot/static-list
  provenance, freshness honesty.
- Preserve journey semantics (triggers, waits, conditions, splits, goals, exits, re-entry,
  frequency caps, quiet hours, partner sync).
- Preserve delivery/provider catalogue, templates, routing, suppression/consent gating,
  callbacks, retryability labels.
- Preserve integrations/marketplace flows, OAuth, sync ledger and operator states.
- Preserve privacy guarantees (consent source of truth, PII vault, key destruction,
  resumable erasure, audit chain), governance/roles/scopes, imports and exports.
- Preserve `/v1` wire contract: receipt v2 with v1 fallback, problem-details codes, statuses.
- `FEATURE_PARITY_MATRIX.md` F1–F16 acceptance tests are the parity gate.

## 3. Approved-for-review target architecture

Single authoritative overview: [`ARCHITECTURE.md`](ARCHITECTURE.md). Key points:
PostgreSQL 18 sole mandatory dependency; hybrid partitioned row log + immutable Parquet
blocks in `BYTEA` with crash-safe manifest; canonical versioned event envelope; HTTPS JSON
ingestion with bounded chunked transactions and bounded dedupe; transactional outbox +
leases/fencing + commit-order-safe checkpoints; Temporal-inspired PostgreSQL workflow
runtime; unified side-effect ledger; embedded DataFusion analytics (experiment-gated vs
DuckDB); declarative projections; PostgreSQL entity search + configured Tantivy segments in
PostgreSQL; rule-AST segmentation planner (SQL/columnar/bitmap/projections); role-selectable
processes with bounded resource budgets; virtual-shard scaling path; modular-monolith crates
with single versioned migration chain.

## 4. Architectural constraints

- Default install must run with the app + vanilla PostgreSQL 18 only (no Kafka, Redis,
  RabbitMQ, NATS, Elasticsearch/OpenSearch, ClickHouse, MongoDB, Cassandra, ScyllaDB,
  Temporal Server, mandatory object storage, or external coordination).
- Rust-native; embedded libraries allowed; minimal FFI.
- Never acknowledge before the documented durability boundary (PostgreSQL commit under
  configured synchronous durability); never weaken durability for benchmarks.
- Never claim exactly-once without proven boundaries (bounded dedupe; at-least-once external
  side effects with idempotency/manual review).
- Physical storage and total cost are first-class; no measured claim becomes a threshold
  without raw evidence; label Verified/Historical/Measured/Calculated/Modelled/Assumption.
- No production implementation before owner approval of this architecture.

## 5. Selected technologies

Rust (workspace), PostgreSQL 18, SQLx, existing framework/app, Apache Parquet + Arrow,
Zstandard, Apache DataFusion (**provisional; EXP-001**), Tantivy (**EXP-005**), Roaring
bitmaps (**EXP-006**), existing provider adapters/SDKs, OpenTelemetry-compatible telemetry.

## 6. Rejected technologies (as mandatory defaults)

Kafka/Redpanda, Redis/RabbitMQ/NATS, Elasticsearch/OpenSearch/Quickwit service, ClickHouse,
MongoDB/Cassandra/Scylla, Temporal Server, mandatory object storage, microservices,
row-per-event-only at scale, global exactly-once, trigger-only rollups, indexing every
event property, bare sequence consumer offsets. See ADR-023.

## 7. Key ADR references

Register: [`TECHNOLOGY_DECISIONS.md`](TECHNOLOGY_DECISIONS.md); full ADRs in [`adr/`](adr/).
Most load-bearing: ADR-001 (PostgreSQL), ADR-002 (event model), ADR-003/004 (hybrid log +
Parquet blocks), ADR-005/006 (ingestion + bounded dedupe), ADR-007 (durable consumption),
ADR-008 (analytics engine, experiment-gated), ADR-009 (projections), ADR-010 (search),
ADR-011 (segmentation planner), ADR-012 (workflows), ADR-013 (side-effect ledger), ADR-014
(resource roles), ADR-015 (scaling), ADR-017 (migration chain), ADR-018 (lifecycle),
ADR-019 (tenant model — awaiting owner approval), ADR-020 (security), ADR-022 (migration).

## 8. System invariants

[`SYSTEM_INVARIANTS.md`](SYSTEM_INVARIANTS.md): INV-D1 (ack durability), INV-D2 (block
commit atomicity), INV-D3 (no silent loss), INV-C1 (bounded dedupe), INV-C2 (commit-order
safe checkpoints), INV-C3 (external side effects), INV-C4 (consent at dispatch), INV-C5
(workflow determinism), INV-I1 (identity stability), INV-I2 (tenant isolation), INV-I3
(PII/erasure), INV-I4 (audit), INV-R1 (bounds), INV-R2 (fencing), INV-R3 (recoverability),
INV-R4 (loud failures). Non-invariants are listed there too.

## 9. Task graph and milestones

- Graph: [`implementation/TASK_GRAPH.yaml`](implementation/TASK_GRAPH.yaml) — **80 tasks**,
  all `status: pending`; 23 ADR refs; per-task docs in `implementation/tasks/<ID>.md`.
- Milestones: [`implementation/MILESTONES.md`](implementation/MILESTONES.md) M00–M15.
- Roadmap/critical path: [`implementation/ROADMAP.md`](implementation/ROADMAP.md).
- Acceptance criteria: [`implementation/ACCEPTANCE_CRITERIA.md`](implementation/ACCEPTANCE_CRITERIA.md).
- Test strategy: [`implementation/TEST_STRATEGY.md`](implementation/TEST_STRATEGY.md).

Find next executable tasks by `depends_on` all completed + milestone entry conditions met +
blocking questions resolved/accepted. Graph validated: no missing dependencies, no cycles,
max depth 17.

## 10. Milestone ordering

M00 baseline/parity → M01 decisions/contracts/migrations/experiments → M02 formats →
M03 durable storage/compaction/erasure → M04 ingestion/SDK → M05 durable runtime/resources/
observability → M06 search → M07 analytics/projections → M08 identity/segmentation →
M09 workflows/integrations → M10 lifecycle/erasure/recovery → M11 product migration/parity →
M12 legacy elimination → M13 performance/scaling → M14 reliability/security → M15 operational
readiness/acceptance. See `MILESTONES.md` for entry/exit gates.

## 11. Migration requirements

See [`migration/`](migration/migration-strategy.md): strangler-fig, compatibility adapters,
dual-read/shadow, backfill verification, flags, drain-and-remove; database migration chain
(ADR-017), storage backfill, API compatibility, dashboard verification, legacy removal
preconditions, rollback strategy and drills. Populated-installation upgrade rehearsal is
mandatory before cutover.

## 12. Legacy removal requirements

Remove only after parity suite passes, shadow/differential agreement has no unexplained
divergence, in-flight legacy queues are drained/expired, no legacy writers remain enabled,
and the rollback path is exercised. Removal tasks: LEG-001 (row read paths/trigger rollup),
LEG-002 (bespoke queues/workers), LEG-003 (legacy evaluator), LEG-004 (embedded DDL bridge/
obsolete tables). See `migration/legacy-removal.md`.

## 13. Required development workflow

1. Read this handoff, `ARCHITECTURE.md`, `SYSTEM_INVARIANTS.md`, relevant ADRs/spec/task doc.
2. Confirm task `depends_on` complete and blocking questions resolved; do not skip gates.
3. Follow TDD (test first incl. invariant/failure tests); update no unrelated scope.
4. Run required checks before claiming completion; publish raw benchmark artifacts.
5. Update observability/tests/docs touched by the change; record new decisions as ADR
   updates/follow-up tasks rather than silently changing scope.

## 14. Required test commands

```sh
OPENENGAGE_TEST_DATABASE_URL=postgres://... ./scripts/check-quality.sh required
./scripts/check-sdks.sh web      # + android / ios in SDK CI
cargo test --locked -p openengage --test sdk_pipeline -- --ignored
```

New crate/test lanes must be added to CI; only PostgreSQL 18 may be required.

## 15. Required benchmark commands

```sh
# Existing scale harness (disposable admin URL only)
OPENENGAGE_SCALE_INGEST_EVENTS=1000000 OPENENGAGE_SCALE_USERS=10000 \
OPENENGAGE_SCALE_BULK_EVENTS=1000000 \
cargo run --release -p open-engage-engine --example engagement_scale
```

Experiment/capacity harnesses to be created by BASE-001/EXP-* under an isolated
`experiments/` area excluded from production dependencies; publish source, config, dataset
generation and raw results per `benchmarks/methodology.md`.

## 16. Acceptance gates

Global gates AC-G1..G4, durability/correctness AC-D1..D3/AC-C1..C5/AC-I2/AC-I3/AC-R1..R4,
storage AC-S1..S8, ingestion AC-I1..I8, runtime AC-RU1..RU5, subsystem AC-SR1..AC-IN2,
product AC-P1..P5, performance/reliability/security/acceptance AC-PF1..AC-FIN in
[`ACCEPTANCE_CRITERIA.md`](implementation/ACCEPTANCE_CRITERIA.md). Milestone exit gates in
`MILESTONES.md`. No gate may be waived silently.

## 17. Remaining blockers

- Owner approval is **recorded** in [`OWNER_APPROVAL.md`](OWNER_APPROVAL.md) (2026-12-31):
  architecture approved; OQ-01 deployment-scoped default; OQ-02/OQ-09/OQ-11 defaults
  accepted; OQ-03 deferred to measurement.
- Live-database experiments **EXP-001..008** (not yet executed).
- Historical benchmark reproduction (BASE-001) before claiming any performance threshold.
- Open/deferred items OQ-04…OQ-08 (experiment-gated) and OQ-10, OQ-12…OQ-20 remain tracked
  in [`OPEN_QUESTIONS.md`](OPEN_QUESTIONS.md).

## 18. Provisional decisions

- ADR-008 DataFusion (owner-approved provisional direction, EXP-001 gate).
- ADR-004 block size/codec/row-group defaults (EXP-002/004 gate).
- Search Tantivy segments (EXP-005 gate), bitmap segmentation (EXP-006 gate).
- Column-chunk vs whole-block retrieval (EXP-003 gate).
- Blueprint approved 2026-12-31; experiment-gated defaults remain provisional until measured.

## 19. Owner approvals

Recorded 2026-12-31 in [`OWNER_APPROVAL.md`](OWNER_APPROVAL.md): blueprint architecture and
all ADRs approved as implementation contract; OQ-01 deployment-scoped default; OQ-02/OQ-09/
OQ-11 defaults accepted; OQ-03 deferred to measurement. Optional/scope items OQ-10/12/13/
14/16/17/18/19/20 remain open or deferred and are not silently waived.

## 20. Recommended first implementation tasks

Immediately after activation:
1. `BASE-001` (baseline environment + reproduce historical measurements).
2. `GOV-001` (owner decision gate — resolve OQ-01/02/03/09/11).
3. `CORE-001` (canonical event model + contracts) and `BASE-002` (parity corpus/oracle).
4. `MIG-002` (single versioned migration chain) in parallel with `EXP-001`/`EXP-002`/`EXP-004`
   which gate format/analytics choices; then `EXP-003`/`EXP-005`/`EXP-006`/`EXP-007`/`EXP-008`.
Do not start storage/format work until experiments report or defaults are explicitly accepted
as provisional; do not start shared multi-tenant schema work until OQ-01 is decided.
