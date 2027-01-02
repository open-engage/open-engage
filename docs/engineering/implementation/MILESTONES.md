> **Historical engineering record:** This document preserves earlier planning, test commands and results. Removed integration, database, end-to-end, contract, OpenAPI-test, fault-injection, load and benchmark checks are not current gates or current-tree evidence. Follow root `AGENTS.md` and `implementation/TEST_STRATEGY.md` for current validation.

# Implementation milestones

Each milestone: entry conditions, required tasks, dependencies, deliverables, integration
requirements, validation requirements, acceptance gates, exit conditions. Task IDs are in
[`TASK_GRAPH.yaml`](TASK_GRAPH.yaml). All tasks are `pending`.

## M00 — Repository safety, reproducible baseline and parity harness

- **Entry:** research blueprint approved; implementation goal activated; clean working tree.
- **Required tasks:** BASE-001, BASE-002.
- **Dependencies:** none.
- **Deliverables:** recorded baseline environment/hardware/PG config; raw baseline artifacts;
  parity corpus + oracle harness; extended wire contract fixtures.
- **Integration:** baseline harnesses (`bench/v0.1`, `bench/sdk-pipeline`, `bench/scale`) run
  on disposable PostgreSQL 18; historical numbers reproduced or labelled unreproduced.
- **Validation:** `scripts/check-quality.sh required` passes; corpus covers all rule nodes,
  identity merges, late events, snapshots/static lists, consent, delivery states.
- **Acceptance gate:** baseline artifacts exist and oracle harness is deterministic.
- **Exit:** BASE-001, BASE-002 completed; no production behaviour changed.

## M01 — Decisions, canonical contracts, migration foundation and experiments

- **Entry:** M00 exit; owner available for GOV-001 decisions.
- **Required tasks:** CORE-001, GOV-001, MIG-002, CORE-004, EXP-001..EXP-008.
- **Dependencies:** BASE-001, CORE-001 (for FMT/SEG).
- **Deliverables:** canonical EventEnvelope + rule AST contracts; owner decisions on OQ-01/
  02/03/09/11 recorded (or explicitly deferred with defaults); single versioned migration
  chain with parity test; storage traits/crate seams; experiment reports with raw results
  and ADR status updates.
- **Integration:** `migrate` works on fresh DB and upgraded populated DB; no schema drift.
- **Validation:** contract round-trip/property tests; migration fresh-vs-upgrade parity;
  experiments follow `benchmarks/methodology.md` and publish limitations.
- **Acceptance gate:** ADR-008/004/011/010 updated from experiment evidence; OQ-01 decided;
  all M01 experiment reports merged.
- **Exit:** CORE-001, GOV-001, MIG-002, CORE-004, EXP-001..008 completed.

## M02 — Canonical event format, Parquet block format and manifest

- **Entry:** M01 contracts and EXP-002/004 evidence available.
- **Required tasks:** FMT-001..FMT-005.
- **Dependencies:** CORE-001, MIG-002, EXP-002.
- **Deliverables:** event encode/decode v1; Parquet block writer/reader with checksums/stats;
  manifest schema/state machine; promoted property columns + reader evolution; hardened
  row-log partition/schema policy.
- **Integration:** format crates used only via traits; existing ingestion still works.
- **Validation:** unit/property round-trips, corruption detection, schema evolution v1→v2,
  manifest crash-point tests.
- **Acceptance gate:** block readable by chosen analytics engine; no panics on malformed
  block; format_version documented.
- **Exit:** FMT-001..005 completed.

## M03 — PostgreSQL durable event storage, compaction and erasure

- **Entry:** M02 complete; STO-001/002 deps complete.
- **Required tasks:** STO-001..STO-008.
- **Dependencies:** FMT-002/003/005, CORE-004, EXP-004, BASE-002.
- **Deliverables:** transactional append API; block store; time-window seal compaction with
  crash recovery; hybrid reader with projection pushdown; verified backfill tool; leveled/
  size-tiered compaction + late re-seal; retention/expiry; block-aware erasure.
- **Integration:** existing ingestion can dual-write/dual-read through adapter; old tables
  untouched until cutover.
- **Validation:** fault injection at every manifest transition; count/checksum parity;
  erasure completeness scan; compaction storm bounds.
- **Acceptance gate:** INV-D2/D3, INV-I3 proven on fixtures; no loss/duplication.
- **Exit:** STO-001..008 completed; backfill dry-run passes on populated DB.

## M04 — Ingestion engine, deduplication and SDK protocol

- **Entry:** STO-001 complete; BASE-002 oracle exists.
- **Required tasks:** ING-001..ING-004, SDK-001.
- **Dependencies:** STO-001, CORE-004, BASE-002.
- **Deliverables:** chunked transactional ingest with fast path + fallback; bounded dedupe;
  admission/quota/decompression limits; receipt v2/v1 compatibility; SDK conformance vectors.
- **Integration:** `POST /v1/*` wire contract preserved; `sdk_pipeline` test passes.
- **Validation:** replay/duplicate/expiry tests; strict schema/quarantine; PII stripping;
  mixed batch; crash before/after commit; SDK tests.
- **Acceptance gate:** INV-D1, INV-C1, INV-C4, INV-R1 proven; baseline wire fixtures match.
- **Exit:** ING-001..004, SDK-001 completed.

## M05 — Durable consumption, resource management and observability

- **Entry:** MIG-002, CORE-004; EXP-007 report.
- **Required tasks:** DUR-001..DUR-005, RES-001, RES-002, OBS-001.
- **Dependencies:** DUR-001, ING-001/003.
- **Deliverables:** outbox/task/lease/fencing/timer primitives; commit-order-safe checkpoint
  protocol; adapters for segment/journey/delivery/connector/import/privacy queues; role
  processes + budgeted pools/queues; fairness/admission/cancellation; observability.
- **Integration:** legacy queues keep working via bridge; role flags default all-in-one.
- **Validation:** concurrent commit-order interleaving tests; stale-worker fencing; fairness
  test; runaway query cancellation; metrics/readiness tests.
- **Acceptance gate:** INV-C2, INV-R2 proven; INV-R1 limits enforced; readiness covers roles.
- **Exit:** M05 tasks completed; legacy queues draining through adapters.

## M06 — Search and indexing

- **Entry:** CORE-004; STO-004; EXP-005.
- **Required tasks:** SRCH-001..SRCH-004.
- **Dependencies:** STO-004, STO-008, CORE-004, EXP-005.
- **Deliverables:** PG entity search indexes; Tantivy segment store/query; segment lifecycle
  (incremental/merge/erasure/rebuild); API integration with limits.
- **Validation:** parity vs legacy filters; rebuild determinism; tenant isolation; erasure
  scan; corruption rebuild.
- **Acceptance gate:** no mandatory extension; configured-field indexing only; index bytes
  measured.
- **Exit:** SRCH-001..004 completed (SRCH-002/003 may be descoped if EXP-005 rejects Tantivy,
  recorded via ADR-010 update).

## M07 — Analytical execution and projections

- **Entry:** STO-004; EXP-001 report.
- **Required tasks:** ANA-001..ANA-005.
- **Dependencies:** DUR-001, STO-004, EXP-001, RES-002.
- **Deliverables:** engine trait + DataFusion TableProvider (or DuckDB if EXP-001 says so);
  projection framework; trigger rollup replacement; dashboard/usage migration; query limits.
- **Validation:** pushdown/pruning assertions; projection correctness/late events/rebuild;
  golden parity for dashboard endpoints; cancellation/memory limits.
- **Acceptance gate:** INV-R1; ANA-003 removes trigger without count drift; ANA-004 parity.
- **Exit:** ANA-001..005 completed.

## M08 — Customer identity and segmentation

- **Entry:** CORE-001, BASE-002, ANA-001, DUR-003.
- **Required tasks:** ID-001, SEG-001..SEG-006.
- **Dependencies:** SEG-001, ID-001, EXP-006, ANA-001, DUR-003.
- **Deliverables:** identity core refactor; planner with SQL/columnar/(experiment-gated
  bitmap) strategies; incremental dirty-user + improved scheduler; snapshot/static parity;
  compatibility cutover.
- **Validation:** differential oracle matches legacy across corpus; late events/merges;
  freshness measured; dashboard rule-builder E2E.
- **Acceptance gate:** zero unexplained divergence; preview side-effect-free; flags support
  rollback.
- **Exit:** ID-001, SEG-001..006 completed.

## M09 — Durable workflows and integration execution

- **Entry:** DUR-001/002; DUR-004/005.
- **Required tasks:** WF-002 (customer Journeys), INT-001..004. WF-001 is retained as historical prototype evidence, not an active release task.
- **Dependencies:** DUR-001/002/004/005.
- **Deliverables:** customer Journey execution on PostgreSQL durable tasks; side-effect
  ledger; delivery and connector/webhook integration; provider idempotency matrix. The
  separate generic WF-001 runtime prototype is not part of the first-release product.
- **Validation:** Journey transition determinism/crash/lease expiry/versioning; scenario parity;
  ambiguous-ack tests; consent revocation; OAuth state single-use; DLQ scope.
- **Acceptance gate:** INV-C3, INV-C4, INV-C5, INV-I2 proven; legacy queues drain.
- **Exit:** M09 tasks completed.

## M10 — Storage lifecycle

- **Entry:** STO-006/007/008, ANA-002, SRCH-003, RES-001.
- **Required tasks:** LIFE-001..LIFE-004.
- **Dependencies:** STO-006/007/008, RES-001, ANA-002, SRCH-003, EXP-008.
- **Deliverables:** compaction scheduler/headroom; per-data-class retention jobs; end-to-end
  erasure across derived stores; restore drill harness + RPO/RTO.
- **Validation:** rate-limit/pause/resume; retention expiry/headroom; erasure completeness
  property; restore drill with invariants.
- **Acceptance gate:** INV-D3, INV-I3, INV-R3 proven; disk headroom alerting.
- **Exit:** LIFE-001..004 completed.

## M11 — Dashboard and product migration with parity

- **Entry:** Ingestion/segmentation/analytics/integration/Journey/search paths ready.
- **Required tasks:** PROD-001..PROD-003.
- **Dependencies:** ING-004, SEG-006, ANA-004, INT-004, WF-002, SRCH-004, ID-001, LIFE-003.
- **Deliverables:** API compatibility adapters; dashboard verification; full feature parity
  acceptance evidence.
- **Validation:** contract fixtures, dashboard unit/type/build tests, E2E flows, populated-DB
  upgrade rehearsal.
- **Acceptance gate:** all `FEATURE_PARITY_MATRIX.md` F1–F16 tests pass; no visual redesign.
- **Exit:** PROD-001..003 completed.

## M12 — Legacy elimination

- **Entry:** M11 exit; queues drained; shadow agreement; rollback exercised.
- **Required tasks:** LEG-001..LEG-004.
- **Dependencies:** PROD-003, ANA-003, WF-002, INT-003, SEG-006, MIG-002, STO-005.
- **Deliverables:** old row read paths/trigger rollup removed; legacy queues/workers removed;
  legacy evaluator removed; embedded DDL bridge/obsolete tables removed.
- **Validation:** no references remain; fresh-vs-upgraded schema parity; parity suites still
  pass on new path.
- **Acceptance gate:** removal preconditions documented in `migration/legacy-removal.md` met.
- **Exit:** LEG-001..004 completed.

## M13 — Performance optimization and scaling validation

- **Entry:** PROD-003, ING-001, ANA-004, RES-001.
- **Required tasks:** PERF-001/002, SCALE-001.
- **Dependencies:** PERF-001 for PERF-002/SCALE-001.
- **Deliverables:** measured end-to-end capacity report; targeted optimizations with
  before/after; virtual-shard routing/ownership prototype + threshold.
- **Validation:** release-build mixed workloads through HTTP; raw results published;
  regression benchmarks in CI subset.
- **Acceptance gate:** capacity model updated with measured points; no durability regression.
- **Exit:** PERF-001/002, SCALE-001 completed.

## M14 — Adversarial reliability and security validation

- **Entry:** STO-003, DUR-001, LIFE-002, PROD-001, LIFE-003.
- **Required tasks:** REL-001, SEC-001.
- **Dependencies:** STO-003, DUR-001, LIFE-002, PROD-001, LIFE-003.
- **Deliverables:** fault-injection suite; security validation report/fixes.
- **Validation:** failure-model scenarios automated; authz matrix; OAuth; erasure/PII scan;
  compression bomb; audit verify.
- **Acceptance gate:** no open critical findings; invariants proven.
- **Exit:** REL-001, SEC-001 completed.

## M15 — Operational readiness and final acceptance

- **Entry:** M13/M14 complete, OBS-001/LIFE-004.
- **Required tasks:** OPS-001, ACC-001.
- **Dependencies:** OBS-001, LIFE-004, REL-001, SEC-001, PERF-002, SCALE-001, LEG-004.
- **Deliverables:** runbooks, SLOs/alerts, drills, operator docs, acceptance sign-off.
- **Validation:** upgrade/rollback/restore drills on populated DB; alert thresholds validated.
- **Acceptance gate:** owner sign-off; all milestone gates evidenced.
- **Exit:** ACC-001 completed.
