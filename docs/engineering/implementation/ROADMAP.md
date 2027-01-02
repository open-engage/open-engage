# Implementation roadmap

Status: planning document. Every task in [`TASK_GRAPH.yaml`](TASK_GRAPH.yaml) is `pending`;
this research goal does not execute the graph. The machine-readable task graph is
authoritative for dependencies, owners and acceptance criteria.

> Historical planning snapshot. Implementation and current first-release dispositions are
> recorded in [`IMPLEMENTATION_STATUS.md`](../IMPLEMENTATION_STATUS.md) and the active
> subsystem specifications.

## 1. How to use the graph

- Find executable work: tasks whose `depends_on` are all `completed` and whose blocking
  questions (`OPEN_QUESTIONS.md`) are resolved or explicitly accepted.
- Do not start a task whose milestone entry conditions are unmet.
- Task specifications: `tasks/<ID>.md`. Acceptance criteria: `ACCEPTANCE_CRITERIA.md` and
  the task's own `acceptance` list.
- Every task remains `pending` until the implementation goal starts. Experiments
  (`EXP-001..008`) must run **before** dependent design defaults are frozen.

## 2. Principles

1. **Freeze behaviour before changing infrastructure** — parity tests and oracle harness first.
2. **Incremental seams, no big-bang** — traits/adapters, dual-read/shadow, feature flags,
   drain legacy queues, remove legacy last (see `migration/migration-strategy.md`).
3. **Experiment before committing uncertain choices** — DataFusion vs DuckDB, block format,
   compression, chunk retrieval, search/bitmap value, checkpoint protocol, restore drill.
4. **Durability and correctness are gates, not optimizations** — never trade for throughput.
5. **Dashboard stays unchanged** — compatibility adapters absorb backend redesign.
6. **Every complexity must pay for itself** — no bitmaps/search/projections/shards without a
   measured bottleneck.

## 3. Milestones (summary)

| Milestone | Name | Required tasks | Exit gate |
| --- | --- | --- | --- |
| M00 | Baseline and parity harness | BASE-001, BASE-002 | Reproducible baseline artifacts + frozen oracle corpus |
| M01 | Decisions, contracts, migration foundation, experiments | CORE-001, GOV-001, MIG-002, CORE-004, EXP-001..008 | Experiments reported; ADR-008/004/011/010 decisions updated; owner decisions on OQ-01/02/03/09/11 recorded or explicitly deferred |
| M02 | Event format, Parquet block format, manifest | FMT-001..005 | Round-trip/property tests; crash-safe manifest; format/versioning frozen |
| M03 | Durable event storage, compaction, erasure | STO-001..008 | Crash/fault tests; backfill verified; block-aware erasure completeness |
| M04 | Ingestion engine, dedupe, SDK protocol | ING-001..004, SDK-001 | Receipt v2/v1 parity; mixed batch/schema/PII/dedupe tests; conformance vectors |
| M05 | Durable consumption, resource management, observability | DUR-001..005, RES-001/002, OBS-001 | Commit-order safety proof; leases/fencing tests; role budgets/fairness; metrics |
| M06 | Search | SRCH-001..004 | Index/segment lifecycle; tenant isolation; parity; limits |
| M07 | Analytics and projections | ANA-001..005 | DataFusion provider pushdown; projection correctness/late events; dashboard parity |
| M08 | Identity and segmentation | ID-001, SEG-001..006 | Differential oracle parity; freshness measured; static/snapshot parity; cutover flags |
| M09 | Customer journeys and integrations | WF-002, INT-001..004 | Journey crash/fencing and parity; side-effect ledger; provider matrix |
| M10 | Storage lifecycle | LIFE-001..004 | Compaction scheduler; retention jobs; end-to-end erasure; restore drill |
| M11 | Product migration | PROD-001..003 | API adapter parity; dashboard unchanged; all F1–F16 acceptance tests pass |
| M12 | Legacy elimination | LEG-001..004 | Drained queues; old events/rollups/evaluator/migration bridge removed; schema parity |
| M13 | Performance and scaling | PERF-001/002, SCALE-001 | End-to-end measured capacity report; optimized bottlenecks; sharding prototype/threshold |
| M14 | Reliability and security validation | REL-001, SEC-001 | Fault-injection suite; authz/OAuth/PII/erasure/limits validation |
| M15 | Operational readiness and acceptance | OPS-001, ACC-001 | Runbooks/SLOs/drills; owner sign-off |

## 4. Critical path

`BASE-001 → BASE-002 → CORE-001 → FMT-001 → FMT-002 → FMT-003 → STO-002 → STO-003 →
STO-004 → ANA-001 → SEG-002 → SEG-006 → PROD-001 → PROD-002 → PROD-003 → LEG-* →
ACC-001` (depth 17; see `TASK_GRAPH.yaml`). Parallelizable early: experiments, MIG-002,
DUR-001, ING-001 (after STO-001), SRCH-001, ID-001, SEG-001.

Note: `GOV-001` (owner decisions) should start immediately in parallel; a delayed OQ-01
decision blocks schema-dependent M01/M02 work for shared multi-tenant mode.

## 5. Parallel execution opportunities

- All 8 experiments in M01 run independently on disposable databases/harness code.
- After `CORE-001`: FMT-001, SEG-001, ID-001, BASE-002 can proceed concurrently.
- After `DUR-001`: DUR-003/004/005, RES-001, ANA-002 run concurrently.
- After `STO-004`: SRCH-002, ANA-001, ANA-002, STO-005/006/007 start.
- M04 ingestion work runs alongside M05 durable runtime once STO-001 exists.
- M06 search, M07 analytics, M08 segmentation can run largely in parallel after storage.
- M09 workflows/integrations run after durable primitives; independent of each other.

## 6. What is NOT in this roadmap

- Production implementation itself (separate goal).
- Rewriting the dashboard or visual redesign.
- Mandatory external services (Kafka, Redis, Elasticsearch, ClickHouse, Temporal server),
  microservices, distributed transactions.
- Promising 1M events/s on one PostgreSQL instance.

## 7. Task counts

80 tasks across M00–M15 (27 foundation/storage, 29 ingestion/durable/search/analytics/
segmentation, 24 workflows/integration/lifecycle/product-migration/legacy/perf/reliability/
acceptance), plus 8 experiments and 1 owner decision gate. Counts are verified by the
generator/validator and by `TASK_GRAPH.yaml`.
