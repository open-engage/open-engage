# Research mission

## 1. Mission

Produce an evidence-driven, implementation-ready engineering blueprint for reconstructing the
foundational infrastructure of Open-Engage: a Rust customer engagement platform whose
product features (dashboard, profiles, segments, journeys, delivery, integrations, privacy)
were built faster than the storage, ingestion, analytics, search, segmentation and durable
execution substrate underneath them.

This is **not** a production implementation goal. The output is research, specifications,
ADRs, models and an executable-but-pending task graph. Production code, schemas and API
contracts were not modified.

## 2. Execution boundary observed during this goal

Authorised and used:

- Read and analysed the repository (Rust workspace, dashboard, migrations, tests, config, SDKs, prior docs).
- Ran repository inspection commands and validated the task graph for cycles/missing dependencies.
- Archived superseded engineering research under `docs/archive/` (working tree was clean at HEAD `4606307`; all files tracked in Git).
- Created documentation, ADRs, models, specifications, migration plans and the implementation task graph.
- No isolated experiments were executed against a live PostgreSQL instance in this pass; hardware and a disposable PostgreSQL 18 server were not available in the research session. Where experiments were needed, they are specified as **EXPERIMENT tasks** with acceptance criteria in the task graph, and conclusions that depend on them are labelled **Experiment required**.
- Historical benchmark numbers from the archived 2026-12-30 capacity plan are quoted as *historical measurements requiring reproduction* — never as new results.

Explicitly not done (would require a separate implementation goal):

- No production Rust code, SQL schema, migration or dashboard changes.
- No experimental dependency added to the production workspace.
- No execution of the generated task graph.
- No architecture marked "owner-approved".

## 3. Repository safety

- `git status --porcelain` was empty at start; branch `desxz/melusine`, HEAD `4606307`.
- Archived directories: `docs/plans`, `docs/audit`, `docs/cards`, and `docs/specs` (except `02-database-schema.sql`, which was compile-time embedded at research HEAD `4606307`; MIG-002 later removed that embedding and the file remains only as a legacy design reference until `LEG-004`). See `docs/archive/README.md`.
- Product/operator documentation kept in place: `docs/run-existing-postgres.md`, `docs/backend-consent.md`, `docs/sdk-event-catalog.md`, `docs/sdk-verification.md`, `README.md`.

## 4. Research workstreams

The mission defines 18 workstreams (Agent 00–17). Work was executed as coordinated research
passes over the repository and primary-source literature; findings are consolidated here
rather than duplicated per agent.

| Workstream | Output location |
| --- | --- |
| 00 Chief Architect and Research Director | this file, `ARCHITECTURE.md`, `TECHNOLOGY_DECISIONS.md`, `implementation/TASK_GRAPH.yaml` |
| 01 Repository Archaeologist | `CURRENT_STATE.md`, `TECHNICAL_DEBT.md` |
| 02 Product Capability and Dashboard Investigator | `PRODUCT_CAPABILITIES.md`, `FEATURE_PARITY_MATRIX.md` |
| 03 Independent Infrastructure Research | `research/storage-formats.md`, `research/durable-execution.md` |
| 04 PostgreSQL Internals | `research/postgresql-internals.md` |
| 05 Storage Engine | `research/storage-formats.md`, `research/compression.md`, `specifications/storage-engine.md`, `specifications/storage-format.md` |
| 06 Ingestion and SDK | `research/ingestion-protocols.md`, `specifications/ingestion-engine.md`, `specifications/sdk-protocol.md` |
| 07 Analytical Execution | `research/analytics-engines.md`, `specifications/analytics-engine.md` |
| 08 Search and Indexing | `research/search-engines.md`, `specifications/search-engine.md` |
| 09 Customer Identity and Segmentation | `research/segmentation.md`, `specifications/customer-identity.md`, `specifications/segmentation-engine.md` |
| 10 Durable Execution | `research/durable-execution.md`, `specifications/workflow-engine.md`, `specifications/streaming-engine.md` |
| 11 Storage Economics and Lifecycle | `research/storage-economics.md`, `benchmarks/capacity-model.md`, `benchmarks/storage-cost-model.md`, `specifications/retention.md`, `specifications/compaction.md`, `specifications/customer-erasure.md` |
| 12 Distributed Systems and Resource Management | `research/distributed-systems.md`, `specifications/distributed-execution.md`, `specifications/resource-management.md` |
| 13 Performance Research | `benchmarks/methodology.md`, `benchmarks/baseline.md`, `benchmarks/experimental-results.md`, `benchmarks/limitations.md` |
| 14 Reliability and Security | `specifications/failure-model.md`, `specifications/security-model.md`, `specifications/consistency-model.md`, `SYSTEM_INVARIANTS.md` |
| 15 Repository Architecture and Migration | `specifications/observability.md`, `migration/*` |
| 16 Independent Architecture Review | `TECHNICAL_DEBT.md` (simplicity findings), `RISK_REGISTER.md`, ADR rejected alternatives |
| 17 Blueprint and Task Graph | `implementation/*` |

## 5. Methodology

For each architectural decision: identify the problem from repository evidence; state
correctness requirements; consult mature implementations via primary sources; list credible
alternatives; evaluate operational, storage and performance consequences; run or specify an
experiment where evidence is insufficient; record the decision in an ADR with status and
uncertainty; translate it into implementation requirements and tasks.

Primary sources are recorded in `research/sources.yaml` with URL, version/commit reference
where known, research date (2026-12-31), and applicability notes. External content was
treated as untrusted research data.

## 6. Evidence labels used throughout

| Label | Meaning |
| --- | --- |
| **Verified** | Directly observed in repository source, schema, tests or config at HEAD `4606307` |
| **Measured (historical)** | A number recorded in the archived research/benchmarks; not re-run in this goal |
| **Measured (this goal)** | A number produced by a harness executed during this goal (none beyond static repository counts) |
| **Calculated** | Derived with an explicit formula from measured/verified inputs |
| **Modelled** | Derived from stated assumptions; sensitivity noted |
| **Assumption** | Stated input not yet validated |
| **Unresolved** | Requires an experiment or owner decision; tracked in `OPEN_QUESTIONS.md` |

## 7. Quality gates

See `IMPLEMENTATION_STATUS.md` for the gate-by-gate result. Genuine gaps are named there
rather than waived silently: no live-database experiments were executed, no new benchmarks
were measured, and owner approval is by design outstanding.
