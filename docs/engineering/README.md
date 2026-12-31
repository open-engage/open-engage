# Open-Engage engineering blueprint

Foundation-first research, architecture and implementation blueprint for the reconstruction
of Open-Engage's infrastructure. This goal is **research and architecture only** — no
production code in this tree was modified, no production schema was changed, and the
generated task graph has not been executed.

**Status of every decision:** recommended for owner review, not owner-approved. See
[`IMPLEMENTATION_HANDOFF.md`](IMPLEMENTATION_HANDOFF.md) for the approval boundary.

## Start here

| Document | Purpose |
| --- | --- |
| [`RESEARCH_MISSION.md`](RESEARCH_MISSION.md) | Scope, execution boundary and methodology of this goal |
| [`EXECUTIVE_SUMMARY.md`](EXECUTIVE_SUMMARY.md) | One-page findings, target architecture and decisions needing approval |
| [`CURRENT_STATE.md`](CURRENT_STATE.md) | Evidence-based map of the repository as found |
| [`PRODUCT_CAPABILITIES.md`](PRODUCT_CAPABILITIES.md) | Inventory of user-facing functionality |
| [`FEATURE_PARITY_MATRIX.md`](FEATURE_PARITY_MATRIX.md) | What must be preserved and how each feature is verified |
| [`TECHNICAL_DEBT.md`](TECHNICAL_DEBT.md) | Debt, bottlenecks, duplication and removal candidates |
| [`ARCHITECTURE.md`](ARCHITECTURE.md) | Canonical target architecture (single authoritative overview) |
| [`SYSTEM_INVARIANTS.md`](SYSTEM_INVARIANTS.md) | Correctness, durability, isolation and security invariants |
| [`TECHNOLOGY_DECISIONS.md`](TECHNOLOGY_DECISIONS.md) | ADR register with status and links |
| [`RISK_REGISTER.md`](RISK_REGISTER.md) | Risks, likelihood/impact and mitigations |
| [`OPEN_QUESTIONS.md`](OPEN_QUESTIONS.md) | Unresolved questions and blockers |
| [`IMPLEMENTATION_HANDOFF.md`](IMPLEMENTATION_HANDOFF.md) | Authoritative entry point for the next engineering goal |
| [`IMPLEMENTATION_STATUS.md`](IMPLEMENTATION_STATUS.md) | Status of the research goal and its quality gates |
| [`IMPLEMENTATION_REPORT.md`](IMPLEMENTATION_REPORT.md) | Final decision report for the project owner |

## Subdirectories

- [`research/`](research/INDEX.md) — primary-source findings per research workstream plus [`sources.yaml`](research/sources.yaml).
- [`specifications/`](specifications/) — implementation-ready subsystem specifications (21 documents).
- [`benchmarks/`](benchmarks/methodology.md) — measurement methodology, historical baseline, experiments, capacity and storage-cost models, limitations.
- [`migration/`](migration/migration-strategy.md) — migration, database/storage/API/dashboard migration, legacy removal and rollback.
- [`implementation/`](implementation/ROADMAP.md) — roadmap, milestones, [`TASK_GRAPH.yaml`](implementation/TASK_GRAPH.yaml), acceptance criteria and test strategy.
- [`adr/`](adr/) — individual architectural decision records (ADR-001…ADR-023).

## Reading order for the implementation swarm

1. [`IMPLEMENTATION_HANDOFF.md`](IMPLEMENTATION_HANDOFF.md)
2. [`ARCHITECTURE.md`](ARCHITECTURE.md) and [`SYSTEM_INVARIANTS.md`](SYSTEM_INVARIANTS.md)
3. The ADRs referenced by the first task you pick up
4. The specification referenced by your task
5. [`implementation/MILESTONES.md`](implementation/MILESTONES.md) and the task document

## Rules that apply across the blueprint

- PostgreSQL 18 (vanilla when possible) is the **only** mandatory infrastructure dependency.
- Rust is the implementation language. Embedded libraries (Apache Arrow/Parquet, DataFusion, Tantivy, Zstandard) are allowed; external services are not mandatory.
- Durability is never traded for benchmark numbers. The durable acknowledgement boundary is a committed PostgreSQL transaction with `synchronous_commit = on` (or the operator's explicit durability setting).
- Every claim in ahead-of-time research is labelled **verified**, **measured**, **calculated**, **modelled** or **assumption**.
- Historical measurements from the archived 2026-12-30 research were **not** re-run in this goal unless stated; they are quoted as *historical measurements requiring reproduction*.

## Relationship to archived documents

Previous engineering research was archived under [`docs/archive/`](../archive/README.md)
after preservation. The one file that remains in its original location,
`docs/specs/02-database-schema.sql`, was originally kept because it was a compile-time
embedded production artifact; MIG-002 removed that embedding and the file remains only as
a legacy design reference until `LEG-004` (the runtime schema is the immutable SQL chain
under `crates/migrators/migrations/`). See the archive README for details.
