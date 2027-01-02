> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# BASE-001 — Establish reproducible baseline environment and record current baseline

- **Milestone:** M00
- **Priority:** critical
- **Owner role:** performance-engineer
- **Status:** completed (2026-12-31; disposable PG18 baseline, all three harnesses run, historical numbers classified — see [BASE-001 evidence](../../evidence/BASE-001.md))
- **Dependencies:** none
- **Referenced ADRs:** ADR-021, ADR-022
- **Referenced specifications:** `docs/engineering/benchmarks/methodology.md`
- **Estimated complexity:** S
- **Kind:** baseline; **parallelizable:** true

## Objective
Freeze a reproducible measurement environment before any production change.

## Existing components affected
- `bench/v0.1/` (smoke.sh, seed.sql)
- `bench/scale/README.md` + `crates/engine/examples/engagement_scale.rs`
- `bench/sdk-pipeline/` + `apps/openengage/tests/sdk_pipeline.rs`
- `.github/workflows/quality.yml`
- `docs/archive/engineering-research/plans/2026-12-30-postgres-capacity.md` (historical [H])

## Expected new components
- Artifact layout under `benchmarks/results/<task>/<run-id>/` (source, config, dataset manifest, raw results, summary, environment)
- Reproducible disposable PostgreSQL 18 environment procedure/script
- Baseline summary recording environment, commit, commands, historical-vs-reproduced status

## Scope (what must be built)
- Provision disposable PostgreSQL 18; record hardware, OS, PG settings (`shared_buffers`, `work_mem`, `synchronous_commit`, `fsync`, `max_connections`), commit `4606307`.
- Run `bench/v0.1`, `bench/sdk-pipeline`, scale harness against disposable DBs via `testkit`; store raw artifacts.
- Classify every historical 2026-12-30 number as reproduced / unreproduced with environment delta [H]; never fabricate.

## Explicit non-goals
- No scope beyond the task objective/acceptance criteria; no new mandatory external services (PostgreSQL 18 only); no production behavior change outside this task's flag.

## Required interfaces
- Interfaces are defined by the referenced specification; expose only the minimum typed API used by listed callers; no SQL outside `storage`/`migrators`.

## Data model requirements
- No new durable schema (or additive schema per referenced specification/migration chain); preserve existing tables/contracts during dual-run.

## Correctness invariants
- Behavior preservation via frozen fixtures/oracle; measurements labelled; no fabricated numbers.

## Implementation requirements
- Follow TDD: failing tests first for each behavior/invariant, then implementation; no production code without a failing test.
- Follow repository architecture (ADR-016): pure domain/contracts, SQL only in storage/migrators, role-selectable processes; preserve dashboard/wire contracts.
- Use the existing framework/modules/patterns before adding abstractions; new crates only with earned isolation per ADR-016.
- No new mandatory external dependency; embedded libs allowed (experiment-gated where specified).

## Error handling requirements
- Errors are typed and surfaced (INV-R4); never silently ignore failures, substitute empty results, or report uncommitted success. Retryability is explicit; validation bounds failures use stable problem codes.

## Concurrency requirements
- No shared mutable state introduced beyond existing runtime; tests deterministic on disposable PostgreSQL (`testkit`).

## Resource constraints
- Chunk/claim/query sizes bounded and configurable; no unbounded in-memory collection; per-role pool/queue/memory budgets respected (INV-R1, `specifications/resource-management.md`).

## Security requirements
- No production data/secrets used; disposable local databases only; artifacts contain no PII/secrets.

## Migration requirements
No production schema/code migration in this task; outputs are documentation/harness isolated from production.

## Observability requirements
Publish environment, commands, raw artifacts and summary under `benchmarks/results/`; record limitations.

## Test requirements
- Environment script succeeds from clean host; all three harnesses run and publish artifacts.
- Historical numbers either match within stated tolerance or marked unreproduced with delta.
- Unit/integration tests on disposable PostgreSQL via `testkit` where DB-backed; failure-injection tests for protocol/crash boundaries; no fabricated benchmark targets (`benchmarks/methodology.md`).

## Acceptance criteria
- Disposable PostgreSQL 18 baseline environment documented (hardware, config, commit)
- Existing harnesses (bench/v0.1, bench/scale, sdk-pipeline) run and raw results/artifacts are stored
- Historical 2026-12-30 numbers are either reproduced or explicitly marked unreproduced

## Rollback strategy
Measurements are additive; no production changes. Delete/replace artifacts under `benchmarks/results/` only.

## Legacy removal requirements (if any)
None.

## Review requirements
- reliability: review invariants, failure/concurrency behavior, parity and rollback evidence.
- architecture: review invariants, failure/concurrency behavior, parity and rollback evidence.

## Known risks
- R-19 — see [RISK_REGISTER.md](../../RISK_REGISTER.md).
- R-24 — see [RISK_REGISTER.md](../../RISK_REGISTER.md).

## Blocking questions

- Resolved/deferred 2026-12-31: OQ-03 — deferred to BASE-001/PERF-001 measurement; provisional targets, OQ-11 — synchronous_commit=on default accepted; no relaxed durability by default. See [OWNER_APPROVAL.md](../../OWNER_APPROVAL.md).


## Evidence / references
- `docs/engineering/benchmarks/methodology.md`, `TASK_GRAPH.yaml` BASE-001, `SYSTEM_INVARIANTS.md`, ADR-021, ADR-022.
- Current repository state verified at HEAD `4606307`; all quantitative claims/decisions remain recommendations for owner approval.
- BASE-001 run artifacts: benchmarks/results/BASE-001/20261231T094230Z/README.md (historical artifact or harness removed; not current evidence) (measured at repository HEAD `9887bf8`, product code identical to `4606307`).

## Completion evidence

- Environment: disposable PostgreSQL 18.7 procedure/script committed under `bench/postgres18/` (`disposable.sh`, `psql.sh`, `test.sh`, `README.md`); hardware/OS/PG settings/commit recorded in environment.txt (historical artifact or harness removed; not current evidence) and [`docs/engineering/evidence/BASE-001.md`](../../evidence/BASE-001.md).
- Harnesses: `bench/v0.1` (5 runs), `bench/sdk-pipeline` baseline + `--ignored` live suite, and `bench/scale` release (smoke, 5 short runs, configured 1M run) ran against fresh disposable `TestDb` databases; raw logs, JSONL, config, fixture manifest and summary stored under `benchmarks/results/BASE-001/20261231T094230Z/`.
- Historical 2026-12-30 numbers classified in baseline.md §7 (historical artifact or harness removed; not current evidence): 25 reproduced within ±30%, 8 unreproduced with deltas (4 absent historical "before" code-state numbers, 2 read p95 outliers, 2 reporting numbers with no committed harness/fixture); no fabricated numbers.
- Verification: workspace tests 570 passed / 0 failed / 2 ignored; Clippy exit 0; dependency checks/testkit lifecycle passed; `cargo fmt --check` pre-existing drift (12 diffs in `crates/storage` under rustfmt 1.11.0) documented, no source reformatted; dashboard npm checks skipped (`node_modules` absent). No production behavior, schema, tests or dependencies changed.
- Task graph status updated to `completed`; full evidence and review status in [BASE-001 evidence](../../evidence/BASE-001.md).
