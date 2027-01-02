> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# SRCH-003 — Search segment lifecycle: incremental updates, merge, erasure, rebuild

- **Milestone:** M06
- **Priority:** medium
- **Owner role:** search-engineer
- **Status:** pending (not started; research goal does not execute tasks)
- **Dependencies:** SRCH-002, STO-008
- **Referenced ADRs:** ADR-010, ADR-018
- **Referenced specifications:** `docs/engineering/specifications/search-engine.md`
- **Estimated complexity:** L
- **Kind:** implementation; **parallelizable:** true

## Objective
Make search indexes durable, fresh and privacy-correct.

## Existing components affected
- SRCH-002 builder, STO-002 block store, `search-engine.md`

## Expected new components
- Durable Tantivy segment storage in PG (`search.segment_blocks` + manifest), incremental small segments + merge compaction, privacy/erasure hooks

## Scope (what must be built)
- Persist immutable search segments in `BYTEA` with checksum/manifest and local cache.
- Incremental updates via new segments + merge; freshness metadata.
- Erasure-aware filtering/rewrite; rebuild from canonical events.

## Explicit non-goals
- No scope beyond the task objective/acceptance criteria; no new mandatory external services (PostgreSQL 18 only); no production behavior change outside this task's flag.

## Required interfaces
- `SearchSegmentStore::store/visible/load`, `SearchCompactor`

## Data model requirements
- `search.segment_*` tables via migration chain; manifest visibility/checksum.

## Correctness invariants
- INV-D3 derived representation rebuildable without affecting canonical source; checksum/freshness loud; erasure propagation (INV-I3); bounds.

## Implementation requirements
- Follow TDD: failing tests first for each behavior/invariant, then implementation; no production code without a failing test.
- Follow repository architecture (ADR-016): pure domain/contracts, SQL only in storage/migrators, role-selectable processes; preserve dashboard/wire contracts.
- Use the existing framework/modules/patterns before adding abstractions; new crates only with earned isolation per ADR-016.
- No new mandatory external dependency; embedded libs allowed (experiment-gated where specified).

## Error handling requirements
- Errors are typed and surfaced (INV-R4); never silently ignore failures, substitute empty results, or report uncommitted success. Retryability is explicit; validation bounds failures use stable problem codes.

## Concurrency requirements
- Concurrent workers/requests must use PostgreSQL transactions, unique constraints, leasing/fencing where ownership is required; no lost updates or double processing; concurrent tests required.

## Resource constraints
- Chunk/claim/query sizes bounded and configurable; no unbounded in-memory collection; per-role pool/queue/memory budgets respected (INV-R1, `specifications/resource-management.md`).

## Security requirements
- No PII/secrets in logs/errors; parameterized SQL only; server-owned tenant/id fields not payload-overridable; least-privilege DB roles; audit security-relevant changes (INV-I2/I3/I4).

## Migration requirements
- New schema via single versioned migration chain (ADR-017/MIG-002); no embedded DDL; behavior changes introduced behind flags/adapters with legacy path retained until parity.

## Observability requirements
- Emit metrics/spans/logs per `specifications/observability.md` (no PII); expose lag/error/queue health; readiness reflects role health.

## Test requirements
- Segment crash safety; checksum failure loud; incremental+merge; rebuild; erasure removes subject; freshness flag.
- Unit/integration tests on disposable PostgreSQL via `testkit` where DB-backed; failure-injection tests for protocol/crash boundaries; no fabricated benchmark targets (`benchmarks/methodology.md`).

## Acceptance criteria
- New small segments + merge compaction keep index fresh and bounded
- Erasure removes subject data from segments; rebuild path verified
- Corrupt segment detected and rebuilt from canonical data

## Rollback strategy
Derived segments can be dropped/rebuilt; flag disables search serving.

## Legacy removal requirements (if any)
None.

## Review requirements
- architecture: review invariants, failure/concurrency behavior, parity and rollback evidence.
- reliability: review invariants, failure/concurrency behavior, parity and rollback evidence.

## Known risks
- R-16 — see [RISK_REGISTER.md](../../RISK_REGISTER.md).
- R-06 — see [RISK_REGISTER.md](../../RISK_REGISTER.md).

## Blocking questions
- OQ-07 — see [OPEN_QUESTIONS.md](../../OPEN_QUESTIONS.md) for owner/status.
- OQ-18 — see [OPEN_QUESTIONS.md](../../OPEN_QUESTIONS.md) for owner/status.

## Evidence / references
- `docs/engineering/specifications/search-engine.md`, `TASK_GRAPH.yaml` SRCH-003, `SYSTEM_INVARIANTS.md`, ADR-010, ADR-018.
- Current repository state verified at HEAD `4606307`; all quantitative claims/decisions remain recommendations for owner approval.
