> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# SRCH-001 — Transactional entity search indexes in PostgreSQL

- **Milestone:** M06
- **Priority:** high
- **Owner role:** search-engineer
- **Status:** completed
- **Dependencies:** CORE-004
- **Referenced ADRs:** ADR-010
- **Referenced specifications:** `docs/engineering/specifications/search-engine.md`
- **Estimated complexity:** M
- **Kind:** implementation; **parallelizable:** true

## Objective
Improve entity lookup/filtering without external search infrastructure.

## Existing components affected
- `storage::dashboard` profile filters, `handlers/profiles.rs` [V]
- identity identifier indexes [V]

## Expected new components
- Entity search improvements in PostgreSQL: promoted customer attributes/trigram where available, index migrations, fallback without extensions

## Scope (what must be built)
- Improve entity lookup/filtering in PG (B-tree/trigram if allowed, promoted attributes).
- Optional extension detection with safe fallback; no external search infrastructure.
- Preserve existing filter API/behavior.

## Explicit non-goals
- No scope beyond the task objective/acceptance criteria; no new mandatory external services (PostgreSQL 18 only); no production behavior change outside this task's flag.

## Required interfaces
- `EntitySearch` repository methods; index DDL via MIG-002

## Data model requirements
- `identity` attribute indexes/table if justified; extension-optional migration branch.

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
- Query result parity vs current; fallback when extension unavailable; index usage/explain checks; no regression on lookups.
- Unit/integration tests on disposable PostgreSQL via `testkit` where DB-backed; failure-injection tests for protocol/crash boundaries; no fabricated benchmark targets (`benchmarks/methodology.md`).

## Acceptance criteria
- Profile/entity filters use indexed columns/trigram where available with fallback
- Query latency measured on representative cardinalities; extension optionality documented
- No new mandatory extension required for default install

## Rollback strategy
Indexes additive (drop index safe); feature flag for new query path.

## Legacy removal requirements (if any)
None.

## Review requirements
- architecture: review invariants, failure/concurrency behavior, parity and rollback evidence.

## Known risks
- R-11 — see [RISK_REGISTER.md](../../RISK_REGISTER.md).

## Blocking questions
- OQ-17 — see [OPEN_QUESTIONS.md](../../OPEN_QUESTIONS.md) for owner/status.

## Evidence / references
- `docs/engineering/specifications/search-engine.md`, `TASK_GRAPH.yaml` SRCH-001, `SYSTEM_INVARIANTS.md`, ADR-010.
- Current repository state verified at HEAD `4606307`; all quantitative claims/decisions remain recommendations for owner approval.
