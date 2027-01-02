> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# BASE-002 — Freeze parity test corpus and differential oracle harness

- **Milestone:** M00
- **Priority:** critical
- **Owner role:** qa-engineer
- **Status:** completed (evidence: `docs/engineering/evidence/BASE-002.md`)
- **Dependencies:** BASE-001
- **Referenced ADRs:** ADR-022
- **Referenced specifications:** `docs/engineering/implementation/TEST_STRATEGY.md`
- **Estimated complexity:** M
- **Kind:** test-harness; **parallelizable:** true

## Objective
Make behaviour preservation objectively testable before touching implementations.

## Existing components affected
- `crates/testkit` `TestDb::fresh` disposable databases
- `contracts/fixtures/wire.json`
- Existing integration tests under `apps/openengage/tests/`
- `docs/engineering/FEATURE_PARITY_MATRIX.md` F1-F16

## Expected new components
- Frozen parity fixture corpus (rule AST nodes, identity merges, late events, static lists, snapshots, consent, delivery states)
- Differential oracle harness comparing legacy vs new implementations read-only
- Extended wire contract fixtures per `/v1` endpoint group

## Scope (what must be built)
- Build deterministic fixture corpus covering all rule AST nodes, merges/unmerges, late events, static lists, snapshots, consent/suppression and delivery/provider states.
- Provide oracle harness that runs both implementations against fixtures without mutating production paths.
- Extend `contracts/fixtures/wire.json` for every `/v1` endpoint group; freeze before any implementation task.

## Explicit non-goals
- No scope beyond the task objective/acceptance criteria; no new mandatory external services (PostgreSQL 18 only); no production behavior change outside this task's flag.

## Required interfaces
- `ParityCase { id, input, expected }`; `DifferentialOracle::compare(legacy, candidate) -> ParityReport`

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
- No PII/secrets in logs/errors; parameterized SQL only; server-owned tenant/id fields not payload-overridable; least-privilege DB roles; audit security-relevant changes (INV-I2/I3/I4).

## Migration requirements
- New schema via single versioned migration chain (ADR-017/MIG-002); no embedded DDL; behavior changes introduced behind flags/adapters with legacy path retained until parity.

## Observability requirements
- Emit metrics/spans/logs per `specifications/observability.md` (no PII); expose lag/error/queue health; readiness reflects role health.

## Test requirements
- Corpus coverage report maps every AST node/state; oracle harness fails loudly on divergence.
- Fixture goldens are immutable once frozen; additions require review.
- Unit/integration tests on disposable PostgreSQL via `testkit` where DB-backed; failure-injection tests for protocol/crash boundaries; no fabricated benchmark targets (`benchmarks/methodology.md`).

## Acceptance criteria
- Fixture corpus covers all rule AST nodes, identity merges, late events, static lists, snapshots, consent, delivery states
- Oracle harness compares legacy vs new implementations without mutating production paths
- Wire contract fixtures (contracts/fixtures/wire.json) extended for all /v1 endpoint groups

## Rollback strategy
Harness is test-only; remove/disable via test config. No production behavior.

## Legacy removal requirements (if any)
None.

## Review requirements
- architecture: review invariants, failure/concurrency behavior, parity and rollback evidence.
- reliability: review invariants, failure/concurrency behavior, parity and rollback evidence.

## Known risks
- R-10 — see [RISK_REGISTER.md](../../RISK_REGISTER.md).
- R-11 — see [RISK_REGISTER.md](../../RISK_REGISTER.md).
- R-12 — see [RISK_REGISTER.md](../../RISK_REGISTER.md).

## Blocking questions
- OQ-14 — see [OPEN_QUESTIONS.md](../../OPEN_QUESTIONS.md) for owner/status.

## Evidence / references
- `docs/engineering/implementation/TEST_STRATEGY.md`, `TASK_GRAPH.yaml` BASE-002, `SYSTEM_INVARIANTS.md`, ADR-022.
- Branch `desxz/base-002-parity` base `3ea4605`; ancestry `3ea4605 -> f5996bb -> 376f2b4 -> 486e133` plus this review-fix commit. `git merge-base HEAD origin/main` is `4606307`, an ancestor of `3ea4605`. All quantitative claims/decisions remain recommendations for owner approval.
- Implementation evidence: `docs/engineering/evidence/BASE-002.md` (revised v4 367-case frozen corpus with SHA-256 pin `3d57915966d1faca38743456f73dca91766c1695a2c8b10787daa6f693f022ee`, 307 engine + 6 app analytics + 37 DB-backed + 17 real HTTP parity cases, router-derived 126-endpoint wire coverage, scheduled-signal `user_id` fix, and scoped verification results; 17 of 126 routes are live HTTP-goldened and dashboard coverage is storage-projection only with no page-props goldens).
