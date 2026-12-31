# CORE-004 — Repository architecture foundations: storage traits, crate/module boundaries, role flags

- **Milestone:** M01
- **Priority:** high
- **Owner role:** platform-architect
- **Status:** pending (not started; research goal does not execute tasks)
- **Dependencies:** CORE-001
- **Referenced ADRs:** ADR-016, ADR-014
- **Referenced specifications:** `docs/engineering/adr/ADR-016-repository-architecture.md`
- **Estimated complexity:** M
- **Kind:** implementation; **parallelizable:** true

## Objective
Prepare seams for replacing storage/execution without a big-bang rewrite.

## Existing components affected
- `crates/engine` imports `crates/storage` directly
- SQL confined to `crates/storage` today [V]
- `apps/openengage/src/app.rs` in-process router/workers
- `crates/domain`, `crates/contracts`

## Expected new components
- `EventStore`, `EventReader`, `ProjectionStore` trait boundaries with existing implementations wrapped
- Documented crate/module dependency direction and role entry-point stub (`serve-api|worker|compaction|analytics`)

## Scope (what must be built)
- Introduce storage traits without breaking existing callers (adapter over current repos).
- Document/enforce dependency direction; ensure no SQL outside `storage`/`migrators`.
- Stub role-selectable entry point design behind flags (full implementation `RES-001`).

## Explicit non-goals
- No scope beyond the task objective/acceptance criteria; no new mandatory external services (PostgreSQL 18 only); no production behavior change outside this task's flag.

## Required interfaces
- `EventStore`, `EventReader`, `ProjectionStore` traits; role enum + config stub

## Data model requirements
- No new durable schema (or additive schema per referenced specification/migration chain); preserve existing tables/contracts during dual-run.

## Correctness invariants
- Behavior preservation via parity harness; no production behavior change without tests; loud failures.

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
- Existing tests pass unchanged through trait adapters; dependency lint confirms no SQL outside storage/migrators; role flags parse/start.
- Unit/integration tests on disposable PostgreSQL via `testkit` where DB-backed; failure-injection tests for protocol/crash boundaries; no fabricated benchmark targets (`benchmarks/methodology.md`).

## Acceptance criteria
- EventStore/EventReader/ProjectionStore trait boundaries introduced without breaking existing callers
- Dependency direction document matches code and no SQL exists outside storage/migrators
- Role-selectable entry point design (api/worker/compaction/analytics) documented and stubbed behind flags

## Rollback strategy
Adapters additive behind traits; revert module moves independently.

## Legacy removal requirements (if any)
None yet (prepares legacy removal).

## Review requirements
- architecture: review invariants, failure/concurrency behavior, parity and rollback evidence.

## Known risks
- R-18 — see [RISK_REGISTER.md](../../RISK_REGISTER.md).
- R-07 — see [RISK_REGISTER.md](../../RISK_REGISTER.md).

## Blocking questions
- OQ-16 — see [OPEN_QUESTIONS.md](../../OPEN_QUESTIONS.md) for owner/status.

## Evidence / references
- `docs/engineering/adr/ADR-016-repository-architecture.md`, `TASK_GRAPH.yaml` CORE-004, `SYSTEM_INVARIANTS.md`, ADR-016, ADR-014.
- Current repository state verified at HEAD `4606307`; all quantitative claims/decisions remain recommendations for owner approval.
