> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# CORE-001 — Define canonical event model and versioned domain contracts

- **Milestone:** M01
- **Priority:** critical
- **Owner role:** platform-architect
- **Status:** completed (2026-12-31)
- **Dependencies:** none
- **Referenced ADRs:** ADR-002, ADR-016
- **Referenced specifications:** `docs/engineering/specifications/event-model.md`
- **Estimated complexity:** M
- **Kind:** implementation; **parallelizable:** true

## Objective
Freeze the logical event and rule contracts every subsystem builds on.

## Existing components affected
- `crates/domain/src/lib.rs` (taxonomy, channel catalogue, single-tenant note)
- `crates/contracts/src/lib.rs` (wire types, problem details)
- `crates/engine/src/segments` rule JSON shapes
- `events.event_schemas` registry

## Expected new components
- Versioned `EventEnvelope` v1 + `EventId`, `EventType`, `SubjectRef`, `CanonicalJson`, `CustomerId` in `domain`/`contracts`
- Rule AST types matching current JSON (nested AND/OR/NOT, property/count/rolling-window predicates)
- Canonical JSON serializer/hash contract

## Scope (what must be built)
- Define stable versioned event envelope and rule AST types without IO.
- Implement/determine canonical JSON serialization + `content_hash` compatibility and server-owned field rules.
- Define tenant/org identity field contract so payload cannot override it.

## Explicit non-goals
- No scope beyond the task objective/acceptance criteria; no new mandatory external services (PostgreSQL 18 only); no production behavior change outside this task's flag.

## Required interfaces
- `EventEnvelope`, `CanonicalJson`, `canonicalize()`, `content_hash()`, `RuleAst`, `SchemaVersion` in `domain`

## Data model requirements
- No database tables in this task; types must map 1:1 to existing `events.events` columns and wire payloads (see `specifications/event-model.md`).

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
- Unit + property: canonical JSON determinism (key order, unicode, numbers), round-trip, injection of server-owned fields rejected.
- Rule AST JSON round-trip fixtures against existing shapes.
- Unit/integration tests on disposable PostgreSQL via `testkit` where DB-backed; failure-injection tests for protocol/crash boundaries; no fabricated benchmark targets (`benchmarks/methodology.md`).

## Acceptance criteria
- Stable versioned EventEnvelope + rule AST types defined in domain/contracts without IO
- Canonical JSON serialization/determinism and server-owned field rules covered by round-trip tests
- Tenant/org identity fields cannot be overridden by payload data

## Rollback strategy
Pure type additions; revert crate changes.

## Legacy removal requirements (if any)
None.

## Review requirements
- architecture: review invariants, failure/concurrency behavior, parity and rollback evidence.
- reliability: review invariants, failure/concurrency behavior, parity and rollback evidence.

## Known risks
- R-10 — see [RISK_REGISTER.md](../../RISK_REGISTER.md).
- R-12 — see [RISK_REGISTER.md](../../RISK_REGISTER.md).

## Blocking questions

- Resolved/deferred 2026-12-31: OQ-01 — deployment-scoped default approved (shared mode optional/unbuilt). See [OWNER_APPROVAL.md](../../OWNER_APPROVAL.md).


## Evidence / references
- `docs/engineering/specifications/event-model.md`, `TASK_GRAPH.yaml` CORE-001, `SYSTEM_INVARIANTS.md`, ADR-002, ADR-016.
- Current repository state verified at HEAD `4606307`; all quantitative claims/decisions remain recommendations for owner approval.

## Completion evidence

- Pure domain contracts implemented in `crates/domain` with tests in `crates/domain/tests/core_contracts.rs`.
- Independent review defects fixed with RED → GREEN tests (canonical raw serialization, strict RuleAst v1 validation, format-version decode rejection, bounded direct CanonicalJson decode).
- TDD evidence, workspace check/clippy results, review record, and limitations: [CORE-001 evidence](../../evidence/CORE-001.md).
