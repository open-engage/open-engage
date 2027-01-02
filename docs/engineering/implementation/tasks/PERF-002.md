> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# PERF-002 — Optimize hot paths based on measured bottlenecks

- **Milestone:** M13
- **Priority:** medium
- **Owner role:** performance-engineer
- **Status:** pending (not started; research goal does not execute tasks)
- **Dependencies:** PERF-001
- **Referenced ADRs:** ADR-021 (`docs/engineering/adr/ADR-021-observability-and-gates.md`), ADR-022, ADR-014
- **Referenced specifications:** `docs/engineering/benchmarks/methodology.md`, `docs/engineering/benchmarks/capacity-model.md`, `docs/engineering/benchmarks/experimental-results.md`
- **Estimated complexity:** L

## Objective
Improve measured bottlenecks identified by PERF-001 without speculative complexity: every optimization has before/after measurements, no correctness regression, stays behind established contracts, adds regression benchmarks, and never trades durability for speed.

## Existing components affected
- Hot paths identified by PERF-001 evidence, likely among: `crates/engine/src/ingestion/` (`batch`, fast path, parsing), `crates/storage/src/ingestion.rs` (append/dedupe), `crates/storage/src/{journeys,segments,delivery,security}`, `crates/engine/src/{delivery,journeys,segments,connectors}`, `crates/storage/src/dashboard.rs`/`analytics.rs`, compaction/block codecs (`crates/formats`/storage blocks), `apps/openengage/src/app.rs` workers/pool config, `crates/engine/src/identity/`
- DUR-001/DUR-002 claims/checkpoints, projections ANA-002, RES-001 role pools/budgets
- Benchmarks under `bench/` and results from PERF-001

## Expected new components
- Target-specific optimizations with benchmark evidence (e.g., query/index changes, batch sizing, decode/projection pruning, allocation reductions, worker claim tuning) only where measured.
- Regression benchmark cases added to `bench/`/capacity suite for each optimized path.
- Measurement record (before/after environment/config/commit, correctness checks) under benchmarks results.
- Documentation of rejected/speculative optimizations considered and left out (smallest complete change).

## Scope (what must be built)
- Prioritize bottlenecks from PERF-001 raw results (e.g., commit latency, WAL/event, consumer lag, query latency, RSS/CPU); select only changes with clear expected benefit and bounded risk.
- Implement measured optimizations behind existing traits/contracts (no API/behavior changes), including necessary tests.
- Re-run benchmarks before/after on same environment/config per methodology; record delta and variance; confirm no durability/correctness regression.
- Add regression benchmark coverage to catch future regressions.
- Verify changes preserve all invariants (durability boundary `synchronous_commit=on`, fencing, dedupe, consent, erasure).
- Update capacity model/methodology notes with findings where appropriate.

## Explicit non-goals
- No speculative complexity or new subsystem/feature without measured bottleneck.
- No trading durability/correctness for speed (no relaxing fsync/synchronous_commit, no skipping dedupe/consent/fencing, no weakening limits).
- No sharding work (SCALE-001) or new mandatory infrastructure.
- No unrelated refactors/cleanup beyond what optimization needs.

## Required interfaces
- Existing storage/engine trait boundaries (EventStore/EventReader/ProjectionStore, DUR-001/DUR-002 runtime APIs, RES-001 role configs) remain contracts; optimizations internal or additive.
- Benchmark harness/config interface from PERF-001 reused for before/after comparability; result artifact includes baseline vs optimized.
- Regression benchmark naming/thresholds documented in methodology/CI.

## Data model requirements
- Schema/index changes only if measured and via single migration chain; include upgrade/fresh parity and rollback notes.
- No denormalization/second source of truth introduced; derived representations rebuildable and lifecycle/erasure-aware.
- Benchmark records include commit/environment/config and raw data for both before/after.

## Correctness invariants
- INV-D1: preserve acknowledged durability boundary; no relaxed commit settings introduced as optimization.
- INV-C1/C2/C3/C4/C5: dedupe, checkpoint ordering, side-effect, consent, determinism semantics unchanged.
- INV-R1/R2: bounds/fencing unchanged or stronger.
- YAML acceptance: each optimization has before/after measurements and no correctness regression; changes stay behind established contracts; regression benchmarks added; no durability traded for speed.

## Implementation requirements
- Baseline measurement captured before change (or PERF-001 reusable if identical environment/commit/config); change isolated; post-change measurement same methodology.
- Run full relevant correctness test suites + fault/invariant tests; add targeted tests for changed logic.
- Keep smallest complete diff; avoid new dependencies unless justified (license compatible); document rationale.
- For SQL/index changes: explain plan/measure impact, migration safety, write amplification trade-offs.
- Regression benchmark added to suite/CI-able subset with documented thresholds or tracked reporting.

## Error handling requirements
- Optimizations must not swallow/alter error semantics; failures remain loud/observable (INV-R4).
- Benchmark comparison detects/correctness fails loudly on regression; no ignoring variance/mismatches.
- If optimization fails to show benefit, revert/record; do not ship complexity without evidence.

## Concurrency requirements
- Any concurrency/batching change preserves fencing/ordering/atomicity; concurrency/fault tests rerun and extended where changed.
- Worker/claim tuning respects multi-worker safety and commit-order-safe checkpoint protocol.

## Resource constraints
- Optimizations respect RES-001 role budgets and bounded memory/queues (INV-R1); measure RSS/CPU before/after.
- Benchmark runs sized to documented environment; avoid unbounded regression runtimes.

## Security requirements
- No weakening authz/validation/redaction/limits; optimizations reviewed for security impact (e.g., caching must respect tenant/consent/erasure).
- No secrets/PII in benchmark artifacts; synthetic fixtures.

## Migration requirements
- Any schema change uses single migration chain (MIG-002) with fresh/upgrade parity, deprecation/rollback notes; data backfill if needed resumable/fenced.
- Rollback: each optimization revertible via code/config; schema changes expand/contract where needed. Update rollback docs if behavioral config added.

## Observability requirements
- Metrics used for before/after remain; add/adjust metrics if optimization changes internal paths without changing contract.
- Benchmark evidence published with environment/config; capacity model updated where measured points change.

## Test requirements
- Unit tests: changed logic edge cases; benchmark aggregation/regression comparator.
- Integration tests: full correctness suites for affected subsystems on disposable PostgreSQL; before/after parity/behavior unchanged.
- Failure/fault tests: fault-injection/invariant tests for affected path (crash, fencing, dedupe, consent as relevant) still pass.
- Benchmark requirements: before/after on same environment/config per methodology; raw results recorded; regression benchmark added to suite; label historical numbers historical and never fabricate results.

## Acceptance criteria
- Each optimization has before/after measurements and no correctness regression.
- Changes stay behind established contracts; regression benchmarks added.
- No durability traded for speed.

## Rollback strategy
- Per-optimization code/config revert; schema changes expand/contract with migration rollback/restore plan; feature flags only if needed. Benchmark results kept as evidence.

## Legacy removal requirements (if any)
- None directly; do not revive legacy paths as optimization shortcuts.

## Review requirements
- reliability: evidence quality, correctness/invariant preservation, no durability trade, regression coverage.
- architecture: minimal change behind contracts, no speculative complexity, resource/security implications.

## Known risks
- R-19 (misleading measurements/extrapolation), R-07 (single PG bottleneck), R-14 (resource exhaustion if tuning weakens bounds).

## Blocking questions

- Resolved/deferred 2026-12-31: OQ-03 — deferred to BASE-001/PERF-001 measurement; provisional targets. See [OWNER_APPROVAL.md](../../OWNER_APPROVAL.md).


## Evidence / references
- `docs/engineering/benchmarks/methodology.md`, `docs/engineering/benchmarks/capacity-model.md`, `docs/engineering/benchmarks/experimental-results.md`, PERF-001 results, ADR-021, ADR-022, ADR-014, SYSTEM_INVARIANTS, TASK_GRAPH.yaml PERF-002.
