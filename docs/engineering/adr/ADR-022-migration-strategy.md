> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# ADR-022: Strangler-fig migration with parity gates and adapters

- **Decision ID / Title:** ADR-022 — Strangler-fig migration with frozen parity tests, compatibility adapters, shadow/dual-run, flags, drain-and-remove legacy; no big-bang; dashboard untouched
- **Status:** Owner-approved 2026-12-31 (implementation contract)
- **Date:** 2026-12-31
- **Deciders:** Architecture research organization; project owner approval recorded 2026-12-31
- **Register entry:** [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md)

## Context

The target architecture replaces or consolidates most foundational internals: row-only event history → hybrid log + blocks; trigger-maintained rollups → projections; bespoke queues/lease protocols → shared durable runtime; legacy rule evaluator → planner; row/JSONB search → PostgreSQL entity search + columnar/Tantivy; journey runtime → durable workflows; per-subsystem delivery ledgers → unified side-effect ledger; two migration paths → single chain. The product surface (dashboard Inertia/React pages, `/v1` API, rule language, provider catalogue, SDK wire protocol, privacy/consent/erasure semantics) must be preserved [V: `CURRENT_STATE.md` §1–§5; `PRODUCT_CAPABILITIES.md`; `FEATURE_PARITY_MATRIX.md` F1–F16]. Existing tests are extensive and use disposable PostgreSQL via `testkit`, but there is no migration plan embedded in production code and no big-bang rewrite is acceptable.

The system is live/stateful: events, identities, segments, journeys, delivery state and consents cannot be discarded for a greenfield cutover. Dual-write/dual-run can introduce divergence, lost events, dashboard drift and privacy gaps if not bounded and gated [V: `RISK_REGISTER.md` R-10, R-11, R-12, R-15].

## Problem

How should each backend capability move from legacy implementation to the new architecture incrementally while preserving product behavior, data integrity, dashboard compatibility and rollback ability, and how is legacy code/tables safely drained and removed?

## Requirements / constraints

- **No big-bang rewrite/cutover.** Migrate capability by capability, in small independently verifiable steps.
- **Dashboard untouched.** Inertia/React pages, component behavior, response field names/semantics and loading/empty/error/permission states remain; adapters translate new internals into existing envelopes. No visual redesign as part of backend migration.
- **Frozen parity tests:** behavior/oracle corpora, contract fixtures (`contracts/fixtures/wire.json`, dashboard tests, `sdk_pipeline`) capture legacy semantics before changes; new implementations must pass before any cutover.
- **Compatibility adapters/traits:** `EventStore` (row/block), `RuleEvaluator` (legacy/planned), read-model envelope adapter, outbox bridge between legacy queues and unified runtime, row-log format reader, search/analytics adapters; dual implementations behind flags.
- **Shadow/dual-run where safe:** shadow reads/comparisons are side-effect-free; dual-write only bounded bridges with reconciliation and endpoints; never leave unbounded two-way dual-write.
- **Feature flags per capability/tenant:** cut over and roll back per capability (and per workspace where supported) without redeploying everything.
- **Backfill verification:** data/backfills are deterministic, idempotent, resumable, rate-limited, and verified by counts/checksums/semantic checks; rejected/lost events are explicit exceptions with owner.
- **Drain and remove legacy only after gates:** no legacy writers left, in-flight work drained or explicitly expired, parity + shadow agreement, rollback exercised, tests permanently moved to new path, observability/gates satisfied (ADR-021).
- **Rollback strategy per stage:** feature flags/adapters while compatibility window exists; forward-fix for additive schema; backups/PITR/restore for destructive loss.
- **No production changes in this research goal:** this ADR governs later implementation tasks/migration plans.

## Alternatives

1. **Big-bang rewrite/cutover.** Potentially cleaner end state, but high risk of data loss, semantic gaps, dashboard breakage and no tested rollback across all capabilities at once; rejected.
2. **Strangler-fig incremental migration behind adapters/flags (selected).** Keeps product running while replacing internals piecewise, with parity/shadow validation and drain gates.
3. **Maintain two products/implementations indefinitely.** Avoids cutover risk but doubles maintenance, divergence, security patching and storage costs; legacy is removed after its gate.
4. **Data wipe/import-only migration.** Simple code cutover but loses history/dedupe/audit/work-in-progress and breaks customer trust; not acceptable except explicitly allowed expiry per OQ-13.
5. **Unbounded dual-write to old and new stores.** Seems safe but creates unavoidable divergence/ordering/erasure issues and slows both paths; only bounded, reconciled bridges are allowed.
6. **Freeze product and rewrite offline.** Eliminates concurrent change but stalls business and still needs data migration/validation; migration should be concurrent behind contracts.

## Research evidence

- Strangler Fig application migration pattern (Martin Fowler): https://martinfowler.com/bliki/StranglerFigApplication.html.
- Expand-contract/parallel-change migration and database migration safety principles summarized in `docs/engineering/migration/migration-strategy.md`, `migration/database-migration.md`, `migration/rollback-strategy.md`, `migration/legacy-removal.md`.
- PostgreSQL transactional/advisory-lock migration mechanics: https://www.postgresql.org/docs/18/explicit-locking.html, https://www.postgresql.org/docs/18/transaction-iso.html.
- Blueprint feature/parity matrix: `docs/engineering/FEATURE_PARITY_MATRIX.md`; architecture §18.
- Repository evidence: `CURRENT_STATE.md` §1–§6; `TECHNICAL_DEBT.md` §6 legacy removal candidates; `PRODUCT_CAPABILITIES.md` §2–§5; `RISK_REGISTER.md` R-10/R-11/R-12/R-15.
- Archived plans/audits provide baseline behavior and known defects: `docs/archive/engineering-research/plans/2026-12-28-2329-refactor-open-engage-quality-durability-performance-plan.md`, `audit/RUNTIME-AND-DATA-FLOWS.md`, `audit/DASHBOARD-OWNER-PARITY.md`, `cards/*`.

## Experimental evidence

None executed in this research goal. Migration rehearsals must run on disposable PostgreSQL fixtures representing legacy data at multiple versions, with backfills, dual-run diffs, cutover, drain, rollback and restore (`EXP-008`). Parity oracle/shadow comparisons are correctness tests; performance/resource gates follow ADR-021. No migration downtime/duration or data-loss percentage is claimed.

## Selected approach

Adopt a **gated strangler-fig migration**:

### Per-capability sequence (F1–F16)

1. **Characterize and freeze behavior:** record golden outputs/contracts for the capability (HTTP/JSON fields, error/problem-details, receipt v2/v1, segment membership oracle corpus, journey scenario tests, delivery adapter contracts, dashboard page props). Add parity tests that run against legacy now and must pass unchanged later.
2. **Introduce boundary and adapters:** define/extract trait or service boundary (`EventStore`, `RuleEvaluator`, projection read adapter, outbox bridge, search/analytics query adapter, journey execution adapter, side-effect ledger adapter). Add new implementation alongside legacy; select via feature flag/config. Keep old code path intact.
3. **Expand schema additively:** new tables/columns/blocks/manifests/runtime primitives via the single migration chain (ADR-017); old tables/writers remain. Any schema change visible to old code follows expand-contract.
4. **Backfill deterministically and boundedly:** read canonical legacy data in resumable cursor/targeted windows with admission/rate limits; write new representation idempotently; verify counts/checksums/properties; record exceptions (rejected/quarantined/late) with reasons. Legacy data may expire instead of backfill only where policy/OQ-13 allows.
5. **Shadow/dual-run:** route reads to legacy and new, compare normalized results (read-model envelope, membership, counts, search hits, journey decisions) without side effects; track divergence metrics and block cutover on unexplained diffs. For writes, route to one canonical path; use bounded outbox bridges for in-flight legacy queues rather than unbounded dual writes. Where a temporary dual-write bridge is unavoidable, make it transactionally outboxed, idempotent, bounded by time/data scope and reconciled.
6. **Cut over behind flags:** per capability and, when useful, per workspace/tenant. Writes move to the new canonical path; reads switch once shadow agreement/parity pass. Keep rollback flag/route to legacy while compatibility window and data remain valid.
7. **Drain legacy work:** stop legacy writers, drain legacy queues/tasks/in-flight sagas through bridges or explicit expiry, verify no unprocessed work/outbox rows remain, and fence stale legacy workers.
8. **Remove legacy code/tables:** only after all removal gates below pass; drop/archive old tables with retention/backup plan; remove adapters/flags and obsolete readiness probes/tests when no consumers remain.

### Capability order and constraints

- **Foundations first, low-risk or blocking:** single migration chain/runner (bridge), canonical event model adapter, durable runtime/outbox primitives, read-model envelope adapter; then storage hybrid blocks/compaction/retention/erasure and projection framework.
- **High-risk semantic cutovers** (segmentation planner, journey runtime, side-effect ledger, analytics/search) need explicit differential oracles/shadow runs and per-capability flags; they follow the framework gates even if some work proceeds in parallel.
- **Dashboard:** unchanged. Server handlers convert new responses into existing page props/JSON envelopes; contract/golden tests plus dashboard unit tests/types check are release gates. No visual/IA changes are bundled.
- **Wire/API:** `/v1` behavior, error codes, auth scope checks and receipt v2/v1 fallback preserved; additive capabilities may follow a versioned compatibility window (OQ-14).
- **Data backfill overlap:** while old rows still exist and blocks are built, readers use the adapter rule (blocks + log) defined in ADR-003; no gap/double-count window.
- **Erasure/consent:** any new representation (blocks, search, projections, ledger, workflow history) must be registered with erasure/retention before it becomes authoritative; parity tests include revoked consent/erased subject scenarios, not only happy-path outputs.
- **Safety valves:** rate-limit backfills/shadow reads, run in bounded roles (ADR-014), and stop cutover on divergence/error/latency/storage gates.

### Removal gates (all required)

1. Replacement passes frozen parity/oracle/contract tests on production-shaped fixtures, including edge cases (late events, merges, failures, duplicates, erasure, revoked consent).
2. Shadow/dual-run shows no unexplained divergence (or discrepancies are explained, versioned and accepted).
3. Rollback path is exercised (feature flag/route or backup/restore rehearsal as appropriate).
4. Legacy writer is disabled; in-flight durable work is drained or explicitly expired with evidence; stale workers fenced.
5. New observability/readiness and acceptance gates (performance/storage/security/restore per ADR-021) pass; no blocking risk remains unexplained.
6. Ownership/runbook/removal task recorded; database cleanup has backup/retention plan.

## Rejected approaches and why

- **Big-bang cutover:** no incremental validation/rollback; unacceptable for durable product data and unchanged dashboard.
- **Two products indefinitely:** doubles cost/risk and prevents realizing architecture benefits; legacy removed after gates.
- **Wipe-and-import migration:** loses history/identity/consent/audit/in-flight work; violates preserve-product/data obligations.
- **Unbounded dual-write everywhere:** divergence, erasure and ordering hazards; bounded outbox bridges with reconciliation instead.
- **Date-based removal without gates:** violates removal conditions and invites regressions; gates, not calendar, control removal.
- **Bundling dashboard redesign with backend migration:** obscures regressions and expands blast radius; dashboard untouched.

## Correctness implications

Frozen parity tests and shadow comparisons catch semantic drift before users see it. Single canonical write path plus bounded outbox bridges avoids two-way conflict/lost updates. Backfill checksums and idempotent cursors prevent loss/duplication during history conversion. Fencing/drain prevents stale legacy workers from acting after cutover. Erasure/consent tests across representations maintain INV-I3/INV-C4 as new stores appear. Rollback exercises prove recovery is real. Any unexplained divergence blocks cutover rather than being waived, and exceptions are recorded explicitly.

## Performance implications

Backfills, shadow reads and dual-run comparisons consume PostgreSQL/CPU/IO and must be throttled, scheduled and admitted (ADR-014) so ingest/product traffic stay within SLOs. Compatibility adapters add a small translation/normalization layer; caching is limited to avoid stale/tenant leakage. Legacy + new storage temporarily increases disk/WAL and compaction load; headroom/resource gates apply. Cutover via flags avoids downtime; draining may extend timelines but preserves correctness. Migration performance gates use benchmarks/capacity model (ADR-021), not assumptions.

## Storage implications

Migration temporarily duplicates data (old rows + new blocks/projections/search/runtime state) and logs; budget headroom and clean up old data only after gates/drain. Backfills generate WAL/TOAST/temp spill; rate-limit and monitor. New derived stores must be registered in lifecycle/erasure before enabling. Schema changes use the single migration chain with backups. Archive old tables/artifacts only per retention/compliance policy, and keep raw benchmark/parity evidence where required for audit (not customer PII).

## Operational implications

Feature flags/config per capability/tenant, migration jobs with progress/cancellation, shadow divergence dashboards and alerts, runbooks for cutover, drain verification and rollback/forward-fix. Operators/owners sign gate evidence before legacy removal. Two paths temporarily require clear metrics/labels and readiness that reflects the active role/capability. Support teams get compatibility/troubleshooting notes. Dashboard deployment remains coupled only to existing contract tests and should ship unchanged during backend transitions.

## Migration implications

This ADR defines the migration strategy for all other ADRs. Implementation follows frozen parity → adapter/trait → additive schema → backfill → shadow/dual-run → flagged cutover → drain → removal. Specific migration docs (`docs/engineering/migration/migration-strategy.md`, `database-migration.md`, `rollback-strategy.md`, `legacy-removal.md`) and `FEATURE_PARITY_MATRIX.md` list capability adapters/removal conditions and sequencing constraints. Migration of historical event data follows OQ-13 (backfill or allowed expiry). Each stage's rollback is defined before cutover; after legacy removal, recovery relies on backups/PITR and forward-fix. This research goal changes no production code/schema.

## Risks

- **R-10:** dual-run/dual-write divergence or lost events during cutover; bounded bridges, checksums, shadow gates, drain verification.
- **R-11:** dashboard/API response drift; compatibility adapters, contract fixtures, dashboard tests, no visual changes.
- **R-12:** segmentation semantic divergence; oracle corpus/shadow comparisons.
- **R-15:** migration-path drift burden; single migration chain early (`MIG-002`).
- **R-06 / R-09:** erasure or side-effect gaps in new representations; lifecycle registry and ledger gates.
- **R-20:** unresolved owner decisions (retention, compatibility window, tenancy) block milestones; mark/gate.
- **R-24:** synthetic single-host restore/PITR baseline measured (EXP-008, 2026-12-31, provisional); migration cutover restore/rollback drills remain required.
- **R-19:** migration gates based on unrepresentative benchmarks; fixtures/limits.

## Reversal strategy

The strategy itself is built on reversal boundaries: adapters and flags let each capability return to the legacy path while it remains and data is compatible; additive expand-contract schema changes can be left in place on rollback; destructive cleanup happens only after a proven compatibility window. Bounded outbox bridges can be drained either direction with reconciliation. If a cutover fails, stop new writes/claims on the new path, fence stale workers, switch reads/writes back via flag after reconciling bridge/canonical state, and only if data is inconsistent use backups/PITR (`EXP-008`). After legacy removal, rollback is forward-fix/backup restore rather than switching back; that is why removal gates are strict.

## Remaining uncertainty / open questions

- **OQ-13:** how much legacy event history must be backfilled vs allowed to expire.
- **OQ-14:** `/v1` and dashboard contract compatibility window duration and support policy.
- **OQ-02 / OQ-18 / OQ-19:** retention/erasure/audit retention affect backfill and cleanup.
- **OQ-01:** shared multi-tenant mode affects migration/backfill scoping and sharding cutover.
- Exact per-capability cutover order/parallelism and flag/tenant rollout granularity.
- Acceptable downtime/maintenance windows (goal is zero/near-zero, but drain/backfill schedules need operations agreement).
- Ownership of frozen parity corpora and production-shaped fixtures.

## References

- [ARCHITECTURE.md](../ARCHITECTURE.md) §18
- [FEATURE_PARITY_MATRIX.md](../FEATURE_PARITY_MATRIX.md) F1–F16, compatibility adapters, sequencing constraint
- [PRODUCT_CAPABILITIES.md](../PRODUCT_CAPABILITIES.md) §1–§5
- [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md) ADR-022
- [RISK_REGISTER.md](../RISK_REGISTER.md) R-06, R-09, R-10, R-11, R-12, R-15, R-19, R-20, R-24
- [OPEN_QUESTIONS.md](../OPEN_QUESTIONS.md) OQ-01, OQ-02, OQ-13, OQ-14, OQ-18, OQ-19
- Related ADRs: [ADR-003](ADR-003-hybrid-log-and-columnar-blocks.md), [ADR-007](ADR-007-durable-consumption.md), [ADR-011](ADR-011-segmentation-planner.md), [ADR-012](ADR-012-durable-workflow-execution.md), [ADR-013](ADR-013-unified-side-effect-ledger.md), [ADR-017](ADR-017-single-migration-chain.md), [ADR-021](ADR-021-observability-and-gates.md)
- Migration docs (target): `docs/engineering/migration/migration-strategy.md`, `migration/database-migration.md`, `migration/rollback-strategy.md`, `migration/legacy-removal.md`
- Repository/archived evidence: `docs/archive/engineering-research/plans/2026-12-28-2329-refactor-open-engage-quality-durability-performance-plan.md`, `audit/RUNTIME-AND-DATA-FLOWS.md`, `audit/DASHBOARD-OWNER-PARITY.md`
