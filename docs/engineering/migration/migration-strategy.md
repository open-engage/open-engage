# Migration strategy

> Historical implementation plan. The generic WF-001 runtime step described in this
> sequence was retired before first release. Customer Journeys remain active under
> WF-002 on `JourneyRuntimeAdapter`, `journeys.*` and shared `ops.tasks`/`ops.outbox`;
> see the active [Journey execution specification](../specifications/workflow-engine.md).
> The earlier compatibility-window strategy is superseded for first release: OQ-14 is
> resolved, there are no external users, and callers/contracts can be updated atomically.
> Current subsystem evidence and remaining removal work are tracked in
> [the pre-release checklist](../PRE_RELEASE_REFACTOR_CHECKLIST.md).

Status: **Historical implementation plan; compatibility premise superseded**. Updated: 2027-01-02.
Repository state: HEAD `4606307`.

This document is the umbrella plan for moving Open-Engage from the current single binary
with row-only PostgreSQL storage to the target architecture (hybrid row log + Parquet
blocks, durable execution, projections, planner, side-effect ledger) **without a big-bang
rewrite and without redesigning the dashboard**. It is the gate referenced by ADR-022 and
`FEATURE_PARITY_MATRIX.md`; detailed procedures live in the sibling documents:

- [`database-migration.md`](database-migration.md) — single schema migration chain (`MIG-002`)
- [`storage-migration.md`](storage-migration.md) — row partitions → hybrid log + blocks (`STO-005`)
- [`api-migration.md`](api-migration.md) — `/v1` compatibility and adapters (`PROD-001`)
- [`dashboard-migration.md`](dashboard-migration.md) — Inertia/React unchanged (`PROD-002`)
- [`legacy-removal.md`](legacy-removal.md) — ordered removal with evidence (`LEG-001..004`)
- [`rollback-strategy.md`](rollback-strategy.md) — per-phase rollback and drills

No migration was executed and no production code/schema/dashboard was modified while
writing this research blueprint. Numbers quoted are **Verified** repo facts or labelled
**Assumption**; performance/capacity context is in `../benchmarks/`.

## 1. Principles

1. **Strangler-fig, no big-bang.** New implementation grows behind existing contracts and
   per-capability flags; old code stays reachable until the replacement passes parity,
   shadow agreement, an exercised rollback and drain. No single cutover weekend.
2. **Dashboard untouched.** Inertia/React pages, styles, navigation, component props and
   `/v1` JSON envelopes are preserved by compatibility adapters. Only contract-only diffs
   reviewed in `dashboard-migration.md` are allowed.
3. **Parity first.** `BASE-002` freezes a production-shaped fixture corpus and differential
   oracles before behavior changes. Every capability F1–F16 in `FEATURE_PARITY_MATRIX.md`
   has a named acceptance test.
4. **One canonical write path.** Dual-write of canonical events is not used. Dual-read /
   shadow reads and deterministic backfill are allowed; canonical writes go to one path
   (row log first, blocks derived by compaction from the log).
5. **Flags per capability.** Each capability has an explicit mode (`Legacy`, `New`,
   `Shadow`) with fail-safe default `Legacy`; switching is reversible without a code deploy
   while the legacy path remains.
6. **Drain before delete.** Queues/tables with in-flight durable work must reach an
   explicit drained or policy-expired state before legacy removal; ambiguous external side
   effects are never blindly retried (`INT-004`).
7. **Data before code.** Backfill and checksum verification complete before reads switch;
   old data (log rows/partitions/queues) is retained until the new state is verified and
   rollback no longer depends on it.
8. **Evidence gate.** Removal requires the four conditions in `FEATURE_PARITY_MATRIX.md`:
   parity tests pass, shadow agreement with no unexplained divergence, rollback exercised,
   legacy writer disabled + work drained/expired.
9. **Small independently verifiable tasks.** Executed per `implementation/TASK_GRAPH.yaml`
   and milestone exit criteria in `implementation/MILESTONES.md`; no milestone skipped.

## 2. Phases and milestone mapping

| Phase | Goal | Milestones | Key tasks | Exit gate |
| --- | --- | --- | --- | --- |
| 0 | Freeze baseline and parity | M00 | `BASE-001` (reproducible baseline env), `BASE-002` (parity corpus + oracles) | Historical numbers reproduced or recorded unreproduced; fixture corpus + oracle harness green |
| 1 | Decisions, contracts, foundations, experiments | M01 | `GOV-001` (owner decisions), `CORE-001` (canonical event/domain contracts), `MIG-002` (single migration chain), `CORE-004` (storage traits/crate boundaries/role flags), `EXP-001`..`EXP-008` | ADRs updated with experiment evidence; schema chain single path; traits exist without breaking callers |
| 2 | Event/block format foundations | M02 | `FMT-001`..`FMT-005`, `STO-001`, `STO-002` | Canonical encoding, Parquet writer/reader checksums, manifest state machine, schema evolution, block/log repositories |
| 3 | Storage rollout, compaction, lifecycle | M03, M10 | `STO-003`..`STO-008` (`STO-005` backfill), `LIFE-001`..`LIFE-004` | Hybrid reader serves log + blocks; backfill verified; compaction crash-safe; retention/erasure/backup drills pass |
| 4 | Subsystem cutovers | M04–M09 | `ING-001`..`ING-004`, `SDK-001`; `DUR-001`..`DUR-005`, `RES-001/002`, `OBS-001`; `SRCH-001`..`SRCH-004`; `ANA-001`..`ANA-005`; `ID-001`, `SEG-001`..`SEG-006`; `WF-002`, `INT-001`..`INT-004` | Capability-specific parity and recovery checks; durable consumer queues drained through their adapters |
| 5 | Dashboard/API parity | M11 | `PROD-001` (API adapters/contracts), `PROD-002` (dashboard verification), `PROD-003` (F1–F16 parity acceptance) | All `/v1` groups and Inertia props unchanged; no visual redesign; F1–F16 acceptance passes |
| 6 | Legacy elimination | M12 | `LEG-001`..`LEG-004` | Ordered removals complete with evidence; guards prevent reintroduction; no legacy writer/queue/evaluator/DDL bridge |
| 7 | Hardening and readiness | M13–M15 | `PERF-001/002`, `SCALE-001`, `REL-001`, `SEC-001`, `OPS-001`, `ACC-001` | Measured capacity envelope, sharding path validated, fault/security drills, runbooks, final acceptance |

Milestone entry/exit details and dependencies are authoritative in
`implementation/MILESTONES.md` and `implementation/TASK_GRAPH.yaml`; the table summarises,
it does not override them.

## 3. Compatibility adapters (seams)

| Seam | Old side | New side | Purpose | Removal condition |
| --- | --- | --- | --- | --- |
| `EventStore`/`EventReader` traits (`CORE-004`) | `RowLogStore` over `events.events` | `BlockStore` over Parquet blocks + manifest | Storage dual-read and cutover; canonical append API (`STO-001`) | After backfill verification and read parity for ≥1 release; legacy partitions dropped per retention |
| Storage format reader v0 (`STO-004`) | row log only | blocks + manifest | Reads un-compacted rows while blocks roll out; projection pushdown | After retained data is in blocks or expires per retention |
| Rule evaluator trait (`SEG-001`) | `LegacyEvaluator` (`crates/engine/src/segments/evaluation.rs`) | `PlannedEvaluator` (SQL/columnar/bitmap) | Differential oracle and per-workspace flag rollout | After oracle + production shadow comparisons agree; legacy removed `LEG-003` |
| Outbox bridge (`DUR-003`..`DUR-005`) | legacy `journeys.journey_signals`, `delivery.jobs`, `outbound_webhook_events`, connector deliveries, import leases, dirty users | unified outbox/task queue/ledger (`DUR-001`, `INT-001`) | Drains in-flight legacy work during cutover | After queues empty, no legacy writers enabled (`LEG-002`) |
| API compatibility adapter (`PROD-001`) | existing `/v1` handlers/envelopes | new backend services | Keeps unchanged dashboard/SDK clients working | After dashboard consumes direct contracts or adapter has no traffic (compat window `OQ-14`) |
| Read-model envelope adapter (`ANA-004`) | legacy SQL reads over row partitions/rollups | projections + DataFusion/blocks | Preserves dashboard JSON/states | After all consumers switched and `LEG-001` |
| Receipt adapter (`ING-004`) | v1 batch receipt | v2 negotiated receipt (`X-OpenEngage-Receipt-Version: 2`) | Wire compatibility, fallback to v1 | v1 support retained for the compatibility window |
| Embedded-DDL bridge (`MIG-002`) | compile-time DDL + framework migrations | single ordered checksummed chain | Schema source of truth | After single chain owns history and `LEG-004` |

Adapters are thin: translation and routing only, no duplicated business rules. They live
inside the workspace boundaries defined by `CORE-004` (SQL only in `storage`/`migrators`).

## 4. Feature flags and modes

| Mode | Behavior | Mutation? | Default |
| --- | --- | --- | --- |
| `Legacy` | Old path serves request | Existing path only | Until explicit cutover |
| `Shadow` | Old path serves response; new path computes same read-only request and diff is logged | None for the shadow path | After parity tests pass |
| `New` | New path serves request; old path retained dormant for rollback | New path only (single canonical write) | After shadow agreement |

Rules:

- Flags were planned per capability (`ingest`, `profiles/identity`, `segments`, `journeys`,
  `delivery`, `connectors`, `privacy`, `imports`, `analytics`, `search`, `dashboard-reads`)
  and resolved consistently per request. A request's read/write path is
  never split across modes (e.g. new write + legacy read) unless the shared storage contract
  guarantees it (`STO-004` hybrid reader does).
- Shadow comparisons are read-only or isolated; they must never cause duplicate side
  effects or writes, and must not log PII/secrets (bounded, non-PII divergence records).
- Defaults are fail-safe (`Legacy`) and documented; changing a flag is audited in
  `app.settings`/config. Flags stay until legacy removal or the compatibility window ends.
- No flag switches canonical event storage mid-window; storage cutover is data-driven via
  the reader (`STO-004`) and backfill evidence (`STO-005`).

## 5. Dual-read, shadow and backfill rules

- **Dual-read**: old and new readers answer the same frozen fixture; differences are
  classified as exact match, documented tolerance (e.g. ordering/rounding explicitly
  accepted) or defect. Unexplained divergence blocks cutover (`R-10`, `R-11`, `R-12`).
- **Shadow**: production-shaped fixtures first (`BASE-002`), then optional read-only
  production shadow per capability with bounded divergence logging; provider calls and
  writes excluded. Agreement threshold and window recorded in the cutover evidence.
- **Backfill**: deterministic, oldest-first for blocks (`STO-005`), resumable,
  throttled, verification by counts + canonical content checksums + query parity before
  reads switch; source log rows remain until verified and rollback no longer needs them.
- **No dual-write**: canonical event writes go to one path; blocks are derived by
  compaction (`STO-003`) so no application-level dual-write to two primary stores exists.
  Side-effect ledger migration drains legacy outboxes rather than writing both systems.

## 6. Data and subsystem ordering

Dependency order (cannot be reordered without an ADR update):

1. **Schema chain** (`MIG-002`) before any new schema work; all later migrations append to
   the single chain.
2. **Canonical format/block format** (`FMT-001`..`FMT-005`) after `EXP-002`/`003`/`004` and
   `CORE-001`; block repositories `STO-001`/`STO-002`.
3. **Compaction + hybrid reader + backfill** (`STO-003`, `STO-004`, `STO-005`) before
   switching event reads to blocks; `STO-006`/`007`/`008` and `LIFE-001`..`003` after.
4. **Ingestion** (`ING-001`..`ING-004`, `SDK-001`) on `STO-001`/`STO-004`; receipt v2/v1
   compatibility preserved.
5. **Durable execution** (`DUR-001`..`DUR-005`, `RES-001/002`, `OBS-001`) then consumer
   adapters (segments, journeys, delivery, connectors, imports, privacy).
6. **Analytics** (`ANA-001`..`ANA-005`): projections (`ANA-002`) before replacing trigger
   rollup (`ANA-003`), dashboard/usage reads (`ANA-004`) then trigger removal (`LEG-001`).
7. **Identity/segmentation** (`ID-001`, `SEG-001`..`SEG-006`): planner strategies after
   oracle parity; bitmaps only if `EXP-006` shows a measured win.
8. **Customer journeys/integrations** (`WF-002`, `INT-001`..`INT-004`) on durable primitives +
   side-effect ledger; provider capability matrix before cutover.
9. **Search** (`SRCH-001`..`SRCH-004`) and **privacy/erasure across blocks** (`LIFE-003`)
   before dashboard/API parity sign-off.
10. **Dashboard/API compatibility** (`PROD-001`..`003`) after all subsystem adapters exist.
11. **Legacy removal** (`LEG-001`..`004`) only after `PROD-003` gates pass.
12. **Performance/scaling/security/ops validation** (`PERF-001/002`, `SCALE-001`,
    `REL-001`, `SEC-001`, `OPS-001`, `ACC-001`) before commitments.

## 7. Owner decisions that shape migration

| Question | Effect on plan | Task that consumes it |
| --- | --- | --- |
| `OQ-01` tenant model (ADR-019) | Whether `tenant_id`/RLS appears in new schema; default deployment-scoped assumed | `GOV-001` before schema work, `SCALE-001` |
| `OQ-02` retention defaults | Backfill window, expiry, hot window `H`, storage cost | `GOV-001`, `LIFE-002` |
| `OQ-03` target tiers/latency | Which tiers are promised; performance gates | `GOV-001`, `PERF-001` |
| `OQ-11` durability setting | Ack semantics, sync vs async, restore RPO | `GOV-001`, `ING-001`, `EXP-008` |
| `OQ-13` legacy backfill/expiry | Whether pre-cutover expired data is backfilled or allowed to expire | `STO-005` |
| `OQ-14` API deprecation window | How long v1 adapters/fallback stay | `PROD-001`, `ING-004` |

No migration phase assumes an answer that contradicts these; unresolved questions block
only their dependent tasks (critical path: `GOV-001` before M01 schema changes).

## 8. Verification and evidence standards

Every phase produces: task acceptance output, parity/shadow comparison artifact without
PII, backfill count/checksum report where data moves, updated ADR/spec status, and an
operator note for upgrade/rollback. Evidence labels follow
`../benchmarks/methodology.md`: **Verified** (repo/tests), **Measured** (named run
artifact), **Calculated/Modelled/Assumption** for capacity/cost, never mixed. Tests are
deterministic, use `TestDb::fresh`/`empty` (never a shared/production DB), and include a
negative control where a differential oracle could trivially pass.

## 9. Failure, drain and rollback posture

- **Drain definition**: no enabled legacy writer; queue rows processed or explicitly expired
  per retention policy; no pending ambiguous external outcomes; readiness no longer depends
  on the legacy worker beat.
- **Cutover order** minimises rollback distance: backfill → read adapter/shadow → reads
  switch per capability → writes/consumers switch per capability → drain legacy queues →
  remove legacy code/tables. At every step the flag can return reads to the previous path
  while legacy data is still retained.
- **Point of no return** is per capability, not global: after legacy data/queues are
  dropped (retention expired or `LEG-*` migration applied) rollback to legacy requires
  restore/PITR, not a flag flip. See [`rollback-strategy.md`](rollback-strategy.md).
- **PITR is a last resort**, never the primary rollback plan; logical/ledger invariants
  (`SYSTEM_INVARIANTS.md` INV-D1..D3, C1..C5, I1..I4, R1..R4) must hold across every
  transition, and drills (`EXP-008`, `LIFE-004`) must prove restore before removal gates.

## 10. Non-goals

- No rewrite of dashboard visual design, navigation or Inertia page contracts beyond
  reviewed contract-only diffs.
- No dual-write to two canonical event stores; no distributed transaction across shards.
- No big-bang data conversion in one transaction; no backfill without throttling/resume.
- No removal of legacy paths before the four removal conditions and `PROD-003` acceptance.
- No new product features in migration tasks; no benchmark guarantee from synthetic data.
- No sharded production deployment in this plan; `SCALE-001` validates the path only.
