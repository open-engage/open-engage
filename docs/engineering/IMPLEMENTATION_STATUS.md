# Implementation status and quality gates

Date: 2026-12-31. Branch `desxz/goal-02-architectural-implementation`, current HEAD `12bfca5`,
baseline HEAD `4606307` (BASE-001 measured at `9887bf8`, product code identical to `4606307`).
GOAL 02 implementation is **active**. The research blueprint is complete and the project
owner explicitly approved it on 2026-12-31 in [`OWNER_APPROVAL.md`](OWNER_APPROVAL.md).

## Task graph state

| State | Count | Notes |
| --- | ---: | --- |
| Completed | 6 | `GOV-001` (owner approval), `BASE-001` (reproducible PG18 baseline), `CORE-001` (canonical event/rule contracts), `FMT-001` (canonical event codec), `MIG-002` (single versioned migration chain), `FMT-005` (row-log partition policy and safe maintenance) |
| In review | 1 | `CORE-004` integrated at `9c508a0` and independently approved; criterion 2 partially met via ADR-016/ADR-022 legacy allowlist baseline (SQL-drain follow-up approved, polish in flight) |
| Pending | 73 | Ready tasks listed below; experiment-gated defaults remain provisional by design |
| In progress | 0 | Graph status flips only after integration/verification |
| Blocked | 0 | CORE-004's acceptance residual is explicitly tracked, not waived; dependents remain gated |

**Validated:** 80 tasks, no missing dependencies, no cycles, max depth 17. Next ready tasks:
`BASE-002` (parity corpus/oracle, critical; revised v2 in re-review), `EXP-001`/`EXP-002`
(experiments in flight), and the SQL-drain polish for `CORE-004`. `FMT-005` is completed and
integrated at `12bfca5`. `CORE-004` is in review, so its dependents (`STO-001`, `ING-001`,
`DUR-001`, `SRCH-001`) remain gated until the SQL-drain follow-up is integrated; `FMT-002`
remains gated on `EXP-002`.

## In-review tasks and evidence

- **CORE-004** — Repository architecture foundations: storage traits, crate/module boundaries,
  role flags. Evidence: [`evidence/CORE-004.md`](evidence/CORE-004.md). Integrated on goal branch
  at `9c508a0`; independent re-review approved. Criteria 1 (object-safe `EventStore`/`EventReader`/
  `ProjectionStore` traits + adapters) and 3 (role flag stub with `--role`/`OPENENGAGE_ROLE`
  gating) met. Criterion 2 ("no SQL outside storage/migrators") is **partially met**:
  `scripts/check-sql-boundaries.py` fails new/grown production SQL outside
  `crates/storage`/`crates/migrators`, and pins 73 pre-existing legacy sites across 26 files
  (`apps/openengage` 10/15, `crates/engine` 16/58) in `scripts/legacy-sql-allowlist.txt` per
  ADR-016's allowlist-start rule; full confinement remains incremental `LEG-*`/`STO-*` work.
  Role stub limitations (non-API roles still start the default framework HTTP listener,
  worker-centric readiness, no analytics tick) are deferred to RES-001.

## Completed tasks and evidence

- **GOV-001** — Owner decision gate. Evidence: [`evidence/GOV-001.md`](evidence/GOV-001.md).
  Recorded architecture approval; OQ-01 deployment-scoped default; OQ-02/OQ-09/OQ-11
  documented defaults; OQ-03 explicitly deferred to `BASE-001`/`PERF-001` measurement.
- **BASE-001** — Reproducible baseline environment and current baseline. Evidence:
  [`evidence/BASE-001.md`](evidence/BASE-001.md); run artifacts
  [`benchmarks/results/BASE-001/20261231T094230Z/`](../../benchmarks/results/BASE-001/20261231T094230Z/README.md);
  classification [baseline.md §7](benchmarks/baseline.md#7-base-001-reproduction-results-measured-this-goal).
  Disposable PostgreSQL 18 helper under `bench/postgres18/`; `bench/v0.1`, `bench/sdk-pipeline`
  and `bench/scale` executed with raw logs stored; 25/33 historical numbers reproduced within
  ±30%, 8 marked unreproduced with deltas.
- **CORE-001** — Canonical event model and versioned domain contracts. Evidence:
  [`evidence/CORE-001.md`](evidence/CORE-001.md). Pure `EventEnvelope`/`RuleAst`/`CanonicalJson`
  types; determinism, bounds and server-owned field rejection covered by 13 RED→GREEN tests.
  Workspace check and clippy pass.
- **FMT-001** — Canonical event encoding and schema versioning. Evidence:
  [`evidence/FMT-001.md`](evidence/FMT-001.md). New pure `open-engage-formats` crate:
  `EventCodec`/`EventCodecV1` v1 wire layout with checksum, version dispatch, strict canonical
  envelope decode, 64 KiB record/32 KiB property bounds (enforced on encode and decode, with a
  bounded serializer) and tenant-field rejection; 10 RED→GREEN contract/property tests including
  unicode, extreme floats and 200 generated envelopes.
  Legacy `content_hash v1` incompatibility explicitly versioned/deferred per spec §15.
- **MIG-002** — Single versioned migration chain. Evidence:
  [`evidence/MIG-002.md`](evidence/MIG-002.md). Replaced the embedded 2,769-line DDL and duplicate
  framework migration files with 15 immutable checksummed SQL migrations under
  `crates/migrators/migrations/`, a dedicated-connection advisory-lock runner with bounded
  timeouts and transactional/nontransactional modes, fail-closed legacy/framework adoption with
  frozen pre-MIG-002 fixtures, ledger-derived `/readyz` readiness, and CLI exit-code/disabled
  command hardening. Integrated onto the goal branch at `3ea4605`; independent review approved
  after fixing the 10-row `governance_roles` adoption prefix regression and adding the
  `migrators` dependency guard.
- **FMT-005** — Row-log schema evolution and partition policy. Evidence:
  [`evidence/FMT-005.md`](evidence/FMT-005.md). Additive migration 0016 adds
  `events.partition_policy` and append-only `events.partition_maintenance_log`;
  `PartitionMaintenance::ensure_horizon` pre-creates daily partitions, bound-verifies existing
  children, drains bounded DEFAULT rows, and alerts/audits from final DEFAULT state; bounded
  `drop_expired` skips non-partitions/misbounded children and reuses rollup cleanup. Expand/
  contract migration documented with OQ-13/STO-005/LIFE-003 hold gates. Integrated at
  `12bfca5`; independent review approved after final-state alerting and bound-verification fixes.

## Quality gate results

| Gate | Result | Evidence / notes |
| --- | --- | --- |
| Owner approval of blueprint | **PASS** | `OWNER_APPROVAL.md` (2026-12-31); all ADR statuses updated |
| Blocking owner decisions recorded | **PASS** | OQ-01/02/09/11 resolved; OQ-03 deferred to measurement, not waived |
| Task graph dependency-valid | **PASS** | 80 tasks; parse/dependency/cycle check |
| Documentation links valid | **PASS** | 0 broken internal links at GOV-001 completion; BASE-001 docs/artifacts rechecked 2026-12-31 |
| Production implementation | **IN PROGRESS** | `CORE-001`, `FMT-001`, `BASE-001`, `MIG-002` and `FMT-005` complete; `CORE-004` integrated/in review with SQL-drain polish in flight; `BASE-002` and `EXP-002` in re-review |
| Baseline measurements reproduced | **PASS (with caveats)** | `BASE-001` run `20261231T094230Z`: 25/33 historical numbers reproduced within ±30%, 8 unreproduced; disposable PG18 environment documented |
| Required quality gate (`check-quality.sh required`) | **PARTIAL** | `BASE-001` host: pre-existing `cargo fmt --check` drift (12 diffs in `crates/storage`, rustfmt 1.11.0); Clippy, dependency checks, testkit lifecycle and workspace tests (570 passed/0 failed/2 ignored) pass independently; dashboard npm checks skipped (`node_modules` absent) |
| Experiments EXP-001…008 | **NOT EXECUTED** | Headless/disposable PostgreSQL 18 runs required; defaults stay provisional |
| Legacy removal | **NOT STARTED** | Gated by parity/migration tasks |

## Genuine gaps and blockers (not waived)

1. **Baseline/environment measurements:** `BASE-001` reproduced 25/33 historical numbers
   within ±30% and marked 8 unreproduced (absent historical "before" code state, two read
   p95 outliers, two reporting numbers with no committed harness); OQ-03 SLOs stay
   provisional until `PERF-001`. Pre-existing `cargo fmt --check` drift remains unfixed.
2. **Experiment-gated choices:** OQ-04…OQ-08 and EXP-001…EXP-008 remain open/provisional
   (DataFusion vs DuckDB, Parquet parameters, column chunks, Tantivy sizing, bitmaps).
3. **Open/deferred product/ops decisions:** OQ-10, OQ-12…OQ-20 are tracked in
   [`OPEN_QUESTIONS.md`](OPEN_QUESTIONS.md); none is silently waived.
4. **Migration/parity:** existing dashboard/product paths are still on legacy architecture
   until their migration tasks complete.
5. **CORE-004 criterion 2 residual:** 73 legacy production SQL sites outside
   `crates/storage`/`crates/migrators` are allowlisted (no growth allowed); closing the
   criterion fully requires draining them under `LEG-*`/`STO-*` or an explicit owner decision
   accepting the ADR-016 allowlist baseline. CORE-004's dependent tasks stay gated meanwhile.

## Resume instructions

1. Read `IMPLEMENTATION_HANDOFF.md`, `OWNER_APPROVAL.md`, this file, and `TASK_GRAPH.yaml`.
2. Recompute ready tasks from completed dependencies; do not bypass acceptance gates.
3. Finish `CORE-004` criterion 2 by integrating the reviewed SQL-drain follow-up (all
   allowlisted sites drained), integrate reviewed `BASE-002`/`EXP-002`/`EXP-001` work, and
   update evidence files and this status after each completed task.

## Stop condition

Continue executing ready tasks until the approved mission is complete or a genuine external
blocker (missing credential/infrastructure, owner-only decision, or destructive/production
authorization) prevents further progress.
