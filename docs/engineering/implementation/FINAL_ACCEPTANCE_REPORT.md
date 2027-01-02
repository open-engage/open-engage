> **Historical engineering record:** This document preserves earlier planning, test commands and results. Removed integration, database, end-to-end, contract, OpenAPI-test, fault-injection, load and benchmark checks are not current gates or current-tree evidence. Follow root `AGENTS.md` and `implementation/TEST_STRATEGY.md` for current validation.

# Final acceptance and readiness report (ACC-001)

Date: 2027-01-01. Goal branch: `desxz/goal-02-architectural-implementation`.
Status: **all 80 TASK_GRAPH tasks code-integrated (80/80 completed); final combined
verification/measured evidence deferred by explicit user-approved code-first
scope.** This report records objective status honestly; it is not an owner
sign-off or a production go-live approval.

> **Superseded status note (2027-01-01):** The historical sections below describe
> the pre-cleanup ACC-001 state and are not current acceptance evidence. The
> authoritative pre-release checklist records the subsequent cleanup, disposable
> PostgreSQL rehearsals, full workspace verification, dashboard gates, PERF-001,
> and LIFE-004 evidence. The latest independent review also found and fixed an
> expiry-upgrade scheduling gap and an ingestion transaction round-trip regression;
> their targeted verification is being recorded there. Open measurements are
> EXP-005 and PERF-002; EXP-006 is obsolete after removal of the bitmap runtime.
> No production owner sign-off is claimed.

## Evidence matrix

| Area | Milestones / tasks | Evidence artifacts | Status |
| --- | --- | --- | --- |
| Governance/baseline | GOV-001, BASE-001/002, MIG-002, CORE-004 | OWNER_APPROVAL.md, benchmarks/results/BASE-001, docs/engineering/implementation/TASK_GRAPH.yaml | completed (baseline artifacts pre-existing) |
| Contracts/formats | CORE-001, FMT-001..005, EXP-001..004/007/008 | crates/domain, crates/formats, crates/migrators baseline v1, docs/engineering/benchmarks/experimental-results.md | completed |
| Storage/compaction/erasure | STO-001..008, LIFE-001..004 | crates/storage blocks/compaction/retention/erasure, baseline SQL, docs/operations/retention-runbook.md, erasure-completion-boundary.md | completed (PG runs deferred) |
| Ingestion/identity/segmentation | ING-001..004, ID-001, SEG-001..006 | crates/engine/ingestion, identity, segments (planned/columnar/facade/bitmap), domain rule AST | completed (differential/PG runs deferred) |
| Durable processing and customer journeys | DUR-001..005, WF-002 | `crates/storage/src/durable.rs`, queue adapters, `crates/storage/src/journeys/runtime.rs`, journey recovery | Journeys active on PostgreSQL primitives; generic WF-001 prototype retired; [archive rehearsal/schema comparison passed](../../operations/upgrade-notes-validation.md#first-release-generic-workflow-archive-rehearsal-pass), with no live Journey read on archive fixture |
| Integrations | INT-001..004 | crates/storage/integration, redaction, delivery/connector bridge/adapters, provider-capability-matrix.md | completed (PG/parity runs deferred) |
| Analytics | ANA-001..005 | crates/analytics DataFusion, crates/storage projection/analytics/adapter, dashboard view adapters | completed (measured analytics comparisons deferred) |
| Search | SRCH-001..004, EXP-005/006 | crates/search immutable segments, storage search_segments, engine search_service, handlers/search.rs, experiments harnesses | completed (harness measurement deferred) |
| Lifecycle/privacy | STO-007/008, LIFE-002/003 | retention/erasure modules, verification scanner, evidence ledger, completion boundary | completed (PG saga tests deferred) |
| Product migration/legacy cleanup | PROD-001..003, LEG-001..004 | compatibility flags/coverage, dashboard guard, parity gate manifest, legacy deletion guards, single baseline schema | completed (npm/PG parity + populated upgrade deferred) |
| Reliability/security/ops/perf/scale | REL-001, SEC-001, OPS-001, PERF-001/002, SCALE-001 | testkit fault harness, security fixtures/findings, ops runbooks/SLO map, perf001 harness, sharding prototype | completed (runs/measurements deferred) |

## Invariants and gates

- SYSTEM_INVARIANTS: enforcement code and unit guards landed per task notes;
  invariant-specific PG/fault execution is part of final verification.
- FEATURE_PARITY_MATRIX F1-F16: mapped in
  `apps/openengage/tests/fixtures/product_parity_gate.json`; unresolved
  divergences = 0 (explained entries provisional until final shadow runs).
- OQ dispositions: OQ-02/OQ-11/OQ-03 provisional decisions recorded in existing
  OWNER_APPROVAL/OPEN_QUESTIONS; OQ-05/06/14/15/18 remain tracked/parametric
  (provider capability matrix, compatibility window, erasure boundary).
- Risks: no critical unowned risk added; SEC-001-R1/R2 tracked; deferred
  verification noted below blocks production acceptance until executed.

## Explicit deferred verification (must run before production sign-off)

1. Release-build full workspace tests + `cargo clippy`/rustfmt gates.
2. Fresh PostgreSQL 18 baseline migration apply + populated upgrade/rollback
   rehearsal (PROD-003) and dashboard npm unit/type/build/parity suites.
3. Fault-injection PG suite (REL-001), erasure saga crash-resume/double-complete
   and DB-backed integration suites (STO-008/LIFE-003/SRCH/segments).
4. EXP-005/EXP-006 harness measurements and PERF-001 capacity run with
   PERF-002 before/after comparison; publish measured points and validate SLO
   objectives.
5. Security adversarial HTTP/OAuth-race/PII-scan/limit suite (SEC-001-R1).
6. Restore/PITR drill on production-shaped fixture (EXP-008/LIFE-004 baseline
   exists on synthetic fixture only).

## Go/no-go recommendation

**Conditional code-complete go for final verification** — all planned
implementation tasks are integrated behind documented flags/adapters with
rollback paths and checks in place. **No-go for production/mission sign-off**
until the deferred verification list above passes and owner sign-off is
recorded in OWNER_APPROVAL.md. No fabricated measured claims or hidden waivers
are recorded.

## Final verification run (2027-01-01)

- `cargo check --workspace --tests --offline`: pass.
- `cargo test --workspace --tests --offline --no-fail-fast` against disposable
  PostgreSQL 18, single-threaded (`RUST_TEST_THREADS=1`), `CARGO_INCREMENTAL=0`,
  `CARGO_PROFILE_DEV_DEBUG=0`, `CARGO_PROFILE_TEST_DEBUG=0`,
  `RUST_MIN_STACK=16777216`: **exit 0, 110 test targets ok, 0 failed**.
- `apps/openengage`: `npm run types:check` pass; `npm run test:unit` pass
  (27 files, 272 tests).
- Fixed during final verification: event-volume projection SQL/fallback,
  legacy trigger-rollup tests migrated to projection path, erasure 12-step
  contract tests, parity corpus v5 intentional contract updates and
  feature-independent canonical hashes, wire fixture `GET /v1/search/events`,
  OAuth single-use callback test isolation, single-baseline migration history
  test, journey scheduled fanout test isolation from cron materialization.
- Still deferred: measured EXP-005/EXP-006/PERF-001/PERF-002 runs, populated
  upgrade/rollback and production-shaped restore drills, `cargo fmt --check`
  (pre-existing repo-wide drift), clippy gate.


## Pre-release refactor pass 2 (2027-01-01)

A follow-up cleanup/verification pass ran on branch
`desxz/goal-02-architectural-implementation-2` from base `e2653a6`:

- Fixed repository-wide `cargo fmt --all` drift and all workspace Clippy warnings.
- Removed rollout/compatibility flags and dead dual paths: PROD-001 capability layer,
  SEG-006 facade, SEG-003 bitmap prototype, SEG-002 columnar runtime evaluator,
  legacy drain tooling, INT-002/003 incomplete ledger-adapter cutovers and bridge
  tables, ingestion legacy batch rollback, partition maintenance v2 flag/legacy tick
  and duplicate maintenance-tick partition drops, analytics view rollback, entity
  search rollout flag, projection rollout flag, segment planner rollout flag,
  segment expiry rollout flag, identity opt-in outbox, and all durable-runtime
  rollout flags. Canonical runtime now uses planned segment evaluation, durable
  queue adapters for segments/journeys/delivery/connectors/imports/privacy,
  unified batch ingestion, always-on projections and indexed entity search.
- Moved remaining engine SQL violations into `storage::erasure::any_subject_erased`;
  fixed dependency guard (testkit self-scan exemption, reviewed duplicate baseline 53).
- Baseline schema changes (vs `HEAD`): removed
  `events.partition_policy.cutover_enabled`, `events.partition_policy.max_drops`,
  and `integration.{delivery_bridge,connector_bridge}`; schema diff on separate
  disposable PG18 databases confirmed no other object/default/constraint/index/
  function/trigger/policy/seed changes.
- Added PG-backed durable queue integration tests (delivery/connector/import/privacy
  bridge → claim → reclaim → settle/fail) and stronger ingestion receipt/guard tests.
- Full verification results are recorded in
  [`PRE_RELEASE_REFACTOR_CHECKLIST.md`](../PRE_RELEASE_REFACTOR_CHECKLIST.md):
  fmt/clippy pass; dependency+SQL-boundary guards pass; exact-final-tree
  workspace PG suite **111/111 targets ok, 1,118 passed, 2 ignored, 0 failed**;
  dashboard typecheck/unit/build pass; duplicate/queue/partition/guard tests
  pass; fresh migration lifecycle and SDK pipeline pass; PERF-001 mixed HTTP
  run, populated upgrade rehearsal and full LIFE-004 restore/PITR drill pass.
- Independent read-only reviewer subagents checked backend and app/docs/test diffs;
  findings were fixed and are recorded in the checklist.
- Executed in extension: full PERF-001 mixed HTTP run
  (`benchmarks/results/PERF-001/20270101T171235Z/`, 4,349 accepted requests,
  67,052 events in 60.7 s, 0 errors, declared admission override), populated
  upgrade rehearsal (`scripts/migrate-baseline-v1-dev-data.sh`, counts preserved,
  new binary Ready/check/HTTP verified), and full LIFE-004 restore/PITR drill
  (`benchmarks/results/LIFE-004/20270101T171055Z/`, PASS 32/32).
- Still deferred/blocked: EXP-005/EXP-006 measurements (Python `tantivy`,
  `psycopg`, `pyroaring` not installed), PERF-002 search before/after comparison
  (not in PERF-001 mix), and owner production sign-off.
