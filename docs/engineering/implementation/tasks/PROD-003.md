> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# PROD-003 — Feature parity acceptance across product matrix

- **Milestone:** M11
- **Priority:** critical
- **Owner role:** qa-engineer
- **Status:** pending (not started; research goal does not execute tasks)
- **Dependencies:** PROD-002, ID-001, WF-002, LIFE-003
- **Referenced ADRs:** ADR-022 (`docs/engineering/adr/ADR-022-migration-strategy.md`), ADR-011, ADR-013
- **Referenced specifications:** `docs/engineering/FEATURE_PARITY_MATRIX.md`, `docs/engineering/PRODUCT_CAPABILITIES.md`, `docs/engineering/implementation/TEST_STRATEGY.md`, `docs/engineering/migration/rollback-strategy.md`
- **Estimated complexity:** L

## Objective
Gate legacy removal on objective feature parity: every F1-F16 acceptance criterion passes on the new path, shadow/differential comparisons show no unexplained divergence, and operator upgrade notes are validated on a populated installation.

## Existing components affected
- `apps/openengage/tests/`: `audience_http.rs`, `dashboard_parity.rs`, `dashboard_reads.rs`, `overview_usage_http.rs`, `profile_timeline_http.rs`, `receipt_http.rs`, `sdk_pipeline.rs`, `channel_matrix_http.rs`, `channels_http.rs`, `channels_sends_http.rs`, `external_consent_http.rs`, `governance_http.rs`, `marketplace_http.rs`, `analytics_volume_http.rs`, `financial_source_http.rs`, `configuration.rs`, `runtime.rs`
- `crates/testkit` (disposable PostgreSQL, fixtures)
- `bench/sdk-pipeline`, `bench/scale`, `bench/v0.1`, `crates/contracts/fixtures/wire.json`
- All product capabilities F1-F16 (see PRODUCT_CAPABILITIES and FEATURE_PARITY_MATRIX)
- Upgrade/migration docs and rollback-strategy

## Expected new components
- Consolidated parity acceptance suite organized by F1-F16 with traceability to acceptance tests.
- Shadow/differential comparison runner + divergence ledger (explain/accepted/rejected).
- Populated-installation upgrade test harness and validated operator upgrade notes.
- Migration readiness report/checklist (evidence links, pass/fail per F1-F16 and legacy removal gate conditions).

## Scope (what must be built)
- Map each F1-F16 capability to automated end-to-end acceptance tests (HTTP + disposable PostgreSQL per migration plan) running on new path via PROD-001 adapters.
- Run/complete differential and shadow comparisons: segmentation oracle (SEG-006), ingestion receipt fixtures (ING-004), analytics golden fixtures (ANA-004), dashboard parity (PROD-002), identity/merge/unmerge, delivery/connectors/webhooks, journeys scenarios, privacy/erasure.
- Build divergence ledger: every difference classified explained (documented intentional change) or unresolved defect; no unexplained divergence allowed.
- Validate upgrade procedure on a populated installation fixture (existing schema/data -> migration chain -> new paths) using operator upgrade notes; include rollback drill evidence.
- Produce gate checklist evidence for legacy removal conditions in FEATURE_PARITY_MATRIX §Migration sequencing constraint.
- Verify legacy removal preconditions: parity tests permanently on new path, shadow agreement, rollback exercised, legacy writers disabled and queues drained/expired.

## Explicit non-goals
- No legacy removal code changes (LEG-* own); no new product features; no dashboard redesign.
- No performance guarantees beyond referencing PERF-001/benchmarks.
- No bypassing unresolved owner questions; record blockers explicitly.

## Required interfaces
- Acceptance suite entry point/target that runs full parity matrix in CI (or scheduled/populated DB job) and emits machine-readable report (per F1-F16 pass/fail/evidence).
- Divergence ledger format: capability, fixture/scenario, legacy vs new result, classification (explained/accepted/unresolved), owner, link.
- Upgrade test harness using `testkit` seeded from realistic legacy schema/data snapshot/fixtures.

## Data model requirements
- No production schema changes in this task.
- Test fixtures cover all F1-F16 data shapes: events/identities/merges/late events/static lists/snapshots/consents/suppression/delivery states (BASE-002 corpus reused).
- Upgrade fixture represents populated legacy DB (existing tables/migrations/data) and verifies fresh-vs-upgrade path parity (MIG-002).
- Evidence artifacts stored with configuration/commit metadata; no PII/secrets.

## Correctness invariants
- Invariants verified across parity: INV-D1/D2/D3, INV-C1-C5, INV-I1-I4, INV-R1-R4 per SYSTEM_INVARIANTS.
- YAML acceptance: every F1-F16 acceptance test in FEATURE_PARITY_MATRIX passes on new path; shadow/differential comparisons have no unexplained divergence; operator upgrade notes validated on populated installation.

## Implementation requirements
- Reuse BASE-002 parity corpus/oracle harness; expand coverage mapping to F1-F16.
- Run tests on new path with flags cut over, not only legacy; tests must fail if adapter falls back unexpectedly.
- Differential runners must be non-mutating on production paths (disposable DB/shadow reads) and compare semantics including error/availability states.
- Populated upgrade test validates migration commands, downtime/rollback steps, data integrity checks, and operator notes accuracy.
- Gate report must be objective/reproducible; unresolved divergences block legacy removal.

## Error handling requirements
- Test failures/harness errors fail gate loudly with artifacts; no waiving without documented owner acceptance.
- Divergence classification requires justification; unexplained = failure.
- Upgrade failure must preserve rollback path and report diagnostics.

## Concurrency requirements
- Parity tests handle identity merge concurrency, concurrent ingestion/dedupe, worker leases/fencing as relevant per capability (reuse fault/concurrency fixtures).
- Upgrade test safe on disposable DB; no production concurrency assumptions changed.

## Resource constraints
- Suite runtime/CI cost bounded via test grouping/parallel disposable DBs; populated upgrade fixture size configurable.
- No unbounded benchmark data in CI; use representative fixture sizes.

## Security requirements
- Tests include authz/permission matrix and privacy/erasure checks (coordinate SEC-001).
- Fixtures contain no real PII/secrets; redaction assertions on logs/responses where relevant.
- Gate report does not leak sensitive data.

## Migration requirements
- This task is the migration gate: executes upgrade notes and validates rollback strategy on populated fixture.
- Evidence recorded in migration docs/status; legacy removal tasks (LEG-001..004) require this gate passage.
- Upgrade notes updated based on findings and reviewed by operator/SRE.

## Observability requirements
- CI/gate report includes pass/fail matrix, divergence counts, upgrade timings/evidence; link to OBS metrics where applicable.
- No new production telemetry required.

## Test requirements
- Unit tests: fixture/corpus integrity, divergence classifier, report generation.
- Integration tests: full F1-F16 acceptance suite on new path; differential/shadow runs; populated upgrade test; rollback drill.
- Failure/fault tests: intentional injected divergence detected/fails gate; upgrade interruption/rollback verified; unavailable backend error states preserved.
- Benchmark requirements: upgrade and any timing observations recorded per methodology; no fabricated parity metrics.

## Acceptance criteria
- Every F1-F16 acceptance test in FEATURE_PARITY_MATRIX passes on new path.
- Shadow/differential comparisons have no unexplained divergence.
- Operator upgrade notes validated on a populated installation.

## Rollback strategy
- Gate is verification; failures block cutover/legacy removal. Rollback strategy validated during populated upgrade test and documented in rollback-strategy.

## Legacy removal requirements (if any)
- Sets gate/preconditions for LEG-001..004; does not remove legacy itself.

## Review requirements
- architecture: traceability coverage, gate objectivity, harness isolation from production paths.
- product: all capabilities/UX semantics preserved incl. states.
- reliability: invariants/concurrency/fault coverage, upgrade/rollback validation.

## Known risks
- R-10 (migration divergence/lost events), R-12 (segmentation semantic drift), R-11 (dashboard drift), R-20 (unresolved owner decisions blocking gate).

## Blocking questions
- OQ-13 (legacy data backfill vs expiry) affects upgrade/parity historical data scope.
- OQ-14 (compatibility window) affects when gate permits route/worker removal.
- OQ-20 (historical rollup accuracy) affects analytics parity acceptance.

## Evidence / references
- `docs/engineering/FEATURE_PARITY_MATRIX.md`, `docs/engineering/PRODUCT_CAPABILITIES.md`, `docs/engineering/implementation/TEST_STRATEGY.md`, `docs/engineering/migration/rollback-strategy.md`, ADR-022, SYSTEM_INVARIANTS, TASK_GRAPH.yaml PROD-003.
