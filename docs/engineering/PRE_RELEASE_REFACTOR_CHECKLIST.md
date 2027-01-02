# Pre-release refactor checklist (goal-02 implementation, active pass 15)

> **Validation policy update:** This checklist preserves earlier pass notes as
> historical records. Their integration, database, contract, OpenAPI, fault-injection,
> end-to-end, benchmark, load, and full-workspace commands are not current instructions
> or current-tree evidence. The root `AGENTS.md` and
> [`implementation/TEST_STRATEGY.md`](implementation/TEST_STRATEGY.md) now govern
> validation. Run only affected lightweight unit tests and targeted static/compile
> checks when needed; do not restore removed test or benchmark harnesses.

Date: 2027-01-02. Branch: `desxz/goal-02-architectural-implementation-2`.
Base: `e2653a6` (prior goal-02 code-complete, final verification deferred).
This file is the persistent checklist for the pre-release cleanup, verification,
and review pass. It is updated after every verified change.

> **Current status (2027-01-02):** The unit-only testing policy is now recorded
> in root `AGENTS.md` and `implementation/TEST_STRATEGY.md`; external-service,
> database, end-to-end, contract, OpenAPI-test, fault-injection, load and
> benchmark suites and their dedicated infrastructure have been removed. The
> previous pass notes below are historical. The broad subsystem refactor remains
> in progress; this checklist does not claim release readiness.

`PRODUCTION_MODULE_CHECKLIST.csv` is the persistent file-level ledger for the
Rust, TypeScript/JavaScript, Kotlin and Swift production and test-support files
under `crates/`, `apps/` and `sdks/`. It keeps removed paths as disposition
records. Status is conservative: files without independent review remain
`pending`, even when a targeted unit test passed. Update the ledger when files
are added, deleted, reviewed or changed materially.

## Baseline failures (measured on base `e2653a6`, disposable PostgreSQL 18)

| Check | Baseline result | Status |
| --- | --- | --- |
| `cargo fmt --all -- --check` | FAIL: 7,968 diff lines (rustfmt 1.11) | fixed (`cargo fmt --all`; rechecked pass) |
| `cargo clippy --workspace --all-targets -- -D warnings` | FAIL: storage 121 lib + 8 test errors, then analytics/engine/app/tests blocked | fixed (all targets pass) |
| `cargo check --workspace --tests --offline` | PASS | rechecked |
| `cargo test --workspace --tests --offline --no-fail-fast` (PG18, single-threaded, base code) | 109/110 targets ok, 1 failed: `open-engage-sdk --test outbox_pg` (5 tests failed only because `psql` is absent on PATH; passes with `OPENENGAGE_PSQL` docker wrapper) | environmental blocker resolved; full rerun after edits pending |
| Dashboard `npm ci`, `npm run types:check`, `test:unit` (27 files/272 tests), `build` | PASS | PASS on base code |
| `scripts/check-dependencies.sh` / SQL boundary | FAIL at base: testkit crate scanned as production, duplicate baseline 44 vs actual 53 (same 53 in `HEAD` lockfile; guard had not been run after prior tasks), 3 SQL-boundary sites in `metrics.rs`/`ingestion/batch.rs`/`ingestion/records.rs` | fixed: testkit crate exempted, duplicate baseline reviewed to 53 with explanation, SQL moved to `storage::erasure::any_subject_erased` and log field renamed; both guards pass |
| Deferred from prior goal | EXP-005/006, PERF-001/002, populated upgrade/rollback + restore drill | tracked below |

## Workspace inventory (crates, ownership, dependencies)

| Crate / app | Role / data ownership | Direct workspace deps | Cleanup notes |
| --- | --- | --- | --- |
| `crates/domain` | Pure rule AST/plan vocabulary, channel catalogue, scopes | none (pure) | keep pure; no I/O |
| `crates/contracts` | `/v1` wire DTOs, problem details, limits/config | none (pure) | remove obsolete fixtures when adapters removed |
| `crates/formats` | Canonical event codec, Parquet blocks, promoted columns | domain | unchanged |
| `crates/search` | Immutable search segment builder/query | domain | unchanged |
| `crates/analytics` | DataFusion engine, block/PG providers | domain, storage | removed dead columnar segmentation module (`segments.rs`) and engine dependency |
| `crates/storage` | ALL SQL; repositories per domain; durable runtime; projections/retention/erasure | domain, migrators | legacy drain tooling removed; dead query paths removed |
| `crates/migrators` | Single baseline migration `0001_initial_schema.sql`, checksummed runner | none | baseline edits require fresh-vs-old schema comparison |
| `crates/engine` | Use cases + workers: ingestion, identity, segments, journeys, delivery, connectors, security, imports, workflows, accounts, maintenance | domain, contracts, storage, search, connectors | removed analytics dep with dead columnar evaluator; flags/facades removed |
| `crates/connectors` | Provider/channel adapters, marketplace partners, OAuth, webhooks | domain, contracts | unchanged |
| `crates/testkit` | Disposable PG databases, fault harness, replay/clock helpers | storage, migrators | test-only; never imported by production sources |
| `crates/open-engage-sdk` (`sdks/server-rust`) | Synchronous server SDK/outbox example | contracts | unchanged |
| `apps/openengage` | HTTP/Inertia/console/CLI/workers wiring | all crates | remove dead compatibility layer; simplify startup flags |

## Runtime paths (worker/HTTP) and data ownership

| Path | Entry point | Owns | Legacy path at audit start | Current disposition |
| --- | --- | --- | --- | --- |
| HTTP `/v1/*` | `routes/api.rs` handlers | public contract | PROD-001 `compatibility.rs` flag layer (unused by handlers) | dead compatibility layer removed; current route contracts have no adapter layer |
| Batch ingestion | `handlers/ingest.rs` -> `engine::ingestion::unified` | events/dedupe/signals/dirty/outbox | `OPENENGAGE_INGEST_LEGACY_ENDPOINTS` rollback; legacy batch fn kept for tests | single unified path; rollback branch removed; characterization test covers receipts and replay |
| Single ingest | `handlers/ingest.rs` -> `ingest_single` | events/dedupe/signals/dirty | shared record path, not dual execution | retained as its distinct receipt contract; no duplicate batch path |
| Segments worker | `app.rs` -> `segments::tick_with_batch` | `segments.*`, durable tasks | runtime/planner flags, `SegmentsFacade`, dirty queue and expiry sweep | durable queue plus planned evaluator are canonical; dirty queue schema and selection flags removed |
| Journeys worker | `app.rs` -> `journeys::tick_with_batch` | `journeys.*`, ops tasks/outbox | legacy mode selection and experimental WF-002 generic-runtime bridge | durable Journeys adapter is canonical; dashboard/API remain; no dependency on generic WF-001 |
| Delivery worker | `app.rs` -> `delivery::tick_with_batch` | `delivery.*`, send ledger, outbox | runtime/ledger flags and bridge adapters | durable queue adapter is canonical; incomplete ledger bridge removed |
| Connectors worker | `app.rs` -> `connectors::tick_with_batch` | `delivery.connector_*`, webhook outbox | runtime/ledger flags and bridge adapters | durable queue adapter is canonical; incomplete connector bridge removed |
| Privacy worker | `app.rs` -> `security::tick` | `identity.deletion_*`, PII vault, retention | runtime selection flag | durable queue adapter is canonical; recovery and retry policies remain |
| Import worker | `app.rs` -> `import_engine::tick` | `app.import_*` | runtime selection flag | durable queue adapter is canonical; recovery and retry policies remain |
| Generic WF-001 workflow | no current production entry point | former `workflow.*` | default-off generic `WorkflowRuntime` | orphaned prototype removed from code and fresh schema; old development schema is archived as `workflow_legacy` by the guarded upgrade script |
| Analytics/role workers | `app.rs` + bin roles | analytics, compaction, backfill, retention, projections | projection rollout flag | projections run on analytics/worker roles; compaction, backfill and retention retain operational cadence/configuration |
| Partition maintenance | `engine::maintenance::maintain_event_partitions` | `events.events` partitions | policy v2 rollout flags and deletion in maintenance tick | maintenance pre-creates horizon/drains DEFAULT; retention lifecycle alone owns partition deletion |
| Dashboard reads | `storage::dashboard` / `storage::search` | read models | analytics-view rollback and entity-search rollout flag | projection metadata and indexed entity search are canonical |
| Event search | `handlers/search.rs` -> `engine::search_service` | `search.*` segments | search rollout flag | indexed search is canonical; an explicit degraded result remains when no visible search segment exists |
| Identity outbox | `storage::identity::enqueue_identity_outbox` | `ops.outbox` | opt-in write with no consumer | unused write path removed; identity merge behavior stays transactional |
| Legacy drain tooling | `storage::legacy_drain` | none (operator tooling, no callers) | dead module | module removed |
| Segment cutover facade | `engine::segments::facade` | none (no handlers call it) | dead module + cutover flag | facade and flag removed |

## Duplication / cleanup candidates found at start (disposition below)

1. `apps/openengage/src/compatibility.rs` (PROD-001 capability flag layer) was never
   wired into handlers; only startup validation + its own unit tests used it. Removed,
   together with `crates/contracts/fixtures/compat_groups.json`. **Done.**
2. `crates/engine/src/segments/facade.rs` (`SegmentsFacade`, shadow comparison,
   `OPENENGAGE_SEGMENTS_CUTOVER`) is re-exported but has no production caller. Remove.
3. `crates/storage/src/legacy_drain.rs` is exported but no binary/CLI/worker calls it.
   Its queue tables are still live until the LEG-002 cutover, so removal must keep
   the operator procedure documented in `docs/engineering/migration/` rather than
   silently dropping the check; remove dead code and update docs.
4. `storage::dashboard` legacy SQL meta fallback behind default-on
   `OPENENGAGE_ANALYTICS_VIEW_ADAPTER`: remove flag + fallback branch.
5. `engine::ingestion::unified` endpoint rollback helper + HTTP legacy batch branch
   behind `OPENENGAGE_INGEST_LEGACY_ENDPOINTS`: remove; legacy engine batch function
   remains only if tests/benchmarks still use it (or migrate callers).
6. `maintenance::ensure_event_partitions` legacy 3-day path + `partition_policy.cutover_enabled`
   flag: cut over to `PartitionMaintenance` horizon/drain; retention lifecycle owns deletion;
   remove legacy column/flag.
7. `storage::search::QueryMode` legacy vs indexed + env flag; `engine::search_service`
   flag default off; `engine::projection` flag default off. Cut over or justify as
   operational config.
8. `engine::segments::planned` `EvaluatorMode` legacy default + `OPENENGAGE_SEGMENT_PLANNER`
   / `OPENENGAGE_SEGMENT_COLUMNAR`; per-segment `planner_mode` rollback column. Cut over
   global default first, keep differential oracle only in tests.
9. Durable runtime cutover flags (`JOURNEY`, `DELIVERY`, `CONNECTOR`, `IMPORT`,
   `PRIVACY`, `LEDGER`): new adapters bridge legacy rows; flip defaults and remove
   legacy branches/queues once targeted PG tests pass.
10. Experiments EXP-005/006 remain unmeasured (missing Python `tantivy`/`psycopg`/
    `pyroaring`); the dead bitmap/columnar runtime toggles were removed and only
    planner explanation hooks remain in the pure domain planner.

## Migration checklist

- Single baseline: `crates/migrators/migrations/0001_initial_schema.sql` (checksummed
  in `app.schema_migrations`). Any baseline edit requires a disposable DB comparison
  of old vs new catalog (tables, columns, types, defaults, constraints, indexes,
  functions, triggers, policies, seeds) and explicit difference notes.
- Verify fresh `migrate --force` on disposable PG18 after any schema edit.
- Never reset a non-disposable database.


## Cleanup log (verified changes)

1. Formatting: `cargo fmt --all` cleared all 7,968 baseline diff lines.
2. Clippy: fixed all workspace `-D warnings` errors across storage, analytics, engine,
   app (`CacheLookup` boxed/allow, type aliases, iterator clippy, test lint allows,
   `?`/redundant-closure cleanup). Removed dead `process_webhook_for_ledger`.
3. Removed dead PROD-001 compatibility layer: `apps/openengage/src/compatibility.rs`,
   `crates/contracts/fixtures/compat_groups.json`, startup validation call.
4. Removed dead SEG-006 `SegmentsFacade` module, exports, and `OPENENGAGE_SEGMENTS_CUTOVER`;
   canonical global evaluator is `EvaluatorMode::Planned` (removed
   `OPENENGAGE_SEGMENT_PLANNER`), per-segment `planner_mode` retained for stored
   data/oracle parity.
5. Removed dead SEG-003 bitmap module and `OPENENGAGE_SEGMENT_BITMAP` (planner never
   dispatched it; EXP-006 measurement still deferred).
6. Removed dead `legacy_drain` module (no CLI/worker callers; adapters bridge legacy
   queues automatically).
7. Removed incomplete INT-002/INT-003 dual ledger cutover paths and flags
   (`OPENENGAGE_DELIVERY_LEDGER_ENABLED`, `OPENENGAGE_CONNECTOR_LEDGER_ENABLED`,
   `OPENENGAGE_INTEGRATION_LEDGER_ENABLED`), `delivery/ledger_adapter.rs`,
   `connectors/ledger_adapter.rs`, storage `delivery/ledger_bridge.rs`; dropped the
   now-unused `integration.delivery_bridge` / `integration.connector_bridge` tables from
   the baseline schema. Legacy `send_ledger`/job/connector paths remain authoritative and
   preserve channel routing/refresh/webhook behavior; unified integration runtime library
   remains for its tests/future work (not wired into workers).
8. Ingestion: removed `OPENENGAGE_INGEST_LEGACY_ENDPOINTS` and the HTTP legacy batch
   branch; `/v1/batch` always uses the unified `PgIngestor`. Rewrote
   `tests/ingestion_flag.rs` as canonical wire/side-effect characterization (sets the
   removed env var to prove it is ignored; verifies v2/v1 receipts, replay/dedupe,
   outbox keys, PII stripping).
9. Partition maintenance: removed `OPENENGAGE_PARTITION_POLICY_V2`, legacy 3-day
   `ensure_event_partitions`/lookahead path, `events.partition_policy.cutover_enabled`,
   and `max_drops` (deletion duplicated the retention lifecycle); tick runs only
   `PartitionMaintenance::ensure_horizon` + DEFAULT drain/alert. Raw partition expiry is
   owned solely by `ops.retention_*` jobs with policy/legal-hold/backfill safety guards.
   Updated `partition_policy` integration tests.
10. Entity search: removed `OPENENGAGE_ENTITY_SEARCH_INDEXED`; `EntitySearch::new` always
    uses the indexed derived-table path (legacy constructor retained only as
    `#[doc(hidden)]` differential oracle). Updated error-contract tests.
11. Dashboard analytics views: removed `OPENENGAGE_ANALYTICS_VIEW_ADAPTER` legacy SQL
    metadata fallback; views always report projection freshness metadata.
12. Projections: removed `OPENENGAGE_PROJECTIONS_ENABLED`; projection refresh tick always
    runs for worker/analytics roles; worker/all-in-one readiness requires its beat and
    `worker_statuses()` exposes `projections`.
13b. Removed the dead SEG-002 columnar segmentation execution path: deleted
    `crates/analytics/src/segments.rs`, `OPENENGAGE_SEGMENT_COLUMNAR`, engine columnar
    branches and `open-engage-analytics` engine dependency, and dead storage columnar
    snapshot helpers (`crates/storage/src/segments/columnar.rs`, `analytics_read` methods).
    Planner strategy hooks remain in `crates/domain` for explanation tests.
13c. Added durable queue adapter PG integration coverage
    (`crates/engine/tests/durable_queues.rs`): bridge, claim, lease expiry reclaim,
    re-claim attempt increment, completion/failure for delivery, connector, import and
    privacy adapters. Added projections to `worker_statuses()` so readiness failure is
    visible in status/metrics.
13. Durable runtime defaults: app now always uses durable queue adapters for segments,
    journeys, delivery, connectors, imports, privacy and the planned segment evaluator
    (`SegmentRuntime::Durable`, `JourneyRuntime::Durable`, `DeliveryRuntime::Durable`,
    `ConnectorRuntime::Durable`, `ImportQueueRuntime::Durable`, `PrivacyRuntime::Durable`).
    Removed rollout flags `OPENENGAGE_SEGMENT_RUNTIME_ENABLED`,
    `OPENENGAGE_JOURNEY_RUNTIME_ENABLED`, `OPENENGAGE_JOURNEY_WORKFLOW_ENABLED`,
    `OPENENGAGE_WORKFLOW_RUNTIME_ENABLED` (generic worker wiring was already removed
    at this pass; its orphaned runtime/library and benchmark entry point were retired
    in pass 8), and per-subsystem `*_RUNTIME_ENABLED` flags.
    Queue adapters bridge legacy rows idempotently on each tick.
14. Search: removed `OPENENGAGE_SEARCH_ENGINE_ENABLED`; event search always attempts
    visible segments and falls back explicitly (`degraded=true`) when none exist.
15. Identity: removed unused opt-in `OPENENGAGE_IDENTITY_OUTBOX` writes (no consumer;
    identity merges/features remain transactionally consistent).
16. Segment expiry: removed `OPENENGAGE_SEGMENT_EXPIRY_DUE` and the per-segment
    `expiry_mode` selector. The bounded due-time scheduler is the canonical
    expiry path; its absent-event behavior is characterized by the planner tests.
17. Active docs updated for removed flags/paths; added production-source guard test
    `pre_release_rollout_flags_and_dead_adapters_are_removed` in
    `apps/openengage/tests/legacy_removal_guards.rs` scanning all crate/app/sdk `src`
    trees (excluding test-only files), including the removed per-subsystem runtime flags,
    deleted analytics columnar module, storage columnar helper and compatibility files.
18. Strengthened `apps/openengage/tests/ingestion_flag.rs`: server runs `serve-api`
    role (removes worker/dirty-queue race), asserts full 6-result v2 receipt statuses/codes,
    replay v1/r2 shape and outbox/dedupe/PII invariants; removed legacy env var is set to
    prove it is ignored.
19. Product parity gate: renamed `new_path_flag` to `active_path` (no rollout flags
    remain), pointed F16 divergence at `crates/contracts/fixtures/wire.json`, and added a
    guard that path-shaped ledger fixtures exist.

## Baseline schema comparison evidence

Compared old (`git show HEAD:crates/migrators/migrations/0001_initial_schema.sql`) and
new baseline on separate disposable PostgreSQL 18 databases (`oe_schema_old`,
`oe_schema_new`), applied with `psql -v ON_ERROR_STOP=1`, dumped with
`pg_dump --schema-only --no-owner --no-privileges`. Diff contained only:

- removed columns/comments `events.partition_policy.cutover_enabled` and
  `max_drops` (table comment updated)
- removed tables/comments/indexes/FKs `integration.delivery_bridge`,
  `integration.connector_bridge`
- pg_dump random `\restrict` nonce lines

Everything else (all schemas, tables, columns, types, defaults, constraints, indexes,
functions, triggers, policies, seeds) is identical. Fresh migration is exercised by
`TestDb::fresh()` in the integration suites below.

Pass 3 re-ran the comparison on fresh disposable PG18 databases
(`oe_schema_old2` from `HEAD` baseline vs `oe_schema_new2` from current baseline;
`/tmp/schema_diff.pass3.txt`). In addition to the pass-2 removals, the diff now
contains only: dropped `segments.segment_defs.planner_mode`/`expiry_mode`
columns/checks, dropped `segments.segment_dirty_users` table/indexes/PK/fillfactor,
and dropped `segments.sweep_cursor` table/PK/FK; no other catalog object differs.
The data-preserving delta script was rehearsed on `oe_dev_upgrade_p3`
(segment definition + pending dirty row): row preserved, dirty row migrated to
one `segment.dirty_user` task, legacy tables/columns absent, ledger checksum
updated to the current baseline `65511f5f24a14387a73c701f0fb0ee4d70a59988042da7985fd70b4ca3caab00`.


## Targeted test evidence after cleanup

- `cargo test -p open-engage-engine --test partition_policy`: 8 passed (fresh baseline
  migration, horizon/drain tick without maintenance-tick deletion, policy defaults).
- `cargo test -p open-engage-engine --test entity_search`: 10 passed (canonical indexed
  path ignores removed env; sanitized errors; parity oracle retained).
- `cargo test -p open-engage-engine --test durable_journeys --test durable_segments
  --test side_effect_ledger --test partition_policy`: all passed.
- `cargo test -p open-engage-storage --lib`: 66 passed.
- `cargo test -p open-engage-sdk --test outbox_pg` with `OPENENGAGE_PSQL` docker wrapper:
  5 passed (baseline environmental failure resolved).
- `cargo test -p openengage --test ingestion_flag --test audience_http --test
  analytics_volume_http --test overview_usage_http --test dashboard_reads --test runtime
  --test role_flags`: all passed after durable default cutover and canonical batch test
  update (dirty queue assertion now checks durable `ops.tasks` rows).
- `cargo test -p open-engage-engine --test segment_planner`: 25 passed.
- `cargo test -p openengage --test legacy_removal_guards --test product_parity_gate`:
  3 + 2 passed.
- `./scripts/check-dependencies.sh`: dependency/SQL-boundary checks pass.


## Remaining environment switches (reviewed)

After the cleanup there are no rollout/compatibility flags (`*_RUNTIME_ENABLED`,
`*_LEDGER_ENABLED`, `*_LEGACY_ENDPOINTS`, `OPENENGAGE_COMPAT_*`, `*_PLANNER`,
`*_CUTOVER`, `*_VIEW_ADAPTER`, `*_INDEXED`, `*_PROJECTIONS_ENABLED`,
`*_WORKFLOW_ENABLED`, `*_EXPIRY_DUE`, `*_COLUMNAR`, `*_BITMAP`,
`*_IDENTITY_OUTBOX`, `PARTITION_POLICY_V2`) in production sources. Remaining
switches are operational policy/configuration and remain intentional:

- `OPENENGAGE_COMPACTION_ENABLED`, `OPENENGAGE_BACKFILL_ENABLED`,
  `OPENENGAGE_RETENTION_ENABLED`: destructive lifecycle jobs stay opt-in until
  operator policy/retention holds are decided (OQ-13/LIFE-002); tuning knobs
  bounded and validated.
- `OPENENGAGE_DECOMPRESSION_ENABLED`: opt-in request decompression (policy).
- `OPENENGAGE_INGEST_ADMISSION_DISABLED`, token-bucket/in-flight/queue limits,
  `OPENENGAGE_SCHEDULER_DISABLED`, `OPENENGAGE_DEV_MODE`: emergency/policy/dev
  controls; defaults preserve safety (admission enabled, scheduler enabled).
- Database pool/timeouts/work_mem/analytics/search memory/cache limits, KDL,
  export/import dirs, provider credentials/endpoints, webhook SSRF allow/deny,
  `OPENENGAGE_PUBLIC_URL`, `OPENENGAGE_PUBLIC_BASE_URL`,
  dedupe TTL: deployment configuration, not migration flags.
- Raw-event retention comes only from `ops.retention_policies`; ingestion, imports,
  journey/segment validation, dashboard limits and purge now use the same validated
  whole-day value. `OPENENGAGE_RAW_RETENTION_DAYS` is removed.
- Partition maintenance uses the policy row
  (`events.partition_policy.horizon_days/max_default_moves`) plus integer env
  overrides; bounded/defaulted. Retention lifecycle owns expired partition deletion.

Pass 2 retained some legacy enum variants/modes for test/oracle coverage; pass 3
removed those runtime enums, modes, obsolete segment queues and duplicate
ingestion/search adapters (see pass 3 below). Frozen golden replay helpers are
test-only; production uses one canonical path per subsystem.


## Independent reviewer pass (2026-01-01)

Two read-only reviewer subagents inspected the diff (backend: crates/app/migrations,
and app/frontend/docs/tests). Self-review was also performed while applying fixes;
the reviewer pass is separate from implementation.

Fixed findings:
1. **P1 data loss risk** — removed unconditional maintenance-tick `drop_expired`
   (which bypassed retention policy/holds while compaction is opt-in); retention
   lifecycle is now the single owner of raw partition deletion. Removed duplicate
   `drop_expired` API/`max_drops` config/tests; updated schema comparison.
2. **P1 checklist expiry contradiction** — corrected the historical cleanup row to
   match the current unconditional due-time scheduler; no legacy sweep or per-segment
   expiry selector remains.
3. **P2 columnar removal undocumented** — updated checklist/active docs/schema comments
   and removed dead storage columnar helpers; engine dependency on analytics removed.
4. **P2 durable adapters untested** — added `durable_queues.rs` PG tests covering
   delivery/connector/import/privacy bridge → claim → reclaim → settle/fail (4/4 pass).
5. **P2 connector recv omission** — verified durable adapter reclaim uses
   `recover_connector_row_tx` for bridged tasks; legacy `recover_connector_work` only
   handles unbridged rows (no action needed; behavior documented).
6. **P3 projection readiness hidden** — added `projections` to `worker_statuses()`.
7. **P3 ingestion test race/weak assertions** — serve-api role + full receipt assertions.
8. **P3 guard gaps** — guard scans all production src trees (excluding test files), bans
   all removed flags, checks deleted files; added `OPENENGAGE_PARTITION_MAX_DROPS`.
9. **Product parity fixture** — renamed rollout-shaped field, real wire fixture path,
   path-existence guard.
10. **Docs** — updated `upgrade-notes-validation.md`, `rollback-strategy.md`,
    `segmentation-cutover.md`, archived oracle note, task docs (FMT-005/ING-004/SEG-006),
    baseline schema comments (planner/INT-002/INT-003).
11. **Dependency guard baseline** — verified `HEAD` lockfile already has 53 duplicates;
    documented reviewed categories instead of silently masking growth; testkit exemption
    covers its own drill binary.
12. **Stale test name** — renamed partition policy default test.

Reviewer-verified clean: frontend has zero diff; route/handler contract shapes
unchanged beyond intended flag removal; SQL boundary clean; migration diff exactly
intended; storage queue adapter logic unchanged; README links valid.

Second verification pass (both reviewers) confirmed the fixes above and reported
small residual doc/comment leftovers, all fixed:
- restored `analytics_read::query_table` doc comment (removed transaction_timestamp comment)
- removed unused `DEFAULT_MAX_DROPS`, updated storage maintenance hold/comment text
- updated partition_maintenance_log comment for historical `dropped` rows
- removed checklist stale `max_drops`/11-test lines; updated CURRENT_STATE and
  storage-engine spec partition ownership wording; dashboard-migration planner text
- product parity guard now requires every ledger fixture to be a real repo path
- extended durable delivery test with attempt-exhaustion dead-letter path
- End-to-end HTTP suites (channels/sends, marketplace/connectors, imports, privacy,
  consent) passed in the full workspace run with the new durable default runtime,
  complementing the adapter-level PG tests.
Remaining disclosed verification gap: populated production-shaped upgrade/rollback/
restore drill and EXP-005/006/PERF-001 full measurements (external tooling/scope).


## Verification results (final)

Environment: disposable PostgreSQL 18.7 container (`oe-pg18`, port 55432),
Rust 1.100/Clippy, Node 25.8; `OPENENGAGE_TEST_DATABASE_URL` pointed only at
disposable test databases. SDK `outbox_pg` used `OPENENGAGE_PSQL` wrapper to the
same disposable container (system `psql` is not installed on the host).

| Gate | Command | Result |
| --- | --- | --- |
| Formatting | `cargo fmt --all -- --check` | PASS |
| Clippy | `cargo clippy --workspace --all-targets --offline -- -D warnings` | PASS |
| Compile | `cargo check --workspace --tests --offline` | PASS |
| Dependency + SQL boundary | `./scripts/check-dependencies.sh` | PASS (12 packages, 53 reviewed duplicates, 0 SQL sites outside storage, 24 checker tests) |
| Full workspace + PG integration | `cargo test --workspace --tests --offline --no-fail-fast` on exact final tree (`CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 RUST_TEST_THREADS=1`) | **PASS: exit 0, 111 test targets ok, 1,118 passed, 2 ignored, 0 failed** (exit log `/tmp/workspace_tests_final3.out`; includes `durable_queues` 4/4, `bench_smoke`, `sdk_pipeline`, `testkit lifecycle`, all HTTP integration suites) |
| Dashboard | `npm ci`; `npm run types:check`; `npm run test:unit`; `npm run build` | PASS (27 files / 272 tests; production build ok; zero JS diff) |
| SDK PostgreSQL suite | `cargo test -p open-engage-sdk --test outbox_pg` with psql wrapper | PASS 5/5 |
| Durable queue adapters | `cargo test -p open-engage-engine --test durable_queues` | PASS 4/4 (delivery, connector, import, privacy; includes delivery attempt-exhaustion dead-letter) |
| Partition maintenance | `cargo test -p open-engage-engine --test partition_policy` | PASS 8/8 (fresh migration, horizon, DEFAULT drain, no maintenance-tick drop) |
| Benchmark smoke | included in workspace suite (`bench_smoke` test) | PASS 1/1 (`bench/v0.1` semantic contracts: empty/duplicate seed/preview/missing error; no timing baseline stored by fixture) |
| SDK pipeline | included in workspace suite (`sdk_pipeline` test) | PASS (manifest, checker, real HTTP pipeline against disposable PG) |
| Fresh + repeat migration lifecycle | included in workspace suite (`testkit lifecycle`) | PASS |
| Post-fix targeted retests | guard/product parity/durable queue/analytics lib; final exact-tree full suite above | PASS (3/3, 3/3, 4/4, 4/4, full 111/111) |
| Final fmt/clippy/deps/dashboard on exact tree | `cargo fmt --all -- --check`; `cargo clippy --workspace --all-targets --offline -- -D warnings`; `./scripts/check-dependencies.sh`; `npm run types:check && npm run test:unit && npm run build` | PASS (clippy exit 0, deps 24 checker tests ok, 27 files/272 tests, build ok) |
| PERF-001 full mixed HTTP | `python3 bench/perf001/run.py --base-url http://127.0.0.1:18080 --duration 60 --concurrency 16 --reporting-concurrency 2` against release binary + disposable PG18 | PASS exit 0: 4,349 accepted + 218 dup + 234 invalid, 0 errors; 67,052 events; 71.63 req/s; p50 116.6 ms / p95 612.2 ms / p99 1,343.6 ms; artifact `benchmarks/results/PERF-001/20270101T171235Z/` |
| Populated upgrade rehearsal | old baseline + ledger + 8-table seed on disposable `oe_dev_upgrade`; `scripts/migrate-baseline-v1-dev-data.sh`; release binary migrate:status/check + HTTP readyz/profile/segment | PASS: counts preserved (2,2,1,1,1,1,1,1), old columns/tables removed, checksum updated, second run refused exit 3, new binary Ready v1 & HTTP reads preserved rows |
| Full restore/PITR drill | `python3 experiments/LIFE-004/run.py --mode full --binary target/debug/life004-drill --pg-container oe-pg18-life004 --pg-port 55520` | **PASS 32/32** artifact `benchmarks/results/LIFE-004/20270101T171055Z/` (PITR 1.373 s, latest 1.976 s, logical 2.312 s, faults detected, reader/resume/compaction green) |

### Verification extension: PERF-001, populated upgrade, restore/PITR drill (2027-01-01)

- **PERF-001 full mixed HTTP run**: fixed `bench/perf001/run.py` to use real
  routes/payloads (`/v1/track`, `/v1/batch`, `/v1/analytics/event-volume`,
  `/v1/segments`, `/v1/messages`), bounded batches to the 512 KB cap, and
  tracked reporting errors. Release binary built (`cargo build --release --locked
  -p openengage --bin openengage`, 9m20s). Recorded artifact
  `benchmarks/results/PERF-001/20270101T171235Z/`: 60.7 s, 16 ingest + 2
  reporting concurrency, disposable PG18.7, `OPENENGAGE_INGEST_ADMISSION_DISABLED=true`
  (declared), 4,349 accepted + 218 duplicates + 234 invalid rejects, 0 errors;
  67,052 event rows, DB 300 MB; accepted request rate 71.63/s; ack p50 116.6 ms,
  p95 612.2 ms, p99 1,343.6 ms; 10 metrics samples. Baseline comparison: no
  prior measured PERF-001 point; historical engine-only sequential baseline was
  8,415 events/s. Capacity/SLO tiers remain modelled; OQ-03 unresolved. Recorded
  in `docs/engineering/benchmarks/capacity-model.md`.
- **Populated upgrade rehearsal**: disposable `oe_dev_upgrade` created from old
  baseline + ledger + representative rows in 8 tables; ran
  `scripts/migrate-baseline-v1-dev-data.sh` -> all counts preserved, old
  bridge tables/columns removed, checksum updated; second run refused exit 3;
  release binary `migrate:status` Ready v1, `migrate --check` pass, server
  `/readyz` ready, preserved profile/segment readable via HTTP. Details in
  `docs/operations/upgrade-notes-validation.md`.
- **Restore/PITR full drill**: fixed stale hardcoded migration head 24 -> 1 in
  testkit LIFE-004 and Python harness/report/tests; built current
  `life004-drill`; ran full drill on disposable PG18:
  `benchmarks/results/LIFE-004/20270101T171055Z/` **PASS 32/32**
  (PITR restore 1.373 s, latest-WAL 1.976 s, logical restore 2.312 s; faults
  detected; reader/resume/compaction invariants green).

Blocked/deferred measurements (honest blockers):
- EXP-005/EXP-006 harnesses cannot run in this environment: Python `tantivy`,
  `psycopg`, `pyroaring` are not installed (`pyarrow` is installed). No numbers claimed.
- PERF-002 search before/after comparison was not exercised by PERF-001 (search
  endpoint not in mix); no regression/optimization claim fabricated.
- No owner production sign-off is claimed by this document.


## Legacy paths/tables disposition from pass 2 (superseded by pass 3 above)

The pass-2 retained evaluator modes, runtime enums, legacy ingestion/search
adapters and legacy segment dirty queue were removed in pass 3. Canonical state
tables such as `journeys.journey_signals`, `delivery.jobs`,
`delivery.outbound_webhook_events`, `delivery.connector_deliveries`,
`identity.deletion_request_steps` and `app.import_jobs` remain domain state
read/written by current workers; no legacy worker tick, rollout flag or alternate
runtime is registered. Deployment jobs endpoints/adapters remain canonical
product APIs.
## Pre-release cleanup pass 3 (2026-01-01, current tree)

Removed remaining legacy runtime selection and obsolete segment queues:

- Deleted engine runtime enums/branches: `EntitySearch` legacy mode and
  `QueryMode`; `SegmentRuntime`, `JourneyRuntime`, `DeliveryRuntime`,
  `ConnectorRuntime`, `ImportQueueRuntime`, `PrivacyRuntime`; legacy batch
  ingestion adapter (unified `PgIngestor` only); `EvaluatorMode`/`ExpiryMode`
  and all `*_with_mode` variants; per-segment `planner_mode`/`expiry_mode`
  columns, API fields and storage CRUD wrappers (planned evaluator and indexed
  due-time expiry are unconditional).
- Dropped legacy queue schema: `segments.segment_dirty_users` and
  `segments.sweep_cursor`. Dirty-user work is enqueued directly into
  `ops.tasks` (`segment.dirty_user`) with durable epoch fencing; legacy claim,
  bridge/drain helpers and dirty-queue metrics SQL are removed. Segment
  `segment_window_due` remains the canonical due-time index feeding targeted
  absence-sweep tasks.
- Removed `segments.segment_defs.planner_mode`/`expiry_mode` from the single
  baseline schema and API serialization; frozen parity corpus updated to v6
  (SHA pin updated) for the removed additive fields; fresh migration exercises
  the new baseline in every `TestDb::fresh()` suite.
- Removed legacy workflow/absence-sweep tests for deleted behavior and updated
  surviving tests to assert durable `ops.tasks` / planned-evaluator behavior.
- Fixed durable correctness issues found by tests: workflow
  `update_attribute_tx` now uses the durable dirty enqueue; timer tasks sync a
  rescheduled waiter `due_at` on tick without overriding retry backoff;
  runtime DB retryability matches ingestion classes; `AppendError` maps
  retryable runtime failures.
- Extended `legacy_removal_guards` to ban removed evaluator/mode/legacy dirty
  queue symbols in production sources.


## Verification results pass 3 (2026-01-01, exact current tree)

- `cargo fmt --all -- --check`: PASS.
- `cargo clippy --workspace --all-targets --offline -- -D warnings`: PASS.
- `./scripts/check-dependencies.sh`: PASS (12 packages, 53 reviewed duplicate
  versions, 0 SQL sites outside storage, 24 checker tests).
- `cargo test --workspace --tests --offline --no-fail-fast` on disposable PG18
  (`OPENENGAGE_TEST_DATABASE_URL`, `OPENENGAGE_PSQL` docker wrapper,
  `CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0`,
  `RUST_TEST_THREADS=1`): PASS exit 0, 111 test targets ok, 1,113 passed,
  2 ignored, 0 failed. Five tests retired intentionally with removed mode/CRUD
  and legacy sweeper behavior; replacement coverage asserts rejection of removed
  mode fields, planned-only evaluation, durable dirty tasks and due-time expiry.
- Fresh baseline schema diff (`HEAD` vs current, `oe_schema_old2`/`oe_schema_new2`):
  only intended removals (planner/expiry mode columns/checks, segment_dirty_users
  table/indexes/fillfactor, sweep_cursor table/PK/FK) plus pass-2 bridge/policy
  removals already documented.
- Data-preserving script `scripts/migrate-baseline-v1-dev-data.sh` rehearsed on
  `oe_dev_upgrade_p3` (old baseline + segment definition + pending dirty row):
  segment preserved, dirty row migrated to one `segment.dirty_user` task, legacy
  tables/columns dropped, ledger checksum updated; behavior verified by SQL.
- Targeted suites after cleanup: engine lib/integration (including
  `segment_planner` 22/22, `durable_segments` 2/2, `durable_journeys` 22/22,
  `parity_db` 1/1, `parity_corpus` 2/2), storage lib 65/65, app HTTP/parity
  suites including `audience_http` 3/3 and `parity_api` 1/1.
- Frontend: no JS/TS or route shape files changed in pass 3 beyond API field
  removal already covered by HTTP/parity suites; dashboard build/tests not rerun
  in this pass. PERF-001/LIFE-004 artifacts from pass 2 preserved; PERF-002 and
  EXP-005/006 remain unmeasured blockers as documented above.
- Independent reviewer pass was performed in pass 2; pass 3 changes were
  self-reviewed and verified by tests; a fresh independent review of pass-3 diff
  was not run before this handoff.


## Pre-release refactor pass 4 (2027-01-01; current follow-up)

Independent reviews of the pass-3 diff reported these actionable findings:

1. **P1 expiry upgrade gap:** dropping `expiry_mode` left existing dynamic
   memberships without `segment_window_due` rows. Updated
   `scripts/migrate-baseline-v1-dev-data.sh` to set active dynamic segments
   pending and enqueue one durable `segment.reconcile` job per segment. Full
   reconcile evaluates the current profile population and refreshes due rows.
2. **P1 ingestion transaction round trips:** durable dirty enqueue performed one
   `ops.tasks` upsert per user/scope. Replaced the serial loop with bounded
   500-row multi-value upserts. Epoch bump remains one batch operation in the
   same transaction; dedupe keys, terminal-task rearming, payload updates and
   fencing behavior are preserved.
3. **P2 bridge data preservation:** the dev-data upgrade unconditionally dropped
   obsolete delivery/connector bridge tables. It now refuses if either table is
   nonempty and reports that mappings must be exported/reconciled first.
4. **P1 migration race:** bridge/dirty-queue row checks and copy could race old
   writers. The script now takes `ACCESS EXCLUSIVE` locks on both bridge tables
   and `segment_dirty_users` before checking/copying. Upgrade docs require all old
   API/worker processes to remain stopped for the delta.
5. **P1 expiry-task claim race:** a sweep could overwrite a claimed dirty task's
   payload without fencing its old claim. Expiry enqueue now atomically revokes
   an existing claim and re-arms the task as `absence_sweep`, without changing
   input epochs. Added a race characterization test for stale-lease rejection.

Targeted evidence:

- `cargo test -p open-engage-engine --test durable_segments --offline` against
  disposable PostgreSQL 18: 4/4 pass, including bulk enqueue/dedupe and full
  reconcile due-row materialization.
- Upgrade script rehearsal against disposable old-baseline PG18 database
  `oe_upgrade_review`: preserved existing profile/event/segment/membership rows,
  queued the expected `segment.reconcile` job, removed obsolete queue tables,
  and advanced the ledger checksum. A second disposable old-baseline database
  with a seeded `integration.delivery_bridge` mapping refused the script and
  preserved both the row and old checksum.
- `cargo fmt --all -- --check`: pass after the pass-4 source edits.
- `CARGO_TARGET_DIR="$HOME/.cache/openengage/cargo-target" cargo clippy -p
  open-engage-storage -p open-engage-engine --all-targets --offline -- -D warnings`:
  pass after deleting the now-unused journey `exit_condition_met_tx` helper.
- `cargo test -p open-engage-engine --test durable_segments --offline` against
  the disposable PG18 admin URL: pass, 5/5. `./scripts/check-dependencies.sh`:
  pass (24 checker tests, 0 SQL boundary violations).
- Initial independent review identified the fixes above. Both reviewers
  completed follow-up checks: storage review found no remaining issue in bulk
  enqueue/replay fencing; migration review confirmed locking, row preservation,
  expiry reconciliation and upgrade instructions.

Exact-tree continuation verification (2027-01-01):

- `cargo test --workspace --tests --offline --no-fail-fast -j 1` with PostgreSQL
  18, `RUST_MIN_STACK=16777216`, `RUST_TEST_THREADS=1`, the disposable database
  wrapper and the shared Cargo target directory: PASS, exit 0. The prior full
  run had one `import_recovery` assertion failure; that target passed five
  consecutive isolated runs and the complete rerun passed. A preceding run
  without `RUST_MIN_STACK` had the known `parity_db` test-thread stack overflow;
  no stack or test limits were changed in the passing run beyond supplying the
  required environment value.
- `cargo clippy --workspace --all-targets --offline -- -D warnings`: PASS.
- `cargo fmt --all -- --check`, `git diff --check`, and
  `./scripts/check-dependencies.sh`: PASS (12 workspace packages, 53 reviewed
  duplicate versions, 24 checker tests, 0 SQL-boundary violations). Rustfmt
  first identified one formatting-only change in the new expiry race test; the
  file was formatted and the check then passed.
- Rehearsed the current locked data-preserving upgrade against a fresh
  disposable PostgreSQL 18 database built from the old baseline checksum. A
  seeded legacy dirty-user row became exactly one `segment.dirty_user` durable
  task; the checksum advanced and the old dirty queue plus both bridge tables
  were dropped. The old baseline was replayed in a disposable database only.
- Disk housekeeping: removed only the checkout's Cargo `target` build output
  earlier in this continuation, recovering 33.5 GiB. Builds now use the shared
  cache (about 13 GiB); no repository source, test fixtures, database volume or
  user data was deleted.

Remaining work: PERF-001 must be rerun on the bulk-upsert implementation for
comparable current evidence; PERF-002 search comparison and EXP-005 remain
relevant and unmeasured. EXP-006 is no longer a production gate because the
bitmap runtime was removed; its benchmark record is classified obsolete rather
than left as an unexplained release blocker. The repository still has a
large-source inventory in `scripts/refactor-inventory.sh`; modules above 1,000
lines are listed as follow-up review targets and are not yet individually marked
complete by the crate-level checklist above. Dashboard checks were not rerun in
this continuation because no dashboard files changed; pass-3 dashboard evidence
remains the latest frontend validation.


## Pre-release refactor pass 5 (2027-01-02; retention and observability follow-up)

Independent reviewer re-runs resumed after the review tasks stopped responding.
The storage reviewer confirmed raw-event retention now uses the persisted
ops.retention_policies value across ingestion, imports, segment/journey
validation and dashboard limits, and confirmed the policy/legal-hold guard on
SearchSegments execution. It also found the following issues; these were fixed:

- Dry-run lease sweep now filters by dry_run, matching claim_next. The
  characterization test seeds an expired, actively leased executable job and
  verifies preview preserves its status, lease, attempt count and due time.
- Purge response now returns a job-id/window-keyed array. Same-class jobs no
  longer overwrite one another. Dashboard renders each job/window and reports
  completed, dry-run, blocked, failed and deferred totals; API OpenAPI and wire
  fixtures describe the new first-release response.
- Retention configuration/lifecycle errors now remain typed through the engine
  boundary. Configuration/non-retryable failures map to sanitized 500; retryable
  DB/filesystem errors map to sanitized 503 with Retry-After: 1. Only request
  body validation maps to 422.
- /metrics no longer exposes the generic public registry sink. A Services-owned
  scrape cache shares one DB snapshot refresh for 15 seconds, bounds a refresh
  to 5 seconds, serves a complete stale snapshot for up to 60 seconds, and
  returns 503 when no usable snapshot exists. Stale responses expose snapshot
  age and freshness gauges. The global OnceCell<Services> and process-global
  role remain open P2 architecture findings; dependency injection is incomplete.

Open review items after pass 5: compaction headroom still observes the app
filesystem rather than PostgreSQL's data volume; synchronous block codec work
can occupy async workers; Services/role DI and process-global role state remain
to be removed. Retention policy/legal-hold CRUD has since been added as
admin-scoped audited HTTP endpoints and is no longer an open blocker.

## Pre-release refactor pass 6 (2027-01-02; review restart and retention scope)

Restarted read-only review tasks. The observability reviewer confirmed the
stale metrics snapshot age/freshness gauges and alert/runbook, and found that
the remaining process-global `OnceCell<Services>` plus `Role` atomic can bind
separately configured application instances to the wrong role. It mapped 78
service-locator callsites across ticks, HTTP/auth helpers, middleware, health,
CLI and metrics. No DI changes are claimed yet; this is the next app-level
refactor slice and its unresolved status is retained below. A partial
tick-only migration would initialize a second set of pools beside the legacy
global cell, so this change must replace the call graph atomically and preserve
each boundary's existing initialization-error mapping.

The storage reviewer confirmed repeat previews, `preview_complete`, API/wire/UI
agreement, active-job policy locking and retention mutation guards. It found
that subject/time fields on legal holds do not narrow execution: the current
guard pauses automatic purge for an entire data class. The runbook, retention
specification and OpenAPI field descriptions now state that behavior, and the
PostgreSQL characterization test creates a subject/time-scoped hold while
asserting the class's expired partition remains protected.

Exact pass-6 checks:

- `cargo fmt --all -- --check` and `git diff --check`: PASS.
- `cargo test -p open-engage-engine --lib retention_ --offline -j 1` against
  disposable PostgreSQL 18: PASS, 9/9.
- `cargo test -p open-engage-contracts --test wire --offline -j 1`: PASS, 12/12.
- Dashboard `npm run types:check` and `npm run test:unit`: PASS, 28 files and
  276 tests.
- `./scripts/check-dependencies.sh`: PASS, 12 workspace packages, 53 reviewed
  duplicate versions, 24 checker tests and 0 SQL-boundary violations.
- JSON parse of `crates/contracts/openapi.json`: PASS.
- Independent storage-review follow-up on the legal-hold docs, OpenAPI and
  characterization test: PASS; no mismatch remains.
- Full workspace tests, Clippy and dashboard build were not rerun after the
  pass-6 documentation/test-only change; the last exact-tree full suite remains
  the pass-4 evidence above.

Disk housekeeping: Cargo initially refused to clean the custom cache because
`$HOME/.cache/openengage/cargo-target` lacked `CACHEDIR.TAG`. Inspection showed
only Cargo metadata plus `debug/` and `tmp/` build outputs; after adding the
standard cache marker, `cargo clean --target-dir` removed 20,310 files and
recovered 15.0 GiB. Free space is now 36 GiB (83% volume use). No source,
fixtures, benchmark evidence, database or user data was removed. Future Cargo
checks will rebuild from the cleaned cache.

Remaining release work is still open: complete app-scoped Services and role DI,
review and resolve every pending source file in `PRODUCTION_MODULE_CHECKLIST.csv`,
validate PostgreSQL-volume headroom and async codec scheduling, rerun exact-tree
workspace/frontend gates, and record the still-deferred PERF-002/EXP-005
measurements or classify them explicitly.

## Pre-release refactor pass 7 (2027-01-02; application-scoped DI)

Restarted the stalled app/runtime reviews. Replaced the process-global
`OnceCell<Services>` and process-global role atomic with a `ServiceState`
registered once per Laravel application in `configure_for_role`. The selected
role is captured by the composition root. Initialization remains lazy and
retryable after failure; successful services are held in an `Arc` so request
and worker futures own a stable reference without extending a borrow across a
tick. All route handlers, auth helpers, idempotency middleware, CLI commands,
health/metrics handlers, dashboard pages and worker ticks now resolve through
that state. Existing boundary-specific failure responses and authorization
scopes are retained. `Request` extractors are last in route signatures as
required by Laravel.

Two independent read-only reviews found no DI, authorization-scope or stale
service-locator findings in their assigned handler paths. They also confirmed
that user-visible Journey routes and the durable `journeys::tick_with_batch`
runtime are active, while generic WF-001 has no production caller. Pass 8
removed that orphaned runtime and fresh-install schema and rehearsed preserving
the old development schema under `workflow_legacy`.

Exact pass-7 checks so far:

- `cargo fmt --all`: PASS.
- `cargo check --offline -p openengage --bin openengage`: PASS.
- `cargo test --offline -p openengage --test role_flags --test parity_routes`:
  PASS, 15 tests (14 role flags and one real-router wire parity test).
- `git diff --check`: PASS.
- Full workspace tests, Clippy and app integration tests remain pending after
  the workflow disposition and reviewer follow-up.
- Cargo `target/` grew to about 9.3 GiB during this verification; 22 GiB was
  still free. Cleanup is deferred to the next verification milestone so the
  full suite can reuse these build outputs.

## Pre-release refactor pass 8 (2027-01-02; generic workflow retirement)

Removed the uncalled generic WF-001 runtime, storage module, tests, benchmark
entry point and `workflow.*` objects from the clean baseline. Journeys remain
the first-release workflow product: the Dashboard and API routes are intact,
and the app still runs the durable `journeys::tick_with_batch` path over
`journeys.*`, `ops.tasks` and `ops.outbox`. Updated the runtime inventory above
to distinguish that product from the retired generic engine.

The developer-data upgrade remains checksum gated and refuses to run unless the
ledger matches the reviewed old baseline SHA-256
`02cac0438e8d093e3fafadc8438034e3e7dc1e786baae81965c70053efd82990`. It now
also pins the exact reviewed target baseline SHA-256
`6bd90c42e0db1cdf82c203ef1d769dc87b2167bcba30c0382fb6327d8b20dc88`; a future
baseline edit makes the script refuse before issuing SQL. On disposable
PostgreSQL 18.7, a database with one representative row in each of the six
WF-001 tables was upgraded: all six rows remained, the schema became
`workflow_legacy`, and the ledger checksum changed atomically. A second run
refused at the old-checksum gate with exit 3 and made no SQL changes. Source vs
archived `pg_dump --schema-only` comparisons were identical after normalizing
the schema name, removing the intentional archive comment and pg_dump nonce;
the catalog had 12 indexes, 5 functions and 6 non-internal triggers in both.
The current baseline was separately applied to a fresh disposable DB: no
`workflow` or `workflow_legacy` schema exists, `migrate:status` is Ready at v1,
and `migrate --check` passes. The built app returned `/readyz` 200 with
PostgreSQL and migrations both `ok`. No live Journey read against that archive
database is claimed; current Journey HTTP/worker integration tests remain the
product-path evidence.

Independent read-only WF-001 and DI follow-up reviews found no caller removal,
tenant/auth, scope, or ServiceState lifecycle issues. They found that the
upgrade script should pin its target checksum; this was fixed before the
rehearsal evidence above. A composition-level regression test for two
application roles and failed initialization retry was added as
`apps/openengage/tests/service_state.rs`; it passed on the disposable PG 18.7
instance and verifies both retryability and role-specific pool ownership.

Exact pass-8 checks:

- `bash -n scripts/migrate-baseline-v1-dev-data.sh`: PASS.
- Fresh schema migration/status/`migrate --check`: PASS on disposable PG 18.7.
- Data-preserving upgrade and old-vs-archive schema comparison: PASS as above.
- `cargo test --offline -p openengage --test service_state -j 1` with disposable
  PostgreSQL: PASS, 1/1 (failed initialization retry, same-role cache reuse and
  separate API/worker service pools).
- Live fresh-app `/readyz` with `Host: localhost`: PASS (`postgres=ok`,
  `migrations=ok`). Requests with the numeric loopback Host are rejected by the
  framework's host validation, so the readiness probe used its accepted local
  host. This host-policy behavior is not a database or DI failure.
- Full workspace tests, Clippy, frontend checks and exact-tree formatting remain
  pending after the final docs and reviewer updates.
- `target/` is about 9.4 GiB with 21 GiB free. Build artifacts will be cleaned
  after full milestone checks; the PostgreSQL verification container will be
  removed after all DB-backed checks finish.

## Pre-release refactor pass 9 (2027-01-02; retention and durable-queue review)

Resumed the stalled independent release reviews. The dashboard/runtime reviewer
found a policy race after preview validation: execution snapshots a disabled
policy, then an administrator can enable it before a worker claims the job.
The batch guard compared retention duration and mechanism but omitted enabled
and minimum-retention values. It now compares each policy value captured in the
preview snapshot before every guarded batch and defers a class if any changed.
Added a PostgreSQL regression that blocks the post-commit enqueue step, waits
until the preview token is consumed, updates `ingest_dedupe.enabled` through the
official policy API, then releases the worker and verifies the expired row
survives.

Preview consumption is now a typed `ops.retention_runs.preview_consumed_by`
UUID self-reference, atomically set in the same transaction as execution-run
creation. The old summary-JSON marker is gone. OpenAPI 3.1 now conditionally
requires `preview_run_id` when `dry_run` is false, and the wire test asserts the
condition. The data-preserving baseline-v1 upgrade adds the column idempotently
and keeps existing retention runs intact; its pass-9 disposable rehearsal is
recorded below.

The durable privacy queue reviewer confirmed predecessor ordering is guarded
both at task selection and step-state update. It identified terminal/orphaned
pending bridge rows that could starve while eligible work continues. Each claim
pass now drains bounded terminal/orphan cleanup before selecting eligible work
and reconciles stranded request steps. An inconsistent completed request with
unfinished erasure work becomes failed and visible; cancelled work is skipped.
The mixed-backlog PostgreSQL test checks the visible request/step/task failure
while a live request is claimed, including an exhausted task.

Focused pass-9 regression and upgrade evidence is recorded below. Prior
evidence remains in pass 8; the current-tree full workspace suite, Clippy,
frontend gates, exact schema comparison and final disk cleanup remain pending.

- `cargo test --offline -p open-engage-engine --lib retention_ --
  --test-threads=1` with disposable PostgreSQL 18: PASS, 11/11.
- `cargo test --offline -p open-engage-engine --test durable_queues --
  --test-threads=1` with disposable PostgreSQL 18: PASS, 6/6 (includes the
  exhausted terminal-step mixed backlog case).
- Retention purge contract test: PASS; `governance_http`: PASS, 3/3 including
  preview replay/missing-token behavior and repeated legal-hold release 409.
- Old baseline `e2653a6` was installed in a new disposable PostgreSQL database.
  The upgrade preserved all 3 retention-run rows, converted a valid summary
  marker to its typed FK, invalidated an orphan marker (`preview_complete=false`),
  removed the old marker, applied the target checksum, and retained the run data.
  A second invocation refused with exit 3 at the expected old-checksum gate.
- `cargo fmt --all`, `git diff --check`, OpenAPI JSON parse and migration-script
  shell syntax check: PASS.

Independent follow-up reviews for the final race/API changes are still being
collected. The current-tree full workspace suite, Clippy, frontend gates, exact
schema comparison and final disk cleanup remain pending. Broader open items
remain: application-wide ownership review for every production checklist row,
external EXP-005/006 harness dependencies, and PERF-002 search measurement.

## Pre-release refactor pass 10 (2027-01-02; connector safety and delivery durability)

- Removed selectable FCM legacy server-key and APNs static-bearer adapters,
  registry aliases, credential branches, obsolete `connectors::push` API and
  compatibility tests. Modern FCM HTTP v1 and APNs token-auth adapters remain.
- Removed storage-only environment bootstrap/parser wrappers with no production
  caller or active provisioning contract. Retained runtime credential resolution
  for preserved `credential_source='environment'` development rows; channel and
  app integration tests now seed those rows directly and exercise the real
  dispatch/read-only API paths.
- The checksum-gated developer-data upgrade now locks channel connections/routes,
  preserves old legacy push rows and encrypted credentials, marks them disabled
  with `legacy_push_auth_removed`, and disables their routes.
- Custom provider responses no longer persist raw bodies or provider error text.
  Provider message IDs reject whole-field and embedded 7–15 digit phone-shaped
  runs, including separator and extension forms. Custom, SES and Twilio response
  reads are bounded; uncertain body-read/transport failures are ambiguous.
- Provider response-audit inserts now run under a savepoint. An audit insert
  failure rolls back only that optional insert, logs provider/connection/SQLSTATE
  without payload data, commits send acceptance, and records
  `provider_response_audit_failed=true` on the ledger. A PostgreSQL trigger test
  covers this exact failure path for SES and Twilio sends.
- Updated the frozen parity corpus to v7 (365 cases), removing obsolete legacy
  provider selections and manifests; modern FCM/APNs expectations remain.
- Updated the migration schema-parity record with the current target checksum,
  exact fresh-vs-upgrade catalog comparison, preserved legacy push-row checks,
  and the populated WF-002 archive evidence.

Exact pass-10 evidence:

- `cargo fmt --all`; `git diff --check`: PASS.
- `cargo clippy --offline --all-targets -p open-engage-connectors -p
  open-engage-storage -p open-engage-engine -p openengage -- -D warnings`: PASS.
- `cargo test --offline -p open-engage-connectors --lib`: PASS, 156/156.
- `cargo test --offline -p open-engage-storage --lib channels::tests:: --
  --test-threads=1` on disposable PostgreSQL 18.7: PASS, 3/3.
- `cargo test --offline -p open-engage-engine --test channel_env_dispatch --
  --test-threads=1` on disposable PostgreSQL 18.7: PASS, 1/1, including the
  response-audit failure trigger and accepted-ledger marker assertion.
- `cargo test --offline -p openengage --test channels_http -- --test-threads=1`
  on disposable PostgreSQL 18.7: PASS, 5/5.
- Testkit frozen corpus: PASS, 6/6; engine corpus replay and suite-coverage
  count: PASS, 2/2; real HTTP parity API corpus: PASS, 1/1.
- Migration rehearsal on disposable PostgreSQL 18.7 database
  `oe_prelease_upgrade_p13`: both legacy push rows and their public config
  survived disabled, both routes became disabled/non-default, and the v1 ledger
  checksum became `4ee8408fb691c782fd80e77029f4cd0a6451c25526b14b893868a71edddcb433`.
  A second run refused with exit 3. Current fresh baseline `oe_prelease_fresh_p11`
  and upgraded p13 schema-only dumps were identical after excluding the intended
  archive-only `journeys_legacy`/`workflow_legacy` schemas and pg_dump nonce
  lines. The populated p11 WF-002 archive retained one row in each bridge table,
  cursor `(6,true)`, and has no FKs to live Journey rows.
- The pass-10 connector review initially found that the no-connection SES/Twilio
  branch and outbound webhook branch could lose accepted delivery state when an
  optional response-audit insert failed. Pass 12 fixes both paths with the
  storage savepoint helper and trigger-backed PostgreSQL regressions below.

## Pass 12 (2027-01-02; delivery response-audit failure isolation)

- Storage now owns the savepoint around optional provider-response capture and
  returns a typed `Stored` / `Failed { sqlstate }` result. Engine code has no
  response-capture SQL and logs only provider/event IDs, destination/connection
  IDs and SQLSTATE when the optional audit insert fails.
- Routed email/SMS, push, and the connectionless SES/Twilio branch mark a failed
  response audit on accepted-send metadata while committing the provider
  acceptance and job completion. Outbound webhooks use the same storage helper
  and still finalize delivered/retry/dead state when only response capture
  fails.
- Added PostgreSQL trigger regressions for the connectionless accepted send and
  successful outbound webhook. They verify the business state commits, the job
  completes, and no response row is stored after the injected insert failure.
- The connectionless SES/Twilio dispatch branch is still a pre-routing
  compatibility path. This pass fixes its durability defect; removal and any
  API/config changes remain an explicit pre-release cleanup item, so no claim
  is made that all compatibility paths are gone.

Exact pass-12 evidence:

- `cargo fmt --all -- --check`; `git diff --check`: PASS.
- `./scripts/check-dependencies.sh`: PASS (12 workspace packages, 53 reviewed
  duplicate versions, 24 checker tests, 0 production SQL boundary violations).
- `cargo clippy --offline --all-targets -p open-engage-storage
  -p open-engage-engine -- -D warnings`: PASS.
- `cargo test --offline -p open-engage-engine --test delivery_recovery --
  --test-threads=1` on disposable PostgreSQL 18.7: PASS, 12/12, including both
  new response-capture trigger regressions.
- `cargo test --offline -p open-engage-engine --test channel_env_dispatch --
  --test-threads=1` on disposable PostgreSQL 18.7: PASS, 1/1, including routed
  SES/Twilio rotation, disable behavior and accepted-ledger audit-failure
  handling.
- Independent connector/delivery review re-opened the exact diff, found no
  remaining production caller that ignores raw provider-response insert errors,
  and marked dispatch, webhook, and delivery-test rows reviewed-pass12. The
  reviewer did not run PostgreSQL tests; the owner-run results above provide
  that evidence. The storage enum comment was generalized after the review.

Repository-wide acceptance remains open. The previous full workspace suite
predates pass 10; it has not been rerun on this exact tree. Full workspace tests,
full workspace Clippy, frontend gates (no frontend source changed in pass 12),
PERF-002, and unavailable EXP-005/EXP-006 harnesses remain outstanding. Do not
mark production checklist rows outside reviewed scopes complete. Continue the
subsystem checklist and resolve remaining legacy paths before release.

## Pre-release refactor pass 13 (dashboard API contract coverage)

The dashboard flow review found that production connector connection/flow/replay,
channel routing, and delivery-log discard calls did not have complete OpenAPI
contracts. The other 33 omissions were production routes too:

- 20 channel summary, provider, connection, custom-provider, and OAuth operations
  serve `Dashboard/Channels.tsx`, `Dashboard/ChannelSetup.tsx`, channel dialogs,
  and the OAuth URL helper.
- 3 import operations serve the import-create dialog and `Dashboard/ImportDetail.tsx`.
- 2 profile operations include dashboard tag editing and the documented trusted
  backend external-consent bridge.
- 7 device, in-app, and engagement operations are called by `sdks/server-rust`.
- 1 event-search operation remains an active read API handler even though this
  dashboard tree has no direct caller.

Contracts were added for all 33 omitted routes; the existing 100 documented
`/v1` operations plus these routes now cover the fixture's 133 registered
method/path pairs. No fixture-only exceptions remain. The contract work is
self-reviewed; independent review is pending. Dashboard frontend checklist rows
remain pending, so this entry does not mark UI behavior as independently reviewed.

- `cargo test -p open-engage-contracts --test wire --offline -j 1`: PASS, 16/16.
- Wire route coverage now asserts exact fixture/OpenAPI method-path coverage:
  133 registered routes, 133 OpenAPI operations.
- `git diff --check` on the OpenAPI, wire test, and API migration doc: PASS.
- OpenAPI JSON parsing, no duplicate named operation IDs, and component schema references:
  PASS. The current OAuth callback is explicitly public; OAuth start remains
  admin-only and documents the handler's 422 unsupported/not-configured result.

## Pre-release refactor pass 14 (2027-01-02; account invariants and erasure capture ownership)

Account and erasure paths were extended after independent reviews found real
correctness gaps. Account source files now have an independent read-only pass;
the expanded OpenAPI contract still awaits its separate review, and erasure's
post-fix independent confirmation is in progress.

- Role and user-status changes serialize through one transaction-scoped owner
  invariant lock. The guard counts active owners, so a disabled owner cannot
  mask removal of the last active owner. A PostgreSQL race test verifies that
  concurrent owner demotions leave one active owner.
- User and API-key mutations append audit records in the same transaction.
  Injected audit failures roll back user create/role/enable/disable and API-key
  create/rotate/revoke operations. API-key rotation now stores one unique
  `rotated_from` successor, fencing concurrent rotations while preserving the
  existing grace period.
- Provider-response captures now carry a subject ID on live send/webhook paths.
  Capture transactions take the shared privacy lock; erasure deletes and
  counts captures before deleting profiles, and the final audit bundle and
  erasure canary include that count. This closes both the PII-survivor and the
  concurrent-counting gaps.
- The guarded baseline-v1 development-data migration now maps existing send
  and webhook captures to live profile owners, preserves those captures, and
  reports/removes only captures whose owner cannot be recovered. Its old/new
  checksum gate is pinned to the current baseline SHA-256
  `89b75524f9a66251067b708a3b30b837d6cda0d1c34831aa639d2f144155029c`.

Exact pass-14 evidence:

- `OPENENGAGE_TEST_DATABASE_URL=postgres://openengage:oe_test_pass@127.0.0.1:55435/postgres cargo test --offline -p open-engage-engine --lib 'accounts::tests::' -- --test-threads=1`: PASS, 8/8 on the explicitly verified disposable PostgreSQL 18.7 container `oe-pg-wf-archive-20270102`.
- The same explicit database target with `cargo test --offline -p open-engage-engine --test privacy_recovery -- --test-threads=1`: PASS, 3/3, including capture/erasure lock interleaving, exact deletion count 2, zero remaining captures, zero canary count, and audit-bundle count 2.
- `scripts/migrate-baseline-v1-dev-data.sh` rehearsal on unique disposable database `oe_provider_response_rehearsal_5c548383b88a`: PASS. Two owned send/webhook captures were preserved and mapped; two unowned captures were removed and reported; post-state had 2 total/2 owned/0 null captures; ledger checksum matched current baseline; the EXIT trap dropped the unique rehearsal DB.
- Fresh and upgraded schemas were compared on separate disposable PostgreSQL
  18 databases (`oe_fresh_schema_eec60d8cc3ec` and
  `oe_upgrade_schema_eec60d8cc3ec`) using the current baseline checksum
  `f334cb6400f2a9c0686880fe0fd2500b245f77c162aba05f77374ad865817dfe`.
  Catalog output covered types, defaults, constraints, indexes, functions,
  triggers, policies, and tables. Active schemas matched; the only catalog
  differences were the intended archive-only `journeys_legacy` and
  `workflow_legacy` schemas. Seed rows matched after normalizing generated
  UUIDv7 values/timestamps and sorting inserts. The populated upgrade retained
  two representative rows and reported/removed two captures whose profile
  owners no longer existed. Both disposable databases were dropped by the
  rehearsal cleanup trap. Evidence was captured under
  `/tmp/oe-schema-equivalence-eec60d8cc3ec.*`.
- Account code received an independent read-only review with no actionable implementation findings. It identified missing `user.enabled` audit-failure coverage; that regression was added and the 8/8 account suite rerun.
- Provider-response erasure changes have passed focused tests and the data-preserving migration rehearsal. A separate post-fix read-only follow-up is still required before their production checklist rows can be marked reviewed-pass.
- OpenAPI expansion and its 16/16 wire suite are recorded in pass 13. Its independent operation-level review is still pending.

Repository-wide acceptance remains open: most rows in
`PRODUCTION_MODULE_CHECKLIST.csv` are still pending or in-review; the exact
full-workspace suite/Clippy run, dashboard-wide independent review, and
remaining deferred performance/experiment evidence have not been recorded on
this tree. The no-connection SES/Twilio delivery fallback is also still present
and remains a pre-release removal item. Do not infer repository-wide completion
from the focused pass-14 evidence above.
