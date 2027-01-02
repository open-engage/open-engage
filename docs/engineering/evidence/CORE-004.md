> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# CORE-004 implementation evidence (completed)

- **Task:** CORE-004 — Repository architecture foundations: storage traits, crate/module boundaries, role flags
- **Status:** completed (criteria 1–3 met and independently approved; criterion 2 SQL drain integrated at `c8278b9` with Low-note fixes at `b422bb9`)
- **Date:** 2026-12-31
- **Branch:** `desxz/core-004-foundations`; integrated onto `desxz/goal-02-architectural-implementation` at `9c508a0` (2026-12-31). SQL drain follow-up on `desxz/core-004-sql-drain` (base `1bb213e`), approved at `75273e6`; integrated as `c8278b9` with Low-note follow-up fixes as `b422bb9`.
- **Owner role:** platform-architect

## Acceptance criteria mapping

1. **EventStore/EventReader/ProjectionStore trait boundaries introduced without breaking existing callers — met.**
   - `crates/storage/src/stores.rs` defines object-safe `BoxFuture`-based traits (`EventStore`, `EventReader`, `ProjectionStore`), request/response types (`NewEvent`, `ProfileEventQuery`), and PostgreSQL adapters (`RowLogEventStore`, `RowLogEventReader`, `EventVolumeProjectionStore`), re-exported from `crates/storage/src/lib.rs`.
   - `RowLogEventStore::append` opens a transaction, calls `ingestion::insert_event`, commits, and returns `received_at`; `RowLogEventReader::profile_events` delegates to `ingestion::list_profile_events`; `EventVolumeProjectionStore` delegates to `analytics::report_anchor_hour` / `event_volume_hourly`. Behavior and SQL stay in existing storage functions.
   - Existing analytics HTTP handler (`apps/openengage/src/http/handlers/analytics.rs`) now calls `ProjectionStore` through `EventVolumeProjectionStore` as a safe existing caller; other callers remain on existing functions.
2. **Dependency direction document matches code and no SQL exists outside storage/migrators — met; SQL drain integrated at `c8278b9` with Low-note fixes at `b422bb9` (approved at `75273e6`).**
   - `docs/engineering/DEPENDENCY_DIRECTION.md` records the actual workspace crate edges (verified via `cargo metadata`), enforced forbidden edges, trait seams, SQL boundary, and role stub behavior/limitations.
   - `scripts/check-dependencies.sh` adds `connectors -> {sqlx, storage, engine}` and `formats -> {sqlx, storage, engine, openengage}` forbidden edges and runs `scripts/check-sql-boundaries.py` plus its self-tests.
   - **Drain:** all **73 legacy production SQL sites across 26 files** (`apps/openengage`: 10 files/15 sites; `crates/engine`: 16 files/58 sites) were moved out of `apps/openengage/src/**` and `crates/engine/src/**` into `crates/storage/src/**` repositories. New storage modules `advisory.rs`, `idempotency.rs`, `delivery/erasure.rs`, `segments/capture.rs` and existing storage modules preserve transaction boundaries, return types, and observable behavior with no dependencies or reverse crate edges added. Two reviewed deltas are explicitly documented: (a) `delivery::latest_consent` keeps a deterministic `consent_id DESC` tie-break after `occurred_at DESC, recorded_at DESC` (the parent import-consent query had no tie-break; the deterministic improvement is intentionally retained), and (b) SQL errors now surface as `StorageError::Db` (then `EngineError::Storage` in engine callers) instead of raw `EngineError::Database`, with equivalent handler/problem mapping. The unsubscribe consent insert was moved to `identity::insert_unsubscribe_consent`, which uses SQL `clock_timestamp()` and schema defaults (`actor NULL`, `evidence {}`) to match the parent statement exactly; the duplicate `channels::lock_channel_limit` helper was removed so only `delivery::policy::lock_channel_limit` remains. `scripts/legacy-sql-allowlist.txt` is intentionally empty (comments only), and `scripts/check-sql-boundaries.py` reports **0 allowlisted legacy production SQL sites across 0 files; 0 unallowlisted**. New or grown production SQL outside `crates/storage`/`crates/migrators` fails; the empty allowlist mechanism remains for future approved exceptions only.
3. **Role-selectable entry point design (api/worker/compaction/analytics) documented and stubbed behind flags — met for stub scope.**
   - `apps/openengage/src/config/role.rs` defines `Role::{AllInOne, ServeApi, Worker, Compaction, Analytics}` with `DEFAULT = AllInOne`, capability methods (`runs_api`, `runs_workers`, `runs_compaction`, `runs_analytics`), and `as_str`.
   - Selection: leading global `--role <name>` / `--role=<name>` (before the first positional argument/subcommand; CLI wins, including over invalid env) or `OPENENGAGE_ROLE` from process env or `.env` (matching framework precedence). Unknown/missing/non-UTF-8 values print an error listing valid roles and exit status 2. Subcommand flags such as `user create --role owner` and `user set-role --role admin` are preserved untouched.
   - The framework console rereads process argv, so `main` strips leading role args and re-executes the binary with `OPENENGAGE_ROLE` set; unrelated args/help/framework commands work (`--role worker --help` and `--role=worker --help` exit 0).
   - `app::configure_for_role(role)` gates app routes and app middleware to API roles and worker/compaction ticks to their roles; `app::configure()` delegates to `AllInOne` with the original builder order. Non-API roles omit app routes/middleware/out-of-role ticks.
   - **Limitations:** flag/stub only, not process isolation. Non-API roles still use the framework's default HTTP listener when launched with no explicit command; per-role pool/queue/memory budgets, separate command/process handling, and role-aware readiness belong to RES-001. Readiness still requires recent worker beats, so a `serve-api`-only process reports not-ready until RES-001. `analytics` is a reserved capability with no analytics tick yet.

## Files changed

### SQL drain follow-up (`desxz/core-004-sql-drain`)

- **Drained app files (10):** `apps/openengage/src/http/auth.rs`, `apps/openengage/src/http/handlers/connectors/flows.rs`, `apps/openengage/src/http/handlers/dashboard/profiles.rs`, `apps/openengage/src/http/handlers/delivery.rs`, `apps/openengage/src/http/handlers/delivery/outbound.rs`, `apps/openengage/src/http/handlers/delivery/templates.rs`, `apps/openengage/src/http/handlers/delivery/unsubscribe.rs`, `apps/openengage/src/http/handlers/journeys.rs`, `apps/openengage/src/http/handlers/workflows.rs`, `apps/openengage/src/http/middleware/idempotency.rs`.
- **Drained engine files (16):** `crates/engine/src/channels/refresh.rs`, `crates/engine/src/connectors/privacy.rs`, `crates/engine/src/connectors/snapshot.rs`, `crates/engine/src/delivery/dispatch.rs`, `crates/engine/src/delivery/dispatch/recipient.rs`, `crates/engine/src/delivery/policy.rs`, `crates/engine/src/delivery/provider_events.rs`, `crates/engine/src/import_engine/batch.rs`, `crates/engine/src/import_engine/prepare.rs`, `crates/engine/src/ingestion/records.rs`, `crates/engine/src/journeys/definitions.rs`, `crates/engine/src/journeys/scheduling.rs`, `crates/engine/src/journeys/transitions.rs`, `crates/engine/src/security/erasure_connectors.rs`, `crates/engine/src/security/vault.rs`, `crates/engine/src/segments/capture.rs`.
- **Storage repositories modified (18):** `crates/storage/src/accounts.rs`, `crates/storage/src/channels.rs`, `crates/storage/src/delivery.rs`, `crates/storage/src/delivery/ledger.rs`, `crates/storage/src/delivery/outbox.rs`, `crates/storage/src/delivery/policy.rs`, `crates/storage/src/delivery/templates.rs`, `crates/storage/src/identity.rs`, `crates/storage/src/imports/job.rs`, `crates/storage/src/ingestion.rs`, `crates/storage/src/journeys/runs.rs`, `crates/storage/src/journeys/scheduling.rs`, `crates/storage/src/lib.rs`, `crates/storage/src/segments.rs`, `crates/storage/src/segments/definitions.rs`, `crates/storage/src/segments/jobs.rs`, `crates/storage/src/segments/membership.rs`, `crates/storage/src/workflows.rs`.
- **New storage modules (4):** `crates/storage/src/advisory.rs` (transaction/session/shared advisory locks), `crates/storage/src/delivery/erasure.rs` (connector-erasure queries), `crates/storage/src/idempotency.rs` (live idempotency lookup/store), `crates/storage/src/segments/capture.rs` (capture transaction statements).
- **Tests/scripts/docs:** `crates/engine/tests/sql_drain_storage.rs` (new DB-backed storage-API coverage), `scripts/check-sql-boundaries.py`, `scripts/legacy-sql-allowlist.txt`, `docs/engineering/DEPENDENCY_DIRECTION.md`, `docs/engineering/implementation/tasks/CORE-004.md`, `docs/engineering/evidence/CORE-004.md`, `docs/engineering/IMPLEMENTATION_STATUS.md`, `docs/engineering/implementation/TASK_GRAPH.yaml`.

### Original CORE-004 implementation (`9c508a0`)

- `crates/storage/src/stores.rs` — traits, types, adapters.
- `crates/storage/src/lib.rs` — module + re-exports.
- `crates/storage/tests/storage_traits.rs` — trait/type contract tests.
- `crates/engine/tests/storage_traits.rs` — DB adapter delegation test (disposable PG18).
- `apps/openengage/src/config/role.rs` — `Role` enum, OsString-safe parser, `.env`/process env resolution.
- `apps/openengage/src/config/mod.rs` — role module.
- `apps/openengage/src/app.rs` — `configure_for_role` gating, middleware gated to API roles.
- `apps/openengage/src/main.rs` — role resolution, argv role stripping + re-exec, exit code 2 on usage errors.
- `apps/openengage/src/lib.rs` — export `configure_for_role`.
- `apps/openengage/src/http/handlers/analytics.rs` — handler uses `ProjectionStore`.
- `apps/openengage/tests/role_flags.rs` — role parsing, precedence, capabilities, routing, subcommand `--role` preservation, binary flag/`.env`/non-UTF-8 tests.
- `scripts/check-sql-boundaries.py` — code/literal-aware SQL boundary checker.
- `scripts/test_sql_boundaries.py` — 24 checker self-tests (including unchecked macros, per-call-site import counting, `extern crate` alias, re-exports/cross-module imports, wildcard/grouped wildcard imports, anonymous `as _` imports).
- `scripts/legacy-sql-allowlist.txt` — exact per-file legacy SQL allowlist (originally 26 files, 73 sites; emptied to comments only by the SQL drain follow-up).
- `scripts/check-dependencies.sh` — forbidden edges + SQL checker/self-tests.
- `docs/engineering/DEPENDENCY_DIRECTION.md` — current crate edges, SQL status, trait seams, role stub/limitations.
- `docs/engineering/implementation/tasks/CORE-004.md` — status `completed` + implementation evidence.
- `docs/engineering/evidence/CORE-004.md` — this file.

## TDD evidence

- **Storage traits RED → GREEN:** `cargo test -p open-engage-storage --test storage_traits` and `cargo test -p open-engage-engine --test storage_traits` failed before implementation with unresolved `EventStore`/`EventReader`/`ProjectionStore`/adapter symbols; after implementation storage tests passed 6/6 and engine delegation test passed 1/1 on disposable PG18 (`OPENENGAGE_PG18_CONTAINER=oe-pg18-core004 OPENENGAGE_PG18_PORT=55436`).
- **SQL boundary RED → GREEN:** initial self-tests failed before the checker existed (missing script); review-hardening self-tests failed 6 cases on old checker (whitespace/word-boundary detection, imported/aliased/grouped/prelude SQL, cfg(test) in comments/strings hiding production SQL, cfg(all(test,...)) exclusion, field-attribute safety, string-literal false positives). A second review found unchecked macros, per-import counting, and `extern crate sqlx as` alias bypasses; a third review found `pub use` re-export/cross-module import, grouped wildcard, wildcard-growth, and anonymous `as _` bypasses/false positives; new self-tests failed against the old checker, then after the fixes `python3 scripts/test_sql_boundaries.py` passed 24/24 and the repo check reported 73 allowlisted sites/26 files, 0 unallowlisted at that time (now 0/0 after the drain).
- **Role stub RED → GREEN:** initial `cargo test -p openengage --test role_flags` failed unresolved `app::config::role`, `Role`, `configure_for_role`; review-hardening RED failed compile with missing `Role::from_os_args` for non-UTF-8 tests. A second review found the greedy `--role` parser stripped `user create --role owner`; the new scoping/CLI regression tests failed against the old parser and pass after the fix. Role tests: 14/14 (unchanged).
- **SQL drain coverage:** `crates/engine/tests/sql_drain_storage.rs` adds 4 DB-backed tests covering the new storage APIs (advisory locks, repeatable-read isolation, idempotency, ingestion savepoints/timeouts, account/template/channel/outbox/import/identity/workflow helpers, journey/segment trigger/job/capture helpers, dispatch eligibility/channel policy/ledger/erasure helpers), including unsubscribe consent DB-clock/default semantics (`identity::insert_unsubscribe_consent`); all 4 pass. Existing scoped engine/app integration suites verify behavior preservation across dispatch, delivery recovery, imports, identity, journeys, privacy, templates, workflows, audience/segments, and HTTP handlers.

## Review record

Independent read-only reviews (general subagents) found and drove these fixes:

1. **Initial implementation review (before `dc6c49f`):**
   - High — role flag unusable with framework argv parser / `.env` role ignored: fixed with leading role-arg re-exec, CLI-first precedence, framework `Env::from_process()` fallback, non-UTF-8-safe parsing; regression tests added.
   - High/Medium — non-API roles still registered middleware and used default HTTP listener: middleware moved inside the API branch; framework default-listener limitation documented for RES-001.
   - Medium — SQL checker missed imports/aliases/grouped/prelude, whitespace, identifier prefixes: code-masking checker with word boundaries/import detection added.
   - Medium — `strip_cfg_test_items` comment/string/byte hazards and `cfg(all(test,...))`: single-pass masking and strict test-only cfg stripping added; `not(test)`/field attributes stay scanned.
2. **Post-commit review of `dc6c49f` (follow-up fixes):**
   - **High — `--role` collided with `user create --role owner` / `user set-role --role admin`.** Fixed: `Role::split_cli_role` only treats leading options before the first positional argument or `--` as process-role flags; main relaunch uses the same split; subcommand `--role` is preserved. Regression tests cover both split helpers and binary execution of `user create`/`user set-role` (new count: 14 role tests).
   - **Medium — SQL checker bypasses (unchecked sqlx macros, per-import counting, `extern crate sqlx as` alias).** Fixed: added all six `*_unchecked!` macro names, per-call/reference counting for imported/aliased SQL names, and `extern crate` alias detection. Self-tests added (`2` new tests, total 21); legacy baseline unchanged at 73 sites/26 files because existing legacy files use direct `sqlx::` paths.
3. **Follow-up review of `27f8c7c`:**
   - **Medium — remaining SQL checker bypasses/regression (`pub use sqlx::query;`, `use crate::db::query; query(...)`, `use sqlx::{self, *};`, `use sqlx::*;` call growth, `as _` underscore false positives).** Fixed: `USE_STMT` includes `pub(...) use`; re-exported SQL imports count once; SQL-named bindings are tracked from non-sqlx imports too; wildcard/prelude imports count the import plus unqualified SQL references/executor methods; anonymous `as _` imports count once and never add `_` to tracked locals. Self-tests increased to 24; legacy baseline remains 73 sites/26 files because existing legacy files use direct `sqlx::` paths. Docs now state the checker is a source lint/not a cross-file name resolver.
   - **Low — role-gating tests only verified route registration.** Partially addressed: capability matrix and route registration are tested, plus binary/CLI role tests; middleware omission and actual tick-registration branches are still verified by code inspection rather than a direct test assertion (framework `Application` does not expose middleware/tick lists publicly). This remains a test-coverage limitation, not a behavior claim.

4. **Final verification of `9c508a0`:** independent read-only re-review **approved** the commit; confirmed the `pub use`/cross-module, wildcard/grouped-wildcard, call-growth and `as _` probes are fixed, self-tests/dependency checks pass, and docs accurately describe the checker as a source lint. Non-blocking Low: conservative overcounts in rare mixed prelude/wildcard import combinations; at that point the baseline remained exactly 73 sites/26 files.
5. **SQL drain review (`desxz/core-004-sql-drain`):** independent review **approved** commit `75273e6` with four Low notes, addressed in a follow-up commit:
   - Low — unsubscribe consent timestamp source changed: restored exact DB-clock and schema-default semantics via `identity::insert_unsubscribe_consent` (`clock_timestamp()`, defaults for actor/evidence) called from the handler; focused assertions added to `sql_drain_storage`.
   - Low — import consent latest tie-break: retained the deterministic `consent_id DESC` tie-break as a documented intentional improvement (not reverted to nondeterminism).
   - Low — duplicate `channels::lock_channel_limit`: removed; tests use only `delivery::lock_channel_limit`.
   - Low — error variant shift (`sqlx::Error` -> `StorageError::Db` -> `EngineError::Storage`): documented as an equivalent mapping to the previous direct `EngineError::Database` path and handler/problem responses.
   The SQL-drain follow-up and Low-note fixes were integrated onto the goal branch (`c8278b9`, `b422bb9`); graph status is `completed`.

## Verification commands/results (final state)

- `python3 scripts/test_sql_boundaries.py` — **OK (24 tests)**.
- `./scripts/check-dependencies.sh` — **dependency checks ok: 10 workspace packages, 44 reviewed duplicate versions**; **sql boundary check ok: 0 allowlisted legacy production SQL site(s) across 0 file(s); 0 unallowlisted**; self-tests **OK (24 tests)**.
- `cargo clippy -p open-engage-storage -p open-engage-engine -p openengage --all-targets --offline -- -D warnings` — **pass**.
- `cargo check -p openengage --offline` — **pass**.
- On disposable PostgreSQL 18 (`OPENENGAGE_PG18_CONTAINER=oe-pg18-core004-drain`, `OPENENGAGE_PG18_PORT=55438`), final state:
  - `cargo test -p open-engage-storage --offline -- --test-threads=1` — **15 passed, 0 failed** (lib 9, `storage_traits` 6; plus 0-test doc/bin targets).
  - `cargo test -p open-engage-engine --offline --lib -- --test-threads=1` — **118 passed, 0 failed**.
  - `cargo test -p openengage --offline --lib -- --test-threads=1` — **61 passed, 0 failed**.
  - `cargo test -p open-engage-engine --offline --test sql_drain_storage -- --test-threads=1` — **4 passed, 0 failed**.
  - Engine integration suites (`--test-threads=1`): `audience_lifecycle` 11, `channel_dispatch_matrix` 6, `channel_env_dispatch` 1, `delivery_recipient` 2, `delivery_recovery` 10, `import_recovery` 1, `ingest_identity` 4, `journey_recovery` 2, `privacy_connectors` 4, `privacy_recovery` 2, `storage_traits` 1, `template_contract` 4, `workflows` 9 — **57 passed, 0 failed**.
  - App integration suites (`--test-threads=1`): `audience_http` 2, `channel_matrix_http` 1, `channels_http` 5, `channels_sends_http` 2, `dashboard_reads` 2, `external_consent_http` 4, `marketplace_http` 4, `profile_timeline_http` 1, `runtime` 6 — **27 passed, 0 failed**.
- `cargo test -p open-engage-storage --test storage_traits` (6 passed) and `cargo test -p openengage --test role_flags` (14 passed) were also part of the original CORE-004 verification; the role flag implementation is unchanged by the SQL drain.
- **Low-note follow-up verification** on disposable PostgreSQL 18 (`OPENENGAGE_PG18_CONTAINER=oe-pg18-core004-drain2`, `OPENENGAGE_PG18_PORT=55439`, `CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0`): `cargo test -p open-engage-engine --offline --test sql_drain_storage -- --test-threads=1` — **4 passed, 0 failed** (including unsubscribe DB-clock/default assertions); `cargo test -p open-engage-storage --offline -- --test-threads=1` — **15 passed, 0 failed** (lib 9 + `storage_traits` 6); `audience_lifecycle` 11 and `privacy_connectors` 4 — **all passed**; `cargo test -p openengage --offline --lib -- --test-threads=1` — **61 passed, 0 failed**; `cargo clippy -p open-engage-storage -p open-engage-engine -p openengage --all-targets --offline -- -D warnings` — **pass**; `./scripts/check-dependencies.sh` and `python3 scripts/test_sql_boundaries.py` — **green (0 allowlisted/0 files, 0 unallowlisted; 24 self-tests)**.
- Full workspace suite was **not rerun** for the SQL drain follow-up (scoped packages/tests only, per request). The earlier `9c508a0` workspace run was **607 passed, 0 failed, 2 ignored across 71 binaries**; that result is historical for the pre-drain tree.
- Scoped `rustfmt` on the new SQL-drain files passed; broader repo-wide `cargo fmt --check` retains the pre-existing `crates/storage` drift documented in `BASE-001`.

## Risks / remaining work

- Criterion 2 is met (0 allowlisted sites, 0 unallowlisted); the SQL drain and Low-note fixes are integrated (`c8278b9`, `b422bb9`), graph status is `completed`, and dependents are unblocked. Future SQL exceptions would require architecture review and an allowlist entry.
- Role stub does not isolate processes/listeners; non-API roles still start framework default HTTP listener and shared migrations/schema/CLI commands; readiness is worker-centric. RES-001 owns these plus per-role budgets and process binaries.
- Process role selection must be leading (before subcommand); placing `--role` after a subcommand intentionally belongs to that subcommand.
- Middleware omission and tick-registration branches for roles are verified by inspection; tests assert capability matrix and route registration, not the framework's private middleware/tick lists.
- SQL checker is a source lint, not a full Rust resolver; aliases/re-exports chained through additional third modules are not followed across files.
- Role `.env` resolution reads `.env` from process cwd at startup (same as framework); non-UTF-8 `.env` cannot be parsed and falls through to framework env validation, while non-UTF-8 process `OPENENGAGE_ROLE`/argv is rejected loudly.
- DB-backed verification requires a working Docker/OrbStack daemon and disposable PostgreSQL 18; the SQL drain ran scoped suites, not the full workspace suite.
- SQL drain tests use raw SQL fixtures inside `crates/engine/tests/sql_drain_storage.rs`; test-only SQL under `tests/` is excluded from the production SQL boundary check by design.
