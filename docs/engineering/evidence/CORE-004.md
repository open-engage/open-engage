# CORE-004 implementation evidence (in review)

- **Task:** CORE-004 — Repository architecture foundations: storage traits, crate/module boundaries, role flags
- **Status:** in-review (criteria 1 and 3 met; criterion 2 partially met)
- **Date:** 2026-12-31
- **Branch:** `desxz/core-004-foundations`
- **Owner role:** platform-architect

## Acceptance criteria mapping

1. **EventStore/EventReader/ProjectionStore trait boundaries introduced without breaking existing callers — met.**
   - `crates/storage/src/stores.rs` defines object-safe `BoxFuture`-based traits (`EventStore`, `EventReader`, `ProjectionStore`), request/response types (`NewEvent`, `ProfileEventQuery`), and PostgreSQL adapters (`RowLogEventStore`, `RowLogEventReader`, `EventVolumeProjectionStore`), re-exported from `crates/storage/src/lib.rs`.
   - `RowLogEventStore::append` opens a transaction, calls `ingestion::insert_event`, commits, and returns `received_at`; `RowLogEventReader::profile_events` delegates to `ingestion::list_profile_events`; `EventVolumeProjectionStore` delegates to `analytics::report_anchor_hour` / `event_volume_hourly`. Behavior and SQL stay in existing storage functions.
   - Existing analytics HTTP handler (`apps/openengage/src/http/handlers/analytics.rs`) now calls `ProjectionStore` through `EventVolumeProjectionStore` as a safe existing caller; other callers remain on existing functions.
2. **Dependency direction document matches code and no SQL exists outside storage/migrators — partially met.**
   - `docs/engineering/DEPENDENCY_DIRECTION.md` records the actual workspace crate edges (verified via `cargo metadata`), enforced forbidden edges, trait seams, SQL boundary, and role stub behavior/limitations.
   - `scripts/check-dependencies.sh` adds `connectors -> {sqlx, storage, engine}` and `formats -> {sqlx, storage, engine, openengage}` forbidden edges and runs `scripts/check-sql-boundaries.py` plus its self-tests.
   - **Gap:** production SQL is not fully confined today. The checker pins **73 legacy production SQL sites across 26 files** outside `crates/storage`/`crates/migrators` in `scripts/legacy-sql-allowlist.txt` per ADR-022 (`apps/openengage`: 10 files/15 sites; `crates/engine`: 16 files/58 sites; 0 unallowlisted). New or grown SQL fails; moving these sites is incremental `LEG-*`/`STO-*` work, not done here.
3. **Role-selectable entry point design (api/worker/compaction/analytics) documented and stubbed behind flags — met for stub scope.**
   - `apps/openengage/src/config/role.rs` defines `Role::{AllInOne, ServeApi, Worker, Compaction, Analytics}` with `DEFAULT = AllInOne`, capability methods (`runs_api`, `runs_workers`, `runs_compaction`, `runs_analytics`), and `as_str`.
   - Selection: `--role <name>` / `--role=<name>` (CLI wins, including over invalid env) or `OPENENGAGE_ROLE` from process env or `.env` (matching framework precedence). Unknown/missing/non-UTF-8 values print an error listing valid roles and exit status 2.
   - The framework console rereads process argv, so `main` strips role args and re-executes the binary with `OPENENGAGE_ROLE` set; unrelated args/help/framework commands work (`--role worker --help` and `--role=worker --help` exit 0).
   - `app::configure_for_role(role)` gates app routes and app middleware to API roles and worker/compaction ticks to their roles; `app::configure()` delegates to `AllInOne` with the original builder order. Non-API roles omit app routes/middleware/out-of-role ticks.
   - **Limitations:** flag/stub only, not process isolation. Non-API roles still use the framework's default HTTP listener when launched with no explicit command; per-role pool/queue/memory budgets, separate command/process handling, and role-aware readiness belong to RES-001. Readiness still requires recent worker beats, so a `serve-api`-only process reports not-ready until RES-001. `analytics` is a reserved capability with no analytics tick yet.

## Files changed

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
- `apps/openengage/tests/role_flags.rs` — role parsing, precedence, capabilities, routing, binary flag/`.env`/non-UTF-8 tests.
- `scripts/check-sql-boundaries.py` — code/literal-aware SQL boundary checker.
- `scripts/test_sql_boundaries.py` — 19 checker self-tests.
- `scripts/legacy-sql-allowlist.txt` — exact per-file legacy SQL counts (26 files, 73 sites).
- `scripts/check-dependencies.sh` — forbidden edges + SQL checker/self-tests.
- `docs/engineering/DEPENDENCY_DIRECTION.md` — current crate edges, SQL status, trait seams, role stub/limitations.
- `docs/engineering/implementation/tasks/CORE-004.md` — status `in-review` + implementation evidence.
- `docs/engineering/evidence/CORE-004.md` — this file.

## TDD evidence

- **Storage traits RED → GREEN:** `cargo test -p open-engage-storage --test storage_traits` and `cargo test -p open-engage-engine --test storage_traits` failed before implementation with unresolved `EventStore`/`EventReader`/`ProjectionStore`/adapter symbols; after implementation storage tests passed 6/6 and engine delegation test passed 1/1 on disposable PG18 (`OPENENGAGE_PG18_CONTAINER=oe-pg18-core004 OPENENGAGE_PG18_PORT=55436`).
- **SQL boundary RED → GREEN:** initial self-tests failed before the checker existed (missing script); review-hardening self-tests failed 6 cases on old checker (whitespace/word-boundary detection, imported/aliased/grouped/prelude SQL, cfg(test) in comments/strings hiding production SQL, cfg(all(test,...)) exclusion, field-attribute safety, string-literal false positives). After rewrite, `python3 scripts/test_sql_boundaries.py` passed 19/19 and repo check reports 73 allowlisted sites/26 files, 0 unallowlisted.
- **Role stub RED → GREEN:** initial `cargo test -p openengage --test role_flags` failed unresolved `app::config::role`, `Role`, `configure_for_role`; review-hardening RED failed compile with missing `Role::from_os_args` for non-UTF-8 tests. After implementation (including argv-strip re-exec and `.env`/non-UTF-8 handling), role tests passed 11/11.

## Review record

Independent read-only review (general subagent) findings and fixes:

1. **High — `--role` flag unusable with framework argv parser; `.env` role ignored.** Fixed by stripping role args and re-executing the binary with `OPENENGAGE_ROLE`, CLI-first precedence over invalid env, and using framework `Env::from_process()` for `.env` fallback. Regression tests added for valid `--role`/`--help`, CLI-overrides-invalid-env, `.env` role, non-UTF-8 env/arg.
2. **High/Medium — non-API roles still registered middleware and used default HTTP listener.** Middleware moved inside the API-role branch; docs/task/evidence now state the framework default listener limitation until RES-001 (no process-isolation claim).
3. **Medium — SQL checker bypasses (`use sqlx::query`/aliases/grouped/prelude, whitespace, identifier prefixes).** Checker now masks non-code, detects imports/aliases/grouped SQL imports/prelude/crate aliases with word boundaries and whitespace tolerance; self-tests added. Legacy baseline unchanged at 73/26.
4. **Medium — `strip_cfg_test_items` raw-text/comment/string/byte-string hazards and `cfg(all(test,...))`.** Checker now masks comments and string/char/byte/C/raw literals single-pass, strips only test-only cfg items including `all(test, ...)` (not `not(test)`/`any(...)`), and does not hide production after non-item field attributes; self-tests added and passing.
5. **Low — non-UTF-8 role input silent fallback/panic.** Uses `args_os`/`var_os`/`OsString` and returns `RoleError::InvalidUtf8`; tests added.

## Verification commands/results (final state)

- `python3 scripts/test_sql_boundaries.py` — **OK (19 tests)**.
- `./scripts/check-dependencies.sh` — **dependency checks ok: 10 workspace packages, 44 reviewed duplicate versions**; **sql boundary check ok: 73 allowlisted legacy production SQL site(s) across 26 file(s); 0 unallowlisted**; self-tests **OK (19 tests)**.
- `cargo test -p open-engage-storage --test storage_traits` — **6 passed, 0 failed**.
- `cargo test -p openengage --test role_flags` — **11 passed, 0 failed**.
- `cargo check -p open-engage-storage -p open-engage-engine -p openengage` — **pass**.
- `cargo clippy -p open-engage-storage -p open-engage-engine -p openengage --all-targets -- -D warnings` — **pass**.
- Scoped `rustfmt --edition {2021,2024} --config skip_children=true --check` on all changed Rust files — **pass**. (`cargo fmt --all -- --check` still reports pre-existing drift only in unrelated baseline `crates/storage/src/{channels,channels_tests,dashboard,delivery/connectors,identity,ingestion,security/erasure,security/vault,workflows}.rs`; not reformatted.)
- Earlier in this worktree with disposable PostgreSQL 18 (`oe-pg18-core004`, port `55436`): `cargo test --workspace` — **607 passed, 0 failed, 2 ignored across 71 binaries** (includes `crates/engine/tests/storage_traits.rs`), and workspace `cargo check`/`cargo clippy --workspace --all-targets -- -D warnings` passed. Final re-run of the DB-backed engine test was blocked by the local OrbStack Docker socket returning `EOF`; direct run without `OPENENGAGE_TEST_DATABASE_URL` fails with `MissingUrl` (not bypassed). Storage adapter code was unchanged after the passing PG18 run.

## Risks / remaining work

- Criterion 2 is not fully met: 73 legacy SQL sites across 26 files remain allowlisted; remove incrementally under ADR-022 `LEG-*`/`STO-*`, updating exact counts per file.
- Role stub does not isolate processes/listeners; non-API roles still start framework default HTTP listener and shared migrations/schema/CLI commands; readiness is worker-centric. RES-001 owns these plus per-role budgets and process binaries.
- Role `.env` resolution reads `.env` from process cwd at startup (same as framework); non-UTF-8 `.env` cannot be parsed and falls through to framework env validation, while non-UTF-8 process `OPENENGAGE_ROLE`/argv is rejected loudly.
- DB-backed verification requires a working Docker/OrbStack daemon; final environment could not reach it.
