# Dependency direction and runtime boundaries

Status: **current repository state** (CORE-004, 2026-12-31). This document records
what the code enforces today, not a target-state design. ADR-016 defines the
modular-monolith direction; ADR-022 keeps the SQL migration incremental rather
than a big-bang rewrite.

## Workspace crate edges

Source of truth: `cargo metadata --format-version 1 --locked` (normal workspace
dependencies; test-only dev edge noted separately).

| Crate | Normal workspace deps | Dev-only | Responsibility |
| --- | --- | --- | --- |
| `open-engage-domain` | none | none | Pure types, canonical JSON, rule AST, event contracts. No I/O, web, or DB. |
| `open-engage-contracts` | `domain` | none | Wire types, problem codes, OpenAPI, config. No I/O, web, or DB. |
| `open-engage-formats` | `domain` | none | Pure canonical event codec/format versions. No storage/engine/SQL/app. |
| `open-engage-connectors` | `domain` | `testkit` | Pure provider/channel adapters and signing. No storage/engine/SQL. |
| `open-engage-storage` | `domain`, `migrators` | none | SQL repositories and SQL-facing traits (`stores.rs`). Owns production SQL; uses the migration runner for ledger-derived readiness. |
| `open-engage-migrators` | none | none | Single versioned SQL migration chain, runner, adoption and ledger-derived status only. No `storage`/`engine` dependency. |
| `open-engage-engine` | `domain`, `contracts`, `storage`, `connectors` | `testkit` | Business workflows/orchestration; no app or SDK dependency. |
| `open-engage-testkit` | `migrators`, `storage` | none | Test-only PostgreSQL fixture support (creates/drops test databases). |
| `open-engage-sdk` | none | none | Standalone Rust wire SDK. |
| `openengage` (app) | `connectors`, `contracts`, `domain`, `engine`, `migrators`, `storage` | `testkit` | HTTP/dashboard entry point, CLI commands, workers, role selection. |

Edges enforced by `scripts/check-dependencies.sh` (run in quality CI):

- `domain`, `contracts` may not depend on `sqlx`, `reqwest`, `laravel-rust`,
  `storage`, or `engine`.
- `connectors` may not depend on `sqlx`, `storage`, or `engine`.
- `formats` may not depend on `sqlx`, `storage`, `engine`, or `openengage`.
- `storage` may not depend on `engine`, `sdk`, or `openengage`; `migrators` has
  no workspace dependency (in particular no `storage` dependency, so the edge is
  `storage -> migrators` only); `engine` may not depend on `openengage` or `sdk`.
- No workspace cycles; no production `open_engage_testkit` imports; no I/O in
  pure `domain`/`contracts`; no unreviewed duplicate version growth; 10
  workspace packages, baseline 44 reviewed duplicate versions.

## SQL boundary

Production SQL belongs in `crates/storage` (repositories, traits) or
`crates/migrators` (DDL only). `scripts/check-sql-boundaries.py` scans production
Rust sources under `crates/*/src`, `apps/*/src`, and `sdks/*/src` for
`sqlx::query*`, `sqlx::raw_sql`, `sqlx::Executor`, and `sqlx::QueryBuilder`
(whitespace-tolerant, word-bounded, including `*_unchecked!` macros) plus SQL
imports/aliases (`use sqlx::query`, grouped imports, `sqlx::prelude::*` and
wildcard imports, `pub use` re-exports, cross-module imports of SQL-named
symbols, `use sqlx as ...`, `extern crate sqlx as ...`) counted per
call/reference site (wildcard/prelude imports count the import plus unqualified
SQL calls/executor methods) after masking comments and string/char/byte/C/raw
literals. Anonymous `as _` imports count once without treating every `_` token
as a site. It removes inline `#[cfg(test)]` items
(including `#[cfg(all(test, ...))]`) and excludes `tests/`/`examples/`
directories, `tests.rs`, `*_tests.rs`, and the test-only `crates/testkit` crate;
`#[cfg(not(test))]` production code stays scanned. Type imports (`sqlx::PgPool`,
`sqlx::Acquire`) and error types (`sqlx::Error`) are not SQL sites and are not
flagged. `scripts/test_sql_boundaries.py` self-tests the checker and is run by
`scripts/check-dependencies.sh`. The checker is a source lint, not a Rust name
resolver; aliases/re-exports chained through additional third modules are not
followed across files, so architecture review remains required for new SQL.

**Current state is not yet fully confined.** The boundary check fails on new or
grown SQL, but 73 legacy production SQL sites across 26 files remain outside
`crates/storage`/`crates/migrators` and are pinned by exact per-file counts in
`scripts/legacy-sql-allowlist.txt`:

- `apps/openengage`: 10 files, 15 sites (HTTP auth, handler reads/writes,
  idempotency middleware).
- `crates/engine`: 16 files, 58 sites (channels, connectors, delivery, import,
  ingestion, journeys, security, segments).

The allowlist fails if a file grows above its pinned count, if a site disappears
without reducing the entry, or if an entry is missing/stale. Moving legacy sites
into `crates/storage` is the incremental `LEG-*`/`STO-*` work under ADR-022; new
code must not add allowlist entries without architecture review. Test-only hits
(such as `accounts.rs`/`maintenance.rs` inline tests and `testkit` database
setup) are excluded and are not production SQL.

## Storage trait seams

`crates/storage/src/stores.rs` exposes object-safe traits (`BoxFuture`-based,
no new dependency) re-exported from the storage crate root:

- `EventStore::append(NewEvent)` -> `received_at`; adapter `RowLogEventStore`
  commits through `ingestion::insert_event`.
- `EventReader::profile_events(ProfileEventQuery)` -> `Vec<EventRow>`; adapter
  `RowLogEventReader` delegates to `ingestion::list_profile_events`.
- `ProjectionStore::report_anchor_hour` / `event_volume_hourly`; adapter
  `EventVolumeProjectionStore` delegates to `storage::analytics`.

Existing callers are unchanged except the app event-volume HTTP handler, which
now calls `ProjectionStore` through `EventVolumeProjectionStore`. The engine
still imports `storage` directly; traits are additive seams for later dual-read/
dual-write migration (`STO-004`, `ANA-*`).

## Role-selectable entry point (stub)

`apps/openengage/src/config/role.rs` defines `Role` with `AllInOne` (default),
`ServeApi`, `Worker`, `Compaction`, and `Analytics`. Selection comes from a
leading global `--role <name>` / `--role=<name>` before the first positional
argument/subcommand (CLI wins over an invalid environment value) or
`OPENENGAGE_ROLE` from the process environment or `.env` (matching framework
precedence); an unknown, missing, or non-UTF-8 value exits with status 2 and a
message listing valid roles. `--role` after a subcommand belongs to that
subcommand (`user create --role owner`, `user set-role --role admin`), so
process role selection must precede the command. Because the framework console
rereads process argv, `main` strips leading role arguments and re-executes the
same binary with `OPENENGAGE_ROLE` set; unrelated arguments and framework
commands/help are left to the framework CLI.

`app::configure_for_role(role)` gates registration; `app::configure()` remains
`configure_for_role(Role::AllInOne)` with the original builder order:

| Role | App HTTP routes/middleware | Framework default HTTP listener | Worker ticks (segments, journeys, delivery, security, import, connectors) | Partition maintenance tick |
| --- | --- | --- | --- | --- |
| `all-in-one` | yes | yes | yes | yes |
| `serve-api` | yes | yes | no | no |
| `worker` | no | yes (stub limitation) | yes | no |
| `compaction` | no | yes (stub limitation) | no | yes |
| `analytics` | no | yes (stub limitation) | no | no (reserved stub; no analytics tick exists yet) |

This is a flag/stub only, not process isolation. Non-API roles omit app routes,
middleware, and out-of-role ticks, but `ApplicationBuilder::run()` with no
explicit CLI command still starts the framework's default HTTP listener until
RES-001 adds separate workload commands/budgets/process separation. All roles
register the same app CLI commands (`user`, `api-key`, `audit`, `migrate`,
`migrate:status`, and the disabled `migrate:fresh`, `make:migration`, and
`schema:dump`); framework migrations and schema registration are removed, and the
app-defined `schema:dump` replacement keeps the framework command disabled. Today's readiness
probe still requires recent worker beats, so a `serve-api`-only process reports
not-ready until RES-001 makes readiness role-aware.
