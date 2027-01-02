# Database migration

Status: **Implemented by MIG-002** (owner-approved via ADR-017). Date: 2026-12-31.
Completion evidence: [`docs/engineering/evidence/MIG-002.md`](../evidence/MIG-002.md).
Task: `MIG-002` (M01); cleanup `LEG-004` (M12); decision ADR-017.

This document originated as the MIG-002 design blueprint against repository state HEAD
`4606307`. It defines how Open-Engage reaches a **single ordered, checksummed schema
migration chain**, preserves existing installations, and performs online schema changes
safely. Sections 2–7 remain the design contract; section 1 is retained as historical
pre-MIG-002 context.

Current implementation state (pre-release baseline v1):

- The runtime schema is the single ordered, checksummed baseline
  `crates/migrators/migrations/0001_initial_schema.sql` (version 1), run by
  `crates/migrators/src/lib.rs::MigrationRunner` with ledger `app.schema_migrations`,
  a dedicated advisory-lock session, bounded lock/statement timeouts, checksum
  validation, and per-migration transaction handling. The project is unreleased, so
  former numbered migrations were folded into this baseline; future changes fold into
  the baseline and do not bump the migration head.
- `pub const DDL`, embedded `*_UPGRADE` constants, the legacy schema reference file,
  framework migrations under `apps/openengage/database/migrations/`, and legacy
  framework adoption code were removed (`LEG-004`).
- Readiness (`crates/storage/src/lib.rs::schema_ready`, `/readyz`, `migrate:status`,
  `migrate --plan`/`--check`) derives from `MigrationRunner::status`.
- **Generic WF-001 development-schema archive:** the first-release baseline omits the
  prototype `workflow` schema. Before running the checksum-gated development-data upgrade
  against an existing database, stop every old app, API and worker process using that
  database. The upgrade takes a lock on the existing `workflow` schema and renames it to
  `workflow_legacy`; it preserves the schema's tables, rows and dependent objects without
  copying or dropping them. The new app does not read or write `workflow_legacy`. Keep the
  archived schema until its contents have been reviewed and any needed export has been
  completed. The populated archive rehearsal and schema-only comparison passed on
  disposable PostgreSQL 18.7 on 2027-01-02; the exact scope and caveat are in the
  [upgrade rehearsal record](../../operations/upgrade-notes-validation.md#first-release-generic-workflow-archive-rehearsal-pass).
- **Preserving existing development data from the pre-release baseline v1**
  (`HEAD e2653a6`, old baseline checksum
  `02cac0438e8d093e3fafadc8438034e3e7dc1e786baae81965c70053efd82990`):
  do not reset the database. Run
  `scripts/migrate-baseline-v1-dev-data.sh` with `OPENENGAGE_DATABASE_URL` (and
  `OPENENGAGE_PSQL` if needed). Stop all app/API/worker processes still using the
  old schema for the whole delta. The script takes exclusive locks on both integration
  bridge tables, custom provider definitions, channel connections/routes, the five
  WF-002 journey bridge tables, scheduled fan-out progress and the legacy segment
  dirty queue before changing or preserving their data, and locks the legacy
  `workflow` schema before renaming it, so application writes cannot race
  the preservation step. It refuses unless the recorded baseline v1
  checksum is the known old checksum, then applies only the released delta
  (refuse if `integration.delivery_bridge`/`integration.connector_bridge` contain
  rows, then drop those empty obsolete tables; remove the obsolete custom-provider
  error-text pointers and constrain response-mapping keys; move the five unused
  `journeys.workflow_*` bridge tables to `journeys_legacy` without cascading on
  later journey deletion; archive removed schedule cursor values to
  `journeys_legacy.schedule_fanout_progress_v1` before dropping `after_ordinal` and
  `completed`; schedule a reconcile for each active
  dynamic segment so existing rolling-window memberships repopulate due-time rows; drop
  `events.partition_policy.cutover_enabled`/`max_drops`, rename `workflow` to
  `workflow_legacy` without dropping its contents, disable obsolete FCM
  server-key/APNs bearer connections and routes while preserving their rows and
  encrypted credentials, materialize pending legacy
  `segments.segment_dirty_users` rows into `ops.tasks`, drop the legacy dirty queue
  and `segments.sweep_cursor`, drop `segments.segment_defs.planner_mode`/`expiry_mode`,
  update comments) and updates the ledger checksum from the checked-in baseline.
  The non-workflow segment and integration portions were rehearsed on disposable PG18
  with existing segment membership and event data before the workflow archive change;
  the membership survived and a durable `segment.reconcile` job was queued to
  rebuild `segments.segment_window_due`. Pending legacy dirty rows are materialized
  into durable `segment.dirty_user` tasks before the queue table drop. A second
  invocation refuses safely (wrong checksum); nonempty integration bridge tables
  also cause an explicit refusal. Export and reconcile those mappings before
  retrying. Back up and verify the backup first, then run the script only while
  the non-production development database is quiesced. Disposable databases are
  for rehearsal; do not run the script against production.

## 1. Pre-MIG-002 state (historical; verified at HEAD `4606307`)

The facts below were **Verified** from the repository at HEAD `4606307` before MIG-002 was
implemented and no longer describe the current code:

1. **Embedded DDL path**: `crates/migrators/src/lib.rs` has
   `pub const DDL: &str = include_str!("../../../docs/specs/02-database-schema.sql");`
   (a 2,769-line SQL script) plus 13 idempotent upgrade SQL blocks (`JOURNEY_WEBHOOK_UPGRADE`,
   `SWEEP_CURSOR_UPGRADE`, `WAITING_SWEEP_CURSOR_UPGRADE`, `SCHEDULED_FANOUT_UPGRADE`,
   `DASHBOARD_PARITY_UPGRADE`, `STITCH_WORKFLOWS_UPGRADE`, `CONNECTOR_MARKETPLACE_UPGRADE`,
   `AUDIENCE_LIFECYCLE_UPGRADE`, `CONNECTOR_ACTIVATION_UPGRADE`, `GOVERNANCE_ROLES_UPGRADE`,
   `INGEST_DEDUPE_FINGERPRINT_UPGRADE`, `CHANNEL_INTEGRATIONS_UPGRADE`,
   `EVENT_VOLUME_UPGRADE`). `up()` takes
   `pg_advisory_xact_lock(hashtextextended('openengage:migrate', 0))`, checks whether
   `app.api_keys` exists, and either executes all upgrade blocks again (existing install)
   or the full DDL plus a subset of upgrades (fresh install), returning `Applied` or
   `AlreadyApplied`. `down()` drops all seven schemas (`app`, `identity`, `events`,
   `segments`, `journeys`, `delivery`, `analytics`) — a dev/test reset, not production
   rollback.
2. **Framework migration path**: `apps/openengage/database/migrations/` has **12 files**
   (initial `0001_01_01_000000_create_openengage_schema.rs` plus 11 dated incremental
   migrations). The initial migration splits the embedded DDL statement-by-statement (a
   hand-written SQL splitter handling quotes/comments/dollar-quotes) unless `app.api_keys`
   already exists, in which case it treats the existing schema as the baseline. The other
   migrations apply incremental changes and are tracked in the framework migration table.
3. **Duplicate/divergent risk**: fresh installs get DDL + a *subset* of upgrades, while
   existing installs get *all* upgrade blocks only, and the framework path separately
   records history. There is no single ordered version table, no checksum, and drift between
   the paths is possible (risk `R-15`). A schema change can be missed on one path, and both
   paths rely on idempotent `IF NOT EXISTS`/`DO $$` guards instead of applied-version state.
4. **Readiness**: `crates/storage/src/lib.rs::schema_ready` checks a long handwritten list
   of `to_regclass`/columns/triggers/constraints. It duplicates schema knowledge, must be
   edited for every change, and cannot detect a partially applied or unexpectedly newer
   schema.
5. **Test/operator usage**: `crates/testkit::TestDb::fresh` creates `oe_test_<uuid>`, calls
   `migrators::up`, checks `schema_ready`, drops with `DROP DATABASE ... WITH (FORCE)`.
   Operators run `openengage migrate --force` (`docs/run-existing-postgres.md`); `/readyz`
   reports readiness.
6. **Schema shape**: seven schemas; `events.events` is daily RANGE-partitioned on
   `occurred_at` with `events_default`, composite PK `(occurred_at, event_id)`, two
   secondary B-trees and statement-level triggers maintaining
   `analytics.event_volume_hourly`; `events.ingest_dedupe` has PK `event_id`, a unique
   partial index on `message_id`, 24 h expiry and content hash.

Decision ADR-017: one ordered, checksummed chain; remove the compile-time 2.7k-line DDL and
duplicate upgrade path after a compatibility bridge; preserve existing upgrade history.
This is the prerequisite for every later schema task (`STO-*`, `DUR-*`, `INT-*`, etc.).

## 2. Target single migration chain

### 2.1 Runner and history table

- One crate-owned runner (`crates/migrators`) owns all schema migrations; framework
  migrations are retired or become a thin wrapper that calls the same runner (no second
  history source). `MIG-002` chooses the concrete embedding; the contract is identical.
- Migration source: ordered, immutable files (SQL, or Rust/embedded SQL if the build
  requires it) under one directory, named `NNNN_description.{sql,rs}` with strictly
  increasing integer versions. Each has: version, name, checksum (SHA-256 of exact bytes),
  `transactional` flag (default true; false only for `CONCURRENTLY`/non-transactional
  statements), optional `applies_to` minimum PG version.
- History table in the application schema, e.g.:

```sql
CREATE TABLE IF NOT EXISTS app.schema_migrations (
    version      BIGINT PRIMARY KEY,
    name         TEXT NOT NULL,
    checksum     TEXT NOT NULL,
    applied_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    execution_ms BIGINT NOT NULL DEFAULT 0
);
```

- `up()` algorithm:
  1. Acquire session/advisory lock `hashtextextended('openengage:migrate', 0)` for the
     whole run (not only an existence probe); re-read history after acquiring.
  2. Verify every applied row's checksum matches the local migration bytes. Any mismatch
     aborts with a clear error (applied migrations are immutable); unknown applied version
     greater than the local head aborts with "database is newer than binary" unless a
     compatibility window explicitly permits it.
  3. Determine pending versions > max applied in order; run each in its own transaction
     when `transactional = true` (or outside a transaction when `false`, serialized by the
     lock) and insert its history row in the same transaction. A failed transactional
     migration rolls back completely; partial non-transactional statements must be
     idempotent or resumable and documented.
  4. Release the lock; return applied/current version. Lock acquisition has a bounded wait
     with a clear operator error if another migrator is running.
- `down()` is **not** a production rollback mechanism. Keep a dev/test-only reset (`drop
  schemas` + history) or per-migration down steps only for local development; production
  rollback is expand/contract + forward migrations (§5). Document this in the CLI help.
- Startup/readiness: replace handwritten `schema_ready` probes with a check derived from
  the runner: history exists, expected migration versions present with matching checksums,
  no unknown newer versions (within declared compatibility range). `/readyz` reports
  `SchemaMismatch { expected, applied }` instead of a generic failure. Migration version is
  logged as a metric/label (`OBS-001`).

### 2.2 Baseline for existing installations

Existing deployments were created by one of: (a) embedded DDL (`migrators::up`),
(b) framework initial migration + subsequent framework migrations, or (c) embedded DDL with
migrator upgrade blocks re-applied. The chain must adopt all of them without re-running
destructive DDL and must preserve their upgrade history.

Rules:

1. **Fresh install** (no `app.api_keys`): run every migration in order from version 1 to
   head; no separate DDL shortcut.
2. **Existing install** (detected via `app.api_keys` and no migration history, or a known
   partial history): run a **baseline adoption** step that records the versions whose
   schema objects already exist as applied, after verifying the catalog prerequisites for
   each (not blind trust). Adoption is per task: build a fixture snapshot of the current
   pre-chain schema (`TestDb` upgrade fixture) and verify the baseline computation produces
   the same catalog as a fresh run.
3. **Preserve history**: every one of the 12 framework migrations and 13 migrator upgrade
   blocks becomes an ordered chain entry (or is proven subsumed by a baseline entry with a
   recorded mapping table in the migration doc). Existing installs are marked at the
   highest equivalent version; pending entries above it run normally. No applied upgrade
   is "lost" or applied twice destructively.
4. **Unknown/newer schema**: if an installation has schema objects not represented in the
   chain, abort with instructions; do not guess. Provide an operator preflight command
   (`migrate --check`/`--plan`) that reports pending versions and checksum status.
5. **Lock and retry**: baseline adoption and normal `up()` are idempotent under the
   advisory lock; concurrent starts serialize. A second run returns `AlreadyApplied`/current
   version.
6. **Bridge period**: until `LEG-004`, the old `migrators::up` entry point may delegate to
   the new runner (and framework migrations become no-ops/wrappers). The embedded DDL bridge
   is removed only after all existing-install baselines are covered and the fresh-vs-upgrade
   parity test is green.

### 2.3 Moving `docs/specs/02-database-schema.sql`

- Split the 2,769-line script into ordered foundational migrations (schema creation,
  tables, indexes, triggers, partitions, seed/reference data if any), or keep it as a
  versioned baseline file referenced by the chain — either way it must no longer be
  `include_str!`-embedded at compile time with a duplicate upgrade path.
- Preserve schema text semantics (constraints, triggers, partition definitions); do not
  "clean up" unrelated schema while splitting — behavior-preserving moves make catalog
  parity provable. Any subsequent change is its own ordered migration.
- Archive/remove `docs/specs/02-database-schema.sql` embedding per `LEG-004` and docs
  policy; update references (`CURRENT_STATE`, docs) to the single chain. The chain files
  become the authoritative schema source.
- Guard in CI (test/script) that fails if the embedded DDL or a second migration history
  path is reintroduced.

## 3. Online migration rules (production-safe schema changes)

All later schema tasks (`STO-*`, `DUR-*`, `INT-*`, `SEG-*`, `LIFE-*`) follow these rules:

1. **Expand / migrate / contract** (see §5): add new columns/tables/indexes without
   breaking current code; deploy tolerant code; backfill; switch reads/writes; contract old
   objects in a later release after the deprecation window.
2. **No long `ACCESS EXCLUSIVE` locks**: set `lock_timeout` (e.g. 2–5 s) and
   `statement_timeout` per migration; retry later if blocked. Avoid table rewrites; adding a
   nullable column or a constant default is metadata-only on PG 11+, but changing types,
   adding volatile defaults or `NOT NULL` without a default can rewrite — use the
   expand/backfill/constraint pattern.
3. **Indexes**: create on large tables with `CREATE INDEX CONCURRENTLY` in a
   non-transactional migration; handle invalid index state and retry; never create a
   blocking index on `events.events` in the same transaction as other DDL. Partitioned
   table indexes follow PostgreSQL rules per version (verify on PG 18); prefer per-partition
   operations where needed.
4. **Constraints**: add `CHECK`/`FOREIGN KEY` as `NOT VALID`, then `VALIDATE CONSTRAINT`
   separately (less lock); use `IF NOT EXISTS`-style guards only where they do not hide
   drift — with the ordered chain, normal migrations should fail loudly if the expected
   state is absent.
5. **Backfills** are separate, batched, resumable jobs (not one huge UPDATE in a
   migration): bounded batch size, sleep/throttle, progress metric, no long transactions,
   vacuum-friendly; record cursor/checkpoint where needed (`DUR-*`/`STO-005`). Migrations
   should not scan/hold millions of rows.
6. **Partitions**: attach/detach with bounded locks; create future partitions ahead of
   need; drop expired partitions as lifecycle jobs (`LIFE-002`), not by ad-hoc migration.
   Default partition usage must be monitored; never leave rows stranded in `events_default`.
7. **Replicas and pools**: migrations run through the CLI under the advisory lock, not from
   every app replica; app startup only verifies schema version. PgBouncer/pooler if added
   must not break advisory locks/session semantics for migrations.
8. **Destructive changes** (drop column/table/rename) require: old code no longer
   references it, deprecation window passed, backup/PITR drill evidence, and retention/
   privacy policy satisfied (`LIFE-002`/`LEG-*`). Renames are forbidden in one release
   (expand new name, dual-read/write, contract old).
9. **Triggers/functions** replaced with `CREATE OR REPLACE` are still schema changes under
   the chain; avoid trigger-based analytics going forward (`ANA-003` removes the
   `event_volume_hourly` trigger path after projection parity).
10. **Extensions**: none are allowed in the default migration (vanilla PostgreSQL 18 gate,
    R-23). Any extension needs an ADR + CI check.

## 4. Fresh-vs-upgrade tests and verification

`MIG-002` acceptance requires automated tests (using `TestDb::empty`/disposable DBs, never
production):

| Test | Method | Pass condition |
| --- | --- | --- |
| Fresh install parity | Fresh DB → run full chain → dump normalized catalog (schemas, tables, columns/types/defaults/nullability, constraints, indexes, triggers, functions, partitions, owners relevant) | Catalog equals the expected head snapshot fixture |
| Upgrade parity | Restore archived pre-chain schema fixture (baseline install shape) → run the gated baseline upgrade → normalized catalog | Matches fresh install except documented `workflow_legacy` archive on databases that contained the retired generic WF-001 schema |
| Existing-install variants | Fixtures for embedded-DDL-only, framework-path, and both-paths installs at current HEAD | Adopt correctly (history + catalog) without destructively re-running DDL |
| Idempotence/concurrency | Run `up()` twice; run two migrators concurrently | One applies, other waits/returns current version; history has one row per version |
| Checksum enforcement | Tamper an applied migration file / history row | Runner aborts before applying anything with a clear error |
| Failure atomicity | Injected failing transactional migration | No partial objects/history row; lock released; error names version |
| Non-transactional resume | Injected failure in a `CONCURRENTLY` migration | Documented recovery works; invalid index detected/rebuilt (`DROP INDEX CONCURRENTLY` if invalid) |
| Upgrade from supported baseline | Fixture representing the oldest supported installation (per docs policy) straight to head | Passes same parity check; operator notes validated on a populated DB (`PROD-003`) |
| Readiness version check | DB at head, behind by one, newer by one, tampered history | `/readyz`/startup reports exact state; app refuses incompatible schema |
| Embedded-DDL removal guard | CI grep/test | No `include_str!` of `02-database-schema.sql`, no second migration history table/path after `LEG-004` |

The existing `TestDb::fresh` (`up` + `schema_ready` + drop with force) remains the
disposable-DB substrate; it must call the new runner. `crates/testkit` lifecycle tests
already exercise fresh and repeat upgrade and are extended with the parity/catalog diff
above. CI (`.github/workflows/quality.yml` PostgreSQL 18 service) runs the migration tests
as required checks.

## 5. Expand/contract and rollback semantics

Schema history is **forward-only** in production. Application rollback must work without
schema rollback:

| Step | Schema | Code | Old code works? | Rollback |
| --- | --- | --- | --- | --- |
| N (expand) | Add nullable columns/tables/indexes, new triggers optional; keep old ones | Deploy code tolerant of both old and new shape (no NOT NULL dependency on new fields yet) | Yes before N+1 | App rollback to N code; schema expansion is inert |
| N+1 (switch/backfill) | Backfill new fields in batches; add constraints `NOT VALID` → validate; switch reads behind flag; write both where required by schema (not dual canonical event stores) | Reads/writes use new shape; fallback flag to old read path while old columns/data retained | Yes if old columns remain populated | Flip flag; old path still valid; backfill can pause/resume |
| N+2 (contract) | Drop/rename old columns, constraints/triggers, legacy tables only after deprecation window + no references + drain/retention evidence (`LEG-*`) | Code no longer references old shape | No | Requires restore/PITR or retention copy, not flag flip — point of no return |

Rules:

- Each migration must be compatible with the **currently deployed** code and the **next**
  code version (N-1/N/N+1 tolerance) during rolling upgrades; expand is additive, contract
  is delayed until all instances run new code.
- Never mix data deletion into the same release as a read-path switch; deletion is a
  separate, owner-approved lifecycle action (`LIFE-002`) or `LEG-*` removal with evidence.
- Rollback of a failed migration is transaction rollback (for transactional migrations) or
  the documented non-transactional recovery; rollback of a deployed code release is the
  previous binary + flags, with schema still forward-compatible. Full restore/PITR is the
  last resort described in [`rollback-strategy.md`](rollback-strategy.md).
- `down()` dropping all schemas is dev/test only and must be refused when the environment
  is not disposable (explicit `--allow-destructive`/test database guard).

## 6. Acceptance criteria and task mapping

`MIG-002` is complete when:

1. Single ordered checksummed migration runner exists with history table, advisory lock,
   checksums, per-migration transaction handling, plan/check command, and documented
   non-transactional rules.
2. `docs/specs/02-database-schema.sql` is no longer compile-time embedded in the migration
   path; schema creation and all 12 framework migrations + 13 upgrade blocks are preserved as
   ordered chain entries (with a recorded mapping).
3. Existing-install baseline adoption works for the known install shapes and preserves
   history without re-running destructive DDL.
4. Fresh-install vs upgrade parity tests pass on PostgreSQL 18 in CI (zero catalog diff);
   concurrency, idempotence, checksum-tamper and failure-atomicity tests pass.
5. Readiness schema check is derived from migration version/history (no handwritten
   `to_regclass` list); `/readyz` exposes mismatch states.
6. Operator docs (`docs/run-existing-postgres.md`/upgrade notes) describe preflight,
   `migrate --force`, lock wait, backup-before-upgrade and rollback expectations; validated
   on a populated installation in `PROD-003`.

`LEG-004` completes the cleanup later: remove the bridge entry points, drop obsolete tables/
columns from earlier removals via ordered migrations, remove/archive the embedded DDL file,
add the CI guard against reintroduction, and keep the fresh-vs-upgrade parity test green.

## 7. Non-goals and risks

- No automatic schema conversion tool or ORM; no downgrade migrations as production
  rollback; no extension requirement; no rewrite of domain tables in this task.
- **R-15** (schema drift via two paths) is addressed by `MIG-002`; **R-23** (hidden extension/
  dependency) is guarded by vanilla-PG CI; **R-10** migration consistency depends on
  expand/contract and flag rollback.
- External block/analytics schema is designed in `FMT-*`/`STO-*` and must use the same
  chain; no parallel migration mechanism may be introduced.
