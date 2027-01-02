# Upgrade notes validation (PROD-003, populated installation)

> **Historical rehearsal record:** The disposable PostgreSQL rehearsals below
> describe earlier development work. Their database-backed checks and artifacts
> are not current-tree validation, and no upgrade/rollback test harness is
> maintained. For operator instructions, use
> [`upgrade-rollback-runbook.md`](upgrade-rollback-runbook.md) and the
> [backup and restore runbook](backup-restore-runbook.md). Product-path and
> recovery guarantees remain unverified by these historical records.

Historical preconditions and procedure for LEG-* removal evidence:

1. Populated fixture: create a disposable PostgreSQL 18 database seeded from a
   realistic pre-cutover installation (identity/profiles, events partitions/row
   log, segments, journeys, delivery ledgers, imports, audit chain) using
   `crates/testkit` fixtures (BASE-002 corpus shapes; no PII/secrets).
2. Run operator upgrade notes verbatim (`openengage migrate up`, single baseline
   v1 applies to fresh databases; populated fixture reconciliation checks via
   `schema_ready` and table-count checks). Fresh-vs-upgrade parity is verified by
   `crates/testkit/tests/lifecycle.rs` and `apps/openengage/tests/runtime.rs`.
3. Start app roles with the canonical handlers/durable runtimes and verify the
   historical rehearsal's dashboard reads and `/readyz` worker beats.
4. Rollback drill: deploy the previous binary or forward-fix; confirm legacy
   routes/writers serve unchanged envelopes and existing send/connector/journey
   rows remain readable. Do not downgrade the migration ledger; restore from
   backup/PITR only for confirmed corruption.
5. Record evidence links in the parity gate manifest; unresolved divergences
   block legacy removal (LEG-001..004).

Status: procedure documented and referenced by the PROD-003 parity gate guard.
The specific generic-workflow archive rehearsal is recorded below as passed;
the broader PROD-003 production-shaped upgrade/rollback drill remains deferred.
The 2027-01-01 entries below preserve evidence from earlier migration deltas.


## Pre-release populated upgrade/rollback rehearsal (2027-01-01)

Executed on disposable PostgreSQL 18.7 databases (never a non-disposable DB):

1. **Old baseline fixture**: applied `HEAD e2653a6` baseline
   (`0001_initial_schema.sql`, old checksum `02cac043...`) to fresh database
   `oe_dev_upgrade`, recorded ledger `version=1 name=initial_schema checksum=<old>`,
   and seeded representative rows: 2 `identity.profiles`, 1 `identity.consents`,
   2 `events.events`, 1 `segments.segment_defs`, 1 `journeys.journey_defs`,
   1 `delivery.send_ledger`, 1 `app.import_jobs`, 1 `integration.side_effects`.
2. **Data-preserving delta**: ran `scripts/migrate-baseline-v1-dev-data.sh`
   (with `OPENENGAGE_PSQL` docker wrapper); it verified the old checksum, dropped
   only the superseded bridge tables/columns, updated comments and ledger
   checksum (`f2eee7d7...`). Row counts before/after were identical:
   `2,2,1,1,1,1,1,1`; old tables/columns gone (`to_regclass` null, 0 columns).
3. **Safety/refusal**: second invocation exited 3 with
   `refusing to modify database: baseline v1 checksum ... expected old checksum`.
4. **Fresh binary on upgraded populated DB**: release binary
   `migrate:status` reported `Ready { version: 1 }`, `migrate --check` passed,
   `serve --role` started and `/readyz` returned ready; `GET /v1/profiles/usr_...`
   returned the seeded attributes and `GET /v1/segments` returned
   `dev-pro-segment`.
5. **Schema comparison**: old vs new baseline on separate disposable databases
   produced only the intentional diffs (bridge tables, policy columns/comments);
   see `docs/engineering/migration/schema-parity-leg004.md`.
6. **Restore/PITR drill**: full LIFE-004 drill `20270101T171055Z` passed 32/32
   checks on disposable PG18 (`benchmarks/results/LIFE-004/20270101T171055Z/`).

Rollback posture: baseline v1 is forward-only; previous-binary rollback against
the cleaned schema is not supported for the dropped bridge tables/columns, so
use restore/PITR from the verified backup or forward-fix. The data-preserving
script and fresh-binary checks are the documented upgrade path for development
data.


## Pre-release pass 3 delta rehearsal (2027-01-01)

On disposable database `oe_dev_upgrade_p3` created from the old baseline with a
segment definition and a pending `segments.segment_dirty_users` row, running
`scripts/migrate-baseline-v1-dev-data.sh` succeeded: the segment definition was
preserved, the pending dirty row became one durable `segment.dirty_user` task
with the original user/reason/scope, `segments.segment_dirty_users` and
`segments.sweep_cursor` were dropped, `planner_mode`/`expiry_mode` columns were
removed, and the ledger checksum is now `65511f5f24a14387a73c701f0fb0ee4d70a59988042da7985fd70b4ca3caab00`.


## Pass-4 follow-up: expiry scheduling and bridge preservation (2027-01-01)

Independent review found that dropping the old per-segment expiry selector could
leave existing dynamic memberships without indexed due rows. The upgrade script
now marks active dynamic segments pending and enqueues one durable
`segment.reconcile` job per definition. Reconcile refreshes `segment_window_due`
for each evaluated profile. The script also refuses to drop nonempty delivery or
connector bridge tables; export and reconcile those rows before retrying.

Rehearsal on disposable PG18 (`oe_upgrade_review`): one existing profile, event,
segment definition, and membership survived. The delta queued the expected
`segment.reconcile` job; obsolete segment queue tables were removed and the
baseline checksum advanced. A database-backed engine test verifies that a full
reconcile of an existing event member materializes an expiry due row.


## First-release generic workflow archive rehearsal (PASS)

The checksum-gated archive was rehearsed on disposable PostgreSQL 18.7 container
`oe-pg-wf-archive-20270102`:

1. Used `oe_wf_source` for the old baseline catalog comparison, `oe_wf_old` for old
   baseline v1 plus one representative row in each of the six WF-001 tables, and
   `oe_wf_fresh` for a fresh current migration.
2. The checksum-gated delta preserved all six workflow table counts at `1,1,1,1,1,1`,
   renamed `workflow` to `workflow_legacy`, and updated the migration ledger from
   `02cac043…82990` to `812d4cd…0cd289`.
3. A second invocation refused at the stale old-checksum gate (exit 3) and made no SQL
   changes.
4. `pg_dump --schema-only` of the old schema and archived schema, after normalizing the
   schema name, showed 12 indexes, 5 functions and 6 non-internal triggers on each side.
   After removing the random restrict nonce, empty lines and intentional archive-schema
   comment, the dumps compared byte-identically. The fresh install contains neither
   `workflow` nor `workflow_legacy`.
5. The fresh migration reported `Ready { version: 1 }`; `migrate --check` passed. The
   release binary `/readyz` returned HTTP 200 with PostgreSQL and migrations healthy on
   `Host localhost`.

No live Journey read was run against this archive fixture. Existing Journey HTTP and
worker tests cover that product path; the rehearsal records the schema preservation and
fresh-binary readiness boundaries only. Keep `workflow_legacy` until reviewed/exported;
do not downgrade the ledger or resume the old app against the renamed schema. If rollback
is required, use the verified backup/PITR or a forward fix. No production release sign-off
is implied by this disposable-database rehearsal.
