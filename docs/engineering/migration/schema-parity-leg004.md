# LEG-004 migration cleanup and schema parity

- Embedded legacy DDL file `docs/specs/02-database-schema.sql` removed; the
  single baseline migration (`crates/migrators/migrations/0001_initial_schema.sql`,
  version 1) is the sole schema authority. Migrator tests guard against
  reintroducing the embedded include.
- Legacy trigger rollup table `analytics.event_volume_hourly` removed from the
  baseline and dropped via `DROP TABLE IF EXISTS` for existing databases.
- `apps/openengage/tests/legacy_removal_guards.rs` fails CI if production code
  references the legacy rollup table or embeds the old DDL file.
- Fresh-install vs upgrade parity: both paths execute the same single baseline
  migration (fresh installs run baseline v1; upgrades from the pre-release
  schema apply the same baseline/drop statements idempotently). Catalog parity
  verification on disposable PG18 is part of final combined verification; no
  fabricated parity claim recorded here.
- Legacy queue/evaluator tables scheduled for drop after deprecation window
  remain tracked in LEG-002/LEG-003 residuals (not dropped prematurely while
  rollback path still references them).


## Pre-release baseline v1 comparison (2027-01-01)

Old baseline (`HEAD e2653a6`) and cleaned baseline were applied to separate
disposable PostgreSQL 18 databases and compared with
`pg_dump --schema-only --no-owner --no-privileges`. Intentional differences only:

- dropped `integration.delivery_bridge` and `integration.connector_bridge` (tables,
  indexes, PKs, FKs, comments) — incomplete removed ledger cutover adapters;
- dropped `events.partition_policy.cutover_enabled` and `max_drops` (columns,
  check constraint, comments) — rollout flag/duplicate maintenance-tick deletion
  removed; retention lifecycle owns expiry;
- updated comments on `events.partition_policy`, `events.partition_maintenance_log`,
  `integration.side_effects`, and the per-segment planner migration comment.
- added `ops.retention_runs.preview_consumed_by` (nullable UUID self-reference)
  and its comment — records one-use dry-run preview consumption without hiding
  state inside the human-readable run summary.

At the time of this comparison, all other schemas, tables, columns, types, defaults,
constraints, indexes, functions, triggers, policies and seeds were identical. Existing development data preservation is
documented in `database-migration.md` and implemented by
`scripts/migrate-baseline-v1-dev-data.sh` (rehearsed on disposable PG18 with row counts
preserved). The upgrade delta adds the nullable retention-run reference, moves valid
summary-JSON consumption markers into the typed FK, and invalidates malformed or
orphaned markers before removing the old JSON field. Existing run rows and their
auditable summaries remain present.

### Pass-9 migration rehearsal (2027-01-02)

Applied the historical baseline `e2653a6` (SHA-256
`02cac0438e8d093e3fafadc8438034e3e7dc1e786baae81965c70053efd82990`) to a newly
created disposable PostgreSQL 18.7 database, seeded a one-row v1 ledger plus three
retention runs (one valid consumption marker, one orphan marker, and its execution
run), then ran `scripts/migrate-baseline-v1-dev-data.sh`. All three runs remained.
The valid preview now references its execution run through
`preview_consumed_by`; the orphaned preview remains present with
`preview_complete=false`; every old summary marker is removed. The retention-run
column comment and v1 checksum match the current baseline SHA-256
`6bd90c42e0db1cdf82c203ef1d769dc87b2167bcba30c0382fb6327d8b20dc88`. A second
script invocation refused with exit 3 because the ledger no longer matched the
old-checksum gate. The test database is disposable and does not contain user data.

### Current baseline delta and pass-10 rehearsal (2027-01-02)

The 2027-01-01 comparison predates the final WF-002 and custom-provider cleanup,
so it is not evidence for the current baseline. The current baseline intentionally
removes the five unused `journeys.workflow_*` bridge tables and the
`journeys.schedule_fanout_progress.after_ordinal` / `completed` columns. The
development-data script preserves bridge rows in `journeys_legacy`, removes their
foreign keys to live journey rows so later deletes cannot cascade into the archive,
copies the two removed cursor values into
`journeys_legacy.schedule_fanout_progress_v1`, then drops those columns from the
live table. Fresh installs do not create `journeys_legacy`; this is an intentional
archive-only upgrade difference.

Custom provider response mappings now accept only `provider_message_id`, `status`
and `retryable`. The upgrade removes obsolete `error_code` and `error_message`
JSON-pointer configuration and adds a check constraint that matches the fresh
baseline. This removes only diagnostic pointers to provider-controlled text;
request templates, credentials, provider definitions and delivery history remain.
The data-preserving upgrade also disables old FCM server-key and APNs static-bearer
connections and routes while keeping the rows, public config and encrypted
credentials intact. Current runtime has no matching adapters; the visible
`legacy_push_auth_removed` health detail points operators at the replacement.

The separate populated archive rehearsal database `oe_prelease_upgrade_p11`
seeded one row in each of the five retired `journeys.workflow_*` tables and a
scheduled cursor `(after_ordinal=6, completed=true)`. A read-only catalog/data
check confirmed all five archived tables and the cursor row still contain one
row each, the cursor values remain `(6,true)`, and none of the five archived
tables has a foreign key to live Journey rows. Dropping a live Journey row
therefore cannot cascade into this preserved archive. This is the
data-preservation evidence for the archive-only schemas excluded from the
pass-10 catalog comparison.

For pass 10, `HEAD e2653a6` was installed in disposable PostgreSQL 18.7 database
`oe_prelease_upgrade_p13`, with the known old ledger checksum and one environment
connection each for `fcm`/`legacy_server_key` and `apns_legacy`, plus enabled
default routes. The exact current upgrade script preserved both connection rows
and their `legacy=true` public config, set each status to `disabled`, marked the
health detail `legacy_push_auth_removed`, and disabled/un-defaulted both routes.
The v1 ledger checksum became
`4ee8408fb691c782fd80e77029f4cd0a6451c25526b14b893868a71edddcb433`; a second
invocation refused with exit 3 at the old-checksum gate. A schema-only dump of the
fresh pass-11 baseline and this upgraded database was byte-identical after
excluding the intentionally archive-only `journeys_legacy` and `workflow_legacy`
schemas and normalizing pg_dump nonce lines. No other catalog differences remain.
The pass-10 catalog fixture did not reseed the archived WF-002 rows; the
separate populated archive rehearsal above covers them. All rehearsal databases
were disposable and contain no user data.
