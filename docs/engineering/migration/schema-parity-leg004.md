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
