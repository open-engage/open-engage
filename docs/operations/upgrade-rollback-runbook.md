# Upgrade and rollback runbook

Use this runbook for an operator-managed upgrade of the application and its
PostgreSQL schema. Unit tests are not an upgrade rehearsal, and this repository
does not ship a database-backed upgrade or rollback harness.

## Preconditions

- Confirm PostgreSQL 18 is reachable and take a verified backup before applying
  a schema change.
- Stop old application and worker processes before running a schema/data
  transition that changes their expected schema.
- For a development database on the earlier baseline, use the guarded,
  data-preserving procedure in
  [`upgrade-notes-validation.md`](upgrade-notes-validation.md) only when its
  known checksum matches. The script refuses unknown database histories.

## Upgrade

1. Check migration state with `openengage migrate status` and review
   `openengage migrate --plan`.
2. Apply the release baseline using the documented migration command for the
   deployment.
3. Start the matching application and worker versions together.
4. Check `/readyz`, inspect sanitized application logs, and verify a small set
   of operator-selected reads and writes appropriate to the deployment.
5. Keep the backup and change record until the upgrade has been reviewed.

## Recovery

The baseline is forward-only. Do not downgrade the migration ledger or run an
older binary against schema objects it no longer understands. For a correctable
application defect, deploy a forward fix. For confirmed schema or data
corruption, restore from the verified backup/PITR procedure in
[`backup-restore-runbook.md`](backup-restore-runbook.md), then follow the
post-restore checks there.

Record the release, migration state, backup identity, readiness result and any
manual product-path checks in the operator change record. Historical rehearsal
details are in [`upgrade-notes-validation.md`](upgrade-notes-validation.md);
they are not current release verification.
