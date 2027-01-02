# PostgreSQL backup and restore runbook

Open-Engage stores durable product state in PostgreSQL. Preserve the database and
its external key material together. These are operator procedures for recovery;
the repository no longer ships a restore-drill or performance harness. RPO, RTO,
managed-service behavior, and production recovery readiness remain deployment-
specific and unverified until the operator validates them in their own environment.

## Backup policy

Configure the PostgreSQL deployment for physical base backups and continuous WAL
archiving where point-in-time recovery is required:

- Use `wal_level=replica`, `archive_mode=on`, `fsync=on`, and
  `synchronous_commit=on` unless the deployment's reviewed durability policy
  specifies stronger settings.
- Keep base backups and all WAL needed for the retention window in durable,
  off-host storage. Monitor archive failures and backup age with the deployment's
  PostgreSQL backup tooling.
- Verify every new base backup with `pg_verifybackup` before pruning an older
  verified copy.
- If PITR is unavailable, keep a scheduled logical dump as a fallback. A logical
  dump is a snapshot, not point-in-time recovery; the possible loss window is
  bounded by the dump interval and its completion time.
- Store `APP_KEY`, `OPENENGAGE_MASTER_KEY`, and `PII_HASH_KEY` separately in a
  secret manager. The database backup does not contain these keys. Never place
  key material in the backup directory or repository.

## Create a physical backup

Run this from a trusted host with a replication role and a secured destination.
Use a new destination for each backup.

```sh
export SOURCE_HOST=postgres-primary
export SOURCE_PORT=5432
export REPLICATION_USER=backup_user
export BACKUP_DIR=/secure/backups/openengage/base-$(date -u +%Y%m%dT%H%M%SZ)

install -d -m 0700 "$BACKUP_DIR"
pg_basebackup \
  --host "$SOURCE_HOST" \
  --port "$SOURCE_PORT" \
  --username "$REPLICATION_USER" \
  --pgdata "$BACKUP_DIR" \
  --wal-method=stream \
  --checkpoint=fast \
  --manifest-checksums=SHA256
pg_verifybackup "$BACKUP_DIR"
```

Store the command result, backup manifest, WAL archive location, database
version, and the associated key-management reference in the operator's secured
backup inventory. Do not put credentials in the inventory.

## Create a logical fallback

Restore logical backups into a newly created database. Do not use `--clean` on a
database that may contain valuable data.

```sh
pg_dump --format=custom --no-owner --dbname "$SOURCE_URL" --file "$DUMP_FILE"
pg_restore --list "$DUMP_FILE" > "$DUMP_FILE.contents.txt"
```

The dump and its contents listing should be copied to the same secured backup
location as the physical backup metadata.

## Restore a physical backup or recover to a point in time

Restore into a new, isolated PostgreSQL instance or data directory. Never
overwrite the only primary data directory or its only WAL archive.

1. Stop application and worker traffic from reaching the recovery target.
2. Verify the selected base backup with `pg_verifybackup`.
3. Restore the base backup using the PostgreSQL version's documented procedure.
   For a plain-format base backup, copy it to a new data directory owned by the
   PostgreSQL service account.
4. Configure `restore_command` to read the secured WAL archive. For PITR, set
   `recovery_target_time`, `recovery_target_lsn`, or another reviewed target in
   `postgresql.auto.conf`, then create `recovery.signal` in the restored data
   directory. Do not modify the source backup.
5. Start PostgreSQL and inspect its recovery log. Confirm that the requested
   target was reached and that recovery completed without a missing-WAL or
   checksum error.
6. Keep the instance isolated while checking database availability and
   application migration status.

For a logical fallback, create an empty database and restore the dump:

```sh
createdb --maintenance-db "$MAINTENANCE_URL" "$RESTORED_DB"
pg_restore --no-owner --dbname "$RESTORED_URL" "$DUMP_FILE"
```

## Verify the restored instance before cutover

Use the release binary and the restored database URL. `migrate --check` is
read-only and fails if the schema does not match the binary.

```sh
OPENENGAGE_DATABASE_URL="$RESTORED_URL" ./openengage migrate --check
OPENENGAGE_DATABASE_URL="$RESTORED_URL" ./openengage migrate:status
```

Review expected tables, application data, event partitions, block manifests,
outbox/checkpoint rows, delivery ledger state, and privacy bookkeeping using
read-only database queries appropriate to the deployment. Confirm that tenant
and API-key boundaries still match the intended environment. Do not enable
workers or external delivery until the restored state and key material have been
reviewed by the database and service owners.

After the database checks, start one application role against the isolated
instance, check `/readyz`, and inspect its startup logs. Keep write traffic and
workers stopped until the owner approves cutover.

## Key destruction and privacy data

Database backups contain `identity.pii_vault`, `identity.profiles`, and
`identity.key_destruction_ledger` as of the backup point. Encryption keys are
stored separately. After point-in-time recovery:

- Apply key-destruction tombstones or erasure events recorded after the recovery
  point before serving traffic. Never restore a destroyed key because an older
  backup contains ciphertext encrypted with it.
- Keys destroyed before the recovery point must remain destroyed.
- Backup retention and per-subject deletion from backups depend on the
  deployment's backup and key-management policy. Do not claim backup copies are
  erased until that policy's purge and verification work has completed.

## Cutover and rollback

- Direct traffic only to the isolated instance whose schema, data, key material,
  and recovery point have been reviewed.
- If verification or cutover fails, keep traffic on the original instance or
  recover another copy into a fresh instance. Do not run destructive down
  migrations; migrations are forward-only.
- Preserve the recovery log, backup manifest, selected WAL target, and owner
  decision in the operator's secured incident record.
- Resolve provider-side ambiguous sends against `delivery.send_ledger` before
  restarting delivery workers. Do not blindly retry an external send whose
  outcome is unknown.
