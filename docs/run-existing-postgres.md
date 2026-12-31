# Run Open-Engage against an existing PostgreSQL 18 database

`compose.external.yml` runs only the application container. It does not start, create or manage PostgreSQL, so backups, updates and high availability for the database stay with its operator.

## Prerequisites

- Docker Compose and an existing PostgreSQL 18 database with a dedicated database and role.
- The role must be able to create and alter objects in that database, because migrations own its schemas.
- A database URL reachable from the app container. `localhost` inside the container is the container itself; use the database's hostname or IP (for a database on the Docker host, `host.docker.internal` on Docker Desktop or a host-gateway address on Linux). Add TLS parameters such as `sslmode=require` when the database is not on a trusted local network.

## Configuration

Create an untracked `.env` next to `compose.external.yml`, or export the variables in the shell. Keep `.env` out of version control and readable only by the operator. All commands below use the distinct project name `open-engage-external` so they cannot collide with the bundled `docker-compose.yml` recipe.

| Variable | Required | Purpose |
| --- | --- | --- |
| `OPENENGAGE_DATABASE_URL` | Yes | PostgreSQL 18 URL; mapped to both `DATABASE_URL` and `OPENENGAGE_DATABASE_URL` in the container. |
| `APP_KEY` | Yes | Framework key: `base64:` followed by standard base64 of 32 random bytes. |
| `OPENENGAGE_MASTER_KEY` | Yes | 32 random bytes as unpadded base64url. Wraps data encryption keys; must be independent of `PII_HASH_KEY`. |
| `PII_HASH_KEY` | Yes | 32 random bytes as unpadded base64url. Hashes identifiers; must be independent of `OPENENGAGE_MASTER_KEY`. |
| `OPENENGAGE_PORT` | No | Host port, default `8080`. Published on `127.0.0.1` only. |
| `OPENENGAGE_DB_MAX_CONNECTIONS` | No | Application connection pool limit (positive integer), default `20`. Size it with the database's connection budget. |
| `APP_ENV` | No | Defaults to `production`. |
| `OPENENGAGE_METRICS_PUBLIC` | No | Defaults to `false`. |

Create a restricted `.env` if it does not exist, then append any missing keys without printing them to the terminal or overwriting keys that are already present:

```sh
umask 077
[ -e .env ] || (umask 077; : > .env)
chmod 600 .env
for key in APP_KEY OPENENGAGE_MASTER_KEY PII_HASH_KEY; do
  if grep -q "^${key}=" .env; then
    printf '%s is already present in .env; leaving it unchanged\n' "$key" >&2
    continue
  fi
  case "$key" in
    APP_KEY) value="base64:$(openssl rand -base64 32)" ;;
    *) value="$(openssl rand -base64 32 | tr '+/' '-_' | tr -d '=')" ;;
  esac
  printf '%s=%s\n' "$key" "$value" >> .env
done
```

The three keys are generated independently and written directly to the restricted file. Re-running the loop leaves existing values untouched.

Add `OPENENGAGE_DATABASE_URL` to `.env` with your editor or secret manager using the existing database's URL, for example `postgres://USER:PASSWORD@HOST:5432/DBNAME` with your own values; do not paste credentials into commands or logs. Add `OPENENGAGE_PORT` or `OPENENGAGE_DB_MAX_CONNECTIONS` only when overriding the defaults.

Keep all three keys persistent and back them up separately from database backups, for example in a secret manager. Reuse the same values for every upgrade. Changing `OPENENGAGE_MASTER_KEY` or `PII_HASH_KEY` makes existing encrypted data or identifier hashes unusable, and never commit or log the keys or database password.

Check the rendered configuration without printing secrets. `--quiet` prints nothing on success and fails if a required value is missing:

```sh
docker compose -p open-engage-external -f compose.external.yml config --quiet
```

## First start and migrations

Migrations are explicit; `serve` does not apply them automatically. The ordered SQL chain lives under `crates/migrators/migrations/` and is compiled into the image; applied versions and SHA-256 checksums are recorded in `app.schema_migrations`. Each transactional migration runs in its own transaction under a session advisory lock on a dedicated, non-pooled connection. A migration marked `transactional: false` runs outside a transaction under the same lock; its ledger row is recorded only after its SQL succeeds, in a separate transaction. The runner session sets `lock_timeout = '5s'` and `statement_timeout = '15min'`, so lock waits and stuck statements fail loudly with a typed timeout error naming the migration instead of hanging indefinitely. The dedicated connection is closed on every path; if the unlock call fails after a successful commit, the runner logs a warning, closes the connection (which releases the session lock), and still reports success. Build once, migrate with the same image and environment, then start the app:

```sh
docker compose -p open-engage-external -f compose.external.yml build app
docker compose -p open-engage-external -f compose.external.yml run --rm app migrate --force
docker compose -p open-engage-external -f compose.external.yml up -d app
docker compose -p open-engage-external -f compose.external.yml ps
port="$(docker compose -p open-engage-external -f compose.external.yml port app 8080 | awk -F: '{print $NF}')"
curl -fsS "http://localhost:${port}/readyz"
```

`OPENENGAGE_PORT` in `.env` is not exported to your shell, so derive the published port with `docker compose ... port app 8080` as shown rather than reading the environment variable. The default published port is `8080`; if you change it, rerun the `port` command for the new value.

Use `localhost`, not `127.0.0.1`, for probes and the console: the application checks the request `Host` header, and `http://127.0.0.1:<port>/readyz` returns 400 while `http://localhost:<port>/readyz` and `/console/login` return 200 in testing. `/readyz` can also return 503 until the schema is current and the first worker pass succeeds. When migrations are not ready, the 503 response's `migrations` field error includes the runner state (for example `SchemaMismatch { expected: 15, applied: 14 }` or a checksum mismatch). The app listens on `0.0.0.0:8080` inside the container and is published only to loopback by default; use a reverse proxy if it must be reachable externally.

## Migration preflight, existing databases and rollback

Run these read-only checks with the same image and environment before an upgrade:

```sh
docker compose -p open-engage-external -f compose.external.yml run --rm app migrate:status
docker compose -p open-engage-external -f compose.external.yml run --rm app migrate --plan
docker compose -p open-engage-external -f compose.external.yml run --rm app migrate --check
```

`migrate:status` prints the ledger state, current/head version, applied and pending versions. `migrate --plan` prints the state and pending versions without changing anything. Both commands still print the state before returning: `Ready` and normal pending `Behind` exit 0, while `ChecksumMismatch`, `Newer` (database newer than the image), `HistoryMismatch`, database errors, and unreadable/failing ledger queries exit non-zero. `migrate --check` exits 0 only when the database matches this image's migration chain and exits non-zero otherwise. None of `--plan`, `--check`, or `status` performs legacy adoption, so an existing installation with no runner ledger yet reports `Behind` with pending versions until `migrate --force` runs adoption.

`migrate --force` applies pending migrations in order. Without `--force`, production asks for confirmation. The advisory lock wait is bounded to 5 seconds: if another migrator is running or a blocking transaction holds the lock, the command fails with `could not acquire the migration lock within 5s`; wait for the other process to finish and retry. A checksum mismatch, missing history version, or database newer than the image aborts before any pending migration is applied; do not edit applied migration files.

Existing installations created by the old embedded DDL and/or framework migrations are adopted automatically when no runner ledger exists and `app.api_keys` is present. Adoption is fail-closed:

- It verifies the 17 required baseline tables and walks per-version catalog probes. The present probes must form a contiguous legacy prefix; a gap (for example a schema with a later feature but a missing earlier one) aborts adoption with `Adoption { detail }` instead of guessing a version.
- If the obsolete framework `public.migrations` table exists, its rows must be a non-empty, ordered prefix of the 12 known framework migration names and the probed schema prefix must reach the structural version implied by the last row. Empty tables, unknown names, reordered rows, extra rows, or history ahead of the actual schema abort adoption. `governance_roles` is a data-only migration mapped to structural version 10, so a legacy install stopping at `governance_roles` (10 history rows) adopts versions 1–10 and applies the idempotent `0011_governance_roles.sql` as a pending migration. The framework table is preserved during adoption and pending migrations; it is dropped only by `0015_head_reconciliation.sql` when the head migration commits, so a failed pending migration never destroys the legacy history.
- The runner records the verified contiguous prefix with this image's checksums without re-running that SQL, applies pending versions normally, and commits adoption atomically. Any baseline, probe, or history failure rolls everything back, leaves no runner ledger and no changes to `public.migrations`, and exits non-zero; fix the schema issue or restore the backup before retrying. Fresh databases skip adoption and run the full chain from version 1.

`0014_event_volume.sql` no longer drops the optional legacy `oe_scale` schema destructively. If `oe_scale` is absent or empty it is dropped as a no-op; if it still contains tables, functions, types, operators, or collations the migration raises `object_not_in_prerequisite_state` with a message naming `oe_scale` and `0014_event_volume`. Inspect the schema, move or drop its objects manually, then rerun `migrate --force` (versions 1–13 remain applied and the migration is retryable).

`0015_head_reconciliation.sql` converges legacy upgrade paths onto the fresh-chain catalog. It sets `segments.segment_snapshots.rule_version DEFAULT 1`, replaces the old duplicate `identity.profiles.profiles_tags_check` with the canonical `profiles_tags_limit` constraint added via `NOT VALID` then `VALIDATE`, and adds/validates `segments.segment_snapshots.segment_snapshots_source_rule_check` (also `NOT VALID` then `VALIDATE`). Validation scans the table and fails loudly if legacy rows violate the constraint; fix the offending rows and retry. The `events.ingest_dedupe.ingest_dedupe_content_fingerprint_check` constraint is normalized by drop/re-add as the documented `NOT VALID` constraint, so legacy rows are not scanned and a previously validated legacy state becomes `NOT VALID`; new and updated rows remain enforced.

Migrations are forward-only. `migrate:fresh`, `make:migration`, and framework `schema:dump` are disabled and exit non-zero; add new immutable SQL files under `crates/migrators/migrations/` and release them through the normal build. A migration that cannot run in a transaction (for example `CREATE INDEX CONCURRENTLY`) must set `transactional: false` in the migration metadata. Such migrations run serialized under the advisory lock outside a transaction, must be idempotent and resumable, and must tolerate a partial prior failure: for a failed concurrent index build, drop or rebuild the leftover `INVALID` index manually before retrying. Their ledger row is inserted only after the SQL succeeds. Failed transactional migrations roll back their transaction and release the lock. To roll back a release, restore the pre-upgrade backup (or PITR) and keep the original keys; do not run destructive down-migrations in production. `docs/specs/02-database-schema.sql` is retained only as a legacy design reference until `LEG-004`; it is no longer embedded, copied into the image, or used by runtime or readiness.

## Create the first owner

Pass the password on stdin and keep it out of command history and logs:

```sh
docker compose -p open-engage-external -f compose.external.yml run --rm -T app user create --email owner@example.com --role owner --password-stdin < /path/to/owner-password
```

`-T` disables TTY allocation so stdin reaches the command. Read the password from a trusted password manager or a restricted file, then remove any temporary file. Sign in at `/console/login`; manage further operators and scoped API keys in Governance.

## Backup and updates

Back up the existing PostgreSQL instance with its normal tooling (`pg_dump`, `pgBackRest` or a consistent volume snapshot). Also retain `APP_KEY`, `OPENENGAGE_MASTER_KEY` and `PII_HASH_KEY` outside the database backup set: a restored database cannot be used without the original keys. Test a restore before relying on it.

For each update:

1. Back up the database and confirm the original keys are available.
2. Build or pull the new image and run the read-only preflight (`migrate:status` and `migrate --plan`) against the existing database; both exit non-zero on a checksum/history mismatch, a newer database, or a database error, so confirm they exit 0 and review pending versions.
3. Run `docker compose -p open-engage-external -f compose.external.yml run --rm app migrate --force` before starting the new app version. Retry after the 5-second lock timeout if another migration/lock is still active.
4. Recreate the app with `docker compose -p open-engage-external -f compose.external.yml up -d app`, then check `ps` and `http://localhost:<port>/readyz`; the `migrations` check must be `ok`.
5. Keep the same keys across the upgrade. Migrations are forward-only; restore the backup to roll back, and read the release upgrade notes before applying a new version.
