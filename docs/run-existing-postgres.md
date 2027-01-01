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

Migrations are explicit; `serve` does not apply them automatically. The project is unreleased, so schema lives in a single baseline migration under `crates/migrators/migrations/` compiled into the image; applied version and SHA-256 checksum are recorded in `app.schema_migrations`. The migration runs in one transaction under a session advisory lock on a dedicated, non-pooled connection. The runner session sets `lock_timeout = '5s'` and `statement_timeout = '15min'`, so lock waits and stuck statements fail loudly with a typed timeout error naming the migration instead of hanging indefinitely. The dedicated connection is closed on every path. Build once, migrate with the same image and environment, then start the app:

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

`migrate:status` prints the ledger state, current/head version, applied and pending versions. `migrate --plan` prints the state and pending versions without changing anything. Both commands still print the state before returning: `Ready` and normal pending `Behind` exit 0, while `ChecksumMismatch`, `Newer` (database newer than the image), `HistoryMismatch`, database errors, and unreadable/failing ledger queries exit non-zero. `migrate --check` exits 0 only when the database matches this image's migration chain and exits non-zero otherwise.

`migrate --force` applies the baseline migration. Without `--force`, production asks for confirmation. The advisory lock wait is bounded to 5 seconds: if another migrator is running or a blocking transaction holds the lock, the command fails with `could not acquire the migration lock within 5s`; wait for the other process to finish and retry. A checksum mismatch, missing history version, or database newer than the image aborts before applying the migration.

Because the project is unreleased, there is no legacy adoption or stacked upgrade path: start from a fresh database, and edit `crates/migrators/migrations/0001_initial_schema.sql` in place for schema changes. The runner still serializes execution, records the version/checksum, and rejects mismatched or newer ledgers. `migrate:fresh`, `make:migration`, and framework `schema:dump` are disabled and exit non-zero. To roll back, restore the pre-schema backup and keep the original keys; do not run destructive down-migrations in production. `docs/specs/02-database-schema.sql` is retained only as a legacy design reference until `LEG-004`; it is no longer embedded, copied into the image, or used by runtime or readiness.

## Create the first owner

Pass the password on stdin and keep it out of command history and logs:

```sh
docker compose -p open-engage-external -f compose.external.yml run --rm -T app user create --email owner@example.com --role owner --password-stdin < /path/to/owner-password
```

`-T` disables TTY allocation so stdin reaches the command. Read the password from a trusted password manager or a restricted file, then remove any temporary file. Sign in at `/console/login`; manage further operators and scoped API keys in Governance.

## Backup and updates

Back up the existing PostgreSQL instance with its normal tooling (`pg_dump`, `pgBackRest` or a consistent volume snapshot). Also retain `APP_KEY`, `OPENENGAGE_MASTER_KEY` and `PII_HASH_KEY` outside the database backup set: a restored database cannot be used without the original keys. Test a restore before relying on it.

For each update while unreleased, recreate the database from the current baseline migration (there is no stacked upgrade path):

1. Back up the database and confirm the original keys are available.
2. Build or pull the new image and run the read-only preflight (`migrate:status` and `migrate --plan`) against a fresh database; both exit non-zero on a checksum/history mismatch, a newer database, or a database error.
3. Run `docker compose -p open-engage-external -f compose.external.yml run --rm app migrate --force` before starting the new app version.
4. Recreate the app with `docker compose -p open-engage-external -f compose.external.yml up -d app`, then check `ps` and `http://localhost:<port>/readyz`; the `migrations` check must be `ok`.
5. Keep the same keys across updates; restore the backup to roll back.

## Operational readiness notes (OPS-001)

- Runbooks: `docs/operations/` upgrade/rollback, compaction pressure, queue
  backlog, security incident, backup/restore, retention, erasure completion,
  segmentation cutover.
- SLO/alert/dashboard validation map: `ops/observability/ops001-validation.json`
  (objectives remain `pending_measurement` until PERF-001/PERF-002 runs; no
  fabricated guarantees).
- Least-privilege DB guidance: application roles need DML + migration role owns
  DDL; KDL database credentials separate from primary; never grant superuser to
  app roles. Role-separated deployment via RES-001 flags; all-in-one bounded
  defaults remain supported.
- Drill cadence: restore drill workflow `restore-drill.yml`; fault-injection
  subset `fault-injection.yml` (scheduled + dispatch); upgrade rehearsal per
  release using populated fixture procedure.
