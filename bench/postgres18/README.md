# Disposable PostgreSQL 18 baseline environment

Local helper for BASE-001 baseline and benchmark/test runs. It provisions a fresh,
ephemeral `postgres:18` container for the `open-engage-testkit` harnesses and never
touches an existing application database.

## Usage

```sh
export OPENENGAGE_TEST_DATABASE_URL="$(bench/postgres18/disposable.sh up)"
export OPENENGAGE_PSQL="$PWD/bench/postgres18/psql.sh"   # only needed when host lacks psql
# ... run harnesses/tests ...
bench/postgres18/disposable.sh down
```

- `disposable.sh up` starts container `oe-bench-pg18` (`--rm`, no volume, label
  `open-engage.benchmark=disposable-pg18`) publishing `127.0.0.1:55433:5432` with
  disposable test-only credentials (`openengage` / `oe_test_pass`, database `postgres`)
  and waits for PostgreSQL readiness before printing the admin URL.
- `disposable.sh down` removes only a container carrying the benchmark label; it refuses
  to remove an unlabeled container with the same name. It is safe when no container exists.
- `disposable.sh url` prints the admin URL without touching Docker.
- `psql.sh` runs `psql` inside the disposable container (rewriting the published loopback
  port to the container's `5432`) for hosts without a local libpq client. Workspace tests
  accept it through `OPENENGAGE_PSQL`.
- Overrides: `OPENENGAGE_PG18_CONTAINER` (default `oe-bench-pg18`),
  `OPENENGAGE_PG18_PORT` (default `55433`), `OPENENGAGE_PG18_IMAGE` (default `postgres:18`).

`TestDb::fresh` creates a unique `oe_test_<uuid>` database per run, migrates it, verifies
schema readiness and drops it with `DROP DATABASE ... WITH (FORCE)` on teardown. Missing
`OPENENGAGE_TEST_DATABASE_URL` remains an error, never a silent skip.

## Self-test

```sh
bash bench/postgres18/test.sh
```

Requires a working Docker daemon and local `postgres:18` image. It checks URL output and
usage errors, then starts and removes a uniquely named test container, verifies the
disposable label, PostgreSQL 18 version and the `psql.sh` wrapper, and checks idempotent
teardown.

## Baseline record

The BASE-001 environment, settings, commands and raw artifacts are in
`benchmarks/results/BASE-001/20261231T094230Z/` (see its `README.md` and `environment.txt`).
No production data, secrets or existing databases are used.
