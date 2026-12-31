#!/usr/bin/env bash
# Opt-in self-test for the disposable PostgreSQL 18 helper. Requires Docker and
# a local postgres:18 image; starts and removes a uniquely named test container.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
script="$root/bench/postgres18/disposable.sh"
fail() {
    echo "FAIL: $*" >&2
    exit 1
}

url="$(OPENENGAGE_PG18_PORT=55433 "$script" url)"
[[ "$url" == "postgres://openengage:oe_test_pass@127.0.0.1:55433/postgres" ]] \
    || fail "unexpected default url: $url"

url="$(OPENENGAGE_PG18_PORT=6000 "$script" url)"
[[ "$url" == "postgres://openengage:oe_test_pass@127.0.0.1:6000/postgres" ]] \
    || fail "unexpected custom url: $url"

status=0
"$script" bogus >/dev/null 2>&1 || status=$?
[[ "$status" -eq 2 ]] || fail "unknown command should exit 2, got $status"

docker info >/dev/null 2>&1 || fail "docker daemon is required for this test"
docker image inspect postgres:18 >/dev/null 2>&1 || fail "postgres:18 image is required"

name="oe-bench-pg18-test-$$"
unowned="${name}-unowned"
port=55434
cleanup() {
    OPENENGAGE_PG18_CONTAINER="$name" OPENENGAGE_PG18_PORT="$port" "$script" down >/dev/null 2>&1 || true
    docker rm -f "$unowned" >/dev/null 2>&1 || true
}
trap cleanup EXIT

OPENENGAGE_PG18_CONTAINER="$name" OPENENGAGE_PG18_PORT="$port" "$script" up >/dev/null
[[ "$(docker inspect -f '{{index .Config.Labels "open-engage.benchmark"}}' "$name")" == "disposable-pg18" ]] \
    || fail "container is missing disposable label"

status=0
OPENENGAGE_PG18_CONTAINER="$name" OPENENGAGE_PG18_PORT="$port" "$script" up >/dev/null 2>&1 || status=$?
[[ "$status" -ne 0 ]] || fail "up must refuse an existing container"

version_num="$(docker exec "$name" psql -U openengage -d postgres -tAc "SELECT current_setting('server_version_num')" | tr -d '[:space:]')"
[[ "$version_num" =~ ^18[0-9]{4}$ ]] || fail "expected PostgreSQL 18, got $version_num"

psql="$root/bench/postgres18/psql.sh"
psql_out="$(OPENENGAGE_PG18_CONTAINER="$name" OPENENGAGE_PG18_PORT="$port" "$psql" --version)"
[[ "$psql_out" == *"PostgreSQL) 18."* ]] || fail "psql wrapper version mismatch: $psql_out"
psql_out="$(OPENENGAGE_PG18_CONTAINER="$name" OPENENGAGE_PG18_PORT="$port" "$psql" -X -q -At "postgres://openengage:oe_test_pass@127.0.0.1:${port}/postgres" -c 'SELECT 1')"
[[ "$psql_out" == "1" ]] || fail "psql wrapper query failed: $psql_out"

OPENENGAGE_PG18_CONTAINER="$name" OPENENGAGE_PG18_PORT="$port" "$script" down >/dev/null
if docker container inspect "$name" >/dev/null 2>&1; then
    fail "down did not remove container"
fi
OPENENGAGE_PG18_CONTAINER="$name" OPENENGAGE_PG18_PORT="$port" "$script" down >/dev/null

docker create --name "$unowned" postgres:18 >/dev/null
status=0
out="$(OPENENGAGE_PG18_CONTAINER="$unowned" OPENENGAGE_PG18_PORT="$port" "$script" down 2>&1)" || status=$?
[[ "$status" -ne 0 && "$out" == *"refusing to remove"* ]] \
    || fail "down must refuse an unowned container: $out"
status=0
out="$(OPENENGAGE_PG18_CONTAINER="$unowned" OPENENGAGE_PG18_PORT="$port" "$psql" -X -q -At -c 'SELECT 1' 2>&1)" || status=$?
[[ "$status" -ne 0 && "$out" == *"refusing to run psql"* ]] \
    || fail "psql must refuse an unowned container: $out"
docker rm -f "$unowned" >/dev/null

echo "PASS: disposable PostgreSQL 18 helper"
