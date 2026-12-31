#!/usr/bin/env bash
# Run psql from the disposable container for hosts without a local libpq client.
# Rewrites the published host loopback port to the container's own 5432 port.
set -euo pipefail

container="${OPENENGAGE_PG18_CONTAINER:-oe-bench-pg18}"
port="${OPENENGAGE_PG18_PORT:-55433}"
label_key="open-engage.benchmark"
label_value="disposable-pg18"

if [[ "$(docker inspect -f "{{index .Config.Labels \"${label_key}\"}}" "$container" 2>/dev/null || true)" != "$label_value" ]]; then
    echo "error: container ${container} is not a disposable-pg18 benchmark container; refusing to run psql" >&2
    exit 1
fi

args=()
for arg in "$@"; do
    arg="${arg//127.0.0.1:${port}/127.0.0.1:5432}"
    arg="${arg//localhost:${port}/127.0.0.1:5432}"
    args+=("$arg")
done
exec docker exec -i "$container" psql "${args[@]}"
