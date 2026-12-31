#!/usr/bin/env bash
# Disposable local PostgreSQL 18 container for benchmarks and tests.
# Never points at an existing application database; uses only test credentials.
set -euo pipefail

container="${OPENENGAGE_PG18_CONTAINER:-oe-bench-pg18}"
port="${OPENENGAGE_PG18_PORT:-55433}"
image="${OPENENGAGE_PG18_IMAGE:-postgres:18}"
user="openengage"
password="oe_test_pass"
label_key="open-engage.benchmark"
label_value="disposable-pg18"
url="postgres://${user}:${password}@127.0.0.1:${port}/postgres"

usage() {
    echo "usage: $0 up|down|url" >&2
}

exists() {
    docker container inspect "$container" >/dev/null 2>&1
}

owned() {
    [[ "$(docker inspect -f "{{index .Config.Labels \"${label_key}\"}}" "$container" 2>/dev/null || true)" == "$label_value" ]]
}

case "${1:-}" in
    up)
        if exists; then
            echo "error: container ${container} already exists; run '$0 down' first" >&2
            exit 1
        fi
        docker run -d --rm \
            --name "$container" \
            --label "${label_key}=${label_value}" \
            -p "127.0.0.1:${port}:5432" \
            -e "POSTGRES_USER=${user}" \
            -e "POSTGRES_PASSWORD=${password}" \
            -e "POSTGRES_DB=postgres" \
            "$image" >/dev/null
        for _ in $(seq 1 60); do
            if docker logs "$container" 2>&1 | grep -q 'PostgreSQL init process complete'; then
                break
            fi
            sleep 1
        done
        for _ in $(seq 1 60); do
            if docker exec "$container" pg_isready -U "$user" -d postgres >/dev/null 2>&1; then
                echo "$url"
                exit 0
            fi
            sleep 1
        done
        echo "error: container ${container} did not become ready" >&2
        exit 1
        ;;
    down)
        if exists; then
            if ! owned; then
                echo "error: container ${container} is not a disposable-pg18 benchmark container; refusing to remove it" >&2
                exit 1
            fi
            docker rm -f "$container" >/dev/null
        fi
        ;;
    url)
        echo "$url"
        ;;
    *)
        usage
        exit 2
        ;;
esac
