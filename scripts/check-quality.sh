#!/usr/bin/env bash
# Run local quality gates. `required` proves the database test lane before tests.
set -euo pipefail

mode="${1:-required}"
case "$mode" in
    quick | required) ;;
    *)
        echo "usage: $0 [quick|required]" >&2
        exit 2
        ;;
esac

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"

"$root/scripts/check-dependencies.sh"

if [[ "$mode" == "required" ]]; then
    if [[ -z "${OPENENGAGE_TEST_DATABASE_URL:-}" ]]; then
        echo "error: OPENENGAGE_TEST_DATABASE_URL is required for the database suite" >&2
        exit 1
    fi
    # Proves connectivity, create/drop, fresh migration and repeat upgrade
    # before the longer suites run.
    cargo test -p open-engage-testkit --test lifecycle
fi

cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings

if [[ "$mode" == "required" ]]; then
    cargo test --workspace
else
    cargo test -p open-engage-domain \
        -p open-engage-contracts \
        -p open-engage-connectors \
        -p open-engage-migrators \
        --lib
fi

if [[ -d apps/openengage/node_modules ]]; then
    (
        cd apps/openengage
        npm run test:unit
        npm run types:check
        if [[ "$mode" == "required" ]]; then
            npm run build
        fi
    )
else
    echo "note: apps/openengage/node_modules is absent; skipped dashboard checks" >&2
fi
