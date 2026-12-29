#!/usr/bin/env bash
set -euo pipefail
if [[ -z "${OPENENGAGE_TEST_DATABASE_URL:-}" ]]; then
    echo "error: OPENENGAGE_TEST_DATABASE_URL is required" >&2
    exit 1
fi
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$root"
cargo test -p open-engage-engine --test bench_smoke -- --nocapture
