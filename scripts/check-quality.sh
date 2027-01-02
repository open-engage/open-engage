#!/usr/bin/env bash
# Run lightweight repository checks. Unit tests and compilation are selected for
# the crate or module changed by the developer; this script does not run suites.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"

"$root/scripts/check-dependencies.sh"
cargo fmt --all -- --check

if [[ -d apps/openengage/node_modules ]]; then
    (cd apps/openengage && npm run types:check)
fi
