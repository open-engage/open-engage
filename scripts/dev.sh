#!/usr/bin/env bash
# OpenEngage developer workflow entrypoint.
#
# Defaults to a shared per-user Cargo target cache so agent worktrees and
# checkouts on the same machine reuse compiled dependencies instead of each
# creating a multi-GB target/ directory. Set OPENENGAGE_LOCAL_TARGET=1 for a
# private target/ directory, or OPENENGAGE_SHARED_TARGET to relocate the cache.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"

if [[ "${OPENENGAGE_LOCAL_TARGET:-0}" == "1" ]]; then
    unset CARGO_TARGET_DIR || true
else
    shared="${OPENENGAGE_SHARED_TARGET:-${XDG_CACHE_HOME:-$HOME/.cache}/openengage/cargo-target}"
    export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$shared}"
    mkdir -p "$CARGO_TARGET_DIR"
fi

cmd="${1:-help}"
shift || true

usage() {
    cat <<'USAGE'
usage: scripts/dev.sh <command> [args]

Fast development (package-scoped):
  check [pkg]            cargo check default openengage core (no analytics/search heavy deps)
  check-full [pkg]       cargo check with all default features/targets
  check-crate <pkg>      cargo check one crate lib (--tests optional via CARGO_CHECK_TESTS=1)
  test <pkg> [filter]    cargo test one package (test-threads=1; targeted tests)
  test-lib <pkg>         cargo test --lib one package (fast unit tests)
  build                  dev build of main openengage binary (full features)
  build-fast             dev build of openengage without analytics/search features
  release                release build of main binary (release profile)
  dist                   minimal production build (dist profile)
  cli <pkg> <args...>    run a workspace binary/command via cargo -p <pkg>
  sql-boundaries         run SQL boundary + dependency guard scripts

Frontend (apps/openengage):
  web-test               npm run test:unit
  web-typecheck          npm run types:check
  web-build              npm run build

Disk / maintenance:
  disk                   inspect target cache, node_modules, worktree and Docker usage
  clean-incremental      delete incremental compilation cache only
  clean-target           delete build artifacts for this checkout (cargo clean)
  clean-docker-cache     prune Docker builder cache over 8GB/older than 7d (never volumes)
  share-target           link this worktree's target/ to the shared cache (safe; preserves data)
  link-all-worktrees     link every git worktree target/ to shared cache when empty/absent

Environment:
  OPENENGAGE_SHARED_TARGET  shared cache path (default ~/.cache/openengage/cargo-target)
  OPENENGAGE_LOCAL_TARGET=1 use local target/ instead of shared cache
  CARGO_OFFLINE=1           add --offline to cargo invocations
USAGE
}

cargo_cmd() {
    local -a args=(cargo "$@")
    if [[ "${CARGO_OFFLINE:-0}" == "1" ]]; then
        args=(cargo "$@" --offline)
    fi
    "${args[@]}"
}

case "$cmd" in
    check)
        pkg="${1:-openengage}"
        shift || true
        if [[ "$pkg" == "openengage" ]]; then
            cargo_cmd check -p openengage --no-default-features --lib --bins "$@"
        else
            cargo_cmd check -p "$pkg" --lib --bins "$@"
        fi
        ;;
    check-full)
        pkg="${1:-openengage}"
        shift || true
        cargo_cmd check -p "$pkg" --all-targets "$@"
        ;;
    check-crate)
        pkg="${1:?package required}"
        shift || true
        if [[ "${CARGO_CHECK_TESTS:-0}" == "1" ]]; then
            cargo_cmd check -p "$pkg" --tests "$@"
        else
            cargo_cmd check -p "$pkg" --lib --bins "$@"
        fi
        ;;
    test)
        pkg="${1:?package required}"
        shift || true
        filter=()
        if [[ $# -gt 0 ]]; then
            filter=(-- "$1")
            shift || true
        fi
        cargo_cmd test -p "$pkg" "${filter[@]}" -- "${@:---test-threads=1}"
        ;;
    test-lib)
        pkg="${1:?package required}"
        shift || true
        cargo_cmd test -p "$pkg" --lib "$@"
        ;;
    build)
        cargo_cmd build -p openengage --bin openengage
        ;;
    build-fast)
        cargo_cmd build -p openengage --bin openengage --no-default-features
        ;;
    release)
        cargo_cmd build --release -p openengage --bin openengage
        ;;
    dist)
        cargo_cmd build --profile dist -p openengage --bin openengage
        ;;
    cli)
        pkg="${1:?package required}"
        shift || true
        cargo_cmd run -p "$pkg" "$@"
        ;;
    sql-boundaries)
        ./scripts/check-dependencies.sh
        ./scripts/test_sql_boundaries.py -q
        ;;
    web-test)
        (cd apps/openengage && npm run test:unit)
        ;;
    web-typecheck)
        (cd apps/openengage && npm run types:check)
        ;;
    web-build)
        (cd apps/openengage && npm run build)
        ;;
    disk)
        exec ./scripts/clean-build.sh report
        ;;
    clean-incremental|clean-target|clean-docker-cache)
        exec ./scripts/clean-build.sh "$cmd"
        ;;
    share-target)
        exec ./scripts/share-target.sh "${1:-active}"
        ;;
    link-all-worktrees)
        exec ./scripts/share-target.sh all
        ;;
    -h|--help|help)
        usage
        ;;
    *)
        echo "unknown command: $cmd" >&2
        usage >&2
        exit 2
        ;;
esac
