#!/usr/bin/env bash
# Safe, bounded build-artifact maintenance. Never touches source files, git
# working changes, PostgreSQL volumes, exports or node_modules.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"
shared="${OPENENGAGE_SHARED_TARGET:-${XDG_CACHE_HOME:-$HOME/.cache}/openengage/cargo-target}"
mode="${1:-report}"

human() { du -sh "$1" 2>/dev/null || true; }

report() {
    echo "== Build/disk report =="
    df -h . | tail -1
    echo "workspace target/ : $(human "$root/target")"
    echo "shared cache      : $(human "$shared")"
    echo "node_modules      : $(human "$root/apps/openengage/node_modules")"
    echo "git worktrees:"
    git worktree list | while read -r line; do
        wt="$(echo "$line" | awk '{print $1}')"
        printf '  %s target=%s\n' "$wt" "$(human "$wt/target")"
    done
    for base in "$root/target" "$shared"; do
        [[ -d "$base/debug" ]] || continue
        echo "largest under $base/debug:"
        du -sh "$base/debug"/* 2>/dev/null | sort -h | tail -8 | sed 's/^/  /'
    done
    if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
        echo "docker system df:"
        docker system df 2>/dev/null | sed 's/^/  /' || true
    fi
    echo "workspace check: cargo build uses shared cache via scripts/dev.sh; avoid plain cargo build in worktrees."
}

clean_incremental() {
    local removed=0
    for base in "$root/target" "$shared"; do
        for dir in "$base/debug/incremental" "$base/release/incremental" "$base/dev/incremental"; do
            if [[ -d "$dir" ]]; then
                rm -rf "$dir"
                echo "removed $dir"
                removed=1
            fi
        done
    done
    [[ $removed == 1 ]] || echo "no incremental caches found"
}

clean_target() {
    # Only build artifacts; cargo clean never removes source or untracked data.
    echo "cleaning build artifacts for $root (shared cache is not deleted)"
    if [[ -L "$root/target" ]]; then
        echo "target/ is linked to shared cache; run 'scripts/dev.sh clean-target' with OPENENGAGE_LOCAL_TARGET=1 or clean shared via cargo clean with CARGO_TARGET_DIR=$shared"
        exit 1
    fi
    cargo clean
}

clean_docker_cache() {
    command -v docker >/dev/null 2>&1 || { echo "docker not available"; exit 0; }
    # Prune only builder cache older than 7 days or keep 8GB; never volumes.
    docker builder prune -af --filter "until=168h" >/dev/null 2>&1 || true
    docker builder prune -af --keep-storage=8gb >/dev/null 2>&1 || true
    docker system df 2>/dev/null || true
}

case "$mode" in
    report) report ;;
    clean-incremental) clean_incremental ;;
    clean-target) clean_target ;;
    clean-docker-cache) clean_docker_cache ;;
    -h|--help|help)
        echo "usage: $0 [report|clean-incremental|clean-target|clean-docker-cache]"
        ;;
    *) echo "unknown mode: $mode" >&2; exit 2 ;;
esac
