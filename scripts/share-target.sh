#!/usr/bin/env bash
# Safely point one or all git worktrees' target/ directories at a shared
# per-user Cargo cache. Never deletes source, uncommitted changes, database
# volumes or user data; only build artifacts in target/ are relocated.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
shared="${OPENENGAGE_SHARED_TARGET:-${XDG_CACHE_HOME:-$HOME/.cache}/openengage/cargo-target}"
target="$1"
mkdir -p "$shared"

link_one() {
    local wt="$1"
    local dir="$wt/target"
    if [[ -L "$dir" ]]; then
        echo "already linked: $dir -> $(readlink "$dir")"
        return 0
    fi
    if [[ -d "$dir" ]]; then
        if [[ -n "$(ls -A "$dir" 2>/dev/null || true)" ]]; then
            if [[ -z "$(ls -A "$shared" 2>/dev/null || true)" ]]; then
                echo "migrating existing target artifacts from $wt to $shared"
                shopt -s dotglob nullglob
                mv "$dir"/* "$shared"/ 2>/dev/null || true
                shopt -u dotglob nullglob
                rmdir "$dir" 2>/dev/null || { echo "could not remove migrated empty $dir" >&2; return 1; }
            else
                echo "skip $dir: local target is non-empty and shared cache already has content; run scripts/clean-build.sh clean-target in that worktree first" >&2
                return 1
            fi
        else
            rmdir "$dir"
        fi
    fi
    if [[ ! -e "$dir" ]]; then
        ln -s "$shared" "$dir"
        echo "linked: $dir -> $shared"
    fi
}

if [[ "$target" == "all" ]]; then
    git -C "$root" worktree list --porcelain | awk '/^worktree /{print $2}' | while read -r wt; do
        link_one "$wt" || true
    done
else
    link_one "$root"
fi
