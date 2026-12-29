#!/usr/bin/env bash
# Print the oversized-source-file and dependency-edge inventory used by the
# quality refactor. Read-only; safe to run on a dirty tree.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"

echo "## Source files over 1,000 lines"
find crates apps sdks -type f \
    \( -name '*.rs' -o -name '*.ts' -o -name '*.tsx' -o -name '*.js' -o -name '*.mjs' -o -name '*.kt' -o -name '*.swift' \) \
    -not -path '*/node_modules/*' -not -path '*/target/*' -not -path '*/dist/*' -not -path '*/build/*' \
    -print0 | xargs -0 wc -l | awk '$1 > 1000 && $2 != "total" {print}' | sort -rn

echo
echo "## Cargo dependency edges"
python3 - <<'PY'
import json, subprocess
meta = json.loads(subprocess.check_output(["cargo", "metadata", "--format-version", "1", "--locked"]))
pkgs = {p["id"]: p for p in meta["packages"]}
members = set(meta["workspace_members"])
normal = dev = build = 0
edges = {}
for node in meta["resolve"]["nodes"]:
    if node["id"] not in members:
        continue
    name = pkgs[node["id"]]["name"]
    for dep in node["deps"]:
        kinds = dep.get("dep_kinds", [])
        for kind in kinds:
            k = kind.get("kind") or "normal"
            if k == "normal":
                normal += 1
            elif k == "dev":
                dev += 1
            else:
                build += 1
            edges.setdefault(k, set()).add((name, pkgs[dep["pkg"]]["name"]))
print(f"workspace packages: {len(members)}")
print(f"unique dependency edges: normal={len(edges.get('normal', set()))} dev={len(edges.get('dev', set()))} build={len(edges.get('build', set()))}")
duplicates = {}
for p in meta["packages"]:
    duplicates.setdefault(p["name"], set()).add(p["version"])
dups = {k: sorted(v) for k, v in duplicates.items() if len(v) > 1}
print(f"duplicate package versions: {len(dups)}")
PY
