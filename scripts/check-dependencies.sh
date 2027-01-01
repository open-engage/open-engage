#!/usr/bin/env bash
# Guard the workspace ownership boundaries: no cycles, no forbidden crate
# imports, no production testkit leaks, and no unreviewed duplicate growth.
set -euo pipefail
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"
python3 - <<'PY'
import json, pathlib, re, subprocess, sys

meta = json.loads(subprocess.check_output(["cargo", "metadata", "--format-version", "1", "--locked"]))
pkgs = {p["id"]: p["name"] for p in meta["packages"]}
members = set(meta["workspace_members"])
graph = {}
for node in meta["resolve"]["nodes"]:
    if node["id"] not in members:
        continue
    graph[pkgs[node["id"]]] = {pkgs[d["pkg"]] for d in node["deps"]}

errors = []
def visit(name, stack, seen):
    for dep in graph.get(name, ()):
        if dep == name:
            continue
        if dep in stack:
            errors.append(f"dependency cycle: {' -> '.join(stack + [dep])}")
        elif dep not in seen:
            seen.add(dep)
            visit(dep, stack + [dep], seen)
seen = set()
for name in graph:
    visit(name, [name], seen)

workspace_packages = {pkgs[member] for member in members}
forbidden = {
    "open-engage-domain": {"sqlx", "reqwest", "laravel-rust", "open-engage-storage", "open-engage-engine"},
    "open-engage-contracts": {"sqlx", "reqwest", "laravel-rust", "open-engage-storage", "open-engage-engine"},
    "open-engage-connectors": {"sqlx", "open-engage-storage", "open-engage-engine"},
    "open-engage-formats": {"sqlx", "open-engage-storage", "open-engage-engine", "openengage"},
    "open-engage-migrators": workspace_packages - {"open-engage-migrators"},
    "open-engage-storage": {"open-engage-engine", "open-engage-sdk", "openengage"},
    "open-engage-engine": {"openengage", "open-engage-sdk"},
}
for crate, banned in forbidden.items():
    for dep in sorted(graph.get(crate, set()) & banned):
        errors.append(f"forbidden dependency edge: {crate} -> {dep}")

for p in pathlib.Path("crates").glob("*/src/**/*.rs"):
    if p.name == "tests.rs" or p.parts[1] == "testkit":
        continue
    text = p.read_text(errors="ignore")
    prod = text.split("#[cfg(test)]", 1)[0]
    if re.search(r"^\s*(pub\s+)?use\s+open_engage_testkit", prod, re.M):
        errors.append(f"testkit imported in production source: {p}")
    if p.parts[1] == "domain" and re.search(r"\b(sqlx|reqwest|std::env|std::fs|std::net)\b", prod):
        errors.append(f"I/O dependency in pure domain crate: {p}")
    if p.parts[1] == "contracts" and re.search(r"\b(std::env|std::fs|std::net|sqlx)\b", prod):
        errors.append(f"I/O dependency in pure contracts crate: {p}")

versions = {}
for p in meta["packages"]:
    versions.setdefault(p["name"], set()).add(p["version"])
duplicates = sum(1 for v in versions.values() if len(v) > 1)
# Baseline reviewed on 2027-01-01 after build-optimization dependency alignment
# (reqwest 0.13, aes-gcm 0.11, hmac 0.13, sha2/sha1 0.11, base64 0.23) reduced
# duplicates from 53 to 43; adding a duplicate requires an explicit review.
baseline_duplicates = 43
if duplicates > baseline_duplicates:
    errors.append(f"duplicate package versions grew: {duplicates} > {baseline_duplicates}")

# Build-efficiency feature boundary: analytics/search must stay optional in
# engine/app so routine API/dashboard/integration checks don't compile DataFusion.
for cargo_path in ["crates/engine/Cargo.toml", "apps/openengage/Cargo.toml"]:
    text = pathlib.Path(cargo_path).read_text()
    for dep in ["open-engage-analytics", "open-engage-search"]:
        line = next((l for l in text.splitlines() if l.startswith(dep + " =")), "")
        if line and "optional = true" not in line:
            errors.append(f"heavy dependency {dep} must be optional in {cargo_path}")

if errors:
    print("\n".join(f"error: {e}" for e in errors), file=sys.stderr)
    sys.exit(1)
print(f"dependency checks ok: {len(members)} workspace packages, {duplicates} reviewed duplicate versions")
PY

python3 "$root/scripts/check-sql-boundaries.py" --root "$root"
python3 "$root/scripts/test_sql_boundaries.py" -q
