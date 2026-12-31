#!/usr/bin/env python3
"""Run EXP-007 against the disposable PostgreSQL 18 container and publish artifacts."""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import platform
import shutil
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(HERE))

from exp007 import harness, report  # noqa: E402
from exp007.pgwire import PgConnection  # noqa: E402

LABEL_KEY = "open-engage.benchmark"
LABEL_VALUE = "disposable-pg18"
SETTINGS = [
    "autovacuum",
    "default_transaction_isolation",
    "fsync",
    "full_page_writes",
    "max_connections",
    "max_wal_size",
    "min_wal_size",
    "password_encryption",
    "server_version",
    "shared_buffers",
    "synchronous_commit",
    "timezone",
    "transaction_isolation",
    "wal_level",
    "work_mem",
]


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat().replace("+00:00", "Z")


def run_cmd(command: list[str], check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(
        command, cwd=ROOT, check=check, capture_output=True, text=True
    )


def docker_inspect_label(container: str) -> str:
    proc = run_cmd(
        ["docker", "inspect", "-f", f'{{{{index .Config.Labels "{LABEL_KEY}"}}}}', container],
        check=False,
    )
    return proc.stdout.strip() if proc.returncode == 0 else ""


def harness_hashes() -> tuple[str, dict[str, str]]:
    files = sorted(
        list((HERE / "exp007").glob("*.py"))
        + [HERE / "run.py", HERE / "tests" / "test_exp007.py"]
    )
    per_file: dict[str, str] = {}
    combined = hashlib.sha256()
    for path in files:
        rel = path.resolve().relative_to(ROOT).as_posix()
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        per_file[rel] = digest
        combined.update(f"{rel}:{digest}\n".encode("utf-8"))
    return combined.hexdigest(), per_file


def collect_pg_facts(host: str, port: int, user: str, password: str, database: str) -> dict:
    conn = PgConnection(
        host=host, port=port, user=user, password=password, database=database
    ).connect()
    try:
        version = conn.scalar("SELECT version()") or ""
        placeholders = ", ".join("'" + s.replace("'", "''") + "'" for s in SETTINGS)
        result = conn.execute(
            "SELECT name, setting, COALESCE(unit, '') FROM pg_settings "
            f"WHERE name IN ({placeholders}) ORDER BY name"
        )
        settings = [
            (row[0], row[1], row[2] or "")
            for row in result.rows
            if row and row[0] is not None
        ]
        return {"version": version, "settings": settings, "backend_pid": conn.backend_pid}
    finally:
        conn.close()


def git_facts() -> dict:
    commit = run_cmd(["git", "rev-parse", "HEAD"]).stdout.strip()
    branch = run_cmd(["git", "branch", "--show-current"]).stdout.strip()
    status = run_cmd(["git", "status", "--porcelain"]).stdout.strip().splitlines()
    return {"commit": commit, "branch": branch, "dirty": bool(status), "status": status}


def docker_containers() -> list[str]:
    proc = run_cmd(
        [
            "docker",
            "ps",
            "--format",
            "{{.Names}} | {{.Image}} | {{.Status}}",
        ],
        check=False,
    )
    return [line for line in proc.stdout.strip().splitlines() if line]


def write_if_changed(path: Path, content: str) -> None:
    path.write_text(content, encoding="utf-8")


def write_checksums(out_dir: Path) -> None:
    entries: list[str] = []
    for path in sorted(out_dir.rglob("*")):
        if not path.is_file() or path.name == "SHA256SUMS":
            continue
        rel = path.relative_to(out_dir).as_posix()
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        entries.append(f"{digest}  {rel}")
    write_if_changed(out_dir / "SHA256SUMS", "\n".join(entries) + "\n")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="EXP-007 PostgreSQL checkpoint protocol experiment")
    parser.add_argument("--out-dir", default=None, help="Artifact directory (repo-relative)")
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--seed", type=int, default=20261231)
    parser.add_argument("--pg-container", default="oe-pg18-exp007")
    parser.add_argument("--pg-host", default="127.0.0.1")
    parser.add_argument("--pg-port", type=int, default=55443)
    parser.add_argument("--pg-user", default="openengage")
    parser.add_argument("--pg-password", default="oe_test_pass")
    parser.add_argument("--pg-database", default="postgres")
    args = parser.parse_args(argv)

    started_utc = utc_now()
    timestamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    if args.out_dir:
        out_dir = Path(args.out_dir)
        if not out_dir.is_absolute():
            out_dir = ROOT / out_dir
        run_id = out_dir.name
        try:
            artifact_path = out_dir.resolve().relative_to(ROOT).as_posix()
        except ValueError:
            artifact_path = args.out_dir
    else:
        run_id = timestamp
        artifact_path = f"benchmarks/results/EXP-007/{run_id}"
        out_dir = ROOT / artifact_path

    label = docker_inspect_label(args.pg_container)
    if label != LABEL_VALUE:
        print(
            f"error: container {args.pg_container} label {LABEL_KEY}={label!r} "
            f"(expected {LABEL_VALUE!r}); refusing to run",
            file=sys.stderr,
        )
        return 2

    reproduce_command = (
        'cd "$(git rev-parse --show-toplevel)" && python3 experiments/EXP-007/run.py '
        f"--out-dir {artifact_path} --runs {args.runs} --seed {args.seed} "
        f"--pg-container {args.pg_container} --pg-port {args.pg_port}"
    )
    unit_test_cmd = (
        f"EXP007_PG_CONTAINER={args.pg_container} EXP007_PG_PORT={args.pg_port} "
        "python3 -W error::ResourceWarning -m unittest discover "
        "-s experiments/EXP-007/tests -v"
    )
    harness_sha, harness_files = harness_hashes()
    disk_free_before = shutil.disk_usage(str(ROOT)).free

    raw_dir = out_dir / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)

    commands: list[str] = [
        f"# EXP-007 commands (generated {started_utc})",
        f"python3 experiments/EXP-007/run.py --out-dir {artifact_path} "
        f"--runs {args.runs} --seed {args.seed} --pg-container {args.pg_container} "
        f"--pg-port {args.pg_port} --pg-user {args.pg_user} --pg-database {args.pg_database}",
        f"docker inspect -f '{{{{index .Config.Labels \"{LABEL_KEY}\"}}}}' {args.pg_container}",
        "docker ps --format '{{.Names}} | {{.Image}} | {{.Status}}'",
        "docker version --format '{{.Client.Version}} / {{.Server.Version}}'",
        "git rev-parse HEAD",
        "git branch --show-current",
        "git status --porcelain",
        "PostgreSQL wire queries (via experiments/EXP-007/exp007/pgwire.py): "
        "SELECT version(); SELECT name, setting, COALESCE(unit, '') FROM pg_settings WHERE name IN (...)",
        unit_test_cmd,
    ]

    progress_lines: list[str] = []

    def on_progress(stage: str, info: dict) -> None:
        fields = " ".join(
            f"{key}={info[key]}"
            for key in ("scenario", "protocol", "run", "seed", "passed", "elapsed_s", "checks")
            if key in info
        )
        progress_lines.append(f"{utc_now()} {stage} {fields}")

    result = harness.run_experiment(
        host=args.pg_host,
        port=args.pg_port,
        user=args.pg_user,
        password=args.pg_password,
        database=args.pg_database,
        seed=args.seed,
        runs=args.runs,
        progress_callback=on_progress,
    )
    records = result["scenarios"]
    checks = result["checks"]

    write_if_changed(
        raw_dir / "scenarios.jsonl",
        "".join(json.dumps(r, sort_keys=True) + "\n" for r in records),
    )
    write_if_changed(
        raw_dir / "checks.jsonl",
        "".join(json.dumps(c, sort_keys=True) + "\n" for c in checks),
    )
    write_if_changed(raw_dir / "progress.log", "\n".join(progress_lines) + "\n")

    test_env = os.environ.copy()
    test_env.update(
        {
            "EXP007_PG_CONTAINER": args.pg_container,
            "EXP007_PG_HOST": args.pg_host,
            "EXP007_PG_PORT": str(args.pg_port),
            "EXP007_PG_USER": args.pg_user,
            "EXP007_PG_PASSWORD": args.pg_password,
            "EXP007_PG_DATABASE": args.pg_database,
        }
    )
    test_proc = subprocess.run(
        [
            "python3",
            "-W",
            "error::ResourceWarning",
            "-m",
            "unittest",
            "discover",
            "-s",
            "experiments/EXP-007/tests",
            "-v",
        ],
        cwd=ROOT,
        env=test_env,
        capture_output=True,
        text=True,
    )
    test_log = (
        f"# command: {unit_test_cmd}\n"
        f"# exit_code: {test_proc.returncode}\n\n"
        + test_proc.stdout
        + test_proc.stderr
    )
    write_if_changed(raw_dir / "unit-tests.log", test_log)

    disk_free_after = shutil.disk_usage(str(ROOT)).free
    config = {
        "experiment": "EXP-007",
        "run_id": run_id,
        "artifact_path": artifact_path,
        "evidence_label": "Measured (this goal)",
        "seed": args.seed,
        "runs": args.runs,
        "pg": {
            "container": args.pg_container,
            "host": args.pg_host,
            "port": args.pg_port,
            "user": args.pg_user,
            "database": args.pg_database,
            "disposable_label_verified": True,
        },
        "harness_source_sha256": harness_sha,
        "harness_files": harness_files,
        "scenarios": harness.scenario_definitions(),
        "reproduce_command": reproduce_command,
        "unit_test_command": unit_test_cmd,
        "raw_files": [
            "raw/scenarios.jsonl",
            "raw/checks.jsonl",
            "raw/progress.log",
            "raw/commands.log",
            "raw/unit-tests.log",
        ],
        "limitations": (
            "Deterministic correctness/fault prototype on one disposable PostgreSQL 18 "
            "container; single host with possible co-tenant activity; simulated abrupt "
            "socket-close crashes and lease expiry only (no failover, server restart, "
            "network partition, production PII/secrets, or xid wraparound stress)."
        ),
    }
    write_if_changed(out_dir / "config.json", json.dumps(config, indent=2, sort_keys=True) + "\n")

    git = git_facts()
    pg_facts = collect_pg_facts(
        args.pg_host, args.pg_port, args.pg_user, args.pg_password, args.pg_database
    )
    containers = docker_containers()
    docker_version_proc = run_cmd(
        ["docker", "version", "--format", "{{.Client.Version}} / {{.Server.Version}}"],
        check=False,
    )
    env_lines = [
        "EXP-007 checkpoint protocol environment",
        f"generated_at: {utc_now()}",
        f"run_id: {run_id}",
        f"artifact_path: {artifact_path}",
        f"git_commit_at_run: {git['commit']}",
        f"git_branch: {git['branch']}",
        f"git_dirty_tree: {git['dirty']}",
        f"git_status_porcelain: {git['status']}",
        f"harness_source_sha256: {harness_sha}",
        f"python: {platform.python_version()}",
        f"platform: {platform.platform()}",
        f"uname: {platform.uname()}",
        f"machine: {platform.machine()}",
        f"docker_version: {docker_version_proc.stdout.strip()}",
        "docker_containers:",
        *containers,
        f"pg_container: {args.pg_container} (port {args.pg_port}, disposable helper bench/postgres18)",
        f"pg_connection: {args.pg_user}@{args.pg_host}:{args.pg_port}/{args.pg_database} (disposable test credentials)",
        f"PostgreSQL version: {pg_facts['version']}",
        "PostgreSQL settings (name|setting|unit):",
        *[f"  {name}|{setting}|{unit}" for name, setting, unit in pg_facts["settings"]],
        f"disk_free_before_bytes: {disk_free_before}",
        f"disk_free_after_bytes: {disk_free_after}",
        f"unit_tests_exit_code: {test_proc.returncode}",
        "Limitations: single host/process; real PG18 concurrency with deterministic Python interleaving; "
        "crashes simulated with abrupt TCP close; no latency/throughput claims; co-tenant containers "
        "may share host resources; fresh cluster so xid wraparound/failover untested.",
    ]
    write_if_changed(out_dir / "environment.txt", "\n".join(env_lines) + "\n")
    write_if_changed(raw_dir / "commands.log", "\n".join(commands) + "\n")

    summary = report.build_summary(records, checks, config)
    summary["harness_source_sha256"] = harness_sha
    summary["unit_tests"] = {
        "command": unit_test_cmd,
        "exit_code": test_proc.returncode,
        "log": "raw/unit-tests.log",
    }
    write_if_changed(out_dir / "summary.json", json.dumps(summary, indent=2, sort_keys=True) + "\n")
    markdown = report.render_markdown(summary, config)
    write_if_changed(out_dir / "summary.md", markdown)
    write_if_changed(out_dir / "README.md", markdown)
    write_checksums(out_dir)

    print(f"artifacts: {artifact_path}")
    print(summary["acceptance"]["verdict"])
    if test_proc.returncode != 0:
        print("error: unit tests failed; see raw/unit-tests.log", file=sys.stderr)
        return 1
    return 0 if summary["acceptance"]["verdict"].startswith("PASS") else 1


if __name__ == "__main__":
    raise SystemExit(main())
