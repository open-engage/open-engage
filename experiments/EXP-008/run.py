#!/usr/bin/env python3
"""Run EXP-008 backup/PITR/restore drills on disposable PostgreSQL 18 and publish artifacts."""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import platform
import shutil
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(HERE))

from exp008 import dataset, drill, report  # noqa: E402
from exp008.pg import DockerPg, LABEL_KEY, LABEL_VALUE, PgError  # noqa: E402


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat().replace("+00:00", "Z")


def run_cmd(command: list[str], check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(
        command, cwd=ROOT, check=check, capture_output=True, text=True
    )


def harness_hashes() -> tuple[str, dict[str, str]]:
    files = sorted(
        list((HERE / "exp008").glob("*.py"))
        + [HERE / "run.py", HERE / "tests" / "test_exp008.py"]
    )
    per_file: dict[str, str] = {}
    combined = hashlib.sha256()
    for path in files:
        rel = path.resolve().relative_to(ROOT).as_posix()
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        per_file[rel] = digest
        combined.update(f"{rel}:{digest}\n".encode("utf-8"))
    return combined.hexdigest(), per_file


def git_facts() -> dict:
    commit = run_cmd(["git", "rev-parse", "HEAD"]).stdout.strip()
    branch = run_cmd(["git", "branch", "--show-current"]).stdout.strip()
    status = run_cmd(["git", "status", "--porcelain"]).stdout.strip().splitlines()
    return {"commit": commit, "branch": branch, "dirty": bool(status), "status": status}


def docker_containers() -> list[str]:
    proc = run_cmd(
        ["docker", "ps", "--format", "{{.Names}} | {{.Image}} | {{.Status}}"],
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
    parser = argparse.ArgumentParser(
        description="EXP-008 backup, PITR and restore drill on disposable PostgreSQL 18"
    )
    parser.add_argument("--out-dir", default=None, help="Artifact directory (repo-relative)")
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--seed", type=int, default=dataset.DEFAULT_SEED)
    parser.add_argument("--pg-container", default="oe-pg18-exp008")
    parser.add_argument("--pg-host", default="127.0.0.1")
    parser.add_argument("--pg-port", type=int, default=55470)
    parser.add_argument("--pg-user", default="openengage")
    parser.add_argument("--pg-password", default="oe_test_pass")
    parser.add_argument("--pg-database", default="postgres")
    args = parser.parse_args(argv)
    if args.runs < 1:
        parser.error("--runs must be >= 1")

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
        artifact_path = f"benchmarks/results/EXP-008/{run_id}"
        out_dir = ROOT / artifact_path

    probe = DockerPg(
        container=args.pg_container,
        port=args.pg_port,
        user=args.pg_user,
        password=args.pg_password,
        database=args.pg_database,
    )
    try:
        probe.ensure_no_unowned_container()
    except PgError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    migrations_dir = ROOT / "crates" / "migrators" / "migrations"
    migration_files = sorted(migrations_dir.glob("*.sql"))
    reproduce_command = (
        'cd "$(git rev-parse --show-toplevel)" && python3 experiments/EXP-008/run.py '
        f"--out-dir {artifact_path} --runs {args.runs} --seed {args.seed} "
        f"--pg-container {args.pg_container} --pg-port {args.pg_port}"
    )
    unit_test_command = "python3 -m unittest discover -s experiments/EXP-008/tests -v"
    harness_sha, harness_files = harness_hashes()
    disk_free_before = shutil.disk_usage(str(ROOT)).free
    containers_before = docker_containers()

    raw_dir = out_dir / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)

    runs: list[dict] = []
    command_blocks: list[tuple[int, list[str]]] = []
    pg_facts: dict | None = None

    for index in range(1, args.runs + 1):
        pg = DockerPg(
            container=args.pg_container,
            port=args.pg_port,
            user=args.pg_user,
            password=args.pg_password,
            database=args.pg_database,
        )
        try:
            pg.ensure_no_unowned_container()
            pg.provision()
            result = drill.run_one_drill(
                pg,
                run_index=index,
                seed=args.seed,
                migrations_dir=migrations_dir,
                progress=lambda message: print(message, flush=True),
            )
            if pg_facts is None:
                pg_facts = {"version": pg.version(), "settings": pg.settings()}
            runs.append(result)
        finally:
            try:
                if pg.container_exists():
                    pg.remove()
            finally:
                command_blocks.append((index, list(pg.command_log)))

    if probe.container_exists():
        print(
            f"error: disposable container {args.pg_container} still exists after cleanup",
            file=sys.stderr,
        )
        return 2

    test_proc = subprocess.run(
        ["python3", "-m", "unittest", "discover", "-s", "experiments/EXP-008/tests", "-v"],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    test_log = (
        f"# command: {unit_test_command}\n"
        f"# exit_code: {test_proc.returncode}\n\n"
        + test_proc.stdout
        + test_proc.stderr
    )
    write_if_changed(raw_dir / "unit-tests.log", test_log)
    if runs:
        runs[0]["checks"].append(
            {
                "name": "unit_tests_passed",
                "passed": test_proc.returncode == 0,
                "detail": f"python3 unittest discover exit={test_proc.returncode}; see raw/unit-tests.log",
            }
        )

    config = {
        "experiment": "EXP-008",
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
            "workdir_inside_container": "/var/lib/postgresql/exp008",
            "restore_ports_inside_container": {
                "pitr": 5440,
                "latest": 5441,
                "gap_failure_injection": 5442,
            },
            "container_lifecycle": "fresh postgres:18 container per drill run, removed after each run in finally",
        },
        "deviations": [
            "Default disposable host port 55470 because 55450 (and initial fallback 55460) were occupied by co-tenant containers during execution; container name oe-pg18-exp008 is unique to this experiment.",
            "drill.* tables are SYNTHETIC DRILL TABLES modeling planned block/manifest/consumer state (FMT-003/STO-002 not implemented); real migrations 0001..0017 are applied for the repository schema.",
        ],
        "harness_source_sha256": harness_sha,
        "harness_files": harness_files,
        "migrations": {
            "directory": "crates/migrators/migrations",
            "count": len(migration_files),
            "files": [path.name for path in migration_files],
        },
        "dataset_fixture_manifest": "fixture-manifest.json",
        "reproduce_command": reproduce_command,
        "unit_test_command": unit_test_command,
        "raw_files": [
            "raw/commands.log",
            "raw/checks.jsonl",
            "raw/measurements.json",
            "raw/unit-tests.log",
        ],
        "limitations": (
            "Single disposable PostgreSQL 18 container on one developer host with possible "
            "co-tenant containers; local container archive/backup directories; synthetic "
            "drill.* tables (not production manifest schema); no offsite encryption, retention "
            "expiry, storage bit-rot, disk-full or failover simulation; archive_command copies "
            "completed WAL segments after explicit pg_switch_wal() (archive_timeout=0)."
        ),
    }
    write_if_changed(out_dir / "config.json", json.dumps(config, indent=2, sort_keys=True) + "\n")
    write_if_changed(
        out_dir / "fixture-manifest.json",
        json.dumps(dataset.fixture_manifest(args.seed), indent=2, sort_keys=True) + "\n",
    )

    checks_lines: list[str] = []
    for run in runs:
        for check in run.get("checks", []):
            checks_lines.append(
                json.dumps({"run": run["run"], **check}, sort_keys=True)
            )
    write_if_changed(raw_dir / "checks.jsonl", "\n".join(checks_lines) + ("\n" if checks_lines else ""))

    command_lines = [
        f"# EXP-008 commands (generated {started_utc})",
        f"python3 experiments/EXP-008/run.py --out-dir {artifact_path} --runs {args.runs} "
        f"--seed {args.seed} --pg-container {args.pg_container} --pg-port {args.pg_port}",
        f"docker inspect -f '{{{{index .Config.Labels \"{LABEL_KEY}\"}}}}' {args.pg_container}",
        "docker ps --format '{{.Names}} | {{.Image}} | {{.Status}}'",
        unit_test_command,
    ]
    for index, commands in command_blocks:
        command_lines.append(f"# --- run {index} container {args.pg_container} ---")
        command_lines.extend(commands)
    write_if_changed(raw_dir / "commands.log", "\n".join(command_lines) + "\n")

    summary = report.build_summary(runs, config)
    summary["harness_source_sha256"] = harness_sha
    summary["unit_tests"] = {
        "command": unit_test_command,
        "exit_code": test_proc.returncode,
        "log": "raw/unit-tests.log",
    }
    raw_measurements = {
        "experiment": "EXP-008",
        "seed": args.seed,
        "evidence_label": "Measured (this goal)",
        "runs": [
            {
                "run": run["run"],
                "seed": run["seed"],
                "measurements": run.get("measurements", {}),
                "details": run.get("details", {}),
            }
            for run in runs
        ],
        "aggregates": summary["measurements"],
    }
    write_if_changed(
        raw_dir / "measurements.json",
        json.dumps(raw_measurements, indent=2, sort_keys=True) + "\n",
    )

    disk_free_after = shutil.disk_usage(str(ROOT)).free
    git = git_facts()
    containers_after = docker_containers()
    docker_version_proc = run_cmd(
        ["docker", "version", "--format", "{{.Client.Version}} / {{.Server.Version}}"],
        check=False,
    )
    pg_version = pg_facts["version"] if pg_facts else "not collected"
    pg_settings = pg_facts["settings"] if pg_facts else []
    env_lines = [
        "EXP-008 backup, PITR and restore drill environment",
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
        "docker_containers_before:",
        *containers_before,
        "docker_containers_after:",
        *containers_after,
        f"pg_container: {args.pg_container} (host port {args.pg_port}; fresh postgres:18 container per run; removed after each run)",
        f"pg_connection: {args.pg_user}@{args.pg_host}:{args.pg_port}/{args.pg_database} (disposable test credentials)",
        f"PostgreSQL version: {pg_version}",
        "PostgreSQL settings (name|setting|unit):",
        *[f"  {name}|{setting}|{unit}" for name, setting, unit in pg_settings],
        f"disk_free_before_bytes: {disk_free_before}",
        f"disk_free_after_bytes: {disk_free_after}",
        f"unit_tests_exit_code: {test_proc.returncode}",
        "Deviation: 55450 and 55460 were occupied by co-tenant containers; default host port is 55470; "
        "drill.* tables are SYNTHETIC DRILL TABLES (not production manifest schema).",
        "Limitations: single host/container local WAL archive and restore; synthetic data; no offsite/encryption/"
        "retention expiry/storage bit-rot/disk-full/failover drill; archive_timeout=0 with explicit pg_switch_wal(); "
        "3 independent runs (no p99/tail claims); co-tenant containers may share host resources.",
    ]
    write_if_changed(out_dir / "environment.txt", "\n".join(env_lines) + "\n")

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
