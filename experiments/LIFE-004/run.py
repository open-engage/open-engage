#!/usr/bin/env python3
"""Run LIFE-004 backup/restore/PITR drills and publish artifacts under benchmarks/results.

Modes:
  full     disposable postgres:18 container: seed -> physical base backup + WAL archive ->
           PITR to good target, latest-WAL restore, missing-WAL gap failure injection,
           logical fallback restore + fault injections, STO-004 reader + compaction resume.
  logical  CI-able subset against an existing PostgreSQL 18 admin URL (OPENENGAGE_TEST_DATABASE_URL
           or --database-url): seed -> pg_dump -> logical restore + fault injections + resume.
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import platform
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(HERE))

from life004_drill import drill, report  # noqa: E402
from life004_drill.pg import (  # noqa: E402
    DockerPg,
    ExternalPg,
    PgError,
    RESTORE_PORT_GAP,
    RESTORE_PORT_LATEST,
    RESTORE_PORT_PITR,
)

EVIDENCE_LABEL = (
    "Measured (this run): small deterministic LIFE-004 fixture on disposable PostgreSQL 18; "
    "production RPO/RTO values are modelled separately, not extrapolated from fixture timings"
)


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat().replace("+00:00", "Z")


def run_cmd(command: list[str], check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(command, cwd=ROOT, check=check, capture_output=True, text=True)


def harness_hashes() -> tuple[str, dict[str, str]]:
    files = sorted(
        list((HERE / "life004_drill").glob("*.py"))
        + [HERE / "run.py", HERE / "tests" / "test_life004.py"]
    )
    per_file: dict[str, str] = {}
    combined = hashlib.sha256()
    for path in files:
        if not path.is_file():
            continue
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


def migrations_facts() -> dict:
    directory = ROOT / "crates" / "migrators" / "migrations"
    files = sorted(directory.glob("*.sql"))
    heads = []
    for path in files:
        match = re.match(r"^(\d+)", path.name)
        if match:
            heads.append(int(match.group(1)))
    return {
        "directory": "crates/migrators/migrations",
        "count": len(files),
        "expected_head": max(heads) if heads else None,
        "last_file": files[-1].name if files else None,
        "files": [path.name for path in files],
        "production_schema_changes": "none (LIFE-004 is additive harness/docs only)",
    }


def docker_facts() -> list[str]:
    proc = run_cmd(
        ["docker", "ps", "-a", "--format", "{{.Names}} | {{.Image}} | {{.Status}}"],
        check=False,
    )
    return [line for line in proc.stdout.strip().splitlines() if line]


def write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


def write_json(path: Path, value: object) -> None:
    write_text(path, json.dumps(value, indent=2, sort_keys=True) + "\n")


def write_checksums(out_dir: Path) -> None:
    entries: list[str] = []
    for path in sorted(out_dir.rglob("*")):
        if not path.is_file() or path.name == "SHA256SUMS":
            continue
        rel = path.relative_to(out_dir).as_posix()
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        entries.append(f"{digest}  {rel}")
    write_text(out_dir / "SHA256SUMS", "\n".join(entries) + "\n")


def safe_db_prefix(timestamp: str) -> str:
    raw = f"life004_{timestamp}_{os.getpid()}"
    return re.sub(r"[^a-z0-9_]", "_", raw.lower())[:40]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="LIFE-004 backup/restore/PITR drill harness"
    )
    parser.add_argument("--mode", choices=("full", "logical"), default="full")
    parser.add_argument("--out-dir", default=None, help="Artifact directory (repo-relative or absolute)")
    parser.add_argument(
        "--binary",
        default="target/debug/life004-drill",
        help="Path to the Rust life004-drill CLI binary (built with cargo build -p open-engage-testkit --bin life004-drill)",
    )
    parser.add_argument("--database-url", default=os.environ.get("OPENENGAGE_TEST_DATABASE_URL", ""))
    parser.add_argument("--logical-client", choices=("docker", "local"), default="docker")
    parser.add_argument("--db-prefix", default=None)
    parser.add_argument("--pg-container", default="oe-pg18-life004")
    parser.add_argument("--pg-host", default="127.0.0.1")
    parser.add_argument("--pg-port", type=int, default=55520)
    parser.add_argument("--pg-user", default="openengage")
    parser.add_argument("--pg-password", default="oe_test_pass")
    parser.add_argument("--pg-database", default="postgres")
    args = parser.parse_args(argv)

    if args.mode == "logical" and not args.database_url:
        parser.error(
            "--mode logical requires --database-url or OPENENGAGE_TEST_DATABASE_URL "
            "(a PostgreSQL 18 admin URL where scratch databases can be created)"
        )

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
            artifact_path = str(args.out_dir)
    else:
        run_id = timestamp
        artifact_path = f"benchmarks/results/LIFE-004/{run_id}"
        out_dir = ROOT / artifact_path

    binary_path = Path(args.binary)
    if not binary_path.is_absolute():
        binary_path = ROOT / binary_path
    if not binary_path.is_file():
        print(
            f"error: life004-drill binary not found at {binary_path}\n"
            "build it with: cargo build --locked -p open-engage-testkit --bin life004-drill",
            file=sys.stderr,
        )
        return 2
    binary_sha = hashlib.sha256(binary_path.read_bytes()).hexdigest()

    raw_dir = out_dir / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)
    migrations = migrations_facts()
    harness_sha, harness_files = harness_hashes()
    reproduce_command = (
        'cd "$(git rev-parse --show-toplevel)" && cargo build --locked '
        "-p open-engage-testkit --bin life004-drill && python3 experiments/LIFE-004/run.py "
        f"--mode full --out-dir {artifact_path} --pg-container {args.pg_container} "
        f"--pg-port {args.pg_port}"
    )
    logical_reproduce_command = (
        "OPENENGAGE_TEST_DATABASE_URL=postgres://openengage:oe_test_pass@localhost:5433/postgres "
        "python3 experiments/LIFE-004/run.py --mode logical "
        f"--out-dir {artifact_path} --logical-client {args.logical_client}"
    )
    unit_test_command = "python3 -m unittest discover -s experiments/LIFE-004/tests -v"

    result: dict = {"checks": [], "measurements": {}, "details": {"mode": args.mode}}
    pg_facts: dict = {}
    pg: DockerPg | None = None
    client: ExternalPg | None = None
    disk_free_before = shutil.disk_usage(str(ROOT)).free
    containers_before = docker_facts() if args.mode == "full" else []
    drill_started_utc = utc_now()
    t0 = time.perf_counter()

    if args.mode == "full":
        pg = DockerPg(
            container=args.pg_container,
            port=args.pg_port,
            user=args.pg_user,
            password=args.pg_password,
            database=args.pg_database,
        )
        try:
            pg.ensure_no_unowned_container()
        except PgError as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 2
        try:
            pg.provision()
            result = drill.run_full_drill(
                pg, binary_path, out_dir, progress=lambda m: print(m, flush=True)
            )
            pg_facts = {"version": pg.version(), "settings": pg.settings()}
        except PgError as exc:
            drill.add_check(result["checks"], "drill_execution_completed", False, str(exc))
            result["details"]["execution_error"] = str(exc)
            print(f"error: {exc}", file=sys.stderr)
        finally:
            try:
                if pg.container_exists():
                    pg.remove()
            except PgError as exc:
                drill.add_check(result["checks"], "disposable_container_cleanup", False, str(exc))
            else:
                drill.add_check(
                    result["checks"],
                    "disposable_container_cleanup",
                    not pg.container_exists(),
                    f"container {args.pg_container} removed",
                )
    else:
        db_prefix = args.db_prefix or safe_db_prefix(timestamp)
        client = ExternalPg(args.database_url, client_mode=args.logical_client)
        try:
            pg_facts = {"version": client.version(), "settings": client.settings()}
            result = drill.run_logical_only_drill(
                client,
                binary_path,
                out_dir,
                db_prefix=db_prefix,
                progress=lambda m: print(m, flush=True),
            )
        except PgError as exc:
            drill.add_check(result["checks"], "drill_execution_completed", False, str(exc))
            result["details"]["execution_error"] = str(exc)
            print(f"error: {exc}", file=sys.stderr)

    drill_wall_s = time.perf_counter() - t0
    result.setdefault("measurements", {})["drill_duration_s"] = round(drill_wall_s, 4)

    test_proc = subprocess.run(
        ["python3", "-m", "unittest", "discover", "-s", "experiments/LIFE-004/tests", "-v"],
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
    write_text(raw_dir / "unit-tests.log", test_log)
    drill.add_check(
        result["checks"],
        "unit_tests_passed",
        test_proc.returncode == 0,
        f"python3 unittest discover exit={test_proc.returncode}; see raw/unit-tests.log",
    )

    checks_lines = [
        json.dumps({"run": 1, **check}, sort_keys=True) for check in result.get("checks", [])
    ]
    write_text(
        raw_dir / "checks.jsonl", "\n".join(checks_lines) + ("\n" if checks_lines else "")
    )

    measurements = dict(result.get("measurements", {}))
    measured = {k: v for k, v in measurements.items() if k != "modelled"}
    modelled = measurements.get("modelled", {})
    write_json(
        raw_dir / "measurements.json",
        {
            "experiment": "LIFE-004",
            "run_id": run_id,
            "mode": args.mode,
            "evidence_label": EVIDENCE_LABEL,
            "measured": measured,
            "modelled": modelled,
            "details": result.get("details", {}),
        },
    )

    deployment_form = (
        "single disposable postgres:18 container (single node, local backup directory + local WAL archive; rust CLI on host via published ports)"
        if args.mode == "full"
        else "existing PostgreSQL 18 server (admin URL) with fresh scratch databases; logical backup only (CI-able subset)"
    )
    pg_config = {
        "version": pg_facts.get("version", "not collected"),
        "settings": [
            {"name": name, "setting": setting, "unit": unit}
            for name, setting, unit in pg_facts.get("settings", [])
        ],
        "container": args.pg_container if args.mode == "full" else "external",
        "host": args.pg_host if args.mode == "full" else "external-admin-url",
        "port": args.pg_port if args.mode == "full" else "external-admin-url",
        "user": args.pg_user if args.mode == "full" else "external-admin-url",
        "database": args.pg_database if args.mode == "full" else "scratch-databases",
        "disposable_label_verified": True if args.mode == "full" else "n/a (external CI service)",
        "restore_ports_inside_container": (
            {"pitr": RESTORE_PORT_PITR, "latest": RESTORE_PORT_LATEST, "gap_failure_injection": RESTORE_PORT_GAP}
            if args.mode == "full"
            else {}
        ),
        "container_lifecycle": (
            "fresh labeled postgres:18 container provisioned per drill run and removed in finally"
            if args.mode == "full"
            else "scratch databases created and dropped in finally; external server is not managed"
        ),
    }
    config = {
        "experiment": "LIFE-004",
        "task": "LIFE-004",
        "run_id": run_id,
        "artifact_path": artifact_path,
        "mode": args.mode,
        "deployment_form": deployment_form,
        "evidence_label": EVIDENCE_LABEL,
        "fixture": {
            "kind": "deterministic synthetic LIFE-004 lifecycle fixture (no real secrets/PII)",
            "seed_report": "raw/seed-report.json",
            "expected_snapshot": "raw/good-snapshot.json",
            "expected_reader_rows": 27,
            "expected_blocks": 10,
            "expected_manifests": 3,
            "postgres_migrations": "crates/migrators/migrations (head 24; no schema changes)",
        },
        "pg": pg_config,
        "binary": {"path": str(binary_path), "sha256": binary_sha},
        "migrations": migrations,
        "harness_source_sha256": harness_sha,
        "harness_files": harness_files,
        "reproduce_command": reproduce_command,
        "logical_reproduce_command": logical_reproduce_command,
        "unit_test_command": unit_test_command,
        "raw_files": [
            "raw/commands.log",
            "raw/checks.jsonl",
            "raw/measurements.json",
            "raw/seed-report.json",
            "raw/base-snapshot.json",
            "raw/good-snapshot.json",
            "raw/bad-snapshot.json",
            "raw/unit-tests.log",
        ],
        "started_utc": started_utc,
        "drill_started_utc": drill_started_utc,
        "drill_duration_s": round(drill_wall_s, 4),
        "limitations": (
            "Small deterministic synthetic fixture on one disposable PostgreSQL 18 container "
            "(full mode) or an existing CI PostgreSQL 18 service (logical mode); local on-disk "
            "backup/WAL archive in full mode with explicit pg_switch_wal() and archive_timeout=0; "
            "no production data volume, production hardware/network extrapolation, offsite/encrypted "
            "storage, retention expiry, bit-rot, disk-full or failover simulation; logical mode "
            "covers only logical backup/restore + fault injection + resume."
        ),
    }

    summary = report.build_summary(result, config)
    summary["harness_source_sha256"] = harness_sha
    summary["migrations"] = migrations
    summary["unit_tests"] = {
        "command": unit_test_command,
        "exit_code": test_proc.returncode,
        "log": "raw/unit-tests.log",
    }
    write_json(out_dir / "config.json", config)
    write_json(out_dir / "summary.json", summary)
    markdown = report.render_markdown(summary, config)
    write_text(out_dir / "summary.md", markdown)
    write_text(out_dir / "README.md", markdown)

    metrics = report.render_metrics(
        summary,
        config,
        duration_seconds=drill_wall_s,
        now_epoch=time.time(),
    )
    write_text(out_dir / "drill_metrics.prom", metrics)

    command_lines = [
        f"# LIFE-004 commands (generated {utc_now()})",
        f"# mode: {args.mode}",
        "python3 experiments/LIFE-004/run.py "
        + " ".join(sys.argv[1:] if argv is None else argv),
        unit_test_command,
        f"# --- drill commands (binary {binary_path}) ---",
    ]
    if pg is not None:
        command_lines.extend(pg.command_log)
    elif client is not None:
        command_lines.extend(client.command_log)
    write_text(raw_dir / "commands.log", "\n".join(command_lines) + "\n")

    git = git_facts()
    containers_after = docker_facts() if args.mode == "full" else []
    docker_version = run_cmd(
        ["docker", "version", "--format", "{{.Client.Version}} / {{.Server.Version}}"],
        check=False,
    ).stdout.strip()
    env_lines = [
        "LIFE-004 backup, PITR and restore drill environment",
        f"generated_at: {utc_now()}",
        f"run_id: {run_id}",
        f"artifact_path: {artifact_path}",
        f"mode: {args.mode}",
        f"deployment_form: {deployment_form}",
        f"git_commit_at_run: {git['commit']}",
        f"git_branch: {git['branch']}",
        f"git_dirty_tree: {git['dirty']}",
        f"git_status_porcelain: {git['status']}",
        f"harness_source_sha256: {harness_sha}",
        f"binary: {binary_path} sha256={binary_sha}",
        f"python: {platform.python_version()}",
        f"platform: {platform.platform()}",
        f"uname: {platform.uname()}",
        f"machine: {platform.machine()}",
        f"cpu_count: {os.cpu_count()}",
        f"docker_version: {docker_version}",
        "docker_containers_before:",
        *containers_before,
        "docker_containers_after:",
        *containers_after,
        f"pg_connection: {pg_config['user']}@{pg_config['host']}:{pg_config['port']}/{pg_config['database']} (disposable test credentials)",
        f"PostgreSQL version: {pg_config['version']}",
        "PostgreSQL settings (name|setting|unit):",
        *[
            f"  {item['name']}|{item['setting']}|{item['unit']}"
            for item in pg_config["settings"]
        ],
        f"migrations_count: {migrations['count']}; expected_head: {migrations['expected_head']}; last_file: {migrations['last_file']}",
        f"disk_free_before_bytes: {disk_free_before}",
        f"disk_free_after_bytes: {shutil.disk_usage(str(ROOT)).free}",
        f"unit_tests_exit_code: {test_proc.returncode}",
        f"drill_duration_s: {drill_wall_s:.4f}",
        "Limitations: " + config["limitations"],
    ]
    write_text(out_dir / "environment.txt", "\n".join(env_lines) + "\n")

    write_checksums(out_dir)

    print(f"artifacts: {artifact_path}")
    print(summary["acceptance"]["verdict"])
    if test_proc.returncode != 0:
        print("error: unit tests failed; see raw/unit-tests.log", file=sys.stderr)
        return 1
    return 0 if summary["acceptance"]["all_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
