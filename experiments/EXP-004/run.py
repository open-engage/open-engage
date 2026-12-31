#!/usr/bin/env python3
"""EXP-004 harness CLI: row-log vs block WAL, physical storage and amplification.

Measures PostgreSQL 18 row-log ingest, direct block write + manifest, hybrid
row-log -> seal -> source cleanup, level merge and late-event re-seal on the
deterministic EXP-002 fixture in disposable fresh databases. Raw measurements are
appended incrementally under ``benchmarks/results/EXP-004/<run-id>/raw/`` and every
published value is labelled Measured (this goal), Calculated or Modelled.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent
REPO_ROOT = ROOT.parents[1]
sys.path.insert(0, str(ROOT))

import pyarrow as pa  # noqa: E402

pa.set_cpu_count(1)
pa.set_io_thread_count(1)

from exp004 import blocks as blockmod  # noqa: E402
from exp004 import finalize as finalize_mod  # noqa: E402
from exp004 import measure as m  # noqa: E402
from exp004 import pg as pgmod  # noqa: E402
from exp004 import report, variants  # noqa: E402
from exp002 import fixture  # noqa: E402

validate_summary = report.validate_summary
render_markdown_report = report.render_markdown_report
reproduce_commands = report.reproduce_commands

EXPERIMENT = "EXP-004"
DEFAULT_CONTAINER = "oe-pg18-exp004"
DEFAULT_PORT = "55442"
HARNESS_FILES = (
    "run.py",
    "exp004/__init__.py",
    "exp004/blocks.py",
    "exp004/finalize.py",
    "exp004/measure.py",
    "exp004/model.py",
    "exp004/pg.py",
    "exp004/report.py",
    "exp004/variants.py",
    "exp004/wal.py",
    "tests/test_exp004.py",
)
REUSED_EXP002_FILES = (
    "experiments/EXP-002/exp002/__init__.py",
    "experiments/EXP-002/exp002/codecs.py",
    "experiments/EXP-002/exp002/errors.py",
    "experiments/EXP-002/exp002/fixture.py",
    "experiments/EXP-002/exp002/rowlog.py",
)


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _subprocess_text(cmd: list[str], cwd: Path | None = None, timeout: int = 30) -> str:
    proc = subprocess.run(
        cmd,
        cwd=str(cwd) if cwd else None,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=timeout,
        check=False,
    )
    if proc.returncode != 0:
        return ""
    return proc.stdout.decode("utf-8", "replace").strip()


def _version(name: str) -> str:
    try:
        import importlib.metadata

        return importlib.metadata.version(name)
    except Exception:
        return "unavailable"


def _git_info() -> dict:
    commit = _subprocess_text(["git", "rev-parse", "HEAD"], cwd=REPO_ROOT) or "unknown"
    branch = _subprocess_text(["git", "rev-parse", "--abbrev-ref", "HEAD"], cwd=REPO_ROOT) or "unknown"
    status = _subprocess_text(["git", "status", "--porcelain"], cwd=REPO_ROOT)
    return {"commit": commit, "branch": branch, "dirty": bool(status)}


def _co_tenant_containers(self_container: str) -> list[str]:
    out = _subprocess_text(["docker", "ps", "--format", "{{.Names}}"], timeout=15)
    names = []
    for line in out.splitlines():
        name = line.strip()
        if not name or name == self_container:
            continue
        if "pg18" in name or "postgres" in name or "pg1" in name:
            names.append(name)
    return sorted(names)


def _combined_hash(mapping: dict[str, str]) -> str:
    hasher = hashlib.sha256()
    for rel in sorted(mapping):
        hasher.update(f"{rel}:{mapping[rel]}\n".encode("utf-8"))
    return hasher.hexdigest()


def source_hashes() -> dict:
    files: dict[str, str] = {}
    for rel in HARNESS_FILES:
        path = ROOT / rel
        if path.is_file():
            files[f"experiments/EXP-004/{rel}"] = m.sha256_file(path)
    reused: dict[str, str] = {}
    for rel in REUSED_EXP002_FILES:
        path = REPO_ROOT / rel
        if path.is_file():
            reused[rel] = m.sha256_file(path)
    return {
        "files": files,
        "combined_sha256": _combined_hash(files),
        "reused_exp002": reused,
        "reused_exp002_combined_sha256": _combined_hash(reused),
    }


def collect_environment(pg, args) -> dict:
    try:
        pg_version = pg.server_version()
        pg_settings = pg.settings("postgres")
    except Exception as exc:  # noqa: BLE001
        pg_version = f"unavailable: {exc}"
        pg_settings = {}
    return {
        "git": _git_info(),
        "python": platform.python_version(),
        "pyarrow": pa.__version__,
        "numpy": _version("numpy"),
        "platform": platform.platform(),
        "cpu_count": os.cpu_count(),
        "pg_version": pg_version,
        "pg_settings": pg_settings,
        "co_tenant_containers": _co_tenant_containers(str(args.pg_container)),
    }


def _artifact_path(out: Path) -> str:
    try:
        return out.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
    except ValueError:
        return str(out)


def build_config(out: Path, args, pg) -> dict:
    artifact_path = _artifact_path(out)
    return {
        "experiment": EXPERIMENT,
        "run_id": out.name,
        "artifact_path": artifact_path,
        "created_at": _now_iso(),
        "cli_args": {
            "runs": int(args.runs),
            "n": int(args.n),
            "cross_n": int(args.cross_n),
            "late_window": int(args.late_window),
            "late_count": int(args.late_count),
            "pg_container": str(args.pg_container),
            "pg_port": str(args.pg_port),
        },
        "fixture": {
            "seed": fixture.SEED,
            "clock_anchor_utc": m.clock_anchor_utc(),
            "occurred_step_us": fixture.OCCURRED_STEP_US,
            "distributions": fixture.DISTRIBUTIONS,
            "schema_fingerprint": blockmod.SCHEMA_FINGERPRINT.hex(),
            "synthetic": True,
            "canonical_json": True,
        },
        "protocol": {
            "database_isolation": "fresh database per run, dropped in finally",
            "durability": "fsync=on, synchronous_commit=on (asserted per run)",
            "synchronous_commit_off": "not measured: OQ-11 owner decision accepts synchronous_commit=on default; no relaxed durability default",
            "checkpoint": "CHECKPOINT before each run",
            "row_log_table": "non-partitioned events.events shape: 9 columns, checks, PK (occurred_at,event_id), 2 B-tree indexes, fillfactor=100",
            "row_log_batch_rows": m.ROW_BATCH_ROWS,
            "block_rows_per_block": m.BLOCK_ROWS,
            "parquet_config": "zstd level 3, row_group_size 65536, dictionary on, page checksum on, dictionary_pagesize_limit 1048576",
            "block_storage_primary": m.BLOCK_STORAGE_PRIMARY,
            "block_storage_sensitivity": m.BLOCK_STORAGE_SENSITIVITY,
            "block_protocol": "insert building blocks (one tx per block) -> SQL sha256(data) verification -> single manifest tx marks ready + inserts epoch -> source cleanup only after manifest commit",
            "hybrid_cleanup_batch_rows": m.CLEANUP_BATCH_ROWS,
            "level_merge_rows": m.MERGE_ROWS,
            "late_window_rows": int(args.late_window),
            "late_rows": int(args.late_count),
            "amplification_formulas": "read_amp = bytes_read / logical_uncompressed_input_bytes; write_amp = (bytes_written + job_wal_bytes) / logical_uncompressed_input_bytes; maintenance VACUUM FULL/TRUNCATE WAL recorded separately from job WAL",
            "peak_ratio_definition": "peak_vs_pre = peak DB during temporary rewrite / DB size just before job; peak_vs_steady = peak / final steady DB after cleanup and maintenance; database size includes ~7.5 MB cluster/catalog baseline",
            "hybrid_seal_source": "identical deterministic canonical fixture events; row-log row count and canonical JSONL digest verified before seal; level merge and late re-seal read block bytes and late IDs from PostgreSQL",
            "maintenance": "hybrid: VACUUM (ANALYZE) + TRUNCATE row_log; level merge: VACUUM FULL event_blocks; late reseal: VACUUM FULL event_blocks + TRUNCATE row_log; WAL recorded separately",
            "wal_measurement": "pg_current_wal_lsn() delta and pg_stat_wal before/after per phase; pg_stat_checkpointer, pg_stat_io, pg_stat_database, autovacuum counters, process/child CPU recorded; track_io_timing=off so pg_stat_io time fields are 0",
            "statistics": "5 independent fresh-database runs per config; median and min-max; nearest-rank p50/p95 (p95=max for n=5)",
        },
        "deviations": [
            "Row-log baseline uses direct COPY in one psql session and excludes signals/dedupe/consumer tables and the Rust ingest engine; historical [H] includes signals.",
            "Hybrid seal encodes the deterministic canonical fixture events after verifying row-log count/digest instead of reconstructing canonical 16-column events from legacy row-log columns; merge/late read bytes/IDs from PostgreSQL.",
            "Blocks are 65,536 rows each (16 blocks at 1M rows) versus EXP-002 64 MiB blocks (15 blocks); minor framing overhead differs.",
            "Daily late re-seal is extrapolated (Modelled) from hourly measured cost; not measured.",
            "synchronous_commit=off is not measured per OQ-11 owner decision; all runs use on+fsync.",
            "Fault injection runs at 1,000 rows once and is not a full PITR test.",
        ],
        "source": source_hashes(),
        "run_start": {
            "timestamp": _now_iso(),
            "disk_free_bytes": m.disk_free(REPO_ROOT),
        },
        "environment": collect_environment(pg, args),
    }


def ensure_out_and_config(out: Path, args, pg) -> dict:
    raw = out / "raw"
    raw.mkdir(parents=True, exist_ok=True)
    config_path = out / "config.json"
    if config_path.exists():
        with open(config_path, encoding="utf-8") as handle:
            config = json.load(handle)
    else:
        config = build_config(out, args, pg)
        config_path.write_text(
            json.dumps(config, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
    commands = reproduce_commands(config, config["artifact_path"])
    command_log = raw / "commands.log"
    invocation = " ".join(["python3", *sys.argv])
    line = f"[{_now_iso()}] invoked: {invocation}\n"
    if not command_log.exists() or line not in command_log.read_text(encoding="utf-8"):
        with open(command_log, "a", encoding="utf-8") as handle:
            handle.write(line)
    if not command_log.exists() or "reproduce:" not in command_log.read_text(encoding="utf-8"):
        with open(command_log, "a", encoding="utf-8") as handle:
            handle.write("# reproduce:\n" + "\n".join(commands) + "\n")
    return config


def run_unit_tests_if_needed(out: Path, args) -> None:
    path = out / "raw" / "unit-tests.log"
    if path.exists() and path.stat().st_size > 0 and "unit tests were not recorded" not in path.read_text(encoding="utf-8"):
        return
    env = dict(os.environ)
    env["EXP004_PG_CONTAINER"] = str(args.pg_container)
    env["EXP004_PG_PORT"] = str(args.pg_port)
    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "unittest",
            "discover",
            "-s",
            "experiments/EXP-004/tests",
            "-v",
        ],
        cwd=str(REPO_ROOT),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        env=env,
        check=False,
    )
    text = proc.stdout.decode("utf-8", "replace")
    path.write_text(text, encoding="utf-8")
    if proc.returncode != 0:
        raise SystemExit(
            f"EXP-004 unit tests failed (rc={proc.returncode}); see {path.name}"
        )


def run_rowlog_stage(pg, out: Path, cache: m.FixtureCache, args) -> None:
    for idx in range(args.runs):
        variants.run_row_log_once(
            pg, out, cache, run_index=idx, distribution="reference", n=args.n
        )
    for dist in fixture.DISTRIBUTIONS:
        for idx in range(args.runs):
            variants.run_row_log_once(
                pg, out, cache, run_index=idx, distribution=dist, n=args.cross_n
            )


def run_blocks_stage(pg, out: Path, cache: m.FixtureCache, args) -> None:
    for idx in range(args.runs):
        variants.run_block_direct_once(
            pg, out, cache, run_index=idx, distribution="reference", n=args.n,
            storage=m.BLOCK_STORAGE_PRIMARY,
        )
    for idx in range(args.runs):
        variants.run_block_direct_once(
            pg, out, cache, run_index=idx, distribution="reference", n=args.n,
            storage=m.BLOCK_STORAGE_SENSITIVITY,
        )
    for dist in fixture.DISTRIBUTIONS:
        for idx in range(args.runs):
            variants.run_block_direct_once(
                pg, out, cache, run_index=idx, distribution=dist, n=args.cross_n,
                storage=m.BLOCK_STORAGE_PRIMARY,
            )
    variants.run_promoted_once(out, cache, n=args.n)


def run_hybrid_stage(pg, out: Path, cache: m.FixtureCache, args) -> None:
    for idx in range(args.runs):
        variants.run_hybrid_once(
            pg, out, cache, run_index=idx, distribution="reference", n=args.n
        )


def run_compaction_stage(pg, out: Path, cache: m.FixtureCache, args) -> None:
    for idx in range(args.runs):
        variants.run_level_merge_once(pg, out, cache, run_index=idx)
    for idx in range(args.runs):
        variants.run_late_reseal_once(
            pg, out, cache, run_index=idx,
            window_rows=args.late_window, late_rows=args.late_count,
        )


def run_fault_stage(pg, out: Path, cache: m.FixtureCache, args) -> None:
    variants.run_fault_injection(pg, out, cache)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--stage",
        choices=["all", "rowlog", "blocks", "hybrid", "compaction", "fault", "finalize"],
        default="all",
    )
    parser.add_argument("--out-dir", required=True)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--n", type=int, default=1_000_000)
    parser.add_argument("--cross-n", type=int, default=100_000)
    parser.add_argument("--late-window", type=int, default=45_000)
    parser.add_argument("--late-count", type=int, default=45)
    parser.add_argument(
        "--pg-container",
        default=os.environ.get("OPENENGAGE_PG18_CONTAINER", DEFAULT_CONTAINER),
    )
    parser.add_argument(
        "--pg-port",
        default=os.environ.get("OPENENGAGE_PG18_PORT", DEFAULT_PORT),
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    out = Path(args.out_dir).resolve()
    pg = pgmod.Pg(args.pg_container, str(args.pg_port))
    if not pg.available():
        raise SystemExit(
            "disposable PostgreSQL 18 container is not reachable; start it with:\n"
            f"OPENENGAGE_PG18_CONTAINER={args.pg_container} "
            f"OPENENGAGE_PG18_PORT={args.pg_port} bash bench/postgres18/disposable.sh up"
        )
    config = ensure_out_and_config(out, args, pg)
    cache = m.FixtureCache(out)
    stage = args.stage
    m.log(out, f"stage {stage} starting (runs={args.runs}, n={args.n}, cross_n={args.cross_n}, late_window={args.late_window}, late_count={args.late_count})")

    if stage in ("all", "rowlog"):
        if stage == "all":
            run_unit_tests_if_needed(out, args)
        run_rowlog_stage(pg, out, cache, args)
    if stage in ("all", "blocks"):
        run_blocks_stage(pg, out, cache, args)
    if stage in ("all", "hybrid"):
        run_hybrid_stage(pg, out, cache, args)
    if stage in ("all", "compaction"):
        run_compaction_stage(pg, out, cache, args)
    if stage in ("all", "fault"):
        run_fault_stage(pg, out, cache, args)
    if stage in ("all", "finalize"):
        result = finalize_mod.finalize_run(out, config, args, pg)
        return 0 if result["required_failed"] == 0 and not result["missing"] else 1
    m.log(out, f"stage {stage} complete")
    return 0


if __name__ == "__main__":
    sys.exit(main())
