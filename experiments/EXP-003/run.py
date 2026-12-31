#!/usr/bin/env python3
"""EXP-003 harness: whole-block BYTEA retrieval vs separate column chunks on PG18.

Runs isolated fresh-schema runs against the disposable PostgreSQL container, enforces
correctness/failure checks before timing, and publishes raw measurements, checks, loads,
memory probes, query plans, manifest, summary and checksums under benchmarks/results.
All published numbers are measured by this harness and labelled Measured (this goal).
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import platform
import shutil
import socket
import statistics
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(HERE))

import numpy as np  # noqa: E402
import pyarrow as pa  # noqa: E402

from exp003 import build, codec, fixture, measure, pgwire, queries, report, stats, store, verify  # noqa: E402
from exp003.pgwire import PgConnection  # noqa: E402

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


def run_cmd(command: list[str], check: bool = True, env: dict | None = None) -> subprocess.CompletedProcess:
    return subprocess.run(
        command, cwd=ROOT, check=check, capture_output=True, text=True, env=env
    )


def docker_inspect_label(container: str) -> str:
    proc = run_cmd(
        ["docker", "inspect", "-f", f'{{{{index .Config.Labels "{LABEL_KEY}"}}}}', container],
        check=False,
    )
    return proc.stdout.strip() if proc.returncode == 0 else ""


def docker_containers() -> list[str]:
    proc = run_cmd(
        ["docker", "ps", "--format", "{{.Names}} | {{.Image}} | {{.Status}}"],
        check=False,
    )
    return [line for line in proc.stdout.strip().splitlines() if line]


def git_facts() -> dict:
    commit = run_cmd(["git", "rev-parse", "HEAD"]).stdout.strip()
    branch = run_cmd(["git", "branch", "--show-current"]).stdout.strip()
    status = run_cmd(["git", "status", "--porcelain"]).stdout.strip().splitlines()
    return {"commit": commit, "branch": branch, "dirty": bool(status), "status": status}


def harness_hashes() -> tuple[str, dict[str, str]]:
    files = sorted(
        list((HERE / "exp003").glob("*.py"))
        + [HERE / "run.py"]
        + list((HERE / "tests").glob("test_*.py"))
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
            {"name": row[0], "setting": row[1], "unit": row[2] or ""}
            for row in result.rows
            if row and row[0] is not None
        ]
        return {"version": version, "settings": settings, "backend_pid": conn.backend_pid}
    finally:
        conn.close()


def write_jsonl(path: Path, record: dict) -> None:
    with path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(record, sort_keys=True) + "\n")


def read_jsonl(path: Path) -> list[dict]:
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def psql_crosscheck(args, schema: str, manifest: dict, raw_dir: Path) -> dict:
    """Server-side sha256/octet_length cross-check via psql.sh against the manifest."""
    env = os.environ.copy()
    env["OPENENGAGE_PG18_CONTAINER"] = args.pg_container
    env["OPENENGAGE_PG18_PORT"] = str(args.pg_port)
    url = (
        f"postgres://{args.pg_user}:{args.pg_password}@127.0.0.1:{args.pg_port}/{args.pg_database}"
    )
    whole_sql = (
        f"SELECT block_id || '|' || encode(sha256(data), 'hex') || '|' || octet_length(data) "
        f"FROM {schema}.event_blocks ORDER BY block_id"
    )
    chunk_sql = (
        f"SELECT block_id || '|' || column_name || '|' || encode(sha256(data), 'hex') || '|' "
        f"|| octet_length(data) FROM {schema}.block_chunks ORDER BY block_id, column_name"
    )
    script = str(ROOT / "bench" / "postgres18" / "psql.sh")
    lines = []
    ok = True
    outputs = {}
    for label, sql in (("whole", whole_sql), ("chunks", chunk_sql)):
        cmd = ["bash", script, url, "-X", "-t", "-A", "-c", sql]
        proc = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, env=env)
        lines.append(f"$ {label}: {sql}")
        lines.append(proc.stdout.rstrip())
        if proc.returncode != 0:
            lines.append(f"stderr: {proc.stderr.strip()}")
            ok = False
            outputs[label] = None
            continue
        outputs[label] = proc.stdout
    checks = []
    if ok:
        expected_whole = {}
        expected_chunks = {}
        for dataset, ds in manifest["datasets"].items():
            for block in ds["blocks"]:
                expected_whole[block["block_id"]] = (
                    block["whole"]["sha256"],
                    int(block["whole"]["bytes"]),
                )
                for chunk in block["chunks"]:
                    expected_chunks[(block["block_id"], chunk["column_name"])] = (
                        chunk["sha256"],
                        int(chunk["bytes"]),
                    )
        got_whole = {}
        for line in outputs["whole"].splitlines():
            if not line.strip():
                continue
            bid, digest, size = line.strip().split("|")
            got_whole[bid] = (digest, int(size))
        got_chunks = {}
        for line in outputs["chunks"].splitlines():
            if not line.strip():
                continue
            bid, col, digest, size = line.strip().split("|")
            got_chunks[(bid, col)] = (digest, int(size))
        checks.append(
            {
                "name": "psql_sha256_whole_matches_manifest",
                "category": "crosscheck",
                "layout": "whole_block",
                "dataset": None,
                "query_class": None,
                "passed": got_whole == expected_whole and len(expected_whole) > 0,
                "required": True,
                "detail": f"rows={len(got_whole)}/{len(expected_whole)}",
            }
        )
        checks.append(
            {
                "name": "psql_sha256_chunks_matches_manifest",
                "category": "crosscheck",
                "layout": "column_chunks",
                "dataset": None,
                "query_class": None,
                "passed": got_chunks == expected_chunks and len(expected_chunks) > 0,
                "required": True,
                "detail": f"rows={len(got_chunks)}/{len(expected_chunks)}",
            }
        )
    else:
        for name, layout in (
            ("psql_sha256_whole_matches_manifest", "whole_block"),
            ("psql_sha256_chunks_matches_manifest", "column_chunks"),
        ):
            checks.append(
                {
                    "name": name,
                    "category": "crosscheck",
                    "layout": layout,
                    "dataset": None,
                    "query_class": None,
                    "passed": False,
                    "required": True,
                    "detail": "psql.sh cross-check failed",
                }
            )
    (raw_dir / "psql-crosscheck.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return {"checks": checks, "commands": [f"{script} {url} -X -t -A -c <sql>"]}


def run_memory_probes(args, schema: str, manifest: dict, manifest_path: Path, raw_dir: Path) -> dict:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(HERE) + (
        os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else ""
    )
    base_cmd = [
        sys.executable,
        "-m",
        "exp003.memprobe",
        "--manifest",
        str(manifest_path),
    ]
    proc = subprocess.run(
        base_cmd + ["--baseline"], cwd=ROOT, capture_output=True, text=True, env=env
    )
    if proc.returncode != 0:
        raise RuntimeError(f"baseline memory probe failed: {proc.stderr}")
    baseline = json.loads(proc.stdout.strip().splitlines()[-1])
    baseline_rss = int(baseline["rss_bytes"])
    write_jsonl(
        raw_dir / "memory.jsonl",
        {"run": "post_timing", "kind": "baseline", "rss_bytes": baseline_rss, "detail": baseline},
    )
    probes = {}
    for layout in ("whole_block", "column_chunks"):
        for dataset in sorted(manifest["datasets"]):
            for qclass in queries.QUERY_CLASSES:
                cmd = base_cmd + [
                    "--host", args.pg_host,
                    "--port", str(args.pg_port),
                    "--user", args.pg_user,
                    "--password", args.pg_password,
                    "--database", args.pg_database,
                    "--schema", schema,
                    "--layout", layout,
                    "--dataset", dataset,
                    "--query-class", qclass,
                ]
                proc = subprocess.run(
                    cmd, cwd=ROOT, capture_output=True, text=True, env=env
                )
                if proc.returncode != 0:
                    raise RuntimeError(
                        f"memory probe failed for {layout}/{dataset}/{qclass}: {proc.stderr}"
                    )
                probe = json.loads(proc.stdout.strip().splitlines()[-1])
                rss = int(probe["rss_bytes"])
                record = {
                    "run": "post_timing",
                    "kind": "variant",
                    "layout": layout,
                    "dataset": dataset,
                    "query_class": qclass,
                    "baseline_rss_bytes": baseline_rss,
                    "rss_bytes": rss,
                    "delta_rss_bytes": rss - baseline_rss,
                    "outcome": probe,
                }
                write_jsonl(raw_dir / "memory.jsonl", record)
                probes[f"{layout}/{dataset}/{qclass}"] = record
    return {"baseline_rss_bytes": baseline_rss, "probes": probes}


def write_query_plans(conn, schema: str, manifest: dict, raw_dir: Path) -> None:
    sections = []
    for layout in ("whole_block", "column_chunks"):
        for dataset in sorted(manifest["datasets"]):
            for qclass in queries.QUERY_CLASSES:
                columns = queries.columns_for(qclass)
                if layout == "whole_block":
                    sql = store.sql_whole_select(schema, dataset)
                else:
                    sql = store.sql_chunk_select(schema, dataset, columns)
                plan = store.explain(conn, sql)
                sections.append(
                    f"## layout={layout} dataset={dataset} query_class={qclass}\n"
                    f"SQL: {sql}\n{plan}\n"
                )
    (raw_dir / "query-plans.txt").write_text("\n".join(sections), encoding="utf-8")


def summarize_storage(loads: list[dict], manifest: dict) -> dict:
    layouts = {}
    for layout in ("whole_block", "column_chunks"):
        numeric_keys = (
            "total_bytes",
            "table_bytes",
            "heap_bytes",
            "toast_bytes",
            "index_bytes",
            "rows",
            "row_width_bytes",
        )
        summary = {}
        for key in numeric_keys:
            values = [
                float(rec["storage"][layout][key])
                for rec in loads
                if key in rec["storage"][layout]
            ]
            if values:
                summary[key] = statistics.median(values)
        summary["attstorage"] = loads[-1]["storage"][layout].get("attstorage")
        if layout == "column_chunks":
            for key in ("chunked_blocks_rows",):
                values = [rec["storage"][layout].get(key) for rec in loads if key in rec["storage"][layout]]
                if values:
                    summary[key] = statistics.median(values)
            summary["block_chunks"] = loads[-1]["storage"][layout].get("block_chunks")
            summary["chunked_blocks"] = loads[-1]["storage"][layout].get("chunked_blocks")
        layouts[layout] = summary
    manifest_stats = {}
    for key in ("total_bytes", "table_bytes", "heap_bytes", "toast_bytes", "index_bytes", "rows"):
        values = [
            float(rec["storage"]["manifest"][key])
            for rec in loads
            if key in rec["storage"].get("manifest", {})
        ]
        if values:
            manifest_stats[key] = statistics.median(values)
    whole_blocks = []
    chunk_entries = []
    for ds in manifest["datasets"].values():
        for block in ds["blocks"]:
            whole_blocks.append(int(block["whole"]["bytes"]))
            chunk_entries.extend(int(c["bytes"]) for c in block["chunks"])
    encoded = {
        "whole_blocks": len(whole_blocks),
        "whole_block_bytes": sum(whole_blocks),
        "chunks": len(chunk_entries),
        "column_chunks_bytes": sum(chunk_entries),
        "checksum_count_whole": len(whole_blocks),
        "checksum_count_chunks": len(chunk_entries),
        "chunk_count_per_block": len(manifest["datasets"][sorted(manifest["datasets"])[0]]["blocks"][0]["chunks"]),
        "chunk_bytes_over_whole_block_encoded_ratio": (
            sum(chunk_entries) / sum(whole_blocks) if sum(whole_blocks) else None
        ),
    }
    return {"whole_block": layouts["whole_block"], "column_chunks": layouts["column_chunks"], "manifest": manifest_stats, "encoded": encoded}


def build_summary(
    *,
    args,
    run_id: str,
    artifact_path: str,
    out_dir: Path,
    manifest: dict,
    fixture_build_seconds: float,
    config: dict,
    memory_summary: dict,
) -> dict:
    measures = read_jsonl(out_dir / "raw" / "measures.jsonl")
    checks = read_jsonl(out_dir / "raw" / "checks.jsonl")
    loads = read_jsonl(out_dir / "raw" / "loads.jsonl")
    memory = read_jsonl(out_dir / "raw" / "memory.jsonl")

    grouped: dict[tuple[str, str, str], list[dict]] = {}
    for rec in measures:
        key = (rec["layout"], rec["dataset"], rec["query_class"])
        grouped.setdefault(key, []).append(rec)
    variants = []
    for (layout, dataset, qclass), recs in sorted(grouped.items()):
        by_metric: dict[str, dict[int, list[float]]] = {}
        for metric in ("transport_ms", "parse_ms", "checksum_ms", "decode_ms", "total_ms"):
            per_run: dict[int, list[float]] = {}
            for rec in recs:
                value = rec[metric] if metric == "total_ms" else rec["phases_ms"][metric]
                per_run.setdefault(int(rec["run"]), []).append(float(value))
            by_metric[metric] = per_run
        summaries = {metric: stats.summarize_metric(per_run) for metric, per_run in by_metric.items()}
        bytes_values = sorted(int(r["bytes_fetched"]) for r in recs)
        wire_values = sorted(int(r["wire_bytes"]) for r in recs)
        variant = {
            "layout": layout,
            "dataset": dataset,
            "query_class": qclass,
            "columns": queries.columns_for(qclass),
            "runs": summaries["total_ms"]["runs"],
            "samples_per_run": summaries["total_ms"]["samples_per_run"],
            "bytes_fetched": int(statistics.median(bytes_values)),
            "bytes_fetched_min": bytes_values[0],
            "bytes_fetched_max": bytes_values[-1],
            "wire_bytes": int(statistics.median(wire_values)),
            "wire_bytes_min": wire_values[0],
            "wire_bytes_max": wire_values[-1],
            "checksum_count": sorted({int(r["checksum_count"]) for r in recs}),
            "blocks_read": sorted({int(r["blocks_read"]) for r in recs}),
            "chunks_read": sorted({int(r["chunks_read"]) for r in recs}),
            "decoded_rows": sorted({int(r["decoded_rows"]) for r in recs}),
            "variance_range_pct": summaries["total_ms"]["variance_range_pct"],
            "variance_gt_20_pct": summaries["total_ms"]["variance_gt_20_pct"],
        }
        variant.update(summaries)
        variants.append(variant)

    required_checks = [c for c in checks if c.get("required", True)]
    failed_required = [c for c in required_checks if not c.get("passed", False)]
    checks_summary = {
        "total": len(checks),
        "passed": sum(1 for c in checks if c.get("passed", False)),
        "failed": sum(1 for c in checks if not c.get("passed", False)),
        "required_total": len(required_checks),
        "required_failures": len(failed_required),
        "by_category": {},
    }
    for c in checks:
        cat = c.get("category", "unknown")
        entry = checks_summary["by_category"].setdefault(cat, {"total": 0, "passed": 0})
        entry["total"] += 1
        if c.get("passed", False):
            entry["passed"] += 1

    decision = stats.compute_decision(variants)
    fixture_summary = {
        "seed": fixture.SEED,
        "block_rows": manifest["fixture"]["block_rows"],
        "blocks_per_dataset": manifest["fixture"]["blocks_per_dataset"],
        "payload_classes": manifest["fixture"]["payload_classes"],
        "row_group_size": manifest["fixture"]["row_group_size"],
        "total_events": manifest["fixture"]["total_events"],
        "datasets": sorted(manifest["datasets"]),
        "schema_fingerprint_sha256": manifest["schema"]["fingerprint_sha256"],
        "pyarrow_version": manifest["fixture"]["pyarrow_version"],
        "fixture_build_seconds": fixture_build_seconds,
    }
    limitations = [
        "Synthetic deterministic fixture (seed 20261231); JSON payload templates compress well and absolute bytes/timings are not a production capacity guarantee (R-19).",
        "Single host and loopback TCP against a disposable PostgreSQL 18.7 container (shared_buffers=128MB); warm-cache only after one warmup per variant; connection setup excluded; no network/storage latency, cold cache or concurrency measurements; EXPLAIN BUFFERS plans record shared hit/read.",
        "Chunked layout stores each column as a valid single-column Parquet file (own footer/schema metadata/row groups), not raw Parquet column-chunk byte ranges; per-file overhead is included and may disadvantage chunking versus a single-file chunk-splitting format.",
        "PyArrow 24.0.0 Parquet writer/reader used, not the Rust parquet 60.3.0 FMT-002 codec; PyArrow schema fingerprint is SHA-256 of PyArrow schema serialization (not byte-equal to the Rust Arrow fingerprint); page checksum writer/reader support differs from the Rust 60.3.0 page-CRC writer limitation.",
        "No FMT-003 manifest or STO-002/STO-003/STO-004 store implementation; tables/SQL are experiment-only; custom minimal Python PostgreSQL v3 wire client over loopback is used because the host has no psql/libpq packages and docker exec psql startup (~60-80 ms) would dominate narrow queries; run 1 cross-checked server-side sha256 via psql.sh.",
        "STORAGE EXTERNAL avoids double TOAST compression; table/TOAST/index/manifest bytes are reported; WAL, compaction and rewrite amplification of chunked rows are not measured here (EXP-004 scope).",
        f"{args.runs} independent runs x {args.samples} samples per variant (one untimed warmup per variant); nearest-rank percentiles over n={args.runs * args.samples} pooled samples (p99 equals max below n=100); memory probes run post-timing in fresh subprocesses and measure peak RSS including Python/PyArrow baseline.",
        "Fixture is encoded once deterministically to a temp cache (hashes verified on every fresh-schema binary COPY load); each run reloads both layouts and drops its schema; temp directory and disposable container are removed after the run; no production data/secrets.",
        "The filtered aggregate is a client-side window filter/sum after fetching the required columns/blocks; no server-side aggregate or row-group pruning is applied beyond selecting needed chunk rows.",
    ]
    if failed_required:
        status = "failed"
    else:
        status = "complete"
    summary = {
        "experiment": "EXP-003",
        "run_id": run_id,
        "artifact_path": artifact_path,
        "generated_utc": utc_now(),
        "evidence_label": "Measured (this goal)",
        "status": status,
        "reproduce_command": config["reproduce_command"],
        "fixture_summary": fixture_summary,
        "storage": summarize_storage(loads, manifest),
        "variants": variants,
        "decision": decision,
        "checks": checks_summary,
        "memory": memory_summary,
        "memory_raw": memory,
        "loads_summary": {
            "runs": len(loads),
            "load_ms_median": (
                statistics.median([float(r["load_ms"]) for r in loads]) if loads else None
            ),
            "load_ms_min": min(float(r["load_ms"]) for r in loads) if loads else None,
            "load_ms_max": max(float(r["load_ms"]) for r in loads) if loads else None,
        },
        "limitations": limitations,
    }
    return summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="EXP-003 whole-block vs column chunks benchmark")
    parser.add_argument("--out-dir", default=None, help="Artifact directory (repo-relative)")
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--samples", type=int, default=11)
    parser.add_argument("--block-rows", type=int, default=100_000)
    parser.add_argument("--blocks-per-dataset", type=int, default=2)
    parser.add_argument("--row-group-size", type=int, default=65536)
    parser.add_argument("--payload-classes", default="reference,typical")
    parser.add_argument("--pg-container", default="oe-pg18-exp003")
    parser.add_argument("--pg-host", default="127.0.0.1")
    parser.add_argument("--pg-port", type=int, default=55455)
    parser.add_argument("--pg-user", default="openengage")
    parser.add_argument("--pg-password", default="oe_test_pass")
    parser.add_argument("--pg-database", default="postgres")
    args = parser.parse_args(argv)
    if args.runs < 1 or args.samples < 1:
        parser.error("--runs and --samples must be >=1")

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
        artifact_path = f"benchmarks/results/EXP-003/{run_id}"
        out_dir = ROOT / artifact_path
    if out_dir.exists() and any(out_dir.iterdir()):
        print(f"error: artifact directory not empty: {out_dir}", file=sys.stderr)
        return 2
    out_dir.mkdir(parents=True, exist_ok=True)
    raw_dir = out_dir / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)

    label = docker_inspect_label(args.pg_container)
    if label != LABEL_VALUE:
        print(
            f"error: container {args.pg_container} label {LABEL_KEY}={label!r} "
            f"(expected {LABEL_VALUE!r}); refusing to run",
            file=sys.stderr,
        )
        return 2

    payload_classes = tuple(p.strip() for p in args.payload_classes.split(",") if p.strip())
    for name in payload_classes:
        if name not in fixture.DISTRIBUTIONS:
            print(f"error: unknown payload class {name!r}", file=sys.stderr)
            return 2
    config = codec.ParquetConfig(row_group_size=args.row_group_size)
    reproduce_command = (
        'cd "$(git rev-parse --show-toplevel)" && python3 experiments/EXP-003/run.py '
        f"--out-dir {artifact_path} --runs {args.runs} --samples {args.samples} "
        f"--block-rows {args.block_rows} --blocks-per-dataset {args.blocks_per_dataset} "
        f"--row-group-size {args.row_group_size} --payload-classes {','.join(payload_classes)} "
        f"--pg-container {args.pg_container} --pg-port {args.pg_port}"
    )
    unit_test_cmd = (
        f"EXP003_PG_CONTAINER={args.pg_container} EXP003_PG_PORT={args.pg_port} "
        "python3 -W error::ResourceWarning -m unittest discover -s experiments/EXP-003/tests -v"
    )
    test_env = os.environ.copy()
    test_env["EXP003_PG_CONTAINER"] = args.pg_container
    test_env["EXP003_PG_PORT"] = str(args.pg_port)
    test_proc = subprocess.run(
        [
            sys.executable,
            "-W",
            "error::ResourceWarning",
            "-m",
            "unittest",
            "discover",
            "-s",
            "experiments/EXP-003/tests",
            "-v",
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        env=test_env,
    )
    (raw_dir / "unit-tests.log").write_text(
        f"$ {unit_test_cmd}\n{test_proc.stdout}{test_proc.stderr}"
        + f"\nexit_code={test_proc.returncode}\n",
        encoding="utf-8",
    )
    if test_proc.returncode != 0:
        print((raw_dir / "unit-tests.log").read_text(encoding="utf-8"), file=sys.stderr)
        return 1

    pg_facts = collect_pg_facts(
        args.pg_host, args.pg_port, args.pg_user, args.pg_password, args.pg_database
    )
    combined_hash, per_file = harness_hashes()
    env_lines = [
        f"time_utc: {utc_now()}",
        f"hostname: {socket.gethostname()}",
        f"platform: {platform.platform()}",
        f"machine: {platform.machine()}",
        f"python: {sys.version.replace(os.linesep, ' ')}",
        f"python_executable: {sys.executable}",
        f"pyarrow: {pa.__version__}",
        f"numpy: {np.__version__}",
        f"git: {json.dumps(git_facts(), sort_keys=True)}",
        f"docker_containers: {json.dumps(docker_containers())}",
        f"pg_version: {pg_facts['version']}",
        f"pg_settings: {json.dumps(pg_facts['settings'], sort_keys=True)}",
        f"harness_combined_sha256: {combined_hash}",
        "harness_source_sha256:",
    ]
    env_lines += [f"  {path}: {digest}" for path, digest in sorted(per_file.items())]
    (out_dir / "environment.txt").write_text("\n".join(env_lines) + "\n", encoding="utf-8")

    temp_dir = Path(tempfile.mkdtemp(prefix="exp003-"))
    try:
        build_start = time.perf_counter()
        built = build.build_fixture(
            temp_dir,
            payload_classes=payload_classes,
            block_rows=args.block_rows,
            blocks_per_dataset=args.blocks_per_dataset,
            config=config,
        )
        fixture_build_seconds = time.perf_counter() - build_start
        manifest = built["manifest"]
        whole_paths = built["whole_paths"]
        chunk_paths = built["chunk_paths"]
        manifest_path = out_dir / "fixture-manifest.json"
        manifest_path.write_text(
            json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
        config_doc = {
            "experiment": "EXP-003",
            "run_id": run_id,
            "evidence_label": "Measured (this goal)",
            "args": vars(args),
            "fixture": {
                "payload_classes": list(payload_classes),
                "block_rows": args.block_rows,
                "blocks_per_dataset": args.blocks_per_dataset,
                "row_group_size": args.row_group_size,
                "parquet_config": {
                    "zstd_level": config.zstd_level,
                    "row_group_size": config.row_group_size,
                    "compression": config.compression,
                    "use_dictionary": config.use_dictionary,
                    "write_statistics": config.write_statistics,
                    "write_page_checksum": config.write_page_checksum,
                    "dictionary_pagesize_limit": config.dictionary_pagesize_limit,
                },
                "seed": fixture.SEED,
                "fixture_build_seconds": fixture_build_seconds,
                "fixture_cache_note": (
                    "Fixture encoded once deterministically to a temp dir; each run verifies "
                    "file sizes/SHA-256 and reloads both layouts into a fresh PG schema."
                ),
            },
            "query_classes": {
                qclass: {"columns": queries.columns_for(qclass)}
                for qclass in queries.QUERY_CLASSES
            },
            "measurement": {
                "runs": args.runs,
                "samples_per_run": args.samples,
                "layout_order": "alternated per run (run 1 whole then chunks; run 2 chunks then whole)",
                "warmup_per_variant": 1,
                "cache_state": "warm after one untimed warmup call per variant; shared_buffers=128MB; fresh connection per run, no pool",
                "noise_mitigations": [
                    "one untimed warmup per variant before timed samples",
                    "fresh schema and reloaded fixture per run",
                    "layout order alternated across runs",
                    f"{args.samples} timed samples per run to stabilize per-run medians against transient host/co-tenant noise",
                    "query-plan and peak-RSS diagnostics run only after all timed runs in a separate schema, not before run 1 timing",
                ],
                "phases_ms": [
                    "transport_ms (PG wire COPY OUT receive)",
                    "parse_ms (binary COPY stream parse)",
                    "checksum_ms (external manifest SHA-256 verification)",
                    "decode_ms (Parquet decode/projection plus aggregate for aggregate query)",
                ],
                "percentiles": "nearest-rank; diagnostic p95/p99 coarse at n=samples*runs",
                "decision_rule": stats.THRESHOLDS,
                "decision_rule_text": (
                    "keep whole-block BYTEA unless for ALL datasets and BOTH narrow query "
                    "classes (narrow_projection, narrow_filtered_aggregate) chunked narrow "
                    "p50 is >=20% lower (whole/chunked >=1.25) AND (narrow p50 latency "
                    "whole/chunked >2x OR narrow transfer ratio >4x), while format/compaction "
                    "complexity is acceptable"
                ),
            },
            "storage": {
                "data_storage": "EXTERNAL (ALTER TABLE ... ALTER COLUMN data SET STORAGE EXTERNAL)",
                "whole_block_table": "event_blocks(block_id, dataset, block_index, row_count, data BYTEA, sha256)",
                "chunk_tables": "chunked_blocks + block_chunks(block_id, column_name, column_ordinal, row_count, data BYTEA, sha256)",
                "manifest_table": "block_manifest(... metadata JSONB)",
            },
            "wire_client": {
                "implementation": "experiments/EXP-003/exp003/pgwire.py minimal PostgreSQL v3 protocol (stdlib only)",
                "rationale": (
                    "Host has no psql/libpq Python packages; docker exec psql startup (~60-80 ms) "
                    "would dominate narrow query timings. Loopback TCP binary COPY (FORMAT binary) "
                    "is used; run 1 also cross-checks loaded data server-side with psql.sh sha256."
                ),
            },
            "unit_test_command": unit_test_cmd,
            "reproduce_command": reproduce_command,
            "harness_combined_sha256": combined_hash,
            "harness_source_sha256": per_file,
            "pg_version": pg_facts["version"],
            "pg_settings": pg_facts["settings"],
        }
        (out_dir / "config.json").write_text(
            json.dumps(config_doc, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )

        commands_log = [
            reproduce_command,
            unit_test_cmd,
            "psql cross-check via bench/postgres18/psql.sh (run 1, schema-qualified sha256 queries)",
        ]
        memory_summary = {"baseline_rss_bytes": None, "probes": {}}
        run_token = uuid.uuid4().hex[:6]
        for run in range(1, args.runs + 1):
            schema = f"exp003_r{run}_{run_token}"
            conn = PgConnection(
                host=args.pg_host,
                port=args.pg_port,
                user=args.pg_user,
                password=args.pg_password,
                database=args.pg_database,
            ).connect()
            try:
                store.create_schema(conn, schema)
                load_start = time.perf_counter()
                load_stats = store.load_fixture(
                    conn, schema, manifest, whole_paths, chunk_paths
                )
                load_ms = (time.perf_counter() - load_start) * 1000.0
                storage = store.storage_stats(conn, schema)
                write_jsonl(
                    raw_dir / "loads.jsonl",
                    {
                        "run": run,
                        "schema": schema,
                        "load_ms": load_ms,
                        "load": load_stats,
                        "storage": storage,
                    },
                )
                run_checks = verify.run_correctness_checks(conn, schema, manifest)
                if run == 1:
                    xc = psql_crosscheck(args, schema, manifest, raw_dir)
                    commands_log.extend(xc["commands"])
                    run_checks.extend(xc["checks"])
                for check in run_checks:
                    check = dict(check)
                    check["run"] = run
                    write_jsonl(raw_dir / "checks.jsonl", check)
                failed = [
                    c for c in run_checks if c.get("required", True) and not c.get("passed", False)
                ]
                if failed:
                    raise RuntimeError(
                        f"run {run} correctness failures: "
                        + ", ".join(c["name"] for c in failed)
                    )
                layout_order = (
                    ("whole_block", "column_chunks")
                    if run % 2 == 1
                    else ("column_chunks", "whole_block")
                )
                for layout in layout_order:
                    for dataset in sorted(manifest["datasets"]):
                        for qclass in queries.QUERY_CLASSES:
                            warm = measure.run_query(
                                conn, schema, layout, dataset, qclass, manifest
                            )
                            del warm
                            for sample in range(1, args.samples + 1):
                                outcome = measure.run_query(
                                    conn, schema, layout, dataset, qclass, manifest
                                )
                                write_jsonl(
                                    raw_dir / "measures.jsonl",
                                    {
                                        "run": run,
                                        "sample": sample,
                                        "layout": layout,
                                        "dataset": dataset,
                                        "query_class": qclass,
                                        "columns": queries.columns_for(qclass),
                                        "phases_ms": outcome.phases_ms,
                                        "total_ms": outcome.total_ms,
                                        "bytes_fetched": outcome.bytes_fetched,
                                        "wire_bytes": outcome.wire_bytes,
                                        "checksum_count": outcome.checksum_count,
                                        "blocks_read": outcome.blocks_read,
                                        "chunks_read": outcome.chunks_read,
                                        "decoded_rows": outcome.decoded_rows,
                                    },
                                )
                                del outcome
                print(
                    f"[run {run}/{args.runs}] loaded={load_ms:.1f}ms checks={len(run_checks)} "
                    f"samples={len(layout_order) * len(manifest['datasets']) * len(queries.QUERY_CLASSES) * args.samples}",
                    flush=True,
                )
            finally:
                try:
                    store.drop_schema(conn, schema)
                finally:
                    conn.close()
        diag_schema = f"exp003_diag_{run_token}"
        diag_conn = PgConnection(
            host=args.pg_host,
            port=args.pg_port,
            user=args.pg_user,
            password=args.pg_password,
            database=args.pg_database,
        ).connect()
        try:
            store.create_schema(diag_conn, diag_schema)
            store.load_fixture(diag_conn, diag_schema, manifest, whole_paths, chunk_paths)
            write_query_plans(diag_conn, diag_schema, manifest, raw_dir)
            memory_summary = run_memory_probes(
                args, diag_schema, manifest, manifest_path, raw_dir
            )
        finally:
            try:
                store.drop_schema(diag_conn, diag_schema)
            finally:
                diag_conn.close()
        (raw_dir / "commands.log").write_text("\n".join(commands_log) + "\n", encoding="utf-8")
        summary = build_summary(
            args=args,
            run_id=run_id,
            artifact_path=artifact_path,
            out_dir=out_dir,
            manifest=manifest,
            fixture_build_seconds=fixture_build_seconds,
            config=config_doc,
            memory_summary=memory_summary,
        )
        (out_dir / "summary.json").write_text(
            json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
        (out_dir / "summary.md").write_text(report.render_summary_md(summary), encoding="utf-8")
        (out_dir / "README.md").write_text(report.render_readme(summary), encoding="utf-8")
        report.write_sha256sums(out_dir)
        errors = report.verify_sha256sums(out_dir)
        if errors:
            print("error: SHA256SUMS verification failed: " + "; ".join(errors), file=sys.stderr)
            return 1
        print(f"artifact: {artifact_path}")
        print(f"recommendation: {summary['decision']['recommendation']}")
        print(
            "checks: "
            f"{summary['checks']['passed']}/{summary['checks']['total']} passed; "
            f"required_failures={summary['checks']['required_failures']}"
        )
        return 0 if summary["status"] == "complete" else 1
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
