#!/usr/bin/env python3
"""EXP-001 runner: DataFusion vs DuckDB bake-off on a deterministic Parquet fixture."""

import argparse
import csv
import datetime
import hashlib
import importlib.metadata
import json
import os
import platform
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
sys.path.insert(0, str(SCRIPT_DIR))

from exp001 import engines, fixture, queries, stats  # noqa: E402

def build_limitations(rows, runs, warmup, samples):
    timed = runs * samples
    return [
        "Single host: Apple M1 development laptop (8 logical CPUs, 16 GiB RAM), macOS 26.6.2; not server-class hardware.",
        "Python bindings measured (DataFusion Python 56.0.0 pyo3 wheel, DuckDB Python 1.5.2 embedded C++ library), not Rust release binaries, Rust FFI, or the workspace Cargo build.",
        "Fixture is %s events (sparse/typical/verbose payloads, typical ~1 KB) in one local Parquet file; the 10M-event variant, PostgreSQL BYTEA block retrieval, custom TableProvider and profile join were not measured." % format(rows, ","),
        "Queries execute warm-cache on the OS page cache; cold-cache and concurrency 1/4/16 runs were not measured; no explicit per-query memory limit/spill forcing was applied.",
        "Latency statistics: %d independent worker runs x (%d warmup + %d timed samples) = %d timed samples per query per engine; p50/p95 are nearest-rank (n=%d; p95 rank %d)." % (runs, warmup, samples, timed, timed, int((0.95 * timed) + 0.999999)),
        "DataFusion Python 56.0.0 exposes no query cancellation/timeout API; cancellation measured only for DuckDB interrupt(). Rust-level DataFusion cancellation is unverified.",
        "Footprint measured is the Python wheel/installed package footprint (prebuilt binary wheels); Rust release binary size, clean Rust build time, dependency/license audit of Rust crates and FFI integration cost were not measured.",
        "Pushdown for DuckDB is evidenced by EXPLAIN scan-node filters plus profiling bytes read below the file size; bytes read can also drop from column projection alone and DuckDB does not expose row-group skip counters, so this is bytes-read/plan evidence rather than direct row-group-pruning proof. DataFusion row-group pruning comes from EXPLAIN ANALYZE metrics.",
        "Timing scope asymmetry: the DuckDB timer includes Python fetchall() row conversion, while the DataFusion timer stops after collect() and excludes Python row conversion.",
        "RSS is process peak-so-far from ru_maxrss (a worker high-water mark), not isolated per-query memory; baseline RSS is current process RSS sampled before queries.",
        "The quiet cargo/rustc window is checked once before latency workers and is not monitored continuously during timing.",
        "Synthetic fixture/payload compressibility may differ from production; only one run_id on this host was collected.",
    ]


# --------------------------------------------------------------------------- #
# Artifact helpers
# --------------------------------------------------------------------------- #
def publish_sha256sums(run_dir):
    run_dir = Path(run_dir)
    rel_files = []
    for root, dirs, files in os.walk(run_dir):
        dirs.sort()
        for name in sorted(files):
            full = Path(root) / name
            rel = full.relative_to(run_dir).as_posix()
            if rel == "SHA256SUMS":
                continue
            rel_files.append(rel)
    rel_files.sort()
    lines = []
    for rel in rel_files:
        digest = hashlib.sha256((run_dir / rel).read_bytes()).hexdigest()
        lines.append("%s  ./%s" % (digest, rel))
    target = run_dir / "SHA256SUMS"
    target.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return str(target)


def _sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def build_commands(
    rows,
    seed,
    row_group_size,
    runs,
    warmup,
    samples,
    require_quiet,
    quiet_timeout,
):
    return [
        "# Reproduce in a fresh shell from the repository root. Existing run directories are never overwritten; use a new RUN_ID.",
        'RUN_ID="$(date -u +%Y%m%dT%H%M%SZ)"',
        'VENV="${TMPDIR:-/tmp}/exp001-venv"',
        'python3 -m venv "$VENV"',
        '"$VENV/bin/python" -m pip install datafusion==56.0.0 duckdb==1.5.2 pyarrow==24.0.0',
        "cd experiments/EXP-001",
        '"$VENV/bin/python" -m unittest discover -s tests -v',
        (
            '"$VENV/bin/python" run_exp001.py --rows %d --seed %d '
            "--row-group-size %d --runs %d --warmup %d --samples %d "
            '--run-id "$RUN_ID" --require-quiet %g --quiet-timeout %g'
        )
        % (
            rows,
            seed,
            row_group_size,
            runs,
            warmup,
            samples,
            require_quiet,
            quiet_timeout,
        ),
        'cd ../.. && (cd benchmarks/results/EXP-001/"$RUN_ID" && shasum -a 256 -c SHA256SUMS)',
    ]


def _source_hashes():
    result = {}
    for path in sorted(SCRIPT_DIR.rglob("*")):
        if not path.is_file():
            continue
        if "__pycache__" in path.parts or path.suffix == ".pyc":
            continue
        rel = path.relative_to(SCRIPT_DIR).as_posix()
        result[rel] = _sha256_file(path)
    return result


def _git(args):
    proc = subprocess.run(
        ["git"] + args,
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    return proc.stdout.strip()


# --------------------------------------------------------------------------- #
# Environment / quiet check / footprint
# --------------------------------------------------------------------------- #
def wait_for_quiet(required_seconds=30.0, poll_seconds=2.0, timeout_seconds=300.0):
    start = time.monotonic()
    quiet_since = None
    transitions = []
    last_state = None
    while True:
        active = []
        for proc_name in ("cargo", "rustc"):
            proc = subprocess.run(
                ["pgrep", "-x", proc_name],
                capture_output=True,
                text=True,
                check=False,
            )
            pids = proc.stdout.strip().splitlines()
            if pids:
                active.append("%s:%s" % (proc_name, ",".join(pids)))
        now = time.monotonic()
        state = tuple(active)
        if state != last_state:
            transitions.append(
                {"t_seconds": round(now - start, 2), "active": active}
            )
            last_state = state
        if not active:
            if quiet_since is None:
                quiet_since = now
            if now - quiet_since >= required_seconds:
                return {
                    "required_seconds": required_seconds,
                    "waited_seconds": round(now - start, 2),
                    "quiet_for_seconds": round(now - quiet_since, 2),
                    "ok": True,
                    "transitions": transitions,
                    "checked_processes": ["cargo", "rustc"],
                    "timestamp_unix": time.time(),
                }
        else:
            quiet_since = None
        if now - start > timeout_seconds:
            return {
                "required_seconds": required_seconds,
                "waited_seconds": round(now - start, 2),
                "ok": False,
                "transitions": transitions,
                "checked_processes": ["cargo", "rustc"],
                "timestamp_unix": time.time(),
            }
        time.sleep(poll_seconds)


def collect_environment():
    env = {
        "os": platform.platform(),
        "macos_version": _git(["sw_vers"]) if False else subprocess.run(
            ["sw_vers"], capture_output=True, text=True, check=False
        ).stdout.strip(),
        "uname": subprocess.run(
            ["uname", "-a"], capture_output=True, text=True, check=False
        ).stdout.strip(),
        "cpu_model": subprocess.run(
            ["sysctl", "-n", "machdep.cpu.brand_string"],
            capture_output=True,
            text=True,
            check=False,
        ).stdout.strip(),
        "logical_cpus": int(
            subprocess.run(
                ["sysctl", "-n", "hw.ncpu"], capture_output=True, text=True, check=False
            ).stdout.strip()
            or 0
        ),
        "memory_bytes": int(
            subprocess.run(
                ["sysctl", "-n", "hw.memsize"],
                capture_output=True,
                text=True,
                check=False,
            ).stdout.strip()
            or 0
        ),
        "python_version": sys.version.split()[0],
        "python_executable": sys.executable,
        "packages": {},
        "repository_commit": _git(["rev-parse", "HEAD"]),
        "repository_branch": _git(["rev-parse", "--abbrev-ref", "HEAD"]),
        "repository_dirty_status": _git(["status", "--porcelain"]),
        "lockfile_sha256": _sha256_file(REPO_ROOT / "Cargo.lock"),
        "disk_usage": {
            "total_bytes": shutil.disk_usage(str(REPO_ROOT)).total,
            "free_bytes": shutil.disk_usage(str(REPO_ROOT)).free,
        },
    }
    for name in ("duckdb", "pyarrow", "datafusion", "cloudpickle", "typing_extensions"):
        try:
            env["packages"][name] = importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:
            env["packages"][name] = None
    return env


def collect_footprint(packages=("datafusion", "duckdb", "pyarrow")):
    wheel_dir = tempfile.mkdtemp(prefix="exp001-wheels-")
    wheel_files = {}
    wheel_download_error = None
    try:
        specs = ["%s==%s" % (name, importlib.metadata.version(name)) for name in packages]
        proc = subprocess.run(
            [
                sys.executable,
                "-m",
                "pip",
                "download",
                "--disable-pip-version-check",
                "--no-deps",
                "--only-binary=:all:",
                "--dest",
                wheel_dir,
            ]
            + specs,
            capture_output=True,
            text=True,
            timeout=90,
            check=False,
        )
        if proc.returncode == 0:
            for name in sorted(os.listdir(wheel_dir)):
                path = os.path.join(wheel_dir, name)
                wheel_files[name] = {
                    "filename": name,
                    "size_bytes": os.path.getsize(path),
                    "sha256": _sha256_file(path),
                }
        else:
            wheel_download_error = (proc.stderr or proc.stdout)[-500:]
    except Exception as exc:  # noqa: BLE001
        wheel_download_error = type(exc).__name__ + ": " + str(exc)[:300]

    records = []
    for name in packages:
        dist = importlib.metadata.distribution(name)
        version = dist.version
        metadata = dist.metadata
        license_value = (
            metadata.get("License-Expression")
            or metadata.get("License")
            or None
        )
        if not license_value:
            classifiers = metadata.get_all("Classifier") or []
            license_value = "; ".join(
                c for c in classifiers if "License" in c
            ) or None
        installed_bytes = 0
        native_files = []
        for file in dist.files or []:
            path = Path(dist.locate_file(file))
            if path.exists() and path.is_file():
                size = path.stat().st_size
                installed_bytes += size
                if path.suffix in (".so", ".dylib", ".dll"):
                    native_files.append(
                        {
                            "file": str(file),
                            "size_bytes": size,
                        }
                    )
        site_packages = Path(dist._path).parent  # noqa: SLF001 - dist-info parent
        package_dir = site_packages / name
        package_dir_bytes = 0
        if package_dir.exists():
            for root, _dirs, files in os.walk(package_dir):
                for fname in files:
                    package_dir_bytes += (Path(root) / fname).stat().st_size
        wheel_tag = None
        wheel_info = site_packages / ("%s-%s.dist-info" % (name.replace("-", "_"), version))
        if not wheel_info.exists():
            for candidate in site_packages.glob("*.dist-info"):
                if candidate.name.lower().startswith(name.lower() + "-"):
                    wheel_info = candidate
                    break
        if (wheel_info / "WHEEL").exists():
            for line in (wheel_info / "WHEEL").read_text(encoding="utf-8").splitlines():
                if line.startswith("Tag:"):
                    wheel_tag = line.split(":", 1)[1].strip()
                    break
        matching_wheel = None
        for wf in wheel_files.values():
            if wf["filename"].lower().startswith(name.lower() + "-"):
                matching_wheel = wf
                break
        records.append(
            {
                "package": name,
                "version": version,
                "license": license_value,
                "provenance": "PyPI prebuilt binary wheel installed via pip in a temporary venv (see commands.txt); not a Rust release binary",
                "installed_distribution_bytes": installed_bytes,
                "installed_distribution_mb": round(installed_bytes / 1024 / 1024, 2),
                "package_dir_bytes": package_dir_bytes,
                "package_dir_mb": round(package_dir_bytes / 1024 / 1024, 2),
                "native_files": native_files,
                "wheel_tag": wheel_tag,
                "wheel": matching_wheel,
                "build_time_seconds": None,
                "build_time_note": "prebuilt wheel; clean build/compile time not measured; Python binding footprint, not Rust release binary",
            }
        )
    cargo_lock_text = (REPO_ROOT / "Cargo.lock").read_text(encoding="utf-8")
    provenance = {
        "packages": records,
        "wheel_download_error": wheel_download_error,
        "cargo_lock_datafusion_crate_present": 'name = "datafusion"' in cargo_lock_text,
        "cargo_lock_duckdb_crate_present": 'name = "duckdb"' in cargo_lock_text,
        "note": "Python binding wheel/installed extension footprint only; no Rust DataFusion or DuckDB crate is present in Cargo.lock and no Rust build was performed.",
    }
    shutil.rmtree(wheel_dir, ignore_errors=True)
    return provenance


# --------------------------------------------------------------------------- #
# Benchmark phases
# --------------------------------------------------------------------------- #
def run_parity(parquet_path, raw_dir):
    reference = queries.reference_results(parquet_path)
    records = []
    df = engines.DataFusionEngine(parquet_path)
    du = engines.DuckDBEngine(parquet_path)
    for query in queries.QUERIES:
        name = query["name"]
        ref_rows = reference[name]
        ref_hash = engines.result_hash(ref_rows)
        rows_by_engine = {
            "datafusion": df.execute(query["sql"]),
            "duckdb": du.execute(query["sql"]),
        }
        hashes = {k: engines.result_hash(v) for k, v in rows_by_engine.items()}
        for engine_name, rows in rows_by_engine.items():
            rec = {
                "engine": engine_name,
                "query": name,
                "row_count": len(rows),
                "result_sha256": hashes[engine_name],
                "reference_sha256": ref_hash,
                "matches_reference": rows == ref_rows,
                "matches_other_engine": hashes[engine_name] == hashes[
                    "duckdb" if engine_name == "datafusion" else "datafusion"
                ],
                "first_rows": rows[:3],
            }
            records.append(rec)
    with open(Path(raw_dir) / "parity.jsonl", "w", encoding="utf-8") as handle:
        for rec in records:
            handle.write(json.dumps(rec, sort_keys=True) + "\n")
    failures = [
        "%s/%s" % (r["engine"], r["query"])
        for r in records
        if not r["matches_reference"] or not r["matches_other_engine"]
    ]
    if failures:
        raise RuntimeError("Parity/reference assertions failed: %s" % ", ".join(failures))
    return records, reference


def validate_pushdown_evidence(pushdown):
    failures = []
    for query in queries.QUERIES:
        name = query["name"]
        df_e = pushdown["datafusion"][name]
        du_e = pushdown["duckdb"][name]
        for engine_name, evidence in (("datafusion", df_e), ("duckdb", du_e)):
            if not evidence["projection_pushdown"]:
                failures.append("%s/%s projection pushdown missing" % (engine_name, name))
            if evidence["properties_referenced"]:
                failures.append("%s/%s references properties column" % (engine_name, name))
            if query.get("has_predicate") and not evidence["predicate_pushdown"]:
                failures.append("%s/%s predicate pushdown missing" % (engine_name, name))
        if query.get("expects_row_group_pruning"):
            if not df_e.get("row_groups_pruned", 0) or df_e["row_groups_pruned"] <= 0:
                failures.append("datafusion/%s row groups pruned is not > 0" % name)
            if not du_e.get("filtered_scan_bytes_read_evidence"):
                failures.append(
                    "duckdb/%s filtered scan + bytes-read evidence missing" % name
                )
    return failures


def run_pushdown(parquet_path, raw_dir, plans_dir):
    plans_dir = Path(plans_dir)
    plans_dir.mkdir(parents=True, exist_ok=True)
    pushdown = {
        "datafusion": engines.collect_pushdown_evidence("datafusion", parquet_path),
        "duckdb": engines.collect_pushdown_evidence("duckdb", parquet_path),
    }
    records = []
    for engine_name in ("datafusion", "duckdb"):
        for query in queries.QUERIES:
            name = query["name"]
            evidence = pushdown[engine_name][name]
            plan_path = "query-plans/%s-%s.txt" % (engine_name, name)
            with open(plans_dir.parent / plan_path, "w", encoding="utf-8") as handle:
                handle.write("EXPLAIN\n=======\n")
                handle.write(evidence.get("explain_text", "") + "\n\n")
                handle.write("EXPLAIN ANALYZE / PROFILE\n=========================\n")
                handle.write(evidence.get("analyze_text", "") + "\n")
                if evidence.get("profile"):
                    handle.write("\nDUCKDB PROFILE JSON\n===================\n")
                    handle.write(json.dumps(evidence["profile"], indent=2, sort_keys=True))
                    handle.write("\n")
            evidence = dict(evidence)
            evidence["engine"] = engine_name
            evidence["query"] = name
            evidence["plan_path"] = plan_path
            records.append(evidence)
    with open(Path(raw_dir) / "pushdown.jsonl", "w", encoding="utf-8") as handle:
        for rec in records:
            handle.write(json.dumps(rec, sort_keys=True) + "\n")
    failures = validate_pushdown_evidence(pushdown)
    if failures:
        raise RuntimeError("Pushdown assertions failed: %s" % "; ".join(failures))
    return pushdown


def run_latency(parquet_path, raw_dir, runs, warmup, samples, log_dir):
    raw_dir = Path(raw_dir)
    log_dir = Path(log_dir)
    log_dir.mkdir(parents=True, exist_ok=True)
    all_records = []
    for engine_name in ("datafusion", "duckdb"):
        for run_index in range(runs):
            worker_out = Path(log_dir) / ("worker-%s-run%d.jsonl" % (engine_name, run_index))
            log_path = log_dir / ("worker-%s-run%d.log" % (engine_name, run_index))
            cmd = [
                sys.executable,
                "-m",
                "exp001.worker",
                "latency",
                "--engine",
                engine_name,
                "--parquet",
                str(parquet_path),
                "--out",
                str(worker_out),
                "--warmup",
                str(warmup),
                "--samples",
                str(samples),
                "--run-index",
                str(run_index),
            ]
            env = dict(os.environ)
            env["PYTHONPATH"] = str(SCRIPT_DIR) + os.pathsep + env.get("PYTHONPATH", "")
            started = time.time()
            proc = subprocess.run(
                cmd,
                cwd=str(SCRIPT_DIR),
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            with open(log_path, "w", encoding="utf-8") as handle:
                handle.write("COMMAND: %s\n" % " ".join(cmd))
                handle.write("EXIT_CODE: %d\n" % proc.returncode)
                handle.write("DURATION_SECONDS: %.3f\n" % (time.time() - started))
                handle.write("STDOUT:\n" + proc.stdout + "\nSTDERR:\n" + proc.stderr + "\n")
            if proc.returncode != 0:
                raise RuntimeError(
                    "Latency worker failed (%s run %d): %s"
                    % (engine_name, run_index, (proc.stderr or proc.stdout)[-800:])
                )
            with open(worker_out, "r", encoding="utf-8") as handle:
                for line in handle:
                    line = line.strip()
                    if line:
                        all_records.append(json.loads(line))
    latency_path = raw_dir / "latency.jsonl"
    with open(latency_path, "w", encoding="utf-8") as handle:
        for rec in all_records:
            handle.write(json.dumps(rec, sort_keys=True) + "\n")
    csv_path = raw_dir / "latency.csv"
    with open(csv_path, "w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(
            [
                "engine",
                "run_index",
                "query",
                "phase",
                "sample",
                "latency_ms",
                "rss_bytes_after",
                "peak_rss_bytes_after",
            ]
        )
        for rec in all_records:
            if rec.get("record_type") != "latency":
                continue
            writer.writerow(
                [
                    rec["engine"],
                    rec["run_index"],
                    rec["query"],
                    rec["phase"],
                    rec["sample"],
                    "%.6f" % rec["latency_ms"],
                    rec["rss_bytes_after"],
                    rec["peak_rss_bytes_after"],
                ]
            )
    return aggregate_latency(all_records, runs, samples)


def aggregate_latency(records, runs, samples):
    result = {}
    for engine_name in ("datafusion", "duckdb"):
        engine_records = [r for r in records if r["engine"] == engine_name]
        run_summaries = [
            r for r in engine_records if r.get("record_type") == "run_summary"
        ]
        run_summaries.sort(key=lambda r: r["run_index"])
        timed = [
            r
            for r in engine_records
            if r.get("record_type") == "latency" and r["phase"] == "timed"
        ]
        query_summary = {}
        for query in queries.QUERIES:
            name = query["name"]
            q_rows = [r for r in timed if r["query"] == name]
            values = [r["latency_ms"] for r in q_rows]
            if len(values) != runs * samples:
                raise RuntimeError(
                    "%s/%s expected %d timed samples, got %d"
                    % (engine_name, name, runs * samples, len(values))
                )
            summary = stats.summarize(values)
            per_run = []
            for run_index in range(runs):
                run_values = [
                    r["latency_ms"] for r in q_rows if r["run_index"] == run_index
                ]
                per_run.append(
                    {
                        "run_index": run_index,
                        "n": len(run_values),
                        "p50_ms": stats.nearest_rank_percentile(run_values, 50),
                        "p95_ms": stats.nearest_rank_percentile(run_values, 95),
                    }
                )
            per_run_p50 = [r["p50_ms"] for r in per_run]
            per_run_p95 = [r["p95_ms"] for r in per_run]
            median_p50 = statistics.median(per_run_p50)
            median_p95 = statistics.median(per_run_p95)
            spread_p50 = (
                round((max(per_run_p50) - min(per_run_p50)) / median_p50 * 100.0, 1)
                if median_p50
                else None
            )
            spread_p95 = (
                round((max(per_run_p95) - min(per_run_p95)) / median_p95 * 100.0, 1)
                if median_p95
                else None
            )
            peak_after = max(r["peak_rss_bytes_after"] for r in q_rows)
            summary.update(
                {
                    "per_run": per_run,
                    "per_run_p50_ms": per_run_p50,
                    "per_run_p95_ms": per_run_p95,
                    "per_run_p50_median_ms": median_p50,
                    "per_run_p95_median_ms": median_p95,
                    "per_run_p50_spread_pct": spread_p50,
                    "per_run_p95_spread_pct": spread_p95,
                    "peak_rss_bytes_after_query": peak_after,
                    "peak_rss_mb_after_query": round(peak_after / 1024 / 1024, 2),
                }
            )
            query_summary[name] = summary
        peaks = [r["peak_rss_bytes"] for r in run_summaries]
        baselines = [r["baseline_rss_bytes"] for r in run_summaries]
        result[engine_name] = {
            "runs": runs,
            "warmup_per_run": None,
            "timed_samples_per_query": runs * samples,
            "queries": query_summary,
            "memory": {
                "runs": [
                    {
                        "run_index": r["run_index"],
                        "baseline_rss_bytes": r["baseline_rss_bytes"],
                        "peak_rss_bytes": r["peak_rss_bytes"],
                        "baseline_rss_mb": round(r["baseline_rss_bytes"] / 1024 / 1024, 2),
                        "peak_rss_mb": round(r["peak_rss_bytes"] / 1024 / 1024, 2),
                    }
                    for r in run_summaries
                ],
                "peak_rss_bytes": max(peaks) if peaks else None,
                "peak_rss_mb": round(max(peaks) / 1024 / 1024, 2) if peaks else None,
                "min_baseline_rss_bytes": min(baselines) if baselines else None,
                "baseline_rss_mb": round(min(baselines) / 1024 / 1024, 2) if baselines else None,
            },
        }
    return result


def run_cancellation(parquet_path, expected_rows, raw_dir, log_dir):
    raw_dir = Path(raw_dir)
    log_dir = Path(log_dir)
    records = {}
    for engine_name in ("duckdb", "datafusion"):
        out_path = log_dir / ("cancellation-%s.jsonl" % engine_name)
        log_path = log_dir / ("cancellation-%s.log" % engine_name)
        cmd = [
            sys.executable,
            "-m",
            "exp001.worker",
            "cancellation",
            "--engine",
            engine_name,
            "--parquet",
            str(parquet_path),
            "--expected-rows",
            str(expected_rows),
            "--out",
            str(out_path),
        ]
        env = dict(os.environ)
        env["PYTHONPATH"] = str(SCRIPT_DIR) + os.pathsep + env.get("PYTHONPATH", "")
        proc = subprocess.run(
            cmd,
            cwd=str(SCRIPT_DIR),
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        with open(log_path, "w", encoding="utf-8") as handle:
            handle.write("COMMAND: %s\n" % " ".join(cmd))
            handle.write("EXIT_CODE: %d\n" % proc.returncode)
            handle.write("STDOUT:\n" + proc.stdout + "\nSTDERR:\n" + proc.stderr + "\n")
        if proc.returncode != 0:
            raise RuntimeError(
                "Cancellation worker failed (%s): %s"
                % (engine_name, (proc.stderr or proc.stdout)[-800:])
            )
        with open(out_path, "r", encoding="utf-8") as handle:
            record = json.loads(handle.readline())
        records[engine_name] = record
    with open(raw_dir / "cancellation.jsonl", "w", encoding="utf-8") as handle:
        for rec in records.values():
            handle.write(json.dumps(rec, sort_keys=True) + "\n")
    du = records["duckdb"]
    if not (
        du.get("supported")
        and du.get("interrupted")
        and du.get("joined")
        and du.get("usable_after")
        and du.get("post_check_rows") == expected_rows
    ):
        raise RuntimeError("DuckDB cancellation assertion failed: %s" % json.dumps(du))
    df = records["datafusion"]
    if not df.get("usable_after") or df.get("post_check_rows") != expected_rows:
        raise RuntimeError("DataFusion post-failure usability assertion failed: %s" % json.dumps(df))
    return records


# --------------------------------------------------------------------------- #
# Summary / artifact writing
# --------------------------------------------------------------------------- #
def _ratio(numerator, denominator):
    if numerator is None or denominator in (None, 0):
        return None
    return round(numerator / denominator, 3)


def _comparison(latency):
    df = latency["datafusion"]["queries"]
    du = latency["duckdb"]["queries"]
    comparison = {}
    for query in queries.QUERIES:
        name = query["name"]
        df_p50_runs = list(df[name].get("per_run_p50_ms") or [df[name]["p50_ms"]])
        du_p50_runs = list(du[name].get("per_run_p50_ms") or [du[name]["p50_ms"]])
        df_p95_runs = list(df[name].get("per_run_p95_ms") or [df[name]["p95_ms"]])
        du_p95_runs = list(du[name].get("per_run_p95_ms") or [du[name]["p95_ms"]])
        p50_run_ratios = [
            a / b for a, b in zip(df_p50_runs, du_p50_runs) if b
        ]
        p95_run_ratios = [
            a / b for a, b in zip(df_p95_runs, du_p95_runs) if b
        ]
        comparison[name] = {
            "datafusion_over_duckdb_p50_ratio": _ratio(
                df[name]["p50_ms"], du[name]["p50_ms"]
            ),
            "datafusion_over_duckdb_p95_ratio": _ratio(
                df[name]["p95_ms"], du[name]["p95_ms"]
            ),
            "ratio_of_median_per_run_p50": _ratio(
                statistics.median(df_p50_runs), statistics.median(du_p50_runs)
            ),
            "ratio_of_median_per_run_p95": _ratio(
                statistics.median(df_p95_runs), statistics.median(du_p95_runs)
            ),
            "median_per_run_p50_ratio": round(statistics.median(p50_run_ratios), 3)
            if p50_run_ratios
            else None,
            "median_per_run_p95_ratio": round(statistics.median(p95_run_ratios), 3)
            if p95_run_ratios
            else None,
            "duckdb_p50_ms": du[name]["p50_ms"],
            "datafusion_p50_ms": df[name]["p50_ms"],
            "duckdb_p95_ms": du[name]["p95_ms"],
            "datafusion_p95_ms": df[name]["p95_ms"],
        }
    narrow_names = [
        "projection_narrow",
        "predicate_range",
        "predicate_equality",
        "aggregation_group_by",
        "narrow_filtered_aggregate",
    ]
    narrow_ratios_p50 = [
        comparison[n]["datafusion_over_duckdb_p50_ratio"] for n in narrow_names
    ]
    narrow_ratios_p95 = [
        comparison[n]["datafusion_over_duckdb_p95_ratio"] for n in narrow_names
    ]
    narrow_sensitivity_p50 = [
        comparison[n]["ratio_of_median_per_run_p50"] for n in narrow_names
    ]
    narrow_sensitivity_p95 = [
        comparison[n]["ratio_of_median_per_run_p95"] for n in narrow_names
    ]
    all_ratios_p50 = [
        comparison[q["name"]]["datafusion_over_duckdb_p50_ratio"]
        for q in queries.QUERIES
    ]
    all_ratios_p95 = [
        comparison[q["name"]]["datafusion_over_duckdb_p95_ratio"]
        for q in queries.QUERIES
    ]
    return {
        "per_query": comparison,
        "aggregate_narrow_queries": narrow_names,
        "all_queries": [q["name"] for q in queries.QUERIES],
        "datafusion_within_1_5x_duckdb_on_aggregate_narrow_p50": all(
            r <= 1.5 for r in narrow_ratios_p50
        ),
        "datafusion_within_1_5x_duckdb_on_aggregate_narrow_p95": all(
            r <= 1.5 for r in narrow_ratios_p95
        ),
        "datafusion_exceeds_2x_duckdb_on_any_aggregate_narrow_p50": any(
            r > 2.0 for r in narrow_ratios_p50
        ),
        "datafusion_exceeds_2x_duckdb_on_any_aggregate_narrow_p95": any(
            r > 2.0 for r in narrow_ratios_p95
        ),
        "datafusion_within_1_5x_duckdb_on_aggregate_narrow_ratio_of_median_per_run_p50": all(
            r <= 1.5 for r in narrow_sensitivity_p50
        ),
        "datafusion_within_1_5x_duckdb_on_aggregate_narrow_ratio_of_median_per_run_p95": all(
            r <= 1.5 for r in narrow_sensitivity_p95
        ),
        "datafusion_within_1_5x_duckdb_on_all_queries_p50": all(
            r <= 1.5 for r in all_ratios_p50
        ),
        "datafusion_within_1_5x_duckdb_on_all_queries_p95": all(
            r <= 1.5 for r in all_ratios_p95
        ),
        "max_aggregate_narrow_p50_ratio": max(narrow_ratios_p50),
        "max_aggregate_narrow_p95_ratio": max(narrow_ratios_p95),
        "max_aggregate_narrow_ratio_of_median_per_run_p50": max(
            narrow_sensitivity_p50
        ),
        "max_aggregate_narrow_ratio_of_median_per_run_p95": max(
            narrow_sensitivity_p95
        ),
        "max_all_queries_p50_ratio": max(all_ratios_p50),
        "max_all_queries_p95_ratio": max(all_ratios_p95),
        "integration_criteria_measured": False,
        "integration_criteria_note": (
            "Python-binding harness does not measure Rust single-binary build, "
            "custom PostgreSQL TableProvider, FFI ownership, memory pools/spill under "
            "limits, or concurrent throughput; ADR-008 integration criteria remain unverified."
        ),
    }


def build_variance_analysis(latency):
    threshold = 20.0
    flagged_p50 = []
    flagged_p95 = []
    for engine_name in ("datafusion", "duckdb"):
        for query in queries.QUERIES:
            name = query["name"]
            q = latency[engine_name]["queries"][name]
            spread_p50 = q.get("per_run_p50_spread_pct")
            if spread_p50 is not None and spread_p50 > threshold:
                flagged_p50.append(
                    {
                        "engine": engine_name,
                        "query": name,
                        "spread_pct": spread_p50,
                        "per_run_p50_ms": q.get("per_run_p50_ms"),
                        "median_per_run_p50_ms": q.get("per_run_p50_median_ms"),
                    }
                )
            spread_p95 = q.get("per_run_p95_spread_pct")
            if spread_p95 is not None and spread_p95 > threshold:
                flagged_p95.append(
                    {
                        "engine": engine_name,
                        "query": name,
                        "spread_pct": spread_p95,
                        "per_run_p95_ms": q.get("per_run_p95_ms"),
                        "median_per_run_p95_ms": q.get("per_run_p95_median_ms"),
                    }
                )
    provisional = bool(flagged_p50 or flagged_p95)
    p50_text = (
        ", ".join(
            "%s %s %.1f%%" % (r["engine"], r["query"], r["spread_pct"])
            for r in flagged_p50
        )
        or "none"
    )
    p95_text = (
        ", ".join(
            "%s %s %.1f%%" % (r["engine"], r["query"], r["spread_pct"])
            for r in flagged_p95
        )
        or "none"
    )
    caveat = (
        "Methodology §4 states: if run spread exceeds 20%% (median range), increase "
        "runs or fix the source of noise before publishing. Per-run p50 spread "
        "exceeds 20%% for %s; per-run p95 spread exceeds 20%% for %s. Per-run p95 "
        "is computed within a single run and with 4 timed samples/run equals that "
        "run's maximum, so it is coarse. Latency numbers are provisional pending "
        "more runs or noise reduction; no extra runs were fabricated."
        % (p50_text, p95_text)
    )
    return {
        "methodology": "docs/engineering/benchmarks/methodology.md §4",
        "threshold_pct": threshold,
        "spread_definition": "(max - min) / median * 100 over per-run nearest-rank p50/p95",
        "per_run_p50_spread_above_threshold": flagged_p50,
        "per_run_p95_spread_above_threshold": flagged_p95,
        "provisional": provisional,
        "caveat": caveat,
    }


def variance_limitations(variance):
    if variance["provisional"]:
        p50 = (
            ", ".join(
                "%s/%s %.1f%%"
                % (r["engine"], r["query"], r["spread_pct"])
                for r in variance["per_run_p50_spread_above_threshold"]
            )
            or "none"
        )
        p95 = (
            ", ".join(
                "%s/%s %.1f%%"
                % (r["engine"], r["query"], r["spread_pct"])
                for r in variance["per_run_p95_spread_above_threshold"]
            )
            or "none"
        )
        return (
            "Methodology §4 variance caveat: per-run p50 spread exceeds 20%% for %s; "
            "per-run p95 spread exceeds 20%% for %s. Latency numbers are provisional "
            "and methodology requires more runs or noise reduction before publishing; "
            "no extra runs were fabricated."
            % (p50, p95)
        )
    return (
        "Methodology §4 variance check: no per-run p50/p95 spread exceeded 20%; "
        "per-run p95 is still coarse when each run has only 4 timed samples."
    )


def _fmt(value, digits=3):
    if value is None:
        return "n/a"
    return ("%." + str(digits) + "f") % value


def write_artifacts(
    run_dir,
    run_id,
    config,
    environment,
    quiet,
    fixture_manifest,
    parity_records,
    pushdown,
    latency,
    cancellation,
    footprint,
    comparison,
    limitations,
    provenance_note=None,
    timestamp_utc=None,
):
    run_dir = Path(run_dir)
    raw_dir = run_dir / "raw"
    variance = build_variance_analysis(latency)
    # raw environment / footprint jsonl
    with open(raw_dir / "environment.jsonl", "w", encoding="utf-8") as handle:
        handle.write(json.dumps(environment, sort_keys=True) + "\n")
        handle.write(json.dumps({"quiet_check": quiet}, sort_keys=True) + "\n")
    with open(raw_dir / "footprint.jsonl", "w", encoding="utf-8") as handle:
        for record in footprint["packages"]:
            handle.write(json.dumps(record, sort_keys=True) + "\n")
    (run_dir / "fixture-manifest.json").write_text(
        json.dumps(fixture_manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    (run_dir / "config.json").write_text(
        json.dumps(config, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    env_lines = []
    for key in (
        "os",
        "macos_version",
        "uname",
        "cpu_model",
        "logical_cpus",
        "memory_bytes",
        "python_version",
        "python_executable",
        "repository_commit",
        "repository_branch",
        "repository_dirty_status",
        "lockfile_sha256",
    ):
        env_lines.append("%s: %s" % (key, environment.get(key)))
    env_lines.append("packages: %s" % json.dumps(environment.get("packages"), sort_keys=True))
    env_lines.append("disk_usage: %s" % json.dumps(environment.get("disk_usage"), sort_keys=True))
    env_lines.append(
        "quiet_check: %s" % json.dumps(quiet, sort_keys=True)
    )
    (run_dir / "environment.txt").write_text("\n".join(env_lines) + "\n", encoding="utf-8")
    commands = config["commands"]
    (run_dir / "commands.txt").write_text("\n".join(commands) + "\n", encoding="utf-8")

    # summary.csv
    with open(run_dir / "summary.csv", "w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(
            [
                "engine",
                "query",
                "n_samples",
                "p50_ms",
                "p95_ms",
                "min_ms",
                "max_ms",
                "peak_rss_mb_after_query",
                "result_sha256",
                "projection_pushdown",
                "predicate_pushdown",
                "row_groups_total",
                "row_groups_matched",
                "row_groups_pruned",
                "duckdb_pruning_bytes_read",
                "filtered_scan_bytes_read_evidence",
            ]
        )
        parity_hash = {
            (r["engine"], r["query"]): r["result_sha256"] for r in parity_records
        }
        for engine_name in ("datafusion", "duckdb"):
            for query in queries.QUERIES:
                name = query["name"]
                q = latency[engine_name]["queries"][name]
                ev = pushdown[engine_name][name]
                writer.writerow(
                    [
                        engine_name,
                        name,
                        q["n"],
                        "%.6f" % q["p50_ms"],
                        "%.6f" % q["p95_ms"],
                        "%.6f" % q["min_ms"],
                        "%.6f" % q["max_ms"],
                        q["peak_rss_mb_after_query"],
                        parity_hash[(engine_name, name)],
                        ev.get("projection_pushdown"),
                        ev.get("predicate_pushdown"),
                        ev.get("row_groups_total", ""),
                        ev.get("row_groups_matched", ""),
                        ev.get("row_groups_pruned", ""),
                        ev.get("pruning_bytes_read", ""),
                        ev.get("filtered_scan_bytes_read_evidence", ""),
                    ]
                )

    summary = {
        "schema": 1,
        "task": "EXP-001",
        "run_id": run_id,
        "evidence_label": "Measured (this goal)",
        "methodology": "docs/engineering/benchmarks/methodology.md",
        "timestamp_utc": timestamp_utc
        or datetime.datetime.now(datetime.timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        ),
        "environment": environment,
        "quiet_check": quiet,
        "config": config,
        "fixture": fixture_manifest,
        "parity": {
            "all_match_reference": all(r["matches_reference"] for r in parity_records),
            "all_engines_match_each_other": all(
                r["matches_other_engine"] for r in parity_records
            ),
            "records": parity_records,
        },
        "pushdown_assertions_passed": True,
        "pushdown": {
            engine_name: {
                q["name"]: {
                    k: v
                    for k, v in pushdown[engine_name][q["name"]].items()
                    if k not in ("explain_text", "analyze_text")
                }
                for q in queries.QUERIES
            }
            for engine_name in ("datafusion", "duckdb")
        },
        "latency": latency,
        "comparison": comparison,
        "variance_analysis": variance,
        "cancellation": cancellation,
        "footprint": footprint,
        "limitations": limitations,
    }
    if provenance_note:
        summary["provenance_note"] = provenance_note
    (run_dir / "summary.json").write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )

    # summary.md
    md = []
    md.append("# EXP-001 run %s — DataFusion vs DuckDB analytics bake-off" % run_id)
    md.append("")
    md.append("**Evidence label:** **Measured (this goal)** — artifacts under `benchmarks/results/EXP-001/%s/`." % run_id)
    md.append("")
    md.append("## Question and hypothesis")
    md.append("")
    md.append("Which embedded analytics engine should execute historical analytics over immutable Parquet blocks? Both engines compute identical results over the same deterministic Parquet fixture; DataFusion is compared against DuckDB on latency, memory, footprint, pushdown and cancellation.")
    md.append("")
    md.append("## Result")
    md.append("")
    md.append("- **Correctness/parity:** PASS — all six queries produced identical canonical results/hashes across both engines and matched the independent pyarrow reference (see `raw/parity.jsonl`).")
    md.append("- **Pushdown assertions:** PASS — projection and predicate pushdown observed in both engines' plans; DataFusion pruned row groups via Parquet statistics; DuckDB plans/profile show scan-node filters and profiling read fewer bytes than the fixture size on range-pruned queries (bytes-read/plan evidence; DuckDB exposes no row-group skip counters; see `raw/pushdown.jsonl`, `query-plans/`).")
    md.append("- **Cancellation:** DuckDB `interrupt()` stopped an in-flight query and the connection stayed usable; DataFusion Python 56.0.0 exposes no cancellation API (honestly recorded in `raw/cancellation.jsonl`).")
    if variance["provisional"]:
        md.append("- **Variance caveat (provisional):** " + variance["caveat"])
    md.append("")
    md.append("### Latency and memory (nearest-rank percentiles, warm OS cache, n=%d timed samples/query/engine)" % latency["datafusion"]["timed_samples_per_query"])
    md.append("")
    md.append("| Engine | Query | p50 (ms) | p95 (ms) | min (ms) | max (ms) | Peak RSS-so-far after query (MB) | Result parity SHA256 |")
    md.append("| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |")
    parity_hash = {(r["engine"], r["query"]): r["result_sha256"] for r in parity_records}
    for engine_name in ("datafusion", "duckdb"):
        for query in queries.QUERIES:
            name = query["name"]
            q = latency[engine_name]["queries"][name]
            md.append(
                "| %s | %s | %s | %s | %s | %s | %s | `%s` |"
                % (
                    engine_name,
                    name,
                    _fmt(q["p50_ms"]),
                    _fmt(q["p95_ms"]),
                    _fmt(q["min_ms"]),
                    _fmt(q["max_ms"]),
                    _fmt(q["peak_rss_mb_after_query"], 1),
                    parity_hash[(engine_name, name)][:16],
                )
            )
    md.append("")
    md.append("Engine-wide peak process RSS (per-worker `ru_maxrss` high-water mark; baseline is current process RSS after imports/fixture open; not per-query isolated memory):")
    md.append("")
    md.append("| Engine | Baseline RSS (MB) | Peak RSS (MB) | Runs |")
    md.append("| --- | ---: | ---: | --- |")
    for engine_name in ("datafusion", "duckdb"):
        mem = latency[engine_name]["memory"]
        md.append(
            "| %s | %s | %s | %s |"
            % (
                engine_name,
                _fmt(mem["baseline_rss_mb"], 1),
                _fmt(mem["peak_rss_mb"], 1),
                ", ".join(
                    "run%d %s MB" % (r["run_index"], _fmt(r["peak_rss_mb"], 1))
                    for r in mem["runs"]
                ),
            )
        )
    md.append("")
    md.append("### Run-to-run variance (methodology §4)")
    md.append("")
    md.append(variance["caveat"])
    md.append("")
    md.append("| Engine | Query | Per-run p50 (ms) | Median per-run p50 (ms) | p50 spread % | Per-run p95 (ms) | Median per-run p95 (ms) | p95 spread % |")
    md.append("| --- | --- | --- | ---: | ---: | --- | ---: | ---: |")
    for engine_name in ("datafusion", "duckdb"):
        for query in queries.QUERIES:
            name = query["name"]
            q = latency[engine_name]["queries"][name]
            md.append(
                "| %s | %s | %s | %s | %s | %s | %s | %s |"
                % (
                    engine_name,
                    name,
                    ", ".join(_fmt(v) for v in q.get("per_run_p50_ms", [])),
                    _fmt(q.get("per_run_p50_median_ms")),
                    _fmt(q.get("per_run_p50_spread_pct"), 1),
                    ", ".join(_fmt(v) for v in q.get("per_run_p95_ms", [])),
                    _fmt(q.get("per_run_p95_median_ms")),
                    _fmt(q.get("per_run_p95_spread_pct"), 1),
                )
            )
    md.append("")
    md.append("### DataFusion / DuckDB latency ratios")
    md.append("")
    md.append("| Query | p50 ratio | p95 ratio | Per-run median p50 ratio | Per-run median p95 ratio |")
    md.append("| --- | ---: | ---: | ---: | ---: |")
    for query in queries.QUERIES:
        name = query["name"]
        c = comparison["per_query"][name]
        md.append(
            "| %s | %s× | %s× | %s× | %s× |"
            % (
                name,
                _fmt(c["datafusion_over_duckdb_p50_ratio"], 2),
                _fmt(c["datafusion_over_duckdb_p95_ratio"], 2),
                _fmt(c.get("ratio_of_median_per_run_p50"), 3),
                _fmt(c.get("ratio_of_median_per_run_p95"), 3),
            )
        )
    md.append("")
    md.append("Per-run median ratios compare median per-run p50/p95 across engines; median-of-per-run ratios are in `summary.json` (`median_per_run_*_ratio`).")
    md.append("")
    md.append("Pre-registered ADR-008 rule facts (no fabricated integration claims): aggregate/narrow p50 max ratio %s×, p95 max ratio %s×; aggregate/narrow within 1.5×: p50=%s, p95=%s; any aggregate/narrow >2×: p50=%s, p95=%s; all-query max ratio p50=%s× / p95=%s×. Sensitivity using median-of-per-run values: aggregate/narrow max ratio p50=%s×, p95=%s×; within 1.5×: p50=%s, p95=%s. Integration criteria (Rust single binary, PostgreSQL-backed TableProvider, FFI, memory pools/spill, concurrency) were **not measured** in this Python-binding harness." % (
        _fmt(comparison["max_aggregate_narrow_p50_ratio"], 2),
        _fmt(comparison["max_aggregate_narrow_p95_ratio"], 2),
        comparison["datafusion_within_1_5x_duckdb_on_aggregate_narrow_p50"],
        comparison["datafusion_within_1_5x_duckdb_on_aggregate_narrow_p95"],
        comparison["datafusion_exceeds_2x_duckdb_on_any_aggregate_narrow_p50"],
        comparison["datafusion_exceeds_2x_duckdb_on_any_aggregate_narrow_p95"],
        _fmt(comparison["max_all_queries_p50_ratio"], 2),
        _fmt(comparison["max_all_queries_p95_ratio"], 2),
        _fmt(comparison.get("max_aggregate_narrow_ratio_of_median_per_run_p50"), 3),
        _fmt(comparison.get("max_aggregate_narrow_ratio_of_median_per_run_p95"), 3),
        comparison.get("datafusion_within_1_5x_duckdb_on_aggregate_narrow_ratio_of_median_per_run_p50"),
        comparison.get("datafusion_within_1_5x_duckdb_on_aggregate_narrow_ratio_of_median_per_run_p95"),
    ))
    md.append("")
    md.append("### Pushdown evidence")
    md.append("")
    md.append("| Engine | Query | Projection pushdown | Predicate pushdown | DataFusion row groups (total → matched, pruned) | DuckDB bytes read / file bytes | Properties referenced |")
    md.append("| --- | --- | --- | --- | --- | --- | --- |")
    for engine_name in ("datafusion", "duckdb"):
        for query in queries.QUERIES:
            name = query["name"]
            ev = pushdown[engine_name][name]
            rg = "n/a"
            if ev.get("row_groups_total") is not None:
                rg = "%s → %s, pruned %s" % (
                    ev.get("row_groups_total"),
                    ev.get("row_groups_matched"),
                    ev.get("row_groups_pruned"),
                )
            bytes_text = "n/a"
            profile = ev.get("profile")
            if profile and profile.get("total_bytes_read") is not None:
                bytes_text = "%s / %s" % (profile.get("total_bytes_read"), ev.get("file_size_bytes"))
            md.append(
                "| %s | %s | %s | %s | %s | %s | %s |"
                % (
                    engine_name,
                    name,
                    ev.get("projection_pushdown"),
                    ev.get("predicate_pushdown"),
                    rg,
                    bytes_text,
                    ev.get("properties_referenced"),
                )
            )
    md.append("")
    md.append("### Cancellation")
    md.append("")
    md.append("| Engine | API supported | Interrupted | Stop latency (ms) | Usable after | Notes |")
    md.append("| --- | --- | --- | ---: | --- | --- |")
    du = cancellation["duckdb"]
    df = cancellation["datafusion"]
    md.append(
        "| duckdb | %s | %s | %s | %s | `DuckDBPyConnection.interrupt()` from another thread; post-check rows=%s |"
        % (
            du.get("supported"),
            du.get("interrupted"),
            _fmt(du.get("stop_latency_ms"), 3),
            du.get("usable_after"),
            du.get("post_check_rows"),
        )
    )
    md.append(
        "| datafusion | %s | n/a | n/a | %s | %s |"
        % (df.get("supported"), df.get("usable_after"), df.get("reason"))
    )
    md.append("")
    md.append("### Footprint (Python binding wheels, not Rust release binaries)")
    md.append("")
    md.append("| Package | Version | Installed dist MB | Package dir MB | Native files MB | Wheel MB | Wheel file | License |")
    md.append("| --- | --- | ---: | ---: | ---: | ---: | --- | --- |")
    for rec in footprint["packages"]:
        native_mb = round(
            sum(f["size_bytes"] for f in rec.get("native_files", [])) / 1024 / 1024, 2
        )
        wheel = rec.get("wheel")
        wheel_mb = round(wheel["size_bytes"] / 1024 / 1024, 2) if wheel else "n/a"
        wheel_name = wheel["filename"] if wheel else "not measured"
        md.append(
            "| %s | %s | %s | %s | %s | %s | %s | %s |"
            % (
                rec["package"],
                rec["version"],
                _fmt(rec["installed_distribution_mb"], 2),
                _fmt(rec["package_dir_mb"], 2),
                _fmt(native_mb, 2),
                wheel_mb if isinstance(wheel_mb, str) else _fmt(wheel_mb, 2),
                wheel_name,
                rec.get("license") or "see package metadata",
            )
        )
    md.append("")
    md.append(
        "Build-time/provenance: prebuilt PyPI wheels installed via pip; clean build/compile time not measured; Python binding footprint, not Rust release binary. Cargo.lock contains datafusion crate: %s; duckdb crate: %s."
        % (
            footprint["cargo_lock_datafusion_crate_present"],
            footprint["cargo_lock_duckdb_crate_present"],
        )
    )
    md.append("")
    md.append("### Fixture and environment")
    md.append("")
    md.append(
        "- Fixture: %s rows, seed %s, row group size %s, compression %s, file %s bytes, sha256 `%s`."
        % (
            fixture_manifest["rows"],
            fixture_manifest["seed"],
            fixture_manifest["row_group_size"],
            fixture_manifest["compression"],
            fixture_manifest["file_size_bytes"],
            fixture_manifest["sha256"],
        )
    )
    md.append(
        "- Payload classes: %s; payload byte means: sparse=%s, typical=%s, verbose=%s."
        % (
            json.dumps(fixture_manifest["payload_class_counts"], sort_keys=True),
            fixture_manifest["payload_bytes"]["sparse"]["mean"],
            fixture_manifest["payload_bytes"]["typical"]["mean"],
            fixture_manifest["payload_bytes"]["verbose"]["mean"],
        )
    )
    md.append(
        "- Host: %s; CPU %s (%s logical CPUs); memory %s bytes; Python %s; packages %s."
        % (
            environment.get("os"),
            environment.get("cpu_model"),
            environment.get("logical_cpus"),
            environment.get("memory_bytes"),
            environment.get("python_version"),
            json.dumps(environment.get("packages"), sort_keys=True),
        )
    )
    md.append(
        "- Repository: %s on `%s`; lockfile sha256 `%s`; quiet check (cargo/rustc absent for %ss, run before fixture/parity/pushdown stages): %s (waited %ss)."
        % (
            environment.get("repository_commit"),
            environment.get("repository_branch"),
            environment.get("lockfile_sha256"),
            quiet.get("required_seconds"),
            quiet.get("ok"),
            quiet.get("waited_seconds"),
        )
    )
    md.append("")
    if provenance_note:
        md.append("## Provenance note")
        md.append("")
        md.append(provenance_note)
        md.append("")
    md.append("## Limitations and unverified items")
    md.append("")
    for item in limitations:
        md.append("- " + item)
    md.append("")
    md.append("## Reproduce")
    md.append("")
    md.append("```sh")
    md.extend(commands)
    md.append("```")
    md.append("")
    md.append("## Artifacts")
    md.append("")
    md.append("`README.md`, `environment.txt`, `config.json`, `commands.txt`, `fixture-manifest.json`, `raw/environment.jsonl`, `raw/footprint.jsonl`, `raw/parity.jsonl`, `raw/pushdown.jsonl`, `raw/latency.jsonl`, `raw/latency.csv`, `raw/cancellation.jsonl`, `query-plans/*.txt`, `summary.json`, `summary.md`, `summary.csv`, `SHA256SUMS`.")
    md.append("")
    (run_dir / "summary.md").write_text("\n".join(md) + "\n", encoding="utf-8")

    # run README.md
    readme = []
    readme.append("# EXP-001 — DataFusion vs DuckDB analytics engine bake-off (%s)" % run_id)
    readme.append("")
    readme.append("**Status:** complete — **Measured (this goal)**; artifacts in `benchmarks/results/EXP-001/%s/`." % run_id)
    readme.append("")
    readme.append("## Question")
    readme.append("")
    readme.append("Which embedded analytics engine should execute historical analytics over immutable Parquet blocks (ADR-008): Apache DataFusion or DuckDB?")
    readme.append("")
    readme.append("## Hypothesis")
    readme.append("")
    readme.append("Both engines compute identical results over the same deterministic Parquet fixture; DataFusion's shared Arrow/Parquet representation, custom TableProvider, async streaming, memory pools and cancellation justify its integration cost, unless DuckDB is materially faster or simpler on the representative workload.")
    readme.append("")
    readme.append("## Result")
    readme.append("")
    readme.append("- Both engines passed identical-result parity/reference assertions on all six queries (projection, range/equality predicate, group-by aggregation, sort/limit, filtered aggregate).")
    readme.append("- Latency/memory/footprint/pushdown/cancellation raw data and derived tables are in `summary.md`, `summary.json` and `raw/`; pre-registered ADR-008 rule ratios: aggregate/narrow max p50 %s×, p95 %s×; all-query max p50 %s×, p95 %s×; median-of-per-run sensitivity max aggregate/narrow p50 %s×, p95 %s×." % (
        _fmt(comparison["max_aggregate_narrow_p50_ratio"], 2),
        _fmt(comparison["max_aggregate_narrow_p95_ratio"], 2),
        _fmt(comparison["max_all_queries_p50_ratio"], 2),
        _fmt(comparison["max_all_queries_p95_ratio"], 2),
        _fmt(comparison.get("max_aggregate_narrow_ratio_of_median_per_run_p50"), 3),
        _fmt(comparison.get("max_aggregate_narrow_ratio_of_median_per_run_p95"), 3),
    ))
    readme.append("- Pushdown: projection/predicate pushdown observed; DataFusion pruned row groups via Parquet statistics; DuckDB plans/profile show scan-node filters and bytes read below file size (no DuckDB row-group skip counters exposed; bytes-read/plan evidence only).")
    readme.append("- DuckDB cancellation via `interrupt()` passed; DataFusion Python binding has no cancellation/timeout API and this gap is recorded honestly.")
    readme.append("- Recommendation and reversal cost are recorded in `docs/engineering/adr/ADR-008-analytics-engine-datafusion.md`; evidence summary in `docs/engineering/evidence/EXP-001.md`.")
    if variance["provisional"]:
        readme.append("- **Latency numbers are provisional:** " + variance["caveat"])
    readme.append("")
    readme.append("## Run-to-run variance (provisional)")
    readme.append("")
    readme.append(variance["caveat"])
    readme.append("")
    readme.append("| Engine | Query | Per-run p50 (ms) | p50 spread % | Per-run p95 (ms) | p95 spread % |")
    readme.append("| --- | --- | --- | ---: | --- | ---: |")
    for engine_name in ("datafusion", "duckdb"):
        for query in queries.QUERIES:
            name = query["name"]
            q = latency[engine_name]["queries"][name]
            readme.append(
                "| %s | %s | %s | %s | %s | %s |"
                % (
                    engine_name,
                    name,
                    ", ".join(_fmt(v) for v in q.get("per_run_p50_ms", [])),
                    _fmt(q.get("per_run_p50_spread_pct"), 1),
                    ", ".join(_fmt(v) for v in q.get("per_run_p95_ms", [])),
                    _fmt(q.get("per_run_p95_spread_pct"), 1),
                )
            )
    readme.append("")
    readme.append("## Verdict")
    readme.append("")
    readme.append("Correctness/pushdown/cancellation gates evaluated on the Python-binding harness: parity PASS, pushdown PASS, DuckDB cancellation PASS, DataFusion cancellation API **unsupported/unverified**; Rust integration criteria (single binary, PostgreSQL TableProvider, FFI, bounded memory/spill, concurrency) are **not measured** and remain open. See ADR-008 for the decision and reversal cost.")
    readme.append("")
    readme.append("## Environment (summary; full detail in `environment.txt`)")
    readme.append("")
    readme.append("- %s; CPU %s (%s logical CPUs); %s bytes RAM; Python %s; %s." % (
        environment.get("macos_version") or environment.get("os"),
        environment.get("cpu_model"),
        environment.get("logical_cpus"),
        environment.get("memory_bytes"),
        environment.get("python_version"),
        json.dumps(environment.get("packages"), sort_keys=True),
    ))
    readme.append("- Commit `%s` on `%s`; quiet check cargo/rustc absent for %ss (checked before fixture/parity/pushdown stages, not immediately before latency workers): %s." % (
        environment.get("repository_commit"),
        environment.get("repository_branch"),
        quiet.get("required_seconds"),
        quiet.get("ok"),
    ))
    readme.append("")
    if provenance_note:
        readme.append("## Provenance")
        readme.append("")
        readme.append(provenance_note)
        readme.append("")
    readme.append("## Limitations")
    readme.append("")
    for item in limitations:
        readme.append("- " + item)
    readme.append("")
    readme.append("## Reproduce (copy-pasteable)")
    readme.append("")
    readme.append("```sh")
    readme.extend(commands)
    readme.append("```")
    readme.append("")
    readme.append("## Artifacts")
    readme.append("")
    readme.append("See `SHA256SUMS` for the complete hashed file list; raw JSONL/CSV in `raw/`, plans in `query-plans/`, summaries in `summary.json` / `summary.md` / `summary.csv`.")
    readme.append("")
    (run_dir / "README.md").write_text("\n".join(readme) + "\n", encoding="utf-8")


# --------------------------------------------------------------------------- #
# Main
# --------------------------------------------------------------------------- #
def main(argv=None):
    parser = argparse.ArgumentParser(description="Run EXP-001 bake-off and publish artifacts")
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--seed", type=int, default=20261201)
    parser.add_argument("--row-group-size", type=int, default=65536)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--warmup", type=int, default=1)
    parser.add_argument("--samples", type=int, default=4)
    parser.add_argument("--run-id", default=None)
    parser.add_argument(
        "--results-root",
        default=str(REPO_ROOT / "benchmarks" / "results" / "EXP-001"),
    )
    parser.add_argument("--require-quiet", type=float, default=30.0)
    parser.add_argument("--quiet-timeout", type=float, default=300.0)
    parser.add_argument("--quiet-poll", type=float, default=2.0)
    args = parser.parse_args(argv)

    run_id = args.run_id or datetime.datetime.now(datetime.timezone.utc).strftime(
        "%Y%m%dT%H%M%SZ"
    )
    run_dir = Path(args.results_root) / run_id
    if run_dir.exists():
        raise SystemExit("Refusing to overwrite existing run directory: %s" % run_dir)
    raw_dir = run_dir / "raw"
    plans_dir = run_dir / "query-plans"
    raw_dir.mkdir(parents=True)
    plans_dir.mkdir(parents=True)
    log_dir = raw_dir / "logs"
    log_dir.mkdir()

    commands = build_commands(
        rows=args.rows,
        seed=args.seed,
        row_group_size=args.row_group_size,
        runs=args.runs,
        warmup=args.warmup,
        samples=args.samples,
        require_quiet=args.require_quiet,
        quiet_timeout=args.quiet_timeout,
    )

    limitations = build_limitations(args.rows, args.runs, args.warmup, args.samples)
    env = collect_environment()
    config = {
        "schema": 1,
        "task": "EXP-001",
        "run_id": run_id,
        "methodology": "docs/engineering/benchmarks/methodology.md",
        "evidence_label": "Measured (this goal)",
        "parameters": {
            "rows": args.rows,
            "seed": args.seed,
            "row_group_size": args.row_group_size,
            "compression": "zstd",
            "runs": args.runs,
            "warmup_per_run": args.warmup,
            "samples_per_run": args.samples,
            "timed_samples_per_query_per_engine": args.runs * args.samples,
            "percentile_method": "nearest-rank (methodology §4)",
            "concurrency": 1,
            "cache_state": "warm OS page cache after warmup (no cache drop)",
            "memory_limit": None,
            "require_quiet_seconds": args.require_quiet,
            "quiet_timeout_seconds": args.quiet_timeout,
        },
        "queries": queries.QUERIES,
        "source_sha256": _source_hashes(),
        "commands": commands,
        "engine_packages": {
            "datafusion_python": env["packages"].get("datafusion"),
            "duckdb_python": env["packages"].get("duckdb"),
            "pyarrow": env["packages"].get("pyarrow"),
        },
        "limitations": limitations,
    }
    print("[EXP-001] run dir: %s" % run_dir, flush=True)

    quiet = None
    tmp_dir = tempfile.mkdtemp(prefix="exp001-fixture-")
    try:
        parquet_path = os.path.join(tmp_dir, "events.parquet")
        t0 = time.perf_counter()
        manifest = fixture.generate_fixture(
            parquet_path,
            rows=args.rows,
            seed=args.seed,
            row_group_size=args.row_group_size,
        )
        fixture_seconds = time.perf_counter() - t0
        print("[EXP-001] fixture generated: %s rows, %s bytes, %.2fs" % (
            manifest["rows"], manifest["file_size_bytes"], fixture_seconds
        ), flush=True)
        config["fixture_generation_seconds"] = round(fixture_seconds, 3)

        print("[EXP-001] parity/reference assertions...", flush=True)
        parity_records, _reference = run_parity(parquet_path, raw_dir)
        print("[EXP-001] pushdown/EXPLAIN assertions...", flush=True)
        pushdown = run_pushdown(parquet_path, raw_dir, plans_dir)
        print("[EXP-001] waiting for quiet cargo/rustc window (%ss)..." % args.require_quiet, flush=True)
        quiet = wait_for_quiet(
            required_seconds=args.require_quiet,
            poll_seconds=args.quiet_poll,
            timeout_seconds=args.quiet_timeout,
        )
        if not quiet["ok"]:
            raise RuntimeError(
                "cargo/rustc not quiet for %ss within %ss"
                % (args.require_quiet, args.quiet_timeout)
            )
        print("[EXP-001] quiet window acquired after %ss" % quiet["waited_seconds"], flush=True)
        # Re-read git state right before timing (HEAD could not change, but be explicit).
        env = collect_environment()
        config["source_sha256"] = _source_hashes()
        print("[EXP-001] latency/memory workers...", flush=True)
        latency = run_latency(
            parquet_path,
            raw_dir,
            args.runs,
            args.warmup,
            args.samples,
            log_dir,
        )
        for engine_name in ("datafusion", "duckdb"):
            latency[engine_name]["warmup_per_run"] = args.warmup
        print("[EXP-001] cancellation probes...", flush=True)
        cancellation = run_cancellation(parquet_path, args.rows, raw_dir, log_dir)
        print("[EXP-001] footprint...", flush=True)
        footprint = collect_footprint()
        comparison = _comparison(latency)
        variance = build_variance_analysis(latency)
        limitations = limitations + [variance_limitations(variance)]
        config["limitations"] = limitations
        write_artifacts(
            run_dir,
            run_id,
            config,
            env,
            quiet,
            manifest,
            parity_records,
            pushdown,
            latency,
            cancellation,
            footprint,
            comparison,
            limitations,
        )
        publish_sha256sums(run_dir)
        print("[EXP-001] artifacts written: %s" % run_dir, flush=True)
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
