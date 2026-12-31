"""Engine-isolated worker subprocess for EXP-001 latency/memory/cancellation runs."""

import argparse
import json
import os
import platform
import resource
import subprocess
import sys
import time

from . import engines, queries


def _peak_rss_bytes():
    value = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return int(value) if sys.platform == "darwin" else int(value) * 1024


def _current_rss_bytes():
    try:
        if sys.platform == "darwin":
            out = subprocess.run(
                ["ps", "-o", "rss=", "-p", str(os.getpid())],
                capture_output=True,
                text=True,
                check=False,
            ).stdout.strip()
            return int(out) * 1024
        with open("/proc/self/statm", "r", encoding="utf-8") as handle:
            pages = int(handle.read().split()[1])
            return pages * os.sysconf("SC_PAGE_SIZE")
    except Exception:
        return _peak_rss_bytes()


def _open_engine(name, parquet_path):
    if name == "datafusion":
        return engines.DataFusionEngine(parquet_path)
    return engines.DuckDBEngine(parquet_path)


def _append(path, record):
    with open(path, "a", encoding="utf-8") as handle:
        handle.write(json.dumps(record, sort_keys=True) + "\n")


def cmd_latency(args):
    engine = _open_engine(args.engine, args.parquet)
    if os.path.exists(args.out):
        os.remove(args.out)
    baseline_rss = _current_rss_bytes()
    peak_after_init = _peak_rss_bytes()
    _append(
        args.out,
        {
            "record_type": "run_start",
            "engine": args.engine,
            "run_index": args.run_index,
            "pid": os.getpid(),
            "python": sys.version.split()[0],
            "platform": platform.platform(),
            "baseline_rss_bytes": baseline_rss,
            "peak_rss_bytes_after_init": peak_after_init,
            "warmup": args.warmup,
            "samples": args.samples,
            "timestamp_unix": time.time(),
        },
    )
    for query in queries.QUERIES:
        for _ in range(args.warmup):
            _, latency_ms = engine.execute_timed(query["sql"])
            _append(
                args.out,
                {
                    "record_type": "latency",
                    "engine": args.engine,
                    "run_index": args.run_index,
                    "query": query["name"],
                    "phase": "warmup",
                    "sample": 0,
                    "latency_ms": latency_ms,
                    "rss_bytes_after": _current_rss_bytes(),
                    "peak_rss_bytes_after": _peak_rss_bytes(),
                },
            )
        for sample in range(args.samples):
            _, latency_ms = engine.execute_timed(query["sql"])
            _append(
                args.out,
                {
                    "record_type": "latency",
                    "engine": args.engine,
                    "run_index": args.run_index,
                    "query": query["name"],
                    "phase": "timed",
                    "sample": sample,
                    "latency_ms": latency_ms,
                    "rss_bytes_after": _current_rss_bytes(),
                    "peak_rss_bytes_after": _peak_rss_bytes(),
                },
            )
    _append(
        args.out,
        {
            "record_type": "run_summary",
            "engine": args.engine,
            "run_index": args.run_index,
            "pid": os.getpid(),
            "baseline_rss_bytes": baseline_rss,
            "peak_rss_bytes": _peak_rss_bytes(),
            "timestamp_unix": time.time(),
        },
    )


def cmd_cancellation(args):
    if os.path.exists(args.out):
        os.remove(args.out)
    if args.engine == "duckdb":
        record = engines.duckdb_cancellation_probe(
            args.parquet,
            expected_rows=args.expected_rows,
            interrupt_after_s=args.interrupt_after,
        )
    else:
        record = engines.datafusion_cancellation_probe(
            args.parquet, expected_rows=args.expected_rows
        )
    record["pid"] = os.getpid()
    record["timestamp_unix"] = time.time()
    _append(args.out, record)


def main(argv=None):
    parser = argparse.ArgumentParser(description="EXP-001 engine worker")
    sub = parser.add_subparsers(dest="command", required=True)
    lat = sub.add_parser("latency")
    lat.add_argument("--engine", choices=["datafusion", "duckdb"], required=True)
    lat.add_argument("--parquet", required=True)
    lat.add_argument("--out", required=True)
    lat.add_argument("--warmup", type=int, default=1)
    lat.add_argument("--samples", type=int, default=4)
    lat.add_argument("--run-index", type=int, default=0)
    lat.set_defaults(func=cmd_latency)
    cancel = sub.add_parser("cancellation")
    cancel.add_argument("--engine", choices=["datafusion", "duckdb"], required=True)
    cancel.add_argument("--parquet", required=True)
    cancel.add_argument("--out", required=True)
    cancel.add_argument("--expected-rows", type=int, required=True)
    cancel.add_argument("--interrupt-after", type=float, default=0.2)
    cancel.set_defaults(func=cmd_cancellation)
    args = parser.parse_args(argv)
    args.func(args)


if __name__ == "__main__":
    main()
