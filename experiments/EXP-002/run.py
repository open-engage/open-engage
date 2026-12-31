#!/usr/bin/env python3
"""EXP-002 harness: Parquet+Zstd vs Arrow IPC vs row-log/JSONB baseline.

Runs one or more isolated stages and writes raw measurements incrementally under
``benchmarks/results/EXP-002/<run-id>/``. All numbers published by this harness are
measured on the fixture defined in ``exp002/fixture.py`` and labelled accordingly.
"""

from __future__ import annotations

import argparse
import gc
import hashlib
import importlib.metadata
import json
import math
import os
import platform
import resource
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent
REPO_ROOT = ROOT.parents[1]
sys.path.insert(0, str(ROOT))

import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402
import pyarrow.compute as pc  # noqa: E402

# Single-threaded codec CPU measurements (acceptance budget is single-threaded).
pa.set_cpu_count(1)
pa.set_io_thread_count(1)

from exp002 import codecs, fixture, rowlog  # noqa: E402
from exp002.errors import CodecError, CorruptBlock, ChecksumMismatch  # noqa: E402

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
MIB = 1024 * 1024
TEMP_BUDGET_BYTES = 1024**3
STREAM_BATCH_SIZE = 16384
IPC_FULL_BATCH_SIZE = 65536
FULL_SOURCE_BATCH_SIZE = 65536
ROW_GROUP_SELECTION_FIXED = "fixed_65536_rows"
ROW_GROUP_SELECTION_CALIBRATED = "calibrated_fixed_rows"

TIMING_VARIANTS = [
    {
        "variant": "parquet_zstd3_rg65536",
        "codec": "parquet",
        "config": codecs.ParquetConfig(zstd_level=3, row_group_size=65536),
    },
    {
        "variant": "parquet_zstd1_rg65536",
        "codec": "parquet",
        "config": codecs.ParquetConfig(zstd_level=1, row_group_size=65536),
    },
    {
        "variant": "parquet_zstd6_rg65536",
        "codec": "parquet",
        "config": codecs.ParquetConfig(zstd_level=6, row_group_size=65536),
    },
    {
        "variant": "parquet_zstd9_rg65536",
        "codec": "parquet",
        "config": codecs.ParquetConfig(zstd_level=9, row_group_size=65536),
    },
    {
        "variant": "parquet_zstd3_rg131072",
        "codec": "parquet",
        "config": codecs.ParquetConfig(zstd_level=3, row_group_size=131072),
    },
    {
        "variant": "parquet_zstd3_rg65536_nodict",
        "codec": "parquet",
        "config": codecs.ParquetConfig(
            zstd_level=3, row_group_size=65536, use_dictionary=False
        ),
    },
    {
        "variant": "ipc_uncompressed",
        "codec": "ipc",
        "compression": "none",
        "level": 0,
    },
    {
        "variant": "ipc_zstd3",
        "codec": "ipc",
        "compression": "zstd",
        "level": 3,
    },
]

FULL_VARIANTS = [
    {
        "variant": "parquet_zstd3_rg65536",
        "codec": "parquet",
        "config": codecs.ParquetConfig(zstd_level=3, row_group_size=65536),
        "roundtrip": True,
        "stats_and_prune": True,
        "compute_digest": True,
    },
    {
        "variant": "parquet_zstd1_rg65536",
        "codec": "parquet",
        "config": codecs.ParquetConfig(zstd_level=1, row_group_size=65536),
        "roundtrip": False,
        "stats_and_prune": False,
        "compute_digest": False,
    },
    {
        "variant": "parquet_zstd6_rg65536",
        "codec": "parquet",
        "config": codecs.ParquetConfig(zstd_level=6, row_group_size=65536),
        "roundtrip": False,
        "stats_and_prune": False,
        "compute_digest": False,
    },
    {
        "variant": "parquet_zstd3_rg131072",
        "codec": "parquet",
        "config": codecs.ParquetConfig(zstd_level=3, row_group_size=131072),
        "roundtrip": False,
        "stats_and_prune": False,
        "compute_digest": False,
    },
    {
        "variant": "ipc_zstd3",
        "codec": "ipc",
        "compression": "zstd",
        "level": 3,
        "roundtrip": True,
        "stats_and_prune": False,
        "compute_digest": False,
    },
    {
        "variant": "ipc_uncompressed",
        "codec": "ipc",
        "compression": "none",
        "level": 0,
        "roundtrip": False,
        "stats_and_prune": False,
        "compute_digest": False,
        "count_only": True,
    },
]

BLOCK_CONFIGS = []
for _dist in fixture.DISTRIBUTIONS:
    for _tname, _target in (("block64MiB", 64 * MIB), ("block256MiB", 256 * MIB)):
        BLOCK_CONFIGS.append(
            {
                "distribution": _dist,
                "variant": f"parquet_zstd3_rg65536_{_tname}",
                "row_group_size": 65536,
                "target_bytes": _target,
                "row_group_selection": ROW_GROUP_SELECTION_FIXED,
            }
        )
BLOCK_CONFIGS.extend(
    [
        {
            "distribution": "typical",
            "variant": "parquet_zstd3_rg16384_block64MiB",
            "row_group_size": 16384,
            "target_bytes": 64 * MIB,
            "row_group_selection": ROW_GROUP_SELECTION_CALIBRATED,
        },
        {
            "distribution": "verbose",
            "variant": "parquet_zstd3_rg4096_block64MiB",
            "row_group_size": 4096,
            "target_bytes": 64 * MIB,
            "row_group_selection": ROW_GROUP_SELECTION_CALIBRATED,
        },
        {
            "distribution": "verbose",
            "variant": "parquet_zstd3_rg16384_block256MiB",
            "row_group_size": 16384,
            "target_bytes": 256 * MIB,
            "row_group_selection": ROW_GROUP_SELECTION_CALIBRATED,
        },
    ]
)

TIMING_FIELDS = [
    "encoded_bytes",
    "encoded_bytes_per_event",
    "compressed_ratio_vs_payload",
    "compressed_ratio_vs_row_json",
    "encode_wall_s",
    "encode_us_per_event",
    "checksum_compute_wall_s",
    "checksum_verify_wall_s",
    "checksum_us_per_event",
    "decode_only_wall_s",
    "decode_only_us_per_event",
    "decode_wall_s",
    "decode_us_per_event",
    "encoded_mb_per_s",
    "decode_encoded_mb_per_s",
    "payload_mb_per_s",
    "max_rss_bytes",
]

ROWLOG_FIELDS = [
    "total_bytes_per_event",
    "heap_plus_toast_per_event",
    "table_size_per_event",
    "index_bytes_per_event",
    "database_size_delta_per_event",
    "properties_pg_column_size_avg",
    "encode_cpu_us_per_event",
    "serialize_row_cpu_us_per_event",
    "insert_wall_us_per_event",
    "insert_net_wall_us_per_event",
    "scan_copy_out_us_per_event",
    "scan_net_us_per_event",
    "roundtrip_rows",
    "max_rss_bytes",
]


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def log(out: Path, message: str) -> None:
    line = f"[{now_iso()}] {message}"
    print(line, flush=True)
    raw = out / "raw"
    raw.mkdir(parents=True, exist_ok=True)
    with open(raw / "progress.log", "a", encoding="utf-8") as handle:
        handle.write(line + "\n")


def load_jsonl(path: Path) -> list[dict]:
    if not path.exists():
        return []
    records = []
    with open(path, encoding="utf-8") as handle:
        for line in handle:
            if line.strip():
                records.append(json.loads(line))
    return records


def append_jsonl(path: Path, record: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a", encoding="utf-8") as handle:
        handle.write(json.dumps(record, sort_keys=True, ensure_ascii=False) + "\n")
        handle.flush()


def bracket_keys(records: list[dict], stage: str) -> set[tuple]:
    return {
        (record["distribution"], record["variant"], record.get("run"))
        for record in records
        if record.get("stage") == stage
    }


def schema_matches(schema: pa.Schema, expected: pa.Schema = fixture.SCHEMA) -> bool:
    if len(schema) != len(expected):
        return False
    for field, exp in zip(schema, expected):
        if field.name != exp.name or field.type != exp.type:
            return False
    return True


def max_rss_bytes() -> int:
    value = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return int(value if sys.platform == "darwin" else value * 1024)


def dir_size(path: Path) -> int:
    if not path.exists():
        return 0
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())


def disk_free(path: Path) -> int:
    return shutil.disk_usage(path).free


def timed(fn):
    start = time.perf_counter_ns()
    result = fn()
    return result, (time.perf_counter_ns() - start) / 1e9


class TimedSource:
    """Measure fixture-batch generation time so streaming codec timings exclude it."""

    def __init__(self, iterable):
        self._iterator = iter(iterable)
        self.elapsed_ns = 0

    def __iter__(self):
        return self

    def __next__(self):
        start = time.perf_counter_ns()
        try:
            return next(self._iterator)
        finally:
            self.elapsed_ns += time.perf_counter_ns() - start


def variant_config_dict(vdef: dict) -> dict:
    out = {}
    for key, value in vdef.items():
        if key == "config":
            out["config"] = asdict(value)
        else:
            out[key] = value
    return out


def harness_source_hash() -> str:
    hasher = hashlib.sha256()
    for path in sorted(ROOT.rglob("*")):
        if not path.is_file() or "__pycache__" in path.parts:
            continue
        if path.suffix not in (".py", ".md", ".txt", ".json", ".toml", ".cfg"):
            continue
        rel = path.relative_to(REPO_ROOT).as_posix()
        hasher.update(rel.encode("utf-8"))
        hasher.update(b"\0")
        hasher.update(path.read_bytes())
        hasher.update(b"\0")
    return hasher.hexdigest()


def config_payload(args) -> dict:
    return {
        "experiment": "EXP-002",
        "run_id": Path(args.out_dir).name,
        "created_at": now_iso(),
        "cli_args": vars(args),
        "harness_source_sha256": harness_source_hash(),
        "timing_variants": [variant_config_dict(v) for v in TIMING_VARIANTS],
        "full_variants": [variant_config_dict(v) for v in FULL_VARIANTS],
        "block_configs": BLOCK_CONFIGS,
        "fixture": {
            "seed": fixture.SEED,
            "clock_anchor_us": fixture.CLOCK_ANCHOR_US,
            "clock_anchor_utc": (
                EPOCH + timedelta(microseconds=fixture.CLOCK_ANCHOR_US)
            ).isoformat(),
            "occurred_step_us": fixture.OCCURRED_STEP_US,
            "distributions": fixture.DISTRIBUTIONS,
            "template_pool_sizes": fixture.TEMPLATE_POOL_SIZES,
            "schema": [
                {"name": f.name, "type": str(f.type), "nullable": f.nullable}
                for f in fixture.SCHEMA
            ],
        },
        "timing": {
            "runs": args.runs,
            "row_count": args.timing_n,
            "fixture_construction": "excluded from timed operations",
            "decode_definition": (
                "external SHA-256 verification timed separately and added to decode-only wall "
                "time; composite decode_wall_s = checksum_verify_wall_s + decode_only_wall_s"
            ),
            "percentiles": "nearest-rank; n=5 so p95 equals max (sample-size caveat)",
            "threading": (
                "single-threaded codec CPU: Arrow cpu/io pools set to 1 and Parquet reads "
                "use_threads=False; fixture construction excluded"
            ),
        },
        "full": {
            "row_count": args.full_n,
            "runs_per_variant": 1,
            "stream_batch_size": FULL_SOURCE_BATCH_SIZE,
            "stream_decode_batch_size": STREAM_BATCH_SIZE,
            "ipc_batch_size": IPC_FULL_BATCH_SIZE,
            "notes": (
                "single streaming pass per variant/distribution; zstd3 rg65536 and ipc zstd3 "
                "round-trip verified; levels 1/6, rg131072 and ipc uncompressed are size-only "
                "at 1M (round-trip/determinism at 100k x5); encode wall excludes fixture batch "
                "generation and SHA-256 computation, includes file write; decode includes SHA verify"
            ),
        },
        "blocks": {
            "row_count": args.full_n,
            "zstd_level": 3,
            "targets": {"block64MiB": 64 * MIB, "block256MiB": 256 * MIB},
            "fixed_row_group_size": 65536,
            "calibrated_fixed_configs": [
                c
                for c in BLOCK_CONFIGS
                if c["row_group_selection"] == ROW_GROUP_SELECTION_CALIBRATED
            ],
        },
        "rowlog": {
            "row_count": args.pg_n,
            "runs": args.pg_runs,
            "pg_container": args.pg_container,
            "pg_port": args.pg_port,
            "method": (
                "direct COPY into a fresh-schema non-partitioned table shaped from events.events "
                "DDL (same columns/checks/PK/2 B-tree indexes, fillfactor=100); scan via COPY TO "
                "STDOUT to /dev/null; not the Rust ingest engine; partitioning/dedupe/signals excluded"
            ),
        },
        "limits": {
            "temp_budget_bytes": TEMP_BUDGET_BYTES,
            "no_cargo_builds": True,
            "no_production_code_changes": True,
        },
    }


def ensure_out_and_config(out: Path, args) -> dict:
    (out / "raw").mkdir(parents=True, exist_ok=True)
    (out / "query-plans").mkdir(parents=True, exist_ok=True)
    config_path = out / "config.json"
    if not config_path.exists():
        config = config_payload(args)
        config_path.write_text(json.dumps(config, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    else:
        config = json.loads(config_path.read_text(encoding="utf-8"))
    commands = out / "raw" / "commands.log"
    with open(commands, "a", encoding="utf-8") as handle:
        handle.write(f"[{now_iso()}] {' '.join([sys.executable, *sys.argv])}\n")
    return config


class TempWorkdir:
    def __init__(self, stage: str):
        base = os.environ.get("EXP002_TMP_DIR") or tempfile.gettempdir()
        self.root = Path(tempfile.mkdtemp(prefix=f"exp002-{stage}-", dir=base))
        self.peak = 0

    def measure_peak(self) -> int:
        self.peak = max(self.peak, dir_size(self.root))
        return self.peak

    def cleanup(self) -> None:
        shutil.rmtree(self.root, ignore_errors=True)


def measure_fixture_record(distribution: str, table: pa.Table) -> dict:
    n = table.num_rows
    target = fixture.DISTRIBUTIONS[distribution]
    lengths = pc.binary_length(table.column("properties"))
    mm = pc.min_max(lengths).as_py()
    mean = pc.mean(lengths).as_py()
    sample_n = min(1000, n)
    sample_rows = rowlog.table_to_rows(table.slice(0, sample_n))
    row_json_total = sum(len(rowlog.serialize_row(row)) for row in sample_rows)
    return {
        "stage": "fixture",
        "distribution": distribution,
        "variant": "fixture",
        "run": 1,
        "row_count": n,
        "raw_payload_bytes_per_event": target,
        "properties_bytes_min": int(mm["min"]),
        "properties_bytes_max": int(mm["max"]),
        "properties_bytes_mean": float(mean),
        "arrow_uncompressed_bytes_per_event": table.nbytes / n,
        "row_json_bytes_per_event_sample": row_json_total / sample_n,
        "row_json_sample_rows": sample_n,
        "logical_digest": fixture.logical_digest(table),
        "timestamp": now_iso(),
    }


def measure_timing_variant(table: pa.Table, vdef: dict, fixture_record: dict) -> dict:
    n = table.num_rows
    target = fixture.DISTRIBUTIONS[fixture_record["distribution"]]
    row_json_bpe = fixture_record["row_json_bytes_per_event_sample"]
    if vdef["codec"] == "parquet":
        cfg = vdef["config"]
        data, encode_s = timed(lambda: codecs.parquet_encode_bytes(table, cfg))
        sha, checksum_compute_s = timed(lambda: codecs.sha256_bytes(data))
        _, checksum_verify_s = timed(lambda: codecs.verify_checksum(data, sha))
        decoded, decode_only_s = timed(lambda: codecs.parquet_decode_bytes(data))
    else:
        compression = vdef["compression"]
        level = vdef["level"]
        data, encode_s = timed(
            lambda: codecs.ipc_encode_bytes(table, compression=compression, level=level)
        )
        sha, checksum_compute_s = timed(lambda: codecs.sha256_bytes(data))
        _, checksum_verify_s = timed(lambda: codecs.verify_checksum(data, sha))
        decoded, decode_only_s = timed(lambda: codecs.ipc_decode_bytes(data))
    decode_s = checksum_verify_s + decode_only_s
    size = len(data)
    schema_ok = schema_matches(decoded.schema)
    roundtrip_ok = fixture.tables_logically_equal(table, decoded)
    record = {
        "stage": "timing",
        "distribution": fixture_record["distribution"],
        "variant": vdef["variant"],
        "run": None,
        "row_count": n,
        "raw_payload_bytes_per_event": target,
        "row_json_bytes_per_event_sample": row_json_bpe,
        "encoded_bytes": size,
        "encoded_bytes_per_event": size / n,
        "compressed_ratio_vs_payload": (size / n) / target,
        "compressed_ratio_vs_row_json": (size / n) / row_json_bpe,
        "encode_wall_s": encode_s,
        "encode_us_per_event": encode_s * 1e6 / n,
        "checksum_compute_wall_s": checksum_compute_s,
        "checksum_verify_wall_s": checksum_verify_s,
        "checksum_us_per_event": checksum_verify_s * 1e6 / n,
        "decode_only_wall_s": decode_only_s,
        "decode_only_us_per_event": decode_only_s * 1e6 / n,
        "decode_wall_s": decode_s,
        "decode_us_per_event": decode_s * 1e6 / n,
        "encoded_mb_per_s": size / encode_s / 1e6 if encode_s else 0.0,
        "decode_encoded_mb_per_s": size / decode_s / 1e6 if decode_s else 0.0,
        "payload_mb_per_s": (n * target) / encode_s / 1e6 if encode_s else 0.0,
        "sha256": sha,
        "schema_ok": schema_ok,
        "roundtrip_ok": roundtrip_ok,
        "max_rss_bytes": max_rss_bytes(),
        "temp_peak_bytes": 0,
        "disk_free_bytes": disk_free(ROOT),
        "timestamp": now_iso(),
    }
    if not (schema_ok and roundtrip_ok):
        raise CodecError(
            f"round-trip check failed for {record['distribution']} {vdef['variant']}"
        )
    return record


def run_timing_stage(out: Path, args, config: dict) -> None:
    measures_path = out / "raw" / "measures.jsonl"
    records = load_jsonl(measures_path)
    done = bracket_keys(records, "timing")
    fixture_done = bracket_keys(records, "fixture")
    work = TempWorkdir("timing")
    log(out, f"timing stage start: N={args.timing_n}, runs={args.runs}, temp={work.root}")
    try:
        for distribution in fixture.DISTRIBUTIONS:
            need_fixture = (distribution, "fixture", 1) not in fixture_done
            need_runs = [
                run
                for run in range(1, args.runs + 1)
                if any(
                    (distribution, vdef["variant"], run) not in done
                    for vdef in TIMING_VARIANTS
                )
            ]
            if not need_fixture and not need_runs:
                log(out, f"timing skip {distribution} (already complete)")
                continue
            start = time.perf_counter()
            table = fixture.table(distribution, args.timing_n)
            generation_s = time.perf_counter() - start
            log(
                out,
                f"timing fixture {distribution}: {table.num_rows} rows in {generation_s:.2f}s",
            )
            if need_fixture:
                record = measure_fixture_record(distribution, table)
                append_jsonl(measures_path, record)
                fixture_record = record
            else:
                fixture_record = next(
                    r
                    for r in load_jsonl(measures_path)
                    if r.get("stage") == "fixture" and r.get("distribution") == distribution
                )
            for run in need_runs:
                for vdef in TIMING_VARIANTS:
                    key = (distribution, vdef["variant"], run)
                    if key in done:
                        continue
                    record = measure_timing_variant(table, vdef, fixture_record)
                    record["run"] = run
                    append_jsonl(measures_path, record)
                    done.add(key)
                    log(
                        out,
                        f"timing {distribution} {vdef['variant']} run {run}/{args.runs}: "
                        f"{record['encoded_bytes_per_event']:.1f} B/ev, "
                        f"enc {record['encode_us_per_event']:.2f} us/ev, "
                        f"dec {record['decode_us_per_event']:.2f} us/ev",
                    )
            del table
            gc.collect()
    finally:
        work.cleanup()
    log(out, "timing stage complete")


def validate_parquet_metadata(path: Path, distribution: str, n: int, rg_size: int) -> dict:
    meta = codecs.parquet_metadata(path)
    stats = codecs.row_group_statistics(path)
    expected_rgs = (n + rg_size - 1) // rg_size
    rows_ok = meta.num_rows == n
    rg_count_ok = meta.num_row_groups == expected_rgs
    occurred_ok = True
    nulls_ok = True
    stats_present = True
    non_nullable = {f.name for f in fixture.SCHEMA if not f.nullable}
    for rg_index in range(meta.num_row_groups):
        rg = meta.row_group(rg_index)
        start = rg_index * rg_size
        rows = rg.num_rows
        if rows <= 0 or start + rows > n:
            rows_ok = False
            continue
        expected_min = EPOCH + timedelta(
            microseconds=fixture.CLOCK_ANCHOR_US + start * fixture.OCCURRED_STEP_US
        )
        expected_max = EPOCH + timedelta(
            microseconds=fixture.CLOCK_ANCHOR_US + (start + rows - 1) * fixture.OCCURRED_STEP_US
        )
        entry = stats[rg_index]
        for field in fixture.SCHEMA:
            col = entry.get(field.name)
            if col is None or col.get("null_count") is None:
                stats_present = False
        occ = entry.get("occurred_at")
        if occ is None or occ["min"] != expected_min or occ["max"] != expected_max:
            occurred_ok = False
        if occ is not None and occ["null_count"] != 0:
            nulls_ok = False
        for name in non_nullable:
            col = entry.get(name)
            if col is not None and col.get("null_count") != 0:
                nulls_ok = False
    passed = rows_ok and rg_count_ok and occurred_ok and nulls_ok and stats_present
    return {
        "expected_row_groups": expected_rgs,
        "actual_row_groups": meta.num_row_groups,
        "rows_ok": rows_ok,
        "row_group_count_ok": rg_count_ok,
        "all_columns_have_stats": stats_present,
        "occurred_at_minmax_per_rg_ok": occurred_ok,
        "null_counts_ok": nulls_ok,
        "passed": passed,
    }


def measure_pruning(path: Path, n: int, rg_size: int) -> dict:
    target_index = n // 2
    target_us = fixture.CLOCK_ANCHOR_US + target_index * fixture.OCCURRED_STEP_US
    target_dt = EPOCH + timedelta(microseconds=target_us)
    selected_time = codecs.prune_row_groups(path, [("occurred_at", "==", target_dt)])
    selected_range = codecs.prune_row_groups(path, [("occurred_at", ">=", target_dt)])
    selected_type = codecs.prune_row_groups(path, [("event_type", "==", "product_viewed")])
    filtered, filtered_s = timed(
        lambda: codecs.parquet_decode_file(path, filters=[("occurred_at", "==", target_dt)])
    )
    filtered_rows = filtered.num_rows
    filtered_ok = False
    if filtered_rows == 1:
        row_dt = filtered.column("occurred_at")[0].as_py()
        props_len = len(filtered.column("properties")[0].as_py().encode("utf-8"))
        filtered_ok = row_dt == target_dt and props_len > 0
    total_rgs = (n + rg_size - 1) // rg_size
    return {
        "target_index": target_index,
        "target_occurred_at": target_dt.isoformat(),
        "total_row_groups": total_rgs,
        "row_groups_selected_time_eq": len(selected_time),
        "selected_time_eq_indices_sample": selected_time[:10],
        "row_groups_selected_time_ge": len(selected_range),
        "row_groups_selected_event_type_eq": len(selected_type),
        "filtered_read_rows": filtered_rows,
        "filtered_read_ok": bool(filtered_ok),
        "filtered_read_wall_s": filtered_s,
        "filtered_read_wall_ms": filtered_s * 1e3,
    }


def verify_parquet_stream(path: Path, distribution: str, n: int) -> dict:
    with pa.OSFile(str(path), "rb") as handle:
        schema = pq.ParquetFile(handle).schema_arrow
    schema_ok = schema_matches(schema)
    expected_iter = fixture.iter_batches(distribution, n, STREAM_BATCH_SIZE)
    decoded_iter = codecs.parquet_iter_batches(path, batch_size=STREAM_BATCH_SIZE)
    rows = 0
    batches = 0
    ok = schema_ok
    decode_ns = 0
    while True:
        start = time.perf_counter_ns()
        try:
            decoded = next(decoded_iter)
        except StopIteration:
            decoded = None
        finally:
            decode_ns += time.perf_counter_ns() - start
        expected = next(expected_iter, None)
        if expected is None and decoded is None:
            break
        if expected is None or decoded is None:
            ok = False
            break
        if not fixture.record_batches_logically_equal(expected, decoded):
            ok = False
            break
        rows += expected.num_rows
        batches += 1
    if rows != n:
        ok = False
    return {
        "schema_ok": schema_ok,
        "roundtrip_ok": ok,
        "rows_checked": rows,
        "batches_checked": batches,
        "decode_only_wall_s": decode_ns / 1e9,
    }


def verify_ipc_stream(path: Path, distribution: str, n: int) -> dict:
    expected_iter = fixture.iter_batches(distribution, n, IPC_FULL_BATCH_SIZE)
    rows = 0
    batches = 0
    decode_ns = 0
    with pa.OSFile(str(path), "rb") as source:
        reader = pa.ipc.open_file(source)
        schema_ok = schema_matches(reader.schema)
        ok = schema_ok
        for index in range(reader.num_record_batches):
            start = time.perf_counter_ns()
            decoded = reader.get_batch(index)
            decode_ns += time.perf_counter_ns() - start
            expected = next(expected_iter, None)
            if expected is None or not fixture.record_batches_logically_equal(expected, decoded):
                ok = False
                break
            rows += expected.num_rows
            batches += 1
        if next(expected_iter, None) is not None:
            ok = False
    if rows != n:
        ok = False
    return {
        "schema_ok": schema_ok,
        "roundtrip_ok": ok,
        "rows_checked": rows,
        "batches_checked": batches,
        "decode_only_wall_s": decode_ns / 1e9,
    }


def fixture_stream_digest(distribution: str, n: int) -> str:
    h = hashlib.sha256()
    for batch in fixture.iter_batches(distribution, n, FULL_SOURCE_BATCH_SIZE):
        h.update(bytes.fromhex(fixture.logical_digest(batch)))
    return h.hexdigest()


def run_full_parquet(
    path: Path,
    distribution: str,
    n: int,
    vdef: dict,
    compute_digest: bool,
    verify_roundtrip: bool,
    stats_and_prune: bool,
) -> dict:
    target = fixture.DISTRIBUTIONS[distribution]
    cfg = vdef["config"]
    rows_seen = 0

    def source():
        nonlocal rows_seen
        for batch in fixture.iter_batches(distribution, n, FULL_SOURCE_BATCH_SIZE):
            rows_seen += batch.num_rows
            yield batch

    timed_source = TimedSource(source())
    info, encode_total_s = timed(
        lambda: codecs.parquet_encode_file(
            timed_source, cfg, path, schema=fixture.SCHEMA, compute_sha=False
        )
    )
    if rows_seen != n:
        raise CodecError(f"fixture row count {rows_seen} != {n}")
    fixture_gen_s = timed_source.elapsed_ns / 1e9
    encode_s = max(0.0, encode_total_s - fixture_gen_s)
    size = info["size_bytes"]
    sha, checksum_compute_s = timed(lambda: codecs.sha256_file(path))
    stream_digest = None
    digest_s = None
    if compute_digest:
        stream_digest, digest_s = timed(lambda: fixture_stream_digest(distribution, n))
    record = {
        "stage": "full",
        "distribution": distribution,
        "variant": vdef["variant"],
        "run": 1,
        "row_count": n,
        "raw_payload_bytes_per_event": target,
        "encoded_bytes": size,
        "encoded_bytes_per_event": size / n,
        "compressed_ratio_vs_payload": (size / n) / target,
        "encode_wall_s": encode_s,
        "encode_us_per_event": encode_s * 1e6 / n,
        "encode_wall_s_incl_fixture_generation": encode_total_s,
        "fixture_generation_excluded_wall_s": fixture_gen_s,
        "encode_includes_file_write": True,
        "encode_timing_valid": True,
        "checksum_compute_wall_s": checksum_compute_s,
        "checksum_compute_us_per_event": checksum_compute_s * 1e6 / n,
        "encoded_mb_per_s": size / encode_s / 1e6 if encode_s else 0.0,
        "payload_mb_per_s": (n * target) / encode_s / 1e6 if encode_s else 0.0,
        "sha256": sha,
        "verification": "file_encode_size_sha_no_roundtrip",
        "roundtrip_ok": None,
        "schema_ok": None,
        "fixture_stream_digest": stream_digest,
        "fixture_digest_wall_s": digest_s,
        "fixture_stream_digest_batch_size": FULL_SOURCE_BATCH_SIZE if compute_digest else None,
    }
    if stats_and_prune:
        metadata_checks = validate_parquet_metadata(path, distribution, n, cfg.row_group_size)
        pruning = measure_pruning(path, n, cfg.row_group_size)
        record["metadata_checks"] = metadata_checks
        record["pruning"] = pruning
        if not metadata_checks["passed"]:
            raise CodecError(f"parquet metadata stats check failed for {distribution}")
        if not pruning["filtered_read_ok"]:
            raise CodecError(f"parquet pruning filtered read failed for {distribution}")
    if verify_roundtrip:
        _, verify_s = timed(lambda: codecs.verify_file_checksum(path, sha))
        result = verify_parquet_stream(path, distribution, n)
        decode_only_s = result["decode_only_wall_s"]
        decode_s = verify_s + decode_only_s
        record.update(
            {
                "verification": "file_encode_size_sha_stream_roundtrip",
                "checksum_verify_wall_s": verify_s,
                "checksum_us_per_event": verify_s * 1e6 / n,
                "decode_only_wall_s": decode_only_s,
                "decode_only_us_per_event": decode_only_s * 1e6 / n,
                "decode_wall_s": decode_s,
                "decode_us_per_event": decode_s * 1e6 / n,
                "decode_encoded_mb_per_s": size / decode_s / 1e6 if decode_s else 0.0,
                "schema_ok": result["schema_ok"],
                "roundtrip_ok": result["roundtrip_ok"],
                "rows_checked": result["rows_checked"],
                "batches_checked": result["batches_checked"],
            }
        )
        if not (result["schema_ok"] and result["roundtrip_ok"]):
            raise CodecError(f"full parquet roundtrip failed for {distribution} {vdef['variant']}")
    else:
        record.update(
            {
                "checksum_verify_wall_s": None,
                "checksum_us_per_event": None,
                "decode_only_wall_s": None,
                "decode_only_us_per_event": None,
                "decode_wall_s": None,
                "decode_us_per_event": None,
                "decode_encoded_mb_per_s": None,
            }
        )
    return record


def run_full_ipc(
    path: Path,
    distribution: str,
    n: int,
    vdef: dict,
    count_only: bool,
) -> dict:
    target = fixture.DISTRIBUTIONS[distribution]
    compression = vdef["compression"]
    level = vdef["level"]
    if count_only:
        source = TimedSource(
            fixture.iter_batches(distribution, n, FULL_SOURCE_BATCH_SIZE)
        )
        size, encode_total_s = timed(
            lambda: codecs.ipc_encode_count(
                source, compression=compression, level=level, schema=fixture.SCHEMA
            )
        )
        fixture_gen_s = source.elapsed_ns / 1e9
        encode_s = max(0.0, encode_total_s - fixture_gen_s)
        return {
            "stage": "full",
            "distribution": distribution,
            "variant": vdef["variant"],
            "run": 1,
            "row_count": n,
            "raw_payload_bytes_per_event": target,
            "encoded_bytes": size,
            "encoded_bytes_per_event": size / n,
            "compressed_ratio_vs_payload": (size / n) / target,
            "encode_wall_s": encode_s,
            "encode_us_per_event": encode_s * 1e6 / n,
            "encode_wall_s_incl_fixture_generation": encode_total_s,
            "fixture_generation_excluded_wall_s": fixture_gen_s,
            "encode_includes_file_write": False,
            "encode_timing_valid": False,
            "checksum_compute_wall_s": None,
            "checksum_compute_us_per_event": None,
            "encoded_mb_per_s": size / encode_s / 1e6 if encode_s else 0.0,
            "payload_mb_per_s": (n * target) / encode_s / 1e6 if encode_s else 0.0,
            "sha256": None,
            "verification": "size_only_counting_sink_no_disk_file",
            "roundtrip_ok": None,
            "schema_ok": None,
            "checksum_verify_wall_s": None,
            "decode_only_wall_s": None,
            "decode_wall_s": None,
            "decode_us_per_event": None,
        }
    source = TimedSource(fixture.iter_batches(distribution, n, IPC_FULL_BATCH_SIZE))

    def encode():
        return codecs.ipc_encode_file(
            source,
            path,
            compression=compression,
            level=level,
            schema=fixture.SCHEMA,
            compute_sha=False,
        )

    info, encode_total_s = timed(encode)
    fixture_gen_s = source.elapsed_ns / 1e9
    encode_s = max(0.0, encode_total_s - fixture_gen_s)
    size = info["size_bytes"]
    sha, checksum_compute_s = timed(lambda: codecs.sha256_file(path))
    _, verify_s = timed(lambda: codecs.verify_file_checksum(path, sha))
    result = verify_ipc_stream(path, distribution, n)
    decode_only_s = result["decode_only_wall_s"]
    decode_s = verify_s + decode_only_s
    if not (result["schema_ok"] and result["roundtrip_ok"]):
        raise CodecError(f"full IPC roundtrip failed for {distribution} {vdef['variant']}")
    return {
        "stage": "full",
        "distribution": distribution,
        "variant": vdef["variant"],
        "run": 1,
        "row_count": n,
        "raw_payload_bytes_per_event": target,
        "encoded_bytes": size,
        "encoded_bytes_per_event": size / n,
        "compressed_ratio_vs_payload": (size / n) / target,
        "encode_wall_s": encode_s,
        "encode_us_per_event": encode_s * 1e6 / n,
        "encode_wall_s_incl_fixture_generation": encode_total_s,
        "fixture_generation_excluded_wall_s": fixture_gen_s,
        "encode_includes_file_write": True,
        "encode_timing_valid": True,
        "checksum_compute_wall_s": checksum_compute_s,
        "checksum_compute_us_per_event": checksum_compute_s * 1e6 / n,
        "encoded_mb_per_s": size / encode_s / 1e6 if encode_s else 0.0,
        "payload_mb_per_s": (n * target) / encode_s / 1e6 if encode_s else 0.0,
        "sha256": sha,
        "verification": "file_encode_size_sha_stream_roundtrip",
        "checksum_verify_wall_s": verify_s,
        "checksum_us_per_event": verify_s * 1e6 / n,
        "decode_only_wall_s": decode_only_s,
        "decode_only_us_per_event": decode_only_s * 1e6 / n,
        "decode_wall_s": decode_s,
        "decode_us_per_event": decode_s * 1e6 / n,
        "decode_encoded_mb_per_s": size / decode_s / 1e6 if decode_s else 0.0,
        "schema_ok": result["schema_ok"],
        "roundtrip_ok": result["roundtrip_ok"],
        "rows_checked": result["rows_checked"],
        "batches_checked": result["batches_checked"],
    }


def run_full_stage(out: Path, args, config: dict) -> None:
    measures_path = out / "raw" / "measures.jsonl"
    records = load_jsonl(measures_path)
    done = bracket_keys(records, "full")
    work = TempWorkdir("full")
    log(out, f"full stage start: N={args.full_n}, temp={work.root}")
    try:
        for distribution in fixture.DISTRIBUTIONS:
            for vdef in FULL_VARIANTS:
                key = (distribution, vdef["variant"], 1)
                if key in done:
                    continue
                if dir_size(work.root) > 0:
                    shutil.rmtree(work.root)
                    work.root.mkdir(parents=True, exist_ok=True)
                if disk_free(work.root) < 2 * 1024 * 1024 * 1024:
                    raise CodecError("insufficient free disk before full encode (<2 GiB)")
                path = work.root / f"{distribution}_{vdef['variant']}.bin"
                temp_peak = 0
                try:
                    if vdef["codec"] == "parquet":
                        record = run_full_parquet(
                            path,
                            distribution,
                            args.full_n,
                            vdef,
                            compute_digest=vdef.get("compute_digest", False),
                            verify_roundtrip=vdef.get("roundtrip", False),
                            stats_and_prune=vdef.get("stats_and_prune", False),
                        )
                    else:
                        record = run_full_ipc(
                            path,
                            distribution,
                            args.full_n,
                            vdef,
                            count_only=vdef.get("count_only", False),
                        )
                    temp_peak = work.measure_peak()
                finally:
                    if path.exists():
                        path.unlink()
                temp_peak = max(temp_peak, work.measure_peak())
                record["temp_peak_bytes"] = temp_peak
                record["max_rss_bytes"] = max_rss_bytes()
                record["disk_free_bytes"] = disk_free(ROOT)
                record["temp_cleaned"] = not path.exists()
                record["timestamp"] = now_iso()
                append_jsonl(measures_path, record)
                done.add(key)
                log(
                    out,
                    f"full {distribution} {vdef['variant']}: "
                    f"{record['encoded_bytes_per_event']:.1f} B/ev, "
                    f"enc {record['encode_us_per_event']:.2f} us/ev, "
                    f"verify={record.get('verification')}, temp_peak={temp_peak}",
                )
                gc.collect()
    finally:
        work.cleanup()
    log(out, "full stage complete")


def run_blocks_stage(out: Path, args, config: dict) -> None:
    measures_path = out / "raw" / "measures.jsonl"
    blocks_path = out / "raw" / "blocks.jsonl"
    records = load_jsonl(measures_path)
    done = bracket_keys(records, "blocks")
    work = TempWorkdir("blocks")
    log(out, f"blocks stage start: N={args.full_n}, temp={work.root}")
    try:
        for bcfg in BLOCK_CONFIGS:
            distribution = bcfg["distribution"]
            variant = bcfg["variant"]
            key = (distribution, variant, 1)
            if key in done:
                continue
            if dir_size(work.root) > 0:
                shutil.rmtree(work.root)
                work.root.mkdir(parents=True, exist_ok=True)
            if disk_free(work.root) < 2 * 1024 * 1024 * 1024:
                raise CodecError("insufficient free disk before block encode (<2 GiB)")
            cfg = codecs.ParquetConfig(
                zstd_level=3, row_group_size=bcfg["row_group_size"]
            )
            block_dir = work.root / f"{distribution}_{variant}"
            timed_source = TimedSource(
                fixture.iter_batches(distribution, args.full_n, FULL_SOURCE_BATCH_SIZE)
            )
            blocks, encode_total_s = timed(
                lambda: codecs.parquet_encode_blocks(
                    timed_source,
                    cfg,
                    target_uncompressed_bytes=bcfg["target_bytes"],
                    workdir=block_dir,
                    schema=fixture.SCHEMA,
                    compute_sha=False,
                )
            )
            fixture_gen_s = timed_source.elapsed_ns / 1e9
            encode_s = max(0.0, encode_total_s - fixture_gen_s)
            try:
                sha_compute_s = 0.0
                for block in blocks:
                    path = Path(block["path"])
                    block_sha, sha_s = timed(lambda p=path: codecs.sha256_file(p))
                    sha_compute_s += sha_s
                    block["sha256"] = block_sha
                block_details = []
                metadata_ok = True
                sha_ok = True
                schema_ok = True
                verify_s = 0.0
                decode_only_s = 0.0
                expected_iter = fixture.iter_batches(
                    distribution, args.full_n, bcfg["row_group_size"]
                )
                rows_checked = 0
                batches_checked = 0
                roundtrip_ok = True
                for index, block in enumerate(blocks):
                    path = Path(block["path"])
                    meta = codecs.parquet_metadata(path)
                    rg_rows = [
                        meta.row_group(i).num_rows for i in range(meta.num_row_groups)
                    ]
                    block_meta_ok = (
                        meta.num_row_groups == block["row_groups"]
                        and sum(rg_rows) == block["row_count"]
                        and all(0 < value <= bcfg["row_group_size"] for value in rg_rows)
                    )
                    metadata_ok = metadata_ok and block_meta_ok
                    _, verify_block_s = timed(
                        lambda p=path, s=block["sha256"]: codecs.verify_file_checksum(p, s)
                    )
                    verify_s += verify_block_s
                    sha_ok = sha_ok and path.stat().st_size == block["size_bytes"]
                    with pa.OSFile(str(path), "rb") as handle:
                        schema = pq.ParquetFile(handle).schema_arrow
                    schema_ok = schema_ok and schema_matches(schema)

                    def decode_block(p=path, rg=bcfg["row_group_size"]):
                        return list(codecs.parquet_iter_batches(p, batch_size=rg))

                    decoded_batches, block_decode_s = timed(decode_block)
                    decode_only_s += block_decode_s
                    for decoded in decoded_batches:
                        expected = next(expected_iter, None)
                        if expected is None or not fixture.record_batches_logically_equal(
                            expected, decoded
                        ):
                            roundtrip_ok = False
                            break
                        rows_checked += decoded.num_rows
                        batches_checked += 1
                    if not roundtrip_ok:
                        break
                    block_details.append(
                        {
                            "stage": "block",
                            "distribution": distribution,
                            "variant": variant,
                            "target_bytes": bcfg["target_bytes"],
                            "row_group_size": bcfg["row_group_size"],
                            "block_index": index,
                            "row_count": block["row_count"],
                            "row_groups": block["row_groups"],
                            "metadata_row_groups": meta.num_row_groups,
                            "metadata_row_group_rows": rg_rows,
                            "metadata_ok": block_meta_ok,
                            "uncompressed_bytes": block["uncompressed_bytes"],
                            "size_bytes": block["size_bytes"],
                            "sha256": block["sha256"],
                            "target_met": block["uncompressed_bytes"]
                            <= bcfg["target_bytes"],
                        }
                    )
                trailing = next(expected_iter, None)
                if trailing is not None:
                    roundtrip_ok = False
                if rows_checked != args.full_n:
                    roundtrip_ok = False
                total_rows = sum(block["row_count"] for block in blocks)
                if total_rows != args.full_n:
                    roundtrip_ok = False
                if not (roundtrip_ok and schema_ok and metadata_ok and sha_ok):
                    raise CodecError(
                        f"block verification failed for {distribution} {variant}: "
                        f"rt={roundtrip_ok} schema={schema_ok} meta={metadata_ok} sha={sha_ok}"
                    )
                total_compressed = sum(block["size_bytes"] for block in blocks)
                uncompressed = [block["uncompressed_bytes"] for block in blocks]
                compressed = [block["size_bytes"] for block in blocks]
                temp_peak = work.measure_peak()
                decode_s = verify_s + decode_only_s
                target_met = all(
                    block["uncompressed_bytes"] <= bcfg["target_bytes"] for block in blocks
                )
                record = {
                    "stage": "blocks",
                    "distribution": distribution,
                    "variant": variant,
                    "run": 1,
                    "row_count": args.full_n,
                    "raw_payload_bytes_per_event": fixture.DISTRIBUTIONS[distribution],
                    "row_group_size": bcfg["row_group_size"],
                    "row_group_selection": bcfg["row_group_selection"],
                    "target_bytes": bcfg["target_bytes"],
                    "zstd_level": 3,
                    "block_count": len(blocks),
                    "block_row_groups": sum(block["row_groups"] for block in blocks),
                    "total_compressed_bytes": total_compressed,
                    "compressed_bytes_per_event": total_compressed / args.full_n,
                    "compressed_ratio_vs_payload": (
                        total_compressed / args.full_n
                    )
                    / fixture.DISTRIBUTIONS[distribution],
                    "total_arrow_uncompressed_bytes": sum(uncompressed),
                    "arrow_uncompressed_bytes_per_event": sum(uncompressed) / args.full_n,
                    "block_uncompressed_bytes_min": min(uncompressed),
                    "block_uncompressed_bytes_max": max(uncompressed),
                    "block_uncompressed_bytes_mean": statistics.mean(uncompressed),
                    "block_compressed_bytes_min": min(compressed),
                    "block_compressed_bytes_max": max(compressed),
                    "block_compressed_bytes_mean": statistics.mean(compressed),
                    "target_met": target_met,
                    "target_required": bcfg["row_group_selection"]
                    == ROW_GROUP_SELECTION_CALIBRATED,
                    "encode_wall_s": encode_s,
                    "encode_us_per_event": encode_s * 1e6 / args.full_n,
                    "encode_wall_s_incl_fixture_generation": encode_total_s,
                    "fixture_generation_excluded_wall_s": fixture_gen_s,
                    "encode_includes_file_write": True,
                    "checksum_compute_wall_s": sha_compute_s,
                    "checksum_compute_us_per_event": sha_compute_s * 1e6 / args.full_n,
                    "checksum_verify_wall_s": verify_s,
                    "decode_only_wall_s": decode_only_s,
                    "decode_wall_s": decode_s,
                    "decode_us_per_event": decode_s * 1e6 / args.full_n,
                    "rows_checked": rows_checked,
                    "batches_checked": batches_checked,
                    "roundtrip_ok": roundtrip_ok,
                    "schema_ok": schema_ok,
                    "metadata_ok": metadata_ok,
                    "blocks_sha_ok": sha_ok,
                    "temp_peak_bytes": temp_peak,
                    "max_rss_bytes": max_rss_bytes(),
                    "disk_free_bytes": disk_free(ROOT),
                    "temp_cleaned": True,
                    "timestamp": now_iso(),
                }
                if (
                    bcfg["row_group_selection"] == ROW_GROUP_SELECTION_CALIBRATED
                    and not target_met
                ):
                    raise CodecError(
                        f"calibrated fixed-row-group block config failed target for {variant}: "
                        f"max={max(uncompressed)}"
                    )
                append_jsonl(measures_path, record)
                for detail in block_details:
                    append_jsonl(blocks_path, detail)
                done.add(key)
                log(
                    out,
                    f"blocks {distribution} {variant}: {len(blocks)} blocks, "
                    f"{record['compressed_bytes_per_event']:.1f} B/ev, "
                    f"max_uncompressed={max(uncompressed) / MIB:.1f} MiB, "
                    f"target_met={target_met}, temp_peak={temp_peak}",
                )
            finally:
                if block_dir.exists():
                    shutil.rmtree(block_dir, ignore_errors=True)
                gc.collect()
    finally:
        work.cleanup()
    log(out, "blocks stage complete")


def run_rowlog_stage(out: Path, args, config: dict) -> None:
    measures_path = out / "raw" / "measures.jsonl"
    records = load_jsonl(measures_path)
    done = bracket_keys(records, "rowlog")
    container = args.pg_container
    port = str(args.pg_port)
    version = rowlog._psql_ok(container, port, "SELECT version();").strip()
    log(out, f"rowlog stage start: PG {version}, N={args.pg_n}, runs={args.pg_runs}")
    try:
        for distribution in fixture.DISTRIBUTIONS:
            needed = [
                run
                for run in range(1, args.pg_runs + 1)
                if (distribution, "postgres18_row_log_direct_copy", run) not in done
            ]
            if not needed:
                log(out, f"rowlog skip {distribution} (already complete)")
                continue
            table = fixture.table(distribution, args.pg_n)
            rows = rowlog.table_to_rows(table)
            log(
                out,
                f"rowlog fixture {distribution}: {len(rows)} rows prepared "
                f"(construction excluded from timing)",
            )
            for run in needed:
                suffix = f"{distribution}_r{run}"
                result, stage_wall_s = timed(
                    lambda: rowlog.pg_measure_rows(
                        rows, container, port, suffix, keep_table=False
                    )
                )
                if result["row_count"] != args.pg_n:
                    raise CodecError(f"rowlog row count mismatch for {distribution}")
                n = result["row_count"]
                record = {
                    "stage": "rowlog",
                    "distribution": distribution,
                    "variant": "postgres18_row_log_direct_copy",
                    "run": run,
                    "row_count": n,
                    "raw_payload_bytes_per_event": fixture.DISTRIBUTIONS[distribution],
                    "pg_container": container,
                    "pg_port": port,
                    "pg_version": version,
                    "stage_wall_s": stage_wall_s,
                    "heap_plus_toast_per_event": result["heap_plus_toast_bytes"] / n,
                    "table_size_per_event": result["table_size_bytes"] / n,
                    "scan_net_wall_s": max(
                        0.0, result["scan_copy_out_wall_s"] - result["psql_startup_s"]
                    ),
                    "scan_net_us_per_event": max(
                        0.0, result["scan_copy_out_wall_s"] - result["psql_startup_s"]
                    )
                    * 1e6
                    / n,
                    "roundtrip_ok": result["roundtrip_mismatches"] == 0,
                    "roundtrip_mismatches": result["roundtrip_mismatches"],
                    "roundtrip_sha256": result["roundtrip_sha256"],
                    "expected_sha256": result["expected_sha256"],
                    "max_rss_bytes": max_rss_bytes(),
                    "temp_peak_bytes": 0,
                    "disk_free_bytes": disk_free(ROOT),
                    "timestamp": now_iso(),
                    **result,
                }
                append_jsonl(measures_path, record)
                done.add((distribution, "postgres18_row_log_direct_copy", run))
                log(
                    out,
                    f"rowlog {distribution} run {run}/{args.pg_runs}: "
                    f"{record['total_bytes_per_event']:.1f} total B/ev, "
                    f"heap+toast {record['heap_plus_toast_per_event']:.1f} B/ev, "
                    f"encode {record['encode_cpu_us_per_event']:.2f} us/ev, "
                    f"insert_net {record['insert_net_wall_us_per_event']:.2f} us/ev, "
                    f"scan_net {record['scan_net_us_per_event']:.2f} us/ev",
                )
            del rows, table
            gc.collect()
    finally:
        gc.collect()
    log(out, "rowlog stage complete")


# ---------------------------------------------------------------------------
# Finalize: checks, aggregates, summaries, environment, hashes


def nearest_rank(values: list[float], percentile: float):
    if not values:
        return None
    ordered = sorted(values)
    rank = math.ceil(percentile / 100.0 * len(ordered))
    rank = max(1, min(len(ordered), rank))
    return ordered[rank - 1]


def summarize_values(values: list[float]) -> dict:
    return {
        "values": values,
        "n": len(values),
        "p50": nearest_rank(values, 50),
        "median": statistics.median(values),
        "p95": nearest_rank(values, 95),
        "min": min(values),
        "max": max(values),
        "mean": statistics.mean(values),
    }


def summarize_records(records: list[dict], fields: list[str]) -> dict:
    return {
        field: summarize_values([record[field] for record in records])
        for field in fields
        if all(record.get(field) is not None for record in records)
    }


def mark_check_required(check: dict) -> dict:
    check["required"] = True
    return check


def build_cleanup_summary(
    records: list[dict],
    full_records: list[dict],
    block_records: list[dict],
    disk_free_after_bytes: int,
    process_max_rss_bytes: int,
) -> dict:
    return {
        "temp_peak_bytes": max(
            [r.get("temp_peak_bytes", 0) or 0 for r in records] or [0]
        ),
        "temp_budget_bytes": TEMP_BUDGET_BYTES,
        "temp_files_cleaned": all(
            r.get("temp_cleaned", True) for r in full_records + block_records
        ),
        "disk_free_before_bytes": max(
            [r.get("disk_free_bytes", 0) or 0 for r in records] or [0]
        ),
        "disk_free_after_bytes": disk_free_after_bytes,
        "process_max_rss_bytes": process_max_rss_bytes,
    }


def collect_negative_checks(container: str, port: str) -> list[dict]:
    checks = []
    table = fixture.table("reference", 1000, batch_size=250)
    cfg = codecs.ParquetConfig(zstd_level=3, row_group_size=500)
    data = codecs.parquet_encode_bytes(table, cfg)
    good = codecs.sha256_bytes(data)
    tampered = bytearray(data)
    tampered[len(tampered) // 2] ^= 0xFF

    def run_check(name: str, fn, expected_exc):
        try:
            fn()
        except expected_exc:
            checks.append({"check": name, "passed": True, "expected": expected_exc.__name__})
        except Exception as exc:  # noqa: BLE001
            checks.append(
                {
                    "check": name,
                    "passed": False,
                    "expected": expected_exc.__name__,
                    "actual": f"{type(exc).__name__}: {exc}",
                }
            )
        else:
            checks.append(
                {"check": name, "passed": False, "expected": expected_exc.__name__, "actual": "no error"}
            )

    run_check(
        "parquet_wrong_checksum_rejected",
        lambda: codecs.parquet_decode_bytes(data, expected_sha256="0" * 64),
        ChecksumMismatch,
    )
    run_check(
        "parquet_tampered_with_checksum_rejected",
        lambda: codecs.parquet_decode_bytes(bytes(tampered), expected_sha256=good),
        ChecksumMismatch,
    )
    run_check(
        "parquet_truncated_rejected",
        lambda: codecs.parquet_decode_bytes(data[: len(data) // 2]),
        CorruptBlock,
    )
    run_check(
        "parquet_garbage_rejected",
        lambda: codecs.parquet_decode_bytes(b"not a parquet block at all"),
        CorruptBlock,
    )
    run_check(
        "parquet_tampered_without_external_checksum_rejected",
        lambda: codecs.parquet_decode_bytes(bytes(tampered)),
        CodecError,
    )
    ipc = codecs.ipc_encode_bytes(table, compression="zstd", level=3)
    ipc_sha = codecs.sha256_bytes(ipc)
    ipc_tampered = bytearray(ipc)
    ipc_tampered[len(ipc_tampered) // 2] ^= 0xFF
    run_check(
        "ipc_wrong_checksum_rejected",
        lambda: codecs.ipc_decode_bytes(ipc, expected_sha256="0" * 64),
        ChecksumMismatch,
    )
    run_check(
        "ipc_tampered_with_checksum_rejected",
        lambda: codecs.ipc_decode_bytes(bytes(ipc_tampered), expected_sha256=ipc_sha),
        ChecksumMismatch,
    )
    run_check(
        "ipc_truncated_rejected",
        lambda: codecs.ipc_decode_bytes(ipc[: len(ipc) // 3]),
        CodecError,
    )
    run_check(
        "ipc_garbage_rejected",
        lambda: codecs.ipc_decode_bytes(b"garbage"),
        CodecError,
    )
    rows = rowlog.table_to_rows(table)
    run_check(
        "rowlog_invalid_json_rejected",
        lambda: rowlog.deserialize_row(b"{not json"),
        ValueError,
    )
    bad = dict(rows[0])
    bad["source"] = "not_a_source"
    run_check("rowlog_invalid_enum_rejected", lambda: rowlog.serialize_row(bad), ValueError)
    bad = dict(rows[0])
    bad["type"] = "Not Snake"
    run_check("rowlog_invalid_type_rejected", lambda: rowlog.serialize_row(bad), ValueError)
    bad = dict(rows[0])
    bad["properties"] = json.dumps({"blob": "x" * 33000})
    run_check("rowlog_oversize_properties_rejected", lambda: rowlog.serialize_row(bad), ValueError)

    promoted = fixture.extract_promoted(table.column("properties").to_pylist())
    promoted_ok = all(table.column(name).to_pylist() == vals for name, vals in promoted.items())
    checks.append({"check": "promoted_columns_match_canonical_json", "passed": promoted_ok})

    a = fixture.table("reference", 300, batch_size=64)
    b = fixture.table("reference", 300, batch_size=300)
    deterministic = fixture.logical_digest(a) == fixture.logical_digest(b) and fixture.tables_logically_equal(a, b)
    checks.append(
        {"check": "fixture_deterministic_across_batch_sizes", "passed": deterministic}
    )

    schema_ok = schema_matches(table.schema) and schema_matches(
        codecs.parquet_decode_bytes(data).schema
    ) and schema_matches(codecs.ipc_decode_bytes(ipc).schema)
    checks.append({"check": "schema_fields_and_types_preserved", "passed": schema_ok})

    pg_ok = False
    try:
        pg_ok = bool(rowlog._psql_ok(container, port, "SELECT 1;").strip())
    except Exception as exc:  # noqa: BLE001
        checks.append({"check": "disposable_postgres_reachable", "passed": False, "error": str(exc)})
    else:
        checks.append({"check": "disposable_postgres_reachable", "passed": pg_ok})
    return checks


def run_unit_tests(out: Path, container: str, port: str) -> dict:
    env = dict(os.environ)
    env["EXP002_PG_CONTAINER"] = container
    env["EXP002_PG_PORT"] = str(port)
    cmd = [
        sys.executable,
        "-W",
        "error::ResourceWarning",
        "-m",
        "unittest",
        "discover",
        "-s",
        "experiments/EXP-002/tests",
        "-v",
    ]
    normalized = [cmd[0], "-W", "error::ResourceWarning", "-m", "unittest", "discover", "-s", "experiments/EXP-002/tests", "-v"]
    with open(out / "raw" / "commands.log", "a", encoding="utf-8") as handle:
        handle.write(
            f"[{now_iso()}] EXP002_PG_CONTAINER={container} EXP002_PG_PORT={port} "
            + " ".join(normalized)
            + "\n"
        )
    proc = subprocess.run(
        cmd,
        cwd=REPO_ROOT,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        timeout=600,
    )
    (out / "raw" / "unit-tests.log").write_text(proc.stdout, encoding="utf-8")
    return {
        "check": "harness_unit_tests",
        "passed": proc.returncode == 0,
        "returncode": proc.returncode,
        "command": " ".join(normalized),
        "log": "raw/unit-tests.log",
    }


def git_info() -> dict:
    def run(*args):
        proc = subprocess.run(
            ["git", "-C", str(REPO_ROOT), *args],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            check=False,
        )
        return proc.stdout.strip() if proc.returncode == 0 else None

    status = run("status", "--porcelain=v1") or ""
    return {
        "commit": run("rev-parse", "HEAD"),
        "branch": run("rev-parse", "--abbrev-ref", "HEAD"),
        "dirty_tree": bool(status),
        "status_lines": [line for line in status.splitlines() if line],
    }


def pg_environment(container: str, port: str) -> str:
    try:
        version = rowlog._psql_ok(container, port, "SELECT version();").strip()
        settings = rowlog._psql_ok(
            container,
            port,
            "SELECT name, setting, coalesce(unit, '') FROM pg_settings WHERE name IN "
            "('fsync','synchronous_commit','shared_buffers','work_mem','maintenance_work_mem',"
            "'max_connections','wal_compression','wal_level','full_page_writes',"
            "'checkpoint_timeout','max_wal_size','min_wal_size','autovacuum',"
            "'autovacuum_max_workers','default_toast_compression') ORDER BY name;",
        ).strip()
    except Exception as exc:  # noqa: BLE001
        return f"PostgreSQL environment unavailable: {type(exc).__name__}: {exc}"
    lines = [f"PostgreSQL version: {version}", "PostgreSQL settings (name|setting|unit):"]
    lines.extend(f"  {line}" for line in settings.splitlines() if line)
    return "\n".join(lines)


def dependency_versions() -> list[dict]:
    out = []
    for name in ("pyarrow", "zstandard", "numpy", "pandas", "duckdb"):
        try:
            dist = importlib.metadata.distribution(name)
            meta = dist.metadata
            license_value = (
                meta.get("License-Expression")
                or meta.get("License")
                or next(
                    (c for c in (meta.get_all("Classifier") or []) if c.startswith("License ::")),
                    "",
                )
            )
            out.append(
                {
                    "name": name,
                    "version": dist.version,
                    "license": license_value.replace("\n", " ")[:160],
                }
            )
        except importlib.metadata.PackageNotFoundError:
            out.append({"name": name, "version": None, "license": None})
    return out


def collect_environment(out: Path, args, config: dict, summary: dict) -> str:
    git = git_info()
    uname = platform.uname()
    sysctl = {}
    for key, cmd in (
        ("cpu_brand", ["sysctl", "-n", "machdep.cpu.brand_string"]),
        ("hw_ncpu", ["sysctl", "-n", "hw.ncpu"]),
        ("hw_memsize", ["sysctl", "-n", "hw.memsize"]),
        ("os_release", ["sysctl", "-n", "kern.osrelease"]),
        ("macos_version", ["sw_vers", "-productVersion"]),
        ("macos_build", ["sw_vers", "-buildVersion"]),
    ):
        try:
            proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, check=False)
            sysctl[key] = proc.stdout.strip()
        except Exception:  # noqa: BLE001
            sysctl[key] = "unavailable"
    docker_ps = ""
    docker_version = ""
    try:
        docker_version = subprocess.run(
            ["docker", "version", "--format", "{{.Client.Version}} / {{.Server.Version}}"],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
            check=False,
        ).stdout.strip()
        docker_ps = subprocess.run(
            ["docker", "ps", "--format", "{{.Names}} | {{.Image}} | {{.Status}}"],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
            check=False,
        ).stdout.strip()
    except Exception:  # noqa: BLE001
        pass
    container = config["cli_args"]["pg_container"]
    port = str(config["cli_args"]["pg_port"])
    deps = dependency_versions()
    lines = [
        "EXP-002 benchmark environment",
        f"generated_at: {now_iso()}",
        f"run_id: {out.name}",
        f"artifact_path: {out.relative_to(REPO_ROOT).as_posix()}",
        f"git_commit_at_run: {git['commit']}",
        f"git_branch: {git['branch']}",
        f"git_dirty_tree: {git['dirty_tree']}",
        f"git_status_porcelain: {git['status_lines']}",
        f"harness_source_sha256: {config['harness_source_sha256']}",
        f"python: {sys.version.split()[0]} ({sys.executable})",
        f"platform: {platform.platform()}",
        f"uname: {uname}",
        f"cpu_brand: {sysctl['cpu_brand']}",
        f"logical_cpus: {sysctl['hw_ncpu']}",
        f"ram_bytes: {sysctl['hw_memsize']}",
        f"macos_version: {sysctl['macos_version']} ({sysctl['macos_build']})",
        f"kernel: {uname.system} {uname.release} {uname.machine}",
        f"docker_version: {docker_version}",
        f"docker_containers:\n{docker_ps}",
        f"disk_free_before_bytes: {summary.get('cleanup', {}).get('disk_free_before_bytes')}",
        f"disk_free_after_bytes: {summary.get('cleanup', {}).get('disk_free_after_bytes')}",
        f"temp_peak_bytes: {summary.get('cleanup', {}).get('temp_peak_bytes')}",
        f"process_max_rss_bytes: {summary.get('cleanup', {}).get('process_max_rss_bytes')}",
        "dependencies:",
        *(
            f"  {d['name']}=={d['version']} license={d['license']}"
            for d in deps
        ),
        f"pg_container: {container} (port {port}, disposable helper bench/postgres18)",
        pg_environment(container, port),
        "Limitations: single host/process; synthetic deterministic payloads; PyArrow build "
        "(not Rust arrow/parquet); row baseline is direct SQL/COPY not the Rust engine; "
        f"full-N ({config['cli_args']['full_n']}) single-run; timing matrix "
        f"N={config['cli_args']['timing_n']} x{config['cli_args']['runs']} independent runs.",
    ]
    return "\n".join(lines) + "\n"


def disposable_pg_command(config: dict, action: str) -> str:
    cli = config["cli_args"]
    return (
        f"OPENENGAGE_PG18_CONTAINER={cli['pg_container']} "
        f"OPENENGAGE_PG18_PORT={cli['pg_port']} "
        f"bash bench/postgres18/disposable.sh {action}"
    )


def reproduce_commands(config: dict, artifact_path: str) -> list[str]:
    cli = config["cli_args"]
    return [
        'cd "$(git rev-parse --show-toplevel)"',
        "python3 experiments/EXP-002/run.py --stage all --out-dir " + artifact_path
        + f" --runs {cli['runs']} --timing-n {cli['timing_n']}"
        + f" --full-n {cli['full_n']} --pg-n {cli['pg_n']}"
        + f" --pg-runs {cli['pg_runs']}"
        + f" --pg-container {cli['pg_container']}"
        + f" --pg-port {cli['pg_port']}",
        "# disposable PG18 setup/teardown:",
        disposable_pg_command(config, "up"),
        disposable_pg_command(config, "down"),
    ]


def render_full_encode_us(record: dict) -> str:
    value = record.get("encode_us_per_event")
    if (
        value is None
        or record.get("encode_timing_valid") is False
        or record.get("encode_includes_file_write") is False
        or record.get("verification") == "size_only_counting_sink_no_disk_file"
    ):
        return "—"
    return f"{value:.2f}"


def render_errata_provenance(summary: dict) -> list[str]:
    errata = summary.get("errata") or []
    provenance = summary.get("provenance") or {}
    if not errata and not provenance:
        return []
    lines = ["## Errata and provenance", ""]
    for item in errata:
        lines.append(f"- **Erratum:** {item}")
    if provenance:
        run_hash = provenance.get("run_harness_source_sha256")
        committed_hash = provenance.get("committed_harness_source_sha256")
        if run_hash:
            lines.append(
                f"- **Run-time harness source SHA-256:** `{run_hash}` "
                "(recorded in `environment.txt` and `config.json`)."
            )
        if committed_hash:
            lines.append(
                f"- **Committed harness source SHA-256:** `{committed_hash}`. "
                "The committed harness is not claimed to be byte-for-byte identical to the "
                "run-time harness; see post-run changes below."
            )
        post_run_changes = provenance.get("post_run_changes") or []
        if post_run_changes:
            lines.append("- **Post-run changes (do not alter raw measurements):**")
            for item in post_run_changes:
                lines.append(f"  - {item}")
        if provenance.get("raw_files_immutable"):
            lines.append(
                "- **Raw immutability:** `raw/measures.jsonl`, `raw/blocks.jsonl`, "
                "`raw/checks.jsonl`, `raw/progress.log`, `raw/unit-tests.log`, `raw/commands.log`, "
                "`environment.txt`, and `config.json` are immutable run records; derived "
                "`summary.json`, `README.md`, `summary.md`, and `SHA256SUMS` were regenerated "
                "with the errata above."
            )
        if provenance.get("host_metadata_note"):
            lines.append(f"- **Host metadata:** {provenance['host_metadata_note']}")
        if provenance.get("raw_checks_schema_note"):
            lines.append(f"- **Raw checks schema:** {provenance['raw_checks_schema_note']}")
    lines.append("")
    return lines


def render_markdown_report(out: Path, summary: dict, config: dict) -> tuple[str, str]:
    timing = summary["timing"]
    full = summary["full"]
    blocks = summary["blocks"]
    rowlog_summary = summary["rowlog"]
    fixture_summary = summary["fixture"]
    artifact_path = summary["artifact_path"]
    label = "**Measured (this goal)**"
    dists = list(fixture.DISTRIBUTIONS)
    has_rg131072 = "parquet_zstd3_rg131072" in timing
    lines = []
    lines.append("# EXP-002 — Parquet+Zstd vs Arrow IPC vs row-log/JSONB block format")
    lines.append("")
    lines.append(f"- **Run ID / artifact:** `{artifact_path}/` (all numbers below are {label} unless stated)")
    lines.append("- **Task:** EXP-002; **Gate:** ADR-004 (codec/size calibrated by experiment); feeds EXP-003/EXP-004")
    fixture_dists = ", ".join(
        f"{name}=target {size} B" for name, size in fixture.DISTRIBUTIONS.items()
    )
    lines.append(f"- **Fixture:** seed `{fixture.SEED}`, clock anchor `{config['fixture']['clock_anchor_utc']}`, "
                 f"distributions ({fixture_dists}) canonical JSON payload; deterministic.")
    lines.append(f"- **Evidence labels:** every measured figure is {label} and traceable to "
                 "`raw/measures.jsonl`, `raw/blocks.jsonl`, `raw/checks.jsonl`, `summary.json`; "
                 "historical/model numbers are not used as results.")
    lines.append("")
    lines.extend(render_errata_provenance(summary))
    row_groups_phrase = (
        "row groups 65,536 vs 131,072 rows" if has_rg131072 else "row group 65,536 rows"
    )
    lines.append("## Question, hypothesis, variants, acceptance")
    lines.append("")
    lines.append("- **Question:** which encoding/compression and row-group/block sizing should "
                 "FMT-002 and ADR-004 adopt for sealed event blocks?")
    lines.append("- **Hypothesis (pre-registered):** Parquet+Zstd over canonical event columns "
                 "compresses 512 B reference payloads materially better than row-log/JSONB at "
                 "acceptable encode/decode CPU, with useful row-group pruning; accept if "
                 "≥2× lower total bytes/event than row baseline on reference payload and "
                 "encode ≤100 µs/event single-threaded.")
    lines.append(f"- **Variants:** Parquet+Zstd levels 1/3/6/9, {row_groups_phrase} plus "
                 "calibrated fixed-row-group block configs, dictionary on/off, page checksums on; "
                 "Arrow IPC uncompressed and Zstd level 3; "
                 "row-log/JSONB baseline on disposable PostgreSQL 18 (fresh schema per run, direct "
                 "COPY, same columns/checks/PK/2 B-tree indexes, fillfactor=100, not the Rust engine).")
    lines.append("- **Controls:** single host/process, same deterministic fixture rows per "
                 "distribution, fixture construction excluded from timed work, file-only comparison "
                 "separate from PostgreSQL storage; single-threaded codec pool (Arrow cpu/io "
                 "threads=1, Parquet use_threads=False); 5 independent runs per timing configuration at "
                 "N=100,000; full streaming scale checks at N=1,000,000; row baseline at N=50,000 ×5.")
    lines.append("")
    lines.append("## Headline results")
    lines.append("")
    cmp = summary["comparison"]
    lines.append(f"{label}: default Parquet+Zstd level 3 / 65,536-row row groups at N=1,000,000 vs "
                 "row-log/JSONB baseline at N=50,000 per distribution:")
    lines.append("")
    lines.append("| Distribution | Raw payload B/ev | Parquet zstd3 (1M) B/ev | Row-log total (50k) B/ev | Row / Parquet ratio | Parquet encode µs/ev (100k, median) | Decode µs/ev (100k, median, incl SHA-256) |")
    lines.append("| --- | ---: | ---: | ---: | ---: | ---: | ---: |")
    for dist in dists:
        entry = cmp["by_distribution"][dist]
        lines.append(
            f"| {dist} | {fixture.DISTRIBUTIONS[dist]} | "
            f"{entry['parquet_full_default_bytes_per_event']:.1f} | "
            f"{entry['rowlog_total_bytes_per_event_median']:.1f} | "
            f"{entry['row_over_parquet_ratio']:.2f}× | "
            f"{entry['parquet_timing_default_encode_us_per_event_median']:.2f} | "
            f"{entry['parquet_timing_default_decode_us_per_event_median']:.2f} |"
        )
    lines.append("")
    acc = cmp["acceptance"]
    lines.append(f"- Reference acceptance: row-log/Parquet ratio **{acc['reference_ratio']:.2f}×** "
                 f"(≥2× required: **{acc['reference_at_least_2x']}**); default encode "
                 f"**{acc['reference_default_encode_us_per_event_median']:.2f} µs/event** "
                 f"(≤100 µs required: **{acc['default_encode_under_100us']}**).")
    lines.append(f"- Verdict: **{acc['verdict']}**")
    lines.append("")
    lines.append("## Timing matrix — N=100,000 ×5 independent runs")
    lines.append("")
    lines.append("Table values are median (min–max) across 5 runs; per-run values and nearest-rank "
                 "p50/p95 (p95=max for n=5; sample-size caveat) are in `summary.json` and raw rows in "
                 "`raw/measures.jsonl`. Decode includes mandatory external SHA-256 verification. "
                 "Encode excludes external checksum computation; checksum verify time is recorded separately.")
    lines.append("")
    for dist in dists:
        lines.append(f"### Distribution: {dist} ({fixture.DISTRIBUTIONS[dist]} B canonical JSON payload)")
        lines.append("")
        lines.append("| Variant | Compressed B/ev | Ratio vs payload | Encode µs/ev | Decode µs/ev | Encode MB/s encoded | Round-trip | Deterministic |")
        lines.append("| --- | ---: | ---: | ---: | ---: | ---: | --- | --- |")
        for vdef in TIMING_VARIANTS:
            variant = vdef["variant"]
            if variant not in timing:
                continue
            entry = timing[variant][dist]
            st = entry["stats"]
            def mr(field, digits=2):
                s = st[field]
                return f"{s['median']:.{digits}f} ({s['min']:.{digits}f}–{s['max']:.{digits}f})"
            lines.append(
                f"| {variant} | {mr('encoded_bytes_per_event', 1)} | "
                f"{st['compressed_ratio_vs_payload']['median']:.3f} | "
                f"{mr('encode_us_per_event', 2)} | {mr('decode_us_per_event', 2)} | "
                f"{st['encoded_mb_per_s']['median']:.1f} | "
                f"{'pass' if entry['roundtrip_all'] else 'FAIL'} | "
                f"{'yes' if entry['deterministic'] else 'NO'} |"
            )
        lines.append("")
    lines.append("## Full streaming scale — N=1,000,000 per distribution (single run per variant)")
    lines.append("")
    size_only_phrase = "levels 1/6" + (", rg131072" if has_rg131072 else "") + ", IPC uncompressed"
    lines.append("Full encode wall includes block file write where a file was written and excludes "
                 "fixture batch generation and SHA-256 computation (both timed separately in raw "
                 "records); decode includes external SHA-256 verification. zstd3/65k and IPC zstd3 "
                 "are stream round-trip verified against regenerated fixture batches; "
                 f"{size_only_phrase} are size/hash-only at 1M (round-trip and determinism "
                 "verified at 100k ×5 above). `ipc_uncompressed` full size uses a discarding seekable "
                 "counting sink to avoid a ~4.2 GB temporary file for verbose; its encode timing is "
                 "not a valid CPU measurement and is shown as `—`.")
    lines.append("")
    lines.append("| Distribution | Variant | Compressed B/ev | Ratio vs payload | Encode µs/ev | Decode µs/ev | Verification |")
    lines.append("| --- | --- | ---: | ---: | ---: | ---: | --- |")
    for dist in dists:
        for vdef in FULL_VARIANTS:
            variant = vdef["variant"]
            if variant not in full:
                continue
            record = full[variant][dist]
            dec = (
                f"{record['decode_us_per_event']:.2f}"
                if record.get("decode_us_per_event") is not None
                else "—"
            )
            lines.append(
                f"| {dist} | {variant} | {record['encoded_bytes_per_event']:.1f} | "
                f"{record['compressed_ratio_vs_payload']:.3f} | "
                f"{render_full_encode_us(record)} | {dec} | {record['verification']} |"
            )
    lines.append("")
    lines.append("### Row-group statistics and pruning (Parquet zstd3 rg65k, N=1,000,000)")
    lines.append("")
    lines.append("| Distribution | Row groups | Stats check | Pruned row groups for time == | Filtered rows | Filtered read ms | Row groups for time ≥ | Row groups for event_type == |")
    lines.append("| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |")
    for dist in dists:
        record = full["parquet_zstd3_rg65536"][dist]
        meta = record["metadata_checks"]
        prune = record["pruning"]
        lines.append(
            f"| {dist} | {meta['actual_row_groups']} | "
            f"{'pass' if meta['passed'] else 'FAIL'} | "
            f"{prune['row_groups_selected_time_eq']} / {prune['total_row_groups']} | "
            f"{prune['filtered_read_rows']} | {prune['filtered_read_wall_ms']:.1f} | "
            f"{prune['row_groups_selected_time_ge']} / {prune['total_row_groups']} | "
            f"{prune['row_groups_selected_event_type_eq']} / {prune['total_row_groups']} |"
        )
    lines.append("")
    lines.append("## Block splitting — N=1,000,000, Parquet+Zstd level 3")
    lines.append("")
    lines.append("Targets are uncompressed Arrow row-group bytes: 64 MiB and 256 MiB. With a fixed "
                 "65,536-row row group, larger payload classes produce row groups above the smaller "
                 "target (recorded as `target_met=false`, not hidden); calibrated fixed-row-group "
                 "configurations (hand-picked 16,384/4,096 rows, not runtime row-group selection) show the "
                 "target is reachable when row-group row count is calibrated to payload size. "
                 "Encode wall includes block file write and excludes fixture generation and SHA-256 "
                 "computation; decode includes external SHA-256 verification. Per-block audit "
                 "(hashes, sizes, row groups) is in `raw/blocks.jsonl`.")
    lines.append("")
    lines.append("| Distribution | Variant | Row group rows | Target | Blocks | Compressed B/ev | Max block uncompressed MiB | Target met | Encode µs/ev | Decode µs/ev | Overhead vs single file |")
    lines.append("| --- | --- | ---: | --- | ---: | ---: | ---: | --- | ---: | ---: | ---: |")
    for bcfg in BLOCK_CONFIGS:
        dist = bcfg["distribution"]
        variant = bcfg["variant"]
        if variant not in blocks or dist not in blocks[variant]:
            continue
        record = blocks[variant][dist]
        single = full["parquet_zstd3_rg65536"][dist]["encoded_bytes"]
        overhead = record["total_compressed_bytes"] - single
        overhead_pct = overhead / single * 100.0
        lines.append(
            f"| {dist} | {variant} | {record['row_group_size']} | "
            f"{record['target_bytes'] // MIB} MiB | {record['block_count']} | "
            f"{record['compressed_bytes_per_event']:.1f} | "
            f"{record['block_uncompressed_bytes_max'] / MIB:.1f} | "
            f"{'yes' if record['target_met'] else 'NO'} | "
            f"{record['encode_us_per_event']:.2f} | {record['decode_us_per_event']:.2f} | "
            f"{overhead / 1024:.0f} KiB ({overhead_pct:+.2f}%) |"
        )
    lines.append("")
    lines.append("## Row-log/JSONB baseline — disposable PostgreSQL 18, N=50,000 ×5 runs/distribution")
    lines.append("")
    lines.append("Direct COPY into a fresh-schema non-partitioned table shaped from `events.events` "
                 "DDL (same columns/checks/PK + 2 secondary B-tree indexes, fillfactor=100), "
                 "fresh schema per run, `COPY ... TO STDOUT` scan to `/dev/null`, full-row canonical "
                 "JSON round-trip hash verified. Not the Rust ingest engine; partitioning, dedupe, "
                 "signals and consumers are excluded. N=50,000 is smaller than the 1M block scale and "
                 "is labelled as such. Encode CPU includes client canonical-row validation/JSON "
                 "serialization and CSV formatting; insert/scan net subtract psql/docker startup.")
    lines.append("")
    lines.append("| Distribution | Total DB B/ev | Heap+TOAST B/ev | Index B/ev | Properties pg_column_size avg | Encode µs/ev | Insert net µs/ev | Scan net µs/ev | Round-trip |")
    lines.append("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |")
    for dist in dists:
        entry = rowlog_summary[dist]
        st = entry["stats"]
        def mr(field, digits=1):
            s = st[field]
            return f"{s['median']:.{digits}f} ({s['min']:.{digits}f}–{s['max']:.{digits}f})"
        lines.append(
            f"| {dist} | {mr('total_bytes_per_event')} | "
            f"{mr('heap_plus_toast_per_event')} | {mr('index_bytes_per_event')} | "
            f"{st['properties_pg_column_size_avg']['median']:.1f} | "
            f"{mr('encode_cpu_us_per_event')} | {mr('insert_net_wall_us_per_event')} | "
            f"{mr('scan_net_us_per_event')} | "
            f"{'pass' if entry['roundtrip_all'] else 'FAIL'} |"
        )
    lines.append("")
    lines.append("## Correctness checks")
    lines.append("")
    checks_summary = summary["checks"]
    lines.append(f"- {checks_summary['passed_count']}/{checks_summary['total']} checks passed; "
                 f"required failures: {checks_summary['required_failed']}. Full list: `raw/checks.jsonl`; "
                 "unit test log: `raw/unit-tests.log`.")
    lines.append("- Determinism: every timing configuration produced identical SHA-256 across all 5 "
                 "independent runs; fixture digest matches across batch sizes; round-trip compares all "
                 "columns/values including canonical JSON Unicode/quotes/numbers and promoted columns.")
    lines.append("- Malformed input fails loudly: Parquet wrong/truncated/garbage checksum/integrity "
                 "checks; Arrow IPC truncated/garbage and external SHA-256 mismatch; row-log invalid "
                 "JSON/enum/type/oversize rejected. Arrow IPC has no internal page/frame checksum, so "
                 "raw bit-flip detection relies on the mandatory external block SHA-256 (ADR-004); "
                 "documented as a format limitation, not hidden.")
    lines.append("- Row-group statistics validated per row group at 1M for `occurred_at` min/max and "
                 "non-nullable null counts; pruning test reads one matching row via time predicate.")
    lines.append("")
    lines.append("## Limitations and threats to validity")
    lines.append("")
    limitations = [
        "Synthetic deterministic fixture (fixed templates/vocabulary/padding) compresses better than arbitrary customer JSON; absolute B/event is not a production capacity guarantee (R-19).",
        "Single Apple M1 host/process, PyArrow 24.0.0 / zstd library via PyArrow, not Rust `arrow`/`parquet`; CPU is not a server-class measurement; no DataFusion/DuckDB integration in this experiment (EXP-001).",
        f"Timing matrix N=100,000 ×5 runs; full scale N=1,000,000 is single run per variant/distribution (size/hash-only for {size_only_phrase}). p95 equals max for n=5 (sample-size caveat); no p99 claim.",
        "Row-log baseline is direct COPY/SQL at N=50,000 ×5, not the Rust ingest engine and excludes partitioning/dedupe/signals/consumers, WAL, TOAST compression tuning and page/btree bloat beyond one fresh load; total bytes include PK + 2 secondary indexes.",
        "Block targets use uncompressed Arrow `nbytes` rounded to 64 MiB / 256 MiB. Fixed 65,536-row row groups exceed the 64 MiB target for typical/verbose payloads and the 256 MiB target for verbose; calibrated fixed-row-group configurations (hand-picked 16,384/4,096 rows) demonstrate feasibility but change compression/row-group granularity and add per-block overhead.",
        "Page checksum kept on (ADR-004 defence-in-depth); external SHA-256 is mandatory on read and included in decode timing. Parquet page-checksum overhead was not isolated as a separate variant.",
        "TEMPORARY files deleted per configuration; peak temporary disk recorded in summary; PG container is disposable and torn down after the run; co-tenant containers may exist on the same Docker VM.",
        "Declination: full 1M uncompressed Arrow IPC round-trip not written to disk (would require ~4.2 GB for verbose, exceeding temp budget); exact size measured with discarding seekable counting sink and uncompressed round-trip verified at 100k ×5; its full encode timing is shown as `—` because it is not a valid CPU measurement.",
    ]
    for item in limitations:
        lines.append(f"- {item}")
    lines.append("")
    lines.append("## Reproduce / commands")
    lines.append("")
    lines.append("```")
    lines.extend(reproduce_commands(config, artifact_path))
    lines.append("```")
    lines.append("")
    lines.append("Raw rows: `raw/measures.jsonl`; per-block: `raw/blocks.jsonl`; checks: "
                 "`raw/checks.jsonl`; unit tests: `raw/unit-tests.log`; query/pruning plan: "
                 "`query-plans/parquet-pruning.txt`; environment: `environment.txt`; manifest: "
                 "`fixture-manifest.json`; machine summary: `summary.json`; aggregate tables: "
                 "`summary.md`.")
    lines.append("")
    return "\n".join(lines) + "\n", "\n".join(lines) + "\n"


def write_pruning_plan(out: Path, full: dict) -> None:
    lines = [
        "EXP-002 Parquet row-group pruning analysis (Measured (this goal))",
        "No SQL EXPLAIN plan applies to the row baseline (direct COPY/COPY TO STDOUT).",
        "Pruning uses Parquet row-group min/max statistics collected from metadata; filtered read",
        "uses pyarrow.parquet.read_table(filters=[('occurred_at','==', target)]) without external",
        "SHA verify to isolate decode/pruning latency (checksum verification timed separately).",
        "",
    ]
    for dist in fixture.DISTRIBUTIONS:
        record = full["parquet_zstd3_rg65536"][dist]
        prune = record["pruning"]
        meta = record["metadata_checks"]
        lines.extend(
            [
                f"distribution={dist} N={record['row_count']} row_group_size=65536",
                f"  row_groups={meta['actual_row_groups']} stats_check={meta['passed']}",
                f"  predicate occurred_at == {prune['target_occurred_at']} (index {prune['target_index']}):",
                f"    selected {prune['row_groups_selected_time_eq']}/{prune['total_row_groups']} row groups",
                f"    filtered rows={prune['filtered_read_rows']} ok={prune['filtered_read_ok']} "
                f"wall={prune['filtered_read_wall_ms']:.3f} ms",
                f"  predicate occurred_at >= target: selected "
                f"{prune['row_groups_selected_time_ge']}/{prune['total_row_groups']} row groups",
                f"  predicate event_type == product_viewed: selected "
                f"{prune['row_groups_selected_event_type_eq']}/{prune['total_row_groups']} row groups "
                "(low-cardinality min/max stats overlap in every row group; needs page index/bloom for pruning)",
                "",
            ]
        )
    (out / "query-plans" / "parquet-pruning.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")


def run_finalize_stage(out: Path, args, config: dict) -> None:
    measures_path = out / "raw" / "measures.jsonl"
    blocks_path = out / "raw" / "blocks.jsonl"
    records = load_jsonl(measures_path)
    block_details = load_jsonl(blocks_path)
    cli = config["cli_args"]
    runs = cli["runs"]
    pg_runs = cli["pg_runs"]
    full_n = cli["full_n"]
    timing_n = cli["timing_n"]
    pg_n = cli["pg_n"]
    container = cli["pg_container"]
    port = str(cli["pg_port"])

    required_checks = []
    info_checks = []

    def require(check: dict) -> None:
        mark_check_required(check)
        required_checks.append(check)
        if not check["passed"]:
            raise CodecError(f"required check failed: {check}")

    fixture_records = {
        r["distribution"]: r for r in records if r.get("stage") == "fixture"
    }
    timing_records = [r for r in records if r.get("stage") == "timing"]
    full_records = [r for r in records if r.get("stage") == "full"]
    block_records = [r for r in records if r.get("stage") == "blocks"]
    rowlog_records = [r for r in records if r.get("stage") == "rowlog"]

    missing = []

    def check_present(records_list, stage, dist, variant, run):
        if not any(
            r["distribution"] == dist and r["variant"] == variant and r.get("run") == run
            for r in records_list
        ):
            missing.append(f"{stage}:{dist}:{variant}:run={run}")

    for dist in fixture.DISTRIBUTIONS:
        if dist not in fixture_records:
            missing.append(f"fixture:{dist}")
        for vdef in TIMING_VARIANTS:
            for run in range(1, runs + 1):
                check_present(timing_records, "timing", dist, vdef["variant"], run)
        for vdef in FULL_VARIANTS:
            check_present(full_records, "full", dist, vdef["variant"], 1)
        for bcfg in BLOCK_CONFIGS:
            if bcfg["distribution"] == dist:
                check_present(block_records, "blocks", dist, bcfg["variant"], 1)
        for run in range(1, pg_runs + 1):
            check_present(rowlog_records, "rowlog", dist, "postgres18_row_log_direct_copy", run)
    if missing:
        raise CodecError(f"cannot finalize: missing required records: {missing[:20]} (total {len(missing)})")

    # Derive check records from raw measurements.
    checks = []
    for r in timing_records:
        checks.append(
            {
                "check": "timing_roundtrip_and_schema",
                "stage": "timing",
                "distribution": r["distribution"],
                "variant": r["variant"],
                "run": r["run"],
                "passed": bool(r["roundtrip_ok"] and r["schema_ok"]),
            }
        )
    for r in full_records:
        if r.get("roundtrip_ok") is not None:
            checks.append(
                {
                    "check": "full_roundtrip_and_schema",
                    "stage": "full",
                    "distribution": r["distribution"],
                    "variant": r["variant"],
                    "run": 1,
                    "passed": bool(r["roundtrip_ok"] and r["schema_ok"]),
                }
            )
        if r.get("metadata_checks") is not None:
            checks.append(
                {
                    "check": "full_row_group_stats",
                    "stage": "full",
                    "distribution": r["distribution"],
                    "variant": r["variant"],
                    "passed": bool(r["metadata_checks"]["passed"]),
                }
            )
        if r.get("pruning") is not None:
            checks.append(
                {
                    "check": "full_selective_pruning_read",
                    "stage": "full",
                    "distribution": r["distribution"],
                    "variant": r["variant"],
                    "passed": bool(r["pruning"]["filtered_read_ok"]),
                }
            )
    for r in block_records:
        checks.append(
            {
                "check": "block_roundtrip_schema_metadata_sha",
                "stage": "blocks",
                "distribution": r["distribution"],
                "variant": r["variant"],
                "passed": bool(
                    r["roundtrip_ok"]
                    and r["schema_ok"]
                    and r["metadata_ok"]
                    and r["blocks_sha_ok"]
                    and r["rows_checked"] == r["row_count"]
                ),
            }
        )
        check = {
            "check": "block_target_met",
            "stage": "blocks",
            "distribution": r["distribution"],
            "variant": r["variant"],
            "row_group_selection": r["row_group_selection"],
            "passed": bool(r["target_met"]),
            "required": bool(r["target_required"]),
        }
        if r["target_required"]:
            require(check)
        else:
            info_checks.append(check)
    for r in rowlog_records:
        checks.append(
            {
                "check": "rowlog_postgres_roundtrip",
                "stage": "rowlog",
                "distribution": r["distribution"],
                "variant": r["variant"],
                "run": r["run"],
                "passed": bool(r["roundtrip_ok"] and r["roundtrip_rows"] == pg_n),
            }
        )
    for dist in fixture.DISTRIBUTIONS:
        for vdef in TIMING_VARIANTS:
            variant = vdef["variant"]
            subset = sorted(
                [
                    r
                    for r in timing_records
                    if r["distribution"] == dist and r["variant"] == variant
                ],
                key=lambda r: r["run"],
            )
            hashes = [r["sha256"] for r in subset]
            checks.append(
                {
                    "check": "timing_determinism_across_runs",
                    "stage": "timing",
                    "distribution": dist,
                    "variant": variant,
                    "n_runs": len(subset),
                    "distinct_sha256": len(set(hashes)),
                    "passed": len(set(hashes)) == 1 and len(subset) == runs,
                }
            )
    for check in checks:
        require(check)

    # Negative/malformed and fixture checks, then harness unit tests.
    negative = collect_negative_checks(container, port)
    for check in negative:
        require(check)
    unit_check = run_unit_tests(out, container, port)
    require(unit_check)

    # Aggregates.
    summary = {
        "experiment": "EXP-002",
        "run_id": out.name,
        "artifact_path": out.relative_to(REPO_ROOT).as_posix(),
        "generated_at": now_iso(),
        "evidence_label": "Measured (this goal)",
        "config": config,
        "fixture": {},
        "timing": {},
        "full": {},
        "blocks": {},
        "rowlog": {},
        "comparison": {},
        "checks": {},
        "cleanup": {},
    }

    # Fixture manifest summary.
    for dist in fixture.DISTRIBUTIONS:
        freq = fixture_records[dist]
        full_zstd3 = next(
            r
            for r in full_records
            if r["distribution"] == dist and r["variant"] == "parquet_zstd3_rg65536"
        )
        summary["fixture"][dist] = {
            "raw_payload_bytes_per_event": freq["raw_payload_bytes_per_event"],
            "properties_bytes_min": freq["properties_bytes_min"],
            "properties_bytes_max": freq["properties_bytes_max"],
            "properties_bytes_mean": freq["properties_bytes_mean"],
            "arrow_uncompressed_bytes_per_event_timing_sample": freq[
                "arrow_uncompressed_bytes_per_event"
            ],
            "row_json_bytes_per_event_sample": freq["row_json_bytes_per_event_sample"],
            "row_json_sample_rows": freq["row_json_sample_rows"],
            "timing_logical_digest_100k": freq["logical_digest"],
            "full_logical_digest_1m": full_zstd3.get("fixture_stream_digest"),
            "full_logical_digest_batch_size": full_zstd3.get("fixture_stream_digest_batch_size"),
        }

    # Timing aggregates by variant -> distribution.
    summary["timing"] = {
        vdef["variant"]: {} for vdef in TIMING_VARIANTS
    }
    for vdef in TIMING_VARIANTS:
        variant = vdef["variant"]
        for dist in fixture.DISTRIBUTIONS:
            subset = sorted(
                [
                    r
                    for r in timing_records
                    if r["distribution"] == dist and r["variant"] == variant
                ],
                key=lambda r: r["run"],
            )
            hashes = {r["sha256"] for r in subset}
            summary["timing"][variant][dist] = {
                "n_runs": len(subset),
                "row_count": timing_n,
                "roundtrip_all": all(r["roundtrip_ok"] and r["schema_ok"] for r in subset),
                "deterministic": len(hashes) == 1 and len(subset) == runs,
                "sha256": next(iter(hashes)),
                "stats": summarize_records(subset, TIMING_FIELDS),
            }

    # Full records keyed variant -> dist.
    summary["full"] = {
        vdef["variant"]: {} for vdef in FULL_VARIANTS
    }
    for vdef in FULL_VARIANTS:
        variant = vdef["variant"]
        for dist in fixture.DISTRIBUTIONS:
            record = next(
                r
                for r in full_records
                if r["distribution"] == dist and r["variant"] == variant
            )
            derived = dict(record)
            if (
                derived.get("encode_includes_file_write") is False
                or derived.get("verification") == "size_only_counting_sink_no_disk_file"
            ):
                derived["encode_timing_valid"] = False
                for field in (
                    "encode_wall_s",
                    "encode_us_per_event",
                    "encoded_mb_per_s",
                    "payload_mb_per_s",
                ):
                    derived[field] = None
            summary["full"][variant][dist] = derived

    # Block records keyed variant -> dist and attach single-file comparison.
    summary["blocks"] = {bcfg["variant"]: {} for bcfg in BLOCK_CONFIGS}
    for bcfg in BLOCK_CONFIGS:
        variant = bcfg["variant"]
        dist = bcfg["distribution"]
        record = next(
            r
            for r in block_records
            if r["distribution"] == dist and r["variant"] == variant
        )
        single = summary["full"]["parquet_zstd3_rg65536"][dist]["encoded_bytes"]
        enriched = dict(record)
        enriched["single_file_default_encoded_bytes"] = single
        enriched["block_overhead_vs_single_file_bytes"] = record["total_compressed_bytes"] - single
        enriched["block_overhead_vs_single_file_pct"] = (
            (record["total_compressed_bytes"] - single) / single * 100.0
        )
        summary["blocks"][variant][dist] = enriched

    # Row-log aggregates.
    for dist in fixture.DISTRIBUTIONS:
        subset = sorted(
            [r for r in rowlog_records if r["distribution"] == dist],
            key=lambda r: r["run"],
        )
        summary["rowlog"][dist] = {
            "n_runs": len(subset),
            "row_count": pg_n,
            "roundtrip_all": all(r["roundtrip_ok"] for r in subset),
            "deterministic_canonical_hash": len(
                {r["roundtrip_sha256"] for r in subset}
            )
            == 1,
            "stats": summarize_records(subset, ROWLOG_FIELDS),
        }

    # Comparison and acceptance for reference payload hypothesis rule.
    by_dist = {}
    for dist in fixture.DISTRIBUTIONS:
        full_bpe = summary["full"]["parquet_zstd3_rg65536"][dist][
            "encoded_bytes_per_event"
        ]
        rowlog_bpe = summary["rowlog"][dist]["stats"]["total_bytes_per_event"]["median"]
        timing_default = summary["timing"]["parquet_zstd3_rg65536"][dist]["stats"]
        by_dist[dist] = {
            "parquet_full_default_bytes_per_event": full_bpe,
            "rowlog_total_bytes_per_event_median": rowlog_bpe,
            "row_over_parquet_ratio": rowlog_bpe / full_bpe,
            "parquet_vs_rowlog_reduction_pct": (1.0 - full_bpe / rowlog_bpe) * 100.0,
            "parquet_timing_default_encode_us_per_event_median": timing_default[
                "encode_us_per_event"
            ]["median"],
            "parquet_timing_default_decode_us_per_event_median": timing_default[
                "decode_us_per_event"
            ]["median"],
            "raw_payload_bytes_per_event": fixture.DISTRIBUTIONS[dist],
        }
    ref = by_dist["reference"]
    acceptance = {
        "reference_ratio": ref["row_over_parquet_ratio"],
        "reference_at_least_2x": ref["row_over_parquet_ratio"] >= 2.0,
        "reference_default_encode_us_per_event_median": ref[
            "parquet_timing_default_encode_us_per_event_median"
        ],
        "default_encode_under_100us": ref[
            "parquet_timing_default_encode_us_per_event_median"
        ]
        <= 100.0,
    }
    acceptance["verdict"] = (
        "Parquet+Zstd default beats row-log on size by >=2x and stays within the 100us encode budget"
        if acceptance["reference_at_least_2x"] and acceptance["default_encode_under_100us"]
        else "Acceptance rule not met by default variant; inspect level/row-group trade-offs below"
    )
    summary["comparison"] = {"by_distribution": by_dist, "acceptance": acceptance}

    all_checks = required_checks + info_checks
    failed_required = [c for c in required_checks if not c["passed"]]
    summary["checks"] = {
        "total": len(all_checks),
        "passed_count": sum(1 for c in all_checks if c["passed"]),
        "required_failed": len(failed_required),
        "all_required_passed": len(failed_required) == 0,
        "required_count": len(required_checks),
        "info_count": len(info_checks),
        "items_file": "raw/checks.jsonl",
    }
    summary["cleanup"] = build_cleanup_summary(
        records,
        full_records,
        block_records,
        disk_free(REPO_ROOT),
        max_rss_bytes(),
    )
    if summary["cleanup"]["temp_peak_bytes"] > TEMP_BUDGET_BYTES:
        raise CodecError(
            f"temporary disk peak exceeded budget: {summary['cleanup']['temp_peak_bytes']} > {TEMP_BUDGET_BYTES}"
        )

    # Write raw checks.
    checks_path = out / "raw" / "checks.jsonl"
    if checks_path.exists():
        checks_path.unlink()
    for check in all_checks:
        append_jsonl(checks_path, check)

    # Fixture manifest.
    fixture_manifest = {
        "experiment": "EXP-002",
        "generated_at": now_iso(),
        "seed": fixture.SEED,
        "clock_anchor_us": fixture.CLOCK_ANCHOR_US,
        "clock_anchor_utc": config["fixture"]["clock_anchor_utc"],
        "occurred_step_us": fixture.OCCURRED_STEP_US,
        "distributions": fixture.DISTRIBUTIONS,
        "template_pool_sizes": fixture.TEMPLATE_POOL_SIZES,
        "schema": config["fixture"]["schema"],
        "fixture_construction": "deterministic; excluded from timed operations",
        "raw_row_json_bytes_per_event_note": (
            "average canonical row-log JSON bytes/event over first 1000 rows of the timing fixture"
        ),
        "summary": summary["fixture"],
        "source": "experiments/EXP-002/exp002/fixture.py",
        "source_sha256": hashlib.sha256((ROOT / "exp002" / "fixture.py").read_bytes()).hexdigest(),
    }
    (out / "fixture-manifest.json").write_text(
        json.dumps(fixture_manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )

    # Query/pruning plan text.
    write_pruning_plan(out, summary["full"])

    # Environment and summary files.
    environment_text = collect_environment(out, args, config, summary)
    (out / "environment.txt").write_text(environment_text, encoding="utf-8")

    report_text, summary_text = render_markdown_report(out, summary, config)
    (out / "README.md").write_text(report_text, encoding="utf-8")
    (out / "summary.md").write_text(summary_text, encoding="utf-8")

    # Trim config to remove absolute out path variability and write final.
    config["finalized_at"] = now_iso()
    config["checks"] = summary["checks"]
    config["cleanup"] = summary["cleanup"]
    (out / "config.json").write_text(
        json.dumps(config, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    summary_path = out / "summary.json"
    summary_path.write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )

    log(out, f"finalize complete: {summary['checks']['passed_count']}/{summary['checks']['total']} checks passed")

    # SHA256SUMS for all artifact files except itself; generated after the last log write.
    hashes = []
    for path in sorted(out.rglob("*")):
        if not path.is_file() or path.name == "SHA256SUMS":
            continue
        rel = path.relative_to(out).as_posix()
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        hashes.append(f"{digest}  {rel}")
    (out / "SHA256SUMS").write_text("\n".join(hashes) + "\n", encoding="utf-8")
    print(json.dumps(summary["checks"], sort_keys=True))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--stage",
        choices=["all", "timing", "full", "blocks", "rowlog", "finalize"],
        default="all",
    )
    parser.add_argument("--out-dir", required=True)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--timing-n", type=int, default=100_000)
    parser.add_argument("--full-n", type=int, default=1_000_000)
    parser.add_argument("--pg-n", type=int, default=50_000)
    parser.add_argument("--pg-runs", type=int, default=5)
    parser.add_argument(
        "--pg-container",
        default=os.environ.get("EXP002_PG_CONTAINER", "oe-pg18-exp002"),
    )
    parser.add_argument(
        "--pg-port",
        default=os.environ.get("EXP002_PG_PORT", "55438"),
    )
    return parser


def main() -> int:
    args = build_parser().parse_args()
    out = Path(args.out_dir)
    if not out.is_absolute():
        out = (REPO_ROOT / out).resolve()
    out = out.resolve()
    config = ensure_out_and_config(out, args)
    stages = (
        ["timing", "full", "blocks", "rowlog", "finalize"]
        if args.stage == "all"
        else [args.stage]
    )
    for stage in stages:
        if stage == "timing":
            run_timing_stage(out, args, config)
        elif stage == "full":
            run_full_stage(out, args, config)
        elif stage == "blocks":
            run_blocks_stage(out, args, config)
        elif stage == "rowlog":
            run_rowlog_stage(out, args, config)
        elif stage == "finalize":
            run_finalize_stage(out, args, config)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
