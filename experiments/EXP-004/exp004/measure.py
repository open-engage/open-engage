"""Shared measurement helpers for the EXP-004 harness."""

from __future__ import annotations

import gc
import hashlib
import json
import math
import os
import resource
import shutil
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa

from exp002 import fixture, rowlog
from exp004 import blocks as blockmod, model, wal

EXPERIMENT = "EXP-004"
SCHEMA = "exp004"
ROW_BATCH_ROWS = 250
BLOCK_ROWS = 65536
BLOCK_STORAGE_PRIMARY = "EXTERNAL"
BLOCK_STORAGE_SENSITIVITY = "EXTENDED"
CLEANUP_BATCH_ROWS = 50000
MERGE_ROWS = 2 * BLOCK_ROWS
FAULT_ROWS = 1000
DAILY_ROWS = 1_000_000
MEASURED_LABEL = "Measured (this goal)"
CALCULATED_LABEL = "Calculated"
MODELLED_LABEL = "Modelled"

HISTORICAL = {
    "historical_rowlog_bytes_per_event": 1124.0,
    "base001_rowlog_db_growth_bytes": 1_153_794_048,
    "base001_rowlog_wal_bytes": 3_375_169_568,
    "exp002_reference_parquet_bytes_per_event": 91.015606,
    "base001_row_count": 1_000_000,
}

NUMERIC_SNAPSHOT_KEYS = (
    "wal_bytes",
    "wal_records",
    "wal_fpi",
    "wal_buffers_full",
    "checkpoint_timed",
    "checkpoint_requested",
    "checkpoint_done",
    "checkpointer_write_time_ms",
    "checkpointer_sync_time_ms",
    "io_reads",
    "io_read_bytes",
    "io_read_time_ms",
    "io_writes",
    "io_write_bytes",
    "io_write_time_ms",
    "io_fsyncs",
    "io_fsync_time_ms",
    "io_extends",
    "io_extend_bytes",
    "io_extend_time_ms",
    "xact_commit",
    "xact_rollback",
    "tup_inserted",
    "tup_deleted",
    "temp_files",
    "temp_bytes",
    "db_size_bytes",
    "process_cpu_s",
    "child_cpu_s",
)


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def clock_anchor_utc() -> str:
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    return (epoch + timedelta(microseconds=fixture.CLOCK_ANCHOR_US)).isoformat()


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


def max_rss_bytes() -> int:
    value = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return int(value if sys.platform == "darwin" else value * 1024)


def dir_size(path: Path) -> int:
    if not path.exists():
        return 0
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())


def disk_free(path: Path) -> int:
    return int(shutil.disk_usage(path).free)


def sha256_file(path: Path) -> str:
    hasher = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def per_unit(total: float, units: int | float) -> float | None:
    if units is None or units <= 0:
        return None
    return float(total) / float(units)


def pg_ts_to_us(text: str) -> int:
    return rowlog._iso_to_us(rowlog._pg_ts_to_iso(text))


def row_log_key(distribution: str, n: int) -> str:
    if distribution == "reference" and n == 1_000_000:
        return "row_log_1m_reference"
    return f"row_log_{n // 1000}k_{distribution}"


def block_key(distribution: str, n: int, storage: str) -> str:
    suffix = f"{n // 1000}k_{distribution}" if not (
        distribution == "reference" and n == 1_000_000
    ) else "1m_reference"
    return f"block_direct_{storage.lower()}_{suffix}"


def hybrid_key(distribution: str, n: int) -> str:
    if distribution == "reference" and n == 1_000_000:
        return "hybrid_seal_1m_reference"
    return f"hybrid_seal_{n // 1000}k_{distribution}"


def existing_record(out: Path, **match) -> dict | None:
    for record in load_jsonl(out / "raw" / "measures.jsonl"):
        if all(record.get(key) == value for key, value in match.items()):
            return record
    return None


def check(
    out: Path,
    name: str,
    passed: bool,
    *,
    required: bool = True,
    details: dict | None = None,
    stage: str | None = None,
) -> dict:
    record = {
        "timestamp": now_iso(),
        "check": name,
        "passed": bool(passed),
        "required": bool(required),
        "details": details or {},
        "stage": stage,
    }
    append_jsonl(out / "raw" / "checks.jsonl", record)
    if not passed:
        log(out, f"CHECK FAILED {name}: {json.dumps(details or {}, sort_keys=True)[:400]}")
    return record


def checks_summary(out: Path) -> dict:
    records = load_jsonl(out / "raw" / "checks.jsonl")
    passed = sum(1 for r in records if r.get("passed"))
    failed = len(records) - passed
    required_failed = sum(
        1 for r in records if r.get("required", True) and not r.get("passed")
    )
    return {
        "total": len(records),
        "passed_count": passed,
        "failed_count": failed,
        "required_failed": required_failed,
        "items_file": "raw/checks.jsonl",
    }


class FixtureCache:
    """Deterministic fixture tables plus digest metadata, recorded under raw/fixture.jsonl."""

    def __init__(self, out: Path):
        self.out = out
        self.tables: dict[tuple, pa.Table] = {}
        self.meta: dict[tuple, dict] = {}
        self.digests: dict[tuple, dict] = {}
        self.late: dict[tuple, tuple[pa.Table, pa.Table, dict]] = {}
        self.path = out / "raw" / "fixture.jsonl"

    def _record(self, record: dict) -> None:
        append_jsonl(self.path, record)

    def get(self, distribution: str, n: int) -> pa.Table:
        key = ("table", distribution, n)
        if key in self.tables:
            return self.tables[key]
        start = time.perf_counter()
        table = fixture.table(distribution, n, batch_size=65536)
        wall = time.perf_counter() - start
        self.tables[key] = table
        meta = {
            "kind": "fixture",
            "dataset": "events",
            "distribution": distribution,
            "row_count": n,
            "seed": fixture.SEED,
            "clock_anchor_utc": clock_anchor_utc(),
            "uncompressed_bytes": table.nbytes,
            "schema_fingerprint": blockmod.SCHEMA_FINGERPRINT.hex(),
            "construction_wall_s": wall,
            "timestamp": now_iso(),
        }
        self.meta[key] = meta
        self._record(meta)
        log(self.out, f"fixture {distribution} n={n} constructed in {wall:.2f}s")
        return table

    def digest(self, distribution: str, n: int) -> dict:
        key = ("digest", distribution, n)
        if key in self.digests:
            return self.digests[key]
        table = self.get(distribution, n)
        start = time.perf_counter()
        logical = blockmod.logical_digest(table)
        rowlog_digest = blockmod.row_log_digest(table)
        wall = time.perf_counter() - start
        result = {
            "kind": "digest",
            "dataset": "events",
            "distribution": distribution,
            "row_count": n,
            "seed": fixture.SEED,
            "schema_fingerprint": blockmod.SCHEMA_FINGERPRINT.hex(),
            "uncompressed_bytes": table.nbytes,
            "logical_digest": logical,
            "canonical_digest": logical,
            "row_log_digest": rowlog_digest,
            "digest_wall_s": wall,
            "timestamp": now_iso(),
        }
        self.digests[key] = result
        self._record(result)
        log(self.out, f"fixture {distribution} n={n} digests computed in {wall:.2f}s")
        return result

    def get_late(self, window_rows: int, late_rows: int) -> tuple[pa.Table, pa.Table, dict]:
        key = ("late", window_rows, late_rows)
        if key in self.late:
            return self.late[key]
        start = time.perf_counter()
        base, late = blockmod.late_fixture(window_rows, late_rows, distribution="reference")
        build_wall = time.perf_counter() - start
        start = time.perf_counter()
        base_digest = blockmod.logical_digest(base)
        late_logical = blockmod.logical_digest(late)
        late_rowlog = blockmod.row_log_digest(late)
        union = blockmod.union_sorted([base, late])
        union_digest = blockmod.canonical_digest(union)
        digest_wall = time.perf_counter() - start
        result = {
            "base_digest": base_digest,
            "late_logical_digest": late_logical,
            "late_row_log_digest": late_rowlog,
            "union_canonical_digest": union_digest,
            "union_row_count": union.num_rows,
            "union_uncompressed_bytes": union.nbytes,
            "base_uncompressed_bytes": base.nbytes,
            "late_uncompressed_bytes": late.nbytes,
            "base_row_count": base.num_rows,
            "late_row_count": late.num_rows,
            "expected_base_ids": [str(uuid.UUID(bytes=v)) for v in base.column("event_id").to_pylist()],
            "expected_late_ids": [str(uuid.UUID(bytes=v)) for v in late.column("event_id").to_pylist()],
            "expected_union_ids": [str(uuid.UUID(bytes=v)) for v in union.column("event_id").to_pylist()],
        }
        self.late[key] = (base, late, result)
        for distribution, rows, logical, rowlog_digest, wall in (
            ("reference_base", base.num_rows, base_digest, None, build_wall),
            ("reference_late", late.num_rows, late_logical, late_rowlog, digest_wall),
            ("reference_late_union", union.num_rows, union_digest, None, 0.0),
        ):
            self._record(
                {
                    "kind": "fixture",
                    "dataset": "late_reseal",
                    "distribution": distribution,
                    "row_count": rows,
                    "window_rows": window_rows,
                    "late_rows": late_rows,
                    "seed": fixture.SEED,
                    "clock_anchor_utc": clock_anchor_utc(),
                    "logical_digest": logical,
                    "row_log_digest": rowlog_digest,
                    "construction_wall_s": wall,
                    "timestamp": now_iso(),
                }
            )
        log(
            self.out,
            f"late fixture window={window_rows} late={late_rows} constructed in {build_wall:.2f}s",
        )
        return self.late[key]


def take_snapshot(pg, db: str) -> dict:
    sql = """
SELECT pg_current_wal_lsn()::text,
       (SELECT wal_bytes FROM pg_stat_wal),
       (SELECT wal_records FROM pg_stat_wal),
       (SELECT wal_fpi FROM pg_stat_wal),
       (SELECT wal_buffers_full FROM pg_stat_wal),
       (SELECT stats_reset::text FROM pg_stat_wal),
       (SELECT num_timed FROM pg_stat_checkpointer),
       (SELECT num_requested FROM pg_stat_checkpointer),
       (SELECT num_done FROM pg_stat_checkpointer),
       (SELECT COALESCE(write_time, 0) FROM pg_stat_checkpointer),
       (SELECT COALESCE(sync_time, 0) FROM pg_stat_checkpointer),
       (SELECT COALESCE(sum(reads), 0) FROM pg_stat_io),
       (SELECT COALESCE(sum(read_bytes), 0) FROM pg_stat_io),
       (SELECT COALESCE(sum(read_time), 0) FROM pg_stat_io),
       (SELECT COALESCE(sum(writes), 0) FROM pg_stat_io),
       (SELECT COALESCE(sum(write_bytes), 0) FROM pg_stat_io),
       (SELECT COALESCE(sum(write_time), 0) FROM pg_stat_io),
       (SELECT COALESCE(sum(fsyncs), 0) FROM pg_stat_io),
       (SELECT COALESCE(sum(fsync_time), 0) FROM pg_stat_io),
       (SELECT COALESCE(sum(extends), 0) FROM pg_stat_io),
       (SELECT COALESCE(sum(extend_bytes), 0) FROM pg_stat_io),
       (SELECT COALESCE(sum(extend_time), 0) FROM pg_stat_io),
       (SELECT COALESCE(xact_commit, 0) FROM pg_stat_database WHERE datname = current_database()),
       (SELECT COALESCE(xact_rollback, 0) FROM pg_stat_database WHERE datname = current_database()),
       (SELECT COALESCE(tup_inserted, 0) FROM pg_stat_database WHERE datname = current_database()),
       (SELECT COALESCE(tup_deleted, 0) FROM pg_stat_database WHERE datname = current_database()),
       (SELECT COALESCE(temp_files, 0) FROM pg_stat_database WHERE datname = current_database()),
       (SELECT COALESCE(temp_bytes, 0) FROM pg_stat_database WHERE datname = current_database()),
       pg_database_size(current_database());
"""
    row = pg.query_one(db, sql)
    names = (
        "lsn",
        "wal_bytes",
        "wal_records",
        "wal_fpi",
        "wal_buffers_full",
        "wal_stats_reset",
        "checkpoint_timed",
        "checkpoint_requested",
        "checkpoint_done",
        "checkpointer_write_time_ms",
        "checkpointer_sync_time_ms",
        "io_reads",
        "io_read_bytes",
        "io_read_time_ms",
        "io_writes",
        "io_write_bytes",
        "io_write_time_ms",
        "io_fsyncs",
        "io_fsync_time_ms",
        "io_extends",
        "io_extend_bytes",
        "io_extend_time_ms",
        "xact_commit",
        "xact_rollback",
        "tup_inserted",
        "tup_deleted",
        "temp_files",
        "temp_bytes",
        "db_size_bytes",
    )
    snap = {}
    float_ms = {
        "checkpointer_write_time_ms",
        "checkpointer_sync_time_ms",
        "io_read_time_ms",
        "io_write_time_ms",
        "io_fsync_time_ms",
        "io_extend_time_ms",
    }
    for name, value in zip(names, row):
        if name in ("lsn", "wal_stats_reset"):
            snap[name] = value
        elif name in float_ms:
            snap[name] = int(round(float(value)))
        else:
            snap[name] = int(value)
    self_usage = resource.getrusage(resource.RUSAGE_SELF)
    child_usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    snap["lsn_int"] = wal.lsn_to_int(snap["lsn"])
    snap["process_cpu_s"] = float(self_usage.ru_utime + self_usage.ru_stime)
    snap["child_cpu_s"] = float(child_usage.ru_utime + child_usage.ru_stime)
    return snap


def snapshot_delta(before: dict, after: dict, names: tuple[str, ...] = NUMERIC_SNAPSHOT_KEYS) -> dict:
    delta = {}
    for name in names:
        if name not in before or name not in after:
            continue
        value = after[name] - before[name]
        if name in (
            "wal_bytes",
            "wal_records",
            "wal_fpi",
            "db_size_bytes",
            "process_cpu_s",
            "child_cpu_s",
        ) and value < 0:
            raise ValueError(f"negative snapshot delta for {name}: {value}")
        delta[name] = value
    delta["lsn_bytes"] = after["lsn_int"] - before["lsn_int"]
    if delta["lsn_bytes"] < 0:
        raise ValueError(f"negative LSN delta: {delta['lsn_bytes']}")
    return delta


def assert_durability(pg, db: str) -> dict:
    settings = pg.settings(db)
    if settings.get("fsync") != "on" or settings.get("synchronous_commit") != "on":
        raise RuntimeError(
            "EXP-004 requires fsync=on and synchronous_commit=on; got "
            f"fsync={settings.get('fsync')} synchronous_commit={settings.get('synchronous_commit')}"
        )
    return settings


def verify_visible_blocks_from_pg(
    pg,
    db: str,
    schema: str,
    *,
    expected_digests: dict[str, str] | None = None,
    expected_row_counts: dict[str, int] | None = None,
    expected_total_rows: int | None = None,
    expected_ids: list[str] | None = None,
) -> dict:
    start = time.perf_counter()
    visible = pg.fetch_visible_blocks(db, schema, with_data=False)
    mismatches: list[str] = []
    rows_total = 0
    bytes_total = 0
    digest_matches = 0
    id_rows: list[str] = []
    blocks_info = []
    for metadata in visible:
        bid = metadata["block_id"]
        fetched = pg.fetch_blocks(db, schema, [bid], with_data=True)[0]
        data = fetched["data"]
        bytes_total += len(data)
        if fetched["state"] != "ready":
            mismatches.append(f"{bid}:state={fetched['state']}")
        if fetched["checksum_sha256_hex"] != metadata["checksum_sha256_hex"]:
            mismatches.append(f"{bid}:checksum_column_mismatch")
        try:
            decoded = blockmod.decode_block(data, metadata["checksum_sha256_hex"])
        except Exception as exc:  # noqa: BLE001
            mismatches.append(f"{bid}:decode:{type(exc).__name__}:{exc}")
            blocks_info.append({"block_id": bid, "error": str(exc)})
            continue
        digest = blockmod.logical_digest(decoded)
        expected = (expected_digests or {}).get(bid)
        if expected is not None:
            if digest == expected:
                digest_matches += 1
            else:
                mismatches.append(f"{bid}:logical_digest_mismatch")
        expected_rows = (expected_row_counts or {}).get(bid)
        if expected_rows is not None and decoded.num_rows != expected_rows:
            mismatches.append(f"{bid}:row_count={decoded.num_rows}!={expected_rows}")
        if expected_ids is not None:
            id_rows.extend(
                str(uuid.UUID(bytes=v)) for v in decoded.column("event_id").to_pylist()
            )
        rows_total += decoded.num_rows
        blocks_info.append(
            {
                "block_id": bid,
                "state": fetched["state"],
                "level": fetched["level"],
                "rows": decoded.num_rows,
                "bytes": len(data),
                "logical_digest": digest,
                "digest_expected": expected,
                "row_count_expected": expected_rows,
            }
        )
        del decoded
        gc.collect()
    ids_result = None
    if expected_ids is not None:
        ids_result = model.reconcile_ids(expected_ids, id_rows)
        if not ids_result["ok"]:
            mismatches.append(
                "ids:missing={}:unexpected={}:duplicates={}".format(
                    len(ids_result["missing"]),
                    len(ids_result["unexpected"]),
                    len(ids_result["duplicates"]),
                )
            )
    if expected_total_rows is not None and rows_total != expected_total_rows:
        mismatches.append(f"total_rows={rows_total}!={expected_total_rows}")
    return {
        "ok": len(mismatches) == 0,
        "visible_blocks": len(visible),
        "rows": rows_total,
        "bytes_fetched": bytes_total,
        "digest_matches": digest_matches,
        "mismatches": mismatches,
        "blocks": blocks_info,
        "block_ids": [b["block_id"] for b in visible],
        "ids_ok": ids_result["ok"] if ids_result else None,
        "ids_missing": len(ids_result["missing"]) if ids_result else None,
        "ids_unexpected": len(ids_result["unexpected"]) if ids_result else None,
        "ids_duplicates": len(ids_result["duplicates"]) if ids_result else None,
        "decode_wall_s": time.perf_counter() - start,
    }


def relation_prefix(sizes: dict, table: str, n: int, pre_sizes: dict | None = None) -> dict:
    current = sizes.get(table)
    if not current:
        return {}
    keys = ("total_bytes", "table_bytes", "heap_bytes", "index_bytes", "toast_bytes")
    out = {}
    for key in keys:
        value = current.get(key, 0)
        if pre_sizes and pre_sizes.get(table):
            value = max(0, value - pre_sizes[table].get(key, 0))
        out[f"{table}_{key}_bytes_per_event"] = per_unit(value, n)
    return out
