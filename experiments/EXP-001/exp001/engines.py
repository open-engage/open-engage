"""Engine adapters, parity hashing, pushdown evidence and cancellation probes."""

import datetime
import hashlib
import json
import os
import re
import tempfile
import threading
import time
from decimal import Decimal

from . import fixture, queries

CANCEL_HEAVY_SQL = (
    "SELECT count(*) FROM events a CROSS JOIN events b "
    "WHERE a.event_id < b.event_id AND length(a.properties) >= length(b.properties)"
)

_EPOCH = datetime.datetime(1970, 1, 1)
_UNIT_MULT = {"B": 1, "KB": 1024, "MB": 1024**2, "GB": 1024**3}


def canonical_value(value):
    if value is None:
        return None
    if isinstance(value, datetime.datetime):
        delta = value - _EPOCH
        return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    if isinstance(value, (bytes, bytearray)):
        return bytes(value).hex()
    return value


def canonical_rows(rows):
    return [[canonical_value(v) for v in row] for row in rows]


def result_hash(rows):
    payload = json.dumps(
        canonical_rows(rows), separators=(",", ":"), ensure_ascii=False
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _bytes_from_metric(value):
    if not value:
        return None
    m = re.match(r"([\d.]+)\s*([KMG]?B)", value.strip())
    if not m:
        return None
    number = float(m.group(1))
    unit = m.group(2)
    return int(round(number * _UNIT_MULT[unit]))


class DataFusionEngine:
    name = "datafusion"

    def __init__(self, parquet_path):
        import datafusion

        self.parquet_path = str(parquet_path)
        self.ctx = datafusion.SessionContext()
        self.ctx.register_parquet("events", self.parquet_path)

    @staticmethod
    def _rows_from_batches(batches):
        if batches:
            names = batches[0].schema.names
            rows = []
            for batch in batches:
                for record in batch.to_pylist():
                    rows.append(tuple(record[name] for name in names))
            return rows
        return []

    @staticmethod
    def _rows_from_df(df):
        batches = df.collect()
        if batches:
            return DataFusionEngine._rows_from_batches(batches)
        try:
            table = df.to_arrow_table()
            names = table.column_names
            return [
                tuple(record[name] for name in names)
                for record in table.to_pylist()
            ]
        except Exception:
            return []

    def execute_timed(self, sql):
        start = time.perf_counter()
        batches = self.ctx.sql(sql).collect()
        elapsed_ms = (time.perf_counter() - start) * 1000.0
        rows = self._rows_from_batches(batches) if batches else []
        return canonical_rows(rows), elapsed_ms

    def execute(self, sql):
        return canonical_rows(self._rows_from_df(self.ctx.sql(sql)))

    def _explain_rows(self, prefix, sql):
        batches = self.ctx.sql(prefix + " " + sql).collect()
        parts = []
        for batch in batches:
            for record in batch.to_pylist():
                parts.append(str(record.get("plan", "")))
        return "\n".join(parts)

    def explain(self, sql):
        return self._explain_rows("EXPLAIN", sql)

    def explain_analyze(self, sql):
        return self._explain_rows("EXPLAIN ANALYZE", sql)


class DuckDBEngine:
    name = "duckdb"

    def __init__(self, parquet_path):
        import duckdb

        self.parquet_path = str(parquet_path)
        self.con = duckdb.connect()
        escaped = self.parquet_path.replace("'", "''")
        self.con.execute(
            "CREATE VIEW events AS SELECT * FROM read_parquet('%s')" % escaped
        )

    def execute_timed(self, sql):
        start = time.perf_counter()
        rows = self.con.execute(sql).fetchall()
        elapsed_ms = (time.perf_counter() - start) * 1000.0
        return canonical_rows(rows), elapsed_ms

    def execute(self, sql):
        return canonical_rows(self.con.execute(sql).fetchall())

    def _explain_rows(self, prefix, sql):
        rows = self.con.execute(prefix + " " + sql).fetchall()
        return "\n".join(str(row[1]) for row in rows)

    def explain(self, sql):
        return self._explain_rows("EXPLAIN", sql)

    def explain_analyze(self, sql):
        return self._explain_rows("EXPLAIN ANALYZE", sql)


def _duckdb_profile(parquet_path, sql):
    """Run one query on a fresh connection with JSON profiling to capture read counters."""
    import duckdb

    out_dir = tempfile.mkdtemp(prefix="exp001-prof-")
    out_path = os.path.join(out_dir, "profile.json")
    con = duckdb.connect()
    try:
        escaped = str(parquet_path).replace("'", "''")
        con.execute(
            "CREATE VIEW events AS SELECT * FROM read_parquet('%s')" % escaped
        )
        con.execute("PRAGMA enable_profiling='json'")
        con.execute("PRAGMA profiling_output='%s'" % out_path.replace("'", "''"))
        con.execute(sql).fetchall()
        con.execute("PRAGMA disable_profiling")
        if not os.path.exists(out_path):
            return None
        with open(out_path, "r", encoding="utf-8") as handle:
            profile = json.load(handle)
    finally:
        try:
            con.close()
        except Exception:
            pass
        try:
            if os.path.exists(out_path):
                os.remove(out_path)
            os.rmdir(out_dir)
        except Exception:
            pass
    scans = []

    def walk(node):
        if node.get("operator_name") in ("READ_PARQUET", "TABLE_SCAN"):
            extra = node.get("extra_info", {}) or {}
            scans.append(
                {
                    "operator_name": node.get("operator_name"),
                    "rows_scanned": node.get("operator_rows_scanned"),
                    "cardinality": node.get("operator_cardinality"),
                    "projections": extra.get("Projections"),
                    "filters": extra.get("Filters"),
                    "total_files_read": extra.get("Total Files Read"),
                }
            )
        for child in node.get("children", []) or []:
            walk(child)

    walk(profile)
    return {
        "total_bytes_read": profile.get("total_bytes_read"),
        "cumulative_rows_scanned": profile.get("cumulative_rows_scanned"),
        "latency_s": profile.get("latency"),
        "rows_returned": profile.get("rows_returned"),
        "system_peak_buffer_memory": profile.get("system_peak_buffer_memory"),
        "cpu_time_s": profile.get("cpu_time"),
        "scans": scans,
    }


def _parse_datafusion_evidence(explain_text, analyze_text, parquet_path):
    file_size = os.path.getsize(parquet_path)
    source_lines = [
        line for line in analyze_text.splitlines() if "DataSourceExec" in line
    ]
    source_line = source_lines[0] if source_lines else analyze_text
    proj_match = re.search(r"projection=\[([^\]]*)\]", source_line)
    projection_columns = []
    if proj_match:
        projection_columns = [
            col.strip().split("@")[0].strip()
            for col in proj_match.group(1).split(",")
            if col.strip()
        ]
    pred_match = re.search(r"predicate=(.*?)(?:, pruning_predicate=|, required_guarantees=|\s*$)", source_line)
    predicate_text = pred_match.group(1).strip() if pred_match else ""
    rg_match = re.search(
        r"row_groups_pruned_statistics=(\d+) total\s*[→\-]+\s*(\d+) matched",
        source_line,
    )
    row_groups_total = int(rg_match.group(1)) if rg_match else None
    row_groups_matched = int(rg_match.group(2)) if rg_match else None
    row_groups_pruned = (
        row_groups_total - row_groups_matched
        if row_groups_total is not None and row_groups_matched is not None
        else None
    )
    metrics = {}
    for key in (
        "output_rows",
        "bytes_scanned",
        "bytes_processed",
        "row_groups_pruned_statistics",
        "page_index_pages_pruned",
        "files_ranges_pruned_statistics",
        "files_processed",
        "scan_efficiency_ratio",
        "spill_count",
        "spilled_bytes",
        "pushdown_rows_pruned",
    ):
        m = re.search(re.escape(key) + r"=([^,\]]+)", source_line)
        if m:
            metrics[key] = m.group(1).strip()
    bytes_scanned = _bytes_from_metric(metrics.get("bytes_scanned"))
    properties_referenced = ("properties" in projection_columns) or bool(
        re.search(r"\bproperties\b", analyze_text)
    )
    return {
        "explain_text": explain_text,
        "analyze_text": analyze_text,
        "projection_columns": projection_columns,
        "projection_pushdown": bool(projection_columns),
        "predicate_text": predicate_text,
        "predicate_pushdown": bool(predicate_text),
        "properties_referenced": properties_referenced,
        "row_groups_total": row_groups_total,
        "row_groups_matched": row_groups_matched,
        "row_groups_pruned": row_groups_pruned,
        "bytes_scanned": bytes_scanned,
        "metrics": metrics,
        "file_size_bytes": file_size,
    }


def _parse_duckdb_evidence(explain_text, analyze_text, profile, parquet_path, query):
    file_size = os.path.getsize(parquet_path)
    combined = explain_text + "\n" + analyze_text
    columns_mentioned = [
        col
        for col in fixture.EVENT_COLUMNS
        if re.search(r"\b" + re.escape(col) + r"\b", combined)
    ]
    profiles = profile or {}
    total_bytes_read = profiles.get("total_bytes_read")
    scans = profiles.get("scans") or []
    scan_filters_present = ("Filters:" in combined) or any(
        bool(scan.get("filters")) for scan in scans
    )
    bytes_read_below_file_size = (
        total_bytes_read is not None and total_bytes_read < file_size
    )
    # DuckDB does not expose row-group skip counters; require both a filtered
    # scan node and bytes read below file size as bytes-read/plan evidence.
    filtered_scan_bytes_read_evidence = None
    if query.get("expects_row_group_pruning"):
        filtered_scan_bytes_read_evidence = (
            scan_filters_present and bytes_read_below_file_size
        )
    scan_is_parquet = "READ_PARQUET" in combined
    return {
        "explain_text": explain_text,
        "analyze_text": analyze_text,
        "profile": profile,
        "scan_is_parquet": scan_is_parquet,
        "projection_clause_present": "Projections:" in combined,
        "projection_pushdown": scan_is_parquet and not ("properties" in columns_mentioned),
        "predicate_pushdown": (
            scan_is_parquet
            and query.get("has_predicate", False)
            and scan_filters_present
        ),
        "properties_referenced": "properties" in columns_mentioned,
        "columns_mentioned": columns_mentioned,
        "file_size_bytes": file_size,
        "pruning_bytes_read": total_bytes_read,
        "scan_filters_present": scan_filters_present,
        "bytes_read_below_file_size": bytes_read_below_file_size,
        "filtered_scan_bytes_read_evidence": filtered_scan_bytes_read_evidence,
    }


def collect_pushdown_evidence(engine_name, parquet_path):
    engine = (
        DataFusionEngine(parquet_path)
        if engine_name == "datafusion"
        else DuckDBEngine(parquet_path)
    )
    result = {}
    for query in queries.QUERIES:
        explain_text = engine.explain(query["sql"])
        analyze_text = engine.explain_analyze(query["sql"])
        if engine_name == "datafusion":
            evidence = _parse_datafusion_evidence(
                explain_text, analyze_text, parquet_path
            )
        else:
            profile = _duckdb_profile(parquet_path, query["sql"])
            evidence = _parse_duckdb_evidence(
                explain_text, analyze_text, profile, parquet_path, query
            )
        evidence["engine"] = engine_name
        evidence["query"] = query["name"]
        result[query["name"]] = evidence
    return result


def duckdb_cancellation_probe(
    parquet_path, expected_rows, interrupt_after_s=0.2, join_timeout_s=8.0
):
    import duckdb

    con = duckdb.connect()
    escaped = str(parquet_path).replace("'", "''")
    con.execute("CREATE VIEW events AS SELECT * FROM read_parquet('%s')" % escaped)
    record = {
        "engine": "duckdb",
        "supported": hasattr(duckdb.DuckDBPyConnection, "interrupt"),
        "api": "DuckDBPyConnection.interrupt() called from another thread",
        "heavy_sql": CANCEL_HEAVY_SQL,
        "interrupt_after_s": interrupt_after_s,
        "join_timeout_s": join_timeout_s,
    }
    box = {}

    def run():
        start = time.perf_counter()
        try:
            con.execute(CANCEL_HEAVY_SQL).fetchall()
            box["status"] = "completed"
        except Exception as exc:  # noqa: BLE001 - recording engine error honestly
            box["status"] = "error"
            box["error"] = type(exc).__name__ + ": " + str(exc)
        box["thread_elapsed_ms"] = (time.perf_counter() - start) * 1000.0

    thread = threading.Thread(target=run)
    thread.start()
    time.sleep(interrupt_after_s)
    interrupt_start = time.perf_counter()
    con.interrupt()
    interrupt_call_ms = (time.perf_counter() - interrupt_start) * 1000.0
    thread.join(join_timeout_s)
    joined = not thread.is_alive()
    stop_latency_ms = (
        (time.perf_counter() - interrupt_start) * 1000.0 if joined else None
    )
    record.update(
        {
            "status": box.get("status"),
            "error": box.get("error"),
            "interrupted": box.get("status") == "error"
            and "interrupt" in (box.get("error") or "").lower(),
            "joined": joined,
            "interrupt_call_ms": interrupt_call_ms,
            "stop_latency_ms": stop_latency_ms,
            "thread_elapsed_ms": box.get("thread_elapsed_ms"),
        }
    )
    try:
        post = con.execute("SELECT count(*) FROM events").fetchall()[0][0]
        record["post_check_rows"] = int(post)
        record["usable_after"] = record["post_check_rows"] == expected_rows
    except Exception as exc:  # noqa: BLE001
        record["usable_after"] = False
        record["post_error"] = type(exc).__name__ + ": " + str(exc)
    finally:
        con.close()
    return record


def datafusion_cancellation_probe(parquet_path, expected_rows):
    import datafusion

    ctx = datafusion.SessionContext()
    ctx.register_parquet("events", str(parquet_path))
    api_surface = dir(ctx) + dir(datafusion.DataFrame) + dir(datafusion.SessionConfig)
    matches = sorted(
        {
            name
            for name in api_surface
            if not name.startswith("_")
            and any(key in name.lower() for key in ("cancel", "interrupt", "timeout", "abort"))
        }
    )
    record = {
        "engine": "datafusion",
        "datafusion_version": getattr(datafusion, "__version__", "unknown"),
        "probed_api_matches": matches,
        "supported": False,
        "api": None,
        "heavy_sql": None,
    }
    if matches:
        record["reason"] = (
            "attribute names matching cancel/interrupt/timeout/abort exist on the "
            "DataFusion Python binding 56.0.0 API surface (%s); no documented "
            "caller-invoked in-flight cancellation or timeout API was identified, "
            "so cancellation latency is not measured"
            % ", ".join(matches)
        )
    else:
        record["reason"] = (
            "DataFusion Python binding 56.0.0 exposes no query cancellation or "
            "timeout API on SessionContext/DataFrame/SessionConfig; Rust TaskContext "
            "cancellation is not surfaced to Python"
        )
    try:
        try:
            ctx.sql("SELECT * FROM __exp001_missing_table__").collect()
            record["failed_query_error"] = None
        except Exception as exc:  # noqa: BLE001
            record["failed_query_error"] = type(exc).__name__ + ": " + str(exc)[:300]
        post_rows = ctx.sql("SELECT count(*) AS n FROM events").collect()
        post = DataFusionEngine._rows_from_batches(post_rows)[0][0]
        record["post_check_rows"] = int(post)
        record["usable_after"] = record["post_check_rows"] == expected_rows
    except Exception as exc:  # noqa: BLE001
        record["usable_after"] = False
        record["post_error"] = type(exc).__name__ + ": " + str(exc)
    return record
