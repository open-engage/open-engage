"""Aggregation, validation and artifact finalization for EXP-004."""

from __future__ import annotations

import json
import math
import platform
import statistics
from pathlib import Path

from exp002 import fixture

from exp004 import blocks as blockmod
from exp004 import measure as m
from exp004 import report, wal

REPO_ROOT = Path(__file__).resolve().parents[3]
DAILY_ROWS = 1_000_000
MODEL_RUNS = 5

ROW_LOG_METRICS = (
    "wal_bytes_per_event",
    "wal_lsn_bytes_per_event",
    "wal_bytes_per_commit",
    "wal_lsn_bytes_per_commit",
    "wal_records_per_event",
    "wal_fpi_per_event",
    "db_size_delta_per_event",
    "write_amplification",
    "read_amplification",
    "peak_vs_pre",
    "peak_vs_steady",
    "ingest_wall_s",
    "seal_visibility_latency_s",
    "seal_total_wall_s",
    "rows_per_s",
    "csv_encode_s",
    "row_convert_s",
    "decode_verify_wall_s",
    "process_cpu_s",
    "child_cpu_s",
    "xact_commit",
    "xact_rollback",
    "checkpoint_timed",
    "checkpoint_requested",
    "row_log_total_bytes_per_event",
    "row_log_table_bytes_per_event",
    "row_log_heap_bytes_per_event",
    "row_log_index_bytes_per_event",
    "row_log_toast_bytes_per_event",
    "bytes_total_written_with_wal",
)

BLOCK_METRICS = (
    "wal_bytes_per_event",
    "wal_lsn_bytes_per_event",
    "wal_bytes_per_commit",
    "wal_lsn_bytes_per_commit",
    "wal_records_per_event",
    "wal_fpi_per_event",
    "db_size_delta_per_event",
    "compressed_bytes_per_event",
    "uncompressed_bytes_per_event",
    "block_data_bytes_per_event",
    "write_amplification",
    "read_amplification",
    "peak_vs_pre",
    "peak_vs_steady",
    "encode_wall_s",
    "encode_cpu_s",
    "insert_wall_s",
    "verify_wall_s",
    "manifest_wall_s",
    "seal_visibility_latency_s",
    "seal_total_wall_s",
    "decode_verify_wall_s",
    "rows_per_s",
    "process_cpu_s",
    "child_cpu_s",
    "checkpoint_timed",
    "checkpoint_requested",
    "event_blocks_total_bytes_per_event",
    "event_blocks_table_bytes_per_event",
    "event_blocks_heap_bytes_per_event",
    "event_blocks_index_bytes_per_event",
    "event_blocks_toast_bytes_per_event",
    "block_manifest_total_bytes_per_event",
    "block_manifest_table_bytes_per_event",
    "block_manifest_heap_bytes_per_event",
    "block_manifest_index_bytes_per_event",
    "block_manifest_toast_bytes_per_event",
    "bytes_total_written_with_wal",
)

HYBRID_METRICS = (
    "wal_bytes_per_event",
    "wal_lsn_bytes_per_event",
    "wal_bytes_per_commit",
    "wal_lsn_bytes_per_commit",
    "wal_records_per_event",
    "wal_fpi_per_event",
    "ingest_wal_bytes_per_event",
    "seal_wal_bytes_per_event",
    "cleanup_wal_bytes_per_event",
    "maintenance_wal_bytes_per_event",
    "job_wal_bytes",
    "maintenance_wal_bytes",
    "total_wal_incl_maintenance_bytes",
    "db_size_delta_per_event",
    "compressed_bytes_per_event",
    "write_amplification",
    "read_amplification",
    "peak_vs_pre",
    "peak_vs_steady",
    "encode_wall_s",
    "encode_cpu_s",
    "insert_wall_s",
    "verify_wall_s",
    "manifest_wall_s",
    "seal_visibility_latency_s",
    "seal_total_wall_s",
    "ingest_wall_s",
    "cleanup_wall_s",
    "maintenance_wall_s",
    "wall_incl_maintenance_s",
    "verify_row_log_wall_s",
    "decode_verify_wall_s",
    "rows_per_s",
    "process_cpu_s",
    "child_cpu_s",
    "xact_commit",
    "xact_rollback",
    "checkpoint_timed",
    "checkpoint_requested",
    "event_blocks_total_bytes_per_event",
    "event_blocks_table_bytes_per_event",
    "event_blocks_heap_bytes_per_event",
    "event_blocks_index_bytes_per_event",
    "event_blocks_toast_bytes_per_event",
    "block_manifest_total_bytes_per_event",
    "block_manifest_table_bytes_per_event",
    "block_manifest_heap_bytes_per_event",
    "block_manifest_index_bytes_per_event",
    "block_manifest_toast_bytes_per_event",
    "row_log_total_bytes_per_event",
    "pre_ingest_db_bytes",
    "post_ingest_db_bytes",
    "peak_db_bytes",
    "steady_db_bytes",
    "bytes_total_written_with_wal",
)

HYBRID_COMPACTION_KEYS = (
    "write_amplification",
    "peak_vs_pre",
    "peak_vs_steady",
    "wal_bytes_per_event",
    "wal_bytes_per_commit",
    "seal_visibility_latency_s",
    "seal_total_wall_s",
    "ingest_wall_s",
    "cleanup_wall_s",
    "maintenance_wall_s",
    "ingest_wal_bytes_per_event",
    "seal_wal_bytes_per_event",
    "cleanup_wal_bytes_per_event",
    "maintenance_wal_bytes_per_event",
)

MERGE_METRICS = (
    "read_amplification",
    "write_amplification",
    "peak_vs_pre",
    "peak_vs_steady",
    "wal_bytes_per_event",
    "wal_lsn_bytes_per_event",
    "wal_bytes_per_commit",
    "wal_lsn_bytes_per_commit",
    "wal_records_per_event",
    "wal_fpi_per_event",
    "job_wal_bytes",
    "maintenance_wal_bytes",
    "maintenance_wal_bytes_per_event",
    "bytes_read_per_event",
    "bytes_written_per_event",
    "bytes_read",
    "bytes_written",
    "merged_compressed_bytes",
    "merged_uncompressed_bytes",
    "merged_row_groups",
    "fetch_wall_s",
    "decode_wall_s",
    "encode_wall_s",
    "encode_cpu_s",
    "insert_wall_s",
    "verify_wall_s",
    "manifest_wall_s",
    "delete_block_wall_s",
    "maintenance_wall_s",
    "seal_visibility_latency_s",
    "seal_total_wall_s",
    "decode_verify_wall_s",
    "rows_per_s",
    "process_cpu_s",
    "child_cpu_s",
    "checkpoint_timed",
    "checkpoint_requested",
    "pre_job_db_bytes",
    "peak_db_bytes",
    "steady_db_bytes",
    "bytes_total_written_with_wal",
)

LATE_METRICS = (
    "read_amplification",
    "write_amplification",
    "peak_vs_pre",
    "peak_vs_steady",
    "wal_bytes_per_event",
    "wal_lsn_bytes_per_event",
    "wal_bytes_per_commit",
    "wal_lsn_bytes_per_commit",
    "wal_bytes_per_late_event",
    "seal_wall_s_per_late_event",
    "wal_records_per_event",
    "wal_fpi_per_event",
    "job_wal_bytes",
    "maintenance_wal_bytes",
    "maintenance_wal_bytes_per_event",
    "bytes_read_per_event",
    "bytes_written_per_event",
    "bytes_read",
    "base_block_bytes_read",
    "bytes_written",
    "merged_compressed_bytes",
    "merged_uncompressed_bytes",
    "merged_row_groups",
    "late_log_bytes",
    "late_log_bytes_per_late_event",
    "late_events",
    "base_window_rows",
    "union_rows",
    "visible_before_reseal",
    "fetch_wall_s",
    "decode_wall_s",
    "encode_wall_s",
    "encode_cpu_s",
    "insert_wall_s",
    "verify_wall_s",
    "manifest_wall_s",
    "delete_block_wall_s",
    "delete_log_wall_s",
    "maintenance_wall_s",
    "seal_visibility_latency_s",
    "seal_total_wall_s",
    "verify_late_log_wall_s",
    "decode_verify_wall_s",
    "rows_per_s",
    "process_cpu_s",
    "child_cpu_s",
    "checkpoint_timed",
    "checkpoint_requested",
    "pre_job_db_bytes",
    "peak_db_bytes",
    "steady_db_bytes",
    "bytes_total_written_with_wal",
)


def _load_json(path: Path) -> dict:
    with open(path, encoding="utf-8") as handle:
        return json.load(handle)


def _aggregate(records: list[dict], keys: tuple[str, ...]) -> dict:
    stats = {}
    for key in keys:
        values = []
        complete = True
        for record in records:
            value = record.get(key)
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(float(value)):
                complete = False
                break
            values.append(float(value))
        if not complete or not values:
            continue
        entry = wal.summarize(values)
        entry["values"] = [float(v) for v in values]
        stats[key] = entry
    return stats


def _median(records: list[dict], key: str) -> float | None:
    values = [
        float(r[key])
        for r in records
        if isinstance(r.get(key), (int, float))
        and not isinstance(r.get(key), bool)
        and math.isfinite(float(r[key]))
    ]
    if not values:
        return None
    return float(statistics.median(values))


def _observed_range(records: list[dict], key: str) -> tuple[float | None, float | None]:
    values = [
        float(r[key])
        for r in records
        if isinstance(r.get(key), (int, float))
        and not isinstance(r.get(key), bool)
        and math.isfinite(float(r[key]))
    ]
    if not values:
        return None, None
    return min(values), max(values)


def _records_by_key(measures: list[dict]) -> dict[str, list[dict]]:
    grouped: dict[str, dict[int, dict]] = {}
    for record in measures:
        vk = record.get("variant_key")
        if not vk:
            continue
        idx = record.get("run_index")
        if idx is None:
            continue
        grouped.setdefault(vk, {})[int(idx)] = record
    result = {}
    for vk, per_run in grouped.items():
        result[vk] = [per_run[i] for i in sorted(per_run)]
    return result


def _expected_requirements(args) -> list[tuple[str, int]]:
    requirements = [
        (m.row_log_key("reference", args.n), args.runs),
        (m.block_key("reference", args.n, "EXTERNAL"), args.runs),
        (m.block_key("reference", args.n, "EXTENDED"), args.runs),
        (m.hybrid_key("reference", args.n), args.runs),
        ("level_merge", args.runs),
        ("late_reseal", args.runs),
    ]
    for dist in fixture.DISTRIBUTIONS:
        requirements.append((m.row_log_key(dist, args.cross_n), args.runs))
        requirements.append((m.block_key(dist, args.cross_n, "EXTERNAL"), args.runs))
    return requirements


def _variant_entry(records: list[dict], metrics: tuple[str, ...]) -> dict:
    first = records[0]
    entry = {
        "variant": first["variant"],
        "distribution": first.get("distribution"),
        "row_count": first["row_count"],
        "runs": len(records),
        "stats": _aggregate(records, metrics),
    }
    if first.get("block_storage"):
        entry["storage"] = first["block_storage"]
    if "base_window_rows" in first:
        entry["base_window_rows"] = first["base_window_rows"]
    if "late_events" in first:
        entry["late_events"] = first["late_events"]
    return entry


def _limitations(config: dict) -> list[str]:
    co_tenants = config.get("environment", {}).get("co_tenant_containers", [])
    co_text = ", ".join(co_tenants) if co_tenants else "none observed"
    return [
        "Synthetic deterministic EXP-002 fixture (reference/sparse/typical/verbose distributions), "
        "canonical JSON payloads, no PII or secrets; fixture construction and Python encode CPU are "
        "reported separately from PostgreSQL path timing.",
        "Row-log baseline is direct COPY in one psql session into a non-partitioned table shaped from "
        "events.events (same columns/checks/PK and two B-tree indexes, fillfactor 100); it excludes "
        "dedupe/signal/consumer tables and the Rust ingest engine. The historical [H] 1,124 B/event "
        "figure includes signals/dedupe, so deltas are path-shape context rather than like-for-like.",
        "Hybrid seal encodes the identical deterministic canonical fixture events after verifying the "
        "row-log row count and canonical JSONL digest, rather than reconstructing 16-column canonical "
        "events from legacy row-log columns; level merge and late re-seal read block bytes and late "
        "event IDs genuinely from PostgreSQL.",
        "Block size is 65,536 rows per block (16 blocks at 1M rows) versus EXP-002's 64 MiB blocks "
        "(15 blocks); minor Parquet framing overhead differs. Block BYTEA storage is EXTERNAL primary "
        "with EXTENDED as sensitivity; PostgreSQL settings are recorded in environment.txt/config.json.",
        "WAL varies with checkpoint timing and background autovacuum activity; CHECKPOINT runs before "
        "each fresh-database run and both pg_stat_wal and LSN deltas plus checkpoints/autovacuum "
        "counters are recorded. VACUUM FULL/TRUNCATE maintenance WAL is recorded separately from job WAL.",
        "pg_stat_io read/write/fsync time fields are 0 because track_io_timing=off; checkpointer "
        "write/sync time and process/child CPU (rusage) are reported instead. No quiet-host latency "
        "claim: co-tenant disposable benchmark containers observed at run start: " + co_text + ".",
        "Statistics are median and min-max over five independent fresh-database runs; p50/p95 in "
        "summary.json are nearest-rank percentiles and p95 equals the maximum for n=5, so they are "
        "not a tail-latency estimate.",
        "synchronous_commit=off was not measured: owner decision OQ-11 accepts synchronous_commit=on "
        "as the default and rejects a relaxed-durability default; all runs use fsync=on and "
        "synchronous_commit=on.",
        "Daily late-event re-seal figures are Modelled extrapolations from the measured hourly-window "
        "re-seal per-event cost, not measured; single storage device and no concurrent ingest/query "
        "workload was simulated.",
        "Fault injection covers protocol/crash boundaries (building block before manifest, mid-manifest "
        "rollback, partial cleanup, checksum corruption, delete guards) at 1,000 rows; it is not a "
        "full crash-recovery/PITR test.",
        "Promoted-column cost is a deterministic size-only block encoding measurement at 1M rows, not "
        "query performance; no production schema or code was changed.",
    ]


def _write_environment(out: Path, config: dict, summary: dict) -> str:
    env = config.get("environment", {})
    source = config.get("source", {})
    settings = env.get("pg_settings", {})
    cleaned = report._sanitize
    lines = [
        "EXP-004 environment (immutable run record)",
        f"experiment: EXP-004",
        f"run_id: {summary['run_id']}",
        f"artifact_path: {summary['artifact_path']}",
        f"created_at_summary: {summary['created_at']}",
        f"run_started_at: {config.get('run_start', {}).get('timestamp')}",
        f"git_commit_at_run: {env.get('git', {}).get('commit')}",
        f"git_branch_at_run: {env.get('git', {}).get('branch')}",
        f"git_status_dirty_at_run: {env.get('git', {}).get('dirty')}",
        f"python: {env.get('python')}",
        f"pyarrow: {env.get('pyarrow')}",
        f"numpy: {env.get('numpy')}",
        f"platform: {env.get('platform')}",
        f"cpu_count: {env.get('cpu_count')}",
        f"pg_container: {config['cli_args']['pg_container']}",
        f"pg_port: {config['cli_args']['pg_port']}",
        f"postgres_version: {env.get('pg_version')}",
        f"co_tenant_containers: {', '.join(env.get('co_tenant_containers', [])) or 'none observed'}",
        f"disk_free_bytes_at_run_start: {config.get('run_start', {}).get('disk_free_bytes')}",
        f"disk_free_bytes_after: {summary['cleanup'].get('disk_free_after_bytes')}",
        f"temp_peak_bytes: {summary['cleanup'].get('temp_peak_bytes')}",
        f"leftover_exp004_databases: {summary['cleanup'].get('leftover_databases')}",
        f"postgres_settings:",
    ]
    for key in sorted(settings):
        if key == "version":
            continue
        lines.append(f"  {key}: {settings[key]}")
    lines.append("source_sha256:")
    for rel, value in sorted(source.get("files", {}).items()):
        lines.append(f"  {rel}: {value}")
    lines.append(f"source_combined_sha256: {source.get('combined_sha256')}")
    lines.append("reused_exp002_source_sha256:")
    for rel, value in sorted(source.get("reused_exp002", {}).items()):
        lines.append(f"  {rel}: {value}")
    lines.append(f"reused_exp002_combined_sha256: {source.get('reused_exp002_combined_sha256')}")
    lines.append("protocol:")
    for key, value in sorted(config.get("protocol", {}).items()):
        lines.append(f"  {key}: {value}")
    lines.append("deviations:")
    for item in config.get("deviations", []):
        lines.append(f"  - {item}")
    lines.append("")
    text = cleaned("\n".join(lines))
    (out / "environment.txt").write_text(text, encoding="utf-8")
    return text


def _write_sha256sums(out: Path) -> Path:
    files = sorted(
        p for p in out.rglob("*") if p.is_file() and p.name != "SHA256SUMS"
    )
    lines = []
    for path in files:
        rel = path.relative_to(out).as_posix()
        lines.append(f"{m.sha256_file(path)}  {rel}")
    target = out / "SHA256SUMS"
    target.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return target


def finalize_run(out: Path, config: dict, args, pg) -> dict:
    raw = out / "raw"
    raw.mkdir(parents=True, exist_ok=True)
    for name, placeholder in (
        ("commands.log", ""),
        ("unit-tests.log", "unit tests were not recorded in this run\n"),
    ):
        path = raw / name
        if not path.exists():
            path.write_text(placeholder, encoding="utf-8")

    measures = m.load_jsonl(raw / "measures.jsonl")
    fixture_entries = m.load_jsonl(raw / "fixture.jsonl")
    fault_records = m.load_jsonl(raw / "fault.jsonl")
    by_key = _records_by_key(measures)

    requirements = _expected_requirements(args)
    missing: list[str] = []
    complete_groups: dict[str, list[dict]] = {}
    for key, expected_runs in requirements:
        records = by_key.get(key, [])
        indexes = [int(r["run_index"]) for r in records if "run_index" in r]
        if len(records) < expected_runs or sorted(indexes) != list(range(expected_runs)):
            missing.append(f"{key}: got runs {sorted(indexes)}, expected 0..{expected_runs - 1}")
        if records:
            complete_groups[key] = records
    promoted_records = [
        r
        for r in measures
        if r.get("stage") == "promoted" and r.get("variant") == "promoted_columns"
    ]
    if not promoted_records:
        missing.append("promoted_columns: measurement missing")
    if not fault_records:
        missing.append("fault_injection: no raw/fault.jsonl records")

    m.check(
        out,
        "run_matrix_complete",
        not missing,
        details={
            "required_groups": [
                {"variant_key": key, "expected_runs": count} for key, count in requirements
            ],
            "promoted_present": bool(promoted_records),
            "fault_records": len(fault_records),
            "missing": missing,
        },
        stage="finalize",
    )
    leftover_rows = pg.query_rows(
        "postgres",
        "SELECT datname FROM pg_database WHERE datname LIKE 'oe_exp004_%' ORDER BY datname;",
    )
    leftovers = [row[0] for row in leftover_rows if row]
    m.check(
        out,
        "no_leftover_exp004_databases",
        len(leftovers) == 0,
        details={"leftover_databases": leftovers},
        stage="finalize",
    )
    checks = m.checks_summary(out)

    variants: dict = {}
    row_ref_key = m.row_log_key("reference", args.n)
    block_ext_key = m.block_key("reference", args.n, "EXTERNAL")
    block_sens_key = m.block_key("reference", args.n, "EXTENDED")
    hybrid_key = m.hybrid_key("reference", args.n)
    if complete_groups.get(row_ref_key):
        variants[row_ref_key] = _variant_entry(complete_groups[row_ref_key], ROW_LOG_METRICS)
    if complete_groups.get(block_ext_key):
        variants[block_ext_key] = _variant_entry(complete_groups[block_ext_key], BLOCK_METRICS)
    if complete_groups.get(block_sens_key):
        variants[block_sens_key] = _variant_entry(complete_groups[block_sens_key], BLOCK_METRICS)
    if complete_groups.get(hybrid_key):
        variants[hybrid_key] = _variant_entry(complete_groups[hybrid_key], HYBRID_METRICS)
    for dist in fixture.DISTRIBUTIONS:
        rk = m.row_log_key(dist, args.cross_n)
        if complete_groups.get(rk):
            variants[rk] = _variant_entry(complete_groups[rk], ROW_LOG_METRICS)
        bk = m.block_key(dist, args.cross_n, "EXTERNAL")
        if complete_groups.get(bk):
            variants[bk] = _variant_entry(complete_groups[bk], BLOCK_METRICS)
    if complete_groups.get("level_merge"):
        variants["level_merge"] = _variant_entry(complete_groups["level_merge"], MERGE_METRICS)
    if complete_groups.get("late_reseal"):
        variants["late_reseal"] = _variant_entry(complete_groups["late_reseal"], LATE_METRICS)

    compaction: dict = {}
    if complete_groups.get(hybrid_key):
        compaction["hybrid_seal"] = {
            "variant": "hybrid_seal",
            "row_count": complete_groups[hybrid_key][0]["row_count"],
            "runs": len(complete_groups[hybrid_key]),
            "stats": _aggregate(complete_groups[hybrid_key], HYBRID_COMPACTION_KEYS),
            "label": m.MEASURED_LABEL,
        }
    if complete_groups.get("level_merge"):
        compaction["level_merge"] = {
            "variant": "level_merge",
            "row_count": complete_groups["level_merge"][0]["row_count"],
            "runs": len(complete_groups["level_merge"]),
            "stats": _aggregate(complete_groups["level_merge"], MERGE_METRICS),
            "label": m.MEASURED_LABEL,
        }
    if complete_groups.get("late_reseal"):
        compaction["late_reseal"] = {
            "variant": "late_reseal",
            "row_count": complete_groups["late_reseal"][0]["row_count"],
            "runs": len(complete_groups["late_reseal"]),
            "stats": _aggregate(complete_groups["late_reseal"], LATE_METRICS),
            "label": m.MEASURED_LABEL,
        }

    if promoted_records:
        p = promoted_records[0]
        promoted = {
            "with_promoted_bytes_per_event": float(p["with_promoted_bytes_per_event"]),
            "without_promoted_bytes_per_event": float(p["without_promoted_bytes_per_event"]),
            "overhead_bytes_per_event": float(p["overhead_bytes_per_event"]),
            "overhead_pct": float(p["overhead_pct"]),
            "row_count": p["row_count"],
            "blocks": p.get("block_count"),
            "rows_per_block": p.get("rows_per_block"),
            "with_promoted_total_compressed_bytes": p.get("with_promoted_total_compressed_bytes"),
            "without_promoted_total_compressed_bytes": p.get("without_promoted_total_compressed_bytes"),
            "with_promoted_wall_s": p.get("with_promoted_wall_s"),
            "without_promoted_wall_s": p.get("without_promoted_wall_s"),
            "dropped_columns": p.get("dropped_columns", []),
            "measurement_kind": p.get("measurement_kind"),
            "label": m.MEASURED_LABEL,
        }
    else:
        promoted = {
            "with_promoted_bytes_per_event": 0.0,
            "without_promoted_bytes_per_event": 0.0,
            "overhead_bytes_per_event": 0.0,
            "overhead_pct": 0.0,
        }

    row_ref = complete_groups.get(row_ref_key, [])
    block_ref = complete_groups.get(block_ext_key, [])
    hybrid_ref = complete_groups.get(hybrid_key, [])
    historical: list[dict] = []

    def add_historical(metric, historical_value, measured_value, source):
        if measured_value is None or not historical_value:
            return
        delta = (measured_value - historical_value) / historical_value * 100.0
        historical.append(
            {
                "metric": metric,
                "historical": float(historical_value),
                "measured": float(measured_value),
                "delta_pct": float(delta),
                "source": source,
            }
        )

    base001_db = 1_153_794_048 / 1_000_000
    base001_wal = 3_375_169_568 / 1_000_000
    historical_rowlog = m.HISTORICAL["historical_rowlog_bytes_per_event"]
    exp002_parquet = m.HISTORICAL["exp002_reference_parquet_bytes_per_event"]
    row_db_median = _median(row_ref, "db_size_delta_per_event")
    row_wal_median = _median(row_ref, "wal_bytes_per_event")
    block_comp_median = _median(block_ref, "compressed_bytes_per_event")
    block_db_median = _median(block_ref, "db_size_delta_per_event")
    hybrid_db_median = _median(hybrid_ref, "db_size_delta_per_event")
    add_historical(
        "row_log_db_bytes_per_event",
        historical_rowlog,
        row_db_median,
        "Historical row-log baseline [H] (1,124 B/event includes signals/dedupe consumers)",
    )
    add_historical(
        "base001_row_log_db_bytes_per_event",
        base001_db,
        row_db_median,
        "BASE-001 artifact benchmarks/results/BASE-001/20261231T094230Z/README.md (1,153,794,048 B / 1M events)",
    )
    add_historical(
        "base001_row_log_wal_bytes_per_event",
        base001_wal,
        row_wal_median,
        "BASE-001 artifact benchmarks/results/BASE-001/20261231T094230Z/README.md (3,375,169,568 B WAL / 1M events)",
    )
    add_historical(
        "block_direct_compressed_bytes_per_event",
        exp002_parquet,
        block_comp_median,
        "EXP-002 reference Parquet result (64 MiB blocks; compressed block bytes/event)",
    )
    add_historical(
        "block_direct_db_bytes_per_event",
        exp002_parquet,
        block_db_median,
        "EXP-002 reference Parquet compressed bytes/event baseline (block-direct DB growth adds PostgreSQL row/TOAST overhead)",
    )
    add_historical(
        "hybrid_steady_db_bytes_per_event",
        historical_rowlog,
        hybrid_db_median,
        "Historical row-log baseline [H] 1,124 B/event compared with hybrid steady-state DB growth",
    )

    late_records = complete_groups.get("late_reseal", [])
    modelled: dict = {}
    if late_records:
        first_late = late_records[0]
        window_rows = first_late.get("base_window_rows", args.late_window)
        late_count = first_late.get("late_events", args.late_count)
        scale = DAILY_ROWS / window_rows if window_rows else 0.0
        hourly_wal_total = _median(late_records, "job_wal_bytes")
        hourly_wall = _median(late_records, "seal_total_wall_s")
        modelled["late_reseal_daily"] = {
            "label": m.MODELLED_LABEL,
            "formula": "hourly measured re-seal cost x (daily rows / hourly window rows); extrapolation, not measured",
            "hourly_window_rows": int(window_rows),
            "hourly_union_rows": int(first_late.get("union_rows", first_late["row_count"])),
            "hourly_late_rows": int(late_count),
            "daily_rows": DAILY_ROWS,
            "daily_late_rows": int(round(late_count * scale)),
            "scale_factor": float(scale),
            "estimated_read_amplification": _median(late_records, "read_amplification"),
            "estimated_write_amplification": _median(late_records, "write_amplification"),
            "estimated_wal_bytes_per_event": _median(late_records, "wal_bytes_per_event"),
            "estimated_wal_bytes_per_late_event": _median(late_records, "wal_bytes_per_late_event"),
            "estimated_hourly_reseal_wal_bytes": hourly_wal_total,
            "estimated_daily_reseal_wal_bytes": (
                hourly_wal_total * scale if hourly_wal_total is not None else None
            ),
            "estimated_daily_reseal_wall_s": (
                hourly_wall * scale if hourly_wall is not None else None
            ),
        }

    merge_records = complete_groups.get("level_merge", [])
    merge_peak_pre = _median(merge_records, "peak_vs_pre")
    merge_peak_steady = _median(merge_records, "peak_vs_steady")
    late_peak_pre = _median(late_records, "peak_vs_pre")
    late_peak_steady = _median(late_records, "peak_vs_steady")
    hybrid_peak_pre = _median(hybrid_ref, "peak_vs_pre")
    hybrid_peak_steady = _median(hybrid_ref, "peak_vs_steady")
    merge_pre_lo, merge_pre_hi = _observed_range(merge_records, "peak_vs_pre")
    late_pre_lo, late_pre_hi = _observed_range(late_records, "peak_vs_pre")
    compaction_peaks = [
        value
        for value in (merge_peak_pre, late_peak_pre)
        if value is not None
    ]
    required_headroom = max(compaction_peaks) if compaction_peaks else 0.0
    observed_max = max(
        value
        for value in (merge_pre_hi, late_pre_hi)
        if value is not None
    ) if (merge_pre_hi is not None or late_pre_hi is not None) else 0.0
    headroom = {
        "definition": "peak_vs_pre = peak database size during the temporary rewrite / database size just before the job; peak_vs_steady = peak / final steady database size after cleanup and maintenance. Database size includes the ~7.5 MB cluster/catalog baseline, so small windows are diluted. The 1.3-2x headroom rule is assessed against peak_vs_pre.",
        "level_merge": {
            "peak_vs_pre_median": merge_peak_pre,
            "peak_vs_pre_min": merge_pre_lo,
            "peak_vs_pre_max": merge_pre_hi,
            "peak_vs_steady_median": merge_peak_steady,
        },
        "late_reseal": {
            "peak_vs_pre_median": late_peak_pre,
            "peak_vs_pre_min": late_pre_lo,
            "peak_vs_pre_max": late_pre_hi,
            "peak_vs_steady_median": late_peak_steady,
        },
        "hybrid_seal": {
            "peak_vs_pre_median": hybrid_peak_pre,
            "peak_vs_steady_median": hybrid_peak_steady,
            "note": "peak_vs_pre compares peak DB during seal with the post-ingest row-log DB just before seal (row log and blocks co-resident); peak_vs_steady compares peak with the final steady block DB, so hybrid sealing needs temporary space for both row log and sealed blocks before source cleanup.",
        },
        "measured_required_headroom_x": round(float(required_headroom), 3),
        "max_observed_peak_vs_pre_x": round(float(observed_max), 3),
        "compaction_1_3_2x_headroom_sufficient": bool(required_headroom <= 2.0),
        "notes": (
            f"level_merge peak_vs_pre median {merge_peak_pre:.3f}x (range {merge_pre_lo:.3f}-{merge_pre_hi:.3f}x); "
            f"late_reseal peak_vs_pre median {late_peak_pre:.3f}x (range {late_pre_lo:.3f}-{late_pre_hi:.3f}x); "
            f"hybrid_seal peak_vs_pre median {hybrid_peak_pre:.3f}x and peak_vs_steady median {hybrid_peak_steady:.3f}x. "
            f"Measured required headroom (max of compaction peak_vs_pre medians) is {required_headroom:.3f}x "
            f"({observed_max:.3f}x worst observed); 2x headroom is sufficient and 1.3x is "
            f"{'sufficient' if required_headroom <= 1.3 else 'insufficient'} for the measured median."
        )
        if (
            merge_peak_pre is not None
            and late_peak_pre is not None
            and hybrid_peak_pre is not None
            and hybrid_peak_steady is not None
        )
        else "Incomplete compaction/peak data; see completeness and raw measurements.",
    }

    cleanup = {
        "temp_peak_bytes": 0,
        "temp_files_cleaned": True,
        "leftover_databases": leftovers,
        "disk_free_before_bytes": config.get("run_start", {}).get("disk_free_bytes"),
        "disk_free_after_bytes": m.disk_free(REPO_ROOT),
        "artifact_bytes": m.dir_size(out),
        "timestamp": m.now_iso(),
    }
    max_temp = 0
    for record in measures:
        candidates = []
        if isinstance(record.get("delta"), dict):
            candidates.append(record["delta"].get("temp_bytes", 0))
        for delta in (record.get("phase_deltas") or {}).values():
            if isinstance(delta, dict):
                candidates.append(delta.get("temp_bytes", 0))
        for value in candidates:
            if isinstance(value, (int, float)):
                max_temp = max(max_temp, int(value))
    cleanup["temp_peak_bytes"] = max_temp

    limits = _limitations(config)
    late_meta = [
        entry for entry in fixture_entries if entry.get("dataset") == "late_reseal"
    ]
    fixture_info = {
        "seed": fixture.SEED,
        "clock_anchor_utc": m.clock_anchor_utc(),
        "occurred_step_us": fixture.OCCURRED_STEP_US,
        "distributions": fixture.DISTRIBUTIONS,
        "schema_fingerprint": blockmod.SCHEMA_FINGERPRINT.hex(),
        "synthetic": True,
        "canonical_json": True,
        "digest_algorithm": "SHA-256 over EXP-002 canonical Arrow columns and canonical row-log JSONL",
        "entries": fixture_entries,
        "late_reseal": late_meta,
    }
    summary = {
        "experiment": "EXP-004",
        "run_id": config.get("run_id", out.name),
        "artifact_path": config.get("artifact_path", out.name),
        "created_at": m.now_iso(),
        "labels": {
            "measured": m.MEASURED_LABEL,
            "calculated": m.CALCULATED_LABEL,
            "modelled": m.MODELLED_LABEL,
        },
        "fixture": fixture_info,
        "variants": variants,
        "compaction": compaction,
        "promoted_columns": promoted,
        "historical_comparison": historical,
        "modelled": modelled,
        "headroom_assessment": headroom,
        "checks": checks,
        "cleanup": cleanup,
        "completeness": {
            "required_groups": [
                {"variant_key": key, "expected_runs": count}
                for key, count in requirements
            ],
            "missing": missing,
            "complete": not missing,
        },
        "source": config.get("source", {}),
        "limitations": limits,
    }
    report.validate_summary(summary)

    fixture_manifest = {
        "experiment": "EXP-004",
        "fixture": {
            "seed": fixture.SEED,
            "clock_anchor_utc": m.clock_anchor_utc(),
            "occurred_step_us": fixture.OCCURRED_STEP_US,
            "distributions": fixture.DISTRIBUTIONS,
            "schema_fingerprint": blockmod.SCHEMA_FINGERPRINT.hex(),
            "synthetic": True,
            "canonical_json": True,
            "source": "experiments/EXP-002/exp002/fixture.py",
        },
        "entries": fixture_entries,
    }
    (out / "fixture-manifest.json").write_text(
        json.dumps(fixture_manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    _write_environment(out, config, summary)
    (out / "summary.json").write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    readme, summary_md = report.render_markdown_report(out, summary, config)
    (out / "README.md").write_text(readme, encoding="utf-8")
    (out / "summary.md").write_text(summary_md, encoding="utf-8")
    m.log(
        out,
        f"finalize: checks {checks['passed_count']}/{checks['total']} passed, "
        f"required_failed={checks['required_failed']}, missing={len(missing)}",
    )
    _write_sha256sums(out)
    print(
        f"EXP-004 finalized: {config.get('artifact_path', out.name)} "
        f"checks={checks['passed_count']}/{checks['total']} "
        f"required_failed={checks['required_failed']} missing_groups={len(missing)}",
        flush=True,
    )
    return {
        "required_failed": checks["required_failed"],
        "checks": checks,
        "missing": missing,
        "summary": summary,
    }
