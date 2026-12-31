"""Variant runners for EXP-004.

Each runner uses a fresh disposable database, appends one raw measurement record to
``raw/measures.jsonl`` (and correctness checks to ``raw/checks.jsonl``), and drops the
database in ``finally``. Re-running a stage skips run indexes already recorded.
"""

from __future__ import annotations

import contextlib
import gc
import resource
import time
import uuid

from exp002 import fixture
from exp002.errors import ChecksumMismatch, CodecError

from exp004 import blocks as blockmod
from exp004 import measure as m
from exp004 import model, pg as pgmod

SCHEMA = m.SCHEMA
ROW_BATCH_ROWS = m.ROW_BATCH_ROWS
BLOCK_ROWS = m.BLOCK_ROWS
BLOCK_STORAGE_PRIMARY = m.BLOCK_STORAGE_PRIMARY
BLOCK_STORAGE_SENSITIVITY = m.BLOCK_STORAGE_SENSITIVITY
CLEANUP_BATCH_ROWS = m.CLEANUP_BATCH_ROWS
MERGE_ROWS = m.MERGE_ROWS
FAULT_ROWS = m.FAULT_ROWS

_SETTING_KEYS = (
    "version",
    "fsync",
    "synchronous_commit",
    "full_page_writes",
    "wal_compression",
    "wal_level",
    "shared_buffers",
    "work_mem",
    "maintenance_work_mem",
    "max_wal_size",
    "min_wal_size",
    "checkpoint_timeout",
    "autovacuum",
    "autovacuum_max_workers",
)


def _cpu_pair() -> tuple[float, float]:
    self_usage = resource.getrusage(resource.RUSAGE_SELF)
    child_usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    return (
        float(self_usage.ru_utime + self_usage.ru_stime),
        float(child_usage.ru_utime + child_usage.ru_stime),
    )


def _settings_subset(settings: dict) -> dict:
    return {key: settings.get(key) for key in _SETTING_KEYS if key in settings}


def _delta_allow_shrink(before: dict, after: dict) -> dict:
    names = tuple(k for k in m.NUMERIC_SNAPSHOT_KEYS if k != "db_size_bytes")
    delta = m.snapshot_delta(before, after, names)
    delta["db_size_bytes"] = after["db_size_bytes"] - before["db_size_bytes"]
    return delta


def _db_size(pg, db: str) -> int:
    return int(pg.query_one(db, "SELECT pg_database_size(current_database());")[0])


def _record(out, record: dict) -> None:
    m.append_jsonl(out / "raw" / "measures.jsonl", record)


@contextlib.contextmanager
def fresh_database(pg, out, tag: str, run_index: int):
    db = f"oe_exp004_{tag}_r{run_index}_{uuid.uuid4().hex[:6]}"
    pg.create_database(db)
    try:
        yield db
    finally:
        try:
            pg.drop_database(db)
        except Exception as exc:  # noqa: BLE001
            m.log(out, f"WARNING failed to drop database {db}: {exc}")


def _verify_row_log(pg, db: str, expected_digest: str, expected_rows: int) -> dict:
    result = pg.verify_row_log(db, SCHEMA)
    result["expected_digest"] = expected_digest
    result["expected_row_count"] = expected_rows
    result["matches"] = (
        result["row_count"] == expected_rows and result["digest"] == expected_digest
    )
    return result


def _expected_commits(rows: int, batch_rows: int) -> int:
    return (rows + batch_rows - 1) // batch_rows


def _digests_for_blocks(ids: list[str], encoded: list[dict]) -> tuple[dict, dict]:
    digests = {bid: encoded[i]["logical_digest"] for i, bid in enumerate(ids)}
    rows = {bid: encoded[i]["row_count"] for i, bid in enumerate(ids)}
    return digests, rows


# ---------------------------------------------------------------------------
# (a) Row-log baseline


def run_row_log_once(
    pg, out, cache: m.FixtureCache, *, run_index: int, distribution: str, n: int
) -> dict | None:
    key = m.row_log_key(distribution, n)
    if m.existing_record(out, variant_key=key, run_index=run_index):
        return None
    table = cache.get(distribution, n)
    digest = cache.digest(distribution, n)
    rec: dict = {
        "stage": "rowlog",
        "variant": "row_log",
        "variant_key": key,
        "distribution": distribution,
        "row_count": n,
        "run_index": run_index,
        "timestamp": m.now_iso(),
        "batch_rows": ROW_BATCH_ROWS,
        "logical_uncompressed_bytes": table.nbytes,
        "expected_row_log_digest": digest["row_log_digest"],
    }
    with fresh_database(pg, out, "rowlog", run_index) as db:
        pg.create_schema(db, SCHEMA, row_log=True, blocks=False)
        settings = m.assert_durability(pg, db)
        rec["settings"] = _settings_subset(settings)
        pg.checkpoint(db)
        before = m.take_snapshot(pg, db)
        autovac_before = pg.autovacuum_counters(db, SCHEMA)
        ingest = pg.ingest_row_log(db, SCHEMA, table, batch_rows=ROW_BATCH_ROWS)
        after = m.take_snapshot(pg, db)
        verify = _verify_row_log(pg, db, digest["row_log_digest"], n)
        sizes = pg.relation_sizes(db, SCHEMA)
        autovac_after = pg.autovacuum_counters(db, SCHEMA)
    delta = m.snapshot_delta(before, after)
    commits = ingest["commits"]
    wal_bytes = delta["wal_bytes"]
    db_growth = delta["db_size_bytes"]
    amp = model.amplification(
        logical_uncompressed_input_bytes=table.nbytes,
        bytes_read=0,
        bytes_written=max(0, db_growth),
        wal_bytes=wal_bytes,
    )
    rec.update(
        {
            "snapshots": {"before": before, "after": after},
            "delta": delta,
            "ingest": ingest,
            "verify": verify,
            "sizes": sizes,
            "autovacuum": {"before": autovac_before, "after": autovac_after},
            "commits": commits,
            "expected_commits": _expected_commits(n, ROW_BATCH_ROWS),
            "wal_bytes_per_event": m.per_unit(wal_bytes, n),
            "wal_lsn_bytes_per_event": m.per_unit(delta["lsn_bytes"], n),
            "wal_bytes_per_commit": m.per_unit(wal_bytes, commits),
            "wal_lsn_bytes_per_commit": m.per_unit(delta["lsn_bytes"], commits),
            "wal_records_per_event": m.per_unit(delta["wal_records"], n),
            "wal_fpi_per_event": m.per_unit(delta["wal_fpi"], n),
            "db_size_delta_bytes": db_growth,
            "db_size_delta_per_event": m.per_unit(db_growth, n),
            "encode_wall_s": 0.0,
            "insert_wall_s": ingest["wall_s"],
            "verify_wall_s": 0.0,
            "manifest_wall_s": 0.0,
            "seal_visibility_latency_s": ingest["wall_s"],
            "seal_total_wall_s": ingest["wall_s"],
            "ingest_wall_s": ingest["wall_s"],
            "cleanup_wall_s": 0.0,
            "maintenance_wall_s": 0.0,
            "rows_per_s": n / ingest["wall_s"],
            "csv_encode_s": ingest["csv_encode_s"],
            "row_convert_s": ingest["row_convert_s"],
            "decode_verify_wall_s": verify["wall_s"],
            "xact_commit": delta["xact_commit"],
            "xact_rollback": delta["xact_rollback"],
            "checkpoint_timed": delta["checkpoint_timed"],
            "checkpoint_requested": delta["checkpoint_requested"],
            "process_cpu_s": delta["process_cpu_s"],
            "child_cpu_s": delta["child_cpu_s"],
            "pre_db_bytes": before["db_size_bytes"],
            "peak_db_bytes": after["db_size_bytes"],
            "steady_db_bytes": after["db_size_bytes"],
            "peak_ratio_basis": "no temporary rewrite copy; peak = steady = final database size",
            "peak_vs_pre": 1.0,
            "peak_vs_steady": 1.0,
            **amp,
        }
    )
    rec.update(m.relation_prefix(sizes, "row_log", n, None))
    batches_ok = (
        commits == rec["expected_commits"]
        and ingest["rows_ingested"] == n
        and ingest["batch_rows"] == ROW_BATCH_ROWS
    )
    m.check(
        out,
        f"{key}_r{run_index}_durability_settings",
        rec["settings"].get("fsync") == "on"
        and rec["settings"].get("synchronous_commit") == "on",
        details={"fsync": rec["settings"].get("fsync"), "synchronous_commit": rec["settings"].get("synchronous_commit")},
        stage="rowlog",
    )
    m.check(
        out,
        f"{key}_r{run_index}_row_log_count_digest",
        verify["matches"],
        details={
            "row_count": verify["row_count"],
            "expected_row_count": n,
            "digest": verify["digest"],
            "expected_digest": digest["row_log_digest"],
        },
        stage="rowlog",
    )
    m.check(
        out,
        f"{key}_r{run_index}_batches_le_{ROW_BATCH_ROWS}",
        batches_ok,
        details={"commits": commits, "expected_commits": rec["expected_commits"], "rows_ingested": ingest["rows_ingested"]},
        stage="rowlog",
    )
    m.check(
        out,
        f"{key}_r{run_index}_wal_and_db_measured",
        wal_bytes > 0 and delta["lsn_bytes"] > 0 and db_growth > 0,
        details={"wal_bytes": wal_bytes, "lsn_bytes": delta["lsn_bytes"], "db_growth": db_growth},
        stage="rowlog",
    )
    _record(out, rec)
    m.log(
        out,
        f"{key} r{run_index}: WAL {rec['wal_bytes_per_event']:.1f} B/ev, "
        f"DB {rec['db_size_delta_per_event']:.1f} B/ev, {ingest['wall_s']:.1f}s",
    )
    return rec


# ---------------------------------------------------------------------------
# (b) Direct block write + manifest


def run_block_direct_once(
    pg,
    out,
    cache: m.FixtureCache,
    *,
    run_index: int,
    distribution: str,
    n: int,
    storage: str = BLOCK_STORAGE_PRIMARY,
) -> dict | None:
    key = m.block_key(distribution, n, storage)
    if m.existing_record(out, variant_key=key, run_index=run_index):
        return None
    table = cache.get(distribution, n)
    rec: dict = {
        "stage": "blocks",
        "variant": "block_direct",
        "variant_key": key,
        "distribution": distribution,
        "row_count": n,
        "run_index": run_index,
        "timestamp": m.now_iso(),
        "block_storage": storage,
        "rows_per_block": BLOCK_ROWS,
        "logical_uncompressed_bytes": table.nbytes,
    }
    cpu0, child0 = _cpu_pair()
    t0 = time.perf_counter()
    encoded = blockmod.encode_blocks(table, rows_per_block=BLOCK_ROWS, config=blockmod.PARQUET_CONFIG)
    encode_wall = time.perf_counter() - t0
    cpu1, child1 = _cpu_pair()
    encode_cpu = max(0.0, cpu1 - cpu0)
    encode_child_cpu = max(0.0, child1 - child0)
    with fresh_database(pg, out, "block", run_index) as db:
        pg.create_schema(db, SCHEMA, row_log=False, blocks=True, block_storage=storage)
        settings = m.assert_durability(pg, db)
        rec["settings"] = _settings_subset(settings)
        pg.checkpoint(db)
        before = m.take_snapshot(pg, db)
        sizes_pre = pg.relation_sizes(db, SCHEMA)
        autovac_before = pg.autovacuum_counters(db, SCHEMA)
        t0 = time.perf_counter()
        ids = pg.insert_building_blocks(db, SCHEMA, encoded, level=0, generation=1)
        insert_wall = time.perf_counter() - t0
        t0 = time.perf_counter()
        sql_verify = pg.verify_block_checksums(db, SCHEMA)
        verify_wall = time.perf_counter() - t0
        m.check(
            out,
            f"{key}_r{run_index}_sql_checksum_verified",
            sql_verify["all_match"],
            details={"blocks": len(sql_verify["blocks"]), "mismatched": sql_verify["mismatched"]},
            stage="blocks",
        )
        if not sql_verify["all_match"]:
            raise model.ProtocolError(f"block checksum mismatch before manifest: {sql_verify['mismatched']}")
        visible_before = pg.fetch_visible_blocks(db, SCHEMA, with_data=False)
        window_start = min(b["window_start_iso"] for b in encoded)
        window_end = max(b["window_end_iso"] for b in encoded)
        t0 = time.perf_counter()
        epoch = pg.commit_manifest(
            db,
            SCHEMA,
            visible_block_ids=ids,
            window_start_iso=window_start,
            window_end_iso=window_end,
            cutoff_iso=window_end,
        )
        manifest_wall = time.perf_counter() - t0
        after = m.take_snapshot(pg, db)
        sizes_after = pg.relation_sizes(db, SCHEMA)
        autovac_after = pg.autovacuum_counters(db, SCHEMA)
        latest = pg.latest_manifest(db, SCHEMA)
        expected_digests, expected_rows = _digests_for_blocks(ids, encoded)
        visible = m.verify_visible_blocks_from_pg(
            pg,
            db,
            SCHEMA,
            expected_digests=expected_digests,
            expected_row_counts=expected_rows,
            expected_total_rows=n,
        )
    delta = m.snapshot_delta(before, after)
    commits = len(ids) + 1
    wal_bytes = delta["wal_bytes"]
    compressed_total = sum(b["compressed_bytes"] for b in encoded)
    uncompressed_total = sum(b["uncompressed_bytes"] for b in encoded)
    amp = model.amplification(
        logical_uncompressed_input_bytes=table.nbytes,
        bytes_read=0,
        bytes_written=compressed_total,
        wal_bytes=wal_bytes,
    )
    seal_visibility = encode_wall + insert_wall + verify_wall + manifest_wall
    decode_verify_wall = visible["decode_wall_s"]
    rec.update(
        {
            "snapshots": {"before": before, "after": after},
            "delta": delta,
            "block_ids": ids,
            "block_count": len(ids),
            "row_groups": sum(int(b["row_groups"]) for b in encoded),
            "encoding": {
                "parquet_config": {
                    "zstd_level": blockmod.PARQUET_CONFIG.zstd_level,
                    "row_group_size": blockmod.PARQUET_CONFIG.row_group_size,
                    "compression": blockmod.PARQUET_CONFIG.compression,
                    "use_dictionary": blockmod.PARQUET_CONFIG.use_dictionary,
                    "write_page_checksum": blockmod.PARQUET_CONFIG.write_page_checksum,
                },
                "encode_wall_s": encode_wall,
                "encode_cpu_s": encode_cpu,
                "encode_child_cpu_s": encode_child_cpu,
                "compressed_bytes_total": compressed_total,
                "uncompressed_bytes_total": uncompressed_total,
            },
            "sizes_pre": sizes_pre,
            "sizes_after": sizes_after,
            "sql_checksum_verify": sql_verify,
            "visible_verify": visible,
            "visible_before_manifest": len(visible_before),
            "manifest": latest,
            "epoch": epoch,
            "autovacuum": {"before": autovac_before, "after": autovac_after},
            "commits": commits,
            "expected_commits": len(ids) + 1,
            "wal_bytes_per_event": m.per_unit(wal_bytes, n),
            "wal_lsn_bytes_per_event": m.per_unit(delta["lsn_bytes"], n),
            "wal_bytes_per_commit": m.per_unit(wal_bytes, commits),
            "wal_lsn_bytes_per_commit": m.per_unit(delta["lsn_bytes"], commits),
            "wal_records_per_event": m.per_unit(delta["wal_records"], n),
            "wal_fpi_per_event": m.per_unit(delta["wal_fpi"], n),
            "db_size_delta_bytes": delta["db_size_bytes"],
            "db_size_delta_per_event": m.per_unit(delta["db_size_bytes"], n),
            "compressed_bytes_per_event": m.per_unit(compressed_total, n),
            "uncompressed_bytes_per_event": m.per_unit(uncompressed_total, n),
            "block_data_bytes_per_event": m.per_unit(sizes_after.get("block_data_bytes", 0), n),
            "encode_wall_s": encode_wall,
            "encode_cpu_s": encode_cpu,
            "insert_wall_s": insert_wall,
            "verify_wall_s": verify_wall,
            "manifest_wall_s": manifest_wall,
            "seal_visibility_latency_s": seal_visibility,
            "seal_total_wall_s": seal_visibility,
            "decode_verify_wall_s": decode_verify_wall,
            "rows_per_s": n / seal_visibility,
            "checkpoint_timed": delta["checkpoint_timed"],
            "checkpoint_requested": delta["checkpoint_requested"],
            "process_cpu_s": delta["process_cpu_s"],
            "child_cpu_s": delta["child_cpu_s"],
            "pre_db_bytes": before["db_size_bytes"],
            "peak_db_bytes": after["db_size_bytes"],
            "steady_db_bytes": after["db_size_bytes"],
            "peak_ratio_basis": "no temporary rewrite copy; peak = steady = final database size",
            "peak_vs_pre": 1.0,
            "peak_vs_steady": 1.0,
            **amp,
        }
    )
    rec.update(m.relation_prefix(sizes_after, "event_blocks", n, sizes_pre))
    rec.update(m.relation_prefix(sizes_after, "block_manifest", n, sizes_pre))
    m.check(
        out,
        f"{key}_r{run_index}_durability_settings",
        rec["settings"].get("fsync") == "on"
        and rec["settings"].get("synchronous_commit") == "on",
        details={"fsync": rec["settings"].get("fsync"), "synchronous_commit": rec["settings"].get("synchronous_commit")},
        stage="blocks",
    )
    m.check(
        out,
        f"{key}_r{run_index}_building_invisible_before_manifest",
        len(visible_before) == 0,
        details={"visible_before_manifest": len(visible_before)},
        stage="blocks",
    )
    m.check(
        out,
        f"{key}_r{run_index}_manifest_epoch1_visible",
        epoch == 1 and latest is not None and latest["visible_blocks"] == ids,
        details={"epoch": epoch, "manifest": latest, "block_ids": ids},
        stage="blocks",
    )
    visible_ok = (
        visible["ok"]
        and visible["visible_blocks"] == len(ids)
        and visible["digest_matches"] == len(ids)
        and visible["rows"] == n
        and not visible["mismatches"]
    )
    m.check(
        out,
        f"{key}_r{run_index}_decode_digest_rows",
        visible_ok,
        details={
            "visible_blocks": visible["visible_blocks"],
            "digest_matches": visible["digest_matches"],
            "rows": visible["rows"],
            "expected_rows": n,
            "mismatches": visible["mismatches"],
        },
        stage="blocks",
    )
    layout_ok = (
        len(ids) == _expected_commits(n, BLOCK_ROWS)
        and sum(b["row_count"] for b in encoded) == n
        and commits == len(ids) + 1
    )
    m.check(
        out,
        f"{key}_r{run_index}_block_count_and_commits",
        layout_ok,
        details={"blocks": len(ids), "expected_blocks": _expected_commits(n, BLOCK_ROWS), "commits": commits},
        stage="blocks",
    )
    _record(out, rec)
    m.log(
        out,
        f"{key} r{run_index}: WAL {rec['wal_bytes_per_event']:.1f} B/ev, "
        f"DB {rec['db_size_delta_per_event']:.1f} B/ev, "
        f"compressed {rec['compressed_bytes_per_event']:.1f} B/ev, {seal_visibility:.2f}s",
    )
    return rec


# ---------------------------------------------------------------------------
# (b) Hybrid: row-log ingest -> seal -> cleanup


def run_hybrid_once(
    pg, out, cache: m.FixtureCache, *, run_index: int, distribution: str, n: int
) -> dict | None:
    key = m.hybrid_key(distribution, n)
    if m.existing_record(out, variant_key=key, run_index=run_index):
        return None
    table = cache.get(distribution, n)
    digest = cache.digest(distribution, n)
    rec: dict = {
        "stage": "hybrid",
        "variant": "hybrid_seal",
        "variant_key": key,
        "distribution": distribution,
        "row_count": n,
        "run_index": run_index,
        "timestamp": m.now_iso(),
        "batch_rows": ROW_BATCH_ROWS,
        "cleanup_batch_rows": CLEANUP_BATCH_ROWS,
        "rows_per_block": BLOCK_ROWS,
        "logical_uncompressed_bytes": table.nbytes,
        "expected_row_log_digest": digest["row_log_digest"],
    }
    with fresh_database(pg, out, "hybrid", run_index) as db:
        pg.create_schema(db, SCHEMA, row_log=True, blocks=True, block_storage=BLOCK_STORAGE_PRIMARY)
        settings = m.assert_durability(pg, db)
        rec["settings"] = _settings_subset(settings)
        pg.checkpoint(db)
        pre_ingest = m.take_snapshot(pg, db)
        sizes_pre_ingest = pg.relation_sizes(db, SCHEMA)
        autovac_before = pg.autovacuum_counters(db, SCHEMA)
        ingest = pg.ingest_row_log(db, SCHEMA, table, batch_rows=ROW_BATCH_ROWS)
        post_ingest = m.take_snapshot(pg, db)
        sizes_ingest = pg.relation_sizes(db, SCHEMA)
        verify_log = _verify_row_log(pg, db, digest["row_log_digest"], n)
        autovac_after_ingest = pg.autovacuum_counters(db, SCHEMA)
        visible_pre_seal = pg.fetch_visible_blocks(db, SCHEMA, with_data=False)
        cpu0, child0 = _cpu_pair()
        t0 = time.perf_counter()
        encoded = blockmod.encode_blocks(table, rows_per_block=BLOCK_ROWS, config=blockmod.PARQUET_CONFIG)
        encode_wall = time.perf_counter() - t0
        cpu1, child1 = _cpu_pair()
        encode_cpu = max(0.0, cpu1 - cpu0)
        encode_child_cpu = max(0.0, child1 - child0)
        pre_seal = m.take_snapshot(pg, db)
        t0 = time.perf_counter()
        ids = pg.insert_building_blocks(db, SCHEMA, encoded, level=0, generation=1)
        insert_wall = time.perf_counter() - t0
        t0 = time.perf_counter()
        sql_verify = pg.verify_block_checksums(db, SCHEMA)
        verify_wall = time.perf_counter() - t0
        m.check(
            out,
            f"{key}_r{run_index}_sql_checksum_verified",
            sql_verify["all_match"],
            details={"blocks": len(sql_verify["blocks"]), "mismatched": sql_verify["mismatched"]},
            stage="hybrid",
        )
        if not sql_verify["all_match"]:
            raise model.ProtocolError(f"block checksum mismatch before manifest: {sql_verify['mismatched']}")
        window_start = min(b["window_start_iso"] for b in encoded)
        window_end = max(b["window_end_iso"] for b in encoded)
        t0 = time.perf_counter()
        epoch = pg.commit_manifest(
            db,
            SCHEMA,
            visible_block_ids=ids,
            window_start_iso=window_start,
            window_end_iso=window_end,
            cutoff_iso=window_end,
        )
        manifest_wall = time.perf_counter() - t0
        post_manifest = m.take_snapshot(pg, db)
        sizes_post_manifest = pg.relation_sizes(db, SCHEMA)
        latest_after_manifest = pg.latest_manifest(db, SCHEMA)
        log_count_after_manifest = int(
            pg.query_one(db, f"SELECT count(*) FROM {SCHEMA}.row_log;")[0]
        )
        cleanup = pg.delete_row_log_after_manifest(
            db, SCHEMA, batch_rows=CLEANUP_BATCH_ROWS
        )
        post_cleanup = m.take_snapshot(pg, db)
        sizes_post_cleanup = pg.relation_sizes(db, SCHEMA)
        pre_maint = m.take_snapshot(pg, db)
        t0 = time.perf_counter()
        vacuum_wall = pg.maintenance_vacuum(db, SCHEMA, "row_log")
        truncate_wall = pg.maintenance_truncate(db, SCHEMA, "row_log")
        maintenance_wall = time.perf_counter() - t0
        post_maint = m.take_snapshot(pg, db)
        sizes_steady = pg.relation_sizes(db, SCHEMA)
        expected_digests, expected_rows = _digests_for_blocks(ids, encoded)
        visible = m.verify_visible_blocks_from_pg(
            pg,
            db,
            SCHEMA,
            expected_digests=expected_digests,
            expected_row_counts=expected_rows,
            expected_total_rows=n,
        )
        log_count_final = int(pg.query_one(db, f"SELECT count(*) FROM {SCHEMA}.row_log;")[0])
        latest = pg.latest_manifest(db, SCHEMA)
        autovac_final = pg.autovacuum_counters(db, SCHEMA)
    d_ingest = m.snapshot_delta(pre_ingest, post_ingest)
    d_seal = m.snapshot_delta(pre_seal, post_manifest)
    d_cleanup = m.snapshot_delta(post_manifest, pre_maint)
    d_maint = _delta_allow_shrink(pre_maint, post_maint)
    d_total_incl_maint = _delta_allow_shrink(pre_ingest, post_maint)
    job_delta = _delta_allow_shrink(pre_ingest, pre_maint)
    job_wal = job_delta["wal_bytes"]
    job_lsn = job_delta["lsn_bytes"]
    job_commits = ingest["commits"] + len(ids) + 1 + cleanup["batches"]
    seal_visibility = encode_wall + insert_wall + verify_wall + manifest_wall
    seal_total = ingest["wall_s"] + seal_visibility + cleanup["wall_s"]
    peak_db = max(
        post_ingest["db_size_bytes"],
        post_manifest["db_size_bytes"],
        post_cleanup["db_size_bytes"],
        pre_maint["db_size_bytes"],
    )
    pre_job_db = post_ingest["db_size_bytes"]
    steady_db = post_maint["db_size_bytes"]
    ratios = model.peak_ratios(
        peak_db_bytes=peak_db, pre_db_bytes=pre_job_db, steady_db_bytes=steady_db
    )
    steady_growth = steady_db - pre_ingest["db_size_bytes"]
    amp = model.amplification(
        logical_uncompressed_input_bytes=table.nbytes,
        bytes_read=0,
        bytes_written=max(0, steady_growth),
        wal_bytes=job_wal,
    )
    compressed_total = sum(b["compressed_bytes"] for b in encoded)
    rec.update(
        {
            "snapshots": {
                "pre_ingest": pre_ingest,
                "post_ingest": post_ingest,
                "pre_seal": pre_seal,
                "post_manifest": post_manifest,
                "post_cleanup": post_cleanup,
                "pre_maint": pre_maint,
                "post_maint": post_maint,
            },
            "phase_deltas": {
                "ingest": d_ingest,
                "seal": d_seal,
                "cleanup": d_cleanup,
                "maintenance": d_maint,
                "job": job_delta,
                "total_including_maintenance": d_total_incl_maint,
            },
            "block_ids": ids,
            "block_count": len(ids),
            "sizes_pre_ingest": sizes_pre_ingest,
            "sizes_ingest": sizes_ingest,
            "sizes_post_manifest": sizes_post_manifest,
            "sizes_post_cleanup": sizes_post_cleanup,
            "sizes_steady": sizes_steady,
            "ingest": ingest,
            "verify_row_log": verify_log,
            "sql_checksum_verify": sql_verify,
            "cleanup": cleanup,
            "maintenance": {
                "vacuum_wall_s": vacuum_wall,
                "truncate_wall_s": truncate_wall,
                "wall_s": maintenance_wall,
                "wal_bytes": d_maint["wal_bytes"],
                "lsn_bytes": d_maint["lsn_bytes"],
                "delta": d_maint,
            },
            "visible_before_seal": len(visible_pre_seal),
            "visible_verify": visible,
            "log_count_after_manifest": log_count_after_manifest,
            "log_count_final": log_count_final,
            "manifest": latest,
            "manifest_after_seal": latest_after_manifest,
            "epoch": epoch,
            "autovacuum": {
                "before": autovac_before,
                "after_ingest": autovac_after_ingest,
                "final": autovac_final,
            },
            "job_commits": job_commits,
            "expected_commits": _expected_commits(n, ROW_BATCH_ROWS) + len(ids) + 1 + _expected_commits(n, CLEANUP_BATCH_ROWS),
            "wal_bytes_per_event": m.per_unit(job_wal, n),
            "wal_lsn_bytes_per_event": m.per_unit(job_lsn, n),
            "wal_bytes_per_commit": m.per_unit(job_wal, job_commits),
            "wal_lsn_bytes_per_commit": m.per_unit(job_lsn, job_commits),
            "wal_records_per_event": m.per_unit(job_delta["wal_records"], n),
            "wal_fpi_per_event": m.per_unit(job_delta["wal_fpi"], n),
            "ingest_wal_bytes_per_event": m.per_unit(d_ingest["wal_bytes"], n),
            "seal_wal_bytes_per_event": m.per_unit(d_seal["wal_bytes"], n),
            "cleanup_wal_bytes_per_event": m.per_unit(d_cleanup["wal_bytes"], n),
            "maintenance_wal_bytes_per_event": m.per_unit(d_maint["wal_bytes"], n),
            "job_wal_bytes": job_wal,
            "maintenance_wal_bytes": d_maint["wal_bytes"],
            "total_wal_incl_maintenance_bytes": d_total_incl_maint["wal_bytes"],
            "db_size_delta_bytes": steady_growth,
            "db_size_delta_per_event": m.per_unit(steady_growth, n),
            "compressed_bytes_per_event": m.per_unit(compressed_total, n),
            "encode_wall_s": encode_wall,
            "encode_cpu_s": encode_cpu,
            "encode_child_cpu_s": encode_child_cpu,
            "insert_wall_s": insert_wall,
            "verify_wall_s": verify_wall,
            "manifest_wall_s": manifest_wall,
            "seal_visibility_latency_s": seal_visibility,
            "seal_total_wall_s": seal_total,
            "ingest_wall_s": ingest["wall_s"],
            "cleanup_wall_s": cleanup["wall_s"],
            "maintenance_wall_s": maintenance_wall,
            "wall_incl_maintenance_s": seal_total + maintenance_wall,
            "verify_row_log_wall_s": verify_log["wall_s"],
            "decode_verify_wall_s": visible["decode_wall_s"],
            "rows_per_s": n / seal_total,
            "xact_commit": job_delta["xact_commit"],
            "xact_rollback": job_delta["xact_rollback"],
            "checkpoint_timed": job_delta["checkpoint_timed"],
            "checkpoint_requested": job_delta["checkpoint_requested"],
            "process_cpu_s": job_delta["process_cpu_s"],
            "child_cpu_s": job_delta["child_cpu_s"],
            "pre_ingest_db_bytes": pre_ingest["db_size_bytes"],
            "post_ingest_db_bytes": pre_job_db,
            "peak_db_bytes": peak_db,
            "steady_db_bytes": steady_db,
            "peak_ratio_basis": "pre = post-ingest row-log DB just before seal; peak = max DB size during seal with row log and blocks co-resident; steady = after cleanup and maintenance",
            **ratios,
            **amp,
        }
    )
    rec.update(m.relation_prefix(sizes_steady, "event_blocks", n, sizes_pre_ingest))
    rec.update(m.relation_prefix(sizes_steady, "block_manifest", n, sizes_pre_ingest))
    rec.update(m.relation_prefix(sizes_steady, "row_log", n, sizes_pre_ingest))
    ingest_commits_expected = _expected_commits(n, ROW_BATCH_ROWS)
    cleanup_commits_expected = _expected_commits(n, CLEANUP_BATCH_ROWS)
    m.check(
        out,
        f"{key}_r{run_index}_durability_settings",
        rec["settings"].get("fsync") == "on"
        and rec["settings"].get("synchronous_commit") == "on",
        details={"fsync": rec["settings"].get("fsync"), "synchronous_commit": rec["settings"].get("synchronous_commit")},
        stage="hybrid",
    )
    m.check(
        out,
        f"{key}_r{run_index}_row_log_count_digest",
        verify_log["matches"],
        details={
            "row_count": verify_log["row_count"],
            "expected_row_count": n,
            "digest": verify_log["digest"],
            "expected_digest": digest["row_log_digest"],
        },
        stage="hybrid",
    )
    m.check(
        out,
        f"{key}_r{run_index}_nothing_visible_before_seal",
        len(visible_pre_seal) == 0,
        details={"visible_before_seal": len(visible_pre_seal)},
        stage="hybrid",
    )
    m.check(
        out,
        f"{key}_r{run_index}_manifest_epoch1_visible",
        epoch == 1
        and latest_after_manifest is not None
        and latest_after_manifest["visible_blocks"] == ids,
        details={"epoch": epoch, "manifest": latest_after_manifest, "block_ids": ids},
        stage="hybrid",
    )
    m.check(
        out,
        f"{key}_r{run_index}_log_retained_until_manifest",
        log_count_after_manifest == n,
        details={"log_count_after_manifest": log_count_after_manifest, "expected": n},
        stage="hybrid",
    )
    guard_cleanup_ok = (
        cleanup["deleted_rows"] == n
        and cleanup["batches"] == cleanup_commits_expected
        and cleanup["max_batch_rows"] <= CLEANUP_BATCH_ROWS
        and log_count_final == 0
    )
    m.check(
        out,
        f"{key}_r{run_index}_guarded_bounded_cleanup",
        guard_cleanup_ok,
        details={
            "deleted_rows": cleanup["deleted_rows"],
            "batches": cleanup["batches"],
            "expected_batches": cleanup_commits_expected,
            "max_batch_rows": cleanup["max_batch_rows"],
            "log_count_final": log_count_final,
        },
        stage="hybrid",
    )
    visible_ok = (
        visible["ok"]
        and visible["visible_blocks"] == len(ids)
        and visible["digest_matches"] == len(ids)
        and visible["rows"] == n
        and not visible["mismatches"]
    )
    m.check(
        out,
        f"{key}_r{run_index}_decode_digest_rows",
        visible_ok,
        details={
            "visible_blocks": visible["visible_blocks"],
            "digest_matches": visible["digest_matches"],
            "rows": visible["rows"],
            "expected_rows": n,
            "mismatches": visible["mismatches"],
        },
        stage="hybrid",
    )
    commits_ok = (
        ingest["commits"] == ingest_commits_expected
        and job_commits == rec["expected_commits"]
        and ingest["rows_ingested"] == n
    )
    m.check(
        out,
        f"{key}_r{run_index}_commit_counts",
        commits_ok,
        details={
            "ingest_commits": ingest["commits"],
            "cleanup_batches": cleanup["batches"],
            "job_commits": job_commits,
            "expected_commits": rec["expected_commits"],
        },
        stage="hybrid",
    )
    peak_ok = ratios["peak_vs_pre"] >= 1.0 and ratios["peak_vs_steady"] >= 1.0
    m.check(
        out,
        f"{key}_r{run_index}_peak_ratio_bounds",
        peak_ok,
        details={**ratios, "pre_db_bytes": pre_job_db, "peak_db_bytes": peak_db, "steady_db_bytes": steady_db},
        stage="hybrid",
    )
    _record(out, rec)
    m.log(
        out,
        f"{key} r{run_index}: job WAL {rec['wal_bytes_per_event']:.1f} B/ev, "
        f"steady DB {rec['db_size_delta_per_event']:.1f} B/ev, "
        f"peak {ratios['peak_vs_pre']:.2f}x pre / {ratios['peak_vs_steady']:.2f}x steady, "
        f"{seal_total:.1f}s",
    )
    return rec


# ---------------------------------------------------------------------------
# (c1) Level merge: 2 x 65,536-row L0 blocks -> 1 x 131,072-row L1 block


def run_level_merge_once(
    pg, out, cache: m.FixtureCache, *, run_index: int
) -> dict | None:
    key = "level_merge"
    if m.existing_record(out, variant_key=key, run_index=run_index):
        return None
    n = MERGE_ROWS
    table = cache.get("reference", n)
    digest = cache.digest("reference", n)
    src_blocks = blockmod.encode_blocks(table, rows_per_block=BLOCK_ROWS, config=blockmod.PARQUET_CONFIG)
    if len(src_blocks) != 2:
        raise model.ProtocolError(f"level merge setup expected 2 source blocks, got {len(src_blocks)}")
    rec: dict = {
        "stage": "compaction",
        "variant": "level_merge",
        "variant_key": key,
        "distribution": "reference",
        "row_count": n,
        "input_rows": n,
        "output_rows": n,
        "input_blocks": 2,
        "output_blocks": 1,
        "run_index": run_index,
        "timestamp": m.now_iso(),
        "rows_per_block": BLOCK_ROWS,
        "logical_uncompressed_bytes": table.nbytes,
        "expected_logical_digest": digest["logical_digest"],
    }
    with fresh_database(pg, out, "merge", run_index) as db:
        pg.create_schema(db, SCHEMA, row_log=False, blocks=True, block_storage=BLOCK_STORAGE_PRIMARY)
        settings = m.assert_durability(pg, db)
        rec["settings"] = _settings_subset(settings)
        pg.checkpoint(db)
        setup_ids = pg.insert_building_blocks(db, SCHEMA, src_blocks, level=0, generation=1)
        setup_verify = pg.verify_block_checksums(db, SCHEMA)
        if not setup_verify["all_match"]:
            raise model.ProtocolError(f"setup checksum mismatch: {setup_verify['mismatched']}")
        window_start = min(b["window_start_iso"] for b in src_blocks)
        window_end = max(b["window_end_iso"] for b in src_blocks)
        epoch1 = pg.commit_manifest(
            db,
            SCHEMA,
            visible_block_ids=setup_ids,
            window_start_iso=window_start,
            window_end_iso=window_end,
            cutoff_iso=window_end,
        )
        pre_job = m.take_snapshot(pg, db)
        sizes_pre = pg.relation_sizes(db, SCHEMA)
        autovac_before = pg.autovacuum_counters(db, SCHEMA)
        t0 = time.perf_counter()
        fetched = pg.fetch_blocks(db, SCHEMA, setup_ids, with_data=True)
        fetch_wall = time.perf_counter() - t0
        bytes_read = sum(len(b["data"]) for b in fetched)
        t0 = time.perf_counter()
        decoded_tables = [
            blockmod.decode_block(b["data"], b["checksum_sha256_hex"]) for b in fetched
        ]
        decode_wall = time.perf_counter() - t0
        union = blockmod.union_sorted(decoded_tables)
        del decoded_tables
        gc.collect()
        union_digest = blockmod.logical_digest(union)
        expected_union_ids = sorted(
            str(uuid.UUID(bytes=v)) for v in union.column("event_id").to_pylist()
        )
        cpu0, child0 = _cpu_pair()
        t0 = time.perf_counter()
        merged = blockmod.encode_block(union, config=blockmod.PARQUET_CONFIG)
        encode_wall = time.perf_counter() - t0
        cpu1, child1 = _cpu_pair()
        encode_cpu = max(0.0, cpu1 - cpu0)
        encode_child_cpu = max(0.0, child1 - child0)
        wal_before = m.take_snapshot(pg, db)
        t0 = time.perf_counter()
        new_ids = pg.insert_building_blocks(db, SCHEMA, [merged], level=1, generation=1)
        insert_wall = time.perf_counter() - t0
        t0 = time.perf_counter()
        sql_verify = pg.verify_block_checksums(db, SCHEMA)
        verify_wall = time.perf_counter() - t0
        m.check(
            out,
            f"{key}_r{run_index}_sql_checksum_verified",
            sql_verify["all_match"],
            details={"blocks": len(sql_verify["blocks"]), "mismatched": sql_verify["mismatched"], "phase": "merge"},
            stage="compaction",
        )
        if not sql_verify["all_match"]:
            raise model.ProtocolError(f"level merge checksum mismatch: {sql_verify['mismatched']}")
        t0 = time.perf_counter()
        epoch2 = pg.commit_manifest(
            db,
            SCHEMA,
            visible_block_ids=new_ids,
            window_start_iso=merged["window_start_iso"],
            window_end_iso=merged["window_end_iso"],
            cutoff_iso=merged["window_end_iso"],
            supersede_ids=setup_ids,
            superseded_by_id=new_ids[0],
        )
        manifest_wall = time.perf_counter() - t0
        peak_db = max(_db_size(pg, db), sizes_pre["db_size_bytes"])
        delete = pg.delete_block_rows(db, SCHEMA, setup_ids)
        delete_wall = delete["wall_s"]
        wal_after = m.take_snapshot(pg, db)
        sizes_post_delete = pg.relation_sizes(db, SCHEMA)
        pre_maint = m.take_snapshot(pg, db)
        maint_wall = pg.maintenance_vacuum_full(db, SCHEMA, "event_blocks")
        post_maint = m.take_snapshot(pg, db)
        sizes_steady = pg.relation_sizes(db, SCHEMA)
        visible = m.verify_visible_blocks_from_pg(
            pg,
            db,
            SCHEMA,
            expected_digests={new_ids[0]: merged["logical_digest"]},
            expected_row_counts={new_ids[0]: n},
            expected_total_rows=n,
            expected_ids=expected_union_ids,
        )
        remaining_blocks = pg.query_rows(
            db, f"SELECT block_id::text FROM {SCHEMA}.event_blocks ORDER BY block_id;"
        )
        latest = pg.latest_manifest(db, SCHEMA)
        autovac_after = pg.autovacuum_counters(db, SCHEMA)
    job_delta = m.snapshot_delta(wal_before, wal_after)
    d_maint = _delta_allow_shrink(pre_maint, post_maint)
    job_wal = job_delta["wal_bytes"]
    job_commits = 3
    seal_visibility = encode_wall + insert_wall + verify_wall + manifest_wall
    seal_total = (
        fetch_wall + decode_wall + encode_wall + insert_wall + verify_wall + manifest_wall + delete_wall
    )
    steady_db = post_maint["db_size_bytes"]
    ratios = model.peak_ratios(
        peak_db_bytes=peak_db,
        pre_db_bytes=pre_job["db_size_bytes"],
        steady_db_bytes=steady_db,
    )
    amp = model.amplification(
        logical_uncompressed_input_bytes=union.nbytes,
        bytes_read=bytes_read,
        bytes_written=merged["compressed_bytes"],
        wal_bytes=job_wal,
    )
    rec.update(
        {
            "snapshots": {
                "setup": pre_job,
                "pre_job": pre_job,
                "wal_before": wal_before,
                "wal_after": wal_after,
                "pre_maint": pre_maint,
                "post_maint": post_maint,
            },
            "delta": job_delta,
            "maintenance": {
                "wall_s": maint_wall,
                "wal_bytes": d_maint["wal_bytes"],
                "lsn_bytes": d_maint["lsn_bytes"],
                "delta": d_maint,
            },
            "source_block_ids": setup_ids,
            "merged_block_id": new_ids[0],
            "setup_epoch": epoch1,
            "epoch": epoch2,
            "manifest": latest,
            "block_ids": new_ids,
            "block_count": 1,
            "bytes_read": bytes_read,
            "bytes_written": merged["compressed_bytes"],
            "merged_compressed_bytes": merged["compressed_bytes"],
            "merged_uncompressed_bytes": union.nbytes,
            "merged_row_groups": int(merged["row_groups"]),
            "union_digest": union_digest,
            "sizes_pre": sizes_pre,
            "sizes_post_delete": sizes_post_delete,
            "sizes_steady": sizes_steady,
            "sql_checksum_verify": sql_verify,
            "visible_verify": visible,
            "remaining_blocks": [row[0] for row in remaining_blocks],
            "autovacuum": {"before": autovac_before, "after": autovac_after},
            "commits": job_commits,
            "wal_bytes_per_event": m.per_unit(job_wal, n),
            "wal_lsn_bytes_per_event": m.per_unit(job_delta["lsn_bytes"], n),
            "wal_bytes_per_commit": m.per_unit(job_wal, job_commits),
            "wal_lsn_bytes_per_commit": m.per_unit(job_delta["lsn_bytes"], job_commits),
            "wal_records_per_event": m.per_unit(job_delta["wal_records"], n),
            "wal_fpi_per_event": m.per_unit(job_delta["wal_fpi"], n),
            "job_wal_bytes": job_wal,
            "maintenance_wal_bytes": d_maint["wal_bytes"],
            "maintenance_wal_bytes_per_event": m.per_unit(d_maint["wal_bytes"], n),
            "bytes_read_per_event": m.per_unit(bytes_read, n),
            "bytes_written_per_event": m.per_unit(merged["compressed_bytes"], n),
            "fetch_wall_s": fetch_wall,
            "decode_wall_s": decode_wall,
            "encode_wall_s": encode_wall,
            "encode_cpu_s": encode_cpu,
            "encode_child_cpu_s": encode_child_cpu,
            "insert_wall_s": insert_wall,
            "verify_wall_s": verify_wall,
            "manifest_wall_s": manifest_wall,
            "delete_block_wall_s": delete_wall,
            "maintenance_wall_s": maint_wall,
            "seal_visibility_latency_s": seal_visibility,
            "seal_total_wall_s": seal_total,
            "decode_verify_wall_s": visible["decode_wall_s"],
            "rows_per_s": n / seal_total,
            "checkpoint_timed": job_delta["checkpoint_timed"],
            "checkpoint_requested": job_delta["checkpoint_requested"],
            "process_cpu_s": job_delta["process_cpu_s"],
            "child_cpu_s": job_delta["child_cpu_s"],
            "pre_job_db_bytes": pre_job["db_size_bytes"],
            "peak_db_bytes": peak_db,
            "steady_db_bytes": steady_db,
            "peak_ratio_basis": "pre = DB with 2 L0 blocks before merge; peak = DB with both L0 and L1 blocks before cleanup; steady = after deleting retiring blocks and VACUUM FULL",
            **ratios,
            **amp,
        }
    )
    m.check(
        out,
        f"{key}_r{run_index}_durability_settings",
        rec["settings"].get("fsync") == "on"
        and rec["settings"].get("synchronous_commit") == "on",
        details={"fsync": rec["settings"].get("fsync"), "synchronous_commit": rec["settings"].get("synchronous_commit")},
        stage="compaction",
    )
    m.check(
        out,
        f"{key}_r{run_index}_setup_manifest_and_checksums",
        epoch1 == 1 and setup_verify["all_match"] and len(setup_ids) == 2,
        details={"epoch": epoch1, "source_blocks": len(setup_ids), "checksums": setup_verify["all_match"]},
        stage="compaction",
    )
    m.check(
        out,
        f"{key}_r{run_index}_source_bytes_read_from_pg",
        bytes_read == sum(b["compressed_bytes"] for b in src_blocks)
        and bytes_read > 0
        and union.num_rows == n
        and union_digest == digest["logical_digest"],
        details={
            "bytes_read": bytes_read,
            "source_compressed_bytes": sum(b["compressed_bytes"] for b in src_blocks),
            "union_rows": union.num_rows,
            "union_digest": union_digest,
            "expected_logical_digest": digest["logical_digest"],
        },
        stage="compaction",
    )
    m.check(
        out,
        f"{key}_r{run_index}_manifest_epoch2_supersedes",
        epoch2 == 2 and latest is not None and latest["visible_blocks"] == new_ids,
        details={"epoch": epoch2, "manifest": latest, "merged_block_id": new_ids[0]},
        stage="compaction",
    )
    visible_ok = (
        visible["ok"]
        and visible["visible_blocks"] == 1
        and visible["digest_matches"] == 1
        and visible["rows"] == n
        and bool(visible["ids_ok"])
        and not visible["mismatches"]
    )
    m.check(
        out,
        f"{key}_r{run_index}_decode_digest_rows_ids",
        visible_ok,
        details={
            "visible_blocks": visible["visible_blocks"],
            "digest_matches": visible["digest_matches"],
            "rows": visible["rows"],
            "expected_rows": n,
            "ids_ok": visible["ids_ok"],
            "ids_missing": visible["ids_missing"],
            "ids_unexpected": visible["ids_unexpected"],
            "ids_duplicates": visible["ids_duplicates"],
            "mismatches": visible["mismatches"],
        },
        stage="compaction",
    )
    blocks_ok = [row[0] for row in remaining_blocks] == [new_ids[0]]
    m.check(
        out,
        f"{key}_r{run_index}_retiring_blocks_deleted",
        blocks_ok,
        details={"remaining_blocks": [row[0] for row in remaining_blocks], "expected": [new_ids[0]]},
        stage="compaction",
    )
    m.check(
        out,
        f"{key}_r{run_index}_peak_ratio_bounds",
        ratios["peak_vs_pre"] >= 1.0 and ratios["peak_vs_steady"] >= 1.0,
        details={**ratios, "pre_job_db_bytes": pre_job["db_size_bytes"], "peak_db_bytes": peak_db, "steady_db_bytes": steady_db},
        stage="compaction",
    )
    _record(out, rec)
    m.log(
        out,
        f"{key} r{run_index}: read amp {amp['read_amplification']:.3f}, "
        f"write amp {amp['write_amplification']:.3f}, "
        f"peak {ratios['peak_vs_pre']:.2f}x pre / {ratios['peak_vs_steady']:.2f}x steady, "
        f"WAL {rec['wal_bytes_per_event']:.1f} B/ev, {seal_total:.2f}s",
    )
    return rec


# ---------------------------------------------------------------------------
# (c2) Late-event re-seal: sealed hourly block + late row-log rows -> new block


def run_late_reseal_once(
    pg,
    out,
    cache: m.FixtureCache,
    *,
    run_index: int,
    window_rows: int = 45000,
    late_rows: int = 45,
) -> dict | None:
    key = "late_reseal"
    if m.existing_record(out, variant_key=key, run_index=run_index):
        return None
    base, late, meta = cache.get_late(window_rows, late_rows)
    base_block = blockmod.encode_block(base, config=blockmod.PARQUET_CONFIG)
    union_rows = meta["union_row_count"]
    rec: dict = {
        "stage": "compaction",
        "variant": "late_reseal",
        "variant_key": key,
        "distribution": "reference",
        "row_count": union_rows,
        "base_window_rows": window_rows,
        "late_events": late_rows,
        "union_rows": union_rows,
        "run_index": run_index,
        "timestamp": m.now_iso(),
        "rows_per_block": BLOCK_ROWS,
        "logical_uncompressed_bytes": meta["union_uncompressed_bytes"],
        "expected_union_digest": meta["union_canonical_digest"],
        "expected_base_digest": meta["base_digest"],
        "expected_late_row_log_digest": meta["late_row_log_digest"],
    }
    with fresh_database(pg, out, "late", run_index) as db:
        pg.create_schema(db, SCHEMA, row_log=True, blocks=True, block_storage=BLOCK_STORAGE_PRIMARY)
        settings = m.assert_durability(pg, db)
        rec["settings"] = _settings_subset(settings)
        pg.checkpoint(db)
        base_ids = pg.insert_building_blocks(db, SCHEMA, [base_block], level=0, generation=1)
        setup_verify = pg.verify_block_checksums(db, SCHEMA)
        if not setup_verify["all_match"]:
            raise model.ProtocolError(f"late reseal base checksum mismatch: {setup_verify['mismatched']}")
        epoch1 = pg.commit_manifest(
            db,
            SCHEMA,
            visible_block_ids=base_ids,
            window_start_iso=base_block["window_start_iso"],
            window_end_iso=base_block["window_end_iso"],
            cutoff_iso=base_block["window_end_iso"],
        )
        late_ingest = pg.ingest_row_log(db, SCHEMA, late, batch_rows=ROW_BATCH_ROWS)
        verify_late_log = _verify_row_log(pg, db, meta["late_row_log_digest"], late.num_rows)
        manifest1 = pg.latest_manifest(db, SCHEMA)
        log_rows_after_ingest = pg.fetch_log_events(db, SCHEMA)
        base_id_list = [str(uuid.UUID(bytes=v)) for v in base.column("event_id").to_pylist()]
        cutoff_us = m.pg_ts_to_us(manifest1["cutoff"])
        state_before = {base_ids[0]: {"state": "ready", "event_ids": base_id_list}}
        manifest_view = {"visible_blocks": manifest1["visible_blocks"], "cutoff": cutoff_us}
        vis_before = model.visible_event_ids(state_before, manifest_view, log_rows_after_ingest)
        hidden_ok = (
            len(vis_before) == base.num_rows
            and model.reconcile_ids(base_id_list, vis_before)["ok"]
        )
        late_ids_from_pg = [row["event_id"] for row in log_rows_after_ingest]
        late_log_bytes = int(
            pg.query_one(
                db, f"SELECT COALESCE(sum(pg_column_size(r)), 0) FROM {SCHEMA}.row_log r;"
            )[0]
        )
        id_to_index = {
            str(uuid.UUID(bytes=v)): i for i, v in enumerate(late.column("event_id").to_pylist())
        }
        missing_late = [eid for eid in late_ids_from_pg if eid not in id_to_index]
        if missing_late:
            raise model.ProtocolError(f"late log IDs not in deterministic fixture: {missing_late[:5]}")
        late_from_pg = late.take([id_to_index[eid] for eid in late_ids_from_pg])
        pre_job = m.take_snapshot(pg, db)
        sizes_pre = pg.relation_sizes(db, SCHEMA)
        autovac_before = pg.autovacuum_counters(db, SCHEMA)
        t0 = time.perf_counter()
        fetched = pg.fetch_blocks(db, SCHEMA, base_ids, with_data=True)
        fetch_wall = time.perf_counter() - t0
        base_bytes_read = len(fetched[0]["data"])
        t0 = time.perf_counter()
        base_decoded = blockmod.decode_block(
            fetched[0]["data"], fetched[0]["checksum_sha256_hex"]
        )
        decode_wall = time.perf_counter() - t0
        union = blockmod.union_sorted([base_decoded, late_from_pg])
        del base_decoded
        gc.collect()
        union_digest = blockmod.logical_digest(union)
        cpu0, child0 = _cpu_pair()
        t0 = time.perf_counter()
        merged = blockmod.encode_block(union, config=blockmod.PARQUET_CONFIG)
        encode_wall = time.perf_counter() - t0
        cpu1, child1 = _cpu_pair()
        encode_cpu = max(0.0, cpu1 - cpu0)
        encode_child_cpu = max(0.0, child1 - child0)
        wal_before = m.take_snapshot(pg, db)
        t0 = time.perf_counter()
        new_ids = pg.insert_building_blocks(db, SCHEMA, [merged], level=0, generation=2)
        insert_wall = time.perf_counter() - t0
        t0 = time.perf_counter()
        sql_verify = pg.verify_block_checksums(db, SCHEMA)
        verify_wall = time.perf_counter() - t0
        m.check(
            out,
            f"{key}_r{run_index}_sql_checksum_verified",
            sql_verify["all_match"],
            details={"blocks": len(sql_verify["blocks"]), "mismatched": sql_verify["mismatched"], "phase": "reseal"},
            stage="compaction",
        )
        if not sql_verify["all_match"]:
            raise model.ProtocolError(f"late reseal checksum mismatch: {sql_verify['mismatched']}")
        t0 = time.perf_counter()
        epoch2 = pg.commit_manifest(
            db,
            SCHEMA,
            visible_block_ids=new_ids,
            window_start_iso=merged["window_start_iso"],
            window_end_iso=merged["window_end_iso"],
            cutoff_iso=merged["window_end_iso"],
            supersede_ids=base_ids,
            superseded_by_id=new_ids[0],
        )
        manifest_wall = time.perf_counter() - t0
        peak_db = max(_db_size(pg, db), sizes_pre["db_size_bytes"])
        delete_block = pg.delete_block_rows(db, SCHEMA, base_ids)
        delete_block_wall = delete_block["wall_s"]
        cleanup_log = pg.delete_row_log_after_manifest(
            db, SCHEMA, batch_rows=CLEANUP_BATCH_ROWS
        )
        delete_log_wall = cleanup_log["wall_s"]
        wal_after = m.take_snapshot(pg, db)
        sizes_post_delete = pg.relation_sizes(db, SCHEMA)
        pre_maint = m.take_snapshot(pg, db)
        t0 = time.perf_counter()
        vacuum_full_wall = pg.maintenance_vacuum_full(db, SCHEMA, "event_blocks")
        truncate_wall = pg.maintenance_truncate(db, SCHEMA, "row_log")
        maint_wall = time.perf_counter() - t0
        post_maint = m.take_snapshot(pg, db)
        sizes_steady = pg.relation_sizes(db, SCHEMA)
        visible = m.verify_visible_blocks_from_pg(
            pg,
            db,
            SCHEMA,
            expected_digests={new_ids[0]: merged["logical_digest"]},
            expected_row_counts={new_ids[0]: union_rows},
            expected_total_rows=union_rows,
            expected_ids=meta["expected_union_ids"],
        )
        remaining_blocks = pg.query_rows(
            db, f"SELECT block_id::text FROM {SCHEMA}.event_blocks ORDER BY block_id;"
        )
        log_count_final = int(pg.query_one(db, f"SELECT count(*) FROM {SCHEMA}.row_log;")[0])
        latest = pg.latest_manifest(db, SCHEMA)
        autovac_after = pg.autovacuum_counters(db, SCHEMA)
    job_delta = m.snapshot_delta(wal_before, wal_after)
    d_maint = _delta_allow_shrink(pre_maint, post_maint)
    job_wal = job_delta["wal_bytes"]
    job_commits = 4
    seal_visibility = encode_wall + insert_wall + verify_wall + manifest_wall
    seal_total = (
        fetch_wall
        + decode_wall
        + encode_wall
        + insert_wall
        + verify_wall
        + manifest_wall
        + delete_block_wall
        + delete_log_wall
    )
    steady_db = post_maint["db_size_bytes"]
    ratios = model.peak_ratios(
        peak_db_bytes=peak_db,
        pre_db_bytes=pre_job["db_size_bytes"],
        steady_db_bytes=steady_db,
    )
    bytes_read = base_bytes_read + late_log_bytes
    amp = model.amplification(
        logical_uncompressed_input_bytes=union.nbytes,
        bytes_read=bytes_read,
        bytes_written=merged["compressed_bytes"],
        wal_bytes=job_wal,
    )
    rec.update(
        {
            "snapshots": {
                "setup": pre_job,
                "pre_job": pre_job,
                "wal_before": wal_before,
                "wal_after": wal_after,
                "pre_maint": pre_maint,
                "post_maint": post_maint,
            },
            "delta": job_delta,
            "maintenance": {
                "vacuum_full_wall_s": vacuum_full_wall,
                "truncate_wall_s": truncate_wall,
                "wall_s": maint_wall,
                "wal_bytes": d_maint["wal_bytes"],
                "lsn_bytes": d_maint["lsn_bytes"],
                "delta": d_maint,
            },
            "base_block_id": base_ids[0],
            "merged_block_id": new_ids[0],
            "setup_epoch": epoch1,
            "epoch": epoch2,
            "manifest": latest,
            "manifest_before_reseal": manifest1,
            "block_ids": new_ids,
            "block_count": 1,
            "late_ingest": late_ingest,
            "verify_late_log": verify_late_log,
            "late_log_bytes": late_log_bytes,
            "late_ids_from_log": late_ids_from_pg,
            "visible_before_reseal": len(vis_before),
            "late_hidden_before_reseal": hidden_ok,
            "bytes_read": bytes_read,
            "base_block_bytes_read": base_bytes_read,
            "bytes_written": merged["compressed_bytes"],
            "merged_compressed_bytes": merged["compressed_bytes"],
            "merged_uncompressed_bytes": union.nbytes,
            "merged_row_groups": int(merged["row_groups"]),
            "union_digest": union_digest,
            "sizes_pre": sizes_pre,
            "sizes_post_delete": sizes_post_delete,
            "sizes_steady": sizes_steady,
            "sql_checksum_verify": sql_verify,
            "visible_verify": visible,
            "remaining_blocks": [row[0] for row in remaining_blocks],
            "cleanup_log": cleanup_log,
            "log_count_final": log_count_final,
            "autovacuum": {"before": autovac_before, "after": autovac_after},
            "commits": job_commits,
            "wal_bytes_per_event": m.per_unit(job_wal, union_rows),
            "wal_lsn_bytes_per_event": m.per_unit(job_delta["lsn_bytes"], union_rows),
            "wal_bytes_per_commit": m.per_unit(job_wal, job_commits),
            "wal_lsn_bytes_per_commit": m.per_unit(job_delta["lsn_bytes"], job_commits),
            "wal_bytes_per_late_event": m.per_unit(job_wal, late.num_rows),
            "wal_records_per_event": m.per_unit(job_delta["wal_records"], union_rows),
            "wal_fpi_per_event": m.per_unit(job_delta["wal_fpi"], union_rows),
            "job_wal_bytes": job_wal,
            "maintenance_wal_bytes": d_maint["wal_bytes"],
            "maintenance_wal_bytes_per_event": m.per_unit(d_maint["wal_bytes"], union_rows),
            "bytes_read_per_event": m.per_unit(bytes_read, union_rows),
            "bytes_written_per_event": m.per_unit(merged["compressed_bytes"], union_rows),
            "late_log_bytes_per_late_event": m.per_unit(late_log_bytes, late.num_rows),
            "fetch_wall_s": fetch_wall,
            "decode_wall_s": decode_wall,
            "encode_wall_s": encode_wall,
            "encode_cpu_s": encode_cpu,
            "encode_child_cpu_s": encode_child_cpu,
            "insert_wall_s": insert_wall,
            "verify_wall_s": verify_wall,
            "manifest_wall_s": manifest_wall,
            "delete_block_wall_s": delete_block_wall,
            "delete_log_wall_s": delete_log_wall,
            "maintenance_wall_s": maint_wall,
            "seal_visibility_latency_s": seal_visibility,
            "seal_total_wall_s": seal_total,
            "seal_wall_s_per_late_event": seal_total / late.num_rows,
            "verify_late_log_wall_s": verify_late_log["wall_s"],
            "decode_verify_wall_s": visible["decode_wall_s"],
            "rows_per_s": union_rows / seal_total,
            "checkpoint_timed": job_delta["checkpoint_timed"],
            "checkpoint_requested": job_delta["checkpoint_requested"],
            "process_cpu_s": job_delta["process_cpu_s"],
            "child_cpu_s": job_delta["child_cpu_s"],
            "pre_job_db_bytes": pre_job["db_size_bytes"],
            "peak_db_bytes": peak_db,
            "steady_db_bytes": steady_db,
            "peak_ratio_basis": "pre = DB with base block plus late row-log rows before reseal; peak = DB with both old base block and new merged block before cleanup; steady = after deleting old block/log and maintenance",
            **ratios,
            **amp,
        }
    )
    m.check(
        out,
        f"{key}_r{run_index}_durability_settings",
        rec["settings"].get("fsync") == "on"
        and rec["settings"].get("synchronous_commit") == "on",
        details={"fsync": rec["settings"].get("fsync"), "synchronous_commit": rec["settings"].get("synchronous_commit")},
        stage="compaction",
    )
    m.check(
        out,
        f"{key}_r{run_index}_setup_base_block_visible",
        epoch1 == 1 and len(base_ids) == 1 and setup_verify["all_match"],
        details={"epoch": epoch1, "base_block": base_ids[0], "checksums": setup_verify["all_match"]},
        stage="compaction",
    )
    m.check(
        out,
        f"{key}_r{run_index}_late_row_log_count_digest",
        verify_late_log["matches"],
        details={
            "row_count": verify_late_log["row_count"],
            "expected_row_count": late.num_rows,
            "digest": verify_late_log["digest"],
            "expected_digest": meta["late_row_log_digest"],
        },
        stage="compaction",
    )
    m.check(
        out,
        f"{key}_r{run_index}_late_events_hidden_before_reseal",
        hidden_ok,
        details={
            "visible_before_reseal": len(vis_before),
            "expected_visible": base.num_rows,
            "late_events": late.num_rows,
            "log_rows": len(log_rows_after_ingest),
        },
        stage="compaction",
    )
    m.check(
        out,
        f"{key}_r{run_index}_source_bytes_read_from_pg",
        base_bytes_read == base_block["compressed_bytes"]
        and base_bytes_read > 0
        and late.num_rows == late_rows
        and union.num_rows == union_rows
        and union_digest == meta["union_canonical_digest"],
        details={
            "base_bytes_read": base_bytes_read,
            "base_compressed_bytes": base_block["compressed_bytes"],
            "late_log_bytes": late_log_bytes,
            "union_rows": union.num_rows,
            "union_digest": union_digest,
            "expected_union_digest": meta["union_canonical_digest"],
        },
        stage="compaction",
    )
    m.check(
        out,
        f"{key}_r{run_index}_manifest_epoch2_supersedes",
        epoch2 == 2 and latest is not None and latest["visible_blocks"] == new_ids,
        details={"epoch": epoch2, "manifest": latest, "merged_block_id": new_ids[0]},
        stage="compaction",
    )
    visible_ok = (
        visible["ok"]
        and visible["visible_blocks"] == 1
        and visible["digest_matches"] == 1
        and visible["rows"] == union_rows
        and bool(visible["ids_ok"])
        and not visible["mismatches"]
    )
    m.check(
        out,
        f"{key}_r{run_index}_decode_digest_rows_ids",
        visible_ok,
        details={
            "visible_blocks": visible["visible_blocks"],
            "digest_matches": visible["digest_matches"],
            "rows": visible["rows"],
            "expected_rows": union_rows,
            "ids_ok": visible["ids_ok"],
            "ids_missing": visible["ids_missing"],
            "ids_unexpected": visible["ids_unexpected"],
            "ids_duplicates": visible["ids_duplicates"],
            "mismatches": visible["mismatches"],
        },
        stage="compaction",
    )
    cleanup_ok = (
        cleanup_log["deleted_rows"] == late.num_rows
        and cleanup_log["batches"] == _expected_commits(late.num_rows, CLEANUP_BATCH_ROWS)
        and log_count_final == 0
    )
    m.check(
        out,
        f"{key}_r{run_index}_guarded_cleanup_old_block_and_log",
        cleanup_ok and [row[0] for row in remaining_blocks] == [new_ids[0]],
        details={
            "deleted_log_rows": cleanup_log["deleted_rows"],
            "cleanup_batches": cleanup_log["batches"],
            "log_count_final": log_count_final,
            "remaining_blocks": [row[0] for row in remaining_blocks],
            "expected_block": new_ids[0],
        },
        stage="compaction",
    )
    m.check(
        out,
        f"{key}_r{run_index}_peak_ratio_bounds",
        ratios["peak_vs_pre"] >= 1.0 and ratios["peak_vs_steady"] >= 1.0,
        details={**ratios, "pre_job_db_bytes": pre_job["db_size_bytes"], "peak_db_bytes": peak_db, "steady_db_bytes": steady_db},
        stage="compaction",
    )
    _record(out, rec)
    m.log(
        out,
        f"{key} r{run_index}: union={union_rows} rows, read amp {amp['read_amplification']:.3f}, "
        f"write amp {amp['write_amplification']:.3f}, "
        f"peak {ratios['peak_vs_pre']:.2f}x pre / {ratios['peak_vs_steady']:.2f}x steady, "
        f"WAL {rec['wal_bytes_per_event']:.1f} B/ev ({rec['wal_bytes_per_late_event']:.0f} B/late event), "
        f"{seal_total:.2f}s",
    )
    return rec


# ---------------------------------------------------------------------------
# Promoted-column size-only measurement


def run_promoted_once(out, cache: m.FixtureCache, *, n: int = 1_000_000) -> dict | None:
    if m.existing_record(out, stage="promoted", variant="promoted_columns"):
        return None
    table = cache.get("reference", n)
    t0 = time.perf_counter()
    full_blocks = blockmod.encode_blocks(table, rows_per_block=BLOCK_ROWS, config=blockmod.PARQUET_CONFIG)
    with_wall = time.perf_counter() - t0
    without_table = blockmod.drop_promoted_columns(table)
    t0 = time.perf_counter()
    reduced_blocks = blockmod.encode_blocks(
        without_table, rows_per_block=BLOCK_ROWS, config=blockmod.PARQUET_CONFIG
    )
    without_wall = time.perf_counter() - t0
    with_bytes = sum(int(b["compressed_bytes"]) for b in full_blocks)
    without_bytes = sum(int(b["compressed_bytes"]) for b in reduced_blocks)
    with_per_event = m.per_unit(with_bytes, n)
    without_per_event = m.per_unit(without_bytes, n)
    overhead = with_per_event - without_per_event
    overhead_pct = (overhead / without_per_event) * 100.0 if without_per_event else 0.0
    dropped = [f.name for f in fixture.SCHEMA if f.name.startswith("promoted_")]
    record = {
        "stage": "promoted",
        "variant": "promoted_columns",
        "variant_key": "promoted_columns",
        "distribution": "reference",
        "row_count": n,
        "timestamp": m.now_iso(),
        "rows_per_block": BLOCK_ROWS,
        "block_count": len(full_blocks),
        "with_promoted_bytes_per_event": with_per_event,
        "without_promoted_bytes_per_event": without_per_event,
        "overhead_bytes_per_event": overhead,
        "overhead_pct": overhead_pct,
        "with_promoted_total_compressed_bytes": with_bytes,
        "without_promoted_total_compressed_bytes": without_bytes,
        "with_promoted_wall_s": with_wall,
        "without_promoted_wall_s": without_wall,
        "schema_fields_with": len(table.schema),
        "schema_fields_without": len(without_table.schema),
        "dropped_columns": dropped,
        "measurement_kind": "deterministic size-only block encoding; not query performance",
    }
    ok = (
        with_bytes > 0
        and without_bytes > 0
        and len(full_blocks) == len(reduced_blocks)
        and sum(b["row_count"] for b in full_blocks) == n
        and sum(b["row_count"] for b in reduced_blocks) == n
    )
    m.check(
        out,
        "promoted_columns_size_only_deterministic",
        ok,
        details={
            "row_count": n,
            "blocks": len(full_blocks),
            "with_promoted_bytes": with_bytes,
            "without_promoted_bytes": without_bytes,
        },
        stage="promoted",
    )
    _record(out, record)
    m.log(
        out,
        f"promoted columns: with {with_per_event:.2f} B/ev, without {without_per_event:.2f} B/ev, "
        f"overhead {overhead:.2f} B/ev ({overhead_pct:.2f}%)",
    )
    return record


# ---------------------------------------------------------------------------
# Fault injection: protocol/crash boundaries at 1,000 rows


def _fault_record(out, scenario: str, passed: bool, details: dict) -> None:
    m.append_jsonl(
        out / "raw" / "fault.jsonl",
        {
            "timestamp": m.now_iso(),
            "stage": "fault",
            "scenario": scenario,
            "passed": bool(passed),
            "details": details,
        },
    )


def run_fault_injection(pg, out, cache: m.FixtureCache) -> list[dict] | None:
    if m.load_jsonl(out / "raw" / "fault.jsonl"):
        return None
    n = FAULT_ROWS
    table = cache.get("reference", n)
    expected_digest = cache.digest("reference", n)["row_log_digest"]
    expected_ids = sorted(
        str(uuid.UUID(bytes=v)) for v in table.column("event_id").to_pylist()
    )
    results: list[dict] = []
    with fresh_database(pg, out, "fault", 0) as db:
        pg.create_schema(db, SCHEMA, row_log=True, blocks=True, block_storage=BLOCK_STORAGE_PRIMARY)
        settings = m.assert_durability(pg, db)
        pg.checkpoint(db)
        # Scenario A: building blocks before manifest, delete guard refuses cleanup.
        ingest = pg.ingest_row_log(db, SCHEMA, table, batch_rows=ROW_BATCH_ROWS)
        verify = _verify_row_log(pg, db, expected_digest, n)
        encoded = blockmod.encode_blocks(table, rows_per_block=500, config=blockmod.PARQUET_CONFIG)
        ids = pg.insert_building_blocks(db, SCHEMA, encoded, level=0, generation=1)
        sql_verify = pg.verify_block_checksums(db, SCHEMA)
        visible_a = pg.fetch_visible_blocks(db, SCHEMA, with_data=False)
        log_rows = pg.fetch_log_events(db, SCHEMA)
        block_events = {}
        for idx, bid in enumerate(ids):
            start = idx * 500
            stop = min(n, start + 500)
            slice_ids = [
                str(uuid.UUID(bytes=v))
                for v in table.slice(start, stop - start).column("event_id").to_pylist()
            ]
            block_events[bid] = {"state": "building", "event_ids": slice_ids}
        vis_a = model.visible_event_ids(block_events, None, log_rows)
        ids_a_ok = model.reconcile_ids(expected_ids, vis_a)["ok"] and len(vis_a) == n
        guard_refused = False
        guard_error = None
        try:
            pg.delete_row_log_after_manifest(db, SCHEMA, batch_rows=200)
        except model.ProtocolError as exc:
            guard_refused = True
            guard_error = str(exc)
        rows_after_refusal = int(pg.query_one(db, f"SELECT count(*) FROM {SCHEMA}.row_log;")[0])
        a_ok = (
            verify["matches"]
            and sql_verify["all_match"]
            and len(visible_a) == 0
            and ids_a_ok
            and guard_refused
            and rows_after_refusal == n
        )
        m.check(out, "fault_a_row_log_digest", verify["matches"], details={"digest": verify["digest"]}, stage="fault")
        m.check(out, "fault_a_building_invisible", len(visible_a) == 0, details={"visible": len(visible_a)}, stage="fault")
        m.check(out, "fault_a_visible_ids_no_loss_dup", ids_a_ok, details={"visible_ids": len(vis_a), "expected": n}, stage="fault")
        m.check(
            out,
            "fault_a_delete_guard_refused",
            guard_refused and rows_after_refusal == n,
            details={"error": guard_error, "rows_after_refusal": rows_after_refusal},
            stage="fault",
        )
        _fault_record(
            out,
            "A_building_before_manifest_delete_guard",
            a_ok,
            {
                "ingest_commits": ingest["commits"],
                "block_ids": ids,
                "visible_before_manifest": len(visible_a),
                "guard_refused": guard_refused,
                "guard_error": guard_error,
                "rows_after_refusal": rows_after_refusal,
            },
        )
        results.append({"scenario": "A_building_before_manifest_delete_guard", "passed": a_ok})

        # Scenario B1: mid-manifest transaction rollback leaves blocks building, no manifest.
        rollback_raised = False
        rollback_error = None
        arr = ",".join(f"'{bid}'::uuid" for bid in ids)
        try:
            pg.exec_sql(
                db,
                f"BEGIN;\nUPDATE {SCHEMA}.event_blocks SET state='ready', ready_at=now() "
                f"WHERE block_id = ANY(ARRAY[{arr}]::uuid[]);\nSELECT 1/0;\nCOMMIT;",
            )
        except CodecError as exc:
            rollback_raised = True
            rollback_error = str(exc)[:300]
        states_after_rollback = pg.query_rows(
            db, f"SELECT state, count(*) FROM {SCHEMA}.event_blocks GROUP BY state ORDER BY state;"
        )
        manifest_rows = int(
            pg.query_one(db, f"SELECT count(*) FROM {SCHEMA}.block_manifest;")[0]
        )
        rollback_ok = (
            rollback_raised
            and manifest_rows == 0
            and states_after_rollback == [["building", "2"]]
        )
        m.check(
            out,
            "fault_b_midmanifest_rollback",
            rollback_ok,
            details={
                "raised": rollback_raised,
                "error": rollback_error,
                "manifest_rows": manifest_rows,
                "block_states": states_after_rollback,
            },
            stage="fault",
        )
        _fault_record(
            out,
            "B_mid_manifest_rollback",
            rollback_ok,
            {
                "raised": rollback_raised,
                "error": rollback_error,
                "manifest_rows": manifest_rows,
                "block_states": states_after_rollback,
            },
        )
        results.append({"scenario": "B_mid_manifest_rollback", "passed": rollback_ok})

        # Scenario B2: manifest commit makes ready blocks visible and decodable.
        window_start = min(b["window_start_iso"] for b in encoded)
        window_end = max(b["window_end_iso"] for b in encoded)
        epoch = pg.commit_manifest(
            db,
            SCHEMA,
            visible_block_ids=ids,
            window_start_iso=window_start,
            window_end_iso=window_end,
            cutoff_iso=window_end,
        )
        digests, rows = _digests_for_blocks(ids, encoded)
        verify_b = m.verify_visible_blocks_from_pg(
            pg,
            db,
            SCHEMA,
            expected_digests=digests,
            expected_row_counts=rows,
            expected_total_rows=n,
            expected_ids=expected_ids,
        )
        manifest1 = pg.latest_manifest(db, SCHEMA)
        b_ok = (
            epoch == 1
            and manifest1 is not None
            and manifest1["visible_blocks"] == ids
            and bool(verify_b["ok"])
            and bool(verify_b["ids_ok"])
            and verify_b["rows"] == n
        )
        m.check(
            out,
            "fault_b_manifest_visibility_and_decode",
            b_ok,
            details={
                "epoch": epoch,
                "visible_blocks": verify_b["visible_blocks"],
                "rows": verify_b["rows"],
                "ids_ok": verify_b["ids_ok"],
                "mismatches": verify_b["mismatches"],
            },
            stage="fault",
        )
        _fault_record(
            out,
            "B_manifest_commit_visibility",
            b_ok,
            {
                "epoch": epoch,
                "manifest_rows": int(pg.query_one(db, f"SELECT count(*) FROM {SCHEMA}.block_manifest;")[0]),
                "visible_blocks": verify_b["visible_blocks"],
                "rows": verify_b["rows"],
            },
        )
        results.append({"scenario": "B_manifest_commit_visibility", "passed": b_ok})

        # Scenario C: partial cleanup keeps the same visible set; remaining cleanup bounded.
        pg.exec_sql(
            db,
            f"DELETE FROM {SCHEMA}.row_log WHERE ctid IN "
            f"(SELECT ctid FROM {SCHEMA}.row_log ORDER BY occurred_at, event_id LIMIT 400);",
        )
        rows_after_partial = int(pg.query_one(db, f"SELECT count(*) FROM {SCHEMA}.row_log;")[0])
        visible_pg = pg.fetch_visible_blocks(db, SCHEMA, with_data=True)
        block_state = {}
        for block in visible_pg:
            decoded = blockmod.decode_block(block["data"], block["checksum_sha256_hex"])
            block_state[block["block_id"]] = {
                "state": "ready",
                "event_ids": [
                    str(uuid.UUID(bytes=v)) for v in decoded.column("event_id").to_pylist()
                ],
            }
        manifest_view = {"visible_blocks": ids, "cutoff": m.pg_ts_to_us(window_end)}
        vis_c = model.visible_event_ids(
            block_state, manifest_view, pg.fetch_log_events(db, SCHEMA)
        )
        c_visible_ok = (
            rows_after_partial == 600
            and len(vis_c) == n
            and model.reconcile_ids(expected_ids, vis_c)["ok"]
        )
        cleanup = pg.delete_row_log_after_manifest(db, SCHEMA, batch_rows=250)
        log_count = int(pg.query_one(db, f"SELECT count(*) FROM {SCHEMA}.row_log;")[0])
        empty_verify = pg.verify_row_log(db, SCHEMA)
        empty_digest = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        c_cleanup_ok = (
            cleanup["deleted_rows"] == 600
            and cleanup["batches"] == 3
            and cleanup["max_batch_rows"] <= 250
            and log_count == 0
            and empty_verify["row_count"] == 0
            and empty_verify["digest"] == empty_digest
        )
        m.check(
            out,
            "fault_c_partial_cleanup_no_loss_dup",
            c_visible_ok,
            details={
                "rows_after_partial_delete": rows_after_partial,
                "visible_ids": len(vis_c),
                "expected": n,
            },
            stage="fault",
        )
        m.check(
            out,
            "fault_c_bounded_cleanup_and_digest",
            c_cleanup_ok,
            details={
                "deleted_rows": cleanup["deleted_rows"],
                "batches": cleanup["batches"],
                "max_batch_rows": cleanup["max_batch_rows"],
                "log_count": log_count,
                "empty_digest_matches": empty_verify["digest"] == empty_digest,
            },
            stage="fault",
        )
        _fault_record(
            out,
            "C_partial_cleanup",
            c_visible_ok and c_cleanup_ok,
            {
                "rows_after_partial_delete": rows_after_partial,
                "visible_ids_after_partial": len(vis_c),
                "deleted_rows_completion": cleanup["deleted_rows"],
                "cleanup_batches": cleanup["batches"],
                "log_count_final": log_count,
            },
        )
        results.append(
            {"scenario": "C_partial_cleanup", "passed": c_visible_ok and c_cleanup_ok}
        )

        # Scenario D: checksum corruption of a building block is detected; corrupted
        # building block remains invisible; deleting a visible block is refused.
        bad = blockmod.encode_block(
            table.slice(0, 200), config=blockmod.PARQUET_CONFIG
        )
        bad_id = pg.insert_building_blocks(db, SCHEMA, [bad], level=0, generation=1)[0]
        tampered = bytearray(bad["data"])
        tampered[10] ^= 0xFF
        pg.exec_sql(
            db,
            f"UPDATE {SCHEMA}.event_blocks SET data = decode('{bytes(tampered).hex()}', 'hex') "
            f"WHERE block_id = '{bad_id}'::uuid;",
        )
        check2 = pg.verify_block_checksums(db, SCHEMA)
        sql_detected = (not check2["all_match"]) and bad_id in check2["mismatched"]
        py_detected = False
        py_error = None
        try:
            blockmod.decode_block(bytes(tampered), bad["sha256"])
        except ChecksumMismatch as exc:
            py_detected = True
            py_error = str(exc)
        visible_d = pg.fetch_visible_blocks(db, SCHEMA, with_data=False)
        invisible_ok = [b["block_id"] for b in visible_d] == ids
        delete_visible_refused = False
        delete_visible_error = None
        try:
            pg.delete_block_rows(db, SCHEMA, [ids[0]])
        except model.ProtocolError as exc:
            delete_visible_refused = True
            delete_visible_error = str(exc)
        d_ok = sql_detected and py_detected and invisible_ok and delete_visible_refused
        m.check(
            out,
            "fault_d_sql_checksum_detects_corruption",
            sql_detected,
            details={"bad_block_id": bad_id, "mismatched": check2["mismatched"]},
            stage="fault",
        )
        m.check(
            out,
            "fault_d_python_checksum_detects_corruption",
            py_detected,
            details={"error": py_error},
            stage="fault",
        )
        m.check(
            out,
            "fault_d_corrupted_building_invisible",
            invisible_ok,
            details={"visible_blocks": [b["block_id"] for b in visible_d], "expected": ids},
            stage="fault",
        )
        m.check(
            out,
            "fault_d_delete_visible_block_refused",
            delete_visible_refused,
            details={"error": delete_visible_error},
            stage="fault",
        )
        _fault_record(
            out,
            "D_checksum_corruption_and_delete_guard",
            d_ok,
            {
                "bad_block_id": bad_id,
                "sql_mismatched": check2["mismatched"],
                "python_error": py_error,
                "visible_blocks_unchanged": invisible_ok,
                "delete_visible_refused": delete_visible_refused,
                "delete_visible_error": delete_visible_error,
            },
        )
        results.append(
            {"scenario": "D_checksum_corruption_and_delete_guard", "passed": d_ok}
        )
    m.log(
        out,
        "fault injection: " + ", ".join(f"{r['scenario']}={'PASS' if r['passed'] else 'FAIL'}" for r in results),
    )
    return results
