"""Correctness and failure-injection checks that run before timing."""

from __future__ import annotations

from . import fixture, measure, queries, store
from .errors import ChecksumMismatch, MissingChunk


def _record(checks, name, passed, *, category="correctness", layout=None, dataset=None,
            query_class=None, detail=""):
    checks.append(
        {
            "name": name,
            "category": category,
            "layout": layout,
            "dataset": dataset,
            "query_class": query_class,
            "passed": bool(passed),
            "required": True,
            "detail": detail,
        }
    )


def _expected_fetched(dataset_manifest: dict, layout: str, columns: list[str]) -> tuple[int, int]:
    blocks = dataset_manifest["blocks"]
    if layout == "whole_block":
        return sum(int(b["whole"]["bytes"]) for b in blocks), len(blocks)
    total = 0
    for b in blocks:
        specs = {c["column_name"]: c for c in b["chunks"]}
        for col in columns:
            total += int(specs[col]["bytes"])
    return total, len(blocks) * len(columns)


def _inject(conn, sql: str, verify_fn):
    """Apply a mutation in a rolled-back transaction and observe the read failure."""
    conn.execute("BEGIN")
    observed = None
    try:
        conn.execute(sql)
        try:
            verify_fn()
        except Exception as exc:  # expected client-side integrity error
            observed = exc
    finally:
        conn.execute("ROLLBACK")
    post_ok = True
    post_detail = ""
    try:
        verify_fn()
    except Exception as exc:
        post_ok = False
        post_detail = f"{type(exc).__name__}: {exc}"
    return observed, post_ok, post_detail


def run_correctness_checks(conn, schema: str, manifest: dict) -> list[dict]:
    checks: list[dict] = []
    wide_digests: dict[tuple[str, str], list[str]] = {}
    for layout in ("whole_block", "column_chunks"):
        for dataset in sorted(manifest["datasets"]):
            ds = manifest["datasets"][dataset]
            blocks = sorted(ds["blocks"], key=lambda b: b["block_index"])
            expected_ids = [b["block_id"] for b in blocks]
            for qclass in queries.QUERY_CLASSES:
                columns = queries.columns_for(qclass)
                expected_digests = [
                    b["digests"]["full"] if qclass == "wide_projection" else b["digests"]["narrow"]
                    for b in blocks
                ]
                try:
                    outcome = measure.run_query(conn, schema, layout, dataset, qclass, manifest)
                    if qclass == "narrow_filtered_aggregate":
                        expected_agg = ds["expected_aggregate"]
                        passed = queries.aggregate_matches(outcome.aggregate, expected_agg)
                        detail = f"got={outcome.aggregate} expected={expected_agg}"
                        _record(
                            checks,
                            "narrow_filtered_aggregate_matches_expected",
                            passed,
                            layout=layout,
                            dataset=dataset,
                            query_class=qclass,
                            detail=detail,
                        )
                    else:
                        tables = outcome.tables or []
                        got_cols = [t.column_names for t in tables]
                        expected_cols = list(columns)
                        cols_ok = all(c == expected_cols for c in got_cols) and len(tables) == len(blocks)
                        got_digests = [fixture.logical_digest(t) for t in tables]
                        digests_ok = got_digests == expected_digests
                        if qclass == "wide_projection":
                            wide_digests[(layout, dataset)] = got_digests
                        name = (
                            "narrow_projection_digest_matches_expected"
                            if qclass == "narrow_projection"
                            else "wide_projection_digest_matches_expected"
                        )
                        _record(
                            checks,
                            name,
                            cols_ok and digests_ok,
                            layout=layout,
                            dataset=dataset,
                            query_class=qclass,
                            detail=(
                                f"columns_ok={cols_ok} digests_ok={digests_ok} "
                                f"blocks={len(tables)}/{len(blocks)}"
                            ),
                        )
                    expected_bytes, expected_count = _expected_fetched(ds, layout, columns)
                    transfer_ok = (
                        outcome.bytes_fetched == expected_bytes
                        and outcome.checksum_count == expected_count
                    )
                    _record(
                        checks,
                        "fetched_bytes_and_checksum_count_match",
                        transfer_ok,
                        layout=layout,
                        dataset=dataset,
                        query_class=qclass,
                        detail=(
                            f"bytes={outcome.bytes_fetched}/{expected_bytes} "
                            f"checksums={outcome.checksum_count}/{expected_count}"
                        ),
                    )
                    del outcome
                except Exception as exc:
                    name = (
                        "narrow_filtered_aggregate_matches_expected"
                        if qclass == "narrow_filtered_aggregate"
                        else (
                            "narrow_projection_digest_matches_expected"
                            if qclass == "narrow_projection"
                            else "wide_projection_digest_matches_expected"
                        )
                    )
                    _record(
                        checks,
                        name,
                        False,
                        layout=layout,
                        dataset=dataset,
                        query_class=qclass,
                        detail=f"{type(exc).__name__}: {exc}",
                    )

    for dataset in sorted(manifest["datasets"]):
        blocks = sorted(
            manifest["datasets"][dataset]["blocks"], key=lambda b: b["block_index"]
        )
        whole_d = wide_digests.get(("whole_block", dataset))
        chunk_d = wide_digests.get(("column_chunks", dataset))
        expected_full = [b["digests"]["full"] for b in blocks]
        reassembled = bool(
            whole_d is not None
            and chunk_d is not None
            and whole_d == chunk_d
            and chunk_d == expected_full
        )
        _record(
            checks,
            "chunk_reassembly_equals_whole_block",
            reassembled,
            layout="column_chunks",
            dataset=dataset,
            query_class="wide_projection",
            detail=(
                f"blocks={len(blocks)} whole_equals_chunked={whole_d == chunk_d} "
                f"chunked_equals_expected={chunk_d == expected_full}"
            ),
        )

    # Failure injections on the first dataset/block (rolled back; data stays intact).
    dataset = sorted(manifest["datasets"])[0]
    ds = manifest["datasets"][dataset]
    block = sorted(ds["blocks"], key=lambda b: b["block_index"])[0]
    block_id = block["block_id"]
    narrow_cols = queries.NARROW_COLUMNS
    chunk_specs = {c["column_name"]: c for c in block["chunks"]}
    tamper_col = "promoted_revenue_usd" if "promoted_revenue_usd" in chunk_specs else narrow_cols[0]
    missing_col = "event_type" if "event_type" in chunk_specs else narrow_cols[0]

    def narrow(layout):
        return lambda: measure.run_query(
            conn, schema, layout, dataset, "narrow_projection", manifest
        )

    cases = [
        (
            "corrupt_whole_fails_checksum",
            "whole_block",
            store.sql_tamper_whole(schema, block_id),
            ChecksumMismatch,
        ),
        (
            "corrupt_chunk_fails_checksum",
            "column_chunks",
            store.sql_tamper_chunk(schema, block_id, tamper_col),
            ChecksumMismatch,
        ),
        (
            "chunk_missing_fails_loudly",
            "column_chunks",
            store.sql_delete_chunk(schema, block_id, missing_col),
            MissingChunk,
        ),
    ]
    for name, layout, sql, expected_exc in cases:
        observed, post_ok, post_detail = _inject(conn, sql, narrow(layout))
        passed = isinstance(observed, expected_exc) and post_ok
        _record(
            checks,
            name,
            passed,
            category="failure_injection",
            layout=layout,
            dataset=dataset,
            query_class="narrow_projection",
            detail=(
                f"observed={type(observed).__name__ if observed else None} "
                f"expected={expected_exc.__name__} post_rollback_ok={post_ok}"
                + (f" post_error={post_detail}" if post_detail else "")
            ),
        )
    return checks
