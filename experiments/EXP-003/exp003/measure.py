"""Single-query fetch/verify/decode measurement over the PostgreSQL wire."""

from __future__ import annotations

import time
from dataclasses import dataclass, field

import pyarrow as pa

from . import codec, fixture, pgwire, queries, store
from .errors import ChecksumMismatch, CorruptChunk, MissingChunk

WHOLE_DECODERS = [pgwire.decode_text, None]
CHUNK_DECODERS = [
    pgwire.decode_text,
    pgwire.decode_text,
    pgwire.decode_int4,
    pgwire.decode_int4,
    None,
]


@dataclass
class QueryOutcome:
    layout: str
    dataset: str
    query_class: str
    phases_ms: dict[str, float] = field(default_factory=dict)
    total_ms: float = 0.0
    bytes_fetched: int = 0
    wire_bytes: int = 0
    checksum_count: int = 0
    blocks_read: int = 0
    chunks_read: int = 0
    decoded_rows: int = 0
    tables: list | None = None
    aggregate: dict | None = None


def _expected_blocks(manifest: dict, dataset: str) -> list[dict]:
    ds = manifest["datasets"][dataset]
    return sorted(ds["blocks"], key=lambda b: b["block_index"])


def _copy_rows(conn, sql: str, decoders: list, t0: int) -> tuple[list[tuple], int, int]:
    blob, wire_bytes = conn.copy_out(sql)
    t1 = time.perf_counter_ns()
    rows = pgwire.parse_copy_binary(blob, decoders)
    t2 = time.perf_counter_ns()
    return rows, wire_bytes, t1, t2


def run_query(
    conn,
    schema: str,
    layout: str,
    dataset: str,
    query_class: str,
    manifest: dict,
) -> QueryOutcome:
    if layout not in ("whole_block", "column_chunks"):
        raise ValueError(f"unknown layout: {layout}")
    columns = queries.columns_for(query_class)
    blocks = _expected_blocks(manifest, dataset)
    expected_ids = [b["block_id"] for b in blocks]
    outcome = QueryOutcome(layout=layout, dataset=dataset, query_class=query_class)

    t0 = time.perf_counter_ns()
    if layout == "whole_block":
        sql = store.sql_whole_fetch(schema, dataset)
        blob, wire_bytes = conn.copy_out(sql)
        t1 = time.perf_counter_ns()
        rows = pgwire.parse_copy_binary(blob, WHOLE_DECODERS)
        t2 = time.perf_counter_ns()
        fetched: dict[str, bytes] = {}
        for block_id, data in rows:
            if block_id in fetched:
                raise CorruptChunk(f"duplicate whole block row: {block_id}")
            fetched[block_id] = data
        missing = [bid for bid in expected_ids if bid not in fetched]
        if missing:
            raise MissingChunk(f"missing whole block(s): {missing}")
        extra = [bid for bid in fetched if bid not in expected_ids]
        if extra:
            raise CorruptChunk(f"unexpected whole block(s): {extra}")
        by_id = {b["block_id"]: b for b in blocks}
        total_bytes = 0
        for bid in expected_ids:
            data = fetched[bid]
            expected = by_id[bid]["whole"]
            if len(data) != int(expected["bytes"]):
                raise CorruptChunk(
                    f"whole block size mismatch for {bid}: {len(data)} != {expected['bytes']}"
                )
            codec.verify_checksum(data, expected["sha256"])
            total_bytes += len(data)
        t3 = time.perf_counter_ns()
        tables = []
        for bid in expected_ids:
            block = by_id[bid]
            table = codec.decode_unverified_parquet(fetched[bid], columns=columns)
            if table.num_rows != int(block["row_count"]):
                raise CorruptChunk(
                    f"decoded row count mismatch for {bid}: {table.num_rows} != {block['row_count']}"
                )
            tables.append(table)
        t4 = time.perf_counter_ns()
        outcome.checksum_count = len(expected_ids)
        outcome.blocks_read = len(expected_ids)
        outcome.chunks_read = 0
        outcome.bytes_fetched = total_bytes
        outcome.wire_bytes = wire_bytes
        outcome.decoded_rows = sum(t.num_rows for t in tables)
    else:
        sql = store.sql_chunk_fetch(schema, dataset, columns)
        blob, wire_bytes = conn.copy_out(sql)
        t1 = time.perf_counter_ns()
        rows = pgwire.parse_copy_binary(blob, CHUNK_DECODERS)
        t2 = time.perf_counter_ns()
        by_block: dict[str, dict[str, bytes]] = {}
        row_count_by_chunk: dict[tuple[str, str], int] = {}
        for block_id, column_name, ordinal, row_count, data in rows:
            if (block_id, column_name) in row_count_by_chunk:
                raise CorruptChunk(f"duplicate chunk row: {block_id}/{column_name}")
            by_block.setdefault(block_id, {})[column_name] = data
            row_count_by_chunk[(block_id, column_name)] = int(row_count)
        missing_blocks = [bid for bid in expected_ids if bid not in by_block]
        if missing_blocks:
            raise MissingChunk(f"missing chunked block(s): {missing_blocks}")
        extra_blocks = [bid for bid in by_block if bid not in expected_ids]
        if extra_blocks:
            raise CorruptChunk(f"unexpected chunked block(s): {extra_blocks}")
        required = set(columns)
        by_id = {b["block_id"]: b for b in blocks}
        total_bytes = 0
        for bid in expected_ids:
            block = by_id[bid]
            fetched_cols = by_block[bid]
            missing_cols = sorted(required - set(fetched_cols))
            if missing_cols:
                raise MissingChunk(f"missing chunk(s) for {bid}: {missing_cols}")
            extra_cols = sorted(set(fetched_cols) - required)
            if extra_cols:
                raise CorruptChunk(f"unexpected fetched chunk(s) for {bid}: {extra_cols}")
            chunk_specs = {c["column_name"]: c for c in block["chunks"]}
            for col in columns:
                spec = chunk_specs.get(col)
                if spec is None:
                    raise CorruptChunk(f"manifest missing chunk spec: {bid}/{col}")
                data = fetched_cols[col]
                if len(data) != int(spec["bytes"]):
                    raise CorruptChunk(
                        f"chunk size mismatch for {bid}/{col}: {len(data)} != {spec['bytes']}"
                    )
                if row_count_by_chunk[(bid, col)] != int(block["row_count"]):
                    raise CorruptChunk(f"chunk row_count mismatch for {bid}/{col}")
                codec.verify_checksum(data, spec["sha256"])
                total_bytes += len(data)
        t3 = time.perf_counter_ns()
        tables = []
        for bid in expected_ids:
            block = by_id[bid]
            decoded_by_name = {}
            for col in columns:
                chunk_table = codec.decode_unverified_parquet(by_block[bid][col])
                if chunk_table.column_names != [col]:
                    raise CorruptChunk(
                        f"chunk payload column mismatch for {bid}/{col}: {chunk_table.column_names}"
                    )
                if chunk_table.num_rows != int(block["row_count"]):
                    raise CorruptChunk(f"decoded chunk row count mismatch for {bid}/{col}")
                decoded_by_name[col] = chunk_table
            table = codec.assemble_chunks(fixture.SCHEMA, columns, decoded_by_name)
            tables.append(table)
        t4 = time.perf_counter_ns()
        outcome.checksum_count = len(rows)
        outcome.blocks_read = len(expected_ids)
        outcome.chunks_read = len(rows)
        outcome.bytes_fetched = total_bytes
        outcome.wire_bytes = wire_bytes
        outcome.decoded_rows = sum(t.num_rows for t in tables)

    combined = None
    if query_class == "narrow_filtered_aggregate":
        combined = tables[0] if len(tables) == 1 else pa.concat_tables(tables)
        spec = manifest["datasets"][dataset]["filter_spec"]
        outcome.aggregate = queries.compute_aggregate(combined, spec)
        outcome.tables = None
        t4 = time.perf_counter_ns()
    else:
        outcome.tables = tables
    outcome.phases_ms = {
        "transport_ms": (t1 - t0) / 1e6,
        "parse_ms": (t2 - t1) / 1e6,
        "checksum_ms": (t3 - t2) / 1e6,
        "decode_ms": (t4 - t3) / 1e6,
    }
    outcome.total_ms = (t4 - t0) / 1e6
    return outcome
