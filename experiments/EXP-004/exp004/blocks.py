"""Canonical event/block helpers for EXP-004 built on the EXP-002 fixture and codecs."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timedelta, timezone

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from exp002 import codecs, fixture, rowlog

PARQUET_CONFIG = codecs.ParquetConfig(zstd_level=3, row_group_size=65536)
PROMOTED_COLUMNS = (
    "promoted_revenue_usd",
    "promoted_plan",
    "promoted_quantity",
)
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def _us_to_iso(us: int) -> str:
    return (EPOCH + timedelta(microseconds=int(us))).isoformat()


def ts_to_us(value: datetime) -> int:
    if value.tzinfo is None:
        raise ValueError("timestamp must be timezone-aware")
    delta = value.astimezone(timezone.utc) - EPOCH
    return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds


def us_to_iso(us: int) -> str:
    return _us_to_iso(us)


def canonical_sorted(table: pa.Table) -> pa.Table:
    return table.sort_by([("occurred_at", "ascending"), ("event_id", "ascending")])


def _without_all_valid_bitmap(arr: pa.Array) -> pa.Array:
    # Sorting/concat can attach an all-valid validity bitmap where the source had
    # none; EXP-002's chunk hash distinguishes the two, so normalize first.
    if arr.null_count == 0 and arr.buffers() and arr.buffers()[0] is not None:
        return pa.Array.from_buffers(arr.type, len(arr), [None, *arr.buffers()[1:]])
    return arr


def _canonical_validity(arr: pa.Array) -> pa.Buffer:
    valid = ~arr.is_null().to_numpy(zero_copy_only=False)
    return pa.py_buffer(np.packbits(valid, bitorder="little").tobytes())


def _null_sentinel(dtype: pa.DataType) -> pa.Scalar:
    if pa.types.is_boolean(dtype):
        return pa.scalar(False, type=dtype)
    if pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
        return pa.scalar("", type=dtype)
    if pa.types.is_binary(dtype) or pa.types.is_large_binary(dtype):
        return pa.scalar(b"", type=dtype)
    return pa.scalar(0, type=dtype)


def _normalize_null_slots(arr: pa.Array) -> pa.Array:
    """Make null-slot bytes deterministic while preserving the validity bitmap.

    EXP-002's chunk hash includes raw value-buffer bytes for fixed-width/boolean
    arrays; Arrow leaves null slots uninitialized after slicing/sorting, so two
    equal tables can hash differently. Fill nulls with a type sentinel, keep the
    canonical validity bitmap (so null position and null-vs-sentinel remain
    significant), and compact offsets/data for variable-width strings.
    """
    if arr.null_count == 0:
        return _without_all_valid_bitmap(arr)
    validity = _canonical_validity(arr)
    if pa.types.is_fixed_size_binary(arr.type):
        # EXP-002 hashes only drop_null() bytes for this type; canonicalize validity only.
        return pa.Array.from_buffers(
            arr.type, len(arr), [validity, *arr.buffers()[1:]]
        )
    filled = pc.fill_null(arr, _null_sentinel(arr.type))
    return pa.Array.from_buffers(
        arr.type, len(arr), [validity, *filled.buffers()[1:]]
    )


def logical_digest(table: pa.Table) -> str:
    """Validity/null-slot-normalized wrapper around EXP-002's column digest."""
    arrays = []
    names = []
    for field in table.schema:
        col = table.column(field.name)
        if pa.types.is_dictionary(field.type):
            col = col.cast(field.type.value_type)
        if isinstance(col, pa.ChunkedArray):
            col = col.combine_chunks()
        arrays.append(_normalize_null_slots(col))
        names.append(field.name)
    normalized = pa.Table.from_arrays(arrays, names=names)
    return fixture.logical_digest(normalized)


def canonical_digest(table: pa.Table) -> str:
    return logical_digest(canonical_sorted(table))


def union_sorted(tables: list[pa.Table]) -> pa.Table:
    if not tables:
        return pa.Table.from_batches([], schema=fixture.SCHEMA)
    return canonical_sorted(pa.concat_tables(tables))


def row_log_digest(table: pa.Table) -> str:
    hasher = hashlib.sha256()
    for batch in table.to_batches(max_chunksize=65536):
        rows = rowlog.table_to_rows(batch)
        for row in rows:
            hasher.update(rowlog.serialize_row(row))
            hasher.update(b"\n")
    return hasher.hexdigest()


def schema_fingerprint_bytes(schema: pa.Schema = fixture.SCHEMA) -> bytes:
    payload = json.dumps(
        [
            {"name": f.name, "type": str(f.type), "nullable": f.nullable}
            for f in schema
        ],
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(payload).digest()


SCHEMA_FINGERPRINT = schema_fingerprint_bytes()


def encode_block(
    table: pa.Table,
    config: codecs.ParquetConfig = PARQUET_CONFIG,
    schema: pa.Schema | None = None,
) -> dict:
    if table.num_rows == 0:
        raise ValueError("cannot encode an empty block")
    schema = schema or table.schema
    data = codecs.parquet_encode_bytes(table, config, schema=schema)
    sha = codecs.sha256_bytes(data)
    meta = codecs.parquet_metadata(data)
    occurred = table.column("occurred_at").to_pylist()
    window_start_us = ts_to_us(min(occurred))
    window_end_us = ts_to_us(max(occurred)) + 1
    stats = {
        "occurred_at_min": _us_to_iso(window_start_us),
        "occurred_at_max": _us_to_iso(window_end_us - 1),
        "row_groups": meta.num_row_groups,
        "schema_fingerprint": SCHEMA_FINGERPRINT.hex(),
    }
    return {
        "data": data,
        "sha256": sha,
        "row_count": table.num_rows,
        "uncompressed_bytes": table.nbytes,
        "compressed_bytes": len(data),
        "logical_digest": logical_digest(table),
        "window_start_us": window_start_us,
        "window_end_us": window_end_us,
        "window_start_iso": _us_to_iso(window_start_us),
        "window_end_iso": _us_to_iso(window_end_us),
        "stats": stats,
        "row_groups": meta.num_row_groups,
    }


def encode_blocks(
    table: pa.Table,
    rows_per_block: int = 65536,
    config: codecs.ParquetConfig = PARQUET_CONFIG,
    max_rows: int | None = None,
) -> list[dict]:
    if rows_per_block <= 0:
        raise ValueError("rows_per_block must be positive")
    total = table.num_rows if max_rows is None else min(table.num_rows, max_rows)
    out = []
    for offset in range(0, total, rows_per_block):
        piece = table.slice(offset, min(rows_per_block, total - offset))
        out.append(encode_block(piece, config=config, schema=table.schema))
    return out


def decode_block(data: bytes, expected_sha256: str) -> pa.Table:
    return codecs.parquet_decode_bytes(data, expected_sha256=expected_sha256)


def drop_promoted_columns(table: pa.Table) -> pa.Table:
    keep = [name for name in table.schema.names if not name.startswith("promoted_")]
    return table.select(keep)


def late_fixture(
    window_rows: int, late_rows: int, distribution: str = "reference"
) -> tuple[pa.Table, pa.Table]:
    if window_rows <= 0 or late_rows <= 0:
        raise ValueError("window_rows and late_rows must be positive")
    pool = fixture.table(distribution, window_rows + late_rows, batch_size=65536)
    base = pool.slice(0, window_rows)
    late_src = pool.slice(window_rows, late_rows)
    base_occurred = base.column("occurred_at").to_pylist()
    base_min = base_occurred[0]
    base_max = base_occurred[-1]
    span_us = ts_to_us(base_max) - ts_to_us(base_min)
    late_times = [
        base_min + timedelta(microseconds=((i + 1) * span_us) // (late_rows + 1))
        for i in range(late_rows)
    ]
    idx = late_src.schema.get_field_index("occurred_at")
    arrays = [late_src.column(i) for i in range(late_src.num_columns)]
    arrays[idx] = pa.array(late_times, type=late_src.schema.field(idx).type)
    late = pa.Table.from_arrays(arrays, schema=late_src.schema)
    return base, late
