"""Parquet block and single-column-chunk codecs for EXP-003.

Whole blocks are one Parquet file (canonical FMT-002 v1 schema). Column chunks are valid
one-column Parquet files carrying their own footer/schema metadata; external SHA-256 is
computed over each encoded file and verified before decode.
"""

from __future__ import annotations

import hashlib
import hmac
import json
from dataclasses import dataclass, field

import pyarrow as pa
import pyarrow.parquet as pq

from . import fixture
from .errors import ChecksumMismatch, CodecError, CorruptChunk, MissingChunk

WRITER_VERSION = "exp003-pyarrow"


@dataclass(frozen=True)
class ParquetConfig:
    zstd_level: int = 3
    row_group_size: int = 65536
    compression: str = "zstd"
    use_dictionary: bool = True
    write_statistics: bool = True
    write_page_checksum: bool = True
    dictionary_pagesize_limit: int = 1 << 20


@dataclass
class EncodedBlock:
    dataset: str
    block_id: int
    data: bytes
    sha256: str
    row_count: int
    row_groups: int
    metadata: dict[str, str] = field(default_factory=dict)


@dataclass
class ColumnChunk:
    block_id: int
    column_name: str
    column_ordinal: int
    data: bytes
    sha256: str
    row_count: int
    row_groups: int
    metadata: dict[str, str] = field(default_factory=dict)


@dataclass
class ChunkedBlock:
    dataset: str
    block_id: int
    row_count: int
    row_groups: int
    chunks: list[ColumnChunk]
    metadata: dict[str, str] = field(default_factory=dict)


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def verify_checksum(data: bytes, expected_sha256: str) -> None:
    actual = sha256_bytes(data)
    if not hmac.compare_digest(actual, expected_sha256):
        raise ChecksumMismatch(f"checksum mismatch: expected {expected_sha256}, got {actual}")


def _promoted_schema_json() -> str:
    payload = {"version": 1, "columns": fixture.PROMOTED_COLUMNS}
    return json.dumps(payload, sort_keys=True, separators=(",", ":"))


def _base_metadata(
    *,
    dataset: str,
    block_id: int,
    row_count: int,
    row_groups: int,
    uncompressed_bytes: int,
    checksum_scope: str,
    config: ParquetConfig,
    extra: dict[str, str] | None = None,
) -> dict[str, str]:
    meta = {
        "open_engage.format_version": "1",
        "open_engage.writer_version": f"{WRITER_VERSION}-{pa.__version__}",
        "open_engage.schema_fingerprint": fixture.schema_fingerprint(),
        "open_engage.codec": "zstd",
        "open_engage.zstd_level": str(config.zstd_level),
        "open_engage.promoted_schema_version": "1",
        "open_engage.promoted_schema": _promoted_schema_json(),
        "open_engage.dataset": dataset,
        "open_engage.block_id": str(block_id),
        "open_engage.row_count": str(row_count),
        "open_engage.row_groups": str(row_groups),
        "open_engage.uncompressed_bytes": str(uncompressed_bytes),
        "open_engage.checksum_algorithm": "sha256",
        "open_engage.checksum_scope": checksum_scope,
    }
    if extra:
        meta.update(extra)
    return meta


def _encode_parquet(table: pa.Table, config: ParquetConfig) -> bytes:
    sink = pa.BufferOutputStream()
    try:
        pq.write_table(
            table,
            sink,
            compression=config.compression,
            compression_level=config.zstd_level if config.compression.lower() == "zstd" else None,
            use_dictionary=config.use_dictionary,
            write_statistics=config.write_statistics,
            write_page_checksum=config.write_page_checksum,
            dictionary_pagesize_limit=config.dictionary_pagesize_limit,
            row_group_size=config.row_group_size,
            version="2.6",
            data_page_version="1.0",
        )
    except Exception as exc:  # pyarrow raises ArrowException/OSError/ValueError
        raise CodecError(f"parquet encode failed: {exc}") from exc
    return sink.getvalue().to_pybytes()


def _parquet_metadata(meta: dict[str, str]) -> dict[bytes, bytes]:
    return {k.encode("utf-8"): v.encode("utf-8") for k, v in meta.items()}


def _with_metadata(table: pa.Table, meta: dict[str, str]) -> pa.Table:
    merged = dict(table.schema.metadata or {})
    merged.update(_parquet_metadata(meta))
    return table.replace_schema_metadata(merged)


def encode_whole_block(
    table: pa.Table,
    dataset: str,
    block_id: int,
    config: ParquetConfig,
) -> EncodedBlock:
    row_count = table.num_rows
    row_groups = (row_count + config.row_group_size - 1) // config.row_group_size
    meta = _base_metadata(
        dataset=dataset,
        block_id=block_id,
        row_count=row_count,
        row_groups=row_groups,
        uncompressed_bytes=table.nbytes,
        checksum_scope="whole_block",
        config=config,
    )
    data = _encode_parquet(_with_metadata(table, meta), config)
    return EncodedBlock(
        dataset=dataset,
        block_id=block_id,
        data=data,
        sha256=sha256_bytes(data),
        row_count=row_count,
        row_groups=row_groups,
        metadata=meta,
    )


def encode_chunked_block(
    table: pa.Table,
    dataset: str,
    block_id: int,
    config: ParquetConfig,
) -> ChunkedBlock:
    row_count = table.num_rows
    row_groups = (row_count + config.row_group_size - 1) // config.row_group_size
    chunks: list[ColumnChunk] = []
    for ordinal, field in enumerate(fixture.SCHEMA):
        chunk_schema = pa.schema([field])
        column = table.column(field.name)
        if isinstance(column, pa.ChunkedArray):
            column = column.combine_chunks()
            if isinstance(column, pa.ChunkedArray):
                column = pa.concat_arrays([c.combine_chunks() if isinstance(c, pa.ChunkedArray) else c for c in column.chunks])
        meta = _base_metadata(
            dataset=dataset,
            block_id=block_id,
            row_count=row_count,
            row_groups=row_groups,
            uncompressed_bytes=column.nbytes,
            checksum_scope="column_chunk",
            config=config,
            extra={
                "open_engage.column_name": field.name,
                "open_engage.column_ordinal": str(ordinal),
                "open_engage.column_chunk_count": str(len(fixture.SCHEMA)),
            },
        )
        single = pa.Table.from_arrays([column], schema=chunk_schema)
        single = single.replace_schema_metadata(
            {**(single.schema.metadata or {}), **_parquet_metadata(meta)}
        )
        data = _encode_parquet(single, config)
        chunks.append(
            ColumnChunk(
                block_id=block_id,
                column_name=field.name,
                column_ordinal=ordinal,
                data=data,
                sha256=sha256_bytes(data),
                row_count=row_count,
                row_groups=row_groups,
                metadata=meta,
            )
        )
    block_meta = _base_metadata(
        dataset=dataset,
        block_id=block_id,
        row_count=row_count,
        row_groups=row_groups,
        uncompressed_bytes=table.nbytes,
        checksum_scope="chunk_set",
        config=config,
        extra={
            "open_engage.column_chunk_count": str(len(fixture.SCHEMA)),
        },
    )
    return ChunkedBlock(
        dataset=dataset,
        block_id=block_id,
        row_count=row_count,
        row_groups=row_groups,
        chunks=chunks,
        metadata=block_meta,
    )


def parquet_info(data: bytes) -> dict:
    try:
        pf = pq.ParquetFile(pa.BufferReader(data))
        md = pf.metadata
        raw_meta = dict(md.metadata) if md.metadata else {}
        return {
            "num_rows": md.num_rows,
            "num_row_groups": md.num_row_groups,
            "num_columns": md.num_columns,
            "column_names": list(pf.schema_arrow.names),
            "created_by": md.created_by,
            "serialized_size": md.serialized_size,
            "metadata": raw_meta,
        }
    except Exception as exc:
        raise CorruptChunk(f"parquet metadata decode failed: {exc}") from exc


def decode_unverified_parquet(data: bytes, columns: list[str] | None = None) -> pa.Table:
    try:
        return pq.read_table(
            pa.BufferReader(data),
            columns=columns,
            use_threads=False,
            page_checksum_verification=True,
        )
    except ChecksumMismatch:
        raise
    except Exception as exc:
        raise CorruptChunk(f"parquet decode failed: {exc}") from exc


def decode_verified(
    data: bytes,
    expected_sha256: str,
    columns: list[str] | None = None,
) -> pa.Table:
    verify_checksum(data, expected_sha256)
    return decode_unverified_parquet(data, columns=columns)


def assemble_chunks(
    schema: pa.Schema,
    columns: list[str],
    decoded_by_name: dict[str, pa.Table],
) -> pa.Table:
    """Assemble requested columns from decoded single-column chunk tables."""
    arrays = []
    expected_rows: int | None = None
    target_fields = []
    for name in columns:
        if name not in decoded_by_name:
            raise MissingChunk(f"missing column chunk: {name}")
        chunk = decoded_by_name[name]
        if name not in chunk.column_names:
            raise MissingChunk(f"chunk payload does not contain column: {name}")
        if expected_rows is None:
            expected_rows = chunk.num_rows
        elif chunk.num_rows != expected_rows:
            raise CorruptChunk(
                f"chunk row count mismatch for {name}: {chunk.num_rows} != {expected_rows}"
            )
        col = chunk.column(name)
        if isinstance(col, pa.ChunkedArray):
            if col.num_chunks == 1:
                col = col.chunk(0)
            else:
                col = pa.concat_arrays([c for c in col.chunks])
        arrays.append(col)
        target_fields.append(schema.field(name))
    if not arrays:
        return pa.Table.from_batches([], schema=pa.schema(target_fields))
    return pa.Table.from_arrays(arrays, schema=pa.schema(target_fields))
