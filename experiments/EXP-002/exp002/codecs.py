"""Parquet+Zstd and Arrow IPC codec helpers for EXP-002.

Experiment-only Python wrappers. Checksums are SHA-256 over the encoded block bytes and
must be verified before decoding in the production contract (ADR-004).
"""

from __future__ import annotations

import hashlib
import hmac
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Iterator

import pyarrow as pa
import pyarrow.parquet as pq

from .errors import ChecksumMismatch, CodecError, CorruptBlock

HASH_CHUNK = 1024 * 1024


@dataclass(frozen=True)
class ParquetConfig:
    zstd_level: int = 3
    row_group_size: int = 65536
    compression: str = "zstd"
    use_dictionary: bool = True
    write_statistics: bool = True
    write_page_checksum: bool = True
    dictionary_pagesize_limit: int = 1 << 20


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: str | Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            chunk = f.read(HASH_CHUNK)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def verify_checksum(data: bytes, expected_sha256: str) -> None:
    actual = sha256_bytes(data)
    if not hmac.compare_digest(actual, expected_sha256):
        raise ChecksumMismatch(f"checksum mismatch: expected {expected_sha256}, got {actual}")


def verify_file_checksum(path: str | Path, expected_sha256: str) -> None:
    actual = sha256_file(path)
    if not hmac.compare_digest(actual, expected_sha256):
        raise ChecksumMismatch(f"checksum mismatch for {path}: expected {expected_sha256}, got {actual}")


def _batches(source, schema: pa.Schema | None) -> Iterator[pa.RecordBatch]:
    if isinstance(source, pa.Table):
        yield from source.to_batches()
    elif isinstance(source, pa.RecordBatch):
        yield source
    else:
        for batch in source:
            if not isinstance(batch, pa.RecordBatch):
                raise CodecError("source must yield pyarrow.RecordBatch objects")
            yield batch


def _schema_for(source, schema: pa.Schema | None) -> pa.Schema:
    if schema is not None:
        return schema
    if isinstance(source, (pa.Table, pa.RecordBatch)):
        return source.schema
    raise CodecError("schema is required for accelerator/generator sources")


# ---------------------------------------------------------------------------
# Parquet + Zstd


def _parquet_writer(sink, schema: pa.Schema, config: ParquetConfig):
    kwargs = dict(
        compression=config.compression,
        use_dictionary=config.use_dictionary,
        write_statistics=config.write_statistics,
        write_page_checksum=config.write_page_checksum,
        dictionary_pagesize_limit=config.dictionary_pagesize_limit,
    )
    if config.compression.lower() == "zstd":
        kwargs["compression_level"] = config.zstd_level
    return pq.ParquetWriter(sink, schema, **kwargs)


def parquet_encode_bytes(source, config: ParquetConfig, schema: pa.Schema | None = None) -> bytes:
    schema = _schema_for(source, schema)
    sink = pa.BufferOutputStream()
    try:
        writer = _parquet_writer(sink, schema, config)
        for batch in _batches(source, schema):
            if batch.schema != schema:
                raise CodecError("batch schema does not match writer schema")
            writer.write_batch(batch, row_group_size=config.row_group_size)
        writer.close()
        return sink.getvalue().to_pybytes()
    except CodecError:
        raise
    except Exception as exc:  # pyarrow raises ArrowException/OSError/ValueError
        raise CodecError(f"parquet encode failed: {exc}") from exc


def parquet_encode_file(
    source,
    config: ParquetConfig,
    path: str | Path,
    schema: pa.Schema | None = None,
    compute_sha: bool = True,
) -> dict:
    schema = _schema_for(source, schema)
    try:
        with pq.ParquetWriter(
            str(path),
            schema,
            compression=config.compression,
            compression_level=config.zstd_level if config.compression.lower() == "zstd" else None,
            use_dictionary=config.use_dictionary,
            write_statistics=config.write_statistics,
            write_page_checksum=config.write_page_checksum,
            dictionary_pagesize_limit=config.dictionary_pagesize_limit,
        ) as writer:
            for batch in _batches(source, schema):
                if batch.schema != schema:
                    raise CodecError("batch schema does not match writer schema")
                writer.write_batch(batch, row_group_size=config.row_group_size)
    except CodecError:
        raise
    except Exception as exc:
        raise CodecError(f"parquet encode failed: {exc}") from exc
    return {
        "size_bytes": Path(path).stat().st_size,
        "sha256": sha256_file(path) if compute_sha else None,
    }


def _row_group_tables(
    source, config: ParquetConfig, schema: pa.Schema
) -> Iterator[pa.Table]:
    """Re-chunk a batch source into row groups of at most config.row_group_size rows."""
    pending: list[pa.RecordBatch] = []
    pending_rows = 0
    target = config.row_group_size
    for batch in _batches(source, schema):
        offset = 0
        while offset < batch.num_rows:
            take = min(target - pending_rows, batch.num_rows - offset)
            piece = batch.slice(offset, take)
            pending.append(piece)
            pending_rows += take
            offset += take
            if pending_rows == target:
                yield pa.Table.from_batches(pending, schema=schema)
                pending = []
                pending_rows = 0
    if pending_rows:
        yield pa.Table.from_batches(pending, schema=schema)


def parquet_encode_blocks(
    source,
    config: ParquetConfig,
    target_uncompressed_bytes: int,
    workdir: str | Path,
    schema: pa.Schema | None = None,
    compute_sha: bool = True,
) -> list[dict]:
    """Write one Parquet file per block, splitting by accumulated row-group Arrow bytes."""
    schema = _schema_for(source, schema)
    workdir = Path(workdir)
    workdir.mkdir(parents=True, exist_ok=True)
    blocks: list[dict] = []
    current: list[pa.Table] = []
    current_rows = 0
    current_uncompressed = 0

    def flush() -> None:
        nonlocal current, current_rows, current_uncompressed
        if not current:
            return
        path = workdir / f"block_{len(blocks):05d}.parquet"
        try:
            with pq.ParquetWriter(
                str(path),
                schema,
                compression=config.compression,
                compression_level=config.zstd_level if config.compression.lower() == "zstd" else None,
                use_dictionary=config.use_dictionary,
                write_statistics=config.write_statistics,
                write_page_checksum=config.write_page_checksum,
                dictionary_pagesize_limit=config.dictionary_pagesize_limit,
            ) as writer:
                for rg_table in current:
                    writer.write_table(rg_table, row_group_size=config.row_group_size)
        except Exception as exc:
            raise CodecError(f"parquet block encode failed: {exc}") from exc
        blocks.append(
            {
                "path": str(path),
                "row_count": current_rows,
                "row_groups": len(current),
                "uncompressed_bytes": current_uncompressed,
                "size_bytes": path.stat().st_size,
                "sha256": sha256_file(path) if compute_sha else None,
            }
        )
        current = []
        current_rows = 0
        current_uncompressed = 0

    for rg_table in _row_group_tables(source, config, schema):
        rg_bytes = rg_table.nbytes
        if current and current_uncompressed + rg_bytes > target_uncompressed_bytes:
            flush()
        current.append(rg_table)
        current_rows += rg_table.num_rows
        current_uncompressed += rg_bytes
        if current_uncompressed >= target_uncompressed_bytes:
            flush()
    flush()
    return blocks


def parquet_read_table(
    source: bytes | bytearray | memoryview | str | Path,
    expected_sha256: str | None = None,
    columns: list[str] | None = None,
    filters=None,
) -> pa.Table:
    if isinstance(source, (bytes, bytearray, memoryview)):
        data = bytes(source)
        if expected_sha256 is not None:
            verify_checksum(data, expected_sha256)
        src = pa.BufferReader(data)
    else:
        path = Path(source)
        if not path.exists():
            raise CorruptBlock(f"parquet file does not exist: {path}")
        if expected_sha256 is not None:
            verify_file_checksum(path, expected_sha256)
        src = str(path)
    try:
        return pq.read_table(
            src,
            columns=columns,
            filters=filters,
            use_threads=False,
            page_checksum_verification=True,
        )
    except ChecksumMismatch:
        raise
    except Exception as exc:
        raise CorruptBlock(f"parquet decode failed: {exc}") from exc


def parquet_decode_bytes(
    data: bytes,
    expected_sha256: str | None = None,
    columns: list[str] | None = None,
    filters=None,
) -> pa.Table:
    return parquet_read_table(
        data, expected_sha256=expected_sha256, columns=columns, filters=filters
    )


def parquet_decode_file(
    path: str | Path,
    expected_sha256: str | None = None,
    columns: list[str] | None = None,
    filters=None,
) -> pa.Table:
    return parquet_read_table(
        path, expected_sha256=expected_sha256, columns=columns, filters=filters
    )


def parquet_iter_batches(
    source: bytes | str | Path,
    expected_sha256: str | None = None,
    batch_size: int = 65536,
    columns: list[str] | None = None,
) -> Iterator[pa.RecordBatch]:
    """Streaming decode for large blocks without materializing the full table."""
    if isinstance(source, (bytes, bytearray, memoryview)):
        data = bytes(source)
        if expected_sha256 is not None:
            verify_checksum(data, expected_sha256)
        src = pa.BufferReader(data)
    else:
        path = Path(source)
        if not path.exists():
            raise CorruptBlock(f"parquet file does not exist: {path}")
        if expected_sha256 is not None:
            verify_file_checksum(path, expected_sha256)
        src = str(path)
    try:
        pf = pq.ParquetFile(src, page_checksum_verification=True)
        for batch in pf.iter_batches(
            batch_size=batch_size, columns=columns, use_threads=False
        ):
            yield batch
    except ChecksumMismatch:
        raise
    except Exception as exc:
        raise CorruptBlock(f"parquet streaming decode failed: {exc}") from exc


def parquet_metadata(source: bytes | str | Path) -> pq.FileMetaData:
    try:
        if isinstance(source, (bytes, bytearray, memoryview)):
            pf = pq.ParquetFile(pa.BufferReader(bytes(source)))
        else:
            path = Path(source)
            if not path.exists():
                raise CorruptBlock(f"parquet file does not exist: {path}")
            pf = pq.ParquetFile(str(path))
        return pf.metadata
    except CorruptBlock:
        raise
    except Exception as exc:
        raise CorruptBlock(f"parquet metadata decode failed: {exc}") from exc


def row_group_statistics(source: bytes | str | Path) -> list[dict]:
    meta = parquet_metadata(source)
    result: list[dict] = []
    for rg_index in range(meta.num_row_groups):
        rg = meta.row_group(rg_index)
        entry: dict[str, dict] = {}
        for col_index in range(rg.num_columns):
            col = rg.column(col_index)
            stats = col.statistics
            name = col.path_in_schema
            if stats is None:
                entry[name] = {"min": None, "max": None, "null_count": None}
            elif stats.has_min_max:
                entry[name] = {
                    "min": stats.min,
                    "max": stats.max,
                    "null_count": stats.null_count,
                }
            else:
                entry[name] = {
                    "min": None,
                    "max": None,
                    "null_count": stats.null_count,
                }
        result.append(entry)
    return result


def prune_row_groups(source: bytes | str | Path, predicates: list[tuple]) -> list[int]:
    """Row groups that cannot be pruned by min/max stats for the given predicates."""
    stats = row_group_statistics(source)
    selected: list[int] = []
    for rg_index, entry in enumerate(stats):
        keep = True
        for name, op, value in predicates:
            col = entry.get(name)
            if col is None:
                raise CodecError(f"unknown column in predicate: {name}")
            lo, hi = col["min"], col["max"]
            if lo is None or hi is None:
                keep = False
                break
            if op == "==":
                ok = lo <= value <= hi
            elif op == ">=":
                ok = hi >= value
            elif op == ">":
                ok = hi > value
            elif op == "<=":
                ok = lo <= value
            elif op == "<":
                ok = lo < value
            else:
                raise CodecError(f"unsupported predicate operator: {op}")
            if not ok:
                keep = False
                break
        if keep:
            selected.append(rg_index)
    return selected


# ---------------------------------------------------------------------------
# Arrow IPC file format


class _CountingSink:
    """Seekable Python sink that counts bytes without storing them."""

    def __init__(self) -> None:
        self.count = 0
        self.pos = 0

    def write(self, data) -> int:
        n = len(data)
        self.count += n
        self.pos += n
        return n

    def tell(self) -> int:
        return self.pos

    def seek(self, offset: int, whence: int = 0) -> int:
        if whence == 0:
            self.pos = offset
        elif whence == 1:
            self.pos += offset
        else:
            raise ValueError("seek from end is not supported by counting sink")
        return self.pos

    def flush(self) -> None:
        pass

    def close(self) -> None:
        pass

    @property
    def closed(self) -> bool:
        return False

    def writable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def readable(self) -> bool:
        return False


def _ipc_options(compression: str, level: int):
    if compression == "none":
        return pa.ipc.IpcWriteOptions(compression=None)
    if compression == "zstd":
        codec = pa.Codec("zstd", compression_level=level)
        return pa.ipc.IpcWriteOptions(compression=codec)
    raise CodecError(f"unsupported IPC compression: {compression}")


def ipc_encode_bytes(
    source,
    compression: str = "none",
    level: int = 3,
    schema: pa.Schema | None = None,
) -> bytes:
    schema = _schema_for(source, schema)
    sink = pa.BufferOutputStream()
    try:
        options = _ipc_options(compression, level)
        writer = pa.ipc.new_file(sink, schema, options=options)
        for batch in _batches(source, schema):
            if batch.schema != schema:
                raise CodecError("batch schema does not match writer schema")
            writer.write_batch(batch)
        writer.close()
        return sink.getvalue().to_pybytes()
    except CodecError:
        raise
    except Exception as exc:
        raise CodecError(f"ipc encode failed: {exc}") from exc


def ipc_encode_file(
    source,
    path: str | Path,
    compression: str = "none",
    level: int = 3,
    schema: pa.Schema | None = None,
    compute_sha: bool = True,
) -> dict:
    schema = _schema_for(source, schema)
    try:
        options = _ipc_options(compression, level)
        with pa.OSFile(str(path), "wb") as sink:
            writer = pa.ipc.new_file(sink, schema, options=options)
            for batch in _batches(source, schema):
                if batch.schema != schema:
                    raise CodecError("batch schema does not match writer schema")
                writer.write_batch(batch)
            writer.close()
    except CodecError:
        raise
    except Exception as exc:
        raise CodecError(f"ipc encode failed: {exc}") from exc
    return {
        "size_bytes": Path(path).stat().st_size,
        "sha256": sha256_file(path) if compute_sha else None,
    }


def ipc_encode_count(
    source,
    compression: str = "none",
    level: int = 3,
    schema: pa.Schema | None = None,
) -> int:
    """Encode IPC to a discarding counting sink and return exact byte length."""
    schema = _schema_for(source, schema)
    sink_obj = _CountingSink()
    try:
        options = _ipc_options(compression, level)
        pyfile = pa.PythonFile(sink_obj, mode="w")
        writer = pa.ipc.new_file(pyfile, schema, options=options)
        for batch in _batches(source, schema):
            if batch.schema != schema:
                raise CodecError("batch schema does not match writer schema")
            writer.write_batch(batch)
        writer.close()
        pyfile.close()
        return sink_obj.count
    except CodecError:
        raise
    except Exception as exc:
        raise CodecError(f"ipc count encode failed: {exc}") from exc


def ipc_decode_bytes(data: bytes, expected_sha256: str | None = None) -> pa.Table:
    if expected_sha256 is not None:
        verify_checksum(data, expected_sha256)
    try:
        reader = pa.ipc.open_file(pa.BufferReader(data))
        return reader.read_all()
    except ChecksumMismatch:
        raise
    except Exception as exc:
        raise CorruptBlock(f"ipc decode failed: {exc}") from exc


def ipc_decode_file(path: str | Path, expected_sha256: str | None = None) -> pa.Table:
    path = Path(path)
    if not path.exists():
        raise CorruptBlock(f"ipc file does not exist: {path}")
    if expected_sha256 is not None:
        verify_file_checksum(path, expected_sha256)
    try:
        with pa.OSFile(str(path), "rb") as source:
            reader = pa.ipc.open_file(source)
            return reader.read_all()
    except ChecksumMismatch:
        raise
    except Exception as exc:
        raise CorruptBlock(f"ipc decode failed: {exc}") from exc
