"""PostgreSQL schema, binary COPY loaders, SQL builders and storage statistics."""

from __future__ import annotations

import re
from pathlib import Path

from . import codec, pgwire
from .errors import CorruptChunk

_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _check_ident(name: str) -> str:
    if not _IDENT.match(name):
        raise ValueError(f"unsafe SQL identifier: {name!r}")
    return name


def _lit(value) -> str:
    return pgwire.sql_literal(value)


DDL = """
CREATE TABLE {schema}.block_manifest (
    block_id text PRIMARY KEY,
    dataset text NOT NULL,
    block_index integer NOT NULL,
    row_count integer NOT NULL,
    whole_sha256 text NOT NULL,
    whole_bytes bigint NOT NULL,
    chunk_count integer NOT NULL,
    chunk_bytes bigint NOT NULL,
    metadata jsonb NOT NULL
);
CREATE TABLE {schema}.event_blocks (
    block_id text PRIMARY KEY,
    dataset text NOT NULL,
    block_index integer NOT NULL,
    row_count integer NOT NULL,
    data bytea NOT NULL,
    sha256 text NOT NULL
);
CREATE TABLE {schema}.chunked_blocks (
    block_id text PRIMARY KEY,
    dataset text NOT NULL,
    block_index integer NOT NULL,
    row_count integer NOT NULL,
    chunk_count integer NOT NULL,
    chunk_bytes bigint NOT NULL
);
CREATE TABLE {schema}.block_chunks (
    block_id text NOT NULL REFERENCES {schema}.chunked_blocks(block_id),
    column_name text NOT NULL,
    column_ordinal integer NOT NULL,
    row_count integer NOT NULL,
    data bytea NOT NULL,
    sha256 text NOT NULL,
    PRIMARY KEY (block_id, column_name)
);
ALTER TABLE {schema}.event_blocks ALTER COLUMN data SET STORAGE EXTERNAL;
ALTER TABLE {schema}.block_chunks ALTER COLUMN data SET STORAGE EXTERNAL;
"""


def create_schema(conn, schema: str) -> None:
    schema = _check_ident(schema)
    conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
    conn.execute(f"CREATE SCHEMA {schema}")
    conn.execute(DDL.format(schema=schema))


def drop_schema(conn, schema: str) -> None:
    schema = _check_ident(schema)
    conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")


def load_manifest_row(conn, schema: str, row: dict) -> None:
    schema = _check_ident(schema)
    rows = [
        (
            row["block_id"],
            row["dataset"],
            int(row["block_index"]),
            int(row["row_count"]),
            row["whole_sha256"],
            int(row["whole_bytes"]),
            int(row["chunk_count"]),
            int(row["chunk_bytes"]),
            row["metadata"],
        )
    ]
    encoders = [
        pgwire.encode_text,
        pgwire.encode_text,
        pgwire.encode_int4,
        pgwire.encode_int4,
        pgwire.encode_text,
        pgwire.encode_int8,
        pgwire.encode_int4,
        pgwire.encode_int8,
        pgwire.encode_jsonb,
    ]
    blob = pgwire.encode_copy_binary(rows, encoders)
    conn.copy_in(
        f"COPY {schema}.block_manifest (block_id, dataset, block_index, row_count, "
        "whole_sha256, whole_bytes, chunk_count, chunk_bytes, metadata) "
        "FROM STDIN (FORMAT binary)",
        blob,
    )


def load_whole_block(
    conn,
    schema: str,
    dataset: str,
    block_index: int,
    block_id: str,
    row_count: int,
    data: bytes,
    sha256: str,
) -> dict:
    schema = _check_ident(schema)
    rows = [
        (block_id, dataset, int(block_index), int(row_count), data, sha256)
    ]
    encoders = [
        pgwire.encode_text,
        pgwire.encode_text,
        pgwire.encode_int4,
        pgwire.encode_int4,
        pgwire.encode_bytea,
        pgwire.encode_text,
    ]
    blob = pgwire.encode_copy_binary(rows, encoders)
    conn.copy_in(
        f"COPY {schema}.event_blocks (block_id, dataset, block_index, row_count, data, sha256) "
        "FROM STDIN (FORMAT binary)",
        blob,
    )
    return {"rows": 1, "bytes": len(data)}


def load_chunked_block(
    conn,
    schema: str,
    dataset: str,
    block_index: int,
    block_id: str,
    row_count: int,
    chunks: list[dict],
) -> dict:
    schema = _check_ident(schema)
    chunk_rows = [
        (
            block_id,
            c["column_name"],
            int(c["column_ordinal"]),
            int(c["row_count"]),
            c["data"],
            c["sha256"],
        )
        for c in chunks
    ]
    encoders = [
        pgwire.encode_text,
        pgwire.encode_text,
        pgwire.encode_int4,
        pgwire.encode_int4,
        pgwire.encode_bytea,
        pgwire.encode_text,
    ]
    chunk_blob = pgwire.encode_copy_binary(chunk_rows, encoders)
    meta_rows = [
        (
            block_id,
            dataset,
            int(block_index),
            int(row_count),
            len(chunks),
            sum(len(c["data"]) for c in chunks),
        )
    ]
    meta_encoders = [
        pgwire.encode_text,
        pgwire.encode_text,
        pgwire.encode_int4,
        pgwire.encode_int4,
        pgwire.encode_int4,
        pgwire.encode_int8,
    ]
    meta_blob = pgwire.encode_copy_binary(meta_rows, meta_encoders)
    conn.copy_in(
        f"COPY {schema}.chunked_blocks (block_id, dataset, block_index, row_count, "
        "chunk_count, chunk_bytes) FROM STDIN (FORMAT binary)",
        meta_blob,
    )
    conn.copy_in(
        f"COPY {schema}.block_chunks (block_id, column_name, column_ordinal, "
        "row_count, data, sha256) FROM STDIN (FORMAT binary)",
        chunk_blob,
    )
    return {
        "blocks": 1,
        "chunks": len(chunks),
        "bytes": sum(len(c["data"]) for c in chunks),
    }


def load_fixture(
    conn,
    schema: str,
    manifest: dict,
    whole_paths: dict[str, Path],
    chunk_paths: dict[str, dict[str, Path]],
) -> dict:
    """Load a full fixture from cached encoded files, verifying hashes before COPY."""
    stats = {
        "manifest_rows": 0,
        "whole_blocks": 0,
        "whole_bytes": 0,
        "chunks": 0,
        "chunk_bytes": 0,
    }
    for dataset, ds in manifest["datasets"].items():
        for block in sorted(ds["blocks"], key=lambda b: b["block_index"]):
            block_id = block["block_id"]
            whole_expected = block["whole"]
            whole_data = Path(whole_paths[block_id]).read_bytes()
            if len(whole_data) != int(whole_expected["bytes"]):
                raise CorruptChunk(f"cached whole block size mismatch for {block_id}")
            codec.verify_checksum(whole_data, whole_expected["sha256"])
            load_manifest_row(
                conn,
                schema,
                {
                    "block_id": block_id,
                    "dataset": dataset,
                    "block_index": block["block_index"],
                    "row_count": block["row_count"],
                    "whole_sha256": whole_expected["sha256"],
                    "whole_bytes": whole_expected["bytes"],
                    "chunk_count": len(block["chunks"]),
                    "chunk_bytes": sum(int(c["bytes"]) for c in block["chunks"]),
                    "metadata": block.get("metadata", {}),
                },
            )
            stats["manifest_rows"] += 1
            result = load_whole_block(
                conn,
                schema,
                dataset,
                block["block_index"],
                block_id,
                block["row_count"],
                whole_data,
                whole_expected["sha256"],
            )
            stats["whole_blocks"] += 1
            stats["whole_bytes"] += result["bytes"]
            chunk_specs = []
            for chunk in block["chunks"]:
                cdata = Path(chunk_paths[block_id][chunk["column_name"]]).read_bytes()
                if len(cdata) != int(chunk["bytes"]):
                    raise ValueError(
                        f"cached chunk size mismatch for {block_id}/{chunk['column_name']}"
                    )
                codec.verify_checksum(cdata, chunk["sha256"])
                chunk_specs.append(
                    {
                        "column_name": chunk["column_name"],
                        "column_ordinal": chunk["column_ordinal"],
                        "row_count": block["row_count"],
                        "sha256": chunk["sha256"],
                        "data": cdata,
                    }
                )
            result = load_chunked_block(
                conn,
                schema,
                dataset,
                block["block_index"],
                block_id,
                block["row_count"],
                chunk_specs,
            )
            stats["chunks"] += result["chunks"]
            stats["chunk_bytes"] += result["bytes"]
    return stats


# -- SQL builders ------------------------------------------------------------


def sql_whole_fetch(schema: str, dataset: str) -> str:
    schema = _check_ident(schema)
    return (
        f"COPY (SELECT block_id, data FROM {schema}.event_blocks "
        f"WHERE dataset = {_lit(dataset)} ORDER BY block_index) "
        "TO STDOUT (FORMAT binary)"
    )


def sql_chunk_fetch(schema: str, dataset: str, columns: list[str]) -> str:
    schema = _check_ident(schema)
    col_list = ", ".join(_lit(c) for c in columns)
    return (
        f"COPY (SELECT c.block_id, c.column_name, c.column_ordinal, c.row_count, c.data "
        f"FROM {schema}.block_chunks c JOIN {schema}.chunked_blocks b "
        "ON b.block_id = c.block_id "
        f"WHERE b.dataset = {_lit(dataset)} AND c.column_name IN ({col_list}) "
        "ORDER BY b.block_index, c.column_ordinal) TO STDOUT (FORMAT binary)"
    )


def sql_whole_select(schema: str, dataset: str) -> str:
    schema = _check_ident(schema)
    return (
        f"SELECT block_id, data FROM {schema}.event_blocks "
        f"WHERE dataset = {_lit(dataset)} ORDER BY block_index"
    )


def sql_chunk_select(schema: str, dataset: str, columns: list[str]) -> str:
    schema = _check_ident(schema)
    col_list = ", ".join(_lit(c) for c in columns)
    return (
        f"SELECT c.block_id, c.column_name, c.column_ordinal, c.row_count, c.data "
        f"FROM {schema}.block_chunks c JOIN {schema}.chunked_blocks b "
        "ON b.block_id = c.block_id "
        f"WHERE b.dataset = {_lit(dataset)} AND c.column_name IN ({col_list}) "
        "ORDER BY b.block_index, c.column_ordinal"
    )


def sql_tamper_whole(schema: str, block_id: str) -> str:
    schema = _check_ident(schema)
    pos = "(octet_length(data) / 2)::int"
    return (
        f"UPDATE {schema}.event_blocks SET data = set_byte(data, {pos}, "
        f"get_byte(data, {pos}) # 1) WHERE block_id = {_lit(block_id)}"
    )


def sql_tamper_chunk(schema: str, block_id: str, column_name: str) -> str:
    schema = _check_ident(schema)
    pos = "(octet_length(data) / 2)::int"
    return (
        f"UPDATE {schema}.block_chunks SET data = set_byte(data, {pos}, "
        f"get_byte(data, {pos}) # 1) "
        f"WHERE block_id = {_lit(block_id)} AND column_name = {_lit(column_name)}"
    )


def sql_delete_chunk(schema: str, block_id: str, column_name: str) -> str:
    schema = _check_ident(schema)
    return (
        f"DELETE FROM {schema}.block_chunks "
        f"WHERE block_id = {_lit(block_id)} AND column_name = {_lit(column_name)}"
    )


# -- storage stats / plans ---------------------------------------------------


def _relation_stats(conn, schema: str, table: str) -> dict:
    schema = _check_ident(schema)
    rel = f"{schema}.{_check_ident(table)}"
    sql = (
        "SELECT c.relname, "
        "pg_total_relation_size(c.oid)::text, "
        "pg_table_size(c.oid)::text, "
        "pg_relation_size(c.oid, 'main')::text, "
        "COALESCE(CASE WHEN c.reltoastrelid <> 0 THEN pg_relation_size(c.reltoastrelid) ELSE 0 END, 0)::text, "
        "pg_indexes_size(c.oid)::text "
        "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        f"WHERE n.nspname = {_lit(schema)} AND c.relname = {_lit(table)}"
    )
    row = conn.execute(sql).rows[0]
    return {
        "relation": row[0],
        "total_bytes": int(row[1]),
        "table_bytes": int(row[2]),
        "heap_bytes": int(row[3]),
        "toast_bytes": int(row[4]),
        "index_bytes": int(row[5]),
    }


def _attstorage(conn, schema: str, table: str, column: str = "data") -> str:
    schema = _check_ident(schema)
    rel = f"{schema}.{_check_ident(table)}"
    value = conn.scalar(
        "SELECT attstorage FROM pg_attribute "
        f"WHERE attrelid = {_lit(rel)}::regclass AND attname = {_lit(column)}"
    )
    return value or ""


def _table_rows(conn, schema: str, table: str) -> int:
    schema = _check_ident(schema)
    return conn.int_scalar(f"SELECT count(*) FROM {schema}.{_check_ident(table)}")


def storage_stats(conn, schema: str) -> dict:
    schema = _check_ident(schema)
    manifest = _relation_stats(conn, schema, "block_manifest")
    whole = _relation_stats(conn, schema, "event_blocks")
    chunked_blocks = _relation_stats(conn, schema, "chunked_blocks")
    chunks = _relation_stats(conn, schema, "block_chunks")
    whole.update(
        {
            "rows": _table_rows(conn, schema, "event_blocks"),
            "attstorage": _attstorage(conn, schema, "event_blocks"),
            "row_width_bytes": (
                whole["total_bytes"] / max(1, _table_rows(conn, schema, "event_blocks"))
            ),
        }
    )
    chunks["rows"] = _table_rows(conn, schema, "block_chunks")
    chunked_blocks["rows"] = _table_rows(conn, schema, "chunked_blocks")
    combined = {}
    for key in ("total_bytes", "table_bytes", "heap_bytes", "toast_bytes", "index_bytes"):
        combined[key] = chunked_blocks[key] + chunks[key]
    combined.update(
        {
            "rows": chunks["rows"],
            "chunked_blocks_rows": chunked_blocks["rows"],
            "attstorage": _attstorage(conn, schema, "block_chunks"),
            "row_width_bytes": chunks["total_bytes"] / max(1, chunks["rows"]),
            "block_chunks": chunks,
            "chunked_blocks": chunked_blocks,
        }
    )
    manifest["rows"] = _table_rows(conn, schema, "block_manifest")
    return {"manifest": manifest, "whole_block": whole, "column_chunks": combined}


def explain(conn, sql: str) -> str:
    result = conn.execute(f"EXPLAIN (ANALYZE, BUFFERS) {sql}")
    return "\n".join(row[0] or "" for row in result.rows)


def explain_queries(conn, schema: str, dataset: str, manifest: dict) -> list[dict]:
    from . import queries

    plans = [
        {
            "layout": "whole_block",
            "query_class": "narrow_projection",
            "sql": sql_whole_select(schema, dataset),
            "plan": explain(conn, sql_whole_select(schema, dataset)),
        },
        {
            "layout": "column_chunks",
            "query_class": "narrow_projection",
            "sql": sql_chunk_select(schema, dataset, queries.NARROW_COLUMNS),
            "plan": explain(conn, sql_chunk_select(schema, dataset, queries.NARROW_COLUMNS)),
        },
    ]
    return plans
