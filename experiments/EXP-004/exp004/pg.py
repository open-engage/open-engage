"""Disposable PostgreSQL 18 driver for EXP-004.

Uses ``bench/postgres18/psql.sh`` (docker exec into a labeled disposable container) and a
fresh database per run. Never targets an existing/production database.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import os
import re
import subprocess
import time
import uuid
from pathlib import Path

from exp002 import fixture, rowlog
from exp002.errors import CodecError

from . import blocks as blockmod
from . import model, wal

REPO_ROOT = Path(__file__).resolve().parents[3]
PSQL_HELPER = REPO_ROOT / "bench" / "postgres18" / "psql.sh"
_DEFAULT_URL = "postgres://openengage:oe_test_pass@127.0.0.1:{port}/{db}"
_NAME_RE = re.compile(r"^[a-z0-9_]{1,50}$")

ROW_LOG_DDL = """
CREATE TABLE {schema}.row_log (
    occurred_at timestamptz NOT NULL,
    event_id    uuid        NOT NULL,
    user_id     text        NOT NULL
                              CHECK (char_length(user_id) BETWEEN 1 AND 128 AND user_id !~ '\\s'),
    type        text        NOT NULL
                              CHECK (char_length(type) BETWEEN 1 AND 100 AND type ~ '^[a-z][a-z0-9_]*$'),
    received_at timestamptz NOT NULL,
    properties  jsonb       NOT NULL
                              CHECK (jsonb_typeof(properties) = 'object' AND pg_column_size(properties) <= 32768),
    message_id  text        CHECK (message_id IS NULL OR char_length(message_id) <= 100),
    anonymous_id text       CHECK (anonymous_id IS NULL OR char_length(anonymous_id) <= 255),
    source      text        NOT NULL
                              CHECK (source IN ('http', 'batch', 'sdk', 'import')),
    PRIMARY KEY (occurred_at, event_id)
) WITH (fillfactor = 100,
        autovacuum_vacuum_scale_factor = 0.05,
        autovacuum_vacuum_threshold = 1000,
        autovacuum_analyze_scale_factor = 0.05);
CREATE INDEX row_log_user_occurred_idx
    ON {schema}.row_log (user_id, occurred_at DESC);
CREATE INDEX row_log_type_user_occurred_idx
    ON {schema}.row_log (type, user_id, occurred_at DESC);
"""

BLOCK_DDL = """
CREATE TABLE {schema}.event_blocks (
    block_id            uuid PRIMARY KEY DEFAULT uuidv7(),
    format_version      smallint NOT NULL DEFAULT 1,
    writer_version      text NOT NULL,
    schema_fingerprint  bytea NOT NULL CHECK (octet_length(schema_fingerprint) = 32),
    promoted_version    integer NOT NULL DEFAULT 0,
    level               smallint NOT NULL DEFAULT 0 CHECK (level >= 0),
    window_start        timestamptz NOT NULL,
    window_end          timestamptz NOT NULL CHECK (window_end > window_start),
    row_count           bigint NOT NULL CHECK (row_count > 0),
    uncompressed_bytes  bigint NOT NULL CHECK (uncompressed_bytes >= 0),
    compressed_bytes    bigint NOT NULL CHECK (compressed_bytes >= 0),
    codec               text NOT NULL,
    checksum_sha256     bytea NOT NULL CHECK (octet_length(checksum_sha256) = 32),
    stats               jsonb NOT NULL DEFAULT '{{}}'::jsonb,
    generation          integer NOT NULL DEFAULT 1 CHECK (generation >= 1),
    state               text NOT NULL DEFAULT 'building'
                        CHECK (state IN ('building','ready','retiring','deleted')),
    superseded_by       uuid REFERENCES {schema}.event_blocks(block_id),
    data                bytea NOT NULL CHECK (octet_length(data) <= 268435456),
    created_at          timestamptz NOT NULL DEFAULT now(),
    ready_at            timestamptz
);
ALTER TABLE {schema}.event_blocks ALTER COLUMN data SET STORAGE {storage};
CREATE TABLE {schema}.block_manifest (
    manifest_id    bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    scope          text NOT NULL,
    epoch          bigint NOT NULL,
    window_start   timestamptz NOT NULL,
    window_end     timestamptz NOT NULL,
    visible_blocks uuid[] NOT NULL,
    cutoff         timestamptz NOT NULL,
    notes          jsonb NOT NULL DEFAULT '{{}}'::jsonb,
    created_at     timestamptz NOT NULL DEFAULT now(),
    UNIQUE (scope, epoch)
);
"""


class Pg:
    def __init__(self, container: str, port: str | int):
        self.container = container
        self.port = str(port)
        self.env = dict(
            os.environ,
            OPENENGAGE_PG18_CONTAINER=container,
            OPENENGAGE_PG18_PORT=self.port,
        )

    def _url(self, db: str) -> str:
        return _DEFAULT_URL.format(port=self.port, db=db)

    def _args(self, db: str, extra: list[str]) -> list[str]:
        return [str(PSQL_HELPER), self._url(db), "-X", "-q", "-v", "ON_ERROR_STOP=1", *extra]

    def available(self) -> bool:
        try:
            rows = self.query_rows("postgres", "SELECT 1;")
            return rows == [["1"]]
        except Exception:
            return False

    def server_version(self) -> str:
        rows = self.query_rows("postgres", "SELECT version();")
        return rows[0][0] if rows else "unavailable"

    def query_rows(self, db: str, sql: str, timeout: int = 900) -> list[list[str]]:
        proc = subprocess.run(
            self._args(db, ["-t", "-A", "-F", "|", "-c", sql]),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=self.env,
            timeout=timeout,
            check=False,
        )
        if proc.returncode != 0:
            raise CodecError(
                f"psql query failed (rc={proc.returncode}): "
                f"{proc.stderr.decode('utf-8', 'replace')[:2000]}"
            )
        return wal.parse_pipe_rows(proc.stdout.decode("utf-8"))

    def query_one(self, db: str, sql: str, timeout: int = 900) -> list[str]:
        rows = self.query_rows(db, sql, timeout=timeout)
        if len(rows) != 1:
            raise CodecError(f"expected one row, got {len(rows)}: {sql[:200]}")
        return rows[0]

    def exec_sql(self, db: str, sql: str, timeout: int = 900) -> str:
        proc = subprocess.run(
            self._args(db, ["-c", sql]),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=self.env,
            timeout=timeout,
            check=False,
        )
        if proc.returncode != 0:
            raise CodecError(
                f"psql exec failed (rc={proc.returncode}): "
                f"{proc.stderr.decode('utf-8', 'replace')[:2000]}"
            )
        return proc.stdout.decode("utf-8")

    def _script_rows(self, db: str, script: str, timeout: int = 1800) -> tuple[list[list[str]], float]:
        start = time.perf_counter()
        proc = subprocess.run(
            self._args(db, ["-t", "-A", "-F", "|", "-f", "-"]),
            input=script.encode("utf-8"),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=self.env,
            timeout=timeout,
            check=False,
        )
        wall = time.perf_counter() - start
        if proc.returncode != 0:
            raise CodecError(
                f"psql script failed (rc={proc.returncode}): "
                f"{proc.stderr.decode('utf-8', 'replace')[:2000]}"
            )
        return wal.parse_pipe_rows(proc.stdout.decode("utf-8")), wall

    def create_database(self, name: str) -> None:
        if not _NAME_RE.match(name):
            raise ValueError(f"invalid database name: {name!r}")
        self._drop_quiet(name)
        self.exec_sql("postgres", f"CREATE DATABASE {name};")

    def drop_database(self, name: str) -> None:
        if not _NAME_RE.match(name):
            raise ValueError(f"invalid database name: {name!r}")
        self.exec_sql("postgres", f"DROP DATABASE IF EXISTS {name} WITH (FORCE);")

    def _drop_quiet(self, name: str) -> None:
        try:
            self.drop_database(name)
        except Exception:
            pass

    def create_schema(
        self,
        db: str,
        schema: str,
        *,
        row_log: bool = True,
        blocks: bool = True,
        block_storage: str = "EXTERNAL",
    ) -> None:
        if not _NAME_RE.match(schema):
            raise ValueError(f"invalid schema name: {schema!r}")
        if block_storage not in ("EXTERNAL", "EXTENDED"):
            raise ValueError(f"unsupported block storage: {block_storage!r}")
        sql = [f"CREATE SCHEMA {schema};"]
        if row_log:
            sql.append(ROW_LOG_DDL.format(schema=schema))
        if blocks:
            sql.append(BLOCK_DDL.format(schema=schema, storage=block_storage))
        self.exec_sql(db, "\n".join(sql))

    def checkpoint(self, db: str) -> None:
        self.exec_sql(db, "CHECKPOINT;")

    def snapshot(self, db: str) -> wal.WalSnapshot:
        row = self.query_one(
            db,
            """
SELECT pg_current_wal_lsn()::text,
       (SELECT wal_bytes FROM pg_stat_wal),
       (SELECT wal_records FROM pg_stat_wal),
       (SELECT wal_fpi FROM pg_stat_wal),
       (SELECT num_timed FROM pg_stat_checkpointer),
       (SELECT num_requested FROM pg_stat_checkpointer),
       pg_database_size(current_database());
""",
        )
        return wal.WalSnapshot(
            lsn=row[0],
            wal_bytes=int(row[1]),
            wal_records=int(row[2]),
            wal_fpi=int(row[3]),
            checkpoint_timed=int(row[4]),
            checkpoint_requested=int(row[5]),
            db_size_bytes=int(row[6]),
        )

    def settings(self, db: str) -> dict:
        names = [
            "fsync",
            "synchronous_commit",
            "full_page_writes",
            "wal_compression",
            "wal_level",
            "shared_buffers",
            "work_mem",
            "maintenance_work_mem",
            "max_connections",
            "max_wal_size",
            "min_wal_size",
            "checkpoint_timeout",
            "autovacuum",
            "autovacuum_max_workers",
        ]
        quoted = ",".join("'" + n + "'" for n in names)
        rows = self.query_rows(
            db, f"SELECT name, setting FROM pg_settings WHERE name = ANY(ARRAY[{quoted}]) ORDER BY name;"
        )
        out = {name: value for name, value in rows}
        out["version"] = self.server_version()
        return out

    def _has_rel(self, db: str, schema: str, table: str) -> bool:
        rows = self.query_rows(db, f"SELECT to_regclass('{schema}.{table}') IS NOT NULL;")
        return rows and rows[0][0] == "t"

    def _table_sizes(self, db: str, schema: str, table: str) -> dict:
        row = self.query_one(
            db,
            f"""
SELECT pg_total_relation_size(c.oid),
       pg_table_size(c.oid),
       pg_relation_size(c.oid),
       pg_indexes_size(c.oid),
       COALESCE((SELECT pg_relation_size(c.reltoastrelid) FROM pg_class t WHERE t.oid = c.oid AND c.reltoastrelid <> 0), 0)
FROM pg_class c WHERE c.oid = to_regclass('{schema}.{table}');
""",
        )
        return {
            "total_bytes": int(row[0]),
            "table_bytes": int(row[1]),
            "heap_bytes": int(row[2]),
            "index_bytes": int(row[3]),
            "toast_bytes": int(row[4]),
        }

    def relation_sizes(self, db: str, schema: str) -> dict:
        result: dict = {
            "db_size_bytes": int(self.query_one(db, "SELECT pg_database_size(current_database());")[0])
        }
        for table in ("row_log", "event_blocks", "block_manifest"):
            if self._has_rel(db, schema, table):
                result[table] = self._table_sizes(db, schema, table)
            else:
                result[table] = None
        if result["event_blocks"] is not None:
            row = self.query_one(
                db,
                f"""
SELECT COALESCE(sum(octet_length(data)), 0), count(*), COALESCE(sum(row_count), 0),
       COALESCE(sum(uncompressed_bytes), 0), COALESCE(sum(compressed_bytes), 0)
FROM {schema}.event_blocks;
""",
            )
            result["block_data_bytes"] = int(row[0])
            result["block_row_count"] = int(row[1])
            result["block_uncompressed_bytes"] = int(row[2])
            result["block_compressed_bytes"] = int(row[3])
            result["block_embedded_compressed_bytes"] = int(row[4])
            state_rows = self.query_rows(
                db, f"SELECT state, count(*) FROM {schema}.event_blocks GROUP BY state ORDER BY state;"
            )
            result["block_states"] = {name: int(count) for name, count in state_rows}
        if result["block_manifest"] is not None:
            result["manifest_rows"] = int(
                self.query_one(db, f"SELECT count(*) FROM {schema}.block_manifest;")[0]
            )
        return result

    # -- row log -----------------------------------------------------------

    def ingest_row_log(
        self,
        db: str,
        schema: str,
        source,
        *,
        batch_rows: int = 250,
        session_setup: str = "",
        timeout: int = 1800,
    ) -> dict:
        if batch_rows <= 0:
            raise ValueError("batch_rows must be positive")
        if isinstance(source, list):
            batches = list(source)
        elif hasattr(source, "to_batches"):
            batches = source.to_batches(max_chunksize=65536)
        else:
            batches = list(source)
        table_name = f"{schema}.row_log"
        header = (
            f"COPY {table_name} ({','.join(rowlog.ROW_COLUMNS)}) FROM STDIN WITH (FORMAT csv);\n"
        ).encode("utf-8")
        cmd = [
            str(PSQL_HELPER),
            self._url(db),
            "-X",
            "-q",
            "-v",
            "ON_ERROR_STOP=1",
        ]
        proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            env=self.env,
        )
        csv_ns = 0
        convert_ns = 0
        commits = 0
        rows_ingested = 0
        start = time.perf_counter()

        def emit_chunk(chunk: list[dict]) -> None:
            nonlocal csv_ns, commits, rows_ingested
            e0 = time.perf_counter_ns()
            buf = io.StringIO()
            writer = csv.writer(buf, lineterminator="\n")
            for row in chunk:
                writer.writerow([row[col] for col in rowlog.ROW_COLUMNS])
            payload = buf.getvalue().encode("utf-8")
            csv_ns += time.perf_counter_ns() - e0
            commits += 1
            rows_ingested += len(chunk)
            try:
                proc.stdin.write(b"BEGIN;\n" + header + payload + b"\\.\nCOMMIT;\n")
            except BrokenPipeError as exc:
                raise CodecError("psql closed stdin during row-log ingest") from exc

        try:
            assert proc.stdin is not None
            if session_setup:
                proc.stdin.write((session_setup.rstrip() + "\n").encode("utf-8"))
            carry: list[dict] = []
            for batch in batches:
                c0 = time.perf_counter_ns()
                rows = rowlog.table_to_rows(batch)
                convert_ns += time.perf_counter_ns() - c0
                if carry:
                    need = batch_rows - len(carry)
                    if len(rows) < need:
                        carry.extend(rows)
                        continue
                    emit_chunk(carry + rows[:need])
                    rows = rows[need:]
                    carry = []
                full = len(rows) // batch_rows
                for j in range(full):
                    emit_chunk(rows[j * batch_rows : (j + 1) * batch_rows])
                rem = rows[full * batch_rows :]
                if rem:
                    carry = rem
            if carry:
                emit_chunk(carry)
            proc.stdin.close()
            stderr = proc.stderr.read() if proc.stderr else b""
            if proc.stderr:
                proc.stderr.close()
            rc = proc.wait(timeout=timeout)
        except Exception:
            proc.kill()
            proc.wait()
            raise
        wall = time.perf_counter() - start
        if rc != 0:
            raise CodecError(
                f"row-log ingest failed (rc={rc}): {stderr.decode('utf-8', 'replace')[:2000]}"
            )
        return {
            "wall_s": wall,
            "csv_encode_s": csv_ns / 1e9,
            "row_convert_s": convert_ns / 1e9,
            "commits": commits,
            "rows_ingested": rows_ingested,
            "batch_rows": batch_rows,
        }

    def verify_row_log(self, db: str, schema: str, timeout: int = 1800) -> dict:
        sql = (
            f"COPY (SELECT {','.join(rowlog.ROW_COLUMNS)} FROM {schema}.row_log "
            f"ORDER BY occurred_at, event_id) TO STDOUT WITH (FORMAT csv);"
        )
        cmd = self._args(db, ["-c", sql])
        start = time.perf_counter()
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=self.env,
        )
        assert proc.stdout is not None
        hasher = hashlib.sha256()
        row_count = 0
        text_stream = io.TextIOWrapper(proc.stdout, encoding="utf-8", newline="")
        reader = csv.reader(text_stream)
        try:
            for values in reader:
                if not values:
                    continue
                if len(values) != len(rowlog.ROW_COLUMNS):
                    raise CodecError(f"unexpected COPY column count: {len(values)}")
                row = {}
                for key, value in zip(rowlog.ROW_COLUMNS, values):
                    if key in ("message_id", "anonymous_id") and value == "":
                        row[key] = None
                    elif key in ("occurred_at", "received_at"):
                        row[key] = rowlog._pg_ts_to_iso(value)
                    elif key == "properties":
                        row[key] = fixture.canonical_json_bytes(json.loads(value)).decode("utf-8")
                    else:
                        row[key] = value
                hasher.update(rowlog.serialize_row(row))
                hasher.update(b"\n")
                row_count += 1
        finally:
            text_stream.close()
        stderr = proc.stderr.read() if proc.stderr else b""
        if proc.stderr:
            proc.stderr.close()
        rc = proc.wait(timeout=timeout)
        wall = time.perf_counter() - start
        if rc != 0:
            raise CodecError(
                f"row-log verify failed (rc={rc}): {stderr.decode('utf-8', 'replace')[:2000]}"
            )
        return {"row_count": row_count, "digest": hasher.hexdigest(), "wall_s": wall}

    # -- block protocol ----------------------------------------------------

    def insert_building_blocks(
        self,
        db: str,
        schema: str,
        encoded_blocks: list[dict],
        *,
        level: int = 0,
        generation: int = 1,
        block_ids: list[str] | None = None,
        writer_version: str = "exp004-harness",
        timeout: int = 1800,
    ) -> list[str]:
        if not encoded_blocks:
            raise ValueError("encoded_blocks is empty")
        if block_ids is None:
            block_ids = [
                str(
                    uuid.uuid5(
                        uuid.NAMESPACE_URL,
                        f"exp004:{schema}:{b['sha256']}:{idx}:{level}:{generation}",
                    )
                )
                for idx, b in enumerate(encoded_blocks)
            ]
        if len(block_ids) != len(encoded_blocks):
            raise ValueError("block_ids length mismatch")
        table = f"{schema}.event_blocks"
        copy_header = (
            "COPY "
            + table
            + " (block_id, format_version, writer_version, schema_fingerprint, promoted_version, "
            "level, window_start, window_end, row_count, uncompressed_bytes, compressed_bytes, "
            "codec, checksum_sha256, stats, generation, state, data) FROM STDIN WITH (FORMAT csv);\n"
        )
        cmd = [str(PSQL_HELPER), self._url(db), "-X", "-q", "-v", "ON_ERROR_STOP=1"]
        proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            env=self.env,
        )
        try:
            assert proc.stdin is not None
            for block_id, block in zip(block_ids, encoded_blocks):
                stats_json = json.dumps(block.get("stats", {}), sort_keys=True, separators=(",", ":"))
                buf = io.StringIO()
                writer = csv.writer(buf, lineterminator="\n")
                writer.writerow(
                    [
                        block_id,
                        1,
                        writer_version,
                        "\\x" + blockmod.SCHEMA_FINGERPRINT.hex(),
                        0,
                        level,
                        block["window_start_iso"],
                        block["window_end_iso"],
                        block["row_count"],
                        block["uncompressed_bytes"],
                        block["compressed_bytes"],
                        "parquet-zstd3",
                        "\\x" + block["sha256"],
                        stats_json,
                        generation,
                        "building",
                        "\\x" + block["data"].hex(),
                    ]
                )
                payload = buf.getvalue().encode("utf-8")
                try:
                    proc.stdin.write(
                        b"BEGIN;\n" + copy_header.encode("utf-8") + payload + b"\\.\nCOMMIT;\n"
                    )
                except BrokenPipeError as exc:
                    raise CodecError("psql closed stdin during block insert") from exc
            proc.stdin.close()
            stderr = proc.stderr.read() if proc.stderr else b""
            if proc.stderr:
                proc.stderr.close()
            rc = proc.wait(timeout=timeout)
        except Exception:
            proc.kill()
            proc.wait()
            raise
        if rc != 0:
            raise CodecError(
                f"block insert failed (rc={rc}): {stderr.decode('utf-8', 'replace')[:2000]}"
            )
        return block_ids

    def verify_block_checksums(self, db: str, schema: str) -> dict:
        rows = self.query_rows(
            db,
            f"""
SELECT block_id::text, state, encode(sha256(data), 'hex'), encode(checksum_sha256, 'hex'),
       octet_length(data), row_count, uncompressed_bytes, compressed_bytes
FROM {schema}.event_blocks ORDER BY block_id;
""",
        )
        blocks = []
        mismatched = []
        for row in rows:
            entry = {
                "block_id": row[0],
                "state": row[1],
                "actual_sha256": row[2],
                "expected_sha256": row[3],
                "data_bytes": int(row[4]),
                "row_count": int(row[5]),
                "uncompressed_bytes": int(row[6]),
                "compressed_bytes": int(row[7]),
                "match": row[2] == row[3],
            }
            if not entry["match"]:
                mismatched.append(entry["block_id"])
            blocks.append(entry)
        return {
            "blocks": blocks,
            "all_match": len(mismatched) == 0,
            "mismatched": mismatched,
        }

    def commit_manifest(
        self,
        db: str,
        schema: str,
        *,
        visible_block_ids: list[str],
        window_start_iso: str,
        window_end_iso: str,
        cutoff_iso: str,
        supersede_ids: list[str] | None = None,
        superseded_by_id: str | None = None,
        scope: str = "dataset",
    ) -> int:
        if not visible_block_ids:
            raise ValueError("visible_block_ids is empty")
        for bid in visible_block_ids:
            uuid.UUID(bid)
        supersede_ids = list(supersede_ids or [])
        if supersede_ids and not superseded_by_id:
            raise ValueError("superseded_by_id required when superseding blocks")
        epoch = int(
            self.query_one(
                db, f"SELECT COALESCE(max(epoch), 0) FROM {schema}.block_manifest;"
            )[0]
        ) + 1
        array_visible = ",".join(f"'{bid}'::uuid" for bid in visible_block_ids)
        array_old = ",".join(f"'{bid}'::uuid" for bid in supersede_ids)
        statements = ["BEGIN;"]
        statements.append(
            f"SELECT pg_advisory_xact_lock(hashtextextended('events.window:{window_start_iso}', 0));"
        )
        if supersede_ids:
            statements.append(
                f"UPDATE {schema}.event_blocks SET state='retiring', "
                f"superseded_by='{superseded_by_id}'::uuid "
                f"WHERE block_id = ANY(ARRAY[{array_old}]::uuid[]) AND state='ready';"
            )
        statements.append(
            f"UPDATE {schema}.event_blocks SET state='ready', ready_at=now() "
            f"WHERE block_id = ANY(ARRAY[{array_visible}]::uuid[]) AND state='building';"
        )
        statements.append(
            f"INSERT INTO {schema}.block_manifest "
            f"(scope, epoch, window_start, window_end, visible_blocks, cutoff, notes) VALUES "
            f"('{scope}', {epoch}, '{window_start_iso}'::timestamptz, "
            f"'{window_end_iso}'::timestamptz, ARRAY[{array_visible}]::uuid[], "
            f"'{cutoff_iso}'::timestamptz, '{{}}'::jsonb);"
        )
        statements.append("COMMIT;")
        self.exec_sql(db, "\n".join(statements))

        states = self.query_rows(
            db,
            f"SELECT block_id::text, state FROM {schema}.event_blocks "
            f"WHERE block_id = ANY(ARRAY[{array_visible}]::uuid[]);",
        )
        state_map = {bid: state for bid, state in states}
        if set(state_map) != set(visible_block_ids) or any(
            s != "ready" for s in state_map.values()
        ):
            raise model.ProtocolError(f"manifest commit did not ready visible blocks: {state_map}")
        if supersede_ids:
            old_states = self.query_rows(
                db,
                f"SELECT block_id::text, state FROM {schema}.event_blocks "
                f"WHERE block_id = ANY(ARRAY[{array_old}]::uuid[]);",
            )
            if any(s != "retiring" for _, s in old_states):
                raise model.ProtocolError(f"old blocks not retiring after manifest commit: {old_states}")
        latest = int(
            self.query_one(
                db, f"SELECT max(epoch) FROM {schema}.block_manifest WHERE scope='{scope}';"
            )[0]
        )
        if latest != epoch:
            raise model.ProtocolError(f"manifest epoch mismatch: {latest} != {epoch}")
        return epoch

    def latest_manifest(self, db: str, schema: str) -> dict | None:
        rows = self.query_rows(
            db,
            f"""
SELECT epoch, array_to_string(visible_blocks, ','), cutoff::text
FROM {schema}.block_manifest
ORDER BY epoch DESC LIMIT 1;
""",
        )
        if not rows:
            return None
        row = rows[0]
        refs = [x for x in row[1].split(",") if x]
        return {"epoch": int(row[0]), "visible_blocks": refs, "cutoff": row[2]}

    def fetch_blocks(
        self,
        db: str,
        schema: str,
        block_ids: list[str],
        *,
        with_data: bool = False,
    ) -> list[dict]:
        out = []
        for bid in block_ids:
            if with_data:
                rows = self.query_rows(
                    db,
                    f"""
SELECT block_id::text, state, level, generation, row_count, uncompressed_bytes,
       compressed_bytes, encode(checksum_sha256, 'hex'), window_start::text, window_end::text,
       encode(data, 'hex')
FROM {schema}.event_blocks WHERE block_id = '{bid}'::uuid;
""",
                )
            else:
                rows = self.query_rows(
                    db,
                    f"""
SELECT block_id::text, state, level, generation, row_count, uncompressed_bytes,
       compressed_bytes, encode(checksum_sha256, 'hex'), window_start::text, window_end::text
FROM {schema}.event_blocks WHERE block_id = '{bid}'::uuid;
""",
                )
            if not rows:
                raise model.ProtocolError(f"missing block {bid}")
            row = rows[0]
            entry = {
                "block_id": row[0],
                "state": row[1],
                "level": int(row[2]),
                "generation": int(row[3]),
                "row_count": int(row[4]),
                "uncompressed_bytes": int(row[5]),
                "compressed_bytes": int(row[6]),
                "checksum_sha256_hex": row[7],
                "window_start": row[8],
                "window_end": row[9],
            }
            if with_data:
                entry["data"] = bytes.fromhex(row[10])
            out.append(entry)
        return out

    def fetch_visible_blocks(
        self, db: str, schema: str, *, with_data: bool = False
    ) -> list[dict]:
        manifest = self.latest_manifest(db, schema)
        if manifest is None:
            return []
        fetched = self.fetch_blocks(
            db, schema, manifest["visible_blocks"], with_data=with_data
        )
        for block in fetched:
            if block["state"] != "ready":
                raise model.ProtocolError(
                    f"manifest references block {block['block_id']} in state {block['state']}"
                )
        return fetched

    def delete_row_log_after_manifest(
        self, db: str, schema: str, *, batch_rows: int = 50000
    ) -> dict:
        if batch_rows <= 0:
            raise ValueError("batch_rows must be positive")
        manifest = self.latest_manifest(db, schema)
        if manifest is None:
            raise model.ProtocolError("refusing source cleanup: manifest not committed")
        visible = self.fetch_visible_blocks(db, schema, with_data=False)
        if not visible:
            raise model.ProtocolError("refusing source cleanup: no ready visible blocks")
        model.assert_cleanup_allowed([b["state"] for b in visible], manifest_committed=True)
        row_count = int(
            self.query_one(db, f"SELECT count(*) FROM {schema}.row_log;")[0]
        )
        if row_count == 0:
            return {
                "wall_s": 0.0,
                "batches": 0,
                "deleted_rows": 0,
                "max_batch_rows": batch_rows,
                "counts": [],
            }
        n_batches = (row_count + batch_rows - 1) // batch_rows
        statement = (
            f"WITH batch AS MATERIALIZED ("
            f"SELECT ctid FROM {schema}.row_log ORDER BY occurred_at, event_id LIMIT {batch_rows}"
            f"), deleted AS (DELETE FROM {schema}.row_log r USING batch b "
            f"WHERE r.ctid = b.ctid RETURNING 1) SELECT count(*) FROM deleted;\n"
        )
        script = statement * n_batches
        rows, wall = self._script_rows(db, script)
        counts = [int(row[0]) for row in rows if row]
        deleted = sum(counts)
        if deleted != row_count:
            raise CodecError(f"row-log cleanup deleted {deleted} of {row_count} rows")
        remaining = int(self.query_one(db, f"SELECT count(*) FROM {schema}.row_log;")[0])
        if remaining != 0:
            raise CodecError(f"row-log cleanup left {remaining} rows")
        return {
            "wall_s": wall,
            "batches": len(counts),
            "deleted_rows": deleted,
            "max_batch_rows": max(counts) if counts else 0,
            "counts": counts,
        }

    def delete_block_rows(self, db: str, schema: str, block_ids: list[str]) -> dict:
        if not block_ids:
            return {"wall_s": 0.0, "deleted_rows": 0}
        manifest = self.latest_manifest(db, schema)
        if manifest is not None:
            still_visible = set(manifest["visible_blocks"]) & set(block_ids)
            if still_visible:
                raise model.ProtocolError(
                    f"refusing block cleanup: blocks still visible: {sorted(still_visible)}"
                )
        rows = self.fetch_blocks(db, schema, block_ids, with_data=False)
        bad = [b["block_id"] for b in rows if b["state"] != "retiring"]
        if bad:
            raise model.ProtocolError(f"refusing block cleanup: blocks not retiring: {bad}")
        arr = ",".join(f"'{bid}'::uuid" for bid in block_ids)
        start = time.perf_counter()
        row = self.query_one(
            db,
            f"""
WITH deleted AS (
  DELETE FROM {schema}.event_blocks
  WHERE block_id = ANY(ARRAY[{arr}]::uuid[]) AND state = 'retiring'
  RETURNING 1
)
SELECT count(*) FROM deleted;
""",
        )
        wall = time.perf_counter() - start
        deleted = int(row[0])
        if deleted != len(block_ids):
            raise CodecError(f"deleted {deleted} of {len(block_ids)} retiring blocks")
        return {"wall_s": wall, "deleted_rows": deleted}

    def maintenance_vacuum(self, db: str, schema: str, table: str) -> float:
        start = time.perf_counter()
        self.exec_sql(db, f"VACUUM (ANALYZE) {schema}.{table};")
        return time.perf_counter() - start

    def maintenance_vacuum_full(self, db: str, schema: str, table: str) -> float:
        start = time.perf_counter()
        self.exec_sql(db, f"VACUUM FULL {schema}.{table};")
        return time.perf_counter() - start

    def maintenance_truncate(self, db: str, schema: str, table: str) -> float:
        start = time.perf_counter()
        self.exec_sql(db, f"TRUNCATE {schema}.{table};")
        return time.perf_counter() - start

    def fetch_log_events(self, db: str, schema: str) -> list[dict]:
        rows = self.query_rows(
            db,
            f"SELECT event_id::text, (extract(epoch FROM occurred_at) * 1000000)::bigint "
            f"FROM {schema}.row_log ORDER BY occurred_at, event_id;",
        )
        return [{"event_id": row[0], "occurred_at": int(row[1])} for row in rows]

    def autovacuum_counters(self, db: str, schema: str) -> dict:
        rows = self.query_rows(
            db,
            f"""
SELECT relname, COALESCE(autovacuum_count, 0), COALESCE(autoanalyze_count, 0),
       COALESCE(n_live_tup, 0), COALESCE(n_dead_tup, 0)
FROM pg_stat_user_tables WHERE schemaname = '{schema}' ORDER BY relname;
""",
        )
        return {
            row[0]: {
                "autovacuum": int(row[1]),
                "autoanalyze": int(row[2]),
                "live_tup": int(row[3]),
                "dead_tup": int(row[4]),
            }
            for row in rows
        }
