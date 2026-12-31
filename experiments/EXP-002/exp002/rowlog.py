"""Row-log/JSONB baseline helpers for EXP-002.

`serialize_row`/`deserialize_row` define the canonical row-log representation used for
client JSON encode/decode accounting. `pg_measure_rows` measures the actual PostgreSQL
row path on a disposable PG18 container with a table shaped from `events.events`
(same columns, checks, PK and 2 secondary B-tree indexes; non-partitioned single leaf
table; direct COPY/SQL path, not the Rust ingest engine).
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
from datetime import datetime, timedelta, timezone
from pathlib import Path

from . import fixture
from .errors import CodecError

canonical_json_bytes = fixture.canonical_json_bytes

ROW_COLUMNS = [
    "occurred_at",
    "event_id",
    "user_id",
    "type",
    "received_at",
    "properties",
    "message_id",
    "anonymous_id",
    "source",
]
ROW_KEYS = set(ROW_COLUMNS)
EVENT_TYPE_RE = re.compile(r"^[a-z][a-z0-9_]{0,99}$")
MAX_JSON_BYTES = 32768
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)

_REPO_ROOT = Path(__file__).resolve().parents[3]
_PSQL_HELPER = _REPO_ROOT / "bench" / "postgres18" / "psql.sh"
_DEFAULT_URL = "postgres://openengage:oe_test_pass@127.0.0.1:{port}/postgres"


def _ts_to_iso(us) -> str:
    if isinstance(us, datetime):
        dt = us.astimezone(timezone.utc)
    else:
        dt = EPOCH + timedelta(microseconds=int(us))
    return dt.isoformat(timespec="microseconds").replace("+00:00", "Z")


def _iso_to_us(text: str) -> int:
    if not isinstance(text, str) or not text.endswith("Z"):
        raise ValueError("timestamp must be an ISO-8601 UTC string ending in Z")
    try:
        dt = datetime.fromisoformat(text[:-1] + "+00:00")
    except ValueError as exc:
        raise ValueError(f"invalid timestamp: {text}") from exc
    if dt.tzinfo is None:
        raise ValueError("timestamp must be timezone-aware UTC")
    delta = dt.astimezone(timezone.utc) - EPOCH
    return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds


def _pg_ts_to_iso(text: str) -> str:
    """Normalize PostgreSQL timestamptz text (e.g. '2026-12-31 00:00:00+00') to ISO Z."""
    try:
        dt = datetime.fromisoformat(text)
    except ValueError as exc:
        raise ValueError(f"invalid PostgreSQL timestamp: {text}") from exc
    if dt.tzinfo is None:
        raise ValueError(f"PostgreSQL timestamp missing timezone: {text}")
    return _ts_to_iso(dt)


def table_to_rows(table) -> list[dict]:
    cols = {name: table.column(name).to_pylist() for name in table.schema.names}
    rows: list[dict] = []
    for i in range(table.num_rows):
        customer = cols["customer_id"][i]
        anonymous = cols["anonymous_id"][i]
        if customer is not None:
            user_id = str(uuid.UUID(bytes=customer))
        elif anonymous is not None:
            user_id = anonymous
        else:
            raise ValueError("event has neither customer_id nor anonymous_id")
        rows.append(
            {
                "occurred_at": _ts_to_iso(cols["occurred_at"][i]),
                "event_id": str(uuid.UUID(bytes=cols["event_id"][i])),
                "user_id": user_id,
                "type": cols["event_type"][i],
                "received_at": _ts_to_iso(cols["received_at"][i]),
                "properties": cols["properties"][i],
                "message_id": cols["message_id"][i],
                "anonymous_id": anonymous,
                "source": cols["source"][i],
            }
        )
    return rows


def validate_row(row: dict) -> None:
    if not isinstance(row, dict):
        raise ValueError("row must be an object")
    if set(row.keys()) != ROW_KEYS:
        raise ValueError("row keys must match events.events columns")
    for key in ("occurred_at", "received_at"):
        _iso_to_us(row[key])
    try:
        parsed_id = uuid.UUID(row["event_id"])
    except (ValueError, TypeError, AttributeError) as exc:
        raise ValueError("event_id must be a UUID string") from exc
    if str(parsed_id) != row["event_id"]:
        raise ValueError("event_id must be canonical lowercase hyphenated UUID")
    user_id = row["user_id"]
    if (
        not isinstance(user_id, str)
        or not (1 <= len(user_id) <= 128)
        or any(ch.isspace() for ch in user_id)
    ):
        raise ValueError("user_id violates events.events constraint")
    if not isinstance(row["type"], str) or not EVENT_TYPE_RE.match(row["type"]):
        raise ValueError("type violates events.events snake_case constraint")
    if row["source"] not in fixture.SOURCES:
        raise ValueError("source violates events.events enum constraint")
    props = row["properties"]
    if not isinstance(props, str):
        raise ValueError("properties must be canonical JSON text")
    try:
        obj = json.loads(props)
    except (ValueError, TypeError) as exc:
        raise ValueError("properties is not valid JSON") from exc
    if not isinstance(obj, dict):
        raise ValueError("properties must be a JSON object")
    if len(props.encode("utf-8")) > MAX_JSON_BYTES:
        raise ValueError("properties exceeds 32 KB bound")
    for key, limit in (("message_id", 100), ("anonymous_id", 255)):
        value = row[key]
        if value is not None and (not isinstance(value, str) or len(value) > limit):
            raise ValueError(f"{key} exceeds events.events constraint")


def serialize_row(row: dict) -> bytes:
    validate_row(row)
    return fixture.canonical_json_bytes(row)


def deserialize_row(raw: bytes | str) -> dict:
    if isinstance(raw, bytes):
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ValueError("row bytes are not UTF-8") from exc
    else:
        text = raw
    try:
        row = json.loads(text)
    except (ValueError, TypeError) as exc:
        raise ValueError("row is not valid JSON") from exc
    validate_row(row)
    return row


# ---------------------------------------------------------------------------
# Disposable PostgreSQL 18 row-path measurement


def _psql_env(container: str, port: str) -> dict:
    env = dict(os.environ)
    env["OPENENGAGE_PG18_CONTAINER"] = container
    env["OPENENGAGE_PG18_PORT"] = str(port)
    return env


def _psql(
    container: str,
    port: str,
    sql: str,
    *,
    input_bytes: bytes | None = None,
    timeout: int = 600,
    capture: bool = False,
) -> subprocess.CompletedProcess:
    url = _DEFAULT_URL.format(port=port)
    cmd = [
        str(_PSQL_HELPER),
        url,
        "-X",
        "-q",
        "-v",
        "ON_ERROR_STOP=1",
        "-t",
        "-A",
        "-F",
        "|",
        "-c",
        sql,
    ]
    return subprocess.run(
        cmd,
        input=input_bytes,
        stdout=subprocess.PIPE if capture else subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        env=_psql_env(container, port),
        timeout=timeout,
        check=False,
    )


def _psql_ok(container: str, port: str, sql: str, input_bytes: bytes | None = None, timeout: int = 600) -> str:
    proc = _psql(container, port, sql, input_bytes=input_bytes, timeout=timeout, capture=True)
    if proc.returncode != 0:
        raise CodecError(
            f"psql failed (rc={proc.returncode}): {proc.stderr.decode('utf-8', 'replace')[:2000]}"
        )
    return proc.stdout.decode("utf-8")


def _copy_script(
    schema: str,
    rows: list[dict],
    chunk_rows: int = 500,
    hasher=None,
):
    """Yield COPY script chunks with CSV data and per-chunk timing deltas."""
    table = f"{schema}.row_log"
    header = (
        f"COPY {table} ({','.join(ROW_COLUMNS)}) FROM STDIN WITH (FORMAT csv);\n"
    ).encode("utf-8")
    yield header, 0

    for start in range(0, len(rows), chunk_rows):
        chunk = rows[start : start + chunk_rows]
        t0 = time.perf_counter_ns()
        for row in chunk:
            canonical = serialize_row(row)
            if hasher is not None:
                hasher.update(canonical)
                hasher.update(b"\n")
        t1 = time.perf_counter_ns()
        buf = io.StringIO()
        writer = csv.writer(buf, lineterminator="\n")
        for row in chunk:
            writer.writerow([row[col] for col in ROW_COLUMNS])
        t2 = time.perf_counter_ns()
        yield buf.getvalue().encode("utf-8"), (len(chunk), t2 - t0, t1 - t0)
    yield b"\\.\n", 0


def pg_measure_rows(
    rows: list[dict],
    container: str,
    port: str,
    run_suffix: str,
    keep_table: bool = False,
) -> dict:
    suffix = re.sub(r"[^a-z0-9_]", "_", run_suffix.lower())
    schema = f"exp002_{suffix}"
    ddl = f"""
DROP SCHEMA IF EXISTS {schema} CASCADE;
CREATE SCHEMA {schema};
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
""".strip()
    succeeded = False
    try:
        # Startup overhead reference for psql/docker exec.
        startup_times = []
        for _ in range(3):
            t0 = time.perf_counter_ns()
            _psql_ok(container, port, "SELECT 1;")
            startup_times.append((time.perf_counter_ns() - t0) / 1e9)
        startup_times.sort()
        psql_startup_s = startup_times[1]

        _psql_ok(container, port, ddl)
        empty_size_line = _psql_ok(
            container,
            port,
            f"SELECT pg_database_size(current_database()), pg_total_relation_size('{schema}.row_log');",
        )
        db_empty, table_empty = (int(x) for x in empty_size_line.strip().split("|"))

        encode_ns = 0
        serialize_ns = 0
        expected_hasher = hashlib.sha256()
        url = _DEFAULT_URL.format(port=port)
        cmd = [
            str(_PSQL_HELPER),
            url,
            "-X",
            "-q",
            "-v",
            "ON_ERROR_STOP=1",
        ]
        insert_start = time.perf_counter_ns()
        proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            env=_psql_env(container, port),
        )
        try:
            assert proc.stdin is not None
            for chunk, timing in _copy_script(schema, rows, hasher=expected_hasher):
                proc.stdin.write(chunk)
                if timing:
                    encode_ns += timing[1]
                    serialize_ns += timing[2]
            proc.stdin.close()
            stderr = proc.stderr.read() if proc.stderr else b""
            if proc.stderr:
                proc.stderr.close()
            rc = proc.wait(timeout=600)
        except Exception:
            proc.kill()
            proc.wait()
            raise
        insert_wall_s = (time.perf_counter_ns() - insert_start) / 1e9
        if rc != 0:
            raise CodecError(
                f"COPY insert failed (rc={rc}): {stderr.decode('utf-8', 'replace')[:2000]}"
            )

        expected_hash = expected_hasher.hexdigest()

        # Full scan timing without client parsing (psql stdout -> /dev/null).
        scan_cmd = [
            str(_PSQL_HELPER),
            url,
            "-X",
            "-q",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            f"COPY (SELECT {','.join(ROW_COLUMNS)} FROM {schema}.row_log "
            f"ORDER BY occurred_at, event_id) TO STDOUT WITH (FORMAT csv);",
        ]
        scan_start = time.perf_counter_ns()
        scan_proc = subprocess.run(
            scan_cmd,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            env=_psql_env(container, port),
            timeout=600,
            check=False,
        )
        scan_wall_s = (time.perf_counter_ns() - scan_start) / 1e9
        scan_stderr = scan_proc.stderr.read() if scan_proc.stderr else b""
        if scan_proc.stderr:
            scan_proc.stderr.close()
        if scan_proc.returncode != 0:
            raise CodecError(
                f"COPY scan failed: {scan_stderr.decode('utf-8', 'replace')[:1000]}"
            )

        # Round-trip verification: stream COPY TO STDOUT and hash canonical row JSON.
        verify_cmd = [
            str(_PSQL_HELPER),
            url,
            "-X",
            "-q",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            f"COPY (SELECT {','.join(ROW_COLUMNS)} FROM {schema}.row_log "
            f"ORDER BY occurred_at, event_id) TO STDOUT WITH (FORMAT csv);",
        ]
        verify_proc = subprocess.Popen(
            verify_cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=_psql_env(container, port),
        )
        assert verify_proc.stdout is not None
        h = hashlib.sha256()
        row_count = 0
        text_stream = io.TextIOWrapper(verify_proc.stdout, encoding="utf-8", newline="")
        reader = csv.reader(text_stream)
        for values in reader:
            if not values:
                continue
            if len(values) != len(ROW_COLUMNS):
                raise CodecError(f"unexpected COPY column count: {len(values)}")
            row = {}
            for key, value in zip(ROW_COLUMNS, values):
                if key in ("message_id", "anonymous_id") and value == "":
                    row[key] = None
                elif key in ("occurred_at", "received_at"):
                    row[key] = _pg_ts_to_iso(value)
                elif key == "properties":
                    row[key] = fixture.canonical_json_bytes(json.loads(value)).decode("utf-8")
                else:
                    row[key] = value
            h.update(serialize_row(row))
            h.update(b"\n")
            row_count += 1
        text_stream.close()
        stderr = verify_proc.stderr.read() if verify_proc.stderr else b""
        if verify_proc.stderr:
            verify_proc.stderr.close()
        rc = verify_proc.wait(timeout=600)
        if rc != 0:
            raise CodecError(
                f"COPY verify failed (rc={rc}): {stderr.decode('utf-8', 'replace')[:1000]}"
            )
        actual_hash = h.hexdigest()

        size_line = _psql_ok(
            container,
            port,
            f"""
SELECT pg_database_size(current_database()),
       pg_total_relation_size('{schema}.row_log'),
       pg_relation_size('{schema}.row_log'),
       pg_table_size('{schema}.row_log'),
       pg_indexes_size('{schema}.row_log'),
       (SELECT count(*) FROM {schema}.row_log),
       (SELECT coalesce(sum(pg_column_size(properties)), 0) FROM {schema}.row_log),
       (SELECT coalesce(min(pg_column_size(properties)), 0) FROM {schema}.row_log),
       (SELECT coalesce(max(pg_column_size(properties)), 0) FROM {schema}.row_log)
FROM (SELECT 1) s;
""",
        )
        parts = [p.strip() for p in size_line.strip().split("|")]
        (
            db_loaded,
            total_bytes,
            heap_bytes,
            table_size,
            index_bytes,
            count_sql,
            props_sum,
            props_min,
            props_max,
        ) = [int(x) for x in parts]
        if count_sql != len(rows):
            raise CodecError(f"row count mismatch: SQL {count_sql} vs input {len(rows)}")
        n = len(rows)
        result = {
            "schema": schema,
            "row_count": n,
            "total_bytes": total_bytes,
            "total_bytes_per_event": total_bytes / n,
            "heap_bytes": heap_bytes,
            "table_size_bytes": table_size,
            "heap_plus_toast_bytes": table_size,
            "toast_and_overhead_bytes": table_size - heap_bytes,
            "index_bytes": index_bytes,
            "index_bytes_per_event": index_bytes / n,
            "database_size_empty": db_empty,
            "database_size_loaded": db_loaded,
            "database_size_delta_bytes": db_loaded - db_empty,
            "database_size_delta_per_event": (db_loaded - db_empty) / n,
            "table_size_empty": table_empty,
            "properties_pg_column_size_min": props_min,
            "properties_pg_column_size_max": props_max,
            "properties_pg_column_size_avg": props_sum / n,
            "insert_wall_s": insert_wall_s,
            "insert_wall_us_per_event": insert_wall_s * 1e6 / n,
            "psql_startup_s": psql_startup_s,
            "insert_net_wall_s": insert_wall_s - psql_startup_s,
            "insert_net_wall_us_per_event": (insert_wall_s - psql_startup_s) * 1e6 / n,
            "encode_cpu_us_per_event": encode_ns / 1000.0 / n,
            "serialize_row_cpu_us_per_event": serialize_ns / 1000.0 / n,
            "scan_copy_out_wall_s": scan_wall_s,
            "scan_copy_out_us_per_event": scan_wall_s * 1e6 / n,
            "roundtrip_sha256": actual_hash,
            "expected_sha256": expected_hash,
            "roundtrip_mismatches": 0 if actual_hash == expected_hash else 1,
            "roundtrip_rows": row_count,
        }
        succeeded = result["roundtrip_mismatches"] == 0
        if not succeeded:
            raise CodecError("row-log roundtrip hash mismatch")
        return result
    finally:
        if not keep_table:
            _psql(container, port, f"DROP SCHEMA IF EXISTS {schema} CASCADE;")


def hashlib_sha256_rows(rows: list[dict]) -> str:
    import hashlib

    h = hashlib.sha256()
    for row in rows:
        h.update(serialize_row(row))
        h.update(b"\n")
    return h.hexdigest()
