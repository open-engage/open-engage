"""Minimal PostgreSQL v3 wire-protocol client (Python stdlib only) for EXP-003.

Adapted from the EXP-007 harness. Supports trust, MD5 and SCRAM-SHA-256 authentication,
simple text queries, binary COPY OUT/IN framing and binary COPY field encoders/decoders.
Tracks bytes received on the socket so wire overhead can be reported separately from data.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import socket
import struct
import uuid
from dataclasses import dataclass, field
from typing import Optional

from .errors import CorruptChunk

COPY_BINARY_HEADER = b"PGCOPY\n\xff\r\n\x00"


class PgError(Exception):
    def __init__(self, fields: dict[str, str]):
        self.fields = fields
        self.code = fields.get("C", "")
        self.message = fields.get("M", "PostgreSQL error")
        detail = fields.get("D", "")
        super().__init__(f"{self.code}: {self.message}" + (f" ({detail})" if detail else ""))


@dataclass
class QueryResult:
    columns: list[str] = field(default_factory=list)
    rows: list[list[Optional[str]]] = field(default_factory=list)
    command: str = ""
    rowcount: Optional[int] = None

    def scalar(self) -> Optional[str]:
        if not self.rows or not self.rows[0]:
            return None
        return self.rows[0][0]


def sql_literal(value) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return repr(value)
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    raise TypeError(f"unsupported SQL literal type: {type(value).__name__}")


# -- binary COPY field codecs -------------------------------------------------


def encode_uuid(value) -> bytes:
    if isinstance(value, uuid.UUID):
        return value.bytes
    if isinstance(value, (bytes, bytearray, memoryview)):
        raw = bytes(value)
        if len(raw) != 16:
            raise ValueError("uuid must be 16 bytes")
        return raw
    if isinstance(value, str):
        return uuid.UUID(value).bytes
    raise TypeError(f"unsupported uuid value: {type(value).__name__}")


def encode_text(value) -> bytes:
    return str(value).encode("utf-8")


def encode_bytea(value) -> bytes:
    if isinstance(value, memoryview):
        return value.tobytes()
    return bytes(value)


def encode_int8(value) -> bytes:
    return struct.pack("!q", int(value))


def encode_int4(value) -> bytes:
    return struct.pack("!i", int(value))


def encode_jsonb(value) -> bytes:
    if isinstance(value, str):
        text = value
    else:
        text = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return b"\x01" + text.encode("utf-8")


def decode_text(payload: bytes) -> str:
    return payload.decode("utf-8")


def decode_int8(payload: bytes) -> int:
    if len(payload) != 8:
        raise CorruptChunk(f"invalid int8 payload length: {len(payload)}")
    return struct.unpack("!q", payload)[0]


def decode_int4(payload: bytes) -> int:
    if len(payload) != 4:
        raise CorruptChunk(f"invalid int4 payload length: {len(payload)}")
    return struct.unpack("!i", payload)[0]


def decode_jsonb(payload: bytes) -> object:
    if not payload or payload[0] != 1:
        raise CorruptChunk("invalid binary jsonb version byte")
    try:
        return json.loads(payload[1:].decode("utf-8"))
    except Exception as exc:
        raise CorruptChunk(f"invalid binary jsonb payload: {exc}") from exc


def encode_copy_binary(rows, encoders: list) -> bytes:
    """Encode rows as a complete PostgreSQL binary COPY stream."""
    parts = [COPY_BINARY_HEADER, struct.pack("!II", 0, 0)]
    width = len(encoders)
    for row in rows:
        if len(row) != width:
            raise ValueError(f"row width {len(row)} does not match encoder count {width}")
        parts.append(struct.pack("!h", width))
        for encoder, value in zip(encoders, row):
            if value is None:
                parts.append(struct.pack("!i", -1))
            else:
                payload = encoder(value)
                if not isinstance(payload, (bytes, bytearray)):
                    raise TypeError(f"encoder {encoder!r} did not return bytes")
                parts.append(struct.pack("!i", len(payload)))
                parts.append(bytes(payload))
    parts.append(struct.pack("!h", -1))
    return b"".join(parts)


def parse_copy_binary(blob: bytes, decoders: list | None = None) -> list[tuple]:
    """Parse a complete binary COPY stream, validating framing and optional type codecs."""
    view = memoryview(blob)
    if len(view) < len(COPY_BINARY_HEADER) + 8 or bytes(view[: len(COPY_BINARY_HEADER)]) != COPY_BINARY_HEADER:
        raise CorruptChunk("invalid binary COPY header")
    offset = len(COPY_BINARY_HEADER)
    _flags, _ext = struct.unpack_from("!II", view, offset)
    offset += 8
    rows: list[tuple] = []
    width = len(decoders) if decoders is not None else None
    while True:
        if offset + 2 > len(view):
            raise CorruptChunk("truncated binary COPY stream (missing tuple header)")
        (count,) = struct.unpack_from("!h", view, offset)
        offset += 2
        if count == -1:
            if offset != len(view):
                raise CorruptChunk("trailing bytes after binary COPY trailer")
            return rows
        if count < 0:
            raise CorruptChunk(f"invalid binary COPY field count: {count}")
        if width is not None and count != width:
            raise CorruptChunk(f"binary COPY field count {count} != expected {width}")
        if width is None:
            width = count
        values = []
        for idx in range(count):
            if offset + 4 > len(view):
                raise CorruptChunk("truncated binary COPY field length")
            (length,) = struct.unpack_from("!i", view, offset)
            offset += 4
            if length == -1:
                values.append(None)
                continue
            if length < 0 or offset + length > len(view):
                raise CorruptChunk("truncated binary COPY field payload")
            payload = bytes(view[offset : offset + length])
            offset += length
            decoder = decoders[idx] if decoders is not None else None
            values.append(decoder(payload) if decoder is not None else payload)
        rows.append(tuple(values))


# -- SCRAM helpers ------------------------------------------------------------


def scram_client_proof(
    password: str,
    salt: str,
    iterations: int,
    client_first_bare: str,
    server_first: str,
    client_final_without_proof: str,
) -> tuple[str, str]:
    salted = hashlib.pbkdf2_hmac(
        "sha256", password.encode("utf-8"), base64.b64decode(salt), iterations
    )
    client_key = hmac.new(salted, b"Client Key", hashlib.sha256).digest()
    stored_key = hashlib.sha256(client_key).digest()
    server_key = hmac.new(salted, b"Server Key", hashlib.sha256).digest()
    auth_message = f"{client_first_bare},{server_first},{client_final_without_proof}".encode(
        "utf-8"
    )
    client_sig = hmac.new(stored_key, auth_message, hashlib.sha256).digest()
    proof = bytes(a ^ b for a, b in zip(client_key, client_sig))
    server_sig = hmac.new(server_key, auth_message, hashlib.sha256).digest()
    return (
        base64.b64encode(proof).decode("ascii"),
        base64.b64encode(server_sig).decode("ascii"),
    )


def _scram_attrs(text: str) -> dict[str, str]:
    attrs: dict[str, str] = {}
    for part in text.split(","):
        if not part:
            continue
        if "=" not in part:
            raise ValueError(f"malformed SCRAM attribute: {part!r}")
        key, value = part.split("=", 1)
        attrs[key] = value
    return attrs


def _cstring(text: str) -> bytes:
    return text.encode("utf-8") + b"\x00"


class PgConnection:
    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 55455,
        user: str = "openengage",
        database: str = "postgres",
        password: str = "oe_test_pass",
        timeout_s: float = 30.0,
        statement_timeout_ms: int = 30000,
    ):
        self.host = host
        self.port = port
        self.user = user
        self.database = database
        self.password = password
        self.timeout_s = timeout_s
        self.statement_timeout_ms = statement_timeout_ms
        self.sock: Optional[socket.socket] = None
        self.backend_pid: Optional[int] = None
        self.backend_secret: Optional[int] = None
        self.wire_bytes_received = 0
        self._recv_buf = b""
        self._closed = False

    def __enter__(self):
        if self.sock is None:
            self.connect()
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    # -- low-level framing -------------------------------------------------

    def _send_raw(self, payload: bytes) -> None:
        assert self.sock is not None
        self.sock.sendall(payload)

    def _send_message(self, kind: bytes, body: bytes) -> None:
        self._send_raw(kind + struct.pack("!I", len(body) + 4) + body)

    def _recv_exact(self, n: int) -> bytes:
        assert self.sock is not None
        chunks = []
        remaining = n
        while remaining > 0:
            data = self.sock.recv(remaining)
            if not data:
                raise ConnectionError("PostgreSQL connection closed")
            chunks.append(data)
            remaining -= len(data)
            self.wire_bytes_received += len(data)
        return b"".join(chunks)

    def _read_message(self) -> tuple[bytes, bytes]:
        header = self._recv_exact(5)
        kind = header[:1]
        length = struct.unpack("!I", header[1:])[0]
        if length < 4:
            raise ConnectionError(f"invalid PostgreSQL message length: {length}")
        body = self._recv_exact(length - 4)
        return kind, body

    def _read_cstring(self, body: bytes, offset: int) -> tuple[str, int]:
        end = body.index(b"\x00", offset)
        return body[offset:end].decode("utf-8", "replace"), end + 1

    # -- connection / authentication --------------------------------------

    def connect(self) -> "PgConnection":
        sock = socket.create_connection((self.host, self.port), timeout=self.timeout_s)
        sock.settimeout(self.timeout_s)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.sock = sock
        self._closed = False
        params = {
            "user": self.user,
            "database": self.database,
            "application_name": "exp003",
            "client_encoding": "UTF8",
        }
        payload = struct.pack("!I", 196608)
        for key, value in params.items():
            payload += _cstring(key) + _cstring(value)
        payload += b"\x00"
        self._send_raw(struct.pack("!I", len(payload) + 4) + payload)
        self._handshake()
        if self.statement_timeout_ms:
            self.execute(f"SET statement_timeout = {int(self.statement_timeout_ms)}")
        return self

    def _handshake(self) -> None:
        scram: dict[str, str] = {}
        while True:
            kind, body = self._read_message()
            if kind == b"R":
                code = struct.unpack("!I", body[:4])[0]
                if code == 0:
                    continue
                if code == 3:
                    self._send_message(b"p", _cstring(self.password))
                    continue
                if code == 5:
                    salt = body[4:8]
                    inner = hashlib.md5((self.password + self.user).encode("utf-8")).hexdigest()
                    outer = hashlib.md5(inner.encode("ascii") + salt).hexdigest()
                    self._send_message(b"p", _cstring("md5" + outer))
                    continue
                if code == 10:
                    mechanisms = [
                        m.decode("ascii", "replace") for m in body[4:].split(b"\x00") if m
                    ]
                    if "SCRAM-SHA-256" not in mechanisms:
                        raise ConnectionError(
                            f"unsupported PostgreSQL auth mechanisms: {mechanisms}"
                        )
                    nonce = base64.b64encode(os.urandom(18)).decode("ascii")
                    bare = f"n=,r={nonce}"
                    first = "n,," + bare
                    scram = {"nonce": nonce, "bare": bare}
                    first_bytes = first.encode("utf-8")
                    msg = b"SCRAM-SHA-256\x00" + struct.pack("!I", len(first_bytes)) + first_bytes
                    self._send_message(b"p", msg)
                    continue
                if code == 11:
                    server_first = body[4:].decode("utf-8")
                    attrs = _scram_attrs(server_first)
                    combined = attrs.get("r", "")
                    if not combined.startswith(scram["nonce"]):
                        raise ConnectionError("SCRAM server nonce does not extend client nonce")
                    without_proof = f"c=biws,r={combined}"
                    proof, expected_sig = scram_client_proof(
                        self.password,
                        attrs["s"],
                        int(attrs["i"]),
                        scram["bare"],
                        server_first,
                        without_proof,
                    )
                    scram["server_sig"] = expected_sig
                    final = without_proof + ",p=" + proof
                    self._send_message(b"p", final.encode("utf-8"))
                    continue
                if code == 12:
                    server_final = body[4:].decode("utf-8")
                    attrs = _scram_attrs(server_final)
                    if attrs.get("v") != scram.get("server_sig"):
                        raise ConnectionError("SCRAM server signature mismatch")
                    continue
                raise ConnectionError(f"unsupported PostgreSQL authentication code: {code}")
            if kind == b"K":
                self.backend_pid, self.backend_secret = struct.unpack("!II", body[:8])
                continue
            if kind in (b"S", b"N"):
                continue
            if kind == b"E":
                raise PgError(self._parse_error(body))
            if kind == b"Z":
                return
            raise ConnectionError(f"unexpected message during handshake: {kind!r}")

    @staticmethod
    def _parse_error(body: bytes) -> dict[str, str]:
        fields: dict[str, str] = {}
        offset = 0
        while offset < len(body) and body[offset] != 0:
            code = chr(body[offset])
            value, offset = PgConnection._read_cstring_static(body, offset + 1)
            fields[code] = value
        return fields

    @staticmethod
    def _read_cstring_static(body: bytes, offset: int) -> tuple[str, int]:
        end = body.index(b"\x00", offset)
        return body[offset:end].decode("utf-8", "replace"), end + 1

    # -- query protocol ----------------------------------------------------

    def execute(self, sql: str) -> QueryResult:
        results = self.query(sql)
        if not results:
            return QueryResult(command="")
        return results[-1]

    def query(self, sql: str) -> list[QueryResult]:
        if self.sock is None or self._closed:
            raise ConnectionError("connection is closed")
        self._send_message(b"Q", _cstring(sql))
        results: list[QueryResult] = []
        current_columns: list[str] = []
        current_rows: list[list[Optional[str]]] = []
        error: Optional[PgError] = None
        while True:
            kind, body = self._read_message()
            if kind == b"T":
                current_columns = self._parse_row_description(body)
                current_rows = []
            elif kind == b"D":
                current_rows.append(self._parse_data_row(body))
            elif kind == b"C":
                command = body.split(b"\x00", 1)[0].decode("utf-8", "replace")
                parts = command.split()
                rowcount = None
                if parts and parts[-1].isdigit():
                    rowcount = int(parts[-1])
                results.append(
                    QueryResult(
                        columns=current_columns,
                        rows=current_rows,
                        command=command,
                        rowcount=rowcount,
                    )
                )
                current_columns = []
                current_rows = []
            elif kind == b"I":
                results.append(QueryResult(command=""))
            elif kind == b"E":
                error = PgError(self._parse_error(body))
            elif kind in (b"N", b"S", b"A"):
                continue
            elif kind == b"Z":
                break
            elif kind in (b"n",):
                continue
            else:
                raise ConnectionError(f"unexpected query message: {kind!r}")
        if error is not None:
            raise error
        return results

    def scalar(self, sql: str) -> Optional[str]:
        result = self.execute(sql)
        return result.scalar()

    def int_scalar(self, sql: str) -> int:
        value = self.scalar(sql)
        if value is None:
            raise ValueError(f"expected non-null scalar for: {sql}")
        return int(value)

    # -- binary COPY protocol ---------------------------------------------

    def copy_out(self, sql: str) -> tuple[bytes, int]:
        """Run a COPY ... TO STDOUT query and return (stream_bytes, wire_bytes_received)."""
        if self.sock is None or self._closed:
            raise ConnectionError("connection is closed")
        wire_before = self.wire_bytes_received
        self._send_message(b"Q", _cstring(sql))
        chunks: list[bytes] = []
        error: Optional[PgError] = None
        started = False
        while True:
            kind, body = self._read_message()
            if kind == b"H":
                started = True
                continue
            if kind == b"d":
                chunks.append(body)
                continue
            if kind == b"c":
                continue
            if kind == b"C":
                continue
            if kind == b"E":
                error = PgError(self._parse_error(body))
                continue
            if kind in (b"N", b"S", b"A", b"T", b"D", b"I"):
                continue
            if kind == b"Z":
                break
            raise ConnectionError(f"unexpected COPY OUT message: {kind!r}")
        if error is not None:
            raise error
        if not started and not chunks:
            # COPY out with zero rows still sends CopyOutResponse then CopyDone.
            raise CorruptChunk("COPY OUT did not start")
        return b"".join(chunks), self.wire_bytes_received - wire_before

    def copy_in(self, sql: str, blob: bytes, chunk_size: int = 1 << 20) -> QueryResult:
        """Run a COPY ... FROM STDIN query with a binary COPY stream in ``blob``."""
        if self.sock is None or self._closed:
            raise ConnectionError("connection is closed")
        self._send_message(b"Q", _cstring(sql))
        error: Optional[PgError] = None
        accepted = False
        while not accepted:
            kind, body = self._read_message()
            if kind == b"G":
                accepted = True
                break
            if kind == b"E":
                error = PgError(self._parse_error(body))
                continue
            if kind in (b"N", b"S", b"A"):
                continue
            if kind == b"Z":
                if error is not None:
                    raise error
                raise ConnectionError("COPY IN rejected before CopyInResponse")
            raise ConnectionError(f"unexpected COPY IN message before start: {kind!r}")
        for offset in range(0, len(blob), chunk_size):
            self._send_message(b"d", blob[offset : offset + chunk_size])
        self._send_message(b"c", b"")
        result = QueryResult(command="")
        while True:
            kind, body = self._read_message()
            if kind == b"C":
                command = body.split(b"\x00", 1)[0].decode("utf-8", "replace")
                parts = command.split()
                rowcount = int(parts[-1]) if parts and parts[-1].isdigit() else None
                result = QueryResult(command=command, rowcount=rowcount)
            elif kind == b"E":
                error = PgError(self._parse_error(body))
            elif kind in (b"N", b"S", b"A"):
                continue
            elif kind == b"Z":
                break
            else:
                raise ConnectionError(f"unexpected COPY IN message: {kind!r}")
        if error is not None:
            raise error
        return result

    def _parse_row_description(self, body: bytes) -> list[str]:
        count = struct.unpack("!H", body[:2])[0]
        offset = 2
        columns: list[str] = []
        for _ in range(count):
            name, offset = self._read_cstring(body, offset)
            columns.append(name)
            offset += 18
        return columns

    def _parse_data_row(self, body: bytes) -> list[Optional[str]]:
        count = struct.unpack("!H", body[:2])[0]
        offset = 2
        values: list[Optional[str]] = []
        for _ in range(count):
            length = struct.unpack("!i", body[offset : offset + 4])[0]
            offset += 4
            if length == -1:
                values.append(None)
            else:
                values.append(body[offset : offset + length].decode("utf-8", "replace"))
                offset += length
        return values

    # -- lifecycle ---------------------------------------------------------

    def close(self) -> None:
        if self.sock is None:
            return
        if not self._closed:
            try:
                self._send_message(b"X", b"")
            except OSError:
                pass
            self._closed = True
        try:
            self.sock.close()
        except OSError:
            pass
        self.sock = None

    def close_abrupt(self) -> None:
        if self.sock is None:
            return
        self._closed = True
        try:
            self.sock.close()
        except OSError:
            pass
        self.sock = None


def connect(**kwargs) -> PgConnection:
    return PgConnection(**kwargs).connect()
