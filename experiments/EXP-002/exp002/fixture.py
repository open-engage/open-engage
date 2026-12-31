"""Deterministic canonical-event fixture generator for EXP-002.

Fixed seed/clock/UUID/message-id scheme, canonical JSON properties and the writer schema
from docs/engineering/specifications/storage-format.md §2.1. Fixture construction is
independent of batch size so streaming and table views produce the same logical events.
"""

from __future__ import annotations

import hashlib
import json
import math
import random
from functools import lru_cache
from typing import Iterator

import pyarrow as pa

SEED = 20261231
CLOCK_ANCHOR_US = 1_798_675_200_000_000  # 2026-12-31T00:00:00Z in microseconds
OCCURRED_STEP_US = 80_000  # 80 ms fixed step; 1M events span ~22.2 h
DISTRIBUTIONS = {"sparse": 256, "reference": 512, "typical": 1024, "verbose": 4096}
EVENT_TYPES = [
    "product_viewed",
    "page_viewed",
    "checkout_started",
    "order_completed",
    "payment_succeeded",
    "identify",
    "session_started",
    "search_performed",
    "cart_updated",
    "order_refunded",
]
EVENT_TYPE_WEIGHTS = [25, 20, 12, 10, 8, 7, 6, 5, 4, 3]
SOURCES = ["http", "batch", "sdk", "import"]
SOURCE_WEIGHTS = [50, 20, 25, 5]
PLANS = ["free", "pro", "team", "enterprise"]
DEVICES = ["mobile", "desktop", "tablet"]
WORDS = [
    "amber", "birch", "coral", "delta", "ember", "frost", "glacier", "harbor",
    "indigo", "juniper", "kestrel", "lumen", "maple", "nimbus", "onyx", "pine",
    "quartz", "river", "summit", "timber", "umber", "velvet", "willow", "zenith",
]
TEMPLATE_POOL_SIZES = {"sparse": 32768, "reference": 32768, "typical": 16384, "verbose": 8192}

SCHEMA = pa.schema(
    [
        pa.field("event_id", pa.binary(16), nullable=False),
        pa.field("occurred_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("received_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("event_type", pa.dictionary(pa.uint16(), pa.utf8()), nullable=False),
        pa.field("schema_version", pa.uint16(), nullable=False),
        pa.field("format_version", pa.uint16(), nullable=False),
        pa.field("customer_id", pa.binary(16), nullable=True),
        pa.field("external_id", pa.utf8(), nullable=True),
        pa.field("anonymous_id", pa.utf8(), nullable=True),
        pa.field("message_id", pa.utf8(), nullable=True),
        pa.field("source", pa.dictionary(pa.uint8(), pa.utf8()), nullable=False),
        pa.field("ingest_seq", pa.uint64(), nullable=True),
        pa.field("properties", pa.utf8(), nullable=False),
        pa.field("promoted_revenue_usd", pa.float64(), nullable=True),
        pa.field("promoted_plan", pa.utf8(), nullable=True),
        pa.field("promoted_quantity", pa.int64(), nullable=True),
    ]
)


def _normalize_json(value):
    if value is None or isinstance(value, (str, bool)):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("non-finite JSON number")
        if value == 0:
            return 0
        if value.is_integer() and abs(value) < 1e21:
            return int(value)
        return value
    if isinstance(value, dict):
        out = {}
        for k, v in value.items():
            if not isinstance(k, str):
                raise ValueError("JSON object keys must be strings")
            out[k] = _normalize_json(v)
        return out
    if isinstance(value, (list, tuple)):
        return [_normalize_json(v) for v in value]
    raise ValueError(f"unsupported JSON value type: {type(value).__name__}")


def canonical_json_bytes(obj) -> bytes:
    """Canonical JSON subset: sorted keys, compact separators, UTF-8, finite numbers."""
    normalized = _normalize_json(obj)
    return json.dumps(
        normalized,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def _weighted(weights: list[int], roll: int) -> int:
    total = sum(weights)
    roll %= total
    acc = 0
    for idx, w in enumerate(weights):
        acc += w
        if roll < acc:
            return idx
    return len(weights) - 1


def _lcg(i: int, salt: int) -> int:
    x = (i * 0x9E3779B1 + salt * 0x85EBCA77 + SEED) & 0xFFFFFFFF
    x ^= x >> 16
    x = (x * 0x7FEB352D) & 0xFFFFFFFF
    x ^= x >> 15
    x = (x * 0x846CA68B) & 0xFFFFFFFF
    x ^= x >> 16
    return x


def _templates(distribution: str) -> list[str]:
    return _cached_templates(distribution)


@lru_cache(maxsize=8)
def _cached_templates(distribution: str) -> tuple[str, ...]:
    target = DISTRIBUTIONS[distribution]
    # Leave room for dynamic envelope fields plus a small per-event pad.
    margin = 170 if distribution == "sparse" else 280
    budget = max(16, target - margin)
    rng = random.Random(SEED + sum(ord(c) for c in distribution) * 131)
    vocab = " ".join(rng.choice(WORDS) for _ in range(budget))
    templates: list[str] = []
    for pool_idx in range(TEMPLATE_POOL_SIZES[distribution]):
        if budget < 160:
            tpl = {"v": pool_idx, "w": rng.choice(WORDS)}
        else:
            items = []
            n_items = max(1, min(24, budget // 170))
            for k in range(n_items):
                items.append(
                    {
                        "cat": rng.choice(WORDS),
                        "name": f"{rng.choice(WORDS)} {rng.choice(WORDS)}",
                        "price": rng.randrange(100, 90000),
                        "qty": rng.randrange(1, 8),
                        "sku": f"sku-{rng.randrange(0x100000, 0xFFFFFF):06x}",
                    }
                )
            tpl = {
                "items": items,
                "tags": [rng.choice(WORDS) for _ in range(max(1, budget // 250))],
                "trace": f"tr-{rng.randrange(0x10000000, 0xFFFFFFFF):08x}",
                "v": pool_idx,
            }
        raw = json.dumps(tpl, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        raw_len = len(raw.encode("utf-8"))
        fill_len = budget - raw_len - len(',"fill":""')
        if fill_len > 0:
            tpl["fill"] = vocab[:fill_len]
        raw = json.dumps(tpl, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        if len(raw.encode("utf-8")) > budget:
            raise RuntimeError(
                f"template budget exceeded for {distribution}: "
                f"{len(raw.encode('utf-8'))} > {budget}"
            )
        templates.append(raw)
    return tuple(templates)


def extract_promoted(properties_list: list[str]) -> dict[str, list]:
    revenue: list = []
    plan: list = []
    quantity: list = []
    for raw in properties_list:
        obj = json.loads(raw)
        rev = obj.get("revenue_usd")
        if isinstance(rev, (int, float)) and not isinstance(rev, bool) and math.isfinite(rev):
            revenue.append(float(rev))
        else:
            revenue.append(None)
        pl = obj.get("plan")
        plan.append(pl if isinstance(pl, str) else None)
        q = obj.get("quantity")
        quantity.append(q if isinstance(q, int) and not isinstance(q, bool) else None)
    return {
        "promoted_revenue_usd": revenue,
        "promoted_plan": plan,
        "promoted_quantity": quantity,
    }


def _event_id_bytes(i: int, occurred_us: int) -> bytes:
    ts_ms = occurred_us // 1000
    rand_a = (i * 0x9E3779B1 + 0x1234) & 0x0FFF
    return (
        ts_ms.to_bytes(6, "big")
        + ((0x7 << 12) | rand_a).to_bytes(2, "big")
        + bytes([0x80])
        + i.to_bytes(7, "big")
    )


def _customer_id_bytes(user_idx: int) -> bytes:
    return b"cust" + user_idx.to_bytes(8, "big") + b"\x00\x00\x00\x00"


def iter_batches(distribution: str, count: int, batch_size: int = 65536) -> Iterator[pa.RecordBatch]:
    if distribution not in DISTRIBUTIONS:
        raise ValueError(f"unknown distribution: {distribution}")
    if count < 0 or batch_size <= 0:
        raise ValueError("count must be >=0 and batch_size > 0")
    target = DISTRIBUTIONS[distribution]
    templates = _templates(distribution)
    pool_len = len(templates)
    type_dict = pa.array(EVENT_TYPES, type=pa.utf8())
    source_dict = pa.array(SOURCES, type=pa.utf8())
    type_dtype = pa.dictionary(pa.uint16(), pa.utf8())
    source_dtype = pa.dictionary(pa.uint8(), pa.utf8())

    for start in range(0, count, batch_size):
        end = min(count, start + batch_size)
        n = end - start
        ev_ids: list[bytes] = []
        occurred: list[int] = []
        received: list[int] = []
        type_idx: list[int] = []
        schema_vers: list[int] = []
        format_vers: list[int] = []
        customer_ids: list = []
        external_ids: list = []
        anonymous_ids: list = []
        message_ids: list = []
        source_idx: list[int] = []
        ingest_seqs: list = []
        props_list: list[str] = []
        rev_vals: list = []
        plan_vals: list = []
        qty_vals: list = []

        for i in range(start, end):
            r0 = _lcg(i, 1)
            r1 = _lcg(i, 2)
            r2 = _lcg(i, 3)
            r3 = _lcg(i, 4)
            occurred_us = CLOCK_ANCHOR_US + i * OCCURRED_STEP_US
            received_us = occurred_us + 200_000 + (i % 300) * 1_000
            ev_ids.append(_event_id_bytes(i, occurred_us))
            occurred.append(occurred_us)
            received.append(received_us)
            type_idx.append(_weighted(EVENT_TYPE_WEIGHTS, r0))
            schema_vers.append(1 if (r1 % 4 == 0) else 0)
            format_vers.append(1)

            has_customer = (r2 % 100) >= 8
            user_idx = r3 % 10_000
            if has_customer:
                customer_ids.append(_customer_id_bytes(user_idx))
                external_ids.append(f"ext_{user_idx}" if ((r0 >> 8) % 10) < 7 else None)
                anonymous_ids.append(
                    f"anon_{user_idx}" if ((r1 >> 8) % 100) < 15 else None
                )
            else:
                customer_ids.append(None)
                external_ids.append(None)
                anonymous_ids.append(f"anon_{user_idx}")
            message_ids.append(f"msg_{i:010d}" if ((r2 >> 8) % 100) < 85 else None)
            source_idx.append(_weighted(SOURCE_WEIGHTS, (r3 >> 8) % 100))
            ingest_seqs.append(i + 1)

            device = DEVICES[(r0 >> 12) % len(DEVICES)]
            plan = PLANS[(r1 >> 12) % len(PLANS)]
            if (r2 >> 12) % 100 < 20:
                plan = None
            quantity = 1 + ((r3 >> 12) % 5)
            if (r3 >> 18) % 100 < 8:
                quantity = str(quantity)  # wrong type: must not be coerced
            rev_kind = (r0 >> 20) % 100
            if rev_kind < 55:
                revenue = 5 + ((r1 >> 16) % 40)  # int JSON number
            elif rev_kind < 92:
                revenue = 5.25 + ((r2 >> 16) % 40)  # non-integral float JSON number
            else:
                revenue = "n/a"  # wrong type: promoted column must be null

            small: dict = {
                "campaign": f"c{r3 % 500}",
                "device": device,
            }
            if distribution != "sparse":
                small["order_id"] = f"o{i:012x}"
                small["page_path"] = f"/p/{(r0 >> 4) % 5000}"
                small["product_id"] = f"pr{(r1 >> 4) % 2000:04d}"
                small["session_id"] = f"s{(r0 ^ r2) & 0xFFFFFFFF:08x}"
            else:
                small["product_id"] = f"pr{(r1 >> 4) % 2000:04d}"
            if plan is not None:
                small["plan"] = plan
            small["quantity"] = quantity
            small["revenue_usd"] = revenue
            if distribution != "sparse" and i % 50 == 0:
                small["_note"] = "café ☕"
            if distribution != "sparse" and i % 53 == 0:
                small["_quote"] = 'say "hi"'

            tmpl = templates[i % pool_len]
            small_json = json.dumps(
                small, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
            )
            base = small_json[:-1] + ',"zz_data":' + tmpl + "}"
            pad_len = target - len(base.encode("utf-8")) - len(',"pad":""')
            if pad_len < 0:
                raise RuntimeError(
                    f"base payload exceeds target {target} for {distribution} at i={i}: "
                    f"{len(base.encode('utf-8')) + 9}"
                )
            small["pad"] = "p" * pad_len
            raw_props = (
                json.dumps(
                    small,
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=False,
                    allow_nan=False,
                )[:-1]
                + ',"zz_data":'
                + tmpl
                + "}"
            )
            if len(raw_props.encode("utf-8")) != target:
                raise RuntimeError(f"payload size mismatch at i={i}")
            props_list.append(raw_props)

            if isinstance(revenue, (int, float)) and not isinstance(revenue, bool):
                rev_vals.append(float(revenue))
            else:
                rev_vals.append(None)
            plan_vals.append(plan if isinstance(plan, str) else None)
            qty_vals.append(quantity if isinstance(quantity, int) and not isinstance(quantity, bool) else None)

        arrays = [
            pa.array(ev_ids, type=pa.binary(16)),
            pa.array(occurred, type=pa.timestamp("us", tz="UTC")),
            pa.array(received, type=pa.timestamp("us", tz="UTC")),
            pa.DictionaryArray.from_arrays(
                pa.array(type_idx, type=pa.uint16()), type_dict
            ),
            pa.array(schema_vers, type=pa.uint16()),
            pa.array(format_vers, type=pa.uint16()),
            pa.array(customer_ids, type=pa.binary(16)),
            pa.array(external_ids, type=pa.utf8()),
            pa.array(anonymous_ids, type=pa.utf8()),
            pa.array(message_ids, type=pa.utf8()),
            pa.DictionaryArray.from_arrays(
                pa.array(source_idx, type=pa.uint8()), source_dict
            ),
            pa.array(ingest_seqs, type=pa.uint64()),
            pa.array(props_list, type=pa.utf8()),
            pa.array(rev_vals, type=pa.float64()),
            pa.array(plan_vals, type=pa.utf8()),
            pa.array(qty_vals, type=pa.int64()),
        ]
        yield pa.RecordBatch.from_arrays(arrays, schema=SCHEMA)


def table(distribution: str, count: int, batch_size: int = 65536) -> pa.Table:
    batches = list(iter_batches(distribution, count, batch_size))
    if not batches:
        return pa.Table.from_batches([], schema=SCHEMA)
    return pa.Table.from_batches(batches, schema=SCHEMA)


def _normalized_chunks(table_or_batch: pa.Table | pa.RecordBatch):
    if isinstance(table_or_batch, pa.Table):
        table_or_batch = table_or_batch.combine_chunks()
    for name_idx, field in enumerate(table_or_batch.schema):
        col = table_or_batch.column(name_idx)
        if pa.types.is_dictionary(field.type):
            norm_type = field.type.value_type
            chunks = col.chunks if isinstance(col, pa.ChunkedArray) else [col]
            for chunk in chunks:
                yield field.name, norm_type, chunk.cast(norm_type)
        else:
            chunks = col.chunks if isinstance(col, pa.ChunkedArray) else [col]
            for chunk in chunks:
                yield field.name, field.type, chunk


def _hash_chunk(hasher, name: str, dtype: pa.DataType, arr: pa.Array) -> None:
    hasher.update(name.encode("utf-8"))
    hasher.update(str(dtype).encode("utf-8"))
    hasher.update(len(arr).to_bytes(8, "big"))
    validity = arr.buffers()[0]
    if validity is None:
        hasher.update(b"V1")
    else:
        hasher.update(b"V0")
        hasher.update(validity.to_pybytes())
    if pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
        offsets = arr.buffers()[1]
        data = arr.buffers()[2]
        if offsets is not None:
            import numpy as np

            offs = np.frombuffer(offsets, dtype=np.int64 if pa.types.is_large_string(dtype) else np.int32)
            lengths = np.diff(offs)
            hasher.update(lengths.tobytes())
        if data is not None:
            hasher.update(data.to_pybytes())
    elif pa.types.is_fixed_size_binary(dtype):
        if arr.null_count == 0:
            data = arr.buffers()[1]
            if data is not None:
                hasher.update(data.to_pybytes())
        else:
            valid = arr.drop_null()
            for buf in valid.buffers()[1:]:
                if buf is not None:
                    hasher.update(buf.to_pybytes())
    elif pa.types.is_boolean(dtype) or dtype.bit_width != 8:
        # Bit-packed or sub-byte arrays: hash raw value buffer + bit width.
        data = arr.buffers()[1]
        if data is not None:
            hasher.update(data.to_pybytes())
    else:
        data = arr.buffers()[1]
        if arr.null_count == 0:
            if data is not None:
                hasher.update(data.to_pybytes())
        else:
            valid = arr.drop_null()
            for buf in valid.buffers()[1:]:
                if buf is not None:
                    hasher.update(buf.to_pybytes())


def logical_digest(table_or_batch, extra_batches=None) -> str:
    """Batch-boundary-independent logical digest over normalized Arrow columns."""
    h = hashlib.sha256()
    objects = [table_or_batch] if extra_batches is None else [table_or_batch, *extra_batches]
    for obj in objects:
        for name, dtype, arr in _normalized_chunks(obj):
            _hash_chunk(h, name, dtype, arr)
    return h.hexdigest()


def tables_logically_equal(a: pa.Table, b: pa.Table) -> bool:
    if a.num_rows != b.num_rows:
        return False
    if [f.name for f in a.schema] != [f.name for f in b.schema]:
        return False
    for idx, field in enumerate(a.schema):
        ca = a.column(idx)
        cb = b.column(idx)
        if pa.types.is_dictionary(field.type):
            ca = ca.cast(field.type.value_type)
            cb = cb.cast(field.type.value_type)
        elif ca.type != cb.type:
            return False
        if not ca.equals(cb):
            return False
    return True


def record_batches_logically_equal(a: pa.RecordBatch, b: pa.RecordBatch) -> bool:
    """Compare record batches by value, normalizing dictionary encodings."""
    if a.num_rows != b.num_rows:
        return False
    if [f.name for f in a.schema] != [f.name for f in b.schema]:
        return False
    for idx in range(a.num_columns):
        ca = a.column(idx)
        cb = b.column(idx)
        if pa.types.is_dictionary(ca.type):
            ca = ca.cast(ca.type.value_type)
        if pa.types.is_dictionary(cb.type):
            cb = cb.cast(cb.type.value_type)
        if ca.type != cb.type or not ca.equals(cb):
            return False
    return True
