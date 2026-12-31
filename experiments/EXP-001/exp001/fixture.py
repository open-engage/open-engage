"""Deterministic Parquet fixture generator for EXP-001 (typical ~1 KB events).

Schema and payload distribution follow the EXP-002 protocol in
docs/engineering/benchmarks/experimental-results.md: sparse (~256 B), typical
(~1 KB), verbose (~4 KB) payload distributions, promoted columns, fixed seed
and UTC time anchor. Rows are time-ordered across row groups (with small
jitter) so range predicates can prune row groups, matching sealed-block history.
"""

import datetime
import hashlib
import json
import os
import random

ANCHOR_UTC = "2026-12-01T00:00:00Z"
ANCHOR_DT = datetime.datetime(2026, 12, 1, 0, 0, 0)
SPAN_HOURS = 24
SPAN_US = SPAN_HOURS * 3600 * 1_000_000
ANCHOR_US = int(
    (ANCHOR_DT - datetime.datetime(1970, 1, 1)).total_seconds() * 1_000_000
)

EVENT_TYPES = [
    "product_viewed",
    "page_viewed",
    "checkout_started",
    "order_completed",
    "session_started",
]
EVENT_TYPE_WEIGHTS = [45, 20, 15, 12, 8]
SOURCE_TYPES = ["web", "mobile", "api"]
SOURCE_WEIGHTS = [70, 25, 5]
PAYLOAD_CLASSES = ["sparse", "typical", "verbose"]
PAYLOAD_TARGET_BYTES = {"sparse": 256, "typical": 1024, "verbose": 4096}

EVENT_COLUMNS = [
    "event_id",
    "occurred_at",
    "received_at",
    "event_type",
    "subject_key",
    "source",
    "schema_version",
    "message_id",
    "promoted_sku",
    "promoted_amount_cents",
    "properties",
]

SCHEMA = [
    ("event_id", "string"),
    ("occurred_at", "timestamp[us]"),
    ("received_at", "timestamp[us]"),
    ("event_type", "string"),
    ("subject_key", "string"),
    ("source", "string"),
    ("schema_version", "int32"),
    ("message_id", "string"),
    ("promoted_sku", "string"),
    ("promoted_amount_cents", "int64"),
    ("properties", "string"),
]

_PAD_SOURCE = ("0123456789abcdefghijklmnopqrstuvwxyz" * 200)


def _arrow_schema():
    import pyarrow as pa

    return pa.schema(
        [
            pa.field("event_id", pa.string(), nullable=False),
            pa.field("occurred_at", pa.timestamp("us"), nullable=False),
            pa.field("received_at", pa.timestamp("us"), nullable=False),
            pa.field("event_type", pa.string(), nullable=False),
            pa.field("subject_key", pa.string(), nullable=False),
            pa.field("source", pa.string(), nullable=False),
            pa.field("schema_version", pa.int32(), nullable=False),
            pa.field("message_id", pa.string(), nullable=False),
            pa.field("promoted_sku", pa.string(), nullable=True),
            pa.field("promoted_amount_cents", pa.int64(), nullable=True),
            pa.field("properties", pa.string(), nullable=False),
        ]
    )


def _properties(rng, size_class):
    target = PAYLOAD_TARGET_BYTES[size_class]
    prefix = (
        '{"path":"/p/%d","referrer":"https://example.com/r/%d",'
        '"ua":"Mozilla/5.0 Agent/%d","utm":{"source":"%s","medium":"cpc",'
        '"campaign":"camp-%d"},"pad":"'
        % (
            rng.randrange(10000),
            rng.randrange(500),
            rng.randrange(50),
            SOURCE_TYPES[0],
            rng.randrange(200),
        )
    )
    suffix = '"}'
    needed = max(0, target - len(prefix) - len(suffix))
    offset = rng.randrange(36)
    pad = (_PAD_SOURCE[offset:] + _PAD_SOURCE[:offset])[:needed]
    return prefix + pad + suffix


def _sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def generate_fixture(
    path,
    rows=1_000_000,
    seed=20261201,
    row_group_size=65536,
    compression="zstd",
):
    """Generate deterministic Parquet fixture and return its manifest."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    if rows <= 0:
        raise ValueError("rows must be positive")
    if row_group_size <= 0:
        raise ValueError("row_group_size must be positive")
    rng = random.Random(seed)
    n_profiles = max(1, rows // 10)
    step_us = SPAN_US / rows
    schema = _arrow_schema()
    writer = pq.ParquetWriter(path, schema, compression=compression)
    event_counts = {name: 0 for name in EVENT_TYPES}
    payload_counts = {name: 0 for name in PAYLOAD_CLASSES}
    payload_stats = {
        name: {"min": None, "max": None, "sum": 0} for name in PAYLOAD_CLASSES
    }
    try:
        for start in range(0, rows, row_group_size):
            stop = min(rows, start + row_group_size)
            event_id = []
            occurred = []
            received = []
            event_type = []
            subject = []
            source = []
            schema_version = []
            message_id = []
            promoted_sku = []
            promoted_amount = []
            properties = []
            for i in range(start, stop):
                et = rng.choices(EVENT_TYPES, weights=EVENT_TYPE_WEIGHTS, k=1)[0]
                event_counts[et] += 1
                src = rng.choices(SOURCE_TYPES, weights=SOURCE_WEIGHTS, k=1)[0]
                base_us = ANCHOR_US + int(round(i * step_us))
                jitter = int((rng.random() - 0.5) * step_us * 0.4)
                ts_us = min(ANCHOR_US + SPAN_US - 1, max(ANCHOR_US, base_us + jitter))
                late_us = rng.randrange(0, 5_000_000)
                r = rng.random()
                if r < 0.05:
                    cls = "sparse"
                elif r < 0.90:
                    cls = "typical"
                else:
                    cls = "verbose"
                prop = _properties(rng, cls)
                payload_counts[cls] += 1
                size = len(prop.encode("utf-8"))
                st = payload_stats[cls]
                st["min"] = size if st["min"] is None else min(st["min"], size)
                st["max"] = size if st["max"] is None else max(st["max"], size)
                st["sum"] += size
                if et in ("product_viewed", "checkout_started", "order_completed"):
                    sku = "SKU-%05d" % rng.randrange(5000)
                else:
                    sku = None
                if et in ("checkout_started", "order_completed") and rng.random() < 0.8:
                    amount = rng.randrange(500, 50000)
                else:
                    amount = None
                event_id.append("00000000-0000-7000-8000-%012x" % i)
                occurred.append(ts_us)
                received.append(ts_us + late_us)
                event_type.append(et)
                subject.append("subj-%06d" % rng.randrange(n_profiles))
                source.append(src)
                schema_version.append(1)
                message_id.append("msg-%08x-%010d" % (seed & 0xFFFFFFFF, i))
                promoted_sku.append(sku)
                promoted_amount.append(amount)
                properties.append(prop)
            table = pa.table(
                {
                    "event_id": event_id,
                    "occurred_at": pa.array(occurred, type=pa.timestamp("us")),
                    "received_at": pa.array(received, type=pa.timestamp("us")),
                    "event_type": event_type,
                    "subject_key": subject,
                    "source": source,
                    "schema_version": pa.array(schema_version, type=pa.int32()),
                    "message_id": message_id,
                    "promoted_sku": promoted_sku,
                    "promoted_amount_cents": pa.array(promoted_amount, type=pa.int64()),
                    "properties": properties,
                },
                schema=schema,
            )
            writer.write_table(table)
    finally:
        writer.close()

    payload_bytes = {}
    for cls in PAYLOAD_CLASSES:
        st = payload_stats[cls]
        count = payload_counts[cls]
        payload_bytes[cls] = {
            "min": st["min"],
            "max": st["max"],
            "mean": round(st["sum"] / count, 2) if count else None,
        }
    manifest = {
        "fixture_version": 1,
        "generator": "experiments/EXP-001/exp001/fixture.py",
        "filename": os.path.basename(path),
        "rows": rows,
        "seed": seed,
        "row_group_size": row_group_size,
        "compression": compression,
        "anchor_utc": ANCHOR_UTC,
        "span_hours": SPAN_HOURS,
        "n_profiles": n_profiles,
        "schema": [{"name": n, "type": t} for n, t in SCHEMA],
        "event_type_distribution": dict(zip(EVENT_TYPES, EVENT_TYPE_WEIGHTS)),
        "event_type_counts": event_counts,
        "source_distribution": dict(zip(SOURCE_TYPES, SOURCE_WEIGHTS)),
        "payload_class_counts": payload_counts,
        "payload_target_bytes": PAYLOAD_TARGET_BYTES,
        "payload_bytes": payload_bytes,
        "file_size_bytes": os.path.getsize(path),
        "sha256": _sha256_file(path),
    }
    manifest_path = os.path.splitext(path)[0] + "-manifest.json"
    with open(manifest_path, "w", encoding="utf-8") as handle:
        json.dump(manifest, handle, indent=2, sort_keys=True)
        handle.write("\n")
    return manifest


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Generate EXP-001 deterministic fixture")
    parser.add_argument("--out", required=True)
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--seed", type=int, default=20261201)
    parser.add_argument("--row-group-size", type=int, default=65536)
    args = parser.parse_args()
    m = generate_fixture(args.out, args.rows, args.seed, args.row_group_size)
    print(json.dumps(m, indent=2, sort_keys=True))
