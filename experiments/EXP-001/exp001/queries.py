"""Identical SQL query set and pyarrow reference results for EXP-001.

All queries execute the exact same SQL text on both engines (DuckDB exposes
the Parquet file through a view named `events`; DataFusion registers it as a
table named `events`). Timestamps are naive UTC microseconds by fixture
convention, so timestamp literals are portable across both engines.
"""

import datetime

REFERENCE_COLUMNS = [
    "event_id",
    "occurred_at",
    "event_type",
    "promoted_amount_cents",
]

QUERIES = [
    {
        "name": "projection_narrow",
        "kind": "projection + equality + sort/limit",
        "sql": (
            "SELECT event_id, occurred_at FROM events "
            "WHERE event_type = 'order_completed' "
            "ORDER BY occurred_at, event_id LIMIT 100"
        ),
        "has_predicate": True,
        "expects_row_group_pruning": False,
        "required_columns": ["event_id", "occurred_at"],
    },
    {
        "name": "predicate_range",
        "kind": "predicate range (occurred_at)",
        "sql": (
            "SELECT count(*) AS n FROM events "
            "WHERE occurred_at >= TIMESTAMP '2026-12-01 06:00:00' "
            "AND occurred_at < TIMESTAMP '2026-12-01 07:00:00'"
        ),
        "has_predicate": True,
        "expects_row_group_pruning": True,
        "required_columns": ["occurred_at"],
    },
    {
        "name": "predicate_equality",
        "kind": "predicate equality (event_type)",
        "sql": (
            "SELECT count(*) AS n FROM events "
            "WHERE event_type = 'order_completed'"
        ),
        "has_predicate": True,
        "expects_row_group_pruning": False,
        "required_columns": ["event_type"],
    },
    {
        "name": "aggregation_group_by",
        "kind": "aggregation/group-by",
        "sql": (
            "SELECT event_type, count(*) AS n, min(occurred_at) AS first_seen, "
            "max(occurred_at) AS last_seen FROM events "
            "GROUP BY event_type ORDER BY event_type"
        ),
        "has_predicate": False,
        "expects_row_group_pruning": False,
        "required_columns": ["event_type", "occurred_at"],
    },
    {
        "name": "sort_limit",
        "kind": "sort + limit",
        "sql": (
            "SELECT event_id, occurred_at, event_type FROM events "
            "ORDER BY occurred_at DESC, event_id ASC LIMIT 100"
        ),
        "has_predicate": False,
        "expects_row_group_pruning": False,
        "required_columns": ["event_id", "occurred_at", "event_type"],
    },
    {
        "name": "narrow_filtered_aggregate",
        "kind": "projection + range/equality predicate + aggregate",
        "sql": (
            "SELECT sum(promoted_amount_cents) AS revenue_cents FROM events "
            "WHERE event_type = 'order_completed' "
            "AND occurred_at >= TIMESTAMP '2026-12-01 12:00:00' "
            "AND occurred_at < TIMESTAMP '2026-12-01 18:00:00'"
        ),
        "has_predicate": True,
        "expects_row_group_pruning": True,
        "required_columns": ["promoted_amount_cents", "event_type", "occurred_at"],
    },
]


def _ts_us(value):
    if value is None:
        return None
    if isinstance(value, datetime.datetime):
        delta = value - datetime.datetime(1970, 1, 1)
        return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds
    return int(value)


def _pyarrow_table(path):
    import pyarrow.parquet as pq

    return pq.read_table(path, columns=REFERENCE_COLUMNS)


def reference_results(parquet_path):
    """Compute expected canonical results independently with pyarrow."""
    import pyarrow as pa
    import pyarrow.compute as pc

    table = _pyarrow_table(parquet_path)
    ev = table.column("event_type")
    ts = table.column("occurred_at")
    t06 = pa.scalar(datetime.datetime(2026, 12, 1, 6, 0, 0), type=pa.timestamp("us"))
    t07 = pa.scalar(datetime.datetime(2026, 12, 1, 7, 0, 0), type=pa.timestamp("us"))
    t12 = pa.scalar(datetime.datetime(2026, 12, 1, 12, 0, 0), type=pa.timestamp("us"))
    t18 = pa.scalar(datetime.datetime(2026, 12, 1, 18, 0, 0), type=pa.timestamp("us"))
    order_mask = pc.equal(ev, "order_completed")
    results = {}

    # projection_narrow
    narrow = table.filter(order_mask).select(["event_id", "occurred_at"])
    narrow = narrow.sort_by([("occurred_at", "ascending"), ("event_id", "ascending")])
    narrow = narrow.slice(0, 100)
    results["projection_narrow"] = [
        [row["event_id"], _ts_us(row["occurred_at"])]
        for row in narrow.to_pylist()
    ]

    # predicate_range
    range_mask = pc.and_(
        pc.greater_equal(ts, t06), pc.less(ts, t07)
    )
    results["predicate_range"] = [
        [int(pc.sum(pc.cast(range_mask, pa.int64())).as_py() or 0)]
    ]

    # predicate_equality
    results["predicate_equality"] = [
        [int(pc.sum(pc.cast(order_mask, pa.int64())).as_py() or 0)]
    ]

    # aggregation_group_by
    agg = table.group_by("event_type").aggregate(
        [
            ("occurred_at", "count"),
            ("occurred_at", "min"),
            ("occurred_at", "max"),
        ]
    ).sort_by([("event_type", "ascending")])
    results["aggregation_group_by"] = [
        [
            row["event_type"],
            int(row["occurred_at_count"]),
            _ts_us(row["occurred_at_min"]),
            _ts_us(row["occurred_at_max"]),
        ]
        for row in agg.to_pylist()
    ]

    # sort_limit
    sorted_table = table.select(["event_id", "occurred_at", "event_type"]).sort_by(
        [("occurred_at", "descending"), ("event_id", "ascending")]
    )
    sorted_table = sorted_table.slice(0, 100)
    results["sort_limit"] = [
        [row["event_id"], _ts_us(row["occurred_at"]), row["event_type"]]
        for row in sorted_table.to_pylist()
    ]

    # narrow_filtered_aggregate
    amount = table.column("promoted_amount_cents")
    narrow_mask = pc.and_(
        order_mask, pc.and_(pc.greater_equal(ts, t12), pc.less(ts, t18))
    )
    filtered_amount = pc.filter(amount, narrow_mask)
    total = pc.sum(filtered_amount).as_py()
    results["narrow_filtered_aggregate"] = [[int(total) if total is not None else None]]

    return results
