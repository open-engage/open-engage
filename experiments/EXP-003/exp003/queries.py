"""Query classes, filter spec and aggregate semantics for EXP-003."""

from __future__ import annotations

import math

import pyarrow as pa
import pyarrow.compute as pc

from . import fixture

NARROW_COLUMNS = ["occurred_at", "event_type", "promoted_revenue_usd"]
WIDE_COLUMNS = list(fixture.SCHEMA.names)
QUERY_CLASSES = [
    "narrow_projection",
    "wide_projection",
    "narrow_filtered_aggregate",
]
_COLUMNS = {
    "narrow_projection": NARROW_COLUMNS,
    "wide_projection": WIDE_COLUMNS,
    "narrow_filtered_aggregate": NARROW_COLUMNS,
}


def columns_for(query_class: str) -> list[str]:
    try:
        return list(_COLUMNS[query_class])
    except KeyError as exc:
        raise ValueError(f"unknown query class: {query_class}") from exc


def filter_spec(base_index: int = 0, total_rows: int = 1000) -> dict:
    if total_rows < 4:
        raise ValueError("total_rows must be >= 4 for the window filter")
    gte_idx = base_index + total_rows // 4
    lt_idx = base_index + (3 * total_rows) // 4
    return {
        "event_type": "order_completed",
        "occurred_at_gte_us": fixture.CLOCK_ANCHOR_US + gte_idx * fixture.OCCURRED_STEP_US,
        "occurred_at_lt_us": fixture.CLOCK_ANCHOR_US + lt_idx * fixture.OCCURRED_STEP_US,
    }


def compute_aggregate(table: pa.Table, spec: dict) -> dict:
    """Count/sum matching rows; chunk-boundary independent via combine_chunks."""
    if table.num_rows == 0:
        return {"count": 0, "revenue_rows": 0, "sum_revenue_usd": 0.0}
    t = table.combine_chunks()
    event_type = t.column("event_type")
    if pa.types.is_dictionary(event_type.type):
        event_type = event_type.cast(pa.utf8())
    occurred = t.column("occurred_at").cast(pa.int64())
    mask = pc.and_(
        pc.equal(event_type, pa.scalar(spec["event_type"], type=pa.utf8())),
        pc.and_(
            pc.greater_equal(occurred, pa.scalar(spec["occurred_at_gte_us"], type=pa.int64())),
            pc.less(occurred, pa.scalar(spec["occurred_at_lt_us"], type=pa.int64())),
        ),
    )
    filtered = t.filter(mask)
    revenue = filtered.column("promoted_revenue_usd")
    values = [v for v in revenue.to_pylist() if v is not None]
    return {
        "count": filtered.num_rows,
        "revenue_rows": len(values),
        "sum_revenue_usd": math.fsum(values),
    }


def aggregate_matches(a: dict, b: dict) -> bool:
    if a.get("count") != b.get("count"):
        return False
    if a.get("revenue_rows") != b.get("revenue_rows"):
        return False
    return math.isclose(
        float(a.get("sum_revenue_usd", 0.0)),
        float(b.get("sum_revenue_usd", 0.0)),
        rel_tol=1e-12,
        abs_tol=1e-9,
    )
