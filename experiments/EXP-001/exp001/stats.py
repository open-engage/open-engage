"""Nearest-rank latency statistics (methodology §4)."""

import math


def nearest_rank_percentile(values, p):
    if not values:
        raise ValueError("nearest_rank_percentile requires at least one value")
    ordered = sorted(float(v) for v in values)
    if p <= 0:
        return ordered[0]
    if p >= 100:
        return ordered[-1]
    rank = math.ceil(p / 100.0 * len(ordered))
    return ordered[max(rank, 1) - 1]


def summarize(values):
    if not values:
        raise ValueError("summarize requires at least one value")
    ordered = sorted(float(v) for v in values)
    return {
        "n": len(ordered),
        "min_ms": ordered[0],
        "p50_ms": nearest_rank_percentile(ordered, 50),
        "p95_ms": nearest_rank_percentile(ordered, 95),
        "max_ms": ordered[-1],
        "mean_ms": round(sum(ordered) / len(ordered), 4),
        "samples_ms": ordered,
    }
