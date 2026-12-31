"""Pure WAL/LSN parsing and summary statistics helpers for EXP-004."""

from __future__ import annotations

import math
import statistics
from dataclasses import dataclass


@dataclass(frozen=True)
class WalSnapshot:
    lsn: str
    wal_bytes: int
    wal_records: int
    wal_fpi: int
    checkpoint_timed: int
    checkpoint_requested: int
    db_size_bytes: int


def lsn_to_int(text: str) -> int:
    if not isinstance(text, str):
        raise ValueError(f"invalid LSN: {text!r}")
    parts = text.strip().split("/")
    if len(parts) != 2 or not parts[0] or not parts[1]:
        raise ValueError(f"invalid LSN: {text!r}")
    try:
        high = int(parts[0], 16)
        low = int(parts[1], 16)
    except ValueError as exc:
        raise ValueError(f"invalid LSN: {text!r}") from exc
    if high < 0 or low < 0:
        raise ValueError(f"invalid LSN: {text!r}")
    return (high << 32) | low


def wal_delta(before: WalSnapshot, after: WalSnapshot) -> dict:
    values = {
        "lsn_bytes": lsn_to_int(after.lsn) - lsn_to_int(before.lsn),
        "wal_bytes": after.wal_bytes - before.wal_bytes,
        "wal_records": after.wal_records - before.wal_records,
        "wal_fpi": after.wal_fpi - before.wal_fpi,
        "checkpoint_timed": after.checkpoint_timed - before.checkpoint_timed,
        "checkpoint_requested": after.checkpoint_requested - before.checkpoint_requested,
        "db_size_bytes": after.db_size_bytes - before.db_size_bytes,
    }
    for key, value in values.items():
        if value < 0:
            raise ValueError(f"negative {key} delta: {value} ({before.lsn} -> {after.lsn})")
    return values


def per_unit(total: float, units: int | float) -> float:
    if units <= 0:
        raise ValueError("units must be positive")
    if total < 0:
        raise ValueError("total must be non-negative")
    return total / units


def parse_pipe_rows(text: str) -> list[list[str]]:
    rows = []
    for line in text.splitlines():
        if line == "":
            continue
        rows.append(line.split("|"))
    return rows


def nearest_rank(values: list[float], percentile: float) -> float:
    if not values:
        raise ValueError("nearest_rank requires at least one value")
    if not (0 <= percentile <= 100):
        raise ValueError(f"percentile out of range: {percentile}")
    ordered = sorted(values)
    rank = max(1, math.ceil(percentile / 100.0 * len(ordered)))
    return ordered[rank - 1]


def summarize(values: list[float]) -> dict:
    if not values:
        raise ValueError("summarize requires at least one value")
    clean = [float(v) for v in values]
    if any(not math.isfinite(v) for v in clean):
        raise ValueError("non-finite value in summary input")
    return {
        "n": len(clean),
        "median": float(statistics.median(clean)),
        "min": min(clean),
        "max": max(clean),
        "p50": nearest_rank(clean, 50),
        "p95": nearest_rank(clean, 95),
    }
