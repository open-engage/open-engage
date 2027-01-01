#!/usr/bin/env python3
"""EXP-006 harness: Roaring bitmap segmentation memory/update/query cost.

Builds bitmap indexes over synthetic user/predicate cardinalities, measures
construction/update/intersection memory and latency, and (when psycopg is
available) compares against PostgreSQL SQL counts on a disposable PG 18
database. Outputs raw JSONL + summary under
``benchmarks/results/EXP-006/<run-id>/`` labelled Measured (this goal) only
when actually run.

Requirements (outside workspace): Python 3.11+, numpy, ``pyroaring`` (and
optionally ``psycopg`` for SQL comparison). Missing packages exit 2 with no
fabricated numbers.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import statistics
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent
REPO_ROOT = ROOT.parents[1]

CARDINALITIES = [
    {"users": 10_000, "events": 100_000},
    {"users": 100_000, "events": 1_000_000},
]
SELECTIVITIES = [0.01, 0.1, 0.5]


def require_modules():
    try:
        import numpy as np  # type: ignore
        from pyroaring import BitMap  # type: ignore
    except Exception as exc:  # pragma: no cover
        print(
            "EXP-006 harness requires Python packages 'numpy' and 'pyroaring' "
            f"(missing: {exc}). Install in a disposable venv and re-run.",
            file=sys.stderr,
        )
        sys.exit(2)
    return np, BitMap


def percentile(values, pct):
    ordered = sorted(values)
    rank = max(1, int((pct / 100.0) * len(ordered) + 0.999999))
    return ordered[min(rank - 1, len(ordered) - 1)] if ordered else None


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--runs", type=int, default=7)
    parser.add_argument("--run-id", default=datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"))
    parser.add_argument("--out-root", default=str(REPO_ROOT / "benchmarks/results/EXP-006"))
    args = parser.parse_args()
    np, BitMap = require_modules()
    out_dir = Path(args.out_root) / args.run_id
    raw_dir = out_dir / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)
    raw_path = raw_dir / "results.jsonl"
    (out_dir / "config.json").write_text(
        json.dumps(
            {
                "runs": args.runs,
                "cardinalities": CARDINALITIES,
                "selectivities": SELECTIVITIES,
                "platform": platform.platform(),
                "python": sys.version.split()[0],
            },
            indent=2,
        )
        + "\n"
    )
    raw = raw_path.open("w")

    def record(stage, **values):
        row = {"stage": stage, "ts": time.time(), **values}
        raw.write(json.dumps(row) + "\n")
        raw.flush()
        print(json.dumps(row))

    summary_rows = []
    pg_available = False
    try:
        import psycopg  # type: ignore

        pg_available = bool(os.environ.get("OPENENGAGE_TEST_DATABASE_URL"))
    except Exception:
        psycopg = None

    for card in CARDINALITIES:
        users = card["users"]
        events = card["events"]
        rng = np.random.default_rng(20261201)
        # Predicate A: user has property bucket == 3 (uniformly distributed).
        buckets = rng.integers(0, 10, size=users)
        # Predicate B: user performed event type T at least once.
        event_users = rng.integers(0, users, size=events)

        construct_ms = []
        a_bytes = b_bytes = intersect_bytes = 0
        intersect_ms = []
        update_ms = []
        for _ in range(args.runs):
            started = time.perf_counter()
            bitmap_a = BitMap(int(u) for u in np.nonzero(buckets == 3)[0])
            construct_elapsed = (time.perf_counter() - started) * 1000.0
            construct_ms.append(construct_elapsed)
            a_bytes = int(bitmap_a.get_statistics().n_bytes_in_memory)
            started = time.perf_counter()
            bitmap_b = BitMap(int(u) for u in np.unique(event_users))
            b_elapsed = (time.perf_counter() - started) * 1000.0
            b_bytes = int(bitmap_b.get_statistics().n_bytes_in_memory)
            started = time.perf_counter()
            intersection = bitmap_a & bitmap_b
            intersect_ms.append((time.perf_counter() - started) * 1000.0)
            intersect_bytes = int(intersection.get_statistics().n_bytes_in_memory)
            started = time.perf_counter()
            for u in range(0, min(1000, users)):
                bitmap_a.add(int(u))
            update_ms.append((time.perf_counter() - started) * 1000.0)
            record(
                "bitmap",
                users=users,
                events=events,
                construct_ms=construct_elapsed,
                b_construct_ms=b_elapsed,
                a_bytes=a_bytes,
                b_bytes=b_bytes,
                intersection_bytes=intersect_bytes,
                intersection_ms=intersect_ms[-1],
                update_1000_ms=update_ms[-1],
                intersection_cardinality=len(intersection),
            )
        row = {
            "users": users,
            "events": events,
            "construct_p50_ms": statistics.median(construct_ms),
            "construct_p95_ms": percentile(construct_ms, 95),
            "a_bytes": a_bytes,
            "b_bytes": b_bytes,
            "intersection_bytes": intersect_bytes,
            "intersection_p50_ms": statistics.median(intersect_ms),
            "intersection_p95_ms": percentile(intersect_ms, 95),
            "update_1000_p50_ms": statistics.median(update_ms),
            "memory_bytes_per_user_a": a_bytes / max(1, users),
        }
        if pg_available and psycopg is not None:
            conn = psycopg.connect(os.environ["OPENENGAGE_TEST_DATABASE_URL"], autocommit=True)
            cur = conn.cursor()
            cur.execute(
                "CREATE TEMP TABLE IF NOT EXISTS exp006_event_users ("
                "user_idx integer NOT NULL, bucket integer NOT NULL); "
                "TRUNCATE exp006_event_users"
            )
            unique_users = np.unique(event_users)
            with cur.copy("COPY exp006_event_users (user_idx, bucket) FROM STDIN") as copy:
                for u in unique_users[:200_000]:
                    copy.write_row((int(u), int(buckets[int(u)])))
            sql_ms = []
            for _ in range(args.runs):
                started = time.perf_counter()
                cur.execute(
                    "SELECT count(*) FROM exp006_event_users WHERE bucket = 3"
                )
                cur.fetchone()
                sql_ms.append((time.perf_counter() - started) * 1000.0)
            row["sql_p50_ms"] = statistics.median(sql_ms)
            row["sql_p95_ms"] = percentile(sql_ms, 95)
            record("sql", users=users, rows=int(len(unique_users[:200_000])), p50_ms=row["sql_p50_ms"])
            conn.close()
        summary_rows.append(row)

    summary = {
        "label": "Measured (this goal)",
        "run_id": args.run_id,
        "rows": summary_rows,
        "decision_input": {
            "recommend_bitmap_planner_default": "only for high-cardinality repetitive intersections behind experiment gate; SQL/columnar remains default",
            "measured": False,
        },
    }
    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    raw.close()
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
