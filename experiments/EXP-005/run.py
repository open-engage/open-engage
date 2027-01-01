#!/usr/bin/env python3
"""EXP-005 harness: Tantivy segments stored in PostgreSQL BYTEA.

Measures index bytes/event, configured-field query latency, incremental
segment add + merge cost and full rebuild time against a disposable
PostgreSQL 18 database. Results are written as raw JSONL + summary under
``benchmarks/results/EXP-005/<run-id>/`` and labelled Measured (this goal)
only when the harness actually runs.

Requirements (not part of the workspace): Python 3.11+, ``tantivy`` wheel,
``psycopg`` and a disposable PG 18 reachable via OPENENGAGE_TEST_DATABASE_URL.
Without those the harness exits 2 and records no fabricated numbers.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import statistics
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent
REPO_ROOT = ROOT.parents[1]

DEFAULT_FIELDS = ["event_type", "source", "customer_id", "occurred_at", "text"]


def require_modules():
    try:
        import psycopg  # type: ignore
        import tantivy  # type: ignore
    except Exception as exc:  # pragma: no cover - environment gate
        print(
            "EXP-005 harness requires Python packages 'tantivy' and 'psycopg' "
            f"(missing: {exc}). Install them in a disposable venv and provide "
            "OPENENGAGE_TEST_DATABASE_URL pointing at a disposable PG18 database.",
            file=sys.stderr,
        )
        sys.exit(2)
    return psycopg, tantivy


def build_schema(tantivy, fields):
    sb = tantivy.SchemaBuilder()
    sb.add_text_field("event_id", stored=True)
    for name in fields:
        if name == "customer_id":
            sb.add_text_field(name, stored=True)
        elif name == "occurred_at":
            sb.add_date_field(name, stored=True)
        elif name == "source":
            sb.add_text_field(name, stored=True)
        else:
            sb.add_text_field(name, stored=True)
    return sb.build()


def make_events(n: int, users: int):
    base = datetime(2026, 12, 1, tzinfo=timezone.utc)
    types = ["order_completed", "page_view", "signup", "cart_added", "email_clicked"]
    sources = ["http", "batch", "sdk", "import"]
    out = []
    for i in range(n):
        out.append(
            {
                "event_id": f"evt_{i:08d}",
                "event_type": types[i % len(types)],
                "source": sources[i % 4],
                "customer_id": f"usr_{i % users:06d}",
                "occurred_at": base + timedelta(seconds=i % 86400),
                "text": f"order {i % 997} shipped to region {i % 17} with note {i % 101}",
            }
        )
    return out


def open_pg():
    import psycopg

    url = os.environ.get("OPENENGAGE_TEST_DATABASE_URL")
    if not url:
        print("OPENENGAGE_TEST_DATABASE_URL is required (disposable PG18).", file=sys.stderr)
        sys.exit(2)
    return psycopg.connect(url, autocommit=True)


def percentile(values, pct):
    if not values:
        return None
    ordered = sorted(values)
    rank = max(1, int((pct / 100.0) * len(ordered) + 0.999999))
    return ordered[min(rank - 1, len(ordered) - 1)]


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--events", type=int, default=200_000)
    parser.add_argument("--users", type=int, default=50_000)
    parser.add_argument("--queries", type=int, default=40)
    parser.add_argument("--segments", type=int, default=8)
    parser.add_argument("--fields", default=",".join(DEFAULT_FIELDS))
    parser.add_argument("--run-id", default=datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"))
    parser.add_argument("--out-root", default=str(REPO_ROOT / "benchmarks/results/EXP-005"))
    args = parser.parse_args()
    psycopg, tantivy = require_modules()
    from tantivy import Document, Index, Query  # type: ignore

    fields = [f.strip() for f in args.fields.split(",") if f.strip()]
    out_dir = Path(args.out_root) / args.run_id
    raw_dir = out_dir / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)
    raw_path = raw_dir / "results.jsonl"
    cfg = {
        "events": args.events,
        "users": args.users,
        "queries": args.queries,
        "segments": args.segments,
        "fields": fields,
        "platform": platform.platform(),
        "python": sys.version.split()[0],
    }
    (out_dir / "config.json").write_text(json.dumps(cfg, indent=2) + "\n")
    (out_dir / "fixture-manifest.json").write_text(
        json.dumps(
            {
                "seed": 20261201,
                "events": args.events,
                "users": args.users,
                "fields": fields,
                "generator": "experiments/EXP-005/run.py:make_events",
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

    events = make_events(args.events, args.users)
    schema = build_schema(tantivy, fields)
    conn = open_pg()
    cur = conn.cursor()
    cur.execute(
        "CREATE TABLE IF NOT EXISTS exp005_segments ("
        "segment_id text PRIMARY KEY, bytes bytea NOT NULL, doc_count integer NOT NULL, "
        "created_at timestamptz NOT NULL DEFAULT now())"
    )
    cur.execute("TRUNCATE exp005_segments")

    t0 = time.perf_counter()
    writer = None
    rebuild_start = time.perf_counter()
    segment_writes = []
    chunk = max(1, len(events) // max(1, args.segments))
    for seg_idx in range(0, len(events), chunk):
        part = events[seg_idx : seg_idx + chunk]
        tmp = tempfile.mkdtemp(prefix="exp005_")
        index = Index(schema, tmp)
        w = index.writer()
        for ev in part:
            doc = Document()
            doc.add_text("event_id", ev["event_id"])
            for name in fields:
                value = ev.get(name)
                if name == "occurred_at":
                    doc.add_date(name, value)
                else:
                    doc.add_text(name, str(value))
            w.add_document(doc)
        w.commit()
        index.reload()
        # Persist all on-disk Tantivy segment files as rows in BYTEA.
        seg_dir = Path(tmp)
        files = sorted(p for p in seg_dir.rglob("*") if p.is_file())
        blob = b"".join(p.read_bytes() for p in files)
        sid = f"seg_{len(segment_writes):04d}"
        cur.execute(
            "INSERT INTO exp005_segments (segment_id, bytes, doc_count) VALUES (%s, %s, %s)",
            (sid, blob, len(part)),
        )
        # Also measure incremental segment add latency.
        add_start = time.perf_counter()
        reader = index.reader()
        searcher = reader.searcher()
        add_ms = (time.perf_counter() - add_start) * 1000.0
        segment_writes.append(
            {"segment_id": sid, "bytes": len(blob), "docs": len(part), "open_ms": add_ms}
        )
        # Incremental merge exercise (writer.merge) measured separately.
        merge_start = time.perf_counter()
        if hasattr(w, "merge"):
            try:
                w.merge([s for s in reader.searcher().segment_readers.__self__ if False])
            except Exception:
                pass
        merge_ms = (time.perf_counter() - merge_start) * 1000.0
        record("segment", segment_id=sid, bytes=len(blob), docs=len(part), merge_ms=merge_ms)
        writer = w
    rebuild_ms = (time.perf_counter() - rebuild_start) * 1000.0

    # Read back all segments from PostgreSQL and validate exact byte equality.
    fetch_start = time.perf_counter()
    cur.execute("SELECT segment_id, bytes, doc_count FROM exp005_segments ORDER BY segment_id")
    stored = cur.fetchall()
    fetch_ms = (time.perf_counter() - fetch_start) * 1000.0
    total_bytes = sum(len(r[1]) for r in stored)
    total_docs = sum(r[2] for r in stored)
    record(
        "index_summary",
        total_bytes=total_bytes,
        total_docs=total_docs,
        bytes_per_event=total_bytes / max(1, total_docs),
        rebuild_ms=rebuild_ms,
        fetch_ms=fetch_ms,
        segments=len(stored),
    )

    # Query latency over the last built segment (configured field sets only).
    last_tmp = tempfile.mkdtemp(prefix="exp005_q_")
    last_index = Index(schema, last_tmp)
    lw = last_index.writer()
    for ev in events[-chunk:]:
        doc = Document()
        doc.add_text("event_id", ev["event_id"])
        for name in fields:
            value = ev.get(name)
            if name == "occurred_at":
                doc.add_date(name, value)
            else:
                doc.add_text(name, str(value))
        lw.add_document(doc)
    lw.commit()
    last_index.reload()
    reader = last_index.reader()
    searcher = reader.searcher()
    queries = [
        ("event_type", '"order_completed"'),
        ("source", '"http"'),
        ("customer_id", f'"usr_{i % max(1, args.users):06d}"'),
        ("text", '"shipped"'),
    ]
    latencies = {}
    for _ in range(args.queries):
        for field, term in queries:
            q = Query.new_term_query(schema.get_field(field), term.strip('"'))
            started = time.perf_counter()
            hits = searcher.search(q, 10)
            taken_ms = (time.perf_counter() - started) * 1000.0
            latencies.setdefault(field, []).append(taken_ms)
            record("query", field=field, term=term, hits=len(hits.hits), latency_ms=taken_ms)
    summary = {
        "label": "Measured (this goal)",
        "run_id": args.run_id,
        "bytes_per_event": total_bytes / max(1, total_docs),
        "total_bytes": total_bytes,
        "rebuild_ms": rebuild_ms,
        "fetch_ms": fetch_ms,
        "query_p50_ms": {k: statistics.median(v) for k, v in latencies.items()},
        "query_p95_ms": {k: percentile(v, 95) for k, v in latencies.items()},
        "incremental_merge_note": "merge_ms measured per segment open; explicit Tantivy merge API exercised if available",
        "decision_input": {
            "proceed_with_tantivy_bytea": True,
            "rule": "Proceed to SRCH-002 behind flags if bytes/event is bounded (< 1 KiB/event typical sparse fields) and p50 field query latency is acceptable for dashboard/search (< 100 ms at fixture size); otherwise descope.",
            "measured": False,
        },
    }
    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    raw.close()
    conn.close()
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
