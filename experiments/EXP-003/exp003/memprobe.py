"""Fresh-subprocess peak-RSS probe for EXP-003 variants (and import baseline)."""

from __future__ import annotations

import argparse
import json
import resource
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def peak_rss_bytes() -> int:
    raw = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return raw if sys.platform == "darwin" else raw * 1024


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="EXP-003 fresh-process memory probe")
    parser.add_argument("--baseline", action="store_true")
    parser.add_argument("--manifest", required=True)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=55455)
    parser.add_argument("--user", default="openengage")
    parser.add_argument("--password", default="oe_test_pass")
    parser.add_argument("--database", default="postgres")
    parser.add_argument("--schema")
    parser.add_argument("--layout")
    parser.add_argument("--dataset")
    parser.add_argument("--query-class")
    args = parser.parse_args(argv)

    from exp003 import codec, fixture, measure, pgwire, queries, store  # noqa: F401

    manifest = json.loads(Path(args.manifest).read_text(encoding="utf-8"))
    if args.baseline:
        print(
            json.dumps(
                {
                    "kind": "baseline",
                    "rss_bytes": peak_rss_bytes(),
                    "python": sys.version.split()[0],
                }
            )
        )
        return 0
    for required in ("schema", "layout", "dataset", "query_class"):
        if not getattr(args, required):
            parser.error(f"--{required.replace('_', '-')} is required for a variant probe")
    conn = pgwire.PgConnection(
        host=args.host,
        port=args.port,
        user=args.user,
        password=args.password,
        database=args.database,
    ).connect()
    try:
        outcome = measure.run_query(
            conn, args.schema, args.layout, args.dataset, args.query_class, manifest
        )
        result = {
            "kind": "variant",
            "layout": args.layout,
            "dataset": args.dataset,
            "query_class": args.query_class,
            "bytes_fetched": outcome.bytes_fetched,
            "checksum_count": outcome.checksum_count,
            "total_ms": outcome.total_ms,
            "rss_bytes": peak_rss_bytes(),
        }
    finally:
        conn.close()
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
