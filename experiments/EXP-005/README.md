# EXP-005 — Tantivy segments in PostgreSQL

Harness: `run.py` (disposable PG 18 + Python `tantivy`/`psycopg`).

Run (disposable DB only):

```bash
OPENENGAGE_TEST_DATABASE_URL=postgres://openengage@localhost:5433/postgres \
  python3 experiments/EXP-005/run.py --events 200000 --users 50000
```

Writes `config.json`, `fixture-manifest.json`, `raw/results.jsonl` and
`summary.json` under `benchmarks/results/EXP-005/<run-id>/`.

Status: **harness implemented; measurement deferred** in the code-first
implementation pass (packages `tantivy`/`psycopg` are not present in this
environment). No numbers are recorded or fabricated. Provisional decision
input: proceed with SRCH-002 behind feature flags (Tantivy in BYTEA) and
re-run this harness before lifting experiment gating. Thresholds: bounded
bytes/event (<1 KiB sparse typical) and field-query p50 under 100 ms at the
fixture size; merge/rebuild/fetch latencies published alongside.
