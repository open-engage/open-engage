# EXP-006 — Roaring bitmap segmentation cost

Harness: `run.py` (numpy + `pyroaring`, optional `psycopg` SQL comparison on
disposable PG 18).

```bash
OPENENGAGE_TEST_DATABASE_URL=postgres://openengage@localhost:5433/postgres \
  python3 experiments/EXP-006/run.py --runs 7
```

Writes `config.json`, `raw/results.jsonl`, `summary.json` under
`benchmarks/results/EXP-006/<run-id>/`.

Status: **harness implemented; measurement deferred** in the code-first
implementation pass (`pyroaring` not installed here). No fabricated numbers.
Provisional decision input: keep SQL/columnar as planner default; optional
bitmap strategy (SEG-003) remains experiment-gated behind a flag and should
be revisited after this harness runs. Recommendation threshold: adopt bitmap
default only if intersection p50 beats SQL/columnar at high cardinality by a
material margin while bounded memory per user stays acceptable.
