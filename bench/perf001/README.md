# PERF-001 capacity benchmark harness

`run.py` drives a release-build `openengage` server over HTTP with synthetic
payloads (single/batch/duplicate/invalid ingest plus reporting reads), scrapes
`/metrics`, and writes raw per-request results, metrics samples, summary and
environment/config manifest under `benchmarks/results/PERF-001/<run-id>/`.

```bash
# target: PostgreSQL 18 + release binary with synchronous_commit=on
OPENENGAGE_BENCH_API_KEY=... OPENENGAGE_BENCH_COMMIT="$(git rev-parse HEAD)" \
  python3 bench/perf001/run.py --base-url http://127.0.0.1:8080 --duration 60 --concurrency 16
# bounded smoke subset
python3 bench/perf001/run.py --smoke --duration 5 --concurrency 4
```

Requires a running target and API key; exits 2/3 loudly on unhealthy target or
5xx errors, writes `failure.json` on precheck failure. No fabricated numbers:
full measurement runs are deferred to final verification in the code-first pass.
