# EXP-003 artifacts — whole-block BYTEA vs column chunks (`20261231T185750Z`)

All quantitative results in this directory are **Measured (this goal)** on a disposable
PostgreSQL 18 container, synthetic deterministic fixture, single host, warm cache.

## Contents

- `config.json` — run configuration, environment, harness source hashes
- `fixture-manifest.json` — schema, block/chunk SHA-256, sizes, expected digests and aggregate
- `raw/measures.jsonl` — per-sample phase timings and byte counts
- `raw/loads.jsonl` — per-run fresh-schema load/storage statistics
- `raw/checks.jsonl` — correctness and failure-injection checks
- `raw/memory.jsonl` — fresh-subprocess peak RSS probes
- `raw/query-plans.txt` — `EXPLAIN (ANALYZE, BUFFERS)` output
- `raw/unit-tests.log` — unit/integration test output
- `summary.json` / `summary.md` — derived summary and decision facts
- `SHA256SUMS` — artifact checksums

## Reproduce

```sh
OPENENGAGE_PG18_CONTAINER=oe-pg18-exp003 OPENENGAGE_PG18_PORT=55455 \
  bash bench/postgres18/disposable.sh up
cd "$(git rev-parse --show-toplevel)" && python3 experiments/EXP-003/run.py --out-dir benchmarks/results/EXP-003/20261231T185750Z --runs 5 --samples 11 --block-rows 100000 --blocks-per-dataset 2 --row-group-size 65536 --payload-classes reference,typical --pg-container oe-pg18-exp003 --pg-port 55455
OPENENGAGE_PG18_CONTAINER=oe-pg18-exp003 OPENENGAGE_PG18_PORT=55455 \
  bash bench/postgres18/disposable.sh down
```

## Decision

**adopt per-column chunks (chunking condition met): narrow queries exceed the measured slowdown/transfer threshold and chunked latency is materially lower**

## Limitations

- Synthetic deterministic fixture (seed 20261231); JSON payload templates compress well and absolute bytes/timings are not a production capacity guarantee (R-19).
- Single host and loopback TCP against a disposable PostgreSQL 18.7 container (shared_buffers=128MB); warm-cache only after one warmup per variant; connection setup excluded; no network/storage latency, cold cache or concurrency measurements; EXPLAIN BUFFERS plans record shared hit/read.
- Chunked layout stores each column as a valid single-column Parquet file (own footer/schema metadata/row groups), not raw Parquet column-chunk byte ranges; per-file overhead is included and may disadvantage chunking versus a single-file chunk-splitting format.
- PyArrow 24.0.0 Parquet writer/reader used, not the Rust parquet 60.3.0 FMT-002 codec; PyArrow schema fingerprint is SHA-256 of PyArrow schema serialization (not byte-equal to the Rust Arrow fingerprint); page checksum writer/reader support differs from the Rust 60.3.0 page-CRC writer limitation.
- No FMT-003 manifest or STO-002/STO-003/STO-004 store implementation; tables/SQL are experiment-only; custom minimal Python PostgreSQL v3 wire client over loopback is used because the host has no psql/libpq packages and docker exec psql startup (~60-80 ms) would dominate narrow queries; run 1 cross-checked server-side sha256 via psql.sh.
- STORAGE EXTERNAL avoids double TOAST compression; table/TOAST/index/manifest bytes are reported; WAL, compaction and rewrite amplification of chunked rows are not measured here (EXP-004 scope).
- 5 independent runs x 11 samples per variant (one untimed warmup per variant); nearest-rank percentiles over n=55 pooled samples (p99 equals max below n=100); memory probes run post-timing in fresh subprocesses and measure peak RSS including Python/PyArrow baseline.
- Fixture is encoded once deterministically to a temp cache (hashes verified on every fresh-schema binary COPY load); each run reloads both layouts and drops its schema; temp directory and disposable container are removed after the run; no production data/secrets.
- The filtered aggregate is a client-side window filter/sum after fetching the required columns/blocks; no server-side aggregate or row-group pruning is applied beyond selecting needed chunk rows.
