# EXP-001 — DataFusion vs DuckDB analytics engine bake-off (20261231T162427Z)

**Status:** complete — **Measured (this goal)**; artifacts in `benchmarks/results/EXP-001/20261231T162427Z/`.

## Question

Which embedded analytics engine should execute historical analytics over immutable Parquet blocks (ADR-008): Apache DataFusion or DuckDB?

## Hypothesis

Both engines compute identical results over the same deterministic Parquet fixture; DataFusion's shared Arrow/Parquet representation, custom TableProvider, async streaming, memory pools and cancellation justify its integration cost, unless DuckDB is materially faster or simpler on the representative workload.

## Result

- Both engines passed identical-result parity/reference assertions on all six queries (projection, range/equality predicate, group-by aggregation, sort/limit, filtered aggregate).
- Latency/memory/footprint/pushdown/cancellation raw data and derived tables are in `summary.md`, `summary.json` and `raw/`; pre-registered ADR-008 rule ratios: aggregate/narrow max p50 1.46×, p95 1.98×; all-query max p50 1.46×, p95 1.98×.
- DuckDB cancellation via `interrupt()` passed; DataFusion Python binding has no cancellation/timeout API and this gap is recorded honestly.
- Recommendation and reversal cost are recorded in `docs/engineering/adr/ADR-008-analytics-engine-datafusion.md`; evidence summary in `docs/engineering/evidence/EXP-001.md`.

## Verdict

Correctness/pushdown/cancellation gates evaluated on the Python-binding harness: parity PASS, pushdown PASS, DuckDB cancellation PASS, DataFusion cancellation API **unsupported/unverified**; Rust integration criteria (single binary, PostgreSQL TableProvider, FFI, bounded memory/spill, concurrency) are **not measured** and remain open. See ADR-008 for the decision and reversal cost.

## Environment (summary; full detail in `environment.txt`)

- ProductName:		macOS
ProductVersion:		26.6.2
BuildVersion:		25G83; CPU Apple M1 (8 logical CPUs); 17179869184 bytes RAM; Python 3.12.13; {"cloudpickle": "3.1.3", "datafusion": "56.0.0", "duckdb": "1.5.2", "pyarrow": "24.0.0", "typing_extensions": "4.16.0"}.
- Commit `073eec66a91d05f84accf9f473e80ef6c8c55bf5` on `desxz/exp-001-analytics-bakeoff`; quiet check cargo/rustc absent for 30.0s before timing: True.

## Limitations

- Single host: Apple M1 development laptop (8 logical CPUs, 16 GiB RAM), macOS 26.6.2; not server-class hardware.
- Python bindings measured (DataFusion Python 56.0.0 pyo3 wheel, DuckDB Python 1.5.2 embedded C++ library), not Rust release binaries, Rust FFI, or the workspace Cargo build.
- Fixture is 1,000,000 events (sparse/typical/verbose payloads, typical ~1 KB) in one local Parquet file; the 10M-event variant, PostgreSQL BYTEA block retrieval, custom TableProvider and profile join were not measured.
- Queries execute warm-cache on the OS page cache; cold-cache and concurrency 1/4/16 runs were not measured; no explicit per-query memory limit/spill forcing was applied.
- Latency statistics: 5 independent worker runs x (1 warmup + 4 timed samples) = 20 timed samples per query per engine; p50/p95 are nearest-rank (n=20; p95 rank 19).
- DataFusion Python 56.0.0 exposes no query cancellation/timeout API; cancellation measured only for DuckDB interrupt(). Rust-level DataFusion cancellation is unverified.
- Footprint measured is the Python wheel/installed package footprint (prebuilt binary wheels); Rust release binary size, clean Rust build time, dependency/license audit of Rust crates and FFI integration cost were not measured.
- Pushdown for DuckDB is evidenced by EXPLAIN scan-node properties/filters plus profiling bytes read; row-group skipping counters are not exposed by DuckDB EXPLAIN ANALYZE. DataFusion row-group pruning comes from EXPLAIN ANALYZE metrics.
- Synthetic fixture/payload compressibility may differ from production; only one run_id on this host was collected.

## Reproduce (copy-pasteable)

```sh
python3 -m venv /private/var/folders/wv/4cv97wb57kx738v1x2r4z35r0000gn/T/opencode/exp001-venv
/private/var/folders/wv/4cv97wb57kx738v1x2r4z35r0000gn/T/opencode/exp001-venv/bin/pip install datafusion==56.0.0 duckdb==1.5.2 pyarrow==24.0.0
cd experiments/EXP-001
/private/var/folders/wv/4cv97wb57kx738v1x2r4z35r0000gn/T/opencode/exp001-venv/bin/python -m unittest discover -s tests -v
# wait until pgrep -x cargo and pgrep -x rustc show none for ~30s (runner enforces --require-quiet 30)
/private/var/folders/wv/4cv97wb57kx738v1x2r4z35r0000gn/T/opencode/exp001-venv/bin/python run_exp001.py --rows 1000000 --seed 20261201 --row-group-size 65536 --runs 5 --warmup 1 --samples 4 --run-id 20261231T162427Z --require-quiet 30
cd ../.. && (cd benchmarks/results/EXP-001/20261231T162427Z && shasum -a 256 -c SHA256SUMS)
```

## Artifacts

See `SHA256SUMS` for the complete hashed file list; raw JSONL/CSV in `raw/`, plans in `query-plans/`, summaries in `summary.json` / `summary.md` / `summary.csv`.

