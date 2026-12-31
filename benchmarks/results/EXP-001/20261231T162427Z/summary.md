# EXP-001 run 20261231T162427Z — DataFusion vs DuckDB analytics bake-off

**Evidence label:** **Measured (this goal)** — artifacts under `benchmarks/results/EXP-001/20261231T162427Z/`.

## Question and hypothesis

Which embedded analytics engine should execute historical analytics over immutable Parquet blocks? Both engines compute identical results over the same deterministic Parquet fixture; DataFusion is compared against DuckDB on latency, memory, footprint, pushdown and cancellation.

## Result

- **Correctness/parity:** PASS — all six queries produced identical canonical results/hashes across both engines and matched the independent pyarrow reference (see `raw/parity.jsonl`).
- **Pushdown assertions:** PASS — projection and predicate pushdown observed in both engines' plans; DataFusion pruned row groups via Parquet statistics; DuckDB profiling read fewer bytes than the fixture size on range-pruned queries (see `raw/pushdown.jsonl`, `query-plans/`).
- **Cancellation:** DuckDB `interrupt()` stopped an in-flight query and the connection stayed usable; DataFusion Python 56.0.0 exposes no cancellation API (honestly recorded in `raw/cancellation.jsonl`).

### Latency and memory (nearest-rank percentiles, warm OS cache, n=20 timed samples/query/engine)

| Engine | Query | p50 (ms) | p95 (ms) | min (ms) | max (ms) | Peak RSS after query (MB) | Result parity SHA256 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| datafusion | projection_narrow | 10.348 | 15.431 | 8.390 | 20.756 | 199.3 | `55596a755c60209c` |
| datafusion | predicate_range | 2.398 | 2.701 | 2.235 | 2.889 | 205.6 | `fbe50c32feba0403` |
| datafusion | predicate_equality | 2.781 | 3.081 | 2.593 | 3.105 | 205.8 | `eba25e9e5ad52b9e` |
| datafusion | aggregation_group_by | 9.326 | 9.931 | 8.827 | 10.138 | 237.9 | `c12f4aa00be09a9f` |
| datafusion | sort_limit | 6.770 | 8.007 | 5.972 | 8.626 | 261.4 | `f214d5d0e9904ab1` |
| datafusion | narrow_filtered_aggregate | 4.723 | 5.298 | 4.579 | 6.290 | 273.1 | `6c2c8b04eaa0ed3c` |
| duckdb | projection_narrow | 7.104 | 7.791 | 6.116 | 7.972 | 100.7 | `55596a755c60209c` |
| duckdb | predicate_range | 2.048 | 2.236 | 1.972 | 2.815 | 101.8 | `fbe50c32feba0403` |
| duckdb | predicate_equality | 2.104 | 2.825 | 1.898 | 3.236 | 102.4 | `eba25e9e5ad52b9e` |
| duckdb | aggregation_group_by | 6.644 | 7.246 | 6.145 | 7.425 | 107.5 | `c12f4aa00be09a9f` |
| duckdb | sort_limit | 14.089 | 15.469 | 13.120 | 15.503 | 120.3 | `f214d5d0e9904ab1` |
| duckdb | narrow_filtered_aggregate | 3.645 | 3.910 | 3.336 | 4.074 | 120.7 | `6c2c8b04eaa0ed3c` |

Engine-wide peak process RSS (per-worker `ru_maxrss`, baseline after imports/fixture open):

| Engine | Baseline RSS (MB) | Peak RSS (MB) | Runs |
| --- | ---: | ---: | --- |
| datafusion | 62.5 | 273.1 | run0 265.9 MB, run1 273.1 MB, run2 269.7 MB, run3 267.9 MB, run4 266.7 MB |
| duckdb | 45.4 | 120.7 | run0 115.0 MB, run1 120.7 MB, run2 115.3 MB, run3 116.4 MB, run4 114.9 MB |

### DataFusion / DuckDB latency ratios

| Query | p50 ratio | p95 ratio |
| --- | ---: | ---: |
| projection_narrow | 1.46× | 1.98× |
| predicate_range | 1.17× | 1.21× |
| predicate_equality | 1.32× | 1.09× |
| aggregation_group_by | 1.40× | 1.37× |
| sort_limit | 0.48× | 0.52× |
| narrow_filtered_aggregate | 1.29× | 1.35× |

Pre-registered ADR-008 rule facts (no fabricated integration claims): aggregate/narrow p50 max ratio 1.46×, p95 max ratio 1.98×; aggregate/narrow within 1.5×: p50=True, p95=False; any aggregate/narrow >2×: p50=False, p95=False; all-query max ratio p50=1.46× / p95=1.98×. Integration criteria (Rust single binary, PostgreSQL-backed TableProvider, FFI, memory pools/spill, concurrency) were **not measured** in this Python-binding harness.

### Pushdown evidence

| Engine | Query | Projection pushdown | Predicate pushdown | DataFusion row groups (total → matched, pruned) | DuckDB bytes read / file bytes | Properties referenced |
| --- | --- | --- | --- | --- | --- | --- |
| datafusion | projection_narrow | True | True | 16 → 16, pruned 0 | n/a | False |
| datafusion | predicate_range | True | True | 16 → 2, pruned 14 | n/a | False |
| datafusion | predicate_equality | True | True | 16 → 16, pruned 0 | n/a | False |
| datafusion | aggregation_group_by | True | False | 16 → 16, pruned 0 | n/a | False |
| datafusion | sort_limit | True | True | 16 → 16, pruned 0 | n/a | False |
| datafusion | narrow_filtered_aggregate | True | True | 16 → 5, pruned 11 | n/a | False |
| duckdb | projection_narrow | True | True | n/a | 29452 / 43992212 | False |
| duckdb | predicate_range | True | True | n/a | 2560 / 43992212 | False |
| duckdb | predicate_equality | True | True | n/a | 17181 / 43992212 | False |
| duckdb | aggregation_group_by | True | False | n/a | 36893 / 43992212 | False |
| duckdb | sort_limit | True | False | n/a | 56605 / 43992212 | False |
| duckdb | narrow_filtered_aggregate | True | True | n/a | 17640 / 43992212 | False |

### Cancellation

| Engine | API supported | Interrupted | Stop latency (ms) | Usable after | Notes |
| --- | --- | --- | ---: | --- | --- |
| duckdb | True | True | 13.459 | True | `DuckDBPyConnection.interrupt()` from another thread; post-check rows=1000000 |
| datafusion | False | n/a | n/a | True | DataFusion Python binding 56.0.0 exposes no query cancellation or timeout API on SessionContext/DataFrame/SessionConfig; Rust TaskContext cancellation is not surfaced to Python |

### Footprint (Python binding wheels, not Rust release binaries)

| Package | Version | Installed dist MB | Package dir MB | Native files MB | Wheel MB | Wheel file | License |
| --- | --- | ---: | ---: | ---: | ---: | --- | --- |
| datafusion | 56.0.0 | 115.12 | 114.49 | 112.93 | 41.15 | datafusion-56.0.0-cp310-abi3-macosx_11_0_arm64.whl | License :: OSI Approved :: Apache Software License; License :: OSI Approved |
| duckdb | 1.5.2 | 39.06 | 0.94 | 38.03 | 13.57 | duckdb-1.5.2-cp312-cp312-macosx_11_0_arm64.whl | License :: OSI Approved :: MIT License |
| pyarrow | 24.0.0 | 121.73 | 121.54 | 108.12 | 33.36 | pyarrow-24.0.0-cp312-cp312-macosx_12_0_arm64.whl | Apache-2.0 |

Build-time/provenance: prebuilt PyPI wheels installed via pip; clean build/compile time not measured; Python binding footprint, not Rust release binary. Cargo.lock contains datafusion crate: False; duckdb crate: False.

### Fixture and environment

- Fixture: 1000000 rows, seed 20261201, row group size 65536, compression zstd, file 43992212 bytes, sha256 `e517e880810c0944a86831a2ab51753df03dde2a2f0055bfffc65e527f7824c0`.
- Payload classes: {"sparse": 50010, "typical": 849621, "verbose": 100369}; payload byte means: sparse=256.0, typical=1024.0, verbose=4096.0.
- Host: macOS-26.6.2-arm64-arm-64bit; CPU Apple M1 (8 logical CPUs); memory 17179869184 bytes; Python 3.12.13; packages {"cloudpickle": "3.1.3", "datafusion": "56.0.0", "duckdb": "1.5.2", "pyarrow": "24.0.0", "typing_extensions": "4.16.0"}.
- Repository: 073eec66a91d05f84accf9f473e80ef6c8c55bf5 on `desxz/exp-001-analytics-bakeoff`; lockfile sha256 `28ca9bc9988c08d86855472c813e150281fc0e9a304b1005200e12d2c5f78f41`; quiet check (cargo/rustc absent for 30.0s): True (waited 30.92s).

## Limitations and unverified items

- Single host: Apple M1 development laptop (8 logical CPUs, 16 GiB RAM), macOS 26.6.2; not server-class hardware.
- Python bindings measured (DataFusion Python 56.0.0 pyo3 wheel, DuckDB Python 1.5.2 embedded C++ library), not Rust release binaries, Rust FFI, or the workspace Cargo build.
- Fixture is 1,000,000 events (sparse/typical/verbose payloads, typical ~1 KB) in one local Parquet file; the 10M-event variant, PostgreSQL BYTEA block retrieval, custom TableProvider and profile join were not measured.
- Queries execute warm-cache on the OS page cache; cold-cache and concurrency 1/4/16 runs were not measured; no explicit per-query memory limit/spill forcing was applied.
- Latency statistics: 5 independent worker runs x (1 warmup + 4 timed samples) = 20 timed samples per query per engine; p50/p95 are nearest-rank (n=20; p95 rank 19).
- DataFusion Python 56.0.0 exposes no query cancellation/timeout API; cancellation measured only for DuckDB interrupt(). Rust-level DataFusion cancellation is unverified.
- Footprint measured is the Python wheel/installed package footprint (prebuilt binary wheels); Rust release binary size, clean Rust build time, dependency/license audit of Rust crates and FFI integration cost were not measured.
- Pushdown for DuckDB is evidenced by EXPLAIN scan-node properties/filters plus profiling bytes read; row-group skipping counters are not exposed by DuckDB EXPLAIN ANALYZE. DataFusion row-group pruning comes from EXPLAIN ANALYZE metrics.
- Synthetic fixture/payload compressibility may differ from production; only one run_id on this host was collected.

## Reproduce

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

`README.md`, `environment.txt`, `config.json`, `commands.txt`, `fixture-manifest.json`, `raw/environment.jsonl`, `raw/footprint.jsonl`, `raw/parity.jsonl`, `raw/pushdown.jsonl`, `raw/latency.jsonl`, `raw/latency.csv`, `raw/cancellation.jsonl`, `query-plans/*.txt`, `summary.json`, `summary.md`, `summary.csv`, `SHA256SUMS`.

