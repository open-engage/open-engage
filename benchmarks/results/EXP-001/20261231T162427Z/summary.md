# EXP-001 run 20261231T162427Z — DataFusion vs DuckDB analytics bake-off

**Evidence label:** **Measured (this goal)** — artifacts under `benchmarks/results/EXP-001/20261231T162427Z/`.

## Question and hypothesis

Which embedded analytics engine should execute historical analytics over immutable Parquet blocks? Both engines compute identical results over the same deterministic Parquet fixture; DataFusion is compared against DuckDB on latency, memory, footprint, pushdown and cancellation.

## Result

- **Correctness/parity:** PASS — all six queries produced identical canonical results/hashes across both engines and matched the independent pyarrow reference (see `raw/parity.jsonl`).
- **Pushdown assertions:** PASS — projection and predicate pushdown observed in both engines' plans; DataFusion pruned row groups via Parquet statistics; DuckDB plans/profile show scan-node filters and profiling read fewer bytes than the fixture size on range-pruned queries (bytes-read/plan evidence; DuckDB exposes no row-group skip counters; see `raw/pushdown.jsonl`, `query-plans/`).
- **Cancellation:** DuckDB `interrupt()` stopped an in-flight query and the connection stayed usable; DataFusion Python 56.0.0 exposes no cancellation API (honestly recorded in `raw/cancellation.jsonl`).
- **Variance caveat (provisional):** Methodology §4 states: if run spread exceeds 20% (median range), increase runs or fix the source of noise before publishing. Per-run p50 spread exceeds 20% for datafusion projection_narrow 52.9%, duckdb predicate_equality 34.8%; per-run p95 spread exceeds 20% for datafusion projection_narrow 95.8%, datafusion sort_limit 22.5%, datafusion narrow_filtered_aggregate 28.1%, duckdb predicate_range 35.4%, duckdb predicate_equality 50.5%. Per-run p95 is computed within a single run and with 4 timed samples/run equals that run's maximum, so it is coarse. Latency numbers are provisional pending more runs or noise reduction; no extra runs were fabricated.

### Latency and memory (nearest-rank percentiles, warm OS cache, n=20 timed samples/query/engine)

| Engine | Query | p50 (ms) | p95 (ms) | min (ms) | max (ms) | Peak RSS-so-far after query (MB) | Result parity SHA256 |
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

Engine-wide peak process RSS (per-worker `ru_maxrss` high-water mark; baseline is current process RSS after imports/fixture open; not per-query isolated memory):

| Engine | Baseline RSS (MB) | Peak RSS (MB) | Runs |
| --- | ---: | ---: | --- |
| datafusion | 62.5 | 273.1 | run0 265.9 MB, run1 273.1 MB, run2 269.7 MB, run3 267.9 MB, run4 266.7 MB |
| duckdb | 45.4 | 120.7 | run0 115.0 MB, run1 120.7 MB, run2 115.3 MB, run3 116.4 MB, run4 114.9 MB |

### Run-to-run variance (methodology §4)

Methodology §4 states: if run spread exceeds 20% (median range), increase runs or fix the source of noise before publishing. Per-run p50 spread exceeds 20% for datafusion projection_narrow 52.9%, duckdb predicate_equality 34.8%; per-run p95 spread exceeds 20% for datafusion projection_narrow 95.8%, datafusion sort_limit 22.5%, datafusion narrow_filtered_aggregate 28.1%, duckdb predicate_range 35.4%, duckdb predicate_equality 50.5%. Per-run p95 is computed within a single run and with 4 timed samples/run equals that run's maximum, so it is coarse. Latency numbers are provisional pending more runs or noise reduction; no extra runs were fabricated.

| Engine | Query | Per-run p50 (ms) | Median per-run p50 (ms) | p50 spread % | Per-run p95 (ms) | Median per-run p95 (ms) | p95 spread % |
| --- | --- | --- | ---: | ---: | --- | ---: | ---: |
| datafusion | projection_narrow | 9.456, 10.371, 10.235, 14.619, 9.209 | 10.235 | 52.9 | 11.172, 11.297, 12.458, 20.756, 9.937 | 11.297 | 95.8 |
| datafusion | predicate_range | 2.316, 2.428, 2.398, 2.470, 2.305 | 2.398 | 6.9 | 2.508, 2.604, 2.691, 2.701, 2.889 | 2.691 | 14.2 |
| datafusion | predicate_equality | 2.725, 2.785, 2.882, 2.871, 2.663 | 2.785 | 7.9 | 2.781, 3.105, 3.081, 3.060, 3.038 | 3.060 | 10.6 |
| datafusion | aggregation_group_by | 9.061, 9.375, 9.246, 8.970, 9.150 | 9.150 | 4.4 | 9.552, 10.138, 9.599, 9.908, 9.931 | 9.908 | 5.9 |
| datafusion | sort_limit | 7.241, 6.770, 6.077, 6.089, 6.251 | 6.251 | 18.6 | 7.643, 8.007, 6.908, 8.626, 7.366 | 7.643 | 22.5 |
| datafusion | narrow_filtered_aggregate | 4.644, 4.854, 4.751, 4.628, 4.642 | 4.644 | 4.9 | 4.957, 6.290, 5.298, 4.919, 4.899 | 4.957 | 28.1 |
| duckdb | projection_narrow | 7.178, 7.024, 6.905, 7.124, 6.946 | 7.024 | 3.9 | 7.791, 7.972, 7.519, 7.353, 7.231 | 7.519 | 9.8 |
| duckdb | predicate_range | 2.038, 2.048, 2.052, 2.021, 2.038 | 2.038 | 1.5 | 2.233, 2.152, 2.815, 2.119, 2.054 | 2.152 | 35.4 |
| duckdb | predicate_equality | 1.978, 2.125, 2.711, 2.104, 2.005 | 2.104 | 34.8 | 2.305, 2.352, 3.236, 2.260, 2.071 | 2.305 | 50.5 |
| duckdb | aggregation_group_by | 6.332, 6.706, 7.162, 6.240, 6.322 | 6.332 | 14.6 | 6.763, 7.425, 7.246, 6.724, 6.644 | 6.763 | 11.5 |
| duckdb | sort_limit | 13.318, 14.598, 14.343, 13.452, 14.089 | 14.089 | 9.1 | 15.503, 15.437, 15.469, 13.820, 15.147 | 15.437 | 10.9 |
| duckdb | narrow_filtered_aggregate | 3.675, 3.725, 3.488, 3.583, 3.475 | 3.583 | 7.0 | 3.910, 3.862, 3.647, 3.660, 4.074 | 3.862 | 11.1 |

### DataFusion / DuckDB latency ratios

| Query | p50 ratio | p95 ratio | Per-run median p50 ratio | Per-run median p95 ratio |
| --- | ---: | ---: | ---: | ---: |
| projection_narrow | 1.46× | 1.98× | 1.457× | 1.503× |
| predicate_range | 1.17× | 1.21× | 1.177× | 1.250× |
| predicate_equality | 1.32× | 1.09× | 1.324× | 1.328× |
| aggregation_group_by | 1.40× | 1.37× | 1.445× | 1.465× |
| sort_limit | 0.48× | 0.52× | 0.444× | 0.495× |
| narrow_filtered_aggregate | 1.29× | 1.35× | 1.296× | 1.283× |

Per-run median ratios compare median per-run p50/p95 across engines; median-of-per-run ratios are in `summary.json` (`median_per_run_*_ratio`).

Pre-registered ADR-008 rule facts (no fabricated integration claims): aggregate/narrow p50 max ratio 1.46×, p95 max ratio 1.98×; aggregate/narrow within 1.5×: p50=True, p95=False; any aggregate/narrow >2×: p50=False, p95=False; all-query max ratio p50=1.46× / p95=1.98×. Sensitivity using median-of-per-run values: aggregate/narrow max ratio p50=1.457×, p95=1.503×; within 1.5×: p50=True, p95=False. Integration criteria (Rust single binary, PostgreSQL-backed TableProvider, FFI, memory pools/spill, concurrency) were **not measured** in this Python-binding harness.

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
- Repository: 073eec66a91d05f84accf9f473e80ef6c8c55bf5 on `desxz/exp-001-analytics-bakeoff`; lockfile sha256 `28ca9bc9988c08d86855472c813e150281fc0e9a304b1005200e12d2c5f78f41`; quiet check (cargo/rustc absent for 30.0s, run before fixture/parity/pushdown stages): True (waited 30.92s).

## Provenance note

This measured run was executed on 2026-12-31 with the pre-polish harness (baseline commit `6bafa08`). In a follow-up polish commit (no benchmark rerun), derived report files `README.md`, `config.json`, `commands.txt`, `summary.json` and `summary.md` were refreshed from the immutable raw artifacts to add run-to-run variance/sensitivity disclosure, correct DuckDB pushdown wording and portable reproduction commands; `raw/**`, `query-plans/**`, `fixture-manifest.json`, `environment.txt` and `summary.csv` are byte-identical to the measured run, and `SHA256SUMS` was regenerated. `config.json` `source_sha256` records the pre-polish harness hashes; commands are normalized to a portable venv and a fresh `RUN_ID`, while `raw/logs/*.log` and `environment.txt` retain the actual host-specific invocation paths (the measured run used existing run ID `20261231T162427Z`, which rerun refuses to overwrite). The measured run's quiet check ran before fixture generation/parity/pushdown and raw `quiet_check` has no timestamp. The archived raw/summary pushdown field `row_group_pruning_evidence` is a legacy bytes-read proxy (`total_bytes_read < file_size`); raw plans/profile show scan-node filters and bytes read below file size, but DuckDB exposes no row-group skip counters.

## Limitations and unverified items

- Single host: Apple M1 development laptop (8 logical CPUs, 16 GiB RAM), macOS 26.6.2; not server-class hardware.
- Python bindings measured (DataFusion Python 56.0.0 pyo3 wheel, DuckDB Python 1.5.2 embedded C++ library), not Rust release binaries, Rust FFI, or the workspace Cargo build.
- Fixture is 1,000,000 events (sparse/typical/verbose payloads, typical ~1 KB) in one local Parquet file; the 10M-event variant, PostgreSQL BYTEA block retrieval, custom TableProvider and profile join were not measured.
- Queries execute warm-cache on the OS page cache; cold-cache and concurrency 1/4/16 runs were not measured; no explicit per-query memory limit/spill forcing was applied.
- Latency statistics: 5 independent worker runs x (1 warmup + 4 timed samples) = 20 timed samples per query per engine; p50/p95 are nearest-rank (n=20; p95 rank 19).
- DataFusion Python 56.0.0 exposes no query cancellation/timeout API; cancellation measured only for DuckDB interrupt(). Rust-level DataFusion cancellation is unverified.
- Footprint measured is the Python wheel/installed package footprint (prebuilt binary wheels); Rust release binary size, clean Rust build time, dependency/license audit of Rust crates and FFI integration cost were not measured.
- Pushdown for DuckDB is evidenced by EXPLAIN scan-node filters plus profiling bytes read below the file size; bytes read can also drop from column projection alone and DuckDB does not expose row-group skip counters, so this is bytes-read/plan evidence rather than direct row-group-pruning proof. DataFusion row-group pruning comes from EXPLAIN ANALYZE metrics.
- Timing scope asymmetry: the DuckDB timer includes Python fetchall() row conversion, while the DataFusion timer stops after collect() and excludes Python row conversion.
- RSS is process peak-so-far from ru_maxrss (a worker high-water mark), not isolated per-query memory; baseline RSS is current process RSS sampled before queries.
- The quiet cargo/rustc window was checked before fixture generation (7.519 s), parity and pushdown stages, not immediately before latency workers; the recorded quiet_check has no timestamp, so its exact gap to the first latency worker is not derivable from raw artifacts.
- Synthetic fixture/payload compressibility may differ from production; only one run_id on this host was collected.
- Methodology §4 variance caveat: per-run p50 spread exceeds 20% for datafusion/projection_narrow 52.9%, duckdb/predicate_equality 34.8%; per-run p95 spread exceeds 20% for datafusion/projection_narrow 95.8%, datafusion/sort_limit 22.5%, datafusion/narrow_filtered_aggregate 28.1%, duckdb/predicate_range 35.4%, duckdb/predicate_equality 50.5%. Latency numbers are provisional and methodology requires more runs or noise reduction before publishing; no extra runs were fabricated.

## Reproduce

```sh
# Reproduce in a fresh shell from the repository root. Existing run directories are never overwritten; use a new RUN_ID.
RUN_ID="$(date -u +%Y%m%dT%H%M%SZ)"
VENV="${TMPDIR:-/tmp}/exp001-venv"
python3 -m venv "$VENV"
"$VENV/bin/python" -m pip install datafusion==56.0.0 duckdb==1.5.2 pyarrow==24.0.0
cd experiments/EXP-001
"$VENV/bin/python" -m unittest discover -s tests -v
"$VENV/bin/python" run_exp001.py --rows 1000000 --seed 20261201 --row-group-size 65536 --runs 5 --warmup 1 --samples 4 --run-id "$RUN_ID" --require-quiet 30 --quiet-timeout 420
cd ../.. && (cd benchmarks/results/EXP-001/"$RUN_ID" && shasum -a 256 -c SHA256SUMS)
```

## Artifacts

`README.md`, `environment.txt`, `config.json`, `commands.txt`, `fixture-manifest.json`, `raw/environment.jsonl`, `raw/footprint.jsonl`, `raw/parity.jsonl`, `raw/pushdown.jsonl`, `raw/latency.jsonl`, `raw/latency.csv`, `raw/cancellation.jsonl`, `query-plans/*.txt`, `summary.json`, `summary.md`, `summary.csv`, `SHA256SUMS`.

