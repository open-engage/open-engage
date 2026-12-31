# EXP-001 — DataFusion vs DuckDB analytics engine bake-off (20261231T162427Z)

**Status:** complete — **Measured (this goal)**; artifacts in `benchmarks/results/EXP-001/20261231T162427Z/`.

## Question

Which embedded analytics engine should execute historical analytics over immutable Parquet blocks (ADR-008): Apache DataFusion or DuckDB?

## Hypothesis

Both engines compute identical results over the same deterministic Parquet fixture; DataFusion's shared Arrow/Parquet representation, custom TableProvider, async streaming, memory pools and cancellation justify its integration cost, unless DuckDB is materially faster or simpler on the representative workload.

## Result

- Both engines passed identical-result parity/reference assertions on all six queries (projection, range/equality predicate, group-by aggregation, sort/limit, filtered aggregate).
- Latency/memory/footprint/pushdown/cancellation raw data and derived tables are in `summary.md`, `summary.json` and `raw/`; pre-registered ADR-008 rule ratios: aggregate/narrow max p50 1.46×, p95 1.98×; all-query max p50 1.46×, p95 1.98×; median-of-per-run sensitivity max aggregate/narrow p50 1.457×, p95 1.503×.
- Pushdown: projection/predicate pushdown observed; DataFusion pruned row groups via Parquet statistics; DuckDB plans/profile show scan-node filters and bytes read below file size (no DuckDB row-group skip counters exposed; bytes-read/plan evidence only).
- DuckDB cancellation via `interrupt()` passed; DataFusion Python binding has no cancellation/timeout API and this gap is recorded honestly.
- Recommendation and reversal cost are recorded in `docs/engineering/adr/ADR-008-analytics-engine-datafusion.md`; evidence summary in `docs/engineering/evidence/EXP-001.md`.
- **Latency numbers are provisional:** Methodology §4 states: if run spread exceeds 20% (median range), increase runs or fix the source of noise before publishing. Per-run p50 spread exceeds 20% for datafusion projection_narrow 52.9%, duckdb predicate_equality 34.8%; per-run p95 spread exceeds 20% for datafusion projection_narrow 95.8%, datafusion sort_limit 22.5%, datafusion narrow_filtered_aggregate 28.1%, duckdb predicate_range 35.4%, duckdb predicate_equality 50.5%. Per-run p95 is computed within a single run and with 4 timed samples/run equals that run's maximum, so it is coarse. Latency numbers are provisional pending more runs or noise reduction; no extra runs were fabricated.

## Run-to-run variance (provisional)

Methodology §4 states: if run spread exceeds 20% (median range), increase runs or fix the source of noise before publishing. Per-run p50 spread exceeds 20% for datafusion projection_narrow 52.9%, duckdb predicate_equality 34.8%; per-run p95 spread exceeds 20% for datafusion projection_narrow 95.8%, datafusion sort_limit 22.5%, datafusion narrow_filtered_aggregate 28.1%, duckdb predicate_range 35.4%, duckdb predicate_equality 50.5%. Per-run p95 is computed within a single run and with 4 timed samples/run equals that run's maximum, so it is coarse. Latency numbers are provisional pending more runs or noise reduction; no extra runs were fabricated.

| Engine | Query | Per-run p50 (ms) | p50 spread % | Per-run p95 (ms) | p95 spread % |
| --- | --- | --- | ---: | --- | ---: |
| datafusion | projection_narrow | 9.456, 10.371, 10.235, 14.619, 9.209 | 52.9 | 11.172, 11.297, 12.458, 20.756, 9.937 | 95.8 |
| datafusion | predicate_range | 2.316, 2.428, 2.398, 2.470, 2.305 | 6.9 | 2.508, 2.604, 2.691, 2.701, 2.889 | 14.2 |
| datafusion | predicate_equality | 2.725, 2.785, 2.882, 2.871, 2.663 | 7.9 | 2.781, 3.105, 3.081, 3.060, 3.038 | 10.6 |
| datafusion | aggregation_group_by | 9.061, 9.375, 9.246, 8.970, 9.150 | 4.4 | 9.552, 10.138, 9.599, 9.908, 9.931 | 5.9 |
| datafusion | sort_limit | 7.241, 6.770, 6.077, 6.089, 6.251 | 18.6 | 7.643, 8.007, 6.908, 8.626, 7.366 | 22.5 |
| datafusion | narrow_filtered_aggregate | 4.644, 4.854, 4.751, 4.628, 4.642 | 4.9 | 4.957, 6.290, 5.298, 4.919, 4.899 | 28.1 |
| duckdb | projection_narrow | 7.178, 7.024, 6.905, 7.124, 6.946 | 3.9 | 7.791, 7.972, 7.519, 7.353, 7.231 | 9.8 |
| duckdb | predicate_range | 2.038, 2.048, 2.052, 2.021, 2.038 | 1.5 | 2.233, 2.152, 2.815, 2.119, 2.054 | 35.4 |
| duckdb | predicate_equality | 1.978, 2.125, 2.711, 2.104, 2.005 | 34.8 | 2.305, 2.352, 3.236, 2.260, 2.071 | 50.5 |
| duckdb | aggregation_group_by | 6.332, 6.706, 7.162, 6.240, 6.322 | 14.6 | 6.763, 7.425, 7.246, 6.724, 6.644 | 11.5 |
| duckdb | sort_limit | 13.318, 14.598, 14.343, 13.452, 14.089 | 9.1 | 15.503, 15.437, 15.469, 13.820, 15.147 | 10.9 |
| duckdb | narrow_filtered_aggregate | 3.675, 3.725, 3.488, 3.583, 3.475 | 7.0 | 3.910, 3.862, 3.647, 3.660, 4.074 | 11.1 |

## Verdict

Correctness/pushdown/cancellation gates evaluated on the Python-binding harness: parity PASS, pushdown PASS, DuckDB cancellation PASS, DataFusion cancellation API **unsupported/unverified**; Rust integration criteria (single binary, PostgreSQL TableProvider, FFI, bounded memory/spill, concurrency) are **not measured** and remain open. See ADR-008 for the decision and reversal cost.

## Environment (summary; full detail in `environment.txt`)

- ProductName:		macOS
ProductVersion:		26.6.2
BuildVersion:		25G83; CPU Apple M1 (8 logical CPUs); 17179869184 bytes RAM; Python 3.12.13; {"cloudpickle": "3.1.3", "datafusion": "56.0.0", "duckdb": "1.5.2", "pyarrow": "24.0.0", "typing_extensions": "4.16.0"}.
- Commit `073eec66a91d05f84accf9f473e80ef6c8c55bf5` on `desxz/exp-001-analytics-bakeoff`; quiet check cargo/rustc absent for 30.0s (checked before fixture/parity/pushdown stages, not immediately before latency workers): True.

## Provenance

This measured run was executed on 2026-12-31 with the pre-polish harness (baseline commit `6bafa08`). In a follow-up polish commit (no benchmark rerun), derived report files `README.md`, `config.json`, `commands.txt`, `summary.json` and `summary.md` were refreshed from the immutable raw artifacts to add run-to-run variance/sensitivity disclosure, correct DuckDB pushdown wording and portable reproduction commands; `raw/**`, `query-plans/**`, `fixture-manifest.json`, `environment.txt` and `summary.csv` are byte-identical to the measured run, and `SHA256SUMS` was regenerated. `config.json` `source_sha256` records the pre-polish harness hashes; commands are normalized to a portable venv and a fresh `RUN_ID`, while `raw/logs/*.log` and `environment.txt` retain the actual host-specific invocation paths (the measured run used existing run ID `20261231T162427Z`, which rerun refuses to overwrite). The measured run's quiet check ran before fixture generation/parity/pushdown and raw `quiet_check` has no timestamp. The archived raw/summary pushdown field `row_group_pruning_evidence` is a legacy bytes-read proxy (`total_bytes_read < file_size`); raw plans/profile show scan-node filters and bytes read below file size, but DuckDB exposes no row-group skip counters.

## Limitations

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

## Reproduce (copy-pasteable)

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

See `SHA256SUMS` for the complete hashed file list; raw JSONL/CSV in `raw/`, plans in `query-plans/`, summaries in `summary.json` / `summary.md` / `summary.csv`.

