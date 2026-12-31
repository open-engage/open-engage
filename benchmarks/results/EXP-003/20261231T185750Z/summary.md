# EXP-003 summary — whole-block vs column chunks

- **Run ID:** `20261231T185750Z`
- **Label:** Measured (this goal)
- **Status:** complete

## Hypothesis and decision rule

Whole-block `BYTEA` stays unless narrow queries are >2× slower or transfer >4× the
needed column bytes and separate chunks reduce latency materially (p50 ≥20% lower).

## Fixture and storage

- Fixture: block_rows=100000, blocks_per_dataset=2, datasets=['reference', 'typical'], fixture_build_seconds=7.522527541965246, payload_classes={'reference': 512, 'typical': 1024}, pyarrow_version=24.0.0, row_group_size=65536, schema_fingerprint_sha256=f45e294ec492c93d5d4ff70147800eae3b76807fd271af495cb668656d97a87e, seed=20261231, total_events=400000

| Layout | Total bytes | Table bytes | TOAST bytes | Index bytes | Rows |
| --- | ---: | ---: | ---: | ---: | ---: |
| whole_block | 50257920.00 | 50241536.00 | 49635328.00 | 16384.00 | 4.00 |
| column_chunks | 50536448.00 | 50503680.00 | 49848320.00 | 32768.00 | 64.00 |

## Measured variants

| Layout | Dataset | Query class | Bytes fetched | Wire bytes | p50 (ms) | p95 (ms) | Total median (ms) | Total run-median min–max (ms) | Variance % | Transport median (ms) | Checksum median (ms) | Decode median (ms) |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| column_chunks | reference | narrow_filtered_aggregate | 1161292 | 1161717 | 12.25 | 16.80 | 12.13 | 11.75–15.88 | 34.07 | 1.26 | 0.54 | 10.24 |
| column_chunks | reference | narrow_projection | 1161292 | 1161717 | 6.76 | 15.36 | 6.71 | 6.37–13.68 | 108.99 | 1.27 | 0.53 | 4.79 |
| column_chunks | reference | wide_projection | 18389265 | 18391181 | 106.08 | 248.75 | 106.00 | 99.81–209.55 | 103.53 | 10.54 | 8.14 | 84.84 |
| column_chunks | typical | narrow_filtered_aggregate | 1160740 | 1161153 | 12.87 | 31.45 | 12.53 | 12.02–21.67 | 77.07 | 1.31 | 0.54 | 10.63 |
| column_chunks | typical | narrow_projection | 1160740 | 1161153 | 6.92 | 10.28 | 6.72 | 6.42–9.28 | 42.45 | 1.27 | 0.54 | 4.90 |
| column_chunks | typical | wide_projection | 30152687 | 30154539 | 178.10 | 257.50 | 176.99 | 167.25–189.92 | 12.81 | 24.25 | 13.55 | 130.20 |
| whole_block | reference | narrow_filtered_aggregate | 18303122 | 18303235 | 38.77 | 123.25 | 32.29 | 27.25–87.19 | 185.66 | 12.48 | 8.42 | 10.29 |
| whole_block | reference | narrow_projection | 18303122 | 18303235 | 31.67 | 132.91 | 30.70 | 25.06–58.31 | 108.31 | 14.06 | 8.76 | 5.18 |
| whole_block | reference | wide_projection | 18303122 | 18303235 | 114.62 | 202.88 | 106.13 | 84.27–146.45 | 58.59 | 13.40 | 8.71 | 83.74 |
| whole_block | typical | narrow_filtered_aggregate | 30066773 | 30066882 | 47.93 | 191.20 | 44.89 | 42.55–100.46 | 128.99 | 19.99 | 13.38 | 9.61 |
| whole_block | typical | narrow_projection | 30066773 | 30066882 | 50.93 | 157.82 | 54.56 | 35.30–142.37 | 196.27 | 33.11 | 14.52 | 5.40 |
| whole_block | typical | wide_projection | 30066773 | 30066882 | 165.44 | 436.17 | 164.54 | 129.05–362.07 | 141.62 | 23.50 | 13.73 | 118.76 |

## Decision facts

- Recommendation: **adopt per-column chunks (chunking condition met): narrow queries exceed the measured slowdown/transfer threshold and chunked latency is materially lower**
- narrow latency >2×: yes
- narrow transfer >4×: yes
- chunked latency materially lower: yes
- chunking condition met: yes

| Dataset | Query class | Bytes ratio (whole/chunked) | p50 latency ratio | p95 latency ratio |
| --- | --- | ---: | ---: | ---: |
| reference | narrow_filtered_aggregate | 15.76 | 3.17 | 7.34 |
| reference | narrow_projection | 15.76 | 4.69 | 8.65 |
| reference | wide_projection | 1.00 | 1.08 | 0.82 |
| typical | narrow_filtered_aggregate | 25.90 | 3.72 | 6.08 |
| typical | narrow_projection | 25.90 | 7.36 | 15.34 |
| typical | wide_projection | 1.00 | 0.93 | 1.69 |

## Correctness checks

- Total: 147, passed: 147, required failures: 0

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
