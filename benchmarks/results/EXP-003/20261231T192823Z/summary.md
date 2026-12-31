# EXP-003 summary — whole-block vs column chunks

- **Run ID:** `20261231T192823Z`
- **Label:** Measured (this goal)
- **Status:** complete

## Hypothesis and decision rule

Whole-block `BYTEA` stays unless narrow queries are >2× slower or transfer >4× the
needed column bytes and separate chunks reduce latency materially (p50 ≥20% lower).

## Fixture and storage

- Fixture: block_rows=100000, blocks_per_dataset=2, datasets=['reference', 'typical'], fixture_build_seconds=7.047733624931425, payload_classes={'reference': 512, 'typical': 1024}, pyarrow_version=24.0.0, row_group_size=65536, schema_fingerprint_sha256=f45e294ec492c93d5d4ff70147800eae3b76807fd271af495cb668656d97a87e, seed=20261231, total_events=400000

| Layout | Total bytes | Table bytes | TOAST bytes | Index bytes | Rows |
| --- | ---: | ---: | ---: | ---: | ---: |
| whole_block | 50257920.00 | 50241536.00 | 49635328.00 | 16384.00 | 4.00 |
| column_chunks | 50536448.00 | 50503680.00 | 49848320.00 | 32768.00 | 64.00 |

## Measured variants

| Layout | Dataset | Query class | Bytes fetched | Wire bytes | p50 (ms) | p95 (ms) | Total median (ms) | Total run-median min–max (ms) | Variance % | Transport median (ms) | Checksum median (ms) | Decode median (ms) |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| column_chunks | reference | narrow_filtered_aggregate | 1161292 | 1161717 | 11.53 | 13.11 | 11.45 | 11.30–12.29 | 8.65 | 1.18 | 0.51 | 9.71 |
| column_chunks | reference | narrow_projection | 1161292 | 1161717 | 6.32 | 7.11 | 6.33 | 6.17–6.75 | 9.26 | 1.15 | 0.52 | 4.65 |
| column_chunks | reference | wide_projection | 18389265 | 18391181 | 97.35 | 107.09 | 96.91 | 95.50–100.81 | 5.48 | 9.35 | 7.75 | 79.35 |
| column_chunks | typical | narrow_filtered_aggregate | 1160740 | 1161153 | 11.50 | 11.96 | 11.41 | 11.37–11.68 | 2.74 | 1.20 | 0.51 | 9.69 |
| column_chunks | typical | narrow_projection | 1160740 | 1161153 | 6.22 | 6.55 | 6.23 | 5.93–6.26 | 5.25 | 1.12 | 0.51 | 4.48 |
| column_chunks | typical | wide_projection | 30152687 | 30154539 | 147.53 | 185.20 | 147.58 | 145.61–151.09 | 3.72 | 17.50 | 12.64 | 115.45 |
| whole_block | reference | narrow_filtered_aggregate | 18303122 | 18303235 | 27.14 | 29.05 | 26.69 | 26.36–28.94 | 9.67 | 9.54 | 7.62 | 8.81 |
| whole_block | reference | narrow_projection | 18303122 | 18303235 | 22.08 | 25.41 | 21.67 | 21.48–24.52 | 14.03 | 9.77 | 7.63 | 3.79 |
| whole_block | reference | wide_projection | 18303122 | 18303235 | 82.29 | 87.19 | 82.39 | 81.40–84.83 | 4.16 | 9.19 | 7.66 | 64.84 |
| whole_block | typical | narrow_filtered_aggregate | 30066773 | 30066882 | 40.85 | 46.85 | 40.10 | 38.94–42.38 | 8.58 | 17.56 | 12.52 | 8.92 |
| whole_block | typical | narrow_projection | 30066773 | 30066882 | 35.18 | 37.13 | 35.18 | 34.84–35.63 | 2.23 | 17.87 | 12.38 | 3.78 |
| whole_block | typical | wide_projection | 30066773 | 30066882 | 125.63 | 131.14 | 126.20 | 123.39–127.26 | 3.07 | 17.31 | 12.51 | 94.83 |

## Decision facts

- Recommendation: **adopt per-column chunks (chunking condition met): narrow queries exceed the measured slowdown/transfer threshold and chunked latency is materially lower**
- narrow latency >2×: yes
- narrow transfer >4×: yes
- chunked latency materially lower: yes
- chunking condition met: yes

| Dataset | Query class | Bytes ratio (whole/chunked) | p50 latency ratio | p95 latency ratio |
| --- | --- | ---: | ---: | ---: |
| reference | narrow_filtered_aggregate | 15.76 | 2.35 | 2.22 |
| reference | narrow_projection | 15.76 | 3.49 | 3.57 |
| reference | wide_projection | 1.00 | 0.85 | 0.81 |
| typical | narrow_filtered_aggregate | 25.90 | 3.55 | 3.92 |
| typical | narrow_projection | 25.90 | 5.65 | 5.67 |
| typical | wide_projection | 1.00 | 0.85 | 0.71 |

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
