# EXP-003 summary — whole-block vs column chunks

- **Run ID:** `20261231T183205Z`
- **Label:** Measured (this goal)
- **Status:** complete

## Hypothesis and decision rule

Whole-block `BYTEA` stays unless narrow queries are >2× slower or transfer >4× the
needed column bytes and separate chunks reduce latency materially (p50 ≥20% lower).

## Fixture and storage

- Fixture: block_rows=100000, blocks_per_dataset=2, datasets=['reference', 'typical'], fixture_build_seconds=7.651431666919962, payload_classes={'reference': 512, 'typical': 1024}, pyarrow_version=24.0.0, row_group_size=65536, schema_fingerprint_sha256=f45e294ec492c93d5d4ff70147800eae3b76807fd271af495cb668656d97a87e, seed=20261231, total_events=400000

| Layout | Total bytes | Table bytes | TOAST bytes | Index bytes | Rows |
| --- | ---: | ---: | ---: | ---: | ---: |
| whole_block | 50257920.00 | 50241536.00 | 49635328.00 | 16384.00 | 4.00 |
| column_chunks | 50536448.00 | 50503680.00 | 49848320.00 | 32768.00 | 64.00 |

## Measured variants

| Layout | Dataset | Query class | Bytes fetched | Wire bytes | p50 (ms) | p95 (ms) | Median (ms) | Min–max (ms) | Variance % | Transport (ms) | Checksum (ms) | Decode (ms) | Total (ms) |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| column_chunks | reference | narrow_filtered_aggregate | 1161292 | 1161717 | 12.43 | 14.63 | 12.38 | 12.07–13.49 | 11.48 | 1.26 | 0.54 | 10.68 | 12.38 |
| column_chunks | reference | narrow_projection | 1161292 | 1161717 | 6.97 | 12.90 | 6.93 | 6.48–10.26 | 54.68 | 1.26 | 0.54 | 4.99 | 6.93 |
| column_chunks | reference | wide_projection | 18389265 | 18391181 | 106.47 | 129.96 | 106.39 | 101.41–113.67 | 11.52 | 10.93 | 8.08 | 86.00 | 106.39 |
| column_chunks | typical | narrow_filtered_aggregate | 1160740 | 1161153 | 12.03 | 12.83 | 12.01 | 11.55–12.69 | 9.47 | 1.23 | 0.54 | 10.15 | 12.01 |
| column_chunks | typical | narrow_projection | 1160740 | 1161153 | 6.69 | 8.11 | 6.71 | 6.44–7.07 | 9.42 | 1.20 | 0.54 | 4.83 | 6.71 |
| column_chunks | typical | wide_projection | 30152687 | 30154539 | 160.75 | 208.58 | 162.37 | 157.99–176.76 | 11.56 | 21.50 | 13.24 | 123.95 | 162.37 |
| whole_block | reference | narrow_filtered_aggregate | 18303122 | 18303235 | 30.10 | 38.48 | 30.05 | 27.34–32.33 | 16.58 | 11.22 | 8.03 | 9.55 | 30.05 |
| whole_block | reference | narrow_projection | 18303122 | 18303235 | 23.00 | 40.57 | 23.36 | 22.53–26.18 | 15.66 | 10.37 | 8.03 | 4.01 | 23.36 |
| whole_block | reference | wide_projection | 18303122 | 18303235 | 87.79 | 113.77 | 90.41 | 85.01–100.70 | 17.36 | 10.86 | 8.11 | 68.34 | 90.41 |
| whole_block | typical | narrow_filtered_aggregate | 30066773 | 30066882 | 46.83 | 63.45 | 47.37 | 42.11–50.56 | 17.84 | 22.91 | 13.41 | 9.92 | 47.37 |
| whole_block | typical | narrow_projection | 30066773 | 30066882 | 39.27 | 54.91 | 39.11 | 37.95–47.41 | 24.19 | 19.93 | 13.17 | 4.02 | 39.11 |
| whole_block | typical | wide_projection | 30066773 | 30066882 | 149.85 | 172.43 | 142.95 | 136.36–152.39 | 11.22 | 21.06 | 13.56 | 107.99 | 142.95 |

## Decision facts

- Recommendation: **adopt per-column chunks (chunking condition met): narrow queries exceed the measured slowdown/transfer threshold and chunked latency is materially lower**
- narrow latency >2×: yes
- narrow transfer >4×: yes
- chunked latency materially lower: yes
- chunking condition met: yes

| Dataset | Query class | Bytes ratio (whole/chunked) | p50 latency ratio | p95 latency ratio |
| --- | --- | ---: | ---: | ---: |
| reference | narrow_filtered_aggregate | 15.76 | 2.42 | 2.63 |
| reference | narrow_projection | 15.76 | 3.30 | 3.15 |
| reference | wide_projection | 1.00 | 0.82 | 0.88 |
| typical | narrow_filtered_aggregate | 25.90 | 3.89 | 4.94 |
| typical | narrow_projection | 25.90 | 5.87 | 6.77 |
| typical | wide_projection | 1.00 | 0.93 | 0.83 |

## Correctness checks

- Total: 147, passed: 147, required failures: 0

## Limitations

- Synthetic deterministic fixture (seed 20261231); JSON payload templates compress well and absolute bytes/timings are not a production capacity guarantee (R-19).
- Single host and loopback TCP against a disposable PostgreSQL 18.7 container (shared_buffers=128MB); warm-cache only after one warmup per variant; connection setup excluded; no network/storage latency, cold cache or concurrency measurements; EXPLAIN BUFFERS plans record shared hit/read.
- Chunked layout stores each column as a valid single-column Parquet file (own footer/schema metadata/row groups), not raw Parquet column-chunk byte ranges; per-file overhead is included and may disadvantage chunking versus a single-file chunk-splitting format.
- PyArrow 24.0.0 Parquet writer/reader used, not the Rust parquet 60.3.0 FMT-002 codec; PyArrow schema fingerprint is SHA-256 of PyArrow schema serialization (not byte-equal to the Rust Arrow fingerprint); page checksum writer/reader support differs from the Rust 60.3.0 page-CRC writer limitation.
- No FMT-003 manifest or STO-003/STO-004 store implementation; tables/SQL are experiment-only; custom minimal Python PostgreSQL v3 wire client over loopback is used because the host has no psql/libpq packages and docker exec psql startup (~60-80 ms) would dominate narrow queries; run 1 cross-checked server-side sha256 via psql.sh.
- STORAGE EXTERNAL avoids double TOAST compression; table/TOAST/index/manifest bytes are reported; WAL, compaction and rewrite amplification of chunked rows are not measured here (EXP-004 scope).
- 5 independent runs x 5 samples per variant (one warmup each); nearest-rank percentiles; p95 is coarse at n=25 samples; memory probe runs in fresh subprocesses on run 1 only and measures peak RSS including Python/PyArrow baseline.
- Fixture is encoded once deterministically to a temp cache (hashes verified on every fresh-schema binary COPY load); each run reloads both layouts and drops its schema; temp directory and disposable container are removed after the run; no production data/secrets.
- The filtered aggregate is a client-side window filter/sum after fetching the required columns/blocks; no server-side aggregate or row-group pruning is applied beyond selecting needed chunk rows.
