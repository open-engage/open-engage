# EXP-002 — Parquet+Zstd vs Arrow IPC vs row-log/JSONB block format

- **Run ID / artifact:** `benchmarks/results/EXP-002/20261231T152428Z/` (all numbers below are **Measured (this goal)** unless stated)
- **Task:** EXP-002; **Gate:** ADR-004 (codec/size calibrated by experiment); feeds EXP-003/EXP-004
- **Fixture:** seed `20261231`, clock anchor `2026-12-31T00:00:00+00:00`, distributions (sparse=target 256 B, reference=target 512 B, typical=target 1024 B, verbose=target 4096 B) canonical JSON payload; deterministic.
- **Evidence labels:** every measured figure is **Measured (this goal)** and traceable to `raw/measures.jsonl`, `raw/blocks.jsonl`, `raw/checks.jsonl`, `summary.json`; historical/model numbers are not used as results.

## Errata and provenance

- **Erratum:** Retracted: `parquet_zstd3_rg131072` results from run `20261231T152428Z` are excluded from `summary.json`, `README.md`, `summary.md`, and every claim. The run-time Parquet writer passed batches smaller than `row_group_size` to `write_batch`, so requested 131,072-row groups were written as 65,536-row groups: every raw `parquet_zstd3_rg131072` timing/full row is a duplicate of `parquet_zstd3_rg65536` (identical encoded bytes and SHA-256 across all four distributions). 24 raw timing/full measurement rows and 24 raw checks (20 timing round-trip/schema + 4 timing determinism) belong to the invalid variant and are excluded; derived checks are 244 total / 241 passed / 236 required / 8 info / 0 required failures. Raw files are retained unchanged as audit evidence; do not cite `rg131072` results unless rerun with the fixed harness.
- **Erratum:** Relabelled: `adaptive_to_fit_target` block configs were hand-picked fixed row-group sizes (16,384 or 4,096 rows) calibrated to payload classes, not runtime adaptive row-group selection. Derived config, summary, and reports label them `calibrated_fixed_rows`; their 3 required target checks remain passed.
- **Erratum:** Corrected: `ipc_uncompressed` full-scale encode timing from the counting sink is not a valid CPU measurement (`verification=size_only_counting_sink_no_disk_file`, `encode_includes_file_write=false`). Derived summary sets `encode_timing_valid=false` and null timing fields; reports render `—`. Its size/hash result remains valid and its 100k round-trip/determinism checks remain valid.
- **Erratum:** Retracted: `cleanup.no_datasets_committed` was an unverified constant and is dropped from derived summary and reports; measured cleanup counters remain.
- **Erratum:** Unchanged: the 3 fixed-65,536-row block target misses (typical 64 MiB, verbose 64 MiB, verbose 256 MiB) remain accurate non-required info failures.
- **Run-time harness source SHA-256:** `7ca61be137572d80a1c1a7e6232b1a18477604a9fe715c6a8a63cca05a507fa9` (recorded in `environment.txt` and `config.json`).
- **Committed harness source SHA-256:** `e608e0bc14fddaf10ec954a6d637cb1e7c79bcc9a9555e2d652d4b581bb9b577`. The committed harness is not claimed to be byte-for-byte identical to the run-time harness; see post-run changes below.
- **Post-run changes (do not alter raw measurements):**
  - Fixed `exp002/codecs.py` Parquet file/bytes writers to re-chunk incoming batches into `row_group_size` row groups (`write_table` over `_row_group_tables`) and added a regression test with batch size smaller than row group size.
  - Renamed `adaptive_to_fit_target` / `adaptive_configs` to `calibrated_fixed_rows` / `calibrated_fixed_configs` in the committed harness and derived artifacts.
  - Made reproduce commands repo-relative; marked generated required checks explicitly; dropped `cleanup.no_datasets_committed`; normalized counting-sink encode timing; added errata/provenance rendering.
  - Excluded invalid `parquet_zstd3_rg131072` rows/checks from derived summary and report without editing raw measurements, `config.json`, or `environment.txt`.
  - No benchmark rerun was performed; valid raw measurements were not re-measured.
- **Raw immutability:** `raw/measures.jsonl`, `raw/blocks.jsonl`, `raw/checks.jsonl`, `raw/progress.log`, `raw/unit-tests.log`, `raw/commands.log`, `environment.txt`, and `config.json` are immutable run records; derived `summary.json`, `README.md`, `summary.md`, and `SHA256SUMS` were regenerated with the errata above.
- **Host metadata:** `environment.txt` and `config.json` are immutable run-time records captured at run time (commit `1bb213e`, dirty worktree, hostname/user paths, Python path, and co-tenant Docker containers). They retain legacy labels/fields (`adaptive_to_fit_target`, `adaptive_configs`, `parquet_zstd3_rg131072` variant entries, `cleanup.no_datasets_committed`) and were not edited; they describe the run environment, not the final committed tree.
- **Raw checks schema:** Raw `raw/checks.jsonl` was written by the run-time harness, where only the 11 `block_target_met` rows carried `required` (3 required calibrated checks and 8 non-required fixed-row-group info checks); the other 257 raw checks omitted the key. The committed harness marks every generated check with `required`; derived counts treat all non-`block_target_met` checks as required and exclude the 24 invalid-variant checks. Raw checks remain unchanged as immutable evidence.

## Question, hypothesis, variants, acceptance

- **Question:** which encoding/compression and row-group/block sizing should FMT-002 and ADR-004 adopt for sealed event blocks?
- **Hypothesis (pre-registered):** Parquet+Zstd over canonical event columns compresses 512 B reference payloads materially better than row-log/JSONB at acceptable encode/decode CPU, with useful row-group pruning; accept if ≥2× lower total bytes/event than row baseline on reference payload and encode ≤100 µs/event single-threaded.
- **Variants:** Parquet+Zstd levels 1/3/6/9, row group 65,536 rows plus calibrated fixed-row-group block configs, dictionary on/off, page checksums on; Arrow IPC uncompressed and Zstd level 3; row-log/JSONB baseline on disposable PostgreSQL 18 (fresh schema per run, direct COPY, same columns/checks/PK/2 B-tree indexes, fillfactor=100, not the Rust engine).
- **Controls:** single host/process, same deterministic fixture rows per distribution, fixture construction excluded from timed work, file-only comparison separate from PostgreSQL storage; single-threaded codec pool (Arrow cpu/io threads=1, Parquet use_threads=False); 5 independent runs per timing configuration at N=100,000; full streaming scale checks at N=1,000,000; row baseline at N=50,000 ×5.

## Headline results

**Measured (this goal)**: default Parquet+Zstd level 3 / 65,536-row row groups at N=1,000,000 vs row-log/JSONB baseline at N=50,000 per distribution:

| Distribution | Raw payload B/ev | Parquet zstd3 (1M) B/ev | Row-log total (50k) B/ev | Row / Parquet ratio | Parquet encode µs/ev (100k, median) | Decode µs/ev (100k, median, incl SHA-256) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| sparse | 256 | 48.0 | 717.9 | 14.96× | 0.87 | 0.38 |
| reference | 512 | 91.0 | 1053.7 | 11.58× | 1.73 | 0.57 |
| typical | 1024 | 150.0 | 1874.3 | 12.50× | 1.88 | 0.81 |
| verbose | 4096 | 494.9 | 2290.0 | 4.63× | 5.84 | 2.65 |

- Reference acceptance: row-log/Parquet ratio **11.58×** (≥2× required: **True**); default encode **1.73 µs/event** (≤100 µs required: **True**).
- Verdict: **Parquet+Zstd default beats row-log on size by >=2x and stays within the 100us encode budget**

## Timing matrix — N=100,000 ×5 independent runs

Table values are median (min–max) across 5 runs; per-run values and nearest-rank p50/p95 (p95=max for n=5; sample-size caveat) are in `summary.json` and raw rows in `raw/measures.jsonl`. Decode includes mandatory external SHA-256 verification. Encode excludes external checksum computation; checksum verify time is recorded separately.

### Distribution: sparse (256 B canonical JSON payload)

| Variant | Compressed B/ev | Ratio vs payload | Encode µs/ev | Decode µs/ev | Encode MB/s encoded | Round-trip | Deterministic |
| --- | ---: | ---: | ---: | ---: | ---: | --- | --- |
| parquet_zstd3_rg65536 | 48.4 (48.4–48.4) | 0.189 | 0.87 (0.84–0.91) | 0.38 (0.35–0.67) | 55.6 | pass | yes |
| parquet_zstd1_rg65536 | 53.2 (53.2–53.2) | 0.208 | 0.81 (0.78–0.83) | 0.38 (0.35–0.39) | 66.0 | pass | yes |
| parquet_zstd6_rg65536 | 43.4 (43.4–43.4) | 0.170 | 2.08 (2.07–2.16) | 0.32 (0.32–0.33) | 20.9 | pass | yes |
| parquet_zstd9_rg65536 | 41.9 (41.9–41.9) | 0.164 | 3.27 (3.03–3.49) | 0.33 (0.31–0.34) | 12.8 | pass | yes |
| parquet_zstd3_rg65536_nodict | 43.5 (43.5–43.5) | 0.170 | 0.75 (0.74–0.86) | 0.37 (0.36–0.37) | 57.9 | pass | yes |
| ipc_uncompressed | 379.0 (379.0–379.0) | 1.481 | 0.08 (0.05–0.11) | 0.16 (0.16–0.16) | 4571.1 | pass | yes |
| ipc_zstd3 | 49.4 (49.4–49.4) | 0.193 | 0.52 (0.52–0.53) | 0.23 (0.23–0.25) | 94.2 | pass | yes |

### Distribution: reference (512 B canonical JSON payload)

| Variant | Compressed B/ev | Ratio vs payload | Encode µs/ev | Decode µs/ev | Encode MB/s encoded | Round-trip | Deterministic |
| --- | ---: | ---: | ---: | ---: | ---: | --- | --- |
| parquet_zstd3_rg65536 | 91.4 (91.4–91.4) | 0.179 | 1.73 (1.36–1.90) | 0.57 (0.55–1.66) | 52.9 | pass | yes |
| parquet_zstd1_rg65536 | 92.8 (92.8–92.8) | 0.181 | 1.34 (1.21–1.91) | 0.58 (0.55–0.68) | 69.5 | pass | yes |
| parquet_zstd6_rg65536 | 84.8 (84.8–84.8) | 0.166 | 4.04 (3.85–6.25) | 0.52 (0.49–0.59) | 21.0 | pass | yes |
| parquet_zstd9_rg65536 | 78.2 (78.2–78.2) | 0.153 | 6.83 (6.56–7.07) | 0.56 (0.49–0.59) | 11.5 | pass | yes |
| parquet_zstd3_rg65536_nodict | 86.5 (86.5–86.5) | 0.169 | 1.43 (1.27–1.65) | 0.59 (0.56–0.93) | 60.3 | pass | yes |
| ipc_uncompressed | 635.0 (635.0–635.0) | 1.240 | 0.07 (0.06–0.18) | 0.32 (0.27–0.42) | 9130.0 | pass | yes |
| ipc_zstd3 | 91.5 (91.5–91.5) | 0.179 | 1.05 (1.00–2.06) | 0.42 (0.38–0.56) | 87.3 | pass | yes |

### Distribution: typical (1024 B canonical JSON payload)

| Variant | Compressed B/ev | Ratio vs payload | Encode µs/ev | Decode µs/ev | Encode MB/s encoded | Round-trip | Deterministic |
| --- | ---: | ---: | ---: | ---: | ---: | --- | --- |
| parquet_zstd3_rg65536 | 150.4 (150.4–150.4) | 0.147 | 1.88 (1.87–2.05) | 0.81 (0.79–0.90) | 79.9 | pass | yes |
| parquet_zstd1_rg65536 | 153.8 (153.8–153.8) | 0.150 | 1.79 (1.75–1.86) | 0.83 (0.83–1.51) | 85.9 | pass | yes |
| parquet_zstd6_rg65536 | 142.2 (142.2–142.2) | 0.139 | 6.77 (6.34–7.51) | 0.81 (0.75–0.86) | 21.0 | pass | yes |
| parquet_zstd9_rg65536 | 129.2 (129.2–129.2) | 0.126 | 9.43 (9.20–11.19) | 0.69 (0.67–0.75) | 13.7 | pass | yes |
| parquet_zstd3_rg65536_nodict | 145.5 (145.5–145.5) | 0.142 | 1.83 (1.80–2.57) | 0.83 (0.80–0.85) | 79.4 | pass | yes |
| ipc_uncompressed | 1147.0 (1147.0–1147.0) | 1.120 | 0.09 (0.09–0.29) | 0.49 (0.47–0.72) | 12433.3 | pass | yes |
| ipc_zstd3 | 149.4 (149.4–149.4) | 0.146 | 1.62 (1.59–1.68) | 0.57 (0.57–0.59) | 92.2 | pass | yes |

### Distribution: verbose (4096 B canonical JSON payload)

| Variant | Compressed B/ev | Ratio vs payload | Encode µs/ev | Decode µs/ev | Encode MB/s encoded | Round-trip | Deterministic |
| --- | ---: | ---: | ---: | ---: | ---: | --- | --- |
| parquet_zstd3_rg65536 | 495.4 (495.4–495.4) | 0.121 | 5.84 (5.60–6.01) | 2.65 (2.40–3.26) | 84.8 | pass | yes |
| parquet_zstd1_rg65536 | 502.6 (502.6–502.6) | 0.123 | 5.76 (5.49–6.71) | 2.82 (2.60–3.43) | 87.3 | pass | yes |
| parquet_zstd6_rg65536 | 466.6 (466.6–466.6) | 0.114 | 20.37 (19.03–22.47) | 2.26 (2.23–2.52) | 22.9 | pass | yes |
| parquet_zstd9_rg65536 | 421.6 (421.6–421.6) | 0.103 | 32.34 (30.15–48.96) | 1.99 (1.91–3.00) | 13.0 | pass | yes |
| parquet_zstd3_rg65536_nodict | 490.5 (490.5–490.5) | 0.120 | 5.83 (5.57–7.39) | 2.45 (2.42–2.94) | 84.2 | pass | yes |
| ipc_uncompressed | 4219.0 (4219.0–4219.0) | 1.030 | 0.36 (0.30–1.68) | 1.83 (1.76–3.25) | 11718.7 | pass | yes |
| ipc_zstd3 | 487.7 (487.7–487.7) | 0.119 | 5.24 (5.06–7.38) | 2.01 (1.84–2.69) | 93.0 | pass | yes |

## Full streaming scale — N=1,000,000 per distribution (single run per variant)

Full encode wall includes block file write where a file was written and excludes fixture batch generation and SHA-256 computation (both timed separately in raw records); decode includes external SHA-256 verification. zstd3/65k and IPC zstd3 are stream round-trip verified against regenerated fixture batches; levels 1/6, IPC uncompressed are size/hash-only at 1M (round-trip and determinism verified at 100k ×5 above). `ipc_uncompressed` full size uses a discarding seekable counting sink to avoid a ~4.2 GB temporary file for verbose; its encode timing is not a valid CPU measurement and is shown as `—`.

| Distribution | Variant | Compressed B/ev | Ratio vs payload | Encode µs/ev | Decode µs/ev | Verification |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| sparse | parquet_zstd3_rg65536 | 48.0 | 0.187 | 0.93 | 0.49 | file_encode_size_sha_stream_roundtrip |
| sparse | parquet_zstd1_rg65536 | 53.0 | 0.207 | 0.88 | — | file_encode_size_sha_no_roundtrip |
| sparse | parquet_zstd6_rg65536 | 43.2 | 0.169 | 2.55 | — | file_encode_size_sha_no_roundtrip |
| sparse | ipc_zstd3 | 49.2 | 0.192 | 0.70 | 0.29 | file_encode_size_sha_stream_roundtrip |
| sparse | ipc_uncompressed | 379.0 | 1.480 | — | — | size_only_counting_sink_no_disk_file |
| reference | parquet_zstd3_rg65536 | 91.0 | 0.178 | 1.41 | 0.59 | file_encode_size_sha_stream_roundtrip |
| reference | parquet_zstd1_rg65536 | 92.5 | 0.181 | 1.26 | — | file_encode_size_sha_no_roundtrip |
| reference | parquet_zstd6_rg65536 | 84.6 | 0.165 | 4.45 | — | file_encode_size_sha_no_roundtrip |
| reference | ipc_zstd3 | 91.3 | 0.178 | 1.11 | 0.42 | file_encode_size_sha_stream_roundtrip |
| reference | ipc_uncompressed | 635.0 | 1.240 | — | — | size_only_counting_sink_no_disk_file |
| typical | parquet_zstd3_rg65536 | 150.0 | 0.146 | 2.26 | 0.84 | file_encode_size_sha_stream_roundtrip |
| typical | parquet_zstd1_rg65536 | 153.5 | 0.150 | 1.92 | — | file_encode_size_sha_no_roundtrip |
| typical | parquet_zstd6_rg65536 | 142.0 | 0.139 | 6.74 | — | file_encode_size_sha_no_roundtrip |
| typical | ipc_zstd3 | 149.1 | 0.146 | 1.73 | 0.61 | file_encode_size_sha_stream_roundtrip |
| typical | ipc_uncompressed | 1147.0 | 1.120 | — | — | size_only_counting_sink_no_disk_file |
| verbose | parquet_zstd3_rg65536 | 494.9 | 0.121 | 6.09 | 2.79 | file_encode_size_sha_stream_roundtrip |
| verbose | parquet_zstd1_rg65536 | 502.3 | 0.123 | 6.54 | — | file_encode_size_sha_no_roundtrip |
| verbose | parquet_zstd6_rg65536 | 466.4 | 0.114 | 20.74 | — | file_encode_size_sha_no_roundtrip |
| verbose | ipc_zstd3 | 487.5 | 0.119 | 5.46 | 1.97 | file_encode_size_sha_stream_roundtrip |
| verbose | ipc_uncompressed | 4219.0 | 1.030 | — | — | size_only_counting_sink_no_disk_file |

### Row-group statistics and pruning (Parquet zstd3 rg65k, N=1,000,000)

| Distribution | Row groups | Stats check | Pruned row groups for time == | Filtered rows | Filtered read ms | Row groups for time ≥ | Row groups for event_type == |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| sparse | 16 | pass | 1 / 16 | 1 | 314.2 | 9 / 16 | 16 / 16 |
| reference | 16 | pass | 1 / 16 | 1 | 33.6 | 9 / 16 | 16 / 16 |
| typical | 16 | pass | 1 / 16 | 1 | 56.1 | 9 / 16 | 16 / 16 |
| verbose | 16 | pass | 1 / 16 | 1 | 190.6 | 9 / 16 | 16 / 16 |

## Block splitting — N=1,000,000, Parquet+Zstd level 3

Targets are uncompressed Arrow row-group bytes: 64 MiB and 256 MiB. With a fixed 65,536-row row group, larger payload classes produce row groups above the smaller target (recorded as `target_met=false`, not hidden); calibrated fixed-row-group configurations (hand-picked 16,384/4,096 rows, not runtime row-group selection) show the target is reachable when row-group row count is calibrated to payload size. Encode wall includes block file write and excludes fixture generation and SHA-256 computation; decode includes external SHA-256 verification. Per-block audit (hashes, sizes, row groups) is in `raw/blocks.jsonl`.

| Distribution | Variant | Row group rows | Target | Blocks | Compressed B/ev | Max block uncompressed MiB | Target met | Encode µs/ev | Decode µs/ev | Overhead vs single file |
| --- | --- | ---: | --- | ---: | ---: | ---: | --- | ---: | ---: | ---: |
| sparse | parquet_zstd3_rg65536_block64MiB | 65536 | 64 MiB | 8 | 48.0 | 47.4 | yes | 0.90 | 0.39 | 13 KiB (+0.03%) |
| sparse | parquet_zstd3_rg65536_block256MiB | 65536 | 256 MiB | 2 | 48.0 | 236.9 | yes | 0.96 | 0.58 | 2 KiB (+0.00%) |
| reference | parquet_zstd3_rg65536_block64MiB | 65536 | 64 MiB | 15 | 91.0 | 50.0 | yes | 2.84 | 0.75 | 26 KiB (+0.03%) |
| reference | parquet_zstd3_rg65536_block256MiB | 65536 | 256 MiB | 3 | 91.0 | 238.1 | yes | 1.52 | 0.76 | 4 KiB (+0.00%) |
| typical | parquet_zstd3_rg65536_block64MiB | 65536 | 64 MiB | 16 | 150.0 | 71.7 | NO | 2.84 | 0.92 | 28 KiB (+0.02%) |
| typical | parquet_zstd3_rg65536_block256MiB | 65536 | 256 MiB | 5 | 150.0 | 233.6 | yes | 2.14 | 0.92 | 7 KiB (+0.01%) |
| verbose | parquet_zstd3_rg65536_block64MiB | 65536 | 64 MiB | 16 | 494.9 | 263.7 | NO | 6.77 | 2.76 | 28 KiB (+0.01%) |
| verbose | parquet_zstd3_rg65536_block256MiB | 65536 | 256 MiB | 16 | 494.9 | 263.7 | NO | 6.34 | 3.01 | 28 KiB (+0.01%) |
| typical | parquet_zstd3_rg16384_block64MiB | 16384 | 64 MiB | 21 | 151.6 | 53.8 | yes | 2.24 | 0.85 | 1588 KiB (+1.08%) |
| verbose | parquet_zstd3_rg4096_block64MiB | 4096 | 64 MiB | 82 | 501.2 | 49.4 | yes | 6.68 | 2.80 | 6187 KiB (+1.28%) |
| verbose | parquet_zstd3_rg16384_block256MiB | 16384 | 256 MiB | 21 | 496.8 | 197.8 | yes | 6.83 | 3.28 | 1864 KiB (+0.39%) |

## Row-log/JSONB baseline — disposable PostgreSQL 18, N=50,000 ×5 runs/distribution

Direct COPY into a fresh-schema non-partitioned table shaped from `events.events` DDL (same columns/checks/PK + 2 secondary B-tree indexes, fillfactor=100), fresh schema per run, `COPY ... TO STDOUT` scan to `/dev/null`, full-row canonical JSON round-trip hash verified. Not the Rust ingest engine; partitioning, dedupe, signals and consumers are excluded. N=50,000 is smaller than the 1M block scale and is labelled as such. Encode CPU includes client canonical-row validation/JSON serialization and CSV formatting; insert/scan net subtract psql/docker startup.

| Distribution | Total DB B/ev | Heap+TOAST B/ev | Index B/ev | Properties pg_column_size avg | Encode µs/ev | Insert net µs/ev | Scan net µs/ev | Round-trip |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| sparse | 717.9 (717.9–717.9) | 484.3 (484.3–484.3) | 233.6 (233.6–233.6) | 317.4 | 19.7 (16.4–24.8) | 24.9 (20.9–29.7) | 2.1 (0.0–5.6) | pass |
| reference | 1053.7 (1053.7–1053.7) | 820.0 (820.0–820.0) | 233.6 (233.6–233.6) | 633.3 | 56.3 (21.0–72.3) | 88.2 (26.4–117.9) | 4.6 (2.6–12.3) | pass |
| typical | 1874.3 (1874.3–1874.5) | 1640.7 (1640.7–1640.9) | 233.6 (233.6–233.6) | 1254.2 | 31.8 (29.2–39.0) | 38.8 (32.9–47.1) | 7.3 (5.2–13.6) | pass |
| verbose | 2290.0 (2290.0–2290.0) | 2056.4 (2056.4–2056.4) | 233.6 (233.6–233.6) | 1657.3 | 85.4 (80.6–93.9) | 113.2 (106.1–120.3) | 25.8 (23.1–33.1) | pass |

## Correctness checks

- 241/244 checks passed; required failures: 0. Full list: `raw/checks.jsonl`; unit test log: `raw/unit-tests.log`.
- Determinism: every timing configuration produced identical SHA-256 across all 5 independent runs; fixture digest matches across batch sizes; round-trip compares all columns/values including canonical JSON Unicode/quotes/numbers and promoted columns.
- Malformed input fails loudly: Parquet wrong/truncated/garbage checksum/integrity checks; Arrow IPC truncated/garbage and external SHA-256 mismatch; row-log invalid JSON/enum/type/oversize rejected. Arrow IPC has no internal page/frame checksum, so raw bit-flip detection relies on the mandatory external block SHA-256 (ADR-004); documented as a format limitation, not hidden.
- Row-group statistics validated per row group at 1M for `occurred_at` min/max and non-nullable null counts; pruning test reads one matching row via time predicate.

## Limitations and threats to validity

- Synthetic deterministic fixture (fixed templates/vocabulary/padding) compresses better than arbitrary customer JSON; absolute B/event is not a production capacity guarantee (R-19).
- Single Apple M1 host/process, PyArrow 24.0.0 / zstd library via PyArrow, not Rust `arrow`/`parquet`; CPU is not a server-class measurement; no DataFusion/DuckDB integration in this experiment (EXP-001).
- Timing matrix N=100,000 ×5 runs; full scale N=1,000,000 is single run per variant/distribution (size/hash-only for levels 1/6, IPC uncompressed). p95 equals max for n=5 (sample-size caveat); no p99 claim.
- Row-log baseline is direct COPY/SQL at N=50,000 ×5, not the Rust ingest engine and excludes partitioning/dedupe/signals/consumers, WAL, TOAST compression tuning and page/btree bloat beyond one fresh load; total bytes include PK + 2 secondary indexes.
- Block targets use uncompressed Arrow `nbytes` rounded to 64 MiB / 256 MiB. Fixed 65,536-row row groups exceed the 64 MiB target for typical/verbose payloads and the 256 MiB target for verbose; calibrated fixed-row-group configurations (hand-picked 16,384/4,096 rows) demonstrate feasibility but change compression/row-group granularity and add per-block overhead.
- Page checksum kept on (ADR-004 defence-in-depth); external SHA-256 is mandatory on read and included in decode timing. Parquet page-checksum overhead was not isolated as a separate variant.
- TEMPORARY files deleted per configuration; peak temporary disk recorded in summary; PG container is disposable and torn down after the run; co-tenant containers may exist on the same Docker VM.
- Declination: full 1M uncompressed Arrow IPC round-trip not written to disk (would require ~4.2 GB for verbose, exceeding temp budget); exact size measured with discarding seekable counting sink and uncompressed round-trip verified at 100k ×5; its full encode timing is shown as `—` because it is not a valid CPU measurement.

## Reproduce / commands

```
cd "$(git rev-parse --show-toplevel)"
python3 experiments/EXP-002/run.py --stage all --out-dir benchmarks/results/EXP-002/20261231T152428Z --runs 5 --timing-n 100000 --full-n 1000000 --pg-n 50000 --pg-runs 5 --pg-container oe-pg18-exp002-2 --pg-port 55441
# disposable PG18 setup/teardown:
OPENENGAGE_PG18_CONTAINER=oe-pg18-exp002-2 OPENENGAGE_PG18_PORT=55441 bash bench/postgres18/disposable.sh up
OPENENGAGE_PG18_CONTAINER=oe-pg18-exp002-2 OPENENGAGE_PG18_PORT=55441 bash bench/postgres18/disposable.sh down
```

Raw rows: `raw/measures.jsonl`; per-block: `raw/blocks.jsonl`; checks: `raw/checks.jsonl`; unit tests: `raw/unit-tests.log`; query/pruning plan: `query-plans/parquet-pruning.txt`; environment: `environment.txt`; manifest: `fixture-manifest.json`; machine summary: `summary.json`; aggregate tables: `summary.md`.

