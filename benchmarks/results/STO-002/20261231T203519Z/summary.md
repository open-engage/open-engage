# STO-002 — Block store large-block write/read benchmark summary

- **Evidence label:** **Measured (this goal)** from `raw/results.jsonl`, `raw/time.txt`, `summary.json`, `fixture-manifest.json`, `config.json`, `environment.txt` in this directory. Throughput values are **Calculated** from median latency.
- **Task:** STO-002; **run:** `20261231T203519Z`; **commit:** `355b6071543543f3b40c17736e971daf17544248`; **build:** release.
- **Environment:** Apple M1 (8 logical CPUs, 16 GiB), macOS 26.6.2, Docker `postgres:18` (PostgreSQL 18.7) loopback, default settings (`shared_buffers=16MB`, `work_mem=4MB`, `fsync=on`, `synchronous_commit=on`, `wal_compression=off`), pool max 20, single sequential client, no container CPU/memory limits.
- **Method:** 4 block sizes × 5 fresh `TestDb::fresh` databases = 20 runs (plus meta setup). Each run generates deterministic `splitmix64_v1` payload (seed 6002), writes one block + single-block manifest epoch in one transaction (`stage_block` + `commit_generation` + `COMMIT`), verifies visible metadata, then performs 3 reads via `load_block` verifying SHA-256, size, and exact bytes (read n=3/run; p95 equals max, p99 not measured). One write sample/run (n=5/size), 3 read samples/run (n=15/size).
- **Bounded-memory rule:** asserted per-operation global-allocator heap peak delta ≤ 5 × block bytes + 64 MiB; all 80 samples passed. Process-wide heap/RSS peaks include retained buffers across runs and are reported separately.

## Results

| Block | Op | n (runs) | Median of run medians (ms) | Min–max of run medians (ms) | Run spread | Calculated MiB/s | Max heap peak delta (MiB) | Bounded limit (MiB) | Max live after drop (MiB) |
| ---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 MiB | write | 5 (5) | 15.61 | 14.64–19.87 | 35.7% | 64.05 | 3.01 | 69 | n/a |
| 1 MiB | read | 15 (5) | 4.13 | 4.05–4.25 | 5.0% | 241.95 | 3.78 | 69 | 6.09 |
| 16 MiB | write | 5 (5) | 107.83 | 104.29–114.73 | 10.0% | 148.38 | 48.01 | 144 | n/a |
| 16 MiB | read | 15 (5) | 58.88 | 57.92–59.13 | 2.1% | 271.72 | 62.64 | 144 | 96.09 |
| 64 MiB | write | 5 (5) | 380.30 | 377.19–431.05 | 14.3% | 168.29 | 192.01 | 384 | n/a |
| 64 MiB | read | 15 (5) | 237.74 | 229.40–238.75 | 4.1% | 269.20 | 253.92 | 384 | 384.09 |
| 128 MiB | write | 5 (5) | 840.14 | 832.50–902.91 | 8.5% | 152.36 | 384.01 | 704 | n/a |
| 128 MiB | read | 15 (5) | 501.85 | 482.82–519.21 | 7.5% | 255.06 | 472.72 | 704 | 768.09 |

Per-run values (medians in ms):

- 1 MiB write: run1=15.61, run2=15.32, run3=14.64, run4=19.87, run5=15.63
- 1 MiB read: run1=4.24, run2=4.05, run3=4.11, run4=4.25, run5=4.13
- 16 MiB write: run1=114.73, run2=113.32, run3=106.22, run4=107.83, run5=104.29
- 16 MiB read: run1=58.81, run2=59.13, run3=57.92, run4=58.88, run5=58.90
- 64 MiB write: run1=431.05, run2=379.24, run3=377.19, run4=380.30, run5=386.22
- 64 MiB read: run1=235.66, run2=238.75, run3=237.74, run4=229.40, run5=237.95
- 128 MiB write: run1=902.91, run2=840.14, run3=839.40, run4=852.16, run5=832.50
- 128 MiB read: run1=513.12, run2=501.85, run3=482.82, run4=492.09, run5=519.21

Write transaction phase medians (ms):

| Block | stage_block | commit_generation (manifest) | COMMIT | total |
| ---: | ---: | ---: | ---: | ---: |
| 1 MiB | 6.32 | 2.25 | 3.41 | 15.61 |
| 16 MiB | 92.67 | 2.35 | 9.97 | 107.83 |
| 64 MiB | 366.97 | 2.24 | 8.49 | 380.30 |
| 128 MiB | 828.77 | 2.55 | 7.95 | 840.14 |

## Correctness checks

- 20/20 write samples `ok=true` with `manifest_epoch=1` and visible block metadata (id, checksum, compressed_bytes) verified after commit.
- 60/60 read samples `ok=true`, `checksum_verified=true`, and exact byte equality with the original payload verified after SHA-256/size checks in `load_block`.
- 80/80 samples `within_bounded_memory=true`; no failed samples and no outlier removal.
- 21 fresh-database setup migrations succeeded and were torn down; `final.complete=true`.

## Memory observations (Measured)

- Per-operation allocator heap peak delta max at 128 MiB block: write 402,668,284 bytes (384.01 MiB) / read 495,686,585 bytes (472.72 MiB); bounded limit 704 MiB (5×+64 MiB). All sizes and samples passed the rule.
- Process-wide allocator heap peak: `1032657719` bytes (984.82 MiB, 7.69× 128 MiB block); final live heap after all teardowns: `61998` bytes. External `/usr/bin/time -l` max RSS: `2353119232` bytes (2244.11 MiB, 17.53× 128 MiB block); wall time 29.01 s for all 20 runs.
- Per-run retained heap after dropping `BlockRecord` rose by roughly one block per read during the 3-read loop at 128 MiB (observed live-after-drop max 768.1 MiB = 6× block); it sometimes dropped back on a later read (2 of 5 runs at 128 MiB and the 16 MiB scratch probe) and pool teardown freed it (final live ~62 KiB). This is consistent with per-connection SQLx read-buffer retention (scratch 16 MiB probe: pool_size=2/pool_idle=1) and means `load_block` is bounded whole-block copy, not constant-memory streaming; worst-case long-lived pool buffer retention is roughly pool_size × block size and is not proven here.
- Setup migration (`migrate_setup_ms`) median 205.77 ms (min 190.43, max 256.69, n=21); excluded from timed write/read.

## Variance note (methodology §4)

Using spread = (max − min) / min of per-run medians, one of eight series exceeds the 20% guideline: 1 MiB write (35.7%, run 4 = 19.87 ms vs 14.64–15.63 ms in the other four runs; no outlier removed). All other series are ≤ 14.3% (write: 16 MiB 10.0%, 64 MiB 14.3%, 128 MiB 8.5%; read: 1 MiB 5.0%, 16 MiB 2.1%, 64 MiB 4.1%, 128 MiB 7.5%). The 1 MiB absolute difference is ~5 ms and does not affect the scaling conclusion; raw samples are unchanged.

## Verdict

At 1–128 MiB on this disposable PG18 loopback setup, transactional BYTEA block store + manifest write and verified read succeed on every sample with bounded per-operation heap growth (≤ 3.7× block including checksum verification) and roughly linear latency scaling. This is single-machine synthetic correctness/latency evidence, not a streaming-memory or capacity guarantee. See `README.md` and `docs/engineering/evidence/STO-002.md` for limitations.
