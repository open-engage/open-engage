# STO-002 — Block store repository large-block write/read (PostgreSQL BYTEA + manifest)

- **Task:** STO-002
- **Run:** `20261231T203519Z`
- **Evidence label:** **Measured (this goal)**; every number below comes from `raw/results.jsonl`, `raw/time.txt`, `summary.json`, `summary.md`, `fixture-manifest.json`, `config.json`, and `environment.txt` in this directory. Throughput values are **Calculated** from median latency.
- **Commit:** `355b6071543543f3b40c17736e971daf17544248` on branch `desxz/sto-002-block-store`, clean source tree at run time (artifact files were untracked until the follow-up docs commit)
- **Harness:** `crates/engine/examples/block_store_benchmark.rs` (release build; source copy under `source/`)
- **Production code:** tests the existing FMT-003 `PgBlockRepo` (`crates/storage/src/blocks.rs`) and migration `0020_block_manifest.sql`; no production code/migration was changed by STO-002.
- **PostgreSQL:** PostgreSQL 18.7 (Debian 18.7-1.pgdg13+5) on aarch64 in disposable Docker container `oe-pg18-sto002` (image `postgres:18`, loopback `127.0.0.1:55470->5432`, no CPU/memory limits), default settings (`shared_buffers=16MB`, `work_mem=4MB`, `fsync=on`, `synchronous_commit=on`, `wal_compression=off`).

## Question / hypothesis

Can `PgBlockRepo` transactionally store immutable 1–128 MiB blocks as PostgreSQL `BYTEA` with manifest visibility, and later fetch and verify them (size + SHA-256 + exact bytes) with loud corruption errors and bounded per-operation memory on a disposable PostgreSQL 18 instance — without changing FMT-003 production code?

## Method

- 4 block sizes: 1, 16, 64, 128 MiB; 5 independent runs per size; each run gets a fresh `TestDb::fresh` database (unique `oe_test_<uuid>`, migrated through the active chain, dropped with `DROP DATABASE ... WITH (FORCE)`). One additional fresh database collects `meta` and is torn down before the timed runs.
- Deterministic payload generator `splitmix64_v1` (seed 6002, incompressible pseudorandom bytes); payloads and block IDs are deterministic per size/run (see `fixture-manifest.json`). Payload generation and migration setup are reported separately (`fixture`/`setup` records) and excluded from write/read latency.
- **Write** (1 sample/run): one transaction containing `stage_block` (BYTEA insert in `building`) + `commit_generation` (single visible block, epoch 1) + `COMMIT`; then `visible_blocks` verifies block ID/checksum/compressed_bytes. Write latency is split into `stage_ms`, `manifest_ms`, `commit_ms`.
- **Read** (3 samples/run): `load_block(block_id)` from the pool returns the full owned `BlockRecord`; the harness asserts state `Ready`, `compressed_bytes` size check, SHA-256 checksum verification, and exact byte equality with the original payload before dropping the record. No warm-up; every read is against the block written in the same run.
- **Memory:** a counting global allocator records Rust heap live/peak bytes around each operation; each sample asserts per-operation heap peak delta ≤ `5 × block_bytes + 64 MiB` (5× + 64 MiB rule) and aborts on violation. `/usr/bin/time -l` records process max RSS and wall time. This is an allocator-level measure, not server memory and not RSS per operation.
- Sequential single client, tokio `current_thread`, pool max 20 (`OPENENGAGE_DB_MAX_CONNECTIONS` unset), no RUST_LOG, no fixture overrides.
- Sample-size caveat: write n=1/run (n=5/size); read n=3/run (n=15/size). Per-run read p95 (nearest-rank rank 3/3) equals max; p99 is not measured.
- Reproduce: see `environment.txt` and the command below (defaults match this run):

```sh
# disposable PG18 (example port 55470)
OPENENGAGE_PG18_CONTAINER=oe-pg18-sto002 OPENENGAGE_PG18_PORT=55470 bench/postgres18/disposable.sh up
CARGO_PROFILE_RELEASE_DEBUG=0 CARGO_INCREMENTAL=0 cargo build -p open-engage-engine \
  --example block_store_benchmark --release --offline
OPENENGAGE_TEST_DATABASE_URL=postgres://openengage:oe_test_pass@127.0.0.1:55470/postgres \
OPENENGAGE_BLOCK_BENCH_SIZES_MIB=1,16,64,128 \
OPENENGAGE_BLOCK_BENCH_RUNS=5 OPENENGAGE_BLOCK_BENCH_READS=3 \
target/release/examples/block_store_benchmark > raw/results.jsonl 2> raw/progress.log
```

## Results

See `summary.md` for full tables, per-run values and write phase breakdown; `summary.json` has machine-readable aggregates. Headline median-of-per-run-medians (min–max of run medians in parentheses):

| Block | Write median ms | Read median ms | Write calculated MiB/s | Read calculated MiB/s | Max write heap delta | Max read heap delta | Bounded limit |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 MiB | 15.61 (14.64–19.87) | 4.13 (4.05–4.25) | 64.05 | 241.95 | 3.01 MiB | 3.78 MiB | 69 MiB |
| 16 MiB | 107.83 (104.29–114.73) | 58.88 (57.92–59.13) | 148.38 | 271.72 | 48.01 MiB | 62.64 MiB | 144 MiB |
| 64 MiB | 380.30 (377.19–431.05) | 237.74 (229.40–238.75) | 168.29 | 269.20 | 192.01 MiB | 253.92 MiB | 384 MiB |
| 128 MiB | 840.14 (832.50–902.91) | 501.85 (482.82–519.21) | 152.36 | 255.06 | 384.01 MiB | 472.72 MiB | 704 MiB |

- **Correctness:** 20/20 write samples and 60/60 read samples passed (`ok=true`); all 60 reads report `checksum_verified=true` and exact byte equality; 80/80 samples satisfy the bounded-memory assertion; `final.complete=true`.
- **Write breakdown (128 MiB, medians):** `stage_block` 828.77 ms, `commit_generation` 2.55 ms, `COMMIT` 7.95 ms, total 840.14 ms. The BYTEA stage dominates; manifest commit is ~2–3 ms across sizes.
- **Process memory:** global-allocator process heap peak `1,032,657,719` bytes (984.82 MiB; 7.69× the 128 MiB block) accumulated across all 20 fresh-database runs; external max RSS `2,353,119,232` bytes (2244.11 MiB; 17.53× the 128 MiB block); wall time 29.01 s. Final live heap after teardown: 61,998 bytes.
- **Retained read buffers:** per-run live heap after dropping `BlockRecord` rose by roughly one block per read during the 3-read loop (max 768.1 MiB = 6× block at 128 MiB; sometimes dropped back on a later read), and pool teardown freed it. Consistent with per-connection SQLx read-buffer retention; the measured rule bounds per-operation peak delta, not the connection/pool's retained buffer capacity.
- **Setup:** fresh-database migration `migrate_setup_ms` median 205.77 ms (190.43–256.69 ms, n=21); excluded from latency.

## Verdict

The existing FMT-003 repository satisfies the STO-002 acceptance evidence on this environment: transactional store + manifest publish and verified read succeed for 1–128 MiB blocks, corruption checks are covered by tests and loud-error assertions, and measured per-operation heap growth stays within the pre-registered 5×+64 MiB bound (~3.0× write, ~3.7× read at 128 MiB). Latency scales roughly linearly with block size on loopback PG18.

## Variance note (methodology §4)

Using spread = (max − min) / min of per-run medians, one of eight series exceeds the 20% guideline: 1 MiB write at 35.7% (run 4 = 19.87 ms vs 14.64–15.63 ms in the other four runs). No outlier was removed and `raw/results.jsonl` is unchanged. All other series are ≤ 14.3% (write 16 MiB 10.0%, 64 MiB 14.3%, 128 MiB 8.5%; read 1 MiB 5.0%, 16 MiB 2.1%, 64 MiB 4.1%, 128 MiB 7.5%). The 1 MiB absolute difference is about 5 ms and does not change the scaling conclusion.

## Limitations / threats to validity

- Single shared development machine (Apple M1, 16 GiB), Docker loopback, release build, default PG settings, no CPU/memory limits; numbers are not capacity claims, throughput targets, or service-level guarantees.
- Synthetic high-entropy byte payload (`splitmix64_v1`), not Parquet/Zstd-encoded event blocks; no encode/decode/compression cost, real block metadata stats, or event rows are measured.
- `load_block` returns a full owned `BlockRecord` (whole-BYTEA copy) and is bounded by the 256 MiB `MAX_BLOCK_BYTES` cap, not a chunked database stream. The harness measures heap deltas around each call, not constant-memory streaming; retained SQLx/pool connection buffers can keep ~pool_size × block-size alive until teardown (observed 768.1 MiB live-after-drop at 128 MiB in a single run; not root-caused beyond the 16 MiB scratch probe showing pool_size=2/pool_idle=1). Long-lived processes reading many distinct large blocks concurrently should be measured separately.
- Allocator tracking excludes PostgreSQL server memory, thread stacks, allocator metadata/retained pages, and mmap; RSS is ~2.24 GiB process peak for the full 20-run sequence. Process-wide peak is not a per-operation bound.
- No SIGKILL/restart crash injection, concurrent writers/readers, WAL/checkpoint volume, disk growth, retention/delete/compaction, or encryption/erasure benchmark; transactional crash-safe behavior and concurrency are covered by `crates/engine/tests/block_manifest.rs` (including the STO-002 corruption test) on disposable PG18.
- Per-run read sample count is 3 (p95 equals max, p99 not measured); one 1 MiB write spread exceeds §4 guidance and is disclosed above.
- The measured release binary (`sha256 7276888d...129b56`, size 7,091,200 bytes) was built and executed from clean commit `355b607`; after measurement a short scratch probe inspected pool state and was not included in any raw result. Artifact docs/hashes were assembled afterwards; see `environment.txt`.

## Artifact contents

- `raw/results.jsonl`, `raw/progress.log`, `raw/time.txt` — raw JSONL records (1 meta setup, 1 meta, 20 setup, 20 fixture, 20 write, 60 read, 1 final = 123 lines), harness stderr progress and `/usr/bin/time -l` output.
- `config.json`, `fixture-manifest.json`, `environment.txt` — knobs, deterministic fixture hashes/IDs/setup timings, commit/build/binary/host/PG settings.
- `summary.json`, `summary.md` — aggregates, per-run values, checks, memory observations, variance note, limitations.
- `source/` — verbatim copies of the measured harness/test/storage/migration sources at `355b607`.
- `SHA256SUMS` — SHA-256 of every artifact file except itself, computed last.
