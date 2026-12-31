# EXP-004 — Row log vs block WAL, physical storage and amplification

- **Run ID / artifact:** `benchmarks/results/EXP-004/20261231T181339Z/`
- **Evidence labels:** **Measured (this goal)** figures are traceable to `raw/measures.jsonl`, `raw/checks.jsonl`, `raw/fault.jsonl` and `summary.json`; **Calculated** values are derived arithmetic; **Modelled** values are extrapolations and are not measured.
- **Task:** EXP-004; **Gate:** ADR-003, ADR-018; downstream FMT-002/STO-003, capacity and storage-cost models.
- **Fixture:** deterministic EXP-002 fixture, seed `20261231`, clock anchor `2026-12-31T00:00:00+00:00`, distributions `{'sparse': 256, 'reference': 512, 'typical': 1024, 'verbose': 4096}`; canonical JSON payloads; synthetic, no PII/secrets.

## Question, hypothesis, variants, acceptance

- **Question:** how much WAL and physical database storage do row-log inserts cost versus immutable Parquet blocks + manifest visibility in PostgreSQL 18, and what do compaction and late-event re-seal add?
- **Hypothesis (pre-registered):** row-per-event inserts + indexes produce high WAL and database bytes/event; sealing closed windows into Parquet blocks preserves logical events with lower steady-state bytes/event, while compaction adds temporary read/write amplification and WAL that must be budgeted.
- **Variants:** (a) row log baseline on fresh DB, batches ≤250, `synchronous_commit=on`, `fsync=on`; (b) direct block write + SQL checksum verification + manifest commit (EXTERNAL, plus EXTENDED sensitivity); hybrid row-log ingest → seal → delete source log only after manifest commit; (c) level merge and late-event re-seal, measuring temporary peak; cross-distribution 100k sparse/reference/typical/verbose; promoted-column overhead; fault-injection crash boundaries.
- **Controls:** disposable PostgreSQL 18 container, fresh database per run, `CHECKPOINT` before each run, identical settings, `pg_current_wal_lsn()`/`pg_wal_lsn_diff` equivalent LSN delta and `pg_stat_wal` before/after, checkpoint/WAL FPI counters and autovacuum counters recorded; fixture construction excluded from DB path timing.
- **Acceptance rule:** publish measured WAL/event and primary bytes/event for row and block paths with run ranges; separate measured from modelled; evaluate whether 1.3–2× headroom covers compaction peak or state the measured requirement.

## Headline results

All headline figures below are **Measured (this goal)** (median and min–max of independent fresh-database runs; nearest-rank p50/p95 reported in `summary.json`; with n=5 p95 equals max — sample-size caveat).

| Path | Events | WAL B/event (median, min–max) | WAL B/commit | DB B/event | Peak vs pre | Peak vs steady | Write amp. | Loss/dup |
| --- | ---: | --- | ---: | --- | ---: | ---: | ---: | --- |
| Row log (`row_log_1m_reference`) | 1,000,000 | 1853.3 (1451.1–1881.7) | 463329 (362765–470420) | 1055.5 (1055.5–1055.5) | 1.00× | 1.00× | 4.58 | 0 (checks pass) |
| Block direct (`block_direct_external_1m_reference`) | 1,000,000 | 97.3 (97.3–97.5) | 5720842 (5720842–5737880) | 94.6 (94.6–94.6) | 1.00× | 1.00× | 0.30 | 0 (checks pass) |
| Hybrid seal (`hybrid_seal_1m_reference`) | 1,000,000 | 3198.5 (3155.1–3198.9) | 792286 (781557–792405) | 94.6 (94.6–94.6) | 1.09× | 11.26× | 5.19 | 0 (checks pass) |

## Variance disclosure and accepted methodology deviation (methodology §4)

- **Exceeds the 20% rule:** `row_log_1m_reference` WAL median is **1,853.316 B/event** (min **1,451.059**, max **1,881.682**), so the spread `(max - min) / median` is **23.24%**, above the **20%** variance rule in `benchmarks/methodology.md` §4. Per-run WAL B/event: r0 1,875.717, r1 1,853.316, r2 1,844.394, r3 1,451.059, r4 1,881.682.
- **Source of variance:** r3 (`run_index` 3) had 2 `checkpoint_requested` / 1 checkpoint done versus 3/2 in the other runs, 45,296 WAL FPI versus 99,884–104,581, 157.9 s ingest wall versus 121.9–127.9 s, and 4 autovacuum jobs versus 2–3. This is consistent with checkpoint/autovacuum/host-timing noise on a shared host.
- **All runs retained; median robust:** no run was removed (methodology §4 forbids silent outlier removal). Excluding r3, WAL is 1,844.394–1,881.682 B/event with median 1,864.517 and **2.00%** spread. The all-5 median (1,853.316) is only 0.60% below the non-r3 median, and the worst-case cross-run row-log/block-direct WAL ratio is still **14.88×** (min row-log 1,451.059 / max block-direct 97.544 B/event; r3 paired ratio 14.876×).
- **Owner-visible accepted waiver:** no additional full benchmark rerun is performed for this goal. Rationale: the noise source is documented checkpoint/autovacuum/host timing, r3 is disclosed and retained, its lower row-log WAL only understates row-log cost (conservative for the block-versus-row conclusion), all correctness checks pass, and the non-r3 spread is 2.00%. Future capacity validation should control checkpoint timing or use more runs on a quiet host.

## Variant matrix

| Variant key | Kind | Distribution | Rows | Runs | WAL B/ev | DB B/ev | Compressed B/ev | Peak vs steady |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `row_log_1m_reference` | row_log | reference | 1,000,000 | 5 | 1853.3 | 1055.5 | — | 1.00× |
| `block_direct_external_1m_reference` | block_direct | reference | 1,000,000 | 5 | 97.3 | 94.6 | 91.0 | 1.00× |
| `block_direct_extended_1m_reference` | block_direct | reference | 1,000,000 | 5 | 97.3 | 94.6 | 91.0 | 1.00× |
| `hybrid_seal_1m_reference` | hybrid_seal | reference | 1,000,000 | 5 | 3198.5 | 94.6 | 91.0 | 11.26× |
| `row_log_100k_sparse` | row_log | sparse | 100,000 | 5 | 839.8 | 714.2 | — | 1.00× |
| `block_direct_external_100k_sparse` | block_direct | sparse | 100,000 | 5 | 52.6 | 51.0 | 48.4 | 1.00× |
| `row_log_100k_reference` | row_log | reference | 100,000 | 5 | 1157.9 | 1051.4 | — | 1.00× |
| `block_direct_external_100k_reference` | block_direct | reference | 100,000 | 5 | 98.5 | 95.7 | 91.4 | 1.00× |
| `row_log_100k_typical` | row_log | typical | 100,000 | 5 | 1784.3 | 1873.9 | — | 1.00× |
| `block_direct_external_100k_typical` | block_direct | typical | 100,000 | 5 | 161.4 | 156.8 | 150.4 | 1.00× |
| `row_log_100k_verbose` | row_log | verbose | 100,000 | 5 | 2191.5 | 2281.0 | — | 1.00× |
| `block_direct_external_100k_verbose` | block_direct | verbose | 100,000 | 5 | 529.4 | 514.7 | 495.4 | 1.00× |
| `level_merge` | level_merge | reference | 131,072 | 5 | 99.8 | — | — | 1.60× |
| `late_reseal` | late_reseal | reference | 45,045 | 5 | 100.9 | — | — | 1.35× |

## Compaction and amplification

**Measured (this goal)**: read amplification = bytes read / logical uncompressed input bytes; write amplification = (bytes written + job WAL) / logical uncompressed input bytes; maintenance `VACUUM FULL`/`TRUNCATE` WAL is recorded separately from job WAL.

| Job | Read amp. | Write amp. | Peak vs pre | Peak vs steady | WAL B/ev | Seal visibility s | Seal total s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `hybrid_seal` | — | 5.186 | 1.09× | 11.26× | 3198.5 | 41.09 | 154.35 |
| `level_merge` | 0.144 | 0.301 | 1.60× | 1.60× | 99.8 | 5.91 | 6.31 |
| `late_reseal` | 0.146 | 0.304 | 1.34× | 1.35× | 100.9 | 2.23 | 2.50 |

## Promoted columns and cross-distribution

**Measured (this goal)** deterministic size-only measurement:

- With promoted columns: `91.04` B/event
- Without promoted columns: `89.33` B/event
- Overhead: `1.72` B/event (`1.92%`)

## Headroom assessment

- **Definition:** peak_vs_pre = peak database size during the temporary rewrite / database size just before the job; peak_vs_steady = peak / final steady database size after cleanup and maintenance. Database size includes the ~7.5 MB cluster/catalog baseline, so small windows are diluted. The 1.3-2x headroom rule is assessed against peak_vs_pre.
- **level_merge:** peak_vs_pre median `1.60×`, peak_vs_steady median `1.60×`.
- **late_reseal:** peak_vs_pre median `1.34×`, peak_vs_steady median `1.35×`.
- **hybrid_seal:** peak_vs_pre median `1.09×`, peak_vs_steady median `11.26×`.
- **compaction_1_3_2x_headroom_sufficient:** `True` — the key name refers to the 1.3–2× rule range; the measured result is **2× headroom sufficient and 1.3× insufficient** for the merge peak (see Notes).
- **measured_required_headroom_x:** `1.6`
- **Notes:** level_merge peak_vs_pre median 1.600x (range 1.600-1.601x); late_reseal peak_vs_pre median 1.339x (range 1.338-1.339x); hybrid_seal peak_vs_pre median 1.089x and peak_vs_steady median 11.262x. Measured required headroom (max of compaction peak_vs_pre medians) is 1.600x (1.601x worst observed); 2x headroom is sufficient and 1.3x is insufficient for the measured median.

## Modelled and calculated extrapolations

- **`late_reseal_daily`** (**Modelled**): hourly measured re-seal cost x (daily rows / hourly window rows); extrapolation, not measured; hourly_window_rows=`45000`; hourly_late_rows=`45`; daily_rows=`1000000`; daily_late_rows=`1000`; scale_factor=`22.22`; estimated_write_amplification=`0.3039`; estimated_read_amplification=`0.1458`; estimated_wal_bytes_per_event=`100.9`; estimated_daily_reseal_wal_bytes=`1.01e+08`; estimated_daily_reseal_wall_s=`55.66`; estimated_wal_bytes_per_late_event=`1.01e+05`

## Historical comparison

Historical [H] numbers are context from earlier evidence and are **not** results of this goal; deltas are **Calculated** from the measured medians above.

| Metric | Historical [H] | Measured (this goal) | Delta % | Source |
| --- | ---: | ---: | ---: | --- |
| `row_log_db_bytes_per_event` | 1,124.0 | 1055.5 | -6.10% | Historical row-log baseline [H] (1,124 B/event includes signals/dedupe consumers) |
| `base001_row_log_db_bytes_per_event` | 1,153.8 | 1055.5 | -8.52% | BASE-001 artifact benchmarks/results/BASE-001/20261231T094230Z/README.md (1,153,794,048 B / 1M events) |
| `base001_row_log_wal_bytes_per_event` | 3,375.2 | 1853.3 | -45.09% | BASE-001 artifact benchmarks/results/BASE-001/20261231T094230Z/README.md (3,375,169,568 B WAL / 1M events) |
| `block_direct_compressed_bytes_per_event` | 91.0 | 91.0 | +0.03% | EXP-002 reference Parquet result (64 MiB blocks; compressed block bytes/event) |
| `block_direct_db_bytes_per_event` | 91.0 | 94.6 | +3.91% | EXP-002 reference Parquet compressed bytes/event baseline (block-direct DB growth adds PostgreSQL row/TOAST overhead) |
| `hybrid_steady_db_bytes_per_event` | 1,124.0 | 94.6 | -91.58% | Historical row-log baseline [H] 1,124 B/event compared with hybrid steady-state DB growth |

## Correctness checks

- Checks recorded in `raw/checks.jsonl`: **435/435 passed**, failed `0`, required failed `0`.
- Covered invariants: INV-D2/D3 manifest-only visibility, building blocks invisible, crash boundaries (before manifest, mid-manifest rollback, mid-cleanup), source delete guard before manifest commit, row counts and canonical content checksums before/after compaction, no loss/dup, checksum corruption detected (SQL `sha256(data)` and Python).

## Limitations

- Synthetic deterministic EXP-002 fixture (reference/sparse/typical/verbose distributions), canonical JSON payloads, no PII or secrets; fixture construction and Python encode CPU are reported separately from PostgreSQL path timing.
- Row-log baseline is direct COPY in one psql session into a non-partitioned table shaped from events.events (same columns/checks/PK and two B-tree indexes, fillfactor 100); it excludes dedupe/signal/consumer tables and the Rust ingest engine. The historical [H] 1,124 B/event figure includes signals/dedupe, so deltas are path-shape context rather than like-for-like.
- Hybrid seal encodes the identical deterministic canonical fixture events after verifying the row-log row count and canonical JSONL digest, rather than reconstructing 16-column canonical events from legacy row-log columns; level merge and late re-seal read block bytes and late event IDs genuinely from PostgreSQL.
- Block size is 65,536 rows per block (16 blocks at 1M rows) versus EXP-002's 64 MiB blocks (15 blocks); minor Parquet framing overhead differs. Block BYTEA storage is EXTERNAL primary with EXTENDED as sensitivity; PostgreSQL settings are recorded in environment.txt/config.json.
- WAL varies with checkpoint timing and background autovacuum activity; CHECKPOINT runs before each fresh-database run and both pg_stat_wal and LSN deltas plus checkpoints/autovacuum counters are recorded. VACUUM FULL/TRUNCATE maintenance WAL is recorded separately from job WAL. No run was removed; the 23.24% row-log WAL spread and r3 checkpoint/FPI variance are disclosed above.
- `summary.json.cleanup.artifact_bytes` is `1,006,831`, a pre-derived snapshot captured before the final report files were written; the committed artifact tree is 1,279,050 B (1,276,894 B at `5d2e35b`, before this follow-up README/SHA256SUMS edit).
- pg_stat_io read/write/fsync time fields are 0 because track_io_timing=off; checkpointer write/sync time and process/child CPU (rusage) are reported instead. No quiet-host latency claim: co-tenant disposable benchmark containers observed at run start: oe-pg18-ing001, oe-pg18-srch001.
- Statistics are median and min-max over five independent fresh-database runs; p50/p95 in summary.json are nearest-rank percentiles and p95 equals the maximum for n=5, so they are not a tail-latency estimate.
- synchronous_commit=off was not measured: owner decision OQ-11 accepts synchronous_commit=on as the default and rejects a relaxed-durability default; all runs use fsync=on and synchronous_commit=on.
- Daily late-event re-seal figures are Modelled extrapolations from the measured hourly-window re-seal per-event cost, not measured; single storage device and no concurrent ingest/query workload was simulated.
- Fault injection covers protocol/crash boundaries (building block before manifest, mid-manifest rollback, partial cleanup, checksum corruption, delete guards) at 1,000 rows; it is not a full crash-recovery/PITR test.
- Promoted-column cost is a deterministic size-only block encoding measurement at 1M rows, not query performance; no production schema or code was changed.

## Reproduce

```sh
cd "$(git rev-parse --show-toplevel)"
python3 experiments/EXP-004/run.py --stage all --out-dir benchmarks/results/EXP-004/20261231T181339Z --runs 5 --n 1000000 --cross-n 100000 --late-window 45000 --late-count 45 --pg-container oe-pg18-exp004 --pg-port 55442
# disposable PG18 setup/teardown:
OPENENGAGE_PG18_CONTAINER=oe-pg18-exp004 OPENENGAGE_PG18_PORT=55442 bash bench/postgres18/disposable.sh up
OPENENGAGE_PG18_CONTAINER=oe-pg18-exp004 OPENENGAGE_PG18_PORT=55442 bash bench/postgres18/disposable.sh down
```

## Artifact contents

- `config.json`, `environment.txt`, `fixture-manifest.json`
- `raw/measures.jsonl` (per-run raw measurements, phase snapshots, sizes, checks) — immutable run record
- `raw/checks.jsonl`, `raw/fault.jsonl`, `raw/progress.log`, `raw/commands.log`, `raw/unit-tests.log`, `raw/fixture.jsonl`
- `summary.json`, `summary.md`, `README.md`, `SHA256SUMS`
