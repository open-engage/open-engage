# EXP-004 — Summary

- **Run ID / artifact:** `benchmarks/results/EXP-004/20261231T181339Z/`
- **Evidence labels:** **Measured (this goal)** unless marked otherwise.
- **Checks:** 435/435 passed; required failed `0`; full detail in `README.md` and `raw/checks.jsonl`.

## Headline

**Measured (this goal)** (median, min–max):

| Path | Events | WAL B/event (median, min–max) | WAL B/commit | DB B/event | Peak vs pre | Peak vs steady | Write amp. | Loss/dup |
| --- | ---: | --- | ---: | --- | ---: | ---: | ---: | --- |
| Row log (`row_log_1m_reference`) | 1,000,000 | 1853.3 (1451.1–1881.7) | 463329 (362765–470420) | 1055.5 (1055.5–1055.5) | 1.00× | 1.00× | 4.58 | 0 (checks pass) |
| Block direct (`block_direct_external_1m_reference`) | 1,000,000 | 97.3 (97.3–97.5) | 5720842 (5720842–5737880) | 94.6 (94.6–94.6) | 1.00× | 1.00× | 0.30 | 0 (checks pass) |
| Hybrid seal (`hybrid_seal_1m_reference`) | 1,000,000 | 3198.5 (3155.1–3198.9) | 792286 (781557–792405) | 94.6 (94.6–94.6) | 1.09× | 11.26× | 5.19 | 0 (checks pass) |

## Modelled

- **`late_reseal_daily`** (**Modelled**): hourly measured re-seal cost x (daily rows / hourly window rows); extrapolation, not measured; hourly_window_rows=`45000`; hourly_late_rows=`45`; daily_rows=`1000000`; daily_late_rows=`1000`; scale_factor=`22.22`; estimated_write_amplification=`0.3039`; estimated_read_amplification=`0.1458`; estimated_wal_bytes_per_event=`100.9`; estimated_daily_reseal_wal_bytes=`1.01e+08`; estimated_daily_reseal_wall_s=`55.66`; estimated_wal_bytes_per_late_event=`1.01e+05`

## Historical comparison

| Metric | Historical [H] | Measured (this goal) | Delta % | Source |
| --- | ---: | ---: | ---: | --- |
| `row_log_db_bytes_per_event` | 1,124.0 | 1055.5 | -6.10% | Historical row-log baseline [H] (1,124 B/event includes signals/dedupe consumers) |
| `base001_row_log_db_bytes_per_event` | 1,153.8 | 1055.5 | -8.52% | BASE-001 artifact benchmarks/results/BASE-001/20261231T094230Z/README.md (1,153,794,048 B / 1M events) |
| `base001_row_log_wal_bytes_per_event` | 3,375.2 | 1853.3 | -45.09% | BASE-001 artifact benchmarks/results/BASE-001/20261231T094230Z/README.md (3,375,169,568 B WAL / 1M events) |
| `block_direct_compressed_bytes_per_event` | 91.0 | 91.0 | +0.03% | EXP-002 reference Parquet result (64 MiB blocks; compressed block bytes/event) |
| `block_direct_db_bytes_per_event` | 91.0 | 94.6 | +3.91% | EXP-002 reference Parquet compressed bytes/event baseline (block-direct DB growth adds PostgreSQL row/TOAST overhead) |
| `hybrid_steady_db_bytes_per_event` | 1,124.0 | 94.6 | -91.58% | Historical row-log baseline [H] 1,124 B/event compared with hybrid steady-state DB growth |

## Limitations

- Synthetic deterministic EXP-002 fixture (reference/sparse/typical/verbose distributions), canonical JSON payloads, no PII or secrets; fixture construction and Python encode CPU are reported separately from PostgreSQL path timing.
- Row-log baseline is direct COPY in one psql session into a non-partitioned table shaped from events.events (same columns/checks/PK and two B-tree indexes, fillfactor 100); it excludes dedupe/signal/consumer tables and the Rust ingest engine. The historical [H] 1,124 B/event figure includes signals/dedupe, so deltas are path-shape context rather than like-for-like.
- Hybrid seal encodes the identical deterministic canonical fixture events after verifying the row-log row count and canonical JSONL digest, rather than reconstructing 16-column canonical events from legacy row-log columns; level merge and late re-seal read block bytes and late event IDs genuinely from PostgreSQL.
- Block size is 65,536 rows per block (16 blocks at 1M rows) versus EXP-002's 64 MiB blocks (15 blocks); minor Parquet framing overhead differs. Block BYTEA storage is EXTERNAL primary with EXTENDED as sensitivity; PostgreSQL settings are recorded in environment.txt/config.json.
- WAL varies with checkpoint timing and background autovacuum activity; CHECKPOINT runs before each fresh-database run and both pg_stat_wal and LSN deltas plus checkpoints/autovacuum counters are recorded. VACUUM FULL/TRUNCATE maintenance WAL is recorded separately from job WAL.
- pg_stat_io read/write/fsync time fields are 0 because track_io_timing=off; checkpointer write/sync time and process/child CPU (rusage) are reported instead. No quiet-host latency claim: co-tenant disposable benchmark containers observed at run start: oe-pg18-ing001, oe-pg18-srch001.
- Statistics are median and min-max over five independent fresh-database runs; p50/p95 in summary.json are nearest-rank percentiles and p95 equals the maximum for n=5, so they are not a tail-latency estimate.
- synchronous_commit=off was not measured: owner decision OQ-11 accepts synchronous_commit=on as the default and rejects a relaxed-durability default; all runs use fsync=on and synchronous_commit=on.
- Daily late-event re-seal figures are Modelled extrapolations from the measured hourly-window re-seal per-event cost, not measured; single storage device and no concurrent ingest/query workload was simulated.
- Fault injection covers protocol/crash boundaries (building block before manifest, mid-manifest rollback, partial cleanup, checksum corruption, delete guards) at 1,000 rows; it is not a full crash-recovery/PITR test.
- Promoted-column cost is a deterministic size-only block encoding measurement at 1M rows, not query performance; no production schema or code was changed.

See `README.md` for full protocol, compaction/amplification tables, headroom assessment and reproduce commands.
