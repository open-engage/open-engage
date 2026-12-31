# EXP-004 harness — row log vs block WAL, physical storage and amplification

Isolated experiment harness for `EXP-004` (PostgreSQL 18, disposable container, fresh
database per run). It measures row-log ingest, direct block write + manifest visibility,
hybrid row-log → seal → source cleanup, level merge, late-event re-seal, promoted-column
size cost and protocol/crash fault boundaries. No production code, schema or dependency is
changed.

## Layout

| File | Purpose |
| --- | --- |
| `run.py` | CLI, run config/environment, source hashes, stage orchestration, unit tests in the artifact |
| `exp004/wal.py` | LSN/WAL snapshot parsing and delta, nearest-rank percentiles, summaries |
| `exp004/model.py` | Visibility/cleanup invariants (INV-D2/D3), ID reconciliation, amplification and peak-ratio formulas |
| `exp004/blocks.py` | Canonical sorting/digest wrapper, block encode/decode, schema fingerprint, late fixture |
| `exp004/pg.py` | `psql` driver: DDL, fresh DB lifecycle, COPY ingest, block protocol, guards, maintenance |
| `exp004/measure.py` | Snapshots (`pg_stat_wal`, checkpoints, I/O, DB size, relation sizes), fixture cache, block verification, checks |
| `exp004/variants.py` | Variant runners and fault-injection scenarios |
| `exp004/report.py` | Summary validation, artifact README/summary rendering, reproduce commands |
| `exp004/finalize.py` | Aggregation, completeness/cleanup checks, historical/modelled/headroom sections, SHA256SUMS |
| `tests/test_exp004.py` | Unit + PostgreSQL-gated integration tests (skip cleanly without PG env) |

Deterministic fixture, codecs and row-log serialization are reused from
`experiments/EXP-002/exp002/` (`fixture.py`, `codecs.py`, `rowlog.py`); the reused files are
hash-recorded in the artifact. The canonical digest wrapper normalizes all-valid validity
bitmaps that sorting/concatenation can attach differently from the source and normalizes
nullable null-slot bytes while preserving canonical validity, so uninitialized Arrow
value-buffer bytes under SQL NULL cannot change a logical digest (EXP-002 itself is
unchanged). Regression tests `test_logical_digest_ignores_null_slot_garbage` and
`test_logical_digest_roundtrip_with_garbage_null_slots` cover this.

## Usage

Start a disposable PostgreSQL 18 container (from repository root):

```bash
OPENENGAGE_PG18_CONTAINER=oe-pg18-exp004 OPENENGAGE_PG18_PORT=55442 \
  bash bench/postgres18/disposable.sh up
```

Run tests (unit tests only skip the three PostgreSQL-gated tests):

```bash
python3 -m unittest discover -s experiments/EXP-004/tests -v
EXP004_PG_CONTAINER=oe-pg18-exp004 EXP004_PG_PORT=55442 \
  python3 -m unittest discover -s experiments/EXP-004/tests -v
```

Full experiment (5 independent fresh-database runs per configuration):

```bash
python3 experiments/EXP-004/run.py --stage all \
  --out-dir benchmarks/results/EXP-004/<UTC-run-id> \
  --runs 5 --n 1000000 --cross-n 100000 --late-window 45000 --late-count 45 \
  --pg-container oe-pg18-exp004 --pg-port 55442
```

Stages: `all`, `rowlog`, `blocks`, `hybrid`, `compaction`, `fault`, `finalize`. Stages
append raw records under `<out-dir>/raw/`; `finalize` aggregates, validates the summary and
writes `SHA256SUMS` last. Database names are `oe_exp004_<tag>_r<i>_<rand6>` and dropped in
`finally`; `finalize` asserts no `oe_exp004_%` databases remain.

Tear down the container when done:

```bash
OPENENGAGE_PG18_CONTAINER=oe-pg18-exp004 OPENENGAGE_PG18_PORT=55442 \
  bash bench/postgres18/disposable.sh down
```

Use the host `python3` with `pyarrow` and `numpy` installed (this harness was executed with
Python 3.12.13, PyArrow 24.0.0, NumPy 2.4.4; PyArrow codec threads pinned to 1).

## Variants measured

- **Row log** (`row_log_<n>_<dist>`): direct `COPY` in one `psql` session into a
  non-partitioned table shaped from `events.events` (9 columns, checks, PK
  `(occurred_at, event_id)`, two B-tree indexes, fillfactor 100), batch rows 250,
  `synchronous_commit=on`, `fsync=on`; exact commit count `ceil(n/250)`.
- **Block direct** (`block_direct_external_<n>_<dist>` and
  `block_direct_extended_<n>_<dist>`): Parquet+Zstd level 3, one 65,536-row row group per
  block, SQL `sha256(data)` verification, then one manifest transaction inserting the
  epoch and marking blocks visible. Storage `EXTERNAL` is primary; `EXTENDED` is the
  sensitivity variant. No temporary copy (`peak_vs_pre = 1.0`).
- **Hybrid seal** (`hybrid_seal_<n>_<dist>`): row-log ingest → verify row count and
  canonical JSONL digest → encode canonical fixture events → block insert/SQL checksum →
  manifest commit → delete source log rows in bounded batches only after visibility →
  `VACUUM (ANALYZE)` + `TRUNCATE row_log`. WAL is split into ingest/seal/cleanup and
  maintenance phases.
- **Level merge** (`level_merge`): two 65,536-row level-0 blocks fetched and decoded from
  PostgreSQL, merged/sorted and encoded as one 131,072-row level-1 block, manifest epoch 2
  supersedes old IDs, old block rows deleted, `VACUUM FULL event_blocks`; peak DB and
  maintenance WAL recorded separately.
- **Late re-seal** (`late_reseal`): 45,000-row base block + 45 late events (0.1%) in the
  rolled-over `row_log` with `occurred_at` inside the base window; merge base bytes
  decoded from PostgreSQL with late fixture rows, manifest epoch+1, delete old base block
  and late log, maintenance `VACUUM FULL event_blocks` + `TRUNCATE row_log`. Daily cost is
  **Modelled** (extrapolated from hourly per-event cost), not measured.
- **Promoted columns** (`promoted_columns`): deterministic size-only 1M-row encoding with
  and without `promoted_*` columns; overhead % (not query performance).
- **Fault injection** (1,000 rows): building block before manifest (delete guard), mid-
  manifest rollback, post-commit visibility, partial cleanup resume, checksum corruption
  detection and delete guards.
- **`synchronous_commit=off`:** not measured (owner decision OQ-11 accepts
  `synchronous_commit=on` default; no relaxed durability default).

## Metrics and controls

- WAL from `pg_current_wal_lsn()` delta (converted with `pg_wal_lsn_diff` semantics) and
  `pg_stat_wal` before/after per phase; WAL B/event and B/commit.
- PostgreSQL database growth split into heap/TOAST/index/table/total for `row_log`,
  `event_blocks`, `block_manifest`, plus block BYTEA and manifest sizes.
- `pg_stat_checkpointer`, `pg_stat_io`, `pg_stat_database`, autovacuum counters, process
  and child CPU (rusage), wall/phase timings, encode/decode/verify/seal latency.
- `CHECKPOINT` before each fresh-database run; settings asserted (`fsync=on`,
  `synchronous_commit=on`). `track_io_timing=off`, so `pg_stat_io` time fields are 0 and
  checkpointer times + CPU are reported instead.
- Read amplification = bytes read / logical uncompressed input bytes; write amplification =
  (bytes written + job WAL) / logical uncompressed input bytes; maintenance WAL is
  separated from job WAL. `peak_vs_pre` = peak DB during temporary rewrite / DB just
  before the job; `peak_vs_steady` = peak / final steady DB after cleanup/maintenance.
- Every check writes `raw/checks.jsonl`; required failures fail finalization. Statistics
  are median and min–max over 5 independent runs; nearest-rank p50/p95 in `summary.json`
  (with n=5, p95 = max, so not a tail-latency estimate).

## Artifact

Authoritative clean run `20261231T181339Z`:
[`benchmarks/results/EXP-004/20261231T181339Z/README.md`](../../benchmarks/results/EXP-004/20261231T181339Z/README.md)
(evidence: [`docs/engineering/evidence/EXP-004.md`](../../docs/engineering/evidence/EXP-004.md)).
`SHA256SUMS` covers every artifact file; verify with
`cd benchmarks/results/EXP-004/20261231T181339Z && shasum -a 256 -c SHA256SUMS`.

The earlier attempt `20261231T172626Z` is a partial failed run stopped before the null-slot
digest fix; it has no finalized summary or valid results and is marked
[`ATTEMPT-1-FAILED.md`](../../benchmarks/results/EXP-004/20261231T172626Z/ATTEMPT-1-FAILED.md).
Do not cite its numbers or mix its rows with the clean run.

## Known limitations

See the measured artifact README and evidence doc for the full list. Key limitations:

- Row-log baseline is direct `COPY` shaped from `events.events` and excludes
  dedupe/signals/consumers and the Rust ingest engine; the historical 1,124 B/event figure
  includes signals/dedupe, so deltas are path-shape context.
- Hybrid seal encodes identical canonical fixture events after verifying the row-log
  count/digest rather than reconstructing canonical events from legacy row-log columns;
  level merge and late re-seal read block bytes and late IDs genuinely from PostgreSQL.
- Blocks are 65,536 rows (16 blocks at 1M) vs EXP-002 64 MiB blocks (15 blocks). Level merge
  measures one merge step (two 65,536-row level-0 blocks to one 131,072-row level-1 block);
  cascaded multi-level merges are not separately measured.
- Synthetic deterministic fixture compressible; single host with co-tenant containers
  observed; no quiet-host latency claim. Daily late re-seal is Modelled, not measured.
- Fault injection covers protocol/crash boundaries at 1k rows, not full PITR.
- `track_io_timing=off`: I/O time fields are zero; checkpointer sync/write time and CPU
  reported.
