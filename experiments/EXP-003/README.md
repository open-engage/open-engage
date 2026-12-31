# EXP-003 — Whole-block BYTEA retrieval vs separate column chunks

Experiment harness for task
[`EXP-003`](../../docs/engineering/implementation/tasks/EXP-003.md) and OQ-06
(`docs/engineering/OPEN_QUESTIONS.md`). It measures PostgreSQL 18 retrieval of a whole
Parquet block stored as one `BYTEA` row against fetching separate per-column Parquet chunk
rows for narrow, wide and filtered-aggregate query classes.

## Layout

- `run.py` — CLI entry point: verifies the disposable container label, runs harness tests,
  builds the deterministic fixture once into a temp cache, executes isolated fresh-schema
  runs, cross-checks loaded bytes via `psql.sh` on run 1, collects query plans and fresh
  subprocess peak-RSS probes, and publishes artifacts/checksums.
- `exp003/fixture.py` — canonical FMT-002 v1 event schema (16 columns, `properties` last),
  deterministic event generator (seed `20261231`) with `reference` (~512 B) and `typical`
  (~1 KB) JSON payload classes, promoted-property extraction and logical digest.
- `exp003/build.py` — deterministic fixture builder and manifest writer.
- `exp003/codec.py` — whole-block and per-column-chunk Parquet encoding (PyArrow),
  external SHA-256 verification, decode/projection and chunk reassembly; each chunk is a
  valid single-column Parquet file.
- `exp003/queries.py` — query classes (`narrow_projection`, `wide_projection`,
  `narrow_filtered_aggregate`), filter spec and aggregate semantics.
- `exp003/pgwire.py` — minimal stdlib PostgreSQL v3 wire client (SCRAM/MD5/trust auth,
  simple query, binary `COPY IN/OUT`, wire byte accounting). Used because the host has no
  psql/libpq packages and `docker exec psql` startup (~60–80 ms) would dominate narrow
  timings; run 1 cross-checks server-side `sha256(data)`/`octet_length(data)` via
  `bench/postgres18/psql.sh`.
- `exp003/store.py` — experiment-only schema (`event_blocks`, `chunked_blocks`,
  `block_chunks`, `block_manifest`), `STORAGE EXTERNAL` on `data` columns, binary COPY
  loaders, storage stats, SQL builders, tamper/delete helpers and `EXPLAIN`.
- `exp003/measure.py` — phased query execution: transport (wire COPY OUT receive), parse
  (binary COPY stream), checksum (manifest SHA-256 verify), decode (Parquet projection /
  aggregate).
- `exp003/verify.py` — correctness and failure-injection checks before timing.
- `exp003/memprobe.py` — fresh-subprocess peak-RSS probe (`ru_maxrss`, baseline and
  per-variant).
- `exp003/stats.py` — nearest-rank percentiles, run summary/variance (>20% flag) and the
  decision rule.
- `exp003/report.py` — `summary.md`/`README.md` rendering and `SHA256SUMS`.
- `tests/test_exp003_unit.py`, `tests/test_exp003_pg.py` — stdlib `unittest` suite
  (unit tests plus disposable-PostgreSQL integration tests, skipped without
  `EXP003_PG_CONTAINER`/`EXP003_PG_PORT`).

## Fixture and layouts

Schema (FMT-002 v1): `event_id` `FixedSizeBinary(16)`, `occurred_at`/`received_at`
`Timestamp(us, UTC)`, `event_type` `Dictionary(UInt16, Utf8)`,
`schema_version`/`format_version` `UInt16`, nullable `customer_id`/`external_id`/
`anonymous_id`/`message_id` `Utf8`, `source` `Dictionary(UInt8, Utf8)`, nullable
`ingest_seq` `UInt64`, promoted columns `promoted_revenue_usd` `Float64`,
`promoted_plan` `Utf8`, `promoted_quantity` `Int64`, and `properties` `Utf8` (canonical
JSON) last. The schema fingerprint is the SHA-256 of the serialized PyArrow schema;
`open_engage.*` metadata is embedded in Parquet key-value metadata.

Defaults: 2 payload classes × 2 blocks × 100,000 rows (400,000 events), 65,536-row row
groups, Zstd level 3, dictionary encoding, statistics and page checksums enabled.

- **Whole block (`whole_block`):** `event_blocks.data` stores one Parquet file per block;
  a query fetches the full block bytes and decodes only the projected columns.
- **Column chunks (`column_chunks`):** `block_chunks` has one row per column chunk
  (`block_id`, `column_name`, `column_ordinal`, `row_count`, `data BYTEA`, `sha256`); each
  `data` value is a valid single-column Parquet file. Queries fetch only the needed
  columns' rows.

Both layouts use `ALTER TABLE ... ALTER COLUMN data SET STORAGE EXTERNAL` to avoid double
TOAST compression of already-compressed Parquet bytes.

Query classes:

| Class | Columns |
| --- | --- |
| `narrow_projection` | `occurred_at`, `event_type`, `promoted_revenue_usd` |
| `wide_projection` | all 16 schema columns |
| `narrow_filtered_aggregate` | narrow columns; client-side filter `event_type == order_completed` and middle-half `occurred_at` window, count + revenue sum |

`--payload-classes` selects a subset for quick smoke runs.

## Decision rule

`stats.compute_decision` keeps whole-block `BYTEA` unless **all** hold for **every
dataset** and **both narrow query classes** (`narrow_projection` and
`narrow_filtered_aggregate`):

1. Chunked narrow p50 is materially lower: `whole_p50 / chunked_p50 >= 1.25` (≥20% lower),
   and
2. Narrow latency ratio `whole_p50 / chunked_p50 > 2.0` **or** narrow transfer ratio
   `whole_bytes / chunked_bytes > 4.0`.

The rule requires every dataset and both narrow classes to satisfy the thresholds; a
missing ratio or any failing dataset/class keeps whole-block. `summary.json` records all
ratios and the resulting recommendation.

## Running

Start an isolated disposable PostgreSQL 18 container (own name/port; never reuse another
experiment's container), run the harness, then tear the container down:

```bash
OPENENGAGE_PG18_CONTAINER=oe-pg18-exp003 OPENENGAGE_PG18_PORT=55455 \
  bash bench/postgres18/disposable.sh up

python3 experiments/EXP-003/run.py \
  --runs 5 --samples 11 \
  --block-rows 100000 --blocks-per-dataset 2 --row-group-size 65536 \
  --payload-classes reference,typical \
  --pg-container oe-pg18-exp003 --pg-port 55455

OPENENGAGE_PG18_CONTAINER=oe-pg18-exp003 OPENENGAGE_PG18_PORT=55455 \
  bash bench/postgres18/disposable.sh down
```

The harness writes to `benchmarks/results/EXP-003/<UTC-run-id>/` unless `--out-dir` is
given. Each run creates a fresh schema, verifies fixture hashes on reload, runs correctness
and failure-injection checks (including rolled-back tamper/missing-chunk cases), warms up
once per variant, then records 11 timed samples by default (`--samples`). Layout order
alternates between runs. Query plans and peak-RSS probes run after all timed runs in a
separate diagnostic schema so they do not perturb run 1 timings.

For a quick smoke run use small values, e.g.
`--runs 1 --samples 2 --block-rows 100 --blocks-per-dataset 1 --row-group-size 64`.

Tests:

```bash
python3 -W error::ResourceWarning -m unittest discover -s experiments/EXP-003/tests -v
EXP003_PG_CONTAINER=oe-pg18-exp003 EXP003_PG_PORT=55455 \
  python3 -W error::ResourceWarning -m unittest discover -s experiments/EXP-003/tests -v
```

The full test suite including PostgreSQL integration tests runs automatically at the start
of `run.py` when a container is supplied; the log is saved to `raw/unit-tests.log`.

## Artifacts

`run.py` writes `environment.txt`, `config.json`, `fixture-manifest.json`, `summary.json`,
`summary.md`, `README.md`, `SHA256SUMS`, and `raw/`: `measures.jsonl`, `checks.jsonl`,
`loads.jsonl`, `memory.jsonl`, `query-plans.txt`, `psql-crosscheck.txt`, `commands.log`,
`unit-tests.log`. `SHA256SUMS` covers every published file and is verified before exit.

## Limitations

- Synthetic deterministic fixture; JSON templates compress well (R-19). Absolute timings
  and sizes are not production capacity guarantees.
- Single host, loopback TCP, disposable PG 18.7 (`shared_buffers=128MB`), warm cache after
  one untimed warmup per variant, connection setup excluded; no network/storage latency,
  cold cache or concurrency measurements; co-tenant containers on the same Docker VM are
  recorded in `environment.txt` and add unverified host noise.
- Chunked layout uses valid single-column Parquet files (own footer/schema metadata/row
  groups), not raw Parquet column-chunk byte ranges; this per-file overhead may disadvantage
  chunking versus a single-file chunk-splitting format.
- PyArrow 24.0.0 writer/reader, not the Rust `parquet` 60.3.0 FMT-002 codec; schema
  fingerprint is PyArrow schema serialization SHA-256, and page-checksum writer support
  differs from the Rust 60.3.0 page-CRC writer limitation.
- No FMT-003 manifest or STO-002/STO-003/STO-004 store implementation; tables/SQL are experiment-only.
- `STORAGE EXTERNAL` avoids double TOAST compression; WAL, compaction and rewrite
  amplification of chunked rows are not measured here (EXP-004 scope).
- The filtered aggregate is a client-side window filter/sum after fetching the required
  columns/blocks; no server-side aggregate or row-group pruning is applied.
- Five independent runs × 11 samples per variant by default; nearest-rank percentiles over
  n=55 pooled samples (p99 equals max below n=100); memory probes are post-timing
  fresh-subprocess peak RSS including Python/PyArrow baseline.
