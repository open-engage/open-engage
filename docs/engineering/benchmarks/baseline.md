# Current performance and correctness baseline

Status: **Recommended for owner review** (not owner-approved). Date: 2026-12-31.
Repository state: HEAD `4606307` (branch `desxz/melusine`).

**No new benchmark was run while writing this blueprint.** Everything under
"Measured (historical)" comes from the archived
`docs/archive/engineering-research/plans/2026-12-30-postgres-capacity.md` and bench
READMEs; it must be reproduced by `BASE-001` before being used for capacity commitments.
See [`limitations.md`](limitations.md).

## 1. Evidence boundary

| Category | Status in this research goal |
| --- | --- |
| Repository architecture, schema, limits, harness existence | **Verified** at HEAD `4606307` |
| Ingest/read/reporting numbers in §4 | **Measured (historical)** on one Apple M1 Docker setup; not re-run |
| Capacity/storage numbers in sibling documents | **Calculated / Modelled / Assumption**, explicitly labelled |
| HTTP end-to-end, concurrency, WAL, restore, sharding, provider/SDK live tests | **Not measured**; experiment or milestone tasks required |

## 2. Verified current architecture relevant to performance

- **Process shape** (`apps/openengage/src/app.rs`, `Cargo.toml`): one Rust binary
  (`laravel` framework + axum) serving `/v1/*` JSON API and `/console/*` Inertia dashboard,
  with in-process periodic ticks: `segments`, `journeys`, `delivery`, `security` (privacy),
  `import_engine`, `connectors` every 1 s; partition maintenance every 60 s (internally
  throttled to hourly). `/readyz` requires all six worker beats within 60 s.
- **Connection pool**: one shared `PgPool`, default `max_connections = 20`
  (`OPENENGAGE_DB_MAX_CONNECTIONS`; `crates/storage/src/lib.rs`). HTTP and all workers share
  it. No role-separated pools or queues today.
- **Event storage** (`docs/specs/02-database-schema.sql`): `events.events` is a daily
  `RANGE`-partitioned heap on `occurred_at`, `fillfactor=100`, `PRIMARY KEY (occurred_at,
  event_id)`, `properties jsonb` (≤32 KB), two secondary B-trees
  (`(user_id, occurred_at DESC)`, `(type, user_id, occurred_at DESC)`), plus
  `events.events_default` and `events.ingest_dedupe` (PK `event_id`, unique `message_id`
  partial index, 24 h expiry, content hash).
- **Write amplification per accepted event** (verified schema; not re-measured): event row +
  JSONB/TOAST + indexes + dedupe row + journey signal row(s) + segment dirty row + usage
  counters + three statement-level triggers maintaining `analytics.event_volume_hourly` in
  the same transaction (one rollup row per source/hour updated by every statement).
- **No columnar/search stack in workspace**: no Parquet/Arrow/DataFusion/DuckDB/Tantivy
  dependency; analytics, dashboard and segmentation reads are SQL over JSONB partitions
  (`Cargo.toml`/`Cargo.lock`, `crates/storage`).
- **Ingestion limits** (verified `crates/engine/src/ingestion/types.rs`): body limit
  512,000 B batch / 32,768 B single, 2,500 records batch, `CHUNK_SIZE=250`, default
  admission caps 5,000 events/s, 300,000/min, 3,600,000/h, 120 batch requests/min, 1,200
  single requests/min. Admission counters are sharded and can race; limits are admission,
  not hardware capacity.
- **Schema migration paths** (verified): compile-time `include_str!` of the 2,769-line
  `docs/specs/02-database-schema.sql` in `crates/migrators/src/lib.rs` plus 12 framework
  migrations in `apps/openengage/database/migrations/`; readiness probes a long handwritten
  `to_regclass`/column/trigger/constraint list in `crates/storage/src/lib.rs`.
- **Test/benchmark harnesses** (verified): `bench/v0.1` smoke, `bench/scale` engine scale
  example, `bench/sdk-pipeline` HTTP vertical slice; `crates/testkit::TestDb::fresh`
  disposable databases; CI `.github/workflows/quality.yml` with PostgreSQL 18 service runs
  `scripts/check-quality.sh required` and `--ignored` sdk_pipeline tests.

## 3. Existing harnesses

| Harness | What it actually measures/checks | Controls | Gaps |
| --- | --- | --- | --- |
| `bench/v0.1` smoke (`smoke.sh`, `seed.sql`) | Semantic smoke: empty fixture totals; repeat seed gives 100 profiles/150 events; audience preview exact count 25/100; missing profile returns explicit error | Disposable PG via `TestDb::fresh`; totals checked before timing | Tiny fixture; no timing baseline stored; no HTTP; no load |
| `bench/sdk-pipeline` | Real binary HTTP: ingest single/batch, receipt v2 negotiated + v1 fallback, dedupe replay after dropped ACK, strict schema rejection + quarantine, consent→delivery gate with fake provider, reconciling DB counts; opt-in live web SDK under Node | Fresh ephemeral DB; fixed message IDs/timestamps; bounded phase times (≤10 s phase, ≤120 s baseline) | No throughput; no segment/journey/connector fan-out; live Node test opt-in; proxy-level failures unit-tested only |
| `bench/scale` (`engagement_scale`) | Engine `ingest_batch` throughput (sequential, pre-warmed known customers, unique message IDs), per-batch latency p50/p95/p99, DB size delta, bulk SQL read fixture + real storage read timings, rollup read, aggregate SQL (separate non-product label) | Fresh DB per phase; explicit teardown; fixture quota override to 1e9 for admission limits (declared); correctness counts verified before timing; release build supported | Engine path only (no HTTP); single client; no new identities/mixed batches; no consumers running; DB growth excludes WAL/backups; no raw artifacts stored (TD-24); opt-in, not CI |
| CI quality (`.github/workflows/quality.yml`) | Formatting/clippy/tests on PG 18 service; `TestDb` lifecycle (fresh + repeat upgrade); dashboard vitest + type check + build; SDK jobs Android/iOS/web | PG 18 service, Node 22, JDK 17, macOS runner | Measures correctness only; no performance gates; no benchmark job |

## 4. Historical measurements (not re-run)

Environment for all historical runs: **Apple M1, Docker reporting 8 CPUs and 7.85 GiB RAM,
PostgreSQL 18.7 with `fsync` and `synchronous_commit` enabled, release binary over loopback
Docker port, shared development machine**. The scale test database raised admission limits
to isolate engine work; deployment defaults were unchanged. Timing excludes payload
construction; each reported percentile is the median of per-run percentiles.

### 4.1 Short batch comparison (5 fresh DBs per version)

Workload: 20 batches × 250 tracking events (5,000 events), one sequential client, 250
pre-identified recurring customers; each run verified all 5,000 events, dedupe records,
signals and 250 dirty users. Baseline = uncommitted worktree before the set-based ingestion
change; final = set-based chunk fast path with explicit signal insert ordering.

| Engine measurement | Before (**Measured (historical)**) | Final (**Measured (historical)**) |
| --- | ---: | ---: |
| Median committed events/s | 451.7 | 8,875.9 |
| Observed range | 410.7–471.0 | 8,285.3–9,246.3 |
| Batch p50 | 490.45 ms | 27.50 ms |
| Batch p95 | 691.96 ms | 33.82 ms |

Caveats from the original: local comparison only; other verification jobs ran during part
of the baseline; speedup applies to this narrow workload with repeated identities; one
ineligible record sends a whole chunk through the ordinary path; do not infer API capacity.

### 4.2 Million-event engine run (final release build, **Measured (historical)**)

One sequential client sent 1,000,000 unique track records across 10,000 existing customers
in 4,000 batches of 250.

| Metric | Value |
| --- | ---: |
| Engine time / throughput | 118.83 s / 8,415 events/s |
| Wall time incl. payload construction | 122.14 s / 8,187 events/s |
| Batch p50 / p95 | 28.35 ms / 35.97 ms |
| Duplicates / rejections | 0 / 0 |
| Verified DB contents | exactly 1,000,000 events, distinct message IDs, dedupe entries, journey signals; 10,000 dirty users |
| `pg_database_size` growth | +1,124,229,120 bytes ≈ **1,124 B/event** |

The 1,124 B/event figure includes unconsumed signals and table/index growth; it excludes
WAL, backups and external storage. The original plan notes that 1M events in 10 s would
need ~12× this measured engine rate before allowing for HTTP, new identities, consumers or
multi-day steady state.

### 4.3 Read latencies (1M-event SQL fixture, **Measured (historical)**)

Fixture: 1,000,000 events across 10,000 profiles and 100,000 orders, SQL bulk load 16.92 s
(fixture creation only); events span 24 h even when queries request 7 days. `ANALYZE`, one
warm-up, then 10 timed calls; with `n = 10`, nearest-rank p95 is the maximum.

| Storage read | p50 | p95 |
| --- | ---: | ---: |
| Timeline, 50 rows for one profile | 0.76 ms | 1.18 ms |
| Order statistics for one profile | 0.53 ms | 0.78 ms |
| Segment field suggestions | 1.14 ms | 3.08 ms |
| Profile directory, 50 rows | 22.02 ms | 26.95 ms |
| Segment evaluation inputs (500-profile preview, 7-day order predicate) | 79.13 ms | 92.40 ms |
| Aggregate SQL (`GROUP BY type`, distinct users over all events; not a product read) | 508.06 ms | 634.73 ms |

The last row is an analytic workload; the segment row measures bounded inputs, not a full
audience rebuild. Single-threaded storage functions only — HTTP, rendering and concurrency
are excluded.

### 4.4 Reporting comparison (**Measured (historical)**)

Separate temporary test with 120,000 profiles, 120,000 sends, 50,000 provider events,
120,000 journey runs, 36,000 goals, 100,000 outbound webhook events, six journey
definitions; one warm-up and seven calls for a fixed week.

| Storage function | Before | After |
| --- | ---: | ---: |
| `overview_metrics` median | 1,043.0 ms | 327.2 ms |

Profile, send, activity, entry and conversion totals agreed. This measures the storage
function only; HTTP and rendering are excluded. Committed parity tests cover nanosecond
clock origin, late receipts, goal cutoffs and unavailable data.

## 5. What is measured vs missing

| Area | Historical evidence | Missing / required evidence |
| --- | --- | --- |
| Engine ingest (known customers, sequential, batch 250) | Yes: 8,415/s, 1,124 B/event | Mixed identities/new profiles, duplicates/rejects, strict schema, connector fan-out, trial rollback path |
| HTTP ingest end-to-end | No | `PERF-001`/`PERF-002`: accepted throughput, loss, errors, ack p95/p99, compression, auth/admission, 512 KB/2,500 limits |
| Concurrency | No (one sequential client) | Concurrent clients, hot profiles, lock waits, pool waits, group commit behavior, burst 5× |
| Consumers/background | No (signals/dirty rows unconsumed) | 100 rules/journeys, slow fake destination, oldest dirty/signal/delivery/connector age, drain time after stop (PERF-003..008/014) |
| WAL and disk peak | No (DB growth excludes WAL) | WAL bytes/event/commit via LSN deltas, checkpoint/WAL pressure, compaction/backfill amplification, autovacuum |
| Storage blocks/compaction/erasure | No | `EXP-002/003/004`, FMT/STO benchmarks: bytes/event, CPU, block read latency, re-seal, erasure rewrite |
| Search/bitmap | No | `EXP-005` index bytes/event/freshness/merge; `EXP-006` memory/update/query |
| Analytics engine | No | `EXP-001` DataFusion vs DuckDB on same Parquet fixture |
| Recovery | No | `EXP-008`: backup/PITR restore, RTO/RPO, blocks/manifests, consumer resume, side-effect reconciliation |
| Multi-node / sharding | No | `SCALE-001` prototype and threshold; multi-node lease/fencing contention |
| Provider integrations / real devices | Fake provider only; live web SDK opt-in | Provider sandbox/contract tests; real browser/mobile device validation, network loss; SDKs unchanged |
| Reporting/read under write load | No (static fixture) | Plans/buffers under steady writes, retained history, broad windows, concurrency, role budgets |

## 6. Required reproduction plan for `BASE-001` (M00)

**Objective**: freeze a reproducible measurement environment before any production change
and either reproduce the 2026-12-30 numbers or mark them unreproduced.

1. **Provision & record environment**: disposable PostgreSQL 18 server (same host class as
   intended baseline; record CPU/RAM/disk/kernel/Docker limits), dedicated test role able to
   create/drop databases, `OPENENGAGE_TEST_DATABASE_URL` set only to that admin URL.
   Record `SELECT version()`, `SHOW` of `fsync`, `synchronous_commit`, `shared_buffers`,
   `work_mem`, `max_connections`, `wal_compression`, checkpoint/autovacuum settings, and
   commit SHA/build profile. Do not point at an existing application database.
2. **Run existing harnesses and archive raw artifacts** (methodology §9):
   - `scripts/check-quality.sh required` (proves PG lifecycle/fresh+repeat migration).
   - `bench/v0.1/smoke.sh` with `OPENENGAGE_TEST_DATABASE_URL`.
   - `bench/sdk-pipeline` baseline + `--ignored` suite (`cargo test --locked -p openengage
     --test sdk_pipeline -- --ignored`).
   - `bench/scale`: release build, defaults smoke then full 1M run:
     `OPENENGAGE_SCALE_INGEST_EVENTS=1000000 OPENENGAGE_SCALE_USERS=10000
     OPENENGAGE_SCALE_BULK_EVENTS=1000000 cargo run --release -p open-engage-engine
     --example engagement_scale` (5 fresh runs for the short-batch comparison; 1M run as
     configured; capture DB growth, WAL LSN delta if instrumented, read timings).
3. **Reproduction table**: for each historical metric record measured value, historical
   value, delta, run spread and verdict **reproduced / not reproduced / unreproduced** with
   environment differences. Do not overwrite the historical figures. If median differs >30%
   or correctness counts differ, investigate before using for decisions; explicitly mark
   unreproduced if the hardware/PostgreSQL settings differ.
4. **Publish**: source commit, environment, config, fixture manifest, raw JSONL/CSV and
   summary under `benchmarks/results/BASE-001/`; document commands copy-pasteably in the
   artifact README. Add a small CI-able micro-benchmark only if it stays deterministic and
   non-flaky (TD-22/TD-24 follow-up).
5. **Acceptance** (matches task `BASE-001`): disposable PostgreSQL 18 baseline environment
   documented; all three harnesses run with raw results stored; historical numbers
   reproduced or explicitly marked unreproduced; no production behavior changed.

**Dependencies / ownership**: `BASE-001` is M00, owner performance-engineer, blocks
`BASE-002`, `MIG-002`, `EXP-001`..`EXP-008`, `PERF-001`. Open decisions affecting limits:
`OQ-03` (target tiers/ack latency), `OQ-11` (durability setting). Baseline defaults use
`synchronous_commit=on` and unchanged deployment admission limits; any test-only override
must be recorded.
