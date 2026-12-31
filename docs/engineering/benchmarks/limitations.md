# Limitations and evidence gaps

Status: **Recommended for owner review** (not owner-approved). Date: 2026-12-31.
Baseline repository state: HEAD `4606307`.

This document records what the benchmark, capacity and storage-cost documents do **not**
know. Its purpose is to prevent modelled or historical numbers from being read as
guarantees. Everything here is **Verified** as a gap in the current evidence base.

## 1. No new experiments in this research goal

- **No benchmark or experiment was executed.** `EXP-001`..`EXP-008` are all
  **Not run in this research goal (experiment required)**. Their protocols and empty
  result templates are in [`experimental-results.md`](experimental-results.md).
- **No PostgreSQL instance was profiled**, no production-shaped dataset was generated,
  and no target-hardware run was performed for this blueprint. There are no new measured
  latencies, throughputs, WAL bytes, compression ratios, restore times or costs.
- The repository was only statically inspected (source, schema, tests, harness READMEs,
  archived plans). Historical numbers come from the archived 2026-12-30 capacity plan and
  bench READMEs and were **not re-run** (`baseline.md` §4).

## 2. Historical measurements are narrow and synthetic

- **Environment**: one Apple M1 **Docker** container reporting 8 CPUs and 7.85 GiB RAM,
  PostgreSQL 18.7, shared development machine, release binary over loopback. No bare-metal
  server, NVMe tuning, cloud volume, multi-node network or production hardware class.
- **Fixture**: synthetic events with recurring known customers, deterministic payloads,
  admission limits raised to 1e9 to isolate the engine. Single organization, no noisy
  neighbours, no long retention, small dataset (up to 1M events / ~1.1 GB growth).
- **Path**: `bench/scale` exercises the **engine** path (`ingest_batch`) sequentially, not
  HTTP, not concurrent clients, not new-identity-heavy traffic, not mixed workloads, not
  with consumers running except where explicitly noted (the historical fixture left 1M
  journey signals unconsumed, inflating growth). `bench/sdk-pipeline` exercises HTTP
  correctness without throughput.
- **DB growth**: 1,124,229,120 bytes (~1,124 B/event) excludes WAL, backups, replicas,
  autovacuum bloat, long-retention compaction and real distribution tails. It is a
  single synthetic coefficient, not a capacity guarantee.
- **Reporting/read latencies**: historical numbers are individual SQL/engine timings
  (0.76–634.73 ms, overview 327.2 vs 1043 ms), not dashboard end-to-end p95 under
  concurrency; percentile estimates use small run counts (nearest-rank caveat in
  `methodology.md`).

## 3. Validation that does not exist yet

| Area | Gap | Needed task |
| --- | --- | --- |
| HTTP end-to-end | No sustained or burst HTTP benchmark with mixed identities, payload sizes, concurrency, auth, rate limits, real network stack | `PERF-001`, `PERF-002` |
| Concurrency/contention | No multi-client pool contention, hot-row (`event_volume_hourly`) lock timing, checkpoint/vacuum interaction | `PERF-001`, `EXP-004`, `ANA-003` |
| WAL and amplification | `W_event`, archived WAL fraction, compaction peak/amplification are Assumptions; no `pg_stat_wal`/LSN measurements | `EXP-004` |
| Block format | Compression ratio `r`, amplification `a`, Zstd level, row-group/block size, BYTEA vs chunks are Assumptions | `EXP-002`, `EXP-003` |
| Analytics engine | DataFusion vs DuckDB not benchmarked; memory/spill/pushdown/cancellation unknown | `EXP-001` |
| Search & bitmaps | Tantivy segment size/freshness/merge and Roaring bitmap memory/update cost are unknown | `EXP-005`, `EXP-006` |
| Durable consumers | Commit-order anomaly, lease/fencing and checkpoint protocols proven only by design, not fault-injected concurrency tests | `EXP-007`, `REL-001` |
| Backup/PITR/restore | Never exercised; RPO/RTO, restore time, WAL archive gaps, post-restore consumer resume unknown | `EXP-008`, `LIFE-004` |
| Latency distribution | `p95`/`p99` are aspirational; run counts are too small for reliable high percentiles | `PERF-001` |
| Sharding | Virtual-shard routing/ownership/migration and the single-instance threshold are unvalidated | `SCALE-001` |
| Providers/SDK devices | No live provider validation (SES/Twilio/partners), no device/emulator/iOS/Android network validation beyond CI unit jobs; ambiguous-acceptance behaviour not exhaustively tested | `INT-004`, `SEC-001`, `SDK-001` |
| Security/limits | Authz matrix, OAuth, PII/erasure scans, decompression/body limits under adversarial input not validated at scale | `SEC-001`, `REL-001` |

## 4. Schema and product scope limits

- **Single-organization schema**: no `tenant_id`/`workspace_id` anywhere; all capacity,
  cost and migration statements assume one organization per database deployment. Shared
  multi-tenant mode (`OQ-01`, ADR-019) would change isolation, sharding and cost per tenant
  and is not modelled.
- **Retention, durability and target tiers are owner decisions** (`OQ-02`, `OQ-03`,
  `OQ-11`, `OQ-13`, `OQ-14`). Capacity and cost tables use placeholder defaults; the real
  defaults may move storage by large factors (e.g. `r`×`a` spans 77–683 B/event in the
  30-day 1M/s sensitivity).
- **Pricing is illustrative** ($0.10–0.25/GB-month hot, $0.02–0.05 object, $0.03–0.10/vCPU-h).
  No provider quote was obtained; cloud billing dimensions (IOPS, requests, egress,
  support, discounts, engineering) are excluded or simplified.
- **Feature parity is not proven**: `FEATURE_PARITY_MATRIX.md` F1–F16 is the target plan;
  legacy removal is gated on `PROD-003` evidence that does not exist yet.

## 5. Impact on decisions

| Decision | Current status | Why it remains provisional |
| --- | --- | --- |
| ADR-004 Parquet+Zstd block format | Recommended; codec/size calibrated by experiment | `r`, `a`, CPU and retrieval layout unmeasured (`EXP-002`, `EXP-003`) |
| ADR-008 DataFusion analytics engine | **Experiment required** | No engine comparison (`EXP-001`); fallback DuckDB named |
| ADR-010 search architecture | Recommended; index size/freshness measured | Tantivy benefit/size unknown (`EXP-005`); columnar fallback |
| ADR-011 segmentation planner / bitmaps | Recommended; bitmap experiment-gated | Bitmap memory/update cost unknown (`EXP-006`) |
| ADR-003/018 hybrid storage lifecycle | Recommended | Moment benefit, compaction amplification, restore and erasure costs unmeasured (`EXP-004`, `EXP-008`) |
| Capacity tiers (`capacity-model.md`) | **Modelled / Aspirational** | Single-instance envelope and 1k–1M/s tiers require `PERF-001`/`SCALE-001`; 1M/s is not single-instance |
| Migration sequencing | Recommended | Cutover/rollback readiness depends on parity and restore drills that are not executed yet |

## 6. Risks this preserves

- **R-01** (format savings may not materialise), **R-02** (analytics engine integration),
  **R-07** (single-instance bottleneck before modelled numbers), **R-16** (search index
  cost), **R-17** (bitmap wipeout), **R-19** (extrapolation into guarantees) and **R-24**
  (restore/PITR never exercised) are **open** and explicitly remain so. This blueprint
  records mitigations and experiment gates; it does not close them.
- **R-10/R-11/R-12/R-15** (migration drift, dashboard/API divergence, evaluator drift,
  dual migration paths) are mitigated-by-design with tasks `BASE-002`, `MIG-002`,
  `PROD-001..003`, `LEG-001..004`; none is verified in production-like conditions yet.

## 7. Rules for using these documents

1. Quote historical numbers only as **Measured (historical)** with environment and
   fixture; never as current product SLAs.
2. Quote capacity/storage tables only as **Modelled/Calculated** with their assumptions
   and sensitivity; never as guarantees or committed tiers.
3. Do not make an architectural commitment (ADR) until the named experiment report and raw
   artifacts exist under `benchmarks/results/<ID>/`; if reproduction fails, record the
   unreproduced delta per `BASE-001`/`methodology.md`.
4. Repeat `BASE-001` on target hardware before any customer-facing performance or cost
   commitment; run `EXP-001..008` and `PERF-001`/`SCALE-001` before owner approval of
   tiers or removal gates.
