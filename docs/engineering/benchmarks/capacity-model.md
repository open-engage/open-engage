# Capacity model

Status: **Recommended for owner review** (not owner-approved). Date: 2026-12-31.
Baseline repository state: HEAD `4606307`.

This document gives explicit formulas and tier envelopes for Open-Engage on PostgreSQL 18.
It contains **no new measurements**. Numbers are separated by label:

- **Verified** — repository facts (schema, limits, process shape).
- **Measured (historical)** — archived 2026-12-30 numbers; not re-run (`baseline.md`).
- **Calculated** — derived from an explicit formula and stated inputs.
- **Modelled** — derived from assumptions with sensitivity; **not a guarantee**.
- **Assumption** — unvalidated input requiring experiment/owner decision (`EXP-002`,
  `EXP-004`, `OQ-03`, `OQ-11`, `OQ-12`).
- **Aspirational** — target to validate, not a promise.

No single PostgreSQL instance is claimed to support 1M events/s sustained or multi-petabyte
raw retention; that is an explicit non-invariant in `SYSTEM_INVARIANTS.md`. Sharding is the
designed scaling path (`ADR-015`), triggered only by measured envelope limits.

## 1. Reference inputs and formulas

Reference event payload size **S = 512 bytes** (Assumption used as the model reference;
the schema's properties column is bounded at 32 KB, Verified). Decimal units are used:
1 GB = 10^9 B, 1 TB = 10^12 B, 1 PB = 10^15 B. 1 day = 86,400 s; 1 year = 365 days =
31,536,000 s.

| Quantity | Formula | Reference at 1M events/s |
| --- | --- | --- |
| Events per day | `E_day = R × 86,400` | 86.4 billion/day |
| Events per year | `E_year = R × 31,536,000` | 31.536 trillion/year |
| Raw bytes per second | `B_s = R × S` | 512 MB/s |
| Raw bytes per day | `B_day = R × S × 86,400` | 44.2368 TB/day |
| Raw bytes per year | `B_year = R × S × 31,536,000` | 16.146 PB/year (≈16.15 PB) |
| Compressed payload | `B_comp = B_raw / r` | `r` = compression ratio |
| Stored primary bytes | `B_store = B_raw × a / r` | `a` = storage amplification factor |
| Stored bytes for D days | `Bytes(D) = R × S × 86,400 × D × a / r` | — |
| Events for D days | `E(D) = R × 86,400 × D` | — |
| WAL rate | `W_s = R × W_event + C_commit × W_commit` | `W_event` ≈ 0.5–2 KB (Assumption) |
| Ingress network | `N_in = R × S` (less HTTP compression) | 512 MB/s raw at 1M/s |
| Provisioned disk | `B_primary × (1 + n_replica + f_backup + f_wal + h_extra)` | — |
| Hot-block hybrid | `E_day × [H × h + max(0, D−H) × S × a / r]` | `H` = hot log days, `h` = row B/event |

**Hot row log baseline**: historical synthetic growth was **1,124 B/event** (Measured
(historical), includes unconsumed signals and table/index growth, excludes WAL/backups).
For comparison, row-only 30-day storage at 1,124 B/event is **Calculated**: 1k/s = 2.913 TB,
10k/s = 29.13 TB, 100k/s = 291.3 TB, 1M/s = 2,913 TB. This is why the hybrid model matters.

**Assumption parameters** (all require the named experiment before being treated as fact):

| Symbol | Meaning | Values used (Assumption) | Validation |
| --- | --- | --- | --- |
| `S` | reference payload | 512 B (also test 256 B/1 KB/4 KB) | product/EXP-002 |
| `r` | Parquet+Zstd compression ratio | 3× / 5× / 10×; default **5×** | EXP-002 |
| `a` | primary amplification (indexes, TOAST, manifests, projections, dedupe/signals amortized, free space) | 1.5× / 2.5× / 4×; default **2.5×** | EXP-004 |
| `h` | row-log bytes/event (historical synthetic) | 1,124 B/event | BASE-001 |
| `H` | hot log window (days) | 0–7; example 1 day | product/OQ-02 |
| `W_event` | WAL bytes per event | 0.5–2 KB; default 1 KB | EXP-004 |
| `n_replica` | synchronous/async standbys | 0–2; default 1 for HA | ops |
| `f_backup` | backup copy fraction | 0.5–1.0 | ops/LIFE-004 |
| `f_wal` | archived WAL fraction | 0.2–0.5 | EXP-004 |
| `h_extra` | provisioning/compaction headroom | 0.3–1.0 (compaction peak 1.3–2×) | EXP-004 |
| `E_chunk` | max events per transaction chunk | 250 (Verified `CHUNK_SIZE`; request max 2,500) | Verified |
| prices | compute $0.03–0.10/vCPU-h; hot storage $0.10–0.25/GB-mo; backup/object $0.02–0.05/GB-mo | illustrative only | ops |

## 2. Retention and sensitivity (modelled)

Default assumptions: `S = 512 B`, `r = 5×`, `a = 2.5×` → **256 B/event** stored primary.
All values below are **Modelled** (explicit formula, assumptions above), not measured.

### 2.1 Stored primary TB by rate and retention (default r=5, a=2.5)

| Tier rate | Events/day | Raw TB/day | 1 day | 7 days | 30 days | 90 days | 365 days |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1k/s | 86.4 M | 0.0442 | 0.022 | 0.155 | 0.664 | 1.991 | 8.073 |
| 10k/s | 864 M | 0.442 | 0.221 | 1.548 | 6.636 | 19.907 | 80.732 |
| 100k/s | 8.64 B | 4.424 | 2.212 | 15.483 | 66.355 | 199.066 | 807.322 |
| 500k/s | 43.2 B | 22.118 | 11.059 | 77.414 | 331.776 | 995.328 | 4,036.608 |
| 1M/s | 86.4 B | 44.237 | 22.118 | 154.829 | 663.552 | 1,990.656 | 8,073.216 |

For reference, 30-day row-only at 1,124 B/event (Measured (historical) coefficient) is
2.913 TB (1k/s), 29.13 TB (10k/s), 291.3 TB (100k/s), 2,913 TB (1M/s) — Calculated.

### 2.2 Sensitivity: compression ratio × amplification (30-day, 1M/s)

Stored TB for 30 days at 1M/s; raw 30-day bytes = 1,327.104 TB (**Calculated**);
entries = raw × `a/r` (**Modelled**):

| Compression r | a=1.5× | a=2.5× | a=4.0× |
| ---: | ---: | ---: | ---: |
| 3× | 663.552 TB (256 B/ev) | 1,105.920 TB (427 B/ev) | 1,769.472 TB (683 B/ev) |
| 5× | 398.131 TB (154 B/ev) | 663.552 TB (256 B/ev) | 1,061.683 TB (410 B/ev) |
| 10× | 199.066 TB (77 B/ev) | 331.776 TB (128 B/ev) | 530.842 TB (205 B/ev) |

Span: 199 TB to 1,769 TB at 1M/s for 30 days (~8.9× range) before replicas, backups, WAL
and headroom. At 1k/s the same 30-day range is 0.199–1.769 TB. Do not quote a single
storage number without `r` and `a`.

### 2.3 Hybrid hot-log example (1M/s, 30 days, H=1, r=5, a=2.5)

`86.4e9 × [1×1,124 + 29×256]` = **738.5 TB** primary (**Modelled**), vs 663.6 TB all-block.
The first hot day adds ~75 TB at 1M/s; this is why the hot window `H` must be configurable
(hours–days) and measured with EXP-004, not fixed by assumption.

## 3. Tier envelope (modelled / aspirational)

All CPU, memory, disk, network and cost numbers below are **Modelled** from the assumptions
above, not measured guarantees, and require `PERF-001`/`PERF-002`/`SCALE-001` validation.
Minimum disk shown is 30-day primary × ~2.5 provisioning factor (WAL/backups/replica/
headroom; see `storage-cost-model.md`). Ack-latency targets are **Aspirational** pending
`OQ-03`; the only measured latency anchor is historical engine batch p50/p95 28.35/35.97 ms
for 250 known-customer events on an 8-core M1 Docker host (not HTTP, not concurrent).

| Tier | Topology (app / PG) | Hardware envelope (modelled) | Ack target (aspirational) | Disk for 30 d default (provisioned range) | WAL at 1 KB/event (assumption) | Raw ingress network |
| ---: | --- | --- | --- | --- | --- | --- |
| 1k/s | 1 app all-in-one / 1 PG | 2–4 app vCPU, 4–8 GB; PG 4–8 vCPU, 32 GB RAM, NVMe | p95 ≤150 ms, p99 ≤300 ms | ~0.66 TB primary; 2–4 TB NVMe provisioned | ~1 MB/s (86 GB/day) | 0.5 MB/s (44 GB/day) |
| 10k/s | 1–2 app nodes (role split optional) / 1 PG + optional standby | 4–8 app vCPU, 8–16 GB; PG 8–16 vCPU, 64–128 GB RAM, NVMe | p95 ≤250 ms, p99 ≤500 ms | ~6.6 TB primary; 16–32 TB provisioned | ~10 MB/s (864 GB/day) | 5 MB/s (442 GB/day) |
| 100k/s | 2–4 app role processes / 1 primary + replicas or 2–4 shards | 16–32 app vCPU, 32–64 GB; 32–64 vCPU + 256–512 GB RAM per shard | p95 ≤500 ms, p99 ≤1,000 ms (unverified) | ~66 TB primary; 165–330 TB total provisioned | ~100 MB/s (8.6 TB/day) | 51 MB/s (4.4 TB/day) |
| 500k/s | Role-separated + 8–16 virtual shards | 64–128 app vCPU; 8–16 × (32–64 vCPU, 256–512 GB) PG | p95 ≤1,000 ms, p99 ≤2,000 ms (unverified) | ~332 TB primary; ~0.8–1.7 PB provisioned | ~500 MB/s (43 TB/day) | 256 MB/s (22 TB/day) |
| 1M/s | Role-separated + 16–32 shards | 128–256 app vCPU; 16–32 × (32–64 vCPU, 256–512 GB) PG | 1–2 s p95 (modelled; not promised) | ~664 TB primary; ~1.6–3.3 PB provisioned | ~1 GB/s (86 TB/day) | 512 MB/s (44 TB/day) |
| 3M/s (multi-million) | 48–96 shards + dedicated per-shard workers | 384+ app vCPU; 48–96 PG shards | Not promised | ~2 PB primary; ~5–10 PB provisioned | ~3 GB/s (259 TB/day) | 1.5 GB/s (133 TB/day) |

### 3.1 Query concurrency, downstream capacity and cost

| Tier | Read/query concurrency (modelled) | Downstream capacity (modelled) | Cost envelope (modelled, infrastructure only) |
| ---: | --- | --- | --- |
| 1k/s | 1–5 concurrent dashboard/preview queries; single pool | ~86 M events/day; 6 worker ticks can process if fan-out bounded; lag monitored | ~$300–1,500/month |
| 10k/s | 5–20 concurrent reads; bounded analytics pool | ~864 M events/day; batching of dirty-user/signal claims required; ~1 row per event fan-out | ~$2,000–8,000/month |
| 100k/s | 20–100 concurrent reads; role pools + query limits/cancel | ~8.6 B events/day; per-event signal fan-out would need ~100k rows/s claimed — role-separated consumers + batching, or reduced fan-out | ~$25,000–100,000/month |
| 500k/s | 100+ concurrent; scatter-gather only | ~43 B events/day; sharded workers; fan-out per event is a capacity risk, bound active journeys/rules | ~$150,000–600,000/month |
| 1M/s | 100s concurrent; per-shard budgets | ~86 B events/day; 1 signal/event = 86 B downstream rows/day; consumer design must avoid per-event amplification or scale with shards | ~$350,000–1,500,000/month |
| 3M/s | 100s–1,000s; explicit admission/fairness | ~259 B events/day; multi-shard only; demands product simplification of fan-out | ~$1–4 M+/month |

Cost assumptions: compute $0.03–0.10/vCPU-h, hot storage $0.10–0.25/GB-month, backup/object
$0.02–0.05/GB-month, replication/egress omitted; excludes engineering, support and
migration cost. Long retention and low compression dominate storage; sharded compute and
operations dominate high-rate tiers. Treat as order-of-magnitude planning ranges only.

Downstream formulas (**Modelled**): per-event derived rows `F = dedupe(1) + signals_per_event
+ dirty_markers + rollup_updates`; required consumer throughput `C_req = F × R`; required
workers `≈ ceil(C_req / (claims_per_worker_per_s × batch_size))`. If `C_req` exceeds worker
capacity, backlog grows even when ingest is fast (`RISK_REGISTER` consumer lag gate). The
historical fixture had 1M unconsumed journey signals for 1M events (no consumers running) —
that cost is inside the 1,124 B/event growth.

## 4. Single-instance PostgreSQL realistic limits (modelled with sensitivity)

**What is verified**: one shared pool (default 20 connections), one process running HTTP +
six 1 s worker ticks + partition maintenance; row-per-event heap with JSONB + two B-trees +
PK; statement-level rollup triggers updating one row per (source, hour) in the ingest
transaction; admission defaults 5,000 events/s / 300,000/min / 3.6M/h, 120 batch req/min;
batch body 512 KB/2,500 records, chunk 250. Historical engine-only result on 8-core M1
Docker: **8,415 events/s** sustained for 1M known-customer events sequential client
(Measured (historical)), 8,875.9/s short batch median.

**Bottleneck model** (each term is an upper bound; the minimum wins):

```
R_max ≈ min(
  C_commit × E_chunk,            # fsync/group commit + commit latency
  B_wal_effective / W_event,     # WAL write bandwidth / IO
  (C_cpu × eff) / c_event,       # JSONB, indexes, dedupe, triggers, WAL generation
  IOPS_effective / iops_event,   # random index/heap writes, checkpoints, vacuum
  C_locks / lock_ops_event,      # hot rollup row, dedupe/message_id unique index, hot profiles
  Q_conn / q_event               # connection/pool budget
)
```

- **Commit/fsync**: with `synchronous_commit=on`, commit latency ~0.5–5 ms (Assumption) plus
  group commit; `C_commit` ~100–1,000 commits/s per primary (Assumption). At 250 events/chunk
  the commit-only ceiling is ~25k–250k events/s; at single-event commits it collapses to
  ~100–1,000/s. Batch/chunk size is therefore a first-order capacity lever.
- **WAL/IO**: `W_event` 0.5–2 KB (Assumption; EXP-004) at 1M/s implies 0.5–2 GB/s WAL plus
  heap/index writes; sustained single-instance NVMe + checkpoint/vacuum headroom typically
  cannot absorb that alongside random index work. Modelled single-instance WAL ceiling
  ~100k–500k events/s only in ideal sequential conditions, not with full schema.
- **CPU**: historical 8,415 events/s suggests ~0.1–1 ms/event server+client cost on that
  machine. At 16–32 cores with batching, CPU-bound range ~20k–200k events/s (Assumption);
  JSON property size, schema validation, active connectors and journey fan-out move it down.
- **Locks/contention**: `analytics.event_volume_hourly` updates one row per source/hour per
  statement — every ingest transaction writes the same hot row; the unique `message_id`
  index and profile/identity updates add contention. One hot row per source/hour can
  serialize statements; this is removed only by the projection migration (`ANA-003`).
- **Connections/memory**: default 20 connections shared by HTTP + six workers; multiple
  app nodes multiply pools. `work_mem` per sort/hash, autovacuum and compaction compete for
  RAM/IO. Role-separated processes (`RES-001`) provide budgets, not physical isolation.
- **Disk/backup/RTO**: even 100k/s × 30 days is ~66 TB primary at default assumptions
  (~165–330 TB provisioned); backup window, restore RTO, WAL archive and compaction headroom
  become operational limits before raw throughput does. At 1M/s (664 TB 30d primary) a
  single instance is not a credible operational envelope.

**Modelled single-instance envelope** (wide uncertainty, to be measured by PERF/SCALE):

| Deployment | Modelled sustained ingest (sync commit, row log) | Confidence | Notes |
| --- | --- | --- | --- |
| 8-core M1 Docker, 8 GB (historical class) | ~8k–9k events/s sequential engine, known customers (Measured (historical)) | Measured (historical), narrow fixture | 1M events in 10 s would need ~12× this engine rate |
| 16–32 vCPU server, NVMe, tuned PG 18, batch 250 | ~5k–50k events/s sustained | Modelled / Assumption | Depends on payload, consumers, schema, index/trigger cost; requires PERF-001 |
| Same with blocks + projection framework (post-M03/M07) | Higher headroom for storage/reads; ingest still commit/WAL bound | Modelled / Assumption | Compaction adds background IO/WAL; do not assume linear gain |
| 100k/s+ single instance | Not credible without re-architecture and measurement | Assumption | Treat as sharding trigger; PERF/SCALE must prove any single-node claim |
| 1M/s single instance | **Not supported** (explicit non-invariant) | Verified by architecture stance | Sharded topology only |

## 5. When sharding is necessary (ADR-015)

Sharding (virtual shards, e.g., 256/1024 logical shards assigned to physical databases,
rendezvous placement, ownership fencing; no cross-shard transactions) is required when any
**measured** condition holds and cheaper levers (role split, batching, projections,
compaction, cold tier, retention) are exhausted:

1. Sustained ingest exceeds the verified single-instance envelope on target hardware
   (not the modelled range; PERF-001/002 evidence).
2. WAL/IO or CPU saturation persists after role separation and query/compaction budgets
   (RES-001/RES-002), or background jobs starve ingest.
3. Retention plus replicas/backups/headroom exceeds disk, backup window or restore RTO
   targets (EXP-008/LIFE-004) — consider cold tier/retention first (OQ-10/OQ-02).
4. Lock/hot-row contention cannot be removed by projection/partition changes.
5. Shared multi-tenant mode is chosen (`OQ-01`, ADR-019) requiring tenant placement and
   isolation beyond one database per deployment.

`SCALE-001` prototypes virtual-shard routing/ownership and records the measured threshold;
until then the threshold is **Unresolved** (`OQ-12`).

## 6. Progressive topology

| Stage | Topology | Trigger / envelope | Notes |
| --- | --- | --- | --- |
| 0 | 1 app all-in-one + 1 PostgreSQL | Default; small teams; up to measured ~1k–10k/s envelope after verification | Single mandatory dependency; bounded pools remain |
| 1 | Multiple stateless app nodes + 1 PG | HTTP/app CPU or availability need; workers use leases/fencing/advisory locks | Shared PG still single write point; pools multiply |
| 2 | Role-separated processes (api/worker/compaction/analytics) | Background work competes with ingest/reads; need independent sizing | Same code/binary role flags; budgets not physical isolation |
| 3 | Virtual shards (256/1024 logical) across physical PGs | Measured single-instance envelope exceeded; disk/backup/RTO or contention trigger | Single-shard ownership per tenant; scatter-gather aggregation only |
| 4 | Optional tiers: read replicas, object-storage cold blocks | Read scaling or cold economics justified by measurement (`OQ-10`) | Never mandatory; default stays PG-only |

## 7. What must be measured before any tier is promised

- `BASE-001`: reproduce historical baseline and record environment/variance.
- `PERF-001`/`PERF-002`: HTTP end-to-end mixed workload at 1k/s sustained and 5k/s burst
  (start targets), concurrent clients, new/mixed identities, engages consumers, WAL bytes,
  ack p95/p99, loss==0, disk peak, drain time.
- `EXP-002`/`EXP-004`: replace modelled `r`, `a`, `W_event`, compaction amplification.
- `EXP-008`/`LIFE-004`: restore RTO/RPO at each tier; backup/restore may set the real limit.
- `SCALE-001`: sharding threshold and multi-shard behavior.
- `OQ-03`: which tiers are guaranteed and the accepted durable-ack latency; `OQ-02`:
  retention defaults that drive disk; `OQ-11`: durability settings.
