# Storage economics and lifecycle

Research date: 2026-12-31. Scope: cost components, equations and sensitivity for event
storage at the reference workload, plus hot/warm/cold lifecycle. **No new measurements were
run in this goal.** The worked numbers combine the repository's **Verified** schema and
one **Measured (historical)** fixture with **Modelled** assumptions. The authoritative
input tables and scenario workbook belong in `benchmarks/storage-cost-model.md` (historical artifact or harness removed; not current evidence)
and `benchmarks/capacity-model.md` (historical artifact or harness removed; not current evidence); this document defines
the accounting so both models use the same inputs and labels. Physical price figures are
illustrative **Assumptions**, not vendor quotes.

Evidence labels: **Verified**, **Measured (historical)**, **Calculated**, **Modelled**,
**Assumption**, **Unresolved**.

Primary sources: [PostgreSQL 18 WAL](https://www.postgresql.org/docs/18/wal.html),
[TOAST](https://www.postgresql.org/docs/18/storage-toast.html),
[partitioning](https://www.postgresql.org/docs/18/ddl-partitioning.html),
[tablespaces](https://www.postgresql.org/docs/18/manage-ag-tablespaces.html),
[PITR](https://www.postgresql.org/docs/18/continuous-archiving.html),
[Parquet format](https://parquet.apache.org/docs/file-format/),
[Parquet configurations](https://parquet.apache.org/docs/file-format/configurations/),
[RFC 8878 Zstandard](https://www.rfc-editor.org/rfc/rfc8878.html).

Aligns with ADR-001 (one durable substrate), ADR-003/004/018 (hybrid blocks, compaction,
lifecycle), ADR-009 (projections), ADR-015 (optional cold tier/sharding), ADR-023 (rejected
mandatory alternatives), `specifications/retention.md`, `compaction.md`,
`customer-erasure.md`, `benchmarks/storage-cost-model.md`.

## 1. Reference workload and unit conversions

- Ingest rate `R = 1,000,000 events/s`, mean raw payload `p = 512 B/event`.
- Per second: `1e6 × 512 = 512,000,000 B/s = 512 MB/s = 0.512 GB/s` (**Calculated**).
- Per day: `1e6 × 86,400 = 86.4 billion events/day`; payload `86.4e9 × 512 =
  44.2368 TB/day` (**Calculated**).
- Per year: `86.4e9 × 365 = 31.536 trillion events/year`; payload
  `31.536e12 × 512 = 16,146,432,000,000,000 B = 16.15 PB/year` (decimal, **Calculated**).
- Per billion events: `1e9 × 512 B = 512 GB = 0.512 TB` raw payload (**Calculated**).
- Decimal units: 1 GB = 1e9 B, 1 TB = 1e12 B, 1 PB = 1e15 B. Storage prices below are per
  GB-month; convert operator quotes accordingly. The reference workload is a stress
  reference for the model, not a committed throughput tier (OQ-03).

**Historical fixture [H]:** 1,000,000 synthetic small-payload events grew the database by
1,124,229,120 bytes ≈ **1,124 B/event** including unconsumed signals, dedupe rows and
table/index growth, excluding WAL, backups and external storage. A linear scaling of that
fixture to 1M events/s would be `1,124 B × 1e6 = 1.124 GB/s`, `97.1 TB/day`, `35.4 PB/year`
before WAL (**Calculated** from a historical small-payload fixture, not a measured
high-rate result and not a prediction of achievable throughput). It is **2.20×** the
512-byte payload.

## 2. Cost component equations

Let:

- `N` = events ingested in a period; `R_t` = retention in months (or fraction); `T_hot` =
  hot row-log window.
- `B_*` = bytes per event for each component (measured or modelled; see §3).
- `r` = lossless block compression ratio (dimensionless); `E` = logical envelope + canonical
  JSON bytes per event before compression (~96–160 B, **Assumption**); `o_meta` = amortised
  Parquet metadata/manifest bytes per event (~5–20 B, **Assumption**).
- `k_w` = WAL amplification factor for the row-log path (modelled 1.5–3× row bytes, assumes
  `synchronous_commit=on`, index/dedupe/trigger WAL and checkpoint full-page writes).
- `ρ` = replica count (0 = none, 1 = one standby); `h` = compaction/rewrite headroom
  fraction (modelled 0.25–0.5); `P_x` = price per GB-month for tier x.

Component formulas (**Calculated** once inputs are fixed):

1. **Hot log (row store):** `S_hot = N_hot × (B_heap + B_index + B_toast + B_dedupe +
   B_signals + B_dirty + B_rollup_heap) × (1 + ρ)`.
   `N_hot = R × T_hot`. At 1M/s, one hour is 3.6 B events; at 1,124 B/event that is
   `4.05 TB/hour` before WAL (**Calculated** [H]-scaled), so the hot window must be small
   (hours to days) and dedupe/signals must be bounded.
2. **Warm blocks:** `B_block = (p + E) / r + o_meta`; `S_warm = N_retained × (B_block +
   B_search + B_projection_amortised + B_bitmap) × (1 + ρ)`.
3. **WAL/archive:** `S_wal = N × B_wal`, where `B_wal ≈ k_w × (B_heap + B_index +
   B_toast + B_dedupe + B_signals) + compaction_wal_amortised`. If WAL archive retention is
   `T_archive`, archived volume is `R × 86,400 × B_wal × T_archive_days`. At the historical
   1,124 B/event row footprint and `k_w = 1.5–3`: 1,686–3,372 B/event → **1.69–3.37 TB per
   billion events** and **146–291 TB/day** at 1M/s; a 30-day WAL archive is **4.4–8.7 PB**
   (**Modelled** from assumptions; WAL compression can reduce it).
4. **Replicas:** multiply all live bytes by `(1 + ρ)`. Synchronous standbys do not remove
   primary WAL generation; they duplicate data and WAL transport.
5. **Backups/PITR:** `S_backup ≈ (S_live × backups_retained) + WAL_archive_bytes +
   incremental_delta`; base backups include TOAST/blocks/indexes; WAL archive is the
   incremental/PITR stream. Restore drills (`EXP-008`) validate that the backup is usable.
6. **Compaction headroom:** `S_headroom = h × S_warm` transiently (old + new block
   generations plus source rows during window seal; size-tiered merges temporarily
   duplicate inputs).
7. **Indexes/dedupe/projections/search:** see §3; each has its own lifecycle (dedupe expires,
   projections rebuild, search segments compact, signals drain).
8. **Compute/IO/network:** instance-hour cost allocated by measured event throughput and
   CPU/IO utilization (`C_compute = instance_hourly × hours`, per-billion = `C_compute /
   (events_processed/1e9)`). Not derivable from storage price; `capacity-model.md` supplies
   the measured/modelled throughput envelope. Egress/retrieval applies to cold tiers.

**Per-billion retained events per month:** `1e9 events × B bytes = B GB` (decimal), so
monthly storage cost = `B × P` (currency units). **Per-billion ingested per month at
steady-state retention `R_t` months:** inventory = `R_t` billion events, so storage cost =
`R_t × B × P` (ignoring ramp-up; average during ramp ≈ half). Example with illustrative
**Assumption** `P = $0.10/GB-month` for primary PostgreSQL storage and `$0.015/GB-month`
for optional object storage:

| Representation | Bytes/event | Per 1B retained (GB/TB) | Primary cost/month @ $0.10 | Cold object cost/month @ $0.015 |
| --- | ---: | ---: | ---: | ---: |
| Raw payload (no storage overhead) | 512 [given] | 512 GB | $51.20 | $7.68 |
| Historical heap fixture (**Measured historical**) | 1,124 | 1.124 TB (1,124 GB) | $112.40 | $16.86 |
| Parquet+Zstd, 2× (conservative **Modelled**) | ~326 | 326 GB | $32.60 | $4.89 |
| Parquet+Zstd, 4× (central **Modelled**) | ~168 | 168 GB | $16.80 | $2.52 |
| Parquet+Zstd, 8× (optimistic **Modelled**) | ~89 | 89 GB | $8.90 | $1.34 |

These exclude WAL, replicas, backups, dedupe/signals, indexes, search, projections,
compaction headroom and compute; add them with the equations above. At 4× compression and
12-month retention, 1 billion ingested per month implies steady-state storage of
`12 × 168 × $0.10 = $201.60/month` in primary blocks alone (plus replicas/WAL/backups);
unchanged row-store bytes would be `12 × 1,124 × $0.10 = $1,348.80/month` before the same
extras (**Calculated** examples, not quotes). The gap is why blocks matter; the absolute
numbers at 1M events/s remain PB/year even at 8× (**Modelled**: 2.81 PB/year at r=8,
5.30 PB/year at r=4, 10.28 PB/year at r=2 — before replicas/backups/WAL).

## 3. Component-by-component cost view

| Component | Per-event driver (bytes/event unless noted) | Lifecycle | Cost notes |
| --- | --- | --- | --- |
| **Payload** | 512 B reference (given); actual size distribution unknown | raw input; retained | Compression only removes redundancy; high-entropy values set a floor |
| **Heap row + JSONB + TOAST** | ~p + 120–200 B fixed/envelope/JSONB overhead plus line pointer/page overhead (**Modelled**); large properties TOAST-compress/chunk (~2 KB chunks) | hot log window; expired by partition drop | Historical fixture 1,124 B/event includes this plus indexes/dedupe/signals; TOAST adds WAL/fetch for >2 KB values |
| **Indexes (PK + 2 B-trees)** | ~100–220 B/event for three B-trees including fill factor (**Modelled**; measure `pg_total_relation_size`) | hot log; dropped with partition | Index WAL on every insert; random `user_id` keys cause page splits/bloat; BRIN on time is redundant with daily partitions |
| **Parquet blocks** | `(p+E)/r + o_meta`: ~89–326 B/event for r=2–8 (**Modelled**; `EXP-002`/`EXP-004`) | sealed history; retention/erasure/compaction | One block row + manifest entry; compressed `BYTEA` with `STORAGE EXTERNAL`; compaction headroom and WAL during merges |
| **Search segments** | ~10–100 B/event for configured fields; higher for free text (**Modelled**; `EXP-005`) | derived; rebuild on erasure/late events | Index only configured fields; segment merge/compaction rewrites; local cache duplicates bytes on app nodes (cache budget) |
| **Analytical projections / rollups** | Per bucket/customer row (~100–500 B per active customer/day or per bucket row), not per event (**Modelled**) | derived; upsert on late events; rebuildable | Much cheaper than raw events but cardinality (distinct counts, per-user features) can grow; must propagate retention/erasure; never consent/eligibility |
| **Dedupe** | ~150–260 B/event modelled (event_id + message_id + timestamps + 32 B hash + tuple + 3 indexes) | 24 h default window; expiry cleanup/partition drop | At 1M/s, 24 h = 86.4 B rows → **13–22 TB** (**Calculated** from assumptions) plus bloat/vacuum; at 1M/s a 24 h dedupe table is itself a large store; consider partitioning, shorter windows, or producer-sequence dedupe for high-volume streams (ADR-006, OQ-09) |
| **Signals / dirty queues** | Per-event journey signals in the current schema (1M signals for 1M historical events, **Verified** schema/historical plan); ~150–250 B/event if per-event rows remain (**Modelled**) | drained by consumers; backlog grows if consumers lag | Historical fixture included unconsumed signals; backlog cost is real at 1M/s. Target runtime should coalesce dirty users/counters and keep signal rows bounded; measure backlog |
| **Hourly rollup trigger** | Heap row tiny (one row/hour/source) but every ingest statement updates the same bucket row → WAL per statement, dead tuples, row-lock contention | replaced by async projection (ADR-009) | Not a large byte/event cost but a throughput/contention cost; counts toward write amplification and vacuum churn |
| **WAL** | `k_w × row bytes`, modelled 1.5–3× plus compaction WAL (see §2) | streamed to replicas/archive; PITR WAL retained separately | Archive volume is a first-order cost at reference rate; WAL compression reduces archive bytes; checkpoints/full-page writes add |
| **Replicas** | `ρ × live bytes` (all tables, TOAST, blocks, indexes) | synchronous/asynchronous standby | Same WAL generation plus network; read replica can serve read-only analytics but adds no write capacity |
| **Backups** | base backup copies of live bytes per retained generation + WAL archive | retention policy; restore drills | Must include blocks/TOAST/manifests; `EXP-008` measures restore time/RPO/RTO |
| **Compaction headroom** | `h × warm bytes` transiently (0.25–0.5 modelled) + rewrite WAL | each seal/merge; erasure rewrites | Peak disk must reserve headroom; compaction competes for CPU/IO; avoid compacting data nearing expiry |
| **Search/analytics local cache** | Segment bytes per node cache + query temp/spill (unquantified) | app-node memory/disk, rebuildable | Capacity model must budget `work_mem`/DataFusion memory pool and temp disk separately from durable storage |

## 4. Hot / warm / cold lifecycle and physical placement

- **Hot:** partitioned row log in PostgreSQL (primary tablespace on fast local disk),
  bounded window (hours to days; configurable). Holds acknowledgement target, recent reads,
  dedupe, queue/backlog rows. Largest write amplification per event; shortest lifetime.
- **Warm:** sealed Parquet blocks (`BYTEA`), manifests, projections and search segments in
  PostgreSQL, possibly on a cheaper tablespace. Retention days–years; analytics/segmentation
  read this tier. Compaction merges small blocks into larger blocks and re-seals late-event
  windows; erasure rewrites affected blocks.
- **Cold (optional):** old ready blocks offloaded to object storage (manifest pointers in
  PostgreSQL), retrieval slower and billed per request/egress; **never mandatory**
  (ADR-015/023, OQ-10). Only worth it when warm block storage cost/growth exceeds the
  operational complexity of a second storage tier; retention may delete instead.
- **Tablespaces:** place hot log and warm blocks on different volumes if desired
  ([tablespaces](https://www.postgresql.org/docs/18/manage-ag-tablespaces.html)). They are
  placement, not isolation: WAL, checkpointer, `shared_buffers`, backups and vacuum are
  shared; moving a table copies files under lock; capacity planning must include WAL/temp
  on their own volumes.
- **Partition expiry:** daily `RANGE` partitions allow dropping whole expired days
  (`DROP`/`DETACH`) without per-row `DELETE`, WAL or vacuum ([partitioning](https://www.postgresql.org/docs/18/ddl-partitioning.html)).
  This is the cheapest retention for the row log. Dedupe/queue tables also need bounded
  cleanup (batched deletes or partitioned expiry) to avoid unbounded growth and vacuum
  debt; blocks are deleted via manifest state transitions.
- **Retention and historical compaction:** retention deletes old data; compaction reduces
  block count/metadata and can improve compression for data that will be kept. Skip
  compaction for data near expiry. Erasure rewrites affected blocks/segments regardless of
  age and needs headroom plus completion evidence.

## 5. Lossless compression vs lossy reduction, sampling, aggregation and retention

| Technique | What it changes | Bytes impact | Correctness impact | Allowed on canonical events? |
| --- | --- | --- | --- | --- |
| **Lossless compression** (Parquet encodings, Zstd, LZ4) | Representation only; exact canonical values recoverable | Reduces bytes by redundancy ratio `r` (modelled 2–8×; `EXP-002`) | None (CPU/memory cost only) | **Yes**, default for blocks/WAL archive |
| **Lossy reduction** (drop/truncate fields, coarsen timestamps, shorten hashes) | Removes information | Removes per-field bytes | Irreversible; breaks replay, parity, segmentation, erasure evidence | **No** as a default; only explicit product policy for non-canonical derived data |
| **Sampling** (keep fraction `f` of events/customers) | Drops a random/structured subset | Approximately `f ×` event volume | Breaks exact counts, funnels, segments, attribution, billing/consent; needs sample-aware queries | **No** for canonical event store or correctness-critical outputs; only explicitly approximate analytics with labeling |
| **Aggregation / rollups / projections** | Stores precomputed counts/features instead of raw events | Much smaller per event/bucket | Answers only covered queries; late events require upsert; cannot answer arbitrary ad hoc predicates; never consent/eligibility | **Only as derived, rebuildable representations**, not as a replacement for canonical events |
| **Retention** | Deletes events older than policy `T` | Linear reduction in steady-state inventory after ramp; `R_t` factor | Removes history beyond policy; must respect legal/erasure obligations and segment windows (rule window ≤ configured retention, **Verified**) | **Yes** for lifecycle, with policy and evidence |

Order of preference: lossless compression and lifecycle retention first; aggregation only for
defined read models with rebuildability/freshness; sampling/lossy reduction only for
explicitly approximate, non-canonical analyses and never for consent, delivery eligibility,
billing or exact totals. Erasure is a correctness obligation that overrides compression
savings and may require block rewrites.

## 6. PostgreSQL-native vs analytical systems under equivalent durability and retention

| Architecture | Durable store(s) | Pros | Costs under equivalent durability/retention | Verdict |
| --- | --- | --- | --- | --- |
| **PG row-only (current heap)** | One PostgreSQL: heap + JSONB + B-trees + dedupe/signals + triggers | Simplest; transactional; existing queries | ~1,124 B/event [H] + WAL 1.5–3× + replicas + backups; heap/JSONB scans; at 1M/s tens of PB/year before extras; not economical | Keep only as hot window; replace history (ADR-003) |
| **PG + Parquet blocks (hybrid, recommended)** | One PostgreSQL: hot row log + compressed blocks + manifest + projections | One durable dependency; compressed history (~89–326 B/event modelled); projection/row-group pruning; embedded analytics; transactional dedupe/identity | Compaction WAL/headroom; block format/manifest complexity; whole-block transfer cost unless column chunks (`EXP-003`); still PB/year at 1M/s even at 8× | **Recommended** (ADR-003/004/018) |
| **External analytical system as mandatory** (ClickHouse/Elasticsearch/etc.) | PostgreSQL for ingest/identity/dedupe/segments + external store for analytics/search | Specialized engines, mature compression/query | Duplicate or split durability: two systems need replication/backups/PITR/retention/erasure and ETL/double-write; storage comparable order (compressed parts/indexes) plus PG hot data; operational dependency and consistency gap | Rejected as mandatory (ADR-023); possible optional tier only if measured need and owner approves (checkpoint offsets/freshness required) |
| **Object storage lake + query engine** | PostgreSQL for durable ops; object storage for cold blocks | Cheapest bytes/GB-month; optional cold tier | Retrieval latency/egress; still need PG for transactional state/dedupe; backup/restore and manifest consistency across tiers; compute separate | Optional cold tier only (ADR-015/023, OQ-10) |

Equivalence rules for the comparison: count **all** copies under the same durability
contract (primary + `ρ` replicas + WAL/PITR archive + backups + compaction headroom), the
same retention policy, erasure/rewrite cost, and query compute; do not compare raw
compressed block bytes against an uncompressed heap alone. `storage-cost-model.md` owns the
worked comparison table; this document fixes the equations and component definitions.

## 7. What to measure / model (`storage-cost-model.md`, `EXP-002/003/004/008`)

1. Measured bytes/event per component on representative payloads: heap, TOAST, each index,
   dedupe table/indexes, signal/dirty rows, trigger rollup; `pg_total_relation_size`,
   `pgstattuple`, `pg_column_size`; WAL with `pg_walinspect`/`pg_stat_wal`.
2. Parquet+Zstd bytes/event, compression ratio, block/row-group size and decode cost;
   whole-block vs column-chunk transfer (`EXP-003`); search bytes/event (`EXP-005`);
   projection sizes and rebuild cost.
3. Dedupe/signal backlog at high rate: does a 24 h window hold 86.4 B rows at 1M/s, and
   what cleanup/partitioning keeps vacuum and storage bounded? (Modelled cost above is a
   red flag, not a measurement.)
4. Peak disk during compaction/erasure (headroom), WAL archive volume, restore time/size
   (`EXP-008`), replica lag/size, and compute cost per million events on a defined machine
   class (`capacity-model.md`).

## Recommendation / unresolved questions

1. Adopt the **hybrid lifecycle**: small hot row-log window (partition drop for expiry) →
   compressed Parquet blocks in PostgreSQL (warm) → optional object storage cold tier only
   when economics require it. Budget WAL, replicas, backups, dedupe/signals, search,
   projections and compaction headroom explicitly — block compression is necessary but not
   sufficient at the 1M events/s reference rate.
2. Use **lossless compression** and **retention** as primary cost levers; use **rollups /
   projections** only as derived, rebuildable read models with freshness; forbid sampling
   and lossy reduction on canonical events/consent/eligibility/exact totals. Never present
   the 1,124 B/event historical fixture as a measurement at 512 B or at high rate.
3. Keep the cost model shared with `benchmarks/storage-cost-model.md` and
   `benchmarks/capacity-model.md`: same inputs (`p`, `E`, `r`, `o_meta`, `k_w`, `ρ`, `h`,
   `B_*`), explicit units, and labelled assumptions. Publish per-billion and PB/year
   scenarios with sensitivity to `r`, WAL factor, replica count and retention.
4. **Unresolved:** actual payload size distribution and compression ratio (`EXP-002`);
   dedupe/signal cost and whether the 24 h window is acceptable at high volume (OQ-09);
   practical retention defaults (OQ-02); cost/compute envelope and guaranteed tiers
   (OQ-03); cold-tier trigger and pricing (OQ-10); erasure rewrite cost at scale; whether
   1M events/s is an aspirational reference or a target requirement.
