# Storage cost model

Status: **Recommended for owner review** (not owner-approved). Date: 2026-12-31.
Baseline repository state: HEAD `4606307`.

This document turns the storage formulas in [`capacity-model.md`](capacity-model.md) into
unit economics: cost per billion events retained/ingested per month, lifecycle components,
tiering options and reduction levers. It adds no measurements of its own: it uses
**Measured (this goal)** EXP-002/EXP-004 reference coefficients where explicitly labelled,
**Calculated** arithmetic and **Modelled** assumption inputs/prices; none is a vendor quote
or a guarantee. Companion research is
[`../research/storage-economics.md`](../research/storage-economics.md).

Unless stated otherwise: decimal units (1 GB = 10^9 B, 1 TB = 10^12 B), reference payload
**S = 512 B** (Assumption), default compression **r = 5×** and amplification **a = 2.5×**
(all-in **Assumption**, validate remaining full-schema amplification with `EXP-004`/workload
measurement), giving **256 B/event** stored primary (Calculated **Modelled** default).
EXP-004 separately measured **94.6 B/event block-only** (91.0 compressed, 512 B reference
fixture; excludes dedupe/signals/consumers) and **1055.5 B/event direct row-log COPY**
(excludes signals/dedupe/consumers/Rust engine); neither replaces the all-in 256 B/event
default. The historical row-log growth **1,124 B/event** is **Measured (historical)**
synthetic fixture growth, excludes WAL/backups, and is not a product guarantee.

## 1. Unit basis: one billion events

Because 1 billion events × B bytes = B × 10^9 bytes = **B GB**, the formula is simple:

```
Primary GB per billion events        = B_store (bytes/event)
                                     = S × a / r
Events per 30-day month at R/s       = R × 86,400 × 30 = R × 2,592,000
Billions per 30-day month            = R × 0.002592
```

| Quantity | Formula | Default (S=512, r=5, a=2.5) | Row baseline (1,124 B/event) |
| --- | --- | ---: | ---: |
| Primary GB per 1B events | `S × a / r` | **256 GB** | **1,124 GB** (1.124 TB) |
| Raw GB per 1B events | `S × 1e9 / 1e9` | 512 GB | 512 GB |
| At 1k/s, 30-day month | `0.002592 × ...` | 0.664 billion events | same |
| At 1M/s, 30-day month | `2,592 × ...` | **2,592 billion events** (2.592 T) | same |
| Primary GB for 1B retained for 30 days* | ≈ `B_store` (steady state) | 256 GB | 1,124 GB |

\* A retained 1B at a point in time costs one month of storage; if 1B events are *ingested
per month* and retained for one month, steady-state retained volume equals ingested volume.
Longer retention multiplies retained volume (`D/30`), shorter retention divides it.

**Measured reference (EXP-004, 1M events ×5; 512 B reference fixture):**

| Quantity | Measured (this goal) | Scope |
| --- | ---: | --- |
| Block-direct primary DB bytes | 94.6 B/event (94.6 GB per 1B) | 65,536-row Parquet+Zstd3 blocks, `EXTERNAL`; compressed 91.0 B/event; block-only |
| Direct row-log COPY DB bytes | 1055.5 B/event (1055.5 GB per 1B) | `events.events`-shaped, excludes signals/dedupe/consumers/Rust engine |
| Effective block bytes/raw payload | 0.1847 DB (0.1778 compressed) | 94.6/512 and 91.0/512 |
| Live WAL per event (reference) | 1853.3 row, 97.3 block, 3198.5 hybrid job (3403.1 incl maintenance) B/event | Live WAL delta, not archived WAL fraction `f_wal` |
| Compaction peak (`peak_vs_pre`) | 1.60× level merge; 1.34× late re-seal; 1.09× pre-job hybrid (11.26× steady) | 2× headroom sufficient, 1.3× insufficient for merge |
| Promoted columns overhead | 1.72 B/event (1.92%) | Deterministic size-only encoding; not query performance |

## 2. Equations

```
B_store          = S × a / r                              # bytes/event primary
G_primary(1B)    = B_store                                # GB per 1B retained
G_provisioned(1B)= B_store × (1 + n_replica + h_extra)
                   + W_retained + B_backup
W_archived(1B)   = W_event × 1e9 / 1e9 × f_wal            # GB; W_event GB/event
B_backup(1B)     = B_store × f_backup
C_hot(1B,month)  = G_primary(1B)/1e9 × 1000 × p_hot      # p_hot $/GB-month
C_ret(1B,month)  = [G_primary × (1+n_replica) × p_hot
                    + W_archived × p_obj
                    + B_backup × p_obj
                    + G_headroom × p_hot] / 1e9 ...      # see worked table
C_month(R)       = C_unit × (R × 0.002592)               # $/month at R events/s
C_ingest(1B)     = C_ret(1B for one month) + WAL write + compaction encode/write CPU
                   (one-time; future months are retention cost only)
```

Amplification `a` includes indexes, TOAST, manifests, projections, dedupe/signal rows and
free space; the model's 2.5× default is an all-in **Assumption**, not replaced by EXP-004's
block-only 94.6 B/event (excludes dedupe/signals/consumers) or direct row-log 1055.5 B/event
(excludes signals/dedupe/engine). Live WAL was measured at reference (row 1853.3, block
97.3, hybrid job 3198.5, incl maintenance 3403.1 B/event), but `W_event` **0.5–2 KB**
(default 1 KB) remains a full-schema assumption and archived WAL fraction `f_wal`
(0.2–0.5) was not measured by EXP-004 (live WAL delta only). Compaction headroom `h_extra`:
measured `peak_vs_pre` max 1.60× for one-level merge (2× sufficient, 1.3× insufficient),
late re-seal 1.34×, and hybrid row-log+blocks co-residency `peak_vs_steady` 11.26×; the
modelled 0.3–1.0 (1.3–2×) provisioning range remains a planning assumption. Never
provision only the steady-state primary.

## 3. Parameters (all prices are Assumption, illustrative only)

| Symbol | Meaning | Value used | Validation |
| --- | --- | --- | --- |
| `S` | reference payload bytes | 512 B (range 256 B–4 KB) | product; EXP-002/EXP-004 reference fixture 512 B |
| `r` | Parquet+Zstd compression ratio | 3× / 5× / 10×; default 5× | EXP-002 measured reference 91.0 B/ev compressed (65,536-row blocks); all-in default 5× remains assumption |
| `a` | primary storage amplification | 1.5× / 2.5× / 4×; default 2.5× | EXP-004 measured block-only 94.6 B/ev and direct row-log 1055.5 B/ev; excludes dedupe/signals/consumers, so all-in 2.5× remains assumption |
| `W_event` | WAL bytes/event | 0.5–2 KB; default 1 KB | EXP-004 measured reference row 1853.3, block 97.3, hybrid job 3198.5 (3403.1 incl maintenance) B/ev; full-schema default remains assumption |
| `f_wal` | WAL retained/archived fraction | 0.2–0.5 | ops; EXP-004 measured live WAL only, not archived fraction |
| `n_replica` | standby copies | 0–2; default 1 | ops / `OQ-11` |
| `f_backup` | backup copy fraction of primary | 0.5–1.0 | `LIFE-004`/`EXP-008` |
| `h_extra` | compaction/provisioning headroom | 0.3–1.0 (peak 1.3–2×) | EXP-004 measured merge `peak_vs_pre` max 1.60× (2× sufficient, 1.3× insufficient), late 1.34×, hybrid `peak_vs_steady` 11.26×; provisioning range remains assumption |
| `p_hot` | block/hot NVMe or PG volume price | **$0.10–0.25/GB-month**, midpoint $0.125 | cloud quote per deployment |
| `p_obj` | backup/object/WAL archive price | $0.02–0.05/GB-month | cloud quote |
| `p_cold` | cold/archive object tier | $0.004–0.025/GB-month + retrieval | cloud quote |
| `p_cpu` | compute | $0.03–0.10/vCPU-hour | cloud quote |
| `H` | hot row-log window | 0–7 days (example 1) | `OQ-02` / `EXP-004` |

## 4. Cost per billion events retained per month (Calculated from Assumptions)

Primary block storage only, `D = 30` days steady state:

| Case | B/event | GB per 1B | @ $0.10/GB-mo | @ $0.15/GB-mo | @ $0.25/GB-mo |
| --- | ---: | ---: | ---: | ---: | ---: |
| Parquet modelled all-in default (r=5, a=2.5) | 256 | 256 | $25.60 | $38.40 | $64.00 |
| Measured EXP-004 block-direct reference (block-only) | 94.6 | 94.6 | $9.46 | $14.19 | $23.65 |
| Measured EXP-004 direct row-log COPY reference | 1055.5 | 1055.5 | $105.55 | $158.32 | $263.87 |
| Favorable modelled (r=10, a=1.5) | 77 | 77 | $7.68 | $11.52 | $19.20 |
| Conservative (r=3, a=4.0) | 683 | 683 | $68.27 | $102.40 | $170.67 |
| Row-log baseline (historical) | 1,124 | 1,124 | $112.40 | $168.60 | $281.00 |

Measured rows use EXP-004 medians (block-only excludes dedupe/signals/consumers; direct
row-log excludes signals/dedupe/Rust engine) and do **not** replace the modelled all-in
256 B/event default. For scale only, the measured live WAL per 1B events is 1.853 TB
direct row-log, 0.0973 TB block-direct and 3.1985 TB hybrid job (3.4031 TB incl
maintenance) before the unmeasured archived fraction `f_wal`.

**Fully provisioned cost per billion retained** adds standby (1 copy), archived WAL
(0.2–0.5 TB), backup copy (0.5–1× primary at object price) and compaction headroom
(0.3–1× primary):

| Component (default 256 B/event) | GB per 1B | Unit price | $ per 1B-month |
| --- | ---: | --- | ---: |
| Primary hot block volume | 256 | $0.10–0.25/GB-mo | $25.60–$64.00 |
| Standby replica (0–1 copy) | 256 | $0.10–0.25/GB-mo | $25.60–$64.00 |
| Compaction headroom (0.3–1×) | 77–256 | $0.10–0.25/GB-mo | $7.68–$64.00 |
| Archived WAL (0.2–0.5 TB per 1B ingested) | 200–500 | $0.02–0.05/GB-mo | $4.00–$25.00 |
| Backup copy (0.5–1× primary) | 128–256 | $0.02–0.05/GB-mo | $2.56–$12.80 |
| **Illustrative total (low–high)** | **917–1,524** | mixed | **≈ $65–$230** |

So the working planning range is **≈ $65–$230 per billion events retained for a month**
owning its own provisioned infrastructure, versus **≈ $112–$281 primary-only** for the
row-log baseline before WAL/replica/backup. These are order-of-magnitude figures, not
quotes; shared infrastructure, committed-use discounts and vendor specifics change them.

### 4.1 Ingested vs retained

For steady-state ingest of 1B events/month with 30-day retention, **cost per billion
ingested ≈ cost per billion retained** plus one-time compaction encode/write CPU and
transient WAL write IO (already provisioned in WAL budget). With 90-day retention, three
months of ingest are retained: cost per billion ingested ≈ 3× the monthly unit cost.
With 1-day retention, cost per billion ingested ≈ 1/30 of the 30-day unit cost plus
provisioning floor and compaction CPU. Retention length dominates steady-state cost.

## 5. Cost at rate (Calculated, default parameters)

| Rate | Billions/30 days | Primary 30 d (TB) | Primary @ $0.10–0.25/GB-mo | Provisioned estimate @ ~2.5–5× primary* |
| ---: | ---: | ---: | ---: | ---: |
| 1k/s | 2.592 | 0.664 | $66–$166 | ~$170–$830 |
| 10k/s | 25.92 | 6.636 | $664–$1,659 | ~$1,700–$8,300 |
| 100k/s | 259.2 | 66.355 | $6,636–$16,589 | ~$17,000–$83,000 |
| 500k/s | 1,296 | 331.776 | $33,178–$82,944 | ~$85,000–$415,000 |
| 1M/s | 2,592 | 663.552 | $66,355–$165,888 | ~$170,000–$830,000 |

\* Provisioned estimate applies the §4 component range (≈2.5–5× primary depending on WAL,
backup, replica, headroom); compute is separate (see `capacity-model.md` §3.1). This
illustrates the model, not a purchase plan; actual vendor pricing must be quoted per
deployment. Object-storage-only and serverless analytical costs are excluded here and
compared qualitatively in §7.

**Measured-reference sensitivity (Calculated from EXP-004):** at 1M/s for 30 days,
block-direct reference **94.6 B/event = 245.14 TB primary** (~**$24,514–$61,286/month**
hot at $0.10–0.25/GB-mo) versus direct row-log **1055.5 B/event = 2,735.79 TB primary**
(~**$273,579–$683,947/month**); the modelled all-in default remains 663.552 TB /
$66,355–$165,888. The measured block figure is block-only (excludes dedupe/signals/
consumers) and the row figure excludes signals/Rust engine; neither includes replicas,
backups, WAL archive, headroom or compute.

## 6. Lifecycle tiers, tablespaces and object storage

### 6.1 Hot / warm / cold

| Tier | Data | Default location | Cost driver | Notes |
| --- | --- | --- | --- | --- |
| Hot (hours–days `H`) | row log `events.events` open partitions, dedupe, outbox/ledger, profiles | PostgreSQL primary NVMe | hot $/GB + WAL/IO | Required for point reads, dedupe, transactional consumers; 1,124 B/event historical, EXP-004 direct row-log 1055.5 B/event measured (excludes signals/dedupe/consumers) |
| Warm (days–months) | sealed Parquet blocks `BYTEA` + manifests + projections in PostgreSQL | PG primary volume (or cheaper block-volume tablespace) | warm $/GB | Compacted, immutable, crash-safe manifest; default 256 B/event modelled all-in, EXP-004 block-only reference 94.6 B/event measured (91.0 compressed) |
| Cold (optional) | copied immutable Parquet blocks in object storage; manifest/index remains in PG | object store | object $/GB + retrieval/egress + restore time | Only after `OQ-10`; adds restore/PITR scope (`EXP-008`), lifecycle and erasure complexity |
| Backup/WAL archive | base backups + archived WAL | object store | object $/GB | Required for PITR, not optional; RPO/RTO measured by `EXP-008` |

Data movement is by **retention/compaction policy**, not manual file shuffling. Tiering is
optional for small deployments: default remains PostgreSQL-only (ADR-001, ADR-018).

### 6.2 Tablespaces

PostgreSQL tablespaces can place WAL (`pg_wal`), hot partitions, block tables/indexes or
temporary sort files on separate volumes for cost/IO isolation. They are a deployment
layout tool, **not** automatic tiering: no built-in hot→cold migration, no per-table
compression policy, and they complicate backup/restore paths (`pg_basebackup` must handle
every tablespace location). Rule: introduce tablespaces only when `PERF-001`/`SCALE-001`
or an owner cost decision justifies it, keep one volume by default, and document
restore/backup handling in `LIFE-004` before adopting them as a requirement (ADR-018).

### 6.3 Object-storage comparison (modelled, not a recommendation)

Copying sealed Parquet blocks to object storage lowers $/GB (Assumption $0.004–0.05 vs
$0.10–0.25 hot) but adds retrieval cost, request cost, egress, latency and a second
consistency domain: manifests, erasure tombstones, late-event re-seal, restore drills and
PITR must cover both PostgreSQL and buckets. For a 1B-event block set (256 GB primary),
object storage is ~$1–$13/month; hot PG is ~$26–$64/month — savings are modest per billion
unless retention is long (365 days) or primary is large. Object storage only removes the
block bytes from PG **after** lifecycle, erasure, restore and compaction are proven; it
never removes the row log, dedupe, metadata, outbox, identity or serving costs. Keep cold
tier out of the default architecture until measured economics and `OQ-10` say otherwise.

## 7. Lossless vs lossy reduction

**Lossless (default; preserve event contract and erasure/audit guarantees):**

1. Columnar Parquet+Zstd blocks with dictionary/row-group stats vs row JSONB (largest
   single lever; `EXP-002`/`EXP-004` quantify it).
2. Avoid redundant indexes/triggers/downstream fan-out (projection framework `ANA-002`,
   drop trigger rollup only after parity).
3. Canonical encoding, schema evolution/dictionary encoding, pruning unpromoted properties
   that are never queried (defined by `FMT-004` contract, not silent deletion).
4. WAL compression (`wal_compression`), right-sized checkpoints/segments, replica count
   based on HA need; backup dedupe/compression.
5. Retention policy by data class (`LIFE-002`) — expiry is lossless with respect to policy,
   but it deletes data; the owner sets defaults (`OQ-02`).
6. Aggressive dedupe preservation (bounded `ING-002`) avoids duplicate storage.

**Lossy (must be explicit, owner-approved, documented and never default):**

1. Sampling high-volume event types (e.g., keep 1-in-N viewed events) — breaks exact
   counts/funnels unless product accepts approximation.
2. Aggregating raw events into rollups and dropping raw retention early — reduces
   drill-down/export capability.
3. Truncating/dropping properties or payload fields — breaks schema/contract.
4. Shorter retention than privacy/analytics requirements — must satisfy consent/erasure
   and product needs.

Lossy levers are product decisions, not storage-engine optimizations. They must state
which capability (F1–F16) is affected and be flagged in the API/dashboard if semantics
change.

## 8. Comparison with analytical systems (qualitative, no cost elimination claim)

| Approach | What it can reduce | What it does not remove | Trade-offs |
| --- | --- | --- | --- |
| PostgreSQL + Parquet blocks (chosen baseline) | bytes/event vs row-only; one durable substrate | row log, identity, dedupe, outbox/ledger, service compute | compaction CPU/WAL, native engine limits (`EXP-001`) |
| Separate OLAP store (e.g., ClickHouse) or warehouse (BigQuery/Snowflake/Redshift) | cheap columnar storage and fast scans at scale, offloads analytics CPU | PostgreSQL still holds canonical log, dedupe, state, outbox, identity; ETL/dual-write development; egress/query costs; erasure propagation | second consistency domain, new failure modes, ops burden, vendor lock-in; may be cheaper at high retention/query volume but adds total cost — measure total cost including engineering |
| Object storage + query engine (data lake) | very cheap retention and elastic scan compute | real-time ingest path, dedupe, durable workflow state, serving latency; no single-substrate transactions | restore/egress/query sync, small-file/compaction complexity, erasure/audit across buckets |
| Row-only PostgreSQL (current) | none | — | highest bytes/event (1,124 B historical); cannot reach large-rate cost envelopes |

No option "eliminates cost": each shifts spending between storage, compute, operations,
engineering and consistency risk. The chosen path keeps one durable substrate until
measurements (`PERF-001`, `EXP-002`/`004`, `EXP-008`) show a concrete tier or workload where
PostgreSQL lifecycle costs exceed an external store's total cost. Details and sources are
collected in [`../research/storage-economics.md`](../research/storage-economics.md).

## 9. What would change the numbers

- EXP-002/EXP-004 measured reference coefficients (91.0 compressed / 94.6 block-only DB;
  live WAL row 1853.3 / block 97.3 / hybrid job 3198.5; merge peak 1.60×; promoted +1.92%)
  are available for reference calculations, but full-schema all-in `a`, `W_event`, `f_wal`,
  dedupe/signals/consumer/trigger growth still can move
  the modelled default bytes/event from 256 B (range 77–683 B at 1M/s 30 d = 199–1,769 TB);
  EXP-003 measured the whole-block vs per-column-chunk trade-off (narrow p50 2.35–5.65× lower,
  wide ~17–18% slower, storage +0.55%, 64 vs 4 rows; owner OQ-06 decision pending).
- `EXP-008`/`LIFE-004` measure backup size/time and restore RTO, which can dominate cost at
  long retention (backup plus WAL archive).
- `OQ-02`/`OQ-10` set retention defaults and whether cold/object tiering is in scope.
- Provider price quotes for the target deployment replace the illustrative Assumption
  prices; pricing is the largest external uncertainty after `r` and `a`.
