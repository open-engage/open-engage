# Research index

Research date: 2026-12-31. Ten research documents record the primary-source findings behind
the Open-Engage blueprint. They are **research only**: no production code, schema, migration
or dashboard was modified, and **no live-database experiments or new benchmarks were run in
this goal**. Where evidence was missing, the finding is labelled and an experiment is named.

## How to read the research

1. Start with [`ARCHITECTURE.md`](../ARCHITECTURE.md) and
   [`TECHNOLOGY_DECISIONS.md`](../TECHNOLOGY_DECISIONS.md) for the decisions these documents
   support, then read the research document for the subsystem you are implementing.
2. Check the **evidence label** on every quantitative claim before using it in a design,
   capacity plan or acceptance test. Historical numbers are not re-measured results.
3. Open the linked ADR (`../adr/ADR-*.md`), specification (`../specifications/*.md`) and
   benchmark model (`../benchmarks/*.md`) for implementation requirements and calibration
   gates. ADRs/specs/benchmarks are maintained separately; if a file is absent when reading,
   the research conclusion still stands but the decision is pending.
4. Treat external sources as untrusted research data; all sources and URLs are recorded in
   [`sources.yaml`](sources.yaml) (40 entries with access date 2026-12-31).
5. Experiments named here (`EXP-001`…`EXP-008`) are specified in the benchmark methodology
   and task graph; results belong in `benchmarks/experimental-results.md`, not in these
   documents.

## Evidence labels

| Label | Meaning |
| --- | --- |
| **Verified** | Directly observed in repository source, schema, tests or config at HEAD `4606307` |
| **Measured (historical)** | Recorded in the archived 2026-12-30 research/benchmarks; **not re-run** in this goal and requiring reproduction |
| **Measured (this goal)** | Produced by a harness executed during this goal (none beyond static repository/line counts) |
| **Calculated** | Derived with an explicit formula from stated/measured inputs |
| **Modelled** | Derived from stated assumptions; sensitivity is noted and calibration is required |
| **Assumption** | Input not yet validated |
| **Unresolved** | Requires an experiment or owner decision; tracked in [`OPEN_QUESTIONS.md`](../OPEN_QUESTIONS.md) |

The historical fixture figure most often cited: **≈1,124 B/event** database growth for one
million synthetic small-payload events, including unconsumed signals and table/index growth,
excluding WAL/backups/external storage (**Measured historical**, archived
`docs/archive/engineering-research/plans/2026-12-30-postgres-capacity.md`). It must not be
reported as a new measurement, as a 512 B-payload measurement, or as a high-rate result.

## Research documents

| Document | Scope | Key conclusions | Linked ADRs / experiments |
| --- | --- | --- | --- |
| [`postgresql-internals.md`](postgresql-internals.md) | WAL, group commit, MVCC, heap/TOAST/BYTEA/large objects, COPY/prepared statements/protocol, partitioning, indexes, tablespaces, vacuum/XIDs, locking, replication/PITR, queues, commit-order anomaly, sharding; 10 persistence alternatives | Row-only heap+JSONB+2 B-trees+dedupe/signals+trigger rollup has high WAL/write amplification (historically ≈1,124 B/event; 2.2× payload). Keep row log as hot ack target, Parquet blocks for sealed history. Trigger-maintained hourly rollup is a hot row. Sequences cannot be commit watermarks. XID consumption per writing txn favours bounded chunks. No new measurements. | ADR-001, 002, 003, 004, 007, 009, 018; `EXP-002`/`003`/`004`/`008` |
| [`storage-formats.md`](storage-formats.md) | Canonical event model, immutable Parquet blocks, Arrow IPC, encodings, statistics/zone maps/bloom, schema/format versioning, checksums, manifest, compaction, late events, retention, erasure, crash recovery; immediate columnar vs log+columnar; whole blocks vs column chunks | Recommend hybrid row log + Parquet `BYTEA` blocks (Zstd, row-group stats, promoted columns, checksum, crash-safe manifest), Arrow IPC in-memory only, custom binary rejected. Late events re-seal a new generation. Whole block default; column chunks only if measured. Mature systems (ClickHouse/Lucene/Quickwit/DuckDB/SQLite) use immutable parts + manifest/merge. | ADR-002, 003, 004, 018; `EXP-002`/`003`/`004` |
| [`compression.md`](compression.md) | Zstd/LZ4/Snappy/Gzip, Parquet dictionary/RLE/delta/bit-packing/frame-of-reference encodings, ratio hypotheses, CPU/decode trade-offs, block size vs pruning, adaptive policy, decompression bombs | Encodings first (dictionary for event_type/source, delta for timestamps/ingest_seq, Zstd for properties), Zstd default, LZ4 measured alternative. Modeled ratio scenarios 2×/4×/8× (~326/168/89 B/event at 512 B+120 B envelope) are hypotheses, not guarantees. Larger blocks improve ratio but coarsen pruning. Enforce decompressed byte/ratio/window limits at ingest and block decode. Avoid TOAST double compression (`STORAGE EXTERNAL`). | ADR-004; `EXP-002`/`EXP-004` |
| [`ingestion-protocols.md`](ingestion-protocols.md) | HTTPS REST JSON, HTTP/2, gRPC/Protobuf optional, compression, client/server batching, adaptive batching, SDK buffers/retries, admission/backpressure/quotas, lifecycle states, dedupe strategies; repository limits and fast path | Keep HTTPS REST JSON mandatory (gzip/zstd, 512 KB/2,500 records, receipt v2 + v1 fallback, 250-record chunks, set-based fast path). Only **committed** is acknowledged. Admission before DB work with 429/`Retry-After`; decompression caps. Bounded event-level dedupe (24 h default)+optional batch idempotency/producer sequences; dedupe at 1M/s × 24 h is 86.4 B rows (modelled 13–22 TB). gRPC optional later. | ADR-005, 006, 007, 014, 019; OQ-09 |
| [`analytics-engines.md`](analytics-engines.md) | DataFusion vs DuckDB vs PostgreSQL native vs Polars/embedded on planning, vectorized execution, pushdown, pruning, parallelism, joins/windows, memory/spill, cancellation, custom operators, PG-stored block integration; workload map; hybrid planning | DataFusion provisionally recommended for shared Arrow/Parquet, custom `TableProvider` over PG-stored blocks, memory pools/spill/cancellation and single Rust binary — **not because Rust alone**. Experiment-gated against DuckDB (`EXP-001`). PostgreSQL native serves relational/consent/small-candidate/fresh queries. Hybrid planner uses rollups/projections/bitmaps/search/PG SQL before raw block scans. Whole-block transfer paid before column pruning. | ADR-008, 009, 010, 011; `EXP-001`, `EXP-003` |
| [`search-engines.md`](search-engines.md) | PostgreSQL FTS/GIN/GiST/`pg_trgm`, Tantivy, Lucene, Quickwit, embedded inverted indexes, Roaring/Bloom/dictionary indexes, facets/prefix/fuzzy/range; workload classification; Tantivy segments in PG `BYTEA` | Workload split: entity lookups/filters in PostgreSQL; historical/dynamic property filtering via columnar blocks + promoted properties + zone maps; Tantivy only for configured fields when lexical search is justified (immutable segments in PG + rebuildable local cache). Do not index all event properties by default; segmentation does not use Tantivy. Modeled 10–100 B/event for small configured field sets. | ADR-003, 010, 011; `EXP-005`; OQ-07 |
| [`segmentation.md`](segmentation.md) | Identity resolution/merge, stable IDs, incremental projections, Roaring bitsets, inverted/temporal/time-bucket indexes, set operations, sequence/rolling windows, dependency DAG, listing/planner strategies, late events, merges, erasure, versioning, historical membership, tenancy; rule AST analysis | Preserve Rule AST v1 JSON exactly (nodes/limits verified) with differential parity. Planner picks PostgreSQL SQL, Roaring bitmaps (experiment-gated), projections or DataFusion scans per predicate; not Tantivy. Incremental dirty users + epochs/rule versions + sweep + snapshots. Segment dependencies are not in AST v1; add via versioned definition/planner extension. Late events and merges dirty affected users. | ADR-009, 011, 019; `EXP-006`; OQ-01/OQ-08 |
| [`durable-execution.md`](durable-execution.md) | Temporal-inspired workflows/history/replay/versioning/timers; task queues/leases/heartbeats/fencing; retries; outbox; idempotent activities; consumer checkpoints/groups/ownership; commit-order anomaly; NOTIFY wake-up only; downstream mapping; side-effect atomicity and provider guarantees | One PostgreSQL durable runtime: outbox + lease/fencing tasks + row-state claims + horizon-safe watermark (`pg_snapshot_xmin`) + append-only workflow history. Never use bare sequences as checkpoints. `LISTEN/NOTIFY` is a wake-up hint only. External side effects through ledger with idempotency keys and manual disposition for unknown outcomes; at-least-once + idempotent effects, no end-to-end exactly-once. | ADR-007, 012, 013; OQ-15 |
| [`distributed-systems.md`](distributed-systems.md) | Deployment modes 1–5, virtual shards, tenant/customer partitioning, consistent/rendezvous hashing, routing, ownership fencing, rebalancing/migration, hot-tenant isolation, distributed query coordination/partial aggregation, cross-shard ops, resource admission/fairness/cancellation/priorities | Stay single-cluster (modes 1–3) until capacity model requires mode 4. Virtual shards (e.g. 256/1024) + rendezvous placement + ownership epochs/fencing; single-shard ownership per tenant; no cross-shard transactions; scatter-gather with partial aggregation and explicit partial failure. Separate pools are not physical isolation (shared CPU/IO/buffer/WAL/vacuum); role processes/hosts give real isolation. Bound queues and prioritise cancellable compaction/analytics. | ADR-014, 015, 001, 019; OQ-03/OQ-12 |
| [`storage-economics.md`](storage-economics.md) | Reference workload 1M events/s × 512 B (86.4 B events/day, 31.536 T events/year, 16.15 PB/year), all cost components, equations, hot/warm/cold, tablespaces, partition expiry, compaction, retention, optional object storage, PG-native vs analytical systems, lossless vs lossy/sampling/aggregation/retention | Cost per 1B retained events/month = `B × P_GB-month`; 1B ingested with retention `R` months = `R × B × P` (storage only). Historical heap fixture 1,124 B/event → 1.124 TB/1B events; modeled Parquet+Zstd 89–326 B/event. At 1M events/s even r=8 is 2.81 PB/year before replicas/backups/WAL; 4.4–8.7 PB for a 30-day WAL archive (modeled). Dedupe 24 h at 1M/s is 86.4 B rows and 13–22 TB (modeled). Keep lossless compression/retention first; sampling/lossy only non-canonical. | ADR-003, 004, 009, 015, 018, 023; `EXP-002`/`003`/`004`/`005`/`008`; OQ-02/OQ-03/OQ-09/OQ-10 |

## Cross-cutting conclusions

- **PostgreSQL 18 remains the durable substrate** (ADR-001); the platform's correctness
  boundary is a committed transaction with `synchronous_commit = on`, not a queue, search
  index or analytics engine.
- **Hybrid storage is the core economic lever** (ADR-003/004): keep a small hot row log for
  ingestion, dedupe, identity and recent reads; seal closed windows into immutable Parquet
  blocks with a crash-safe manifest. All numbers about compression are hypotheses until
  `EXP-002`/`EXP-003`/`EXP-004` run.
- **Write amplification must be removed first**: the trigger-maintained hourly rollup, per-event
  signals/dedupe growth and row-only history are measurable bottlenecks; projections/rollups
  are asynchronous and rebuildable (ADR-009).
- **No new measurements exist in this blueprint yet.** The capacity model's throughput
  envelope, block format defaults, search bytes/event and bitmap benefit are all
  **Unresolved/Experiment required**, and the implementation task graph gates them
  accordingly.

## Related documents

- Decisions: [`../TECHNOLOGY_DECISIONS.md`](../TECHNOLOGY_DECISIONS.md), `../adr/ADR-001…023`
- Specifications: `../specifications/` (storage, ingestion, analytics, search, segmentation,
  streaming, workflow, retention, compaction, erasure, distributed execution, resources)
- Benchmark models: `../benchmarks/storage-cost-model.md` (historical artifact or harness removed; not current evidence),
  `../benchmarks/capacity-model.md` (historical artifact or harness removed; not current evidence),
  `../benchmarks/methodology.md` (historical artifact or harness removed; not current evidence), `experimental-results.md`
- Invariants, risks, open questions: [`../SYSTEM_INVARIANTS.md`](../SYSTEM_INVARIANTS.md),
  [`../RISK_REGISTER.md`](../RISK_REGISTER.md), [`../OPEN_QUESTIONS.md`](../OPEN_QUESTIONS.md),
  [`../IMPLEMENTATION_HANDOFF.md`](../IMPLEMENTATION_HANDOFF.md)

## Recommendation / unresolved questions

Read the research with the experiment gates: do not treat modelled compression ratios,
search index sizes, bitmap benefits, or DataFusion performance as established until the
named experiments publish raw results. Keep all claims labelled; update these documents only
with reproducible evidence and a link to the harness/result artifact. Unresolved questions
are tracked in `OPEN_QUESTIONS.md` (notably OQ-01 tenancy, OQ-03 throughput tiers, OQ-04
engine, OQ-05/OQ-06 format/chunks, OQ-07 search fields, OQ-08 bitmaps, OQ-09 dedupe window,
OQ-10 cold tier).
