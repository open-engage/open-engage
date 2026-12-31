# ADR-003: Hybrid durable log and immutable columnar blocks

- **Decision ID / Title:** ADR-003 — Hybrid partitioned row log plus immutable Parquet blocks with a crash-safe manifest
- **Status:** Owner-approved 2026-12-31 (implementation contract)
- **Date:** 2026-12-31
- **Deciders:** Architecture research organization; project owner approval recorded 2026-12-31
- **Register entry:** [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md)

## Context

The current event store is a row-per-event partitioned heap: `events.events` is daily RANGE partitioned on `occurred_at`, with a default partition, JSONB properties, a composite primary key and two secondary B-trees for per-user and type/user timelines [V: `docs/specs/02-database-schema.sql:886-987`; `CURRENT_STATE.md` §4]. Analytical access scans JSONB rows, and retention drops partitions. The historical synthetic measurement was about 1,124 bytes/event versus a 512-byte payload, which requires reproduction [H]. There is no columnar block format, no block manifest and no compaction implementation in the repository [V: `CURRENT_STATE.md` §6].

Immediate Parquet-only ingestion would create tiny row groups, poor compression and expensive compaction for small live writes, while row-only history keeps analytical scans and long-retention costs tied to heap tuples and indexes. The platform needs both a durable acknowledgement target and an economical immutable historical representation, joined by crash-safe transitions.

## Problem

How should accepted events move from the hot durable log into immutable columnar history while preserving exactly one logical copy per accepted event, supporting late-arriving events, snapshot readers, retention and block-aware erasure — using only PostgreSQL storage?

## Requirements / constraints

- **Durability boundary:** ingestion commits a canonical row in the log (and dedupe/outbox changes) before acknowledgement (INV-D1).
- **Immutable blocks:** sealed blocks are never mutated in place; corrections, merges and late events create new generations.
- **Crash-safe manifest:** a block becomes readable only after its bytes, checksum and manifest entry commit; source rows are deleted only after new visibility commits (INV-D2, INV-D3).
- **No silent loss or duplication:** compaction preserves exactly the logical event multiset for the compacted window; readers resolve a visible block set from one snapshot.
- **Late events:** an event arriving for a sealed window triggers a new generation, not an in-place rewrite or an unbounded compaction storm.
- **PostgreSQL-only default:** blocks live in `BYTEA` in PostgreSQL; optional cold offload never becomes mandatory.
- **Preserve hot paths:** point reads, profile timelines, dedupe and recent-window queries continue to use indexed log rows.

## Alternatives

1. **Row-only PostgreSQL (current).** Retains transactional simplicity, point access and existing queries. But heap tuples, JSONB, B-trees and WAL grow linearly; analytical scans read all columns; long retention is economically weak at the target scale.
2. **Immediate Parquet-only ingestion.** Strong compression and column pruning, but tiny writes create many small blocks, ingestion must buffer in memory or files, dedupe and point lookups lose indexes, and acknowledgement couples to block encoding.
3. **Hybrid partitioned row log plus immutable Parquet blocks in `BYTEA` with a manifest (selected).** Keeps a fast transactional hot intake and moves closed windows into immutable, checksummed columnar blocks with snapshot-visible generations.
4. **Hybrid with mandatory external object storage.** Moves blocks out of PostgreSQL. Attractive for very large cold history, but violates the one-dependency default and adds separate backup/erasure/consistency work before measured need.
5. **External distributed log plus separate columnar store.** High-throughput ingestion and compaction, but adds brokers and clusters, duplicates schema/identity and weakens transactionally coupled dedupe and outbox behaviour.

## Research evidence

- PostgreSQL table partitioning, `CREATE TABLE` partition semantics and DDL transactions: https://www.postgresql.org/docs/18/ddl-partitioning.html, https://www.postgresql.org/docs/18/sql-createtable.html.
- PostgreSQL MVCC and transaction isolation for snapshot reader visibility: https://www.postgresql.org/docs/18/transaction-iso.html.
- Parquet row groups, column chunks and statistics enabling projection/predicate pruning: https://parquet.apache.org/docs/file-format/; Arrow in-memory representation: https://arrow.apache.org/docs/format/Columnar.html.
- Repository evidence: `CURRENT_STATE.md` §4–§6; `TECHNICAL_DEBT.md` TD-01, TD-06, TD-07; `docs/specs/02-database-schema.sql`.
- Workstream notes: `docs/engineering/research/storage-formats.md`, `docs/engineering/research/postgresql-internals.md`, `docs/engineering/research/storage-economics.md`, `docs/engineering/specifications/storage-engine.md`, `specifications/storage-format.md`, `specifications/compaction.md`.

## Experimental evidence

- **EXP-001 (measured 2026-12-31, Python-binding harness; run `20261231T162427Z`):** provides engine-level evidence that both DataFusion and DuckDB read projected columns and push down predicates on Parquet, with DataFusion pruning row groups via Parquet statistics (`predicate_range` 16 → 2; `narrow_filtered_aggregate` 16 → 5) and DuckDB plans/profile showing scan-node filters and profiling reading fewer bytes than the 43,992,212-byte fixture (bytes-read/plan evidence; DuckDB exposes no row-group skip counters and bytes read can also drop from projection alone); latency is provisional per methodology §4 run-to-run variance; this does not replace the format/WAL gates below and measures Python bindings, not Rust binaries/FFI (see [EXP-001 evidence](../evidence/EXP-001.md)).
- **EXP-002 (executed 2026-12-31; Measured (this goal)):** deterministic canonical-JSON fixture (sparse 256 B, reference 512 B, typical 1,024 B, verbose 4,096 B); default Parquet+Zstd level 3 / 65,536-row groups compressed to 48.0 / 91.0 / 150.0 / 494.9 B/event at N=1,000,000 vs direct-SQL/JSONB row-log baseline 717.9 / 1053.7 / 1874.3 / 2290.0 B/event at N=50,000 on disposable PostgreSQL 18.7 (row/Parquet ratios 14.96× / 11.58× / 12.50× / 4.63×; reference acceptance met at 11.58× ≥2× and 1.73 µs/event ≤100 µs). Fixed 65,536-row groups met 64 MiB targets for sparse/reference and 256 MiB for sparse/reference/typical, but missed 64 MiB for typical/verbose and 256 MiB for verbose (3 non-required info failures); calibrated fixed-row-group configs (16,384/4,096 rows) passed required targets. Derived correctness: 241/244 checks passed, 236 required, 0 required failures (invalid `parquet_zstd3_rg131072` rows retracted/excluded from the artifact — see [EXP-002 evidence](../evidence/EXP-002.md) and [artifact README](../../../benchmarks/results/EXP-002/20261231T152428Z/README.md)).
- **Still pending:** whole-block versus column-chunk retrieval and block decode cost (`EXP-003`); WAL amplification, PostgreSQL `BYTEA`/TOAST interaction and promoted-column duplication (`EXP-004`); late-event distribution and compaction headroom (workload modelling); restore of databases containing blocks (`EXP-008`). No WAL, compaction, whole-block or TOAST savings/speedups are claimed as measured.

## Selected approach

Adopt a two-tier hybrid store:

1. **Hot durable log (`events.event_log`, migrating from `events.events`).** Daily RANGE partitions on `occurred_at`, fillfactor 100, default partition as a safety net, one row per accepted event. Properties may remain JSONB/canonical bytes during transition. Only hot access indexes exist in the log: per-user timeline and type/user timeline, plus primary keys. A configurable window (hours to days, default calibrated by workload) remains uncompacted for dedupe, point reads and small writes.
2. **Immutable Parquet blocks (`events.event_blocks`).** Each block records `block_id`, `format_version`, level, occurrence window, row count, uncompressed/compressed bytes, codec, checksum, data `BYTEA`, statistics and writer schema metadata. Blocks are created by seal/merge jobs.
3. **Crash-safe manifest (`events.block_manifest`).** A per-window/per-block state machine (`building → ready → retiring → deleted`, with `superseded_by`) and atomic pointer updates. Readers read one database snapshot to resolve the visible set.
4. **Compaction protocol.** Seal a closed window after a grace period: insert block metadata and bytes, verify checksum, commit the manifest pointer that makes the block visible, then delete covered log rows in bounded batches (and only rows whose sequence is at or below the recorded compacted cutoff). Merge jobs follow the same write-verify-commit-cleanup order for old blocks.
5. **Reader rule.** For a sealed window, readers use visible blocks and ignore log rows with `compacted_seq ≤ manifest_cutoff`; rows above the cutoff (late arrivals not yet re-sealed) are read from the log until the next generation is visible. No accepted event is absent from both representations.
6. **Late events.** An event with `occurred_at` in a closed window remains in the log, marks the window dirty, and triggers a debounced, rate-limited re-seal into a new generation (`superseded_by`), never a mutation of an existing block. Detail lives in ADR-018.
7. **No external tiers required.** The default deployment stores all blocks in PostgreSQL. A future cold-block tier is an optional storage adapter behind the same manifest contract.

## Rejected approaches and why

- **Row-only history** fails the long-retention and analytical economics threshold and keeps every analytic scan on heap/JSONB rows; it remains only the hot intake tier.
- **Parquet-only immediate ingestion** causes tiny row groups, poor compression, expensive small merges and loses indexed dedupe/point access for live data.
- **Mutable blocks or delete-before-commit cleanup** would violate INV-D2/D3 and create windows where events are unreadable after a crash.
- **Mandatory object storage or external log+OLAP** adds hidden dependencies and splits backup, erasure and transaction boundaries without measured justification.
- **Trigger-maintained block rollups inside ingest** would re-couple acknowledgement latency to analytics maintenance (ADR-009).

## Correctness implications

The manifest is the visibility authority; checksum verification runs before commit and on read. Source log rows are removed only after the replacement block is committed and visible, making crash recovery a matter of resolving manifest state and resuming idempotent cleanup. Compaction requires reconciliation tests (row count plus content checksums) and fault injection at every transition (INV-D2/D3). Snapshot readers see a consistent block set; a transaction that starts before a manifest switch continues to see the old generation. Dedupe remains in PostgreSQL and prevents duplicate accepted rows within its window; no global exactly-once claim is made.

## Performance implications

Block sealing and merging consume CPU, I/O and WAL while reading old data, creating write amplification and temporary double storage; rate limits, headroom reserves and a separate compaction role process bound this competition with ingest (R-03). Row groups enable projection and predicate pruning, but retrieving a whole block from `BYTEA` still transfers all its bytes before column decoding; `EXP-003` decides whether split column chunks are justified. Late-event re-seals are debounced and rate-limited per window (R-05). Hot queries stay on indexed log rows; cold scans are batched.

## Storage implications

The log, blocks' compressed and uncompressed bytes, manifest/statistics, WAL during conversion, temporary merge generations, indexes, backups and headroom all count toward the storage model. EXP-002 measured 4.63–14.96× lower compressed block bytes/event than a direct-SQL row/JSONB baseline on its synthetic fixture, and showed 64 MiB / 256 MiB targets are reachable with calibrated fixed row groups (16,384/4,096 rows, not runtime-selected); fixed 65,536-row groups overshoot smaller targets at larger payloads. Block target size and row-group size remain calibration parameters under `EXP-004` (with whole-block retrieval evaluated by `EXP-003`), not final measured optima; production savings over heap/JSONB rows and WAL/TOAST/compaction costs remain unverified. Compaction needs headroom for at least the active rewrite; retention can later delete superseded blocks and expired partitions. Historical 1,124 B/event is a baseline hypothesis only and must be reproduced on representative payloads.

## Operational implications

Compaction runs as a bounded background role, with backlog, failed generation, checksum and disk-headroom metrics. Operators need alerts for default-partition occupancy, unsealed backlog, re-seal storms, manifest anomalies and long-running transactions that delay snapshot cleanup. Backup/PITR must include block rows and manifest together; restore drills (`EXP-008`) verify readers and lifecycle jobs resume safely. A disk-full condition fails compaction loudly and preserves the log rather than deleting sources; it never silently drops acknowledged events.

## Migration implications

The existing row store remains the canonical write path during migration. Introduce `EventStore`-style read/write traits with row-log and block-backed implementations; dual-read compares results without side effects. Backfill historical partitions into blocks with count/checksum verification, or expire old partitions only where policy allows (OQ-13). Late events in migrated windows follow the same generation rule. Do not delete legacy rows or drop partitions until block visibility, reconciliation and rollback are proven. The existing default partition and partition maintenance tick become explicit policy with monitoring (TD-06).

## Risks

- **R-01:** compression and decode benefits may not materialize; gate on `EXP-002`/`EXP-003`.
- **R-03:** compaction write/read amplification competes with ingest; bounded batches and role separation.
- **R-04:** manifest/cleanup crash-safety bug can lose or duplicate events; fault injection and checksums.
- **R-05:** repeated late events cause re-seal storms; debounce, rate limits and generation merging.
- **R-06:** block-aware erasure requires rewriting affected blocks; see ADR-018.
- **R-24:** EXP-008 measured a synthetic single-host backup/PITR baseline (provisional, 2026-12-31); restore of production blocks/manifests remains pending that drill after M02/M03.

## Reversal strategy

The hybrid is additive: keep log rows until the manifest visibility commit and reconciliation succeed, so a failed block rollout can leave sources intact and route reads back to the row log. `EventStore` hides representation choice behind a flag; blocks are immutable and can be deleted or rebuilt from canonical sources while those sources remain. Once sources are removed, rollback depends on backups or re-import; therefore removal is gated by a compatibility period and restore drill. A future column-chunk layout is a new block format version, not a rewrite of existing blocks.

## Remaining uncertainty / open questions

- **OQ-05 / OQ-06:** block size, row-group size, Zstd level, promoted properties and whole-block versus column-chunk storage.
- **OQ-13:** how much legacy historical data to backfill versus expire.
- **OQ-02:** default retention periods per data class.
- Hot-window duration, seal grace period and per-window late-event rate limits require workload data.
- Whether optional cold offload is ever on the roadmap (OQ-10).

## References

- [ARCHITECTURE.md](../ARCHITECTURE.md) §5, §14, §15
- [SYSTEM_INVARIANTS.md](../SYSTEM_INVARIANTS.md) INV-D1, INV-D2, INV-D3, INV-C1
- [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md) ADR-003
- [RISK_REGISTER.md](../RISK_REGISTER.md) R-01, R-03, R-04, R-05, R-06, R-24
- [OPEN_QUESTIONS.md](../OPEN_QUESTIONS.md) OQ-02, OQ-05, OQ-06, OQ-10, OQ-13
- Related ADRs: [ADR-002](ADR-002-canonical-event-model.md), [ADR-004](ADR-004-parquet-block-format-zstd.md), [ADR-018](ADR-018-storage-lifecycle-compaction-erasure.md)
- Specifications: `docs/engineering/specifications/storage-engine.md`, `specifications/storage-format.md`, `specifications/compaction.md`, `specifications/retention.md`
- Archived evidence: `docs/archive/engineering-research/plans/2026-12-30-postgres-capacity.md`
