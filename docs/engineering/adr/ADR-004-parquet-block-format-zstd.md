# ADR-004: Parquet block format with Zstandard compression

- **Decision ID / Title:** ADR-004 — Parquet block format (Zstd, dictionary/encodings, row-group statistics, promoted property columns)
- **Status:** Owner-approved 2026-12-31 (implementation contract); codec and size defaults remain calibrated by experiment (`EXP-002`, `EXP-003`, `EXP-004`)
- **Date:** 2026-12-31
- **Deciders:** Architecture research organization; project owner approval recorded 2026-12-31
- **Register entry:** [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md)

## Context

The repository has no Arrow, Parquet, DataFusion or DuckDB dependency in the workspace; analytics currently scan JSONB rows in PostgreSQL [V: `CURRENT_STATE.md` §6, `TECHNICAL_DEBT.md` TD-11]. ADR-003 introduces immutable columnar blocks stored in `events.event_blocks.data BYTEA` with a manifest. The block format now determines what can be pruned, decoded, compressed, evolved and verified over the life of retained events.

The format must serve two readers: the analytical engine (provisional DataFusion, ADR-008) and migration/export/erasure jobs. It must be versioned so defaults can change without corrupting old blocks, and it must not turn optional tooling into a mandatory service.

## Problem

Choose the physical columnar format for sealed event blocks, including compression, encodings, statistics, schema evolution and checksums, and decide whether blocks are stored as whole Parquet files in `BYTEA` or split into separate column chunks.

## Requirements / constraints

- **Mature, open columnar format** with Rust readers/writers and native integration with the analytical engine; no custom binary format unless Parquet fails.
- **Storage economics:** Zstandard compression, dictionary/appropriate encodings, row-group statistics and promoted property columns for registered event types/properties.
- **Selective reads:** projection and predicate pushdown at least at decode/row-group level; column-chunk storage is evaluated, not assumed.
- **PostgreSQL-only storage:** the encoded block bytes are stored in PostgreSQL `BYTEA`; no mandatory object store.
- **Versioning and integrity:** explicit block `format_version`, writer Arrow/Parquet schema, algorithm/codec metadata, checksums verified before commit and on read.
- **Deterministic logical preservation:** encoding is lossless for the canonical envelope and properties; unknown properties remain recoverable.
- **Calibration by experiment:** block size, row-group size, Zstd level and promoted-column defaults remain parameters until `EXP-002`/`EXP-003`/`EXP-004`.

## Alternatives

1. **Apache Parquet files with Zstd (selected).** Mature columnar format with row-group/column statistics, dictionary and multiple encodings, projection pushdown, broad independent readers and DataFusion support; Zstd gives a tunable compression/CPU trade-off.
2. **Arrow IPC file format.** Excellent in-memory/interprocess representation with zero-copy potential, but less mature as a long-term compressed archival format with rich row-group statistics and ecosystem durability; retained as the in-memory representation only.
3. **Custom binary block format.** Could minimize overhead for the exact event schema and Zstd framing, but requires owning format evolution, corruption handling, encodings, pruning, readers and tooling forever — rejected.
4. **ORC.** Mature columnar format with good compression and statistics, but weaker fit for the Rust/Arrow/DataFusion stack and existing ecosystem.
5. **Compressed JSON blobs / JSONB rows.** Trivial to write and read as whole objects, but no column projection, typed encodings or row-group statistics; analytical cost stays row-like.

## Research evidence

- Apache Parquet format specification (row groups, column chunks, pages, encodings, statistics, footer metadata): https://parquet.apache.org/docs/file-format/ and https://parquet.apache.org/docs/.
- Apache Arrow columnar format and IPC as in-memory/stream representation: https://arrow.apache.org/docs/format/Columnar.html.
- Zstandard RFC 8878: https://www.rfc-editor.org/rfc/rfc8878; Zstandard compression format and frame format documentation referenced there.
- Repository evidence: `CURRENT_STATE.md` §5–§6; `TECHNICAL_DEBT.md` TD-01, TD-11; `specifications/storage-format.md` (target).
- Workstream notes: `docs/engineering/research/storage-formats.md`, `docs/engineering/research/compression.md`, `docs/engineering/research/analytics-engines.md`.

## Experimental evidence

None executed in this research goal. Required experiments:

- **EXP-002:** compare row-log representation versus Parquet+Zstd on representative typical/verbose/sparse payload distributions at sizes from thousands to millions of rows; measure compressed bytes/event, WAL bytes and encode/decode/query latency, publishing fixtures and raw results.
- **EXP-003:** compare whole-block `BYTEA` retrieval plus column pruning at decode against separate column-chunk storage for narrow queries and erasure/compaction rewrites.
- **EXP-004:** calibrate block uncompressed size, row-group size, Zstd level, encoding choices and promoted-property defaults, including duplication overhead of keeping promoted columns alongside canonical JSON properties.

## Selected approach

Adopt **Parquet as the immutable block file format**, with Zstandard compression as the default codec and parameters calibrated by experiments.

- **Logical layout:** fixed envelope columns (event ID, occurrence/receipt timestamps, type, subject/customer key, source, schema/format versions, message ID, internal lineage) plus `properties` as canonical JSON bytes or a typed binary representation faithful to the canonical event model. Registered **promoted property columns** are extracted at seal time for explicitly configured event types/properties; arbitrary properties remain in the canonical JSON column and are preserved.
- **Row groups and encodings:** row groups sized provisionally in the tens of thousands of rows (65k–131k is a starting range, not a measured optimum), dictionary encoding for low-cardinality columns where Parquet supports it, appropriate numeric/byte-stream-split/delta encodings, and plain encoding as fallback. Row-group min/max and null statistics are written; page indexes are used where reader/library support is verified.
- **Compression:** Zstd default, compression level and dictionary strategy chosen per column class by `EXP-004`; codec and level are recorded in block metadata. A block is never decoded without checking codec/layout compatibility.
- **Block sizing:** target uncompressed block size provisionally 64–256 MB, calibrated by `EXP-004` against pruning efficiency, rewrite cost (compaction/erasure) and WAL budget.
- **Schema evolution:** every block records writer schema (Arrow schema/Parquet metadata) and `format_version`; readers support all prior format versions and read unknown columns where present; promoted-property definitions are versioned and additive. Removing/reinterpreting a field requires a new schema version and lifecycle re-encode.
- **Integrity:** the block store computes a cryptographic checksum (for example SHA-256) over the encoded block bytes and stores it in block metadata; the checksum is verified before manifest visibility and on every read (or covered by a verified cache with explicit invalidation). Parquet-internal page checksums are optional defence-in-depth, not the sole integrity record.
- **Storage form:** store one Parquet file per block in `BYTEA`. Readers fetch the whole block row from PostgreSQL and decode only needed columns, pruning row groups via metadata. Split column-chunk storage remains an evaluated extension (new `format_version`/layout) only if `EXP-003` shows the transfer/decode overhead outweighs the complexity. Arrow IPC is used in memory and for streaming between operators, never as the durable block format.

## Rejected approaches and why

- **Arrow IPC as durable format:** optimized for in-memory/streaming interchange, not archival compression, row-group statistics and broad archival readability; keeping it in-memory avoids duplicating format ownership.
- **Custom binary format:** maintenance, schema evolution, reader ecosystem and corruption-handling risk are disproportionate; Parquet already provides the needed primitives.
- **ORC / compressed JSON / JSONB blocks:** weaker integration with DataFusion/Arrow or no columnar pruning and statistics; would shift cost into every query.
- **Compressing an entire JSONB row as a single blob:** simple but defeats projection, statistics and promoted-column scans.
- **Making column-chunk splitting the initial design:** adds manifest/fetch complexity before `EXP-003` demonstrates a real win.

## Correctness implications

Parquet encodings and Zstd are lossless; tests compare the full logical event multiset before and after encode/decode, including Unicode, numbers, nulls, nested properties and unknown fields. Checksums detect corruption; unsupported format/codec versions fail loudly rather than yielding partial results. Timestamp units, decimal/precision and UTF-8 rules are pinned by the writer schema. Promoted columns must be derived deterministically from canonical properties and must not silently diverge; reconciliation compares promoted values against decoded JSON during validation and rebuild. Schema evolution tests read blocks written by every supported format version.

## Performance implications

Column projection and row-group predicate pruning avoid decoding irrelevant data; promoted columns accelerate common filters and aggregations but increase writer complexity and block size. Zstd shifts CPU cost to encode/decode for smaller storage and I/O; level is chosen per hardware/latency gate, not assumed. Whole-block retrieval adds network/PostgreSQL TOAST copy cost for narrow queries (`EXP-003`); cache and decode parallelism mitigate. Parquet readers can stream batches into Arrow operators, supporting DataFusion memory bounds and cancellation (ADR-008). Encoding at seal time moves CPU away from ingest.

## Storage implications

Expected savings over heap/JSONB rows are a hypothesis (`EXP-002`). Block bytes are compressed, but PostgreSQL TOAST may add its own compression attempt unless disabled for block columns; that interaction must be measured and configured deliberately. Promoted columns duplicate values already present in canonical properties unless the layout omits them, which risks losslessness; the duplication cost is part of `EXP-004`. Row-group/page metadata, block statistics, checksums, manifests and compaction generations add overhead. Superseded blocks remain until readers drain and retention/deletion completes (ADR-018).

## Operational implications

The block store exposes format/version metrics and validates blocks on read. A checksum or decode failure is an explicit error (INV-R4), with quarantine/alerting and rebuild from log or backups where available. Writers and readers are upgraded with rolling compatibility: new writers may emit a new format version only after all readers support it or an adapter exists. Operators need disk-headroom alerts because Parquet rewrite/merge temporarily doubles affected bytes.

## Migration implications

Legacy JSONB rows are encoded into initial Parquet blocks by backfill or window sealing; the writer maps fields through the canonical event model adapter and preserves unknown properties. Existing blocks are never rewritten in place for a format change: a lifecycle job writes a new generation and supersedes the old one. `EXP-002`/`EXP-003`/`EXP-004` results choose defaults before mass backfill; until then defaults are provisional and can change because `format_version` is explicit. Downstream readers (analytics, export, erasure) share one format crate, avoiding per-consumer decoders.

## Risks

- **R-01:** compression savings or decode speed may disappoint; gate defaults on `EXP-002`/`EXP-003`.
- **R-02:** engine integration assumptions (DataFusion reading Parquet from PostgreSQL) depend on `EXP-001`; keep format accessible to multiple readers.
- **R-06:** erasure must decode, filter and re-encode blocks; promoted columns and canonical JSON must both exclude the subject.
- **R-24:** backup/restore of block bytes must be drilled (`EXP-008`).
- **R-19:** synthetic payload distributions may not represent customer data; publish fixtures and limitations.

## Reversal strategy

`format_version` and reader/writer traits isolate the encoding. Blocks are immutable, so a defective default is replaced by writing new generations with a corrected version; old blocks remain readable until retired. If whole-block storage proves too slow, a versioned column-chunk layout can be added behind the same manifest/reader interface. Because canonical events and the hot log remain the source of truth until compaction cleanup, blocks can be dropped and regenerated during the compatibility window. Arrow IPC remains an in-memory implementation detail with no durable migration burden.

## Remaining uncertainty / open questions

- **OQ-05:** final block size, row-group size, Zstd level and promoted-property defaults (`EXP-002`/`EXP-004`).
- **OQ-06:** whether separate column chunks justify their complexity (`EXP-003`).
- PostgreSQL TOAST interaction with already-compressed Parquet `BYTEA` needs measurement.
- Exact checksum algorithm/coverage and cache verification policy.
- Which Parquet features (page index, bloom filters, encryption) are supported consistently across chosen Rust libraries.

## References

- [ARCHITECTURE.md](../ARCHITECTURE.md) §5, §9, §14
- [SYSTEM_INVARIANTS.md](../SYSTEM_INVARIANTS.md) INV-D2, INV-D3, INV-R4
- [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md) ADR-004
- [RISK_REGISTER.md](../RISK_REGISTER.md) R-01, R-02, R-06, R-19, R-24
- [OPEN_QUESTIONS.md](../OPEN_QUESTIONS.md) OQ-05, OQ-06
- Related ADRs: [ADR-003](ADR-003-hybrid-log-and-columnar-blocks.md), [ADR-008](ADR-008-analytics-engine-datafusion.md), [ADR-018](ADR-018-storage-lifecycle-compaction-erasure.md)
- Specifications: `docs/engineering/specifications/storage-format.md`, `specifications/storage-engine.md`, `specifications/compaction.md`
- Experiment records: `docs/engineering/benchmarks/experimental-results.md` (EXP-002, EXP-003, EXP-004; results pending)
- Archived evidence: `docs/archive/engineering-research/plans/2026-12-30-postgres-capacity.md`
