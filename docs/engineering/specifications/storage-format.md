# Storage format specification

Status: **Recommended**; block layout defaults are **experiment-calibrated** (ADR-004,
`EXP-002`/`EXP-003`/`EXP-004`). Defines the immutable Parquet block encoding stored in
PostgreSQL `BYTEA`, checksums/statistics, promoted property columns, reader schema evolution
and on-disk/row-log byte layout.

Related: [ARCHITECTURE.md](../ARCHITECTURE.md) §5, [ADR-003](../adr/ADR-003-hybrid-log-and-columnar-blocks.md),
[ADR-004](../adr/ADR-004-parquet-block-format-zstd.md), [event-model.md](event-model.md),
[storage-engine.md](storage-engine.md), [compaction.md](compaction.md),
[retention.md](retention.md), [research/storage-formats.md](../research/storage-formats.md),
[research/compression.md](../research/compression.md), tasks `FMT-002`, `FMT-004`, `EXP-002`.

Evidence labels: **[V]** verified in repo, **[H]** historical measurement, **[C]**
calculated, **[M]** modelled, **[A]** assumption, **[U]** unresolved.

## 1. Responsibilities

- Encode canonical events ([event-model.md](event-model.md)) from the row log into immutable
  Parquet blocks; decode blocks for hybrid readers, analytics, search builders and erasure
  rewrites.
- Own block-internal row-group layout, column types, promoted-property extraction, stats
  and checksums. **Not** the PostgreSQL table/manifest/compaction scheduling (see
  [storage-engine.md](storage-engine.md), [compaction.md](compaction.md)).

Current state: no columnar/Parquet format exists; events are heap rows with JSONB [V].

## 2. Format choice

- **Apache Parquet** with Apache Arrow as in-memory representation (Arrow IPC is not a
  durable format; custom binary format rejected — ADR-004).
- Codec: **Zstandard** default (level calibrated by `EXP-002`; dictionary encoding for
  repeated strings/types); Parquet encodings (dictionary, RLE, delta where sensible).
- libs: `arrow-rs` (`parquet`, `arrow-schema`, `arrow-array`) with checksum feature; the
  Arrow/Parquet stack is Rust, while Zstd pulls `zstd`/`zstd-safe`/`zstd-sys` (bundled C
  library built through `cc`; native C toolchain required, accepted FMT-002 dependency-policy
  exception). License Apache-2.0/MIT/BSD.

### 2.1 Block envelope columns

| Column | Arrow type | Source | Notes |
| --- | --- | --- | --- |
| `event_id` | `FixedSizeBinary(16)` (UUIDv7) | envelope | sort key within block |
| `occurred_at` | `Timestamp(Microsecond, UTC)` | envelope | window key, stats |
| `received_at` | `Timestamp(Microsecond, UTC)` | envelope | stats |
| `event_type` | `Dictionary(UInt16, Utf8)` | envelope | dictionary-encoded |
| `schema_version` | `UInt16` | envelope | |
| `format_version` | `UInt16` | envelope | writer format version |
| `customer_id` | `Utf8` nullable | subject | canonical internal id (domain `CustomerId` UTF-8 string, 1–128 chars; lossless) |
| `external_id` | `Utf8` nullable | subject | optional, non-indexed by default |
| `anonymous_id` | `Utf8` nullable | subject | optional |
| `message_id` | `Utf8` nullable | envelope | dedupe provenance |
| `source` | `Dictionary(UInt8, Utf8)` | envelope | closed enum |
| `ingest_seq` | `UInt64` nullable | server | lineage/order |
| `properties` | `Utf8` / `LargeUtf8` | canonical JSON bytes | exact canonical JSON; never re-canonicalized |
| `promoted_*` | typed columns | extracted | additive per registered property |

- Fixed columns first, promoted columns in registration order, raw `properties` last (or as
  configured) so column pruning of narrow queries does not fetch raw JSON.
- Nullable semantics preserved: absent vs explicit null distinguishability is **not**
  guaranteed in projections unless schema declares it; raw `properties` preserves original.

### 2.2 Promoted property columns (FMT-004)

- Declarative registry (`events.promoted_properties`): `event_type` (or `*`), property path,
  Arrow type (`Utf8`, `Int64`, `Float64`, `Bool`, `Timestamp`), extraction rules.
- At seal time, values are extracted from canonical JSON; missing/wrong type → null (with a
  per-block count metric; no coercion that corrupts types). Extraction is versioned and
  recorded in block metadata (`promoted_schema_version`).
- Readers resolve columns by registry name + block metadata; blocks without a promoted
  column read null. New promoted columns require a new block generation/backfill (re-seal),
  never in-place edit.
- Indexing/promotion is opt-in per property (OQ-07); promoting all properties is rejected
  (ADR-023).

## 3. Row groups and block sizing

| Parameter | Default (provisional) | Calibration gate |
| --- | --- | --- |
| Rows per row group | 65,536–131,072 | `EXP-002` |
| Target uncompressed block | 64–256 MB (bounded by `BYTEA`/memory limits) | `EXP-002`, `EXP-003` |
| Zstd level | 3 (candidates 1/3/6/9) | `EXP-002` |
| Dictionary page limit | 1 MB | `EXP-002` |
| Stats | min/max/null_count per column, per row group + block | standard Parquet |

Hard upper bound for a single block value (`BYTEA`): **256 MB compressed** (configurable
lower); seals emit multiple blocks when a window exceeds the bound. Small windows must not
emit tiny blocks: seal threshold minimum rows/bytes merges into the next window or level
(`compaction.md`); a block with `< min_rows` (default 1,000) is deferred unless retention/
erasure forces a seal.

Whole-block vs column-chunk retrieval is **provisional** (OQ-06, `EXP-003`): EXP-003's
quiet-host run (2026-12-31, `20261231T192823Z`, §4 satisfied) met the pre-registered rule for
per-column chunks (narrow p50 2.35–5.65× lower, transfer 15.76–25.90× less; wide ~17–18%
slower, storage +0.55%, 64 vs 4 rows), but this remains a recommendation pending owner OQ-06
approval; EXP-004 measured whole-block WAL/compaction headroom (2× sufficient, 1.3×
insufficient) while chunk-layout WAL remains unmeasured, and no production layout/version
change is made here. Default stores one Parquet file per block in `BYTEA` and relies on column pruning during
decode; the `BlockPayload` abstraction allows future column-chunk rows without changing
readers.

## 4. Block metadata and checksums

Stored alongside bytes in `events.event_blocks` ([storage-engine.md](storage-engine.md)):

- `block_id` UUIDv7, `format_version` (1), `writer_version` (semver), `schema_fingerprint`
  (SHA-256 of Arrow schema), `promoted_schema_version`, `codec`, `level`,
  `window_start`/`window_end`, `row_count`, `uncompressed_bytes`, `compressed_bytes`,
  `checksum_sha256` over compressed bytes, `stats` JSONB (block min/max/null + row-group
  stats summary), `generation`, `superseded_by`, `created_at`.
- **Checksum verification mandatory on read before decode/use**; mismatch is a loud
  `BlockCorrupt` error, block quarantined, never partially used (INV-D2/R4).
- Parquet footer metadata contains the Arrow schema and writer version; `parquet` 60.3.0's
  writer cannot emit per-page CRC checksums (the reader `crc` feature verifies CRCs when
  present), so whole-block SHA-256 is authoritative. `BlockCodec::verify(bytes, expected)`
  checks the external SHA-256; callers (manifest/storage layer) MUST invoke `verify` before
  `read`/decode and treat `ChecksumMismatch` as `BlockCorrupt`.

## 5. Reader schema evolution

1. Reader resolves visible blocks from the manifest snapshot ([storage-engine.md](storage-engine.md) §4).
2. For each block, block `format_version` selects decoder; unknown/future version → loud
   error, no partial decode.
3. Projection maps requested columns to available columns; missing promoted columns → null;
   unknown properties accessible from raw `properties`.
4. Type mismatches in promoted columns across generations are resolved per the promotion
   registry version (type changes create a new promoted column name/version, never reinterpret
   bytes).
5. Blocks are decoded streaming by row group (`RecordBatch` streams) with bounded memory;
   `limit`/predicate pushdown applied at row-group level using stats. Cancellation checked
   between batches.

## 6. Encoding/decoding interfaces (sketch)

```rust
pub struct BlockWriteOptions { pub row_group_rows: usize, pub zstd_level: i32, pub max_block_bytes: usize, pub promoted: PromotedSchema }
pub struct BlockWriteResult { pub bytes: Vec<u8>, pub row_count: u64, pub uncompressed_bytes: u64, pub stats: BlockStats, pub checksum: [u8;32], pub schema_fingerprint: [u8;32] }
pub trait BlockCodec {
    fn write(&self, events: impl Iterator<Item = Result<EventEnvelope, CodecError>>, opts: &BlockWriteOptions) -> Result<BlockWriteResult, CodecError>;
    fn read(&self, bytes: &[u8], projection: &ColumnProjection, predicate: Option<&BlockPredicate>) -> Result<BlockStream, CodecError>;
    fn verify(&self, bytes: &[u8], expected_checksum: &[u8;32]) -> Result<(), CodecError>;
}
```

Writer sorts rows deterministically (by `occurred_at`, `event_id`) so identical inputs
produce identical bytes (test property); `event_id` duplicates within a window are rejected
by the sealer (INV-D3).

## 7. Correctness invariants

- **INV-D2:** block bytes are written and checksum-verified before manifest visibility; a
  crash leaves old or new complete state only.
- **INV-D3:** round-trip of a block preserves every logical event exactly (event_id,
  occurred_at, type, subject, properties bytes, message_id, source, schema/format version);
  compaction merges exactly (no dup/loss).
- **Determinism:** stable ordering and Parquet writer settings; identical logical inputs →
  identical checksum (required for reconciliation tests).
- **INV-R1:** decoding is bounded: row-group streaming, byte/row caps, cancellation.

## 8. Resource constraints

- Seal writes blocks in bounded chunks; peak memory bounded by row-group buffer × concurrency
  (configured; no unbounded collect of a window).
- Decompression/decoding limits: max uncompressed block size (configurable, default 1 GB
  guard), max row group; malformed metadata rejected before allocation where possible.
- Compaction CPU bounded per role ([resource-management.md](resource-management.md)).

## 9. Error handling

`CodecError` variants: `ChecksumMismatch`, `UnsupportedFormatVersion`, `InvalidSchema`,
`CorruptMetadata`, `PromotedExtractionFailed` (per-row null + metric, block-level fatal only
if structural), `MemoryLimitExceeded`, `Cancelled`. Errors carry block_id/row-group index,
never event property content. Corruption never silently skipped.

## 10. Security

- Block bytes contain non-PII event properties per policy; encryption at rest is the
  database/storage layer's responsibility; optional per-block encryption is out of scope
  (would need key rotation design; not required by current PII model).
- Erasure rewrites affected blocks (no in-place byte edits); old generations excluded from
  reads and destroyed per [customer-erasure.md](customer-erasure.md).
- Decoder treats block content as untrusted input: bounds-check schemas, no arbitrary
  allocation from metadata lengths.

## 11. Migration requirements

- No existing blocks; `FMT-002` establishes v1. Future format versions are additive with
  reader compatibility matrix; re-encode migration is a new block generation via compaction.
- Row-log → block migration (`STO-005`) uses the same encoder; reconciliation verifies
  row_count/checksum/logical multiset before deleting source rows.

## 12. Observability

Metrics: blocks written/read, compression ratio (uncompressed/compressed), row-group count,
decode time, bytes fetched, checksum failures, promoted null/invalid counts, memory pool
usage. Trace attributes: block_id, row groups pruned, bytes read (used by tests to assert
pushdown).

## 13. Test requirements

- Unit: round-trip for all Arrow types and null cases, canonical properties byte preservation,
  checksum verify/mismatch, unknown format version error, bounds/depth, malformed bytes.
- Property-based: random event sets → block → read == original multiset; deterministic bytes
  for sorted re-encode; compaction merge equality.
- Integration: PG `BYTEA` write/read sizes; streaming decode with limit; projection pruning
  asserted via metrics.
- Benchmark protocols: `EXP-002` (format/codec/size matrix), `EXP-003` (whole block vs column
  chunks), `EXP-004` (row vs block WAL/storage amplification) — no fabricated results.

## 14. Acceptance criteria

- Parquet block writer/reader with SHA-256 checksum, statistics, deterministic output,
  streaming bounded decode (`FMT-002`).
- Promoted property columns and reader schema evolution preserving raw properties (`FMT-004`).
- No checksum/schema failure silently ignored; tests above pass.

## 15. Open questions / dependencies

- OQ-05 block/codec parameters (`EXP-002`/`EXP-004`); OQ-06 column chunks (`EXP-003`);
  OQ-07 promoted/indexed fields. Defaults above are provisional until experiments report.
