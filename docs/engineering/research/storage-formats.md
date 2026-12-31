# Storage formats for event history

Research date: 2026-12-31. Scope: canonical event representation, immutable columnar blocks,
Parquet/Arrow encodings, metadata/statistics, schema evolution, compaction and crash safety.
This goal **did not run new measurements**; sizes and ratios are labelled **Modelled** or
**Calculated** and are flagged for calibration by `EXP-002`, `EXP-003`, `EXP-004`.

Evidence labels: **Verified** (repo), **Measured (historical)** (archived, not re-run),
**Calculated**, **Modelled**, **Assumption**, **Unresolved**.

Primary sources: [Parquet file format](https://parquet.apache.org/docs/file-format/),
[Parquet encodings](https://parquet.apache.org/docs/file-format/data-pages/encodings/),
[Parquet configurations](https://parquet.apache.org/docs/file-format/configurations/),
[Apache Arrow columnar format](https://arrow.apache.org/docs/format/Columnar.html),
[DataFusion user guide](https://datafusion.apache.org/user-guide/),
[ClickHouse MergeTree](https://clickhouse.com/docs/en/engines/table-engines/mergetree-family/mergetree),
[Lucene](https://lucene.apache.org/core/),
[Quickwit architecture](https://quickwit.io/docs/overview/architecture),
[DuckDB documentation](https://duckdb.org/docs/stable/),
[SQLite WAL](https://www.sqlite.org/wal.html),
[PostgreSQL TOAST](https://www.postgresql.org/docs/18/storage-toast.html).

## 1. Repository starting point

- Events are stored only as partitioned heap rows with `properties jsonb` (≤32 KB),
  two secondary B-trees and a `content_hash` v1 (SHA-256, 32 bytes) on `events.ingest_dedupe`
  (**Verified**).
- There is no columnar format, schema-versioned block, compaction pipeline or manifest in
  the workspace (**Verified**). `events.event_schemas` is a JSON-Schema registry for
  permissive/strict validation, not an on-disk format version.
- The target architecture (ADR-002/003/004/018) defines: canonical logical envelope v1;
  durable append log; immutable Parquet blocks in `events.event_blocks.data BYTEA`;
  `events.block_manifest` state machine; late-event re-seal; rebuildable derived
  representations.

## 2. Canonical event representation

The canonical model is the logical envelope from `ARCHITECTURE.md` §4:
`event_id` (UUIDv7), `occurred_at`, `received_at`, `event_type`, `subject` (canonical
customer id + external/anonymous refs), `message_id`, `schema_version`, `properties`
(bounded canonical JSON, non-PII by policy), `source`, `ingest_seq` (internal ordering).

- **Canonical JSON:** deterministic serialization (sorted object keys, UTF-8, RFC 8259
  number handling) makes content hashing and cross-version encoding stable. It is the
  contract for dedupe `content_hash` and for block `properties` bytes. Do not depend on
  PostgreSQL `jsonb` text formatting as the canonical byte form; `jsonb` normalizes key
  order and numbers.
- **Physical columns in a block (recommended):** fixed envelope columns
  (`event_id`, `occurred_at`, `received_at`, `event_type`, `customer_id`, `message_id`,
  `anonymous_id`, `source`, `schema_version`, `ingest_seq`) as typed Arrow columns,
  `properties` as canonical JSON UTF-8 bytes, and nullable **promoted property columns**
  extracted at seal time for registered event types/properties. The logical model remains
  JSON; promoted columns are an additive physical projection (ADR-004).
- **Schema evolution:** envelope `format_version` plus event `schema_version`. Blocks carry
  the writer schema (Arrow schema and Parquet file metadata). Readers must read every prior
  format version; unknown properties stay inside the `properties` column and are preserved
  losslessly. New promoted columns are additive and nullable; adding a promoted column does
  not change the canonical event. `schema_version` is per event type; `format_version` is the
  block/writer format version.
- **Unknown properties:** never drop them at seal time. If a later query needs a property
  that was not promoted, it can be read from the JSON column (with JSON parsing cost) or
  back-filled by a new projection/rebuild — not by mutating existing blocks.

## 3. Immutable blocks and Parquet mechanics

Parquet is a columnar file with: a magic header/footer, row groups, each column chunk split
into pages, and a footer with schema, row-group/column-chunk metadata and statistics
([format](https://parquet.apache.org/docs/file-format/)). DataFusion, DuckDB, Polars,
arrow-rs and most analytical engines read it natively; this is the main reason ADR-004
rejects a custom binary format.

- **Row groups:** horizontal slices of rows; columns are stored per row group as column
  chunks. Large row groups compress better; small row groups allow finer min/max skipping
  and lower decode granularity. Parquet guidance is that row-group sizing trades off
  compression, memory and parallelism ([configurations](https://parquet.apache.org/docs/file-format/configurations/)).
  The architecture's provisional target is **row groups of ~65k–131k rows** and **64–256 MB
  uncompressed blocks**; a 64 MB block at ~512–640 logical bytes/event holds roughly
  100k–130k events (**Calculated**, one row group), a 256 MB block ~400k–500k events
  (**Calculated**). Calibrate in `EXP-004`.
- **Pages:** a column chunk is a sequence of data pages plus dictionary pages; page-level
  column/offset indexes and optional bloom filters allow finer skipping where the writer
  enables them. Page size, dictionary page fallback and encoding choice are writer settings
  ([configurations](https://parquet.apache.org/docs/file-format/configurations/)).
- **Statistics / zone maps:** Parquet stores per-column-chunk min/max (and null counts)
  in metadata; the footer may include column indexes/offset indexes. Predicate pushdown in
  DataFusion/DuckDB uses these statistics to skip row groups before decoding. Statistics are
  only useful for columns that are sorted/clustered or whose predicates match common
  ranges; on unsorted high-cardinality strings they mostly do not prune.
- **Bloom filters:** optional per-column-chunk membership filters for equality predicates on
  high-cardinality columns; cost extra bytes and only help point/equality filters, not
  ranges. Do not enable by default; measure value for promoted columns if equality filters
  are frequent.
- **Encodings:** see `compression.md`. For event data: `RLE_DICTIONARY` for low-cardinality
  `event_type`, `source`, `schema_version`; `DELTA_BINARY_PACKED` for monotonic timestamps
  and `ingest_seq`; `DELTA_BYTE_ARRAY` for sorted/repeated strings; `BYTE_STREAM_SPLIT` for
  floating-point measures; `PLAIN` for opaque `properties` bytes. Dictionary encoding is
  chosen per column chunk and falls back when the dictionary grows too large
  ([encodings](https://parquet.apache.org/docs/file-format/data-pages/encodings/)).
- **Checksums:** store a block-level checksum (e.g., SHA-256, 32 bytes) in
  `events.event_blocks`/manifest and verify before publish and on read; optionally enable
  Parquet page CRCs ([format](https://parquet.apache.org/docs/file-format/)). A corrupted or
  truncated `BYTEA` must fail closed (block marked bad, not silently skipped) and be
  rebuildable from the canonical log until the log is retired.
- **Sorting inside a block:** seal-time sorting by `(occurred_at, event_id)` (or
  `(event_type, occurred_at)`) improves min/max skipping and compression. Code that reads
  blocks must not rely on physical row order; `occurred_at`/`event_id` columns carry order.

## 4. Arrow IPC on disk versus Parquet

Arrow IPC serializes Arrow record batches (with schema and dictionary batches) for
zero-copy in-memory exchange and streaming ([Arrow columnar](https://arrow.apache.org/docs/format/Columnar.html)).
It is excellent as the **in-memory and IPC transport** representation that DataFusion
operates on, but weaker as the long-term block format:

- no standard row-group-level min/max statistics to drive skipping (metadata exists but is
  not the mature Parquet statistics ecosystem);
- fewer built-in column encodings/compression policies tuned for storage;
- schema evolution and footer metadata are less standardized for long-term archival than
  Parquet;
- zero-copy reads require trusted memory layouts and are less useful when bytes come from
  PostgreSQL `BYTEA` over a SQL connection.

Use Arrow IPC for in-process batches, temporary spill or exchange with other engines; use
Parquet for durable blocks. This matches ADR-004 ("Arrow IPC used in-memory only").

## 5. Manifest, compaction, retention, erasure and crash recovery

The manifest (`events.block_manifest`, design in ADR-003/018) is the source of truth for
which blocks and log rows are visible.

- **Block state machine:** `building → ready → retiring → deleted`, with `superseded_by`
  for re-sealed generations. Visible block set is resolved from a single PostgreSQL
  snapshot. A reader unions visible blocks with log rows not covered by a sealed window's
  manifest cutoff (`compacted_seq ≤ manifest_cutoff` rows in sealed windows are not
  re-read, per `ARCHITECTURE.md` §5).
- **Crash-safe publish:** (1) write compressed block bytes and a `building` row with
  checksum, row count, window, schema/format version and stats; (2) verify checksum and
  Parquet footer; (3) in one transaction flip the block to `ready` and advance the manifest
  pointer/cutoff; (4) asynchronously delete superseded log rows/old blocks in bounded
  batches; (5) garbage-collect orphaned `building` rows older than a safety window. A crash
  at any step leaves either an invisible orphan (deleted later) or a visible verified block;
  never a visible partial block. A failed publish is retried idempotently by block
  identity/window.
- **Compaction:** time-window seal (hourly/daily) creates blocks from closed log windows;
  size-tiered/leveled merges combine small blocks into larger blocks within/across time
  windows (ADR-018). Each merge writes a new generation and supersedes inputs; compaction
  needs headroom for transient double storage and adds WAL (block write + manifest + source
  deletes). Do not merge hot/active windows that are still receiving events.
- **Late events:** an event whose `occurred_at` falls in an already sealed window is not
  inserted into a block in place. It is written to the log; the window is re-sealed into a
  **new generation** (existing block(s) + late rows) and the old generation is marked
  `superseded_by` the new block. Readers never see both generations (manifest snapshot
  selects one). This bounds rewrite cost to the affected window; repeated late events can
  trigger repeated re-seals, so compaction policy needs a minimum re-seal interval or
  merge-on-read fallback (unresolved; `specifications/compaction.md`).
- **Retention:** drop expired log partitions wholesale; delete blocks past retention per
  event type/workspace; never delete a block still referenced by an active generation.
  Retention is deletion, not compression.
- **Customer erasure:** rewrite every block generation containing the subject into new
  generations excluding/masking that subject's rows, swap manifest pointers, invalidate
  local caches and search segments, destroy vault keys, and record completion evidence.
  Rewrites are resumable/idempotent and can be expensive for old blocks; erasure is not
  satisfied by lossy compression or tombstones alone when payload bytes remain recoverable.
- **Optional cold tier:** move old `ready` block bytes to object storage and keep manifest
  pointers in PostgreSQL; retrieval must verify checksum and may be slow. Never mandatory
  (ADR-015/023).

## 6. Immediate columnar persistence versus log + columnar conversion

| Criterion | Immediate columnar persistence (write directly to blocks) | Durable log + sealed columnar blocks (recommended) |
| --- | --- | --- |
| Write latency / ack | Tiny row groups or per-event files; poor compression; heavy metadata; must still commit somewhere durable | One committed PostgreSQL row per event; ack at commit; blocks built asynchronously |
| Small-write compression | Poor: compression window and dictionaries have few rows; frequent rewrite/merge | Good: sealed windows batch 65k–131k+ rows per row group |
| Point reads / recent events | Needs separate index or row store; block lookup expensive | Hot log has B-trees for recent user/type lookups |
| Dedupe and identity | Dedupe still needs a transactional index; blocks are immutable | Dedupe and identity commit with the log row in one transaction |
| Analytical freshness | Fresh immediately | Lag until window seal/compaction (bounded; readable from log for recent windows) |
| Read amplification | Whole block or column chunks; repeated re-seal on update | Hot log for recent narrow reads; column pruning for history |
| Compaction cost | Continuous small merges; write amplification high at high ingest | Periodic window merges; bounded and schedulable |
| Recovery | Must repair partially written blocks and metadata atomically | PostgreSQL WAL is the crash boundary; manifest handshake for blocks |
| Operational complexity | Engine-specific write path and metadata system | PostgreSQL + embedded Parquet writer/reader; one durable substrate |

Immediate columnar persistence is appropriate for a dedicated analytical store with its own
durability model (ClickHouse/Lucene/Quickwit style), not for a platform whose only mandatory
durable dependency is PostgreSQL. It also fails the hot point-read/dedupe requirement without
a second copy of the data.

## 7. Complete Parquet blocks versus independently retrievable column chunks

Both store Parquet-compatible bytes in PostgreSQL `BYTEA`. The difference is the unit of
storage and retrieval:

- **Complete block (recommended baseline):** one `BYTEA` per Parquet file, one manifest row,
  atomic single-value read. A query still pays PostgreSQL detoast/transfer of the whole block
  (e.g., 64–256 MB) even if it needs two columns; the Parquet decoder then projects columns
  and skips row groups using stats. Simple, robust, fewer WAL records and manifest rows.
- **Separate column chunks:** one `BYTEA` per column (or column-chunk group) per block; a
  query fetches only needed column bytes, reducing transfer and detoast cost for narrow
  scans. Costs: many more rows/pointers per block, more WAL records and metadata, worse
  compression for small chunks (dictionary/compression window per chunk), and multi-row
  atomic publish (must publish all chunks as one generation; partial visibility is a bug).
  Column-level stats still needed. Only justified if `EXP-003` shows whole-block transfer
  dominates narrow-query latency at realistic block sizes. Default is whole block with
  column pruning in the decoder (OQ-06).

## 8. Foundation-first lessons from mature systems

The recommended hybrid follows patterns that have survived at scale, without importing
their operational dependencies:

- **ClickHouse MergeTree:** immutable sorted data parts, background merges, sparse primary
  index and skip indexes; columns stored per part and compressed with codecs
  ([MergeTree](https://clickhouse.com/docs/en/engines/table-engines/mergetree-family/mergetree)).
  Lesson: batch sealed data into immutable parts and merge in the background; do not
  mutate parts in place.
- **Lucene:** immutable segments with a merge policy; deleted documents are tombstoned until
  merge ([Lucene](https://lucene.apache.org/core/)). Lesson: immutable generations +
  compaction are the norm for analytical/search data; readers pin a generation snapshot.
- **Quickwit:** immutable Tantivy splits stored in object storage, a metastore tracking
  splits and a merge pipeline ([Quickwit architecture](https://quickwit.io/docs/overview/architecture)).
  Lesson: the manifest/metastore is the consistency point; data files are immutable and
  rebuildable.
- **DuckDB:** single-file columnar database with row groups, compressed column segments and
  vectorized scans ([DuckDB](https://duckdb.org/docs/stable/)). Lesson: row-group columnar
  layout plus stats gives strong scans with an embedded engine and no server.
- **SQLite WAL:** durable frame log plus checkpointing into the main file; readers see a
  consistent snapshot ([SQLite WAL](https://www.sqlite.org/wal.html)). Lesson: a durable log
  plus periodic conversion to a compact form is a proven embedded architecture; PostgreSQL
  WAL and the block manifest play the same roles here.

## 9. Format versioning, compatibility and tests

- `format_version` identifies the block writer format; `schema_version` identifies the
  event-type schema. Readers support all prior format versions; writers never rewrite old
  blocks merely to upgrade format. Format changes are additive or require a new column
  layout with a reader adapter.
- Block metadata includes row count, uncompressed/compressed bytes, codec, checksum,
  window start/end, level, schema/format version, promoted-column list and stats. Manifest
  rows record the generation chain (`superseded_by`).
- Tests must cover: round-trip canonical event equality (including unknown JSON properties
  and unicode numbers), reading every historical format version, corrupted block detection,
  crash-injection between block write and manifest commit, late-event re-seal visibility
  (no duplicate/missing rows when unioning log and blocks), erasure rewrite, compaction
  idempotency and retention deletion of referenced blocks.

## Recommendation / unresolved questions

1. Adopt the **hybrid**: committed partitioned row log as the durable hot representation and
   acknowledgement boundary, plus **immutable Parquet blocks in `BYTEA`** with Zstd,
   row-group min/max statistics, promoted property columns, block checksums and a
   crash-safe manifest. Arrow IPC stays in-memory only. Custom binary segments are rejected
   (ADR-003/004; `specifications/storage-format.md`, `storage-engine.md`).
2. Default to **complete Parquet blocks** with decoder column pruning; evaluate separate
   column chunks only if `EXP-003` shows a material narrow-query win. Calibrate compression
   ratio/codec, block size and row-group size/promoted defaults in `EXP-002` and `EXP-004`.
3. Implement late-event window re-seal as a new immutable generation; never mutate published
   blocks. Bound re-seal frequency and test duplicate/missing-row invariants at the
   log/block union boundary.
4. **Unresolved:** re-seal throttling policy; whether Parquet page indexes/bloom filters earn
   their bytes for promoted columns; actual bytes/event and query latency of whole blocks vs
   column chunks; cold-tier cutover threshold; exact schema-evolution compatibility matrix
   for `format_version` upgrades.
