# Compression, encodings and codec policy

Research date: 2026-12-31. Scope: compression codecs and Parquet encodings for event blocks,
trade-offs against CPU, block size and pruning, and safety limits. **No new measurements were
run in this goal.** Every ratio, CPU cost and block-size trade-off below is a **Modelled
hypothesis** to be calibrated by `EXP-002`/`EXP-004`; none is a guarantee.

Evidence labels: **Verified**, **Measured (historical)**, **Calculated**, **Modelled**,
**Assumption**, **Unresolved**.

Primary sources: [RFC 8878 — Zstandard](https://www.rfc-editor.org/rfc/rfc8878.html),
[Zstandard repository](https://github.com/facebook/zstd) (levels, frame tools),
[LZ4](https://github.com/lz4/lz4),
[Parquet encodings](https://parquet.apache.org/docs/file-format/data-pages/encodings/),
[Parquet configurations](https://parquet.apache.org/docs/file-format/configurations/),
[Apache Arrow columnar format](https://arrow.apache.org/docs/format/Columnar.html),
[PostgreSQL TOAST](https://www.postgresql.org/docs/18/storage-toast.html).

## 1. Two layers: columnar encodings, then a codec

Parquet compresses data in two stages, and conflating them leads to wrong policy choices:

1. **Encoding** transforms values inside pages: dictionary encoding (`RLE_DICTIONARY`),
   run-length encoding (RLE), delta + bit-packing (`DELTA_BINARY_PACKED`), delta byte arrays
   (`DELTA_BYTE_ARRAY`, `DELTA_LENGTH_BYTE_ARRAY`), byte-stream split for floats. These
   exploit structure (repeated values, sorted times, small deltas) without knowing entropy
   of the remaining bytes.
2. **Codec** compresses the encoded page bytes: Zstd, LZ4 (raw/frame depending on Parquet
   codec identifier), Snappy, Gzip, Brotli, Uncompressed. Zstd/LZ4/Snappy are the practical
   embedded choices; Gzip is slow for little extra ratio on Parquet pages.

Both are configured per column chunk in Parquet, so a block can use dictionary+RLE for
`event_type`, delta+Zstd for timestamps and Zstd for `properties` bytes
([Parquet encodings](https://parquet.apache.org/docs/file-format/data-pages/encodings/),
[configurations](https://parquet.apache.org/docs/file-format/configurations/)).

## 2. Codecs

| Codec | Strengths | Costs / limits | Modelled fit for event blocks |
| --- | --- | --- | --- |
| **Zstd** (RFC 8878) | High ratio at moderate speed; fast levels and negative levels; window and dictionary options; standard frame format | More CPU than LZ4 at higher levels; window size affects memory; ratios depend on payload entropy | Default for `properties`, envelope text, archival blocks |
| **LZ4** | Very fast encode/decode, low CPU per byte; good for write-hot and latency-sensitive blocks | Lower ratio than Zstd; format variants (block vs frame) must match reader | Candidate for hot/recent blocks or high-entropy columns where Zstd gains little |
| **Snappy** | Fast, simple, historically Parquet default | Lower ratio than Zstd; no strong advantage for new code | Not preferred; support for reading only |
| **Gzip** | Universal | Slow encode/decode; worse ratio than modern Zstd at similar CPU | Not for blocks; ingest `Content-Encoding: gzip` is a separate transport decision |
| **Uncompressed** | Zero CPU | Largest bytes/WAL | Only for already-compressed/opaque values or diagnostics |

- **Zstd levels:** the Zstandard library documents levels from fast/negative through 1–22
  ([zstd](https://github.com/facebook/zstd)); RFC 8878 defines the frame format and
  decompression semantics, not level behaviour ([RFC 8878](https://www.rfc-editor.org/rfc/rfc8878.html)).
  Higher levels spend more CPU for diminishing bytes saved. A **modelled** policy: level
  1–3 at seal/compaction write time for hot data, level 9–12 for cold blocks if encode CPU
  is cheap relative to storage; measure before fixing defaults (`EXP-004`).
- **Zstd dictionaries:** a trained dictionary can help many small blocks, but adds
  per-dictionary bytes and a dictionary-id dependency in every block; blocks are 64–256 MB,
  so a shared dictionary is unlikely to help the `properties` column much. Distinguish this
  from **Parquet dictionary encoding**, which is per column chunk and is the important tool.
  Evaluate trained Zstd dictionaries only if `EXP-002` shows small blocks/columns dominate.
- **LZ4 variants:** Parquet uses `LZ4_RAW` and legacy `LZ4`/Hadoop-framed identifiers;
  prefer a reader/writer combination that agrees on `LZ4_RAW` to avoid cross-language
  framing mismatches. Not selected as the default until measured against Zstd.

## 3. Parquet encodings relevant to events

- **Dictionary encoding (`RLE_DICTIONARY`)** replaces repeated strings/values with small
  integer codes plus a dictionary; later pages can fall back to `PLAIN` if the dictionary
  grows too large ([encodings](https://parquet.apache.org/docs/file-format/data-pages/encodings/)).
  Ideal for `event_type`, `source`, `schema_version`, low-cardinality promoted properties and
  repeated JSON property keys. High-cardinality columns (`event_id`, `message_id`,
  `customer_id`, arbitrary property values) should not be dictionary encoded; unique values
  make dictionaries as large as data plus code overhead.
- **RLE** stores runs compactly; useful for repeated definition/repetition levels, booleans,
  and columns that are mostly null. Sparse promoted properties are mostly null and benefit
  from definition-level RLE plus dictionary/plain values.
- **Delta + bit-packing (`DELTA_BINARY_PACKED`)** stores zigzag-varint deltas with
  per-miniblock bit widths (frame-of-reference style packing) for integers; excellent for
  `occurred_at`/`received_at` (microsecond timestamps are mostly increasing) and `ingest_seq`,
  poor for random values. `DELTA_LENGTH_BYTE_ARRAY` / `DELTA_BYTE_ARRAY` store lengths and
  shared prefixes (sorted strings such as `event_type` or dictionary pages).
- **Frame of reference via bit-packing** works best when values cluster in a narrow range
  per page; sort blocks by time so timestamp deltas are small. Random UUID bytes, content
  hashes, high-entropy property values and encrypted blobs are effectively incompressible —
  they set a lower bound on bytes/event no codec can remove.
- **JSON `properties` bytes:** treat as an opaque byte column with Zstd (and optionally
  dictionary encoding for repeated short values). If a property is frequently queried,
  promote it to a typed column at seal time so it gets delta/dictionary encoding and
  statistics; parsing JSON for every query is CPU and defeats pruning.

## 4. Expected ratios: hypotheses, not guarantees

The 512-byte reference payload (`storage-economics.md`) is partly structured JSON (repeated
keys, event names, enums) and partly high-entropy identifiers/timestamps. Compression of a
sealed block depends on:

- the natural language/high-entropy share of property values (free text, base64, random IDs
  reduce ratio; repetitive template-like JSON increases it);
- row group size and sorting (larger, time-sorted groups compress better);
- encoding choices (dictionary/delta before Zstd);
- the mix of event types in the block (grouping by event type improves dictionary locality).

**Modelled hypotheses to test (`EXP-002`)**, not promises:

| Block Zstd ratio scenario | Bytes/event for 512 B payload + ~120 B envelope (**Calculated**) | Note |
| --- | ---: | --- |
| No compression (raw logical row) | ~632 B | envelope + canonical JSON |
| 2× (conservative) | ~316 B | high-entropy properties |
| 4× (central hypothesis) | ~158 B | repetitive JSON keys, typed/dictionary columns |
| 8× (optimistic) | ~79 B | template-like JSON, low unique-value cardinality |
| Historical heap fixture (**Measured historical**) | 1,124 B | synthetic small payloads, includes dedupe/signals/indexes, excludes WAL/backups; not comparable to the block row |

These figures exclude per-block metadata and search/analytical side indexes; see
`storage-economics.md` for the full accounting. The historical 1,124 B/event is **not** a
compression ratio; it includes table/index/dedupe/signal overhead in the row store.

## 5. CPU and decompression trade-offs

- **Encode** happens once at seal/compaction; decode happens on every query. Prefer higher
  compression levels where encode CPU is amortized over long retention, but keep compaction
  inside its role budget so it does not starve ingest or queries. Model compaction CPU as
  `rows/block × encode seconds per MB`; measure encode MB/s at the chosen level (`EXP-004`).
- **Decode** speed matters for interactive dashboard and analytics queries; Zstd decodes
  much faster than it encodes even at high levels, LZ4 faster still. DataFusion/DuckDB decode
  Parquet pages in parallel per row group/column chunk; block size determines parallelism
  granularity (a single 256 MB block is one task unless row groups/pages split further).
- **Projection and predicate pushdown** reduce decode work: only projected columns are
  decoded, and row groups failing min/max stats are skipped before decoding. Encodings that
  preserve stats on sorted columns (timestamps, `event_type` dictionary min/max) improve
  pruning. Compression makes pages smaller in I/O but does not change row-group statistics.
- **TOAST double compression:** PostgreSQL TOAST may compress large `BYTEA` values with pglz
  or LZ4; a Zstd-compressed Parquet block gains little and pays CPU again. Use
  `STORAGE EXTERNAL` (and verify with `pg_column_size`) so the block is stored as written
  ([TOAST](https://www.postgresql.org/docs/18/storage-toast.html)).

## 6. Block size versus compression versus query pruning

- **Larger blocks/row groups:** better dictionary hit rate and Zstd window reuse → better
  ratio; fewer manifest rows/WAL records per event; coarser row-group skipping and larger
  detoast/transfer per query.
- **Smaller blocks/row groups:** finer min/max skipping, lower latency for narrow scans,
  more metadata/WAL and worse compression. A 64–256 MB block with 65k–131k-row groups is the
  provisional architecture range; calibrate (`EXP-004`).
- **Sort order inside a block** is as important as size: time-sorted blocks give meaningful
  min/max stats on `occurred_at` and small deltas; grouping/sorting by `event_type` improves
  dictionary encoding and type-predicate skipping. You can sort by one primary key only
  without duplicating data; choose based on the dominant query predicates (historical
  exploration is time-ranged, so time first is the default).
- **Page size and dictionary page limits:** smaller pages improve skipping within a column
  chunk but add page headers/compression overhead; configure rather than accepting defaults
  blindly ([configurations](https://parquet.apache.org/docs/file-format/configurations/)).

## 7. Adaptive compression policy

A practical policy is **column- and tier-aware**, not one global setting:

- per column: dictionary/RLE/delta encodings for typed/low-cardinality/time columns; Zstd for
  `properties` and text; LZ4 for high-entropy or latency-critical columns if measured better;
- per tier: fast Zstd level for hot/recent blocks; higher level for cold blocks if encode
  budget allows; never re-encode hot blocks to chase a small ratio win;
- per event type/property registry: promote only properties that analytics/segmentation
  actually filter; leave the rest in the JSON column;
- feedback: record `codec`, `level`, `uncompressed_bytes`, `compressed_bytes` per block in
  `events.event_blocks`; compute observed ratio and compaction CPU per tenant/event type;
  adjust defaults only with experiment results (avoid hidden per-block magic that changes
  read behaviour).

## 8. Compression bombs and decompression limits

Compression must never let a small input allocate unbounded memory or CPU:

- **Ingest (HTTP `Content-Encoding: gzip|zstd`):** enforce the compressed body limit
  (current 512 KB, **Verified** `BATCH_MAX_BYTES`) and an absolute **decompressed** byte cap
  (e.g., 2–8 MB, configurable) plus a maximum expansion ratio; stream-decompress with a
  counting writer and abort as soon as either limit is exceeded; reject with `413`/`400`
  without buffering the full output. Do not trust `Content-Length` or a frame's declared
  content size. Bound CPU time and concurrency of decompression per tenant.
- **Block decode:** verify manifest/Parquet metadata `uncompressed_bytes` and row counts
  against sane maxima; reject blocks whose declared size/page sizes exceed configured caps;
  enforce DataFusion/DuckDB memory pool limits and per-query decompressed byte budgets.
  Zstd decoders can cap window size (RFC 8878 frame window; library window-log limit) so a
  crafted frame cannot force huge allocations; LZ4 frame content size is optional, so cap
  output independently.
- **Per-query limits:** max blocks/row groups scanned, max decoded bytes, max term/row
  counts, timeout and cancellation; return an explicit resource-limit error, not an OOM.
- **Checksums first:** verify block checksum before decoding; treat checksum failure as
  corruption and refuse to serve.

## 9. What to measure (`EXP-002`, `EXP-004`)

1. Bytes/event and compressed/uncompressed ratio across codecs (Zstd levels 1/3/9/19, LZ4),
   block sizes (64/128/256 MB), row-group sizes (32k/65k/131k rows) and payload archetypes
   (small sparse, verbose nested, high-cardinality IDs, template-like JSON).
2. Encode throughput and CPU (s) per MB and per block; decode throughput for projected
   columns vs full rows; p50/p95 query latency with predicate pushdown and row-group pruning.
3. Compaction CPU share and wall time per block; WAL bytes for block writes (compressed vs
   uncompressed) and source-row deletion.
4. Actual block-level min/max selectivity on real query shapes; benefit of dictionary/delta
   encodings per column; whether optional page indexes/bloom filters pay for their bytes.
5. Decompression-limit behaviour under adversarial frames (ratio bombs, oversized window,
   malformed metadata) and peak memory under concurrent queries.

## Recommendation / unresolved questions

1. Use **Parquet with columnar encodings + Zstd** as the default block compression: dictionary
   and delta/RLE encodings for typed/time/low-cardinality columns, Zstd on `properties` and
   text. Treat all ratio numbers (2×/4×/8×) as **Modelled hypotheses** until `EXP-002`
   publishes measurements. Keep LZ4 as a measured alternative, not the default.
2. Store blocks in `BYTEA` with `STORAGE EXTERNAL` to avoid TOAST double compression; keep
   `codec`, level and byte counters per block for observability and future re-policy.
3. Enforce decompression limits at both boundaries: streaming HTTP decode caps (absolute
   bytes, ratio, time) and block/query decode caps (metadata validation, window limits,
   memory pools, cancellation). Verify checksums before decoding.
4. **Unresolved:** chosen Zstd level and block/row-group defaults (OQ-05, `EXP-004`);
   whether trained dictionaries or optional bloom filters earn their bytes; LZ4 vs Zstd on
   high-entropy payloads; exact decompressed-size limits aligning with the 512 KB body and
   2,500-record limits; memory cost of concurrent block decompression under the single
   process default.
