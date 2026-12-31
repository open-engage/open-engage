# Search and indexing engines

Research date: 2026-12-31. Scope: which search/index technology serves each product workload,
and whether immutable Tantivy segments stored in PostgreSQL `BYTEA` are justified. **No new
measurements were run in this goal**; all bytes/event figures are **Modelled hypotheses**
for `EXP-005` (ADR-010, OQ-07).

Primary sources: [PostgreSQL 18 full-text search](https://www.postgresql.org/docs/18/textsearch.html),
[PostgreSQL index types](https://www.postgresql.org/docs/18/indexes-types.html),
[PostgreSQL pg_trgm](https://www.postgresql.org/docs/18/pgtrgm.html),
[Tantivy documentation](https://docs.rs/tantivy/latest/tantivy/),
[Quickwit architecture](https://quickwit.io/docs/overview/architecture),
[Apache Lucene](https://lucene.apache.org/core/),
[Roaring bitmaps paper](https://arxiv.org/abs/1402.6407),
[RoaringBitmap repository](https://github.com/RoaringBitmap/RoaringBitmap),
[Apache Parquet format](https://parquet.apache.org/docs/file-format/).

Aligns with ADR-010 (workload split, no default indexing of all properties), ADR-011
(segmentation does not use Tantivy), ADR-003/004 (blocks), `specifications/search-engine.md`.

## 1. Constraints from the architecture

- PostgreSQL 18 is the only mandatory dependency; no Elasticsearch/OpenSearch/Quickwit
  service is required (ADR-001/023). Search segments are embedded, derived and rebuildable
  from canonical events (ADR-010).
- Transactional entity search stays in PostgreSQL (existing B-trees). Columnar blocks and
  promoted properties serve historical/dynamic-property filtering. Tantivy indexes only
  **configured** fields, never all event properties by default.
- Search results are not a source of truth: they are candidate identifiers/row positions
  that are resolved against canonical events/blocks, with freshness explicit.
- Tenant isolation: default deployment is one organization per database (ADR-019); optional
  shared mode needs tenant filtering or per-tenant indexes. Query resource limits and
  cancellation are mandatory.

## 2. Workload classification

| Workload | Examples | Recommended strategy | Why |
| --- | --- | --- | --- |
| **Transactional entity search** | Profile by id/email hash/phone hash; segment, journey, template, delivery record by id | PostgreSQL B-tree (existing) | Point lookups, transactional freshness, exact identity semantics; no index lag |
| **Customer attribute filtering / directory search** | Profile directory by status, created date, plan/attribute; sort/paginate | PostgreSQL B-tree on promoted attributes; `pg_trgm` (GIN/GiST) for fuzzy names only when available/justified | Small/medium entity set; joins with consent/suppression; `pg_trgm` is optional extension (OQ-17) |
| **Full-text over entity text** | Search profiles/templates/journeys by name/description | PostgreSQL FTS (`tsvector` + GIN) for small corpora; Tantivy only for configured high-volume text if measured need | PG FTS avoids new index lifecycle; GIN write cost and language dictionaries need measurement |
| **Historical event exploration** | Find events of a type in a time window with filters and selected columns | Columnar blocks + promoted properties + zone maps (min/max, row-group pruning); optional Tantivy segment over configured event fields | Columnar scan is the default; text predicates over configured fields may use Tantivy candidates |
| **Dynamic event property filtering** | Filter arbitrary event `properties.foo = 'bar'` discovered at runtime | Promoted property columns for frequent properties; JSON fallback scan for the rest; optional opt-in index | Indexing every property explodes index size/write amplification and schema churn |
| **Analytical filtering** | Dashboard breakdowns with type/time/property filters | DataFusion scan of blocks with projection/predicate pushdown; rollups/projections | Vectorized columnar execution, pruning, aggregation |
| **Segmentation predicates** | Rule AST attribute/event/consent predicates, rolling windows | Planner selects PostgreSQL SQL, Roaring bitmap index (experiment-gated), projections, or columnar scan — **not Tantivy** | Rule semantics (counts, windows, consent, exact sets) are set/relational, not lexical ranking |

## 3. Technologies evaluated

### PostgreSQL full-text search and trigram indexes

- **FTS:** `tsvector`/`tsquery`, dictionaries (stemming, stop words), ranking (`ts_rank`),
  `@@` matching, GIN/GiST indexes ([text search](https://www.postgresql.org/docs/18/textsearch.html)).
  Typically maintained as a stored generated column or trigger; every update rewrites the
  `tsvector` and its GIN entries (pending-list write amplification). Good for small,
  transactional corpora (entity names/descriptions) where result freshness and joins with
  SQL matter. Less suited to high-volume event text with dynamic fields, large postings and
  relevance tuning across tenants.
- **GIN:** inverted index for `tsvector`, `jsonb_path_ops`, array containment and `pg_trgm`;
  high write amplification, fast reads, pending list; not a general text search engine
  (no BM25 ranking, limited tokenizers/facets).
- **GiST:** lossy trigram/range indexing; useful for KNN/range but larger and slower for
  text matching than GIN in most cases.
- **`pg_trgm`:** trigram similarity and `LIKE`/`ILIKE` acceleration
  ([pg_trgm](https://www.postgresql.org/docs/18/pgtrgm.html)); requires an extension, so an
  optional tier with a fallback. Use for fuzzy entity-name search, not for analytical
  filtering over millions of events.
- **Roaring/GIN/B-tree choice:** B-tree for equality/range on promoted columns; GIN only
  where the workload is proven; never a general JSONB GIN index on every partition by default.

### Tantivy (embedded, Rust)

- Rust inverted-index library used by Quickwit; schema-defined fields with indexed/stored/
  fast options; tokenizers; BM25 scoring; postings, term dictionary, doc store and fast
  fields in **immutable segments** created on commit and merged by a merge policy
  ([Tantivy](https://docs.rs/tantivy/latest/tantivy/)).
- Fits the requirement for an embedded, single-binary search capability over configured
  fields. Supports prefix/fuzzy/phrase queries (positions required for phrase), facets and
  fast-field range/sort/aggregation queries; verify exact feature coverage on the pinned
  version before committing semantics.
- **Bytes/event (Modelled hypothesis):** index size depends on indexed fields,
  tokenization, positions, doc-store inclusion and cardinality. Indexing only a few
  configured fields (event type, a small enum set, one short text field) with doc store for
  return fields is hypothesised at roughly **10–100 B/event**; free-text fields with high
  unique-term counts can exceed that; high-cardinality identifiers (event id, customer id,
  email hash) should not be indexed as text. Measure in `EXP-005`; do not promise a ratio.

### Lucene and Quickwit

- **Lucene:** mature JVM inverted index (immutable segments, merge policy, doc values, BKD
  point trees for numeric/range). Not embeddable in the Rust process without JNI or a
  service; rejected as mandatory. Its segment/merge architecture is the reference model.
- **Quickwit:** distributed search on object storage using immutable Tantivy **splits**,
  a metastore tracking splits, stateless searchers and merge pipelines
  ([Quickwit architecture](https://quickwit.io/docs/overview/architecture)). Rejected as a
  mandatory service (ADR-023), but its principles — immutable segments, manifest/metastore
  as consistency point, background merge, rebuildable from durable data, object storage as
  optional cold tier — are adopted for the embedded Tantivy segment store.
- **Embedded inverted indexes (custom):** building a bespoke inverted index/segment format
  is rejected for maintenance and correctness risk; Tantivy already supplies the format,
  tokenizers, postings and merge machinery.

### Roaring bitmaps and Bloom filters

- **Roaring bitmaps:** compressed 32-bit integer sets with array/bitmap/run containers;
  fast set intersection/union/cardinality with memory far below naive bitsets for sparse
  sets ([paper](https://arxiv.org/abs/1402.6407),
  [repository](https://github.com/RoaringBitmap/RoaringBitmap)). Best for segment membership
  and repeated predicate candidate sets over dense customer ordinals (experiment-gated
  `EXP-006`, ADR-011). They are not full-text indexes; textual predicates still need
  lexical/trigram/scan strategies. Customer UUIDs need a dense 32-bit ordinal mapping
  (projection/dictionary) that survives merges/erasure.
- **Bloom filters:** probabilistic membership tests with false positives and no false
  negatives; no range/prefix/relevance support, no native deletion and extra bytes.
  Possibly useful per block/column-chunk to skip equality lookups, not as a general event
  property index. Do not add by default; measure only for measured equality-filter pain.
- **Dictionary indexes:** sorted term dictionaries (Tantivy/Lucene) support exact, prefix
  and range iteration over terms without scanning documents. Enable prefix/fuzzy/range
  predicates only on fields configured for them; they cost dictionary size and query CPU.
- **Faceted / structured filters:** find candidate sets first (facet/field/range/B-tree),
  then intersect with text results or columnar filters; keep per-field filterable fields
  explicit in the schema (event_type, source, promoted enums) rather than indexing all JSON.

## 4. Tantivy segments in PostgreSQL `BYTEA` + rebuildable local cache

**Design (ADR-010):** a search builder consumes sealed blocks (or the log for freshness),
builds immutable Tantivy segments over configured fields, stores segment bytes in
`search.segment_blocks` (`BYTEA`) with a manifest (segment id, field schema version, window,
doc/term counts, checksum, generation, state), and serves queries by loading/validating
segments into a local cache (memory or temp file/mmap) on the app node. PostgreSQL is the
durable store; the local cache is an optimization that can be dropped and rebuilt at any
time.

| Property | Evaluation |
| --- | --- |
| **Bytes/event** | Modelled 10–100 B/event for a small configured field set (index + doc store + fast fields), higher for free text/high cardinality; measured by `EXP-005`; stored compressed? Tantivy already compresses doc store and uses compact postings; do not double-compress blindly |
| **Write amplification** | Segments are built in batches from sealed blocks/log, not per event commit; merge rewrites postings (size-tiered/log-structured merge, analogous to Lucene/Tantivy merge policies); rebuilding for erasure re-indexes affected windows; avoid indexing every property to keep build/write cost bounded |
| **Freshness** | Near-real-time only after segment build/commit; expose `fresh_index` flag and segment lag metric; recent events remain searchable via PG/log queries or a small fresh segment; do not promise immediate full-text consistency |
| **Incremental indexing** | New events create new small segments (or a fresh overlay segment) for the open window; compaction merges into the sealed-window segment; deletes/updates are handled by new generations (re-seal) rather than in-place mutation of stored bytes |
| **Compaction** | Bounded segment count per tenant/window; merge policy caps query fan-out and memory; merged segments supersede inputs in the manifest with atomic pointer swap, then old bytes are deleted; erasure/retention propagate through rebuild or delete of affected segments |
| **Recovery** | Any node can rebuild segments from canonical blocks/log; local cache is validated by checksum and manifest version; corrupted segment bytes are discarded and rebuilt; PostgreSQL backup/PITR covers stored segment bytes as with any table |
| **High-cardinality fields** | Unique terms (event id, customer id, email/phone hashes, raw URLs) blow up dictionaries/postings and are poor text-search fields; use PG B-tree/bitmap/exact fields instead; cap field cardinality by policy/config |
| **Dynamic properties** | Schema is explicit: only configured/promoted properties become indexed fields; unconfigured properties stay in canonical JSON and are queried by columnar scan/JSON parsing; schema/field changes require segment rebuild or index version bump |
| **Tenant isolation** | One org per deployment by default; shared mode uses per-tenant segment stores/field filters and never trusts post-filtering across tenants; cache entries keyed by tenant + manifest generation; query limits enforced per tenant |
| **Query limits** | Cap clauses/terms, fuzzy edit distance and expansion, prefix/regex expansion, phrase slop, result window, docs inspected, memory and time; cancellation stops segment reads; reject expensive queries early |
| **Avoid indexing all properties** | Default: index only configured fields (event type, source, a few enums, explicitly chosen text). Indexing all dynamic properties multiplies bytes, build/merge CPU, erasure rebuild cost, schema coupling and PII leakage risk (properties are non-PII by policy, but free text can still carry sensitive data) |

## 5. Query flow and hybrid design

- **Entity lookup/filtering:** PostgreSQL B-tree (`identity.profiles`, identifiers,
  segments/journeys); `pg_trgm`/FTS only for justified text/fuzzy entity search; no Tantivy
  needed for transactional entity CRUD.
- **Event text/historical exploration:** planner first tries columnar blocks + promoted
  columns + row-group pruning; if a configured text predicate exists, Tantivy returns
  candidate event/block identifiers (or a filter bitmap), then the canonical columnar scan
  fetches selected columns/rows and applies exact predicates/limits. If no suitable index
  exists, scan with JSON parsing and bounded limits.
- **Freshness:** segments reflect sealed windows; recent events are served from the log or
  a small current segment. Search responses should indicate index freshness/lag and never
  use search as a source of truth for consent or delivery eligibility.
- **Erasure:** rebuilding/removing affected segments (or masking the subject's docs) is part
  of the erasure saga; local caches invalidated via manifest version; completion evidence
  recorded.

## Recommendation / unresolved questions

1. Follow ADR-010's **workload split**: transactional entity search and small-corpus text
   in PostgreSQL (B-tree, optional `pg_trgm`/FTS); historical event search and dynamic
   property filtering through **columnar blocks + promoted properties + zone maps**; add
   **embedded Tantivy segments over configured fields only** where lexical/prefix/fuzzy
   query capability is required, stored as immutable `BYTEA` segments in PostgreSQL with a
   manifest and a rebuildable local cache.
2. Do **not** index all event properties by default, and do not route segmentation
   predicates through Tantivy. Use Roaring bitmaps only through the experiment-gated
   segmentation planner (`EXP-006`) and PG/dictionary/B-tree lookups for exact identifiers.
3. Gate the Tantivy path on `EXP-005`: measure bytes/event, build/merge CPU, query latency,
   cache load time, freshness lag and erase/rebuild cost for configured field sets. Provide
   a columnar-scan-only fallback when the experiment does not justify the index.
4. **Unresolved:** which event fields are indexed by default (OQ-07); Tantivy version
   feature coverage (prefix/fuzzy/range/facets); per-tenant cache and memory budget;
   segment size/merge policy; whether any Bloom/dictionary index earns its bytes on
   promoted columns; erasure strategy for large segments (rebuild vs filtered query).
