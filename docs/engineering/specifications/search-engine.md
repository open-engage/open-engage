# Search engine specification

Status: **Recommended** (ADR-010). Tantivy justification and byte sizing are gated on
experiment `EXP-005`; defaults marked **[U]** are unresolved until that experiment runs.
Related: [ARCHITECTURE.md](../ARCHITECTURE.md) §8, [ADR-010](../adr/ADR-010-search-architecture.md),
[storage-engine.md](storage-engine.md), [storage-format.md](storage-format.md),
[analytics-engine.md](analytics-engine.md), [segmentation-engine.md](segmentation-engine.md),
[customer-erasure.md](customer-erasure.md).

Evidence labels: **[V]** verified in repo, **[H]** historical measurement, **[C]**
calculated, **[M]** modelled, **[A]** assumption, **[U]** unresolved.

## 1. Responsibilities and non-goals

- Own lexical/prefix/fuzzy search over **configured** customer and event fields, and the
  immutable Tantivy segment lifecycle stored in PostgreSQL (`search.*`).
- Own entity-search query routing for profiles/directory filtering; owns no write path
  to canonical data.
- **Not** used for: segmentation predicates (planner in `segmentation-engine.md`),
  consent/suppression/eligibility checks, billing/usage totals, or arbitrary event
  property indexing by default (ADR-010, ADR-023).
- No external search service (Elasticsearch/OpenSearch/Quickwit rejected as mandatory,
  ADR-023). Search segments are derived, rebuildable representations of the canonical
  event log/blocks and identity profiles.

| Concern | Owner | Source of truth |
| --- | --- | --- |
| Profile/customer lookup, identifiers | `identity.*` | canonical rows |
| Profile attribute filtering | PostgreSQL (`identity.profiles`, promoted attributes) | canonical rows |
| Event history / dynamic property filters | blocks + promoted properties | `events.event_log` + `events.event_blocks` |
| Configured full-text/prefix/fuzzy index | `search.*` | derived from log/blocks, rebuildable |
| Index field configuration | `search.index_configs` | operator config |

## 2. Workload classification (authoritative split)

| ID | Workload | Strategy | Notes |
| --- | --- | --- | --- |
| W1 | Transactional entity lookup: profile by `user_id`, email/phone hash, segment/journey by id | PostgreSQL B-tree (existing indexes) | Preserve latency; no search index involvement [V] |
| W2 | Profile attribute filtering / directory search (search box, tags, attribute equality/range) | PostgreSQL B-tree/expression indexes for hot attributes; `pg_trgm` GIN where justified and available; promoted customer attributes | `pg_trgm` optional extension; default works without it via prefix/equality fallback (OQ-17) [U] |
| W3 | Full-text / prefix / fuzzy over names/attributes/event type | Tantivy immutable segments over **configured fields only** | Embedded; bytes in PG; experiment-gated (`EXP-005`) |
| W4 | Historical event exploration / dynamic property filtering | Columnar block scans + promoted property columns + row-group stats (analytics engine) | Default path for unconfigured properties; optional Tantivy over configured event fields |
| W5 | Segmentation predicates | Planner-selected SQL / columnar / bitmap / projection | Never via Tantivy |

Classification is a routing decision in `search::router`; a query naming an unconfigured
field must route to W2/W4 or return an explicit "unsupported field" error, never a
silently empty result (INV-R4).

## 3. Configuration and data model

### 3.1 Configured fields (`search.index_configs`)

Only fields explicitly registered are indexed. Configuration is additive: adding a field
requires a backfill/rebuild of affected segments; removing a field requires rebuild
(old segments remain readable until retired).

```sql
CREATE SCHEMA IF NOT EXISTS search;

CREATE TABLE search.index_configs (
    config_id      uuid PRIMARY KEY DEFAULT uuidv7(),
    entity         text NOT NULL CHECK (entity IN ('profile', 'event')),
    field_name     text NOT NULL CHECK (char_length(field_name) BETWEEN 1 AND 128),
    field_source   text NOT NULL CHECK (field_source IN ('column', 'attribute', 'property')),
    field_type     text NOT NULL CHECK (field_type IN ('text', 'keyword', 'i64', 'f64', 'bool', 'datetime')),
    tokenizer      text NOT NULL DEFAULT 'default'
                   CHECK (tokenizer IN ('default', 'raw', 'whitespace', 'en_stem')),
    indexed        boolean NOT NULL DEFAULT true,
    stored         boolean NOT NULL DEFAULT false,   -- retrieve from canonical store, not index
    config_version integer NOT NULL DEFAULT 1,
    updated_at     timestamptz NOT NULL DEFAULT now(),
    UNIQUE (entity, field_name)
);
```

Index documents store only a **reference** (`event_id`, `occurred_at`, or `user_id`) and
configured field values. Payloads/PII are never stored in Tantivy segments; raw PII is
excluded by the same classification policy as event ingestion (INV-I3).

### 3.2 Immutable segment storage

```sql
CREATE TABLE search.segments (
    segment_id        uuid PRIMARY KEY DEFAULT uuidv7(),
    entity            text NOT NULL CHECK (entity IN ('profile', 'event')),
    format_version    integer NOT NULL DEFAULT 1,
    level             smallint NOT NULL DEFAULT 0 CHECK (level BETWEEN 0 AND 8),
    state             text NOT NULL DEFAULT 'building'
                      CHECK (state IN ('building', 'ready', 'retiring', 'deleted')),
    generation        bigint NOT NULL DEFAULT 1,
    doc_count         bigint NOT NULL CHECK (doc_count >= 0),
    source_window_start timestamptz,
    source_window_end   timestamptz,
    source_block_ids  uuid[] NOT NULL DEFAULT '{}',
    source_config_version integer NOT NULL DEFAULT 1,
    uncompressed_bytes bigint NOT NULL DEFAULT 0,
    compressed_bytes   bigint NOT NULL DEFAULT 0,
    checksum          bytea NOT NULL CHECK (octet_length(checksum) = 32),
    superseded_by     uuid REFERENCES search.segments(segment_id) ON DELETE NO ACTION,
    built_at          timestamptz NOT NULL DEFAULT now(),
    retired_at        timestamptz,
    deleted_at        timestamptz,
    CHECK ((state = 'deleted') = (deleted_at IS NOT NULL))
);
CREATE INDEX search_segments_visible_idx ON search.segments (entity, state)
    WHERE state IN ('ready', 'retiring');

CREATE TABLE search.segment_blocks (
    segment_id  uuid NOT NULL REFERENCES search.segments(segment_id) ON DELETE CASCADE,
    part_no     integer NOT NULL CHECK (part_no >= 0),
    data        bytea NOT NULL,          -- immutable Tantivy segment file(s) bundle
    bytes       bigint NOT NULL CHECK (bytes >= 0),
    PRIMARY KEY (segment_id, part_no)
);
```

Large indexes are split across `segment_blocks` parts so a single row stays within
practical TOAST/BYTEA limits; part size default **[U]** pending `EXP-005`. File bytes may
be wrapped in a small container (version, checksum, file table) inside `data`; checksum
is verified on every load.

### 3.3 Freshness metadata

```sql
CREATE TABLE search.index_state (
    entity              text PRIMARY KEY CHECK (entity IN ('profile', 'event')),
    indexed_through     timestamptz,       -- max occurred_at/fence reflected in visible segments
    indexed_seq         bigint,            -- optional lineage fingerprint from producer
    config_version      integer NOT NULL DEFAULT 1,
    visible_segment_set_hash bytea,        -- offline check that readers agree
    updated_at          timestamptz NOT NULL DEFAULT now()
);
```

`freshness = now() - indexed_through`. Queries return `fresh: bool` and
`indexed_through`; consumers decide whether stale results are acceptable. Search lag is
an observable state, never hidden.

### 3.4 Tenant isolation

Default deployment is one organization per database; `search.*` is deployment-scoped
(ADR-019). In optional shared multi-tenant mode every search table and segment gains
`tenant_id` and queries are guarded by mandatory tenant predicate/RLS; segments are never
shared across tenants. Segment cache keys include tenant scope.

## 4. Segment lifecycle

```
building ──(bytes+checksum+manifest commit)──▶ ready ──(merge/compaction replaces)──▶ retiring ──(delete)──▶ deleted
```

1. **Bootstrap from blocks/log.** Resolve the visible source set from `events.block_manifest`
   (sealed blocks) plus hot log rows past the compacted cutoff. Stream rows with
   projection pushdown; extract only configured fields; write a Tantivy segment into a
   temporary directory. Never hold the full source in memory.
2. **Build atomicity (mirrors INV-D2).** Write `search.segments(state='building')` + parts
   in one transaction, verify checksum, then commit `state='ready'` plus the
   `superseded_by` pointer update on sources in a second transaction. Readers resolve
   visible segments from a single snapshot; a crash leaves either old set or complete new
   segment.
3. **Incremental small segments.** The search builder consumes outbox events
   (`streaming-engine.md`), buffers up to a byte/time threshold (defaults **[U]**),
   flushes a small level-0 segment, and advances `indexed_through` in the same commit as
   segment visibility. Repeated flushes never duplicate documents: document identity is
   `event_id` (events) or `user_id` (profiles); queries dedupe/keep latest by
   `(doc_id, generation)`.
4. **Merge/compaction.** Size-tiered within a time window, leveled across levels (same
   policy family as block compaction): select non-overlapping input segments, build a
   merged immutable segment (Tantivy merge), commit new `ready` segment, mark inputs
   `retiring`, then `deleted` after readers release (no reader pinning is required because
   readers load by snapshot). A merge is a pure function of inputs; retry is safe.
5. **Rebuild.** Triggered by config change, corruption suspicion, or operator command.
   Rebuild writes a new `generation` from canonical log/blocks; on completion atomically
   flips visible set and `index_state`; old generation retires. Rebuild is resumable
   (per-source-window checkpoint) and idempotent (new generation ids).
6. **Erasure.** A subject erasure marks affected segments; builder rewrites excluding that
   subject's docs into new segments and retires old ones; completion recorded in the
   erasure saga (`customer-erasure.md`). Search is not "erased" by key destruction alone.

Segment build/merge cancellation: worker checks `CancellationToken` between source blocks
and row groups; a cancelled build leaves `building` rows cleaned up by a janitor.

## 5. Query API and Rust interfaces

```rust
// crates/search (module inside engine acceptable initially, ADR-016)
pub enum EntityKind { Profile, Event }

pub struct SearchRequest {
    pub entity: EntityKind,
    pub text: Option<String>,                 // lexical/prefix/fuzzy over configured text fields
    pub filters: Vec<ConfiguredFilter>,       // only configured fields; others routed/errored
    pub time_range: Option<(DateTime<Utc>, DateTime<Utc>)>, // events only (occurred_at)
    pub limit: usize,                         // clamped to configured max
    pub cursor: Option<String>,               // keyset continuation, opaque
    pub include_freshness: bool,
}

pub struct SearchHit {
    pub doc_id: String,                       // user_id or event_id
    pub occurred_at: Option<DateTime<Utc>>,   // events
    pub score: Option<f32>,                   // lexical ranking only
    pub matched_fields: Vec<String>,
}

pub struct SearchResponse {
    pub hits: Vec<SearchHit>,
    pub next_cursor: Option<String>,
    pub total: Option<u64>,                   // only when cheap; never estimated silently
    pub freshness: Freshness,                 // { indexed_through, lag_ms, degraded, source }
    pub strategy: Strategy,                   // Pg | Columnar | Tantivy | Fallback
}

#[async_trait]
pub trait SearchEngine: Send + Sync {
    async fn search(&self, req: SearchRequest, ctx: &QueryContext) -> Result<SearchResponse, SearchError>;
    async fn freshness(&self, entity: EntityKind) -> Result<Freshness, SearchError>;
}

#[async_trait]
pub trait SegmentStore: Send + Sync {
    async fn visible_segments(&self, entity: EntityKind) -> Result<Vec<SegmentMeta>, SearchError>;
    async fn load_part(&self, segment_id: Uuid, part_no: i32) -> Result<Bytes, SearchError>;
}

pub trait SegmentCache: Send + Sync {
    /// Bounded (bytes) validated cache; evicts LRU. Loads whole segment into a reader handle.
    fn get_or_load(&self, meta: &SegmentMeta, store: &dyn SegmentStore) -> Result<Arc<LoadedSegment>, SearchError>;
}
```

`QueryContext` carries tenant scope, caller budget override, `CancellationToken`, and
deadline. Reader workflow: resolve visible segments at a snapshot → validate checksum →
load/cached reader → run query with collector limits → merge hits across segments →
keyset paginate using `(score, doc_id)` / `(occurred_at, doc_id)`.

**Fallback behaviour.** If no visible segment exists for an entity or index is behind the
query's required freshness, the router falls back to W4 columnar scan (events) or W2 SQL
(profiles) and flags `degraded=true`. Storage errors (checksum mismatch, missing bytes)
return an explicit error; never an empty success. Corrupted segments are quarantined
(`state='retiring'`) and scheduled for rebuild.

## 6. Resource limits, measurement, and failure behaviour

- Per-query limits: max terms/clauses, max result rows, memory budget, deadline; collector
  enforces cancellation. Exceeding a limit returns `SearchError::ResourceExhausted` or
  `Timeout` (INV-R1).
- Cache: process-wide byte budget (configurable, default **[U]**); cache key
  `(segment_id, checksum)`; verify checksum on first load only.
- Worker concurrency: bounded parallel builds/merges per role; build + merge CPU is
  isolated from ingest via role processes (`resource-management.md`).

| Failure | Behaviour |
| --- | --- |
| Crash during build | `building` row invisible; janitor removes orphan parts; source data untouched |
| Checksum mismatch on load | Error, segment quarantined, rebuild queued; fallback path for eligible queries |
| Missing configured segment | Degraded fallback + metric; alert if longer than freshness SLO |
| Query timeout/cancel | Deterministic `Timeout`/`Cancelled`, no partial persisted state |
| Config change | Additive: rebuild new generation; readers reject documents missing required config version |
| Erasure | Rewritten segment excludes subject before completion reported |

**Measurement (`EXP-005`).** The experiment must report, on representative fixtures and
explicit payload shapes: index bytes per event (and per profile) by configured field set;
build time per GB and per million docs; merge cost; query p50/p95 latency and memory for
lexical/prefix/fuzzy queries; freshness lag; cache hit ratio. No default assumption on
bytes/event is made here; current state has **no search index** and uses SQL `ILIKE`/JSONB
[V]. If `EXP-005` shows unacceptable sizing/latency, configured event-field search falls
back to columnar scan and the spec's Tantivy path is limited to profiles/keyword fields.

## 7. Observability

Metrics (OpenTelemetry-compatible, ADR-021): `search_segment_bytes{entity}`,
`search_segments_visible`, `search_index_lag_seconds{entity}`,
`search_build_duration_seconds`, `search_merge_duration_seconds`,
`search_query_duration_seconds{strategy}`, `search_query_rows_scanned`,
`search_errors_total{kind}`, `search_fallback_total{reason}`, `search_cache_bytes`,
`search_checksum_failures_total`. Traces carry strategy, segments touched, docs scanned.
Readiness includes segment builder last successful pass and checksum health.

## 8. Testing

- State-machine unit tests for segment transitions and visibility snapshots (crash
  injection between write and pointer commit leaves old set visible).
- Integration (disposable PostgreSQL via `testkit`): build from fixture blocks + hot log →
  query configured fields → merge/compaction preserves hit set → rebuild equals original.
- Differential tests: Tantivy results for configured equality/keyword fields equal
  columnar/SQL oracle; unconfigured property queries always route to columnar and never
  silently return empty.
- Erasure test: after subject erasure no hit references that subject; segment generation
  retired; audit evidence recorded.
- Tenant-isolation test in shared-mode fixture (when enabled): crafted ids cannot read
  another tenant's segment or hit.
- Resource tests: query deadline/cancel, cache eviction under byte budget, oversized term
  list rejected.
- `EXP-005` harness (excluded from workspace, per ARCHITECTURE §17) publishes raw results
  under `benchmarks/`.

## 9. Performance objectives and limits

- W1/W2 transactional lookups: preserve existing PostgreSQL index performance; no search
  call on these paths.
- W3/W4 query budgets and freshness SLO are configured per deployment and validated by
  `EXP-005`; this spec asserts mechanisms (pushdown, limits, freshness metadata), not
  invented latency numbers. Capacity model owns published targets.
- Known limitations: no cross-segment transactions; eventual (configurable) freshness for
  indexed fields; no aggregations or segment evaluation in search; fuzzy search limited to
  configured fields; `pg_trgm` availability is an operator choice (fallback works without).

## 10. Dependencies and acceptance criteria

Depends on: event blocks/manifest (`storage-engine.md`, `storage-format.md`), outbox/tasks
(`streaming-engine.md`), identity fields (`customer-identity.md`), erasure
(`customer-erasure.md`), role resource limits (`resource-management.md`).

Acceptance criteria:

1. Workload router classifies every query into W1–W5; segmentation endpoints never call
   Tantivy; unconfigured event properties never require an index rebuild to query.
2. Segments are immutable, checksummed, manifests committed atomically, visible only
   after commit (crash-injection tests pass); rebuild from canonical events reproduces
   identical query results.
3. Incremental small segments + merge keep doc identity stable (no duplicates/loss);
   freshness metadata and lag metric exposed on every response.
4. Per-query term/memory/time limits and cancellation enforced; cancellation leaves no
   visible partial state.
5. Erasure hides the subject from search within the erasure completion boundary.
6. `EXP-005` results recorded in `benchmarks/experimental-results.md` and defaults
   (part size, cache budget, field configs) updated from evidence before Tantivy paths
   are enabled by default.
