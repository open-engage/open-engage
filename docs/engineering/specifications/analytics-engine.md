# Analytics engine specification

Status: **Provisional / experiment-required** (ADR-008). Embedded **Apache DataFusion** is
the recommended engine over DuckDB pending `EXP-001`; all interfaces below are engine-neutral
so a swap is contained. Projections/rollups follow ADR-009.
Related: [ARCHITECTURE.md](../ARCHITECTURE.md) §9, [ADR-008](../adr/ADR-008-analytics-engine-datafusion.md),
[ADR-009](../adr/ADR-009-projection-rollup-framework.md), [storage-format.md](storage-format.md),
[segmentation-engine.md](segmentation-engine.md), [search-engine.md](search-engine.md),
[customer-identity.md](customer-identity.md), [retention.md](retention.md),
[customer-erasure.md](customer-erasure.md), [resource-management.md](resource-management.md).

Evidence labels: **[V]** verified in repo, **[H]** historical measurement, **[C]**
calculated, **[M]** modelled, **[A]** assumption, **[U]** unresolved.

## 1. Responsibilities and source of truth

- Execute analytical workloads (funnels, cohorts, retention, sessionization, sequences,
  attribution, CLV, time series, exploration) over canonical events and relational tables.
- Provide the projection/rollup framework: declarative definitions, async incremental
  maintenance, freshness/watermark metadata, late-event upsert, rebuild, retention/erasure
  propagation.
- Replace trigger-maintained `analytics.event_volume_hourly` [V] behind a read-compat
  adapter; dashboard response shapes remain unchanged.
- Never used for consent/suppression, send eligibility, billing/limit enforcement, or any
  correctness-critical total (ARCHITECTURE §9, ADR-009). Those read authoritative tables.

| Data | Owner | Source of truth |
| --- | --- | --- |
| Events | event store | `events.event_log` + `events.event_blocks` manifest |
| Relational dimensions (profiles, consents, membership) | identity/segments | `identity.*`, `segments.*` |
| Projections/rollups | analytics engine | derived, rebuildable (`analytics.*`) |
| Dashboard read models | compatibility adapter | projections + bounded SQL/engine queries |

## 2. Engine architecture (provisional DataFusion, `EXP-001`)

```
SQL/plan request ─▶ AnalyticsEngine (trait) ─▶ planner ─▶ physical plan
                                                     ├─ BlockTableProvider  (Parquet BYTEA blocks from PG)
                                                     ├─ PgTableProvider     (relational tables via SQL)
                                                     ├─ ProjectionProvider  (rollups/time series)
                                                     └─ BitmapProvider      (segmentation only; EXP-006)
```

### 2.1 `BlockTableProvider`

- Reads immutable Parquet blocks referenced by `events.block_manifest` visible set.
- **Projection pushdown:** requests only columns/row groups needed by the plan; with the
  whole-block-BYTEa design the block bytes are fetched via `BlockStore` and decoded with
  column pruning (separate column chunks only if `EXP-003` justifies the complexity).
- **Predicate pushdown:** uses block/row-group statistics (min/max/null count, promoted
  property stats) to prune blocks/row groups; residual predicates evaluated by the engine.
  Block/row-group pruning decisions are emitted as trace attributes for assertion tests.
- **Statistics pruning:** `TableProvider::statistics` exposes row counts and column
  ranges; the planner uses them for join ordering and scan selection.
- Exact `occurred_at` range plus `user_id`/`type` predicates are pushed down; arbitrary
  JSON property predicates only prune when the property is promoted.

### 2.2 `PgTableProvider`

- Exposes relational tables (`identity.profiles`, effective consent view, segment
  membership, suppressions) via pushed-down SQL with parameter binding; reads inside a
  statement snapshot (REPEATABLE READ) for consistency with block selection.
- No writes from analytical queries. Large PG scans are bounded and planner-penalized
  versus columnar scans.

### 2.3 Hybrid planner

Chooses per relational scan/aggregate:
1. **Raw block scan** (default for historical events; columnar pruning).
2. **Projection/rollup** when definition matches requested group keys/time bucket/measures
   and freshness is acceptable (freshness is returned with results).
3. **PG SQL** for small/hot current-state tables (profiles, consents, membership) and
   bounded recent-log predicates.
4. **Bitmap index** only for segmentation intersections (`segmentation-engine.md`,
   `EXP-006`); not used for general analytics.
5. **Hot log tail** for events newer than projection watermark/sealed blocks.

Plan choice, bytes/blocks pruned, and freshness are returned in `QueryResult.meta`.
Late materialization: filter/project before joining to wide payloads.

## 3. Projection/rollup framework (ADR-009)

### 3.1 Definitions (`analytics.projection_defs`)

```sql
CREATE TABLE analytics.projection_defs (
    projection_id   uuid PRIMARY KEY DEFAULT uuidv7(),
    name            text NOT NULL UNIQUE CHECK (char_length(name) BETWEEN 1 AND 128),
    version         integer NOT NULL DEFAULT 1 CHECK (version >= 1),
    status          text NOT NULL DEFAULT 'draft'
                    CHECK (status IN ('draft', 'active', 'paused', 'retired')),
    definition      jsonb NOT NULL CHECK (jsonb_typeof(definition) = 'object'
                                        AND pg_column_size(definition) <= 65536),
    freshness_slo   interval NOT NULL DEFAULT interval '5 minutes',
    retention_days  integer CHECK (retention_days IS NULL OR retention_days > 0),
    rebuildable     boolean NOT NULL DEFAULT true,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    UNIQUE (projection_id, version)
);
```

Definition (versioned JSON, Rust-typed):
```rust
pub struct ProjectionDef {
    pub source: ProjectionSource,              // Events { types: Vec<String>, filter: Option<FilterExpr> }
    pub bucket: Bucket,                        // hour | day | week (UTC) or none
    pub group_keys: Vec<GroupKey>,             // event column, promoted property, customer attribute/segment
    pub measures: Vec<Measure>,                // count, sum(field), min, max, count_distinct (exact only), avg
    pub live_tail: bool,                       // merge raw log above watermark at query time
    pub freshness_slo_secs: u64,
}
```

### 3.2 State and buckets

```sql
CREATE TABLE analytics.projection_state (
    projection_id      uuid NOT NULL,
    version            integer NOT NULL,
    watermark          timestamptz,            -- sealed source coverage (blocks + processed log)
    live_watermark     timestamptz,            -- last processed outbox position (hot tail)
    status             text NOT NULL DEFAULT 'building'
                       CHECK (status IN ('building', 'ready', 'stale', 'failed', 'rebuilding')),
    last_error         text,
    last_run_at        timestamptz,
    updated_at         timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (projection_id, version)
);

CREATE TABLE analytics.projection_buckets (
    projection_id  uuid NOT NULL,
    version        integer NOT NULL,
    bucket_start   timestamptz NOT NULL,
    group_key      text NOT NULL DEFAULT '',   -- canonical encoded group key
    measures       jsonb NOT NULL,             -- typed measures map, finite numbers only
    source_rows    bigint NOT NULL DEFAULT 0,
    updated_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (projection_id, version, bucket_start, group_key)
);
CREATE INDEX projection_buckets_time_idx
    ON analytics.projection_buckets (projection_id, version, bucket_start);
```

Subject-keyed projections (e.g. `analytics.user_daily_features` [V]) add an explicit
`subject_key text` column with a supporting index so erasure and rebuild can address one
subject; projections that do not need subject identity must not store it.

### 3.3 Freshness model

- **Sealed watermark:** all canonical events with `occurred_at` in sealed windows/blocks
  up to the manifest cutoff reflected in the projection.
- **Live tail:** events after the watermark are read from the durable log at query time
  when `live_tail=true`; results are `projection (≤ watermark) ∪ raw log (watermark, query time]`.
- Every result exposes `as_of` / `age_seconds` / `live_tail_merged`. Queries with a
  freshness requirement exceeding actual freshness either wait (bounded) or return
  explicit stale metadata; never silently stale (INV-R4).

### 3.4 Incremental maintenance via outbox

1. Ingestion commits outbox rows (one per event/dirty bucket key) in the same transaction
   as event rows (ADR-007). Projection consumer claims rows with `FOR UPDATE SKIP LOCKED`
   leases + fencing token (`streaming-engine.md`).
2. For each affected `(projection_id, bucket_start)` the worker **recomputes the bucket
   from canonical source** within a bounded window and upserts `projection_buckets`.
   Recompute (not additive delta) makes duplicate/redelivered events and late events
   idempotent and exact; add-only delta is not used where double counting is possible.
3. Commit bucket upserts + watermark advancement + outbox ack in one transaction (INV-C2).
   Commit-order safety: use row-state claims (no bare sequence checkpoint) or horizon-safe
   watermark per ADR-007; concurrency test required.
4. **Late events** (sealed window) mark the affected bucket dirty and re-run step 2;
   blocks re-seal via compaction, projection upsert replaces the bucket row atomically.
5. **Rebuild:** create new `version`, scan blocks in bounded chunks, write buckets, then
   flip `status='ready'` and retire old version. Resumable via per-bucket-range checkpoint
   stored in `projection_state`/run table. Rebuild output must equal incremental output.
6. **Retention:** when log partitions/blocks expire, delete buckets whose `bucket_start`
   is past the projection retention or whose source data expired; record watermark floor.
7. **Erasure:** subject-keyed buckets are recomputed for affected buckets or deleted for
   the subject; non-subject-keyed aggregates must be either recomputable without the
   erased subject (recompute affected buckets from rewritten blocks) or documented as
   aggregate-only non-PII. Cross-ref `customer-erasure.md`.

### 3.5 Replacing `analytics.event_volume_hourly`

- New projection definition `event_volume_hourly` with group key `source` (or four measure
  columns `http,batch,sdk,imported` in a compatibility view) and hour bucket.
- Backfill from blocks/log until parity with existing rows for retained history; during
  migration dual-run compares old trigger table and projection.
- Read compatibility: adapter/view with the same columns and semantics; dashboard
  `/v1/analytics/event-volume`, overview, usage endpoints keep response shapes
  (FEATURE_PARITY F1/F13). Trigger functions/triggers are removed only after parity +
  drain + rollback exercise (legacy removal gate).
- Usage/billing limit decisions do not trust a stale projection; they read the
  authoritative usage counters (or require `fresh && age ≤ slo`).

## 4. Workloads

Initial implementations are SQL/logical plans over the engine (DataFusion SQL or PG SQL
pushdown); specialised Rust operators are added only with a measured need.

| Workload | Inputs | Notes |
| --- | --- | --- |
| Funnels | events blocks/log, optional projections | ordered steps within window; merge identity group (`customer-identity.md`) so merged history counts once |
| Cohorts / retention | events + first-event cohort query | cohort definition as projection or CTE; time buckets UTC |
| Sessionization | events per user ordered by occurred_at | gap threshold parameter; streaming per-user order |
| Sequences | ordered event patterns | pattern predicates over blocks with time constraints |
| Attribution | conversion + touch events | declarative window/models; exact recompute preferred |
| CLV / customer aggregates | events + customer projections | subject-keyed, rebuildable |
| Time series | blocks/projections | planner prefers matching projection |
| Exploration | ad-hoc filtered scans | bounded result rows; exploration queries never auto-create projections |

Identity consistency: queries that join event `user_id` must resolve merged groups via
`identity.merge_log`/merge group mapping so merged history is not split; erased subjects
are absent from rewritten blocks.

## 5. Resource control, cancellation, spill

- Per-role and per-tenant memory pools with hard limits; spill-to-disk directory with a
  byte cap; exceeding limits fails with explicit `ResourceExhausted` (INV-R1), never OOM.
- Per-query timeout and `CancellationToken` checked at plan/scan/aggregate boundaries;
  cancellation releases pools/spill files.
- Bounded result size/row limit for HTTP/export paths; exports stream via cursor.
- Role separation: analytics queries run in the `analytics` role pool/process; heavy
  scans are admitted/queued separately from ingest (`resource-management.md`).
- Engine choice note: DataFusion provides `MemoryPool`, `DiskManager`, async streaming and
  cancellation; DuckDB alternative must demonstrate equivalent bounded memory/cancel
  semantics to pass `EXP-001`.

## 6. Interfaces

```rust
// crates/analytics (engine-neutral)
#[async_trait]
pub trait AnalyticsEngine: Send + Sync {
    async fn query(&self, plan: AnalyticsQuery, ctx: &QueryContext) -> Result<QueryResult, AnalyticsError>;
    async fn explain(&self, plan: &AnalyticsQuery) -> Result<PlanExplain, AnalyticsError>;
}

pub struct QueryContext {
    pub tenant: TenantScope,
    pub memory_limit_bytes: usize,
    pub timeout: Duration,
    pub cancel: CancellationToken,
    pub max_result_rows: usize,
    pub freshness_requirement: Option<Duration>,
}

pub struct QueryResult {
    pub batches: Vec<RecordBatch>,   // Arrow streaming cursor
    pub meta: QueryMeta,             // engine, blocks/row_groups pruned, bytes_read, projections_used, freshness, degraded
}

#[async_trait]
pub trait ProjectionRunner: Send + Sync {
    async fn process_due(&self, limit: usize, lease: Lease) -> Result<RunStats, AnalyticsError>;
    async fn rebuild(&self, projection_id: Uuid, version: i32, cancel: CancellationToken) -> Result<(), AnalyticsError>;
    async fn freshness(&self, projection_id: Uuid) -> Result<Freshness, AnalyticsError>;
}

#[async_trait]
pub trait ProjectionStore: Send + Sync {
    async fn upsert_buckets(&self, tx: &mut PgConnection, rows: &[BucketRow], fence: Fence) -> Result<u64, StorageError>;
    async fn delete_buckets(&self, tx: &mut PgConnection, range: BucketRange) -> Result<u64, StorageError>;
    async fn advance_watermark(&self, tx: &mut PgConnection, projection_id: Uuid, version: i32, wm: Watermark, fence: Fence) -> Result<(), StorageError>;
}
```

## 7. Transactions, concurrency, ordering

- Definition version changes + active-pointer flip in one transaction; running jobs are
  fenced by `(projection_id, version, fencing_token)`.
- Bucket recompute takes a per-`(projection_id, bucket_start)` advisory transaction lock
  (or serializes via the outbox claim) so concurrent workers cannot publish interleaved
  values; recompute result is written atomically with watermark advance.
- Outbox rows are claimed with leases/fencing; stale worker commits affect zero rows
  (INV-R2). Duplicate delivery of the same outbox row is harmless (recompute idempotent).
- Query snapshot: block manifest visible set and PG relational reads use a consistent
  snapshot/REPEATABLE READ; readers never see a partially rebuilt version (version flip is
  atomic).

## 8. Failure behaviour

| Failure | Behaviour |
| --- | --- |
| Block checksum/corrupt | Query fails explicitly; never returns zero rows; block rebuild/erasure queued |
| Engine/worker crash mid-bucket | Transaction rolls back; lease expires; recompute retry idempotent |
| Rebuild crash | Old version remains active; new version resumes or restarts; flip only when complete |
| Projection lag past SLO | `status='stale'`, freshness returned; consumers requiring fresh data wait or fail explicitly |
| Memory limit/timeout | `ResourceExhausted`/`Timeout`, spill files released |
| Missing projection source | Rebuild from blocks; error surfaced if canonical source unavailable |
| `EXP-001` engine switch | Interfaces/tests keep parity; plan explain/meta fields mapped to common shape |

## 9. Observability

`analytics_query_duration_seconds{workload,engine}`, `analytics_blocks_scanned_total`,
`analytics_blocks_pruned_total`, `analytics_row_groups_pruned_total`,
`analytics_bytes_read`, `analytics_memory_peak_bytes`, `analytics_spill_bytes`,
`analytics_queries_failed_total{reason}`, `projection_freshness_seconds{projection}`,
`projection_lag_events`, `projection_rebuild_progress`, `projection_worker_lag_seconds`,
`projection_buckets_recomputed_total`. Traces include plan strategy and pruning counts.
Readiness covers projection worker progress and engine health.

## 10. Testing and experiment gates

- **Correctness oracle:** every workload + projection matches a PostgreSQL SQL reference
  on a fixture corpus (late events, out-of-order occurred_at, merged identities, erased subjects, empty partitions).
- **Pruning assertions:** `QueryMeta` proves only requested columns/row groups/blocks
  were read; unprojected payload columns not decoded.
- **Memory limits:** low memory pool forces spill or explicit `ResourceExhausted`; no
  process memory growth past budget; cancellation mid-scan frees resources.
- **Projection invariants:** incremental output == rebuild output; duplicate outbox
  delivery changes nothing; late event updates correct bucket; retention deletes only
  expired buckets; erasure removes/recomputes subject data.
- **`EXP-001`:** same Parquet + PG fixtures through DataFusion and DuckDB candidates;
  record latency, memory control, spill, cancellation, binary/build impact, license; decide
  engine before enabling default execution. Publish raw results under `benchmarks/`.
- **`EXP-002`/`EXP-003`:** block/row-group sizing and whole-block-vs-chunk retrieval;
  provider handles both without plan changes.
- **Parity:** golden JSON comparison for dashboard endpoints using the
  `event_volume_hourly` compatibility adapter (FEATURE_PARITY F1/F13).

## 11. Performance objectives, limitations, dependencies

- Objectives (latency per workload, scan throughput, memory ceiling) are set after
  `EXP-001` and capacity model publication (OQ-03); this spec enforces mechanisms
  (pruning, projection preference, streaming, bounded memory) rather than invented numbers.
- Limitations: no sub-second exact queries over unbounded raw history; projections are
  eventually consistent; `count_distinct` exact only unless a documented approximation
  (never for correctness-critical totals); no cross-shard transactions (ADR-015).
- Dependencies: blocks/manifest (`storage-engine.md`, `storage-format.md`), outbox/tasks
  (`streaming-engine.md`), identity merge groups (`customer-identity.md`), retention and
  erasure (`retention.md`, `customer-erasure.md`), resource limits
  (`resource-management.md`).

## 12. Acceptance criteria

1. `AnalyticsEngine` and `ProjectionRunner` contracts implemented (DataFusion or chosen
   engine) with `EXP-001` evidence recorded; engine swap touches only the implementor.
2. `BlockTableProvider` demonstrates projection + predicate pushdown and statistics
   pruning with assertions and query metadata.
3. Projection framework supports definition versioning, outbox-driven maintenance,
   watermark/live freshness, late-event upsert, rebuild, retention and erasure; parity
   tests against SQL oracle and rebuild == incremental pass.
4. `analytics.event_volume_hourly` reads served by projection behind compatibility
   adapter with identical response semantics; triggers removable only after backfill
   parity, dual-run agreement and rollback exercise (legacy removal gate).
5. Query memory/time/cancel limits enforced; storage/query failures surface as explicit
   errors/staleness, never zero/empty substitutes.
6. All dashboard analytics/overview/usage endpoints keep existing envelopes under golden
   comparison during migration.
