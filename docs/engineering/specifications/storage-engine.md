# Storage engine specification

Status: **Recommended** (ADR-003/ADR-018). Defines PostgreSQL durable event storage: the
partitioned row log (hot/acknowledgement target), immutable Parquet block store and
crash-safe manifest, hybrid reader, partition policy and storage interfaces.

Related: [ARCHITECTURE.md](../ARCHITECTURE.md) §5, [ADR-003](../adr/ADR-003-hybrid-log-and-columnar-blocks.md),
[ADR-004](../adr/ADR-004-parquet-block-format-zstd.md), [ADR-017](../adr/ADR-017-single-migration-chain.md),
[event-model.md](event-model.md), [storage-format.md](storage-format.md),
[compaction.md](compaction.md), [retention.md](retention.md), [customer-erasure.md](customer-erasure.md),
[segmentation-engine.md](segmentation-engine.md), tasks `STO-001`..`STO-008`, `FMT-003`, `FMT-005`.

Evidence labels: **[V]** verified in repo, **[H]** historical measurement, **[C]**
calculated, **[M]** modelled, **[A]** assumption, **[U]** unresolved.

## 1. Responsibilities and source of truth

- Own durable event persistence in PostgreSQL: row-log append (the **acknowledgement
  boundary**), block storage/manifest, atomic transitions, hybrid reads, partition lifecycle.
- **Not** the logical event format ([event-model.md](event-model.md), [storage-format.md](storage-format.md)),
  compaction scheduling/erasure orchestration ([compaction.md](compaction.md),
  [customer-erasure.md](customer-erasure.md)), ingestion protocol ([ingestion-engine.md](ingestion-engine.md)).

Current state [V]: `events.events` daily RANGE partitions on `occurred_at`, composite PK
`(occurred_at, event_id)`, JSONB properties ≤32 KB, two B-trees (`(user_id, occurred_at
DESC)`, `(type, user_id, occurred_at DESC)`), `ingest_dedupe` bounded 24 h, partition
maintenance tick every 60 s with a DEFAULT partition.

## 2. Row log (`events.event_log`, migration alias `events.events`)

- Partitioned table, daily RANGE partitions on `occurred_at`; PK `(occurred_at, event_id)`
  preserved for partition-wise uniqueness; UNIQUE `event_id` is **not** globally enforced
  pre-dedupe (dedupe table handles window; blocks enforce per-window uniqueness).
- Columns: canonical envelope fields; `properties` stored as canonical JSON (JSONB or
  `BYTEA` canonical bytes; JSONB chosen for hot ad-hoc reads, byte-identical canonical JSON
  written by codec — whichever `FMT-005`/`EXP-004` selects, the logical content is identical).
- Indexes while in log only: `(customer_id, occurred_at DESC)`, `(event_type, customer_id,
  occurred_at DESC)`, optionally `(occurred_at)` BRIN; drop secondary indexes on sealed rows
  with partitions? Rows are deleted/retired by compaction; index footprint measured by
  `EXP-004`. No analytics rollup triggers (removed by `ANA-003`/`LEG-001`).
- Append-only from ingestion; updates/deletes only by compaction retirement, retention
  partition drop and erasure rewrite.

### 2.1 Partition policy (FMT-005)

- Pre-create partitions for a horizon (default 7 days ahead, configurable); maintenance role
  creates ahead and (retention lifecycle owns expired-partition deletion; maintenance tick creates horizon/drains DEFAULT) after retention policy.
- **DEFAULT partition:** retained for safety, but alerts when rows land in it; inserting
  out-of-range events is prevented by pre-creation + acceptance range check; a maintenance
  path moves stray rows into proper partitions and surfaces failures (fixes TD-06).
- Partition naming/DDL lives only in `storage`/`migrators`; no SQL in engine/app (ADR-016).
- Partition creation uses a versioned migration/DDL but runtime maintenance is idempotent and
  uses `IF NOT EXISTS`; drops gated by retention spec and manifest check.

## 3. Block store (`events.event_blocks`)

```sql
CREATE TABLE events.event_blocks (
    block_id            uuid PRIMARY KEY DEFAULT uuidv7(),
    format_version      smallint NOT NULL DEFAULT 1,
    writer_version      text NOT NULL,
    schema_fingerprint  bytea NOT NULL CHECK (octet_length(schema_fingerprint) = 32),
    promoted_version    integer NOT NULL DEFAULT 0,
    level               smallint NOT NULL DEFAULT 0 CHECK (level >= 0),
    window_start        timestamptz NOT NULL,
    window_end          timestamptz NOT NULL CHECK (window_end > window_start),
    row_count           bigint NOT NULL CHECK (row_count > 0),
    uncompressed_bytes  bigint NOT NULL CHECK (uncompressed_bytes >= 0),
    compressed_bytes    bigint NOT NULL CHECK (compressed_bytes >= 0),
    codec               text NOT NULL,
    checksum_sha256     bytea NOT NULL CHECK (octet_length(checksum_sha256) = 32),
    stats               jsonb NOT NULL DEFAULT '{}'::jsonb,
    generation          integer NOT NULL DEFAULT 1 CHECK (generation >= 1),
    state               text NOT NULL DEFAULT 'building'
                        CHECK (state IN ('building','ready','retiring','deleted')),
    superseded_by       uuid REFERENCES events.event_blocks(block_id),
    data                bytea NOT NULL CHECK (octet_length(data) <= 268435456),
    created_at          timestamptz NOT NULL DEFAULT now(),
    ready_at            timestamptz
);
```

- Table name/schema final naming in `FMT-003`/`MIG-002`; creating a block row with `data`
  and `state='building'`, updating to `ready` only after checksum verification, is idempotent
  by `block_id`.
- `BYTEA` uses PostgreSQL TOAST out-of-line storage; large values benefit from compression?
  PostgreSQL TOAST may attempt compression on already-zstd data (harmless, storage must be
  measured); `EXP-004` compares `storage external` vs `compressed` vs `plain` and application
  chunking if needed. Whole block ≤256 MB compressed hard cap.
- Blocks are immutable: any change creates a new `block_id` (new generation) and sets
  `superseded_by` on the old row; bytes never updated in place.

## 4. Manifest and crash-safe visibility (FMT-003)

```sql
CREATE TABLE events.block_manifest (
    manifest_id    bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    scope          text NOT NULL,             -- e.g. 'dataset' or event_type family
    epoch          bigint NOT NULL,           -- monotonically increasing committed epoch
    window_start   timestamptz NOT NULL,
    window_end     timestamptz NOT NULL,
    visible_blocks uuid[] NOT NULL,           -- block_ids readable for this window
    cutoff         timestamptz NOT NULL,      -- log rows with occurred_at < cutoff and compacted are not read
    notes          jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at     timestamptz NOT NULL DEFAULT now(),
    UNIQUE (scope, epoch)
);
```

- **Visibility rule:** readers resolve visible block set from the latest committed manifest
  epoch in their statement snapshot; a block is visible only when it is in `visible_blocks`
  and `state='ready'`. Log rows in windows covered by the manifest (`occurred_at < cutoff`
  / row marked compacted) are excluded from hybrid reads, preventing duplicates.
- **Atomic transition protocol (writer):**
  1. insert `event_blocks` row (`building`) + bytes; verify checksum;
  2. in one transaction: update block `state='ready'`, optionally mark old generations
     `superseded_by`/`retiring`, insert new `block_manifest` epoch;
  3. commit (durable boundary);
  4. after commit: delete/retire source log rows in bounded batches (`STO-003`), update states.
  A crash before step 2 commit leaves an invisible `building` block (GC); a crash after
  commit leaves the new visible state and old rows still present (hybrid reader excludes them
  per cutoff; GC resumes). No state loses or duplicates events (INV-D2/D3).
- `cutoff` must be advanced only to a time window whose log rows are fully included in a
  visible block generation; sealer computes cutoff conservatively. Late events after seal
  trigger re-seal (`compaction.md`).
- Old manifest epochs are retained for a bounded history (audit/diagnostics) and cleaned by
  lifecycle; readers can pin an epoch for consistent multi-block scans (`STO-004`).

## 5. Hybrid reader (STO-004)

```rust
pub struct EventQuery {
    pub time_range: Option<(DateTime<Utc>, DateTime<Utc>)>,
    pub customer_id: Option<CustomerId>,
    pub event_types: Vec<EventType>,
    pub filter: Option<FilterExpr>,       // pushdown where supported
    pub projection: ColumnProjection,
    pub limit: Option<u64>,
    pub snapshot: Option<ReadSnapshot>,   // pinned manifest epoch + PG snapshot
}
pub trait EventReader {
    async fn scan(&self, q: EventQuery) -> Result<EventStream, StorageError>;
    async fn count_estimate(&self, q: &EventQuery) -> Result<CountEstimate, StorageError>;
}
```

- Resolve snapshot: one PostgreSQL snapshot (REPEATABLE READ) + latest manifest epoch ≤
  snapshot. Visible blocks pruned by window/type/promoted stats; remaining rows scan Parquet
  bytes streaming; log tail queried via SQL for windows above cutoff/not fully sealed.
- Ordering: merge log and blocks enforcing `occurred_at` order (stable tie-break
  `event_id`); streaming merge bounded memory. Duplicate prevention: log rows in sealed
  windows excluded via cutoff / row compacted marker.
- Projection pushdown: only requested columns decoded; raw properties only when requested.
  Predicate pushdown: row-group stats pruning; residual evaluated in engine.
- Consistent results during concurrent seal: the snapshot's manifest/epoch + log visibility
  never yields duplicate/missing events (fence by cutoff). Erasure tombstone filters apply.
- Errors loud: corrupt block/checksum error fails the query (unless a caller explicitly
  requests partial-with-errors for diagnostics, which returns structured error metadata).

## 6. Storage repository interface (STO-001/STO-002)

```rust
#[async_trait]
pub trait EventLogRepo {
    async fn append_chunk(&self, tx: &mut PgTx, events: &[PreparedEvent]) -> Result<AppendOutcome, StorageError>;
    async fn mark_compacted(&self, block_id: BlockId, ranges: &[TimeRange]) -> Result<u64, StorageError>;
}
#[async_trait]
pub trait BlockRepo {
    async fn stage_block(&self, tx: &mut PgTx, meta: &BlockMeta, bytes: &[u8]) -> Result<(), StorageError>;
    async fn commit_generation(&self, tx: &mut PgTx, transition: ManifestTransition) -> Result<ManifestEpoch, StorageError>;
    async fn load_block(&self, id: BlockId) -> Result<BlockRecord, StorageError>;
    async fn visible_blocks(&self, snapshot: &ReadSnapshot) -> Result<Vec<BlockMeta>, StorageError>;
}
```

- **Append contract:** one call appends a bounded chunk of canonical events, dedupe rows,
  outbox/signal rows (via durable runtime adapter) in the **same transaction**; deterministic
  ordering; returns per-event disposition (`accepted/duplicate/rejected`); no side effects
  before commit (ING-001 uses it). Chunk size bounded (≤250 fast path records / 512 KB body
  limits preserved [V]).
- SQL only in `storage`; engine uses traits (ADR-016).

## 7. Correctness invariants

- INV-D1 (ack after commit), INV-D2 (manifest atomicity), INV-D3 (no loss/dup on
  compaction/retention/erasure), INV-C1 (dedupe boundary), INV-C2 (consumers never read past
  uncommitted compacted state), INV-R2 (lease/fencing on compaction/erasure writers),
  INV-R4 (loud corruption errors).
- Readers must never return a block whose checksum fails or whose manifest state is not
  `ready`; never return duplicate events across log/blocks; never skip events at
  seal/cutoff boundary.

## 8. Concurrency

- Multiple writers append concurrently via ordinary PostgreSQL transactions; partitions
  avoid table-wide locks; `ON CONFLICT` handles dedupe race deterministically (existing
  pattern [V]).
- Sealers for the same window are serialized by advisory lock or manifest-scoped task claim
  with fencing; readers are lock-free (MVCC snapshot).
- GC of building blocks/old manifests is idempotent, fenced, and never deletes a visible
  block.

## 9. Resource constraints

- Append chunk bounded in rows/bytes; no long-running transaction holding locks across
  network/provider calls (outbox rows only, not external effects).
- Block reads stream row groups; query memory/time limits from resource-management; cancel
  supported.
- Compaction writes bounded by block cap; WAL volume monitored (`EXP-004`).

## 10. Security

- Dedupe/outbox/event writes in one transaction cannot be bypassed by tenant payload
  (server-owned fields). Tenant scope enforced at repository predicate (optional shared mode
  per ADR-019). PII confinement per event-model/security-model. Least-privilege DB roles:
  ingestion role cannot read archive? (see security-model; table ownership/grants defined by
  MIG-002).
- Direct block access never bypasses checksum/manifest.

## 11. Migration requirements

- Existing `events.events` becomes the row log (rename/alias in migration chain; no data
  copy for hot partitions). Existing triggers on analytics removed only after projection
  parity (`ANA-003`).
- New tables (`event_blocks`, `block_manifest`, promoted registry) created via single
  versioned migration chain (ADR-017); no embedded DDL.
- Backfill of existing partitions into blocks (`STO-005`) is optional per OQ-13; supports
  full backfill and expiry-only. Backfill writes blocks via sealer, verifies row-count/logical
  checksum, commits manifest, then retires source rows/partitions.
- Existing row readers migrate to hybrid reader behind adapter; legacy row scans removed by
  `LEG-001` after parity.

## 12. Observability

Metrics: append latency/rows per chunk, log table/partition bytes, index bytes, blocks per
level/window, manifest epoch, sealer/GC lag, compaction bytes read/written, hybrid read bytes
from log vs blocks, blocks pruned, checksum failures, partition DEFAULT rows (alert), disk
headroom. Events: manifest transition, block state changes, corruption quarantines.

## 13. Test requirements

- Unit: repository SQL against disposable PG (`testkit`), partition routing, chunk bounds,
  cutoff boundary logic, manifest visibility rules.
- Integration: concurrent append races (same event_id/message_id), seal→manifest→retire
  protocol with crash injection at every step (INV-D2), hybrid read under concurrent seal,
  block corruption error, late event re-seal duplicates prevention.
- Property: random event chunks → append → seal → hybrid read equals committed multiset;
  reconcile counts/checksums.
- Failure: kill app/DB connection at protocol steps; restart begins invisible blocks GC and
  completes retirement; stale sealer fenced.
- Benchmarks: append throughput/latency and block read vs log read (`EXP-004`, `PERF-001`);
  no fabricated thresholds.

## 14. Acceptance criteria

- Row log append commits event + dedupe + outbox atomically with bounded chunks and
  deterministic ordering (`STO-001`).
- Block store staging/visibility protocol crash-safe; checksum verified on read (`STO-002`,
  `STO-003`, `FMT-003`).
- Hybrid reader returns exactly the committed multiset with projection/stats pushdown
  (`STO-004`).
- Partition policy pre-creates, alerts on DEFAULT, retention drop is safe (`FMT-005`,
  `STO-006`).

## 15. Open questions / dependencies

- OQ-05/06 storage format parameters; OQ-11 durability settings; OQ-13 backfill vs expiry;
  OQ-17 extensions (default none). OQ-01 tenant column/RLS only if shared mode chosen.
