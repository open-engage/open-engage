# PostgreSQL 18 internals and persistence alternatives

Research date: 2026-12-31. Scope: how PostgreSQL 18 behaves as the durable substrate for the
event store, and how ten candidate persistence representations compare. This document uses
primary PostgreSQL 18 documentation and repository facts; **no new database measurements
were executed in this research goal**. Historical numbers from the archived 2026-12-30 plan
are quoted as *Measured (historical), requiring reproduction*.

Evidence labels: **Verified** (repo at HEAD `4606307`), **Measured (historical)** (archived,
not re-run), **Calculated** (formula from stated inputs), **Modelled** (assumptions),
**Assumption**, **Unresolved**.

Primary sources: PostgreSQL 18 docs at <https://www.postgresql.org/docs/18/> —
[WAL](https://www.postgresql.org/docs/18/wal.html), [WAL settings](https://www.postgresql.org/docs/18/runtime-config-wal.html), [MVCC](https://www.postgresql.org/docs/18/mvcc.html), [TOAST](https://www.postgresql.org/docs/18/storage-toast.html),
[partitioning](https://www.postgresql.org/docs/18/ddl-partitioning.html), [index types](https://www.postgresql.org/docs/18/indexes-types.html), [tablespaces](https://www.postgresql.org/docs/18/manage-ag-tablespaces.html), [routine vacuuming](https://www.postgresql.org/docs/18/routine-vacuuming.html),
[explicit locking](https://www.postgresql.org/docs/18/explicit-locking.html), [SELECT](https://www.postgresql.org/docs/18/sql-select.html), [NOTIFY](https://www.postgresql.org/docs/18/sql-notify.html), [COPY](https://www.postgresql.org/docs/18/sql-copy.html),
[populating a database](https://www.postgresql.org/docs/18/populate.html), [PREPARE](https://www.postgresql.org/docs/18/sql-prepare.html), [protocol](https://www.postgresql.org/docs/18/protocol.html), [PITR](https://www.postgresql.org/docs/18/continuous-archiving.html), [logical replication](https://www.postgresql.org/docs/18/logical-replication.html), [system information functions](https://www.postgresql.org/docs/18/functions-info.html).

## 1. Repository facts that constrain the design

- `events.events` is a **partitioned heap**: daily `RANGE` partitions on `occurred_at`, a
  `DEFAULT` partition, `fillfactor = 100`, composite `PRIMARY KEY (occurred_at, event_id)`,
  `properties jsonb` with `jsonb_typeof = 'object'` and `pg_column_size(properties) <= 32768`,
  and two secondary B-trees: `(user_id, occurred_at DESC)` and
  `(type, user_id, occurred_at DESC)` (**Verified**, `docs/specs/02-database-schema.sql`).
- `events.ingest_dedupe` has PK `event_id`, a partial unique index on `message_id`, an expiry
  index, a 32-byte `content_hash` (v1), and default 24 h expiry (**Verified**).
- Three statement-level triggers on `events.events` maintain
  `analytics.event_volume_hourly` inside the writing transaction: each touched UTC hour
  performs an `UPDATE` of one bucket row (with `INSERT ... ON CONFLICT` fallback)
  (**Verified**, schema lines ~2372–2440). This adds write amplification, WAL and a hot row
  per source/hour.
- The app pool defaults to 20 connections shared by HTTP and all in-process workers
  (**Verified**, `CURRENT_STATE.md`); there is no separate analytics/compaction role pool yet.
- No Parquet/Arrow/DataFusion/DuckDB dependency exists in the workspace (**Verified**).

## 2. WAL generation, group commit and checkpoints

PostgreSQL writes every change to the write-ahead log before dirty pages reach disk
([WAL](https://www.postgresql.org/docs/18/wal.html)). WAL volume is driven by heap inserts,
index inserts, TOAST writes, trigger updates and full-page images (`full_page_writes`)
written when a page is first modified after a checkpoint. At the repository's ingest path,
one accepted event writes: one heap tuple + PK index entry + two secondary index entries +
one dedupe row and its indexes + journey signal row(s) + dirty-user upsert + one trigger
`UPDATE` of a shared rollup row (all **Verified** as participating tables). WAL bytes per
event therefore exceed heap row bytes; a modelled range of **1.5–3× row bytes** is an
assumption that must be measured by `pg_walinspect`/`pg_stat_wal` in an experiment.

- **Group commit:** concurrent committing transactions can share one WAL flush, so commit
  throughput scales better than fsync latency alone suggests; the latency floor remains the
  flush when `synchronous_commit = on`. The durable acknowledgement boundary in
  `ARCHITECTURE.md` is commit with `synchronous_commit = on` and `fsync = on` [V in docs].
  Group commit rewards concurrent short transactions but does not make a single transaction
  faster; `commit_delay`/`commit_siblings` trade latency for batching
  ([WAL settings](https://www.postgresql.org/docs/18/runtime-config-wal.html)).
- **WAL compression** (`wal_compression`, e.g. LZ4/Zstd where built) reduces archived WAL
  volume at CPU cost; it does not reduce logical WAL generation.
- **Checkpoints** flush dirty buffers and bound recovery time. Longer intervals reduce
  full-page-write amplification but lengthen crash recovery; `max_wal_size` bounds WAL
  retained between checkpoints ([WAL settings](https://www.postgresql.org/docs/18/runtime-config-wal.html)).
  A 64–256 MB Parquet block written as one `BYTEA` is a large WAL record; TOAST chunks add
  their own WAL records.
- **Bulk load guidance:** for large imports, load into an unindexed staging table with
  `COPY`, then create indexes after load, because per-row index maintenance is the dominant
  cost ([populate](https://www.postgresql.org/docs/18/populate.html)). Public ingestion
  cannot use raw table writes; it must keep identity, schema, dedupe and downstream work.

## 3. Heap tuples, MVCC, TOAST, BYTEA, large objects

- **MVCC:** an `INSERT` writes one tuple; an `UPDATE` writes a new tuple version and marks
  the old one dead; `DELETE` marks tuples dead. Dead tuples are reclaimed by `VACUUM`
  ([MVCC](https://www.postgresql.org/docs/18/mvcc.html)). Append-only event partitions are
  friendly to MVCC, but the trigger-maintained hourly rollup row is updated by every ingest
  statement, creating dead tuples, row-lock serialisation and vacuum churn.
- **Heap tuple overhead:** each row has an `ItemIdData` line pointer (4 bytes), a heap tuple
  header (23 bytes, aligned to 24 on 8-byte alignment), optional null bitmap, and column
  data. Fixed envelope columns (two timestamps, UUID, `user_id`, `type`, `message_id`,
  `anonymous_id`, `source`) add roughly 100–160 bytes before the JSONB value; this is a
  **Calculated** structural minimum, not a measured row size.
- **JSONB:** binary JSON with a small header, sorted/deduplicated keys; its size is close to
  the textual input plus key/container overhead. The 32 KB check uses binary
  `pg_column_size`, so a 32 KB JSON document fits the constraint. JSONB parsing and
  serialization cost CPU on every write and every read.
- **TOAST:** variable-length attributes above roughly 2 KB are compressed and/or moved
  out-of-line into a per-table TOAST table in ~2 KB chunks
  ([TOAST](https://www.postgresql.org/docs/18/storage-toast.html)). Large JSONB properties
  therefore pay TOAST chunk WAL and fetch cost; inline small JSONB does not. A 64–256 MB
  Parquet block stored as `BYTEA` will be TOASTed into thousands of chunks. Setting the
  column `STORAGE EXTERNAL` avoids recompressing an already Zstd-compressed block; the whole
  value is still detoasted on read, so a query needing one column still transfers the whole
  block from PostgreSQL to the app.
- **Large objects (`pg_largeobject`):** chunked, streamable, transactionally managed and
  WAL-logged, with `lo_*` APIs and orphan-cleanup concerns. They avoid the single-value
  detoast but add catalog rows, chunk indexes and lifecycle complexity ([TOAST](https://www.postgresql.org/docs/18/storage-toast.html)
  and large object docs in the PG 18 manual). For 64–256 MB immutable blocks, `BYTEA` with
  manifest metadata is simpler; large objects remain an alternative only if block-level
  streaming/partial reads are shown necessary (`EXP-003`).
- **Historical fixture [H]:** one million synthetic events grew the database by
  1,124,229,120 bytes, ~1,124 B/event, including unconsumed signals and table/index growth,
  excluding WAL, backups and external storage. That is **2.20×** the 512-byte raw payload
  (**Calculated**). Linear extrapolation to 1,000,000 events/s would imply ~1.124 GB/s of
  database growth (~97 TB/day) before WAL — a **Calculated** scaling of a small-payload
  synthetic fixture, not evidence that this rate is achievable.

## 4. Binary COPY, prepared statements and protocol overhead

- **Wire protocol:** PostgreSQL uses a message protocol; each statement requires a round trip
  unless clients pipeline or use multi-statement batches
  ([protocol](https://www.postgresql.org/docs/18/protocol.html)). Per-event single-statement
  ingest multiplies round trips and parse/plan cost.
- **Prepared statements:** `PREPARE`/`EXECUTE` (and the extended-protocol Parse/Bind/Execute
  path drivers use) avoids repeated parsing/planning
  ([PREPARE](https://www.postgresql.org/docs/18/sql-prepare.html)). For set-based ingestion,
  one statement with array/unnest parameters is preferable to 250 executions; generic plans
  and parameter sniffing must be checked.
- **Binary `COPY`:** `COPY ... FROM STDIN (FORMAT binary)` streams tuples with minimal
  parsing and is the documented bulk-load path ([COPY](https://www.postgresql.org/docs/18/sql-copy.html),
  [populate](https://www.postgresql.org/docs/18/populate.html)). It fires triggers and
  checks constraints but bypasses the application's per-record validation, identity
  resolution and dedupe; it is appropriate for staging/import buffers, not the public
  ingest transaction boundary.
- **Extension opportunity:** binary COPY into a staging table plus set-based merge into the
  event log could reduce ingest CPU for bulk imports, but it must preserve per-record
  receipt semantics, dedupe and downstream rows (`ingestion-protocols.md`).

## 5. Partitioning and pruning

- Daily `RANGE` partitions on `occurred_at` allow **partition pruning** at plan/execution
  time when queries constrain `occurred_at`, and `DROP TABLE`/`DETACH PARTITION` for
  retention ([partitioning](https://www.postgresql.org/docs/18/ddl-partitioning.html)).
  Queries that filter only on `user_id` or `type` without a time bound must scan every
  partition's index.
- Each partition has its own indexes; B-tree depth and planning cost grow with partition
  count. Daily partitions are appropriate for 30–90 day retention; hourly partitions would
  multiply relation count for little gain.
- **Default partition hazard:** attaching a new partition scans the `DEFAULT` partition under
  `ACCESS EXCLUSIVE` and fails if it contains rows for the new range; keep it empty and
  create future partitions ahead of time (**Verified** schema comment). Partition DDL also
  takes locks that block concurrent ingest into that partition.
- **Runtime pruning** works with parameters and `now()`-stable expressions; verify with
  `EXPLAIN (ANALYZE, BUFFERS)` on the actual query shapes. Partition-wise joins/aggregates
  exist but do not turn heap scans into columnar scans.

## 6. Index types, tablespaces and access paths

- **B-tree** is the default equality/range index; it is the right structure for the two
  existing secondary lookup paths. Index entries add WAL on every insert and can bloat from
  random key order. UUIDv7/append-only `occurred_at` keeps the PK insert on the right edge;
  `(user_id, occurred_at)` is effectively random across users.
- **BRIN** stores per-block-range min/max and is tiny for naturally clustered columns
  ([index types](https://www.postgresql.org/docs/18/indexes-types.html)). With daily
  partitioning, `occurred_at` is already pruned by partition; the schema comment correctly
  notes BRIN is redundant unless partitions grow very large.
- **GIN** accelerates `jsonb_path_ops`, full-text and `pg_trgm` containment, but has high
  write amplification (pending list, multiple entries per value). Indexing every JSONB
  property multiplies WAL and size; do not add a general JSONB index by default.
- **GiST** supports ranges, KNN and lossy trigram matching; **hash** supports equality only;
  **SP-GiST** suits some range/prefix cases. None replaces columnar scans for analytical
  predicates.
- **Covering indexes / index-only scans** avoid heap fetches only when the visibility map is
  set (post-vacuum) ([index types](https://www.postgresql.org/docs/18/indexes-types.html));
  on freshly inserted append-only rows the visibility map is not immediately all-visible.
- **Tablespaces** place tables/indexes on chosen storage volumes
  ([tablespaces](https://www.postgresql.org/docs/18/manage-ag-tablespaces.html)). They are
  an operational placement tool for hot log vs warm blocks, not isolation: all tablespaces
  share the same WAL, checkpointer, buffer pool and backup. Moving a table between
  tablespaces copies files under lock. Keep tablespaces optional and out of the default
  single-node contract.

## 7. Vacuum, XID consumption and lock contention

- **Vacuum** reclaims dead tuples, freezes old XIDs and updates the visibility map
  ([routine vacuuming](https://www.postgresql.org/docs/18/routine-vacuuming.html)).
  Append-only partitions with `fillfactor = 100` and no updates need little vacuuming until
  frozen, but dedupe expiry deletes, queue tables, TOAST churn and the hourly rollup row
  create dead tuples. The schema configures per-partition autovacuum scale factor 0.05 and
  threshold 1000 (**Verified**).
- **Long transactions and snapshots** hold back the vacuum horizon (`xmin`), causing bloat
  across the whole database, including TOAST. Analytics scans and held snapshots must be
  time-bounded.
- **XID consumption:** writing transactions consume a 32-bit transaction ID (2^32 ≈ 4.295
  billion before wraparound; `autovacuum_freeze_max_age` defaults to 200 million old in the
  manual). XIDs are consumed per writing transaction, not per row:
  - 1,000,000 single-event transactions/s → 4.295e9 / 1e6 = 4,295 s ≈ **71.6 minutes** per
    full XID cycle (**Calculated**);
  - batches of 250 events at 1,000,000 events/s → 4,000 tx/s → ≈ **12.4 days** per cycle;
  - 1,000 tx/s → ≈ **49.7 days** per cycle.
  This strongly favours bounded multi-row chunks over per-event commits and argues against
  long-lived open transactions. Subtransactions/savepoints also consume XIDs.
- **Lock contention:** PostgreSQL row locks are held until transaction end
  ([explicit locking](https://www.postgresql.org/docs/18/explicit-locking.html)). The
  trigger's `UPDATE` of one `analytics.event_volume_hourly` row per source/hour serialises
  all concurrent ingest transactions touching the same bucket; the row is a hotspot even
  when the count is eventually correct. Identity updates, dedupe `ON CONFLICT` inserts and
  FK/key-share locks can create secondary hotspots. `lock_timeout` and bounded chunks limit
  blast radius. `FOR UPDATE SKIP LOCKED` provides non-blocking queue claims
  ([SELECT](https://www.postgresql.org/docs/18/sql-select.html)).

## 8. Replication, backup and PITR

- **Physical streaming replication** ships WAL to standbys; synchronous modes
  (`remote_write`, `on`, `remote_apply`) trade commit latency for replica durability
  ([WAL settings](https://www.postgresql.org/docs/18/runtime-config-wal.html)). A physical
  replica is byte-identical, including Parquet `BYTEA` blocks and TOAST. Read replicas can
  offload read-only analytics but lag and do not remove primary write amplification.
- **Logical replication** decodes WAL into row-level changes using publications and replica
  identity ([logical replication](https://www.postgresql.org/docs/18/logical-replication.html)).
  It requires `wal_level = logical`, does not replicate DDL/sequence state, has schema and
  replica-identity constraints, and a lagging slot can retain WAL indefinitely. It is not a
  backup and not needed in the mandatory single-cluster design.
- **Backup/PITR:** base backup plus continuous WAL archiving restores to a point in time
  ([continuous archiving](https://www.postgresql.org/docs/18/continuous-archiving.html)).
  WAL archive volume is a direct cost of the row-log write rate; block compaction adds WAL
  while rewriting. Restore/PITR drills with manifests and blocks are `EXP-008` and must
  measure RPO/RTO; no restore has been exercised in this goal (**Unresolved**).
- **Advisory locks** coordinate single-writer tasks (partition maintenance, compaction),
  but they are session-scoped, not replicated and not a correctness fence under connection
  pooling; ownership must still be validated by a fencing token in the same transaction as
  the write.
- **LISTEN/NOTIFY** delivers notifications on commit to listening sessions, with no
  durability and no historical replay ([NOTIFY](https://www.postgresql.org/docs/18/sql-notify.html)).
  It is a wake-up hint only; outbox rows and claims are the durable mechanism.

## 9. Commit-order visibility anomaly

A sequence value is allocated before commit and is not transactional. Example:

1. Transaction A calls `nextval` → 100, inserts event A, remains open.
2. Transaction B calls `nextval` → 101, inserts event B, commits.
3. A consumer sees B (seq 101) and advances a "processed up to 101" checkpoint.
4. A commits; event A (seq 100) becomes visible **behind** the checkpoint and is never
   processed. Rollbacks leave permanent gaps; cached sequences jump.

The visible order is commit order, which differs from allocation order. Safe designs:
claim work by row state (`FOR UPDATE SKIP LOCKED` + state transition committed with the local
effect), or advance ordered watermarks only past rows whose `xmin` is below
`pg_snapshot_xmin(pg_current_snapshot())` minus safety margin
([snapshot functions](https://www.postgresql.org/docs/18/functions-info.html)), or use a
single-writer per-stream allocator. `ARCHITECTURE.md` §7 and ADR-007 choose row-state claims
for queues plus a horizon-safe watermark for ordered streams, proven by a concurrency test.

## 10. Sharding boundary

One PostgreSQL cluster is the default (ADR-001/ADR-015). Vertical scaling, role separation
and read replicas come first; virtual shards and multiple databases are an optional
deployment mode. Across shards there are no distributed transactions: ownership is
single-shard per tenant/customer, queries scatter-gather with partial aggregation, and
cross-shard referential integrity is avoided by design (`distributed-systems.md`).
Columnar extensions or Citus-style sharding are optional tiers, never mandatory
dependencies.

## 11. Ten persistence alternatives (bytes, WAL, CPU, amplification, recovery)

All bytes/event and ratios below are **Modelled hypotheses** unless marked **Historical** or
**Verified**. They are not measurements from this goal. The workload baseline is a 512 B
JSON payload per event, 1 M events/s reference rate (`storage-economics.md`).

| # | Alternative | Bytes/event (modelled) | WAL/event | Index overhead | CPU | Read/write amplification | Recovery | Verdict |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | **One row per event** (current heap: typed envelope + JSONB + 2 B-trees) | ~1,124 B/event in historical synthetic fixture [H]; 2.2× payload. At 512 B JSON payloads, modelled similar or larger | Every column + all index entries + dedupe/signals/trigger; modelled 1.5–3× row bytes | 3 B-trees (PK + 2 secondary) plus dedupe/signal indexes; random `user_id` inserts | JSONB parse/serialize in DB; trigger PL/pgSQL per statement | Whole row and JSONB read for any column; no projection; scans read TOAST too | WAL + base backup PITR; well understood | Keep only as hot durable log for recent window (ADR-003) |
| 2 | **JSONB document** (single JSONB blob, GIN optional) | Payload + JSONB header; without typed columns similar to #1 minus fixed column bytes; GIN adds significant size | Insert WAL; GIN pending-list WAL if used | GIN index can exceed table size; no ordered time index | JSONB encode/decode each way; GIN updates expensive | Full document read; GIN helps containment only | Same as #1 | Not a storage format for history; properties JSONB column inside #1 is fine |
| 3 | **Typed relational** (one column per property, `ALTER TABLE` per new property) | Compact per row: 8–16 B per numeric/timestamp, strings variable; ~p + 100–200 B, no JSONB parse; nullable columns add null bitmap | Heap/index WAL only; fewer bytes than JSONB for fixed columns | Index only chosen columns; wide rows for sparse properties | Fast column arithmetic; DDL/plan churn on schema change; sparse properties waste null bitmap/pages | Whole tuple still read for one column; row width varies | Same as #1; migrations per schema change | Reject as canonical model for dynamic event properties; promoted typed columns in blocks capture the benefit (ADR-004) |
| 4 | **Batched relational** (arrays/JSONB arrays per batch, e.g. many events per row) | ~p + 50–150 B/event plus array headers; compresses in TOAST when >2 KB | One tuple update per batch; lower XID/commit overhead | Fewer index entries if batch keys are indexed; lookup needs unnesting | Array/unnest CPU; large tuples TOAST | Write efficient; point reads need unnest/filter; partial updates rewrite whole batch | Loss of a partial batch affects many events unless batch is immutable | Not chosen as durable format: complicates per-event ordering, dedupe and retention; useful as staging |
| 5 | **Compressed binary blocks** (opaque Zstd block per window; custom payload framing) | Payload compressed + minimal framing (~10–40 B/event compressed depending on ratio) | One large `BYTEA`/TOAST WAL record per block; compaction WAL | None inside block; no filter unless sidecar stats | Encode/decode whole block; custom decoder | Whole block read; no column projection; good sequential scan | Block checksum + manifest; reader must know schema | Rejected as format (custom maintenance risk); principles reused by #7 |
| 6 | **Arrow IPC blocks** (record batches in `BYTEA`) | Uncompressed columnar in memory; IPC buffers + FlatBuffer metadata; optional compression; typically larger on disk than compressed Parquet | Large WAL write per block | None/limited built-in stats; sidecar needed for row-group min/max | Zero-copy decode in Arrow-native engines; fast | Whole record batches; limited predicate pushdown/stats; no mature compression/encoding mix | Format is well specified; long-term schema evolution and stats weaker than Parquet | Arrow is the in-memory/interchange layer, not the on-disk block format (ADR-004) |
| 7 | **Parquet blocks in `BYTEA`** (Zstd, row groups, promoted columns, stats) | Modelled (envelope ~100–160 B + payload)/r + ~5–20 B metadata; e.g. 512 B payload at 2×/4×/8× ≈ 326/168/89 B/event (**Calculated**) | Block write + manifest + source-log delete during compaction (amortised) | No external indexes; row-group min/max + optional page index/bloom; promoted columns | Encoder CPU at seal/compaction; decoder touches only projected columns after full block transfer | Whole block transferred/detoasted from PG, then column pruning in decoder; write-once, read-many | Manifest state machine + checksum; crash-safe publish; readers support versioned schemas | **Recommended** (ADR-003/004); calibrate via EXP-002/003/004 |
| 8 | **Separate column chunks** (one `BYTEA` per column per block, Parquet-like) | Slightly less per-query transfer; similar compressed payload; more metadata rows | More rows/manifest entries per block; more WAL records; block count × columns | Manifest per column chunk; stats per chunk | Encode similar; reads fetch only needed column bytes | Lower transfer for narrow scans; higher metadata/compaction bookkeeping; small chunks compress worse | More complex atomic publish across chunks; must keep a block generation manifest | Experiment-gated alternative (`EXP-003`); adopt only if whole-block transfer is measured bottleneck |
| 9 | **Custom binary segments** (own envelope, encodings, stats) | Could approach #7/#8 with task-specific fields | Custom compaction WAL | Custom indexes/stats | Highest implementation cost; every decoder bug is ours | Good if designed for exact queries | Fully custom recovery and versioning | Rejected for maintenance and ecosystem risk (ADR-004) |
| 10 | **Columnar extensions** (e.g. extension-provided columnar tables/compression) | Comparable to Parquet or better depending on extension | Extension-managed; may use row-store WAL or its own | Extension index support varies | Depends on extension and build; not in vanilla image | Depends; often PG SQL over columnar | Adds extension to backup/upgrade path; portability risk | Optional tier only; not a mandatory dependency (ADR-001/023, OQ-17) |

## 12. What is measurable versus modelled

Measured by experiment (none run here; see `benchmarks/experimental-results.md` when
written):

- bytes per event: `pg_total_relation_size` per table/index and per-event delta for #1,
  #3, #4, #7, #8; WAL bytes via `pg_stat_wal`/`pg_walinspect`; CPU time for encode/decode and
  query; block transfer/detoast time; recovery time from WAL and manifest replay; index bloat
  and vacuum rate; XID rate and wraparound headroom; lock wait time on the rollup row.
- Modelled and unresolved: compression ratio on real payload distributions (`EXP-002`,
  `EXP-004`), whole-block vs column-chunk transfer (`EXP-003`), row-log vs block crossover
  point, and the single-instance throughput envelope (`capacity-model.md`).

## Recommendation / unresolved questions

1. Keep the partitioned row log as the **hot durable acknowledgement target**; store
   sealed history as **immutable Parquet blocks in `BYTEA`** with Zstd, row-group stats and
   a crash-safe manifest (ADR-003/004). Do not pursue custom binary formats, Arrow IPC on
   disk, typed relational per-property schemas or columnar extensions as mandatory.
2. Fix the known write-amplification hotspot by replacing trigger-maintained
   `analytics.event_volume_hourly` with an asynchronous projection (ADR-009); batch ingest
   in bounded transactions (≤250 fast-path chunk) to limit XID consumption and lock hold
   time; keep `fillfactor = 100` on append-only partitions; set `STORAGE EXTERNAL` on block
   `BYTEA` (verify in `EXP-003`).
3. Never use a bare sequence as a committed watermark; use row-state claims and/or
   snapshot-horizon watermarks (ADR-007).
4. **Unresolved:** exact WAL bytes/event for each alternative; bytes/event on 512 B
   production-like payloads; whole-block vs column-chunk retrieval (`EXP-003`); whether
   big `BYTEA` TOAST writes become a checkpoint/WAL bottleneck; tablespace/cold-tier policy
   and PITR restore time (`EXP-008`).
