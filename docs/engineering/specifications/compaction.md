# Compaction specification

Status: **Recommended for owner review** (not owner-approved). Implements ADR-003, ADR-004,
ADR-018 and invariants INV-D2/INV-D3. Block encoding, schema evolution, checksums and
statistics layout are defined in [`storage-format.md`](storage-format.md); the logical log/block
model, manifest semantics and read path are defined in [`storage-engine.md`](storage-engine.md).
This document defines the compaction subsystem only and does not duplicate those formats.

Evidence labels: **[V]** verified in repo, **[H]** historical measurement, **[C]** calculated,
**[M]** modelled, **[A]** assumption, **[U]** unresolved.

## 1. Purpose and scope

Compaction moves accepted events from the durable append log (`events.event_log`) into
immutable columnar blocks (`events.event_blocks`) and merges existing blocks, without ever
losing or duplicating the logical event multiset (INV-D3). It owns:

1. Time-window sealing of closed log windows into new blocks.
2. Size-tiered merges inside a window and leveled merges across time windows.
3. Late-event re-seal of already sealed windows with grace, debounce and rate limits.
4. Crash-safe manifest transitions (INV-D2): a block is readable only after its bytes,
   checksum and manifest pointer commit in one transaction; source rows/blocks are removed
   only afterwards.
5. Accounting of read/write/WAL/temp-disk amplification and disk headroom reservation.
6. Per-tenant fairness when the shared multi-tenant mode (ADR-019) is enabled.

Out of scope: retention expiry ([`retention.md`](retention.md)), erasure rewrites
([`customer-erasure.md`](customer-erasure.md)), search segment building
([`search-engine.md`](search-engine.md)), analytical projection refresh
([`analytics-engine.md`](analytics-engine.md)), cold-tier offload (optional, ADR-015).

## 2. Ownership and source of truth

| Concern | Owner | Source of truth |
| --- | --- | --- |
| Sealing, merging, manifest swaps | `compact` role process (module `storage-blocks` / engine maintenance) | `events.block_manifest`, `events.event_blocks` |
| Job queue, leases, fencing, cursors | durable runtime primitives ([`streaming-engine.md`](streaming-engine.md)) | `ops.compaction_jobs` (design below) |
| Hot event rows | ingestion engine ([`ingestion-engine.md`](ingestion-engine.md)) | `events.event_log` |
| Erasure tombstones and target locks | erasure saga ([`customer-erasure.md`](customer-erasure.md)) | `identity.erased_subjects` |
| Retention policy | lifecycle subsystem ([`retention.md`](retention.md)) | `ops.retention_policies` |
| Resource budgets | [`resource-management.md`](resource-management.md) | role config + `ops` runtime |

The compaction role is stateless apart from its configuration. All state that must survive a
crash is in PostgreSQL. `LISTEN/NOTIFY` may wake the worker early; polling/lease expiry is the
durable mechanism [V: current workers already poll on a 1s cadence].

## 3. Data model (design)

Names are additive to [`storage-format.md`](storage-format.md); existing `events.event_blocks`
and `events.block_manifest` columns defined there are not repeated.

```sql
-- events.event_log gains (nullable; NULL = not yet compacted into a visible block)
ALTER TABLE events.event_log
  ADD COLUMN ingest_seq    bigint,              -- commit-safe ordering, see §6
  ADD COLUMN compacted_seq bigint,              -- manifest cutoff at which this row left the log
  ADD COLUMN compacted_at  timestamptz;
-- Partial index for unsealed rows per window; exact index choice is experiment-gated.

-- Per-window durable state (one row per window, updated under row lock + fencing).
CREATE TABLE events.compaction_windows (
  window_start   timestamptz NOT NULL,              -- aligned UTC window, inclusive
  window_end     timestamptz NOT NULL,              -- exclusive
  tenant_id      uuid,                              -- NULL in deployment-scoped mode
  generation     integer     NOT NULL DEFAULT 0,    -- increments on every re-seal
  state          text        NOT NULL DEFAULT 'open'
                 CHECK (state IN ('open','sealable','sealing','sealed','resealing','blocked_erasure')),
  visible_manifest_rev bigint NOT NULL DEFAULT 0,   -- references block_manifest revision
  last_sealed_at timestamptz,
  last_reseal_at timestamptz,
  reseal_count_window integer NOT NULL DEFAULT 0,   -- rate-limit counter
  reseal_count_since  timestamptz,
  sealed_rows    bigint      NOT NULL DEFAULT 0,
  sealed_bytes   bigint      NOT NULL DEFAULT 0,
  updated_at     timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (window_start, window_end, tenant_id)
);

-- Durable job queue. Leases/fencing follow streaming-engine.md.
CREATE TABLE ops.compaction_jobs (
  job_id        uuid PRIMARY KEY DEFAULT uuidv7(),
  kind          text NOT NULL CHECK (kind IN ('seal','merge','level','reseal')),
  tenant_id     uuid,
  window_start  timestamptz NOT NULL,
  window_end    timestamptz NOT NULL,
  level         smallint NOT NULL DEFAULT 0 CHECK (level >= 0),
  source_block_ids uuid[] NOT NULL DEFAULT '{}',
  status        text NOT NULL DEFAULT 'pending'
                CHECK (status IN ('pending','claimed','building','verified','manifest_committed',
                                  'cleanup_pending','completed','failed','dead','cancelled')),
  priority      smallint NOT NULL DEFAULT 0,
  attempt       integer NOT NULL DEFAULT 0,
  max_attempts  integer NOT NULL DEFAULT 5,
  lease_id      uuid,
  lease_until   timestamptz,
  fencing_token bigint NOT NULL DEFAULT 0,
  due_at        timestamptz NOT NULL DEFAULT now(),
  output_block_id uuid,
  bytes_read    bigint NOT NULL DEFAULT 0,
  bytes_written bigint NOT NULL DEFAULT 0,
  rows_in       bigint NOT NULL DEFAULT 0,
  rows_out      bigint NOT NULL DEFAULT 0,
  wal_bytes     bigint NOT NULL DEFAULT 0,
  temp_bytes_peak bigint NOT NULL DEFAULT 0,
  result        jsonb NOT NULL DEFAULT '{}',
  last_error    text,
  created_at    timestamptz NOT NULL DEFAULT now(),
  updated_at    timestamptz NOT NULL DEFAULT now(),
  CHECK ((status IN ('claimed','building','verified','manifest_committed','cleanup_pending'))
         = (lease_id IS NOT NULL AND lease_until IS NOT NULL))
);

-- At most one active job per window/level (partial uniqueness + advisory lock).
CREATE UNIQUE INDEX compaction_jobs_active_uidx
  ON ops.compaction_jobs (window_start, window_end, COALESCE(tenant_id, '00000000-0000-0000-0000-000000000000'::uuid), level)
  WHERE status IN ('claimed','building','verified','manifest_committed','cleanup_pending');

CREATE INDEX compaction_jobs_claim_idx ON ops.compaction_jobs (due_at, job_id)
  WHERE status IN ('pending','failed');

-- Late-event accounting per window for debounce decisions.
CREATE TABLE events.compaction_late_marks (
  window_start timestamptz NOT NULL,
  window_end   timestamptz NOT NULL,
  first_late_at timestamptz NOT NULL DEFAULT now(),
  last_late_at  timestamptz NOT NULL DEFAULT now(),
  late_rows     bigint NOT NULL DEFAULT 0,
  PRIMARY KEY (window_start, window_end)
);
```

`ingest_seq` is assigned at commit-safe visibility time. A plain sequence is **not** a commit
watermark (INV-C2): either (a) rows are marked by primary key ranges discovered under a
snapshot with `compacted_seq IS NULL` and the manifest cutoff is the maximum *committed*
value visible in the manifest transaction, or (b) the log uses the snapshot-horizon protocol
of [`streaming-engine.md`](streaming-engine.md) §commit-order. Compaction uses option (a):
the manifest cutoff is stored per manifest and readers never skip uncommitted rows.

## 4. State machines

### 4.1 Window

`open → sealable` when `now >= window_end + seal_delay` and no erasure lock is active.
`sealable → sealing → sealed` on manifest commit of generation 1.
`sealed → resealing → sealed` when late rows exist and the debounce/rate budget allows
(generation increments). `sealed → blocked_erasure → sealed` when an erasure request locks
the window ([`customer-erasure.md`](customer-erasure.md)); compaction never competes with an
in-flight rewrite. Any transition is a conditional `UPDATE ... WHERE state = expected AND
fencing_token = $token` inside the manifest transaction.

### 4.2 Block (INV-D2)

`building → ready → retiring → deleted`. `building` bytes are written and checksum-verified
before the manifest reference. A block referenced by no manifest is invisible to readers even
if its row exists. `superseded_by` points to replacement block(s) (re-seal, merge, erasure
rewrite). Retirement removes the manifest reference first; physical row deletion is a later
batched cleanup.

### 4.3 Job

`pending → claimed (lease_id, lease_until, fencing_token+1) → building → verified
(re-read + checksum + row-count check) → manifest_committed (same tx as block row + manifest
revision) → cleanup_pending → completed`. Failure at any point marks `failed` with backoff
unless `attempt = max_attempts` → `dead` + alert. Expired leases are reclaimable; a stale
worker's updates match zero rows because every mutation includes `lease_id`/`fencing_token`.

## 5. Algorithms

### 5.1 Time-window sealing

1. Scheduler enqueues one `seal` job per closed window (window width configurable; default
   daily for storage blocks, with hourly optional sub-windows evaluated by conventions; exact
   default needs EXP-002 size calibration). Enqueue is idempotent by
   `(kind='seal', window_start, window_end, tenant_id, level=0)` on an active/committed job.
2. Claim job (`FOR UPDATE SKIP LOCKED`, lease `lease_ttl`, token). Check window state, disk
   headroom (§7) and active erasure locks; if headroom is below reserve, set `due_at` forward
   and release (no busy loop).
3. Read log rows in the window with `compacted_seq IS NULL` ordered by `(occurred_at, event_id)`
   in bounded chunks (keyset), encode per [`storage-format.md`](storage-format.md) (Zstd,
   promoted property columns, row groups), stream into a staging buffer/file.
4. Compute checksum, row count, uncompressed/compressed sizes, min/max stats. Insert
   `event_blocks` row (`building`), update to `ready` after verification (reopen the bytes,
   decode footer, recompute checksum, count rows).
5. One transaction: lock the `compaction_windows` row `FOR UPDATE`, verify state/fencing,
   insert the new manifest revision referencing the block(s) and advancing the window's
   visible set, set block `ready`, set window `generation = generation + 1`, `state='sealed'`.
   Commit. **This commit makes the block visible.**
6. Cleanup transaction(s): mark source log rows `compacted_seq = cutoff, compacted_at = now()`
   in batches (e.g., 5k–50k rows per batch, bounded lock time). Rows stay until marked; a
   reader seeing both a block row and an unmarked log row deduplicates by `event_id`
   ([`consistency-model.md`](consistency-model.md) §visibility). If the log is deleted from
   the block store entirely, the block is canonical from this point.
7. Mark job completed with amplification counters.

If the job crashes after step 4 and before step 5, the manifest still references the previous
state; the orphan `building` block is garbage-collected by an idempotent sweeper (no manifest
reference, older than lease + grace). If it crashes after step 5, the block is visible and
source rows may still exist; re-running cleanup is idempotent. If it crashes during log
marking, the remaining rows are still read once and re-marked; readers dedupe by `event_id`.

### 5.2 Size-tiered and leveled merges

Within a sealed window, merge small blocks when `count(L0 blocks) > fanout` or total size
exceeds the target block size (target uncompressed 64–256 MB [M], EXP-002). Across windows,
leveled merge with size ratio `R` (default 10 [A], tunable): a level `L` block is merged with
overlapping level-`L` blocks when `level_bytes(L) > R * level_bytes(L+1)`. Inputs are read
sequentially, rows are k-way merged in `(occurred_at, event_id)` order and written to a new
block; the output block carries `level = max(input.level) + 1` (or the target level). Manifest
swap replaces the input block set with the output atomically; input blocks move to `retiring`
then are deleted in batches after commit. Merges never cross an active erasure lock for any
input window and never merge windows of different tenants in shared mode.

### 5.3 Late events and re-seal

Late events (`occurred_at` inside a sealed window, arriving after seal) stay in the log with
`compacted_seq IS NULL`; readers union them with the visible blocks. When the log for that
window has late rows:

- **Grace:** re-seal only when `now >= max(last_late_at, sealed_at) + reseal_grace` (default
  configurable, e.g. minutes; [A] needs late-event distribution data from EXP-007/benchmarks)
  so bursts coalesce into one generation.
- **Debounce:** one active re-seal per window; additional marks reset `last_late_at`.
- **Rate limit:** at most `max_reseals_per_hour` per window and an exponential backoff per
  generation (`base * 2^min(gen, k)`, cap); when exceeded, late rows remain in the log and
  readers continue to see them (correctness unaffected; performance degrades). A periodic
  merge catches up.
- **Re-seal execution:** same crash-safe sequence as sealing: read old visible blocks +
  unmark late log rows, write a new generation block set (new block ids, `generation+1`),
  commit manifest swap pointing `superseded_by` to the new block(s), then retire old blocks
  and mark source log rows. Never mutate an old block.
- **Backfill** (imported historical events) bypasses grace/debounce but consumes a separate
  rate budget and uses the same re-seal path; it is throttled by `resource-management.md`.

### 5.4 Per-tenant fairness (ADR-019 shared mode)

Default deployment-scoped mode has one tenant, so the scheduler is FIFO by `(due_at, job_id)`.
In shared mode, `ops.compaction_jobs.tenant_id` is non-null and the scheduler applies
deficit-weighted round-robin across tenants with weights from config; per-tenant concurrency
cap (default 1) and reserved global slots; no tenant may hold the global compaction semaphore
beyond one job quantum (lease renewal boundary). Metadata-only windows (seal/merge) are
weighted by bytes processed, not job count.

## 6. Transaction boundaries, concurrency, idempotency

- **Visibility commit:** `event_blocks` row + manifest revision + window state update commit
  in one transaction. Nothing deletes source data before that commit. [INV-D2]
- **Cleanup:** separate batched transactions after the visibility commit; safe to re-run.
- **Reader consistency:** readers read the manifest snapshot and block rows in one
  `REPEATABLE READ READ ONLY` transaction (or single statement); they never resolve blocks
  from multiple snapshots. See [`consistency-model.md`](consistency-model.md).
- **Locks:** per-window `pg_advisory_xact_lock(hashtextextended('events.window:' || window_start...))`
  taken by sealing, re-seal, erasure rewrite and manifest swap; erasure locks first. Job claim
  uses `FOR UPDATE SKIP LOCKED`. Manifest updates use row lock + `visible_manifest_rev` CAS.
- **Fencing:** every job state/result/manifest write includes `lease_id` and `fencing_token`;
  a reclaimed lease increments the token so a stale worker cannot commit a manifest.
- **Idempotency:** `(window, generation, kind, source_block_ids sorted)` is the logical key.
  Re-running a completed job is a no-op. Orphan `building` blocks are swept. A manifest swap
  that already contains the output block ids is complete.
- **Interrupted compaction** is a first-class crash point (fault-model F-12): never partially
  visible; retry or sweep.

## 7. Headroom, rate limiting and amplification

- **Headroom reserve:** before starting a job, estimate
  `peak_extra = output_block_bytes_estimate + temp_spill_estimate + WAL_estimate`; refuse to
  start when `free_bytes - peak_extra < reserve_fraction * usable_bytes` (reserve configurable,
  default policy in [`retention.md`](retention.md) emergency thresholds). Compaction never
  fills the disk; it defers and alerts instead. WAL from BYTEA writes is counted in the
  estimate; for large blocks use `pg_wal_lsn_diff` after the fact to calibrate [needs EXP-002].
- **Rate limiting:** global bytes/s and rows/s token bucket (config), concurrent job cap,
  per-tenant cap, and a low-priority mode that pauses when ingest p95/WAL/lag crosses
  configured thresholds ([`resource-management.md`](resource-management.md)).
- **Amplification accounting** stored per job:
  - read amplification = `bytes_read / logical_uncompressed_input_bytes`
  - write amplification = `(bytes_written + wal_bytes) / logical_uncompressed_input_bytes`
  - temp disk = max staging file + spill bytes
  - reported as metrics and job results; targets are experiment-gated (EXP-002/EXP-003),
    no numeric guarantees are asserted here.

## 8. Configuration surface

Environment/config (validated at startup; defaults marked [A] until experiments):

| Key | Default | Notes |
| --- | --- | --- |
| `OPENENGAGE_COMPACTION_ENABLED` | `true` (false in api-only role) | |
| `OPENENGAGE_COMPACTION_WINDOW_WIDTH` | `1d` | aligned UTC; hourly optional |
| `OPENENGAGE_COMPACTION_SEAL_DELAY` | small delay after window close | [A] |
| `OPENENGAGE_COMPACTION_RESEAL_GRACE` | needs EXP-007 | late-event distribution |
| `OPENENGAGE_COMPACTION_MAX_RESEALS_PER_HOUR` | small integer | per window |
| `OPENENGAGE_COMPACTION_MAX_CONCURRENT_JOBS` | small integer | plus semaphore |
| `OPENENGAGE_COMPACTION_MAX_BYTES_PER_SEC` | operator-set | rate limit |
| `OPENENGAGE_COMPACTION_TARGET_BLOCK_MB` | 64–256 | EXP-002 |
| `OPENENGAGE_COMPACTION_LEVEL_RATIO` | 10 | [A] |
| `OPENENGAGE_COMPACTION_HEADROOM_FRACTION` | reserve fraction | shared with retention |
| `OPENENGAGE_COMPACTION_POOL` | role pool budget | [`resource-management.md`](resource-management.md) |

## 9. Observability

Metrics (Prometheus names extend the existing `openengage_` prefix [V]):

- `openengage_compaction_jobs_pending{kind}`, `..._failed_total{kind,reason}`,
  `openengage_compaction_job_duration_seconds{kind,phase}`.
- `openengage_compaction_lag_seconds` (oldest unsealed closed window),
  `openengage_compaction_windows_unsealed`, `openengage_blocks_by_level{level}`.
- `openengage_compaction_input_bytes_total`, `_output_bytes_total`, `_wal_bytes_total`,
  `_temp_bytes_peak`; amplification ratios as gauges.
- `openengage_reseal_total`, `openengage_late_rows_uncompacted` (gauge),
  `openengage_compaction_headroom_bytes`, `openengage_compaction_deferred_total{reason}`.
- Per-tenant labels only in shared mode (ADR-019); no high-cardinality ids.

Logs/traces: structured fields `job_id`, `window_start`, `kind`, `generation`, `attempt`,
`bytes_read`, `bytes_written`, `rows_in`, `rows_out`, `error_class`; no event payloads or PII.
Span `compaction.job` with children `block_encode`, `block_verify`, `manifest_commit`,
`cleanup`. Alerts: dead job, unsealed lag, failed manifest verification, headroom below
reserve, reseal storm.

## 10. Testing and fault injection

Required tests (PostgreSQL disposable DB via testkit [V]):

1. **Multiset preservation property:** random event sets across windows, seal → merge →
   re-seal; read result equals input multiset of `(occurred_at, event_id, user_id, ...)`;
   row counts and block checksums reconcile (INV-D3).
2. **Crash injection at every transition** (after block insert before verify; after verify
   before manifest tx; mid-manifest tx; after manifest commit before log marking; mid-cleanup;
   during block deletion): restart, readers see exactly old or new visible state, never
   partial; orphan sweeper removes building blocks (INV-D2).
3. **Fencing/stale worker:** expire lease, reclaim, old worker attempts commit → zero rows
   affected; no manifest swap.
4. **Late events:** sealed window + late rows visible through log union; grace/debounce
   coalesces; rate limit stops storms; re-seal produces new generation and `superseded_by`;
   readers never double count during transition.
5. **Concurrent compaction vs erasure:** erasure locks window; compaction skips/defers; no
   overlap rewrite.
6. **Headroom:** disk near reserve defers jobs; no job starts that would cross reserve.
7. **Fairness:** shared-mode simulation with weights/caps; no starvation.
8. **Read-path checksum corruption** detected and surfaced (link failure-model).

## 11. Performance objectives, dependencies, limitations, acceptance

- **Objectives:** closed windows sealed before the next window's ingestion pressure (target
  lag bounded by config and measured in benchmarks); no loss; bounded WAL/amplification
  within experiment-calibrated budgets; compaction never causes ingest SLO breach (gated by
  [`resource-management.md`](resource-management.md)). Exact numbers come from EXP-002/003
  and `benchmarks/capacity-model.md`; none are invented here.
- **Dependencies:** `storage-engine.md`, `storage-format.md`, `streaming-engine.md`
  (leases/fencing), `resource-management.md`, `customer-erasure.md`, `retention.md`,
  `consistency-model.md`, `failure-model.md`, `observability.md`.
- **Limitations:** whole-block BYTEA rewrites cost WAL proportional to block size (mitigated
  by block-size calibration, EXP-003); re-seal storms bounded by rate limits but late rows
  stay in log meanwhile; optional cold tier not implemented by default; backup restore does
  not undo compaction (blocks are canonical, verify checksums after restore).
- **Acceptance criteria:**
  1. INV-D2/D3 property and crash tests pass at every transition.
  2. Late-event/re-seal behavior matches §5.3 and never duplicates/loses rows.
  3. Manifest commit is the only visibility point; cleanup is idempotent and fenced.
  4. Jobs are durable, resumable, fenced; expired leases reclaim safely.
  5. Headroom reserve, rate limits, fairness and amplification metrics exist and are tested.
  6. Fault-injection suite runs in CI (or nightly job) against PostgreSQL 18.
