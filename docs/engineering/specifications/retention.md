# Retention specification

Status: **Recommended for owner review** (not owner-approved). Implements ADR-018 and
INV-D3 ("retention removes only data past its documented retention policy"). Block and
partition mechanics are shared with [`compaction.md`](compaction.md); storage layout with
[`storage-format.md`](storage-format.md).

Evidence labels: **[V]** verified in repo, **[H]** historical measurement, **[C]** calculated,
**[M]** modelled, **[A]** assumption, **[U]** unresolved.

## 1. Purpose and scope

Retention expires data past its configured policy across every data class, records what was
removed, and never removes data still needed by an active consumer, a legal minimum or an
in-flight erasure. It owns:

1. Policy definitions and validation per data class (deployment-level by default; per-tenant
   only in ADR-019 shared mode).
2. Expiry algorithm per physical representation: whole log partition drop, block expiry via
   manifest, batched table deletes, export file removal.
3. Durable, resumable retention jobs with dry-run, cursors, leases and fencing.
4. Ordering against active segment windows, journey windows, erasure, compaction and backups.
5. Disk headroom monitoring and emergency alerts.

Out of scope: erasure ([`customer-erasure.md`](customer-erasure.md)), compaction
([`compaction.md`](compaction.md)), backup/PITR policy (operator; §7), optional cold tier.

## 2. Verified current baseline

- Default raw-event retention is **30 whole days**, seeded in
  `ops.retention_policies` and constrained by the storage policy boundary to **7–90 days**.
  Ingestion, imports, segment and journey validation, dashboard limits, and lifecycle expiry
  read this persisted policy; there is no separate raw-retention environment override [V:
  baseline migration, `storage::retention::raw_event_retention_days`, engine and app callers].
- The canonical purge path is the durable `ops.retention_jobs` lifecycle. It enforces policy,
  legal holds, active windows and partition holds; it expires event partitions, derived blocks,
  bounded row batches and export files according to each class's persisted policy [V:
  `crates/storage/src/retention.rs`, `crates/engine/src/security/retention.rs`].
- Legal-hold execution is deliberately conservative at data-class granularity: `subject_id`,
  `window_start` and `window_end` are audited scope context, while any active hold blocks automatic
  purge for its class. Candidate-level partial holds are not implemented, so the API and runbook
  must not promise that those fields narrow the protected data [V: `storage::retention` guard].
- Per-class defaults and mechanisms are seeded in `ops.retention_policies` in the initial
  schema. Dedupe remains 1 day at the retention-policy layer and its separate runtime TTL is
  validated not to exceed that policy [V: baseline migration and storage policy validation].
- Audit is a SHA-256 hash chain; deleting the oldest rows leaves the first survivor's
  `prev_hash` unchecked by the verifier [V: `engine/src/security/audit.rs`].
- Current operational limitations still requiring review: filesystem headroom checks do not
  inspect the PostgreSQL data volume, and columnar codec work can run synchronously on an async
  worker. These do not change policy ownership or retention safety [V: independent reviewer].

## 3. Data classes and defaults

All defaults are deployment-level; ranges are configurable unless a legal minimum applies.
Defaults below are the current verified values where they exist [V]; items marked [A]
are provisional operational defaults accepted by the owner on 2026-12-31 (OQ-02), remaining
subject to load evidence. OQ-19 audit/ledger compliance retention is still open.

| Data class | Tables / storage | Default | Range / floor | Mechanism | Lossiness |
| --- | --- | --- | --- | --- | --- |
| Raw events (log) | `events.event_log` daily partitions | **30 d** [V] | 7–90 [V]; floor = active windows | drop/detach partition | lossy (expiry) |
| Event blocks | `events.event_blocks` + manifest | same as raw events | ≥ raw retention | manifest retire → delete block | lossy (expiry) |
| Dedupe | `events.ingest_dedupe` | 24 h / 1 d [V] | ≥ configured dedupe TTL (1 h–168 h) | batched delete by `expires_at` | lossy (correctness boundary) |
| Quarantine | `events.event_quarantine` | 30 d [V schema] | configurable | batched delete | lossy |
| Signals / outbox | `journeys.journey_signals`, `delivery.outbound_webhook_events`, `delivery.jobs` | 30 d after processed; jobs done 7 d, dead 14 d [V] | ≥ 1 d | batched delete terminal/processed | lossy |
| Segment artefacts | `segments.segment_runs`, `segment_snapshots`, dirty rows | snapshots/runs 30 d [A]; dirty rows removed when processed | ≥ 1 d | batched delete | lossy (derived) |
| Search segments | `search.segment_blocks` + manifest | same as source events | ≥ raw retention | manifest retire → delete | lossy (derived) |
| Projections / rollups | `analytics.*`, projection buckets | rollups 180 d [V]; projections configurable | ≥ 7 d | delete by bucket day | lossy (derived) |
| Deliveries / connectors | `delivery.send_ledger`, `provider_events`, `connector_deliveries`, FHIR? no | send ledger 365 d [V]; provider events 30 d [V]; connector deliveries 180 d [A] | send ledger ≥ 365 d | batched delete by age | lossy |
| Suppressions | `delivery.suppressions` | indefinite (hash-only) | never auto-deleted | — | n/a |
| Identity | `identity.*`, `pii_vault` | until erasure | — | erasure saga | n/a |
| Audit | `app.audit_log` | 365 d [V] | **≥ 365 d** (legal floor) | batched delete, chain-aware | lossy |
| Exports | `analytics.export_jobs` + files under `OPENENGAGE_EXPORT_DIR` | 7 d [V] | configurable | delete file, then row | lossy |
| Deletion tombstones | `identity.deletion_requests` + steps | 365 d [V] | ≥ audit retention | batched delete terminal | lossy |
| Usage counters | `app.usage_counters` | bucket + 10 min grace [V schema] | fixed | delete by `expires_at` | lossy |
| Backups / WAL | operator backup target | operator-defined | erasure-aware (§7) | operator policy | bounded by RPO |

Lossless vs lossy (required distinction, §8): compression (Zstd) is lossless; projection
aggregation, sampling and retention expiry are lossy. Retention removes data; it never
silently samples or aggregates in place. Any sampling feature must be a separate explicit,
opt-in projection with recorded parameters.

## 4. Policy model (design)

```sql
CREATE TABLE ops.retention_policies (
  data_class      text PRIMARY KEY,
  retention       interval NOT NULL CHECK (retention > interval '0'),
  min_retention   interval NOT NULL,              -- legal/technical floor
  mechanism       text NOT NULL CHECK (mechanism IN
                    ('partition_drop','block_manifest','batched_delete','file_then_row','manual')),
  enabled         boolean NOT NULL DEFAULT true,
  updated_by      text NOT NULL,
  updated_at      timestamptz NOT NULL DEFAULT now(),
  CHECK (retention >= min_retention)
);

-- One durable job per (data_class, window) with resumable cursor and fencing.
CREATE TABLE ops.retention_jobs (
  job_id       uuid PRIMARY KEY DEFAULT uuidv7(),
  data_class   text NOT NULL,
  window_start timestamptz NOT NULL,
  window_end   timestamptz NOT NULL,
  dry_run      boolean NOT NULL DEFAULT true,
  status       text NOT NULL DEFAULT 'pending'
               CHECK (status IN ('pending','claimed','running','verifying','completed','failed','dead','cancelled')),
  cursor       jsonb NOT NULL DEFAULT '{}',        -- last key / partition / block / file
  deleted_count bigint NOT NULL DEFAULT 0,
  bytes_reclaimed bigint NOT NULL DEFAULT 0,
  attempt      integer NOT NULL DEFAULT 0,
  lease_id     uuid,
  lease_until  timestamptz,
  fencing_token bigint NOT NULL DEFAULT 0,
  result       jsonb NOT NULL DEFAULT '{}',
  last_error   text,
  due_at       timestamptz NOT NULL DEFAULT now(),
  created_at   timestamptz NOT NULL DEFAULT now(),
  updated_at   timestamptz NOT NULL DEFAULT now(),
  CHECK ((status IN ('claimed','running','verifying')) = (lease_id IS NOT NULL AND lease_until IS NOT NULL))
);

CREATE UNIQUE INDEX retention_jobs_active_uidx
  ON ops.retention_jobs (data_class, window_start, window_end, dry_run)
  WHERE status IN ('pending','claimed','running','verifying');

CREATE TABLE ops.retention_runs (
  run_id       uuid PRIMARY KEY DEFAULT uuidv7(),
  actor        text NOT NULL,
  dry_run      boolean NOT NULL,
  started_at   timestamptz NOT NULL DEFAULT now(),
  finished_at  timestamptz,
  preview_consumed_by uuid REFERENCES ops.retention_runs(run_id),
  policy_snapshot jsonb NOT NULL,
  summary      jsonb NOT NULL DEFAULT '{}'
);
```

Materialise defaults from the table in §3 at migration/startup; environment variables map to
policy rows with validation (out-of-range is startup error or `422 invalid_payload` [V]).
Unknown data classes or mechanisms are rejected. All policy mutations append an audit entry
(`privacy.retention.policy.changed`) in the same transaction.

## 5. Validation and ordering rules

Before a job executes (and when a policy is lowered):

1. **Active segment windows:** compute the maximum rolling window referenced by active
   `segments.segment_defs` rules (and journey event wait windows). Raw retention must be
   `>= ceil(max_window)`; a lower value is refused with an explicit error naming the blocking
   definitions (README already warns operators [V]). Preview/list "required retention" in the
   error. The check snapshots the active definitions at job start; a definition created
   concurrently with a larger window must be rejected by definition validation against the
   current retention floor (bidirectional check).
2. **Dedupe:** dedupe retention must be `>= configured dedupe TTL`; otherwise duplicate
   detection would break inside the promised window (INV-C1).
3. **Legal floors:** `audit_log >= 365 d`, `send_ledger >= 365 d`; policy check constraint
   and application validation both enforce.
4. **Erasure:** any window/block/row referenced by a `pending`/`in_progress` deletion request
   or target is skipped; retention never deletes evidence for an open erasure. Erasure may
   delete earlier than retention.
5. **Compaction:** raw-event partition/block expiry requires the window to be sealed and not
   have an active `seal`/`merge`/`reseal` job; if unsealed and past retention, retention may
   drop the log partition only after compaction is cancelled/skipped and the manifest marks
   the window as expired with recorded counts. Blocks are expired by manifest retirement
   only after any visible manifest no longer references them.
6. **Backups:** retention never deletes backups; it records the retention cutoff so operators
   can align backup expiry and erasure (see §7 and [`customer-erasure.md`](customer-erasure.md)).

## 6. Expiry algorithms

### 6.1 Block expiry (INV-D2/D3)

1. Select windows with `window_end <= now - retention`, `state='sealed'`, no active erasure.
2. One transaction: lock window, insert new manifest revision excluding expired block(s),
   set blocks `retiring`, mark window expired/delete manifest entry, record counts. Commit.
   Readers immediately stop seeing the blocks; the previous manifest snapshot keeps them until
   its transaction ends.
3. After commit, delete retiring block rows in batches (or drop a partitioned block table if
   format partitions by window per [`storage-format.md`](storage-format.md)); idempotent.
4. Crash before step 2 → nothing happened; crash after → blocks invisible and cleanup resumes.

### 6.2 Log partition drop

Only validated partition names `events_pYYYYMMDD` may be interpolated [V]. One partition per
transaction; order relative to blocks: if blocks exist, retire blocks first (§6.1 wave) then
drop the log partition (or drop log partition then retire blocks only if the block is already
visible and self-contained; both orders preserve INV-D3 because the logical event multiset
loses the window once either step is committed—choose manifest-then-drop so a crash never
loses events while blocks still unsealed). Delete any projection buckets/rollups derived from
the dropped day in the same or a follow-up idempotent job (recorded in cursor), and never
touch audit/deletion evidence. `events_default` is never dropped; if rows land there beyond
retention, a batched delete handles them and alerts (default partition should stay empty [V]).

### 6.3 Batched table deletes

Fixed statements per data class (never dynamic user SQL), keyset/cursor based, batch size
configurable (default 10k [V]), each batch its own transaction with `SET LOCAL statement_timeout`
and `lock_timeout`; sleep/backoff between batches to protect ingest. Cursor is `(timestamp, id)`
of last processed row persisted in `ops.retention_jobs.cursor` in the same transaction as the
delete batch (so resume is exact and idempotent). A batch that deletes fewer than batch size
advances to the next class. Re-running deletes zero rows. Derived tables ordered after their
source only when they reference it; otherwise independent.

### 6.4 Export files

1. Mark job completed file rows `pending_delete` (or select ids) and commit.
2. Delete the file (path validated under `OPENENGAGE_EXPORT_DIR`); on `NotFound` treat as
   done; other errors retry with backoff (never drop the row first).
3. Delete/mark row after successful file removal. Cursor records file id. This fixes the
   current row-before-file leak [V].

### 6.5 Dry-run

Dry-run performs counts/listings only, writes no deletes, opens no destructive DDL, appends
audit `privacy.retention.purge.dry_run` [V], and reports per-class candidates and estimated
bytes. Execution appends `privacy.retention.purge.executed` with counts, bytes, duration,
policy snapshot and job id [V]. The API returns one entry per processed job, including job id,
data class, window, outcome and counts, plus a complete status summary; multiple windows for
one class remain distinct. `dry_run` defaults to `true`; execution also requires
`preview_run_id`. Retention windows are read from the persisted policy table, not from the
request [V]. Execution requires the `run_id` of a complete dry-run preview for the same actor and policy snapshot.
The preview expires after 15 minutes and can be consumed once. Policy changes, incomplete
previews, expiration and replay return `409` without starting a destructive run [V]. The
one-use relation is recorded in `ops.retention_runs.preview_consumed_by`; the worker also
rechecks every policy field before each destructive batch so a change after request
validation defers the job.

## 7. Backups, erasure and key destruction

- Backups and WAL archives are operator-owned; retention policy is applied to the primary.
  Document the backup retention window alongside the policy so an operator knows the maximum
  lifetime of expired data in backups.
- Erased subjects: pre-erasure backups remain encrypted with destroyed keys (crypto-shredding,
  [`customer-erasure.md`](customer-erasure.md) §backup caveat); restored databases must replay
  the key-destruction ledger and the erased-subject tombstone before serving. Retention does
  not shorten this requirement; audit/deletion evidence floor (365 d) protects erasure proof.
- Optional cold tier (not mandatory, ADR-015) must apply the same policy before deletion.
- Restore-drill baseline (`EXP-008`, 2026-12-31, provisional 3-run single-host): base backup
  + WAL archive PITR/latest and logical restore of synthetic data verified audit chain and
  synthetic block/manifest/consumer state; key destruction, pre-erasure backup restore,
  KDL/tombstone replay and backup encryption/retention expiry were not exercised (OQ-18
  open). Restored databases must still replay the key-destruction ledger and erased-subject
  tombstones before serving; backup retention window and erasure-aware expiry remain
  operator-owned.

## 8. Lossless vs lossy transformations

A single registry (documentation and policy metadata) states for each transform whether it
is lossless (compression/codec, canonicalization), lossy-derived (aggregation, rollups,
sampling, search index projection, promotion) or lossy-retention (expiry). Sampling is never
implicit; if enabled it records rate/seed in projection metadata and is rebuildable from
retained source. Retention is always explicit and audited.

## 9. Durable jobs, scheduling, concurrency

- The app polls retention every 60 seconds in compaction and all-in-one roles.
  Scheduled work is disabled by default; enabling
  `OPENENGAGE_RETENTION_ENABLED=true` still previews only because
  `OPENENGAGE_RETENTION_DRY_RUN` defaults to true. Scheduled deletion requires both
  settings to be enabled. Each poll enqueues due windows and claims bounded jobs.
- Claim with `FOR UPDATE SKIP LOCKED`, lease `lease_ttl`, increment `fencing_token`; every
  state/cursor update checks `lease_id` and token (INV-R2). Expired leases are reclaimable;
  crash resumes from persisted cursor. Long jobs renew leases or process bounded units per claim.
- One active job per `(data_class, window)` via partial unique index. Cross-class ordering:
  evidence tables (audit, deletion_requests) last; source then derived where cheap.
- Admission under [`resource-management.md`](resource-management.md): retention is
  low-priority background; rate limited by rows/bytes per second; pauses under disk pressure
  unless running emergency expiry (then it accelerates oldest-first).
- Idempotent by construction: delete-by-predicate, manifest swap by revision, file delete
  with `NotFound` = success, audit only on state transition recorded in job.

## 10. Disk headroom and alerting

- Track database size, per-partition/index size, free disk space (node/volume) and growth
  (existing `openengage_events_partition_bytes` and `openengage_disk_growth_bytes_per_day`
  metrics [V]).
- Alert thresholds (operator-configurable; proposed 70% warning / 85% critical [H from
  archived reliability spec, not a measured value]): warn, then critical triggers emergency
  retention of already-expired classes, pauses compaction new work, rejects heavy admissions.
- Headroom reserve is shared with compaction ([`compaction.md`](compaction.md) §7); retention
  frees space but never assumes it will run before a compaction job starts.
- Never silently swallow a failed file delete or dropped-partition error [V current code logs
  a warning]; all failures surface as job failed/dead + metric + log.

## 11. Observability

Metrics: `openengage_retention_jobs_pending{data_class}`,
`openengage_retention_deleted_rows_total{data_class}`,
`openengage_retention_reclaimed_bytes_total{data_class}`,
`openengage_retention_failed_total{data_class,reason}`,
`openengage_retention_lag_seconds{data_class}` (oldest due window not completed),
`openengage_retention_dryrun_candidates{data_class}`, `openengage_disk_headroom_bytes`,
`openengage_disk_used_ratio`, `openengage_retention_blocked_total{reason}`
(active-window/erasure/legal). Logs/traces: job id, class, window, counts, bytes, duration,
dry_run; no row contents. Audit events as in §6.5 plus policy changes. Alerts: lag, dead job,
blocked due to active window, headroom critical, purge execution failures.

## 12. Testing and acceptance

Required tests:

1. Partition drop and block expiry remove exactly expired windows; next-younger data intact
   (INV-D3); re-run deletes nothing; crash before/after manifest swap leaves old or new state.
2. Policy validation: lowering raw retention below an active segment/journey window is
   refused (unit + integration); dedupe floor; audit/send-ledger legal floors; invalid env
   range fails startup.
3. Retention job crash resume with cursor mid-batch; stale lease/fencing race; expired lease
   reclaim; double completion.
4. Dry-run deletes nothing (counts unchanged, audit written); execution matches candidates.
5. Export file: delete failure keeps row and retries; success removes file then row (no leak).
6. Erasure interaction: open erasure blocks retention of that subject/window; retention never
   deletes an in-flight target.
7. Concurrent compaction: retention skips active window; manifest revision lock prevents
   double retirement.
8. Audit chain remains verifiable after oldest-row trimming (leading gap allowed [V]).
9. Disk-headroom emergency mode accelerates expired drops and pauses new compaction.
10. Backups/restore note test: restore + replay ledger/tombstones before serving (shared with
    erasure suite).

**Acceptance criteria:** all data classes have a policy with default/floor/mechanism; every
destructive step is validated, durable, fenced, resumable and idempotent; active-window,
legal-floor and erasure guards are enforced; dry-run is side-effect free; headroom and
failures surface via metrics/alerts; tests above pass on PostgreSQL 18.
