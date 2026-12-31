# Customer erasure specification

Status: **Recommended** (ADR-018, ADR-020). Preserves INV-I3 and INV-D3. Block rewrite
mechanics are shared with [`compaction.md`](compaction.md); block encoding with
[`storage-format.md`](storage-format.md); search segments with
[`search-engine.md`](search-engine.md); projections with [`analytics-engine.md`](analytics-engine.md).

Evidence labels: **[V]** verified in repo, **[H]** historical measurement, **[C]** calculated,
**[M]** modelled, **[A]** assumption, **[U]** unresolved.

## 1. Purpose and scope

Erasure removes or masks all data attributable to one subject (and every id in its merge
group) across every representation, destroys the subject's PII vault key, performs supported
remote deletions, and records verifiable evidence. It is a durable, resumable, idempotent
saga that can crash at any step and be re-driven without double effects or loss of other
subjects' data.

Out of scope: retention expiry ([`retention.md`](retention.md)), tenant offboarding,
legal holds beyond blocking the request (OQ-18 open: erasure SLA vs backup wording).

## 2. Verified baseline

- 9-step saga with durable progress in `identity.deletion_request_steps`, one open request
  per user via partial unique index, merge group captured in `related_user_ids` [V schema].
- Steps and targets: `block_sends` (suppress channels, cancel journey runs/waiters) ≤ smoke
  fast; `destroy_dek` wipes vault ciphertext + wrapped DEK and writes
  `identity.key_destruction_ledger` (outside backup set) **target ≤ 60 s**; hot identity rows
  **≤ 5 min**; `delete_events` currently deletes from `events` hot table only; delivery,
  analytics, destination delete, canary reads, audit bundle; **full saga ≤ 24 h** [V schema
  + `crates/engine/src/security/erasure.rs`].
- Vault: AES-256-GCM under per-user DEK sealed by AES-KW, AAD binds user/key/wrap id; KDL
  replay on restore marks pending destructions applied [V `vault.rs`, `model.rs`].
- Gaps: no block, search-segment or projection rewrite; no export file removal/verification;
  no tombstone preventing late/backfill events reintroducing the subject; race between
  ingestion commit and erasure scan; canary coverage limited to vault/hot rows; backups
  retain unencrypted block rows for their lifetime.

## 3. Data model (additive design)

Existing tables/columns remain authoritative. Step vocabulary CHECK must be widened by a
migration (ADR-017 chain) to include new steps.

```sql
-- Tombstone: the durable "subject may never reappear" marker. Written early (step 1),
-- read by ingestion, backfill, identity merge and connector webhooks in the same tx.
CREATE TABLE identity.erased_subjects (
  subject_id     text        NOT NULL CHECK (char_length(subject_id) BETWEEN 1 AND 128),
  request_id     uuid        NOT NULL REFERENCES identity.deletion_requests(request_id),
  merge_group    text[]      NOT NULL,        -- snapshot of related_user_ids
  masked_email_hash bytea,                    -- optional, so suppression survives merge
  erased_at      timestamptz NOT NULL DEFAULT now(),
  completed_at   timestamptz,
  PRIMARY KEY (subject_id)
);

-- One row per physical artefact the saga must rewrite/retire. Rewrite targets are claimed
-- with leases/fencing; each rewrite is a copy-on-write generation.
CREATE TABLE ops.erasure_targets (
  target_id     uuid PRIMARY KEY DEFAULT uuidv7(),
  request_id    uuid NOT NULL REFERENCES identity.deletion_requests(request_id) ON DELETE CASCADE,
  kind          text NOT NULL CHECK (kind IN
                  ('event_block','search_segment','projection_bucket','export_file','log_partition')),
  object_id     text NOT NULL,                -- block/segment id, bucket key, file id
  window_start  timestamptz,
  window_end    timestamptz,
  state         text NOT NULL DEFAULT 'pending'
                CHECK (state IN ('pending','claimed','rewriting','verified','done','failed','skipped')),
  output_object_id text,                      -- replacement block/segment generation
  lease_id      uuid,
  lease_until   timestamptz,
  fencing_token bigint NOT NULL DEFAULT 0,
  attempts      integer NOT NULL DEFAULT 0,
  rows_removed  bigint NOT NULL DEFAULT 0,
  result        jsonb NOT NULL DEFAULT '{}',
  last_error    text,
  updated_at    timestamptz NOT NULL DEFAULT now(),
  UNIQUE (request_id, kind, object_id)
);

CREATE INDEX erasure_targets_open_idx ON ops.erasure_targets (state, request_id)
  WHERE state IN ('pending','claimed','rewriting','failed');

-- Per-window erasure lock so compaction/retention/backfill do not race rewrites.
CREATE TABLE events.erasure_window_locks (
  window_start timestamptz NOT NULL,
  window_end   timestamptz NOT NULL,
  request_id   uuid NOT NULL,
  locked_at    timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (window_start, window_end, request_id)
);
```

`identity.deletion_requests.key_destroyed_at`, `canary_result`, `audit_bundle` and
`identity.deletion_request_steps` are reused unchanged; new steps are appended (order shown
in §4). `key_destruction_ledger` remains outside the backup set; erasure adds no PII to it.

## 4. State machine and saga steps

Request: `pending → in_progress → completed` (or `failed` retryable, `cancelled` only before
`destroy_dek`). Each step: `pending → in_progress → completed` (or `skipped` when
inapplicable like no destination, `failed` with bounded retry/backoff). Step completion and
output pointers commit in one transaction with `WHERE status IN ('pending','in_progress')`
so double-completion is a no-op.

Saga order (existing steps keep names/order; [new] steps added):

1. `block_sends` — insert tombstones into `identity.erased_subjects` and suppress all
   channels **first**; cancel open journey runs/waiters. Must precede `destroy_dek` (needs
   hashes/identifiers before identity rows disappear). Ingestion checks tombstone (see §6).
2. `destroy_dek` — delete vault ciphertext + wrapped DEK, append KDL entry. Target ≤ 60 s.
   After this, no new PII can be decrypted even in pre-erasure backups.
3. `delete_identity_rows` — profile, identifiers, consents, merge log, segment membership,
   dirty rows (existing).
4. `delete_events` — delete hot log rows for `related_user_ids`; record per-partition counts.
5. `rewrite_blocks` [new] — copy-on-write new generation for every block containing subject
   rows; retire old block; never mutate a block in place (§5.1).
6. `rewrite_search_segments` [new] — rebuild/retire segments containing the subject (§5.2).
7. `delete_delivery_rows` — send ledger, provider events, job payloads, webhook events,
   journey history (existing); ledger idempotency keys retained as pseudonymous hashes only.
8. `delete_analytics_rows` — user-keyed feature rows, usage counters, exports metadata;
   includes projection buckets [new] (§5.3).
9. `delete_exports` [new] — delete export files under `OPENENGAGE_EXPORT_DIR` that contain
   subject rows; file first, then row; `NotFound` is success (§5.4).
10. `destination_delete` — enqueue remote deletion intents for connected destinations that
    support it; record `not_supported` explicitly; never claims remote success without
    receipt (ADR-013 ledger semantics).
11. `canary_reads` — verification (§7).
12. `audit_bundle` — append audit entries and final evidence bundle; mark request completed
    and tombstone `completed_at`.

`ops.erasure_targets` rows are materialised before step 5 by scanning block/search/projection
-a listed metadata; step 5–6, 9 consume them. Each step processes bounded target units per
claim, renewing leases; failed targets back off and surface metrics.

## 5. Algorithms

### 5.1 Block-aware rewrite (INV-D3)

Discovery: for each sealed window overlapping retention, find blocks whose metadata
indicates the subject may be present. If no per-block subject index exists, scan row-group
stats/min-max on `user_id` then decode candidate row groups; a false positive rewrite is
acceptable, a false negative is not, so discovery falls back to a full scan when stats are
inconclusive. Build `ops.erasure_targets(kind='event_block', object_id=block_id, window)`.

Rewrite of a block:
1. Acquire window locks (`events.erasure_window_locks`) and advisory
   `pg_advisory_xact_lock(hashtextextended('events.window:'||window_start,0))`; set window
   `blocked_erasure` in compaction state so compaction/retention skips it.
2. Claim target (`FOR UPDATE SKIP LOCKED`, lease + fencing token). If target already
   `done`, return success (idempotent resume).
3. Read source block in one snapshot; filter rows with `user_id = ANY(request.related_user_ids)`.
   Write a new block generation (new `block_id`, `generation+1`, `superseded_by` set on old)
   containing exactly the remaining rows in canonical order. Record `rows_removed`; verify
   output row count = input − removed, checksum valid, output contains no related id.
4. If zero rows remain, retire without replacement.
5. One manifest transaction: CAS on manifest revision/lock, swap source block for output
   block(s), set old block `retiring` with `superseded_by`, set target `verified`. Commit.
   Readers see old or new generation, never both (manifest is the single visibility point).
6. Cleanup: after commit, delete retiring block rows asynchronously; mark target `done`.
   Crash before manifest commit leaves orphan output block to sweep; crash after is resumed
   idempotently (output already referenced → done). A stale worker cannot commit because the
   manifest/target update checks `lease_id` and `fencing_token` (INV-R2).

Late events arriving for a sealed/erased window are prevented at ingestion by tombstone
check (§6), and compaction ignores/re-seals only non-erased subjects; if an erased id is ever
found in a block, target discovery re-queues it and verification (§7) fails.

### 5.2 Search segments

Segments are derived; the builder rewrites marked segments excluding the subject and swaps
the segment manifest atomically (same generation pattern as [`search-engine.md`](search-engine.md)
§erasure). Key destruction alone does not erase search tokens; search is rewritten explicitly.
Segments covering only erased rows are retired.

### 5.3 Projections and rollups

- User-keyed rows (`subject_key`) and `user_daily_features` are deleted by subject.
- Aggregate buckets that could include a single subject remain aggregate-only non-PII when
  k-anonymity/aggregation policy in [`analytics-engine.md`](analytics-engine.md) says so;
  otherwise affected buckets are recomputed from rewritten blocks (exclude erased subject)
  or deleted. The choice per projection table is declared in a registry
  (`ops.projection_erasure_policies`) so verification knows what to expect.
- Caches/materialised views holding subject data are invalidated via a schema epoch counter.

### 5.4 Exports and files

Export jobs record file paths and a manifest of included subject ids/columns. For each file:
validate path is inside `OPENENGAGE_EXPORT_DIR` (no traversal), unlink; `NotFound` = success;
then delete row/file record. Any unlink error fails the target and retries; the row is never
removed before the file. Temporary/staging files from in-flight exports are cancelled and
cleaned; exports started after the tombstone exclude erased subjects (export builder filters
`identity.erased_subjects`).

### 5.5 Remote providers and connectors

Only destinations whose adapter declares `supports_delete` are called, through the unified
side-effect ledger with idempotency key `erasure:<request_id>:<destination_id>`
(ADR-013). Outcomes: `accepted`, `processed`, `not_supported` (recorded), `failed` retryable,
`unknown` → needs review, never blind retried. Provider callbacks/webhooks for an erased
subject are dropped using the tombstone; suppression hashes remain so re-imports do not
resurrect marketing.

## 6. Concurrency with ingestion, merge, compaction, retention, backfill

- **Ingestion race:** every ingest transaction that would write a row for subject `u` takes
  a shared transaction advisory lock `identity.subject:<u>` and checks
  `identity.erased_subjects`; if present, the event is rejected/dropped (quarantine with
  reason `subject_erased`, no event row, no side effect). Erasure step `block_sends` takes
  the same advisory lock exclusively while inserting tombstones and before scanning, so no
  commit in flight can land after the tombstone without being observed. Events already
  acknowledged before the tombstone commit are covered by discovery/deletion.
- **Identity merge after erasure:** merge into or from an erased subject is refused; merge
  group snapshot in tombstone covers earlier merges; `merge_log` rows for the group are
  deleted while the canonical id remains tombstoned.
- **Compaction:** windows with active erasure targets/locks are `blocked_erasure`;
  compaction skips them. Erasure rewrites take the window advisory lock before compaction.
- **Retention:** skips targets/windows referenced by open requests; may not delete windows
  whose rewrite is pending.
- **Backfill/import:** import workers check tombstones first and exclude erased subjects;
  historical imports cannot reinsert them (quarantine + alert as a bug if attempted).
- **Compaction re-seal vs rewrite:** whichever gets the window lock first proceeds; the
  other observes the lock/target state and defers. Manifest CAS/fencing prevents lost
  updates; if a re-seal supersedes a block being rewritten, target discovery re-runs and
  rewrites the new generation.

## 7. Verification and evidence

`canary_reads` proves absence across every representation:

1. Vault decrypt attempt for every related id returns destroyed/absent; KDL entry present
   and replayed (`applied_at` set where local KDL) [V existing canary].
2. SQL probes: no rows for related ids in hot tables, log partitions, user-keyed
   projections, delivery/identity tables.
3. Block scan: for every block in windows overlapping the subject's lifetime, verify no row
   with `user_id = ANY(related)` and verify block checksums/row counts; rely on stored
   rewrite evidence per target plus a sampled/full scan (full scan for small deployments,
   manifest-level evidence for large; sampling rate experiment-gated). Any hit re-queues the
   target and fails verification.
4. Search: query each configured identifier/name token for the subject returns no hit;
   segment manifests contain no related ids.
5. Files: export manifests/paths for related ids absent on disk.
6. Remote: ledger receipts recorded or explicitly `not_supported`.

Evidence bundle (`identity.deletion_requests.canary_result`/`audit_bundle`): request id,
merge group hash, counts per step, rewritten block/segment ids and checksums, timestamps,
KDL ids, verification queries version, pass/fail per probe, and a SHA-256 digest of the
bundle. `audit_bundle` appends `privacy.erasure.completed` to the audit chain in the same
transaction as `completed` (INV-I4). Steps failing verification mark the request `failed`
(retryable) with error, never `completed`.

## 8. Timing bounds and backup caveat

| Boundary | Verified / proposed |
| --- | --- |
| Key destroyed | ≤ 60 s [V historical target] |
| Sends blocked, hot identity rows gone | ≤ 5 min [V historical target] |
| Blocks/search/exports/projections rewritten, verification passes | within the completion boundary; full saga ≤ 24 h [V schema comment]; per-block time gated by EXP-002/EXP-003 |
| Remote provider deletion | best effort; receipt/`not_supported`/`unknown` recorded; not counted as completed guarantee |
| Backups | **caveat:** pre-erasure backups retain unencrypted block/event rows for the operator's backup retention window. Crypto-shredding protects vault PII only once keys are destroyed and KDL replayed; it does **not** erase payloads in old backups. Operators must bound backup retention and exclude/expire erased-subject data per policy (OQ-18). Restore replays KDL + `identity.erased_subjects` before serving and re-queues erasure targets. |

## 9. Configuration, limits, observability

Config: `OPENENGAGE_ERASURE_ENABLED`, per-step batch/claim size and concurrency, lease TTL,
retry backoff, max attempts, block scan verification mode, `OPENENGAGE_EXPORT_DIR`,
destination timeout. Resource usage admitted under [`resource-management.md`](resource-management.md)
as low-priority background work (pauses under disk pressure except key destruction and send
blocking, which always run).

Metrics: `openengage_erasure_requests_open{status}`,
`openengage_erasure_step_duration_seconds{step}`, `openengage_erasure_failed_total{step}`,
`openengage_erasure_targets_pending{kind}`, `openengage_erasure_blocks_rewritten_total`,
`openengage_erasure_rows_removed_total{kind}`, `openengage_erasure_key_destroy_seconds`
(target ≤ 60 s), `openengage_erasure_canary_failures_total`,
`openengage_erasure_remote_outcomes_total{outcome}`. Logs/traces: request id, step, target
id, counts, durations, error class — no subject ids/PII in logs (hashed/pseudonymous ids
only). Alerts: open request older than SLA, step dead, canary failure, KDL unavailable
(key destruction blocked, highest severity), tombstone-hit ingestion attempts.

## 10. Testing and acceptance

Required tests:

1. **Crash resume:** kill worker at each step and mid-block-rewrite (before/after manifest
   commit, mid cleanup, mid unlink, mid remote enqueue); restart; exactly-once effect, saga
   completes.
2. **Double complete / stale worker:** two workers race a step/target; expired lease reclaim;
   stale worker's commit affects zero rows (INV-R2).
3. **Erasure completeness property:** random event sets across log/blocks/search/projections/
   exports with two subjects; erase A; every representation retains exactly B's data and
   zero A rows; block checksums and row counts reconcile (INV-D3); canary passes.
4. **Identity merge:** erase canonical and source covers whole merge group; merge attempts
   after tombstone refused; export/segment membership removed.
5. **Ingestion race:** concurrent ingest during erasure either commits before tombstone and
   is removed, or is rejected after tombstone; no resurrected rows; backfill of erased
   subject rejected.
6. **Compaction/retention concurrency:** erasure vs re-seal vs partition drop; lock/state
   defers correctly; no lost updates; manifest CAS.
7. **Backup caveat drill:** restore pre-erasure backup, replay KDL/tombstones, verify vault
   unreadable and erasure targets re-queued; document remaining backup rows (policy check).
8. **Remote outcomes:** not_supported/unknown/failure recorded; ambiguous never auto-retried
   (ADR-013).
9. **Audit:** completion audit entry chain valid; evidence digest reproducible; KDL entry has
   no PII.

**Acceptance criteria:** every listed representation has a verified removal path; the saga
is durable, fenced, crash-resumable and idempotent; tombstones prevent re-introduction;
verification evidence is recorded and audit-chained; INV-I3 and INV-D3 property tests pass;
backup/key-destruction behavior and remote non-guarantees are documented and tested.
