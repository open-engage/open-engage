---
title: "Open-Engage v0.1 — Database Schema Notes"
status: "Companion to docs/specs/02-database-schema.sql (authoritative DDL)"
date: 2026-12-28
owner: "Spec Agent 2 (Data & Persistence)"
companion_ddl: docs/specs/02-database-schema.sql
inputs:
  - docs/specs/00-SPEC-INDEX.md
  - docs/research/audit/FINAL-ACTION-PLAN.md
  - docs/research/audit/03-stack-simplification.md
  - docs/research/audit/04-product-verdict.md
  - docs/research/05-MVP-AND-ROADMAP-V2.md
---

# Open-Engage v0.1 — Database Schema Notes

This document explains and justifies the schema in [`02-database-schema.sql`](02-database-schema.sql).
**If this document and the SQL ever disagree, the SQL file wins for table/column names** and the
disagreement must be fixed in the SQL first (00-SPEC-INDEX.md §8). Section numbers in this file
are referenced from the SQL header.

Scope: **PostgreSQL 18.x (18.7 at time of writing), stock `postgres:18` image, zero required
extensions, zero additional daemons** (FINAL-ACTION-PLAN §3.1). Anything marked
`OUT_OF_SCOPE_V1` is deferred and must not be implemented in v0.1.

---

## 1. ER-style overview

### 1.1 Schema map (text ER diagram)

```text
app ─────────────────────────────────────────────────────────────────────────────────────
  users (admin/console users; uuid PK)
   ├─< roles PK (user_id) ──> users (single-org RBAC: owner | admin | member)
   ├─< api_keys ──> users (created_by); scopes CHECK = 5 scopes (§2.0/01 §1.3)
   ├─  audit_log            single-instance hash chain: (seq) PK, prev_hash → prev entry_hash
   ├─  usage_counters       sharded time-bucket counters (no FK; counter_key + user_id)
   ├─  limits               numeric single-instance limits registry, PK (limit_key)
   ├─  settings             JSONB singleton KV, PK (key) — replaces any org entity (see §1.2)
   ├─  idempotency_keys     PK (key); 24 h admin-write replay store
   └─< import_jobs          PK import_id; dry_run_id self FK
        ├─< import_files    PK (import_id, file_index); checkpoint byte_offset/row_number
        └─< import_errors   PK error_id; DLQ rows (no FK to jobs beyond import_id)

identity ───────────────────────────────────────────────────────────────────────────────
  profiles (user_id text PK)  ← canonical profile; no raw PII
   ├─< identifiers (identifier_type, value) PK  [FK user_id → profiles CASCADE]
   ├─  pii_vault (user_id) PK; key_id UNIQUE; profiles.pii_ref → key_id
   ├─< consents (append-only consent events; no FK to profiles)
   ├─< merge_log (merge | unmerge | quarantine; provenance + snapshots; no raw PII)
   │      └─ reverts_merge_id ──> merge_log (self)
   ├─< deletion_requests ──< deletion_request_steps
   └─  key_destruction_ledger UNIQUE (key_id)  (PRODUCTION: external store, OUTSIDE backup set)

events ─────────────────────────────────────────────────────────────────────────────────
  events (PARTITION BY RANGE (occurred_at); PK (occurred_at, event_id))
   ├─ events_pYYYYMMDD (daily partitions, [00:00Z, next 00:00Z))
   └─ events_default (safety net; keep empty)
  ingest_dedupe (event_id) PK  [24 h dedupe window]
  event_schemas  (event_type, version) PK [one active per type]
  event_quarantine (strict schema mode auxiliary sink)

segments ───────────────────────────────────────────────────────────────────────────────
  segment_defs (segment_id PK)
   ├─< segment_membership PK (segment_id, user_id)  [FK → segment_defs CASCADE]
   ├─< segment_runs        [FK → segment_defs CASCADE]
   └─< segment_snapshots   [FK → segment_defs CASCADE (source and target)]
  segment_dirty_users (user_id) PK  [queue; no FK]

journeys ───────────────────────────────────────────────────────────────────────────────
  journey_defs (journey_id PK)
   ├─< journey_revisions (journey_id, version)
   │      ▲ journey_defs.active_version ── FK (DEFERRABLE INITIALLY DEFERRED)
   └─< journey_runs (run_id PK)
        ├─< journey_waiters   PK (run_id, node_id)  [FK → journey_runs CASCADE]
        └─< journey_goals     UNIQUE (run_id, goal_key) [FK → journey_runs CASCADE]
  journey_signals    (dedupe_key) UNIQUE  [event/segment/api/scheduled queue]

delivery ───────────────────────────────────────────────────────────────────────────────
  jobs  (generic outbox/queue; delivery.jobs)
  send_ledger (message_id PK; idempotency_key UNIQUE) ── provider_events (by provider/message id)
  suppressions (channel, recipient_hash) PK
  destinations ──< outbound_webhook_events [FK destination_id CASCADE]
  templates

analytics ──────────────────────────────────────────────────────────────────────────────
  user_daily_features (user_id, day) PK
  segment_counts_daily (segment_id, day) PK
  export_jobs (export_id PK)  [async CSV / DSAR export files]
```

### 1.2 Relationship and FK rules

Single-tenancy decision (`MULTI_TENANCY = OUT_OF_SCOPE_V1`): there is **no organization/workspace entity table**. One company self-hosts one instance, so no setting needs an org row: instance settings that need storage live in the singleton KV tables `app.settings` (PK `key`) and `app.limits` (PK `limit_key`); everything else is env/config (`01-api-contracts.md` §1.4). This removes the former multi-tenant root table and every tenant column/FK/cascade that hung off it.

| Relationship | FK / constraint | Delete behaviour | Rationale |
|---|---|---|---|
| `app.roles.user_id` → `app.users` | `user_id REFERENCES app.users (user_id)`; PK `(user_id)` | `ON DELETE CASCADE` | Role row is meaningless without the user. |
| `app.roles.granted_by`, `app.api_keys.created_by` → `app.users` | nullable FK | `ON DELETE SET NULL` | Deleting a granter/creator must not delete roles/keys or block user deletion. |
| `app.import_files` → `app.import_jobs` | `import_id REFERENCES app.import_jobs (import_id)` | `ON DELETE CASCADE` | Files belong to an import job; `import_id, file_index` is the PK. |
| `app.import_errors` → `app.import_jobs` | `import_id REFERENCES app.import_jobs (import_id)` | `ON DELETE CASCADE` | DLQ rows die with the import job. |
| `app.import_jobs.dry_run_id` → `app.import_jobs` | self FK `dry_run_id REFERENCES app.import_jobs (import_id)` | `ON DELETE SET NULL` | A real run references the dry-run that authorized it; deleting the dry-run must not delete the real run. |
| `identity.identifiers` → `identity.profiles` | `user_id REFERENCES identity.profiles (user_id)` | `ON DELETE CASCADE` | Identifiers cannot exist without an owning profile; erasure deletes profiles explicitly in saga order. |
| `segments.segment_membership` / `segment_runs` / `segment_snapshots` → `segment_defs` | `segment_id REFERENCES segments.segment_defs (segment_id)` (snapshots: source + target) | `ON DELETE CASCADE` | Derived rows die with the segment definition. |
| `journeys.journey_revisions` → `journey_defs` | `journey_id REFERENCES journeys.journey_defs (journey_id)` | `ON DELETE CASCADE` | Revisions belong to a journey. |
| `journeys.journey_defs.active_version` → `journey_revisions` | `(journey_id, active_version) → (journey_id, version)` | `DEFERRABLE INITIALLY DEFERRED`, `ON DELETE NO ACTION` | Allows activating a revision and updating the pointer in either order in one transaction; a revision with runs must not vanish silently. |
| `journeys.journey_runs` → `journey_defs`, `journey_revisions` | `journey_id → journey_defs`, `(journey_id, journey_version) → revisions` | `ON DELETE CASCADE` (defs), `ON DELETE NO ACTION` (revisions) | Runs are history: deleting a journey cascades its runs explicitly; deleting a pinned revision under live runs is refused by NO ACTION (archive instead). |
| `journeys.journey_waiters` / `journey_goals` → `journey_runs` | `run_id REFERENCES journeys.journey_runs (run_id)` | `ON DELETE CASCADE` | Waiters/goals are part of the run. |
| `identity.deletion_request_steps` → `deletion_requests` | `request_id` | `ON DELETE CASCADE` | Steps are part of the request. |
| `delivery.outbound_webhook_events` → `delivery.destinations` | `destination_id REFERENCES delivery.destinations (destination_id)` | `ON DELETE CASCADE` | Events belong to a destination. |
| `identity.merge_log.reverts_merge_id` → `merge_log` | self FK | `ON DELETE NO ACTION` | Append-only provenance; erasure deletes rows explicitly (FK must never delete audit/ledger rows as a side effect). |
| `delivery.outbound_webhook_events.replay_of` → self | self FK | `ON DELETE NO ACTION` | Replay lineage is evidence; never cascaded. |

**Tables with no FK (intentional):** `events.events`, `events.ingest_dedupe`,
`events.event_quarantine`, `app.usage_counters`, `segments.segment_dirty_users`,
`journeys.journey_signals`, `delivery.jobs`, `delivery.suppressions`,
`delivery.provider_events`, `identity.consents`, `identity.merge_log`,
`identity.deletion_requests`, `identity.pii_vault`, `app.audit_log`, `app.idempotency_keys`,
`analytics.user_daily_features`, `analytics.segment_counts_daily`, `analytics.export_jobs`,
and `identity.key_destruction_ledger` (may be a separate database). These are high-write
append-only / queue / derived tables, saga-managed tables (erasure must destroy keys and
delete rows in saga order, not by FK cascade), or cross-database records. `app.audit_log` and
`identity.key_destruction_ledger` are evidence: no FK may delete them as a side effect of
deleting a profile/segment/journey.

**Canonical identifiers:** profile `user_id` is an opaque text (prefix `usr_` by convention);
`event_id` UUID v7; `run_id`, `journey_id`, `segment_id`, `message_id` as defined in
00-SPEC-INDEX.md \u00a74 (single-tenant update pending there — see §12). `app.users.user_id` is a
UUID admin user and is unrelated to `identity.profiles.user_id`. There is no tenant identifier
in v0.1.

---

## 2. Table-by-table notes

Legend for each table: **Owner** = package that writes it; **Write** = write pattern;
**Growth/retention** = growth and retention; **Indexes** = indexes and the query they serve
(see §4 for the full index plan).

### 2.0 Status & enum vocabularies (exact values)

These are the exact CHECK-constraint values in the SQL. They are repeated in the SQL footer
comment `9. Enum / status vocabulary quick reference`.

| Column | Exact values | Semantics |
|---|---|---|
| `app.roles.role` | `owner`, `admin`, `member` | Single-org RBAC roles. One role per user (PK `user_id`); at least one `owner` enforced by app. |
| `app.api_keys.status` | `active`, `revoked` | Revoked keys fail auth immediately. |
| `app.api_keys.scopes[]` | `ingest:write`, `admin`, `import:manage`, `privacy:erase`, `read` | Non-empty subset of exactly these 5 scopes (01-api-contracts.md §1.3). |
| `app.audit_log.actor_type` | `user`, `api_key`, `system` | Who/what caused the audited action. |
| `app.idempotency_keys.method` | `POST`, `PUT`, `PATCH`, `DELETE` | HTTP method bound to an `Idempotency-Key` entry. |
| `app.import_jobs.state` | `pending`, `running`, `paused`, `completed`, `failed`, `cancelled` | Import job lifecycle (03-migration-and-import.md §7.2). |
| `app.import_jobs.parity_status` | `pending`, `pass`, `fail` | Parity check outcome. |
| `app.import_files.state` | `pending`, `running`, `completed`, `failed` | Per-file checkpoint state. |
| `app.usage_counters.bucket_kind` | `1s`, `1m`, `1h` | Time-bucket width. |
| `identity.profiles.status` | `active`, `merged`, `erased` | `merged` requires `merged_into`; `erased` requires `erased_at`. Erasure normally hard-deletes. |
| `identity.identifiers.identifier_type` | `email`, `phone`, `anonymous_id`, `external_id`, `device_id` | `email`/`phone` values are keyed hashes (64 hex). |
| `identity.merge_log.action` | `merge`, `unmerge`, `quarantine` | Provenance record kind. |
| `identity.merge_log.status` | `applied`, `reverted`, `open`, `resolved`, `dismissed` | `merge` → `applied`/`reverted`; `unmerge` → `applied`; `quarantine` → `open`/`resolved`/`dismissed`. |
| `identity.merge_log.trigger_type` | `identify`, `alias`, `merge_api`, `system` | What requested the merge. |
| `identity.consents.channel` | `email`, `sms`, `webhook` | Consent channel. |
| `identity.consents.status` | `granted`, `denied`, `revoked` | Append-only event state; latest wins. |
| `identity.consents.source` | `api`, `import`, `webhook`, `system` | Origin of the consent event. |
| `identity.deletion_requests.status` | `pending`, `in_progress`, `completed`, `failed`, `cancelled` | Saga request state. |
| `identity.deletion_requests.reason` | `user_request`, `legal`, `admin` | Why erasure was requested (former `workspace_delete` value removed with single-tenancy; historical only). |
| `identity.deletion_request_steps.step_name` | `block_sends`, `destroy_dek`, `delete_identity_rows`, `delete_events`, `delete_delivery_rows`, `delete_analytics_rows`, `destination_delete`, `canary_reads`, `audit_bundle` | Saga steps in order (see §6.2). |
| `identity.deletion_request_steps.status` | `pending`, `in_progress`, `completed`, `failed`, `skipped` | Step state; idempotent by `(request_id, step_name)`. |
| `events.events.type` | regex `^[a-z][a-z0-9_]*$`, max 100 chars | Event type, snake_case. |
| `events.events.source` | `http`, `batch`, `sdk`, `import` | Ingest path that produced the row. |
| `events.event_schemas.mode` | `permissive`, `strict` | `permissive` default (store properties); `strict` → 202 + `errors[]` + quarantine. |
| `events.event_schemas.status` | `draft`, `active`, `deprecated` | One `active` version per event_type. |
| `segments.segment_defs.kind` | `dynamic`, `static` | `static` requires `rule IS NULL`, `mode='static'`. |
| `segments.segment_defs.mode` | `incremental`, `reconcile`, `static` | Freshness metadata `mode`. |
| `segments.segment_defs.status` | `active`, `archived`, `deleted` | Soft lifecycle. |
| `segments.segment_membership.source` | `evaluator`, `static_import`, `snapshot` | How the membership row was produced. |
| `segments.segment_dirty_users.reason` | `event`, `profile`, `segment_rule_changed`, `reconcile`, `absence_sweep`, `static_import` | Why the user is dirty. |
| `segments.segment_runs.run_type` | `incremental`, `reconcile`, `snapshot`, `static_import` | Run kind. |
| `segments.segment_runs.status` | `running`, `completed`, `failed` | Run state. |
| `segments.segment_snapshots.status` | `pending`, `running`, `completed`, `failed` | Snapshot run state. |
| `journeys.journey_defs.status` | `draft`, `active`, `paused`, `archived` | Journey lifecycle; `active` requires `active_version`. |
| `journeys.journey_defs.reentry_policy` | `never`, `after_completion`, `always` | Re-entry policy. |
| `journeys.journey_revisions.status` | `draft`, `active`, `archived` | One `active` revision per journey. |
| `journeys.journey_runs.status` | `running`, `waiting`, `completed`, `exited`, `cancelled`, `failed` | Run state; terminal states require `ended_at`. |
| `journeys.journey_waiters.wait_type` | `duration`, `event` | Timer vs wait-until-event. |
| `journeys.journey_waiters.status` | `waiting`, `claimed`, `fired`, `cancelled`, `expired`, `failed` | Waiter state. |
| `journeys.journey_waiters.fired_reason` | `timer`, `event`, `timeout`, `exit`, `cancel`, `erasure` | Why the waiter left `waiting`. |
| `journeys.journey_signals.signal_type` | `event`, `segment_enter`, `segment_exit`, `api_trigger`, `scheduled` | Signal kind. |
| `journeys.journey_signals.status` | `pending`, `processing`, `processed`, `failed` | Signal processing state. |
| `delivery.jobs.kind` | `delivery.send`, `delivery.webhook`, `journey.advance`, `segment.reconcile`, `segment.snapshot`, `partition.maintenance`, `retention.purge`, `erasure.step`, `export.csv`, `import.batch`, `maintenance.cleanup` | Job type. |
| `delivery.jobs.status` | `pending`, `processing`, `completed`, `failed`, `dead` | Queue state (see §7). |
| `delivery.send_ledger.channel` | `email`, `sms` | Message channel. |
| `delivery.send_ledger.origin` | `journey`, `api`, `test` | Who created the logical send. |
| `delivery.send_ledger.provider` | `ses`, `twilio` | Provider adapter (SendGrid OUT_OF_SCOPE_V1). |
| `delivery.send_ledger.status` | `queued`, `sending`, `accepted`, `delivered`, `opened`, `clicked`, `bounced`, `failed`, `suppressed`, `reconciled` | See §2.7 for exact transition definitions. |
| `delivery.suppressions.channel` | `email`, `sms`, `webhook` | Channel suppressed. |
| `delivery.suppressions.reason` | `bounce`, `complaint`, `unsubscribe`, `manual`, `erasure`, `twilio_opt_out`, `invalid` | Why suppressed. |
| `delivery.suppressions.source` | `provider`, `api`, `import`, `erasure`, `system` | Where the suppression came from. |
| `delivery.provider_events.provider` | `ses`, `twilio` | Provider. |
| `delivery.provider_events.event_type` | `delivered`, `bounced`, `complained`, `opened`, `clicked`, `unsubscribed`, `failed`, `undelivered` | Normalized provider event. |
| `delivery.provider_events.status` | `pending`, `processed`, `failed` | Processing state. |
| `delivery.destinations.type` | `webhook` | Meta Custom Audiences OUT_OF_SCOPE_V1 (v0.2). |
| `delivery.destinations.status` | `active`, `disabled` | Destination state. |
| `delivery.templates.channel` | `email`, `sms` | Template channel. |
| `delivery.templates.status` | `draft`, `active`, `archived` | Template lifecycle. |
| `delivery.outbound_webhook_events.event_type` | `journey.entered`, `journey.completed`, `journey.exited`, `message.sent`, `message.delivered`, `message.bounced`, `message.failed`, `segment.membership.changed`, `profile.deleted` | The exact 9 outbound webhook event types from 00-SPEC-INDEX.md §5. |
| `delivery.outbound_webhook_events.status` | `pending`, `delivering`, `delivered`, `failed`, `dead`, `cancelled` | Delivery state. |
| `analytics.export_jobs.kind` | `segment_members`, `events`, `profile`, `dsar_access`, `audit_log` | Export kind. |
| `analytics.export_jobs.status` | `pending`, `running`, `completed`, `failed`, `cancelled` | Export state. |

### 2.1 `app` schema

| Table | Owner | Write pattern | Growth / retention | Indexes and why |
|---|---|---|---|---|
| | `app.users` | `apps/api` | Auth/admin only; rare. | Small; retained. | PK `user_id`; `UNIQUE (email)` (lowercase enforced by CHECK). |
| `app.roles` | `apps/api` | Role grant/revoke. | Small. | PK `(user_id)`; `roles_user_idx (user_id)` for role lookup. |
| `app.api_keys` | `apps/api` | Create/revoke/update `last_used_at` (debounced). | Small. | PK `api_key_id`; `UNIQUE (key_hash)` auth lookup; `api_keys_status_idx (status)` for listing. |
| `app.audit_log` | `apps/api`, `apps/worker` | Append-only, one row per privileged mutation, hash-chained. | Grows with privileged actions; **retained ≥ 1 year** (default 365 days, `OPENENGAGE_AUDIT_RETENTION_DAYS`). | PK `(seq)`; `audit_log_time_idx (created_at DESC)` for `GET /v1/audit-log`; `audit_log_event_idx` for event-type filters; `audit_log_subject_idx (subject_type, subject_id) WHERE subject_id IS NOT NULL` for per-subject history. |
| `app.usage_counters` | `apps/api`, `apps/worker` | High-frequency atomic upsert; sharded 10–100 rows per hot key; cleanup deletes expired buckets. | Rows live one bucket + grace (1 s / 1 m / 1 h + 10 min), so bounded by active key count × shards. | PK `(counter_key, bucket_kind, bucket_start, shard)` serves the upsert and the SUM read; `usage_counters_expiry_idx` for cleanup; `usage_counters_user_idx (user_id) WHERE user_id IS NOT NULL` for erasure. |
| `app.limits` | `apps/api` | Config changes only. | Small. | PK `(limit_key)`. |
| `app.settings` | `apps/api` | Config changes only. | Small. | PK `(key)`. |
| `app.idempotency_keys` | `apps/api` (`Idempotency-Key` middleware) | Insert on first admin write; read for replay; cleanup deletes expired rows. | 24 h retention (`expires_at = now() + interval '24 hours'`); bounded by mutating admin requests. | PK `(key)` = unique scope; `idempotency_keys_expiry_idx (expires_at)` for cleanup. |
| `app.import_jobs` | `apps/api` (`/v1/imports`), `apps/worker` (`import.batch`) | Insert `pending` + enqueue `delivery.jobs` row in one transaction; worker updates state/counters; API pausing updates state. | Retained 90 days after terminal state (`imports.job_retention_days`). | PK `import_id`; `import_jobs_idempotency_uidx (idempotency_key) WHERE idempotency_key IS NOT NULL`; `import_jobs_created_idx (created_at DESC, import_id)` for listing; `import_jobs_active_idx (created_at) WHERE state IN ('pending','running')` for concurrency caps. `queue_job_id` references `delivery.jobs.job_id` by value (no FK; job rows are cleaned up after 7/14 days). |
| `app.import_files` | `apps/api` (upload), `apps/worker` (checkpoint) | Insert one row per uploaded file; worker updates `byte_offset`, `row_number`, `rows_read`, `state` per batch. | With the import job (90 days). | PK `(import_id, file_index)`. |
| `app.import_errors` | `apps/worker` (worker), `apps/api` (list/export) | Insert on rejected row; `ON CONFLICT` idempotent by unique key. | 30 days after terminal `completed_at` (`imports.error_retention_days`). | PK `error_id`; `import_errors_import_idx (import_id, created_at, error_id)` for `GET /v1/imports/{import_id}/errors`; `UNIQUE (import_id, file_index, row_number, error_code)` for idempotency. |

**Audit hash chain.** `prev_hash` is the previous entry's `entry_hash` (single instance;
genesis = 64 zero characters). `entry_hash` is computed by the application inside the same
transaction as the insert, after taking the constant advisory lock
`pg_advisory_xact_lock(hashtextextended('app.audit_log', 0))`. Canonical input string and hash
function (no tenant component in v0.1):

```
input = prev_hash || '|' || seq::text || '|' || event_type
        || '|' || COALESCE(subject_type,'') || '|' || COALESCE(subject_id,'')
        || '|' || payload::text
        || '|' || to_char(created_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"')
entry_hash = encode(sha256(convert_to(input, 'UTF8')), 'hex')
```

Example transactional insert (the app computes `seq`, `prev_hash`, `entry_hash` in one
statement so PostgreSQL's `jsonb::text` canonicalisation is used on both sides):

```sql
BEGIN;
SELECT pg_advisory_xact_lock(hashtextextended('app.audit_log', 0));

WITH params AS (
    SELECT $1::text       AS event_type,
           $2::text       AS actor_type,
           $3::text       AS actor_id,
           $4::text       AS subject_type,
           $5::text       AS subject_id,
           $6::jsonb      AS payload,
           clock_timestamp() AS created_at
), next AS (
    SELECT p.*,
           COALESCE((SELECT max(a.seq) FROM app.audit_log a), 0) + 1 AS seq,
           COALESCE((SELECT a.entry_hash FROM app.audit_log a
                      ORDER BY a.seq DESC LIMIT 1), repeat('0', 64)) AS prev_hash
    FROM params p
), hashed AS (
    SELECT n.*,
           encode(sha256(convert_to(
               n.prev_hash || '|' || n.seq::text || '|' || n.event_type
               || '|' || COALESCE(n.subject_type, '') || '|' || COALESCE(n.subject_id, '')
               || '|' || n.payload::text
               || '|' || to_char(n.created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
               'UTF8')), 'hex') AS entry_hash
    FROM next n
)
INSERT INTO app.audit_log
    (seq, event_type, actor_type, actor_id, subject_type, subject_id,
     payload, prev_hash, entry_hash, created_at)
SELECT seq, event_type, actor_type, actor_id, subject_type, subject_id,
       payload, prev_hash, entry_hash, created_at
FROM hashed;
COMMIT;
```

Verification query (returns 0 rows for `prev_ok`/`hash_ok` when the whole chain is valid):

```sql
SELECT seq, event_type,
       prev_hash = lag(entry_hash, 1, repeat('0', 64)) OVER (ORDER BY seq) AS prev_ok,
       entry_hash = encode(sha256(convert_to(
           prev_hash || '|' || seq::text || '|' || event_type
           || '|' || COALESCE(subject_type, '') || '|' || COALESCE(subject_id, '')
           || '|' || payload::text
           || '|' || to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
           'UTF8')), 'hex') AS hash_ok
FROM app.audit_log
ORDER BY seq;
```

Audit rows contain **no direct PII** (pseudonymous profile `user_id`, request ids, event metadata).
They are compliance evidence and are **not deleted by erasure**.

Example `payload` for a merge audit entry:

```json
{
  "merge_id": "019535d9-3df7-79fb-b466-fa907fa17f9e",
  "source_user_id": "usr_019535d9-8a10-7000-8000-000000000001",
  "target_user_id": "usr_019535d9-8a11-7000-8000-000000000002",
  "trigger_type": "identify",
  "moved_identifiers": 2,
  "attribute_conflicts": ["plan"]
}
```

### 2.2 `identity` schema

| Table | Owner | Write pattern | Growth / retention | Indexes and why |
|---|---|---|---|---|
| `identity.profiles` | `apps/api` (identify/alias/merge), `apps/worker` (merge, absence sweep) | One upsert/update per profile change; debounced; `fillfactor = 80` for HOT updates; `autovacuum_vacuum_scale_factor = 0.05`, `autovacuum_vacuum_threshold = 1000`, `autovacuum_analyze_scale_factor = 0.05`. | 1M profiles ≈ 1–4 GB (04 D8); retained until erasure; merged/erased tombstones retained for audit until erasure. | PK `(user_id)`; `profiles_email_hash_idx` / `profiles_phone_hash_idx` (partial, non-unique) for lookup/conflict detection; `profiles_merged_into_idx` (partial) for merge-group resolution/unmerge; `profiles_status_idx (status, last_seen_at DESC)` for listing and sweeps. |
| `identity.identifiers` | `apps/api`, `apps/worker` | Insert/refresh on identify/track; move `user_id` on merge; delete on anonymous expiry. | ~1–3 rows per profile; retained until erasure/expiry. | PK `(identifier_type, value)` = the uniqueness guarantee; `identifiers_user_idx` for identifiers of a profile (profile/DSAR/erasure); `identifiers_anonymous_expiry_idx (expires_at) WHERE identifier_type='anonymous_id' AND expires_at IS NOT NULL` for the expiry sweep. |
| `identity.merge_log` | `apps/api`, `apps/worker` | Append-only on merge/unmerge/quarantine; no updates except status transitions and `reverted_at`. | Small (merges are rare); retained until erasure (erasure deletes rows referencing the user). | `merge_log_source_idx`, `merge_log_target_idx` for provenance/merge-group and unmerge eligibility; `merge_log_open_quarantine_idx` for the open conflict queue; `merge_log_time_idx` for admin listing. |
| `identity.consents` | `apps/api`, `apps/worker` | Append-only event per consent change. | Proportional to consent changes; retained until erasure. | `consents_latest_idx (user_id, channel, purpose, occurred_at DESC, recorded_at DESC, consent_id DESC)` serves the latest-consent projection in the gate and `GET /consents`; `consents_user_idx` for full history (DSAR/erasure). |
| `identity.pii_vault` | `apps/api`, `apps/worker` | Insert/update on PII change (encrypt with per-user DEK); destroy on erasure. `fillfactor = 80`. | 1 row per profile with PII; retained until erasure. | PK `(user_id)`; `UNIQUE (key_id)` for `profiles.pii_ref` lookup; `pii_vault_destroyed_idx` for audit; `pii_vault_destruction_request_idx` for request lookup/canary. |
| `identity.deletion_requests` | `apps/api`, `apps/worker` | One row per erasure request; status transitions by saga. | Small; retained for audit (never contains raw PII). | PK `request_id`; `deletion_requests_one_open_per_user_uidx` (partial unique) prevents concurrent duplicate erasure for the same user; `deletion_requests_time_idx` for list; `deletion_requests_open_idx` for saga pickup. |
| `identity.deletion_request_steps` | `apps/worker` | One row per step per request; updated once per step transaction. | Small; retained with request. | PK `(request_id, step_name)` = idempotency; `deletion_request_steps_pending_idx` for step pickup. |
| `identity.key_destruction_ledger` | `apps/worker` (saga), ops | Append-only; **production: in a separate database/instance outside the backup set** (`OPENENGAGE_KDL_DSN`); `applied_at` set when replayed after restore. | Small; retained forever (evidence). | `UNIQUE (key_id)`; `key_destruction_ledger_user_idx` for audit/replay; `key_destruction_ledger_pending_replay_idx (applied_at) WHERE applied_at IS NULL` for restore replay. No FK to `pii_vault` because it may be a different database. |

### 2.3 `events` schema

| Table | Owner | Write pattern | Growth / retention | Indexes and why |
|---|---|---|---|---|
| `events.events` | `apps/api` (ingest micro-batches ≥50 events/tx), `apps/worker` (maintenance) | Append-only. No updates. 3 B-tree indexes per partition. | Daily partitions; **30-day default retention (7–90 configurable)** via `DROP TABLE` of expired daily partitions. At 1K eps: 43–86 GB/day, 1.3–2.6 TB/30 d `[ESTIMATE]` (04 D1). | PK `(occurred_at, event_id)` per partition; `events_user_occurred_idx (user_id, occurred_at DESC)` for profile timeline/DSAR/erasure; `events_type_user_occurred_idx (type, user_id, occurred_at DESC)` for event-wait matching and rolling-window counts. Exactly 3 B-tree indexes — do not add more without measuring. |
| `events.ingest_dedupe` | `apps/api` | Insert with `ON CONFLICT DO NOTHING` in the ingest transaction. | 24 h window (`expires_at = now() + interval '24 hours'`); cleanup deletes expired rows. | PK `(event_id)` = idempotency (invariant I2); `ingest_dedupe_message_uidx (message_id) WHERE message_id IS NOT NULL` catches repeated non-UUID Segment `messageId`s; `ingest_dedupe_expiry_idx` for cleanup. |
| `events.event_schemas` | `apps/api` | Low-frequency registry CRUD. | Small. | PK `(event_type, version)`; `event_schemas_one_active_per_type_uidx (event_type) WHERE status='active'`. |
| `events.event_quarantine` | `apps/api` | Insert only on strict-schema rejection (with redacted payload); cleanup after 30 days. | Bounded by rejected records; `expires_at` default 30 days. | `event_quarantine_time_idx` for inspection; `event_quarantine_expiry_idx` for cleanup. |

**Auxiliary table note:** `events.event_quarantine` was originally beyond the 00-SPEC-INDEX.md §6
list; it is now listed in §6 and is the single canonical name used by 00/01/03/04/06
(`events.event_quarantine`). It makes the strict-schema "202 + `errors[]` + quarantine" behaviour
(FINAL-ACTION-PLAN C12) durable without storing raw PII. See §12 (open questions).

### 2.4 `segments` schema

| Table | Owner | Write pattern | Growth / retention | Indexes and why |
|---|---|---|---|---|
| `segments.segment_defs` | `apps/api`, `apps/worker` | CRUD + metadata updates (`member_count`, `evaluated_at`, `reconciled_at`). | Small. | PK `segment_id`; `UNIQUE (segment_id)` for composite FKs; `segment_defs_name_uidx (name) WHERE status <> 'deleted'`; `segment_defs_status_idx` for listing. |
| `segments.segment_membership` | `apps/worker` | Derived; insert/delete per membership delta; `rule_version` recorded. | Up to profiles × active segments (1M × 100 worst case is the storage driver; typically far less). Removed rows are deleted immediately. | PK `(segment_id, user_id)`; `segment_membership_user_idx` for "segments of user" (journey triggers, profile, erasure); `segment_membership_segment_matched_idx` for member list/export pagination. |
| `segments.segment_dirty_users` | `apps/api` (enqueue), `apps/worker` (claim) | One row per user, upserted once per ingest micro-batch; `segment_ids` is an affected-segment list (empty = all active dynamic segments). Lease-fenced. | Bounded by number of users with pending evaluation; `fillfactor = 70`; autovacuum scale factor 0.05/threshold 500. | PK `(user_id)`; `segment_dirty_users_claim_idx (due_at) WHERE lease_id IS NULL` for the global claim; `segment_dirty_users_lease_idx (lease_until) WHERE lease_id IS NOT NULL` for stale-lease rescue. |
| `segments.segment_runs` | `apps/worker` | Insert on run start; update counts/status on completion. | 30 days. | PK `run_id`; `segment_runs_segment_time_idx` for freshness/history; `segment_runs_running_idx` for stuck-run detection. |
| `segments.segment_snapshots` | `apps/worker` | Insert on snapshot request; update counts/status. | 30 days (or with target segment). | PK `snapshot_id`; `segment_snapshots_segment_time_idx` for history. |

### 2.5 `journeys` schema

| Table | Owner | Write pattern | Growth / retention | Indexes and why |
|---|---|---|---|---|
| `journeys.journey_defs` | `apps/api` | CRUD + status transitions. | Small. | PK `journey_id`; `UNIQUE (journey_id)` for composite FKs; `journey_defs_name_uidx`; `journey_defs_status_idx`. |
| `journeys.journey_revisions` | `apps/api` | Immutable revision rows; status transitions draft→active→archived. | Small. | PK `(journey_id, version)`; `UNIQUE (journey_id, version)` for composite FKs; `journey_revisions_one_active_uidx (journey_id) WHERE status='active'`; `journey_revisions_status_idx`. |
| `journeys.journey_runs` | `apps/worker`, `apps/api` (trigger/cancel) | Insert per entry; update on every node transition. `fillfactor = 80`. | Closed runs retained **90 days** (configurable). | PK `run_id`; `UNIQUE (run_id)` for composite FKs; `journey_runs_one_active_per_user_uidx (journey_id, user_id) WHERE status IN ('running','waiting')`; `journey_runs_journey_status_idx` for run listing; `journey_runs_user_idx` for profile/DSAR/erasure; `journey_runs_lease_idx` for stale lease rescue. |
| `journeys.journey_waiters` | `apps/worker`, `apps/api` (cancel) | One row per waiting node; lease-fenced claims. `fillfactor = 70`, autovacuum 0.05/500. | Terminal waiters retained 90 days (configurable). | PK `(run_id, node_id)`; `journey_waiters_timer_due_idx (due_at) WHERE status='waiting' AND wait_type='duration'`; `journey_waiters_event_wait_idx (event_type, user_id) WHERE status='waiting' AND wait_type='event'`; `journey_waiters_event_timeout_idx`; `journey_waiters_lease_idx`. |
| `journeys.journey_signals` | `apps/api` (insert), `apps/worker` (claim) | Durable queue with dedupe key; `fillfactor = 70`, autovacuum 0.05/500. | Processed signals **30 days**. | PK `signal_id`; `UNIQUE (dedupe_key)` idempotency; `journey_signals_claim_idx (received_at, signal_id) WHERE status='pending'`; `journey_signals_user_idx` for erasure/debug; `journey_signals_lease_idx`. |
| `journeys.journey_goals` | `apps/worker` | Append-only, idempotent by `(run_id, goal_key)`. | Retained with the run (90 days); see §3 retention table. | PK `goal_id`; `UNIQUE (run_id, goal_key)` idempotency; `journey_goals_journey_time_idx` for per-journey conversion queries. |

### 2.6 `delivery` schema

| Table | Owner | Write pattern | Growth / retention | Indexes and why |
|---|---|---|---|---|
| `delivery.jobs` | `apps/worker` (JobQueue); enqueued by `apps/api`/`apps/worker` in business transactions | High churn: insert in tx, claim via `FOR UPDATE SKIP LOCKED`, lease-fence, retry/backoff, delete. `fillfactor = 70`, autovacuum 0.02/500. | Completed deleted after **7 days**; `dead` (DLQ) after **14 days**. | PK `job_id`; `jobs_dedupe_uidx (kind, dedupe_key) WHERE dedupe_key IS NOT NULL` for idempotent enqueue; `jobs_claim_idx (due_at, job_id) WHERE status IN ('pending','failed')` for the hot claim; `jobs_processing_lease_idx (lease_until) WHERE status='processing'` for expired-lease rescue; `jobs_cleanup_idx (status, updated_at) WHERE status IN ('completed','dead')`; `jobs_status_idx` for per-tenant visibility. |
| `delivery.send_ledger` | `apps/worker`, `apps/api` (API sends) | Insert `queued`; claim → `sending` → provider result → `accepted`/`failed`/`reconciled`; webhook updates delivered/opened/clicked/bounced; policy gate updates `suppressed`. `fillfactor = 80`, autovacuum 0.05/500. | Ledger retained **≥ 1 year**; erasure deletes rows. | PK `message_id` (deterministic hash); `UNIQUE (idempotency_key)` (I3); `send_ledger_journey_node_uidx (journey_id, run_id, node_id, journey_version) WHERE origin='journey'`; `send_ledger_provider_message_uidx (provider, provider_message_id) WHERE provider_message_id IS NOT NULL`; `send_ledger_status_idx` for send log; `send_ledger_user_idx` for DSAR/erasure; `send_ledger_queued_due_idx` for held/rescheduled sends; `send_ledger_sending_lease_idx` for the ambiguous-`sending` reconciler; `send_ledger_journey_idx` for run send history. |
| `delivery.suppressions` | `apps/worker` (webhooks, gate, erasure), `apps/api` (manual) | Upsert; no PII (keyed hash only). | **Indefinite** (no default expiry); hash-only rows are kept even after erasure so re-import cannot resurrect sends. | PK `(channel, recipient_hash)` serves gate lookup; `suppressions_expiry_idx (expires_at) WHERE expires_at IS NOT NULL` for optional expiry cleanup. |
| `delivery.provider_events` | `apps/api` (webhook receiver), `apps/worker` (processor) | Insert on verified webhook (dedupe on PK), process into ledger/profile/suppression/signals, mark processed. | **30 days**. | PK `(provider, provider_event_id)` = dedupe; `provider_events_message_idx (message_id) WHERE message_id IS NOT NULL` for processing; `provider_events_pending_idx (received_at) WHERE status='pending'` for worker; `provider_events_received_idx` for retention/list. |
| `delivery.destinations` | `apps/api`, `apps/worker` | CRUD; signing secret encrypted under the master key; `config` JSONB for non-secret settings. | Small. | PK `destination_id`; `UNIQUE (destination_id)` for composite FKs; `destinations_status_idx` for listing and fan-out. |
| `delivery.templates` | `apps/api`, `apps/worker` | Versioned CRUD; rendering is read-only. | Small. | PK `template_id`; `UNIQUE (name, version)`; `templates_channel_idx` for listing by channel/status. |
| `delivery.outbound_webhook_events` | `apps/worker`, `apps/api` (test) | Insert per destination on event emission; claim/lease delivery; retry/DLQ; replay inserts a new row with `replay_of`. `fillfactor = 70`, autovacuum 0.05/500. | 30 days for delivered/dead; `cancelled` on erasure. | PK `webhook_event_id`; `UNIQUE (destination_id, dedupe_key)` idempotency; `outbound_webhook_events_claim_idx (due_at, webhook_event_id) WHERE status IN ('pending','failed')`; `outbound_webhook_events_destination_idx` for per-destination history and concurrency checks; `outbound_webhook_events_subject_idx (subject_id)` for erasure; `outbound_webhook_events_lease_idx` for lease rescue. |

### 2.7 `analytics` schema

| Table | Owner | Write pattern | Growth / retention | Indexes and why |
|---|---|---|---|---|
| `analytics.user_daily_features` | `apps/worker` (rollup) | Upsert once per user/day per event batch. | Derived/rebuildable; **90–365 days**; deleted on erasure. | PK `(user_id, day)`; `user_daily_features_day_idx (day)` for daily scans. |
| `analytics.segment_counts_daily` | `apps/worker` | Upsert once per segment/day. | Derived/rebuildable; **90–365 days**. | PK `(segment_id, day)`; `segment_counts_daily_day_idx (day)`. |
| `analytics.export_jobs` | `apps/api`, `apps/worker` | Insert `pending`; worker sets `running` → `completed`/`failed`; file on local disk (ObjectStore local default). | 30 days metadata; files expire per `expires_at` (operator retention). | PK `export_id`; `export_jobs_time_idx` for listing; `export_jobs_pending_idx` for worker claim. |

**`delivery.send_ledger.status` semantics (exact):**

| Status | Meaning | Allowed next states |
|---|---|---|
| `queued` | Ledger row created and delivery job enqueued; not yet claimed. Quiet-hours holds stay `queued` with `scheduled_at` set and `metadata.policy_reason = 'quiet_hours'`. | `sending`, `suppressed`, `failed` |
| `sending` | Claimed by a delivery worker; `SendPolicyGate` passed; provider HTTP call in flight. Committed **before** the provider call with a lease (`lease_id`, `lease_until`). | `accepted`, `failed`, `reconciled` |
| `accepted` | Provider accepted the request (`provider_message_id` recorded). | `delivered`, `bounced`, `failed` |
| `delivered` | Provider confirmed delivery (webhook). | `opened`, `bounced` |
| `opened` | Email opened (webhook). | `clicked` |
| `clicked` | Email link clicked (webhook). | terminal |
| `bounced` | Provider bounce (webhook); adds suppression. | terminal |
| `failed` | Permanent provider error or retries exhausted. | terminal |
| `suppressed` | Blocked by `SendPolicyGate` (suppression/consent/hard cap block); `status_reason` set. | terminal |
| `reconciled` | Ambiguous `sending` outcome resolved by provider query or late webhook; never blind-retried. `status_reason` records the outcome (`reconciled_accepted`, `reconciled_not_sent`, `reconciled_unknown`). | `accepted`, `delivered`, `bounced`, `failed` (only via late provider evidence) |

Transitions are enforced by the application with conditional
`UPDATE ... WHERE message_id = $1 AND status = $expected AND lease_id = $lease`; 0 rows means the
state moved underneath the worker and the result must be discarded (see §7).

---

## 3. Partitioning & retention

### 3.1 `events.events` partitioning

- **Partition key:** `occurred_at` (`PARTITION BY RANGE (occurred_at)`).
- **PK:** `(occurred_at, event_id)`. PostgreSQL requires every unique/PK constraint on a
  partitioned table to include all partition key columns; the keys must not include expressions
  or function calls.
  [Context7 `/websites/postgresql` https://www.postgresql.org/docs/current/ddl-partitioning.html]
- **Partition naming:** `events_pYYYYMMDD`; one daily partition covering
  `[YYYY-MM-DD 00:00:00+00, next day 00:00:00+00)`. Boundary literals are always written with
  an explicit `+00` offset so they do not depend on the session `TimeZone`.
- **Bootstrap (in the DDL):** a `DO` block creates daily partitions for `today - 1` through
  `today + 3` (UTC), so a fresh `openengage migrate` can ingest immediately.
- **Default partition:** `events.events_default` is a safety net for clock skew/edge events and
  must stay empty in steady state.
- **Target partition count:** **≤ 100–300 partitions** total. Default 30-day retention + 4-day
  lookahead gives ≈ 35 partitions; maximum 90-day retention gives ≈ 95 partitions — well below
  the target. (The planner handles "up to a few thousand partitions fairly well" when pruning
  leaves few; 03 §7.1.)
- **Indexes:** created on the partitioned parent and automatically propagated to existing
  partitions and to every new `PARTITION OF` child.
  [Context7 `/websites/postgresql` https://www.postgresql.org/docs/current/sql-createindex.html]
  Exactly 3 B-tree indexes per partition:
  1. `events_..._pkey` — PK `(occurred_at, event_id)`
  2. `events_user_occurred_idx` — `(user_id, occurred_at DESC)`
  3. `events_type_user_occurred_idx` — `(type, user_id, occurred_at DESC)`

### 3.2 Retention policy (exact defaults and mechanisms)

| Data | Default retention | Configurable | Mechanism |
|---|---|---|---|
| Raw events (`events.events`) | **30 days** | **7–90 days** via `OPENENGAGE_RAW_RETENTION_DAYS` (default 30) — deployment-level (single instance; partitioned table cannot be dropped per tenant) | `DROP TABLE` of expired daily partitions (see §3.3; `DETACH CONCURRENTLY` is refused while the DEFAULT partition exists) |
| Event dedupe (`events.ingest_dedupe`) | 24 hours | fixed 24 h dedupe window (P1-1) | `DELETE WHERE expires_at < clock_timestamp()` |
| Segment runs / snapshots | 30 days | app config | `DELETE` by age |
| Journey closed runs / waiters / goals | 90 days | app config | `DELETE` where terminal and older than retention |
| Journey signals | 30 days after processing | app config | `DELETE` where processed and older than retention |
| Jobs | completed 7 days; `dead` (DLQ) 14 days | app config | `DELETE` by `status`/`updated_at` |
| Provider events | 30 days | app config | `DELETE` by `received_at` |
| Event quarantine | 30 days | app config | `DELETE WHERE expires_at < clock_timestamp()` |
| Send ledger | **≥ 1 year** | app config | `DELETE` by age (erasure deletes sooner) |
| Suppressions | **indefinite** | optional `expires_at` | kept hash-only |
| Audit log | **≥ 1 year** (default 365 days) | `OPENENGAGE_AUDIT_RETENTION_DAYS` (minimum 365) | `DELETE` by age |
| Analytics rollups | 90–365 days | app config | `DELETE` by day |
| `usage_counters` | bucket + 10 min grace | fixed | `DELETE WHERE expires_at < clock_timestamp()` |

Why 30 days default: 00-SPEC-INDEX.md §1 and §7, FINAL-ACTION-PLAN D15/D23, 05-MVP-AND-ROADMAP-V2
§1.1 ("30-day default raw retention, 7–90 configurable + purge job with dry-run counts").
At 1K eps this is **1.3–2.6 TB** raw plus backups/WAL (plan 3.8–4.4 TB; ≥4 TB NVMe or a
separate backup target). Per-tenant retention overrides are **OUT_OF_SCOPE_V1** (`MULTI_TENANCY = OUT_OF_SCOPE_V1`); they would require targeted `DELETE`s rather than partition drops.

### 3.3 Partition maintenance algorithm (owned by the app worker)

Run as `delivery.jobs.kind = 'partition.maintenance'` on a schedule (hourly or daily), with an
advisory transaction lock so only one replica runs it.

```sql
-- 1. Serialise maintenance across replicas.
SELECT pg_advisory_xact_lock(hashtextextended('events.events', 0));

-- 2. Ensure partitions exist for [today, today + 3] UTC.
--    (If the DEFAULT partition has rows in that range, move them first: see
--     "Creating a partition when the default partition is non-empty" below.)
CREATE TABLE events.events_p20261229 PARTITION OF events.events
    FOR VALUES FROM ('2026-12-29 00:00:00+00') TO ('2026-12-30 00:00:00+00')
    WITH (fillfactor = 100,
          autovacuum_vacuum_scale_factor = 0.05,
          autovacuum_vacuum_threshold = 1000,
          autovacuum_analyze_scale_factor = 0.05);

-- 3. Optional but recommended: refresh statistics on the partitioned parent.
--    Autovacuum does not run ANALYZE on partitioned tables.
--    [Context7 /websites/postgresql https://www.postgresql.org/docs/current/routine-vacuuming.html]
ANALYZE events.events;
```

**Creating a partition when the default partition is non-empty.** Adding a partition scans the
default partition while holding `ACCESS EXCLUSIVE` on it and fails if a row belongs in the new
range.
[Context7 `/websites/postgresql` https://www.postgresql.org/docs/current/sql-createtable.html]
Safe procedure:

```sql
BEGIN;
SELECT pg_advisory_xact_lock(hashtextextended('events.events', 0));

-- 1. Build the partition as a standalone table with the same shape (indexes created by parent attach).
CREATE TABLE events.events_p20261229
    (LIKE events.events INCLUDING DEFAULTS INCLUDING CONSTRAINTS)
    WITH (fillfactor = 100,
          autovacuum_vacuum_scale_factor = 0.05,
          autovacuum_vacuum_threshold = 1000,
          autovacuum_analyze_scale_factor = 0.05);

-- 2. Move rows out of the default partition into it.
WITH moved AS (
    DELETE FROM events.events_default
    WHERE occurred_at >= '2026-12-29 00:00:00+00'
      AND occurred_at <  '2026-12-30 00:00:00+00'
    RETURNING *
)
INSERT INTO events.events_p20261229
    (occurred_at, event_id, user_id, type, received_at, properties,
     message_id, anonymous_id, source)
SELECT occurred_at, event_id, user_id, type, received_at, properties,
       message_id, anonymous_id, source
FROM moved;

-- 3. Attach; indexes on the parent are created/attached automatically.
ALTER TABLE events.events ATTACH PARTITION events.events_p20261229
    FOR VALUES FROM ('2026-12-29 00:00:00+00') TO ('2026-12-30 00:00:00+00');
COMMIT;
```

**Dropping expired partitions (retention).** `DROP TABLE` on a partition requires
`ACCESS EXCLUSIVE` on the parent. `ALTER TABLE ... DETACH PARTITION ... CONCURRENTLY` reduces
that to `SHARE UPDATE EXCLUSIVE`, **but PostgreSQL refuses it while a DEFAULT partition
exists** (`cannot detach partitions concurrently when a default partition exists`). Because
v0.1 keeps `events_default` as a safety net, the v0.1 worker uses `DROP TABLE` on the expired
partition with a short `lock_timeout` (5 s) and retry, which is a brief metadata lock.
[Context7 `/websites/postgresql` https://www.postgresql.org/docs/current/ddl-partitioning.html]

```sql
-- Dry-run: list partitions older than the retention cutoff with exact row counts and sizes
-- (never drops anything).
WITH cutoff AS (
    SELECT (((now() AT TIME ZONE 'UTC')::date - $1)::timestamp AT TIME ZONE 'UTC') AS ts
    -- $1 = raw retention days (default 30, allowed 7..90)
)
SELECT c.relname AS partition_name,
       pg_get_expr(c.relpartbound, c.oid) AS bounds,
       (xpath('/row/n/text()', query_to_xml(
            format('SELECT count(*) AS n FROM %I.%I', n.nspname, c.relname), true, false, '')))[1]::text::bigint AS exact_rows,
       pg_total_relation_size(c.oid) AS total_bytes
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
JOIN pg_inherits i ON i.inhrelid = c.oid
CROSS JOIN cutoff
WHERE i.inhparent = 'events.events'::regclass
  AND c.relname ~ '^events_p[0-9]{8}$'
  AND to_date(substring(c.relname from 9), 'YYYYMMDD') < (cutoff.ts AT TIME ZONE 'UTC')::date
ORDER BY c.relname;

-- Actual drop (one partition per transaction; run in the maintenance worker).
-- NOTE: DETACH PARTITION CONCURRENTLY is not allowed while events_default exists
-- ("cannot detach partitions concurrently when a default partition exists"), so use
-- DROP TABLE with a short lock_timeout and retry on lock_not_available.
SET LOCAL lock_timeout = '5s';
DROP TABLE events.events_p20261128;
```

Notes:
- Dry-run counts use an exact `count(*)` per candidate partition (bounded by the retention
  window); sizes come from `pg_total_relation_size`. The API
  `POST /v1/privacy/retention/purge` exposes a `dry_run` flag and returns these counts without
  deleting (contract shape owned by 01-api-contracts.md; illustrative response below).
- `events_default` is not matched by the `events_p[0-9]{8}` regex and is not touched by
  partition drops. The worker monitors its row count; if rows are in a range for which a daily
  partition is about to be created, it drains them first (procedure above). Rows older than the
  retention cutoff that sit in the default partition are deleted by the retention job after a
  dry-run count:
  ```sql
  -- Dry-run
  SELECT count(*) FROM events.events_default
  WHERE occurred_at < (((now() AT TIME ZONE 'UTC')::date - $1)::timestamp AT TIME ZONE 'UTC');
  -- Execute (batched)
  DELETE FROM events.events_default
  WHERE occurred_at < (((now() AT TIME ZONE 'UTC')::date - $1)::timestamp AT TIME ZONE 'UTC');
  ```
- Do not create indexes ad hoc on partitions. If a one-off index is truly needed, create it on
  the parent so future partitions inherit it, or create it explicitly on every existing
  partition and remember new partitions will not inherit a per-partition-only index. Example
  (optional BRIN, not part of v0.1):
  ```sql
  CREATE INDEX events_p20261228_occurred_brin ON events.events_p20261228
      USING brin (occurred_at) WITH (pages_per_range = 32);
  ```
- Index creation on one partition (for backfill/repair only):
  ```sql
  CREATE INDEX CONCURRENTLY events_p20261228_type_user_idx
      ON events.events_p20261228 (type, user_id, occurred_at DESC);
  ```
- Useful monitoring query:
  ```sql
  SELECT c.relname,
         pg_get_expr(c.relpartbound, c.oid) AS bounds,
         c.reltuples::bigint AS est_rows,
         pg_total_relation_size(c.oid) AS total_bytes
  FROM pg_class c
  JOIN pg_inherits i ON i.inhrelid = c.oid
  WHERE i.inhparent = 'events.events'::regclass
  ORDER BY c.relname;
  ```

Illustrative dry-run response (the authoritative JSON envelope is in 01-api-contracts.md):

```json
{
  "dry_run": true,
  "raw_retention_days": 30,
  "cutoff": "2026-11-28T00:00:00Z",
  "events": {
    "partitions_to_drop": ["events_p20261127"],
    "rows": 86400000,
    "bytes": 62400000000
  },
  "ingest_dedupe": { "rows": 0 },
  "segment_runs": { "rows": 12 },
  "journey_runs": { "rows": 3 },
  "journey_waiters": { "rows": 3 },
  "journey_signals": { "rows": 18 },
  "jobs": { "rows": 120 },
  "provider_events": { "rows": 44 },
  "event_quarantine": { "rows": 0 },
  "user_daily_features": { "rows": 1024 },
  "export_jobs": { "rows": 0 },
  "deleted": false
}
```

---

## 4. Index plan

### 4.1 Global rules

- There is no tenant column (single-tenant v0.1). Worker-queue claim indexes lead with
  `due_at` or `received_at` and are labelled `global claim index` in the SQL:
  `segment_dirty_users_claim_idx`, `journey_waiters_timer_due_idx`,
  `journey_waiters_event_timeout_idx`, `journey_signals_claim_idx`, `jobs_claim_idx`,
  `outbound_webhook_events_claim_idx`, plus `send_ledger_queued_due_idx` and
  `jobs_processing_lease_idx` / `journey_waiters_lease_idx` / `journey_signals_lease_idx` /
  `journey_runs_lease_idx` / `send_ledger_sending_lease_idx` /
  `outbound_webhook_events_lease_idx` / `jobs_cleanup_idx` /
  `segment_dirty_users_lease_idx` / `key_destruction_ledger_pending_replay_idx` /
  `idempotency_keys_expiry_idx` which are sweeper/cleanup indexes.
- Partial indexes mirror the exact `WHERE` predicate of the hot query.
  [Context7 `/websites/postgresql` https://www.postgresql.org/docs/current/indexes-partial.html]

### 4.2 `events.events` index budget (HARD WARNING)

**Do not add more than 3 B-tree indexes to `events.events`.** The 1.3–2.6 TB / 30 d storage
estimate assumes 0.5–1 KB per event including three B-tree indexes (04 D1 / 06 §4.2).
The 3 indexes are:

1. PK index per partition on `(occurred_at, event_id)` — created by
   `PRIMARY KEY (occurred_at, event_id)`.
2. `events_user_occurred_idx` on `(user_id, occurred_at DESC)` —
   serves `GET /v1/profiles/{user_id}/events` (`WHERE user_id = $2 AND
   occurred_at >= $3 ORDER BY occurred_at DESC LIMIT …`), DSAR export, and erasure deletes.
3. `events_type_user_occurred_idx` on
   `(type, user_id, occurred_at DESC)` — serves event-wait matching
   (`WHERE type = $2 AND user_id = $3 AND occurred_at >= $4`), exit-while-wait,
   and rolling-window `count(*) FILTER` evaluation for one dirty user.

A GIN index on `properties` is **not** created by default (it bloats storage and the envelope
assumes no GIN; see 04 §6 item 3). A BRIN index on `occurred_at` is redundant with daily range
partitioning and is only a commented-out optional example in the SQL.

### 4.3 Table storage / autovacuum parameters

Exact statements in the SQL:

| Table | Parameters | Why |
|---|---|---|
| `identity.profiles` | `fillfactor = 80`, `autovacuum_vacuum_scale_factor = 0.05`, `autovacuum_vacuum_threshold = 1000`, `autovacuum_analyze_scale_factor = 0.05` | Profiles are updated frequently (attributes, `last_seen_at`, merge state). fillfactor 80 (within the 80–90 target) reserves space for HOT updates; the default autovacuum scale factor 0.2 would dead-tuple 20% of the table before vacuuming. Note: `ALTER TABLE ... SET (fillfactor)` affects new pages; the table is created with fillfactor 80, so no rewrite is needed. [Context7 `/websites/postgresql` https://www.postgresql.org/docs/current/sql-altertable.html] |
| `identity.pii_vault` | `fillfactor = 80` | Updates on PII change; HOT updates. |
| `delivery.jobs` | `fillfactor = 70`, `autovacuum_vacuum_scale_factor = 0.02`, `autovacuum_vacuum_threshold = 500`, `autovacuum_analyze_scale_factor = 0.05` | Highest-churn queue table; dead-tuple buildup is the #1 documented failure mode (03 §5). |
| `delivery.send_ledger` | `fillfactor = 80`, `autovacuum_vacuum_scale_factor = 0.05`, `autovacuum_vacuum_threshold = 500` | Frequent status transitions. |
| `delivery.outbound_webhook_events` | `fillfactor = 70`, `autovacuum_vacuum_scale_factor = 0.05`, `autovacuum_vacuum_threshold = 500` | Queue-like updates. |
| `journeys.journey_waiters` | `fillfactor = 70`, `autovacuum_vacuum_scale_factor = 0.05`, `autovacuum_vacuum_threshold = 500` | High churn: insert → claim → fire/cancel → delete. |
| `journeys.journey_runs` | `fillfactor = 80` | Status/node updates per transition. |
| `journeys.journey_signals` | `fillfactor = 70`, `autovacuum_vacuum_scale_factor = 0.05`, `autovacuum_vacuum_threshold = 500` | Queue churn. |
| `segments.segment_dirty_users` | `fillfactor = 70`, `autovacuum_vacuum_scale_factor = 0.05`, `autovacuum_vacuum_threshold = 500` | Queue churn. |

Storage parameters cannot be set on partitioned tables; they are set per leaf partition (e.g.,
`events_pYYYYMMDD` gets `fillfactor = 100` because partitions are append-only and dropped
whole). [Context7 `/websites/postgresql` https://www.postgresql.org/docs/current/sql-createtable.html]

### 4.4 Complete index list

Every explicit index created by the SQL (89 index statements: 78 `CREATE INDEX` + 11 `CREATE UNIQUE INDEX`). Inline `PRIMARY KEY` / `UNIQUE` constraints
are listed after the table.

**app**

| Index | Table | Purpose / query served |
|---|---|---|
| `roles_user_idx` | `app.roles` | Role lookup for an admin user (`WHERE user_id = $1`). |
| `api_keys_status_idx` | `app.api_keys` | List/revoke keys by status; auth console. |
| `idempotency_keys_expiry_idx` | `app.idempotency_keys` | Cleanup: `DELETE WHERE expires_at < clock_timestamp()`. |
| `import_jobs_idempotency_uidx` | `app.import_jobs` | Unique: `(idempotency_key) WHERE idempotency_key IS NOT NULL`; `Idempotency-Key` dedupe for `POST /v1/imports`. |
| `import_jobs_created_idx` | `app.import_jobs` | `GET /v1/imports` newest-first pagination. |
| `import_jobs_active_idx` | `app.import_jobs` | Active job count (concurrency cap): `WHERE state IN ('pending','running')`. |
| `import_errors_import_idx` | `app.import_errors` | `GET /v1/imports/{import_id}/errors` pagination. |
| `audit_log_time_idx` | `app.audit_log` | `GET /v1/audit-log` newest-first pagination. |
| `audit_log_event_idx` | `app.audit_log` | Filter audit log by `event_type`. |
| `audit_log_subject_idx` | `app.audit_log` | Per-subject audit history (e.g., one profile/merge/erasure). |
| `usage_counters_expiry_idx` | `app.usage_counters` | Cleanup: `DELETE WHERE expires_at < clock_timestamp()`. |
| `usage_counters_user_idx` | `app.usage_counters` | Erasure: delete per-user cap counters. |

**identity**

| Index | Table | Purpose / query served |
|---|---|---|
| `profiles_email_hash_idx` | `identity.profiles` | Profile lookup / merge conflict detection by email hash (non-unique; shared emails are quarantined, not merged). |
| `profiles_phone_hash_idx` | `identity.profiles` | Profile lookup / merge conflict detection by phone hash. |
| `profiles_merged_into_idx` | `identity.profiles` | Resolve merge group (`WHERE merged_into=$2`) and unmerge restoration. |
| `profiles_status_idx` | `identity.profiles` | List active/merged/erased profiles, last-seen order, absence sweeps. |
| `identifiers_user_idx` | `identity.identifiers` | All identifiers of a profile (profile read, DSAR, erasure cascade verification). |
| `identifiers_anonymous_expiry_idx` | `identity.identifiers` | Anonymous-id 30-day expiry sweep: `WHERE identifier_type='anonymous_id' AND expires_at < clock_timestamp()`. |
| `merge_log_source_idx` | `identity.merge_log` | Merges where the user was the source (unmerge eligibility, provenance). |
| `merge_log_target_idx` | `identity.merge_log` | Merges into a canonical user (merge group, provenance). |
| `merge_log_open_quarantine_idx` | `identity.merge_log` | Open identifier conflicts (`action='quarantine' AND status='open'`). |
| `merge_log_time_idx` | `identity.merge_log` | Admin/audit listing newest first. |
| `consents_latest_idx` | `identity.consents` | Latest-consent projection per (user, channel, purpose) in `SendPolicyGate` / `ActivationPolicyGate`; `GET /consents`. |
| `consents_user_idx` | `identity.consents` | Consent history per user (DSAR/erasure). |
| `deletion_requests_one_open_per_user_uidx` | `identity.deletion_requests` | Partial unique: at most one `pending`/`in_progress` erasure per user. |
| `deletion_requests_time_idx` | `identity.deletion_requests` | `GET /v1/privacy/erasure` list. |
| `deletion_requests_open_idx` | `identity.deletion_requests` | Saga worker pickup of pending/in-progress requests. |
| `deletion_request_steps_pending_idx` | `identity.deletion_request_steps` | Saga worker pickup of pending/in-progress steps. |
| `pii_vault_destroyed_idx` | `identity.pii_vault` | Audit/list destroyed vault rows. |
| `pii_vault_destruction_request_idx` | `identity.pii_vault` | Find vault rows destroyed by a request (canary/audit). |
| `key_destruction_ledger_user_idx` | `identity.key_destruction_ledger` | Audit / restore replay by user. |
| `key_destruction_ledger_pending_replay_idx` | `identity.key_destruction_ledger` | Restore procedure: ledger rows not yet applied (`applied_at IS NULL`). |

**events**

| Index | Table | Purpose / query served |
|---|---|---|
| `events_user_occurred_idx` | `events.events` (all partitions) | Profile event timeline `GET /v1/profiles/{user_id}/events`; DSAR; erasure deletes. |
| `events_type_user_occurred_idx` | `events.events` (all partitions) | Event-wait matching `(event_type, user_id)`; exit-while-wait; rolling-window `count(*) FILTER` per dirty user. |
| `ingest_dedupe_message_uidx` | `events.ingest_dedupe` | Unique partial: repeated non-UUID `messageId` dedupe. |
| `ingest_dedupe_expiry_idx` | `events.ingest_dedupe` | 24 h dedupe cleanup. |
| `event_schemas_one_active_per_type_uidx` | `events.event_schemas` | One active schema per event_type. |
| `event_quarantine_time_idx` | `events.event_quarantine` | Inspect quarantined records. |
| `event_quarantine_expiry_idx` | `events.event_quarantine` | 30-day quarantine cleanup. |

**segments**

| Index | Table | Purpose / query served |
|---|---|---|
| `segment_defs_name_uidx` | `segments.segment_defs` | Unique name among non-deleted segments. |
| `segment_defs_status_idx` | `segments.segment_defs` | List active/archived segments. |
| `segment_membership_user_idx` | `segments.segment_membership` | Which segments is a user in (segment-entry journey triggers, profile view, erasure). |
| `segment_membership_segment_matched_idx` | `segments.segment_membership` | Member list pagination and CSV export ordered by `matched_at`. |
| `segment_dirty_users_claim_idx` | `segments.segment_dirty_users` | Global claim: `WHERE lease_id IS NULL AND due_at <= clock_timestamp() ORDER BY due_at`. |
| `segment_dirty_users_lease_idx` | `segments.segment_dirty_users` | Expired-lease rescue (`lease_until < clock_timestamp()`). |
| `segment_runs_segment_time_idx` | `segments.segment_runs` | Freshness/runs history for a segment. |
| `segment_runs_running_idx` | `segments.segment_runs` | Detect stuck `running` runs. |
| `segment_snapshots_segment_time_idx` | `segments.segment_snapshots` | Snapshot history for a segment. |

**journeys**

| Index | Table | Purpose / query served |
|---|---|---|
| `journey_defs_name_uidx` | `journeys.journey_defs` | Unique name among non-archived journeys. |
| `journey_defs_status_idx` | `journeys.journey_defs` | List journeys by status. |
| `journey_revisions_one_active_uidx` | `journeys.journey_revisions` | Exactly one active revision per journey. |
| `journey_revisions_status_idx` | `journeys.journey_revisions` | List revisions by status. |
| `journey_runs_one_active_per_user_uidx` | `journeys.journey_runs` | Partial unique: one active run per (journey, user). |
| `journey_runs_journey_status_idx` | `journeys.journey_runs` | `GET /v1/journeys/{journey_id}/runs` filtered by status, newest first. |
| `journey_runs_user_idx` | `journeys.journey_runs` | Runs per user (profile, DSAR, erasure). |
| `journey_runs_lease_idx` | `journeys.journey_runs` | Expired run lease rescue. |
| `journey_waiters_timer_due_idx` | `journeys.journey_waiters` | Timer claim: `WHERE status='waiting' AND wait_type='duration' AND due_at <= clock_timestamp() ORDER BY due_at`. |
| `journey_waiters_event_wait_idx` | `journeys.journey_waiters` | Event matcher: `WHERE event_type=$2 AND user_id=$3 AND status='waiting' AND wait_type='event'`. |
| `journey_waiters_event_timeout_idx` | `journeys.journey_waiters` | Event-wait timeout claim (`due_at <= clock_timestamp()`). |
| `journey_waiters_lease_idx` | `journeys.journey_waiters` | Expired waiter lease rescue (`lease_until < clock_timestamp()`). |
| `journey_signals_claim_idx` | `journeys.journey_signals` | Global claim: `WHERE status='pending' ORDER BY received_at, signal_id`. |
| `journey_signals_user_idx` | `journeys.journey_signals` | Signals per user (erasure/debug). |
| `journey_signals_lease_idx` | `journeys.journey_signals` | Expired signal lease rescue. |
| `journey_goals_journey_time_idx` | `journeys.journey_goals` | Per-journey goal/conversion reporting. |

**delivery**

| Index | Table | Purpose / query served |
|---|---|---|
| `jobs_dedupe_uidx` | `delivery.jobs` | Idempotent enqueue: unique `(kind, dedupe_key)` where `dedupe_key` is not null. |
| `jobs_claim_idx` | `delivery.jobs` | Global claim: `WHERE status IN ('pending','failed') AND due_at <= clock_timestamp() ORDER BY due_at, job_id FOR UPDATE SKIP LOCKED`. |
| `jobs_processing_lease_idx` | `delivery.jobs` | Expired `processing` lease rescue. |
| `jobs_cleanup_idx` | `delivery.jobs` | Delete `completed` > 7 d and `dead` > 14 d. |
| `send_ledger_journey_node_uidx` | `delivery.send_ledger` | Partial unique: one ledger row per journey send node per run/version. |
| `send_ledger_provider_message_uidx` | `delivery.send_ledger` | Webhook → ledger lookup by provider message id; uniqueness. |
| `send_ledger_status_idx` | `delivery.send_ledger` | Send log `GET /v1/messages` by status, newest first. |
| `send_ledger_user_idx` | `delivery.send_ledger` | Sends per user (DSAR/erasure/profile). |
| `send_ledger_queued_due_idx` | `delivery.send_ledger` | Quiet-hours/held sends due for re-check (`status='queued' AND scheduled_at <= clock_timestamp()`). |
| `send_ledger_sending_lease_idx` | `delivery.send_ledger` | Ambiguous `sending` reconciler: `WHERE status='sending' AND lease_until < clock_timestamp()`. |
| `send_ledger_journey_idx` | `delivery.send_ledger` | Send history for a journey run. |
| `suppressions_expiry_idx` | `delivery.suppressions` | Optional expiry cleanup. |
| `provider_events_message_idx` | `delivery.provider_events` | Process a provider event against its ledger row. |
| `provider_events_pending_idx` | `delivery.provider_events` | Worker claim of `pending` provider events. |
| `provider_events_received_idx` | `delivery.provider_events` | 30-day cleanup and listing. |
| `outbound_webhook_events_claim_idx` | `delivery.outbound_webhook_events` | Global claim of due webhook events (`status IN ('pending','failed')`). |
| `outbound_webhook_events_destination_idx` | `delivery.outbound_webhook_events` | Per-destination history and concurrency checks. |
| `outbound_webhook_events_subject_idx` | `delivery.outbound_webhook_events` | Erasure: delete/cancel events for a subject. |
| `outbound_webhook_events_lease_idx` | `delivery.outbound_webhook_events` | Expired `delivering` lease rescue. |
| `destinations_status_idx` | `delivery.destinations` | List active destinations; fan-out on event emission. |
| `templates_channel_idx` | `delivery.templates` | List templates by channel/status. |

**analytics**

| Index | Table | Purpose / query served |
|---|---|---|
| `user_daily_features_day_idx` | `analytics.user_daily_features` | Daily rollup reads by day. |
| `segment_counts_daily_day_idx` | `analytics.segment_counts_daily` | Daily segment size reads by day. |
| `export_jobs_time_idx` | `analytics.export_jobs` | List exports. |
| `export_jobs_pending_idx` | `analytics.export_jobs` | Worker claim of pending/running exports. |

**Inline PK / UNIQUE constraints (not in the list above):**

- `app.users` PK `user_id`; `UNIQUE (email)`.
- `app.roles` PK `(user_id)`.
- `app.api_keys` PK `api_key_id`; `UNIQUE (key_hash)`.
- `app.audit_log` PK `(seq)`; `UNIQUE (entry_id)`.
- `app.usage_counters` PK `(counter_key, bucket_kind, bucket_start, shard)`.
- `app.limits` PK `(limit_key)`; `app.settings` PK `(key)`.
- `app.idempotency_keys` PK `(key)`.
- `identity.profiles` PK `(user_id)`.
- `identity.identifiers` PK `(identifier_type, value)`.
- `identity.merge_log` PK `merge_id`.
- `identity.consents` PK `consent_id`.
- `identity.pii_vault` PK `(user_id)`; `UNIQUE (key_id)`.
- `identity.deletion_requests` PK `request_id`; `identity.deletion_request_steps` PK `(request_id, step_name)`.
- `identity.key_destruction_ledger` PK `destruction_id`; `UNIQUE (key_id)`.
- `events.events` PK `(occurred_at, event_id)` (per partition); `events.ingest_dedupe` PK `(event_id)`; `events.event_schemas` PK `(event_type, version)`; `events.event_quarantine` PK `quarantine_id`.
- `segments.segment_defs` PK `segment_id`; `segment_membership` PK `(segment_id, user_id)`; `segment_dirty_users` PK `(user_id)`; `segment_runs` PK `run_id`; `segment_snapshots` PK `snapshot_id`.
- `journeys.journey_defs` PK `journey_id`; `journey_revisions` PK `(journey_id, version)`; `journey_runs` PK `run_id`; `journey_waiters` PK `(run_id, node_id)`; `journey_signals` PK `signal_id`, `UNIQUE (dedupe_key)`; `journey_goals` PK `goal_id`, `UNIQUE (run_id, goal_key)`.
- `delivery.jobs` PK `job_id`; `send_ledger` PK `message_id`, `UNIQUE (idempotency_key)`; `suppressions` PK `(channel, recipient_hash)`; `provider_events` PK `(provider, provider_event_id)`; `destinations` PK `destination_id`; `templates` PK `template_id`, `UNIQUE (name, version)`; `outbound_webhook_events` PK `webhook_event_id`, `UNIQUE (destination_id, dedupe_key)`.
- `analytics.user_daily_features` PK `(user_id, day)`; `segment_counts_daily` PK `(segment_id, day)`; `export_jobs` PK `export_id`.

---

## 5. Identity merge rules

### 5.1 Normalization and hashing (no raw identifiers stored)

| Identifier type | Normalization | Stored where | Stored form |
|---|---|---|---|
| `email` | trim, lowercase, collapse surrounding whitespace; max 320 chars; must contain `@` | `identity.identifiers.value` (identifier_type='email'), `identity.profiles.email_hash`, raw only in `identity.pii_vault.ciphertext` | 64-char hex of `HMAC-SHA-256(PII_HASH_KEY::text || '|' || 'email' || '|' || normalized_email)`; profile bytea = raw 32-byte digest |
| `phone` | strip spaces/`-`/`()`/`.`; must match E.164 `^\+[1-9][0-9]{7,14}$` | same with `identifier_type='phone'`, `profiles.phone_hash` | same formula with `'phone'` and E.164 value |
| `anonymous_id` | opaque string, trimmed, max 255 | `identity.identifiers` only | raw opaque value; `expires_at` set |
| `external_id` | opaque customer user id (Segment `userId`), max 255 | `identity.identifiers` only | raw opaque value |
| `device_id` | opaque device id, max 255 | `identity.identifiers` only | raw opaque value |

`PII_HASH_KEY` comes from the environment (never the database). A single-instance keyed HMAC
prevents equality joins across deployments at rest. Raw email/phone exist only encrypted in
`identity.pii_vault.ciphertext` (AES-256-GCM with a per-user DEK).

**PII hash key rotation (final scheme):** `PII_HASH_KEY` is a single 32-byte env secret in v0.1
(base64url or hex), never stored in the DB. There is no key ring/version column on
`identity.identifiers` or `identity.profiles`; rotating `PII_HASH_KEY` would invalidate every
stored email/phone hash and is `OUT_OF_SCOPE_V1` (would require rehashing every identifier from
the vault). `04-security-and-reliability.md` carries the same rule.

### 5.2 Identifier uniqueness and `value_limit`

- **Default `value_limit = 1`.** Stored as `app.limits.limit_key = 'identity.identifier_value_limit'`
  (authoritative numeric registry) and mirrored as `app.settings.key = 'identity.value_limit'`
  for API visibility. v0.1 only supports 1; setting a value > 1 is rejected at config
  validation (multi-owner identifiers are `OUT_OF_SCOPE_V1`).
- **Enforcement:** `PRIMARY KEY (identifier_type, value)` on
  `identity.identifiers`. One identifier value maps to exactly one profile.
- A second profile claiming an identifier value that already belongs to another profile is a
  **conflict**: do not merge, do not move the identifier. Write a quarantine row:
  ```sql
  INSERT INTO identity.merge_log
      (action, status, source_user_id, target_user_id, trigger_type,
       identifier_type, identifier_value, provenance)
  VALUES
      ($1, 'quarantine', 'open', $2, $3, $4, $5, $6,
       jsonb_build_object('reason', 'identifier_conflict'));
  ```
  where `$2` = claiming profile, `$3` = existing owner, `$4` in
  (`identify`,`alias`,`merge_api`), `$5`/`$6` = conflicting identifier (hashed for email/phone).
  The API returns the conflict per 01-api-contracts.md (409 on explicit merge endpoints;
  per-record error on ingest) and never auto-merges.
- The quarantine queue is `SELECT * FROM identity.merge_log WHERE
  action = 'quarantine' AND status = 'open' ORDER BY created_at DESC;`. Resolution is an
  explicit `POST /v1/profiles/merge` (status → `resolved`) or dismissal (status → `dismissed`).

### 5.3 Blocked placeholder values

- Config: `app.settings.key = 'identity.blocked_values'` (JSON array of strings). Workspace
  defaults (seeded by `openengage migrate`):
  `["", "unknown", "null", "n/a", "anonymous", "test@test.com", "test@example.com", "example@example.com"]`.
- Checked **after normalization and before hashing** for every identifier type; matching is exact,
  case-insensitive after normalization. A blocked value is rejected with HTTP 422 Problem Details
  code `identifier_blocked` (the exact error envelope is owned by 01-api-contracts.md) and is
  never inserted into `identity.identifiers` or the vault.

### 5.4 `anonymous_id` 30-day association

- On every incoming `anonymous_id`, the app upserts `identity.identifiers` with
  `expires_at = clock_timestamp() + make_interval(days => $anonymous_days)` where
  `$anonymous_days` comes from `app.settings key 'identity.anonymous_days'` (default 30).
  Every use refreshes `last_seen_at` and `expires_at`.
- Worker sweep (hourly):
  ```sql
  WITH expired AS (
      DELETE FROM identity.identifiers
      WHERE identifier_type = 'anonymous_id'
        AND expires_at IS NOT NULL
        AND expires_at < clock_timestamp()
      RETURNING user_id, value
  )
  INSERT INTO segments.segment_dirty_users (user_id, reason)
  SELECT DISTINCT user_id, 'absence_sweep' FROM expired
  ON CONFLICT (user_id)
  DO UPDATE SET reason = 'absence_sweep', due_at = LEAST(segments.segment_dirty_users.due_at, now());
  ```
- After expiry, a new event with the same `anonymous_id` creates a new anonymous profile unless the
  payload also carries a known identifier (then it is linked subject to the merge rules).

### 5.5 Merge dry-run

`POST /v1/profiles/merge` with `dry_run: true` runs the same resolution logic in a `READ ONLY`
transaction, writes nothing, and returns the plan (illustrative shape; authoritative envelope in
01-api-contracts.md):

Request:
```json
{
  "source_user_id": "usr_019535d9-8a10-7000-8000-000000000001",
  "target_user_id": "usr_019535d9-8a11-7000-8000-000000000002",
  "dry_run": true
}
```

Response:
```json
{
  "dry_run": true,
  "would_merge": true,
  "source_user_id": "usr_019535d9-8a10-7000-8000-000000000001",
  "target_user_id": "usr_019535d9-8a11-7000-8000-000000000002",
  "identifiers_to_move": [
    { "type": "email", "value_preview": "sha256:<64-hex>" },
    { "type": "anonymous_id", "value": "anon_7f3c" }
  ],
  "attributes": {
    "copied": ["country"],
    "target_wins_conflicts": ["plan"],
    "source_only": ["signup_source"]
  },
  "conflicts": [],
  "events_visible_after_merge": 42
}
```
(`value_preview` is never raw PII; exact response field names are owned by
01-api-contracts.md.)

### 5.6 Deterministic merge semantics

**When a merge happens.** An `identify` (or `alias`, or `POST /v1/profiles/merge`) resolves all
identifiers in the request to profiles. If they resolve to more than one profile, the profiles
are deterministically merged into one target in a single transaction:

1. **Target selection (deterministic):** choose the profile owning the highest-priority
   identifier present in the request, priority
   `external_id` > `email` > `phone` > `anonymous_id` > `device_id`.
   Tie-break: oldest `identity.profiles.created_at`, then lexicographically smallest
   `user_id`.
2. **Preconditions:** neither source nor target is erased (`status <> 'erased'` and
   `erased_at IS NULL`); `source_user_id <> target_user_id`. If either is erased, the merge is
   refused (merging into/from an erased profile would resurrect data). No shared-identifier
   conflict may exist for the pair.
3. **Lock ordering:** `SELECT ... FROM identity.profiles WHERE user_id =
   ANY($2) ORDER BY user_id FOR UPDATE` to prevent deadlocks.
4. **Record provenance:** insert `identity.merge_log` with `action='merge'`, `status='applied'`,
   `source_user_id`, `target_user_id`, `trigger_type`, `identifier_type`/`identifier_value`
   (the triggering identifier, hashed for email/phone), and snapshots
   `source_before`/`target_before`/`source_after`/`target_after` (no raw PII):
   ```json
   {
     "source_before": {
       "user_id": "usr_...0001", "status": "active", "pii_ref": "0195...",
       "email_hash": "<64-hex>", "phone_hash": null, "attributes": {"plan": "free"},
       "created_at": "2026-12-28T09:00:00Z"
     },
     "target_before": {
       "user_id": "usr_...0002", "status": "active", "pii_ref": "0195...",
       "email_hash": "<64-hex>", "phone_hash": null, "attributes": {"plan": "pro"},
       "created_at": "2026-12-01T12:00:00Z"
     },
     "provenance": {
       "moved_identifiers": [
         {"type": "email", "value": "64-hex"},
         {"type": "anonymous_id", "value": "anon_7f3c"}
       ],
       "copied_attributes": ["signup_source"],
       "attribute_conflicts": ["plan"]
     }
   }
   ```
5. **Move identifiers** (no history loss; unique PK guarantees ownership):
   ```sql
   UPDATE identity.identifiers
   SET user_id = $target_user_id, updated_at = clock_timestamp()
   WHERE AND user_id = $source_user_id;
   ```
6. **Merge attributes:** target values win on conflicts; source-only attributes are copied;
   `attributes` merged result is written to target. `email_hash`/`phone_hash` are filled on the
   target only where NULL (target wins).
7. **PII vault:** vault rows are NOT moved or re-encrypted. Each profile keeps its own
   `identity.pii_vault` row; the canonical profile's PII is read as target fields overlaid on
   source fields across the merge group. This keeps unmerge lossless and avoids putting PII in
   `merge_log`.
8. **Events, consents, ledger:** unchanged. Events keep the `user_id` they were ingested with;
   reads for a canonical user resolve the merge group (recursive CTE below) and query
   `history.user_id = ANY(group)`. Consents keep their original `user_id`; effective consent for
   the group is the latest event per `(channel, purpose)` across the group. `send_ledger` rows
   keep their original `user_id`.
9. **Mark source:** `UPDATE identity.profiles SET status='merged', merged_into=$target,
   updated_at=clock_timestamp() WHERE user_id=$2;`
10. **Side effects:** mark target dirty for segment evaluation; write `app.audit_log` event
    `profile.merged`; update target `last_seen_at`.

**Merge-group resolution for reads:**
```sql
WITH RECURSIVE grp AS (
    SELECT p.user_id
    FROM identity.profiles p
    WHERE p.user_id = $2
    UNION
    SELECT p.user_id
    FROM identity.profiles p
    JOIN grp ON p.merged_into = grp.user_id
    WHERE p.status = 'merged'
)
SELECT user_id FROM grp;
```

**Profile timeline example:**
```sql
SELECT occurred_at, event_id, type, properties
FROM events.events
WHERE   AND user_id = ANY($2::text[])   -- IDs from the recursive merge group query above
  AND occurred_at >= $3
ORDER BY occurred_at DESC
LIMIT 100;
```

### 5.7 Unmerge (scoped down; hard constraints)

Unmerge is **rare-path insurance**, not a general undo. It only splits the **most recent
deterministic merge** for a profile, within **30 days**, and **refuses if either profile is
erased**. It never reverses sends or audience uploads (04 C4/D24).

Allowed only when ALL of the following hold:

1. The original row has `action='merge'` and `status='applied'`.
2. `clock_timestamp() - created_at <= interval '30 days'`.
3. It is the most recent `merge` affecting the merge group (no later merge where
   `source_user_id` or `target_user_id` is in the group, and no later `unmerge` already
   reverted it).
4. Neither the source nor the target profile is `erased` (`erased_at IS NULL`).
5. The group is not referenced by a newer active merge row.

Otherwise return HTTP 409 Problem Details (exact envelope in 01-api-contracts.md):

```json
{
  "type": "https://openengage.dev/problems/unmerge-not-allowed",
  "title": "Unmerge not allowed",
  "status": 409,
  "detail": "The merge is older than 30 days or is no longer the most recent deterministic merge for this profile.",
  "instance": "/v1/profiles/merges/019535d9-3df7-79fb-b466-fa907fa17f9e/unmerge",
  "code": "unmerge_not_allowed",
  "request_id": "req_019535d9-aaaa-7000-8000-000000000000",
  "errors": []
}
```

Procedure (one transaction):

1. Lock both profiles `FOR UPDATE` in `user_id` order.
2. Re-check conditions 1–4.
3. Move back only the identifiers recorded in the original `merge_log.provenance.moved_identifiers`
   that still point to the target:
   ```sql
   UPDATE identity.identifiers i
   SET user_id = $source_user_id, updated_at = clock_timestamp()
   FROM jsonb_array_elements($moved_identifiers) AS m
   WHERE AND i.user_id = $target_user_id
     AND i.identifier_type = m->>'type'
     AND i.value = m->>'value';
   ```
4. Restore source profile from `source_before` (`status='active'`, `merged_into=NULL`,
   attributes snapshot, email_hash/phone_hash, pii_ref) and target profile from `target_before`
   (attributes snapshot; only overwrite keys whose current value still equals the merged value,
   so later edits to the target are not clobbered).
5. Update the original row: `status='reverted'`, `reverted_at=clock_timestamp()`,
   `reverted_by=$actor`.
6. Insert a new `merge_log` row with `action='unmerge'`, `status='applied'`,
   `reverts_merge_id=$original_merge_id`, source/target, before/after snapshots and provenance
   (`restored_identifiers`, `restored_attributes`).
7. Write `app.audit_log` event `profile.unmerged`; mark both users dirty for segment
   re-evaluation.

Unmerge does **not** touch `send_ledger`, `events`, `suppressions`, `outbound_webhook_events`
or destination state. If the original merge moved identifiers, they are restored; events remain
under their original `user_id` so visibility is automatically restored by removing the merge
link.

### 5.8 Edge cases

| Case | Expected behaviour |
|---|---|
| Same `identify` request contains `email` + `anonymous_id` resolving to two profiles | Deterministic merge; `email` target wins over `anonymous_id` source; `merge_log` row written; events visible under target via merge group. |
| Two profiles claim the same email value | Conflict quarantine (`merge_log.action='quarantine', status='open'`); no merge; identifier stays with the existing owner; 409 or per-record error per 01. |
| 10 concurrent `identify`+`track` for the same new email | `identifiers` PK + `profiles` PK serialize; exactly 1 profile and 1 identifier set; retries resolve to the same profile. |
| Merge where source or target is `erased` | Refused (409 `unmerge_not_allowed`/merge rejected); no resurrection. |
| Unmerge older than 30 days | Refused with 409 `unmerge_not_allowed`. |
| Unmerge after a second merge on the same group | Refused (not the most recent merge). |
| Unmerge after new events/consents/sends | Allowed if conditions met; events/sends stay with their original `user_id` and visibility is restored; sends are not reversed. |
| `anonymous_id` unseen for > 30 days | `expires_at` sweep deletes the identifier; new events create a new anonymous profile unless another identifier links them. |
| Blocked placeholder email (`test@example.com`) | 422 `identifier_blocked`; no identifier/vault write. |
| Source and target ids identical | No-op; never writes a merge row (`CHECK source_user_id <> target_user_id`); exact HTTP status owned by 01-api-contracts.md. |
| Merge chain A→B then B→C | Both rows retained; group query returns {A, B, C}; unmerge only reverses the latest eligible merge (B→C) first. |
| Erasure during an open merge | Erasure locks the merge group, cancels merges, deletes all rows; quarantine rows referencing the user are deleted by the erasure saga. |
| PII in `attributes` by mistake | App rejects known PII keys into the vault; DB cannot detect arbitrary strings — see security note in 04-security-and-reliability.md. |

---

## 6. Erasure semantics

Hard constraints: FINAL-ACTION-PLAN D19/C10 and 00-SPEC-INDEX.md §2 item 7. Key destruction
≤ 60 s; hot tables ≤ 5 min; full saga ≤ 24 h; canary reads empty; restored backup still
unreadable.

### 6.1 `identity.deletion_requests` and `identity.deletion_request_steps`

- Request status: `pending` → `in_progress` → `completed` | `failed` | `cancelled`.
- Step status: `pending` → `in_progress` → `completed` | `failed` | `skipped`.
- One open request per `(user_id)` via
  `deletion_requests_one_open_per_user_uidx`.
- Steps are idempotent by PK `(request_id, step_name)` and run **one transaction per step**
  (state persisted after each step), so a crash resumes at the next pending step.
- `related_user_ids` captures the whole merge group at request time; every step uses
  `user_id = ANY(related_user_ids)`.

### 6.2 Saga steps (exact `step_name` vocabulary)

| Order | `step_name` | Action | Target |
|---|---|---|---|
| 1 | `block_sends` | Insert `delivery.suppressions` rows for `email`/`sms` (`reason='erasure'`, `source='erasure'`, keyed `recipient_hash` only); cancel open `journey_runs` (`status='cancelled'`, `ended_at`, `end_reason='erasure'`) and `journey_waiters` (`status='cancelled'`, `fired_reason='erasure'`); cancel pending `journey_signals` / outbound webhook events for the user. Blocking sends is immediate. | ≤ 60 s |
| 2 | `destroy_dek` | Crypto-shred every `identity.pii_vault` row for the group and append to the key-destruction ledger (outside the backup set). See §6.4. | **≤ 60 s** |
| 3 | `delete_identity_rows` | Delete `identity.identifiers`, `identity.consents`, `identity.merge_log` rows referencing the group, `identity.pii_vault` rows, `segments.segment_membership` rows, `segments.segment_dirty_users` rows, `identity.profiles` rows. Update `segment_defs.member_count` / enqueue reconcile for affected segments. | hot tables **≤ 5 min** |
| 4 | `delete_events` | Delete from `events.events` partitions in batches: `DELETE FROM events.events WHERE user_id = ANY($1)`. Run per-day partitions to keep transactions small; each batch commits; record counts. If a partition is older than retention it is dropped by maintenance anyway, but the saga still reports the rows found. | ≤ 5 min (bounded by retention) |
| 5 | `delete_delivery_rows` | Delete `delivery.send_ledger` rows for the group; delete `delivery.provider_events` matching the user's message ids/recipient hashes; delete/cancel `delivery.outbound_webhook_events` where `subject_id = ANY(related)`; delete or clear `delivery.jobs` payloads referencing the user's message/run ids; delete `journeys.journey_signals`, `journeys.journey_goals` and `journeys.journey_runs` (cascades waiters/goals). | ≤ 5 min |
| 6 | `delete_analytics_rows` | Delete `analytics.user_daily_features` rows; recompute/delete `segment_counts_daily` affected days; delete `app.usage_counters` where `user_id = ANY(related)`; delete `analytics.export_jobs` files for the user's DSAR exports (metadata marked cancelled). | ≤ 5 min |
| 7 | `destination_delete` | Enqueue `Destination.Delete` for any destination that received this user (signed webhook no-op; mock destination in CI records the call). Wait for completion or record the queued job id. | async |
| 8 | `canary_reads` | Run the canary queries in §6.3; store results in `identity.deletion_requests.canary_result`. Fail the step if any expected-zero query returns > 0. | ≤ 5 min |
| 9 | `audit_bundle` | Write `app.audit_log` event `profile.erased` (payload: request id, counts, key id, canary summary; no PII) and store the audit bundle JSON in `identity.deletion_requests.audit_bundle`; mark request `completed`. Emit `profile.deleted` to outbound webhook destinations (payload references user id/request id only). | ≤ 1 min |

Full saga target: **≤ 24 h** (00-SPEC-INDEX.md §7).

### 6.3 Canary read queries (exact)

Parameters: `$1 = related_user_ids text[]` (merge group),
`$2 = recipient_hashes bytea[]` (email/phone keyed hashes captured before step 3).

```sql
-- All of these MUST return 0 after step 8.
SELECT 'profile'             AS check_name, count(*) AS remaining FROM identity.profiles              WHERE user_id = ANY($1)
UNION ALL
SELECT 'identifiers',       count(*) FROM identity.identifiers       WHERE user_id = ANY($1)
UNION ALL
SELECT 'pii_vault',         count(*) FROM identity.pii_vault         WHERE user_id = ANY($1)
UNION ALL
SELECT 'consents',          count(*) FROM identity.consents          WHERE user_id = ANY($1)
UNION ALL
SELECT 'merge_log',         count(*) FROM identity.merge_log         WHERE (source_user_id = ANY($1) OR target_user_id = ANY($1))
UNION ALL
SELECT 'events',            count(*) FROM events.events              WHERE user_id = ANY($1)
UNION ALL
SELECT 'segment_membership', count(*) FROM segments.segment_membership WHERE user_id = ANY($1)
UNION ALL
SELECT 'segment_dirty_users', count(*) FROM segments.segment_dirty_users WHERE user_id = ANY($1)
UNION ALL
SELECT 'journey_runs',      count(*) FROM journeys.journey_runs      WHERE user_id = ANY($1)
UNION ALL
SELECT 'journey_waiters',   count(*) FROM journeys.journey_waiters   WHERE user_id = ANY($1)
UNION ALL
SELECT 'journey_signals',   count(*) FROM journeys.journey_signals   WHERE user_id = ANY($1)
UNION ALL
SELECT 'journey_goals',     count(*) FROM journeys.journey_goals     WHERE user_id = ANY($1)
UNION ALL
SELECT 'send_ledger',       count(*) FROM delivery.send_ledger       WHERE user_id = ANY($1)
UNION ALL
SELECT 'provider_events',   count(*) FROM delivery.provider_events   WHERE recipient_hash = ANY($2)
UNION ALL
SELECT 'outbound_webhook_events', count(*) FROM delivery.outbound_webhook_events WHERE subject_id = ANY($1)
UNION ALL
SELECT 'user_daily_features', count(*) FROM analytics.user_daily_features WHERE user_id = ANY($1)
UNION ALL
SELECT 'usage_counters',    count(*) FROM app.usage_counters         WHERE user_id = ANY($1);

-- Positive canary: suppression rows must exist for the user's hashes after step 1
-- (hash-only, reason = 'erasure'); expected >= 1.
SELECT count(*) AS erasure_suppressions
FROM delivery.suppressions
WHERE recipient_hash = ANY($2) AND reason = 'erasure';
```

Note: `$2` (the user's email/phone keyed hashes) must be captured before step 3 deletes the
profile. The exact expected JSON is stored in `identity.deletion_requests.canary_result`, e.g.:

```json
{
  "profile": 0,
  "identifiers": 0,
  "pii_vault": 0,
  "consents": 0,
  "merge_log": 0,
  "events": 0,
  "segment_membership": 0,
  "segment_dirty_users": 0,
  "journey_runs": 0,
  "journey_waiters": 0,
  "journey_signals": 0,
  "journey_goals": 0,
  "send_ledger": 0,
  "provider_events": 0,
  "outbound_webhook_events": 0,
  "user_daily_features": 0,
  "usage_counters": 0,
  "erasure_suppressions": 2,
  "pii_decrypt": "failed_key_destroyed"
}
```

### 6.4 Key hierarchy and crypto-shredding

```
external/env master key (OPENENGAGE_MASTER_KEY or external KMS; NEVER in DB/backups)
   └─ wraps per-user DEK (random 32 bytes; stored encrypted as identity.pii_vault.wrapped_dek)
        └─ encrypts PII JSON (AES-256-GCM; identity.pii_vault.ciphertext, nonce, auth_tag)
```

- `identity.pii_vault.key_id` is the opaque reference stored in `identity.profiles.pii_ref`.
- `identity.pii_vault.wrap_key_id` is a non-secret alias/version (e.g. `env:v1` or
  `kms:alias/openengage-main:v3`). The key material is never stored in the database, in
  `app.settings`, in backups, or in logs.
- On destruction, one transaction wipes ciphertext and wrapped DEK and appends to the
  destruction ledger:

```sql
BEGIN;
-- Step 2 of the erasure saga: $1 = $2 = request_id, $3 = user_id
WITH destroyed AS (
    UPDATE identity.pii_vault
    SET ciphertext               = NULL,
        wrapped_dek              = NULL,
        nonce                    = NULL,
        auth_tag                = NULL,
        destroyed_at             = clock_timestamp(),
        destroyed_by_request_id = $2,
        updated_at               = clock_timestamp()
    WHERE       AND user_id = $3
      AND destroyed_at IS NULL
    RETURNING user_id, key_id
)
INSERT INTO identity.key_destruction_ledger
    (user_id, key_id, request_id, destroyed_at, master_key_ref, reason)
SELECT user_id, key_id, $2, clock_timestamp(), 'env:v1', 'erasure'
FROM destroyed
ON CONFLICT (key_id) DO NOTHING;

UPDATE identity.deletion_requests
SET key_destroyed_at = clock_timestamp(), updated_at = clock_timestamp()
WHERE request_id = $2;
COMMIT;
```

If `pii_vault` has no row (user had no PII), the step is marked `completed` with 0 rows and no
ledger row; this is not an error.

- **Key-destruction ledger outside the backup set (HARD CONSTRAINT).** `identity.key_destruction_ledger`
  must survive a restore of the main database. Deployment requirement:
  - Production: point `OPENENGAGE_KDL_DSN` at a separate database/instance on a volume that is
    **not** in the pgBackRest stanza/backup set and is not restored from the main backup. The
    table may be provisioned in that separate database by running this DDL there (the
    migration runner applies the same definitions; the deployment config decides which DSN
    holds authoritative ledger rows).
  - Restore procedure: after restoring the main database from backup, before opening traffic,
    copy the authoritative ledger rows from the external ledger store into the restored
    database (`INSERT INTO identity.key_destruction_ledger (...) SELECT ... ON CONFLICT
    (key_id) DO NOTHING`) or run the replay against a connection that can read
    the external ledger, then replay every ledger row into `identity.pii_vault` and mark
    `applied_at`:

```sql
-- Replay after restoring a backup (production reads the ledger from the external DB).
UPDATE identity.pii_vault v
SET ciphertext = NULL,
    wrapped_dek = NULL,
    nonce = NULL,
    auth_tag = NULL,
    destroyed_at = l.destroyed_at,
    destroyed_by_request_id = l.request_id,
    updated_at = clock_timestamp()
FROM identity.key_destruction_ledger l
WHERE v.key_id = l.key_id
  AND (v.destroyed_at IS NULL OR v.destroyed_at < l.destroyed_at);

UPDATE identity.key_destruction_ledger
SET applied_at = clock_timestamp()
WHERE applied_at IS NULL;
```

  - Acceptance test (CI): create user → erase → back up → restore to a fresh instance → replay
    ledger → canary reads empty and PII decryption fails.
  - The ledger contains only pseudonymous `user_id`, `key_id`, `request_id`,
    timestamps and the non-secret master key reference; no PII.

### 6.5 What is deleted vs redacted

| Data | Action on erasure | Note |
|---|---|---|
| `identity.profiles` | **DELETE** | Canary: `profile` = 0; API returns 404/410 after completion. |
| `identity.identifiers` | **DELETE** | Cascade from profiles or explicit. |
| `identity.pii_vault` | **destroy (NULL ciphertext/wrapped_dek/nonce/tag, set destroyed_at), then DELETE** | Key destruction happens first (≤ 60 s); evidence is in the external ledger. |
| `identity.consents` | **DELETE** | Consent log is personal data; the suppression hash records opt-out. |
| `identity.merge_log` | **DELETE** rows referencing any group user | Audit log retains the erasure event without PII. |
| `events.events` | **DELETE** rows in all partitions (`user_id = ANY(group)`) | Batched per partition. |
| `delivery.send_ledger` | **DELETE** rows for the group | Ledger rows are erased (the 1-year ledger retention applies only to non-erased users). |
| `delivery.provider_events` | **DELETE** matching message ids / recipient hashes | No raw PII stored. |
| `delivery.outbound_webhook_events` | **DELETE** / cancel where `subject_id = ANY(group)` | Pending deliveries must not leak the user. |
| `delivery.jobs` | **DELETE** or clear payloads referencing the user's message ids/run ids | Jobs are claim-check only (no rendered bodies). |
| `journeys.journey_runs` / `journey_waiters` / `journey_signals` / `journey_goals` | **DELETE** (cascade from runs) | Open runs cancelled in step 1. |
| `segments.segment_membership` / `segment_dirty_users` | **DELETE** | Segment counts reconciled. |
| `analytics.user_daily_features` | **DELETE** | Rollup rows removed. |
| `analytics.segment_counts_daily` | **Recompute** affected days | Aggregates contain no PII. |
| `app.usage_counters` | **DELETE** rows where `user_id` is in group | Per-user cap keys only. |
| `analytics.export_jobs` | **Cancel/delete** user's DSAR export files | File on local disk deleted via ObjectStore. |
| `delivery.suppressions` | **KEEP** (redact to hash-only; `reason='erasure'`, `source='erasure'`) | Prevents re-import/resend; hash contains no PII. |
| `app.audit_log` | **KEEP** | Compliance evidence, pseudonymous only, ≥ 1 year. |
| `identity.key_destruction_ledger` | **KEEP** (outside backup set) | Destruction evidence, no PII. |
| Backups | Not rewritten; ciphertext becomes unreadable via key destruction; ledger replay makes restored copies unreadable | D19 does not require rewriting backups as long as the key is destroyed and the destruction ledger is outside the backup set. |

### 6.6 DSAR access export

Endpoint: `POST /v1/profiles/{user_id}/export` (contract in 01-api-contracts.md). The export is
stored via `ObjectStore` (local disk default) and tracked in `analytics.export_jobs`
(`kind = 'dsar_access'`). Contents (GDPR Art. 15 / KVKK Art. 11, FINAL-ACTION-PLAN D23):

- Profile: `user_id`, attributes, timestamps, PII decrypted from `identity.pii_vault` at export
  time (email, phone, and any vaulted fields), `pii_ref`, status, merge group.
- Identifiers: all identifier types and values from `identity.identifiers` (email/phone hashes
  are resolved to plaintext from the vault in the export file only; opaque identifiers as-is).
- Consents: full `identity.consents` history plus effective projection per (channel, purpose).
- Events: events for the merge group within raw retention (`events.events`), newest first, with
  `event_id`, `type`, `occurred_at`, `received_at`, `properties`.
- Sends: `delivery.send_ledger` rows for the group (message_id, channel, origin, provider,
  status, status_reason, timestamps; template id/name if available). No rendered bodies.
- Segment memberships and journey runs/goals for the group.
- Suppressions: whether a suppression exists for the user's hashes (hash not exported; reason).
- Exclusion: secrets, master keys, other users' data, raw provider payloads.

Export manifest example (`analytics.export_jobs.params` / API response, illustrative):

```json
{
  "export_id": "019535d9-8b20-7000-8000-000000000010",
  "kind": "dsar_access",
  "status": "completed",
  "user_id": "usr_019535d9-8a11-7000-8000-000000000002",
  "generated_at": "2026-12-28T10:00:00Z",
  "sections": {
    "profile": { "user_id": "usr_019535d9-8a11-7000-8000-000000000002",
                  "attributes": { "country": "TR", "plan": "pro" },
                  "pii": { "email": "ada@northwind.example", "phone": "+905551112233" },
                  "first_seen_at": "2026-12-01T12:00:00Z",
                  "last_seen_at": "2026-12-28T09:59:00Z" },
    "identifiers": [{ "type": "email", "value": "ada@northwind.example" },
                      { "type": "external_id", "value": "cust_42" }],
    "consents": [{ "channel": "email", "purpose": "marketing", "status": "granted",
                    "occurred_at": "2026-12-01T12:05:00Z" }],
    "events": [{ "event_id": "019535d9-8b30-7000-8000-000000000001",
                  "type": "product_viewed", "occurred_at": "2026-12-28T09:58:00Z",
                  "properties": { "sku": "sku_1" } }],
    "sends": [{ "message_id": "<64-hex>", "channel": "email", "status": "delivered",
                 "provider": "ses", "created_at": "2026-12-27T10:00:00Z" }],
    "segment_memberships": [{ "segment_id": "019535d9-8b40-7000-8000-000000000001",
                                "rule_version": 3 }],
    "journey_runs": [{ "run_id": "019535d9-8b50-7000-8000-000000000001",
                         "journey_id": "019535d9-8b51-7000-8000-000000000001",
                         "status": "completed" }],
    "journey_goals": [],
    "suppressions": [{ "channel": "email", "reason": "unsubscribe" }]
  },
  "file_path": "exports/ws_.../dsar_019535d9-8b20-7000-8000-000000000010.json",
  "content_type": "application/json"
}
```

### 6.7 Audit bundle

Stored in `identity.deletion_requests.audit_bundle` and as `app.audit_log` event
`profile.erased`:

```json
{
  "request_id": "019535d9-9c00-7000-8000-000000000099",
  "user_id": "usr_019535d9-8a11-7000-8000-000000000002",
  "related_user_ids": ["usr_019535d9-8a11-7000-8000-000000000002",
                         "usr_019535d9-8a10-7000-8000-000000000001"],
  "requested_at": "2026-12-28T10:00:00Z",
  "completed_at": "2026-12-28T10:00:42Z",
  "key_destruction": {
    "key_id": "019535d9-8c00-7000-8000-000000000003",
    "destroyed_at": "2026-12-28T10:00:05Z",
    "master_key_ref": "env:v1",
    "ledger": "identity.key_destruction_ledger (external/outside backup set)"
  },
  "steps": [
    { "step_name": "block_sends", "status": "completed", "rows": 2, "duration_ms": 12 },
    { "step_name": "destroy_dek", "status": "completed", "rows": 1, "duration_ms": 20 },
    { "step_name": "delete_identity_rows", "status": "completed", "rows": 6, "duration_ms": 45 },
    { "step_name": "delete_events", "status": "completed", "rows": 13, "duration_ms": 120 },
    { "step_name": "delete_delivery_rows", "status": "completed", "rows": 3, "duration_ms": 30 },
    { "step_name": "delete_analytics_rows", "status": "completed", "rows": 2, "duration_ms": 18 },
    { "step_name": "destination_delete", "status": "completed", "rows": 1, "duration_ms": 8 },
    { "step_name": "canary_reads", "status": "completed", "rows": 0, "duration_ms": 25 },
    { "step_name": "audit_bundle", "status": "completed", "rows": 1, "duration_ms": 5 }
  ],
  "deleted_rows": {
    "profiles": 1, "identifiers": 2, "pii_vault": 1, "consents": 1, "merge_log": 1,
    "events": 13, "send_ledger": 1, "provider_events": 1, "outbound_webhook_events": 1,
    "journey_runs": 1, "journey_waiters": 1, "journey_signals": 1, "journey_goals": 0,
    "segment_membership": 1, "segment_dirty_users": 1, "user_daily_features": 1,
    "usage_counters": 1
  },
  "canary_result": {
    "profile": 0, "identifiers": 0, "pii_vault": 0, "events": 0, "send_ledger": 0,
    "erasure_suppressions": 2
  },
  "audit_seq": 42
}
```

### 6.8 Audit retention

- `app.audit_log` is retained for **at least 1 year**; `OPENENGAGE_AUDIT_RETENTION_DAYS` defaults
  to 365 and values below 365 are rejected by config validation.
- Audit entries never contain raw PII; they are intentionally kept after erasure as evidence
  (the erasure event itself, counts, request id, key id).
- `identity.deletion_requests` / `deletion_request_steps` bundles are kept for the same period
  (no PII).

---

## 7. Trigger/lease fencing and claim SQL

### 7.1 Columns

| Table | Lease / fence columns | Claim predicate | Fencing check |
|---|---|---|---|
| `delivery.jobs` | `lease_id uuid`, `lease_until timestamptz`, `attempt`, `max_attempts`, `due_at`, `status` | `status IN ('pending','failed') AND due_at <= clock_timestamp() AND attempt < max_attempts` | `WHERE job_id = $1 AND lease_id = $2 AND status = 'processing'` |
| `journeys.journey_waiters` | `lease_id uuid`, `lease_until timestamptz`, `attempts`, `due_at`, `status` | timer: `status='waiting' AND wait_type='duration' AND due_at <= clock_timestamp()`; event: `status='waiting' AND wait_type='event' AND event_type=$2 AND user_id=$3` | `WHERE run_id = $1 AND node_id = $2 AND lease_id = $3 AND status = 'claimed'` |
| `journeys.journey_runs` | `lease_id uuid`, `lease_until timestamptz`, `status` | `status = 'running' AND (lease_id IS NULL OR lease_until < clock_timestamp())` | `WHERE run_id = $1 AND lease_id = $2` |
| `journeys.journey_signals` | `lease_id uuid`, `lease_until timestamptz`, `status` | `status='pending'` | `WHERE signal_id = $1 AND lease_id = $2 AND status='processing'` |
| `segments.segment_dirty_users` | `lease_id uuid`, `lease_until timestamptz`, `attempts`, `due_at` | `lease_id IS NULL AND due_at <= clock_timestamp()` | `WHERE user_id=$2 AND lease_id=$3` |
| `delivery.send_ledger` | `lease_id uuid`, `lease_until timestamptz`, `status` | `status='queued'` | `WHERE message_id=$1 AND lease_id=$2 AND status='sending'` |
| `delivery.outbound_webhook_events` | `lease_id uuid`, `lease_until timestamptz`, `status` | `status IN ('pending','failed') AND due_at <= clock_timestamp()` | `WHERE webhook_event_id=$1 AND lease_id=$2 AND status='delivering'` |

Rules:

1. **Always use `clock_timestamp()`** for claim and lease comparisons, never `now()`:
   `now()` is `transaction_timestamp()` and does not advance within a transaction, while
   `clock_timestamp()` returns the actual current time.
   [Context7 `/websites/postgresql` https://www.postgresql.org/docs/current/functions-datetime.html]
2. Claim with `FOR UPDATE SKIP LOCKED` — skipping locked rows is the documented pattern for
   queue-like consumers (it provides an inconsistent view, so it must not be used for general
   queries).
   [Context7 `/websites/postgresql` https://www.postgresql.org/docs/current/sql-select.html]
3. Completion/failure updates include the claimed `lease_id` and expected status. **If 0 rows are
   affected, the lease was lost: discard the result, do not write it.**
4. Expired leases are swept back to the queue (or marked `dead` at max attempts), and retries use
   exponential backoff: `least(1 hour, 4^attempt seconds)` ± 10% jitter.
5. Keep transactions short; never hold a transaction across a provider HTTP call.
6. `LISTEN/NOTIFY` may be used as a wake-up hint only; polling every 250 ms–1 s is the fallback
   and the source of truth.

### 7.2 `delivery.jobs` claim, complete, fail, sweep

**Claim** (uses `jobs_claim_idx (due_at, job_id) WHERE status IN ('pending','failed')`):

```sql
WITH claimed AS (
    SELECT job_id
    FROM delivery.jobs
    WHERE status IN ('pending', 'failed')
      AND due_at <= clock_timestamp()
      AND attempt < max_attempts
    ORDER BY due_at, job_id
    LIMIT $1                      -- batch size
    FOR UPDATE SKIP LOCKED
)
UPDATE delivery.jobs AS j
SET status      = 'processing',
    lease_id    = $2::uuid,      -- new lease id (UUID v7)
    lease_until = clock_timestamp() + $3::interval,   -- e.g. interval '30 seconds'
    attempt     = j.attempt + 1,
    locked_by   = $4,            -- worker instance/name
    updated_at  = clock_timestamp()
FROM claimed AS c
WHERE j.job_id = c.job_id
RETURNING j.*;
```

**Complete (fenced):**

```sql
UPDATE delivery.jobs
SET status       = 'completed',
    completed_at = clock_timestamp(),
    lease_id     = NULL,
    lease_until  = NULL,
    result       = $3::jsonb,
    updated_at   = clock_timestamp()
WHERE job_id = $1
  AND lease_id = $2
  AND status = 'processing';
-- 0 rows => stale lease: discard the result.
```

**Fail / retry with backoff, or dead-letter:**

```sql
UPDATE delivery.jobs
SET status = CASE WHEN attempt >= max_attempts THEN 'dead' ELSE 'failed' END,
    due_at = CASE WHEN attempt >= max_attempts THEN due_at
                   ELSE clock_timestamp()
                        + LEAST(interval '1 hour', make_interval(secs => power(4, attempt)))
                          * (0.9 + random() * 0.2) END,
    dead_lettered_at = CASE WHEN attempt >= max_attempts THEN clock_timestamp() ELSE NULL END,
    last_error   = $3,
    lease_id     = NULL,
    lease_until  = NULL,
    updated_at   = clock_timestamp()
WHERE job_id = $1
  AND lease_id = $2
  AND status = 'processing';
```

**Expired-lease sweep:**

```sql
UPDATE delivery.jobs
SET status = CASE WHEN attempt >= max_attempts THEN 'dead' ELSE 'failed' END,
    due_at = clock_timestamp(),
    dead_lettered_at = CASE WHEN attempt >= max_attempts THEN clock_timestamp() ELSE NULL END,
    lease_id = NULL,
    lease_until = NULL,
    last_error = COALESCE(last_error, 'lease_expired'),
    updated_at = clock_timestamp()
WHERE status = 'processing'
  AND lease_until < clock_timestamp();
```

**Cleanup:** `DELETE FROM delivery.jobs WHERE status = 'completed' AND updated_at <
clock_timestamp() - interval '7 days';` and `DELETE FROM delivery.jobs WHERE status = 'dead' AND
updated_at < clock_timestamp() - interval '14 days';`.

### 7.3 `journeys.journey_waiters` claim and fencing

**Timer claim** (uses `journey_waiters_timer_due_idx`):

```sql
WITH due AS (
    SELECT run_id, node_id
    FROM journeys.journey_waiters
    WHERE status = 'waiting'
      AND wait_type = 'duration'
      AND due_at <= clock_timestamp()
    ORDER BY due_at
    LIMIT $1
    FOR UPDATE SKIP LOCKED
)
UPDATE journeys.journey_waiters AS w
SET status      = 'claimed',
    lease_id    = $2::uuid,
    lease_until = clock_timestamp() + $3::interval,
    claimed_at  = clock_timestamp(),
    attempts    = w.attempts + 1
FROM due AS d
WHERE w.run_id = d.run_id AND w.node_id = d.node_id
RETURNING w.*;
```

**Event-wait match** (uses `journey_waiters_event_wait_idx (event_type, user_id)`):

```sql
WITH matched AS (
    SELECT run_id, node_id
    FROM journeys.journey_waiters
    WHERE       AND wait_type = 'event'
      AND event_type = $2          -- events.events.type
      AND user_id = $3
      AND status = 'waiting'
    ORDER BY created_at
    LIMIT $4
    FOR UPDATE SKIP LOCKED
)
UPDATE journeys.journey_waiters AS w
SET status      = 'claimed',
    lease_id    = $4::uuid,
    lease_until = clock_timestamp() + $5::interval,
    claimed_at  = clock_timestamp(),
    attempts    = w.attempts + 1
FROM matched AS m
WHERE w.run_id = m.run_id AND w.node_id = m.node_id
RETURNING w.*;
```

**Fenced completion** (timer/event/timeout):

```sql
UPDATE journeys.journey_waiters
SET status           = 'fired',
    fired_reason     = $4,       -- 'timer' | 'event' | 'timeout'
    fired_by_event_id = $5,      -- uuid or NULL for timer
    completed_at    = clock_timestamp(),
    lease_id        = NULL,
    lease_until     = NULL
WHERE run_id = $1
  AND node_id = $2
  AND lease_id = $3
  AND status = 'claimed';
-- 0 rows => stale lease: discard.
```

**Exit while waiting** (segment exit / API cancel / erasure):

```sql
UPDATE journeys.journey_waiters
SET status        = 'cancelled',
    fired_reason  = $3,          -- 'exit' | 'cancel' | 'erasure'
    completed_at = clock_timestamp()
WHERE run_id = $1
  AND status = 'waiting';
```

**Expired waiter lease rescue:**

```sql
UPDATE journeys.journey_waiters
SET status = 'failed',
    completed_at = clock_timestamp(),
    lease_id = NULL,
    lease_until = NULL
WHERE status = 'claimed'
  AND lease_until < clock_timestamp();
-- The run is re-queued by journey.advance / reconciler; never double-fire because the
-- completion UPDATE is fenced by lease_id and status.
```

### 7.4 Segment dirty-user claim

```sql
WITH due AS (
    SELECT user_id
    FROM segments.segment_dirty_users
    WHERE lease_id IS NULL
      AND due_at <= clock_timestamp()
    ORDER BY due_at
    LIMIT $1
    FOR UPDATE SKIP LOCKED
)
UPDATE segments.segment_dirty_users AS d
SET lease_id    = $2::uuid,
    lease_until = clock_timestamp() + $3::interval,
    attempts    = d.attempts + 1
FROM due
WHERE d.user_id = due.user_id
RETURNING d.d.user_id, d.segment_ids, d.attempts;
```

### 7.5 `send_ledger` send claim and fencing

```sql
-- Claim one queued send (state transition committed BEFORE the provider call).
UPDATE delivery.send_ledger
SET status      = 'sending',
    lease_id    = $2::uuid,
    lease_until = clock_timestamp() + interval '60 seconds',
    attempts    = attempts + 1,
    updated_at  = clock_timestamp()
WHERE message_id = $1
  AND status = 'queued'
RETURNING *;

-- Conditional result update (fenced by lease_id).
UPDATE delivery.send_ledger
SET status = 'accepted',
    provider_message_id = $4,
    accepted_at = clock_timestamp(),
    sent_at = clock_timestamp(),
    lease_id = NULL,
    lease_until = NULL,
    updated_at = clock_timestamp()
WHERE message_id = $1
  AND lease_id = $2
  AND status = 'sending';
-- 0 rows => lease lost; do not overwrite.
```

Ambiguous `sending` rows (`lease_until < clock_timestamp()`) are picked up by the reconciler;
they are never blindly retried. The reconciler either queries the provider by
`provider_message_id` or waits for a late webhook, then transitions to `reconciled` (or
`accepted`/`delivered`/`bounced` when the provider evidence is definitive) with `status_reason`
recorded.

---

## 8. Sharded time-bucket counters

`app.usage_counters` implements `RateLimiter` / quotas / frequency caps without Redis.

- **Primary key:** `(counter_key, bucket_kind, bucket_start, shard)`.
- **Bucket kinds:** `1s`, `1m`, `1h`.
- **Shards:** hot keys are split across `N` rows, `N ∈ [10, 100]`; default 10
  (`app.settings.delivery.counter_shards`), configurable per instance. Hot keys use 10–100
  shards to avoid a single row lock.
- **Counter keys used by v0.1** (the registry is documented by 04-security-and-reliability.md):
  - `ingest.events.1s` (instance-wide ingest events per second)
  - `ingest.requests.1m` (instance-wide ingest requests per minute)
  - `send.user.<user_id>.global.1h` (global cross-journey cap per user)
  - `send.user.<user_id>.email.1h` (per-channel cap per user)
  - `send.user.<user_id>.sms.1h`
- `user_id` is populated for per-user keys so erasure can delete them; it is NULL for
  instance-wide keys.
- `expires_at = bucket_start + bucket_kind + interval '10 minutes'` (grace for in-flight checks);
  cleanup deletes `expires_at < clock_timestamp()`.

**Bucket start expressions (use UTC session `timezone = 'UTC'`):**

```sql
-- 1s bucket
SELECT date_trunc('second', clock_timestamp());
-- 1m bucket
SELECT date_trunc('minute', clock_timestamp());
-- 1h bucket
SELECT date_trunc('hour', clock_timestamp());
```

**Atomic upsert (one unit; pick a random shard):**

```sql
-- $1 $2 counter_key (e.g. 'send.user.' || user_id || '.global.1h'),
-- $3 bucket_kind ('1h'), $4 bucket_start, $5 shards (10..100), $6 user_id (nullable)
INSERT INTO app.usage_counters
    (counter_key, bucket_kind, bucket_start, shard, user_id,
     value, expires_at, updated_at)
VALUES
    ($1, $2, $3, $4, (floor(random() * $5::int))::smallint, $6,
     1,
     $4 + CASE $3 WHEN '1s' THEN interval '1 second'
                   WHEN '1m' THEN interval '1 minute'
                   ELSE interval '1 hour' END + interval '10 minutes',
     clock_timestamp())
ON CONFLICT (counter_key, bucket_kind, bucket_start, shard)
DO UPDATE
SET value      = app.usage_counters.value + EXCLUDED.value,
    updated_at = clock_timestamp()
RETURNING value;
```

`INSERT ... ON CONFLICT DO UPDATE` is atomic under concurrency and guarantees one of the two
outcomes even under high concurrency.
[Context7 `/websites/postgresql` https://www.postgresql.org/docs/current/sql-insert.html]

**Read the total for a bucket (sum of shards):**

```sql
SELECT COALESCE(SUM(value), 0) AS used
FROM app.usage_counters
WHERE counter_key  = $1
  AND bucket_kind  = $2
  AND bucket_start = $3;
```

**Rolling window over 1h buckets (e.g. last 24 h):**

```sql
SELECT COALESCE(SUM(value), 0) AS used
FROM app.usage_counters
WHERE counter_key  = $1
  AND bucket_kind  = '1h'
  AND bucket_start >= date_trunc('hour', clock_timestamp()) - interval '23 hours';
```

**Refund (when a later gate stage rejects after reservation):**

```sql
UPDATE app.usage_counters
SET value = GREATEST(value - 1, 0),
    updated_at = clock_timestamp()
WHERE counter_key  = $1
  AND bucket_kind  = $2
  AND bucket_start = $3
  AND shard = $4;
```

The `SendPolicyGate` order is suppression → consent → global cross-journey cap → per-channel
cap → quiet hours (hold/reschedule with jitter + re-check) → provider 429/`Retry-After`
handling. Reserve caps in the same transaction that claims `send_ledger`; refund only if a
later stage in the same transaction rejects. A quiet-hours hold leaves the ledger row `queued`
with `scheduled_at` set to the next allowed time + jitter and re-checks when it becomes due.
`ActivationPolicyGate` (for webhook destinations) checks consent + suppression + erasure only
and does not use frequency caps or quiet hours (FINAL-ACTION-PLAN D18).

**Cleanup:**

```sql
DELETE FROM app.usage_counters
WHERE expires_at < clock_timestamp();
```

**Erasure:**

```sql
DELETE FROM app.usage_counters
WHERE user_id = ANY($1::text[]);
```

---

## 9. Session / transaction rules

### 9.1 Server default timeouts (must be set on roles)

PostgreSQL defaults are `0` = disabled for `statement_timeout`, `lock_timeout` and
`idle_in_transaction_session_timeout`.
[Context7 `/websites/postgresql` https://www.postgresql.org/docs/current/runtime-config-client.html]
Every application connection MUST use a role with explicit limits.

Recommended role setup (run once by the operator; `openengage migrate` does not create roles):

```sql
-- Application role (API + worker)
CREATE ROLE openengage_app LOGIN PASSWORD 'change-me';
ALTER ROLE openengage_app SET statement_timeout = '30s';
ALTER ROLE openengage_app SET lock_timeout = '5s';
ALTER ROLE openengage_app SET idle_in_transaction_session_timeout = '60s';
ALTER ROLE openengage_app SET timezone = 'UTC';
ALTER ROLE openengage_app SET default_transaction_isolation = 'read committed';

-- Migration role (explicit `openengage migrate` only; never used by serve)
CREATE ROLE openengage_migrate LOGIN PASSWORD 'change-me';
ALTER ROLE openengage_migrate SET statement_timeout = '0';       -- long index builds possible
ALTER ROLE openengage_migrate SET lock_timeout = '5s';
ALTER ROLE openengage_migrate SET idle_in_transaction_session_timeout = '600s';
ALTER ROLE openengage_migrate SET timezone = 'UTC';
```

`ALTER ROLE ... SET` applies at login time; it overrides `postgresql.conf` values for new
sessions of that role.
[Context7 `/websites/postgresql` https://www.postgresql.org/docs/current/sql-alterrole.html]

### 9.2 Per-request / per-job `SET LOCAL` overrides

| Workload | `statement_timeout` | `lock_timeout` | `idle_in_transaction_session_timeout` | Notes |
|---|---|---|---|---|
| API ingest request | `5s` | `2s` | `30s` | Ingest must ack after commit; micro-batch ≥ 50 events per tx (I1, D13); one transaction per request/batch. |
| Other API requests | `5s` | `2s` | `30s` | Read endpoints should be indexed; slow analytics go async. |
| Segment evaluator batch | `30s` | `5s` | `60s` | One indexed pass per dirty user per batch using `count(*) FILTER`; one tx per batch with lease fencing. |
| Journey runtime / delivery worker | `30s` | `5s` | `60s` | Provider HTTP calls happen outside the transaction; claim tx short. |
| Erasure saga step | `60s` | `5s` | `60s` | One transaction per step; batches of deletes; state persisted per step. |
| Partition maintenance | `10min` | `5s` | `600s` | Own job kind; advisory lock; `DROP TABLE` of expired partitions (see §3.3: `DETACH PARTITION CONCURRENTLY` is refused while `events_default` exists). |
| Migration | `0` (role) / `15min` recommended | `5s` | `600s` | `openengage migrate` only; never auto-run on every replica. |
| Retention purge | `10min` | `5s` | `60s` | Dry-run counts first; deletes in batches. |

Example request-scoped overrides:

```sql
BEGIN;
SET LOCAL statement_timeout = '5s';
SET LOCAL lock_timeout = '2s';
SET LOCAL idle_in_transaction_session_timeout = '30s';
-- ... ingest micro-batch (>= 50 events): dedupe insert, events insert, dirty-user upsert,
--     journey signal insert ...
COMMIT;
```

### 9.3 Transaction boundary rules (hard constraints)

1. **Ingest:** one transaction per micro-batch of **≥ 50 events** (D13): validate →
   `events.ingest_dedupe` insert (`ON CONFLICT DO NOTHING`) → `events.events` insert (multi-row
   `INSERT`/`COPY`) → distinct dirty-user upsert → `journeys.journey_signals` insert →
   optional jobs. Acknowledge only after `COMMIT`. Never use `UNLOGGED` tables for acknowledged
   events (I1). Keep `synchronous_commit = on` (default).
2. **Identity merge:** identifiers resolve + profiles lock (`FOR UPDATE`, ordered by `user_id`) +
   `merge_log` insert + identifier move + profile updates + dirty-user upsert + audit insert in
   one transaction. `identifiers` PK is the uniqueness guarantee.
3. **Segment evaluation:** claim dirty users with `SKIP LOCKED` → evaluate affected rules per
   user in one indexed pass → diff `segment_membership` → enqueue journey signals → complete
   lease (fenced) in one transaction per batch. Never one query per rule (D11).
4. **Journey transition:** claim waiter/run (lease) → load definition/version → update
   run/waiters → claim `send_ledger` → enqueue delivery job → complete lease in one
   transaction. Excursions to providers never happen here.
5. **Delivery send:** policy gate (suppression → consent → global cap → per-channel cap →
   quiet hours) and cap increments and `send_ledger` transition to `sending` commit **before**
   the provider HTTP call. Provider call is **outside** the transaction. The result update is
   fenced by `lease_id` and expected status.
6. **Provider feedback:** signature verified before any state change; insert `provider_events`
   (dedupe) → update ledger/profile/suppression/caps/journey signals → commit → return 2xx.
   Never return 2xx before durable persist.
7. **Erasure:** one transaction per step; step state persisted in `deletion_request_steps`.
   `destroy_dek` and its key-destruction ledger append are in the same transaction.
8. **Advisory locks:** `pg_advisory_xact_lock(hashtextextended('events.events', 0))` for
   partition maintenance; the constant advisory lock for `audit_log` sequence allocation;
   `pg_advisory_xact_lock` around scheduled reconcile/retention runs to avoid concurrent
   duplicates.
   [Context7 `/websites/postgresql` https://www.postgresql.org/docs/current/functions-admin.html]
9. **Single-tenant scoping:** v0.1 has one organization; queries carry no tenant predicate. Row-level security is not enabled (`OUT_OF_SCOPE_V1` multi-tenancy) in v0.1 (optional later) and does not replace
   application scoping. The isolation test suite is a release gate (I7).
10. **Connection budget:** PostgreSQL default `max_connections` is 100; keep the app pool well
    below it (e.g. 20–40). PgBouncer only at the documented trigger (> 1 app replica or > 50–100
    connections or pool wait p95 > 10 ms). `LISTEN/NOTIFY` requires a direct session, not
    transaction pooling. Default `max_connections` source: 03 §7.1 (Context7 `/websites/postgresql`
    `runtime-config-connection.html`).

---

## 10. DDL smoke test

The DDL was parsed during authoring with `pglast 8.9` (libpg_query, PostgreSQL grammar):
**178 statements parsed successfully** (single-tenant reset: 7 schemas, 44
tables plus the `events_default` partition and bootstrapped daily partitions, 45 `CREATE TABLE`
statements in total, 89 explicit index statements). It was also applied to a fresh **PostgreSQL 18.7**
instance (embedded server binaries, no Docker) and smoke-tested during authoring: apply OK,
schema table counts matched the values below, every partition had 3 indexes, the audit chain
verified, the claim/fence SQL for jobs/waiters/signals/send_ledger/dirty users worked, the
key-destruction and partition drain/attach/drop procedures worked, and the negative CHECK/
UNIQUE tests rejected invalid rows. The commands below are the reproducible acceptance check
for CI and developers.

### 10.1 Apply to a fresh postgres:18 container

```bash
docker run --rm --name oe-pg \
  -e POSTGRES_PASSWORD=openengage \
  -e POSTGRES_DB=openengage \
  -p 5432:5432 \
  -d postgres:18

# wait until ready
until docker exec oe-pg pg_isready -U postgres -d openengage; do sleep 1; done

# apply the DDL (the file has no BEGIN/COMMIT; --single-transaction wraps it)
psql "postgres://postgres:openengage@localhost:5432/openengage" \
  -v ON_ERROR_STOP=1 --single-transaction \
  -f docs/specs/02-database-schema.sql
```

### 10.2 Verify with queries

**All required tables present** (expected: 0 rows):

```sql
WITH expected(schema_name, table_name) AS (
  VALUES
    ('app','users'), ('app','roles'), ('app','api_keys'),
    ('app','audit_log'), ('app','usage_counters'), ('app','limits'), ('app','settings'),
    ('app','idempotency_keys'), ('app','import_jobs'), ('app','import_files'),
    ('app','import_errors'),
    ('identity','profiles'), ('identity','identifiers'), ('identity','merge_log'),
    ('identity','consents'), ('identity','pii_vault'), ('identity','deletion_requests'),
    ('identity','deletion_request_steps'), ('identity','key_destruction_ledger'),
    ('events','events'), ('events','ingest_dedupe'), ('events','event_schemas'),
    ('events','event_quarantine'),
    ('segments','segment_defs'), ('segments','segment_membership'),
    ('segments','segment_dirty_users'), ('segments','segment_runs'), ('segments','segment_snapshots'),
    ('journeys','journey_defs'), ('journeys','journey_revisions'), ('journeys','journey_runs'),
    ('journeys','journey_waiters'), ('journeys','journey_signals'), ('journeys','journey_goals'),
    ('delivery','jobs'), ('delivery','send_ledger'), ('delivery','suppressions'),
    ('delivery','provider_events'), ('delivery','destinations'), ('delivery','templates'),
    ('delivery','outbound_webhook_events'),
    ('analytics','user_daily_features'), ('analytics','segment_counts_daily'), ('analytics','export_jobs')
)
SELECT e.schema_name, e.table_name
FROM expected e
WHERE to_regclass(e.schema_name || '.' || e.table_name) IS NULL;
```

**Table counts per schema** (fresh DB; `events` includes the partitioned parent, the
`events_default` partition, and the 5 daily partitions created for today-1 .. today+3):

```sql
SELECT n.nspname AS schema, count(*) AS tables
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r', 'p')
  AND n.nspname IN ('app','identity','events','segments','journeys','delivery','analytics')
GROUP BY 1
ORDER BY 1;
```

Expected:

```text
 schema   | tables
----------+--------
 analytics |      3
 app       |     11
 delivery  |      7
 events    |     10
 identity  |      8
 journeys  |      6
 segments  |      5
(7 rows)
```

Total: 44 tables (plus the `events_default` partition and the 5 bootstrapped daily partitions; date-dependent).

**Partitions and indexes** (expected: daily partitions for today-1..today+3 plus `events_default`,
each partition with 3 B-tree indexes):

```sql
SELECT c.relname,
       pg_get_expr(c.relpartbound, c.oid) AS bounds,
       pg_total_relation_size(c.oid) AS bytes
FROM pg_class c
JOIN pg_inherits i ON i.inhrelid = c.oid
WHERE i.inhparent = 'events.events'::regclass
ORDER BY c.relname;

SELECT tablename, count(*) AS index_count
FROM pg_indexes
WHERE schemaname = 'events' AND tablename ~ '^events_p[0-9]{8}$'
GROUP BY tablename
ORDER BY tablename;
-- expected: 3 per daily partition (PK + 2 secondary). In a fresh DB the five bootstrapped
-- daily partitions each return index_count = 3; events_default also has 3 indexes.
```

### 10.3 `openengage migrate --check`

```bash
openengage migrate --check --database-url "postgres://postgres:openengage@localhost:5432/openengage"
```

Expected: exit code `0` and output indicating the schema is up to date (all migrations
applied, no drift). Non-zero exit code with a diff when a table, column, index or constraint is
missing/extra (the exact message format is owned by the CLI; the contract is exit code 0 =
match, non-zero = drift). `openengage migrate` applies the migration; `--check` must not mutate
the database.

### 10.4 Cleanup

```bash
docker rm -f oe-pg
```

---

## 11. Cross-document references

| Document | What it owns relative to this schema |
|---|---|
| `docs/specs/00-SPEC-INDEX.md` | Scope lock, canonical field names (`user_id`, `event_id`, `occurred_at`, `received_at`, `segment_id`, `journey_id`, `run_id`, `node_id`, `message_id`, `send_ledger`, `delivery.jobs`), status codes, error format, latency targets (§7), and the canonical table list (§6). This schema conforms to §4 and §6. |
| `docs/specs/01-api-contracts.md` | Exact request/response JSON envelopes, error codes (RFC 9457 Problem Details), headers (`Authorization`, `X-Write-Key`, `Idempotency-Key`, `X-RateLimit-*`, `Retry-After`), pagination (`limit` default 50 max 200 + `cursor` + `next_cursor`), ingest payloads, consent API, merge dry-run/unmerge, erasure API, DSAR export, webhook event payloads (the 9 event types), and the template Liquid subset. The schema fields referenced by that document must use the exact names in `02-database-schema.sql`. |
| `docs/specs/03-migration-and-import.md` | CSV/NDJSON import and export mapping, dry-run/checkpoints/DLQ/parity/rollback. Uses `delivery.jobs.kind = 'import.batch'`, `analytics.export_jobs`, `events.events`, `identity.profiles`, `identity.identifiers`, `identity.pii_vault`; must respect identifier normalization/hashing, blocked placeholder values, `value_limit = 1`, and the no-raw-PII rule. |
| `docs/specs/04-security-and-reliability.md` | Threat model, authn/authz, tenant isolation, API key scopes, PII/key hierarchy and env/KMS configuration (`OPENENGAGE_MASTER_KEY`, `PII_HASH_KEY`, `OPENENGAGE_KDL_DSN`), key-destruction ledger deployment outside the backup set, rate limits/limits registry (`app.limits`, `app.usage_counters`), DLQ/circuit breakers, deletion cascades, backup/restore drill. |
| `docs/specs/06-test-strategy.md` | Contract tests, integration tests against real Postgres, concurrency/chaos tests, migration-parity tests, SDK offline-queue tests, security test matrix and release gates (invariants I1–I8, 0 duplicate logical sends, restore-from-backup canary). |
| `docs/research/audit/FINAL-ACTION-PLAN.md` | Hard constraints reflected here: D11 single-pass dirty-user evaluation, D13 micro-batch ≥50 events/tx, D18 SendPolicyGate vs ActivationPolicyGate, D19 key destruction ledger outside backups, D23 DSAR + 30-day retention default, D24 unmerge scope. |

---

## 12. Open questions / conflicts for the orchestrator

1. **`events.event_quarantine` is an extra table** beyond 00-SPEC-INDEX.md §6. It implements the
   "strict schema → 202 + `errors[]` + quarantine" requirement (FINAL-ACTION-PLAN C12) while
   keeping raw PII out of the database. **RESOLVED:** `events.event_quarantine` is now listed in
   00-SPEC-INDEX.md §6 and is the canonical name everywhere (R2 in 06-reconciliation-log.md).
2. **`message_id` formula**: 03-stack-simplification §3.6 says "`hash(run_id,
   node_id, journey_version)` (equivalently `hash(run, node, user, version)`)". This schema
   follows the exact formula in 00-SPEC-INDEX.md §4 / 03 §3.5:
   `sha256(run_id || ':' || node_id || ':' || journey_version)` (single-tenant; no tenant component).
   For API sends (`POST /v1/messages/send`), 01-api-contracts.md §9.1 defines
   `hex(SHA-256(UTF8("api:" + K)))` where `K` is the `Idempotency-Key` header
   value or `"auto_" + uuidv7` when the header is absent, and `idempotency_key =
   api:<K>`. **RESOLVED** (no change to the DDL comment required; formula is
   consistent with the `delivery.send_ledger` header).
3. **`send_ledger.status` naming**: the 10-value vocabulary requested
   (`queued, sending, accepted, delivered, opened, clicked, bounced, failed, suppressed,
   reconciled`) is implemented. Note that 03 §3.6 describes the initial state as `claimed`;
   this schema uses `queued` for the pre-claim row and `sending` for the claimed/in-flight state.
   **RESOLVED:** all docs use `status` (never `state`) and `status_reason` (never `reason_code`);
   initial status is `queued`.
4. **`freshness_slo` serialization**: the column is `interval` with default `5 seconds`.
   **RESOLVED:** 01-api-contracts.md §3.3 defines the JSON representation as the duration string
   `"5s"` (allowed 1s–1h); 06-test-strategy.md uses `"5s"`.
5. **Key-destruction ledger deployment**: the table is created in `identity` for a single-node
   deploy; production requires a separate database/instance via `OPENENGAGE_KDL_DSN` excluded
   from the backup set. **RESOLVED:** `OPENENGAGE_KDL_DSN` is the single supported variable for
   the ledger store (PostgreSQL DSN; no file-path variant). 04-security-and-reliability.md pins
   the deployment and restore replay; the restore replay SQL is below (§6.4).
6. **Out-of-retention late events**: events older than the retention cutoff are expected to be
   rejected with 422 rather than written to the default partition. **RESOLVED:** the canonical
   01-api-contracts.md code is `event_out_of_retention` (HTTP 422); `event_too_old` is
   registered as an alias in 01 §2.3 pointing to the same condition.
7. **PII hash key rotation**: `PII_HASH_KEY` is a single key in v0.1; rotating it would break
   identifier lookups unless rehashed. Key versioning/rotation is OUT_OF_SCOPE_V1.
   **RESOLVED:** see §5.1 ("PII hash key rotation (final scheme)") and
   04-security-and-reliability.md §4.6/§4.10(b); both documents carry the same rule (no key ring).
8. **`suppressions.recipient_hash`** uses the same keyed HMAC as profile hashes
   (`type | normalized_value`); erasure must capture the hashes before deleting
   profiles so the suppression rows can be verified by the canary. **RESOLVED:** implemented by
   erasure step `block_sends` and verified by the §6.3 canary SQL.

---

## 13. End-to-end traces (schema proof)

### 13.1 Trace (a): two concurrent `identify` merges for the same identifiers

Scenario: Tx A and Tx B arrive simultaneously, both carrying `email = E` (same normalized
hash) with different anonymous ids (`X` in A, `Y` in B), on a database where `E` is not yet
known. A second variant has `E` already owned by profile `P1` while B also carries
`external_id = U` owned by `P2`. Normative app pattern (01 §4.1, §6.4): resolve identifiers,
`INSERT … ON CONFLICT DO NOTHING`, re-read, then lock profiles `FOR UPDATE ORDER BY user_id`.

| Step | Tx A | Tx B | Schema guarantee |
|---|---|---|---|
| 1. Insert own profile row | Inserts `P_a` (new `user_id`), uncommitted | Inserts `P_b` (different generated `user_id`), uncommitted | `identity.profiles` PK `(user_id)`: distinct generated ids never collide; no unique violation, no blocking. |
| 2. Insert email identifier `(email, H(E))` | Speculative insert, uncommitted | Blocks in speculative insertion on the same PK key until A commits/aborts | `identity.identifiers` PK `(identifier_type, value)` is the single serialization point. On A commit, B's `ON CONFLICT DO NOTHING` returns no row — B re-reads and learns the owner is `P_a`. No duplicate identifier, no error abort. |
| 3. Insert anonymous identifier | Inserts `(anonymous_id, X) → P_a` | Inserts `(anonymous_id, Y) → P_b` | Distinct PK keys: both proceed. |
| 4. Detect merge need | Re-read shows A owns `E`, `X`; B's traits (from B's request) are not yet written anywhere durable outside B's transaction | B re-reads: `E` owner is `P_a` (committed). B now runs §5.6 deterministic targeting: `P_a` (email owner) is target; `P_b` is source | Target rule (priority `external_id > email > phone > anonymous_id > device_id`, tie-break oldest `created_at`, then smallest `user_id`) is evaluated **after** the lock-protected re-read, so both transactions compute the same target. |
| 5. Lock + merge | A already holds `P_a`; takes no second lock | `SELECT … WHERE user_id = ANY(ARRAY['P_a','P_b']) ORDER BY user_id FOR UPDATE` — blocks until A commits, then proceeds | Global lock order by `user_id` prevents deadlock; B sees A's committed attributes. |
| 6. Move + provenance | — | One transaction: `merge_log(action='merge', status='applied', source=P_b, target=P_a, snapshots)`; `identifiers` moved `P_b → P_a` (`X` stays, `Y` moves); source-only attributes copied, target wins conflicts; `P_b.status='merged', merged_into='P_a'`; target marked dirty | `CHECK (source_user_id <> target_user_id)`; FK `identifiers.user_id → profiles(user_id) ON DELETE CASCADE` means no identifier can dangle; snapshots carry no raw PII. |
| 7. Acknowledge | `200` with canonical `P_a` (its own write) | `200` with canonical `P_a` (merged view) | Both clients converge on one `user_id`; B's request traits were applied to `P_a` inside B's merge transaction — **no traits lost** (B writes nothing to `P_b` before step 5; its profile row is an empty shell created in the same transaction). |

Variant (pre-existing `P1`, `P2`): the `FOR UPDATE … ORDER BY user_id` lock in step 5 is
taken before any identifier move, so the loser re-reads post-merge state; if the winner
already merged `P1→P2`, the loser's target computation resolves through the merge group and
the second merge is a no-op or a chained merge — never a double-move.

Conflict variant (same `anonymous_id X` claimed with two different emails simultaneously):
the second transaction's identifier insert conflicts with the committed owner and the
claiming email differs, so §5.2 applies: **quarantine, never auto-merge** — one
`merge_log(action='quarantine', status='open')` row, identifier stays with the first owner,
per-record error/`409` per 01. Idempotent outcome: retrying either request after commit
resolves to the same canonical profile (`ON CONFLICT DO NOTHING` + re-read) with no new rows.

Schema verdict: the trace closes with existing constraints (identifiers PK, profiles PK,
`merge_log` CHECK, identifiers FK CASCADE, ordered `FOR UPDATE` locks). No extra unique or
partial index is required; the one normative requirement is the `ON CONFLICT DO NOTHING` +
re-read pattern above (a blind `INSERT` would abort the losing transaction on the PK).

### 13.2 Trace (b): one erasure request, every table touched

Entry: `POST /v1/privacy/erasure` (scope `privacy:erase`) or `DELETE /v1/profiles/{user_id}`
creates `identity.deletion_requests(status='pending', related_user_ids = merge group)`; the
partial unique index on `user_id WHERE status IN ('pending','in_progress')` rejects a second
open request (`409 erasure_in_progress`). One transaction per saga step (§6.2); each step is
idempotent by `deletion_request_steps` PK `(request_id, step_name)`.

| Step | Tables touched (single-instance; no tenant predicate anywhere) | Effect |
|---|---|---|
| 0. Capture (in `block_sends` tx) | read `identity.profiles.email_hash/phone_hash`, `identity.identifiers` | Recipient hashes captured into the step result before any deletion (canary `$2`). |
| 1. `block_sends` | **write** `delivery.suppressions` (PK `(channel, recipient_hash)`, `reason='erasure'`); **update** `journeys.journey_runs` → `cancelled`, `journeys.journey_waiters` → `cancelled/fired_reason='erasure'`, `journeys.journey_signals`, `delivery.outbound_webhook_events` pending rows for the group | Immediate send block; hash-only suppression rows are **retained permanently** (positive canary, §6.3) so re-import cannot resurrect sends. |
| 2. `destroy_dek` (≤60 s) | **update** `identity.pii_vault`: `ciphertext/wrapped_dek/nonce/auth_tag = NULL`, `destroyed_at`, `destroyed_by_request_id` (PK `(user_id)`); **append** `identity.key_destruction_ledger` (`UNIQUE (key_id)`, `ON CONFLICT DO NOTHING`) in the **same transaction**; **update** `identity.deletion_requests.key_destroyed_at` | Crypto-shredding. The ledger lives in the external store (`OPENENGAGE_KDL_DSN`, outside the backup set; §6.4) — the in-DB copy is a dev/replay mirror only. |
| 3. `delete_identity_rows` (hot, ≤5 min) | **delete** `identity.identifiers` (also guaranteed by FK CASCADE from profiles), `identity.consents`, `identity.merge_log` rows referencing the group, `identity.pii_vault` destroyed rows, `segments.segment_membership`, `segments.segment_dirty_users`, `identity.profiles`; update `segments.segment_defs.member_count` | Explicit saga deletes in this order (DEK already destroyed in step 2), so no FK cascade can delete evidence (`app.audit_log`, ledger have no FK and are untouched). |
| 4. `delete_events` | **delete** `events.events` per daily partition: `DELETE … WHERE user_id = ANY($1)` (merge group) | Batched per partition; counts recorded per step. |
| 5. `delete_delivery_rows` | **delete** `delivery.send_ledger` (group), `delivery.provider_events` (by captured hashes/message ids), `journeys.journey_signals`, `journeys.journey_goals`, `journeys.journey_runs` (FK CASCADE removes waiters/goals), `delivery.outbound_webhook_events` (`subject_id = ANY(group)`), clear `delivery.jobs` payloads referencing the group | No rendered bodies exist in job payloads (claim-check only), so clearing references suffices. |
| 6. `delete_analytics_rows` | **delete** `analytics.user_daily_features` (group), `app.usage_counters WHERE user_id = ANY(group)`, user's `analytics.export_jobs` files; recompute affected `analytics.segment_counts_daily` | Aggregates contain no PII; recomputed, not deleted blindly. |
| 7. `destination_delete` | enqueue `Destination.Delete` (signed-webhook no-op / mock in CI) via `delivery.jobs` | Downstream copies deleted asynchronously; job id recorded. |
| 8. `canary_reads` | **read-only** canary queries (§6.3, tenant-free form: `$1 = related_user_ids`, `$2 = recipient_hashes`) over profiles, identifiers, pii_vault, consents, merge_log, events, segment_membership, segment_dirty_users, journey_runs/waiters/signals/goals, send_ledger, provider_events, outbound_webhook_events, user_daily_features, usage_counters — all must return 0; positive check: `delivery.suppressions … reason='erasure'` ≥ 1 | Stored in `deletion_requests.canary_result`; any non-zero fails the step. |
| 9. `audit_bundle` | **append** `app.audit_log` event `profile.erased` (hash-chained, no PII); **update** `identity.deletion_requests` (`audit_bundle`, `completed_at`, `status='completed'`); emit outbound `profile.deleted` | Compliance evidence retained (audit ≥1 year; deletion request/steps retained, no PII). Suppressions and the external ledger are kept forever. |

Backup-restore proof: restoring a pre-erasure backup brings back `pii_vault` ciphertext and
wrapped DEKs, but **not** the external ledger. Before serving traffic the operator replays
the ledger (§6.4): `UPDATE identity.pii_vault SET ciphertext=NULL, wrapped_dek=NULL, … FROM
identity.key_destruction_ledger l WHERE v.key_id = l.key_id AND (v.destroyed_at IS NULL OR
v.destroyed_at < l.destroyed_at)` (keyed by `key_id` alone — no tenant join), marks rows
`applied_at`, then runs the §6.3 canaries. Restored PII is unreadable; the CI acceptance test
(create → erase → back up → restore → replay → canary empty + decrypt fails) is the release
gate (06-test-strategy INT/SEC canary). Pseudonymous residual ids in backups expire with the
30-day raw retention; only suppression hashes persist by design.

Schema verdict: the trace closes. The two load-bearing constraints are
`identity.key_destruction_ledger UNIQUE (key_id)` (idempotent DEK destruction + replay join)
and `deletion_requests` partial unique on `user_id` (one open saga). No FK deletes
`app.audit_log` or the ledger as a side effect (`merge_log` self-FK and replay FK are
`ON DELETE NO ACTION`; identifiers CASCADE fires only at explicit step-3 profile deletion,
after step-2 destruction).

## Dashboard parity additions (2026-12-29)

- `identity.profiles.tags text[]` (default `{}`, max 50 entries, no NULL
  entries) stores the additive deduplicated operator tag set; erasure deletes
  the profile row and therefore its tags.
- `app.limits.version integer` (`>= 1`) provides optimistic concurrency for
  owner-console ingestion limit overrides audited as `limit.updated`.
- `delivery.operator_dispositions` keyed by `(source, record_id)` records the
  bounded nonblank reason, actor, original status and timestamp for discarded
  webhook/send terminal items without mutating original history.
