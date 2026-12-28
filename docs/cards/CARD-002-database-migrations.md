# CARD-002 — Database schema & migrations (stock PostgreSQL 18)

## Header

| Field | Value |
|---|---|
| ID | CARD-002 |
| Title | Database schema & migrations (stock PG18, partition maintenance) |
| Priority | P0 |
| Target packages | `crates/migrators`, `crates/storage` |
| Depends on | CARD-001 |
| Status | READY |

## Outcome

Stock PostgreSQL 18 (18.7 pin), one database, schemas
`app, identity, events, segments, journeys, delivery, analytics`. `openengage
migrate --up|--down|--status` applies DDL transactionally under an advisory
lock. Daily-partitioned `events.events` (PK `(occurred_at,event_id)`, PK + 2
B-tree indexes only) maintained by an app worker job — no required extensions.
In scope: schema, migrations, partition maintenance, retention drop. Out of
scope: any tenant column/table, any required extension (pg_cron/pg_partman/
pg_duckdb/pgmq banned), River/pg-boss.

## Contracts

- Tables/enums exactly as 06 §0/§4 (per current 02 DDL, single-org):
  `app.users`, `app.roles(user_id PK, role owner|admin|member — creator-role
  ceilings only, §06 §3.4)`, `app.api_keys(status active|revoked, scopes⊆{5 scopes}, expires_at)`,
  `app.audit_log(seq PK, entry_id, event_type, actor_type/id, subject_type/id,
  payload, prev_hash, entry_hash, created_at)`, `app.usage_counters
  (counter_key,bucket_kind 1s|1m|1h,bucket_start,shard 0..99,user_id,value,expires_at)`,
  `app.limits, app.settings, app.idempotency_keys`,
  `app.import_jobs/import_files/import_errors`;
  `identity.profiles(status active|merged|erased)`, `identity.identifiers`,
  `identity.merge_log`, `identity.consents(channel email|sms|webhook)`,
  `identity.deletion_requests/steps`, `identity.pii_vault`,
  `identity.key_destruction_ledger`;
  `events.events/ingest_dedupe/event_schemas/event_quarantine`;
  `segments.segment_defs/membership/dirty_users/runs/snapshots`;
  `journeys.journey_defs/revisions/runs/waiters/signals/goals`;
  `delivery.jobs(status pending|processing|completed|failed|dead)`,
  `delivery.send_ledger(status §0 ten values)`, `delivery.suppressions`,
  `delivery.provider_events`, `delivery.destinations(type=webhook only)`,
  `delivery.templates`, `delivery.outbound_webhook_events`;
  `analytics.user_daily_features/segment_counts_daily/export_jobs`.
- Claim SQL (owned here, used by all workers): `FOR UPDATE SKIP LOCKED` on
  `delivery.jobs` filtered `(status IN (pending,failed) AND due_at<=clock_timestamp())`,
  set `lease_id,lease_until`, `attempt=attempt+1`; every complete/fail guarded
  by `lease_id`+`status='processing'`; expired-lease sweeper requeues
  `processing` past `lease_until` to `failed` with `due_at=clock_timestamp()`.
- Partitions: `events_pYYYYMMDD` covering UTC day `[00:00,+1d)`; maintenance
  ensures `[today, today+3]`, holds
  `pg_advisory_xact_lock(hashtextextended('events.events',0))`; retention in
  CARD-010 uses `DROP TABLE` per partition (default partition must not block it —
  if kept, it stays empty; verify in INT-004/005).
- Expired-key support: `app.api_keys.expires_at` nullable; auth check
  `expires_at<=clock_timestamp()` → revoked-equivalent 401 (CARD-010).

## Edge Cases & Failure Modes

- Concurrent `migrate --up` ×2: second waits on advisory lock, exits 0.
- `serve`/`api`/`worker` on unmigrated DB: readyz 503, `/v1/*` 503, zero DDL.
- Partition boundary at UTC midnight; maintenance idempotent ×2, concurrent ×2.
- Down-migration to 0 drops all app tables; up fingerprint == baseline.

## Security & Privacy Controls

- No raw PII columns in `profiles/events` (hashes + `pii_ref` only; CARD-004).
- App role timeouts: `statement 30s` default / per-workload `SET LOCAL`
  (`5s` ingest), `lock_timeout 5s/2s`, `idle_in_transaction 60s/30s` (INT-017).
- Master/hash keys never stored in DB; KDL table may live in that DB here but
  production DSN must point outside main backup set (CARD-010/016).

## Mandatory Real Tests

INT-001, INT-002, INT-003, INT-004, INT-006, INT-007, INT-111,
CONC-017, CONC-020
(+ INT-005/INT-103 retention paths owned with CARD-010; run them here too).

## Definition of Done (DoD)

- [ ] INT-001: table/index/status-CHECK inventory == §Contracts; **zero**
      tenant columns (`information_schema` grep == 0, INT-111).
- [ ] INT-002 down/up fingerprint stable; concurrent migrate exits 0/0.
- [ ] INT-004 partitions correct at boundaries; default partition 0 rows.
- [ ] `pg_extension` contains none of the banned extensions.
- [ ] All Mandatory Real Tests pass in CI `integration`, linked.
