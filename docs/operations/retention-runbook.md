# Retention lifecycle operator runbook

Retention is a first-class storage subsystem (`crates/storage/src/retention.rs`,
`ops.retention_*` tables) driven by leased, fenced lifecycle jobs. The
60-second lifecycle poll is registered for compaction and all-in-one
process roles. This runbook covers the config model,
projection/block expiry, safe deletion rules, backup interactions and evidence.

Scheduled lifecycle work is disabled unless
`OPENENGAGE_RETENTION_ENABLED=true`. When enabled,
`OPENENGAGE_RETENTION_DRY_RUN` defaults to `true`, so it only records
candidate counts. Scheduled deletion requires both
`OPENENGAGE_RETENTION_ENABLED=true` and
`OPENENGAGE_RETENTION_DRY_RUN=false`. The authorized
`POST /v1/privacy/retention/purge` operator endpoint uses the same lifecycle
path and policy/legal-hold guards; its request-level `dry_run` selects preview
or execution independently of the scheduled-worker enable flag.

## Data classes and policy configuration

Twenty canonical classes are persisted in `ops.retention_policies` with
`retention_seconds`, mechanism, enabled flag and updater audit fields
(`DataClass::ALL`): raw event partitions, event blocks, ingest dedupe, outbox/
signals, durable tasks, journey state, database metrics, analytics rollups/
projections, search segments, delivery ledgers, provider events, deliveries,
imports, exports, audit log, deletion tombstones, session/auth, integration
ledger and temporary storage. Defaults are provisional, configurable and
bounded; validation rejects negative/zero values and enforces floor/max rules
(e.g. event blocks/search segments at least 7 days, projections/rollups at
least 7 days, tombstones never shorter than audit log). Projection definitions
may specify `retention_days`; the projections batch step uses that per-definition
window when present and otherwise the class cutoff.

Policies are loaded/validated by `validate_policy_set`; invalid config fails
loudly with `retention.invalid_*` codes. Changes are audited via the existing
ops audit tables (`updated_by`, `updated_at`).

Use the owner/admin API to inspect and change policy or legal holds. Do not
write `ops.retention_policies` or `ops.legal_holds` directly: the API validates
the complete policy set, records the actor in the audit log, and serializes
policy changes with active purge jobs.

```sh
curl -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  "$OPENENGAGE_URL/v1/privacy/retention/policies"

curl -X PUT -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H 'Content-Type: application/json' \
  "$OPENENGAGE_URL/v1/privacy/retention/policies/raw_events" \
  -d '{"retention_seconds":2592000,"min_retention_seconds":604800,"mechanism":"partition_drop","enabled":true}'

curl -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  "$OPENENGAGE_URL/v1/privacy/retention/legal-holds"

curl -X POST -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H 'Content-Type: application/json' \
  "$OPENENGAGE_URL/v1/privacy/retention/legal-holds" \
  -d '{"data_class":"raw_events","reason":"case reference and retention basis"}'

curl -X POST -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  "$OPENENGAGE_URL/v1/privacy/retention/legal-holds/<hold-uuid>/release"
```

Policy writes return `409 retention.policy_update_active_job` while a live job
for that class holds a lease. Retry after the job completes; do not force the
change with SQL. Send `"data_class":"*"` to create a global legal hold.
Subject and time-window fields are retained as audit context. Retention jobs
currently enforce holds at data-class granularity, so any active hold pauses
automatic purge for its data class (and `"*"` pauses every class) until an
audited release. Each explicit preview request records a fresh current-window
result, including when a scheduled dry-run already completed that window.
Execution must include the preview response's `run_id` as `preview_run_id`. It is
bound to the requesting actor and exact persisted policy snapshot, expires after
15 minutes, and can be consumed once. A policy change detected during request
validation returns 409; generate a fresh preview before retrying. The worker
rechecks the complete policy snapshot immediately before each destructive
batch, so a policy change after validation defers that class without deleting
data.

Raw-event retention is seeded to 30 whole days in `ops.retention_policies` and
must remain between 7 and 90 days. Ingestion, imports, product validation and
expiry all read that row. There is no separate raw-event retention environment
override.

## Lifecycle jobs

Jobs are enqueued per `(data_class, window)` as durable `ops.retention_jobs`
rows with leases and fencing tokens (`claim`, heartbeat, verify-lease before
every mutating transaction). Execution is bounded (`batch_rows`,
`max_batches_per_job`, `max_jobs_per_run`, statement/lock timeouts) and
resumable through persisted cursors (`raw` partitions, `blocks` windows,
projection batches, exports, etc.). Dry-run mode only counts candidates; real
mode writes deletion ledger rows and audit evidence.

Safety guards block or defer deletion with explicit reasons: `legal_hold`
(including class-wide handling of holds with subject/window metadata),
`erasure` (an open erasure request overlaps),
`policy_disabled`, `manual`, `active_compaction`, `blocks_present`, and
`partition_held`. Skipped units are tracked per job cursor (`skipped` map) and
the batch retries on later ticks instead of silently dropping work.

## Block manifest expiry

Blocks expire only past the policy cutoff and via manifest states:
`ready -> retiring -> deleted` (`events.event_blocks` + `events.block_manifest`
generations). A block is never hard-deleted while it is still visible in the
latest manifest generation, referenced by active compaction jobs, or inside an
active segment/erasure hold window. Cleanup clears block bytes and records a
deletion ledger entry; no second copy of block metadata is created.

## Expired data unreachability

Readers honor manifest visibility and partition/row deletion, so expired
partitions, blocks, projection buckets, search segments, dedupe rows, delivery/
export artefacts are unreachable through application queries and exports as
soon as the corresponding batch commits. Search segment tables are handled when
present; absent search tables are reported as `search_tables_absent` instead of
failing retention for other classes.

## Backup and restore interactions

Retention deletes only from the live database/filesystem. Expired data may
still exist in older backups/WAL archives until those backups expire under the
backup policy; a restore brings back data as of the backup timestamp, so
retention must be re-run or the restored policy honored. Backup/restore drill
documentation lives in `docs/operations/backup-restore-runbook.md`. Record any
manual restore verification with the operator recovery record; this repository
does not provide an automated restore-drill harness. Do not treat backup
deletion as part of retention jobs.

## Audit, export and delivery retention

Audit log entries required for compliance/erasure evidence are retained at
least as long as deletion tombstones and are never deleted by erasure jobs;
their retention window is operator-configurable within legal floors. Export
jobs are removed with their files (path-validated inside `OPENENGAGE_EXPORT_DIR`
and unlinked), and delivery ledgers/provider events follow their own classes
and legal floors; integration ledger cleanup honors disposition/replay
evidence as implemented by INT-001.

## Observability and alerting

`/metrics` exposes per-class retention job pending/deleted/reclaimed/failed/
lag/dry-run/blocked families plus disk headroom/used ratio; alerts in
`ops/alerts` fire on failed/backlog retention. Fencing rejections use the
shared lease/fencing metrics. Deletion ledger rows (`ops.retention_deletions`)
provide queryable audit evidence for compliance exports.
