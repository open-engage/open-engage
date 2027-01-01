# Retention lifecycle operator runbook

Retention is a first-class storage subsystem (`crates/storage/src/retention.rs`,
`ops.retention_*` tables) driven by leased, fenced lifecycle jobs in the
maintenance/security worker tick. This runbook covers the config model,
projection/block expiry, safe deletion rules, backup interactions and evidence.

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

## Lifecycle jobs

Jobs are enqueued per `(data_class, window)` as durable `ops.retention_jobs`
rows with leases and fencing tokens (`claim`, heartbeat, verify-lease before
every mutating transaction). Execution is bounded (`batch_rows`,
`max_batches_per_job`, `max_jobs_per_run`, statement/lock timeouts) and
resumable through persisted cursors (`raw` partitions, `blocks` windows,
projection batches, exports, etc.). Dry-run mode only counts candidates; real
mode writes deletion ledger rows and audit evidence.

Safety guards block or defer deletion with explicit reasons: `legal_hold`
(including subject/window holds), `erasure` (an open erasure request overlaps),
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
documentation lives in `docs/operations/backup-restore-runbook.md`. Do not
treat backup deletion as part of retention jobs.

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
