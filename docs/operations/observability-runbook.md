# Observability alert runbook

Use these checks before restarting a process or retrying a destructive action.
Metrics may be aggregated and cached; never infer customer-level state from a
metric label. Escalate persistence or suspected data-integrity problems to the
database owner and preserve logs and audit records.

## DB unavailable

Check `/readyz`, PostgreSQL reachability, connection saturation and the app's
sanitized `db.query` failures. If PostgreSQL is reachable but readiness remains
degraded, inspect migration status. Follow the [backup and restore runbook](backup-restore-runbook.md)
only when recovery or restore is required.

## Metrics snapshot stale

Check `openengage_metrics_snapshot_age_seconds` and
`openengage_metrics_snapshot_stale`. When stale is `1`, do not rely on cached
DB gauges such as `openengage_db_up`; inspect `/readyz` and application query
logs directly. A 503 from `/metrics` means no usable snapshot is available.

## Ingest errors

Compare ingest 5xx rate with acknowledgement latency and PostgreSQL pool
acquisition. Confirm callers distinguish accepted, duplicate and rejected
receipts before retrying; use the receipt idempotency contract to prevent
duplicate writes.

## Disk headroom

Check the configured data and export filesystems, free bytes and compaction
reserve. Pause nonessential bulk work and follow the
[compaction pressure runbook](compaction-pressure-runbook.md). Do not remove
block files or partitions manually.

## Compaction lag

Inspect due windows, active leases, deferred reason and free-space reserve.
Follow the [compaction pressure runbook](compaction-pressure-runbook.md) before
changing concurrency or reserve settings.

## Retention lag

Inspect pending age, policy enabled state, dry-run mode and lease health. Use
the audited owner/admin API described in the [retention runbook](retention-runbook.md);
do not update policy tables directly.

## Retention blocked

Inspect each job's reason and relevant legal hold, erasure, active compaction or
policy guard. Resolve the underlying condition through the audited operator
path in the [retention runbook](retention-runbook.md); never bypass the guard.

## Worker stale

Check the worker process, PostgreSQL connectivity, task backlog and recent
terminal errors. Follow the [queue backlog runbook](queue-backlog-runbook.md)
before replaying or reclaiming jobs.

## Dead jobs

Inspect dead-letter reason, attempts and fencing state. Correct the underlying
failure before an audited replay; see the
[queue backlog runbook](queue-backlog-runbook.md).

## Failure spike

Group failures by bounded operation and code, then inspect worker and pool
health. Avoid retry storms; use the [queue backlog runbook](queue-backlog-runbook.md)
for durable work.

## Queue saturation

Check queue depth, oldest age, worker freshness and admission deferrals. Reduce
new bulk load or restore worker capacity; follow the
[queue backlog runbook](queue-backlog-runbook.md).

## Pool saturation

Check configured pool budgets, PostgreSQL available slots, acquire timeouts and
long transactions. Reduce admitted concurrency before raising connection caps.

## Segment lag

Inspect dirty-task age, durable task leases and segment evaluation failures.
Use the [segmentation operations guide](segmentation-cutover.md) for rebuild and
reconciliation procedures.

## Projection lag

Check projection worker freshness, watermark progress and PostgreSQL errors.
Confirm source data remains available before restarting or rebuilding a
projection.

## Search lag

Check segment build state, source window coverage and checksum failures. Search
segments are derived; follow the [segmentation operations guide](segmentation-cutover.md)
before rebuilding indexes.

## Provider errors

Group by provider and bounded error code, check credentials and rate limits, and
inspect delivery backlog. Keep credentials and payloads out of logs; use the
[queue backlog runbook](queue-backlog-runbook.md) for replay decisions.

## Unknown side effects

Do not blindly resend. Inspect the side-effect ledger and provider receipt or
reconciliation evidence, then resolve through the audited delivery workflow.

## Erasure open

Inspect the erasure request and per-step status. Retry only fenced, idempotent
steps and preserve audit evidence; see the
[erasure completion boundary](erasure-completion-boundary.md).

## Key destroy

Verify key-destruction ledger state and KDL reachability without exposing key
material. Escalate inconsistent state to security; do not recreate or export a
destroyed key.

## Canary failure

Stop automated completion, inspect the failed canary and affected step, and
follow the [security incident runbook](security-incident-runbook.md).

## KDL unavailable

Check the configured key-ledger dependency and network health. Keep erasure
steps pending until key destruction can be verified; do not treat an outage as
successful destruction.

## Audit chain

Preserve the affected audit range and verification output. Restrict further
admin changes while investigating and follow the
[security incident runbook](security-incident-runbook.md).

## Auth throttle

Check whether throttling is concentrated by prefix and whether it follows a
known operator action. Keep limits in place while investigating; do not log
credential values.

## Cross tenant rejections

Treat a sudden increase as a security signal. Preserve request IDs and bounded
route metadata, then follow the
[security incident runbook](security-incident-runbook.md).

## Shard migration

Check migration state, lag and routing barrier before resuming. Follow the
[upgrade and rollback runbook](upgrade-rollback-runbook.md); do not manually
change shard ownership.

## Restore evidence

After an operator performs a restore using the
[backup and restore runbook](backup-restore-runbook.md), record the backup
identity, recovery point, verification outcome and elapsed time in the
deployment's change or incident record. This repository has no restore-drill
harness; RPO and RTO remain unverified until current operator evidence exists.
