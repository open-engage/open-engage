# Erasure completion boundary and verification (LIFE-003)

The resumable deletion saga (`identity.deletion_requests` /
`identity.deletion_request_steps`) covers hot rows, vault key destruction,
immutable block rewrites, derived search segments/projections, export files,
delivery/journey rows and remote connector/channel removal requests with
fencing and durable evidence (`ops.erasure_evidence`).

## Verification gate

Completion (`audit_bundle` -> `identity.deletion_requests.status = completed`)
requires the `canary_reads` step to pass all scanners:

- hot-table canary counts (rows, blocks/search/projections/exports/vault)
- visible block scan (`scan_visible_blocks_for_subjects`) = 0 subject rows
- visible search segment scan (`verify_subjects_absent`) = 0 subject docs
- pending/claimed erasure targets = 0
- existing export files = 0
- PII vault unreadable/key destroyed

Any failure is recorded as `verification_failed` evidence, logged as an error
and keeps the request incomplete/retryable; a later attempt resumes from the
failed step (idempotent, double completion safe). Audit bundle includes
per-step evidence digests, remote provider capability snapshots
(`remote_deletion`/`idempotency_keys`/`receipts`, honest Unknown for
unverified providers) and the completion boundary statement.

## Completion boundary (OQ-18 parametric)

- Application-visible data: no readable subject data in rows, blocks, search
  segments, projections, exports or caches after the verification gate passes;
  readers only see retired/rewritten generations after manifest visibility
  commit.
- Backups/WAL archives: pre-erasure backups may still contain subject data
  until they expire under the backup retention policy (policy wording per
  OQ-18; after restore, re-run erasure before serving affected data, following
  the backup and restore runbook. The repository does not verify this with an
  automated restore harness.
- Remote providers: deletion requests are issued where capability is
  supported; unsupported/unknown capabilities are recorded honestly and never
  reported as erased. Deletion responses are bounded by provider behavior.
- Late events/imports/replays: durable `identity.erased_subjects` tombstones
  block re-ingestion, backfill, projection/search materialization and identity
  merges from resurrecting erased subjects.
- SLA: parametric until OQ-18 is decided; existing hot-table target <= 5 min
  and full saga <= 24 h remain schema targets, not new guarantees.
