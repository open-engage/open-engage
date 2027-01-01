# Legacy worker/queue removal checklist (LEG-002)

Tooling: `open_engage_storage::legacy_drain::legacy_drain_report` and
`require_legacy_queues_drained` (fails loudly with
`legacy_queues_not_drained: ...` while any legacy queue has pending/in-flight
rows); `legacy_writers_disabled_from` verifies no legacy runtime flag is
enabled in the process.

Queues covered: `delivery.jobs`, `delivery.outbound_webhook_events`,
`delivery.connector_deliveries`, `app.import_jobs`,
`segments.segment_dirty_users`, `identity.deletion_request_steps`.

Removal sequence per subsystem:
1. PROD-003 parity gate passed and unified runtime flags enabled (unified
   adapters/bridges drained: `delivery_bridge`, `connector_bridge`,
   `ops.tasks`, `ops.outbox` empty of bridged legacy work).
2. `require_legacy_queues_drained` returns drained=true; legacy writers
   disabled according to `legacy_writers_disabled_from`.
3. Remove legacy in-process worker loops/registrations and update readiness to
   unified runtime heartbeats (app.rs workers/readiness).
4. Drop obsolete queue tables/columns/functions via the single baseline chain
   after deprecation window; preserve compliance ledger/history tables.
5. CI guards reject reintroduced legacy queue symbols.

Status: tooling and procedure landed in code-first pass; legacy worker loops
and table drops remain staged for the deprecation-window cutover once the
final unified-runtime flag cutover and drain evidence run (no legacy writers
are dropped while rollback defaults still select the legacy path).
