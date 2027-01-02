# Legacy worker/queue removal checklist (LEG-002)

Pre-release cutover complete: the application registers only the durable
runtime/queue adapters for segments, journeys, delivery, connectors, imports,
privacy, projections and partition maintenance. All per-subsystem rollout flags
and the `legacy_drain` tooling module were removed. Durable adapters bridge any
remaining legacy queue rows idempotently on each tick before claiming work.

Queues bridged/reclaimed by the canonical adapters: `delivery.jobs`,
`delivery.outbound_webhook_events`, `delivery.connector_deliveries`,
`app.import_jobs`, `segments.segment_dirty_users`,
`identity.deletion_request_steps`, `journeys.journey_signals`.

Remaining staged schema/history cleanup (LEG-002/LEG-004 deprecation window):
obsolete queue tables and legacy library enum branches used only by the
differential/oracle test suites are still present in the baseline schema and
engine modules. New code must not add callers to the legacy enum branches;
production wiring uses the canonical durable variants.
