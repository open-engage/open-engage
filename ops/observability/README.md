# Observability fixtures (OBS-001)

Checked-in dashboard, alert and SLO-gate definitions backing
`docs/engineering/specifications/observability.md` §6–§8. They are declarative
definitions for a deployment's monitoring system. They do not provide a test
runner or verify alerts against a live monitoring service. The repository policy
keeps only lightweight unit tests; performance and recovery objectives require
current deployment-specific evidence.

## Files

- `dashboards.json` — seven area dashboards (ingest/commit, storage lifecycle,
  delivery/workflows, segments/search/analytics, privacy/security,
  resources/fairness, shards mode 4).
- `alerts.json` — alert definitions with metric, selector, aggregation,
  comparator, threshold, `for_seconds`, severity, owner, runbook link and spec
  reference.
- `slos.json` — eleven SLO gates. Objectives are `null` pending measurement
  (`pending_measurement`) except the erasure historical targets (key destroy
  ≤ 60 s, full saga ≤ 24 h).

## Readiness and `degraded`

- `/up` and `/healthz` are liveness: process responsiveness only, no DB query,
  never gated on PostgreSQL.
- `/readyz` fails (503 `not_ready`) when PostgreSQL or migrations fail, or when
  a worker loop (or compaction loop) required by the active role has no
  successful pass in the last 60 seconds.
- Background job lag (compaction, retention, delivery backlog, analytics
  backfill) does **not** flip readiness; it alerts through `alerts.json`.
- Non-critical sub-checks are reported as `degraded` in the readiness JSON
  without failing readiness. In the current single-process build the
  `analytics` role reports `degraded: ["analytics"]` because no analytics tick
  loop runs yet.
- Role checks: `serve-api` requires postgres + migrations; `worker` adds
  worker freshness; `compaction` adds the compaction loop beat; `analytics`
  reports postgres + migrations and the degraded analytics sub-check;
  `all-in-one` includes workers and compaction.
- Worker freshness gauges (`openengage_worker_freshness_seconds`,
  `openengage_worker_heartbeat_timestamp`) are emitted per enabled loop for the
  active process. Heartbeats are in-process and reset on restart.

## Threshold labels

Thresholds marked `[A]` in `alerts.json`/`slos.json` are proposed defaults and
remain unverified until supported by current deployment-specific evidence;
`[H]` marks historical and `[V]` marks verified repository defaults. Operators
may override thresholds in their monitoring system.
`denominator_metric` marks ratio rules and `quantile` marks
`histogram_quantile` rules.

## Residuals

- Trace context is W3C-compatible and no-op by default; there is no bundled
  OTLP exporter or sampler wiring in this build, and job/outbound request
  schemas do not yet persist trace context.
- DB pool acquire latency, transaction retry and some pool timeout families are
  zero-filled; global sqlx pool acquire/retry hooks are not installed.
- Projection refresh loops do not exist yet, so refresh histograms/failures are
  zero-filled; watermark lag gauges are computed from persisted projections.
- Search is not implemented: search lag/segment/query-failure families are
  zero-filled.
- Mode 4 shard and migration metrics are referenced by alert/dashboard fixtures
  but not emitted in the single-shard build.
- Retention deleted-row/reclaimed-byte counters, erasure key-destroy duration
  and canary failures are zero-filled where the underlying outcome is not yet
  persisted/instrumented.
- Single-org mode: `openengage_ingest_tenant_events_total` is not emitted.
- Webhook outcome label uses `provider="webhook"` and bounded statuses; legacy
  per-destination labels are removed.
- Cross-tenant/SSRF rejections have no dedicated metric; the security alert
  uses the bounded forbidden problem-response counter as a residual proxy.
