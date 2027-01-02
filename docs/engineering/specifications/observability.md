# Observability specification

Status: **Recommended** (ADR-021). Every subsystem spec defines its own metrics/logs/alerts;
this document owns the shared conventions, readiness semantics, SLO gates and operator
surface. Performance, capacity, and restore objectives below are unverified unless the
deployment owner has current direct evidence. This repository does not maintain benchmark,
load, fault-injection, or restore-drill harnesses.

Evidence labels: **[V]** verified in repo, **[H]** historical measurement, **[C]** calculated,
**[M]** modelled, **[A]** assumption, **[U]** unresolved.

## 1. Principles and existing surface

- **Loud failures, not empty data** (INV-R4): metric/endpoint failures surface as errors,
  `openengage_db_up 0` [V], or unavailable state, never silent zero counts.
- **Low cardinality:** no customer/user/email/job UUID labels on Prometheus metrics. Labels
  are bounded enums (`role`, `kind`, `status`, `reason`, `queue`, `provider`, `shard`).
  Tenant label only in shared mode with a bounded operator-approvable tenant set (or usage
  counters in a separate per-tenant table exposed via admin API), never unbounded IDs.
- **No PII/secrets** in metrics, logs, traces or labels; subject ids hashed/pseudonymous.
- Existing `/metrics` Prometheus exposition [V], requires `read` scope unless
  `OPENENGAGE_METRICS_PUBLIC=true` [V]; existing metric families include
  `openengage_ingest_requests_total`, `openengage_ingest_events_total`,
  `openengage_ingest_ack_duration_seconds`, `openengage_profile_read_duration_seconds`,
  `openengage_segment_*`, `openengage_journey_*`, `openengage_outbox_lag_seconds`,
  `openengage_jobs_pending`, `openengage_jobs_dead`, `openengage_events_partition_bytes`,
  `openengage_disk_growth_bytes_per_day`, `openengage_restore_drill_duration_seconds`,
  `openengage_postgres_dead_tuples`, `openengage_provider_errors_total`,
  `openengage_webhook_deliveries_total`, `openengage_send_ledger_total`,
  `openengage_erasure_duration_seconds`, `openengage_import_*`, `openengage_build_info`,
  `openengage_db_up` [V `metrics.rs`]. New metrics below extend the same `openengage_`
  namespace; existing names are preserved during migration.
- DB-backed exposition is refreshed single-flight at most once per 15 seconds.
  Concurrent scrapes receive the last complete snapshot without waiting behind
  the query batch; one refresh is bounded to 5 seconds and cached data is served
  for up to 60 seconds while refresh recovers. If no usable snapshot exists, the
  endpoint returns 503. Runtime and DB gauges share the same snapshot lifetime.
  `openengage_metrics_snapshot_age_seconds` and
  `openengage_metrics_snapshot_stale` report cache age and whether it exceeds
  the 15-second refresh interval; alerts should treat DB gauges as stale when
  this marker is `1`.
  Release scrape configurations should use 15 seconds or longer; shorter
  intervals may receive the same cached snapshot for up to 15 seconds.

## 2. Metric catalogue (required families)

| Area | Metrics | Type | Labels |
| --- | --- | --- | --- |
| Ingest | `openengage_ingest_events_total` (accepted/duplicate/rejected via `outcome`), `openengage_ingest_requests_total{status}`, `openengage_ingest_bytes_total`, `openengage_ingest_ack_duration_seconds` (commit + receipt), `openengage_ingest_duplicates_total{reason}`, `openengage_ingest_rejected_total{reason}`, `openengage_ingest_inflight`, `openengage_ingest_tenant_events_total` (usage table or shared-mode only) | counter/hist/gauge | outcome, reason, status |
| Database / commit | `openengage_db_commit_latency_seconds{role}`, `openengage_db_wal_bytes_total`, `openengage_db_transaction_retries_total{reason}`, `openengage_db_pool_connections{role,state}`, `openengage_db_pool_acquire_seconds{role}`, `openengage_db_pool_acquire_timeouts_total{role}`, `openengage_db_up` [V] | hist/counter/gauge | role |
| Queues | `openengage_queue_depth{queue}`, `openengage_queue_bytes{queue}`, `openengage_queue_oldest_age_seconds{queue}`, `openengage_queue_rejected_total{queue,reason}`, `openengage_outbox_lag_seconds` [V] | gauge/counter | queue |
| Workers | `openengage_worker_freshness_seconds{role}`, `openengage_worker_heartbeat_timestamp{role}`, `openengage_jobs_pending` [V], `openengage_jobs_dead` [V], `openengage_leases_expired_total{role}`, `openengage_fencing_rejections_total{role}` | gauge/counter | role |
| Segments | `openengage_segment_membership_delay_seconds`, `openengage_segment_dirty_backlog_age_seconds`, `openengage_segment_dirty_users_pending`, `openengage_segment_rule_eval_duration_seconds`, `openengage_segment_sweep_duration_seconds`, `openengage_segment_snapshot_age_seconds` [V subset] | hist/gauge | — |
| Projections / analytics | `openengage_projection_watermark_lag_seconds{projection}`, `openengage_projection_refresh_duration_seconds{projection}`, `openengage_projection_failures_total{projection}`, `openengage_analytics_query_duration_seconds{kind}`, `openengage_analytics_memory_bytes{kind}`, `openengage_analytics_queries_failed_total{reason}` | gauge/hist/counter | projection/kind |
| Search | `openengage_search_index_lag_seconds`, `openengage_search_segment_build_duration_seconds`, `openengage_search_segments_total{state}`, `openengage_search_queries_failed_total{reason}` | gauge/hist/counter | — |
| Compaction | `openengage_compaction_jobs_pending{kind}`, `openengage_compaction_job_duration_seconds{kind,phase}`, `openengage_compaction_lag_seconds`, `openengage_compaction_windows_unsealed`, `openengage_compaction_input_bytes_total`, `openengage_compaction_output_bytes_total`, `openengage_compaction_wal_bytes_total`, `openengage_compaction_temp_bytes_peak`, `openengage_compaction_amplification_ratio{kind}`, `openengage_reseal_total`, `openengage_late_rows_uncompacted`, `openengage_compaction_deferred_total{reason}`, `openengage_blocks_by_level{level}` | gauge/counter | kind/level |
| Retention / disk | `openengage_retention_jobs_pending{data_class}`, `openengage_retention_deleted_rows_total{data_class}`, `openengage_retention_reclaimed_bytes_total{data_class}`, `openengage_retention_lag_seconds{data_class}`, `openengage_retention_blocked_total{reason}`, `openengage_disk_headroom_bytes`, `openengage_disk_used_ratio`, `openengage_events_partition_bytes` [V], `openengage_disk_growth_bytes_per_day` [V] | gauge/counter | data_class/reason |
| Delivery / providers | `openengage_outbox_lag_seconds` [V], `openengage_delivery_handoff_duration_seconds` [V], `openengage_provider_errors_total{provider,kind}` [V], `openengage_webhook_deliveries_total{provider,outcome}` [V], `openengage_send_ledger_total{status}` [V], `openengage_side_effects_unknown_total{provider}` | counter/hist | provider/kind |
| Erasure | `openengage_erasure_requests_open{status}`, `openengage_erasure_step_duration_seconds{step}`, `openengage_erasure_failed_total{step}`, `openengage_erasure_targets_pending{kind}`, `openengage_erasure_key_destroy_seconds`, `openengage_erasure_canary_failures_total`, `openengage_erasure_duration_seconds` [V] | gauge/hist/counter | step/kind |
| Resources | `openengage_process_rss_bytes{role}`, `openengage_datafusion_memory_bytes{kind}`, `openengage_fairness_wait_seconds{role}`, `openengage_admission_in_flight{work_class}`, `openengage_admission_deferred_total{work_class,reason}`, `openengage_query_cancellations_total{role,reason}` | gauge/counter | role/work_class |
| Shards (mode 4) | `openengage_shard_requests_total{shard,op}`, `openengage_shard_latency_seconds{shard}`, `openengage_shard_routing_stale_total`, `openengage_migration_state{migration_id,state}`, `openengage_migration_lag_bytes`, `openengage_cross_shard_partials_total{status}` | counter/gauge | shard |
| Errors | `openengage_failures_total{failure_id,component}`, `openengage_http_errors_total{route_class,status}`, `openengage_problem_responses_total{code}` | counter | bounded enums |
| Per-tenant usage | Aggregated counters (events accepted, bytes, queries, deliveries, storage bytes) persisted in `app.usage_counters` buckets [V schema] and exposed via admin API for shared mode; optionally a bounded-label `openengage_tenant_usage` family only when the tenant set is small and approved | gauge | shared mode only |

Histogram buckets are configured per metric (latency buckets in ms/s, sizes in bytes) and
reviewed against observations; no metric may be added without bounded labels and an owner.

## 3. Tracing (OpenTelemetry-compatible)

- Use the OpenTelemetry data model for W3C `traceparent`/`tracestate`; baggage is not
  accepted or propagated. Laravel's optional tracing layer exports via OTLP when standard
  `OTEL_*` settings configure an exporter; otherwise span export is no-op. Spans carry
  service role, version (build_info) and bounded attributes.
- **Request ID:** API requests get a normalized request id (generated when absent or
  invalid, echoed in `x-request-id` and request logs). `TraceMiddleware` installs one typed
  context used by handlers; ingest Problem Details and receipts reuse that same id. Direct
  API send jobs persist request id, locally-rooted `traceparent` and optional `tracestate`
  in their job metadata. Journey-created send jobs persist the active worker span's W3C
  context when OpenTelemetry is active; they have no originating request ID. Other job
  types do not currently persist trace context. Delivery provider requests receive the
  available correlation headers.
- **Trace continuation:** the public API does not continue caller-supplied W3C context;
  Laravel's `continue_incoming_traces(false)` prevents untrusted callers from choosing trace
  IDs, parent-based sampling flags or outgoing `tracestate`. When Laravel's OpenTelemetry
  layer is active, the worker uses the framework-created request span as the durable send's
  parent. Without an active OpenTelemetry layer, the app mints a local W3C root; the durable
  send metadata stores that context and provider calls emit a child `traceparent`, but no
  trace span is exported. Baggage is not accepted or persisted.
- Current spans verified in code:
  - Laravel request span plus app `http.server` (route class, method, status,
    request_id); `auth`, `authz`, `ingest.parse`, `ingest.request`, `ingest.chunk`,
    `ingest.commit`, `db.query` (operation/duration only, no SQL text/params), and
    `analytics.query`.
  - Worker and delivery: `worker.tick`; `delivery.send`; and its `http.client` child
    around routed, push and legacy channel provider adapters. `delivery.send` records
    `processing_outcome` for the processor result and the observed durable `job_status`
    separately (`pending`, `processing`, `completed`, `failed`, or `dead`). The provider
    child records bounded provider, operation, attempt and outcome; `status_code` is
    present when the adapter returns a successful `ProviderSendOutcome`. Typed provider
    errors currently do not retain non-2xx response status. Side-effect dispatch also has
    `delivery.attempt`; compaction has `compaction.job`, `block_encode`, `block_verify`,
    `manifest_commit` and `cleanup` spans.
  - Other workflows, imports, search, retention, destination webhooks and connector
    delivery do not yet have the complete job-specific spans or propagation described by
    earlier design targets. No baggage or request payloads are recorded.
- Sampling: head-based default (e.g., 10% configurable [A]), always sample errors and
  slow traces (> target); tail sampling at collector if deployed. Traces never contain
  event payloads/PII/secrets; high-cardinality ids limited to request/job ids.

## 4. Structured logs and redaction

- JSON structured logs to stdout/stderr with level, timestamp (UTC), component/role,
  request_id/trace_id, job_id, tenant (hashed in shared mode), event name, error class,
  duration. Human-readable dev format allowed only outside production.
- Redaction layer (`security-model.md` §11) applies to logs, traces, metrics, audit and
  error bodies; fixture test asserts secrets/PII classes never appear. Log level policy:
  no debug logging of payloads; sampled access logging only with route template, never query
  strings containing tokens.
- Audit is separate from logs and hash-chained (INV-I4); logs are not evidence.

## 5. Health, readiness and liveness

| Endpoint | Semantics | Existing [V] | Required extension |
| --- | --- | --- | --- |
| `/healthz` (alias `/up`) | **Liveness:** process event loop responsive; never depends on DB/dependencies (otherwise restart cascades) | `/healthz` returns `{"status":"ok"}` [V]; `/up` alias owned by probe config to add/confirm | Keep fast (<100 ms), no DB query |
| `/readyz` | **Readiness:** can serve traffic; dependencies and critical workers healthy | Checks `postgres`, `migrations`, `worker` (60 s beat) with detail [V] | Role-aware checks: `api` requires DB + migrations; `worker` adds queue/lease loop freshness; `compaction`/`analytics` processes expose readiness for their own loops; shared mode adds shard catalog reachability; report `degraded` sub-checks without failing readiness for non-critical background lag (semantics documented) |
| `/metrics` | Prometheus scrape | Requires `read` scope unless `OPENENGAGE_METRICS_PUBLIC` [V] | Keep; scrape endpoint independent of DB availability (`openengage_db_up 0`) |
| Worker heartbeats | Freshness | 60 s worker beat in `/readyz` [V] | Per-role heartbeat rows/gauges (`worker_freshness_seconds`); alert when stale; readiness of a role process reflects its own loop |

Rules: readiness flips to 503 (`not_ready`) when DB/migrations fail or required worker beat
is stale; background job lag (compaction/retention/delivery) does **not** flip readiness
(it would remove capacity during catch-up); it alerts instead. Readiness never mutates state.
Load balancers use readiness; supervisors use liveness. During startup migrations, readiness
is false until schema version matches. `/openapi.json` remains public and read-only [V].

## 6. Dashboards and alerts

Dashboards (one per area, templated by role/shard):
1. **Ingest & commit:** rate by outcome, ack latency p50/p95/p99, duplicates/rejects by
   reason, WAL bytes, DB commit latency, pool saturation, error rate.
2. **Storage lifecycle:** partition/block bytes, disk used/headroom/growth, compaction lag,
   pending jobs, reseal/late rows, amplification, retention lag/reclaimed, disk alert state.
3. **Delivery & workflows:** outbox lag, job pending/dead, handoff latency, provider errors,
   unknown side effects, suppression blocks, journey timer delay.
4. **Segments/search/analytics:** dirty backlog age, membership delay, sweep duration,
   snapshot age, index lag, projection watermark lag, query durations/failures.
5. **Privacy & security:** erasure open/step durations/key-destroy seconds/canary failures,
   audit verification, auth failures/throttles, cross-tenant/SSRF rejections.
6. **Resources & fairness:** RSS vs budget, pools, queues, admission deferrals, fairness
   wait, cancellations, per-tenant usage (shared mode).
7. **Shards (mode 4):** per-shard latency/errors, migration state/lag/barrier, stale routing.

Alert rules (recording + alerting, thresholds operator-configurable; proposed defaults [A]
until measured):

| Alert | Condition (starting point) | Severity |
| --- | --- | --- |
| DB unavailable | `openengage_db_up == 0` for > 30 s | critical |
| Metrics snapshot stale | `openengage_metrics_snapshot_stale == 1` for > 30 s | warning |
| Ingest error/commit latency | 5xx/commit p99 > SLO for 5 min | critical |
| Disk headroom | used > 85% or headroom < reserve (warning 70% [H]) | warning→critical |
| Compaction lag | unsealed closed window older than target | warning |
| Retention lag/blocked | lag exceeds policy window or blocked by active definition | warning/critical |
| Worker stale | `worker_freshness_seconds > 60` [V beat] | critical |
| Dead/failed jobs | `jobs_dead > 0` or failure spike | warning/critical |
| Queue saturation | depth/bytes > 80% cap or oldest age > target | warning |
| Pool saturation | acquire timeouts or saturation > 80% for 5 min | warning |
| Segment/projection/search lag | lag > SLO | warning |
| Delivery issues | provider error rate high, unknown side effects > 0 | warning/critical |
| Erasure | open request > SLA, key destroy > 60 s, canary failure, KDL unavailable | critical |
| Audit | chain verification failure | critical |
| Security | auth throttle spike, cross-tenant/SSRF rejections | warning/critical |
| Migration (mode 4) | stuck state, barrier > target, failed | warning/critical |

Alerts link to runbook steps and the owning spec; no alert without a runtime metric,
threshold, owner, and operational response.

## 7. SLOs and performance gates

SLIs and objectives are recorded for deployment planning. No numeric objective is a verified
performance guarantee unless the operator has current direct measurements. The repository
does not provide a benchmark or load-test harness.

| Gate | SLI (metric) | Objective source |
| --- | --- | --- |
| Ingest availability | non-5xx accepted / total over window | deployment target; unverified |
| Ingest ack latency | `ingest_ack_duration_seconds` p95/p99 at target rate | deployment target; unverified |
| Ingest → compacted | `compaction_lag_seconds`, late rows | deployment target; unverified |
| Delivery handoff | `delivery_handoff_duration_seconds`, outbox lag [V metrics] | delivery spec; deployment target unverified |
| Segment freshness | `segment_membership_delay_seconds`, dirty backlog age [V] | segmentation spec; deployment target unverified |
| Projection/search freshness | watermark/index lag gauges | analytics/search specs [U] |
| Erasure | key destroy ≤ 60 s, full saga ≤ 24 h, canary pass | historical targets [V] |
| Retention | due jobs complete within window; zero blocked-by-bug | `retention.md` |
| Durability | operator-owned backup age and restore evidence | INV-R3; no current repository restore measurement |
| Resource bounds | no OOM/queue overflow; limits enforced | `resource-management.md` tests |
| Analytics query | p95 latency, memory limit failures, cancellation rate | `EXP-006` |

Release owners set performance objectives from deployment-specific evidence. No release
claim may infer throughput, latency, or restore readiness from unit tests. Observability
review checks metric ownership, bounded labels, useful spans, dashboards, and runbooks.

## 8. Operator CLI and ops tooling

A single `openengage` CLI (sharing `engine`/`storage`, no SQL outside storage; ADR-016):

- `openengage status` — readiness summary, worker freshness, pool/queue/disk headroom.
- `openengage doctor` — validates config/secrets presence, DB role privileges, migration
  version, headroom, KDL reachability, restore-drill status.
- `openengage jobs list|retry|dead-letter` — inspect `delivery.jobs`/task queues, cancel
  with cooperative token + `pg_cancel_backend` (`resource-management.md` §6).
- `openengage retention dry-run|status` — existing API parity [V]; shows candidates and
  blocking definitions.
- `openengage compaction status|defer|resume` — per-window state, job/amplification details;
  pause/resume obeys admission.
- `openengage erasure status|verify` — saga steps/targets, canary evidence bundle, KDL check.
- `openengage audit verify` — hash-chain verification (leading gap allowed [V]).
- Backup and restore operations use the PostgreSQL procedures in
  [`backup-restore-runbook.md`](../../operations/backup-restore-runbook.md); this CLI does
  not provide an automated restore-drill command.
- `openengage migrations status|apply` — single migration chain (ADR-017).
- `openengage shards status|migrate` (mode 4) — catalog, epochs, migration status.

CLI commands that mutate require explicit operator identity, audit where security-relevant,
and clear dry-run defaults; output redacts secrets/PII.

## 9. Lightweight validation and acceptance

Keep runtime metric definitions, request/worker trace propagation, redaction, readiness
behavior, and operator runbooks in production code. A code change may add only a small,
deterministic unit test for an important pure rule, such as metric-name normalization or
bounded label selection. Follow the root `AGENTS.md`; do not add service-backed telemetry,
alert, OpenAPI, restore-drill, benchmark, or end-to-end test infrastructure.

Review that implemented metric families have bounded labels and owners, traces carry no
customer payloads or secrets, failures remain visible, and operational alerts have a
runtime source plus a documented response. Performance and recovery claims remain
unverified without deployment-specific direct evidence.
