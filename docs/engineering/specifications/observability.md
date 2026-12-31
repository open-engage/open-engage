# Observability specification

Status: **Recommended** (ADR-021). Every subsystem spec defines its own metrics/logs/alerts;
this document owns the shared conventions, readiness semantics, SLO gates and operator
surface. Performance targets are experiment-gated (`EXP-001..EXP-008`) and quantified in
[`benchmarks/capacity-model.md`](../benchmarks/capacity-model.md); no target below is
claimed as measured.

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

- Use the OpenTelemetry data model (W3C `traceparent`/`tracestate`, baggage restricted to
  non-sensitive values). Export via OTLP when `OPENENGAGE_OTLP_ENDPOINT` is configured;
  no-op by default. Spans carry service role, version (build_info) and bounded attributes.
- **Request ID:** every HTTP request gets a request id (generated if absent, echoed in
  response header and logs); validated/allowed characters only; propagated through
  background jobs (job row remembers originating request id/trace context) and outbound
  provider calls (without leaking internal data).
- Span model:
  - HTTP server span `http.server` (route template, method, status, request_id) with
    middleware/child spans: `auth`, `authz`, `ingest.parse`, `ingest.commit`,
    `ingest.dedupe`, `db.query` (operation/duration only, no SQL text/params).
  - Ingest batch: one child span per chunk; database commit span attributes
    `rows_accepted`, `rows_duplicate`, `rows_rejected`, `commit_latency`.
  - Workers: `worker.tick` → `job.claim` → job span named by logic
    (`compaction.job` with `block_encode`, `block_verify`, `manifest_commit`, `cleanup`;
    `erasure.step` with per-target rewrites; `retention.batch`; `delivery.attempt`;
    `workflow.transition`; `import.chunk`; `search.segment_build`; `analytics.query` with
    child `block_scan`/`partial_aggregate`).
  - Outbound calls: `http.client` with provider/operation, sanitized URL host, status,
    retry attempt, no tokens/body.
  - Shard routing: span `shard.route` (shard, epoch) and `shard.scatter` aggregating child
    shard spans.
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
| Restore drill | `openengage_restore_drill_duration_seconds` missing/failed [V] | critical |

Alerts link to runbook steps and the owning spec; no alert without a metric, threshold,
owner and test (rule unit test with synthetic series).

## 7. SLOs and performance gates

SLIs/objectives are defined with sources and evaluated in benchmarks/EXP tasks; **no
numeric objective is asserted without measurement** (links:
[`benchmarks/methodology.md`](../benchmarks/methodology.md),
[`benchmarks/capacity-model.md`](../benchmarks/capacity-model.md), `EXP-001..008`).

| Gate | SLI (metric) | Objective source |
| --- | --- | --- |
| Ingest availability | non-5xx accepted / total over window | SLO set with `EXP-001` + capacity model |
| Ingest ack latency | `ingest_ack_duration_seconds` p95/p99 at target rate | `EXP-001`/capacity model [U] |
| Ingest → compacted | `compaction_lag_seconds`, late rows | `EXP-002`/`EXP-003` |
| Delivery handoff | `delivery_handoff_duration_seconds`, outbox lag [V metrics] | delivery spec + capacity model |
| Segment freshness | `segment_membership_delay_seconds`, dirty backlog age [V] | segmentation spec / experiment [U] |
| Projection/search freshness | watermark/index lag gauges | analytics/search specs [U] |
| Erasure | key destroy ≤ 60 s, full saga ≤ 24 h, canary pass | historical targets [V] |
| Retention | due jobs complete within window; zero blocked-by-bug | `retention.md` |
| Durability | restore drill success + duration [V metric] | INV-R3, ops RPO/RTO |
| Resource bounds | no OOM/queue overflow; limits enforced | `resource-management.md` tests |
| Analytics query | p95 latency, memory limit failures, cancellation rate | `EXP-006` |

Release gates: benchmarks must run at documented workload (capacity model) and record
results; a regression beyond agreed tolerance blocks release (gate values decided with the
owner after baseline measurements). Observability gates: every new endpoint/job emits the
required metrics/spans, bound tests pass, dashboards/alerts updated.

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
- `openengage restore verify|drill` — restore + KDL/tombstone replay + invariant checks.
- `openengage migrations status|apply` — single migration chain (ADR-017).
- `openengage shards status|migrate` (mode 4) — catalog, epochs, migration status.

CLI commands that mutate require explicit operator identity, audit where security-relevant,
and clear dry-run defaults; output redacts secrets/PII.

## 9. Testing and acceptance

Required tests:
1. **Metric contract:** all documented families present with expected type and bounded
   labels; existing metric names preserved; scrape works when DB is down (`db_up 0` and
   in-process metrics still served [V]); no PII/high-cardinality labels (lint).
2. **Readiness/liveness:** `/healthz` stays 200 when DB down; `/readyz` 503 on DB/migrations/
   worker beat stale, 200 when recovered; background lag does not flip readiness; role
   processes report their own freshness.
3. **Tracing:** trace context propagates HTTP → job → outbound call; request id echoed and
   logged; spans contain no payload/PII/secrets; sampling and error sampling.
4. **Log redaction:** fixture secrets/PII never appear in logs/traces/errors/metrics.
5. **Alert rules:** synthetic series trigger/resolve each rule; thresholds documented.
6. **SLO harness:** benchmark runs emit the metrics used by gates and record results
   against capacity-model workload; regression gate test.
7. **CLI:** dry-run defaults, redaction, audit entries, cancellation uses verified PID.
8. **Failure telemetry:** injected failures (F-01..F-20) emit `openengage_failures_total`
   and dashboards show explicit error state, never zero/empty substitute (INV-R4).

**Acceptance criteria:** every subsystem spec's observability section maps to implemented
metrics/spans/logs; dashboards and alerts exist with runbook links; readiness/liveness
semantics tested; SLO gates tied to benchmarks and EXP results with no invented numbers;
CLI supports the listed operator workflows with audit/redaction; observability tests run in
CI.
