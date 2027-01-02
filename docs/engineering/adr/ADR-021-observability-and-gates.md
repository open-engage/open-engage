> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# ADR-021: Observability and performance acceptance gates

- **Decision ID / Title:** ADR-021 — OpenTelemetry-compatible metrics/tracing, per-tenant usage, queue/freshness/readiness signals and performance acceptance gates tied to benchmarks
- **Status:** Owner-approved 2026-12-31 (implementation contract)
- **Date:** 2026-12-31
- **Deciders:** Architecture research organization; project owner approval recorded 2026-12-31
- **Register entry:** [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md)

## Context

The application currently has `/up`, `/readyz`, an optional metrics flag and a readiness check requiring recent successful passes for all domain worker beats in the process [V: `apps/openengage/src/app.rs`, `handlers/ops.rs`, `CURRENT_STATE.md` §2]. Some metrics (for example `openengage_segment_dirty_users_pending`) exist, but there is no unified OpenTelemetry-compatible metric/trace contract, no standard per-tenant usage accounting for admission/fairness, no common projection freshness/queue-lag/readiness model across new subsystems, and no performance acceptance gates tied to reproducible benchmarks [V: `CURRENT_STATE.md` §6; `TECHNICAL_DEBT.md` TD-17, TD-22, TD-24; `RISK_REGISTER.md` R-19]. Benchmarks are opt-in harnesses with historical results only in an archived plan [V: `CURRENT_STATE.md` §6].

New subsystems (blocks/compaction, DataFusion analytics, projections, Tantivy search, durable runtime, workflows, side-effect ledger, sharding/lifecycle) each need explicit observability and acceptance criteria. Without pre-registered gates, architecture claims can drift into unverified guarantees, and regressions in storage economics or latency can go unnoticed.

## Problem

What observability contract and performance/correctness acceptance gates should every subsystem implement so that operators can see saturation, lag, freshness, failures and per-tenant usage; readiness is honest per role; and architectural/performance claims are backed by reproducible, gated measurements rather than assumptions?

## Requirements / constraints

- **OpenTelemetry-compatible metrics and tracing:** instrument API, ingestion, storage/compaction, analytics, search, durable runtime, workflows and side-effect dispatch with OTel API/semantic-convention-compatible metrics, spans and trace context propagation.
- **No mandatory telemetry backend:** default deployment exports locally/optionally via OTLP/Prometheus-compatible scraping; an external collector/APM is an optional operator tier, never required for startup/correctness.
- **Per-tenant usage:** events, bytes, queries, worker/queue consumption, admission throttles, storage/lifecycle usage attributable to tenant/deployment where applicable, for quotas/fairness/operator visibility and billing-adjacent usage (not substituting for authoritative billing/limit decisions where those are transactional).
- **Queue lag, freshness and readiness:** standard signals for outbox/queue depth/oldest age, lease expiry/fencing rejections, projection watermarks/freshness/staleness, compaction/search backlog, erasure/retention/restore status and per-role readiness.
- **Fail loudly, not silently:** storage/query/index failures surface as errors/availability states, never zero/empty substitutes (INV-R4).
- **SLOs tied to benchmarks/capacity model:** targets are defined only with explicit hardware/fixture assumptions and measurement plans; no fabricated numbers; open target tiers OQ-03.
- **Acceptance gates:** each experiment/release defines correctness, performance, storage-economic and security gates (pre-registered thresholds/fixtures/commands); raw results published; gates cannot be silently waived.
- **Redaction:** metrics labels/logs/traces must not contain PII, secrets or unbounded-cardinality tenant/user IDs (sensitive identifiers hashed or aggregated as policy requires).

## Alternatives

1. **Ad hoc logs/metrics per subsystem (status quo).** Minimal upfront, but inconsistent names/semantics, no cross-subsystem lag/freshness or gates; regressions and silent failures harder to detect.
2. **OpenTelemetry-compatible instrumentation with optional exporters and explicit gates (selected).** Standard vendor-neutral model, local/optional backend, per-tenant/queue/freshness contracts and measurable acceptance criteria.
3. **Mandatory hosted APM/metrics vendor.** Rich product features but hidden paid dependency, data-egress/privacy concerns and lock-in; not acceptable as default.
4. **Benchmark documentation only without CI/release gates.** Reports exist but drift; unmeasured claims persist (R-19).
5. **Gate every release on heavy full-scale benchmarks.** Rigorous but impractical in CI; use fast deterministic microbenchmarks/smoke gates per change plus scheduled/opt-in full-scale experiments and release gates where architecture changes.

## Research evidence

- OpenTelemetry documentation (signals: traces, metrics, logs; instrumentation/exporters/semantic conventions): https://opentelemetry.io/docs/.
- W3C Trace Context for propagation across HTTP/background work: https://www.w3.org/TR/trace-context/.
- PostgreSQL observability sources (`pg_stat_*`, `EXPLAIN`, locks, replication/backup): https://www.postgresql.org/docs/18/monitoring-stats.html, https://www.postgresql.org/docs/18/using-explain.html.
- Repository evidence: `CURRENT_STATE.md` §2, §6; `TECHNICAL_DEBT.md` TD-17, TD-22, TD-24; `RISK_REGISTER.md` R-19, R-24; `ARCHITECTURE.md` §13–§16.
- Workstream docs: `docs/engineering/specifications/observability.md`, `docs/engineering/benchmarks/methodology.md`, `benchmarks/capacity-model.md`, `benchmarks/storage-cost-model.md`, `benchmarks/limitations.md`, `benchmarks/experimental-results.md` (pending), `docs/engineering/implementation/TEST_STRATEGY.md` (if present).

## Experimental evidence

None executed in this research goal. All performance/experiment gates (`EXP-001`..`EXP-008`) and capacity/storage models are pending or modelled from stated assumptions; no measured throughput/latency/SLO attainment is claimed here. This ADR defines how evidence must be collected and checked, not results.

## Selected approach

Adopt an **observability contract plus gate framework**:

### Telemetry contract

- **Metrics:** OTel-compatible metric instruments with stable names/units/labels and low-cardinality discipline. Required families:
  - HTTP/API and ingestion: requests/outcomes, accepted/duplicate/rejected counts, bytes/decompressed bytes, commit latency, admission throttles (`429`), per-tenant usage.
  - PostgreSQL/resources: per-role pool in-use/max, acquisition wait, statement timeouts/cancellations, lock wait/deadlocks, WAL/disk/connection saturation, replication/backup status where applicable.
  - Durable runtime/queues: depth, oldest due age, claim/retry rate, dead letters, lease expiry/fencing rejections, notification wake-up vs poll, per-tenant fairness/queue time.
  - Storage lifecycle: unsealed/ready blocks, compaction/seal backlog and failures, late-event re-seals, headroom, retention progress, erasure step progress/stuck/unknowns, checksum/orphan findings.
  - Analytics/search/projections: query latency/errors/memory-limit hits/cancellations/spill, projection watermark/lag/freshness state, search segment freshness/build/merge/cache stats.
  - Workflows/side effects: active runs, overdue timers, signal backlog, replay/determinism failures, intent/attempt/unknown/manual-disposition counts, rate-limit throttles.
  - Backup/restore: last successful backup/restore drill, duration/verification status (once measured).
- **Tracing:** spans propagate W3C Trace Context through HTTP requests, outbox/worker claims (span links/correlation IDs), PostgreSQL queries (bounded/sampled), block fetch/decode, analytics queries, search queries, journey transitions, provider calls; sampling configurable, sensitive payloads never recorded as attributes. Logs carry trace/span IDs and are structured JSON with redaction.
- **Per-tenant attribution:** tenant/deployment ID exists as controlled label/attribute only on bounded-cardinality metric families and sampled traces/logs per policy; high-cardinality customer/event identifiers are never metric labels. Per-tenant usage counters/aggregates feed admission/fairness; authoritative billing/limit decisions continue to use transactional counters where required (INV-C4/product parity).
- **Readiness/liveness:** `/up` (liveness) stays process/DB connectivity aware; `/readyz` and per-role readiness reflect that role's required dependencies and recent successful work: API requires schema version/DB/keys; worker/compaction/analytics/search roles require their own loop heartbeat, schema compatibility, required storage/recovery state ready. Role-separated processes do not fail because unrelated workers are not running locally; all-in-one reports each role. Readiness fails closed on schema mismatch, missing keys, blocked startup/recovery or fatal loop errors.

### SLO and gate framework

- **SLOs only from evidence:** define workload dimensions (events/s, query mix, payload distribution, retention, tenant size), hardware/topology, durability setting, and measurable indicators (p50/p95/p99 latency, freshness lag, availability, error rate, storage/event, write amp, memory cap). SLO targets remain provisional until OQ-03 and benchmark results; documentation marks them as targets vs measured facts.
- **Experiment gates:** each `EXP-XXX` record states hypothesis, fixture distribution, commands, environment (PostgreSQL 18, hardware, engine versions), metrics, pre-registered pass/fail thresholds, raw artifacts in `benchmarks/experimental-results.md`, and limitations. Architecture choices dependent on experiments (ADR-004 codec/size, ADR-008 engine, ADR-010 search, ADR-011 bitmaps, ADR-018 restore) cannot be treated as settled defaults until gates pass; reversal paths remain active.
- **Release acceptance gates:** before a capability cutover/legacy removal:
  - correctness/parity gates (frozen parity/oracle corpus, dual-run agreement, fault-injection for manifest/compaction/erasure/leases/workflows, concurrency INV-C2 test, restore drill `EXP-008`);
  - performance/resource gates for that workload with thresholds derived from baseline/capacity model, including bounded memory/connection behavior and cancellation;
  - storage-economic gates (bytes/event, index/projection overhead, compaction/erasure headroom within model);
  - security gates (authz matrix, OAuth/state/limits/erasure completeness/audit tamper tests);
  - dashboard/API contract gates (golden fixtures, existing tests).
- **CI strategy:** fast deterministic unit/property/contract tests on every change; disposable PostgreSQL integration/fault tests; microbenchmarks/regression smoke for hot paths (with tolerance/noise handling); scheduled/opt-in full-scale benchmarks and restore drills whose results are published. No gate is waived silently: failures/limitations are recorded in `IMPLEMENTATION_STATUS.md`/`benchmarks/limitations.md` with owner.
- **Observability acceptance:** each subsystem specification lists required metrics, logs, spans, readiness and alert thresholds; implementation tasks cannot complete without them.

## Rejected approaches and why

- **Ad hoc metrics/logs only:** inconsistent semantics and no freshness/lag/gate enforcement; known debt continues.
- **Mandatory APM/SaaS telemetry backend:** hidden dependency, privacy/egress and vendor lock-in; optional exporter only.
- **Unbounded high-cardinality labels (event/user IDs) in metrics:** memory/query explosion and PII leakage; controlled tenant labels/redaction only.
- **Claims based on synthetic small payloads extrapolated to guarantees:** R-19; require representative fixtures, assumptions and limitations.
- **Thresholds invented before measurement:** violates no-fabrication rule and misleads planning; targets explicitly provisional until measured.
- **Waiving failing gates by default:** erodes correctness/storage guarantees; exceptions must be explicit, owned and recorded.

## Correctness implications

Fail-loud observability and readiness prevent silent zero/empty results and serving on incompatible schema or missing keys (INV-R4). Gate tests tie every invariant to automated checks (durability/crash, commit-order, fencing, consent, erasure, audit, restore). Per-role readiness avoids both false health when a required worker is dead and false unhealthiness when another role runs elsewhere. Trace/metrics redaction preserves PII confinement. Experiment gates keep architecture decisions tied to evidence and allow reversal when thresholds fail.

## Performance implications

Instrumentation adds small CPU/allocation overhead per request/span/metric; sampling, bounded-cardinality labels and asynchronous exporters limit impact. Export must not block critical ingestion/commit paths under backend failure (bounded queues/drop low-priority telemetry with internal counter). Per-tenant usage counters/fairness add bookkeeping but support stability. Strict gates/cancellation can reject overload; that is intended backpressure. Benchmark CI/scheduled jobs consume engineering/hardware time; microbenchmark noise must be handled statistically to avoid flaky gates.

## Storage implications

Metrics/logs/traces are exported (not persisted unboundedly inside PostgreSQL by default); operator backend retention is configurable. Raw benchmark results/fixture manifests are stored under `docs/engineering/benchmarks/` (small text/JSON artifacts) for traceability; large fixture data generated deterministically or documented. Per-tenant usage aggregates and audit/ops metrics tables need retention/budgeting. Observability labels/cardinality limits protect monitoring storage costs. Telemetry must not contain PII/secrets or replicate event payloads.

## Operational implications

Operators configure OTLP/Prometheus exporters or scrape endpoints, log level/redaction, sampling, SLO alert thresholds and per-role readiness probes. Dashboards cover ingest, PostgreSQL pools/locks/WAL/disk, queues, projections, compaction, search, workflows, side effects, erasure/retention and backups. Alerts fire on lag/freshness breaches, stuck watermarks, unknown side effects, erasure stuck, checksum/orphan findings, disk headroom, schema mismatch and failed restore drills. Runbooks reference metrics/runbooks; optional collector deployment is documented but not required. CI/scheduled benchmark ownership and result publication are operational responsibilities.

## Migration implications

Add OTel-compatible instrumentation alongside existing optional metrics/readiness endpoints; preserve `/up`/`readyz` semantics through an adapter until role-aware readiness is rolled out. Establish baseline measurements/historical figures as hypotheses (`EXP-*`) and gates before swapping subsystems. Dual-run/shadow comparisons produce metrics/logs for parity gates but must not leak PII or block traffic. Legacy probes/metrics are removed only after new readiness/dashboards cover them. Gates accompany migration stages; acceptance requires all gates recorded in status/report documents (ADR-022).

## Risks

- **R-19:** extrapolated/synthetic benchmark numbers become guarantees; fixtures/assumptions/limitations + pre-registered gates.
- **R-02 / R-01 / R-16 / R-17:** experiment-gated choices (engine, block format, search, bitmaps) fail thresholds; reversal plans and gates.
- **R-07 / R-14:** unmonitored resource exhaustion; role/DB/queue saturation metrics and limits.
- **R-10 / R-11:** migration/dashboard regressions unnoticed; parity/contract gates and shadow metrics.
- **R-24:** unexercised backups; restore drill metric/gate.
- **R-20:** undefined targets/SLOs block gates; OQ-03 owner decision.
- **Telemetry risk:** cardinality/PII leakage or exporter backpressure; redaction/sampling/bounded buffers.

## Reversal strategy

OTel instrumentation/export is additive behind interfaces and optional exporter configuration; a deployment can disable external export while retaining local health/metrics. Dashboards/alerts/readiness can fall back to legacy endpoints until new signals prove equivalent. Gate thresholds are versioned with benchmark/hardware context; if a threshold proves wrong due to fixture/environment error, re-run and update via review instead of silently overriding. Architecture decisions gated by experiments retain their reversible paths (data formats, engine traits, planner strategies, optional bitmap/search enablement).

## Remaining uncertainty / open questions

- **OQ-03:** target throughput tiers, hardware envelopes, latency/durability targets and thus actual SLO thresholds.
- **OQ-02 / OQ-19:** telemetry/audit/usage retention periods and compliance constraints.
- **OQ-16:** deployment/packaging impacts on readiness probes and exporter configuration.
- Choice of default local metrics exposition/export format and optional collector documentation.
- Benchmark hardware/fixture ownership, cost, and how CI noise thresholds are maintained.
- Whether per-tenant usage requires billing-grade accuracy beyond admission counters (transactional vs analytical).

## References

- [ARCHITECTURE.md](../ARCHITECTURE.md) §13–§16
- [SYSTEM_INVARIANTS.md](../SYSTEM_INVARIANTS.md) INV-R1, INV-R2, INV-R3, INV-R4, INV-I3
- [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md) ADR-021
- [RISK_REGISTER.md](../RISK_REGISTER.md) R-01, R-02, R-07, R-10, R-11, R-14, R-16, R-17, R-19, R-20, R-24
- [OPEN_QUESTIONS.md](../OPEN_QUESTIONS.md) OQ-02, OQ-03, OQ-16, OQ-19
- Related ADRs: [ADR-008](ADR-008-analytics-engine-datafusion.md), [ADR-009](ADR-009-projection-rollup-framework.md), [ADR-014](ADR-014-resource-management-roles.md), [ADR-015](ADR-015-scaling-virtual-shards.md), [ADR-018](ADR-018-storage-lifecycle-compaction-erasure.md), [ADR-022](ADR-022-migration-strategy.md)
- Specifications: `docs/engineering/specifications/observability.md`, `specifications/failure-model.md`, `specifications/resource-management.md`
- Benchmarks/models: `docs/engineering/benchmarks/methodology.md`, `benchmarks/experimental-results.md` (pending), `benchmarks/capacity-model.md`, `benchmarks/storage-cost-model.md`, `benchmarks/limitations.md`
- Repository evidence: `apps/openengage/src/app.rs`, `apps/openengage/src/metrics.rs`, `apps/openengage/src/http/handlers/ops.rs`
