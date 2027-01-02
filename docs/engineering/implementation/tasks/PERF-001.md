> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# PERF-001 — End-to-end capacity benchmark through HTTP: ingest, consumers, reporting

- **Milestone:** M13
- **Priority:** critical
- **Owner role:** performance-engineer
- **Status:** pending (not started; research goal does not execute tasks)
- **Dependencies:** RES-001, ING-001, ANA-004, PROD-003
- **Referenced ADRs:** ADR-021 (`docs/engineering/adr/ADR-021-observability-and-gates.md`), ADR-022, ADR-014
- **Referenced specifications:** `docs/engineering/benchmarks/capacity-model.md`, `docs/engineering/benchmarks/methodology.md`, `docs/engineering/benchmarks/experimental-results.md`, `docs/engineering/implementation/TEST_STRATEGY.md`
- **Estimated complexity:** L

## Objective
Replace extrapolation with measured capacity evidence: run a release-build end-to-end HTTP benchmark with realistic payloads, mixed workloads and concurrency, measure ingest/consumer/reporting metrics, publish raw results/configs, and update the capacity model with measured points.

## Existing components affected
- `bench/v0.1`, `bench/scale`, `bench/sdk-pipeline` harnesses (reuse methodology; note `bench/scale/README.md` has historical harness description only)
- `apps/openengage` release binary with role configuration (RES-001)
- Ingest path `crates/engine/src/ingestion`, handlers `apps/openengage/src/http/handlers/ingest*`, `sdk_pipeline`
- Consumers: segments/journeys/delivery/connectors/imports workers, compaction, analytics/projections (ANA-004), search adapters if configured
- PostgreSQL 18 environment/config from BASE-001; observability metrics from OBS-001
- `docs/engineering/benchmarks/capacity-model.md` (model update); benchmark result storage under `docs/engineering/benchmarks/` or bench results path

## Expected new components
- Release-build benchmark driver/harness (HTTP ingest + consumer/reporting load + metrics collector) extending existing bench harnesses under `bench/`.
- Realistic payload corpus distributions (small/typical/verbose/sparse JSON, batch sizes, duplicate/reject mixes) checked in/generated with seed + manifest.
- Raw results artifact bundle (JSON/CSV/plots or raw data) + environment/config manifest (hardware, PostgreSQL config, commit, sync settings).
- Updated capacity model with measured data points clearly separated from modelled/extrapolated values.

## Scope (what must be built)
- Define reproducible benchmark environment per methodology (disposable PostgreSQL 18, explicit CPU/RAM/disk, config incl. synchronous_commit/fsync per OQ-11, connection pools/roles).
- Build release binary; run mixed workload: HTTP ingest (single/batch, gzip/zstd where applicable, valid/duplicate/rejected records), concurrent consumers (segments/journeys/delivery/projections/compaction), dashboard/analytics reporting queries, with configurable concurrency/ramp.
- Measure and record: accepted events/s, duplicate/reject correctness rates, commit latency p50/p95/p99, WAL bytes/event and DB bytes/event growth, consumer lag/freshness, query latency, process RSS/CPU, connection pool utilization, error rates.
- Publish raw results + configs + limitations; label historical 2026-12-30 numbers as historical/unreproduced unless BASE-001 reproduced them.
- Update `benchmarks/capacity-model.md` with measured points and explicit assumptions/gaps.
- Compare results against BASE-001 baseline and note improvements/regressions honestly.

## Explicit non-goals
- Do not invent or fabricate measured numbers; no extrapolated number presented as measured.
- No optimizations in this task (PERF-002); no new product features.
- No production capacity guarantees unless tied to measured environment and owner-approved tier (OQ-03); no 1M/s claims without evidence.
- No mandatory external benchmarking services; reproducible local/CI-compatible harness.

## Required interfaces
- Benchmark CLI/config: target URL/process role config, workload mix/profile, concurrency/duration, payload corpus manifest, output artifact path.
- Metrics collection from OBS-001 (Prometheus/OTel-compatible) or OS/PG stats (pg_stat_statements if available? keep vanilla default; use PG stats views/system stats if not requiring extension).
- Result artifact schema: environment/config, run params, raw per-interval counters/latencies, summary stats, correctness checks, artifact hashes.
- Capacity model update format linking measured points to environment/fixture/commit.

## Data model requirements
- No production schema changes; benchmark uses disposable DB with real migrations/schema.
- Payload corpus manifest includes distribution/seeds/sizes; stored artifacts reference commit/hardware/PG config.
- Results stored under documented path with raw data retained (not just summaries), sufficient for reproduction.

## Correctness invariants
- INV-D1: durability boundary honored during benchmark (`synchronous_commit=on` default; any relaxed mode explicitly labeled/operator-contracted per OQ-11).
- INV-C1: duplicate/reject correctness measured against receipts (duplicates create no second event/side effect; rejected not counted accepted).
- INV-R1/R4: bounded resources/errors visible; no hidden overload behavior misreported.
- YAML acceptance: release-build benchmark with realistic payloads/mixed workloads/concurrency; measures accepted/s, duplicate/reject correctness, p50/p95/p99 commit latency, WAL/bytes per event, consumer lag, query latency, RSS/CPU; raw results and configs published; model updated with measured points.

## Implementation requirements
- Use release builds (`--release`) and documented hardware/config; pin commit/version.
- Mixed workload driver models realistic event distributions and concurrency; includes dashboard/analytics reporting load and background consumers.
- Latency measured at commit/acknowledgement boundary (HTTP response) with histogram; correctness verified via receipts/DB reconciliation.
- WAL/bytes per event captured from PG statistics/logical sizes at measured intervals; clearly distinguish storage growth vs WAL.
- Repeat runs/variance noted; limitations documented (synthetic payloads, single instance, hardware, config).
- Update capacity model with tables/equations input; clearly mark measured vs modelled vs historical.

## Error handling requirements
- Harness fails loudly on target unhealthy/errors beyond threshold, correctness mismatch, or missing metrics; records partial results with failure reason.
- Cleanup disposable environment reliably; no silent benchmark pass if measurement incomplete.

## Concurrency requirements
- Benchmark exercises concurrent HTTP clients, worker roles and analytics queries per configured mix; measures contention/latency under concurrency.
- Harness connection pools/client concurrency bounded/configurable; no client-side bottleneck misattributed to server (document client capacity).

## Resource constraints
- Benchmark environment spec explicit (CPU/RAM/disk); runner resource usage measured/monitored.
- Storage sizing sufficient for duration; cleanup after run; avoid unbounded artifact sizes.
- CI-able smoke subset vs full benchmark run documented.

## Security requirements
- Use synthetic data only (no real PII/secrets); test API keys scoped appropriately and not committed.
- Artifacts/configs do not contain credentials; redact connection URLs/secrets.
- Benchmarks do not weaken security defaults (auth still enforced on ingest).

## Migration requirements
- Benchmark runs on new path after PROD-003 (flags cut over); optionally compare against BASE-001 legacy baseline with documented environment equivalence.
- No schema migration changes; uses standard migrations.

## Observability requirements
- Collect metrics from OBS-001 definitions (ingest, queues, worker freshness, pools, disk, compaction, projections) plus OS process RSS/CPU.
- Store observability config/dashboards used; metrics definitions validated for SLO work in OPS-001.
- Report artifact includes metric definitions/units.

## Test requirements
- Unit tests: workload generator distributions, metrics aggregation/statistics, correctness reconciliation logic, artifact schema.
- Integration tests: smoke benchmark run against disposable PostgreSQL release binary; artifact output/validation; duplicate/reject verification.
- Failure/fault tests: harness detects injected backend error/correctness mismatch and fails; cleanup on interruption.
- Benchmark requirements: this task is the benchmark—must publish raw results/configs with measured points per methodology; label historical numbers historical; never fabricate results. Run at least documented repetitions with environment manifest.

## Acceptance criteria
- Release-build benchmark with realistic payloads/mixed workloads/concurrency.
- Measures accepted/s, duplicate/reject correctness, p50/p95/p99 commit latency, WAL/bytes per event, consumer lag, query latency, RSS/CPU.
- Raw results and configs published; model updated with measured points.

## Rollback strategy
- Benchmark harness/artifacts/docs additive; capacity model edits reversible via version control. No production changes to roll back.

## Legacy removal requirements (if any)
- None; may record legacy-vs-new comparison for later legacy-removal evidence.

## Review requirements
- reliability: methodology honesty (measured vs modelled/historical), correctness checks, limitations, reproducibility.
- architecture: workload representativeness, environment equivalence, capacity model integration.

## Known risks
- R-19 (extrapolation/guarantees from synthetic small payloads), R-07 (single PG bottleneck), R-20 (OQ-03 target tiers, OQ-11 durability settings).
- Benchmarks existing harnesses have no stored raw artifacts (TD-24); this task must publish raw results.

## Blocking questions

- Resolved/deferred 2026-12-31: OQ-02 — documented retention defaults accepted, OQ-03 — deferred to BASE-001/PERF-001 measurement; provisional targets, OQ-11 — synchronous_commit=on default accepted; no relaxed durability by default. See [OWNER_APPROVAL.md](../../OWNER_APPROVAL.md).


## Evidence / references
- `docs/engineering/benchmarks/methodology.md`, `docs/engineering/benchmarks/capacity-model.md`, `docs/engineering/benchmarks/experimental-results.md`, ADR-021, ADR-022, ADR-014, `bench/scale/README.md`, `bench/v0.1/README.md`, `bench/sdk-pipeline/README.md`, SYSTEM_INVARIANTS (INV-D1, INV-C1, INV-R1), TASK_GRAPH.yaml PERF-001.
