# Acceptance criteria

> **Historical verification plan:** Product behavior listed below remains useful as design
> context, but the verification commands and external-suite requirements are not active. The
> root `AGENTS.md` and [`TEST_STRATEGY.md`](TEST_STRATEGY.md) supersede all integration,
> contract, fault-injection, database, end-to-end, and performance checks in this document.
> Capacity and recovery objectives without current direct evidence are unverified.

These are original reconstruction criteria and proposed evidence methods, not current
release gates. They do not authorize running removed validation categories or making
unverified integration, recovery, or performance claims.

## 1. Global gates

| ID | Criterion | Verification |
| --- | --- | --- |
| AC-G1 | Default deployment runs with one Rust binary (any role flags) + vanilla PostgreSQL 18; no broker/cache/search server/object store/extension required | CI job: `docker compose` default stack; `scripts/check-quality.sh required`; schema migration on plain `postgres:18` |
| AC-G2 | `cargo fmt --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace`, dashboard `npm run test:unit`, `types:check`, `build`, SDK checks pass | CI workflow `.github/workflows/quality.yml` extended to new crates/tests |
| AC-G3 | No production code path changed during research goal | `git diff` against HEAD `4606307` touches docs only (except archive moves) |
| AC-G4 | All task-graph tasks remain pending until implementation goal; no architecture marked owner-approved | Review of `TASK_GRAPH.yaml`/ADRs |

## 2. Durability and correctness

| ID | Criterion | Verification |
| --- | --- | --- |
| AC-D1 | Event acknowledged only after committed transaction; killed process after commit-before-response leaves event; response never precedes commit | Process-kill test at commit boundary; code review of handler ordering |
| AC-D2 | Block invisible until bytes+checksum+manifest commit; crash at any transition leaves prior or new state; source rows deleted only after visibility commit | Fault-injection matrix across manifest state machine |
| AC-D3 | Compaction preserves exact logical event multiset per window; retention only expires policy-past data; erasure removes only target subject | Count+checksum reconciliation; randomized property tests; erasure scan |
| AC-C1 | Duplicate replay within window returns duplicate, creates no second event/signal; expiry boundary correct; non-guarantee beyond window documented | Replay tests incl. mixed batch, content-hash mismatch, window boundary |
| AC-C2 | Consumer checkpoint/state never skips a lower-sequence transaction that commits late; stale worker cannot commit past lease loss | Concurrency interleaving test + fencing tests |
| AC-C3 | External side-effect ambiguous outcome becomes manual review, never automatic duplicate send | Crash-after-provider-accept test per adapter class |
| AC-C4 | Consent/suppression enforced at dispatch from current source of truth | Queue→revoke→dispatch test; no provider call |
| AC-C5 | Workflow replay deterministic for same revision+history; revisions immutable | Replay fixtures; versioning tests |
| AC-I2 | No cross-tenant access in deployment-scoped mode (and tenant_id/RLS if shared mode enabled) | Authz/repository access matrix tests |
| AC-I3 | After erasure completes, no readable subject PII in log/blocks/search/projections/exports/vault; saga resumable/idempotent; audit evidence | Completeness scan over all stores; crash-resume; double-complete |
| AC-R1 | Body/decompression/batch/query memory/queue limits enforced; bomb/oversize rejected | Limit + compression bomb tests |
| AC-R2 | Lease fencing enforced in same statement/transaction as commit | Race tests |
| AC-R3 | Backup/PITR restore verified by drill; documented RPO/RTO | `LIFE-004` drill output |
| AC-R4 | Storage/query failures surface as explicit errors/availability states, not empty/zero | Failure-injection tests on dashboard/API reads |

## 3. Storage and format criteria

| ID | Criterion | Verification |
| --- | --- | --- |
| AC-S1 | Envelope/blocks round-trip v1; unicode, numbers, unknown properties, bounds preserved; canonical JSON deterministic | Unit/property tests |
| AC-S2 | Parquet blocks readable by chosen analytics engine; corrupted checksum rejected; projection pushdown returns only requested columns | Format tests; corruption test; pushdown assertions |
| AC-S3 | Manifest supports building/ready/retiring/deleted and superseded_by with crash-safe transitions | State machine tests |
| AC-S4 | Schema evolution: old/new format versions read both ways; promoted properties additive; original JSON preserved | v1→v2 fixtures |
| AC-S5 | Backfill tool verifies counts/checksums/content hashes/query parity; resumable; throttled; old partitions retainable for rollback | Dry-run + interrupted backfill tests on populated DB |
| AC-S6 | Late events in closed windows handled by debounced/rate-limited re-seal without storm | Late-event distribution test; re-seal rate bound |
| AC-S7 | Retention jobs respect active segment windows, erasure ordering, disk headroom and resume after crash | Lifecycle job tests |
| AC-S8 | Codec/block/row-group defaults are based on EXP-002/004 evidence or explicitly marked provisional | Experiment report + ADR-004 status |

## 4. Ingestion and SDK criteria

| ID | Criterion | Verification |
| --- | --- | --- |
| AC-I1 | Receipt v2 per-record results, duplicate/rejected semantics and v1 fallback match frozen fixtures; status/problem codes preserved | `contracts/fixtures/wire.json` tests; baseline `sdk_pipeline` |
| AC-I4 | Fast path is semantically identical to ordinary path and falls back on any unsupported record; mixed batch tests pass | Differential tests ordinary vs fast path |
| AC-I5 | Runtime limits enforced: 512 KB body, 2,500 records, per-tenant buckets with 429/Retry-After, decompression limits | HTTP tests + bomb test |
| AC-I6 | Strict schema violation quarantines with per-record error and no dedupe reservation; corrected messageId accepted later | Strict schema tests |
| AC-I7 | PII-classified nested keys stripped before persistence; vault-only storage | Classification tests |
| AC-I8 | SDK conformance vectors cover stable IDs, retry/backoff/jitter, receipt validation, offline buffer across restart | SDK unit/integration tests per platform |

## 5. Durable runtime and resource criteria

| ID | Criterion | Verification |
| --- | --- | --- |
| AC-RU1 | Outbox/task/lease/fencing/timer primitives pass stale-worker, expiry, double-completion tests | Integration tests |
| AC-RU2 | Role processes (api/worker/compaction/analytics) can run separately and together; budgets enforced from config | Multi-process tests; config tests |
| AC-RU3 | Per-tenant fairness prevents noisy-neighbour starvation; analytics/import/compaction admission bounded | Fairness tests |
| AC-RU4 | Query timeout/cancellation kills runaway queries and returns explicit cancellation error | Cancel tests |
| AC-RU5 | Metrics/tracing/readiness cover ingest, queue lag/depth, worker freshness, projections, compaction, disk, pools with redaction | Observability fixtures; readiness tests |

## 6. Search, analytics, segmentation, workflows, integrations

| ID | Criterion | Verification |
| --- | --- | --- |
| AC-SR1 | Transactional entity search uses indexes with fallback; default install requires no extension | Query plan/latency tests |
| AC-SR2 | Tantivy segments (if retained by EXP-005) index only configured fields; tenant-isolated; corrupt segment rebuilt; erasure removes subject | Search lifecycle tests |
| AC-AN1 | Engine trait supports DataFusion (or DuckDB per EXP-001) with projection/predicate pushdown; hybrid plans with PG tables | Pushdown assertions; plan tests |
| AC-AN2 | Projections declare watermark/freshness, handle late events, rebuild idempotently, propagate retention/erasure; never used for consent/eligibility | Projection tests |
| AC-AN3 | `analytics.event_volume_hourly` trigger removed without count divergence; ingest latency/WAL improves vs baseline | Parity test + measured comparison |
| AC-AN4 | Dashboard/usage reads return golden-fixture-equivalent responses; error/unavailable states preserved | Golden fixtures |
| AC-AN5 | Analytical memory limits/spill/cancel wired and tested | Resource tests |
| AC-SE1 | Segmentation planner preserves rule AST and matches legacy evaluator on full oracle corpus with zero unexplained divergence | Differential oracle run |
| AC-SE2 | Preview is side-effect-free and bounded; snapshots/static lists preserve provenance/identity changes/erasure | Existing + new tests |
| AC-SE3 | Rolling-window freshness measured; dirty-user incremental path and fenced reconcile work under concurrency | Freshness benchmark; concurrency tests |
| AC-WF1 | No generic WF-001 runtime or `workflow.*` schema ships; existing development rows are preserved by the gated archive migration | Fresh-schema/catalog comparison and populated upgrade rehearsal |
| AC-WF2 | Customer Journeys preserve triggers, waits, splits, goals, exits, re-entry, frequency caps, quiet hours, partner sync and bounded scheduled fan-out through `JourneyRuntimeAdapter` | Journey API/dashboard parity and PostgreSQL scenario tests |
| AC-IN1 | Side-effect ledger enforces idempotency keys, ambiguous-outcome manual review, consent at dispatch, callback verification, OAuth single-use state | Adapter + integration tests |
| AC-IN2 | Provider capability matrix verified from primary sources; unsafe automatic retries impossible | Matrix review + tests |

## 7. Product parity and migration

| ID | Criterion | Verification |
| --- | --- | --- |
| AC-P1 | F1–F16 in `FEATURE_PARITY_MATRIX.md` pass their acceptance tests on the new path | Parity suite report |
| AC-P2 | Dashboard renders without visual redesign; existing unit/type/build tests pass; loading/empty/error/permission states correct | CI + browser smoke tests |
| AC-P3 | Populated installation upgrades through migration chain, runs `migrate --force`, readiness passes, data/parity verified | Upgrade rehearsal |
| AC-P4 | Legacy removal only after parity, shadow agreement, drained queues, exercised rollback, no legacy writers | Removal checklist review |
| AC-P5 | Feature flags allow per-capability rollback without data loss | Rollback drill |

## 8. Performance, reliability, security, acceptance

| ID | Criterion | Verification |
| --- | --- | --- |
| AC-PF1 | End-to-end release-build benchmark through HTTP with realistic payloads/concurrency publishes accepted/s, correctness, p50/p95/p99 commit latency, WAL/bytes per event, consumer lag, query latency, CPU/RSS; raw results stored | `PERF-001` artifacts + updated capacity model |
| AC-PF2 | Optimizations have before/after evidence and no durability regression | Benchmark diff + invariant tests |
| AC-PF3 | Sharding threshold derived from measured single-instance envelope; routing/ownership/fencing prototype validated | `SCALE-001` report |
| AC-RL1 | Failure-model scenarios automated; recovery preserves invariants; failures loud | `REL-001` suite |
| AC-SC1 | Authz matrix, OAuth single-use/public URL, PII/erasure scan, compression bomb/limits, audit chain verification pass; no open critical findings | `SEC-001` report |
| AC-OP1 | Runbooks, SLOs/alerts, restore/upgrade/rollback drills and operator docs validated | `OPS-001` evidence |
| AC-FIN | Owner sign-off recorded; unresolved questions accepted/deferred explicitly; implementation status updated | `ACC-001` sign-off document |
