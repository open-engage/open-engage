# Test strategy

Testing must prove the reconstructed infrastructure preserves behaviour, durability,
isolation and recoverability before legacy paths are removed. Existing test infrastructure
is retained and extended: Rust unit/integration tests, `open-engage-testkit` disposable
PostgreSQL 18 databases (`TestDb::fresh`), app HTTP tests in `apps/openengage/tests`, SDK
test suites (web-js vitest/node, server-rust cargo, iOS Swift tests, Android JUnit), and
`scripts/check-quality.sh required`.

## 1. Test layers

| Layer | Scope | Tooling / location | Gate |
| --- | --- | --- | --- |
| Unit / property | Pure domain, event encoding, rule AST/planner, format codecs, state machines | `cargo test`; `proptest` where valuable | every PR |
| Storage integration | Repositories, migrations, manifest/compaction, erasure, outbox/leases | `testkit` disposable PostgreSQL 18 | every PR (requires `OPENENGAGE_TEST_DATABASE_URL`) |
| HTTP/API contract | `/v1` contracts, receipts, status/problem codes, dashboard props | `apps/openengage/tests/*`, fixtures `crates/contracts/fixtures/wire.json` | every PR |
| SDK conformance | Retry/backoff/jitter, stable IDs, receipt validation, offline buffers | `sdks/*` tests + shared vectors | every PR (web/rust), SDK CI jobs (Android/iOS) |
| Differential oracle | Legacy vs new evaluators/read paths/storage readers | `BASE-002` harness on frozen corpus | every PR for touched subsystem |
| Fault injection | Crashes, lease expiry, stale workers, interrupted compaction/erasure/migration, disk/memory exhaustion | `REL-001` suite + testkit fault helpers | nightly + release gate |
| End-to-end | SDK→HTTP→PostgreSQL→worker→delivery on disposable DB | `sdk_pipeline` baseline + live ignored cases | CI + release gate |
| Benchmark / capacity | Ingest, consumers, reporting, storage/WAL, compaction | `bench/scale`, new `experiments/` harnesses | scheduled + release gate |
| Dashboard | Unit, types, build, page parity/smoke, browser flows | vitest, tsc, build, browser automation | every PR |

## 2. Mandatory test requirements per task

Every task document lists unit, integration, failure/fault, and benchmark requirements.
Minimum by task kind:

- **Format/codec tasks:** round-trip/property tests (unicode, numeric edge cases, bounds,
  unknown fields), corruption/checksum tests, version-evolution fixtures, malformed-input
  fuzz targets where parsers exist.
- **Storage/compaction/erasure tasks:** crash-point injection at every state transition;
  count/checksum reconciliation; concurrent writer/snapshot tests; resumability;
  idempotent replay; permission/tenant isolation.
- **Ingestion/SDK tasks:** replay/duplicate/expiry boundaries; mixed fast/ordinary batch
  differential tests; strict schema/quarantine; PII stripping; limits/bombs; receipt v2/v1.
- **Durable runtime tasks:** commit-order interleaving concurrency test (late commit must
  not be skipped); stale-worker fencing; lease expiry reclaim; double-completion; timer
  and outbox restart recovery.
- **Search/analytics/segmentation tasks:** oracle comparison against SQL/legacy; pushdown
  assertions; freshness/lag; memory/cancel limits; erasure/rebuild.
- **Workflow/integration tasks:** deterministic replay; immutable revisions; crash after
  external accept; ambiguous outcome manual review; consent revocation at dispatch;
  provider callback verification; OAuth state single-use.
- **Migration tasks:** fresh vs upgraded schema parity; populated upgrade rehearsal;
  backfill interrupted restart; rollback drill; no-loss/duplication invariants.

## 3. Invariant-to-test matrix

| Invariant | Primary tests |
| --- | --- |
| INV-D1 ack durability | process-kill at commit/response boundary; handler ordering review |
| INV-D2 block commit atomicity | fault-injection across manifest transitions; checksum on read |
| INV-D3 no silent loss | compaction reconciliation property tests; erasure/retention scan tests |
| INV-C1 bounded dedupe | replay/expiry/mixed batch tests |
| INV-C2 commit-order safe checkpoints | concurrency interleaving + fencing tests |
| INV-C3 external side effects | crash-after-provider-accept; duplicate callback tests |
| INV-C4 consent at dispatch | revoke-before-dispatch tests |
| INV-C5 workflow determinism | replay fixtures; versioning tests |
| INV-I1 identity stability | merge/unmerge property/scenario tests |
| INV-I2 tenant isolation | access matrix; shared-mode RLS tests if enabled |
| INV-I3 PII/erasure | completeness scan over rows/blocks/search/projections/exports/vault |
| INV-I4 audit integrity | tamper + concurrent write tests |
| INV-R1 bounds | bomb/oversize/memory/queue limit tests |
| INV-R2 fencing | stale lease race tests |
| INV-R3 recoverability | restore/PITR drill (LIFE-004) |
| INV-R4 loud failures | storage failure injection on read paths |

## 4. Differential oracle corpus (BASE-002)

The corpus must include, at minimum:

- every rule AST node (AND/OR/NOT, attribute predicates, event counts, property filters,
  rolling windows with exact/at-least semantics);
- late events inside/outside windows, event reordering, duplicate replays, identity
  merges/unmerges, anonymous→known transitions, static lists/snapshots with provenance;
- consent grant/revoke, suppression, erasure mid-evaluation;
- delivery states (queued, dispatch, accepted, failed, ambiguous, DLQ), provider callbacks;
- journey definitions with waits, event/segment/scheduled triggers, splits, goals,
  exit-while-waiting, re-entry, frequency cap, quiet hours;
- analytics fixtures with ties, missing buckets, boundary timestamps, late receipts;
- dashboard/API golden responses per feature in `PRODUCT_CAPABILITIES.md`.

The harness compares old vs new paths without mutating production tables; divergences must
be explained or fail the gate.

## 5. Fault injection programme

Tools: testkit helpers able to stop/cancel SQL connections, terminate backend PIDs, expire
leases, inject lock/IO errors (where safely possible with vanilla PostgreSQL), simulate
time via injectable clock, and drop/corrupt block bytes deliberately in test tables.
Scenarios follow `specifications/failure-model.md`. CI runs a fast subset; release gates
run the full matrix.

## 6. Performance and benchmark gates

Follow `benchmarks/methodology.md`: disposable migrated databases only; verify correctness
totals before timing; median of ≥5 runs; publish raw artifacts/config/hardware; separate
measured vs modelled. Required benchmark tasks: `BASE-001`, `EXP-001..008`, `PERF-001`,
`PERF-002`, and per-task micro-benchmarks where the spec defines a performance objective.
Thresholds are gates defined in `benchmarks/capacity-model.md` and updated by `PERF-001`;
no unmeasured performance claim may become an acceptance threshold.

## 7. Required commands (current conventions)

```sh
# Rust + dashboard required lane (PostgreSQL 18 available)
OPENENGAGE_TEST_DATABASE_URL=postgres://... ./scripts/check-quality.sh required

# SDK checks
./scripts/check-sdks.sh web
./scripts/check-sdks.sh android
./scripts/check-sdks.sh ios

# Full SDK pipeline (ignored live cases)
cargo test --locked -p openengage --test sdk_pipeline -- --ignored

# Scale harness on disposable PostgreSQL admin URL
OPENENGAGE_SCALE_INGEST_EVENTS=1000000 OPENENGAGE_SCALE_USERS=10000 \
OPENENGAGE_SCALE_BULK_EVENTS=1000000 \
cargo run --release -p open-engage-engine --example engagement_scale
```

New crates/tests must be added to the workspace CI lane; tests must not require external
services beyond PostgreSQL 18.

## 8. Test data and privacy

- Fixtures contain synthetic identities/PII only; no production data.
- Erasure/PII tests verify scans over all representations after completion.
- Logs/artifacts must redact secrets/credentials (test keys only).
- Benchmarks publish generated distribution definitions, not real customer data.

## 9. Definition of done for a task

1. Task acceptance criteria objectively verified with linked test output/benchmark artifacts.
2. Invariant tests for touched invariants pass; no existing test regressions.
3. Reversal/rollback path exercised where applicable.
4. Observability requirements implemented and tested.
5. Documentation/ADR/spec updated if implementation discovered new facts (record via
   follow-up task; do not silently change scope).
