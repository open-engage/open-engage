# BASE-002 — Evidence

- **Task:** Freeze parity test corpus and differential oracle harness (ADR-022, `TEST_STRATEGY.md` §4)
- **Branch:** `desxz/base-002-parity` (base `f5996bb`)
- **Status:** complete after review fixes

## Delivered

- `crates/testkit/src/parity.rs`: `ParityCase { id, input, expected }`,
  `ParityCorpus`, structural validation (`from_json_str`/`validate`),
  `frozen_corpus()`, object-safe `ParityEvaluator`,
  `DifferentialOracle::new(cases).compare(legacy, candidate) -> ParityReport`,
  and loud failure types `Divergence`, `GoldenMismatch`, `EvaluationError`.
- `crates/testkit/fixtures/parity/corpus.json`: revised frozen deterministic
  corpus (`corpus_version: 2`, `frozen_at: 2026-12-31`, **426 cases**),
  SHA-256 pinned in `crates/testkit/tests/parity.rs` as
  `596d372e6978a3e8003c0f0394bde10cbba1a75f5b18fd231331cb7a44a4ce03`.
- `crates/testkit/fixtures/parity/README.md`: immutable-freeze convention,
  v1 -> v2 revision history, dispatch/execution suites, and pin-update
  instructions.
- `crates/testkit/tests/parity.rs`: oracle tests (matching, divergence,
  golden mismatch, evaluation errors, corpus validation) plus hash pin,
  `corpus_version == 2`, required-category, and `input.kind` checks.
- `crates/engine/tests/parity_corpus.rs`: executes **401** engine-replayable
  corpus cases against real domain/engine/storage code through
  `DifferentialOracle`; legacy baseline is the frozen golden
  (`case.expected.clone()`), candidate is the live implementation. Includes
  real evaluators for the 127 `api.request` cases (projected from the
  corrected `wire.json`), 5 pure late-event parse cases, and consent-field
  validation.
- `crates/engine/tests/parity_db.rs`: executes **21** DB-backed cases against
  real engine/storage flows on disposable PostgreSQL 18 `TestDb`, feeding
  the resulting projections through `DifferentialOracle` with the frozen
  golden as the legacy baseline.
- `apps/openengage/tests/parity_analytics.rs`: executes **4**
  `analytics.pure` cases against the real app analytics helpers
  (`parse_hour_range`, `dense_buckets`).
- `apps/openengage/tests/parity_routes.rs`: derives `/v1` routes from the
  real router (`Application::routes()` for `Role::AllInOne`) and asserts
  exact set equality with the 126 endpoints / 12 groups in
  `crates/contracts/fixtures/wire.json` (framework `/{fallback}` excluded).
- `crates/engine/src/identity/consents.rs`: `validate_consent_fields` made
  `pub` (visibility only) so the pure consent-validation corpus case runs
  the real validator.
- `crates/contracts/fixtures/wire.json`: corrected representative fixture
  content for channels summary/provider detail, connector catalog, imports
  presets, and privacy erasure steps; existing sections and 126-endpoint
  coverage preserved. `api.request` goldens were regenerated from this
  corrected fixture.
- `crates/contracts/tests/wire.rs`: existing tests still assert frozen
  sections, 126 registered `/v1` operations, OpenAPI coverage, endpoint
  well-formedness, and representative response shapes.

## Corpus coverage summary — 426 cases

| Area | Cases | Execution |
| --- | ---: | --- |
| `rule.ast` | 57 | engine `parity_corpus` |
| `rule.validation` | 40 | engine `parity_corpus` |
| `rule.events` | 49 | engine `parity_corpus` (48: 39 eval, 2 collect, 2 duration, 5 late parse) + DB `parity_db` (1 dedupe ingestion) |
| `identity` | 49 | engine `parity_corpus` (42 pure) + DB `parity_db` (7 scenarios) |
| `static` | 13 | engine `parity_corpus` (11 CSV) + DB `parity_db` (2 import/segment) |
| `snapshots` | 2 | DB `parity_db` |
| `consent` | 3 | engine `parity_corpus` (1 validation) + DB `parity_db` (2 scenarios) |
| `suppression` | 2 | DB `parity_db` |
| `erasure` | 8 | engine `parity_corpus` (6 pure) + DB `parity_db` (2 scenarios) |
| `delivery` | 54 | engine `parity_corpus` (29 templates + 24 pure) + DB `parity_db` (1 provider) |
| `journeys` | 18 | engine `parity_corpus` (16 pure) + DB `parity_db` (1 validate + 1 runtime) |
| `analytics` | 4 | app `parity_analytics` |
| `api` | 127 | engine `parity_corpus` (126 endpoint goldens + group summary) |

Execution totals: **401 engine + 4 app + 21 DB = 426**. The 268 pure
replayable cases from v1 are preserved unchanged. `coverage` still maps all
13 required categories and `feature.F1`–`feature.F16`; every case id is
unique, non-empty, and referenced by coverage.

## Wire fixture coverage

`v1_endpoint_groups` contains 12 groups / 126 endpoints, all with prefix
`/v1`: ingest 7, profiles 9, segments 13, journeys 11, delivery 15, privacy
8, admin 3, workflows 7, connectors 19, channels 22, imports 11, analytics
1. Existing fixture sections retain their exact values and error code count
(30). Authoritative route coverage now comes from
`apps/openengage/tests/parity_routes.rs` comparing `Application::routes()`
against the fixture rather than a hardcoded route list.

## Verification

All commands run from the worktree root with
`CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0`:

```sh
cargo test -p open-engage-testkit --test parity
# 6 passed; 0 failed

cargo test -p open-engage-contracts --test wire
# 12 passed; 0 failed

cargo test -p open-engage-engine --test parity_corpus
# 2 passed; 0 failed (401 cases replayed)

OPENENGAGE_TEST_DATABASE_URL='postgres://openengage:oe_test_pass@127.0.0.1:55437/postgres?sslmode=disable' \
  cargo test -p open-engage-engine --test parity_db
# 1 passed; 0 failed (21 DB-backed cases on disposable TestDb; PG18 container oe-pg18-base002)

cargo test -p openengage --test parity_analytics
# 1 passed; 0 failed (4 analytics cases)

cargo test -p openengage --test parity_routes
# 1 passed; 0 failed (route set equality against real router)

rustfmt --edition 2021 --check crates/engine/src/identity/consents.rs \
  crates/engine/tests/parity_corpus.rs crates/engine/tests/parity_db.rs \
  apps/openengage/tests/parity_analytics.rs \
  apps/openengage/tests/parity_routes.rs crates/testkit/tests/parity.rs
# ok
```

Scoped tests only; the full workspace test suite was not run.

## Limitations

- `parity_db` requires an isolated PostgreSQL 18 admin URL
  (`OPENENGAGE_TEST_DATABASE_URL`) and creates/drops a disposable database per
  run; it is not a no-database test.
- The v2 corpus intentionally prunes DB-backed coverage from 207 label-only
  goldens to 21 representative executable flows; it is representative, not
  exhaustive over every DB-backed historical scenario.
- `api.request` parity goldens are projected from the frozen wire fixture,
  not live HTTP requests; HTTP behavior coverage remains in the app
  integration suites.
- No production behavior, schema, `IMPLEMENTATION_STATUS.md`, or
  `TASK_GRAPH.yaml` was changed. The only source change is visibility of
  `validate_consent_fields`.
