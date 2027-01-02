> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# BASE-002 — Evidence

- **Task:** Freeze parity test corpus and differential oracle harness (ADR-022, `TEST_STRATEGY.md` §4)
- **Branch:** `desxz/base-002-parity`; integrated onto goal branch at `8751aed`, `e9f614b`, `a9a04a0`, `b925ccf`
- **Base / ancestry:** base `3ea4605`; `3ea4605 -> f5996bb -> 376f2b4 -> 486e133 -> 144918f`. `git merge-base HEAD origin/main` is `4606307`,
  an ancestor of `3ea4605`.
- **Status:** completed (independent re-review approved at `144918f`; integrated and re-verified on goal branch)

## Delivered

- `crates/testkit/src/parity.rs`: `ParityCase { id, input, expected }`,
  `ParityCorpus`, structural validation (`from_json_str`/`validate`),
  `frozen_corpus()`, object-safe `ParityEvaluator`,
  `DifferentialOracle::new(cases).compare(legacy, candidate) -> ParityReport`,
  and loud failure types `Divergence`, `GoldenMismatch`, `EvaluationError`.
- `crates/testkit/fixtures/parity/corpus.json`: frozen deterministic corpus
  (`corpus_version: 4`, `frozen_at: 2026-12-31`, **367 cases**), SHA-256
  pinned in `crates/testkit/tests/parity.rs` as
  `3d57915966d1faca38743456f73dca91766c1695a2c8b10787daa6f693f022ee`.
- `crates/testkit/fixtures/parity/README.md`: reviewed-revision/append-only
  freeze convention, honest v1 -> v2 -> v3 -> v4 revision history, dispatch
  and execution suites, provenance, coverage limits, and pin-update
  instructions.
- `crates/testkit/tests/parity.rs`: oracle tests (matching, divergence,
  golden mismatch, evaluation errors, corpus validation) plus hash pin,
  `corpus_version == 4`, required-category non-triviality (`>= 2` refs),
  every case mapped to at least one `feature.F1`–`feature.F16`, every feature
  non-empty, and `input.kind` checks.
- `crates/engine/tests/parity_corpus.rs`: executes **307** engine-replayable
  corpus cases against real domain/engine/storage/connectors/import code
  through `DifferentialOracle`; legacy baseline is the frozen golden
  (`case.expected.clone()`), candidate is the live implementation. Added real
  `connector.pure` evaluators (23 cases over `crates/connectors`) and
  `import.pure` evaluators (10 cases over the import presets/mapping/preview
  code). Removed the old `wire.json`-projection `api.request` evaluator. The
  suite classifier now keeps engine (307), app analytics (6), DB (37), and
  API (17) buckets separate and asserts each per-suite count and the 367
  total explicitly; `api.http` is no longer counted as DB-backed.
- `crates/engine/tests/parity_db.rs`: executes **37** DB-backed cases against
  real engine/storage flows on disposable PostgreSQL 18 `TestDb`, feeding the
  resulting projections through `DifferentialOracle`. Added 13 executable
  flows in v3 and 3 analytical scenarios in v4: overview top-journey tie
  ordering (`entered DESC, journey_id ASC`, top-5 cut, rounded conversion
  rates), overview late receipts (in-window vs previous-window sends,
  exact-end delivery excluded from the series/channel delivered count), and
  late event insert/dedupe plus a partition-moving update rollup. The v3
  flows cover hourly analytics rollup gaps/boundary/duplicates, SES callbacks
  and suppression, Twilio failed transitions, delivery ambiguous
  reconciliation, delivery ledger lifecycle and DLQ, 7 journey runtime
  scenarios (event/segment/scheduled triggers, split + goal,
  exit-while-waiting, re-entry + frequency cap, quiet-hours defer), and
  late-event window/reorder/duplicate membership.
- `apps/openengage/tests/parity_analytics.rs`: executes **6** `analytics.pure`
  cases against the real app analytics helpers (`parse_hour_range`,
  `dense_buckets`), including multi-hour gaps and exact-end
  boundary/duplicate overwrite.
- `apps/openengage/tests/parity_api.rs`: **17-case** `api.http` suite that
  boots the real `openengage` binary on a free loopback port against a
  disposable migrated PostgreSQL 18 `TestDb`, seeds
  profiles/static audience/events/usage/journey/template/API keys, sends real
  authenticated HTTP requests, asserts exact corpus/captured-ID equality, and
  compares deterministic projections of the actual responses through
  `DifferentialOracle`. Covers usage, limits, analytics event-volume,
  segments list, static segment members (new in v4, F4), journeys list,
  templates list, channels summary, channel providers, seeded destinations
  list (new in v4, F8), connectors catalog, imports presets, auth 401/403,
  privacy erasure request, and batch receipt v2/v1 fallback.
- `crates/testkit/src/parity.rs` and `apps/openengage/tests/parity_api.rs`:
  scoped-clippy cleanups only — `#[allow(clippy::expect_used)]` on
  `frozen_corpus()` for its embedded-fixture invariant and replacing a
  single-element loop in the journey projection. No behavior change.
- `apps/openengage/tests/parity_routes.rs`: derives `/v1` routes from the
  real router (`Application::routes()` for `Role::AllInOne`) and asserts
  exact set equality with the 126 endpoints / 12 groups in
  `crates/contracts/fixtures/wire.json` (framework `/{fallback}` excluded).
- `crates/engine/src/identity/consents.rs`: `validate_consent_fields` made
  `pub` (visibility only) so the pure consent-validation corpus case runs
  the real validator.
- `crates/storage/src/journeys/signals.rs`: production bug fix for the
  scheduled-trigger runtime scenario — `insert_scheduled_signal` now binds
  the required NOT NULL `journeys.journey_signals.user_id` column
  (`journey_id.to_string()`). Previously the insert omitted `user_id`, failed
  NOT NULL, and `materialize_scheduled` only logged the error with
  `tracing::warn!`, so scheduled journey signals were never created. No schema
  change.
- `crates/contracts/fixtures/wire.json`: corrected representative fixture
  content for channels summary/provider detail, connector catalog, imports
  presets, and privacy erasure steps (from v2); existing sections and
  126-endpoint coverage preserved. It is no longer the source of any corpus
  golden.
- `crates/contracts/tests/wire.rs`: existing tests still assert frozen
  sections, 126 registered `/v1` operations, OpenAPI coverage, endpoint
  well-formedness, and representative response shapes.

## Corpus composition — 367 cases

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
| `delivery` | 58 | engine `parity_corpus` (29 templates + 24 pure) + DB `parity_db` (3 provider + 2 scenarios) |
| `journeys` | 25 | engine `parity_corpus` (16 pure) + DB `parity_db` (7 scenarios + 1 validate + 1 runtime) |
| `analytics` | 10 | app `parity_analytics` (6 pure) + DB `parity_db` (4 scenarios: hourly rollup, overview top-journey ties, overview late receipts, late event rollup) |
| `api` | 17 | app `parity_api` (real HTTP) |
| `connectors` | 23 | engine `parity_corpus` (real `crates/connectors`) |
| `imports` | 10 | engine `parity_corpus` (real import engine) |
| `late` | 9 | cross-cutting: 5 late parse + 1 dedupe ingest + 1 late membership scenario + 2 v4 analytics late-receipt/rollup scenarios (overlaps `rule.events`/`analytics.scenario`) |

Execution totals: **307 engine + 6 app analytics + 37 DB + 17 real HTTP =
367**. All 362 v3 cases (and all 15 v3 HTTP goldens) remain unchanged; v4
appends 3 DB analytics scenarios and 2 HTTP goldens. The 268 original pure
cases from v1 remain preserved; 35 pure cases (2 analytics + 23 connector +
10 import) were added in v3. Every case is mapped to at least one
`feature.F*` category.

## Feature mapping (`FEATURE_PARITY_MATRIX.md` F1–F16)

- **F1 Overview / diagnostics:** analytics pure + 4 analytics scenarios
  (hourly rollup, overview top-journey ties, overview late receipts, late
  event rollup), `api.http.analytics_event_volume`, `api.http.usage`.
- **F2 Profiles / directory:** identity pure/scenarios, consent and
  suppression scenarios, erasure request/step cases,
  `api.http.privacy_erasure`.
- **F3 Segment builder:** rule AST/validation/events, late membership
  scenario, static/snapshots, `api.http.segments_list`.
- **F4 Static lists / snapshots / CSV:** `static.csv`, `static.import`,
  snapshot capture/provenance/copy cases, and `api.http.segment_members_static`
  (real HTTP golden, new v4).
- **F5 Journeys:** journeys pure/validate/runtime, all 7 journey scenarios,
  analytics overview top-journey tie scenario, `api.http.journeys_list`.
- **F6 Delivery channels:** delivery template/pure/provider/scenario cases
  (queued/dispatch/accepted/failed/ambiguous/DLQ + SES/Twilio callbacks),
  consent/suppression gating, analytics overview late-receipt channel rates,
  channel summary/providers HTTP.
- **F7 Templates:** `delivery.template` cases +
  `api.http.templates_list`.
- **F8 Outbound webhooks:** signing/cursor/secret/unsubscribe pure cases,
  connector webhook verification/backoff, ledger lifecycle/DLQ/ambiguous
  scenarios, and `api.http.destinations_list` (real HTTP golden for the
  seeded destination, new v4; no live webhook delivery network call).
- **F9 Integrations / connectors:** 23 real `connector.pure` cases
  (registry/manifests/validation/redaction/webhook/backoff) +
  `api.http.connectors_catalog`; distinct from F16 API surface coverage.
- **F10 Imports:** 10 real `import.pure` cases +
  `api.http.imports_presets`.
- **F11 Privacy / consent / erasure:** consent, suppression, erasure
  pure/scenario cases, `api.http.privacy_erasure`.
- **F12 Governance / audit:** `api.http.missing_credentials`,
  `api.http.insufficient_scope`, erasure canary/audit-chain scenario.
- **F13 Usage / limits:** analytics hourly and late-event rollup scenarios,
  `api.http.usage`, `api.http.limits`.
- **F14 Exports / DSAR:** DSAR export scenario, erasure CSV-escape pure
  cases, `api.http.privacy_erasure`.
- **F15 SDKs:** `api.http.batch_receipt_v2`, `api.http.batch_v1_fallback`,
  `delivery.pure.api_message_id`, `rule.events.late.dedupe_ingest` (not an
  API-wide duplicate).
- **F16 API surface:** all 17 `api.http` cases only. Every `F1`–`F16`
  feature category now includes at least one live `api.http` golden, but the
  corpus covers 17 of 126 `/v1` routes; the others rely on route-set equality
  and wire contract shape tests.

## `TEST_STRATEGY.md` §4 coverage checklist

- **Every rule AST node:** `rule.ast` (57), `rule.validation` (40),
  `rule.events` (49) cover AND/OR/NOT, attribute predicates, event counts,
  property filters, rolling-window semantics, and duration/late parsing.
- **Late events inside/outside windows, reordering, duplicate replays:**
  `late.scenario.window_reorder_duplicates` against real segment/event
  evaluation plus 5 late-event parse cases, duplicate-ingest scenario, and
  the two v4 analytics late-receipt / late-rollup scenarios.
- **Identity merges/unmerges, anonymous -> known:** 7 identity scenarios and
  42 identity pure cases.
- **Static lists/snapshots with provenance:** `static.csv` (11),
  `static.import` (2), snapshot capture/frozen/copy/error cases (2).
- **Consent grant/revoke, suppression, erasure:** consent validation/history
  scenarios (3), suppression scenarios (2), erasure pure (6) and
  canary/audit/DSAR scenarios (2).
- **Delivery states (queued, dispatch, accepted, failed, ambiguous, DLQ) and
  provider callbacks:** ledger lifecycle/DLQ, ambiguous reconcile,
  Twilio transitions/failed transitions, SES callbacks/suppression, plus
  delivery pure/template cases.
- **Journeys (waits, event/segment/scheduled triggers, splits, goals,
  exit-while-waiting, re-entry, frequency cap, quiet hours):** 7 executable
  journey scenarios plus runtime/validate/pure cases.
- **Analytics (ties/duplicate overwrite, missing buckets, exact-end
  boundary, late receipts):** 6 analytics pure cases + 4 real DB analytics
  scenarios: hourly rollup gaps/boundary/duplicate, overview top-journey tie
  ordering (top-5 cut), overview late receipts versus cohort channel rates,
  and late event insert/dedupe plus partition-moving update rollup.
- **Dashboard/API golden responses per feature:** 17 `api.http` cases from
  real HTTP responses, mapped across all F1–F16 feature categories (each has
  at least one `api.http` golden). This is 17 of 126 `/v1` routes, not full
  API coverage, and it contains no dashboard HTML/Inertia page-props golden:
  dashboard coverage in this corpus is limited to storage projections
  (`dashboard::overview_metrics`, `analytics::event_volume_hourly`) exercised
  by the DB analytics scenarios; `apps/openengage/tests/dashboard_parity.rs`
  is separate non-corpus storage-level test coverage.

## Wire fixture coverage

`v1_endpoint_groups` contains 12 groups / 126 endpoints, all with prefix
`/v1`: ingest 7, profiles 9, segments 13, journeys 11, delivery 15, privacy
8, admin 3, workflows 7, connectors 19, channels 22, imports 11, analytics
1. Existing fixture sections retain their exact values and error code count
(30). Authoritative route coverage comes from
`apps/openengage/tests/parity_routes.rs` comparing `Application::routes()`
against the fixture rather than a hardcoded route list. Only 17 of these 126
routes have live HTTP parity goldens in the corpus; the rest are covered by
route-set equality and wire contract shape tests, not live HTTP responses.

## Verification

TDD sequence for the v4 additions: before adding the 3 DB scenarios,
`parity_db` failed because the new `analytics.scenario.*` corpus cases had no
DB captures; before adding the 2 HTTP captures, `parity_api` failed exact
corpus/captured-ID equality with `api.http.segment_members_static` and
`api.http.destinations_list` missing. The implemented scenarios execute real
`storage::dashboard::overview_metrics`, `storage::analytics::event_volume_hourly`
and spawned-server HTTP handlers; no fixture-echo/constant-only cases.

All commands run from the worktree root with
`CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0` and `--offline`:

```sh
cargo test -p open-engage-testkit --test parity
# 6 passed; 0 failed (corpus_version == 4 and pinned SHA verified)

cargo test -p open-engage-contracts --test wire
# 12 passed; 0 failed

cargo test -p open-engage-engine --test parity_corpus
# 2 passed; 0 failed (307 engine cases replayed; 6/37/17 per-suite classifier asserts)

OPENENGAGE_TEST_DATABASE_URL='postgres://openengage:oe_test_pass@127.0.0.1:55450/postgres?sslmode=disable' \
  cargo test -p open-engage-engine --test parity_db
# 1 passed; 0 failed (37 DB-backed cases incl. 3 new analytics scenarios on disposable TestDb; PG18 container oe-pg18-base002-v4)

cargo test -p openengage --test parity_analytics
# 1 passed; 0 failed (6 analytics pure cases)

cargo test -p openengage --test parity_routes
# 1 passed; 0 failed (route set equality against real router)

OPENENGAGE_TEST_DATABASE_URL='postgres://openengage:oe_test_pass@127.0.0.1:55450/postgres?sslmode=disable' \
  cargo test -p openengage --test parity_api
# 1 passed; 0 failed (17 real HTTP cases incl. 2 new goldens against spawned server)

rustfmt --edition 2024 --check apps/openengage/tests/parity_analytics.rs \
  apps/openengage/tests/parity_api.rs apps/openengage/tests/parity_routes.rs
rustfmt --edition 2021 --check crates/engine/tests/parity_corpus.rs \
  crates/engine/tests/parity_db.rs crates/storage/src/journeys/signals.rs \
  crates/testkit/src/parity.rs crates/testkit/tests/parity.rs
# ok

cargo clippy --offline -p open-engage-testkit --test parity \
  -p open-engage-engine --test parity_corpus --test parity_db \
  -p openengage --test parity_analytics --test parity_routes --test parity_api \
  -- -D warnings
# ok

python3 scripts/check-sql-boundaries.py
# sql boundary check ok: 73 allowlisted legacy production SQL site(s) across 26 file(s); 0 unallowlisted

shasum -a 256 crates/testkit/fixtures/parity/corpus.json
# 3d57915966d1faca38743456f73dca91766c1695a2c8b10787daa6f693f022ee
```

The `parity_api` HTTP goldens were captured through
`OPENENGAGE_PARITY_DUMP_DIR=...`; two independent runs on disposable `TestDb`
databases produced byte-identical `api.json` dumps (deterministic
projection), and the 15 v3 goldens were unchanged by the destination seeding
order (destination inserted after the v3 captures). Scoped tests only; the
full workspace test suite was not run.

## Goal-branch integration verification

Re-verified on the goal branch after cherry-pick (`8751aed`, `e9f614b`, `a9a04a0`, `b925ccf`; clean cherry-pick, corpus pin unchanged) against disposable PostgreSQL 18 (`oe-pg18-goal`, port `55460`):

- `cargo test -p open-engage-testkit --test parity` — **6 passed, 0 failed**.
- `cargo test -p open-engage-contracts --test wire` — **12 passed, 0 failed**.
- `cargo test -p open-engage-engine --test parity_corpus` — **2 passed, 0 failed**.
- `cargo test -p open-engage-engine --test parity_db -- --test-threads=1` — **1 passed, 0 failed** (37 DB cases).
- `cargo test -p openengage --test parity_api -- --test-threads=1` — **1 passed, 0 failed** (17 HTTP cases).
- `cargo test -p openengage --test parity_analytics --test parity_routes -- --test-threads=1` — **1 + 1 passed, 0 failed**.
- `python3 scripts/check-sql-boundaries.py` — **pass: 0 allowlisted / 0 unallowlisted** (goal branch has the CORE-004 SQL drain applied; task branch verification had 73 allowlisted legacy sites).

Integration status is recorded in `TASK_GRAPH.yaml` and `IMPLEMENTATION_STATUS.md`; `BASE-002` is completed and unblocks `ID-001` and `SEG-001`.

## Limitations

- `parity_db` and `parity_api` require an isolated PostgreSQL 18 admin URL
  (`OPENENGAGE_TEST_DATABASE_URL`) and create/drop a disposable database per
  run; they are not no-database tests.
- DB-backed coverage is representative (37 executable flows), not exhaustive
  over every historical DB scenario; the v1 207 label-only scenarios remain
  pruned.
- HTTP coverage is representative (17 cases / real read and ingest-batch
  endpoints), not all 126 `/v1` operations; the remaining 109 routes are
  covered by route-set equality and wire contract shape tests, not live HTTP
  parity goldens.
- Dashboard coverage in the corpus is limited to storage-level projections
  (`dashboard::overview_metrics`, `analytics::event_volume_hourly`) via the
  DB analytics scenarios. There are no dashboard HTML/Inertia page-props
  goldens; `apps/openengage/tests/dashboard_parity.rs` is separate
  non-corpus storage-level coverage.
- HTTP goldens are deterministic projections of real responses (generated
  UUIDs, timestamps, cursors and hour-boundary-dependent buckets are
  projected to shape/relative fields), not raw byte-for-byte response bodies.
- Provider/webhook tests use deterministic local callback/config fixtures;
  they do not call live SES/Twilio/FCM/APNs networks. The v4
  `api.http.destinations_list` golden exercises the real seeded destination
  read endpoint through `delivery::insert_destination`; it does not dispatch
  a webhook.
- Production behavior changes are limited to the scheduled-signal `user_id`
  bind fix (`crates/storage/src/journeys/signals.rs`) and the v2 visibility
  change for `validate_consent_fields`; no schema changes. The task branch did not edit `IMPLEMENTATION_STATUS.md` or `TASK_GRAPH.yaml`; integration status is recorded on the goal branch.
