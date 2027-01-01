# Frozen parity corpus

`corpus.json` is the differential-oracle corpus for BASE-002
(ADR-022, `TEST_STRATEGY.md` §4). It is embedded at compile time by
`crates/testkit/src/parity.rs` and loaded through `frozen_corpus()`.

## Freeze convention

- **Treat frozen cases as append-only by default.** Do not reorder, reformat,
  or regenerate existing cases or goldens as incidental churn. The SHA-256 pin
  in `crates/testkit/tests/parity.rs` (`FROZEN_CORPUS_SHA256`) must match the
  exact bytes of `corpus.json`.
- **In-place revisions are exceptional and reviewed.** An existing golden may
  be corrected in place only when the reviewed change explains why (a fixed
  fixture/projection or an intentional contract change). Record the edit in
  the revision history below and update `FROZEN_CORPUS_SHA256` in the same
  reviewed change; reviewers inspect the golden diff before accepting the new
  pin. New behaviour coverage is normally added as new cases with new unique
  `id`s and mapped in `coverage`.
- **No production behaviour may be changed to satisfy a golden.** If the
  expected behaviour changed intentionally, that is a contract change and
  needs its own reviewed corpus update; divergences from the frozen corpus
  fail the parity gate.
- **Provenance.** Pure/engine cases come from real domain/engine functions.
  DB-backed scenarios come from real engine/storage flows on a disposable
  PostgreSQL 18 `TestDb`. `api.http` goldens are captured from a real spawned
  `openengage` server against a disposable PostgreSQL 18 `TestDb` and frozen
  through the deterministic projections in
  `apps/openengage/tests/parity_api.rs` (timestamps/IDs/cursors replaced by
  shape markers, dynamic analytics/usage fields projected). No fabricated
  values or timestamps are permitted; synthetic identifiers only. No PII or
  secrets.
- **Structure.** Envelope keys are `corpus_version` (`4`), `frozen_at`
  (`YYYY-MM-DD`), `cases`, and `coverage`. Each case is `{id, input,
  expected}`; every `input` declares a dispatch `kind`. Every case id must be
  unique, non-empty, and referenced by at least one coverage category and at
  least one `feature.F*` category.

## Revision history

- **v1** (commit `f5996bb`): 475 cases, 268 pure/replayable plus 207 frozen
  contract goldens. Review found the frozen contract kinds were label-only
  (never executed) and DB-backed coverage was too broad to verify.
- **v2** (commit `376f2b4`, 2026-12-31): 426 cases. The 268 non-API
  pure/replayable cases were preserved byte-for-byte; 19 executable
  DB/engine cases were added and 68 label-only/overbroad cases were removed.
  In place, 4 existing late-event IDs and
  `consent.scenario.validation_errors` were revised to executable fixtures
  (not "5 late + 1 consent added"; 2 late cases were added and 4 late cases
  removed), and the 4 `analytics.pure` helper cases and 3 identity scenarios
  were revised; all 127 `api.request` goldens were regenerated from the
  corrected `wire.json` fixture.
- **v3** (commit `486e133`, 2026-12-31): 362 cases. The 127 synthetic
  `api.request` cases and the `wire.json`-projection evaluator were removed
  and replaced by 15 executable `api.http` cases run against a real spawned
  server (`apps/openengage/tests/parity_api.rs`), with goldens frozen from
  the actual deterministic HTTP projections. Added 35 pure cases executed
  against real code: 2 `analytics.pure` (multi-hour zero-fill gaps and
  exact-end boundary/duplicate overwrite), 23 `connector.pure` (real
  `crates/connectors`: registry/catalog manifests, validation, credential
  redaction, webhook signature/backoff), and 10 `import.pure` (real import
  presets/mapping/preview). Added 13 DB-backed executable scenarios: hourly
  analytics rollup gaps/boundary/duplicates, SES callbacks and suppression,
  Twilio failed transitions, delivery ambiguous reconcile, delivery ledger
  lifecycle and DLQ, 7 journey runtime scenarios (event/segment/scheduled
  triggers, split+goal, exit-while-waiting, re-entry+frequency cap, quiet
  hours defer), and late-event window/reorder/duplicate membership. All 299
  non-`api.request` v2 cases were retained unchanged.
- **v4** (this corpus, 2026-12-31): 367 cases. Appended 5 executable cases
  and left all 362 v3 cases (including the 15 v3 `api.http` goldens)
  unchanged: 3 DB-backed `analytics.scenario` cases exercising real
  `storage::dashboard::overview_metrics` and
  `storage::analytics::event_volume_hourly` flows — top-journey entered-count
  ties broken by `journey_id ASC` with the top-5 cut, overview late-receipt
  series versus cohort channel rates, and late event insert/dedupe plus a
  partition-moving update through the hourly rollup — and 2 `api.http`
  goldens captured from the real spawned server: static segment members
  (`F4`) and seeded destinations list (`F8`). Coverage maps the 2 new late
  cases under `late`, all 3 scenarios under `analytics`, and both HTTP cases
  under `api` and `F16`; every `F1`–`F16` now has at least one `api.http`
  golden.

- **v5** (this corpus, 2027-01-01, PROD-003/STO-008/SEG-001/SEG-004 intentional contract updates): 367 cases. Updated frozen goldens for intentional contract changes: erasure saga step vocabulary widened to 12 steps (blocks/search/export steps) in `erasure.pure.steps` and `api.http.privacy_erasure`; `api.http.segments_list` includes additive `planner_mode`/`expiry_mode` fields; import preview mapping YAML hashes reflect deterministic selector serialization order. All other goldens unchanged; SHA pin updated.

## Dispatch and execution suites

Every corpus case is executed through `DifferentialOracle` with the frozen
golden as the legacy baseline (`case.expected.clone()`) and the live current
implementation as the candidate:

- **Engine replay — 307 cases** in `crates/engine/tests/parity_corpus.rs`:
  `rule.ast` (57), `rule.validation` (40), `rule.events` (48:
  `eval`/`collect`/`duration`/late parsing, excluding DB `dedupe_ingest`),
  `identity.pure` (42), `static.csv` (11), `delivery.template` (29),
  `delivery.pure` (24), `journeys.pure` (16), `erasure.pure` (6),
  `consent.scenario.validation_errors` (1), `connector.pure` (23, real
  `crates/connectors` code), and `import.pure` (10, real import engine code).
- **App analytics — 6 cases** in
  `apps/openengage/tests/parity_analytics.rs`: `analytics.pure`
  (`parse_hour_range` and `dense_buckets`, including multi-hour gaps and
  exact-end boundary/duplicate overwrite).
- **Database-backed — 37 cases** in `crates/engine/tests/parity_db.rs`:
  `identity.scenario` (7), `consent.scenario` (2), `suppression.scenario`
  (2), `static.import` (2), `snapshots.capture` (2), `erasure.scenario` (2),
  `delivery.provider` (3: Twilio transitions, SES callbacks/suppression,
  Twilio failed transitions), `delivery.scenario` (2: ambiguous reconcile,
  ledger lifecycle/DLQ), `analytics.scenario` (4: hourly rollup
  gaps/boundary/duplicates, overview top-journey ties, overview late
  receipts, late event insert/partition-moving update rollup),
  `late.scenario` (1), `journeys.scenario` (7), `journeys.validate` (1),
  `journeys.runtime` (1), and `rule.events` `dedupe_ingest` (1). These
  execute real engine/storage flows on a disposable PostgreSQL 18 `TestDb`
  database and compare the resulting projections through the oracle.
- **Real HTTP API — 17 cases** in `apps/openengage/tests/parity_api.rs`:
  `api.http` cases for usage, limits, analytics event-volume, segments list,
  static segment members, journeys, templates, channel summary/providers,
  seeded destinations list, connector catalog, import presets, auth 401/403
  problem details, privacy erasure request, and batch receipt v2/v1 fallback.
  The test boots the real app binary against a disposable migrated `TestDb`,
  performs real authenticated HTTP requests, asserts exact corpus/captured-ID
  equality, and compares deterministic projections through the oracle.

Execution totals: **307 engine + 6 app analytics + 37 DB + 17 HTTP = 367**.

Route coverage of `crates/contracts/fixtures/wire.json` is derived from the
real router in `apps/openengage/tests/parity_routes.rs`: it builds the
all-in-one application, reads `Application::routes()`, filters the `/v1`
routes (excluding the framework `/{fallback}` route), and asserts exact set
equality with the 126 fixture endpoints. `wire.json` remains the frozen
contract fixture for endpoint groups/OpenAPI coverage; no corpus case is
derived from it anymore.

## Coverage limits

- **17 of 126 `/v1` routes** have live HTTP parity goldens. The other routes
  are covered by router/fixture route-set equality and wire contract shape
  checks, not by `api.http` cases.
- **Dashboard coverage is storage-projection only.** No dashboard HTML or
  Inertia page-props golden exists in this corpus. The 3 new
  `analytics.scenario` cases exercise `storage::dashboard::overview_metrics`
  and `storage::analytics::event_volume_hourly` projections only; the
  existing `apps/openengage/tests/dashboard_parity.rs` is separate,
  non-corpus storage-level test coverage.

## Updating the pin

After a reviewed corpus change:

```sh
shasum -a 256 crates/testkit/fixtures/parity/corpus.json
```

Replace `FROZEN_CORPUS_SHA256` in `crates/testkit/tests/parity.rs` and run:

```sh
CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 cargo test -p open-engage-testkit --test parity
CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 cargo test -p open-engage-contracts --test wire
CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 cargo test -p open-engage-engine --test parity_corpus
OPENENGAGE_TEST_DATABASE_URL='<isolated-postgres18-admin-url>' \
  CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 cargo test -p open-engage-engine --test parity_db
CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 cargo test -p openengage --test parity_analytics
CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 cargo test -p openengage --test parity_routes
OPENENGAGE_TEST_DATABASE_URL='<isolated-postgres18-admin-url>' \
  CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 cargo test -p openengage --test parity_api
```
