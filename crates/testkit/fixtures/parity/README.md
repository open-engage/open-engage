# Frozen parity corpus

`corpus.json` is the differential-oracle corpus for BASE-002
(ADR-022, `TEST_STRATEGY.md` §4). It is embedded at compile time by
`crates/testkit/src/parity.rs` and loaded through `frozen_corpus()`.

## Freeze convention

- **Immutable once frozen.** Do not edit, reorder, reformat, or regenerate
  existing cases or goldens in place. The SHA-256 pin in
  `crates/testkit/tests/parity.rs` (`FROZEN_CORPUS_SHA256`) must match the
  exact bytes of `corpus.json`.
- **Additions require review.** New behaviour coverage is added as new cases
  (new unique `id`), mapped in `coverage`, and recorded in the same reviewed
  change as an intentional `FROZEN_CORPUS_SHA256` update. Reviewers inspect
  the golden diff before accepting the new pin.
- **No production behaviour may be changed to satisfy a golden.** If the
  expected behaviour changed intentionally, that is a contract change and
  needs its own reviewed corpus update; divergences from the frozen corpus
  fail the parity gate.
- **Provenance.** Every input and expected value is derived from the current
  source behaviour (domain/engine pure functions, storage/engine tests, and
  `/v1` wire handlers/`crates/contracts/fixtures/wire.json`). No fabricated
  values or timestamps are permitted; synthetic identifiers only. No PII or
  secrets.
- **Structure.** Envelope keys are `corpus_version` (`2`), `frozen_at`
  (`YYYY-MM-DD`), `cases`, and `coverage`. Each case is `{id, input,
  expected}`; every `input` declares a dispatch `kind`. Every case id must be
  unique, non-empty, and referenced by at least one coverage category.

## Revision history

- **v1** (commit `f5996bb`): 475 cases, 268 pure/replayable plus 207 frozen
  contract goldens. Review found the frozen contract kinds were label-only
  (never executed) and DB-backed coverage was too broad to verify.
- **v2** (this corpus, 2026-12-31): 426 cases. The 268 pure/replayable cases
  are preserved byte-for-byte by id/input/expected. Label-only projections
  were replaced by executable suites: DB-backed scenarios pruned to 21
  representative real flows in `crates/engine/tests/parity_db.rs`, 4
  `analytics.pure` cases executed in
  `apps/openengage/tests/parity_analytics.rs`, 5 pure late-event parsing
  cases, and 1 pure consent-field validation case added to
  `crates/engine/tests/parity_corpus.rs`. The 127 `api.request` goldens were
  regenerated from the corrected `crates/contracts/fixtures/wire.json`.

## Dispatch and execution suites

Every corpus case is executed through `DifferentialOracle` with the frozen
golden as the legacy baseline (`case.expected.clone()`) and the live current
implementation as the candidate:

- **Engine replay — 401 cases** in `crates/engine/tests/parity_corpus.rs`:
  `rule.ast`, `rule.validation`, `rule.events` (`eval`, `collect`,
  `duration`, 5 `late_reorder_duplicates`), `identity.pure`, `static.csv`,
  `delivery.template`, `delivery.pure`, `journeys.pure`, `erasure.pure`,
  `consent.scenario` (`consent_validation`), and `api.request` (126 endpoint
  goldens + group summary projected from `wire.json`).
- **App analytics — 4 cases** in
  `apps/openengage/tests/parity_analytics.rs`: `analytics.pure`
  (`parse_hour_range`, `dense_buckets`).
- **Database-backed — 21 cases** in `crates/engine/tests/parity_db.rs`:
  `identity.scenario` (7), `consent.scenario` (2), `suppression.scenario`
  (2), `static.import` (2), `snapshots.capture` (2), `erasure.scenario` (2),
  `delivery.provider` (1), `journeys.validate` (1), `journeys.runtime` (1),
  and `rule.events` `dedupe_ingest` (1). These execute real engine/storage
  flows on a disposable PostgreSQL 18 `TestDb` database and compare the
  resulting projections through the oracle.

Route coverage of `crates/contracts/fixtures/wire.json` is derived from the
real router in `apps/openengage/tests/parity_routes.rs`: it builds the
all-in-one application, reads `Application::routes()`, filters the `/v1`
routes (excluding the framework `/{fallback}` route), and asserts exact set
equality with the 126 fixture endpoints.

## Updating the pin

After a reviewed corpus change:

```sh
shasum -a 256 crates/testkit/fixtures/parity/corpus.json
```

Replace `FROZEN_CORPUS_SHA256` in `crates/testkit/tests/parity.rs` and run:

```sh
CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 cargo test -p open-engage-testkit --test parity
CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 cargo test -p open-engage-engine --test parity_corpus
OPENENGAGE_TEST_DATABASE_URL='<isolated-postgres18-admin-url>' \
  CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 cargo test -p open-engage-engine --test parity_db
CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 cargo test -p openengage --test parity_analytics
CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 cargo test -p openengage --test parity_routes
CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 cargo test -p open-engage-contracts --test wire
```
