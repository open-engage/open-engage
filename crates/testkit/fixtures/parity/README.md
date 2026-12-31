# Frozen parity corpus

`corpus.json` is the immutable differential-oracle corpus for BASE-002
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
- **Structure.** Envelope keys are `corpus_version` (`1`), `frozen_at`
  (`YYYY-MM-DD`), `cases`, and `coverage`. Each case is `{id, input,
  expected}`; every `input` declares a dispatch `kind`. Every case id must be
  unique, non-empty, and referenced by at least one coverage category.
- **Dispatch.** Pure/replayable kinds (`rule.ast`,
  `rule.validation`, `rule.events` eval/collect/duration,
  `identity.pure`, `static.csv`, `delivery.template`, `delivery.pure`,
  `journeys.pure`, `erasure.pure`) are replayed against the implementation in
  `crates/engine/tests/parity_corpus.rs`. DB-backed scenarios and wire
  goldens (`identity.scenario`, `static.import`, `snapshots.*`,
  `consent.scenario`, `suppression.scenario`, `erasure.scenario`,
  `delivery.provider`, `delivery.scenario`, `journeys.validate`,
  `journeys.runtime`, `analytics.*`, `api.request`, `rule.events`
  `late_reorder_duplicates`) are frozen contract goldens derived from the
  source paths and tests named in `docs/engineering/evidence/BASE-002.md`.

## Updating the pin

After a reviewed corpus change:

```sh
shasum -a 256 crates/testkit/fixtures/parity/corpus.json
```

Replace `FROZEN_CORPUS_SHA256` in `crates/testkit/tests/parity.rs` and run:

```sh
cargo test -p open-engage-testkit --test parity
cargo test -p open-engage-engine --test parity_corpus
```
