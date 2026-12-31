# BASE-002 — Evidence

- **Task:** Freeze parity test corpus and differential oracle harness (ADR-022, `TEST_STRATEGY.md` §4)
- **Branch:** `desxz/base-002-parity` (base `37f5a2a`)
- **Status:** complete

## Delivered

- `crates/testkit/src/parity.rs`: `ParityCase { id, input, expected }`,
  `ParityCorpus`, structural validation (`from_json_str`/`validate`),
  `frozen_corpus()`, object-safe `ParityEvaluator`,
  `DifferentialOracle::new(cases).compare(legacy, candidate) -> ParityReport`,
  and loud failure types `Divergence`, `GoldenMismatch`, `EvaluationError`.
- `crates/testkit/fixtures/parity/corpus.json`: frozen deterministic corpus
  (`corpus_version: 1`, `frozen_at: 2026-12-31`), SHA-256 pinned in
  `crates/testkit/tests/parity.rs`.
- `crates/testkit/fixtures/parity/README.md`: immutable-freeze convention,
  review/additions process, dispatch kinds, and pin-update instructions.
- `crates/testkit/tests/parity.rs`: oracle tests (matching, divergence,
  golden mismatch, evaluation errors, corpus validation) plus hash pin,
  required-category, and `input.kind` checks.
- `crates/engine/tests/parity_corpus.rs`: replays every pure/replayable corpus
  case against the real domain/engine/storage implementations through the
  same `DifferentialOracle`, and classifies every remaining case as one of the
  declared frozen contract kinds (fails on an unclassified kind/scenario).
- `crates/contracts/fixtures/wire.json`: additive `v1_endpoint_groups`
  extension for every `/v1` endpoint group (existing `scopes`, `error_codes`,
  `timestamps`, `receipts`, `receipts_v2` sections untouched).
- `crates/contracts/tests/wire.rs`: tests asserting the existing sections stay
  unchanged, all registered `/v1` operations are present, endpoints are
  well-formed, and representative response shapes are preserved.

## Corpus coverage summary

- **475 cases** total: **268 replayable** + **207 frozen contract goldens**
  (including **127 `api.request`** cases: 126 endpoint goldens plus one group
  summary), mapped into all 13 required categories and `feature.F1`–`feature.F16`.

| Area | Cases |
| --- | ---: |
| `rule.ast` (all 6 node types, 9 attribute ops, 7 filter ops, lowering errors/limits) | 57 |
| `rule.validation` (engine validator + domain validator errors/limits/retention) | 40 |
| `rule.events` (39 eval, 2 collect, 2 duration, 8 late/reorder/duplicate) | 51 |
| `identity` (42 pure identity ops, 17 merge/unmerge/quarantine scenarios) | 59 |
| `static` (11 CSV parse cases, 3 import/provenance cases) | 14 |
| `snapshots` (capture/preview 505, idempotency, errors, snapshot segment, frozen CSV) | 12 |
| `consent` (effective/history ordering, validation, audit, errors) | 5 |
| `suppression` (reasons/channels, upsert hash/audit, errors, bridge errors) | 4 |
| `erasure` (6 pure CSV/steps, 5 request/steps/canary/retention/DSAR scenarios) | 11 |
| `delivery` (29 templates, 24 pure tokens/ids/cursors, 7 provider, 3 scenario) | 63 |
| `journeys` (16 pure AB/message-id, 2 validation, 9 runtime scenarios) | 27 |
| `analytics` (hour-range parsing, dense buckets, response keys) | 5 |
| `api` (126 endpoints across 12 groups + group summary) | 127 |

`feature.F1`–`feature.F16` map the `FEATURE_PARITY_MATRIX.md` rows to relevant
case ids; every case id is unique, non-empty, and referenced by coverage.

## Wire fixture extension

`v1_endpoint_groups` contains 12 groups / 126 endpoints, all with prefix `/v1`:
ingest 7, profiles 9, segments 13, journeys 11, delivery 15, privacy 8,
admin 3, workflows 7, connectors 19, channels 22, imports 11, analytics 1.
The extension is purely additive (`3249` insertions, `0` deletions in
`wire.json`); existing fixture sections retain their exact values and error
code count (30).

## Verification

RED captured before replacing the placeholder corpus:

- `cargo test -p open-engage-engine --test parity_corpus` failed on
  `every_corpus_kind_is_classified_as_replayable_or_frozen`
  (`expected frozen contract goldens`) and
  `pure_corpus_cases_replay_against_frozen_goldens`
  (`case placeholder: golden mismatch`).

GREEN after freezing corpus and pinning SHA-256
(`c38f76928faf0cb88a6ec30497d1fba81b91da66d46fce6d4438562a8b9eb43b`):

```sh
CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 cargo test -p open-engage-testkit --test parity
# 6 passed; 0 failed

CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 cargo test -p open-engage-engine --test parity_corpus
# 2 passed; 0 failed

CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 cargo test -p open-engage-contracts --test wire
# 12 passed; 0 failed
```

`rustfmt --edition 2021 --check` on touched Rust files passes after formatting
the new/changed test and harness files.

## Limitations

- DB-backed scenarios (`identity.scenario`, `static.import`, `snapshots.*`,
  `consent.scenario`, `suppression.scenario`, `erasure.scenario`,
  `delivery.provider`/`delivery.scenario`, `journeys.validate`/`runtime`) and
  `analytics.pure`/`api.request` goldens are frozen contract projections
  derived from the referenced source paths/tests and are structurally
  validated; they were not executed against a live PostgreSQL/HTTP server in
  this session.
- No production behavior, schema, `IMPLEMENTATION_STATUS.md`, or
  `TASK_GRAPH.yaml` was changed.
