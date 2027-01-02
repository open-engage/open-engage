> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# SRCH-001 completion evidence

- **Task:** SRCH-001 — Transactional entity search indexes in PostgreSQL
- **Status:** completed (independent review approved; integrated on goal branch at `302a1f6` with follow-up `e6fd99b`)
- **Date:** 2026-12-31
- **Branch:** `desxz/srch-001-entity-search` (base `2be45bc`); integrated onto goal branch at `302a1f6` (feature) and `e6fd99b` (review fix)
- **Owner role:** search-engineer
- **References:** `docs/engineering/specifications/search-engine.md`, ADR-010, ADR-016, ADR-017/MIG-002, `SYSTEM_INVARIANTS.md` (INV-D3, INV-I3, INV-R1, INV-R4), `docs/engineering/benchmarks/methodology.md`
- **Test databases:** disposable PostgreSQL 18.7 container `oe-pg18-srch001` (port `55447`), torn down after verification. Existing `oe-pg18-base002`/`oe-pg18-exp004` containers were not touched. Integration re-verification used `oe-pg18-goal` (port `55460`), torn down afterwards.
- **Integration note:** migration `0018_entity_search_indexes.sql` remains version 18 on the goal branch; DUR-002's checkpoint migration landed after it as version 19 (`0019_checkpoint_protocol.sql`), so the chain head is now 19 and future-version probes are 20. The SRCH 0018 migration test now applies `[18, 19]` and deletes `version >= 18` when rerunning; no changes to 0018 SQL or SRCH storage code were needed. Independent review `approved` at `e6fd99b`.

## Acceptance criteria mapping

1. **Profile/entity filters use indexed columns/trigram where available with fallback — met.**
   - Additive migration `crates/migrators/migrations/0018_entity_search_indexes.sql` is registered as version 18 `entity_search_indexes` in `crates/migrators/src/lib.rs` (chain length 18, head moved 17 → 18 on the task branch; goal chain head is 19 after DUR-002's `0019_checkpoint_protocol.sql`).
   - Derived search tables `identity.profile_attributes(user_id, attr_key, attr_value)` and `identity.profile_tags(user_id, tag)` have composite primary keys and `ON DELETE CASCADE` foreign keys to `identity.profiles`; they are maintained in the same transaction as profile writes by trigger `identity.profiles_sync_search_index` / function `identity.profiles_sync_search_index()` (INSERT/UPDATE/DELETE, no-op update guard when attributes/tags are unchanged).
   - Migration backfills derived rows from `identity.profiles` (`jsonb_each_text` excluding SQL NULL values; `DISTINCT unnest(tags)` excluding NULL tags) and creates additive indexes `profile_attributes_lookup_idx (attr_key, attr_value, user_id)`, `profiles_directory_order_idx (last_seen_at DESC, user_id)`, and `identifiers_value_user_idx (value) INCLUDE (user_id)`.
   - Optional `pg_trgm` branch detects an already-installed extension in `pg_extension`/`pg_namespace` and creates `profiles_user_id_trgm_idx`, `profiles_attributes_trgm_idx`, and `profile_tags_tag_trgm_idx` with schema-qualified `gin_trgm_ops`. The migration never runs `CREATE EXTENSION`.
   - `EntitySearch` in `crates/storage/src/search.rs` implements the indexed profile query (`q_matches` UNION over profiles/attributes/tags/identifiers, `attr_matches` with AND semantics and multi-value repeated-key support, consent filters copied from the legacy SQL, shared hydration) plus W1 lookups (`lookup_profile`, `lookup_profile_by_email_hash`, `lookup_profile_by_phone_hash`, `lookup_profile_by_identifier`, `lookup_segment`, `lookup_journey`), `capabilities`, `explain_profiles_index`, `verify_derived_index`, and `rebuild_derived_index`.
   - `crates/storage/src/dashboard.rs` keeps the legacy query as `profiles_index_legacy`; `dashboard::profiles_index` dispatches directly to `profiles_index_legacy` when the flag leaves legacy mode (preserving the baseline `StorageError` contract) and to `EntitySearch::profiles_index` in indexed mode. The handler (`apps/openengage/src/http/handlers/dashboard/profiles.rs`) is unchanged: HTTP status/payload contract and wire types are preserved.
2. **Query latency measured on representative cardinalities; extension optionality documented — met.**
   - Published artifact `benchmarks/results/SRCH-001/20261231T175120Z/` (label **Measured (this goal)**) contains raw samples, query plans, config, fixture manifest, environment, summary, and `SHA256SUMS` for 10,000 and 50,000 profiles on release PostgreSQL 18 without `pg_trgm`.
   - Extension optionality is documented in the migration header/comments and below ("Extension optionality and fallback").
3. **No new mandatory extension required for default install — met.**
   - Default `TestDb::fresh` has no `pg_trgm`; `capabilities()` reports `pg_trgm = false`, `trigram_indexes = false`, `derived_index_present = true`; the parity/default/explain tests pass without the extension. The optional trigram branch test explicitly creates `pg_trgm` before migrating and asserts all three GIN indexes and parity.

## Interfaces, migration chain, flag, and error model

- **Repository:** `EntitySearch::new(pool)` (reads `OPENENGAGE_ENTITY_SEARCH_INDEXED` at construction), `EntitySearch::legacy(pool)`, `EntitySearch::indexed(pool)`, `mode()`; `profiles_index(&ProfileFilter)`, `explain_profiles_index(&ProfileFilter)`, W1 lookups listed above, `capabilities()`, `verify_derived_index()`, `rebuild_derived_index()`. `QueryMode` is `Legacy | Indexed`; `SearchCapabilities` and `DerivedIndexReport` are exposed.
- **Feature flag:** `OPENENGAGE_ENTITY_SEARCH_INDEXED`; strict truthy `1`, `true`, `yes`, `on` (trimmed, case-insensitive) enable the indexed path. Unset, empty, unrecognized, or falsy values keep the legacy path, which remains the default. The flag is evaluated at `EntitySearch` construction; rollback is flag-off to the retained legacy query.
- **Errors:** `EntitySearchError` has `code()` and `retryable()`:
  - `Db { retryable }` → `entity_search.db_error`; retryability comes from the existing `durable::is_retryable_db_error` classification; `Display` is the static `"database error"` and raw driver/server detail is discarded.
  - `InvalidInput { field, code, detail }` → stable validation codes `entity_search.invalid_limit`, `entity_search.invalid_user_id`, `entity_search.invalid_hash`, `entity_search.invalid_identifier`, and fallback `entity_search.invalid_input`; not retryable.
  - `StaleDerivedIndex` → `entity_search.stale_derived_index`; not retryable; static sanitized message.
  - Validation bounds: `limit >= 1`; user id 1..=128 characters with no whitespace; email/phone hash exactly 32 bytes; identifier type in `email|phone|anonymous_id|external_id|device_id`, value 1..=255 characters, and email/phone values must be 64 lowercase hex characters.
  - The SQL boundary check confirms no production SQL outside `crates/storage`/`crates/migrators`. User inputs are bound parameters; only static SQL fragments and the extension schema identifier (quoted with `%I` in migration DDL) are interpolated.
  - `dashboard::profiles_index` preserves its existing `storage::Result<ProfilesPage>` signature. With the flag off (legacy default) it dispatches directly to `profiles_index_legacy`, preserving the baseline `StorageError` type/detail/retryability: DB failures stay `StorageError::Db(sqlx::Error)` (driver detail preserved) and invalid `limit` remains `StorageError::Invalid("limit must be positive")`. With the flag on (indexed mode) it calls `EntitySearch::profiles_index` and maps `InvalidInput` detail / sanitized failures into `StorageError::Invalid` (e.g. `"database error"`); direct `EntitySearch` callers get typed sanitized codes/retryability. The handler still logs and returns the existing generic `internal_error` 500. No failure is converted into an empty page.

## Correctness invariants and concurrency

- **INV-D3 (derived representation rebuildable without affecting canonical source):** migration backfill is a pure projection of canonical `attributes`/`tags`; `verify_derived_index()` compares both directions (`EXCEPT` both ways) and returns `entity_search.stale_derived_index` on missing/extra/differing rows. `rebuild_derived_index()` runs in one transaction, takes `LOCK TABLE identity.profiles IN SHARE MODE` then `LOCK TABLE identity.profile_attributes, identity.profile_tags IN EXCLUSIVE MODE`, deletes and reinserts derived rows, and returns row counts; the test confirms canonical JSON/tags are unchanged, rebuilding is idempotent, and the trigger still maintains rows after rebuild.
- **INV-I3 (erasure propagation):** derived tables reference profiles with `ON DELETE CASCADE`; the erasure test calls `open_engage_storage::security::delete_identity_rows` and asserts both derived tables contain zero rows for the erased user.
- **Bounds/security:** validation bounds above; sanitized errors; parameterized DML; no PII/secrets in log/error text (tests assert table/relation/user identifiers do not appear in rendered errors).
- **Concurrency:** multi-threaded test (`4` worker threads) runs concurrent profile writers (trigger-maintained derived rows), concurrent `rebuild_derived_index`/`verify_derived_index` loops, and concurrent readers; after joins, verification reports exact counts and indexed results match legacy. Rebuild locks serialize rebuilds against trigger writers while profile readers remain unblocked by the derived-table locks.
- **Failure behavior:** missing derived table returns an error from the indexed path (never empty results); the legacy path still succeeds without the derived table; dropping canonical profiles makes both paths fail. Invalid filters fail with stable codes. In legacy mode `dashboard::profiles_index` preserves baseline `StorageError::Db(sqlx::Error)` detail and `StorageError::Invalid("limit must be positive")` validation text; indexed mode keeps `EntitySearch`'s sanitized typed errors and maps them to sanitized `StorageError` values. The regression test asserts both contracts.

## Extension optionality and fallback

- Default install and default query path require only PostgreSQL 18 core features. Migration 0018 does not install `pg_trgm`, and no production code calls `CREATE EXTENSION`.
- If a DBA preinstalls `pg_trgm` before 0018, the migration creates the three GIN trigram indexes; the indexed query can then use trigram indexes for `ILIKE '%...%'` substring branches (verified by EXPLAIN tests after flushing GIN pending lists with `gin_clean_pending_list`).
- Without `pg_trgm`, substring `q` search still scans profiles/attributes/tags (derived tables remove per-row tag unnesting); attribute equality uses `profile_attributes_lookup_idx`, directory pagination uses `profiles_directory_order_idx`, and identifier search can use `identifiers_value_user_idx`. The legacy query remains available via flag-off and is behaviorally identical (parity tests).

## TDD evidence

- Wrote `crates/engine/tests/entity_search.rs` first; `cargo test -p open-engage-engine --test entity_search --no-run --offline` failed RED with 35 errors (unresolved `open_engage_storage::search` module/imports) before the repository/migration existed.
- After implementing migration 0018 and the storage repository, the integration suite passed GREEN with 9 initial tests: parity, derived sync/rebuild/verify/erasure, W1 lookups, default no-extension path with vanilla index EXPLAIN checks, optional trigram branch with index/explain checks, sanitized typed failures, feature flag selection, 10k-cardinality completion, and the multi-threaded concurrency test.
- Independent-review follow-up: added `dashboard_legacy_error_contract_is_preserved_while_indexed_path_is_sanitized` first; RED failed with `legacy DB failure must stay StorageError::Db, got Invalid("database error")` before the dispatch fix. After `dashboard::profiles_index` began dispatching legacy mode directly to `profiles_index_legacy`, the suite passes GREEN with 10 tests (legacy invalid-limit text and `StorageError::Db` detail preserved; indexed dashboard error stays sanitized `Invalid("database error")`; direct indexed error remains `entity_search.db_error`, non-retryable).
- Migrator tests were added for the 0018 upgrade/backfill/trigger/idempotent-rerun behavior and optional trigram index branch (`migration_0018_adds_entity_search_indexes_and_backfills_derived_tables`, `migration_0018_creates_optional_trigram_indexes_only_when_extension_preexists`) and pass with head-18 parity/adoption tests.
- Test-driven corrections observed during GREEN: parity assertion corrected to `consents["granted"] == 2`; trigram EXPLAIN test flushes pending GIN lists to model post-vacuum planner state; environment-flag test serializes process env mutation with a `tokio::sync::Mutex` after clippy flagged `await_holding_lock`.
- Benchmark harness `crates/engine/examples/entity_search_latency.rs` verifies fixture counts, legacy/indexed parity, expected totals, derived-index verification, and W1 results before timing.

## Files changed

- **New:**
  - `crates/migrators/migrations/0018_entity_search_indexes.sql`
  - `crates/storage/src/search.rs`
  - `crates/engine/tests/entity_search.rs` (10 tests, including the legacy error-contract regression)
  - `crates/engine/examples/entity_search_latency.rs`
  - `benchmarks/results/SRCH-001/20261231T175120Z/` (artifact: `README.md`, `summary.md`, `summary.json`, `raw/samples.jsonl`, `query-plans/*.txt`, `config.json`, `fixture-manifest.json`, `environment.txt`, `SHA256SUMS`; includes the appended §4 variance/deviation note in `README.md`/`summary.md`)
  - `docs/engineering/evidence/SRCH-001.md` (this record)
- **Modified:**
  - `crates/migrators/src/lib.rs` — register version 18 `entity_search_indexes` (goal chain length 19 after DUR-002 integration).
  - `crates/migrators/tests/migration_runner.rs` — head 18, 0017 applied range, 0018 upgrade/backfill/optional-trigram tests.
  - `crates/migrators/tests/event_volume_rollup.rs` — ledger version expectations at head 18.
  - `crates/storage/src/dashboard.rs` — legacy path retained with direct legacy dispatch preserving baseline `StorageError` behavior, indexed dispatch wrapper, shared hydration, `PartialEq` on page/row types, `LATEST_CONSENT` visibility.
  - `crates/storage/src/durable.rs` — `is_retryable_db_error` visibility for search error mapping.
  - `crates/storage/src/identity.rs` — `PROFILE_COLS`/`map_profile` visibility; rustfmt import ordering.
  - `crates/storage/src/lib.rs` — export `pub mod search`.
  - `crates/engine/Cargo.toml` — dev-dependency `open-engage-migrators`; `Cargo.lock` updated.
  - `crates/testkit/tests/lifecycle.rs` — head/ledger expectations at 18.
  - `apps/openengage/tests/runtime.rs` — ledger counts/versions and migration-18 checksum expectations.
  - `docs/engineering/implementation/tasks/SRCH-001.md` — status set to `in-review` only.
- No changes to `TASK_GRAPH.yaml`, `IMPLEMENTATION_STATUS.md`, `TECHNOLOGY_DECISIONS.md`, or `OPEN_QUESTIONS.md`.

## Verification (follow-up final state)

DB-backed commands ran with `OPENENGAGE_TEST_DATABASE_URL=postgres://openengage:oe_test_pass@127.0.0.1:55447/postgres` and `CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 --offline` against disposable PostgreSQL 18.7 container `oe-pg18-srch001`:

- `cargo test -p open-engage-engine --test entity_search -- --test-threads=1` — **10 passed, 0 failed** (includes new `dashboard_legacy_error_contract_is_preserved_while_indexed_path_is_sanitized`; RED before fix, GREEN after).
- `cargo test -p open-engage-storage` — **14 unit + 6 `storage_traits` passed, 0 failed**.
- `cargo test -p openengage --test dashboard_parity --test dashboard_reads -- --test-threads=1` — **8 + 2 passed, 0 failed**.
- `cargo clippy -p open-engage-storage -p open-engage-engine --all-targets --offline -- -D warnings` — **clean**.
- `python3 scripts/check-sql-boundaries.py` — **pass: 0 allowlisted legacy production SQL sites across 0 files; 0 unallowlisted**.
- `./scripts/check-dependencies.sh` — **pass: 10 workspace packages, 44 reviewed duplicate versions; SQL boundary self-tests 24 OK**.
- `rustfmt --edition 2021 --config skip_children=true --check crates/storage/src/dashboard.rs crates/engine/tests/entity_search.rs` — **clean**.
- Artifact `benchmarks/results/SRCH-001/20261231T175120Z/SHA256SUMS` verified after README/summary/environment updates (`shasum -a 256 -c` all OK); `raw/samples.jsonl` SHA-256 remained unchanged (`e26a58caaeec2fed2b9a8d3633d7a748e71ddea9d07419e7c3635ffbdb9fe655`) and no raw samples were altered.
- Disposable container `oe-pg18-srch001` and `target/` were removed after verification. Full workspace tests/benchmarks were not run (scoped packages/suites only).

Previously verified at `617abc2` and not affected by the follow-up code/test edits: `cargo test -p open-engage-migrators` (36 passed), `cargo test -p open-engage-testkit` (1 unit + `lifecycle` 5 + `missing_url` 1 passed), `cargo test -p openengage --test runtime` (9 passed), and five-package clippy. The follow-up touched only `crates/storage/src/dashboard.rs`, `crates/engine/tests/entity_search.rs`, artifact docs/hashes, and this evidence record.

## Goal-branch integration verification

Re-verified on the goal branch after cherry-pick (`302a1f6`, `e6fd99b`) against disposable PostgreSQL 18 (`oe-pg18-goal`, port `55460`) with head 19:

- `cargo test -p open-engage-engine --test entity_search -- --test-threads=1` — **10 passed, 0 failed**.
- `cargo test -p openengage --test dashboard_parity --test dashboard_reads -- --test-threads=1` — **8 + 2 passed, 0 failed**.
- `cargo test -p open-engage-storage` — **16 unit + 6 `storage_traits` passed, 0 failed**.
- `cargo test -p open-engage-migrators -- --test-threads=1` — **37 passed, 0 failed** (0018 tests updated for head 19; 0019 DUR-002 migration test added).
- `cargo test -p open-engage-testkit` — **1 unit + 5 `lifecycle` + 1 `missing_url` passed, 0 failed**.
- `cargo test -p openengage --test runtime -- --test-threads=1` — **9 passed, 0 failed**.
- `python3 scripts/check-sql-boundaries.py` — **pass: 0 allowlisted / 0 unallowlisted**.

## Latency evidence (Measured — this goal)

Artifact: `benchmarks/results/SRCH-001/20261231T175120Z/` (see `README.md`, `summary.md`, `summary.json`, `environment.txt`).

- **Environment:** host macOS 26.6.2 / Apple M1 (8 CPUs, 16 GiB), release build, Docker PostgreSQL 18.7 loopback, default PostgreSQL settings (`shared_buffers=16MB`, `work_mem=4MB`, etc.), no CPU/memory limits, no `pg_trgm`, single sequential client, pool max 20.
- **Method:** 2 cardinalities (10,000; 50,000 profiles), 5 independent fresh `TestDb::fresh` databases per cardinality, deterministic fixture (`plan`/`sku` attributes, one tag per profile, one target row `usr_search_001234` / `needle=needle-1234`), migration setup and seed time reported separately (median migrate setup 218 ms; seed 846 ms at 10k, 4,526 ms at 50k), one warm-up then 20 timed calls per query/mode/run, nearest-rank p50/p95, median and min–max over per-run statistics; p99 not measured (`n=20 < 100`). Parity, expected totals, derived-index verification, and W1 results are checked before timing.
- **Results (median of per-run p50, 10k → 50k):**
  - Selective attribute equality `needle=needle-1234`: legacy **14.512 → 62.432 ms**; indexed **4.970 → 15.702 ms** (~2.9× / ~4.0× faster); planner uses `profile_attributes_lookup_idx`.
  - Directory default page (`limit 25`): legacy **8.226 → 29.091 ms**; indexed **3.394 → 5.775 ms** (~2.4× / ~5.0× faster); planner uses `profiles_directory_order_idx`.
  - Common attribute equality `plan=enterprise` (one third of rows): legacy **9.735 → 38.095 ms**; indexed **8.363 → 34.793 ms** (small gain; low-selectivity attribute still touches a third of rows).
  - Substring `q=needle-1234`: legacy **61.727 → 308.100 ms**; indexed **43.889 → 202.288 ms** (~29% / ~34% lower latency); without `pg_trgm` the substring branches remain scan-bound and this is not a trigram speedup.
  - W1 lookups: `lookup_profile` median p50 **0.352 → 0.334 ms**; `lookup_profile_by_identifier` **0.411 → 0.364 ms**.
- **Interpretation / limits:** the indexed path is faster on these fixtures for selective attribute equality, directory pagination, and substring scans while preserving parity; common low-selectivity attribute filters show only a small difference (10k run ranges overlap, so this is not claimed as a clear speedup). Results are single-machine synthetic measurements, not capacity claims or SLOs. Plans are default-planner `EXPLAIN (FORMAT TEXT)` on run 1 for the indexed path; legacy plans and `EXPLAIN (ANALYZE, BUFFERS)` were not captured. The optional trigram branch is covered by tests, not latency-measured here.
- **Methodology deviation (§4 variance note):** run spread exceeds the methodology §4 20% guideline in six of 20 series (using `(max − min) / min` of per-run p50): 10k `lookup_profile_by_id` (w1) 65.3%, 10k `lookup_profile_by_identifier` (w1) 23.9%, 50k `attribute_selective` (indexed) 45.2%, 50k `directory_default` (legacy) 20.2%, 50k `lookup_profile_by_id` (w1) 43.2%, and 50k `lookup_profile_by_identifier` (w1) 54.6%. The artifact retains the original 5 independent runs and 20 timed calls per query/mode/run; no outliers were removed and `raw/samples.jsonl` is unchanged. Median conclusions remain valid because the headline indexed-vs-legacy comparisons clear the spread (50k selective attribute equality indexed max 21.7005 ms vs legacy min 60.1142 ms; 50k directory indexed max 6.0722 ms vs legacy min 27.9198 ms; 50k substring indexed max 226.2959 ms vs legacy min 300.5218 ms), the four flagged W1 series are sub-millisecond lookups with 0.09–0.18 ms absolute spread, and common attribute equality is low-selectivity with overlapping 10k ranges (not a clear speedup). The explicit §4 deviation note is appended to artifact `README.md` and `summary.md`; `SHA256SUMS` was regenerated and verified, and `environment.txt` records updated final source hashes plus a post-run review note.

## Residual limitations and risks

- **`pg_trgm` optionality:** trigram indexes are created only if the extension exists *before* migration 0018 runs. Installing `pg_trgm` later does not retroactively create them (the ledger prevents normal rerun); an operator would need an approved follow-up migration/approved ledger handling or manual index creation. Default installs work without it.
- **Trigram planner/pattern sensitivity:** `ILIKE '%...%'` trigram plans depend on pattern length, selectivity, `ANALYZE` statistics, and GIN fastupdate pending lists; small tables or pending lists may choose sequential scans. The trigram test flushes pending lists before asserting plans. No trigram similarity thresholds or GIN tuning were changed.
- **Substring search without extension:** `q` substring search remains scan-bound without `pg_trgm` (measured ~29–34% lower latency); full-text/prefix/fuzzy search (W3, EXP-005 Tantivy) remains pending and out of scope. OQ-17 remains open in project docs.
- **Derived model scope:** `profile_attributes` stores top-level JSONB text values via `jsonb_each_text` (nested JSON is stored as its JSON text; SQL NULL excluded; empty strings kept). Repeated tag values are deduplicated; NULL tags are excluded. Range predicates are not part of the current `ProfileFilter` API and were not added.
- **Write/maintenance overhead:** profile writes now pay trigger maintenance and derived-row storage; fixture seeding times include this cost. Write throughput and hot-row contention were not benchmarked. `rebuild_derived_index` locks `identity.profiles` in SHARE mode and derived tables in EXCLUSIVE mode for the full transaction, blocking writers for a single non-chunked rebuild whose duration scales with profile count.
- **Migration upgrade cost:** 0018 runs backfill deletes/inserts and index creation inside the migration transaction (not `CREATE INDEX CONCURRENTLY`); on large production tables this can hold locks and block writes. No concurrent-write-during-migration test was run (locks are expected to serialize it). Rolling back to a pre-0018 binary is not transparent: the ledger at version 18 is seen as `Newer`, readiness is false, and `migrate` rejects; use forward-fix, or restore/approved ledger handling. Additive derived tables/indexes are safe to leave; dropping a trigram index is safe.
- **Error/observability boundary:** direct `EntitySearch` callers get typed codes and explicit retryability. With the flag off, `dashboard::profiles_index` dispatches directly to the legacy query and preserves baseline `StorageError::Db` driver detail/retryability and validation text; with the flag on, indexed failures are sanitized to `StorageError::Invalid` (e.g. `"database error"`) and the handler still returns the existing generic 500 `internal_error`, so indexed SQL diagnostics are intentionally not exposed in logs. No new search-specific metrics/spans were added.
- **Latency evidence scope:** single shared dev machine, synthetic fixture (2 attributes + 1 tag per profile, one target row), no consent filters/concurrent load/hot-row tests, 20 samples per run (p95 rank 19/20; p99 not measured), only 10k and 50k cardinalities, and six series exceed the §4 20% run-spread guideline (documented deviation above). Optional extension and rebuild/migration times are not latency-benchmarked. The measured release binary was built before final rustfmt-only formatting of the example source; artifact hashes, the post-run review note, and the §4 variance note are recorded in `environment.txt`/`README.md`/`summary.md`.
- **Review scope:** full workspace tests/benchmarks and production-load validation were not run; scoped crates/suites only. the task branch intentionally did not edit `TASK_GRAPH.yaml`, `IMPLEMENTATION_STATUS.md`, `TECHNOLOGY_DECISIONS.md`, or `OPEN_QUESTIONS.md`; integration status is recorded in the goal-branch status registers.
