# SRCH-001 — Transactional entity search latency (default install)

- **Task:** SRCH-001
- **Run:** `20261231T175120Z`
- **Evidence label:** **Measured (this goal)**; every number below comes from `raw/samples.jsonl`, `summary.json`, `summary.md`, `fixture-manifest.json`, and `environment.txt` in this directory.
- **Base commit:** `2be45bcc106576bf5359b356a3bfff069586d07c` + uncommitted SRCH-001 working tree (dirty tree recorded in `environment.txt`)
- **Harness:** `crates/engine/examples/entity_search_latency.rs` (release build)
- **PostgreSQL:** PostgreSQL 18.7 (Debian 18.7-1.pgdg13+5) on aarch64-unknown-linux-gnu, compiled by gcc (Debian 14.2.0-19) 14.2.0, 64-bit in disposable Docker container `oe-pg18-srch001` (loopback); `pg_trgm` **not installed**; default 0018 path.

## Question / hypothesis

Does the SRCH-001 indexed path (derived `identity.profile_attributes` / `identity.profile_tags` tables plus additive B-tree indexes) reduce profile-filter latency versus the retained legacy query on representative 10k–50k profile fixtures, without changing results?

## Method

- 2 cardinalities: 10,000 and 50,000 profiles; 5 independent runs per cardinality; each run gets a fresh `TestDb::fresh` database, migrated through version 18, seeded deterministically (`entity_search_latency_v1`, seed 1234), then torn down with `DROP DATABASE ... WITH (FORCE)`.
- Fixture counts and `verify_derived_index()` verified before timing; legacy vs indexed result parity and expected totals verified for every query.
- 20 timed calls per query/mode/run after 1 untimed warm-up; sequential single client; sample size caveat: nearest-rank p95 has rank 19/20 and p99 is not measured (`n=20 < 100`).
- Build: release; pool max 20 connections; `OPENENGAGE_ENTITY_SEARCH_INDEXED` unset (the harness explicitly constructs `EntitySearch::legacy` vs `::indexed`).
- Fixture construction (`seed_ms`, migration `migrate_setup_ms`) is reported separately and not included in query latency.
- Reproduce: `OPENENGAGE_TEST_DATABASE_URL=<disposable-admin-url> target/release/examples/entity_search_latency > raw/samples.jsonl` (defaults: 10000,50000 × 5 runs × 20 samples).

## Results

See `summary.md` for the full table. Highlights (median of per-run p50, 10k → 50k):

- Selective attribute equality `needle=needle-1234`: legacy 14.512 → 62.432 ms; indexed 4.970 → 15.702 ms (~2.9× / ~4.0× faster). Planner uses `profile_attributes_lookup_idx`.
- Directory default page (`limit 25`): legacy 8.226 → 29.091 ms; indexed 3.394 → 5.775 ms (~2.4× / ~5.0× faster); planner uses `profiles_directory_order_idx`.
- Common attribute equality `plan=enterprise` (1/3 of profiles): legacy 9.735 → 38.095 ms; indexed 8.363 → 34.793 ms (small gain; low-selectivity attribute still touches a third of rows).
- Substring `q=needle-1234`: legacy 61.727 → 308.100 ms; indexed 43.889 → 202.288 ms (~29% / ~34% lower latency). Without `pg_trgm` the substring branches still scan profiles/attributes/tags; this is not a trigram speedup.
- W1 lookups (sub-millisecond at both cardinalities): `lookup_profile` median p50 0.352 → 0.334 ms; `lookup_profile_by_identifier` 0.411 → 0.364 ms.

Verdict: the indexed path is faster for attribute equality, directory pagination and substring scans at these cardinalities on this default (no-extension) install while preserving parity. Substring search remains scan-bound unless `pg_trgm` is installed before migration 0018.

## Limitations / threats to validity

- Single shared dev machine (Apple M1, 16 GiB) with Docker PostgreSQL 18 loopback, release build, default PostgreSQL settings (16 MB `shared_buffers`, 4 MB `work_mem`), no CPU/memory limits; numbers are not capacity claims or service-level guarantees.
- Synthetic fixture with 2 attributes + 1 tag per profile and one target row; real attribute/tag distributions, hot rows, large JSONB payloads, consent filters and concurrent mixed workloads are not covered.
- 20 samples per run means p95 is nearest-rank rank 19/20 and p99 is not measured; 5 fresh runs per cardinality per methodology §4. Outliers/variance are retained in per-run data (some runs show tail spikes; no outliers removed).
- Plans are from `EntitySearch::explain_profiles_index` (`EXPLAIN FORMAT TEXT`, default planner) for the indexed path at run 1; legacy plans and `EXPLAIN (ANALYZE, BUFFERS)` were not captured.
- Default install has no `pg_trgm`; the optional trigram branch is covered by tests, not latency-measured here. Planner choices depend on statistics and selectivity; small tables/pending GIN lists may prefer sequential scans.
- Migration 0018 runs index creation inside the migration transaction (not `CREATE INDEX CONCURRENTLY`); production table size/write-blocking behavior was not measured.
- EXP-005/Tantivy external search remains pending and out of scope; residual risks are recorded in `docs/engineering/evidence/SRCH-001.md`.

## Methodology deviation (§4 variance note)

Methodology §4 asks for more runs or noise remediation when run spread exceeds 20%. This artifact retains the original 5 fresh runs per cardinality and 20 timed calls per query/mode/run; `raw/samples.jsonl` is unchanged and no outliers were removed. Using spread = (max − min) / min of per-run p50, six of 20 series exceed 20%:

- 10,000 `lookup_profile_by_id` (w1): 0.2225–0.3679 ms, median 0.3521 ms, spread 65.3%.
- 10,000 `lookup_profile_by_identifier` (w1): 0.3730–0.4621 ms, median 0.4107 ms, spread 23.9%.
- 50,000 `attribute_selective` (indexed): 14.9403–21.7005 ms, median 15.7020 ms, spread 45.2%.
- 50,000 `directory_default` (legacy): 27.9198–33.5537 ms, median 29.0912 ms, spread 20.2%.
- 50,000 `lookup_profile_by_id` (w1): 0.2520–0.3609 ms, median 0.3343 ms, spread 43.2%.
- 50,000 `lookup_profile_by_identifier` (w1): 0.3208–0.4961 ms, median 0.3637 ms, spread 54.6%.

See `summary.md` for the full table and analysis. Why the median conclusions remain valid: headline indexed-vs-legacy ratios clear the spread (selective attribute equality 2.92×/3.98×, with 50k indexed maximum 21.7005 ms below legacy minimum 60.1142 ms; directory default 2.42×/5.04×, 50k indexed maximum 6.0722 ms below legacy minimum 27.9198 ms; substring 29%/34% lower, 50k indexed maximum 226.2959 ms below legacy minimum 300.5218 ms). Common attribute equality (`plan=enterprise`) is low-selectivity and its 10k run ranges overlap (7.828–9.350 vs 9.246–9.930 ms), so the small gain is not claimed as a clear speedup. W1 lookups are sub-millisecond references with 0.09–0.18 ms absolute spread. The median of five per-run p50 values and the full min–max range are reported; no outlier exclusions were made.
