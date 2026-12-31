# Benchmark methodology

Status: **Recommended for owner review** (not owner-approved). Date: 2026-12-31.
Baseline repository state: HEAD `4606307`.

This document defines how Open-Engage benchmarks are designed, executed, verified and
published. It is the required methodology for `BASE-001` and `EXP-001`..`EXP-008`.
No new benchmark was executed while writing this blueprint; all existing numbers are
**Measured (historical)** from the archived 2026-12-30 capacity plan and bench READMEs.
See [`limitations.md`](limitations.md).

## 1. Evidence labels (mandatory on every number)

| Label | Meaning | Publication rule |
| --- | --- | --- |
| **Verified** | Directly observed in repository source, schema, tests or config at a stated commit | Cite file/line or command |
| **Measured (historical)** | Recorded in archived research/benchmarks; not re-run in this goal | Always say "historical; not re-run"; include original fixture/controls |
| **Measured (this goal)** | Produced by a harness executed in this goal (none beyond static repository counts) | Must name run artifact path |
| **Calculated** | Derived by an explicit formula from measured/verified inputs | Show formula and inputs |
| **Modelled** | Derived from stated assumptions with sensitivity | Show assumptions and sensitivity range; never call it a guarantee |
| **Assumption** | Input not yet validated; experiment/owner decision required | Name validation task |
| **Unresolved** | Requires an experiment or owner decision (`OPEN_QUESTIONS.md`) | Block dependent decisions |

Rules:

1. Never present a Modelled, Calculated or Assumption-derived number as a Measured result or
   a service-level guarantee.
2. Historical numbers are quoted with the original environment and fixture. They are not
   re-labelled as current.
3. If a run cannot be reproduced, record it as **unreproduced** with the environment delta
   (task `BASE-001` acceptance) rather than deleting or "fixing" the historical number.
4. Capacity commitments require measured end-to-end evidence on the target hardware class
   (`PERF-001`/`PERF-002`, milestone M13; owner decisions `OQ-03`).

## 2. Harnesses and receptacles

| Receptacle | Location | Purpose | Current state |
| --- | --- | --- | --- |
| Smoke harness | `bench/v0.1/` (`smoke.sh`, `seed.sql`) | Deterministic semantic checks: empty fixture, repeat seed (100 profiles/150 events), audience preview (25/100), missing record error | **Verified** exists; semantic totals checked before timing; no raw results stored |
| SDK pipeline | `bench/sdk-pipeline/` + `apps/openengage/tests/sdk_pipeline.rs` | Real binary over HTTP + disposable PG: receipt v2/v1 fallback, dedupe replay, consent/delivery gate, opt-in live Node web SDK | **Verified** exists; CI runs `--ignored` suite; no throughput benchmark |
| Scale harness | `bench/scale/README.md` + `crates/engine/examples/engagement_scale.rs` | Engine `ingest_batch` throughput, bulk SQL read fixture, read latencies, DB growth, rollup/aggregate SQL | **Verified** exists; opt-in; disposable DBs; raw artifact publication missing (TD-24) |
| Experiment harnesses | `experiments/<EXP-ID>/` (isolated, excluded from workspace) | Purpose-built code for `EXP-001`..`EXP-008` (engine bake-off, codecs, WAL, search, bitmap, fault, restore) | To be built by experiment tasks; no production dependency added |
| Published artifacts | `benchmarks/results/<ID>/<run-id>/` (or `experiments/<ID>/results/`) | Source, config, dataset manifest, raw results, summary, environment | No artifacts checked in today; format defined in §9 |
| Regression tests | `crates/*` tests, `apps/openengage/tests/*`, CI `.github/workflows/quality.yml` | Correctness/parity gates; not performance measurements | **Verified** CI uses PostgreSQL 18 service and `scripts/check-quality.sh required` |

Every harness must use `open-engage-testkit` `TestDb::fresh` (or `TestDb::empty` for
migration tests): unique `oe_test_<uuid>` database, schema migrated via the active migration
runner, `schema_ready` verified, dropped with `DROP DATABASE ... WITH (FORCE)` on explicit
teardown (including failure). Missing `OPENENGAGE_TEST_DATABASE_URL` is an error, never a
silent skip. Never point a benchmark at an existing or production database.

## 3. Fixtures and dataset generation

1. **Deterministic**: fixed seed, fixed clock anchor (UTC), fixed UUID/message-ID scheme.
   The fixture generator and its manifest (counts, distributions, seed, hash) are committed
   or archived with the results.
2. **Reference payload**: 512-byte canonical event payload unless the experiment varies size.
   Also test sparse, typical and verbose JSON (e.g., 0.25 KB, 1 KB, 4 KB, up to the 32 KB
   column limit) so compression/size results are not a single-point artifact.
3. **Reference distributions**: event types (e.g., `product_viewed`, `order_completed`,
   `checkout_started`), ~1–10 events per profile per window, known vs new identities, hot
   keys, optional active strict schemas, optional connectors/journeys, duplicates and rejects.
4. **Fixture construction is not timed**: seeding/bulk-load time is reported separately from
   measured operations (matching the historical plan). Database growth is measured before
   and after the measured phase with the fixture base subtracted.
5. **Fresh database per write run**: ingest/WAL/storage runs start from a fresh migrated
   database so growth, WAL and index effects are not contaminated by prior runs.
6. **Correctness fixture verification precedes timing**: assert exact counts of events,
   dedupe rows, journey signals, dirty users, quarantine, profiles/identifiers, block
   row counts/checksums where applicable. A failed check fails the run; the result is not
   published.

## 4. Statistical method

- **Independent runs**: at least 5 fresh runs per configuration (write benchmarks: fresh DB
  per run; read benchmarks: fixture rebuilt per run or identical reset verified). Report
  per-run values, the median of per-run statistics, and the min–max range.
- **Percentiles**: nearest-rank, no interpolation. For `n` samples sorted ascending, the
  `p`-th percentile is the value at 1-based rank `ceil(p/100 × n)`. `p50` is the median;
  `p100` is the maximum; `p0` is the minimum.
- **Sample-size caveat**: with `n = 10` timed calls, nearest-rank `p95` equals the maximum
  (rank 10) and `p99`/`p99.9` are not measured. `p99` needs `n ≥ 100`; `p99.9` needs
  `n ≥ 1,000`. Report "not measured" rather than inventing a tail.
- **Warm-up**: one untimed call before read timings unless the experiment explicitly
  measures cold cache; cache state (OS page cache, `shared_buffers`, connection pool) is
  recorded.
- **Latency vs throughput**: for throughput report committed events/s over the measured
  window and error/duplicate/reject totals; for latency report per-request or per-batch
  p50/p95/p99/p99.9 plus max and count. Never mix fixture construction time into engine
  time; report wall time separately.
- **No silent outlier removal**: disclose outliers; investigate lock waits, autovacuum,
  checkpoints and co-tenant load before excluding a run. Historical baseline ran on a
  shared development machine with other jobs for part of the run; that caveat travels with
  the number.
- **Variance**: if run spread exceeds 20% (median range), increase runs or fix the source
  of noise before publishing.

## 5. Hardware, build and configuration recording

Each run artifact records at minimum:

- Commit SHA, dirty-tree status, benchmark/experiment source hash, Rust build profile
  (release/debug), binary size, dependency lockfile hash.
- CPU model/architecture/cores, RAM, storage type and free space, kernel/OS, virtualization
  (Docker CPU/memory limits), client/server topology (loopback vs network, RTT).
- PostgreSQL version (`SELECT version()`), `fsync`, `synchronous_commit`, `shared_buffers`,
  `work_mem`, `maintenance_work_mem`, `max_connections`, `wal_compression`, checkpoint/
  autovacuum settings, and any non-default settings.
- Application environment affecting behavior: pool size, admission limits (`app.limits`),
  feature flags, worker/role configuration, compression settings, batch size, concurrency.
- **Fixture-only overrides** (e.g., raised admission quotas in `bench/scale`) must be
  declared; deployment defaults are unchanged.

## 6. Mixed workloads

Single-path numbers are not capacity evidence. Each capacity experiment must enumerate and
run the applicable mix:

| Dimension | Cases to cover |
| --- | --- |
| Identities | known recurring, new, mixed; hot profile; anonymous→identified; merge/unmerge |
| Payload | sparse/typical/verbose; PII keys stripped; strict schema pass/reject/quarantine |
| Duplicates | in-window replay, expired window, message-ID conflict, content-hash mismatch |
| Concurrency | single client; 8/32/128 concurrent clients; burst 5× sustained; backoff/retry |
| Consumers | segment dirty users, journey signals/waiters, delivery ledger, connectors, imports, privacy ticks |
| Reads | dashboard overview, profile timeline/directory, segment preview/evaluation, exports, analytics scans |
| Background | autovacuum, partition rollover, retention drop, compaction/seal, erasure rewrite, backup/WAL archiving |
| Failures | app crash before/after commit, PG restart, lease expiry, disk pressure, cancellation |

## 7. Correctness checks before timing

Every experiment defines assertions that must pass before timing or publishing:

- Durable acceptance: acknowledged event IDs exist after commit; zero acknowledged-but-missing
  (`loss := acked − persisted`), zero unexpected 5xx, duplicates/rejects counted exactly.
- Row/block invariants: counts, min/max timestamps, canonical content hashes, block checksums
  and manifest state; compaction preserves the event multiset (INV-D2/D3).
- Consumer invariants where applicable: no skipped committed work (INV-C2), fencing on stale
  leases (INV-R2), no duplicate external side effects beyond provider idempotency (INV-C3).
- Erasure/search checks where applicable: no readable PII remains in log/blocks/segments.
- If an assertion fails, mark the run **failed** and do not use it for decisions.

## 8. Benchmark tiers

Tiers describe target arrival rates; each experiment selects the tiers it can support on its
fixture. A tier is a measurement scope, not a promise that single-instance PostgreSQL
supports it (see [`capacity-model.md`](capacity-model.md)).

| Tier | Rate | Events/day | Raw 512 B bytes/day | Required measurement scope |
| --- | ---: | ---: | ---: | --- |
| T1 | 1,000/s | 86.4 M | 44.2 GB | End-to-end HTTP + workers + reads on disposable PG; 24 h soak where feasible |
| T2 | 10,000/s | 864 M | 442 GB | HTTP concurrency, mixed identities/consumers, WAL and consumer lag |
| T3 | 100,000/s | 8.64 B | 4.42 TB | Role-separated processes; sharded/multi-node design validation |
| T4 | 500,000/s | 43.2 B | 22.1 TB | Sharded topology; compaction/search/projection throughput |
| T5 | 1,000,000/s | 86.4 B | 44.2 TB | Sharded topology; no single-instance claim |
| T6 | multi-million/s (e.g. 3M/s) | 259 B | 132.7 TB | Explicit demand only; sharded topology and economic review |

Current verified harness reach: engine-only sequential known-customer ingest was measured
historically at ~8.4k–8.9k events/s (T2 engine path); no HTTP tier is measured yet.

## 9. Raw artifact publishing and layout

Publish, for every reported result, under `benchmarks/results/<ID>/<UTC-run-id>/` (or the
experiment's archived results directory):

```
README.md                 # question, hypothesis, result, verdict, limitations
environment.txt           # hardware, OS, PostgreSQL version/settings, commit, build
config.json               # harness knobs, concurrency, batch size, limits/flags
fixture-manifest.json     # seed, generator version, counts, distributions, hash
raw/events.jsonl          # one record per request/run/sample (timestamp, latency, outcome)
raw/measures.jsonl        # DB growth, WAL LSN deltas, query timings, memory, CPU
query-plans/*.txt         # EXPLAIN (ANALYZE, BUFFERS) where relevant
summary.json              # aggregates, per-run values, percentiles, checks
summary.md                # human summary with evidence labels
```

If raw artifacts are too large for Git, commit the manifest, config, summaries and a
content-addressed pointer to immutable storage; the pointer must remain retrievable for
audit. Never report only a summary without the raw input it came from. Checked-in templates
must remain empty/pending until the experiment runs.

## 10. Experiment protocol template

Copy this template into every `experiments/<ID>/README.md` before running:

```
Experiment: <EXP-XXX>
Question: <single decision question>
Owner / task: <owner, task ID>
Status: proposed | running | complete | blocked
Hypothesis: <falsifiable statement>
Variants: <A/B/... with exact configuration>
Independent variables: <what changes>
Controls: <hardware, PG config, fixture, commit, build, concurrency, cache state>
Dataset: <distribution, size, seed, payload sizes, identities, consumers>
Metrics: <latency percentiles, throughput, CPU/memory, bytes/event, WAL, disk peak,
          error/duplicate/loss counts, consumer lag>
Statistics: <runs >= 5, median/min-max, nearest-rank percentile caveat>
Correctness checks: <must pass before timing>
Acceptance criteria: <pre-registered numerical/qualitative thresholds>
Decision rule: <which variant wins or what evidence is required; fallback if inconclusive>
Threats to validity: <noise, synthetic payload, single machine, missing workload mix>
Artifacts: <path to raw results per §9>
Evidence labels: <Measured (this goal) vs Calculated/Modelled/Assumption>
```

## 11. Reproducibility checklist

- [ ] Disposable `TestDb::fresh` per run; no existing database touched.
- [ ] Commit, release build, hardware, OS, PostgreSQL settings and limits recorded.
- [ ] Fixture seed/manifest published; fixture construction timed separately.
- [ ] Correctness checks passed before timing; failures published as failures.
- [ ] ≥5 independent runs; median + min–max; percentile sample-size caveat stated.
- [ ] Mixed workload dimensions for the claim are covered or explicitly listed as gaps.
- [ ] Raw artifacts published per §9; summary quotes only those artifacts.
- [ ] Every number labelled Verified / Measured (historical) / Measured (this goal) /
      Calculated / Modelled / Assumption.
- [ ] Limitations and threats to validity written down; no guarantee language for modelled
      numbers.
- [ ] Command used is copy-pasteable and matches the archived config.
