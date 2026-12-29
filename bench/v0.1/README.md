# Benchmark harness v0.1

Deterministic smoke workload for comparing row counts, latency and correctness
before changing hot paths. It uses an isolated PostgreSQL 18 database created by
`open-engage-testkit`; never point `OPENENGAGE_TEST_DATABASE_URL` at production.

## Workloads

| Workload | Fixture | Required checks |
| --- | --- | --- |
| Empty fixture | fresh migrated database | profile and event totals are zero |
| Repeated seed | `seed.sql` applied twice | 100 profiles, 150 events both times |
| Audience preview | `plan=pro` + 7-day order rule | exact count 25 of 100 profiles |
| Missing record | `usr_missing` | explicit `ProfileNotFound` error |

The harness is intentionally small and deterministic. It records semantic totals
before timing; incorrect totals fail the run rather than being published as a
benchmark result. Use `bench/v0.1/smoke.sh` with `OPENENGAGE_TEST_DATABASE_URL`
set to a PostgreSQL role that can create and drop disposable databases.

## Initial baseline

Record the revision, seed, hardware, PostgreSQL configuration, median of at
least five runs, p50/p95/p99 latency, peak RSS and error totals. Provider delay
and chaos/soak workloads belong in the full capacity run (`docs/specs/06-test-strategy.md`
§9); smoke timing is only a local regression signal.
