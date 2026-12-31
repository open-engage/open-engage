# Engagement scale benchmark

Opt-in, repeatable benchmark for the engine ingestion path and the product's
dashboard/event-browser read paths. It never benchmarks an existing database:
each phase creates a disposable database with `TestDb::fresh` and tears it down
explicitly. Set `OPENENGAGE_TEST_DATABASE_URL` only to a PostgreSQL 18 admin
URL whose role can create and drop disposable databases.

## What it measures

1. **`ingest_batch` engine throughput** (`crates/engine/examples/engagement_scale.rs`)
   - Warms recurring external user IDs (profiles + `external_id` identifiers)
     before timing, so measured batches isolate known-customer track ingestion.
   - Sends unique track `messageId`s with realistic recurring `userId`s,
     sequentially, one request at a time.
   - Verifies engine-reported `accepted`/`duplicates`/`rejected` and durable
     database totals: `events.events`, `events.ingest_dedupe`, distinct track
     `message_id`s, `order_completed` count, profiles, identifiers, and
     ingestion side effects (`journeys.journey_signals`,
     `segments.segment_dirty_users`).
   - Reports `pg_database_size(current_database())` before and after the
     measured ingest, plus byte growth and growth per accepted event.
   - Reports `ingest_batch` throughput and per-batch latency p50/p95/p99.

2. **Bulk SQL read fixture and read latency**
   - Seeds identities and then bulk inserts events with one SQL
     `generate_series` statement spread over the last 24 hours (so rows land in
     the fresh daily partitions and recent dashboard window). Full scale is
     `1,000,000` events: set `OPENENGAGE_SCALE_BULK_EVENTS=1000000`. The
     default is a small smoke fixture.
   - Runs `ANALYZE` on the seeded event/profile/identifier tables, then verifies
     exact counts before timing: total events, distinct users, profiles,
     `order_completed` rows, sample profile totals and order counts. The
     sample profile is guaranteed to have both orders and product views in the
     default fixture.
   - Times real storage reads (untimed warm-up, then configured runs with
     p50/p95): dashboard `overview_metrics`, dashboard `profiles_index`,
     event browser / profile timeline `list_profile_events`, per-profile
     analytics `profile_order_stats` (order count/LTV), bounded
     `segment_catalog` (recent events + profile attributes), and
     `segments::evaluation_inputs` with `Candidates::Preview(500)` and a 7-day
     `order_completed` predicate (every returned preview sample checked against
     expected per-user counts and profile count). The catalog check accepts any
     real event type with properties, so tiny/all-order fixtures also pass.
   - **Event-volume rollup:** reads the PostgreSQL-maintained
     `analytics.event_volume_hourly` rollup for 24 completed UTC hours through
     the same bounded storage helper used by the API. Every returned bucket and
     source count is verified against raw `events.events` counts before timing;
     fixture sources cycle through `http`, `batch`, `sdk` and `import`.
   - **Aggregate SQL (not a product read):** a representative bounded 7-day
     `GROUP BY type` over `events.events` with total count and distinct user
     count per type; verified against the fixture's order total and overall
     event total. Reported separately as `aggregate_sql event_type_analytics_7d`.

## Controls

The `analytics.event_volume_hourly` rollup is maintained by statement-level
triggers on `events.events` in the writing transaction; there is no capture
opt-in, projector or second service. Compare runs on the same database server
and fixture settings. Use an otherwise idle disposable server because the
measured WAL delta includes all writes on the cluster.

```sh
cargo build --release -p open-engage-engine --example engagement_scale
OPENENGAGE_SCALE_INGEST_EVENTS=25000 \
  OPENENGAGE_SCALE_BULK_EVENTS=100000 OPENENGAGE_SCALE_READ_RUNS=20 \
  target/release/examples/engagement_scale
```

The current UTC hour stays open until rollover; the rollup measurement covers
only completed hours. Measure HTTP concurrency and background work separately
on the same dataset before attributing throughput to the API or workers.

- Disposable `TestDb::fresh` database per phase; explicit teardown even on
  failure. Never points at an existing database.
- Sequential single-client ingestion with pre-warmed, recurring identified users.
- Defaults target a quick smoke comparison: 20 batches of 250 records
  (`5,000` ingest events), `250` recurring users.
- Defaults to a debug build; `--release` is supported for capacity comparisons.
  The output records `debug_build=true/false`; no ignored test is involved.
- **Fixture-only quota overrides:** inside the disposable ingestion database,
  `app.limits` is raised to `1,000,000,000` for
  `ingest.events_per_second`, `ingest.events_per_minute`,
  `ingest.events_per_hour` and `ingest.batch_requests_per_minute` so large
  configured runs measure engine work instead of admission throttling. Normal
  admission queries and usage-counter writes still run.
- Ingest engine throughput uses the sum of timed `ingest_batch` calls; client
  payload construction time is excluded and reported separately as wall time.
- **Database growth interpretation:** `pg_database_size(current_database())`
  measures the whole isolated database immediately before and after the
  measured ingest. The delta covers event rows, dedupe, journey signals, dirty
  users, profile updates, usage counters, indexes and TOAST growth; it excludes
  WAL and removes the pre-warmed fixture/base size by subtraction. It is total
  allocated database growth (not exact per-row event size) and may be coarse
  due to PostgreSQL file allocation.

## Configuration

All values are optional except `OPENENGAGE_TEST_DATABASE_URL`.

| Variable | Default | Meaning |
| --- | --- | --- |
| `OPENENGAGE_SCALE_INGEST_EVENTS` | `5000` | Track records ingested |
| `OPENENGAGE_SCALE_BATCH_SIZE` | `250` | Records per `ingest_batch` request (1..=2500) |
| `OPENENGAGE_SCALE_USERS` | `250` | Pre-identified recurring ingest users |
| `OPENENGAGE_SCALE_BULK_EVENTS` | `20000` | Bulk SQL seeded events (`1000000` for full scale) |
| `OPENENGAGE_SCALE_BULK_USERS` | `bulk_events / 100` clamped to `1..=100000` | Bulk fixture users (200 smoke, 10000 at 1,000,000) |
| `OPENENGAGE_SCALE_READ_RUNS` | `10` | Timed runs per read query (plus one warm-up) |

## Run

Export an isolated disposable PostgreSQL admin URL whose role can create and
drop databases (never an existing application database):

```sh
export OPENENGAGE_TEST_DATABASE_URL='<isolated-admin-url>'
```

Debug smoke:

```sh
cargo run -p open-engage-engine --example engagement_scale
```

Release comparison (supported for capacity runs):

```sh
cargo run --release -p open-engage-engine --example engagement_scale
```

Full 1,000,000-event read fixture plus the default ingest comparison:

```sh
OPENENGAGE_SCALE_BULK_EVENTS=1000000 \
cargo run --release -p open-engage-engine --example engagement_scale
```

The benchmark creates and drops its own `oe_test_*` databases and never reads
or writes existing data.
