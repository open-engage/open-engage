# Sizing a single PostgreSQL deployment

30 December 2026. The default installation stays one Rust application and PostgreSQL 18. Keep HTTP, the console, scheduled work and workers in that application. Retain durable commits, the existing API and operator-controlled limits. Use the same path for a locally managed database and a database URL supplied by an operator. A small team should be able to size the installation without running a broker, a second analytics store or a database extension.

## Define the workload before buying hardware

| Input | Average arrival rate | Raw events over 30 days |
| --- | ---: | ---: |
| 1 million per day | 11.6/s | 30 million |
| 10 million per day | 115.7/s | 300 million |
| 1 million per hour | 277.8/s | 720 million |
| 1 million in 10 seconds, once | 100,000/s during the burst | 1 million |
| 1 million per second continuously | 1,000,000/s | 2.592 trillion |

At 1,000 events/s and 512 bytes per event, 30 days of payload alone is about 1.33 TB in decimal units. Measure heap, TOAST and indexes on the actual partitions, then add dedupe, identity, signals, dirty rows, deliveries, backups, WAL and room for maintenance separately. Budget by measured bytes per accepted event and by each table's retention. Include peak traffic and the time needed for consumers to catch up. A simple event count cannot size this system.

The current request path enforces configured admission buckets. Defaults in `crates/engine/src/ingestion/types.rs` are 5,000 events/s, 300,000/min, 3.6 million/hour, 120 batch requests/min and 1,200 single requests/min. At 250 events per request the batch request limit alone permits an average of 500 events/s. The body limit of 512,000 bytes and 2,500 records per batch can further reduce that. These counters are sharded and concurrent admissions can race. Keep quotas separate from hardware capacity. Clients should use stable message IDs, bound concurrency, observe retry hints and buffer bursts at the source. Avoid blindly increasing limits.

## Design choices from the research

- [Segment's HTTP API](https://www.twilio.com/docs/segment/connections/sources/catalog/libraries/server/http-api) bounds individual events and the batch body. Preserve both bounds. A large HTTP request should still be broken into small transactions so it cannot monopolize locks and a pool connection.
- [RudderStack's deduplication guide](https://www.rudderstack.com/docs/user-guides/administrators-guide/deduplication/) keeps a stable message ID across retries. The local dedupe table has a 24-hour expiry by default. Do not infer unlimited replay safety from a unique constraint. Retry a failed transaction with the same logical IDs and avoid charging a single request again on each retry.
- [PostgreSQL date_bin](https://www.postgresql.org/docs/18/functions-datetime.html#FUNCTIONS-DATETIME-BIN) groups observations against a chosen origin. Use the exact report start and a half-open time range. Compare returned timestamps at database precision to handle nanosecond application clocks. Generate empty bins only after grouping.
- The event store already has daily partitions, a composite primary key and two secondary B-trees. Favor bounded reads by user, event type and occurrence time. Adding a general JSONB index to every partition increases the cost of every write. First measure representative filters. Keep the exact totals for explicit usage reports and avoid computing them on unrelated pages.
- Distinguish a raw bulk load from public ingestion. Only the latter resolves identity, checks schema, handles duplicates and creates downstream work. For a small installation without consumers running continuously, accumulated signals and delivery rows can outweigh the original event data.

## Implementation sequence

1. Establish two reproducible baselines in disposable, migrated databases. Measure time through parsing, quota admission and commit in the engine. Independently load a million synthetic events and time actual application reads. Record fixture construction separately. Retain a small smoke size for laptops.
2. Reduce network round trips in the frequent case of repeated track events from known customers. Stage at most one existing transaction chunk at a time. Reuse the parser and identity rules. Use set operations, deterministic lock ordering and conflict handling. Keep the existing path for any record needing identity creation, a merge, vault writes or other behavior the optimized path cannot reproduce. Never acknowledge an uncommitted event or skip downstream work.
3. Read reporting windows once per metric family and compute chart bins from the exact range start. Preserve empty intervals, half-open boundaries, distinct conversions and late receipts. Keep delivery activity separate from the send cohort. Check query output against fixtures with ties, missing data and boundary timestamps.
4. Verify with comparable release builds, parameters, database settings and machine class before and after each change. Confirm duplicate replays, mixed batches, schema rejection, consent, event payload sanitization, journey signals, connector fan-out and segment invalidation. Re-run the workspace quality gate.

## What changes for operators

- [Use an existing database](../run-existing-postgres.md) with a dedicated app-only Compose project. It needs a database URL and stable secrets. The app pool defaults to 20 connections. Budget for migrations, administrative access and any extra app replicas. Start with the bundled recipe when you do not have a database.
- For frequent tracking, send batches of related events for already identified users. Each chunk of up to 250 parsed calls can use set-based writes if every record is a track with an external ID and no anonymous ID or classified keys. The database must resolve every ID to an active, unmerged profile. Identifiers and profiles are refreshed once per distinct key, and one invalidation per profile fences all changes in the same commit. Each event retains its own dedupe and journey signal row.
- A duplicate, unknown user, applicable strict schema, connected event forwarding or notification flow, or other unsupported case sends the chunk through the ordinary path. Speculative writes roll back first. Schema and flow eligibility are sampled once per optimized chunk after identity locks. A change after that check can take effect on the next chunk. A storage error aborts its transaction. Earlier committed chunks can survive a later error, so retries must reuse message IDs.
- The console Overview now requests usage counters only. Governance and the usage API still compute exact retained totals, which can be costly on long histories. Reporting queries group only the requested interval and fill empty chart intervals in memory. Exact lifetime profile counts and telemetry availability still involve historical reads.

## Local validation

The [benchmark](../../bench/scale/README.md) creates and drops isolated databases. The following run uses 4,000 batches of 250 and a separate million-row read fixture. Set `OPENENGAGE_TEST_DATABASE_URL` to a disposable test server with permission to create databases.

```sh
OPENENGAGE_SCALE_INGEST_EVENTS=1000000 \
OPENENGAGE_SCALE_USERS=10000 \
OPENENGAGE_SCALE_BULK_EVENTS=1000000 \
cargo run --release -p open-engage-engine --example engagement_scale
```

The machine was an Apple M1 with Docker reporting eight CPUs and 7.85 GiB of memory. PostgreSQL 18.7 ran with `fsync` and `synchronous_commit` enabled. The release binary connected through a loopback Docker port. The test database raised admission limits to isolate the engine. The deployment defaults are unchanged.

### Short batch comparison

Five fresh databases per version, one sequential client, 250 pre-identified customers, 20 batches of 250 tracking events per run. Each run verified all 5,000 events, dedupe records and signals, plus 250 dirty users. Baseline is the uncommitted worktree before the set-based ingestion change. The final version includes explicit input ordering for signal inserts. Timing excludes payload construction. Each reported percentile is the median of five per-run percentiles.

| Engine measurement | Before | Final |
| --- | ---: | ---: |
| Median committed events/s | 451.7 | 8,875.9 |
| Observed events/s range | 410.7–471.0 | 8,285.3–9,246.3 |
| Batch p50 | 490.45 ms | 27.50 ms |
| Batch p95 | 691.96 ms | 33.82 ms |

This is a local comparison on a shared development machine. Other verification jobs ran during part of the baseline. The speedup applies to this narrow workload with repeated identities. A single ineligible event can cause a full chunk to use the ordinary path. Measure that traffic mix separately, including speculative work that rolls back. Do not infer API capacity from these results.

### Million-event runs on the final release build

One sequential client sent 1,000,000 unique track records across 10,000 existing customers in 4,000 batches. The engine spent 118.83 s in ingest calls (8,415 events/s). Wall time including payload construction was 122.14 s (8,187 events/s). Batch p50 was 28.35 ms and p95 was 35.97 ms. There were no duplicates or rejections. The database contained exactly 1,000,000 events, distinct message IDs, dedupe entries and journey signals, plus 10,000 dirty users. Database size increased by 1,124,229,120 bytes, roughly 1,124 bytes per event in this fixture. This includes unconsumed signals and table/index growth. WAL, backups and external storage are excluded.

This run used small synthetic payloads, no active strict schemas or connector flows and no concurrent consumers. It measures durable writes through the engine with raised test quotas. HTTP, SDK networking, new identities, background processing, delivery, and multi-day steady state remain unmeasured. A million events in ten seconds would require about twelve times this measured engine rate before allowing for those costs.

A fresh database then received 1,000,000 events across 10,000 profiles and 100,000 orders via SQL in 16.92 s. This step only creates the read fixture. Events span 24 hours, even for queries that request seven days. The benchmark ran ANALYZE, warmed each query once and timed ten calls. With ten samples the nearest-rank p95 is the maximum.

| Read | p50 | p95 |
| --- | ---: | ---: |
| Timeline, 50 rows for one profile | 0.76 ms | 1.18 ms |
| Order statistics for one profile | 0.53 ms | 0.78 ms |
| Segment field suggestions | 1.14 ms | 3.08 ms |
| Profile directory, 50 rows | 22.02 ms | 26.95 ms |
| Segment evaluation inputs, 500 profiles and a seven-day order predicate | 79.13 ms | 92.40 ms |
| Benchmark SQL grouping by type with distinct users across all events | 508.06 ms | 634.73 ms |

The last row is an analytical SQL workload. The segment row measures storage inputs for a bounded sample. Neither measures a complete audience rebuild. Run these checks on the intended host with representative payloads and concurrency before committing to a traffic or cost target.

### Reporting

The dashboard comparison used a separate temporary test with 120,000 profiles, 120,000 sends, 50,000 provider events, 120,000 journey runs, 36,000 goals, 100,000 outbound webhook events and six journey definitions. With one warm-up and seven calls for a fixed week, median `overview_metrics` time fell from 1,043.0 ms to 327.2 ms. The profile, send, activity, entry and conversion totals agreed. This measures the storage function and excludes HTTP and rendering. The committed parity tests also cover a nanosecond clock origin, late receipts, goal cutoffs and unavailable data.

## Next capacity gates

| Stage | Experiment | Decision |
| --- | --- | --- |
| End-to-end ingest | Run the [release workloads](../specs/06-test-strategy.md#9-performance-gates-perf--thresholds-are-gates-not-estimates) through HTTP with realistic payloads and a million profiles. Vary concurrency, known vs new identities, hot keys, schema and connector use. | Publish accepted throughput, errors, retries, duplicate and loss checks, p95/p99 commit latency and WAL bytes per event. Keep 1,000/s sustained and 5,000/s burst as targets until verified. |
| Consumer capacity | Run 100 active rules, journey triggers and a slow mock destination while ingesting. Sample oldest dirty user, signal, delivery and connector age, database pool waits, lock waits and recovery after load stops. | Bound worker claims and background concurrency against the connection budget. Throttle import and export first. A growing backlog fails the sustainable rate even when ingest is fast. |
| Reporting | Capture query plans with buffers for steady writes, retained history, broad windows and individual timelines. Check daily partition pruning and the default partition. | Add an index only when read savings justify index size and WAL. If hourly summaries are needed, rebuild affected UTC bins idempotently from source rows, track freshness and handle late arrivals, deletions, retention and erasure before exposing them. Never use stale aggregates to decide consent or sends. |
| Data transfer | Test historical imports separately from real-time events. For large files, compare bounded COPY into temporary staging followed by validation and normal domain writes. Test export with keyset pages, a fixed upper bound and a resumable cursor. | Preserve row-level errors, provenance, tenant boundaries, privacy removal and existing import side-effect policy. Avoid raw event table writes from public clients. |
| Recovery and cost | Repeat across partition rollover and autovacuum, restore a backup on another instance, measure disk peak and replay time. | Publish a tested envelope per machine and retention policy. Reduce retention only after checking active segment windows and data obligations. |

PostgreSQL references for review include [bulk loading](https://www.postgresql.org/docs/18/populate.html), [partition maintenance and pruning](https://www.postgresql.org/docs/18/ddl-partitioning.html) and [ordered index reads with limits](https://www.postgresql.org/docs/18/indexes-ordering.html).
