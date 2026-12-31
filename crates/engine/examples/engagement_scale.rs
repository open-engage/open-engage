#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! Opt-in engagement scale benchmark. Uses only disposable databases created
//! by `TestDb::fresh` and tears each phase down explicitly. See
//! `bench/scale/README.md` for controls, environment variables and commands.

use std::future::Future;
use std::time::Instant;

use chrono::{SecondsFormat, Utc};
use open_engage_engine::identity::IdentityKeys;
use open_engage_engine::ingestion::{ingest_batch, PII_KEYS};
use open_engage_storage::analytics as analytics_store;
use open_engage_storage::dashboard::{self, OverviewRange, ProfileFilter};
use open_engage_storage::ingestion::list_profile_events;
use open_engage_storage::segments::{evaluation_inputs, Candidates, EventPredicate};
use open_engage_testkit::TestDb;
use serde_json::{json, Value};
use sqlx::PgPool;

type BenchResult<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// Fixture-only quota override for the isolated benchmark database. Admission
/// still runs its normal queries and counter increments; only limits are raised
/// so a large configured run measures engine work instead of throttling.
const QUOTA_OVERRIDE: i64 = 1_000_000_000;

const DEFAULT_INGEST_EVENTS: usize = 5_000;
const DEFAULT_BATCH_SIZE: usize = 250;
const DEFAULT_USERS: usize = 250;
const DEFAULT_BULK_EVENTS: usize = 20_000;
const DEFAULT_READ_RUNS: usize = 10;

#[derive(Debug, Clone, Copy)]
struct Config {
    ingest_events: usize,
    batch_size: usize,
    users: usize,
    bulk_events: usize,
    bulk_users: usize,
    read_runs: usize,
}

impl Config {
    fn from_env() -> BenchResult<Self> {
        let ingest_events = env_usize("OPENENGAGE_SCALE_INGEST_EVENTS", DEFAULT_INGEST_EVENTS)?;
        let batch_size = env_usize("OPENENGAGE_SCALE_BATCH_SIZE", DEFAULT_BATCH_SIZE)?;
        let users = env_usize("OPENENGAGE_SCALE_USERS", DEFAULT_USERS)?;
        let bulk_events = env_usize("OPENENGAGE_SCALE_BULK_EVENTS", DEFAULT_BULK_EVENTS)?;
        let default_bulk_users = (bulk_events / 100)
            .clamp(1, 100_000)
            .min(bulk_events.max(1));
        let bulk_users = env_usize("OPENENGAGE_SCALE_BULK_USERS", default_bulk_users)?;
        let read_runs = env_usize("OPENENGAGE_SCALE_READ_RUNS", DEFAULT_READ_RUNS)?;

        require(
            ingest_events > 0,
            "OPENENGAGE_SCALE_INGEST_EVENTS must be > 0",
        )?;
        require(
            (1..=2500).contains(&batch_size),
            "OPENENGAGE_SCALE_BATCH_SIZE must be between 1 and 2500",
        )?;
        require(users > 0, "OPENENGAGE_SCALE_USERS must be > 0")?;
        require(bulk_events > 0, "OPENENGAGE_SCALE_BULK_EVENTS must be > 0")?;
        require(bulk_users > 0, "OPENENGAGE_SCALE_BULK_USERS must be > 0")?;
        require(
            bulk_users <= bulk_events,
            "OPENENGAGE_SCALE_BULK_USERS must not exceed OPENENGAGE_SCALE_BULK_EVENTS",
        )?;
        require(read_runs > 0, "OPENENGAGE_SCALE_READ_RUNS must be > 0")?;

        Ok(Self {
            ingest_events,
            batch_size,
            users,
            bulk_events,
            bulk_users,
            read_runs,
        })
    }
}

fn env_usize(name: &str, default: usize) -> BenchResult<usize> {
    match std::env::var(name) {
        Ok(raw) if !raw.trim().is_empty() => raw
            .trim()
            .parse::<usize>()
            .map_err(|error| format!("{name}: {error}").into()),
        _ => Ok(default),
    }
}

fn fail<T>(message: impl Into<String>) -> BenchResult<T> {
    Err(Box::new(std::io::Error::new(
        std::io::ErrorKind::InvalidInput,
        message.into(),
    )))
}

fn require(condition: bool, message: impl Into<String>) -> BenchResult<()> {
    if condition {
        Ok(())
    } else {
        fail(message)
    }
}

#[derive(Debug)]
struct LatencyStats {
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
    min_ms: f64,
    max_ms: f64,
}

impl LatencyStats {
    fn from_samples(mut samples: Vec<f64>) -> Self {
        samples.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        Self {
            p50_ms: percentile(&samples, 50.0),
            p95_ms: percentile(&samples, 95.0),
            p99_ms: percentile(&samples, 99.0),
            min_ms: samples.first().copied().unwrap_or(0.0),
            max_ms: samples.last().copied().unwrap_or(0.0),
        }
    }
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let rank = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
    sorted[rank.saturating_sub(1).min(sorted.len() - 1)]
}

fn keys(pool: &PgPool) -> IdentityKeys {
    IdentityKeys {
        pii_hash_key: vec![3; 32],
        master_key: vec![7; 32],
        kdl: pool.clone(),
    }
}

async fn teardown_preserving_error<T>(db: TestDb, result: BenchResult<T>) -> BenchResult<T> {
    let cleanup = db.teardown().await;
    match (result, cleanup) {
        (Ok(value), Ok(())) => Ok(value),
        (Err(error), Ok(())) => Err(error),
        (Ok(_), Err(cleanup)) => Err(format!("benchmark teardown failed: {cleanup}").into()),
        (Err(error), Err(cleanup)) => {
            Err(format!("{error}; benchmark teardown also failed: {cleanup}").into())
        }
    }
}

async fn ingest_phase(config: Config) -> BenchResult<()> {
    let db = TestDb::fresh().await?;
    let result = run_ingest_phase(&db.pool, config).await;
    teardown_preserving_error(db, result).await
}

async fn run_ingest_phase(pool: &PgPool, config: Config) -> BenchResult<()> {
    // Warm recurring external user IDs before timing so measured batches
    // isolate known-customer track ingestion.
    sqlx::query(
        "INSERT INTO identity.profiles (user_id, attributes, last_seen_at) \
         SELECT 'usr_scale_ing_' || lpad(g::text, 8, '0'), \
                jsonb_build_object('plan', CASE WHEN g % 2 = 0 THEN 'pro' ELSE 'free' END), \
                now() - (g * interval '1 second') \
         FROM generate_series(1, $1::bigint) AS g",
    )
    .bind(config.users as i64)
    .execute(pool)
    .await?;
    sqlx::query(
        "INSERT INTO identity.identifiers (identifier_type, value, user_id) \
         SELECT 'external_id', user_id, user_id FROM identity.profiles \
         WHERE user_id LIKE 'usr_scale_ing_%'",
    )
    .execute(pool)
    .await?;

    // Fixture-only quota overrides in this disposable database only.
    sqlx::query(
        "INSERT INTO app.limits (limit_key, limit_value, updated_by) VALUES \
           ('ingest.events_per_second', $1, 'scale-benchmark'), \
           ('ingest.events_per_minute', $1, 'scale-benchmark'), \
           ('ingest.events_per_hour', $1, 'scale-benchmark'), \
           ('ingest.batch_requests_per_minute', $1, 'scale-benchmark') \
         ON CONFLICT (limit_key) DO UPDATE SET \
           limit_value = EXCLUDED.limit_value, \
           version = app.limits.version + 1, \
           updated_at = now(), \
           updated_by = EXCLUDED.updated_by",
    )
    .bind(QUOTA_OVERRIDE)
    .execute(pool)
    .await?;

    let identity_keys = keys(pool);
    let base_timestamp = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    let batches = config.ingest_events.div_ceil(config.batch_size);
    let size_before: i64 =
        sqlx::query_scalar("SELECT pg_database_size(current_database())::bigint")
            .fetch_one(pool)
            .await?;
    let mut latencies_ms = Vec::with_capacity(batches);
    let mut accepted_total = 0usize;
    let mut duplicates_total = 0usize;
    let mut rejected_total = 0usize;
    let mut engine_secs = 0.0f64;
    let wal_start: String = sqlx::query_scalar("SELECT pg_current_wal_insert_lsn()::text")
        .fetch_one(pool)
        .await?;
    let wall_started = Instant::now();

    for batch in 0..batches {
        let start = batch * config.batch_size;
        let end = (start + config.batch_size).min(config.ingest_events);
        let mut items = Vec::with_capacity(end - start);
        for index in start..end {
            let user = format!("usr_scale_ing_{:08}", (index % config.users) + 1);
            let event_type = if index % 10 == 0 {
                "order_completed"
            } else {
                "product_viewed"
            };
            let mut properties = json!({
                "sku": format!("SKU-{}", (index % 100) + 1),
                "source": "scale_benchmark",
            });
            if event_type == "order_completed" {
                if let Some(map) = properties.as_object_mut() {
                    map.insert("total".to_string(), json!(((index % 200) + 1) as f64 / 3.0));
                }
            }
            items.push(json!({
                "type": "track",
                "userId": user,
                "event": event_type,
                "messageId": format!("scale-track-{index:010}"),
                "timestamp": base_timestamp,
                "properties": properties,
            }));
        }

        let started = Instant::now();
        let outcome = ingest_batch(pool, &identity_keys, &items).await?;
        let elapsed = started.elapsed();
        latencies_ms.push(elapsed.as_secs_f64() * 1000.0);
        engine_secs += elapsed.as_secs_f64();

        require(
            outcome.received == end - start,
            format!(
                "batch {batch}: received {} != {}",
                outcome.received,
                end - start
            ),
        )?;
        require(
            outcome.accepted == end - start,
            format!(
                "batch {batch}: accepted {} != {} (duplicates={}, rejected={}, first error={:?})",
                outcome.accepted,
                end - start,
                outcome.duplicates,
                outcome.rejected,
                outcome.errors.first()
            ),
        )?;
        accepted_total += outcome.accepted;
        duplicates_total += outcome.duplicates;
        rejected_total += outcome.rejected;
    }
    let wall_secs = wall_started.elapsed().as_secs_f64();
    let elapsed_ms = wall_started.elapsed().as_secs_f64() * 1000.0;
    let stats = LatencyStats::from_samples(latencies_ms);
    let wal_bytes: i64 = sqlx::query_scalar(
        "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), $1::text::pg_lsn)::bigint",
    )
    .bind(wal_start)
    .fetch_one(pool)
    .await?;

    // Verify both engine-reported acceptance and durable database totals.
    let (events, dedupe, tracked_messages, orders, profiles, identifiers, signals, dirty): (
        i64,
        i64,
        i64,
        i64,
        i64,
        i64,
        i64,
        i64,
    ) = sqlx::query_as(
        "SELECT \
           (SELECT count(*) FROM events.events), \
           (SELECT count(*) FROM events.ingest_dedupe), \
           (SELECT count(DISTINCT message_id) FROM events.events \
             WHERE message_id LIKE 'scale-track-%'), \
           (SELECT count(*) FROM events.events WHERE type = 'order_completed'), \
           (SELECT count(*) FROM identity.profiles), \
           (SELECT count(*) FROM identity.identifiers WHERE identifier_type = 'external_id'), \
           (SELECT count(*) FROM journeys.journey_signals), \
           (SELECT count(*) FROM segments.segment_dirty_users)",
    )
    .fetch_one(pool)
    .await?;
    let expected_orders = config.ingest_events.div_ceil(10) as i64;
    let expected_profiles = config.users as i64;
    let expected_dirty = config.users.min(config.ingest_events) as i64;
    require(
        accepted_total == config.ingest_events,
        format!(
            "accepted total {accepted_total} != {}",
            config.ingest_events
        ),
    )?;
    require(
        duplicates_total == 0 && rejected_total == 0,
        format!("unexpected duplicates={duplicates_total} rejected={rejected_total}"),
    )?;
    require(
        events == config.ingest_events as i64
            && dedupe == config.ingest_events as i64
            && tracked_messages == config.ingest_events as i64,
        format!(
            "database totals events={events} dedupe={dedupe} tracked_messages={tracked_messages} expected={}",
            config.ingest_events
        ),
    )?;
    require(
        orders == expected_orders,
        format!("order totals {orders} != {expected_orders}"),
    )?;
    require(
        profiles == expected_profiles && identifiers == expected_profiles,
        format!(
            "identity totals profiles={profiles} identifiers={identifiers} expected={expected_profiles}"
        ),
    )?;
    require(
        signals == config.ingest_events as i64 && dirty == expected_dirty,
        format!(
            "side-effect totals journey_signals={signals} dirty_users={dirty} expected_signals={} expected_dirty={expected_dirty}",
            config.ingest_events
        ),
    )?;

    let engine_throughput = accepted_total as f64 / engine_secs.max(f64::EPSILON);
    let wall_throughput = accepted_total as f64 / wall_secs.max(f64::EPSILON);
    let size_after: i64 = sqlx::query_scalar("SELECT pg_database_size(current_database())::bigint")
        .fetch_one(pool)
        .await?;
    let growth_bytes = size_after.saturating_sub(size_before);
    let growth_bytes_per_event = growth_bytes as f64 / accepted_total.max(1) as f64;
    println!(
        "ingest_batch records={} batch_size={} batches={} users={} accepted={} duplicates={} rejected={}",
        config.ingest_events,
        config.batch_size,
        batches,
        config.users,
        accepted_total,
        duplicates_total,
        rejected_total
    );
    println!(
        "ingest_batch throughput_events_per_sec={:.1} wall_events_per_sec={:.1} engine_ms={:.1} wall_ms={:.1}",
        engine_throughput,
        wall_throughput,
        engine_secs * 1000.0,
        elapsed_ms
    );
    println!(
        "ingest_batch batch_latency_ms p50={:.2} p95={:.2} p99={:.2} min={:.2} max={:.2} cluster_wal_bytes={wal_bytes}",
        stats.p50_ms, stats.p95_ms, stats.p99_ms, stats.min_ms, stats.max_ms
    );
    println!(
        "ingest_batch verified events={events} dedupe={dedupe} track_message_ids={tracked_messages} orders={orders} profiles={profiles} external_ids={identifiers} journey_signals={signals} dirty_users={dirty}"
    );
    println!(
        "ingest_batch db_growth bytes_before={} bytes_after={} growth_bytes={} growth_mb={:.2} growth_bytes_per_event={:.0}",
        size_before,
        size_after,
        growth_bytes,
        growth_bytes as f64 / (1024.0 * 1024.0),
        growth_bytes_per_event
    );
    println!(
        "controls phase=ingest isolated_fresh_db=true preidentified_users={} sequential_single_client=true quota_override={} debug_build={}",
        config.users,
        QUOTA_OVERRIDE,
        cfg!(debug_assertions)
    );
    Ok(())
}

async fn read_phase(config: Config) -> BenchResult<()> {
    let db = TestDb::fresh().await?;
    let result = run_read_phase(&db.pool, config).await;
    teardown_preserving_error(db, result).await
}

async fn timed<F, Fut>(runs: usize, mut op: F) -> BenchResult<LatencyStats>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = BenchResult<()>>,
{
    op().await?; // untimed warm-up
    let mut samples = Vec::with_capacity(runs);
    for _ in 0..runs {
        let started = Instant::now();
        op().await?;
        samples.push(started.elapsed().as_secs_f64() * 1000.0);
    }
    Ok(LatencyStats::from_samples(samples))
}

async fn benchmark_rollup(pool: &PgPool, runs: usize) -> BenchResult<()> {
    let end = analytics_store::report_anchor_hour(pool).await?;
    let start = end - 24 * 3600;
    let expected_rows: Vec<(i64, i64, i64, i64, i64)> = sqlx::query_as(
        "SELECT (floor(extract(epoch FROM occurred_at) / 3600)::bigint * 3600) AS bucket, \
                count(*) FILTER (WHERE source = 'http')::bigint, \
                count(*) FILTER (WHERE source = 'batch')::bigint, \
                count(*) FILTER (WHERE source = 'sdk')::bigint, \
                count(*) FILTER (WHERE source = 'import')::bigint \
         FROM events.events \
         WHERE occurred_at >= to_timestamp($1::bigint) \
           AND occurred_at < to_timestamp($2::bigint) \
         GROUP BY 1 ORDER BY 1",
    )
    .bind(start)
    .bind(end)
    .fetch_all(pool)
    .await?;
    let expected_total: i64 = expected_rows
        .iter()
        .map(|row| row.1 + row.2 + row.3 + row.4)
        .sum();
    let stats = timed(runs, || async {
        let rows = analytics_store::event_volume_hourly(pool, start, end, 3000).await?;
        let actual: Vec<(i64, i64, i64, i64, i64)> = rows
            .iter()
            .map(|row| (row.bucket, row.http, row.batch, row.sdk, row.imported))
            .collect();
        require(
            actual == expected_rows,
            "event_volume_hourly differs from raw event counts",
        )
    })
    .await?;
    println!(
        "read pg_event_volume_24h p50_ms={:.2} p95_ms={:.2} runs={runs} rows={} total={expected_total}",
        stats.p50_ms,
        stats.p95_ms,
        expected_rows.len()
    );
    Ok(())
}

async fn run_read_phase(pool: &PgPool, config: Config) -> BenchResult<()> {
    // Seed identities for the bulk event fixture.
    sqlx::query(
        "INSERT INTO identity.profiles (user_id, attributes, last_seen_at) \
         SELECT 'usr_scale_bulk_' || lpad(g::text, 8, '0'), \
                jsonb_build_object('plan', CASE WHEN g % 2 = 0 THEN 'pro' ELSE 'free' END), \
                now() - ((g % 86400) * interval '1 second') \
         FROM generate_series(1, $1::bigint) AS g",
    )
    .bind(config.bulk_users as i64)
    .execute(pool)
    .await?;
    sqlx::query(
        "INSERT INTO identity.identifiers (identifier_type, value, user_id) \
         SELECT 'external_id', user_id, user_id FROM identity.profiles \
         WHERE user_id LIKE 'usr_scale_bulk_%'",
    )
    .execute(pool)
    .await?;

    // Bulk SQL seed with generate_series: spread over the last 24 hours so
    // rows land in the fresh daily partitions and the recent dashboard window.
    let seed_started = Instant::now();
    sqlx::query(
        "INSERT INTO events.events \
           (occurred_at, event_id, user_id, type, properties, message_id, source) \
         SELECT \
           statement_timestamp() - (((g - 1) % 86400) * interval '1 second'), \
           uuidv7(), \
           'usr_scale_bulk_' || lpad((((g - 1) % $2::bigint) + 1)::text, 8, '0'), \
           CASE WHEN ((((g - 1) + ((g - 1) / $2::bigint)) % 10) = 0) \
                THEN 'order_completed' ELSE 'product_viewed' END, \
           jsonb_build_object('sku', 'SKU-' || (((g - 1) % 100) + 1)::text, 'n', g) \
             || CASE WHEN ((((g - 1) + ((g - 1) / $2::bigint)) % 10) = 0) \
                     THEN jsonb_build_object('total', ((g % 200) + 1)::numeric / 3.0) \
                     ELSE '{}'::jsonb END, \
           'scale-bulk-' || g::text, \
           CASE (g % 4) \
             WHEN 0 THEN 'http' \
             WHEN 1 THEN 'batch' \
             WHEN 2 THEN 'sdk' \
             ELSE 'import' \
           END \
         FROM generate_series(1, $1::bigint) AS g",
    )
    .bind(config.bulk_events as i64)
    .bind(config.bulk_users as i64)
    .execute(pool)
    .await?;
    let seed_ms = seed_started.elapsed().as_secs_f64() * 1000.0;
    sqlx::query("ANALYZE events.events").execute(pool).await?;
    sqlx::query("ANALYZE identity.profiles")
        .execute(pool)
        .await?;
    sqlx::query("ANALYZE identity.identifiers")
        .execute(pool)
        .await?;

    let mut expected_orders = 0usize;
    let mut expected_orders_by_user = vec![0usize; config.bulk_users];
    let mut expected_sample_events = 0usize;
    let mut expected_sample_orders = 0usize;
    for index in 0..config.bulk_events {
        let is_order = (index + index / config.bulk_users).is_multiple_of(10);
        if is_order {
            expected_orders += 1;
            expected_orders_by_user[index % config.bulk_users] += 1;
        }
        if index % config.bulk_users == 0 {
            expected_sample_events += 1;
            if is_order {
                expected_sample_orders += 1;
            }
        }
    }
    let expected_orders = expected_orders as i64;
    let expected_orders_by_user: Vec<i64> = expected_orders_by_user
        .into_iter()
        .map(|count| count as i64)
        .collect();
    let expected_sample_events = expected_sample_events as i64;
    let expected_sample_orders = expected_sample_orders as i64;
    let (events, profiles, distinct_users, orders, sample_events, stored_sample_orders): (
        i64,
        i64,
        i64,
        i64,
        i64,
        i64,
    ) = sqlx::query_as(
        "SELECT \
           (SELECT count(*) FROM events.events), \
           (SELECT count(*) FROM identity.profiles), \
           (SELECT count(DISTINCT user_id) FROM events.events), \
           (SELECT count(*) FROM events.events WHERE type = 'order_completed'), \
           (SELECT count(*) FROM events.events \
             WHERE user_id = 'usr_scale_bulk_00000001'), \
           (SELECT count(*) FROM events.events \
             WHERE user_id = 'usr_scale_bulk_00000001' AND type = 'order_completed')",
    )
    .fetch_one(pool)
    .await?;
    require(
        events == config.bulk_events as i64
            && profiles == config.bulk_users as i64
            && distinct_users == config.bulk_users as i64
            && orders == expected_orders
            && sample_events == expected_sample_events
            && stored_sample_orders == expected_sample_orders,
        format!(
            "bulk seed totals events={events} profiles={profiles} distinct_users={distinct_users} orders={orders} expected_orders={expected_orders} sample_events={sample_events} expected_sample_events={expected_sample_events} sample_orders={stored_sample_orders} expected_sample_orders={expected_sample_orders}"
        ),
    )?;
    require(
        expected_sample_orders > 0,
        "sample profile must have at least one order_completed event",
    )?;

    let sample_user = "usr_scale_bulk_00000001".to_string();
    let sample_group = vec![sample_user.clone()];
    let expected_timeline_rows = sample_events.min(50);

    println!(
        "bulk_seed events={} users={} seed_ms={:.1} rows_per_sec={:.0}",
        config.bulk_events,
        config.bulk_users,
        seed_ms,
        config.bulk_events as f64 / (seed_ms / 1000.0).max(f64::EPSILON)
    );
    println!(
        "bulk_seed verified events={events} profiles={profiles} distinct_users={distinct_users} orders={orders} sample_user_events={sample_events} sample_user_orders={expected_sample_orders}"
    );

    // Actual dashboard overview read (headline totals + series).
    let pool_clone = pool.clone();
    let bulk_users = config.bulk_users;
    let overview = timed(config.read_runs, move || {
        let pool = pool_clone.clone();
        async move {
            let metrics =
                dashboard::overview_metrics(&pool, OverviewRange::Day, Utc::now()).await?;
            require(
                metrics.total_profiles == bulk_users as i64,
                format!(
                    "overview total_profiles {} != {bulk_users}",
                    metrics.total_profiles
                ),
            )?;
            Ok(())
        }
    })
    .await?;
    println!(
        "read dashboard_overview p50_ms={:.2} p95_ms={:.2} min_ms={:.2} max_ms={:.2} runs={}",
        overview.p50_ms, overview.p95_ms, overview.min_ms, overview.max_ms, config.read_runs
    );

    // Actual dashboard profile directory read.
    let pool_clone = pool.clone();
    let profiles_read = timed(config.read_runs, move || {
        let pool = pool_clone.clone();
        async move {
            let page = dashboard::profiles_index(
                &pool,
                &ProfileFilter {
                    limit: 50,
                    offset: 0,
                    ..ProfileFilter::default()
                },
            )
            .await?;
            require(
                page.total == bulk_users as i64 && page.rows.len() == bulk_users.min(50),
                format!(
                    "profiles_index total={} rows={} expected_total={bulk_users}",
                    page.total,
                    page.rows.len()
                ),
            )?;
            Ok(())
        }
    })
    .await?;
    println!(
        "read dashboard_profiles p50_ms={:.2} p95_ms={:.2} min_ms={:.2} max_ms={:.2} runs={}",
        profiles_read.p50_ms,
        profiles_read.p95_ms,
        profiles_read.min_ms,
        profiles_read.max_ms,
        config.read_runs
    );

    // Actual event browser / profile timeline read.
    let pool_clone = pool.clone();
    let group_clone = sample_group.clone();
    let timeline = timed(config.read_runs, move || {
        let pool = pool_clone.clone();
        let group = group_clone.clone();
        async move {
            let mut conn = pool.acquire().await?;
            let rows = list_profile_events(&mut conn, &group, None, None, None, None, 50).await?;
            require(
                rows.len() as i64 == expected_timeline_rows,
                format!("timeline rows {} != {expected_timeline_rows}", rows.len()),
            )?;
            Ok(())
        }
    })
    .await?;
    println!(
        "read event_browser_profile_timeline p50_ms={:.2} p95_ms={:.2} min_ms={:.2} max_ms={:.2} runs={} rows={}",
        timeline.p50_ms,
        timeline.p95_ms,
        timeline.min_ms,
        timeline.max_ms,
        config.read_runs,
        expected_timeline_rows
    );

    // Actual per-profile analytics: order count and lifetime value.
    let pool_clone = pool.clone();
    let group_clone = sample_group.clone();
    let order_stats = timed(config.read_runs, move || {
        let pool = pool_clone.clone();
        let group = group_clone.clone();
        async move {
            let (count, ltv) = dashboard::profile_order_stats(&pool, &group).await?;
            require(
                count == expected_sample_orders,
                format!("profile_order_stats count {count} != {expected_sample_orders}"),
            )?;
            require(
                ltv.is_finite() && ltv >= 0.0,
                "profile_order_stats ltv invalid",
            )?;
            Ok(())
        }
    })
    .await?;
    println!(
        "read profile_order_stats p50_ms={:.2} p95_ms={:.2} min_ms={:.2} max_ms={:.2} runs={} orders={}",
        order_stats.p50_ms,
        order_stats.p95_ms,
        order_stats.min_ms,
        order_stats.max_ms,
        config.read_runs,
        expected_sample_orders
    );

    // Actual bounded segment catalog read over recent events and profiles.
    let pool_clone = pool.clone();
    let catalog = timed(config.read_runs, move || {
        let pool = pool_clone.clone();
        async move {
            let value = dashboard::segment_catalog(&pool, 30, &PII_KEYS).await?;
            let events: Vec<&str> = value["events"]
                .as_array()
                .map(|items| items.iter().filter_map(Value::as_str).collect())
                .unwrap_or_default();
            let properties = value["properties"]
                .as_object()
                .ok_or("segment_catalog missing properties")?;
            let has_real_event = events.iter().any(|event_type| {
                !event_type.is_empty()
                    && properties
                        .get(*event_type)
                        .and_then(Value::as_array)
                        .is_some_and(|items| !items.is_empty())
            });
            require(
                has_real_event,
                "segment_catalog missing event type with properties",
            )?;
            let attributes: Vec<&str> = value["attributes"]
                .as_array()
                .map(|items| items.iter().filter_map(Value::as_str).collect())
                .unwrap_or_default();
            require(attributes.contains(&"plan"), "segment_catalog missing plan")?;
            Ok(())
        }
    })
    .await?;
    println!(
        "read segment_catalog p50_ms={:.2} p95_ms={:.2} min_ms={:.2} max_ms={:.2} runs={}",
        catalog.p50_ms, catalog.p95_ms, catalog.min_ms, catalog.max_ms, config.read_runs
    );

    // Product read: bounded segment preview inputs with a 7-day order count.
    let preview_limit = 500usize;
    let expected_preview_rows = config.bulk_users.min(preview_limit);
    let pool_clone = pool.clone();
    let expected_counts = expected_orders_by_user.clone();
    let preview = timed(config.read_runs, move || {
        let pool = pool_clone.clone();
        let expected_counts = expected_counts.clone();
        async move {
            let predicates = [EventPredicate {
                event: "order_completed".to_string(),
                window_secs: 7 * 86_400,
                filters: Vec::new(),
            }];
            let rows = evaluation_inputs(
                &pool,
                Candidates::Preview(preview_limit as i64),
                &predicates,
                &[],
            )
            .await?;
            require(
                rows.len() == expected_preview_rows,
                format!(
                    "evaluation preview rows {} != {expected_preview_rows}",
                    rows.len()
                ),
            )?;
            for row in &rows {
                let index = row
                    .user_id
                    .strip_prefix("usr_scale_bulk_")
                    .and_then(|suffix| suffix.parse::<usize>().ok())
                    .and_then(|number| number.checked_sub(1))
                    .ok_or_else(|| format!("unexpected preview user_id {}", row.user_id))?;
                let expected = expected_counts
                    .get(index)
                    .copied()
                    .ok_or_else(|| format!("preview user_id out of range: {}", row.user_id))?;
                require(
                    row.counts.len() == 1 && row.counts.first().copied() == Some(expected),
                    format!(
                        "preview counts for {} {:?} != [{expected}]",
                        row.user_id, row.counts
                    ),
                )?;
                require(
                    row.attributes.is_some(),
                    format!("preview profile {} missing attributes", row.user_id),
                )?;
            }
            Ok(())
        }
    })
    .await?;
    println!(
        "read segment_evaluation_preview p50_ms={:.2} p95_ms={:.2} min_ms={:.2} max_ms={:.2} runs={} profiles={} predicate=order_completed window=7d",
        preview.p50_ms,
        preview.p95_ms,
        preview.min_ms,
        preview.max_ms,
        config.read_runs,
        expected_preview_rows
    );

    // Aggregate SQL (not a product read): bounded 7-day event analytics.
    let pool_clone = pool.clone();
    let analytics = timed(config.read_runs, move || {
        let pool = pool_clone.clone();
        async move {
            let rows: Vec<(String, i64, i64)> = sqlx::query_as(
                "SELECT type, count(*)::bigint, count(DISTINCT user_id)::bigint \
                 FROM events.events \
                 WHERE occurred_at > statement_timestamp() - interval '7 days' \
                   AND occurred_at <= statement_timestamp() \
                 GROUP BY type ORDER BY type",
            )
            .fetch_all(&pool)
            .await?;
            let total: i64 = rows.iter().map(|(_, count, _)| *count).sum();
            let order_count = rows
                .iter()
                .find(|(event_type, _, _)| event_type == "order_completed")
                .map(|(_, count, _)| *count)
                .unwrap_or(0);
            require(
                total == events && order_count == orders,
                format!(
                    "event analytics total={total} order_completed={order_count} expected_total={events} expected_orders={orders}"
                ),
            )?;
            Ok(())
        }
    })
    .await?;
    println!(
        "aggregate_sql event_type_analytics_7d p50_ms={:.2} p95_ms={:.2} min_ms={:.2} max_ms={:.2} runs={} total={} order_completed={}",
        analytics.p50_ms,
        analytics.p95_ms,
        analytics.min_ms,
        analytics.max_ms,
        config.read_runs,
        events,
        orders
    );

    benchmark_rollup(pool, config.read_runs).await?;
    println!(
        "controls phase=reads isolated_fresh_db=true bulk_seed=generate_series read_runs={} debug_build={}",
        config.read_runs,
        cfg!(debug_assertions)
    );
    Ok(())
}

#[tokio::main]
async fn main() -> BenchResult<()> {
    let config = Config::from_env()?;
    println!(
        "scale benchmark config ingest_events={} batch_size={} users={} bulk_events={} bulk_users={} read_runs={}",
        config.ingest_events,
        config.batch_size,
        config.users,
        config.bulk_events,
        config.bulk_users,
        config.read_runs
    );
    ingest_phase(config).await?;
    read_phase(config).await?;
    Ok(())
}
