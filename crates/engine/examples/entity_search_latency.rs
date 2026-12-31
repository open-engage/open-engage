#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::too_many_arguments
)]

//! Opt-in SRCH-001 latency harness for legacy vs indexed entity search on
//! disposable PostgreSQL 18 databases. Emits JSON Lines: fixture metadata,
//! query plans, and one sample per timed call. See
//! `docs/engineering/evidence/SRCH-001.md` for the archived run.

use std::time::Instant;

use open_engage_storage::dashboard::ProfileFilter;
use open_engage_storage::search::{EntitySearch, QueryMode};
use open_engage_testkit::TestDb;
use serde_json::{json, Map, Value};
use sqlx::PgPool;

type BenchResult<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const TARGET_USER: &str = "usr_search_001234";
const TARGET_IDENTIFIER: &str = "ext-001234";

#[derive(Debug, Clone)]
struct Config {
    cardinalities: Vec<i64>,
    runs: usize,
    samples: usize,
}

impl Config {
    fn from_env() -> BenchResult<Self> {
        let raw = std::env::var("OPENENGAGE_SEARCH_LATENCY_CARDINALITIES")
            .unwrap_or_else(|_| "10000,50000".to_string());
        let mut cardinalities = Vec::new();
        for part in raw.split(',') {
            let value: i64 = part
                .trim()
                .parse()
                .map_err(|error| format!("OPENENGAGE_SEARCH_LATENCY_CARDINALITIES: {error}"))?;
            require(
                (2_000..=1_000_000).contains(&value),
                "each cardinality must be between 2000 and 1000000",
            )?;
            cardinalities.push(value);
        }
        require(
            !cardinalities.is_empty(),
            "OPENENGAGE_SEARCH_LATENCY_CARDINALITIES must not be empty",
        )?;
        let runs = env_usize("OPENENGAGE_SEARCH_LATENCY_RUNS", 5)?;
        let samples = env_usize("OPENENGAGE_SEARCH_LATENCY_SAMPLES", 20)?;
        require(
            (1..=20).contains(&runs),
            "OPENENGAGE_SEARCH_LATENCY_RUNS must be between 1 and 20",
        )?;
        require(
            (1..=1000).contains(&samples),
            "OPENENGAGE_SEARCH_LATENCY_SAMPLES must be between 1 and 1000",
        )?;
        Ok(Self {
            cardinalities,
            runs,
            samples,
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

fn require(condition: bool, message: impl Into<String>) -> BenchResult<()> {
    if condition {
        Ok(())
    } else {
        Err(Box::new(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            message.into(),
        )))
    }
}

fn base_filter() -> ProfileFilter {
    ProfileFilter {
        limit: 25,
        offset: 0,
        ..Default::default()
    }
}

fn profile_queries() -> Vec<(&'static str, ProfileFilter)> {
    vec![
        (
            "q_substring",
            ProfileFilter {
                q: Some("needle-1234".into()),
                ..base_filter()
            },
        ),
        (
            "attribute_selective",
            ProfileFilter {
                attributes: vec![("needle".into(), "needle-1234".into())],
                ..base_filter()
            },
        ),
        (
            "attribute_common",
            ProfileFilter {
                attributes: vec![("plan".into(), "enterprise".into())],
                ..base_filter()
            },
        ),
        ("directory_default", base_filter()),
    ]
}

fn expected_total(cardinality: i64, query: &str) -> i64 {
    match query {
        "q_substring" | "attribute_selective" => 1,
        "attribute_common" => cardinality / 3,
        "directory_default" => cardinality,
        other => panic!("unknown query {other}"),
    }
}

fn emit(value: Value) -> BenchResult<()> {
    println!("{}", serde_json::to_string(&value)?);
    Ok(())
}

async fn seed_fixture(pool: &PgPool, cardinality: i64) -> BenchResult<u64> {
    let started = Instant::now();
    sqlx::query(
        "INSERT INTO identity.profiles(user_id, attributes, tags, last_seen_at) \
         SELECT 'usr_search_' || lpad(g::text, 6, '0'), \
                jsonb_build_object( \
                  'plan', CASE WHEN g % 3 = 0 THEN 'enterprise' \
                               WHEN g % 5 = 0 THEN 'pro' ELSE 'free' END, \
                  'sku', md5(g::text)) \
                || CASE WHEN g = 1234 THEN jsonb_build_object('needle', 'needle-1234') \
                        ELSE '{}'::jsonb END, \
                ARRAY['tag-' || (g % 50)::text], \
                clock_timestamp() - (g * interval '1 second') \
         FROM generate_series(1, $1::bigint) AS g",
    )
    .bind(cardinality)
    .execute(pool)
    .await?;
    sqlx::query(
        "INSERT INTO identity.identifiers(identifier_type, value, user_id) \
         SELECT 'external_id', 'ext-' || lpad(g::text, 6, '0'), \
                'usr_search_' || lpad(g::text, 6, '0') \
         FROM generate_series(1, $1::bigint) AS g",
    )
    .bind(cardinality)
    .execute(pool)
    .await?;
    for table in [
        "identity.profiles",
        "identity.identifiers",
        "identity.profile_attributes",
        "identity.profile_tags",
    ] {
        sqlx::query(&format!("ANALYZE {table}"))
            .execute(pool)
            .await?;
    }
    Ok(started.elapsed().as_millis() as u64)
}

async fn fixture_counts(pool: &PgPool, cardinality: i64) -> BenchResult<()> {
    let profiles: i64 = sqlx::query_scalar("SELECT count(*) FROM identity.profiles")
        .fetch_one(pool)
        .await?;
    let identifiers: i64 = sqlx::query_scalar("SELECT count(*) FROM identity.identifiers")
        .fetch_one(pool)
        .await?;
    let attributes: i64 = sqlx::query_scalar("SELECT count(*) FROM identity.profile_attributes")
        .fetch_one(pool)
        .await?;
    let tags: i64 = sqlx::query_scalar("SELECT count(*) FROM identity.profile_tags")
        .fetch_one(pool)
        .await?;
    require(profiles == cardinality, "profile count mismatch")?;
    require(identifiers == cardinality, "identifier count mismatch")?;
    require(
        attributes == cardinality * 2 + 1,
        "derived attribute count mismatch",
    )?;
    require(tags == cardinality, "derived tag count mismatch")?;
    let report = EntitySearch::indexed(pool.clone())
        .verify_derived_index()
        .await?;
    require(
        report.attribute_rows == attributes && report.tag_rows == tags,
        "derived index verification mismatch",
    )?;
    Ok(())
}

async fn emit_plans(pool: &PgPool, cardinality: i64, run: usize) -> BenchResult<()> {
    if run != 1 {
        return Ok(());
    }
    let search = EntitySearch::indexed(pool.clone());
    for (query, filter) in profile_queries() {
        let lines = search.explain_profiles_index(&filter).await?;
        emit(json!({
            "kind": "plan",
            "cardinality": cardinality,
            "run": run,
            "query": query,
            "lines": lines,
        }))?;
    }
    Ok(())
}

async fn emit_meta(pool: &PgPool, config: &Config) -> BenchResult<()> {
    let version: String = sqlx::query_scalar("SELECT version()")
        .fetch_one(pool)
        .await?;
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT name, setting FROM pg_settings \
         WHERE name IN ('shared_buffers', 'work_mem', 'maintenance_work_mem', \
                        'max_connections', 'fsync', 'synchronous_commit', \
                        'wal_compression', 'max_wal_size', 'random_page_cost', \
                        'seq_page_cost', 'effective_cache_size', 'server_version') \
         ORDER BY name",
    )
    .fetch_all(pool)
    .await?;
    let mut settings = Map::new();
    for (name, setting) in rows {
        settings.insert(name, Value::String(setting));
    }
    emit(json!({
        "kind": "meta",
        "postgres_version": version,
        "settings": settings,
        "debug_build": cfg!(debug_assertions),
        "cardinalities": config.cardinalities,
        "runs": config.runs,
        "samples": config.samples,
    }))?;
    Ok(())
}

async fn measure_profile_query(
    search: &EntitySearch,
    mode: &'static str,
    query: &'static str,
    filter: &ProfileFilter,
    expected: i64,
    cardinality: i64,
    run: usize,
    samples: usize,
) -> BenchResult<()> {
    for sample in 0..samples {
        let started = Instant::now();
        let page = search.profiles_index(filter).await?;
        let ms = started.elapsed().as_secs_f64() * 1000.0;
        require(page.total == expected, "query total mismatch")?;
        emit(json!({
            "kind": "sample",
            "run": run,
            "cardinality": cardinality,
            "query": query,
            "mode": mode,
            "sample": sample,
            "ms": ms,
            "ok": true,
        }))?;
    }
    Ok(())
}

async fn run_one(pool: &PgPool, config: &Config, cardinality: i64, run: usize) -> BenchResult<()> {
    let seed_ms = seed_fixture(pool, cardinality).await?;
    fixture_counts(pool, cardinality).await?;
    emit(json!({
        "kind": "fixture",
        "run": run,
        "cardinality": cardinality,
        "seed_ms": seed_ms,
        "profiles": cardinality,
        "identifiers": cardinality,
        "profile_attributes": cardinality * 2 + 1,
        "profile_tags": cardinality,
        "seed": 1234,
        "generator": "entity_search_latency_v1",
    }))?;
    emit_plans(pool, cardinality, run).await?;

    let legacy = EntitySearch::legacy(pool.clone());
    let indexed = EntitySearch::indexed(pool.clone());
    require(legacy.mode() == QueryMode::Legacy, "legacy mode")?;
    require(indexed.mode() == QueryMode::Indexed, "indexed mode")?;
    let capabilities = indexed.capabilities().await?;
    require(!capabilities.pg_trgm, "default harness expects no pg_trgm")?;

    for (query, filter) in profile_queries() {
        let expected = expected_total(cardinality, query);
        let legacy_page = legacy.profiles_index(&filter).await?;
        let indexed_page = indexed.profiles_index(&filter).await?;
        require(
            legacy_page == indexed_page,
            format!("legacy/indexed parity failed for {query}"),
        )?;
        require(legacy_page.total == expected, "warm-up total mismatch")?;
        measure_profile_query(
            &legacy,
            "legacy",
            query,
            &filter,
            expected,
            cardinality,
            run,
            config.samples,
        )
        .await?;
        measure_profile_query(
            &indexed,
            "indexed",
            query,
            &filter,
            expected,
            cardinality,
            run,
            config.samples,
        )
        .await?;
    }

    let profile = indexed
        .lookup_profile(TARGET_USER)
        .await?
        .ok_or("target profile missing")?;
    require(profile.user_id == TARGET_USER, "lookup profile mismatch")?;
    let by_identifier = indexed
        .lookup_profile_by_identifier("external_id", TARGET_IDENTIFIER)
        .await?
        .ok_or("identifier lookup missing")?;
    require(
        by_identifier.user_id == TARGET_USER,
        "lookup identifier mismatch",
    )?;
    for (query, kind) in [
        ("lookup_profile_by_id", "profile"),
        ("lookup_profile_by_identifier", "identifier"),
    ] {
        for sample in 0..config.samples {
            let started = Instant::now();
            let ok = match kind {
                "profile" => indexed.lookup_profile(TARGET_USER).await?.is_some(),
                _ => indexed
                    .lookup_profile_by_identifier("external_id", TARGET_IDENTIFIER)
                    .await?
                    .is_some(),
            };
            let ms = started.elapsed().as_secs_f64() * 1000.0;
            require(ok, "W1 lookup returned no row")?;
            emit(json!({
                "kind": "sample",
                "run": run,
                "cardinality": cardinality,
                "query": query,
                "mode": "w1",
                "sample": sample,
                "ms": ms,
                "ok": true,
            }))?;
        }
    }
    Ok(())
}

async fn finish<T>(db: TestDb, result: BenchResult<T>) -> BenchResult<T> {
    let cleanup = db.teardown().await;
    match (result, cleanup) {
        (Ok(value), Ok(())) => Ok(value),
        (Err(error), Ok(())) => Err(error),
        (Ok(_), Err(error)) => Err(format!("benchmark teardown failed: {error}").into()),
        (Err(error), Err(cleanup)) => {
            Err(format!("{error}; benchmark teardown also failed: {cleanup}").into())
        }
    }
}

async fn run_phase(config: &Config, cardinality: i64, run: usize) -> BenchResult<()> {
    let started = Instant::now();
    let db = TestDb::fresh().await?;
    let setup_ms = started.elapsed().as_millis() as u64;
    let result = async {
        emit(json!({
            "kind": "setup",
            "run": run,
            "cardinality": cardinality,
            "migrate_setup_ms": setup_ms,
        }))?;
        run_one(&db.pool, config, cardinality, run).await
    }
    .await;
    finish(db, result).await
}

#[tokio::main]
async fn main() -> BenchResult<()> {
    let config = Config::from_env()?;
    let db = TestDb::fresh().await?;
    let meta_result = emit_meta(&db.pool, &config).await;
    finish(db, meta_result).await?;
    for cardinality in config.cardinalities.clone() {
        for run in 1..=config.runs {
            run_phase(&config, cardinality, run).await?;
        }
    }
    Ok(())
}
