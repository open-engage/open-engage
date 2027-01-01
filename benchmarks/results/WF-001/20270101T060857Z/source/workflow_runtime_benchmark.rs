#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::too_many_arguments
)]

//! Opt-in WF-001 benchmark for bounded workflow run claiming and worker tick
//! throughput on disposable PostgreSQL 18 databases.
//!
//! Emits JSON Lines (meta, setup, fixture, claim_batch, tick, final) so the
//! archived artifact can be reproduced from raw samples. See
//! `docs/engineering/evidence/WF-001.md` and `benchmarks/methodology.md`.

use std::time::{Duration, Instant};

use open_engage_engine::workflow_runtime::{
    parse_definition, HistoryKind, WorkflowRuntime, WorkflowRuntimeConfig,
};
use open_engage_storage::workflow::{self as store, MAX_CLAIM_BATCH};
use open_engage_testkit::TestDb;
use serde_json::{json, Map, Value};
use sqlx::PgPool;
use uuid::Uuid;

type BenchResult<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const DEFAULT_BATCH_SIZES: &str = "1,16,32";
const DEFAULT_RUNS: usize = 5;
const DEFAULT_SAMPLES_PER_RUN: usize = 3;
const DEFAULT_SEED: u64 = 9001;
const DEFINITION_NAME: &str = "wf001-benchmark";
const DEFINITION_KIND: &str = "generic";
const LEASE_TTL: Duration = Duration::from_secs(30);

#[derive(Debug, Clone)]
struct Config {
    batch_sizes: Vec<usize>,
    runs: usize,
    samples_per_run: usize,
    seed: u64,
}

impl Config {
    fn from_env() -> BenchResult<Self> {
        let raw_batches = std::env::var("OPENENGAGE_WORKFLOW_BENCH_BATCHES")
            .unwrap_or_else(|_| DEFAULT_BATCH_SIZES.to_string());
        let batch_sizes = parse_batch_sizes(&raw_batches)?;
        let runs = env_usize("OPENENGAGE_WORKFLOW_BENCH_RUNS", DEFAULT_RUNS)?;
        require(
            (1..=20).contains(&runs),
            "OPENENGAGE_WORKFLOW_BENCH_RUNS must be between 1 and 20",
        )?;
        let samples_per_run =
            env_usize("OPENENGAGE_WORKFLOW_BENCH_SAMPLES", DEFAULT_SAMPLES_PER_RUN)?;
        require(
            (1..=20).contains(&samples_per_run),
            "OPENENGAGE_WORKFLOW_BENCH_SAMPLES must be between 1 and 20",
        )?;
        let raw_seed = std::env::var("OPENENGAGE_WORKFLOW_BENCH_SEED")
            .unwrap_or_else(|_| DEFAULT_SEED.to_string());
        let seed = parse_seed(&raw_seed)?;
        Ok(Self {
            batch_sizes,
            runs,
            samples_per_run,
            seed,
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

fn parse_batch_sizes(raw: &str) -> std::result::Result<Vec<usize>, String> {
    let mut sizes = Vec::new();
    for part in raw.split(',') {
        let trimmed = part.trim();
        if trimmed.is_empty() {
            return Err("batch size list must not contain empty entries".to_string());
        }
        let size: usize = trimmed
            .parse()
            .map_err(|error| format!("invalid batch size '{trimmed}': {error}"))?;
        if !(1..=MAX_CLAIM_BATCH).contains(&size) {
            return Err(format!(
                "batch size {size} is outside 1..={MAX_CLAIM_BATCH}"
            ));
        }
        if sizes.contains(&size) {
            return Err(format!("duplicate batch size {size}"));
        }
        sizes.push(size);
    }
    if sizes.is_empty() {
        return Err("batch size list must not be empty".to_string());
    }
    sizes.sort_unstable();
    Ok(sizes)
}

fn parse_seed(raw: &str) -> std::result::Result<u64, String> {
    let trimmed = raw.trim();
    let parsed = if let Some(hex) = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
    {
        u64::from_str_radix(hex, 16)
    } else {
        trimmed.parse::<u64>()
    };
    parsed.map_err(|error| format!("OPENENGAGE_WORKFLOW_BENCH_SEED: {error}"))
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

fn emit(value: Value) -> BenchResult<()> {
    println!("{}", serde_json::to_string(&value)?);
    Ok(())
}

fn bench_spec() -> Value {
    json!({
        "schema_version": 1,
        "kind": DEFINITION_KIND,
        "start": "done",
        "steps": [{"type": "complete", "id": "done", "reason": "benchmark"}]
    })
}

fn bench_run_id(seed: u64, batch_size: usize, run: usize, sample: usize, item: usize) -> Uuid {
    let value = (u128::from(seed) << 64)
        ^ (u128::from(batch_size as u64) << 48)
        ^ (u128::from(run as u64) << 40)
        ^ (u128::from(sample as u64) << 32)
        ^ u128::from(item as u64)
        ^ 0x5746_3030_3100_0000u128;
    Uuid::from_u128(value)
}

async fn emit_meta(pool: &PgPool, config: &Config, checksum: &str) -> BenchResult<()> {
    let version: String = sqlx::query_scalar("SELECT version()")
        .fetch_one(pool)
        .await?;
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT name, setting FROM pg_settings \
         WHERE name IN ('shared_buffers', 'work_mem', 'maintenance_work_mem', \
                        'max_connections', 'fsync', 'synchronous_commit', \
                        'wal_compression', 'max_wal_size', 'random_page_cost', \
                        'seq_page_cost', 'effective_cache_size', 'server_version', \
                        'autovacuum_vacuum_scale_factor') \
         ORDER BY name",
    )
    .fetch_all(pool)
    .await?;
    let mut settings = Map::new();
    for (name, setting) in rows {
        settings.insert(name, Value::String(setting));
    }
    let binary_bytes = std::env::current_exe()
        .ok()
        .and_then(|path| std::fs::metadata(path).ok())
        .map(|metadata| metadata.len());
    let hostname = std::env::var("HOSTNAME")
        .ok()
        .or_else(|| std::env::var("HOST").ok());
    emit(json!({
        "kind": "meta",
        "benchmark": "wf-001-workflow-runtime",
        "postgres_version": version,
        "settings": settings,
        "debug_build": cfg!(debug_assertions),
        "os": std::env::consts::OS,
        "arch": std::env::consts::ARCH,
        "hostname": hostname,
        "binary_bytes": binary_bytes,
        "batch_sizes": config.batch_sizes,
        "runs": config.runs,
        "samples_per_run": config.samples_per_run,
        "seed": config.seed,
        "definition_kind": DEFINITION_KIND,
        "definition_name": DEFINITION_NAME,
        "definition_checksum_sha256": checksum,
        "definition_spec": bench_spec(),
        "lease_ttl_seconds": LEASE_TTL.as_secs(),
        "workload": "single complete-step definition; each timed tick claims and completes one bounded batch and appends NodeEntered+RunCompleted per run",
        "runtime": "tokio current_thread",
    }))?;
    Ok(())
}

async fn run_phase(
    config: &Config,
    batch_size: usize,
    run: usize,
    spec: &Value,
    checksum: &str,
    meta_emitted: &mut bool,
) -> BenchResult<()> {
    let setup_started = Instant::now();
    let db = TestDb::fresh().await?;
    let migrate_setup_ms = setup_started.elapsed().as_secs_f64() * 1000.0;
    let result: BenchResult<()> = async {
        emit(json!({
            "kind": "setup",
            "batch_size": batch_size,
            "run": run,
            "migrate_setup_ms": migrate_setup_ms,
        }))?;
        let runtime = WorkflowRuntime::new(WorkflowRuntimeConfig::default())?;
        let definition = runtime
            .create_definition(&db.pool, DEFINITION_KIND, DEFINITION_NAME, spec)
            .await?;
        emit(json!({
            "kind": "fixture",
            "batch_size": batch_size,
            "run": run,
            "definition_id": definition.definition_id.to_string(),
            "definition_revision": definition.active_revision,
            "definition_checksum_sha256": checksum,
            "runs_per_sample": batch_size,
            "samples_per_run": config.samples_per_run,
        }))?;
        if !*meta_emitted {
            emit_meta(&db.pool, config, checksum).await?;
            *meta_emitted = true;
        }

        for sample in 0..config.samples_per_run {
            let mut run_ids = Vec::with_capacity(batch_size);
            let fixture_started = Instant::now();
            for item in 0..batch_size {
                let run_id = bench_run_id(config.seed, batch_size, run, sample, item);
                runtime
                    .start(
                        &db.pool,
                        run_id,
                        definition.definition_id,
                        json!({
                            "seed": config.seed,
                            "batch_size": batch_size,
                            "run": run,
                            "sample": sample,
                            "item": item,
                        }),
                    )
                    .await?;
                run_ids.push(run_id);
            }
            let fixture_prepare_ms = fixture_started.elapsed().as_secs_f64() * 1000.0;

            // Claim-only latency: same bounded claim statement as the tick loop,
            // timed without the surrounding tick phases, then rolled back so the
            // timed tick below claims and advances these runs.
            let mut tx = db.pool.begin().await?;
            let claim_started = Instant::now();
            let claimed = store::claim_runs(&mut tx, Uuid::now_v7(), LEASE_TTL, batch_size).await?;
            let claim_batch_ms = claim_started.elapsed().as_secs_f64() * 1000.0;
            tx.rollback().await?;
            require(
                claimed.len() == batch_size,
                format!(
                    "claim batch expected {batch_size} runs, got {}",
                    claimed.len()
                ),
            )?;
            emit(json!({
                "kind": "claim_batch",
                "batch_size": batch_size,
                "run": run,
                "sample": sample,
                "latency_ms": claim_batch_ms,
                "claimed": claimed.len(),
                "fixture_prepare_ms": fixture_prepare_ms,
                "ok": true,
            }))?;

            let before = runtime.metrics();
            let tick_started = Instant::now();
            let report = runtime.tick_with_budget(&db.pool, batch_size).await?;
            let tick_ms = tick_started.elapsed().as_secs_f64() * 1000.0;
            let after = runtime.metrics();
            let completed_delta = after.runs_completed - before.runs_completed;
            let history_delta = after.history_events_appended - before.history_events_appended;
            require(
                report.runs_claimed == batch_size as u64,
                format!(
                    "tick claimed {} runs, expected {batch_size}",
                    report.runs_claimed
                ),
            )?;
            require(
                report.runs_advanced == batch_size as u64,
                format!(
                    "tick advanced {} runs, expected {batch_size}",
                    report.runs_advanced
                ),
            )?;
            require(
                completed_delta == batch_size as u64,
                format!("completed delta {completed_delta}, expected {batch_size}"),
            )?;
            require(
                history_delta == (batch_size as u64) * 2,
                format!(
                    "history appended delta {history_delta}, expected {}",
                    batch_size * 2
                ),
            )?;
            for run_id in &run_ids {
                let record = runtime.get_run(&db.pool, *run_id).await?;
                require(
                    record.status == "completed",
                    format!("run {run_id} ended in status {}", record.status),
                )?;
                let events = runtime.history(&db.pool, *run_id, 0, 10).await?;
                let kinds: Vec<HistoryKind> = events.iter().map(|event| event.kind).collect();
                require(
                    kinds
                        == vec![
                            HistoryKind::RunStarted,
                            HistoryKind::NodeEntered,
                            HistoryKind::RunCompleted,
                        ],
                    format!("run {run_id} history mismatch: {kinds:?}"),
                )?;
            }
            let tick_seconds = tick_ms / 1000.0;
            let throughput_runs_per_sec = if tick_seconds > 0.0 {
                batch_size as f64 / tick_seconds
            } else {
                0.0
            };
            emit(json!({
                "kind": "tick",
                "batch_size": batch_size,
                "run": run,
                "sample": sample,
                "latency_ms": tick_ms,
                "runs_claimed": report.runs_claimed,
                "runs_advanced": report.runs_advanced,
                "runs_completed": completed_delta,
                "history_events_appended": history_delta,
                "throughput_runs_per_sec": throughput_runs_per_sec,
                "task_lag_seconds": report.task_lag_seconds,
                "verified": true,
                "ok": true,
            }))?;
        }
        Ok(())
    }
    .await;
    finish(db, result).await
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

#[tokio::main(flavor = "current_thread")]
async fn main() -> BenchResult<()> {
    let config = Config::from_env()?;
    let spec = bench_spec();
    let parsed = parse_definition(&spec, DEFINITION_KIND)?;
    let checksum = hex::encode(parsed.checksum);
    let mut meta_emitted = false;
    for &batch_size in &config.batch_sizes {
        for run in 1..=config.runs {
            eprintln!(
                "workflow_runtime_benchmark batch_size={} run={}/{} samples={}",
                batch_size, run, config.runs, config.samples_per_run
            );
            run_phase(
                &config,
                batch_size,
                run,
                &spec,
                &checksum,
                &mut meta_emitted,
            )
            .await?;
        }
    }
    emit(json!({
        "kind": "final",
        "complete": true,
        "batch_sizes": config.batch_sizes,
        "runs": config.runs,
        "samples_per_run": config.samples_per_run,
        "seed": config.seed,
        "definition_checksum_sha256": checksum,
    }))?;
    eprintln!("workflow_runtime_benchmark complete");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_batch_sizes_defaults_sorts_and_rejects_invalid_values() {
        assert_eq!(parse_batch_sizes("32, 1, 16").unwrap(), vec![1, 16, 32]);
        assert_eq!(parse_batch_sizes("1000").unwrap(), vec![1000]);
        assert!(parse_batch_sizes("").is_err());
        assert!(parse_batch_sizes("0").is_err());
        assert!(parse_batch_sizes("1001").is_err());
        assert!(parse_batch_sizes("1,1").is_err());
        assert!(parse_batch_sizes("1,,2").is_err());
    }

    #[test]
    fn parse_seed_supports_decimal_and_hex() {
        assert_eq!(parse_seed("9001").unwrap(), 9001);
        assert_eq!(parse_seed(" 0x2a ").unwrap(), 42);
        assert!(parse_seed("nope").is_err());
    }

    #[test]
    fn bench_run_id_is_deterministic_and_unique_per_dimension() {
        let first = bench_run_id(7, 16, 1, 0, 3);
        assert_eq!(first, bench_run_id(7, 16, 1, 0, 3));
        assert_ne!(first, bench_run_id(8, 16, 1, 0, 3));
        assert_ne!(first, bench_run_id(7, 32, 1, 0, 3));
        assert_ne!(first, bench_run_id(7, 16, 2, 0, 3));
        assert_ne!(first, bench_run_id(7, 16, 1, 1, 3));
        assert_ne!(first, bench_run_id(7, 16, 1, 0, 4));
        assert!(!first.is_nil());
    }

    #[test]
    fn benchmark_definition_is_valid_stable_and_kind_checked() {
        let spec = bench_spec();
        let first = parse_definition(&spec, DEFINITION_KIND).unwrap();
        let second = parse_definition(&spec, DEFINITION_KIND).unwrap();
        assert_eq!(first.checksum, second.checksum);
        assert!(parse_definition(&spec, "journey").is_err());
    }
}
