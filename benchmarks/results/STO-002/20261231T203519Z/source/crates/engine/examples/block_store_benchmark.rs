#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::too_many_arguments
)]

//! Opt-in STO-002 benchmark for large immutable block BYTEA write/read
//! through `PgBlockRepo` on disposable PostgreSQL 18 databases.
//!
//! Emits JSON Lines (meta, setup, fixture, per-operation samples, final) and
//! tracks Rust heap live/peak bytes with a counting global allocator. See
//! `docs/engineering/evidence/STO-002.md` and the archived run under
//! `benchmarks/results/STO-002/` for the recorded evidence.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use chrono::{DateTime, Duration, TimeZone, Utc};
use open_engage_storage::blocks::{
    BlockMeta, BlockRepo, BlockState, ManifestTransition, PgBlockRepo, ReadSnapshot,
    MAX_BLOCK_BYTES,
};
use open_engage_testkit::TestDb;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use uuid::Uuid;

type BenchResult<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const DEFAULT_SIZES_MIB: &str = "1,16,64,128";
const DEFAULT_RUNS: usize = 5;
const DEFAULT_READS_PER_RUN: usize = 3;
const DEFAULT_SEED: u64 = 6002;
const DEFAULT_SCOPE: &str = "sto-002-benchmark";
const PAYLOAD_GENERATOR: &str = "splitmix64_v1";
const MAX_SIZES_MIB: usize = MAX_BLOCK_BYTES / (1024 * 1024);
const BOUNDED_MEMORY_MULTIPLIER: usize = 5;
const BOUNDED_MEMORY_SLACK_BYTES: usize = 64 * 1024 * 1024;

static LIVE_BYTES: AtomicUsize = AtomicUsize::new(0);
static PEAK_BYTES: AtomicUsize = AtomicUsize::new(0);
static PROCESS_PEAK_BYTES: AtomicUsize = AtomicUsize::new(0);

struct TrackingAllocator;

unsafe impl GlobalAlloc for TrackingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            note_alloc(layout.size());
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            note_alloc(layout.size());
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        note_dealloc(layout.size());
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let new_ptr = unsafe { System.realloc(ptr, layout, new_size) };
        if !new_ptr.is_null() {
            if new_size >= layout.size() {
                note_alloc(new_size - layout.size());
            } else {
                note_dealloc(layout.size() - new_size);
            }
        }
        new_ptr
    }
}

#[global_allocator]
static ALLOCATOR: TrackingAllocator = TrackingAllocator;

fn note_alloc(size: usize) {
    if size == 0 {
        return;
    }
    let live = LIVE_BYTES.fetch_add(size, Ordering::Relaxed) + size;
    PEAK_BYTES.fetch_max(live, Ordering::Relaxed);
    PROCESS_PEAK_BYTES.fetch_max(live, Ordering::Relaxed);
}

fn note_dealloc(size: usize) {
    if size == 0 {
        return;
    }
    let _ = LIVE_BYTES.try_update(Ordering::Relaxed, Ordering::Relaxed, |live| {
        Some(live.saturating_sub(size))
    });
}

fn heap_current() -> usize {
    LIVE_BYTES.load(Ordering::Relaxed)
}

fn heap_peak() -> usize {
    PEAK_BYTES.load(Ordering::Relaxed)
}

fn process_heap_peak() -> usize {
    PROCESS_PEAK_BYTES.load(Ordering::Relaxed)
}

fn reset_heap_peak() {
    PEAK_BYTES.store(heap_current(), Ordering::Relaxed);
}

#[derive(Debug, Clone)]
struct Config {
    sizes_bytes: Vec<usize>,
    runs: usize,
    reads_per_run: usize,
    seed: u64,
    scope: String,
}

impl Config {
    fn from_env() -> BenchResult<Self> {
        let raw_sizes = std::env::var("OPENENGAGE_BLOCK_BENCH_SIZES_MIB")
            .unwrap_or_else(|_| DEFAULT_SIZES_MIB.to_string());
        let sizes_mib = parse_sizes_mib(&raw_sizes)?;
        let sizes_bytes = sizes_mib
            .iter()
            .map(|mib| {
                mib.checked_mul(1024 * 1024)
                    .ok_or_else(|| format!("size MiB {mib} overflows bytes"))
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let runs = env_usize("OPENENGAGE_BLOCK_BENCH_RUNS", DEFAULT_RUNS)?;
        require(
            (1..=20).contains(&runs),
            "OPENENGAGE_BLOCK_BENCH_RUNS must be between 1 and 20",
        )?;
        let reads_per_run = env_usize("OPENENGAGE_BLOCK_BENCH_READS", DEFAULT_READS_PER_RUN)?;
        require(
            (1..=20).contains(&reads_per_run),
            "OPENENGAGE_BLOCK_BENCH_READS must be between 1 and 20",
        )?;
        let raw_seed = std::env::var("OPENENGAGE_BLOCK_BENCH_SEED")
            .unwrap_or_else(|_| DEFAULT_SEED.to_string());
        let seed = parse_seed(&raw_seed)?;
        let scope = std::env::var("OPENENGAGE_BLOCK_BENCH_SCOPE")
            .unwrap_or_else(|_| DEFAULT_SCOPE.to_string());
        require(
            !scope.trim().is_empty() && scope.chars().count() <= 255,
            "OPENENGAGE_BLOCK_BENCH_SCOPE must be 1..=255 characters",
        )?;
        Ok(Self {
            sizes_bytes,
            runs,
            reads_per_run,
            seed,
            scope,
        })
    }

    fn sizes_mib(&self) -> Vec<usize> {
        self.sizes_bytes
            .iter()
            .map(|bytes| bytes / (1024 * 1024))
            .collect()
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

fn parse_sizes_mib(raw: &str) -> std::result::Result<Vec<usize>, String> {
    let mut sizes = Vec::new();
    for part in raw.split(',') {
        let trimmed = part.trim();
        if trimmed.is_empty() {
            return Err("size list must not contain empty entries".to_string());
        }
        let mib: usize = trimmed
            .parse()
            .map_err(|error| format!("invalid size '{trimmed}': {error}"))?;
        if !(1..=MAX_SIZES_MIB).contains(&mib) {
            return Err(format!("size {mib} MiB is outside 1..={MAX_SIZES_MIB} MiB"));
        }
        if sizes.contains(&mib) {
            return Err(format!("duplicate size {mib} MiB"));
        }
        sizes.push(mib);
    }
    if sizes.is_empty() {
        return Err("size list must not be empty".to_string());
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
    parsed.map_err(|error| format!("OPENENGAGE_BLOCK_BENCH_SEED: {error}"))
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

fn generate_payload(size: usize, seed: u64) -> Vec<u8> {
    let mut out = vec![0u8; size];
    let mut offset = 0usize;
    let mut state = seed;
    while offset < size {
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^= z >> 31;
        let bytes = z.to_le_bytes();
        let take = (size - offset).min(bytes.len());
        out[offset..offset + take].copy_from_slice(&bytes[..take]);
        offset += take;
    }
    out
}

fn bench_block_id(seed: u64, size_bytes: usize, run: usize) -> Uuid {
    let value = (u128::from(seed) << 64)
        ^ (u128::from(run as u64) << 32)
        ^ u128::from(size_bytes as u64)
        ^ 0x5354_4f30_3032_0000u128;
    Uuid::from_u128(value)
}

fn bench_schema_fingerprint() -> [u8; 32] {
    Sha256::digest(b"sto-002-benchmark-schema-v1").into()
}

fn window() -> (DateTime<Utc>, DateTime<Utc>) {
    let start = Utc
        .timestamp_opt(1_800_000_000, 0)
        .single()
        .expect("valid timestamp");
    (start, start + Duration::hours(1))
}

fn bench_meta(
    block_id: Uuid,
    size_bytes: usize,
    seed: u64,
    checksum: [u8; 32],
    window_start: DateTime<Utc>,
    window_end: DateTime<Utc>,
) -> BlockMeta {
    BlockMeta {
        block_id,
        format_version: 1,
        writer_version: "sto-002-bench/0.1.0".to_string(),
        schema_fingerprint: bench_schema_fingerprint(),
        promoted_version: 0,
        level: 0,
        window_start,
        window_end,
        row_count: 1,
        uncompressed_bytes: size_bytes as i64,
        compressed_bytes: size_bytes as i64,
        codec: "synthetic-benchmark".to_string(),
        checksum_sha256: checksum,
        stats: json!({
            "benchmark": "sto-002",
            "payload_pattern": PAYLOAD_GENERATOR,
            "seed": seed,
        }),
        generation: 1,
    }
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
                        'seq_page_cost', 'effective_cache_size', 'server_version', \
                        'toast_tuple_target', 'default_toast_compression') \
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
        "sizes_mib": config.sizes_mib(),
        "runs": config.runs,
        "reads_per_run": config.reads_per_run,
        "seed": config.seed,
        "scope": config.scope,
        "payload_generator": PAYLOAD_GENERATOR,
        "block_cap_bytes": MAX_BLOCK_BYTES,
        "bounded_memory_multiplier": BOUNDED_MEMORY_MULTIPLIER,
        "bounded_memory_slack_bytes": BOUNDED_MEMORY_SLACK_BYTES,
        "runtime": "tokio current_thread",
        "memory_tracking": "global allocator live/peak heap bytes (excludes server, stacks, allocator overhead)",
    }))?;
    Ok(())
}

async fn run_phase(config: &Config, size_bytes: usize, run: usize) -> BenchResult<()> {
    let setup_started = Instant::now();
    let db = TestDb::fresh().await?;
    let migrate_setup_ms = setup_started.elapsed().as_secs_f64() * 1000.0;
    let result = async {
        emit(json!({
            "kind": "setup",
            "run": run,
            "size_bytes": size_bytes,
            "migrate_setup_ms": migrate_setup_ms,
        }))?;
        let (window_start, window_end) = window();
        let heap_before_payload = heap_current();
        let payload = generate_payload(size_bytes, config.seed);
        let heap_after_payload = heap_current();
        let checksum: [u8; 32] = Sha256::digest(&payload).into();
        let block_id = bench_block_id(config.seed, size_bytes, run);
        let meta = bench_meta(
            block_id,
            size_bytes,
            config.seed,
            checksum,
            window_start,
            window_end,
        );
        let repo = PgBlockRepo::new(db.pool.clone());
        emit(json!({
            "kind": "fixture",
            "run": run,
            "size_bytes": size_bytes,
            "seed": config.seed,
            "generator": PAYLOAD_GENERATOR,
            "payload_sha256": hex::encode(checksum),
            "block_id": block_id.to_string(),
            "heap_before_payload_bytes": heap_before_payload,
            "heap_after_payload_bytes": heap_after_payload,
        }))?;

        let heap_baseline = heap_current();
        reset_heap_peak();
        let write_started = Instant::now();
        let mut tx = db.pool.begin().await?;
        let stage_started = Instant::now();
        repo.stage_block(&mut tx, &meta, &payload).await?;
        let stage_ms = stage_started.elapsed().as_secs_f64() * 1000.0;
        let manifest_started = Instant::now();
        let epoch = repo
            .commit_generation(
                &mut tx,
                ManifestTransition::new(
                    &config.scope,
                    window_start,
                    window_end,
                    vec![block_id],
                    window_end,
                ),
            )
            .await?;
        let manifest_ms = manifest_started.elapsed().as_secs_f64() * 1000.0;
        let commit_started = Instant::now();
        tx.commit().await?;
        let commit_ms = commit_started.elapsed().as_secs_f64() * 1000.0;
        let write_ms = write_started.elapsed().as_secs_f64() * 1000.0;
        let write_peak = heap_peak();
        let write_delta = write_peak.saturating_sub(heap_baseline);
        let memory_bound = size_bytes
            .saturating_mul(BOUNDED_MEMORY_MULTIPLIER)
            .saturating_add(BOUNDED_MEMORY_SLACK_BYTES);
        require(
            write_delta <= memory_bound,
            format!(
                "write heap growth {write_delta} exceeded bounded limit {memory_bound} for {size_bytes} bytes"
            ),
        )?;
        require(
            epoch.epoch == 1 && epoch.visible_blocks == vec![block_id],
            "manifest epoch mismatch after write",
        )?;
        let visible = repo.visible_blocks(&ReadSnapshot::latest(&config.scope)).await?;
        require(
            visible.len() == 1
                && visible[0].block_id == block_id
                && visible[0].checksum_sha256 == checksum
                && visible[0].compressed_bytes == size_bytes as i64,
            "visible block metadata mismatch after write",
        )?;
        emit(json!({
            "kind": "sample",
            "operation": "write",
            "run": run,
            "size_bytes": size_bytes,
            "bytes": size_bytes,
            "total_ms": write_ms,
            "stage_ms": stage_ms,
            "manifest_ms": manifest_ms,
            "commit_ms": commit_ms,
            "manifest_epoch": epoch.epoch,
            "heap_baseline_bytes": heap_baseline,
            "heap_peak_bytes": write_peak,
            "heap_peak_delta_bytes": write_delta,
            "within_bounded_memory": true,
            "ok": true,
        }))?;

        for sample in 0..config.reads_per_run {
            let read_baseline = heap_current();
            reset_heap_peak();
            let read_started = Instant::now();
            let record = repo.load_block(block_id).await?;
            let read_ms = read_started.elapsed().as_secs_f64() * 1000.0;
            let read_peak = heap_peak();
            let read_delta = read_peak.saturating_sub(read_baseline);
            require(
                record.state == BlockState::Ready,
                "loaded block is not ready",
            )?;
            require(
                record.data.len() == payload.len() && record.data == payload,
                "loaded block bytes mismatch",
            )?;
            require(
                record.meta.checksum_sha256 == checksum
                    && record.meta.compressed_bytes == size_bytes as i64,
                "loaded block metadata mismatch",
            )?;
            let loaded_bytes = record.data.len();
            drop(record);
            let heap_live_after_drop = heap_current();
            require(
                read_delta <= memory_bound,
                format!(
                    "read heap growth {read_delta} exceeded bounded limit {memory_bound} for {size_bytes} bytes"
                ),
            )?;
            emit(json!({
                "kind": "sample",
                "operation": "read",
                "run": run,
                "size_bytes": size_bytes,
                "sample": sample,
                "bytes": loaded_bytes,
                "total_ms": read_ms,
                "heap_baseline_bytes": read_baseline,
                "heap_peak_bytes": read_peak,
                "heap_peak_delta_bytes": read_delta,
                "heap_live_after_drop_bytes": heap_live_after_drop,
                "within_bounded_memory": true,
                "checksum_verified": true,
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
    let meta_started = Instant::now();
    let db = TestDb::fresh().await?;
    let migrate_setup_ms = meta_started.elapsed().as_secs_f64() * 1000.0;
    let meta_result = async {
        emit(json!({
            "kind": "setup",
            "run": 0,
            "size_bytes": 0,
            "migrate_setup_ms": migrate_setup_ms,
        }))?;
        emit_meta(&db.pool, &config).await
    }
    .await;
    finish(db, meta_result).await?;
    for size_bytes in &config.sizes_bytes {
        for run in 1..=config.runs {
            eprintln!(
                "block_store_benchmark size={}MiB run={}/{}",
                size_bytes / (1024 * 1024),
                run,
                config.runs
            );
            run_phase(&config, *size_bytes, run).await?;
        }
    }
    emit(json!({
        "kind": "final",
        "complete": true,
        "sizes_mib": config.sizes_mib(),
        "runs": config.runs,
        "reads_per_run": config.reads_per_run,
        "process_heap_peak_bytes": process_heap_peak(),
        "heap_live_bytes": heap_current(),
    }))?;
    eprintln!("block_store_benchmark complete");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn payload_generation_is_deterministic_and_exact_length() {
        let first = generate_payload(1000, 42);
        let second = generate_payload(1000, 42);
        assert_eq!(first, second);
        assert_eq!(first.len(), 1000);
        assert_ne!(first, generate_payload(1000, 43));
        assert_eq!(generate_payload(0, 42).len(), 0);
    }

    #[test]
    fn parse_sizes_mib_sorts_and_rejects_invalid_values() {
        assert_eq!(parse_sizes_mib("64, 1, 16").unwrap(), vec![1, 16, 64]);
        assert_eq!(parse_sizes_mib("256").unwrap(), vec![256]);
        assert!(parse_sizes_mib("").is_err());
        assert!(parse_sizes_mib("0").is_err());
        assert!(parse_sizes_mib("257").is_err());
        assert!(parse_sizes_mib("1,1").is_err());
        assert!(parse_sizes_mib("1,,2").is_err());
        assert!(parse_sizes_mib("abc").is_err());
    }

    #[test]
    fn parse_seed_accepts_decimal_and_hex() {
        assert_eq!(parse_seed("6002").unwrap(), 6002);
        assert_eq!(parse_seed("0x10").unwrap(), 16);
        assert!(parse_seed("not-a-seed").is_err());
    }

    #[test]
    fn benchmark_ids_are_deterministic_and_non_nil() {
        let id = bench_block_id(DEFAULT_SEED, 1024 * 1024, 1);
        assert_eq!(id, bench_block_id(DEFAULT_SEED, 1024 * 1024, 1));
        assert!(!id.is_nil());
        assert_ne!(id, bench_block_id(DEFAULT_SEED, 1024 * 1024, 2));
    }
}
