#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! Opt-in INT-001 benchmark for the unified side-effect ledger on disposable
//! PostgreSQL 18 databases.
//!
//! Measures provider-scoped `claim_due_for_provider` batch latency and
//! end-to-end `tick` attempt latency/throughput with an in-process fake adapter
//! (no network latency). Emits JSON Lines records (meta, setup, fixture, claim,
//! attempt_tick, run_summary, final); see `docs/engineering/evidence/INT-001.md`
//! and the archived run under `benchmarks/results/INT-001/`.

use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;
use std::process::Command;
use std::str::FromStr;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use open_engage_engine::integration::{
    claim_due_for_provider, create_intent_for_adapter, tick, AdapterError, DeploymentContext,
    IdempotencyKey, IntentDraft, LedgerConfig, OutcomeClass, ProviderReceipt, SideEffectAdapter,
    SideEffectAttempt, SideEffectIntent, SideEffectKind, MAX_BATCH_SIZE,
};
use open_engage_testkit::TestDb;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use uuid::Uuid;

type BenchResult<T> = Result<T, Box<dyn std::error::Error>>;

const DEFAULT_RUNS: usize = 5;
const DEFAULT_ATTEMPT_INTENTS: usize = 500;
const DEFAULT_ATTEMPT_BATCH: usize = 25;
const DEFAULT_CLAIM_BATCHES: usize = 5;
const DEFAULT_CLAIM_BATCH: usize = 100;
const DEFAULT_SEED: u64 = 9001;
const DEFAULT_SCOPE: &str = "int-001-benchmark";
const DEFAULT_PROVIDER: &str = "bench_provider";
const LEASE_TTL: Duration = Duration::from_secs(60);
const PAYLOAD_BODY_CHARS: usize = 432;

struct BenchConfig {
    runs: usize,
    attempt_intents: usize,
    attempt_batch: usize,
    claim_batches: usize,
    claim_batch: usize,
    seed: u64,
    scope: String,
    provider: String,
}

impl BenchConfig {
    fn from_env() -> BenchResult<Self> {
        let config = Self {
            runs: env_value("OPENENGAGE_LEDGER_BENCH_RUNS", DEFAULT_RUNS)?,
            attempt_intents: env_value(
                "OPENENGAGE_LEDGER_BENCH_ATTEMPT_INTENTS",
                DEFAULT_ATTEMPT_INTENTS,
            )?,
            attempt_batch: env_value(
                "OPENENGAGE_LEDGER_BENCH_ATTEMPT_BATCH",
                DEFAULT_ATTEMPT_BATCH,
            )?,
            claim_batches: env_value(
                "OPENENGAGE_LEDGER_BENCH_CLAIM_BATCHES",
                DEFAULT_CLAIM_BATCHES,
            )?,
            claim_batch: env_value("OPENENGAGE_LEDGER_BENCH_CLAIM_BATCH", DEFAULT_CLAIM_BATCH)?,
            seed: env_value("OPENENGAGE_LEDGER_BENCH_SEED", DEFAULT_SEED)?,
            scope: env_string("OPENENGAGE_LEDGER_BENCH_SCOPE", DEFAULT_SCOPE),
            provider: env_string("OPENENGAGE_LEDGER_BENCH_PROVIDER", DEFAULT_PROVIDER),
        };
        validate_config(&config)?;
        Ok(config)
    }

    fn claim_total(&self) -> BenchResult<usize> {
        self.claim_batches
            .checked_mul(self.claim_batch)
            .ok_or_else(|| "claim batch total overflow".into())
    }
}

fn validate_config(config: &BenchConfig) -> BenchResult<()> {
    if config.runs == 0 {
        return Err("OPENENGAGE_LEDGER_BENCH_RUNS must be >= 1".into());
    }
    if config.attempt_intents == 0 {
        return Err("OPENENGAGE_LEDGER_BENCH_ATTEMPT_INTENTS must be >= 1".into());
    }
    if config.attempt_batch == 0 || config.attempt_batch > MAX_BATCH_SIZE {
        return Err(
            format!("OPENENGAGE_LEDGER_BENCH_ATTEMPT_BATCH must be 1..={MAX_BATCH_SIZE}").into(),
        );
    }
    if config.claim_batches == 0 {
        return Err("OPENENGAGE_LEDGER_BENCH_CLAIM_BATCHES must be >= 1".into());
    }
    if config.claim_batch == 0 || config.claim_batch > MAX_BATCH_SIZE {
        return Err(
            format!("OPENENGAGE_LEDGER_BENCH_CLAIM_BATCH must be 1..={MAX_BATCH_SIZE}").into(),
        );
    }
    if config.scope.trim().is_empty() || config.scope.chars().count() > 80 {
        return Err("OPENENGAGE_LEDGER_BENCH_SCOPE must be 1..=80 nonblank characters".into());
    }
    if config.provider.trim().is_empty() || config.provider.chars().count() > 100 {
        return Err("OPENENGAGE_LEDGER_BENCH_PROVIDER must be 1..=100 nonblank characters".into());
    }
    Ok(())
}

fn env_string(name: &str, default: &str) -> String {
    match std::env::var(name) {
        Ok(value) if !value.trim().is_empty() => value.trim().to_string(),
        _ => default.to_string(),
    }
}

fn env_value<T>(name: &str, default: T) -> BenchResult<T>
where
    T: FromStr,
    T::Err: std::fmt::Display,
{
    match std::env::var(name) {
        Ok(value) if !value.trim().is_empty() => value
            .trim()
            .parse::<T>()
            .map_err(|error| format!("{name} is invalid: {error}").into()),
        _ => Ok(default),
    }
}

struct BenchAdapter {
    provider: String,
    calls: Mutex<Vec<AdapterCall>>,
}

#[derive(Debug, Clone)]
struct AdapterCall {
    side_effect_id: Uuid,
    attempt_id: Uuid,
    attempt_no: i32,
    idempotency_key: String,
}

impl BenchAdapter {
    fn new(provider: &str) -> Self {
        Self {
            provider: provider.to_string(),
            calls: Mutex::new(Vec::new()),
        }
    }

    fn calls(&self) -> Vec<AdapterCall> {
        self.calls.lock().unwrap().clone()
    }
}

impl SideEffectAdapter for BenchAdapter {
    fn provider_key(&self) -> &str {
        &self.provider
    }

    fn idempotency_capable(&self) -> bool {
        true
    }

    fn build_idempotency_key(&self, intent: &SideEffectIntent) -> IdempotencyKey {
        IdempotencyKey::derive(self.provider_key(), &intent.dedupe_key)
    }

    fn execute<'a>(
        &'a self,
        attempt: &'a SideEffectAttempt,
    ) -> Pin<Box<dyn Future<Output = Result<ProviderReceipt, AdapterError>> + Send + 'a>> {
        let receipt_id = format!("{}-{}", self.provider, attempt.attempt_id);
        self.calls.lock().unwrap().push(AdapterCall {
            side_effect_id: attempt.side_effect_id,
            attempt_id: attempt.attempt_id,
            attempt_no: attempt.attempt_no,
            idempotency_key: attempt.idempotency_key.0.clone(),
        });
        Box::pin(async move {
            Ok(ProviderReceipt {
                provider_receipt_id: Some(receipt_id),
                outcome: OutcomeClass::Accepted,
                http_status: Some(202),
                response_excerpt: Some("accepted".to_string()),
                receipt_payload: Some(json!({"status": "accepted"})),
            })
        })
    }
}

fn payload(seed: u64, run: usize, phase: &str, index: usize) -> Value {
    let unit = format!(
        "int-001 ledger benchmark fixture seed={seed} run={run} phase={phase} idx={index} "
    );
    let mut body = String::with_capacity(PAYLOAD_BODY_CHARS + unit.len());
    while body.len() < PAYLOAD_BODY_CHARS {
        body.push_str(&unit);
    }
    body.truncate(PAYLOAD_BODY_CHARS);
    json!({
        "bench": "int-001",
        "seed": seed,
        "phase": phase,
        "idx": index,
        "fixture_text": body,
    })
}

fn fixture_entry(config: &BenchConfig, run: usize, phase: &str, index: usize) -> (String, Value) {
    let dedupe_key = format!("{}-r{run}-{phase}-{index}", config.scope);
    let payload = payload(config.seed, run, phase, index);
    (dedupe_key, payload)
}

fn fixture_sha256(config: &BenchConfig, run: usize) -> BenchResult<String> {
    let mut hasher = Sha256::new();
    for (phase, count) in [
        ("claim", config.claim_total()?),
        ("attempt", config.attempt_intents),
    ] {
        for index in 0..count {
            let (dedupe_key, payload) = fixture_entry(config, run, phase, index);
            let canonical = serde_json::to_string(&payload)?;
            hasher.update(format!("{run}|{phase}|{index}|{dedupe_key}|{canonical}\n").as_bytes());
        }
    }
    Ok(hex::encode(hasher.finalize()))
}

fn git_output(args: &[&str]) -> String {
    Command::new("git")
        .args(args)
        .output()
        .ok()
        .and_then(|output| {
            if output.status.success() {
                Some(String::from_utf8_lossy(&output.stdout).trim().to_string())
            } else {
                None
            }
        })
        .unwrap_or_else(|| "unknown".to_string())
}

fn emit(value: Value) {
    println!(
        "{}",
        serde_json::to_string(&value).expect("serialize record")
    );
}

fn rate(count: usize, elapsed: Duration) -> f64 {
    let seconds = elapsed.as_secs_f64();
    if seconds > 0.0 {
        count as f64 / seconds
    } else {
        0.0
    }
}

fn millis(elapsed: Duration) -> f64 {
    elapsed.as_secs_f64() * 1000.0
}

fn draft(
    provider: &str,
    dedupe_key: String,
    payload_ref: Value,
    correlation_id: String,
) -> IntentDraft {
    IntentDraft {
        kind: SideEffectKind::ChannelSend,
        provider_key: provider.to_string(),
        connection_id: None,
        channel: Some("email".to_string()),
        subject_ref: None,
        dedupe_key,
        payload_ref,
        due_at: None,
        max_attempts: None,
        correlation_id: Some(correlation_id),
    }
}

async fn seed_intents(
    pool: &PgPool,
    adapter: &BenchAdapter,
    context: &DeploymentContext,
    config: &BenchConfig,
    run: usize,
) -> BenchResult<()> {
    let mut conn = pool.acquire().await?;
    for phase in ["claim", "attempt"] {
        let count = if phase == "claim" {
            config.claim_total()?
        } else {
            config.attempt_intents
        };
        for index in 0..count {
            let (dedupe_key, payload) = fixture_entry(config, run, phase, index);
            let correlation_id = format!("bench-run-{run}-{phase}-{index}");
            create_intent_for_adapter(
                &mut conn,
                adapter,
                context,
                draft(&config.provider, dedupe_key, payload, correlation_id),
            )
            .await?;
        }
    }
    Ok(())
}

async fn verify_claim_phase(
    pool: &PgPool,
    config: &BenchConfig,
    claim_total: usize,
    claimed_ids: &HashSet<Uuid>,
) -> BenchResult<bool> {
    if claimed_ids.len() != claim_total {
        return Err(format!(
            "claimed ids not distinct: {} != {claim_total}",
            claimed_ids.len()
        )
        .into());
    }
    let (claimed, pending): (i64, i64) = sqlx::query_as(
        "SELECT \
           count(*) FILTER (WHERE status = 'claimed' AND fencing_token = 1 \
             AND attempts = 1 AND lease_id IS NOT NULL AND lease_until IS NOT NULL), \
           count(*) FILTER (WHERE status = 'pending') \
         FROM integration.side_effects WHERE provider_key = $1",
    )
    .bind(&config.provider)
    .fetch_one(pool)
    .await?;
    if claimed as usize != claim_total || pending as usize != config.attempt_intents {
        return Err(
            format!("claim phase invariant failed: claimed={claimed} pending={pending}").into(),
        );
    }
    Ok(true)
}

async fn verify_attempt_phase(
    pool: &PgPool,
    adapter: &BenchAdapter,
    config: &BenchConfig,
) -> BenchResult<bool> {
    let calls = adapter.calls();
    let call_ids: HashSet<Uuid> = calls.iter().map(|call| call.side_effect_id).collect();
    let attempt_ids: HashSet<Uuid> = calls.iter().map(|call| call.attempt_id).collect();
    let keys: HashSet<&str> = calls
        .iter()
        .map(|call| call.idempotency_key.as_str())
        .collect();
    if calls.len() != config.attempt_intents
        || call_ids.len() != config.attempt_intents
        || attempt_ids.len() != config.attempt_intents
        || keys.len() != config.attempt_intents
        || calls.iter().any(|call| call.attempt_no != 1)
    {
        return Err(format!(
            "adapter calls invariant failed: calls={} distinct_ids={} attempt_nos!=1={}",
            calls.len(),
            call_ids.len(),
            calls.iter().any(|call| call.attempt_no != 1)
        )
        .into());
    }
    let (accepted, attempts, receipts): (i64, i64, i64) = sqlx::query_as(
        "SELECT \
           (SELECT count(*) FROM integration.side_effects WHERE provider_key = $1 \
              AND status = 'accepted' AND attempts = 1 AND fencing_token = 1 \
              AND lease_id IS NULL AND lease_until IS NULL), \
           (SELECT count(*) FROM integration.attempts a \
              JOIN integration.side_effects s ON s.side_effect_id = a.side_effect_id \
              WHERE s.provider_key = $1 AND s.status = 'accepted'), \
           (SELECT count(*) FROM integration.receipts WHERE provider_key = $1)",
    )
    .bind(&config.provider)
    .fetch_one(pool)
    .await?;
    if accepted as usize != config.attempt_intents
        || attempts as usize != config.attempt_intents
        || receipts as usize != config.attempt_intents
    {
        return Err(format!(
            "attempt phase invariant failed: accepted={accepted} attempts={attempts} receipts={receipts}"
        )
        .into());
    }
    Ok(true)
}

async fn run_measurements(
    db: &TestDb,
    adapter: &BenchAdapter,
    config: &BenchConfig,
    run: usize,
) -> BenchResult<()> {
    let claim_total = config.claim_total()?;
    let context = DeploymentContext::new("int-001", "benchmark")?;
    let fixture_start = Instant::now();
    seed_intents(&db.pool, adapter, &context, config, run).await?;
    let fixture_ms = millis(fixture_start.elapsed());
    let (pending, min_bytes, max_bytes): (i64, i32, i32) = sqlx::query_as(
        "SELECT count(*), COALESCE(min(octet_length(payload_ref::text)), 0)::int, \
                COALESCE(max(octet_length(payload_ref::text)), 0)::int \
         FROM integration.side_effects WHERE provider_key = $1 AND status = 'pending'",
    )
    .bind(&config.provider)
    .fetch_one(&db.pool)
    .await?;
    let expected_fixture = claim_total + config.attempt_intents;
    if pending as usize != expected_fixture {
        return Err(format!("fixture pending count {pending} != {expected_fixture}").into());
    }
    let hash = fixture_sha256(config, run)?;
    emit(json!({
        "type": "fixture",
        "run": run,
        "seed": config.seed,
        "scope": config.scope,
        "provider": config.provider,
        "claim_intents": claim_total,
        "attempt_intents": config.attempt_intents,
        "payload_json_bytes_min": min_bytes,
        "payload_json_bytes_max": max_bytes,
        "fixture_sha256": hash,
        "seed_latency_ms": fixture_ms,
        "pending_count_verified": pending as usize,
        "ok": true,
    }));

    // Claim-only phase: provider-scoped SKIP LOCKED batch claim.
    let mut claimed_ids = HashSet::new();
    let mut claim_samples = 0usize;
    let claim_wall_start = Instant::now();
    for batch in 0..config.claim_batches {
        let mut conn = db.pool.acquire().await?;
        let started = Instant::now();
        let claimed =
            claim_due_for_provider(&mut conn, &config.provider, config.claim_batch, LEASE_TTL)
                .await?;
        let elapsed = started.elapsed();
        let ok = claimed.len() == config.claim_batch
            && claimed.iter().all(|item| {
                item.intent.status == open_engage_engine::integration::SideEffectStatus::Claimed
                    && item.intent.fencing_token == 1
                    && item.intent.attempts == 1
                    && item.intent.lease_id.is_some()
                    && item.intent.lease_until.is_some()
                    && claimed_ids.insert(item.intent.side_effect_id)
            });
        if !ok {
            return Err(format!(
                "claim batch {batch} returned {} of {} rows or violated invariants",
                claimed.len(),
                config.claim_batch
            )
            .into());
        }
        claim_samples += 1;
        emit(json!({
            "type": "claim",
            "run": run,
            "batch": batch,
            "count": claimed.len(),
            "latency_ms": millis(elapsed),
            "throughput_per_s_calculated": rate(claimed.len(), elapsed),
            "ok": true,
        }));
    }
    let claim_wall = claim_wall_start.elapsed();
    verify_claim_phase(&db.pool, config, claim_total, &claimed_ids).await?;

    // Attempt phase: end-to-end tick (claim + mark_in_flight + fake adapter +
    // fenced result commit) in bounded batches until all pending work drains.
    let ledger_config = LedgerConfig {
        batch_size: config.attempt_batch,
        lease_ttl: LEASE_TTL,
        ..LedgerConfig::default()
    };
    let max_ticks = config.attempt_intents.div_ceil(config.attempt_batch) + 2;
    let mut total_claimed = 0usize;
    let mut total_accepted = 0usize;
    let mut tick_count = 0usize;
    let attempt_wall_start = Instant::now();
    while total_claimed < config.attempt_intents {
        if tick_count >= max_ticks {
            return Err("tick loop exceeded expected batch count".into());
        }
        let started = Instant::now();
        let report = tick(&db.pool, adapter, ledger_config, &context).await?;
        let elapsed = started.elapsed();
        let drained = report.claimed == 0;
        if report.stale > 0
            || report.processed > 0
            || report.retry_scheduled > 0
            || report.failed > 0
            || report.unknown > 0
            || report.needs_review > 0
            || report.reclaimed > 0
            || report.reconciled > 0
            || report.claimed != report.accepted
        {
            return Err(format!(
                "unexpected tick outcome: claimed={} accepted={} processed={} retry={} failed={} unknown={} needs_review={} reclaimed={} reconciled={} stale={}",
                report.claimed,
                report.accepted,
                report.processed,
                report.retry_scheduled,
                report.failed,
                report.unknown,
                report.needs_review,
                report.reclaimed,
                report.reconciled,
                report.stale
            )
            .into());
        }
        if drained {
            break;
        }
        total_claimed += report.claimed as usize;
        total_accepted += report.accepted as usize;
        tick_count += 1;
        emit(json!({
            "type": "attempt_tick",
            "run": run,
            "tick": tick_count,
            "claimed": report.claimed,
            "accepted": report.accepted,
            "processed": report.processed,
            "retry_scheduled": report.retry_scheduled,
            "failed": report.failed,
            "unknown": report.unknown,
            "needs_review": report.needs_review,
            "reclaimed": report.reclaimed,
            "stale": report.stale,
            "latency_ms": millis(elapsed),
            "latency_per_intent_ms_calculated": millis(elapsed) / report.claimed as f64,
            "throughput_per_s_calculated": rate(report.claimed as usize, elapsed),
            "ok": true,
        }));
    }
    let attempt_wall = attempt_wall_start.elapsed();
    if total_claimed != config.attempt_intents
        || total_accepted != config.attempt_intents
        || tick_count == 0
    {
        return Err(format!(
            "attempt drain failed: claimed={total_claimed} accepted={total_accepted} ticks={tick_count}"
        )
        .into());
    }
    verify_attempt_phase(&db.pool, adapter, config).await?;
    emit(json!({
        "type": "run_summary",
        "run": run,
        "claim_total": claim_total,
        "claim_samples": claim_samples,
        "claim_wall_ms": millis(claim_wall),
        "claim_throughput_per_s_calculated": rate(claim_total, claim_wall),
        "attempt_total": config.attempt_intents,
        "attempt_tick_samples": tick_count,
        "attempt_wall_ms": millis(attempt_wall),
        "attempt_throughput_per_s_calculated": rate(config.attempt_intents, attempt_wall),
        "correctness_ok": true,
    }));
    Ok(())
}

async fn run_once(config: &BenchConfig, run: usize, adapter: &BenchAdapter) -> BenchResult<()> {
    let setup_start = Instant::now();
    let db = TestDb::fresh().await?;
    let setup_ms = millis(setup_start.elapsed());
    emit(json!({
        "type": "setup",
        "run": run,
        "migrate_setup_ms": setup_ms,
        "ok": true,
    }));
    let result = run_measurements(&db, adapter, config, run).await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    emit(json!({"type": "teardown", "run": run, "ok": true}));
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> BenchResult<()> {
    let config = BenchConfig::from_env()?;
    let claim_total = config.claim_total()?;
    emit(json!({
        "type": "meta",
        "task": "INT-001",
        "scope": config.scope,
        "seed": config.seed,
        "provider": config.provider,
        "runs": config.runs,
        "attempt_intents": config.attempt_intents,
        "attempt_batch": config.attempt_batch,
        "claim_batches": config.claim_batches,
        "claim_batch": config.claim_batch,
        "claim_intents": claim_total,
        "lease_ttl_secs": LEASE_TTL.as_secs(),
        "adapter": "in_process_fake_immediate_accept_no_network_latency",
        "commit": git_output(&["rev-parse", "HEAD"]),
        "branch": git_output(&["rev-parse", "--abbrev-ref", "HEAD"]),
        "working_tree_status": git_output(&["status", "--porcelain"]),
        "build_profile": if cfg!(debug_assertions) { "debug" } else { "release" },
    }));
    for run in 1..=config.runs {
        let adapter = BenchAdapter::new(&config.provider);
        let result = run_once(&config, run, &adapter).await;
        if let Err(error) = result {
            emit(json!({
                "type": "error",
                "run": run,
                "message": error.to_string(),
            }));
            return Err(error);
        }
    }
    emit(json!({
        "type": "final",
        "complete": true,
        "runs": config.runs,
        "claim_samples_total": config.runs * config.claim_batches,
        "attempt_tick_samples_total": config.runs
            * config.attempt_intents.div_ceil(config.attempt_batch),
    }));
    Ok(())
}
