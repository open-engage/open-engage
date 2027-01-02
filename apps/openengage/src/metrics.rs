//! Prometheus text-format metrics for `GET /metrics` (01 §12.3, 03 §7.6).
//!
//! Sources: in-process counters/histograms (ingest request/event counters
//! and ack latency, profile-read latency; they reset on restart like any
//! Prometheus process metric) and DB-derived gauges/counters queried at
//! scrape time (queues, dirty backlog, partitions, ledger/import outcomes).
//! Aggregate only — no PII, no secrets, no tenant labels.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

use sqlx::PgPool;
use tokio::sync::{Mutex as AsyncMutex, RwLock as AsyncRwLock};
use tracing::Instrument;

use open_engage_storage::compaction::{CompactionConfig, effective_reserve_bytes, headroom};
use open_engage_storage::lifecycle::{self, PauseSnapshot, SchedulerMetricsSnapshot};
use open_engage_storage::metrics as db;
use open_engage_storage::query::{QueryMetricsSnapshot, QueryRole, query_metrics_snapshot};
use open_engage_storage::resources::{DurationHistogramSnapshot, RESOURCE_HISTOGRAM_BUCKETS};
use open_engage_storage::retention::{DataClass, blocked_reasons, metrics_snapshot};
use open_engage_storage::scheduler::SchedulerMetrics;

const VERSION: &str = env!("CARGO_PKG_VERSION");
const DB_SNAPSHOT_TTL: Duration = Duration::from_secs(15);
const DB_SNAPSHOT_REFRESH_TIMEOUT: Duration = Duration::from_secs(5);
const DB_SNAPSHOT_MAX_STALE: Duration = Duration::from_secs(60);

/// Shares a single in-flight DB-backed scrape and reuses its result briefly.
/// Stale responses carry explicit age and freshness gauges for alerting.
pub(crate) struct MetricsCache {
    state: AsyncRwLock<MetricsCacheState>,
    refreshing: AsyncMutex<()>,
}

#[derive(Default)]
struct MetricsCacheState {
    rendered: Option<(Instant, String)>,
    attempted_at: Option<Instant>,
}

struct CachedSnapshot {
    body: String,
    age: Duration,
}

impl Default for MetricsCache {
    fn default() -> Self {
        Self {
            state: AsyncRwLock::new(MetricsCacheState::default()),
            refreshing: AsyncMutex::new(()),
        }
    }
}

impl MetricsCache {
    async fn fresh(&self) -> Option<CachedSnapshot> {
        self.state
            .read()
            .await
            .rendered
            .as_ref()
            .filter(|(created, _)| created.elapsed() < DB_SNAPSHOT_TTL)
            .map(|(created, body)| CachedSnapshot {
                body: body.clone(),
                age: created.elapsed(),
            })
    }

    async fn stale(&self) -> Option<CachedSnapshot> {
        self.state
            .read()
            .await
            .rendered
            .as_ref()
            .filter(|(created, _)| created.elapsed() <= DB_SNAPSHOT_MAX_STALE)
            .map(|(created, body)| CachedSnapshot {
                body: body.clone(),
                age: created.elapsed(),
            })
    }

    async fn refresh_due(&self) -> bool {
        self.state
            .read()
            .await
            .attempted_at
            .is_none_or(|attempted| attempted.elapsed() >= DB_SNAPSHOT_TTL)
    }

    async fn mark_attempt(&self) {
        self.state.write().await.attempted_at = Some(Instant::now());
    }

    async fn store(&self, body: String) {
        let now = Instant::now();
        let mut state = self.state.write().await;
        state.rendered = Some((now, body));
        state.attempted_at = Some(now);
    }
}

const ACK_BUCKETS: &[f64] = &[0.05, 0.1, 0.15, 0.3, 0.5, 1.0, 2.0];
const COMMIT_BUCKETS: &[f64] = &[0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5];
const READ_BUCKETS: &[f64] = &[0.01, 0.025, 0.05, 0.1, 0.25, 0.5];
const POOL_ACQUIRE_BUCKETS: &[f64] = &[0.005, 0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0];
const GENERIC_BUCKETS: &[f64] = &[0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0];

/// Role labels are bounded to the process workload vocabulary.
const POOL_ROLES: [&str; 4] = ["api", "worker", "analytics", "compaction"];
/// Bounded DB-backed queue names emitted by `storage::metrics::queue_metrics`.
const DB_QUEUES: [&str; 8] = [
    "delivery_jobs",
    "delivery_webhooks",
    "connector_deliveries",
    "durable_outbox",
    "durable_tasks",
    "compaction_jobs",
    "import_jobs",
    "retention_jobs",
];
/// Bounded projection labels for analytics watermark gauges.
const PROJECTIONS: [&str; 4] = [
    "event_volume_hourly",
    "user_daily_features",
    "segment_counts_daily",
    "usage_counters",
];
const ANALYTICS_QUERY_KINDS: [&str; 3] = ["event_volume", "query", "cache"];
const SEARCH_SEGMENT_STATES: [&str; 3] = ["ready", "building", "failed"];
const ERASURE_STATUSES: [&str; 3] = ["pending", "in_progress", "failed"];

/// Canonical `integration.side_effects.status` vocabulary.
const INTEGRATION_STATUSES: [&str; 10] = [
    "pending",
    "claimed",
    "in_flight",
    "accepted",
    "processed",
    "failed",
    "unknown",
    "needs_review",
    "resolved",
    "cancelled",
];

/// Canonical `delivery.jobs.kind` vocabulary (for zero-filled gauges).
const JOB_KINDS: [&str; 11] = [
    "delivery.send",
    "delivery.webhook",
    "journey.advance",
    "segment.reconcile",
    "segment.snapshot",
    "partition.maintenance",
    "retention.purge",
    "erasure.step",
    "export.csv",
    "import.batch",
    "maintenance.cleanup",
];

#[derive(Clone)]
struct Histogram {
    bounds: &'static [f64],
    /// `buckets[i]` = observations <= `bounds[i]` (already cumulative).
    buckets: Vec<u64>,
    sum: f64,
    count: u64,
}

impl Histogram {
    fn new(bounds: &'static [f64]) -> Self {
        Histogram {
            bounds,
            buckets: vec![0; bounds.len()],
            sum: 0.0,
            count: 0,
        }
    }
    fn observe(&mut self, secs: f64) {
        for (i, bound) in self.bounds.iter().enumerate() {
            if secs <= *bound {
                self.buckets[i] += 1;
            }
        }
        self.sum += secs;
        self.count += 1;
    }
}

#[derive(Default)]
struct Registry {
    counters: Mutex<HashMap<(&'static str, String), u64>>,
    histograms: Mutex<HashMap<&'static str, Histogram>>,
    labeled_histograms: Mutex<HashMap<(&'static str, String), Histogram>>,
    compaction_job_durations: Mutex<BTreeMap<(String, String), Histogram>>,
}

static REGISTRY: LazyLock<Registry> = LazyLock::new(Registry::default);

fn escape_label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

/// Render label pairs, sorted by label name for stable output.
fn label_string(pairs: &[(&str, &str)]) -> String {
    if pairs.is_empty() {
        return String::new();
    }
    let mut sorted: Vec<(&str, &str)> = pairs.to_vec();
    sorted.sort_by(|a, b| a.0.cmp(b.0));
    let inner: Vec<String> = sorted
        .iter()
        .map(|(k, v)| format!("{k}=\"{}\"", escape_label(v)))
        .collect();
    format!("{{{}}}", inner.join(","))
}

fn inc(family: &'static str, pairs: &[(&str, &str)]) {
    let key = label_string(pairs);
    let mut guard = match REGISTRY.counters.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    };
    *guard.entry((family, key)).or_insert(0) += 1;
}

fn inc_by(family: &'static str, pairs: &[(&str, &str)], n: u64) {
    if n == 0 {
        return;
    }
    let key = label_string(pairs);
    let mut guard = match REGISTRY.counters.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    };
    *guard.entry((family, key)).or_insert(0) += n;
}

fn observe(family: &'static str, bounds: &'static [f64], secs: f64) {
    let mut guard = match REGISTRY.histograms.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    };
    guard
        .entry(family)
        .or_insert_with(|| Histogram::new(bounds))
        .observe(secs);
}

pub fn record_ingest_request(endpoint: &str, status: u16) {
    let status = status.to_string();
    inc(
        "openengage_ingest_requests_total",
        &[("endpoint", endpoint), ("status", &status)],
    );
}

pub fn record_ingest_events(endpoint: &str, result: &str, n: u64) {
    inc_by(
        "openengage_ingest_events_total",
        &[("endpoint", endpoint), ("result", result)],
        n,
    );
}

pub fn observe_ingest_ack(duration: Duration) {
    observe(
        "openengage_ingest_ack_duration_seconds",
        ACK_BUCKETS,
        duration.as_secs_f64(),
    );
}

pub fn record_ingest_chunk(fast_path: bool, fallback_reason: Option<&str>, commit: Duration) {
    let path = if fast_path { "fast" } else { "ordinary" };
    inc("openengage_ingest_chunks_total", &[("path", path)]);
    if let Some(reason) = fallback_reason {
        inc(
            "openengage_ingest_fast_path_fallbacks_total",
            &[("reason", reason)],
        );
    }
    observe(
        "openengage_ingest_commit_duration_seconds",
        COMMIT_BUCKETS,
        commit.as_secs_f64(),
    );
}

pub fn record_ingest_outbox_rows(n: u64) {
    inc_by("openengage_ingest_outbox_rows_total", &[], n);
}

pub fn record_ingest_bytes(n: u64) {
    inc_by("openengage_ingest_bytes_total", &[], n);
}

pub fn record_admission_rejected(reason: &str) {
    inc(
        "openengage_ingest_admission_rejected_total",
        &[("reason", reason)],
    );
}

pub fn observe_profile_read(duration: Duration) {
    observe(
        "openengage_profile_read_duration_seconds",
        READ_BUCKETS,
        duration.as_secs_f64(),
    );
}

pub fn observe_compaction_job_duration(kind: &str, phase: &str, duration: Duration) {
    let mut guard = match REGISTRY.compaction_job_durations.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    };
    guard
        .entry((kind.to_string(), phase.to_string()))
        .or_insert_with(|| Histogram::new(GENERIC_BUCKETS))
        .observe(duration.as_secs_f64());
}

fn observe_labeled(
    family: &'static str,
    bounds: &'static [f64],
    pairs: &[(&str, &str)],
    secs: f64,
) {
    let key = label_string(pairs);
    let mut guard = match REGISTRY.labeled_histograms.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    };
    guard
        .entry((family, key))
        .or_insert_with(|| Histogram::new(bounds))
        .observe(secs);
}

/// Bounded rejection reason for `openengage_ingest_rejected_total{reason}`.
pub fn rejection_reason(code: &str) -> &'static str {
    match code {
        "schema_violation" => "schema_violation",
        "payload_too_large" => "payload_too_large",
        "rate_limited" => "rate_limited",
        "invalid_payload" => "invalid_payload",
        "missing_identity" => "missing_identity",
        "identity_quarantined" => "identity_quarantined",
        "duplicate_event" => "duplicate_event",
        _ => "other",
    }
}

pub fn record_ingest_duplicates(reason: &str, n: u64) {
    inc_by(
        "openengage_ingest_duplicates_total",
        &[("reason", reason)],
        n,
    );
}

pub fn record_ingest_rejected(reason: &str, n: u64) {
    inc_by("openengage_ingest_rejected_total", &[("reason", reason)], n);
}

pub fn observe_db_commit_latency(role: &str, duration: Duration) {
    observe_labeled(
        "openengage_db_commit_latency_seconds",
        COMMIT_BUCKETS,
        &[("role", role)],
        duration.as_secs_f64(),
    );
}

pub fn record_erasure_step(step: &str, duration: Duration) {
    let secs = duration.as_secs_f64();
    observe_labeled(
        "openengage_erasure_step_duration_seconds",
        GENERIC_BUCKETS,
        &[("step", step)],
        secs,
    );
    if step == "destroy_dek" {
        observe(
            "openengage_erasure_key_destroy_seconds",
            GENERIC_BUCKETS,
            secs,
        );
    }
}

pub fn observe_analytics_query(kind: &str, duration: Duration) {
    observe_labeled(
        "openengage_analytics_query_duration_seconds",
        GENERIC_BUCKETS,
        &[("kind", kind)],
        duration.as_secs_f64(),
    );
}

pub fn record_analytics_query_failed(reason: &str) {
    inc(
        "openengage_analytics_queries_failed_total",
        &[("reason", reason)],
    );
}

pub fn record_admission_deferred(work_class: &str, reason: &str) {
    inc(
        "openengage_admission_deferred_total",
        &[("reason", reason), ("work_class", work_class)],
    );
}

pub fn record_query_cancellation(role: &str, reason: &str) {
    inc(
        "openengage_query_cancellations_total",
        &[("reason", reason), ("role", role)],
    );
}

pub fn record_failure(failure_id: &str, component: &str) {
    inc(
        "openengage_failures_total",
        &[("component", component), ("failure_id", failure_id)],
    );
}

pub fn record_http_error(route_class: &str, status: u16) {
    let status = status.to_string();
    inc(
        "openengage_http_errors_total",
        &[("route_class", route_class), ("status", &status)],
    );
}

pub fn record_problem_response(code: &str) {
    inc(
        "openengage_problem_responses_total",
        &[("code", crate::observability::problem_code_label(code))],
    );
}

pub fn record_auth_throttled(kind: &str) {
    inc("openengage_auth_throttled_total", &[("kind", kind)]);
}

pub fn record_auth_failure(reason: &str) {
    inc("openengage_auth_failures_total", &[("reason", reason)]);
}

pub fn record_audit_verification_failure() {
    inc("openengage_audit_verification_failures_total", &[]);
}

// ---------------------------------------------------------------------------
// Rendering
// ---------------------------------------------------------------------------

fn header(out: &mut String, name: &str, help: &str, kind: &str) {
    out.push_str(&format!("# HELP {name} {help}\n# TYPE {name} {kind}\n"));
}

fn fmt_num(v: f64) -> String {
    if !v.is_finite() {
        return "0".to_string();
    }
    if v.fract() == 0.0 && v.abs() < 1e15 {
        format!("{}", v as i64)
    } else {
        format!("{v}")
    }
}

fn sample(out: &mut String, name: &str, labels: &[(&str, &str)], value: f64) {
    out.push_str(name);
    out.push_str(&label_string(labels));
    out.push(' ');
    out.push_str(&fmt_num(value));
    out.push('\n');
}

fn write_gauge(out: &mut String, name: &str, help: &str, value: f64) {
    header(out, name, help, "gauge");
    sample(out, name, &[], value);
}

fn write_histogram(out: &mut String, name: &str, help: &str, hist: &Histogram) {
    header(out, name, help, "histogram");
    for (i, bound) in hist.bounds.iter().enumerate() {
        out.push_str(&format!(
            "{name}_bucket{{le=\"{bound}\"}} {}\n",
            hist.buckets[i]
        ));
    }
    out.push_str(&format!("{name}_bucket{{le=\"+Inf\"}} {}\n", hist.count));
    out.push_str(&format!("{name}_sum {}\n", hist.sum));
    out.push_str(&format!("{name}_count {}\n", hist.count));
}

fn empty_histogram(out: &mut String, name: &str, help: &str) {
    write_histogram(out, name, help, &Histogram::new(GENERIC_BUCKETS));
}

fn write_registered_histogram(
    out: &mut String,
    registry: &HashMap<&'static str, Histogram>,
    name: &'static str,
    help: &str,
    bounds: &'static [f64],
) {
    match registry.get(name) {
        Some(h) => write_histogram(out, name, help, h),
        None => write_histogram(out, name, help, &Histogram::new(bounds)),
    }
}

fn write_registered_counters(
    out: &mut String,
    counters: &HashMap<(&'static str, String), u64>,
    family: &'static str,
    help: &str,
) {
    header(out, family, help, "counter");
    let mut rows: Vec<(&str, u64)> = counters
        .iter()
        .filter(|((f, _), _)| *f == family)
        .map(|((_, labels), value)| (labels.as_str(), *value))
        .collect();
    rows.sort_by(|a, b| a.0.cmp(b.0));
    for (labels, value) in rows {
        out.push_str(&format!("{family}{labels} {value}\n"));
    }
}

type LabeledHists = HashMap<(&'static str, String), Histogram>;

fn with_le(labels: &str, le: &str) -> String {
    if labels.is_empty() {
        format!("{{le=\"{le}\"}}")
    } else {
        format!("{},le=\"{le}\"}}", &labels[..labels.len() - 1])
    }
}

fn write_labeled_histogram_series(out: &mut String, name: &str, labels: &str, hist: &Histogram) {
    for (i, bound) in hist.bounds.iter().enumerate() {
        let bound = bound.to_string();
        out.push_str(&format!(
            "{name}_bucket{} {}\n",
            with_le(labels, &bound),
            hist.buckets[i]
        ));
    }
    out.push_str(&format!(
        "{name}_bucket{} {}\n",
        with_le(labels, "+Inf"),
        hist.count
    ));
    out.push_str(&format!("{name}_sum{labels} {}\n", hist.sum));
    out.push_str(&format!("{name}_count{labels} {}\n", hist.count));
}

fn write_labeled_histogram(
    out: &mut String,
    registry: &LabeledHists,
    name: &'static str,
    help: &str,
    bounds: &'static [f64],
    zero_fill: &[Vec<(&str, &str)>],
) {
    header(out, name, help, "histogram");
    let mut rows: Vec<(&str, &Histogram)> = registry
        .iter()
        .filter(|((family, _), _)| *family == name)
        .map(|((_, labels), hist)| (labels.as_str(), hist))
        .collect();
    rows.sort_by(|a, b| a.0.cmp(b.0));
    let mut seen: HashSet<String> = HashSet::with_capacity(rows.len() + zero_fill.len());
    for (labels, hist) in rows {
        seen.insert(labels.to_string());
        write_labeled_histogram_series(out, name, labels, hist);
    }
    for pairs in zero_fill {
        let key = label_string(pairs);
        if seen.insert(key.clone()) {
            write_labeled_histogram_series(out, name, &key, &Histogram::new(bounds));
        }
    }
}

fn write_counter_zero_filled(
    out: &mut String,
    counters: &HashMap<(&'static str, String), u64>,
    family: &'static str,
    help: &str,
    zero_fill: &[Vec<(&str, &str)>],
) {
    header(out, family, help, "counter");
    let mut rows: Vec<(&str, u64)> = counters
        .iter()
        .filter(|((f, _), _)| *f == family)
        .map(|((_, labels), value)| (labels.as_str(), *value))
        .collect();
    rows.sort_by(|a, b| a.0.cmp(b.0));
    let mut seen: HashSet<String> = rows.iter().map(|(l, _)| (*l).to_string()).collect();
    for (labels, value) in rows {
        out.push_str(&format!("{family}{labels} {value}\n"));
    }
    for pairs in zero_fill {
        let key = label_string(pairs);
        if seen.insert(key.clone()) {
            out.push_str(&format!("{family}{key} 0\n"));
        }
    }
}

fn zero_single(
    label: &'static str,
    values: &[&'static str],
) -> Vec<Vec<(&'static str, &'static str)>> {
    values.iter().map(|value| vec![(label, *value)]).collect()
}

const COMPACTION_DURATION_FAMILY: &str = "openengage_compaction_job_duration_seconds";

fn write_compaction_job_histogram(out: &mut String, kind: &str, phase: &str, hist: &Histogram) {
    for (i, bound) in hist.bounds.iter().enumerate() {
        let bound = bound.to_string();
        sample(
            out,
            "openengage_compaction_job_duration_seconds_bucket",
            &[("kind", kind), ("le", &bound), ("phase", phase)],
            hist.buckets[i] as f64,
        );
    }
    sample(
        out,
        "openengage_compaction_job_duration_seconds_bucket",
        &[("kind", kind), ("le", "+Inf"), ("phase", phase)],
        hist.count as f64,
    );
    sample(
        out,
        "openengage_compaction_job_duration_seconds_sum",
        &[("kind", kind), ("phase", phase)],
        hist.sum,
    );
    sample(
        out,
        "openengage_compaction_job_duration_seconds_count",
        &[("kind", kind), ("phase", phase)],
        hist.count as f64,
    );
}

fn write_compaction_job_durations(
    out: &mut String,
    durations: &BTreeMap<(String, String), Histogram>,
) {
    header(
        out,
        COMPACTION_DURATION_FAMILY,
        "Compaction job phase durations",
        "histogram",
    );
    if durations.is_empty() {
        write_compaction_job_histogram(out, "seal", "total", &Histogram::new(GENERIC_BUCKETS));
        return;
    }
    for ((kind, phase), hist) in durations {
        write_compaction_job_histogram(out, kind, phase, hist);
    }
}

fn empty_histogram_with_phase(out: &mut String, name: &str, help: &str, phases: &[&str]) {
    header(out, name, help, "histogram");
    for phase in phases {
        for bound in GENERIC_BUCKETS {
            out.push_str(&format!(
                "{name}_bucket{{le=\"{bound}\",phase=\"{phase}\"}} 0\n"
            ));
        }
        out.push_str(&format!(
            "{name}_bucket{{le=\"+Inf\",phase=\"{phase}\"}} 0\n"
        ));
        out.push_str(&format!("{name}_sum{{phase=\"{phase}\"}} 0\n"));
        out.push_str(&format!("{name}_count{{phase=\"{phase}\"}} 0\n"));
    }
}

#[derive(Default)]
struct DbSnapshot {
    db_up: bool,
    compaction_metrics_up: bool,
    dirty_pending: i64,
    dirty_oldest_age: f64,
    window_due_pending: i64,
    window_due_scheduled: i64,
    window_due_oldest_age: f64,
    freshness_violations: i64,
    freshness_max_lag: f64,
    reconcile_drift_users: i64,
    stale_versions: i64,
    jobs: Vec<(String, i64, i64)>,
    outbox_lag: f64,
    partitions: Vec<(String, i64)>,
    default_partition_rows: i64,
    dead_tuples: Vec<(String, i64)>,
    webhooks: Vec<(String, i64)>,
    send_ledger: Vec<(String, String, String, i64)>,
    provider_errors: Vec<(String, String, i64)>,
    import_jobs: Vec<(String, String, bool, String, i64)>,
    import_sums: (i64, i64, i64, i64, i64, i64, i64, i64, i64, i64, i64),
    import_errors: Vec<(String, i64)>,
    import_parity: Vec<(String, i64)>,
    integration_side_effects: Vec<(String, i64)>,
    integration_side_effects_by_kind_provider: Vec<(String, String, String, i64)>,
    integration_attempts: Vec<(String, String, i64)>,
    integration_retries: Vec<(String, i64)>,
    integration_unknown_total: Vec<(String, i64)>,
    integration_needs_review: i64,
    integration_dlq_depth: i64,
    integration_dispositions_pending: i64,
    integration_disposition_lag_seconds: f64,
    integration_due_lag_seconds: f64,
    integration_lease_reclaims: i64,
    integration_provider_error_rates: Vec<(String, f64)>,
    integration_unknown_rate: f64,
    integration_dispatch_attempts: Vec<db::ProviderDispatchHistogram>,
    integration_recovery_queue: i64,
    integration_stale_leases: i64,
    integration_receipts: i64,
    integration_open_attempts: i64,
    import_active: i64,
    compaction_jobs: Vec<(String, i64, i64)>,
    compaction_failed: Vec<(String, String, i64)>,
    compaction_unsealed: i64,
    compaction_lag: f64,
    blocks_by_level: Vec<(i16, i64)>,
    compaction_input_bytes: i64,
    compaction_output_bytes: i64,
    compaction_wal_bytes: i64,
    compaction_temp_bytes_peak: i64,
    compaction_read_amp: f64,
    compaction_write_amp: f64,
    compaction_headroom_bytes: u64,
    compaction_usable_bytes: u64,
    compaction_effective_reserve_bytes: u64,
    compaction_deferred: Vec<(String, i64)>,
    compaction_reseal_total: i64,
    compaction_late_rows_uncompacted: i64,
    compaction_tasks: Vec<(String, i64)>,
    compaction_pause: PauseSnapshot,
    compaction_pause_duration_seconds: f64,
    compaction_scheduler_metrics: SchedulerMetricsSnapshot,
    compaction_fairness: Vec<(String, u64)>,
    compaction_max_bytes_per_sec: u64,
    compaction_max_concurrent_jobs: u32,
    compaction_max_blocks_per_task: usize,
    compaction_headroom_reserve_bytes: u64,
    wal_bytes: i64,
    queues: Vec<(String, i64, f64)>,
    projection_lags: Vec<(String, f64)>,
    retention_jobs_pending: Vec<(String, i64)>,
    retention_deleted_rows: Vec<(String, i64)>,
    retention_reclaimed_bytes: Vec<(String, i64)>,
    retention_failed: Vec<(String, String, i64)>,
    retention_lag_seconds: Vec<(String, f64)>,
    retention_dryrun_candidates: Vec<(String, i64)>,
    retention_blocked: Vec<(String, i64)>,
    erasure_open: Vec<(String, i64)>,
    erasure_targets: Vec<(String, i64)>,
    segment_snapshot_age: f64,
}

struct QueryHealth {
    db_up: bool,
    compaction_up: bool,
}

impl QueryHealth {
    async fn query_if_up<T, E, F>(&mut self, name: &'static str, future: F) -> T
    where
        T: Default,
        E: std::fmt::Display,
        F: std::future::Future<Output = Result<T, E>>,
    {
        if !self.db_up {
            return T::default();
        }
        let started = Instant::now();
        let span = tracing::info_span!(
            "db.query",
            operation = name,
            duration_ms = tracing::field::Empty,
            outcome = tracing::field::Empty,
        );
        let result = future.instrument(span.clone()).await;
        span.record("duration_ms", started.elapsed().as_millis() as u64);
        match result {
            Ok(value) => {
                span.record("outcome", "ok");
                value
            }
            Err(error) => {
                span.record("outcome", "error");
                let detail = crate::observability::redact_text(&error.to_string());
                tracing::warn!(metric_query = name, detail = %detail, "metrics query failed");
                self.db_up = false;
                self.compaction_up = false;
                T::default()
            }
        }
    }
}

async fn db_snapshot(pool: &PgPool, config: &CompactionConfig) -> DbSnapshot {
    let mut health = QueryHealth {
        db_up: true,
        compaction_up: true,
    };
    let dirty = health
        .query_if_up("dirty_backlog", db::dirty_backlog(pool))
        .await;
    let window_due = health
        .query_if_up("window_due_backlog", db::window_due_backlog(pool))
        .await;
    let freshness = health
        .query_if_up("segment_freshness", db::segment_freshness(pool))
        .await;
    let jobs = health.query_if_up("job_counts", db::job_counts(pool)).await;
    let outbox_lag = health
        .query_if_up("outbox_lag_seconds", db::outbox_lag_seconds(pool))
        .await;
    let partitions = health
        .query_if_up("event_partition_sizes", db::event_partition_sizes(pool))
        .await;
    let default_partition_rows = health
        .query_if_up("default_partition_rows", db::default_partition_rows(pool))
        .await;
    let dead_tuples = health
        .query_if_up("dead_tuples", db::dead_tuples(pool))
        .await;
    let webhooks = health
        .query_if_up("webhook_outcomes", db::webhook_outcomes(pool))
        .await;
    let send_ledger = health
        .query_if_up("send_ledger_outcomes", db::send_ledger_outcomes(pool))
        .await;
    let provider_errors = health
        .query_if_up("provider_error_counts", db::provider_error_counts(pool))
        .await;
    let import_jobs = health
        .query_if_up("import_job_counts", db::import_job_counts(pool))
        .await;
    let sums = health
        .query_if_up("import_sums", db::import_sums(pool))
        .await;
    let import_errors = health
        .query_if_up("import_error_counts", db::import_error_counts(pool))
        .await;
    let import_parity = health
        .query_if_up("import_parity_counts", db::import_parity_counts(pool))
        .await;
    let import_active = health
        .query_if_up("import_active_jobs", db::import_active_jobs(pool))
        .await;
    let integration = health
        .query_if_up(
            "integration_ledger_metrics",
            db::integration_ledger_metrics(pool),
        )
        .await;
    let compaction_jobs = health
        .query_if_up("compaction_job_counts", db::compaction_job_counts(pool))
        .await;
    let compaction_failed = health
        .query_if_up(
            "compaction_failed_counts",
            db::compaction_failed_counts(pool),
        )
        .await;
    let (compaction_unsealed, compaction_lag) = health
        .query_if_up(
            "compaction_window_stats",
            db::compaction_window_stats(pool, config.window_width.num_seconds()),
        )
        .await;
    let blocks_by_level = health
        .query_if_up(
            "compaction_block_counts_by_level",
            db::compaction_block_counts_by_level(pool),
        )
        .await;
    let amplification = health
        .query_if_up(
            "compaction_amplification",
            db::compaction_amplification(pool),
        )
        .await;
    let compaction_deferred = health
        .query_if_up(
            "compaction_deferred_counts",
            db::compaction_deferred_counts(pool),
        )
        .await;
    let compaction_reseal = health
        .query_if_up(
            "compaction_reseal_metrics",
            db::compaction_reseal_metrics(pool),
        )
        .await;
    let compaction_tasks = health
        .query_if_up("compaction_task_counts", db::compaction_task_counts(pool))
        .await;
    let compaction_pause = health
        .query_if_up(
            "compaction_pause",
            lifecycle::effective_pause_snapshot(pool, config.paused),
        )
        .await;
    let compaction_pause_duration_seconds =
        match (compaction_pause.paused, compaction_pause.paused_at) {
            (true, Some(paused_at)) => {
                (chrono::Utc::now() - paused_at).num_milliseconds().max(0) as f64 / 1000.0
            }
            _ => 0.0,
        };
    let (compaction_headroom_bytes, compaction_usable_bytes, compaction_effective_reserve_bytes) =
        match headroom(&config.headroom_path) {
            Ok(h) => (
                h.free_bytes,
                h.usable_bytes,
                effective_reserve_bytes(
                    h,
                    config.headroom_reserve_fraction,
                    config.headroom_reserve_bytes,
                ),
            ),
            Err(error) => {
                tracing::warn!(
                    path = %config.headroom_path,
                    %error,
                    "compaction headroom unavailable for metrics"
                );
                health.compaction_up = false;
                (0, 0, config.headroom_reserve_bytes)
            }
        };
    let wal_bytes = health
        .query_if_up("db_wal_bytes", db::db_wal_bytes(pool))
        .await;
    let queues = health
        .query_if_up("queue_metrics", db::queue_metrics(pool))
        .await;
    let projection_lags = health
        .query_if_up(
            "projection_watermark_lags",
            db::projection_watermark_lags(pool),
        )
        .await;
    let retention = health
        .query_if_up("retention_metrics", metrics_snapshot(pool))
        .await;
    let erasure_open = health
        .query_if_up("erasure_open_requests", db::erasure_open_requests(pool))
        .await;
    let erasure_targets = health
        .query_if_up("erasure_pending_targets", db::erasure_pending_targets(pool))
        .await;
    let segment_snapshot_age = health
        .query_if_up("segment_snapshot_age", db::segment_snapshot_age(pool))
        .await;
    DbSnapshot {
        db_up: health.db_up,
        compaction_metrics_up: health.compaction_up,
        dirty_pending: dirty.pending,
        dirty_oldest_age: dirty.oldest_age_seconds,
        window_due_pending: window_due.pending,
        window_due_scheduled: window_due.scheduled,
        window_due_oldest_age: window_due.oldest_age_seconds,
        freshness_violations: freshness.freshness_violations,
        freshness_max_lag: freshness.max_lag_seconds,
        reconcile_drift_users: freshness.drift_users,
        stale_versions: freshness.stale_versions,
        jobs,
        outbox_lag,
        partitions,
        default_partition_rows,
        dead_tuples,
        webhooks,
        send_ledger,
        provider_errors,
        import_jobs,
        import_sums: (
            sums.rows_ok,
            sums.rows_skipped,
            sums.rows_errored,
            sums.events_ingested,
            sums.events_duplicate,
            sums.events_filtered,
            sums.profiles_created,
            sums.profiles_matched,
            sums.profiles_merged,
            sums.profiles_quarantined,
            sums.bytes_processed,
        ),
        import_errors,
        import_parity,
        integration_side_effects: integration.side_effects_by_status,
        integration_side_effects_by_kind_provider: integration.side_effects_by_kind_provider_status,
        integration_attempts: integration.attempts_by_provider_outcome,
        integration_retries: integration.retries_by_provider,
        integration_unknown_total: integration.unknown_total_by_provider,
        integration_needs_review: integration.needs_review,
        integration_dlq_depth: integration.dlq_depth,
        integration_dispositions_pending: integration.dispositions_pending,
        integration_disposition_lag_seconds: integration.disposition_lag_seconds,
        integration_due_lag_seconds: integration.due_lag_seconds,
        integration_lease_reclaims: integration.lease_reclaims,
        integration_provider_error_rates: integration.provider_error_rates,
        integration_unknown_rate: integration.unknown_outcome_rate,
        integration_dispatch_attempts: integration.dispatch_attempts,
        integration_recovery_queue: integration.recovery_queue,
        integration_stale_leases: integration.stale_leases,
        integration_receipts: integration.receipts,
        integration_open_attempts: integration.open_attempts,
        import_active,
        compaction_jobs,
        compaction_failed,
        compaction_unsealed,
        compaction_lag,
        blocks_by_level,
        compaction_input_bytes: amplification.input_bytes,
        compaction_output_bytes: amplification.output_bytes,
        compaction_wal_bytes: amplification.wal_bytes,
        compaction_temp_bytes_peak: amplification.temp_bytes_peak,
        compaction_read_amp: amplification.read_amplification,
        compaction_write_amp: amplification.write_amplification,
        compaction_headroom_bytes,
        compaction_usable_bytes,
        compaction_effective_reserve_bytes,
        compaction_deferred,
        compaction_reseal_total: compaction_reseal.reseal_total,
        compaction_late_rows_uncompacted: compaction_reseal.late_rows_uncompacted,
        compaction_tasks,
        compaction_pause,
        compaction_pause_duration_seconds,
        compaction_scheduler_metrics: lifecycle::scheduler_metrics(),
        compaction_fairness: lifecycle::scheduler_fairness_counts(),
        compaction_max_bytes_per_sec: config.max_bytes_per_sec,
        compaction_max_concurrent_jobs: config.max_concurrent_jobs,
        compaction_max_blocks_per_task: config.max_blocks_per_task,
        compaction_headroom_reserve_bytes: config.headroom_reserve_bytes,
        wal_bytes,
        queues,
        projection_lags,
        retention_jobs_pending: retention.pending,
        retention_deleted_rows: retention.deleted_rows,
        retention_reclaimed_bytes: retention.reclaimed_bytes,
        retention_failed: retention.failed,
        retention_lag_seconds: retention.lag_seconds,
        retention_dryrun_candidates: retention.dryrun_candidates,
        retention_blocked: retention.blocked,
        erasure_open,
        erasure_targets,
        segment_snapshot_age,
    }
}

pub fn record_queue_rejected(queue: &str, reason: &str) {
    inc(
        "openengage_queue_rejected_total",
        &[("queue", queue), ("reason", reason)],
    );
}

pub fn record_analytics_cache_lookup(result: &str) {
    inc(
        "openengage_analytics_cache_lookups_total",
        &[("result", result)],
    );
}

struct RuntimeMetrics<'a> {
    scheduler: &'a SchedulerMetrics,
    queries: &'a QueryMetricsSnapshot,
    svc: &'a crate::services::Services,
}

/// Render metrics for the running process, including role, pool, queue,
/// worker-freshness, memory-budget and scheduler/query gauges.
pub async fn render_for(svc: &crate::services::Services) -> Option<String> {
    if let Some(snapshot) = svc.metrics_cache.fresh().await {
        return Some(render_snapshot_response(snapshot));
    }

    // A refresh is single-flight. Scrapes during a slow refresh receive the
    // last complete snapshot instead of queueing behind dozens of DB queries.
    let _refresh = match svc.metrics_cache.refreshing.try_lock() {
        Ok(refresh) => refresh,
        Err(_) => {
            return svc
                .metrics_cache
                .stale()
                .await
                .map(render_snapshot_response);
        }
    };
    if let Some(snapshot) = svc.metrics_cache.fresh().await {
        return Some(render_snapshot_response(snapshot));
    }
    if !svc.metrics_cache.refresh_due().await {
        return svc
            .metrics_cache
            .stale()
            .await
            .map(render_snapshot_response);
    }
    svc.metrics_cache.mark_attempt().await;

    let rendered = tokio::time::timeout(DB_SNAPSHOT_REFRESH_TIMEOUT, async {
        let scheduler = svc.scheduler.metrics();
        let queries = query_metrics_snapshot();
        let runtime = RuntimeMetrics {
            scheduler: &scheduler,
            queries: &queries,
            svc,
        };
        let snapshot = match open_engage_engine::maintenance::compaction_config() {
            Ok(config) => db_snapshot(&svc.pool, &config).await,
            Err(error) => {
                tracing::warn!(
                    %error,
                    "compaction metrics degraded: invalid compaction configuration"
                );
                let mut snapshot = db_snapshot(&svc.pool, &CompactionConfig::default()).await;
                snapshot.compaction_metrics_up = false;
                snapshot
            }
        };
        render_with_snapshot(&snapshot, Some(svc), Some(&runtime))
    })
    .await;
    match rendered {
        Ok(body) => {
            svc.metrics_cache.store(body.clone()).await;
            Some(render_snapshot_response(CachedSnapshot {
                body,
                age: Duration::ZERO,
            }))
        }
        Err(_) => svc
            .metrics_cache
            .stale()
            .await
            .map(render_snapshot_response),
    }
}

fn render_snapshot_response(snapshot: CachedSnapshot) -> String {
    let stale = u8::from(snapshot.age >= DB_SNAPSHOT_TTL);
    format!(
        "# HELP openengage_metrics_snapshot_age_seconds Age of the DB-backed metrics snapshot.\n\
         # TYPE openengage_metrics_snapshot_age_seconds gauge\n\
         openengage_metrics_snapshot_age_seconds {:.3}\n\
         # HELP openengage_metrics_snapshot_stale Whether the DB-backed metrics snapshot is older than its refresh interval.\n\
         # TYPE openengage_metrics_snapshot_stale gauge\n\
         openengage_metrics_snapshot_stale {stale}\n{}",
        snapshot.age.as_secs_f64(),
        snapshot.body,
    )
}

fn render_runtime_metrics(out: &mut String, runtime: &RuntimeMetrics<'_>) {
    header(
        out,
        "openengage_admission_deferred_total",
        "Heavy-work admissions deferred or rejected by work class and reason",
        "counter",
    );
    for (class, reason, count) in &runtime.scheduler.deferred {
        sample(
            out,
            "openengage_admission_deferred_total",
            &[("work_class", class.as_str()), ("reason", reason.as_str())],
            *count as f64,
        );
    }
    header(
        out,
        "openengage_fairness_wait_seconds",
        "Weighted admission wait time before grant by work class",
        "histogram",
    );
    for (class, histogram) in &runtime.scheduler.fairness_wait {
        write_duration_histogram_body(
            out,
            "openengage_fairness_wait_seconds",
            &[("role", class.as_str())],
            histogram,
        );
    }
    header(
        out,
        "openengage_query_cancellations_total",
        "Query cancellations and timeout/limit cancellations by role and reason",
        "counter",
    );
    for (role, reason, count) in &runtime.queries.cancellations {
        sample(
            out,
            "openengage_query_cancellations_total",
            &[("role", role.as_str()), ("reason", *reason)],
            *count as f64,
        );
    }
    header(
        out,
        "openengage_query_duration_seconds",
        "Guarded query duration by role and outcome",
        "histogram",
    );
    for (role, kind, histogram) in &runtime.queries.durations {
        write_duration_histogram_body(
            out,
            "openengage_query_duration_seconds",
            &[("role", role.as_str()), ("kind", *kind)],
            histogram,
        );
    }
    header(
        out,
        "openengage_work_mem_estimated_bytes",
        "Per-query work_mem budget or estimate by role (bytes)",
        "gauge",
    );
    for role in QueryRole::ALL {
        let observed = runtime
            .queries
            .work_mem_estimated_bytes
            .iter()
            .find(|(observed_role, _)| *observed_role == role)
            .map(|(_, bytes)| *bytes)
            .unwrap_or_else(|| runtime.svc.query_limits(role).work_mem_limit_bytes());
        sample(
            out,
            "openengage_work_mem_estimated_bytes",
            &[("role", role.as_str())],
            observed as f64,
        );
    }
}

fn write_duration_histogram_body(
    out: &mut String,
    name: &str,
    labels: &[(&str, &str)],
    histogram: &DurationHistogramSnapshot,
) {
    for (index, bound) in RESOURCE_HISTOGRAM_BUCKETS.iter().enumerate() {
        let le = format!("{bound}");
        let mut pairs = labels.to_vec();
        pairs.push(("le", le.as_str()));
        let bucket = histogram.buckets.get(index).copied().unwrap_or(0);
        sample(out, &format!("{name}_bucket"), &pairs, bucket as f64);
    }
    let mut pairs = labels.to_vec();
    pairs.push(("le", "+Inf"));
    sample(
        out,
        &format!("{name}_bucket"),
        &pairs,
        histogram.count as f64,
    );
    sample(out, &format!("{name}_sum"), labels, histogram.sum);
    sample(
        out,
        &format!("{name}_count"),
        labels,
        histogram.count as f64,
    );
}

#[cfg(test)]
fn render_with(snapshot: &DbSnapshot) -> String {
    render_with_snapshot(snapshot, None, None)
}

fn render_with_snapshot(
    snapshot: &DbSnapshot,
    svc: Option<&crate::services::Services>,
    runtime: Option<&RuntimeMetrics<'_>>,
) -> String {
    let role = svc.map_or(crate::config::role::Role::DEFAULT, |services| services.role);
    let counters = match REGISTRY.counters.lock() {
        Ok(g) => g.clone(),
        Err(p) => p.into_inner().clone(),
    };
    let histograms = match REGISTRY.histograms.lock() {
        Ok(g) => g
            .iter()
            .map(|(k, h)| {
                (
                    *k,
                    Histogram {
                        bounds: h.bounds,
                        buckets: h.buckets.clone(),
                        sum: h.sum,
                        count: h.count,
                    },
                )
            })
            .collect(),
        Err(p) => p
            .into_inner()
            .iter()
            .map(|(k, h)| {
                (
                    *k,
                    Histogram {
                        bounds: h.bounds,
                        buckets: h.buckets.clone(),
                        sum: h.sum,
                        count: h.count,
                    },
                )
            })
            .collect(),
    };
    let compaction_durations = match REGISTRY.compaction_job_durations.lock() {
        Ok(g) => g
            .iter()
            .map(|(k, h)| (k.clone(), h.clone()))
            .collect::<BTreeMap<_, _>>(),
        Err(p) => p
            .into_inner()
            .iter()
            .map(|(k, h)| (k.clone(), h.clone()))
            .collect::<BTreeMap<_, _>>(),
    };
    let labeled_histograms = match REGISTRY.labeled_histograms.lock() {
        Ok(g) => g
            .iter()
            .map(|(k, h)| (k.clone(), h.clone()))
            .collect::<LabeledHists>(),
        Err(p) => p
            .into_inner()
            .iter()
            .map(|(k, h)| (k.clone(), h.clone()))
            .collect::<LabeledHists>(),
    };

    // Defensive provider-label guard for `/metrics`: normalize dirty legacy
    // values and bound distinct provider labels across every provider-keyed
    // family in this snapshot.
    let mut raw_providers: Vec<String> = Vec::new();
    raw_providers.extend(
        snapshot
            .integration_side_effects_by_kind_provider
            .iter()
            .map(|(_, provider, _, _)| provider.clone()),
    );
    raw_providers.extend(
        snapshot
            .integration_attempts
            .iter()
            .map(|(provider, _, _)| provider.clone()),
    );
    raw_providers.extend(
        snapshot
            .integration_retries
            .iter()
            .map(|(provider, _)| provider.clone()),
    );
    raw_providers.extend(
        snapshot
            .integration_unknown_total
            .iter()
            .map(|(provider, _)| provider.clone()),
    );
    raw_providers.extend(
        snapshot
            .integration_provider_error_rates
            .iter()
            .map(|(provider, _)| provider.clone()),
    );
    raw_providers.extend(
        snapshot
            .integration_dispatch_attempts
            .iter()
            .map(|histogram| histogram.provider_key.clone()),
    );
    raw_providers.extend(
        snapshot
            .provider_errors
            .iter()
            .map(|(provider, _, _)| provider.clone()),
    );
    raw_providers.extend(
        snapshot
            .import_jobs
            .iter()
            .map(|(_, provider, _, _, _)| provider.clone()),
    );
    let provider_labels = db::bounded_provider_label_map(raw_providers);
    let provider_label = |provider: &str| {
        provider_labels
            .get(provider)
            .cloned()
            .unwrap_or_else(|| db::normalize_provider_metric_label(provider))
    };

    let mut out = String::with_capacity(16 * 1024);

    header(
        &mut out,
        "openengage_build_info",
        "Build version information",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_build_info",
        &[("version", VERSION)],
        1.0,
    );

    header(
        &mut out,
        "openengage_db_up",
        "1 when metrics DB queries succeeded",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_db_up",
        &[],
        if snapshot.db_up { 1.0 } else { 0.0 },
    );
    header(
        &mut out,
        "openengage_db_wal_bytes_total",
        "Cumulative WAL bytes reported by pg_stat_wal",
        "counter",
    );
    sample(
        &mut out,
        "openengage_db_wal_bytes_total",
        &[],
        snapshot.wal_bytes as f64,
    );
    write_labeled_histogram(
        &mut out,
        &labeled_histograms,
        "openengage_db_commit_latency_seconds",
        "Database commit latency by workload role",
        COMMIT_BUCKETS,
        &zero_single("role", &POOL_ROLES),
    );
    write_labeled_histogram(
        &mut out,
        &labeled_histograms,
        "openengage_db_pool_acquire_seconds",
        "PostgreSQL pool acquire latency by workload role",
        POOL_ACQUIRE_BUCKETS,
        &zero_single("role", &POOL_ROLES),
    );
    write_counter_zero_filled(
        &mut out,
        &counters,
        "openengage_db_transaction_retries_total",
        "Transaction retries by bounded reason",
        &zero_single("reason", &["serialization", "deadlock"]),
    );
    write_counter_zero_filled(
        &mut out,
        &counters,
        "openengage_db_pool_acquire_timeouts_total",
        "PostgreSQL pool acquire timeouts by workload role",
        &zero_single("role", &POOL_ROLES),
    );

    // ---- ingest (in-process) ----
    write_registered_counters(
        &mut out,
        &counters,
        "openengage_ingest_requests_total",
        "Ingest HTTP requests by endpoint and status",
    );
    write_registered_counters(
        &mut out,
        &counters,
        "openengage_ingest_events_total",
        "Ingest events by endpoint and result",
    );
    write_registered_counters(
        &mut out,
        &counters,
        "openengage_ingest_chunks_total",
        "Ingest committed chunks by path",
    );
    write_registered_counters(
        &mut out,
        &counters,
        "openengage_ingest_fast_path_fallbacks_total",
        "Fast-path fallback chunks by reason",
    );
    write_registered_counters(
        &mut out,
        &counters,
        "openengage_ingest_outbox_rows_total",
        "Outbox rows emitted by unified ingestion chunks",
    );
    write_registered_counters(
        &mut out,
        &counters,
        "openengage_ingest_bytes_total",
        "Ingest request body bytes read",
    );
    write_registered_counters(
        &mut out,
        &counters,
        "openengage_ingest_admission_rejected_total",
        "Ingest requests rejected by admission control by problem code",
    );
    write_counter_zero_filled(
        &mut out,
        &counters,
        "openengage_ingest_duplicates_total",
        "Duplicate ingest events by reason",
        &zero_single("reason", &["duplicate_event", "dedupe_window"]),
    );
    write_counter_zero_filled(
        &mut out,
        &counters,
        "openengage_ingest_rejected_total",
        "Rejected ingest events by bounded reason",
        &zero_single(
            "reason",
            &[
                "schema_violation",
                "payload_too_large",
                "rate_limited",
                "invalid_payload",
                "missing_identity",
                "identity_quarantined",
                "other",
            ],
        ),
    );
    let (in_flight_requests, in_flight_bytes) =
        open_engage_engine::ingestion::global_in_flight_snapshot();
    header(
        &mut out,
        "openengage_admission_in_flight",
        "Ingest requests currently in flight",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_admission_in_flight",
        &[("work_class", "ingest")],
        in_flight_requests as f64,
    );
    if let Some(runtime) = runtime {
        for (class, in_flight) in &runtime.scheduler.in_flight {
            sample(
                &mut out,
                "openengage_admission_in_flight",
                &[("work_class", class.as_str())],
                *in_flight as f64,
            );
        }
    }
    header(
        &mut out,
        "openengage_ingest_inflight",
        "Ingest requests currently in flight",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_ingest_inflight",
        &[],
        in_flight_requests as f64,
    );
    header(
        &mut out,
        "openengage_ingest_in_flight_bytes",
        "Bytes reserved by in-flight ingest requests",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_ingest_in_flight_bytes",
        &[],
        in_flight_bytes as f64,
    );
    write_registered_histogram(
        &mut out,
        &histograms,
        "openengage_ingest_commit_duration_seconds",
        "Ingest chunk commit latency",
        COMMIT_BUCKETS,
    );
    write_registered_histogram(
        &mut out,
        &histograms,
        "openengage_ingest_ack_duration_seconds",
        "Ingest ack latency (SLO p95 <= 150ms, p99 <= 300ms)",
        ACK_BUCKETS,
    );
    write_registered_histogram(
        &mut out,
        &histograms,
        "openengage_profile_read_duration_seconds",
        "Profile read latency (SLO p95 <= 50ms)",
        READ_BUCKETS,
    );
    write_registered_counters(
        &mut out,
        &counters,
        "openengage_analytics_queries_failed_total",
        "Analytics queries failed by reason",
    );
    write_registered_counters(
        &mut out,
        &counters,
        "openengage_analytics_cache_lookups_total",
        "Analytics result cache lookups by result",
    );
    if let Some(runtime) = runtime {
        render_runtime_metrics(&mut out, runtime);
    }

    // ---- projections / analytics ----
    header(
        &mut out,
        "openengage_projection_watermark_lag_seconds",
        "Projection watermark lag by projection",
        "gauge",
    );
    let mut projection_lags: HashMap<&str, f64> = HashMap::new();
    for (projection, lag) in &snapshot.projection_lags {
        projection_lags.insert(projection.as_str(), *lag);
    }
    for projection in PROJECTIONS {
        sample(
            &mut out,
            "openengage_projection_watermark_lag_seconds",
            &[("projection", projection)],
            projection_lags.get(projection).copied().unwrap_or(0.0),
        );
    }
    for (projection, lag) in &projection_lags {
        if !PROJECTIONS.contains(projection) {
            sample(
                &mut out,
                "openengage_projection_watermark_lag_seconds",
                &[("projection", projection)],
                *lag,
            );
        }
    }
    write_labeled_histogram(
        &mut out,
        &labeled_histograms,
        "openengage_projection_refresh_duration_seconds",
        "Projection refresh duration by projection",
        GENERIC_BUCKETS,
        &zero_single("projection", &PROJECTIONS),
    );
    write_counter_zero_filled(
        &mut out,
        &counters,
        "openengage_projection_failures_total",
        "Projection refresh failures by projection",
        &zero_single("projection", &PROJECTIONS),
    );
    write_labeled_histogram(
        &mut out,
        &labeled_histograms,
        "openengage_analytics_query_duration_seconds",
        "Analytics query duration by kind",
        GENERIC_BUCKETS,
        &zero_single("kind", &ANALYTICS_QUERY_KINDS),
    );
    header(
        &mut out,
        "openengage_analytics_memory_bytes",
        "Analytics in-process memory budget by kind",
        "gauge",
    );
    for (kind, value) in [
        (
            "limit",
            svc.map(|s| s.analytics_memory.limit_bytes() as f64)
                .unwrap_or(0.0),
        ),
        (
            "used",
            svc.map(|s| s.analytics_memory.used_bytes() as f64)
                .unwrap_or(0.0),
        ),
    ] {
        sample(
            &mut out,
            "openengage_analytics_memory_bytes",
            &[("kind", kind)],
            value,
        );
    }
    // ---- search (stub families; no search builder is active yet) ----
    header(
        &mut out,
        "openengage_search_index_lag_seconds",
        "Search index lag (0 when no search segment builder is active)",
        "gauge",
    );
    sample(&mut out, "openengage_search_index_lag_seconds", &[], 0.0);
    empty_histogram(
        &mut out,
        "openengage_search_segment_build_duration_seconds",
        "Search segment build duration",
    );
    write_counter_zero_filled(
        &mut out,
        &counters,
        "openengage_search_segments_total",
        "Search segments by state",
        &zero_single("state", &SEARCH_SEGMENT_STATES),
    );
    write_counter_zero_filled(
        &mut out,
        &counters,
        "openengage_search_queries_failed_total",
        "Search query failures by bounded reason",
        &zero_single("reason", &["unavailable"]),
    );

    // ---- segmentation ----
    empty_histogram(
        &mut out,
        "openengage_segment_membership_delay_seconds",
        "Event to segment membership delay (SLO p95 <= 5s)",
    );
    header(
        &mut out,
        "openengage_segment_dirty_backlog_age_seconds",
        "Age of the oldest pending dirty user",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_segment_dirty_backlog_age_seconds",
        &[],
        snapshot.dirty_oldest_age,
    );
    header(
        &mut out,
        "openengage_segment_dirty_users_pending",
        "Pending dirty users",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_segment_dirty_users_pending",
        &[],
        snapshot.dirty_pending as f64,
    );
    header(
        &mut out,
        "openengage_segment_snapshot_age_seconds",
        "Age of the oldest in-flight segment snapshot",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_segment_snapshot_age_seconds",
        &[],
        snapshot.segment_snapshot_age,
    );
    empty_histogram(
        &mut out,
        "openengage_segment_rule_eval_duration_seconds",
        "Single-pass per-user segment rule evaluation",
    );
    empty_histogram(
        &mut out,
        "openengage_segment_sweep_duration_seconds",
        "Absence/window sweep duration",
    );
    header(
        &mut out,
        "openengage_segment_window_due_pending",
        "Overdue rolling-window due rows waiting for the expiry scheduler",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_segment_window_due_pending",
        &[],
        snapshot.window_due_pending as f64,
    );
    header(
        &mut out,
        "openengage_segment_window_due_scheduled",
        "Future rolling-window due rows",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_segment_window_due_scheduled",
        &[],
        snapshot.window_due_scheduled as f64,
    );
    header(
        &mut out,
        "openengage_segment_window_due_oldest_age_seconds",
        "Age of the oldest overdue rolling-window due row",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_segment_window_due_oldest_age_seconds",
        &[],
        snapshot.window_due_oldest_age,
    );
    header(
        &mut out,
        "openengage_segment_freshness_violations",
        "Active dynamic segments evaluated later than their freshness SLO",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_segment_freshness_violations",
        &[],
        snapshot.freshness_violations as f64,
    );
    header(
        &mut out,
        "openengage_segment_freshness_max_lag_seconds",
        "Max age since the last evaluation across active dynamic segments",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_segment_freshness_max_lag_seconds",
        &[],
        snapshot.freshness_max_lag,
    );
    header(
        &mut out,
        "openengage_segment_reconcile_drift_users",
        "Membership changes detected by the latest completed reconcile",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_segment_reconcile_drift_users",
        &[],
        snapshot.reconcile_drift_users as f64,
    );
    header(
        &mut out,
        "openengage_segment_stale_versions",
        "Stale reconcile runs rejected behind the current rule version",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_segment_stale_versions",
        &[],
        snapshot.stale_versions as f64,
    );
    header(
        &mut out,
        "openengage_segment_plan_strategy_total",
        "Segment planned physical strategy selection per plan step",
        "counter",
    );
    let strategy_counts = open_engage_engine::segments::plan_strategy_counts();
    for strategy in ["pg_sql", "columnar_scan", "bitmap", "projection"] {
        sample(
            &mut out,
            "openengage_segment_plan_strategy_total",
            &[("strategy", strategy)],
            strategy_counts.get(strategy).copied().unwrap_or(0) as f64,
        );
    }

    // ---- workers / heartbeats ----
    let statuses = crate::app::worker_statuses(role);
    header(
        &mut out,
        "openengage_worker_freshness_seconds",
        "Seconds since the last successful pass for each enabled worker loop",
        "gauge",
    );
    for status in statuses.iter().filter(|status| status.enabled) {
        sample(
            &mut out,
            "openengage_worker_freshness_seconds",
            &[("role", status.name)],
            status.freshness_seconds.max(0) as f64,
        );
    }
    header(
        &mut out,
        "openengage_worker_heartbeat_timestamp",
        "Unix timestamp of the last successful pass for each enabled worker loop",
        "gauge",
    );
    for status in statuses.iter().filter(|status| status.enabled) {
        sample(
            &mut out,
            "openengage_worker_heartbeat_timestamp",
            &[("role", status.name)],
            status.heartbeat as f64,
        );
    }
    write_counter_zero_filled(
        &mut out,
        &counters,
        "openengage_leases_expired_total",
        "Expired worker leases reclaimed by role",
        &zero_single("role", &["worker", "compaction"]),
    );
    sample(
        &mut out,
        "openengage_leases_expired_total",
        &[("role", "side_effect")],
        snapshot.integration_lease_reclaims as f64,
    );
    write_counter_zero_filled(
        &mut out,
        &counters,
        "openengage_fencing_rejections_total",
        "Fencing token rejections by role",
        &zero_single("role", &["worker", "compaction"]),
    );

    // ---- queues ----
    let mut db_queues: HashMap<&str, (i64, f64)> = HashMap::new();
    for (queue, depth, age) in &snapshot.queues {
        db_queues.insert(queue.as_str(), (*depth, *age));
    }
    header(
        &mut out,
        "openengage_queue_depth",
        "Reserved items in bounded queues",
        "gauge",
    );
    for queue in DB_QUEUES {
        let depth = db_queues.get(queue).map(|(d, _)| *d).unwrap_or(0);
        sample(
            &mut out,
            "openengage_queue_depth",
            &[("queue", queue)],
            depth as f64,
        );
    }
    for (queue, (depth, _)) in &db_queues {
        if !DB_QUEUES.contains(queue) {
            sample(
                &mut out,
                "openengage_queue_depth",
                &[("queue", queue)],
                *depth as f64,
            );
        }
    }
    if let Some(svc) = svc {
        for (queue, budget) in [
            ("analytics", &svc.analytics_queue),
            ("worker", &svc.worker_queue),
        ] {
            sample(
                &mut out,
                "openengage_queue_depth",
                &[("queue", queue)],
                budget.depth() as f64,
            );
        }
    }
    header(
        &mut out,
        "openengage_queue_bytes",
        "Reserved bytes in bounded queues",
        "gauge",
    );
    if let Some(svc) = svc {
        for (queue, budget) in [
            ("analytics", &svc.analytics_queue),
            ("worker", &svc.worker_queue),
        ] {
            sample(
                &mut out,
                "openengage_queue_bytes",
                &[("queue", queue)],
                budget.used_bytes() as f64,
            );
        }
    }
    header(
        &mut out,
        "openengage_queue_oldest_age_seconds",
        "Age of the oldest pending item in each DB-backed queue",
        "gauge",
    );
    for queue in DB_QUEUES {
        let age = db_queues.get(queue).map(|(_, a)| *a).unwrap_or(0.0);
        sample(
            &mut out,
            "openengage_queue_oldest_age_seconds",
            &[("queue", queue)],
            age,
        );
    }
    for (queue, (_, age)) in &db_queues {
        if !DB_QUEUES.contains(queue) {
            sample(
                &mut out,
                "openengage_queue_oldest_age_seconds",
                &[("queue", queue)],
                *age,
            );
        }
    }
    write_registered_counters(
        &mut out,
        &counters,
        "openengage_queue_rejected_total",
        "Queue rejections by queue and reason",
    );

    // ---- resources & fairness ----
    header(
        &mut out,
        "openengage_process_rss_bytes",
        "Process resident set size in bytes",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_process_rss_bytes",
        &[("role", role.as_str())],
        crate::observability::process_rss_bytes().unwrap_or(0) as f64,
    );
    header(
        &mut out,
        "openengage_datafusion_memory_bytes",
        "Analytics engine memory in use by kind",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_datafusion_memory_bytes",
        &[("kind", "analytics")],
        svc.map(|s| s.analytics_memory.used_bytes() as f64)
            .unwrap_or(0.0),
    );
    if let Some(svc) = svc {
        header(
            &mut out,
            "openengage_memory_budget_bytes",
            "In-process memory budget by name and state",
            "gauge",
        );
        for (state, value) in [
            ("limit", svc.analytics_memory.limit_bytes() as f64),
            ("used", svc.analytics_memory.used_bytes() as f64),
        ] {
            sample(
                &mut out,
                "openengage_memory_budget_bytes",
                &[("budget", "analytics"), ("state", state)],
                value,
            );
        }
    }

    // ---- journeys / delivery timers (not yet instrumented -> zero) ----
    empty_histogram(
        &mut out,
        "openengage_journey_timer_delay_seconds",
        "Journey timer wake delay (SLO p95 <= 30s)",
    );
    empty_histogram(
        &mut out,
        "openengage_journey_event_wait_delay_seconds",
        "Journey event wait delay (SLO p95 <= 5s)",
    );
    empty_histogram(
        &mut out,
        "openengage_delivery_handoff_duration_seconds",
        "Decision to provider attempt handoff (SLO p95 <= 30s)",
    );
    empty_histogram(
        &mut out,
        "openengage_policy_gate_duration_seconds",
        "SendPolicyGate duration (SLO p95 <= 100ms)",
    );
    empty_histogram(
        &mut out,
        "openengage_counter_lock_wait_seconds",
        "Counter lock wait (trigger to Valkey if p99 > 50ms)",
    );
    empty_histogram(
        &mut out,
        "openengage_provider_webhook_to_state_seconds",
        "Provider webhook to state application (SLO p95 <= 60s)",
    );

    header(
        &mut out,
        "openengage_outbox_lag_seconds",
        "Oldest pending delivery/outbound item age",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_outbox_lag_seconds",
        &[],
        snapshot.outbox_lag,
    );

    header(
        &mut out,
        "openengage_jobs_pending",
        "Pending delivery.jobs rows per kind",
        "gauge",
    );
    let mut jobs: HashMap<&str, (i64, i64)> = HashMap::new();
    for (kind, pending, dead) in &snapshot.jobs {
        jobs.insert(kind.as_str(), (*pending, *dead));
    }
    for kind in JOB_KINDS {
        let pending = jobs.get(kind).map(|(p, _)| *p).unwrap_or(0);
        sample(
            &mut out,
            "openengage_jobs_pending",
            &[("kind", kind)],
            pending as f64,
        );
    }
    for (kind, (pending, _)) in &jobs {
        if !JOB_KINDS.contains(kind) {
            sample(
                &mut out,
                "openengage_jobs_pending",
                &[("kind", kind)],
                *pending as f64,
            );
        }
    }
    header(
        &mut out,
        "openengage_jobs_dead",
        "Dead-lettered delivery.jobs rows per kind",
        "gauge",
    );
    for kind in JOB_KINDS {
        let dead = jobs.get(kind).map(|(_, d)| *d).unwrap_or(0);
        sample(
            &mut out,
            "openengage_jobs_dead",
            &[("kind", kind)],
            dead as f64,
        );
    }
    for (kind, (_, dead)) in &jobs {
        if !JOB_KINDS.contains(kind) {
            sample(
                &mut out,
                "openengage_jobs_dead",
                &[("kind", kind)],
                *dead as f64,
            );
        }
    }

    header(
        &mut out,
        "openengage_events_partition_bytes",
        "Event partition storage in bytes",
        "gauge",
    );
    for (partition, bytes) in &snapshot.partitions {
        sample(
            &mut out,
            "openengage_events_partition_bytes",
            &[("partition", partition)],
            *bytes as f64,
        );
    }
    header(
        &mut out,
        "openengage_events_default_partition_rows",
        "Rows stranded in the events DEFAULT partition (alert when > 0)",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_events_default_partition_rows",
        &[],
        snapshot.default_partition_rows as f64,
    );
    // Estimate bytes/day from the most recent partition (dated by UTC day).
    let today = chrono::Utc::now().format("%Y%m%d").to_string();
    let yesterday = (chrono::Utc::now() - chrono::Duration::days(1))
        .format("%Y%m%d")
        .to_string();
    let recent_bytes: i64 = snapshot
        .partitions
        .iter()
        .filter(|(name, _)| name.ends_with(&today) || name.ends_with(&yesterday))
        .map(|(_, b)| *b)
        .sum();
    header(
        &mut out,
        "openengage_disk_growth_bytes_per_day",
        "Estimated event storage growth per day (recent daily partitions)",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_disk_growth_bytes_per_day",
        &[],
        (recent_bytes / 2) as f64,
    );
    header(
        &mut out,
        "openengage_restore_drill_duration_seconds",
        "Last restore drill duration (0 until a drill is recorded)",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_restore_drill_duration_seconds",
        &[],
        0.0,
    );
    let disk_used_ratio = if snapshot.compaction_usable_bytes > 0 {
        1.0 - (snapshot.compaction_headroom_bytes as f64 / snapshot.compaction_usable_bytes as f64)
    } else {
        0.0
    };
    header(
        &mut out,
        "openengage_disk_headroom_bytes",
        "Free bytes on the storage filesystem",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_disk_headroom_bytes",
        &[],
        snapshot.compaction_headroom_bytes as f64,
    );
    header(
        &mut out,
        "openengage_disk_used_ratio",
        "Storage filesystem used ratio (0..1)",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_disk_used_ratio",
        &[],
        disk_used_ratio.clamp(0.0, 1.0),
    );
    header(
        &mut out,
        "openengage_postgres_dead_tuples",
        "Dead tuples per user table",
        "gauge",
    );
    for (table, n) in &snapshot.dead_tuples {
        sample(
            &mut out,
            "openengage_postgres_dead_tuples",
            &[("table", table)],
            *n as f64,
        );
    }

    header(
        &mut out,
        "openengage_provider_errors_total",
        "Failed/bounced provider outcomes by provider and kind",
        "counter",
    );
    let mut provider_errors: BTreeMap<(String, String), i64> = BTreeMap::new();
    for (provider, kind, n) in &snapshot.provider_errors {
        *provider_errors
            .entry((provider_label(provider), kind.clone()))
            .or_insert(0) += *n;
    }
    for ((provider, kind), n) in &provider_errors {
        sample(
            &mut out,
            "openengage_provider_errors_total",
            &[("provider", provider.as_str()), ("kind", kind.as_str())],
            *n as f64,
        );
    }
    header(
        &mut out,
        "openengage_webhook_deliveries_total",
        "Outbound webhook outcomes by provider and status",
        "counter",
    );
    for (status, n) in &snapshot.webhooks {
        sample(
            &mut out,
            "openengage_webhook_deliveries_total",
            &[("provider", "webhook"), ("outcome", status)],
            *n as f64,
        );
    }
    header(
        &mut out,
        "openengage_send_ledger_total",
        "Send outcomes by channel, status and reason",
        "counter",
    );
    for (channel, status, reason, n) in &snapshot.send_ledger {
        sample(
            &mut out,
            "openengage_send_ledger_total",
            &[
                ("channel", channel),
                ("status", status),
                ("status_reason", reason),
            ],
            *n as f64,
        );
    }

    // ---- unified side-effect ledger (INT-001) ----
    header(
        &mut out,
        "openengage_integration_side_effects",
        "Side-effect intents by status",
        "gauge",
    );
    let mut side_effect_statuses: HashMap<&str, i64> = HashMap::new();
    for (status, n) in &snapshot.integration_side_effects {
        side_effect_statuses.insert(status.as_str(), *n);
    }
    for status in INTEGRATION_STATUSES {
        let n = side_effect_statuses.get(status).copied().unwrap_or(0);
        sample(
            &mut out,
            "openengage_integration_side_effects",
            &[("status", status)],
            n as f64,
        );
    }
    header(
        &mut out,
        "openengage_integration_recovery_queue",
        "Side-effect intents awaiting ambiguity recovery/operator review",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_integration_recovery_queue",
        &[],
        snapshot.integration_recovery_queue as f64,
    );
    header(
        &mut out,
        "openengage_integration_stale_leases",
        "Claimed or in-flight side-effect intents past lease expiry",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_integration_stale_leases",
        &[],
        snapshot.integration_stale_leases as f64,
    );
    header(
        &mut out,
        "openengage_integration_receipts",
        "Persisted provider receipt evidence rows",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_integration_receipts",
        &[],
        snapshot.integration_receipts as f64,
    );
    header(
        &mut out,
        "openengage_integration_open_attempts",
        "Provider attempts still open in dispatching state",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_integration_open_attempts",
        &[],
        snapshot.integration_open_attempts as f64,
    );
    header(
        &mut out,
        "openengage_side_effects_total",
        "Side-effect intents by kind, provider and current status",
        "gauge",
    );
    let mut side_effects_by_kind_provider: BTreeMap<(String, String, String), i64> =
        BTreeMap::new();
    for (kind, provider, status, n) in &snapshot.integration_side_effects_by_kind_provider {
        *side_effects_by_kind_provider
            .entry((kind.clone(), provider_label(provider), status.clone()))
            .or_insert(0) += *n;
    }
    for ((kind, provider, status), n) in &side_effects_by_kind_provider {
        sample(
            &mut out,
            "openengage_side_effects_total",
            &[
                ("kind", kind.as_str()),
                ("provider", provider.as_str()),
                ("status", status.as_str()),
            ],
            *n as f64,
        );
    }
    header(
        &mut out,
        "openengage_side_effect_attempts_total",
        "Provider dispatch attempts by provider and outcome",
        "gauge",
    );
    let mut attempts_by_provider_outcome: BTreeMap<(String, String), i64> = BTreeMap::new();
    for (provider, outcome, n) in &snapshot.integration_attempts {
        *attempts_by_provider_outcome
            .entry((provider_label(provider), outcome.clone()))
            .or_insert(0) += *n;
    }
    for ((provider, outcome), n) in &attempts_by_provider_outcome {
        sample(
            &mut out,
            "openengage_side_effect_attempts_total",
            &[
                ("provider", provider.as_str()),
                ("outcome", outcome.as_str()),
            ],
            *n as f64,
        );
    }
    header(
        &mut out,
        "openengage_side_effect_retries_total",
        "Provider dispatch attempts beyond the first attempt by provider",
        "gauge",
    );
    let mut retries_by_provider: BTreeMap<String, i64> = BTreeMap::new();
    for (provider, n) in &snapshot.integration_retries {
        *retries_by_provider
            .entry(provider_label(provider))
            .or_insert(0) += *n;
    }
    for (provider, n) in &retries_by_provider {
        sample(
            &mut out,
            "openengage_side_effect_retries_total",
            &[("provider", provider.as_str())],
            *n as f64,
        );
    }
    header(
        &mut out,
        "openengage_side_effects_unknown_total",
        "Side-effect attempts with an ambiguous/unknown outcome by provider",
        "counter",
    );
    let mut unknown_total_by_provider: BTreeMap<String, i64> = BTreeMap::new();
    for (provider, n) in &snapshot.integration_unknown_total {
        *unknown_total_by_provider
            .entry(provider_label(provider))
            .or_insert(0) += *n;
    }
    for (provider, n) in &unknown_total_by_provider {
        sample(
            &mut out,
            "openengage_side_effects_unknown_total",
            &[("provider", provider.as_str())],
            *n as f64,
        );
    }
    header(
        &mut out,
        "openengage_side_effects_needs_review",
        "Side-effect intents awaiting operator review",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_side_effects_needs_review",
        &[],
        snapshot.integration_needs_review as f64,
    );
    header(
        &mut out,
        "openengage_side_effects_dlq_depth",
        "Failed side-effect intents requiring disposition",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_side_effects_dlq_depth",
        &[],
        snapshot.integration_dlq_depth as f64,
    );
    header(
        &mut out,
        "openengage_side_effects_dispositions_pending",
        "Unknown/needs_review/failed intents without an operator disposition",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_side_effects_dispositions_pending",
        &[],
        snapshot.integration_dispositions_pending as f64,
    );
    header(
        &mut out,
        "openengage_side_effects_disposition_lag_seconds",
        "Age of the oldest undispositioned unknown/needs_review/failed intent",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_side_effects_disposition_lag_seconds",
        &[],
        snapshot.integration_disposition_lag_seconds,
    );
    header(
        &mut out,
        "openengage_side_effects_due_lag_seconds",
        "Lag of overdue pending side-effect intents",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_side_effects_due_lag_seconds",
        &[],
        snapshot.integration_due_lag_seconds,
    );
    header(
        &mut out,
        "openengage_side_effect_provider_error_rate",
        "Failed/ambiguous attempt share by provider",
        "gauge",
    );
    let mut provider_error_rates: BTreeMap<String, f64> = BTreeMap::new();
    for (provider, rate) in &snapshot.integration_provider_error_rates {
        provider_error_rates
            .entry(provider_label(provider))
            .and_modify(|existing| {
                if *rate > *existing {
                    *existing = *rate;
                }
            })
            .or_insert(*rate);
    }
    for (provider, rate) in &provider_error_rates {
        sample(
            &mut out,
            "openengage_side_effect_provider_error_rate",
            &[("provider", provider.as_str())],
            *rate,
        );
    }
    header(
        &mut out,
        "openengage_side_effect_unknown_rate",
        "Ambiguous/unknown attempt share across providers",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_side_effect_unknown_rate",
        &[],
        snapshot.integration_unknown_rate,
    );
    header(
        &mut out,
        "openengage_dispatch_attempt_duration_seconds",
        "Provider dispatch attempt duration from attempt timestamps",
        "histogram",
    );
    let mut dispatch_histograms: BTreeMap<String, (Vec<i64>, f64, i64)> = BTreeMap::new();
    for histogram in &snapshot.integration_dispatch_attempts {
        let entry = dispatch_histograms
            .entry(provider_label(&histogram.provider_key))
            .or_insert_with(|| (vec![0; db::DISPATCH_ATTEMPT_BUCKETS.len()], 0.0, 0));
        for (index, count) in histogram.buckets.iter().enumerate() {
            if let Some(bucket) = entry.0.get_mut(index) {
                *bucket += *count;
            }
        }
        entry.1 += histogram.sum_seconds;
        entry.2 += histogram.count;
    }
    for (label, (buckets, sum_seconds, count)) in &dispatch_histograms {
        let provider = escape_label(label);
        for (index, bound) in db::DISPATCH_ATTEMPT_BUCKETS.iter().enumerate() {
            let count = buckets.get(index).copied().unwrap_or(0);
            out.push_str(&format!(
                "openengage_dispatch_attempt_duration_seconds_bucket{{le=\"{bound}\",provider=\"{provider}\"}} {count}\n"
            ));
        }
        out.push_str(&format!(
            "openengage_dispatch_attempt_duration_seconds_bucket{{le=\"+Inf\",provider=\"{provider}\"}} {count}\n"
        ));
        out.push_str(&format!(
            "openengage_dispatch_attempt_duration_seconds_sum{{provider=\"{provider}\"}} {sum_seconds}\n"
        ));
        out.push_str(&format!(
            "openengage_dispatch_attempt_duration_seconds_count{{provider=\"{provider}\"}} {count}\n"
        ));
    }

    empty_histogram_with_phase(
        &mut out,
        "openengage_erasure_duration_seconds",
        "Erasure saga durations by phase",
        &["key_destroyed", "hot_tables", "full_saga"],
    );
    header(
        &mut out,
        "openengage_erasure_requests_open",
        "Open or failed erasure requests by status",
        "gauge",
    );
    let mut erasure_open: HashMap<&str, i64> = HashMap::new();
    for (status, n) in &snapshot.erasure_open {
        erasure_open.insert(status.as_str(), *n);
    }
    for status in ERASURE_STATUSES {
        sample(
            &mut out,
            "openengage_erasure_requests_open",
            &[("status", status)],
            *erasure_open.get(status).unwrap_or(&0) as f64,
        );
    }
    header(
        &mut out,
        "openengage_erasure_targets_pending",
        "Pending erasure targets by step",
        "gauge",
    );
    let mut erasure_targets: HashMap<&str, i64> = HashMap::new();
    for (kind, n) in &snapshot.erasure_targets {
        erasure_targets.insert(kind.as_str(), *n);
    }
    for step in open_engage_storage::security::STEP_NAMES {
        sample(
            &mut out,
            "openengage_erasure_targets_pending",
            &[("kind", step)],
            *erasure_targets.get(step).unwrap_or(&0) as f64,
        );
    }
    write_labeled_histogram(
        &mut out,
        &labeled_histograms,
        "openengage_erasure_step_duration_seconds",
        "Erasure step duration by step",
        GENERIC_BUCKETS,
        &zero_single("step", &open_engage_storage::security::STEP_NAMES),
    );
    write_registered_histogram(
        &mut out,
        &histograms,
        "openengage_erasure_key_destroy_seconds",
        "Data encryption key destroy latency",
        GENERIC_BUCKETS,
    );
    write_counter_zero_filled(
        &mut out,
        &counters,
        "openengage_erasure_failed_total",
        "Failed erasure steps by step",
        &zero_single("step", &open_engage_storage::security::STEP_NAMES),
    );
    write_counter_zero_filled(
        &mut out,
        &counters,
        "openengage_erasure_canary_failures_total",
        "Erasure canary read failures",
        &[vec![]],
    );

    // ---- imports (03 §7.6) ----
    header(
        &mut out,
        "openengage_import_jobs_total",
        "Terminal import jobs by source, provider, dry_run and result",
        "counter",
    );
    let mut import_jobs: BTreeMap<(String, String, bool, String), i64> = BTreeMap::new();
    for (source_type, provider, dry_run, result, n) in &snapshot.import_jobs {
        *import_jobs
            .entry((
                source_type.clone(),
                provider_label(provider),
                *dry_run,
                result.clone(),
            ))
            .or_insert(0) += *n;
    }
    for ((source_type, provider, dry_run, result), n) in &import_jobs {
        sample(
            &mut out,
            "openengage_import_jobs_total",
            &[
                ("source_type", source_type.as_str()),
                ("provider", provider.as_str()),
                ("dry_run", if *dry_run { "true" } else { "false" }),
                ("result", result.as_str()),
            ],
            *n as f64,
        );
    }

    let (
        rows_ok,
        rows_skipped,
        rows_errored,
        events_ingested,
        events_duplicate,
        events_filtered,
        profiles_created,
        profiles_matched,
        profiles_merged,
        profiles_quarantined,
        bytes,
    ) = snapshot.import_sums;
    header(
        &mut out,
        "openengage_import_rows_total",
        "Import rows by outcome",
        "counter",
    );
    for (outcome, n) in [
        ("ok", rows_ok),
        ("skipped", rows_skipped),
        ("errored", rows_errored),
    ] {
        sample(
            &mut out,
            "openengage_import_rows_total",
            &[("outcome", outcome)],
            n as f64,
        );
    }
    header(
        &mut out,
        "openengage_import_events_total",
        "Imported events by outcome",
        "counter",
    );
    for (outcome, n) in [
        ("ingested", events_ingested),
        ("duplicate", events_duplicate),
        ("filtered", events_filtered),
    ] {
        sample(
            &mut out,
            "openengage_import_events_total",
            &[("outcome", outcome)],
            n as f64,
        );
    }
    header(
        &mut out,
        "openengage_import_profiles_total",
        "Imported profiles by outcome",
        "counter",
    );
    for (outcome, n) in [
        ("created", profiles_created),
        ("matched", profiles_matched),
        ("merged", profiles_merged),
        ("quarantined", profiles_quarantined),
    ] {
        sample(
            &mut out,
            "openengage_import_profiles_total",
            &[("outcome", outcome)],
            n as f64,
        );
    }
    header(
        &mut out,
        "openengage_import_bytes_total",
        "Imported bytes",
        "counter",
    );
    sample(&mut out, "openengage_import_bytes_total", &[], bytes as f64);
    header(
        &mut out,
        "openengage_import_errors_total",
        "Import row errors by code",
        "counter",
    );
    for (code, n) in &snapshot.import_errors {
        sample(
            &mut out,
            "openengage_import_errors_total",
            &[("code", code)],
            *n as f64,
        );
    }
    header(
        &mut out,
        "openengage_import_active_jobs",
        "Active import jobs",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_import_active_jobs",
        &[],
        snapshot.import_active as f64,
    );
    empty_histogram(
        &mut out,
        "openengage_import_duration_seconds",
        "Import duration histogram",
    );
    header(
        &mut out,
        "openengage_import_parity_checks_total",
        "Import parity check results",
        "counter",
    );
    for (status, n) in &snapshot.import_parity {
        sample(
            &mut out,
            "openengage_import_parity_checks_total",
            &[("status", status)],
            *n as f64,
        );
    }

    // ---- compaction (STO-003) ----
    header(
        &mut out,
        "openengage_compaction_metrics_up",
        "1 when compaction metrics queries and configuration succeeded",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_compaction_metrics_up",
        &[],
        if snapshot.compaction_metrics_up {
            1.0
        } else {
            0.0
        },
    );
    write_compaction_job_durations(&mut out, &compaction_durations);
    const COMPACTION_JOB_KINDS: [&str; 4] = ["seal", "merge", "level", "reseal"];
    let mut compaction_jobs: HashMap<&str, (i64, i64)> = HashMap::new();
    for (kind, pending, dead) in &snapshot.compaction_jobs {
        compaction_jobs.insert(kind.as_str(), (*pending, *dead));
    }
    header(
        &mut out,
        "openengage_compaction_jobs_pending",
        "Active compaction jobs per kind",
        "gauge",
    );
    for kind in COMPACTION_JOB_KINDS {
        let pending = compaction_jobs.get(kind).map(|(p, _)| *p).unwrap_or(0);
        sample(
            &mut out,
            "openengage_compaction_jobs_pending",
            &[("kind", kind)],
            pending as f64,
        );
    }
    for (kind, (pending, _)) in &compaction_jobs {
        if !COMPACTION_JOB_KINDS.contains(kind) {
            sample(
                &mut out,
                "openengage_compaction_jobs_pending",
                &[("kind", kind)],
                *pending as f64,
            );
        }
    }
    header(
        &mut out,
        "openengage_compaction_jobs_dead",
        "Dead-lettered compaction jobs per kind",
        "gauge",
    );
    for kind in COMPACTION_JOB_KINDS {
        let dead = compaction_jobs.get(kind).map(|(_, d)| *d).unwrap_or(0);
        sample(
            &mut out,
            "openengage_compaction_jobs_dead",
            &[("kind", kind)],
            dead as f64,
        );
    }
    for (kind, (_, dead)) in &compaction_jobs {
        if !COMPACTION_JOB_KINDS.contains(kind) {
            sample(
                &mut out,
                "openengage_compaction_jobs_dead",
                &[("kind", kind)],
                *dead as f64,
            );
        }
    }
    header(
        &mut out,
        "openengage_compaction_jobs_failed_total",
        "Failed or dead compaction jobs by kind and reason",
        "counter",
    );
    for (kind, reason, n) in &snapshot.compaction_failed {
        sample(
            &mut out,
            "openengage_compaction_jobs_failed_total",
            &[("kind", kind), ("reason", reason)],
            *n as f64,
        );
    }
    header(
        &mut out,
        "openengage_compaction_windows_unsealed",
        "Closed event windows awaiting a seal",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_compaction_windows_unsealed",
        &[],
        snapshot.compaction_unsealed as f64,
    );
    header(
        &mut out,
        "openengage_compaction_lag_seconds",
        "Age of the oldest unsealed closed window",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_compaction_lag_seconds",
        &[],
        snapshot.compaction_lag,
    );
    header(
        &mut out,
        "openengage_blocks_by_level",
        "Ready event blocks per compaction level",
        "gauge",
    );
    let mut blocks_by_level: std::collections::BTreeMap<i16, i64> =
        std::collections::BTreeMap::new();
    blocks_by_level.insert(0, 0);
    for (level, n) in &snapshot.blocks_by_level {
        blocks_by_level.insert(*level, *n);
    }
    for (level, n) in &blocks_by_level {
        sample(
            &mut out,
            "openengage_blocks_by_level",
            &[("level", &level.to_string())],
            *n as f64,
        );
    }
    header(
        &mut out,
        "openengage_compaction_input_bytes_total",
        "Logical input bytes read by completed compaction jobs",
        "counter",
    );
    sample(
        &mut out,
        "openengage_compaction_input_bytes_total",
        &[],
        snapshot.compaction_input_bytes as f64,
    );
    header(
        &mut out,
        "openengage_compaction_output_bytes_total",
        "Compressed output bytes written by completed compaction jobs",
        "counter",
    );
    sample(
        &mut out,
        "openengage_compaction_output_bytes_total",
        &[],
        snapshot.compaction_output_bytes as f64,
    );
    header(
        &mut out,
        "openengage_compaction_wal_bytes_total",
        "WAL bytes attributed to completed compaction jobs",
        "counter",
    );
    sample(
        &mut out,
        "openengage_compaction_wal_bytes_total",
        &[],
        snapshot.compaction_wal_bytes as f64,
    );
    header(
        &mut out,
        "openengage_compaction_temp_bytes_peak",
        "Peak temporary bytes used by compaction jobs",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_compaction_temp_bytes_peak",
        &[],
        snapshot.compaction_temp_bytes_peak as f64,
    );
    header(
        &mut out,
        "openengage_compaction_read_amplification",
        "Compaction read amplification (bytes read / logical input)",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_compaction_read_amplification",
        &[],
        snapshot.compaction_read_amp,
    );
    header(
        &mut out,
        "openengage_compaction_write_amplification",
        "Compaction write amplification ((bytes written + WAL) / logical input)",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_compaction_write_amplification",
        &[],
        snapshot.compaction_write_amp,
    );
    header(
        &mut out,
        "openengage_compaction_headroom_bytes",
        "Free bytes on the compaction headroom filesystem",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_compaction_headroom_bytes",
        &[],
        snapshot.compaction_headroom_bytes as f64,
    );
    header(
        &mut out,
        "openengage_compaction_deferred_total",
        "Compaction job deferrals by reason",
        "counter",
    );
    let mut deferred: HashMap<&str, i64> = HashMap::new();
    for (reason, n) in &snapshot.compaction_deferred {
        deferred.insert(reason.as_str(), *n);
    }
    sample(
        &mut out,
        "openengage_compaction_deferred_total",
        &[("reason", "headroom")],
        *deferred.get("headroom").unwrap_or(&0) as f64,
    );
    for (reason, n) in &deferred {
        if *reason != "headroom" {
            sample(
                &mut out,
                "openengage_compaction_deferred_total",
                &[("reason", reason)],
                *n as f64,
            );
        }
    }
    header(
        &mut out,
        "openengage_compaction_amplification_ratio",
        "Compaction amplification ratio by kind",
        "gauge",
    );
    for (kind, value) in [
        ("read", snapshot.compaction_read_amp),
        ("write", snapshot.compaction_write_amp),
    ] {
        sample(
            &mut out,
            "openengage_compaction_amplification_ratio",
            &[("kind", kind)],
            value,
        );
    }
    header(
        &mut out,
        "openengage_reseal_total",
        "Completed late-event re-seal jobs",
        "counter",
    );
    sample(
        &mut out,
        "openengage_reseal_total",
        &[],
        snapshot.compaction_reseal_total as f64,
    );
    header(
        &mut out,
        "openengage_late_rows_uncompacted",
        "Late event rows awaiting re-seal",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_late_rows_uncompacted",
        &[],
        snapshot.compaction_late_rows_uncompacted as f64,
    );

    // ---- retention (STO-007) ----
    let class_names: Vec<&'static str> =
        DataClass::ALL.iter().map(|class| class.as_str()).collect();
    let pending: HashMap<&str, i64> = snapshot
        .retention_jobs_pending
        .iter()
        .map(|(class, n)| (class.as_str(), *n))
        .collect();
    header(
        &mut out,
        "openengage_retention_jobs_pending",
        "Active retention jobs per data class",
        "gauge",
    );
    for class in &class_names {
        sample(
            &mut out,
            "openengage_retention_jobs_pending",
            &[("data_class", class)],
            *pending.get(*class).unwrap_or(&0) as f64,
        );
    }
    for (class, n) in &snapshot.retention_jobs_pending {
        if !class_names.contains(&class.as_str()) {
            sample(
                &mut out,
                "openengage_retention_jobs_pending",
                &[("data_class", class)],
                *n as f64,
            );
        }
    }
    let deleted_rows: HashMap<&str, i64> = snapshot
        .retention_deleted_rows
        .iter()
        .map(|(class, n)| (class.as_str(), *n))
        .collect();
    header(
        &mut out,
        "openengage_retention_deleted_rows_total",
        "Rows removed by executed retention jobs per data class",
        "counter",
    );
    for class in &class_names {
        sample(
            &mut out,
            "openengage_retention_deleted_rows_total",
            &[("data_class", class)],
            *deleted_rows.get(*class).unwrap_or(&0) as f64,
        );
    }
    for (class, n) in &snapshot.retention_deleted_rows {
        if !class_names.contains(&class.as_str()) {
            sample(
                &mut out,
                "openengage_retention_deleted_rows_total",
                &[("data_class", class)],
                *n as f64,
            );
        }
    }
    let reclaimed_bytes: HashMap<&str, i64> = snapshot
        .retention_reclaimed_bytes
        .iter()
        .map(|(class, n)| (class.as_str(), *n))
        .collect();
    header(
        &mut out,
        "openengage_retention_reclaimed_bytes_total",
        "Bytes reclaimed by executed retention jobs per data class",
        "counter",
    );
    for class in &class_names {
        sample(
            &mut out,
            "openengage_retention_reclaimed_bytes_total",
            &[("data_class", class)],
            *reclaimed_bytes.get(*class).unwrap_or(&0) as f64,
        );
    }
    for (class, n) in &snapshot.retention_reclaimed_bytes {
        if !class_names.contains(&class.as_str()) {
            sample(
                &mut out,
                "openengage_retention_reclaimed_bytes_total",
                &[("data_class", class)],
                *n as f64,
            );
        }
    }
    header(
        &mut out,
        "openengage_retention_failed_total",
        "Failed or dead retention jobs by data class and reason",
        "counter",
    );
    for (class, reason, n) in &snapshot.retention_failed {
        sample(
            &mut out,
            "openengage_retention_failed_total",
            &[("data_class", class), ("reason", reason)],
            *n as f64,
        );
    }
    let lag_seconds: HashMap<&str, f64> = snapshot
        .retention_lag_seconds
        .iter()
        .map(|(class, seconds)| (class.as_str(), *seconds))
        .collect();
    header(
        &mut out,
        "openengage_retention_lag_seconds",
        "Age of the oldest unresolved retention window per data class",
        "gauge",
    );
    for class in &class_names {
        sample(
            &mut out,
            "openengage_retention_lag_seconds",
            &[("data_class", class)],
            *lag_seconds.get(*class).unwrap_or(&0.0),
        );
    }
    for (class, seconds) in &snapshot.retention_lag_seconds {
        if !class_names.contains(&class.as_str()) {
            sample(
                &mut out,
                "openengage_retention_lag_seconds",
                &[("data_class", class)],
                *seconds,
            );
        }
    }
    let dryrun_candidates: HashMap<&str, i64> = snapshot
        .retention_dryrun_candidates
        .iter()
        .map(|(class, n)| (class.as_str(), *n))
        .collect();
    header(
        &mut out,
        "openengage_retention_dryrun_candidates",
        "Candidates counted by the latest completed dry-run retention job",
        "gauge",
    );
    for class in &class_names {
        sample(
            &mut out,
            "openengage_retention_dryrun_candidates",
            &[("data_class", class)],
            *dryrun_candidates.get(*class).unwrap_or(&0) as f64,
        );
    }
    for (class, n) in &snapshot.retention_dryrun_candidates {
        if !class_names.contains(&class.as_str()) {
            sample(
                &mut out,
                "openengage_retention_dryrun_candidates",
                &[("data_class", class)],
                *n as f64,
            );
        }
    }
    header(
        &mut out,
        "openengage_retention_blocked_total",
        "Retention jobs completed while blocked per reason",
        "counter",
    );
    let blocked: HashMap<&str, i64> = snapshot
        .retention_blocked
        .iter()
        .map(|(reason, n)| (reason.as_str(), *n))
        .collect();
    for reason in blocked_reasons().iter().copied() {
        sample(
            &mut out,
            "openengage_retention_blocked_total",
            &[("reason", reason)],
            *blocked.get(reason).unwrap_or(&0) as f64,
        );
    }
    for (reason, n) in &snapshot.retention_blocked {
        if !blocked_reasons().contains(&reason.as_str()) {
            sample(
                &mut out,
                "openengage_retention_blocked_total",
                &[("reason", reason)],
                *n as f64,
            );
        }
    }
    // ---- compaction scheduler (LIFE-001) ----
    const COMPACTION_TASK_STATUSES: [&str; 5] = ["pending", "claimed", "done", "cancelled", "dead"];
    let mut task_counts: HashMap<&str, i64> = HashMap::new();
    for (status, n) in &snapshot.compaction_tasks {
        task_counts.insert(status.as_str(), *n);
    }
    header(
        &mut out,
        "openengage_compaction_tasks",
        "Compaction scheduler task rows by status",
        "gauge",
    );
    for status in COMPACTION_TASK_STATUSES {
        sample(
            &mut out,
            "openengage_compaction_tasks",
            &[("status", status)],
            *task_counts.get(status).unwrap_or(&0) as f64,
        );
    }
    for (status, n) in &task_counts {
        if !COMPACTION_TASK_STATUSES.contains(status) {
            sample(
                &mut out,
                "openengage_compaction_tasks",
                &[("status", status)],
                *n as f64,
            );
        }
    }
    header(
        &mut out,
        "openengage_compaction_scheduler_paused",
        "1 when the compaction scheduler is paused",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_compaction_scheduler_paused",
        &[],
        if snapshot.compaction_pause.paused {
            1.0
        } else {
            0.0
        },
    );
    header(
        &mut out,
        "openengage_compaction_paused",
        "Compaction scheduler pause reason (one-hot)",
        "gauge",
    );
    for reason in ["operator", "headroom", "probe_failure", "backpressure"] {
        let active = snapshot.compaction_pause.paused
            && snapshot
                .compaction_pause
                .reason
                .map(|value| value.as_str() == reason)
                .unwrap_or(false);
        sample(
            &mut out,
            "openengage_compaction_paused",
            &[("reason", reason)],
            if active { 1.0 } else { 0.0 },
        );
    }
    header(
        &mut out,
        "openengage_compaction_pause_duration_seconds",
        "Seconds the compaction scheduler has been paused",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_compaction_pause_duration_seconds",
        &[],
        snapshot.compaction_pause_duration_seconds,
    );
    const SCHEDULER_MODES: [&str; 2] = ["operator", "automatic"];
    let scheduler_metrics = &snapshot.compaction_scheduler_metrics;
    header(
        &mut out,
        "openengage_compaction_scheduler_paused_total",
        "Compaction scheduler pause events by mode",
        "counter",
    );
    for mode in SCHEDULER_MODES {
        let value = match mode {
            "operator" => scheduler_metrics.paused_operator,
            _ => scheduler_metrics.paused_automatic,
        };
        sample(
            &mut out,
            "openengage_compaction_scheduler_paused_total",
            &[("mode", mode)],
            value as f64,
        );
    }
    header(
        &mut out,
        "openengage_compaction_scheduler_resumed_total",
        "Compaction scheduler resume events by mode",
        "counter",
    );
    for mode in SCHEDULER_MODES {
        let value = match mode {
            "operator" => scheduler_metrics.resumed_operator,
            _ => scheduler_metrics.resumed_automatic,
        };
        sample(
            &mut out,
            "openengage_compaction_scheduler_resumed_total",
            &[("mode", mode)],
            value as f64,
        );
    }
    header(
        &mut out,
        "openengage_compaction_scheduler_tasks_total",
        "Compaction scheduler task lifecycle events",
        "counter",
    );
    for (outcome, value) in [
        ("scheduled", scheduler_metrics.scheduled),
        ("claimed", scheduler_metrics.claimed),
        ("completed", scheduler_metrics.completed),
        ("failed", scheduler_metrics.failed),
        ("deferred", scheduler_metrics.deferred),
        ("rate_limited", scheduler_metrics.rate_limited),
    ] {
        sample(
            &mut out,
            "openengage_compaction_scheduler_tasks_total",
            &[("outcome", outcome)],
            value as f64,
        );
    }
    header(
        &mut out,
        "openengage_compaction_scheduler_bytes_admitted_total",
        "Bytes admitted by the compaction scheduler rate limiter",
        "counter",
    );
    sample(
        &mut out,
        "openengage_compaction_scheduler_bytes_admitted_total",
        &[],
        scheduler_metrics.bytes_admitted as f64,
    );
    write_gauge(
        &mut out,
        "openengage_compaction_rate_limit_bytes_per_sec",
        "Configured compaction bytes/second rate limit",
        snapshot.compaction_max_bytes_per_sec as f64,
    );
    write_gauge(
        &mut out,
        "openengage_compaction_max_concurrent_jobs",
        "Configured maximum concurrent compaction jobs",
        snapshot.compaction_max_concurrent_jobs as f64,
    );
    write_gauge(
        &mut out,
        "openengage_compaction_max_blocks_per_task",
        "Configured maximum source blocks per compaction task",
        snapshot.compaction_max_blocks_per_task as f64,
    );
    write_gauge(
        &mut out,
        "openengage_compaction_headroom_reserve_bytes",
        "Configured absolute compaction headroom reserve floor in bytes",
        snapshot.compaction_headroom_reserve_bytes as f64,
    );
    write_gauge(
        &mut out,
        "openengage_compaction_headroom_effective_reserve_bytes",
        "Effective compaction headroom reserve (floor combined with fraction)",
        snapshot.compaction_effective_reserve_bytes as f64,
    );
    write_gauge(
        &mut out,
        "openengage_compaction_headroom_usable_bytes",
        "Usable bytes on the compaction headroom filesystem",
        snapshot.compaction_usable_bytes as f64,
    );
    header(
        &mut out,
        "openengage_compaction_fairness_picks_total",
        "Compaction scheduler picks per fairness bucket (window/level/kind)",
        "counter",
    );
    for (bucket, n) in &snapshot.compaction_fairness {
        sample(
            &mut out,
            "openengage_compaction_fairness_picks_total",
            &[("bucket", bucket)],
            *n as f64,
        );
    }

    // ---- errors & security counters ----
    write_registered_counters(
        &mut out,
        &counters,
        "openengage_failures_total",
        "Injected or observed failures by component and failure id",
    );
    write_registered_counters(
        &mut out,
        &counters,
        "openengage_http_errors_total",
        "HTTP error responses by bounded route class and status",
    );
    write_registered_counters(
        &mut out,
        &counters,
        "openengage_problem_responses_total",
        "Problem responses by bounded problem code",
    );
    write_counter_zero_filled(
        &mut out,
        &counters,
        "openengage_auth_throttled_total",
        "Authentication throttling decisions by bounded kind",
        &zero_single("kind", &["key_prefix", "ip"]),
    );
    write_registered_counters(
        &mut out,
        &counters,
        "openengage_auth_failures_total",
        "Authentication failures by bounded reason",
    );
    write_counter_zero_filled(
        &mut out,
        &counters,
        "openengage_audit_verification_failures_total",
        "Audit chain verification failures",
        &[vec![]],
    );

    // ---- role & pools ----
    header(
        &mut out,
        "openengage_role_info",
        "Configured process role",
        "gauge",
    );
    sample(
        &mut out,
        "openengage_role_info",
        &[("role", role.as_str())],
        1.0,
    );
    header(
        &mut out,
        "openengage_db_pool_autoscaled",
        "1 when all-in-one role pools were auto-scaled to fit OPENENGAGE_DB_MAX_CONNECTIONS",
        "gauge",
    );
    if let Some(svc) = svc {
        sample(
            &mut out,
            "openengage_db_pool_autoscaled",
            &[("role", svc.role.as_str())],
            if svc.resources.pools_autoscaled {
                1.0
            } else {
                0.0
            },
        );
    }
    header(
        &mut out,
        "openengage_db_pool_connections",
        "PostgreSQL pool connections by role and state",
        "gauge",
    );
    match svc {
        Some(svc) => {
            for (role, pool, max) in svc.active_pools() {
                let idle = pool.num_idle();
                let in_use = pool.size().saturating_sub(idle as u32);
                for (state, value) in [
                    ("idle", idle as f64),
                    ("in_use", in_use as f64),
                    ("max", max as f64),
                ] {
                    sample(
                        &mut out,
                        "openengage_db_pool_connections",
                        &[("role", role), ("state", state)],
                        value,
                    );
                }
            }
        }
        None => {
            for role in POOL_ROLES {
                for state in ["idle", "in_use", "max"] {
                    sample(
                        &mut out,
                        "openengage_db_pool_connections",
                        &[("role", role), ("state", state)],
                        0.0,
                    );
                }
            }
        }
    }

    out
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn metrics_cache_bounds_fresh_and_stale_snapshots() {
        let cache = MetricsCache::default();
        assert!(cache.fresh().await.is_none());
        assert!(cache.stale().await.is_none());
        assert!(cache.refresh_due().await);

        {
            let mut state = cache.state.write().await;
            state.rendered = Some((
                Instant::now() - DB_SNAPSHOT_TTL - Duration::from_secs(1),
                "recent snapshot".to_string(),
            ));
            state.attempted_at = Some(Instant::now() - DB_SNAPSHOT_TTL);
        }
        assert!(cache.fresh().await.is_none());
        assert_eq!(
            cache.stale().await.map(|snapshot| snapshot.body).as_deref(),
            Some("recent snapshot")
        );
        assert!(cache.refresh_due().await);

        cache.mark_attempt().await;
        assert!(!cache.refresh_due().await);
        {
            let mut state = cache.state.write().await;
            state.rendered = Some((
                Instant::now() - DB_SNAPSHOT_MAX_STALE - Duration::from_secs(1),
                "too old".to_string(),
            ));
        }
        assert!(cache.stale().await.is_none());
    }

    #[test]
    fn cached_metrics_exposition_marks_stale_snapshot_age() {
        let response = render_snapshot_response(CachedSnapshot {
            body: "openengage_db_up 1\n".to_string(),
            age: DB_SNAPSHOT_TTL + Duration::from_secs(2),
        });
        assert!(response.contains("openengage_metrics_snapshot_age_seconds 17.000"));
        assert!(response.contains("openengage_metrics_snapshot_stale 1"));
        assert!(response.contains("openengage_db_up 1\n"));
    }

    #[test]
    fn counter_and_histogram_rendering() {
        // Snapshot with a couple of DB-derived values, no live DB needed.
        let mut snap = DbSnapshot {
            db_up: true,
            dirty_pending: 3,
            dirty_oldest_age: 12.5,
            ..Default::default()
        };
        snap.jobs.push(("delivery.send".into(), 2, 1));
        snap.partitions.push(("events_p20261228".into(), 4096));
        snap.default_partition_rows = 2;
        snap.send_ledger
            .push(("email".into(), "delivered".into(), String::new(), 5));
        snap.integration_side_effects
            .push(("needs_review".into(), 2));
        snap.integration_side_effects_by_kind_provider.push((
            "channel_send".into(),
            "ses".into(),
            "processed".into(),
            4,
        ));
        snap.integration_attempts
            .push(("ses".into(), "processed".into(), 4));
        snap.integration_attempts
            .push(("ses".into(), "failed_retryable".into(), 1));
        snap.integration_retries.push(("ses".into(), 1));
        snap.integration_unknown_total.push(("ses".into(), 1));
        snap.integration_needs_review = 2;
        snap.integration_dlq_depth = 1;
        snap.integration_dispositions_pending = 3;
        snap.integration_disposition_lag_seconds = 90.5;
        snap.integration_due_lag_seconds = 12.25;
        snap.integration_lease_reclaims = 4;
        snap.integration_provider_error_rates
            .push(("ses".into(), 0.2));
        snap.integration_unknown_rate = 0.125;
        let mut buckets = vec![0; db::DISPATCH_ATTEMPT_BUCKETS.len()];
        buckets[2] = 3;
        buckets[7] = 4;
        snap.integration_dispatch_attempts
            .push(db::ProviderDispatchHistogram {
                provider_key: "ses".into(),
                buckets,
                sum_seconds: 2.4,
                count: 4,
            });
        snap.integration_recovery_queue = 2;
        snap.integration_stale_leases = 1;
        snap.integration_receipts = 7;
        snap.integration_open_attempts = 3;

        let strategy_counts = open_engage_engine::segments::plan_strategy_counts();
        let text = render_with(&snap);
        assert!(text.contains("openengage_build_info{version=\""));
        assert!(text.contains("openengage_db_up 1"));
        assert!(text.contains("openengage_segment_dirty_users_pending 3"));
        assert!(text.contains("openengage_segment_dirty_backlog_age_seconds 12.5"));
        assert!(text.contains("openengage_segment_window_due_pending 0"));
        assert!(text.contains("openengage_segment_freshness_violations 0"));
        assert!(text.contains("openengage_jobs_pending{kind=\"delivery.send\"} 2"));
        assert!(text.contains("openengage_jobs_dead{kind=\"delivery.send\"} 1"));
        // Zero-filled canonical kinds present too.
        assert!(text.contains("openengage_jobs_dead{kind=\"export.csv\"} 0"));
        assert!(
            text.contains("openengage_events_partition_bytes{partition=\"events_p20261228\"} 4096")
        );
        assert!(text.contains("openengage_events_default_partition_rows 2"));
        assert!(text.contains("openengage_send_ledger_total{channel=\"email\",status=\"delivered\",status_reason=\"\"} 5"));
        assert!(text.contains("openengage_erasure_duration_seconds_count{phase=\"full_saga\"} 0"));
        assert!(text.contains("openengage_import_active_jobs 0"));
        assert!(text.contains("openengage_integration_side_effects{status=\"needs_review\"} 2"));
        assert!(text.contains("openengage_integration_side_effects{status=\"pending\"} 0"));
        assert!(text.contains("openengage_integration_recovery_queue 2"));
        assert!(text.contains("openengage_integration_stale_leases 1"));
        assert!(text.contains("openengage_integration_receipts 7"));
        assert!(text.contains("openengage_integration_open_attempts 3"));
        assert!(text.contains(
            "openengage_side_effects_total{kind=\"channel_send\",provider=\"ses\",status=\"processed\"} 4"
        ));
        assert!(text.contains(
            "openengage_side_effect_attempts_total{outcome=\"failed_retryable\",provider=\"ses\"} 1"
        ));
        assert!(text.contains("openengage_side_effect_retries_total{provider=\"ses\"} 1"));
        assert!(text.contains("openengage_side_effects_unknown_total{provider=\"ses\"} 1"));
        assert!(text.contains("openengage_side_effects_needs_review 2"));
        assert!(text.contains("openengage_side_effects_dlq_depth 1"));
        assert!(text.contains("openengage_side_effects_dispositions_pending 3"));
        assert!(text.contains("openengage_side_effects_disposition_lag_seconds 90.5"));
        assert!(text.contains("openengage_side_effects_due_lag_seconds 12.25"));
        assert!(text.contains("openengage_leases_expired_total{role=\"side_effect\"} 4"));
        assert!(text.contains("openengage_side_effect_provider_error_rate{provider=\"ses\"} 0.2"));
        assert!(text.contains("openengage_side_effect_unknown_rate 0.125"));
        assert!(text.contains(
            "openengage_dispatch_attempt_duration_seconds_bucket{le=\"0.25\",provider=\"ses\"} 3"
        ));
        assert!(text.contains(
            "openengage_dispatch_attempt_duration_seconds_bucket{le=\"+Inf\",provider=\"ses\"} 4"
        ));
        assert!(
            text.contains("openengage_dispatch_attempt_duration_seconds_sum{provider=\"ses\"} 2.4")
        );
        assert!(
            text.contains("openengage_dispatch_attempt_duration_seconds_count{provider=\"ses\"} 4")
        );
        assert!(text.contains("# TYPE openengage_dispatch_attempt_duration_seconds histogram"));
        assert!(text.contains("# HELP openengage_segment_plan_strategy_total "));
        assert!(text.contains("# TYPE openengage_segment_plan_strategy_total counter"));
        for strategy in ["pg_sql", "columnar_scan", "bitmap", "projection"] {
            assert!(
                text.contains(&format!(
                    "openengage_segment_plan_strategy_total{{strategy=\"{strategy}\"}} {}",
                    strategy_counts.get(strategy).copied().unwrap_or(0)
                )),
                "missing strategy metric {strategy}: {text}"
            );
        }
        // Every family is preceded by HELP and TYPE.
        for line in text.lines().filter(|l| l.starts_with("# HELP ")) {
            assert!(line.len() > 8);
        }
    }

    #[test]
    fn in_process_counters_and_histograms_render() {
        record_ingest_request("metrics-test-endpoint", 200);
        record_ingest_events("metrics-test-endpoint", "accepted", 2);
        observe_ingest_ack(Duration::from_millis(80));
        observe_profile_read(Duration::from_millis(5));
        record_ingest_chunk(true, None, Duration::from_millis(12));
        record_ingest_chunk(
            false,
            Some("metrics-test-fallback"),
            Duration::from_millis(80),
        );
        record_ingest_outbox_rows(3);
        observe_compaction_job_duration("seal", "total", Duration::from_millis(120));
        let text = render_with(&DbSnapshot::default());
        assert!(
            text.contains("openengage_ingest_requests_total{endpoint=\"metrics-test-endpoint\",status=\"200\"} 1"),
            "{text}"
        );
        assert!(text.contains(
            "openengage_ingest_events_total{endpoint=\"metrics-test-endpoint\",result=\"accepted\"} 2"
        ));
        // Observed 80ms ack lands in the 0.1 bucket and +Inf, not 0.05.
        assert!(text.contains("openengage_ingest_ack_duration_seconds_bucket{le=\"0.1\"} 1"));
        assert!(text.contains("openengage_ingest_ack_duration_seconds_count 1"));
        assert!(text.contains("openengage_profile_read_duration_seconds_count 1"));
        assert!(text.contains("openengage_ingest_chunks_total{path=\"fast\"} 1"));
        assert!(text.contains("openengage_ingest_chunks_total{path=\"ordinary\"} 1"));
        assert!(text.contains(
            "openengage_ingest_fast_path_fallbacks_total{reason=\"metrics-test-fallback\"} 1"
        ));
        assert!(text.contains("openengage_ingest_outbox_rows_total 3"));
        assert!(text.contains("openengage_ingest_commit_duration_seconds_count 2"));
        assert!(text.contains(
            "openengage_compaction_job_duration_seconds_bucket{kind=\"seal\",le=\"0.25\",phase=\"total\"} 1"
        ));
        assert!(text.contains(
            "openengage_compaction_job_duration_seconds_count{kind=\"seal\",phase=\"total\"} 1"
        ));
        assert!(text.contains("openengage_db_up 0"));
    }

    #[test]
    fn label_values_are_escaped() {
        assert_eq!(
            label_string(&[("k", "a\"b\\c\nd")]),
            "{k=\"a\\\"b\\\\c\\nd\"}"
        );
        assert!(label_string(&[]).is_empty());
    }

    #[test]
    fn total_metrics_are_gauges_and_provider_labels_are_sanitized() {
        let mut snap = DbSnapshot {
            db_up: true,
            integration_lease_reclaims: 2,
            ..Default::default()
        };
        snap.integration_side_effects_by_kind_provider.push((
            "channel_send".into(),
            "user@example.com".into(),
            "processed".into(),
            1,
        ));
        snap.integration_side_effects_by_kind_provider.push((
            "channel_send".into(),
            "token=sk-secret".into(),
            "processed".into(),
            2,
        ));
        snap.integration_side_effects_by_kind_provider.push((
            "channel_send".into(),
            "ses".into(),
            "processed".into(),
            3,
        ));
        snap.integration_attempts
            .push(("user@example.com".into(), "processed".into(), 1));
        snap.integration_attempts
            .push(("ses".into(), "processed".into(), 3));
        snap.integration_retries
            .push(("user@example.com".into(), 1));
        snap.integration_retries.push(("token=sk-secret".into(), 2));
        snap.integration_unknown_total
            .push(("token=sk-secret".into(), 1));
        snap.integration_provider_error_rates
            .push(("user@example.com".into(), 0.1));
        snap.integration_provider_error_rates
            .push(("token=sk-secret".into(), 0.7));
        snap.provider_errors
            .push(("user@example.com".into(), "bounce".into(), 2));
        snap.provider_errors
            .push(("ses".into(), "bounce".into(), 1));
        snap.import_jobs.push((
            "csv".into(),
            "user@example.com".into(),
            false,
            "ok".into(),
            4,
        ));

        let text = render_with(&snap);
        for metric in [
            "openengage_side_effect_attempts_total",
            "openengage_side_effect_retries_total",
        ] {
            assert!(
                text.contains(&format!("# TYPE {metric} gauge")),
                "{metric} should be a gauge"
            );
        }
        for metric in [
            "openengage_side_effects_unknown_total",
            "openengage_leases_expired_total",
        ] {
            assert!(
                text.contains(&format!("# TYPE {metric} counter")),
                "{metric} should be a counter"
            );
        }
        for raw in ["user@example.com", "token=sk-secret"] {
            assert!(!text.contains(raw), "raw provider leaked: {raw}");
        }
        assert!(text.contains(
            "openengage_side_effects_total{kind=\"channel_send\",provider=\"redacted\",status=\"processed\"} 3"
        ));
        assert!(text.contains(
            "openengage_side_effect_attempts_total{outcome=\"processed\",provider=\"redacted\"} 1"
        ));
        assert!(text.contains("openengage_side_effect_retries_total{provider=\"redacted\"} 3"));
        assert!(
            text.contains("openengage_side_effect_provider_error_rate{provider=\"redacted\"} 0.7")
        );
        assert!(text.contains(
            "openengage_side_effects_total{kind=\"channel_send\",provider=\"ses\",status=\"processed\"} 3"
        ));
        assert!(
            text.contains(
                "openengage_provider_errors_total{kind=\"bounce\",provider=\"redacted\"} 2"
            )
        );
        assert!(text.contains(
            "openengage_import_jobs_total{dry_run=\"false\",provider=\"redacted\",result=\"ok\",source_type=\"csv\"} 4"
        ));
        assert!(text.contains("openengage_leases_expired_total{role=\"side_effect\"} 2"));
    }

    #[test]
    fn provider_label_cardinality_is_bounded() {
        let mut snap = DbSnapshot {
            db_up: true,
            ..Default::default()
        };
        for i in 0..150 {
            let provider = format!("provider-{i:03}");
            snap.integration_side_effects_by_kind_provider.push((
                "channel_send".into(),
                provider.clone(),
                "processed".into(),
                1,
            ));
            snap.integration_attempts
                .push((provider, "processed".into(), 1));
        }
        let text = render_with(&snap);
        let mut providers: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        let mut sum = 0_i64;
        for line in text
            .lines()
            .filter(|line| line.starts_with("openengage_side_effect_attempts_total{"))
        {
            let provider = line
                .split("provider=\"")
                .nth(1)
                .unwrap()
                .split('"')
                .next()
                .unwrap()
                .to_string();
            providers.insert(provider);
            sum += line.rsplit(' ').next().unwrap().parse::<i64>().unwrap();
        }
        assert_eq!(providers.len(), db::MAX_PROVIDER_LABEL_CARDINALITY);
        assert!(providers.contains(db::OTHER_PROVIDER_LABEL));
        assert_eq!(sum, 150);
    }

    #[test]
    fn compaction_metrics_render_values_and_zero_fill() {
        let mut snap = DbSnapshot {
            db_up: true,
            compaction_metrics_up: true,
            compaction_jobs: vec![("seal".into(), 3, 1)],
            compaction_failed: vec![("seal".into(), "compaction.reconciliation_failed".into(), 2)],
            compaction_unsealed: 4,
            compaction_lag: 90.5,
            blocks_by_level: vec![(0, 7), (2, 3)],
            compaction_input_bytes: 1000,
            compaction_output_bytes: 400,
            compaction_wal_bytes: 50,
            compaction_temp_bytes_peak: 25,
            compaction_read_amp: 1.4,
            compaction_write_amp: 0.45,
            compaction_headroom_bytes: 123456,
            compaction_deferred: vec![("headroom".into(), 2)],
            ..Default::default()
        };
        let text = render_with(&snap);
        assert!(text.contains("openengage_compaction_metrics_up 1"));
        assert!(text.contains("openengage_compaction_jobs_pending{kind=\"seal\"} 3"));
        assert!(text.contains("openengage_compaction_jobs_pending{kind=\"merge\"} 0"));
        assert!(text.contains("openengage_compaction_jobs_dead{kind=\"seal\"} 1"));
        assert!(
            text.contains("openengage_compaction_jobs_failed_total{kind=\"seal\",reason=\"compaction.reconciliation_failed\"} 2")
        );
        assert!(text.contains("openengage_compaction_windows_unsealed 4"));
        assert!(text.contains("openengage_compaction_lag_seconds 90.5"));
        assert!(text.contains("openengage_blocks_by_level{level=\"0\"} 7"));
        assert!(text.contains("openengage_blocks_by_level{level=\"2\"} 3"));
        assert!(text.contains("openengage_compaction_input_bytes_total 1000"));
        assert!(text.contains("openengage_compaction_output_bytes_total 400"));
        assert!(text.contains("openengage_compaction_wal_bytes_total 50"));
        assert!(text.contains("openengage_compaction_temp_bytes_peak 25"));
        assert!(text.contains("openengage_compaction_read_amplification 1.4"));
        assert!(text.contains("openengage_compaction_write_amplification 0.45"));
        assert!(text.contains("openengage_compaction_headroom_bytes 123456"));
        assert!(text.contains("openengage_compaction_deferred_total{reason=\"headroom\"} 2"));
        assert!(text.contains("openengage_reseal_total 0"));
        assert!(text.contains("openengage_late_rows_uncompacted 0"));

        let defaulted = render_with(&DbSnapshot::default());
        assert!(defaulted.contains("openengage_compaction_metrics_up 0"));
        let mut empty_compaction_histograms = String::new();
        write_compaction_job_durations(&mut empty_compaction_histograms, &BTreeMap::new());
        assert!(empty_compaction_histograms.contains(
            "openengage_compaction_job_duration_seconds_count{kind=\"seal\",phase=\"total\"} 0"
        ));
        assert!(defaulted.contains("openengage_compaction_jobs_pending{kind=\"seal\"} 0"));
        assert!(defaulted.contains("openengage_compaction_jobs_dead{kind=\"level\"} 0"));
        assert!(defaulted.contains("openengage_blocks_by_level{level=\"0\"} 0"));
        assert!(defaulted.contains("openengage_compaction_input_bytes_total 0"));
        assert!(defaulted.contains("openengage_compaction_headroom_bytes 0"));
        assert!(defaulted.contains("openengage_compaction_deferred_total{reason=\"headroom\"} 0"));
        // Populated snapshots without a zero-filled label still emit it.
        snap.compaction_deferred.clear();
        let cleared = render_with(&snap);
        assert!(cleared.contains("openengage_compaction_deferred_total{reason=\"headroom\"} 0"));
    }

    #[test]
    fn histogram_buckets_are_cumulative() {
        let mut h = Histogram::new(ACK_BUCKETS);
        h.observe(0.07);
        h.observe(0.2);
        assert_eq!(h.count, 2);
        assert_eq!(h.buckets[0], 0); // <= 0.05
        assert_eq!(h.buckets[1], 1); // <= 0.1
        assert_eq!(h.buckets[2], 1); // <= 0.15
        assert_eq!(h.buckets[3], 2); // <= 0.3
        assert!((h.sum - 0.27).abs() < 1e-9);
    }
}
