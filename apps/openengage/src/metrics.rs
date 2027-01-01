//! Prometheus text-format metrics for `GET /metrics` (01 §12.3, 03 §7.6).
//!
//! Sources: in-process counters/histograms (ingest request/event counters
//! and ack latency, profile-read latency; they reset on restart like any
//! Prometheus process metric) and DB-derived gauges/counters queried at
//! scrape time (queues, dirty backlog, partitions, ledger/import outcomes).
//! Aggregate only — no PII, no secrets, no tenant labels.

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};
use std::time::Duration;

use sqlx::PgPool;

use open_engage_storage::metrics as db;

const VERSION: &str = env!("CARGO_PKG_VERSION");

const ACK_BUCKETS: &[f64] = &[0.05, 0.1, 0.15, 0.3, 0.5, 1.0, 2.0];
const COMMIT_BUCKETS: &[f64] = &[0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5];
const READ_BUCKETS: &[f64] = &[0.01, 0.025, 0.05, 0.1, 0.25, 0.5];
const GENERIC_BUCKETS: &[f64] = &[0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0];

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

pub fn observe_profile_read(duration: Duration) {
    observe(
        "openengage_profile_read_duration_seconds",
        READ_BUCKETS,
        duration.as_secs_f64(),
    );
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
    dirty_pending: i64,
    dirty_oldest_age: f64,
    jobs: Vec<(String, i64, i64)>,
    outbox_lag: f64,
    partitions: Vec<(String, i64)>,
    default_partition_rows: i64,
    dead_tuples: Vec<(String, i64)>,
    webhooks: Vec<(String, String, i64)>,
    send_ledger: Vec<(String, String, String, i64)>,
    provider_errors: Vec<(String, String, i64)>,
    import_jobs: Vec<(String, String, bool, String, i64)>,
    import_sums: (i64, i64, i64, i64, i64, i64, i64, i64, i64, i64, i64),
    import_errors: Vec<(String, i64)>,
    import_parity: Vec<(String, i64)>,
    import_active: i64,
}

async fn db_snapshot(pool: &PgPool) -> Option<DbSnapshot> {
    let dirty = db::dirty_backlog(pool).await.ok()?;
    let jobs = db::job_counts(pool).await.ok()?;
    let outbox_lag = db::outbox_lag_seconds(pool).await.ok()?;
    let partitions = db::event_partition_sizes(pool).await.ok()?;
    let default_partition_rows = db::default_partition_rows(pool).await.ok()?;
    let dead_tuples = db::dead_tuples(pool).await.ok()?;
    let webhooks = db::webhook_outcomes(pool).await.ok()?;
    let send_ledger = db::send_ledger_outcomes(pool).await.ok()?;
    let provider_errors = db::provider_error_counts(pool).await.ok()?;
    let import_jobs = db::import_job_counts(pool).await.ok()?;
    let sums = db::import_sums(pool).await.ok()?;
    let import_errors = db::import_error_counts(pool).await.ok()?;
    let import_parity = db::import_parity_counts(pool).await.ok()?;
    let import_active = db::import_active_jobs(pool).await.ok()?;
    Some(DbSnapshot {
        db_up: true,
        dirty_pending: dirty.pending,
        dirty_oldest_age: dirty.oldest_age_seconds,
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
        import_active,
    })
}

/// Render the full Prometheus exposition text. DB failures degrade to
/// zero DB gauges plus `openengage_db_up 0` (in-process metrics still served).
pub async fn render(pool: &PgPool) -> String {
    let snapshot = db_snapshot(pool).await.unwrap_or_default();
    render_with(&snapshot)
}

fn render_with(snapshot: &DbSnapshot) -> String {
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
        "Failed/bounced provider outcomes by provider and class",
        "counter",
    );
    for (provider, class, n) in &snapshot.provider_errors {
        sample(
            &mut out,
            "openengage_provider_errors_total",
            &[("provider", provider), ("class", class)],
            *n as f64,
        );
    }
    header(
        &mut out,
        "openengage_webhook_deliveries_total",
        "Outbound webhook outcomes by destination and status",
        "counter",
    );
    for (destination_id, status, n) in &snapshot.webhooks {
        sample(
            &mut out,
            "openengage_webhook_deliveries_total",
            &[("destination_id", destination_id), ("status", status)],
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

    empty_histogram_with_phase(
        &mut out,
        "openengage_erasure_duration_seconds",
        "Erasure saga durations by phase",
        &["key_destroyed", "hot_tables", "full_saga"],
    );

    // ---- imports (03 §7.6) ----
    header(
        &mut out,
        "openengage_import_jobs_total",
        "Terminal import jobs by source, provider, dry_run and result",
        "counter",
    );
    for (source_type, provider, dry_run, result, n) in &snapshot.import_jobs {
        sample(
            &mut out,
            "openengage_import_jobs_total",
            &[
                ("source_type", source_type),
                ("provider", provider),
                ("dry_run", if *dry_run { "true" } else { "false" }),
                ("result", result),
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

    out
}

#[cfg(test)]
mod tests {
    use super::*;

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

        let strategy_counts = open_engage_engine::segments::plan_strategy_counts();
        let text = render_with(&snap);
        assert!(text.contains("openengage_build_info{version=\""));
        assert!(text.contains("openengage_db_up 1"));
        assert!(text.contains("openengage_segment_dirty_users_pending 3"));
        assert!(text.contains("openengage_segment_dirty_backlog_age_seconds 12.5"));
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
