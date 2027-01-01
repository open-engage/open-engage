//! Read-only aggregate queries backing `GET /metrics` (01 §12.3,
//! 03 §7.6). Every query is bounded and PII-free (ids/counts only).

use std::collections::{BTreeMap, BTreeSet, HashMap};

use sqlx::PgPool;

use crate::Result;

pub use crate::integration::normalize_provider_metric_label;

pub const MAX_PROVIDER_LABEL_CARDINALITY: usize = 100;
pub const OTHER_PROVIDER_LABEL: &str = "__other__";

/// Build a bounded raw-provider -> metric-label map. Durable provider keys are
/// preserved verbatim; dirty legacy values collapse to `redacted`, and beyond
/// 100 distinct labels the lexicographically last providers fold into
/// `__other__` so `/metrics` cardinality stays bounded.
pub fn bounded_provider_label_map(
    providers: impl IntoIterator<Item = String>,
) -> HashMap<String, String> {
    let providers: Vec<String> = providers.into_iter().collect();
    let normalized: BTreeSet<String> = providers
        .iter()
        .map(|provider| normalize_provider_metric_label(provider))
        .collect();
    let keep_labels: BTreeSet<String> = if normalized.len() <= MAX_PROVIDER_LABEL_CARDINALITY {
        normalized
    } else {
        normalized
            .into_iter()
            .take(MAX_PROVIDER_LABEL_CARDINALITY.saturating_sub(1))
            .collect()
    };
    providers
        .into_iter()
        .map(|provider| {
            let label = normalize_provider_metric_label(&provider);
            let bounded = if keep_labels.contains(&label) {
                label
            } else {
                OTHER_PROVIDER_LABEL.to_string()
            };
            (provider, bounded)
        })
        .collect()
}

fn provider_label(map: &HashMap<String, String>, provider: &str) -> String {
    map.get(provider)
        .cloned()
        .unwrap_or_else(|| normalize_provider_metric_label(provider))
}

#[derive(Default)]
pub struct DirtyBacklog {
    pub pending: i64,
    pub oldest_age_seconds: f64,
}

pub async fn dirty_backlog(pool: &PgPool) -> Result<DirtyBacklog> {
    let row: (i64, f64) = sqlx::query_as(
        "SELECT (legacy.n + tasks.n)::bigint, \
                GREATEST(COALESCE(EXTRACT(EPOCH FROM (clock_timestamp() \
                  - LEAST(legacy.min_due, tasks.min_due))), 0), 0)::float8 \
           FROM (SELECT count(*) AS n, min(due_at) AS min_due \
                   FROM segments.segment_dirty_users) legacy, \
                (SELECT count(*) AS n, min(due_at) AS min_due \
                   FROM ops.tasks \
                  WHERE kind = 'segment.dirty_user' \
                    AND status IN ('pending', 'claimed')) tasks",
    )
    .fetch_one(pool)
    .await?;
    Ok(DirtyBacklog {
        pending: row.0,
        oldest_age_seconds: row.1,
    })
}

#[derive(Default)]
pub struct WindowDueBacklog {
    pub pending: i64,
    pub scheduled: i64,
    pub oldest_age_seconds: f64,
}

/// Rolling-window due rows: overdue (`pending`), future (`scheduled`) and the
/// age of the oldest overdue row (0 when none are due).
pub async fn window_due_backlog(pool: &PgPool) -> Result<WindowDueBacklog> {
    let row: (i64, i64, f64) = sqlx::query_as(
        "SELECT count(*) FILTER (WHERE due_at <= clock_timestamp())::bigint, \
                count(*) FILTER (WHERE due_at > clock_timestamp())::bigint, \
                GREATEST(COALESCE(EXTRACT(EPOCH FROM (clock_timestamp() \
                  - min(due_at) FILTER (WHERE due_at <= clock_timestamp()))), 0), 0)::float8 \
           FROM segments.segment_window_due WHERE due_at IS NOT NULL",
    )
    .fetch_one(pool)
    .await?;
    Ok(WindowDueBacklog {
        pending: row.0,
        scheduled: row.1,
        oldest_age_seconds: row.2,
    })
}

#[derive(Default)]
pub struct SegmentFreshness {
    pub freshness_violations: i64,
    pub max_lag_seconds: f64,
    pub drift_users: i64,
    pub stale_versions: i64,
}

/// Honest per-segment freshness against each segment's `freshness_slo`, plus
/// reconcile drift from the latest completed run and stale-version rejections
/// still behind the current rule version.
pub async fn segment_freshness(pool: &PgPool) -> Result<SegmentFreshness> {
    let row: (i64, f64, i64, i64) = sqlx::query_as(
        "SELECT \
           (SELECT count(*) FROM segments.segment_defs \
             WHERE kind='dynamic' AND membership_origin='dynamic' AND status='active' \
               AND (evaluated_at IS NULL \
                    OR clock_timestamp() - evaluated_at > freshness_slo))::bigint, \
           (SELECT GREATEST(COALESCE(EXTRACT(EPOCH FROM (clock_timestamp() \
                - max(evaluated_at))), 0), 0)::float8 \
              FROM segments.segment_defs \
             WHERE kind='dynamic' AND membership_origin='dynamic' AND status='active'), \
           (SELECT COALESCE(SUM(r.members_added + r.members_removed), 0)::bigint FROM ( \
              SELECT DISTINCT ON (segment_id) members_added, members_removed \
                FROM segments.segment_runs \
               WHERE run_type='reconcile' AND status='completed' \
               ORDER BY segment_id, completed_at DESC NULLS LAST, run_id DESC \
            ) r), \
           (SELECT count(*) FROM segments.segment_runs r \
              JOIN segments.segment_defs d ON d.segment_id = r.segment_id \
             WHERE r.run_type='reconcile' AND r.status='failed' \
               AND r.error='superseded_by_newer_rule_version' \
               AND r.rule_version < d.rule_version AND d.status='active')::bigint",
    )
    .fetch_one(pool)
    .await?;
    Ok(SegmentFreshness {
        freshness_violations: row.0,
        max_lag_seconds: row.1,
        drift_users: row.2,
        stale_versions: row.3,
    })
}

/// (kind, pending_count, dead_count). Pending = queued/failed/in-flight.
pub async fn job_counts(pool: &PgPool) -> Result<Vec<(String, i64, i64)>> {
    let rows: Vec<(String, i64, i64)> = sqlx::query_as(
        "SELECT kind, \
                count(*) FILTER (WHERE status IN ('pending', 'failed', 'processing'))::bigint, \
                count(*) FILTER (WHERE status = 'dead')::bigint \
           FROM delivery.jobs GROUP BY kind ORDER BY kind",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// Age (seconds) of the oldest pending/failed delivery job or outbound
/// webhook event (0 when the queues are empty).
pub async fn outbox_lag_seconds(pool: &PgPool) -> Result<f64> {
    let (lag,): (f64,) = sqlx::query_as(
        "SELECT GREATEST( \
            COALESCE((SELECT EXTRACT(EPOCH FROM (clock_timestamp() - min(due_at)))::float8 \
                        FROM delivery.jobs WHERE status IN ('pending', 'failed')), 0), \
            COALESCE((SELECT EXTRACT(EPOCH FROM (clock_timestamp() - min(due_at)))::float8 \
                        FROM delivery.outbound_webhook_events WHERE status IN ('pending', 'failed')), 0), \
            0)",
    )
    .fetch_one(pool)
    .await?;
    Ok(lag)
}

/// (partition_name, total_bytes) for the daily `events` leaf partitions.
pub async fn event_partition_sizes(pool: &PgPool) -> Result<Vec<(String, i64)>> {
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT c.relname, pg_total_relation_size(c.oid)::bigint \
           FROM pg_class c \
           JOIN pg_namespace n ON n.oid = c.relnamespace \
           JOIN pg_inherits i ON i.inhrelid = c.oid \
          WHERE i.inhparent = 'events.events'::regclass \
            AND n.nspname = 'events' \
            AND c.relname ~ '^events_p[0-9]{8}$' \
          ORDER BY c.relname",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// Rows currently stranded in the `events_default` safety partition (alert > 0).
pub async fn default_partition_rows(pool: &PgPool) -> Result<i64> {
    let (rows,): (i64,) = sqlx::query_as("SELECT count(*)::bigint FROM events.events_default")
        .fetch_one(pool)
        .await?;
    Ok(rows)
}

/// Dead tuples per user table in the application schemas.
pub async fn dead_tuples(pool: &PgPool) -> Result<Vec<(String, i64)>> {
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT relname, n_dead_tup::bigint FROM pg_stat_user_tables \
          WHERE schemaname IN ('app', 'identity', 'events', 'segments', 'journeys', 'delivery', 'analytics', 'integration') \
            AND n_dead_tup > 0 \
          ORDER BY n_dead_tup DESC, relname LIMIT 50",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// (status, count) for outbound webhook deliveries. Status is a bounded
/// enum; destination ids are deliberately not exported as labels.
pub async fn webhook_outcomes(pool: &PgPool) -> Result<Vec<(String, i64)>> {
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT status, count(*)::bigint \
           FROM delivery.outbound_webhook_events GROUP BY status ORDER BY status",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// (channel, status, status_reason, count) for the send ledger.
pub async fn send_ledger_outcomes(pool: &PgPool) -> Result<Vec<(String, String, String, i64)>> {
    let rows: Vec<(String, String, String, i64)> = sqlx::query_as(
        "SELECT channel, status, COALESCE(status_reason, ''), count(*)::bigint \
           FROM delivery.send_ledger GROUP BY channel, status, COALESCE(status_reason, '') \
          ORDER BY channel, status, 3",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// Buckets for `openengage_dispatch_attempt_duration_seconds`.
pub const DISPATCH_ATTEMPT_BUCKETS: [f64; 10] =
    [0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0];

#[derive(Debug, Clone, Default, PartialEq)]
pub struct ProviderDispatchHistogram {
    pub provider_key: String,
    /// Cumulative bucket counts, same order as [`DISPATCH_ATTEMPT_BUCKETS`].
    pub buckets: Vec<i64>,
    pub sum_seconds: f64,
    pub count: i64,
}

/// Bounded, PII-free snapshot of the unified side-effect ledger for operational
/// metrics and alerting.
#[derive(Default)]
pub struct IntegrationLedgerMetrics {
    pub side_effects_by_status: Vec<(String, i64)>,
    pub side_effects_by_kind_provider_status: Vec<(String, String, String, i64)>,
    pub attempts_by_provider_outcome: Vec<(String, String, i64)>,
    pub retries_by_provider: Vec<(String, i64)>,
    pub unknown_total_by_provider: Vec<(String, i64)>,
    pub needs_review: i64,
    pub dlq_depth: i64,
    pub dispositions_pending: i64,
    pub disposition_lag_seconds: f64,
    pub due_lag_seconds: f64,
    pub lease_reclaims: i64,
    pub provider_error_rates: Vec<(String, f64)>,
    pub unknown_outcome_rate: f64,
    pub dispatch_attempts: Vec<ProviderDispatchHistogram>,
    pub recovery_queue: i64,
    pub stale_leases: i64,
    pub receipts: i64,
    pub open_attempts: i64,
}

pub async fn integration_ledger_metrics(pool: &PgPool) -> Result<IntegrationLedgerMetrics> {
    let side_effects_by_status: Vec<(String, i64)> = sqlx::query_as(
        "SELECT status, count(*)::bigint FROM integration.side_effects \
          GROUP BY status ORDER BY status",
    )
    .fetch_all(pool)
    .await?;
    let raw_side_effects: Vec<(String, String, String, i64)> = sqlx::query_as(
        "SELECT kind, provider_key, status, count(*)::bigint \
           FROM integration.side_effects \
          GROUP BY kind, provider_key, status \
          ORDER BY kind, provider_key, status",
    )
    .fetch_all(pool)
    .await?;
    let raw_attempts: Vec<(String, String, i64)> = sqlx::query_as(
        "SELECT s.provider_key, a.outcome, count(*)::bigint \
           FROM integration.attempts a \
           JOIN integration.side_effects s ON s.side_effect_id = a.side_effect_id \
          GROUP BY s.provider_key, a.outcome \
          ORDER BY s.provider_key, a.outcome",
    )
    .fetch_all(pool)
    .await?;
    let raw_retries: Vec<(String, i64)> = sqlx::query_as(
        "SELECT s.provider_key, count(*)::bigint \
           FROM integration.attempts a \
           JOIN integration.side_effects s ON s.side_effect_id = a.side_effect_id \
          WHERE a.attempt_no > 1 \
          GROUP BY s.provider_key ORDER BY s.provider_key",
    )
    .fetch_all(pool)
    .await?;
    let raw_unknown: Vec<(String, i64)> = sqlx::query_as(
        "SELECT s.provider_key, count(*)::bigint \
           FROM integration.attempts a \
           JOIN integration.side_effects s ON s.side_effect_id = a.side_effect_id \
          WHERE a.outcome = 'ambiguous' \
          GROUP BY s.provider_key ORDER BY s.provider_key",
    )
    .fetch_all(pool)
    .await?;
    let raw_error_counts: Vec<(String, i64, i64)> = sqlx::query_as(
        "SELECT s.provider_key, \
                (count(*) FILTER (WHERE a.outcome IN \
                    ('failed_retryable', 'failed_permanent', 'ambiguous')))::bigint, \
                count(*)::bigint \
           FROM integration.attempts a \
           JOIN integration.side_effects s ON s.side_effect_id = a.side_effect_id \
          GROUP BY s.provider_key ORDER BY s.provider_key",
    )
    .fetch_all(pool)
    .await?;
    let (
        recovery_queue,
        stale_leases,
        receipts,
        open_attempts,
        needs_review,
        dispositions_pending,
        disposition_lag_seconds,
        due_lag_seconds,
        lease_reclaims,
        dlq_depth,
    ): (i64, i64, i64, i64, i64, i64, f64, f64, i64, i64) = sqlx::query_as(
        "SELECT \
            (SELECT count(*)::bigint FROM integration.side_effects \
              WHERE status IN ('unknown', 'needs_review')), \
            (SELECT count(*)::bigint FROM integration.side_effects \
              WHERE status IN ('claimed', 'in_flight') AND lease_until < now()), \
            (SELECT count(*)::bigint FROM integration.receipts), \
            (SELECT count(*)::bigint FROM integration.attempts \
              WHERE outcome = 'dispatching'), \
            (SELECT count(*)::bigint FROM integration.side_effects \
              WHERE status = 'needs_review'), \
            (SELECT count(*)::bigint FROM integration.side_effects s \
              WHERE s.status IN ('unknown', 'needs_review', 'failed') \
                AND NOT EXISTS (SELECT 1 FROM integration.dispositions d \
                                WHERE d.side_effect_id = s.side_effect_id)), \
            (SELECT COALESCE(EXTRACT(EPOCH FROM max(now() - s.updated_at)), 0)::double precision \
               FROM integration.side_effects s \
              WHERE s.status IN ('unknown', 'needs_review', 'failed') \
                AND NOT EXISTS (SELECT 1 FROM integration.dispositions d \
                                WHERE d.side_effect_id = s.side_effect_id)), \
            (SELECT COALESCE(EXTRACT(EPOCH FROM max(now() - due_at)), 0)::double precision \
               FROM integration.side_effects \
              WHERE status = 'pending' AND due_at < now()), \
            (SELECT count(*)::bigint FROM integration.attempts \
              WHERE error_code IN ('lease_expired_ambiguous', 'lease_expired_before_dispatch')), \
            (SELECT count(*)::bigint FROM integration.side_effects \
              WHERE status = 'failed')",
    )
    .fetch_one(pool)
    .await?;
    let unknown_outcome_rate: f64 = sqlx::query_scalar(
        "SELECT COALESCE( \
            (count(*) FILTER (WHERE outcome = 'ambiguous'))::double precision \
                / NULLIF(count(*), 0), 0) \
           FROM integration.attempts",
    )
    .fetch_one(pool)
    .await?;
    let bucket_rows: Vec<(String, f64, i64)> = sqlx::query_as(
        "WITH durations AS ( \
             SELECT s.provider_key, \
                    EXTRACT(EPOCH FROM (a.finished_at - a.started_at))::double precision AS secs \
               FROM integration.attempts a \
               JOIN integration.side_effects s ON s.side_effect_id = a.side_effect_id \
              WHERE a.finished_at IS NOT NULL \
         ), bounds AS ( \
             SELECT unnest($1::double precision[]) AS le \
         ) \
         SELECT d.provider_key, b.le, count(*)::bigint \
           FROM durations d CROSS JOIN bounds b \
          WHERE d.secs <= b.le \
          GROUP BY d.provider_key, b.le \
          ORDER BY d.provider_key, b.le",
    )
    .bind(DISPATCH_ATTEMPT_BUCKETS.to_vec())
    .fetch_all(pool)
    .await?;
    let duration_totals: Vec<(String, f64, i64)> = sqlx::query_as(
        "SELECT s.provider_key, \
                COALESCE(sum(EXTRACT(EPOCH FROM (a.finished_at - a.started_at))), 0)::double precision, \
                count(*)::bigint \
           FROM integration.attempts a \
           JOIN integration.side_effects s ON s.side_effect_id = a.side_effect_id \
          WHERE a.finished_at IS NOT NULL \
          GROUP BY s.provider_key ORDER BY s.provider_key",
    )
    .fetch_all(pool)
    .await?;

    let mut providers: Vec<String> = Vec::new();
    providers.extend(raw_side_effects.iter().map(|(_, p, _, _)| p.clone()));
    providers.extend(raw_attempts.iter().map(|(p, _, _)| p.clone()));
    providers.extend(raw_retries.iter().map(|(p, _)| p.clone()));
    providers.extend(raw_unknown.iter().map(|(p, _)| p.clone()));
    providers.extend(raw_error_counts.iter().map(|(p, _, _)| p.clone()));
    providers.extend(bucket_rows.iter().map(|(p, _, _)| p.clone()));
    providers.extend(duration_totals.iter().map(|(p, _, _)| p.clone()));
    let labels = bounded_provider_label_map(providers);

    let mut side_effects_merged: BTreeMap<(String, String, String), i64> = BTreeMap::new();
    for (kind, provider, status, count) in raw_side_effects {
        *side_effects_merged
            .entry((kind, provider_label(&labels, &provider), status))
            .or_insert(0) += count;
    }
    let side_effects_by_kind_provider_status: Vec<(String, String, String, i64)> =
        side_effects_merged
            .into_iter()
            .map(|((kind, provider, status), count)| (kind, provider, status, count))
            .collect();
    let mut attempts_merged: BTreeMap<(String, String), i64> = BTreeMap::new();
    for (provider, outcome, count) in raw_attempts {
        *attempts_merged
            .entry((provider_label(&labels, &provider), outcome))
            .or_insert(0) += count;
    }
    let attempts_by_provider_outcome: Vec<(String, String, i64)> = attempts_merged
        .into_iter()
        .map(|((provider, outcome), count)| (provider, outcome, count))
        .collect();
    let mut retries_merged: BTreeMap<String, i64> = BTreeMap::new();
    for (provider, count) in raw_retries {
        *retries_merged
            .entry(provider_label(&labels, &provider))
            .or_insert(0) += count;
    }
    let retries_by_provider: Vec<(String, i64)> = retries_merged.into_iter().collect();
    let mut unknown_merged: BTreeMap<String, i64> = BTreeMap::new();
    for (provider, count) in raw_unknown {
        *unknown_merged
            .entry(provider_label(&labels, &provider))
            .or_insert(0) += count;
    }
    let unknown_total_by_provider: Vec<(String, i64)> = unknown_merged.into_iter().collect();
    let mut errors_merged: BTreeMap<String, (i64, i64)> = BTreeMap::new();
    for (provider, error_count, total_count) in raw_error_counts {
        let entry = errors_merged
            .entry(provider_label(&labels, &provider))
            .or_insert((0, 0));
        entry.0 += error_count;
        entry.1 += total_count;
    }
    let provider_error_rates: Vec<(String, f64)> = errors_merged
        .into_iter()
        .filter_map(|(provider, (errors, total))| {
            (total > 0).then(|| (provider, errors as f64 / total as f64))
        })
        .collect();
    let mut histograms: BTreeMap<String, ProviderDispatchHistogram> = BTreeMap::new();
    for (provider, sum_seconds, count) in duration_totals {
        let label = provider_label(&labels, &provider);
        let entry = histograms
            .entry(label.clone())
            .or_insert_with(|| ProviderDispatchHistogram {
                provider_key: label,
                buckets: vec![0; DISPATCH_ATTEMPT_BUCKETS.len()],
                sum_seconds: 0.0,
                count: 0,
            });
        entry.sum_seconds += sum_seconds;
        entry.count += count;
    }
    for (provider, le, count) in bucket_rows {
        let label = provider_label(&labels, &provider);
        let entry = histograms
            .entry(label.clone())
            .or_insert_with(|| ProviderDispatchHistogram {
                provider_key: label,
                buckets: vec![0; DISPATCH_ATTEMPT_BUCKETS.len()],
                sum_seconds: 0.0,
                count: 0,
            });
        if let Some(index) = DISPATCH_ATTEMPT_BUCKETS
            .iter()
            .position(|bound| (bound - le).abs() < 1e-9)
        {
            entry.buckets[index] += count;
        }
    }
    let histograms: Vec<ProviderDispatchHistogram> = histograms.into_values().collect();
    Ok(IntegrationLedgerMetrics {
        side_effects_by_status,
        side_effects_by_kind_provider_status,
        attempts_by_provider_outcome,
        retries_by_provider,
        unknown_total_by_provider,
        needs_review,
        dlq_depth,
        dispositions_pending,
        disposition_lag_seconds,
        due_lag_seconds,
        lease_reclaims,
        provider_error_rates,
        unknown_outcome_rate,
        dispatch_attempts: histograms,
        recovery_queue,
        stale_leases,
        receipts,
        open_attempts,
    })
}

/// (provider, class, count) for failed/bounced provider outcomes.
pub async fn provider_error_counts(pool: &PgPool) -> Result<Vec<(String, String, i64)>> {
    let rows: Vec<(String, String, i64)> = sqlx::query_as(
        "SELECT provider, COALESCE(status_reason, 'unknown'), count(*)::bigint \
           FROM delivery.send_ledger WHERE status IN ('failed', 'bounced') \
          GROUP BY provider, COALESCE(status_reason, 'unknown') \
          ORDER BY provider, 2",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// (source_type, provider, dry_run, result_state, count) for terminal imports.
pub async fn import_job_counts(pool: &PgPool) -> Result<Vec<(String, String, bool, String, i64)>> {
    let rows: Vec<(String, String, bool, String, i64)> = sqlx::query_as(
        "SELECT source_type, provider, dry_run, state, count(*)::bigint \
           FROM app.import_jobs WHERE state IN ('completed', 'failed', 'cancelled') \
          GROUP BY source_type, provider, dry_run, state \
          ORDER BY source_type, provider, dry_run, state",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

#[derive(Default)]
pub struct ImportSums {
    pub rows_ok: i64,
    pub rows_skipped: i64,
    pub rows_errored: i64,
    pub events_ingested: i64,
    pub events_duplicate: i64,
    pub events_filtered: i64,
    pub profiles_created: i64,
    pub profiles_matched: i64,
    pub profiles_merged: i64,
    pub profiles_quarantined: i64,
    pub bytes_processed: i64,
}

pub async fn import_sums(pool: &PgPool) -> Result<ImportSums> {
    let row: (i64, i64, i64, i64, i64, i64, i64, i64, i64, i64, i64) = sqlx::query_as(
        "SELECT COALESCE(SUM(rows_ok), 0)::bigint, COALESCE(SUM(rows_skipped), 0)::bigint, \
                COALESCE(SUM(rows_errored), 0)::bigint, COALESCE(SUM(events_ingested), 0)::bigint, \
                COALESCE(SUM(events_duplicate), 0)::bigint, COALESCE(SUM(events_filtered), 0)::bigint, \
                COALESCE(SUM(profiles_created), 0)::bigint, COALESCE(SUM(profiles_matched), 0)::bigint, \
                COALESCE(SUM(profiles_merged), 0)::bigint, COALESCE(SUM(profiles_quarantined), 0)::bigint, \
                COALESCE(SUM(bytes_processed), 0)::bigint \
           FROM app.import_jobs",
    )
    .fetch_one(pool)
    .await?;
    Ok(ImportSums {
        rows_ok: row.0,
        rows_skipped: row.1,
        rows_errored: row.2,
        events_ingested: row.3,
        events_duplicate: row.4,
        events_filtered: row.5,
        profiles_created: row.6,
        profiles_matched: row.7,
        profiles_merged: row.8,
        profiles_quarantined: row.9,
        bytes_processed: row.10,
    })
}

/// (error_code, count) summed across all import jobs.
pub async fn import_error_counts(pool: &PgPool) -> Result<Vec<(String, i64)>> {
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT e.key, COALESCE(SUM(e.value::bigint), 0)::bigint \
           FROM app.import_jobs j, LATERAL jsonb_each_text(j.errors_by_code) AS e(key, value) \
          WHERE e.value ~ '^[0-9]+$' \
          GROUP BY e.key ORDER BY e.key",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// (parity_status, count) over jobs that have a parity result.
pub async fn import_parity_counts(pool: &PgPool) -> Result<Vec<(String, i64)>> {
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT parity_status, count(*)::bigint FROM app.import_jobs \
          WHERE parity_status IS NOT NULL GROUP BY parity_status ORDER BY parity_status",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

pub async fn import_active_jobs(pool: &PgPool) -> Result<i64> {
    let (n,): (i64,) = sqlx::query_as(
        "SELECT count(*)::bigint FROM app.import_jobs WHERE state IN ('pending', 'running')",
    )
    .fetch_one(pool)
    .await?;
    Ok(n)
}

/// (kind, pending_count, dead_count) for compaction jobs.
pub async fn compaction_job_counts(pool: &PgPool) -> Result<Vec<(String, i64, i64)>> {
    let rows: Vec<(String, i64, i64)> = sqlx::query_as(
        "SELECT kind, \
                count(*) FILTER (WHERE status IN ('pending', 'claimed', 'building', \
                                                  'verified', 'manifest_committed', \
                                                  'cleanup_pending', 'failed'))::bigint, \
                count(*) FILTER (WHERE status = 'dead')::bigint \
           FROM ops.compaction_jobs GROUP BY kind ORDER BY kind",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// (kind, last_error, count) for failed/dead compaction jobs.
pub async fn compaction_failed_counts(pool: &PgPool) -> Result<Vec<(String, String, i64)>> {
    let rows: Vec<(String, String, i64)> = sqlx::query_as(
        "SELECT kind, COALESCE(NULLIF(last_error, ''), 'unknown'), count(*)::bigint \
           FROM ops.compaction_jobs WHERE status IN ('failed', 'dead') \
          GROUP BY kind, COALESCE(NULLIF(last_error, ''), 'unknown') \
          ORDER BY kind, 2",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// (unsealed_closed_window_count, lag_seconds) for aligned windows of `width_seconds`.
pub async fn compaction_window_stats(pool: &PgPool, width_seconds: i64) -> Result<(i64, f64)> {
    let now = chrono::Utc::now();
    let windows =
        crate::compaction::collect_unsealed_windows(pool, width_seconds, now, 10_000, false)
            .await?;
    let count = windows.len() as i64;
    let lag_seconds = windows
        .iter()
        .map(|(_, window_end)| *window_end)
        .min()
        .map(|earliest_end| {
            let micros = (now - earliest_end).num_microseconds().unwrap_or(0);
            (micros as f64 / 1_000_000.0).max(0.0)
        })
        .unwrap_or(0.0);
    Ok((count, lag_seconds))
}

/// (level, ready_block_count) over ready compaction blocks.
pub async fn compaction_block_counts_by_level(pool: &PgPool) -> Result<Vec<(i16, i64)>> {
    let rows: Vec<(i16, i64)> = sqlx::query_as(
        "SELECT level, count(*)::bigint FROM events.event_blocks \
          WHERE state = 'ready' GROUP BY level ORDER BY level",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

#[derive(Default)]
pub struct CompactionAmplification {
    pub input_bytes: i64,
    pub output_bytes: i64,
    pub wal_bytes: i64,
    pub temp_bytes_peak: i64,
    pub read_amplification: f64,
    pub write_amplification: f64,
}

/// Amplification counters summed over completed compaction jobs (all kinds).
pub async fn compaction_amplification(pool: &PgPool) -> Result<CompactionAmplification> {
    let (input, output, wal, temp, read_bytes): (i64, i64, i64, i64, i64) = sqlx::query_as(
        "SELECT COALESCE(SUM((result->>'logical_input_bytes')::bigint), 0)::bigint, \
                COALESCE(SUM((result->>'bytes_written')::bigint), 0)::bigint, \
                COALESCE(SUM((result->>'wal_bytes')::bigint), 0)::bigint, \
                COALESCE(SUM((result->>'temp_bytes_peak')::bigint), 0)::bigint, \
                COALESCE(SUM((result->>'bytes_read')::bigint), 0)::bigint \
           FROM ops.compaction_jobs \
          WHERE status = 'completed' \
            AND result->>'phase' = 'completed' \
            AND result->>'logical_input_bytes' ~ '^[0-9]+$' \
            AND result->>'bytes_written' ~ '^[0-9]+$' \
            AND result->>'wal_bytes' ~ '^[0-9]+$' \
            AND result->>'temp_bytes_peak' ~ '^[0-9]+$' \
            AND result->>'bytes_read' ~ '^[0-9]+$'",
    )
    .fetch_one(pool)
    .await?;
    let denominator = input as f64;
    let (read_amplification, write_amplification) = if input > 0 {
        (
            read_bytes as f64 / denominator,
            (output + wal) as f64 / denominator,
        )
    } else {
        (0.0, 0.0)
    };
    Ok(CompactionAmplification {
        input_bytes: input,
        output_bytes: output,
        wal_bytes: wal,
        temp_bytes_peak: temp,
        read_amplification,
        write_amplification,
    })
}

#[derive(Default)]
pub struct ResealMetrics {
    pub reseal_total: i64,
    pub late_rows_uncompacted: i64,
}

/// Completed re-seal count and outstanding late rows awaiting re-seal.
pub async fn compaction_reseal_metrics(pool: &PgPool) -> Result<ResealMetrics> {
    let (reseal_total,): (i64,) = sqlx::query_as(
        "SELECT count(*)::bigint FROM ops.compaction_jobs \
          WHERE kind = 'reseal' AND status = 'completed'",
    )
    .fetch_one(pool)
    .await?;
    let (late_rows_uncompacted,): (i64,) = sqlx::query_as(
        "SELECT COALESCE(SUM(late_rows), 0)::bigint FROM events.compaction_late_marks",
    )
    .fetch_one(pool)
    .await?;
    Ok(ResealMetrics {
        reseal_total,
        late_rows_uncompacted,
    })
}

/// (status, count) for compaction scheduler task rows in `ops.tasks`.
pub async fn compaction_task_counts(pool: &PgPool) -> Result<Vec<(String, i64)>> {
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT status, count(*)::bigint FROM ops.tasks \
          WHERE kind = $1 GROUP BY status ORDER BY status",
    )
    .bind(crate::lifecycle::COMPACTION_TASK_KIND)
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// (reason, count) summed from seal job deferral counters.
pub async fn compaction_deferred_counts(pool: &PgPool) -> Result<Vec<(String, i64)>> {
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT d.key, COALESCE(SUM(d.value::bigint), 0)::bigint \
           FROM ops.compaction_jobs j \
           CROSS JOIN LATERAL jsonb_each_text( \
               CASE WHEN jsonb_typeof(j.result->'deferrals') = 'object' \
                    THEN j.result->'deferrals' ELSE '{}'::jsonb END \
           ) AS d(key, value) \
          WHERE d.value ~ '^[0-9]+$' \
          GROUP BY d.key ORDER BY d.key",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// Cumulative WAL bytes reported by PostgreSQL (`pg_stat_wal`).
pub async fn db_wal_bytes(pool: &PgPool) -> Result<i64> {
    let (wal,): (i64,) =
        sqlx::query_as("SELECT COALESCE(wal_bytes, 0)::bigint FROM pg_stat_wal")
            .fetch_one(pool)
            .await?;
    Ok(wal)
}

/// (queue, pending_count, oldest_age_seconds) for bounded DB-backed queues.
pub async fn queue_metrics(pool: &PgPool) -> Result<Vec<(String, i64, f64)>> {
    let rows: Vec<(String, i64, f64)> = sqlx::query_as(
        "SELECT 'delivery_jobs', count(*)::bigint, \
                GREATEST(COALESCE(EXTRACT(EPOCH FROM (clock_timestamp() - min(due_at)))::float8, 0), 0) \
           FROM delivery.jobs WHERE status IN ('pending', 'failed', 'processing') \
         UNION ALL \
         SELECT 'delivery_webhooks', count(*)::bigint, \
                GREATEST(COALESCE(EXTRACT(EPOCH FROM (clock_timestamp() - min(due_at)))::float8, 0), 0) \
           FROM delivery.outbound_webhook_events WHERE status IN ('pending', 'delivering', 'failed') \
         UNION ALL \
         SELECT 'connector_deliveries', count(*)::bigint, \
                GREATEST(COALESCE(EXTRACT(EPOCH FROM (clock_timestamp() - min(due_at)))::float8, 0), 0) \
           FROM delivery.connector_deliveries WHERE status IN ('pending', 'processing') \
         UNION ALL \
         SELECT 'durable_outbox', count(*)::bigint, \
                GREATEST(COALESCE(EXTRACT(EPOCH FROM (clock_timestamp() - min(available_at)))::float8, 0), 0) \
           FROM ops.outbox WHERE status IN ('pending', 'claimed') \
         UNION ALL \
         SELECT 'durable_tasks', count(*)::bigint, \
                GREATEST(COALESCE(EXTRACT(EPOCH FROM (clock_timestamp() - min(due_at)))::float8, 0), 0) \
           FROM ops.tasks WHERE status IN ('pending', 'claimed') \
         UNION ALL \
         SELECT 'compaction_jobs', count(*)::bigint, \
                GREATEST(COALESCE(EXTRACT(EPOCH FROM (clock_timestamp() - min(due_at)))::float8, 0), 0) \
           FROM ops.compaction_jobs WHERE status IN ('pending', 'claimed', 'building', 'verified', \
                                                     'manifest_committed', 'cleanup_pending', 'failed') \
         UNION ALL \
         SELECT 'import_jobs', count(*)::bigint, \
                GREATEST(COALESCE(EXTRACT(EPOCH FROM (clock_timestamp() - min(created_at)))::float8, 0), 0) \
           FROM app.import_jobs WHERE state IN ('pending', 'running') \
         UNION ALL \
         SELECT 'retention_jobs', count(*)::bigint, \
                GREATEST(COALESCE(EXTRACT(EPOCH FROM (clock_timestamp() - min(due_at)))::float8, 0), 0) \
           FROM delivery.jobs WHERE kind = 'retention.purge' AND status IN ('pending', 'failed', 'processing') \
         ORDER BY 1",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// (projection, watermark_lag_seconds) for the derived analytics tables.
pub async fn projection_watermark_lags(pool: &PgPool) -> Result<Vec<(String, f64)>> {
    let row: (f64, f64, f64, f64) = sqlx::query_as(
        "SELECT \
            GREATEST(COALESCE(EXTRACT(EPOCH FROM (clock_timestamp() - \
                COALESCE( \
                    (SELECT max(b.bucket_start) FROM analytics.projection_buckets b \
                       JOIN analytics.projection_defs d ON d.projection_id = b.projection_id \
                        AND d.version = b.version \
                      WHERE d.name = 'event_volume_hourly' AND d.status = 'active'), \
                    to_timestamp((SELECT max(bucket) FROM analytics.event_volume_hourly) + 3600))))::float8, 0), 0), \
            GREATEST(COALESCE(EXTRACT(EPOCH FROM (clock_timestamp() - \
                (SELECT max(updated_at) FROM analytics.user_daily_features)))::float8, 0), 0), \
            GREATEST(COALESCE(EXTRACT(EPOCH FROM (clock_timestamp() - \
                (SELECT max(computed_at) FROM analytics.segment_counts_daily)))::float8, 0), 0), \
            GREATEST(COALESCE(EXTRACT(EPOCH FROM (clock_timestamp() - \
                (SELECT max(updated_at) FROM app.usage_counters)))::float8, 0), 0)",
    )
    .fetch_one(pool)
    .await?;
    Ok(vec![
        ("event_volume_hourly".to_string(), row.0),
        ("user_daily_features".to_string(), row.1),
        ("segment_counts_daily".to_string(), row.2),
        ("usage_counters".to_string(), row.3),
    ])
}

/// (pending retention jobs, oldest pending retention job age seconds).
pub async fn retention_metrics(pool: &PgPool) -> Result<(i64, f64)> {
    let (pending, age): (i64, f64) = sqlx::query_as(
        "SELECT count(*)::bigint, \
                GREATEST(COALESCE(EXTRACT(EPOCH FROM (clock_timestamp() - min(due_at)))::float8, 0), 0) \
           FROM delivery.jobs \
          WHERE kind = 'retention.purge' AND status IN ('pending', 'failed', 'processing')",
    )
    .fetch_one(pool)
    .await?;
    Ok((pending, age))
}

/// (status, count) for open/failed erasure requests.
pub async fn erasure_open_requests(pool: &PgPool) -> Result<Vec<(String, i64)>> {
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT status, count(*)::bigint FROM identity.deletion_requests \
          WHERE status IN ('pending', 'in_progress', 'failed') \
          GROUP BY status ORDER BY status",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// (step_name, count) for pending/in-progress erasure targets.
pub async fn erasure_pending_targets(pool: &PgPool) -> Result<Vec<(String, i64)>> {
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT step_name, count(*)::bigint FROM identity.deletion_request_steps \
          WHERE status IN ('pending', 'in_progress') \
          GROUP BY step_name ORDER BY step_name",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// Sum of per-window reseal counters from `events.compaction_windows`.
pub async fn compaction_reseal_count(pool: &PgPool) -> Result<i64> {
    let (n,): (i64,) = sqlx::query_as(
        "SELECT COALESCE(SUM(reseal_count_window), 0)::bigint FROM events.compaction_windows",
    )
    .fetch_one(pool)
    .await?;
    Ok(n)
}

/// Uncompacted event rows older than `window_seconds` (late rows).
pub async fn late_uncompacted_rows(pool: &PgPool, window_seconds: i64) -> Result<i64> {
    let (n,): (i64,) = sqlx::query_as(
        "SELECT count(*)::bigint FROM events.events \
          WHERE compacted_seq IS NULL \
            AND occurred_at < clock_timestamp() - make_interval(secs => $1)",
    )
    .bind(window_seconds)
    .fetch_one(pool)
    .await?;
    Ok(n)
}

/// Age of the oldest in-flight segment snapshot (0 when none are running).
pub async fn segment_snapshot_age(pool: &PgPool) -> Result<f64> {
    let (age,): (f64,) = sqlx::query_as(
        "SELECT GREATEST(COALESCE(EXTRACT(EPOCH FROM (clock_timestamp() - min(started_at)))::float8, 0), 0) \
           FROM segments.segment_snapshots WHERE status IN ('pending', 'running')",
    )
    .fetch_one(pool)
    .await?;
    Ok(age)
}

/// Role and schema privileges for `openengage doctor`.
pub struct DoctorInfo {
    pub current_user: String,
    pub can_write_app: bool,
    pub can_write_events: bool,
}

pub async fn doctor_info(pool: &PgPool) -> Result<DoctorInfo> {
    let row: (String, bool, bool) = sqlx::query_as(
        "SELECT current_user::text, \
                has_schema_privilege(current_user, 'app', 'USAGE,CREATE'), \
                has_schema_privilege(current_user, 'events', 'USAGE,CREATE')",
    )
    .fetch_one(pool)
    .await?;
    Ok(DoctorInfo {
        current_user: row.0,
        can_write_app: row.1,
        can_write_events: row.2,
    })
}

/// Minimal connectivity check for doctor/KDL probes.
pub async fn ping(pool: &PgPool) -> Result<()> {
    let _: i32 = sqlx::query_scalar("SELECT 1").fetch_one(pool).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provider_label_map_normalizes_dirty_values_and_bounds_cardinality() {
        let map = bounded_provider_label_map([
            "ses".to_string(),
            "user@example.com".to_string(),
            "token=sk_live_secret".to_string(),
        ]);
        assert_eq!(map.get("ses").map(String::as_str), Some("ses"));
        assert_eq!(
            map.get("user@example.com").map(String::as_str),
            Some("redacted")
        );
        assert_eq!(
            map.get("token=sk_live_secret").map(String::as_str),
            Some("redacted")
        );

        let mut providers: Vec<String> = (0..150).map(|i| format!("provider-{i:03}")).collect();
        providers.push("user@example.com".to_string());
        let map = bounded_provider_label_map(providers);
        let distinct: BTreeSet<&str> = map.values().map(String::as_str).collect();
        assert_eq!(distinct.len(), MAX_PROVIDER_LABEL_CARDINALITY);
        assert!(distinct.contains(OTHER_PROVIDER_LABEL));
        assert!(
            distinct
                .iter()
                .all(|label| !label.contains('@') && !label.contains("sk_live")),
            "dirty provider values must not become labels"
        );
    }
}
