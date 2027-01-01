//! Read-only aggregate queries backing `GET /metrics` (01 §12.3,
//! 03 §7.6). Every query is bounded and PII-free (ids/counts only).

use sqlx::PgPool;

use crate::Result;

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
          WHERE schemaname IN ('app', 'identity', 'events', 'segments', 'journeys', 'delivery', 'analytics') \
            AND n_dead_tup > 0 \
          ORDER BY n_dead_tup DESC, relname LIMIT 50",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// (destination_id, status, count) for outbound webhook deliveries.
pub async fn webhook_outcomes(pool: &PgPool) -> Result<Vec<(String, String, i64)>> {
    let rows: Vec<(String, String, i64)> = sqlx::query_as(
        "SELECT destination_id::text, status, count(*)::bigint \
           FROM delivery.outbound_webhook_events GROUP BY destination_id, status \
          ORDER BY destination_id, status",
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
