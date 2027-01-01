//! Events partition maintenance SQL (02-schema-notes §3.3, FMT-005).
//!
//! Only validated `events_pYYYYMMDD` leaf tables are ever interpolated; every
//! other value is bound or derived from `chrono::NaiveDate`. Legacy
//! `ensure_event_partition` behavior is preserved; `PartitionMaintenance`
//! implements the pre-creation horizon, DEFAULT-partition handling and safe
//! retention drop gated by `events.partition_policy.cutover_enabled`.

use chrono::{DateTime, Datelike, Duration, NaiveDate, Utc};
use serde_json::{json, Value};
use sqlx::{PgConnection, PgPool};

use crate::{Result, StorageError};

pub const DEFAULT_HORIZON_DAYS: i64 = 7;
pub const DEFAULT_MAX_DEFAULT_MOVES: i64 = 7;
pub const DEFAULT_MAX_DROPS: i64 = 7;

const MIN_HORIZON_DAYS: i64 = 1;
const MAX_HORIZON_DAYS: i64 = 90;
const MIN_DEFAULT_MOVES: i64 = 0;
const MAX_DEFAULT_MOVES: i64 = 30;
const MIN_RETENTION_DAYS: i64 = 7;
const MAX_RETENTION_DAYS: i64 = 90;
const MIN_MAX_DROPS: i64 = 1;
const MAX_MAX_DROPS: i64 = 90;

/// Advisory transaction lock serialising partition maintenance across
/// replicas (`hashtextextended('events.events', 0)`).
pub async fn lock_partitions(conn: &mut PgConnection) -> Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('events.events', 0))")
        .execute(&mut *conn)
        .await?;
    Ok(())
}

pub fn partition_name(day: NaiveDate) -> String {
    format!(
        "events_p{:04}{:02}{:02}",
        day.year(),
        day.month(),
        day.day()
    )
}

pub(crate) fn partition_day(name: &str) -> Option<NaiveDate> {
    let digits = name.strip_prefix("events_p")?;
    if digits.len() != 8 || !digits.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    NaiveDate::parse_from_str(digits, "%Y%m%d").ok()
}

pub(crate) fn day_start(day: NaiveDate) -> DateTime<Utc> {
    day.and_time(chrono::NaiveTime::MIN).and_utc()
}

struct PartitionEnsureOutcome {
    created: bool,
    moved_rows: i64,
}

/// Verify a named partition is an exact child of `events.events` whose
/// catalog bound matches its name-derived UTC day. Returns the actual and
/// expected bound defs when it is a child, or `None` when it is not.
pub(crate) async fn partition_bound(
    conn: &mut PgConnection,
    name: &str,
    day: NaiveDate,
) -> Result<Option<(String, String)>> {
    let bound: Option<(String, String)> = sqlx::query_as(
        "SELECT pg_get_expr(child.relpartbound, child.oid), \
                format('FOR VALUES FROM (%L) TO (%L)', $2::timestamptz, $3::timestamptz) \
           FROM pg_inherits i \
           JOIN pg_class parent ON parent.oid = i.inhparent \
           JOIN pg_class child ON child.oid = i.inhrelid \
           JOIN pg_namespace ns ON ns.oid = child.relnamespace \
          WHERE i.inhparent = 'events.events'::regclass \
            AND ns.nspname = 'events' \
            AND child.relname = $1",
    )
    .bind(name)
    .bind(day_start(day))
    .bind(day_start(day + Duration::days(1)))
    .fetch_optional(&mut *conn)
    .await?;
    Ok(bound)
}

async fn ensure_event_partition_inner(
    conn: &mut PgConnection,
    day: NaiveDate,
) -> Result<PartitionEnsureOutcome> {
    let name = partition_name(day);
    let exists: (bool,) = sqlx::query_as("SELECT to_regclass($1) IS NOT NULL")
        .bind(format!("events.{name}"))
        .fetch_one(&mut *conn)
        .await?;
    if exists.0 {
        match partition_bound(conn, &name, day).await? {
            Some((actual, expected)) if actual == expected => {
                return Ok(PartitionEnsureOutcome {
                    created: false,
                    moved_rows: 0,
                });
            }
            Some((actual, expected)) => {
                return Err(StorageError::Invalid(format!(
                    "partition_bound_mismatch: events.{name} bound {actual} does not match expected {expected}"
                )));
            }
            None => {
                return Err(StorageError::Invalid(format!(
                    "partition_bound_mismatch: events.{name} is not a child partition of events.events"
                )));
            }
        }
    }
    let from_day = day.format("%Y-%m-%d").to_string();
    let to_day = (day + chrono::Duration::days(1))
        .format("%Y-%m-%d")
        .to_string();
    let from_ts = format!("{from_day} 00:00:00+00");
    let to_ts = format!("{to_day} 00:00:00+00");

    let default_has_rows: (bool,) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM events.events_default \
          WHERE occurred_at >= $1::timestamptz AND occurred_at < $2::timestamptz)",
    )
    .bind(&from_ts)
    .bind(&to_ts)
    .fetch_one(&mut *conn)
    .await?;

    if !default_has_rows.0 {
        sqlx::query(&format!(
            "CREATE TABLE events.{name} PARTITION OF events.events \
             FOR VALUES FROM ('{from_ts}') TO ('{to_ts}') \
             WITH (fillfactor = 100, \
                   autovacuum_vacuum_scale_factor = 0.05, \
                   autovacuum_vacuum_threshold = 1000, \
                   autovacuum_analyze_scale_factor = 0.05)"
        ))
        .execute(&mut *conn)
        .await?;
        return Ok(PartitionEnsureOutcome {
            created: true,
            moved_rows: 0,
        });
    }

    // Drain procedure: build standalone, move the day's default rows, attach.
    sqlx::query(&format!(
        "CREATE TABLE events.{name} \
         (LIKE events.events INCLUDING DEFAULTS INCLUDING CONSTRAINTS) \
         WITH (fillfactor = 100, \
               autovacuum_vacuum_scale_factor = 0.05, \
               autovacuum_vacuum_threshold = 1000, \
               autovacuum_analyze_scale_factor = 0.05)"
    ))
    .execute(&mut *conn)
    .await?;
    let moved_rows = sqlx::query(&format!(
        "WITH moved AS ( \
           DELETE FROM events.events_default \
           WHERE occurred_at >= '{from_ts}'::timestamptz \
             AND occurred_at < '{to_ts}'::timestamptz \
           RETURNING * \
         ) \
         INSERT INTO events.{name} SELECT * FROM moved"
    ))
    .execute(&mut *conn)
    .await?
    .rows_affected() as i64;
    sqlx::query(&format!(
        "ALTER TABLE events.events ATTACH PARTITION events.{name} \
         FOR VALUES FROM ('{from_ts}') TO ('{to_ts}')"
    ))
    .execute(&mut *conn)
    .await?;
    Ok(PartitionEnsureOutcome {
        created: true,
        moved_rows,
    })
}

/// Ensure the daily partition for `day` (UTC) exists. Returns true when it
/// was created. If `events_default` already holds rows for that day, they
/// are moved into a standalone table first and the table is attached (a
/// plain `PARTITION OF` would scan the default partition under ACCESS
/// EXCLUSIVE and fail on those rows). An existing relation whose catalog
/// bound does not match `day` fails loudly with `partition_bound_mismatch`.
pub async fn ensure_event_partition(conn: &mut PgConnection, day: NaiveDate) -> Result<bool> {
    Ok(ensure_event_partition_inner(conn, day).await?.created)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionPolicyRecord {
    pub horizon_days: i64,
    pub max_default_moves: i64,
    pub max_drops: i64,
    pub cutover_enabled: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HorizonPolicy {
    pub today: NaiveDate,
    pub horizon_days: i64,
    pub max_default_moves: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DropPolicy {
    pub today: NaiveDate,
    pub retention_days: i64,
    pub max_drops: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MovedPartition {
    pub partition: String,
    pub rows: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DefaultPartitionAlert {
    pub detected_rows: i64,
    pub remaining_rows: i64,
    pub earliest: Option<DateTime<Utc>>,
    pub latest: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HorizonReport {
    pub created: Vec<String>,
    pub moved_from_default: Vec<MovedPartition>,
    pub default_alert: Option<DefaultPartitionAlert>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropSkipReason {
    NotPartition,
    BoundMismatch,
    Held,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkippedPartition {
    pub partition: String,
    pub reason: DropSkipReason,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DroppedPartition {
    pub partition: String,
    pub rows: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropReport {
    pub dropped: Vec<DroppedPartition>,
    pub skipped: Vec<SkippedPartition>,
}

pub struct PartitionMaintenance;

/// Retention hold preventing partition maintenance from dropping a source
/// partition while backfill/verification is in progress. Holds always carry an
/// owner, reason and review date and are released once a window is verified.
pub async fn partition_held(conn: &mut PgConnection, name: &str) -> Result<bool> {
    let held: bool = sqlx::query_scalar(
        "SELECT EXISTS ( \
             SELECT 1 FROM events.partition_holds WHERE partition_name = $1 \
         )",
    )
    .bind(name)
    .fetch_one(&mut *conn)
    .await?;
    Ok(held)
}

/// Names of all partitions currently held from expiry/drop.
pub async fn held_partition_names(pool: &PgPool) -> Result<std::collections::HashSet<String>> {
    let names: Vec<String> =
        sqlx::query_scalar("SELECT partition_name FROM events.partition_holds")
            .fetch_all(pool)
            .await?;
    Ok(names.into_iter().collect())
}

/// Add a retention hold for one source partition. Existing holds are kept so
/// concurrent owners never silently lose their own hold metadata.
pub async fn insert_partition_hold(
    conn: &mut PgConnection,
    partition: &str,
    window_start: DateTime<Utc>,
    window_end: DateTime<Utc>,
    owner: &str,
    reason: &str,
    review_at: DateTime<Utc>,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO events.partition_holds \
            (partition_name, window_start, window_end, owner, reason, review_at) \
         VALUES ($1, $2, $3, $4, $5, $6) \
         ON CONFLICT (partition_name) DO NOTHING",
    )
    .bind(partition)
    .bind(window_start)
    .bind(window_end)
    .bind(owner)
    .bind(reason)
    .bind(review_at)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Release backfill holds for a verified window's source partitions.
pub async fn release_backfill_holds(
    conn: &mut PgConnection,
    owner: &str,
    partitions: &[String],
) -> Result<u64> {
    let deleted = sqlx::query(
        "DELETE FROM events.partition_holds \
          WHERE partition_name = ANY($1::text[]) \
            AND owner = $2 \
            AND reason LIKE 'backfill:%'",
    )
    .bind(partitions)
    .bind(owner)
    .execute(&mut *conn)
    .await?
    .rows_affected();
    Ok(deleted)
}

fn validate_horizon_days(days: i64) -> Result<()> {
    if !(MIN_HORIZON_DAYS..=MAX_HORIZON_DAYS).contains(&days) {
        return Err(StorageError::Invalid(format!(
            "partition_horizon_out_of_range: {days} must be {MIN_HORIZON_DAYS}..={MAX_HORIZON_DAYS}"
        )));
    }
    Ok(())
}

fn validate_max_default_moves(moves: i64) -> Result<()> {
    if !(MIN_DEFAULT_MOVES..=MAX_DEFAULT_MOVES).contains(&moves) {
        return Err(StorageError::Invalid(format!(
            "partition_max_default_moves_out_of_range: {moves} must be {MIN_DEFAULT_MOVES}..={MAX_DEFAULT_MOVES}"
        )));
    }
    Ok(())
}

fn validate_retention_days(days: i64) -> Result<()> {
    if !(MIN_RETENTION_DAYS..=MAX_RETENTION_DAYS).contains(&days) {
        return Err(StorageError::Invalid(format!(
            "partition_retention_out_of_range: {days} must be {MIN_RETENTION_DAYS}..={MAX_RETENTION_DAYS}"
        )));
    }
    Ok(())
}

fn validate_max_drops(max_drops: i64) -> Result<()> {
    if !(MIN_MAX_DROPS..=MAX_MAX_DROPS).contains(&max_drops) {
        return Err(StorageError::Invalid(format!(
            "partition_max_drops_out_of_range: {max_drops} must be {MIN_MAX_DROPS}..={MAX_MAX_DROPS}"
        )));
    }
    Ok(())
}

async fn log_action(
    conn: &mut PgConnection,
    action: &str,
    partition: Option<&str>,
    rows_affected: i64,
    detail: Value,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO events.partition_maintenance_log \
         (action, partition_name, rows_affected, detail) VALUES ($1, $2, $3, $4)",
    )
    .bind(action)
    .bind(partition)
    .bind(rows_affected)
    .bind(detail)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

impl PartitionMaintenance {
    /// Read the singleton row-log partition policy created by migration 0016.
    pub async fn policy(pool: &PgPool) -> Result<PartitionPolicyRecord> {
        let row: Option<(i32, i32, i32, bool)> = sqlx::query_as(
            "SELECT horizon_days, max_default_moves, max_drops, cutover_enabled \
             FROM events.partition_policy WHERE table_name = 'events.events'",
        )
        .fetch_optional(pool)
        .await?;
        let (horizon_days, max_default_moves, max_drops, cutover_enabled) =
            row.ok_or_else(|| {
                StorageError::NotFound("events.partition_policy row for events.events".to_string())
            })?;
        Ok(PartitionPolicyRecord {
            horizon_days: i64::from(horizon_days),
            max_default_moves: i64::from(max_default_moves),
            max_drops: i64::from(max_drops),
            cutover_enabled,
        })
    }

    /// Pre-create daily partitions for `today..=today + horizon_days` under the
    /// cross-replica advisory lock. Any DEFAULT-partition rows are moved into
    /// proper daily partitions when they fall inside the accepted window
    /// `[today - 90 days, today + 90 days]` (bounded by `max_default_moves`);
    /// remaining DEFAULT rows are surfaced as an alert and audited.
    pub async fn ensure_horizon(pool: &PgPool, policy: HorizonPolicy) -> Result<HorizonReport> {
        validate_horizon_days(policy.horizon_days)?;
        validate_max_default_moves(policy.max_default_moves)?;

        let mut tx = pool.begin().await?;
        lock_partitions(&mut tx).await?;

        let (detected_rows, detected_earliest, detected_latest): (
            i64,
            Option<DateTime<Utc>>,
            Option<DateTime<Utc>>,
        ) = sqlx::query_as(
            "SELECT count(*)::bigint, min(occurred_at), max(occurred_at) \
               FROM events.events_default",
        )
        .fetch_one(&mut *tx)
        .await?;

        let mut created = Vec::new();
        let mut moved_from_default = Vec::new();
        for offset in 0..=policy.horizon_days {
            let day = policy.today + Duration::days(offset);
            let outcome = ensure_event_partition_inner(&mut tx, day).await?;
            if outcome.created {
                let name = partition_name(day);
                log_action(&mut tx, "created", Some(&name), 0, json!({})).await?;
                if outcome.moved_rows > 0 {
                    log_action(
                        &mut tx,
                        "moved_default",
                        Some(&name),
                        outcome.moved_rows,
                        json!({}),
                    )
                    .await?;
                    moved_from_default.push(MovedPartition {
                        partition: name.clone(),
                        rows: outcome.moved_rows,
                    });
                }
                created.push(name);
            }
        }

        // Stray DEFAULT rows outside the horizon but inside the accepted
        // window get their own daily partitions, bounded per run so a burst of
        // odd timestamps cannot create unbounded DDL.
        if policy.max_default_moves > 0 {
            let lower = day_start(policy.today - Duration::days(MAX_HORIZON_DAYS));
            let upper = day_start(policy.today + Duration::days(MAX_HORIZON_DAYS + 1));
            let candidates: Vec<String> = sqlx::query_scalar(
                "SELECT to_char((occurred_at AT TIME ZONE 'UTC')::date, 'YYYYMMDD') \
                   FROM events.events_default \
                  WHERE occurred_at >= $1 AND occurred_at < $2 \
                  GROUP BY 1 ORDER BY 1 LIMIT $3",
            )
            .bind(lower)
            .bind(upper)
            .bind(policy.max_default_moves)
            .fetch_all(&mut *tx)
            .await?;
            for digits in candidates {
                let day = NaiveDate::parse_from_str(&digits, "%Y%m%d").map_err(|error| {
                    StorageError::Invalid(format!(
                        "partition_default_day_invalid: {digits} ({error})"
                    ))
                })?;
                let outcome = ensure_event_partition_inner(&mut tx, day).await?;
                if outcome.created {
                    let name = partition_name(day);
                    log_action(&mut tx, "created", Some(&name), 0, json!({})).await?;
                    if outcome.moved_rows > 0 {
                        log_action(
                            &mut tx,
                            "moved_default",
                            Some(&name),
                            outcome.moved_rows,
                            json!({}),
                        )
                        .await?;
                        moved_from_default.push(MovedPartition {
                            partition: name.clone(),
                            rows: outcome.moved_rows,
                        });
                    }
                    created.push(name);
                }
            }
        }

        let (remaining_rows, remaining_earliest, remaining_latest): (
            i64,
            Option<DateTime<Utc>>,
            Option<DateTime<Utc>>,
        ) = sqlx::query_as(
            "SELECT count(*)::bigint, min(occurred_at), max(occurred_at) \
               FROM events.events_default",
        )
        .fetch_one(&mut *tx)
        .await?;

        let observed_rows = detected_rows.max(remaining_rows);
        let default_alert = if observed_rows > 0 {
            let (earliest, latest) = if remaining_rows > 0 {
                (remaining_earliest, remaining_latest)
            } else {
                (detected_earliest, detected_latest)
            };
            log_action(
                &mut tx,
                "default_alert",
                None,
                remaining_rows,
                json!({
                    "detected_rows": observed_rows,
                    "remaining_rows": remaining_rows,
                }),
            )
            .await?;
            tracing::warn!(
                detected_rows = observed_rows,
                remaining_rows,
                "events DEFAULT partition contains rows"
            );
            Some(DefaultPartitionAlert {
                detected_rows: observed_rows,
                remaining_rows,
                earliest,
                latest,
            })
        } else {
            None
        };

        tx.commit().await?;
        Ok(HorizonReport {
            created,
            moved_from_default,
            default_alert,
        })
    }

    /// Drop at most `max_drops` expired `events_pYYYYMMDD` partitions older
    /// than `today - retention_days`, one partition per transaction under the
    /// advisory lock. Only exact children of `events.events` whose bound
    /// matches their name are dropped; `events_default` is never a candidate.
    pub async fn drop_expired(pool: &PgPool, policy: DropPolicy) -> Result<DropReport> {
        validate_retention_days(policy.retention_days)?;
        validate_max_drops(policy.max_drops)?;

        let cutoff = policy.today - Duration::days(policy.retention_days);
        let candidates: Vec<String> = sqlx::query_scalar(
            "SELECT child.relname \
               FROM pg_inherits i \
               JOIN pg_class parent ON parent.oid = i.inhparent \
               JOIN pg_class child ON child.oid = i.inhrelid \
               JOIN pg_namespace ns ON ns.oid = child.relnamespace \
              WHERE i.inhparent = 'events.events'::regclass \
                AND ns.nspname = 'events' \
                AND child.relname ~ '^events_p[0-9]{8}$' \
              ORDER BY child.relname",
        )
        .fetch_all(pool)
        .await?;

        let mut expired: Vec<(NaiveDate, String)> = candidates
            .into_iter()
            .filter_map(|name| {
                let day = partition_day(&name)?;
                (day < cutoff).then_some((day, name))
            })
            .collect();
        expired.sort();

        let mut report = DropReport {
            dropped: Vec::new(),
            skipped: Vec::new(),
        };

        for (day, name) in expired {
            if report.dropped.len() >= policy.max_drops as usize {
                break;
            }
            let mut tx = pool.begin().await?;
            lock_partitions(&mut tx).await?;
            let bound = partition_bound(&mut tx, &name, day).await?;

            let Some((actual, expected)) = bound else {
                report.skipped.push(SkippedPartition {
                    partition: name,
                    reason: DropSkipReason::NotPartition,
                });
                tx.rollback().await?;
                continue;
            };
            if actual != expected {
                tracing::warn!(
                    partition = %name,
                    actual = %actual,
                    expected = %expected,
                    "refusing to drop misbounded event partition"
                );
                report.skipped.push(SkippedPartition {
                    partition: name,
                    reason: DropSkipReason::BoundMismatch,
                });
                tx.rollback().await?;
                continue;
            }

            if partition_held(&mut tx, &name).await? {
                tracing::info!(
                    partition = %name,
                    "refusing to drop held event partition"
                );
                report.skipped.push(SkippedPartition {
                    partition: name,
                    reason: DropSkipReason::Held,
                });
                tx.rollback().await?;
                continue;
            }

            let rows: i64 =
                sqlx::query_scalar(&format!("SELECT count(*)::bigint FROM events.{name}"))
                    .fetch_one(&mut *tx)
                    .await?;
            crate::security::drop_event_partition(&mut tx, &name).await?;
            log_action(&mut tx, "dropped", Some(&name), rows, json!({})).await?;
            tx.commit().await?;
            report.dropped.push(DroppedPartition {
                partition: name,
                rows,
            });
        }

        Ok(report)
    }
}
