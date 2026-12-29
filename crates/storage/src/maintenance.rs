//! Events partition maintenance SQL (02-schema-notes §3.3). Only
//! `events_pYYYYMMDD` leaf tables are ever interpolated; every other value
//! is bound or derived from `chrono::NaiveDate`.

use chrono::{Datelike, NaiveDate};
use sqlx::PgConnection;

use crate::Result;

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

/// Ensure the daily partition for `day` (UTC) exists. Returns true when it
/// was created. If `events_default` already holds rows for that day, they
/// are moved into a standalone table first and the table is attached (a
/// plain `PARTITION OF` would scan the default partition under ACCESS
/// EXCLUSIVE and fail on those rows).
pub async fn ensure_event_partition(conn: &mut PgConnection, day: NaiveDate) -> Result<bool> {
    let name = partition_name(day);
    let exists: (bool,) = sqlx::query_as("SELECT to_regclass($1) IS NOT NULL")
        .bind(format!("events.{name}"))
        .fetch_one(&mut *conn)
        .await?;
    if exists.0 {
        return Ok(false);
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
        return Ok(true);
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
    sqlx::query(&format!(
        "WITH moved AS ( \
           DELETE FROM events.events_default \
           WHERE occurred_at >= '{from_ts}'::timestamptz \
             AND occurred_at < '{to_ts}'::timestamptz \
           RETURNING * \
         ) \
         INSERT INTO events.{name} SELECT * FROM moved"
    ))
    .execute(&mut *conn)
    .await?;
    sqlx::query(&format!(
        "ALTER TABLE events.events ATTACH PARTITION events.{name} \
         FOR VALUES FROM ('{from_ts}') TO ('{to_ts}')"
    ))
    .execute(&mut *conn)
    .await?;
    Ok(true)
}
