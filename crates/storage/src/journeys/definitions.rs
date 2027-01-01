use serde_json::Value;
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::Result;

use super::*;

const JOURNEY_SELECT: &str = "SELECT d.journey_id, d.name, d.status, d.active_version, \
    d.reentry_policy, d.created_by, d.created_at, d.updated_at, r.version, r.definition \
    FROM journeys.journey_defs d \
    JOIN journeys.journey_revisions r ON r.journey_id = d.journey_id";

fn journey_from_row(row: &sqlx::postgres::PgRow) -> Journey {
    Journey {
        journey_id: row.get("journey_id"),
        name: row.get("name"),
        status: row.get("status"),
        active_version: row.get("active_version"),
        reentry_policy: row.get("reentry_policy"),
        created_by: row.get("created_by"),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
        version: row.get("version"),
        definition: row.get("definition"),
    }
}

pub async fn create_journey(
    pool: &PgPool,
    name: &str,
    reentry_policy: &str,
    definition: Value,
    created_by: Option<&str>,
) -> Result<Journey> {
    let mut tx = pool.begin().await?;
    let id: Uuid = sqlx::query_scalar(
        "INSERT INTO journeys.journey_defs (name, reentry_policy, created_by) \
         VALUES ($1, $2, $3) RETURNING journey_id",
    )
    .bind(name)
    .bind(reentry_policy)
    .bind(created_by)
    .fetch_one(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO journeys.journey_revisions (journey_id, version, definition, created_by) \
         VALUES ($1, 1, $2, $3)",
    )
    .bind(id)
    .bind(definition)
    .bind(created_by)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    match get_journey_version(pool, id, 1).await? {
        Some(j) => Ok(j),
        None => Err(crate::StorageError::NotFound("journey vanished".into())),
    }
}

pub async fn get_journey(pool: &PgPool, journey_id: Uuid) -> Result<Option<Journey>> {
    let row = sqlx::query(&format!(
        "{JOURNEY_SELECT} WHERE d.journey_id = $1 \
         ORDER BY r.version DESC LIMIT 1"
    ))
    .bind(journey_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|r| journey_from_row(&r)))
}

pub async fn get_journey_version(
    pool: &PgPool,
    journey_id: Uuid,
    version: i32,
) -> Result<Option<Journey>> {
    let row = sqlx::query(&format!(
        "{JOURNEY_SELECT} WHERE d.journey_id = $1 AND r.version = $2"
    ))
    .bind(journey_id)
    .bind(version)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|r| journey_from_row(&r)))
}

/// Journey with its ACTIVE revision definition (for trigger fan-out/runtime).
pub async fn get_active_journey(pool: &PgPool, journey_id: Uuid) -> Result<Option<Journey>> {
    let row = sqlx::query(&format!(
        "{JOURNEY_SELECT} WHERE d.journey_id = $1 AND r.version = d.active_version"
    ))
    .bind(journey_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|r| journey_from_row(&r)))
}

pub async fn list_journeys(
    pool: &PgPool,
    status: Option<&str>,
    offset: i64,
    limit: i64,
) -> Result<Vec<Journey>> {
    // Latest revision per journey.
    let rows = sqlx::query(&format!(
        "{JOURNEY_SELECT} WHERE r.version = (SELECT max(r2.version) \
            FROM journeys.journey_revisions r2 WHERE r2.journey_id = d.journey_id) \
         AND ($1::text IS NULL OR d.status = $1) \
         ORDER BY d.created_at DESC, d.journey_id DESC LIMIT $2 OFFSET $3"
    ))
    .bind(status)
    .bind(limit)
    .bind(offset)
    .fetch_all(pool)
    .await?;
    Ok(rows.iter().map(journey_from_row).collect())
}

pub async fn list_active_journeys(pool: &PgPool) -> Result<Vec<Journey>> {
    let rows = sqlx::query(&format!(
        "{JOURNEY_SELECT} WHERE d.status = 'active' AND r.version = d.active_version \
         ORDER BY d.journey_id"
    ))
    .fetch_all(pool)
    .await?;
    Ok(rows.iter().map(journey_from_row).collect())
}

/// Keyset page over active journeys for bounded trigger fan-out scans.
pub async fn list_active_journeys_after(
    pool: &PgPool,
    after_journey_id: Option<Uuid>,
    limit: i64,
) -> Result<Vec<Journey>> {
    let rows = sqlx::query(&format!(
        "{JOURNEY_SELECT} WHERE d.status = 'active' AND d.active_version IS NOT NULL \
           AND r.version = d.active_version \
           AND ($1::uuid IS NULL OR d.journey_id > $1) \
         ORDER BY d.journey_id LIMIT $2"
    ))
    .bind(after_journey_id)
    .bind(limit.max(1))
    .fetch_all(pool)
    .await?;
    Ok(rows.iter().map(journey_from_row).collect())
}

pub async fn insert_revision(
    pool: &PgPool,
    journey_id: Uuid,
    name: &str,
    reentry_policy: &str,
    definition: Value,
    created_by: Option<&str>,
) -> Result<Journey> {
    let mut tx = pool.begin().await?;
    let next: i32 = sqlx::query_scalar(
        "SELECT COALESCE(max(version), 0) + 1 FROM journeys.journey_revisions WHERE journey_id = $1",
    )
    .bind(journey_id)
    .fetch_one(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO journeys.journey_revisions (journey_id, version, definition, created_by) \
         VALUES ($1, $2, $3, $4)",
    )
    .bind(journey_id)
    .bind(next)
    .bind(definition)
    .bind(created_by)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE journeys.journey_defs SET name = $2, reentry_policy = $3, updated_at = clock_timestamp() \
         WHERE journey_id = $1",
    )
    .bind(journey_id)
    .bind(name)
    .bind(reentry_policy)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    match get_journey_version(pool, journey_id, next).await? {
        Some(j) => Ok(j),
        None => Err(crate::StorageError::NotFound("revision vanished".into())),
    }
}

pub async fn activate_journey(pool: &PgPool, journey_id: Uuid, version: i32) -> Result<bool> {
    let mut tx = pool.begin().await?;
    let exists: (bool,) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM journeys.journey_revisions \
          WHERE journey_id = $1 AND version = $2)",
    )
    .bind(journey_id)
    .bind(version)
    .fetch_one(&mut *tx)
    .await?;
    if !exists.0 {
        tx.rollback().await?;
        return Ok(false);
    }
    sqlx::query(
        "UPDATE journeys.journey_revisions SET status = 'archived' \
         WHERE journey_id = $1 AND status = 'active' AND version <> $2",
    )
    .bind(journey_id)
    .bind(version)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE journeys.journey_revisions SET status = 'active' WHERE journey_id = $1 AND version = $2",
    )
    .bind(journey_id)
    .bind(version)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE journeys.journey_defs SET status = 'active', active_version = $2, \
         updated_at = clock_timestamp() WHERE journey_id = $1",
    )
    .bind(journey_id)
    .bind(version)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(true)
}

pub async fn pause_journey(pool: &PgPool, journey_id: Uuid, cancel_open: bool) -> Result<()> {
    let mut tx = pool.begin().await?;
    sqlx::query(
        "UPDATE journeys.journey_defs SET status = 'paused', updated_at = clock_timestamp() \
         WHERE journey_id = $1",
    )
    .bind(journey_id)
    .execute(&mut *tx)
    .await?;
    if cancel_open {
        sqlx::query(
            "UPDATE journeys.journey_waiters SET status = 'cancelled', fired_reason = 'cancel', \
             completed_at = clock_timestamp(), lease_id = NULL, lease_until = NULL \
             WHERE run_id IN (SELECT run_id FROM journeys.journey_runs \
               WHERE journey_id = $1 AND status IN ('running', 'waiting')) \
               AND status IN ('waiting', 'claimed')",
        )
        .bind(journey_id)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "UPDATE journeys.journey_runs SET status = 'cancelled', ended_at = clock_timestamp(), \
             end_reason = 'journey_paused', lease_id = NULL, lease_until = NULL, \
             updated_at = clock_timestamp() \
             WHERE journey_id = $1 AND status IN ('running', 'waiting')",
        )
        .bind(journey_id)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(())
}

pub async fn template_channel(pool: &PgPool, template_id: Uuid) -> Result<Option<String>> {
    let row: Option<(String,)> =
        sqlx::query_as("SELECT channel FROM delivery.templates WHERE template_id = $1")
            .bind(template_id)
            .fetch_optional(pool)
            .await?;
    Ok(row.map(|r| r.0))
}

pub async fn template_locales(
    pool: &PgPool,
    template_id: Uuid,
) -> Result<Option<(String, String, Value)>> {
    let row: Option<(String, String, Value)> = sqlx::query_as(
        "SELECT locale, fallback_locale, translations FROM delivery.templates WHERE template_id = $1",
    )
    .bind(template_id)
    .fetch_optional(pool)
    .await?;
    Ok(row)
}

pub async fn destination_exists(pool: &PgPool, destination_id: Uuid) -> Result<bool> {
    let row: (bool,) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM delivery.destinations WHERE destination_id = $1)",
    )
    .bind(destination_id)
    .fetch_one(pool)
    .await?;
    Ok(row.0)
}

pub async fn segment_exists(pool: &PgPool, segment_id: Uuid) -> Result<bool> {
    let row: (bool,) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM segments.segment_defs \
          WHERE segment_id = $1 AND status <> 'deleted')",
    )
    .bind(segment_id)
    .fetch_one(pool)
    .await?;
    Ok(row.0)
}
