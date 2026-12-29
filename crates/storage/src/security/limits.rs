use chrono::{DateTime, Utc};
use sqlx::PgPool;

use crate::{Result, StorageError};

#[derive(Debug, Clone)]
pub struct LimitOverride {
    pub limit_key: String,
    pub limit_value: i64,
    pub version: i32,
    pub updated_at: DateTime<Utc>,
    pub updated_by: Option<String>,
}

#[derive(Debug, Clone)]
pub enum LimitWriteOutcome {
    Updated(LimitOverride),
    VersionConflict { current: Option<LimitOverride> },
}

fn row_to_override(row: &sqlx::postgres::PgRow) -> Result<LimitOverride> {
    use sqlx::Row;
    Ok(LimitOverride {
        limit_key: row.try_get("limit_key")?,
        limit_value: row.try_get("limit_value")?,
        version: row.try_get("version")?,
        updated_at: row.try_get("updated_at")?,
        updated_by: row.try_get("updated_by")?,
    })
}

pub async fn list_limit_overrides(pool: &PgPool) -> Result<Vec<LimitOverride>> {
    let rows = sqlx::query(
        "SELECT limit_key, limit_value, version, updated_at, updated_by \
         FROM app.limits ORDER BY limit_key",
    )
    .fetch_all(pool)
    .await?;
    rows.iter().map(row_to_override).collect()
}

/// Optimistic, versioned limit update with audit in the same transaction.
/// `expected_version = 0` means no override row exists yet.
pub async fn set_limit_versioned(
    pool: &PgPool,
    limit_key: &str,
    value: i64,
    expected_version: i32,
    actor: &str,
) -> Result<LimitWriteOutcome> {
    if limit_key.is_empty() || limit_key.len() > 100 {
        return Err(StorageError::Invalid("invalid limit key".into()));
    }
    if value < 0 {
        return Err(StorageError::Invalid(
            "limit value must be non-negative".into(),
        ));
    }
    let mut tx = pool.begin().await?;
    let current: Option<(i64, i32)> = sqlx::query_as(
        "SELECT limit_value, version FROM app.limits WHERE limit_key = $1 FOR UPDATE",
    )
    .bind(limit_key)
    .fetch_optional(&mut *tx)
    .await?;
    let current_version = current.map(|(_, version)| version).unwrap_or(0);
    if current_version != expected_version {
        let current_row: Option<LimitOverride> = sqlx::query(
            "SELECT limit_key, limit_value, version, updated_at, updated_by \
             FROM app.limits WHERE limit_key = $1",
        )
        .bind(limit_key)
        .fetch_optional(pool)
        .await?
        .as_ref()
        .map(row_to_override)
        .transpose()?;
        tx.rollback().await?;
        return Ok(LimitWriteOutcome::VersionConflict {
            current: current_row,
        });
    }
    let row = if let Some((from_value, version)) = current {
        let updated = sqlx::query(
            "UPDATE app.limits SET limit_value = $2, version = version + 1, \
             updated_by = $3, updated_at = clock_timestamp() \
             WHERE limit_key = $1 AND version = $4 \
             RETURNING limit_key, limit_value, version, updated_at, updated_by",
        )
        .bind(limit_key)
        .bind(value)
        .bind(actor)
        .bind(version)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = updated else {
            tx.rollback().await?;
            return Ok(LimitWriteOutcome::VersionConflict { current: None });
        };
        crate::security::append_audit(
            &mut tx,
            &crate::security::NewAudit {
                event_type: "limit.updated".to_string(),
                actor_type: if actor.starts_with("user:") {
                    "user".to_string()
                } else if actor.starts_with("api_key:") {
                    "api_key".to_string()
                } else {
                    "system".to_string()
                },
                actor_id: Some(actor.to_string()),
                subject_type: Some("limit".to_string()),
                subject_id: Some(limit_key.to_string()),
                payload: serde_json::json!({
                    "limit_key": limit_key,
                    "from": from_value,
                    "to": value,
                    "version": version + 1,
                }),
            },
        )
        .await?;
        row
    } else {
        let inserted = sqlx::query(
            "INSERT INTO app.limits (limit_key, limit_value, version, updated_by) \
             VALUES ($1, $2, 1, $3) \
             ON CONFLICT (limit_key) DO NOTHING \
             RETURNING limit_key, limit_value, version, updated_at, updated_by",
        )
        .bind(limit_key)
        .bind(value)
        .bind(actor)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = inserted else {
            tx.rollback().await?;
            return Ok(LimitWriteOutcome::VersionConflict { current: None });
        };
        crate::security::append_audit(
            &mut tx,
            &crate::security::NewAudit {
                event_type: "limit.updated".to_string(),
                actor_type: if actor.starts_with("user:") {
                    "user".to_string()
                } else if actor.starts_with("api_key:") {
                    "api_key".to_string()
                } else {
                    "system".to_string()
                },
                actor_id: Some(actor.to_string()),
                subject_type: Some("limit".to_string()),
                subject_id: Some(limit_key.to_string()),
                payload: serde_json::json!({
                    "limit_key": limit_key,
                    "from": null,
                    "to": value,
                    "version": 1,
                }),
            },
        )
        .await?;
        row
    };
    let updated = row_to_override(&row)?;
    tx.commit().await?;
    Ok(LimitWriteOutcome::Updated(updated))
}
