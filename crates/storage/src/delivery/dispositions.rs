use chrono::{DateTime, Utc};
use sqlx::PgPool;
use uuid::Uuid;

use crate::Result;

#[derive(Debug, Clone)]
pub struct DispositionRecord {
    pub source: String,
    pub record_id: String,
    pub reason: String,
    pub actor: String,
    pub original_status: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub enum DiscardOutcome {
    Discarded(DispositionRecord),
    AlreadyDiscarded(DispositionRecord),
    NotEligible {
        status: String,
        reason: &'static str,
    },
    NotFound,
}

pub fn valid_source(source: &str) -> bool {
    matches!(source, "webhook" | "send")
}

/// Durable operator disposition keyed by source + record id. Locks the
/// original row, rechecks eligibility, writes the disposition and audit in
/// the same transaction, and preserves the original status/history.
pub async fn discard_record(
    pool: &PgPool,
    source: &str,
    record_id: &str,
    reason: &str,
    actor: &str,
) -> Result<DiscardOutcome> {
    let trimmed = reason.trim();
    if !valid_source(source) {
        return Err(crate::StorageError::Invalid(
            "unknown disposition source".into(),
        ));
    }
    if record_id.is_empty() || record_id.len() > 128 {
        return Err(crate::StorageError::Invalid(
            "invalid disposition record id".into(),
        ));
    }
    if trimmed.is_empty() || trimmed.chars().count() > 500 {
        return Err(crate::StorageError::Invalid(
            "reason must be 1..=500 nonblank characters".into(),
        ));
    }
    let mut tx = pool.begin().await?;
    let current: Option<(String, Option<Uuid>, Option<DateTime<Utc>>)> = match source {
        "webhook" => {
            let id = Uuid::parse_str(record_id).map_err(|_| {
                crate::StorageError::Invalid("webhook record id must be a UUID".into())
            })?;
            sqlx::query_as(
                "SELECT status, lease_id, lease_until FROM delivery.outbound_webhook_events \
                 WHERE webhook_event_id = $1 FOR UPDATE",
            )
            .bind(id)
            .fetch_optional(&mut *tx)
            .await?
        }
        _ => {
            sqlx::query_as(
                "SELECT status, lease_id, lease_until FROM delivery.send_ledger \
                 WHERE message_id = $1 FOR UPDATE",
            )
            .bind(record_id)
            .fetch_optional(&mut *tx)
            .await?
        }
    };
    let Some((status, lease_id, lease_until)) = current else {
        tx.rollback().await?;
        return Ok(DiscardOutcome::NotFound);
    };
    let active_lease = lease_id.is_some() && lease_until.is_some_and(|until| until > Utc::now());
    if active_lease {
        tx.rollback().await?;
        return Ok(DiscardOutcome::NotEligible {
            status,
            reason: "active_lease",
        });
    }
    let eligible = match source {
        "webhook" => matches!(status.as_str(), "failed" | "dead" | "cancelled"),
        _ => matches!(
            status.as_str(),
            "failed" | "suppressed" | "bounced" | "reconciled"
        ),
    };
    if !eligible {
        tx.rollback().await?;
        return Ok(DiscardOutcome::NotEligible {
            status,
            reason: "not_terminal",
        });
    }
    let existing = sqlx::query_as::<_, (String, String, String, String, DateTime<Utc>)>(
        "SELECT reason, actor, original_status, source, created_at \
         FROM delivery.operator_dispositions WHERE source = $1 AND record_id = $2",
    )
    .bind(source)
    .bind(record_id)
    .fetch_optional(&mut *tx)
    .await?;
    if let Some((reason, actor, original_status, source, created_at)) = existing {
        tx.rollback().await?;
        return Ok(DiscardOutcome::AlreadyDiscarded(DispositionRecord {
            source,
            record_id: record_id.to_string(),
            reason,
            actor,
            original_status,
            created_at,
        }));
    }
    let row: (String, String, String, String, String, DateTime<Utc>) = sqlx::query_as(
        "INSERT INTO delivery.operator_dispositions \
         (source, record_id, reason, actor, original_status) \
         VALUES ($1, $2, $3, $4, $5) \
         RETURNING source, record_id, reason, actor, original_status, created_at",
    )
    .bind(source)
    .bind(record_id)
    .bind(trimmed)
    .bind(actor)
    .bind(&status)
    .fetch_one(&mut *tx)
    .await?;
    // Audit in the same transaction: any failure rolls the disposition back.
    crate::security::append_audit(
        &mut tx,
        &crate::security::NewAudit {
            event_type: "delivery.discarded".to_string(),
            actor_type: if actor.starts_with("user:") {
                "user".to_string()
            } else if actor.starts_with("api_key:") {
                "api_key".to_string()
            } else {
                "system".to_string()
            },
            actor_id: Some(actor.to_string()),
            subject_type: Some(source.to_string()),
            subject_id: Some(record_id.to_string()),
            payload: serde_json::json!({
                "source": source,
                "record_id": record_id,
                "reason": trimmed,
                "original_status": status,
            }),
        },
    )
    .await?;
    tx.commit().await?;
    Ok(DiscardOutcome::Discarded(DispositionRecord {
        source: row.0,
        record_id: row.1,
        reason: row.2,
        actor: row.3,
        original_status: row.4,
        created_at: row.5,
    }))
}

pub async fn is_discarded_conn(
    conn: &mut sqlx::PgConnection,
    source: &str,
    record_id: &str,
) -> Result<bool> {
    let (exists,) = sqlx::query_as::<_, (bool,)>(
        "SELECT EXISTS (SELECT 1 FROM delivery.operator_dispositions \
         WHERE source = $1 AND record_id = $2)",
    )
    .bind(source)
    .bind(record_id)
    .fetch_one(&mut *conn)
    .await?;
    Ok(exists)
}

pub async fn is_discarded(pool: &PgPool, source: &str, record_id: &str) -> Result<bool> {
    let (exists,) = sqlx::query_as::<_, (bool,)>(
        "SELECT EXISTS (SELECT 1 FROM delivery.operator_dispositions \
         WHERE source = $1 AND record_id = $2)",
    )
    .bind(source)
    .bind(record_id)
    .fetch_one(pool)
    .await?;
    Ok(exists)
}
