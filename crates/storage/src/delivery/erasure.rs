//! Connector erasure-saga storage queries (CORE-004 SQL drain).

use serde_json::Value;
use sqlx::{PgPool, Row};
use uuid::Uuid;

use super::Result;

#[derive(Debug, Clone)]
pub struct ErasureFlowRecord {
    pub flow_id: Uuid,
    pub kind: String,
    pub flow_status: String,
    pub target: Value,
    pub provider: String,
    pub connection_status: String,
    pub public_config: Value,
}

pub async fn erasure_flows(pool: &PgPool, related: &[String]) -> Result<Vec<ErasureFlowRecord>> {
    let rows = sqlx::query(
        "SELECT f.flow_id, f.kind, f.status AS flow_status, f.target, \
                c.provider, c.status AS connection_status, c.public_config \
         FROM delivery.connector_flows f \
         JOIN delivery.connector_connections c ON c.connection_id = f.connection_id \
         WHERE (f.kind = 'audience_sync' AND ( \
                  EXISTS (SELECT 1 FROM delivery.connector_deliveries d \
                          WHERE d.flow_id = f.flow_id \
                            AND d.op IN ('add','replace','upsert') \
                            AND d.status <> 'cancelled' \
                            AND (d.subject_id = ANY($1::text[]) \
                                 OR d.payload->>'user_id' = ANY($1::text[]) \
                                 OR EXISTS (SELECT 1 FROM jsonb_array_elements_text( \
                                      COALESCE(d.payload->'user_ids', '[]'::jsonb)) u \
                                    WHERE u = ANY($1::text[])))) \
                  OR (f.segment_id IS NOT NULL AND EXISTS ( \
                      SELECT 1 FROM segments.segment_membership sm \
                      WHERE sm.segment_id = f.segment_id AND sm.user_id = ANY($1::text[]))) \
                )) \
           OR (f.kind IN ('record_sync','event_forward','notification') AND EXISTS ( \
                SELECT 1 FROM delivery.connector_deliveries d \
                WHERE d.flow_id = f.flow_id \
                  AND (d.subject_id = ANY($1::text[]) \
                       OR d.payload->>'user_id' = ANY($1::text[]) \
                       OR EXISTS (SELECT 1 FROM jsonb_array_elements_text( \
                            COALESCE(d.payload->'user_ids', '[]'::jsonb)) u \
                          WHERE u = ANY($1::text[])))))",
    )
    .bind(related)
    .fetch_all(pool)
    .await?;
    let mut out = Vec::with_capacity(rows.len());
    for row in &rows {
        out.push(ErasureFlowRecord {
            flow_id: row.try_get("flow_id")?,
            kind: row.try_get("kind")?,
            flow_status: row.try_get("flow_status")?,
            target: row.try_get("target")?,
            provider: row.try_get("provider")?,
            connection_status: row.try_get("connection_status")?,
            public_config: row.try_get("public_config")?,
        });
    }
    Ok(out)
}

#[derive(Debug, Clone)]
pub struct ErasureDeliveryRow {
    pub delivery_id: Uuid,
    pub payload: Value,
    pub subject_id: Option<String>,
}

pub async fn lock_erasure_deliveries(
    conn: &mut sqlx::PgConnection,
    related: &[String],
) -> Result<Vec<ErasureDeliveryRow>> {
    let rows = sqlx::query(
        "SELECT delivery_id, payload, subject_id \
         FROM delivery.connector_deliveries \
         WHERE subject_id = ANY($1::text[]) \
            OR payload->>'user_id' = ANY($1::text[]) \
            OR EXISTS (SELECT 1 FROM jsonb_array_elements_text( \
                 COALESCE(payload->'user_ids', '[]'::jsonb)) u WHERE u = ANY($1::text[])) \
         FOR UPDATE",
    )
    .bind(related)
    .fetch_all(&mut *conn)
    .await?;
    let mut out = Vec::with_capacity(rows.len());
    for row in &rows {
        out.push(ErasureDeliveryRow {
            delivery_id: row.try_get("delivery_id")?,
            payload: row.try_get("payload").unwrap_or(Value::Null),
            subject_id: row.try_get("subject_id").ok().flatten(),
        });
    }
    Ok(out)
}

pub async fn redact_connector_delivery(
    conn: &mut sqlx::PgConnection,
    delivery_id: Uuid,
    payload: &Value,
    subject_id: Option<&str>,
) -> Result<()> {
    sqlx::query(
        "UPDATE delivery.connector_deliveries \
         SET payload=$2, subject_id=$3, request_preview='{}'::jsonb, \
             response_preview='{}'::jsonb, updated_at=clock_timestamp() \
         WHERE delivery_id=$1",
    )
    .bind(delivery_id)
    .bind(payload)
    .bind(subject_id)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn cancel_redacted_connector_delivery(
    conn: &mut sqlx::PgConnection,
    delivery_id: Uuid,
) -> Result<String> {
    let status: String = sqlx::query_scalar(
        "UPDATE delivery.connector_deliveries \
         SET payload='{}'::jsonb, subject_id=NULL, request_preview='{}'::jsonb, \
             response_preview='{}'::jsonb, \
             status=CASE WHEN status IN ('pending','failed','processing') \
                         THEN 'cancelled' ELSE status END, \
             last_error=CASE WHEN status IN ('pending','failed','processing') \
                             THEN 'profile_erased' ELSE last_error END, \
             lease_id=NULL, lease_until=NULL, updated_at=clock_timestamp() \
         WHERE delivery_id=$1 RETURNING status",
    )
    .bind(delivery_id)
    .fetch_one(&mut *conn)
    .await?;
    Ok(status)
}

pub async fn delete_redacted_connector_jobs(
    conn: &mut sqlx::PgConnection,
    delivery_id: Uuid,
) -> Result<u64> {
    let deleted = sqlx::query(
        "DELETE FROM delivery.jobs \
         WHERE kind='connector.deliver' AND payload->>'delivery_id'=$1 \
           AND status IN ('pending','failed')",
    )
    .bind(delivery_id.to_string())
    .execute(&mut *conn)
    .await?
    .rows_affected();
    Ok(deleted)
}

pub async fn connector_delivery_id_for_dedupe(
    conn: &mut sqlx::PgConnection,
    flow_id: Uuid,
    dedupe_key: &str,
) -> Result<Option<Uuid>> {
    let id: Option<Uuid> = sqlx::query_scalar(
        "SELECT delivery_id FROM delivery.connector_deliveries \
         WHERE flow_id=$1 AND dedupe_key=$2",
    )
    .bind(flow_id)
    .bind(dedupe_key)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(id)
}

pub async fn connector_flow_status(
    conn: &mut sqlx::PgConnection,
    flow_id: Uuid,
) -> Result<Option<String>> {
    let status: Option<String> =
        sqlx::query_scalar("SELECT status FROM delivery.connector_flows WHERE flow_id=$1")
            .bind(flow_id)
            .fetch_optional(&mut *conn)
            .await?;
    Ok(status)
}

pub async fn count_connector_deliveries_for_users(
    pool: &PgPool,
    related: &[String],
) -> Result<i64> {
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM delivery.connector_deliveries d \
         WHERE d.subject_id = ANY($1::text[]) \
            OR d.payload->>'user_id' = ANY($1::text[]) \
            OR EXISTS (SELECT 1 FROM jsonb_array_elements_text( \
                 COALESCE(d.payload->'user_ids', '[]'::jsonb)) u WHERE u = ANY($1::text[]))",
    )
    .bind(related)
    .fetch_one(pool)
    .await?;
    Ok(count)
}
