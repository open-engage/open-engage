//! Provider response captures for the delivery-log inspector.
//! Bounded and credential-free: callers pass allow-listed headers and a
//! body already truncated to 4096 chars by the connectors crate.

use serde_json::Value;
use sqlx::{Executor, PgPool, Postgres, Row};
use uuid::Uuid;

use super::*;

#[derive(Debug, Clone)]
pub struct ProviderResponseRecord {
    pub status_code: Option<i32>,
    pub headers: Value,
    pub body: Option<String>,
    pub truncated: bool,
}

pub async fn insert_provider_response<'e, E>(
    exec: E,
    source: &str,
    record_id: &str,
    status_code: Option<i32>,
    headers: &Value,
    body: Option<&str>,
) -> Result<()>
where
    E: Executor<'e, Database = Postgres>,
{
    insert_scoped_provider_response(
        exec,
        source,
        record_id,
        None,
        None,
        status_code,
        headers,
        body,
    )
    .await
}

/// Connection/provider-scoped capture (`source` may be `webhook`, `send` or
/// `test`). Keeps legacy callers on the unscoped wrapper above.
#[allow(clippy::too_many_arguments)]
pub async fn insert_scoped_provider_response<'e, E>(
    exec: E,
    source: &str,
    record_id: &str,
    connection_id: Option<Uuid>,
    provider_key: Option<&str>,
    status_code: Option<i32>,
    headers: &Value,
    body: Option<&str>,
) -> Result<()>
where
    E: Executor<'e, Database = Postgres>,
{
    let body_text = body.map(|b| b.chars().take(4096).collect::<String>());
    let truncated = body.is_some_and(|b| b.chars().count() > 4096);
    sqlx::query(
        "INSERT INTO delivery.provider_responses \
         (source, record_id, connection_id, provider_key, status_code, response_headers, response_body, truncated) \
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
    )
    .bind(source)
    .bind(record_id)
    .bind(connection_id)
    .bind(provider_key)
    .bind(status_code)
    .bind(headers)
    .bind(body_text)
    .bind(truncated)
    .execute(exec)
    .await?;
    Ok(())
}

pub async fn latest_provider_response(
    pool: &PgPool,
    source: &str,
    record_id: &str,
) -> Result<Option<ProviderResponseRecord>> {
    latest_scoped_provider_response(pool, source, record_id, None).await
}

/// Latest capture for `(source, record_id)`, optionally restricted to a
/// connection or provider key.
pub async fn latest_scoped_provider_response(
    pool: &PgPool,
    source: &str,
    record_id: &str,
    connection_id: Option<Uuid>,
) -> Result<Option<ProviderResponseRecord>> {
    let row = sqlx::query(
        "SELECT status_code, response_headers, response_body, truncated \
         FROM delivery.provider_responses \
         WHERE source=$1 AND record_id=$2 \
           AND ($3::uuid IS NULL OR connection_id=$3) \
         ORDER BY created_at DESC LIMIT 1",
    )
    .bind(source)
    .bind(record_id)
    .bind(connection_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.as_ref().map(|row| ProviderResponseRecord {
        status_code: row.try_get("status_code").ok().flatten(),
        headers: row.try_get("response_headers").unwrap_or(Value::Null),
        body: row.try_get("response_body").ok().flatten(),
        truncated: row.try_get("truncated").unwrap_or(false),
    }))
}
