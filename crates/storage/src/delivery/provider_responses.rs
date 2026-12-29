//! Provider response captures for the delivery-log inspector.
//! Bounded and credential-free: callers pass allow-listed headers and a
//! body already truncated to 4096 chars by the connectors crate.

use serde_json::Value;
use sqlx::{Executor, PgPool, Postgres, Row};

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
    let body_text = body.map(|b| b.chars().take(4096).collect::<String>());
    let truncated = body.is_some_and(|b| b.chars().count() > 4096);
    sqlx::query(
        "INSERT INTO delivery.provider_responses \
         (source, record_id, status_code, response_headers, response_body, truncated) \
         VALUES ($1,$2,$3,$4,$5,$6)",
    )
    .bind(source)
    .bind(record_id)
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
    let row = sqlx::query(
        "SELECT status_code, response_headers, response_body, truncated \
         FROM delivery.provider_responses \
         WHERE source=$1 AND record_id=$2 \
         ORDER BY created_at DESC LIMIT 1",
    )
    .bind(source)
    .bind(record_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.as_ref().map(|row| ProviderResponseRecord {
        status_code: row.try_get("status_code").ok().flatten(),
        headers: row.try_get("response_headers").unwrap_or(Value::Null),
        body: row.try_get("response_body").ok().flatten(),
        truncated: row.try_get("truncated").unwrap_or(false),
    }))
}
