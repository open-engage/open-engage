use chrono::{DateTime, Utc};
use sqlx::{Executor, Postgres};
use uuid::Uuid;

use super::model::*;
use super::*;

// ---------------------------------------------------------------------------
// Templates
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
pub async fn insert_template<'e, E>(
    exec: E,
    name: &str,
    channel: &str,
    status: &str,
    subject: Option<&str>,
    body: &str,
    from_email: Option<&str>,
    from_name: Option<&str>,
    reply_to: Option<&str>,
    created_by: &str,
) -> Result<TemplateRecord>
where
    E: Executor<'e, Database = Postgres>,
{
    let row = sqlx::query(&format!(
        "INSERT INTO delivery.templates (name,channel,status,subject,body,from_email,from_name,reply_to,created_by) \
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9) RETURNING {TEMPLATE_COLS}"
    ))
    .bind(name)
    .bind(channel)
    .bind(status)
    .bind(subject)
    .bind(body)
    .bind(from_email)
    .bind(from_name)
    .bind(reply_to)
    .bind(created_by)
    .fetch_one(exec)
    .await?;
    Ok(template_from(&row))
}

pub async fn get_template<'e, E>(exec: E, id: Uuid) -> Result<Option<TemplateRecord>>
where
    E: Executor<'e, Database = Postgres>,
{
    let row = sqlx::query(&format!(
        "SELECT {TEMPLATE_COLS} FROM delivery.templates WHERE template_id=$1"
    ))
    .bind(id)
    .fetch_optional(exec)
    .await?;
    Ok(row.as_ref().map(template_from))
}

pub async fn list_templates<'e, E>(
    exec: E,
    channel: Option<&str>,
    after: Option<(DateTime<Utc>, Uuid)>,
    limit: i64,
) -> Result<Vec<TemplateRecord>>
where
    E: Executor<'e, Database = Postgres>,
{
    let rows = sqlx::query(&format!(
        "SELECT {TEMPLATE_COLS} FROM delivery.templates \
         WHERE ($1::text IS NULL OR channel=$1) \
         AND ($2::timestamptz IS NULL OR (created_at,template_id) < ($2,$3)) \
         ORDER BY created_at DESC, template_id DESC LIMIT $4"
    ))
    .bind(channel)
    .bind(after.map(|a| a.0))
    .bind(after.map(|a| a.1))
    .bind(limit)
    .fetch_all(exec)
    .await?;
    Ok(rows.iter().map(template_from).collect())
}
