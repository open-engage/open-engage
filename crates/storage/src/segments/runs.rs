use sqlx::PgPool;
use uuid::Uuid;

use crate::Result;

pub async fn create_run(
    pool: &PgPool,
    segment_id: Uuid,
    run_type: &str,
    rule_version: i32,
) -> Result<Uuid> {
    let id: Uuid = sqlx::query_scalar(
        "INSERT INTO segments.segment_runs (segment_id, run_type, rule_version) \
         VALUES ($1, $2, $3) RETURNING run_id",
    )
    .bind(segment_id)
    .bind(run_type)
    .bind(rule_version)
    .fetch_one(pool)
    .await?;
    Ok(id)
}

pub async fn complete_run(
    pool: &PgPool,
    run_id: Uuid,
    users_evaluated: i32,
    added: i32,
    removed: i32,
    member_count: i64,
) -> Result<()> {
    sqlx::query(
        "UPDATE segments.segment_runs SET status = 'completed', users_evaluated = $2, \
         members_added = $3, members_removed = $4, member_count = $5, \
         completed_at = clock_timestamp() WHERE run_id = $1",
    )
    .bind(run_id)
    .bind(users_evaluated)
    .bind(added)
    .bind(removed)
    .bind(member_count)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn fail_run(pool: &PgPool, run_id: Uuid, error: &str) -> Result<()> {
    sqlx::query(
        "UPDATE segments.segment_runs SET status = 'failed', error = $2, \
         completed_at = clock_timestamp() WHERE run_id = $1",
    )
    .bind(run_id)
    .bind(error)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn mark_reconciled(pool: &PgPool, segment_id: Uuid, member_count: i64) -> Result<()> {
    sqlx::query(
        "UPDATE segments.segment_defs SET reconciled_at = clock_timestamp(), \
         evaluated_at = clock_timestamp(), member_count = $2, updated_at = clock_timestamp() \
         WHERE segment_id = $1",
    )
    .bind(segment_id)
    .bind(member_count)
    .execute(pool)
    .await?;
    Ok(())
}
