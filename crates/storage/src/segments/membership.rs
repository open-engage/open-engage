use std::collections::HashMap;

use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::Result;

use super::*;

pub async fn apply_membership(
    pool: &PgPool,
    segment_id: Uuid,
    user_id: &str,
    matched: bool,
    rule_version: i32,
) -> Result<bool> {
    let row = Evaluation {
        segment_id,
        user_id,
        matched,
        rule_version,
    };
    Ok(apply_evaluations(pool, &[row], None).await? != (0, 0))
}

pub async fn count_members(pool: &PgPool, segment_id: Uuid) -> Result<i64> {
    let n: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM segments.segment_membership WHERE segment_id = $1",
    )
    .bind(segment_id)
    .fetch_one(pool)
    .await?;
    Ok(n)
}

fn membership_from_row(r: &sqlx::postgres::PgRow) -> Membership {
    Membership {
        segment_id: r.get("segment_id"),
        user_id: r.get("user_id"),
        rule_version: r.get("rule_version"),
        source: r.get("source"),
        matched_at: r.get("matched_at"),
        evaluated_at: r.get("evaluated_at"),
        attributes: r.try_get("attributes").ok().flatten(),
    }
}

pub async fn list_members(
    pool: &PgPool,
    segment_id: Uuid,
    offset: i64,
    limit: i64,
    with_attributes: bool,
) -> Result<Vec<Membership>> {
    let sql = if with_attributes {
        "SELECT m.segment_id, m.user_id, m.rule_version, m.source, m.matched_at, \
         m.evaluated_at, p.attributes FROM segments.segment_membership m \
         LEFT JOIN identity.profiles p ON p.user_id = m.user_id \
         WHERE m.segment_id = $1 ORDER BY m.matched_at DESC, m.user_id DESC LIMIT $2 OFFSET $3"
    } else {
        "SELECT segment_id, user_id, rule_version, source, matched_at, evaluated_at \
         FROM segments.segment_membership WHERE segment_id = $1 \
         ORDER BY matched_at DESC, user_id DESC LIMIT $2 OFFSET $3"
    };
    let rows = sqlx::query(sql)
        .bind(segment_id)
        .bind(limit)
        .bind(offset)
        .fetch_all(pool)
        .await?;
    Ok(rows.iter().map(membership_from_row).collect())
}

/// A scheduled journey takes a snapshot of identifiers, then releases the
/// connection before starting any runs.
pub async fn member_ids(pool: &PgPool, segment_id: Uuid) -> Result<Vec<String>> {
    Ok(sqlx::query_scalar(
        "SELECT user_id FROM segments.segment_membership
         WHERE segment_id = $1 ORDER BY matched_at, user_id",
    )
    .bind(segment_id)
    .fetch_all(pool)
    .await?)
}

/// Static CSV import: inserts accepted rows, a completed run row, and
/// refreshes def counters in one transaction. Returns inserted count.
pub async fn import_static_members(
    pool: &PgPool,
    segment_id: Uuid,
    rule_version: i32,
    user_ids: &[String],
) -> Result<i64> {
    let mut tx = pool.begin().await?;
    let inserted: i64 = if user_ids.is_empty() {
        0
    } else {
        sqlx::query(
            "INSERT INTO segments.segment_membership (segment_id, user_id, rule_version, source) \
             SELECT $1, u, $3, 'static_import' FROM unnest($2::text[]) AS t(u) \
             ON CONFLICT (segment_id, user_id) DO NOTHING",
        )
        .bind(segment_id)
        .bind(user_ids)
        .bind(rule_version)
        .execute(&mut *tx)
        .await?
        .rows_affected() as i64
    };
    let run_id: Uuid = sqlx::query_scalar(
        "INSERT INTO segments.segment_runs (segment_id, run_type, rule_version, status, \
         users_evaluated, members_added, completed_at) \
         VALUES ($1, 'static_import', $2, 'completed', $3, $4, clock_timestamp()) RETURNING run_id",
    )
    .bind(segment_id)
    .bind(rule_version)
    .bind(user_ids.len() as i32)
    .bind(inserted as i32)
    .fetch_one(&mut *tx)
    .await?;
    let _ = run_id;
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM segments.segment_membership WHERE segment_id = $1",
    )
    .bind(segment_id)
    .fetch_one(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE segments.segment_defs SET member_count = $2, evaluated_at = clock_timestamp(), \
         updated_at = clock_timestamp() WHERE segment_id = $1",
    )
    .bind(segment_id)
    .bind(count)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(inserted)
}

/// Candidate ids that are already members of `segment_id` (batched lookup
/// for static CSV imports; avoids loading the full membership).
pub async fn members_among(
    pool: &PgPool,
    segment_id: Uuid,
    user_ids: &[String],
) -> Result<Vec<String>> {
    let mut out = Vec::new();
    for chunk in user_ids.chunks(5000) {
        let rows: Vec<(String,)> = sqlx::query_as(
            "SELECT user_id FROM segments.segment_membership \
             WHERE segment_id = $1 AND user_id = ANY($2)",
        )
        .bind(segment_id)
        .bind(chunk)
        .fetch_all(pool)
        .await?;
        out.extend(rows.into_iter().map(|r| r.0));
    }
    Ok(out)
}

/// Existence/erased status for a batch of profiles (unknown ids absent).
pub async fn profile_statuses(
    pool: &PgPool,
    user_ids: &[String],
) -> Result<HashMap<String, (String, bool)>> {
    let mut out = HashMap::new();
    for chunk in user_ids.chunks(5000) {
        let rows: Vec<(String, String, bool)> = sqlx::query_as(
            "SELECT user_id, status, erased_at IS NOT NULL \
             FROM identity.profiles WHERE user_id = ANY($1)",
        )
        .bind(chunk)
        .fetch_all(pool)
        .await?;
        for (user_id, status, erased) in rows {
            out.insert(user_id, (status, erased));
        }
    }
    Ok(out)
}

/// Snapshot-to-static in one transaction.
pub async fn snapshot_segment(
    pool: &PgPool,
    source_id: Uuid,
    name: &str,
    created_by: Option<&str>,
) -> Result<Segment> {
    let mut tx = pool.begin().await?;
    let target_id: Uuid = sqlx::query_scalar(
        "INSERT INTO segments.segment_defs (name, description, kind, rule, mode, created_by) \
         VALUES ($1, NULL, 'static', NULL, 'static', $2) RETURNING segment_id",
    )
    .bind(name)
    .bind(created_by)
    .fetch_one(&mut *tx)
    .await?;
    let src_rv: i32 =
        sqlx::query_scalar("SELECT rule_version FROM segments.segment_defs WHERE segment_id = $1")
            .bind(source_id)
            .fetch_one(&mut *tx)
            .await?;
    let copied = sqlx::query(
        "INSERT INTO segments.segment_membership (segment_id, user_id, rule_version, source) \
         SELECT $1, user_id, 1, 'snapshot' FROM segments.segment_membership \
         WHERE segment_id = $2",
    )
    .bind(target_id)
    .bind(source_id)
    .execute(&mut *tx)
    .await?;
    let count = copied.rows_affected() as i64;
    sqlx::query(
        "UPDATE segments.segment_defs SET member_count = $2, evaluated_at = clock_timestamp() \
         WHERE segment_id = $1",
    )
    .bind(target_id)
    .bind(count)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO segments.segment_snapshots \
         (segment_id, target_segment_id, rule_version, status, member_count, completed_at) \
         VALUES ($1, $2, $3, 'completed', $4, clock_timestamp())",
    )
    .bind(source_id)
    .bind(target_id)
    .bind(src_rv)
    .bind(count)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    match get_segment(pool, target_id).await? {
        Some(s) => Ok(s),
        None => Err(crate::StorageError::NotFound("snapshot vanished".into())),
    }
}
