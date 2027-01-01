use std::collections::{HashMap, HashSet};

use sqlx::{Executor, PgPool, Postgres, Row};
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
        expected_epoch: None,
    };
    Ok(apply_evaluations(pool, &[row], None).await? != (0, 0))
}

pub async fn count_members<'e, E>(exec: E, segment_id: Uuid) -> Result<i64>
where
    E: Executor<'e, Database = Postgres>,
{
    let n: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM segments.segment_membership WHERE segment_id = $1",
    )
    .bind(segment_id)
    .fetch_one(exec)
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

pub struct StaticCandidateImport {
    pub existing: HashSet<String>,
    pub profiles: HashMap<String, (String, bool)>,
    pub inserted: i64,
}

async fn lock_static_list_def(tx: &mut sqlx::PgConnection, segment_id: Uuid) -> Result<i32> {
    let row: Option<(String, String, i32)> = sqlx::query_as(
        "SELECT kind, membership_origin, rule_version FROM segments.segment_defs \
         WHERE segment_id=$1 AND status <> 'deleted' FOR UPDATE",
    )
    .bind(segment_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((kind, origin, rule_version)) = row else {
        return Err(crate::StorageError::NotFound("segment not found".into()));
    };
    if kind != "static" {
        return Err(crate::StorageError::Conflict(
            "segment_not_static: CSV upload requires a static segment".into(),
        ));
    }
    if origin == "snapshot" {
        return Err(crate::StorageError::Conflict(
            "segment_frozen: snapshot membership is immutable".into(),
        ));
    }
    Ok(rule_version)
}

async fn finish_static_import(
    tx: &mut sqlx::PgConnection,
    segment_id: Uuid,
    rule_version: i32,
    received: usize,
    inserted: i64,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO segments.segment_runs (segment_id, run_type, rule_version, status, \
         users_evaluated, members_added, completed_at) \
         VALUES ($1, 'static_import', $2, 'completed', $3, $4, clock_timestamp())",
    )
    .bind(segment_id)
    .bind(rule_version)
    .bind(received as i32)
    .bind(inserted as i32)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE segments.segment_defs d SET \
           member_count = (SELECT count(*) FROM segments.segment_membership m \
                           WHERE m.segment_id = d.segment_id), \
           evaluated_at = clock_timestamp(), updated_at = clock_timestamp() \
         WHERE d.segment_id = $1",
    )
    .bind(segment_id)
    .execute(&mut *tx)
    .await?;
    Ok(())
}

/// Low-level static insert used by tests/internal callers. It still takes
/// consistent locks, rejects frozen snapshot targets and recounts atomically.
pub async fn import_static_members(
    pool: &PgPool,
    segment_id: Uuid,
    rule_version: i32,
    user_ids: &[String],
) -> Result<i64> {
    let mut tx = pool.begin().await?;
    lock_privacy_shared(&mut tx).await?;
    let _ = lock_static_list_def(&mut tx, segment_id).await?;
    let inserted: i64 = if user_ids.is_empty() {
        0
    } else {
        sqlx::query(
            "INSERT INTO segments.segment_membership (segment_id, user_id, rule_version, source) \
             SELECT $1, u, $3, 'static_import' FROM unnest($2::text[]) AS t(u) \
             WHERE char_length(u) BETWEEN 1 AND 128 AND u !~ '\\s' \
             ON CONFLICT (segment_id, user_id) DO NOTHING",
        )
        .bind(segment_id)
        .bind(user_ids)
        .bind(rule_version)
        .execute(&mut *tx)
        .await?
        .rows_affected() as i64
    };
    finish_static_import(&mut tx, segment_id, rule_version, user_ids.len(), inserted).await?;
    tx.commit().await?;
    Ok(inserted)
}

/// Public CSV path: classify profiles and insert accepted active identities in
/// one transaction while holding the privacy/defence locks. Concurrent
/// uploads serialize on the segment row and report consistent acceptance.
pub async fn import_static_candidates(
    pool: &PgPool,
    segment_id: Uuid,
    candidate_ids: &[String],
) -> Result<StaticCandidateImport> {
    let mut tx = pool.begin().await?;
    lock_privacy_shared(&mut tx).await?;
    // Lock profile rows before the segment definition so merges (profiles
    // first) and uploads share a consistent order; erasure waits on the
    // shared privacy lock and cannot interleave.
    let profile_rows: Vec<(String, String, bool)> = if candidate_ids.is_empty() {
        Vec::new()
    } else {
        sqlx::query_as(
            "SELECT user_id, status, erased_at IS NOT NULL \
             FROM identity.profiles WHERE user_id = ANY($1) \
             ORDER BY user_id FOR SHARE",
        )
        .bind(candidate_ids)
        .fetch_all(&mut *tx)
        .await?
    };
    let mut profiles: HashMap<String, (String, bool)> = HashMap::new();
    for (user_id, status, erased) in profile_rows {
        profiles.insert(user_id, (status, erased));
    }
    let rule_version: i32 = lock_static_list_def(&mut tx, segment_id).await?;
    let existing: HashSet<String> = if candidate_ids.is_empty() {
        HashSet::new()
    } else {
        sqlx::query_scalar::<_, String>(
            "SELECT user_id FROM segments.segment_membership \
             WHERE segment_id = $1 AND user_id = ANY($2)",
        )
        .bind(segment_id)
        .bind(candidate_ids)
        .fetch_all(&mut *tx)
        .await?
        .into_iter()
        .collect()
    };
    let accepted: Vec<String> = candidate_ids
        .iter()
        .filter(|uid| {
            !existing.contains(*uid)
                && profiles
                    .get(*uid)
                    .is_some_and(|(status, erased)| status == "active" && !erased)
        })
        .cloned()
        .collect();
    let inserted: i64 = if accepted.is_empty() {
        0
    } else {
        sqlx::query(
            "INSERT INTO segments.segment_membership (segment_id, user_id, rule_version, source) \
             SELECT $1, u, $3, 'static_import' \
             FROM unnest($2::text[]) AS t(u) \
             JOIN identity.profiles p ON p.user_id = u \
               AND p.status='active' AND p.erased_at IS NULL \
             ON CONFLICT (segment_id, user_id) DO NOTHING",
        )
        .bind(segment_id)
        .bind(&accepted)
        .bind(rule_version)
        .execute(&mut *tx)
        .await?
        .rows_affected() as i64
    };
    finish_static_import(
        &mut tx,
        segment_id,
        rule_version,
        candidate_ids.len(),
        inserted,
    )
    .await?;
    tx.commit().await?;
    Ok(StaticCandidateImport {
        existing,
        profiles,
        inserted,
    })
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

/// Snapshot a ready dynamic segment's materialized membership into a separate
/// frozen static target in one locked transaction.
pub async fn snapshot_segment(
    pool: &PgPool,
    source_id: Uuid,
    name: &str,
    created_by: Option<&str>,
) -> Result<Segment> {
    let mut tx = pool.begin().await?;
    lock_privacy_shared(&mut tx).await?;
    let source: Option<(i32, String, String, String)> = sqlx::query_as(
        "SELECT rule_version, kind, membership_origin, membership_status \
         FROM segments.segment_defs WHERE segment_id=$1 AND status <> 'deleted' \
         FOR UPDATE",
    )
    .bind(source_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((src_rv, kind, origin, status)) = source else {
        return Err(crate::StorageError::NotFound("segment not found".into()));
    };
    if kind != "dynamic" || origin != "dynamic" {
        return Err(crate::StorageError::Conflict(
            "segment_not_dynamic: snapshot requires a dynamic segment".into(),
        ));
    }
    let _ = status;
    let effective: String = sqlx::query_scalar("SELECT segments.segment_effective_status($1)")
        .bind(source_id)
        .fetch_one(&mut *tx)
        .await?;
    if effective != "ready" {
        return Err(crate::StorageError::Conflict(format!(
            "segment_not_ready: rule version {src_rv} is {effective}"
        )));
    }
    let stale: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM segments.segment_membership \
         WHERE segment_id=$1 AND rule_version <> $2)",
    )
    .bind(source_id)
    .bind(src_rv)
    .fetch_one(&mut *tx)
    .await?;
    if stale {
        return Err(crate::StorageError::Conflict(format!(
            "segment_not_ready: rule version {src_rv} membership is incomplete"
        )));
    }
    let target_id: Uuid = sqlx::query_scalar(
        "INSERT INTO segments.segment_defs \
           (name, description, kind, rule, mode, membership_origin, membership_status, \
            created_by, captured_at) \
         VALUES ($1, NULL, 'static', NULL, 'static', 'snapshot', 'ready', $2, clock_timestamp()) \
         RETURNING segment_id",
    )
    .bind(name)
    .bind(created_by)
    .fetch_one(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO segments.segment_membership (segment_id, user_id, rule_version, source) \
         SELECT $1, m.user_id, 1, 'snapshot' \
         FROM segments.segment_membership m \
         JOIN identity.profiles p ON p.user_id = m.user_id \
           AND p.status='active' AND p.erased_at IS NULL \
         WHERE m.segment_id = $2 \
         ON CONFLICT (segment_id, user_id) DO NOTHING",
    )
    .bind(target_id)
    .bind(source_id)
    .execute(&mut *tx)
    .await?;
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM segments.segment_membership WHERE segment_id = $1",
    )
    .bind(target_id)
    .fetch_one(&mut *tx)
    .await?;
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
         (segment_id, target_segment_id, rule_version, capture_kind, status, member_count, \
          completed_at) \
         VALUES ($1, $2, $3, 'membership', 'completed', $4, clock_timestamp())",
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
