use std::collections::HashMap;

use serde_json::Value;
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::Result;

use super::jobs::enqueue_reconcile;
use super::*;

const SEGMENT_SELECT: &str = "SELECT s.segment_id, s.name, s.description, s.kind, s.rule, \
    s.rule_version, s.mode, s.planner_mode, EXTRACT(EPOCH FROM s.freshness_slo)::bigint AS slo_secs, \
    s.status, s.membership_origin, s.membership_status, s.captured_at, \
    s.capture_error AS membership_error, s.member_count, s.evaluated_at, s.reconciled_at, \
    s.created_by, s.created_at, s.updated_at \
    FROM segments.segment_defs s";

fn run_from_row(row: &sqlx::postgres::PgRow) -> SegmentRun {
    SegmentRun {
        run_id: row.get("run_id"),
        segment_id: row.get("segment_id"),
        run_type: row.get("run_type"),
        status: row.get("status"),
        rule_version: row.get("rule_version"),
        users_evaluated: row.get("users_evaluated"),
        members_added: row.get("members_added"),
        members_removed: row.get("members_removed"),
        member_count: row.get("member_count"),
        started_at: row.get("started_at"),
        completed_at: row.get("completed_at"),
        error: row.get("error"),
    }
}

fn segment_from_row(row: &sqlx::postgres::PgRow) -> Segment {
    Segment {
        segment_id: row.get("segment_id"),
        name: row.get("name"),
        description: row.get("description"),
        kind: row.get("kind"),
        rule: row.get("rule"),
        rule_version: row.get("rule_version"),
        mode: row.get("mode"),
        planner_mode: row.get("planner_mode"),
        freshness_slo_secs: row.get("slo_secs"),
        status: row.get("status"),
        membership_origin: row.get("membership_origin"),
        membership_status: row.get("membership_status"),
        captured_at: row.get("captured_at"),
        membership_error: row.get("membership_error"),
        member_count: row.get("member_count"),
        evaluated_at: row.get("evaluated_at"),
        reconciled_at: row.get("reconciled_at"),
        created_by: row.get("created_by"),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
        snapshot_of: row.try_get("snapshot_of").ok().flatten(),
        snapshot_rule_version: row.try_get("snapshot_rule_version").ok().flatten(),
        member_count_exact: true,
        last_run: None,
    }
}

pub async fn get_segment(pool: &PgPool, segment_id: Uuid) -> Result<Option<Segment>> {
    let row = sqlx::query(&format!(
        "{SEGMENT_SELECT} WHERE s.segment_id = $1 AND s.status <> 'deleted'"
    ))
    .bind(segment_id)
    .fetch_optional(pool)
    .await?;
    match row {
        Some(r) => Ok(enrich_many(pool, vec![segment_from_row(&r)]).await?.pop()),
        None => Ok(None),
    }
}

/// Batched enrichment for a page of segments: last runs, current-version
/// segment jobs, completed reconcile versions and snapshot provenance.
async fn enrich_many(pool: &PgPool, mut segments: Vec<Segment>) -> Result<Vec<Segment>> {
    if segments.is_empty() {
        return Ok(segments);
    }
    let ids: Vec<Uuid> = segments.iter().map(|s| s.segment_id).collect();

    let run_rows = sqlx::query(
        "SELECT DISTINCT ON (segment_id) run_id, segment_id, run_type, status, rule_version, \
         users_evaluated, members_added, members_removed, member_count, started_at, completed_at, error \
         FROM segments.segment_runs WHERE segment_id = ANY($1) \
         ORDER BY segment_id, started_at DESC, run_id DESC",
    )
    .bind(&ids)
    .fetch_all(pool)
    .await?;
    let mut runs: HashMap<Uuid, SegmentRun> = HashMap::new();
    for r in &run_rows {
        let run = run_from_row(r);
        runs.insert(run.segment_id, run);
    }

    let status_rows: Vec<(Uuid, String)> = sqlx::query_as(
        "SELECT id, segments.segment_effective_status(id) \
         FROM unnest($1::uuid[]) AS t(id)",
    )
    .bind(&ids)
    .fetch_all(pool)
    .await?;
    let effective: HashMap<Uuid, String> = status_rows.into_iter().collect();

    let snap_rows = sqlx::query(
        "SELECT DISTINCT ON (target_segment_id) segment_id, target_segment_id, rule_version \
         FROM segments.segment_snapshots WHERE target_segment_id = ANY($1) \
           AND capture_kind = 'membership' AND status = 'completed' \
         ORDER BY target_segment_id, COALESCE(completed_at, started_at) DESC, snapshot_id DESC",
    )
    .bind(&ids)
    .fetch_all(pool)
    .await?;
    let mut snapshots: HashMap<Uuid, (Option<Uuid>, i32)> = HashMap::new();
    for r in &snap_rows {
        snapshots.insert(
            r.get("target_segment_id"),
            (r.get("segment_id"), r.get("rule_version")),
        );
    }

    for seg in &mut segments {
        seg.last_run = runs.remove(&seg.segment_id);
        seg.membership_status = effective
            .get(&seg.segment_id)
            .cloned()
            .unwrap_or_else(|| "failed".into());
        seg.member_count_exact = seg.membership_status == "ready";
        if let Some((Some(source), rule_version)) = snapshots.get(&seg.segment_id) {
            seg.snapshot_of = Some(*source);
            seg.snapshot_rule_version = Some(*rule_version);
        }
    }
    Ok(segments)
}

pub async fn list_segments(
    pool: &PgPool,
    kind: Option<&str>,
    q: Option<&str>,
    offset: i64,
    limit: i64,
) -> Result<Vec<Segment>> {
    let rows = sqlx::query(&format!(
        "{SEGMENT_SELECT} WHERE s.status <> 'deleted' \
         AND ($1::text IS NULL OR s.kind = $1) \
         AND ($2::text IS NULL OR s.name ILIKE '%' || $2 || '%') \
         ORDER BY s.created_at DESC, s.segment_id DESC LIMIT $3 OFFSET $4"
    ))
    .bind(kind)
    .bind(q)
    .bind(limit)
    .bind(offset)
    .fetch_all(pool)
    .await?;
    let segments: Vec<Segment> = rows.iter().map(segment_from_row).collect();
    enrich_many(pool, segments).await
}

pub async fn list_dynamic_segments(pool: &PgPool) -> Result<Vec<Segment>> {
    let rows = sqlx::query(&format!(
        "{SEGMENT_SELECT} WHERE s.status = 'active' AND s.kind = 'dynamic' ORDER BY s.segment_id"
    ))
    .fetch_all(pool)
    .await?;
    Ok(rows.iter().map(segment_from_row).collect())
}

pub async fn segment_in_use(pool: &PgPool, segment_id: Uuid) -> Result<bool> {
    let row: (bool,) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM journeys.journey_defs d \
          JOIN journeys.journey_revisions r ON r.journey_id = d.journey_id \
           AND r.version = d.active_version \
          WHERE d.status = 'active' \
           AND r.definition->'trigger'->>'segment_id' = $1::text)",
    )
    .bind(segment_id)
    .fetch_one(pool)
    .await?;
    Ok(row.0)
}

async fn record_change(
    conn: &mut sqlx::PgConnection,
    id: Uuid,
    version: i32,
    event_type: &str,
    actor: Option<&str>,
    backfill: bool,
) -> Result<()> {
    if backfill {
        let run: Uuid = sqlx::query_scalar(
            "INSERT INTO segments.segment_runs (segment_id, run_type, rule_version) \
             VALUES ($1, 'reconcile', $2) RETURNING run_id",
        )
        .bind(id)
        .bind(version)
        .fetch_one(&mut *conn)
        .await?;
        enqueue_reconcile(
            conn,
            id,
            version,
            Some(run),
            Some(&format!("segment-reconcile:{id}:{version}")),
        )
        .await?;
    }
    let actor_type = match actor {
        Some(a) if a.starts_with("api_key:") => "api_key",
        Some(a) if a.starts_with("user:") => "user",
        _ => "system",
    };
    crate::security::append_audit(
        conn,
        &crate::security::NewAudit {
            event_type: event_type.into(),
            actor_type: actor_type.into(),
            actor_id: actor.map(str::to_owned),
            subject_type: Some("segment".into()),
            subject_id: Some(id.to_string()),
            payload: serde_json::json!({"rule_version":version,"backfill":backfill}),
        },
    )
    .await?;
    Ok(())
}

const PLANNER_MODES: [&str; 3] = ["inherit", "legacy", "planned"];

fn validate_planner_mode(planner_mode: &str) -> Result<()> {
    if PLANNER_MODES.contains(&planner_mode) {
        return Ok(());
    }
    Err(crate::StorageError::Invalid(
        "segment_planner_mode.invalid: planner_mode must be inherit, legacy or planned".into(),
    ))
}

pub async fn create_segment(
    pool: &PgPool,
    name: &str,
    description: Option<&str>,
    kind: &str,
    rule: Option<Value>,
    created_by: Option<&str>,
) -> Result<Segment> {
    create_segment_with_planner_mode(pool, name, description, kind, rule, None, created_by).await
}

pub async fn create_segment_with_planner_mode(
    pool: &PgPool,
    name: &str,
    description: Option<&str>,
    kind: &str,
    rule: Option<Value>,
    planner_mode: Option<&str>,
    created_by: Option<&str>,
) -> Result<Segment> {
    let planner_mode = planner_mode.unwrap_or("inherit");
    validate_planner_mode(planner_mode)?;
    let mut tx = pool.begin().await?;
    let is_rule_capture = kind == "static" && rule.is_some();
    let mode = if kind == "static" {
        "static"
    } else {
        "incremental"
    };
    let origin = match (kind, rule.is_some()) {
        ("static", true) => "snapshot",
        ("static", false) => "list",
        _ => "dynamic",
    };
    let status = if kind == "static" && rule.is_none() {
        "ready"
    } else {
        "pending"
    };
    // Static definitions never store the captured rule as an active rule.
    let stored_rule = if kind == "dynamic" {
        rule.clone()
    } else {
        None
    };
    let id: Uuid = sqlx::query_scalar(
        "INSERT INTO segments.segment_defs \
           (name, description, kind, rule, mode, membership_origin, membership_status, created_by, \
            planner_mode) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) RETURNING segment_id",
    )
    .bind(name)
    .bind(description)
    .bind(kind)
    .bind(stored_rule)
    .bind(mode)
    .bind(origin)
    .bind(status)
    .bind(created_by)
    .bind(planner_mode)
    .fetch_one(&mut *tx)
    .await?;
    if is_rule_capture {
        sqlx::query(
            "INSERT INTO segments.segment_snapshots \
               (segment_id, target_segment_id, rule_version, capture_kind, source_rule, status) \
             VALUES (NULL, $1, 1, 'rule', $2, 'pending')",
        )
        .bind(id)
        .bind(rule)
        .execute(&mut *tx)
        .await?;
        jobs::enqueue_snapshot_job(&mut tx, id).await?;
    }
    record_change(
        &mut tx,
        id,
        1,
        "segment.created",
        created_by,
        kind == "dynamic",
    )
    .await?;
    tx.commit().await?;
    match get_segment(pool, id).await? {
        Some(s) => Ok(s),
        None => Err(crate::StorageError::NotFound("segment vanished".into())),
    }
}

/// Compare against the locked definition so concurrent edits cannot reuse
/// a version or roll back the counter on a metadata-only patch.
pub async fn update_segment(
    pool: &PgPool,
    segment_id: Uuid,
    name: Option<&str>,
    description: Option<Option<String>>,
    rule: Option<Value>,
    actor: Option<&str>,
) -> Result<Segment> {
    update_segment_with_planner_mode(pool, segment_id, name, description, rule, None, actor).await
}

pub async fn update_segment_with_planner_mode(
    pool: &PgPool,
    segment_id: Uuid,
    name: Option<&str>,
    description: Option<Option<String>>,
    rule: Option<Value>,
    planner_mode: Option<&str>,
    actor: Option<&str>,
) -> Result<Segment> {
    if let Some(mode) = planner_mode {
        validate_planner_mode(mode)?;
    }
    let mut tx = pool.begin().await?;
    let (version, changed): (i32, bool) = sqlx::query_as(
        "UPDATE segments.segment_defs SET
           name=COALESCE($2,name),description=CASE WHEN $3 THEN $4 ELSE description END,
           rule=COALESCE($5::jsonb,rule),
           planner_mode=COALESCE($6,planner_mode),
           rule_version=rule_version + (rule IS DISTINCT FROM COALESCE($5::jsonb,rule))::int,
           membership_status=CASE
             WHEN kind='dynamic' AND rule IS DISTINCT FROM COALESCE($5::jsonb,rule)
             THEN 'pending' ELSE membership_status END,
           capture_error=CASE
             WHEN kind='dynamic' AND rule IS DISTINCT FROM COALESCE($5::jsonb,rule)
             THEN NULL ELSE capture_error END,
           updated_at=clock_timestamp()
         WHERE segment_id=$1 AND status <> 'deleted'
           AND (kind='dynamic' OR $5::jsonb IS NULL)
         RETURNING new.rule_version, old.rule_version <> new.rule_version",
    )
    .bind(segment_id)
    .bind(name)
    .bind(description.is_some())
    .bind(description.flatten())
    .bind(rule)
    .bind(planner_mode)
    .fetch_one(&mut *tx)
    .await?;
    record_change(
        &mut tx,
        segment_id,
        version,
        "segment.updated",
        actor,
        changed,
    )
    .await?;
    tx.commit().await?;
    match get_segment(pool, segment_id).await? {
        Some(s) => Ok(s),
        None => Err(crate::StorageError::NotFound("segment vanished".into())),
    }
}

pub async fn delete_segment(pool: &PgPool, id: Uuid, actor: &str) -> Result<()> {
    let mut tx = pool.begin().await?;
    let version: i32 = sqlx::query_scalar(
        "DELETE FROM segments.segment_defs WHERE segment_id=$1 RETURNING rule_version",
    )
    .bind(id)
    .fetch_one(&mut *tx)
    .await?;
    record_change(&mut tx, id, version, "segment.deleted", Some(actor), false).await?;
    tx.commit().await?;
    Ok(())
}

/// `(kind, membership_status)` for a non-deleted segment.
pub async fn segment_trigger_state(
    pool: &PgPool,
    segment_id: Uuid,
) -> Result<Option<(String, String)>> {
    let row: Option<(String, String)> = sqlx::query_as(
        "SELECT kind, membership_status FROM segments.segment_defs \
         WHERE segment_id = $1 AND status <> 'deleted'",
    )
    .bind(segment_id)
    .fetch_optional(pool)
    .await?;
    Ok(row)
}

/// (status, erased) for an existing profile, None when unknown.
pub async fn profile_status(pool: &PgPool, user_id: &str) -> Result<Option<(String, bool)>> {
    let row = sqlx::query(
        "SELECT status, erased_at IS NOT NULL AS erased FROM identity.profiles WHERE user_id = $1",
    )
    .bind(user_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|r| (r.get::<String, _>("status"), r.get::<bool, _>("erased"))))
}
