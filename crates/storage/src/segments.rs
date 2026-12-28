//! Segment storage: segment_defs/membership/dirty/runs/snapshots/exports
//! plus the generic delivery.jobs helpers used by the segment worker.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::Result;

#[derive(Debug, Clone)]
pub struct SegmentRun {
    pub run_id: Uuid,
    pub segment_id: Uuid,
    pub run_type: String,
    pub status: String,
    pub rule_version: i32,
    pub users_evaluated: i32,
    pub members_added: i32,
    pub members_removed: i32,
    pub member_count: Option<i64>,
    pub started_at: DateTime<Utc>,
    pub completed_at: Option<DateTime<Utc>>,
    pub error: Option<String>,
}

#[derive(Debug, Clone)]
pub struct Segment {
    pub segment_id: Uuid,
    pub name: String,
    pub description: Option<String>,
    pub kind: String,
    pub rule: Option<Value>,
    pub rule_version: i32,
    pub mode: String,
    pub freshness_slo_secs: i64,
    pub status: String,
    pub member_count: i64,
    pub evaluated_at: Option<DateTime<Utc>>,
    pub reconciled_at: Option<DateTime<Utc>>,
    pub created_by: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub snapshot_of: Option<Uuid>,
    pub snapshot_rule_version: Option<i32>,
    pub member_count_exact: bool,
    pub last_run: Option<SegmentRun>,
}

#[derive(Debug, Clone)]
pub struct Membership {
    pub segment_id: Uuid,
    pub user_id: String,
    pub rule_version: i32,
    pub source: String,
    pub matched_at: DateTime<Utc>,
    pub evaluated_at: DateTime<Utc>,
    pub attributes: Option<Value>,
}

#[derive(Debug, Clone)]
pub struct DirtyUser {
    pub user_id: String,
    pub segment_ids: Vec<Uuid>,
    pub reason: String,
    pub attempts: i32,
}

#[derive(Debug, Clone)]
pub struct ExportJob {
    pub export_id: Uuid,
    pub kind: String,
    pub status: String,
    pub params: Value,
    pub row_count: Option<i64>,
    pub file_path: Option<String>,
    pub file_bytes: Option<i64>,
    pub content_type: String,
    pub created_by: Option<String>,
    pub created_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub expires_at: Option<DateTime<Utc>>,
    pub error: Option<String>,
}

#[derive(Debug, Clone)]
pub struct Job {
    pub job_id: Uuid,
    pub kind: String,
    pub payload: Value,
    pub dedupe_key: Option<String>,
    pub attempt: i32,
    pub max_attempts: i32,
}

const SEGMENT_SELECT: &str = "SELECT s.segment_id, s.name, s.description, s.kind, s.rule, \
    s.rule_version, s.mode, EXTRACT(EPOCH FROM s.freshness_slo)::bigint AS slo_secs, \
    s.status, s.member_count, s.evaluated_at, s.reconciled_at, s.created_by, \
    s.created_at, s.updated_at \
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

async fn last_run(pool: &PgPool, segment_id: Uuid) -> Result<Option<SegmentRun>> {
    let row = sqlx::query(
        "SELECT run_id, segment_id, run_type, status, rule_version, users_evaluated, \
         members_added, members_removed, member_count, started_at, completed_at, error \
         FROM segments.segment_runs WHERE segment_id = $1 \
         ORDER BY started_at DESC, run_id DESC LIMIT 1",
    )
    .bind(segment_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|r| run_from_row(&r)))
}

async fn is_exact(pool: &PgPool, s: &Segment) -> Result<bool> {
    if s.kind != "dynamic" {
        return Ok(true);
    }
    let pending: (bool,) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM delivery.jobs WHERE kind = 'segment.reconcile' \
          AND status IN ('pending', 'processing', 'failed') \
          AND payload->>'segment_id' = $1::text) \
         OR EXISTS (SELECT 1 FROM segments.segment_runs WHERE segment_id = $1 \
          AND run_type = 'reconcile' AND status = 'running' \
          AND rule_version = $2)",
    )
    .bind(s.segment_id)
    .bind(s.rule_version)
    .fetch_one(pool)
    .await?;
    Ok(!pending.0)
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
        freshness_slo_secs: row.get("slo_secs"),
        status: row.get("status"),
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

async fn enrich(pool: &PgPool, mut s: Segment) -> Result<Segment> {
    s.member_count_exact = is_exact(pool, &s).await?;
    s.last_run = last_run(pool, s.segment_id).await?;
    // Snapshot provenance: latest snapshot row targeting this segment.
    let snap = sqlx::query(
        "SELECT segment_id, rule_version FROM segments.segment_snapshots \
         WHERE target_segment_id = $1 ORDER BY started_at DESC LIMIT 1",
    )
    .bind(s.segment_id)
    .fetch_optional(pool)
    .await?;
    if let Some(r) = snap {
        s.snapshot_of = Some(r.get("segment_id"));
        s.snapshot_rule_version = Some(r.get("rule_version"));
    }
    Ok(s)
}

pub async fn get_segment(pool: &PgPool, segment_id: Uuid) -> Result<Option<Segment>> {
    let row = sqlx::query(&format!(
        "{SEGMENT_SELECT} WHERE s.segment_id = $1 AND s.status <> 'deleted'"
    ))
    .bind(segment_id)
    .fetch_optional(pool)
    .await?;
    match row {
        Some(r) => Ok(Some(enrich(pool, segment_from_row(&r)).await?)),
        None => Ok(None),
    }
}

/// Batched enrichment for a page of segments: one query each for last
/// runs, pending reconcile jobs/runs and snapshot provenance (instead of
/// three queries per segment).
async fn enrich_many(pool: &PgPool, mut segments: Vec<Segment>) -> Result<Vec<Segment>> {
    if segments.is_empty() {
        return Ok(segments);
    }
    let ids: Vec<Uuid> = segments.iter().map(|s| s.segment_id).collect();
    let id_texts: Vec<String> = ids.iter().map(Uuid::to_string).collect();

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

    let pending_rows: Vec<Option<String>> = sqlx::query_scalar(
        "SELECT DISTINCT payload->>'segment_id' FROM delivery.jobs \
         WHERE kind = 'segment.reconcile' AND status IN ('pending', 'processing', 'failed') \
           AND payload->>'segment_id' = ANY($1)",
    )
    .bind(&id_texts)
    .fetch_all(pool)
    .await?;
    let pending_jobs: HashSet<String> = pending_rows.into_iter().flatten().collect();

    let running_rows: Vec<(Uuid, i32)> = sqlx::query_as(
        "SELECT segment_id, rule_version FROM segments.segment_runs \
         WHERE segment_id = ANY($1) AND run_type = 'reconcile' AND status = 'running'",
    )
    .bind(&ids)
    .fetch_all(pool)
    .await?;
    let running: HashSet<(Uuid, i32)> = running_rows.into_iter().collect();

    let snap_rows = sqlx::query(
        "SELECT DISTINCT ON (target_segment_id) segment_id, target_segment_id, rule_version \
         FROM segments.segment_snapshots WHERE target_segment_id = ANY($1) \
         ORDER BY target_segment_id, started_at DESC",
    )
    .bind(&ids)
    .fetch_all(pool)
    .await?;
    let mut snapshots: HashMap<Uuid, (Uuid, i32)> = HashMap::new();
    for r in &snap_rows {
        snapshots.insert(
            r.get("target_segment_id"),
            (r.get("segment_id"), r.get("rule_version")),
        );
    }

    for seg in &mut segments {
        seg.last_run = runs.remove(&seg.segment_id);
        seg.member_count_exact = if seg.kind == "dynamic" {
            let pending = pending_jobs.contains(&seg.segment_id.to_string())
                || running.contains(&(seg.segment_id, seg.rule_version));
            !pending
        } else {
            true
        };
        if let Some((source, rule_version)) = snapshots.get(&seg.segment_id) {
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

pub async fn create_segment(
    pool: &PgPool,
    name: &str,
    description: Option<&str>,
    kind: &str,
    rule: Option<Value>,
    created_by: Option<&str>,
) -> Result<Segment> {
    let mode = if kind == "static" {
        "static"
    } else {
        "incremental"
    };
    let id: Uuid = sqlx::query_scalar(
        "INSERT INTO segments.segment_defs (name, description, kind, rule, mode, created_by) \
         VALUES ($1, $2, $3, $4, $5, $6) RETURNING segment_id",
    )
    .bind(name)
    .bind(description)
    .bind(kind)
    .bind(rule)
    .bind(mode)
    .bind(created_by)
    .fetch_one(pool)
    .await?;
    match get_segment(pool, id).await? {
        Some(s) => Ok(s),
        None => Err(crate::StorageError::NotFound("segment vanished".into())),
    }
}

/// Updates name/description/rule. `rule_version` is the new version to store
/// (engine decides bump vs keep).
pub async fn update_segment(
    pool: &PgPool,
    segment_id: Uuid,
    name: Option<&str>,
    description: Option<Option<String>>,
    rule: Option<Value>,
    rule_version: i32,
    rule_changed: bool,
) -> Result<Segment> {
    sqlx::query(
        "UPDATE segments.segment_defs SET \
           name = COALESCE($2, name), \
           description = CASE WHEN $3::boolean THEN $4 ELSE description END, \
           rule = COALESCE($5::jsonb, rule), \
           rule_version = $6, \
           evaluated_at = CASE WHEN $7 THEN clock_timestamp() ELSE evaluated_at END, \
           updated_at = clock_timestamp() \
         WHERE segment_id = $1",
    )
    .bind(segment_id)
    .bind(name)
    .bind(description.is_some())
    .bind(description.flatten())
    .bind(rule)
    .bind(rule_version)
    .bind(rule_changed)
    .execute(pool)
    .await?;
    match get_segment(pool, segment_id).await? {
        Some(s) => Ok(s),
        None => Err(crate::StorageError::NotFound("segment vanished".into())),
    }
}

pub async fn delete_segment(pool: &PgPool, segment_id: Uuid) -> Result<bool> {
    let res = sqlx::query("DELETE FROM segments.segment_defs WHERE segment_id = $1")
        .bind(segment_id)
        .execute(pool)
        .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn profile_attributes(pool: &PgPool, user_id: &str) -> Result<Option<Value>> {
    let row: Option<(Value,)> = sqlx::query_as(
        "SELECT attributes FROM identity.profiles \
         WHERE user_id = $1 AND status = 'active' AND erased_at IS NULL",
    )
    .bind(user_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|r| r.0))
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

/// One indexed pass: a single FILTER aggregate query over the user's events
/// for every (event, window-secs) predicate requested.
pub async fn event_counts(
    pool: &PgPool,
    user_id: &str,
    preds: &[(String, i64)],
) -> Result<Vec<i64>> {
    if preds.is_empty() {
        return Ok(Vec::new());
    }
    let max_window = preds.iter().map(|p| p.1).max().unwrap_or(0);
    let max_param = 2 + preds.len() * 2;
    let mut cols = String::from("SELECT ");
    for (i, _) in preds.iter().enumerate() {
        if i > 0 {
            cols.push_str(", ");
        }
        let tp = 2 + i * 2;
        cols.push_str(&format!(
            "count(*) FILTER (WHERE e.type = ${tp} AND e.occurred_at > t.now - (${}::bigint * interval '1 second') AND e.occurred_at <= t.now)",
            tp + 1
        ));
    }
    let final_sql = format!(
        "{cols} FROM events.events e, (SELECT clock_timestamp() AS now) t \
         WHERE e.user_id = $1 \
           AND e.occurred_at > t.now - (${max_param}::bigint * interval '1 second') \
           AND e.occurred_at <= t.now"
    );
    let mut query = sqlx::query(&final_sql).bind(user_id);
    for (ev, window) in preds {
        query = query.bind(ev.clone()).bind(*window);
    }
    query = query.bind(max_window);
    let row = query.fetch_one(pool).await?;
    let mut out = Vec::with_capacity(preds.len());
    for i in 0..preds.len() {
        out.push(row.get::<i64, _>(i));
    }
    Ok(out)
}

pub async fn user_memberships(pool: &PgPool, user_id: &str) -> Result<Vec<(Uuid, i32)>> {
    let rows = sqlx::query(
        "SELECT segment_id, rule_version FROM segments.segment_membership WHERE user_id = $1",
    )
    .bind(user_id)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .iter()
        .map(|r| (r.get("segment_id"), r.get("rule_version")))
        .collect())
}

/// Applies one membership diff atomically: membership row, def counters,
/// journey segment_enter/exit signal, and outbound membership-changed rows.
/// Returns true when membership actually changed.
///
/// Concurrency-safe: the insert is `ON CONFLICT DO NOTHING RETURNING` and
/// the delete returns `rows_affected`, so two evaluators racing on the same
/// user can never double-count `member_count` or emit duplicate enter/exit
/// signals (the loser observes "already member" / "already removed").
pub async fn apply_membership(
    pool: &PgPool,
    segment_id: Uuid,
    user_id: &str,
    matched: bool,
    rule_version: i32,
) -> Result<bool> {
    let mut tx = pool.begin().await?;
    if matched {
        let matched_at: Option<DateTime<Utc>> = sqlx::query_scalar(
            "INSERT INTO segments.segment_membership (segment_id, user_id, rule_version, source) \
             VALUES ($1, $2, $3, 'evaluator') \
             ON CONFLICT (segment_id, user_id) DO NOTHING RETURNING matched_at",
        )
        .bind(segment_id)
        .bind(user_id)
        .bind(rule_version)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(matched_at) = matched_at else {
            // Already a member: refresh version/evaluated_at only.
            sqlx::query(
                "UPDATE segments.segment_membership SET rule_version = $3, \
                 evaluated_at = clock_timestamp() WHERE segment_id = $1 AND user_id = $2",
            )
            .bind(segment_id)
            .bind(user_id)
            .bind(rule_version)
            .execute(&mut *tx)
            .await?;
            sqlx::query(
                "UPDATE segments.segment_defs SET evaluated_at = clock_timestamp() \
                 WHERE segment_id = $1",
            )
            .bind(segment_id)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            return Ok(false);
        };
        sqlx::query(
            "UPDATE segments.segment_defs SET member_count = member_count + 1, \
             evaluated_at = clock_timestamp(), updated_at = clock_timestamp() \
             WHERE segment_id = $1",
        )
        .bind(segment_id)
        .execute(&mut *tx)
        .await?;
        let millis = matched_at.timestamp_millis();
        let at = matched_at.format("%Y-%m-%dT%H:%M:%SZ").to_string();
        sqlx::query(
            "INSERT INTO journeys.journey_signals \
             (signal_type, dedupe_key, user_id, occurred_at, payload) \
             VALUES ('segment_enter', $1, $2, $3, $4) ON CONFLICT (dedupe_key) DO NOTHING",
        )
        .bind(format!(
            "segment_enter:{segment_id}:{user_id}:{rule_version}:{millis}"
        ))
        .bind(user_id)
        .bind(matched_at)
        .bind(serde_json::json!({"segment_id": segment_id, "rule_version": rule_version}))
        .execute(&mut *tx)
        .await?;
        emit_membership_outbound(&mut tx, segment_id, user_id, "entered", rule_version, &at)
            .await?;
        tx.commit().await?;
        return Ok(true);
    }
    let deleted = sqlx::query(
        "DELETE FROM segments.segment_membership WHERE segment_id = $1 AND user_id = $2",
    )
    .bind(segment_id)
    .bind(user_id)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if deleted == 0 {
        tx.commit().await?;
        return Ok(false);
    }
    let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&mut *tx)
        .await?;
    sqlx::query(
        "UPDATE segments.segment_defs SET member_count = GREATEST(member_count - 1, 0), \
         evaluated_at = clock_timestamp(), updated_at = clock_timestamp() \
         WHERE segment_id = $1",
    )
    .bind(segment_id)
    .execute(&mut *tx)
    .await?;
    let millis = now.timestamp_millis();
    let at = now.format("%Y-%m-%dT%H:%M:%SZ").to_string();
    sqlx::query(
        "INSERT INTO journeys.journey_signals \
         (signal_type, dedupe_key, user_id, occurred_at, payload) \
         VALUES ('segment_exit', $1, $2, $3, $4) ON CONFLICT (dedupe_key) DO NOTHING",
    )
    .bind(format!(
        "segment_exit:{segment_id}:{user_id}:{rule_version}:{millis}"
    ))
    .bind(user_id)
    .bind(now)
    .bind(serde_json::json!({"segment_id": segment_id, "rule_version": rule_version}))
    .execute(&mut *tx)
    .await?;
    emit_membership_outbound(&mut tx, segment_id, user_id, "exited", rule_version, &at).await?;
    tx.commit().await?;
    Ok(true)
}

async fn emit_membership_outbound(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    segment_id: Uuid,
    user_id: &str,
    action: &str,
    rule_version: i32,
    at: &str,
) -> Result<()> {
    let event_id = Uuid::now_v7();
    let payload = serde_json::json!({
        "event_id": event_id,
        "type": "segment.membership.changed",
        "occurred_at": at,
        "data": {"segment_id": segment_id, "user_id": user_id, "action": action,
                 "rule_version": rule_version, "changed_at": at}
    });
    let dedupe = format!("segment.membership.changed:{segment_id}:{user_id}:{action}:{event_id}");
    sqlx::query(
        "INSERT INTO delivery.outbound_webhook_events \
         (destination_id, event_type, subject_id, dedupe_key, payload) \
         SELECT destination_id, 'segment.membership.changed', $1, $2, $3 \
         FROM delivery.destinations \
         WHERE status = 'active' \
           AND (cardinality(event_types) = 0 OR 'segment.membership.changed' = ANY(event_types)) \
         ON CONFLICT (destination_id, dedupe_key) DO NOTHING",
    )
    .bind(user_id)
    .bind(dedupe)
    .bind(payload)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub async fn upsert_dirty(
    pool: &PgPool,
    user_id: &str,
    segment_ids: &[Uuid],
    reason: &str,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO segments.segment_dirty_users (user_id, segment_ids, reason) \
         VALUES ($1, $2, $3) \
         ON CONFLICT (user_id) DO UPDATE SET \
           reason = EXCLUDED.reason, \
           segment_ids = CASE \
             WHEN cardinality(EXCLUDED.segment_ids) = 0 \
               OR cardinality(segments.segment_dirty_users.segment_ids) = 0 THEN '{}'::uuid[] \
             ELSE ARRAY(SELECT DISTINCT v \
                        FROM unnest(segments.segment_dirty_users.segment_ids \
                                    || EXCLUDED.segment_ids) AS t(v) ORDER BY v) \
           END, \
           due_at = LEAST(segments.segment_dirty_users.due_at, clock_timestamp())",
    )
    .bind(user_id)
    .bind(segment_ids)
    .bind(reason)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn claim_dirty_batch(
    pool: &PgPool,
    lease_id: Uuid,
    limit: i64,
) -> Result<Vec<DirtyUser>> {
    let rows = sqlx::query(
        "WITH due AS ( \
           SELECT user_id FROM segments.segment_dirty_users \
           WHERE (lease_id IS NULL OR lease_until < clock_timestamp()) \
             AND due_at <= clock_timestamp() \
           ORDER BY due_at LIMIT $1 FOR UPDATE SKIP LOCKED \
         ) \
         UPDATE segments.segment_dirty_users d \
         SET lease_id = $2, lease_until = clock_timestamp() + interval '30 seconds', \
             attempts = d.attempts + 1 \
         FROM due WHERE d.user_id = due.user_id \
         RETURNING d.user_id, d.segment_ids, d.reason, d.attempts",
    )
    .bind(limit)
    .bind(lease_id)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .iter()
        .map(|r| DirtyUser {
            user_id: r.get("user_id"),
            segment_ids: r.get("segment_ids"),
            reason: r.get("reason"),
            attempts: r.get("attempts"),
        })
        .collect())
}

pub async fn complete_dirty(pool: &PgPool, user_id: &str, lease_id: Uuid) -> Result<bool> {
    let res = sqlx::query(
        "DELETE FROM segments.segment_dirty_users WHERE user_id = $1 AND lease_id = $2",
    )
    .bind(user_id)
    .bind(lease_id)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn release_dirty(
    pool: &PgPool,
    user_id: &str,
    lease_id: Uuid,
    error: &str,
) -> Result<()> {
    sqlx::query(
        "UPDATE segments.segment_dirty_users SET lease_id = NULL, lease_until = NULL, \
         last_error = $3, due_at = clock_timestamp() + interval '5 seconds' \
         WHERE user_id = $1 AND lease_id = $2",
    )
    .bind(user_id)
    .bind(lease_id)
    .bind(error)
    .execute(pool)
    .await?;
    Ok(())
}

/// Bounded sweep candidates: current members first (oldest evaluation),
/// then recently-active profiles. Enqueued as absence_sweep dirty rows.
pub async fn enqueue_absence_sweep(pool: &PgPool, limit: i64) -> Result<u64> {
    let member_rows = sqlx::query(
        "SELECT m.user_id FROM segments.segment_membership m \
         JOIN segments.segment_defs d ON d.segment_id = m.segment_id AND d.kind = 'dynamic' \
         GROUP BY m.user_id ORDER BY min(m.evaluated_at) LIMIT $1",
    )
    .bind(limit)
    .fetch_all(pool)
    .await?;
    let mut candidates: Vec<String> = member_rows
        .iter()
        .map(|r| r.get::<String, _>("user_id"))
        .collect();
    if (candidates.len() as i64) < limit {
        let remaining = limit - candidates.len() as i64;
        let profile_rows = sqlx::query(
            "SELECT p.user_id FROM identity.profiles p \
             WHERE p.status = 'active' AND EXISTS ( \
               SELECT 1 FROM events.events e WHERE e.user_id = p.user_id \
                 AND e.occurred_at > clock_timestamp() - interval '90 days') \
             ORDER BY p.last_seen_at, p.user_id LIMIT $1",
        )
        .bind(remaining)
        .fetch_all(pool)
        .await?;
        for r in &profile_rows {
            let uid: String = r.get("user_id");
            if !candidates.contains(&uid) {
                candidates.push(uid);
            }
        }
    }
    if candidates.is_empty() {
        return Ok(0);
    }
    let res = sqlx::query(
        "INSERT INTO segments.segment_dirty_users (user_id, reason) \
         SELECT unnest($1::text[]), 'absence_sweep' \
         ON CONFLICT (user_id) DO NOTHING",
    )
    .bind(&candidates)
    .execute(pool)
    .await?;
    Ok(res.rows_affected())
}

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

pub async fn count_members(pool: &PgPool, segment_id: Uuid) -> Result<i64> {
    let n: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM segments.segment_membership WHERE segment_id = $1",
    )
    .bind(segment_id)
    .fetch_one(pool)
    .await?;
    Ok(n)
}

pub async fn reconcile_candidates(
    pool: &PgPool,
    segment_id: Uuid,
    after: Option<&str>,
    limit: i64,
) -> Result<Vec<String>> {
    let rows = sqlx::query(
        "SELECT user_id FROM ( \
           SELECT user_id FROM identity.profiles WHERE status = 'active' \
           UNION \
           SELECT user_id FROM segments.segment_membership WHERE segment_id = $1 \
         ) u WHERE ($2::text IS NULL OR user_id > $2) ORDER BY user_id LIMIT $3",
    )
    .bind(segment_id)
    .bind(after)
    .bind(limit)
    .fetch_all(pool)
    .await?;
    Ok(rows.iter().map(|r| r.get::<String, _>("user_id")).collect())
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

pub async fn all_members_for_export(pool: &PgPool, segment_id: Uuid) -> Result<Vec<Membership>> {
    let rows = sqlx::query(
        "SELECT segment_id, user_id, rule_version, source, matched_at, evaluated_at \
         FROM segments.segment_membership WHERE segment_id = $1 \
         ORDER BY matched_at ASC, user_id ASC",
    )
    .bind(segment_id)
    .fetch_all(pool)
    .await?;
    Ok(rows.iter().map(membership_from_row).collect())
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

// ---- generic delivery.jobs helpers ----

pub async fn enqueue_job(
    pool: &PgPool,
    kind: &str,
    payload: Value,
    dedupe_key: Option<&str>,
) -> Result<Uuid> {
    let inserted: Option<Uuid> = sqlx::query_scalar(
        "INSERT INTO delivery.jobs (kind, payload, dedupe_key) VALUES ($1, $2, $3) \
         ON CONFLICT (kind, dedupe_key) WHERE dedupe_key IS NOT NULL DO NOTHING \
         RETURNING job_id",
    )
    .bind(kind)
    .bind(payload.clone())
    .bind(dedupe_key)
    .fetch_optional(pool)
    .await?;
    if let Some(id) = inserted {
        return Ok(id);
    }
    // Conflict on the partial unique index: return the existing job.
    let existing: Option<Uuid> =
        sqlx::query_scalar("SELECT job_id FROM delivery.jobs WHERE kind = $1 AND dedupe_key = $2")
            .bind(kind)
            .bind(dedupe_key)
            .fetch_optional(pool)
            .await?;
    match existing {
        Some(id) => Ok(id),
        None => Err(crate::StorageError::Conflict("job enqueue conflict".into())),
    }
}

pub async fn claim_jobs(pool: &PgPool, kind: &str, lease_id: Uuid, limit: i64) -> Result<Vec<Job>> {
    let rows = sqlx::query(
        "WITH due AS ( \
           SELECT job_id FROM delivery.jobs \
           WHERE kind = $1 AND status IN ('pending', 'failed') \
             AND due_at <= clock_timestamp() AND attempt < max_attempts \
           ORDER BY due_at, job_id LIMIT $2 FOR UPDATE SKIP LOCKED \
         ) \
         UPDATE delivery.jobs j SET status = 'processing', lease_id = $3, \
           lease_until = clock_timestamp() + interval '60 seconds', \
           attempt = j.attempt + 1, updated_at = clock_timestamp() \
         FROM due WHERE j.job_id = due.job_id \
         RETURNING j.job_id, j.kind, j.payload, j.dedupe_key, j.attempt, j.max_attempts",
    )
    .bind(kind)
    .bind(limit)
    .bind(lease_id)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .iter()
        .map(|r| Job {
            job_id: r.get("job_id"),
            kind: r.get("kind"),
            payload: r.get("payload"),
            dedupe_key: r.get("dedupe_key"),
            attempt: r.get("attempt"),
            max_attempts: r.get("max_attempts"),
        })
        .collect())
}

pub async fn complete_job(
    pool: &PgPool,
    job_id: Uuid,
    lease_id: Uuid,
    result: Option<Value>,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE delivery.jobs SET status = 'completed', completed_at = clock_timestamp(), \
         lease_id = NULL, lease_until = NULL, result = $3, updated_at = clock_timestamp() \
         WHERE job_id = $1 AND lease_id = $2 AND status = 'processing'",
    )
    .bind(job_id)
    .bind(lease_id)
    .bind(result)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn fail_job(pool: &PgPool, job_id: Uuid, lease_id: Uuid, error: &str) -> Result<()> {
    sqlx::query(
        "UPDATE delivery.jobs SET \
           status = CASE WHEN attempt >= max_attempts THEN 'dead' ELSE 'failed' END, \
           due_at = CASE WHEN attempt >= max_attempts THEN due_at \
                         ELSE clock_timestamp() + interval '5 seconds' END, \
           dead_lettered_at = CASE WHEN attempt >= max_attempts THEN clock_timestamp() ELSE NULL END, \
           last_error = $3, lease_id = NULL, lease_until = NULL, updated_at = clock_timestamp() \
         WHERE job_id = $1 AND lease_id = $2 AND status = 'processing'",
    )
    .bind(job_id)
    .bind(lease_id)
    .bind(error)
    .execute(pool)
    .await?;
    Ok(())
}

// ---- analytics.export_jobs ----

pub async fn create_export(
    pool: &PgPool,
    kind: &str,
    params: Value,
    created_by: Option<&str>,
) -> Result<ExportJob> {
    let mut tx = pool.begin().await?;
    let id: Uuid = sqlx::query_scalar(
        "INSERT INTO analytics.export_jobs (kind, params, created_by) VALUES ($1, $2, $3) \
         RETURNING export_id",
    )
    .bind(kind)
    .bind(params.clone())
    .bind(created_by)
    .fetch_one(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO delivery.jobs (kind, payload, dedupe_key) VALUES ('export.csv', $1, $2) \
         ON CONFLICT (kind, dedupe_key) WHERE dedupe_key IS NOT NULL DO NOTHING",
    )
    .bind(serde_json::json!({"export_id": id, "segment_id": params.get("segment_id").cloned().unwrap_or(Value::Null)}))
    .bind(format!("export:{id}"))
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    match get_export(pool, id).await? {
        Some(e) => Ok(e),
        None => Err(crate::StorageError::NotFound("export vanished".into())),
    }
}

fn export_from_row(r: &sqlx::postgres::PgRow) -> ExportJob {
    ExportJob {
        export_id: r.get("export_id"),
        kind: r.get("kind"),
        status: r.get("status"),
        params: r.get("params"),
        row_count: r.get("row_count"),
        file_path: r.get("file_path"),
        file_bytes: r.get("file_bytes"),
        content_type: r.get("content_type"),
        created_by: r.get("created_by"),
        created_at: r.get("created_at"),
        started_at: r.get("started_at"),
        completed_at: r.get("completed_at"),
        expires_at: r.get("expires_at"),
        error: r.get("error"),
    }
}

pub async fn get_export(pool: &PgPool, export_id: Uuid) -> Result<Option<ExportJob>> {
    let row = sqlx::query(
        "SELECT export_id, kind, status, params, row_count, file_path, file_bytes, \
         content_type, created_by, created_at, started_at, completed_at, expires_at, error \
         FROM analytics.export_jobs WHERE export_id = $1",
    )
    .bind(export_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|r| export_from_row(&r)))
}

pub async fn complete_export(
    pool: &PgPool,
    export_id: Uuid,
    file_path: &str,
    file_bytes: i64,
    row_count: i64,
) -> Result<()> {
    sqlx::query(
        "UPDATE analytics.export_jobs SET status = 'completed', started_at = COALESCE(started_at, clock_timestamp()), \
         completed_at = clock_timestamp(), expires_at = clock_timestamp() + interval '7 days', \
         file_path = $2, file_bytes = $3, row_count = $4, error = NULL WHERE export_id = $1",
    )
    .bind(export_id)
    .bind(file_path)
    .bind(file_bytes)
    .bind(row_count)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn fail_export(pool: &PgPool, export_id: Uuid, error: &str) -> Result<()> {
    sqlx::query(
        "UPDATE analytics.export_jobs SET status = 'failed', started_at = COALESCE(started_at, clock_timestamp()), \
         error = $2 WHERE export_id = $1",
    )
    .bind(export_id)
    .bind(error)
    .execute(pool)
    .await?;
    Ok(())
}
