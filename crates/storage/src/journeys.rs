//! Journey storage: defs/revisions/runs/waiters/signals/goals plus the
//! ledger+job writes the runtime performs atomically.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::Result;

#[derive(Debug, Clone)]
pub struct Journey {
    pub journey_id: Uuid,
    pub name: String,
    pub status: String,
    pub version: i32,
    pub active_version: Option<i32>,
    pub reentry_policy: String,
    pub created_by: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub definition: Value,
}

#[derive(Debug, Clone)]
pub struct WaitingOn {
    pub node_id: String,
    pub wait_type: String,
    pub event_type: Option<String>,
    pub due_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
pub struct JourneyRun {
    pub run_id: Uuid,
    pub journey_id: Uuid,
    pub journey_version: i32,
    pub user_id: String,
    pub entry_epoch: i32,
    pub status: String,
    pub current_node_id: Option<String>,
    pub context: Value,
    pub started_at: DateTime<Utc>,
    pub ended_at: Option<DateTime<Utc>>,
    pub end_reason: Option<String>,
    pub updated_at: DateTime<Utc>,
    pub waiting_on: Option<WaitingOn>,
    pub goal_name: Option<String>,
}

#[derive(Debug, Clone)]
pub struct Waiter {
    pub run_id: Uuid,
    pub node_id: String,
    pub journey_id: Uuid,
    pub user_id: String,
    pub wait_type: String,
    pub event_type: Option<String>,
    pub due_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
pub struct Signal {
    pub signal_id: Uuid,
    pub signal_type: String,
    pub dedupe_key: String,
    pub event_id: Option<Uuid>,
    pub event_type: Option<String>,
    pub user_id: String,
    pub occurred_at: DateTime<Utc>,
    pub payload: Value,
}

const JOURNEY_SELECT: &str = "SELECT d.journey_id, d.name, d.status, d.active_version, \
    d.reentry_policy, d.created_by, d.created_at, d.updated_at, r.version, r.definition \
    FROM journeys.journey_defs d \
    JOIN journeys.journey_revisions r ON r.journey_id = d.journey_id";

fn journey_from_row(row: &sqlx::postgres::PgRow) -> Journey {
    Journey {
        journey_id: row.get("journey_id"),
        name: row.get("name"),
        status: row.get("status"),
        active_version: row.get("active_version"),
        reentry_policy: row.get("reentry_policy"),
        created_by: row.get("created_by"),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
        version: row.get("version"),
        definition: row.get("definition"),
    }
}

pub async fn create_journey(
    pool: &PgPool,
    name: &str,
    reentry_policy: &str,
    definition: Value,
    created_by: Option<&str>,
) -> Result<Journey> {
    let mut tx = pool.begin().await?;
    let id: Uuid = sqlx::query_scalar(
        "INSERT INTO journeys.journey_defs (name, reentry_policy, created_by) \
         VALUES ($1, $2, $3) RETURNING journey_id",
    )
    .bind(name)
    .bind(reentry_policy)
    .bind(created_by)
    .fetch_one(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO journeys.journey_revisions (journey_id, version, definition, created_by) \
         VALUES ($1, 1, $2, $3)",
    )
    .bind(id)
    .bind(definition)
    .bind(created_by)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    match get_journey_version(pool, id, 1).await? {
        Some(j) => Ok(j),
        None => Err(crate::StorageError::InvalidUrl("journey vanished".into())),
    }
}

pub async fn get_journey(pool: &PgPool, journey_id: Uuid) -> Result<Option<Journey>> {
    let row = sqlx::query(&format!(
        "{JOURNEY_SELECT} WHERE d.journey_id = $1 \
         ORDER BY r.version DESC LIMIT 1"
    ))
    .bind(journey_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|r| journey_from_row(&r)))
}

pub async fn get_journey_version(
    pool: &PgPool,
    journey_id: Uuid,
    version: i32,
) -> Result<Option<Journey>> {
    let row = sqlx::query(&format!(
        "{JOURNEY_SELECT} WHERE d.journey_id = $1 AND r.version = $2"
    ))
    .bind(journey_id)
    .bind(version)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|r| journey_from_row(&r)))
}

/// Journey with its ACTIVE revision definition (for trigger fan-out/runtime).
pub async fn get_active_journey(pool: &PgPool, journey_id: Uuid) -> Result<Option<Journey>> {
    let row = sqlx::query(&format!(
        "{JOURNEY_SELECT} WHERE d.journey_id = $1 AND r.version = d.active_version"
    ))
    .bind(journey_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|r| journey_from_row(&r)))
}

pub async fn list_journeys(
    pool: &PgPool,
    status: Option<&str>,
    offset: i64,
    limit: i64,
) -> Result<Vec<Journey>> {
    // Latest revision per journey.
    let rows = sqlx::query(&format!(
        "{JOURNEY_SELECT} WHERE r.version = (SELECT max(r2.version) \
            FROM journeys.journey_revisions r2 WHERE r2.journey_id = d.journey_id) \
         AND ($1::text IS NULL OR d.status = $1) \
         ORDER BY d.created_at DESC, d.journey_id DESC LIMIT $2 OFFSET $3"
    ))
    .bind(status)
    .bind(limit)
    .bind(offset)
    .fetch_all(pool)
    .await?;
    Ok(rows.iter().map(journey_from_row).collect())
}

pub async fn list_active_journeys(pool: &PgPool) -> Result<Vec<Journey>> {
    let rows = sqlx::query(&format!(
        "{JOURNEY_SELECT} WHERE d.status = 'active' AND r.version = d.active_version \
         ORDER BY d.journey_id"
    ))
    .fetch_all(pool)
    .await?;
    Ok(rows.iter().map(journey_from_row).collect())
}

pub async fn insert_revision(
    pool: &PgPool,
    journey_id: Uuid,
    name: &str,
    reentry_policy: &str,
    definition: Value,
    created_by: Option<&str>,
) -> Result<Journey> {
    let mut tx = pool.begin().await?;
    let next: i32 = sqlx::query_scalar(
        "SELECT COALESCE(max(version), 0) + 1 FROM journeys.journey_revisions WHERE journey_id = $1",
    )
    .bind(journey_id)
    .fetch_one(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO journeys.journey_revisions (journey_id, version, definition, created_by) \
         VALUES ($1, $2, $3, $4)",
    )
    .bind(journey_id)
    .bind(next)
    .bind(definition)
    .bind(created_by)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE journeys.journey_defs SET name = $2, reentry_policy = $3, updated_at = clock_timestamp() \
         WHERE journey_id = $1",
    )
    .bind(journey_id)
    .bind(name)
    .bind(reentry_policy)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    match get_journey_version(pool, journey_id, next).await? {
        Some(j) => Ok(j),
        None => Err(crate::StorageError::InvalidUrl("revision vanished".into())),
    }
}

pub async fn activate_journey(pool: &PgPool, journey_id: Uuid, version: i32) -> Result<bool> {
    let mut tx = pool.begin().await?;
    let exists: (bool,) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM journeys.journey_revisions \
          WHERE journey_id = $1 AND version = $2)",
    )
    .bind(journey_id)
    .bind(version)
    .fetch_one(&mut *tx)
    .await?;
    if !exists.0 {
        tx.rollback().await?;
        return Ok(false);
    }
    sqlx::query(
        "UPDATE journeys.journey_revisions SET status = 'archived' \
         WHERE journey_id = $1 AND status = 'active' AND version <> $2",
    )
    .bind(journey_id)
    .bind(version)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE journeys.journey_revisions SET status = 'active' WHERE journey_id = $1 AND version = $2",
    )
    .bind(journey_id)
    .bind(version)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE journeys.journey_defs SET status = 'active', active_version = $2, \
         updated_at = clock_timestamp() WHERE journey_id = $1",
    )
    .bind(journey_id)
    .bind(version)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(true)
}

pub async fn pause_journey(pool: &PgPool, journey_id: Uuid, cancel_open: bool) -> Result<()> {
    let mut tx = pool.begin().await?;
    sqlx::query(
        "UPDATE journeys.journey_defs SET status = 'paused', updated_at = clock_timestamp() \
         WHERE journey_id = $1",
    )
    .bind(journey_id)
    .execute(&mut *tx)
    .await?;
    if cancel_open {
        sqlx::query(
            "UPDATE journeys.journey_waiters SET status = 'cancelled', fired_reason = 'cancel', \
             completed_at = clock_timestamp(), lease_id = NULL, lease_until = NULL \
             WHERE run_id IN (SELECT run_id FROM journeys.journey_runs \
               WHERE journey_id = $1 AND status IN ('running', 'waiting')) \
               AND status IN ('waiting', 'claimed')",
        )
        .bind(journey_id)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "UPDATE journeys.journey_runs SET status = 'cancelled', ended_at = clock_timestamp(), \
             end_reason = 'journey_paused', lease_id = NULL, lease_until = NULL, \
             updated_at = clock_timestamp() \
             WHERE journey_id = $1 AND status IN ('running', 'waiting')",
        )
        .bind(journey_id)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(())
}

pub async fn template_channel(pool: &PgPool, template_id: Uuid) -> Result<Option<String>> {
    let row: Option<(String,)> =
        sqlx::query_as("SELECT channel FROM delivery.templates WHERE template_id = $1")
            .bind(template_id)
            .fetch_optional(pool)
            .await?;
    Ok(row.map(|r| r.0))
}

pub async fn destination_exists(pool: &PgPool, destination_id: Uuid) -> Result<bool> {
    let row: (bool,) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM delivery.destinations WHERE destination_id = $1)",
    )
    .bind(destination_id)
    .fetch_one(pool)
    .await?;
    Ok(row.0)
}

pub async fn segment_exists(pool: &PgPool, segment_id: Uuid) -> Result<bool> {
    let row: (bool,) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM segments.segment_defs \
          WHERE segment_id = $1 AND status <> 'deleted')",
    )
    .bind(segment_id)
    .fetch_one(pool)
    .await?;
    Ok(row.0)
}

// ---- runs ----

fn run_from_row(row: &sqlx::postgres::PgRow) -> JourneyRun {
    JourneyRun {
        run_id: row.get("run_id"),
        journey_id: row.get("journey_id"),
        journey_version: row.get("journey_version"),
        user_id: row.get("user_id"),
        entry_epoch: row.get("entry_epoch"),
        status: row.get("status"),
        current_node_id: row.get("current_node_id"),
        context: row.get("context"),
        started_at: row.get("started_at"),
        ended_at: row.get("ended_at"),
        end_reason: row.get("end_reason"),
        updated_at: row.get("updated_at"),
        waiting_on: None,
        goal_name: None,
    }
}

const RUN_SELECT: &str = "SELECT run_id, journey_id, journey_version, user_id, entry_epoch, \
    status, current_node_id, context, started_at, ended_at, end_reason, updated_at \
    FROM journeys.journey_runs";

async fn enrich_run(pool: &PgPool, mut run: JourneyRun) -> Result<JourneyRun> {
    let w = sqlx::query(
        "SELECT node_id, wait_type, event_type, due_at FROM journeys.journey_waiters \
         WHERE run_id = $1 AND status IN ('waiting', 'claimed') \
         ORDER BY created_at DESC LIMIT 1",
    )
    .bind(run.run_id)
    .fetch_optional(pool)
    .await?;
    if let Some(r) = w {
        run.waiting_on = Some(WaitingOn {
            node_id: r.get("node_id"),
            wait_type: r.get("wait_type"),
            event_type: r.get("event_type"),
            due_at: r.get("due_at"),
        });
    }
    let g: Option<(String,)> = sqlx::query_as(
        "SELECT goal_key FROM journeys.journey_goals WHERE run_id = $1 \
         ORDER BY recorded_at ASC LIMIT 1",
    )
    .bind(run.run_id)
    .fetch_optional(pool)
    .await?;
    run.goal_name = g.map(|r| r.0);
    Ok(run)
}

pub async fn get_run(pool: &PgPool, run_id: Uuid) -> Result<Option<JourneyRun>> {
    let row = sqlx::query(&format!("{RUN_SELECT} WHERE run_id = $1"))
        .bind(run_id)
        .fetch_optional(pool)
        .await?;
    match row {
        Some(r) => Ok(Some(enrich_run(pool, run_from_row(&r)).await?)),
        None => Ok(None),
    }
}

pub async fn list_runs(
    pool: &PgPool,
    journey_id: Uuid,
    status: Option<&str>,
    user_id: Option<&str>,
    offset: i64,
    limit: i64,
) -> Result<Vec<JourneyRun>> {
    let rows = sqlx::query(&format!(
        "{RUN_SELECT} WHERE journey_id = $1 \
         AND ($2::text IS NULL OR status = $2) \
         AND ($3::text IS NULL OR user_id = $3) \
         ORDER BY started_at DESC, run_id DESC LIMIT $4 OFFSET $5"
    ))
    .bind(journey_id)
    .bind(status)
    .bind(user_id)
    .bind(limit)
    .bind(offset)
    .fetch_all(pool)
    .await?;
    let mut out = Vec::with_capacity(rows.len());
    for r in &rows {
        out.push(enrich_run(pool, run_from_row(r)).await?);
    }
    Ok(out)
}

pub async fn count_runs(pool: &PgPool, journey_id: Uuid, user_id: &str) -> Result<i64> {
    let n: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM journeys.journey_runs WHERE journey_id = $1 AND user_id = $2",
    )
    .bind(journey_id)
    .bind(user_id)
    .fetch_one(pool)
    .await?;
    Ok(n)
}

pub async fn has_active_run(pool: &PgPool, journey_id: Uuid, user_id: &str) -> Result<bool> {
    let row: (bool,) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM journeys.journey_runs \
          WHERE journey_id = $1 AND user_id = $2 AND status IN ('running', 'waiting'))",
    )
    .bind(journey_id)
    .bind(user_id)
    .fetch_one(pool)
    .await?;
    Ok(row.0)
}

pub async fn has_run_in_statuses(
    pool: &PgPool,
    journey_id: Uuid,
    user_id: &str,
    statuses: &[&str],
) -> Result<bool> {
    let row: (bool,) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM journeys.journey_runs \
          WHERE journey_id = $1 AND user_id = $2 AND status = ANY($3::text[]))",
    )
    .bind(journey_id)
    .bind(user_id)
    .bind(statuses)
    .fetch_one(pool)
    .await?;
    Ok(row.0)
}

pub async fn create_run(
    pool: &PgPool,
    journey_id: Uuid,
    version: i32,
    user_id: &str,
    entry_epoch: i32,
    current_node_id: &str,
    context: Value,
) -> Result<JourneyRun> {
    let id: Uuid = sqlx::query_scalar(
        "INSERT INTO journeys.journey_runs \
         (journey_id, journey_version, user_id, entry_epoch, current_node_id, context) \
         VALUES ($1, $2, $3, $4, $5, $6) RETURNING run_id",
    )
    .bind(journey_id)
    .bind(version)
    .bind(user_id)
    .bind(entry_epoch)
    .bind(current_node_id)
    .bind(context)
    .fetch_one(pool)
    .await?;
    match get_run(pool, id).await? {
        Some(r) => Ok(r),
        None => Err(crate::StorageError::InvalidUrl("run vanished".into())),
    }
}

pub async fn claim_running_runs(
    pool: &PgPool,
    lease_id: Uuid,
    limit: i64,
) -> Result<Vec<JourneyRun>> {
    let rows = sqlx::query(
        "WITH due AS ( \
           SELECT run_id FROM journeys.journey_runs \
           WHERE status = 'running' AND (lease_id IS NULL OR lease_until < clock_timestamp()) \
           ORDER BY started_at LIMIT $1 FOR UPDATE SKIP LOCKED \
         ) \
         UPDATE journeys.journey_runs r SET lease_id = $2, \
           lease_until = clock_timestamp() + interval '30 seconds', updated_at = clock_timestamp() \
         FROM due WHERE r.run_id = due.run_id \
         RETURNING r.run_id, r.journey_id, r.journey_version, r.user_id, r.entry_epoch, \
           r.status, r.current_node_id, r.context, r.started_at, r.ended_at, r.end_reason, r.updated_at",
    )
    .bind(limit)
    .bind(lease_id)
    .fetch_all(pool)
    .await?;
    Ok(rows.iter().map(run_from_row).collect())
}

/// Claim a waiting run for execution (status waiting -> running with lease).
/// Returns the run row when the claim landed.
pub async fn claim_waiting_run(
    pool: &PgPool,
    run_id: Uuid,
    lease_id: Uuid,
) -> Result<Option<JourneyRun>> {
    let row = sqlx::query(
        "UPDATE journeys.journey_runs SET status = 'running', lease_id = $2, \
         lease_until = clock_timestamp() + interval '30 seconds', updated_at = clock_timestamp() \
         WHERE run_id = $1 AND status = 'waiting' AND (lease_id IS NULL OR lease_until < clock_timestamp()) \
         RETURNING run_id, journey_id, journey_version, user_id, entry_epoch, status, \
           current_node_id, context, started_at, ended_at, end_reason, updated_at",
    )
    .bind(run_id)
    .bind(lease_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|r| run_from_row(&r)))
}

pub async fn release_run_lease(pool: &PgPool, run_id: Uuid, lease_id: Uuid) -> Result<()> {
    sqlx::query(
        "UPDATE journeys.journey_runs SET lease_id = NULL, lease_until = NULL \
         WHERE run_id = $1 AND lease_id = $2",
    )
    .bind(run_id)
    .bind(lease_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// Advances run state. When `lease` is Some the update is fenced by it and by
/// the run being non-terminal; returns whether a row was updated.
pub async fn set_run_state(
    pool: &PgPool,
    run_id: Uuid,
    lease: Option<Uuid>,
    status: &str,
    current_node_id: Option<&str>,
    context: Option<Value>,
    end_reason: Option<&str>,
) -> Result<bool> {
    let terminal = matches!(status, "completed" | "exited" | "cancelled" | "failed");
    let res = sqlx::query(
        "UPDATE journeys.journey_runs SET \
           status = $3, \
           current_node_id = COALESCE($4::text, current_node_id), \
           context = COALESCE($5::jsonb, context), \
           ended_at = CASE WHEN $7 THEN clock_timestamp() ELSE ended_at END, \
           end_reason = COALESCE($6::text, end_reason), \
           lease_id = CASE WHEN $7 OR $3 = 'waiting' THEN NULL ELSE lease_id END, \
           lease_until = CASE WHEN $7 OR $3 = 'waiting' THEN NULL ELSE lease_until END, \
           updated_at = clock_timestamp() \
         WHERE run_id = $1 \
           AND ($2::uuid IS NULL OR lease_id = $2) \
           AND status IN ('running', 'waiting')",
    )
    .bind(run_id)
    .bind(lease)
    .bind(status)
    .bind(current_node_id)
    .bind(context)
    .bind(end_reason)
    .bind(terminal)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn cancel_run(pool: &PgPool, run_id: Uuid, end_reason: &str) -> Result<bool> {
    let mut tx = pool.begin().await?;
    let res = sqlx::query(
        "UPDATE journeys.journey_runs SET status = 'cancelled', ended_at = clock_timestamp(), \
         end_reason = $2, lease_id = NULL, lease_until = NULL, updated_at = clock_timestamp() \
         WHERE run_id = $1 AND status IN ('running', 'waiting')",
    )
    .bind(run_id)
    .bind(end_reason)
    .execute(&mut *tx)
    .await?;
    if res.rows_affected() == 0 {
        tx.rollback().await?;
        return Ok(false);
    }
    sqlx::query(
        "UPDATE journeys.journey_waiters SET status = 'cancelled', fired_reason = 'cancel', \
         completed_at = clock_timestamp(), lease_id = NULL, lease_until = NULL \
         WHERE run_id = $1 AND status IN ('waiting', 'claimed')",
    )
    .bind(run_id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(true)
}

pub async fn list_waiting_runs(pool: &PgPool, limit: i64) -> Result<Vec<JourneyRun>> {
    let rows = sqlx::query(&format!(
        "{RUN_SELECT} WHERE status = 'waiting' ORDER BY updated_at LIMIT $1"
    ))
    .bind(limit)
    .fetch_all(pool)
    .await?;
    Ok(rows.iter().map(run_from_row).collect())
}

pub async fn list_open_runs_for_user(pool: &PgPool, user_id: &str) -> Result<Vec<JourneyRun>> {
    let rows = sqlx::query(&format!(
        "{RUN_SELECT} WHERE user_id = $1 AND status IN ('running', 'waiting') ORDER BY started_at"
    ))
    .bind(user_id)
    .fetch_all(pool)
    .await?;
    Ok(rows.iter().map(run_from_row).collect())
}

// ---- waiters ----

fn waiter_from_row(r: &sqlx::postgres::PgRow) -> Waiter {
    Waiter {
        run_id: r.get("run_id"),
        node_id: r.get("node_id"),
        journey_id: r.get("journey_id"),
        user_id: r.get("user_id"),
        wait_type: r.get("wait_type"),
        event_type: r.get("event_type"),
        due_at: r.get("due_at"),
    }
}

const WAITER_COLS: &str =
    "w.run_id, w.node_id, w.journey_id, w.user_id, w.wait_type, w.event_type, w.due_at";

#[allow(clippy::too_many_arguments)]
pub async fn insert_waiter(
    pool: &PgPool,
    run_id: Uuid,
    node_id: &str,
    journey_id: Uuid,
    user_id: &str,
    wait_type: &str,
    event_type: Option<&str>,
    due_at: Option<DateTime<Utc>>,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO journeys.journey_waiters \
         (run_id, node_id, journey_id, user_id, wait_type, event_type, due_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT (run_id, node_id) DO NOTHING",
    )
    .bind(run_id)
    .bind(node_id)
    .bind(journey_id)
    .bind(user_id)
    .bind(wait_type)
    .bind(event_type)
    .bind(due_at)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn claim_due_waiters(pool: &PgPool, lease_id: Uuid, limit: i64) -> Result<Vec<Waiter>> {
    let rows = sqlx::query(&format!(
        "WITH due AS ( \
           SELECT run_id, node_id FROM journeys.journey_waiters \
           WHERE status = 'waiting' AND due_at IS NOT NULL AND due_at <= clock_timestamp() \
           ORDER BY due_at LIMIT $1 FOR UPDATE SKIP LOCKED \
         ) \
         UPDATE journeys.journey_waiters w SET status = 'claimed', lease_id = $2, \
           lease_until = clock_timestamp() + interval '30 seconds', \
           claimed_at = clock_timestamp(), attempts = w.attempts + 1 \
         FROM due WHERE w.run_id = due.run_id AND w.node_id = due.node_id \
         RETURNING {WAITER_COLS}"
    ))
    .bind(limit)
    .bind(lease_id)
    .fetch_all(pool)
    .await?;
    Ok(rows.iter().map(waiter_from_row).collect())
}

pub async fn claim_waiters_for_event(
    pool: &PgPool,
    event_type: &str,
    user_id: &str,
    lease_id: Uuid,
    limit: i64,
) -> Result<Vec<Waiter>> {
    let rows = sqlx::query(&format!(
        "WITH matched AS ( \
           SELECT run_id, node_id FROM journeys.journey_waiters \
           WHERE status = 'waiting' AND wait_type = 'event' \
             AND event_type = $1 AND user_id = $2 \
           ORDER BY created_at LIMIT $3 FOR UPDATE SKIP LOCKED \
         ) \
         UPDATE journeys.journey_waiters w SET status = 'claimed', lease_id = $4, \
           lease_until = clock_timestamp() + interval '30 seconds', \
           claimed_at = clock_timestamp(), attempts = w.attempts + 1 \
         FROM matched WHERE w.run_id = matched.run_id AND w.node_id = matched.node_id \
         RETURNING {WAITER_COLS}"
    ))
    .bind(event_type)
    .bind(user_id)
    .bind(limit)
    .bind(lease_id)
    .fetch_all(pool)
    .await?;
    Ok(rows.iter().map(waiter_from_row).collect())
}

pub async fn fire_waiter(
    pool: &PgPool,
    run_id: Uuid,
    node_id: &str,
    lease_id: Uuid,
    reason: &str,
    event_id: Option<Uuid>,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE journeys.journey_waiters SET status = 'fired', fired_reason = $4, \
         fired_by_event_id = $5, completed_at = clock_timestamp(), \
         lease_id = NULL, lease_until = NULL \
         WHERE run_id = $1 AND node_id = $2 AND lease_id = $3 AND status = 'claimed'",
    )
    .bind(run_id)
    .bind(node_id)
    .bind(lease_id)
    .bind(reason)
    .bind(event_id)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn cancel_waiter(pool: &PgPool, run_id: Uuid, node_id: &str, reason: &str) -> Result<()> {
    sqlx::query(
        "UPDATE journeys.journey_waiters SET status = 'cancelled', fired_reason = $3, \
         completed_at = clock_timestamp(), lease_id = NULL, lease_until = NULL \
         WHERE run_id = $1 AND node_id = $2 AND status IN ('waiting', 'claimed')",
    )
    .bind(run_id)
    .bind(node_id)
    .bind(reason)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn release_waiter(
    pool: &PgPool,
    run_id: Uuid,
    node_id: &str,
    lease_id: Uuid,
) -> Result<()> {
    sqlx::query(
        "UPDATE journeys.journey_waiters SET status = 'waiting', lease_id = NULL, lease_until = NULL \
         WHERE run_id = $1 AND node_id = $2 AND lease_id = $3 AND status = 'claimed'",
    )
    .bind(run_id)
    .bind(node_id)
    .bind(lease_id)
    .execute(pool)
    .await?;
    Ok(())
}

// ---- signals ----

pub async fn claim_signals(pool: &PgPool, lease_id: Uuid, limit: i64) -> Result<Vec<Signal>> {
    let rows = sqlx::query(
        "WITH due AS ( \
           SELECT signal_id FROM journeys.journey_signals \
           WHERE status = 'pending' \
              OR (status = 'processing' AND lease_until < clock_timestamp()) \
           ORDER BY received_at, signal_id LIMIT $1 FOR UPDATE SKIP LOCKED \
         ) \
         UPDATE journeys.journey_signals s SET status = 'processing', lease_id = $2, \
           lease_until = clock_timestamp() + interval '30 seconds', attempts = s.attempts + 1 \
         FROM due WHERE s.signal_id = due.signal_id \
         RETURNING s.signal_id, s.signal_type, s.dedupe_key, s.event_id, s.event_type, \
           s.user_id, s.occurred_at, s.payload",
    )
    .bind(limit)
    .bind(lease_id)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .iter()
        .map(|r| Signal {
            signal_id: r.get("signal_id"),
            signal_type: r.get("signal_type"),
            dedupe_key: r.get("dedupe_key"),
            event_id: r.get("event_id"),
            event_type: r.get("event_type"),
            user_id: r.get("user_id"),
            occurred_at: r.get("occurred_at"),
            payload: r.get("payload"),
        })
        .collect())
}

pub async fn complete_signal(
    pool: &PgPool,
    signal_id: Uuid,
    lease_id: Uuid,
    status: &str,
    error: Option<&str>,
) -> Result<()> {
    sqlx::query(
        "UPDATE journeys.journey_signals SET status = $3, error = $4, \
         processed_at = clock_timestamp(), lease_id = NULL, lease_until = NULL \
         WHERE signal_id = $1 AND lease_id = $2 AND status = 'processing'",
    )
    .bind(signal_id)
    .bind(lease_id)
    .bind(status)
    .bind(error)
    .execute(pool)
    .await?;
    Ok(())
}

// ---- goals / attributes / sends / outbound ----

#[allow(clippy::too_many_arguments)]
pub async fn insert_goal(
    pool: &PgPool,
    run_id: Uuid,
    journey_id: Uuid,
    user_id: &str,
    node_id: Option<&str>,
    goal_key: &str,
    event_type: Option<&str>,
    event_id: Option<Uuid>,
    occurred_at: DateTime<Utc>,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO journeys.journey_goals \
         (run_id, journey_id, user_id, node_id, goal_key, event_type, event_id, occurred_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8) \
         ON CONFLICT (run_id, goal_key) DO NOTHING",
    )
    .bind(run_id)
    .bind(journey_id)
    .bind(user_id)
    .bind(node_id)
    .bind(goal_key)
    .bind(event_type)
    .bind(event_id)
    .bind(occurred_at)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn update_attribute(pool: &PgPool, user_id: &str, attrs: Value) -> Result<()> {
    let mut tx = pool.begin().await?;
    sqlx::query(
        "UPDATE identity.profiles SET attributes = attributes || $2::jsonb, \
         updated_at = clock_timestamp() WHERE user_id = $1",
    )
    .bind(user_id)
    .bind(attrs)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO segments.segment_dirty_users (user_id, reason) VALUES ($1, 'profile') \
         ON CONFLICT (user_id) DO UPDATE SET reason = 'profile', \
           due_at = LEAST(segments.segment_dirty_users.due_at, clock_timestamp())",
    )
    .bind(user_id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

/// Inserts the queued ledger row and its delivery.send job in one transaction.
/// Idempotent by deterministic message_id.
#[allow(clippy::too_many_arguments)]
pub async fn record_send(
    pool: &PgPool,
    message_id: &str,
    idempotency_key: &str,
    user_id: &str,
    channel: &str,
    provider: &str,
    journey_id: Uuid,
    run_id: Uuid,
    node_id: &str,
    journey_version: i32,
    template_id: Option<Uuid>,
) -> Result<()> {
    let mut tx = pool.begin().await?;
    sqlx::query(
        "INSERT INTO delivery.send_ledger \
         (message_id, user_id, channel, origin, idempotency_key, journey_id, run_id, \
          node_id, journey_version, template_id, provider, status) \
         VALUES ($1, $2, $3, 'journey', $4, $5, $6, $7, $8, $9, $10, 'queued') \
         ON CONFLICT (message_id) DO NOTHING",
    )
    .bind(message_id)
    .bind(user_id)
    .bind(channel)
    .bind(idempotency_key)
    .bind(journey_id)
    .bind(run_id)
    .bind(node_id)
    .bind(journey_version)
    .bind(template_id)
    .bind(provider)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO delivery.jobs (kind, payload, dedupe_key) \
         VALUES ('delivery.send', $1, $2) \
         ON CONFLICT (kind, dedupe_key) WHERE dedupe_key IS NOT NULL DO NOTHING",
    )
    .bind(serde_json::json!({"message_id": message_id}))
    .bind(message_id.to_string())
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

pub async fn enqueue_webhook_job(pool: &PgPool, payload: Value, dedupe_key: &str) -> Result<()> {
    sqlx::query(
        "INSERT INTO delivery.jobs (kind, payload, dedupe_key) \
         VALUES ('delivery.webhook', $1, $2) \
         ON CONFLICT (kind, dedupe_key) WHERE dedupe_key IS NOT NULL DO NOTHING",
    )
    .bind(payload)
    .bind(dedupe_key)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn emit_outbound(
    pool: &PgPool,
    event_type: &str,
    subject_id: &str,
    payload: Value,
    dedupe_suffix: &str,
) -> Result<()> {
    let dedupe = format!("{event_type}:{dedupe_suffix}");
    sqlx::query(
        "INSERT INTO delivery.outbound_webhook_events \
         (destination_id, event_type, subject_id, dedupe_key, payload) \
         SELECT destination_id, $1, $2, $3, $4 \
         FROM delivery.destinations \
         WHERE status = 'active' \
           AND (cardinality(event_types) = 0 OR $1 = ANY(event_types)) \
         ON CONFLICT (destination_id, dedupe_key) DO NOTHING",
    )
    .bind(event_type)
    .bind(subject_id)
    .bind(dedupe)
    .bind(payload)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn now(pool: &PgPool) -> Result<DateTime<Utc>> {
    let v: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(pool)
        .await?;
    Ok(v)
}
