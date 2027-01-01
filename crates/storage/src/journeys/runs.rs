use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{PgConnection, PgPool, Row};
use uuid::Uuid;

use crate::Result;

use super::*;

// ---- runs ----

pub(super) fn run_from_row(row: &sqlx::postgres::PgRow) -> JourneyRun {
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

pub async fn run_context(pool: &PgPool, run_id: Uuid) -> Result<Option<Value>> {
    let row: Option<(Value,)> =
        sqlx::query_as("SELECT context FROM journeys.journey_runs WHERE run_id=$1")
            .bind(run_id)
            .fetch_optional(pool)
            .await?;
    Ok(row.map(|r| r.0))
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
    let mut tx = pool.begin().await?;
    let row = sqlx::query(
        "INSERT INTO journeys.journey_runs \
         (journey_id, journey_version, user_id, entry_epoch, current_node_id, context) \
         VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING RETURNING *",
    )
    .bind(journey_id)
    .bind(version)
    .bind(user_id)
    .bind(entry_epoch)
    .bind(current_node_id)
    .bind(context)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| crate::StorageError::Conflict("run already exists".into()))?;
    let run = run_from_row(&row);
    enqueue_lifecycle(&mut tx, &run, "journey.entered", run.started_at).await?;
    tx.commit().await?;
    Ok(run)
}

pub(super) async fn enqueue_lifecycle(
    conn: &mut sqlx::PgConnection,
    run: &JourneyRun,
    kind: &str,
    at: DateTime<Utc>,
) -> Result<()> {
    let mut data = serde_json::json!({
        "journey_id":run.journey_id,"version":run.journey_version,
        "run_id":run.run_id,"user_id":run.user_id
    });
    match kind {
        "journey.entered" => {
            data["trigger_type"] = run.context["trigger_type"].clone();
            data["entry_epoch"] = run.entry_epoch.into();
            data["entered_at"] = serde_json::json!(at);
        }
        "journey.completed" => {
            data["outcome"] = "completed".into();
            data["completed_at"] = serde_json::json!(at);
        }
        _ => {
            data["reason"] = serde_json::json!(run.end_reason);
            data["exited_at"] = serde_json::json!(at);
        }
    }
    let payload = crate::delivery::outbound_envelope(kind, at, data);
    crate::delivery::enqueue_outbound_for_event(
        conn,
        kind,
        Some(&run.user_id),
        &format!("{kind}:{}:v{}", run.run_id, run.journey_version),
        &payload,
    )
    .await?;
    Ok(())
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
    let mut tx = pool.begin().await?;
    let row = sqlx::query(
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
           AND status IN ('running', 'waiting') RETURNING *",
    )
    .bind(run_id)
    .bind(lease)
    .bind(status)
    .bind(current_node_id)
    .bind(context)
    .bind(end_reason)
    .bind(terminal)
    .fetch_optional(&mut *tx)
    .await?;
    if let Some(row) = &row {
        let kind = match status {
            "completed" => Some("journey.completed"),
            "exited" => Some("journey.exited"),
            _ => None,
        };
        if let Some(kind) = kind {
            let run = run_from_row(row);
            enqueue_lifecycle(&mut tx, &run, kind, run.ended_at.unwrap_or(run.updated_at)).await?;
        }
    }
    tx.commit().await?;
    Ok(row.is_some())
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

pub async fn list_waiting_runs_for_user(
    pool: &PgPool,
    user_id: &str,
    limit: i64,
) -> Result<Vec<JourneyRun>> {
    let rows = sqlx::query(&format!(
        "{RUN_SELECT} WHERE status = 'waiting' AND user_id = $1 \
         ORDER BY updated_at, run_id LIMIT $2"
    ))
    .bind(user_id)
    .bind(limit)
    .fetch_all(pool)
    .await?;
    Ok(rows.iter().map(run_from_row).collect())
}

/// Rotating page over waiting runs ordered by run_id, persisted so repeated
/// ticks eventually visit every waiting run even when most have no exit hit.
pub async fn next_waiting_runs_page(pool: &PgPool, limit: i64) -> Result<Vec<JourneyRun>> {
    let limit = limit.max(1);
    let mut tx = pool.begin().await?;
    let cursor: Option<Uuid> = sqlx::query_scalar(
        "SELECT after_run_id FROM journeys.waiting_sweep_cursor WHERE singleton",
    )
    .fetch_optional(&mut *tx)
    .await?
    .flatten();
    let mut rows = if let Some(after) = cursor {
        sqlx::query(&format!(
            "{RUN_SELECT} WHERE status = 'waiting' AND run_id > $1 \
             ORDER BY run_id LIMIT $2"
        ))
        .bind(after)
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?
    } else {
        sqlx::query(&format!(
            "{RUN_SELECT} WHERE status = 'waiting' ORDER BY run_id LIMIT $1"
        ))
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?
    };
    if rows.is_empty() && cursor.is_some() {
        rows = sqlx::query(&format!(
            "{RUN_SELECT} WHERE status = 'waiting' ORDER BY run_id LIMIT $1"
        ))
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;
    }
    let next_cursor: Option<Uuid> = rows
        .last()
        .and_then(|row| row.try_get::<Uuid, _>("run_id").ok());
    sqlx::query(
        "INSERT INTO journeys.waiting_sweep_cursor (singleton, after_run_id) \
         VALUES (true, $1) ON CONFLICT (singleton) DO UPDATE \
         SET after_run_id = EXCLUDED.after_run_id",
    )
    .bind(next_cursor)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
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

/// Atomic re-entry + timed entry-limit check and run creation. Serializes
/// concurrent workers per (journey, user) with a transaction-scoped advisory
/// lock so duplicate triggers/replays cannot exceed max_entries in the window.
#[allow(clippy::too_many_arguments)]
pub async fn create_run_limited(
    pool: &PgPool,
    journey_id: Uuid,
    version: i32,
    user_id: &str,
    entry_epoch_hint: i32,
    current_node_id: &str,
    context: Value,
    reentry_policy: &str,
    max_entries: Option<(i64, i64)>,
) -> Result<Option<JourneyRun>> {
    let mut tx = pool.begin().await?;
    let run = create_run_limited_conn(
        &mut tx,
        journey_id,
        version,
        user_id,
        entry_epoch_hint,
        current_node_id,
        context,
        reentry_policy,
        max_entries,
    )
    .await?;
    if run.is_some() {
        tx.commit().await?;
    }
    Ok(run)
}

/// Connection-aware variant so trigger fan-out can record its idempotency
/// marker in the same transaction as the legacy run row and outbox.
#[allow(clippy::too_many_arguments)]
pub(super) async fn create_run_limited_conn(
    conn: &mut PgConnection,
    journey_id: Uuid,
    version: i32,
    user_id: &str,
    _entry_epoch_hint: i32,
    current_node_id: &str,
    context: Value,
    reentry_policy: &str,
    max_entries: Option<(i64, i64)>,
) -> Result<Option<JourneyRun>> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(format!("{journey_id}:{user_id}"))
        .execute(&mut *conn)
        .await?;
    let active: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM journeys.journey_runs \
          WHERE journey_id = $1 AND user_id = $2 AND status IN ('running','waiting'))",
    )
    .bind(journey_id)
    .bind(user_id)
    .fetch_one(&mut *conn)
    .await?;
    if active {
        return Ok(None);
    }
    match reentry_policy {
        "never" => {
            let total: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM journeys.journey_runs WHERE journey_id = $1 AND user_id = $2",
            )
            .bind(journey_id)
            .bind(user_id)
            .fetch_one(&mut *conn)
            .await?;
            if total > 0 {
                return Ok(None);
            }
        }
        "after_completion" => {
            let blocked: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM journeys.journey_runs \
                  WHERE journey_id = $1 AND user_id = $2 AND status NOT IN ('cancelled','failed'))",
            )
            .bind(journey_id)
            .bind(user_id)
            .fetch_one(&mut *conn)
            .await?;
            if blocked {
                return Ok(None);
            }
        }
        _ => {}
    }
    if let Some((hours, max)) = max_entries {
        let used: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM journeys.journey_runs \
             WHERE journey_id = $1 AND user_id = $2 \
               AND started_at >= clock_timestamp() - make_interval(hours => $3::int)",
        )
        .bind(journey_id)
        .bind(user_id)
        .bind(hours.max(1) as i32)
        .fetch_one(&mut *conn)
        .await?;
        if used >= max.max(1) {
            return Ok(None);
        }
    }
    // Epoch is computed inside the advisory lock so concurrent valid entries
    // for the same user cannot collide on a stale count+1.
    let entry_epoch: i32 = sqlx::query_scalar(
        "SELECT (count(*) + 1)::int FROM journeys.journey_runs \
         WHERE journey_id = $1 AND user_id = $2",
    )
    .bind(journey_id)
    .bind(user_id)
    .fetch_one(&mut *conn)
    .await?;
    let row = sqlx::query(
        "INSERT INTO journeys.journey_runs \
         (journey_id, journey_version, user_id, entry_epoch, current_node_id, context) \
         VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING RETURNING *",
    )
    .bind(journey_id)
    .bind(version)
    .bind(user_id)
    .bind(entry_epoch)
    .bind(current_node_id)
    .bind(context)
    .fetch_optional(&mut *conn)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let run = run_from_row(&row);
    enqueue_lifecycle(&mut *conn, &run, "journey.entered", run.started_at).await?;
    Ok(Some(run))
}
