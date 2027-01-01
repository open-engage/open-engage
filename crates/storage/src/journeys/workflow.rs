//! WF-002 journey <-> workflow mapping, bridge markers, paged fan-out and
//! connection-scoped side effects. All SQL for the journey bridge lives here.

use chrono::{DateTime, Utc};
use open_engage_domain::canonical::canonicalize;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, PgPool, Row};
use uuid::Uuid;

use crate::workflow::{
    self as wf, ClaimedRun, DefinitionRevisionRecord, RunRecord, StoredHistoryEvent,
    WorkflowStoreError,
};
use crate::{Result, StorageError};

use super::runs::{create_run_limited_conn, enqueue_lifecycle, run_from_row};
use super::{Journey, JourneyRun, Signal, Waiter};

// ---------------------------------------------------------------------------
// Errors and deterministic spec/checksum helpers
// ---------------------------------------------------------------------------

pub fn workflow_error(error: WorkflowStoreError) -> StorageError {
    match error {
        WorkflowStoreError::Db { .. } => {
            StorageError::Db(sqlx::Error::Protocol("workflow storage error".into()))
        }
        WorkflowStoreError::InvalidInput { detail, .. } => StorageError::Invalid(detail),
        WorkflowStoreError::NotFound { detail, .. } => StorageError::NotFound(detail),
        WorkflowStoreError::Conflict { detail, .. } => StorageError::Conflict(detail),
        WorkflowStoreError::StaleLease { .. } => {
            StorageError::Conflict("workflow stale lease".into())
        }
    }
}

/// Canonical journey workflow definition spec stored in a WF-001 immutable
/// revision. Revision numbering matches the legacy journey version.
pub fn journey_workflow_spec(journey_id: Uuid, revision: i32, definition: &Value) -> Value {
    json!({
        "schema_version": 1,
        "kind": "journey",
        "journey_id": journey_id.to_string(),
        "revision": revision,
        "definition": definition,
    })
}

pub fn journey_workflow_spec_checksum(spec: &Value) -> Result<[u8; 32]> {
    let canonical = canonicalize(spec)
        .map_err(|_| StorageError::Invalid("journey workflow spec is not canonical JSON".into()))?;
    Ok(Sha256::digest(canonical.as_bytes()).into())
}

/// Deterministic correlation id per journey run.
pub fn journey_run_correlation_id(run_id: Uuid) -> String {
    format!("journey:{run_id}")
}

/// Deterministic run input recorded in `run_started` and history replay.
pub fn journey_run_input(run: &JourneyRun) -> Value {
    let trigger_type = run
        .context
        .get("trigger_type")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    json!({
        "journey_id": run.journey_id.to_string(),
        "user_id": run.user_id,
        "entry_epoch": run.entry_epoch,
        "trigger_type": trigger_type,
        "started_at": run.started_at.to_rfc3339(),
        "context": run.context,
    })
}

// ---------------------------------------------------------------------------
// Definition sync: journeys.journey_defs/revisions -> workflow revisions
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct JourneyWorkflowMapping {
    pub journey_id: Uuid,
    pub workflow_definition_id: Uuid,
    pub synced_revision: i32,
    pub synced_active_version: Option<i32>,
}

/// Bounded page of journeys whose workflow mapping is missing or stale.
pub async fn list_journey_ids(pool: &PgPool, limit: i64) -> Result<Vec<Uuid>> {
    let rows: Vec<(Uuid,)> = sqlx::query_as(
        "SELECT d.journey_id FROM journeys.journey_defs d \
         LEFT JOIN journeys.workflow_definitions m ON m.journey_id = d.journey_id \
         WHERE m.journey_id IS NULL \
            OR m.synced_revision < COALESCE( \
                 (SELECT max(r.version) FROM journeys.journey_revisions r \
                  WHERE r.journey_id = d.journey_id), 0) \
            OR m.synced_active_version IS DISTINCT FROM d.active_version \
         ORDER BY d.created_at, d.journey_id LIMIT $1",
    )
    .bind(limit.max(1))
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|r| r.0).collect())
}

/// Ensure one journey's immutable revisions and active pointer exist in
/// `workflow.*`. Bounded per journey; callers isolate failures per journey.
pub async fn sync_journey_definition(pool: &PgPool, journey_id: Uuid) -> Result<JourneyWorkflowMapping> {
    let mut tx = pool.begin().await?;
    let def = sqlx::query(
        "SELECT name, status, active_version, reentry_policy FROM journeys.journey_defs \
         WHERE journey_id = $1 FOR UPDATE",
    )
    .bind(journey_id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| StorageError::NotFound("journey definition missing".into()))?;
    let name: String = def.get("name");
    let active_version: Option<i32> = def.get("active_version");

    let revisions = sqlx::query(
        "SELECT version, definition FROM journeys.journey_revisions \
         WHERE journey_id = $1 ORDER BY version ASC",
    )
    .bind(journey_id)
    .fetch_all(&mut *tx)
    .await?;

    if wf::get_definition(&mut tx, journey_id)
        .await
        .map_err(workflow_error)?
        .is_none()
    {
        wf::insert_definition(&mut tx, journey_id, "journey", &name)
            .await
            .map_err(workflow_error)?;
    }

    let mut synced_revision = 0_i32;
    for row in &revisions {
        let version: i32 = row.get("version");
        let definition: Value = row.get("definition");
        synced_revision = synced_revision.max(version);
        if wf::get_revision(&mut tx, journey_id, version)
            .await
            .map_err(workflow_error)?
            .is_some()
        {
            continue;
        }
        let spec = journey_workflow_spec(journey_id, version, &definition);
        let checksum = journey_workflow_spec_checksum(&spec)?;
        wf::insert_definition_revision(&mut tx, journey_id, version, "journey", &spec, &checksum)
            .await
            .map_err(workflow_error)?;
    }

    if let Some(active) = active_version {
        let current = wf::get_definition(&mut tx, journey_id)
            .await
            .map_err(workflow_error)?
            .and_then(|d| d.active_revision);
        if current != Some(active) {
            wf::set_active_revision(&mut tx, journey_id, active)
                .await
                .map_err(workflow_error)?;
        }
    }

    sqlx::query(
        "INSERT INTO journeys.workflow_definitions \
           (journey_id, workflow_definition_id, synced_revision, synced_active_version, synced_at) \
         VALUES ($1, $2, $3, $4, clock_timestamp()) \
         ON CONFLICT (journey_id) DO UPDATE SET \
           workflow_definition_id = EXCLUDED.workflow_definition_id, \
           synced_revision = EXCLUDED.synced_revision, \
           synced_active_version = EXCLUDED.synced_active_version, \
           synced_at = EXCLUDED.synced_at",
    )
    .bind(journey_id)
    .bind(journey_id)
    .bind(synced_revision)
    .bind(active_version)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(JourneyWorkflowMapping {
        journey_id,
        workflow_definition_id: journey_id,
        synced_revision,
        synced_active_version: active_version,
    })
}

pub async fn load_definition_revision(
    pool: &PgPool,
    definition_id: Uuid,
    revision: i32,
) -> Result<Option<DefinitionRevisionRecord>> {
    let mut conn = pool.acquire().await?;
    wf::get_revision(&mut conn, definition_id, revision)
        .await
        .map_err(workflow_error)
}

pub async fn load_workflow_run(pool: &PgPool, run_id: Uuid) -> Result<Option<RunRecord>> {
    let mut conn = pool.acquire().await?;
    wf::get_run(&mut conn, run_id).await.map_err(workflow_error)
}

// ---------------------------------------------------------------------------
// Adoption and reconciliation
// ---------------------------------------------------------------------------

const LEGACY_RUN_COLS: &str = "run_id, journey_id, journey_version, user_id, entry_epoch, \
    status, current_node_id, context, started_at, ended_at, end_reason, updated_at";

pub async fn list_unmapped_nonterminal_runs(pool: &PgPool, limit: i64) -> Result<Vec<JourneyRun>> {
    let rows = sqlx::query(&format!(
        "SELECT {LEGACY_RUN_COLS} FROM journeys.journey_runs r \
         WHERE r.status IN ('running', 'waiting') \
           AND NOT EXISTS (SELECT 1 FROM journeys.workflow_runs w WHERE w.run_id = r.run_id) \
         ORDER BY r.started_at, r.run_id LIMIT $1"
    ))
    .bind(limit.max(1))
    .fetch_all(pool)
    .await?;
    Ok(rows.iter().map(run_from_row).collect())
}

pub async fn active_waiter_tx(conn: &mut PgConnection, run_id: Uuid) -> Result<Option<Waiter>> {
    let row = sqlx::query(
        "SELECT run_id, node_id, journey_id, user_id, wait_type, event_type, due_at \
         FROM journeys.journey_waiters \
         WHERE run_id = $1 AND status IN ('waiting', 'claimed') \
         ORDER BY created_at DESC, node_id DESC LIMIT 1",
    )
    .bind(run_id)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row.map(|r| Waiter {
        run_id: r.get("run_id"),
        node_id: r.get("node_id"),
        journey_id: r.get("journey_id"),
        user_id: r.get("user_id"),
        wait_type: r.get("wait_type"),
        event_type: r.get("event_type"),
        due_at: r.get("due_at"),
    }))
}

/// Adopt a legacy nonterminal run into `workflow.runs` with the same run id,
/// recording `run_started` + `run_migrated`. Idempotent on the mapping row.
pub async fn adopt_run(pool: &PgPool, legacy: &JourneyRun) -> Result<bool> {
    let mut tx = pool.begin().await?;
    let locked = sqlx::query(&format!(
        "SELECT {LEGACY_RUN_COLS} FROM journeys.journey_runs WHERE run_id = $1 FOR UPDATE"
    ))
    .bind(legacy.run_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(locked) = locked else {
        return Ok(false);
    };
    let locked_run = run_from_row(&locked);
    if !matches!(locked_run.status.as_str(), "running" | "waiting") {
        return Ok(false);
    }
    let already: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM journeys.workflow_runs WHERE run_id = $1)",
    )
    .bind(legacy.run_id)
    .fetch_one(&mut *tx)
    .await?;
    if already {
        return Ok(false);
    }

    let revision = wf::get_revision(&mut tx, locked_run.journey_id, locked_run.journey_version)
        .await
        .map_err(workflow_error)?
        .ok_or_else(|| StorageError::NotFound("journey workflow revision missing".into()))?;

    let input = journey_run_input(&locked_run);
    let correlation = journey_run_correlation_id(locked_run.run_id);
    let run = wf::create_run_at(
        &mut tx,
        locked_run.run_id,
        locked_run.journey_id,
        locked_run.journey_version,
        &input,
        Some(&correlation),
        locked_run.started_at,
    )
    .await
    .map_err(workflow_error)?;

    let started_payload = json!({
        "definition_id": locked_run.journey_id.to_string(),
        "revision": locked_run.journey_version,
        "checksum": hex::encode(revision.checksum),
        "input": input,
    });
    wf::append_history(&mut tx, run.run_id, 1, "run_started", &started_payload, None)
        .await
        .map_err(workflow_error)?;

    let waiter = active_waiter_tx(&mut tx, locked_run.run_id).await?;
    let waiting_on = waiter.as_ref().map(|w| {
        json!({
            "node_id": w.node_id,
            "wait_type": w.wait_type,
            "event_type": w.event_type,
            "due_at": w.due_at.map(|t| t.to_rfc3339()),
        })
    });
    let migrated_payload = json!({
        "context": locked_run.context,
        "current_node_id": locked_run.current_node_id,
        "status": locked_run.status,
        "waiting_on": waiting_on,
        "started_at": locked_run.started_at.to_rfc3339(),
        "entry_checked": locked_run.context.get("entry_checked").is_some(),
    });
    wf::append_history(&mut tx, run.run_id, 2, "run_migrated", &migrated_payload, None)
        .await
        .map_err(workflow_error)?;

    sqlx::query(
        "INSERT INTO journeys.workflow_runs (run_id, definition_id, revision) \
         VALUES ($1, $2, $3) ON CONFLICT (run_id) DO NOTHING",
    )
    .bind(run.run_id)
    .bind(locked_run.journey_id)
    .bind(locked_run.journey_version)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(true)
}

#[derive(Debug, Clone)]
pub struct ReconcileCandidate {
    pub run_id: Uuid,
    pub definition_id: Uuid,
    pub revision: i32,
    pub workflow_status: String,
    pub legacy_status: String,
    pub legacy_reason: Option<String>,
}

/// Mapped workflow runs still nonterminal while their legacy projection was
/// cancelled/failed directly (API cancel/pause or erasure).
pub async fn list_runs_to_reconcile(pool: &PgPool, limit: i64) -> Result<Vec<ReconcileCandidate>> {
    let rows = sqlx::query(
        "SELECT w.run_id, w.definition_id, w.revision, w.status AS workflow_status, \
                r.status AS legacy_status, r.end_reason AS legacy_reason \
         FROM journeys.workflow_runs m \
         JOIN workflow.runs w ON w.run_id = m.run_id \
         JOIN journeys.journey_runs r ON r.run_id = m.run_id \
         WHERE w.status NOT IN ('completed','exited','cancelled','failed') \
           AND r.status IN ('completed','exited','cancelled','failed') \
         ORDER BY r.updated_at, r.run_id LIMIT $1",
    )
    .bind(limit.max(1))
    .fetch_all(pool)
    .await?;
    Ok(rows
        .iter()
        .map(|r| ReconcileCandidate {
            run_id: r.get("run_id"),
            definition_id: r.get("definition_id"),
            revision: r.get("revision"),
            workflow_status: r.get("workflow_status"),
            legacy_status: r.get("legacy_status"),
            legacy_reason: r.get("legacy_reason"),
        })
        .collect())
}

/// Lock a legacy run row for projection and return its current status.
pub async fn lock_legacy_run_status(
    conn: &mut PgConnection,
    run_id: Uuid,
) -> Result<Option<String>> {
    let status: Option<String> = sqlx::query_scalar(
        "SELECT status FROM journeys.journey_runs WHERE run_id = $1 FOR UPDATE",
    )
    .bind(run_id)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(status)
}

/// Lock a legacy run row and return its current status + end reason.
pub async fn lock_legacy_run_status_reason(
    conn: &mut PgConnection,
    run_id: Uuid,
) -> Result<Option<(String, Option<String>)>> {
    let row = sqlx::query(
        "SELECT status, end_reason FROM journeys.journey_runs WHERE run_id = $1 FOR UPDATE",
    )
    .bind(run_id)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row.map(|r| (r.get("status"), r.get("end_reason"))))
}

// ---------------------------------------------------------------------------
// Projection from workflow state to legacy run/waiter/outbox
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProjectedWait {
    pub node_id: String,
    pub wait_type: String,
    pub event_type: Option<String>,
    pub due_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
pub struct RunProjection {
    pub run_id: Uuid,
    pub journey_id: Uuid,
    pub journey_version: i32,
    pub user_id: String,
    pub status: String,
    pub current_node_id: Option<String>,
    pub context: Value,
    pub end_reason: Option<String>,
    pub wait: Option<ProjectedWait>,
}

fn waiter_cancel_reason(status: &str, end_reason: Option<&str>) -> &'static str {
    match (status, end_reason) {
        ("exited", Some("user_erased")) => "erasure",
        ("exited", _) => "exit",
        ("cancelled", _) => "cancel",
        _ => "cancel",
    }
}

/// Project workflow state into `journeys.journey_runs` / `journey_waiters` and
/// enqueue lifecycle outbox events for completed/exited runs. Must run inside
/// the same transaction as the fenced workflow transition.
pub async fn project_run_tx(conn: &mut PgConnection, p: &RunProjection) -> Result<bool> {
    let current = lock_legacy_run_status(&mut *conn, p.run_id).await?;
    let Some(current_status) = current else {
        return Ok(false);
    };
    if matches!(
        current_status.as_str(),
        "completed" | "exited" | "cancelled" | "failed"
    ) {
        // A concurrent API cancel/erasure owns the terminal transition;
        // reconciliation mirrors it into the workflow run separately.
        return Ok(false);
    }

    if p.status == "waiting" {
        let row = sqlx::query(
            "UPDATE journeys.journey_runs SET status = 'waiting', current_node_id = $2, \
               context = $3, lease_id = NULL, lease_until = NULL, updated_at = clock_timestamp() \
             WHERE run_id = $1 AND status IN ('running', 'waiting') RETURNING run_id",
        )
        .bind(p.run_id)
        .bind(p.current_node_id.as_deref())
        .bind(&p.context)
        .fetch_optional(&mut *conn)
        .await?;
        if row.is_none() {
            return Ok(false);
        }
        if let Some(wait) = &p.wait {
            sqlx::query(
                "UPDATE journeys.journey_waiters SET status = 'cancelled', fired_reason = 'cancel', \
                   completed_at = clock_timestamp(), lease_id = NULL, lease_until = NULL \
                 WHERE run_id = $1 AND node_id <> $2 AND status IN ('waiting', 'claimed')",
            )
            .bind(p.run_id)
            .bind(&wait.node_id)
            .execute(&mut *conn)
            .await?;
            sqlx::query(
                "INSERT INTO journeys.journey_waiters \
                   (run_id, node_id, journey_id, user_id, wait_type, event_type, due_at, status) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, 'waiting') \
                 ON CONFLICT (run_id, node_id) DO UPDATE SET \
                   wait_type = EXCLUDED.wait_type, \
                   event_type = EXCLUDED.event_type, \
                   due_at = EXCLUDED.due_at, \
                   status = 'waiting', \
                   fired_reason = NULL, \
                   fired_by_event_id = NULL, \
                   lease_id = NULL, \
                   lease_until = NULL, \
                   claimed_at = NULL, \
                   completed_at = NULL",
            )
            .bind(p.run_id)
            .bind(&wait.node_id)
            .bind(p.journey_id)
            .bind(&p.user_id)
            .bind(&wait.wait_type)
            .bind(wait.event_type.as_deref())
            .bind(wait.due_at)
            .execute(&mut *conn)
            .await?;
        }
        return Ok(true);
    }

    if matches!(
        p.status.as_str(),
        "completed" | "exited" | "cancelled" | "failed"
    ) {
        let row = sqlx::query(
            "UPDATE journeys.journey_runs SET status = $2, current_node_id = $3, context = $4, \
               end_reason = $5, ended_at = COALESCE(ended_at, clock_timestamp()), \
               lease_id = NULL, lease_until = NULL, updated_at = clock_timestamp() \
             WHERE run_id = $1 AND status IN ('running', 'waiting') \
             RETURNING run_id, journey_id, journey_version, user_id, entry_epoch, status, \
               current_node_id, context, started_at, ended_at, end_reason, updated_at",
        )
        .bind(p.run_id)
        .bind(&p.status)
        .bind(p.current_node_id.as_deref())
        .bind(&p.context)
        .bind(p.end_reason.as_deref())
        .fetch_optional(&mut *conn)
        .await?;
        let Some(row) = row else {
            return Ok(false);
        };
        let reason = waiter_cancel_reason(&p.status, p.end_reason.as_deref());
        sqlx::query(
            "UPDATE journeys.journey_waiters SET status = 'cancelled', fired_reason = $2, \
               completed_at = clock_timestamp(), lease_id = NULL, lease_until = NULL \
             WHERE run_id = $1 AND status IN ('waiting', 'claimed')",
        )
        .bind(p.run_id)
        .bind(reason)
        .execute(&mut *conn)
        .await?;
        let run = run_from_row(&row);
        let kind = match p.status.as_str() {
            "completed" => Some("journey.completed"),
            "exited" => Some("journey.exited"),
            _ => None,
        };
        if let Some(kind) = kind {
            enqueue_lifecycle(&mut *conn, &run, kind, run.ended_at.unwrap_or(run.updated_at))
                .await?;
        }
        return Ok(true);
    }

    // Running state projection (adoption / transient re-queue).
    let res = sqlx::query(
        "UPDATE journeys.journey_runs SET status = 'running', current_node_id = $2, \
           context = $3, updated_at = clock_timestamp() \
         WHERE run_id = $1 AND status IN ('running', 'waiting')",
    )
    .bind(p.run_id)
    .bind(p.current_node_id.as_deref())
    .bind(&p.context)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() > 0)
}

// ---------------------------------------------------------------------------
// Waiter bridge
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct ClaimedWaiter {
    pub waiter: Waiter,
    pub lease_id: Uuid,
}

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

const CLAIM_WAITER_COLS: &str = "w.run_id, w.node_id, w.journey_id, w.user_id, w.wait_type, \
    w.event_type, w.due_at";

pub async fn claim_due_waiters_for_workflow(
    pool: &PgPool,
    lease_id: Uuid,
    limit: i64,
) -> Result<Vec<ClaimedWaiter>> {
    let rows = sqlx::query(&format!(
        "WITH due AS ( \
           SELECT w.run_id, w.node_id FROM journeys.journey_waiters w \
           JOIN journeys.workflow_runs m ON m.run_id = w.run_id \
           WHERE (w.status = 'waiting' \
                  OR (w.status = 'claimed' AND w.lease_until < clock_timestamp())) \
             AND w.due_at IS NOT NULL AND w.due_at <= clock_timestamp() \
             AND NOT EXISTS ( \
               SELECT 1 FROM ops.tasks t \
               WHERE t.kind IN ('journey.timer', 'journey.event_waiter') \
                 AND t.dedupe_key = 'journey.waiter:' || w.run_id::text || ':' || w.node_id) \
           ORDER BY w.due_at LIMIT $2 FOR UPDATE OF w SKIP LOCKED \
         ), updated AS ( \
           UPDATE journeys.journey_waiters w SET status = 'claimed', lease_id = $1, \
             lease_until = clock_timestamp() + interval '30 seconds', \
             claimed_at = clock_timestamp(), attempts = w.attempts + 1 \
           FROM due WHERE w.run_id = due.run_id AND w.node_id = due.node_id \
           RETURNING w.run_id, w.node_id, w.lease_until, w.claimed_at \
         ), marked AS ( \
           INSERT INTO journeys.workflow_waiter_bridge \
             (run_id, node_id, status, lease_id, lease_until, claimed_at, updated_at) \
           SELECT run_id, node_id, 'claimed', $1, lease_until, claimed_at, now() FROM updated \
           ON CONFLICT (run_id, node_id) DO UPDATE SET \
             status = 'claimed', lease_id = EXCLUDED.lease_id, \
             lease_until = EXCLUDED.lease_until, claimed_at = EXCLUDED.claimed_at, \
             processed_at = NULL, result = NULL, error = NULL, updated_at = now() \
           RETURNING run_id \
         ) \
         SELECT {CLAIM_WAITER_COLS} FROM updated u \
         JOIN journeys.journey_waiters w ON w.run_id = u.run_id AND w.node_id = u.node_id \
         ORDER BY w.due_at"
    ))
    .bind(lease_id)
    .bind(limit.max(1))
    .fetch_all(pool)
    .await?;
    Ok(rows
        .iter()
        .map(|r| ClaimedWaiter {
            waiter: waiter_from_row(r),
            lease_id,
        })
        .collect())
}

pub async fn claim_event_waiters_for_workflow(
    pool: &PgPool,
    event_type: &str,
    user_id: &str,
    lease_id: Uuid,
    limit: i64,
) -> Result<Vec<ClaimedWaiter>> {
    let rows = sqlx::query(&format!(
        "WITH matched AS ( \
           SELECT w.run_id, w.node_id FROM journeys.journey_waiters w \
           JOIN journeys.workflow_runs m ON m.run_id = w.run_id \
           WHERE (w.status = 'waiting' \
                  OR (w.status = 'claimed' AND w.lease_until < clock_timestamp())) \
             AND w.wait_type = 'event' AND w.event_type = $1 AND w.user_id = $2 \
             AND NOT EXISTS ( \
               SELECT 1 FROM ops.tasks t \
               WHERE t.kind IN ('journey.timer', 'journey.event_waiter') \
                 AND t.dedupe_key = 'journey.waiter:' || w.run_id::text || ':' || w.node_id) \
           ORDER BY w.created_at LIMIT $4 FOR UPDATE OF w SKIP LOCKED \
         ), updated AS ( \
           UPDATE journeys.journey_waiters w SET status = 'claimed', lease_id = $3, \
             lease_until = clock_timestamp() + interval '30 seconds', \
             claimed_at = clock_timestamp(), attempts = w.attempts + 1 \
           FROM matched WHERE w.run_id = matched.run_id AND w.node_id = matched.node_id \
           RETURNING w.run_id, w.node_id, w.lease_until, w.claimed_at \
         ), marked AS ( \
           INSERT INTO journeys.workflow_waiter_bridge \
             (run_id, node_id, status, lease_id, lease_until, claimed_at, updated_at) \
           SELECT run_id, node_id, 'claimed', $3, lease_until, claimed_at, now() FROM updated \
           ON CONFLICT (run_id, node_id) DO UPDATE SET \
             status = 'claimed', lease_id = EXCLUDED.lease_id, \
             lease_until = EXCLUDED.lease_until, claimed_at = EXCLUDED.claimed_at, \
             processed_at = NULL, result = NULL, error = NULL, updated_at = now() \
           RETURNING run_id \
         ) \
         SELECT {CLAIM_WAITER_COLS} FROM updated u \
         JOIN journeys.journey_waiters w ON w.run_id = u.run_id AND w.node_id = u.node_id \
         ORDER BY w.created_at"
    ))
    .bind(event_type)
    .bind(user_id)
    .bind(lease_id)
    .bind(limit.max(1))
    .fetch_all(pool)
    .await?;
    Ok(rows
        .iter()
        .map(|r| ClaimedWaiter {
            waiter: waiter_from_row(r),
            lease_id,
        })
        .collect())
}

/// Fence-fire the claimed legacy waiter row inside the caller's transaction.
pub async fn fire_claimed_waiter_tx(
    conn: &mut PgConnection,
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
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() > 0)
}

/// Cancel a claimed legacy waiter whose workflow run is already terminal.
pub async fn cancel_claimed_waiter_tx(
    conn: &mut PgConnection,
    run_id: Uuid,
    node_id: &str,
    lease_id: Uuid,
    reason: &str,
    result: &str,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE journeys.journey_waiters SET status = 'cancelled', fired_reason = $4, \
           completed_at = clock_timestamp(), lease_id = NULL, lease_until = NULL \
         WHERE run_id = $1 AND node_id = $2 AND lease_id = $3 AND status = 'claimed'",
    )
    .bind(run_id)
    .bind(node_id)
    .bind(lease_id)
    .bind(reason)
    .execute(&mut *conn)
    .await?;
    if res.rows_affected() == 1 {
        settle_waiter_bridge_tx(conn, run_id, node_id, lease_id, "processed", Some(result), None)
            .await?;
        return Ok(true);
    }
    Ok(false)
}

/// Release a claimed waiter back to `waiting` when its workflow run is busy.
pub async fn release_claimed_waiter_tx(
    conn: &mut PgConnection,
    run_id: Uuid,
    node_id: &str,
    lease_id: Uuid,
    result: &str,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE journeys.journey_waiters SET status = 'waiting', \
           lease_id = NULL, lease_until = NULL \
         WHERE run_id = $1 AND node_id = $2 AND lease_id = $3 AND status = 'claimed'",
    )
    .bind(run_id)
    .bind(node_id)
    .bind(lease_id)
    .execute(&mut *conn)
    .await?;
    if res.rows_affected() == 1 {
        settle_waiter_bridge_tx(conn, run_id, node_id, lease_id, "processed", Some(result), None)
            .await?;
        return Ok(true);
    }
    Ok(false)
}

pub async fn settle_waiter_bridge_tx(
    conn: &mut PgConnection,
    run_id: Uuid,
    node_id: &str,
    lease_id: Uuid,
    status: &str,
    result: Option<&str>,
    error: Option<&str>,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE journeys.workflow_waiter_bridge SET status = $4, \
           lease_id = NULL, lease_until = NULL, processed_at = clock_timestamp(), \
           result = $5, error = $6, updated_at = clock_timestamp() \
         WHERE run_id = $1 AND node_id = $2 AND lease_id = $3 AND status = 'claimed'",
    )
    .bind(run_id)
    .bind(node_id)
    .bind(lease_id)
    .bind(status)
    .bind(result)
    .bind(error)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() == 1)
}

pub async fn fail_waiter_bridge_tx(
    conn: &mut PgConnection,
    run_id: Uuid,
    node_id: &str,
    lease_id: Uuid,
    error: &str,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE journeys.journey_waiters SET status = 'failed', \
           lease_id = NULL, lease_until = NULL, completed_at = clock_timestamp() \
         WHERE run_id = $1 AND node_id = $2 AND lease_id = $3 AND status = 'claimed'",
    )
    .bind(run_id)
    .bind(node_id)
    .bind(lease_id)
    .execute(&mut *conn)
    .await?;
    settle_waiter_bridge_tx(
        conn,
        run_id,
        node_id,
        lease_id,
        "failed",
        None,
        Some(error),
    )
    .await?;
    Ok(res.rows_affected() == 1)
}

// ---------------------------------------------------------------------------
// Signal bridge
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct ClaimedSignal {
    pub signal: Signal,
    pub lease_id: Uuid,
}

fn signal_from_row(r: &sqlx::postgres::PgRow) -> Signal {
    Signal {
        signal_id: r.get("signal_id"),
        signal_type: r.get("signal_type"),
        dedupe_key: r.get("dedupe_key"),
        event_id: r.get("event_id"),
        event_type: r.get("event_type"),
        user_id: r.get("user_id"),
        occurred_at: r.get("occurred_at"),
        payload: r.get("payload"),
    }
}

/// Fenced claim of legacy journey signals mapped through the workflow bridge.
/// The marker is written in the same transaction as the legacy claim.
pub async fn claim_signals_for_workflow(
    pool: &PgPool,
    lease_id: Uuid,
    limit: i64,
) -> Result<Vec<ClaimedSignal>> {
    let rows = sqlx::query(
        "WITH due AS ( \
           SELECT s.signal_id FROM journeys.journey_signals s \
           WHERE (s.status = 'pending' \
                  OR (s.status = 'processing' AND s.lease_until < clock_timestamp())) \
             AND NOT EXISTS ( \
               SELECT 1 FROM ops.tasks t \
               WHERE t.kind = 'journey.signal' \
                 AND t.dedupe_key = 'journey.signal:' || s.signal_id::text) \
           ORDER BY s.received_at, s.signal_id LIMIT $2 FOR UPDATE OF s SKIP LOCKED \
         ), updated AS ( \
           UPDATE journeys.journey_signals s SET status = 'processing', lease_id = $1, \
             lease_until = clock_timestamp() + interval '30 seconds', attempts = s.attempts + 1 \
           FROM due WHERE s.signal_id = due.signal_id \
           RETURNING s.signal_id, s.signal_type, s.dedupe_key, s.event_id, s.event_type, \
             s.user_id, s.occurred_at, s.payload, s.lease_until, s.received_at \
         ), marked AS ( \
           INSERT INTO journeys.workflow_signal_bridge \
             (signal_id, status, lease_id, lease_until, claimed_at, updated_at) \
           SELECT signal_id, 'claimed', $1, lease_until, clock_timestamp(), now() FROM updated \
           ON CONFLICT (signal_id) DO UPDATE SET \
             status = 'claimed', lease_id = EXCLUDED.lease_id, \
             lease_until = EXCLUDED.lease_until, claimed_at = clock_timestamp(), \
             processed_at = NULL, result = NULL, error = NULL, updated_at = now() \
           RETURNING signal_id \
         ) \
         SELECT signal_id, signal_type, dedupe_key, event_id, event_type, user_id, \
                occurred_at, payload FROM updated ORDER BY received_at, signal_id"
    )
    .bind(lease_id)
    .bind(limit.max(1))
    .fetch_all(pool)
    .await?;
    Ok(rows
        .iter()
        .map(|r| ClaimedSignal {
            signal: signal_from_row(r),
            lease_id,
        })
        .collect())
}

/// Fence-settle a claimed signal and its bridge marker atomically.
pub async fn finish_signal_tx(
    conn: &mut PgConnection,
    signal_id: Uuid,
    lease_id: Uuid,
    status: &str,
    error: Option<&str>,
    result: Option<&str>,
) -> Result<bool> {
    let legacy = sqlx::query(
        "UPDATE journeys.journey_signals SET status = $3, error = $4, \
           processed_at = clock_timestamp(), lease_id = NULL, lease_until = NULL \
         WHERE signal_id = $1 AND lease_id = $2 AND status = 'processing'",
    )
    .bind(signal_id)
    .bind(lease_id)
    .bind(status)
    .bind(error)
    .execute(&mut *conn)
    .await?;
    if legacy.rows_affected() != 1 {
        return Ok(false);
    }
    let marker_status = if status == "failed" { "failed" } else { "processed" };
    sqlx::query(
        "UPDATE journeys.workflow_signal_bridge SET status = $3, \
           lease_id = NULL, lease_until = NULL, processed_at = clock_timestamp(), \
           result = $4, error = $5, updated_at = clock_timestamp() \
         WHERE signal_id = $1 AND lease_id = $2 AND status = 'claimed'",
    )
    .bind(signal_id)
    .bind(lease_id)
    .bind(marker_status)
    .bind(result)
    .bind(error)
    .execute(&mut *conn)
    .await?;
    Ok(true)
}

/// Return a claimed signal to pending (fan-out page budget/audience pending)
/// without inflating attempts; marker records why the claim was released.
pub async fn defer_signal_tx(
    conn: &mut PgConnection,
    signal_id: Uuid,
    lease_id: Uuid,
    reason: &str,
) -> Result<bool> {
    let legacy = sqlx::query(
        "UPDATE journeys.journey_signals SET status = 'pending', lease_id = NULL, \
           lease_until = NULL, processed_at = NULL, error = $3, \
           attempts = GREATEST(attempts - 1, 0) \
         WHERE signal_id = $1 AND lease_id = $2 AND status = 'processing'",
    )
    .bind(signal_id)
    .bind(lease_id)
    .bind(reason)
    .execute(&mut *conn)
    .await?;
    if legacy.rows_affected() != 1 {
        return Ok(false);
    }
    sqlx::query(
        "UPDATE journeys.workflow_signal_bridge SET status = 'processed', \
           lease_id = NULL, lease_until = NULL, processed_at = clock_timestamp(), \
           result = 'deferred', error = $3, updated_at = clock_timestamp() \
         WHERE signal_id = $1 AND lease_id = $2 AND status = 'claimed'",
    )
    .bind(signal_id)
    .bind(lease_id)
    .bind(reason)
    .execute(&mut *conn)
    .await?;
    Ok(true)
}

// ---------------------------------------------------------------------------
// Trigger run idempotency
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub enum TriggerRunOutcome {
    AlreadyCreated,
    Created(JourneyRun),
    Blocked,
}

/// Create a triggered legacy run and its `(signal_id, journey_id)` marker in
/// one transaction so replay after a crash cannot duplicate the run.
#[allow(clippy::too_many_arguments)]
pub async fn create_trigger_run(
    pool: &PgPool,
    signal_id: Uuid,
    journey: &Journey,
    user_id: &str,
    trigger_type: &str,
    extra_context: Value,
    max_entries: Option<(i64, i64)>,
) -> Result<TriggerRunOutcome> {
    let mut tx = pool.begin().await?;
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM journeys.workflow_trigger_runs \
          WHERE signal_id = $1 AND journey_id = $2)",
    )
    .bind(signal_id)
    .bind(journey.journey_id)
    .fetch_one(&mut *tx)
    .await?;
    if exists {
        return Ok(TriggerRunOutcome::AlreadyCreated);
    }
    let entry = journey
        .definition
        .get("entry_node_id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let mut context = json!({"trigger_type": trigger_type});
    if let Some(obj) = extra_context.as_object() {
        for (key, value) in obj {
            context[key] = value.clone();
        }
    }
    let run = create_run_limited_conn(
        &mut tx,
        journey.journey_id,
        journey.version,
        user_id,
        0,
        &entry,
        context,
        &journey.reentry_policy,
        max_entries,
    )
    .await?;
    let Some(run) = run else {
        return Ok(TriggerRunOutcome::Blocked);
    };
    sqlx::query(
        "INSERT INTO journeys.workflow_trigger_runs (signal_id, journey_id, run_id) \
         VALUES ($1, $2, $3) ON CONFLICT (signal_id, journey_id) DO NOTHING",
    )
    .bind(signal_id)
    .bind(journey.journey_id)
    .bind(run.run_id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(TriggerRunOutcome::Created(run))
}

// ---------------------------------------------------------------------------
// Paged scheduled fan-out
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FanoutCursor {
    pub signal_id: Uuid,
    pub after_ordinal: i64,
}

#[derive(Debug, Clone)]
pub struct FanoutMember {
    pub ordinal: i64,
    pub user_id: String,
    pub processed: bool,
    pub run_id: Option<Uuid>,
}

#[derive(Debug, Clone)]
pub struct Page {
    pub members: Vec<FanoutMember>,
    pub next_cursor: Option<FanoutCursor>,
    pub done: bool,
}

/// Keyset page over `schedule_fanout_members` (never loads the full audience).
pub async fn page_members(pool: &PgPool, cursor: &FanoutCursor, limit: usize) -> Result<Page> {
    let limit = limit.clamp(1, 1_000) as i64;
    let rows = sqlx::query(
        "SELECT ordinal, user_id, processed, run_id \
         FROM journeys.schedule_fanout_members \
         WHERE signal_id = $1 AND ordinal > $2 \
         ORDER BY ordinal ASC LIMIT $3",
    )
    .bind(cursor.signal_id)
    .bind(cursor.after_ordinal)
    .bind(limit + 1)
    .fetch_all(pool)
    .await?;
    let mut members: Vec<FanoutMember> = rows
        .iter()
        .map(|r| FanoutMember {
            ordinal: r.get("ordinal"),
            user_id: r.get("user_id"),
            processed: r.get("processed"),
            run_id: r.get("run_id"),
        })
        .collect();
    let has_more = members.len() as i64 > limit;
    if has_more {
        members.truncate(limit as usize);
    }
    let next_cursor = members.last().filter(|_| has_more).map(|m| FanoutCursor {
        signal_id: cursor.signal_id,
        after_ordinal: m.ordinal,
    });
    let done = !has_more;
    Ok(Page {
        members,
        next_cursor,
        done,
    })
}

pub async fn load_fanout_progress(pool: &PgPool, signal_id: Uuid) -> Result<Option<(i64, bool)>> {
    let row: Option<(i64, bool)> = sqlx::query_as(
        "SELECT after_ordinal, completed FROM journeys.schedule_fanout_progress \
         WHERE signal_id = $1",
    )
    .bind(signal_id)
    .fetch_optional(pool)
    .await?;
    Ok(row)
}

pub async fn save_fanout_progress(
    pool: &PgPool,
    signal_id: Uuid,
    after_ordinal: i64,
    completed: bool,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO journeys.schedule_fanout_progress \
           (signal_id, after_ordinal, completed, updated_at) \
         VALUES ($1, $2, $3, clock_timestamp()) \
         ON CONFLICT (signal_id) DO UPDATE SET \
           after_ordinal = GREATEST(journeys.schedule_fanout_progress.after_ordinal, EXCLUDED.after_ordinal), \
           completed = journeys.schedule_fanout_progress.completed OR EXCLUDED.completed, \
           updated_at = clock_timestamp()",
    )
    .bind(signal_id)
    .bind(after_ordinal)
    .bind(completed)
    .execute(pool)
    .await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Connection-scoped side effects shared with the workflow transition tx
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
pub async fn insert_goal_tx(
    conn: &mut PgConnection,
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
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn update_attribute_tx(conn: &mut PgConnection, user_id: &str, attrs: Value) -> Result<()> {
    sqlx::query(
        "UPDATE identity.profiles SET attributes = attributes || $2::jsonb, \
         updated_at = clock_timestamp() WHERE user_id = $1",
    )
    .bind(user_id)
    .bind(attrs)
    .execute(&mut *conn)
    .await?;
    crate::segments::upsert_dirty(&mut *conn, user_id, &[], "profile").await?;
    Ok(())
}

/// Enqueue an explicit journey webhook node inside the workflow transition
/// transaction. Deterministic dedupe key matches the legacy node contract.
#[allow(clippy::too_many_arguments)]
pub async fn enqueue_webhook_node_tx(
    conn: &mut PgConnection,
    run_id: Uuid,
    journey_id: Uuid,
    journey_version: i32,
    user_id: &str,
    node_id: &str,
    destination_id: Uuid,
    body: Value,
) -> Result<()> {
    let kind = "journey.webhook";
    let payload = crate::delivery::outbound_envelope(
        kind,
        Utc::now(),
        json!({
            "journey_id": journey_id,
            "version": journey_version,
            "run_id": run_id,
            "user_id": user_id,
            "node_id": node_id,
            "payload": body,
        }),
    );
    let key = format!("journey-webhook:{run_id}:{node_id}:{journey_version}");
    let inserted = crate::delivery::enqueue_outbound(
        &mut *conn,
        kind,
        Some(user_id),
        &key,
        &payload,
        Some(destination_id),
    )
    .await?;
    if inserted.is_empty() {
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM delivery.outbound_webhook_events \
             WHERE destination_id = $1 AND dedupe_key = $2)",
        )
        .bind(destination_id)
        .bind(&key)
        .fetch_one(&mut *conn)
        .await?;
        if !exists {
            return Err(StorageError::NotFound(
                "inactive webhook destination".into(),
            ));
        }
    }
    Ok(())
}

/// Settle any still-claimed waiter bridge rows for a run that became terminal
/// outside the workflow bridge (API cancel/erasure).
pub async fn settle_claimed_waiter_bridges_for_run_tx(
    conn: &mut PgConnection,
    run_id: Uuid,
    result: &str,
) -> Result<u64> {
    let res = sqlx::query(
        "UPDATE journeys.workflow_waiter_bridge SET status = 'processed', \
           lease_id = NULL, lease_until = NULL, processed_at = clock_timestamp(), \
           result = $2, error = NULL, updated_at = clock_timestamp() \
         WHERE run_id = $1 AND status = 'claimed'",
    )
    .bind(run_id)
    .bind(result)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected())
}

/// Quarantine a poisoned workflow run: mark it failed without replaying history
/// so the worker stops retrying corrupt state, and mirror the terminal state to
/// its legacy projection + open waiters/markers.
pub async fn quarantine_workflow_run(pool: &PgPool, run_id: Uuid, reason: &str) -> Result<bool> {
    let mut tx = pool.begin().await?;
    let row = sqlx::query(
        "UPDATE workflow.runs \
         SET status = 'failed', end_reason = $2, \
             ended_at = COALESCE(ended_at, now()), \
             lease_id = NULL, lease_until = NULL, updated_at = now() \
         WHERE run_id = $1 AND status NOT IN ('completed','exited','cancelled','failed') \
         RETURNING current_node_id",
    )
    .bind(run_id)
    .bind(reason)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        tx.rollback().await?;
        return Ok(false);
    };
    let current_node_id: Option<String> = row.get("current_node_id");
    sqlx::query(
        "UPDATE journeys.journey_runs \
         SET status = 'failed', current_node_id = COALESCE($3, current_node_id), \
             end_reason = $2, ended_at = COALESCE(ended_at, clock_timestamp()), \
             lease_id = NULL, lease_until = NULL, updated_at = clock_timestamp() \
         WHERE run_id = $1 AND status IN ('running', 'waiting')",
    )
    .bind(run_id)
    .bind(reason)
    .bind(current_node_id.as_deref())
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE journeys.journey_waiters SET status = 'cancelled', fired_reason = 'cancel', \
           completed_at = clock_timestamp(), lease_id = NULL, lease_until = NULL \
         WHERE run_id = $1 AND status IN ('waiting', 'claimed')",
    )
    .bind(run_id)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE journeys.workflow_waiter_bridge SET status = 'failed', error = $2, \
           lease_id = NULL, lease_until = NULL, processed_at = clock_timestamp(), \
           updated_at = clock_timestamp() \
         WHERE run_id = $1 AND status = 'claimed'",
    )
    .bind(run_id)
    .bind(reason)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(true)
}

// ---------------------------------------------------------------------------
// Observability queries
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, Default)]
pub struct BridgeBacklog {
    pub signals_pending: i64,
    pub signal_lag_seconds: i64,
    pub waiters_pending: i64,
    pub waiter_lag_seconds: i64,
}

pub async fn bridge_backlog(pool: &PgPool) -> Result<BridgeBacklog> {
    let signal_row = sqlx::query(
        "SELECT count(*)::bigint AS pending, \
                COALESCE(EXTRACT(EPOCH FROM (clock_timestamp() - min(received_at)))::bigint, 0) \
                  AS lag_seconds \
         FROM journeys.journey_signals \
         WHERE status IN ('pending', 'processing')",
    )
    .fetch_one(pool)
    .await?;
    let waiter_row = sqlx::query(
        "SELECT count(*)::bigint AS pending, \
                COALESCE(EXTRACT(EPOCH FROM (clock_timestamp() - min(created_at)))::bigint, 0) \
                  AS lag_seconds \
         FROM journeys.journey_waiters \
         WHERE status IN ('waiting', 'claimed')",
    )
    .fetch_one(pool)
    .await?;
    Ok(BridgeBacklog {
        signals_pending: signal_row.get("pending"),
        signal_lag_seconds: signal_row.get("lag_seconds"),
        waiters_pending: waiter_row.get("pending"),
        waiter_lag_seconds: waiter_row.get("lag_seconds"),
    })
}

/// Count mapped runs where the legacy projection and workflow state diverge.
pub async fn count_parity_divergences(pool: &PgPool) -> Result<i64> {
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM journeys.workflow_runs m \
         JOIN workflow.runs w ON w.run_id = m.run_id \
         JOIN journeys.journey_runs r ON r.run_id = m.run_id \
         WHERE w.status <> r.status \
            OR COALESCE(w.current_node_id, '') <> COALESCE(r.current_node_id, '')",
    )
    .fetch_one(pool)
    .await?;
    Ok(count)
}

/// Helper for tests/diagnostics: list history events for a run (bounded page).
pub async fn history_page(
    pool: &PgPool,
    run_id: Uuid,
    after_seq: i64,
    limit: usize,
) -> Result<Vec<StoredHistoryEvent>> {
    let mut conn = pool.acquire().await?;
    wf::list_history_page(&mut conn, run_id, after_seq, limit)
        .await
        .map_err(workflow_error)
}

/// Expose claim helper for engine callers that need a run lease on a specific
/// waiting/running journey workflow run.
pub async fn claim_run_for_event(
    conn: &mut PgConnection,
    run_id: Uuid,
    lease_id: Uuid,
    lease_ttl: std::time::Duration,
) -> Result<Option<ClaimedRun>> {
    wf::claim_run_for_event(conn, run_id, lease_id, lease_ttl)
        .await
        .map_err(workflow_error)
}
