//! Third-party connector storage: connections (encrypted credentials),
//! flows (segment/event bindings) and the delivery ledger + jobs.
//! Fan-out hooks (`fan_out_lifecycle`, `fan_out_tracked_event`) run inside
//! the caller's transaction from the outbox / ingestion choke points.

use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres, QueryBuilder, Row};
use uuid::Uuid;

use super::Result;

pub const CONNECTOR_PROVIDERS: &[&str] = &[
    "meta",
    "google_ads",
    "google_analytics",
    "tiktok",
    "hubspot",
    "mailchimp",
    "slack",
];
pub const FLOW_KINDS: &[&str] = &[
    "audience_sync",
    "event_forward",
    "record_sync",
    "notification",
];
pub const CONNECTION_STATUSES: &[&str] =
    &["connected", "needs_attention", "paused", "disconnected"];
pub const DELIVERY_STATUSES: &[&str] = &[
    "pending",
    "processing",
    "delivered",
    "partial",
    "failed",
    "dead",
    "cancelled",
];
pub const JOB_KIND_CONNECTOR_DELIVER: &str = "connector.deliver";

const LIFECYCLE_EVENT_TYPES: &[&str] = &[
    "journey.entered",
    "journey.completed",
    "journey.exited",
    "message.sent",
    "message.delivered",
    "message.bounced",
    "message.failed",
    "segment.membership.changed",
    "profile.deleted",
];

#[derive(Debug, Clone)]
pub struct ConnectionRecord {
    pub connection_id: Uuid,
    pub provider: String,
    pub name: String,
    pub status: String,
    pub auth_type: String,
    pub credentials_ciphertext: Vec<u8>,
    pub credentials_nonce: Vec<u8>,
    pub secret_version: i32,
    pub public_config: Value,
    pub last_tested_at: Option<DateTime<Utc>>,
    pub last_test_status: Option<String>,
    pub last_test_error: Option<String>,
    pub last_test_latency_ms: Option<i32>,
    pub health_detail: String,
    pub active_flow_count: i64,
    pub created_by: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct FlowRecord {
    pub flow_id: Uuid,
    pub connection_id: Uuid,
    pub name: String,
    pub kind: String,
    pub status: String,
    pub segment_id: Option<Uuid>,
    pub target: Value,
    pub tested_config_sha256: Option<String>,
    pub last_run_at: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
    pub last_success_at: Option<DateTime<Utc>>,
    pub last_success_status: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct ConnectorDeliveryRecord {
    pub delivery_id: Uuid,
    pub flow_id: Uuid,
    pub kind: String,
    pub op: String,
    pub subject_id: Option<String>,
    pub dedupe_key: String,
    pub payload: Value,
    pub status: String,
    pub attempts: i32,
    pub max_attempts: i32,
    pub due_at: DateTime<Utc>,
    pub lease_id: Option<Uuid>,
    pub lease_until: Option<DateTime<Utc>>,
    pub last_status_code: Option<i32>,
    pub last_error: Option<String>,
    pub provider_ref: Option<String>,
    pub item_count: i32,
    pub success_count: i32,
    pub failed_count: i32,
    pub failure_summary: Value,
    pub request_preview: Value,
    pub response_preview: Value,
    pub replay_of: Option<Uuid>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub delivered_at: Option<DateTime<Utc>>,
    pub flow_name: String,
    pub flow_kind: String,
    pub provider: String,
    pub connection_id: Uuid,
    pub connection_name: String,
    /// True when an active connector.deliver job references this delivery.
    pub has_active_job: bool,
}

#[derive(Debug, Clone, Default)]
pub struct DeliveryStats {
    pub delivered_24h: i64,
    pub failed_24h: i64,
    pub queued: i64,
    pub retrying: i64,
    pub needs_action: i64,
}

#[derive(Debug, Clone)]
pub struct NewConnection {
    pub provider: String,
    pub name: String,
    pub auth_type: String,
    pub credentials_ciphertext: Vec<u8>,
    pub credentials_nonce: Vec<u8>,
    pub public_config: Value,
    pub created_by: Option<String>,
    pub initial_status: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct ConnectionPatch {
    pub name: Option<String>,
    pub status: Option<String>,
    pub public_config: Option<Value>,
    pub credentials_ciphertext: Option<Vec<u8>>,
    pub credentials_nonce: Option<Vec<u8>>,
    pub health_detail: Option<String>,
}

#[derive(Debug, Clone)]
pub struct NewFlow {
    pub connection_id: Uuid,
    pub name: String,
    pub kind: String,
    pub segment_id: Option<Uuid>,
    pub target: Value,
}

#[derive(Debug, Clone, Default)]
pub struct FlowPatch {
    pub name: Option<String>,
    pub status: Option<String>,
    pub segment_id: Option<Option<Uuid>>,
    pub target: Option<Value>,
    pub tested_config_sha256: Option<Option<String>>,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone)]
pub struct NewDelivery {
    pub flow_id: Uuid,
    pub kind: String,
    pub op: String,
    pub subject_id: Option<String>,
    pub dedupe_key: String,
    pub payload: Value,
    pub max_attempts: Option<i32>,
    pub due_at: Option<DateTime<Utc>>,
    pub item_count: i32,
}

#[derive(Debug, Clone)]
pub struct DeliveryFinish {
    pub status: String,
    pub last_status_code: Option<i32>,
    pub last_error: Option<String>,
    pub provider_ref: Option<String>,
    pub item_count: i32,
    pub success_count: i32,
    pub failed_count: i32,
    pub failure_summary: Value,
    pub request_preview: Value,
    pub response_preview: Value,
}

#[derive(Debug, Clone, Default)]
pub struct DeliveryFilter {
    pub flow_id: Option<Uuid>,
    pub connection_id: Option<Uuid>,
    pub provider: Option<String>,
    pub status: Option<String>,
    pub limit: i64,
    pub cursor_created_at: Option<DateTime<Utc>>,
    pub cursor_delivery_id: Option<Uuid>,
}

// ---------------------------------------------------------------------------
// Row mapping (by column name; defaults only for absent/nullable columns)
// ---------------------------------------------------------------------------

fn col<T>(row: &sqlx::postgres::PgRow, name: &str) -> T
where
    T: for<'a> sqlx::decode::Decode<'a, Postgres> + sqlx::types::Type<Postgres> + Send + Default,
{
    row.try_get::<T, _>(name).unwrap_or_default()
}

fn trunc(s: &str, max: usize) -> String {
    s.chars().take(max).collect()
}

const CONNECTION_COLS: &str = "c.connection_id, c.provider, c.name, c.status, c.auth_type, \
    c.credentials_ciphertext, c.credentials_nonce, c.secret_version, c.public_config, \
    c.last_tested_at, c.last_test_status, c.last_test_error, c.last_test_latency_ms, \
    c.health_detail, c.created_by, c.created_at, c.updated_at, \
    (SELECT count(*) FROM delivery.connector_flows f \
     WHERE f.connection_id = c.connection_id AND f.status = 'active') AS active_flow_count";

const CONNECTION_COLS_PLAIN: &str = "connection_id, provider, name, status, auth_type, \
    credentials_ciphertext, credentials_nonce, secret_version, public_config, \
    last_tested_at, last_test_status, last_test_error, last_test_latency_ms, \
    health_detail, created_by, created_at, updated_at, 0::bigint AS active_flow_count";

fn connection_from(row: &sqlx::postgres::PgRow) -> ConnectionRecord {
    ConnectionRecord {
        connection_id: col(row, "connection_id"),
        provider: col(row, "provider"),
        name: col(row, "name"),
        status: col(row, "status"),
        auth_type: col(row, "auth_type"),
        credentials_ciphertext: col(row, "credentials_ciphertext"),
        credentials_nonce: col(row, "credentials_nonce"),
        secret_version: col(row, "secret_version"),
        public_config: col(row, "public_config"),
        last_tested_at: col(row, "last_tested_at"),
        last_test_status: col(row, "last_test_status"),
        last_test_error: col(row, "last_test_error"),
        last_test_latency_ms: col(row, "last_test_latency_ms"),
        health_detail: col(row, "health_detail"),
        active_flow_count: col(row, "active_flow_count"),
        created_by: col(row, "created_by"),
        created_at: col(row, "created_at"),
        updated_at: col(row, "updated_at"),
    }
}

const FLOW_COLS: &str = "flow_id, connection_id, name, kind, status, segment_id, target, \
    tested_config_sha256, last_run_at, last_error, last_success_at, last_success_status, \
    created_at, updated_at";

fn flow_from(row: &sqlx::postgres::PgRow) -> FlowRecord {
    FlowRecord {
        flow_id: col(row, "flow_id"),
        connection_id: col(row, "connection_id"),
        name: col(row, "name"),
        kind: col(row, "kind"),
        status: col(row, "status"),
        segment_id: col(row, "segment_id"),
        target: col(row, "target"),
        tested_config_sha256: col(row, "tested_config_sha256"),
        last_run_at: col(row, "last_run_at"),
        last_error: col(row, "last_error"),
        last_success_at: col(row, "last_success_at"),
        last_success_status: col(row, "last_success_status"),
        created_at: col(row, "created_at"),
        updated_at: col(row, "updated_at"),
    }
}

const DELIVERY_SELECT_COLS: &str = "d.delivery_id, d.flow_id, d.kind, d.op, d.subject_id, \
    d.dedupe_key, d.payload, d.status, d.attempts, d.max_attempts, d.due_at, d.lease_id, \
    d.lease_until, d.last_status_code, d.last_error, d.provider_ref, d.item_count, \
    d.success_count, d.failed_count, d.failure_summary, d.request_preview, \
    d.response_preview, d.replay_of, d.created_at, d.updated_at, d.delivered_at, \
    COALESCE(f.name,'') AS flow_name, COALESCE(f.kind,'') AS flow_kind, \
    COALESCE(c.provider,'') AS provider, COALESCE(f.connection_id, d.flow_id) AS connection_id, \
    COALESCE(c.name,'') AS connection_name, \
    EXISTS (SELECT 1 FROM delivery.jobs j \
            WHERE j.kind='connector.deliver' AND j.status IN ('pending','processing','failed') \
              AND j.payload->>'delivery_id' = d.delivery_id::text) AS has_active_job";

const DELIVERY_JOIN: &str = "FROM delivery.connector_deliveries d \
    LEFT JOIN delivery.connector_flows f ON f.flow_id = d.flow_id \
    LEFT JOIN delivery.connector_connections c ON c.connection_id = f.connection_id";

fn delivery_from(row: &sqlx::postgres::PgRow) -> ConnectorDeliveryRecord {
    ConnectorDeliveryRecord {
        delivery_id: col(row, "delivery_id"),
        flow_id: col(row, "flow_id"),
        kind: col(row, "kind"),
        op: col(row, "op"),
        subject_id: col(row, "subject_id"),
        dedupe_key: col(row, "dedupe_key"),
        payload: col(row, "payload"),
        status: col(row, "status"),
        attempts: col(row, "attempts"),
        max_attempts: col(row, "max_attempts"),
        due_at: col(row, "due_at"),
        lease_id: col(row, "lease_id"),
        lease_until: col(row, "lease_until"),
        last_status_code: col(row, "last_status_code"),
        last_error: col(row, "last_error"),
        provider_ref: col(row, "provider_ref"),
        item_count: col(row, "item_count"),
        success_count: col(row, "success_count"),
        failed_count: col(row, "failed_count"),
        failure_summary: col(row, "failure_summary"),
        request_preview: col(row, "request_preview"),
        response_preview: col(row, "response_preview"),
        replay_of: col(row, "replay_of"),
        created_at: col(row, "created_at"),
        updated_at: col(row, "updated_at"),
        delivered_at: col(row, "delivered_at"),
        flow_name: col(row, "flow_name"),
        flow_kind: col(row, "flow_kind"),
        provider: col(row, "provider"),
        connection_id: col(row, "connection_id"),
        connection_name: col(row, "connection_name"),
        has_active_job: col(row, "has_active_job"),
    }
}

// ---------------------------------------------------------------------------
// Pure helpers
// ---------------------------------------------------------------------------

pub fn flow_fingerprint(
    kind: &str,
    target: &Value,
    connection_id: Uuid,
    secret_version: i32,
    public_config: &Value,
) -> String {
    let raw = format!(
        "connector-fp:v2|{}|{}|{}|{}|{}",
        connection_id.simple(),
        kind,
        serde_json::to_string(target).unwrap_or_default(),
        secret_version,
        serde_json::to_string(public_config).unwrap_or_default()
    );
    hex::encode(Sha256::digest(raw.as_bytes()))
}

pub fn flow_tested_ok(flow: &FlowRecord, conn: &ConnectionRecord) -> bool {
    flow.tested_config_sha256.as_deref()
        == Some(
            flow_fingerprint(
                &flow.kind,
                &flow.target,
                flow.connection_id,
                conn.secret_version,
                &conn.public_config,
            )
            .as_str(),
        )
}

fn target_str_array_contains(target: &Value, key: &str, needle: &str) -> bool {
    target
        .get(key)
        .and_then(Value::as_array)
        .is_some_and(|arr| arr.iter().any(|v| v.as_str() == Some(needle)))
}

fn target_bool_not_false(target: &Value, key: &str) -> bool {
    target.get(key).and_then(Value::as_bool) != Some(false)
}

// ---------------------------------------------------------------------------
// Connections
// ---------------------------------------------------------------------------

pub async fn insert_connection(
    conn: &mut sqlx::PgConnection,
    input: &NewConnection,
) -> Result<ConnectionRecord> {
    let status = input
        .initial_status
        .clone()
        .unwrap_or_else(|| "connected".to_string());
    let row = sqlx::query(&format!(
        "INSERT INTO delivery.connector_connections \
         (provider,name,status,auth_type,credentials_ciphertext,credentials_nonce,public_config,created_by) \
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8) RETURNING {CONNECTION_COLS_PLAIN}"
    ))
    .bind(&input.provider)
    .bind(&input.name)
    .bind(&status)
    .bind(&input.auth_type)
    .bind(&input.credentials_ciphertext)
    .bind(&input.credentials_nonce)
    .bind(&input.public_config)
    .bind(input.created_by.as_deref())
    .fetch_one(&mut *conn)
    .await?;
    Ok(connection_from(&row))
}

pub async fn get_connection(pool: &PgPool, id: Uuid) -> Result<Option<ConnectionRecord>> {
    let row = sqlx::query(&format!(
        "SELECT {CONNECTION_COLS} FROM delivery.connector_connections c WHERE c.connection_id=$1"
    ))
    .bind(id)
    .fetch_optional(pool)
    .await?;
    Ok(row.as_ref().map(connection_from))
}

pub async fn get_connection_tx(
    conn: &mut sqlx::PgConnection,
    id: Uuid,
) -> Result<Option<ConnectionRecord>> {
    let row = sqlx::query(&format!(
        "SELECT {CONNECTION_COLS} FROM delivery.connector_connections c WHERE c.connection_id=$1"
    ))
    .bind(id)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row.as_ref().map(connection_from))
}

pub async fn get_connection_for_update(
    conn: &mut sqlx::PgConnection,
    id: Uuid,
) -> Result<Option<ConnectionRecord>> {
    let row = sqlx::query(&format!(
        "SELECT {CONNECTION_COLS} FROM delivery.connector_connections c \
         WHERE c.connection_id=$1 FOR UPDATE"
    ))
    .bind(id)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row.as_ref().map(connection_from))
}

pub async fn list_connections(pool: &PgPool) -> Result<Vec<ConnectionRecord>> {
    let rows = sqlx::query(&format!(
        "SELECT {CONNECTION_COLS} FROM delivery.connector_connections c \
         ORDER BY c.created_at DESC LIMIT 500"
    ))
    .fetch_all(pool)
    .await?;
    Ok(rows.iter().map(connection_from).collect())
}

pub async fn update_connection(
    conn: &mut sqlx::PgConnection,
    id: Uuid,
    patch: &ConnectionPatch,
) -> Result<Option<ConnectionRecord>> {
    let Some(cur) = get_connection_for_update(conn, id).await? else {
        return Ok(None);
    };
    let rotating = patch.credentials_ciphertext.is_some() && patch.credentials_nonce.is_some();
    let config_changed = patch
        .public_config
        .as_ref()
        .is_some_and(|v| v != &cur.public_config);
    let reconnect_requires_retest =
        patch.status.as_deref() == Some("connected") && cur.status != "connected";
    let status_degraded = patch.status.as_deref() != Some("connected")
        && patch.status.is_some()
        && cur.status == "connected";
    let invalidate_tests = rotating || config_changed || reconnect_requires_retest;
    let pause_flows = invalidate_tests || status_degraded;
    let status: Option<String> = match (rotating, patch.status.clone()) {
        (true, Some(s)) => Some(s),
        (true, None) => Some("connected".to_string()),
        (false, s) => s,
    };
    let cred_ct: Option<&[u8]> = if rotating {
        patch.credentials_ciphertext.as_deref()
    } else {
        None
    };
    let cred_nonce: Option<&[u8]> = if rotating {
        patch.credentials_nonce.as_deref()
    } else {
        None
    };
    sqlx::query(
        "UPDATE delivery.connector_connections c SET \
         name=COALESCE($2,c.name), status=COALESCE($3,c.status), \
         public_config=COALESCE($4,c.public_config), \
         credentials_ciphertext=COALESCE($5,c.credentials_ciphertext), \
         credentials_nonce=COALESCE($6,c.credentials_nonce), \
         secret_version=CASE WHEN $7 THEN c.secret_version + 1 ELSE c.secret_version END, \
         last_test_status=CASE WHEN $9 THEN NULL ELSE c.last_test_status END, \
         last_tested_at=CASE WHEN $9 THEN NULL ELSE c.last_tested_at END, \
         last_test_error=CASE WHEN $9 THEN NULL ELSE c.last_test_error END, \
         last_test_latency_ms=CASE WHEN $9 THEN NULL ELSE c.last_test_latency_ms END, \
         health_detail=COALESCE($8,c.health_detail), \
         updated_at=clock_timestamp() \
         WHERE c.connection_id=$1",
    )
    .bind(id)
    .bind(patch.name.as_deref())
    .bind(status.as_deref())
    .bind(patch.public_config.as_ref())
    .bind(cred_ct)
    .bind(cred_nonce)
    .bind(rotating)
    .bind(patch.health_detail.as_deref())
    .bind(invalidate_tests)
    .execute(&mut *conn)
    .await?;
    if pause_flows {
        let reason = if rotating || config_changed {
            "connection_settings_changed_test_required"
        } else if reconnect_requires_retest {
            "connection_reconnected_test_required"
        } else {
            "connection_inactive"
        };
        invalidate_connection_flows(conn, id, reason).await?;
    }
    get_connection_tx(conn, id).await
}

/// Clear tested flow fingerprints and pause active flows when the effective
/// connection configuration, credentials or auth state changes.
pub async fn invalidate_connection_flows(
    conn: &mut sqlx::PgConnection,
    connection_id: Uuid,
    reason: &str,
) -> Result<()> {
    sqlx::query(
        "UPDATE delivery.connector_flows SET tested_config_sha256=NULL, \
         status=CASE WHEN status='active' THEN 'paused' ELSE status END, \
         last_error=CASE WHEN status='active' THEN $2 ELSE last_error END, \
         updated_at=clock_timestamp() WHERE connection_id=$1",
    )
    .bind(connection_id)
    .bind(trunc(reason, 500))
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn save_connection_credentials(
    conn: &mut sqlx::PgConnection,
    connection_id: Uuid,
    ciphertext: &[u8],
    nonce: &[u8],
) -> Result<()> {
    sqlx::query(
        "UPDATE delivery.connector_connections SET credentials_ciphertext=$2, \
         credentials_nonce=$3, updated_at=clock_timestamp() WHERE connection_id=$1",
    )
    .bind(connection_id)
    .bind(ciphertext)
    .bind(nonce)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub async fn touch_connection_test(
    conn: &mut sqlx::PgConnection,
    id: Uuid,
    ok: bool,
    latency_ms: i32,
    error: Option<&str>,
    status_after: &str,
    new_credentials: Option<(&[u8], &[u8])>,
    new_public_config: Option<&Value>,
) -> Result<Option<ConnectionRecord>> {
    let err = error.map(|e| trunc(e, 500));
    let health = if ok {
        String::new()
    } else {
        trunc(error.unwrap_or_default(), 500)
    };
    let test_status = if ok { "passed" } else { "failed" };
    let (cred_ct, cred_nonce): (Option<&[u8]>, Option<&[u8]>) = match new_credentials {
        Some((ct, nonce)) => (Some(ct), Some(nonce)),
        None => (None, None),
    };
    let _ = ok;
    sqlx::query(
        "UPDATE delivery.connector_connections c SET \
         last_tested_at=clock_timestamp(), last_test_status=$2, last_test_error=$3, \
         last_test_latency_ms=$4, status=$5, health_detail=$6, \
         credentials_ciphertext=COALESCE($7,c.credentials_ciphertext), \
         credentials_nonce=COALESCE($8,c.credentials_nonce), \
         public_config=CASE WHEN $9::jsonb IS NULL THEN c.public_config \
            ELSE c.public_config || $9::jsonb END, \
         updated_at=clock_timestamp() \
         WHERE c.connection_id=$1",
    )
    .bind(id)
    .bind(test_status)
    .bind(err.as_deref())
    .bind(latency_ms)
    .bind(status_after)
    .bind(&health)
    .bind(cred_ct)
    .bind(cred_nonce)
    .bind(new_public_config)
    .execute(&mut *conn)
    .await?;
    if !ok {
        invalidate_connection_flows(conn, id, "connection_test_failed_retest_required").await?;
    }
    get_connection_tx(conn, id).await
}

pub async fn delete_connection(pool: &PgPool, id: Uuid) -> Result<bool> {
    let res = sqlx::query("DELETE FROM delivery.connector_connections WHERE connection_id=$1")
        .bind(id)
        .execute(pool)
        .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn delete_connection_tx(conn: &mut sqlx::PgConnection, id: Uuid) -> Result<bool> {
    let res = sqlx::query("DELETE FROM delivery.connector_connections WHERE connection_id=$1")
        .bind(id)
        .execute(&mut *conn)
        .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn mark_connection_auth_failed(
    conn: &mut sqlx::PgConnection,
    connection_id: Uuid,
    detail: &str,
) -> Result<i64> {
    let detail = trunc(detail, 500);
    sqlx::query(
        "UPDATE delivery.connector_connections SET status='needs_attention', \
         health_detail=$2, last_test_status='failed', last_test_error=$2, \
         updated_at=clock_timestamp() WHERE connection_id=$1",
    )
    .bind(connection_id)
    .bind(&detail)
    .execute(&mut *conn)
    .await?;
    let res = sqlx::query(
        "UPDATE delivery.connector_flows SET status='paused', tested_config_sha256=NULL, \
         last_error=$2, updated_at=clock_timestamp() \
         WHERE connection_id=$1 AND status='active'",
    )
    .bind(connection_id)
    .bind(&detail)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "UPDATE delivery.connector_flows SET tested_config_sha256=NULL, \
         updated_at=clock_timestamp() WHERE connection_id=$1 AND tested_config_sha256 IS NOT NULL",
    )
    .bind(connection_id)
    .execute(&mut *conn)
    .await?;
    Ok(i64::try_from(res.rows_affected()).unwrap_or(i64::MAX))
}

// ---------------------------------------------------------------------------
// Flows
// ---------------------------------------------------------------------------

pub async fn insert_flow(conn: &mut sqlx::PgConnection, input: &NewFlow) -> Result<FlowRecord> {
    let row = sqlx::query(&format!(
        "INSERT INTO delivery.connector_flows (connection_id,name,kind,segment_id,target) \
         VALUES ($1,$2,$3,$4,$5) RETURNING {FLOW_COLS}"
    ))
    .bind(input.connection_id)
    .bind(&input.name)
    .bind(&input.kind)
    .bind(input.segment_id)
    .bind(&input.target)
    .fetch_one(&mut *conn)
    .await?;
    Ok(flow_from(&row))
}

pub async fn get_flow(pool: &PgPool, id: Uuid) -> Result<Option<FlowRecord>> {
    let row = sqlx::query(&format!(
        "SELECT {FLOW_COLS} FROM delivery.connector_flows WHERE flow_id=$1"
    ))
    .bind(id)
    .fetch_optional(pool)
    .await?;
    Ok(row.as_ref().map(flow_from))
}

pub async fn get_flow_tx(conn: &mut sqlx::PgConnection, id: Uuid) -> Result<Option<FlowRecord>> {
    let row = sqlx::query(&format!(
        "SELECT {FLOW_COLS} FROM delivery.connector_flows WHERE flow_id=$1"
    ))
    .bind(id)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row.as_ref().map(flow_from))
}

pub async fn flow_exists(pool: &PgPool, id: Uuid) -> Result<bool> {
    Ok(
        sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM delivery.connector_flows WHERE flow_id=$1)",
        )
        .bind(id)
        .fetch_one(pool)
        .await?,
    )
}

pub async fn audience_flow_exists(pool: &PgPool, id: Uuid) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM delivery.connector_flows \
         WHERE flow_id=$1 AND kind='audience_sync')",
    )
    .bind(id)
    .fetch_one(pool)
    .await?)
}

pub async fn list_flows(
    pool: &PgPool,
    connection_id: Option<Uuid>,
    segment_id: Option<Uuid>,
) -> Result<Vec<FlowRecord>> {
    let rows = sqlx::query(&format!(
        "SELECT {FLOW_COLS} FROM delivery.connector_flows \
         WHERE ($1::uuid IS NULL OR connection_id=$1) \
         AND ($2::uuid IS NULL OR segment_id=$2) \
         ORDER BY created_at DESC LIMIT 500"
    ))
    .bind(connection_id)
    .bind(segment_id)
    .fetch_all(pool)
    .await?;
    Ok(rows.iter().map(flow_from).collect())
}

pub async fn update_flow(
    conn: &mut sqlx::PgConnection,
    id: Uuid,
    patch: &FlowPatch,
) -> Result<Option<FlowRecord>> {
    let Some(cur) = get_flow_tx(conn, id).await? else {
        return Ok(None);
    };
    let target_changed = patch
        .target
        .as_ref()
        .is_some_and(|target| target != &cur.target);
    let segment_changed = patch.segment_id.is_some() && patch.segment_id != Some(cur.segment_id);
    let material = target_changed || segment_changed;
    let tested: Option<String> = match &patch.tested_config_sha256 {
        Some(v) => v.clone(),
        None => {
            if material {
                None
            } else {
                cur.tested_config_sha256.clone()
            }
        }
    };
    let status: String = if material {
        patch.status.clone().unwrap_or_else(|| "paused".to_string())
    } else {
        patch.status.clone().unwrap_or_else(|| cur.status.clone())
    };
    let name = patch.name.clone().unwrap_or_else(|| cur.name.clone());
    let segment_id = match patch.segment_id {
        Some(v) => v,
        None => cur.segment_id,
    };
    let target = patch.target.clone().unwrap_or_else(|| cur.target.clone());
    let last_error = match &patch.last_error {
        Some(v) => Some(v.clone()),
        None => cur.last_error.clone(),
    };
    let row = sqlx::query(&format!(
        "UPDATE delivery.connector_flows SET name=$2, status=$3, segment_id=$4, \
         target=$5, tested_config_sha256=$6, last_error=$7, updated_at=clock_timestamp() \
         WHERE flow_id=$1 RETURNING {FLOW_COLS}"
    ))
    .bind(id)
    .bind(&name)
    .bind(&status)
    .bind(segment_id)
    .bind(&target)
    .bind(tested.as_deref())
    .bind(last_error.as_deref())
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row.as_ref().map(flow_from))
}

pub async fn record_flow_test(
    conn: &mut sqlx::PgConnection,
    id: Uuid,
    fingerprint: &str,
    ok: bool,
    error: Option<&str>,
) -> Result<()> {
    if ok {
        sqlx::query(
            "UPDATE delivery.connector_flows SET tested_config_sha256=$2, last_error=NULL, \
             updated_at=clock_timestamp() WHERE flow_id=$1",
        )
        .bind(id)
        .bind(fingerprint)
        .execute(&mut *conn)
        .await?;
    } else {
        sqlx::query(
            "UPDATE delivery.connector_flows SET tested_config_sha256=NULL, last_error=$2, \
             updated_at=clock_timestamp() WHERE flow_id=$1",
        )
        .bind(id)
        .bind(error)
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

pub async fn set_flow_last_run(
    conn: &mut sqlx::PgConnection,
    id: Uuid,
    error: Option<&str>,
) -> Result<()> {
    sqlx::query(
        "UPDATE delivery.connector_flows SET last_run_at=clock_timestamp(), last_error=$2, \
         updated_at=clock_timestamp() WHERE flow_id=$1",
    )
    .bind(id)
    .bind(error)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn merge_flow_target(
    conn: &mut sqlx::PgConnection,
    id: Uuid,
    merge: &Value,
) -> Result<Option<FlowRecord>> {
    sqlx::query(
        "UPDATE delivery.connector_flows SET target = target || $2::jsonb, \
         updated_at=clock_timestamp() WHERE flow_id=$1",
    )
    .bind(id)
    .bind(merge)
    .execute(&mut *conn)
    .await?;
    get_flow_tx(conn, id).await
}

/// Merge provider-assigned target fields only while the flow target and the
/// effective connection configuration are still the ones the worker loaded.
/// This prevents a stale async response from overwriting a newer admin edit.
#[allow(clippy::too_many_arguments)]
pub async fn merge_flow_target_guarded(
    conn: &mut sqlx::PgConnection,
    id: Uuid,
    expected_connection_id: Uuid,
    expected_secret_version: i32,
    expected_target: &Value,
    expected_public_config: &Value,
    merge: &Value,
) -> Result<Option<FlowRecord>> {
    let row = sqlx::query(&format!(
        "UPDATE delivery.connector_flows f SET target = f.target || $2::jsonb, \
         updated_at=clock_timestamp() \
         WHERE f.flow_id=$1 AND f.connection_id=$3 \
           AND f.target = $4::jsonb \
           AND EXISTS (SELECT 1 FROM delivery.connector_connections c \
                       WHERE c.connection_id=f.connection_id \
                         AND c.secret_version=$5 AND c.public_config=$6::jsonb) \
         RETURNING {FLOW_COLS}"
    ))
    .bind(id)
    .bind(merge)
    .bind(expected_connection_id)
    .bind(expected_target)
    .bind(expected_secret_version)
    .bind(expected_public_config)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row.as_ref().map(flow_from))
}

pub async fn set_flow_last_success(
    conn: &mut sqlx::PgConnection,
    id: Uuid,
    status: &str,
) -> Result<()> {
    sqlx::query(
        "UPDATE delivery.connector_flows SET last_success_at=clock_timestamp(), \
         last_success_status=$2, updated_at=clock_timestamp() WHERE flow_id=$1",
    )
    .bind(id)
    .bind(status)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn delete_flow(conn: &mut sqlx::PgConnection, id: Uuid) -> Result<bool> {
    let res = sqlx::query("DELETE FROM delivery.connector_flows WHERE flow_id=$1")
        .bind(id)
        .execute(&mut *conn)
        .await?;
    Ok(res.rows_affected() > 0)
}

// ---------------------------------------------------------------------------
// Deliveries
// ---------------------------------------------------------------------------

pub async fn insert_delivery_and_job(
    conn: &mut sqlx::PgConnection,
    input: &NewDelivery,
) -> Result<Option<Uuid>> {
    let dedupe_key = trunc(&input.dedupe_key, 255);
    let max_attempts = input.max_attempts.unwrap_or(6);
    let id: Option<Uuid> = sqlx::query_scalar(
        "WITH ins AS (\
           INSERT INTO delivery.connector_deliveries \
             (flow_id,kind,op,subject_id,dedupe_key,payload,max_attempts,due_at,item_count) \
           VALUES ($1,$2,$3,$4,$5,$6,$7,COALESCE($8,clock_timestamp()),$9) \
           ON CONFLICT (flow_id,dedupe_key) DO NOTHING \
           RETURNING delivery_id,max_attempts,due_at\
         ), job AS (\
           INSERT INTO delivery.jobs (kind,payload,dedupe_key,max_attempts,due_at) \
           SELECT 'connector.deliver', jsonb_build_object('delivery_id',delivery_id::text), \
                  'connector:' || delivery_id::text, max_attempts, due_at FROM ins \
           ON CONFLICT (kind,dedupe_key) WHERE dedupe_key IS NOT NULL DO NOTHING \
           RETURNING job_id\
         ) \
         SELECT delivery_id FROM ins",
    )
    .bind(input.flow_id)
    .bind(&input.kind)
    .bind(&input.op)
    .bind(input.subject_id.as_deref())
    .bind(&dedupe_key)
    .bind(&input.payload)
    .bind(max_attempts)
    .bind(input.due_at)
    .bind(input.item_count)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(id)
}

pub async fn get_delivery(pool: &PgPool, id: Uuid) -> Result<Option<ConnectorDeliveryRecord>> {
    let row = sqlx::query(&format!(
        "SELECT {DELIVERY_SELECT_COLS} {DELIVERY_JOIN} WHERE d.delivery_id=$1"
    ))
    .bind(id)
    .fetch_optional(pool)
    .await?;
    Ok(row.as_ref().map(delivery_from))
}

pub async fn get_delivery_tx(
    conn: &mut sqlx::PgConnection,
    id: Uuid,
) -> Result<Option<ConnectorDeliveryRecord>> {
    let row = sqlx::query(&format!(
        "SELECT {DELIVERY_SELECT_COLS} {DELIVERY_JOIN} WHERE d.delivery_id=$1"
    ))
    .bind(id)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row.as_ref().map(delivery_from))
}

pub async fn claim_delivery(
    conn: &mut sqlx::PgConnection,
    id: Uuid,
    lease_id: Uuid,
    lease_until: DateTime<Utc>,
) -> Result<Option<ConnectorDeliveryRecord>> {
    let claimed: Option<Uuid> = sqlx::query_scalar(
        "UPDATE delivery.connector_deliveries SET status='processing', attempts=attempts+1, \
         lease_id=$2, lease_until=$3, updated_at=clock_timestamp() \
         WHERE delivery_id=$1 AND status IN ('pending','failed') \
         AND due_at <= clock_timestamp() RETURNING delivery_id",
    )
    .bind(id)
    .bind(lease_id)
    .bind(lease_until)
    .fetch_optional(&mut *conn)
    .await?;
    match claimed {
        Some(_) => get_delivery_tx(conn, id).await,
        None => Ok(None),
    }
}

pub async fn reschedule_delivery(
    conn: &mut sqlx::PgConnection,
    id: Uuid,
    due_at: DateTime<Utc>,
    status_code: Option<i32>,
    error: &str,
    response_preview: &Value,
) -> Result<()> {
    sqlx::query(
        "UPDATE delivery.connector_deliveries SET status='pending', due_at=$2, \
         lease_id=NULL, lease_until=NULL, last_status_code=$3, last_error=$4, \
         response_preview=$5, updated_at=clock_timestamp() WHERE delivery_id=$1",
    )
    .bind(id)
    .bind(due_at)
    .bind(status_code)
    .bind(trunc(error, 1000))
    .bind(response_preview)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn reschedule_delivery_fenced(
    conn: &mut sqlx::PgConnection,
    id: Uuid,
    lease_id: Uuid,
    due_at: DateTime<Utc>,
    status_code: Option<i32>,
    error: &str,
    response_preview: &Value,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE delivery.connector_deliveries SET status='pending', due_at=$3, \
         lease_id=NULL, lease_until=NULL, last_status_code=$4, last_error=$5, \
         response_preview=$6, updated_at=clock_timestamp() \
         WHERE delivery_id=$1 AND lease_id=$2 AND status='processing'",
    )
    .bind(id)
    .bind(lease_id)
    .bind(due_at)
    .bind(status_code)
    .bind(trunc(error, 1000))
    .bind(response_preview)
    .execute(&mut *conn)
    .await?;
    let updated = res.rows_affected() == 1;
    if updated {
        maybe_refresh_snapshot_parent_tx(conn, id).await?;
    }
    Ok(updated)
}

pub async fn finish_delivery(
    conn: &mut sqlx::PgConnection,
    id: Uuid,
    f: &DeliveryFinish,
) -> Result<()> {
    sqlx::query(
        "UPDATE delivery.connector_deliveries SET status=$2, last_status_code=$3, \
         last_error=$4, provider_ref=$5, item_count=$6, success_count=$7, \
         failed_count=$8, failure_summary=$9, request_preview=$10, response_preview=$11, \
         lease_id=NULL, lease_until=NULL, \
         delivered_at=CASE WHEN $2 IN ('delivered','partial') THEN clock_timestamp() \
            ELSE delivered_at END, \
         updated_at=clock_timestamp() WHERE delivery_id=$1",
    )
    .bind(id)
    .bind(&f.status)
    .bind(f.last_status_code)
    .bind(f.last_error.as_deref().map(|e| trunc(e, 2000)))
    .bind(f.provider_ref.as_deref())
    .bind(f.item_count)
    .bind(f.success_count)
    .bind(f.failed_count)
    .bind(&f.failure_summary)
    .bind(&f.request_preview)
    .bind(&f.response_preview)
    .execute(&mut *conn)
    .await?;
    maybe_refresh_snapshot_parent_tx(conn, id).await?;
    Ok(())
}

pub async fn finish_delivery_fenced(
    conn: &mut sqlx::PgConnection,
    id: Uuid,
    lease_id: Uuid,
    f: &DeliveryFinish,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE delivery.connector_deliveries SET status=$3, last_status_code=$4, \
         last_error=$5, provider_ref=$6, item_count=$7, success_count=$8, \
         failed_count=$9, failure_summary=$10, request_preview=$11, response_preview=$12, \
         lease_id=NULL, lease_until=NULL, \
         delivered_at=CASE WHEN $3 IN ('delivered','partial') THEN clock_timestamp() \
            ELSE delivered_at END, \
         updated_at=clock_timestamp() \
         WHERE delivery_id=$1 AND lease_id=$2 AND status='processing'",
    )
    .bind(id)
    .bind(lease_id)
    .bind(&f.status)
    .bind(f.last_status_code)
    .bind(f.last_error.as_deref().map(|e| trunc(e, 2000)))
    .bind(f.provider_ref.as_deref())
    .bind(f.item_count)
    .bind(f.success_count)
    .bind(f.failed_count)
    .bind(&f.failure_summary)
    .bind(&f.request_preview)
    .bind(&f.response_preview)
    .execute(&mut *conn)
    .await?;
    let updated = res.rows_affected() == 1;
    if updated {
        maybe_refresh_snapshot_parent_tx(conn, id).await?;
    }
    Ok(updated)
}

pub async fn cancel_delivery(conn: &mut sqlx::PgConnection, id: Uuid, reason: &str) -> Result<()> {
    sqlx::query(
        "UPDATE delivery.connector_deliveries SET status='cancelled', last_error=$2, \
         lease_id=NULL, lease_until=NULL, updated_at=clock_timestamp() WHERE delivery_id=$1",
    )
    .bind(id)
    .bind(trunc(reason, 500))
    .execute(&mut *conn)
    .await?;
    maybe_refresh_snapshot_parent_tx(conn, id).await?;
    Ok(())
}

pub async fn cancel_delivery_fenced(
    conn: &mut sqlx::PgConnection,
    id: Uuid,
    lease_id: Uuid,
    reason: &str,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE delivery.connector_deliveries SET status='cancelled', last_error=$3, \
         lease_id=NULL, lease_until=NULL, updated_at=clock_timestamp() \
         WHERE delivery_id=$1 AND lease_id=$2 AND status='processing'",
    )
    .bind(id)
    .bind(lease_id)
    .bind(trunc(reason, 500))
    .execute(&mut *conn)
    .await?;
    let updated = res.rows_affected() == 1;
    if updated {
        maybe_refresh_snapshot_parent_tx(conn, id).await?;
    }
    Ok(updated)
}

async fn maybe_refresh_snapshot_parent_tx(
    conn: &mut sqlx::PgConnection,
    delivery_id: Uuid,
) -> Result<()> {
    let parent: Option<Option<String>> = sqlx::query_scalar(
        "SELECT NULLIF(payload->>'snapshot_parent','') FROM delivery.connector_deliveries \
         WHERE delivery_id=$1",
    )
    .bind(delivery_id)
    .fetch_optional(&mut *conn)
    .await?;
    if let Some(Some(raw)) = parent {
        if let Ok(parent_id) = Uuid::parse_str(&raw) {
            refresh_snapshot_parent_tx(conn, parent_id).await?;
        }
    }
    Ok(())
}

/// Aggregate linked snapshot child outcomes into the parent delivery. A
/// parent never reaches `delivered` until every child is terminal. Counts
/// and failure reasons are derived from children so restart/retry progress is
/// preserved without extra snapshot state.
pub async fn refresh_snapshot_parent_tx(
    conn: &mut sqlx::PgConnection,
    parent_id: Uuid,
) -> Result<()> {
    let parent = sqlx::query(
        "SELECT flow_id, status, payload FROM delivery.connector_deliveries \
         WHERE delivery_id=$1 FOR UPDATE",
    )
    .bind(parent_id)
    .fetch_optional(&mut *conn)
    .await?;
    let Some(parent) = parent else {
        return Ok(());
    };
    let parent_status: String = parent.try_get("status").unwrap_or_default();
    if parent_status != "processing" {
        return Ok(());
    }
    let parent_payload: Value = parent.try_get("payload").unwrap_or_else(|_| json!({}));
    if !parent_payload.get("snapshot_children").is_some() {
        return Ok(());
    }
    let flow_id: Uuid = parent.try_get("flow_id").unwrap_or_else(|_| Uuid::nil());
    let kids = sqlx::query(
        "SELECT status, item_count, success_count, failed_count, failure_summary, delivered_at \
         FROM delivery.connector_deliveries \
         WHERE flow_id=$1 AND payload->>'snapshot_parent'=$2 ORDER BY created_at, delivery_id",
    )
    .bind(flow_id)
    .bind(parent_id.to_string())
    .fetch_all(&mut *conn)
    .await?;

    let mut active = false;
    let mut all_delivered = true;
    let mut any_dead = false;
    let mut success_total: i64 = 0;
    let mut failed_total: i64 = 0;
    let mut item_total: i64 = 0;
    let mut failure_buckets: std::collections::BTreeMap<(String, bool), i64> =
        std::collections::BTreeMap::new();
    for kid in &kids {
        let status: String = kid.try_get("status").unwrap_or_default();
        let item_count: i32 = kid.try_get("item_count").unwrap_or(0);
        let success_count: i32 = kid.try_get("success_count").unwrap_or(0);
        let failed_count: i32 = kid.try_get("failed_count").unwrap_or(0);
        let effective_failed = if status == "delivered" || status == "partial" {
            failed_count.max(0)
        } else {
            failed_count.max(item_count.saturating_sub(success_count).max(0))
        };
        item_total += i64::from(item_count.max(0));
        success_total += i64::from(success_count.max(0));
        failed_total += i64::from(effective_failed.max(0));
        if matches!(status.as_str(), "pending" | "processing" | "failed") {
            active = true;
        } else if status != "delivered" {
            all_delivered = false;
            if status == "dead" {
                any_dead = true;
            }
        }
        if let Some(arr) = kid
            .try_get::<Value, _>("failure_summary")
            .ok()
            .and_then(|v| v.as_array().cloned())
        {
            for entry in arr {
                let reason = entry
                    .get("reason")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown")
                    .to_string();
                let retriable = entry
                    .get("retriable")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let count = entry.get("count").and_then(Value::as_i64).unwrap_or(0);
                *failure_buckets.entry((reason, retriable)).or_insert(0) += count;
            }
        }
    }
    let kids_count = kids.len();
    let terminal = !active;
    let final_status = if !terminal {
        "processing"
    } else if kids_count == 0 {
        "cancelled"
    } else if all_delivered && failed_total == 0 && success_total > 0 {
        "delivered"
    } else if success_total > 0 {
        "partial"
    } else if any_dead {
        "dead"
    } else {
        "cancelled"
    };
    let failure_summary = Value::Array(
        failure_buckets
            .iter()
            .map(|((reason, retriable), count)| {
                json!({"reason": reason, "count": count, "retriable": retriable})
            })
            .collect(),
    );
    let last_error: Option<String> = if !terminal || final_status == "delivered" {
        None
    } else {
        let top = failure_buckets
            .keys()
            .next()
            .map(|(reason, _)| reason.clone())
            .unwrap_or_else(|| match final_status {
                "partial" => "snapshot_partial".to_string(),
                "dead" => "snapshot_dead".to_string(),
                "cancelled" => "snapshot_cancelled".to_string(),
                _ => "snapshot_incomplete".to_string(),
            });
        Some(top)
    };
    let item_i32 = i32::try_from(item_total).unwrap_or(i32::MAX);
    let success_i32 = i32::try_from(success_total).unwrap_or(i32::MAX);
    let failed_i32 = i32::try_from(failed_total).unwrap_or(i32::MAX);
    let res = sqlx::query(
        "UPDATE delivery.connector_deliveries SET status=$2, item_count=$3, \
         success_count=$4, failed_count=$5, failure_summary=$6, last_error=$7, \
         delivered_at=CASE WHEN $2 IN ('delivered','partial') \
            THEN COALESCE(delivered_at, clock_timestamp()) ELSE delivered_at END, \
         updated_at=clock_timestamp() \
         WHERE delivery_id=$1 AND status='processing' AND lease_id IS NULL",
    )
    .bind(parent_id)
    .bind(final_status)
    .bind(item_i32)
    .bind(success_i32)
    .bind(failed_i32)
    .bind(&failure_summary)
    .bind(last_error.as_deref())
    .execute(&mut *conn)
    .await?;
    if res.rows_affected() == 1 && terminal {
        set_flow_last_run(conn, flow_id, last_error.as_deref()).await?;
        if matches!(final_status, "delivered" | "partial") {
            set_flow_last_success(conn, flow_id, final_status).await?;
        }
    }
    Ok(())
}

/// Lease-fence a snapshot parent's expansion phase without marking it
/// successful. Children are linked through payload.snapshot_parent and the
/// parent stays `processing` until refresh_snapshot_parent_tx sees terminal
/// child outcomes.
pub async fn begin_snapshot_parent_tx(
    conn: &mut sqlx::PgConnection,
    parent_id: Uuid,
    lease_id: Uuid,
    captured_total: i32,
    response_preview: &Value,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE delivery.connector_deliveries SET status='processing', \
         lease_id=NULL, lease_until=NULL, item_count=$3, success_count=0, failed_count=0, \
         failure_summary='[]'::jsonb, last_error=NULL, \
         payload = payload || '{\"snapshot_children\":true}'::jsonb, \
         response_preview = response_preview || $4::jsonb, \
         updated_at=clock_timestamp() \
         WHERE delivery_id=$1 AND lease_id=$2 AND status='processing'",
    )
    .bind(parent_id)
    .bind(lease_id)
    .bind(captured_total)
    .bind(response_preview)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() == 1)
}

pub async fn recover_stale_deliveries(pool: &PgPool) -> Result<u64> {
    recover_connector_work(pool).await
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectorRecoveryOutcome {
    Completed,
    Requeued,
    Dead,
}

/// Recover one expired connector job + delivery inside the caller's tx.
/// A delivery whose provider attempt may already have started is never
/// resubmitted: it becomes terminal `dead` with `ambiguous_provider_outcome`
/// instead. Snapshot expansion has no provider side effect and may be
/// requeued safely.
pub(crate) async fn recover_connector_row_tx(
    conn: &mut sqlx::PgConnection,
    row: &sqlx::postgres::PgRow,
) -> Result<ConnectorRecoveryOutcome> {
    let job_id: Uuid = row.try_get("job_id").unwrap_or_else(|_| Uuid::nil());
    let job_max: i32 = row.try_get("job_max_attempts").unwrap_or(6);
    let delivery_id: Option<Uuid> = row.try_get("delivery_id").ok().flatten();
    let Some(delivery_id) = delivery_id else {
        sqlx::query(
            "UPDATE delivery.jobs SET status='dead', lease_id=NULL, lease_until=NULL, \
             dead_lettered_at=clock_timestamp(), last_error='delivery_missing', \
             updated_at=clock_timestamp() WHERE job_id=$1 AND status='processing'",
        )
        .bind(job_id)
        .execute(&mut *conn)
        .await?;
        return Ok(ConnectorRecoveryOutcome::Dead);
    };
    let kind: String = row.try_get("kind").unwrap_or_default();
    let status: String = row.try_get("delivery_status").unwrap_or_default();
    let attempts: i32 = row.try_get("attempts").unwrap_or(0);
    let max_attempts: i32 = row.try_get("delivery_max_attempts").unwrap_or(6);
    let item_count: i32 = row.try_get("item_count").unwrap_or(0);
    let prior_failure_summary: Value = row
        .try_get("prior_failure_summary")
        .unwrap_or_else(|_| json!([]));
    match status.as_str() {
        "processing" => {
            let has_children = if kind == "audience_snapshot" {
                let count: i64 = sqlx::query_scalar(
                    "SELECT count(*) FROM delivery.connector_deliveries \
                     WHERE payload->>'snapshot_parent'=$1",
                )
                .bind(delivery_id.to_string())
                .fetch_one(&mut *conn)
                .await?;
                if count > 0 {
                    refresh_snapshot_parent_tx(conn, delivery_id).await?;
                    sqlx::query(
                        "UPDATE delivery.jobs SET status='completed', lease_id=NULL, \
                         lease_until=NULL, completed_at=clock_timestamp(), \
                         result='{\"status\":\"recovered_parent\"}'::jsonb, \
                         updated_at=clock_timestamp() WHERE job_id=$1 AND status='processing'",
                    )
                    .bind(job_id)
                    .execute(&mut *conn)
                    .await?;
                    return Ok(ConnectorRecoveryOutcome::Completed);
                }
                false
            } else {
                false
            };
            if kind == "audience_snapshot"
                && !has_children
                && attempts < max_attempts
                && attempts < job_max
            {
                sqlx::query(
                    "UPDATE delivery.connector_deliveries SET status='pending', \
                     lease_id=NULL, lease_until=NULL, due_at=clock_timestamp(), \
                     last_error='worker_lease_expired_requeued', \
                     response_preview='{}'::jsonb, updated_at=clock_timestamp() \
                     WHERE delivery_id=$1 AND status='processing'",
                )
                .bind(delivery_id)
                .execute(&mut *conn)
                .await?;
                sqlx::query(
                    "UPDATE delivery.jobs SET status='pending', lease_id=NULL, \
                     lease_until=NULL, due_at=clock_timestamp(), \
                     last_error='worker_lease_expired_requeued', \
                     updated_at=clock_timestamp() WHERE job_id=$1 AND status='processing'",
                )
                .bind(job_id)
                .execute(&mut *conn)
                .await?;
                return Ok(ConnectorRecoveryOutcome::Requeued);
            }
            // Provider side effect may already have happened: never
            // resubmit automatically. Record a safe terminal state.
            let n = item_count.max(1);
            let mut summary = prior_failure_summary
                .as_array()
                .cloned()
                .unwrap_or_default();
            summary.push(json!({
                "reason": "ambiguous_provider_outcome",
                "count": n,
                "retriable": false
            }));
            sqlx::query(
                "UPDATE delivery.connector_deliveries SET status='dead', \
                 last_error='ambiguous_provider_outcome', \
                 failure_summary=$2::jsonb, success_count=0, \
                 failed_count=GREATEST(item_count, 1), \
                 lease_id=NULL, lease_until=NULL, updated_at=clock_timestamp() \
                 WHERE delivery_id=$1 AND status='processing'",
            )
            .bind(delivery_id)
            .bind(Value::Array(summary))
            .execute(&mut *conn)
            .await?;
            sqlx::query(
                "UPDATE delivery.jobs SET status='dead', lease_id=NULL, lease_until=NULL, \
                 dead_lettered_at=clock_timestamp(), \
                 last_error='ambiguous_provider_outcome', \
                 updated_at=clock_timestamp() WHERE job_id=$1 AND status='processing'",
            )
            .bind(job_id)
            .execute(&mut *conn)
            .await?;
            if let Some(flow_id) = sqlx::query_scalar::<_, Uuid>(
                "SELECT flow_id FROM delivery.connector_deliveries WHERE delivery_id=$1",
            )
            .bind(delivery_id)
            .fetch_optional(&mut *conn)
            .await?
            {
                set_flow_last_run(conn, flow_id, Some("ambiguous_provider_outcome")).await?;
            }
            maybe_refresh_snapshot_parent_tx(conn, delivery_id).await?;
            Ok(ConnectorRecoveryOutcome::Dead)
        }
        "pending" | "failed" => {
            if attempts >= max_attempts || job_max <= 0 {
                let n = item_count.max(1);
                let summary = json!([{
                    "reason": "worker_lease_expired",
                    "count": n,
                    "retriable": false
                }]);
                sqlx::query(
                    "UPDATE delivery.connector_deliveries SET status='dead', \
                     last_error='worker_lease_expired', failure_summary=$2::jsonb, \
                     failed_count=GREATEST(item_count, 1), lease_id=NULL, lease_until=NULL, \
                     updated_at=clock_timestamp() WHERE delivery_id=$1 \
                     AND status IN ('pending','failed')",
                )
                .bind(delivery_id)
                .bind(summary)
                .execute(&mut *conn)
                .await?;
                sqlx::query(
                    "UPDATE delivery.jobs SET status='dead', lease_id=NULL, \
                     lease_until=NULL, dead_lettered_at=clock_timestamp(), \
                     last_error='worker_lease_expired', updated_at=clock_timestamp() \
                     WHERE job_id=$1 AND status='processing'",
                )
                .bind(job_id)
                .execute(&mut *conn)
                .await?;
                Ok(ConnectorRecoveryOutcome::Dead)
            } else {
                sqlx::query(
                    "UPDATE delivery.connector_deliveries SET due_at=clock_timestamp(), \
                     updated_at=clock_timestamp() \
                     WHERE delivery_id=$1 AND status IN ('pending','failed')",
                )
                .bind(delivery_id)
                .execute(&mut *conn)
                .await?;
                sqlx::query(
                    "UPDATE delivery.jobs SET status='pending', lease_id=NULL, \
                     lease_until=NULL, due_at=clock_timestamp(), \
                     last_error='worker_lease_expired_requeued', \
                     updated_at=clock_timestamp() WHERE job_id=$1 AND status='processing'",
                )
                .bind(job_id)
                .execute(&mut *conn)
                .await?;
                Ok(ConnectorRecoveryOutcome::Requeued)
            }
        }
        _ => {
            sqlx::query(
                "UPDATE delivery.jobs SET status='completed', lease_id=NULL, \
                 lease_until=NULL, completed_at=clock_timestamp(), \
                 result='{\"status\":\"stale_job_closed\"}'::jsonb, \
                 updated_at=clock_timestamp() WHERE job_id=$1 AND status='processing'",
            )
            .bind(job_id)
            .execute(&mut *conn)
            .await?;
            Ok(ConnectorRecoveryOutcome::Completed)
        }
    }
}

/// Recover expired connector job + delivery as one logical unit. A delivery
/// whose provider attempt may already have started is never resubmitted:
/// it becomes terminal `dead` with `ambiguous_provider_outcome` instead.
/// Snapshot expansion has no provider side effect and may be requeued safely.
pub async fn recover_connector_work(pool: &PgPool) -> Result<u64> {
    let mut tx = pool.begin().await?;
    let rows = sqlx::query(
        "SELECT j.job_id, j.max_attempts AS job_max_attempts, j.payload AS job_payload, \
                d.delivery_id, d.kind, d.status AS delivery_status, d.attempts, \
                d.max_attempts AS delivery_max_attempts, d.item_count, d.subject_id, \
                d.payload AS delivery_payload, d.failure_summary AS prior_failure_summary \
         FROM delivery.jobs j \
         LEFT JOIN delivery.connector_deliveries d \
           ON d.delivery_id::text = j.payload->>'delivery_id' \
         WHERE j.kind='connector.deliver' AND j.status='processing' \
           AND j.lease_until < clock_timestamp() \
           AND NOT EXISTS ( \
             SELECT 1 FROM ops.tasks t \
             WHERE t.kind='connector.job' AND t.dedupe_key='job:' || j.job_id::text) \
         ORDER BY j.job_id LIMIT 100 FOR UPDATE OF j SKIP LOCKED",
    )
    .fetch_all(&mut *tx)
    .await?;
    let mut recovered = 0u64;
    for row in &rows {
        let _ = recover_connector_row_tx(&mut tx, row).await?;
        recovered += 1;
    }
    tx.commit().await?;
    Ok(recovered)
}

pub async fn list_deliveries(
    pool: &PgPool,
    filter: &DeliveryFilter,
) -> Result<Vec<ConnectorDeliveryRecord>> {
    let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(format!(
        "SELECT {DELIVERY_SELECT_COLS} {DELIVERY_JOIN} WHERE 1=1 "
    ));
    if let Some(v) = filter.flow_id {
        qb.push(" AND d.flow_id = ");
        qb.push_bind(v);
    }
    if let Some(v) = filter.connection_id {
        qb.push(" AND c.connection_id = ");
        qb.push_bind(v);
    }
    if let Some(v) = &filter.provider {
        qb.push(" AND c.provider = ");
        qb.push_bind(v.clone());
    }
    if let Some(v) = &filter.status {
        qb.push(" AND d.status = ");
        qb.push_bind(v.clone());
    }
    if let (Some(ts), Some(cid)) = (filter.cursor_created_at, filter.cursor_delivery_id) {
        qb.push(" AND (d.created_at, d.delivery_id) < (");
        qb.push_bind(ts);
        qb.push(", ");
        qb.push_bind(cid);
        qb.push(") ");
    }
    qb.push(" ORDER BY d.created_at DESC, d.delivery_id DESC LIMIT ");
    qb.push_bind(filter.limit.clamp(1, 200));
    let rows = qb.build().fetch_all(pool).await?;
    Ok(rows.iter().map(delivery_from).collect())
}

pub async fn delivery_stats(pool: &PgPool) -> Result<DeliveryStats> {
    let row: (i64, i64, i64, i64, i64) = sqlx::query_as(
        "SELECT \
           count(*) FILTER (WHERE status='delivered' AND delivered_at > clock_timestamp() - interval '24 hours'), \
           count(*) FILTER (WHERE status IN ('failed','partial','dead') AND updated_at > clock_timestamp() - interval '24 hours'), \
           count(*) FILTER (WHERE status IN ('pending','processing')), \
           count(*) FILTER (WHERE status='failed'), \
           count(*) FILTER (WHERE status='dead') \
         FROM delivery.connector_deliveries \
         WHERE kind <> 'audience_snapshot'",
    )
    .fetch_one(pool)
    .await?;
    Ok(DeliveryStats {
        delivered_24h: row.0,
        failed_24h: row.1,
        queued: row.2,
        retrying: row.3,
        needs_action: row.4,
    })
}

pub const ERASURE_REMOVAL_MARKER_KEY: &str = "__oe_erasure_removal";
pub const AMBIGUOUS_FAILURE_REASON: &str = "ambiguous_provider_outcome";

pub fn payload_has_erasure_marker(payload: &Value) -> bool {
    payload
        .get(ERASURE_REMOVAL_MARKER_KEY)
        .and_then(Value::as_object)
        .is_some()
}

pub fn failure_summary_has_reason(summary: &Value, reason: &str) -> bool {
    summary.as_array().is_some_and(|items| {
        items
            .iter()
            .any(|item| item.get("reason").and_then(Value::as_str) == Some(reason))
    })
}

/// Why a delivery may not be replayed. Replay is intentionally narrow: only
/// terminal failures with zero accepted items and known-safe outcome; never a
/// partial batch, snapshot parent, erasure obligation or ambiguous timeout.
pub fn replay_block_reason(d: &ConnectorDeliveryRecord) -> Option<&'static str> {
    if payload_has_erasure_marker(&d.payload) {
        return Some("erasure_removal_not_replayable");
    }
    if d.kind == "audience_snapshot" {
        return Some("snapshot_replay_not_allowed");
    }
    if d.success_count > 0 {
        return Some("delivery_has_accepted_items");
    }
    if !matches!(d.status.as_str(), "failed" | "dead" | "cancelled") {
        return Some("delivery_not_replayable");
    }
    if d.last_error.as_deref() == Some(AMBIGUOUS_FAILURE_REASON)
        || failure_summary_has_reason(&d.failure_summary, AMBIGUOUS_FAILURE_REASON)
    {
        return Some("ambiguous_outcome_not_replayable");
    }
    None
}

pub async fn delivery_has_active_job(
    conn: &mut sqlx::PgConnection,
    delivery_id: Uuid,
) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM delivery.jobs \
         WHERE kind='connector.deliver' AND status IN ('pending','processing','failed') \
           AND payload->>'delivery_id'=$1)",
    )
    .bind(delivery_id.to_string())
    .fetch_one(&mut *conn)
    .await?)
}

pub async fn replay_delivery(conn: &mut sqlx::PgConnection, id: Uuid) -> Result<Option<Uuid>> {
    let Some(src) = get_delivery_tx(conn, id).await? else {
        return Ok(None);
    };
    if replay_block_reason(&src).is_some() || delivery_has_active_job(conn, id).await? {
        return Ok(None);
    }
    let input = NewDelivery {
        flow_id: src.flow_id,
        kind: src.kind.clone(),
        op: src.op.clone(),
        subject_id: src.subject_id.clone(),
        dedupe_key: format!("replay:{}:{}", id.simple(), Uuid::now_v7().simple()),
        payload: src.payload.clone(),
        max_attempts: Some(src.max_attempts),
        due_at: None,
        item_count: src.item_count,
    };
    insert_delivery_and_job(conn, &input).await
}

const REPLAY_SAFE_FILTER: &str = "d.success_count = 0 \
    AND d.kind <> 'audience_snapshot' \
    AND NOT (d.payload ? '__oe_erasure_removal') \
    AND COALESCE(d.last_error,'') <> 'ambiguous_provider_outcome' \
    AND d.failure_summary::text NOT LIKE '%ambiguous_provider_outcome%' \
    AND NOT EXISTS (SELECT 1 FROM delivery.jobs j \
                    WHERE j.kind='connector.deliver' \
                      AND j.status IN ('pending','processing','failed') \
                      AND j.payload->>'delivery_id' = d.delivery_id::text)";

pub async fn replay_retriable(
    pool: &PgPool,
    flow_id: Option<Uuid>,
    limit: i64,
) -> Result<Vec<Uuid>> {
    let limit = limit.clamp(1, 500);
    let mut tx = pool.begin().await?;
    let ids: Vec<Uuid> = match flow_id {
        Some(fid) => {
            sqlx::query_scalar(&format!(
                "SELECT d.delivery_id FROM delivery.connector_deliveries d \
                 JOIN delivery.connector_flows f ON f.flow_id = d.flow_id \
                 JOIN delivery.connector_connections c ON c.connection_id = f.connection_id \
                 WHERE d.flow_id=$1 AND f.status='active' AND c.status='connected' \
                 AND {REPLAY_SAFE_FILTER} \
                 AND (d.status='dead' OR d.status='cancelled' OR (d.status='failed' \
                   AND (d.last_status_code IS NULL OR d.last_status_code IN (408,425,429) \
                        OR d.last_status_code >= 500 \
                        OR d.failure_summary::text LIKE '%\"retriable\":true%'))) \
                 ORDER BY d.updated_at ASC LIMIT $2 FOR UPDATE OF d SKIP LOCKED"
            ))
            .bind(fid)
            .bind(limit)
            .fetch_all(&mut *tx)
            .await?
        }
        None => {
            sqlx::query_scalar(&format!(
                "SELECT d.delivery_id FROM delivery.connector_deliveries d \
                 JOIN delivery.connector_flows f ON f.flow_id = d.flow_id \
                 JOIN delivery.connector_connections c ON c.connection_id = f.connection_id \
                 WHERE f.status='active' AND c.status='connected' \
                 AND {REPLAY_SAFE_FILTER} \
                 AND (d.status='dead' OR d.status='cancelled' OR (d.status='failed' \
                   AND (d.last_status_code IS NULL OR d.last_status_code IN (408,425,429) \
                        OR d.last_status_code >= 500 \
                        OR d.failure_summary::text LIKE '%\"retriable\":true%'))) \
                 ORDER BY d.updated_at ASC LIMIT $1 FOR UPDATE OF d SKIP LOCKED"
            ))
            .bind(limit)
            .fetch_all(&mut *tx)
            .await?
        }
    };
    let mut out = Vec::new();
    for id in ids {
        if let Some(new_id) = replay_delivery(&mut tx, id).await? {
            out.push(new_id);
        }
    }
    tx.commit().await?;
    Ok(out)
}

pub async fn page_segment_members(
    pool: &PgPool,
    segment_id: Uuid,
    after_user_id: Option<&str>,
    limit: i64,
) -> Result<Vec<String>> {
    Ok(sqlx::query_scalar(
        "SELECT user_id FROM segments.segment_membership \
         WHERE segment_id=$1 AND ($2::text IS NULL OR user_id > $2) \
         ORDER BY user_id LIMIT $3",
    )
    .bind(segment_id)
    .bind(after_user_id)
    .bind(limit.clamp(1, 50_000))
    .fetch_all(pool)
    .await?)
}

pub async fn segment_member_count(pool: &PgPool, segment_id: Uuid) -> Result<i64> {
    Ok(
        sqlx::query_scalar("SELECT count(*) FROM segments.segment_membership WHERE segment_id=$1")
            .bind(segment_id)
            .fetch_one(pool)
            .await?,
    )
}

pub async fn segment_exists(pool: &PgPool, id: Uuid) -> Result<bool> {
    Ok(
        sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM segments.segment_defs WHERE segment_id=$1)",
        )
        .bind(id)
        .fetch_one(pool)
        .await?,
    )
}

#[derive(Debug, Clone)]
pub enum SegmentSyncReadiness {
    Ready {
        rule_version: i32,
        kind: String,
        member_count: i64,
    },
    NotReady {
        membership_status: String,
        reason: String,
    },
    NotFound,
}

#[derive(Debug, Clone)]
pub struct CapturedSegment {
    pub rule_version: i32,
    pub kind: String,
    pub user_ids: Vec<String>,
}

#[derive(Debug, Clone)]
pub enum SegmentCapture {
    Captured(CapturedSegment),
    NotReady {
        membership_status: String,
        reason: String,
    },
    NotFound,
}

async fn row_readiness(
    conn: &mut sqlx::PgConnection,
    row: &sqlx::postgres::PgRow,
) -> Result<SegmentSyncReadiness> {
    let segment_id: Uuid = row.try_get("segment_id").unwrap_or_else(|_| Uuid::nil());
    let kind: String = row.try_get("kind").unwrap_or_default();
    let status: String = row.try_get("status").unwrap_or_default();
    let rule_version: i32 = row.try_get("rule_version").unwrap_or(1);
    let membership_status: String = row.try_get("membership_status").unwrap_or_default();
    if status != "active" {
        return Ok(SegmentSyncReadiness::NotReady {
            membership_status,
            reason: "segment_not_active".to_string(),
        });
    }
    let live_reconcile: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM delivery.jobs \
         WHERE kind='segment.reconcile' AND status IN ('pending','processing','failed') \
           AND payload->>'segment_id'=$1::uuid::text \
           AND COALESCE((payload->>'rule_version')::int, $2)=$2) \
         OR EXISTS(SELECT 1 FROM segments.segment_runs \
         WHERE segment_id=$1::uuid AND run_type='reconcile' AND status='running' AND rule_version=$2)",
    )
    .bind(segment_id)
    .bind(rule_version)
    .fetch_one(&mut *conn)
    .await?;
    let live_snapshot: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM delivery.jobs \
         WHERE kind='segment.snapshot' AND status IN ('pending','processing','failed') \
           AND payload->>'segment_id'=$1::uuid::text)",
    )
    .bind(segment_id)
    .fetch_one(&mut *conn)
    .await?;
    let ready = match kind.as_str() {
        "dynamic" => membership_status == "ready" && !live_reconcile,
        _ => membership_status == "ready" && !live_snapshot,
    };
    if !ready {
        return Ok(SegmentSyncReadiness::NotReady {
            membership_status,
            reason: if live_reconcile || live_snapshot {
                "segment_capture_in_progress".to_string()
            } else {
                "segment_membership_not_ready".to_string()
            },
        });
    }
    let member_count: i64 = if kind == "dynamic" {
        sqlx::query_scalar(
            "SELECT count(*) FROM segments.segment_membership \
             WHERE segment_id=$1 AND rule_version=$2",
        )
        .bind(segment_id)
        .bind(rule_version)
        .fetch_one(&mut *conn)
        .await?
    } else {
        sqlx::query_scalar("SELECT count(*) FROM segments.segment_membership WHERE segment_id=$1")
            .bind(segment_id)
            .fetch_one(&mut *conn)
            .await?
    };
    Ok(SegmentSyncReadiness::Ready {
        rule_version,
        kind,
        member_count,
    })
}

/// Preflight readiness using the shared `Segment::is_ready()` contract. The
/// actual capture re-checks and locks the definition inside its transaction.
pub async fn segment_sync_readiness(
    pool: &PgPool,
    segment_id: Uuid,
) -> Result<SegmentSyncReadiness> {
    let segment = crate::segments::get_segment(pool, segment_id).await?;
    let Some(seg) = segment else {
        return Ok(SegmentSyncReadiness::NotFound);
    };
    if seg.status != "active" {
        return Ok(SegmentSyncReadiness::NotReady {
            membership_status: seg.membership_status,
            reason: "segment_not_active".to_string(),
        });
    }
    if !seg.is_ready() {
        return Ok(SegmentSyncReadiness::NotReady {
            membership_status: seg.membership_status,
            reason: "segment_membership_not_ready".to_string(),
        });
    }
    Ok(SegmentSyncReadiness::Ready {
        rule_version: seg.rule_version,
        kind: seg.kind,
        member_count: seg.member_count,
    })
}

/// Capture a stable audience cohort inside the caller's transaction. Callers
/// should use REPEATABLE READ and hold the returned read lock on the segment
/// definition row through child creation; this keeps membership, the current
/// rule version and readiness in one PostgreSQL view.
pub async fn capture_segment_members(
    conn: &mut sqlx::PgConnection,
    segment_id: Uuid,
) -> Result<SegmentCapture> {
    let row = sqlx::query(
        "SELECT segment_id, kind, status, rule_version, membership_status \
         FROM segments.segment_defs WHERE segment_id=$1 FOR SHARE",
    )
    .bind(segment_id)
    .fetch_optional(&mut *conn)
    .await?;
    let Some(row) = row else {
        return Ok(SegmentCapture::NotFound);
    };
    match row_readiness(conn, &row).await? {
        SegmentSyncReadiness::Ready {
            rule_version, kind, ..
        } => {
            let user_ids: Vec<String> = if kind == "dynamic" {
                sqlx::query_scalar(
                    "SELECT user_id FROM segments.segment_membership \
                     WHERE segment_id=$1 AND rule_version=$2 ORDER BY user_id",
                )
                .bind(segment_id)
                .bind(rule_version)
                .fetch_all(&mut *conn)
                .await?
            } else {
                sqlx::query_scalar(
                    "SELECT user_id FROM segments.segment_membership \
                     WHERE segment_id=$1 ORDER BY user_id",
                )
                .bind(segment_id)
                .fetch_all(&mut *conn)
                .await?
            };
            Ok(SegmentCapture::Captured(CapturedSegment {
                rule_version,
                kind,
                user_ids,
            }))
        }
        SegmentSyncReadiness::NotReady {
            membership_status,
            reason,
        } => Ok(SegmentCapture::NotReady {
            membership_status,
            reason,
        }),
        SegmentSyncReadiness::NotFound => Ok(SegmentCapture::NotFound),
    }
}

/// Active (pending/processing) snapshot parent for a flow, used to reject or
/// coalesce overlapping Sync now requests.
pub async fn has_other_active_snapshot(
    conn: &mut sqlx::PgConnection,
    flow_id: Uuid,
    except_delivery_id: Uuid,
) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM delivery.connector_deliveries \
         WHERE flow_id=$1 AND kind='audience_snapshot' \
           AND status IN ('pending','processing') AND delivery_id <> $2)",
    )
    .bind(flow_id)
    .bind(except_delivery_id)
    .fetch_one(&mut *conn)
    .await?)
}

pub async fn active_snapshot_for_flow(
    conn: &mut sqlx::PgConnection,
    flow_id: Uuid,
) -> Result<Option<(Uuid, String, i32)>> {
    let row = sqlx::query_as(
        "SELECT delivery_id, status, item_count FROM delivery.connector_deliveries \
         WHERE flow_id=$1 AND kind='audience_snapshot' \
           AND status IN ('pending','processing') \
         ORDER BY created_at DESC LIMIT 1",
    )
    .bind(flow_id)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row)
}

/// Users previously delivered to an audience flow through local audience
/// batches (add) whose latest locally delivered operation is still add.
/// Used to reconcile removals for people who left while a flow was paused or
/// disconnected. This is local-history scope, not proof of full provider
/// parity; callers must label it as such.
pub async fn locally_exported_audience_users(
    conn: &mut sqlx::PgConnection,
    flow_id: Uuid,
) -> Result<Vec<String>> {
    Ok(sqlx::query_scalar(
        "WITH delivered AS ( \
           SELECT d.delivery_id, d.op, d.created_at, u.value AS user_id \
           FROM delivery.connector_deliveries d \
           CROSS JOIN LATERAL jsonb_array_elements_text( \
             CASE WHEN jsonb_typeof(d.payload->'user_ids')='array' \
                  THEN d.payload->'user_ids' \
                  WHEN d.payload->>'user_id' IS NOT NULL \
                  THEN jsonb_build_array(d.payload->>'user_id') \
                  ELSE '[]'::jsonb END) AS u(value) \
           WHERE d.flow_id=$1 AND d.kind='audience_batch' \
             AND d.op IN ('add','remove') AND d.status='delivered' \
             AND d.success_count > 0 AND d.failed_count = 0 \
             AND NOT (d.payload ? '__oe_erasure_removal') \
         ), latest AS ( \
           SELECT DISTINCT ON (user_id) user_id, op \
           FROM delivered ORDER BY user_id, created_at DESC, delivery_id DESC \
         ) \
         SELECT user_id FROM latest WHERE op='add' ORDER BY user_id",
    )
    .bind(flow_id)
    .fetch_all(&mut *conn)
    .await?)
}

/// Input users that must not be removed because the user or their canonical
/// merge target is still a current segment member.
pub async fn segment_retained_users(
    pool: &PgPool,
    segment_id: Uuid,
    user_ids: &[String],
) -> Result<Vec<String>> {
    if user_ids.is_empty() {
        return Ok(Vec::new());
    }
    Ok(sqlx::query_scalar(
        "SELECT u.uid FROM unnest($2::text[]) AS u(uid) \
         WHERE EXISTS ( \
           SELECT 1 FROM segments.segment_membership m \
           WHERE m.segment_id=$1 \
             AND (m.user_id = u.uid OR m.user_id = ( \
               SELECT p.merged_into FROM identity.profiles p \
               WHERE p.user_id = u.uid AND p.status='merged' AND p.merged_into IS NOT NULL)) \
         ) ORDER BY u.uid",
    )
    .bind(segment_id)
    .bind(user_ids)
    .fetch_all(pool)
    .await?)
}

/// Input users still present in the segment. Used to fence stale adds.
pub async fn segment_current_members(
    pool: &PgPool,
    segment_id: Uuid,
    user_ids: &[String],
) -> Result<Vec<String>> {
    if user_ids.is_empty() {
        return Ok(Vec::new());
    }
    Ok(sqlx::query_scalar(
        "SELECT m.user_id FROM segments.segment_membership m \
         WHERE m.segment_id=$1 AND m.user_id = ANY($2::text[]) ORDER BY m.user_id",
    )
    .bind(segment_id)
    .bind(user_ids)
    .fetch_all(pool)
    .await?)
}

pub async fn has_previous_exported_history(
    conn: &mut sqlx::PgConnection,
    flow_id: Uuid,
) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM delivery.connector_deliveries \
         WHERE flow_id=$1 \
           AND ((kind='audience_batch' AND op='add') OR (kind='record' AND op='upsert')) \
           AND status='delivered' AND success_count > 0)",
    )
    .bind(flow_id)
    .fetch_one(&mut *conn)
    .await?)
}

// ---------------------------------------------------------------------------
// Fan-out (same transaction as the originating event)
// ---------------------------------------------------------------------------

fn sanitize_props_local(props: &Value) -> Value {
    let Some(obj) = props.as_object() else {
        return json!({});
    };
    let mut out = serde_json::Map::new();
    for (key, value) in obj {
        if out.len() >= 16 {
            break;
        }
        let lower = key.to_lowercase();
        if lower.contains("email")
            || lower.contains("phone")
            || lower.contains("token")
            || lower.contains("secret")
            || lower.contains("password")
            || lower.starts_with("__oe_")
        {
            continue;
        }
        let kept = match value {
            Value::String(s) => Value::String(trunc(s, 256)),
            Value::Bool(_) | Value::Number(_) => value.clone(),
            Value::Array(arr) => {
                let mut scalars = Vec::new();
                for item in arr.iter().take(20) {
                    match item {
                        Value::String(s) => scalars.push(Value::String(trunc(s, 256))),
                        Value::Bool(_) | Value::Number(_) => scalars.push(item.clone()),
                        _ => {}
                    }
                }
                Value::Array(scalars)
            }
            _ => continue,
        };
        out.insert(key.clone(), kept);
    }
    Value::Object(out)
}

fn match_lifecycle(
    kind: &str,
    flow_seg: Option<Uuid>,
    target: &Value,
    event_type: &str,
    ev_seg: Option<Uuid>,
    action: Option<&str>,
) -> Option<(&'static str, &'static str)> {
    match kind {
        "audience_sync" => {
            if event_type == "segment.membership.changed" && ev_seg.is_some() && flow_seg == ev_seg
            {
                return match action {
                    Some("entered") => Some(("audience_batch", "add")),
                    Some("exited") if target_bool_not_false(target, "remove_on_exit") => {
                        Some(("audience_batch", "remove"))
                    }
                    _ => None,
                };
            }
            if event_type == "profile.deleted" && target_bool_not_false(target, "remove_on_erasure")
            {
                return Some(("audience_batch", "remove"));
            }
            None
        }
        "record_sync" => {
            if event_type == "segment.membership.changed"
                && ev_seg.is_some()
                && flow_seg == ev_seg
                && action == Some("entered")
            {
                Some(("record", "upsert"))
            } else {
                None
            }
        }
        "notification" => {
            if let Some(seg) = flow_seg {
                if event_type == "segment.membership.changed"
                    && ev_seg == Some(seg)
                    && (action == Some("entered")
                        || (action == Some("exited")
                            && target.get("notify_on_exit").and_then(Value::as_bool) == Some(true)))
                {
                    return Some(("notification", "send"));
                }
                None
            } else if target_str_array_contains(target, "event_types", event_type) {
                Some(("notification", "send"))
            } else {
                None
            }
        }
        "event_forward" => {
            if flow_seg.is_none()
                && target_str_array_contains(target, "lifecycle_events", event_type)
            {
                Some(("event", "send"))
            } else {
                None
            }
        }
        _ => None,
    }
}

fn flow_matches_event_local(target: &Value, event_type: &str) -> bool {
    if let Some(arr) = target.get("event_names").and_then(Value::as_array) {
        if !arr.is_empty() {
            return arr.iter().any(|v| v.as_str() == Some(event_type));
        }
    }
    if let Some(obj) = target.get("event_mappings").and_then(Value::as_object) {
        if !obj.is_empty() {
            return obj.contains_key(event_type);
        }
    }
    true
}

struct ActiveFlow {
    flow_id: Uuid,
    kind: String,
    segment_id: Option<Uuid>,
    target: Value,
}

async fn load_active_flows(
    conn: &mut sqlx::PgConnection,
    kinds: &[&str],
) -> Result<Vec<ActiveFlow>> {
    let rows = sqlx::query(
        "SELECT f.flow_id, f.kind, f.segment_id, f.target \
         FROM delivery.connector_flows f \
         JOIN delivery.connector_connections c ON c.connection_id = f.connection_id \
         WHERE f.status='active' AND c.status='connected' AND f.kind = ANY($1::text[]) \
         ORDER BY f.created_at",
    )
    .bind(kinds)
    .fetch_all(&mut *conn)
    .await?;
    let mut out = Vec::with_capacity(rows.len());
    for row in &rows {
        out.push(ActiveFlow {
            flow_id: col(row, "flow_id"),
            kind: col(row, "kind"),
            segment_id: col(row, "segment_id"),
            target: col(row, "target"),
        });
    }
    Ok(out)
}

pub(crate) async fn fan_out_lifecycle(
    conn: &mut sqlx::PgConnection,
    event_type: &str,
    events: &[Value],
) -> crate::Result<()> {
    if events.is_empty() || !LIFECYCLE_EVENT_TYPES.contains(&event_type) {
        return Ok(());
    }
    let any: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM delivery.connector_flows f \
         JOIN delivery.connector_connections c ON c.connection_id = f.connection_id \
         WHERE f.status='active' AND c.status='connected')",
    )
    .fetch_one(&mut *conn)
    .await?;
    if !any {
        return Ok(());
    }
    let flows = load_active_flows(conn, FLOW_KINDS).await?;
    if flows.is_empty() {
        return Ok(());
    }
    for ev in events {
        let envelope = ev.get("payload").filter(|p| p.is_object()).unwrap_or(ev);
        let data = envelope
            .get("data")
            .filter(|d| d.is_object())
            .or_else(|| ev.get("data").filter(|d| d.is_object()))
            .cloned()
            .unwrap_or(Value::Null);
        let user_id: Option<String> = data
            .get("user_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| {
                ev.get("subject_id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
            })
            .or_else(|| {
                envelope
                    .get("subject_id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
            });
        let Some(user_id) = user_id else {
            continue;
        };
        let ev_seg = data
            .get("segment_id")
            .and_then(Value::as_str)
            .and_then(|s| Uuid::parse_str(s).ok());
        let action = data.get("action").and_then(Value::as_str);
        let event_id_str = envelope
            .get("event_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                ev.get("event_id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
            })
            .map(str::to_string)
            .unwrap_or_else(|| Uuid::now_v7().to_string());
        for flow in &flows {
            let Some((delivery_kind, op)) = match_lifecycle(
                &flow.kind,
                flow.segment_id,
                &flow.target,
                event_type,
                ev_seg,
                action,
            ) else {
                continue;
            };
            let payload = match delivery_kind {
                "audience_batch" | "record" => json!({
                    "user_ids": [user_id],
                    "user_id": user_id,
                    "event_id": event_id_str,
                    "source_event": event_type,
                }),
                "notification" => json!({
                    "user_id": user_id,
                    "event_type": event_type,
                    "event_id": event_id_str,
                    "occurred_at": envelope.get("occurred_at").or_else(|| ev.get("occurred_at")).cloned().unwrap_or(Value::Null),
                    "segment_id": flow.segment_id.map(|u| u.to_string()),
                    "action": action,
                    "journey_id": data.get("journey_id").cloned().unwrap_or(Value::Null),
                    "properties": sanitize_props_local(&data),
                }),
                "event" => json!({
                    "user_id": user_id,
                    "event_id": event_id_str,
                    "event_name": event_type,
                    "occurred_at": envelope.get("occurred_at").or_else(|| ev.get("occurred_at")).cloned()
                        .unwrap_or_else(|| json!(Utc::now().to_rfc3339())),
                    "properties": sanitize_props_local(&data),
                }),
                _ => continue,
            };
            let input = NewDelivery {
                flow_id: flow.flow_id,
                kind: delivery_kind.to_string(),
                op: op.to_string(),
                subject_id: Some(user_id.clone()),
                dedupe_key: trunc(
                    &format!("fanout:{}:{}", flow.flow_id.simple(), event_id_str),
                    255,
                ),
                payload,
                max_attempts: None,
                due_at: None,
                item_count: 1,
            };
            insert_delivery_and_job(conn, &input).await?;
        }
    }
    Ok(())
}

pub(crate) async fn fan_out_tracked_event(
    conn: &mut sqlx::PgConnection,
    user_id: &str,
    event_id: Uuid,
    event_type: &str,
    occurred_at: DateTime<Utc>,
    payload: &Value,
) -> crate::Result<()> {
    if user_id.is_empty() {
        return Ok(());
    }
    let any: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM delivery.connector_flows f \
         JOIN delivery.connector_connections c ON c.connection_id = f.connection_id \
         WHERE f.status='active' AND c.status='connected' \
         AND f.kind IN ('event_forward','notification'))",
    )
    .fetch_one(&mut *conn)
    .await?;
    if !any {
        return Ok(());
    }
    let flows = load_active_flows(conn, &["event_forward", "notification"]).await?;
    let props = payload.get("properties").unwrap_or(&Value::Null);
    for flow in &flows {
        let delivery = match flow.kind.as_str() {
            "event_forward" if flow_matches_event_local(&flow.target, event_type) => {
                let p = json!({
                    "user_id": user_id,
                    "event_id": event_id.to_string(),
                    "event_name": event_type,
                    "occurred_at": occurred_at.to_rfc3339(),
                    "properties": sanitize_props_local(props),
                });
                Some(("event", "send", p))
            }
            "notification"
                if flow.segment_id.is_none()
                    && target_str_array_contains(&flow.target, "event_types", event_type) =>
            {
                let p = json!({
                    "user_id": user_id,
                    "event_id": event_id.to_string(),
                    "event_type": event_type,
                    "occurred_at": occurred_at.to_rfc3339(),
                    "properties": sanitize_props_local(props),
                });
                Some(("notification", "send", p))
            }
            _ => None,
        };
        let Some((delivery_kind, op, p)) = delivery else {
            continue;
        };
        let input = NewDelivery {
            flow_id: flow.flow_id,
            kind: delivery_kind.to_string(),
            op: op.to_string(),
            subject_id: Some(user_id.to_string()),
            dedupe_key: trunc(
                &format!("track:{}:{}", flow.flow_id.simple(), event_id),
                255,
            ),
            payload: p,
            max_attempts: None,
            due_at: None,
            item_count: 1,
        };
        insert_delivery_and_job(conn, &input).await?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Journey partner-sync step
// ---------------------------------------------------------------------------

/// Returns `Ok(Some(delivery_id))` when queued (or already queued under the
/// same deterministic dedupe key) and `Ok(None)` when the active/connected,
/// tested audience flow is not available and `on_error = continue`.
#[allow(clippy::too_many_arguments)]
pub async fn enqueue_partner_sync_node(
    conn: &mut sqlx::PgConnection,
    journey_id: Uuid,
    user_id: &str,
    node_id: &str,
    run_id: Uuid,
    flow_id: Uuid,
    op: &str,
    on_missing_flow: &str,
) -> Result<Option<Uuid>> {
    let Some(flow) = get_flow_tx(conn, flow_id).await? else {
        if on_missing_flow == "continue" {
            return Ok(None);
        }
        return Err(crate::StorageError::NotFound(
            "connector flow not found".to_string(),
        ));
    };
    let conn_rec = get_connection_tx(conn, flow.connection_id).await?;
    let usable = flow.kind == "audience_sync"
        && flow.status == "active"
        && conn_rec
            .as_ref()
            .is_some_and(|c| c.status == "connected" && flow_tested_ok(&flow, c));
    if !usable {
        if on_missing_flow == "continue" {
            return Ok(None);
        }
        return Err(crate::StorageError::NotFound(
            "connector flow not active, connected and tested".to_string(),
        ));
    }
    let op_str = if op == "remove" { "remove" } else { "add" };
    let node_hash = hex::encode(Sha256::digest(node_id.as_bytes()));
    let dedupe_key = trunc(
        &format!(
            "jpartner:{}:{}:{}",
            run_id.simple(),
            flow_id.simple(),
            &node_hash[..32]
        ),
        255,
    );
    let input = NewDelivery {
        flow_id,
        kind: "journey_step".to_string(),
        op: op_str.to_string(),
        subject_id: Some(user_id.to_string()),
        dedupe_key: dedupe_key.clone(),
        payload: json!({
            "user_ids": [user_id],
            "user_id": user_id,
            "journey_id": journey_id.to_string(),
            "node_id": node_id,
        }),
        max_attempts: None,
        due_at: None,
        item_count: 1,
    };
    if let Some(id) = insert_delivery_and_job(conn, &input).await? {
        return Ok(Some(id));
    }
    // Same run+flow+node retried after enqueue but before advance: replay the
    // existing obligation idempotently instead of creating another delivery.
    let existing: Option<Uuid> = sqlx::query_scalar(
        "SELECT delivery_id FROM delivery.connector_deliveries \
         WHERE flow_id=$1 AND dedupe_key=$2",
    )
    .bind(flow_id)
    .bind(&dedupe_key)
    .fetch_optional(&mut *conn)
    .await?;
    match existing {
        Some(id) => Ok(Some(id)),
        None => Err(crate::StorageError::Conflict(
            "partner sync dedupe conflict".to_string(),
        )),
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn enqueue_partner_sync_for_run(
    pool: &PgPool,
    run_id: Uuid,
    lease_id: Uuid,
    journey_id: Uuid,
    user_id: &str,
    node_id: &str,
    flow_id: Uuid,
    op: &str,
    on_missing_flow: &str,
) -> Result<Option<Uuid>> {
    let mut tx = pool.begin().await?;
    let owned: Option<Uuid> = sqlx::query_scalar(
        "SELECT run_id FROM journeys.journey_runs WHERE run_id=$1 AND lease_id=$2 \
         AND status IN ('running','waiting') AND lease_until > clock_timestamp() FOR UPDATE",
    )
    .bind(run_id)
    .bind(lease_id)
    .fetch_optional(&mut *tx)
    .await?;
    if owned.is_none() {
        return Err(crate::StorageError::Conflict("run lease lost".to_string()));
    }
    let queued = enqueue_partner_sync_node(
        &mut tx,
        journey_id,
        user_id,
        node_id,
        run_id,
        flow_id,
        op,
        on_missing_flow,
    )
    .await?;
    tx.commit().await?;
    Ok(queued)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fingerprint_stable_and_secret_version_sensitive() {
        let conn_id = Uuid::from_u128(7);
        let target = json!({"audience_id": "aud_1"});
        let cfg = json!({"ad_account_id": "act_1"});
        let cfg2 = json!({"ad_account_id": "act_2"});
        let a = flow_fingerprint("audience_sync", &target, conn_id, 1, &cfg);
        let b = flow_fingerprint("audience_sync", &target, conn_id, 1, &cfg);
        let c = flow_fingerprint("audience_sync", &target, conn_id, 2, &cfg);
        let d = flow_fingerprint("record_sync", &target, conn_id, 1, &cfg);
        let e = flow_fingerprint("audience_sync", &target, conn_id, 1, &cfg2);
        assert_eq!(a, b);
        assert_ne!(a, c);
        assert_ne!(a, d);
        assert_ne!(a, e, "effective public config must change the fingerprint");
        assert_eq!(a.len(), 64);
    }

    #[test]
    fn match_lifecycle_audience_enter_exit_and_erasure() {
        let seg = Uuid::from_u128(42);
        let target = json!({});
        assert_eq!(
            match_lifecycle(
                "audience_sync",
                Some(seg),
                &target,
                "segment.membership.changed",
                Some(seg),
                Some("entered")
            ),
            Some(("audience_batch", "add"))
        );
        assert_eq!(
            match_lifecycle(
                "audience_sync",
                Some(seg),
                &target,
                "segment.membership.changed",
                Some(seg),
                Some("exited")
            ),
            Some(("audience_batch", "remove"))
        );
        let keep = json!({"remove_on_exit": false});
        assert_eq!(
            match_lifecycle(
                "audience_sync",
                Some(seg),
                &keep,
                "segment.membership.changed",
                Some(seg),
                Some("exited")
            ),
            None
        );
        assert_eq!(
            match_lifecycle(
                "audience_sync",
                Some(seg),
                &keep,
                "profile.deleted",
                None,
                None
            ),
            Some(("audience_batch", "remove"))
        );
        let keep_erasure = json!({"remove_on_erasure": false});
        assert_eq!(
            match_lifecycle(
                "audience_sync",
                Some(seg),
                &keep_erasure,
                "profile.deleted",
                None,
                None
            ),
            None
        );
    }

    #[test]
    fn match_lifecycle_record_notification_and_event_forward() {
        let seg = Uuid::from_u128(42);
        assert_eq!(
            match_lifecycle(
                "record_sync",
                Some(seg),
                &json!({}),
                "segment.membership.changed",
                Some(seg),
                Some("entered")
            ),
            Some(("record", "upsert"))
        );
        assert_eq!(
            match_lifecycle(
                "notification",
                Some(seg),
                &json!({}),
                "segment.membership.changed",
                Some(seg),
                Some("entered")
            ),
            Some(("notification", "send"))
        );
        let event_target = json!({"event_types": ["journey.entered"]});
        assert_eq!(
            match_lifecycle(
                "notification",
                None,
                &event_target,
                "journey.entered",
                None,
                None
            ),
            Some(("notification", "send"))
        );
        assert_eq!(
            match_lifecycle(
                "notification",
                None,
                &event_target,
                "message.sent",
                None,
                None
            ),
            None
        );
        let lifecycle_target = json!({"lifecycle_events": ["journey.entered"]});
        assert_eq!(
            match_lifecycle(
                "event_forward",
                None,
                &lifecycle_target,
                "journey.entered",
                None,
                None
            ),
            Some(("event", "send"))
        );
        assert_eq!(
            match_lifecycle(
                "event_forward",
                Some(seg),
                &lifecycle_target,
                "journey.entered",
                None,
                None
            ),
            None
        );
    }

    #[test]
    fn sanitize_drops_secrets_and_truncates() {
        let long = "x".repeat(300);
        let props = json!({
            "email": "a@example.com",
            "token": "abc",
            "api_secret": "def",
            "plan_tier": long,
            "count": 3,
            "nested": {"a": 1},
        });
        let out = sanitize_props_local(&props);
        assert!(out.get("email").is_none());
        assert!(out.get("token").is_none());
        assert!(out.get("api_secret").is_none());
        assert!(out.get("nested").is_none());
        assert_eq!(out.get("count"), Some(&json!(3)));
        let kept = out
            .get("plan_tier")
            .and_then(Value::as_str)
            .unwrap_or_default();
        assert_eq!(kept.chars().count(), 256);
    }
}
