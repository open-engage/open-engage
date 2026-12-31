//! PostgreSQL storage layer. SQL lives here (and in `crates/migrators`
//! for DDL only). Engine code calls these repositories; no SQL elsewhere.

use sqlx::postgres::{PgPool, PgPoolOptions};

#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    #[error("database error: {0}")]
    Db(#[from] sqlx::Error),
    /// Caller-supplied value failed validation (bad identifier, bad cursor).
    #[error("invalid input: {0}")]
    Invalid(String),
    /// A row expected to exist was missing (concurrent delete).
    #[error("not found: {0}")]
    NotFound(String),
    /// Domain conflict (erasure already running, duplicate enqueue).
    #[error("conflict: {0}")]
    Conflict(String),
}

pub type Result<T> = std::result::Result<T, StorageError>;

/// Default pool size when `OPENENGAGE_DB_MAX_CONNECTIONS` is unset/invalid.
pub const DEFAULT_MAX_CONNECTIONS: u32 = 20;

pub fn max_connections_from_env() -> u32 {
    std::env::var("OPENENGAGE_DB_MAX_CONNECTIONS")
        .ok()
        .and_then(|v| v.trim().parse::<u32>().ok())
        .filter(|n| *n >= 1)
        .unwrap_or(DEFAULT_MAX_CONNECTIONS)
}

pub async fn connect(database_url: &str) -> Result<PgPool> {
    let pool = PgPoolOptions::new()
        .max_connections(max_connections_from_env())
        .connect(database_url)
        .await?;
    Ok(pool)
}

/// One round trip for the connection and the latest required schema change.
pub async fn schema_ready(pool: &PgPool) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT to_regclass('app.api_keys') IS NOT NULL
            AND to_regclass('segments.sweep_cursor') IS NOT NULL \
            AND to_regclass('journeys.waiting_sweep_cursor') IS NOT NULL \
            AND to_regclass('journeys.schedule_fanout_members') IS NOT NULL \
            AND to_regclass('delivery.operator_dispositions') IS NOT NULL \
            AND to_regclass('app.role_permissions') IS NOT NULL \
            AND to_regclass('app.invitations') IS NOT NULL \
            AND to_regclass('identity.devices') IS NOT NULL \
            AND to_regclass('delivery.channel_limits') IS NOT NULL \
            AND to_regclass('delivery.in_app_messages') IS NOT NULL \
            AND to_regclass('delivery.channel_connections') IS NOT NULL \
            AND to_regclass('delivery.channel_routes') IS NOT NULL \
            AND to_regclass('delivery.custom_providers') IS NOT NULL \
            AND to_regclass('delivery.send_attempts') IS NOT NULL \
            AND EXISTS (
              SELECT 1 FROM information_schema.columns
              WHERE table_schema='delivery' AND table_name='send_ledger' AND column_name='connection_id') \
            AND EXISTS (
              SELECT 1 FROM information_schema.columns
              WHERE table_schema='delivery' AND table_name='send_ledger' AND column_name='allow_fallback') \
            AND EXISTS (
              SELECT 1 FROM information_schema.columns
              WHERE table_schema='delivery' AND table_name='provider_events' AND column_name='event_id') \
            AND EXISTS (
              SELECT 1 FROM information_schema.columns
              WHERE table_schema='delivery' AND table_name='provider_responses' AND column_name='provider_key') \
            AND EXISTS (
              SELECT 1 FROM information_schema.columns
              WHERE table_schema='delivery' AND table_name='provider_responses' AND column_name='connection_id') \
            AND EXISTS (
              SELECT 1 FROM information_schema.columns
              WHERE table_schema='delivery' AND table_name='templates' AND column_name='connection_id') \
            AND EXISTS (
              SELECT 1 FROM information_schema.columns
              WHERE table_schema='identity' AND table_name='devices' AND column_name='connection_id') \
            AND to_regclass('analytics.engagement_events') IS NOT NULL \
            AND to_regclass('analytics.event_volume_hourly') IS NOT NULL \
            AND (SELECT count(*) FROM pg_trigger \
                 WHERE tgrelid = to_regclass('events.events') \
                   AND NOT tgisinternal \
                   AND tgname IN ('events_event_volume_insert', \
                                  'events_event_volume_delete', \
                                  'events_event_volume_update')) = 3 \
            AND EXISTS (
              SELECT 1 FROM information_schema.columns
              WHERE table_schema='identity' AND table_name='profiles' AND column_name='tags') \
            AND EXISTS (
              SELECT 1 FROM information_schema.columns
              WHERE table_schema='app' AND table_name='limits' AND column_name='version') \
            AND EXISTS (
              SELECT 1 FROM information_schema.columns
              WHERE table_schema='segments' AND table_name='segment_defs' AND column_name='membership_origin') \
            AND EXISTS (
              SELECT 1 FROM information_schema.columns
              WHERE table_schema='segments' AND table_name='segment_defs' AND column_name='membership_status') \
            AND to_regclass('segments.segment_user_epochs') IS NOT NULL \
            AND EXISTS (
              SELECT 1 FROM information_schema.columns
              WHERE table_schema='events' AND table_name='ingest_dedupe' AND column_name='content_version') \
            AND EXISTS (
              SELECT 1 FROM information_schema.columns
              WHERE table_schema='events' AND table_name='ingest_dedupe' AND column_name='content_hash') \
            AND EXISTS (
            SELECT 1 FROM pg_constraint WHERE conrelid=to_regclass('delivery.outbound_webhook_events')
            AND conname='outbound_webhook_events_event_type_check'
            AND position('journey.webhook' in pg_get_constraintdef(oid))>0)"
    ).fetch_one(pool).await?)
}

pub mod accounts;
pub mod analytics;
pub mod channels;
pub mod dashboard;
pub mod delivery;
pub mod identity;
pub mod imports;
pub mod ingestion;
pub mod journeys;
pub mod maintenance;
pub mod metrics;
pub mod security;
pub mod segments;
pub mod stores;
pub mod workflows;

pub use stores::{
    BoxFuture, EventReader, EventStore, EventVolumeProjectionStore, NewEvent, ProfileEventQuery,
    ProjectionStore, RowLogEventReader, RowLogEventStore,
};
