//! Storage boundary traits and PostgreSQL adapters (CORE-004).
//!
//! The traits are additive seams over existing repositories: adapters call the
//! same `ingestion`/`analytics` functions used by today's callers, so behavior
//! is unchanged while engine/app code can depend on interfaces.

use std::future::Future;
use std::pin::Pin;

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use crate::analytics::{self, VolumeBucket};
use crate::ingestion::{self, EventRow};
use crate::query::{CancelToken, QueryError, QueryGuard};
use crate::Result;

/// Object-safe boxed future used by the storage traits.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Event to append to the raw event log.
#[derive(Debug, Clone, PartialEq)]
pub struct NewEvent {
    pub occurred_at: DateTime<Utc>,
    pub event_id: Uuid,
    pub user_id: String,
    pub event_type: String,
    pub properties: Value,
    pub message_id: Option<String>,
    pub anonymous_id: Option<String>,
    pub source: String,
}

/// Query for a profile's raw events, mirroring `ingestion::list_profile_events`.
#[derive(Debug, Clone, PartialEq)]
pub struct ProfileEventQuery {
    pub user_ids: Vec<String>,
    pub event_type: Option<String>,
    pub from: Option<DateTime<Utc>>,
    pub to: Option<DateTime<Utc>>,
    pub cursor: Option<(DateTime<Utc>, Uuid)>,
    pub limit: i64,
}

/// Write side of the raw event log.
pub trait EventStore: Send + Sync {
    /// Append one event and return its `received_at` timestamp.
    fn append(&self, event: NewEvent) -> BoxFuture<'_, Result<DateTime<Utc>>>;
}

/// Read side of the raw event log.
pub trait EventReader: Send + Sync {
    /// Read events for the given profiles, newest first.
    fn profile_events(&self, query: ProfileEventQuery) -> BoxFuture<'_, Result<Vec<EventRow>>>;
}

/// Read side of derived projections.
pub trait ProjectionStore: Send + Sync {
    /// Current UTC hour boundary (Unix seconds) from PostgreSQL time.
    fn report_anchor_hour(&self) -> BoxFuture<'_, Result<i64>>;

    /// Hourly source counts in `[start, end)` under a statement timeout.
    fn event_volume_hourly(
        &self,
        start: i64,
        end: i64,
        timeout_ms: i64,
    ) -> BoxFuture<'_, Result<Vec<VolumeBucket>>>;
}

/// PostgreSQL `EventStore` adapter over `ingestion::insert_event`.
#[derive(Debug, Clone)]
pub struct RowLogEventStore {
    pool: PgPool,
}

impl RowLogEventStore {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

impl EventStore for RowLogEventStore {
    fn append(&self, event: NewEvent) -> BoxFuture<'_, Result<DateTime<Utc>>> {
        Box::pin(async move {
            let mut tx = self.pool.begin().await?;
            let received_at = ingestion::insert_event(
                &mut tx,
                event.occurred_at,
                event.event_id,
                &event.user_id,
                &event.event_type,
                &event.properties,
                event.message_id.as_deref(),
                event.anonymous_id.as_deref(),
                &event.source,
            )
            .await?;
            tx.commit().await?;
            Ok(received_at)
        })
    }
}

/// PostgreSQL `EventReader` adapter over `ingestion::list_profile_events`.
#[derive(Debug, Clone)]
pub struct RowLogEventReader {
    pool: PgPool,
}

impl RowLogEventReader {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

impl EventReader for RowLogEventReader {
    fn profile_events(&self, query: ProfileEventQuery) -> BoxFuture<'_, Result<Vec<EventRow>>> {
        Box::pin(async move {
            let mut conn = self.pool.acquire().await?;
            ingestion::list_profile_events(
                &mut conn,
                &query.user_ids,
                query.event_type.as_deref(),
                query.from,
                query.to,
                query.cursor,
                query.limit,
            )
            .await
        })
    }
}

/// PostgreSQL `ProjectionStore` adapter over the analytics rollup queries.
#[derive(Debug, Clone)]
pub struct EventVolumeProjectionStore {
    pool: PgPool,
}

impl EventVolumeProjectionStore {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Guarded anchor-hour read (RES-002 query limits + cancellation).
    pub async fn report_anchor_hour_guarded(
        &self,
        guard: &QueryGuard,
        cancel: &CancelToken,
    ) -> std::result::Result<i64, QueryError> {
        analytics::report_anchor_hour_guarded(&self.pool, guard, cancel).await
    }

    /// Guarded event-volume read (RES-002 query limits + cancellation).
    pub async fn event_volume_hourly_guarded(
        &self,
        guard: &QueryGuard,
        cancel: &CancelToken,
        start: i64,
        end: i64,
    ) -> std::result::Result<Vec<VolumeBucket>, QueryError> {
        analytics::event_volume_hourly_guarded(&self.pool, guard, cancel, start, end).await
    }
}

impl ProjectionStore for EventVolumeProjectionStore {
    fn report_anchor_hour(&self) -> BoxFuture<'_, Result<i64>> {
        Box::pin(async move { analytics::report_anchor_hour(&self.pool).await })
    }

    fn event_volume_hourly(
        &self,
        start: i64,
        end: i64,
        timeout_ms: i64,
    ) -> BoxFuture<'_, Result<Vec<VolumeBucket>>> {
        Box::pin(
            async move { analytics::event_volume_hourly(&self.pool, start, end, timeout_ms).await },
        )
    }
}
