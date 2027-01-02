//! ANA-002 projection refresh tick.

use sqlx::PgPool;

use open_engage_storage::projection::{ProjectionRunner, ProjectionRunnerConfig, RefreshReport};

use crate::EngineError;

pub const DEFAULT_PROJECTION_BATCH: usize = 100;

/// One bounded refresh pass over `event.ingested` outbox messages.
pub async fn tick(pool: &PgPool) -> Result<RefreshReport, EngineError> {
    let config = ProjectionRunnerConfig {
        batch_size: DEFAULT_PROJECTION_BATCH,
        ..ProjectionRunnerConfig::default()
    };
    let runner = ProjectionRunner::new(pool.clone(), config).map_err(EngineError::Projection)?;
    runner
        .refresh(DEFAULT_PROJECTION_BATCH)
        .await
        .map_err(EngineError::Projection)
}

/// Backfill/rebuild the `event_volume_hourly` compatibility projection from
/// canonical events (blocks + row log) by registering the next version and
/// activating it atomically through the ANA-002 rebuild path.
pub async fn backfill_event_volume_hourly(
    pool: &PgPool,
) -> Result<open_engage_storage::projection::RebuildReport, EngineError> {
    let current =
        open_engage_storage::projection::load_definition(pool, "event_volume_hourly", None)
            .await
            .map_err(EngineError::Projection)?;
    let next_version = current.version + 1;
    let registered = open_engage_storage::projection::register_definition(
        pool,
        "event_volume_hourly",
        next_version,
        &current.definition,
        current.retention_days,
        false,
    )
    .await
    .map_err(EngineError::Projection)?;
    let config = ProjectionRunnerConfig::default();
    let runner = ProjectionRunner::new(pool.clone(), config).map_err(EngineError::Projection)?;
    runner
        .rebuild(
            registered.projection_id,
            registered.version,
            open_engage_storage::projection::CancellationToken::new(),
        )
        .await
        .map_err(EngineError::Projection)
}
