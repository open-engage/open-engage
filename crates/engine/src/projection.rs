//! ANA-002 projection refresh tick and feature switch.

use sqlx::PgPool;

use open_engage_storage::projection::{ProjectionRunner, ProjectionRunnerConfig, RefreshReport};

use crate::EngineError;

pub const PROJECTIONS_ENABLED_ENV: &str = "OPENENGAGE_PROJECTIONS_ENABLED";
pub const DEFAULT_PROJECTION_BATCH: usize = 100;

/// Projection maintenance switch. Defaults off; only exact trimmed `true`
/// enables it.
pub fn projections_enabled_from(get: impl Fn(&str) -> Option<String>) -> bool {
    get(PROJECTIONS_ENABLED_ENV).is_some_and(|value| value.trim() == "true")
}

pub fn projections_enabled() -> bool {
    projections_enabled_from(|name| std::env::var(name).ok())
}

/// One bounded refresh pass over `event.ingested` outbox messages. Returns
/// `None` without touching the database when projections are disabled.
pub async fn tick(pool: &PgPool) -> Result<Option<RefreshReport>, EngineError> {
    if !projections_enabled() {
        return Ok(None);
    }
    let config = ProjectionRunnerConfig {
        batch_size: DEFAULT_PROJECTION_BATCH,
        ..ProjectionRunnerConfig::default()
    };
    let runner = ProjectionRunner::new(pool.clone(), config).map_err(EngineError::Projection)?;
    runner
        .refresh(DEFAULT_PROJECTION_BATCH)
        .await
        .map(Some)
        .map_err(EngineError::Projection)
}

/// Backfill/rebuild the `event_volume_hourly` compatibility projection from
/// canonical events (blocks + row log) by registering the next version and
/// activating it atomically through the ANA-002 rebuild path.
pub async fn backfill_event_volume_hourly(
    pool: &PgPool,
) -> Result<open_engage_storage::projection::RebuildReport, EngineError> {
    let current = open_engage_storage::projection::load_definition(pool, "event_volume_hourly", None)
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

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn lookup(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> + use<> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |name: &str| map.get(name).cloned()
    }

    #[test]
    fn projections_flag_defaults_off_and_requires_exact_true() {
        assert!(!projections_enabled_from(lookup(&[])));
        for value in ["false", "1", "TRUE", "yes", ""] {
            assert!(!projections_enabled_from(lookup(&[(
                PROJECTIONS_ENABLED_ENV,
                value,
            )])));
        }
        assert!(projections_enabled_from(lookup(&[(
            PROJECTIONS_ENABLED_ENV,
            " true ",
        )])));
    }
}
