//! Shared snapshot entry point over the segment planner and membership
//! storage. Membership snapshots copy frozen rows plus `segment_snapshots`
//! provenance; rule snapshots evaluate through the configured evaluator.

use sqlx::PgPool;
use uuid::Uuid;

use open_engage_storage::segments as store;

use crate::{EngineError, Result};

use super::EvaluatorMode;

pub struct SnapshotService<'a> {
    pool: &'a PgPool,
}

impl<'a> SnapshotService<'a> {
    pub fn new(pool: &'a PgPool) -> Self {
        Self { pool }
    }

    /// Copy a ready dynamic segment's materialized membership into a frozen
    /// static target, preserving source provenance without a source FK.
    pub async fn snapshot_membership(
        &self,
        source_id: Uuid,
        name: &str,
        created_by: Option<&str>,
    ) -> Result<store::Segment> {
        store::snapshot_segment(self.pool, source_id, name, created_by)
            .await
            .map_err(EngineError::from)
    }

    /// Evaluate a stored rule capture through the configured planner and
    /// publish frozen membership and provenance atomically.
    pub async fn capture_rule(&self, target_id: Uuid) -> Result<(i64, i64)> {
        self.capture_rule_with_mode(target_id, super::evaluator_mode())
            .await
    }

    pub async fn capture_rule_with_mode(
        &self,
        target_id: Uuid,
        mode: EvaluatorMode,
    ) -> Result<(i64, i64)> {
        super::capture_rule_snapshot_with_mode(self.pool, target_id, mode).await
    }
}
