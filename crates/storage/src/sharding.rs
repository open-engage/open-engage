//! SCALE-001 virtual-shard routing/ownership prototype and sharding threshold.
//!
//! Pure deterministic mapping from a logical key (deployment/tenant/customer)
//! to a virtual shard and shard owner using rendezvous-style top-k weights.
//! No schema change: prototype for ADR-015 scaling; production stays on a
//! single PostgreSQL primary until measured thresholds in PERF-001 trigger
//! sharding.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const DEFAULT_VIRTUAL_SHARDS: u32 = 64;
pub const MIN_VIRTUAL_SHARDS: u32 = 16;
pub const MAX_VIRTUAL_SHARDS: u32 = 4096;
pub const SHARDING_THRESHOLD_NOTE: &str =
    "Shard only when measured single-primary limits (PERF-001): sustained ingest WAL/disk beyond capacity model tier, or p95 ingest latency exceeds SLO after PERF-002 optimization, or hot table/index size blocks vacuum/maintenance windows.";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VirtualShardRouter {
    pub virtual_shards: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ShardingError {
    #[error(
        "invalid virtual shard count ({0}): must be {MIN_VIRTUAL_SHARDS}..={MAX_VIRTUAL_SHARDS}"
    )]
    InvalidShardCount(u32),
    #[error("invalid key: must be nonblank and <= 255 characters")]
    InvalidKey,
    #[error("no shard owners available")]
    NoOwners,
}

impl VirtualShardRouter {
    pub fn new(virtual_shards: u32) -> Result<Self, ShardingError> {
        if !(MIN_VIRTUAL_SHARDS..=MAX_VIRTUAL_SHARDS).contains(&virtual_shards) {
            return Err(ShardingError::InvalidShardCount(virtual_shards));
        }
        Ok(Self { virtual_shards })
    }

    pub fn default_router() -> Self {
        Self {
            virtual_shards: DEFAULT_VIRTUAL_SHARDS,
        }
    }

    fn hash_u64(key: &str, salt: &str) -> u64 {
        let mut hasher = Sha256::new();
        hasher.update(salt.as_bytes());
        hasher.update(b":");
        hasher.update(key.as_bytes());
        let digest = hasher.finalize();
        u64::from_be_bytes(digest[..8].try_into().unwrap_or([0; 8]))
    }

    /// Deterministic virtual shard for a logical key.
    pub fn shard_for_key(&self, key: &str) -> Result<u32, ShardingError> {
        let trimmed = key.trim();
        if trimmed.is_empty() || trimmed.len() > 255 || trimmed.contains('\0') {
            return Err(ShardingError::InvalidKey);
        }
        Ok((Self::hash_u64(trimmed, "shard") % self.virtual_shards as u64) as u32)
    }

    /// Rendezvous ownership: each virtual shard goes to the owner with the
    /// highest hash(shard, owner). Deterministic across processes and stable
    /// under adding/removing an owner (minimal shard movement).
    pub fn owner_for_shard<'a>(
        &self,
        shard: u32,
        owners: &'a [String],
    ) -> Result<&'a str, ShardingError> {
        if shard >= self.virtual_shards {
            return Err(ShardingError::InvalidShardCount(self.virtual_shards));
        }
        let mut best: Option<(&str, u64)> = None;
        for owner in owners {
            let score = Self::hash_u64(&format!("{shard}:{owner}"), "owner");
            if best.is_none_or(|(_, current)| score > current) {
                best = Some((owner.as_str(), score));
            }
        }
        best.map(|(owner, _)| owner).ok_or(ShardingError::NoOwners)
    }

    /// Ownership table for all virtual shards (used for rebalance planning).
    pub fn ownership_map(&self, owners: &[String]) -> Result<Vec<(u32, String)>, ShardingError> {
        let mut out = Vec::with_capacity(self.virtual_shards as usize);
        for shard in 0..self.virtual_shards {
            out.push((shard, self.owner_for_shard(shard, owners)?.to_string()));
        }
        Ok(out)
    }

    /// Fraction of shards that would move when owners change (rebalance cost).
    pub fn movement_fraction(
        &self,
        before: &[String],
        after: &[String],
    ) -> Result<f64, ShardingError> {
        let left = self.ownership_map(before)?;
        let right = self.ownership_map(after)?;
        let moved = left
            .iter()
            .zip(right.iter())
            .filter(|((_, a), (_, b))| a != b)
            .count();
        Ok(moved as f64 / self.virtual_shards.max(1) as f64)
    }
}

/// Decide whether measured capacity crosses the documented sharding threshold.
/// Inputs are measured/asserted externally (PERF-001); this only encodes the
/// decision table deterministically.
pub fn should_shard(
    sustained_wal_gib_per_day: f64,
    p95_ingest_ms: f64,
    p95_ingest_slo_ms: f64,
    disk_used_ratio: f64,
) -> bool {
    sustained_wal_gib_per_day >= 512.0
        || p95_ingest_ms > p95_ingest_slo_ms
        || disk_used_ratio >= 0.85
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn routing_is_deterministic_and_bounded() {
        let router = VirtualShardRouter::default_router();
        let a = router.shard_for_key("usr_abc").unwrap();
        assert_eq!(a, router.shard_for_key("usr_abc").unwrap());
        assert!(a < router.virtual_shards);
        assert!(router.shard_for_key("").is_err());
        assert!(VirtualShardRouter::new(1).is_err());
        assert!(VirtualShardRouter::new(MAX_VIRTUAL_SHARDS + 1).is_err());
        let owners = vec!["pg-a".to_string(), "pg-b".to_string()];
        assert!(owners.contains(&router.owner_for_shard(a, &owners).unwrap().to_string()));
        assert!(matches!(
            router.owner_for_shard(a, &[]),
            Err(ShardingError::NoOwners)
        ));
    }

    #[test]
    fn ownership_moves_only_minimal_shards_on_owner_join() {
        let router = VirtualShardRouter::default_router();
        let two = vec!["pg-a".to_string(), "pg-b".to_string()];
        let three = vec!["pg-a".to_string(), "pg-b".to_string(), "pg-c".to_string()];
        let moved = router.movement_fraction(&two, &three).unwrap();
        assert!(moved > 0.0 && moved < 0.6, "moved={moved}");
        assert_eq!(router.movement_fraction(&two, &two).unwrap(), 0.0);
    }

    #[test]
    fn threshold_decision_table_is_conservative() {
        assert!(!should_shard(10.0, 50.0, 250.0, 0.4));
        assert!(should_shard(600.0, 50.0, 250.0, 0.4));
        assert!(should_shard(10.0, 300.0, 250.0, 0.4));
        assert!(should_shard(10.0, 50.0, 250.0, 0.9));
    }
}
