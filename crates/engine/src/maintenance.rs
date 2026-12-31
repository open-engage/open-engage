//! Periodic maintenance owned by the app worker: daily events partitions
//! (02-schema-notes §3.3). Retention drops expired partitions; this keeps
//! future ones present so rows never fall into `events_default`.

use chrono::{Duration, Utc};
use sqlx::PgPool;

use open_engage_storage::maintenance as store;
use open_engage_storage::maintenance::{
    DefaultPartitionAlert, DropPolicy, DroppedPartition, HorizonPolicy, MovedPartition,
    PartitionMaintenance, SkippedPartition,
};

use crate::EngineError;

/// Days ahead of today (UTC) that must have a ready daily partition.
pub const PARTITION_LOOKAHEAD_DAYS: i64 = 3;

/// Cutover flag for the FMT-005 partition policy (legacy tick is default).
pub const PARTITION_POLICY_V2_ENV: &str = "OPENENGAGE_PARTITION_POLICY_V2";
pub const PARTITION_HORIZON_ENV: &str = "OPENENGAGE_PARTITION_HORIZON_DAYS";
pub const PARTITION_MAX_DEFAULT_MOVES_ENV: &str = "OPENENGAGE_PARTITION_MAX_DEFAULT_MOVES";
pub const PARTITION_MAX_DROPS_ENV: &str = "OPENENGAGE_PARTITION_MAX_DROPS";

#[derive(Debug, Clone, Default)]
pub struct PartitionTickReport {
    pub cutover: bool,
    pub created: Vec<String>,
    pub moved_from_default: Vec<MovedPartition>,
    pub default_alert: Option<DefaultPartitionAlert>,
    pub dropped: Vec<DroppedPartition>,
    pub skipped: Vec<SkippedPartition>,
}

fn parse_flag(raw: &str) -> Result<bool, EngineError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        _ => Err(EngineError::InvalidInput(format!(
            "partition_config_invalid: {PARTITION_POLICY_V2_ENV} must be true or false"
        ))),
    }
}

fn env_i64(name: &str, default: i64) -> Result<i64, EngineError> {
    match std::env::var(name) {
        Ok(raw) if !raw.trim().is_empty() => raw.trim().parse().map_err(|_| {
            EngineError::InvalidInput(format!(
                "partition_config_invalid: {name} must be an integer"
            ))
        }),
        _ => Ok(default),
    }
}

/// Ensure daily partitions exist for `[today, today + 3]` UTC under the
/// cross-replica advisory lock. Returns the names of partitions created.
pub async fn ensure_event_partitions(pool: &PgPool) -> Result<Vec<String>, EngineError> {
    let mut tx = pool.begin().await?;
    store::lock_partitions(&mut tx)
        .await
        .map_err(EngineError::Storage)?;
    let today = Utc::now().date_naive();
    let mut created = Vec::new();
    for offset in 0..=PARTITION_LOOKAHEAD_DAYS {
        let day = today + Duration::days(offset);
        let did_create = store::ensure_event_partition(&mut tx, day)
            .await
            .map_err(EngineError::Storage)?;
        if did_create {
            created.push(store::partition_name(day));
        }
    }
    tx.commit().await?;
    Ok(created)
}

/// Partition maintenance tick entry point. With cutover off (default) this
/// preserves the legacy 3-day lookahead path exactly; with cutover enabled it
/// runs the deterministic FMT-005 pre-create horizon, DEFAULT drain/alert and
/// bounded retention drop.
pub async fn maintain_event_partitions(pool: &PgPool) -> Result<PartitionTickReport, EngineError> {
    let policy = PartitionMaintenance::policy(pool)
        .await
        .map_err(EngineError::Storage)?;
    let enabled = match std::env::var(PARTITION_POLICY_V2_ENV) {
        Ok(raw) if !raw.trim().is_empty() => parse_flag(&raw)?,
        _ => policy.cutover_enabled,
    };
    if !enabled {
        let created = ensure_event_partitions(pool).await?;
        return Ok(PartitionTickReport {
            cutover: false,
            created,
            ..PartitionTickReport::default()
        });
    }

    let today = Utc::now().date_naive();
    let horizon_days = env_i64(PARTITION_HORIZON_ENV, policy.horizon_days)?;
    let max_default_moves = env_i64(PARTITION_MAX_DEFAULT_MOVES_ENV, policy.max_default_moves)?;
    let max_drops = env_i64(PARTITION_MAX_DROPS_ENV, policy.max_drops)?;
    let retention_days = crate::security::retention_days()
        .map_err(|error| EngineError::InvalidInput(error.to_string()))?;
    let horizon = PartitionMaintenance::ensure_horizon(
        pool,
        HorizonPolicy {
            today,
            horizon_days,
            max_default_moves,
        },
    )
    .await
    .map_err(EngineError::Storage)?;
    let dropped = PartitionMaintenance::drop_expired(
        pool,
        DropPolicy {
            today,
            retention_days,
            max_drops,
        },
    )
    .await
    .map_err(EngineError::Storage)?;
    Ok(PartitionTickReport {
        cutover: true,
        created: horizon.created,
        moved_from_default: horizon.moved_from_default,
        default_alert: horizon.default_alert,
        dropped: dropped.dropped,
        skipped: dropped.skipped,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use chrono::NaiveDate;
    use open_engage_testkit::TestDb;

    type BoxErr = std::result::Result<(), Box<dyn std::error::Error>>;

    #[tokio::test]
    async fn creates_missing_partition_and_drains_default() -> BoxErr {
        let db = TestDb::fresh().await?;
        let day = (Utc::now().date_naive() + Duration::days(30))
            .format("%Y%m%d")
            .to_string();
        let day_str = day.clone();
        let part = format!("events_p{day_str}");
        // Precondition: this future day has no partition; a row for it lands
        // in the default partition.
        sqlx::query(
            "INSERT INTO events.events (occurred_at, event_id, user_id, type) \
             VALUES (($1::text || ' 12:00:00+00')::timestamptz, $2, 'usr_drain', 'page')",
        )
        .bind(day.clone())
        .bind(uuid::Uuid::now_v7())
        .execute(&db.pool)
        .await?;
        let (in_default,): (i64,) = sqlx::query_as(
            "SELECT count(*) FROM events.events_default WHERE user_id = 'usr_drain'",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(in_default, 1);

        let day_date = NaiveDate::parse_from_str(&day, "%Y%m%d")?;
        let mut tx = db.pool.begin().await?;
        store::lock_partitions(&mut tx).await?;
        let created = store::ensure_event_partition(&mut tx, day_date).await?;
        assert!(created);
        tx.commit().await?;

        let (exists,): (bool,) = sqlx::query_as("SELECT to_regclass($1) IS NOT NULL")
            .bind(format!("events.{part}"))
            .fetch_one(&db.pool)
            .await?;
        assert!(exists, "partition {part} must exist");
        let (default_left,): (i64,) = sqlx::query_as(
            "SELECT count(*) FROM events.events_default WHERE user_id = 'usr_drain'",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(default_left, 0, "default rows must move into the partition");
        let (in_part,): (i64,) = sqlx::query_as(&format!(
            "SELECT count(*) FROM events.{part} WHERE user_id = 'usr_drain'"
        ))
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(in_part, 1);

        // Second call is a no-op.
        let mut tx = db.pool.begin().await?;
        let created_again = store::ensure_event_partition(&mut tx, day_date).await?;
        tx.rollback().await?;
        assert!(!created_again);
        db.teardown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn lookahead_partitions_exist_after_tick() -> BoxErr {
        let db = TestDb::fresh().await?;
        // Migration bootstraps [yesterday, today+3]; call is idempotent.
        let created = ensure_event_partitions(&db.pool).await?;
        assert!(
            created.is_empty(),
            "bootstrap already covers [today, today+3]"
        );
        db.teardown().await?;
        Ok(())
    }

    #[test]
    fn partition_flag_parsing_is_strict() {
        for value in ["1", "true", "TRUE", "yes", "on"] {
            assert!(parse_flag(value).unwrap());
        }
        for value in ["0", "false", "no", "off"] {
            assert!(!parse_flag(value).unwrap());
        }
        let invalid = parse_flag("maybe").unwrap_err();
        assert!(invalid.to_string().contains("partition_config_invalid"));
    }
}
