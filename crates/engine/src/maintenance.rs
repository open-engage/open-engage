//! Periodic maintenance owned by the app worker: daily events partitions
//! (02-schema-notes §3.3). Retention drops expired partitions; this keeps
//! future ones present so rows never fall into `events_default`.

use chrono::{Duration, Utc};
use sqlx::PgPool;

use open_engage_storage::maintenance as store;

use crate::EngineError;

/// Days ahead of today (UTC) that must have a ready daily partition.
pub const PARTITION_LOOKAHEAD_DAYS: i64 = 3;

/// Ensure daily partitions exist for `[today, today + 3]` UTC under the
/// cross-replica advisory lock. Returns the names of partitions created.
pub async fn ensure_event_partitions(pool: &PgPool) -> Result<Vec<String>, EngineError> {
    let mut tx = pool.begin().await?;
    store::lock_partitions(&mut tx)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?;
    let today = Utc::now().date_naive();
    let mut created = Vec::new();
    for offset in 0..=PARTITION_LOOKAHEAD_DAYS {
        let day = today + Duration::days(offset);
        let did_create = store::ensure_event_partition(&mut tx, day)
            .await
            .map_err(|e| EngineError::Storage(e.to_string()))?;
        if did_create {
            created.push(store::partition_name(day));
        }
    }
    tx.commit().await?;
    Ok(created)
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
        let Some(db) = TestDb::fresh().await? else {
            return Ok(());
        };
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
        db.teardown().await;
        Ok(())
    }

    #[tokio::test]
    async fn lookahead_partitions_exist_after_tick() -> BoxErr {
        let Some(db) = TestDb::fresh().await? else {
            return Ok(());
        };
        // Migration bootstraps [yesterday, today+3]; call is idempotent.
        let created = ensure_event_partitions(&db.pool).await?;
        assert!(
            created.is_empty(),
            "bootstrap already covers [today, today+3]"
        );
        db.teardown().await;
        Ok(())
    }
}
