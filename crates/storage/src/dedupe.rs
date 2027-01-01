//! ING-002 bounded deduplication store.
//!
//! Keys are `event_id` (primary key), non-null `message_id` (partial unique
//! index), and the versioned content fingerprint (`content_version` +
//! `content_hash`) stored in the existing `events.ingest_dedupe` table. All
//! arbitration happens inside the caller's transaction with `INSERT ... ON
//! CONFLICT DO NOTHING` plus a fresh fingerprint read after a conflict, so
//! concurrent retries commit exactly one event and the losers receive the
//! winner's event id.
//!
//! The dedupe window defaults to 24 hours and is configurable per deployment
//! within 1 hour–168 hours (OQ-09) via `OPENENGAGE_INGEST_DEDUPE_TTL` (seconds)
//! or an explicit [`DedupeConfig`]. Every new row records `received_at` and
//! `expires_at = received_at + window`; existing rows are never updated or
//! extended.
//!
//! Contract and explicit non-guarantees:
//! - Matching replay (same key and fingerprint, or a legacy row without
//!   fingerprint columns) returns [`DedupeOutcome::Duplicate`] and creates no
//!   second event or side effect.
//! - Reusing `event_id`/`message_id` with a different content fingerprint
//!   returns [`DedupeOutcome::ContentConflict`] (API v2 code `id_conflict`;
//!   v1 batch and single ingest retain `duplicate_event`). No second event is
//!   created.
//! - `expires_at` is a minimum retention boundary, not immediate deletion.
//!   Evidence remains deduplicating until [`DedupeStore::purge_expired`]
//!   physically removes it; after purge, or after the window in another
//!   shard/deployment, the same key can create a new event. Global exactly-once
//!   delivery is not claimed.

use sqlx::postgres::PgConnection;
use uuid::Uuid;

use crate::event_log::PreparedEvent;
use crate::{Result, StorageError};

/// Default bounded dedupe window (24 hours).
pub const DEFAULT_DEDUPE_WINDOW_SECONDS: i64 = 24 * 60 * 60;
/// Minimum configurable dedupe window (1 hour).
pub const MIN_DEDUPE_WINDOW_SECONDS: i64 = 60 * 60;
/// Maximum configurable dedupe window (168 hours).
pub const MAX_DEDUPE_WINDOW_SECONDS: i64 = 7 * 24 * 60 * 60;
/// Deployment configuration variable for the dedupe window in seconds.
pub const DEDUPE_WINDOW_ENV: &str = "OPENENGAGE_INGEST_DEDUPE_TTL";
/// Default maximum expired rows removed by one purge call.
pub const DEFAULT_DEDUPE_PURGE_BATCH_ROWS: i64 = 10_000;
/// Hard cap for a bounded purge call.
pub const MAX_DEDUPE_PURGE_BATCH_ROWS: i64 = 10_000;
/// Stable API conflict code for a reused identifier with different content.
pub const DEDUPE_CONTENT_CONFLICT_CODE: &str = "id_conflict";

/// Validated dedupe window and bounded purge configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DedupeConfig {
    window_seconds: i64,
    purge_batch_rows: i64,
}

impl Default for DedupeConfig {
    fn default() -> Self {
        Self {
            window_seconds: DEFAULT_DEDUPE_WINDOW_SECONDS,
            purge_batch_rows: DEFAULT_DEDUPE_PURGE_BATCH_ROWS,
        }
    }
}

impl DedupeConfig {
    /// Build a config with the default purge batch size.
    pub fn new(window_seconds: i64) -> Result<Self> {
        if !(MIN_DEDUPE_WINDOW_SECONDS..=MAX_DEDUPE_WINDOW_SECONDS).contains(&window_seconds) {
            return Err(StorageError::Invalid(format!(
                "dedupe_window_out_of_range: window must be between \
                 {MIN_DEDUPE_WINDOW_SECONDS} and {MAX_DEDUPE_WINDOW_SECONDS} seconds"
            )));
        }
        Ok(Self {
            window_seconds,
            purge_batch_rows: DEFAULT_DEDUPE_PURGE_BATCH_ROWS,
        })
    }

    /// Deployment configuration from `OPENENGAGE_INGEST_DEDUPE_TTL` (seconds).
    /// Missing or non-numeric values use the 24 h default; out-of-range values
    /// are clamped to the supported 1 h–168 h range.
    pub fn from_env() -> Self {
        let window_seconds = std::env::var(DEDUPE_WINDOW_ENV)
            .ok()
            .and_then(|raw| raw.trim().parse::<i64>().ok())
            .unwrap_or(DEFAULT_DEDUPE_WINDOW_SECONDS)
            .clamp(MIN_DEDUPE_WINDOW_SECONDS, MAX_DEDUPE_WINDOW_SECONDS);
        Self {
            window_seconds,
            purge_batch_rows: DEFAULT_DEDUPE_PURGE_BATCH_ROWS,
        }
    }

    /// Override the bounded purge batch size (1–10,000 rows per call).
    pub fn with_purge_batch_rows(mut self, rows: i64) -> Result<Self> {
        if !(1..=MAX_DEDUPE_PURGE_BATCH_ROWS).contains(&rows) {
            return Err(StorageError::Invalid(format!(
                "dedupe_purge_batch_out_of_range: purge batch must be between 1 and \
                 {MAX_DEDUPE_PURGE_BATCH_ROWS} rows"
            )));
        }
        self.purge_batch_rows = rows;
        Ok(self)
    }

    pub const fn window_seconds(self) -> i64 {
        self.window_seconds
    }

    pub const fn purge_batch_rows(self) -> i64 {
        self.purge_batch_rows
    }
}

/// Outcome of checking and reserving one event's dedupe keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DedupeOutcome {
    /// New evidence committed in the caller's transaction; the caller may
    /// create the event and side effects.
    Inserted,
    /// Existing evidence with matching or legacy content; no second effect.
    Duplicate { winner_event_id: Uuid },
    /// Existing evidence for the same identifier with different content.
    ContentConflict { winner_event_id: Uuid },
}

impl DedupeOutcome {
    pub const fn is_inserted(self) -> bool {
        matches!(self, Self::Inserted)
    }

    pub const fn winner_event_id(self) -> Option<Uuid> {
        match self {
            Self::Inserted => None,
            Self::Duplicate { winner_event_id } | Self::ContentConflict { winner_event_id } => {
                Some(winner_event_id)
            }
        }
    }

    pub const fn is_content_conflict(self) -> bool {
        matches!(self, Self::ContentConflict { .. })
    }
}

/// Bounded dedupe check/insert and expiry-purge store.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DedupeStore {
    config: DedupeConfig,
}

impl DedupeStore {
    pub const fn new(config: DedupeConfig) -> Self {
        Self { config }
    }

    /// Store configured from the deployment environment.
    pub fn from_env() -> Self {
        Self::new(DedupeConfig::from_env())
    }

    pub const fn config(&self) -> DedupeConfig {
        self.config
    }

    pub const fn window_seconds(&self) -> i64 {
        self.config.window_seconds()
    }

    /// Check the event's dedupe keys and reserve them on first sight inside
    /// `tx`. The caller owns commit/rollback; nothing is written outside the
    /// transaction. Duplicate and content-conflict outcomes create no event or
    /// side effects.
    pub async fn check_and_insert(
        &self,
        tx: &mut PgConnection,
        event: PreparedEvent,
    ) -> Result<DedupeOutcome> {
        self.check_and_insert_keys(
            tx,
            event.event_id,
            event.message_id.as_deref(),
            event.content_version,
            &event.content_hash,
        )
        .await
    }

    /// Key-level variant used by paths that reserve dedupe before resolving
    /// the full event payload (identity calls and read-only prechecks).
    pub async fn check_and_insert_keys(
        &self,
        conn: &mut PgConnection,
        event_id: Uuid,
        message_id: Option<&str>,
        content_version: i16,
        content_hash: &[u8],
    ) -> Result<DedupeOutcome> {
        let inserted: Option<(Uuid,)> = sqlx::query_as(INSERT_DEDUPE_SQL)
            .bind(event_id)
            .bind(message_id)
            .bind(content_version)
            .bind(content_hash)
            .bind(self.config.window_seconds as f64)
            .fetch_optional(&mut *conn)
            .await?;
        if inserted.is_some() {
            return Ok(DedupeOutcome::Inserted);
        }
        // A concurrent transaction may have committed the conflicting row
        // while this statement waited; a fresh statement snapshot sees it.
        match self
            .check_existing(conn, event_id, message_id, content_version, content_hash)
            .await?
        {
            Some(outcome) => Ok(outcome),
            // No row visible in the stale snapshot: stay conservative and
            // never create a second effect.
            None => Ok(DedupeOutcome::Duplicate {
                winner_event_id: event_id,
            }),
        }
    }

    /// Read-only fingerprint lookup matching the dedupe conflict keys.
    pub async fn check_existing(
        &self,
        conn: &mut PgConnection,
        event_id: Uuid,
        message_id: Option<&str>,
        content_version: i16,
        content_hash: &[u8],
    ) -> Result<Option<DedupeOutcome>> {
        let row: Option<(Uuid, Option<i16>, Option<Vec<u8>>)> =
            sqlx::query_as(STORED_FINGERPRINT_SQL)
                .bind(event_id)
                .bind(message_id)
                .fetch_optional(&mut *conn)
                .await?;
        Ok(row.map(|(winner_event_id, version, hash)| {
            classify_fingerprint(
                winner_event_id,
                version,
                hash,
                content_version,
                content_hash,
            )
        }))
    }

    /// Insert a bounded batch of candidate keys in one statement with the
    /// configured expiry window. Returns the number of newly inserted rows.
    pub async fn insert_batch(
        &self,
        conn: &mut PgConnection,
        event_ids: &[Uuid],
        message_ids: &[Option<String>],
        content_versions: &[i16],
        content_hashes: &[Vec<u8>],
    ) -> Result<u64> {
        if event_ids.is_empty() {
            return Ok(0);
        }
        let res = sqlx::query(INSERT_DEDUPE_BATCH_SQL)
            .bind(event_ids.to_vec())
            .bind(message_ids.to_vec())
            .bind(content_versions.to_vec())
            .bind(content_hashes.to_vec())
            .bind(self.config.window_seconds as f64)
            .execute(&mut *conn)
            .await?;
        Ok(res.rows_affected())
    }

    /// Remove at most `purge_batch_rows` expired rows in one bounded
    /// statement. Cleanup runs after `expires_at`; callers that need to drain
    /// repeat until a call returns fewer rows than the configured batch size.
    pub async fn purge_expired(&self, conn: &mut PgConnection) -> Result<u64> {
        let res = sqlx::query(PURGE_DEDUPE_SQL)
            .bind(self.config.purge_batch_rows)
            .execute(&mut *conn)
            .await?;
        Ok(res.rows_affected())
    }
}

fn classify_fingerprint(
    winner_event_id: Uuid,
    stored_version: Option<i16>,
    stored_hash: Option<Vec<u8>>,
    content_version: i16,
    content_hash: &[u8],
) -> DedupeOutcome {
    match (stored_version, stored_hash) {
        // Legacy/pre-migration rows carry no fingerprint: keep their original
        // duplicate behavior. Unknown future versions or inconsistent rows also
        // stay conservative and never create a second effect.
        (Some(version), Some(hash))
            if version == content_version && hash.as_slice() != content_hash =>
        {
            DedupeOutcome::ContentConflict { winner_event_id }
        }
        _ => DedupeOutcome::Duplicate { winner_event_id },
    }
}

const INSERT_DEDUPE_SQL: &str = "\
WITH ts AS (SELECT clock_timestamp() AS now) \
INSERT INTO events.ingest_dedupe \
  (event_id, message_id, content_version, content_hash, received_at, expires_at) \
SELECT $1, $2, $3, $4, ts.now, ts.now + make_interval(secs => $5) \
FROM ts \
ON CONFLICT DO NOTHING \
RETURNING event_id";

const STORED_FINGERPRINT_SQL: &str = "\
SELECT event_id, content_version, content_hash FROM events.ingest_dedupe \
WHERE event_id = $1 OR ($2::text IS NOT NULL AND message_id = $2) \
LIMIT 1";

const INSERT_DEDUPE_BATCH_SQL: &str = "\
WITH ts AS (SELECT clock_timestamp() AS now) \
INSERT INTO events.ingest_dedupe \
  (event_id, message_id, content_version, content_hash, received_at, expires_at) \
SELECT d.event_id, d.message_id, d.content_version, d.content_hash, \
       ts.now, ts.now + make_interval(secs => $5) \
FROM unnest($1::uuid[], $2::text[], $3::smallint[], $4::bytea[]) \
  WITH ORDINALITY AS d(event_id, message_id, content_version, content_hash, ord) \
CROSS JOIN ts \
ORDER BY d.ord \
ON CONFLICT DO NOTHING";

const PURGE_DEDUPE_SQL: &str = "\
DELETE FROM events.ingest_dedupe WHERE event_id IN \
  (SELECT event_id FROM events.ingest_dedupe \
   WHERE expires_at < clock_timestamp() LIMIT $1)";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_defaults_and_bounds_are_enforced() {
        let default = DedupeConfig::default();
        assert_eq!(default.window_seconds(), DEFAULT_DEDUPE_WINDOW_SECONDS);
        assert_eq!(default.window_seconds(), 86_400);
        assert_eq!(default.purge_batch_rows(), DEFAULT_DEDUPE_PURGE_BATCH_ROWS);
        assert!(DedupeConfig::new(MIN_DEDUPE_WINDOW_SECONDS - 1).is_err());
        assert!(DedupeConfig::new(MAX_DEDUPE_WINDOW_SECONDS + 1).is_err());
        assert_eq!(
            DedupeConfig::new(MIN_DEDUPE_WINDOW_SECONDS)
                .ok()
                .map(|config| config.window_seconds()),
            Some(MIN_DEDUPE_WINDOW_SECONDS)
        );
        assert_eq!(
            DedupeConfig::new(MAX_DEDUPE_WINDOW_SECONDS)
                .ok()
                .map(|config| config.window_seconds()),
            Some(MAX_DEDUPE_WINDOW_SECONDS)
        );
        assert!(default.with_purge_batch_rows(0).is_err());
        assert!(default
            .with_purge_batch_rows(MAX_DEDUPE_PURGE_BATCH_ROWS + 1)
            .is_err());
        assert_eq!(
            default
                .with_purge_batch_rows(25)
                .ok()
                .map(|config| config.purge_batch_rows()),
            Some(25)
        );
    }

    #[test]
    fn outcomes_expose_winner_without_creating_effects() {
        let winner = Uuid::from_u128(7);
        assert!(DedupeOutcome::Inserted.is_inserted());
        assert_eq!(DedupeOutcome::Inserted.winner_event_id(), None);
        let duplicate = DedupeOutcome::Duplicate {
            winner_event_id: winner,
        };
        assert_eq!(duplicate.winner_event_id(), Some(winner));
        assert!(!duplicate.is_content_conflict());
        let conflict = DedupeOutcome::ContentConflict {
            winner_event_id: winner,
        };
        assert_eq!(conflict.winner_event_id(), Some(winner));
        assert!(conflict.is_content_conflict());
    }

    #[test]
    fn fingerprint_classification_is_conservative() {
        let winner = Uuid::from_u128(9);
        let hash = [3u8; 32];
        assert_eq!(
            classify_fingerprint(winner, None, None, 1, &hash),
            DedupeOutcome::Duplicate {
                winner_event_id: winner
            }
        );
        assert_eq!(
            classify_fingerprint(winner, Some(1), Some(hash.to_vec()), 1, &hash),
            DedupeOutcome::Duplicate {
                winner_event_id: winner
            }
        );
        assert_eq!(
            classify_fingerprint(winner, Some(1), Some(vec![4u8; 32]), 1, &hash),
            DedupeOutcome::ContentConflict {
                winner_event_id: winner
            }
        );
        assert_eq!(
            classify_fingerprint(winner, Some(2), Some(vec![4u8; 32]), 1, &hash),
            DedupeOutcome::Duplicate {
                winner_event_id: winner
            }
        );
    }
}
