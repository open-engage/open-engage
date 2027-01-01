//! SRCH-001 transactional entity search repository.
//!
//! Profile filtering and W1 entity lookups stay in PostgreSQL. The indexed
//! path uses derived `identity.profile_attributes` / `identity.profile_tags`
//! tables plus additive B-tree indexes; optional trigram indexes are only
//! present when `pg_trgm` was installed before migration 0018. The legacy
//! query path remains the default and behavior is preserved via result parity.

use sqlx::PgPool;
use uuid::Uuid;

use crate::dashboard::{hydrate_profiles_page, ProfileFilter, ProfilesPage, LATEST_CONSENT};
use crate::durable::is_retryable_db_error;
use crate::identity::{self, ProfileRow};
use crate::journeys::{self, Journey};
use crate::segments::{self, Segment};
use crate::StorageError;

/// Typed repository error with stable problem codes and explicit retryability.
#[derive(Debug, thiserror::Error)]
pub enum EntitySearchError {
    /// Sanitized database failure: raw driver/server detail is discarded and
    /// only the retryability classification is retained.
    #[error("database error")]
    Db { retryable: bool },
    #[error("invalid {field}: {detail} ({code})")]
    InvalidInput {
        field: &'static str,
        code: &'static str,
        detail: String,
    },
    /// Derived search rows no longer match the canonical profiles. Callers
    /// must surface the failure and rebuild rather than returning partial or
    /// silently empty results.
    #[error("derived search index is stale")]
    StaleDerivedIndex,
}

impl EntitySearchError {
    fn invalid(field: &'static str, code: &'static str, detail: impl Into<String>) -> Self {
        EntitySearchError::InvalidInput {
            field,
            code,
            detail: detail.into(),
        }
    }

    /// Stable machine-readable problem code.
    pub fn code(&self) -> &'static str {
        match self {
            EntitySearchError::Db { .. } => "entity_search.db_error",
            EntitySearchError::InvalidInput { code, .. } => code,
            EntitySearchError::StaleDerivedIndex => "entity_search.stale_derived_index",
        }
    }

    /// Whether retrying the same call later may succeed.
    pub fn retryable(&self) -> bool {
        match self {
            EntitySearchError::Db { retryable } => *retryable,
            EntitySearchError::InvalidInput { .. } | EntitySearchError::StaleDerivedIndex => false,
        }
    }
}

impl From<sqlx::Error> for EntitySearchError {
    fn from(error: sqlx::Error) -> Self {
        EntitySearchError::Db {
            retryable: is_retryable_db_error(&error),
        }
    }
}

impl From<StorageError> for EntitySearchError {
    fn from(error: StorageError) -> Self {
        match error {
            StorageError::Db(error) => EntitySearchError::from(error),
            StorageError::Invalid(_)
            | StorageError::NotFound(_)
            | StorageError::Conflict(_)
            | StorageError::Runtime(_) => {
                EntitySearchError::invalid(
                    "query",
                    "entity_search.invalid_input",
                    "storage dependency returned an invalid state",
                )
            }
        }
    }
}

/// Selects the legacy parity-preserving query path or the indexed path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryMode {
    Legacy,
    Indexed,
}

/// Runtime availability of optional search features.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchCapabilities {
    pub query_mode: QueryMode,
    pub pg_trgm: bool,
    pub trigram_indexes: bool,
    pub derived_index_present: bool,
}

/// Counts of derived rows rebuilt or verified.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DerivedIndexReport {
    pub attribute_rows: i64,
    pub tag_rows: i64,
}

/// Repository for profile search and W1 entity lookups.
#[derive(Clone)]
pub struct EntitySearch {
    pool: PgPool,
    mode: QueryMode,
}

impl EntitySearch {
    /// Build a repository using the `OPENENGAGE_ENTITY_SEARCH_INDEXED` flag.
    /// Only strict truthy values (`1`, `true`, `yes`, `on`) enable the indexed
    /// path; unset or unrecognized values keep the legacy path.
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            mode: mode_from_env(),
        }
    }

    pub fn legacy(pool: PgPool) -> Self {
        Self {
            pool,
            mode: QueryMode::Legacy,
        }
    }

    pub fn indexed(pool: PgPool) -> Self {
        Self {
            pool,
            mode: QueryMode::Indexed,
        }
    }

    pub fn mode(&self) -> QueryMode {
        self.mode
    }

    /// Profile directory filter with the same result/validation contract as
    /// the legacy implementation.
    pub async fn profiles_index(
        &self,
        filter: &ProfileFilter,
    ) -> Result<ProfilesPage, EntitySearchError> {
        if filter.limit < 1 {
            return Err(invalid_limit());
        }
        match self.mode {
            QueryMode::Legacy => crate::dashboard::profiles_index_legacy(&self.pool, filter)
                .await
                .map_err(EntitySearchError::from),
            QueryMode::Indexed => self.profiles_index_indexed(filter).await,
        }
    }

    async fn profiles_index_indexed(
        &self,
        filter: &ProfileFilter,
    ) -> Result<ProfilesPage, EntitySearchError> {
        let attr_keys: Vec<String> = filter.attributes.iter().map(|(k, _)| k.clone()).collect();
        let attr_values: Vec<String> = filter.attributes.iter().map(|(_, v)| v.clone()).collect();
        let distinct_attr_keys = attr_keys
            .iter()
            .collect::<std::collections::HashSet<_>>()
            .len() as i64;
        let (cte_sql, filter_sql) = indexed_sql_parts();
        let rows = sqlx::query(&format!(
            "{cte_sql} SELECT p.user_id, p.status, p.attributes, p.tags, p.merged_into, p.erased_at, \
                    p.first_seen_at, p.last_seen_at, \
                    (SELECT count(*) FROM events.events e WHERE e.user_id = p.user_id) AS event_count \
             {filter_sql} ORDER BY p.last_seen_at DESC, p.user_id ASC LIMIT $8 OFFSET $9"
        ))
        .bind(filter.q.as_deref())
        .bind(filter.status.as_deref())
        .bind(filter.consent_channel.as_deref())
        .bind(filter.consent_purpose.as_deref())
        .bind(filter.consent_status.as_deref())
        .bind(&attr_keys)
        .bind(&attr_values)
        .bind(filter.limit + 1)
        .bind(filter.offset)
        .bind(distinct_attr_keys)
        .bind(&filter.identifier_values)
        .bind(filter.consent_preset.as_deref())
        .fetch_all(&self.pool)
        .await?;
        let (total,) =
            sqlx::query_as::<_, (i64,)>(&format!("{cte_sql} SELECT count(*) {filter_sql}"))
                .bind(filter.q.as_deref())
                .bind(filter.status.as_deref())
                .bind(filter.consent_channel.as_deref())
                .bind(filter.consent_purpose.as_deref())
                .bind(filter.consent_status.as_deref())
                .bind(&attr_keys)
                .bind(&attr_values)
                .bind(filter.limit)
                .bind(filter.offset)
                .bind(distinct_attr_keys)
                .bind(&filter.identifier_values)
                .bind(filter.consent_preset.as_deref())
                .fetch_one(&self.pool)
                .await?;
        hydrate_profiles_page(&self.pool, rows, total, filter.limit)
            .await
            .map_err(EntitySearchError::from)
    }

    /// Explain the indexed profile query without executing it.
    pub async fn explain_profiles_index(
        &self,
        filter: &ProfileFilter,
    ) -> Result<Vec<String>, EntitySearchError> {
        if filter.limit < 1 {
            return Err(invalid_limit());
        }
        let attr_keys: Vec<String> = filter.attributes.iter().map(|(k, _)| k.clone()).collect();
        let attr_values: Vec<String> = filter.attributes.iter().map(|(_, v)| v.clone()).collect();
        let distinct_attr_keys = attr_keys
            .iter()
            .collect::<std::collections::HashSet<_>>()
            .len() as i64;
        let (cte_sql, filter_sql) = indexed_sql_parts();
        let plan = sqlx::query_scalar::<_, String>(&format!(
            "EXPLAIN (FORMAT TEXT) {cte_sql} SELECT p.user_id, p.status, p.attributes, p.tags, \
                    p.merged_into, p.erased_at, p.first_seen_at, p.last_seen_at, \
                    (SELECT count(*) FROM events.events e WHERE e.user_id = p.user_id) AS event_count \
             {filter_sql} ORDER BY p.last_seen_at DESC, p.user_id ASC LIMIT $8 OFFSET $9"
        ))
        .bind(filter.q.as_deref())
        .bind(filter.status.as_deref())
        .bind(filter.consent_channel.as_deref())
        .bind(filter.consent_purpose.as_deref())
        .bind(filter.consent_status.as_deref())
        .bind(&attr_keys)
        .bind(&attr_values)
        .bind(filter.limit + 1)
        .bind(filter.offset)
        .bind(distinct_attr_keys)
        .bind(&filter.identifier_values)
        .bind(filter.consent_preset.as_deref())
        .fetch_all(&self.pool)
        .await?;
        Ok(plan)
    }

    /// W1 profile lookup by canonical user id.
    pub async fn lookup_profile(
        &self,
        user_id: &str,
    ) -> Result<Option<ProfileRow>, EntitySearchError> {
        validate_user_id(user_id)?;
        let mut conn = self.pool.acquire().await?;
        identity::get_profile(&mut conn, user_id)
            .await
            .map_err(EntitySearchError::from)
    }

    /// W1 profile lookup by keyed email hash (32 bytes, never raw email).
    pub async fn lookup_profile_by_email_hash(
        &self,
        email_hash: &[u8],
    ) -> Result<Option<ProfileRow>, EntitySearchError> {
        validate_hash(email_hash)?;
        let sql = format!(
            "SELECT {cols} FROM identity.profiles \
             WHERE email_hash = $1 ORDER BY user_id LIMIT 1",
            cols = identity::PROFILE_COLS
        );
        let row = sqlx::query(&sql)
            .bind(email_hash)
            .fetch_optional(&self.pool)
            .await?;
        match row {
            Some(row) => Ok(Some(identity::map_profile(&row)?)),
            None => Ok(None),
        }
    }

    /// W1 profile lookup by keyed phone hash (32 bytes, never raw phone).
    pub async fn lookup_profile_by_phone_hash(
        &self,
        phone_hash: &[u8],
    ) -> Result<Option<ProfileRow>, EntitySearchError> {
        validate_hash(phone_hash)?;
        let sql = format!(
            "SELECT {cols} FROM identity.profiles \
             WHERE phone_hash = $1 ORDER BY user_id LIMIT 1",
            cols = identity::PROFILE_COLS
        );
        let row = sqlx::query(&sql)
            .bind(phone_hash)
            .fetch_optional(&self.pool)
            .await?;
        match row {
            Some(row) => Ok(Some(identity::map_profile(&row)?)),
            None => Ok(None),
        }
    }

    /// W1 profile lookup by a deterministic identifier (type + value).
    pub async fn lookup_profile_by_identifier(
        &self,
        identifier_type: &str,
        value: &str,
    ) -> Result<Option<ProfileRow>, EntitySearchError> {
        validate_identifier(identifier_type, value)?;
        let row = sqlx::query(
            "SELECT p.user_id, p.pii_ref, p.email_hash, p.phone_hash, p.attributes, \
                    p.status, p.merged_into, p.erased_at, p.first_seen_at, p.last_seen_at, \
                    p.created_at, p.updated_at \
             FROM identity.profiles p \
             JOIN identity.identifiers i ON i.user_id = p.user_id \
             WHERE i.identifier_type = $1 AND i.value = $2 \
             LIMIT 1",
        )
        .bind(identifier_type)
        .bind(value)
        .fetch_optional(&self.pool)
        .await?;
        match row {
            Some(row) => Ok(Some(identity::map_profile(&row)?)),
            None => Ok(None),
        }
    }

    /// W1 segment lookup (deleted segments are treated as absent by storage).
    pub async fn lookup_segment(
        &self,
        segment_id: Uuid,
    ) -> Result<Option<Segment>, EntitySearchError> {
        segments::get_segment(&self.pool, segment_id)
            .await
            .map_err(EntitySearchError::from)
    }

    /// W1 journey lookup.
    pub async fn lookup_journey(
        &self,
        journey_id: Uuid,
    ) -> Result<Option<Journey>, EntitySearchError> {
        journeys::get_journey(&self.pool, journey_id)
            .await
            .map_err(EntitySearchError::from)
    }

    /// Report optional extension/index availability and derived-table presence.
    pub async fn capabilities(&self) -> Result<SearchCapabilities, EntitySearchError> {
        let (pg_trgm, trigram_indexes, derived_index_present): (bool, i64, bool) = sqlx::query_as(
            "SELECT \
                   EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_trgm'), \
                   (SELECT count(*) FROM pg_indexes WHERE schemaname = 'identity' \
                     AND indexname IN ('profiles_user_id_trgm_idx', \
                                       'profiles_attributes_trgm_idx', \
                                       'profile_tags_tag_trgm_idx')), \
                   (to_regclass('identity.profile_attributes') IS NOT NULL \
                     AND to_regclass('identity.profile_tags') IS NOT NULL)",
        )
        .fetch_one(&self.pool)
        .await?;
        Ok(SearchCapabilities {
            query_mode: self.mode,
            pg_trgm,
            trigram_indexes: trigram_indexes == 3,
            derived_index_present,
        })
    }

    /// Verify derived rows exactly match the canonical profiles. Returns the
    /// stable stale-index error on any missing, extra or differing row.
    pub async fn verify_derived_index(&self) -> Result<DerivedIndexReport, EntitySearchError> {
        let (attribute_rows, tag_rows, drift): (i64, i64, bool) = sqlx::query_as(
            "WITH expected_attributes AS ( \
                 SELECT p.user_id, a.key AS attr_key, a.value AS attr_value \
                 FROM identity.profiles p \
                 CROSS JOIN LATERAL jsonb_each_text(p.attributes) AS a(key, value) \
                 WHERE a.value IS NOT NULL \
             ), expected_tags AS ( \
                 SELECT DISTINCT p.user_id, t.tag \
                 FROM identity.profiles p \
                 CROSS JOIN LATERAL unnest(p.tags) AS t(tag) \
                 WHERE t.tag IS NOT NULL \
             ), attribute_delta AS ( \
                 (SELECT user_id, attr_key, attr_value FROM identity.profile_attributes \
                  EXCEPT SELECT user_id, attr_key, attr_value FROM expected_attributes) \
                 UNION ALL \
                 (SELECT user_id, attr_key, attr_value FROM expected_attributes \
                  EXCEPT SELECT user_id, attr_key, attr_value FROM identity.profile_attributes) \
             ), tag_delta AS ( \
                 (SELECT user_id, tag FROM identity.profile_tags \
                  EXCEPT SELECT user_id, tag FROM expected_tags) \
                 UNION ALL \
                 (SELECT user_id, tag FROM expected_tags \
                  EXCEPT SELECT user_id, tag FROM identity.profile_tags) \
             ) \
             SELECT \
               (SELECT count(*) FROM identity.profile_attributes), \
               (SELECT count(*) FROM identity.profile_tags), \
               EXISTS (SELECT 1 FROM attribute_delta) OR EXISTS (SELECT 1 FROM tag_delta)",
        )
        .fetch_one(&self.pool)
        .await?;
        if drift {
            return Err(EntitySearchError::StaleDerivedIndex);
        }
        Ok(DerivedIndexReport {
            attribute_rows,
            tag_rows,
        })
    }

    /// Rebuild derived rows from canonical profiles in one transaction. The
    /// canonical tables are never modified.
    pub async fn rebuild_derived_index(&self) -> Result<DerivedIndexReport, EntitySearchError> {
        let mut tx = self.pool.begin().await?;
        // Serialize rebuilds and block profile writers (whose triggers update
        // the derived tables) so the delete+backfill sees one consistent
        // canonical snapshot. Readers of identity.profiles are not blocked.
        sqlx::query("LOCK TABLE identity.profiles IN SHARE MODE")
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "LOCK TABLE identity.profile_attributes, identity.profile_tags IN EXCLUSIVE MODE",
        )
        .execute(&mut *tx)
        .await?;
        sqlx::query("DELETE FROM identity.profile_attributes")
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "INSERT INTO identity.profile_attributes (user_id, attr_key, attr_value) \
             SELECT p.user_id, a.key, a.value \
             FROM identity.profiles p \
             CROSS JOIN LATERAL jsonb_each_text(p.attributes) AS a(key, value) \
             WHERE a.value IS NOT NULL",
        )
        .execute(&mut *tx)
        .await?;
        sqlx::query("DELETE FROM identity.profile_tags")
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "INSERT INTO identity.profile_tags (user_id, tag) \
             SELECT DISTINCT p.user_id, t.tag \
             FROM identity.profiles p \
             CROSS JOIN LATERAL unnest(p.tags) AS t(tag) \
             WHERE t.tag IS NOT NULL",
        )
        .execute(&mut *tx)
        .await?;
        let (attribute_rows, tag_rows): (i64, i64) = sqlx::query_as(
            "SELECT \
               (SELECT count(*) FROM identity.profile_attributes), \
               (SELECT count(*) FROM identity.profile_tags)",
        )
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(DerivedIndexReport {
            attribute_rows,
            tag_rows,
        })
    }
}

fn mode_from_env() -> QueryMode {
    match std::env::var("OPENENGAGE_ENTITY_SEARCH_INDEXED") {
        Ok(value)
            if matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            ) =>
        {
            QueryMode::Indexed
        }
        _ => QueryMode::Legacy,
    }
}

fn invalid_limit() -> EntitySearchError {
    EntitySearchError::invalid(
        "limit",
        "entity_search.invalid_limit",
        "limit must be positive",
    )
}

fn validate_user_id(user_id: &str) -> Result<(), EntitySearchError> {
    let length = user_id.chars().count();
    if !(1..=128).contains(&length) || user_id.chars().any(char::is_whitespace) {
        return Err(EntitySearchError::invalid(
            "user_id",
            "entity_search.invalid_user_id",
            "user_id must be 1..128 non-whitespace characters",
        ));
    }
    Ok(())
}

fn validate_hash(hash: &[u8]) -> Result<(), EntitySearchError> {
    if hash.len() != 32 {
        return Err(EntitySearchError::invalid(
            "hash",
            "entity_search.invalid_hash",
            "hash must be 32 bytes",
        ));
    }
    Ok(())
}

fn validate_identifier(identifier_type: &str, value: &str) -> Result<(), EntitySearchError> {
    let type_ok = matches!(
        identifier_type,
        "email" | "phone" | "anonymous_id" | "external_id" | "device_id"
    );
    let length = value.chars().count();
    let value_ok = (1..=255).contains(&length);
    let hash_ok = !matches!(identifier_type, "email" | "phone")
        || (value.len() == 64
            && value
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)));
    if !type_ok || !value_ok || !hash_ok {
        return Err(EntitySearchError::invalid(
            "identifier",
            "entity_search.invalid_identifier",
            "identifier must use a known type with a valid value",
        ));
    }
    Ok(())
}

fn indexed_sql_parts() -> (String, String) {
    let cte_sql = "WITH q_matches AS ( \
           SELECT p.user_id FROM identity.profiles p \
            WHERE $1::text IS NOT NULL AND p.user_id ILIKE '%' || $1 || '%' \
           UNION \
           SELECT p.user_id FROM identity.profiles p \
            WHERE $1::text IS NOT NULL AND p.attributes::text ILIKE '%' || $1 || '%' \
           UNION \
           SELECT pt.user_id FROM identity.profile_tags pt \
            WHERE $1::text IS NOT NULL AND pt.tag ILIKE '%' || $1 || '%' \
           UNION \
           SELECT i.user_id FROM identity.identifiers i \
            WHERE $1::text IS NOT NULL AND i.value = ANY($11::text[]) \
         ), attr_matches AS ( \
           SELECT pa.user_id FROM identity.profile_attributes pa \
             JOIN unnest($6::text[], $7::text[]) AS f(k, v) \
               ON pa.attr_key = f.k AND pa.attr_value = f.v \
            WHERE $10 > 0 \
            GROUP BY pa.user_id \
           HAVING count(DISTINCT pa.attr_key) = $10 \
         )"
    .to_string();
    let filter_sql = format!(
        "FROM identity.profiles p \
         WHERE ($1::text IS NULL OR p.user_id IN (SELECT user_id FROM q_matches)) \
           AND ($2::text IS NULL OR p.status = $2) \
           AND (($3::text IS NULL AND $4::text IS NULL AND $5::text IS NULL) OR EXISTS ( \
             SELECT 1 FROM {LATEST_CONSENT} latest \
             WHERE ($3::text IS NULL OR latest.channel = $3) \
               AND ($4::text IS NULL OR latest.purpose = $4) \
               AND ($5::text IS NULL OR latest.status = $5) \
           )) \
           AND ($12::text IS NULL OR \
             ($12 = 'opted-in' \
               AND EXISTS (SELECT 1 FROM {LATEST_CONSENT} l WHERE l.channel = 'email' AND l.status = 'granted') \
               AND EXISTS (SELECT 1 FROM {LATEST_CONSENT} l WHERE l.channel = 'push' AND l.status = 'granted')) \
             OR ($12 = 'email-only' \
               AND EXISTS (SELECT 1 FROM {LATEST_CONSENT} l WHERE l.channel = 'email' AND l.status = 'granted') \
               AND NOT EXISTS (SELECT 1 FROM {LATEST_CONSENT} l WHERE l.channel = 'push' AND l.status = 'granted')) \
             OR ($12 = 'suppressed' AND ( \
               EXISTS (SELECT 1 FROM {LATEST_CONSENT} l WHERE l.status = 'revoked') \
               OR EXISTS (SELECT 1 FROM delivery.suppressions s \
                          JOIN identity.identifiers i ON i.user_id = p.user_id \
                            AND i.identifier_type IN ('email', 'phone') \
                            AND decode(i.value, 'hex') = s.recipient_hash \
                          WHERE s.expires_at IS NULL OR s.expires_at > clock_timestamp())))) \
           AND ($10 = 0 OR p.user_id IN (SELECT user_id FROM attr_matches))",
        LATEST_CONSENT = LATEST_CONSENT
    );
    (cte_sql, filter_sql)
}
