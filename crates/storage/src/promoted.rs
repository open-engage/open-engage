//! FMT-004 promoted property registry repository.

use open_engage_formats::{
    resolve_promoted_schema, validate_promoted_column_name, validate_promoted_event_type,
    PromotedDefError, PromotedPropertyDef, PromotedSchema, PromotedType, MAX_PROMOTED_COLUMNS,
    MAX_PROMOTED_VERSION,
};
use sqlx::PgPool;

use crate::durable::is_retryable_db_error;

/// Maximum definitions returned by a single registry listing call.
pub const MAX_PROMOTED_LIST_LIMIT: u32 = 1_000;

type RawDefinition = (String, String, Vec<String>, String, i32, i32, bool);

/// Typed repository error with stable problem codes and explicit retryability.
#[derive(Debug, thiserror::Error)]
pub enum PromotedError {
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
    #[error("conflict on {field}")]
    Conflict { field: &'static str },
    #[error("not found: {field}")]
    NotFound { field: &'static str },
}

impl PromotedError {
    fn invalid(field: &'static str, code: &'static str, detail: impl Into<String>) -> Self {
        PromotedError::InvalidInput {
            field,
            code,
            detail: detail.into(),
        }
    }

    /// Stable machine-readable problem code.
    pub fn code(&self) -> &'static str {
        match self {
            PromotedError::Db { .. } => "promoted.db_error",
            PromotedError::InvalidInput { code, .. } => code,
            PromotedError::Conflict { .. } => "promoted.conflict",
            PromotedError::NotFound { .. } => "promoted.not_found",
        }
    }

    /// Whether retrying the same call later may succeed.
    pub fn retryable(&self) -> bool {
        match self {
            PromotedError::Db { retryable } => *retryable,
            PromotedError::InvalidInput { .. }
            | PromotedError::Conflict { .. }
            | PromotedError::NotFound { .. } => false,
        }
    }
}

impl From<sqlx::Error> for PromotedError {
    fn from(error: sqlx::Error) -> Self {
        if let sqlx::Error::Database(db) = &error {
            if db.code().as_deref() == Some("23505") {
                let field = match db.constraint() {
                    Some("promoted_properties_event_type_property_path_key") => "property_path",
                    _ => "column_name",
                };
                return PromotedError::Conflict { field };
            }
        }
        PromotedError::Db {
            retryable: is_retryable_db_error(&error),
        }
    }
}

impl From<PromotedDefError> for PromotedError {
    fn from(error: PromotedDefError) -> Self {
        PromotedError::InvalidInput {
            field: error.field(),
            code: error.code(),
            detail: error.to_string(),
        }
    }
}

/// Registry CRUD and resolution over `events.promoted_properties`.
#[derive(Clone)]
pub struct PromotedProperties {
    pool: PgPool,
}

impl PromotedProperties {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Register a validated definition. Duplicate column names, overlapping
    /// active paths, or duplicate `(event_type, property_path)` pairs return a
    /// non-retryable conflict.
    pub async fn register(
        &self,
        definition: &PromotedPropertyDef,
    ) -> Result<PromotedPropertyDef, PromotedError> {
        definition.validate()?;
        let version = i32::try_from(definition.version).map_err(|_| {
            PromotedError::invalid("version", "promoted.invalid_version", "out of range")
        })?;
        let position = i32::try_from(definition.position).map_err(|_| {
            PromotedError::invalid("position", "promoted.invalid_position", "out of range")
        })?;
        let mut tx = self.pool.begin().await?;
        advisory_lock(&mut tx).await?;
        if definition.active
            && has_active_overlap(
                &mut tx,
                &definition.path,
                &definition.event_type,
                &definition.name,
            )
            .await?
        {
            tx.rollback().await?;
            return Err(PromotedError::Conflict {
                field: "property_path",
            });
        }
        let row: RawDefinition = sqlx::query_as(
            "INSERT INTO events.promoted_properties \
               (column_name, event_type, property_path, data_type, version, position, active) \
             VALUES ($1, $2, $3, $4, $5, $6, $7) \
             RETURNING column_name, event_type, property_path, data_type, version, position, active",
        )
        .bind(&definition.name)
        .bind(&definition.event_type)
        .bind(&definition.path)
        .bind(definition.data_type.db_name())
        .bind(version)
        .bind(position)
        .bind(definition.active)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        decode_definition(row)
    }

    /// Activate or deactivate an existing definition. Activation rejects
    /// overlap with other active definitions.
    pub async fn set_active(
        &self,
        name: &str,
        active: bool,
    ) -> Result<PromotedPropertyDef, PromotedError> {
        validate_promoted_column_name(name)?;
        let mut tx = self.pool.begin().await?;
        advisory_lock(&mut tx).await?;
        if active {
            let existing: Option<(String, Vec<String>)> = sqlx::query_as(
                "SELECT event_type, property_path FROM events.promoted_properties \
                 WHERE column_name = $1 FOR UPDATE",
            )
            .bind(name)
            .fetch_optional(&mut *tx)
            .await?;
            let Some((event_type, property_path)) = existing else {
                tx.rollback().await?;
                return Err(PromotedError::NotFound {
                    field: "column_name",
                });
            };
            if has_active_overlap(&mut tx, &property_path, &event_type, name).await? {
                tx.rollback().await?;
                return Err(PromotedError::Conflict {
                    field: "property_path",
                });
            }
        }
        let row: Option<RawDefinition> = sqlx::query_as(
            "UPDATE events.promoted_properties \
             SET active = $2, updated_at = now() \
             WHERE column_name = $1 \
             RETURNING column_name, event_type, property_path, data_type, version, position, active",
        )
        .bind(name)
        .bind(active)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = row else {
            tx.rollback().await?;
            return Err(PromotedError::NotFound {
                field: "column_name",
            });
        };
        tx.commit().await?;
        decode_definition(row)
    }

    /// List registered definitions (active and inactive) in position order.
    pub async fn list(&self, limit: u32) -> Result<Vec<PromotedPropertyDef>, PromotedError> {
        let limit = validate_limit(limit)?;
        let rows: Vec<RawDefinition> = sqlx::query_as(
            "SELECT column_name, event_type, property_path, data_type, version, position, active \
             FROM events.promoted_properties \
             ORDER BY position ASC, column_name ASC, version ASC \
             LIMIT $1",
        )
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(decode_definition).collect()
    }

    /// List definitions applicable to an event type (`*` wildcard plus exact match).
    pub async fn list_for_event_type(
        &self,
        event_type: &str,
        limit: u32,
    ) -> Result<Vec<PromotedPropertyDef>, PromotedError> {
        validate_promoted_event_type(event_type)?;
        let limit = validate_limit(limit)?;
        let rows: Vec<RawDefinition> = sqlx::query_as(
            "SELECT column_name, event_type, property_path, data_type, version, position, active \
             FROM events.promoted_properties \
             WHERE event_type = '*' OR event_type = $1 \
             ORDER BY position ASC, column_name ASC, version ASC \
             LIMIT $2",
        )
        .bind(event_type)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(decode_definition).collect()
    }

    /// Resolve the active promoted schema for an event type at a target version.
    pub async fn resolve_schema(
        &self,
        event_type: &str,
        version: Option<u32>,
    ) -> Result<PromotedSchema, PromotedError> {
        validate_promoted_event_type(event_type)?;
        if version == Some(0) {
            return Ok(PromotedSchema::default());
        }
        if version.is_some_and(|target| target > MAX_PROMOTED_VERSION) {
            return Err(PromotedError::invalid(
                "version",
                "promoted.invalid_version",
                format!("version must be at most {MAX_PROMOTED_VERSION}"),
            ));
        }
        let version_filter = version
            .map(|target| {
                i32::try_from(target).map_err(|_| {
                    PromotedError::invalid("version", "promoted.invalid_version", "out of range")
                })
            })
            .transpose()?;
        let row_limit = i64::try_from(MAX_PROMOTED_COLUMNS + 1).unwrap_or(65);
        let rows: Vec<RawDefinition> = sqlx::query_as(
            "SELECT column_name, event_type, property_path, data_type, version, position, active \
             FROM events.promoted_properties \
             WHERE active AND (event_type = '*' OR event_type = $1) \
               AND ($2::integer IS NULL OR version <= $2) \
             ORDER BY position ASC, column_name ASC \
             LIMIT $3",
        )
        .bind(event_type)
        .bind(version_filter)
        .bind(row_limit)
        .fetch_all(&self.pool)
        .await?;
        let definitions: Vec<PromotedPropertyDef> = rows
            .into_iter()
            .map(decode_definition)
            .collect::<Result<_, _>>()?;
        Ok(resolve_promoted_schema(event_type, &definitions, version)?)
    }
}

async fn advisory_lock(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<(), PromotedError> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('events.promoted_properties', 0))")
        .execute(&mut **tx)
        .await?;
    Ok(())
}

async fn has_active_overlap(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    property_path: &[String],
    event_type: &str,
    exclude_name: &str,
) -> Result<bool, PromotedError> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS ( \
           SELECT 1 FROM events.promoted_properties \
           WHERE property_path = $1 AND active AND column_name <> $2 \
             AND (event_type = '*' OR $3 = '*' OR event_type = $3))",
    )
    .bind(property_path)
    .bind(exclude_name)
    .bind(event_type)
    .fetch_one(&mut **tx)
    .await?)
}

fn validate_limit(limit: u32) -> Result<i64, PromotedError> {
    if !(1..=MAX_PROMOTED_LIST_LIMIT).contains(&limit) {
        return Err(PromotedError::invalid(
            "limit",
            "promoted.invalid_limit",
            format!("limit must be between 1 and {MAX_PROMOTED_LIST_LIMIT}"),
        ));
    }
    Ok(i64::from(limit))
}

fn decode_definition(row: RawDefinition) -> Result<PromotedPropertyDef, PromotedError> {
    let (name, event_type, path, data_type, version, position, active) = row;
    let data_type = PromotedType::from_db_name(&data_type).ok_or_else(|| {
        PromotedError::invalid(
            "data_type",
            "promoted.invalid_data_type",
            "stored promoted type is not supported",
        )
    })?;
    let version = u32::try_from(version).map_err(|_| {
        PromotedError::invalid(
            "version",
            "promoted.invalid_version",
            "stored version out of range",
        )
    })?;
    let position = u32::try_from(position).map_err(|_| {
        PromotedError::invalid(
            "position",
            "promoted.invalid_position",
            "stored position out of range",
        )
    })?;
    Ok(PromotedPropertyDef {
        event_type,
        name,
        path,
        data_type,
        version,
        position,
        active,
    })
}
