//! Promoted property registry definitions and pure schema resolution (FMT-004).

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::block_codec::{PromotedColumn, PromotedSchema, PromotedType};

pub const MAX_PROMOTED_COLUMNS: usize = 64;
pub const MAX_PROMOTED_PATH_DEPTH: usize = 8;
pub const MAX_PROMOTED_PATH_CHARS: usize = 512;
pub const MAX_PROMOTED_PATH_SEGMENT_CHARS: usize = 128;
pub const MAX_PROMOTED_COLUMN_NAME_LEN: usize = 100;
pub const MAX_PROMOTED_EVENT_TYPE_LEN: usize = 100;
pub const MAX_PROMOTED_VERSION: u32 = 1_000_000;
pub const MAX_PROMOTED_POSITION: u32 = 1023;
pub const PROMOTED_EVENT_TYPE_ANY: &str = "*";

/// Typed validation failure for a promoted property definition or registry resolution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("invalid {field}: {code}")]
pub struct PromotedDefError {
    field: &'static str,
    code: &'static str,
}

impl PromotedDefError {
    const fn new(field: &'static str, code: &'static str) -> Self {
        Self { field, code }
    }

    pub const fn field(&self) -> &'static str {
        self.field
    }

    pub const fn code(&self) -> &'static str {
        self.code
    }
}

/// Versioned registry definition for one promoted property column.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PromotedPropertyDef {
    pub event_type: String,
    pub name: String,
    pub path: Vec<String>,
    pub data_type: PromotedType,
    pub version: u32,
    pub position: u32,
    pub active: bool,
}

impl PromotedPropertyDef {
    /// Validate every bound independently of the database.
    pub fn validate(&self) -> Result<(), PromotedDefError> {
        validate_promoted_event_type(&self.event_type)?;
        validate_promoted_column_name(&self.name)?;
        let total_chars: usize = self
            .path
            .iter()
            .map(|segment| segment.chars().count())
            .sum();
        if self.path.is_empty()
            || self.path.len() > MAX_PROMOTED_PATH_DEPTH
            || self.path.iter().any(|segment| {
                segment.is_empty() || segment.chars().count() > MAX_PROMOTED_PATH_SEGMENT_CHARS
            })
            || total_chars > MAX_PROMOTED_PATH_CHARS
        {
            return Err(PromotedDefError::new("path", "promoted.invalid_path"));
        }
        if self.version == 0 || self.version > MAX_PROMOTED_VERSION {
            return Err(PromotedDefError::new("version", "promoted.invalid_version"));
        }
        if self.position > MAX_PROMOTED_POSITION {
            return Err(PromotedDefError::new(
                "position",
                "promoted.invalid_position",
            ));
        }
        Ok(())
    }
}

/// Validate a promoted column name (`promoted_` prefix, lowercase snake case, bounded).
pub fn validate_promoted_column_name(name: &str) -> Result<(), PromotedDefError> {
    let valid = name.len() > "promoted_".len()
        && name.len() <= MAX_PROMOTED_COLUMN_NAME_LEN
        && is_promoted_name(name);
    if !valid {
        return Err(PromotedDefError::new(
            "column_name",
            "promoted.invalid_column_name",
        ));
    }
    Ok(())
}

/// Validate an event type selector (`*` wildcard or lowercase snake case, bounded).
pub fn validate_promoted_event_type(event_type: &str) -> Result<(), PromotedDefError> {
    let valid = event_type == PROMOTED_EVENT_TYPE_ANY
        || (!event_type.is_empty()
            && event_type.len() <= MAX_PROMOTED_EVENT_TYPE_LEN
            && event_type.chars().enumerate().all(|(index, ch)| {
                if index == 0 {
                    ch.is_ascii_lowercase()
                } else {
                    ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_'
                }
            }));
    if !valid {
        return Err(PromotedDefError::new(
            "event_type",
            "promoted.invalid_event_type",
        ));
    }
    Ok(())
}

/// Whether `name` matches the promoted column prefix and character set.
pub(crate) fn is_promoted_name(name: &str) -> bool {
    match name.strip_prefix("promoted_") {
        Some(rest) => {
            !rest.is_empty()
                && rest
                    .chars()
                    .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_')
        }
        None => false,
    }
}

impl PromotedType {
    /// Stable database/registry spelling for the promoted type.
    pub const fn db_name(self) -> &'static str {
        match self {
            PromotedType::Utf8 => "utf8",
            PromotedType::Int64 => "int64",
            PromotedType::Float64 => "float64",
            PromotedType::Bool => "bool",
            PromotedType::TimestampMicrosUtc => "timestamp_micros_utc",
        }
    }

    /// Parse a stable database/registry spelling.
    pub fn from_db_name(name: &str) -> Option<Self> {
        match name {
            "utf8" => Some(PromotedType::Utf8),
            "int64" => Some(PromotedType::Int64),
            "float64" => Some(PromotedType::Float64),
            "bool" => Some(PromotedType::Bool),
            "timestamp_micros_utc" => Some(PromotedType::TimestampMicrosUtc),
            _ => None,
        }
    }
}

/// Resolve the ordered promoted schema for one event type at a target version.
///
/// Active definitions matching `*` or `event_type` and not newer than the
/// target version are ordered by `(position, name)`. `Some(0)` resolves to the
/// empty schema; `None` resolves the latest active definitions.
pub fn resolve_promoted_schema(
    event_type: &str,
    definitions: &[PromotedPropertyDef],
    version: Option<u32>,
) -> Result<PromotedSchema, PromotedDefError> {
    validate_promoted_event_type(event_type)?;
    for definition in definitions {
        definition.validate()?;
    }
    if version.is_some_and(|target| target > MAX_PROMOTED_VERSION) {
        return Err(PromotedDefError::new("version", "promoted.invalid_version"));
    }
    if version == Some(0) {
        return Ok(PromotedSchema::default());
    }
    let mut selected: Vec<&PromotedPropertyDef> = definitions
        .iter()
        .filter(|definition| {
            definition.active
                && (definition.event_type == PROMOTED_EVENT_TYPE_ANY
                    || definition.event_type == event_type)
                && version.is_none_or(|target| definition.version <= target)
        })
        .collect();
    selected.sort_by(|left, right| {
        (left.position, left.name.as_str()).cmp(&(right.position, right.name.as_str()))
    });
    if selected.len() > MAX_PROMOTED_COLUMNS {
        return Err(PromotedDefError::new(
            "columns",
            "promoted.too_many_columns",
        ));
    }
    let mut names = BTreeSet::new();
    let mut paths = BTreeSet::new();
    for definition in &selected {
        if !names.insert(definition.name.as_str()) {
            return Err(PromotedDefError::new(
                "column_name",
                "promoted.duplicate_column",
            ));
        }
        if !paths.insert(definition.path.as_slice()) {
            return Err(PromotedDefError::new("path", "promoted.duplicate_path"));
        }
    }
    let latest = selected
        .iter()
        .map(|definition| definition.version)
        .max()
        .unwrap_or(0);
    let columns = selected
        .into_iter()
        .map(|definition| PromotedColumn {
            name: definition.name.clone(),
            path: definition.path.clone(),
            data_type: definition.data_type,
        })
        .collect();
    Ok(PromotedSchema {
        version: version.unwrap_or(latest),
        columns,
    })
}
