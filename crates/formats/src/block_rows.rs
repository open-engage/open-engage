//! Projected Parquet batch → logical row decoding for hybrid readers.
//!
//! Storage uses this helper so Arrow/Parquet types stay inside `formats`.
//! Column types are validated once when `ProjectedBlockRows` is constructed;
//! key extraction does not decode payload columns, and `get` decodes a row on
//! demand (so corrupt properties only fail when that row is actually read).

use arrow_array::types::{UInt16Type, UInt8Type};
use arrow_array::{
    Array, DictionaryArray, FixedSizeBinaryArray, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use arrow_schema::{DataType, TimeUnit};
use chrono::{DateTime, Utc};
use serde_json::Value;

use crate::event_codec::CodecError;

/// One logical event decoded from a projected block batch. Fields absent from
/// the projected schema are `None`.
#[derive(Debug, Clone, PartialEq)]
pub struct DecodedBlockRow {
    pub event_id: Option<[u8; 16]>,
    pub occurred_at: Option<DateTime<Utc>>,
    pub received_at: Option<DateTime<Utc>>,
    pub event_type: Option<String>,
    pub customer_id: Option<String>,
    pub message_id: Option<String>,
    pub anonymous_id: Option<String>,
    pub source: Option<String>,
    pub properties: Option<Value>,
}

/// Ordering key for a projected row; decodes only `event_id` and `occurred_at`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct ProjectedBlockKey {
    pub occurred_at: DateTime<Utc>,
    pub event_id: [u8; 16],
}

enum DictionaryColumn<'a> {
    U16(&'a DictionaryArray<UInt16Type>),
    U8(&'a DictionaryArray<UInt8Type>),
}

impl<'a> DictionaryColumn<'a> {
    fn string_at(&self, row: usize) -> Result<Option<String>, CodecError> {
        match self {
            Self::U16(dictionary) => dictionary_string_at(dictionary, row, |dictionary| {
                dictionary.keys().value(row) as usize
            }),
            Self::U8(dictionary) => dictionary_string_at(dictionary, row, |dictionary| {
                dictionary.keys().value(row) as usize
            }),
        }
    }
}

/// Type-validated view over one projected record batch.
pub struct ProjectedBlockRows<'a> {
    rows: usize,
    event_ids: Option<&'a FixedSizeBinaryArray>,
    occurred_at: Option<&'a TimestampMicrosecondArray>,
    received_at: Option<&'a TimestampMicrosecondArray>,
    event_type: Option<DictionaryColumn<'a>>,
    customer_id: Option<&'a StringArray>,
    message_id: Option<&'a StringArray>,
    anonymous_id: Option<&'a StringArray>,
    source: Option<DictionaryColumn<'a>>,
    properties: Option<&'a StringArray>,
}

impl std::fmt::Debug for ProjectedBlockRows<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ProjectedBlockRows")
            .field("rows", &self.rows)
            .finish()
    }
}

impl<'a> ProjectedBlockRows<'a> {
    pub fn new(batch: &'a RecordBatch) -> Result<Self, CodecError> {
        let rows = batch.num_rows();
        Ok(Self {
            rows,
            event_ids: optional_fixed_binary(batch, "event_id")?,
            occurred_at: optional_timestamps(batch, "occurred_at")?,
            received_at: optional_timestamps(batch, "received_at")?,
            event_type: optional_dictionary(batch, "event_type")?,
            customer_id: optional_strings(batch, "customer_id")?,
            message_id: optional_strings(batch, "message_id")?,
            anonymous_id: optional_strings(batch, "anonymous_id")?,
            source: optional_dictionary(batch, "source")?,
            properties: optional_strings(batch, "properties")?,
        })
    }

    pub fn len(&self) -> usize {
        self.rows
    }

    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    /// Decode only the ordering key for `row`. Returns `None` when either key
    /// column is absent or null for this row.
    pub fn key(&self, row: usize) -> Result<Option<ProjectedBlockKey>, CodecError> {
        let Some(ids) = self.event_ids else {
            return Ok(None);
        };
        let Some(stamps) = self.occurred_at else {
            return Ok(None);
        };
        if row >= self.rows || ids.is_null(row) || stamps.is_null(row) {
            return Ok(None);
        }
        let event_id: [u8; 16] = ids
            .value(row)
            .try_into()
            .map_err(|_| CodecError::CorruptBlock("event_id column width mismatch"))?;
        let occurred_at = DateTime::<Utc>::from_timestamp_micros(stamps.value(row))
            .ok_or(CodecError::CorruptBlock("timestamp out of range"))?;
        Ok(Some(ProjectedBlockKey {
            occurred_at,
            event_id,
        }))
    }

    /// Decode every projected column for `row`.
    pub fn get(&self, row: usize) -> Result<DecodedBlockRow, CodecError> {
        if row >= self.rows {
            return Err(CodecError::CorruptBlock("row index out of range"));
        }
        let event_id = match self.event_ids {
            Some(values) if !values.is_null(row) => Some(
                values
                    .value(row)
                    .try_into()
                    .map_err(|_| CodecError::CorruptBlock("event_id column width mismatch"))?,
            ),
            _ => None,
        };
        let occurred_at = decode_timestamp_at(self.occurred_at, row)?;
        Ok(DecodedBlockRow {
            event_id,
            occurred_at,
            received_at: decode_timestamp_at(self.received_at, row)?,
            event_type: match &self.event_type {
                Some(column) => column.string_at(row)?,
                None => None,
            },
            customer_id: string_at(self.customer_id, row),
            message_id: string_at(self.message_id, row),
            anonymous_id: string_at(self.anonymous_id, row),
            source: match &self.source {
                Some(column) => column.string_at(row)?,
                None => None,
            },
            properties: match self.properties {
                Some(values) if !values.is_null(row) => Some(
                    open_engage_domain::parse_strict_json(values.value(row).as_bytes()).map_err(
                        |_| {
                            CodecError::CorruptBlock(
                                "properties column is not valid canonical JSON",
                            )
                        },
                    )?,
                ),
                _ => None,
            },
        })
    }
}

/// Decode every row in a projected batch by logical column name.
pub fn decode_block_batch(batch: &RecordBatch) -> Result<Vec<DecodedBlockRow>, CodecError> {
    let projected = ProjectedBlockRows::new(batch)?;
    let mut out = Vec::with_capacity(projected.len());
    for index in 0..projected.len() {
        out.push(projected.get(index)?);
    }
    Ok(out)
}

fn optional_fixed_binary<'a>(
    batch: &'a RecordBatch,
    name: &str,
) -> Result<Option<&'a FixedSizeBinaryArray>, CodecError> {
    let Ok(index) = batch.schema().index_of(name) else {
        return Ok(None);
    };
    let array = batch.column(index);
    if !matches!(array.data_type(), DataType::FixedSizeBinary(16)) {
        return Err(CodecError::InvalidSchema(
            "event_id column has unexpected type",
        ));
    }
    array
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .map(Some)
        .ok_or(CodecError::InvalidSchema(
            "event_id column has unexpected type",
        ))
}

fn optional_timestamps<'a>(
    batch: &'a RecordBatch,
    name: &str,
) -> Result<Option<&'a TimestampMicrosecondArray>, CodecError> {
    let Ok(index) = batch.schema().index_of(name) else {
        return Ok(None);
    };
    let array = batch.column(index);
    if !matches!(
        array.data_type(),
        DataType::Timestamp(TimeUnit::Microsecond, _)
    ) {
        return Err(CodecError::InvalidSchema(
            "timestamp column has unexpected type",
        ));
    }
    array
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .map(Some)
        .ok_or(CodecError::InvalidSchema(
            "timestamp column has unexpected type",
        ))
}

fn optional_strings<'a>(
    batch: &'a RecordBatch,
    name: &str,
) -> Result<Option<&'a StringArray>, CodecError> {
    let Ok(index) = batch.schema().index_of(name) else {
        return Ok(None);
    };
    let array = batch.column(index);
    array
        .as_any()
        .downcast_ref::<StringArray>()
        .map(Some)
        .ok_or(CodecError::InvalidSchema("text column has unexpected type"))
}

fn optional_dictionary<'a>(
    batch: &'a RecordBatch,
    name: &str,
) -> Result<Option<DictionaryColumn<'a>>, CodecError> {
    let Ok(index) = batch.schema().index_of(name) else {
        return Ok(None);
    };
    let array = batch.column(index);
    let DataType::Dictionary(key_type, value_type) = array.data_type() else {
        return Err(CodecError::InvalidSchema(
            "dictionary column has unexpected type",
        ));
    };
    if value_type.as_ref() != &DataType::Utf8 {
        return Err(CodecError::InvalidSchema(
            "dictionary column has unexpected value type",
        ));
    }
    match key_type.as_ref() {
        DataType::UInt16 => array
            .as_any()
            .downcast_ref::<DictionaryArray<UInt16Type>>()
            .map(|array| Some(DictionaryColumn::U16(array)))
            .ok_or(CodecError::InvalidSchema(
                "dictionary column has unexpected key type",
            )),
        DataType::UInt8 => array
            .as_any()
            .downcast_ref::<DictionaryArray<UInt8Type>>()
            .map(|array| Some(DictionaryColumn::U8(array)))
            .ok_or(CodecError::InvalidSchema(
                "dictionary column has unexpected key type",
            )),
        _ => Err(CodecError::InvalidSchema(
            "dictionary column has unexpected key type",
        )),
    }
}

fn decode_timestamp_at(
    values: Option<&TimestampMicrosecondArray>,
    row: usize,
) -> Result<Option<DateTime<Utc>>, CodecError> {
    let Some(values) = values else {
        return Ok(None);
    };
    if values.is_null(row) {
        return Ok(None);
    }
    DateTime::<Utc>::from_timestamp_micros(values.value(row))
        .map(Some)
        .ok_or(CodecError::CorruptBlock("timestamp out of range"))
}

fn string_at(values: Option<&StringArray>, row: usize) -> Option<String> {
    values
        .filter(|values| !values.is_null(row))
        .map(|values| values.value(row).to_string())
}

fn dictionary_string_at<K: arrow_array::types::ArrowDictionaryKeyType>(
    dictionary: &DictionaryArray<K>,
    row: usize,
    key_at: impl FnOnce(&DictionaryArray<K>) -> usize,
) -> Result<Option<String>, CodecError> {
    if dictionary.is_null(row) {
        return Ok(None);
    }
    let key = key_at(dictionary);
    let values = dictionary
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or(CodecError::InvalidSchema(
            "dictionary column has unexpected value type",
        ))?;
    if key >= values.len() {
        return Err(CodecError::CorruptBlock("dictionary key out of range"));
    }
    if values.is_null(key) {
        return Ok(None);
    }
    Ok(Some(values.value(key).to_string()))
}
