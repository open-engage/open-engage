//! Deterministic canonical JSON and content hashing (ADR-002).

use std::fmt;

use serde::de::{self, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Number, Value};

/// Maximum canonical properties size (32 KiB).
const MAX_PROPERTIES_BYTES: usize = 32 * 1024;
/// Maximum nesting depth for properties containers.
const MAX_PROPERTIES_DEPTH: usize = 8;
/// Maximum entries in a properties array.
const MAX_PROPERTIES_ARRAY_LEN: usize = 1_000;
/// Maximum key length in UTF-8 characters.
const MAX_PROPERTIES_KEY_CHARS: usize = 128;
/// Safety cap for generic canonicalization of caller-supplied values.
const MAX_CANONICAL_DEPTH: usize = 128;

/// Typed canonicalization/decode error with stable problem codes.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CanonicalError {
    #[error("duplicate key in JSON object")]
    DuplicateKey,
    #[error("invalid JSON: {0}")]
    InvalidJson(String),
    #[error("properties must be a JSON object")]
    NotObject,
    #[error("properties nesting depth exceeds maximum of {max}")]
    DepthExceeded { max: usize },
    #[error("properties array exceeds maximum of {max} entries")]
    ArrayTooLong { max: usize },
    #[error("properties key exceeds maximum of {max} characters")]
    KeyTooLong { max: usize },
    #[error("properties exceed maximum of {max} bytes")]
    TooLarge { max: usize },
    #[error("non-finite number is not valid canonical JSON")]
    NonFiniteNumber,
    #[error("number is not representable as canonical JSON")]
    UnsupportedNumber,
}

impl CanonicalError {
    /// Stable problem-detail code for HTTP/error mapping.
    pub fn code(&self) -> &'static str {
        match self {
            CanonicalError::DuplicateKey => "duplicate_key",
            CanonicalError::TooLarge { .. } => "payload_too_large",
            _ => "validation_failed",
        }
    }
}

/// Canonical JSON bytes (UTF-8, sorted keys, no insignificant whitespace).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CanonicalJson(String);

/// Strictly parse JSON bytes, rejecting duplicate object keys at any depth.
pub fn parse_strict_json(bytes: &[u8]) -> Result<Value, CanonicalError> {
    let value: StrictValue = serde_json::from_slice(bytes).map_err(|error| {
        if error.to_string().contains("duplicate key") {
            CanonicalError::DuplicateKey
        } else {
            CanonicalError::InvalidJson(error.to_string())
        }
    })?;
    Ok(value.into_value())
}

impl CanonicalJson {
    /// Strictly parse JSON text, rejecting duplicate keys, and validate properties bounds.
    pub fn parse_json(text: &str) -> Result<Self, CanonicalError> {
        Self::from_properties(&parse_strict_json(text.as_bytes())?)
    }

    /// Validate and canonicalize event properties.
    pub fn from_properties(value: &Value) -> Result<Self, CanonicalError> {
        let Value::Object(map) = value else {
            return Err(CanonicalError::NotObject);
        };
        check_properties_object(map, 1)?;
        let canonical = canonicalize(value)?;
        if canonical.as_bytes().len() > MAX_PROPERTIES_BYTES {
            return Err(CanonicalError::TooLarge {
                max: MAX_PROPERTIES_BYTES,
            });
        }
        Ok(canonical)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn as_bytes(&self) -> &[u8] {
        self.0.as_bytes()
    }
}

impl fmt::Display for CanonicalJson {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Serialize for CanonicalJson {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let raw = serde_json::value::RawValue::from_string(self.0.clone())
            .map_err(serde::ser::Error::custom)?;
        raw.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for CanonicalJson {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = StrictValue::deserialize(deserializer)?;
        CanonicalJson::from_properties(&value.into_value()).map_err(de::Error::custom)
    }
}

/// Canonicalize any JSON value (UTF-8 sorted keys, normalized numbers/escapes).
pub fn canonicalize(value: &Value) -> Result<CanonicalJson, CanonicalError> {
    let mut out = String::new();
    write_canonical(value, &mut out, 1)?;
    Ok(CanonicalJson(out))
}

fn check_properties_object(map: &Map<String, Value>, depth: usize) -> Result<(), CanonicalError> {
    if depth > MAX_PROPERTIES_DEPTH {
        return Err(CanonicalError::DepthExceeded {
            max: MAX_PROPERTIES_DEPTH,
        });
    }
    for (key, value) in map {
        if key.chars().count() > MAX_PROPERTIES_KEY_CHARS {
            return Err(CanonicalError::KeyTooLong {
                max: MAX_PROPERTIES_KEY_CHARS,
            });
        }
        check_properties_value(value, depth + 1)?;
    }
    Ok(())
}

fn check_properties_value(value: &Value, depth: usize) -> Result<(), CanonicalError> {
    match value {
        Value::Object(map) => check_properties_object(map, depth),
        Value::Array(items) => {
            if depth > MAX_PROPERTIES_DEPTH {
                return Err(CanonicalError::DepthExceeded {
                    max: MAX_PROPERTIES_DEPTH,
                });
            }
            if items.len() > MAX_PROPERTIES_ARRAY_LEN {
                return Err(CanonicalError::ArrayTooLong {
                    max: MAX_PROPERTIES_ARRAY_LEN,
                });
            }
            for item in items {
                check_properties_value(item, depth + 1)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn write_canonical(value: &Value, out: &mut String, depth: usize) -> Result<(), CanonicalError> {
    if depth > MAX_CANONICAL_DEPTH {
        return Err(CanonicalError::DepthExceeded {
            max: MAX_CANONICAL_DEPTH,
        });
    }
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(true) => out.push_str("true"),
        Value::Bool(false) => out.push_str("false"),
        Value::Number(number) => write_number(number, out)?,
        Value::String(text) => write_string(text, out),
        Value::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_canonical(item, out, depth + 1)?;
            }
            out.push(']');
        }
        Value::Object(map) => {
            let mut entries: Vec<(&String, &Value)> = map.iter().collect();
            entries.sort_by(|(a, _), (b, _)| a.as_bytes().cmp(b.as_bytes()));
            out.push('{');
            for (index, (key, item)) in entries.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_string(key, out);
                out.push(':');
                write_canonical(item, out, depth + 1)?;
            }
            out.push('}');
        }
    }
    Ok(())
}

fn write_number(number: &Number, out: &mut String) -> Result<(), CanonicalError> {
    if let Some(value) = number.as_i64() {
        out.push_str(&value.to_string());
        return Ok(());
    }
    if let Some(value) = number.as_u64() {
        out.push_str(&value.to_string());
        return Ok(());
    }
    let Some(value) = number.as_f64() else {
        return Err(CanonicalError::UnsupportedNumber);
    };
    if !value.is_finite() {
        return Err(CanonicalError::NonFiniteNumber);
    }
    if value == 0.0 {
        // Normalizes both 0.0 and -0.0.
        out.push('0');
        return Ok(());
    }
    // Exact integer decimals only in the interoperable range; larger finite floats use
    // shortest round-trip scientific form so decoders can recover the same f64.
    if value.fract() == 0.0 && value.abs() < 1e21 {
        out.push_str(&format!("{value:.0}"));
        return Ok(());
    }
    out.push_str(&number.to_string());
    Ok(())
}

fn write_string(text: &str, out: &mut String) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.push('"');
    for ch in text.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let code = c as u32;
                out.push_str("\\u00");
                out.push(HEX[((code >> 4) & 0xf) as usize] as char);
                out.push(HEX[(code & 0xf) as usize] as char);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

/// Strict JSON value decode that rejects duplicate object keys.
pub(crate) struct StrictValue(Value);

impl StrictValue {
    pub(crate) fn into_value(self) -> Value {
        self.0
    }
}

impl<'de> Deserialize<'de> for StrictValue {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct StrictVisitor;

        impl<'de> Visitor<'de> for StrictVisitor {
            type Value = StrictValue;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("any valid JSON value")
            }

            fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E> {
                Ok(StrictValue(Value::Bool(value)))
            }

            fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E> {
                Ok(StrictValue(Value::Number(value.into())))
            }

            fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E> {
                Ok(StrictValue(Value::Number(value.into())))
            }

            fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Number::from_f64(value)
                    .map(|number| StrictValue(Value::Number(number)))
                    .ok_or_else(|| E::custom("non-finite number"))
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E> {
                Ok(StrictValue(Value::String(value.to_owned())))
            }

            fn visit_string<E>(self, value: String) -> Result<Self::Value, E> {
                Ok(StrictValue(Value::String(value)))
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(StrictValue(Value::Null))
            }

            fn visit_none<E>(self) -> Result<Self::Value, E> {
                Ok(StrictValue(Value::Null))
            }

            fn visit_some<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
            where
                D: Deserializer<'de>,
            {
                StrictValue::deserialize(deserializer)
            }

            fn visit_seq<A>(self, mut access: A) -> Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let mut items = Vec::new();
                while let Some(item) = access.next_element::<StrictValue>()? {
                    items.push(item.0);
                }
                Ok(StrictValue(Value::Array(items)))
            }

            fn visit_map<A>(self, mut access: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut map = Map::new();
                while let Some(key) = access.next_key::<String>()? {
                    if map.contains_key(&key) {
                        return Err(de::Error::custom("duplicate key in object"));
                    }
                    let value = access.next_value::<StrictValue>()?;
                    map.insert(key, value.0);
                }
                Ok(StrictValue(Value::Object(map)))
            }
        }

        deserializer.deserialize_any(StrictVisitor)
    }
}
