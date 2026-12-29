use serde::Deserialize;
use serde_json::Value;

use crate::import_engine::{
    DEFAULT_MAX_LINE_BYTES, DEFAULT_MAX_ROW_BYTES, MAX_LINE_BYTES_CAP, MAX_ROW_BYTES_CAP,
};

// ---------------------------------------------------------------------------
// Mapping DSL v1 (serde, deny unknown fields at every level)
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Dsl {
    pub dsl_version: Option<i64>,
    pub name: Option<String>,
    pub provider: Option<String>,
    pub source: SourceCfg,
    pub profile: Option<ProfileCfg>,
    pub events: Option<EventsCfg>,
    pub dedupe: Option<DedupeCfg>,
    pub chunking: Option<ChunkingCfg>,
    pub error_handling: Option<ErrorHandlingCfg>,
    pub parity: Option<ParityCfg>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceCfg {
    pub format: String,
    pub encoding: Option<String>,
    pub max_row_bytes: Option<u64>,
    pub csv: Option<CsvCfg>,
    pub ndjson: Option<NdjsonCfg>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct CsvCfg {
    pub delimiter: Option<String>,
    pub quote: Option<String>,
    pub escape: Option<String>,
    pub header: Option<bool>,
    pub columns: Option<Vec<String>>,
    pub skip_rows: Option<u64>,
    pub null_values: Option<Vec<String>>,
    pub trim_headers: Option<bool>,
    pub strict_columns: Option<bool>,
}

impl CsvCfg {
    pub fn delimiter_byte(&self) -> u8 {
        self.delimiter
            .as_deref()
            .and_then(|s| s.as_bytes().first().copied())
            .unwrap_or(b',')
    }
    pub fn quote_byte(&self) -> u8 {
        self.quote
            .as_deref()
            .and_then(|s| s.as_bytes().first().copied())
            .unwrap_or(b'"')
    }
    pub fn header(&self) -> bool {
        self.header.unwrap_or(true)
    }
    pub fn trim_headers(&self) -> bool {
        self.trim_headers.unwrap_or(true)
    }
    pub fn strict_columns(&self) -> bool {
        self.strict_columns.unwrap_or(false)
    }
    pub fn skip_rows(&self) -> u64 {
        self.skip_rows.unwrap_or(0)
    }
    pub fn null_values(&self) -> Vec<String> {
        self.null_values
            .clone()
            .unwrap_or_else(|| vec!["".into(), "NULL".into(), "null".into()])
    }
}

#[derive(Debug, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct NdjsonCfg {
    pub max_line_bytes: Option<u64>,
    pub skip_blank_lines: Option<bool>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProfileCfg {
    pub enabled: Option<bool>,
    pub identifiers: Option<Vec<IdentifierSpec>>,
    pub consents: Option<Vec<ConsentSpec>>,
    pub attributes: Option<std::collections::BTreeMap<String, AttrSpec>>,
    pub attributes_from: Option<Vec<AttributesFromSpec>>,
    pub pii_paths: Option<Vec<String>>,
    pub on_error: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConsentSpec {
    pub channel: String,
    #[serde(default)]
    pub purpose: Option<String>,
    pub from: Value,
    #[serde(default)]
    pub occurred_at: Option<Value>,
    #[serde(default)]
    pub granted_values: Option<Vec<String>>,
    #[serde(default)]
    pub denied_values: Option<Vec<String>>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IdentifierSpec {
    #[serde(rename = "type")]
    pub type_: String,
    pub from: Value,
    pub required: Option<bool>,
    pub transforms: Option<Vec<Value>>,
    pub default: Option<Value>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AttrSpec {
    #[serde(default)]
    pub from: Option<Value>,
    #[serde(rename = "type", default)]
    pub type_: Option<String>,
    #[serde(default)]
    pub transforms: Option<Vec<Value>>,
    #[serde(default)]
    pub default: Option<Value>,
    #[serde(default)]
    pub max_length: Option<u64>,
    #[serde(default)]
    pub pii: Option<bool>,
    #[serde(default)]
    pub write_null: Option<bool>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AttributesFromSpec {
    pub from: Value,
    #[serde(default)]
    pub exclude: Option<Vec<String>>,
    #[serde(default)]
    pub rename: Option<std::collections::BTreeMap<String, String>>,
    #[serde(default)]
    pub key_transform: Option<String>,
    #[serde(default)]
    pub pii: Option<Vec<String>>,
    #[serde(default)]
    pub max_length: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EventsCfg {
    pub enabled: Option<bool>,
    pub mode: Option<String>,
    pub array_path: Option<String>,
    pub name: Option<NameSpec>,
    pub filter: Option<FilterSpec>,
    pub occurred_at: Option<OccurredSpec>,
    pub properties: Option<PropertiesSpec>,
    pub on_error: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NameSpec {
    #[serde(default)]
    pub from: Option<Value>,
    #[serde(default)]
    pub map: Option<std::collections::BTreeMap<String, String>>,
    #[serde(default)]
    pub default: Option<String>,
    #[serde(default)]
    pub on_unmapped: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FilterSpec {
    #[serde(default)]
    pub include: Option<Vec<String>>,
    #[serde(default)]
    pub exclude: Option<Vec<String>>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OccurredSpec {
    #[serde(default)]
    pub from: Option<Value>,
    #[serde(default)]
    pub formats: Option<Vec<String>>,
    #[serde(default)]
    pub pattern: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PropertiesSpec {
    #[serde(default)]
    pub from: Option<String>,
    #[serde(default)]
    pub include: Option<Vec<String>>,
    #[serde(default)]
    pub exclude: Option<Vec<String>>,
    #[serde(default)]
    pub rename: Option<std::collections::BTreeMap<String, String>>,
    #[serde(default)]
    pub map: Option<std::collections::BTreeMap<String, AttrSpec>>,
    #[serde(default)]
    pub max_bytes: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DedupeCfg {
    pub mode: Option<String>,
    pub from: Option<String>,
    pub fields: Option<Vec<String>>,
    pub namespace: Option<String>,
    pub allow_non_idempotent: Option<bool>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChunkingCfg {
    pub rows_per_batch: Option<u64>,
    pub rows_per_chunk: Option<u64>,
    pub max_rows: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ErrorHandlingCfg {
    pub on_error: Option<String>,
    pub max_errors: Option<u64>,
    pub max_error_rate: Option<f64>,
    pub quarantine_raw_truncate_bytes: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParityCfg {
    pub sample_size: Option<u64>,
    pub max_error_rate: Option<f64>,
    pub expected: Option<ExpectedCfg>,
    pub max_sample_missing: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExpectedCfg {
    pub rows: Option<i64>,
    pub profiles: Option<i64>,
    pub events: Option<i64>,
}

#[derive(Debug)]
pub struct Mapping {
    pub raw: Value,
    pub dsl: Dsl,
}

impl Mapping {
    pub fn profile_enabled(&self) -> bool {
        match &self.dsl.profile {
            Some(p) => p.enabled.unwrap_or(true),
            None => false,
        }
    }
    pub fn events_enabled(&self) -> bool {
        match &self.dsl.events {
            Some(e) => e.enabled.unwrap_or(true),
            None => false,
        }
    }
    pub fn provider(&self) -> &str {
        self.dsl.provider.as_deref().unwrap_or("generic")
    }
    pub fn rows_per_batch(&self) -> usize {
        let v = self
            .dsl
            .chunking
            .as_ref()
            .and_then(|c| c.rows_per_batch)
            .unwrap_or(500);
        let v = if self.events_enabled() {
            v.clamp(50, 500)
        } else {
            v.clamp(1, 500)
        };
        v as usize
    }
    pub fn max_rows(&self) -> i64 {
        self.dsl
            .chunking
            .as_ref()
            .and_then(|c| c.max_rows)
            .unwrap_or(50_000_000) as i64
    }
    pub fn global_on_error(&self) -> String {
        self.dsl
            .error_handling
            .as_ref()
            .and_then(|e| e.on_error.clone())
            .unwrap_or_else(|| "quarantine".to_string())
    }
    pub fn truncate_bytes(&self) -> usize {
        self.dsl
            .error_handling
            .as_ref()
            .and_then(|e| e.quarantine_raw_truncate_bytes)
            .unwrap_or(512) as usize
    }
    pub fn sample_size(&self) -> usize {
        self.dsl
            .parity
            .as_ref()
            .and_then(|p| p.sample_size)
            .unwrap_or(100) as usize
    }
    pub fn max_row_bytes(&self) -> usize {
        let csv_cap = self
            .dsl
            .source
            .max_row_bytes
            .unwrap_or(DEFAULT_MAX_ROW_BYTES);
        let nd = self
            .dsl
            .source
            .ndjson
            .as_ref()
            .and_then(|n| n.max_line_bytes)
            .unwrap_or(DEFAULT_MAX_LINE_BYTES);
        if self.dsl.source.format == "ndjson" {
            (nd as usize).min(MAX_LINE_BYTES_CAP as usize)
        } else {
            (csv_cap as usize).min(MAX_ROW_BYTES_CAP as usize).max(1024)
        }
    }
    pub fn dedupe_namespace(&self) -> String {
        if let Some(ns) = self.dsl.dedupe.as_ref().and_then(|d| d.namespace.clone()) {
            return ns;
        }
        let p = self.provider();
        if p == "generic" {
            "import".to_string()
        } else {
            p.to_string()
        }
    }
}
