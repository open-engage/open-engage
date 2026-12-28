//! Import/migration engine (CARD-009, spec `03-migration-and-import.md`).
//!
//! Streaming CSV/NDJSON importer behind `POST /v1/imports` + the
//! `import.batch` worker job. Highlights / seams for the orchestrator:
//!
//! - Identity writes go through W2-A's `crate::identity::resolve` (landed
//!   concurrently) with `IdentityKeys` built from `Config`. Event writes use
//!   `open_engage_storage::imports::insert_import_event` because
//!   `ingestion::ingest_batch` owns its own pool transaction + rate limiting
//!   and cannot join the import batch transaction (checkpoint atomicity);
//!   switch to a shared tx-scoped event store when one is exposed.
//! - With `suppress_triggers=false` events still only get dirty-user marks
//!   here; journey signalling stays with the journey runtime (implemented
//!   in `crate::journeys`).
//! - CSV record boundaries are found by a bounded byte scanner (exact byte
//!   offsets for checkpoints/resume, oversize rows discarded in place);
//!   each bounded record is then parsed with the `csv` crate.
//! - Value paths implement `$`, dot children, `$[n]`, `$['key']`/`$["key"]`,
//!   and `$__row_variables` (03 §5.2). No wildcards/filters/slices.
//! - `regex_replace` has no regex crate available (Cargo lock has none and
//!   manifests are frozen): literal patterns only, metachar patterns fail
//!   per-row with `import_map_transform_failed`. Upgrade when `regex` lands.
//! - Audit rows are written via `storage::imports::insert_audit` (hash chain
//!   computed in SQL); coordinate with the security worker (W5) if it lands
//!   a shared helper — the chain formula follows `02-database-schema.sql`.

#[path = "import_presets.rs"]
pub mod presets;

use std::collections::{HashMap, HashSet};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use chrono::{DateTime, NaiveDate, NaiveDateTime, SecondsFormat, Utc};
use serde::Deserialize;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use sqlx::{Acquire, PgPool};
use uuid::Uuid;

use open_engage_contracts::Config;
use open_engage_storage::imports as db;
use open_engage_storage::imports::{CounterDelta, ImportFile, ImportJob};

use crate::identity::{self, IdentKind, IdentifierInput, IdentityKeys};

pub const MAX_FILE_BYTES: i64 = 2 * 1024 * 1024 * 1024;
pub const MAX_TOTAL_BYTES_PER_JOB: i64 = 10 * 1024 * 1024 * 1024;
pub const MAX_FILES_PER_JOB: usize = 20;
pub const MAX_ROWS_PER_JOB: i64 = 50_000_000;
pub const MAX_MAPPING_BYTES: usize = 1_048_576;
pub const MAX_CONCURRENT_IMPORTS: i64 = 2;
pub const DEFAULT_SAMPLE_ROWS: i64 = 1_000;
pub const MAX_SAMPLE_ROWS: i64 = 10_000;
pub const DEFAULT_MAX_ROW_BYTES: u64 = 262_144;
pub const MAX_ROW_BYTES_CAP: u64 = 1_048_576;
pub const DEFAULT_MAX_LINE_BYTES: u64 = 1_048_576;
pub const MAX_LINE_BYTES_CAP: u64 = 5_242_880;

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, serde::Serialize)]
pub struct FieldProblem {
    pub field: String,
    pub code: String,
    pub message: String,
}

#[derive(Debug)]
pub struct ImportError {
    pub status: u16,
    pub code: String,
    pub detail: String,
    pub errors: Vec<FieldProblem>,
}

impl ImportError {
    pub fn new(status: u16, code: &str, detail: &str) -> Self {
        ImportError {
            status,
            code: code.to_string(),
            detail: detail.to_string(),
            errors: Vec::new(),
        }
    }
    pub fn with_errors(mut self, errors: Vec<FieldProblem>) -> Self {
        self.errors = errors;
        self
    }
    fn problem(status: u16, code: &str, field: &str, message: &str) -> Self {
        ImportError {
            status,
            code: code.to_string(),
            detail: message.to_string(),
            errors: vec![FieldProblem {
                field: field.to_string(),
                code: code.to_string(),
                message: message.to_string(),
            }],
        }
    }
}

impl std::fmt::Display for ImportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} ({}): {}", self.code, self.status, self.detail)
    }
}
impl std::error::Error for ImportError {}

pub type IResult<T> = Result<T, ImportError>;

impl From<open_engage_storage::StorageError> for ImportError {
    fn from(e: open_engage_storage::StorageError) -> Self {
        ImportError::new(500, "internal_error", &e.to_string())
    }
}
impl From<sqlx::Error> for ImportError {
    fn from(e: sqlx::Error) -> Self {
        ImportError::new(500, "internal_error", &e.to_string())
    }
}

#[derive(Debug, Clone)]
pub struct RowErr {
    pub code: String,
    pub field: String,
    pub message: String,
    /// Section-level `on_error` override active when the error arose.
    pub on_error: Option<String>,
}

impl RowErr {
    fn new(code: &str, field: &str, message: &str) -> Self {
        RowErr {
            code: code.to_string(),
            field: field.to_string(),
            message: message.to_string(),
            on_error: None,
        }
    }
    fn with_on_error(mut self, on_error: Option<String>) -> Self {
        self.on_error = on_error;
        self
    }
}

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
    pub attributes: Option<std::collections::BTreeMap<String, AttrSpec>>,
    pub attributes_from: Option<Vec<AttributesFromSpec>>,
    pub pii_paths: Option<Vec<String>>,
    pub on_error: Option<String>,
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

// ---------------------------------------------------------------------------
// Paths (03 §5.2 subset)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub enum Segment {
    Key(String),
    Index(usize),
}

#[derive(Debug, Clone, PartialEq)]
pub enum PathExpr {
    Root,
    Var(String),
    Segments(Vec<Segment>),
}

pub fn parse_path(input: &str) -> Result<PathExpr, String> {
    let s = input.trim();
    if s == "$" {
        return Ok(PathExpr::Root);
    }
    if let Some(var) = s.strip_prefix("$__") {
        const VARS: &[&str] = &[
            "file_index",
            "file_name",
            "file_sha256",
            "row_number",
            "byte_offset",
            "item_index",
        ];
        if VARS.contains(&var) && var.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return Ok(PathExpr::Var(var.to_string()));
        }
        return Err(format!("unknown row variable ${var}"));
    }
    let rest = s
        .strip_prefix('$')
        .ok_or_else(|| "path must start with $".to_string())?;
    if rest.is_empty() {
        return Ok(PathExpr::Root);
    }
    let bytes = rest.as_bytes();
    let mut i = 0usize;
    let mut segs = Vec::new();
    while i < bytes.len() {
        match bytes[i] {
            b'.' => {
                i += 1;
                let start = i;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                if start == i {
                    return Err("empty path segment".into());
                }
                let name = &rest[start..i];
                let first = name.chars().next().unwrap_or(' ');
                if !(first.is_ascii_alphabetic() || first == '_') {
                    return Err("invalid path segment".into());
                }
                segs.push(Segment::Key(name.to_string()));
            }
            b'[' => {
                i += 1;
                if i >= bytes.len() {
                    return Err("unterminated bracket".into());
                }
                if bytes[i] == b'\'' || bytes[i] == b'"' {
                    let quote = bytes[i];
                    i += 1;
                    let mut key = String::new();
                    let mut closed = false;
                    while i < bytes.len() {
                        let c = rest[i..].chars().next().unwrap_or(' ');
                        if c == '\\' && i + 1 < bytes.len() {
                            let n = rest[i + 1..].chars().next().unwrap_or(' ');
                            if n == '\'' || n == '"' || n == '\\' {
                                key.push(n);
                                i += 1 + n.len_utf8();
                                continue;
                            }
                            key.push(c);
                            i += 1;
                            continue;
                        }
                        if bytes[i] == quote {
                            closed = true;
                            i += 1;
                            break;
                        }
                        key.push(c);
                        i += c.len_utf8();
                    }
                    if !closed || i >= bytes.len() || bytes[i] != b']' {
                        return Err("unterminated bracket key".into());
                    }
                    i += 1;
                    segs.push(Segment::Key(key));
                } else {
                    let start = i;
                    while i < bytes.len() && bytes[i].is_ascii_digit() {
                        i += 1;
                    }
                    if start == i || i >= bytes.len() || bytes[i] != b']' {
                        return Err(
                            "invalid array index (wildcards/slices/filters unsupported)".into()
                        );
                    }
                    let n: usize = rest[start..i]
                        .parse()
                        .map_err(|_| "array index out of range".to_string())?;
                    i += 1;
                    segs.push(Segment::Index(n));
                }
            }
            _ => return Err("invalid path syntax".into()),
        }
    }
    Ok(PathExpr::Segments(segs))
}

#[derive(Debug, Clone, Default)]
pub struct RowVars {
    pub file_index: i64,
    pub file_name: String,
    pub file_sha256: String,
    pub row_number: i64,
    pub byte_offset: i64,
    pub item_index: Option<i64>,
}

pub fn resolve_path(path: &PathExpr, root: &Value, vars: &RowVars) -> Value {
    match path {
        PathExpr::Root => root.clone(),
        PathExpr::Var(name) => match name.as_str() {
            "file_index" => Value::Number(vars.file_index.into()),
            "file_name" => Value::String(vars.file_name.clone()),
            "file_sha256" => Value::String(vars.file_sha256.clone()),
            "row_number" => Value::Number(vars.row_number.into()),
            "byte_offset" => Value::Number(vars.byte_offset.into()),
            "item_index" => vars
                .item_index
                .map(|v| Value::Number(v.into()))
                .unwrap_or(Value::Null),
            _ => Value::Null,
        },
        PathExpr::Segments(segs) => {
            let mut cur = root;
            for seg in segs {
                match seg {
                    Segment::Key(k) => match cur.get(k.as_str()) {
                        Some(v) => cur = v,
                        None => return Value::Null,
                    },
                    Segment::Index(n) => match cur.get(*n) {
                        Some(v) => cur = v,
                        None => return Value::Null,
                    },
                }
            }
            cur.clone()
        }
    }
}

/// First key segment of a path (for PII top-level key extraction), if any.
pub fn path_top_key(path: &PathExpr) -> Option<String> {
    match path {
        PathExpr::Segments(segs) => segs.iter().find_map(|s| match s {
            Segment::Key(k) => Some(k.clone()),
            Segment::Index(_) => None,
        }),
        _ => None,
    }
}

pub fn glob_match(pattern: &str, value: &str) -> bool {
    // `*` matches any sequence; iterative two-pointer glob.
    let p: Vec<char> = pattern.chars().collect();
    let v: Vec<char> = value.chars().collect();
    let (mut pi, mut vi) = (0usize, 0usize);
    let (mut star, mut retry) = (usize::MAX, 0usize);
    while vi < v.len() {
        if pi < p.len() && p[pi] == '*' {
            star = pi;
            retry = vi;
            pi += 1;
        } else if pi < p.len() && p[pi] == v[vi] {
            pi += 1;
            vi += 1;
        } else if star != usize::MAX {
            pi = star + 1;
            retry += 1;
            vi = retry;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

// ---------------------------------------------------------------------------
// Transforms + coercion (03 §5.3/§5.4)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct Transform {
    pub name: String,
    pub args: Vec<Value>,
}

pub const KNOWN_TRANSFORMS: &[&str] = &[
    "trim",
    "lowercase",
    "uppercase",
    "parse_date",
    "parse_number",
    "parse_int",
    "parse_bool",
    "concat",
    "default",
    "prefix",
    "suffix",
    "parse_json",
    "hash_sha256",
    "regex_replace",
];

pub const DATE_FORMATS: &[&str] = &[
    "iso8601", "rfc2822", "epoch_s", "epoch_ms", "epoch_us", "strptime", "auto",
];

pub fn parse_transforms(raw: &Value) -> Result<Vec<Transform>, String> {
    let arr = raw
        .as_array()
        .ok_or_else(|| "transforms must be an array".to_string())?;
    let mut out = Vec::new();
    for entry in arr {
        match entry {
            Value::String(s) => out.push(parse_transform_str(s)?),
            Value::Object(map) => {
                let name = map
                    .get("name")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| "transform object needs name".to_string())?
                    .to_string();
                let args = map
                    .get("args")
                    .cloned()
                    .unwrap_or_else(|| Value::Array(vec![]))
                    .as_array()
                    .cloned()
                    .ok_or_else(|| "transform args must be an array".to_string())?;
                out.push(Transform { name, args });
            }
            _ => return Err("transform entries must be strings or objects".into()),
        }
    }
    Ok(out)
}

fn parse_transform_str(s: &str) -> Result<Transform, String> {
    let s = s.trim();
    if s.is_empty() {
        return Err("empty transform".into());
    }
    match s.find('(') {
        None => Ok(Transform {
            name: s.to_string(),
            args: Vec::new(),
        }),
        Some(open) => {
            if !s.ends_with(')') {
                return Err("unbalanced transform parentheses".into());
            }
            let name = s[..open].trim().to_string();
            let inner = s[open + 1..s.len() - 1].trim();
            let args: Vec<Value> = if inner.is_empty() {
                Vec::new()
            } else {
                let wrapped = format!("[{inner}]");
                serde_json::from_str::<Vec<Value>>(&wrapped)
                    .map_err(|e| format!("invalid transform args: {e}"))?
            };
            Ok(Transform { name, args })
        }
    }
}

pub fn canonical_scalar(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

pub fn canonical_value(v: &Value) -> String {
    match v {
        Value::Null => "null".to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => n.to_string(),
        Value::String(s) => s.clone(),
        Value::Array(_) | Value::Object(_) => {
            serde_json::to_string(v).unwrap_or_else(|_| "null".to_string())
        }
    }
}

pub fn parse_number_strict(raw: &str) -> Option<f64> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    let bytes = s.as_bytes();
    let mut i = 0usize;
    if bytes[i] == b'+' || bytes[i] == b'-' {
        i += 1;
    }
    let int_start = i;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        i += 1;
    }
    if i == int_start {
        return None;
    }
    if i < bytes.len() && bytes[i] == b'.' {
        i += 1;
        let frac_start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i == frac_start {
            return None;
        }
    }
    if i < bytes.len() && (bytes[i] == b'e' || bytes[i] == b'E') {
        i += 1;
        if i < bytes.len() && (bytes[i] == b'+' || bytes[i] == b'-') {
            i += 1;
        }
        let exp_start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i == exp_start {
            return None;
        }
    }
    if i != bytes.len() {
        return None;
    }
    s.parse::<f64>().ok().filter(|v| v.is_finite())
}

pub fn parse_int_strict(raw: &str) -> Option<i64> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    let bytes = s.as_bytes();
    let mut i = 0usize;
    if bytes[i] == b'+' || bytes[i] == b'-' {
        i += 1;
    }
    if i >= bytes.len() {
        return None;
    }
    if !bytes[i..].iter().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse::<i64>().ok()
}

pub fn parse_bool_strict(raw: &str) -> Option<bool> {
    match raw.trim().to_lowercase().as_str() {
        "true" | "1" | "yes" | "y" | "on" => Some(true),
        "false" | "0" | "no" | "n" | "off" => Some(false),
        _ => None,
    }
}

fn epoch_to_dt(micros: i128) -> Option<DateTime<Utc>> {
    let micros_i64 = i64::try_from(micros).ok()?;
    DateTime::from_timestamp_micros(micros_i64)
}

fn try_parse_date_with_format(
    v: &Value,
    format: &str,
    pattern: Option<&str>,
) -> Option<DateTime<Utc>> {
    match format {
        "iso8601" => {
            let s = canonical_scalar(v)?;
            if let Ok(dt) = DateTime::parse_from_rfc3339(&s) {
                return Some(dt.with_timezone(&Utc));
            }
            let date = NaiveDate::parse_from_str(&s, "%Y-%m-%d").ok()?;
            date.and_hms_opt(0, 0, 0).map(|n| n.and_utc())
        }
        "rfc2822" => {
            let s = canonical_scalar(v)?;
            DateTime::parse_from_rfc2822(&s)
                .ok()
                .map(|dt| dt.with_timezone(&Utc))
        }
        "epoch_s" | "epoch_ms" | "epoch_us" | "auto" => {
            let num: f64 = match v {
                Value::Number(n) => n.as_f64()?,
                Value::String(s) => {
                    if format == "auto" && parse_number_strict(s.trim()).is_none() {
                        return None;
                    }
                    s.trim().parse::<f64>().ok()?
                }
                _ => return None,
            };
            if !num.is_finite() {
                return None;
            }
            let eff = if format == "auto" {
                let a = num.abs();
                if a >= 1e14 {
                    "epoch_us"
                } else if a >= 1e11 {
                    "epoch_ms"
                } else {
                    "epoch_s"
                }
            } else {
                format
            };
            if eff == "auto" {
                // auto on a non-numeric string already returned None above;
                // numeric strings fall through with magnitude rules.
                let a = num.abs();
                if a >= 1e14 {
                    return epoch_to_dt(num as i128);
                }
                if a >= 1e11 {
                    return epoch_to_dt((num * 1_000.0) as i128);
                }
                return epoch_to_dt((num * 1_000_000.0) as i128);
            }
            match eff {
                "epoch_s" => epoch_to_dt((num * 1_000_000.0) as i128),
                "epoch_ms" => epoch_to_dt((num * 1_000.0) as i128),
                _ => epoch_to_dt(num as i128),
            }
        }
        "strptime" => {
            let s = canonical_scalar(v)?;
            let pat = pattern?;
            if pat.contains("%z") {
                if let Ok(dt) = DateTime::parse_from_str(&s, pat) {
                    return Some(dt.with_timezone(&Utc));
                }
                return None;
            }
            let naive = NaiveDateTime::parse_from_str(&s, pat).ok()?;
            Some(naive.and_utc())
        }
        _ => None,
    }
}

pub fn parse_date_value(
    v: &Value,
    formats: &[String],
    pattern: Option<&str>,
) -> Option<DateTime<Utc>> {
    if formats.is_empty() {
        return try_parse_date_with_format(v, "auto", pattern);
    }
    for f in formats {
        if f == "auto" {
            // auto: iso8601 first for strings, magnitude rules for numbers.
            if let Value::String(s) = v {
                if parse_number_strict(s).is_some() {
                    if let Some(dt) = try_parse_date_with_format(v, "auto", pattern) {
                        return Some(dt);
                    }
                    continue;
                }
            }
            if let Some(dt) = try_parse_date_with_format(v, "iso8601", pattern) {
                return Some(dt);
            }
            if let Some(dt) = try_parse_date_with_format(v, "auto", pattern) {
                return Some(dt);
            }
            continue;
        }
        if let Some(dt) = try_parse_date_with_format(v, f, pattern) {
            return Some(dt);
        }
    }
    None
}

pub fn format_ts(dt: DateTime<Utc>) -> String {
    dt.to_rfc3339_opts(SecondsFormat::AutoSi, true)
}

fn transform_error(code: &str, field: &str) -> RowErr {
    RowErr::new(code, field, "transform or coercion failed")
}

/// Apply ordered transforms. `values` are the resolved multi-path values;
/// `concat` (if present) switches to join-all-non-null semantics.
pub fn apply_transforms(
    values: &[Value],
    transforms: &[Transform],
    field: &str,
) -> Result<Value, RowErr> {
    let concat_pos = transforms.iter().position(|t| t.name == "concat");
    let mut current: Value = match concat_pos {
        Some(k) => {
            let sep = transforms[k]
                .args
                .first()
                .and_then(|a| a.as_str())
                .unwrap_or("")
                .to_string();
            let mut parts: Vec<String> = Vec::new();
            for v in values.iter().filter(|v| !v.is_null()) {
                let mut cur = v.clone();
                for t in &transforms[..k] {
                    cur = apply_one(t, cur, field)?;
                }
                if cur.is_null() {
                    continue;
                }
                match canonical_scalar(&cur) {
                    Some(s) => parts.push(s),
                    None => {
                        return Err(transform_error("import_map_transform_failed", field));
                    }
                }
            }
            if parts.is_empty() {
                Value::Null
            } else {
                Value::String(parts.join(&sep))
            }
        }
        None => {
            let picked = values
                .iter()
                .find(|v| !v.is_null() && !(v.as_str() == Some("")))
                .cloned()
                .unwrap_or(Value::Null);
            picked
        }
    };
    let start = concat_pos.map(|k| k + 1).unwrap_or(0);
    for t in &transforms[start..] {
        current = apply_one(t, current, field)?;
    }
    Ok(current)
}

fn apply_one(t: &Transform, v: Value, field: &str) -> Result<Value, RowErr> {
    if v.is_null() && t.name != "default" {
        return Ok(Value::Null);
    }
    match t.name.as_str() {
        "trim" => {
            let s = v
                .as_str()
                .ok_or_else(|| transform_error("import_map_transform_failed", field))?;
            Ok(Value::String(s.trim().to_string()))
        }
        "lowercase" => {
            let s = v
                .as_str()
                .ok_or_else(|| transform_error("import_map_transform_failed", field))?;
            Ok(Value::String(s.to_lowercase()))
        }
        "uppercase" => {
            let s = v
                .as_str()
                .ok_or_else(|| transform_error("import_map_transform_failed", field))?;
            Ok(Value::String(s.to_uppercase()))
        }
        "parse_date" => {
            let format = t.args.first().and_then(|a| a.as_str()).unwrap_or("auto");
            let pattern = t.args.get(1).and_then(|a| a.as_str());
            match parse_date_value(&v, &[format.to_string()], pattern) {
                Some(dt) => Ok(Value::String(format_ts(dt))),
                None => Err(transform_error("import_map_date_parse_failed", field)),
            }
        }
        "parse_number" => {
            let n = match &v {
                Value::Number(n) => n.as_f64(),
                Value::String(s) => parse_number_strict(s),
                _ => None,
            };
            match n {
                Some(n) if n.is_finite() => Ok(serde_json::json!(n)),
                _ => Err(transform_error("import_map_number_parse_failed", field)),
            }
        }
        "parse_int" => {
            let n = match &v {
                Value::Number(n) => n
                    .as_i64()
                    .or_else(|| n.as_u64().and_then(|u| i64::try_from(u).ok())),
                Value::String(s) => parse_int_strict(s),
                _ => None,
            };
            match n {
                Some(n) => Ok(Value::Number(n.into())),
                None => Err(transform_error("import_map_number_parse_failed", field)),
            }
        }
        "parse_bool" => {
            let b = match &v {
                Value::Bool(b) => Some(*b),
                Value::String(s) => parse_bool_strict(s),
                _ => None,
            };
            match b {
                Some(b) => Ok(Value::Bool(b)),
                None => Err(transform_error("import_map_bool_parse_failed", field)),
            }
        }
        "concat" => Ok(v), // handled multi-path; single-value is identity
        "default" => {
            if v.is_null() || v.as_str() == Some("") {
                Ok(t.args.first().cloned().unwrap_or(Value::Null))
            } else {
                Ok(v)
            }
        }
        "prefix" => {
            let text = t
                .args
                .first()
                .and_then(|a| a.as_str())
                .ok_or_else(|| transform_error("import_map_transform_failed", field))?;
            let s = v
                .as_str()
                .ok_or_else(|| transform_error("import_map_transform_failed", field))?;
            Ok(Value::String(format!("{text}{s}")))
        }
        "suffix" => {
            let text = t
                .args
                .first()
                .and_then(|a| a.as_str())
                .ok_or_else(|| transform_error("import_map_transform_failed", field))?;
            let s = v
                .as_str()
                .ok_or_else(|| transform_error("import_map_transform_failed", field))?;
            Ok(Value::String(format!("{s}{text}")))
        }
        "parse_json" => {
            let s = v
                .as_str()
                .ok_or_else(|| transform_error("import_map_transform_failed", field))?;
            if s.len() > 262_144 {
                return Err(transform_error("import_map_transform_failed", field));
            }
            serde_json::from_str(s)
                .map_err(|_| transform_error("import_map_transform_failed", field))
        }
        "hash_sha256" => {
            let s = canonical_scalar(&v)
                .ok_or_else(|| transform_error("import_map_transform_failed", field))?;
            Ok(Value::String(hex::encode(Sha256::digest(s.as_bytes()))))
        }
        "regex_replace" => {
            // shortcut: no regex crate in the frozen lockfile; literal only.
            let pattern = t.args.first().and_then(|a| a.as_str()).unwrap_or("");
            let replacement = t.args.get(1).and_then(|a| a.as_str()).unwrap_or("");
            if pattern.chars().any(|c| ".^$*+?()[]{}|\\".contains(c)) {
                return Err(transform_error("import_map_transform_failed", field));
            }
            let s = v
                .as_str()
                .ok_or_else(|| transform_error("import_map_transform_failed", field))?;
            if pattern.is_empty() {
                return Ok(v);
            }
            Ok(Value::String(s.replace(pattern, replacement)))
        }
        _ => Err(transform_error("import_dsl_unknown_transform", field)),
    }
}

pub fn coerce_value(v: &Value, ty: &str, max_length: usize, field: &str) -> Result<Value, RowErr> {
    if v.is_null() {
        return Ok(Value::Null);
    }
    match ty {
        "string" => {
            let s = canonical_scalar(v)
                .ok_or_else(|| transform_error("import_map_type_coercion_failed", field))?;
            if s.chars().count() > max_length {
                return Err(transform_error("import_map_value_too_long", field));
            }
            Ok(Value::String(s))
        }
        "number" => {
            let n = match v {
                Value::Number(n) => n.as_f64(),
                Value::String(s) => parse_number_strict(s),
                _ => None,
            };
            match n {
                Some(n) if n.is_finite() => Ok(serde_json::json!(n)),
                _ => Err(transform_error("import_map_number_parse_failed", field)),
            }
        }
        "int" => {
            let n = match v {
                Value::Number(n) => n
                    .as_i64()
                    .or_else(|| n.as_u64().and_then(|u| i64::try_from(u).ok())),
                Value::String(s) => parse_int_strict(s),
                _ => None,
            };
            match n {
                Some(n) => Ok(Value::Number(n.into())),
                None => Err(transform_error("import_map_number_parse_failed", field)),
            }
        }
        "bool" => {
            let b = match v {
                Value::Bool(b) => Some(*b),
                Value::String(s) => parse_bool_strict(s),
                _ => None,
            };
            match b {
                Some(b) => Ok(Value::Bool(b)),
                None => Err(transform_error("import_map_bool_parse_failed", field)),
            }
        }
        "datetime" => match v {
            Value::String(s) => match parse_date_value(v, &["iso8601".to_string()], None) {
                Some(dt) => Ok(Value::String(format_ts(dt))),
                None => {
                    let _ = s;
                    Err(transform_error("import_map_date_parse_failed", field))
                }
            },
            _ => Err(transform_error("import_map_date_parse_failed", field)),
        },
        "json" => {
            let ser = serde_json::to_string(v).unwrap_or_default();
            if ser.len() > max_length {
                return Err(transform_error("import_map_value_too_long", field));
            }
            Ok(v.clone())
        }
        _ => Err(transform_error("import_map_type_coercion_failed", field)),
    }
}

pub fn apply_spec_default(v: Value, default: &Option<Value>) -> Value {
    match default {
        Some(d) if v.is_null() || v.as_str() == Some("") => d.clone(),
        _ => v,
    }
}

// ---------------------------------------------------------------------------
// Dedupe event_id derivation (03 §5.7)
// ---------------------------------------------------------------------------

pub fn derive_event_id(occurred_at: DateTime<Utc>, material: &str) -> Uuid {
    let h = Sha256::digest(material.as_bytes());
    let ms = occurred_at.timestamp_millis();
    let mut b = [0u8; 16];
    b[0..6].copy_from_slice(&ms.to_be_bytes()[2..8]);
    b[6] = 0x70 | (h[6] & 0x0f);
    b[7] = h[7];
    b[8] = 0x80 | (h[8] & 0x3f);
    b[9..16].copy_from_slice(&h[9..16]);
    Uuid::from_bytes(b)
}

fn is_canonical_uuid(s: &str) -> bool {
    let bytes = s.as_bytes();
    if bytes.len() != 36 {
        return false;
    }
    for (i, c) in bytes.iter().enumerate() {
        match i {
            8 | 13 | 18 | 23 => {
                if *c != b'-' {
                    return false;
                }
            }
            _ => {
                if !c.is_ascii_hexdigit() {
                    return false;
                }
            }
        }
    }
    true
}

// ---------------------------------------------------------------------------
// Mapping parse + validation (03 §5.11)
// ---------------------------------------------------------------------------

fn prob(field: &str, code: &str, message: &str) -> FieldProblem {
    FieldProblem {
        field: field.to_string(),
        code: code.to_string(),
        message: message.to_string(),
    }
}

/// Parse YAML/JSON mapping bytes and validate the DSL. Returns the JSON
/// transcoding of the mapping (stored in `app.import_jobs.mapping`).
pub fn parse_and_validate_mapping(bytes: &[u8]) -> Result<(Value, Mapping), Vec<FieldProblem>> {
    let text = std::str::from_utf8(bytes).map_err(|_| {
        vec![prob(
            "mapping",
            "import_dsl_invalid",
            "mapping is not valid UTF-8",
        )]
    })?;
    let yaml: serde_yaml::Value = serde_yaml::from_str(text).map_err(|e| {
        vec![prob(
            "mapping",
            "import_dsl_invalid",
            &format!("mapping parse failed: {e}"),
        )]
    })?;
    let json: Value = serde_json::to_value(&yaml).map_err(|_| {
        vec![prob(
            "mapping",
            "import_dsl_invalid",
            "mapping is not an object",
        )]
    })?;
    if !json.is_object() {
        return Err(vec![prob(
            "mapping",
            "import_dsl_invalid",
            "mapping root must be an object",
        )]);
    }
    let mapping = mapping_from_value(json.clone())?;
    validate_mapping(&mapping)?;
    Ok((json, mapping))
}

pub fn mapping_from_value(json: Value) -> Result<Mapping, Vec<FieldProblem>> {
    let dsl: Dsl = serde_json::from_value(json.clone()).map_err(|e| {
        let msg = e.to_string();
        if msg.contains("unknown field") {
            let field = extract_backtick(&msg).unwrap_or_else(|| "mapping".to_string());
            vec![prob(
                &field,
                "import_dsl_unknown_field",
                "unknown field in mapping",
            )]
        } else if msg.contains("missing field `source`") {
            vec![prob(
                "source",
                "import_dsl_missing_field",
                "source is required",
            )]
        } else {
            vec![prob("mapping", "import_dsl_invalid", &msg)]
        }
    })?;
    Ok(Mapping { raw: json, dsl })
}

fn extract_backtick(msg: &str) -> Option<String> {
    let start = msg.find('`')? + 1;
    let end = msg[start..].find('`')? + start;
    Some(msg[start..end].to_string())
}

const PROVIDERS: &[&str] = &[
    "generic",
    "braze",
    "insider_one",
    "dengage",
    "customer_io",
    "salesforce_marketing_cloud",
    "salesforce_data_cloud",
];
const RESERVED_ATTRS: &[&str] = &[
    "user_id",
    "anonymous_id",
    "created_at",
    "updated_at",
    "merged_into",
    "deleted_at",
    "__import_id",
];

fn valid_attr_name(name: &str) -> bool {
    let mut chars = name.chars();
    match chars.next() {
        Some(c) if c.is_ascii_lowercase() => {}
        _ => return false,
    }
    name.len() <= 64
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

fn valid_event_name(name: &str) -> bool {
    let mut chars = name.chars();
    match chars.next() {
        Some(c) if c.is_ascii_lowercase() => {}
        _ => return false,
    }
    name.len() <= 100
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

fn check_transforms(raw: &Option<Vec<Value>>, field: &str, errs: &mut Vec<FieldProblem>) {
    let Some(raw) = raw else { return };
    let transforms = match parse_transforms(&Value::Array(raw.clone())) {
        Ok(t) => t,
        Err(m) => {
            errs.push(prob(field, "import_dsl_invalid_value", &m));
            return;
        }
    };
    for t in &transforms {
        if !KNOWN_TRANSFORMS.contains(&t.name.as_str()) {
            errs.push(prob(
                field,
                "import_dsl_unknown_transform",
                "unknown transform",
            ));
            continue;
        }
        let argc_ok = match t.name.as_str() {
            "trim" | "lowercase" | "uppercase" | "parse_number" | "parse_int" | "parse_bool"
            | "parse_json" | "hash_sha256" => t.args.is_empty(),
            "parse_date" => {
                let f = t.args.first().and_then(|a| a.as_str()).unwrap_or("auto");
                if !DATE_FORMATS.contains(&f) {
                    errs.push(prob(
                        field,
                        "import_dsl_invalid_value",
                        "unknown date format",
                    ));
                    false
                } else if f == "strptime" {
                    let pat_ok = t
                        .args
                        .get(1)
                        .and_then(|a| a.as_str())
                        .is_some_and(|p| !p.is_empty());
                    if !pat_ok {
                        errs.push(prob(
                            field,
                            "import_dsl_invalid_value",
                            "parse_date strptime requires a pattern argument",
                        ));
                    }
                    pat_ok && t.args.len() <= 2
                } else {
                    t.args.len() <= 2
                }
            }
            "concat" => t.args.len() <= 1 && t.args.first().is_none_or(|a| a.is_string()),
            "default" => t.args.len() == 1,
            "prefix" | "suffix" => t.args.len() == 1 && t.args[0].is_string(),
            "regex_replace" => {
                t.args.len() == 2
                    && t.args[0].as_str().is_some_and(|s| s.chars().count() <= 256)
                    && t.args[1].as_str().is_some_and(|s| s.chars().count() <= 256)
            }
            _ => true,
        };
        if !argc_ok {
            errs.push(prob(
                field,
                "import_dsl_invalid_value",
                "invalid transform arguments",
            ));
        }
    }
}

fn check_from_paths(raw: &Value, field: &str, errs: &mut Vec<FieldProblem>) {
    let paths: Vec<String> = match raw {
        Value::String(s) => vec![s.clone()],
        Value::Array(arr) => arr
            .iter()
            .filter_map(|v| v.as_str().map(|s| s.to_string()))
            .collect(),
        _ => {
            errs.push(prob(
                field,
                "import_dsl_invalid_value",
                "from must be a path or list of paths",
            ));
            return;
        }
    };
    if paths.is_empty() || paths.len() > 8 {
        errs.push(prob(
            field,
            "import_dsl_invalid_value",
            "from must have 1..8 paths",
        ));
        return;
    }
    for p in &paths {
        if parse_path(p).is_err() {
            errs.push(prob(field, "import_dsl_invalid_path", "invalid value path"));
        }
    }
}

fn check_on_error(v: &Option<String>, field: &str, errs: &mut Vec<FieldProblem>) {
    if let Some(v) = v {
        if !matches!(v.as_str(), "skip" | "quarantine" | "fail") {
            errs.push(prob(
                field,
                "import_dsl_invalid_value",
                "on_error must be skip|quarantine|fail",
            ));
        }
    }
}

fn check_attr_spec(spec: &AttrSpec, field: &str, errs: &mut Vec<FieldProblem>, require_from: bool) {
    match &spec.from {
        Some(f) => check_from_paths(f, &format!("{field}.from"), errs),
        None if require_from => {
            errs.push(prob(
                &format!("{field}.from"),
                "import_dsl_missing_field",
                "from is required",
            ));
        }
        None => {}
    }
    if let Some(t) = &spec.type_ {
        if !matches!(
            t.as_str(),
            "string" | "number" | "int" | "bool" | "datetime" | "json"
        ) {
            errs.push(prob(
                &format!("{field}.type"),
                "import_dsl_invalid_value",
                "unknown value type",
            ));
        }
    }
    if let Some(ml) = spec.max_length {
        if ml == 0 || ml > 65_536 {
            errs.push(prob(
                &format!("{field}.max_length"),
                "import_dsl_invalid_value",
                "max_length out of range",
            ));
        }
    }
    check_transforms(&spec.transforms, &format!("{field}.transforms"), errs);
}

pub fn validate_mapping(m: &Mapping) -> Result<(), Vec<FieldProblem>> {
    let mut errs: Vec<FieldProblem> = Vec::new();
    let d = &m.dsl;
    if d.dsl_version != Some(1) {
        errs.push(prob(
            "dsl_version",
            "import_dsl_unsupported_version",
            "dsl_version must be 1",
        ));
    }
    if let Some(name) = &d.name {
        if name.is_empty() || name.chars().count() > 100 {
            errs.push(prob(
                "name",
                "import_dsl_invalid_value",
                "name must be 1..100 chars",
            ));
        }
    }
    if let Some(p) = &d.provider {
        if !PROVIDERS.contains(&p.as_str()) {
            errs.push(prob(
                "provider",
                "import_dsl_unknown_provider",
                "unknown provider",
            ));
        }
    }
    // source
    let src = &d.source;
    if !matches!(src.format.as_str(), "csv" | "ndjson") {
        errs.push(prob(
            "source.format",
            "import_dsl_invalid_value",
            "format must be csv|ndjson",
        ));
    }
    if let Some(enc) = &src.encoding {
        if enc != "utf-8" {
            errs.push(prob(
                "source.encoding",
                "import_dsl_invalid_value",
                "only utf-8 is supported",
            ));
        }
    }
    if let Some(n) = src.max_row_bytes {
        if !(1024..=MAX_ROW_BYTES_CAP).contains(&n) {
            errs.push(prob(
                "source.max_row_bytes",
                "import_dsl_invalid_value",
                "max_row_bytes out of range",
            ));
        }
    }
    if let Some(csv) = &src.csv {
        for (val, field) in [
            (&csv.delimiter, "source.csv.delimiter"),
            (&csv.quote, "source.csv.quote"),
        ] {
            if let Some(v) = val {
                if v.chars().count() != 1 || !v.is_ascii() {
                    errs.push(prob(
                        field,
                        "import_dsl_invalid_value",
                        "must be a single ASCII char",
                    ));
                }
            }
        }
        if let Some(e) = &csv.escape {
            if e.chars().count() > 1 || !e.is_ascii() {
                errs.push(prob(
                    "source.csv.escape",
                    "import_dsl_invalid_value",
                    "escape must be 0..1 ASCII chars",
                ));
            }
        }
        if !csv.header() {
            match &csv.columns {
                Some(cols) if !cols.is_empty() && cols.iter().all(|c| !c.is_empty()) => {}
                _ => errs.push(prob(
                    "source.csv.columns",
                    "import_dsl_missing_field",
                    "columns required when header is false",
                )),
            }
        }
    }
    if let Some(nd) = &src.ndjson {
        if let Some(n) = nd.max_line_bytes {
            if !(1024..=MAX_LINE_BYTES_CAP).contains(&n) {
                errs.push(prob(
                    "source.ndjson.max_line_bytes",
                    "import_dsl_invalid_value",
                    "max_line_bytes out of range",
                ));
            }
        }
    }

    let profile_on = m.profile_enabled();
    let events_on = m.events_enabled();
    if !profile_on && !events_on {
        errs.push(prob(
            "profile.enabled|events.enabled",
            "import_dsl_missing_field",
            "at least one of profile.enabled / events.enabled must be true",
        ));
    }

    // profile
    if let Some(p) = &d.profile {
        check_on_error(&p.on_error, "profile.on_error", &mut errs);
        if profile_on {
            match &p.identifiers {
                Some(ids) if !ids.is_empty() && ids.len() <= 8 => {
                    for (i, id) in ids.iter().enumerate() {
                        let f = format!("profile.identifiers[{i}]");
                        if !matches!(
                            id.type_.as_str(),
                            "email" | "phone" | "external_id" | "anonymous_id"
                        ) {
                            errs.push(prob(
                                &format!("{f}.type"),
                                "import_dsl_invalid_identifier_type",
                                "unknown identifier type",
                            ));
                        }
                        check_from_paths(&id.from, &format!("{f}.from"), &mut errs);
                        check_transforms(&id.transforms, &format!("{f}.transforms"), &mut errs);
                    }
                }
                _ => errs.push(prob(
                    "profile.identifiers",
                    "import_dsl_missing_field",
                    "profile.identifiers (1..8) required when profile enabled",
                )),
            }
        }
        if let Some(attrs) = &p.attributes {
            if attrs.len() > 200 {
                errs.push(prob(
                    "profile.attributes",
                    "import_dsl_invalid_value",
                    "too many attributes",
                ));
            }
            for (name, spec) in attrs {
                if RESERVED_ATTRS.contains(&name.as_str()) || !valid_attr_name(name) {
                    errs.push(prob(
                        &format!("profile.attributes.{name}"),
                        "import_dsl_reserved_attribute",
                        "reserved or invalid attribute name",
                    ));
                }
                check_attr_spec(spec, &format!("profile.attributes.{name}"), &mut errs, true);
            }
        }
        if let Some(list) = &p.attributes_from {
            if list.len() > 10 {
                errs.push(prob(
                    "profile.attributes_from",
                    "import_dsl_invalid_value",
                    "at most 10 attributes_from entries",
                ));
            }
            for (i, item) in list.iter().enumerate() {
                let f = format!("profile.attributes_from[{i}]");
                check_from_paths(&item.from, &format!("{f}.from"), &mut errs);
                if let Some(kt) = &item.key_transform {
                    if !matches!(kt.as_str(), "snake_case" | "none") {
                        errs.push(prob(
                            &format!("{f}.key_transform"),
                            "import_dsl_invalid_value",
                            "key_transform must be snake_case|none",
                        ));
                    }
                }
                if let Some(ml) = item.max_length {
                    if ml == 0 || ml > 65_536 {
                        errs.push(prob(
                            &format!("{f}.max_length"),
                            "import_dsl_invalid_value",
                            "max_length out of range",
                        ));
                    }
                }
            }
        }
        if let Some(paths) = &p.pii_paths {
            for (i, path) in paths.iter().enumerate() {
                if parse_path(path).is_err() {
                    errs.push(prob(
                        &format!("profile.pii_paths[{i}]"),
                        "import_dsl_invalid_path",
                        "invalid pii path",
                    ));
                }
            }
        }
    }

    // events
    if let Some(e) = &d.events {
        check_on_error(&e.on_error, "events.on_error", &mut errs);
        let mode = e.mode.as_deref().unwrap_or("row");
        if !matches!(mode, "row" | "json_array") {
            errs.push(prob(
                "events.mode",
                "import_dsl_invalid_value",
                "mode must be row|json_array",
            ));
        }
        if mode == "json_array" {
            match &e.array_path {
                Some(p) if parse_path(p).is_ok() => {}
                Some(_) => errs.push(prob(
                    "events.array_path",
                    "import_dsl_invalid_path",
                    "invalid array_path",
                )),
                None => errs.push(prob(
                    "events.array_path",
                    "import_dsl_missing_field",
                    "array_path required for json_array mode",
                )),
            }
        }
        if events_on {
            match &e.occurred_at {
                Some(o) => {
                    match &o.from {
                        Some(f) => check_from_paths(f, "events.occurred_at.from", &mut errs),
                        None => errs.push(prob(
                            "events.occurred_at.from",
                            "import_dsl_missing_field",
                            "occurred_at.from required",
                        )),
                    }
                    if let Some(fmts) = &o.formats {
                        for f in fmts {
                            if !DATE_FORMATS.contains(&f.as_str()) {
                                errs.push(prob(
                                    "events.occurred_at.formats",
                                    "import_dsl_invalid_value",
                                    "unknown date format",
                                ));
                            }
                        }
                        if fmts.iter().any(|f| f == "strptime")
                            && o.pattern.as_deref().is_none_or(|p| p.is_empty())
                        {
                            errs.push(prob(
                                "events.occurred_at.pattern",
                                "import_dsl_missing_field",
                                "pattern required for strptime format",
                            ));
                        }
                    }
                }
                None => errs.push(prob(
                    "events.occurred_at",
                    "import_dsl_missing_field",
                    "events.occurred_at required when events enabled",
                )),
            }
            match &e.name {
                Some(n) => {
                    if n.from.is_none() && n.default.is_none() {
                        errs.push(prob(
                            "events.name.from",
                            "import_dsl_missing_field",
                            "events.name.from or default required",
                        ));
                    }
                    if let Some(from) = &n.from {
                        check_from_paths(from, "events.name.from", &mut errs);
                    }
                    if let Some(def) = &n.default {
                        if !valid_event_name(def) {
                            errs.push(prob(
                                "events.name.default",
                                "import_dsl_invalid_value",
                                "default event name must be snake_case",
                            ));
                        }
                    }
                    if let Some(map) = &n.map {
                        for v in map.values() {
                            if !valid_event_name(v) {
                                errs.push(prob(
                                    "events.name.map",
                                    "import_dsl_invalid_value",
                                    "mapped event name must be snake_case",
                                ));
                            }
                        }
                    }
                    if let Some(ou) = &n.on_unmapped {
                        if !matches!(ou.as_str(), "error" | "skip") {
                            errs.push(prob(
                                "events.name.on_unmapped",
                                "import_dsl_invalid_value",
                                "on_unmapped must be error|skip",
                            ));
                        }
                    }
                }
                None => errs.push(prob(
                    "events.name",
                    "import_dsl_missing_field",
                    "events.name.from or default required",
                )),
            }
            if let Some(props) = &e.properties {
                if let Some(mb) = props.max_bytes {
                    if mb == 0 || mb > 262_144 {
                        errs.push(prob(
                            "events.properties.max_bytes",
                            "import_dsl_invalid_value",
                            "max_bytes out of range",
                        ));
                    }
                }
                if let Some(from) = &props.from {
                    if parse_path(from).is_err() {
                        errs.push(prob(
                            "events.properties.from",
                            "import_dsl_invalid_path",
                            "invalid properties.from",
                        ));
                    }
                }
                if let Some(map) = &props.map {
                    for (name, spec) in map {
                        check_attr_spec(
                            spec,
                            &format!("events.properties.map.{name}"),
                            &mut errs,
                            true,
                        );
                    }
                }
                // PII-in-properties rule (03 §5.6).
                let from_is_root = props.from.as_deref().unwrap_or("$") == "$";
                let include_star = props
                    .include
                    .as_ref()
                    .is_some_and(|inc| inc.iter().any(|g| g == "*"));
                if mode == "row" && from_is_root && include_star {
                    let exclude: HashSet<String> = props
                        .exclude
                        .clone()
                        .unwrap_or_default()
                        .into_iter()
                        .collect();
                    let mut required_keys: HashSet<String> = HashSet::new();
                    if let Some(p) = &d.profile {
                        if let Some(ids) = &p.identifiers {
                            for id in ids {
                                for k in from_top_keys(&id.from) {
                                    required_keys.insert(k);
                                }
                            }
                        }
                        if let Some(attrs) = &p.attributes {
                            for spec in attrs.values() {
                                if spec.pii.unwrap_or(false) {
                                    if let Some(f) = &spec.from {
                                        for k in from_top_keys(f) {
                                            required_keys.insert(k);
                                        }
                                    }
                                }
                            }
                        }
                    }
                    if required_keys.iter().any(|k| !exclude.contains(k)) {
                        errs.push(prob(
                            "events.properties.include",
                            "import_dsl_pii_in_properties",
                            "identifier/PII top-level keys must be in events.properties.exclude when include contains *",
                        ));
                    }
                }
            }
            // Event rows still need identity: identifiers must exist somewhere.
            let has_ids = d
                .profile
                .as_ref()
                .and_then(|p| p.identifiers.as_ref())
                .is_some_and(|ids| !ids.is_empty());
            if !has_ids {
                errs.push(prob(
                    "profile.identifiers",
                    "import_dsl_missing_field",
                    "identifiers required to resolve event users",
                ));
            }
        }
    }

    // dedupe
    if events_on {
        if let Some(dd) = &d.dedupe {
            let mode = dd.mode.as_deref().unwrap_or("hash");
            if !matches!(mode, "hash" | "source_id" | "none") {
                errs.push(prob(
                    "dedupe.mode",
                    "import_dsl_invalid_value",
                    "mode must be hash|source_id|none",
                ));
            }
            if mode == "source_id" {
                match &dd.from {
                    Some(f) if parse_path(f).is_ok() => {}
                    Some(_) => errs.push(prob(
                        "dedupe.from",
                        "import_dsl_invalid_path",
                        "invalid dedupe.from",
                    )),
                    None => errs.push(prob(
                        "dedupe.from",
                        "import_dsl_missing_field",
                        "dedupe.from required for source_id mode",
                    )),
                }
            }
            if mode == "hash" {
                if let Some(fields) = &dd.fields {
                    if fields.is_empty() || fields.len() > 8 {
                        errs.push(prob(
                            "dedupe.fields",
                            "import_dsl_invalid_value",
                            "hash fields must be 1..8 paths",
                        ));
                    }
                    for f in fields {
                        if parse_path(f).is_err() {
                            errs.push(prob(
                                "dedupe.fields",
                                "import_dsl_invalid_path",
                                "invalid dedupe field path",
                            ));
                        }
                    }
                }
            }
            if mode == "none" && dd.allow_non_idempotent != Some(true) {
                errs.push(prob(
                    "dedupe.allow_non_idempotent",
                    "import_dsl_invalid_value",
                    "mode none requires allow_non_idempotent: true",
                ));
            }
        }
    }

    // chunking
    if let Some(c) = &d.chunking {
        if let Some(rpb) = c.rows_per_batch {
            let ok = if events_on {
                (50..=500).contains(&rpb)
            } else {
                (1..=500).contains(&rpb)
            };
            if !ok {
                errs.push(prob(
                    "chunking.rows_per_batch",
                    "import_dsl_invalid_chunk_size",
                    "rows_per_batch out of range",
                ));
            }
            if let Some(rpc) = c.rows_per_chunk {
                if rpc < rpb || rpc > 50_000 {
                    errs.push(prob(
                        "chunking.rows_per_chunk",
                        "import_dsl_invalid_chunk_size",
                        "rows_per_chunk must be >= rows_per_batch and <= 50000",
                    ));
                }
            }
        }
        if let Some(mr) = c.max_rows {
            if mr == 0 {
                errs.push(prob(
                    "chunking.max_rows",
                    "import_dsl_invalid_chunk_size",
                    "max_rows must be >= 1",
                ));
            }
        }
    }

    // error_handling
    if let Some(eh) = &d.error_handling {
        check_on_error(&eh.on_error, "error_handling.on_error", &mut errs);
        if let Some(r) = eh.max_error_rate {
            if !(0.0..=1.0).contains(&r) {
                errs.push(prob(
                    "error_handling.max_error_rate",
                    "import_dsl_invalid_value",
                    "max_error_rate must be 0..1",
                ));
            }
        }
        if let Some(t) = eh.quarantine_raw_truncate_bytes {
            if !(64..=4096).contains(&t) {
                errs.push(prob(
                    "error_handling.quarantine_raw_truncate_bytes",
                    "import_dsl_invalid_value",
                    "truncate bytes must be 64..4096",
                ));
            }
        }
    }

    // parity
    if let Some(p) = &d.parity {
        if let Some(ss) = p.sample_size {
            if !(1..=1000).contains(&ss) {
                errs.push(prob(
                    "parity.sample_size",
                    "import_dsl_invalid_value",
                    "sample_size must be 1..1000",
                ));
            }
        }
        if let Some(r) = p.max_error_rate {
            if !(0.0..=1.0).contains(&r) {
                errs.push(prob(
                    "parity.max_error_rate",
                    "import_dsl_invalid_value",
                    "max_error_rate must be 0..1",
                ));
            }
        }
        if let Some(exp) = &p.expected {
            for (v, f) in [
                (exp.rows, "parity.expected.rows"),
                (exp.profiles, "parity.expected.profiles"),
                (exp.events, "parity.expected.events"),
            ] {
                if let Some(v) = v {
                    if v < 0 {
                        errs.push(prob(
                            f,
                            "import_dsl_invalid_value",
                            "expected counts must be >= 0",
                        ));
                    }
                }
            }
        }
    }

    if errs.is_empty() {
        Ok(())
    } else {
        Err(errs)
    }
}

fn from_top_keys(from: &Value) -> Vec<String> {
    let mut out = Vec::new();
    match from {
        Value::String(s) => {
            if let Ok(p) = parse_path(s) {
                if let Some(k) = path_top_key(&p) {
                    out.push(k);
                }
            }
        }
        Value::Array(arr) => {
            for v in arr {
                out.extend(from_top_keys(v));
            }
        }
        _ => {}
    }
    out
}

// ---------------------------------------------------------------------------
// Row mapping (03 §5.5/§5.6/§6.7 deterministic order)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct RawIdentifier {
    pub kind: IdentKind,
    pub raw: String,
    pub logical: String,
}

#[derive(Debug, Clone)]
pub struct MappedEvent {
    pub event_type: String,
    pub occurred_at: DateTime<Utc>,
    pub properties: Value,
    pub message_id: Option<String>,
    pub anonymous_id: Option<String>,
    pub event_id: Uuid,
}

#[derive(Debug, Clone)]
pub struct RowOutcome {
    pub identifiers: Vec<RawIdentifier>,
    pub attributes: Map<String, Value>,
    pub write_null_keys: Vec<String>,
    pub pii_attributes: Map<String, Value>,
    pub events: Vec<MappedEvent>,
    pub events_filtered: i64,
}

pub struct IdentityCtx<'a> {
    pub keys: &'a IdentityKeys,
    pub blocked: &'a [String],
}

fn from_paths(raw: &Value) -> Vec<PathExpr> {
    match raw {
        Value::String(s) => parse_path(s).map(|p| vec![p]).unwrap_or_default(),
        Value::Array(arr) => arr
            .iter()
            .filter_map(|v| v.as_str())
            .filter_map(|s| parse_path(s).ok())
            .collect(),
        _ => Vec::new(),
    }
}

fn resolve_froms(raw: &Value, root: &Value, vars: &RowVars) -> Vec<Value> {
    from_paths(raw)
        .iter()
        .map(|p| resolve_path(p, root, vars))
        .collect()
}

fn spec_transforms(raw: &Option<Vec<Value>>) -> Vec<Transform> {
    match raw {
        Some(v) => parse_transforms(&Value::Array(v.clone())).unwrap_or_default(),
        None => Vec::new(),
    }
}

fn scalar_string(v: &Value, field: &str, code: &str) -> Result<String, RowErr> {
    canonical_scalar(v).ok_or_else(|| RowErr::new(code, field, "value must be a scalar"))
}

pub fn logical_identifier(kind: IdentKind, raw: &str) -> Result<String, String> {
    match kind {
        IdentKind::Email => identity::normalize_email(raw).map_err(|e| e.to_string()),
        IdentKind::Phone => identity::normalize_phone(raw).map_err(|e| e.to_string()),
        _ => {
            let t = raw.trim();
            if t.is_empty() || t.chars().count() > 255 {
                return Err("identifier must be 1..=255 chars".into());
            }
            Ok(t.to_string())
        }
    }
}

fn blocked_probe(kind: IdentKind, raw: &str) -> String {
    match kind {
        IdentKind::Email => raw
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .to_lowercase(),
        _ => raw.trim().to_lowercase(),
    }
}

/// Resolve + validate profile identifiers for one row (also used by parity).
pub fn map_identifiers(
    m: &Mapping,
    root: &Value,
    vars: &RowVars,
    ctx: &IdentityCtx<'_>,
) -> Result<Vec<RawIdentifier>, RowErr> {
    let profile = m.dsl.profile.as_ref();
    let on_error = profile.and_then(|p| p.on_error.clone());
    let mut out: Vec<RawIdentifier> = Vec::new();
    let Some(profile) = profile else {
        return Ok(out);
    };
    let Some(specs) = &profile.identifiers else {
        return Ok(out);
    };
    let mut required_missing: Option<String> = None;
    for (i, spec) in specs.iter().enumerate() {
        let field = format!("profile.identifiers[{i}]");
        let kind = IdentKind::parse(&spec.type_).unwrap_or(IdentKind::ExternalId);
        let values = resolve_froms(&spec.from, root, vars);
        let xs = spec_transforms(&spec.transforms);
        let mut v = apply_transforms(&values, &xs, &field)
            .map_err(|e| e.with_on_error(on_error.clone()))?;
        v = apply_spec_default(v, &spec.default);
        if v.is_null() {
            if spec.required.unwrap_or(false) && required_missing.is_none() {
                required_missing = Some(field.clone());
            }
            continue;
        }
        let raw = scalar_string(&v, &field, "import_row_invalid_identifier")
            .map_err(|e| e.with_on_error(on_error.clone()))?;
        if ctx
            .blocked
            .iter()
            .any(|b| b.to_lowercase() == blocked_probe(kind, &raw))
        {
            return Err(
                RowErr::new("identifier_blocked", &field, "identifier value is blocked")
                    .with_on_error(on_error),
            );
        }
        let logical = logical_identifier(kind, &raw).map_err(|_| {
            RowErr::new(
                "import_row_invalid_identifier",
                &field,
                "identifier failed normalization or validation",
            )
            .with_on_error(on_error.clone())
        })?;
        if logical.is_empty() {
            if spec.required.unwrap_or(false) && required_missing.is_none() {
                required_missing = Some(field.clone());
            }
            continue;
        }
        if !out
            .iter()
            .any(|r| r.kind.as_str() == kind.as_str() && r.logical == logical)
        {
            out.push(RawIdentifier { kind, raw, logical });
        }
    }
    if out.is_empty() && (m.profile_enabled() || m.events_enabled()) {
        return Err(RowErr::new(
            "import_row_missing_identifier",
            "profile.identifiers",
            "no identifier resolved for row",
        )
        .with_on_error(on_error));
    }
    if let Some(field) = required_missing {
        return Err(RowErr::new(
            "import_map_missing_field",
            &field,
            "required identifier resolved to null",
        )
        .with_on_error(on_error));
    }
    Ok(out)
}

fn snake_case_key(key: &str) -> String {
    let mut out = String::new();
    let mut prev_sep = true; // trims leading separators
    for c in key.chars() {
        if c.is_ascii_lowercase() || c.is_ascii_digit() {
            out.push(c);
            prev_sep = false;
        } else if c.is_ascii_uppercase() {
            out.push(c.to_ascii_lowercase());
            prev_sep = false;
        } else {
            if !prev_sep {
                out.push('_');
                prev_sep = true;
            }
        }
    }
    while out.ends_with('_') {
        out.pop();
    }
    if out.chars().next().is_some_and(|c| c.is_ascii_digit()) {
        format!("_{out}")
    } else {
        out
    }
}

pub fn map_row(
    m: &Mapping,
    root: &Value,
    vars: &RowVars,
    ctx: &IdentityCtx<'_>,
    import_id: Uuid,
    now: DateTime<Utc>,
    retention_days: i64,
) -> Result<RowOutcome, RowErr> {
    let profile = m.dsl.profile.as_ref();
    let profile_on_error = profile.and_then(|p| p.on_error.clone());
    let identifiers = map_identifiers(m, root, vars, ctx)?;

    let mut attributes: Map<String, Value> = Map::new();
    let mut write_null_keys: Vec<String> = Vec::new();
    let mut pii_attributes: Map<String, Value> = Map::new();

    if m.profile_enabled() {
        if let Some(profile) = profile {
            // (2) named attributes.
            if let Some(attrs) = &profile.attributes {
                for (name, spec) in attrs {
                    let field = format!("profile.attributes.{name}");
                    let values = spec
                        .from
                        .as_ref()
                        .map(|f| resolve_froms(f, root, vars))
                        .unwrap_or_default();
                    let xs = spec_transforms(&spec.transforms);
                    let mut v = apply_transforms(&values, &xs, &field)
                        .map_err(|e| e.with_on_error(profile_on_error.clone()))?;
                    v = apply_spec_default(v, &spec.default);
                    let ty = spec.type_.as_deref().unwrap_or("string");
                    let max_len = spec.max_length.unwrap_or(4096) as usize;
                    let v = coerce_value(&v, ty, max_len, &field)
                        .map_err(|e| e.with_on_error(profile_on_error.clone()))?;
                    if v.is_null() {
                        if spec.write_null.unwrap_or(false) && !spec.pii.unwrap_or(false) {
                            attributes.insert(name.clone(), Value::Null);
                            write_null_keys.push(name.clone());
                        }
                        continue;
                    }
                    if spec.pii.unwrap_or(false) {
                        pii_attributes.insert(name.clone(), v);
                    } else {
                        attributes.insert(name.clone(), v);
                    }
                }
            }
            // (3) attributes_from expansions, source keys ascending.
            if let Some(list) = &profile.attributes_from {
                for item in list {
                    let field = "profile.attributes_from".to_string();
                    let from_value = resolve_froms(&item.from, root, vars)
                        .into_iter()
                        .next()
                        .unwrap_or(Value::Null);
                    if from_value.is_null() {
                        continue;
                    }
                    let obj = from_value.as_object().ok_or_else(|| {
                        RowErr::new(
                            "import_map_type_coercion_failed",
                            &field,
                            "attributes_from.from must be an object",
                        )
                        .with_on_error(profile_on_error.clone())
                    })?;
                    let exclude: HashSet<String> = item
                        .exclude
                        .clone()
                        .unwrap_or_default()
                        .into_iter()
                        .collect();
                    let pii_keys: HashSet<String> =
                        item.pii.clone().unwrap_or_default().into_iter().collect();
                    let max_len = item.max_length.unwrap_or(4096) as usize;
                    for (src_key, src_val) in obj {
                        if exclude.contains(src_key) {
                            continue;
                        }
                        let renamed = item
                            .rename
                            .as_ref()
                            .and_then(|r| r.get(src_key))
                            .cloned()
                            .unwrap_or_else(|| src_key.clone());
                        let key_transform = item.key_transform.as_deref().unwrap_or("none");
                        let target_key = if key_transform == "snake_case" {
                            snake_case_key(&renamed)
                        } else {
                            renamed.clone()
                        };
                        let key_invalid = !valid_attr_name(&target_key);
                        let reserved = RESERVED_ATTRS.contains(&target_key.as_str());
                        if reserved {
                            return Err(RowErr::new(
                                "import_map_reserved_attribute",
                                &field,
                                "dynamic attribute key is reserved",
                            )
                            .with_on_error(profile_on_error.clone()));
                        }
                        if key_invalid {
                            let code = if key_transform == "none" {
                                "import_map_transform_failed"
                            } else {
                                "import_map_reserved_attribute"
                            };
                            return Err(RowErr::new(code, &field, "invalid attribute key")
                                .with_on_error(profile_on_error.clone()));
                        }
                        if let Value::String(s) = src_val {
                            if s.chars().count() > max_len {
                                return Err(RowErr::new(
                                    "import_map_value_too_long",
                                    &field,
                                    "attribute value exceeds max_length",
                                )
                                .with_on_error(profile_on_error.clone()));
                            }
                        }
                        if pii_keys.contains(src_key) {
                            pii_attributes.insert(target_key, src_val.clone());
                        } else {
                            if !src_val.is_null() {
                                write_null_keys.retain(|k| k != &target_key);
                            }
                            attributes.insert(target_key, src_val.clone());
                        }
                    }
                }
            }
        }
    }

    // (4) events.
    let mut events: Vec<MappedEvent> = Vec::new();
    let mut events_filtered: i64 = 0;
    if m.events_enabled() {
        let (mapped, filtered) =
            map_events(m, root, vars, import_id, now, retention_days, &identifiers)?;
        events = mapped;
        events_filtered = filtered;
    }
    let _ = ctx;
    Ok(RowOutcome {
        identifiers,
        attributes,
        write_null_keys,
        pii_attributes,
        events,
        events_filtered,
    })
}

fn map_events(
    m: &Mapping,
    root: &Value,
    vars: &RowVars,
    import_id: Uuid,
    now: DateTime<Utc>,
    retention_days: i64,
    identifiers: &[RawIdentifier],
) -> Result<(Vec<MappedEvent>, i64), RowErr> {
    let Some(ev) = m.dsl.events.as_ref() else {
        return Ok((Vec::new(), 0));
    };
    let on_error = ev.on_error.clone();
    let mode = ev.mode.as_deref().unwrap_or("row");
    let mut items: Vec<(Value, Option<i64>)> = Vec::new();
    if mode == "json_array" {
        let arr_path =
            parse_path(ev.array_path.as_deref().unwrap_or("$")).unwrap_or(PathExpr::Root);
        let arr = resolve_path(&arr_path, root, vars);
        match arr {
            Value::Null => return Ok((Vec::new(), 1)),
            Value::Array(list) => {
                if list.is_empty() {
                    return Ok((Vec::new(), 1));
                }
                for (i, item) in list.into_iter().enumerate() {
                    items.push((item, Some(i as i64)));
                }
            }
            _ => {
                return Err(RowErr::new(
                    "import_map_type_coercion_failed",
                    "events.array_path",
                    "array_path must resolve to an array",
                )
                .with_on_error(on_error));
            }
        }
    } else {
        items.push((root.clone(), None));
    }

    let mut out: Vec<MappedEvent> = Vec::new();
    let mut filtered: i64 = 0;
    for (item_root, item_index) in &items {
        let mut item_vars = vars.clone();
        item_vars.item_index = *item_index;
        match map_one_event(
            m,
            ev,
            root,
            item_root,
            &item_vars,
            import_id,
            now,
            retention_days,
            identifiers,
        ) {
            Ok(Some(me)) => out.push(me),
            Ok(None) => filtered += 1,
            Err(e) => return Err(e.with_on_error(on_error.clone())),
        }
    }
    Ok((out, filtered))
}

#[allow(clippy::too_many_arguments)]
fn map_one_event(
    m: &Mapping,
    ev: &EventsCfg,
    outer_root: &Value,
    item_root: &Value,
    vars: &RowVars,
    import_id: Uuid,
    now: DateTime<Utc>,
    retention_days: i64,
    identifiers: &[RawIdentifier],
) -> Result<Option<MappedEvent>, RowErr> {
    // Event name resolution (03 §5.6 steps 1-5).
    let name_spec = ev.name.as_ref();
    let src_name: Option<String> = match name_spec.and_then(|n| n.from.as_ref()) {
        Some(from) => {
            let v = resolve_froms(from, item_root, vars)
                .into_iter()
                .find(|v| !v.is_null())
                .unwrap_or(Value::Null);
            canonical_scalar(&v)
        }
        None => None,
    };
    let target: String = match &src_name {
        Some(src) => {
            // Filter globs on pre-map name; exclude wins.
            let (include, exclude) = match &ev.filter {
                Some(f) => (
                    f.include.clone().unwrap_or_else(|| vec!["*".into()]),
                    f.exclude.clone().unwrap_or_default(),
                ),
                None => (vec!["*".into()], Vec::new()),
            };
            if exclude.iter().any(|g| glob_match(g, src)) {
                return Ok(None);
            }
            if !include.iter().any(|g| glob_match(g, src)) {
                return Ok(None);
            }
            match name_spec.and_then(|n| n.map.as_ref()) {
                Some(map) if !map.is_empty() => match map.get(src) {
                    Some(t) => t.clone(),
                    None => {
                        let ou = name_spec
                            .and_then(|n| n.on_unmapped.as_deref())
                            .unwrap_or("error");
                        if ou == "skip" {
                            return Ok(None);
                        }
                        return Err(RowErr::new(
                            "import_row_event_name_not_allowed",
                            "events.name",
                            "event name has no mapping",
                        ));
                    }
                },
                _ => src.clone(),
            }
        }
        None => match name_spec.and_then(|n| n.default.clone()) {
            Some(d) => d,
            None => {
                return Err(RowErr::new(
                    "import_row_missing_event_name",
                    "events.name",
                    "no event name and no default",
                ));
            }
        },
    };
    if !valid_event_name(&target) {
        return Err(RowErr::new(
            "import_row_event_name_invalid",
            "events.name",
            "event type must be snake_case",
        ));
    }

    // occurred_at.
    let Some(occ) = ev.occurred_at.as_ref() else {
        return Err(RowErr::new(
            "import_map_missing_field",
            "events.occurred_at",
            "events.occurred_at is required",
        ));
    };
    let occ_field = "events.occurred_at".to_string();
    let occ_raw = occ
        .from
        .as_ref()
        .map(|f| {
            resolve_froms(f, item_root, vars)
                .into_iter()
                .find(|v| !v.is_null())
                .unwrap_or(Value::Null)
        })
        .unwrap_or(Value::Null);
    if occ_raw.is_null() || occ_raw.as_str() == Some("") {
        return Err(RowErr::new(
            "import_map_missing_field",
            &occ_field,
            "occurred_at resolved to null",
        ));
    }
    let formats = occ.formats.clone().unwrap_or_else(|| vec!["auto".into()]);
    let occurred_at =
        parse_date_value(&occ_raw, &formats, occ.pattern.as_deref()).ok_or_else(|| {
            RowErr::new(
                "import_map_date_parse_failed",
                &occ_field,
                "could not parse timestamp",
            )
        })?;
    if occurred_at > now + chrono::Duration::seconds(crate::ingestion::FUTURE_SKEW_SECONDS) {
        return Err(RowErr::new(
            "invalid_timestamp",
            &occ_field,
            "occurred_at is more than 300s in the future",
        ));
    }
    let cutoff = now - chrono::Duration::days(retention_days.max(0));
    if occurred_at < cutoff {
        return Err(RowErr::new(
            "event_out_of_retention",
            &occ_field,
            "occurred_at is before the retention cutoff",
        ));
    }

    // properties.
    let props_spec = ev.properties.as_ref();
    let (include, exclude, rename, max_bytes) = match props_spec {
        Some(p) => (
            p.include.clone().unwrap_or_else(|| vec!["*".into()]),
            p.exclude.clone().unwrap_or_default(),
            p.rename.clone().unwrap_or_default(),
            p.max_bytes.unwrap_or(32_768),
        ),
        None => (
            vec!["*".into()],
            Vec::new(),
            std::collections::BTreeMap::new(),
            32_768,
        ),
    };
    let from_path = props_spec.and_then(|p| p.from.as_deref()).unwrap_or("$");
    let from_expr = parse_path(from_path).unwrap_or(PathExpr::Root);
    let src_obj_val = resolve_path(&from_expr, item_root, vars);
    let src_obj: Map<String, Value> = match &src_obj_val {
        Value::Null => Map::new(),
        Value::Object(o) => o.clone(),
        _ => {
            return Err(RowErr::new(
                "import_map_type_coercion_failed",
                "events.properties.from",
                "properties source must be an object",
            ));
        }
    };
    let mut properties: Map<String, Value> = Map::new();
    for (k, v) in &src_obj {
        if !include.iter().any(|g| glob_match(g, k)) {
            continue;
        }
        if exclude.iter().any(|g| glob_match(g, k)) {
            continue;
        }
        let target_key = rename.get(k).cloned().unwrap_or_else(|| k.clone());
        properties.insert(target_key, v.clone());
    }
    if let Some(map) = props_spec.and_then(|p| p.map.as_ref()) {
        for (name, spec) in map {
            let field = format!("events.properties.map.{name}");
            let values = spec
                .from
                .as_ref()
                .map(|f| resolve_froms(f, item_root, vars))
                .unwrap_or_default();
            let xs = spec_transforms(&spec.transforms);
            let mut v = apply_transforms(&values, &xs, &field)?;
            v = apply_spec_default(v, &spec.default);
            let ty = spec.type_.as_deref().unwrap_or("string");
            let v = coerce_value(&v, ty, spec.max_length.unwrap_or(4096) as usize, &field)?;
            if v.is_null() {
                continue;
            }
            properties.insert(name.clone(), v);
        }
    }
    if properties.contains_key("__import_id") {
        return Err(RowErr::new(
            "import_map_reserved_attribute",
            "events.properties.__import_id",
            "__import_id is reserved for import tagging",
        ));
    }
    let props_value = Value::Object(properties);
    // DB CHECK caps properties at 32768 bytes; count the injected tag too.
    let effective_max = (max_bytes as usize).min(32_768);
    let tag_bytes = format!("\"__import_id\":\"{import_id}\"").len() + 1;
    let ser_len = serde_json::to_string(&props_value)
        .map(|s| s.len())
        .unwrap_or(usize::MAX);
    if ser_len + tag_bytes > effective_max && ser_len > 2 {
        return Err(RowErr::new(
            "import_row_properties_too_large",
            "events.properties",
            "serialized properties exceed max_bytes",
        ));
    }

    // dedupe / event_id (dedupe $ = outer row).
    let (event_id, message_id) = derive_dedupe(m, outer_root, vars, occurred_at)?;
    let anonymous_id = identifiers
        .iter()
        .find(|i| i.kind == IdentKind::AnonymousId)
        .map(|i| i.logical.clone());
    Ok(Some(MappedEvent {
        event_type: target,
        occurred_at,
        properties: props_value,
        message_id,
        anonymous_id,
        event_id,
    }))
}

fn derive_dedupe(
    m: &Mapping,
    outer_root: &Value,
    vars: &RowVars,
    occurred_at: DateTime<Utc>,
) -> Result<(Uuid, Option<String>), RowErr> {
    let ns = m.dedupe_namespace();
    let dd = m.dsl.dedupe.as_ref();
    let mode = dd.and_then(|d| d.mode.as_deref()).unwrap_or("hash");
    match mode {
        "none" => Ok((Uuid::now_v7(), None)),
        "source_id" => {
            let from = dd.and_then(|d| d.from.as_deref()).unwrap_or("$");
            let expr = parse_path(from).unwrap_or(PathExpr::Root);
            let v = resolve_path(&expr, outer_root, vars);
            if v.is_null() {
                return Err(RowErr::new(
                    "import_map_missing_field",
                    "dedupe.from",
                    "source_id resolved to null",
                ));
            }
            let s = canonical_scalar(&v).ok_or_else(|| {
                RowErr::new(
                    "import_map_type_coercion_failed",
                    "dedupe.from",
                    "source_id must be a scalar",
                )
            })?;
            if s.chars().count() > 100 {
                return Err(RowErr::new(
                    "import_map_value_too_long",
                    "dedupe.from",
                    "message_id exceeds 100 chars",
                ));
            }
            if is_canonical_uuid(&s) {
                let id = s
                    .to_lowercase()
                    .parse::<Uuid>()
                    .unwrap_or_else(|_| Uuid::now_v7());
                return Ok((id, Some(s)));
            }
            let material = format!("oe-import-event-v1\n{ns}\n{s}");
            Ok((derive_event_id(occurred_at, &material), Some(s)))
        }
        _ => {
            let fields: Vec<String> = dd
                .and_then(|d| d.fields.clone())
                .unwrap_or_else(|| vec!["$__file_sha256".into(), "$__row_number".into()]);
            let mut parts: Vec<String> = Vec::new();
            for f in &fields {
                let expr = parse_path(f).unwrap_or(PathExpr::Root);
                let v = resolve_path(&expr, outer_root, vars);
                parts.push(canonical_value(&v));
            }
            let material = format!("oe-import-event-v1\n{ns}\n{}", parts.join("\n"));
            Ok((derive_event_id(occurred_at, &material), None))
        }
    }
}

// ---------------------------------------------------------------------------
// Streaming record scanner (bounded memory, exact byte offsets)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct RawRecord {
    pub start: u64,
    pub bytes: Vec<u8>,
    pub oversize: bool,
    pub end: u64,
}

pub struct RecordScanner {
    file: std::fs::File,
    pending: Vec<u8>,
    pending_start: u64,
    pos: usize,
    eof: bool,
    bom_pending: bool,
}

impl RecordScanner {
    pub fn open(path: &Path, offset: u64) -> std::io::Result<Self> {
        let mut file = std::fs::File::open(path)?;
        file.seek(SeekFrom::Start(offset))?;
        Ok(RecordScanner {
            file,
            pending: Vec::with_capacity(64 * 1024),
            pending_start: offset,
            pos: 0,
            eof: false,
            bom_pending: offset == 0,
        })
    }

    pub fn position(&self) -> u64 {
        self.abs()
    }

    fn abs(&self) -> u64 {
        self.pending_start + self.pos as u64
    }

    /// Append one chunk; drains the consumed prefix first when at the end.
    fn fill(&mut self) -> std::io::Result<bool> {
        if self.eof {
            return Ok(false);
        }
        if self.pos > 0 {
            self.pending.drain(..self.pos);
            self.pending_start += self.pos as u64;
            self.pos = 0;
        }
        let mut chunk = [0u8; 64 * 1024];
        let n = self.file.read(&mut chunk)?;
        if n == 0 {
            self.eof = true;
            return Ok(false);
        }
        self.pending.extend_from_slice(&chunk[..n]);
        Ok(true)
    }

    fn byte_at(&mut self, idx: usize) -> std::io::Result<Option<u8>> {
        loop {
            if idx < self.pending.len() {
                return Ok(Some(self.pending[idx]));
            }
            if !self.fill()? {
                return Ok(None);
            }
        }
    }

    /// Next record. CSV mode is quote-aware; NDJSON mode is line-based.
    /// Bytes beyond `cap` are discarded in place (never buffered).
    pub fn next_record(
        &mut self,
        csv_mode: bool,
        cap: usize,
    ) -> std::io::Result<Option<RawRecord>> {
        // BOM strip on the very first record of a file.
        if self.bom_pending {
            self.bom_pending = false;
            if self.byte_at(2)?.is_some()
                && self.pending.len() >= 3
                && self.pending[0] == 0xEF
                && self.pending[1] == 0xBB
                && self.pending[2] == 0xBF
            {
                self.pos += 3;
            }
        }
        let start = self.abs();
        let mut out: Vec<u8> = Vec::new();
        let mut oversize = false;
        let mut in_quotes = false;
        let mut any = false;
        while let Some(b) = self.byte_at(self.pos)? {
            any = true;
            if csv_mode && in_quotes {
                if !oversize {
                    out.push(b);
                    if out.len() > cap {
                        oversize = true;
                    }
                }
                self.pos += 1;
                if b == b'"' {
                    match self.byte_at(self.pos)? {
                        Some(b'"') => {
                            if !oversize {
                                out.push(b'"');
                                if out.len() > cap {
                                    oversize = true;
                                }
                            }
                            self.pos += 1;
                        }
                        _ => in_quotes = false,
                    }
                }
                continue;
            }
            if csv_mode && b == b'"' {
                in_quotes = true;
                if !oversize {
                    out.push(b);
                    if out.len() > cap {
                        oversize = true;
                    }
                }
                self.pos += 1;
                continue;
            }
            if b == b'\n' {
                self.pos += 1;
                break;
            }
            if !oversize {
                out.push(b);
                if out.len() > cap {
                    oversize = true;
                }
            }
            self.pos += 1;
        }
        if !any {
            return Ok(None);
        }
        if out.last() == Some(&b'\r') {
            out.pop();
        }
        let end = self.abs();
        Ok(Some(RawRecord {
            start,
            bytes: out,
            oversize,
            end,
        }))
    }
}

pub fn sha256_file(path: &Path) -> std::io::Result<String> {
    let mut f = std::fs::File::open(path)?;
    let mut h = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
    }
    Ok(hex::encode(h.finalize()))
}

pub fn sanitize_file_name(name: &str) -> String {
    let sanitized: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '_'
            }
        })
        .collect();
    let trimmed = sanitized.trim_start_matches('.');
    let mut out = String::new();
    for c in trimmed.chars().take(128) {
        out.push(c);
    }
    while out.contains("..") {
        out = out.replace("..", ".");
    }
    let out = out.trim_start_matches('.');
    if out.is_empty() {
        "file".to_string()
    } else {
        out.to_string()
    }
}

// ---------------------------------------------------------------------------
// Row decoding (CSV via csv crate per bounded record; NDJSON via serde_json)
// ---------------------------------------------------------------------------

pub fn csv_fields(bytes: &[u8], cfg: &CsvCfg) -> Result<Vec<String>, csv::Error> {
    let escape = cfg
        .escape
        .as_deref()
        .and_then(|s| s.as_bytes().first().copied());
    let mut reader = csv::ReaderBuilder::new()
        .has_headers(false)
        .flexible(true)
        .delimiter(cfg.delimiter_byte())
        .quote(cfg.quote_byte())
        .escape(escape)
        .double_quote(true)
        .from_reader(std::io::Cursor::new(bytes));
    let mut rec = csv::StringRecord::new();
    if reader.read_record(&mut rec)? {
        Ok(rec.iter().map(|s| s.to_string()).collect())
    } else {
        Ok(Vec::new())
    }
}

/// Read + validate CSV headers (or configured columns). Job-level error.
pub fn read_csv_headers(path: &Path, m: &Mapping) -> Result<Vec<String>, ImportError> {
    let cfg = m.dsl.source.csv.clone().unwrap_or_default();
    if !cfg.header() {
        let cols = cfg.columns.clone().unwrap_or_default();
        validate_header_names(&cols, cfg.trim_headers())?;
        return Ok(cols);
    }
    let mut scanner = RecordScanner::open(path, 0)
        .map_err(|e| ImportError::new(500, "internal_error", &e.to_string()))?;
    for _ in 0..cfg.skip_rows() {
        let _ = scanner
            .next_record(false, 1 << 20)
            .map_err(|e| ImportError::new(500, "internal_error", &e.to_string()))?;
    }
    let rec = scanner
        .next_record(true, m.max_row_bytes())
        .map_err(|e| ImportError::new(500, "internal_error", &e.to_string()))?;
    let Some(rec) = rec else {
        return Ok(Vec::new());
    };
    let fields = csv_fields(&rec.bytes, &cfg).map_err(|_| {
        ImportError::problem(
            422,
            "import_dsl_invalid_value",
            "source.csv.columns",
            "malformed CSV header row",
        )
    })?;
    let headers: Vec<String> = if cfg.trim_headers() {
        fields.iter().map(|f| f.trim().to_string()).collect()
    } else {
        fields
    };
    validate_header_names(&headers, false)?;
    Ok(headers)
}

fn validate_header_names(headers: &[String], trim: bool) -> Result<(), ImportError> {
    let mut seen: HashSet<String> = HashSet::new();
    for h in headers {
        let name = if trim { h.trim() } else { h.as_str() };
        if name.is_empty() || !seen.insert(name.to_string()) {
            return Err(ImportError::problem(
                422,
                "import_dsl_invalid_value",
                "source.csv.columns",
                "duplicate or empty CSV header",
            ));
        }
    }
    Ok(())
}

#[derive(Debug, Clone)]
pub enum DecodedRow {
    Csv { fields: Vec<String> },
    Json { value: Value },
}

pub fn decode_row(
    m: &Mapping,
    headers: &[String],
    bytes: &[u8],
) -> Result<(DecodedRow, Value), RowErr> {
    let cfg = m.dsl.source.csv.clone().unwrap_or_default();
    if m.dsl.source.format == "ndjson" {
        let text = std::str::from_utf8(bytes)
            .map_err(|_| RowErr::new("import_row_malformed", "$", "invalid UTF-8"))?;
        let v: Value = serde_json::from_str(text)
            .map_err(|_| RowErr::new("import_row_malformed", "$", "invalid JSON"))?;
        if !v.is_object() {
            return Err(RowErr::new(
                "import_row_malformed",
                "$",
                "NDJSON row must be a JSON object",
            ));
        }
        return Ok((DecodedRow::Json { value: v.clone() }, v));
    }
    // CSV
    let fields = csv_fields(bytes, &cfg)
        .map_err(|_| RowErr::new("import_row_malformed", "$", "malformed CSV record"))?;
    if cfg.strict_columns() && fields.len() != headers.len() {
        return Err(RowErr::new(
            "import_row_malformed",
            "$",
            "column count mismatch",
        ));
    }
    let nulls = cfg.null_values();
    let mut map = Map::new();
    for (i, h) in headers.iter().enumerate() {
        let raw = fields.get(i);
        let val = match raw {
            Some(f) if !nulls.iter().any(|n| n == f) => Value::String(f.clone()),
            _ => Value::Null,
        };
        map.insert(h.clone(), val);
    }
    Ok((DecodedRow::Csv { fields }, Value::Object(map)))
}

// ---------------------------------------------------------------------------
// PII redaction for DLQ raw_row (03 §10.1)
// ---------------------------------------------------------------------------

pub struct Redactor {
    /// Full paths to redact inside JSON rows.
    pub paths: Vec<PathExpr>,
    /// Top-level keys to redact in CSV fields (by header name).
    pub top_keys: HashSet<String>,
}

impl Redactor {
    pub fn build(m: &Mapping) -> Self {
        let mut paths: Vec<PathExpr> = Vec::new();
        let mut top_keys: HashSet<String> = HashSet::new();
        let add_path = |raw: &Value, paths: &mut Vec<PathExpr>, top: &mut HashSet<String>| {
            for p in from_paths(raw) {
                if let Some(k) = path_top_key(&p) {
                    top.insert(k);
                }
                paths.push(p);
            }
        };
        if let Some(profile) = &m.dsl.profile {
            if let Some(ids) = &profile.identifiers {
                for id in ids {
                    add_path(&id.from, &mut paths, &mut top_keys);
                }
            }
            if let Some(attrs) = &profile.attributes {
                for spec in attrs.values() {
                    if spec.pii.unwrap_or(false) {
                        if let Some(f) = &spec.from {
                            add_path(f, &mut paths, &mut top_keys);
                        }
                    }
                }
            }
            if let Some(list) = &profile.attributes_from {
                for item in list {
                    for k in item.pii.clone().unwrap_or_default() {
                        top_keys.insert(k);
                    }
                }
            }
            for p in profile.pii_paths.clone().unwrap_or_default() {
                if let Ok(expr) = parse_path(&p) {
                    if let Some(k) = path_top_key(&expr) {
                        top_keys.insert(k);
                    }
                    paths.push(expr);
                }
            }
        }
        Redactor { paths, top_keys }
    }

    pub fn redact(&self, m: &Mapping, headers: &[String], decoded: &DecodedRow) -> String {
        match decoded {
            DecodedRow::Csv { fields } => {
                let delim = m
                    .dsl
                    .source
                    .csv
                    .as_ref()
                    .and_then(|c| c.delimiter.clone())
                    .unwrap_or_else(|| ",".to_string());
                let parts: Vec<String> = fields
                    .iter()
                    .enumerate()
                    .map(|(i, f)| {
                        let h = headers.get(i).map(|s| s.as_str()).unwrap_or("");
                        if self.top_keys.contains(h) {
                            "[REDACTED]".to_string()
                        } else {
                            f.clone()
                        }
                    })
                    .collect();
                parts.join(&delim)
            }
            DecodedRow::Json { value } => {
                let mut v = value.clone();
                for p in &self.paths {
                    redact_at_path(&mut v, p);
                }
                serde_json::to_string(&v).unwrap_or_default()
            }
        }
    }

    /// Fallback for malformed/too-large rows: naive delimiter split for CSV,
    /// lossy text otherwise. Truncated by caller.
    pub fn redact_lossy(&self, m: &Mapping, headers: &[String], bytes: &[u8]) -> String {
        let text = String::from_utf8_lossy(bytes).to_string();
        if m.dsl.source.format == "csv" {
            let delim = m
                .dsl
                .source
                .csv
                .as_ref()
                .and_then(|c| c.delimiter.clone())
                .unwrap_or_else(|| ",".to_string());
            let dchar = delim.chars().next().unwrap_or(',');
            let parts: Vec<&str> = text.split(dchar).collect();
            if parts.len() == headers.len() && !headers.is_empty() {
                return parts
                    .iter()
                    .enumerate()
                    .map(|(i, f)| {
                        if self.top_keys.contains(&headers[i]) {
                            "[REDACTED]"
                        } else {
                            f
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(&delim);
            }
        }
        text
    }
}

fn redact_at_path(v: &mut Value, path: &PathExpr) {
    match path {
        PathExpr::Root => *v = Value::String("[REDACTED]".into()),
        PathExpr::Var(_) => {}
        PathExpr::Segments(segs) => redact_segments(v, segs),
    }
}

fn redact_segments(v: &mut Value, segs: &[Segment]) {
    if segs.is_empty() {
        *v = Value::String("[REDACTED]".into());
        return;
    }
    match &segs[0] {
        Segment::Key(k) => {
            if let Value::Object(map) = v {
                if let Some(child) = map.get_mut(k) {
                    redact_segments(child, &segs[1..]);
                }
            }
        }
        Segment::Index(n) => {
            if let Value::Array(arr) = v {
                if let Some(child) = arr.get_mut(*n) {
                    redact_segments(child, &segs[1..]);
                }
            }
        }
    }
}

pub fn truncate_utf8(s: &str, cap: usize) -> (String, bool) {
    if s.len() <= cap {
        return (s.to_string(), false);
    }
    let mut end = cap;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    (s[..end].to_string(), true)
}

// ---------------------------------------------------------------------------
// Options + create_import (POST /v1/imports core)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct ResolvedOptions {
    pub dry_run: bool,
    pub dry_run_id: Option<Uuid>,
    pub allow_errors: bool,
    pub backfill: bool,
    pub suppress_triggers: bool,
    pub sample_rows: i64,
    pub max_rows: Option<i64>,
}

pub fn resolve_options(raw: &Value) -> Result<ResolvedOptions, ImportError> {
    let obj = raw.as_object().ok_or_else(|| {
        ImportError::problem(
            422,
            "invalid_payload",
            "options",
            "options must be a JSON object",
        )
    })?;
    const KNOWN: &[&str] = &[
        "dry_run",
        "dry_run_id",
        "allow_errors",
        "backfill",
        "suppress_triggers",
        "sample_rows",
        "max_rows",
    ];
    for k in obj.keys() {
        if !KNOWN.contains(&k.as_str()) {
            return Err(ImportError::problem(
                422,
                "import_options_unknown_field",
                &format!("options.{k}"),
                "unknown option",
            ));
        }
    }
    let get_bool = |k: &str, default: bool| -> Result<bool, ImportError> {
        match obj.get(k) {
            None | Some(Value::Null) => Ok(default),
            Some(Value::Bool(b)) => Ok(*b),
            _ => Err(ImportError::problem(
                422,
                "import_options_invalid_value",
                &format!("options.{k}"),
                "option must be a boolean",
            )),
        }
    };
    let dry_run = get_bool("dry_run", true)?;
    let allow_errors = get_bool("allow_errors", false)?;
    let backfill = get_bool("backfill", true)?;
    let suppress = get_bool("suppress_triggers", true)?;
    if backfill && !suppress {
        return Err(ImportError::problem(
            422,
            "import_options_conflict",
            "options.suppress_triggers",
            "backfill=true requires suppress_triggers=true",
        ));
    }
    let dry_run_id = match obj.get("dry_run_id") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.parse::<Uuid>().map_err(|_| {
            ImportError::problem(
                422,
                "import_options_invalid_value",
                "options.dry_run_id",
                "dry_run_id must be a UUID",
            )
        })?),
        _ => {
            return Err(ImportError::problem(
                422,
                "import_options_invalid_value",
                "options.dry_run_id",
                "dry_run_id must be a UUID string",
            ));
        }
    };
    let sample_rows = match obj.get("sample_rows") {
        None | Some(Value::Null) => DEFAULT_SAMPLE_ROWS,
        Some(v) => v
            .as_i64()
            .filter(|n| (1..=MAX_SAMPLE_ROWS).contains(n))
            .ok_or_else(|| {
                ImportError::problem(
                    422,
                    "import_options_invalid_value",
                    "options.sample_rows",
                    "sample_rows must be 1..10000",
                )
            })?,
    };
    let max_rows = match obj.get("max_rows") {
        None | Some(Value::Null) => None,
        Some(v) => Some(v.as_i64().filter(|n| *n >= 1).ok_or_else(|| {
            ImportError::problem(
                422,
                "import_options_invalid_value",
                "options.max_rows",
                "max_rows must be >= 1",
            )
        })?),
    };
    Ok(ResolvedOptions {
        dry_run,
        dry_run_id,
        allow_errors,
        backfill,
        suppress_triggers: suppress,
        sample_rows,
        max_rows,
    })
}

pub fn compute_fingerprint(
    mapping_sha256: &str,
    opts: &ResolvedOptions,
    files: &[(String, i64, String)],
) -> String {
    let mut lines: Vec<String> = vec![
        "v1".to_string(),
        format!("mapping_sha256={mapping_sha256}"),
        format!("suppress_triggers={}", opts.suppress_triggers),
        format!("backfill={}", opts.backfill),
    ];
    for (i, (name, size, sha)) in files.iter().enumerate() {
        lines.push(format!("file[{i}]:name={name};size={size};sha256={sha}"));
    }
    let joined = lines.join("\n") + "\n";
    format!("sha256:{}", hex::encode(Sha256::digest(joined.as_bytes())))
}

#[derive(Debug, Clone)]
pub struct StagedFile {
    pub file_name: String,
    pub size_bytes: i64,
    pub sha256: String,
    pub staging_path: PathBuf,
    pub declared_sha256: Option<String>,
}

#[derive(Debug, Clone)]
pub struct CreateImportInput {
    pub mapping_bytes: Vec<u8>,
    pub options: Value,
    pub files: Vec<StagedFile>,
    pub idempotency_key: Option<String>,
    pub created_by: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ImportRuntime {
    pub import_dir: PathBuf,
    pub keys: IdentityKeys,
    pub retention_days: i64,
    pub dry_run_validity_hours: i64,
    pub max_concurrent: i64,
}

impl ImportRuntime {
    pub async fn from_config(pool: &PgPool, cfg: &Config) -> Self {
        let import_dir = std::env::var("OPENENGAGE_IMPORT_DIR")
            .ok()
            .filter(|s| !s.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(&cfg.export_dir).join("imports"));
        let retention_days = std::env::var("OPENENGAGE_RAW_RETENTION_DAYS")
            .ok()
            .and_then(|v| v.parse::<i64>().ok())
            .unwrap_or(30)
            .clamp(7, 90);
        let dry_run_validity_hours = std::env::var("OPENENGAGE_IMPORT_VALIDITY_HOURS")
            .ok()
            .and_then(|v| v.parse::<i64>().ok())
            .unwrap_or(24)
            .clamp(1, 168);
        let max_concurrent = std::env::var("OPENENGAGE_IMPORT_MAX_CONCURRENT_IMPORTS")
            .ok()
            .and_then(|v| v.parse::<i64>().ok())
            .unwrap_or(MAX_CONCURRENT_IMPORTS)
            .clamp(1, 10);
        ImportRuntime {
            import_dir,
            keys: IdentityKeys {
                pii_hash_key: cfg.pii_hash_key.clone(),
                master_key: cfg.master_key.clone(),
                kdl: crate::security::kdl_pool(pool, cfg)
                    .await
                    .unwrap_or_else(|_| pool.clone()),
            },
            retention_days,
            dry_run_validity_hours,
            max_concurrent,
        }
    }
}

fn fsync_dir(path: &Path) {
    if let Ok(d) = std::fs::File::open(path) {
        let _ = d.sync_all();
    }
}

/// Create an import job + files + `import.batch` queue row in one tx.
/// Staged files are moved under `<import_dir>/<import_id>/` before commit.
pub async fn create_import(
    pool: &PgPool,
    runtime: &ImportRuntime,
    input: CreateImportInput,
) -> Result<ImportJob, ImportError> {
    if input.mapping_bytes.len() > MAX_MAPPING_BYTES {
        return Err(ImportError::problem(
            413,
            "payload_too_large",
            "mapping",
            "mapping exceeds 1 MiB",
        ));
    }
    if input.files.is_empty() {
        return Err(ImportError::problem(
            422,
            "invalid_payload",
            "file",
            "at least one file part is required",
        )
        .with_errors(vec![prob("file", "import_files_required", "no file part")]));
    }
    if input.files.len() > MAX_FILES_PER_JOB {
        return Err(
            ImportError::problem(422, "invalid_payload", "file", "too many files").with_errors(
                vec![prob("file", "import_too_many_files", "more than 20 files")],
            ),
        );
    }
    let mut total: i64 = 0;
    let mut seen_sha: HashSet<String> = HashSet::new();
    for f in &input.files {
        if f.size_bytes > MAX_FILE_BYTES {
            return Err(ImportError::problem(
                413,
                "payload_too_large",
                "file",
                "file exceeds max_file_bytes",
            )
            .with_errors(vec![prob(
                "file",
                "import_file_too_large",
                "file too large",
            )]));
        }
        total += f.size_bytes;
        if total > MAX_TOTAL_BYTES_PER_JOB {
            return Err(ImportError::problem(
                413,
                "payload_too_large",
                "file",
                "total size exceeds max_total_bytes_per_job",
            )
            .with_errors(vec![prob(
                "file",
                "import_total_size_exceeded",
                "total too large",
            )]));
        }
        if !seen_sha.insert(f.sha256.clone()) {
            return Err(ImportError::problem(
                422,
                "invalid_payload",
                "file",
                "duplicate file content in one job",
            )
            .with_errors(vec![prob(
                "file",
                "import_duplicate_file",
                "same SHA-256 twice",
            )]));
        }
        if let Some(declared) = &f.declared_sha256 {
            if declared.to_lowercase() != f.sha256.to_lowercase() {
                return Err(ImportError::problem(
                    422,
                    "invalid_payload",
                    "file",
                    "declared SHA-256 does not match content",
                )
                .with_errors(vec![prob(
                    "file",
                    "import_checksum_mismatch",
                    "checksum mismatch",
                )]));
            }
        }
    }
    let opts = resolve_options(&input.options)?;
    let (mapping_json, _mapping) =
        parse_and_validate_mapping(&input.mapping_bytes).map_err(|errs| ImportError {
            status: 422,
            code: "invalid_payload".to_string(),
            detail: "mapping validation failed".to_string(),
            errors: errs,
        })?;
    let mapping_sha256 = hex::encode(Sha256::digest(&input.mapping_bytes));
    let file_fps: Vec<(String, i64, String)> = input
        .files
        .iter()
        .map(|f| {
            (
                sanitize_file_name(&f.file_name),
                f.size_bytes,
                f.sha256.clone(),
            )
        })
        .collect();
    let fingerprint = compute_fingerprint(&mapping_sha256, &opts, &file_fps);

    // Idempotent replay (single-org, key-scoped; fingerprint must match).
    if let Some(key) = &input.idempotency_key {
        let existing: Option<(Uuid, String)> = sqlx::query_as(
            "SELECT import_id, input_fingerprint FROM app.import_jobs WHERE idempotency_key = $1",
        )
        .bind(key)
        .fetch_optional(pool)
        .await?;
        if let Some((eid, efp)) = existing {
            if efp == fingerprint {
                return db::get_job(pool, eid)
                    .await?
                    .ok_or_else(|| ImportError::new(500, "internal_error", "job vanished"));
            }
            return Err(ImportError::new(
                409,
                "idempotency_key_conflict",
                "Idempotency-Key was used with a different request",
            ));
        }
    }

    let import_id = Uuid::now_v7();
    let final_dir = runtime.import_dir.join(import_id.to_string());
    std::fs::create_dir_all(&final_dir)
        .map_err(|e| ImportError::new(500, "internal_error", &e.to_string()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&final_dir, std::fs::Permissions::from_mode(0o700));
    }
    let cleanup = |dir: &Path| {
        let _ = std::fs::remove_dir_all(dir);
    };
    let mut new_files: Vec<db::NewImportFile> = Vec::new();
    for (i, f) in input.files.iter().enumerate() {
        let san = sanitize_file_name(&f.file_name);
        let dest = final_dir.join(format!("{i}-{san}"));
        if let Err(e) = std::fs::rename(&f.staging_path, &dest) {
            cleanup(&final_dir);
            return Err(ImportError::new(500, "internal_error", &e.to_string()));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&dest, std::fs::Permissions::from_mode(0o600));
        }
        if let Ok(file) = std::fs::File::open(&dest) {
            let _ = file.sync_all();
        }
        new_files.push(db::NewImportFile {
            file_index: i as i32,
            file_name: san,
            storage_path: dest.to_string_lossy().to_string(),
            size_bytes: f.size_bytes,
            sha256: f.sha256.clone(),
        });
    }
    fsync_dir(&final_dir);

    let mut conn = pool.acquire().await?;
    let mut tx = conn.begin().await?;
    let active = db::lock_and_count_active(&mut tx).await?;
    if active >= runtime.max_concurrent {
        tx.rollback().await?;
        cleanup(&final_dir);
        return Err(ImportError::new(
            409,
            "import_concurrent_limit_reached",
            "too many active imports",
        ));
    }
    // Dry-run gate (03 §9.1).
    let mut dry_run_passed_copy: Option<bool> = None;
    if !opts.dry_run {
        let Some(drid) = opts.dry_run_id else {
            tx.rollback().await?;
            cleanup(&final_dir);
            return Err(ImportError {
                status: 422,
                code: "import_dry_run_required".to_string(),
                detail: "A completed dry-run with the same input is required before starting a real import.".to_string(),
                errors: vec![prob(
                    "options.dry_run_id",
                    "import_dry_run_required",
                    "Provide dry_run_id of a completed dry_run=true import over the same files and mapping.",
                )],
            });
        };
        let dq = db::get_job_conn(&mut tx, drid).await?;
        let Some(dq) = dq.filter(|j| j.dry_run && j.state == "completed") else {
            tx.rollback().await?;
            cleanup(&final_dir);
            return Err(ImportError::problem(
                422,
                "import_dry_run_not_found",
                "options.dry_run_id",
                "dry-run job not found or not completed",
            ));
        };
        if dq.input_fingerprint != fingerprint {
            tx.rollback().await?;
            cleanup(&final_dir);
            return Err(ImportError::problem(
                422,
                "import_dry_run_mismatch",
                "options.dry_run_id",
                "dry-run input fingerprint does not match",
            ));
        }
        let done_at = dq.completed_at.unwrap_or(dq.created_at);
        if done_at < Utc::now() - chrono::Duration::hours(runtime.dry_run_validity_hours) {
            tx.rollback().await?;
            cleanup(&final_dir);
            return Err(ImportError::problem(
                422,
                "import_dry_run_expired",
                "options.dry_run_id",
                "dry-run is older than the validity window",
            ));
        }
        dry_run_passed_copy = dq.dry_run_passed;
        if dq.dry_run_passed != Some(true) && !opts.allow_errors {
            tx.rollback().await?;
            cleanup(&final_dir);
            return Err(ImportError::problem(
                422,
                "import_dry_run_has_errors",
                "options.dry_run_id",
                "dry-run did not pass; pass allow_errors to proceed",
            ));
        }
    }
    let job = db::NewImportJob {
        import_id,
        idempotency_key: input.idempotency_key.clone(),
        dry_run: opts.dry_run,
        dry_run_id: if opts.dry_run { None } else { opts.dry_run_id },
        dry_run_passed: if opts.dry_run {
            None
        } else {
            dry_run_passed_copy
        },
        source_type: _mapping.dsl.source.format.clone(),
        provider: _mapping.provider().to_string(),
        mapping: mapping_json,
        mapping_sha256: mapping_sha256.clone(),
        input_fingerprint: fingerprint.clone(),
        options: input.options.clone(),
        backfill: opts.backfill,
        suppress_triggers: opts.suppress_triggers,
        total_bytes: total,
        created_by: input.created_by.clone(),
    };
    let created_by_actor = input.created_by.clone();
    if let Err(e) = db::insert_job_and_queue(&mut tx, &job, &new_files).await {
        tx.rollback().await?;
        cleanup(&final_dir);
        return Err(e.into());
    }
    let audit_payload = serde_json::json!({
        "import_id": import_id.to_string(),
        "dry_run": opts.dry_run,
        "source_type": job.source_type,
        "provider": job.provider,
        "file_count": new_files.len(),
        "total_bytes": total,
        "input_fingerprint": fingerprint,
        "suppress_triggers": opts.suppress_triggers,
        "backfill": opts.backfill,
        "sample_rows": opts.sample_rows,
    });
    let (actor_type, actor_id) = match &created_by_actor {
        Some(id) => ("api_key", Some(id.as_str())),
        None => ("system", None),
    };
    if let Err(e) = db::insert_audit(
        &mut tx,
        "import.created",
        actor_type,
        actor_id,
        Some("import"),
        Some(&import_id.to_string()),
        &audit_payload,
    )
    .await
    {
        tx.rollback().await?;
        cleanup(&final_dir);
        return Err(e.into());
    }
    tx.commit().await?;
    db::get_job(pool, import_id)
        .await?
        .ok_or_else(|| ImportError::new(500, "internal_error", "job missing after create"))
}

// ---------------------------------------------------------------------------
// Job JSON (03 §8.1)
// ---------------------------------------------------------------------------

pub fn job_json(job: &ImportJob, files: Option<&[ImportFile]>) -> Value {
    let percent = if job.total_bytes == 0 {
        100.0
    } else {
        ((job.bytes_processed as f64 * 100.0) / job.total_bytes as f64 * 100.0).round() / 100.0
    };
    let mut v = serde_json::json!({
        "import_id": job.import_id.to_string(),
        "state": job.state,
        "dry_run": job.dry_run,
        "dry_run_id": job.dry_run_id.map(|u| u.to_string()),
        "dry_run_passed": job.dry_run_passed,
        "source_type": job.source_type,
        "provider": job.provider,
        "dsl_version": job.dsl_version,
        "mapping_sha256": job.mapping_sha256,
        "input_fingerprint": job.input_fingerprint,
        "backfill": job.backfill,
        "suppress_triggers": job.suppress_triggers,
        "file_count": job.file_count,
        "total_bytes": job.total_bytes,
        "rows_read": job.rows_read,
        "rows_ok": job.rows_ok,
        "rows_skipped": job.rows_skipped,
        "rows_errored": job.rows_errored,
        "events_filtered": job.events_filtered,
        "profiles_created": job.profiles_created,
        "profiles_matched": job.profiles_matched,
        "profiles_merged": job.profiles_merged,
        "profiles_quarantined": job.profiles_quarantined,
        "events_ingested": job.events_ingested,
        "events_duplicate": job.events_duplicate,
        "bytes_processed": job.bytes_processed,
        "percent_complete": percent,
        "rows_per_second": 0,
        "eta_seconds": Value::Null,
        "error_summary": {
            "total": job.rows_errored,
            "by_code": job.errors_by_code,
        },
        "parity_status": job.parity_status.clone().unwrap_or_else(|| "pending".into()),
        "warnings": job.warnings,
        "report_path": Value::Null,
        "last_error": job.last_error,
        "created_by": job.created_by,
        "created_at": format_ts(job.created_at),
        "started_at": job.started_at.map(format_ts),
        "updated_at": format_ts(job.updated_at),
        "completed_at": job.completed_at.map(format_ts),
    });
    if let Some(files) = files {
        let arr: Vec<Value> = files
            .iter()
            .map(|f| {
                serde_json::json!({
                    "file_index": f.file_index,
                    "file_name": f.file_name,
                    "size_bytes": f.size_bytes,
                    "sha256": f.sha256,
                    "byte_offset": f.byte_offset,
                    "row_number": f.row_number,
                    "rows_read": f.rows_read,
                    "state": f.state,
                })
            })
            .collect();
        if let Value::Object(map) = &mut v {
            map.insert("files".to_string(), Value::Array(arr));
        }
    }
    v
}

// ---------------------------------------------------------------------------
// Worker tick: claim import.batch, process batches, checkpoint per batch
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub enum TickOutcome {
    Idle,
    Completed(Uuid),
    Failed(Uuid),
    Paused(Uuid),
    BatchLimit(Uuid),
}

pub async fn tick(pool: &PgPool, cfg: &Config) -> Result<TickOutcome, ImportError> {
    let runtime = ImportRuntime::from_config(pool, cfg).await;
    tick_inner(pool, &runtime, None).await
}

pub async fn tick_with_runtime(
    pool: &PgPool,
    runtime: &ImportRuntime,
) -> Result<TickOutcome, ImportError> {
    tick_inner(pool, runtime, None).await
}

async fn tick_inner(
    pool: &PgPool,
    runtime: &ImportRuntime,
    max_batches: Option<usize>,
) -> Result<TickOutcome, ImportError> {
    let Some(claimed) = db::claim_import_job(pool).await? else {
        return Ok(TickOutcome::Idle);
    };
    let import_id: Uuid = claimed
        .payload
        .get("import_id")
        .and_then(|v| v.as_str())
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| {
            ImportError::new(500, "internal_error", "queue payload missing import_id")
        })?;

    // Transition pending -> running (+audit) or observe terminal/paused.
    {
        let mut conn = pool.acquire().await?;
        let mut tx = conn.begin().await?;
        let job = db::get_job_conn(&mut tx, import_id).await?;
        let Some(job) = job else {
            tx.rollback().await?;
            db::complete_queue_job(
                pool,
                claimed.job_id,
                claimed.lease_id,
                &serde_json::json!({"outcome":"missing"}),
            )
            .await?;
            return Ok(TickOutcome::Idle);
        };
        match job.state.as_str() {
            "pending" => {
                db::mark_running(&mut tx, import_id).await?;
                let _ = db::insert_audit(
                    &mut tx,
                    "import.started",
                    "system",
                    Some("import-worker"),
                    Some("import"),
                    Some(&import_id.to_string()),
                    &serde_json::json!({"import_id": import_id.to_string(), "attempt": claimed.attempt}),
                )
                .await;
                tx.commit().await?;
            }
            "running" => {
                db::touch_attempt(&mut tx, import_id).await?;
                tx.commit().await?;
            }
            other => {
                tx.rollback().await?;
                db::complete_queue_job(
                    pool,
                    claimed.job_id,
                    claimed.lease_id,
                    &serde_json::json!({"outcome": other}),
                )
                .await?;
                return Ok(TickOutcome::Paused(import_id));
            }
        }
    }

    let job = db::get_job(pool, import_id)
        .await?
        .ok_or_else(|| ImportError::new(500, "internal_error", "job vanished"))?;
    let files = db::get_files(pool, import_id).await?;
    // Checksum re-verification before reading (03 §6.7).
    for f in &files {
        let actual = sha256_file(Path::new(&f.storage_path))
            .map_err(|e| ImportError::new(500, "internal_error", &e.to_string()))?;
        if actual != f.sha256 {
            let last = serde_json::json!({
                "code": "import_file_checksum_mismatch",
                "message": "file bytes changed after upload",
                "file_index": f.file_index,
            });
            fail_job_with_audit(pool, import_id, &last).await?;
            db::fail_queue_job(
                pool,
                claimed.job_id,
                claimed.lease_id,
                "import_file_checksum_mismatch",
            )
            .await?;
            return Ok(TickOutcome::Failed(import_id));
        }
    }
    let mapping = mapping_from_value(job.mapping.clone()).map_err(|errs| ImportError {
        status: 500,
        code: "internal_error".to_string(),
        detail: format!("stored mapping invalid: {:?}", errs.first()),
        errors: Vec::new(),
    })?;
    let opts = resolve_options(&job.options).unwrap_or(ResolvedOptions {
        dry_run: job.dry_run,
        dry_run_id: job.dry_run_id,
        allow_errors: false,
        backfill: job.backfill,
        suppress_triggers: job.suppress_triggers,
        sample_rows: DEFAULT_SAMPLE_ROWS,
        max_rows: None,
    });
    match process_job(
        pool,
        runtime,
        &claimed,
        &job,
        &files,
        &mapping,
        &opts,
        max_batches,
    )
    .await
    {
        Ok(outcome) => Ok(outcome),
        Err(e) => {
            let last = serde_json::json!({"code": e.code, "message": e.detail});
            let _ = fail_job_with_audit(pool, import_id, &last).await;
            db::fail_queue_job(pool, claimed.job_id, claimed.lease_id, &e.code).await?;
            Err(e)
        }
    }
}

async fn fail_job_with_audit(
    pool: &PgPool,
    import_id: Uuid,
    last_error: &Value,
) -> Result<(), ImportError> {
    let mut conn = pool.acquire().await?;
    let mut tx = conn.begin().await?;
    db::fail_job(&mut tx, import_id, last_error).await?;
    let _ = db::insert_audit(
        &mut tx,
        "import.failed",
        "system",
        Some("import-worker"),
        Some("import"),
        Some(&import_id.to_string()),
        &serde_json::json!({"import_id": import_id.to_string(), "last_error": last_error}),
    )
    .await;
    tx.commit().await?;
    Ok(())
}

#[derive(Default)]
struct RunState {
    dry_failed: bool,
    seen_created: HashSet<(String, String)>,
    seen_event_ids: HashSet<Uuid>,
    /// Partition days already ensured during this run (the per-row DDL
    /// check is skipped; a rollback ends the run, dropping this state).
    ensured_days: HashSet<String>,
}

enum Prepared {
    Ok(Box<RowOutcome>),
    Err(RowErr),
}

struct BatchItem {
    prepared: Prepared,
    vars: RowVars,
    decoded: Option<DecodedRow>,
    raw_lossy: Option<Vec<u8>>,
}

enum FlushOutcome {
    Committed,
    Paused,
    FailJob(Value),
    DryPassedFalse,
}

fn effective_on_error(m: &Mapping, e: &RowErr) -> String {
    e.on_error.clone().unwrap_or_else(|| m.global_on_error())
}

fn bump_error(delta_map: &mut Map<String, Value>, code: &str) {
    let cur = delta_map.get(code).and_then(|v| v.as_i64()).unwrap_or(0);
    delta_map.insert(code.to_string(), Value::Number((cur + 1).into()));
}

fn stored_pairs(ids: &[RawIdentifier], runtime: &ImportRuntime) -> Vec<(String, String)> {
    ids.iter()
        .map(|i| {
            let stored = match i.kind {
                IdentKind::Email | IdentKind::Phone => hex::encode(identity::pii_hash_bytes(
                    &runtime.keys,
                    i.kind.as_str(),
                    &i.logical,
                )),
                _ => i.logical.clone(),
            };
            (i.kind.as_str().to_string(), stored)
        })
        .collect()
}

#[allow(clippy::too_many_arguments)]
async fn process_job(
    pool: &PgPool,
    runtime: &ImportRuntime,
    claimed: &db::ClaimedJob,
    job: &ImportJob,
    files: &[ImportFile],
    mapping: &Mapping,
    opts: &ResolvedOptions,
    max_batches: Option<usize>,
) -> Result<TickOutcome, ImportError> {
    let import_id = job.import_id;
    let dry = job.dry_run;
    let blocked = {
        let mut conn = pool.acquire().await?;
        db::blocked_values(&mut conn).await
    };
    let ctx = IdentityCtx {
        keys: &runtime.keys,
        blocked: &blocked,
    };
    let redactor = Redactor::build(mapping);
    let mut state = RunState::default();
    let mut batches_done: usize = 0;
    let mut sample_read_total: i64 = 0;
    let started_at = Utc::now();
    let mut warnings: Vec<String> = Vec::new();
    let mut path_null_tracker: HashMap<String, bool> = HashMap::new();

    'files: for file in files {
        let is_csv = job.source_type == "csv";
        let headers: Vec<String> = if is_csv {
            read_csv_headers(Path::new(&file.storage_path), mapping)?
        } else {
            Vec::new()
        };
        let start_offset: u64 = if dry {
            0
        } else {
            file.byte_offset.max(0) as u64
        };
        let start_row: i64 = if dry { 0 } else { file.row_number };
        let mut scanner = RecordScanner::open(Path::new(&file.storage_path), start_offset)
            .map_err(|e| ImportError::new(500, "internal_error", &e.to_string()))?;
        if is_csv && start_offset == 0 {
            let csv_cfg = mapping.dsl.source.csv.clone().unwrap_or_default();
            for _ in 0..csv_cfg.skip_rows() {
                let _ = scanner
                    .next_record(false, 1 << 20)
                    .map_err(|e| ImportError::new(500, "internal_error", &e.to_string()))?;
            }
            if csv_cfg.header() {
                let _ = scanner
                    .next_record(true, mapping.max_row_bytes())
                    .map_err(|e| ImportError::new(500, "internal_error", &e.to_string()))?;
            }
        }
        let mut row_number = start_row;
        let mut prev_offset = start_offset;
        let mut last_record_end = start_offset;
        let mut items: Vec<BatchItem> = Vec::new();
        let mut file_exhausted = false;

        loop {
            if dry && sample_read_total >= opts.sample_rows {
                break;
            }
            let Some(rec) = scanner
                .next_record(is_csv, mapping.max_row_bytes())
                .map_err(|e| ImportError::new(500, "internal_error", &e.to_string()))?
            else {
                file_exhausted = true;
                break;
            };
            if !is_csv && rec.bytes.is_empty() {
                // Blank NDJSON line: skipped, not counted (when enabled).
                let skip_blank = mapping
                    .dsl
                    .source
                    .ndjson
                    .as_ref()
                    .and_then(|n| n.skip_blank_lines)
                    .unwrap_or(true);
                if skip_blank {
                    continue;
                }
            }
            row_number += 1;
            if dry {
                sample_read_total += 1;
            }
            let vars = RowVars {
                file_index: i64::from(file.file_index),
                file_name: file.file_name.clone(),
                file_sha256: file.sha256.clone(),
                row_number,
                byte_offset: rec.start as i64,
                item_index: None,
            };
            last_record_end = rec.end;
            let prepared: Prepared = if rec.oversize {
                Prepared::Err(RowErr::new(
                    "import_row_too_large",
                    "$",
                    "record exceeds size limit",
                ))
            } else {
                match decode_row(mapping, &headers, &rec.bytes) {
                    Err(e) => Prepared::Err(e),
                    Ok((_decoded_row, row_value)) => {
                        register_path_nulls(&row_value, mapping, &mut path_null_tracker);
                        match map_row(
                            mapping,
                            &row_value,
                            &vars,
                            &ctx,
                            import_id,
                            Utc::now(),
                            runtime.retention_days,
                        ) {
                            Ok(out) => Prepared::Ok(Box::new(out)),
                            Err(e) => Prepared::Err(e),
                        }
                    }
                }
            };
            let decoded = if rec.oversize {
                None
            } else {
                decode_row(mapping, &headers, &rec.bytes)
                    .ok()
                    .map(|(d, _)| d)
            };
            let has_decoded = decoded.is_some();
            items.push(BatchItem {
                prepared,
                vars,
                decoded,
                raw_lossy: if has_decoded {
                    None
                } else {
                    Some(rec.bytes.clone())
                },
            });
            if items.len() >= mapping.rows_per_batch() {
                let done = false;
                let take = std::mem::take(&mut items);
                let outcome = flush_batch(
                    pool,
                    runtime,
                    claimed,
                    job,
                    mapping,
                    &ctx,
                    &redactor,
                    &headers,
                    file,
                    take,
                    rec.end,
                    done,
                    prev_offset,
                    &mut state,
                )
                .await?;
                prev_offset = rec.end;
                batches_done += 1;
                match outcome {
                    FlushOutcome::Committed => {}
                    FlushOutcome::Paused => {
                        return paused_outcome(pool, claimed, import_id).await;
                    }
                    FlushOutcome::FailJob(last) => {
                        fail_job_with_audit(pool, import_id, &last).await?;
                        db::fail_queue_job(
                            pool,
                            claimed.job_id,
                            claimed.lease_id,
                            "import_row_error_fail",
                        )
                        .await?;
                        return Ok(TickOutcome::Failed(import_id));
                    }
                    FlushOutcome::DryPassedFalse => {
                        break 'files;
                    }
                }
                if let Some(limit) = max_batches {
                    if batches_done >= limit {
                        db::complete_queue_job(
                            pool,
                            claimed.job_id,
                            claimed.lease_id,
                            &serde_json::json!({"outcome": "batch_limit"}),
                        )
                        .await?;
                        return Ok(TickOutcome::BatchLimit(import_id));
                    }
                }
            }
        }

        // Final flush for this file (also marks completed on EOF). Also
        // flushes the partial sample when the dry-run cap stopped the loop.
        let take = std::mem::take(&mut items);
        let final_offset: u64 = if file_exhausted && !dry {
            file.size_bytes.max(0) as u64
        } else {
            last_record_end
        };
        if !take.is_empty() || (file_exhausted && !dry) {
            let outcome = flush_batch(
                pool,
                runtime,
                claimed,
                job,
                mapping,
                &ctx,
                &redactor,
                &headers,
                file,
                take,
                final_offset,
                file_exhausted && !dry,
                prev_offset,
                &mut state,
            )
            .await?;
            batches_done += 1;
            match outcome {
                FlushOutcome::Committed => {}
                FlushOutcome::Paused => {
                    return paused_outcome(pool, claimed, import_id).await;
                }
                FlushOutcome::FailJob(last) => {
                    fail_job_with_audit(pool, import_id, &last).await?;
                    db::fail_queue_job(
                        pool,
                        claimed.job_id,
                        claimed.lease_id,
                        "import_row_error_fail",
                    )
                    .await?;
                    return Ok(TickOutcome::Failed(import_id));
                }
                FlushOutcome::DryPassedFalse => break 'files,
            }
        }
        if dry && sample_read_total >= opts.sample_rows {
            break;
        }
    }

    // Warnings: paths null for every sampled row (dry-run); unmapped CSV columns.
    for (path, seen_nonnull) in &path_null_tracker {
        if !*seen_nonnull {
            warnings.push(format!(
                "path '{path}' resolved to null for all sampled rows"
            ));
        }
    }
    if job.source_type == "csv" {
        if let Ok(headers) = read_csv_headers(Path::new(&files[0].storage_path), mapping) {
            let referenced = referenced_top_keys(mapping);
            let has_spread = mapping
                .dsl
                .profile
                .as_ref()
                .and_then(|p| p.attributes_from.as_ref())
                .is_some_and(|l| l.iter().any(|i| i.from == Value::String("$".into())));
            if !has_spread {
                for h in &headers {
                    if !referenced.contains(h) {
                        warnings.push(format!("column '{h}' is not mapped"));
                    }
                }
            }
        }
    }

    if dry {
        let passed = !state.dry_failed;
        let fresh = db::get_job(pool, import_id)
            .await?
            .unwrap_or_else(|| job.clone());
        let elapsed = (Utc::now() - started_at).num_milliseconds().max(1) as f64 / 1000.0;
        let rps_sampled = if fresh.rows_read > 0 {
            (fresh.rows_read as f64 / elapsed).round() as i64
        } else {
            0
        };
        let expected_rows = mapping
            .dsl
            .parity
            .as_ref()
            .and_then(|p| p.expected.as_ref())
            .and_then(|e| e.rows);
        let (total_rows, total_rows_source) = match expected_rows {
            Some(r) => (r, "expected"),
            None => {
                let est = if fresh.rows_read > 0 && fresh.bytes_processed > 0 {
                    (job.total_bytes as f64
                        / (fresh.bytes_processed as f64 / fresh.rows_read as f64))
                        .floor() as i64
                } else {
                    fresh.rows_read
                };
                (est, "estimated")
            }
        };
        let sample_errors = db::list_all_errors(pool, import_id, None, 50).await?;
        // Fresh warnings replace any previous (dry-run is single-pass).
        let warnings_value: Vec<Value> =
            warnings.iter().map(|w| Value::String(w.clone())).collect();
        let report = serde_json::json!({
            "report_version": 1,
            "import_id": import_id.to_string(),
            "generated_at": format_ts(Utc::now()),
            "dry_run": true,
            "dry_run_id": Value::Null,
            "status": if passed { "passed" } else { "failed" },
            "dry_run_passed": passed,
            "rows_read": fresh.rows_read,
            "rows_ok": fresh.rows_ok,
            "rows_skipped": fresh.rows_skipped,
            "rows_errored": fresh.rows_errored,
            "events_filtered": fresh.events_filtered,
            "profiles_created": fresh.profiles_created,
            "profiles_matched": fresh.profiles_matched,
            "profiles_merged": fresh.profiles_merged,
            "profiles_quarantined": fresh.profiles_quarantined,
            "events_ingested": fresh.events_ingested,
            "events_duplicate": fresh.events_duplicate,
            "estimate": {
                "total_rows": total_rows,
                "total_rows_source": total_rows_source,
                "total_bytes": job.total_bytes,
                "rows_per_second_sampled": rps_sampled,
                "estimated_seconds": if rps_sampled > 0 { total_rows as f64 / rps_sampled as f64 } else { 0.0 },
            },
            "warnings": warnings_value.clone(),
            "sample_errors": sample_errors.iter().map(error_json).collect::<Vec<_>>(),
            "error_summary": {"total": fresh.rows_errored, "by_code": fresh.errors_by_code},
        });
        {
            let mut conn = pool.acquire().await?;
            let mut tx = conn.begin().await?;
            db::finish_job(
                &mut tx,
                import_id,
                Some(passed),
                None,
                Some(&report),
                &Value::Array(warnings_value),
                None,
            )
            .await?;
            let _ = db::insert_audit(
                &mut tx,
                "import.dry_run_completed",
                "system",
                Some("import-worker"),
                Some("import"),
                Some(&import_id.to_string()),
                &serde_json::json!({"import_id": import_id.to_string(), "dry_run_passed": passed}),
            )
            .await;
            tx.commit().await?;
        }
        db::complete_queue_job(
            pool,
            claimed.job_id,
            claimed.lease_id,
            &serde_json::json!({"outcome":"completed"}),
        )
        .await?;
        return Ok(TickOutcome::Completed(import_id));
    }

    // Real run: parity then finish.
    let (report, status) = compute_parity(pool, runtime, import_id, mapping).await?;
    {
        let fresh = db::get_job(pool, import_id).await?;
        let warnings_value = fresh
            .as_ref()
            .map(|j| j.warnings.clone())
            .unwrap_or_else(|| Value::Array(vec![]));
        let mut conn = pool.acquire().await?;
        let mut tx = conn.begin().await?;
        db::finish_job(
            &mut tx,
            import_id,
            None,
            Some(&status),
            Some(&report),
            &warnings_value,
            None,
        )
        .await?;
        let _ = db::insert_audit(
            &mut tx,
            "import.completed",
            "system",
            Some("import-worker"),
            Some("import"),
            Some(&import_id.to_string()),
            &serde_json::json!({"import_id": import_id.to_string(), "parity_status": status}),
        )
        .await;
        if status == "fail" {
            let _ = db::insert_audit(
                &mut tx,
                "import.parity_failed",
                "system",
                Some("import-worker"),
                Some("import"),
                Some(&import_id.to_string()),
                &serde_json::json!({"import_id": import_id.to_string(), "checks": report.get("checks")}),
            )
            .await;
        }
        tx.commit().await?;
    }
    db::complete_queue_job(
        pool,
        claimed.job_id,
        claimed.lease_id,
        &serde_json::json!({"outcome":"completed"}),
    )
    .await?;
    Ok(TickOutcome::Completed(import_id))
}

fn register_path_nulls(row: &Value, m: &Mapping, tracker: &mut HashMap<String, bool>) {
    let mut paths: Vec<String> = Vec::new();
    if let Some(p) = &m.dsl.profile {
        if let Some(ids) = &p.identifiers {
            for id in ids {
                match &id.from {
                    Value::String(s) => paths.push(s.clone()),
                    Value::Array(a) => {
                        for v in a {
                            if let Some(s) = v.as_str() {
                                paths.push(s.to_string());
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
    }
    for p in paths {
        if p.starts_with("$__") {
            continue;
        }
        if let Ok(expr) = parse_path(&p) {
            let v = resolve_path(&expr, row, &RowVars::default());
            let entry = tracker.entry(p).or_insert(false);
            if !v.is_null() {
                *entry = true;
            }
        }
    }
}

fn referenced_top_keys(m: &Mapping) -> HashSet<String> {
    let mut out: HashSet<String> = HashSet::new();
    let add_from = |from: &Value, out: &mut HashSet<String>| {
        for k in from_top_keys(from) {
            out.insert(k);
        }
    };
    if let Some(p) = &m.dsl.profile {
        if let Some(ids) = &p.identifiers {
            for id in ids {
                add_from(&id.from, &mut out);
            }
        }
        if let Some(attrs) = &p.attributes {
            for spec in attrs.values() {
                if let Some(f) = &spec.from {
                    add_from(f, &mut out);
                }
            }
        }
    }
    if let Some(e) = &m.dsl.events {
        for from in [
            e.name.as_ref().and_then(|n| n.from.as_ref()),
            e.occurred_at.as_ref().and_then(|o| o.from.as_ref()),
            e.properties
                .as_ref()
                .and_then(|p| p.map.as_ref())
                .map(|_| &Value::Null),
        ]
        .into_iter()
        .flatten()
        {
            add_from(from, &mut out);
        }
        if let Some(props) = &e.properties {
            if let Some(map) = &props.map {
                for spec in map.values() {
                    if let Some(f) = &spec.from {
                        add_from(f, &mut out);
                    }
                }
            }
        }
    }
    out
}

async fn paused_outcome(
    pool: &PgPool,
    claimed: &db::ClaimedJob,
    import_id: Uuid,
) -> Result<TickOutcome, ImportError> {
    let state = db::get_job(pool, import_id)
        .await?
        .map(|j| j.state)
        .unwrap_or_else(|| "paused".into());
    db::complete_queue_job(
        pool,
        claimed.job_id,
        claimed.lease_id,
        &serde_json::json!({"outcome": state}),
    )
    .await?;
    Ok(TickOutcome::Paused(import_id))
}

#[allow(clippy::too_many_arguments)]
async fn flush_batch(
    pool: &PgPool,
    runtime: &ImportRuntime,
    claimed: &db::ClaimedJob,
    job: &ImportJob,
    mapping: &Mapping,
    ctx: &IdentityCtx<'_>,
    redactor: &Redactor,
    headers: &[String],
    file: &ImportFile,
    items: Vec<BatchItem>,
    new_offset: u64,
    file_done: bool,
    prev_offset: u64,
    state: &mut RunState,
) -> Result<FlushOutcome, ImportError> {
    let dry = job.dry_run;
    let mut delta = CounterDelta {
        bytes_processed: (new_offset as i64 - prev_offset as i64).max(0),
        ..Default::default()
    };
    let mut errors_delta: Map<String, Value> = Map::new();
    let mut new_samples: Vec<Value> = Vec::new();
    let sample_cap = mapping.sample_size();
    let mut conn = pool.acquire().await?;
    let mut tx = conn.begin().await?;
    // Remaining sample budget across batches (first N ok rows overall).
    let existing_samples = db::get_job_conn(&mut tx, job.import_id)
        .await
        .ok()
        .flatten()
        .and_then(|j| j.sample_rows.as_array().map(|a| a.len()))
        .unwrap_or(0);
    let sample_budget = sample_cap.saturating_sub(existing_samples);

    for item in &items {
        delta.rows_read += 1;
        // Helper closures can't borrow tx mutably across awaits easily; inline logic.
        match &item.prepared {
            Prepared::Err(e) => {
                let eff = effective_on_error(mapping, e);
                if eff == "fail" {
                    if dry {
                        state.dry_failed = true;
                        tx.rollback().await?;
                        return Ok(FlushOutcome::DryPassedFalse);
                    }
                    tx.rollback().await?;
                    let last = serde_json::json!({
                        "code": "import_row_error_fail",
                        "message": e.message,
                        "file_index": file.file_index,
                        "row_number": item.vars.row_number,
                        "byte_offset": item.vars.byte_offset,
                        "at": format_ts(Utc::now()),
                        "cause_code": e.code,
                    });
                    return Ok(FlushOutcome::FailJob(last));
                }
                delta.rows_errored += 1;
                if e.code == "import_profile_identity_conflict" {
                    delta.profiles_quarantined += 1;
                }
                bump_error(&mut errors_delta, &e.code);
                if eff == "quarantine" {
                    let raw = match &item.decoded {
                        Some(d) => redactor.redact(mapping, headers, d),
                        None => redactor.redact_lossy(
                            mapping,
                            headers,
                            item.raw_lossy.as_deref().unwrap_or(b""),
                        ),
                    };
                    let (raw_trunc, truncated) = truncate_utf8(&raw, mapping.truncate_bytes());
                    db::insert_error(
                        &mut tx,
                        &db::NewImportError {
                            import_id: job.import_id,
                            file_index: file.file_index,
                            file_name: file.file_name.clone(),
                            row_number: item.vars.row_number,
                            byte_offset: item.vars.byte_offset,
                            error_code: e.code.clone(),
                            message: e.message.clone(),
                            field: Some(e.field.clone()),
                            raw_row: Some(raw_trunc),
                            raw_row_truncated: truncated,
                            dry_run: dry,
                        },
                    )
                    .await?;
                }
            }
            Prepared::Ok(out) => {
                if dry {
                    match dry_row_outcome(&mut tx, runtime, out, &mut delta, state).await {
                        Ok(new_sample) => {
                            if let Some(s) = new_sample {
                                if new_samples.len() < sample_budget {
                                    new_samples.push(s);
                                }
                                delta.rows_ok += 1;
                            } else {
                                delta.rows_skipped += 1;
                            }
                        }
                        Err(dry_err) => {
                            // Convert classification errors into DLQ rows.
                            delta.rows_errored += 1;
                            if dry_err.code == "import_profile_identity_conflict" {
                                delta.profiles_quarantined += 1;
                            }
                            bump_error(&mut errors_delta, &dry_err.code);
                            let raw = match &item.decoded {
                                Some(d) => redactor.redact(mapping, headers, d),
                                None => String::new(),
                            };
                            let (raw_trunc, truncated) =
                                truncate_utf8(&raw, mapping.truncate_bytes());
                            db::insert_error(
                                &mut tx,
                                &db::NewImportError {
                                    import_id: job.import_id,
                                    file_index: file.file_index,
                                    file_name: file.file_name.clone(),
                                    row_number: item.vars.row_number,
                                    byte_offset: item.vars.byte_offset,
                                    error_code: dry_err.code.clone(),
                                    message: dry_err.message.clone(),
                                    field: Some(dry_err.field.clone()),
                                    raw_row: Some(raw_trunc),
                                    raw_row_truncated: truncated,
                                    dry_run: true,
                                },
                            )
                            .await?;
                        }
                    }
                    continue;
                }
                // Real run row.
                match apply_real_row(
                    &mut tx,
                    runtime,
                    ctx,
                    job,
                    out,
                    file,
                    item,
                    &mut delta,
                    &mut new_samples,
                    sample_budget,
                    &mut state.ensured_days,
                )
                .await
                {
                    Ok(()) => {}
                    Err(RowOutcomeError::RowErr(e)) => {
                        let eff = effective_on_error(mapping, &e);
                        if eff == "fail" {
                            tx.rollback().await?;
                            let last = serde_json::json!({
                                "code": "import_row_error_fail",
                                "message": e.message,
                                "file_index": file.file_index,
                                "row_number": item.vars.row_number,
                                "byte_offset": item.vars.byte_offset,
                                "at": format_ts(Utc::now()),
                                "cause_code": e.code,
                            });
                            return Ok(FlushOutcome::FailJob(last));
                        }
                        delta.rows_errored += 1;
                        if e.code == "import_profile_identity_conflict" {
                            delta.profiles_quarantined += 1;
                        }
                        bump_error(&mut errors_delta, &e.code);
                        if eff == "quarantine" {
                            let raw = match &item.decoded {
                                Some(d) => redactor.redact(mapping, headers, d),
                                None => redactor.redact_lossy(
                                    mapping,
                                    headers,
                                    item.raw_lossy.as_deref().unwrap_or(b""),
                                ),
                            };
                            let (raw_trunc, truncated) =
                                truncate_utf8(&raw, mapping.truncate_bytes());
                            db::insert_error(
                                &mut tx,
                                &db::NewImportError {
                                    import_id: job.import_id,
                                    file_index: file.file_index,
                                    file_name: file.file_name.clone(),
                                    row_number: item.vars.row_number,
                                    byte_offset: item.vars.byte_offset,
                                    error_code: e.code.clone(),
                                    message: e.message.clone(),
                                    field: Some(e.field.clone()),
                                    raw_row: Some(raw_trunc),
                                    raw_row_truncated: truncated,
                                    dry_run: false,
                                },
                            )
                            .await?;
                        }
                    }
                    Err(RowOutcomeError::Fatal(e)) => {
                        tx.rollback().await?;
                        return Err(e);
                    }
                }
            }
        }
    }

    let file_state = if file_done { "completed" } else { "running" };
    let file_row_number = items
        .last()
        .map(|i| i.vars.row_number)
        .unwrap_or(file.row_number);
    let applied = db::apply_batch_counters(
        &mut tx,
        job.import_id,
        file.file_index,
        new_offset as i64,
        file_row_number,
        file_state,
        &delta,
        &Value::Object(errors_delta),
        &Value::Array(new_samples),
    )
    .await?;
    if !applied {
        tx.rollback().await?;
        return Ok(FlushOutcome::Paused);
    }
    let renewed = db::renew_lease(&mut tx, claimed.job_id, claimed.lease_id).await?;
    if !renewed {
        tx.rollback().await?;
        return Ok(FlushOutcome::Paused);
    }
    tx.commit().await?;

    // Thresholds after committed batch (real + dry sampling semantics).
    let eh = mapping.dsl.error_handling.as_ref();
    let max_errors = eh.and_then(|e| e.max_errors).unwrap_or(10_000);
    let max_rate = eh.and_then(|e| e.max_error_rate).unwrap_or(0.05);
    let eff_max_rows = opts_max_rows(mapping, job);
    if let Some(fresh) = db::get_job(pool, job.import_id).await? {
        let rate_hit = max_rate > 0.0
            && fresh.rows_read > 0
            && (fresh.rows_errored as f64 / fresh.rows_read as f64) > max_rate;
        let count_hit = max_errors > 0 && fresh.rows_errored > max_errors as i64;
        let rows_hit = fresh.rows_read > eff_max_rows;
        if count_hit || rate_hit || rows_hit {
            if dry {
                state.dry_failed = true;
                return Ok(FlushOutcome::DryPassedFalse);
            }
            let last = serde_json::json!({
                "code": "import_error_threshold_exceeded",
                "message": "error threshold or max_rows exceeded",
            });
            return Ok(FlushOutcome::FailJob(last));
        }
    }
    Ok(FlushOutcome::Committed)
}

fn opts_max_rows(mapping: &Mapping, job: &ImportJob) -> i64 {
    let dsl_cap = mapping.max_rows();
    match job.options.get("max_rows").and_then(|v| v.as_i64()) {
        Some(o) if o >= 1 => dsl_cap.min(o),
        _ => dsl_cap,
    }
}

enum RowOutcomeError {
    RowErr(RowErr),
    Fatal(ImportError),
}

#[allow(clippy::too_many_arguments)]
async fn apply_real_row(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    runtime: &ImportRuntime,
    ctx: &IdentityCtx<'_>,
    job: &ImportJob,
    out: &RowOutcome,
    file: &ImportFile,
    item: &BatchItem,
    delta: &mut CounterDelta,
    new_samples: &mut Vec<Value>,
    sample_cap: usize,
    ensured_days: &mut HashSet<String>,
) -> Result<(), RowOutcomeError> {
    let mut profile_written = false;
    let mut user_id: Option<String> = None;
    if !out.identifiers.is_empty() {
        let pairs = stored_pairs(&out.identifiers, runtime);
        let (kind, _owner) = db::resolve_readonly(tx, &pairs)
            .await
            .map_err(|e| RowOutcomeError::Fatal(e.into()))?;
        if kind == "erased" {
            return Err(RowOutcomeError::RowErr(RowErr::new(
                "import_row_identifier_erased",
                "profile.identifiers",
                "identifier belongs to an erased profile",
            )));
        }
        let inputs: Vec<IdentifierInput> = out
            .identifiers
            .iter()
            .map(|i| IdentifierInput {
                kind: i.kind,
                value: i.raw.clone(),
            })
            .collect();
        let attrs: Map<String, Value> = out.attributes.clone();
        let vault: Map<String, Value> = out.pii_attributes.clone();
        let resolution = identity::resolve(tx, ctx.keys, &inputs, Some(&attrs), &vault, "system")
            .await
            .map_err(|e| match e {
                identity::IdentityError::Blocked => RowOutcomeError::RowErr(RowErr::new(
                    "identifier_blocked",
                    "profile.identifiers",
                    "identifier value is blocked",
                )),
                identity::IdentityError::Invalid(_) => RowOutcomeError::RowErr(RowErr::new(
                    "import_row_invalid_identifier",
                    "profile.identifiers",
                    "identifier failed normalization or validation",
                )),
                identity::IdentityError::UserErased => RowOutcomeError::RowErr(RowErr::new(
                    "import_row_identifier_erased",
                    "profile.identifiers",
                    "identifier belongs to an erased profile",
                )),
                other => RowOutcomeError::Fatal(ImportError::new(
                    500,
                    "internal_error",
                    &other.to_string(),
                )),
            })?;
        if resolution.quarantined {
            return Err(RowOutcomeError::RowErr(RowErr::new(
                "import_profile_identity_conflict",
                "profile.identifiers",
                "identifiers resolve to different existing profiles",
            )));
        }
        match kind.as_str() {
            "created" => delta.profiles_created += 1,
            "conflict" => delta.profiles_merged += 1,
            _ => delta.profiles_matched += 1,
        }
        profile_written = true;
        user_id = Some(resolution.user_id);
    }

    let mut event_written = false;
    let mut first_event_id: Option<Uuid> = None;
    if let Some(uid) = &user_id {
        for ev in &out.events {
            let day = ev.occurred_at.format("%Y%m%d").to_string();
            if !ensured_days.contains(&day) {
                db::ensure_event_partition(tx, &day)
                    .await
                    .map_err(|e| RowOutcomeError::Fatal(e.into()))?;
                ensured_days.insert(day);
            }
            let inserted = db::insert_import_event(
                tx,
                ev.event_id,
                ev.occurred_at,
                uid,
                &ev.event_type,
                &ev.properties,
                ev.message_id.as_deref(),
                ev.anonymous_id.as_deref(),
                job.import_id,
            )
            .await
            .map_err(|e| RowOutcomeError::Fatal(e.into()))?;
            if inserted {
                delta.events_ingested += 1;
            } else {
                delta.events_duplicate += 1;
            }
            event_written = true;
            if first_event_id.is_none() {
                first_event_id = Some(ev.event_id);
            }
        }
        // Dirty users are recorded even when triggers are suppressed (03 §6.4).
        // With suppress_triggers=false the journey runtime owns signalling;
        // import never writes sends itself.
        db::upsert_dirty_user(tx, uid)
            .await
            .map_err(|e| RowOutcomeError::Fatal(e.into()))?;
    }
    delta.events_filtered += out.events_filtered;

    if profile_written || event_written {
        delta.rows_ok += 1;
        if new_samples.len() < sample_cap {
            if let Some(uid) = &user_id {
                new_samples.push(serde_json::json!({
                    "file_index": file.file_index,
                    "byte_offset": item.vars.byte_offset,
                    "row_number": item.vars.row_number,
                    "user_id": uid,
                    "event_id": first_event_id.map(|u| u.to_string()),
                }));
            }
        }
    } else {
        delta.rows_skipped += 1;
    }
    Ok(())
}

async fn dry_row_outcome(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    runtime: &ImportRuntime,
    out: &RowOutcome,
    delta: &mut CounterDelta,
    state: &mut RunState,
) -> Result<Option<Value>, RowErr> {
    let mut profile_would_write = false;
    let mut sample_user: Option<String> = None;
    if !out.identifiers.is_empty() {
        let pairs = stored_pairs(&out.identifiers, runtime);
        let (kind, owner) = db::resolve_readonly(tx, &pairs).await.map_err(|e| {
            RowErr::new("import_batch_failed", "profile.identifiers", &e.to_string())
        })?;
        match kind.as_str() {
            "erased" => {
                return Err(RowErr::new(
                    "import_row_identifier_erased",
                    "profile.identifiers",
                    "identifier belongs to an erased profile",
                ));
            }
            "conflict" => {
                return Err(RowErr::new(
                    "import_profile_identity_conflict",
                    "profile.identifiers",
                    "identifiers resolve to different existing profiles",
                ));
            }
            "created" => {
                // Within-sample: a second row with the same new identifiers
                // would match the profile the first row would have created.
                let seen = out.identifiers.iter().any(|i| {
                    state
                        .seen_created
                        .contains(&(i.kind.as_str().to_string(), i.logical.clone()))
                });
                if seen {
                    delta.profiles_matched += 1;
                } else {
                    delta.profiles_created += 1;
                    for i in &out.identifiers {
                        state
                            .seen_created
                            .insert((i.kind.as_str().to_string(), i.logical.clone()));
                    }
                }
                profile_would_write = true;
            }
            _ => {
                delta.profiles_matched += 1;
                profile_would_write = true;
                sample_user = owner;
            }
        }
    }
    let mut event_would_write = false;
    let mut first_event_id: Option<Uuid> = None;
    for ev in &out.events {
        if state.seen_event_ids.contains(&ev.event_id)
            || db::dedupe_or_event_exists(tx, ev.event_id, ev.occurred_at)
                .await
                .map_err(|e| RowErr::new("import_batch_failed", "events", &e.to_string()))?
        {
            delta.events_duplicate += 1;
        } else {
            delta.events_ingested += 1;
        }
        state.seen_event_ids.insert(ev.event_id);
        event_would_write = true;
        if first_event_id.is_none() {
            first_event_id = Some(ev.event_id);
        }
    }
    delta.events_filtered += out.events_filtered;
    if profile_would_write || event_would_write {
        Ok(Some(serde_json::json!({
            "user_id": sample_user,
            "event_id": first_event_id.map(|u| u.to_string()),
        })))
    } else {
        Ok(None)
    }
}

// ---------------------------------------------------------------------------
// Parity (03 §11)
// ---------------------------------------------------------------------------

fn sha256_hex(s: &str) -> String {
    hex::encode(Sha256::digest(s.as_bytes()))
}

pub async fn compute_parity(
    pool: &PgPool,
    runtime: &ImportRuntime,
    import_id: Uuid,
    mapping: &Mapping,
) -> Result<(Value, String), ImportError> {
    let job = db::get_job(pool, import_id)
        .await?
        .ok_or_else(|| ImportError::new(404, "import_not_found", "import not found"))?;
    let files = db::get_files(pool, import_id).await?;
    let ctx_blocked = {
        let mut conn = pool.acquire().await?;
        db::blocked_values(&mut conn).await
    };
    let ctx = IdentityCtx {
        keys: &runtime.keys,
        blocked: &ctx_blocked,
    };

    let mut checks: Vec<Value> = Vec::new();
    let accounted = job.rows_ok + job.rows_skipped + job.rows_errored;
    checks.push(check_json(
        "rows_accounted",
        job.rows_read == accounted,
        Value::Number(job.rows_read.into()),
        Value::Number(accounted.into()),
        "equal",
    ));
    // Per-file accounting from report._per_file merged with files table.
    let per_file_stored: Map<String, Value> = job
        .report
        .as_ref()
        .and_then(|r| r.get("_per_file"))
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|e| {
                    e.get("file_index")
                        .and_then(|v| v.as_i64())
                        .map(|idx| (idx.to_string(), e.clone()))
                })
                .collect()
        })
        .unwrap_or_default();
    let mut per_file_report: Vec<Value> = Vec::new();
    let mut per_file_source: i64 = 0;
    let mut per_file_oe: i64 = 0;
    for f in &files {
        let stored = per_file_stored.get(&f.file_index.to_string());
        let (ok, sk, er) = match stored {
            Some(s) => (
                s.get("rows_ok").and_then(|v| v.as_i64()).unwrap_or(0),
                s.get("rows_skipped").and_then(|v| v.as_i64()).unwrap_or(0),
                s.get("rows_errored").and_then(|v| v.as_i64()).unwrap_or(0),
            ),
            None => (0, 0, 0),
        };
        per_file_source += f.rows_read;
        per_file_oe += ok + sk + er;
        per_file_report.push(serde_json::json!({
            "file_index": f.file_index,
            "rows_read": f.rows_read,
            "rows_ok": ok,
            "rows_skipped": sk,
            "rows_errored": er,
        }));
    }
    checks.push(check_json(
        "per_file_rows_accounted",
        per_file_source == per_file_oe,
        Value::Number(per_file_source.into()),
        Value::Number(per_file_oe.into()),
        "equal",
    ));

    let max_rate = mapping
        .dsl
        .parity
        .as_ref()
        .and_then(|p| p.max_error_rate)
        .or_else(|| {
            mapping
                .dsl
                .error_handling
                .as_ref()
                .and_then(|e| e.max_error_rate)
        })
        .unwrap_or(0.05);
    let rate = if job.rows_read > 0 {
        job.rows_errored as f64 / job.rows_read as f64
    } else {
        0.0
    };
    checks.push(check_json(
        "error_rate",
        rate <= max_rate,
        serde_json::json!(rate),
        serde_json::json!(rate),
        &format!("<= {max_rate}"),
    ));

    let events_mode = mapping
        .dsl
        .events
        .as_ref()
        .and_then(|e| e.mode.clone())
        .unwrap_or_else(|| "row".into());
    if mapping.events_enabled() && events_mode == "row" {
        let source = job.rows_ok + job.rows_skipped;
        let oe = job.events_ingested + job.events_duplicate + job.events_filtered;
        checks.push(check_json(
            "events_accounted",
            source == oe,
            Value::Number(source.into()),
            Value::Number(oe.into()),
            "equal",
        ));
    }

    let expected = mapping
        .dsl
        .parity
        .as_ref()
        .and_then(|p| p.expected.as_ref());
    if let Some(exp) = expected {
        if let Some(r) = exp.rows {
            checks.push(check_json(
                "expected_rows",
                r == job.rows_read,
                Value::Number(r.into()),
                Value::Number(job.rows_read.into()),
                "equal",
            ));
        }
        if let Some(p) = exp.profiles {
            let oe = job.profiles_created + job.profiles_matched + job.profiles_merged;
            checks.push(check_json(
                "expected_profiles",
                p == oe,
                Value::Number(p.into()),
                Value::Number(oe.into()),
                "equal",
            ));
        }
        if let Some(ev) = exp.events {
            let oe = job.events_ingested + job.events_duplicate;
            checks.push(check_json(
                "expected_events",
                ev == oe,
                Value::Number(ev.into()),
                Value::Number(oe.into()),
                "equal",
            ));
        }
    }

    // Sample re-verification + identifier hash.
    let sample_rows: Vec<Value> = job
        .sample_rows
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .take(mapping.sample_size())
        .collect();
    let max_missing = mapping
        .dsl
        .parity
        .as_ref()
        .and_then(|p| p.max_sample_missing)
        .unwrap_or(0) as i64;
    let mut source_id_strings: HashSet<String> = HashSet::new();
    let mut found_id_strings: HashSet<String> = HashSet::new();
    let mut diffs: Vec<Value> = Vec::new();
    let mut found_rows: i64 = 0;
    let mut conn = pool.acquire().await?;
    for sample in &sample_rows {
        let file_index = sample
            .get("file_index")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        let byte_offset = sample
            .get("byte_offset")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        let row_number = sample
            .get("row_number")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        let expected_user = sample.get("user_id").and_then(|v| v.as_str()).unwrap_or("");
        let expected_event = sample
            .get("event_id")
            .and_then(|v| v.as_str())
            .and_then(|s| s.parse::<Uuid>().ok());
        let file = files.iter().find(|f| i64::from(f.file_index) == file_index);
        let mut row_ok = true;
        let mut issue = "identifier_not_found";
        match file {
            Some(file) => {
                match sample_identifiers(
                    pool,
                    runtime,
                    mapping,
                    &ctx,
                    file,
                    byte_offset,
                    row_number,
                )
                .await
                {
                    Ok(ids) => {
                        for id in &ids {
                            source_id_strings.insert(format!(
                                "{}:{}",
                                id.kind.as_str(),
                                id.logical
                            ));
                        }
                        for id in &ids {
                            let pairs = stored_pairs(std::slice::from_ref(id), runtime);
                            let (kind, owner) = db::resolve_readonly(&mut conn, &pairs)
                                .await
                                .unwrap_or_else(|_| ("created".into(), None));
                            let found =
                                kind != "created" && owner.as_deref() == Some(expected_user);
                            if found {
                                found_id_strings.insert(format!(
                                    "{}:{}",
                                    id.kind.as_str(),
                                    id.logical
                                ));
                            } else {
                                row_ok = false;
                            }
                        }
                        if let Some(eid) = expected_event {
                            let exists = db::event_exists_by_id(&mut conn, eid)
                                .await
                                .unwrap_or(false);
                            if !exists {
                                row_ok = false;
                                issue = "event_not_found";
                            }
                        }
                    }
                    Err(_) => {
                        row_ok = false;
                        issue = "sample_reread_failed";
                    }
                }
            }
            None => {
                row_ok = false;
            }
        }
        if row_ok {
            found_rows += 1;
        } else {
            diffs.push(serde_json::json!({
                "file_index": file_index,
                "byte_offset": byte_offset,
                "row_number": row_number,
                "event_id": sample.get("event_id"),
                "user_id": sample.get("user_id"),
                "issue": issue,
            }));
        }
    }
    let missing = sample_rows.len() as i64 - found_rows;
    checks.push(check_json(
        "sample_verified",
        missing <= max_missing,
        Value::Number((sample_rows.len() as i64).into()),
        Value::Number(found_rows.into()),
        &format!("missing <= {max_missing}"),
    ));
    let identifier_hash = |set: &HashSet<String>| -> String {
        let mut items: Vec<String> = set.iter().cloned().collect();
        items.sort();
        let digests: Vec<String> = items.iter().map(|s| sha256_hex(s)).collect();
        format!("sha256:{}", sha256_hex(&digests.join("\n")))
    };
    let hash_source = identifier_hash(&source_id_strings);
    let hash_db = identifier_hash(&found_id_strings);
    checks.push(check_json(
        "sample_identifier_hash",
        hash_source == hash_db,
        Value::String(hash_source.clone()),
        Value::String(hash_db.clone()),
        "equal",
    ));

    let status = if checks
        .iter()
        .all(|c| c.get("status").and_then(|v| v.as_str()) == Some("pass"))
    {
        "pass"
    } else {
        "fail"
    }
    .to_string();

    let report = serde_json::json!({
        "report_version": 1,
        "import_id": import_id.to_string(),
        "generated_at": format_ts(Utc::now()),
        "dry_run": job.dry_run,
        "dry_run_id": job.dry_run_id.map(|u| u.to_string()),
        "status": status,
        "checks": checks,
        "source": {
            "files": files.iter().map(|f| serde_json::json!({
                "file_index": f.file_index,
                "file_name": f.file_name,
                "size_bytes": f.size_bytes,
                "sha256": f.sha256,
                "bytes_read": f.size_bytes,
                "rows_read": f.rows_read,
            })).collect::<Vec<_>>(),
            "rows_read": job.rows_read,
            "bytes_read": job.total_bytes,
        },
        "open_engage": {
            "rows_ok": job.rows_ok,
            "rows_skipped": job.rows_skipped,
            "rows_errored": job.rows_errored,
            "events_filtered": job.events_filtered,
            "profiles_created": job.profiles_created,
            "profiles_matched": job.profiles_matched,
            "profiles_merged": job.profiles_merged,
            "profiles_quarantined": job.profiles_quarantined,
            "events_ingested": job.events_ingested,
            "events_duplicate": job.events_duplicate,
        },
        "accounting": {
            "rows_balanced": job.rows_read == accounted,
            "events_balanced": job.rows_ok + job.rows_skipped == job.events_ingested + job.events_duplicate + job.events_filtered,
            "per_file": per_file_report,
        },
        "expected": {
            "rows": expected.and_then(|e| e.rows),
            "profiles": expected.and_then(|e| e.profiles),
            "events": expected.and_then(|e| e.events),
        },
        "sample": {
            "size_requested": mapping.sample_size(),
            "rows_checked": sample_rows.len(),
            "rows_found": found_rows,
            "missing": missing,
            "identifier_hash_source": hash_source,
            "identifier_hash_db": hash_db,
            "db_extra_identifiers": 0,
            "diffs": diffs,
        },
        "sql_queries": [
            format!("SELECT import_id, state, rows_read, rows_ok, rows_skipped, rows_errored, events_ingested, events_duplicate, parity_status FROM app.import_jobs WHERE import_id = '{import_id}';")
        ],
    });
    Ok((report, status))
}

fn check_json(
    name: &str,
    pass: bool,
    source_value: Value,
    oe_value: Value,
    threshold: &str,
) -> Value {
    serde_json::json!({
        "name": name,
        "status": if pass { "pass" } else { "fail" },
        "source_value": source_value,
        "open_engage_value": oe_value,
        "threshold": threshold,
    })
}

async fn sample_identifiers(
    _pool: &PgPool,
    _runtime: &ImportRuntime,
    mapping: &Mapping,
    ctx: &IdentityCtx<'_>,
    file: &ImportFile,
    byte_offset: i64,
    row_number: i64,
) -> Result<Vec<RawIdentifier>, String> {
    let is_csv = mapping.dsl.source.format == "csv";
    let headers = if is_csv {
        read_csv_headers(Path::new(&file.storage_path), mapping).map_err(|e| e.detail.clone())?
    } else {
        Vec::new()
    };
    let mut scanner = RecordScanner::open(Path::new(&file.storage_path), byte_offset.max(0) as u64)
        .map_err(|e| e.to_string())?;
    let rec = scanner
        .next_record(is_csv, mapping.max_row_bytes())
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "sample record missing".to_string())?;
    let (_decoded, row_value) = decode_row(mapping, &headers, &rec.bytes).map_err(|e| e.message)?;
    let vars = RowVars {
        file_index: i64::from(file.file_index),
        file_name: file.file_name.clone(),
        file_sha256: file.sha256.clone(),
        row_number,
        byte_offset,
        item_index: None,
    };
    map_identifiers(mapping, &row_value, &vars, ctx).map_err(|e| e.message)
}

/// Recompute parity for a completed real run, persist report/status, audit
/// `import.parity_failed` on failure. Used by GET /report (MIG-005).
pub async fn recompute_and_store_parity(
    pool: &PgPool,
    runtime: &ImportRuntime,
    import_id: Uuid,
) -> Result<Value, ImportError> {
    let job = db::get_job(pool, import_id)
        .await?
        .ok_or_else(|| ImportError::new(404, "import_not_found", "import not found"))?;
    let mapping = mapping_from_value(job.mapping.clone())
        .map_err(|_| ImportError::new(500, "internal_error", "stored mapping invalid"))?;
    let (report, status) = compute_parity(pool, runtime, import_id, &mapping).await?;
    {
        let mut conn = pool.acquire().await?;
        let mut tx = conn.begin().await?;
        db::update_parity_report(&mut tx, import_id, &status, &report).await?;
        if status == "fail" {
            let _ = db::insert_audit(
                &mut tx,
                "import.parity_failed",
                "system",
                Some("import-worker"),
                Some("import"),
                Some(&import_id.to_string()),
                &serde_json::json!({"import_id": import_id.to_string(), "checks": report.get("checks")}),
            )
            .await;
        }
        tx.commit().await?;
    }
    Ok(report)
}

// ---------------------------------------------------------------------------
// DLQ export formatting + purge wrapper
// ---------------------------------------------------------------------------

pub fn error_json(e: &db::ImportErrorRow) -> Value {
    serde_json::json!({
        "error_id": e.error_id.to_string(),
        "import_id": e.import_id.to_string(),
        "file_index": e.file_index,
        "file_name": e.file_name,
        "row_number": e.row_number,
        "byte_offset": e.byte_offset,
        "error_code": e.error_code,
        "message": e.message,
        "field": e.field,
        "raw_row": e.raw_row,
        "raw_row_truncated": e.raw_row_truncated,
        "dry_run": e.dry_run,
        "created_at": format_ts(e.created_at),
    })
}

fn csv_field(field: &str) -> String {
    // CSV-formula injection guard (04 §6.8): prefix leading = + - @ tab CR LF
    // and full-width variants with a single quote, then RFC4180-quote.
    let guarded = match field.chars().next() {
        Some('=' | '+' | '-' | '@' | '\t' | '\r' | '\n' | '＝' | '＋' | '－' | '＠') => {
            format!("'{field}")
        }
        _ => field.to_string(),
    };
    format!("\"{}\"", guarded.replace('"', "\"\""))
}

pub fn format_errors_csv(rows: &[db::ImportErrorRow]) -> String {
    let mut out = String::from(
        "error_id,file_index,file_name,row_number,byte_offset,error_code,field,message,raw_row,raw_row_truncated,dry_run,created_at\r\n",
    );
    for e in rows {
        let fields = [
            e.error_id.to_string(),
            e.file_index.to_string(),
            e.file_name.clone(),
            e.row_number.to_string(),
            e.byte_offset.to_string(),
            e.error_code.clone(),
            e.field.clone().unwrap_or_default(),
            e.message.clone(),
            e.raw_row.clone().unwrap_or_default(),
            e.raw_row_truncated.to_string(),
            e.dry_run.to_string(),
            format_ts(e.created_at),
        ];
        out.push_str(
            &fields
                .iter()
                .map(|f| csv_field(f))
                .collect::<Vec<_>>()
                .join(","),
        );
        out.push_str("\r\n");
    }
    out
}

pub fn format_errors_jsonl(rows: &[db::ImportErrorRow]) -> String {
    let mut out = String::new();
    for e in rows {
        out.push_str(&serde_json::to_string(&error_json(e)).unwrap_or_default());
        out.push('\n');
    }
    out
}

/// Operator purge by import tag (03 §12.3). Deletes only events carrying
/// `source='import'` + `properties.__import_id = import_id` (and their dedupe
/// rows), in batches; profiles/identifiers are retained. No HTTP endpoint.
pub async fn purge_import(pool: &PgPool, import_id: Uuid) -> Result<u64, ImportError> {
    let deleted = db::purge_import(pool, import_id).await?;
    let mut conn = pool.acquire().await?;
    let _ = db::insert_audit(
        &mut conn,
        "import.purged",
        "system",
        Some("operator"),
        Some("import"),
        Some(&import_id.to_string()),
        &serde_json::json!({"import_id": import_id.to_string(), "events_deleted": deleted}),
    )
    .await;
    Ok(deleted)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use open_engage_testkit::TestDb;

    const SAMPLE_CSV: &str = "external_id,email,phone,first_name,last_name,country,signup_at,event_name,event_at,sku,price\n\
cust_1001,Jane.Doe@Example.com,+905551112233,Jane,Doe,TR,2026-01-15T08:30:00Z,order_completed,2026-12-27T10:05:00Z,sku_1,49.90\n\
cust_1002,ali@example.com,+905551112244,Ali,Veli,tr,2026-02-01T09:00:00Z,product_viewed,2026-12-27T10:06:00Z,sku_2,19.50\n\
cust_1003,ayse@example.com,,Ayse,Yilmaz,TR,2026-03-03T10:00:00Z,internal_test_event,2026-12-27T10:07:00Z,,\n\
cust_1004,mehmet@example.com,+905551112266,Mehmet,Kaya,TR,2026-04-04T11:00:00Z,order_completed,2026-12-27T10:08:00Z,sku_3,99.00\n\
cust_1005,zeynep@example.com,+905551112277,Zeynep,Demir,TR,2026-05-05T12:00:00Z,order_completed,not-a-date,sku_4,10.00\n\
,,,Ghost,User,TR,2026-06-06T13:00:00Z,product_viewed,2026-12-27T10:09:00Z,sku_5,5.00\n\
cust_1007,invalid-email,+905551112299,Can,Sever,TR,2026-07-07T14:00:00Z,product_viewed,2026-12-27T10:10:00Z,sku_6,7.50\n\
cust_1008,canan@example.com,+905551112300,Canan,Ozturk,TR,2026-08-08T15:00:00Z,order_completed,2026-12-27T10:11:00Z,sku_7,25.00\n";

    fn runtime(dir: &Path, kdl: PgPool) -> ImportRuntime {
        ImportRuntime {
            import_dir: dir.to_path_buf(),
            keys: IdentityKeys {
                pii_hash_key: vec![7u8; 32],
                master_key: vec![9u8; 32],
                kdl,
            },
            retention_days: 30,
            dry_run_validity_hours: 24,
            max_concurrent: 2,
        }
    }

    struct Fx {
        db: TestDb,
        rt: ImportRuntime,
        dir: PathBuf,
    }

    async fn fx() -> Option<Fx> {
        let db = TestDb::fresh().await.ok()??;
        let dir = std::env::temp_dir().join(format!("oe-import-test-{}", Uuid::now_v7()));
        std::fs::create_dir_all(&dir).unwrap();
        let rt = runtime(&dir, db.pool.clone());
        Some(Fx { db, rt, dir })
    }

    async fn stage(fx: &Fx, files: &[(&str, &[u8])]) -> Vec<StagedFile> {
        let staging = fx.dir.join(format!("staging-{}", Uuid::now_v7()));
        std::fs::create_dir_all(&staging).unwrap();
        let mut out = Vec::new();
        for (i, (name, bytes)) in files.iter().enumerate() {
            let path = staging.join(format!("{i}.bin"));
            std::fs::write(&path, bytes).unwrap();
            out.push(StagedFile {
                file_name: name.to_string(),
                size_bytes: bytes.len() as i64,
                sha256: hex::encode(Sha256::digest(bytes)),
                staging_path: path,
                declared_sha256: None,
            });
        }
        out
    }

    async fn make_job(
        fx: &Fx,
        mapping_yaml: &str,
        files: &[(&str, &[u8])],
        options: Value,
    ) -> Result<ImportJob, ImportError> {
        let files = stage(fx, files).await;
        create_import(
            &fx.db.pool,
            &fx.rt,
            CreateImportInput {
                mapping_bytes: mapping_yaml.as_bytes().to_vec(),
                options,
                files,
                idempotency_key: None,
                created_by: None,
            },
        )
        .await
    }

    async fn count(pool: &PgPool, sql: &str) -> i64 {
        match sqlx::query_as::<_, (i64,)>(sql).fetch_optional(pool).await {
            Ok(Some((n,))) => n,
            _ => -1,
        }
    }

    fn generic_csv_mapping() -> &'static str {
        presets::get("generic.csv_profiles_events").unwrap()
    }

    async fn run_sample_real(fx: &Fx) -> (ImportJob, ImportJob) {
        let dry = make_job(
            fx,
            generic_csv_mapping(),
            &[("sample.csv", SAMPLE_CSV.as_bytes())],
            serde_json::json!({"dry_run": true, "sample_rows": 1000}),
        )
        .await
        .unwrap();
        let _ = tick_with_runtime(&fx.db.pool, &fx.rt).await.unwrap();
        let dry = db::get_job(&fx.db.pool, dry.import_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(dry.state, "completed");
        let real = make_job(
            fx,
            generic_csv_mapping(),
            &[("sample.csv", SAMPLE_CSV.as_bytes())],
            serde_json::json!({"dry_run": false, "dry_run_id": dry.import_id.to_string()}),
        )
        .await
        .unwrap();
        let _ = tick_with_runtime(&fx.db.pool, &fx.rt).await.unwrap();
        let real = db::get_job(&fx.db.pool, real.import_id)
            .await
            .unwrap()
            .unwrap();
        (dry, real)
    }

    // ------------------------------------------------------------------ unit

    #[test]
    fn worked_example_event_ids_match_spec() {
        assert_eq!(SAMPLE_CSV.len(), 1027);
        assert_eq!(
            hex::encode(Sha256::digest(SAMPLE_CSV.as_bytes())),
            "20dd760e5a73d0ea3f273b0436afe56b49a19f63256b61e5121370bb74c7470f"
        );
        let sha = "20dd760e5a73d0ea3f273b0436afe56b49a19f63256b61e5121370bb74c7470f";
        let cases: [(i64, &str, &str); 4] = [
            (
                1,
                "2026-12-27T10:05:00Z",
                "01a2b6f5-ece0-722a-875c-3a55f0049aba",
            ),
            (
                2,
                "2026-12-27T10:06:00Z",
                "01a2b6f6-d740-7f39-9237-ff8c3ae5d366",
            ),
            (
                4,
                "2026-12-27T10:08:00Z",
                "01a2b6f8-ac00-7da6-be58-9b7c7edb86ef",
            ),
            (
                8,
                "2026-12-27T10:11:00Z",
                "01a2b6fb-6b20-7685-beee-11e99f9a8d0b",
            ),
        ];
        for (row, ts, expected) in cases {
            let material = format!("oe-import-event-v1\ncsv-profiles-and-events\n{sha}\n{row}");
            let occurred = DateTime::parse_from_rfc3339(ts)
                .unwrap()
                .with_timezone(&Utc);
            assert_eq!(
                derive_event_id(occurred, &material).to_string(),
                expected,
                "row {row}"
            );
        }
    }

    #[test]
    fn all_presets_validate() {
        for (name, yaml) in presets::PRESETS {
            let (_json, _m) = parse_and_validate_mapping(yaml.as_bytes())
                .unwrap_or_else(|e| panic!("preset {name} invalid: {e:?}"));
        }
        assert_eq!(presets::names().len(), 15);
        assert!(presets::get("braze/profiles.yaml").is_some());
    }

    #[test]
    fn dsl_validation_codes() {
        let base = generic_csv_mapping().to_string();
        let check = |yaml: &str, code: &str| {
            let errs = parse_and_validate_mapping(yaml.as_bytes()).unwrap_err();
            assert!(
                errs.iter().any(|e| e.code == code),
                "expected {code} in {errs:?}"
            );
        };
        check(
            &format!("{base}\nbogus_top_key: 1\n"),
            "import_dsl_unknown_field",
        );
        check(
            &base.replace("dsl_version: 1", "dsl_version: 2"),
            "import_dsl_unsupported_version",
        );
        check(
            &base.replace("transforms: [trim]", "transforms: [frobnicate]"),
            "import_dsl_unknown_transform",
        );
        check(
            &base.replace("from: \"$.external_id\"", "from: \"external_id\""),
            "import_dsl_invalid_path",
        );
        check(
            &base.replace("first_name:", "user_id:"),
            "import_dsl_reserved_attribute",
        );
        check(
            &base.replace("type: external_id", "type: carrier_pigeon"),
            "import_dsl_invalid_identifier_type",
        );
        check(
            &base.replace("rows_per_batch: 500", "rows_per_batch: 10"),
            "import_dsl_invalid_chunk_size",
        );
        // PII-in-properties: include * from $ without excluding email.
        let pii_yaml = r#"
dsl_version: 1
source:
  format: ndjson
profile:
  enabled: true
  identifiers:
    - type: email
      from: "$.email"
events:
  enabled: true
  mode: row
  name:
    from: "$.event"
  occurred_at:
    from: "$.ts"
    formats: ["auto"]
  properties:
    from: "$"
    include: ["*"]
    exclude: []
"#;
        check(pii_yaml, "import_dsl_pii_in_properties");
    }

    #[test]
    fn sanitize_and_glob_and_dates() {
        let san = sanitize_file_name("../../etc/passwd");
        assert!(
            !san.contains("..") && !san.starts_with('.') && san.ends_with("etc_passwd"),
            "{san}"
        );
        assert_eq!(sanitize_file_name(""), "file");
        assert!(glob_match("internal_*", "internal_test_event"));
        assert!(!glob_match("internal_*", "order_completed"));
        // auto epoch magnitude rules.
        let v = serde_json::json!(1766841600);
        let dt = parse_date_value(&v, &["auto".into()], None).unwrap();
        assert_eq!(dt.timestamp(), 1766841600);
        let v2 = serde_json::json!(1766841600000i64);
        let dt2 = parse_date_value(&v2, &["auto".into()], None).unwrap();
        assert_eq!(dt2.timestamp(), 1766841600);
        // strptime
        let v3 = Value::String("27/12/2026 10:05".into());
        let dt3 = parse_date_value(&v3, &["strptime".into()], Some("%d/%m/%Y %H:%M")).unwrap();
        assert_eq!(dt3.format("%Y-%m-%d %H:%M").to_string(), "2026-12-27 10:05");
    }

    // -------------------------------------------------------------------- DB

    #[tokio::test]
    async fn dry_run_writes_nothing() {
        let Some(fx) = fx().await else { return };
        let dry = make_job(
            &fx,
            generic_csv_mapping(),
            &[("sample.csv", SAMPLE_CSV.as_bytes())],
            serde_json::json!({"dry_run": true, "sample_rows": 1000}),
        )
        .await
        .unwrap();
        let out = tick_with_runtime(&fx.db.pool, &fx.rt).await.unwrap();
        assert_eq!(out, TickOutcome::Completed(dry.import_id));
        let job = db::get_job(&fx.db.pool, dry.import_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(job.state, "completed");
        assert_eq!(
            job.dry_run_passed,
            Some(true),
            "rows_read={} ok={} err={} filtered={} created={} ing={} errors_by_code={}",
            job.rows_read,
            job.rows_ok,
            job.rows_errored,
            job.events_filtered,
            job.profiles_created,
            job.events_ingested,
            job.errors_by_code
        );
        assert_eq!(job.rows_read, 8);
        assert_eq!(job.rows_ok, 5);
        assert_eq!(job.rows_errored, 3);
        assert_eq!(job.events_filtered, 1);
        assert_eq!(job.profiles_created, 5);
        assert_eq!(job.events_ingested, 4);
        let pool = &fx.db.pool;
        assert_eq!(
            count(pool, "SELECT count(*) FROM identity.profiles").await,
            0
        );
        assert_eq!(
            count(pool, "SELECT count(*) FROM identity.identifiers").await,
            0
        );
        assert_eq!(
            count(pool, "SELECT count(*) FROM identity.pii_vault").await,
            0
        );
        assert_eq!(count(pool, "SELECT count(*) FROM events.events").await, 0);
        assert_eq!(
            count(pool, "SELECT count(*) FROM events.ingest_dedupe").await,
            0
        );
        assert_eq!(
            count(pool, "SELECT count(*) FROM segments.segment_dirty_users").await,
            0
        );
        assert_eq!(
            count(pool, "SELECT count(*) FROM app.import_errors").await,
            3
        );
        // DLQ redaction: no raw email anywhere.
        let leaked = count(pool, "SELECT count(*) FROM app.import_errors WHERE raw_row LIKE '%zeynep@example.com%' OR raw_row LIKE '%invalid-email%'").await;
        assert_eq!(leaked, 0);
        let codes: Vec<(String,)> =
            sqlx::query_as("SELECT DISTINCT error_code FROM app.import_errors ORDER BY 1")
                .fetch_all(pool)
                .await
                .unwrap();
        let codes: Vec<String> = codes.into_iter().map(|c| c.0).collect();
        assert_eq!(
            codes,
            vec![
                "import_map_date_parse_failed",
                "import_row_invalid_identifier",
                "import_row_missing_identifier"
            ]
        );
        fx.db.teardown().await;
    }

    #[tokio::test]
    async fn real_run_parity_pass_then_delete_fails() {
        let Some(fx) = fx().await else { return };
        let (_dry, real) = run_sample_real(&fx).await;
        assert_eq!(real.state, "completed");
        assert_eq!(real.parity_status.as_deref(), Some("pass"));
        assert_eq!(real.events_ingested, 4);
        assert_eq!(real.profiles_created, 5);
        let pool = &fx.db.pool;
        assert_eq!(
            count(
                pool,
                "SELECT count(*) FROM events.events WHERE source='import'"
            )
            .await,
            4
        );
        assert_eq!(
            count(pool, "SELECT count(*) FROM segments.segment_dirty_users").await,
            5
        );
        // Backfill suppression: no journey runs/signals/sends.
        assert_eq!(
            count(pool, "SELECT count(*) FROM journeys.journey_runs").await,
            0
        );
        assert_eq!(
            count(pool, "SELECT count(*) FROM delivery.send_ledger").await,
            0
        );
        assert_eq!(
            count(pool, "SELECT count(*) FROM journeys.journey_signals").await,
            0
        );
        // Vault-only PII: plaintext email nowhere in profiles/identifiers.
        assert_eq!(
            count(
                pool,
                "SELECT count(*) FROM identity.identifiers WHERE value LIKE '%@example.com%'"
            )
            .await,
            0
        );
        assert_eq!(
            count(
                pool,
                "SELECT count(*) FROM identity.pii_vault WHERE ciphertext IS NOT NULL"
            )
            .await,
            5
        );

        sqlx::query("DELETE FROM events.events WHERE event_id IN (SELECT event_id FROM events.events WHERE source='import' LIMIT 1)")
            .execute(pool).await.unwrap();
        let report = recompute_and_store_parity(pool, &fx.rt, real.import_id)
            .await
            .unwrap();
        assert_eq!(report["status"], "fail");
        let job = db::get_job(pool, real.import_id).await.unwrap().unwrap();
        assert_eq!(job.parity_status.as_deref(), Some("fail"));
        assert_eq!(job.state, "completed");
        let audit = count(pool, &format!("SELECT count(*) FROM app.audit_log WHERE event_type='import.parity_failed' AND subject_id='{}'", real.import_id)).await;
        assert!(audit >= 1, "parity_failed audit missing");
        fx.db.teardown().await;
    }

    #[tokio::test]
    async fn rerun_is_idempotent() {
        let Some(fx) = fx().await else { return };
        let (_d1, real1) = run_sample_real(&fx).await;
        assert_eq!(real1.events_ingested, 4);
        let (_d2, real2) = run_sample_real(&fx).await;
        assert_eq!(
            real2.events_ingested, 0,
            "second run must ingest nothing new"
        );
        assert_eq!(real2.events_duplicate, 4);
        assert_eq!(real2.profiles_created, 0);
        assert_eq!(real2.profiles_matched, 5);
        assert_eq!(real2.parity_status.as_deref(), Some("pass"));
        assert_eq!(
            count(&fx.db.pool, "SELECT count(*) FROM events.events").await,
            4
        );
        fx.db.teardown().await;
    }

    #[tokio::test]
    async fn pause_resume_checkpoint_no_duplicates() {
        let Some(fx) = fx().await else { return };
        let mut nd = String::new();
        for i in 0..300 {
            nd.push_str(&format!(
                "{{\"userId\":\"cust_{i}\",\"event\":\"product_viewed\",\"messageId\":\"msg_{i}\",\"timestamp\":\"2026-12-27T10:05:00Z\",\"properties\":{{\"sku\":\"s{i}\"}}}}\n"
            ));
        }
        let mapping = presets::get("generic.ndjson_track")
            .unwrap()
            .replace("rows_per_batch: 500", "rows_per_batch: 50");
        let job = make_job(
            &fx,
            &mapping,
            &[("events.ndjson", nd.as_bytes())],
            serde_json::json!({"dry_run": false, "allow_errors": true}),
        )
        .await;
        // Real run without dry-run must be rejected; set up via dry-run first.
        assert!(job.is_err());
        let dry = make_job(
            &fx,
            &mapping,
            &[("events.ndjson", nd.as_bytes())],
            serde_json::json!({"dry_run": true, "sample_rows": 1000}),
        )
        .await
        .unwrap();
        tick_with_runtime(&fx.db.pool, &fx.rt).await.unwrap();
        // Dry run of 300 rows: error rate 0 → limit 2 batches applies to the real run.
        let real = make_job(
            &fx,
            &mapping,
            &[("events.ndjson", nd.as_bytes())],
            serde_json::json!({"dry_run": false, "dry_run_id": dry.import_id.to_string()}),
        )
        .await
        .unwrap();
        let out = tick_inner(&fx.db.pool, &fx.rt, Some(2)).await.unwrap();
        assert_eq!(out, TickOutcome::BatchLimit(real.import_id));
        let files = db::get_files(&fx.db.pool, real.import_id).await.unwrap();
        assert_eq!(files[0].row_number, 100, "checkpoint after 2 batches of 50");
        assert!(files[0].byte_offset > 0);
        assert_eq!(
            count(&fx.db.pool, "SELECT count(*) FROM events.events").await,
            100
        );
        // Pause + resume via storage transitions (routes exercise the same fns).
        {
            let mut conn = fx.db.pool.acquire().await.unwrap();
            assert!(
                db::set_state(&mut conn, real.import_id, &["pending", "running"], "paused")
                    .await
                    .unwrap()
            );
            let mut tx = conn.begin().await.unwrap();
            db::enqueue_import_job(&mut tx, real.import_id)
                .await
                .unwrap();
            tx.commit().await.unwrap();
        }
        let out = tick_with_runtime(&fx.db.pool, &fx.rt).await.unwrap();
        assert_eq!(out, TickOutcome::Completed(real.import_id));
        let done = db::get_job(&fx.db.pool, real.import_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(done.rows_read, 300);
        assert_eq!(done.rows_ok, 300);
        assert_eq!(
            count(&fx.db.pool, "SELECT count(*) FROM events.events").await,
            300
        );
        assert_eq!(
            count(
                &fx.db.pool,
                "SELECT count(DISTINCT event_id) FROM events.events"
            )
            .await,
            300
        );
        fx.db.teardown().await;
    }

    #[tokio::test]
    async fn malformed_and_oversize_rows_dlq() {
        let Some(fx) = fx().await else { return };
        let mapping = generic_csv_mapping().replace("max_row_bytes: 262144", "max_row_bytes: 1024");
        let mut content: Vec<u8> = Vec::new();
        content.extend_from_slice(b"external_id,email,phone,first_name,last_name,country,signup_at,event_name,event_at,sku,price\n");
        content.extend_from_slice(b"cust_2001,ok@example.com,+905551112233,Ok,User,TR,2026-01-15T08:30:00Z,order_completed,2026-12-27T10:05:00Z,sku_1,1.00\n");
        // Invalid UTF-8 in first_name; email must be redacted in DLQ.
        content.extend_from_slice(b"cust_2002,secretmail@x.com,+905551112244,Bad");
        content.push(0xff);
        content.extend_from_slice(
            b"Name,User,TR,2026-01-15T08:30:00Z,order_completed,2026-12-27T10:05:00Z,sku_2,2.00\n",
        );
        // Oversize row (>1024 bytes).
        content.extend_from_slice(b"cust_2003,big@example.com,+905551112255,");
        content.extend(std::iter::repeat_n(b'x', 2000));
        content.extend_from_slice(
            b",User,TR,2026-01-15T08:30:00Z,order_completed,2026-12-27T10:05:00Z,sku_3,3.00\n",
        );
        // Trailing good row proves the parser resynced after the oversize row.
        content.extend_from_slice(b"cust_2004,after@example.com,+905551112266,After,User,TR,2026-01-15T08:30:00Z,order_completed,2026-12-27T10:06:00Z,sku_4,4.00\n");

        let dry = make_job(
            &fx,
            &mapping,
            &[("mixed.csv", &content)],
            serde_json::json!({"dry_run": true, "sample_rows": 100}),
        )
        .await
        .unwrap();
        tick_with_runtime(&fx.db.pool, &fx.rt).await.unwrap();
        let job = db::get_job(&fx.db.pool, dry.import_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(job.rows_read, 4);
        assert_eq!(job.rows_ok, 2, "rows 1 and 4 must import: {job:?}");
        assert_eq!(job.rows_errored, 2);
        let codes: Vec<(String,)> =
            sqlx::query_as("SELECT error_code FROM app.import_errors ORDER BY row_number")
                .fetch_all(&fx.db.pool)
                .await
                .unwrap();
        let codes: Vec<String> = codes.into_iter().map(|c| c.0).collect();
        assert_eq!(codes, vec!["import_row_malformed", "import_row_too_large"]);
        let leaked = count(
            &fx.db.pool,
            "SELECT count(*) FROM app.import_errors WHERE raw_row LIKE '%secretmail@x.com%'",
        )
        .await;
        assert_eq!(
            leaked, 0,
            "DLQ must redact identifier columns even for malformed rows"
        );
        fx.db.teardown().await;
    }

    #[tokio::test]
    async fn checksum_tamper_fails_job() {
        let Some(fx) = fx().await else { return };
        let dry = make_job(
            &fx,
            generic_csv_mapping(),
            &[("sample.csv", SAMPLE_CSV.as_bytes())],
            serde_json::json!({"dry_run": true}),
        )
        .await
        .unwrap();
        tick_with_runtime(&fx.db.pool, &fx.rt).await.unwrap();
        let real = make_job(
            &fx,
            generic_csv_mapping(),
            &[("sample.csv", SAMPLE_CSV.as_bytes())],
            serde_json::json!({"dry_run": false, "dry_run_id": dry.import_id.to_string()}),
        )
        .await
        .unwrap();
        let files = db::get_files(&fx.db.pool, real.import_id).await.unwrap();
        std::fs::write(&files[0].storage_path, b"tampered").unwrap();
        let out = tick_with_runtime(&fx.db.pool, &fx.rt).await.unwrap();
        assert_eq!(out, TickOutcome::Failed(real.import_id));
        let job = db::get_job(&fx.db.pool, real.import_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(job.state, "failed");
        let code = job
            .last_error
            .as_ref()
            .and_then(|e| e.get("code"))
            .and_then(|v| v.as_str())
            .unwrap_or("");
        assert_eq!(code, "import_file_checksum_mismatch");
        assert_eq!(
            count(&fx.db.pool, "SELECT count(*) FROM events.events").await,
            0
        );
        fx.db.teardown().await;
    }

    #[tokio::test]
    async fn dry_run_gate_errors() {
        let Some(fx) = fx().await else { return };
        // No dry_run_id.
        let err = make_job(
            &fx,
            generic_csv_mapping(),
            &[("sample.csv", SAMPLE_CSV.as_bytes())],
            serde_json::json!({"dry_run": false}),
        )
        .await
        .unwrap_err();
        assert_eq!(err.code, "import_dry_run_required");
        // Unknown dry_run_id.
        let err = make_job(
            &fx,
            generic_csv_mapping(),
            &[("sample.csv", SAMPLE_CSV.as_bytes())],
            serde_json::json!({"dry_run": false, "dry_run_id": Uuid::now_v7().to_string()}),
        )
        .await
        .unwrap_err();
        assert_eq!(err.code, "import_dry_run_not_found");
        // Completed dry-run, different files → mismatch.
        let dry = make_job(
            &fx,
            generic_csv_mapping(),
            &[("sample.csv", SAMPLE_CSV.as_bytes())],
            serde_json::json!({"dry_run": true}),
        )
        .await
        .unwrap();
        tick_with_runtime(&fx.db.pool, &fx.rt).await.unwrap();
        let other = SAMPLE_CSV.replace("cust_1001", "cust_9999");
        let err = make_job(
            &fx,
            generic_csv_mapping(),
            &[("sample.csv", other.as_bytes())],
            serde_json::json!({"dry_run": false, "dry_run_id": dry.import_id.to_string()}),
        )
        .await
        .unwrap_err();
        assert_eq!(err.code, "import_dry_run_mismatch");
        fx.db.teardown().await;
    }

    #[tokio::test]
    async fn purge_import_deletes_tagged_events_only() {
        let Some(fx) = fx().await else { return };
        let (_dry, real) = run_sample_real(&fx).await;
        assert_eq!(
            count(&fx.db.pool, "SELECT count(*) FROM events.events").await,
            4
        );
        let deleted = purge_import(&fx.db.pool, real.import_id).await.unwrap();
        assert_eq!(deleted, 4);
        assert_eq!(
            count(&fx.db.pool, "SELECT count(*) FROM events.events").await,
            0
        );
        assert_eq!(
            count(&fx.db.pool, "SELECT count(*) FROM events.ingest_dedupe").await,
            0
        );
        assert_eq!(
            count(&fx.db.pool, "SELECT count(*) FROM identity.profiles").await,
            5
        );
        fx.db.teardown().await;
    }
}
