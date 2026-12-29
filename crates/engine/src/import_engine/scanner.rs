use super::*;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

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
