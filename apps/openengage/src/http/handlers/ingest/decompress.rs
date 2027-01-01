//! Bounded request decompression for ingest (gzip/zstd, off by default).
//!
//! Decoding is opt-in per deployment (`OPENENGAGE_DECOMPRESSION_ENABLED`);
//! when enabled, output is streamed in fixed chunks and aborted as soon as
//! the absolute (`OPENENGAGE_DECOMPRESSION_MAX_BYTES`) or ratio
//! (`OPENENGAGE_DECOMPRESSION_MAX_RATIO`) cap is exceeded, before the expanded
//! body can grow past the bound.

use std::io::Read;

use open_engage_engine::ingestion::{
    DEFAULT_DECOMPRESSION_MAX_BYTES, DEFAULT_DECOMPRESSION_MAX_RATIO,
};

pub(super) const DECOMPRESSION_ENABLED_ENV: &str = "OPENENGAGE_DECOMPRESSION_ENABLED";
pub(super) const DECOMPRESSION_MAX_BYTES_ENV: &str = "OPENENGAGE_DECOMPRESSION_MAX_BYTES";
pub(super) const DECOMPRESSION_MAX_RATIO_ENV: &str = "OPENENGAGE_DECOMPRESSION_MAX_RATIO";

/// Cap zstd back-reference window (2^23 = 8 MiB) so a crafted frame header
/// cannot make the decoder allocate an unbounded window.
const ZSTD_MAX_WINDOW_LOG: u32 = 23;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Encoding {
    Gzip,
    Zstd,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum DecompressionError {
    /// 415: nested, unknown or disabled content encoding.
    Unsupported(String),
    /// 413: absolute or decode-ratio cap exceeded.
    TooLarge(String),
    /// 400: malformed compressed stream.
    Malformed(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct DecompressionConfig {
    pub enabled: bool,
    pub max_bytes: usize,
    pub max_ratio: usize,
}

fn parse_flag(raw: Option<&str>, default: bool) -> bool {
    match raw.map(str::trim).filter(|value| !value.is_empty()) {
        None => default,
        Some(value) => match value.to_ascii_lowercase().as_str() {
            "1" | "true" | "on" | "yes" => true,
            "0" | "false" | "off" | "no" => false,
            _ => default,
        },
    }
}

fn parse_positive(raw: Option<&str>) -> Option<usize> {
    raw?.trim().parse::<usize>().ok().filter(|value| *value > 0)
}

impl Default for DecompressionConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            max_bytes: DEFAULT_DECOMPRESSION_MAX_BYTES,
            max_ratio: DEFAULT_DECOMPRESSION_MAX_RATIO,
        }
    }
}

impl DecompressionConfig {
    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Self {
        let defaults = Self::default();
        Self {
            enabled: parse_flag(get(DECOMPRESSION_ENABLED_ENV).as_deref(), defaults.enabled),
            max_bytes: parse_positive(get(DECOMPRESSION_MAX_BYTES_ENV).as_deref())
                .unwrap_or(defaults.max_bytes),
            max_ratio: parse_positive(get(DECOMPRESSION_MAX_RATIO_ENV).as_deref())
                .unwrap_or(defaults.max_ratio),
        }
    }

    pub fn from_env() -> Self {
        Self::from_lookup(|name| std::env::var(name).ok())
    }
}

/// Parse and authorize the request `Content-Encoding` before the body is
/// read, so unsupported/nested/disabled encodings fail with 415 first.
pub(super) fn parse_encoding(
    header: Option<&str>,
    config: DecompressionConfig,
) -> Result<Option<Encoding>, DecompressionError> {
    let Some(raw) = header.map(str::trim).filter(|value| !value.is_empty()) else {
        return Ok(None);
    };
    let tokens: Vec<&str> = raw
        .split(',')
        .map(str::trim)
        .filter(|token| !token.is_empty())
        .collect();
    let token = match tokens.as_slice() {
        [] => return Ok(None),
        [single] => *single,
        _ => {
            return Err(DecompressionError::Unsupported(
                "nested content encodings are not supported".to_string(),
            ));
        }
    };
    if token.eq_ignore_ascii_case("identity") {
        return Ok(None);
    }
    let encoding = if token.eq_ignore_ascii_case("gzip") || token.eq_ignore_ascii_case("x-gzip") {
        Encoding::Gzip
    } else if token.eq_ignore_ascii_case("zstd") {
        Encoding::Zstd
    } else {
        return Err(DecompressionError::Unsupported(format!(
            "unsupported content encoding '{token}'"
        )));
    };
    if !config.enabled {
        return Err(DecompressionError::Unsupported(format!(
            "content encoding '{token}' is not enabled"
        )));
    }
    Ok(Some(encoding))
}

fn limit_error(cap: usize, max_bytes: usize) -> DecompressionError {
    if cap >= max_bytes {
        DecompressionError::TooLarge(format!(
            "decompressed request body exceeds {max_bytes} bytes"
        ))
    } else {
        DecompressionError::TooLarge(format!(
            "decompressed request body exceeds ratio limit ({cap} bytes)"
        ))
    }
}

pub(super) fn decode(
    body: &[u8],
    encoding: Encoding,
    config: DecompressionConfig,
) -> Result<Vec<u8>, DecompressionError> {
    // Ratios are only meaningful for non-empty compressed input; both caps
    // still apply, and decoding stops streaming as soon as either is crossed.
    let ratio_cap = body
        .len()
        .saturating_mul(config.max_ratio.max(1))
        .max(1);
    let cap = config.max_bytes.min(ratio_cap);
    match encoding {
        Encoding::Gzip => decode_gzip_bounded(body, cap, config.max_bytes),
        Encoding::Zstd => decode_zstd_bounded(body, cap, config.max_bytes),
    }
}

fn gzip_member_header_end(bytes: &[u8], pos: usize) -> Result<usize, String> {
    if bytes.len() < pos + 18 || bytes[pos] != 0x1f || bytes[pos + 1] != 0x8b || bytes[pos + 2] != 0x08
    {
        return Err("invalid gzip header".to_string());
    }
    let flags = bytes[pos + 3];
    if flags & 0xe0 != 0 {
        return Err("unsupported gzip flags".to_string());
    }
    let mut p = pos + 10;
    if flags & 0x04 != 0 {
        if p + 2 > bytes.len() {
            return Err("truncated gzip extra field".to_string());
        }
        let xlen = u16::from_le_bytes([bytes[p], bytes[p + 1]]) as usize;
        p += 2 + xlen;
        if p > bytes.len() {
            return Err("truncated gzip extra field".to_string());
        }
    }
    for mask in [0x08u8, 0x10u8] {
        if flags & mask != 0 {
            while p < bytes.len() && bytes[p] != 0 {
                p += 1;
            }
            if p >= bytes.len() {
                return Err("truncated gzip header string".to_string());
            }
            p += 1;
        }
    }
    if flags & 0x02 != 0 {
        p += 2;
    }
    if p > bytes.len() {
        return Err("truncated gzip stream".to_string());
    }
    Ok(p)
}

/// Streaming bounded gzip decode (multi-member aware): inflates each member
/// through a fixed 32 KiB wrapping window (the max deflate back-reference
/// distance), verifies CRC32/ISIZE, and stops as soon as the cap is exceeded.
fn decode_gzip_bounded(
    bytes: &[u8],
    cap: usize,
    max_bytes: usize,
) -> Result<Vec<u8>, DecompressionError> {
    use miniz_oxide::inflate::TINFLStatus;
    use miniz_oxide::inflate::core::{DecompressorOxide, decompress};

    const WINDOW: usize = 32 * 1024;
    let mut out = Vec::new();
    let mut pos = 0usize;
    let mut out_buf = [0u8; WINDOW];
    while pos < bytes.len() {
        let data_start = gzip_member_header_end(bytes, pos).map_err(DecompressionError::Malformed)?;
        let mut decompressor = DecompressorOxide::new();
        let mut crc = crc32fast::Hasher::new();
        let mut member_out: u64 = 0;
        let mut consumed_total: usize = 0;
        let mut out_pos: usize = 0;
        loop {
            let input = &bytes[data_start + consumed_total..];
            let (status, read, written) = decompress(
                &mut decompressor,
                input,
                &mut out_buf,
                out_pos,
                0,
            );
            consumed_total += read;
            if written > 0 {
                if out.len().saturating_add(written) > cap {
                    return Err(limit_error(cap, max_bytes));
                }
                let first = (WINDOW - out_pos).min(written);
                let chunk_a = &out_buf[out_pos..out_pos + first];
                crc.update(chunk_a);
                out.extend_from_slice(chunk_a);
                if written > first {
                    let chunk_b = &out_buf[..written - first];
                    crc.update(chunk_b);
                    out.extend_from_slice(chunk_b);
                }
                member_out += written as u64;
                out_pos = (out_pos + written) % WINDOW;
            }
            match status {
                TINFLStatus::Done => break,
                TINFLStatus::HasMoreOutput => {
                    if read == 0 && written == 0 {
                        return Err(DecompressionError::Malformed(
                            "malformed gzip stream".to_string(),
                        ));
                    }
                }
                _ => {
                    return Err(DecompressionError::Malformed(
                        "malformed gzip stream".to_string(),
                    ));
                }
            }
        }
        let trailer = data_start + consumed_total;
        if trailer + 8 > bytes.len() {
            return Err(DecompressionError::Malformed(
                "truncated gzip trailer".to_string(),
            ));
        }
        let expected_crc = u32::from_le_bytes([
            bytes[trailer],
            bytes[trailer + 1],
            bytes[trailer + 2],
            bytes[trailer + 3],
        ]);
        let expected_size = u32::from_le_bytes([
            bytes[trailer + 4],
            bytes[trailer + 5],
            bytes[trailer + 6],
            bytes[trailer + 7],
        ]);
        if crc.finalize() != expected_crc {
            return Err(DecompressionError::Malformed(
                "gzip CRC mismatch".to_string(),
            ));
        }
        if (member_out & 0xffff_ffff) as u32 != expected_size {
            return Err(DecompressionError::Malformed(
                "gzip size mismatch".to_string(),
            ));
        }
        pos = trailer + 8;
    }
    if pos == 0 {
        return Err(DecompressionError::Malformed(
            "invalid gzip header".to_string(),
        ));
    }
    Ok(out)
}

fn decode_zstd_bounded(
    bytes: &[u8],
    cap: usize,
    max_bytes: usize,
) -> Result<Vec<u8>, DecompressionError> {
    let malformed = || DecompressionError::Malformed("malformed zstd stream".to_string());
    let mut decoder = zstd::stream::read::Decoder::with_buffer(bytes).map_err(|_| malformed())?;
    decoder
        .window_log_max(ZSTD_MAX_WINDOW_LOG)
        .map_err(|_| malformed())?;
    let mut out = Vec::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let read = decoder.read(&mut buf).map_err(|_| malformed())?;
        if read == 0 {
            break;
        }
        if out.len().saturating_add(read) > cap {
            return Err(limit_error(cap, max_bytes));
        }
        out.extend_from_slice(&buf[..read]);
    }
    Ok(out)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn lookup(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> + use<> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
            .collect();
        move |name: &str| map.get(name).cloned()
    }

    fn enabled() -> DecompressionConfig {
        DecompressionConfig {
            enabled: true,
            max_bytes: DEFAULT_DECOMPRESSION_MAX_BYTES,
            max_ratio: DEFAULT_DECOMPRESSION_MAX_RATIO,
        }
    }

    fn gzip(data: &[u8]) -> Vec<u8> {
        let mut out = vec![0x1f, 0x8b, 0x08, 0x00, 0, 0, 0, 0, 0, 0xff];
        out.extend_from_slice(&miniz_oxide::deflate::compress_to_vec(data, 6));
        let mut crc = crc32fast::Hasher::new();
        crc.update(data);
        out.extend_from_slice(&crc.finalize().to_le_bytes());
        out.extend_from_slice(&(data.len() as u32).to_le_bytes());
        out
    }

    #[test]
    fn decompression_defaults_off_and_flags_override() {
        let defaults = DecompressionConfig::from_lookup(lookup(&[]));
        assert!(!defaults.enabled);
        assert_eq!(defaults.max_bytes, DEFAULT_DECOMPRESSION_MAX_BYTES);
        assert_eq!(defaults.max_ratio, DEFAULT_DECOMPRESSION_MAX_RATIO);

        let configured = DecompressionConfig::from_lookup(lookup(&[
            (DECOMPRESSION_ENABLED_ENV, "true"),
            (DECOMPRESSION_MAX_BYTES_ENV, "1024"),
            (DECOMPRESSION_MAX_RATIO_ENV, "10"),
        ]));
        assert!(configured.enabled);
        assert_eq!(configured.max_bytes, 1024);
        assert_eq!(configured.max_ratio, 10);
    }

    #[test]
    fn nested_unknown_and_disabled_encodings_are_rejected() {
        assert_eq!(parse_encoding(None, enabled()).unwrap(), None);
        assert_eq!(parse_encoding(Some("identity"), enabled()).unwrap(), None);
        assert_eq!(
            parse_encoding(Some("gzip"), enabled()).unwrap(),
            Some(Encoding::Gzip)
        );
        assert_eq!(
            parse_encoding(Some("zstd"), enabled()).unwrap(),
            Some(Encoding::Zstd)
        );
        assert!(matches!(
            parse_encoding(Some("gzip, gzip"), enabled()),
            Err(DecompressionError::Unsupported(_))
        ));
        assert!(matches!(
            parse_encoding(Some("br"), enabled()),
            Err(DecompressionError::Unsupported(_))
        ));
        assert!(matches!(
            parse_encoding(Some("gzip"), DecompressionConfig::default()),
            Err(DecompressionError::Unsupported(_))
        ));
    }

    #[test]
    fn gzip_round_trip_and_compression_bomb_abort() {
        let payload = b"{\"ok\":true}";
        let compressed = gzip(payload);
        assert_eq!(decode(&compressed, Encoding::Gzip, enabled()).unwrap(), payload);

        // Output larger than the 32 KiB sliding window and multi-member input.
        let mut state = 0x1234_5678u32;
        let large: Vec<u8> = (0..100_000)
            .map(|_| {
                state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                (state >> 24) as u8
            })
            .collect();
        let large_gz = gzip(&large);
        assert_eq!(decode(&large_gz, Encoding::Gzip, enabled()).unwrap(), large);
        let mut two_members = gzip(b"{\"a\":1}");
        two_members.extend_from_slice(&gzip(b"{\"b\":2}"));
        assert_eq!(
            decode(&two_members, Encoding::Gzip, enabled()).unwrap(),
            b"{\"a\":1}{\"b\":2}"
        );

        let bomb = gzip(&vec![b'a'; 1_000_000]);
        let err = decode(&bomb, Encoding::Gzip, enabled()).unwrap_err();
        match err {
            DecompressionError::TooLarge(detail) => assert!(detail.contains("ratio")),
            other => panic!("expected ratio rejection, got {other:?}"),
        }

        let mut tiny = enabled();
        tiny.max_bytes = 100;
        tiny.max_ratio = 10_000;
        let err = decode(&gzip(&vec![b'a'; 1_000]), Encoding::Gzip, tiny).unwrap_err();
        match err {
            DecompressionError::TooLarge(detail) => assert!(detail.contains("100 bytes")),
            other => panic!("expected absolute rejection, got {other:?}"),
        }

        // Malformed input is a 400-class failure, never a panic.
        assert!(matches!(
            decode(b"not gzip", Encoding::Gzip, enabled()),
            Err(DecompressionError::Malformed(_))
        ));
    }

    #[test]
    fn zstd_round_trip_and_cap() {
        let payload = b"{\"ok\":true}";
        let compressed = zstd::stream::encode_all(&payload[..], 1).unwrap();
        assert_eq!(decode(&compressed, Encoding::Zstd, enabled()).unwrap(), payload);

        let mut small = enabled();
        small.max_bytes = 4;
        assert!(matches!(
            decode(&compressed, Encoding::Zstd, small),
            Err(DecompressionError::TooLarge(_))
        ));
    }
}
