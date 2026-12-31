//! Event-volume report helpers: strict `hours` parsing and dense UTC output.

use std::collections::BTreeMap;

use open_engage_storage::analytics::VolumeBucket;

pub const DEFAULT_HOURS: i64 = 24;
pub const MAX_HOURS: i64 = 720;
pub const HOUR_SECONDS: i64 = 3600;
pub const QUERY_TIMEOUT_MS: i64 = 3000;
pub const REPORT_CONCURRENCY: usize = 2;

/// Parse the `hours` query value: absent defaults to 24; otherwise a strict
/// decimal integer in `1..=720`.
pub fn parse_hour_range(raw: Option<&str>) -> Option<i64> {
    let Some(raw) = raw else {
        return Some(DEFAULT_HOURS);
    };
    if raw.is_empty() || !raw.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let hours = raw.parse::<i64>().ok()?;
    (1..=MAX_HOURS).contains(&hours).then_some(hours)
}

/// Fill missing hours with zero counts for dense UTC output.
pub fn dense_buckets(start: i64, end: i64, rows: Vec<VolumeBucket>) -> Vec<VolumeBucket> {
    let mut by_bucket: BTreeMap<i64, VolumeBucket> = rows
        .into_iter()
        .filter(|row| row.bucket >= start && row.bucket < end)
        .map(|row| (row.bucket, row))
        .collect();
    let mut dense = Vec::new();
    let mut bucket = start;
    while bucket < end {
        dense.push(by_bucket.remove(&bucket).unwrap_or(VolumeBucket {
            bucket,
            http: 0,
            batch: 0,
            sdk: 0,
            imported: 0,
        }));
        bucket += HOUR_SECONDS;
    }
    dense
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn dense_buckets_fill_zero_hours_and_sort() {
        let start = 1_700_000_000 / 3600 * 3600;
        let end = start + 3 * 3600;
        let dense = dense_buckets(
            start,
            end,
            vec![VolumeBucket {
                bucket: start + 3600,
                http: 2,
                batch: 1,
                sdk: 0,
                imported: 0,
            }],
        );
        assert_eq!(dense.len(), 3);
        assert_eq!(dense[0].bucket, start);
        assert_eq!(dense[0].http, 0);
        assert_eq!(dense[1].http, 2);
        assert_eq!(dense[2].batch, 0);
    }
}
