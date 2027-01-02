//! Analytics query surface: bounded in-process result cache, per-query
//! admission/cancellation guard and bounded result serialization, alongside
//! the event-volume report helpers.

use std::collections::{BTreeMap, HashMap};
use std::io::{self, Write};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::Utc;
use open_engage_analytics::{AnalyticsError, CancellationToken, QueryMeta, QueryResult};
use open_engage_storage::analytics::VolumeBucket;
use open_engage_storage::resources::{MemPermit, QueuePermit};
use open_engage_storage::scheduler::AdmissionPermit;
use serde_json::{Value, json};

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

/// Successful query payload kept in the bounded result cache.
#[derive(Debug, Clone)]
pub struct AnalyticsPayload {
    pub columns: Vec<String>,
    pub rows: Vec<Value>,
    pub row_count: usize,
    pub meta: QueryMeta,
    /// Serialized `rows` array bytes, used for cache byte accounting.
    pub bytes: usize,
}

/// Outcome of a bounded result-cache lookup.
#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)]
pub enum CacheLookup {
    Disabled,
    Miss,
    Stale,
    Hit(AnalyticsPayload),
}

#[derive(Debug, Clone)]
struct CacheEntry {
    payload: AnalyticsPayload,
    stored_at: Instant,
    last_used: Instant,
}

#[derive(Debug)]
struct CacheState {
    entries: HashMap<String, CacheEntry>,
    bytes: usize,
}

/// In-process cache keyed by exact SQL text. Entries expire after the
/// configured TTL and are evicted oldest-used-first to stay within the entry
/// and byte bounds.
#[derive(Debug, Clone)]
pub struct AnalyticsCache {
    state: Arc<Mutex<CacheState>>,
    ttl: Duration,
    max_entries: usize,
    max_bytes: usize,
}

impl AnalyticsCache {
    pub fn new(ttl: Duration, max_entries: usize, max_bytes: usize) -> Self {
        Self {
            state: Arc::new(Mutex::new(CacheState {
                entries: HashMap::new(),
                bytes: 0,
            })),
            ttl,
            max_entries: max_entries.max(1),
            max_bytes: max_bytes.max(1),
        }
    }

    pub fn lookup(&self, sql: &str, max_age_ms: Option<u64>) -> CacheLookup {
        if self.ttl.is_zero() {
            return CacheLookup::Disabled;
        }
        let now = Instant::now();
        let mut guard = match self.state.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        let Some(entry) = guard.entries.get_mut(sql) else {
            return CacheLookup::Miss;
        };
        let expired = now.duration_since(entry.stored_at) >= self.ttl;
        let too_old = max_age_ms.is_some_and(|max_age_ms| {
            let age_ms = (Utc::now() - entry.payload.meta.as_of)
                .num_milliseconds()
                .max(0);
            u64::try_from(age_ms).unwrap_or(u64::MAX) > max_age_ms
        });
        if expired {
            if let Some(removed) = guard.entries.remove(sql) {
                guard.bytes = guard.bytes.saturating_sub(removed.payload.bytes);
            }
            return CacheLookup::Stale;
        }
        if too_old {
            return CacheLookup::Stale;
        }
        entry.last_used = now;
        CacheLookup::Hit(entry.payload.clone())
    }

    pub fn insert(&self, sql: String, payload: AnalyticsPayload) {
        if self.ttl.is_zero() || payload.bytes > self.max_bytes {
            return;
        }
        let now = Instant::now();
        let mut guard = match self.state.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        let ttl = self.ttl;
        let expired: Vec<String> = guard
            .entries
            .iter()
            .filter(|(_, entry)| now.duration_since(entry.stored_at) >= ttl)
            .map(|(sql, _)| sql.clone())
            .collect();
        for key in expired {
            if let Some(removed) = guard.entries.remove(&key) {
                guard.bytes = guard.bytes.saturating_sub(removed.payload.bytes);
            }
        }
        if let Some(replaced) = guard.entries.remove(&sql) {
            guard.bytes = guard.bytes.saturating_sub(replaced.payload.bytes);
        }
        while !guard.entries.is_empty()
            && (guard.entries.len() >= self.max_entries
                || guard.bytes.saturating_add(payload.bytes) > self.max_bytes)
        {
            let Some(oldest) = guard
                .entries
                .iter()
                .min_by_key(|(_, entry)| entry.last_used)
                .map(|(key, _)| key.clone())
            else {
                break;
            };
            if let Some(removed) = guard.entries.remove(&oldest) {
                guard.bytes = guard.bytes.saturating_sub(removed.payload.bytes);
            }
        }
        if guard.entries.len() >= self.max_entries
            || guard.bytes.saturating_add(payload.bytes) > self.max_bytes
        {
            return;
        }
        guard.bytes = guard.bytes.saturating_add(payload.bytes);
        guard.entries.insert(
            sql,
            CacheEntry {
                payload,
                stored_at: now,
                last_used: now,
            },
        );
    }
}

/// RAII guard holding one query's queue, memory and admission leases. Dropping
/// it cancels the cooperative token so HTTP disconnects, route timeouts and
/// outer timeouts stop engine work and release all permits.
pub struct AnalyticsQueryGuard {
    _queue: QueuePermit,
    memory: MemPermit,
    _admission: AdmissionPermit,
    cancel: CancellationToken,
}

impl AnalyticsQueryGuard {
    pub fn new(queue: QueuePermit, memory: MemPermit, admission: AdmissionPermit) -> Self {
        Self {
            _queue: queue,
            memory,
            _admission: admission,
            cancel: CancellationToken::new(),
        }
    }

    pub fn memory_limit_bytes(&self) -> usize {
        self.memory.bytes()
    }

    pub fn cancellation_token(&self) -> CancellationToken {
        self.cancel.clone()
    }

    pub fn cancel(&self) {
        self.cancel.cancel();
    }
}

impl Drop for AnalyticsQueryGuard {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

/// `std::io::Write` sink that fails once output would exceed `limit`, so
/// Arrow JSON serialization never buffers an unbounded result.
struct LimitedWriter {
    buffer: Vec<u8>,
    limit: usize,
    exceeded: bool,
}

impl LimitedWriter {
    fn new(limit: usize) -> Self {
        Self {
            buffer: Vec::new(),
            limit,
            exceeded: false,
        }
    }
}

impl Write for LimitedWriter {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let output_exceeded = |sink: &mut Self| {
            sink.exceeded = true;
            io::Error::new(io::ErrorKind::WriteZero, "result limit exceeded")
        };
        let Some(next) = self.buffer.len().checked_add(data.len()) else {
            return Err(output_exceeded(self));
        };
        if next > self.limit {
            return Err(output_exceeded(self));
        }
        self.buffer.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn result_too_large() -> AnalyticsError {
    AnalyticsError::ResourceExhausted {
        code: "analytics.result_too_large",
        detail: "result exceeded the configured byte bound".to_string(),
    }
}

fn engine_error() -> AnalyticsError {
    AnalyticsError::Engine {
        code: "analytics.engine_error",
    }
}

/// Serialize batches to a bounded JSON rows array and derive the column list
/// from the first non-empty batch schema.
pub fn serialize_query_result(
    result: QueryResult,
    max_result_bytes: usize,
) -> Result<AnalyticsPayload, AnalyticsError> {
    let QueryResult { batches, meta } = result;
    let columns: Vec<String> = batches
        .first()
        .map(|batch| {
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect()
        })
        .unwrap_or_default();
    let mut sink = LimitedWriter::new(max_result_bytes);
    {
        let mut writer = arrow_json::WriterBuilder::new()
            .with_explicit_nulls(true)
            .build::<_, arrow_json::writer::JsonArray>(&mut sink);
        for batch in &batches {
            if writer.write(batch).is_err() {
                return Err(if writer.get_ref().exceeded {
                    result_too_large()
                } else {
                    engine_error()
                });
            }
        }
        if writer.finish().is_err() {
            return Err(if writer.get_ref().exceeded {
                result_too_large()
            } else {
                engine_error()
            });
        }
    }
    if sink.exceeded {
        return Err(result_too_large());
    }
    let rows: Vec<Value> = serde_json::from_slice(&sink.buffer).map_err(|_| engine_error())?;
    let bytes = sink.buffer.len();
    Ok(AnalyticsPayload {
        columns,
        row_count: rows.len(),
        rows,
        meta,
        bytes,
    })
}

/// Build the wire response body with freshness metadata recomputed at
/// response time from the result's `as_of`.
pub fn response_json(payload: &AnalyticsPayload, cached: bool) -> Value {
    let age_seconds = (Utc::now() - payload.meta.as_of).num_milliseconds().max(0) as f64 / 1000.0;
    let meta = &payload.meta;
    json!({
        "columns": &payload.columns,
        "rows": &payload.rows,
        "row_count": payload.row_count,
        "meta": {
            "engine": &meta.engine,
            "plan_strategy": &meta.plan_strategy,
            "manifest_epoch": meta.manifest_epoch,
            "visible_blocks": meta.visible_blocks,
            "scanned_blocks": meta.scanned_blocks,
            "pruned_blocks": meta.pruned_blocks,
            "row_groups_total": meta.row_groups_total,
            "row_groups_scanned": meta.row_groups_scanned,
            "row_groups_pruned": meta.row_groups_pruned,
            "bytes_read": meta.bytes_read,
            "rows_scanned": meta.rows_scanned,
            "pg_rows_scanned": meta.pg_rows_scanned,
            "projected_columns": &meta.projected_columns,
            "projections_used": &meta.projections_used,
            "as_of": meta.as_of.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            "age_seconds": age_seconds,
            "live_tail_merged": meta.live_tail_merged,
            "degraded": meta.degraded,
            "cached": cached,
        }
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    fn stub_payload(bytes: usize, as_of: chrono::DateTime<Utc>) -> AnalyticsPayload {
        AnalyticsPayload {
            columns: vec!["n".to_string()],
            rows: vec![json!({"n": 1})],
            row_count: 1,
            meta: QueryMeta {
                engine: "stub".to_string(),
                plan_strategy: "empty".to_string(),
                manifest_epoch: None,
                visible_blocks: 0,
                scanned_blocks: 0,
                pruned_blocks: 0,
                row_groups_total: 0,
                row_groups_scanned: 0,
                row_groups_pruned: 0,
                bytes_read: 0,
                rows_scanned: 0,
                pg_rows_scanned: 0,
                projected_columns: Vec::new(),
                projections_used: Vec::new(),
                as_of,
                age_seconds: 0.0,
                live_tail_merged: false,
                degraded: false,
            },
            bytes,
        }
    }

    #[test]
    fn cache_ttl_disabled_miss_stale_hit_and_evicts_oldest() {
        let disabled = AnalyticsCache::new(Duration::ZERO, 2, 100);
        assert!(matches!(
            disabled.lookup("select 1", None),
            CacheLookup::Disabled
        ));

        let cache = AnalyticsCache::new(Duration::from_secs(60), 2, 100);
        assert!(matches!(cache.lookup("select 1", None), CacheLookup::Miss));
        cache.insert("select 1".to_string(), stub_payload(30, Utc::now()));
        cache.insert("select 2".to_string(), stub_payload(30, Utc::now()));
        assert!(matches!(
            cache.lookup("select 1", None),
            CacheLookup::Hit(_)
        ));
        cache.insert("select 3".to_string(), stub_payload(30, Utc::now()));
        assert!(matches!(
            cache.lookup("select 2", None),
            CacheLookup::Stale | CacheLookup::Miss
        ));
        assert!(matches!(
            cache.lookup("select 3", None),
            CacheLookup::Hit(_)
        ));

        let old = stub_payload(10, Utc::now() - chrono::Duration::seconds(10));
        cache.insert("old".to_string(), old);
        assert!(matches!(
            cache.lookup("old", Some(1000)),
            CacheLookup::Stale
        ));
        assert!(matches!(cache.lookup("old", None), CacheLookup::Hit(_)));

        let expired = AnalyticsCache::new(Duration::from_millis(1), 2, 100);
        expired.insert("select 1".to_string(), stub_payload(10, Utc::now()));
        std::thread::sleep(Duration::from_millis(5));
        assert!(matches!(
            expired.lookup("select 1", None),
            CacheLookup::Stale
        ));
        assert!(matches!(
            expired.lookup("select 1", None),
            CacheLookup::Miss
        ));
    }

    #[test]
    fn limited_writer_marks_overflow_instead_of_growing() {
        let mut sink = LimitedWriter::new(3);
        assert!(sink.write_all(b"abc").is_ok());
        assert!(sink.write_all(b"d").is_err());
        assert!(sink.exceeded);
        assert_eq!(sink.buffer, b"abc");
    }

    #[test]
    fn response_recomputes_age_and_includes_cached_flag() {
        let payload = stub_payload(10, Utc::now() - chrono::Duration::seconds(5));
        let body = response_json(&payload, true);
        assert_eq!(body["row_count"], 1);
        assert_eq!(body["meta"]["cached"], true);
        let age = body["meta"]["age_seconds"].as_f64().unwrap();
        assert!((4.0..7.0).contains(&age), "age={age}");
        assert!(body["meta"]["as_of"].as_str().unwrap().ends_with('Z'));
    }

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
