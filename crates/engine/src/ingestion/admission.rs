use std::sync::{Mutex, MutexGuard};

use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, PgPool};

use open_engage_storage::ingestion as gdb;

use super::*;

pub const ADMISSION_DISABLED_ENV: &str = "OPENENGAGE_INGEST_ADMISSION_DISABLED";
pub const TOKEN_BUCKETS_ENABLED_ENV: &str = "OPENENGAGE_INGEST_ADMISSION_TOKEN_BUCKETS";
pub const MAX_IN_FLIGHT_REQUESTS_ENV: &str = "OPENENGAGE_INGEST_MAX_IN_FLIGHT_REQUESTS";
pub const MAX_IN_FLIGHT_BYTES_ENV: &str = "OPENENGAGE_INGEST_MAX_IN_FLIGHT_BYTES";

// ---------------------------------------------------------------- config

fn parse_bool_flag(raw: Option<&str>, default: bool) -> bool {
    match raw.map(str::trim).filter(|value| !value.is_empty()) {
        None => default,
        Some(value) => match value.to_ascii_lowercase().as_str() {
            "1" | "true" | "on" | "yes" => true,
            "0" | "false" | "off" | "no" => false,
            _ => default,
        },
    }
}

fn parse_positive(raw: Option<&str>) -> Option<i64> {
    raw?.trim().parse::<i64>().ok().filter(|value| *value > 0)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AdmissionConfig {
    /// Emergency rollback: skip all quota/byte/in-flight mitigation without a
    /// code change (hard body/decompression/row safety caps stay enforced).
    pub disabled: bool,
    /// New token-bucket limiter flag: per-second request + byte buckets.
    /// Disabling keeps the legacy events/1s+1m+1h and request/1m buckets.
    pub token_buckets: bool,
}

impl Default for AdmissionConfig {
    fn default() -> Self {
        Self {
            disabled: false,
            token_buckets: true,
        }
    }
}

impl AdmissionConfig {
    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Self {
        Self {
            disabled: parse_bool_flag(get(ADMISSION_DISABLED_ENV).as_deref(), false),
            token_buckets: parse_bool_flag(get(TOKEN_BUCKETS_ENABLED_ENV).as_deref(), true),
        }
    }

    pub fn from_env() -> Self {
        Self::from_lookup(|name| std::env::var(name).ok())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestKind {
    Single,
    Batch,
}

#[derive(Debug, Clone)]
pub struct AdmissionCtx {
    /// Server-owned deployment/tenant scope (ADR-019). The default
    /// deployment-scoped tenancy leaves this `None` and shares the deployment
    /// bucket keys; a provided tenant gets an isolated hash-prefixed key.
    pub tenant: Option<String>,
    pub kind: RequestKind,
}

impl AdmissionCtx {
    pub fn new(kind: RequestKind) -> Self {
        Self { tenant: None, kind }
    }
    pub fn single() -> Self {
        Self::new(RequestKind::Single)
    }
    pub fn batch() -> Self {
        Self::new(RequestKind::Batch)
    }
    pub fn for_tenant(tenant: impl Into<String>, kind: RequestKind) -> Self {
        Self {
            tenant: Some(tenant.into()),
            kind,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AdmissionCost {
    pub events: i64,
    pub bytes: i64,
}

impl AdmissionCost {
    pub fn new(events: i64, bytes: i64) -> Self {
        Self {
            events: events.max(0),
            bytes: bytes.max(0),
        }
    }
}

/// Admission rejection. Limit rejections map to HTTP 429 with Retry-After and
/// rate headers; storage failures keep their retryable engine classification.
#[derive(Debug)]
pub enum RateLimited {
    Limit {
        code: String,
        detail: String,
        rate: RateInfo,
    },
    Backend(IngestError),
}

impl RateLimited {
    fn limit(code: &str, detail: String, rate: RateInfo) -> Self {
        Self::Limit {
            code: code.to_string(),
            detail,
            rate,
        }
    }

    pub fn rate_info(&self) -> Option<&RateInfo> {
        match self {
            Self::Limit { rate, .. } => Some(rate),
            Self::Backend(_) => None,
        }
    }
}

impl std::fmt::Display for RateLimited {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Limit { code, detail, .. } => write!(f, "{code}: {detail}"),
            Self::Backend(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for RateLimited {}

impl From<RateLimited> for IngestError {
    fn from(value: RateLimited) -> Self {
        match value {
            RateLimited::Limit { code, detail, rate } => {
                IngestError::RateLimited { code, detail, rate }
            }
            RateLimited::Backend(error) => error,
        }
    }
}

// ---------------------------------------------------------------- buckets

fn bucket_start(now: DateTime<Utc>, kind: &str) -> DateTime<Utc> {
    let secs = now.timestamp();
    let start = match kind {
        "1s" => secs,
        "1m" => secs - secs.rem_euclid(60),
        _ => secs - secs.rem_euclid(3600),
    };
    DateTime::from_timestamp(start, 0).unwrap_or(now)
}

fn bucket_seconds(kind: &str) -> i64 {
    match kind {
        "1s" => 1,
        "1m" => 60,
        _ => 3600,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BucketCategory {
    Events,
    Request,
    Bytes,
}

impl BucketCategory {
    fn rejection_code(self) -> &'static str {
        match self {
            Self::Events | Self::Bytes => "quota_exceeded",
            Self::Request => "rate_limited",
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct BucketSpec {
    counter: &'static str,
    category: BucketCategory,
    kind: &'static str,
    limit_key: &'static str,
    default_limit: i64,
    delta: i64,
}

fn scoped_counter(ctx: &AdmissionCtx, base: &str) -> String {
    match ctx
        .tenant
        .as_deref()
        .map(str::trim)
        .filter(|tenant| !tenant.is_empty())
    {
        None => base.to_string(),
        Some(tenant) => {
            let digest = Sha256::digest(tenant.as_bytes());
            format!("t.{}.{base}", hex::encode(&digest[..8]))
        }
    }
}

fn buckets_for(
    config: AdmissionConfig,
    ctx: &AdmissionCtx,
    cost: AdmissionCost,
) -> Vec<BucketSpec> {
    let (requests, rps_key, rps_default, rps_limit_key, rpm_default) = match ctx.kind {
        RequestKind::Batch => (
            "rl.ingest.batch",
            "ingest.batch_requests_per_second",
            DEFAULT_BATCH_REQUESTS_PER_SECOND,
            "ingest.batch_requests_per_minute",
            DEFAULT_BATCH_REQUESTS_PER_MINUTE,
        ),
        RequestKind::Single => (
            "rl.ingest.single",
            "ingest.single_requests_per_second",
            DEFAULT_SINGLE_REQUESTS_PER_SECOND,
            "ingest.single_requests_per_minute",
            DEFAULT_SINGLE_REQUESTS_PER_MINUTE,
        ),
    };
    let mut buckets = vec![
        BucketSpec {
            counter: "ingest.events",
            category: BucketCategory::Events,
            kind: "1s",
            limit_key: "ingest.events_per_second",
            default_limit: DEFAULT_EVENTS_PER_SECOND,
            delta: cost.events,
        },
        BucketSpec {
            counter: "ingest.events",
            category: BucketCategory::Events,
            kind: "1m",
            limit_key: "ingest.events_per_minute",
            default_limit: DEFAULT_EVENTS_PER_MINUTE,
            delta: cost.events,
        },
        BucketSpec {
            counter: "ingest.events",
            category: BucketCategory::Events,
            kind: "1h",
            limit_key: "ingest.events_per_hour",
            default_limit: DEFAULT_EVENTS_PER_HOUR,
            delta: cost.events,
        },
        BucketSpec {
            counter: requests,
            category: BucketCategory::Request,
            kind: "1m",
            limit_key: rps_limit_key,
            default_limit: rpm_default,
            delta: 1,
        },
    ];
    if config.token_buckets {
        buckets.push(BucketSpec {
            counter: requests,
            category: BucketCategory::Request,
            kind: "1s",
            limit_key: rps_key,
            default_limit: rps_default,
            delta: 1,
        });
        buckets.push(BucketSpec {
            counter: "ingest.bytes",
            category: BucketCategory::Bytes,
            kind: "1s",
            limit_key: "ingest.bytes_per_second",
            default_limit: DEFAULT_INGEST_BYTES_PER_SECOND,
            delta: cost.bytes,
        });
    }
    buckets
}

fn disabled_rate(now: DateTime<Utc>) -> RateInfo {
    RateInfo {
        limit: 0,
        remaining: 0,
        reset: now.timestamp(),
        retry_after: 1,
    }
}

pub struct Admission<'a> {
    pool: &'a PgPool,
    config: AdmissionConfig,
}

impl<'a> Admission<'a> {
    pub fn new(pool: &'a PgPool) -> Self {
        Self::with_config(pool, AdmissionConfig::from_env())
    }

    pub fn with_config(pool: &'a PgPool, config: AdmissionConfig) -> Self {
        Self { pool, config }
    }

    /// Required ING-003 interface: consume `cost` for `ctx`, returning the
    /// admission domain error when a bucket/cap rejects the request.
    #[allow(clippy::result_large_err)]
    pub async fn check_and_consume(
        &self,
        ctx: &AdmissionCtx,
        cost: AdmissionCost,
    ) -> std::result::Result<(), RateLimited> {
        self.consume_with_rate(ctx, cost).await.map(|_| ())
    }

    /// Admission check + increment over sharded fixed-window buckets. Returns
    /// the tightest bucket's rate info for response headers. Limits and usage
    /// are fetched in two batched queries; the approximate read-then-increment
    /// race is bounded by concurrent admissions (see ING-003 evidence).
    #[allow(clippy::result_large_err)]
    pub async fn consume_with_rate(
        &self,
        ctx: &AdmissionCtx,
        cost: AdmissionCost,
    ) -> std::result::Result<RateInfo, RateLimited> {
        if self.config.disabled {
            return Ok(disabled_rate(Utc::now()));
        }
        let backend = |error: IngestError| RateLimited::Backend(error);
        let mut tx = self.pool.begin().await.map_err(|e| backend(e.into()))?;
        let now = gdb::now(&mut tx).await.map_err(|e| backend(e.into()))?;
        let buckets = buckets_for(self.config, ctx, cost);
        let limit_keys: Vec<&str> = buckets.iter().map(|bucket| bucket.limit_key).collect();
        let limits = gdb::get_limits(&limit_keys, &mut tx)
            .await
            .map_err(|e| backend(e.into()))?;
        let usage_keys: Vec<(String, String, DateTime<Utc>)> = buckets
            .iter()
            .map(|bucket| {
                (
                    scoped_counter(ctx, bucket.counter),
                    bucket.kind.to_string(),
                    bucket_start(now, bucket.kind),
                )
            })
            .collect();
        let usage = gdb::usage_totals(&usage_keys, &mut tx)
            .await
            .map_err(|e| backend(e.into()))?;

        let mut tightest: Option<RateInfo> = None;
        for bucket in &buckets {
            if bucket.delta <= 0 {
                continue;
            }
            let limit = limits
                .get(bucket.limit_key)
                .copied()
                .unwrap_or(bucket.default_limit);
            let start = bucket_start(now, bucket.kind);
            let counter = scoped_counter(ctx, bucket.counter);
            let used = usage
                .get(&(counter, bucket.kind.to_string()))
                .copied()
                .unwrap_or(0);
            let retry_after =
                (start.timestamp() + bucket_seconds(bucket.kind) - now.timestamp()).max(1);
            let rate = RateInfo {
                limit,
                remaining: (limit - used - bucket.delta).max(0),
                reset: start.timestamp() + bucket_seconds(bucket.kind),
                retry_after,
            };
            if used + bucket.delta > limit {
                return Err(RateLimited::limit(
                    bucket.category.rejection_code(),
                    format!("limit exceeded for {} (limit {limit})", bucket.limit_key),
                    rate,
                ));
            }
            let replace = match &tightest {
                None => true,
                Some(current) => rate.remaining < current.remaining,
            };
            if replace {
                tightest = Some(rate);
            }
        }
        for bucket in &buckets {
            if bucket.delta <= 0 {
                continue;
            }
            let start = bucket_start(now, bucket.kind);
            let counter = scoped_counter(ctx, bucket.counter);
            gdb::usage_increment(
                &mut tx,
                &counter,
                bucket.kind,
                start,
                bucket.delta,
                USAGE_COUNTER_SHARDS,
            )
            .await
            .map_err(|e| backend(e.into()))?;
        }
        tx.commit().await.map_err(|e| backend(e.into()))?;
        Ok(tightest.unwrap_or_else(|| disabled_rate(now)))
    }
}

/// Legacy admission wrapper (events + request buckets, no byte cost).
#[allow(clippy::result_large_err)]
pub async fn admit(pool: &PgPool, event_delta: i64, is_batch: bool) -> Result<RateInfo> {
    admit_cost(pool, event_delta, 0, is_batch).await
}

/// Admission wrapper charging event, request and encoded-byte budgets.
#[allow(clippy::result_large_err)]
pub async fn admit_cost(
    pool: &PgPool,
    event_delta: i64,
    bytes: i64,
    is_batch: bool,
) -> Result<RateInfo> {
    let ctx = match is_batch {
        true => AdmissionCtx::batch(),
        false => AdmissionCtx::single(),
    };
    Admission::new(pool)
        .consume_with_rate(&ctx, AdmissionCost::new(event_delta, bytes))
        .await
        .map_err(IngestError::from)
}

/// Accurate usage counter: called inside commit transactions only, after
/// accepted event rows are written. Retries/duplicates/rejections never reach
/// this path.
pub(super) async fn record_committed_events_at(
    conn: &mut PgConnection,
    now: DateTime<Utc>,
    events: i64,
) -> Result<()> {
    if events <= 0 {
        return Ok(());
    }
    gdb::usage_increment(
        conn,
        COMMITTED_EVENTS_COUNTER,
        "1m",
        bucket_start(now, "1m"),
        events,
        USAGE_COUNTER_SHARDS,
    )
    .await?;
    Ok(())
}

// ---------------------------------------------------------------- in-flight

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InFlightLimits {
    pub max_requests: i64,
    pub max_bytes: i64,
}

impl Default for InFlightLimits {
    fn default() -> Self {
        Self {
            max_requests: DEFAULT_MAX_IN_FLIGHT_REQUESTS,
            max_bytes: DEFAULT_MAX_IN_FLIGHT_BYTES,
        }
    }
}

impl InFlightLimits {
    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Self {
        Self {
            max_requests: parse_positive(get(MAX_IN_FLIGHT_REQUESTS_ENV).as_deref())
                .unwrap_or(DEFAULT_MAX_IN_FLIGHT_REQUESTS),
            max_bytes: parse_positive(get(MAX_IN_FLIGHT_BYTES_ENV).as_deref())
                .unwrap_or(DEFAULT_MAX_IN_FLIGHT_BYTES),
        }
    }

    pub fn from_env() -> Self {
        Self::from_lookup(|name| std::env::var(name).ok())
    }
}

#[derive(Debug, Default, Clone, Copy)]
struct InFlightCounts {
    requests: i64,
    bytes: i64,
}

pub struct InFlightBudget {
    state: Mutex<InFlightCounts>,
}

impl Default for InFlightBudget {
    fn default() -> Self {
        Self::new()
    }
}

impl InFlightBudget {
    pub const fn new() -> Self {
        Self {
            state: Mutex::new(InFlightCounts {
                requests: 0,
                bytes: 0,
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, InFlightCounts> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Acquire one request slot and `bytes` before body allocation; the guard
    /// releases both on drop.
    #[allow(clippy::result_large_err)]
    pub fn try_acquire(
        &self,
        bytes: usize,
        limits: InFlightLimits,
    ) -> std::result::Result<InFlightPermit<'_>, RateLimited> {
        let bytes = i64::try_from(bytes).unwrap_or(i64::MAX);
        let mut state = self.lock();
        let now = Utc::now();
        let rejection = |detail: String, limit: i64| {
            RateLimited::limit(
                "rate_limited",
                detail,
                RateInfo {
                    limit,
                    remaining: 0,
                    reset: now.timestamp() + 1,
                    retry_after: 1,
                },
            )
        };
        if state.requests + 1 > limits.max_requests {
            return Err(rejection(
                format!(
                    "in-flight request limit exceeded (limit {})",
                    limits.max_requests
                ),
                limits.max_requests,
            ));
        }
        if state.bytes.saturating_add(bytes) > limits.max_bytes {
            return Err(rejection(
                format!(
                    "in-flight byte limit exceeded (limit {} bytes)",
                    limits.max_bytes
                ),
                limits.max_bytes,
            ));
        }
        state.requests += 1;
        state.bytes = state.bytes.saturating_add(bytes);
        Ok(InFlightPermit {
            budget: self,
            bytes,
        })
    }

    pub fn snapshot(&self) -> (i64, i64) {
        let state = self.lock();
        (state.requests, state.bytes)
    }
}

pub struct InFlightPermit<'a> {
    budget: &'a InFlightBudget,
    bytes: i64,
}

impl InFlightPermit<'_> {
    pub fn bytes(&self) -> i64 {
        self.bytes
    }
}

impl Drop for InFlightPermit<'_> {
    fn drop(&mut self) {
        let mut state = self.budget.lock();
        state.requests = (state.requests - 1).max(0);
        state.bytes = (state.bytes - self.bytes).max(0);
    }
}

static GLOBAL_IN_FLIGHT: InFlightBudget = InFlightBudget::new();

pub fn global_in_flight_snapshot() -> (i64, i64) {
    GLOBAL_IN_FLIGHT.snapshot()
}

/// Acquire the process-wide in-flight permit for an ingest request. Returns
/// `Ok(None)` when the emergency admission-disable flag is set.
pub fn acquire_in_flight(
    bytes: usize,
) -> std::result::Result<Option<InFlightPermit<'static>>, RateLimited> {
    if AdmissionConfig::from_env().disabled {
        return Ok(None);
    }
    let limits = InFlightLimits::from_env();
    GLOBAL_IN_FLIGHT.try_acquire(bytes, limits).map(Some)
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

    #[test]
    fn admission_flags_default_on_limiter_off_emergency_disable() {
        let defaults = AdmissionConfig::from_lookup(lookup(&[]));
        assert!(!defaults.disabled);
        assert!(defaults.token_buckets);

        let overrides = AdmissionConfig::from_lookup(lookup(&[
            (ADMISSION_DISABLED_ENV, "true"),
            (TOKEN_BUCKETS_ENABLED_ENV, "false"),
        ]));
        assert!(overrides.disabled);
        assert!(!overrides.token_buckets);
    }

    #[test]
    fn in_flight_budget_enforces_and_releases_request_and_byte_caps() {
        let budget = InFlightBudget::new();
        let one = InFlightLimits {
            max_requests: 1,
            max_bytes: 10,
        };
        let first = budget.try_acquire(4, one).expect("first permit");
        assert_eq!(budget.snapshot(), (1, 4));
        assert!(matches!(
            budget.try_acquire(4, one),
            Err(RateLimited::Limit { ref code, ref rate, .. })
                if code == "rate_limited" && rate.retry_after >= 1
        ));
        drop(first);
        assert_eq!(budget.snapshot(), (0, 0));

        let bytes_limited = InFlightLimits {
            max_requests: 8,
            max_bytes: 10,
        };
        let held = budget.try_acquire(8, bytes_limited).expect("byte permit");
        assert!(matches!(
            budget.try_acquire(3, bytes_limited),
            Err(RateLimited::Limit { .. })
        ));
        drop(held);
        assert_eq!(budget.snapshot(), (0, 0));
    }
}
