//! Shared observability primitives (ADR-021, `specifications/observability.md`):
//! metrics sink interface, lightweight OpenTelemetry-compatible W3C trace
//! context, redaction helpers, bounded route/problem labels and process RSS.
//!
//! No external telemetry service is required and export is no-op by default.

use std::collections::BTreeMap;
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

use uuid::Uuid;

/// Structured metric emission interface. Production code records through the
/// in-process Prometheus registry; tests or embedders can supply another sink.
pub trait MetricsSink: Send + Sync {
    /// Increment a counter family by `value` with bounded labels.
    fn counter(&self, family: &'static str, labels: &[(&str, &str)], value: u64);

    /// Observe one histogram duration/size in seconds/bytes.
    fn observe(
        &self,
        family: &'static str,
        bounds: &'static [f64],
        labels: &[(&str, &str)],
        seconds: f64,
    );
}

/// `MetricsSink` backed by the process-wide Prometheus registry.
#[derive(Debug, Default, Clone, Copy)]
pub struct RegistryMetricsSink;

impl MetricsSink for RegistryMetricsSink {
    fn counter(&self, family: &'static str, labels: &[(&str, &str)], value: u64) {
        crate::metrics::sink_counter(family, labels, value);
    }

    fn observe(
        &self,
        family: &'static str,
        bounds: &'static [f64],
        labels: &[(&str, &str)],
        seconds: f64,
    ) {
        crate::metrics::sink_observe(family, bounds, labels, seconds);
    }
}

/// Process-wide default sink.
pub static REGISTRY_SINK: RegistryMetricsSink = RegistryMetricsSink;

/// OpenTelemetry/W3C trace context carried across the request and child spans.
/// Export is a no-op unless an OTLP layer is attached by the host application.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraceContext {
    trace_id: [u8; 16],
    span_id: [u8; 8],
    parent_span_id: Option<[u8; 8]>,
    trace_flags: u8,
    tracestate: Option<String>,
}

fn encode_hex(bytes: &[u8]) -> String {
    hex::encode(bytes)
}

fn decode_hex<const N: usize>(value: &str) -> Option<[u8; N]> {
    if value.len() != N * 2 || !value.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let mut out = [0u8; N];
    hex::decode_to_slice(value, &mut out).ok()?;
    if out.iter().all(|b| *b == 0) {
        return None;
    }
    Some(out)
}

fn random_trace_id() -> [u8; 16] {
    let bytes = Uuid::now_v7().into_bytes();
    if bytes.iter().all(|b| *b == 0) {
        return [1; 16];
    }
    bytes
}

fn random_span_id() -> [u8; 8] {
    let bytes = Uuid::now_v7().into_bytes();
    let mut span = [0u8; 8];
    // The leading v7 bytes are the millisecond timestamp; use the random tail
    // so two spans started in the same millisecond never collide.
    span.copy_from_slice(&bytes[8..16]);
    if span.iter().all(|b| *b == 0) {
        span[0] = 1;
    }
    span
}

fn sanitize_tracestate(raw: Option<&str>) -> Option<String> {
    let raw = raw?.trim();
    if raw.is_empty() || raw.len() > 512 {
        return None;
    }
    if raw
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b' ' | b',' | b'=' | b'/' | b'-' | b'_' | b'.' | b':' | b'@'))
    {
        Some(raw.to_string())
    } else {
        None
    }
}

impl TraceContext {
    /// Start a new root trace.
    pub fn mint() -> Self {
        TraceContext {
            trace_id: random_trace_id(),
            span_id: random_span_id(),
            parent_span_id: None,
            trace_flags: 0x01,
            tracestate: None,
        }
    }

    /// Parse a W3C `traceparent` header (`00-<32hex>-<16hex>-<2hex>`).
    /// Invalid or unsupported headers return `None`; callers mint a new root.
    pub fn parse_traceparent(value: &str) -> Option<([u8; 16], [u8; 8], u8)> {
        let mut parts = value.trim().split('-');
        let version = parts.next()?;
        let trace = parts.next()?;
        let parent = parts.next()?;
        let flags = parts.next()?;
        if parts.next().is_some() || version != "00" || flags.len() != 2 {
            return None;
        }
        let trace_id = decode_hex::<16>(trace)?;
        let parent_id = decode_hex::<8>(parent)?;
        let flags = u8::from_str_radix(flags, 16).ok()?;
        Some((trace_id, parent_id, flags))
    }

    /// Build context from incoming headers, continuing a valid trace or
    /// minting a new root. The returned span id is always a fresh child.
    pub fn from_headers(traceparent: Option<&str>, tracestate: Option<&str>) -> Self {
        let mut ctx = match traceparent.and_then(Self::parse_traceparent) {
            Some((trace_id, parent_id, trace_flags)) => TraceContext {
                trace_id,
                span_id: random_span_id(),
                parent_span_id: Some(parent_id),
                trace_flags,
                tracestate: sanitize_tracestate(tracestate),
            },
            None => {
                let mut ctx = Self::mint();
                ctx.tracestate = sanitize_tracestate(tracestate);
                ctx
            }
        };
        if ctx.span_id == ctx.parent_span_id.unwrap_or([0; 8]) {
            ctx.span_id = random_span_id();
        }
        ctx
    }

    /// Start a child span in the same trace.
    pub fn child(&self) -> Self {
        TraceContext {
            trace_id: self.trace_id,
            span_id: random_span_id(),
            parent_span_id: Some(self.span_id),
            trace_flags: self.trace_flags,
            tracestate: self.tracestate.clone(),
        }
    }

    pub fn trace_id_hex(&self) -> String {
        encode_hex(&self.trace_id)
    }

    pub fn span_id_hex(&self) -> String {
        encode_hex(&self.span_id)
    }

    pub fn trace_flags(&self) -> u8 {
        self.trace_flags
    }

    pub fn tracestate(&self) -> Option<&str> {
        self.tracestate.as_deref()
    }

    /// Serialize the current span as a W3C `traceparent` header value.
    pub fn to_traceparent(&self) -> String {
        format!(
            "00-{}-{}-{:02x}",
            self.trace_id_hex(),
            self.span_id_hex(),
            self.trace_flags
        )
    }
}

/// Validate an incoming request id: 1..=128 ASCII alphanumerics or `._:-`.
pub fn valid_request_id(value: &str) -> bool {
    (1..=128).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'))
}

/// Return the caller's valid `x-request-id` or mint a UUIDv7.
pub fn request_id_or_mint(header: Option<&str>) -> String {
    match header.filter(|v| valid_request_id(v)) {
        Some(value) => value.to_string(),
        None => Uuid::now_v7().to_string(),
    }
}

// ---------------------------------------------------------------------------
// Redaction (security-model §11): logs, traces, metrics and error bodies never
// contain credentials, URL query tokens or raw PII values.
// ---------------------------------------------------------------------------

const REDACTED: &str = "[redacted]";
const SENSITIVE_KEYS: [&str; 9] = [
    "password",
    "passwd",
    "token",
    "secret",
    "api_key",
    "apikey",
    "authorization",
    "cookie",
    "email",
];

fn is_token_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'~' | b'+' | b'/' | b'=')
}

/// Redact secrets and PII classes from arbitrary log/trace/error text.
pub fn redact_text(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let bytes = input.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        // URLs: strip userinfo, query tokens and fragments.
        if input[i..].starts_with("http://") || input[i..].starts_with("https://") {
            let mut end = i;
            while end < bytes.len()
                && !bytes[end].is_ascii_whitespace()
                && !matches!(bytes[end], b'"' | b'\'' | b'<' | b'>')
            {
                end += 1;
            }
            out.push_str(&redact_url(&input[i..end]));
            i = end;
            continue;
        }
        // API keys: oe_live_* / oe_test_*.
        if input[i..].starts_with("oe_live_") || input[i..].starts_with("oe_test_") {
            let prefix_len = 8;
            out.push_str(&input[i..i + prefix_len]);
            out.push_str(REDACTED);
            i += prefix_len;
            while i < bytes.len() && is_token_char(bytes[i]) && !bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            continue;
        }
        // Bearer/Basic credentials.
        let rest = &input[i..];
        if rest.len() >= 7 && rest[..7].eq_ignore_ascii_case("bearer ") {
            out.push_str(&input[i..i + 7]);
            out.push_str(REDACTED);
            i += 7;
            while i < bytes.len() && is_token_char(bytes[i]) {
                i += 1;
            }
            continue;
        }
        // key=value / key: value for sensitive key names.
        if bytes[i].is_ascii_alphabetic() {
            let start = i;
            while i < bytes.len()
                && (bytes[i].is_ascii_alphanumeric() || matches!(bytes[i], b'_' | b'-'))
            {
                i += 1;
            }
            let key = &input[start..i];
            if i < bytes.len() && (bytes[i] == b'=' || bytes[i] == b':') {
                if SENSITIVE_KEYS
                    .iter()
                    .any(|sensitive| key.eq_ignore_ascii_case(sensitive))
                {
                    out.push_str(key);
                    out.push(bytes[i] as char);
                    i += 1;
                    if i < bytes.len() && bytes[i] == b' ' {
                        out.push(' ');
                        i += 1;
                    }
                    out.push_str(REDACTED);
                    // Authorization values carry an auth scheme (Bearer/Basic)
                    // followed by the credential token.
                    if key.eq_ignore_ascii_case("authorization") {
                        let rest = &input[i..];
                        let scheme_len = if rest.len() >= 7
                            && rest[..7].eq_ignore_ascii_case("bearer ")
                        {
                            7
                        } else if rest.len() >= 6
                            && rest[..6].eq_ignore_ascii_case("basic ")
                        {
                            6
                        } else {
                            0
                        };
                        i += scheme_len;
                        while i < bytes.len() && bytes[i] == b' ' {
                            i += 1;
                        }
                    }
                    while i < bytes.len()
                        && !bytes[i].is_ascii_whitespace()
                        && !matches!(bytes[i], b',' | b';' | b'&' | b'"' | b'\'')
                    {
                        i += 1;
                    }
                    continue;
                }
            }
            out.push_str(key);
            continue;
        }
        // Email-like tokens.
        if bytes[i] == b'@' {
            let token_start = out
                .rfind(|c: char| c.is_whitespace() || matches!(c, '"' | '\'' | ',' | ';' | '<' | '>'))
                .map(|idx| idx + 1)
                .unwrap_or(0);
            let token_is_email = !out[token_start..].is_empty()
                && out[token_start..]
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'+' | b'-'));
            if token_is_email {
                let mut end = i + 1;
                while end < bytes.len()
                    && (bytes[end].is_ascii_alphanumeric() || matches!(bytes[end], b'.' | b'-'))
                {
                    end += 1;
                }
                out.truncate(token_start);
                out.push_str("[redacted-email]");
                i = end;
                continue;
            }
        }
        // Copy one UTF-8 char.
        let ch = input[i..].chars().next().unwrap_or('\u{fffd}');
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// Sanitize a URL for logs/traces: drop userinfo, query string and fragment.
/// The host and route path remain so operators can identify the target.
pub fn redact_url(raw: &str) -> String {
    let without_fragment = raw.split('#').next().unwrap_or("");
    let without_query = without_fragment.split('?').next().unwrap_or("");
    let Some((scheme, rest)) = without_query.split_once("://") else {
        return without_query.to_string();
    };
    let (authority, path) = match rest.split_once('/') {
        Some((authority, path)) => (authority, format!("/{path}")),
        None => (rest, String::new()),
    };
    let host = authority.rsplit_once('@').map(|(_, host)| host).unwrap_or(authority);
    format!("{scheme}://{host}{path}")
}

// ---------------------------------------------------------------------------
// Bounded labels
// ---------------------------------------------------------------------------

/// Map an arbitrary request path to a bounded route class. Never returns raw
/// path segments or IDs.
pub fn route_class(path: &str) -> &'static str {
    match path {
        "/healthz" | "/up" => "health",
        "/readyz" => "readiness",
        "/metrics" => "metrics",
        "/openapi.json" => "openapi",
        "/" => "web",
        _ => {
            if let Some(rest) = path.strip_prefix("/v1/") {
                let segment = rest.split('/').next().unwrap_or("");
                return match segment {
                    "identify" | "track" | "page" | "screen" | "group" | "alias" | "batch" => {
                        "ingest"
                    }
                    "analytics" => "analytics",
                    "segments" => "segments",
                    "journeys" | "journey-runs" => "journeys",
                    "profiles" => "profiles",
                    "privacy" => "privacy",
                    "imports" => "imports",
                    "delivery" | "delivery-logs" | "messages" | "sends" | "destinations" => {
                        "delivery"
                    }
                    "channels" => "channels",
                    "connectors" | "integrations" => "connectors",
                    "workflows" => "workflows",
                    "admin" | "console" | "limits" | "audit" | "audit-log" => "admin",
                    "exports" => "exports",
                    "devices" => "devices",
                    "engagement" | "in-app" => "engagement",
                    _ => "api",
                };
            }
            if path.starts_with("/console") || path.starts_with("/login") {
                return "console";
            }
            if path.starts_with("/dashboard") || path.starts_with("/invite") {
                return "web";
            }
            "other"
        }
    }
}

/// Map a problem code to a bounded label value. Unknown codes collapse to
/// `other` so arbitrary attacker input never becomes a label.
pub fn problem_code_label(code: &str) -> &'static str {
    match code {
        "invalid_payload" => "invalid_payload",
        "missing_identity" => "missing_identity",
        "duplicate_event" => "duplicate_event",
        "profile_not_found" => "profile_not_found",
        "user_erased" => "user_erased",
        "export_not_found" => "export_not_found",
        "export_not_ready" => "export_not_ready",
        "export_failed" => "export_failed",
        "export_expired" => "export_expired",
        "segment_not_found" => "segment_not_found",
        "journey_not_found" => "journey_not_found",
        "journey_not_active" => "journey_not_active",
        "invalid_rule" => "invalid_rule",
        "consent_required" => "consent_required",
        "payload_too_large" => "payload_too_large",
        "rate_limited" => "rate_limited",
        "schema_violation" => "schema_violation",
        "duplicate_file" => "duplicate_file",
        "service_unavailable" => "service_unavailable",
        "not_found" => "not_found",
        "method_not_allowed" => "method_not_allowed",
        "invalid_cursor" => "invalid_cursor",
        "insufficient_scope" => "insufficient_scope",
        "unauthorized" => "unauthorized",
        "missing_credentials" => "missing_credentials",
        "invalid_api_key" => "invalid_api_key",
        "forbidden" => "forbidden",
        "conflict" => "conflict",
        "identity_quarantined" => "identity_quarantined",
        "id_conflict" => "id_conflict",
        "internal_error" => "internal_error",
        "invalid_json" => "invalid_json",
        "unsupported_media_type" => "unsupported_media_type",
        "idempotency_in_progress" => "idempotency_in_progress",
        "idempotency_key_conflict" => "idempotency_key_conflict",
        _ => "other",
    }
}

// ---------------------------------------------------------------------------
// Process RSS
// ---------------------------------------------------------------------------

static RSS_CACHE: LazyLock<Mutex<Option<(Instant, u64)>>> = LazyLock::new(|| Mutex::new(None));
const RSS_CACHE_TTL: Duration = Duration::from_secs(15);

fn read_rss_bytes() -> Option<u64> {
    if let Ok(status) = std::fs::read_to_string("/proc/self/status")
        && let Some(line) = status.lines().find(|line| line.starts_with("VmRSS:"))
    {
        let kb: u64 = line
            .split_whitespace()
            .nth(1)
            .and_then(|v| v.parse().ok())?;
        return Some(kb.saturating_mul(1024));
    }
    #[cfg(unix)]
    {
        let pid = std::process::id().to_string();
        let output = std::process::Command::new("ps")
            .args(["-o", "rss=", "-p", &pid])
            .output()
            .ok()?;
        if !output.status.success() {
            return None;
        }
        let kb: u64 = String::from_utf8_lossy(&output.stdout).trim().parse().ok()?;
        return Some(kb.saturating_mul(1024));
    }
    #[allow(unreachable_code)]
    None
}

/// Resident set size in bytes (cached briefly to keep `/metrics` cheap).
pub fn process_rss_bytes() -> Option<u64> {
    let now = Instant::now();
    {
        let guard = match RSS_CACHE.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        if let Some((at, value)) = *guard
            && now.duration_since(at) < RSS_CACHE_TTL
        {
            return Some(value);
        }
    }
    let value = read_rss_bytes()?;
    let mut guard = match RSS_CACHE.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    };
    *guard = Some((now, value));
    Some(value)
}

/// Bounded label map used by operator JSON outputs.
pub fn bounded_counts(map: &BTreeMap<String, i64>) -> serde_json::Value {
    let mut obj = serde_json::Map::new();
    for (key, value) in map {
        obj.insert(key.clone(), serde_json::json!(*value));
    }
    serde_json::Value::Object(obj)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn traceparent_round_trips_and_child_spans_are_fresh() {
        let incoming = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        let ctx = TraceContext::from_headers(Some(incoming), Some("vendor=value"));
        assert_eq!(
            ctx.trace_id_hex(),
            "4bf92f3577b34da6a3ce929d0e0e4736"
        );
        assert_ne!(ctx.span_id_hex(), "00f067aa0ba902b7");
        assert_eq!(ctx.trace_flags(), 1);
        assert_eq!(ctx.tracestate(), Some("vendor=value"));
        let child = ctx.child();
        assert_eq!(child.trace_id_hex(), ctx.trace_id_hex());
        assert_ne!(child.span_id_hex(), ctx.span_id_hex());
        let header = ctx.to_traceparent();
        let minted = TraceContext::from_headers(Some(&header), None);
        assert_eq!(minted.trace_id_hex(), ctx.trace_id_hex());
        assert!(TraceContext::parse_traceparent("bad-header").is_none());
        assert!(TraceContext::parse_traceparent(
            "00-00000000000000000000000000000000-00f067aa0ba902b7-01"
        )
        .is_none());
    }

    #[test]
    fn redaction_fixture_never_leaks_secrets_or_pii() {
        let fixture = "Authorization: Bearer supersecret token=abc123 \
            key oe_live_7Qm2x8Vb1Nc4Rt6Yz9Ka3Ld5Pw8Ss0Uf2Hj \
            user alice@example.com password=hunter2 \
            url https://user:pass@example.com/hook?token=secret#frag";
        let cleaned = redact_text(fixture);
        for forbidden in [
            "supersecret",
            "abc123",
            "oe_live_7Qm2x8Vb1Nc4Rt6Yz9Ka3Ld5Pw8Ss0Uf2Hj",
            "alice@example.com",
            "hunter2",
        ] {
            assert!(!cleaned.contains(forbidden), "leaked {forbidden}: {cleaned}");
        }
        let url = redact_url("https://user:pass@example.com/hook?token=secret#frag");
        assert_eq!(url, "https://example.com/hook");
        assert!(!url.contains("pass"));
        assert!(!url.contains("secret"));
    }

    #[test]
    fn route_and_problem_labels_are_bounded() {
        assert_eq!(route_class("/v1/identify"), "ingest");
        assert_eq!(route_class("/v1/profiles/user-123?x=1"), "profiles");
        assert_eq!(route_class("/v1/console/users/abc"), "admin");
        assert_eq!(route_class("/console/profiles/u-1"), "console");
        assert_eq!(route_class("/healthz"), "health");
        assert_eq!(route_class("/unknown/123"), "other");
        assert_eq!(problem_code_label("duplicate_event"), "duplicate_event");
        assert_eq!(problem_code_label("attacker-controlled"), "other");
    }

    #[test]
    fn registry_sink_records_counters_and_histograms() {
        use crate::observability::MetricsSink as _;
        REGISTRY_SINK.counter(
            "openengage_ingest_duplicates_total",
            &[("reason", "metrics-sink-test")],
            1,
        );
        REGISTRY_SINK.observe(
            "openengage_analytics_query_duration_seconds",
            &[0.01, 0.1, 1.0],
            &[("kind", "metrics-sink-test")],
            0.05,
        );
        let text = crate::metrics::render_snapshot_for_test();
        assert!(text.contains(
            "openengage_ingest_duplicates_total{reason=\"metrics-sink-test\"} 1"
        ));
        assert!(text.contains(
            "openengage_analytics_query_duration_seconds_count{kind=\"metrics-sink-test\"} 1"
        ));
    }
    fn evaluate_rule(rule: &serde_json::Value, series: &serde_json::Value) -> bool {
        let points: Vec<f64> = series
            .as_array()
            .expect("series is an array")
            .iter()
            .map(|v| v.as_f64().expect("numeric point"))
            .collect();
        let aggregation = rule["aggregation"].as_str().expect("aggregation");
        let value = match aggregation {
            "sum" => points.iter().sum(),
            "min" => points.iter().copied().fold(f64::INFINITY, f64::min),
            "avg" | "ratio" | "max" | "histogram_quantile" | "last" => {
                points.iter().copied().fold(f64::NEG_INFINITY, f64::max)
            }
            other => panic!("unsupported aggregation {other}"),
        };
        let threshold = rule["threshold"].as_f64().expect("threshold");
        match rule["comparator"].as_str().expect("comparator") {
            "==" => value == threshold,
            ">" => value > threshold,
            ">=" => value >= threshold,
            "<" => value < threshold,
            "<=" => value <= threshold,
            other => panic!("unsupported comparator {other}"),
        }
    }

    #[test]
    fn ops_fixtures_cover_dashboards_alerts_and_slos() {
        let dashboards: serde_json::Value =
            serde_json::from_str(include_str!("../../../ops/observability/dashboards.json"))
                .expect("dashboards json");
        let dash_list = dashboards["dashboards"]
            .as_array()
            .expect("dashboards array");
        assert_eq!(dash_list.len(), 7);
        for dashboard in dash_list {
            assert!(dashboard["id"].as_str().is_some_and(|s| !s.is_empty()));
            assert!(dashboard["title"].as_str().is_some_and(|s| !s.is_empty()));
            let templating = dashboard["templating"].as_array().expect("templating");
            assert!(!templating.is_empty());
            let panels = dashboard["panels"].as_array().expect("panels");
            assert!(!panels.is_empty());
            for panel in panels {
                let metrics = panel["metrics"].as_array().expect("panel metrics");
                assert!(!metrics.is_empty());
                for metric in metrics {
                    assert!(
                        metric.as_str().is_some_and(|m| !m.is_empty()),
                        "empty metric in dashboard"
                    );
                }
            }
        }

        let slos: serde_json::Value =
            serde_json::from_str(include_str!("../../../ops/observability/slos.json"))
                .expect("slos json");
        let gates = slos["gates"].as_array().expect("gates array");
        assert_eq!(gates.len(), 11);
        for gate in gates {
            assert!(gate["id"].as_str().is_some_and(|s| !s.is_empty()));
            assert!(gate["name"].as_str().is_some_and(|s| !s.is_empty()));
            assert!(gate["owner"].as_str().is_some_and(|s| !s.is_empty()));
            let metrics = gate["sli_metrics"].as_array().expect("sli metrics");
            assert!(!metrics.is_empty());
            if gate["id"] == "erasure" {
                assert_eq!(gate["objective_status"], "historical");
                assert_eq!(gate["objective"]["key_destroy_seconds"], 60);
                assert_eq!(gate["objective"]["full_saga_seconds"], 86400);
                assert_eq!(gate["objective"]["canary_pass_required"], true);
            } else {
                assert!(gate["objective"].is_null(), "unmeasured gate must stay null");
                assert_eq!(gate["objective_status"], "pending_measurement");
            }
        }

        let alerts: serde_json::Value =
            serde_json::from_str(include_str!("../../../ops/observability/alerts.json"))
                .expect("alerts json");
        let rules = alerts["rules"].as_array().expect("rules array");
        assert_eq!(rules.len(), 28);
        let mut names: BTreeSet<&str> = BTreeSet::new();
        for rule in rules {
            let name = rule["alert"].as_str().expect("alert name");
            names.insert(name);
            for field in [
                "metric",
                "spec_ref",
                "severity",
                "owner",
                "runbook",
                "aggregation",
                "comparator",
                "threshold_label",
            ] {
                assert!(
                    rule[field].as_str().is_some_and(|s| !s.is_empty()),
                    "{name}: missing {field}"
                );
            }
            assert!(rule["selector"].is_object(), "{name}: selector must be object");
            assert!(rule["threshold"].is_number(), "{name}: threshold must be number");
            assert!(
                rule["for_seconds"].is_u64() || rule["for_seconds"].is_i64(),
                "{name}: for_seconds must be integer"
            );
            let synthetic = &rule["synthetic"];
            assert!(
                evaluate_rule(rule, &synthetic["trigger"]),
                "{name}: synthetic trigger must fire"
            );
            assert!(
                !evaluate_rule(rule, &synthetic["resolve"]),
                "{name}: synthetic resolve must clear"
            );
            if rule["aggregation"] == "ratio" {
                assert!(
                    rule["denominator_metric"].as_str().is_some_and(|s| !s.is_empty()),
                    "{name}: ratio needs denominator_metric"
                );
            }
            if rule["aggregation"] == "histogram_quantile" {
                let q = rule["quantile"].as_f64().expect("quantile");
                assert!(q > 0.0 && q <= 1.0, "{name}: quantile in (0,1]");
            }
            if name == "Disk headroom" {
                assert_eq!(rule["warning_threshold"].as_f64(), Some(0.70));
            }
        }
        assert_eq!(names.len(), 16);
        for expected in [
            "DB unavailable",
            "Ingest error/commit latency",
            "Disk headroom",
            "Compaction lag",
            "Retention lag/blocked",
            "Worker stale",
            "Dead/failed jobs",
            "Queue saturation",
            "Pool saturation",
            "Segment/projection/search lag",
            "Delivery issues",
            "Erasure",
            "Audit",
            "Security",
            "Migration (mode 4)",
            "Restore drill",
        ] {
            assert!(names.contains(expected), "missing alert row {expected}");
        }
    }

}
