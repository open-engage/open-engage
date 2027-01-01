//! PROD-001 compatibility adapter layer: per-capability backend mode flags
//! (legacy/new/shadow), endpoint-group coverage registry and problem-details
//! mapping preserving `/v1` wire contracts.

use serde_json::{json, Value};

pub const CAPABILITIES: [Capability; 11] = [
    Capability::Ingest,
    Capability::Profiles,
    Capability::Segments,
    Capability::Journeys,
    Capability::Delivery,
    Capability::Connectors,
    Capability::Privacy,
    Capability::Imports,
    Capability::Analytics,
    Capability::Search,
    Capability::Workflows,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Capability {
    Ingest,
    Profiles,
    Segments,
    Journeys,
    Delivery,
    Connectors,
    Privacy,
    Imports,
    Analytics,
    Search,
    Workflows,
}

impl Capability {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ingest => "ingest",
            Self::Profiles => "profiles",
            Self::Segments => "segments",
            Self::Journeys => "journeys",
            Self::Delivery => "delivery",
            Self::Connectors => "connectors",
            Self::Privacy => "privacy",
            Self::Imports => "imports",
            Self::Analytics => "analytics",
            Self::Search => "search",
            Self::Workflows => "workflows",
        }
    }

    pub fn env_key(self) -> String {
        format!("OPENENGAGE_COMPAT_{}", self.as_str().to_ascii_uppercase())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackendMode {
    Legacy,
    New,
    Shadow,
}

impl BackendMode {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "legacy" | "off" => Some(Self::Legacy),
            "new" | "on" => Some(Self::New),
            "shadow" => Some(Self::Shadow),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Legacy => "legacy",
            Self::New => "new",
            Self::Shadow => "shadow",
        }
    }
}

/// Central per-capability flag set. Every capability defaults to Legacy until
/// explicit cutover; unknown flag strings fail loudly (startup validation).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapabilityFlags {
    modes: Vec<(Capability, BackendMode)>,
}

impl CapabilityFlags {
    pub fn all_legacy() -> Self {
        Self {
            modes: CAPABILITIES
                .iter()
                .map(|capability| (*capability, BackendMode::Legacy))
                .collect(),
        }
    }

    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let mut flags = Self::all_legacy();
        for capability in CAPABILITIES {
            let key = capability.env_key();
            let Some(raw) = get(&key) else {
                continue;
            };
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                continue;
            }
            let Some(mode) = BackendMode::parse(trimmed) else {
                return Err(format!(
                    "invalid compat flag {key}={raw:?}: expected legacy|new|shadow"
                ));
            };
            flags.set(capability, mode);
        }
        Ok(flags)
    }

    pub fn from_env() -> Result<Self, String> {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    pub fn set(&mut self, capability: Capability, mode: BackendMode) {
        for entry in &mut self.modes {
            if entry.0 == capability {
                entry.1 = mode;
                return;
            }
        }
    }

    pub fn mode_for(&self, capability: Capability) -> BackendMode {
        self.modes
            .iter()
            .find(|(cap, _)| *cap == capability)
            .map(|(_, mode)| *mode)
            .unwrap_or(BackendMode::Legacy)
    }
}

/// Endpoint group coverage table: every `/v1` group registered in
/// `routes/api.rs` maps to a capability (checked by the coverage test).
pub const ENDPOINT_GROUPS: &[(&str, &str, Capability)] = &[
    ("ingest", "/v1/ingest", Capability::Ingest),
    ("profiles", "/v1/profiles", Capability::Profiles),
    ("segments", "/v1/segments", Capability::Segments),
    ("journeys", "/v1/journeys", Capability::Journeys),
    ("delivery", "/v1/sends", Capability::Delivery),
    ("connectors", "/v1/connectors", Capability::Connectors),
    ("integrations", "/v1/integrations", Capability::Connectors),
    ("privacy", "/v1/privacy", Capability::Privacy),
    ("imports", "/v1/imports", Capability::Imports),
    ("analytics", "/v1/analytics", Capability::Analytics),
    ("search", "/v1/search", Capability::Search),
    ("workflows", "/v1/workflows", Capability::Workflows),
    ("channels", "/v1/channels", Capability::Connectors),
    ("admin", "/v1/admin", Capability::Profiles),
];

/// Resolve the capability owning an API path (prefix match; `/v1/sends`
/// covers direct send routes; unknown paths return None -> default legacy).
pub fn capability_for_path(path: &str) -> Option<Capability> {
    let normalized = path.split('?').next().unwrap_or(path);
    ENDPOINT_GROUPS
        .iter()
        .filter(|(_, prefix, _)| normalized == *prefix || normalized.starts_with(&format!("{prefix}/")))
        .max_by_key(|(_, prefix, _)| prefix.len())
        .map(|(_, _, capability)| *capability)
}

#[derive(Debug, Clone)]
pub struct AdapterRequest {
    pub method: String,
    pub path: String,
    pub body: Value,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AdapterResponse {
    pub status: u16,
    pub body: Value,
}

#[derive(Debug, Clone, Default)]
pub struct RequestContext {
    pub correlation_id: Option<String>,
}

/// Adapter interface per endpoint group (implementations delegate to new
/// backend services while preserving wire envelopes/status codes).
pub trait ApiAdapter {
    fn capability(&self) -> Capability;
    fn handle<'a>(
        &'a self,
        req: AdapterRequest,
        ctx: &'a RequestContext,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<AdapterResponse, AdapterProblem>> + Send + 'a>,
    >;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdapterProblem {
    pub status: u16,
    pub code: String,
    pub title: String,
    pub detail: String,
}

impl AdapterProblem {
    /// Map explicitly to problem-details; internal detail strings are redacted
    /// and never include payload/PII (INV-R4, INV-I3).
    pub fn to_problem_details(&self) -> Value {
        json!({
            "type": "about:blank",
            "title": self.title,
            "status": self.status,
            "detail": self.detail,
            "code": self.code,
        })
    }

    pub fn unavailable(capability: Capability) -> Self {
        Self {
            status: 503,
            code: "service_unavailable".to_string(),
            title: "Service Unavailable".to_string(),
            detail: format!("{} backend unavailable", capability.as_str()),
        }
    }
}

/// Shadow comparison helper: returns true when responses match on status and
/// canonical JSON body. Shadow mode never mutates user-visible responses and
/// logs only bounded, redacted metadata (no bodies/PII).
pub fn shadow_equal(legacy: &AdapterResponse, new: &AdapterResponse) -> bool {
    legacy.status == new.status && legacy.body == new.body
}

pub fn log_shadow_divergence(capability: Capability, path: &str, legacy: &AdapterResponse, new: &AdapterResponse) {
    if !shadow_equal(legacy, new) {
        tracing::warn!(
            capability = capability.as_str(),
            path,
            legacy_status = legacy.status,
            new_status = new.status,
            "compatibility shadow divergence"
        );
    }
}

/// Validate startup configuration: unknown per-capability flag values fail
/// loudly rather than silently defaulting.
pub fn validate_startup_flags() -> Result<CapabilityFlags, String> {
    CapabilityFlags::from_env()
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use std::collections::{HashMap, HashSet};

    fn lookup(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |key: &str| map.get(key).cloned()
    }

    #[test]
    fn flags_default_legacy_and_allow_independent_cutover_and_rollback() {
        let flags = CapabilityFlags::from_lookup(lookup(&[])).unwrap();
        for capability in CAPABILITIES {
            assert_eq!(flags.mode_for(capability), BackendMode::Legacy);
        }
        let flags = CapabilityFlags::from_lookup(lookup(&[
            ("OPENENGAGE_COMPAT_SEGMENTS", "new"),
            ("OPENENGAGE_COMPAT_ANALYTICS", "shadow"),
            ("OPENENGAGE_COMPAT_SEARCH", "legacy"),
        ]))
        .unwrap();
        assert_eq!(flags.mode_for(Capability::Segments), BackendMode::New);
        assert_eq!(flags.mode_for(Capability::Analytics), BackendMode::Shadow);
        assert_eq!(flags.mode_for(Capability::Search), BackendMode::Legacy);
        assert_eq!(flags.mode_for(Capability::Delivery), BackendMode::Legacy);
    }

    #[test]
    fn unknown_flag_value_fails_loudly() {
        let err = CapabilityFlags::from_lookup(lookup(&[("OPENENGAGE_COMPAT_INGEST", "maybe")]))
            .unwrap_err();
        assert!(err.contains("OPENENGAGE_COMPAT_INGEST"));
    }

    #[test]
    fn every_capability_and_endpoint_group_is_covered() {
        let groups = std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../crates/contracts/fixtures/compat_groups.json"
        ))
        .unwrap();
        let fixture: Value = serde_json::from_str(&groups).unwrap();
        let listed: HashSet<String> = fixture["groups"]
            .as_array()
            .unwrap()
            .iter()
            .map(|g| g["capability"].as_str().unwrap().to_string())
            .collect();
        for capability in CAPABILITIES {
            assert!(
                listed.contains(capability.as_str()),
                "capability {} missing from compat fixture",
                capability.as_str()
            );
        }
        for (name, prefix, capability) in ENDPOINT_GROUPS {
            let path = format!("{prefix}/sample");
            assert_eq!(
                capability_for_path(&path),
                Some(*capability),
                "group {name} path {path} mapping mismatch"
            );
        }
        assert_eq!(capability_for_path("/v1/unknown/thing"), None);
        assert_eq!(capability_for_path("/v1/search/events"), Some(Capability::Search));
    }

    #[test]
    fn problem_details_and_shadow_compare_preserve_contract() {
        let problem = AdapterProblem::unavailable(Capability::Analytics);
        let value = problem.to_problem_details();
        assert_eq!(value["status"], 503);
        assert_eq!(value["code"], "service_unavailable");
        assert_eq!(value["title"], "Service Unavailable");
        let legacy = AdapterResponse {
            status: 200,
            body: json!({"data": {"profiles": []}}),
        };
        let same = legacy.clone();
        let changed = AdapterResponse {
            status: 200,
            body: json!({"data": {}}),
        };
        assert!(shadow_equal(&legacy, &same));
        assert!(!shadow_equal(&legacy, &changed));
        log_shadow_divergence(Capability::Profiles, "/v1/profiles", &legacy, &changed);
    }
}
