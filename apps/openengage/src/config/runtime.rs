//! Environment parsing for the application process. Contracts stay pure;
//! tests and CLI entry points can exercise parsing without mutating globals.

use std::fmt;

use open_engage_contracts::Config;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigError {
    MissingDatabaseUrl,
    MissingVariable(&'static str),
    InvalidKeyEncoding(&'static str),
    InvalidKeyLength(&'static str),
    InvalidValue {
        key: &'static str,
        detail: String,
    },
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConfigError::MissingDatabaseUrl => {
                write!(f, "OPENENGAGE_DATABASE_URL or DATABASE_URL is required")
            }
            ConfigError::MissingVariable(name) => write!(f, "{name} is required"),
            ConfigError::InvalidKeyEncoding(name) => {
                write!(f, "{name} is not valid unpadded base64url")
            }
            ConfigError::InvalidKeyLength(name) => {
                write!(f, "{name} must decode to exactly 32 bytes")
            }
            ConfigError::InvalidValue { key, detail } => {
                write!(f, "invalid value for {key}: {detail}")
            }
        }
    }
}

impl std::error::Error for ConfigError {}

fn decode_key(var: &'static str, value: &str) -> Result<Vec<u8>, ConfigError> {
    use base64::Engine;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(value.trim())
        .map_err(|_| ConfigError::InvalidKeyEncoding(var))?;
    if bytes.len() != 32 {
        return Err(ConfigError::InvalidKeyLength(var));
    }
    Ok(bytes)
}

pub fn database_url_from(get: impl Fn(&str) -> Option<String>) -> Result<String, ConfigError> {
    ["OPENENGAGE_DATABASE_URL", "DATABASE_URL"]
        .into_iter()
        .filter_map(&get)
        .find(|value| !value.trim().is_empty())
        .ok_or(ConfigError::MissingDatabaseUrl)
}

pub fn database_url() -> Result<String, ConfigError> {
    database_url_from(|name| std::env::var(name).ok())
}

pub fn config_from(get: impl Fn(&str) -> Option<String>) -> Result<Config, ConfigError> {
    let database_url = database_url_from(&get)?;
    let master_raw = get("OPENENGAGE_MASTER_KEY")
        .ok_or(ConfigError::MissingVariable("OPENENGAGE_MASTER_KEY"))?;
    let hash_raw = get("PII_HASH_KEY").ok_or(ConfigError::MissingVariable("PII_HASH_KEY"))?;
    let master_key = decode_key("OPENENGAGE_MASTER_KEY", &master_raw)?;
    let pii_hash_key = decode_key("PII_HASH_KEY", &hash_raw)?;
    Ok(Config {
        database_url,
        master_key,
        pii_hash_key,
        kdl_dsn: get("OPENENGAGE_KDL_DSN").filter(|s| !s.trim().is_empty()),
        export_dir: get("OPENENGAGE_EXPORT_DIR").unwrap_or_else(|| "./data/exports".to_string()),
        http_addr: get("OPENENGAGE_HTTP_ADDR").unwrap_or_else(|| "127.0.0.1:8080".to_string()),
        metrics_public: get("OPENENGAGE_METRICS_PUBLIC").is_some_and(|v| v == "true"),
        allow_insecure_webhooks: get("OPENENGAGE_ALLOW_INSECURE_WEBHOOKS")
            .is_some_and(|v| v == "true"),
    })
}

pub fn from_env() -> Result<Config, ConfigError> {
    config_from(|name| std::env::var(name).ok())
}

/// Journey worker runtime switch. Defaults to legacy unless explicitly `true`.
pub fn journey_runtime_enabled_from(get: impl Fn(&str) -> Option<String>) -> bool {
    get("OPENENGAGE_JOURNEY_RUNTIME_ENABLED").is_some_and(|value| value.trim() == "true")
}

pub fn journey_runtime_enabled() -> bool {
    journey_runtime_enabled_from(|name| std::env::var(name).ok())
}

/// Unified side-effect ledger runtime switch. Defaults to disabled unless
/// explicitly `true`; legacy delivery remains authoritative until INT-002/003.
pub fn integration_ledger_enabled_from(get: impl Fn(&str) -> Option<String>) -> bool {
    get("OPENENGAGE_INTEGRATION_LEDGER_ENABLED").is_some_and(|value| value.trim() == "true")
}

pub fn integration_ledger_enabled() -> bool {
    integration_ledger_enabled_from(|name| std::env::var(name).ok())
}

/// Segment worker runtime switch. Defaults to legacy unless explicitly `true`.
pub fn segment_runtime_enabled_from(get: impl Fn(&str) -> Option<String>) -> bool {
    get("OPENENGAGE_SEGMENT_RUNTIME_ENABLED").is_some_and(|value| value.trim() == "true")
}

pub fn segment_runtime_enabled() -> bool {
    segment_runtime_enabled_from(|name| std::env::var(name).ok())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JourneyRuntimeMode {
    Legacy,
    Durable,
    Workflow,
}

/// Per-deployment journey runtime cutover. `OPENENGAGE_JOURNEY_WORKFLOW_ENABLED`
/// takes precedence: `true` selects the WF-002 workflow runtime, explicit
/// `false` rolls back to legacy even when the DUR-004 flag is on, and an
/// absent value falls back to `OPENENGAGE_JOURNEY_RUNTIME_ENABLED`.
pub fn journey_runtime_mode_from(get: impl Fn(&str) -> Option<String>) -> JourneyRuntimeMode {
    match get("OPENENGAGE_JOURNEY_WORKFLOW_ENABLED")
        .as_deref()
        .map(str::trim)
    {
        Some("true") => JourneyRuntimeMode::Workflow,
        Some("false") => JourneyRuntimeMode::Legacy,
        _ => {
            if get("OPENENGAGE_JOURNEY_RUNTIME_ENABLED").is_some_and(|value| value.trim() == "true")
            {
                JourneyRuntimeMode::Durable
            } else {
                JourneyRuntimeMode::Legacy
            }
        }
    }
}

pub fn journey_runtime_mode() -> JourneyRuntimeMode {
    journey_runtime_mode_from(|name| std::env::var(name).ok())
}

/// WF-001 workflow runtime switch. Defaults to disabled; only exact `true` enables the loop.
pub fn workflow_runtime_enabled_from(get: impl Fn(&str) -> Option<String>) -> bool {
    get("OPENENGAGE_WORKFLOW_RUNTIME_ENABLED").is_some_and(|value| value.trim() == "true")
}

pub fn workflow_runtime_enabled() -> bool {
    workflow_runtime_enabled_from(|name| std::env::var(name).ok())
}

fn adapter_runtime_enabled_from(name: &str, get: impl Fn(&str) -> Option<String>) -> bool {
    get(name).is_some_and(|value| value.trim() == "true")
}

/// DUR-005 per-subsystem queue adapter switches (default legacy).
pub fn delivery_runtime_enabled_from(get: impl Fn(&str) -> Option<String>) -> bool {
    adapter_runtime_enabled_from("OPENENGAGE_DELIVERY_RUNTIME_ENABLED", get)
}

pub fn delivery_runtime_enabled() -> bool {
    delivery_runtime_enabled_from(|name| std::env::var(name).ok())
}

pub fn connector_runtime_enabled_from(get: impl Fn(&str) -> Option<String>) -> bool {
    adapter_runtime_enabled_from("OPENENGAGE_CONNECTOR_RUNTIME_ENABLED", get)
}

pub fn connector_runtime_enabled() -> bool {
    connector_runtime_enabled_from(|name| std::env::var(name).ok())
}

pub fn import_runtime_enabled_from(get: impl Fn(&str) -> Option<String>) -> bool {
    adapter_runtime_enabled_from("OPENENGAGE_IMPORT_RUNTIME_ENABLED", get)
}

pub fn import_runtime_enabled() -> bool {
    import_runtime_enabled_from(|name| std::env::var(name).ok())
}

pub fn privacy_runtime_enabled_from(get: impl Fn(&str) -> Option<String>) -> bool {
    adapter_runtime_enabled_from("OPENENGAGE_PRIVACY_RUNTIME_ENABLED", get)
}

pub fn privacy_runtime_enabled() -> bool {
    privacy_runtime_enabled_from(|name| std::env::var(name).ok())
}

/// ANA-002 projection maintenance switch (delegates to the engine parser).
pub fn projections_enabled_from(get: impl Fn(&str) -> Option<String>) -> bool {
    open_engage_engine::projection::projections_enabled_from(get)
}

pub fn projections_enabled() -> bool {
    open_engage_engine::projection::projections_enabled()
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use base64::Engine;
    use std::collections::HashMap;

    fn key(byte: u8) -> String {
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode([byte; 32])
    }

    fn lookup(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> + use<> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |name: &str| map.get(name).cloned()
    }

    #[test]
    fn missing_or_empty_database_url_is_rejected() {
        assert_eq!(
            database_url_from(lookup(&[])).unwrap_err(),
            ConfigError::MissingDatabaseUrl
        );
        assert_eq!(
            database_url_from(lookup(&[("DATABASE_URL", "  ")])).unwrap_err(),
            ConfigError::MissingDatabaseUrl
        );
        assert!(database_url_from(lookup(&[("DATABASE_URL", "postgres://x")])).is_ok());
    }

    #[test]
    fn database_url_prefers_openengage_then_database_url() {
        let get = lookup(&[
            ("OPENENGAGE_DATABASE_URL", "postgres://primary/db"),
            ("DATABASE_URL", "postgres://fallback/db"),
        ]);
        assert_eq!(
            database_url_from(get).expect("url"),
            "postgres://primary/db"
        );
        let empty_primary = lookup(&[
            ("OPENENGAGE_DATABASE_URL", " "),
            ("DATABASE_URL", "postgres://fallback/db"),
        ]);
        assert_eq!(
            database_url_from(empty_primary).expect("fallback"),
            "postgres://fallback/db"
        );
    }

    #[test]
    fn config_validates_secrets_without_echoing_values() {
        let missing = lookup(&[("DATABASE_URL", "postgres://x")]);
        let error = config_from(missing).err().expect("missing secret");
        assert_eq!(error, ConfigError::MissingVariable("OPENENGAGE_MASTER_KEY"));
        assert!(!error.to_string().contains("postgres://x"));

        let bad_encoding = lookup(&[
            ("DATABASE_URL", "postgres://x"),
            ("OPENENGAGE_MASTER_KEY", "not-valid-base64!"),
            ("PII_HASH_KEY", &key(2)),
        ]);
        let error = config_from(bad_encoding).err().expect("bad encoding");
        assert_eq!(
            error,
            ConfigError::InvalidKeyEncoding("OPENENGAGE_MASTER_KEY")
        );
        assert!(!error.to_string().contains("not-valid-base64!"));

        let bad_length = lookup(&[
            ("DATABASE_URL", "postgres://x"),
            ("OPENENGAGE_MASTER_KEY", "AAAA"),
            ("PII_HASH_KEY", &key(2)),
        ]);
        assert_eq!(
            config_from(bad_length).err().expect("bad length"),
            ConfigError::InvalidKeyLength("OPENENGAGE_MASTER_KEY")
        );
    }

    #[test]
    fn journey_runtime_flag_defaults_to_legacy_and_parses_true() {
        assert!(!journey_runtime_enabled_from(lookup(&[])));
        assert!(!journey_runtime_enabled_from(lookup(&[(
            "OPENENGAGE_JOURNEY_RUNTIME_ENABLED",
            "false",
        )])));
        assert!(!journey_runtime_enabled_from(lookup(&[(
            "OPENENGAGE_JOURNEY_RUNTIME_ENABLED",
            "1",
        )])));
        assert!(journey_runtime_enabled_from(lookup(&[(
            "OPENENGAGE_JOURNEY_RUNTIME_ENABLED",
            "true",
        )])));
    }

    #[test]
    fn integration_ledger_flag_defaults_to_disabled_and_parses_true() {
        assert!(!integration_ledger_enabled_from(lookup(&[])));
        assert!(!integration_ledger_enabled_from(lookup(&[(
            "OPENENGAGE_INTEGRATION_LEDGER_ENABLED",
            "false",
        )])));
        assert!(!integration_ledger_enabled_from(lookup(&[(
            "OPENENGAGE_INTEGRATION_LEDGER_ENABLED",
            "1",
        )])));
        assert!(integration_ledger_enabled_from(lookup(&[(
            "OPENENGAGE_INTEGRATION_LEDGER_ENABLED",
            " true ",
        )])));
    }

    #[test]
    fn segment_runtime_flag_defaults_to_legacy_and_parses_true() {
        assert!(!segment_runtime_enabled_from(lookup(&[])));
        for value in ["false", "1", "TRUE", "yes", ""] {
            assert!(!segment_runtime_enabled_from(lookup(&[(
                "OPENENGAGE_SEGMENT_RUNTIME_ENABLED",
                value,
            )])));
        }
        assert!(segment_runtime_enabled_from(lookup(&[(
            "OPENENGAGE_SEGMENT_RUNTIME_ENABLED",
            " true ",
        )])));
    }

    #[test]
    fn journey_workflow_flag_takes_precedence_with_explicit_rollback() {
        assert_eq!(journey_runtime_mode_from(lookup(&[])), JourneyRuntimeMode::Legacy);
        assert_eq!(
            journey_runtime_mode_from(lookup(&[(
                "OPENENGAGE_JOURNEY_RUNTIME_ENABLED",
                "true",
            )])),
            JourneyRuntimeMode::Durable
        );
        assert_eq!(
            journey_runtime_mode_from(lookup(&[
                ("OPENENGAGE_JOURNEY_RUNTIME_ENABLED", "true"),
                ("OPENENGAGE_JOURNEY_WORKFLOW_ENABLED", "true"),
            ])),
            JourneyRuntimeMode::Workflow
        );
        assert_eq!(
            journey_runtime_mode_from(lookup(&[
                ("OPENENGAGE_JOURNEY_RUNTIME_ENABLED", "true"),
                ("OPENENGAGE_JOURNEY_WORKFLOW_ENABLED", "false"),
            ])),
            JourneyRuntimeMode::Legacy
        );
        assert_eq!(
            journey_runtime_mode_from(lookup(&[(
                "OPENENGAGE_JOURNEY_WORKFLOW_ENABLED",
                "true",
            )])),
            JourneyRuntimeMode::Workflow
        );
    }

    #[test]
    fn workflow_runtime_flag_defaults_off_and_requires_exact_true() {
        assert!(!workflow_runtime_enabled_from(lookup(&[])));
        for value in ["false", "1", "TRUE", "yes", ""] {
            assert!(!workflow_runtime_enabled_from(lookup(&[(
                "OPENENGAGE_WORKFLOW_RUNTIME_ENABLED",
                value,
            )])));
        }
        assert!(workflow_runtime_enabled_from(lookup(&[(
            "OPENENGAGE_WORKFLOW_RUNTIME_ENABLED",
            " true ",
        )])));
    }

    #[test]
    fn adapter_runtime_flags_default_to_legacy_and_require_exact_true() {
        macro_rules! check_flag {
            ($name:literal, $parse:ident) => {{
                assert!(!$parse(lookup(&[])), "{} default", $name);
                for value in ["false", "1", "TRUE", "yes", ""] {
                    assert!(!$parse(lookup(&[($name, value)])), "{}={:?}", $name, value);
                }
                assert!($parse(lookup(&[($name, " true ")])), "{} trimmed true", $name);
            }};
        }
        check_flag!(
            "OPENENGAGE_DELIVERY_RUNTIME_ENABLED",
            delivery_runtime_enabled_from
        );
        check_flag!(
            "OPENENGAGE_CONNECTOR_RUNTIME_ENABLED",
            connector_runtime_enabled_from
        );
        check_flag!(
            "OPENENGAGE_IMPORT_RUNTIME_ENABLED",
            import_runtime_enabled_from
        );
        check_flag!(
            "OPENENGAGE_PRIVACY_RUNTIME_ENABLED",
            privacy_runtime_enabled_from
        );
    }

    #[test]
    fn projections_flag_defaults_off_and_requires_exact_true() {
        assert!(!projections_enabled_from(lookup(&[])));
        assert!(!projections_enabled_from(lookup(&[(
            "OPENENGAGE_PROJECTIONS_ENABLED",
            "false",
        )])));
        assert!(projections_enabled_from(lookup(&[(
            "OPENENGAGE_PROJECTIONS_ENABLED",
            " true ",
        )])));
    }

    #[test]
    fn config_applies_documented_defaults_and_overrides() {
        let defaults = config_from(lookup(&[
            ("DATABASE_URL", "postgres://x"),
            ("OPENENGAGE_MASTER_KEY", &key(1)),
            ("PII_HASH_KEY", &key(2)),
        ]))
        .expect("config");
        assert_eq!(defaults.http_addr, "127.0.0.1:8080");
        assert_eq!(defaults.export_dir, "./data/exports");
        assert!(!defaults.metrics_public);
        assert!(!defaults.allow_insecure_webhooks);
        assert_eq!(defaults.kdl_dsn, None);

        let overrides = config_from(lookup(&[
            ("OPENENGAGE_DATABASE_URL", "postgres://primary"),
            ("OPENENGAGE_MASTER_KEY", &key(1)),
            ("PII_HASH_KEY", &key(2)),
            ("OPENENGAGE_KDL_DSN", "postgres://kdl"),
            ("OPENENGAGE_EXPORT_DIR", "/tmp/exports"),
            ("OPENENGAGE_HTTP_ADDR", "0.0.0.0:9000"),
            ("OPENENGAGE_METRICS_PUBLIC", "true"),
            ("OPENENGAGE_ALLOW_INSECURE_WEBHOOKS", "true"),
        ]))
        .expect("config");
        assert_eq!(overrides.database_url, "postgres://primary");
        assert_eq!(overrides.kdl_dsn.as_deref(), Some("postgres://kdl"));
        assert_eq!(overrides.export_dir, "/tmp/exports");
        assert_eq!(overrides.http_addr, "0.0.0.0:9000");
        assert!(overrides.metrics_public);
        assert!(overrides.allow_insecure_webhooks);
    }
}
