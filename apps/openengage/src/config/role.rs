//! Role-selectable entry point stub (CORE-004 / RES-001).
//!
//! One binary can be started in a single workload role via `--role <name>` or
//! `OPENENGAGE_ROLE`; CLI wins over the environment and the default remains
//! the original all-in-one process. Full process separation, per-role budgets
//! and role-aware readiness belong to RES-001.

use std::ffi::{OsStr, OsString};
use std::fmt;

const VALID_ROLES: &str = "all-in-one, serve-api, worker, compaction, analytics";

/// Process role selected at startup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    AllInOne,
    ServeApi,
    Worker,
    Compaction,
    Analytics,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoleError {
    Unknown(String),
    MissingValue,
    InvalidUtf8(&'static str),
}

impl fmt::Display for RoleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unknown(value) => {
                write!(f, "unknown role '{value}'; expected one of: {VALID_ROLES}")
            }
            Self::MissingValue => {
                write!(f, "--role requires a value; expected one of: {VALID_ROLES}")
            }
            Self::InvalidUtf8(source) => {
                write!(
                    f,
                    "{source} is not valid UTF-8; expected one of: {VALID_ROLES}"
                )
            }
        }
    }
}

impl std::error::Error for RoleError {}

impl Role {
    pub const DEFAULT: Self = Self::AllInOne;
    pub const ALL: [Self; 5] = [
        Self::AllInOne,
        Self::ServeApi,
        Self::Worker,
        Self::Compaction,
        Self::Analytics,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AllInOne => "all-in-one",
            Self::ServeApi => "serve-api",
            Self::Worker => "worker",
            Self::Compaction => "compaction",
            Self::Analytics => "analytics",
        }
    }

    pub fn parse(value: &str) -> Result<Self, RoleError> {
        let value = value.trim();
        Self::ALL
            .into_iter()
            .find(|role| role.as_str() == value)
            .ok_or_else(|| RoleError::Unknown(value.to_string()))
    }

    pub const fn runs_api(self) -> bool {
        matches!(self, Self::AllInOne | Self::ServeApi)
    }

    pub const fn runs_workers(self) -> bool {
        matches!(self, Self::AllInOne | Self::Worker)
    }

    pub const fn runs_compaction(self) -> bool {
        matches!(self, Self::AllInOne | Self::Compaction)
    }

    /// Reserved analytics workload capability; no analytics tick exists yet
    /// (full analytics process is RES-001/ANA-* work).
    pub const fn runs_analytics(self) -> bool {
        matches!(self, Self::AllInOne | Self::Analytics)
    }

    /// Resolve the role from CLI arguments (without argv[0]) and an optional
    /// environment value. `--role X` / `--role=X` overrides `OPENENGAGE_ROLE`;
    /// unrelated arguments are left for the framework CLI. A malformed CLI
    /// role fails even when a valid environment value is present; a valid CLI
    /// role wins over an invalid environment value.
    pub fn from_env_and_args<I, S>(args: I, env: Option<&str>) -> Result<Self, RoleError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let args = args.into_iter().map(|arg| OsString::from(arg.as_ref()));
        let env = env.map(OsString::from);
        Self::from_os_args(args, env.as_deref())
    }

    /// OsString variant used by the entry point so non-UTF-8 input fails
    /// loudly instead of panicking or silently falling back to the default.
    pub fn from_os_args<I, S>(args: I, env: Option<&OsStr>) -> Result<Self, RoleError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        let mut args = args.into_iter();
        let mut cli_role = None;
        while let Some(arg) = args.next() {
            let arg = arg.as_ref();
            if arg == OsStr::new("--") {
                break;
            }
            if arg == OsStr::new("--role") {
                let value = args.next().ok_or(RoleError::MissingValue)?;
                cli_role = Some(Self::parse_os(value.as_ref())?);
            } else if arg.as_encoded_bytes().starts_with(b"--role=") {
                let text = arg
                    .to_str()
                    .ok_or(RoleError::InvalidUtf8("role argument"))?;
                cli_role = Some(Self::parse(&text["--role=".len()..])?);
            }
        }
        if let Some(role) = cli_role {
            return Ok(role);
        }
        match env {
            Some(value) => {
                let value = value
                    .to_str()
                    .ok_or(RoleError::InvalidUtf8("OPENENGAGE_ROLE"))?
                    .trim();
                if value.is_empty() {
                    Ok(Self::DEFAULT)
                } else {
                    Self::parse(value)
                }
            }
            None => Ok(Self::DEFAULT),
        }
    }

    fn parse_os(value: &OsStr) -> Result<Self, RoleError> {
        let value = value
            .to_str()
            .ok_or(RoleError::InvalidUtf8("role argument"))?;
        Self::parse(value)
    }

    /// Read the process environment plus `.env`, matching the framework's
    /// environment precedence. Non-UTF-8 `OPENENGAGE_ROLE` is rejected.
    pub fn from_process() -> Result<Self, RoleError> {
        let env = match std::env::var_os("OPENENGAGE_ROLE") {
            Some(value) => Some(value),
            None => laravel::config::Env::from_process()
                .get::<String>("OPENENGAGE_ROLE")
                .map(OsString::from),
        };
        Self::from_os_args(std::env::args_os().skip(1), env.as_deref())
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn role_names_round_trip() {
        for role in Role::ALL {
            assert_eq!(Role::parse(role.as_str()).unwrap(), role);
        }
    }
}
