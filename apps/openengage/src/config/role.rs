//! Role-selectable entry point stub (CORE-004 / RES-001).
//!
//! One binary can be started in a single workload role via `--role <name>` or
//! `OPENENGAGE_ROLE`; CLI wins over the environment and the default remains
//! the original all-in-one process. Full process separation, per-role budgets
//! and role-aware readiness belong to RES-001.

use std::ffi::{OsStr, OsString};
use std::fmt;
use std::sync::atomic::{AtomicU8, Ordering};

const VALID_ROLES: &str =
    "all-in-one (all), serve-api (api), worker, compaction, analytics";

const ROLE_ALIASES: [(&str, Role); 2] = [("all", Role::AllInOne), ("api", Role::ServeApi)];

static PROCESS_ROLE: AtomicU8 = AtomicU8::new(0);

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
        if let Some(role) = Self::ALL.into_iter().find(|role| role.as_str() == value) {
            return Ok(role);
        }
        if let Some((_, role)) = ROLE_ALIASES.iter().find(|(alias, _)| *alias == value) {
            return Ok(*role);
        }
        Err(RoleError::Unknown(value.to_string()))
    }

    fn index(self) -> u8 {
        Self::ALL
            .iter()
            .position(|role| *role == self)
            .unwrap_or_default() as u8
    }

    /// Record the role of the process being configured; readiness and
    /// metrics use it to report role health even before services initialize.
    pub fn set_process_role(role: Self) {
        PROCESS_ROLE.store(role.index(), Ordering::Relaxed);
    }

    pub fn process_role() -> Self {
        Self::ALL
            .get(usize::from(PROCESS_ROLE.load(Ordering::Relaxed)))
            .copied()
            .unwrap_or(Self::DEFAULT)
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

    /// Split leading global `--role` options from argv (excluding argv[0]).
    ///
    /// Only options before the first positional argument (or `--`) are process
    /// role flags. Anything after a subcommand is left intact for that command,
    /// so `user create --role owner` and `user set-role --role admin` keep
    /// their existing meaning.
    pub fn split_cli_role(
        args: &[OsString],
    ) -> Result<(Option<Self>, Vec<OsString>, bool), RoleError> {
        let mut kept = Vec::with_capacity(args.len());
        let mut cli_role = None;
        let mut stripped = false;
        let mut index = 0;
        while index < args.len() {
            let arg = &args[index];
            if arg == OsStr::new("--") {
                kept.extend_from_slice(&args[index..]);
                break;
            }
            if arg == OsStr::new("--role") {
                let value = args.get(index + 1).ok_or(RoleError::MissingValue)?;
                cli_role = Some(Self::parse_os(value)?);
                stripped = true;
                index += 2;
                continue;
            }
            if arg.as_encoded_bytes().starts_with(b"--role=") {
                let text = arg
                    .to_str()
                    .ok_or(RoleError::InvalidUtf8("role argument"))?;
                cli_role = Some(Self::parse(&text["--role=".len()..])?);
                stripped = true;
                index += 1;
                continue;
            }
            if !arg.as_encoded_bytes().starts_with(b"-") {
                kept.extend_from_slice(&args[index..]);
                break;
            }
            kept.push(arg.clone());
            index += 1;
        }
        Ok((cli_role, kept, stripped))
    }

    /// Resolve an optional environment value. Missing or blank values return
    /// `None` so a binary-specific default can apply.
    pub fn from_env_opt(env: Option<&OsStr>) -> Result<Option<Self>, RoleError> {
        match env {
            Some(value) => {
                let value = value
                    .to_str()
                    .ok_or(RoleError::InvalidUtf8("OPENENGAGE_ROLE"))?
                    .trim();
                if value.is_empty() {
                    Ok(None)
                } else {
                    Self::parse(value).map(Some)
                }
            }
            None => Ok(None),
        }
    }

    /// Resolve the role from an optional environment value.
    pub fn from_env(env: Option<&OsStr>) -> Result<Self, RoleError> {
        Ok(Self::from_env_opt(env)?.unwrap_or(Self::DEFAULT))
    }

    /// Resolve the role from the process environment plus `.env`, matching the
    /// framework's environment precedence. Non-UTF-8 `OPENENGAGE_ROLE` is rejected.
    pub fn from_process_env_opt() -> Result<Option<Self>, RoleError> {
        let env = match std::env::var_os("OPENENGAGE_ROLE") {
            Some(value) => Some(value),
            None => laravel::config::Env::from_process()
                .get::<String>("OPENENGAGE_ROLE")
                .map(OsString::from),
        };
        Self::from_env_opt(env.as_deref())
    }

    /// Resolve the role from the process environment plus `.env`, defaulting
    /// to the original all-in-one process.
    pub fn from_process_env() -> Result<Self, RoleError> {
        Ok(Self::from_process_env_opt()?.unwrap_or(Self::DEFAULT))
    }

    /// Resolve the role from CLI arguments (without argv[0]) and an optional
    /// environment value. Leading `--role X` / `--role=X` overrides
    /// `OPENENGAGE_ROLE`; unrelated or subcommand arguments are left for the
    /// framework CLI. A malformed CLI role fails even when a valid environment
    /// value is present; a valid CLI role wins over an invalid environment.
    pub fn from_env_and_args<I, S>(args: I, env: Option<&str>) -> Result<Self, RoleError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let args: Vec<OsString> = args
            .into_iter()
            .map(|arg| OsString::from(arg.as_ref()))
            .collect();
        Self::from_os_args(args, env.map(OsString::from).as_deref())
    }

    /// OsString variant used by tests and callers so non-UTF-8 input fails
    /// loudly instead of panicking or silently falling back to the default.
    pub fn from_os_args<I, S>(args: I, env: Option<&OsStr>) -> Result<Self, RoleError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        let args: Vec<OsString> = args
            .into_iter()
            .map(|arg| arg.as_ref().to_os_string())
            .collect();
        let (cli_role, _, _) = Self::split_cli_role(&args)?;
        if let Some(role) = cli_role {
            return Ok(role);
        }
        Self::from_env(env)
    }

    fn parse_os(value: &OsStr) -> Result<Self, RoleError> {
        let value = value
            .to_str()
            .ok_or(RoleError::InvalidUtf8("role argument"))?;
        Self::parse(value)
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
