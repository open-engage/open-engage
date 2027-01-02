//! Console commands for single-org operator management and verification
//! (04 §2.1–2.3, §11): `user create|set-role|disable`, `api-key
//! create|rotate|revoke|list`, `audit verify`.
//!
//! The owner dashboard shares the same account services. The CLI also
//! supports first-owner bootstrap and prints newly issued keys once.

use laravel::console::{Console, clap};
use open_engage_engine::EngineError;
use open_engage_engine::accounts;
use uuid::Uuid;

use crate::services::database_pool;

const EXIT_OK: u8 = 0;
const EXIT_FAIL: u8 = 1;

fn fail(console: &mut Console, message: impl Into<String>) -> laravel::Result<u8> {
    console.error(message.into());
    Ok(EXIT_FAIL)
}

fn friendly(e: &EngineError) -> String {
    match e {
        EngineError::Conflict(m) if m == "last_owner" => {
            "refusing: the last owner cannot be demoted or disabled".to_string()
        }
        EngineError::Conflict(m) => format!("conflict: {m}"),
        EngineError::NotFound(m) => format!("not found: {m}"),
        EngineError::InvalidInput(m) => m.clone(),
        EngineError::Storage(_) | EngineError::Runtime(_) | EngineError::Database(_) => {
            "database error".to_string()
        }
        EngineError::Io(_)
        | EngineError::Internal(_)
        | EngineError::Compaction(_)
        | EngineError::Backfill(_)
        | EngineError::Lifecycle(_)
        | EngineError::Projection(_)
        | EngineError::Retention(_) => "internal error".to_string(),
    }
}

fn parse_uuid(raw: &str, what: &str) -> Result<Uuid, String> {
    raw.trim()
        .parse::<Uuid>()
        .map_err(|_| format!("{what} must be a uuid"))
}

fn parse_days(raw: &str) -> Result<i64, String> {
    let digits = raw
        .trim()
        .strip_suffix('d')
        .or_else(|| raw.trim().strip_suffix('D'))
        .unwrap_or(raw.trim());
    digits
        .parse::<i64>()
        .map_err(|_| format!("invalid --expires-in '{raw}' (expected days, e.g. 90d)"))
}

fn parse_hours(raw: &str) -> Result<i64, String> {
    let digits = raw
        .trim()
        .strip_suffix('h')
        .or_else(|| raw.trim().strip_suffix('H'))
        .unwrap_or(raw.trim());
    digits
        .parse::<i64>()
        .map_err(|_| format!("invalid --grace '{raw}' (expected hours, e.g. 24h)"))
}

async fn read_password_stdin() -> Result<String, String> {
    use std::io::Read;
    let mut buf = String::new();
    std::io::stdin()
        .read_to_string(&mut buf)
        .map_err(|e| format!("failed to read password from stdin: {e}"))?;
    let password = buf.trim_end_matches(['\r', '\n']).to_string();
    if password.is_empty() {
        return Err("stdin contained no password".to_string());
    }
    Ok(password)
}

// ---------------------------------------------------------------------------
// user create | set-role | disable
// ---------------------------------------------------------------------------

#[derive(clap::Parser)]
#[command(name = "user", about = "Single-org console users and roles")]
pub struct UserCli {
    #[command(subcommand)]
    command: UserCommand,
}

#[derive(clap::Subcommand)]
enum UserCommand {
    /// Create a console user (password read from stdin).
    Create {
        /// Login email (stored lowercase).
        #[arg(long)]
        email: String,
        /// owner | admin | member
        #[arg(long)]
        role: String,
        /// Display name.
        #[arg(long)]
        display_name: Option<String>,
        /// Read the password from stdin.
        #[arg(long)]
        password_stdin: bool,
    },
    /// Change a user's role.
    SetRole {
        #[arg(long)]
        user_id: String,
        #[arg(long)]
        role: String,
    },
    /// Disable a console user.
    Disable {
        #[arg(long)]
        user_id: String,
    },
}

#[laravel::console::command]
impl UserCli {
    async fn handle(self, console: &mut Console) -> laravel::Result<u8> {
        let pool = match database_pool().await {
            Ok(p) => p,
            Err(e) => return fail(console, e.to_string()),
        };
        match self.command {
            UserCommand::Create {
                email,
                role,
                display_name,
                password_stdin,
            } => {
                if !password_stdin {
                    return fail(console, "pass --password-stdin with the password on stdin");
                }
                let password = match read_password_stdin().await {
                    Ok(p) => p,
                    Err(e) => return fail(console, e),
                };
                match accounts::create_user(
                    &pool,
                    &email,
                    display_name.as_deref(),
                    &password,
                    &role,
                )
                .await
                {
                    Ok(id) => {
                        console.success(format!("created user {id} ({role})"));
                        Ok(EXIT_OK)
                    }
                    Err(e) => fail(console, friendly(&e)),
                }
            }
            UserCommand::SetRole { user_id, role } => {
                let id = match parse_uuid(&user_id, "--user-id") {
                    Ok(id) => id,
                    Err(e) => return fail(console, e),
                };
                match accounts::set_role(&pool, id, &role).await {
                    Ok(()) => {
                        console.success(format!("role of {id} set to {role}"));
                        Ok(EXIT_OK)
                    }
                    Err(e) => fail(console, friendly(&e)),
                }
            }
            UserCommand::Disable { user_id } => {
                let id = match parse_uuid(&user_id, "--user-id") {
                    Ok(id) => id,
                    Err(e) => return fail(console, e),
                };
                match accounts::disable_user(&pool, id).await {
                    Ok(()) => {
                        console.success(format!("disabled user {id}"));
                        Ok(EXIT_OK)
                    }
                    Err(e) => fail(console, friendly(&e)),
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// api-key create | rotate | revoke | list
// ---------------------------------------------------------------------------

#[derive(clap::Parser)]
#[command(name = "api-key", about = "API key lifecycle (owner CLI)")]
pub struct ApiKeyCli {
    #[command(subcommand)]
    command: ApiKeyCommand,
}

#[derive(clap::Subcommand)]
enum ApiKeyCommand {
    /// Create a key; the full key is printed once to stdout.
    Create {
        #[arg(long)]
        name: String,
        /// Scopes (repeatable or comma-separated): ingest:write, admin,
        /// import:manage, privacy:erase, read.
        #[arg(long, required = true, value_delimiter = ',', num_args = 1..)]
        scopes: Vec<String>,
        /// Lifetime in days (e.g. 90d or 90); default 90, max 365.
        #[arg(long)]
        expires_in: Option<String>,
        /// Creator user id or email (default: first active owner).
        #[arg(long)]
        user: Option<String>,
    },
    /// Rotate a key: new secret, old key expires after the grace window.
    Rotate {
        #[arg(long)]
        api_key_id: String,
        /// Grace window in hours (e.g. 24h); default 24, max 168.
        #[arg(long)]
        grace: Option<String>,
    },
    /// Revoke a key immediately.
    Revoke {
        #[arg(long)]
        api_key_id: String,
    },
    /// List keys (prefix/scopes/status only; no secrets exist at rest).
    List,
}

async fn resolve_creator(pool: &sqlx::PgPool, arg: Option<&str>) -> Result<Uuid, String> {
    match arg {
        Some(raw) => {
            let raw = raw.trim();
            if let Ok(id) = raw.parse::<Uuid>() {
                return Ok(id);
            }
            let email = raw.to_lowercase();
            match open_engage_storage::security::find_user_by_email(pool, &email).await {
                Ok(Some((id, ..))) => Ok(id),
                Ok(None) => Err(format!("no user with email '{email}'")),
                Err(_) => Err("database error while resolving --user".to_string()),
            }
        }
        None => open_engage_storage::accounts::first_owner(pool)
            .await
            .map_err(|_| "database error while resolving the default owner".to_string())?
            .ok_or_else(|| "no active owner exists; pass --user".to_string()),
    }
}

#[laravel::console::command]
impl ApiKeyCli {
    async fn handle(self, console: &mut Console) -> laravel::Result<u8> {
        let pool = match database_pool().await {
            Ok(p) => p,
            Err(e) => return fail(console, e.to_string()),
        };
        match self.command {
            ApiKeyCommand::Create {
                name,
                scopes,
                expires_in,
                user,
            } => {
                let ttl = match expires_in {
                    Some(raw) => match parse_days(&raw) {
                        Ok(d) => Some(d),
                        Err(e) => return fail(console, e),
                    },
                    None => None,
                };
                let creator = match resolve_creator(&pool, user.as_deref()).await {
                    Ok(id) => id,
                    Err(e) => return fail(console, e),
                };
                match accounts::create_api_key(&pool, &name, &scopes, creator, ttl).await {
                    Ok(created) => {
                        console.line(format!("api_key_id: {}", created.api_key_id));
                        console.line(format!("key_prefix: {}", created.key_prefix));
                        console.line(format!("expires_at: {}", created.expires_at.to_rfc3339()));
                        console.line(format!("api_key: {}", created.raw_key));
                        Ok(EXIT_OK)
                    }
                    Err(e) => fail(console, friendly(&e)),
                }
            }
            ApiKeyCommand::Rotate { api_key_id, grace } => {
                let id = match parse_uuid(&api_key_id, "--api-key-id") {
                    Ok(id) => id,
                    Err(e) => return fail(console, e),
                };
                let grace_hours = match grace {
                    Some(raw) => match parse_hours(&raw) {
                        Ok(h) => Some(h),
                        Err(e) => return fail(console, e),
                    },
                    None => None,
                };
                match accounts::rotate_api_key(&pool, id, grace_hours).await {
                    Ok(created) => {
                        console.line(format!("api_key_id: {}", created.api_key_id));
                        console.line(format!("key_prefix: {}", created.key_prefix));
                        console.line(format!("expires_at: {}", created.expires_at.to_rfc3339()));
                        console.line(format!("api_key: {}", created.raw_key));
                        Ok(EXIT_OK)
                    }
                    Err(e) => fail(console, friendly(&e)),
                }
            }
            ApiKeyCommand::Revoke { api_key_id } => {
                let id = match parse_uuid(&api_key_id, "--api-key-id") {
                    Ok(id) => id,
                    Err(e) => return fail(console, e),
                };
                match accounts::revoke_api_key(&pool, id).await {
                    Ok(true) => {
                        console.success(format!("revoked api key {id}"));
                        Ok(EXIT_OK)
                    }
                    Ok(false) => {
                        console.line(format!("api key {id} was already revoked"));
                        Ok(EXIT_OK)
                    }
                    Err(e) => fail(console, friendly(&e)),
                }
            }
            ApiKeyCommand::List => match accounts::list_api_keys(&pool).await {
                Ok(keys) => {
                    for k in keys {
                        console.line(format!(
                            "{}\t{}\t{}\t{}\t{}\t{}",
                            k.api_key_id,
                            k.key_prefix,
                            k.status,
                            k.scopes.join(","),
                            k.created_at.to_rfc3339(),
                            k.expires_at
                                .map(|e| e.to_rfc3339())
                                .unwrap_or_else(|| "-".to_string()),
                        ));
                    }
                    Ok(EXIT_OK)
                }
                Err(e) => fail(console, friendly(&e)),
            },
        }
    }
}

// ---------------------------------------------------------------------------
// audit verify
// ---------------------------------------------------------------------------

#[derive(clap::Parser)]
#[command(name = "audit", about = "Audit log hash-chain verification")]
pub struct AuditCli {
    #[command(subcommand)]
    command: AuditCommand,
}

#[derive(clap::Subcommand)]
enum AuditCommand {
    /// Recompute the audit hash chain; exit 1 on any mismatch.
    Verify,
}

#[laravel::console::command]
impl AuditCli {
    async fn handle(self, console: &mut Console) -> laravel::Result<u8> {
        let pool = match database_pool().await {
            Ok(p) => p,
            Err(e) => return fail(console, e.to_string()),
        };
        match self.command {
            AuditCommand::Verify => match open_engage_engine::security::verify_audit(&pool).await {
                Ok(report) if report.ok => {
                    console.line(format!("{{\"ok\":true,\"checked\":{}}}", report.checked));
                    Ok(EXIT_OK)
                }
                Ok(report) => {
                    crate::metrics::record_audit_verification_failure();
                    let (seq, entry_id, reason) = report.first_invalid.clone().unwrap_or((
                        0,
                        Uuid::nil(),
                        "unknown".to_string(),
                    ));
                    console.line(format!(
                            "{{\"ok\":false,\"checked\":{},\"first_invalid\":{{\"seq\":{},\"entry_id\":\"{}\",\"reason\":\"{}\"}}}}",
                            report.checked, seq, entry_id, reason
                        ));
                    Ok(EXIT_FAIL)
                }
                Err(e) => fail(console, format!("audit verification failed: {e}")),
            },
        }
    }
}

// ---------------------------------------------------------------------------
// migrate | migrate:status | migrate:fresh | make:migration
// ---------------------------------------------------------------------------

fn migration_status_exit_code(state: &open_engage_migrators::MigrationState) -> u8 {
    use open_engage_migrators::MigrationState;
    match state {
        MigrationState::Ready { .. } | MigrationState::Behind { .. } => EXIT_OK,
        MigrationState::ChecksumMismatch { .. }
        | MigrationState::Newer { .. }
        | MigrationState::HistoryMismatch { .. } => EXIT_FAIL,
    }
}

#[derive(clap::Parser)]
#[command(name = "migrate", about = "Apply ordered SQL migrations")]
pub struct MigrateCli {
    /// Run without asking for confirmation in production.
    #[arg(long)]
    force: bool,
    /// Exit non-zero unless the schema matches this binary.
    #[arg(long, conflicts_with = "plan")]
    check: bool,
    /// Print migration state and pending versions without changing anything.
    #[arg(long, conflicts_with = "check")]
    plan: bool,
}

#[laravel::console::command]
impl MigrateCli {
    async fn handle(self, console: &mut Console) -> laravel::Result<u8> {
        let pool = match database_pool().await {
            Ok(pool) => pool,
            Err(error) => return fail(console, error.to_string()),
        };
        let status = open_engage_migrators::MigrationRunner::status(&pool).await;
        if self.plan {
            return match status {
                Ok(status) => {
                    console.line(format!("state: {}", status.state));
                    console.line(format!(
                        "current_version: {} head_version: {} pending: {:?}",
                        status.current_version, status.head_version, status.pending
                    ));
                    Ok(migration_status_exit_code(&status.state))
                }
                Err(error) => fail(console, format!("migration status failed: {error}")),
            };
        }
        if self.check {
            return match status {
                Ok(status)
                    if matches!(
                        status.state,
                        open_engage_migrators::MigrationState::Ready { .. }
                    ) =>
                {
                    console.line(format!("ready: {}", status.state));
                    Ok(EXIT_OK)
                }
                Ok(status) => fail(console, format!("not ready: {}", status.state)),
                Err(error) => fail(console, format!("migration status failed: {error}")),
            };
        }
        if !console.confirm_to_proceed(self.force).await? {
            return Ok(EXIT_FAIL);
        }
        match open_engage_migrators::MigrationRunner::migrate(&pool).await {
            Ok(status) => {
                console.line(format!(
                    "migrations applied: current_version={} head_version={} applied_now={:?}",
                    status.current_version, status.head_version, status.applied_now
                ));
                Ok(EXIT_OK)
            }
            Err(error) => fail(console, format!("migration failed: {error}")),
        }
    }
}

#[derive(clap::Parser)]
#[command(name = "migrate:status", about = "Show migration ledger status")]
pub struct MigrateStatusCli;

#[laravel::console::command]
impl MigrateStatusCli {
    async fn handle(self, console: &mut Console) -> laravel::Result<u8> {
        let pool = match database_pool().await {
            Ok(pool) => pool,
            Err(error) => return fail(console, error.to_string()),
        };
        match open_engage_migrators::MigrationRunner::status(&pool).await {
            Ok(status) => {
                console.line(format!("state: {}", status.state));
                console.line(format!("current_version: {}", status.current_version));
                console.line(format!("head_version: {}", status.head_version));
                console.line(format!("applied: {:?}", status.applied));
                console.line(format!("pending: {:?}", status.pending));
                Ok(migration_status_exit_code(&status.state))
            }
            Err(error) => fail(console, format!("migration status failed: {error}")),
        }
    }
}

#[derive(clap::Parser)]
#[command(
    name = "migrate:fresh",
    about = "Disabled; migrations are forward-only"
)]
pub struct FreshCli;

#[laravel::console::command]
impl FreshCli {
    async fn handle(self, console: &mut Console) -> laravel::Result<u8> {
        fail(
            console,
            "migrate:fresh is disabled; migrations are forward-only",
        )
    }
}

#[derive(clap::Parser)]
#[command(
    name = "make:migration",
    about = "Disabled; add immutable SQL under crates/migrators/migrations"
)]
pub struct MakeMigrationCli {
    #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
    args: Vec<String>,
}

#[laravel::console::command]
impl MakeMigrationCli {
    async fn handle(self, console: &mut Console) -> laravel::Result<u8> {
        let _ = self.args;
        fail(
            console,
            "make:migration is disabled; add immutable SQL under crates/migrators/migrations",
        )
    }
}

#[derive(clap::Parser)]
#[command(
    name = "schema:dump",
    about = "Disabled; the schema is defined by immutable migration files"
)]
pub struct SchemaDumpCli {
    #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
    args: Vec<String>,
}

#[laravel::console::command]
impl SchemaDumpCli {
    async fn handle(self, console: &mut Console) -> laravel::Result<u8> {
        let _ = self.args;
        fail(
            console,
            "schema:dump is disabled; the schema is defined by immutable SQL files under crates/migrators/migrations",
        )
    }
}

// ---------------------------------------------------------------------------
// compaction pause | resume | status
// ---------------------------------------------------------------------------

#[derive(clap::Parser)]
#[command(
    name = "compaction",
    about = "Compaction scheduler pause/resume and status (persisted, audited)"
)]
pub struct CompactionCli {
    #[command(subcommand)]
    command: CompactionCommand,
}

#[derive(clap::Subcommand)]
enum CompactionCommand {
    /// Pause compaction scheduling.
    Pause {
        /// operator | headroom | probe_failure | backpressure
        #[arg(long, default_value = "operator")]
        reason: String,
    },
    /// Resume compaction scheduling (audited operator action).
    Resume,
    /// Print scheduler status as JSON.
    Status,
}

#[laravel::console::command]
impl CompactionCli {
    async fn handle(self, console: &mut Console) -> laravel::Result<u8> {
        let pool = match database_pool().await {
            Ok(pool) => pool,
            Err(error) => return fail(console, error.to_string()),
        };
        let config = match open_engage_engine::maintenance::compaction_config() {
            Ok(config) => config,
            Err(error) => return fail(console, error.to_string()),
        };
        let scheduler =
            match open_engage_storage::lifecycle::PgCompactionScheduler::new(pool, config) {
                Ok(scheduler) => scheduler,
                Err(error) => return fail(console, error.to_string()),
            };
        let actor = match open_engage_storage::lifecycle::ActorId::new("user:cli") {
            Ok(actor) => actor,
            Err(error) => return fail(console, error.to_string()),
        };
        match self.command {
            CompactionCommand::Pause { reason } => {
                let Some(reason) = open_engage_storage::lifecycle::PauseReason::parse(&reason)
                else {
                    return fail(
                        console,
                        format!(
                            "invalid reason '{reason}' (expected operator, headroom, probe_failure or backpressure)"
                        ),
                    );
                };
                match scheduler.pause_with_actor(reason, Some(actor)).await {
                    Ok(()) => {
                        console.success(format!("compaction scheduler paused ({reason})"));
                        Ok(EXIT_OK)
                    }
                    Err(error) => fail(console, format!("compaction pause failed: {error}")),
                }
            }
            CompactionCommand::Resume => match scheduler.resume_with_actor(Some(actor)).await {
                Ok(()) => {
                    console.success("compaction scheduler resumed");
                    Ok(EXIT_OK)
                }
                Err(error) => fail(console, format!("compaction resume failed: {error}")),
            },
            CompactionCommand::Status => {
                match scheduler.status().await {
                    Ok(status) => {
                        console.line(serde_json::to_string_pretty(&status).unwrap_or_else(|_| {
                            "{\"error\":\"status serialization failed\"}".into()
                        }));
                        Ok(EXIT_OK)
                    }
                    Err(error) => fail(console, format!("compaction status failed: {error}")),
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// status | doctor (OBS-001 operator surface)
// ---------------------------------------------------------------------------

fn print_json(console: &mut Console, value: &serde_json::Value) {
    let text = serde_json::to_string(value).unwrap_or_else(|_| "{}".to_string());
    console.line(text);
}

fn disk_ratio(free: u64, usable: u64) -> f64 {
    if usable == 0 {
        0.0
    } else {
        (1.0 - free as f64 / usable as f64).clamp(0.0, 1.0)
    }
}

fn readiness_snapshot(
    role: crate::config::role::Role,
    postgres: bool,
    status: Option<&open_engage_migrators::MigrationStatus>,
) -> serde_json::Value {
    let (migrations, detail) = match status {
        Some(status) => {
            let ready = matches!(
                status.state,
                open_engage_migrators::MigrationState::Ready { .. }
            );
            (
                ready,
                if ready {
                    None
                } else {
                    Some(status.state.to_string())
                },
            )
        }
        None => (false, None),
    };
    let mut health = crate::health::RoleHealth::new(
        role,
        postgres,
        migrations,
        detail,
        role.runs_workers() && crate::app::workers_ready(),
        role.runs_compaction() && crate::app::compaction_ready(),
    )
    .with_backfill(role.runs_compaction() && crate::app::backfill_ready());
    if role.runs_analytics() {
        health = health.with_degraded(vec!["analytics"]);
    }
    health.snapshot()
}

#[derive(clap::Parser)]
#[command(
    name = "status",
    about = "Readiness, worker freshness, pool/queue/disk summary as JSON"
)]
pub struct StatusCli;

#[laravel::console::command]
impl StatusCli {
    async fn handle(
        self,
        console: &mut Console,
        role: laravel::container::Inject<crate::config::role::Role>,
    ) -> laravel::Result<u8> {
        let role = *role;
        let config = match crate::config::runtime::from_env() {
            Ok(config) => config,
            Err(error) => {
                print_json(
                    console,
                    &serde_json::json!({
                        "status": "config_error",
                        "role": role.as_str(),
                        "error": error.to_string(),
                    }),
                );
                return Ok(EXIT_FAIL);
            }
        };
        let resources = match crate::config::resources::ResourceConfig::from_process(role) {
            Ok(resources) => resources,
            Err(error) => {
                print_json(
                    console,
                    &serde_json::json!({
                        "status": "config_error",
                        "role": role.as_str(),
                        "error": error.to_string(),
                    }),
                );
                return Ok(EXIT_FAIL);
            }
        };
        let (pool, db_error) = match open_engage_storage::connect(&config.database_url).await {
            Ok(pool) => (Some(pool), None),
            Err(_) => (None, Some("database connection failed")),
        };
        let postgres = pool.is_some();
        let migration_status = match &pool {
            Some(pool) => open_engage_migrators::MigrationRunner::status(pool)
                .await
                .ok(),
            None => None,
        };
        let queues = match &pool {
            Some(pool) => match open_engage_storage::metrics::queue_metrics(pool).await {
                Ok(rows) => serde_json::Value::Array(
                    rows.into_iter()
                        .map(|(queue, depth, oldest)| {
                            serde_json::json!({
                                "queue": queue,
                                "depth": depth,
                                "oldest_age_seconds": oldest,
                            })
                        })
                        .collect(),
                ),
                Err(_) => serde_json::Value::Null,
            },
            None => serde_json::Value::Null,
        };
        let compaction = match open_engage_engine::maintenance::compaction_config() {
            Ok(config) => match open_engage_storage::compaction::headroom(&config.headroom_path) {
                Ok(h) => serde_json::json!({
                    "free_bytes": h.free_bytes,
                    "usable_bytes": h.usable_bytes,
                    "used_ratio": disk_ratio(h.free_bytes, h.usable_bytes),
                }),
                Err(_) => serde_json::Value::Null,
            },
            Err(_) => serde_json::Value::Null,
        };
        let workers: Vec<serde_json::Value> = crate::app::worker_statuses(role)
            .into_iter()
            .map(|status| {
                serde_json::json!({
                    "name": status.name,
                    "enabled": status.enabled,
                    "heartbeat": status.heartbeat,
                    "freshness_seconds": status.freshness_seconds,
                })
            })
            .collect();
        let readiness = readiness_snapshot(role, postgres, migration_status.as_ref());
        let migrations = match &migration_status {
            Some(status) => serde_json::json!({
                "state": status.state.to_string(),
                "current_version": status.current_version,
                "head_version": status.head_version,
                "pending": status.pending,
            }),
            None => serde_json::Value::Null,
        };
        let body = serde_json::json!({
            "status": if readiness["status"] == "ready" { "ready" } else { "not_ready" },
            "role": role.as_str(),
            "readiness": readiness,
            "migrations": migrations,
            "pools": {
                "autoscaled": resources.pools_autoscaled,
                "budgets": {
                    "api_max_conns": resources.pools.api.max_conns,
                    "worker_max_conns": resources.pools.worker.max_conns,
                    "analytics_max_conns": resources.pools.analytics.max_conns,
                    "compaction_max_conns": resources.pools.compaction.max_conns,
                    "analytics_memory_bytes": resources.analytics_memory_limit_bytes,
                    "queue_max_items": resources.queue_max_items,
                    "queue_max_bytes": resources.queue_max_bytes,
                },
            },
            "queues": queues,
            "disk": compaction,
            "workers": workers,
            "worker_freshness_note": "worker freshness is in-process; beats reset when a process restarts and this CLI process runs no worker loops",
            "db_error": db_error,
        });
        print_json(console, &body);
        if postgres { Ok(EXIT_OK) } else { Ok(EXIT_FAIL) }
    }
}

#[derive(clap::Parser)]
#[command(
    name = "doctor",
    about = "Validate config, DB privileges, migrations, headroom, KDL and restore drill"
)]
pub struct DoctorCli;

fn doctor_check(checks: &mut Vec<serde_json::Value>, name: &str, status: &str, detail: &str) {
    checks.push(serde_json::json!({
        "name": name,
        "status": status,
        "detail": detail,
    }));
}

#[laravel::console::command]
impl DoctorCli {
    async fn handle(
        self,
        console: &mut Console,
        role: laravel::container::Inject<crate::config::role::Role>,
    ) -> laravel::Result<u8> {
        let role = *role;
        let mut checks = Vec::new();
        let config = match crate::config::runtime::from_env() {
            Ok(config) => {
                doctor_check(
                    &mut checks,
                    "config",
                    "ok",
                    "configuration and required keys present",
                );
                config
            }
            Err(error) => {
                doctor_check(&mut checks, "config", "fail", &error.to_string());
                let body = serde_json::json!({
                    "status": "failed",
                    "role": role.as_str(),
                    "checks": checks,
                    "warnings": [],
                });
                print_json(console, &body);
                return Ok(EXIT_FAIL);
            }
        };
        let pool = match open_engage_storage::connect(&config.database_url).await {
            Ok(pool) => {
                doctor_check(&mut checks, "database", "ok", "database reachable");
                pool
            }
            Err(_) => {
                doctor_check(
                    &mut checks,
                    "database",
                    "fail",
                    "database connection failed",
                );
                let body = serde_json::json!({
                    "status": "failed",
                    "role": role.as_str(),
                    "checks": checks,
                    "warnings": [],
                });
                print_json(console, &body);
                return Ok(EXIT_FAIL);
            }
        };
        match open_engage_storage::metrics::ping(&pool).await {
            Ok(()) => doctor_check(&mut checks, "ping", "ok", "SELECT 1 succeeded"),
            Err(_) => doctor_check(&mut checks, "ping", "fail", "database ping failed"),
        }
        match open_engage_storage::metrics::doctor_info(&pool).await {
            Ok(info) => {
                let ok = info.can_write_app && info.can_write_events;
                let detail = format!(
                    "current_user={} can_write_app={} can_write_events={}",
                    info.current_user, info.can_write_app, info.can_write_events
                );
                doctor_check(
                    &mut checks,
                    "privileges",
                    if ok { "ok" } else { "fail" },
                    &detail,
                );
            }
            Err(_) => doctor_check(&mut checks, "privileges", "fail", "privilege query failed"),
        }
        match open_engage_migrators::MigrationRunner::status(&pool).await {
            Ok(status) => {
                let ready = matches!(
                    status.state,
                    open_engage_migrators::MigrationState::Ready { .. }
                );
                doctor_check(
                    &mut checks,
                    "migrations",
                    if ready { "ok" } else { "fail" },
                    &status.state.to_string(),
                );
            }
            Err(_) => doctor_check(&mut checks, "migrations", "fail", "migration status failed"),
        }
        match open_engage_engine::maintenance::compaction_config() {
            Ok(compaction) => {
                doctor_check(
                    &mut checks,
                    "compaction_config",
                    "ok",
                    "configuration valid",
                );
                match open_engage_storage::compaction::headroom(&compaction.headroom_path) {
                    Ok(h) => doctor_check(
                        &mut checks,
                        "headroom",
                        "ok",
                        &format!(
                            "free_bytes={} usable_bytes={}",
                            h.free_bytes, h.usable_bytes
                        ),
                    ),
                    Err(_) => doctor_check(
                        &mut checks,
                        "headroom",
                        "fail",
                        "filesystem headroom unavailable",
                    ),
                }
            }
            Err(_) => {
                doctor_check(
                    &mut checks,
                    "compaction_config",
                    "fail",
                    "compaction configuration invalid",
                );
                doctor_check(
                    &mut checks,
                    "headroom",
                    "fail",
                    "headroom not checked: compaction configuration invalid",
                );
            }
        }
        if config.kdl_dsn.is_some() {
            let kdl_ok = match open_engage_engine::security::kdl_pool(&pool, &config).await {
                Ok(kdl) => open_engage_storage::metrics::ping(&kdl).await.is_ok(),
                Err(_) => false,
            };
            doctor_check(
                &mut checks,
                "kdl",
                if kdl_ok { "ok" } else { "fail" },
                if kdl_ok {
                    "KDL configured and reachable"
                } else {
                    "KDL configured but unreachable"
                },
            );
        } else {
            doctor_check(
                &mut checks,
                "kdl",
                "ok",
                "separate KDL not configured; primary database is used",
            );
        }
        doctor_check(
            &mut checks,
            "restore_drill",
            "warn",
            "restore drill not recorded (openengage_restore_drill_duration_seconds has no recorded run)",
        );
        let failed = checks
            .iter()
            .any(|check| check.get("status").and_then(|s| s.as_str()) == Some("fail"));
        let warnings: Vec<&str> = checks
            .iter()
            .filter(|check| check.get("status").and_then(|s| s.as_str()) == Some("warn"))
            .filter_map(|check| check.get("name").and_then(|n| n.as_str()))
            .collect();
        let body = serde_json::json!({
            "status": if failed { "failed" } else { "ok" },
            "role": role.as_str(),
            "checks": checks,
            "warnings": warnings,
        });
        print_json(console, &body);
        if failed { Ok(EXIT_FAIL) } else { Ok(EXIT_OK) }
    }
}
