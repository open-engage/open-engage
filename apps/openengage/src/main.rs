use std::ffi::OsString;
use std::process::{Command, ExitCode};

use app::config::role::Role;

fn main() -> ExitCode {
    let args: Vec<OsString> = std::env::args_os().collect();
    let rest = args.get(1..).unwrap_or_default();
    let (cli_role, clean_rest, stripped) = match Role::split_cli_role(rest) {
        Ok(parts) => parts,
        Err(error) => {
            eprintln!("error: {error}");
            return ExitCode::from(2);
        }
    };
    let role = match cli_role {
        Some(role) => role,
        None => match Role::from_process_env() {
            Ok(role) => role,
            Err(error) => {
                eprintln!("error: {error}");
                return ExitCode::from(2);
            }
        },
    };
    if stripped {
        // The framework reads process argv itself; restart cleanly without
        // leading `--role` options and carry the resolved role through env.
        return relaunch(&clean_rest, role);
    }
    app::configure_for_role(role).run()
}

#[cfg(unix)]
fn relaunch(args: &[OsString], role: Role) -> ExitCode {
    use std::os::unix::process::CommandExt;

    let program =
        std::env::current_exe().unwrap_or_else(|_| std::path::PathBuf::from("openengage"));
    let mut command = Command::new(program);
    command.args(args).env("OPENENGAGE_ROLE", role.as_str());
    let error = command.exec();
    eprintln!(
        "error: failed to restart with role '{}': {error}",
        role.as_str()
    );
    ExitCode::from(1)
}

#[cfg(not(unix))]
fn relaunch(args: &[OsString], role: Role) -> ExitCode {
    let program =
        std::env::current_exe().unwrap_or_else(|_| std::path::PathBuf::from("openengage"));
    match Command::new(program)
        .args(args)
        .env("OPENENGAGE_ROLE", role.as_str())
        .status()
    {
        Ok(status) => ExitCode::from(status.code().unwrap_or(1) as u8),
        Err(error) => {
            eprintln!(
                "error: failed to restart with role '{}': {error}",
                role.as_str()
            );
            ExitCode::from(1)
        }
    }
}
