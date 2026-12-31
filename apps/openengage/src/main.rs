use std::ffi::OsString;
use std::process::{Command, ExitCode};

use app::config::role::Role;

fn main() -> ExitCode {
    let role = match Role::from_process() {
        Ok(role) => role,
        Err(error) => {
            eprintln!("error: {error}");
            return ExitCode::from(2);
        }
    };
    let args: Vec<OsString> = std::env::args_os().collect();
    let (clean_args, stripped) = strip_role_args(args);
    if stripped {
        // The framework reads process argv itself; restart cleanly without
        // `--role` and carry the resolved role through the environment.
        return relaunch(&clean_args, role);
    }
    app::configure_for_role(role).run()
}

fn strip_role_args(args: Vec<OsString>) -> (Vec<OsString>, bool) {
    let mut kept = Vec::with_capacity(args.len());
    let mut stripped = false;
    let mut index = 0;
    while index < args.len() {
        if index == 0 {
            kept.push(args[index].clone());
            index += 1;
            continue;
        }
        let arg = &args[index];
        if arg == "--" {
            kept.extend(args[index..].iter().cloned());
            break;
        }
        if arg == "--role" {
            stripped = true;
            index += if index + 1 < args.len() { 2 } else { 1 };
            continue;
        }
        if arg.as_encoded_bytes().starts_with(b"--role=") {
            stripped = true;
            index += 1;
            continue;
        }
        kept.push(arg.clone());
        index += 1;
    }
    (kept, stripped)
}

#[cfg(unix)]
fn relaunch(args: &[OsString], role: Role) -> ExitCode {
    use std::os::unix::process::CommandExt;

    let program = std::env::current_exe()
        .ok()
        .or_else(|| args.first().map(std::path::PathBuf::from))
        .unwrap_or_else(|| std::path::PathBuf::from("openengage"));
    let mut command = Command::new(program);
    command
        .args(args.get(1..).unwrap_or_default())
        .env("OPENENGAGE_ROLE", role.as_str());
    let error = command.exec();
    eprintln!(
        "error: failed to restart with role '{}': {error}",
        role.as_str()
    );
    ExitCode::from(1)
}

#[cfg(not(unix))]
fn relaunch(args: &[OsString], role: Role) -> ExitCode {
    let program = std::env::current_exe()
        .ok()
        .or_else(|| args.first().map(std::path::PathBuf::from))
        .unwrap_or_else(|| std::path::PathBuf::from("openengage"));
    match Command::new(program)
        .args(args.get(1..).unwrap_or_default())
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
