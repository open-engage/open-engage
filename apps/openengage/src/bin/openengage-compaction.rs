use std::process::ExitCode;

use app::config::role::Role;

fn main() -> ExitCode {
    app::run_with_default_role(Role::Compaction)
}
