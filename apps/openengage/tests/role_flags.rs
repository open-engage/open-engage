#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! Role-selectable entry point stub tests (CORE-004 / RES-001).

use std::process::Command;

use app::config::role::Role;

fn app_for(role: Role) -> laravel::Application {
    app::configure_for_role(role)
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .try_create()
        .expect("role application should build in testing config")
}

#[test]
fn parses_supported_roles_and_defaults_to_all_in_one() {
    assert_eq!(Role::parse("all-in-one").unwrap(), Role::AllInOne);
    assert_eq!(Role::parse("serve-api").unwrap(), Role::ServeApi);
    assert_eq!(Role::parse("worker").unwrap(), Role::Worker);
    assert_eq!(Role::parse("compaction").unwrap(), Role::Compaction);
    assert_eq!(Role::parse("analytics").unwrap(), Role::Analytics);
    assert_eq!(Role::parse("all").unwrap(), Role::AllInOne);
    assert_eq!(Role::parse("api").unwrap(), Role::ServeApi);
    assert_eq!(Role::AllInOne.as_str(), "all-in-one");
    assert_eq!(Role::ServeApi.as_str(), "serve-api");

    let no_args: [&str; 0] = [];
    assert_eq!(
        Role::from_env_and_args(no_args, None).unwrap(),
        Role::AllInOne
    );
    assert_eq!(
        Role::from_env_and_args(no_args, Some("worker")).unwrap(),
        Role::Worker
    );
}

#[test]
fn cli_role_flag_overrides_env_and_supports_both_forms() {
    assert_eq!(
        Role::from_env_and_args(["--role", "compaction"], Some("worker")).unwrap(),
        Role::Compaction
    );
    assert_eq!(
        Role::from_env_and_args(["--role=analytics"], Some("worker")).unwrap(),
        Role::Analytics
    );
    assert_eq!(
        Role::from_env_and_args(["serve-api"], Some("worker")).unwrap(),
        Role::Worker
    );
    assert_eq!(
        Role::from_env_and_args(["--another-flag", "x"], Some("compaction")).unwrap(),
        Role::Compaction
    );
    assert_eq!(
        Role::from_env_and_args(["--role", "worker"], Some("bogus")).unwrap(),
        Role::Worker
    );
    assert_eq!(
        Role::from_env_and_args(["--role=worker"], Some("bogus")).unwrap(),
        Role::Worker
    );
}

#[test]
fn subcommand_role_flags_are_not_treated_as_process_role() {
    use std::ffi::OsString;

    let argv: Vec<OsString> = ["user", "create", "--role", "owner"]
        .into_iter()
        .map(OsString::from)
        .collect();
    let (role, kept, stripped) = Role::split_cli_role(&argv).unwrap();
    assert!(role.is_none());
    assert!(!stripped);
    assert_eq!(kept, argv);

    let set_role: Vec<OsString> = ["user", "set-role", "--role", "admin"]
        .into_iter()
        .map(OsString::from)
        .collect();
    let (role, kept, stripped) = Role::split_cli_role(&set_role).unwrap();
    assert!(role.is_none());
    assert!(!stripped);
    assert_eq!(kept, set_role);

    assert_eq!(
        Role::from_env_and_args(["user", "create", "--role", "owner"], None).unwrap(),
        Role::AllInOne
    );
    assert_eq!(
        Role::from_env_and_args(["user", "set-role", "--role", "admin"], Some("worker")).unwrap(),
        Role::Worker
    );
    assert_eq!(
        Role::from_env_and_args(["user", "create", "--role", "worker"], Some("compaction"))
            .unwrap(),
        Role::Compaction
    );
}

#[test]
fn leading_process_role_is_stripped_before_subcommand_arguments() {
    use std::ffi::OsString;

    let argv: Vec<OsString> = ["--role", "compaction", "user", "create", "--role", "owner"]
        .into_iter()
        .map(OsString::from)
        .collect();
    let (role, kept, stripped) = Role::split_cli_role(&argv).unwrap();
    assert_eq!(role, Some(Role::Compaction));
    assert!(stripped);
    assert_eq!(
        kept,
        ["user", "create", "--role", "owner"]
            .into_iter()
            .map(OsString::from)
            .collect::<Vec<_>>()
    );
}

#[test]
fn binary_preserves_user_cli_role_flag() {
    let dir = std::env::temp_dir().join(format!("openengage-role-cli-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    for args in [
        vec![
            "user",
            "create",
            "--email",
            "owner@example.com",
            "--role",
            "owner",
            "--password-stdin",
        ],
        vec![
            "user",
            "set-role",
            "--user-id",
            "00000000-0000-0000-0000-000000000000",
            "--role",
            "admin",
        ],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_openengage"))
            .args(&args)
            .env_remove("OPENENGAGE_ROLE")
            .env_remove("OPENENGAGE_DATABASE_URL")
            .env_remove("DATABASE_URL")
            .current_dir(&dir)
            .stdin(std::process::Stdio::null())
            .output()
            .expect("run openengage binary");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_ne!(output.status.code(), Some(2), "{args:?}: {stderr}");
        assert!(!stderr.contains("unknown role"), "{args:?}: {stderr}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[test]
fn non_utf8_role_input_is_rejected_loudly() {
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;

    let invalid_flag = OsString::from_vec(vec![b'-', b'-', b'r', b'o', b'l', b'e']);
    let invalid_value = OsString::from_vec(vec![0xff]);
    let error = Role::from_os_args([invalid_flag, invalid_value], None)
        .unwrap_err()
        .to_string();
    assert!(error.contains("UTF-8"), "{error}");

    let error = Role::from_os_args(
        Vec::<OsString>::new(),
        Some(&OsString::from_vec(vec![0xff])),
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("UTF-8"), "{error}");
}

#[test]
fn invalid_or_missing_role_values_fail_loudly() {
    let unknown = Role::parse("bogus").unwrap_err().to_string();
    assert!(unknown.contains("bogus"), "{unknown}");
    assert!(unknown.contains("serve-api"), "{unknown}");

    let missing = Role::from_env_and_args(["--role"], None)
        .unwrap_err()
        .to_string();
    assert!(missing.contains("--role"), "{missing}");

    let env_unknown = Role::from_env_and_args(Vec::<&str>::new(), Some("bogus"))
        .unwrap_err()
        .to_string();
    assert!(env_unknown.contains("bogus"), "{env_unknown}");
}

#[test]
fn role_capability_matrix_matches_stub_design() {
    assert!(Role::AllInOne.runs_api());
    assert!(Role::AllInOne.runs_workers());
    assert!(Role::AllInOne.runs_compaction());
    assert!(Role::AllInOne.runs_analytics());

    assert!(Role::ServeApi.runs_api());
    assert!(!Role::ServeApi.runs_workers());
    assert!(!Role::ServeApi.runs_compaction());
    assert!(!Role::ServeApi.runs_analytics());

    assert!(!Role::Worker.runs_api());
    assert!(Role::Worker.runs_workers());
    assert!(!Role::Worker.runs_compaction());
    assert!(!Role::Worker.runs_analytics());

    assert!(!Role::Compaction.runs_api());
    assert!(!Role::Compaction.runs_workers());
    assert!(Role::Compaction.runs_compaction());
    assert!(!Role::Compaction.runs_analytics());

    assert!(!Role::Analytics.runs_api());
    assert!(!Role::Analytics.runs_workers());
    assert!(!Role::Analytics.runs_compaction());
    assert!(Role::Analytics.runs_analytics());
}

#[test]
fn application_routes_are_registered_only_for_api_capable_roles() {
    let full = app_for(Role::AllInOne);
    let api = app_for(Role::ServeApi);

    let full_routes: Vec<&str> = full
        .routes()
        .iter()
        .map(|route| route.uri.as_str())
        .collect();
    let api_routes: Vec<&str> = api
        .routes()
        .iter()
        .map(|route| route.uri.as_str())
        .collect();
    assert!(!full_routes.is_empty());
    assert_eq!(full_routes, api_routes);
    assert!(full_routes.contains(&"/healthz"));
    assert!(full_routes.contains(&"/v1/analytics/event-volume"));

    for role in [Role::Worker, Role::Compaction, Role::Analytics] {
        let app = app_for(role);
        let uris: Vec<&str> = app
            .routes()
            .iter()
            .map(|route| route.uri.as_str())
            .collect();
        for expected in ["/healthz", "/readyz", "/metrics"] {
            assert!(
                uris.contains(&expected),
                "{role:?} must expose {expected}: {uris:?}"
            );
        }
        // The framework registers its workflow resume route itself; no
        // business/API routes may appear on non-API roles.
        assert!(
            uris.iter()
                .all(|uri| ["/healthz", "/readyz", "/metrics", "/_workflow/resume"].contains(uri)),
            "{role:?} must not register API routes: {uris:?}"
        );
        assert!(!uris.contains(&"/v1/analytics/event-volume"));
    }
}

#[test]
fn binary_exits_with_usage_error_for_invalid_role() {
    let invalid_flag = Command::new(env!("CARGO_BIN_EXE_openengage"))
        .args(["--role", "bogus"])
        .env("OPENENGAGE_ROLE", "worker")
        .output()
        .expect("run openengage binary");
    assert_eq!(invalid_flag.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&invalid_flag.stderr);
    assert!(stderr.contains("bogus"), "{stderr}");

    let invalid_env = Command::new(env!("CARGO_BIN_EXE_openengage"))
        .env("OPENENGAGE_ROLE", "bogus")
        .output()
        .expect("run openengage binary");
    assert_eq!(invalid_env.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&invalid_env.stderr);
    assert!(stderr.contains("bogus"), "{stderr}");
}

#[test]
fn binary_accepts_role_flag_with_framework_arguments() {
    for args in [
        vec!["--role", "worker", "--help"],
        vec!["--role=worker", "--help"],
        vec!["--role", "all-in-one", "--help"],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_openengage"))
            .args(&args)
            .env_remove("OPENENGAGE_ROLE")
            .output()
            .expect("run openengage binary");
        assert_eq!(
            output.status.code(),
            Some(0),
            "{args:?}: stdout={} stderr={}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            !stderr.contains("unexpected argument") && !stderr.contains("--role"),
            "{args:?}: {stderr}"
        );
    }
}

#[test]
fn binary_cli_role_overrides_invalid_env() {
    let output = Command::new(env!("CARGO_BIN_EXE_openengage"))
        .args(["--role", "worker", "--help"])
        .env("OPENENGAGE_ROLE", "bogus")
        .output()
        .expect("run openengage binary");
    assert_eq!(
        output.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn role_env_is_read_from_dotenv() {
    let dir = std::env::temp_dir().join(format!("openengage-role-dotenv-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    std::fs::write(dir.join(".env"), "OPENENGAGE_ROLE=bogus\n").expect("write .env");
    let output = Command::new(env!("CARGO_BIN_EXE_openengage"))
        .arg("--help")
        .env_remove("OPENENGAGE_ROLE")
        .current_dir(&dir)
        .output()
        .expect("run openengage binary");
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(output.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("bogus"), "{stderr}");
}

#[cfg(unix)]
#[test]
fn binary_rejects_non_utf8_role_env() {
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;

    let output = Command::new(env!("CARGO_BIN_EXE_openengage"))
        .arg("--help")
        .env("OPENENGAGE_ROLE", OsString::from_vec(vec![0x66, 0xff]))
        .output()
        .expect("run openengage binary");
    assert_eq!(output.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("UTF-8"), "{stderr}");
}
