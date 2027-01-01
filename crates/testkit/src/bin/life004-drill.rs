//! LIFE-004 backup/restore/PITR drill helper CLI.
//!
//! Subcommands: `seed`, `snapshot`, `verify`, `resume` (see `life004::parse_cli_args`).
//! Prints a JSON report on stdout, optionally writes it with `--out`, and exits
//! non-zero when a snapshot is not clear or verification/resume does not pass.

use std::io::Write;
use std::path::Path;

use open_engage_testkit::life004::{self, parse_cli_args, CliCommand};
use serde_json::Value;
use sqlx::PgPool;

async fn connect(url: &str) -> Result<PgPool, String> {
    open_engage_storage::connect(url)
        .await
        .map_err(|error| format!("connect failed: {error}"))
}

async fn read_json(path: &str) -> Result<Value, String> {
    let text = tokio::fs::read_to_string(path)
        .await
        .map_err(|error| format!("read {path}: {error}"))?;
    serde_json::from_str(&text).map_err(|error| format!("parse {path}: {error}"))
}

async fn write_out(path: &str, value: &Value) -> Result<(), String> {
    let text = serde_json::to_string_pretty(value).map_err(|error| error.to_string())?;
    if let Some(parent) = Path::new(path).parent() {
        if !parent.as_os_str().is_empty() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|error| format!("mkdir {}: {error}", parent.display()))?;
        }
    }
    tokio::fs::write(path, format!("{text}\n"))
        .await
        .map_err(|error| format!("write {path}: {error}"))
}

fn print_json(value: &Value) -> Result<(), String> {
    let text = serde_json::to_string_pretty(value).map_err(|error| error.to_string())?;
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "{text}").map_err(|error| error.to_string())?;
    stdout.flush().map_err(|error| error.to_string())
}

fn snapshot_all_clear(value: &Value) -> bool {
    value
        .pointer("/integrity/all_clear")
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

async fn run(command: CliCommand) -> Result<i32, String> {
    match command {
        CliCommand::Seed { url } => {
            let pool = connect(&url).await?;
            let report = life004::seed(&pool)
                .await
                .map_err(|error| error.to_string())?;
            print_json(&report)?;
            pool.close().await;
            Ok(0)
        }
        CliCommand::Snapshot { url, out } => {
            let pool = connect(&url).await?;
            let report = life004::snapshot(&pool)
                .await
                .map_err(|error| error.to_string())?;
            print_json(&report)?;
            if let Some(path) = out.as_deref() {
                write_out(path, &report).await?;
            }
            pool.close().await;
            Ok(if snapshot_all_clear(&report) { 0 } else { 1 })
        }
        CliCommand::Verify { url, expected, out } => {
            let expected_value = read_json(&expected).await?;
            let pool = connect(&url).await?;
            let report = life004::verify(&pool, &expected_value)
                .await
                .map_err(|error| error.to_string())?;
            print_json(&report)?;
            if let Some(path) = out.as_deref() {
                write_out(path, &report).await?;
            }
            pool.close().await;
            let passed = report
                .get("passed")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            Ok(if passed { 0 } else { 1 })
        }
        CliCommand::Resume { url, expected, out } => {
            let expected_value = read_json(&expected).await?;
            let pool = connect(&url).await?;
            let report = life004::resume(&pool, &expected_value)
                .await
                .map_err(|error| error.to_string())?;
            print_json(&report)?;
            if let Some(path) = out.as_deref() {
                write_out(path, &report).await?;
            }
            pool.close().await;
            let passed = report
                .get("passed")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            Ok(if passed { 0 } else { 1 })
        }
    }
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let command = match parse_cli_args(&args) {
        Ok(command) => command,
        Err(message) => {
            eprintln!("{message}");
            std::process::exit(2);
        }
    };
    match run(command).await {
        Ok(code) => {
            if code != 0 {
                std::process::exit(code);
            }
        }
        Err(message) => {
            eprintln!("life004-drill failed: {message}");
            std::process::exit(1);
        }
    }
}
