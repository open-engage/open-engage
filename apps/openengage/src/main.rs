//! `openengage` — single binary, subcommands:
//! `serve` (default: API + worker + scheduler in one process),
//! `api`, `worker`, `migrate`, `import`, `doctor`.

use std::process::ExitCode;
use std::sync::Arc;

use anyhow::{Context, Result};

fn usage() -> &'static str {
    "openengage <serve|api|worker|migrate|import|doctor> [options]\n\
     serve   run API + worker + scheduler (default)\n\
     api     run HTTP API only\n\
     worker  run background loops only\n\
     migrate --up|--down|--status|--check\n\
     import  run an import job (see docs/specs/03-migration-and-import.md)\n\
     doctor  print config/DB/migration status (secrets shown as set/unset)"
}

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("openengage: {e:#}");
            ExitCode::from(1)
        }
    }
}

async fn run() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let cmd = args.first().map(String::as_str).unwrap_or("serve");
    match cmd {
        "serve" | "api" | "worker" => serve_mode(cmd != "worker", cmd != "api").await,
        "migrate" => migrate_mode(&args[1..]).await,
        "import" => {
            eprintln!("openengage import: engine arrives with CARD-009");
            Ok(())
        }
        "doctor" => doctor().await,
        "-h" | "--help" | "help" => {
            println!("{}", usage());
            Ok(())
        }
        other => anyhow::bail!("unknown subcommand '{other}'\n{}", usage()),
    }
}

fn init_logging() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .json()
        .init();
}

async fn serve_mode(run_api: bool, run_worker: bool) -> Result<()> {
    init_logging();
    let config = open_engage_contracts::Config::from_env()
        .map_err(|e| anyhow::anyhow!(e))?;
    let pool = open_engage_storage::connect(&config.database_url)
        .await
        .context("connect postgres")?;
    let state = open_engage_api::AppState {
        pool: pool.clone(),
        config: Arc::new(config),
    };
    let (tx, rx) = tokio::sync::watch::channel(false);
    let worker_handle = if run_worker {
        let pool2 = pool.clone();
        Some(tokio::spawn(async move {
            open_engage_worker::run_loops(pool2, rx).await;
        }))
    } else {
        None
    };
    if run_api {
        let addr: std::net::SocketAddr = state
            .config
            .http_addr
            .parse()
            .context("parse OPENENGAGE_HTTP_ADDR")?;
        let listener = tokio::net::TcpListener::bind(addr)
            .await
            .with_context(|| format!("bind {addr}"))?;
        tracing::info!(%addr, "listening");
        let app = open_engage_api::router(state);
        let shutdown_tx = tx.clone();
        axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                wait_for_signal().await;
                let _ = shutdown_tx.send(true);
            })
            .await
            .context("serve")?;
    } else {
        wait_for_signal().await;
        let _ = tx.send(true);
    }
    if let Some(h) = worker_handle {
        let _ = h.await;
    }
    Ok(())
}

async fn wait_for_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut s) => {
                s.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {}
        _ = term => {}
    }
}

async fn migrate_mode(args: &[String]) -> Result<()> {
    init_logging();
    let config = open_engage_contracts::Config::from_env()
        .map_err(|e| anyhow::anyhow!(e))?;
    let pool = open_engage_storage::connect(&config.database_url)
        .await
        .context("connect postgres")?;
    if args.iter().any(|a| a == "--down") {
        open_engage_migrators::down(&pool).await.context("migrate down")?;
        println!("migrations: down complete");
    } else if args.iter().any(|a| a == "--status" || a == "--check") {
        let applied = open_engage_migrators::status(&pool)
            .await
            .context("migrate status")?;
        println!("migrations: {}", if applied { "applied" } else { "not applied" });
        if args.iter().any(|a| a == "--check") && !applied {
            anyhow::bail!("schema not applied");
        }
    } else {
        let outcome = open_engage_migrators::up(&pool).await.context("migrate up")?;
        println!("migrations: {outcome:?}");
    }
    Ok(())
}

async fn doctor() -> Result<()> {
    let has = |k: &str| if std::env::var(k).is_ok() { "set" } else { "unset" };
    println!("OPENENGAGE_DATABASE_URL: {}", has("OPENENGAGE_DATABASE_URL"));
    println!("OPENENGAGE_MASTER_KEY: {}", has("OPENENGAGE_MASTER_KEY"));
    println!("PII_HASH_KEY: {}", has("PII_HASH_KEY"));
    println!("OPENENGAGE_KDL_DSN: {}", has("OPENENGAGE_KDL_DSN"));
    println!("OPENENGAGE_HTTP_ADDR: {}", has("OPENENGAGE_HTTP_ADDR"));
    match open_engage_contracts::Config::from_env() {
        Ok(cfg) => {
            match open_engage_storage::connect(&cfg.database_url).await {
                Ok(pool) => {
                    let migrated = open_engage_storage::migrated(&pool).await.unwrap_or(false);
                    println!("postgres: reachable");
                    println!("migrations: {}", if migrated { "applied" } else { "not applied" });
                }
                Err(e) => println!("postgres: unreachable ({e})"),
            }
        }
        Err(e) => println!("config: invalid ({e})"),
    }
    Ok(())
}
