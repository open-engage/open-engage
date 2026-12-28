//! Worker loops (same binary, same process by default).
//! Card workers register their ticks in `crates/engine` modules;
//! `run_loops` drives them on a fixed cadence until shutdown.

use std::time::Duration;

use sqlx::PgPool;
use tokio::sync::watch;

/// Drive worker loops until `shutdown` flips to `true`.
/// Skeleton: health ping each second. Engine ticks are wired in Wave 2.
pub async fn run_loops(pool: PgPool, mut shutdown: watch::Receiver<bool>) {
    let mut ticker = tokio::time::interval(Duration::from_secs(1));
    loop {
        tokio::select! {
            _ = ticker.tick() => {
                let _ = open_engage_storage::ping(&pool).await;
            }
            _ = shutdown.changed() => {
                if *shutdown.borrow() { break; }
            }
        }
    }
}
