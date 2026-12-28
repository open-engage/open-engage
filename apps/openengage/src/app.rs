use std::sync::atomic::{AtomicI64, Ordering};

use laravel::foundation::ApplicationBuilder;
use laravel::time::ToSpan;
use laravel::{Application, inertia};

use crate::http::middleware::HandleInertiaRequests;
use crate::routes;
use crate::services::services;

laravel::db::migrations!(fn migrations = "database/migrations");

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_commands(|commands, _| {
            commands.add::<crate::console::UserCli>();
            commands.add::<crate::console::ApiKeyCli>();
            commands.add::<crate::console::AuditCli>();
        })
        .with_migrations(migrations())
        .with_schema(laravel::db::schema!("database/schema"))
        .with_routing(|routing, _| {
            routing
                .web(routes::web::routes)
                .api(routes::api::routes)
                .api_prefix("/v1")
                .routes(routes::plain::routes)
                .health("/up");
        })
        .with_middleware(|middleware, _| {
            // Our oe_session cookie is self-signed (HMAC), so EncryptCookies
            // must pass it through unchanged instead of decrypting/dropping it.
            middleware.replace(laravel::cookie::EncryptCookies::except(["oe_session"]));
            middleware.web(|web| {
                web.append(inertia::middleware(HandleInertiaRequests));
            });
        })
        .with_ticks(|ticks, _| {
            ticks
                .every(1.seconds(), || async {
                    let svc = services().await?;
                    tick_all(svc).await;
                    Ok(())
                })
                .name("engine-tick")
                .immediately();
        })
}

/// Hourly events-partition maintenance cadence (idempotent lookahead).
const PARTITION_MAINTENANCE_INTERVAL_SECS: i64 = 3600;
static LAST_PARTITION_MAINTENANCE: AtomicI64 = AtomicI64::new(0);

async fn maintain_partitions(svc: &crate::services::Services) {
    let now = chrono::Utc::now().timestamp();
    if now - LAST_PARTITION_MAINTENANCE.load(Ordering::Relaxed)
        < PARTITION_MAINTENANCE_INTERVAL_SECS
    {
        return;
    }
    LAST_PARTITION_MAINTENANCE.store(now, Ordering::Relaxed);
    if let Err(e) = open_engage_engine::maintenance::ensure_event_partitions(&svc.pool).await {
        tracing::warn!(error = %e, "partition maintenance failed");
        // Retry after a minute instead of on every tick.
        LAST_PARTITION_MAINTENANCE.store(
            now - PARTITION_MAINTENANCE_INTERVAL_SECS + 60,
            Ordering::Relaxed,
        );
    }
}

async fn tick_all(svc: &crate::services::Services) {
    let pool = &svc.pool;
    let cfg = &svc.config;
    if let Err(e) = open_engage_engine::segments::tick(pool, cfg).await {
        tracing::warn!(error = %e, "segments tick failed");
    }
    if let Err(e) = open_engage_engine::journeys::tick(pool, cfg).await {
        tracing::warn!(error = %e, "journeys tick failed");
    }
    if let Err(e) = open_engage_engine::delivery::tick(pool, cfg).await {
        tracing::warn!(error = %e, "delivery tick failed");
    }
    if let Err(e) = open_engage_engine::security::tick(pool, cfg).await {
        tracing::warn!(error = %e, "security tick failed");
    }
    if let Err(e) = open_engage_engine::import_engine::tick(pool, cfg).await {
        tracing::warn!(error = %e, "import tick failed");
    }
    maintain_partitions(svc).await;
}

pub fn create() -> Application {
    configure().create()
}
