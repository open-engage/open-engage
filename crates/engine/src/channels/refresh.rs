//! Token refresh enqueue/worker plus lazy pre-send refresh. Storage owns
//! locking rows/persistence; this module owns the shared advisory lock,
//! rotation persistence and health updates.

use chrono::{Duration, Utc};
use open_engage_connectors::channels::credentials::merge_credential_rotation;
use open_engage_connectors::channels::http::shared_client;
use open_engage_connectors::channels::refresh::{
    needs_refresh, refresh_credentials_now, rotation_expiry, REFRESH_WINDOW_SECS,
};
use open_engage_connectors::channels::{ProviderContext, ProviderError, ProviderRegistry};
use open_engage_contracts::Config;
use open_engage_storage::channels as cstore;
use open_engage_storage::channels::{ChannelConnectionPatch, JOB_KIND_CHANNEL_REFRESH_TOKEN};
use open_engage_storage::delivery as store;
use serde_json::{json, Value};
use sqlx::PgPool;
use uuid::Uuid;

use crate::delivery::public_base_url;
use crate::{EngineError, Result};

use super::router::{mark_connection_healthy, mark_connection_unhealthy, RouteCandidate};

pub fn refresh_lock_key(connection_id: Uuid) -> String {
    format!("channel.refresh.token:{connection_id}")
}

fn refresh_dedupe_key(connection_id: Uuid, secret_version: i32, expiry_secs: i64) -> String {
    format!("channel.refresh_token:{connection_id}:{secret_version}:{expiry_secs}")
}

/// Enqueue `channel.refresh_token` jobs for database connections due within
/// the refresh window. Deduped per connection/secret version/expiry.
pub async fn enqueue_due_refreshes(pool: &PgPool, now: chrono::DateTime<Utc>) -> Result<usize> {
    let due = cstore::list_connections_due_for_token_refresh(
        pool,
        now + Duration::seconds(REFRESH_WINDOW_SECS),
        100,
    )
    .await?;
    let mut enqueued = 0usize;
    for connection in due {
        let Some(expiry) = connection.oauth_expires_at else {
            continue;
        };
        let key = refresh_dedupe_key(
            connection.connection_id,
            connection.secret_version,
            expiry.timestamp(),
        );
        let payload = json!({
            "connection_id": connection.connection_id,
            "secret_version": connection.secret_version,
            "expires_at": expiry,
        });
        let mut tx = pool.begin().await.map_err(EngineError::from)?;
        if store::insert_job(
            &mut tx,
            JOB_KIND_CHANNEL_REFRESH_TOKEN,
            &payload,
            Some(&key),
            5,
            None,
        )
        .await?
        .is_some()
        {
            enqueued += 1;
        }
        tx.commit().await.map_err(EngineError::from)?;
    }
    Ok(enqueued)
}

async fn persist_rotation(
    pool: &PgPool,
    master_key: &[u8],
    connection_id: Uuid,
    existing: &Value,
    rotation: &open_engage_connectors::channels::CredentialRotation,
) -> std::result::Result<Value, ProviderError> {
    let merged = merge_credential_rotation(existing, rotation)?;
    let persisted = match rotation_expiry(rotation) {
        Some(expiry) => {
            cstore::update_channel_connection_oauth(
                pool,
                master_key,
                connection_id,
                &merged,
                expiry,
                rotation.scopes.as_deref(),
            )
            .await
        }
        None => {
            let patch = ChannelConnectionPatch {
                credentials: Some(merged.clone()),
                oauth_scopes: rotation.scopes.clone(),
                ..Default::default()
            };
            cstore::update_channel_connection(pool, master_key, connection_id, &patch).await
        }
    };
    persisted.map_err(|error| {
        ProviderError::config(format!("persisting rotated credentials failed: {error}"))
    })?;
    Ok(merged)
}

async fn with_refresh_lock<T, F>(
    pool: &PgPool,
    connection_id: Uuid,
    fut: F,
) -> std::result::Result<T, ProviderError>
where
    F: std::future::Future<Output = std::result::Result<T, ProviderError>>,
{
    let key = refresh_lock_key(connection_id);
    let mut lock_conn = pool
        .acquire()
        .await
        .map_err(|error| ProviderError::config(format!("refresh lock unavailable: {error}")))?;
    sqlx::query("SELECT pg_advisory_lock(hashtextextended($1, 0))")
        .bind(&key)
        .execute(&mut *lock_conn)
        .await
        .map_err(|error| ProviderError::config(format!("refresh lock failed: {error}")))?;
    let result = fut.await;
    let _ = sqlx::query("SELECT pg_advisory_unlock(hashtextextended($1, 0))")
        .bind(&key)
        .execute(&mut *lock_conn)
        .await;
    result
}

enum RefreshOutcome {
    Skipped,
    Refreshed { rotated: bool },
}

async fn refresh_connection(
    pool: &PgPool,
    cfg: &Config,
    registry: &ProviderRegistry,
    connection_id: Uuid,
) -> std::result::Result<RefreshOutcome, ProviderError> {
    let Some(connection) = cstore::get_channel_connection(pool, connection_id)
        .await
        .map_err(|error| ProviderError::config(format!("loading connection failed: {error}")))?
    else {
        return Ok(RefreshOutcome::Skipped);
    };
    if connection.credential_source != "database" || connection.status == "disabled" {
        return Ok(RefreshOutcome::Skipped);
    }
    let runtime =
        cstore::load_channel_connection_runtime_config(pool, &cfg.master_key, connection_id)
            .await
            .map_err(|error| {
                ProviderError::config(format!("loading credentials failed: {error}"))
            })?;
    let credentials = runtime.credentials.unwrap_or_else(|| json!({}));
    let now = Utc::now();
    let expiry_due = connection
        .oauth_expires_at
        .is_some_and(|expiry| expiry <= now + Duration::seconds(REFRESH_WINDOW_SECS));
    if !needs_refresh(&credentials, now) && !expiry_due {
        return Ok(RefreshOutcome::Skipped);
    }
    let adapter = registry
        .resolve(
            &connection.provider_key,
            runtime.channel,
            &runtime.public_config,
        )
        .map_err(|error| {
            let detail = format!("provider resolution failed: {error}");
            ProviderError::config(detail)
        });
    let adapter = match adapter {
        Ok(adapter) => adapter,
        Err(error) => {
            mark_connection_unhealthy(
                pool,
                &cfg.master_key,
                Some(connection_id),
                &error.to_string(),
                &credentials,
                Utc::now(),
            )
            .await;
            return Err(error);
        }
    };
    if !adapter.manifest().capabilities.token_refresh {
        return Ok(RefreshOutcome::Skipped);
    }
    let rotation = {
        let client = shared_client()
            .map_err(|error| ProviderError::config(format!("HTTP client unavailable: {error}")))?;
        let mut ctx = ProviderContext::new(
            &client,
            connection_id,
            runtime.channel,
            &runtime.provider_key,
            &credentials,
            &runtime.public_config,
            public_base_url(),
        );
        match refresh_credentials_now(adapter.as_ref(), &mut ctx).await {
            Ok(rotation) => rotation,
            Err(error) => {
                mark_connection_unhealthy(
                    pool,
                    &cfg.master_key,
                    Some(connection_id),
                    &error.to_string(),
                    &credentials,
                    Utc::now(),
                )
                .await;
                return Err(error);
            }
        }
    };
    match rotation {
        Some(rotation) => {
            if let Err(error) = persist_rotation(
                pool,
                &cfg.master_key,
                connection_id,
                &credentials,
                &rotation,
            )
            .await
            {
                mark_connection_unhealthy(
                    pool,
                    &cfg.master_key,
                    Some(connection_id),
                    &error.to_string(),
                    &credentials,
                    Utc::now(),
                )
                .await;
                return Err(error);
            }
            mark_connection_healthy(pool, &cfg.master_key, Some(connection_id), Utc::now()).await;
            Ok(RefreshOutcome::Refreshed { rotated: true })
        }
        None => {
            mark_connection_healthy(pool, &cfg.master_key, Some(connection_id), Utc::now()).await;
            Ok(RefreshOutcome::Refreshed { rotated: false })
        }
    }
}

/// Process a claimed `channel.refresh_token` job. Provider failures are
/// recorded in health and the job completes with its provider-agnostic error
/// code so a bad token does not poison the worker loop.
pub async fn process_refresh_job(
    pool: &PgPool,
    cfg: &Config,
    registry: &ProviderRegistry,
    job: &store::JobRecord,
    job_lease: Uuid,
) -> Result<()> {
    let connection_id = job
        .payload
        .get("connection_id")
        .and_then(Value::as_str)
        .and_then(|raw| Uuid::parse_str(raw).ok());
    let Some(connection_id) = connection_id else {
        let mut tx = pool.begin().await.map_err(EngineError::from)?;
        let _ = store::complete_job(
            &mut tx,
            job.job_id,
            job_lease,
            &json!({"ok": false, "error": "invalid_refresh_job"}),
        )
        .await?;
        tx.commit().await.map_err(EngineError::from)?;
        return Ok(());
    };
    let result = with_refresh_lock(pool, connection_id, async {
        refresh_connection(pool, cfg, registry, connection_id).await
    })
    .await;
    let result_payload = match result {
        Ok(RefreshOutcome::Skipped) => json!({"ok": true, "skipped": true}),
        Ok(RefreshOutcome::Refreshed { rotated }) => json!({"ok": true, "rotated": rotated}),
        Err(error) => json!({"ok": false, "error": error.error_code()}),
    };
    let mut tx = pool.begin().await.map_err(EngineError::from)?;
    let _ = store::complete_job(&mut tx, job.job_id, job_lease, &result_payload).await?;
    tx.commit().await.map_err(EngineError::from)?;
    Ok(())
}

/// Lazy pre-send refresh: when a database connection's token is inside the
/// refresh window, take the shared lock, reload under the lock, refresh,
/// persist the rotation and return the latest credentials.
pub async fn ensure_fresh_credentials(
    pool: &PgPool,
    master_key: &[u8],
    candidate: &RouteCandidate,
    credentials: &Value,
    now: chrono::DateTime<Utc>,
) -> std::result::Result<Value, ProviderError> {
    let Some(connection_id) = candidate.connection_id else {
        return Ok(credentials.clone());
    };
    if !candidate.manifest.capabilities.token_refresh
        || candidate.credential_source != "database"
        || !needs_refresh(credentials, now)
    {
        return Ok(credentials.clone());
    }
    let map_error = |error: ProviderError| match error {
        ProviderError::Retryable { .. } | ProviderError::RateLimited { .. } => error,
        other => ProviderError::auth_expired(other.to_string()),
    };
    with_refresh_lock(pool, connection_id, async {
        let runtime =
            cstore::load_channel_connection_runtime_config(pool, master_key, connection_id)
                .await
                .map_err(|error| {
                    ProviderError::auth_expired(format!("loading credentials failed: {error}"))
                })?;
        let reloaded = runtime.credentials.unwrap_or_else(|| json!({}));
        if !needs_refresh(&reloaded, now) {
            return Ok(reloaded);
        }
        let client = shared_client().map_err(|error| {
            ProviderError::auth_expired(format!("HTTP client unavailable: {error}"))
        })?;
        let rotation = {
            let mut ctx = ProviderContext::new(
                &client,
                connection_id,
                runtime.channel,
                &candidate.provider_key,
                &reloaded,
                &runtime.public_config,
                public_base_url(),
            );
            refresh_credentials_now(candidate.adapter.as_ref(), &mut ctx)
                .await
                .map_err(map_error)?
        };
        match rotation {
            Some(rotation) => {
                let merged =
                    persist_rotation(pool, master_key, connection_id, &reloaded, &rotation)
                        .await
                        .map_err(map_error)?;
                mark_connection_healthy(pool, master_key, Some(connection_id), Utc::now()).await;
                Ok(merged)
            }
            None => Ok(reloaded),
        }
    })
    .await
}
