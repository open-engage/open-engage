//! Token refresh hook for channel connections: expiry parsing, due checks and
//! a validated wrapper around `ChannelProviderAdapter::refresh_credentials`.
//! Storage/engine own locking and persistence; this module never persists.

use chrono::{DateTime, Duration, Utc};
use serde_json::Value;

use super::credentials::validate_rotation;
use super::types::{ChannelProviderAdapter, CredentialRotation, ProviderContext, ProviderError};

/// Tokens within five minutes of expiry are treated as due for refresh.
pub const REFRESH_WINDOW_SECS: i64 = 300;

/// Parse a credential expiry from RFC 3339, unix seconds (number or string),
/// or unix milliseconds. Checks `expires_at` first, then `oauth_expires_at`.
pub fn credential_expiry(credentials: &Value) -> Option<DateTime<Utc>> {
    for key in [
        "expires_at",
        "oauth_expires_at",
        "expiry",
        "token_expires_at",
    ] {
        let Some(value) = credentials.get(key) else {
            continue;
        };
        let parsed = match value {
            Value::String(s) => {
                let trimmed = s.trim();
                if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
                    Some(dt.with_timezone(&Utc))
                } else {
                    trimmed.parse::<i64>().ok().and_then(unix_to_utc)
                }
            }
            Value::Number(n) => n
                .as_i64()
                .or_else(|| n.as_u64().and_then(|u| i64::try_from(u).ok()))
                .and_then(unix_to_utc),
            _ => None,
        };
        if parsed.is_some() {
            return parsed;
        }
    }
    None
}

fn unix_to_utc(raw: i64) -> Option<DateTime<Utc>> {
    // Values this large are almost certainly milliseconds (e.g. JS Date.now()).
    let secs = if raw > 100_000_000_000 {
        raw / 1000
    } else {
        raw
    };
    DateTime::from_timestamp(secs, 0)
}

/// True when credentials have a known expiry within `window` (default 5 min)
/// of `now`, or already expired.
pub fn credentials_due(credentials: &Value, now: DateTime<Utc>, window: Duration) -> bool {
    match credential_expiry(credentials) {
        Some(expiry) => expiry <= now + window,
        None => false,
    }
}

pub fn needs_refresh(credentials: &Value, now: DateTime<Utc>) -> bool {
    credentials_due(credentials, now, Duration::seconds(REFRESH_WINDOW_SECS))
}

/// Call an adapter's refresh hook, validating any returned rotation before it
/// is handed to storage. Returns `None` when the provider needs no refresh.
pub async fn refresh_credentials_now<'a>(
    adapter: &'a dyn ChannelProviderAdapter,
    ctx: &'a mut ProviderContext<'a>,
) -> Result<Option<CredentialRotation>, ProviderError> {
    let rotation = adapter.refresh_credentials(ctx).await?;
    if let Some(rotation) = &rotation {
        validate_rotation(rotation)?;
    }
    Ok(rotation)
}

/// Lazy refresh hook for sends: only invokes the adapter when the manifest
/// advertises `token_refresh` and credentials are within the refresh window
/// of a known expiry (adapters may still refresh internally for JWT caches).
pub async fn refresh_if_due<'a>(
    adapter: &'a dyn ChannelProviderAdapter,
    ctx: &'a mut ProviderContext<'a>,
    now: DateTime<Utc>,
) -> Result<Option<CredentialRotation>, ProviderError> {
    if !adapter.manifest().capabilities.token_refresh {
        return Ok(None);
    }
    if !needs_refresh(ctx.credentials, now) {
        return Ok(None);
    }
    refresh_credentials_now(adapter, ctx).await
}

/// Expiry for a rotation, preferring the explicit field over `credentials`.
pub fn rotation_expiry(rotation: &CredentialRotation) -> Option<DateTime<Utc>> {
    rotation
        .expires_at
        .or_else(|| credential_expiry(&rotation.credentials))
}
