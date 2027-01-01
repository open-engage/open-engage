//! Provider-agnostic channel storage: connections (encrypted credentials),
//! routes/defaults, custom providers, send attempts, device connection
//! preference, scoped provider events/responses and environment bootstrap.
//!
//! Secret-safe DTOs never select `credentials_ciphertext`/`credentials_nonce`
//! and never return decrypted secrets. Environment credentials are resolved by
//! adapters at call time and are never copied into ciphertext.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use open_engage_domain::ChannelKind;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::{Result, StorageError};

pub const CHANNEL_CONNECTION_STATUSES: &[&str] =
    &["pending", "connected", "needs_attention", "disabled"];
pub const CREDENTIAL_SOURCES: &[&str] = &["database", "environment"];
pub const AUTH_TYPES: &[&str] = &[
    "oauth",
    "api_key",
    "token",
    "basic",
    "service_account",
    "none",
];
pub const HEALTH_STATUSES: &[&str] = &["unknown", "healthy", "degraded", "unhealthy"];
pub const TEST_STATUSES: &[&str] = &["passed", "failed", "skipped"];
pub const CUSTOM_PROVIDER_AUTH_TYPES: &[&str] = &["none", "bearer", "basic", "hmac"];
pub const CUSTOM_PROVIDER_STATUSES: &[&str] = &["active", "disabled"];
pub const SEND_ATTEMPT_STATUSES: &[&str] = &["started", "accepted", "failed", "ambiguous"];
pub const JOB_KIND_CHANNEL_REFRESH_TOKEN: &str = "channel.refresh_token";
pub const BUILTIN_IN_APP_PROVIDER_KEY: &str = "openengage_in_app";
pub const WEBHOOK_BRIDGE_PROVIDER_KEY: &str = "signed_webhook";
pub const ENV_CONNECTION_CREATED_BY: &str = "environment";

const CONNECTION_SAFE_SELECT: &str = "c.connection_id, c.channel, c.provider_key, c.name, c.status, \
    c.credential_source, c.auth_type, c.secret_version, c.public_config, \
    (c.credentials_ciphertext IS NOT NULL) AS has_credentials, \
    c.oauth_expires_at, c.oauth_scopes, c.last_tested_at, c.last_test_status, \
    c.last_test_error, c.last_test_latency_ms, c.health_status, c.health_detail, \
    c.last_healthy_at, c.last_failure_at, r.priority AS route_priority, \
    r.enabled AS route_enabled, r.is_default AS route_is_default, \
    c.created_by, c.created_at, c.updated_at";

const CONNECTION_FROM_JOIN: &str = "FROM delivery.channel_connections c \
    LEFT JOIN delivery.channel_routes r ON r.channel = c.channel AND r.connection_id = c.connection_id";

const ROUTE_SELECT: &str = "r.channel, r.connection_id, c.provider_key, c.name AS connection_name, \
    r.priority, r.is_default, r.enabled, r.created_at FROM delivery.channel_routes r \
    JOIN delivery.channel_connections c ON c.connection_id = r.connection_id";

// ---------------------------------------------------------------------------
// Secret-safe DTOs
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChannelConnection {
    pub connection_id: Uuid,
    pub channel: ChannelKind,
    pub provider_key: String,
    pub name: String,
    pub status: String,
    pub credential_source: String,
    pub auth_type: String,
    pub secret_version: i32,
    pub public_config: Value,
    pub has_credentials: bool,
    pub oauth_expires_at: Option<DateTime<Utc>>,
    pub oauth_scopes: Option<Vec<String>>,
    pub last_tested_at: Option<DateTime<Utc>>,
    pub last_test_status: Option<String>,
    pub last_test_error: Option<String>,
    pub last_test_latency_ms: Option<i32>,
    pub health_status: String,
    pub health_detail: String,
    pub last_healthy_at: Option<DateTime<Utc>>,
    pub last_failure_at: Option<DateTime<Utc>>,
    pub route_priority: Option<i32>,
    pub route_enabled: Option<bool>,
    pub route_is_default: bool,
    pub created_by: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl ChannelConnection {
    pub fn is_environment(&self) -> bool {
        self.credential_source == "environment"
    }

    pub fn is_enabled_default_route(&self) -> bool {
        self.route_is_default && self.route_enabled.unwrap_or(false)
    }
}

/// Runtime credentials loaded only for adapter dispatch. Environment
/// connections intentionally return `credentials: None`.
#[derive(Debug, Clone)]
pub struct ConnectionRuntimeConfig {
    pub connection_id: Uuid,
    pub channel: ChannelKind,
    pub provider_key: String,
    pub auth_type: String,
    pub credential_source: String,
    pub secret_version: i32,
    pub public_config: Value,
    pub credentials: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChannelRoute {
    pub channel: ChannelKind,
    pub connection_id: Uuid,
    pub provider_key: String,
    pub connection_name: String,
    pub priority: i32,
    pub is_default: bool,
    pub enabled: bool,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CustomProvider {
    pub provider_key: String,
    pub channel: ChannelKind,
    pub name: String,
    pub description: Option<String>,
    pub accent: Option<String>,
    pub initials: Option<String>,
    pub auth_type: String,
    pub config_schema: Value,
    pub request_template: Value,
    pub response_mapping: Value,
    pub callback_enabled: bool,
    pub capabilities: Value,
    pub status: String,
    pub created_by: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SendAttempt {
    pub attempt_id: Uuid,
    pub message_id: String,
    pub attempt_no: i32,
    pub connection_id: Option<Uuid>,
    pub provider_key: String,
    pub device_id: Option<Uuid>,
    pub status: String,
    pub provider_message_id: Option<String>,
    pub error_code: Option<String>,
    pub retryable: Option<bool>,
    pub created_at: DateTime<Utc>,
    pub finished_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WebhookBridgeSummary {
    pub active_destinations: i64,
    pub total_destinations: i64,
    pub tested_destinations: i64,
    pub passed_destinations: i64,
    pub last_tested_at: Option<DateTime<Utc>>,
    pub last_test_status: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChannelSummary {
    pub channel: ChannelKind,
    /// Connections that passed their last test and are healthy.
    pub connected: i64,
    pub pending: i64,
    pub needs_attention: i64,
    /// Saved/configured connections without a passing test.
    pub unverified: i64,
    pub total_connections: i64,
    pub configured: bool,
    /// True when the default/usable connection passed its last test and is
    /// healthy; for built-in in-app and tested webhook destinations this
    /// reflects built-in availability / destination test evidence.
    pub verified: bool,
    pub test_passed: bool,
    pub default_connection_id: Option<Uuid>,
    pub default_connection_name: Option<String>,
    pub default_provider_key: Option<String>,
    pub default_credential_source: Option<String>,
    pub default_last_test_status: Option<String>,
    pub default_last_tested_at: Option<DateTime<Utc>>,
    pub default_health_status: Option<String>,
    pub enabled_route_count: i64,
    pub fallback_count: i64,
    pub builtin: bool,
    pub builtin_status: Option<String>,
    pub default_is_environment: bool,
    pub webhook_bridge: Option<WebhookBridgeSummary>,
}

/// Summary over all five channels plus provider-channel totals (email, sms,
/// push, webhook; built-in in_app excluded).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChannelSummaryReport {
    pub channels: Vec<ChannelSummary>,
    pub provider_channels_total: i64,
    pub provider_channels_configured: i64,
    pub provider_channels_verified: i64,
}

// ---------------------------------------------------------------------------
// Inputs
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct NewChannelConnection {
    pub channel: ChannelKind,
    pub provider_key: String,
    pub name: String,
    pub status: Option<String>,
    pub auth_type: String,
    pub credentials: Value,
    pub public_config: Value,
    pub created_by: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct ChannelConnectionPatch {
    pub name: Option<String>,
    pub status: Option<String>,
    pub auth_type: Option<String>,
    pub credentials: Option<Value>,
    pub public_config: Option<Value>,
    pub oauth_expires_at: Option<DateTime<Utc>>,
    pub oauth_scopes: Option<Vec<String>>,
}

#[derive(Debug, Clone)]
pub struct NewCustomProvider {
    pub provider_key: String,
    pub channel: ChannelKind,
    pub name: String,
    pub description: Option<String>,
    pub accent: Option<String>,
    pub initials: Option<String>,
    pub auth_type: String,
    pub config_schema: Value,
    pub request_template: Value,
    pub response_mapping: Value,
    pub callback_enabled: bool,
    pub capabilities: Value,
    pub created_by: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct CustomProviderPatch {
    pub name: Option<String>,
    pub description: Option<String>,
    pub accent: Option<String>,
    pub initials: Option<String>,
    pub auth_type: Option<String>,
    pub config_schema: Option<Value>,
    pub request_template: Option<Value>,
    pub response_mapping: Option<Value>,
    pub callback_enabled: Option<bool>,
    pub capabilities: Option<Value>,
    pub status: Option<String>,
}

#[derive(Debug, Clone)]
pub struct NewSendAttempt {
    pub message_id: String,
    pub attempt_no: i32,
    pub connection_id: Option<Uuid>,
    pub provider_key: String,
    pub device_id: Option<Uuid>,
    pub status: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct BackfillReport {
    pub provider_events: u64,
    pub provider_responses: u64,
    pub send_ledger: u64,
}

// ---------------------------------------------------------------------------
// Validation + public-config filtering
// ---------------------------------------------------------------------------

fn validate_enum(field: &str, value: &str, allowed: &[&str]) -> Result<()> {
    if allowed.contains(&value) {
        Ok(())
    } else {
        Err(StorageError::Invalid(format!(
            "invalid {field} '{value}': expected one of {}",
            allowed.join(", ")
        )))
    }
}

fn validate_provider_key(provider_key: &str) -> Result<()> {
    let bytes = provider_key.as_bytes();
    let valid = (2..=64).contains(&bytes.len())
        && bytes[0].is_ascii_lowercase()
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_');
    if valid {
        Ok(())
    } else {
        Err(StorageError::Invalid(
            "provider_key must match ^[a-z][a-z0-9_]{1,63}$".to_string(),
        ))
    }
}

fn validate_custom_provider_key(provider_key: &str) -> Result<()> {
    let Some(rest) = provider_key.strip_prefix("custom_") else {
        return Err(StorageError::Invalid(
            "custom provider_key must start with custom_".to_string(),
        ));
    };
    let bytes = rest.as_bytes();
    let valid = (2..=48).contains(&bytes.len())
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_');
    if valid {
        Ok(())
    } else {
        Err(StorageError::Invalid(
            "custom provider_key must match ^custom_[a-z0-9_]{2,48}$".to_string(),
        ))
    }
}

fn validate_name(field: &str, value: &str, max: usize) -> Result<()> {
    let len = value.chars().count();
    if (1..=max).contains(&len) {
        Ok(())
    } else {
        Err(StorageError::Invalid(format!(
            "{field} length must be between 1 and {max}"
        )))
    }
}

fn validate_object(field: &str, value: &Value) -> Result<()> {
    if value.is_object() {
        Ok(())
    } else {
        Err(StorageError::Invalid(format!(
            "{field} must be a JSON object"
        )))
    }
}

fn validate_array(field: &str, value: &Value) -> Result<()> {
    if value.is_array() {
        Ok(())
    } else {
        Err(StorageError::Invalid(format!(
            "{field} must be a JSON array"
        )))
    }
}

fn is_secret_field(key: &str) -> bool {
    let normalized = key.to_ascii_lowercase().replace('-', "_");
    let normalized = normalized.trim();
    // Public provider identifiers/URIs are safe; only credential material is
    // rejected from public_config.
    const PUBLIC_KEYS: &[&str] = &[
        "token_uri",
        "key_id",
        "team_id",
        "bundle_id",
        "project_id",
        "client_email",
    ];
    if PUBLIC_KEYS.contains(&normalized) {
        return false;
    }
    const NEEDLES: &[&str] = &[
        "secret",
        "password",
        "token",
        "private_key",
        "api_key",
        "access_key",
        "credential",
        "authorization",
    ];
    NEEDLES.iter().any(|needle| normalized.contains(needle)) || normalized.ends_with("_key")
}

/// Remove secret-like keys from a public config value (defense in depth).
pub fn strip_secret_fields(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut out = Map::new();
            for (key, val) in map {
                if !is_secret_field(key) {
                    out.insert(key.clone(), strip_secret_fields(val));
                }
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.iter().map(strip_secret_fields).collect()),
        other => other.clone(),
    }
}

/// Reject secret-like keys anywhere in a public config value.
pub fn validate_public_config(value: &Value) -> Result<()> {
    validate_object("public_config", value)?;
    fn inspect(value: &Value, path: &str) -> Result<()> {
        match value {
            Value::Object(map) => {
                for (key, val) in map {
                    let child = if path.is_empty() {
                        key.clone()
                    } else {
                        format!("{path}.{key}")
                    };
                    if is_secret_field(key) {
                        return Err(StorageError::Invalid(format!(
                            "public_config must not contain secret-like field '{child}'"
                        )));
                    }
                    inspect(val, &child)?;
                }
                Ok(())
            }
            Value::Array(items) => {
                for (index, item) in items.iter().enumerate() {
                    inspect(item, &format!("{path}[{index}]"))?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }
    inspect(value, "")
}

// ---------------------------------------------------------------------------
// Credential encryption (AES-256-GCM, compatible with engine encrypt_secret)
// ---------------------------------------------------------------------------

fn derived_key(master_key: &[u8], info: &str) -> Result<[u8; 32]> {
    use hmac::{Hmac, KeyInit, Mac};
    use sha2::Sha256;
    let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(master_key)
        .map_err(|_| StorageError::Invalid("invalid master key".to_string()))?;
    mac.update(info.as_bytes());
    let out = mac.finalize().into_bytes();
    let mut key = [0u8; 32];
    let Some(head) = out.get(..32) else {
        return Err(StorageError::Invalid("invalid master key".to_string()));
    };
    key.copy_from_slice(head);
    Ok(key)
}

/// Encrypt a JSON credentials document. Uses the same derived key context as
/// the existing AES-GCM secret helpers so connectors can decrypt with the
/// shared master key.
pub fn encrypt_connection_credentials(
    master_key: &[u8],
    credentials: &Value,
) -> Result<(Vec<u8>, Vec<u8>)> {
    use aes_gcm::aead::{Aead, KeyInit};
    use aes_gcm::{Aes256Gcm, Nonce};
    let key = derived_key(master_key, "openengage:v1:destination-secret")?;
    let cipher = Aes256Gcm::new_from_slice(&key)
        .map_err(|_| StorageError::Invalid("invalid master key".to_string()))?;
    let mut nonce_bytes = [0u8; 12];
    rand::RngCore::fill_bytes(&mut rand::thread_rng(), &mut nonce_bytes);
    let plaintext = serde_json::to_vec(credentials)
        .map_err(|err| StorageError::Invalid(format!("invalid credentials json: {err}")))?;
    let ciphertext = cipher
        .encrypt(&Nonce::from(nonce_bytes), plaintext.as_slice())
        .map_err(|_| StorageError::Invalid("credential encryption failed".to_string()))?;
    Ok((ciphertext, nonce_bytes.to_vec()))
}

fn secret_undecryptable() -> StorageError {
    StorageError::Invalid("secret undecryptable".to_string())
}

/// Decrypt a stored credentials document; wrong key or tampered ciphertext
/// returns an error without panicking.
pub fn decrypt_connection_credentials(
    master_key: &[u8],
    ciphertext: &[u8],
    nonce: &[u8],
) -> Result<Value> {
    use aes_gcm::aead::{Aead, KeyInit};
    use aes_gcm::{Aes256Gcm, Nonce};
    if nonce.len() != 12 || ciphertext.is_empty() {
        return Err(secret_undecryptable());
    }
    let key = derived_key(master_key, "openengage:v1:destination-secret")?;
    let cipher = Aes256Gcm::new_from_slice(&key).map_err(|_| secret_undecryptable())?;
    let nonce_arr: [u8; 12] = nonce.try_into().map_err(|_| secret_undecryptable())?;
    let plaintext = cipher
        .decrypt(&Nonce::from(nonce_arr), ciphertext)
        .map_err(|_| secret_undecryptable())?;
    serde_json::from_slice(&plaintext).map_err(|_| secret_undecryptable())
}

fn map_unique_conflict(err: sqlx::Error, message: &str) -> StorageError {
    if err
        .as_database_error()
        .is_some_and(|db| db.is_unique_violation())
    {
        StorageError::Conflict(message.to_string())
    } else {
        StorageError::Db(err)
    }
}

fn parse_row_channel(row: &sqlx::postgres::PgRow) -> Result<ChannelKind> {
    let raw: String = row.try_get("channel")?;
    ChannelKind::parse(&raw)
        .ok_or_else(|| StorageError::Invalid(format!("invalid stored channel '{raw}'")))
}

fn connection_from(row: &sqlx::postgres::PgRow) -> Result<ChannelConnection> {
    Ok(ChannelConnection {
        connection_id: row.try_get("connection_id")?,
        channel: parse_row_channel(row)?,
        provider_key: row.try_get("provider_key")?,
        name: row.try_get("name")?,
        status: row.try_get("status")?,
        credential_source: row.try_get("credential_source")?,
        auth_type: row.try_get("auth_type")?,
        secret_version: row.try_get("secret_version")?,
        public_config: row.try_get("public_config")?,
        has_credentials: row.try_get("has_credentials")?,
        oauth_expires_at: row.try_get("oauth_expires_at")?,
        oauth_scopes: row.try_get("oauth_scopes")?,
        last_tested_at: row.try_get("last_tested_at")?,
        last_test_status: row.try_get("last_test_status")?,
        last_test_error: row.try_get("last_test_error")?,
        last_test_latency_ms: row.try_get("last_test_latency_ms")?,
        health_status: row.try_get("health_status")?,
        health_detail: row.try_get("health_detail")?,
        last_healthy_at: row.try_get("last_healthy_at")?,
        last_failure_at: row.try_get("last_failure_at")?,
        route_priority: row.try_get("route_priority")?,
        route_enabled: row.try_get("route_enabled")?,
        route_is_default: row
            .try_get::<Option<bool>, _>("route_is_default")?
            .unwrap_or(false),
        created_by: row.try_get("created_by")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

fn route_from(row: &sqlx::postgres::PgRow) -> Result<ChannelRoute> {
    Ok(ChannelRoute {
        channel: parse_row_channel(row)?,
        connection_id: row.try_get("connection_id")?,
        provider_key: row.try_get("provider_key")?,
        connection_name: row.try_get("connection_name")?,
        priority: row.try_get("priority")?,
        is_default: row.try_get("is_default")?,
        enabled: row.try_get("enabled")?,
        created_at: row.try_get("created_at")?,
    })
}

// ---------------------------------------------------------------------------
// Channel connection CRUD
// ---------------------------------------------------------------------------

pub async fn create_channel_connection(
    pool: &PgPool,
    master_key: &[u8],
    input: &NewChannelConnection,
) -> Result<ChannelConnection> {
    validate_provider_key(&input.provider_key)?;
    validate_name("name", &input.name, 200)?;
    validate_enum("auth_type", &input.auth_type, AUTH_TYPES)?;
    if let Some(status) = &input.status {
        validate_enum("status", status, CHANNEL_CONNECTION_STATUSES)?;
    }
    validate_public_config(&input.public_config)?;
    if !input.credentials.is_object() {
        return Err(StorageError::Invalid(
            "credentials must be a JSON object".to_string(),
        ));
    }
    let (ciphertext, nonce) = encrypt_connection_credentials(master_key, &input.credentials)?;
    let status = input.status.as_deref().unwrap_or("pending");
    let row = sqlx::query(
        "INSERT INTO delivery.channel_connections \
         (channel, provider_key, name, status, credential_source, auth_type, \
          credentials_ciphertext, credentials_nonce, public_config, created_by) \
         VALUES ($1,$2,$3,$4,'database',$5,$6,$7,$8,$9) \
         RETURNING connection_id",
    )
    .bind(input.channel.as_str())
    .bind(&input.provider_key)
    .bind(&input.name)
    .bind(status)
    .bind(&input.auth_type)
    .bind(&ciphertext)
    .bind(&nonce)
    .bind(&input.public_config)
    .bind(input.created_by.as_deref())
    .fetch_one(pool)
    .await
    .map_err(|err| map_unique_conflict(err, "channel connection already exists"))?;
    let connection_id: Uuid = row.try_get("connection_id")?;
    get_channel_connection(pool, connection_id)
        .await?
        .ok_or_else(|| StorageError::NotFound("channel connection not found".to_string()))
}

pub async fn count_channel_connections(pool: &PgPool, channel: &str) -> Result<i64> {
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM delivery.channel_connections WHERE channel = $1")
            .bind(channel)
            .fetch_one(pool)
            .await?;
    Ok(count)
}

pub async fn legacy_environment_connection_id(
    conn: &mut sqlx::PgConnection,
    channel: &str,
    provider: &str,
) -> Result<Option<Uuid>> {
    let id: Option<Uuid> = sqlx::query_scalar(
        "SELECT connection_id FROM delivery.channel_connections \
         WHERE credential_source = 'environment' AND channel = $1 AND provider_key = $2 \
         ORDER BY created_at, connection_id LIMIT 1",
    )
    .bind(channel)
    .bind(provider)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(id)
}

pub async fn list_channel_connections(
    pool: &PgPool,
    channel: Option<ChannelKind>,
) -> Result<Vec<ChannelConnection>> {
    let rows = sqlx::query(&format!(
        "SELECT {CONNECTION_SAFE_SELECT} {CONNECTION_FROM_JOIN} \
         WHERE ($1::text IS NULL OR c.channel = $1) \
         ORDER BY array_position(ARRAY['email','sms','push','in_app','webhook']::text[], c.channel), \
                  c.created_at, c.connection_id"
    ))
    .bind(channel.map(ChannelKind::as_str))
    .fetch_all(pool)
    .await?;
    rows.iter().map(connection_from).collect()
}

pub async fn get_channel_connection(
    pool: &PgPool,
    connection_id: Uuid,
) -> Result<Option<ChannelConnection>> {
    let row = sqlx::query(&format!(
        "SELECT {CONNECTION_SAFE_SELECT} {CONNECTION_FROM_JOIN} WHERE c.connection_id = $1"
    ))
    .bind(connection_id)
    .fetch_optional(pool)
    .await?;
    row.as_ref().map(connection_from).transpose()
}

pub async fn update_channel_connection(
    pool: &PgPool,
    master_key: &[u8],
    connection_id: Uuid,
    patch: &ChannelConnectionPatch,
) -> Result<ChannelConnection> {
    if let Some(name) = &patch.name {
        validate_name("name", name, 200)?;
    }
    if let Some(status) = &patch.status {
        validate_enum("status", status, CHANNEL_CONNECTION_STATUSES)?;
    }
    if let Some(auth_type) = &patch.auth_type {
        validate_enum("auth_type", auth_type, AUTH_TYPES)?;
    }
    if let Some(public_config) = &patch.public_config {
        validate_public_config(public_config)?;
    }
    if let Some(credentials) = &patch.credentials {
        if !credentials.is_object() {
            return Err(StorageError::Invalid(
                "credentials must be a JSON object".to_string(),
            ));
        }
    }
    let mut tx = pool.begin().await?;
    let source: Option<String> = sqlx::query_scalar(
        "SELECT credential_source FROM delivery.channel_connections WHERE connection_id = $1 FOR UPDATE",
    )
    .bind(connection_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(source) = source else {
        return Err(StorageError::NotFound(
            "channel connection not found".to_string(),
        ));
    };
    if source == "environment" {
        return Err(StorageError::Invalid(
            "environment-managed connection is read-only".to_string(),
        ));
    }
    let encrypted = match &patch.credentials {
        Some(credentials) => Some(encrypt_connection_credentials(master_key, credentials)?),
        None => None,
    };
    let rotating = encrypted.is_some();
    let (ciphertext, nonce) = match encrypted {
        Some((ciphertext, nonce)) => (Some(ciphertext), Some(nonce)),
        None => (None, None),
    };
    sqlx::query(
        "UPDATE delivery.channel_connections SET \
           name = COALESCE($2, name), \
           status = COALESCE($3, status), \
           auth_type = COALESCE($4, auth_type), \
           public_config = COALESCE($5::jsonb, public_config), \
           credentials_ciphertext = CASE WHEN $6::boolean THEN $7 ELSE credentials_ciphertext END, \
           credentials_nonce = CASE WHEN $6::boolean THEN $8 ELSE credentials_nonce END, \
           secret_version = CASE WHEN $6::boolean THEN secret_version + 1 ELSE secret_version END, \
           last_tested_at = CASE WHEN $6::boolean THEN NULL ELSE last_tested_at END, \
           last_test_status = CASE WHEN $6::boolean THEN NULL ELSE last_test_status END, \
           last_test_error = CASE WHEN $6::boolean THEN NULL ELSE last_test_error END, \
           last_test_latency_ms = CASE WHEN $6::boolean THEN NULL ELSE last_test_latency_ms END, \
           health_status = CASE WHEN $6::boolean THEN 'unknown' ELSE health_status END, \
           health_detail = CASE WHEN $6::boolean THEN '' ELSE health_detail END, \
           last_healthy_at = CASE WHEN $6::boolean THEN NULL ELSE last_healthy_at END, \
           last_failure_at = CASE WHEN $6::boolean THEN NULL ELSE last_failure_at END, \
           oauth_expires_at = COALESCE($9, oauth_expires_at), \
           oauth_scopes = COALESCE($10, oauth_scopes), \
           updated_at = clock_timestamp() \
         WHERE connection_id = $1",
    )
    .bind(connection_id)
    .bind(patch.name.as_deref())
    .bind(patch.status.as_deref())
    .bind(patch.auth_type.as_deref())
    .bind(patch.public_config.as_ref())
    .bind(rotating)
    .bind(ciphertext.as_deref())
    .bind(nonce.as_deref())
    .bind(patch.oauth_expires_at)
    .bind(patch.oauth_scopes.as_deref())
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    get_channel_connection(pool, connection_id)
        .await?
        .ok_or_else(|| StorageError::NotFound("channel connection not found".to_string()))
}

pub async fn delete_channel_connection(pool: &PgPool, connection_id: Uuid) -> Result<bool> {
    let source: Option<String> = sqlx::query_scalar(
        "SELECT credential_source FROM delivery.channel_connections WHERE connection_id = $1",
    )
    .bind(connection_id)
    .fetch_optional(pool)
    .await?;
    let Some(source) = source else {
        return Ok(false);
    };
    if source == "environment" {
        return Err(StorageError::Invalid(
            "environment-managed connection is read-only".to_string(),
        ));
    }
    let res = sqlx::query("DELETE FROM delivery.channel_connections WHERE connection_id = $1")
        .bind(connection_id)
        .execute(pool)
        .await?;
    Ok(res.rows_affected() == 1)
}

pub async fn load_channel_connection_runtime_config(
    pool: &PgPool,
    master_key: &[u8],
    connection_id: Uuid,
) -> Result<ConnectionRuntimeConfig> {
    let row = sqlx::query(
        "SELECT channel, provider_key, auth_type, credential_source, secret_version, \
                public_config, credentials_ciphertext, credentials_nonce \
         FROM delivery.channel_connections WHERE connection_id = $1",
    )
    .bind(connection_id)
    .fetch_optional(pool)
    .await?
    .ok_or_else(|| StorageError::NotFound("channel connection not found".to_string()))?;
    let channel_raw: String = row.try_get("channel")?;
    let channel = ChannelKind::parse(&channel_raw)
        .ok_or_else(|| StorageError::Invalid(format!("invalid stored channel '{channel_raw}'")))?;
    let credential_source: String = row.try_get("credential_source")?;
    let credentials = if credential_source == "database" {
        let ciphertext: Option<Vec<u8>> = row.try_get("credentials_ciphertext")?;
        let nonce: Option<Vec<u8>> = row.try_get("credentials_nonce")?;
        match (ciphertext, nonce) {
            (Some(ciphertext), Some(nonce)) => Some(decrypt_connection_credentials(
                master_key,
                &ciphertext,
                &nonce,
            )?),
            _ => return Err(secret_undecryptable()),
        }
    } else {
        None
    };
    Ok(ConnectionRuntimeConfig {
        connection_id,
        channel,
        provider_key: row.try_get("provider_key")?,
        auth_type: row.try_get("auth_type")?,
        credential_source,
        secret_version: row.try_get("secret_version")?,
        public_config: row.try_get("public_config")?,
        credentials,
    })
}

pub async fn record_channel_connection_test(
    pool: &PgPool,
    connection_id: Uuid,
    passed: bool,
    test_error: Option<&str>,
    latency_ms: Option<i32>,
) -> Result<ChannelConnection> {
    let status = if passed { "passed" } else { "failed" };
    let row = sqlx::query(
        "UPDATE delivery.channel_connections SET \
           last_tested_at = clock_timestamp(), \
           last_test_status = $2, \
           last_test_error = $3, \
           last_test_latency_ms = $4, \
           health_status = CASE WHEN $2 = 'passed' THEN 'healthy' ELSE 'unhealthy' END, \
           health_detail = COALESCE($3, ''), \
           last_healthy_at = CASE WHEN $2 = 'passed' THEN clock_timestamp() ELSE last_healthy_at END, \
           last_failure_at = CASE WHEN $2 = 'failed' THEN clock_timestamp() ELSE last_failure_at END, \
           status = CASE WHEN status = 'disabled' THEN status \
                         WHEN $2 = 'passed' THEN 'connected' ELSE 'needs_attention' END, \
           updated_at = clock_timestamp() \
         WHERE connection_id = $1 RETURNING connection_id",
    )
    .bind(connection_id)
    .bind(status)
    .bind(test_error)
    .bind(latency_ms)
    .fetch_optional(pool)
    .await?;
    if row.is_none() {
        return Err(StorageError::NotFound(
            "channel connection not found".to_string(),
        ));
    }
    get_channel_connection(pool, connection_id)
        .await?
        .ok_or_else(|| StorageError::NotFound("channel connection not found".to_string()))
}

pub async fn update_channel_connection_health(
    pool: &PgPool,
    connection_id: Uuid,
    health_status: &str,
    health_detail: &str,
    healthy_at: Option<DateTime<Utc>>,
    failure_at: Option<DateTime<Utc>>,
) -> Result<ChannelConnection> {
    validate_enum("health_status", health_status, HEALTH_STATUSES)?;
    let row = sqlx::query(
        "UPDATE delivery.channel_connections SET \
           health_status = $2, health_detail = $3, \
           last_healthy_at = COALESCE($4, last_healthy_at), \
           last_failure_at = COALESCE($5, last_failure_at), \
           updated_at = clock_timestamp() \
         WHERE connection_id = $1 RETURNING connection_id",
    )
    .bind(connection_id)
    .bind(health_status)
    .bind(health_detail)
    .bind(healthy_at)
    .bind(failure_at)
    .fetch_optional(pool)
    .await?;
    if row.is_none() {
        return Err(StorageError::NotFound(
            "channel connection not found".to_string(),
        ));
    }
    get_channel_connection(pool, connection_id)
        .await?
        .ok_or_else(|| StorageError::NotFound("channel connection not found".to_string()))
}

/// Connections whose OAuth/token expiry is at or before `refresh_before`.
/// W3's refresh worker claims these and enqueues `channel.refresh_token`.
pub async fn list_connections_due_for_token_refresh(
    pool: &PgPool,
    refresh_before: DateTime<Utc>,
    limit: i64,
) -> Result<Vec<ChannelConnection>> {
    if limit < 1 {
        return Err(StorageError::Invalid("limit must be positive".to_string()));
    }
    let rows = sqlx::query(&format!(
        "SELECT {CONNECTION_SAFE_SELECT} {CONNECTION_FROM_JOIN} \
         WHERE c.credential_source = 'database' AND c.status <> 'disabled' \
           AND c.oauth_expires_at IS NOT NULL AND c.oauth_expires_at <= $1 \
         ORDER BY c.oauth_expires_at ASC, c.connection_id ASC LIMIT $2"
    ))
    .bind(refresh_before)
    .bind(limit)
    .fetch_all(pool)
    .await?;
    rows.iter().map(connection_from).collect()
}

pub async fn update_channel_connection_oauth(
    pool: &PgPool,
    master_key: &[u8],
    connection_id: Uuid,
    credentials: &Value,
    expires_at: DateTime<Utc>,
    scopes: Option<&[String]>,
) -> Result<ChannelConnection> {
    if !credentials.is_object() {
        return Err(StorageError::Invalid(
            "credentials must be a JSON object".to_string(),
        ));
    }
    let (ciphertext, nonce) = encrypt_connection_credentials(master_key, credentials)?;
    let row = sqlx::query(
        "UPDATE delivery.channel_connections SET \
           credentials_ciphertext = $2, credentials_nonce = $3, \
           secret_version = secret_version + 1, \
           oauth_expires_at = $4, oauth_scopes = COALESCE($5, oauth_scopes), \
           updated_at = clock_timestamp() \
         WHERE connection_id = $1 AND credential_source = 'database' \
         RETURNING connection_id",
    )
    .bind(connection_id)
    .bind(&ciphertext)
    .bind(&nonce)
    .bind(expires_at)
    .bind(scopes)
    .fetch_optional(pool)
    .await?;
    if row.is_none() {
        return Err(StorageError::NotFound(
            "channel connection not found".to_string(),
        ));
    }
    get_channel_connection(pool, connection_id)
        .await?
        .ok_or_else(|| StorageError::NotFound("channel connection not found".to_string()))
}

// ---------------------------------------------------------------------------
// Channel routes (atomic defaults + ordered fallback)
// ---------------------------------------------------------------------------

pub async fn list_channel_routes(
    pool: &PgPool,
    channel: Option<ChannelKind>,
) -> Result<Vec<ChannelRoute>> {
    let rows = sqlx::query(&format!(
        "SELECT {ROUTE_SELECT} WHERE ($1::text IS NULL OR r.channel = $1) \
         ORDER BY array_position(ARRAY['email','sms','push','in_app','webhook']::text[], r.channel), \
                  r.is_default DESC, r.priority ASC, r.connection_id ASC"
    ))
    .bind(channel.map(ChannelKind::as_str))
    .fetch_all(pool)
    .await?;
    rows.iter().map(route_from).collect()
}

async fn get_route_in_tx(
    conn: &mut sqlx::PgConnection,
    channel: ChannelKind,
    connection_id: Uuid,
) -> Result<Option<ChannelRoute>> {
    let row = sqlx::query(&format!(
        "SELECT {ROUTE_SELECT} WHERE r.channel = $1 AND r.connection_id = $2"
    ))
    .bind(channel.as_str())
    .bind(connection_id)
    .fetch_optional(&mut *conn)
    .await?;
    row.as_ref().map(route_from).transpose()
}

async fn validate_connection_channel_in_tx(
    conn: &mut sqlx::PgConnection,
    channel: ChannelKind,
    connection_id: Uuid,
) -> Result<()> {
    let existing: Option<String> = sqlx::query_scalar(
        "SELECT channel FROM delivery.channel_connections WHERE connection_id = $1 FOR UPDATE",
    )
    .bind(connection_id)
    .fetch_optional(&mut *conn)
    .await?;
    match existing {
        None => Err(StorageError::NotFound(format!(
            "channel connection {connection_id} not found"
        ))),
        Some(found) if found != channel.as_str() => Err(StorageError::Invalid(format!(
            "connection {connection_id} belongs to channel '{found}', not '{}'",
            channel.as_str()
        ))),
        Some(_) => Ok(()),
    }
}

pub async fn add_channel_route(
    pool: &PgPool,
    channel: ChannelKind,
    connection_id: Uuid,
    priority: i32,
    is_default: bool,
) -> Result<ChannelRoute> {
    if priority < 0 {
        return Err(StorageError::Invalid(
            "priority must be non-negative".to_string(),
        ));
    }
    let mut tx = pool.begin().await?;
    validate_connection_channel_in_tx(&mut tx, channel, connection_id).await?;
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM delivery.channel_routes \
         WHERE channel = $1 AND connection_id = $2)",
    )
    .bind(channel.as_str())
    .bind(connection_id)
    .fetch_one(&mut *tx)
    .await?;
    if exists {
        return Err(StorageError::Conflict(
            "channel route already exists".to_string(),
        ));
    }
    if is_default {
        sqlx::query(
            "UPDATE delivery.channel_routes SET is_default = false \
             WHERE channel = $1 AND is_default",
        )
        .bind(channel.as_str())
        .execute(&mut *tx)
        .await?;
    }
    sqlx::query(
        "INSERT INTO delivery.channel_routes (channel, connection_id, priority, is_default, enabled) \
         VALUES ($1,$2,$3,$4,true)",
    )
    .bind(channel.as_str())
    .bind(connection_id)
    .bind(priority)
    .bind(is_default)
    .execute(&mut *tx)
    .await
    .map_err(|err| map_unique_conflict(err, "channel route already exists"))?;
    let route = get_route_in_tx(&mut tx, channel, connection_id)
        .await?
        .ok_or_else(|| StorageError::NotFound("channel route not found".to_string()))?;
    tx.commit().await?;
    Ok(route)
}

pub async fn update_channel_route(
    pool: &PgPool,
    channel: ChannelKind,
    connection_id: Uuid,
    priority: Option<i32>,
    is_default: Option<bool>,
    enabled: Option<bool>,
) -> Result<ChannelRoute> {
    if priority.is_some_and(|p| p < 0) {
        return Err(StorageError::Invalid(
            "priority must be non-negative".to_string(),
        ));
    }
    let mut tx = pool.begin().await?;
    let current = sqlx::query(
        "SELECT priority, is_default, enabled FROM delivery.channel_routes \
         WHERE channel = $1 AND connection_id = $2 FOR UPDATE",
    )
    .bind(channel.as_str())
    .bind(connection_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(current) = current else {
        return Err(StorageError::NotFound(
            "channel route not found".to_string(),
        ));
    };
    let current_priority: i32 = current.try_get("priority")?;
    let current_default: bool = current.try_get("is_default")?;
    let current_enabled: bool = current.try_get("enabled")?;
    let new_enabled = enabled.unwrap_or(current_enabled);
    let requested_default = is_default.unwrap_or(current_default);
    if is_default == Some(true) && !new_enabled {
        return Err(StorageError::Invalid(
            "cannot make a disabled route the default".to_string(),
        ));
    }
    let new_default = requested_default && new_enabled;
    let new_priority = priority.unwrap_or(current_priority);
    if new_default {
        sqlx::query(
            "UPDATE delivery.channel_routes SET is_default = false \
             WHERE channel = $1 AND connection_id <> $2 AND is_default",
        )
        .bind(channel.as_str())
        .bind(connection_id)
        .execute(&mut *tx)
        .await?;
    }
    sqlx::query(
        "UPDATE delivery.channel_routes SET priority = $3, enabled = $4, is_default = $5 \
         WHERE channel = $1 AND connection_id = $2",
    )
    .bind(channel.as_str())
    .bind(connection_id)
    .bind(new_priority)
    .bind(new_enabled)
    .bind(new_default)
    .execute(&mut *tx)
    .await?;
    let route = get_route_in_tx(&mut tx, channel, connection_id)
        .await?
        .ok_or_else(|| StorageError::NotFound("channel route not found".to_string()))?;
    tx.commit().await?;
    Ok(route)
}

pub async fn set_default_channel_route(
    pool: &PgPool,
    channel: ChannelKind,
    connection_id: Uuid,
) -> Result<ChannelRoute> {
    update_channel_route(pool, channel, connection_id, None, Some(true), Some(true)).await
}

pub async fn remove_channel_route(
    pool: &PgPool,
    channel: ChannelKind,
    connection_id: Uuid,
) -> Result<bool> {
    let res = sqlx::query(
        "DELETE FROM delivery.channel_routes WHERE channel = $1 AND connection_id = $2",
    )
    .bind(channel.as_str())
    .bind(connection_id)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() == 1)
}

/// Atomically replace a channel's route set with one default (optional) and
/// ordered fallbacks. Duplicate or cross-channel connection ids are rejected.
pub async fn replace_channel_routes(
    pool: &PgPool,
    channel: ChannelKind,
    default_connection_id: Option<Uuid>,
    fallback_connection_ids: &[Uuid],
) -> Result<Vec<ChannelRoute>> {
    let mut seen = HashSet::new();
    if let Some(id) = default_connection_id {
        if !seen.insert(id) {
            return Err(StorageError::Invalid(
                "duplicate connection in route list".to_string(),
            ));
        }
    }
    for id in fallback_connection_ids {
        if !seen.insert(*id) {
            return Err(StorageError::Invalid(
                "duplicate connection in route list".to_string(),
            ));
        }
    }
    let mut tx = pool.begin().await?;
    for id in &seen {
        validate_connection_channel_in_tx(&mut tx, channel, *id).await?;
    }
    sqlx::query("DELETE FROM delivery.channel_routes WHERE channel = $1")
        .bind(channel.as_str())
        .execute(&mut *tx)
        .await?;
    if let Some(default_id) = default_connection_id {
        sqlx::query(
            "INSERT INTO delivery.channel_routes \
             (channel, connection_id, priority, is_default, enabled) \
             VALUES ($1,$2,0,true,true)",
        )
        .bind(channel.as_str())
        .bind(default_id)
        .execute(&mut *tx)
        .await?;
    }
    for (index, connection_id) in fallback_connection_ids.iter().enumerate() {
        let priority = i32::try_from(index + 1)
            .ok()
            .and_then(|n| n.checked_mul(10))
            .ok_or_else(|| StorageError::Invalid("too many fallback routes".to_string()))?;
        sqlx::query(
            "INSERT INTO delivery.channel_routes \
             (channel, connection_id, priority, is_default, enabled) \
             VALUES ($1,$2,$3,false,true)",
        )
        .bind(channel.as_str())
        .bind(connection_id)
        .bind(priority)
        .execute(&mut *tx)
        .await?;
    }
    let rows = sqlx::query(&format!(
        "SELECT {ROUTE_SELECT} WHERE r.channel = $1 \
         ORDER BY r.is_default DESC, r.priority ASC, r.connection_id ASC"
    ))
    .bind(channel.as_str())
    .fetch_all(&mut *tx)
    .await?;
    let routes: Vec<ChannelRoute> = rows.iter().map(route_from).collect::<Result<_>>()?;
    tx.commit().await?;
    Ok(routes)
}

// ---------------------------------------------------------------------------
// Custom providers
// ---------------------------------------------------------------------------

fn custom_provider_from(row: &sqlx::postgres::PgRow) -> Result<CustomProvider> {
    Ok(CustomProvider {
        provider_key: row.try_get("provider_key")?,
        channel: parse_row_channel(row)?,
        name: row.try_get("name")?,
        description: row.try_get("description")?,
        accent: row.try_get("accent")?,
        initials: row.try_get("initials")?,
        auth_type: row.try_get("auth_type")?,
        config_schema: row.try_get("config_schema")?,
        request_template: row.try_get("request_template")?,
        response_mapping: row.try_get("response_mapping")?,
        callback_enabled: row.try_get("callback_enabled")?,
        capabilities: row.try_get("capabilities")?,
        status: row.try_get("status")?,
        created_by: row.try_get("created_by")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

fn validate_custom_channel(channel: ChannelKind) -> Result<()> {
    if channel == ChannelKind::InApp {
        Err(StorageError::Invalid(
            "custom providers are not supported for the in_app channel".to_string(),
        ))
    } else {
        Ok(())
    }
}

pub async fn create_custom_provider(
    pool: &PgPool,
    input: &NewCustomProvider,
) -> Result<CustomProvider> {
    validate_custom_provider_key(&input.provider_key)?;
    validate_custom_channel(input.channel)?;
    validate_name("name", &input.name, 120)?;
    validate_enum("auth_type", &input.auth_type, CUSTOM_PROVIDER_AUTH_TYPES)?;
    validate_array("config_schema", &input.config_schema)?;
    validate_object("request_template", &input.request_template)?;
    validate_object("response_mapping", &input.response_mapping)?;
    validate_object("capabilities", &input.capabilities)?;
    if let Some(initials) = &input.initials {
        if initials.chars().count() > 4 {
            return Err(StorageError::Invalid(
                "initials must be at most 4 characters".to_string(),
            ));
        }
    }
    sqlx::query(
        "INSERT INTO delivery.custom_providers \
         (provider_key, channel, name, description, accent, initials, auth_type, \
          config_schema, request_template, response_mapping, callback_enabled, \
          capabilities, created_by) \
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)",
    )
    .bind(&input.provider_key)
    .bind(input.channel.as_str())
    .bind(&input.name)
    .bind(input.description.as_deref())
    .bind(input.accent.as_deref())
    .bind(input.initials.as_deref())
    .bind(&input.auth_type)
    .bind(&input.config_schema)
    .bind(&input.request_template)
    .bind(&input.response_mapping)
    .bind(input.callback_enabled)
    .bind(&input.capabilities)
    .bind(input.created_by.as_deref())
    .execute(pool)
    .await
    .map_err(|err| map_unique_conflict(err, "custom provider already exists"))?;
    get_custom_provider(pool, &input.provider_key)
        .await?
        .ok_or_else(|| StorageError::NotFound("custom provider not found".to_string()))
}

pub async fn list_custom_providers(pool: &PgPool) -> Result<Vec<CustomProvider>> {
    let rows = sqlx::query(
        "SELECT provider_key, channel, name, description, accent, initials, auth_type, \
                config_schema, request_template, response_mapping, callback_enabled, \
                capabilities, status, created_by, created_at, updated_at \
         FROM delivery.custom_providers ORDER BY created_at, provider_key",
    )
    .fetch_all(pool)
    .await?;
    rows.iter().map(custom_provider_from).collect()
}

pub async fn get_custom_provider(
    pool: &PgPool,
    provider_key: &str,
) -> Result<Option<CustomProvider>> {
    let row = sqlx::query(
        "SELECT provider_key, channel, name, description, accent, initials, auth_type, \
                config_schema, request_template, response_mapping, callback_enabled, \
                capabilities, status, created_by, created_at, updated_at \
         FROM delivery.custom_providers WHERE provider_key = $1",
    )
    .bind(provider_key)
    .fetch_optional(pool)
    .await?;
    row.as_ref().map(custom_provider_from).transpose()
}

pub async fn update_custom_provider(
    pool: &PgPool,
    provider_key: &str,
    patch: &CustomProviderPatch,
) -> Result<CustomProvider> {
    if let Some(name) = &patch.name {
        validate_name("name", name, 120)?;
    }
    if let Some(auth_type) = &patch.auth_type {
        validate_enum("auth_type", auth_type, CUSTOM_PROVIDER_AUTH_TYPES)?;
    }
    if let Some(status) = &patch.status {
        validate_enum("status", status, CUSTOM_PROVIDER_STATUSES)?;
    }
    if let Some(config_schema) = &patch.config_schema {
        validate_array("config_schema", config_schema)?;
    }
    if let Some(request_template) = &patch.request_template {
        validate_object("request_template", request_template)?;
    }
    if let Some(response_mapping) = &patch.response_mapping {
        validate_object("response_mapping", response_mapping)?;
    }
    if let Some(capabilities) = &patch.capabilities {
        validate_object("capabilities", capabilities)?;
    }
    if let Some(initials) = &patch.initials {
        if initials.chars().count() > 4 {
            return Err(StorageError::Invalid(
                "initials must be at most 4 characters".to_string(),
            ));
        }
    }
    let updated = sqlx::query(
        "UPDATE delivery.custom_providers SET \
           name = COALESCE($2, name), description = COALESCE($3, description), \
           accent = COALESCE($4, accent), initials = COALESCE($5, initials), \
           auth_type = COALESCE($6, auth_type), \
           config_schema = COALESCE($7::jsonb, config_schema), \
           request_template = COALESCE($8::jsonb, request_template), \
           response_mapping = COALESCE($9::jsonb, response_mapping), \
           callback_enabled = COALESCE($10, callback_enabled), \
           capabilities = COALESCE($11::jsonb, capabilities), \
           status = COALESCE($12, status), updated_at = clock_timestamp() \
         WHERE provider_key = $1 RETURNING provider_key",
    )
    .bind(provider_key)
    .bind(patch.name.as_deref())
    .bind(patch.description.as_deref())
    .bind(patch.accent.as_deref())
    .bind(patch.initials.as_deref())
    .bind(patch.auth_type.as_deref())
    .bind(patch.config_schema.as_ref())
    .bind(patch.request_template.as_ref())
    .bind(patch.response_mapping.as_ref())
    .bind(patch.callback_enabled)
    .bind(patch.capabilities.as_ref())
    .bind(patch.status.as_deref())
    .fetch_optional(pool)
    .await?;
    if updated.is_none() {
        return Err(StorageError::NotFound(
            "custom provider not found".to_string(),
        ));
    }
    get_custom_provider(pool, provider_key)
        .await?
        .ok_or_else(|| StorageError::NotFound("custom provider not found".to_string()))
}

pub async fn delete_custom_provider(pool: &PgPool, provider_key: &str) -> Result<bool> {
    let mut tx = pool.begin().await?;
    let exists: Option<String> = sqlx::query_scalar(
        "SELECT provider_key FROM delivery.custom_providers WHERE provider_key = $1 FOR UPDATE",
    )
    .bind(provider_key)
    .fetch_optional(&mut *tx)
    .await?;
    if exists.is_none() {
        return Ok(false);
    }
    let references: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM delivery.channel_connections WHERE provider_key = $1",
    )
    .bind(provider_key)
    .fetch_one(&mut *tx)
    .await?;
    if references > 0 {
        return Err(StorageError::Conflict(format!(
            "custom provider '{provider_key}' is referenced by {references} channel connection(s)"
        )));
    }
    let res = sqlx::query("DELETE FROM delivery.custom_providers WHERE provider_key = $1")
        .bind(provider_key)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(res.rows_affected() == 1)
}

// ---------------------------------------------------------------------------
// Send attempts
// ---------------------------------------------------------------------------

fn send_attempt_from(row: &sqlx::postgres::PgRow) -> Result<SendAttempt> {
    Ok(SendAttempt {
        attempt_id: row.try_get("attempt_id")?,
        message_id: row.try_get("message_id")?,
        attempt_no: row.try_get("attempt_no")?,
        connection_id: row.try_get("connection_id")?,
        provider_key: row.try_get("provider_key")?,
        device_id: row.try_get("device_id")?,
        status: row.try_get("status")?,
        provider_message_id: row.try_get("provider_message_id")?,
        error_code: row.try_get("error_code")?,
        retryable: row.try_get("retryable")?,
        created_at: row.try_get("created_at")?,
        finished_at: row.try_get("finished_at")?,
    })
}

const SEND_ATTEMPT_COLS: &str = "attempt_id, message_id, attempt_no, connection_id, \
    provider_key, device_id, status, provider_message_id, error_code, retryable, \
    created_at, finished_at";

pub async fn create_send_attempt(pool: &PgPool, input: &NewSendAttempt) -> Result<SendAttempt> {
    if input.attempt_no < 1 {
        return Err(StorageError::Invalid("attempt_no must be >= 1".to_string()));
    }
    let status = input.status.as_deref().unwrap_or("started");
    validate_enum("status", status, SEND_ATTEMPT_STATUSES)?;
    let row = sqlx::query(&format!(
        "INSERT INTO delivery.send_attempts \
         (message_id, attempt_no, connection_id, provider_key, device_id, status) \
         VALUES ($1,$2,$3,$4,$5,$6) RETURNING {SEND_ATTEMPT_COLS}"
    ))
    .bind(&input.message_id)
    .bind(input.attempt_no)
    .bind(input.connection_id)
    .bind(&input.provider_key)
    .bind(input.device_id)
    .bind(status)
    .fetch_one(pool)
    .await
    .map_err(|err| map_unique_conflict(err, "send attempt already exists"))?;
    send_attempt_from(&row)
}

/// Append the next attempt number for a ledger message under a row lock.
pub async fn begin_send_attempt(
    pool: &PgPool,
    message_id: &str,
    connection_id: Option<Uuid>,
    provider_key: &str,
    device_id: Option<Uuid>,
) -> Result<SendAttempt> {
    let mut tx = pool.begin().await?;
    let ledger_exists: Option<String> = sqlx::query_scalar(
        "SELECT message_id FROM delivery.send_ledger WHERE message_id = $1 FOR UPDATE",
    )
    .bind(message_id)
    .fetch_optional(&mut *tx)
    .await?;
    if ledger_exists.is_none() {
        return Err(StorageError::NotFound(format!(
            "ledger message {message_id} not found"
        )));
    }
    let attempt_no: i32 = sqlx::query_scalar(
        "SELECT (COALESCE(max(attempt_no), 0) + 1)::int \
         FROM delivery.send_attempts WHERE message_id = $1",
    )
    .bind(message_id)
    .fetch_one(&mut *tx)
    .await?;
    let row = sqlx::query(&format!(
        "INSERT INTO delivery.send_attempts \
         (message_id, attempt_no, connection_id, provider_key, device_id, status) \
         VALUES ($1,$2,$3,$4,$5,'started') RETURNING {SEND_ATTEMPT_COLS}"
    ))
    .bind(message_id)
    .bind(attempt_no)
    .bind(connection_id)
    .bind(provider_key)
    .bind(device_id)
    .fetch_one(&mut *tx)
    .await?;
    let attempt = send_attempt_from(&row)?;
    tx.commit().await?;
    Ok(attempt)
}

pub struct SendAttemptFinish<'a> {
    pub status: &'a str,
    pub provider_message_id: Option<&'a str>,
    pub error_code: Option<&'a str>,
    pub retryable: Option<bool>,
}

pub async fn finish_send_attempt(
    pool: &PgPool,
    message_id: &str,
    attempt_no: i32,
    finish: &SendAttemptFinish<'_>,
) -> Result<SendAttempt> {
    validate_enum("status", finish.status, SEND_ATTEMPT_STATUSES)?;
    let row = sqlx::query(&format!(
        "UPDATE delivery.send_attempts SET \
           status = $3, provider_message_id = COALESCE($4, provider_message_id), \
           error_code = COALESCE($5, error_code), retryable = COALESCE($6, retryable), \
           finished_at = CASE WHEN $3 = 'started' THEN finished_at ELSE clock_timestamp() END \
         WHERE message_id = $1 AND attempt_no = $2 RETURNING {SEND_ATTEMPT_COLS}"
    ))
    .bind(message_id)
    .bind(attempt_no)
    .bind(finish.status)
    .bind(finish.provider_message_id)
    .bind(finish.error_code)
    .bind(finish.retryable)
    .fetch_optional(pool)
    .await?
    .ok_or_else(|| StorageError::NotFound("send attempt not found".to_string()))?;
    send_attempt_from(&row)
}

pub async fn list_send_attempts(pool: &PgPool, message_id: &str) -> Result<Vec<SendAttempt>> {
    let rows = sqlx::query(&format!(
        "SELECT {SEND_ATTEMPT_COLS} FROM delivery.send_attempts \
         WHERE message_id = $1 ORDER BY attempt_no ASC"
    ))
    .bind(message_id)
    .fetch_all(pool)
    .await?;
    rows.iter().map(send_attempt_from).collect()
}

// ---------------------------------------------------------------------------
// Environment bootstrap
// ---------------------------------------------------------------------------

/// One synthetic environment-managed connection derived from deployment env.
/// Contains only non-secret public config; secret values are never copied.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EnvironmentChannelSpec {
    pub channel: ChannelKind,
    pub provider_key: String,
    pub name: String,
    pub auth_type: String,
    pub public_config: Value,
    pub legacy: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BootstrapReport {
    pub upserted: usize,
    pub disabled: usize,
    pub default_routes_created: usize,
    pub fallback_routes_created: usize,
}

/// Exact environment names supported by channel bootstrap:
/// - Email/SES: `OPENENGAGE_SES_ACCESS_KEY_ID` (or `AWS_ACCESS_KEY_ID`),
///   `OPENENGAGE_SES_SECRET_ACCESS_KEY` (or `AWS_SECRET_ACCESS_KEY`),
///   `OPENENGAGE_SES_REGION` (or `AWS_REGION`), `OPENENGAGE_SES_FROM_EMAIL`,
///   `OPENENGAGE_SES_ENDPOINT_URL`, `OPENENGAGE_SES_SNS_TOPIC_ARN`.
/// - SMS/Twilio: `TWILIO_ACCOUNT_SID`, `TWILIO_AUTH_TOKEN`, `TWILIO_FROM_NUMBER`,
///   `OPENENGAGE_TWILIO_ENDPOINT_URL`.
/// - Push/FCM: modern `OPENENGAGE_FCM_SERVICE_ACCOUNT_JSON` (raw JSON or a
///   filesystem path to the service-account JSON); legacy
///   `OPENENGAGE_FCM_SERVER_KEY`, `OPENENGAGE_FCM_ENDPOINT`.
/// - Push/APNs: modern `OPENENGAGE_APNS_KEY_ID`, `OPENENGAGE_APNS_TEAM_ID`,
///   `OPENENGAGE_APNS_PRIVATE_KEY` (PEM or a filesystem path to the PEM),
///   `OPENENGAGE_APNS_BUNDLE_ID`, `OPENENGAGE_APNS_ENVIRONMENT`
///   (`production` default or `sandbox`/`development`); legacy
///   `OPENENGAGE_APNS_BEARER_TOKEN`, `OPENENGAGE_APNS_ENDPOINT`.
pub fn parse_environment_channels(env: &HashMap<String, String>) -> Vec<EnvironmentChannelSpec> {
    fn get(env: &HashMap<String, String>, name: &str) -> Option<String> {
        env.get(name)
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
            .map(str::to_string)
    }
    fn first(env: &HashMap<String, String>, names: &[&str]) -> Option<String> {
        names.iter().find_map(|name| get(env, name))
    }
    let mut specs = Vec::new();

    // SES (email)
    if first(env, &["OPENENGAGE_SES_ACCESS_KEY_ID", "AWS_ACCESS_KEY_ID"]).is_some()
        && first(
            env,
            &["OPENENGAGE_SES_SECRET_ACCESS_KEY", "AWS_SECRET_ACCESS_KEY"],
        )
        .is_some()
    {
        let region = first(env, &["OPENENGAGE_SES_REGION", "AWS_REGION"])
            .unwrap_or_else(|| "us-east-1".to_string());
        let mut config = json!({
            "managed_by": "environment",
            "configured": true,
            "region": region,
        });
        if let Some(value) = get(env, "OPENENGAGE_SES_FROM_EMAIL") {
            config["from_email"] = Value::String(value);
        }
        if let Some(value) = get(env, "OPENENGAGE_SES_ENDPOINT_URL") {
            config["endpoint_url"] = Value::String(value);
        }
        if let Some(value) = get(env, "OPENENGAGE_SES_SNS_TOPIC_ARN") {
            config["sns_topic_arn"] = Value::String(value);
        }
        specs.push(EnvironmentChannelSpec {
            channel: ChannelKind::Email,
            provider_key: "ses".to_string(),
            name: "Amazon SES (environment)".to_string(),
            auth_type: "api_key".to_string(),
            public_config: config,
            legacy: false,
        });
    }

    // Twilio (sms)
    if get(env, "TWILIO_ACCOUNT_SID").is_some()
        && get(env, "TWILIO_AUTH_TOKEN").is_some()
        && get(env, "TWILIO_FROM_NUMBER").is_some()
    {
        let mut config = json!({
            "managed_by": "environment",
            "configured": true,
        });
        if let Some(value) = get(env, "TWILIO_FROM_NUMBER") {
            config["from_number"] = Value::String(value);
        }
        if let Some(value) = get(env, "OPENENGAGE_TWILIO_ENDPOINT_URL") {
            config["endpoint_url"] = Value::String(value);
        }
        specs.push(EnvironmentChannelSpec {
            channel: ChannelKind::Sms,
            provider_key: "twilio".to_string(),
            name: "Twilio (environment)".to_string(),
            auth_type: "basic".to_string(),
            public_config: config,
            legacy: false,
        });
    }

    // FCM (push): modern service account wins over legacy server key.
    let fcm_modern = get(env, "OPENENGAGE_FCM_SERVICE_ACCOUNT_JSON").and_then(|raw| {
        parse_fcm_service_account(&raw).map(|config| EnvironmentChannelSpec {
            channel: ChannelKind::Push,
            provider_key: "fcm".to_string(),
            name: "FCM HTTP v1 (environment)".to_string(),
            auth_type: "service_account".to_string(),
            public_config: config,
            legacy: false,
        })
    });
    if let Some(spec) = fcm_modern {
        specs.push(spec);
    } else if get(env, "OPENENGAGE_FCM_SERVER_KEY").is_some() {
        let endpoint = get(env, "OPENENGAGE_FCM_ENDPOINT")
            .unwrap_or_else(|| "https://fcm.googleapis.com/fcm/send".to_string());
        specs.push(EnvironmentChannelSpec {
            channel: ChannelKind::Push,
            provider_key: "fcm".to_string(),
            name: "FCM legacy server key (environment)".to_string(),
            auth_type: "api_key".to_string(),
            public_config: json!({
                "managed_by": "environment",
                "configured": true,
                "provider_mode": "legacy_server_key",
                "endpoint_url": endpoint,
                "legacy": true,
                "deprecated": true,
            }),
            legacy: true,
        });
    }

    // APNs (push): modern token auth wins over legacy static bearer.
    let apns_modern = if get(env, "OPENENGAGE_APNS_KEY_ID").is_some()
        && get(env, "OPENENGAGE_APNS_TEAM_ID").is_some()
        && get(env, "OPENENGAGE_APNS_BUNDLE_ID").is_some()
        && get(env, "OPENENGAGE_APNS_PRIVATE_KEY").is_some_and(|raw| read_pem_source(&raw).is_ok())
    {
        let environment = match get(env, "OPENENGAGE_APNS_ENVIRONMENT")
            .unwrap_or_else(|| "production".to_string())
            .to_ascii_lowercase()
            .as_str()
        {
            "sandbox" | "development" | "dev" => "sandbox",
            _ => "production",
        };
        Some(EnvironmentChannelSpec {
            channel: ChannelKind::Push,
            provider_key: "apns".to_string(),
            name: "APNs token auth (environment)".to_string(),
            auth_type: "token".to_string(),
            public_config: json!({
                "managed_by": "environment",
                "configured": true,
                "provider_mode": "token_auth",
                "key_id": get(env, "OPENENGAGE_APNS_KEY_ID").unwrap_or_default(),
                "team_id": get(env, "OPENENGAGE_APNS_TEAM_ID").unwrap_or_default(),
                "bundle_id": get(env, "OPENENGAGE_APNS_BUNDLE_ID").unwrap_or_default(),
                "environment": environment,
                "legacy": false,
                "deprecated": false,
            }),
            legacy: false,
        })
    } else {
        None
    };
    if let Some(spec) = apns_modern {
        specs.push(spec);
    } else if get(env, "OPENENGAGE_APNS_BEARER_TOKEN").is_some()
        && get(env, "OPENENGAGE_APNS_ENDPOINT").is_some()
    {
        specs.push(EnvironmentChannelSpec {
            channel: ChannelKind::Push,
            provider_key: "apns".to_string(),
            name: "APNs legacy bearer (environment)".to_string(),
            auth_type: "token".to_string(),
            public_config: json!({
                "managed_by": "environment",
                "configured": true,
                "provider_mode": "legacy_bearer",
                "endpoint_url": get(env, "OPENENGAGE_APNS_ENDPOINT").unwrap_or_default(),
                "legacy": true,
                "deprecated": true,
            }),
            legacy: true,
        });
    }

    specs
}

fn parse_fcm_service_account(raw: &str) -> Option<Value> {
    let trimmed = raw.trim();
    let text = if trimmed.starts_with('{') {
        trimmed.to_string()
    } else {
        let path = trimmed.strip_prefix('@').unwrap_or(trimmed);
        std::fs::read_to_string(path).ok()?
    };
    let value: Value = serde_json::from_str(&text).ok()?;
    let obj = value.as_object()?;
    let nonempty = |key: &str| {
        obj.get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
    };
    let client_email = nonempty("client_email")?;
    let project_id = nonempty("project_id")?;
    let _private_key = nonempty("private_key")?;
    let token_uri = nonempty("token_uri").unwrap_or("https://oauth2.googleapis.com/token");
    let mut config = Map::new();
    config.insert("managed_by".into(), json!("environment"));
    config.insert("configured".into(), json!(true));
    config.insert("provider_mode".into(), json!("fcm_v1"));
    config.insert("project_id".into(), json!(project_id));
    config.insert("client_email".into(), json!(client_email));
    config.insert("token_uri".into(), json!(token_uri));
    config.insert("legacy".into(), json!(false));
    config.insert("deprecated".into(), json!(false));
    Some(Value::Object(config))
}

fn read_pem_source(raw: &str) -> std::result::Result<String, ()> {
    let trimmed = raw.trim();
    if trimmed.contains("BEGIN") {
        return Ok(trimmed.to_string());
    }
    let path = trimmed.strip_prefix('@').unwrap_or(trimmed);
    std::fs::read_to_string(path).map_err(|_| ())
}

/// Startup bootstrap reading the process environment.
pub async fn bootstrap_environment_channels(pool: &PgPool) -> Result<BootstrapReport> {
    let env: HashMap<String, String> = std::env::vars().collect();
    bootstrap_environment_channels_from_env(pool, &env).await
}

/// Deterministic bootstrap from an explicit env map (used by startup tests).
pub async fn bootstrap_environment_channels_from_env(
    pool: &PgPool,
    env: &HashMap<String, String>,
) -> Result<BootstrapReport> {
    let specs = parse_environment_channels(env);
    bootstrap_environment_channels_with_specs(pool, &specs).await
}

pub async fn bootstrap_environment_channels_with_specs(
    pool: &PgPool,
    specs: &[EnvironmentChannelSpec],
) -> Result<BootstrapReport> {
    let mut report = BootstrapReport::default();
    let mut tx = pool.begin().await?;
    sqlx::query(
        "SELECT pg_advisory_xact_lock(hashtextextended('openengage:channels:bootstrap', 0))",
    )
    .execute(&mut *tx)
    .await?;
    let mut desired: HashSet<(String, String)> = HashSet::new();
    let mut per_channel: HashMap<ChannelKind, Vec<Uuid>> = HashMap::new();
    for spec in specs {
        validate_provider_key(&spec.provider_key)?;
        validate_name("name", &spec.name, 200)?;
        validate_enum("auth_type", &spec.auth_type, AUTH_TYPES)?;
        validate_public_config(&spec.public_config)?;
        desired.insert((spec.channel.as_str().to_string(), spec.provider_key.clone()));
        let row = sqlx::query(
            "INSERT INTO delivery.channel_connections \
             (channel, provider_key, name, status, credential_source, auth_type, \
              public_config, created_by) \
             VALUES ($1,$2,$3,'connected','environment',$4,$5,$6) \
             ON CONFLICT (channel, provider_key) WHERE credential_source = 'environment' \
             DO UPDATE SET \
               name = EXCLUDED.name, \
               auth_type = EXCLUDED.auth_type, \
               public_config = EXCLUDED.public_config, \
               status = CASE WHEN delivery.channel_connections.status = 'disabled' \
                             THEN 'connected' ELSE delivery.channel_connections.status END, \
               last_tested_at = CASE WHEN delivery.channel_connections.public_config IS DISTINCT FROM EXCLUDED.public_config \
                                     THEN NULL ELSE delivery.channel_connections.last_tested_at END, \
               last_test_status = CASE WHEN delivery.channel_connections.public_config IS DISTINCT FROM EXCLUDED.public_config \
                                       THEN NULL ELSE delivery.channel_connections.last_test_status END, \
               last_test_error = CASE WHEN delivery.channel_connections.public_config IS DISTINCT FROM EXCLUDED.public_config \
                                      THEN NULL ELSE delivery.channel_connections.last_test_error END, \
               updated_at = clock_timestamp() \
             RETURNING connection_id",
        )
        .bind(spec.channel.as_str())
        .bind(&spec.provider_key)
        .bind(&spec.name)
        .bind(&spec.auth_type)
        .bind(&spec.public_config)
        .bind(ENV_CONNECTION_CREATED_BY)
        .fetch_one(&mut *tx)
        .await?;
        let connection_id: Uuid = row.try_get("connection_id")?;
        per_channel
            .entry(spec.channel)
            .or_default()
            .push(connection_id);
        report.upserted += 1;
    }

    // Deterministically disable stale environment rows and their routes.
    let existing_env: Vec<(Uuid, String, String, String)> = sqlx::query_as(
        "SELECT connection_id, channel, provider_key, status \
         FROM delivery.channel_connections WHERE credential_source = 'environment' \
         ORDER BY channel, provider_key, connection_id",
    )
    .fetch_all(&mut *tx)
    .await?;
    for (connection_id, channel, provider_key, status) in existing_env {
        if desired.contains(&(channel, provider_key)) {
            continue;
        }
        if status != "disabled" {
            report.disabled += 1;
        }
        sqlx::query(
            "UPDATE delivery.channel_connections SET status = 'disabled', \
               updated_at = CASE WHEN status = 'disabled' THEN updated_at ELSE clock_timestamp() END \
             WHERE connection_id = $1",
        )
        .bind(connection_id)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "UPDATE delivery.channel_routes SET enabled = false, is_default = false \
             WHERE connection_id = $1 AND (enabled OR is_default)",
        )
        .bind(connection_id)
        .execute(&mut *tx)
        .await?;
    }

    // Promote environment connections only when a channel has no enabled
    // default route; never override an existing valid route.
    for channel in ChannelKind::ALL {
        let Some(connection_ids) = per_channel.get(&channel) else {
            continue;
        };
        let has_default: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM delivery.channel_routes \
             WHERE channel = $1 AND is_default AND enabled)",
        )
        .bind(channel.as_str())
        .fetch_one(&mut *tx)
        .await?;
        if has_default {
            continue;
        }
        let Some((first, rest)) = connection_ids.split_first() else {
            continue;
        };
        sqlx::query(
            "UPDATE delivery.channel_routes SET is_default = false \
             WHERE channel = $1 AND is_default",
        )
        .bind(channel.as_str())
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "INSERT INTO delivery.channel_routes \
             (channel, connection_id, priority, is_default, enabled) \
             VALUES ($1,$2,0,true,true) \
             ON CONFLICT (channel, connection_id) DO UPDATE SET \
               priority = 0, is_default = true, enabled = true",
        )
        .bind(channel.as_str())
        .bind(first)
        .execute(&mut *tx)
        .await?;
        report.default_routes_created += 1;
        for (index, connection_id) in rest.iter().enumerate() {
            let priority = i32::try_from(index + 1)
                .ok()
                .and_then(|n| n.checked_mul(10))
                .unwrap_or(i32::MAX);
            let inserted = sqlx::query(
                "INSERT INTO delivery.channel_routes \
                 (channel, connection_id, priority, is_default, enabled) \
                 VALUES ($1,$2,$3,false,true) \
                 ON CONFLICT (channel, connection_id) DO NOTHING",
            )
            .bind(channel.as_str())
            .bind(connection_id)
            .bind(priority)
            .execute(&mut *tx)
            .await?;
            report.fallback_routes_created += inserted.rows_affected() as usize;
        }
    }
    tx.commit().await?;
    Ok(report)
}

/// Backfill legacy ledger/provider-event/provider-response rows to the unique
/// matching environment connection where one resolves; unresolved rows stay
/// nullable.
pub async fn backfill_legacy_provider_references(pool: &PgPool) -> Result<BackfillReport> {
    let mut tx = pool.begin().await?;
    sqlx::query(
        "SELECT pg_advisory_xact_lock(hashtextextended('openengage:channels:backfill', 0))",
    )
    .execute(&mut *tx)
    .await?;
    let events = sqlx::query(
        "UPDATE delivery.provider_events e SET connection_id = c.connection_id \
         FROM delivery.channel_connections c \
         WHERE e.connection_id IS NULL AND c.credential_source = 'environment' \
           AND c.provider_key = e.provider \
           AND c.channel = CASE e.provider \
                 WHEN 'ses' THEN 'email' WHEN 'twilio' THEN 'sms' \
                 WHEN 'fcm' THEN 'push' WHEN 'apns' THEN 'push' \
                 WHEN 'in_app' THEN 'in_app' ELSE NULL END",
    )
    .execute(&mut *tx)
    .await?
    .rows_affected();
    let ledger = sqlx::query(
        "UPDATE delivery.send_ledger l SET connection_id = c.connection_id \
         FROM delivery.channel_connections c \
         WHERE l.connection_id IS NULL AND c.credential_source = 'environment' \
           AND c.provider_key = l.provider AND c.channel = l.channel",
    )
    .execute(&mut *tx)
    .await?
    .rows_affected();
    let responses_webhook = sqlx::query(
        "WITH resolved AS ( \
           SELECT r.response_id, min(e.connection_id::text)::uuid AS connection_id \
           FROM delivery.provider_responses r \
           JOIN delivery.provider_events e \
             ON e.provider_event_id = r.record_id AND e.connection_id IS NOT NULL \
           WHERE r.source = 'webhook' AND r.connection_id IS NULL \
           GROUP BY r.response_id HAVING count(DISTINCT e.connection_id) = 1 \
         ) \
         UPDATE delivery.provider_responses r \
         SET connection_id = resolved.connection_id, provider_key = c.provider_key \
         FROM resolved JOIN delivery.channel_connections c \
           ON c.connection_id = resolved.connection_id \
         WHERE r.response_id = resolved.response_id",
    )
    .execute(&mut *tx)
    .await?
    .rows_affected();
    let responses_send = sqlx::query(
        "UPDATE delivery.provider_responses r \
         SET connection_id = l.connection_id, provider_key = COALESCE(r.provider_key, l.provider) \
         FROM delivery.send_ledger l \
         WHERE r.source = 'send' AND r.record_id = l.message_id \
           AND r.connection_id IS NULL AND l.connection_id IS NOT NULL",
    )
    .execute(&mut *tx)
    .await?
    .rows_affected();
    tx.commit().await?;
    Ok(BackfillReport {
        provider_events: events,
        provider_responses: responses_webhook + responses_send,
        send_ledger: ledger,
    })
}

// ---------------------------------------------------------------------------
// Channel summary (no provider calls, no env reads)
// ---------------------------------------------------------------------------

async fn webhook_bridge_summary(pool: &PgPool) -> Result<WebhookBridgeSummary> {
    let row = sqlx::query(
        "SELECT \
           count(*) FILTER (WHERE status = 'active')::bigint AS active_destinations, \
           count(*)::bigint AS total_destinations, \
           count(*) FILTER (WHERE status = 'active' AND last_tested_at IS NOT NULL)::bigint AS tested_destinations, \
           count(*) FILTER (WHERE status = 'active' AND last_test_status = 'passed')::bigint AS passed_destinations, \
           max(last_tested_at) FILTER (WHERE status = 'active') AS last_tested_at, \
           (SELECT last_test_status FROM delivery.destinations \
             WHERE status = 'active' AND last_tested_at IS NOT NULL \
             ORDER BY last_tested_at DESC, destination_id DESC LIMIT 1) AS last_test_status \
         FROM delivery.destinations",
    )
    .fetch_one(pool)
    .await?;
    Ok(WebhookBridgeSummary {
        active_destinations: row.try_get("active_destinations")?,
        total_destinations: row.try_get("total_destinations")?,
        tested_destinations: row.try_get("tested_destinations")?,
        passed_destinations: row.try_get("passed_destinations")?,
        last_tested_at: row.try_get("last_tested_at")?,
        last_test_status: row.try_get("last_test_status")?,
    })
}

/// Build the five-channel summary from persisted rows only (no env reads, no
/// provider calls). Provider-channel totals exclude built-in in_app.
pub async fn channel_summary(pool: &PgPool) -> Result<ChannelSummaryReport> {
    let connections = list_channel_connections(pool, None).await?;
    let webhook_bridge = webhook_bridge_summary(pool).await?;
    let mut channels = Vec::with_capacity(ChannelKind::ALL.len());
    for channel in ChannelKind::ALL {
        let mut connected = 0i64;
        let mut pending = 0i64;
        let mut needs_attention = 0i64;
        let mut unverified = 0i64;
        let mut total_connections = 0i64;
        let mut enabled_route_count = 0i64;
        let mut fallback_count = 0i64;
        let mut channel_connections: Vec<&ChannelConnection> = connections
            .iter()
            .filter(|c| c.channel == channel)
            .collect();
        for connection in &channel_connections {
            if connection.status == "disabled" {
                continue;
            }
            total_connections += 1;
            if connection.route_enabled == Some(true) {
                enabled_route_count += 1;
                if !connection.route_is_default {
                    fallback_count += 1;
                }
            }
            if connection.status == "needs_attention"
                || connection.last_test_status.as_deref() == Some("failed")
                || matches!(connection.health_status.as_str(), "degraded" | "unhealthy")
            {
                needs_attention += 1;
            } else if connection.status == "pending" {
                pending += 1;
            } else if connection.status == "connected"
                && connection.last_test_status.as_deref() == Some("passed")
            {
                connected += 1;
            } else {
                unverified += 1;
            }
        }
        // Deterministic default first, then enabled routes by priority, then
        // connected/verified/non-disabled connections.
        channel_connections.sort_by_key(|c| {
            (
                !c.is_enabled_default_route(),
                !c.route_is_default,
                c.route_enabled != Some(true),
                c.route_priority.unwrap_or(i32::MAX),
                c.status == "disabled",
                c.created_at,
                c.connection_id,
            )
        });
        let usable = channel_connections
            .iter()
            .copied()
            .find(|c| c.is_enabled_default_route() && c.status != "disabled");
        let fallback_usable = channel_connections
            .iter()
            .copied()
            .find(|c| c.status != "disabled");
        let evidence = usable.or(fallback_usable);

        let (default_connection_id, default_connection_name, default_provider_key, default_source) =
            match evidence {
                Some(connection) => (
                    Some(connection.connection_id),
                    Some(connection.name.clone()),
                    Some(connection.provider_key.clone()),
                    Some(connection.credential_source.clone()),
                ),
                None => (None, None, None, None),
            };
        let default_last_test_status = evidence.and_then(|c| c.last_test_status.clone());
        let default_last_tested_at = evidence.and_then(|c| c.last_tested_at);
        let default_health_status = evidence.map(|c| c.health_status.clone());
        let connection_verified = evidence.is_some_and(|c| {
            c.last_test_status.as_deref() == Some("passed")
                && !matches!(c.health_status.as_str(), "degraded" | "unhealthy")
        });

        let builtin = channel == ChannelKind::InApp;
        let mut configured = total_connections > 0;
        let mut verified = connection_verified;
        let mut default_provider_key = default_provider_key;
        let builtin_status = if builtin {
            configured = true;
            verified = true;
            default_provider_key = Some(BUILTIN_IN_APP_PROVIDER_KEY.to_string());
            Some("available".to_string())
        } else {
            None
        };
        let bridge = if channel == ChannelKind::Webhook {
            let bridge = webhook_bridge.clone();
            if bridge.active_destinations > 0 {
                configured = true;
                if bridge.passed_destinations > 0 {
                    verified = true;
                }
                if default_provider_key.is_none() {
                    default_provider_key = Some(WEBHOOK_BRIDGE_PROVIDER_KEY.to_string());
                }
            }
            Some(bridge)
        } else {
            None
        };
        let default_is_environment = default_source.as_deref() == Some("environment");
        channels.push(ChannelSummary {
            channel,
            connected,
            pending,
            needs_attention,
            unverified,
            total_connections,
            configured,
            verified,
            test_passed: verified,
            default_connection_id,
            default_connection_name,
            default_provider_key,
            default_credential_source: default_source,
            default_last_test_status,
            default_last_tested_at,
            default_health_status,
            enabled_route_count,
            fallback_count,
            builtin,
            builtin_status,
            default_is_environment,
            webhook_bridge: bridge,
        });
    }
    let provider_channels: Vec<&ChannelSummary> = channels
        .iter()
        .filter(|summary| summary.channel != ChannelKind::InApp)
        .collect();
    let provider_channels_total = i64::try_from(provider_channels.len()).unwrap_or(0);
    let provider_channels_configured =
        i64::try_from(provider_channels.iter().filter(|c| c.configured).count()).unwrap_or(0);
    let provider_channels_verified =
        i64::try_from(provider_channels.iter().filter(|c| c.verified).count()).unwrap_or(0);
    Ok(ChannelSummaryReport {
        channels,
        provider_channels_total,
        provider_channels_configured,
        provider_channels_verified,
    })
}

#[cfg(test)]
#[path = "channels_tests.rs"]
mod tests;

/// INT-003: atomically consume an OAuth state marker exactly once. Returns
/// `true` when this call inserted the consumption marker (first use), `false`
/// for replay/reuse. Expired markers are pruned opportunistically.
pub async fn consume_oauth_state_once(
    pool: &PgPool,
    state_key: &str,
    expires_at: chrono::DateTime<chrono::Utc>,
) -> Result<bool> {
    if state_key.trim().is_empty() || state_key.len() > 512 {
        return Err(crate::StorageError::Invalid("oauth state key".to_string()));
    }
    sqlx::query("DELETE FROM app.oauth_state_consumptions WHERE expires_at < now()")
        .execute(pool)
        .await?;
    let inserted = sqlx::query(
        "INSERT INTO app.oauth_state_consumptions (state_key, expires_at) \
         VALUES ($1, $2) ON CONFLICT (state_key) DO NOTHING",
    )
    .bind(state_key)
    .bind(expires_at)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(inserted == 1)
}
