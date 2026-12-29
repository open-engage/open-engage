//! PII resolution for connector sends. E-mail/phone are decrypted from the
//! vault only in memory immediately before a provider call; they are never
//! logged or persisted in connector tables. Erased/missing profiles are
//! flagged `skip_for_send` so callers can drop them for add/upsert/send
//! while still allowing remove operations to reach the provider.

use std::collections::HashSet;

use open_engage_connectors::providers::UserIdentifiers;
use open_engage_contracts::Config;
use serde_json::Value;
use sqlx::PgPool;

use open_engage_storage::delivery as store;

pub(crate) struct LoadedUser {
    pub ids: UserIdentifiers,
    pub skip_for_send: bool,
}

fn trimmed_str(value: Option<&Value>) -> Option<String> {
    value
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// Vault PII JSON for one user: canonical KDL envelope via
/// `crate::security::decrypt_pii` when a KDL pool is available, else (or on
/// failure) the legacy direct vault format. Mirrors
/// `delivery::dispatch::profile_vault_value`.
pub(crate) async fn vault_value(
    pool: &PgPool,
    cfg: &Config,
    kdl: Option<&PgPool>,
    user_id: &str,
) -> Option<Value> {
    if let Some(kdl_pool) = kdl {
        if let Ok(value) = crate::security::decrypt_pii(pool, kdl_pool, cfg, user_id).await {
            return Some(value);
        }
    }
    let (ct, nonce, tag) = store::pii_vault(pool, user_id).await.ok().flatten()?;
    crate::delivery::decrypt_pii_vault(&cfg.master_key, &ct, &nonce, &tag)
}

/// Minimal raw identity material needed by the erasure step to derive
/// provider-native hashes before the vault is destroyed. Never logged or
/// stored in jobs.
pub(crate) struct IdentityMaterial {
    pub email: Option<String>,
    pub phone: Option<String>,
    pub external_id: Option<String>,
}

pub(crate) async fn load_identity_material(
    pool: &PgPool,
    cfg: &Config,
    kdl: Option<&PgPool>,
    user_id: &str,
) -> IdentityMaterial {
    let vault = vault_value(pool, cfg, kdl, user_id).await;
    let attributes = store::profile_info(pool, user_id)
        .await
        .ok()
        .map(|info| info.attributes)
        .unwrap_or(Value::Null);
    let email = trimmed_str(vault.as_ref().and_then(|v| v.get("email")))
        .or_else(|| trimmed_str(attributes.get("email")));
    let phone = trimmed_str(vault.as_ref().and_then(|v| v.get("phone")))
        .or_else(|| trimmed_str(attributes.get("phone")));
    let external_id = trimmed_str(vault.as_ref().and_then(|v| v.get("external_id")))
        .or_else(|| trimmed_str(attributes.get("external_id")));
    IdentityMaterial {
        email,
        phone,
        external_id,
    }
}

fn strip_reserved_attributes(mut attributes: Value) -> Value {
    if let Value::Object(map) = &mut attributes {
        map.retain(|key, _| !key.starts_with("__oe_"));
    }
    attributes
}

/// Load provider identifiers for `user_ids` (deduped, order preserved).
/// Users whose profile is missing/erased (or whose profile lookup failed)
/// are returned with `skip_for_send = true` and whatever identifiers could
/// still be resolved, so `remove` sends can use them.
pub(crate) async fn load_users(
    pool: &PgPool,
    cfg: &Config,
    user_ids: &[String],
) -> Vec<LoadedUser> {
    let mut seen: HashSet<String> = HashSet::new();
    let mut unique: Vec<String> = Vec::new();
    for user_id in user_ids {
        if seen.insert(user_id.clone()) {
            unique.push(user_id.clone());
        }
    }

    // Resolve the KDL pool once per batch, not once per user.
    let kdl = crate::security::kdl_pool(pool, cfg).await.ok();

    let mut out = Vec::with_capacity(unique.len());
    for user_id in unique {
        let vault = vault_value(pool, cfg, kdl.as_ref(), &user_id).await;
        let info = store::profile_info(pool, &user_id).await.ok();
        let (exists, erased, attributes) = match &info {
            Some(info) => (
                info.exists,
                info.erased,
                strip_reserved_attributes(info.attributes.clone()),
            ),
            None => (false, true, serde_json::json!({})),
        };

        let email = trimmed_str(vault.as_ref().and_then(|v| v.get("email")))
            .or_else(|| trimmed_str(attributes.get("email")));
        let phone = trimmed_str(vault.as_ref().and_then(|v| v.get("phone")))
            .or_else(|| trimmed_str(attributes.get("phone")));
        let external_id = trimmed_str(attributes.get("external_id"))
            .or_else(|| trimmed_str(vault.as_ref().and_then(|v| v.get("external_id"))));

        out.push(LoadedUser {
            ids: UserIdentifiers {
                user_id,
                email,
                phone,
                external_id,
                attributes,
            },
            skip_for_send: !exists || erased,
        });
    }
    out
}
