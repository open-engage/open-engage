//! Manifest registry and adapter resolution. Builtin adapters, the W8 official
//! seams and workspace custom HTTP providers share one validated catalog.

use std::collections::BTreeMap;
use std::sync::Arc;

use open_engage_domain::ChannelKind;
use serde_json::Value;

use super::builtin::builtin_adapters;
use super::custom::{compile_custom_provider, CustomHttpAdapter, CustomProviderDefinition};
use super::manifest::{validate_manifest, BUILTIN_APNS_LEGACY, BUILTIN_FCM_LEGACY};
use super::official;
use super::types::{ChannelProviderAdapter, ProviderError, ProviderManifest};

#[derive(Clone, Default)]
pub struct ProviderRegistry {
    adapters: BTreeMap<String, Arc<dyn ChannelProviderAdapter>>,
}

impl std::fmt::Debug for ProviderRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProviderRegistry")
            .field("providers", &self.adapters.keys().collect::<Vec<_>>())
            .finish()
    }
}

fn legacy_push_provider(provider_key: &str, public_config: &Value) -> Option<&'static str> {
    let mode = public_config
        .get("provider_mode")
        .and_then(Value::as_str)
        .unwrap_or("");
    let legacy_flag = public_config
        .get("legacy")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    match provider_key {
        "fcm" if legacy_flag || mode == "legacy_server_key" => Some(BUILTIN_FCM_LEGACY),
        "apns" if legacy_flag || mode == "legacy_bearer" => Some(BUILTIN_APNS_LEGACY),
        _ => None,
    }
}

impl ProviderRegistry {
    /// Empty registry (tests and embedding).
    pub fn new() -> Self {
        ProviderRegistry::default()
    }

    /// Builtin adapters plus all official seams (`official::{email,sms,push}`).
    pub fn with_builtins() -> Result<Self, ProviderError> {
        let mut registry = ProviderRegistry::new();
        let official_adapters = official::email::adapters()
            .into_iter()
            .chain(official::sms::adapters())
            .chain(official::push::adapters());
        for adapter in builtin_adapters().into_iter().chain(official_adapters) {
            registry.register(adapter)?;
        }
        Ok(registry)
    }

    /// Validate and insert an adapter. Duplicate provider keys are rejected.
    pub fn register(
        &mut self,
        adapter: Arc<dyn ChannelProviderAdapter>,
    ) -> Result<(), ProviderError> {
        let manifest = adapter.manifest();
        validate_manifest(&manifest)?;
        if self.adapters.contains_key(&manifest.provider_key) {
            return Err(ProviderError::config(format!(
                "duplicate provider key '{}'",
                manifest.provider_key
            )));
        }
        self.adapters.insert(manifest.provider_key.clone(), adapter);
        Ok(())
    }

    /// Compile, validate and insert a custom HTTP provider.
    pub fn register_custom(
        &mut self,
        definition: &CustomProviderDefinition,
    ) -> Result<Arc<dyn ChannelProviderAdapter>, ProviderError> {
        let compiled = compile_custom_provider(definition)?;
        let key = compiled.manifest.provider_key.clone();
        if self.adapters.contains_key(&key) {
            return Err(ProviderError::config(format!(
                "duplicate provider key '{key}'"
            )));
        }
        let adapter: Arc<dyn ChannelProviderAdapter> =
            Arc::new(CustomHttpAdapter::from_compiled(compiled));
        self.adapters.insert(key, adapter.clone());
        Ok(adapter)
    }

    pub fn remove(&mut self, provider_key: &str) -> Option<Arc<dyn ChannelProviderAdapter>> {
        self.adapters.remove(provider_key)
    }

    /// Resolve a stored provider key + public config. Legacy FCM/APNs
    /// environment connections store provider key `fcm`/`apns` with legacy
    /// metadata and resolve to `fcm_legacy`/`apns_legacy`; modern connections
    /// resolve to the W8 official adapter when present.
    pub fn resolve(
        &self,
        provider_key: &str,
        channel: ChannelKind,
        public_config: &Value,
    ) -> Result<Arc<dyn ChannelProviderAdapter>, ProviderError> {
        let effective_key = self
            .effective_key(provider_key, public_config)
            .unwrap_or(provider_key);
        let adapter = self
            .adapters
            .get(effective_key)
            .ok_or_else(|| ProviderError::config(format!("unknown provider '{provider_key}'")))?;
        let manifest = adapter.manifest();
        if manifest.channel != channel {
            return Err(ProviderError::config(format!(
                "provider '{provider_key}' is not available for channel '{}'",
                channel.as_str()
            )));
        }
        if manifest.status.as_deref() == Some("disabled") {
            return Err(ProviderError::config(format!(
                "provider '{provider_key}' is disabled"
            )));
        }
        Ok(adapter.clone())
    }

    /// Key that `resolve` will use for a provider/public-config pair.
    pub fn effective_key(&self, provider_key: &str, public_config: &Value) -> Option<&str> {
        if let Some(legacy) = legacy_push_provider(provider_key, public_config) {
            if self.adapters.contains_key(legacy) {
                return Some(legacy);
            }
        }
        self.adapters
            .get_key_value(provider_key)
            .map(|(k, _)| k.as_str())
    }

    pub fn get(&self, provider_key: &str) -> Option<Arc<dyn ChannelProviderAdapter>> {
        self.adapters.get(provider_key).cloned()
    }

    pub fn contains(&self, provider_key: &str) -> bool {
        self.adapters.contains_key(provider_key)
    }

    pub fn manifest(&self, provider_key: &str) -> Option<ProviderManifest> {
        self.adapters.get(provider_key).map(|a| a.manifest())
    }

    /// All manifests in deterministic provider-key order.
    pub fn manifests(&self) -> Vec<ProviderManifest> {
        self.adapters.values().map(|a| a.manifest()).collect()
    }

    /// Manifests for one channel, active/custom-disabled filtering left to the
    /// caller (catalog endpoints pass `include_disabled = false`).
    pub fn manifests_for_channel(
        &self,
        channel: ChannelKind,
        include_disabled: bool,
    ) -> Vec<ProviderManifest> {
        self.manifests()
            .into_iter()
            .filter(|m| m.channel == channel)
            .filter(|m| include_disabled || m.status.as_deref() != Some("disabled"))
            .collect()
    }

    pub fn keys(&self) -> Vec<&str> {
        self.adapters.keys().map(String::as_str).collect()
    }
}
