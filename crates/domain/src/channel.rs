//! Provider-agnostic delivery channel taxonomy.
//!
//! `ChannelKind` is the delivery mode/capability family shared by storage,
//! engine, connectors, API and UI. Providers live in a separate catalog; a
//! channel connection pairs one channel with one provider integration.

use serde::{Deserialize, Serialize};
use std::str::FromStr;

use crate::DomainError;

/// The five canonical channels. `in_app_webhook` is intentionally absent: it
/// is only a deprecated read-only delivery-log filter alias.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChannelKind {
    Email,
    Sms,
    Push,
    InApp,
    Webhook,
}

/// Deprecated read-only delivery-log filter alias (never stored or writable).
pub const IN_APP_WEBHOOK_ALIAS: &str = "in_app_webhook";

impl ChannelKind {
    /// Canonical channel order.
    pub const ALL: [ChannelKind; 5] = [
        ChannelKind::Email,
        ChannelKind::Sms,
        ChannelKind::Push,
        ChannelKind::InApp,
        ChannelKind::Webhook,
    ];

    /// Channels that support direct recipient sends. Webhook stays event
    /// destination delivery rather than `/v1/messages/send`.
    pub const DIRECT_SEND: [ChannelKind; 4] = [
        ChannelKind::Email,
        ChannelKind::Sms,
        ChannelKind::Push,
        ChannelKind::InApp,
    ];

    pub const fn all() -> &'static [ChannelKind; 5] {
        &Self::ALL
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            ChannelKind::Email => "email",
            ChannelKind::Sms => "sms",
            ChannelKind::Push => "push",
            ChannelKind::InApp => "in_app",
            ChannelKind::Webhook => "webhook",
        }
    }

    /// Parse a canonical channel value. The deprecated `in_app_webhook` alias
    /// is rejected here on purpose.
    pub fn parse(value: &str) -> Option<ChannelKind> {
        match value {
            "email" => Some(ChannelKind::Email),
            "sms" => Some(ChannelKind::Sms),
            "push" => Some(ChannelKind::Push),
            "in_app" => Some(ChannelKind::InApp),
            "webhook" => Some(ChannelKind::Webhook),
            _ => None,
        }
    }

    /// Validation helper for writes: only canonical channels are accepted.
    pub fn validate_write(value: &str) -> Result<ChannelKind, DomainError> {
        ChannelKind::parse(value).ok_or_else(|| {
            DomainError::Validation(format!(
                "invalid channel '{value}': expected email, sms, push, in_app or webhook"
            ))
        })
    }

    /// True for channels with a direct recipient send path.
    pub const fn supports_direct_send(self) -> bool {
        matches!(
            self,
            ChannelKind::Email | ChannelKind::Sms | ChannelKind::Push | ChannelKind::InApp
        )
    }

    /// True for channels that can deliver event webhooks. Outbound signed
    /// destinations remain the source of truth for `webhook`.
    pub const fn supports_event_webhook(self) -> bool {
        matches!(self, ChannelKind::Webhook)
    }

    /// True when a connection needs provider credentials (everything except
    /// the built-in in-app provider and the destination-backed webhook).
    pub const fn requires_provider_credentials(self) -> bool {
        matches!(
            self,
            ChannelKind::Email | ChannelKind::Sms | ChannelKind::Push
        )
    }

    /// Resolve a delivery-log read filter. Canonical channels map to
    /// themselves; the deprecated `in_app_webhook` alias maps read-only to
    /// both `in_app` and `webhook`.
    pub fn read_filter_channels(value: &str) -> Result<Vec<ChannelKind>, DomainError> {
        if value == IN_APP_WEBHOOK_ALIAS {
            return Ok(vec![ChannelKind::InApp, ChannelKind::Webhook]);
        }
        ChannelKind::parse(value)
            .map(|channel| vec![channel])
            .ok_or_else(|| {
                DomainError::Validation(format!(
                    "invalid channel '{value}': expected email, sms, push, in_app or webhook"
                ))
            })
    }
}

impl std::fmt::Display for ChannelKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ChannelKind {
    type Err = DomainError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        ChannelKind::validate_write(s)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn all_contains_the_five_canonical_channels_in_order() {
        let values: Vec<&str> = ChannelKind::ALL.iter().map(|c| c.as_str()).collect();
        assert_eq!(values, vec!["email", "sms", "push", "in_app", "webhook"]);
    }

    #[test]
    fn display_and_from_str_round_trip() {
        for channel in ChannelKind::ALL {
            assert_eq!(channel.to_string(), channel.as_str());
            assert_eq!(channel.as_str().parse::<ChannelKind>().unwrap(), channel);
            assert_eq!(ChannelKind::parse(channel.as_str()), Some(channel));
            assert_eq!(
                ChannelKind::validate_write(channel.as_str()).unwrap(),
                channel
            );
        }
    }

    #[test]
    fn serde_round_trips_lowercase_snake_case() {
        for channel in ChannelKind::ALL {
            let json = serde_json::to_string(&channel).unwrap();
            assert_eq!(json, format!("\"{}\"", channel.as_str()));
            let back: ChannelKind = serde_json::from_str(&json).unwrap();
            assert_eq!(back, channel);
        }
        assert_eq!(
            serde_json::from_str::<ChannelKind>("\"in_app\"").unwrap(),
            ChannelKind::InApp
        );
    }

    #[test]
    fn direct_send_and_event_webhook_predicates() {
        for channel in ChannelKind::ALL {
            assert_eq!(
                channel.supports_direct_send(),
                matches!(
                    channel,
                    ChannelKind::Email | ChannelKind::Sms | ChannelKind::Push | ChannelKind::InApp
                )
            );
            assert_eq!(
                channel.supports_event_webhook(),
                channel == ChannelKind::Webhook
            );
        }
        assert!(!ChannelKind::Webhook.supports_direct_send());
        assert!(ChannelKind::InApp.supports_direct_send());
    }

    #[test]
    fn invalid_values_and_in_app_webhook_alias_are_rejected_as_writes() {
        for value in ["", "EMAIL", "whatsapp", "in_app_webhook", "push ", "in-app"] {
            assert_eq!(ChannelKind::parse(value), None, "{value}");
            assert!(value.parse::<ChannelKind>().is_err(), "{value}");
            assert!(ChannelKind::validate_write(value).is_err(), "{value}");
            assert!(serde_json::from_str::<ChannelKind>(&format!("\"{value}\"")).is_err());
        }
    }

    #[test]
    fn in_app_webhook_is_only_a_read_filter_alias() {
        assert_eq!(
            ChannelKind::read_filter_channels("in_app_webhook").unwrap(),
            vec![ChannelKind::InApp, ChannelKind::Webhook]
        );
        assert_eq!(
            ChannelKind::read_filter_channels("push").unwrap(),
            vec![ChannelKind::Push]
        );
        assert!(ChannelKind::read_filter_channels("bogus").is_err());
        assert!(!ChannelKind::ALL
            .iter()
            .any(|c| c.as_str() == IN_APP_WEBHOOK_ALIAS));
    }
}
