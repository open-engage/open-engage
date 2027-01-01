//! Identity resolution, merge/unmerge and the PII vault (CARD-004).
//!
//! Deterministic identifiers only. Email/phone are stored as keyed
//! HMAC-SHA-256 hashes (`type|normalized`); plaintext lives solely in
//! `identity.pii_vault`, AES-256-GCM encrypted under a per-user DEK wrapped
//! by the master key from `Config`.
//!
//! Vault crypto is delegated to `crate::security` (04 §4.2: per-user DEK,
//! RFC 3394 AES-KW wrap under HKDF(master, KDL-held key_secret), AAD
//! `oe:pii:v1|user=..|key=..|wrap=..`). Revision 3 integration.

mod consents;
mod merge;
mod model;
mod profile;
mod resolution;
mod service;
mod suppress;
mod unmerge;

pub use consents::*;
pub use merge::*;
pub use model::*;
pub use profile::*;
pub use resolution::*;
pub use service::*;
pub use suppress::*;
pub use unmerge::*;

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
