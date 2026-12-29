//! CARD-010 security plane: audit hash chain, PII vault (per-user DEK,
//! AES-256-GCM envelope, RFC 3394 AES-KW wrap under a master+key_secret
//! derived KEK per 04 §4.2), key-destruction ledger (KDL DB outside the
//! backup set), erasure saga, DSAR export, retention purge, console
//! session helpers. SQL lives in `crates/storage/src/security.rs`.

mod audit;
mod crypto;
mod dsar;
mod erasure;
mod erasure_connectors;
mod model;
mod retention;
mod runtime;
mod sessions;
mod vault;

pub use audit::*;
pub use crypto::*;
pub use dsar::*;
pub use erasure::*;
pub use model::*;
pub use retention::*;
pub use runtime::*;
pub use sessions::*;
pub use vault::*;

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
