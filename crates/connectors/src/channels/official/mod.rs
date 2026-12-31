//! Official provider adapter seam. W8A/B/C own the channel subdirectories;
//! the registry aggregates `email::adapters()`, `sms::adapters()` and
//! `push::adapters()` without importing individual providers.

pub mod email;
pub mod push;
pub mod sms;
