//! Security storage: audit hash chain, PII vault rows, key-destruction
//! ledger (KDL), erasure saga rows, DSAR export jobs, retention purge.
//! All SQL for CARD-010 lives here; `crates/engine/src/security.rs`
//! orchestrates and owns crypto.

mod audit;
mod console;
mod dsar;
mod erasure;
mod kdl;
mod limits;
mod retention;
mod usage;
mod vault;

pub use audit::*;
pub use console::*;
pub use dsar::*;
pub use erasure::*;
pub use kdl::*;
pub use limits::*;
pub use retention::*;
pub use usage::*;
pub use vault::*;

// STO-008 block-aware erasure public surface.
pub use crate::erasure::{
    BlockRewriter, BlockScanSummary, ErasureConfig, ErasureError, MaterializeCounts,
    RewriteSummary,
};
