//! Ingestion engine (CARD-003): Segment-compatible envelope parsing,
//! strict-schema quarantine, dedupe-first transactional writes, journey
//! signals and sharded-counter quotas.
//!
//! One transaction per single request. Batch chunks of up to 250 parsed
//! records (≥50/tx, ≤500/tx per spec) first try a set-based path for recurring
//! Track calls whose only identifier is an existing active external userId.
//! That path reserves dedupe first, locks identifiers and profiles in stable
//! order, checks active strict schemas and tracked-event connector flows once
//! per chunk after any lock waits, writes events, signals and dirty updates in
//! the same transaction, and commits once per chunk. Any ineligible,
//! ambiguous, duplicate, or changed-state chunk rolls back speculative writes
//! and replays the same chunk through the per-record path, which owns mixed
//! batches, identity creation/merges, PII/vault work, schema quarantine and
//! connector fan-out. That path uses savepoints for item outcomes; an
//! unexpected mid-record storage error aborts and rolls back its whole chunk.
//! Ack happens only after commit.

mod admission;
mod batch;
mod content;
mod parsing;
pub mod receipt;
mod records;
mod single;
mod types;
mod unified;

pub use admission::*;
pub use batch::*;
pub use parsing::*;
pub use receipt::{Negotiation, ReceiptV1};
pub use single::*;
pub use types::*;
pub use unified::*;

#[cfg(test)]
#[allow(clippy::items_after_test_module)]
mod tests;
