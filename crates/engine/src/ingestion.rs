//! Ingestion engine (CARD-003): Segment-compatible envelope parsing,
//! strict-schema quarantine, dedupe-first transactional writes, journey
//! signals and sharded-counter quotas.
//!
//! One transaction per single request; batches commit in chunks of 250
//! records (≥50/tx, ≤500/tx per spec) with a savepoint per record so one
//! poison record never fails its mates. Ack happens only after commit.

mod admission;
mod batch;
mod parsing;
mod records;
mod single;
mod types;

pub use admission::*;
pub use batch::*;
pub use parsing::*;
pub use single::*;
pub use types::*;

#[cfg(test)]
#[allow(clippy::items_after_test_module)]
mod tests;
