//! Explicit backpressure signals shared by HTTP handlers and workers (RES-002).
//!
//! Saturation is surfaced as a typed signal with a bounded retry hint; callers
//! map it to `503`/`429` with `Retry-After` instead of queueing unbounded work.
//! Signals never carry tenant identifiers or payload data.

use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Signal {
    QueueFull,
    MemoryFull,
    Admission,
    PoolBusy,
}

impl Signal {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::QueueFull => "queue_full",
            Self::MemoryFull => "memory_full",
            Self::Admission => "admission",
            Self::PoolBusy => "pool_busy",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Backpressure {
    pub signal: Signal,
    pub retry_after: Duration,
}

impl Backpressure {
    pub fn new(signal: Signal, retry_after: Duration) -> Self {
        Self {
            signal,
            retry_after: if retry_after.is_zero() {
                Duration::from_secs(1)
            } else {
                retry_after
            },
        }
    }

    pub fn retry_after_secs(&self) -> u64 {
        let millis = self.retry_after.as_millis();
        u64::try_from((millis.saturating_add(999)) / 1000)
            .unwrap_or(u64::MAX)
            .max(1)
    }

    pub const fn status(self) -> u16 {
        503
    }
}
