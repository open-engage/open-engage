//! Stable retry and retention budgets for callers that persist their own
//! outbox (docs/specs/01-api-contracts.md §1.6, 05 §2.5). The synchronous SDK
//! does not queue, so these helpers let an outbox decide when an ambiguous
//! retry with the same `messageId` is still safe and when an unattempted row
//! has expired under its distinct local TTL.

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use std::time::Duration;

pub const DEFAULT_DEDUPE_WINDOW: Duration = Duration::from_secs(24 * 60 * 60);
pub const DEFAULT_SAFETY_MARGIN: Duration = Duration::from_secs(5 * 60);
pub const DEFAULT_UNATTEMPTED_TTL: Duration = Duration::from_secs(30 * 24 * 60 * 60);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryBudget {
    pub dedupe_window: Duration,
    pub safety_margin: Duration,
    pub unattempted_ttl: Duration,
}

impl Default for RetryBudget {
    fn default() -> Self {
        RetryBudget {
            dedupe_window: DEFAULT_DEDUPE_WINDOW,
            safety_margin: DEFAULT_SAFETY_MARGIN,
            unattempted_ttl: DEFAULT_UNATTEMPTED_TTL,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryDecision {
    /// Same-ID retry is still inside its budget.
    Retry,
    /// An attempted row's ambiguous retry deadline passed; never mint a new ID.
    ExpiredAmbiguous,
    /// A never-attempted row passed the local queue TTL.
    ExpiredUnattempted,
}

fn chrono_duration(d: Duration) -> ChronoDuration {
    let secs = i64::try_from(d.as_secs()).unwrap_or(i64::MAX);
    ChronoDuration::seconds(secs)
}

impl RetryBudget {
    pub fn new(
        dedupe_window: Duration,
        safety_margin: Duration,
        unattempted_ttl: Duration,
    ) -> Self {
        RetryBudget {
            dedupe_window,
            safety_margin,
            unattempted_ttl,
        }
    }

    /// `first_attempt_at + dedupe_window - safety_margin` (never before the
    /// first attempt). The deadline is fixed by the stored first attempt, so
    /// a backwards clock cannot extend it.
    pub fn ambiguous_deadline(&self, first_attempt_at: DateTime<Utc>) -> DateTime<Utc> {
        let effective = (chrono_duration(self.dedupe_window) - chrono_duration(self.safety_margin))
            .max(ChronoDuration::zero());
        first_attempt_at + effective
    }

    /// Local TTL for rows that have never been attempted, distinct from the
    /// shorter ambiguous-outcome retry budget.
    pub fn unattempted_deadline(&self, enqueued_at: DateTime<Utc>) -> DateTime<Utc> {
        enqueued_at + chrono_duration(self.unattempted_ttl)
    }

    pub fn can_retry_ambiguous(&self, first_attempt_at: DateTime<Utc>, now: DateTime<Utc>) -> bool {
        now < self.ambiguous_deadline(first_attempt_at)
    }

    pub fn decision(
        &self,
        first_attempt_at: Option<DateTime<Utc>>,
        enqueued_at: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> RetryDecision {
        match first_attempt_at {
            Some(first) if now < self.ambiguous_deadline(first) => RetryDecision::Retry,
            Some(_) => RetryDecision::ExpiredAmbiguous,
            None if now < self.unattempted_deadline(enqueued_at) => RetryDecision::Retry,
            None => RetryDecision::ExpiredUnattempted,
        }
    }
}
