//! In-process sliding-window failure limiter for auth throttling
//! (01 §14.3: single-instance limits; 04 §2.1–2.2). Keeps only recent
//! timestamps per key; a successful authentication resets the key's window.

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Hard cap on tracked keys; expired entries are purged first, then the map
/// is cleared, so credential-stuffing with random keys cannot exhaust memory.
const MAX_TRACKED_KEYS: usize = 10_000;

pub struct SlidingWindowLimiter {
    max_failures: usize,
    window: Duration,
    hits: Mutex<HashMap<String, VecDeque<Instant>>>,
}

impl SlidingWindowLimiter {
    pub fn new(max_failures: usize, window_secs: u64) -> Self {
        SlidingWindowLimiter {
            max_failures,
            window: Duration::from_secs(window_secs),
            hits: Mutex::new(HashMap::new()),
        }
    }

    /// Ok while the key is below the limit; Err(retry_after_secs) when at or
    /// over it.
    pub fn check(&self, key: &str) -> Result<(), u64> {
        let now = Instant::now();
        let guard = match self.hits.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        let Some(hits) = guard.get(key) else {
            return Ok(());
        };
        let live: Vec<&Instant> = hits
            .iter()
            .filter(|t| now.saturating_duration_since(**t) < self.window)
            .collect();
        if live.len() < self.max_failures {
            return Ok(());
        }
        // Wait until enough of the oldest hits expire to fall under the cap.
        let excess = live.len() - self.max_failures;
        let oldest = live.get(excess).copied();
        let retry = oldest
            .map(|t| {
                self.window
                    .saturating_sub(now.saturating_duration_since(*t))
            })
            .unwrap_or(self.window);
        Err(retry.as_secs().max(1))
    }

    /// Record one failure; returns the number of failures in the window.
    pub fn record(&self, key: &str) -> usize {
        let now = Instant::now();
        let mut guard = match self.hits.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        if guard.len() >= MAX_TRACKED_KEYS && !guard.contains_key(key) {
            guard.retain(|_k, hits| {
                hits.iter()
                    .any(|t| now.saturating_duration_since(*t) < self.window)
            });
            if guard.len() >= MAX_TRACKED_KEYS {
                guard.clear();
            }
        }
        let hits = guard.entry(key.to_string()).or_default();
        while hits
            .front()
            .is_some_and(|t| now.saturating_duration_since(*t) >= self.window)
        {
            hits.pop_front();
        }
        hits.push_back(now);
        hits.len()
    }

    /// Clear a key's window (successful authentication resets the counter).
    pub fn reset(&self, key: &str) {
        let mut guard = match self.hits.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        guard.remove(key);
    }

    pub fn limit(&self) -> usize {
        self.max_failures
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sliding_window_limits_and_resets() {
        let limiter = SlidingWindowLimiter::new(3, 60);
        assert!(limiter.check("k").is_ok());
        assert_eq!(limiter.record("k"), 1);
        assert_eq!(limiter.record("k"), 2);
        assert!(limiter.check("k").is_ok());
        assert_eq!(limiter.record("k"), 3);
        let retry = limiter.check("k");
        assert!(matches!(retry, Err(1..=60)));
        // Other keys are independent.
        assert!(limiter.check("other").is_ok());
        limiter.reset("k");
        assert!(limiter.check("k").is_ok());
        assert_eq!(limiter.record("k"), 1);
    }

    #[test]
    fn expired_hits_are_pruned() {
        // Window shorter than the sleep below.
        let limiter = SlidingWindowLimiter::new(1, 1);
        let _ = limiter.record("k");
        assert!(limiter.check("k").is_err());
        std::thread::sleep(std::time::Duration::from_millis(1100));
        assert!(limiter.check("k").is_ok());
        assert_eq!(limiter.record("k"), 1);
    }
}
