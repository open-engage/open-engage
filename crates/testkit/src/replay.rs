//! Deterministic replay harness for workflow decision tests.
//!
//! A [`TestClock`] fixes time, a [`DeterministicRng`] reproduces randomness,
//! and [`ReplayHarness`] records commands/events and runs a decision twice to
//! prove both passes agree.

use std::fmt::Debug;

use chrono::{DateTime, Duration, Utc};

/// Fixed, manually advanced clock for deterministic tests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TestClock {
    now: DateTime<Utc>,
}

impl TestClock {
    pub fn new(start: DateTime<Utc>) -> Self {
        Self { now: start }
    }

    pub fn now(&self) -> DateTime<Utc> {
        self.now
    }

    pub fn advance(&mut self, duration: Duration) {
        self.now += duration;
    }

    pub fn set(&mut self, now: DateTime<Utc>) {
        self.now = now;
    }
}

/// Seedable xorshift64* generator with no external dependency.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeterministicRng {
    state: u64,
}

impl DeterministicRng {
    pub fn new(seed: u64) -> Self {
        let state = if seed == 0 {
            0x9e37_79b9_7f4a_7c15
        } else {
            seed
        };
        Self { state }
    }

    pub fn next_u64(&mut self) -> u64 {
        let mut x = self.state;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.state = x;
        x.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    pub fn next_bounded(&mut self, bound: u64) -> u64 {
        if bound <= 1 {
            0
        } else {
            self.next_u64() % bound
        }
    }
}

/// Replay harness error.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ReplayError {
    #[error("decision failed: {0}")]
    DecisionFailed(String),
    #[error("decision mismatch between replay passes: first={first}, second={second}")]
    DecisionMismatch { first: String, second: String },
}

/// Records commands/events and replays a decision function twice against
/// identical cloned clock and RNG state.
#[derive(Debug, Clone)]
pub struct ReplayHarness<C, E> {
    clock: TestClock,
    rng: DeterministicRng,
    commands: Vec<C>,
    events: Vec<E>,
}

impl<C, E> ReplayHarness<C, E> {
    pub fn new(clock: TestClock, rng: DeterministicRng, commands: Vec<C>) -> Self {
        Self {
            clock,
            rng,
            commands,
            events: Vec::new(),
        }
    }

    pub fn clock(&self) -> &TestClock {
        &self.clock
    }

    pub fn rng(&self) -> &DeterministicRng {
        &self.rng
    }

    pub fn commands(&self) -> &[C] {
        &self.commands
    }

    pub fn events(&self) -> &[E] {
        &self.events
    }

    pub fn record_event(&mut self, event: E) {
        self.events.push(event);
    }

    /// Push a decision command and apply its effects to the recorded events.
    pub fn apply_command<F>(&mut self, command: C, apply: F) -> Result<(), ReplayError>
    where
        F: FnOnce(&C, &mut Vec<E>),
    {
        self.commands.push(command);
        let Some(recorded) = self.commands.last() else {
            return Err(ReplayError::DecisionFailed(
                "command was not recorded".to_string(),
            ));
        };
        apply(recorded, &mut self.events);
        Ok(())
    }

    /// Run a decision function twice from identical clock/RNG state and
    /// assert equal decisions.
    pub fn replay_twice<D, F>(&self, mut decide: F) -> Result<D, ReplayError>
    where
        D: PartialEq + Debug,
        F: FnMut(&TestClock, &mut DeterministicRng, &[C], &[E]) -> Result<D, String>,
    {
        let first_clock = self.clock.clone();
        let mut first_rng = self.rng.clone();
        let first = decide(&first_clock, &mut first_rng, &self.commands, &self.events)
            .map_err(ReplayError::DecisionFailed)?;
        let second_clock = self.clock.clone();
        let mut second_rng = self.rng.clone();
        let second = decide(&second_clock, &mut second_rng, &self.commands, &self.events)
            .map_err(ReplayError::DecisionFailed)?;
        if first != second {
            return Err(ReplayError::DecisionMismatch {
                first: format!("{first:?}"),
                second: format!("{second:?}"),
            });
        }
        Ok(first)
    }
}
