#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use chrono::{Duration, TimeZone, Utc};
use open_engage_testkit::replay::{DeterministicRng, ReplayError, ReplayHarness, TestClock};

#[test]
fn test_clock_is_fixed_until_advanced() {
    let start = Utc.with_ymd_and_hms(2026, 1, 1, 12, 0, 0).unwrap();
    let mut clock = TestClock::new(start);
    assert_eq!(clock.now(), start);
    assert_eq!(clock.now(), start);
    clock.advance(Duration::seconds(90));
    assert_eq!(clock.now(), start + Duration::seconds(90));
    clock.set(start);
    assert_eq!(clock.now(), start);
}

#[test]
fn deterministic_rng_reproduces_seed_sequences() {
    let mut first = DeterministicRng::new(42);
    let mut second = DeterministicRng::new(42);
    let mut different = DeterministicRng::new(43);
    let first_values: Vec<u64> = (0..8).map(|_| first.next_u64()).collect();
    let second_values: Vec<u64> = (0..8).map(|_| second.next_u64()).collect();
    let different_values: Vec<u64> = (0..8).map(|_| different.next_u64()).collect();
    assert_eq!(first_values, second_values);
    assert_ne!(first_values, different_values);
    assert!(first_values.iter().any(|value| *value != 0));
    let bounded = first.next_bounded(7);
    assert!(bounded < 7);
}

#[test]
fn replay_harness_records_commands_and_replays_decisions_twice() {
    let clock = TestClock::new(Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap());
    let rng = DeterministicRng::new(7);
    let mut harness: ReplayHarness<String, String> =
        ReplayHarness::new(clock, rng, vec!["start".to_string()]);
    harness
        .apply_command("tick".to_string(), |command, events| {
            events.push(format!("event:{command}"));
        })
        .unwrap();
    harness.record_event("recorded".to_string());
    assert_eq!(
        harness.commands(),
        &["start".to_string(), "tick".to_string()]
    );
    assert_eq!(
        harness.events(),
        &["event:tick".to_string(), "recorded".to_string()]
    );

    let mut calls = 0;
    let decision: String = harness
        .replay_twice(|clock, rng, commands, events| {
            calls += 1;
            Ok(format!(
                "{}:{}:{}:{}",
                clock.now().timestamp(),
                rng.next_bounded(100),
                commands.len(),
                events.len()
            ))
        })
        .unwrap();
    assert_eq!(calls, 2, "replay harness must run the decision twice");
    assert!(decision.starts_with("1767225600:"));
    assert!(decision.ends_with(":2:2"));
}

#[test]
fn replay_harness_detects_nondeterministic_decisions() {
    let clock = TestClock::new(Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap());
    let rng = DeterministicRng::new(9);
    let harness: ReplayHarness<String, String> = ReplayHarness::new(clock, rng, vec![]);
    let mut calls = 0;
    let error = harness
        .replay_twice(|_, _, _, _| {
            calls += 1;
            Ok(calls)
        })
        .unwrap_err();
    assert!(matches!(error, ReplayError::DecisionMismatch { .. }));
}
