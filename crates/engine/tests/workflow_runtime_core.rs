#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! WF-001 pure workflow core tests: history kinds, retry schedule, definition
//! validation/versioning, command ids and deterministic replay fixtures.

use chrono::{TimeZone, Utc};
use open_engage_engine::workflow_runtime::{
    activity_idempotency_key, command_id, decide, definition_checksum, event_for_command,
    parse_definition, retry_delay_ms, run_started_payload, validate_revision_compatibility,
    HistoryEvent, HistoryKind, ReplayContext, RetryPolicy, RunCommand, RunStatus, StepSpec,
    WorkflowError, WorkflowSpec,
};
use serde_json::{json, Value};
use uuid::Uuid;

fn spec_timer_complete() -> Value {
    json!({
        "schema_version": 1,
        "kind": "generic",
        "start": "wait",
        "steps": [
            {"id": "wait", "type": "timer", "delay_secs": 60, "next": "done"},
            {"id": "done", "type": "complete", "reason": "finished"}
        ],
        "retry": {"max_attempts": 3, "base_ms": 100, "cap_ms": 1000}
    })
}

fn spec_signal_complete() -> Value {
    json!({
        "schema_version": 1,
        "kind": "generic",
        "start": "listen",
        "steps": [
            {"id": "listen", "type": "signal", "signal_name": "go", "next": "done"},
            {"id": "done", "type": "complete", "reason": "signalled"}
        ]
    })
}

fn spec_activity_complete() -> Value {
    json!({
        "schema_version": 1,
        "kind": "generic",
        "start": "work",
        "steps": [
            {"id": "work", "type": "activity", "activity_kind": "send", "input": {"x": 1}, "next": "done"},
            {"id": "done", "type": "complete", "reason": "worked"}
        ],
        "retry": {"max_attempts": 2, "base_ms": 50, "cap_ms": 100}
    })
}

fn spec_fail() -> Value {
    json!({
        "schema_version": 1,
        "kind": "generic",
        "start": "boom",
        "steps": [{"id": "boom", "type": "fail", "reason": "broken"}]
    })
}

fn parsed(spec: Value) -> (WorkflowSpec, [u8; 32]) {
    let parsed = parse_definition(&spec, "generic").unwrap();
    (parsed.spec, parsed.checksum)
}

fn event(seq: i64, kind: HistoryKind, payload: Value, command_id: Option<Uuid>) -> HistoryEvent {
    HistoryEvent {
        seq,
        kind,
        command_id,
        payload,
        recorded_at: Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
    }
}

fn started_event(
    run_id: Uuid,
    definition_id: Uuid,
    _spec: &WorkflowSpec,
    checksum: &[u8; 32],
    input: &Value,
) -> HistoryEvent {
    let payload = run_started_payload(definition_id, 1, checksum, input);
    event(
        1,
        HistoryKind::RunStarted,
        payload,
        Some(command_id(run_id, "start", "run_started", 1)),
    )
}

fn context(
    run_id: Uuid,
    definition_id: Uuid,
    spec: WorkflowSpec,
    _checksum: [u8; 32],
    input: Value,
    now: chrono::DateTime<Utc>,
) -> ReplayContext {
    ReplayContext::new(run_id, definition_id, 1, spec, input, now).unwrap()
}

fn apply_commands(run_id: Uuid, history: &mut Vec<HistoryEvent>, commands: &[RunCommand]) {
    for command in commands {
        let (kind, payload, command_id) = event_for_command(run_id, command);
        let seq = history.len() as i64 + 1;
        history.push(event(seq, kind, payload, command_id));
    }
}

#[test]
fn history_kind_encode_decode_round_trips_and_rejects_unknown() {
    let all = [
        HistoryKind::RunStarted,
        HistoryKind::NodeEntered,
        HistoryKind::TimerScheduled,
        HistoryKind::TimerFired,
        HistoryKind::WaitScheduled,
        HistoryKind::SignalReceived,
        HistoryKind::ActivityScheduled,
        HistoryKind::ActivityCompleted,
        HistoryKind::ActivityFailed,
        HistoryKind::RunCompleted,
        HistoryKind::RunFailed,
        HistoryKind::RunCancelled,
        HistoryKind::ReplayMismatch,
    ];
    for kind in all {
        let encoded = kind.as_str();
        assert!(!encoded.is_empty());
        assert_eq!(HistoryKind::parse(encoded).unwrap(), kind);
    }
    let error = HistoryKind::parse("bogus_kind").unwrap_err();
    assert_eq!(error.code(), "workflow.unknown_history_kind");
    assert!(!error.retryable());
}

#[test]
fn retry_policy_is_validated_and_backoff_is_deterministic() {
    let policy = RetryPolicy {
        max_attempts: 5,
        base_ms: 100,
        cap_ms: 350,
    };
    policy.validate().unwrap();
    assert_eq!(retry_delay_ms(1, &policy), 100);
    assert_eq!(retry_delay_ms(2, &policy), 200);
    assert_eq!(retry_delay_ms(3, &policy), 350);
    assert_eq!(retry_delay_ms(40, &policy), 350);

    for invalid in [
        RetryPolicy {
            max_attempts: 0,
            base_ms: 100,
            cap_ms: 350,
        },
        RetryPolicy {
            max_attempts: 51,
            base_ms: 100,
            cap_ms: 350,
        },
        RetryPolicy {
            max_attempts: 3,
            base_ms: 0,
            cap_ms: 350,
        },
        RetryPolicy {
            max_attempts: 3,
            base_ms: 500,
            cap_ms: 350,
        },
    ] {
        let error = invalid.validate().unwrap_err();
        assert_eq!(error.code(), "workflow.invalid_retry_policy");
    }
}

#[test]
fn definition_validation_checks_graph_kind_and_bounds() {
    let parsed = parse_definition(&spec_timer_complete(), "generic").unwrap();
    assert_eq!(parsed.spec.start, "wait");
    assert_eq!(parsed.spec.steps.len(), 2);
    assert_eq!(parsed.spec.retry.max_attempts, 3);

    let reordered = json!({
        "retry": {"cap_ms": 1000, "base_ms": 100, "max_attempts": 3},
        "steps": [
            {"next": "done", "delay_secs": 60, "type": "timer", "id": "wait"},
            {"reason": "finished", "type": "complete", "id": "done"}
        ],
        "start": "wait",
        "kind": "generic",
        "schema_version": 1
    });
    assert_eq!(
        definition_checksum(&spec_timer_complete()).unwrap(),
        definition_checksum(&reordered).unwrap()
    );
    assert_eq!(
        parsed.checksum,
        definition_checksum(&spec_timer_complete()).unwrap()
    );

    let cases: Vec<(Value, &str)> = vec![
        (
            json!({
                "schema_version": 2,
                "kind": "generic",
                "start": "a",
                "steps": [{"id": "a", "type": "complete"}]
            }),
            "workflow.unsupported_schema_version",
        ),
        (
            json!({
                "schema_version": 1,
                "kind": "generic",
                "start": "missing",
                "steps": [{"id": "a", "type": "complete"}]
            }),
            "workflow.unknown_step",
        ),
        (
            json!({
                "schema_version": 1,
                "kind": "generic",
                "start": "a",
                "steps": [
                    {"id": "a", "type": "timer", "delay_secs": 1, "next": "nope"}
                ]
            }),
            "workflow.unknown_step",
        ),
        (
            json!({
                "schema_version": 1,
                "kind": "generic",
                "start": "a",
                "steps": [
                    {"id": "a", "type": "timer", "delay_secs": 1, "next": "a"}
                ]
            }),
            "workflow.invalid_step_graph",
        ),
        (
            json!({
                "schema_version": 1,
                "kind": "generic",
                "start": "a",
                "steps": [
                    {"id": "a", "type": "timer", "delay_secs": 1, "next": "b"},
                    {"id": "b", "type": "timer", "delay_secs": 1, "next": "a"}
                ]
            }),
            "workflow.invalid_step_graph",
        ),
        (
            json!({
                "schema_version": 1,
                "kind": "generic",
                "start": "a",
                "steps": [
                    {"id": "a", "type": "timer", "delay_secs": 1, "next": "b"},
                    {"id": "b", "type": "complete"},
                    {"id": "c", "type": "complete"}
                ]
            }),
            "workflow.unreachable_step",
        ),
        (
            json!({
                "schema_version": 1,
                "kind": "generic",
                "start": "a",
                "steps": [
                    {"id": "a", "type": "complete"},
                    {"id": "a", "type": "complete"}
                ]
            }),
            "workflow.duplicate_step_id",
        ),
        (
            json!({
                "schema_version": 1,
                "kind": "generic",
                "start": "a",
                "steps": [{"id": "a", "type": "timer", "delay_secs": 31536001, "next": "b"}, {"id": "b", "type": "complete"}]
            }),
            "workflow.invalid_spec",
        ),
        (
            json!({
                "schema_version": 1,
                "kind": "generic",
                "start": "a",
                "steps": [{"id": "a", "type": "complete"}],
                "retry": {"max_attempts": 0, "base_ms": 1, "cap_ms": 2}
            }),
            "workflow.invalid_retry_policy",
        ),
        (
            json!({
                "schema_version": 1,
                "kind": "generic",
                "start": "a",
                "steps": [{"id": "a", "type": "complete", "extra": true}]
            }),
            "workflow.invalid_spec",
        ),
        (
            json!({
                "schema_version": 1,
                "kind": "generic",
                "start": "a",
                "steps": [{"id": "a", "type": "signal", "signal_name": "", "next": "b"}, {"id": "b", "type": "complete"}]
            }),
            "workflow.invalid_spec",
        ),
    ];
    for (spec, expected_code) in cases {
        let error = parse_definition(&spec, "generic").unwrap_err();
        assert_eq!(error.code(), expected_code, "spec: {spec}");
    }

    let mismatch = parse_definition(&spec_timer_complete(), "journey").unwrap_err();
    assert_eq!(mismatch.code(), "workflow.kind_mismatch");

    let mut too_large = spec_timer_complete();
    too_large
        .as_object_mut()
        .unwrap()
        .insert("padding".to_string(), json!("x".repeat(262_200)));
    let large_error = parse_definition(&too_large, "generic").unwrap_err();
    assert_eq!(large_error.code(), "workflow.definition_too_large");
}

#[test]
fn revision_compatibility_requires_same_kind_and_schema_version() {
    let (first, _) = parsed(spec_timer_complete());
    let (same, _) = parsed(spec_timer_complete());
    validate_revision_compatibility(&first, &same).unwrap();

    let mut changed_kind = same.clone();
    changed_kind.kind = "journey".to_string();
    let error = validate_revision_compatibility(&first, &changed_kind).unwrap_err();
    assert_eq!(error.code(), "workflow.kind_mismatch");

    let mut changed_schema = same;
    changed_schema.schema_version = 2;
    let error = validate_revision_compatibility(&first, &changed_schema).unwrap_err();
    assert_eq!(error.code(), "workflow.unsupported_schema_version");
}

#[test]
fn ids_and_activity_keys_are_deterministic_and_scoped() {
    let run = Uuid::parse_str("018f0000-0000-7000-8000-000000000001").unwrap();
    let a = command_id(run, "wait", "timer_scheduled", 1);
    let b = command_id(run, "wait", "timer_scheduled", 1);
    let c = command_id(run, "wait", "timer_scheduled", 2);
    let d = command_id(run, "done", "timer_scheduled", 1);
    assert_eq!(a, b);
    assert_ne!(a, c);
    assert_ne!(a, d);

    let key1 = activity_idempotency_key(run, "work", 1, "send");
    let key2 = activity_idempotency_key(run, "work", 1, "send");
    let key3 = activity_idempotency_key(run, "work", 1, "other");
    assert_eq!(key1, key2);
    assert_ne!(key1, key3);
    assert_eq!(key1.len(), 64);
    assert!(key1.chars().all(|ch| ch.is_ascii_hexdigit()));
}

#[test]
fn replay_timer_fixture_is_deterministic_and_respects_recorded_time() {
    let run_id = Uuid::now_v7();
    let definition_id = Uuid::now_v7();
    let (spec, checksum) = parsed(spec_timer_complete());
    let input = json!({"customer": "c1"});
    let now = Utc.with_ymd_and_hms(2026, 1, 1, 12, 0, 0).unwrap();
    let ctx = context(run_id, definition_id, spec, checksum, input.clone(), now);
    let mut history = vec![started_event(
        run_id,
        definition_id,
        &ctx.spec(),
        &checksum,
        &input,
    )];

    let first = decide(&ctx, &history).unwrap();
    let second = decide(&ctx, &history).unwrap();
    assert_eq!(first, second);
    assert_eq!(first.status, RunStatus::Waiting);
    assert_eq!(first.current_node_id.as_deref(), Some("wait"));
    assert_eq!(
        first.commands,
        vec![
            RunCommand::RecordNode {
                node_id: "wait".to_string()
            },
            RunCommand::ScheduleTimer {
                node_id: "wait".to_string(),
                due_at: now + chrono::Duration::seconds(60),
            }
        ]
    );
    apply_commands(run_id, &mut history, &first.commands);

    // Recorded timer due date is respected even when decision time advances.
    let later = Utc.with_ymd_and_hms(2026, 1, 1, 12, 5, 0).unwrap();
    let later_ctx = context(
        run_id,
        definition_id,
        ctx.spec(),
        checksum,
        input.clone(),
        later,
    );
    let waiting = decide(&later_ctx, &history).unwrap();
    assert!(waiting.commands.is_empty());
    assert_eq!(waiting.status, RunStatus::Waiting);
    assert_eq!(
        history.last().unwrap().payload["due_at"],
        Value::String((now + chrono::Duration::seconds(60)).to_rfc3339())
    );

    history.push(event(
        4,
        HistoryKind::TimerFired,
        json!({"node_id": "wait"}),
        None,
    ));
    let after_fire = decide(&later_ctx, &history).unwrap();
    assert_eq!(after_fire.status, RunStatus::Completed);
    assert_eq!(after_fire.end_reason.as_deref(), Some("finished"));
    assert_eq!(
        after_fire.commands,
        vec![
            RunCommand::RecordNode {
                node_id: "done".to_string()
            },
            RunCommand::Complete {
                node_id: "done".to_string(),
                reason: "finished".to_string(),
            }
        ]
    );
    apply_commands(run_id, &mut history, &after_fire.commands);
    let terminal = decide(&later_ctx, &history).unwrap();
    assert!(terminal.commands.is_empty());
    assert_eq!(terminal.status, RunStatus::Completed);
    assert_eq!(terminal.end_reason.as_deref(), Some("finished"));
}

#[test]
fn replay_signal_fixture_and_mismatch_diagnostics() {
    let run_id = Uuid::now_v7();
    let definition_id = Uuid::now_v7();
    let (spec, checksum) = parsed(spec_signal_complete());
    let input = json!({});
    let now = Utc.with_ymd_and_hms(2026, 1, 1, 12, 0, 0).unwrap();
    let ctx = context(run_id, definition_id, spec, checksum, input.clone(), now);
    let mut history = vec![started_event(
        run_id,
        definition_id,
        &ctx.spec(),
        &checksum,
        &input,
    )];

    let first = decide(&ctx, &history).unwrap();
    assert_eq!(first.status, RunStatus::Waiting);
    assert_eq!(
        first.commands,
        vec![
            RunCommand::RecordNode {
                node_id: "listen".to_string()
            },
            RunCommand::AwaitSignal {
                node_id: "listen".to_string(),
                signal_name: "go".to_string(),
            }
        ]
    );
    apply_commands(run_id, &mut history, &first.commands);

    let wrong_signal = event(
        4,
        HistoryKind::SignalReceived,
        json!({"node_id": "listen", "signal_name": "wrong"}),
        None,
    );
    let mut bad = history.clone();
    bad.push(wrong_signal);
    let error = decide(&ctx, &bad).unwrap_err();
    assert_eq!(error.code(), "workflow.replay_mismatch");
    match error {
        WorkflowError::ReplayMismatch {
            run_id: mismatched_run,
            seq,
            expected,
            actual,
        } => {
            assert_eq!(mismatched_run, run_id);
            assert_eq!(seq, 4);
            assert!(expected.contains("signal_received"));
            assert!(actual.contains("signal_name_mismatch"));
        }
        other => panic!("expected replay mismatch, got {other:?}"),
    }

    history.push(event(
        4,
        HistoryKind::SignalReceived,
        json!({"node_id": "listen", "signal_name": "go", "signal_id": Uuid::nil()}),
        None,
    ));
    let after = decide(&ctx, &history).unwrap();
    assert_eq!(after.status, RunStatus::Completed);
    apply_commands(run_id, &mut history, &after.commands);
    assert_eq!(decide(&ctx, &history).unwrap().status, RunStatus::Completed);

    // Extra history after a terminal event is rejected loudly.
    history.push(event(
        7,
        HistoryKind::TimerFired,
        json!({"node_id": "done"}),
        None,
    ));
    let error = decide(&ctx, &history).unwrap_err();
    assert_eq!(error.code(), "workflow.replay_mismatch");
    assert!(error.to_string().contains(&run_id.to_string()));
}

#[test]
fn replay_detects_mutated_definition_revision_and_bad_checksum() {
    let run_id = Uuid::now_v7();
    let definition_id = Uuid::now_v7();
    let (spec, checksum) = parsed(spec_timer_complete());
    let input = json!({"customer": "c1"});
    let now = Utc.with_ymd_and_hms(2026, 1, 1, 12, 0, 0).unwrap();
    let ctx = context(run_id, definition_id, spec, checksum, input.clone(), now);
    let history = vec![started_event(
        run_id,
        definition_id,
        &ctx.spec(),
        &checksum,
        &input,
    )];

    // Same run/definition/revision but a changed definition (different checksum).
    let (mutated_spec, mutated_checksum) = parsed(spec_fail());
    let mutated_ctx = context(
        run_id,
        definition_id,
        mutated_spec,
        mutated_checksum,
        input,
        now,
    );
    let error = decide(&mutated_ctx, &history).unwrap_err();
    assert_eq!(error.code(), "workflow.replay_mismatch");
    assert!(!error.retryable());
    assert!(matches!(
        error,
        WorkflowError::ReplayMismatch { seq: 1, .. }
    ));

    // A bad command id or wrong node payload is also a mismatch.
    let mut tampered = history.clone();
    tampered.push(event(
        2,
        HistoryKind::NodeEntered,
        json!({"node_id": "elsewhere"}),
        Some(command_id(run_id, "elsewhere", "node_entered", 1)),
    ));
    let error = decide(&ctx, &tampered).unwrap_err();
    assert_eq!(error.code(), "workflow.replay_mismatch");
    assert!(matches!(
        error,
        WorkflowError::ReplayMismatch { seq: 2, .. }
    ));

    let mut bad_command = history;
    bad_command.push(event(
        2,
        HistoryKind::NodeEntered,
        json!({"node_id": "wait"}),
        Some(Uuid::nil()),
    ));
    let error = decide(&ctx, &bad_command).unwrap_err();
    assert_eq!(error.code(), "workflow.replay_mismatch");
}

#[test]
fn replay_activity_retries_then_completes_or_fails_terminally() {
    let run_id = Uuid::now_v7();
    let definition_id = Uuid::now_v7();
    let (spec, checksum) = parsed(spec_activity_complete());
    let input = json!({});
    let now = Utc.with_ymd_and_hms(2026, 1, 1, 12, 0, 0).unwrap();
    let ctx = context(run_id, definition_id, spec, checksum, input.clone(), now);
    let mut history = vec![started_event(
        run_id,
        definition_id,
        &ctx.spec(),
        &checksum,
        &input,
    )];
    let first = decide(&ctx, &history).unwrap();
    assert_eq!(first.status, RunStatus::Waiting);
    let expected_key = activity_idempotency_key(run_id, "work", 1, "send");
    assert!(matches!(
        first.commands.last(),
        Some(RunCommand::ScheduleActivity { idempotency_key, .. })
            if idempotency_key == &expected_key
    ));
    apply_commands(run_id, &mut history, &first.commands);

    history.push(event(
        4,
        HistoryKind::ActivityFailed,
        json!({
            "node_id": "work",
            "activity_kind": "send",
            "attempt": 1,
            "terminal": false,
            "error": "transient"
        }),
        None,
    ));
    let retried = decide(&ctx, &history).unwrap();
    assert!(retried.commands.is_empty());
    assert_eq!(retried.status, RunStatus::Waiting);

    history.push(event(
        5,
        HistoryKind::ActivityCompleted,
        json!({"node_id": "work", "activity_kind": "send", "output": {"ok": true}}),
        None,
    ));
    let completed = decide(&ctx, &history).unwrap();
    assert_eq!(completed.status, RunStatus::Completed);
    apply_commands(run_id, &mut history, &completed.commands);
    assert_eq!(decide(&ctx, &history).unwrap().status, RunStatus::Completed);

    // Terminal activity failure yields a Fail command and then a failed run.
    let mut failed_history = history[..4].to_vec();
    failed_history.push(event(
        5,
        HistoryKind::ActivityFailed,
        json!({
            "node_id": "work",
            "activity_kind": "send",
            "attempt": 2,
            "terminal": true,
            "error": "permanent"
        }),
        None,
    ));
    let failed = decide(&ctx, &failed_history).unwrap();
    assert_eq!(failed.status, RunStatus::Failed);
    assert_eq!(failed.end_reason.as_deref(), Some("activity_failed:work"));
    assert_eq!(
        failed.commands,
        vec![RunCommand::Fail {
            node_id: "work".to_string(),
            reason: "activity_failed:work".to_string(),
        }]
    );
    apply_commands(run_id, &mut failed_history, &failed.commands);
    let terminal = decide(&ctx, &failed_history).unwrap();
    assert_eq!(terminal.status, RunStatus::Failed);
    assert_eq!(terminal.end_reason.as_deref(), Some("activity_failed:work"));
}

#[test]
fn replay_fail_step_and_cancellation_are_terminal() {
    let run_id = Uuid::now_v7();
    let definition_id = Uuid::now_v7();
    let (spec, checksum) = parsed(spec_fail());
    let input = json!({});
    let now = Utc.with_ymd_and_hms(2026, 1, 1, 12, 0, 0).unwrap();
    let ctx = context(run_id, definition_id, spec, checksum, input.clone(), now);
    let mut history = vec![started_event(
        run_id,
        definition_id,
        &ctx.spec(),
        &checksum,
        &input,
    )];
    let decided = decide(&ctx, &history).unwrap();
    assert_eq!(decided.status, RunStatus::Failed);
    assert_eq!(decided.end_reason.as_deref(), Some("broken"));
    assert_eq!(
        decided.commands,
        vec![
            RunCommand::RecordNode {
                node_id: "boom".to_string()
            },
            RunCommand::Fail {
                node_id: "boom".to_string(),
                reason: "broken".to_string(),
            }
        ]
    );
    apply_commands(run_id, &mut history, &decided.commands);
    let terminal = decide(&ctx, &history).unwrap();
    assert_eq!(terminal.status, RunStatus::Failed);

    let mut cancelled = vec![started_event(
        run_id,
        definition_id,
        &ctx.spec(),
        &checksum,
        &input,
    )];
    cancelled.push(event(
        2,
        HistoryKind::RunCancelled,
        json!({"reason": "operator"}),
        None,
    ));
    let result = decide(&ctx, &cancelled).unwrap();
    assert_eq!(result.status, RunStatus::Cancelled);
    assert_eq!(result.end_reason.as_deref(), Some("operator"));
    assert!(result.commands.is_empty());

    cancelled.push(event(
        3,
        HistoryKind::RunFailed,
        json!({"reason": "late"}),
        None,
    ));
    let error = decide(&ctx, &cancelled).unwrap_err();
    assert_eq!(error.code(), "workflow.replay_mismatch");
}

#[test]
fn step_spec_accessors_and_serialization_are_stable() {
    let (spec, _) = parsed(spec_activity_complete());
    assert_eq!(spec.step("work").unwrap().id(), "work");
    assert!(!matches!(
        spec.step("work").unwrap(),
        StepSpec::Complete { .. }
    ));
    assert!(matches!(
        spec.step("done").unwrap(),
        StepSpec::Complete { .. }
    ));
    let json = serde_json::to_value(&spec).unwrap();
    assert_eq!(parse_definition(&json, "generic").unwrap().spec, spec);
}
